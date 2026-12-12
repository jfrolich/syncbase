/**
 * Production Cloudflare Workers + Durable Objects + R2 Syncbase template.
 *
 * Architecture:
 * - Edge Worker (`fetch`): authenticates HS256 JWTs, serves `/sync/bootstrap`,
 *   `/sync/partial`, `/sync/partial-batch`, and `/sync/query` straight off R2 + Cloudflare Edge Cache
 *   using Rust WASM range-read codecs, and routes WebSockets to `WorkspaceFanoutDO`.
 * - `WorkspaceSequencerDO`: SQLite-backed Durable Object holding the workspace
 *   manifest + hot WAL, flushing immutable `SBSEG001` L0 segments to R2.
 * - `WorkspaceFanoutDO`: hibernated WebSocket fan-out shard with cross-user
 *   write batching, pre-Sequencer CRDT coalescing, and ephemeral awareness.
 * - `scheduled`: cron-driven out-of-band L0->L1 Rust WASM R2 compaction.
 */

import {
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createJwtAuthenticator,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  type R2BucketLike,
  type SqlStorageLike,
} from "@syncbase/cf";
import { Model, buildSchemaDescriptor, field, model } from "@syncbase/client";
import { initSyncbaseWasmSync } from "@syncbase/wasm";
// Workers bundle a static `.wasm` import as a compiled `WebAssembly.Module`.
import syncbaseWasmModule from "@syncbase/wasm/syncbase_wasm_bg.wasm";

@model({ name: "Item", loadStrategy: "partial", syncGroupTemplates: ["team:{teamId}"] })
export class Item extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field({ fullText: true }) accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
}

const SCHEMA = buildSchemaDescriptor([Item]);

function getWasm() {
  return initSyncbaseWasmSync(syncbaseWasmModule);
}

export interface Env {
  SYNCBASE_R2: R2BucketLike;
  SEQUENCER: any;
  FANOUT: any;
  JWT_SECRET: string;
  SCHEMA_VERSION?: string;
  MIN_CLIENT_SCHEMA_VERSION?: string;
  COMPACT_WORKSPACES?: string;
  SYNCBASE_MAX_FILE_BYTES?: string;
}

export class WorkspaceSequencerDO {
  private readonly sequencer: WorkspaceSequencer;
  private readonly workspaceId: string;
  private readonly r2: R2BucketLike;
  private readonly codec: ReturnType<typeof createWasmSegmentCodec>;

  constructor(ctx: any, env: Env) {
    const wasm = getWasm();
    const sql: SqlStorageLike = ctx.storage.sql;
    this.workspaceId = ctx.id.name ?? ctx.id.toString();
    this.r2 = env.SYNCBASE_R2;
    this.codec = createWasmSegmentCodec(wasm);
    this.sequencer = new WorkspaceSequencer({
      workspaceId: this.workspaceId,
      schema: SCHEMA,
      sql,
      r2: env.SYNCBASE_R2,
      wasm,
      segmentCodec: this.codec,
      schemaVersion: Number(env.SCHEMA_VERSION ?? "1"),
      minClientSchemaVersion: Number(env.MIN_CLIENT_SCHEMA_VERSION ?? "1"),
      onBroadcast: async (batch) => {
        const fanoutId = env.FANOUT.idFromName(`${ctx.id.name ?? "default"}:default`);
        const stub = env.FANOUT.get(fanoutId);
        await stub.fetch("https://fanout.internal/broadcast", {
          method: "POST",
          body: JSON.stringify(batch),
        });
      },
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/commit" && request.method === "POST") {
      const body = (await request.json()) as any;
      const res = await this.sequencer.commitBatch(body);
      return Response.json(res);
    }
    if (url.pathname === "/commit-multi" && request.method === "POST") {
      const entries = (await request.json()) as any[];
      const res = await this.sequencer.commitMultiUserBatch(entries);
      return Response.json(res);
    }
    if (url.pathname === "/delta" && request.method === "POST") {
      const body = (await request.json()) as any;
      const res = await this.sequencer.readDelta(body.afterSeq, body.syncGroups, body.options);
      return Response.json(res);
    }
    if (url.pathname === "/hot-rows" && request.method === "POST") {
      const body = (await request.json()) as any;
      const res = await this.sequencer.readHotRows(body.syncGroups, body.model);
      return Response.json(res);
    }
    if (url.pathname === "/migration-status") {
      return Response.json(await this.sequencer.getMigrationStatus());
    }
    if (url.pathname === "/compact" && request.method === "POST") {
      const res = await compactWorkspaceR2({
        r2: this.r2,
        workspaceId: this.workspaceId,
        schema: SCHEMA,
        sequencer: this.sequencer,
        tombstoneWatermark: 0,
        codec: this.codec,
      });
      return Response.json({ compacted: res });
    }
    return new Response("Not Found", { status: 404 });
  }
}

export class WorkspaceFanoutDO {
  private readonly fanout: WorkspaceFanout;

  constructor(ctx: any, env: Env) {
    const workspaceId = (ctx.id.name ?? "default:default").split(":")[0]!;
    this.fanout = new WorkspaceFanout({
      workspaceId,
      schemaVersion: Number(env.SCHEMA_VERSION ?? "1"),
      minClientSchemaVersion: Number(env.MIN_CLIENT_SCHEMA_VERSION ?? "1"),
      commitMultiUserToSequencer: async (entries) => {
        const seqId = env.SEQUENCER.idFromName(workspaceId);
        const stub = env.SEQUENCER.get(seqId);
        const res = await stub.fetch("https://sequencer.internal/commit-multi", {
          method: "POST",
          body: JSON.stringify(entries),
        });
        return (await res.json()) as any;
      },
      commitToSequencer: async (params) => {
        const seqId = env.SEQUENCER.idFromName(workspaceId);
        const stub = env.SEQUENCER.get(seqId);
        const res = await stub.fetch("https://sequencer.internal/commit", {
          method: "POST",
          body: JSON.stringify(params),
        });
        return (await res.json()) as any;
      },
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/broadcast" && request.method === "POST") {
      const batch = (await request.json()) as any;
      this.fanout.broadcastBatch(batch);
      return new Response("ok");
    }
    if (request.headers.get("Upgrade") === "websocket") {
      const pair = new (globalThis as any).WebSocketPair();
      const [client, server] = Object.values(pair) as [any, any];
      server.accept();
      const userId = request.headers.get("x-syncbase-user") ?? "anonymous";
      const groups = (request.headers.get("x-syncbase-groups") ?? "").split(",").filter(Boolean);
      this.fanout.acceptSocket(server, {
        clientId: url.searchParams.get("clientId") ?? crypto.randomUUID(),
        userId,
        syncGroups: groups,
        lastSeq: Number(url.searchParams.get("lastSeq") ?? "0"),
        subscriptions: [],
      });
      server.addEventListener("message", (ev: MessageEvent) => {
        void this.fanout.handleMessage(server, ev.data);
      });
      server.addEventListener("close", () => this.fanout.handleClose(server));
      return new Response(null, { status: 101, webSocket: client } as any);
    }
    return new Response("Not Found", { status: 404 });
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const wasm = getWasm();
    const worker = createSyncbaseWorker<Env>({
      schema: SCHEMA,
      segmentCodec: createWasmSegmentCodec(wasm),
      schemaVersion: Number(env.SCHEMA_VERSION ?? "1"),
      minClientSchemaVersion: Number(env.MIN_CLIENT_SCHEMA_VERSION ?? "1"),
      authenticate: createJwtAuthenticator<Env>({ getSecret: (e) => e.JWT_SECRET }),
      getR2: (e) => e.SYNCBASE_R2,
      maxFileBytes: Number(env.SYNCBASE_MAX_FILE_BYTES ?? "0"),
      getFileSigningSecret: (e) => e.JWT_SECRET,
      getSequencer: (e, workspaceId) => {
        const stub = e.SEQUENCER.get(e.SEQUENCER.idFromName(workspaceId));
        return {
          async commitBatch(params) {
            const r = await stub.fetch("https://sequencer.internal/commit", {
              method: "POST",
              body: JSON.stringify(params),
            });
            return (await r.json()) as any;
          },
          async readDelta(afterSeq, syncGroups, options) {
            const r = await stub.fetch("https://sequencer.internal/delta", {
              method: "POST",
              body: JSON.stringify({ afterSeq, syncGroups, options }),
            });
            return (await r.json()) as any;
          },
          async readHotRows(syncGroups, model) {
            const r = await stub.fetch("https://sequencer.internal/hot-rows", {
              method: "POST",
              body: JSON.stringify({ syncGroups, model }),
            });
            return (await r.json()) as any;
          },
          async getMigrationStatus() {
            const r = await stub.fetch("https://sequencer.internal/migration-status");
            return (await r.json()) as any;
          },
        };
      },
      upgradeToFanout: (req, e, auth, shardKey) => {
        const stub = e.FANOUT.get(e.FANOUT.idFromName(`${auth.workspaceId}:${shardKey}`));
        const headers = new Headers(req.headers);
        headers.set("x-syncbase-user", auth.userId);
        headers.set("x-syncbase-groups", auth.syncGroups.join(","));
        return stub.fetch(new Request(req.url, { method: req.method, headers }));
      },
    });
    return worker.fetch(request, env);
  },

  async scheduled(_event: unknown, env: Env): Promise<void> {
    const workspaces = (env.COMPACT_WORKSPACES ?? "default")
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    for (const workspaceId of workspaces) {
      const stub = env.SEQUENCER.get(env.SEQUENCER.idFromName(workspaceId));
      await stub.fetch("https://sequencer.internal/compact", { method: "POST" });
    }
  },
};
