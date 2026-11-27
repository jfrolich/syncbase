/**
 * Cloudflare Worker + Durable Objects + R2 entrypoint for the Issues demo.
 *
 * Uses:
 * - `SequencerDO` (SQLite hot WAL + manifest + L0 segment flush to R2 via Rust WASM)
 * - `FanoutDO` (hibernated WebSockets + sync-group/subscription filtering + awareness + adaptive batching)
 * - `createSyncbaseWorker` (stateless edge reads directly from R2 segments via range reads)
 */
import { buildSchemaDescriptor, type PendingMutation, type ServerBatch } from "@syncbase/client";
import {
  type DurableObjectStateLike,
  type HibernatableWebSocket,
  type R2BucketLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createSyncbaseWorker,
  createWasmSegmentCodec,
} from "@syncbase/cf";
import { initSyncbaseWasmSync } from "@syncbase/wasm";
// Cloudflare Workers statically bundle `.wasm` imports as `WebAssembly.Module`.
// @ts-expect-error Cloudflare Workers wasm module import
import wasmModule from "@syncbase/wasm/syncbase_wasm_bg.wasm";
import { ISSUES_COMMANDS, ISSUES_MODELS } from "../../src/shared/models.ts";

interface Env {
  SEQUENCER: DurableObjectNamespaceLike;
  FANOUT: DurableObjectNamespaceLike;
  SEGMENTS_BUCKET: R2BucketLike;
}

interface DurableObjectNamespaceLike {
  idFromName(name: string): unknown;
  get(id: unknown): { fetch(input: Request | string, init?: RequestInit): Promise<Response> };
}

const schema = buildSchemaDescriptor(ISSUES_MODELS);

function getWasmCodec() {
  const wasm = initSyncbaseWasmSync(wasmModule as WebAssembly.Module);
  return createWasmSegmentCodec(wasm);
}

export class SequencerDO {
  private readonly _sequencer: WorkspaceSequencer;
  private readonly _env: Env;

  constructor(ctx: DurableObjectStateLike, env: Env) {
    this._env = env;
    this._sequencer = new WorkspaceSequencer({
      workspaceId: "demo",
      schema,
      sql: ctx.storage.sql,
      r2: env.SEGMENTS_BUCKET,
      segmentCodec: getWasmCodec(),
      commands: ISSUES_COMMANDS,
      flushThresholdEvents: 50,
      fanoutTargets: [
        {
          async broadcastDelta(batch, hashes) {
            const fanoutStub = env.FANOUT.get(env.FANOUT.idFromName("demo:default"));
            await fanoutStub.fetch("https://internal/broadcast", {
              method: "POST",
              body: JSON.stringify({ batch, hashes }),
            });
          },
        },
      ],
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/commit" && request.method === "POST") {
      const payload = (await request.json()) as {
        userId: string;
        syncGroups: string[];
        mutations: PendingMutation[];
      };
      const res = await this._sequencer.commitBatch(payload);
      return Response.json(res);
    }
    if (url.pathname === "/delta") {
      const afterSeq = Number(url.searchParams.get("lastSeq") ?? "0");
      const groups = (url.searchParams.get("syncGroups") ?? "").split(",").filter(Boolean);
      return Response.json(await this._sequencer.readDelta(afterSeq, groups));
    }
    if (url.pathname === "/compact" && request.method === "POST") {
      await this._sequencer.flushL0ToR2();
      const meta = await compactWorkspaceR2({
        workspaceId: "demo",
        schema,
        r2: this._env.SEGMENTS_BUCKET,
        sequencer: this._sequencer,
        codec: getWasmCodec(),
      });
      return Response.json({ compacted: meta, manifest: this._sequencer.manifest });
    }
    return new Response("Not Found", { status: 404 });
  }
}

export class FanoutDO {
  private readonly _fanout: WorkspaceFanout;

  constructor(ctx: DurableObjectStateLike, env: Env) {
    const seqStub = env.SEQUENCER.get(env.SEQUENCER.idFromName("demo"));
    this._fanout = new WorkspaceFanout(ctx, {
      async commitBatch(params) {
        const res = await seqStub.fetch("https://internal/commit", {
          method: "POST",
          body: JSON.stringify(params),
        });
        return (await res.json()) as ServerBatch;
      },
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/broadcast" && request.method === "POST") {
      const { batch, hashes } = (await request.json()) as {
        batch: ServerBatch;
        hashes: Record<number, number[]>;
      };
      await this._fanout.broadcastDelta(batch, hashes);
      return new Response("ok");
    }
    if (request.headers.get("upgrade") === "websocket") {
      const pair = new (globalThis as any).WebSocketPair();
      const [client, server] = Object.values(pair) as [WebSocket, HibernatableWebSocket];
      const userId = request.headers.get("x-syncbase-user") ?? "anonymous";
      const syncGroups = (request.headers.get("x-syncbase-groups") ?? "").split(",").filter(Boolean);
      const clientId = url.searchParams.get("clientId") ?? crypto.randomUUID();
      this._fanout.acceptClient(server, {
        clientId,
        userId,
        syncGroups,
        subscriptions: [],
      });
      return new Response(null, { status: 101, webSocket: client } as ResponseInit);
    }
    return new Response("Not Found", { status: 404 });
  }

  async webSocketMessage(ws: HibernatableWebSocket, message: string): Promise<void> {
    await this._fanout.onWebSocketMessage(ws, message);
  }

  async webSocketClose(ws: HibernatableWebSocket): Promise<void> {
    this._fanout.onWebSocketClose(ws);
  }
}

export default createSyncbaseWorker<Env>({
  schema,
  segmentCodec: getWasmCodec(),
  async authenticate(request) {
    const url = new URL(request.url);
    const userId = url.searchParams.get("user") ?? request.headers.get("x-user") ?? "alice";
    const syncGroups =
      userId === "carol"
        ? ["team:design"]
        : ["team:eng", "team:design", "team:infra"];
    return { workspaceId: "demo", userId, syncGroups };
  },
  getR2: (env) => env.SEGMENTS_BUCKET,
  getSequencer(env, workspaceId) {
    const stub = env.SEQUENCER.get(env.SEQUENCER.idFromName(workspaceId));
    return {
      async commitBatch(params) {
        const res = await stub.fetch("https://internal/commit", {
          method: "POST",
          body: JSON.stringify(params),
        });
        return (await res.json()) as ServerBatch;
      },
      async readDelta(afterSeq, syncGroups) {
        const qs = new URLSearchParams({
          lastSeq: String(afterSeq),
          syncGroups: syncGroups.join(","),
        });
        const res = await stub.fetch(`https://internal/delta?${qs.toString()}`);
        return (await res.json()) as ServerBatch;
      },
      readHotRows() {
        return [];
      },
    };
  },
  async upgradeToFanout(request, env, auth, shardKey) {
    const stub = env.FANOUT.get(env.FANOUT.idFromName(`${auth.workspaceId}:${shardKey}`));
    const headers = new Headers(request.headers);
    headers.set("x-syncbase-user", auth.userId);
    headers.set("x-syncbase-groups", auth.syncGroups.join(","));
    return stub.fetch(new Request(request.url, { headers }));
  },
});
