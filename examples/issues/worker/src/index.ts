/**
 * Cloudflare Worker + Durable Objects + R2 entrypoint for the Issues demo.
 *
 * Uses:
 * - `SequencerDO` (SQLite hot WAL + manifest + L0 segment flush to R2 via Rust WASM + DO alarm compaction)
 * - `FanoutDO` (hibernated WebSockets + SBW1 binary wire framing + sync-group/subscription filtering + awareness + adaptive batching)
 * - `createSyncbaseWorker` (stateless edge reads directly from R2 segments via HTTP Range reads + Edge Cache API)
 */
import {
  type RowKey,
  type RowState,
  SYNCBASE_BINARY_MIME,
  type ServerBatch,
  resolveSchema,
  decodeWire,
  encodeWire,
} from "@syncbase/client";
import {
  type CommitBatchEntry,
  type DurableObjectStateLike,
  type HibernatableWebSocket,
  type R2BucketLike,
  type TailSnapshot,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createSyncbaseWorker,
  createWasmSegmentCodec,
} from "@syncbase/cf";
import { initSyncbaseWasmSync } from "@syncbase/wasm";
// Cloudflare Workers statically bundle `.wasm` imports as `WebAssembly.Module`.
import wasmModule from "../../../../packages/wasm/pkg/syncbase_wasm_bg.wasm";
import lockfile from "../../syncbase.lock.json";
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

const schema = resolveSchema({ models: ISSUES_MODELS, lockfile }).schema;

function getWasmCodec() {
  const wasm = initSyncbaseWasmSync(wasmModule as WebAssembly.Module);
  return createWasmSegmentCodec(wasm, { blockSize: 1024 });
}

function wireRes(payload: unknown): Response {
  return new Response(encodeWire(payload), {
    headers: { "content-type": SYNCBASE_BINARY_MIME },
  });
}

async function readWire<T>(req: Request | Response): Promise<T> {
  const ct = req.headers.get("content-type") ?? "";
  if (ct.includes(SYNCBASE_BINARY_MIME)) {
    return decodeWire<T>(new Uint8Array(await req.arrayBuffer()));
  }
  return (await req.json()) as T;
}

export class SequencerDO {
  private readonly _ctx: DurableObjectStateLike;
  private readonly _sequencer: WorkspaceSequencer;
  private readonly _env: Env;

  constructor(ctx: DurableObjectStateLike, env: Env) {
    this._ctx = ctx;
    this._env = env;
    this._sequencer = new WorkspaceSequencer({
      workspaceId: "demo",
      schema,
      sql: {
        exec: (q, ...b) => ctx.storage.sql.exec(q, ...b),
        transactionSync: ctx.storage.transactionSync
          ? (fn) => ctx.storage.transactionSync!(fn)
          : undefined,
      },
      r2: env.SEGMENTS_BUCKET,
      segmentCodec: getWasmCodec(),
      commands: ISSUES_COMMANDS,
      flushThresholdEvents: 50,
      flushMode: "background",
      fanoutMode: "background",
      waitUntil: ctx.waitUntil ? (p) => ctx.waitUntil!(p) : undefined,
      fanoutTargets: [
        {
          async broadcastDelta(batch, hashes) {
            const fanoutStub = env.FANOUT.get(env.FANOUT.idFromName("demo:default"));
            await fanoutStub.fetch("https://internal/broadcast", {
              method: "POST",
              headers: { "content-type": SYNCBASE_BINARY_MIME },
              body: encodeWire({ batch, hashes }),
            });
          },
        },
      ],
    });
  }

  async alarm(): Promise<void> {
    await this._sequencer.flushL0ToR2();
    if (this._sequencer.manifest.segments.length >= 2) {
      await compactWorkspaceR2({
        workspaceId: "demo",
        schema,
        r2: this._env.SEGMENTS_BUCKET,
        sequencer: this._sequencer,
        codec: getWasmCodec(),
      });
    }
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/commit" && request.method === "POST") {
      const payload = await readWire<CommitBatchEntry>(request);
      const res = await this._sequencer.commitBatch(payload);
      if (this._sequencer.manifest.segments.length >= 4) {
        await this._ctx.storage.setAlarm?.(Date.now() + 5_000);
      }
      return wireRes(res);
    }
    if (url.pathname === "/commit-multi" && request.method === "POST") {
      const entries = await readWire<CommitBatchEntry[]>(request);
      const res = await this._sequencer.commitMultiUserBatch(entries);
      if (this._sequencer.manifest.segments.length >= 4) {
        await this._ctx.storage.setAlarm?.(Date.now() + 5_000);
      }
      return wireRes(res);
    }
    if (url.pathname === "/tail") {
      return wireRes(await this._sequencer.readTail(url.searchParams.get("model") ?? ""));
    }
    if (url.pathname === "/hot") {
      const groups = (url.searchParams.get("syncGroups") ?? "").split(",").filter(Boolean);
      const model = url.searchParams.get("model") ?? undefined;
      return wireRes(this._sequencer.readHotRows(groups, model));
    }
    if (url.pathname === "/delta") {
      const afterSeq = Number(url.searchParams.get("lastSeq") ?? "0");
      const groups = (url.searchParams.get("syncGroups") ?? "").split(",").filter(Boolean);
      return wireRes(await this._sequencer.readDelta(afterSeq, groups));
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
    this._fanout = new WorkspaceFanout(
      ctx,
      {
        async commitBatch(params) {
          const res = await seqStub.fetch("https://internal/commit", {
            method: "POST",
            headers: { "content-type": SYNCBASE_BINARY_MIME },
            body: encodeWire(params),
          });
          return readWire<ServerBatch>(res);
        },
        async commitMultiUserBatch(entries) {
          const res = await seqStub.fetch("https://internal/commit-multi", {
            method: "POST",
            headers: { "content-type": SYNCBASE_BINARY_MIME },
            body: encodeWire(entries),
          });
          return readWire<ServerBatch>(res);
        },
      },
      { schema },
    );
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/broadcast" && request.method === "POST") {
      const { batch, hashes } = await readWire<{
        batch: ServerBatch;
        hashes: Record<number, number[]>;
      }>(request);
      await this._fanout.broadcastDelta(batch, hashes);
      return new Response("ok");
    }
    if (request.headers.get("upgrade")?.toLowerCase() === "websocket") {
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

  async webSocketMessage(ws: HibernatableWebSocket, message: string | ArrayBuffer): Promise<void> {
    await this._fanout.onWebSocketMessage(ws, message);
  }

  async webSocketClose(ws: HibernatableWebSocket): Promise<void> {
    this._fanout.onWebSocketClose(ws);
  }
}

const syncWorker = createSyncbaseWorker<Env>({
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
          headers: { "content-type": SYNCBASE_BINARY_MIME },
          body: encodeWire(params),
        });
        return readWire<ServerBatch>(res);
      },
      async readDelta(afterSeq, syncGroups) {
        const qs = new URLSearchParams({
          lastSeq: String(afterSeq),
          syncGroups: syncGroups.join(","),
        });
        const res = await stub.fetch(`https://internal/delta?${qs.toString()}`);
        return readWire<ServerBatch>(res);
      },
      async readHotRows(syncGroups, model) {
        const qs = new URLSearchParams({ syncGroups: syncGroups.join(",") });
        if (model) qs.set("model", model);
        const res = await stub.fetch(`https://internal/hot?${qs.toString()}`);
        return readWire<Array<{ key: RowKey; row: RowState }>>(res);
      },
      async readTail(model) {
        const res = await stub.fetch(`https://internal/tail?${new URLSearchParams({ model }).toString()}`);
        return readWire<Record<string, TailSnapshot>>(res);
      },
    };
  },
  async upgradeToFanout(request, env, auth) {
    const stub = env.FANOUT.get(env.FANOUT.idFromName(`${auth.workspaceId}:default`));
    const headers = new Headers(request.headers);
    headers.set("x-syncbase-user", auth.userId);
    headers.set("x-syncbase-groups", auth.syncGroups.join(","));
    return stub.fetch(new Request(request.url, { headers }));
  },
});

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/api/compact" && request.method === "POST") {
      const stub = env.SEQUENCER.get(env.SEQUENCER.idFromName("demo"));
      return stub.fetch("https://internal/compact", { method: "POST" });
    }
    if (url.pathname === "/health") {
      return Response.json({ ok: true, runtime: "cloudflare-workers-do-r2-wasm" });
    }
    return syncWorker.fetch(request, env);
  },
};
