import { Database } from "bun:sqlite";
import { existsSync } from "node:fs";
import path from "node:path";
import { SYNCBASE_BINARY_MIME, decodeWire, encodeWire, resolveSchema } from "@syncbase/client";
import {
  type DurableObjectStateLike,
  EdgeSegmentReader,
  type HibernatableWebSocket,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  answerDeclarativeRead,
  createWasmSegmentCodec,
  readInstantBootstrap,
} from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import lockfile from "../syncbase.lock.json";
import { DOCS_COMMANDS, DOCS_MODELS } from "../src/shared/models.ts";
import { DOCS_SEED_GROUPS, docsGroupsFor, docsSeedMutations, docsWriteCheck } from "./seed.ts";

function createSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    transactionSync: fn => db.transaction(fn).immediate(),
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
  };
}

const WORKSPACE = "docs-demo";
const PORT = Number(process.env.PORT ?? process.env.DOCS_PORT ?? 8893);
const DIST_DIR = path.resolve(import.meta.dir, "../dist");
const schema = resolveSchema({ models: DOCS_MODELS, lockfile }).schema;
const wasm = await loadSyncbaseWasm();
const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
const r2 = new MemoryR2Bucket();
const reader = new EdgeSegmentReader(r2, codec);
const doState: DurableObjectStateLike = { storage: { sql: createSqlite() } };

let fanout!: WorkspaceFanout;
const sequencer = new WorkspaceSequencer({
  workspaceId: WORKSPACE,
  schema,
  sql: createSqlite(),
  r2,
  segmentCodec: codec,
  commands: DOCS_COMMANDS,
  flushThresholdEvents: 30,
  // Sync groups decide what a person may touch at all; on top, guests may only comment.
  beforeWrite: ({ userId, op }) => {
    const verdict = docsWriteCheck(userId, op);
    return verdict === true ? { ok: true } : { ok: false, reason: `forbidden: ${verdict}` };
  },
  fanoutTargets: [{ broadcastDelta: (batch, hashes) => fanout.broadcastDelta(batch, hashes) }],
});
fanout = new WorkspaceFanout(doState, sequencer);

await sequencer.commitBatch({ userId: "system", syncGroups: DOCS_SEED_GROUPS, mutations: docsSeedMutations() });
await sequencer.flushL0ToR2();

interface WsData {
  adapter?: HibernatableWebSocket;
  userId: string;
  syncGroups: string[];
  clientId: string;
}

const INSTANT_MODELS = new Set(["Space", "DocPage"]);

function cors(extra?: Record<string, string>): Record<string, string> {
  return {
    "access-control-allow-origin": "*",
    "access-control-allow-methods": "GET, POST, OPTIONS",
    "access-control-allow-headers": "content-type, authorization, x-user",
    ...extra,
  };
}

function jsonWithBytes(payload: unknown): Response {
  return new Response(
    JSON.stringify(payload, (_k, v) => (v instanceof Uint8Array ? { __u8: Array.from(v) } : v)),
    { headers: cors({ "content-type": "application/json" }) },
  );
}

function respond(req: Request, payload: unknown): Response {
  if ((req.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_MIME)) {
    return new Response(encodeWire(payload), { headers: cors({ "content-type": SYNCBASE_BINARY_MIME }) });
  }
  return jsonWithBytes(payload);
}

const server = Bun.serve<WsData>({
  hostname: "127.0.0.1",
  port: PORT,
  async fetch(req, srv) {
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: cors() });
    const url = new URL(req.url);
    // Served directly under the launcher's prefix (`/docs/...`, `/docs/r/<room>/...`) too.
    url.pathname = url.pathname.replace(/^\/docs(\/r\/[^/]+)?(?=\/|$)/, "") || "/";
    // Demo identity: `?user=` (or `x-user`). A real deployment reads it from a signed token.
    const userId = url.searchParams.get("user") ?? req.headers.get("x-user") ?? "alice";
    const syncGroups = docsGroupsFor(userId);

    if (url.pathname === "/sync/ws") {
      const clientId = url.searchParams.get("clientId") ?? crypto.randomUUID();
      if (srv.upgrade(req, { data: { userId, syncGroups, clientId } })) return undefined;
      return new Response("Upgrade failed", { status: 400 });
    }
    if (url.pathname === "/sync/bootstrap") {
      return respond(
        req,
        await readInstantBootstrap({
          reader,
          workspaceId: WORKSPACE,
          schema,
          syncGroups,
          tail: (m) => sequencer.readTail(m),
          fallback: async () => {
            const boot = await reader.readBootstrap(WORKSPACE, syncGroups, sequencer.readHotRows(syncGroups));
            return { rows: boot.rows.filter((r) => INSTANT_MODELS.has(r.key.model)), headSeq: sequencer.manifest.headSeq };
          },
        }),
      );
    }
    if ((url.pathname === "/sync/query" || url.pathname === "/sync/aggregate") && req.method === "POST") {
      const r = await answerDeclarativeRead(req, { reader, workspaceId: WORKSPACE, schema, syncGroups, tail: (m) => sequencer.readTail(m) });
      if (r.status === 200) return respond(req, r.payload);
      return new Response(JSON.stringify(r.payload), { status: r.status, headers: cors({ "content-type": "application/json" }) });
    }
    if (url.pathname === "/sync/partial") {
      return respond(
        req,
        await reader.readPartial({
          workspaceId: WORKSPACE,
          model: url.searchParams.get("model") ?? "",
          indexName: url.searchParams.get("index") ?? "",
          keyValue: url.searchParams.get("value") ?? "",
          syncGroups,
          schema,
          tail: (m) => sequencer.readTail(m),
        }),
      );
    }
    if (url.pathname === "/sync/partial-batch" && req.method === "POST") {
      type PartialRequest = { model: string; indexName: string; keyValue: string };
      const ct = req.headers.get("content-type") ?? "";
      const body = ct.includes(SYNCBASE_BINARY_MIME)
        ? decodeWire<{ requests: PartialRequest[] }>(new Uint8Array(await req.arrayBuffer()))
        : ((await req.json()) as { requests?: PartialRequest[] });
      const reqs = Array.isArray(body?.requests) ? body.requests : [];
      const results = await Promise.all(
        reqs.map((r) =>
          reader.readPartial({ workspaceId: WORKSPACE, model: r.model, indexName: r.indexName, keyValue: r.keyValue, syncGroups, schema, tail: (m) => sequencer.readTail(m) }),
        ),
      );
      return respond(req, { results });
    }
    if (url.pathname === "/sync/delta") {
      return respond(req, await sequencer.readDelta(Number(url.searchParams.get("lastSeq") ?? "0"), syncGroups));
    }
    if (url.pathname === "/api/sync-groups") return jsonWithBytes(syncGroups);
    if (url.pathname === "/api/stats" || url.pathname === "/api/debug") {
      return jsonWithBytes({ user: userId, syncGroups, manifest: sequencer.manifest, walSize: sequencer.walSize, sequencerRpcCount: fanout.sequencerRpcCount });
    }
    if (existsSync(DIST_DIR)) {
      // Asset URLs in the build are relative, so under a deep link (`/page/x`) they are requested below it.
      const assets = url.pathname.lastIndexOf("/assets/");
      const rel = url.pathname === "/" ? "index.html" : url.pathname.slice(Math.max(assets, 0)).replace(/^\/+/, "");
      const filePath = path.resolve(DIST_DIR, rel);
      if (filePath.startsWith(DIST_DIR) && existsSync(filePath) && !filePath.endsWith("/")) {
        return new Response(Bun.file(filePath));
      }
      const fallback = path.join(DIST_DIR, "index.html");
      if (existsSync(fallback)) return new Response(Bun.file(fallback));
    }
    return new Response("Syncbase Docs Server", { headers: cors() });
  },
  websocket: {
    open(ws) {
      let att: unknown = null;
      const adapter: HibernatableWebSocket = {
        send: (m) => ws.send(m),
        close: (c, r) => ws.close(c, r),
        serializeAttachment: (a) => {
          att = JSON.parse(JSON.stringify(a));
        },
        deserializeAttachment: () => att,
      };
      ws.data.adapter = adapter;
      fanout.acceptClient(adapter, { clientId: ws.data.clientId, userId: ws.data.userId, syncGroups: ws.data.syncGroups, subscriptions: [] });
    },
    async message(ws, msg) {
      if (ws.data.adapter) await fanout.onWebSocketMessage(ws.data.adapter, typeof msg === "string" ? msg : new Uint8Array(msg));
    },
    close(ws) {
      if (ws.data.adapter) fanout.onWebSocketClose(ws.data.adapter);
    },
  },
});

console.log(`[syncbase-docs] listening on http://127.0.0.1:${server.port}`);
