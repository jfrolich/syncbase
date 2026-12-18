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
import { SPREADSHEET_COMMANDS, SPREADSHEET_MODELS } from "../src/shared/models.ts";
import { SPREADSHEET_SEED_GROUPS, spreadsheetSeedMutations } from "./seed.ts";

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

const PORT = Number(process.env.PORT ?? process.env.SPREADSHEET_PORT ?? 8894);
const WORKSPACE = "spreadsheet-demo";
const DIST_DIR = path.resolve(import.meta.dir, "../dist");
const schema = resolveSchema({ models: SPREADSHEET_MODELS, lockfile }).schema;
const INSTANT_MODELS = new Set(Object.values(schema.models).filter((m) => m.loadStrategy === "instant").map((m) => m.name));
const SYNC_GROUPS = SPREADSHEET_SEED_GROUPS;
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
  commands: SPREADSHEET_COMMANDS,
  flushThresholdEvents: 30,
  fanoutTargets: [{ broadcastDelta: (batch, hashes) => fanout.broadcastDelta(batch, hashes) }],
});
fanout = new WorkspaceFanout(doState, sequencer);

await sequencer.commitBatch({ userId: "system", syncGroups: SYNC_GROUPS, mutations: spreadsheetSeedMutations() });
await sequencer.flushL0ToR2();

interface WsData {
  adapter?: HibernatableWebSocket;
  userId: string;
  syncGroups: string[];
  clientId: string;
}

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

type PartialRequest = { model: string; indexName: string; keyValue: string };

const readPartial = (r: PartialRequest, syncGroups: string[]) =>
  reader.readPartial({ workspaceId: WORKSPACE, model: r.model, indexName: r.indexName, keyValue: r.keyValue, syncGroups, schema, tail: (m) => sequencer.readTail(m) });

const server = Bun.serve<WsData>({
  hostname: "127.0.0.1",
  port: PORT,
  async fetch(req, srv) {
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: cors() });
    const url = new URL(req.url);
    const userId = url.searchParams.get("user") ?? req.headers.get("x-user") ?? "jaap";
    const syncGroups = SYNC_GROUPS;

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
      const p = url.searchParams;
      return respond(req, await readPartial({ model: p.get("model") ?? "", indexName: p.get("index") ?? "", keyValue: p.get("value") ?? "" }, syncGroups));
    }
    if (url.pathname === "/sync/partial-batch" && req.method === "POST") {
      const ct = req.headers.get("content-type") ?? "";
      const body = ct.includes(SYNCBASE_BINARY_MIME)
        ? decodeWire<{ requests: PartialRequest[] }>(new Uint8Array(await req.arrayBuffer()))
        : ((await req.json()) as { requests?: PartialRequest[] });
      const reqs = Array.isArray(body?.requests) ? body.requests : [];
      return respond(req, { results: await Promise.all(reqs.map((r) => readPartial(r, syncGroups))) });
    }
    if (url.pathname === "/sync/delta") {
      return respond(req, await sequencer.readDelta(Number(url.searchParams.get("lastSeq") ?? "0"), syncGroups));
    }
    if (url.pathname === "/api/sync-groups") return jsonWithBytes(syncGroups);
    if (url.pathname === "/api/stats" || url.pathname === "/api/debug") {
      return jsonWithBytes({
        manifest: sequencer.manifest,
        walSize: sequencer.walSize,
        r2RangeReads: r2.rangeReadCount,
        sequencerRpcCount: fanout.sequencerRpcCount,
      });
    }
    if (existsSync(DIST_DIR)) {
      // Asset URLs in the build are relative, so under a prefix (`/spreadsheet/r/<room>/`) they are requested below it.
      const assets = url.pathname.lastIndexOf("/assets/");
      const rel = assets >= 0 ? url.pathname.slice(assets).replace(/^\/+/, "") : "index.html";
      const filePath = path.resolve(DIST_DIR, rel);
      if (filePath.startsWith(DIST_DIR) && existsSync(filePath)) return new Response(Bun.file(filePath));
      return new Response(Bun.file(path.join(DIST_DIR, "index.html")));
    }
    return new Response("Syncbase Spreadsheet Server (run `bun run build:web` for the app)", { headers: cors() });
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

console.log(`[syncbase-spreadsheet] listening on http://127.0.0.1:${server.port}`);
