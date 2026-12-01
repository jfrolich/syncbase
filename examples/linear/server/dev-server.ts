import { Database } from "bun:sqlite";
import { existsSync } from "node:fs";
import path from "node:path";
import {
  SYNCBASE_BINARY_MIME,
  buildSchemaDescriptor,
  decodeWire,
  encodeWire,
} from "@syncbase/client";
import {
  type DurableObjectStateLike,
  EdgeSegmentReader,
  type HibernatableWebSocket,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
} from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { LINEAR_COMMANDS, LINEAR_MODELS } from "../src/shared/models.ts";
import { LINEAR_SEED_GROUPS, linearSeedMutations } from "./seed.ts";

function createSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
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

const PORT = Number(process.env.PORT ?? process.env.LINEAR_PORT ?? 8888);
const DIST_DIR = path.resolve(import.meta.dir, "../dist");
const schema = buildSchemaDescriptor(LINEAR_MODELS);
const wasm = await loadSyncbaseWasm();
const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
const r2 = new MemoryR2Bucket();
const reader = new EdgeSegmentReader(r2, codec);
const doState: DurableObjectStateLike = { storage: { sql: createSqlite() } };

let fanout!: WorkspaceFanout;
const sequencer = new WorkspaceSequencer({
  workspaceId: "linear-demo",
  schema,
  sql: createSqlite(),
  r2,
  segmentCodec: codec,
  commands: LINEAR_COMMANDS,
  flushThresholdEvents: 30,
  fanoutTargets: [
    { broadcastDelta: (batch, hashes) => fanout.broadcastDelta(batch, hashes) },
  ],
});
fanout = new WorkspaceFanout(doState, sequencer);

await sequencer.commitBatch({
  userId: "system",
  syncGroups: LINEAR_SEED_GROUPS,
  mutations: linearSeedMutations(),
});
await sequencer.flushL0ToR2();

interface WsData {
  adapter?: HibernatableWebSocket;
  userId: string;
  syncGroups: string[];
  clientId: string;
}

const INSTANT_MODELS = new Set(["User", "Team", "Cycle", "Project"]);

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
    return new Response(encodeWire(payload), {
      headers: cors({ "content-type": SYNCBASE_BINARY_MIME }),
    });
  }
  return jsonWithBytes(payload);
}

const server = Bun.serve<WsData>({
  hostname: "127.0.0.1",
  port: PORT,
  async fetch(req, srv) {
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: cors() });
    const url = new URL(req.url);
    const userId = url.searchParams.get("user") ?? req.headers.get("x-user") ?? "jaap";
    const syncGroups = ["team:eng", "team:des", "team:plt"];

    if (url.pathname === "/sync/ws") {
      const clientId = url.searchParams.get("clientId") ?? crypto.randomUUID();
      if (srv.upgrade(req, { data: { userId, syncGroups, clientId } })) return undefined;
      return new Response("Upgrade failed", { status: 400 });
    }
    if (url.pathname === "/sync/bootstrap") {
      const hot = sequencer.readHotRows(syncGroups);
      const boot = await reader.readBootstrap("linear-demo", syncGroups, hot);
      return respond(req, {
        rows: boot.rows.filter((r) => INSTANT_MODELS.has(r.key.model)),
        headSeq: sequencer.manifest.headSeq,
      });
    }
    if (url.pathname === "/sync/partial") {
      const model = url.searchParams.get("model") ?? "";
      const indexName = url.searchParams.get("index") ?? "";
      const keyValue = url.searchParams.get("value") ?? "";
      const hot = sequencer.readHotRows(syncGroups, model);
      return respond(
        req,
        await reader.readPartial({
          workspaceId: "linear-demo",
          model,
          indexName,
          keyValue,
          syncGroups,
          hotRows: hot,
        }),
      );
    }
    if (url.pathname === "/sync/partial-batch" && req.method === "POST") {
      const ct = req.headers.get("content-type") ?? "";
      const body = ct.includes(SYNCBASE_BINARY_MIME)
        ? decodeWire<{ requests: Array<{ model: string; indexName: string; keyValue: string }> }>(
            new Uint8Array(await req.arrayBuffer()),
          )
        : ((await req.json()) as {
            requests?: Array<{ model: string; indexName: string; keyValue: string }>;
          });
      const reqs = Array.isArray(body?.requests) ? body.requests : [];
      const hotByModel = new Map<string, ReturnType<typeof sequencer.readHotRows>>();
      for (const r of reqs) {
        if (!hotByModel.has(r.model)) {
          hotByModel.set(r.model, sequencer.readHotRows(syncGroups, r.model));
        }
      }
      const results = await Promise.all(
        reqs.map((r) =>
          reader.readPartial({
            workspaceId: "linear-demo",
            model: r.model,
            indexName: r.indexName,
            keyValue: r.keyValue,
            syncGroups,
            hotRows: hotByModel.get(r.model)!,
          }),
        ),
      );
      return respond(req, { results });
    }
    if (url.pathname === "/sync/delta") {
      return respond(
        req,
        await sequencer.readDelta(Number(url.searchParams.get("lastSeq") ?? "0"), syncGroups),
      );
    }
    if (url.pathname === "/api/stats") {
      return jsonWithBytes({
        manifest: sequencer.manifest,
        walSize: sequencer.walSize,
        r2RangeReads: r2.rangeReadCount,
        sequencerRpcCount: fanout.sequencerRpcCount,
      });
    }
    if (url.pathname === "/api/compact" && req.method === "POST") {
      await sequencer.flushL0ToR2();
      const compacted = await compactWorkspaceR2({
        workspaceId: "linear-demo",
        schema,
        r2,
        sequencer,
        codec,
      });
      return jsonWithBytes({ compacted, manifest: sequencer.manifest });
    }
    if (existsSync(DIST_DIR)) {
      // Asset URLs in the build are relative, so under a deep link (`/team/eng/issue/x`) they are requested below it.
      const assets = url.pathname.lastIndexOf("/assets/");
      const rel =
        url.pathname === "/" ? "index.html" : url.pathname.slice(Math.max(assets, 0)).replace(/^\/+/, "");
      const filePath = path.resolve(DIST_DIR, rel);
      if (filePath.startsWith(DIST_DIR) && existsSync(filePath)) {
        return new Response(Bun.file(filePath));
      }
      const fallback = path.join(DIST_DIR, "index.html");
      if (existsSync(fallback)) return new Response(Bun.file(fallback));
    }
    return new Response("Syncbase Linear Clone Server", { headers: cors() });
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
      fanout.acceptClient(adapter, {
        clientId: ws.data.clientId,
        userId: ws.data.userId,
        syncGroups: ws.data.syncGroups,
        subscriptions: [],
      });
    },
    async message(ws, msg) {
      if (ws.data.adapter) {
        const frame = typeof msg === "string" ? msg : new Uint8Array(msg);
        await fanout.onWebSocketMessage(ws.data.adapter, frame);
      }
    },
    close(ws) {
      if (ws.data.adapter) fanout.onWebSocketClose(ws.data.adapter);
    },
  },
});

console.log(`[syncbase-linear] listening on http://127.0.0.1:${server.port}`);
