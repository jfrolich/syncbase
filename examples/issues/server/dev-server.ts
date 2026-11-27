import { Database } from "bun:sqlite";
import { existsSync } from "node:fs";
import path from "node:path";
import * as Y from "yjs";
import {
  SYNCBASE_BINARY_MIME,
  buildSchemaDescriptor,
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
import { ISSUES_COMMANDS, ISSUES_MODELS } from "../src/shared/models.ts";

function createSqliteAdapter(): SqlStorageLike {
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

function encodeYjsInitialText(text: string): Uint8Array {
  const doc = new Y.Doc();
  doc.getText("content").insert(0, text);
  return Y.encodeStateAsUpdate(doc);
}

const PORT = Number(process.env.PORT ?? process.env.SYNCBASE_PORT ?? 8787);
const DIST_DIR = path.resolve(import.meta.dir, "../dist");
const schema = buildSchemaDescriptor(ISSUES_MODELS);
const wasm = await loadSyncbaseWasm();
const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
const r2 = new MemoryR2Bucket();
const reader = new EdgeSegmentReader(r2, codec);
const doState: DurableObjectStateLike = { storage: { sql: createSqliteAdapter() } };

let fanout!: WorkspaceFanout;
const sequencer = new WorkspaceSequencer({
  workspaceId: "demo",
  schema,
  sql: createSqliteAdapter(),
  r2,
  segmentCodec: codec,
  commands: ISSUES_COMMANDS,
  flushThresholdEvents: 25,
  fanoutTargets: [
    {
      broadcastDelta: (batch, hashes) => fanout.broadcastDelta(batch, hashes),
    },
  ],
});
fanout = new WorkspaceFanout(doState, sequencer);

// Seed realistic Linear-like teams & issues and flush an initial immutable SBSEG001 segment to R2!
await sequencer.commitBatch({
  userId: "system",
  syncGroups: ["team:eng", "team:design", "team:infra"],
  mutations: [
    {
      localSeq: 1,
      clientEventId: "seed-team-eng",
      op: { op: "put", model: "Team", id: "eng", fields: { name: "Engineering", key: "ENG", color: "#6366f1" }, syncGroups: [] },
    },
    {
      localSeq: 2,
      clientEventId: "seed-team-design",
      op: { op: "put", model: "Team", id: "design", fields: { name: "Design", key: "DES", color: "#ec4899" }, syncGroups: [] },
    },
    {
      localSeq: 3,
      clientEventId: "seed-team-infra",
      op: { op: "put", model: "Team", id: "infra", fields: { name: "Infrastructure", key: "INF", color: "#14b8a6" }, syncGroups: [] },
    },
    {
      localSeq: 4,
      clientEventId: "seed-iss-1",
      op: {
        op: "put",
        model: "Issue",
        id: "iss-1",
        fields: {
          identifier: "ENG-101",
          title: "Stream immutable SBSEG001 blocks via R2 range reads",
          status: "in_progress",
          votes: 7,
          teamId: "eng",
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      localSeq: 5,
      clientEventId: "seed-iss-1-doc",
      op: {
        op: "crdtUpdate",
        model: "Issue",
        id: "iss-1",
        field: "description",
        update: encodeYjsInitialText(
          "Stateless Workers fetch only the 32-byte trailer, CRC32 footer, matching posting block, and target data block from R2.\n\nTry editing this rich-text Yjs document simultaneously in two tabs — concurrent edits merge commutatively!",
        ),
        syncGroups: ["team:eng"],
      },
    },
    {
      localSeq: 6,
      clientEventId: "seed-iss-2",
      op: {
        op: "put",
        model: "Issue",
        id: "iss-2",
        fields: {
          identifier: "ENG-102",
          title: "Wire OPFS SyncAccessHandle worker persistence",
          status: "backlog",
          votes: 4,
          teamId: "eng",
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      localSeq: 7,
      clientEventId: "seed-iss-2-doc",
      op: {
        op: "crdtUpdate",
        model: "Issue",
        id: "iss-2",
        field: "description",
        update: encodeYjsInitialText("Persist flushed L0 segments and manifest.json inside a dedicated browser Worker on OPFS."),
        syncGroups: ["team:eng"],
      },
    },
    {
      localSeq: 8,
      clientEventId: "seed-iss-3",
      op: {
        op: "put",
        model: "Issue",
        id: "iss-3",
        fields: {
          identifier: "DES-42",
          title: "Refine dark-mode keyboard shortcut hints & presence badges",
          status: "in_progress",
          votes: 5,
          teamId: "design",
        },
        syncGroups: ["team:design"],
      },
    },
    {
      localSeq: 9,
      clientEventId: "seed-iss-3-doc",
      op: {
        op: "crdtUpdate",
        model: "Issue",
        id: "iss-3",
        field: "description",
        update: encodeYjsInitialText("Ephemeral awareness cursors flow through FanoutDO without hitting the Sequencer WAL."),
        syncGroups: ["team:design"],
      },
    },
    {
      localSeq: 10,
      clientEventId: "seed-iss-4",
      op: {
        op: "put",
        model: "Issue",
        id: "iss-4",
        fields: {
          identifier: "INF-19",
          title: "Benchmark adaptive write batching at 5k concurrent sockets",
          status: "done",
          votes: 9,
          teamId: "infra",
        },
        syncGroups: ["team:infra"],
      },
    },
  ],
});
await sequencer.flushL0ToR2();

interface WsData {
  adapter?: HibernatableWebSocket;
  userId: string;
  syncGroups: string[];
  clientId: string;
}

function corsHeaders(extra?: Record<string, string>): Record<string, string> {
  return {
    "access-control-allow-origin": "*",
    "access-control-allow-methods": "GET, POST, OPTIONS",
    "access-control-allow-headers": "content-type, authorization, x-user",
    ...extra,
  };
}

function jsonWithBytes(payload: unknown, status = 200): Response {
  const body = JSON.stringify(payload, (_k, v) =>
    v instanceof Uint8Array ? { __u8: Array.from(v) } : v,
  );
  return new Response(body, {
    status,
    headers: corsHeaders({ "content-type": "application/json" }),
  });
}

function resolveUser(url: URL, req: Request) {
  const userId = url.searchParams.get("user") ?? req.headers.get("x-user") ?? "alice";
  const syncGroups =
    userId === "carol"
      ? ["team:design"]
      : ["team:eng", "team:design", "team:infra"];
  return { userId, syncGroups };
}

function respond(req: Request, payload: unknown): Response {
  if ((req.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_MIME)) {
    return new Response(encodeWire(payload), {
      headers: corsHeaders({ "content-type": SYNCBASE_BINARY_MIME }),
    });
  }
  return jsonWithBytes(payload);
}

const server = Bun.serve<WsData>({
  port: PORT,
  async fetch(req, srv) {
    if (req.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders() });
    }
    const url = new URL(req.url);
    const { userId, syncGroups } = resolveUser(url, req);

    if (url.pathname === "/sync/ws") {
      const clientId = url.searchParams.get("clientId") ?? crypto.randomUUID();
      const ok = srv.upgrade(req, { data: { userId, syncGroups, clientId } });
      if (ok) return undefined;
      return new Response("Upgrade failed", { status: 400 });
    }

    if (url.pathname === "/sync/bootstrap") {
      const hotRows = sequencer.readHotRows(syncGroups, "Team");
      const all = await reader.readBootstrap("demo", syncGroups, hotRows);
      // Bootstrap returns instant models (Team); partial models (Issue) load via /sync/partial + Suspense!
      const instantRows = all.rows.filter((r) => r.key.model === "Team");
      return respond(req, { rows: instantRows, headSeq: sequencer.manifest.headSeq });
    }

    if (url.pathname === "/sync/partial") {
      const model = url.searchParams.get("model") ?? "";
      const indexName = url.searchParams.get("index") ?? "";
      const keyValue = url.searchParams.get("value") ?? "";
      const hotRows = sequencer.readHotRows(syncGroups, model);
      const res = await reader.readPartial({
        workspaceId: "demo",
        model,
        indexName,
        keyValue,
        syncGroups,
        hotRows,
      });
      return respond(req, res);
    }

    if (url.pathname === "/sync/delta") {
      const lastSeq = Number(url.searchParams.get("lastSeq") ?? "0");
      return respond(req, await sequencer.readDelta(lastSeq, syncGroups));
    }

    if (url.pathname === "/api/stats") {
      return jsonWithBytes({
        manifest: sequencer.manifest,
        walSize: sequencer.walSize,
        r2Keys: r2.keys(),
        r2RangeReads: r2.rangeReadCount,
        r2FullReads: r2.fullReadCount,
        r2BytesRead: r2.bytesRead,
        sequencerRpcCount: fanout.sequencerRpcCount,
      });
    }

    if (url.pathname === "/api/compact" && req.method === "POST") {
      await sequencer.flushL0ToR2();
      const compacted = await compactWorkspaceR2({
        workspaceId: "demo",
        schema,
        r2,
        sequencer,
        codec,
      });
      return jsonWithBytes({ compacted, manifest: sequencer.manifest });
    }

    if (existsSync(DIST_DIR)) {
      const rel = url.pathname === "/" ? "index.html" : url.pathname.replace(/^\/+/, "");
      const filePath = path.resolve(DIST_DIR, rel);
      if (filePath.startsWith(DIST_DIR) && existsSync(filePath)) {
        return new Response(Bun.file(filePath));
      }
      const fallback = path.join(DIST_DIR, "index.html");
      if (existsSync(fallback)) return new Response(Bun.file(fallback));
    }

    return new Response("Syncbase Issues Dev Server", { headers: corsHeaders() });
  },
  websocket: {
    open(ws) {
      let att: unknown = null;
      const adapter: HibernatableWebSocket = {
        send: (msg) => ws.send(msg),
        close: (code, reason) => ws.close(code, reason),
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
      if (ws.data.adapter) {
        fanout.onWebSocketClose(ws.data.adapter);
      }
    },
  },
});

console.log(
  `[syncbase-issues] dev server listening on http://127.0.0.1:${server.port} (Rust syncbase-wasm + R2 segments + FanoutDO)`,
);
