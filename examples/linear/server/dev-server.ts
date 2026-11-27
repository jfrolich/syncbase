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
import { LINEAR_COMMANDS, LINEAR_MODELS } from "../src/shared/models.ts";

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

function yjsText(text: string): Uint8Array {
  const doc = new Y.Doc();
  doc.getText("content").insert(0, text);
  return Y.encodeStateAsUpdate(doc);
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

// Seed a realistic Linear workspace: Users, Teams, Cycles, Projects, Issues, Comments, Yjs docs!
const seedOps: Array<{ id: string; op: any }> = [
  // Users
  { id: "u-jaap", op: { op: "put", model: "User", id: "u-jaap", fields: { name: "Jaap Frolich", handle: "jaap", color: "#5e6ad2" }, syncGroups: [] } },
  { id: "u-elena", op: { op: "put", model: "User", id: "u-elena", fields: { name: "Elena Rostova", handle: "elena", color: "#e5484d" }, syncGroups: [] } },
  { id: "u-marcus", op: { op: "put", model: "User", id: "u-marcus", fields: { name: "Marcus Chen", handle: "marcus", color: "#30a46c" }, syncGroups: [] } },
  // Teams
  { id: "t-eng", op: { op: "put", model: "Team", id: "eng", fields: { name: "Sync Engine", key: "SYN", icon: "⚡", color: "#5e6ad2" }, syncGroups: [] } },
  { id: "t-des", op: { op: "put", model: "Team", id: "des", fields: { name: "Product Design", key: "DES", icon: "◈", color: "#e5484d" }, syncGroups: [] } },
  { id: "t-plt", op: { op: "put", model: "Team", id: "plt", fields: { name: "Cloud Platform", key: "PLT", icon: "▲", color: "#26b5ce" }, syncGroups: [] } },
  // Cycles
  { id: "cyc-14", op: { op: "put", model: "Cycle", id: "cyc-14", fields: { name: "Cycle 14", teamId: "eng", rangeLabel: "Nov 18 – Dec 1", active: true }, syncGroups: [] } },
  { id: "cyc-15", op: { op: "put", model: "Cycle", id: "cyc-15", fields: { name: "Cycle 15", teamId: "eng", rangeLabel: "Dec 2 – Dec 15", active: false }, syncGroups: [] } },
  // Projects
  { id: "proj-lsm", op: { op: "put", model: "Project", id: "proj-lsm", fields: { name: "R2 Segment Engine", status: "In Progress", color: "#5e6ad2", targetDate: "Dec 12" }, syncGroups: [] } },
  { id: "proj-crdt", op: { op: "put", model: "Project", id: "proj-crdt", fields: { name: "Collaborative Rich Text", status: "In Progress", color: "#26b5ce", targetDate: "Dec 20" }, syncGroups: [] } },
  // Sync Engine Issues
  {
    id: "syn-101",
    op: {
      op: "put", model: "Issue", id: "syn-101",
      fields: {
        identifier: "SYN-101", title: "Range-read posting blocks from R2 without loading full segments",
        status: "in_progress", priority: 1, estimate: 5, sortOrder: 100,
        labels: ["storage", "perf"], teamId: "eng", assigneeId: "u-jaap", cycleId: "cyc-14", projectId: "proj-lsm",
      },
      syncGroups: ["team:eng"],
    },
  },
  {
    id: "syn-101-doc",
    op: {
      op: "crdtUpdate", model: "Issue", id: "syn-101", field: "description",
      update: yjsText("## Goal\nKeep stateless edge Worker memory under 2 MB when serving `/sync/partial` from 100 MB R2 segments.\n\n## Plan\n1. Suffix-read 32-byte trailer (`SBSEG001`)\n2. Range-read CRC32-verified footer and cache per immutable segment\n3. Binary-search posting block + target data blocks"),
      syncGroups: ["team:eng"],
    },
  },
  {
    id: "syn-102",
    op: {
      op: "put", model: "Issue", id: "syn-102",
      fields: {
        identifier: "SYN-102", title: "Streaming k-way compaction on Cloudflare alarm + atomic manifest swap",
        status: "in_review", priority: 2, estimate: 8, sortOrder: 200,
        labels: ["storage", "cf"], teamId: "eng", assigneeId: "u-marcus", cycleId: "cyc-14", projectId: "proj-lsm",
      },
      syncGroups: ["team:eng"],
    },
  },
  {
    id: "syn-102-doc",
    op: {
      op: "crdtUpdate", model: "Issue", id: "syn-102", field: "description",
      update: yjsText("Merge L0 segments out-of-band and commit compaction via generation-checked manifest swap on SequencerDO."),
      syncGroups: ["team:eng"],
    },
  },
  {
    id: "syn-103",
    op: {
      op: "put", model: "Issue", id: "syn-103",
      fields: {
        identifier: "SYN-103", title: "Adaptive write coalescing in FanoutDO under reconnect storms",
        status: "todo", priority: 2, estimate: 3, sortOrder: 300,
        labels: ["realtime"], teamId: "eng", assigneeId: "u-jaap", cycleId: "cyc-14", projectId: "proj-lsm",
      },
      syncGroups: ["team:eng"],
    },
  },
  {
    id: "syn-104",
    op: {
      op: "put", model: "Issue", id: "syn-104",
      fields: {
        identifier: "SYN-104", title: "Commutative Yjs CRDT field compaction & checkpointing",
        status: "todo", priority: 3, estimate: 5, sortOrder: 400,
        labels: ["crdt"], teamId: "eng", assigneeId: "u-elena", cycleId: "cyc-14", projectId: "proj-crdt",
      },
      syncGroups: ["team:eng"],
    },
  },
  {
    id: "syn-105",
    op: {
      op: "put", model: "Issue", id: "syn-105",
      fields: {
        identifier: "SYN-105", title: "LRU dehydration of unwatched ReactiveCollections above 50k rows",
        status: "backlog", priority: 4, estimate: 3, sortOrder: 500,
        labels: ["memory", "client"], teamId: "eng", assigneeId: "u-marcus", cycleId: "cyc-15", projectId: "proj-lsm",
      },
      syncGroups: ["team:eng"],
    },
  },
  {
    id: "syn-106",
    op: {
      op: "put", model: "Issue", id: "syn-106",
      fields: {
        identifier: "SYN-106", title: "Custom zero-dependency signal core with React 19 Suspense support",
        status: "done", priority: 2, estimate: 5, sortOrder: 600,
        labels: ["react", "client"], teamId: "eng", assigneeId: "u-jaap", cycleId: "cyc-14", projectId: "proj-crdt",
      },
      syncGroups: ["team:eng"],
    },
  },
  // Design Issues
  {
    id: "des-201",
    op: {
      op: "put", model: "Issue", id: "des-201",
      fields: {
        identifier: "DES-201", title: "Command menu (Cmd+K) fuzzy scoring and keyboard shortcut badges",
        status: "in_progress", priority: 2, estimate: 3, sortOrder: 100,
        labels: ["ux"], teamId: "des", assigneeId: "u-elena", cycleId: "", projectId: "proj-crdt",
      },
      syncGroups: ["team:des"],
    },
  },
  {
    id: "des-202",
    op: {
      op: "put", model: "Issue", id: "des-202",
      fields: {
        identifier: "DES-202", title: "Kanban board column density & priority iconography",
        status: "done", priority: 3, estimate: 2, sortOrder: 200,
        labels: ["ui"], teamId: "des", assigneeId: "u-elena", cycleId: "", projectId: "",
      },
      syncGroups: ["team:des"],
    },
  },
  // Platform Issues
  {
    id: "plt-301",
    op: {
      op: "put", model: "Issue", id: "plt-301",
      fields: {
        identifier: "PLT-301", title: "Shrink syncbase_wasm_bg.wasm with wasm-opt -Oz and LTO strip",
        status: "todo", priority: 3, estimate: 2, sortOrder: 100,
        labels: ["wasm", "build"], teamId: "plt", assigneeId: "u-marcus", cycleId: "", projectId: "proj-lsm",
      },
      syncGroups: ["team:plt"],
    },
  },
  // Comments (partial loaded per issue!)
  {
    id: "cmt-1",
    op: {
      op: "put", model: "Comment", id: "cmt-1",
      fields: {
        issueId: "syn-101", teamId: "eng", authorId: "u-marcus",
        body: "Verified range reads only fetch 3 blocks on a 40-issue multi-block segment.",
        createdAt: Date.now() - 3600_000,
      },
      syncGroups: ["team:eng"],
    },
  },
  {
    id: "cmt-2",
    op: {
      op: "put", model: "Comment", id: "cmt-2",
      fields: {
        issueId: "syn-101", teamId: "eng", authorId: "u-elena",
        body: "Caching the decoded footer per immutable segment id drops repeat partial loads to 2 range reads.",
        createdAt: Date.now() - 1200_000,
      },
      syncGroups: ["team:eng"],
    },
  },
];

await sequencer.commitBatch({
  userId: "system",
  syncGroups: ["team:eng", "team:des", "team:plt"],
  mutations: seedOps.map((s, idx) => ({ localSeq: idx + 1, clientEventId: `seed-${s.id}`, op: s.op })),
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
      const rel = url.pathname === "/" ? "index.html" : url.pathname.replace(/^\/+/, "");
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
