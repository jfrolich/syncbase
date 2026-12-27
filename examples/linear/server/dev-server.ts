import { Database } from "bun:sqlite";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import {
  type PendingMutation,
  SYNCBASE_BINARY_MIME,
  decodeWire,
  encodeWire,
  resolveSchema,
} from "@syncbase/client";
import {
  type DurableObjectStateLike,
  EdgeSegmentReader,
  type HibernatableWebSocket,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  answerDeclarativeRead,
  compactIndexUntilDone,
  compactWorkspaceR2,
  createWasmSegmentCodec,
  readInstantBootstrap,
  wrapR2Bucket,
  namedUser,
} from "@syncbase/cf";
import { FileSystemObjectStore } from "@syncbase/node";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import lockfile from "../syncbase.lock.json";
import { LINEAR_COMMANDS, LINEAR_MODELS, TEAM_IDS } from "../src/shared/models.ts";
import type { JiraWorkspaceInfo } from "./jira/load.ts";
import { LINEAR_SEED_GROUPS, bulkIssueId, linearBulkIssueMutations, linearSeedMutations } from "./seed.ts";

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

const PORT = Number(process.env.PORT ?? process.env.LINEAR_PORT ?? 8888);
const DIST_DIR = path.resolve(import.meta.dir, "../dist");
const schema = resolveSchema({ models: LINEAR_MODELS, lockfile }).schema;
const wasm = await loadSyncbaseWasm();
const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
// `LINEAR_WORKSPACE=<dir>`: serve a workspace built on disk (`server/jira/load.ts`) instead of the seed.
const WORKSPACE_DIR = process.env.LINEAR_WORKSPACE;
const workspace = WORKSPACE_DIR
  ? (JSON.parse(readFileSync(path.join(WORKSPACE_DIR, "workspace.json"), "utf8")) as JiraWorkspaceInfo)
  : null;
const WORKSPACE_ID = workspace?.workspaceId ?? "linear-demo";
const SYNC_GROUPS = workspace?.syncGroups ?? LINEAR_SEED_GROUPS;
const r2 = WORKSPACE_DIR ? new FileSystemObjectStore(path.join(WORKSPACE_DIR, "store")) : new MemoryR2Bucket();
const reader = new EdgeSegmentReader(r2, codec);
const doState: DurableObjectStateLike = { storage: { sql: createSqlite() } };

let fanout!: WorkspaceFanout;
const sequencer = new WorkspaceSequencer({
  workspaceId: WORKSPACE_ID,
  schema,
  sql: createSqlite(),
  r2,
  segmentCodec: codec,
  commands: LINEAR_COMMANDS,
  flushThresholdEvents: 30,
  fanoutTargets: [
    { broadcastDelta: (batch) => fanout.broadcastDelta(batch) },
  ],
});
fanout = new WorkspaceFanout(doState, sequencer);

if (workspace) {
  await sequencer.ensureInitialized();
  console.log(`[syncbase-linear] serving ${WORKSPACE_DIR}: ${workspace.issues} issues, ${workspace.comments} comments in ${workspace.teams.length} teams`);
} else {
  await sequencer.commitBatch({ userId: "system", syncGroups: LINEAR_SEED_GROUPS, mutations: linearSeedMutations() });
}
// `SEED_ISSUES=50000`: a large workspace of realistic issues (benchmarks/browser).
const SEED_ISSUES = Number(process.env.SEED_ISSUES ?? 0);
if (SEED_ISSUES > 0) {
  const started = performance.now();
  const bulk = linearBulkIssueMutations(SEED_ISSUES);
  // The sequencer commits at most 500 mutations per batch.
  for (let i = 0; i < bulk.length; i += 500) {
    const res = await sequencer.commitBatch({ userId: "system", syncGroups: LINEAR_SEED_GROUPS, mutations: bulk.slice(i, i + 500) });
    if (res.events.length !== Math.min(500, bulk.length - i)) throw new Error(`seed batch at ${i} committed ${res.events.length} events`);
  }
  console.log(`[syncbase-linear] seeded ${SEED_ISSUES} issues in ${Math.round(performance.now() - started)} ms`);
}
await sequencer.flushL0ToR2();
if (SEED_ISSUES > 0) {
  // A deployed server compacts its segments and merges its index runs in the background; the
  // seed above wrote one segment and one index run per 30 events. Queries (`/sync/query`, and
  // through them partial slices and the bootstrap) read the compacted state, as they would there.
  const started = performance.now();
  await compactWorkspaceR2({ workspaceId: WORKSPACE_ID, schema, r2, sequencer, codec });
  await compactIndexUntilDone({
    store: wrapR2Bucket(r2),
    prefix: reader.prefix(WORKSPACE_ID),
    schema,
    codec,
    options: { force: true, checkpointLifetimeMs: 0 },
  });
  console.log(`[syncbase-linear] compacted in ${Math.round(performance.now() - started)} ms`);
}

const SYNC_LOG = process.env.SYNC_LOG === "1";

/** `TEST_HOOKS=1` (local benchmarks only): server-side changes and connection drops on request. */
const TEST_HOOKS = process.env.TEST_HOOKS === "1";
let testBatchRound = 0;
const testSockets = new Set<{ close(code?: number, reason?: string): void }>();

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
    const userId = namedUser(req) ?? "jaap";
    const syncGroups = SYNC_GROUPS;
    // `SYNC_LOG=1`: one line per sync request (which requests a screen costs).
    if (SYNC_LOG && url.pathname.startsWith("/sync/")) console.log(`[sync] ${req.method} ${url.pathname}${url.pathname === "/sync/partial" ? url.search : ""}`);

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
          workspaceId: WORKSPACE_ID,
          schema,
          syncGroups,
          tail: (m) => sequencer.readTail(m),
          head: () => sequencer.getHeadSeq(),
          fallback: async () => {
            const boot = await reader.readBootstrap(WORKSPACE_ID, syncGroups, sequencer.readHotRows(syncGroups));
            return { rows: boot.rows.filter((r) => INSTANT_MODELS.has(r.key.model)), headSeq: sequencer.manifest.headSeq };
          },
        }),
      );
    }
    if ((url.pathname === "/sync/query" || url.pathname === "/sync/aggregate") && req.method === "POST") {
      // What the client's views of partial models are answered with (RFC 0004 section 6.8).
      const r = await answerDeclarativeRead(req, { reader, workspaceId: WORKSPACE_ID, schema, syncGroups, tail: (m) => sequencer.readTail(m) });
      if (r.status === 200) return respond(req, r.payload);
      return new Response(JSON.stringify(r.payload), { status: r.status, headers: cors({ "content-type": "application/json" }) });
    }
    if (url.pathname === "/sync/partial") {
      const model = url.searchParams.get("model") ?? "";
      const indexName = url.searchParams.get("index") ?? "";
      const keyValue = url.searchParams.get("value") ?? "";
      return respond(
        req,
        await reader.readPartial({
          workspaceId: WORKSPACE_ID,
          model,
          indexName,
          keyValue,
          syncGroups,
          schema,
          tail: (m) => sequencer.readTail(m),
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
      const results = await Promise.all(
        reqs.map((r) =>
          reader.readPartial({
            workspaceId: WORKSPACE_ID,
            model: r.model,
            indexName: r.indexName,
            keyValue: r.keyValue,
            syncGroups,
            schema,
            tail: (m) => sequencer.readTail(m),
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
    if (TEST_HOOKS && url.pathname === "/api/test/batch" && req.method === "POST") {
      // Another user changes `n` bulk issues of one team in one server batch (title and priority).
      // Or (`POST` body `{ ids }`) the given issues: priority and estimate, so they stay in their views.
      const n = Number(url.searchParams.get("n") ?? 1000);
      const team = url.searchParams.get("team") ?? TEAM_IDS.eng;
      const round = ++testBatchRound;
      const body = (await req.json().catch(() => null)) as { ids?: string[] } | null;
      const ids = body?.ids ?? Array.from({ length: n }, (_, k) => bulkIssueId((k * 3 + round) * 3 + Object.values<string>(TEAM_IDS).indexOf(team)));
      const mutations = ids.map((id, k): PendingMutation => ({
        localSeq: k + 1,
        clientEventId: `test-${round}-${k}`,
        op: body?.ids
          ? { op: "patch" as const, model: "Issue", id, fields: { priority: (round + k) % 5, estimate: [1, 2, 3, 5, 8][(round + k) % 5]! } }
          : { op: "patch" as const, model: "Issue", id, fields: { title: `Server batch ${round} touched ${id}`, priority: (round + k) % 5 } },
      }));
      const t = performance.now();
      // One server batch: the sequencer takes up to 500 mutations per entry, so 1,000 are two entries.
      const entries = [];
      for (let k = 0; k < mutations.length; k += 500) entries.push({ userId: "bench", syncGroups: [`team:${team}`], mutations: mutations.slice(k, k + 500) });
      const res = await sequencer.commitMultiUserBatch(entries);
      return jsonWithBytes({ ms: performance.now() - t, headSeq: res.headSeq, events: res.events.length });
    }
    if (TEST_HOOKS && url.pathname === "/api/test/drop-sockets" && req.method === "POST") {
      const n = testSockets.size;
      for (const ws of testSockets) ws.close(1012, "test drop");
      return jsonWithBytes({ dropped: n });
    }
    if (url.pathname === "/api/sync-groups") return jsonWithBytes(syncGroups);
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
        workspaceId: WORKSPACE_ID,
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
      testSockets.add(ws);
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
      testSockets.delete(ws);
      if (ws.data.adapter) fanout.onWebSocketClose(ws.data.adapter);
    },
  },
});

console.log(`[syncbase-linear] listening on http://127.0.0.1:${server.port}`);
