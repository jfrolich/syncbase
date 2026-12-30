import { afterEach, beforeAll, describe, expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import {
  type AggregateResult,
  type AggregateSpec,
  type DeclarativeMigration,
  type ExplainReport,
  Model,
  type RustWasmModule,
  type MutationOp,
  type QueryCursor,
  type QueryResult,
  type QuerySpec,
  RemoteQueryError,
  type RowKey,
  type RowState,
  type ScalarValue,
  UpgradeRequiredError,
  WebSocketSyncTransport,
  buildSchemaDescriptor,
  decodeWire,
  encodeWire,
  field,
  isRowDeleted,
  model,
  crdtField,
  PnCounterCrdtCodec,
  SYNCBASE_BINARY_MIME,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { hostStore } from "./host-helpers.ts";
import {
  EdgeSegmentReader,
  IndexBuildingError,
  MemoryR2Bucket,
  PartitionedEdgeSegmentReader,
  PartitionedWorkspaceSequencer,
  RustEngine,
  type SqlStorageLike,
  WorkspaceSequencer,
  createSyncbaseWorker,
  mergeRowStates,
  createWasmSegmentCodec,
  EdgeIndexCaches,
  responseJson,
  runEdgeQuery,
  type SyncbaseIndexWasm,
  syncFilterJson,
  syncGroupPartitionResolver,
  toDeclarativeQueryError,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

function createMemorySql(): SqlStorageLike {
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

@model({
  name: "Issue",
  loadStrategy: "instant",
  indexes: [{ name: "by_team_status", fields: ["teamId", "status"] }],
})
class Issue extends Model {
  @field({ fullText: true }) accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
  @field({ indexed: true }) accessor teamId = "";
  @field({ type: "number", indexed: true }) accessor priority = 0;
  @field({ type: "number" }) accessor estimate = 0;
  @field({ type: "json" }) accessor tags: string[] = [];
  @field({ indexed: true }) accessor createdAt = "";
}

const SCHEMA = buildSchemaDescriptor([Issue]);
/** `fetch` is replaced; the socket fails at once on this closed port, without a DNS lookup that can take 5 s. */
const NO_SERVER = "http://127.0.0.1:9";
const WS = "ws-query-e2e";
const STATUSES = ["todo", "in_progress", "done"];
const WORDS = [
  "rust segment reader",
  "range cache warmup",
  "dark theme polish",
  "bloom filter footer",
  "segment compaction rust",
  "keyset cursor pagination",
];

const id = (i: number) => rid(`iss-${String(i).padStart(3, "0")}`);
const team = (i: number) => (i % 2 === 0 ? "eng" : "design");

function issueFields(i: number): Record<string, ScalarValue> {
  return {
    title: `${WORDS[i % WORDS.length]} ${i % 3 === 0 ? "rust" : "web"} #${i}`,
    status: STATUSES[i % STATUSES.length]!,
    teamId: team(i),
    priority: (i * 7) % 5 - 2,
    estimate: i % 4 === 0 ? 0.5 + i / 4 : i - 10,
    tags: i % 3 === 0 ? ["bug", "p1"] : i % 3 === 1 ? ["feature"] : [],
    createdAt: new Date(
      Date.UTC(2026, i % 3 === 0 ? 1 : 2, 1 + (i % 20), (i * 5) % 24, i % 60),
    ).toISOString(),
  };
}

const put = (i: number, fields = issueFields(i)): MutationOp => ({
  op: "put",
  model: "Issue",
  id: id(i),
  fields,
  syncGroups: fields.teamId ? [`team:${fields.teamId}`] : [],
});

const USERS: Record<string, string[]> = {
  admin: ["team:eng", "team:design"],
  eng: ["team:eng"],
  nobody: [],
};

let wasm: Awaited<ReturnType<typeof loadSyncbaseWasm>>;

beforeAll(async () => {
  wasm = await loadSyncbaseWasm();
});

/**
 * Workspace: rows 0..39 flushed to R2 (v5 segments), then unflushed hot DO
 * writes: a patch and a delete shadowing flushed eng rows, a patch on a
 * flushed design row, new eng / design / public rows.
 */
async function seedWorkspace(opts?: { schemaVersion?: number; minClientSchemaVersion?: number }) {
  const r2 = new MemoryR2Bucket();
  const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });
  const seq = new WorkspaceSequencer({
    workspaceId: WS,
    schema: SCHEMA,
    sql: createMemorySql(),
    r2,
    wasm,
    segmentCodec: codec,
  });
  let localSeq = 0;
  const commit = (ops: MutationOp[]) =>
    seq.commitBatch({
      userId: "admin",
      syncGroups: USERS.admin!,
      mutations: ops.map((op) => ({ localSeq: ++localSeq, clientEventId: `c${localSeq}`, op })),
    });

  await commit(Array.from({ length: 20 }, (_, i) => put(i)));
  await seq.flushL0ToR2();
  await commit(Array.from({ length: 20 }, (_, i) => put(i + 20)));
  await seq.flushL0ToR2();

  await commit([
    { op: "patch", model: "Issue", id: id(2), fields: { title: "hot patched rust storage", priority: 9 } },
    { op: "delete", model: "Issue", id: id(4) },
    { op: "patch", model: "Issue", id: id(1), fields: { priority: 9, title: "hot design rust secret" } },
    put(50, { ...issueFields(50), title: "hot eng rust newcomer", priority: 8 }),
    put(51, { ...issueFields(51), title: "hot design rust newcomer", priority: 8 }),
    put(60, { ...issueFields(60), teamId: "", title: "public rust roadmap" }),
  ]);

  const worker = createSyncbaseWorker({
    schema: SCHEMA,
    segmentCodec: codec,
    schemaVersion: opts?.schemaVersion,
    minClientSchemaVersion: opts?.minClientSchemaVersion,
    authenticate: async (req) => {
      const user = req.headers.get("x-user") ?? "admin";
      const groups = USERS[user];
      return groups ? { workspaceId: WS, userId: user, syncGroups: groups } : null;
    },
    getR2: () => r2,
    getSequencer: () => seq,
    upgradeToFanout: async () => new Response("ws"),
  });
  return { r2, seq, codec, worker, commit };
}

type Worker = Awaited<ReturnType<typeof seedWorkspace>>["worker"];

async function post<T>(
  worker: Worker,
  path: string,
  body: unknown,
  opts?: { user?: string; binary?: boolean; schemaVersion?: number },
): Promise<{ status: number; body: T; contentType: string }> {
  const headers: Record<string, string> = {
    "content-type": "application/json",
    "x-user": opts?.user ?? "admin",
  };
  if (opts?.binary) headers.accept = SYNCBASE_BINARY_MIME;
  if (opts?.schemaVersion !== undefined) headers["x-syncbase-schema-version"] = String(opts.schemaVersion);
  const res = await worker.fetch(
    new Request(`https://edge.test${path}`, {
      method: "POST",
      headers,
      body: typeof body === "string" ? body : JSON.stringify(body),
    }),
    {},
  );
  const contentType = res.headers.get("content-type") ?? "";
  const parsed = contentType.includes(SYNCBASE_BINARY_MIME)
    ? decodeWire<T>(new Uint8Array(await res.arrayBuffer()))
    : ((await res.json()) as T);
  return { status: res.status, body: parsed, contentType };
}

const query = async (worker: Worker, spec: QuerySpec, user = "admin") => {
  const res = await post<QueryResult & { headSeq: number }>(worker, "/sync/query", { spec }, { user });
  expect(res.status).toBe(200);
  return res.body;
};
const aggregate = async (worker: Worker, spec: QuerySpec, user = "admin") => {
  const res = await post<AggregateResult & { headSeq: number }>(worker, "/sync/aggregate", spec, { user });
  expect(res.status).toBe(200);
  return res.body;
};
const explain = async (worker: Worker, spec: QuerySpec, analyze: boolean, user = "admin") => {
  const res = await post<ExplainReport & { headSeq: number }>(worker, "/sync/explain", { spec, analyze }, { user });
  expect(res.status).toBe(200);
  return res.body;
};
const ids = (r: QueryResult) => r.hits.map((h) => h.id);

/** Walk every keyset page of `shape` (cursor from the previous page). */
async function walk(
  run: (spec: QuerySpec) => Promise<QueryResult>,
  shape: QuerySpec,
): Promise<string[]> {
  const seen: string[] = [];
  let cursor: QueryCursor | undefined;
  for (let guard = 0; guard < 100; guard++) {
    const page = await run(cursor ? { ...shape, after: cursor } : shape);
    seen.push(...ids(page));
    if (!page.hasNext) {
      expect(page.nextCursor).toBeUndefined();
      return seen;
    }
    cursor = page.nextCursor!;
  }
  throw new Error("pagination did not terminate");
}

let sharedSeededWorkspace: ReturnType<typeof seedWorkspace> | null = null;
const readOnlyWorkspace = () => (sharedSeededWorkspace ??= seedWorkspace());

describe("POST /sync/query | /sync/aggregate | /sync/explain over R2 v5 segments + hot DO rows", () => {
  test("query: index fusion, range, prefix, BM25, OrderFirst vs TopK, keyset pages, SBW1, hot shadowing", async () => {
    const { worker, r2 } = await readOnlyWorkspace();
    const manifest = JSON.parse(await (await r2.get(`workspaces/${WS}/manifest.json`))!.text());
    expect(manifest.l0.length).toBe(2);

    // Hot patch shadows the flushed R2 row, hot delete removes it, hot puts are visible.
    const byId = await query(worker, {
      model: "Issue",
      filter: { type: "in", field: "_id", values: [id(2), id(4), id(50), id(60)] },
    });
    expect(ids(byId)).toEqual([id(2), id(50), id(60)]);
    expect(byId.hits[0]!.fields.priority).toBe(9);
    expect(byId.hits[0]!.fields.title).toBe("hot patched rust storage");
    expect(byId.hits[0]!.fields.status).toBe(issueFields(2).status as string);
    expect(byId.headSeq).toBeGreaterThanOrEqual(46);

    // Stale R2 postings of the hot-patched row never match.
    const stale = await query(worker, {
      model: "Issue",
      filter: { type: "text", field: "title", query: issueFields(2).title as string },
    });
    expect(ids(stale)).not.toContain(id(2));
    const deletedByIndex = await query(worker, {
      model: "Issue",
      filter: { type: "eq", field: "priority", value: issueFields(4).priority! },
    });
    expect(ids(deletedByIndex)).not.toContain(id(4));

    // Compound index fusion.
    const fused = await query(worker, {
      model: "Issue",
      filter: {
        type: "and",
        clauses: [
          { type: "eq", field: "teamId", value: "eng" },
          { type: "eq", field: "status", value: "todo" },
        ],
      },
    });
    expect(fused.hits.length).toBeGreaterThan(0);
    expect(fused.hits.every((h) => h.fields.teamId === "eng" && h.fields.status === "todo")).toBe(true);
    expect(ids(fused)).not.toContain(id(4));

    // Range + prefix.
    const range = await query(worker, {
      model: "Issue",
      filter: { type: "range", field: "priority", gte: 1, lt: 9 },
      sort: [{ field: "priority", direction: "desc" }, { field: "_id" }],
    });
    expect(range.hits.every((h) => (h.fields.priority as number) >= 1 && (h.fields.priority as number) < 9)).toBe(true);
    expect(range.hits[0]!.id).toBe(id(50));
    const prefix = await query(worker, {
      model: "Issue",
      filter: { type: "prefix", field: "createdAt", prefix: "2026-02" },
    });
    expect(prefix.hits.length).toBeGreaterThan(0);
    expect(prefix.hits.every((h) => String(h.fields.createdAt).startsWith("2026-02"))).toBe(true);

    // BM25 full-text ranking.
    const ft = await query(worker, {
      model: "Issue",
      filter: { type: "text", field: "title", query: "rust" },
      sort: [{ field: "_score", direction: "desc" }],
      limit: 50,
    });
    const scores = ft.hits.map((h) => h.score!);
    expect(scores.every((s) => typeof s === "number" && s > 0)).toBe(true);
    expect([...scores].sort((a, b) => b - a)).toEqual(scores);
    expect(ids(ft)).toContain(id(2));
    expect(ids(ft)).toContain(id(60));

    // An ordered walk and a candidate top-k return the right top-k.
    const orderFirst: QuerySpec = { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 4 };
    expect((await explain(worker, orderFirst, true)).counts.rowsReturned).toBe(4);
    expect(ids(await query(worker, orderFirst))).toEqual([id(1), id(2), id(50), id(51)]);
    const topK: QuerySpec = { model: "Issue", sort: [{ field: "estimate", direction: "desc" }], limit: 3 };
    const all = await query(worker, { model: "Issue", sort: [{ field: "estimate", direction: "desc" }] });
    expect(ids(await query(worker, topK))).toEqual(ids(all).slice(0, 3));

    // Multi-page keyset pagination equals the unpaged result.
    const ftPaged: QuerySpec = {
      model: "Issue",
      filter: { type: "text", field: "title", query: "rust" },
      sort: [{ field: "_score", direction: "desc" }],
      limit: 3,
    };
    for (const shape of [orderFirst, topK, ftPaged]) {
      const full = await query(worker, { ...shape, limit: null });
      expect(await walk((s) => query(worker, s), shape)).toEqual(ids(full));
    }

    // SBW1 binary response decodes to the same result.
    const bin = await post<QueryResult & { headSeq: number }>(worker, "/sync/query", orderFirst, { binary: true });
    expect(bin.status).toBe(200);
    expect(bin.contentType).toContain(SYNCBASE_BINARY_MIME);
    expect(ids(bin.body)).toEqual([id(1), id(2), id(50), id(51)]);
    expect(bin.body.nextCursor).toEqual((await query(worker, orderFirst)).nextCursor!);

    // The old GET /sync/query is gone: POST /sync/query answers ranges, prefixes and text with cursors.
    const legacy = await worker.fetch(new Request("https://edge.test/sync/query?model=Issue&limit=2"), {});
    expect(legacy.status).toBe(404);
  });

  test("aggregate: value, expand, bucket, measures, having, orderBy, limit", async () => {
    const { worker } = await readOnlyWorkspace();
    const total = await aggregate(worker, { model: "Issue", aggregate: { measures: [{ name: "n", kind: "countAll" }] } });
    // 40 flushed - 1 hot delete + 3 hot puts.
    expect(total.groups).toEqual([{ columns: { n: 42 } }]);

    const byStatus = await aggregate(worker, {
      model: "Issue",
      aggregate: {
        groups: [{ name: "status", field: "status", form: "value" }],
        measures: [
          { name: "n", kind: "countAll" },
          { name: "sumPri", kind: "sum", field: "priority" },
          { name: "avgEst", kind: "avg", field: "estimate" },
          { name: "minPri", kind: "min", field: "priority" },
          { name: "maxPri", kind: "max", field: "priority" },
        ],
        orderBy: [{ field: "n", direction: "desc" }, { field: "status" }],
      },
    });
    expect(byStatus.groups.reduce((s, g) => s + (g.columns.n as number), 0)).toBe(42);
    expect(Math.max(...byStatus.groups.map((g) => g.columns.maxPri as number))).toBe(9);

    const byTag = await aggregate(worker, {
      model: "Issue",
      aggregate: {
        groups: [{ name: "tag", field: "tags", form: "expand" }],
        measures: [{ name: "n", kind: "countAll" }],
      },
    });
    expect(byTag.groups.map((g) => g.columns.tag)).toEqual(["bug", "feature", "p1"]);

    const byMonth = await aggregate(worker, {
      model: "Issue",
      aggregate: {
        groups: [{ name: "m", field: "createdAt", form: "bucket", bucket: "month" }],
        measures: [{ name: "n", kind: "countAll" }],
      },
    });
    expect(byMonth.groups.map((g) => g.columns.m)).toEqual(["2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z"]);

    const byDay = await aggregate(worker, {
      model: "Issue",
      aggregate: {
        groups: [{ name: "d", field: "createdAt", form: "bucket", bucket: "day" }],
        measures: [{ name: "n", kind: "countAll" }],
        having: { type: "range", field: "n", gte: 2 },
        orderBy: [{ field: "n", direction: "desc" }, { field: "d" }],
        limit: 3,
      },
    });
    expect(byDay.groups.length).toBe(3);
    expect(byDay.groups.every((g) => (g.columns.n as number) >= 2)).toBe(true);
    expect(byDay.totalGroups).toBeGreaterThanOrEqual(3);
    expect(byDay.hasNext).toBe(byDay.totalGroups > 3);
  });

  test("explain: dry and analyzed index executor reports with rendered text", async () => {
    const { worker } = await readOnlyWorkspace();
    const cases: Array<[QuerySpec, string[]]> = [
      [{ model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 3 }, ["OrderFirst"]],
      [{ model: "Issue", filter: { type: "eq", field: "status", value: "todo" } }, ["IndexAccess"]],
      [
        {
          model: "Issue",
          filter: {
            type: "and",
            clauses: [
              { type: "eq", field: "status", value: "todo" },
              { type: "range", field: "priority", gte: 0 },
            ],
          },
        },
        ["StagedConjunction"],
      ],
      [{ model: "Issue", filter: { type: "text", field: "title", query: "rust cache" } }, ["IndexFullText", "Bm25"]],
      [
        {
          model: "Issue",
          filter: {
            type: "and",
            clauses: [
              { type: "eq", field: "teamId", value: "eng" },
              { type: "eq", field: "status", value: "todo" },
            ],
          },
        },
        ["IndexAccess(by_team_status keys=1)"],
      ],
    ];
    for (const [spec] of cases) {
      const dry = await explain(worker, spec, false);
      expect(dry.done).toBe(false);
      expect(dry.text).toStartWith("explain Issue (dry)");

      const analyzed = await explain(worker, spec, true);
      expect(analyzed.done).toBe(true);
      expect(analyzed.text).toContain(`returned=${analyzed.counts.rowsReturned}`);
      const rows = await query(worker, { ...spec, limit: spec.limit ?? null });
      expect(analyzed.counts.rowsReturned).toBe(rows.hits.length);
    }
    // `{ ...spec, analyze }` body form.
    const flat = await post<ExplainReport>(worker, "/sync/explain", { ...cases[0]![0], analyze: true });
    expect(flat.status).toBe(200);
    expect(flat.body.done).toBe(true);
  });
});

describe("the tail of queries comes from the owner, not the Fan-out mirror", () => {
  test("unflushed patches, deletes and sync-group moves shadow flushed rows; mirror rows are not used", async () => {
    const { r2, seq, codec, commit } = await seedWorkspace();
    await commit([
      { op: "patch", model: "Issue", id: id(6), fields: { priority: 7 } },
      { op: "delete", model: "Issue", id: id(8) },
      { op: "patch", model: "Issue", id: id(10), fields: { teamId: "design" }, syncGroups: ["team:design"] },
    ]);
    const scalar = (value: ScalarValue, seqNo: number) => ({ kind: "scalar" as const, value, seq: seqNo });
    // A Fan-out mirror that disagrees (it has no document ids, so queries never read it).
    const mirrorRows: Array<{ key: RowKey; row: RowState }> = [
      { key: { model: "Issue", id: id(12) }, row: { fields: { priority: scalar(99, 999) }, deletedAt: 999, recreatedSeq: 0, syncGroupsSeq: 0, syncGroups: [], updatedSeq: 999 } },
    ];
    const worker = createSyncbaseWorker({
      schema: SCHEMA,
      segmentCodec: codec,
      authenticate: async () => ({ workspaceId: WS, userId: "eng", syncGroups: USERS.eng! }),
      getR2: () => r2,
      getSequencer: () => seq,
      getFanout: () => ({ readHotRows: () => ({ warm: true, rows: mirrorRows }) }),
      upgradeToFanout: async () => new Response("ws"),
    });
    const res = await query(worker, {
      model: "Issue",
      filter: { type: "in", field: "_id", values: [id(6), id(8), id(10), id(12)] },
    }, "eng");
    expect(ids(res)).toEqual([id(6), id(12)]);
    expect(res.hits[0]!.fields).toMatchObject({ priority: 7, title: issueFields(6).title as string, teamId: "eng" });
    expect(res.headSeq).toBe(seq.manifest.headSeq);
    const byPriority = await query(worker, { model: "Issue", filter: { type: "eq", field: "priority", value: 7 } }, "eng");
    expect(ids(byPriority)).toEqual([id(6)]);
    // The flushed version of the moved row never matches its old team.
    const eng = await query(worker, { model: "Issue", filter: { type: "eq", field: "teamId", value: "eng" } }, "eng");
    expect(ids(eng)).not.toContain(id(10));

    // After a flush moves the root on, queries read the owner's in-memory root, not manifest.json.
    await seq.flushL0ToR2();
    await commit([{ op: "patch", model: "Issue", id: id(6), fields: { priority: 5 } }]);
    const get = r2.get.bind(r2);
    let manifestReads = 0;
    r2.get = (key, options) => {
      if (key.endsWith("manifest.json")) manifestReads++;
      return get(key, options);
    };
    const after = await query(worker, { model: "Issue", filter: { type: "in", field: "_id", values: [id(6), id(8)] } }, "eng");
    expect(after.hits.map((h) => [h.id, h.fields.priority])).toEqual([[id(6), 5]]);
    expect(after.headSeq).toBe(seq.manifest.headSeq);
    const moved = await aggregate(worker, { model: "Issue", filter: { type: "eq", field: "teamId", value: "eng" }, aggregate: { measures: [{ name: "n", kind: "countAll" }] } }, "eng");
    expect(moved.groups[0]!.columns.n).toBe(ids(eng).length);
    expect(manifestReads).toBe(0);
  });
});

describe("row-level authorization (SyncFilter) is enforced inside the Rust engine", () => {
  test("team:eng user never sees, counts, or explains team:design rows (R2 or hot WAL)", async () => {
    const { worker } = await readOnlyWorkspace();
    const isEngOrPublic = (teamId: unknown) => teamId === "eng" || teamId === "";

    const adminAll = await query(worker, { model: "Issue" }, "admin");
    const engAll = await query(worker, { model: "Issue" }, "eng");
    expect(adminAll.hits.length).toBe(42);
    expect(engAll.hits.every((h) => isEngOrPublic(h.fields.teamId))).toBe(true);
    expect(ids(engAll)).toEqual(ids(adminAll).filter((_, i) => isEngOrPublic(adminAll.hits[i]!.fields.teamId)));
    // 20 eng rows flushed - 1 hot delete + hot eng put + public row.
    expect(engAll.hits.length).toBe(21);
    expect(ids(engAll)).not.toContain(id(1));
    expect(ids(engAll)).not.toContain(id(51));

    // Full-text over hot design rows must not leak through BM25.
    const secret = await query(worker, { model: "Issue", filter: { type: "text", field: "title", query: "secret" } }, "eng");
    expect(secret.hits).toEqual([]);
    const total = await query(worker, { model: "Issue", includeTotal: true, limit: 1 }, "eng");
    expect(total.total).toBe(21);

    // Aggregates: no side-channel counts or sums.
    const agg: QuerySpec = {
      model: "Issue",
      aggregate: {
        groups: [{ name: "team", field: "teamId", form: "value" }],
        measures: [
          { name: "n", kind: "countAll" },
          { name: "sumPri", kind: "sum", field: "priority" },
        ],
      },
    };
    const adminAgg = await aggregate(worker, agg, "admin");
    const engAgg = await aggregate(worker, agg, "eng");
    expect(adminAgg.groups.map((g) => g.columns.team)).toEqual(["", "design", "eng"]);
    expect(engAgg.groups).toEqual(adminAgg.groups.filter((g) => g.columns.team !== "design"));
    expect(engAgg.totalGroups).toBe(2);
    const engCount = await aggregate(worker, { model: "Issue", aggregate: { measures: [{ name: "n", kind: "countAll" }] } }, "eng");
    expect(engCount.groups[0]!.columns.n).toBe(21);

    // EXPLAIN ANALYZE counters only reflect authorized rows.
    const analyzed = await explain(worker, { model: "Issue", filter: { type: "text", field: "title", query: "rust" } }, true, "eng");
    const engRust = await query(worker, { model: "Issue", filter: { type: "text", field: "title", query: "rust" } }, "eng");
    expect(analyzed.counts.rowsMatched).toBe(engRust.hits.length);
    expect(analyzed.counts.rowsReturned).toBe(engRust.hits.length);
    const adminAnalyzed = await explain(worker, { model: "Issue", filter: { type: "text", field: "title", query: "rust" } }, true, "admin");
    expect(adminAnalyzed.counts.rowsMatched).toBeGreaterThan(analyzed.counts.rowsMatched);

    // An authenticated user with no groups only sees public rows.
    const nobody = await query(worker, { model: "Issue" }, "nobody");
    expect(ids(nobody)).toEqual([id(60)]);
    const nobodyCount = await aggregate(worker, { model: "Issue", aggregate: { measures: [{ name: "n", kind: "countAll" }] } }, "nobody");
    expect(nobodyCount.groups[0]!.columns.n).toBe(1);
  });

  test("R2 segment pruning skips disjoint leading segments but never a newer segment that moves a row away", async () => {
    const r2 = new MemoryR2Bucket();
    const codec = createWasmSegmentCodec(wasm);
    const seq = new WorkspaceSequencer({ workspaceId: WS, schema: SCHEMA, sql: createMemorySql(), r2, wasm, segmentCodec: codec });
    let n = 0;
    const commit = (ops: MutationOp[]) =>
      seq.commitBatch({
        userId: "admin",
        syncGroups: USERS.admin!,
        mutations: ops.map((op) => ({ localSeq: ++n, clientEventId: `p${n}`, op })),
      });
    await commit([put(1), put(3)]); // design-only segment
    await seq.flushL0ToR2();
    await commit([put(0), put(2)]); // eng-only segment
    await seq.flushL0ToR2();
    await commit([{ op: "patch", model: "Issue", id: id(2), fields: { teamId: "design" }, syncGroups: ["team:design"] }]);
    await seq.flushL0ToR2(); // design-only segment that moves iss-002 out of team:eng
    const manifest = JSON.parse(await (await r2.get(`workspaces/${WS}/manifest.json`))!.text());
    expect(manifest.l0.map((s: { syncGroups: string[] }) => s.syncGroups)).toEqual([
      ["team:design"],
      ["team:eng"],
      ["team:design"],
    ]);

    const reader = new EdgeSegmentReader(r2, codec);
    const base = { workspaceId: WS, schema: SCHEMA, spec: { model: "Issue" } as QuerySpec, syncGroups: USERS.eng! };
    expect(ids(await reader.readDeclarativeQuery(base))).toEqual([id(0)]);
    const analyzed = await reader.readDeclarativeExplain({ ...base, analyze: true });
    expect(analyzed.counts.rowsReturned).toBe(1);
    const admin = await reader.readDeclarativeExplain({ ...base, syncGroups: USERS.admin!, analyze: true });
    expect(admin.counts.rowsReturned).toBeGreaterThan(1);
    const count = await reader.readDeclarativeAggregate({
      ...base,
      spec: { model: "Issue", aggregate: { measures: [{ name: "n", kind: "countAll" }] } },
    });
    expect(count.groups[0]!.columns.n).toBe(1);
  });

  test("syncFilterJson never drops the filter for an empty group list", async () => {
    expect(syncFilterJson([])).toBe('{"syncGroups":[],"subscriptions":[]}');
    expect(syncFilterJson(undefined)).toBeNull();
    const { r2, seq } = await seedWorkspace();
    await seq.flushL0ToR2();
    const run = async (syncGroups: string[] | undefined) =>
      JSON.parse(
        (await runEdgeQuery({
          wasm: wasm as unknown as SyncbaseIndexWasm,
          r2,
          schema: SCHEMA,
          schemaVersion: 1,
          kind: "query",
          spec: { model: "Issue" },
          syncGroups,
          partitions: [{ id: "", prefix: `workspaces/${WS}` }],
          readTail: async () => ({}),
          caches: new EdgeIndexCaches(),
        })).json!,
      ) as QueryResult;
    expect(ids(await run([]))).toEqual([id(60)]);
    expect((await run(undefined)).hits.length).toBe(42);
  });
});

describe("client remote transport <-> local Rust engine parity", () => {
  const realFetch = globalThis.fetch;
  afterEach(() => {
    globalThis.fetch = realFetch;
  });

  /**
   * A host-backed store (RFC 0004 Phase 2b): its remote queries go over the host's upstream, its
   * local queries run on the host after its bootstrap. `local` is the same rows in a
   * `RustEngine` of this thread, for the synchronous comparisons.
   */
  async function hydratedStore(worker: Worker, binary: boolean) {
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) =>
      worker.fetch(new Request(input, init), {})) as typeof fetch;
    const transport = new WebSocketSyncTransport({
      baseUrl: NO_SERVER,
      userId: "eng",
      binary,
      autoReconnect: false,
    });
    const local = new RustEngine(wasm as unknown as RustWasmModule, SCHEMA);
    const boot = await transport.fetchBootstrap(USERS.eng!);
    await local.hydrateRows(boot.rows, boot.headSeq);
    const tab = hostStore({ models: [Issue], transport, userId: "eng", syncGroups: USERS.eng! });
    // The host bootstraps over HTTP; the socket of this test transport does not open.
    await tab.store.connect().catch(() => {});
    await tab.settled();
    return { store: tab.store, tab, local, transport };
  }

  /** A host-backed read: subscribe, wait for the host, read again from the cache. */
  async function cached<T>(tab: ReturnType<typeof hostStore>, read: () => T): Promise<T> {
    read();
    await tab.settled();
    return read();
  }

  for (const binary of [false, true]) {
    test(`[${binary ? "SBW1" : "JSON"}] remoteQuery / remoteAggregate / remoteExplain match the local engine, cursors cross the boundary`, async () => {
      const { worker } = await readOnlyWorkspace();
      const { store, tab, local } = await hydratedStore(worker, binary);

      const shapes: QuerySpec[] = [
        { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 4 },
        { model: "Issue", filter: { type: "text", field: "title", query: "rust" }, sort: [{ field: "_score", direction: "desc" }], limit: 3 },
        { model: "Issue", filter: { type: "ne", field: "status", value: "done" }, sort: [{ field: "estimate" }], limit: 5, includeTotal: true },
        { model: "Issue", filter: { type: "prefix", field: "createdAt", prefix: "2026-03" }, select: ["_id", "priority"], limit: 6 },
      ];
      for (const shape of shapes) {
        const remote = await store.remoteQuery(shape);
        const localResult = local.query!(shape);
        const { headSeq, syncGroups, ...remoteResult } = remote;
        expect(syncGroups).toEqual(USERS.eng!);
        expect(headSeq).toBeGreaterThan(0);
        expect(ids(remoteResult)).toEqual(ids(localResult));
        // BM25 statistics are the view's: the server scores with every row
        // of the workspace, this client with the rows it holds, so `_score`
        // values (and the cursor's `scoreStats`) differ; a cursor carries its
        // statistics, so the walk below scores later pages alike either way.
        expect(remoteResult.hits.map((h) => [h.fields, h.score === undefined])).toEqual(
          localResult.hits.map((h) => [h.fields, h.score === undefined]),
        );
        const byScore = shape.sort?.some((f) => f.field === "_score") ?? false;
        const cursorOf = (c: typeof localResult.nextCursor) => {
          if (!c) return c;
          const { scoreStats: _s, sortValues, ...rest } = c;
          return byScore ? rest : { ...rest, sortValues };
        };
        expect(cursorOf(remoteResult.nextCursor)).toEqual(cursorOf(localResult.nextCursor));
        expect(remoteResult.total).toEqual(localResult.total);

        // Alternate remote / local pages: every cursor continues on the other engine.
        const full = local.query!({ ...shape, limit: null });
        let flip = 0;
        const seen = await walk(async (spec) => {
          flip++;
          if (flip % 2 === 1) {
            const { headSeq: _h, syncGroups: _g, ...page } = await store.remoteQuery(spec);
            return page;
          }
          return local.query!(spec);
        }, shape);
        expect(seen).toEqual(ids(full));
      }

      const aggSpecs: AggregateSpec[] = [
        { measures: [{ name: "n", kind: "countAll" }, { name: "s", kind: "sum", field: "estimate" }] },
        {
          groups: [{ name: "tag", field: "tags", form: "expand" }],
          measures: [{ name: "n", kind: "countAll" }, { name: "maxPri", kind: "max", field: "priority" }],
          orderBy: [{ field: "n", direction: "desc" }, { field: "tag" }],
        },
        {
          groups: [{ name: "d", field: "createdAt", form: "bucket", bucket: "day" }],
          measures: [{ name: "n", kind: "countAll" }, { name: "avgPri", kind: "avg", field: "priority" }],
          having: { type: "range", field: "n", gte: 1 },
          limit: 4,
        },
      ];
      for (const aggregate of aggSpecs) {
        const spec: QuerySpec = { model: "Issue", aggregate };
        const { headSeq: _h, syncGroups, ...remote } = await store.remoteAggregate(spec);
        expect(syncGroups).toEqual(USERS.eng!);
        expect(remote).toEqual(local.aggregate!(spec));
        const builder = store.query(Issue).whereNe("status", "done");
        const { headSeq: _h2, syncGroups: _g, ...viaBuilder } = await builder.remoteAggregate(aggregate);
        // The same aggregate on the host (the tab's cached answer).
        expect(viaBuilder).toEqual(await cached(tab, () => builder.aggregate(aggregate)));
      }

      for (const shape of shapes) {
        const { headSeq: _h, ...remoteDry } = await store.remoteExplain(shape);
        const localDry = await store._explainQuery(shape);
        expect(localDry.model).toBe(local.explain!(shape, { analyze: false }).model);
        expect(remoteDry.model).toBe(localDry.model);
        expect(remoteDry.done).toBe(false);
        const remoteAnalyzed = await store.remoteExplain(shape, { analyze: true });
        const localAnalyzed = await store._explainQuery(shape, { analyze: true });
        expect(remoteAnalyzed.counts.rowsReturned).toBe(localAnalyzed.counts.rowsReturned);
      }

      // SyncbaseQuery builder helpers.
      const q = store.query(Issue).search("rust", ["title"]).orderBy("_score", "desc").limit(3);
      const remotePage = await q.remotePage();
      expect(remotePage.hits.map((h) => h.id)).toEqual((await cached(tab, () => q.page())).items.map((i) => i.id));
      expect((await q.remoteExplain({ analyze: true })).done).toBe(true);
      await expect(store.query(Issue).filter(() => true).remotePage()).rejects.toThrow(".filter() predicate");
      await expect(store.query(Issue).filter(() => true).remoteAggregate({ measures: [{ name: "n", kind: "countAll" }] })).rejects.toThrow(".filter() predicate");
      await expect(store.query(Issue).filter(() => true).remoteExplain()).rejects.toThrow(".filter() predicate");

      // Remote 400s surface as RemoteQueryError with the engine message.
      const err = await store.remoteQuery({ model: "Issue", limit: 0 }).catch((e) => e);
      expect(err).toBeInstanceOf(RemoteQueryError);
      expect((err as Error).message).toMatch(/^query limit exceeded: limit \(0\)/);
      tab.dispose();
    });
  }

  test("stores without a remote-capable transport reject cleanly", async () => {
    const tab = hostStore({ models: [Issue] });
    const store = tab.store;
    await expect(store.remoteQuery({ model: "Issue" })).rejects.toThrow("requires a transport");
    await expect(store.query(Issue).remotePage()).rejects.toThrow("requires a transport");
    tab.dispose();
  });
});

describe("schema upgrades, HTTP 426, and HTTP 400", () => {
  test("a changed or added model leaves the others answering, for the old and the new server of a deploy", async () => {
    @model({ name: "Session", loadStrategy: "instant" })
    class Session extends Model {
      @field({ indexed: true }) accessor branch = "";
    }
    @model({ name: "Note", loadStrategy: "instant" })
    class Note extends Model {
      @field({ indexed: true }) accessor branch = "";
      @field() accessor kind = "";
    }
    @model({ name: "File", loadStrategy: "partial" })
    class File extends Model {
      @field({ indexed: true }) accessor branch = "";
    }
    const before = buildSchemaDescriptor([Session, Note]);
    const after = buildSchemaDescriptor([Session, Note, File]);
    after.models.Note!.fields.find((f) => f.name === "kind")!.indexed = true;
    const r2 = new MemoryR2Bucket();
    const codec = createWasmSegmentCodec(wasm);
    const sequencer = (schema: typeof before) => new WorkspaceSequencer({ workspaceId: WS, schema, sql: createMemorySql(), r2, wasm, segmentCodec: codec });
    const seq = sequencer(before);
    await seq.commitBatch({
      userId: "admin",
      syncGroups: USERS.admin!,
      mutations: ["Session", "Note"].map((name, i) => (
        { localSeq: i + 1, clientEventId: name, op: { op: "put", model: name, id: rid(name), fields: { branch: "main" }, syncGroups: ["team:eng"] } })),
    });
    await seq.flushL0ToR2();
    const answers = async (schema: typeof before) => {
      const worker = createSyncbaseWorker({
        schema,
        segmentCodec: codec,
        hotReadSource: "r2-only",
        authenticate: async () => ({ workspaceId: WS, userId: "admin", syncGroups: USERS.admin! }),
        getR2: () => r2,
        getSequencer: () => seq,
        upgradeToFanout: async () => new Response("ws"),
      });
      const of = async (name: string) => {
        const res = await post<QueryResult>(worker, "/sync/query", { model: name, filter: { type: "eq", field: "branch", value: "main" } }, { user: "admin" });
        return res.status === 200 ? ids(res.body).length : res.status;
      };
      return { Session: await of("Session"), Note: await of("Note"), ...(schema.models.File ? { File: await of("File") } : {}) };
    };
    expect(await answers(before)).toEqual({ Session: 1, Note: 1 });
    expect(await answers(after)).toEqual({ Session: 1, Note: 503, File: 0 });
    await sequencer(after).compactIndex();
    expect(await answers(before)).toEqual({ Session: 1, Note: 503 });
    expect(await answers(after)).toEqual({ Session: 1, Note: 1, File: 0 });
  });

  test("queries answer 503 index-building until the sequencer migrated and reindexed schemaVersion 1 segments", async () => {
    @model({ name: "Task", loadStrategy: "instant" })
    class TaskV1 extends Model {
      @field({ fullText: true }) accessor label = "";
      @field({ indexed: true }) accessor teamId = "";
    }
    const schemaV1 = buildSchemaDescriptor([TaskV1]);
    const schemaV2 = JSON.parse(JSON.stringify(schemaV1));
    schemaV2.models.Task.fields.title = { ...schemaV2.models.Task.fields.label, name: "title" };
    delete schemaV2.models.Task.fields.label;
    schemaV2.models.Task.fields.priority = { ...schemaV2.models.Task.fields.teamId, name: "priority", type: "number" };
    if (Array.isArray(schemaV2.models.Task.fieldOrder)) {
      schemaV2.models.Task.fieldOrder = ["title", "teamId", "priority"];
    }
    const migrations: DeclarativeMigration[] = [
      {
        fromVersion: 1,
        toVersion: 2,
        steps: [
          { kind: "renameField", model: "Task", from: "label", to: "title" },
          { kind: "addField", model: "Task", field: "priority", defaultValue: 3 },
          { kind: "reindex", model: "Task" },
        ],
      },
    ];

    const r2 = new MemoryR2Bucket();
    const codec = createWasmSegmentCodec(wasm);
    const seqV1 = new WorkspaceSequencer({ workspaceId: WS, schema: schemaV1, sql: createMemorySql(), r2, wasm, segmentCodec: codec });
    await seqV1.commitBatch({
      userId: "admin",
      syncGroups: USERS.admin!,
      mutations: [
        { localSeq: 1, clientEventId: "t1", op: { op: "put", model: "Task", id: rid("t1"), fields: { label: "migrate rust segments", teamId: "eng" }, syncGroups: ["team:eng"] } },
        { localSeq: 2, clientEventId: "t2", op: { op: "put", model: "Task", id: rid("t2"), fields: { label: "design rust secret", teamId: "design" }, syncGroups: ["team:design"] } },
        { localSeq: 3, clientEventId: "t3", op: { op: "put", model: "Task", id: rid("t3"), fields: { label: "plain web task", teamId: "eng" }, syncGroups: ["team:eng"] } },
      ],
    });
    await seqV1.flushL0ToR2();
    const manifest = JSON.parse(await (await r2.get(`workspaces/${WS}/manifest.json`))!.text());
    expect(manifest.l0.every((s: { schemaVersion?: number }) => (s.schemaVersion ?? 1) === 1)).toBe(true);

    const worker = createSyncbaseWorker({
      schema: schemaV2,
      segmentCodec: codec,
      schemaVersion: 2,
      minClientSchemaVersion: 2,
      migrations,
      hotReadSource: "r2-only",
      authenticate: async (req) => ({ workspaceId: WS, userId: req.headers.get("x-user") ?? "admin", syncGroups: USERS[req.headers.get("x-user") ?? "admin"]! }),
      getR2: () => r2,
      getSequencer: () => seqV1,
      upgradeToFanout: async () => new Response("ws"),
    });

    // The index was built for schemaVersion 1: retry once the owner migrated.
    const pending = await post<{ retryable: boolean }>(worker, "/sync/query", { model: "Task" }, { user: "eng", schemaVersion: 2 });
    expect(pending.status).toBe(503);
    expect(pending.body.retryable).toBe(true);

    // The owner under schemaVersion 2 rewrites the segments and reindexes.
    const seqV2 = new WorkspaceSequencer({
      workspaceId: WS,
      schema: schemaV2,
      schemaVersion: 2,
      migrations,
      sql: createMemorySql(),
      r2,
      wasm,
      segmentCodec: codec,
    });
    await seqV2.compactLeveled({ force: true });

    const res = await post<QueryResult>(
      worker,
      "/sync/query",
      { model: "Task", filter: { type: "text", field: "title", query: "rust" } },
      { user: "eng", schemaVersion: 2 },
    );
    expect(res.status).toBe(200);
    expect(ids(res.body)).toEqual([rid("t1")]);
    expect(res.body.hits[0]!.fields).toMatchObject({ title: "migrate rust segments", priority: 3 });
    expect(res.body.hits[0]!.fields.label).toBeUndefined();
    const agg = await post<AggregateResult>(
      worker,
      "/sync/aggregate",
      { model: "Task", aggregate: { measures: [{ name: "s", kind: "sum", field: "priority" }] } },
      { user: "eng", schemaVersion: 2 },
    );
    expect(agg.body.groups[0]!.columns.s).toBe(6);

    const reader = new EdgeSegmentReader(r2, codec, { schemaVersion: 2 });
    const direct = await reader.readDeclarativeQuery({
      workspaceId: WS,
      schema: schemaV2,
      spec: { model: "Task", filter: { type: "text", field: "title", query: "rust" } },
      syncGroups: USERS.eng!,
    });
    expect(ids(direct)).toEqual([rid("t1")]);

    // Outdated clients get HTTP 426 on every declarative endpoint.
    for (const path of ["/sync/query", "/sync/aggregate", "/sync/explain"]) {
      const old = await post<{ error: string; minClientSchemaVersion: number }>(
        worker,
        path,
        { model: "Task", aggregate: { measures: [{ name: "n", kind: "countAll" }] } },
        { schemaVersion: 1 },
      );
      expect(old.status).toBe(426);
      expect(old.body.error).toBe("upgrade_required");
      expect(old.body.minClientSchemaVersion).toBe(2);
    }
    const realFetch = globalThis.fetch;
    try {
      globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) =>
        worker.fetch(new Request(input, init), {})) as typeof fetch;
      const transport = new WebSocketSyncTransport({ baseUrl: NO_SERVER, schemaVersion: 1, binary: false, autoReconnect: false });
      const upgradeErr = await transport.remoteQuery({ model: "Task" }).catch((e) => e);
      expect(upgradeErr).toBeInstanceOf(UpgradeRequiredError);
      expect((upgradeErr as UpgradeRequiredError).info.minClientSchemaVersion).toBe(2);
    } finally {
      globalThis.fetch = realFetch;
    }
  });

  test("invalid specs, exceeded limits, unknown models, mismatched cursors, and bad JSON get HTTP 400", async () => {
    const { worker } = await readOnlyWorkspace();
    const page = await query(worker, { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 4 });
    const cases: Array<[string, unknown, RegExp]> = [
      ["/sync/query", { model: "Issue", limit: 0 }, /^query limit exceeded/],
      ["/sync/query", { model: "Issue", limit: 100_001 }, /^query limit exceeded/],
      ["/sync/query", { model: "Issue", filter: { type: "range", field: "priority", gt: 1, gte: 2 } }, /^invalid query/],
      ["/sync/query", { model: "Issue", sort: Array.from({ length: 17 }, () => ({ field: "priority" })) }, /^(invalid query|query limit exceeded)/],
      ["/sync/query", { model: "Issue", filter: { type: "in", field: "status", values: Array.from({ length: 1025 }, (_, i) => `s${i}`) } }, /^query limit exceeded/],
      ["/sync/query", { model: "Nope" }, /^unknown model: Nope/],
      ["/sync/explain", { spec: { model: "Nope" } }, /^unknown model: Nope/],
      ["/sync/query", { model: "Issue", sort: [{ field: "priority" }], limit: 4, after: page.nextCursor }, /cursor does not match/],
      ["/sync/query", "{not json", /invalid JSON/],
      ["/sync/query", [1, 2], /JSON object/],
      ["/sync/query", { spec: { filter: null } }, /spec.model must be a non-empty string/],
      ["/sync/query", { filter: null }, /QuerySpec/],
      ["/sync/explain", { model: "Issue", analyze: "yes" }, /analyze must be a boolean/],
      ["/sync/aggregate", { model: "Issue" }, /requires spec.aggregate/],
      ["/sync/aggregate", { model: "Issue", aggregate: { measures: [] } }, /^invalid query/],
      ["/sync/query", { model: "Issue", aggregate: { measures: [{ name: "n", kind: "countAll" }] } }, /^invalid query/],
    ];
    for (const [path, body, pattern] of cases) {
      const res = await post<{ error: string }>(worker, path, body);
      expect({ path, body, status: res.status }).toEqual({ path, body, status: 400 });
      expect(res.body.error).toMatch(pattern);
    }
  });
});

/**
 * Partitioned workspace (`syncGroupPartitionResolver`): `team:eng` (busy) and
 * `team:design` (quiet) each run their own Sequencer, seq counter, and R2
 * prefix. Every op is mirrored into a single-sequencer oracle workspace, so the
 * partitioned endpoints must return exactly what the unpartitioned ones do.
 */
const PWS = "ws-query-partitioned";
const EMPTY_PARTITION = "team:archive";

async function seedPartitionedWorkspace() {
  const r2 = new MemoryR2Bucket();
  const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });
  const parts = new Map<string, WorkspaceSequencer>();
  const resolver = syncGroupPartitionResolver();
  const sharded = new PartitionedWorkspaceSequencer({
    workspaceId: PWS,
    resolver,
    getPartition: (pid) => {
      let s = parts.get(pid);
      if (!s) {
        s = new WorkspaceSequencer({
          workspaceId: PWS,
          partitionId: pid,
          schema: SCHEMA,
          sql: createMemorySql(),
          r2,
          wasm,
          segmentCodec: codec,
          flushThresholdEvents: 100_000,
        });
        parts.set(pid, s);
      }
      return s;
    },
  });
  const oracleR2 = new MemoryR2Bucket();
  const oracleSeq = new WorkspaceSequencer({
    workspaceId: WS,
    schema: SCHEMA,
    sql: createMemorySql(),
    r2: oracleR2,
    wasm,
    segmentCodec: codec,
  });
  let n = 0;
  const commit = async (ops: MutationOp[], groups = USERS.admin!, mirror = true) => {
    const mutations = ops.map((op) => ({ localSeq: ++n, clientEventId: `pc${n}`, op }));
    const batch = await sharded.commitBatch({ userId: "admin", syncGroups: groups, mutations: mutations.map((m) => ({
      ...m, op: { ...m.op, partition: resolver.resolveOp(m.op, groups) } })) });
    expect(batch.rejected).toEqual([]);
    if (!mirror) return;
    const oracleBatch = await oracleSeq.commitBatch({ userId: "admin", syncGroups: groups, mutations });
    expect(oracleBatch.rejected).toEqual([]);
  };
  const flush = async () => {
    await sharded.flushAllL0ToR2();
    await oracleSeq.flushL0ToR2();
  };
  const makeWorker = (
    getSequencer: () => { readHotRows: WorkspaceSequencer["readHotRows"] } & Record<string, unknown>,
    options?: { partitioned?: boolean; r2Only?: boolean; r2?: MemoryR2Bucket },
  ) =>
    createSyncbaseWorker({
      schema: SCHEMA,
      segmentCodec: codec,
      hotReadSource: options?.r2Only ? "r2-only" : undefined,
      authenticate: async (req) => {
        const user = req.headers.get("x-user") ?? "admin";
        const groups = USERS[user];
        return groups
          ? { workspaceId: options?.partitioned ? PWS : WS, userId: user, syncGroups: groups }
          : null;
      },
      getR2: () => options?.r2 ?? r2,
      getSequencer: getSequencer as never,
      ...(options?.partitioned
        ? {
            resolvePartitions: (auth: { syncGroups: string[] }) => [
              ...resolver.partitionsForUser(auth.syncGroups),
              EMPTY_PARTITION,
            ],
          }
        : {}),
      upgradeToFanout: async () => new Response("ws"),
    });

  const worker = makeWorker(() => sharded as never, { partitioned: true });
  const r2OnlyWorker = makeWorker(() => sharded as never, { partitioned: true, r2Only: true });
  const partReader = new PartitionedEdgeSegmentReader(r2, codec);
  /** What an answer covers in each partition: flushed rows and the owner's tail. */
  const coverage = () => ({
    "team:eng": parts.get("team:eng")!.manifest.headSeq,
    "team:design": parts.get("team:design")!.manifest.headSeq,
    [EMPTY_PARTITION]: 0,
  });
  return { r2, oracleR2, codec, sharded, parts, oracleSeq, commit, flush, makeWorker, worker, r2OnlyWorker, partReader, coverage };
}

type PartitionedSeed = Awaited<ReturnType<typeof seedPartitionedWorkspace>>;

/** Rows 0..39 flushed in two R2 generations per partition, plus hot writes on both partitions. */
async function seedPartitionedIssues(): Promise<PartitionedSeed & { oracle: Worker }> {
  const seed = await seedPartitionedWorkspace();
  const { commit, flush } = seed;
  await commit(Array.from({ length: 20 }, (_, i) => put(i)));
  await flush();
  // Busy eng partition: 25 extra writes on iss-000.
  await commit(Array.from({ length: 25 }, (_, k) => ({ op: "patch", model: "Issue", id: id(0), fields: { estimate: k } }) as MutationOp));
  await commit(Array.from({ length: 20 }, (_, i) => put(i + 20)));
  await flush();
  // Unflushed hot writes on both partitions (tombstones included).
  await commit([
    { op: "patch", model: "Issue", id: id(2), fields: { title: "hot patched rust storage", priority: 9 } },
    { op: "delete", model: "Issue", id: id(4) },
    put(50, { ...issueFields(50), title: "hot eng rust newcomer", priority: 8 }),
    put(60, { ...issueFields(60), teamId: "", title: "public rust roadmap" }),
  ], ["team:eng"]);
  await commit([
    { op: "patch", model: "Issue", id: id(1), fields: { priority: 9, title: "hot design rust secret" }, syncGroups: ["team:design"] },
    { op: "delete", model: "Issue", id: id(3), syncGroups: ["team:design"] },
    put(51, { ...issueFields(51), title: "hot design rust newcomer", priority: 8 }),
  ], ["team:design"]);
  const oracle = seed.makeWorker(() => seed.oracleSeq as never, { r2: seed.oracleR2 });
  return { ...seed, oracle };
}

const stripSeqs = <T extends { headSeq?: number; partitionSeqs?: unknown }>(r: T) => {
  const { headSeq: _h, partitionSeqs: _p, ...rest } = r;
  return rest;
};
/** Logical query result: hit rows carry per-partition seqs, which differ from the oracle's. */
const logical = (r: QueryResult) => ({
  hits: r.hits.map((h) => ({ id: h.id, fields: h.fields, score: h.score })),
  nextCursor: r.nextCursor,
  hasNext: r.hasNext,
  total: r.total,
});

let sharedPartitionedIssues: ReturnType<typeof seedPartitionedIssues> | null = null;
const readOnlyPartitionedIssues = () => (sharedPartitionedIssues ??= seedPartitionedIssues());

describe("partitioned workspaces (resolvePartitions): query / aggregate / explain pushdown", () => {
  test("query + keyset pagination across partitions equals the single-sequencer oracle; partitionSeqs reported", async () => {
    const { worker, oracle, coverage, parts, r2 } = await readOnlyPartitionedIssues();
    expect(r2.keys()).toContain(`workspaces/${PWS}/partitions/team%3Aeng/manifest.json`);
    expect(r2.keys()).toContain(`workspaces/${PWS}/partitions/team%3Adesign/manifest.json`);
    expect(r2.keys().some((k) => k.includes("team%3Aarchive"))).toBe(false);
    const heads = coverage();
    expect(heads["team:eng"]).toBeGreaterThan(heads["team:design"]);

    const res = await post<QueryResult & { headSeq: number; partitionSeqs: Record<string, number> }>(
      worker, "/sync/query", { spec: { model: "Issue", includeTotal: true } },
    );
    expect(res.status).toBe(200);
    // 40 flushed + 3 hot puts - 2 hot deletes.
    expect(res.body.total).toBe(41);
    expect(new Set(ids(res.body)).size).toBe(41);
    expect(res.body.partitionSeqs).toEqual(heads);
    const hotHead = Math.max(parts.get("team:eng")!.manifest.headSeq, parts.get("team:design")!.manifest.headSeq);
    expect(res.body.headSeq).toBe(hotHead);

    const byId = await query(worker, { model: "Issue", filter: { type: "in", field: "_id", values: [id(1), id(2), id(3), id(4), id(51)] } });
    expect(ids(byId)).toEqual([id(1), id(2), id(51)]);
    expect(byId.hits[0]!.fields).toMatchObject({ priority: 9, title: "hot design rust secret", teamId: "design" });
    expect(byId.hits[1]!.fields).toMatchObject({ priority: 9, title: "hot patched rust storage", teamId: "eng" });
    expect(byId.hits.find((h) => h.id === id(0))).toBeUndefined();
    const busy = await query(worker, { model: "Issue", filter: { type: "eq", field: "_id", value: id(0) } });
    expect(busy.hits[0]!.fields.estimate).toBe(24);

    const orderFirst: QuerySpec = { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 4 };
    expect((await explain(worker, orderFirst, true)).counts.rowsReturned).toBe(4);
    const shapes: QuerySpec[] = [
      orderFirst,
      { model: "Issue", sort: [{ field: "estimate", direction: "desc" }], limit: 9 },
      { model: "Issue", filter: { type: "text", field: "title", query: "rust" }, sort: [{ field: "_score", direction: "desc" }], limit: 5 },
      { model: "Issue", filter: { type: "and", clauses: [{ type: "eq", field: "teamId", value: "eng" }, { type: "eq", field: "status", value: "todo" }] } },
      { model: "Issue", filter: { type: "range", field: "priority", gte: 1, lt: 9 }, sort: [{ field: "priority", direction: "desc" }, { field: "_id" }], limit: 9 },
      { model: "Issue", filter: { type: "prefix", field: "createdAt", prefix: "2026-02" }, select: ["_id", "priority"], limit: 6 },
      { model: "Issue", filter: { type: "ne", field: "status", value: "done" }, sort: [{ field: "createdAt" }], limit: 9, includeTotal: true },
    ];
    for (const user of ["admin", "eng"]) {
      for (const shape of shapes) {
        const full = await query(oracle, { ...shape, limit: null }, user);
        if (shape.sort?.some((s) => s.field === "_score")) {
          // BM25 statistics are per partition (RFC 0003 section 9.5), so
          // scores differ from one sequencer's: the merged order is by each
          // partition's scores, and a walk returns every match once.
          const page = await query(worker, shape, user);
          const scores = page.hits.map((h) => h.score!);
          expect(scores).toEqual([...scores].sort((a, b) => b - a));
          const walked = await walk((s) => query(worker, s, user), shape);
          expect(new Set(walked).size).toBe(walked.length);
          expect([...walked].sort()).toEqual(ids(full).sort());
          continue;
        }
        const got = logical(await query(worker, shape, user));
        const want = logical(await query(oracle, shape, user));
        expect(got).toEqual(want);
        // Keyset pages walk rows from both partitions in one global order; cursors are interchangeable.
        expect(await walk((s) => query(worker, s, user), shape)).toEqual(ids(full));
        let flip = 0;
        expect(await walk((s) => query(++flip % 2 ? worker : oracle, s, user), shape)).toEqual(ids(full));
      }
    }
    // Pages really mix partitions.
    const page = await query(worker, orderFirst);
    expect(new Set(page.hits.map((h) => h.fields.teamId))).toEqual(new Set(["eng", "design"]));
  });

  test("aggregate rollups combine every partition exactly", async () => {
    const { worker, oracle, coverage } = await readOnlyPartitionedIssues();
    const heads = coverage();
    const total = await post<AggregateResult & { partitionSeqs: Record<string, number> }>(
      worker, "/sync/aggregate", { model: "Issue", aggregate: { measures: [{ name: "n", kind: "countAll" }, { name: "s", kind: "sum", field: "priority" }] } },
    );
    expect(total.status).toBe(200);
    expect(total.body.partitionSeqs).toEqual(heads);
    const allRows = await query(oracle, { model: "Issue" });
    const expectedSum = allRows.hits.reduce((s, h) => s + (h.fields.priority as number), 0);
    expect(total.body.groups).toEqual([{ columns: { n: 41, s: expectedSum } }]);

    const specs: AggregateSpec[] = [
      {
        groups: [{ name: "team", field: "teamId", form: "value" }],
        measures: [
          { name: "n", kind: "countAll" },
          { name: "sumPri", kind: "sum", field: "priority" },
          { name: "avgEst", kind: "avg", field: "estimate" },
          { name: "minPri", kind: "min", field: "priority" },
          { name: "maxPri", kind: "max", field: "priority" },
        ],
      },
      { groups: [{ name: "status", field: "status", form: "value" }], measures: [{ name: "n", kind: "countAll" }], orderBy: [{ field: "n", direction: "desc" }, { field: "status" }] },
      { groups: [{ name: "tag", field: "tags", form: "expand" }], measures: [{ name: "n", kind: "countAll" }] },
      { groups: [{ name: "m", field: "createdAt", form: "bucket", bucket: "month" }], measures: [{ name: "n", kind: "countAll" }, { name: "s", kind: "sum", field: "estimate" }] },
      { groups: [{ name: "d", field: "createdAt", form: "bucket", bucket: "day" }], measures: [{ name: "n", kind: "countAll" }], having: { type: "range", field: "n", gte: 2 }, orderBy: [{ field: "n", direction: "desc" }, { field: "d" }], limit: 3 },
    ];
    for (const user of ["admin", "eng"]) {
      for (const agg of specs) {
        const spec: QuerySpec = { model: "Issue", aggregate: agg };
        expect(stripSeqs(await aggregate(worker, spec, user))).toEqual(stripSeqs(await aggregate(oracle, spec, user)));
      }
    }
    const byTeam = await aggregate(worker, { model: "Issue", aggregate: specs[0]! });
    expect(byTeam.groups.map((g) => [g.columns.team, g.columns.n])).toEqual([["", 1], ["design", 20], ["eng", 20]]);
  });

  test("explain analyze reports partitionSeqs and exact counts across partitions", async () => {
    const { worker, oracle, coverage } = await readOnlyPartitionedIssues();
    const heads = coverage();
    const specs: QuerySpec[] = [
      { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 3 },
      { model: "Issue", filter: { type: "eq", field: "status", value: "todo" } },
      { model: "Issue", filter: { type: "text", field: "title", query: "rust cache" } },
    ];
    for (const spec of specs) {
      const dry = await post<ExplainReport & { partitionSeqs: Record<string, number> }>(worker, "/sync/explain", { spec });
      expect(dry.status).toBe(200);
      expect(dry.body.done).toBe(false);
      expect(dry.body.partitionSeqs).toEqual(heads);
      const want = await explain(oracle, spec, false);
      expect(dry.body.selection).toBe(want.selection);

      const analyzed = await post<ExplainReport & { partitionSeqs: Record<string, number> }>(worker, "/sync/explain", { spec, analyze: true });
      expect(analyzed.body.done).toBe(true);
      expect(analyzed.body.partitionSeqs).toEqual(heads);
      const rows = await query(oracle, { ...spec, limit: spec.limit ?? null });
      expect(analyzed.body.counts.rowsReturned).toBe(rows.hits.length);
      const oracleAnalyzed = await explain(oracle, spec, true);
      expect(analyzed.body.counts.rowsMatched).toBe(oracleAnalyzed.counts.rowsMatched);
    }
  });

  test("team:eng user over a partitioned workspace never sees, counts, or explains team:design rows", async () => {
    const { worker, coverage, r2, sharded, codec } = await readOnlyPartitionedIssues();
    const engAll = await post<QueryResult & { partitionSeqs: Record<string, number> }>(
      worker, "/sync/query", { model: "Issue", includeTotal: true }, { user: "eng" },
    );
    // eng user resolves only its own partition (+ the empty one).
    const heads = coverage();
    expect(engAll.body.partitionSeqs).toEqual({ "team:eng": heads["team:eng"], [EMPTY_PARTITION]: 0 });
    // 20 eng rows - 1 hot delete + hot eng put + public row.
    expect(engAll.body.total).toBe(21);
    expect(engAll.body.hits.every((h) => h.fields.teamId === "eng" || h.fields.teamId === "")).toBe(true);
    const secret = await query(worker, { model: "Issue", filter: { type: "text", field: "title", query: "secret" } }, "eng");
    expect(secret.hits).toEqual([]);
    const engAgg = await aggregate(worker, { model: "Issue", aggregate: { groups: [{ name: "team", field: "teamId", form: "value" }], measures: [{ name: "n", kind: "countAll" }] } }, "eng");
    expect(engAgg.groups.map((g) => g.columns.team)).toEqual(["", "eng"]);
    expect(engAgg.groups.reduce((s, g) => s + (g.columns.n as number), 0)).toBe(21);
    const analyzed = await explain(worker, { model: "Issue", filter: { type: "text", field: "title", query: "rust" } }, true, "eng");
    const engRust = await query(worker, { model: "Issue", filter: { type: "text", field: "title", query: "rust" } }, "eng");
    expect(analyzed.counts.rowsMatched).toBe(engRust.hits.length);
    expect(engRust.hits.every((h) => h.fields.teamId !== "design")).toBe(true);

    // Even when an eng user is (mis)configured to read the design partition, SyncFilter still hides its rows.
    const leaky = createSyncbaseWorker({
      schema: SCHEMA,
      segmentCodec: codec,
      authenticate: async () => ({ workspaceId: PWS, userId: "eng", syncGroups: USERS.eng! }),
      getR2: () => r2,
      getSequencer: () => sharded as never,
      resolvePartitions: () => ["team:eng", "team:design"],
      upgradeToFanout: async () => new Response("ws"),
    });
    const leakyAll = await query(leaky, { model: "Issue" }, "eng");
    expect(ids(leakyAll)).toEqual(ids(engAll.body));
    const leakyAgg = await aggregate(leaky, { model: "Issue", aggregate: { measures: [{ name: "n", kind: "countAll" }] } }, "eng");
    expect(leakyAgg.groups[0]!.columns.n).toBe(21);
  });

  test("copy with a new ID and delete (busy team:eng -> quiet team:design): one live version, no duplicates, no stale values", async () => {
    const seed = await seedPartitionedWorkspace();
    const { commit, flush, worker, r2OnlyWorker, coverage } = seed;
    const MV = id(101);
    const others = [0, 2, 6, 8, 1, 3];
    await commit(others.map((i) => put(i)));
    await commit([put(100, { ...issueFields(100), teamId: "eng", title: "movable rust original", priority: 3, estimate: 5 })]);
    await commit(Array.from({ length: 30 }, (_, k) => ({ op: "patch", model: "Issue", id: id(0), fields: { estimate: k } }) as MutationOp), ["team:eng"]);
    await flush();
    const before = coverage();
    expect(before["team:eng"]).toBeGreaterThan(before["team:design"] + 20);

    await commit([put(101, { ...issueFields(101), teamId: "design", title: "movable rust original", priority: 3, estimate: 5 })]);
    await commit([{ op: "delete", model: "Issue", id: id(100), syncGroups: ["team:eng"] }]);

    const otherPri = others.reduce((s, i) => s + (issueFields(i).priority as number), 0);
    const check = async (
      w: Worker,
      expected: null | { title: string; priority: number; teamId: string },
    ) => {
      const all = await query(w, { model: "Issue", includeTotal: true });
      expect(new Set(ids(all)).size).toBe(all.hits.length);
      expect(all.total).toBe(others.length + (expected ? 1 : 0));
      const one = await query(w, { model: "Issue", filter: { type: "eq", field: "_id", value: MV } });
      if (expected) {
        expect(one.hits.length).toBe(1);
        expect(one.hits[0]!.fields).toMatchObject(expected);
      } else {
        expect(one.hits).toEqual([]);
      }
      // Stale R2 postings of the source copy never match.
      const stale = await query(w, { model: "Issue", filter: { type: "text", field: "title", query: "original" } });
      expect(ids(stale)).toEqual(expected?.title.includes("original") ? [MV] : []);
      const byPri = await query(w, { model: "Issue", filter: { type: "eq", field: "priority", value: 3 } });
      expect(ids(byPri).filter((x) => x === MV)).toEqual(expected?.priority === 3 ? [MV] : []);
      const agg = await aggregate(w, {
        model: "Issue",
        aggregate: { measures: [{ name: "n", kind: "countAll" }, { name: "s", kind: "sum", field: "priority" }] },
      });
      expect(agg.groups).toEqual([
        { columns: { n: others.length + (expected ? 1 : 0), s: otherPri + (expected?.priority ?? 0) } },
      ]);
      // A design-only user sees the moved row; an eng-only user never does.
      const design = await query(w, { model: "Issue", filter: { type: "eq", field: "_id", value: MV } }, "design");
      expect(ids(design)).toEqual(expected ? [MV] : []);
      const eng = await query(w, { model: "Issue", filter: { type: "eq", field: "_id", value: MV } }, "eng");
      expect(eng.hits).toEqual([]);
      const engCount = await aggregate(w, { model: "Issue", aggregate: { measures: [{ name: "n", kind: "countAll" }] } }, "eng");
      expect(engCount.groups[0]!.columns.n).toBe(others.filter((i) => team(i) === "eng").length);
    };
    USERS.design = ["team:design"];
    try {
      // 1. Source tombstone + destination copy both unflushed.
      const original = { title: "movable rust original", priority: 3, teamId: "design" };
      await check(worker, original);
      // 2. Both flushed: R2 segments of both partitions alone.
      await flush();
      await check(r2OnlyWorker, original);
      await check(worker, original);
      // 3. Hot update on the destination partition.
      await commit([{ op: "patch", model: "Issue", id: MV, fields: { title: "moved rust updated", priority: 42, teamId: "design" }, syncGroups: ["team:design"] }], ["team:design"], false);
      const updated = { title: "moved rust updated", priority: 42, teamId: "design" };
      await check(worker, updated);
      await flush();
      await check(r2OnlyWorker, updated);
      // 4. Delete on the destination partition: hot, then flushed.
      await commit([{ op: "delete", model: "Issue", id: MV, syncGroups: ["team:design"] }], ["team:design"], false);
      await check(worker, null);
      await flush();
      await check(r2OnlyWorker, null);
      await check(worker, null);
    } finally {
      delete USERS.design;
    }
  });

  test("the Rust row merge is order-independent and mergeRowStates (its WASM export) agrees with compaction, including equal-seq ties", async () => {
    const codec = createWasmSegmentCodec(wasm);
    const scalar = (value: ScalarValue, seqNo: number) => ({ kind: "scalar" as const, value, seq: seqNo });
    const row = (over: Partial<RowState>): RowState => ({
      fields: {},
      deletedAt: null,
      recreatedSeq: 0,
      syncGroupsSeq: 0,
      syncGroups: [],
      updatedSeq: 0,
      ...over,
    });
    const k = (i: number): RowKey => ({ model: "Issue", id: id(i) });
    // Partition A (busy) and B (quiet) independently hold the same keys.
    const a: Array<{ key: RowKey; row: RowState }> = [
      // Equal-seq scalar tie: canonical-bytes LWW picks one value deterministically.
      { key: k(1), row: row({ fields: { title: scalar("alpha", 10), priority: scalar(1, 10) }, syncGroups: ["team:eng"], syncGroupsSeq: 10, recreatedSeq: 10, updatedSeq: 10 }) },
      // Tombstone vs recreate at the SAME seq: the tombstone wins (deletedAt >= recreatedSeq).
      { key: k(2), row: row({ fields: { title: scalar("old", 5) }, syncGroups: ["team:eng"], syncGroupsSeq: 5, recreatedSeq: 5, deletedAt: 11, updatedSeq: 11 }) },
      // Moved row: source tombstone older than the destination copy -> live.
      { key: k(3), row: row({ fields: { title: scalar("src", 40), priority: scalar(7, 40) }, syncGroups: ["team:eng"], syncGroupsSeq: 40, recreatedSeq: 40, deletedAt: 41, updatedSeq: 41 }) },
      // Equal-seq sync-group tie: lexicographically larger group list wins.
      { key: k(4), row: row({ fields: { title: scalar("groups", 5) }, syncGroups: ["team:design"], syncGroupsSeq: 5, recreatedSeq: 5, updatedSeq: 5 }) },
    ];
    const b: Array<{ key: RowKey; row: RowState }> = [
      { key: k(1), row: row({ fields: { title: scalar("beta", 10), priority: scalar(2, 10) }, syncGroups: ["team:eng"], syncGroupsSeq: 10, recreatedSeq: 10, updatedSeq: 10 }) },
      { key: k(2), row: row({ fields: { title: scalar("new", 11) }, syncGroups: ["team:eng"], syncGroupsSeq: 11, recreatedSeq: 11, updatedSeq: 11 }) },
      { key: k(3), row: row({ fields: { title: scalar("dst", 42), priority: scalar(7, 42) }, syncGroups: ["team:design"], syncGroupsSeq: 42, recreatedSeq: 42, updatedSeq: 42 }) },
      { key: k(4), row: row({ fields: { title: scalar("groups", 5) }, syncGroups: ["team:eng"], syncGroupsSeq: 5, recreatedSeq: 5, updatedSeq: 5 }) },
    ];
    const blobA = codec.buildSegment(SCHEMA, a, "seg-a", 0, 1);
    const blobB = codec.buildSegment(SCHEMA, b, "seg-b", 0, 1);
    // The Rust segment merge (compaction) is order-independent and agrees with `mergeRowStates`.
    const rustMerge = (blobs: Uint8Array[]) =>
      new Map(codec.readRows(codec.compactBlobs(SCHEMA, blobs, 0, "merged", 1)).map((r) => [r.key.id, r.row]));
    const ab = rustMerge([blobA, blobB]);
    const ba = rustMerge([blobB, blobA]);
    for (const [key, row] of ab) {
      const other = ba.get(key)!;
      expect(isRowDeleted(other)).toBe(isRowDeleted(row));
      expect(other.syncGroups).toEqual(row.syncGroups);
      expect(other.fields).toEqual(row.fields);
    }
    for (let i = 0; i < a.length; i++) {
      const merged = mergeRowStates(a[i]!.row, b[i]!.row);
      const rust = ab.get(a[i]!.key.id)!;
      expect(isRowDeleted(rust)).toBe(isRowDeleted(merged));
      expect(rust.syncGroups).toEqual(merged.syncGroups);
      expect(rust.fields.title).toEqual(merged.fields.title);
    }
    expect(isRowDeleted(ab.get(id(2))!)).toBe(true);
    expect(ab.get(id(1))!.fields.title).toMatchObject({ value: "alpha" });
    expect(ab.get(id(3))!.fields.title).toMatchObject({ value: "dst" });
    // `mergeRowStates` is order-independent too.
    for (let i = 0; i < a.length; i++) {
      const ab = mergeRowStates(a[i]!.row, b[i]!.row);
      const ba = mergeRowStates(b[i]!.row, a[i]!.row);
      expect(isRowDeleted(ab)).toBe(isRowDeleted(ba));
      expect(ab.syncGroups).toEqual(ba.syncGroups);
      expect(ab.fields.title).toEqual(ba.fields.title);
    }
    expect(isRowDeleted(mergeRowStates(a[1]!.row, b[1]!.row))).toBe(true);
    expect(mergeRowStates(a[3]!.row, b[3]!.row).syncGroups).toEqual(["team:eng"]);
    // Rust: canonical bytes are length-prefixed, so "alpha" (len 5) beats "beta" (len 4).
    expect(mergeRowStates(a[0]!.row, b[0]!.row).fields.title).toEqual({ kind: "scalar", seq: 10, value: "alpha" });
  });

  test("mergeRowStates and compaction break equal-seq ties alike (FieldValue::canonical_bytes) across all scalar types", async () => {
    const codec = createWasmSegmentCodec(wasm);
    const makeRow = (fields: RowState["fields"]): RowState => ({
      fields,
      deletedAt: null,
      recreatedSeq: 10,
      syncGroupsSeq: 10,
      syncGroups: ["team:eng"],
      updatedSeq: 10,
    });
    const scalar = (value: ScalarValue) => ({ kind: "scalar" as const, value, seq: 10 });
    const pairs: Array<[string, ScalarValue, ScalarValue]> = [
      ["str_len", "alpha", "beta"],
      ["str_same_len", "abc", "abd"],
      ["str_utf8", "é", "z"],
      ["bool", false, true],
      ["i64_pos", 1, 256],
      ["i64_neg", -1, 1],
      ["f64", 1.5, 2.25],
      ["bytes", new Uint8Array([1, 2, 3]), new Uint8Array([9, 9])],
      ["json", { a: 1 }, { z: 99 }],
      ["null_vs_bool", null, false],
      ["i64_vs_f64", 5, 5.5],
      ["num_vs_str", 999, "a"],
      ["str_vs_bytes", "zzz", new Uint8Array([0])],
    ];
    const fieldsA: RowState["fields"] = {};
    const fieldsB: RowState["fields"] = {};
    for (const [name, va, vb] of pairs) {
      fieldsA[name] = scalar(va);
      fieldsB[name] = scalar(vb);
    }
    const key: RowKey = { model: "Issue", id: id(99) };
    const rowA = makeRow(fieldsA);
    const rowB = makeRow(fieldsB);
    const blobA = codec.buildSegment(SCHEMA, [{ key, row: rowA }], "tie-a", 0, 1);
    const blobB = codec.buildSegment(SCHEMA, [{ key, row: rowB }], "tie-b", 0, 1);
    const merged = (blobs: Uint8Array[]) => codec.readRows(codec.compactBlobs(SCHEMA, blobs, 0, "tie", 1))[0]!.row;
    const rustAB = merged([blobA, blobB]);
    expect(merged([blobB, blobA]).fields).toEqual(rustAB.fields);
    expect(mergeRowStates(rowA, rowB).fields).toEqual(rustAB.fields);
    expect(mergeRowStates(rowB, rowA).fields).toEqual(rustAB.fields);
  });

  test("partitions answer once each owner migrated and reindexed; empty partitions are skipped", async () => {
    @model({ name: "Task", loadStrategy: "instant" })
    class TaskV1 extends Model {
      @field({ fullText: true }) accessor label = "";
      @field({ indexed: true }) accessor teamId = "";
    }
    const schemaV1 = buildSchemaDescriptor([TaskV1]);
    const schemaV2 = JSON.parse(JSON.stringify(schemaV1));
    schemaV2.models.Task.fields.title = { ...schemaV2.models.Task.fields.label, name: "title" };
    delete schemaV2.models.Task.fields.label;
    if (Array.isArray(schemaV2.models.Task.fieldOrder)) schemaV2.models.Task.fieldOrder = ["title", "teamId"];
    const migrations: DeclarativeMigration[] = [
      { fromVersion: 1, toVersion: 2, steps: [{ kind: "renameField", model: "Task", from: "label", to: "title" }, { kind: "reindex", model: "Task" }] },
    ];
    const r2 = new MemoryR2Bucket();
    const codec = createWasmSegmentCodec(wasm);
    const sharded = new PartitionedWorkspaceSequencer({
      workspaceId: PWS,
      resolver: syncGroupPartitionResolver(),
      getPartition: (() => {
        const parts = new Map<string, WorkspaceSequencer>();
        return (pid: string) => {
          let s = parts.get(pid);
          if (!s) {
            s = new WorkspaceSequencer({ workspaceId: PWS, partitionId: pid, schema: schemaV1, sql: createMemorySql(), r2, wasm, segmentCodec: codec });
            parts.set(pid, s);
          }
          return s;
        };
      })(),
    });
    const t = (tid: string, label: string, teamId: string): MutationOp => ({ op: "put", partition: `team:${teamId}`, model: "Task", id: tid, fields: { label, teamId }, syncGroups: [`team:${teamId}`] });
    await sharded.commitBatch({
      userId: "admin",
      syncGroups: USERS.admin!,
      mutations: [t(rid("t1"), "migrate rust segments", "eng"), t(rid("t2"), "design rust secret", "design"), t(rid("t3"), "plain web task", "eng")].map((op, i) => ({ localSeq: i + 1, clientEventId: `m${i}`, op })),
    });
    await sharded.flushAllL0ToR2();
    const reader = new PartitionedEdgeSegmentReader(r2, codec, { schemaVersion: 2 });
    const base = {
      workspaceId: PWS,
      partitionIds: ["team:eng", "team:design", EMPTY_PARTITION],
      schema: schemaV2,
      spec: { model: "Task", filter: { type: "text", field: "title", query: "rust" } } as QuerySpec,
      syncGroups: USERS.admin!,
    };
    // Indexed for schemaVersion 1 until each partition's owner migrated.
    await expect(reader.readDeclarativeQuery(base)).rejects.toBeInstanceOf(IndexBuildingError);
    for (const pid of ["team:eng", "team:design"]) {
      const owner = new WorkspaceSequencer({ workspaceId: PWS, partitionId: pid, schema: schemaV2, schemaVersion: 2, migrations, sql: createMemorySql(), r2, wasm, segmentCodec: codec });
      await owner.compactLeveled({ force: true });
    }
    const res = await reader.readDeclarativeQuery(base);
    expect(ids(res)).toEqual([rid("t1"), rid("t2")]);
    expect(res.hits[0]!.fields.title).toBe("migrate rust segments");
    expect(res.partitionSeqs).toEqual({ "team:eng": 2, "team:design": 1, [EMPTY_PARTITION]: 0 });
    expect(res.headSeq).toBe(2);
    expect(ids(await reader.readDeclarativeQuery({ ...base, syncGroups: USERS.eng! }))).toEqual([rid("t1")]);
    const count = await reader.readDeclarativeAggregate({ ...base, spec: { model: "Task", aggregate: { measures: [{ name: "n", kind: "countAll" }] } } });
    expect(count.groups[0]!.columns.n).toBe(3);
    const raw = reader;
    // Nothing flushed at all: every partition is empty.
    const empty = await raw.readDeclarativeExplain({ ...base, workspaceId: "ws-none", analyze: true });
    expect(empty.counts.rowsReturned).toBe(0);
    expect(empty.partitionSeqs).toEqual({ "team:eng": 0, "team:design": 0, [EMPTY_PARTITION]: 0 });
    expect(empty.headSeq).toBe(0);
  });
});

@model({ name: "Blob", loadStrategy: "instant" })
class Blob extends Model {
  @field({ fullText: true }) accessor name = "";
  @field({ indexed: true }) accessor kind = "";
  @field({ type: "number", indexed: true }) accessor n = 0;
  @field({ type: "boolean" }) accessor ok = false;
  @field({ type: "bytes" }) accessor data: Uint8Array = new Uint8Array();
  @field({ type: "json" }) accessor meta: unknown = null;
  @crdtField(PnCounterCrdtCodec) accessor votes!: any;
}

describe("JSON and SBW1 /sync/query and /sync/aggregate bodies come straight from the engine", () => {
  test("byte-for-byte equal to responseJson and encodeWire of the wire result, for flushed and tail rows", async () => {
    const schema = buildSchemaDescriptor([Blob]);
    const r2 = new MemoryR2Bucket();
    const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });
    const seq = new WorkspaceSequencer({ workspaceId: "ws-json", schema, sql: createMemorySql(), r2, wasm, segmentCodec: codec });
    let n = 0;
    const commit = (ops: MutationOp[]) =>
      seq.commitBatch({ userId: "u", syncGroups: ["g"], mutations: ops.map((op) => ({ localSeq: ++n, clientEventId: `j${n}`, op })) });
    // Values whose JSON text is easy to get wrong: integer-like object keys (JS orders them
    // first), floats, exponents, -0, unicode and escapes, nested arrays, bytes, big ints.
    const metas: unknown[] = [
      { b: 1, "10": "x", "2": [1.5, -0, 1e21, 1e-7], a: { "01": true, "1": null } },
      ["line\nbreak", "quote\"", "\u2028", "é😀", "lone \ud800", 123456789012345680000],
      { nested: { deep: [[], {}] } },
      null,
      "just a string",
      0.1 + 0.2,
    ];
    const blob = (i: number): MutationOp => ({
      op: "put",
      model: "Blob",
      id: rid(`b${String(i).padStart(2, "0")}`),
      fields: {
        name: `blob ${i % 2 ? "alpha" : "beta"} ${i}`,
        kind: ["a", "b", "c"][i % 3]!,
        n: [0, -1.25, 2 ** 53 - 1, 1.5e-9, 7, -0, 3.14159][i % 7]!,
        ok: i % 2 === 0,
        data: new Uint8Array([i, 0, 255, 128]),
        meta: metas[i % metas.length] as ScalarValue,
      },
      syncGroups: ["g"],
    });
    const counter = PnCounterCrdtCodec.createDoc();
    await commit([
      ...Array.from({ length: 12 }, (_, i) => blob(i)),
      { op: "crdtUpdate", model: "Blob", id: rid("b03"), field: "votes", update: counter.increment("alice", 4), syncGroups: ["g"] },
    ]);
    await seq.flushL0ToR2();
    await commit([
      ...Array.from({ length: 6 }, (_, i) => blob(i + 20)),
      { op: "patch", model: "Blob", id: rid("b01"), fields: { n: 42.5, meta: { "3": "tail", z: [1, 2] } } },
      { op: "delete", model: "Blob", id: rid("b02") },
    ]);

    const reader = new EdgeSegmentReader(r2, codec);
    const tail = (model: string) => seq.readTail(model);
    const base = { workspaceId: "ws-json", schema, syncGroups: ["g"], tail };
    // The engine writes both bodies (not the fallbacks compared with themselves).
    const execution = (codec as { searchIndex?: { WasmIndexExecution: { prototype: object } } }).searchIndex!.WasmIndexExecution.prototype;
    expect(["setClientJson", "setClientWire"].every((m) => typeof (execution as Record<string, unknown>)[m] === "function")).toBe(true);
    const specs: QuerySpec[] = [
      { model: "Blob", includeTotal: true },
      { model: "Blob", sort: [{ field: "n", direction: "desc" }, { field: "_id" }], limit: 5 },
      { model: "Blob", filter: { type: "text", field: "name", query: "alpha" }, limit: 3, includeTotal: true },
      { model: "Blob", filter: { type: "in", field: "_id", values: ["b01", "b02", "b03", "b21"] } },
      { model: "Blob", select: ["_id", "data", "meta", "n"], limit: 4 },
      // Scores and a cursor with score statistics.
      { model: "Blob", filter: { type: "text", field: "name", query: "blob" }, sort: [{ field: "_score", direction: "desc" }], limit: 4 },
      { model: "Blob", filter: { type: "range", field: "n", gte: -2, lte: 10 }, sort: [{ field: "n" }], limit: 3, select: ["ok", "votes"] },
    ];
    let checked = 0;
    for (const spec of specs) {
      let page: QuerySpec | null = spec;
      while (page) {
        const json = await reader.readDeclarativeQueryJson({ ...base, spec: page });
        const bin = await reader.readDeclarativeQueryWire({ ...base, spec: page });
        const wire = await reader.readDeclarativeQuery({ ...base, spec: page });
        expect(json).toBe(responseJson(wire));
        expect(Array.from(bin)).toEqual(Array.from(encodeWire(wire)));
        checked++;
        page = wire.nextCursor ? { ...page, after: wire.nextCursor } : null;
      }
    }
    expect(checked).toBeGreaterThan(specs.length);

    const aggregates: AggregateSpec[] = [
      { measures: [{ name: "n", kind: "countAll" }] },
      {
        groups: [{ name: "kind", field: "kind", form: "value" }],
        measures: [
          { name: "c", kind: "countAll" },
          { name: "sum", kind: "sum", field: "n" },
          { name: "avg", kind: "avg", field: "n" },
          { name: "min", kind: "min", field: "n" },
        ],
        orderBy: [{ field: "kind" }],
      },
    ];
    for (const agg of aggregates) {
      const spec = { model: "Blob", aggregate: agg };
      const json = await reader.readDeclarativeAggregateJson({ ...base, spec });
      const result = await reader.readDeclarativeAggregate({ ...base, spec });
      expect(json).toBe(responseJson(result));
      expect(Array.from(await reader.readDeclarativeAggregateWire({ ...base, spec }))).toEqual(Array.from(encodeWire(result)));
    }
  });
});

describe("declarative query errors", () => {
  // Earlier-phase bug (Phase 0 benchmark): a WASM trap in a query (1M rows,
  // `unreachable` from running out of wasm32 memory) was answered as HTTP 400.
  test("a WASM trap is a server fault, engine errors are client errors", () => {
    expect(toDeclarativeQueryError(new WebAssembly.RuntimeError("unreachable")).clientError).toBe(false);
    expect(toDeclarativeQueryError("invalid query: model name must not be empty").clientError).toBe(true);
    expect(toDeclarativeQueryError("corrupt segment: bad footer").clientError).toBe(false);
  });
});
