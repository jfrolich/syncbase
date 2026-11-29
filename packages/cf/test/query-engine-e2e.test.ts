import { afterEach, beforeAll, describe, expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import {
  type AggregateResult,
  type AggregateSpec,
  type DeclarativeMigration,
  type ExplainReport,
  Model,
  type MutationOp,
  type QueryCursor,
  type QueryResult,
  type QuerySpec,
  RemoteQueryError,
  type RowKey,
  type RowState,
  type ScalarValue,
  SyncedStore,
  UpgradeRequiredError,
  WasmLocalEngine,
  WebSocketSyncTransport,
  buildSchemaDescriptor,
  decodeWire,
  field,
  model,
  SYNCBASE_BINARY_MIME,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  EdgeSegmentReader,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceSequencer,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  querySegmentsDeclarative,
  syncFilterJson,
} from "../src/index.ts";

function createMemorySql(): SqlStorageLike {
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

const id = (i: number) => `iss-${String(i).padStart(3, "0")}`;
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
  return { r2, seq, codec, worker };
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

describe("POST /sync/query | /sync/aggregate | /sync/explain over R2 v5 segments + hot DO rows", () => {
  test("query: index fusion, range, prefix, BM25, OrderFirst vs TopK, keyset pages, SBW1, hot shadowing", async () => {
    const { worker, r2 } = await seedWorkspace();
    const manifest = JSON.parse(await (await r2.get(`workspaces/${WS}/manifest.json`))!.text());
    expect(manifest.segments.length).toBe(2);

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

    // OrderFirst vs CandidateFirstTopK plans return the right top-k.
    const orderFirst: QuerySpec = { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 4 };
    expect((await explain(worker, orderFirst, false)).selectedPlan).toContain("OrderFirst(priority Desc)");
    expect(ids(await query(worker, orderFirst))).toEqual([id(1), id(2), id(50), id(51)]);
    const topK: QuerySpec = { model: "Issue", sort: [{ field: "estimate", direction: "desc" }], limit: 3 };
    expect((await explain(worker, topK, false)).selectedPlan).toContain("CandidateFirstTopK");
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

    // GET /sync/query keeps working unchanged next to the POST endpoints.
    const legacy = await worker.fetch(new Request("https://edge.test/sync/query?model=Issue&limit=2"), {});
    expect(legacy.status).toBe(200);
    expect(((await legacy.json()) as { rows: unknown[] }).rows.length).toBe(2);
  });

  test("aggregate: value, expand, bucket, measures, having, orderBy, limit", async () => {
    const { worker } = await seedWorkspace();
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

  test("explain: dry and analyzed plans with real Rust operators and rendered text", async () => {
    const { worker } = await seedWorkspace();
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
    for (const [spec, needles] of cases) {
      const dry = await explain(worker, spec, false);
      expect(dry.analyzed).toBe(false);
      expect(dry.actual).toBeUndefined();
      for (const needle of needles) expect(dry.text).toContain(needle);

      const analyzed = await explain(worker, spec, true);
      expect(analyzed.analyzed).toBe(true);
      expect(analyzed.text).toContain("  actual:     candidates=");
      expect(analyzed.actual!.segmentsConsulted).toBe(2);
      const rows = await query(worker, { ...spec, limit: spec.limit ?? null });
      expect(analyzed.actual!.rowsReturned).toBe(rows.hits.length);
    }
    const fused = await explain(worker, cases[4]![0], false);
    expect(fused.planner.rewrites.map((r) => r.rule)).toContain("compound-index-fusion(by_team_status)");
    // `{ ...spec, analyze }` body form.
    const flat = await post<ExplainReport>(worker, "/sync/explain", { ...cases[0]![0], analyze: true });
    expect(flat.status).toBe(200);
    expect(flat.body.analyzed).toBe(true);
  });
});

describe("Fan-out hot mirror rows (partial patches, bare tombstones, auth shadows)", () => {
  test("partial hot rows merge over their R2 segment state; tombstones shadow flushed rows", async () => {
    const { r2, seq, codec } = await seedWorkspace();
    const scalar = (value: ScalarValue, seqNo: number) => ({ kind: "scalar" as const, value, seq: seqNo });
    const mirrorRows: Array<{ key: RowKey; row: RowState }> = [
      // Partial patch: only `priority`, no sync groups (seq 0 keeps the segment's groups).
      {
        key: { model: "Issue", id: id(6) },
        row: { fields: { priority: scalar(7, 100) }, deletedAt: null, recreatedSeq: 0, syncGroupsSeq: 0, syncGroups: [], updatedSeq: 100 },
      },
      // Bare tombstone of a flushed eng row.
      {
        key: { model: "Issue", id: id(8) },
        row: { fields: {}, deletedAt: 101, recreatedSeq: 0, syncGroupsSeq: 0, syncGroups: [], updatedSeq: 101 },
      },
      // Metadata-only shadow: eng row moved to team:design in the hot tail.
      {
        key: { model: "Issue", id: id(10) },
        row: { fields: {}, deletedAt: null, recreatedSeq: 0, syncGroupsSeq: 102, syncGroups: ["team:design"], updatedSeq: 102 },
      },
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
    expect(res.headSeq).toBe(102);
    const byPriority = await query(worker, { model: "Issue", filter: { type: "eq", field: "priority", value: 7 } }, "eng");
    expect(ids(byPriority)).toEqual([id(6)]);
  });
});

describe("row-level authorization (SyncFilter) is enforced inside the Rust engine", () => {
  test("team:eng user never sees, counts, or explains team:design rows (R2 or hot WAL)", async () => {
    const { worker } = await seedWorkspace();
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
    expect(analyzed.actual!.rowsMatched).toBe(engRust.hits.length);
    expect(analyzed.actual!.rowsReturned).toBe(engRust.hits.length);
    const adminAnalyzed = await explain(worker, { model: "Issue", filter: { type: "text", field: "title", query: "rust" } }, true, "admin");
    expect(adminAnalyzed.actual!.rowsMatched).toBeGreaterThan(analyzed.actual!.rowsMatched);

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
    expect(manifest.segments.map((s: { syncGroups: string[] }) => s.syncGroups)).toEqual([
      ["team:design"],
      ["team:eng"],
      ["team:design"],
    ]);

    const reader = new EdgeSegmentReader(r2, codec);
    const base = { workspaceId: WS, schema: SCHEMA, spec: { model: "Issue" } as QuerySpec, syncGroups: USERS.eng! };
    expect(ids(await reader.readDeclarativeQuery(base))).toEqual([id(0)]);
    const analyzed = await reader.readDeclarativeExplain({ ...base, analyze: true });
    expect(analyzed.actual!.segmentsConsulted).toBe(2);
    expect(analyzed.actual!.rowsReturned).toBe(1);
    const admin = await reader.readDeclarativeExplain({ ...base, syncGroups: USERS.admin!, analyze: true });
    expect(admin.actual!.segmentsConsulted).toBe(3);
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
    const manifest = JSON.parse(await (await r2.get(`workspaces/${WS}/manifest.json`))!.text());
    const blobs = await Promise.all(
      manifest.segments.map(async (s: { id: string }) =>
        new Uint8Array(await (await r2.get(`workspaces/${WS}/segments/${s.id}.sbseg`))!.arrayBuffer()),
      ),
    );
    const none = await querySegmentsDeclarative(SCHEMA, blobs, [], { model: "Issue" }, [], wasm);
    expect(ids(none)).toEqual([id(60)]);
    const trusted = await querySegmentsDeclarative(SCHEMA, blobs, [], { model: "Issue" }, undefined, wasm);
    expect(trusted.hits.length).toBe(42);
  });
});

describe("client remote transport <-> local WasmLocalEngine parity", () => {
  const realFetch = globalThis.fetch;
  afterEach(() => {
    globalThis.fetch = realFetch;
  });

  async function hydratedStore(worker: Worker, binary: boolean) {
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) =>
      worker.fetch(new Request(input, init), {})) as typeof fetch;
    const transport = new WebSocketSyncTransport({
      baseUrl: "https://edge.test",
      userId: "eng",
      binary,
      autoReconnect: false,
    });
    const localEngine = new WasmLocalEngine(wasm, SCHEMA);
    const store = new SyncedStore({ models: [Issue], localEngine, transport, userId: "eng" });
    const boot = await transport.fetchBootstrap(USERS.eng!);
    await localEngine.hydrateRows(boot.rows, boot.headSeq);
    return { store, transport };
  }

  for (const binary of [false, true]) {
    test(`[${binary ? "SBW1" : "JSON"}] remoteQuery / remoteAggregate / remoteExplain match the local engine, cursors cross the boundary`, async () => {
      const { worker } = await seedWorkspace();
      const { store } = await hydratedStore(worker, binary);

      const shapes: QuerySpec[] = [
        { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 4 },
        { model: "Issue", filter: { type: "text", field: "title", query: "rust" }, sort: [{ field: "_score", direction: "desc" }], limit: 3 },
        { model: "Issue", filter: { type: "ne", field: "status", value: "done" }, sort: [{ field: "estimate" }], limit: 5, includeTotal: true },
        { model: "Issue", filter: { type: "prefix", field: "createdAt", prefix: "2026-03" }, select: ["_id", "priority"], limit: 6 },
      ];
      for (const shape of shapes) {
        const remote = await store.remoteQuery(shape);
        const local = store._runQuery(shape);
        const { headSeq, ...remoteResult } = remote;
        expect(headSeq).toBeGreaterThan(0);
        expect(ids(remoteResult)).toEqual(ids(local));
        expect(remoteResult.hits.map((h) => [h.fields, h.score])).toEqual(local.hits.map((h) => [h.fields, h.score]));
        expect(remoteResult.nextCursor).toEqual(local.nextCursor);
        expect(remoteResult.total).toEqual(local.total);

        // Alternate remote / local pages: every cursor continues on the other engine.
        const full = store._runQuery({ ...shape, limit: null });
        let flip = 0;
        const seen = await walk(async (spec) => {
          flip++;
          if (flip % 2 === 1) {
            const { headSeq: _h, ...page } = await store.remoteQuery(spec);
            return page;
          }
          return store._runQuery(spec);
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
        const { headSeq: _h, ...remote } = await store.remoteAggregate(spec);
        expect(remote).toEqual(store._aggregateQuery(spec));
        const builder = store.query(Issue).whereNe("status", "done");
        const { headSeq: _h2, ...viaBuilder } = await builder.remoteAggregate(aggregate);
        expect(viaBuilder).toEqual(builder.aggregate(aggregate));
      }

      for (const shape of shapes) {
        const { headSeq: _h, ...remoteDry } = await store.remoteExplain(shape);
        const localDry = store._explainQuery(shape);
        expect(remoteDry.selectedPlan).toBe(localDry.selectedPlan);
        expect(remoteDry.logicalPlan).toBe(localDry.logicalPlan);
        expect(remoteDry.operators).toEqual(localDry.operators);
        const remoteAnalyzed = await store.remoteExplain(shape, { analyze: true });
        const localAnalyzed = store._explainQuery(shape, { analyze: true });
        expect(remoteAnalyzed.actual!.rowsReturned).toBe(localAnalyzed.actual!.rowsReturned);
        expect(remoteAnalyzed.actual!.rowsMatched).toBe(localAnalyzed.actual!.rowsMatched);
      }

      // SyncbaseQuery builder helpers.
      const q = store.query(Issue).search("rust", ["title"]).orderBy("_score", "desc").limit(3);
      const remotePage = await q.remotePage();
      expect(remotePage.hits.map((h) => h.id)).toEqual(q.page().items.map((i) => i.id));
      expect((await q.remoteExplain({ analyze: true })).analyzed).toBe(true);
      await expect(store.query(Issue).filter(() => true).remotePage()).rejects.toThrow(".filter() predicate");
      await expect(store.query(Issue).filter(() => true).remoteAggregate({ measures: [{ name: "n", kind: "countAll" }] })).rejects.toThrow(".filter() predicate");
      await expect(store.query(Issue).filter(() => true).remoteExplain()).rejects.toThrow(".filter() predicate");

      // Remote 400s surface as RemoteQueryError with the engine message.
      const err = await store.remoteQuery({ model: "Issue", limit: 0 }).catch((e) => e);
      expect(err).toBeInstanceOf(RemoteQueryError);
      expect((err as Error).message).toMatch(/^query limit exceeded: limit \(0\)/);
    });
  }

  test("stores without a remote-capable transport reject cleanly", async () => {
    const store = new SyncedStore({ models: [Issue], localEngine: new WasmLocalEngine(wasm, SCHEMA) });
    await expect(store.remoteQuery({ model: "Issue" })).rejects.toThrow("requires a transport");
    await expect(store.query(Issue).remotePage()).rejects.toThrow("requires a transport");
  });
});

describe("on-read migration, HTTP 426, and HTTP 400", () => {
  test("outdated schemaVersion 1 segments are migrated on read under schemaVersion 2", async () => {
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
        { localSeq: 1, clientEventId: "t1", op: { op: "put", model: "Task", id: "t1", fields: { label: "migrate rust segments", teamId: "eng" }, syncGroups: ["team:eng"] } },
        { localSeq: 2, clientEventId: "t2", op: { op: "put", model: "Task", id: "t2", fields: { label: "design rust secret", teamId: "design" }, syncGroups: ["team:design"] } },
        { localSeq: 3, clientEventId: "t3", op: { op: "put", model: "Task", id: "t3", fields: { label: "plain web task", teamId: "eng" }, syncGroups: ["team:eng"] } },
      ],
    });
    await seqV1.flushL0ToR2();
    const manifest = JSON.parse(await (await r2.get(`workspaces/${WS}/manifest.json`))!.text());
    expect(manifest.segments.every((s: { schemaVersion?: number }) => (s.schemaVersion ?? 1) === 1)).toBe(true);

    const worker = createSyncbaseWorker({
      schema: schemaV2,
      segmentCodec: codec,
      schemaVersion: 2,
      minClientSchemaVersion: 2,
      migrations,
      hotReadSource: "r2-only",
      authenticate: async (req) => ({ workspaceId: WS, userId: "u", syncGroups: USERS[req.headers.get("x-user") ?? "admin"]! }),
      getR2: () => r2,
      getSequencer: () => seqV1,
      upgradeToFanout: async () => new Response("ws"),
    });

    const res = await post<QueryResult>(
      worker,
      "/sync/query",
      { model: "Task", filter: { type: "text", field: "title", query: "rust" } },
      { user: "eng", schemaVersion: 2 },
    );
    expect(res.status).toBe(200);
    expect(ids(res.body)).toEqual(["t1"]);
    expect(res.body.hits[0]!.fields).toMatchObject({ title: "migrate rust segments", priority: 3 });
    expect(res.body.hits[0]!.fields.label).toBeUndefined();
    const agg = await post<AggregateResult>(
      worker,
      "/sync/aggregate",
      { model: "Task", aggregate: { measures: [{ name: "s", kind: "sum", field: "priority" }] } },
      { user: "eng", schemaVersion: 2 },
    );
    expect(agg.body.groups[0]!.columns.s).toBe(6);

    // Without migrations the reader serves raw v1 rows (no `title`).
    const reader = new EdgeSegmentReader(r2, codec, { schemaVersion: 2 });
    const raw = await reader.readDeclarativeQuery({
      workspaceId: WS,
      schema: schemaV2,
      spec: { model: "Task", filter: { type: "text", field: "title", query: "rust" } },
      syncGroups: USERS.eng!,
    });
    expect(raw.hits).toEqual([]);
    const migrated = await reader.readDeclarativeQuery({
      workspaceId: WS,
      schema: schemaV2,
      spec: { model: "Task", filter: { type: "text", field: "title", query: "rust" } },
      syncGroups: USERS.eng!,
      migrations,
      targetSchemaVersion: 2,
    });
    expect(ids(migrated)).toEqual(["t1"]);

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
      const transport = new WebSocketSyncTransport({ baseUrl: "https://edge.test", schemaVersion: 1, binary: false, autoReconnect: false });
      const upgradeErr = await transport.remoteQuery({ model: "Task" }).catch((e) => e);
      expect(upgradeErr).toBeInstanceOf(UpgradeRequiredError);
      expect((upgradeErr as UpgradeRequiredError).info.minClientSchemaVersion).toBe(2);
    } finally {
      globalThis.fetch = realFetch;
    }
  });

  test("invalid specs, exceeded limits, unknown models, mismatched cursors, and bad JSON get HTTP 400", async () => {
    const { worker } = await seedWorkspace();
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
