import { beforeAll, describe, expect, test } from "bun:test";
import { autorun } from "@syncbase/reactive";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type AggregateSpec,
  type CommittedEvent,
  type FilterExpr,
  type LocalEngineAdapter,
  MemoryLocalEngine,
  Model,
  OpfsWorkerClient,
  OpfsWorkerHost,
  type MutationOp,
  type QueryCursor,
  type QueryResult,
  type QuerySpec,
  type RustWasmModule,
  type ScalarValue,
  type SchemaDescriptor,
  SyncedStore,
  WasmLocalEngine,
  buildSchemaDescriptor,
  executeQuery,
  explainPlan,
  field,
  formatF64Ryu,
  fromWireQueryResult,
  jsValueToWireValue,
  model,
  orderFirstIsCheaper,
  orderFirstStopAt,
  queryBindingHash,
  toWireQuerySpec,
  wireValueToJsValue,
} from "../src/index.ts";

@model({
  name: "Issue",
  loadStrategy: "instant",
  indexes: [{ name: "by_team_status", fields: ["teamId", "status"] }],
})
class Issue extends Model {
  @field({ fullText: true }) accessor title = "";
  @field() accessor body = "";
  @field({ indexed: true }) accessor status = "todo";
  @field({ indexed: true }) accessor teamId = "";
  @field({ type: "number", indexed: true }) accessor priority = 0;
  @field({ type: "number" }) accessor estimate = 0;
  @field({ indexed: true, optional: true }) accessor assignee: string | null = null;
  @field({ type: "json" }) accessor tags: string[] = [];
  @field({ indexed: true }) accessor createdAt = "";
}

const SCHEMA: SchemaDescriptor = buildSchemaDescriptor([Issue]);

const STATUSES = ["todo", "in_progress", "done", "canceled"];
const TEAMS = ["eng", "design", "ops"];
const WORDS = [
  "rust segment reader",
  "range cache warmup",
  "dark theme polish",
  "offline queue replay",
  "bloom filter footer",
  "segment compaction rust",
  "full text search ranking",
  "keyset cursor pagination",
];

/** Deterministic row fields: nulls, negatives, floats, missing fields, arrays, ISO dates. */
function issueFields(i: number): Record<string, ScalarValue> {
  const fields: Record<string, ScalarValue> = {
    title: `${WORDS[i % WORDS.length]} ${i % 3 === 0 ? "rust" : "web"} #${i}`,
    body: i % 4 === 0 ? `Segment notes ${i}: Rust-backed` : `notes for ${i}`,
    status: STATUSES[i % STATUSES.length]!,
    teamId: TEAMS[i % TEAMS.length]!,
    priority: (i * 7) % 5 - 2, // -2..2
    estimate: i % 5 === 0 ? 0.5 + i / 4 : i - 10, // floats, negatives, integers
    tags: i % 3 === 0 ? ["bug", "p1"] : i % 3 === 1 ? ["feature"] : [],
    createdAt: new Date(Date.UTC(2026, i % 3 === 0 ? 1 : 2, 1 + (i % 27), (i * 5) % 24, i % 60)).toISOString(),
  };
  if (i % 4 !== 1) fields.assignee = i % 4 === 3 ? null : `user-${i % 3}`;
  return fields;
}

const id = (i: number) => `iss-${String(i).padStart(3, "0")}`;

function put(i: number, fields = issueFields(i)): MutationOp {
  return { op: "put", model: "Issue", id: id(i), fields, syncGroups: [`team:${fields.teamId}`] };
}

let wasmMod: RustWasmModule;
let mem: MemoryLocalEngine;
let wasm: WasmLocalEngine;
let engines: Array<[string, LocalEngineAdapter]>;

async function applyBoth(fn: (e: LocalEngineAdapter) => Promise<unknown>): Promise<void> {
  await fn(mem);
  await fn(wasm);
}

/** Confirmed rows 0..23 (flushed to an SBSEG001 segment), 24..35 (memtable), optimistic edits, a fork. */
async function seedEngines(): Promise<void> {
  mem = new MemoryLocalEngine(SCHEMA);
  wasm = new WasmLocalEngine(wasmMod, SCHEMA);
  engines = [
    ["memory", mem],
    ["wasm", wasm],
  ];
  const batch = (from: number, to: number, seq0: number) => {
    const events: CommittedEvent[] = [];
    for (let i = from; i < to; i++) {
      events.push({ seq: seq0 + i - from, clientEventId: null, op: put(i) });
    }
    return { events, rejected: [], headSeq: seq0 + to - from - 1 };
  };
  await applyBoth((e) => e.applyServerBatch(batch(0, 24, 1)));
  expect(wasm.flushL0()).not.toBeNull();
  await applyBoth((e) => e.applyServerBatch(batch(24, 36, 25)));

  // Optimistic overlay: shadow + delete flushed rows, insert a new row.
  await applyBoth((e) =>
    e.applyLocal("c1", {
      op: "patch",
      model: "Issue",
      id: id(2),
      fields: { status: "done", priority: 9, title: "patched rust overlay title" },
    }),
  );
  await applyBoth((e) => e.applyLocal("c2", { op: "delete", model: "Issue", id: id(5) }));
  await applyBoth((e) => e.applyLocal("c3", put(40)));

  // Named fork overlay on top of confirmed state.
  mem.createOverlay("draft");
  wasm.createOverlay("draft");
  await applyBoth((e) =>
    e.applyLocalToOverlay!("draft", "d1", {
      op: "patch",
      model: "Issue",
      id: id(3),
      fields: { status: "in_progress", priority: -7, assignee: "drafter" },
    }),
  );
  await applyBoth((e) => e.applyLocalToOverlay!("draft", "d2", { op: "delete", model: "Issue", id: id(4) }));
  await applyBoth((e) => e.applyLocalToOverlay!("draft", "d3", put(50, { ...issueFields(50), title: "draft only rust row" })));
}

/** Comparable projection of a result (rows checked separately; seq numbers differ by design). */
function comparable(res: QueryResult) {
  return {
    hits: res.hits.map((h) => ({ id: h.id, fields: h.fields, hasRow: h.row !== undefined })),
    scores: res.hits.map((h) => h.score),
    total: res.total,
    hasNext: res.hasNext,
    nextCursor: res.nextCursor,
  };
}

function expectSameResult(a: QueryResult, b: QueryResult): void {
  const ca = comparable(a);
  const cb = comparable(b);
  expect(ca.hits).toEqual(cb.hits);
  expect(ca.total).toEqual(cb.total);
  expect(ca.hasNext).toBe(cb.hasNext);
  expect(ca.nextCursor).toEqual(cb.nextCursor);
  expect(ca.scores.length).toBe(cb.scores.length);
  ca.scores.forEach((s, i) => {
    if (s === undefined) expect(cb.scores[i]).toBeUndefined();
    else expect(cb.scores[i]).toBeCloseTo(s, 9);
  });
}

function errorOf(fn: () => unknown): string | null {
  try {
    fn();
    return null;
  } catch (err) {
    return err instanceof Error ? err.message : String(err);
  }
}

/** Run `spec` on both engines (optimistic view and the `draft` fork) and require identical output. */
function parity(spec: QuerySpec): QueryResult {
  const memErr = errorOf(() => mem.query(spec));
  const wasmErr = errorOf(() => wasm.query(spec));
  expect(memErr).toBe(wasmErr);
  if (memErr) throw new Error(memErr);
  const a = mem.query(spec);
  const b = wasm.query(spec);
  expectSameResult(a, b);
  expectSameResult(mem.queryInOverlay("draft", spec), wasm.queryInOverlay("draft", spec));
  expect(mem.countQuery(spec)).toBe(wasm.countQuery(spec));
  expect(mem.countQueryInOverlay("draft", spec)).toBe(wasm.countQueryInOverlay("draft", spec));
  // Plans differ (the TypeScript planner, the Rust index executor); the
  // analyzed reports return the same rows.
  const ma = mem.explain(spec, { analyze: true });
  const wa = wasm.explain(spec, { analyze: true });
  expect(ma.model).toBe(wa.model);
  expect(ma.counts.rowsReturned).toBe(wa.counts.rowsReturned);
  return a;
}

const ids = (r: QueryResult) => r.hits.map((h) => h.id);

beforeAll(async () => {
  wasmMod = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
  await seedEngines();
});

describe("query wire contract", () => {
  test("JS values encode to Rust Value JSON and back", () => {
    expect(jsValueToWireValue(5)).toEqual({ t: "I64", v: 5 });
    expect(jsValueToWireValue(-0)).toEqual({ t: "I64", v: -0 });
    expect(jsValueToWireValue(2.5)).toEqual({ t: "F64", v: 2.5 });
    expect(jsValueToWireValue(2 ** 60)).toEqual({ t: "F64", v: 2 ** 60 });
    expect(jsValueToWireValue("a")).toEqual({ t: "String", v: "a" });
    expect(jsValueToWireValue(true)).toEqual({ t: "Bool", v: true });
    expect(jsValueToWireValue(null)).toEqual({ t: "Null" });
    expect(jsValueToWireValue(undefined)).toEqual({ t: "Null" });
    expect(jsValueToWireValue(new Uint8Array([1, 2]))).toEqual({ t: "Bytes", v: [1, 2] });
    expect(jsValueToWireValue(["x", 1])).toEqual({ t: "Json", v: '["x",1]' });
    expect(() => jsValueToWireValue(Number.NaN)).toThrow("must be finite");
    expect(wireValueToJsValue({ t: "Json", v: '{"a":[1]}' })).toEqual({ a: [1] });
    expect(wireValueToJsValue({ t: "Bytes", v: [7] })).toEqual(new Uint8Array([7]));

    const wire = toWireQuerySpec({
      model: "Issue",
      filter: { type: "range", field: "priority", gte: 1 },
      sort: [{ field: "priority", direction: "desc" }],
    });
    expect(wire).toEqual({
      model: "Issue",
      filter: { type: "range", field: "priority", gt: null, gte: { t: "I64", v: 1 }, lt: null, lte: null },
      sort: [{ field: "priority", direction: "desc", nulls: "last" }],
      limit: null,
      offset: null,
      after: null,
      includeTotal: false,
      select: null,
      aggregate: null,
    });
    expect(
      fromWireQueryResult({
        hits: [{ id: "a", score: 1.5, fields: { n: { t: "I64", v: 3 }, j: { t: "Json", v: "[1]" } } }],
        hasNext: true,
        nextCursor: { version: 1, model: "Issue", bindingHash: "x", sortValues: [{ t: "Null" }], lastId: "a" },
      }),
    ).toEqual({
      hits: [{ id: "a", score: 1.5, fields: { n: 3, j: [1] } }],
      hasNext: true,
      nextCursor: { version: 1, model: "Issue", bindingHash: "x", sortValues: [null], lastId: "a" },
    });
  });

  test("ryu f64 formatting matches serde_json", () => {
    expect(formatF64Ryu(1.5)).toBe("1.5");
    expect(formatF64Ryu(100)).toBe("100.0");
    expect(formatF64Ryu(0.001)).toBe("0.001");
    expect(formatF64Ryu(1e-7)).toBe("1e-7");
    expect(formatF64Ryu(1.25e-7)).toBe("1.25e-7");
    expect(formatF64Ryu(1e16)).toBe("1e16");
    expect(formatF64Ryu(1.5e300)).toBe("1.5e300");
    expect(formatF64Ryu(-2.75)).toBe("-2.75");
  });

  test("binding hash and cursors are interchangeable between engines", () => {
    for (const estimate of [1.5, 1e-7, 12345.678, -3.25e21]) {
      const spec: QuerySpec = {
        model: "Issue",
        filter: {
          type: "and",
          clauses: [
            { type: "range", field: "estimate", gt: estimate },
            { type: "text", query: "rüst \"quote\"\n" },
            { type: "in", field: "tags", values: [["bug"], null, true, new Uint8Array([255])] },
          ],
        },
        sort: [{ field: "estimate", direction: "desc", nulls: "first" }],
        limit: 1,
      };
      const res = wasm.query(spec);
      const expected = queryBindingHash(toWireQuerySpec(spec));
      if (res.nextCursor) expect(res.nextCursor.bindingHash).toBe(expected);
      expect(mem.query(spec).nextCursor?.bindingHash ?? expected).toBe(expected);
    }
    const spec: QuerySpec = {
      model: "Issue",
      filter: { type: "ne", field: "status", value: "canceled" },
      sort: [{ field: "estimate", direction: "desc" }],
      limit: 4,
    };
    const fromWasm = wasm.query(spec).nextCursor!;
    const fromMem = mem.query(spec).nextCursor!;
    expect(fromMem).toEqual(fromWasm);
    expect(fromMem.bindingHash).toBe(queryBindingHash(toWireQuerySpec(spec)));
    // A cursor minted by one engine continues on the other.
    expect(ids(mem.query({ ...spec, after: fromWasm }))).toEqual(ids(wasm.query({ ...spec, after: fromMem })));
  });
});

describe("MemoryLocalEngine === WasmLocalEngine parity", () => {
  const FILTERS: Array<[string, FilterExpr | undefined]> = [
    ["all", undefined],
    ["explicit all", { type: "all" }],
    ["eq indexed", { type: "eq", field: "status", value: "todo" }],
    ["eq unindexed", { type: "eq", field: "body", value: "notes for 6" }],
    ["eq number indexed", { type: "eq", field: "priority", value: 1 }],
    ["eq zero (ordered key)", { type: "eq", field: "priority", value: 0 }],
    ["eq float vs int", { type: "eq", field: "estimate", value: 2 }],
    ["eq null", { type: "eq", field: "assignee", value: null }],
    ["eq _id", { type: "eq", field: "_id", value: id(7) }],
    ["eq _id non-string", { type: "eq", field: "_id", value: 7 }],
    ["ne indexed", { type: "ne", field: "status", value: "done" }],
    ["ne null", { type: "ne", field: "assignee", value: null }],
    ["in indexed", { type: "in", field: "status", values: ["todo", "done"] }],
    ["in single", { type: "in", field: "status", values: ["todo", "todo"] }],
    ["in with null", { type: "in", field: "assignee", values: ["user-1", null] }],
    ["in numbers (union)", { type: "in", field: "priority", values: [0, 2] }],
    ["in empty", { type: "in", field: "status", values: [] }],
    ["in _id", { type: "in", field: "_id", values: [id(9), id(1), id(9), id(5), 3] }],
    ["notIn", { type: "notIn", field: "teamId", values: ["eng"] }],
    ["notIn null", { type: "notIn", field: "assignee", values: [null] }],
    ["notIn empty", { type: "notIn", field: "status", values: [] }],
    ["range int indexed", { type: "range", field: "priority", gte: -1, lt: 2 }],
    ["range negative", { type: "range", field: "priority", lte: -1 }],
    ["range float unindexed", { type: "range", field: "estimate", gt: 0.5, lte: 7.25 }],
    ["range float bound on int field", { type: "range", field: "priority", gt: -1.5 }],
    ["range string", { type: "range", field: "createdAt", gte: "2026-03-05", lt: "2026-03-20" }],
    ["range contradictory", { type: "range", field: "priority", gt: 2, lt: 1 }],
    ["range equal exclusive", { type: "range", field: "priority", gt: 1, lte: 1 }],
    ["exists", { type: "exists", field: "assignee" }],
    ["exists missing field", { type: "exists", field: "nope" }],
    ["prefix indexed", { type: "prefix", field: "createdAt", prefix: "2026-02" }],
    ["prefix unindexed", { type: "prefix", field: "body", prefix: "Segment" }],
    ["text fullText token", { type: "text", field: "title", query: "rust segment" }],
    ["text fullText no partial tokens", { type: "text", field: "title", query: "rus" }],
    ["text fullText prefix: the last word typed", { type: "text", field: "title", query: "rus", prefix: true }],
    ["text fullText prefix after a whole word", { type: "text", field: "title", query: "rust seg", prefix: true }],
    ["text fullText prefix ended by a space is a whole word", { type: "text", field: "title", query: "rus ", prefix: true }],
    ["text fullText empty query", { type: "text", field: "title", query: "  " }],
    ["text substring unindexed", { type: "text", field: "body", query: "rust-BACK" }],
    ["text all fields", { type: "text", query: "rust p1" }],
    ["text json field", { type: "text", field: "tags", query: "feat" }],
    [
      "and compound fusion",
      {
        type: "and",
        clauses: [
          { type: "eq", field: "teamId", value: "eng" },
          { type: "eq", field: "status", value: "todo" },
        ],
      },
    ],
    [
      "and staged conjunction",
      {
        type: "and",
        clauses: [
          { type: "eq", field: "teamId", value: "design" },
          { type: "range", field: "priority", gte: 0 },
          { type: "text", field: "title", query: "rust" },
        ],
      },
    ],
    [
      "and with residual",
      {
        type: "and",
        clauses: [
          { type: "eq", field: "status", value: "todo" },
          { type: "range", field: "estimate", gt: 0 },
        ],
      },
    ],
    [
      "and contradictory eq",
      {
        type: "and",
        clauses: [
          { type: "eq", field: "status", value: "todo" },
          { type: "eq", field: "status", value: "done" },
        ],
      },
    ],
    [
      "and pk + index",
      {
        type: "and",
        clauses: [
          { type: "in", field: "_id", values: [id(0), id(3), id(6)] },
          { type: "eq", field: "teamId", value: "eng" },
        ],
      },
    ],
    [
      "or indexed union",
      {
        type: "or",
        clauses: [
          { type: "eq", field: "status", value: "canceled" },
          { type: "eq", field: "assignee", value: "user-2" },
        ],
      },
    ],
    [
      "or with residual branch",
      {
        type: "or",
        clauses: [
          { type: "eq", field: "status", value: "canceled" },
          { type: "range", field: "estimate", lt: -5 },
        ],
      },
    ],
    ["not", { type: "not", clause: { type: "eq", field: "teamId", value: "ops" } }],
    ["double negation", { type: "not", clause: { type: "not", clause: { type: "eq", field: "status", value: "done" } } }],
    [
      "nested",
      {
        type: "and",
        clauses: [
          { type: "or", clauses: [{ type: "prefix", field: "title", prefix: "rust" }, { type: "exists", field: "assignee" }] },
          { type: "not", clause: { type: "in", field: "priority", values: [-2, 2] } },
          { type: "and", clauses: [{ type: "all" }, { type: "notIn", field: "status", values: ["canceled"] }] },
        ],
      },
    ],
  ];

  for (const [name, filter] of FILTERS) {
    test(`filter: ${name}`, () => {
      const spec: QuerySpec = filter ? { model: "Issue", filter } : { model: "Issue" };
      parity(spec);
      parity({ ...spec, includeTotal: true, limit: 3 });
      parity({ ...spec, sort: [{ field: "priority", direction: "desc" }, { field: "estimate" }], limit: 5, offset: 2 });
    });
  }

  test("text: BM25 _score ordering on fullText fields; substring text scores 0", () => {
    // Only `text` on a fullText field scores (index BM25); substring text
    // filters with score 0.
    for (const [filter, scored] of [
      [{ type: "text", field: "title", query: "rust segment" }, true],
      [{ type: "text", query: "rust" }, false],
      [{ type: "or", clauses: [{ type: "text", field: "title", query: "rust" }, { type: "text", field: "body", query: "notes" }] }, true],
    ] satisfies Array<[FilterExpr, boolean]>) {
      const res = parity({ model: "Issue", filter, sort: [{ field: "_score", direction: "desc" }], limit: 6 });
      expect(res.hits.length).toBeGreaterThan(0);
      if (scored) expect(res.hits[0]!.score).toBeGreaterThan(0);
      else for (const h of res.hits) expect(h.score).toBe(0);
      const scores = res.hits.map((h) => h.score!);
      expect([...scores].sort((a, b) => b - a)).toEqual(scores);
    }
  });

  test("selection strategies: OrderFirst, CandidateFirstTopK, FullSort, KeyOrder and nulls", () => {
    const plans = (spec: QuerySpec) => mem.explainPlan(spec).selectedPlan;
    const orderFirst: QuerySpec = { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 4 };
    expect(plans(orderFirst)).toContain("OrderFirst(priority Desc)");
    parity(orderFirst);
    // Ties on the primary key fall back to `_id`; nulls-last on an indexed nullable field.
    const nullable: QuerySpec = { model: "Issue", sort: [{ field: "assignee" }], limit: 40 };
    expect(plans(nullable)).toContain("OrderFirst(assignee Asc)");
    const all = parity(nullable);
    expect(all.hits.at(-1)!.fields.assignee ?? null).toBeNull();
    const nullsFirst: QuerySpec = { model: "Issue", sort: [{ field: "assignee", nulls: "first" }], limit: 5 };
    expect(plans(nullsFirst)).toContain("CandidateFirstTopK(k=6)");
    expect(parity(nullsFirst).hits[0]!.fields.assignee ?? null).toBeNull();
    const topK: QuerySpec = { model: "Issue", sort: [{ field: "estimate", direction: "desc" }], limit: 3 };
    expect(plans(topK)).toContain("CandidateFirstTopK");
    parity(topK);
    const fullSort: QuerySpec = { model: "Issue", sort: [{ field: "estimate" }, { field: "title", direction: "desc" }] };
    expect(plans(fullSort)).toContain("FullSort");
    parity(fullSort);
    expect(plans({ model: "Issue", sort: [{ field: "_id" }] })).toContain("KeyOrder");
    parity({ model: "Issue", sort: [{ field: "_id", direction: "desc" }], limit: 2 });
    parity({ model: "Issue", sort: [{ field: "assignee", direction: "desc", nulls: "first" }, { field: "priority" }] });
    // OrderFirst with filter, offset, and an exhausted walk that falls back to a full sort.
    parity({ model: "Issue", filter: { type: "eq", field: "teamId", value: "ops" }, sort: [{ field: "priority" }], limit: 3, offset: 2 });
    parity({ model: "Issue", sort: [{ field: "assignee" }], limit: 100 });
    parity({ model: "Issue", select: ["_id", "priority", "missing"], sort: [{ field: "priority" }], limit: 4 });
  });

  test("keyset pagination walks every page identically and rejects foreign cursors", () => {
    const shapes: QuerySpec[] = [
      { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 4 },
      { model: "Issue", sort: [{ field: "assignee", nulls: "first" }, { field: "estimate", direction: "desc" }], limit: 5 },
      { model: "Issue", filter: { type: "text", field: "title", query: "rust" }, sort: [{ field: "_score", direction: "desc" }], limit: 2 },
      { model: "Issue", filter: { type: "ne", field: "status", value: "done" }, limit: 7 },
    ];
    for (const shape of shapes) {
      const full = wasm.query({ ...shape, limit: null });
      const seen: string[] = [];
      let cursor: QueryCursor | undefined;
      for (let guard = 0; guard < 50; guard++) {
        const spec: QuerySpec = cursor ? { ...shape, after: cursor } : shape;
        const page = parity(spec);
        seen.push(...ids(page));
        if (!page.hasNext) {
          expect(page.nextCursor).toBeUndefined();
          break;
        }
        cursor = page.nextCursor!;
        expect(cursor.lastId).toBe(page.hits.at(-1)!.id);
      }
      expect(seen).toEqual(ids(full));
    }

    const cursor = mem.query(shapes[0]!).nextCursor!;
    const other: QuerySpec = { model: "Issue", sort: [{ field: "priority" }], limit: 4, after: cursor };
    const msg = "invalid query: query cursor does not match query model/filter/sort binding";
    expect(() => mem.query(other)).toThrow(msg);
    expect(() => wasm.query(other)).toThrow(msg);
    const tampered = { ...shapes[0]!, after: { ...cursor, model: "Other" } };
    expect(() => mem.query(tampered)).toThrow(msg);
    expect(() => wasm.query(tampered)).toThrow(msg);
  });

  test("validation errors carry identical messages", () => {
    const bad: QuerySpec[] = [
      { model: "Nope" },
      { model: "" },
      { model: "Issue", limit: 0 },
      { model: "Issue", filter: { type: "range", field: "priority" } },
      { model: "Issue", filter: { type: "range", field: "priority", gt: 1, gte: 2 } },
      { model: "Issue", filter: { type: "range", field: "priority", lt: null } },
      { model: "Issue", filter: { type: "eq", field: "", value: 1 } },
      { model: "Issue", sort: Array.from({ length: 16 }, () => ({ field: "priority" })) },
      { model: "Issue", aggregate: { measures: [{ name: "n", kind: "countAll" }] } },
    ];
    for (const spec of bad) {
      const a = errorOf(() => mem.query(spec));
      expect(a).not.toBeNull();
      expect(a).toBe(errorOf(() => wasm.query(spec)));
    }
    const badAgg: QuerySpec[] = [
      { model: "Issue", aggregate: { measures: [] } },
      { model: "Issue", aggregate: { measures: [{ name: "s", kind: "sum" }] } },
      { model: "Issue", aggregate: { measures: [{ name: "m", kind: "min", field: "x", elements: true }] } },
      { model: "Issue", sort: [{ field: "x" }], aggregate: { measures: [{ name: "n", kind: "countAll" }] } },
      { model: "Issue" },
    ];
    for (const spec of badAgg) {
      const a = errorOf(() => mem.aggregate(spec));
      expect(a).not.toBeNull();
      expect(a).toBe(errorOf(() => wasm.aggregate(spec)));
    }
  });

  test("aggregates: value, expand, buckets, measures, having, orderBy, limit", () => {
    const specs: AggregateSpec[] = [
      { measures: [{ name: "n", kind: "countAll" }] },
      {
        groups: [{ name: "status", field: "status", form: "value" }],
        measures: [
          { name: "n", kind: "countAll" },
          { name: "assigned", kind: "count", field: "assignee" },
          { name: "sumEst", kind: "sum", field: "estimate" },
          { name: "avgPri", kind: "avg", field: "priority" },
          { name: "minEst", kind: "min", field: "estimate" },
          { name: "maxTitle", kind: "max", field: "title" },
        ],
        orderBy: [{ field: "n", direction: "desc" }],
      },
      {
        groups: [
          { name: "team", field: "teamId", form: "value" },
          { name: "assignee", field: "assignee", form: "value" },
        ],
        measures: [{ name: "n", kind: "countAll" }],
        having: { type: "range", field: "n", gte: 2 },
        orderBy: [{ field: "assignee", nulls: "first" }],
        limit: 4,
      },
      {
        groups: [{ name: "tag", field: "tags", form: "expand" }],
        measures: [
          { name: "n", kind: "countAll" },
          { name: "tagCount", kind: "count", field: "tags", elements: true },
        ],
      },
      { measures: [{ name: "tagCount", kind: "count", field: "tags", elements: true }] },
      ...(["hour", "day", "week", "month"] as const).map(
        (bucket): AggregateSpec => ({
          groups: [{ name: "t", field: "createdAt", form: "bucket", bucket }],
          measures: [
            { name: "n", kind: "countAll" },
            { name: "maxPri", kind: "max", field: "priority" },
          ],
          orderBy: [{ field: "n", direction: "desc" }, { field: "t" }],
          limit: 5,
        }),
      ),
      {
        groups: [{ name: "pri", field: "priority", form: "value" }],
        measures: [{ name: "n", kind: "countAll" }, { name: "sumEst", kind: "sum", field: "estimate" }],
        having: { type: "or", clauses: [{ type: "eq", field: "pri", value: 0 }, { type: "range", field: "sumEst", lt: 0 }] },
        orderBy: [{ field: "sumEst", direction: "desc" }],
      },
      { groups: [{ name: "s", field: "missing", form: "value" }], measures: [{ name: "a", kind: "avg", field: "missing" }] },
    ];
    const filters: Array<FilterExpr | undefined> = [undefined, { type: "ne", field: "status", value: "canceled" }];
    for (const aggregate of specs) {
      for (const filter of filters) {
        const spec: QuerySpec = { model: "Issue", aggregate, ...(filter ? { filter } : {}) };
        const a = mem.aggregate(spec);
        expect(a).toEqual(wasm.aggregate(spec));
        expect(mem.aggregateInOverlay("draft", spec)).toEqual(wasm.aggregateInOverlay("draft", spec));
        expect(a.totalGroups).toBeGreaterThanOrEqual(a.groups.length);
        expect(mem.explainPlan(spec).selectedPlan).toContain("HashAggregate");
        expect(wasm.explain(spec, { analyze: true }).counts.rowsReturned).toBe(a.groups.length);
      }
    }
    const byTag = mem.aggregate({ model: "Issue", aggregate: specs[3]! });
    expect(byTag.groups.map((g) => g.columns.tag)).toEqual(["bug", "feature", "p1"]);
    const month = mem.aggregate({
      model: "Issue",
      aggregate: { groups: [{ name: "m", field: "createdAt", form: "bucket", bucket: "month" }], measures: [{ name: "n", kind: "countAll" }] },
    });
    expect(month.groups.map((g) => g.columns.m)).toEqual(["2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z"]);
  });

  test("overlays: optimistic and named fork edits shadow and delete flushed segment rows", () => {
    // Optimistic view: iss-002 patched, iss-005 deleted, iss-040 inserted.
    const patched = parity({ model: "Issue", filter: { type: "eq", field: "_id", value: id(2) } });
    expect(patched.hits[0]!.fields.priority).toBe(9);
    expect(ids(parity({ model: "Issue", filter: { type: "in", field: "_id", values: [id(5), id(40)] } }))).toEqual([id(40)]);
    expect(ids(parity({ model: "Issue", filter: { type: "text", field: "title", query: "patched overlay" } }))).toEqual([id(2)]);
    // Stale postings of the shadowed row must not match.
    const staleTitle = issueFields(2).title as string;
    expect(ids(mem.query({ model: "Issue", filter: { type: "text", field: "title", query: staleTitle } }))).not.toContain(id(2));
    expect(ids(wasm.query({ model: "Issue", filter: { type: "text", field: "title", query: staleTitle } }))).not.toContain(id(2));

    // Fork overlay sees confirmed state + its own edits only.
    const draftSpec: QuerySpec = { model: "Issue", filter: { type: "in", field: "_id", values: [id(2), id(3), id(4), id(5), id(40), id(50)] } };
    const draft = wasm.queryInOverlay("draft", draftSpec);
    expect(ids(draft)).toEqual([id(2), id(3), id(5), id(50)]);
    expectSameResult(mem.queryInOverlay("draft", draftSpec), draft);
    expect(draft.hits.find((h) => h.id === id(2))!.fields.priority).toBe(issueFields(2).priority as number);
    expect(draft.hits.find((h) => h.id === id(3))!.fields).toMatchObject({ priority: -7, assignee: "drafter" });
    const sortedDraft: QuerySpec = { model: "Issue", sort: [{ field: "priority" }], limit: 2 };
    expectSameResult(mem.queryInOverlay("draft", sortedDraft), wasm.queryInOverlay("draft", sortedDraft));
    expect(wasm.queryInOverlay("draft", sortedDraft).hits[0]!.id).toBe(id(3));
    expect(mem.countQueryInOverlay("draft", { model: "Issue" })).toBe(wasm.countQueryInOverlay("draft", { model: "Issue" }));
    const ex = mem.explainInOverlay("draft", sortedDraft, { analyze: true });
    const wx = wasm.explainInOverlay("draft", sortedDraft, { analyze: true });
    expect(ex.counts.rowsReturned).toBe(wx.counts.rowsReturned);
    expect(() => mem.queryInOverlay("missing", { model: "Issue" })).toThrow();
    expect(() => wasm.queryInOverlay("missing", { model: "Issue" })).toThrow("overlay not found: missing");
  });

  test("explain: dry and analyzed reports with rendered text", () => {
    const cases: Array<[QuerySpec, string[]]> = [
      [{ model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 3 }, ["ModelScan", "OrderFirst"]],
      [{ model: "Issue", filter: { type: "eq", field: "status", value: "todo" } }, ["IndexAccess", "KeyOrder"]],
      [
        {
          model: "Issue",
          filter: {
            type: "and",
            clauses: [
              { type: "eq", field: "assignee", value: "user-1" },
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
        ["IndexEq(by_team_status=", "IndexAccess(by_team_status keys=1)"],
      ],
      [{ model: "Issue", filter: { type: "or", clauses: [{ type: "eq", field: "status", value: "done" }, { type: "eq", field: "teamId", value: "ops" }] } }, ["IndexUnion"]],
      [{ model: "Issue", filter: { type: "range", field: "priority", gt: 3, lt: 1 } }, ["Empty"]],
      [{ model: "Issue", filter: { type: "eq", field: "_id", value: id(1) } }, ["PrimaryKeyLookup"]],
    ];
    for (const [spec, needles] of cases) {
      // The TypeScript planner's operators.
      const plan = mem.explainPlan(spec);
      for (const needle of needles) expect(plan.text).toContain(needle);
      if (needles[0]!.startsWith("IndexEq(by_team_status")) {
        expect(plan.planner.rewrites.map((r) => r.rule)).toContain("compound-index-fusion(by_team_status)");
      }
      // Both engines' shared report: dry, then analyzed with the same rows.
      const dryMem = mem.explain(spec);
      const dryWasm = wasm.explain(spec);
      expect(dryMem.done).toBe(false);
      expect(dryWasm.done).toBe(false);
      expect(dryWasm.text).toStartWith("explain Issue (dry)");
      expect(dryMem.text).toStartWith("explain Issue (dry)");
      const am = mem.explain(spec, { analyze: true });
      const aw = wasm.explain(spec, { analyze: true });
      expect(aw.done).toBe(true);
      expect(aw.text).toContain(`returned=${aw.counts.rowsReturned}`);
      expect(am.counts.rowsReturned).toBe(aw.counts.rowsReturned);
    }
    // A contradiction matches nothing.
    expect(wasm.explain(cases[6]![0], { analyze: true }).counts.rowsMatched).toBe(0);
  });
});

// =============================================================================
// SyncbaseQuery + SyncedStore
// =============================================================================

async function makeStore(kind: "memory" | "wasm"): Promise<SyncedStore> {
  const localEngine =
    kind === "wasm" ? new WasmLocalEngine(wasmMod, SCHEMA) : new MemoryLocalEngine(SCHEMA);
  const store = new SyncedStore({ models: [Issue], localEngine });
  const events: CommittedEvent[] = [];
  for (let i = 0; i < 24; i++) events.push({ seq: i + 1, clientEventId: null, op: put(i) });
  await store.applyServerBatch({ events, rejected: [], headSeq: 24 });
  return store;
}

describe("SyncbaseQuery over SyncedStore", () => {
  for (const kind of ["memory", "wasm"] as const) {
    test(`[${kind}] fluent builder compiles to a QuerySpec and pages through live models`, async () => {
      const store = await makeStore(kind);
      const q = store
        .query(Issue)
        .where("teamId", "eng")
        .whereNe("status", "canceled")
        .whereNotIn("priority", [2])
        .whereExists("assignee")
        .orderBy("priority", "desc")
        .orderBy("estimate")
        .limit(2)
        .withTotal();
      expect(q.toSpec()).toEqual({
        model: "Issue",
        filter: {
          type: "and",
          clauses: [
            { type: "eq", field: "teamId", value: "eng" },
            { type: "ne", field: "status", value: "canceled" },
            { type: "notIn", field: "priority", values: [2] },
            { type: "exists", field: "assignee" },
          ],
        },
        sort: [
          { field: "priority", direction: "desc", nulls: "last" },
          { field: "estimate", direction: "asc", nulls: "last" },
        ],
        limit: 2,
        includeTotal: true,
      });
      const expected = store.engine.query!(q.toSpec());
      const page1 = q.page();
      expect(page1.items.map((i) => i.id)).toEqual(expected.hits.map((h) => h.id));
      expect(page1.items[0]).toBe(store.get(Issue, page1.items[0]!.id)!);
      expect(page1.total).toBe(expected.total!);
      expect(page1.hasNext).toBe(true);
      const page2 = q.after(page1.nextCursor).page();
      expect(page2.items.map((i) => i.id)).not.toContain(page1.items[0]!.id);
      const all = store.query(Issue).where("teamId", "eng").whereNe("status", "canceled").whereNotIn("priority", [2]).whereExists("assignee").orderBy("priority", "desc").orderBy("estimate").all();
      expect([...page1.items, ...page2.items].map((i) => i.id)).toEqual(all.slice(0, 4).map((i) => i.id));
      expect(store.query(Issue).where("teamId", "eng").count()).toBe(8);
      expect(store.query(Issue).wherePrefix("createdAt", "2026-02").count()).toBe(8);
      expect(store.query(Issue).whereRange("estimate", { gt: 0, lte: 10 }).count()).toBe(
        store.all(Issue).filter((i) => i.estimate > 0 && i.estimate <= 10).length,
      );
      expect(store.query(Issue).orderBy("priority").first()?.priority).toBe(-2);
      expect(store.query(Issue).limit(0).all()).toEqual([]);
      expect(store.query(Issue).limit(0).withTotal().page().total).toBe(24);

      // OR / NOT composition.
      const orQ = store
        .query(Issue)
        .whereExpr({ type: "or", clauses: [{ type: "eq", field: "status", value: "done" }, { type: "eq", field: "teamId", value: "ops" }] })
        .whereNot({ type: "eq", field: "priority", value: 0 });
      expect(orQ.all().every((i) => (i.status === "done" || i.teamId === "ops") && i.priority !== 0)).toBe(true);
      expect((await orQ.explain({ analyze: true })).counts.rowsReturned).toBe(orQ.all().length);

      // Search pushes down as BM25-scored text.
      const searched = store.query(Issue).search("rust segment", ["title"]).orderBy("_score", "desc").page();
      expect(searched.items.length).toBeGreaterThan(0);
      expect(searched.scores?.size).toBe(searched.items.length);
      expect(searched.items.every((i) => /rust/.test(i.title) && /segment/.test(i.title))).toBe(true);
      const multi = store.query(Issue).search("rust notes", ["title", "body"]).all();
      expect(multi.every((i) => `${i.title} ${i.body}`.toLowerCase().includes("rust"))).toBe(true);
    });

    test(`[${kind}] JS .filter() runs after engine pushdown; aggregate/after reject it`, async () => {
      const store = await makeStore(kind);
      const q = store
        .query(Issue)
        .whereIn("status", ["todo", "in_progress", "done"])
        .filter((i) => i.title.length % 2 === 0)
        .orderBy("estimate", "desc")
        .offset(1)
        .limit(3)
        .withTotal();
      const spec = q.toSpec();
      expect(spec.limit).toBeUndefined();
      expect(spec.offset).toBeUndefined();
      const manual = store
        .all(Issue)
        .filter((i) => ["todo", "in_progress", "done"].includes(i.status) && i.title.length % 2 === 0)
        .sort((a, b) => b.estimate - a.estimate || (a.id < b.id ? -1 : 1));
      const page = q.page();
      expect(page.items.map((i) => i.id)).toEqual(manual.slice(1, 4).map((i) => i.id));
      expect(page.total).toBe(manual.length);
      expect(page.hasNext).toBe(manual.length > 4);
      expect(page.nextCursor).toBeUndefined();
      expect(q.count()).toBe(manual.length);
      expect(() => q.aggregate({ measures: [{ name: "n", kind: "countAll" }] })).toThrow("JS .filter()");
      const cursor = store.query(Issue).orderBy("priority").limit(2).page().nextCursor!;
      expect(() => store.query(Issue).filter(() => true).orderBy("priority").after(cursor).all()).toThrow("JS .filter()");
    });

    test(`[${kind}] aggregate + explain through builder and store helpers`, async () => {
      const store = await makeStore(kind);
      const res = store
        .query(Issue)
        .whereNe("status", "canceled")
        .aggregate({
          groups: [{ name: "team", field: "teamId", form: "value" }],
          measures: [{ name: "n", kind: "countAll" }, { name: "avg", kind: "avg", field: "priority" }],
          orderBy: [{ field: "team" }],
        });
      expect(res.groups.map((g) => g.columns.team)).toEqual(["design", "eng", "ops"]);
      const sum = res.groups.reduce((s, g) => s + (g.columns.n as number), 0);
      expect(sum).toBe(store.query(Issue).whereNe("status", "canceled").count());
      expect(
        store.aggregate(Issue, { measures: [{ name: "n", kind: "countAll" }] }, { filter: { type: "eq", field: "teamId", value: "ops" } })
          .groups[0]!.columns.n,
      ).toBe(8);
      const ex = await store.query(Issue).where("status", "todo").orderBy("priority").limit(2).explain({ analyze: true });
      expect(ex.done).toBe(true);
      expect(ex.counts.rowsReturned).toBe(2);
      expect((await store.explain(Issue, { filter: { type: "text", field: "title", query: "rust" } })).text).toStartWith("explain Issue (dry)");
    });

    test(`[${kind}] autorun re-runs on optimistic, server, and overlay changes`, async () => {
      const store = await makeStore(kind);
      const runs: string[][] = [];
      const counts: number[] = [];
      const stop = autorun(() => {
        runs.push(store.query(Issue).where("status", "todo").orderBy("priority", "desc").limit(3).all().map((i) => i.id));
        counts.push(store.query(Issue).where("status", "todo").count());
      });
      expect(runs.length).toBe(1);
      const before = counts.at(-1)!;

      // Optimistic insert of a matching row.
      const created = store.create(Issue, { ...issueFields(60), status: "todo", priority: 99 }, { id: id(60) });
      await created.save();
      expect(runs.at(-1)![0]).toBe(id(60));
      expect(counts.at(-1)).toBe(before + 1);

      // Optimistic update moving a row out.
      created.status = "done";
      await created.save();
      expect(runs.at(-1)).not.toContain(id(60));
      expect(counts.at(-1)).toBe(before);

      // Server batch confirming a non-matching row's change into the slice.
      await store.applyServerBatch({
        events: [{ seq: 25, clientEventId: null, op: { op: "patch", model: "Issue", id: id(2), fields: { status: "todo", priority: 50 } } }],
        rejected: [],
        headSeq: 25,
      });
      expect(runs.at(-1)![0]).toBe(id(2));
      expect(counts.at(-1)).toBe(before + 1);

      // Optimistic delete.
      await store.get(Issue, id(2))!.delete();
      expect(runs.at(-1)).not.toContain(id(2));
      stop();

      // Overlay-scoped queries react to overlay writes and show overlay field values.
      store.createOverlay("draft");
      const overlayRuns: Array<Array<[string, number]>> = [];
      const stopOverlay = autorun(() => {
        overlayRuns.push(
          store
            .query(Issue)
            .inOverlay("draft")
            .where("teamId", "ops")
            .orderBy("priority", "desc")
            .limit(2)
            .all()
            .map((i) => [i.id, i.priority]),
        );
      });
      const n = overlayRuns.length;
      await store.applyLocalToOverlay("draft", { op: "patch", model: "Issue", id: id(8), fields: { priority: 77 } });
      expect(overlayRuns.length).toBeGreaterThan(n);
      expect(overlayRuns.at(-1)![0]).toEqual([id(8), 77]);
      // The optimistic view is untouched by the draft.
      expect(store.get(Issue, id(8))!.priority).toBe(issueFields(8).priority as number);
      expect(store.query(Issue).inOverlay("draft").where("teamId", "ops").count()).toBe(8);
      // Stop observing before the overlay goes away: queries on a missing overlay throw.
      stopOverlay();
      await store.promoteOverlay("draft");
      expect(store.get(Issue, id(8))!.priority).toBe(77);
      expect(() => store.query(Issue).inOverlay("draft").all()).toThrow();
    });
  }

  test("partial-load slice: .where() suspends until hydrated, then reads through the engine", async () => {
    @model({ name: "Note", loadStrategy: "partial" })
    class Note extends Model {
      @field({ indexed: true }) accessor teamId = "";
      @field({ type: "number", indexed: true }) accessor rank = 0;
    }
    let resolveFetch!: () => void;
    const fetched = new Promise<void>((r) => {
      resolveFetch = r;
    });
    const subscriptions: number[][] = [];
    const transport = {
      async connect() {},
      disconnect() {},
      async fetchBootstrap() {
        return { rows: [], headSeq: 0 };
      },
      async fetchPartial(_m: string, _i: string, _k: string) {
        await fetched;
        return {
          rows: [1, 2, 3].map((n) => ({
            key: { model: "Note", id: `n${n}` },
            row: {
              fields: {
                teamId: { seq: n, kind: "scalar" as const, value: "eng" },
                rank: { seq: n, kind: "scalar" as const, value: n },
              },
              deletedAt: null,
              syncGroups: [],
              updatedSeq: n,
            },
          })),
          headSeq: 3,
        };
      },
      async fetchDelta() {
        return { events: [], rejected: [], headSeq: 0 };
      },
      async sendMutations() {},
      async updateSubscriptions(hashes: number[]) {
        subscriptions.push(hashes);
      },
      sendAwareness() {},
      onServerBatch() {
        return () => {};
      },
      onAwareness() {
        return () => {};
      },
    };
    const store = new SyncedStore({ models: [Note], transport: transport as never });
    const q = () => store.query(Note).where("teamId", "eng").orderBy("rank", "desc");
    let thrown: unknown;
    try {
      q().all({ suspend: true });
    } catch (err) {
      thrown = err;
    }
    expect(thrown).toBeInstanceOf(Promise);
    expect(q().all()).toEqual([]);
    const seen: string[][] = [];
    const stop = autorun(() => {
      seen.push(q().all().map((n) => n.id));
    });
    expect(subscriptions.length).toBeGreaterThan(0);
    resolveFetch();
    await thrown;
    await new Promise((r) => setTimeout(r, 0));
    expect(q().all({ suspend: true }).map((n) => n.id)).toEqual(["n3", "n2", "n1"]);
    expect(seen.at(-1)).toEqual(["n3", "n2", "n1"]);
    stop();
  });

  test("adapters without query pushdown fall back to the TS executor", async () => {
    const inner = new MemoryLocalEngine(SCHEMA);
    const bare: LocalEngineAdapter = new Proxy(inner, {
      get(target, prop, receiver) {
        if (typeof prop === "string" && /^(query|countQuery|aggregate|explain)/.test(prop)) return undefined;
        const v = Reflect.get(target, prop, receiver);
        return typeof v === "function" ? v.bind(target) : v;
      },
    });
    const store = new SyncedStore({ models: [Issue], localEngine: bare });
    const events: CommittedEvent[] = [];
    for (let i = 0; i < 12; i++) events.push({ seq: i + 1, clientEventId: null, op: put(i) });
    await store.applyServerBatch({ events, rejected: [], headSeq: 12 });
    expect(bare.query).toBeUndefined();
    const res = store.query(Issue).where("teamId", "eng").orderBy("priority").withTotal().page();
    expect(res.items.map((i) => i.id)).toEqual(inner.query({ model: "Issue", filter: { type: "eq", field: "teamId", value: "eng" }, sort: [{ field: "priority" }] }).hits.map((h) => h.id));
    expect(res.total).toBe(4);
    expect(store.aggregate(Issue, { measures: [{ name: "n", kind: "countAll" }] }).groups[0]!.columns.n).toBe(12);
  });
});

describe("worker-backed engines (OpfsWorkerClient / SharedSyncbaseClient)", () => {
  test("mirror queries match the worker's Rust engine, and tab-local overlays promote to the worker", async () => {
    const host = new OpfsWorkerHost(wasmMod, { getOpfsRoot: async () => null });
    const client = new OpfsWorkerClient({
      schema: SCHEMA,
      dbName: "query-test",
      sendRpc: (req) => host.handle(req),
    });
    await client.init();
    const events: CommittedEvent[] = [];
    for (let i = 0; i < 20; i++) events.push({ seq: i + 1, clientEventId: null, op: put(i) });
    await client.applyServerBatch({ events, rejected: [], headSeq: 20 });
    await client.applyLocal("w1", { op: "patch", model: "Issue", id: id(1), fields: { priority: 42 } });
    await new Promise((r) => setTimeout(r, 0));

    const specs: QuerySpec[] = [
      { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 3, includeTotal: true },
      { model: "Issue", filter: { type: "text", field: "title", query: "rust" }, sort: [{ field: "_score", direction: "desc" }] },
      { model: "Issue", filter: { type: "and", clauses: [{ type: "eq", field: "teamId", value: "eng" }, { type: "eq", field: "status", value: "todo" }] } },
    ];
    for (const spec of specs) {
      expectSameResult(client.query(spec), await client.queryInWorker(spec));
      expect(client.countQuery(spec)).toBe(await client.countQueryInWorker(spec));
      expect(client.explain(spec).model).toBe((await client.explainInWorker(spec)).model);
    }
    const agg: QuerySpec = {
      model: "Issue",
      aggregate: { groups: [{ name: "s", field: "status", form: "value" }], measures: [{ name: "n", kind: "countAll" }] },
    };
    expect(client.aggregate(agg)).toEqual(await client.aggregateInWorker(agg));
    const analyzed = await client.explainInWorker(specs[0]!, { analyze: true });
    expect(analyzed.counts.rowsReturned).toBe(3);

    // Named overlays live in the tab mirror; promotion ships the edits to the worker.
    const store = new SyncedStore({ models: [Issue], localEngine: client });
    store.createOverlay("draft");
    await store.applyLocalToOverlay("draft", { op: "patch", model: "Issue", id: id(3), fields: { priority: 1000 } });
    expect(store.query(Issue).inOverlay("draft").orderBy("priority", "desc").first()?.id).toBe(id(3));
    expect(store.query(Issue).orderBy("priority", "desc").first()?.id).toBe(id(1));
    await store.promoteOverlay("draft");
    await new Promise((r) => setTimeout(r, 0));
    const top: QuerySpec = { model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 1 };
    expect(client.query(top).hits[0]!.id).toBe(id(3));
    expect((await client.queryInWorker(top)).hits[0]!.id).toBe(id(3));
  });
});

// =============================================================================
// OrderFirst vs CandidateFirstTopK cost model (Rust `order_first_is_cheaper`)
// =============================================================================

describe("OrderFirst cost model parity", () => {
  test("cost rule boundaries", () => {
    // k = 5, m = 60: CandidateFirstTopK when c <= 10 or c * c < 300.
    expect(orderFirstIsCheaper(false, { estimatedCandidates: 10, modelRows: 60 }, 5)).toBe(false);
    expect(orderFirstIsCheaper(false, { estimatedCandidates: 17, modelRows: 60 }, 5)).toBe(false);
    expect(orderFirstIsCheaper(false, { estimatedCandidates: 18, modelRows: 60 }, 5)).toBe(true);
    // c * c == k * m is not strictly cheaper: OrderFirst wins.
    expect(orderFirstIsCheaper(false, { estimatedCandidates: 20, modelRows: 80 }, 5)).toBe(true);
    expect(orderFirstIsCheaper(false, { estimatedCandidates: 19, modelRows: 80 }, 5)).toBe(false);
    expect(orderFirstIsCheaper(false, { estimatedCandidates: 0, modelRows: 60 }, 5)).toBe(false);
    // Exact beyond 2^53 (Rust evaluates in u128).
    const big = 2 ** 40;
    expect(orderFirstIsCheaper(false, { estimatedCandidates: big, modelRows: big * 2 ** 10 }, 2 ** 30)).toBe(true);
    expect(orderFirstIsCheaper(false, { estimatedCandidates: big - 1, modelRows: big * 2 ** 10 }, 2 ** 30)).toBe(false);
    // Unavailable facts and unfiltered scans keep the rule-based choice.
    expect(orderFirstIsCheaper(true, { estimatedCandidates: 1, modelRows: 60 }, 5)).toBeNull();
    expect(orderFirstIsCheaper(false, { modelRows: 60 }, 5)).toBeNull();
    expect(orderFirstIsCheaper(false, { estimatedCandidates: 3 }, 5)).toBeNull();
    expect(orderFirstIsCheaper(false, { estimatedCandidates: 3, modelRows: 0 }, 5)).toBeNull();

    // `orderFirstStopAt` is the exact threshold where `orderFirstIsCheaper` flips to true.
    for (const [k, m] of [
      [1, 1],
      [5, 60],
      [5, 80],
      [5, 1000],
      [31, 60],
      [2 ** 30, 2 ** 50],
    ] as const) {
      const s = orderFirstStopAt(k, m);
      expect(orderFirstIsCheaper(false, { estimatedCandidates: s, modelRows: m }, k)).toBe(true);
      expect(orderFirstIsCheaper(false, { estimatedCandidates: s - 1, modelRows: m }, k)).toBe(false);
    }
  });

  const TASK_SCHEMA: SchemaDescriptor = {
    models: {
      Task: {
        name: "Task",
        loadStrategy: "instant",
        fields: [
          { name: "status", fieldType: "string", indexed: true, lazy: false },
          { name: "rank", fieldType: "number", indexed: true, lazy: false },
          { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
        ],
        indexes: [],
        allowedSyncGroupPrefixes: [],
      },
    },
  };
  // 60 rows: 3 `rare` (i % 20 == 0), 15 `mid` (i % 4 == 1), 42 `common`.
  const taskStatus = (i: number) => (i % 20 === 0 ? "rare" : i % 4 === 1 ? "mid" : "common");
  const taskPut = (i: number, status = taskStatus(i)): MutationOp => ({
    op: "put",
    model: "Task",
    id: `t-${String(i).padStart(3, "0")}`,
    fields: { status, rank: i, title: i % 15 === 0 ? "alpha beta" : "alpha gamma" },
    syncGroups: [],
  });
  const tid = (i: number) => `t-${String(i).padStart(3, "0")}`;

  let tm: MemoryLocalEngine;
  let tw: WasmLocalEngine;

  beforeAll(async () => {
    tm = new MemoryLocalEngine(TASK_SCHEMA);
    tw = new WasmLocalEngine(wasmMod, TASK_SCHEMA);
    const batch = (from: number, to: number) => ({
      events: Array.from({ length: to - from }, (_, j) => ({
        seq: from + j + 1,
        clientEventId: null,
        op: taskPut(from + j),
      })),
      rejected: [],
      headSeq: to,
    });
    for (const e of [tm, tw]) await e.applyServerBatch(batch(0, 40));
    expect(tw.flushL0()).not.toBeNull(); // rows 0..39 in an SBSEG001 segment
    for (const e of [tm, tw]) await e.applyServerBatch(batch(40, 60)); // memtable
    for (const e of [tm, tw]) e.createOverlay!("fork");
  });

  const byStatus = (status: string, limit = 4): QuerySpec => ({
    model: "Task",
    filter: { type: "eq", field: "status", value: status },
    sort: [{ field: "rank", direction: "desc" }],
    limit,
  });

  /**
   * The TypeScript planner's selection (operator and costed alternatives),
   * with results checked equal across engines. The Rust executor's ported
   * cost rule picks the same side: an ordered walk exactly when the
   * TypeScript planner picks OrderFirst.
   */
  function selection(spec: QuerySpec, overlay?: string) {
    const em = tm.explainPlan(spec, overlay ? { overlay } : undefined);
    const rm = overlay ? tm.queryInOverlay(overlay, spec) : tm.query(spec);
    const rw = overlay ? tw.queryInOverlay(overlay, spec) : tw.query(spec);
    expectSameResult(rm, rw);
    const ew = overlay ? tw.explainInOverlay(overlay, spec, { analyze: true }) : tw.explain(spec, { analyze: true });
    const sel = em.operators[2]!;
    expect(ew.selection.startsWith("OrderedWalk")).toBe(sel.operator === "OrderFirst");
    return {
      operator: sel.operator,
      alternatives: Object.fromEntries((sel.alternatives ?? []).map((a) => [a.operator, [a.eligible, a.reason]])),
    };
  }

  test("selective candidates switch to CandidateFirstTopK, broad ones keep OrderFirst", () => {
    // c = 3 <= 2k (k = 5).
    expect(selection(byStatus("rare"))).toEqual({
      operator: "CandidateFirstTopK",
      alternatives: { OrderFirst: [true, "selective-candidates-cheaper"], FullSort: [true, "top-k-heap-cheaper"] },
    });
    // c = 15 > 2k but 15 * 15 < 5 * 60.
    expect(selection(byStatus("mid")).operator).toBe("CandidateFirstTopK");
    // c = 42: OrderFirst, costed.
    expect(selection(byStatus("common"))).toEqual({
      operator: "OrderFirst",
      alternatives: {
        CandidateFirstTopK: [true, "order-first-cheaper"],
        FullSort: [true, "order-first-early-termination"],
      },
    });
    // A larger page raises k (31): `common` (c = 42) falls under c <= 2k.
    expect(selection(byStatus("common", 30)).operator).toBe("CandidateFirstTopK");
    // Staged conjunction takes the smallest available stage estimate (range stages have none).
    const staged: QuerySpec = {
      model: "Task",
      filter: {
        type: "and",
        clauses: [
          { type: "eq", field: "status", value: "mid" },
          { type: "range", field: "rank", gte: 0 },
        ],
      },
      sort: [{ field: "rank" }],
      limit: 4,
    };
    expect(tm.explainPlan(staged).operators[0]!.operator).toBe("StagedConjunction");
    expect(selection(staged).operator).toBe("CandidateFirstTopK");
  });

  test("IndexUnion and __ord: range / point probes are costed identically on both engines", () => {
    const topK = {
      operator: "CandidateFirstTopK",
      alternatives: { OrderFirst: [true, "selective-candidates-cheaper"], FullSort: [true, "top-k-heap-cheaper"] },
    };
    const costedOrderFirst = {
      operator: "OrderFirst",
      alternatives: {
        CandidateFirstTopK: [true, "order-first-cheaper"],
        FullSort: [true, "order-first-early-termination"],
      },
    };
    // Selective `__ord:` range: 10 rows <= 2k (k = 5) -> CandidateFirstTopK.
    expect(
      selection({ model: "Task", filter: { type: "range", field: "rank", gte: 50 }, sort: [{ field: "rank" }], limit: 4 }),
    ).toEqual(topK);
    // Broad `__ord:` range: 40 rows, 40*40 >= 5*60 -> OrderFirst (costed).
    expect(
      selection({ model: "Task", filter: { type: "range", field: "rank", gte: 20 }, sort: [{ field: "rank" }], limit: 4 }),
    ).toEqual(costedOrderFirst);
    // Numeric equality lowers to an `__ord:` point range (c = 1 <= 2k) -> CandidateFirstTopK.
    expect(
      selection({ model: "Task", filter: { type: "eq", field: "rank", value: 0 }, sort: [{ field: "rank" }], limit: 4 }),
    ).toEqual(topK);
    // Broad IndexUnion: rare (3) + mid (15) = 18; 18*18 = 324 >= 5*60 -> OrderFirst (costed).
    const union: QuerySpec = {
      model: "Task",
      filter: {
        type: "or",
        clauses: [
          { type: "eq", field: "status", value: "rare" },
          { type: "eq", field: "status", value: "mid" },
        ],
      },
      sort: [{ field: "rank" }],
      limit: 4,
    };
    expect(tm.explainPlan(union).operators[0]!.operator).toBe("IndexUnion");
    expect(selection(union)).toEqual(costedOrderFirst);
    // Raising k to 7 flips the same union (18*18 = 324 < 7*60 = 420) to CandidateFirstTopK.
    expect(selection({ ...union, limit: 6 })).toEqual(topK);
    // Selective IndexUnion combining equality and an `__ord:` point probe (c = 3 + 1 = 4 <= 2k).
    const mixedUnion: QuerySpec = {
      model: "Task",
      filter: {
        type: "or",
        clauses: [
          { type: "eq", field: "status", value: "rare" },
          { type: "eq", field: "rank", value: 0 },
        ],
      },
      sort: [{ field: "rank" }],
      limit: 4,
    };
    expect(tm.explainPlan(mixedUnion).operators[0]!.operator).toBe("IndexUnion");
    expect(selection(mixedUnion)).toEqual(topK);
    // StagedConjunction where a broad equality (common=42) meets a selective range (rank>=55, c=5).
    const stagedSelectiveRange: QuerySpec = {
      model: "Task",
      filter: {
        type: "and",
        clauses: [
          { type: "eq", field: "status", value: "common" },
          { type: "range", field: "rank", gte: 55 },
        ],
      },
      sort: [{ field: "rank" }],
      limit: 4,
    };
    expect(tm.explainPlan(stagedSelectiveRange).operators[0]!.operator).toBe("StagedConjunction");
    expect(selection(stagedSelectiveRange)).toEqual(topK);
  });

  test("unavailable facts keep OrderFirst with the rule-based reason", () => {
    const early = {
      operator: "OrderFirst",
      alternatives: {
        CandidateFirstTopK: [true, "order-first-early-termination"],
        FullSort: [true, "order-first-early-termination"],
      },
    };
    // Unfiltered scan: the rule does not apply.
    expect(selection({ model: "Task", sort: [{ field: "rank" }], limit: 4 })).toEqual(early);
    // A filtered scan (residual only) has no index-driven estimate either.
    expect(selection({ model: "Task", filter: { type: "prefix", field: "title", prefix: "alpha b" }, sort: [{ field: "rank" }], limit: 4 })).toEqual(early);
    // A read view without plan statistics never gathers facts.
    const bare = {
      schema: TASK_SCHEMA,
      scanModel: (m: string) => tm.scanModel(m),
    };
    const sel = explainPlan(bare, byStatus("rare")).operators[2]!;
    expect(sel.operator).toBe("OrderFirst");
    expect(sel.alternatives![0]).toEqual({ operator: "CandidateFirstTopK", eligible: true, reason: "order-first-early-termination" });
    expect(executeQuery(bare, byStatus("rare")).hits.map((h) => h.id)).toEqual(tm.query(byStatus("rare")).hits.map((h) => h.id));
    // A view modeling pre-v5 segments (`hasOrderedPostings: false`) cannot estimate `__ord:` ranges
    // or an IndexUnion with an `__ord:` branch, while exact equality probes still get costed.
    const preV5 = {
      schema: TASK_SCHEMA,
      scanModel: (m: string) => tm.scanModel(m),
      planStats: {
        modelRows: () => 60,
        postingIds: (m: string, idx: string, key: string) =>
          tm.scanIndex(m, idx, key).map((r) => r.key.id),
        postingRangeIds: () => {
          throw new Error("must not scan __ord: range when hasOrderedPostings is false");
        },
        hasOrderedPostings: false,
      },
    };
    const rangePreV5 = explainPlan(preV5, {
      model: "Task",
      filter: { type: "range", field: "rank", gte: 55 },
      sort: [{ field: "rank" }],
      limit: 4,
    }).operators[2]!;
    expect(rangePreV5.operator).toBe("OrderFirst");
    expect(rangePreV5.alternatives![0]).toEqual({
      operator: "CandidateFirstTopK",
      eligible: true,
      reason: "order-first-early-termination",
    });
    const unionPreV5 = explainPlan(preV5, {
      model: "Task",
      filter: {
        type: "or",
        clauses: [
          { type: "eq", field: "status", value: "rare" },
          { type: "range", field: "rank", gte: 55 },
        ],
      },
      sort: [{ field: "rank" }],
      limit: 4,
    }).operators[2]!;
    expect(unionPreV5.operator).toBe("OrderFirst");
    expect(unionPreV5.alternatives![0]).toEqual({
      operator: "CandidateFirstTopK",
      eligible: true,
      reason: "order-first-early-termination",
    });
    expect(explainPlan(preV5, byStatus("rare")).operators[2]!.operator).toBe("CandidateFirstTopK");
  });

  test("facts are layer-aware: optimistic and fork edits, stale postings, and tombstones", async () => {
    // Optimistically move 10 `common` rows to `mid` and back one `mid` row to `common`:
    // mid postings = 15 confirmed (one now stale) + 10 overlay = 25; model rows = 60 + 11.
    let n = 0;
    for (let i = 0; i < 60 && n < 10; i++) {
      if (taskStatus(i) !== "common") continue;
      n++;
      for (const e of [tm, tw]) await e.applyLocal(`m${i}`, { op: "patch", model: "Task", id: tid(i), fields: { status: "mid" } });
    }
    for (const e of [tm, tw]) await e.applyLocal("back", { op: "patch", model: "Task", id: tid(1), fields: { status: "common" } });
    // 25 * 25 >= 5 * 71: OrderFirst in the optimistic view...
    expect(selection(byStatus("mid")).operator).toBe("OrderFirst");
    expect(tm.countQuery(byStatus("mid"))).toBe(24);
    // ...while the fork (confirmed + its own empty layer) still sees c = 15.
    expect(selection(byStatus("mid"), "fork").operator).toBe("CandidateFirstTopK");

    // Fork tombstones count toward model rows and leave stale postings:
    // rare c = 3 + 8 fork puts = 11 > 2k; m = 60 + 8 puts + 30 tombstones = 98; 121 < 490.
    for (let i = 60; i < 68; i++) {
      for (const e of [tm, tw]) await e.applyLocalToOverlay!("fork", `f${i}`, taskPut(i, "rare"));
    }
    for (let i = 2; i < 60 && i < 2 + 30; i++) {
      for (const e of [tm, tw]) await e.applyLocalToOverlay!("fork", `d${i}`, { op: "delete", model: "Task", id: tid(i) });
    }
    expect(selection(byStatus("rare"), "fork").operator).toBe("CandidateFirstTopK");
    // A small page over a broad fork status: common c = 42 (stale postings of deleted rows included).
    expect(selection(byStatus("common", 1), "fork").operator).toBe("OrderFirst");
  });
});
