/**
 * The store's query API on an engine host (RFC 0004 section 8.2): the wire contract of query
 * specs, values and cursors, the `SyncbaseQuery` builder, JS `.filter()` predicates, aggregates,
 * explain, reactivity, partial-load slices and the engine's error messages. The executor itself
 * is the Rust engine's (`crates/syncbase-core/src/query`), tested there.
 */
import { beforeAll, describe, expect, test } from "bun:test";
import { autorun } from "@syncbase/reactive";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type MutationOp,
  type QuerySpec,
  type RustWasmModule,
  type ScalarValue,
  type SyncTransport,
  Model,
  SyncedStore,
  createInProcessHost,
  field,
  formatF64Ryu,
  fromWireQueryResult,
  jsValueToWireValue,
  model,
  opToRustJson,
  queryBindingHash,
  queryResultFromFrame,
  toWireQuerySpec,
  wireValueToJsValue,
} from "../src/index.ts";
import { rid } from "./rid.ts";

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
    priority: ((i * 7) % 5) - 2, // -2..2
    estimate: i % 5 === 0 ? 0.5 + i / 4 : i - 10, // floats, negatives, integers
    tags: i % 3 === 0 ? ["bug", "p1"] : i % 3 === 1 ? ["feature"] : [],
    createdAt: new Date(Date.UTC(2026, i % 3 === 0 ? 1 : 2, 1 + (i % 27), (i * 5) % 24, i % 60)).toISOString(),
  };
  if (i % 4 !== 1) fields.assignee = i % 4 === 3 ? null : `user-${i % 3}`;
  return fields;
}

const id = (i: number) => rid(`iss-${String(i).padStart(3, "0")}`);

function put(i: number, fields = issueFields(i)): MutationOp {
  return { op: "put", model: "Issue", id: id(i), fields, syncGroups: [`team:${fields.teamId}`] };
}

let wasmMod: RustWasmModule;

beforeAll(async () => {
  wasmMod = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
});

/** A store on its own in-process host, with rows 0..23 confirmed (as a server batch). */
async function makeStore() {
  const host = createInProcessHost({ models: [Issue], wasm: wasmMod, opfsOptions: { getOpfsRoot: async () => null } });
  const store = new SyncedStore({ userId: "u", models: [Issue], host });
  await store.restoreLocal();
  let seq = 0;
  const server = async (ops: MutationOp[]) => {
    const events = ops.map((op) => ({ seq: ++seq, clientEventId: null, op: opToRustJson(op) }));
    await host.host.opfsHost!.applyServerBatch(JSON.stringify({ events, rejected: [], headSeq: seq }));
    await settle();
  };
  const settle = async () => {
    for (let i = 0; i < 3; i++) {
      await host.host.settled();
      await store.settled();
    }
  };
  await server(Array.from({ length: 24 }, (_, i) => put(i)));
  const engine = host.host.opfsHost!.engine!;
  /** The host engine's own answer, for comparisons. */
  const engineQuery = (spec: QuerySpec) => queryResultFromFrame(engine.query!(JSON.stringify(toWireQuerySpec(spec)), null));
  /** Read `read` once its live queries were answered (subscribe, wait, read again). */
  const read = async <T>(fn: () => T): Promise<T> => {
    fn();
    await settle();
    return fn();
  };
  return { host, store, server, settle, engineQuery, read };
}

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

  test("the TS binding hash is the engine's, and a store's cursors continue on the engine", async () => {
    const { store, engineQuery, read } = await makeStore();
    for (const estimate of [1.5, 1e-7, 12345.678, -3.25e21]) {
      const spec: QuerySpec = {
        model: "Issue",
        filter: {
          type: "and",
          clauses: [
            { type: "range", field: "estimate", gt: estimate },
            { type: "text", query: 'rüst "quote"\n' },
            { type: "in", field: "tags", values: [["bug"], null, true, new Uint8Array([255])] },
          ],
        },
        sort: [{ field: "estimate", direction: "desc", nulls: "first" }],
        limit: 1,
      };
      const res = engineQuery(spec);
      if (res.nextCursor) expect(res.nextCursor.bindingHash).toBe(queryBindingHash(toWireQuerySpec(spec)));
    }
    const q = () => store.query(Issue).whereNe("status", "canceled").orderBy("estimate", "desc").limit(4);
    const spec = q().toSpec();
    const page = await read(() => q().page());
    const fromEngine = engineQuery(spec).nextCursor!;
    expect(page.nextCursor).toEqual(fromEngine);
    expect(page.nextCursor!.bindingHash).toBe(queryBindingHash(toWireQuerySpec(spec)));
    // A cursor minted by the store continues on the engine, and the engine's on the store.
    const next = await read(() => q().after(fromEngine).page());
    expect(next.items.map((i) => i.id)).toEqual(engineQuery({ ...spec, after: page.nextCursor! }).hits.map((h) => h.id));
  });
});

describe("SyncbaseQuery over a host-backed SyncedStore", () => {
  test("fluent builder compiles to a QuerySpec and pages through live models", async () => {
    const { store, engineQuery, read } = await makeStore();
    const q = () =>
      store
        .query(Issue)
        .where("teamId", "eng")
        .whereNe("status", "canceled")
        .whereNotIn("priority", [2])
        .whereExists("assignee")
        .orderBy("priority", "desc")
        .orderBy("estimate")
        .limit(2)
        .withTotal();
    expect(q().toSpec()).toEqual({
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
    const expected = engineQuery(q().toSpec());
    const page1 = await read(() => q().page());
    expect(page1.items.map((i) => i.id)).toEqual(expected.hits.map((h) => h.id));
    expect(page1.items[0]).toBe(store.get(Issue, page1.items[0]!.id)!);
    expect(page1.total).toBe(expected.total!);
    expect(page1.hasNext).toBe(true);
    const page2 = await read(() => q().after(page1.nextCursor).page());
    expect(page2.items.map((i) => i.id)).not.toContain(page1.items[0]!.id);
    const all = await read(() =>
      store.query(Issue).where("teamId", "eng").whereNe("status", "canceled").whereNotIn("priority", [2]).whereExists("assignee").orderBy("priority", "desc").orderBy("estimate").all(),
    );
    expect([...page1.items, ...page2.items].map((i) => i.id)).toEqual(all.slice(0, 4).map((i) => i.id));
    expect(await read(() => store.query(Issue).where("teamId", "eng").count())).toBe(8);
    expect(await read(() => store.query(Issue).wherePrefix("createdAt", "2026-02").count())).toBe(8);
    const every = await read(() => store.all(Issue));
    expect(every.length).toBe(24);
    expect(await read(() => store.query(Issue).whereRange("estimate", { gt: 0, lte: 10 }).count())).toBe(
      every.filter((i) => i.estimate > 0 && i.estimate <= 10).length,
    );
    expect((await read(() => store.query(Issue).orderBy("priority").first()))?.priority).toBe(-2);
    expect(store.query(Issue).limit(0).all()).toEqual([]);
    expect(await read(() => store.query(Issue).limit(0).withTotal().page().total)).toBe(24);

    // OR / NOT composition.
    const orQ = () =>
      store
        .query(Issue)
        .whereExpr({ type: "or", clauses: [{ type: "eq", field: "status", value: "done" }, { type: "eq", field: "teamId", value: "ops" }] })
        .whereNot({ type: "eq", field: "priority", value: 0 });
    const or = await read(() => orQ().all());
    expect(or.length).toBeGreaterThan(0);
    expect(or.every((i) => (i.status === "done" || i.teamId === "ops") && i.priority !== 0)).toBe(true);
    expect((await orQ().explain({ analyze: true })).counts.rowsReturned).toBe(or.length);

    // Search pushes down as BM25-scored text.
    const searched = await read(() => store.query(Issue).search("rust segment", ["title"]).orderBy("_score", "desc").page());
    expect(searched.items.length).toBeGreaterThan(0);
    expect(searched.scores?.size).toBe(searched.items.length);
    expect(searched.items.every((i) => /rust/.test(i.title) && /segment/.test(i.title))).toBe(true);
    const multi = await read(() => store.query(Issue).search("rust notes", ["title", "body"]).all());
    expect(multi.length).toBeGreaterThan(0);
    expect(multi.every((i) => `${i.title} ${i.body}`.toLowerCase().includes("rust"))).toBe(true);
  });

  test("JS .filter() runs after the engine's part; aggregate/after reject it", async () => {
    const { store, read } = await makeStore();
    const q = () =>
      store
        .query(Issue)
        .whereIn("status", ["todo", "in_progress", "done"])
        .filter((i) => i.title.length % 2 === 0)
        .orderBy("estimate", "desc")
        .offset(1)
        .limit(3)
        .withTotal();
    const spec = q().toSpec();
    expect(spec.limit).toBeUndefined();
    expect(spec.offset).toBeUndefined();
    const manual = (await read(() => store.all(Issue)))
      .filter((i) => ["todo", "in_progress", "done"].includes(i.status) && i.title.length % 2 === 0)
      .sort((a, b) => b.estimate - a.estimate || (a.id < b.id ? -1 : 1));
    const page = await read(() => q().page());
    expect(page.items.map((i) => i.id)).toEqual(manual.slice(1, 4).map((i) => i.id));
    expect(page.total).toBe(manual.length);
    expect(page.hasNext).toBe(manual.length > 4);
    expect(page.nextCursor).toBeUndefined();
    expect(q().count()).toBe(manual.length);
    expect(() => q().aggregate({ measures: [{ name: "n", kind: "countAll" }] })).toThrow("JS .filter()");
    const cursor = (await read(() => store.query(Issue).orderBy("priority").limit(2).page())).nextCursor!;
    expect(() => store.query(Issue).filter(() => true).orderBy("priority").after(cursor).all()).toThrow("JS .filter()");
  });

  test("aggregate + explain through builder and store helpers", async () => {
    const { store, read } = await makeStore();
    const res = await read(() =>
      store
        .query(Issue)
        .whereNe("status", "canceled")
        .aggregate({
          groups: [{ name: "team", field: "teamId", form: "value" }],
          measures: [
            { name: "n", kind: "countAll" },
            { name: "avg", kind: "avg", field: "priority" },
          ],
          orderBy: [{ field: "team" }],
        }),
    );
    expect(res.groups.map((g) => g.columns.team)).toEqual(["design", "eng", "ops"]);
    const sum = res.groups.reduce((s, g) => s + (g.columns.n as number), 0);
    expect(sum).toBe(await read(() => store.query(Issue).whereNe("status", "canceled").count()));
    expect(
      (await read(() => store.aggregate(Issue, { measures: [{ name: "n", kind: "countAll" }] }, { filter: { type: "eq", field: "teamId", value: "ops" } })))
        .groups[0]!.columns.n,
    ).toBe(8);
    const ex = await store.query(Issue).where("status", "todo").orderBy("priority").limit(2).explain({ analyze: true });
    expect(ex.done).toBe(true);
    expect(ex.counts.rowsReturned).toBe(2);
    expect((await store.explain(Issue, { filter: { type: "text", field: "title", query: "rust" } })).text).toStartWith("explain Issue (dry)");
  });

  test("autorun re-runs on optimistic, server, and overlay changes", async () => {
    const { store, server, settle } = await makeStore();
    const runs: string[][] = [];
    const counts: number[] = [];
    const stop = autorun(() => {
      runs.push(store.query(Issue).where("status", "todo").orderBy("priority", "desc").limit(3).all().map((i) => i.id));
      counts.push(store.query(Issue).where("status", "todo").count());
    });
    await settle();
    const before = counts.at(-1)!;
    expect(before).toBe(6);

    // Optimistic insert of a matching row.
    const created = store.create(Issue, { ...issueFields(60), status: "todo", priority: 99 }, { id: id(60) });
    await created.save();
    await settle();
    expect(runs.at(-1)![0]).toBe(id(60));
    expect(counts.at(-1)).toBe(before + 1);

    // Optimistic update moving a row out.
    created.status = "done";
    await created.save();
    await settle();
    expect(runs.at(-1)).not.toContain(id(60));
    expect(counts.at(-1)).toBe(before);

    // A server batch moving a non-matching row into the result.
    await server([{ op: "patch", model: "Issue", id: id(2), fields: { status: "todo", priority: 50 } }]);
    expect(runs.at(-1)![0]).toBe(id(2));
    expect(counts.at(-1)).toBe(before + 1);

    // Optimistic delete.
    await store.get(Issue, id(2))!.delete();
    await settle();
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
    await settle();
    const n = overlayRuns.length;
    await store.applyLocalToOverlay("draft", { op: "patch", model: "Issue", id: id(8), fields: { priority: 77 } });
    await settle();
    expect(overlayRuns.length).toBeGreaterThan(n);
    expect(overlayRuns.at(-1)![0]).toEqual([id(8), 77]);
    // The optimistic view is untouched by the draft.
    expect((await store.load(Issue, id(8)))!.priority).toBe(issueFields(8).priority as number);
    const draftCount = () => store.query(Issue).inOverlay("draft").where("teamId", "ops").count();
    draftCount();
    await settle();
    expect(draftCount()).toBe(8);
    stopOverlay();
    await store.promoteOverlay("draft");
    await settle();
    expect((await store.load(Issue, id(8)))!.priority).toBe(77);
    expect(store.listOverlays()).toEqual([]);
  });

  test("partial-load slice: .where() suspends until the host loaded it, then reads it", async () => {
    @model({ name: "Note", loadStrategy: "partial" })
    class Note extends Model {
      @field({ indexed: true }) accessor teamId = "";
      @field({ type: "number", indexed: true }) accessor rank = 0;
    }
    let resolveFetch!: () => void;
    const fetched = new Promise<void>((r) => {
      resolveFetch = r;
    });
    const partials: string[] = [];
    const rows = [1, 2, 3].map((n) => ({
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
    }));
    const transport: SyncTransport = {
      connect: async ({ repair, syncGroups }) => repair?.(syncGroups as string[]),
      disconnect() {},
      async fetchBootstrap() {
        return { rows: [], headSeq: 0 };
      },
      async fetchPartial(req) {
        partials.push(`${req.model}/${req.indexName}/${req.keyValue}`);
        await fetched;
        return { rows, firstSeq: 3 };
      },
      async fetchDelta(lastSeq) {
        return { events: [], rejected: [], headSeq: lastSeq };
      },
      async sendMutations() {},
      async updateSubscriptions() {},
      sendAwareness() {},
      onServerBatch() {
        return () => {};
      },
      onAwareness() {
        return () => {};
      },
    };
    const host = createInProcessHost({ models: [Note], wasm: wasmMod, transport, opfsOptions: { getOpfsRoot: async () => null } });
    const store = new SyncedStore({ userId: "u", models: [Note], host });
    await store.connect();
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
    resolveFetch();
    await thrown;
    await store.settled();
    expect(partials).toEqual(["Note/teamId/eng"]);
    expect(q().all({ suspend: true }).map((n) => n.id)).toEqual(["n3", "n2", "n1"]);
    expect(seen.at(-1)).toEqual(["n3", "n2", "n1"]);
    stop();
    store.dispose();
  });

  test("an invalid query fails its reads with the engine's message", async () => {
    const { store, settle } = await makeStore();
    const errorOf = async (spec: QuerySpec, mode: "rows" | "aggregate"): Promise<string | null> => {
      const e = store.cache.entry({ spec, mode });
      const release = store.cache.hold(e);
      await settle();
      try {
        store.cache.read(e, false);
        return null;
      } catch (err) {
        return err instanceof Error ? err.message : String(err);
      } finally {
        release();
      }
    };
    const bad: Array<[QuerySpec, RegExp]> = [
      [{ model: "Nope" }, /unknown model/],
      [{ model: "Issue", filter: { type: "range", field: "priority" } }, /invalid query/],
      [{ model: "Issue", filter: { type: "range", field: "priority", gt: 1, gte: 2 } }, /invalid query/],
      [{ model: "Issue", filter: { type: "eq", field: "", value: 1 } }, /invalid query/],
      [{ model: "Issue", sort: Array.from({ length: 16 }, () => ({ field: "priority" })) }, /query limit exceeded|invalid query/],
    ];
    for (const [spec, message] of bad) expect([spec, await errorOf(spec, "rows")]).toEqual([spec, expect.stringMatching(message)]);
    const badAgg: QuerySpec[] = [
      { model: "Issue", aggregate: { measures: [] } },
      { model: "Issue", aggregate: { measures: [{ name: "s", kind: "sum" }] } },
      { model: "Issue", aggregate: { measures: [{ name: "m", kind: "min", field: "x", elements: true }] } },
    ];
    for (const spec of badAgg) expect(await errorOf(spec, "aggregate")).toMatch(/invalid query|unknown/);
    // A good query on the same store still answers.
    const ok = store.query(Issue).where("teamId", "ops").count();
    expect(ok).toBe(0);
    await settle();
    expect(store.query(Issue).where("teamId", "ops").count()).toBe(8);
  });
});
