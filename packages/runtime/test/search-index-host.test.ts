/**
 * RFC 0003 Phase 4b: the edge reader's host loop (`runEdgeQuery`) over the
 * Rust `PartitionedExecution` (through WASM). It fetches exactly the ranges
 * the execution asks for, in one parallel round per step, and is checked
 * against a brute-force evaluation over every row, flushed and hot.
 */

import { describe, expect, test } from "bun:test";
import {
  type FilterExpr,
  type QuerySpec,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type WireQueryResult,
  isRowDeleted,
  toWireQuerySpec,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  EdgeIndexCaches,
  EdgeSegmentReader,
  MemoryObjectStore,
  MemorySegmentBlockCache,
  ObjectManifestStore,
  type ObjectStoreLike,
  type R2BucketLike,
  type RangeReadStats,
  type SegmentCodec,
  type SyncbaseIndexWasm,
  WorkspaceSequencer,
  RANGE_MERGE_GAP_BYTES,
  createWasmSegmentCodec,
  fetchRanges,
  hasSearchIndex,
  objectStoreAsR2Bucket,
  runEdgeQuery,
  workspaceStoragePrefix,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const schema: SchemaDescriptor = {
  models: {
    Issue: {
      name: "Issue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
        { name: "votes", fieldType: "number", indexed: true, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

const WORDS = ["rust", "range", "index", "merge", "query", "level", "fence", "token", "alpha", "beta", "gamma", "delta"];

/** Counts every GET on a segment or index file, and flags any without a range. */
class CountingStore {
  wholeObjectGets: string[] = [];
  rangeGets = 0;
  constructor(readonly inner: ObjectStoreLike) {}
  get: ObjectStoreLike["get"] = async (key, options) => {
    if (/\.(sbseg|sbidx)$/.test(key)) {
      if (options && "range" in options && options.range) this.rangeGets++;
      else this.wholeObjectGets.push(key);
    }
    return this.inner.get(key, options);
  };
}

interface HostRun {
  result: WireQueryResult;
  rounds: number;
  stats: RangeReadStats;
  explain: Record<string, unknown> & { text: string };
}

/** The edge reader's loop: manifest, the sequencer's tail, then range reads until done. */
async function runHostQuery(
  wasm: SyncbaseIndexWasm,
  store: ObjectStoreLike,
  prefix: string,
  spec: QuerySpec,
  seq: WorkspaceSequencer,
  caches: EdgeIndexCaches,
  syncGroups: string[] | null = null,
): Promise<HostRun> {
  const stats: RangeReadStats = { requests: 0, bytes: 0 };
  const out = await runEdgeQuery({
    wasm,
    r2: store as unknown as R2BucketLike,
    schema,
    schemaVersion: 1,
    kind: "query",
    spec,
    syncGroups: syncGroups ?? undefined,
    partitions: [{ id: "", prefix }],
    readTail: () => seq.readTail(spec.model),
    caches,
    explain: "analyze",
    stats,
  });
  return { result: JSON.parse(out.json!) as WireQueryResult, rounds: out.rounds, stats, explain: out.explain! };
}

function tokens(s: string): string[] {
  return s
    .toLowerCase()
    .split(/[^\p{L}\p{N}]+/u)
    .filter(Boolean);
}

function scalar(row: RowState, field: string): unknown {
  const f = row.fields[field];
  return f && f.kind === "scalar" ? f.value : undefined;
}

/** Brute force over every current row (flushed and hot). */
function bruteForce(rows: Map<string, { key: RowKey; row: RowState }>, filter: FilterExpr): string[] {
  const match = (row: RowState, f: FilterExpr): boolean => {
    switch (f.type) {
      case "all":
        return true;
      case "eq":
        return scalar(row, f.field) === f.value;
      case "range": {
        const v = scalar(row, f.field);
        if (typeof v !== "number") return false;
        return (
          (f.gte === undefined || v >= (f.gte as number)) &&
          (f.gt === undefined || v > (f.gt as number)) &&
          (f.lte === undefined || v <= (f.lte as number)) &&
          (f.lt === undefined || v < (f.lt as number))
        );
      }
      case "text": {
        const have = new Set(tokens(String(scalar(row, f.field ?? "title") ?? "")));
        return tokens(f.query).every((t) => have.has(t));
      }
      case "and":
        return f.clauses.every((c) => match(row, c));
      case "or":
        return f.clauses.some((c) => match(row, c));
      case "not":
        return !match(row, f.clause);
      default:
        throw new Error(`brute force: unsupported ${f.type}`);
    }
  };
  return Array.from(rows.values())
    .filter(({ row }) => !isRowDeleted(row) && match(row, filter))
    .map(({ key }) => key.id)
    .sort();
}

let wasmPromise: Promise<{ wasm: SyncbaseIndexWasm; codec: SegmentCodec }> | null = null;
function loadIndexWasm() {
  wasmPromise ??= loadSyncbaseWasm().then((mod) => {
    if (!hasSearchIndex(mod)) throw new Error("syncbase-wasm has no search index exports (rebuild it)");
    return {
      wasm: mod,
      codec: createWasmSegmentCodec(mod as unknown as Parameters<typeof createWasmSegmentCodec>[0], { blockSize: 2048 }),
    };
  });
  return wasmPromise;
}

/**
 * A workspace of `n` issues written over many consolidations, with patches
 * and deletes, compacted (rows and index) so both l0 and levels are used,
 * plus a hot tail of unflushed changes.
 */
async function fixture(n: number, seed = 5) {
  const { wasm, codec } = await loadIndexWasm();
  const inner = new MemoryObjectStore();
  const ws = "ws-host";
  const prefix = workspaceStoragePrefix(ws);
  const seq = new WorkspaceSequencer({
    workspaceId: ws,
    schema,
    sql: bunSqlite(),
    objectStore: inner,
    segmentCodec: codec,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
    maxMutationsPerBatch: 10_000,
    autoCompaction: { l0FanIn: 4, maxSegmentBytes: 64 * 1024 },
    indexCompaction: { fanIn: 4, maxFileBytes: 32 * 1024 },
  });
  let s = seed;
  const rand = (k: number) => {
    s = (s * 1103515245 + 12345) % 2 ** 31;
    return s % k;
  };
  const title = () => Array.from({ length: 2 + rand(4) }, () => WORDS[rand(WORDS.length)]).join(" ");
  const batch = 75;
  for (let start = 0; start < n; start += batch) {
    const ops = Array.from({ length: Math.min(batch, n - start) }, (_, i) => {
      const id = rid(`i-${String(start + i).padStart(6, "0")}`);
      // "needle" is rare: a selective text query.
      const t = (start + i) % 199 === 3 ? `needle ${title()}` : title();
      return {
        op: "put" as const,
        model: "Issue",
        id,
        fields: { title: t, votes: rand(100), teamId: `t${rand(20)}` },
        syncGroups: ["team:a"],
      };
    });
    await seq.commitBatch(entry(uniqueTag("h"), ops, ["team:a"]));
    await seq.flushL0ToR2();
  }
  // Rewrite and delete some rows over a few more consolidations.
  for (let round = 0; round < 3; round++) {
    const ops = Array.from({ length: 60 }, () => {
      const id = rid(`i-${String(rand(n)).padStart(6, "0")}`);
      return rand(4) === 0
        ? { op: "delete" as const, model: "Issue", id }
        : { op: "patch" as const, model: "Issue", id, fields: { title: title(), votes: rand(100) } };
    });
    await seq.commitBatch(entry(uniqueTag("h"), ops, ["team:a"]));
    await seq.flushL0ToR2();
  }
  await seq.waitForBackgroundWork();
  // Hot tail: changes not consolidated yet.
  const hotOps = Array.from({ length: 20 }, (_, i) => {
    const id = i < 10 ? rid(`i-${String(rand(n)).padStart(6, "0")}`) : rid(`hot-${i}`);
    return i % 7 === 0 && i < 10
      ? { op: "delete" as const, model: "Issue", id }
      : {
          op: "put" as const,
          model: "Issue",
          id,
          fields: { title: i === 12 ? "needle hot" : title(), votes: rand(100), teamId: `t${rand(20)}` },
          syncGroups: ["team:a"],
        };
  });
  await seq.commitBatch(entry(uniqueTag("h"), hotOps, ["team:a"]));

  // Every current row, for brute force: flushed rows via the edge reader, then the hot tail.
  const hot = seq.readHotRows(["team:a"]);
  const all = new Map<string, { key: RowKey; row: RowState }>();
  const boot = await new EdgeSegmentReader(objectStoreAsR2Bucket(inner), codec).readBootstrap(ws, ["team:a"], hot);
  for (const r of boot.rows) all.set(r.key.id, r);
  for (const r of hot) {
    if (isRowDeleted(r.row)) all.delete(r.key.id);
  }
  return { wasm, codec, inner, prefix, ws, seq, all, hot };
}

describe("RFC 0003 Phase 4b: the edge reader over IndexExecution", () => {
  let sharedReadOnlyFixture: ReturnType<typeof fixture> | null = null;
  const readOnlyFixture = () => (sharedReadOnlyFixture ??= fixture(600, 11));

  test("match sets equal brute force over flushed and hot rows; only requested ranges are read", async () => {
    const fx = await readOnlyFixture();
    const root = (await new ObjectManifestStore(fx.inner, fx.prefix).load())!.manifest;
    // Both index tiers are in use.
    expect(root.index.levels).not.toBeNull();
    const counting = new CountingStore(fx.inner);
    const store = counting as unknown as ObjectStoreLike;
    const caches = new EdgeIndexCaches();
    const filters: FilterExpr[] = [
      { type: "eq", field: "teamId", value: "t7" },
      { type: "range", field: "votes", gte: 90 },
      { type: "text", field: "title", query: "needle" },
      { type: "text", field: "title", query: "rust merge" },
      { type: "and", clauses: [{ type: "eq", field: "teamId", value: "t3" }, { type: "text", field: "title", query: "alpha" }] },
      { type: "or", clauses: [{ type: "eq", field: "teamId", value: "t1" }, { type: "eq", field: "teamId", value: "t2" }] },
    ];
    for (const filter of filters) {
      for (const groups of [null, ["team:a"]]) {
        const run = await runHostQuery(fx.wasm, store, fx.prefix, { model: "Issue", filter, limit: 100_000 }, fx.seq, caches, groups);
        const got = run.result.hits.map((h) => h.id).sort();
        expect(got, JSON.stringify(filter)).toEqual(bruteForce(fx.all, filter));
        // Text clauses are scored (BM25 with per-partition statistics).
        if (JSON.stringify(filter).includes('"text"')) {
          expect(run.result.hits.every((h) => typeof h.score === "number")).toBe(true);
        }
        expect(run.rounds).toBeLessThanOrEqual(7);
        expect(run.explain.text).toContain("explain Issue (analyzed)");
      }
    }
    // A caller outside every group sees nothing.
    const none = await runHostQuery(fx.wasm, store, fx.prefix, { model: "Issue", limit: 100 }, fx.seq, caches, ["team:zzz"]);
    expect(none.result.hits).toEqual([]);
    expect(counting.wholeObjectGets).toEqual([]);
    expect(counting.rangeGets).toBeGreaterThan(0);
  });

  test("ranges of one object that lie close together are one request, and each is returned and cached as asked", async () => {
    const far = 3 * RANGE_MERGE_GAP_BYTES;
    const bytes = new Uint8Array(far + 4096).map((_, i) => (i * 31 + (i >> 8)) & 0xff);
    const inner = new MemoryObjectStore();
    await inner.put("p/a.sbseg", bytes);
    await inner.put("p/b.sbidx", bytes.slice(0, 2000));
    const gets: string[] = [];
    const store = {
      get: async (key: string, options?: { range?: { offset: number; length: number } }) => {
        gets.push(`${key}@${options!.range!.offset}+${options!.range!.length}`);
        return inner.get(key, options);
      },
    };
    // Out of order, with a gap of 100 bytes, a range asked twice, a range far away, another object.
    const requests = [
      { key: "a.sbseg", offset: 700, len: 300 },
      { key: "b.sbidx", offset: 10, len: 90 },
      { key: "a.sbseg", offset: far, len: 4096 },
      { key: "a.sbseg", offset: 100, len: 500 },
      { key: "a.sbseg", offset: 700, len: 300 },
      { key: "a.sbseg", offset: 0, len: 100 },
    ];
    const expected = requests.map((r) => (r.key === "a.sbseg" ? bytes : bytes.slice(0, 2000)).slice(r.offset, r.offset + r.len));
    const cache = new MemorySegmentBlockCache();
    const stats: RangeReadStats = { requests: 0, bytes: 0 };
    const storeKey = (key: string) => `p/${key}`;
    const got = await fetchRanges(store, "", requests, { cache, stats, storeKey });
    expect(got.map((b) => Array.from(b))).toEqual(expected.map((b) => Array.from(b)));
    expect(gets.sort()).toEqual(["p/a.sbseg@0+1000", `p/a.sbseg@${far}+4096`, "p/b.sbidx@10+90"]);
    expect(stats).toEqual({ requests: 3, bytes: 1000 + 4096 + 90 });
    // Each range is cached by itself: any of them is answered without a request, in any grouping.
    gets.length = 0;
    const again = await fetchRanges(store, "", [requests[3]!, requests[2]!], { cache, stats, storeKey });
    expect(again.map((b) => Array.from(b))).toEqual([expected[3]!, expected[2]!].map((b) => Array.from(b)));
    expect(gets).toEqual([]);
  });

  test("a selective query reads few bytes in few rounds; a warm footer cache reads fewer", async () => {
    const fx = await readOnlyFixture();
    let total = 0;
    for (const k of fx.inner.keys().filter((k) => /\.(sbseg|sbidx)$/.test(k))) {
      total += (await (await fx.inner.get(k))!.arrayBuffer()).byteLength;
    }
    // No byte-range cache, so warm reads count what the footer cache saves.
    const caches = new EdgeIndexCaches({ blocks: { get: () => undefined, set: () => {} } });
    const spec: QuerySpec = { model: "Issue", filter: { type: "text", field: "title", query: "needle" }, limit: 20 };
    const cold = await runHostQuery(fx.wasm, fx.inner, fx.prefix, spec, fx.seq, caches);
    const warm = await runHostQuery(fx.wasm, fx.inner, fx.prefix, spec, fx.seq, caches);
    expect(cold.result.hits.map((h) => h.id).sort()).toEqual(bruteForce(fx.all, spec.filter!).slice(0, 20));
    expect(warm.result.hits).toEqual(cold.result.hits);
    expect(cold.rounds).toBeLessThanOrEqual(6);
    expect(warm.rounds).toBeLessThanOrEqual(3);
    expect(total).toBeGreaterThan(0);
    // An absolute bound, whatever the store's size (~95 KB cold / ~43 KB warm
    // of ~654 KB live objects here): one index block per run for the term
    // (7 runs, ~38 KB) plus the footers (~9 KB each for full 64 KB segments
    // with 2 KB blocks) and data blocks of the segments holding the page; no
    // trailers (the manifest locates every footer).
    expect(cold.stats.bytes).toBeLessThan(110 * 1024);
    expect(warm.stats.bytes).toBeLessThan(60 * 1024);
    expect(warm.stats.bytes).toBeLessThan(cold.stats.bytes);
    console.log(
      `selective query over ${fx.all.size} rows: cold ${cold.rounds} rounds ${cold.stats.requests} ranges ${cold.stats.bytes} B, ` +
        `warm ${warm.rounds} rounds ${warm.stats.requests} ranges ${warm.stats.bytes} B, objects total ${total} B`,
    );
  });

  test("a reader that keeps the tail indexed answers like brute force between writes and consolidations", async () => {
    const fx = await fixture(80, 23);
    const store = fx.inner as unknown as ObjectStoreLike;
    // One set of caches for every query: the tail stays indexed between them.
    const caches = new EdgeIndexCaches();
    let s = 97;
    const rand = (k: number) => {
      s = (s * 1103515245 + 12345) % 2 ** 31;
      return s % k;
    };
    const filters: FilterExpr[] = [
      { type: "eq", field: "teamId", value: "t7" },
      { type: "range", field: "votes", gte: 80 },
      { type: "text", field: "title", query: "alpha" },
      { type: "and", clauses: [{ type: "eq", field: "teamId", value: "t3" }, { type: "text", field: "title", query: "rust" }] },
    ];
    /** Every current row, read without the index: the bootstrap's merge of segments and hot rows. */
    const currentRows = async () => {
      const hot = fx.seq.readHotRows(["team:a"]);
      const boot = await new EdgeSegmentReader(objectStoreAsR2Bucket(fx.inner), fx.codec).readBootstrap(fx.ws, ["team:a"], hot);
      return new Map(boot.rows.map((r) => [r.key.id, r]));
    };
    const tailRows = async () => (await fx.seq.readTail("Issue"))[""]!.rows;
    // Count the tail updates that wrote only the rows a commit changed.
    const proto = fx.wasm.WasmTail!.prototype as { apply(upserts: string, removed: string): void };
    const apply = proto.apply;
    let applied = 0;
    proto.apply = function (this: unknown, upserts: string, removed: string) {
      applied++;
      return apply.call(this, upserts, removed);
    };
    let flushes = 0;
    try {
      for (let step = 0; step < 20; step++) {
        const action = rand(10);
        if (action < 6) {
          // Rows of the index and of the tail, rewritten or deleted, and new ones.
          const ops = Array.from({ length: 1 + rand(4) }, () => {
            const id = rand(3) === 0 ? rid(`new-${rand(30)}`) : rand(2) === 0 ? rid(`hot-${10 + rand(10)}`) : rid(`i-${String(rand(80)).padStart(6, "0")}`);
            return rand(5) === 0
              ? { op: "delete" as const, model: "Issue", id }
              : {
                  op: "put" as const,
                  model: "Issue",
                  id,
                  fields: { title: `${WORDS[rand(WORDS.length)]} ${WORDS[rand(WORDS.length)]}`, votes: rand(100), teamId: `t${rand(20)}` },
                  syncGroups: ["team:a"],
                };
          });
          const before = await tailRows();
          await fx.seq.commitBatch(entry(uniqueTag("k"), ops, ["team:a"]));
          const after = (await fx.seq.readTail("Issue"))[""]!;
          expect(after.rows).not.toBe(before);
          // Only the rows the commit wrote, from the rows before.
          expect(after.delta?.base).toBe(before);
          expect(after.delta!.upserts.map((r) => r.key.id).sort()).toEqual([...new Set(ops.map((o) => o.id))].sort());
          expect(after.delta!.removed).toEqual([]);
        } else if (action < 8) {
          await fx.seq.flushL0ToR2();
          await fx.seq.waitForBackgroundWork();
          flushes++;
          // The flushed rows left: the next tail is read whole.
          expect((await fx.seq.readTail("Issue"))[""]?.delta).toBeUndefined();
        }
        // Nothing was written since: the sequencer hands out the rows it handed out before.
        expect(await tailRows()).toBe(await tailRows());
        const all = await currentRows();
        for (const filter of filters) {
          const run = await runHostQuery(fx.wasm, store, fx.prefix, { model: "Issue", filter, limit: 100_000 }, fx.seq, caches, ["team:a"]);
          expect(run.result.hits.map((h) => h.id).sort(), `step ${step}: ${JSON.stringify(filter)}`).toEqual(bruteForce(all, filter));
        }
      }
    } finally {
      proto.apply = apply;
    }
    expect(flushes).toBeGreaterThan(2);
    expect(applied).toBeGreaterThan(5);
  });

  // Earlier-phase bug (Phase 2 `/sync/query`): a full-text query only merged
  // the segments whose postings matched, so a row deleted in a newer segment
  // came back with its old version. The edge reader answers through the
  // index, whose delete set drops the deleted version.
  test("pinned: /sync/query does not return a row deleted in a newer segment", async () => {
    const { codec } = await loadIndexWasm();
    const inner = new MemoryObjectStore();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-pin",
      schema,
      sql: bunSqlite(),
      objectStore: inner,
      segmentCodec: codec,
      flushThresholdEvents: 1_000_000,
      flushThresholdBytes: 0,
    });
    await seq.commitBatch(
      entry(uniqueTag("pin"), [
        { op: "put", model: "Issue", id: rid("gone"), fields: { title: "needle", votes: 1, teamId: "t1" }, syncGroups: ["team:a"] },
      ], ["team:a"]),
    );
    await seq.flushL0ToR2();
    await seq.commitBatch(entry(uniqueTag("pin"), [{ op: "delete", model: "Issue", id: rid("gone") }], ["team:a"]));
    await seq.flushL0ToR2();
    const result = await new EdgeSegmentReader(objectStoreAsR2Bucket(inner), codec).readDeclarativeQuery({
      workspaceId: "ws-pin",
      schema,
      spec: { model: "Issue", filter: { type: "text", field: "title", query: "needle" } },
      syncGroups: ["team:a"],
      tail: (m) => seq.readTail(m),
    });
    expect(result.hits.map((h) => h.id)).toEqual([]);
  });
});
