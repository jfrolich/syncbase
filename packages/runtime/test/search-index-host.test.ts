/**
 * RFC 0003 Phase 4b: the edge reader's host loop (`runEdgeQuery`) over the
 * Rust `PartitionedExecution` (through WASM). It fetches exactly the ranges
 * the execution asks for, in one parallel round per step, and is checked
 * against a brute-force evaluation over every row, flushed and hot.
 */

import { describe, expect, test } from "bun:test";
import { type FilterExpr, type QuerySpec } from "@syncbase/client";
import {
  EdgeIndexCaches,
  EdgeSegmentReader,
  MemoryObjectStore,
  MemorySegmentBlockCache,
  ObjectManifestStore,
  type ObjectStoreLike,
  type RangeReadStats,
  WorkspaceSequencer,
  RANGE_MERGE_GAP_BYTES,
  fetchRanges,
  objectStoreAsR2Bucket,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { rid } from "../../client/test/rid.ts";
import { schema, CountingStore, runHostQuery, bruteForce, loadIndexWasm, fixture, checkTailReader } from "./search-index-host-helpers.ts";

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
    // More seeds and steps: `search-index-host.fuzz.ts`.
    const { flushes, applied } = await checkTailReader(23, 8);
    expect(flushes).toBeGreaterThan(0);
    expect(applied).toBeGreaterThan(2);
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
