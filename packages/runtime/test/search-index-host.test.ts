/**
 * RFC 0003 Phase 4a: a test-only host loop for the Rust `IndexExecution`
 * (through WASM). It fetches exactly the ranges the execution asks for, in
 * one parallel round per step, and is checked against a brute-force
 * evaluation over every row and against today's `/sync/query` reader
 * (`EdgeSegmentReader.readQuery`, match sets only: scores differ by design).
 *
 * Not wired into `worker.ts`: that is Phase 4b.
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
  EdgeSegmentReader,
  type IndexTailRow,
  IndexQueryExecution,
  MemoryObjectStore,
  ObjectManifestStore,
  type ObjectStoreLike,
  type RangeReadStats,
  type SegmentCodec,
  type SyncbaseIndexWasm,
  type WasmFooterCacheLike,
  WorkspaceSequencer,
  createWasmSegmentCodec,
  executorManifestJson,
  fetchRanges,
  hasSearchIndex,
  objectStoreAsR2Bucket,
  resolveAllSegments,
  resolveIndexLevels,
  syncFilterJson,
  workspaceStoragePrefix,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";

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

/**
 * The host loop: create an execution from the manifest, then answer each
 * `need` with exactly those ranges until it is done.
 */
async function runHostQuery(
  wasm: SyncbaseIndexWasm,
  store: ObjectStoreLike,
  prefix: string,
  spec: QuerySpec,
  tail: IndexTailRow[],
  footerCache: WasmFooterCacheLike,
  syncGroups: string[] | null = null,
): Promise<HostRun> {
  const loaded = (await new ObjectManifestStore(store, prefix).load())!;
  const segments = await resolveAllSegments(store, prefix, loaded.manifest);
  const levelFiles = await resolveIndexLevels(store, loaded.manifest.index);
  const exec = new IndexQueryExecution(wasm, {
    kind: "query",
    schemaJson: JSON.stringify(schema),
    manifestJson: executorManifestJson(wasm, {
      segments: segments.all,
      index: loaded.manifest.index,
      levelFiles,
      flushedSeq: loaded.manifest.flushedSeq,
      schemaVersion: loaded.manifest.schemaVersion,
    }),
    specJson: JSON.stringify(toWireQuerySpec(spec)),
    syncFilterJson: syncGroups ? syncFilterJson(syncGroups) : null,
    tail,
    footerCache,
  });
  const stats: RangeReadStats = { requests: 0, bytes: 0 };
  let rounds = 0;
  let blobs: Uint8Array[] = [];
  try {
    for (;;) {
      const step = exec.step(blobs);
      if ("done" in step) {
        exec.keepFooters(footerCache);
        return { result: JSON.parse(step.done) as WireQueryResult, rounds, stats, explain: exec.explain() };
      }
      rounds++;
      if (rounds > 64) throw new Error("execution did not finish in 64 rounds");
      blobs = await fetchRanges(store, prefix, step.need, { stats });
    }
  } finally {
    exec.free();
  }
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
    indexCompaction: { l0FanIn: 4, maxFileBytes: 32 * 1024 },
  });
  let s = seed;
  const rand = (k: number) => {
    s = (s * 1103515245 + 12345) % 2 ** 31;
    return s % k;
  };
  const title = () => Array.from({ length: 2 + rand(4) }, () => WORDS[rand(WORDS.length)]).join(" ");
  const batch = 250;
  for (let start = 0; start < n; start += batch) {
    const ops = Array.from({ length: Math.min(batch, n - start) }, (_, i) => {
      const id = `i-${String(start + i).padStart(6, "0")}`;
      // "needle" is rare: a selective text query.
      const t = (start + i) % 997 === 3 ? `needle ${title()}` : title();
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
      const id = `i-${String(rand(n)).padStart(6, "0")}`;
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
    const id = i < 10 ? `i-${String(rand(n)).padStart(6, "0")}` : `hot-${i}`;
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
  const flushed = await seq.rowSource!.getSegmentRowsWithDocIds(hot.map((r) => r.key));
  const tail: IndexTailRow[] = hot.map((r) => ({
    key: r.key,
    row: r.row,
    flushedDocId: flushed.get(`${r.key.model}\x1f${r.key.id}`)?.docId ?? null,
  }));
  return { wasm, codec, inner, prefix, ws, seq, all, hot, tail };
}

describe("RFC 0003 Phase 4a: test host loop over IndexExecution", () => {
  test("match sets equal brute force and today's /sync/query; only requested ranges are read", async () => {
    const fx = await fixture(3_000);
    const root = (await new ObjectManifestStore(fx.inner, fx.prefix).load())!.manifest;
    // Both index tiers are in use.
    expect(root.index.levels).not.toBeNull();
    const counting = new CountingStore(fx.inner);
    const store = counting as unknown as ObjectStoreLike;
    const footerCache = new fx.wasm.WasmFooterCache();
    const filters: FilterExpr[] = [
      { type: "eq", field: "teamId", value: "t7" },
      { type: "range", field: "votes", gte: 90 },
      { type: "text", field: "title", query: "needle" },
      { type: "text", field: "title", query: "rust merge" },
      { type: "and", clauses: [{ type: "eq", field: "teamId", value: "t3" }, { type: "text", field: "title", query: "alpha" }] },
      { type: "or", clauses: [{ type: "eq", field: "teamId", value: "t1" }, { type: "eq", field: "teamId", value: "t2" }] },
    ];
    for (const filter of filters) {
      const run = await runHostQuery(fx.wasm, store, fx.prefix, { model: "Issue", filter, limit: 100_000 }, fx.tail, footerCache);
      const got = run.result.hits.map((h) => h.id).sort();
      expect(got, JSON.stringify(filter)).toEqual(bruteForce(fx.all, filter));
      // Text clauses are scored (BM25 with per-partition statistics).
      if (JSON.stringify(filter).includes('"text"')) {
        expect(run.result.hits.every((h) => typeof h.score === "number")).toBe(true);
      }
      expect(run.rounds).toBeLessThanOrEqual(8);
      expect(run.explain.text).toContain("index explain Issue");
    }
    expect(counting.wholeObjectGets).toEqual([]);

    // Today's /sync/query (full text over segment postings): the same match sets.
    const reader = new EdgeSegmentReader(objectStoreAsR2Bucket(fx.inner), fx.codec);
    for (const q of ["needle", "rust", "gamma"]) {
      const legacy = await reader.readQuery({
        workspaceId: fx.ws,
        model: "Issue",
        schema,
        syncGroups: ["team:a"],
        hotRows: fx.hot,
        fullTextField: "title",
        searchQuery: q,
        limit: 100_000,
      });
      const run = await runHostQuery(
        fx.wasm,
        store,
        fx.prefix,
        { model: "Issue", filter: { type: "text", field: "title", query: q }, limit: 100_000 },
        fx.tail,
        footerCache,
        ["team:a"],
      );
      // `/sync/query` can return a row deleted (or changed) in a newer
      // segment that has no posting for the term (pinned below); compare
      // live rows only.
      const legacyLive = legacy.rows.filter((r) => fx.all.has(r.key.id)).map((r) => r.key.id);
      expect(run.result.hits.map((h) => h.id).sort(), q).toEqual(legacyLive.sort());
    }
  });

  test("a selective query reads few bytes in few rounds; a warm footer cache reads fewer", async () => {
    const fx = await fixture(6_000, 11);
    let total = 0;
    for (const k of fx.inner.keys().filter((k) => /\.(sbseg|sbidx)$/.test(k))) {
      total += (await (await fx.inner.get(k))!.arrayBuffer()).byteLength;
    }
    const footerCache = new fx.wasm.WasmFooterCache();
    const spec: QuerySpec = { model: "Issue", filter: { type: "text", field: "title", query: "needle" }, limit: 20 };
    const cold = await runHostQuery(fx.wasm, fx.inner, fx.prefix, spec, fx.tail, footerCache);
    const warm = await runHostQuery(fx.wasm, fx.inner, fx.prefix, spec, fx.tail, footerCache);
    expect(cold.result.hits.map((h) => h.id).sort()).toEqual(bruteForce(fx.all, spec.filter!).slice(0, 20));
    expect(warm.result.hits).toEqual(cold.result.hits);
    expect(cold.rounds).toBeLessThanOrEqual(6);
    expect(total).toBeGreaterThan(0);
    expect(cold.stats.bytes).toBeLessThan(total * 0.05);
    expect(warm.stats.bytes).toBeLessThan(cold.stats.bytes);
    console.log(
      `selective query over ${fx.all.size} rows: cold ${cold.rounds} rounds ${cold.stats.requests} ranges ${cold.stats.bytes} B, ` +
        `warm ${warm.rounds} rounds ${warm.stats.bytes} B, objects total ${total} B`,
    );
  });

  // Earlier-phase bug (Phase 2 `/sync/query`): a full-text query only merges
  // the segments whose postings match, so a row deleted in a newer segment
  // comes back with its old version. The index path (above) is right. Remove
  // `.failing` once `/sync/query` is answered by the index (Phase 4b).
  test.failing("pinned: /sync/query returns a row deleted in a newer segment", async () => {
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
        { op: "put", model: "Issue", id: "gone", fields: { title: "needle", votes: 1, teamId: "t1" }, syncGroups: ["team:a"] },
      ], ["team:a"]),
    );
    await seq.flushL0ToR2();
    await seq.commitBatch(entry(uniqueTag("pin"), [{ op: "delete", model: "Issue", id: "gone" }], ["team:a"]));
    await seq.flushL0ToR2();
    const legacy = await new EdgeSegmentReader(objectStoreAsR2Bucket(inner), codec).readQuery({
      workspaceId: "ws-pin",
      model: "Issue",
      schema,
      syncGroups: ["team:a"],
      fullTextField: "title",
      searchQuery: "needle",
    });
    expect(legacy.rows.map((r) => r.key.id)).toEqual([]);
  });
});
