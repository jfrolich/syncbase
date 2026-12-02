import { describe, expect, test } from "bun:test";
import { type RowKey, type RowState, defineMigration, isRowDeleted } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  EdgeSegmentReader,
  JsonFallbackSegmentCodec,
  type ManifestV2,
  MemoryObjectStore,
  ObjectManifestStore,
  type R2BucketLike,
  type SegmentMeta,
  WorkspaceSequencer,
  isSystemModel,
  cmpRowKeys,
  compactLeveled,
  compactWorkspaceR2,
  compactLeveledOnce,
  createWasmSegmentCodec,
  listPacksAfter,
  resolveAllSegments,
  rowKeyBounds,
  segmentObjectKey,
  sweepOrphans,
  writeLevelsManifest,
} from "../src/index.ts";
import { bunSqlite, del, entry, pad, patch, put, schema, sortRows, uniqueTag } from "./phase3-helpers.ts";

const codec = JsonFallbackSegmentCodec;
const PREFIX = "workspaces/ws";

function v2Sequencer(
  store: MemoryObjectStore,
  sql: ReturnType<typeof bunSqlite> | undefined,
  options: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {},
): WorkspaceSequencer {
  return new WorkspaceSequencer({
    workspaceId: "ws",
    schema,
    sql,
    objectStore: store,
    segmentCodec: codec,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
    maxMutationsPerBatch: 10_000,
    ...options,
  });
}

async function resolved(store: MemoryObjectStore) {
  const loaded = (await new ObjectManifestStore(store, PREFIX).load())!;
  return { root: loaded.manifest, etag: loaded.etag, segments: await resolveAllSegments(store, PREFIX, loaded.manifest) };
}

async function segmentRows(store: MemoryObjectStore, seg: SegmentMeta): Promise<Array<{ key: RowKey; row: RowState }>> {
  const obj = await store.get(segmentObjectKey(PREFIX, seg.id));
  return codec.readRows(new Uint8Array(await obj!.arrayBuffer()));
}

/** Every level >= 1 holds segments with disjoint, ordered key ranges within the size cap. */
function expectLeveled(byLevel: Map<number, SegmentMeta[]>, maxSegmentBytes: number): void {
  for (const [level, segments] of byLevel) {
    expect(level).toBeGreaterThanOrEqual(1);
    for (let i = 0; i < segments.length; i++) {
      const s = segments[i]!;
      expect(s.level).toBe(level);
      expect(s.minKey).toBeDefined();
      expect(s.maxKey).toBeDefined();
      expect(cmpRowKeys(s.minKey!, s.maxKey!)).toBeLessThanOrEqual(0);
      if (s.rowCount > 1) expect(s.byteSize).toBeLessThanOrEqual(maxSegmentBytes);
      if (i > 0) expect(cmpRowKeys(segments[i - 1]!.maxKey!, s.minKey!)).toBeLessThan(0);
    }
  }
}

async function bootstrapTitles(store: R2BucketLike, groups = ["team:a"]): Promise<Array<[string, unknown]>> {
  const boot = await new EdgeSegmentReader(store, codec).readBootstrap("ws", groups);
  return sortRows(boot.rows).map((r) => [
    r.key.id,
    r.row.fields.title?.kind === "scalar" ? r.row.fields.title.value : null,
  ]);
}

describe("RFC 0002 Phase 3: automatic leveled compaction", () => {
  test("l0 -> L1 -> L2 promotion with split segments, driven by consolidation", async () => {
    const store = new MemoryObjectStore();
    const maxSegmentBytes = 4 * 1024;
    const seq = v2Sequencer(store, bunSqlite(), {
      autoCompaction: { maxSegmentBytes, l0FanIn: 3, levelSizeMultiplier: 2 },
    });
    const expected = new Map<string, string>();
    const metrics: string[] = [];
    let n = 0;
    for (let round = 0; round < 18; round++) {
      const ops = Array.from({ length: 25 }, (_, i) => {
        // Spread writes over the key space, and rewrite older rows too.
        const id = `i-${pad((n * 37) % 400)}`;
        n++;
        const title = `round ${round} item ${i} ${"lorem ipsum ".repeat(4)}`;
        expected.set(id, title);
        return put(id, { title, votes: round }, ["team:a"]);
      });
      await seq.commitBatch(entry(uniqueTag("p"), ops));
      await seq.flushL0ToR2();
      metrics.push(`${seq.manifestV2!.l0.length}`);
    }
    // Compaction ran on its own whenever l0 reached the fan-in.
    expect(Math.max(...metrics.map(Number))).toBeLessThan(3);
    // Each automatic run moves a bounded number of segments down; let the levels settle.
    for (let i = 0; i < 50 && (await seq.compactLeveled()).length > 0; i++);

    const { root, segments } = await resolved(store);
    expect(root.formatVersion).toBe(2);
    expect(root.l0.length).toBeLessThan(3);
    expect(typeof root.levels).toBe("string");
    expect(segments.byLevel.get(1)!.length).toBeGreaterThan(0);
    expect(segments.byLevel.get(2)!.length).toBeGreaterThan(1);
    expectLeveled(segments.byLevel, maxSegmentBytes);
    // L1 stays near its byte target; the bulk moved down.
    const bytes = (level: number) => (segments.byLevel.get(level) ?? []).reduce((s, x) => s + x.byteSize, 0);
    expect(bytes(1)).toBeLessThanOrEqual(maxSegmentBytes * 2);
    expect(bytes(2)).toBeLessThanOrEqual(maxSegmentBytes * 4);
    expect(segments.byLevel.size).toBeGreaterThanOrEqual(3);
    expect(bytes(2)).toBeGreaterThan(bytes(1));

    // Nothing was lost or duplicated on the way down.
    const titles = await bootstrapTitles(store);
    expect(titles).toEqual(Array.from(expected.entries()).sort((a, b) => (a[0] < b[0] ? -1 : 1)));
    // The sequencer's own view follows the manifest.
    expect(seq.manifest.segments.map((s) => s.id).sort()).toEqual(segments.all.map((s) => s.id).sort());
    // Only referenced segments and one levels manifest remain; packs are all still there.
    const live = new Set(segments.all.map((s) => segmentObjectKey(PREFIX, s.id)));
    expect(store.keys().filter((k) => k.includes("/segments/")).sort()).toEqual(Array.from(live).sort());
    expect(store.keys().filter((k) => k.includes("/manifests/"))).toEqual([root.levels as string]);
    expect((await listPacksAfter(store, PREFIX, 0)).length).toBe(18);

    // A cold restart on the leveled layout keeps working.
    const restarted = v2Sequencer(store, undefined);
    await restarted.ensureInitialized();
    expect(restarted.manifest.segments).toHaveLength(segments.all.length);
  });

  test("an l0 compaction merges only the L1 segments its key range overlaps", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    const options = { maxSegmentBytes: 2 * 1024, l0FanIn: 2, levelSizeMultiplier: 64 };
    // L1: many small segments across a..z.
    await seq.commitBatch(
      entry(uniqueTag("b"), Array.from({ length: 130 }, (_, i) => put(`${String.fromCharCode(97 + (i % 26))}-${pad(i)}`, { title: `base ${i} ${"x".repeat(60)}`, votes: i }, ["team:a"]))),
    );
    await seq.flushL0ToR2();
    const first = await seq.compactLeveled({ ...options, force: true });
    expect(first).toHaveLength(1);
    const before = await resolved(store);
    const l1Before = before.segments.byLevel.get(1)!;
    expect(l1Before.length).toBeGreaterThan(6);
    expectLeveled(before.segments.byLevel, options.maxSegmentBytes);

    // Two consolidations that touch only keys starting with "m".
    for (let round = 0; round < 2; round++) {
      await seq.commitBatch(entry(uniqueTag("b"), [put(`m-new-${round}`, { title: `new ${round}`, votes: 1 }, ["team:a"]), patch("m-0012", { title: `patched ${round}` })]));
      await seq.flushL0ToR2();
    }
    const touchedRange = { min: { model: "Issue", id: "m-0012" }, max: { model: "Issue", id: "m-new-1" } };
    const overlapping = l1Before.filter(
      (s) => cmpRowKeys(s.minKey!, touchedRange.max) <= 0 && cmpRowKeys(touchedRange.min, s.maxKey!) <= 0,
    );
    expect(overlapping.length).toBeGreaterThan(0);
    expect(overlapping.length).toBeLessThan(l1Before.length / 2);

    store.resetStats();
    const result = (await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, options }))!;
    expect(result.status).toBe("compacted");
    expect(result.sourceLevel).toBe(0);
    expect(result.targetLevel).toBe(1);
    expect(result.inputs.filter((s) => s.level === 0)).toHaveLength(2);
    expect(result.inputs.filter((s) => s.level === 1).map((s) => s.id).sort()).toEqual(overlapping.map((s) => s.id).sort());
    // Segment objects read: the two l0 segments and the overlapping L1 segments, nothing else.
    expect(store.fullReadCount).toBeLessThanOrEqual(2 + overlapping.length + 3);

    const after = await resolved(store);
    expectLeveled(after.segments.byLevel, options.maxSegmentBytes);
    const untouched = l1Before.filter((s) => !overlapping.includes(s)).map((s) => s.id);
    const l1After = new Set(after.segments.byLevel.get(1)!.map((s) => s.id));
    for (const id of untouched) expect(l1After.has(id)).toBe(true);
    expect(after.root.l0).toEqual([]);
    for (const input of result.inputs) expect(await store.head(segmentObjectKey(PREFIX, input.id))).toBeNull();
    await seq.refreshManifest();
    const titles = new Map(await bootstrapTitles(store));
    expect(titles.size).toBe(132);
    expect(titles.get("m-0012")).toBe("patched 1");
    expect(titles.get("m-new-0")).toBe("new 0");
    // Nothing due now.
    expect(await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, options })).toBeNull();
  });

  test("tombstones are kept by merges above the bottom level and pruned at the bottom", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    await seq.commitBatch(
      entry(uniqueTag("t"), [
        put("doomed", { title: "old copy that must never come back", votes: 1 }, ["team:a"]),
        put("keeper", { title: "stays", votes: 2 }, ["team:a"]),
        put("zebra", { title: "far away", votes: 3 }, ["team:a"]),
      ]),
    );
    await seq.flushL0ToR2();
    await seq.commitBatch(entry(uniqueTag("t"), [del("doomed"), put("lonely", { title: "deleted with nothing below", votes: 1 }, ["team:a"])]));
    await seq.commitBatch(entry(uniqueTag("t"), [del("lonely")]));
    await seq.flushL0ToR2();
    const [oldSeg, tombSeg] = seq.manifestV2!.l0;
    const headSeq = seq.manifest.headSeq;

    // Arrange the levels by hand: the old copy sits two levels down (L2), the
    // tombstone is still in l0, and "lonely" was only ever written in l0 (its key
    // sorts after seg-l2-old's range and before seg-l2-zebra's).
    const oldRows = (await segmentRows(store, oldSeg!)).filter((r) => r.key.id !== "zebra");
    const zebraRows = (await segmentRows(store, oldSeg!)).filter((r) => r.key.id === "zebra");
    const putSeg = async (id: string, level: number, rows: typeof oldRows): Promise<SegmentMeta> => {
      const bytes = codec.buildSegment(schema, rows, id, level, 1);
      await store.put(segmentObjectKey(PREFIX, id), bytes);
      return { id, level, minSeq: 1, maxSeq: 3, byteSize: bytes.byteLength, rowCount: rows.length, syncGroups: ["team:a"], schemaVersion: 1, ...rowKeyBounds(rows)! };
    };
    const l2a = await putSeg("seg-l2-old", 2, oldRows);
    const l2z = await putSeg("seg-l2-zebra", 2, zebraRows);
    const manifests = new ObjectManifestStore(store, PREFIX);
    const cur = (await manifests.load())!;
    const levelsKey = await writeLevelsManifest(store, PREFIX, [l2a, l2z]);
    await manifests.swap(cur.etag, { ...cur.manifest, l0: [tombSeg!], levels: levelsKey });
    await store.delete(segmentObjectKey(PREFIX, oldSeg!.id));
    expect(new Map(await bootstrapTitles(store)).has("doomed")).toBe(false);

    // l0 -> L1 with the watermark past both deletes. A deeper level (L2) covers
    // "doomed", so its tombstone must stay: dropping it would resurrect the L2
    // copy. No deeper segment covers "lonely", so L1 is the bottom for that key.
    const toL1 = (await compactLeveledOnce({
      store,
      prefix: PREFIX,
      schema,
      codec,
      force: true,
      options: { tombstoneWatermark: headSeq, maxSegmentBytes: 64, levelSizeMultiplier: 2 },
    }))!;
    expect(toL1.status).toBe("compacted");
    expect(toL1.targetLevel).toBe(1);
    expect(toL1.prunedTombstones).toBe(1);
    const l1Rows = (await Promise.all(toL1.outputs.map((s) => segmentRows(store, s)))).flat();
    expect(l1Rows.filter((r) => isRowDeleted(r.row)).map((r) => r.key.id).sort()).toEqual(["doomed"]);
    expect(l1Rows.filter((r) => !isSystemModel(r.key.model)).map((r) => r.key.id)).toEqual(["doomed"]);
    expect(toL1.manifest.tombstoneWatermark).toBe(headSeq);
    expect(new Map(await bootstrapTitles(store)).has("doomed")).toBe(false);
    expect((await resolved(store)).segments.byLevel.get(2)!.map((s) => s.id)).toEqual(["seg-l2-old", "seg-l2-zebra"]);

    // L1 is over its (tiny) byte target: its segment moves into L2, the bottom
    // level, merging only with the overlapping L2 segment. Now the tombstone goes,
    // and it takes the old copy with it.
    const toL2 = (await compactLeveledOnce({
      store,
      prefix: PREFIX,
      schema,
      codec,
      options: { maxSegmentBytes: 64, levelSizeMultiplier: 2 },
    }))!;
    expect(toL2.status).toBe("compacted");
    expect(toL2.sourceLevel).toBe(1);
    expect(toL2.targetLevel).toBe(2);
    expect(toL2.inputs.map((s) => s.id).sort()).toEqual([toL1.outputs[0]!.id, "seg-l2-old"].sort());
    expect(toL2.prunedTombstones).toBe(1);
    const final = await resolved(store);
    expect((final.segments.byLevel.get(1) ?? []).filter((s) => !isSystemModel(s.minKey!.model))).toEqual([]);
    expect(final.segments.byLevel.get(2)!.some((s) => s.id === "seg-l2-zebra")).toBe(true);
    const allRows = (await Promise.all(final.segments.all.map((s) => segmentRows(store, s))))
      .flat()
      .filter((r) => !isSystemModel(r.key.model));
    expect(allRows.map((r) => r.key.id).sort()).toEqual(["keeper", "zebra"]);
    expect(allRows.some((r) => isRowDeleted(r.row))).toBe(false);
    expectLeveled(final.segments.byLevel, 64);
    expect(await bootstrapTitles(store)).toEqual([
      ["keeper", "stays"],
      ["zebra", "far away"],
    ]);

    // Below the watermark nothing is pruned even at the bottom.
    const store2 = new MemoryObjectStore();
    const seq2 = v2Sequencer(store2, bunSqlite());
    await seq2.commitBatch(entry(uniqueTag("t"), [put("x", { title: "x", votes: 1 }, ["team:a"])]));
    await seq2.commitBatch(entry(uniqueTag("t"), [del("x")]));
    await seq2.flushL0ToR2();
    const kept = (await compactLeveledOnce({ store: store2, prefix: PREFIX, schema, codec, force: true }))!;
    expect(kept.prunedTombstones).toBe(0);
    expect(kept.outputs[0]!.rowCount).toBeGreaterThanOrEqual(1);
  });

  test("a consolidation that lands during a compaction is kept: the swap is rebased onto it", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const seq = v2Sequencer(store, sql);
    for (let round = 0; round < 3; round++) {
      await seq.commitBatch(entry(uniqueTag("r"), Array.from({ length: 6 }, (_, i) => put(`i-${round}-${i}`, { title: `r${round} ${i}`, votes: i }, ["team:a"]))));
      await seq.flushL0ToR2();
    }
    const l0Before = seq.manifestV2!.l0.map((s) => s.id);
    expect(l0Before).toHaveLength(3);

    let lateSegment = "";
    const result = (await compactLeveledOnce({
      store,
      prefix: PREFIX,
      schema,
      codec,
      options: { l0FanIn: 3 },
      beforeSwap: async (attempt) => {
        if (attempt !== 1) return;
        // The owner consolidates while the compactor is about to swap.
        await seq.commitBatch(entry(uniqueTag("r"), [put("i-late", { title: "written during compaction", votes: 1 }, ["team:a"]), patch("i-0-0", { title: "patched during compaction" })]));
        lateSegment = (await seq.flushL0ToR2())!.id;
      },
    }))!;
    expect(result.status).toBe("compacted");
    expect(result.swapAttempts).toBe(2);
    expect(result.inputs.map((s) => s.id).sort()).toEqual([...l0Before].sort());

    const after = await resolved(store);
    expect(after.root.l0.map((s) => s.id)).toEqual([lateSegment]);
    expect(after.root.flushedSeq).toBe(20);
    expect(after.segments.byLevel.get(1)!.map((s) => s.id)).toEqual(result.outputs.map((s) => s.id));
    const titles = new Map(await bootstrapTitles(store));
    expect(titles.size).toBe(19);
    expect(titles.get("i-late")).toBe("written during compaction");
    expect(titles.get("i-0-0")).toBe("patched during compaction");

    // The owner picks the new layout up at its next consolidation (its etag is stale).
    await seq.commitBatch(entry(uniqueTag("r"), [patch("i-1-1", { title: "after compaction" })]));
    await seq.flushL0ToR2();
    expect(seq.manifestV2!.l0).toHaveLength(2);
    expect(seq.manifestV2!.levels).toBe(after.root.levels);
    expect(new Map(await bootstrapTitles(store)).get("i-1-1")).toBe("after compaction");

    // Two compactions racing for the same l0: the loser aborts and cleans up after itself.
    const keysBefore = () => store.keys().filter((k) => k.includes("/segments/") || k.includes("/manifests/")).length;
    let winner: Awaited<ReturnType<typeof compactLeveledOnce>> = null;
    const loser = (await compactLeveledOnce({
      store,
      prefix: PREFIX,
      schema,
      codec,
      force: true,
      beforeSwap: async (attempt) => {
        if (attempt === 1) winner = await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, force: true });
      },
    }))!;
    expect(winner!.status).toBe("compacted");
    expect(loser.status).toBe("aborted");
    expect(loser.outputs).toEqual([]);
    const end = await resolved(store);
    expect(end.root.l0).toEqual([]);
    expect(keysBefore()).toBe(end.segments.all.length + 1);
    expect((await sweepOrphans(store, PREFIX, { graceMs: 0 })).deleted).toEqual([]);
    expect(new Map(await bootstrapTitles(store)).size).toBe(19);
  });

  test("EdgeSegmentReader reloads the manifest once when a compaction deleted a segment it was about to read", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    for (let round = 0; round < 3; round++) {
      await seq.commitBatch(entry(uniqueTag("e"), Array.from({ length: 8 }, (_, i) => put(`i-${round}-${i}`, { title: `r${round} ${i}`, votes: i, teamId: "eng" }, ["team:a"]))));
      await seq.flushL0ToR2();
    }
    const staleManifest = await (await store.get(`${PREFIX}/manifest.json`))!.text();
    await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, force: true });
    for (const s of (JSON.parse(staleManifest) as ManifestV2).l0) {
      expect(await store.head(segmentObjectKey(PREFIX, s.id))).toBeNull();
    }

    // A reader that got the manifest just before the swap.
    let manifestReads = 0;
    const racing: R2BucketLike = {
      async get(key, options) {
        if (key.endsWith("/manifest.json") && manifestReads++ === 0) {
          return { key, size: staleManifest.length, arrayBuffer: async () => new TextEncoder().encode(staleManifest).buffer as ArrayBuffer, text: async () => staleManifest };
        }
        return store.get(key, options);
      },
      put: (k, v) => store.put(k, v),
      delete: (k) => store.delete(k),
    };
    const reader = new EdgeSegmentReader(racing, codec);
    const boot = await reader.readBootstrap("ws", ["team:a"]);
    expect(boot.rows).toHaveLength(24);
    expect(reader.manifestReloads).toBe(1);
    expect(manifestReads).toBe(2);

    manifestReads = 0;
    const partial = await new EdgeSegmentReader(racing, codec).readPartial({ workspaceId: "ws", model: "Issue", indexName: "teamId", keyValue: "eng", syncGroups: ["team:a"] });
    expect(partial.rows).toHaveLength(24);
    manifestReads = 0;
    const query = await new EdgeSegmentReader(racing, codec).readQuery({ workspaceId: "ws", model: "Issue", syncGroups: ["team:a"] });
    expect(query.rows).toHaveLength(24);

    // No race: one manifest read, no reload.
    const calm = new EdgeSegmentReader(store, codec);
    expect((await calm.readBootstrap("ws", ["team:a"])).rows).toHaveLength(24);
    expect(calm.manifestReloads).toBe(0);
    // A segment that is simply gone (still listed after a reload) is skipped, as before.
    const { segments } = await resolved(store);
    await store.delete(segmentObjectKey(PREFIX, segments.all[0]!.id));
    const gone = new EdgeSegmentReader(store, codec);
    expect((await gone.readBootstrap("ws", ["team:a"])).rows).toHaveLength(0);
    expect(gone.manifestReloads).toBe(0);
  });

  test("a read-through sequencer follows a compaction that ran outside it", async () => {
    const wasmCodec = createWasmSegmentCodec(await loadSyncbaseWasm(), { blockSize: 512 });
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const make = () => v2Sequencer(store, sql, { segmentCodec: wasmCodec });
    const writer = make();
    for (let round = 0; round < 4; round++) {
      await writer.commitBatch(entry(uniqueTag("w"), Array.from({ length: 40 }, (_, i) => put(`i-${round}-${pad(i)}`, { title: `r${round} ${i}`, votes: i }, ["team:a"]))));
      await writer.flushL0ToR2();
    }
    // A cold owner that knows the pre-compaction manifest.
    const owner = make();
    await owner.ensureInitialized();
    expect(owner.manifest.segments).toHaveLength(4);
    expect(owner.loadedRowCount).toBe(0);

    // Out-of-band compaction: 4 l0 segments become L1, split small, then partly pushed to L2.
    const options = { maxSegmentBytes: 2048, l0FanIn: 4, levelSizeMultiplier: 2 };
    const steps = await compactLeveled({ store, prefix: PREFIX, schema, codec: wasmCodec, options });
    expect(steps.length).toBeGreaterThan(1);
    const layout = await resolved(store);
    expect(layout.segments.byLevel.get(2)!.length).toBeGreaterThan(0);
    expectLeveled(layout.segments.byLevel, options.maxSegmentBytes);

    // The owner's segments are gone: the point lookup 404s, reloads the manifest, and retries.
    const res = await owner.commitBatch(entry(uniqueTag("w"), [patch("i-2-0007", { votes: 77 })]));
    expect(res.rejected).toEqual([]);
    expect(owner.manifest.segments.map((s) => s.id).sort()).toEqual(layout.segments.all.map((s) => s.id).sort());
    const row = await owner.getAuthoritativeRow("Issue", "i-2-0007");
    expect(row!.fields.title).toMatchObject({ value: "r2 7" });
    expect(row!.fields.votes).toMatchObject({ value: 77 });

    // A point lookup checks l0 plus at most one segment per level.
    const source = owner.rowSource!;
    const levels = layout.segments.byLevel.size;
    const beforeLookups = source.stats.segmentLookups;
    expect(await owner.getAuthoritativeRow("Issue", "i-0-0031")).not.toBeNull();
    expect(source.stats.segmentLookups - beforeLookups).toBeLessThanOrEqual(layout.root.l0.length + levels);
    expect(source.stats.segmentLookups - beforeLookups).toBeGreaterThan(0);
    expect(await owner.getAuthoritativeRow("Issue", "nope")).toBeNull();
    // Idempotency survived the merges (`__sb_dedup` rows moved down with the data).
    const replay = await owner.commitBatch({ userId: "alice", syncGroups: ["team:a"], mutations: [{ localSeq: 1, clientEventId: res.events[0]!.clientEventId!, op: patch("i-2-0007", { votes: 1 }) }] });
    expect(replay.events).toEqual([]);
    expect(replay.rejected).toEqual([]);
  });

  test("past the segment threshold, levels become a per-level map and untouched levels keep their object", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    const options = { maxSegmentBytes: 1024, l0FanIn: 2, levelSizeMultiplier: 2, perLevelManifestThresholdSegments: 3 };
    for (let round = 0; round < 4; round++) {
      await seq.commitBatch(entry(uniqueTag("m"), Array.from({ length: 30 }, (_, i) => put(`i-${pad(round * 30 + i)}`, { title: `row ${round}-${i} ${"x".repeat(50)}`, votes: i }, ["team:a"]))));
      await seq.flushL0ToR2();
      await seq.compactLeveled(options);
    }
    const { root, segments } = await resolved(store);
    expect(root.levels !== null && typeof root.levels === "object").toBe(true);
    const map = root.levels as Record<number, string>;
    expect(Object.keys(map).map(Number).sort()).toEqual(Array.from(segments.byLevel.keys()).sort());
    expect(segments.byLevel.size).toBeGreaterThanOrEqual(2);
    for (const [level, key] of Object.entries(map)) {
      const body = JSON.parse(await (await store.get(key))!.text());
      expect(body.level).toBe(Number(level));
      expect(body.segments.every((s: SegmentMeta) => s.level === Number(level))).toBe(true);
    }
    expectLeveled(segments.byLevel, options.maxSegmentBytes);
    expect((await bootstrapTitles(store)).length).toBe(120);
    expect(store.keys().filter((k) => k.includes("/manifests/")).sort()).toEqual(Object.values(map).sort());

    // An l0 compaction rewrites L1's list only; the deeper level's object is reused.
    const deepest = Math.max(...Object.keys(map).map(Number));
    await seq.commitBatch(entry(uniqueTag("m"), [patch("i-0000", { title: "touch a" })]));
    await seq.flushL0ToR2();
    const step = (await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, force: true, options: { ...options, levelSizeMultiplier: 1024 } }))!;
    expect(step.targetLevel).toBe(1);
    const next = (await resolved(store)).root.levels as Record<number, string>;
    expect(next[1]).not.toBe(map[1]);
    expect(next[deepest]).toBe(map[deepest]!);
    expect(new Map(await bootstrapTitles(store)).get("i-0000")).toBe("touch a");
    // The sequencer and a fresh reader both resolve the map.
    await seq.refreshManifest();
    expect(seq.manifest.segments.length).toBe((await resolved(store)).segments.all.length);
  });

  test("the orphan sweeper removes unreferenced segments and manifests, and never packs or seal files", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    for (let round = 0; round < 3; round++) {
      await seq.commitBatch(entry(uniqueTag("o"), [put(`i-${round}`, { title: `t${round}`, votes: 1 }, ["team:a"])]));
      await seq.flushL0ToR2();
    }
    await seq.compactLeveled({ force: true });
    await seq.commitBatch(entry(uniqueTag("o"), [put("i-9", { title: "t9", votes: 1 }, ["team:a"])]));
    await seq.flushL0ToR2();
    const referencedBefore = store.keys().sort();
    const packs = store.keys().filter((k) => k.includes("/packs/"));
    expect(packs).toHaveLength(4);

    // Debris: outputs of a crashed compaction, a stale levels manifest, a 0-byte seal, an unknown pack.
    const orphanSeg = `${PREFIX}/segments/seg-l1-crashed-0000.sbseg`;
    const orphanManifest = `${PREFIX}/manifests/crashed.json`;
    const seal = `${PREFIX}/segments/0000000007.sbwal`;
    const strayPack = `${PREFIX}/packs/00000000000000009999-00000000000000009000.sbpack`;
    await store.put(orphanSeg, "garbage");
    await store.put(orphanManifest, "{}");
    await store.put(seal, new Uint8Array(0));
    await store.put(strayPack, "not referenced by anything, kept forever");
    await store.put("workspaces/other/segments/seg-x.sbseg", "another workspace");

    // Inside the grace period nothing is deleted: the objects may belong to a swap in flight.
    expect((await sweepOrphans(store, PREFIX)).deleted).toEqual([]);
    // An owner of an epoch the manifest has moved past deletes nothing either.
    const rootEpoch = (JSON.parse(await (await store.get(`${PREFIX}/manifest.json`))!.text()) as { epoch?: number }).epoch ?? 0;
    expect((await sweepOrphans(store, PREFIX, { graceMs: 0, ownerEpoch: rootEpoch - 1 })).deleted).toEqual([]);
    expect((await sweepOrphans(store, PREFIX, { graceMs: 60_000 })).deleted).toEqual([]);
    // Old enough (or no grace): only the two orphans go.
    const swept = await sweepOrphans(store, PREFIX, { graceMs: 60_000, nowMs: Date.now() + 120_000 });
    expect(swept.deleted.sort()).toEqual([orphanManifest, orphanSeg].sort());
    expect(store.keys().sort()).toEqual([...referencedBefore, seal, strayPack, "workspaces/other/segments/seg-x.sbseg"].sort());
    expect(store.keys().filter((k) => k.includes("/packs/")).sort()).toEqual([...packs, strayPack].sort());
    expect((await sweepOrphans(store, PREFIX, { graceMs: 0 })).deleted).toEqual([]);
    expect((await bootstrapTitles(store)).length).toBe(4);
    // Without a manifest nothing is known to be an orphan.
    expect((await sweepOrphans(store, "workspaces/other", { graceMs: 0 })).deleted).toEqual([]);
  });

  test("a compaction with outdated segments migrates the whole workspace into one level", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const v1 = v2Sequencer(store, sql);
    for (let round = 0; round < 3; round++) {
      await v1.commitBatch(entry(uniqueTag("g"), Array.from({ length: 10 }, (_, i) => put(`i-${round}-${i}`, { title: `old ${round}-${i}`, votes: i }, ["team:a"]))));
      await v1.flushL0ToR2();
      if (round === 0) await v1.compactLeveled({ force: true });
    }
    const before = await resolved(store);
    const l1Before = before.segments.byLevel.get(1)!;
    // One user-row L1 segment plus one dedup-only L1 segment.
    expect(l1Before.filter((s) => !isSystemModel(s.minKey!.model))).toHaveLength(1);
    expect(before.root.l0).toHaveLength(2);

    // v2 renames the model: key ranges of the old segments say nothing about the new keys.
    const renamed = defineMigration({
      fromVersion: 1,
      toVersion: 2,
      up: (row, key) => ({ key: { model: "Issue", id: `v2-${key.id}` }, row }),
    });
    // Below the fan-in and not forced: the outdated segments alone make it due.
    const step = (await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, schemaVersion: 2, migrations: [renamed] }))!;
    expect(step.status).toBe("compacted");
    expect(step.inputs).toHaveLength(l1Before.length + 2);
    const after = await resolved(store);
    expect(after.root.schemaVersion).toBe(2);
    expect(after.root.l0).toEqual([]);
    expect(after.segments.all.every((s) => s.schemaVersion === 2 && s.level === 1)).toBe(true);
    const ids = (await bootstrapTitles(store)).map(([id]) => id);
    expect(ids).toHaveLength(30);
    expect(ids.every((id) => id.startsWith("v2-"))).toBe(true);
    expect(await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, schemaVersion: 2, migrations: [renamed] })).toBeNull();
  });

  test("compaction expires dedup rows, and the legacy compactor still works against a v2 sequencer", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const seq = v2Sequencer(store, sql);
    await seq.commitBatch(entry("dedup-a", [put("i-1", { title: "one", votes: 1 }, ["team:a"])]));
    await seq.flushL0ToR2();
    await seq.commitBatch(entry("dedup-b", [put("i-2", { title: "two", votes: 2 }, ["team:a"])]));
    await seq.flushL0ToR2();
    const first = (await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, force: true, options: { dedupRetention: { beforeSeq: 1 } } }))!;
    const rows = (await Promise.all(first.outputs.map((s) => segmentRows(store, s)))).flat();
    expect(rows.filter((r) => r.key.model === "__sb_dedup").map((r) => r.key.id)).toEqual(["dedup-b-0"]);
    await seq.refreshManifest();

    // `compactWorkspaceR2` still works against a v2 sequencer: it swaps through `commitCompaction`.
    await seq.commitBatch(entry("dedup-c", [put("i-3", { title: "three", votes: 3 }, ["team:a"])]));
    await seq.flushL0ToR2();
    const legacy = await compactWorkspaceR2({ workspaceId: "ws", schema, r2: store, sequencer: seq, codec });
    expect(legacy!.level).toBe(1);
    const { root, segments } = await resolved(store);
    expect(root.l0).toEqual([]);
    expect(segments.all.map((s) => s.id)).toEqual([legacy!.id]);
    expect(store.keys().filter((k) => k.includes("/manifests/"))).toEqual([root.levels as string]);
    expect((await bootstrapTitles(store)).map(([id]) => id)).toEqual(["i-1", "i-2", "i-3"]);
    expect((await sweepOrphans(store, PREFIX, { graceMs: 0 })).deleted).toEqual([]);
  });
});
