import { segmentFooterLoc } from "../src/row-source.ts";
import { mergeRowStates } from "../src/row-merge.ts";
import { describe, expect, onTestFinished, test } from "bun:test";
import {
  MigrationRegistry,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  defineMigration,
  isRowDeleted,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  CHECKPOINT_BUCKETS,
  DEFAULT_CHECKPOINT_LIFETIME_MS,
  EdgeSegmentReader,
  MAX_SEQ_CHECKPOINTS,
  type ManifestV2,
  MemoryObjectStore,
  MemorySegmentBlockCache,
  ObjectManifestStore,
  type ObjectStoreLike,
  type R2BucketLike,
  type RangeReadableSegmentCodec,
  type SegmentMeta,
  WorkspaceSequencer,
  isSystemModel,
  cmpRowKeys,
  cmpRowKeysBytewise,
  checkpointObjectKey,
  compactIndexOnce,
  createCheckpoint,
  loadCheckpoint,
  manifestObjectKeys,
  readCheckpoint,
  releaseCheckpoint,
  type CompactLeveledParams,
  compactLeveled as compactLeveledPinned,
  compactWorkspaceR2,
  compactLeveledOnce as compactLeveledOncePinned,
  createWasmSegmentCodec,
  encodeDedupRow,
  listPacksAfter,
  orphanKindOf,
  parseManifestV2,
  recordSeqCheckpoint,
  resolveAllSegments,
  retainedTombstoneWatermark,
  rowKeyBounds,
  segmentObjectKey,
  serializeManifestV2,
  sweepOrphans,
  writeLevelsManifest,
  DEFAULT_READ_AHEAD_BYTES,
  readAheadWindows,
  emptyManifestIndex,
} from "../src/index.ts";
import { bunSqlite, del, entry, pad, patch, put, schema, sortRows, uniqueTag } from "./phase3-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const codec = createWasmSegmentCodec(await loadSyncbaseWasm());
const PREFIX = "workspaces/ws";

// The tests of the compaction mechanics assert the exact objects a step
// leaves, so replaced objects go at once. The checkpoints that keep them by
// default are covered by "compaction checkpoints" at the end of this file.
const eager = <P extends CompactLeveledParams>(p: P): P => ({ ...p, options: { checkpointLifetimeMs: 0, ...p.options } });
const compactLeveledOnce = (p: CompactLeveledParams) => compactLeveledOncePinned(eager(p));
const compactLeveled = (p: CompactLeveledParams & { maxRounds?: number }) => compactLeveledPinned(eager(p));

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
    checkpointLifetimeMs: 0,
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
    const maxSegmentBytes = 2560;
    const seq = v2Sequencer(store, bunSqlite(), {
      autoCompaction: { maxSegmentBytes, l0FanIn: 3, levelSizeMultiplier: 2 },
    });
    const expected = new Map<string, string>();
    const metrics: string[] = [];
    let n = 0;
    const rounds = 12;
    for (let round = 0; round < rounds; round++) {
      const ops = Array.from({ length: 20 }, (_, i) => {
        // Spread writes over the key space, and rewrite older rows too.
        const id = rid(`i-${pad((n * 37) % 250)}`);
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
    expect(root.formatVersion).toBe(3);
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
    // ...and the index levels object of the search index.
    expect(store.keys().filter((k) => k.includes("/manifests/")).sort()).toEqual([root.levels as string, root.index.levels as string].sort());
    expect((await listPacksAfter(store, PREFIX, 0)).length).toBe(rounds);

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
      entry(uniqueTag("b"), Array.from({ length: 130 }, (_, i) => put(rid(`${String.fromCharCode(97 + (i % 26))}-${pad(i)}`), { title: `base ${i} ${"x".repeat(60)}`, votes: i }, ["team:a"]))),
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
      await seq.commitBatch(entry(uniqueTag("b"), [put(rid(`m-new-${round}`), { title: `new ${round}`, votes: 1 }, ["team:a"]), patch(rid("m-0012"), { title: `patched ${round}` })]));
      await seq.flushL0ToR2();
    }
    const touchedRange = { min: { model: "Issue", id: rid("m-0012") }, max: { model: "Issue", id: rid("m-new-1") } };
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
    expect(titles.get(rid("m-0012"))).toBe("patched 1");
    expect(titles.get(rid("m-new-0"))).toBe("new 0");
    // Nothing due now.
    expect(await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, options })).toBeNull();
  });

  test("tombstones are kept by merges above the bottom level and pruned at the bottom", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    await seq.commitBatch(
      entry(uniqueTag("t"), [
        put(rid("doomed"), { title: "old copy that must never come back", votes: 1 }, ["team:a"]),
        put(rid("keeper"), { title: "stays", votes: 2 }, ["team:a"]),
        put(rid("zebra"), { title: "far away", votes: 3 }, ["team:a"]),
      ]),
    );
    await seq.flushL0ToR2();
    await seq.commitBatch(entry(uniqueTag("t"), [del(rid("doomed")), put(rid("lonely"), { title: "deleted with nothing below", votes: 1 }, ["team:a"])]));
    await seq.commitBatch(entry(uniqueTag("t"), [del(rid("lonely"))]));
    await seq.flushL0ToR2();
    const [oldSeg, tombSeg] = seq.manifestV2!.l0;
    const headSeq = seq.manifest.headSeq;

    // Arrange the levels by hand: the old copy sits two levels down (L2), the
    // tombstone is still in l0, and "lonely" was only ever written in l0 (its key
    // sorts after seg-l2-old's range and before seg-l2-zebra's).
    const oldRows = (await segmentRows(store, oldSeg!)).filter((r) => r.key.id !== rid("zebra"));
    const zebraRows = (await segmentRows(store, oldSeg!)).filter((r) => r.key.id === rid("zebra"));
    const putSeg = async (id: string, level: number, rows: typeof oldRows): Promise<SegmentMeta> => {
      const bytes = codec.buildSegment(schema, rows, id, level, 1);
      await store.put(segmentObjectKey(PREFIX, id), bytes);
      return { id, level, minSeq: 1, maxSeq: 3, byteSize: bytes.byteLength, rowCount: rows.length, syncGroups: ["team:a"], schemaVersion: 1, footer: segmentFooterLoc(bytes), ...rowKeyBounds(rows)! };
    };
    const l2a = await putSeg("seg-l2-old", 2, oldRows);
    const l2z = await putSeg("seg-l2-zebra", 2, zebraRows);
    const manifests = new ObjectManifestStore(store, PREFIX);
    const cur = (await manifests.load())!;
    const levelsKey = await writeLevelsManifest(store, PREFIX, [l2a, l2z]);
    await manifests.swap(cur.etag, { ...cur.manifest, l0: [tombSeg!], levels: levelsKey });
    await store.delete(segmentObjectKey(PREFIX, oldSeg!.id));
    expect(new Map(await bootstrapTitles(store)).has(rid("doomed"))).toBe(false);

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
    expect(l1Rows.filter((r) => isRowDeleted(r.row)).map((r) => r.key.id).sort()).toEqual([rid("doomed")]);
    expect(l1Rows.filter((r) => !isSystemModel(r.key.model)).map((r) => r.key.id)).toEqual([rid("doomed")]);
    expect(toL1.manifest.tombstoneWatermark).toBe(headSeq);
    expect(new Map(await bootstrapTitles(store)).has(rid("doomed"))).toBe(false);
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
    expect(allRows.map((r) => r.key.id).sort()).toEqual([rid("keeper"), rid("zebra")]);
    expect(allRows.some((r) => isRowDeleted(r.row))).toBe(false);
    expectLeveled(final.segments.byLevel, 64);
    expect(await bootstrapTitles(store)).toEqual([
      [rid("keeper"), "stays"],
      [rid("zebra"), "far away"],
    ]);

    // Below the watermark nothing is pruned even at the bottom.
    const store2 = new MemoryObjectStore();
    const seq2 = v2Sequencer(store2, bunSqlite());
    await seq2.commitBatch(entry(uniqueTag("t"), [put(rid("x"), { title: "x", votes: 1 }, ["team:a"])]));
    await seq2.commitBatch(entry(uniqueTag("t"), [del(rid("x"))]));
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
      await seq.commitBatch(entry(uniqueTag("r"), Array.from({ length: 6 }, (_, i) => put(rid(`i-${round}-${i}`), { title: `r${round} ${i}`, votes: i }, ["team:a"]))));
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
        await seq.commitBatch(entry(uniqueTag("r"), [put(rid("i-late"), { title: "written during compaction", votes: 1 }, ["team:a"]), patch(rid("i-0-0"), { title: "patched during compaction" })]));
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
    expect(titles.get(rid("i-late"))).toBe("written during compaction");
    expect(titles.get(rid("i-0-0"))).toBe("patched during compaction");

    // The owner picks the new layout up at its next consolidation (its etag is stale).
    await seq.commitBatch(entry(uniqueTag("r"), [patch(rid("i-1-1"), { title: "after compaction" })]));
    await seq.flushL0ToR2();
    expect(seq.manifestV2!.l0).toHaveLength(2);
    expect(seq.manifestV2!.levels).toBe(after.root.levels);
    expect(new Map(await bootstrapTitles(store)).get(rid("i-1-1"))).toBe("after compaction");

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
      await seq.commitBatch(entry(uniqueTag("e"), Array.from({ length: 8 }, (_, i) => put(rid(`i-${round}-${i}`), { title: `r${round} ${i}`, votes: i, teamId: "eng" }, ["team:a"]))));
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
    const partial = await new EdgeSegmentReader(racing, codec).readPartial({ workspaceId: "ws", model: "Issue", indexName: "teamId", keyValue: "eng", syncGroups: ["team:a"], schema });
    expect(partial.rows).toHaveLength(24);
    manifestReads = 0;
    const query = await new EdgeSegmentReader(racing, codec).readDeclarativeQuery({ workspaceId: "ws", schema, spec: { model: "Issue" }, syncGroups: ["team:a"] });
    expect(query.hits).toHaveLength(24);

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
      await writer.commitBatch(entry(uniqueTag("w"), Array.from({ length: 40 }, (_, i) => put(rid(`i-${round}-${pad(i)}`), { title: `r${round} ${i}`, votes: i }, ["team:a"]))));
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
    const res = await owner.commitBatch(entry(uniqueTag("w"), [patch(rid("i-2-0007"), { votes: 77 })]));
    expect(res.rejected).toEqual([]);
    expect(owner.manifest.segments.map((s) => s.id).sort()).toEqual(layout.segments.all.map((s) => s.id).sort());
    const row = await owner.getAuthoritativeRow("Issue", rid("i-2-0007"));
    expect(row!.fields.title).toMatchObject({ value: "r2 7" });
    expect(row!.fields.votes).toMatchObject({ value: 77 });

    // A point lookup checks l0 plus at most one segment per level.
    const source = owner.rowSource!;
    const levels = layout.segments.byLevel.size;
    const beforeLookups = source.stats.segmentLookups;
    expect(await owner.getAuthoritativeRow("Issue", rid("i-0-0031"))).not.toBeNull();
    expect(source.stats.segmentLookups - beforeLookups).toBeLessThanOrEqual(layout.root.l0.length + levels);
    expect(source.stats.segmentLookups - beforeLookups).toBeGreaterThan(0);
    expect(await owner.getAuthoritativeRow("Issue", "nope")).toBeNull();
    // Idempotency survived the merges (`__sb_dedup` rows moved down with the data).
    const replay = await owner.commitBatch({ userId: "alice", syncGroups: ["team:a"], mutations: [{ localSeq: 1, clientEventId: res.events[0]!.clientEventId!, op: patch(rid("i-2-0007"), { votes: 1 }) }] });
    expect(replay.events).toEqual([]);
    expect(replay.rejected).toEqual([]);
  });

  test("past the segment threshold, levels become a per-level map and untouched levels keep their object", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    const options = { maxSegmentBytes: 1024, l0FanIn: 2, levelSizeMultiplier: 2, perLevelManifestThresholdSegments: 3 };
    for (let round = 0; round < 4; round++) {
      await seq.commitBatch(entry(uniqueTag("m"), Array.from({ length: 30 }, (_, i) => put(rid(`i-${pad(round * 30 + i)}`), { title: `row ${round}-${i} ${"x".repeat(50)}`, votes: i }, ["team:a"]))));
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
    await seq.commitBatch(entry(uniqueTag("m"), [patch(rid("i-0000"), { title: "touch a" })]));
    await seq.flushL0ToR2();
    const step = (await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, force: true, options: { ...options, levelSizeMultiplier: 1024 } }))!;
    expect(step.targetLevel).toBe(1);
    const next = (await resolved(store)).root.levels as Record<number, string>;
    expect(next[1]).not.toBe(map[1]);
    expect(next[deepest]).toBe(map[deepest]!);
    expect(new Map(await bootstrapTitles(store)).get(rid("i-0000"))).toBe("touch a");
    // The sequencer and a fresh reader both resolve the map.
    await seq.refreshManifest();
    expect(seq.manifest.segments.length).toBe((await resolved(store)).segments.all.length);
  });

  test("the orphan sweeper removes unreferenced segments and manifests, and never packs or seal files", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    for (let round = 0; round < 3; round++) {
      await seq.commitBatch(entry(uniqueTag("o"), [put(rid(`i-${round}`), { title: `t${round}`, votes: 1 }, ["team:a"])]));
      await seq.flushL0ToR2();
    }
    await seq.compactLeveled({ force: true });
    await seq.commitBatch(entry(uniqueTag("o"), [put(rid("i-9"), { title: "t9", votes: 1 }, ["team:a"])]));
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

  test("the orphan sweeper: a dry run reports and deletes nothing, and each kind goes by its own grace or not at all", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    for (let round = 0; round < 3; round++) {
      await seq.commitBatch(entry(uniqueTag("k"), [put(rid(`i-${round}`), { title: `t${round}`, votes: 1 }, ["team:a"])]));
      await seq.flushL0ToR2();
    }
    await seq.compactLeveled({ force: true });
    const referenced = store.keys().sort();
    expect(referenced.some((k) => k.startsWith(`${PREFIX}/manifests/`))).toBe(true);

    const orphanSeg = `${PREFIX}/segments/seg-l1-crashed-0000.sbseg`;
    const orphanLevels = `${PREFIX}/manifests/0crashed00-abcdef.json`;
    const orphanIndexFile = `${PREFIX}/index/idx-t1-crashed-0000.sbidx`;
    const orphanIndexLevels = `${PREFIX}/manifests/idx-0crashed00-abcdef.json`;
    const debris = [orphanSeg, orphanLevels, orphanIndexFile, orphanIndexLevels];
    for (const key of debris) await store.put(key, "debris");
    expect(debris.map((key) => orphanKindOf(PREFIX, key))).toEqual(["segments", "manifests", "index", "index"]);
    expect(orphanKindOf(PREFIX, `${PREFIX}/packs/x.sbpack`)).toBeNull();
    expect(orphanKindOf(PREFIX, `workspaces/other/segments/x.sbseg`)).toBeNull();
    const all = [...referenced, ...debris].sort();

    // A dry run names all four, by kind, and the store is as it was.
    const dry = await sweepOrphans(store, PREFIX, { graceMs: 0, dryRun: true });
    expect(dry.deleted).toEqual([]);
    expect(dry.wouldDelete.slice().sort()).toEqual(debris.slice().sort());
    expect(dry.byKind).toEqual({
      segments: { deleted: [], wouldDelete: [orphanSeg] },
      manifests: { deleted: [], wouldDelete: [orphanLevels] },
      index: { deleted: [], wouldDelete: [orphanIndexFile, orphanIndexLevels] },
    });
    expect(store.keys().sort()).toEqual(all);

    // One hour later: segments go after a minute, levels manifests need two hours, the index is
    // only reported and `false` would not even list it.
    const nowMs = Date.now() + 3_600_000;
    const mixed = await sweepOrphans(store, PREFIX, {
      nowMs,
      graceMs: 60_000,
      kinds: { manifests: { graceMs: 2 * 3_600_000 }, index: { dryRun: true } },
    });
    expect(mixed.byKind).toEqual({
      segments: { deleted: [orphanSeg], wouldDelete: [] },
      manifests: { deleted: [], wouldDelete: [] },
      index: { deleted: [], wouldDelete: [orphanIndexFile, orphanIndexLevels] },
    });
    expect(mixed.deleted).toEqual([orphanSeg]);
    expect(store.keys().sort()).toEqual(all.filter((k) => k !== orphanSeg));

    const listed: string[] = [];
    const spy: ObjectStoreLike = {
      get: (key, o) => store.get(key, o),
      put: (key, body, o) => store.put(key, body, o),
      delete: (keys) => store.delete(keys),
      list: (o) => {
        listed.push(o.prefix);
        return store.list(o);
      },
    };
    const onlyLevels = await sweepOrphans(spy, PREFIX, { graceMs: 0, kinds: { segments: false, index: false } });
    expect(onlyLevels.deleted).toEqual([orphanLevels]);
    expect(listed).toEqual([`${PREFIX}/txstate/`, `${PREFIX}/manifests/`]);
    // The index levels object lives under `manifests/` and is not a levels manifest: it is still there.
    expect(store.keys().sort()).toEqual([...referenced, orphanIndexFile, orphanIndexLevels].sort());

    const onlyIndex = await sweepOrphans(store, PREFIX, { graceMs: 0, kinds: { segments: false, manifests: false } });
    expect(onlyIndex.deleted.slice().sort()).toEqual([orphanIndexFile, orphanIndexLevels].sort());
    expect(store.keys().sort()).toEqual(referenced);
    expect((await bootstrapTitles(store)).length).toBe(3);
  });

  test("a migration that rekeys every row rewrites the outdated segments in one step", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const v1 = v2Sequencer(store, sql);
    for (let round = 0; round < 3; round++) {
      await v1.commitBatch(entry(uniqueTag("g"), Array.from({ length: 10 }, (_, i) => put(rid(`i-${round}-${i}`), { title: `old ${round}-${i}`, votes: i }, ["team:a"]))));
      await v1.flushL0ToR2();
      if (round === 0) await v1.compactLeveled({ force: true });
    }
    const before = await resolved(store);
    const l1Before = before.segments.byLevel.get(1)!;
    // One user-row L1 segment plus one dedup-only L1 segment.
    expect(l1Before.filter((s) => !isSystemModel(s.minKey!.model))).toHaveLength(1);
    expect(before.root.l0).toHaveLength(2);

    // v2 rekeys every row: key ranges of the old segments say nothing about the new keys.
    const renamed = defineMigration({
      fromVersion: 1,
      toVersion: 2,
      up: (row, key) => ({ key: { model: "Issue", id: rid(`v2-${key.id}`) }, row }),
    });
    // Below the fan-in and not forced: the outdated segments alone make it due.
    const step = (await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, schemaVersion: 2, migrations: [renamed] }))!;
    expect(step.status).toBe("compacted");
    expect(step.migration).toBe(true);
    expect(step.inputs).toHaveLength(l1Before.length + 2);
    const after = await resolved(store);
    expect(after.root.schemaVersion).toBe(2);
    expect(after.segments.all.every((s) => s.schemaVersion === 2)).toBe(true);
    // `__sb_dedup` rows keep their key, so they stay in the level they were in;
    // every rekeyed row was merged into the deepest level.
    expect(after.root.l0).toHaveLength(2);
    expect(after.root.l0.every((s) => isSystemModel(s.minKey!.model) && s.level === 0)).toBe(true);
    const userSegments = after.segments.all.filter((s) => !isSystemModel(s.minKey!.model));
    expect(userSegments.every((s) => s.level === 1)).toBe(true);
    expect(userSegments.reduce((n, s) => n + s.rowCount, 0)).toBe(30);
    expectLeveled(after.segments.byLevel, 16 * 1024 * 1024);
    const ids = (await bootstrapTitles(store)).map(([id]) => id);
    const rekeyed = Array.from({ length: 30 }, (_, i) => rid(`v2-${rid(`i-${Math.floor(i / 10)}-${i % 10}`)}`));
    expect(ids.sort()).toEqual(rekeyed.sort());
    // Nothing but the referenced segments is left: the sorted runs are gone.
    const live = after.segments.all.map((s) => segmentObjectKey(PREFIX, s.id)).sort();
    expect(store.keys().filter((k) => k.includes("/segments/")).sort()).toEqual(live);
    expect(await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, schemaVersion: 2, migrations: [renamed] })).toBeNull();
  });

  test("compaction expires dedup rows, and the legacy compactor still works against a v2 sequencer", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const seq = v2Sequencer(store, sql);
    await seq.commitBatch(entry("dedup-a", [put(rid("i-1"), { title: "one", votes: 1 }, ["team:a"])]));
    await seq.flushL0ToR2();
    await seq.commitBatch(entry("dedup-b", [put(rid("i-2"), { title: "two", votes: 2 }, ["team:a"])]));
    await seq.flushL0ToR2();
    const first = (await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, force: true, options: { dedupRetention: { beforeSeq: 1 } } }))!;
    const rows = (await Promise.all(first.outputs.map((s) => segmentRows(store, s)))).flat();
    expect(rows.filter((r) => r.key.model === "__sb_dedup").map((r) => r.key.id)).toEqual(["dedup-b-0"]);
    await seq.refreshManifest();

    // `compactWorkspaceR2` still works against a v2 sequencer: it swaps through `commitCompaction`.
    await seq.commitBatch(entry("dedup-c", [put(rid("i-3"), { title: "three", votes: 3 }, ["team:a"])]));
    await seq.flushL0ToR2();
    const legacy = await compactWorkspaceR2({ workspaceId: "ws", schema, r2: store, sequencer: seq, codec });
    expect(legacy!.level).toBe(1);
    const { root, segments } = await resolved(store);
    expect(root.l0).toEqual([]);
    expect(segments.all.map((s) => s.id)).toEqual([legacy!.id]);
    expect(store.keys().filter((k) => k.includes("/manifests/"))).toEqual([root.levels as string]);
    expect((await bootstrapTitles(store)).map(([id]) => id)).toEqual([rid("i-1"), rid("i-2"), rid("i-3")]);
    expect((await sweepOrphans(store, PREFIX, { graceMs: 0 })).deleted).toEqual([]);
  });
});

// -----------------------------------------------------------------------------
// Block-streaming merge, per-segment migration, tombstone retention
// -----------------------------------------------------------------------------

type TestRow = { key: RowKey; row: RowState };

const streamSchema: SchemaDescriptor = {
  models: Object.fromEntries(
    ["Draft", "Issue", "Ticket"].map((name) => [
      name,
      {
        name,
        loadStrategy: "instant" as const,
        fields: [
          { name: "title", fieldType: "string" as const, indexed: false, lazy: false },
          { name: "votes", fieldType: "number" as const, indexed: false, lazy: false },
          { name: "teamId", fieldType: "string" as const, indexed: true, lazy: false },
          { name: "estimate", fieldType: "number" as const, indexed: false, lazy: false },
          { name: "notes", fieldType: "crdt" as const, indexed: false, lazy: false },
        ],
        indexes: [],
        allowedSyncGroupPrefixes: ["team:"],
      },
    ]),
  ),
};

function rng(seed: number): () => number {
  let s = seed >>> 0;
  return () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return s / 0x100000000;
  };
}

/** One layer of random partial row states: some fields, CRDT updates, tombstones, plus dedup rows. */
function randomLayer(rand: () => number, opts: { ids: number; pick: number; seqBase: number; models: string[]; dedupTag: string }): TestRow[] {
  const rows: TestRow[] = [];
  for (let n = 0; n < opts.ids; n++) {
    if (rand() > opts.pick) continue;
    const model = opts.models[n % opts.models.length]!;
    const seqOf = () => opts.seqBase + 1 + Math.floor(rand() * 900);
    const fields: RowState["fields"] = {};
    let updatedSeq = 0;
    for (const name of ["title", "votes", "teamId"]) {
      if (rand() < 0.6) {
        const seq = seqOf();
        updatedSeq = Math.max(updatedSeq, seq);
        fields[name] = {
          seq,
          kind: "scalar",
          value: name === "votes" ? seq : `${name} of ${n} at ${seq} ${"lorem ipsum ".repeat(1 + Math.floor(rand() * 4))}`,
        };
      }
    }
    if (rand() < 0.3) {
      const seq = seqOf();
      updatedSeq = Math.max(updatedSeq, seq);
      fields.notes = {
        seq,
        kind: "crdt",
        value: { checkpoint: new Uint8Array(0), checkpointCoveredSeq: 0, updates: [{ seq, bytes: new Uint8Array([n & 255, seq & 255, 7]) }] },
      };
    }
    const deleted = rand() < 0.15;
    const deletedAt = deleted ? seqOf() : null;
    if (updatedSeq === 0 && !deleted) continue;
    updatedSeq = Math.max(updatedSeq, deletedAt ?? 0);
    rows.push({
      key: { model, id: rid(`i-${pad(n)}`) },
      row: { fields, deletedAt, recreatedSeq: 0, syncGroupsSeq: opts.seqBase + 1, syncGroups: ["team:a"], updatedSeq },
    });
  }
  for (let d = 0; d < 12; d++) rows.push(encodeDedupRow(rid(`${opts.dedupTag}-${pad(d)}`), opts.seqBase + 1 + d, 1_000));
  return sortRows(rows);
}

interface Fixture {
  store: MemoryObjectStore;
  wasmCodec: RangeReadableSegmentCodec;
  /** Every stored copy of every row, deepest level first, as the codec reads it back. */
  copies: TestRow[][];
  /** `get` calls on segment objects since the fixture was built. */
  segmentGets: Array<{ key: string; range: boolean; length: number }>;
  segmentPuts: string[];
  /** Interleaved `get:<key>` / `put:<key>` of segment objects. */
  timeline: string[];
}

/**
 * A workspace with multi-block SBSEG segments in three levels, written at
 * schema version 1: L2 (three disjoint user segments + dedup), L1 (two + dedup)
 * and two overlapping `l0` segments holding user and dedup rows together.
 */
const leveledFixtureCache = new Map<string, Promise<{ objects: Array<[string, Uint8Array]>; copies: TestRow[][] }>>();

async function buildLeveledFixture(seed: number, models: string[]): Promise<Fixture> {
  const wasm = (await loadSyncbaseWasm()) as unknown as Parameters<typeof createWasmSegmentCodec>[0];
  const wasmCodec = createWasmSegmentCodec(wasm, { blockSize: 512 });
  const cacheKey = `${seed}:${models.join(",")}`;
  let entry = leveledFixtureCache.get(cacheKey);
  if (!entry) {
    entry = (async () => {
      const srcStore = new MemoryObjectStore();
      const rand = rng(seed);
      const copies: TestRow[][] = [];
      const putSeg = async (id: string, level: number, rows: TestRow[]): Promise<SegmentMeta> => {
        const bytes = wasmCodec.buildSegment(streamSchema, rows, id, level, 1);
        await srcStore.put(segmentObjectKey(PREFIX, id), bytes);
        copies.push(wasmCodec.readRows(bytes));
        const seqs = rows.map((r) => r.row.updatedSeq);
        return { id, level, minSeq: Math.min(...seqs), maxSeq: Math.max(...seqs), byteSize: bytes.byteLength, rowCount: rows.length, syncGroups: [], schemaVersion: 1, footer: segmentFooterLoc(bytes), ...rowKeyBounds(rows)! };
      };
      const leveled = async (level: number, parts: number, layer: TestRow[]): Promise<SegmentMeta[]> => {
        const user = layer.filter((r) => !isSystemModel(r.key.model));
        const out: SegmentMeta[] = [];
        const size = Math.ceil(user.length / parts);
        for (let p = 0; p < parts; p++) out.push(await putSeg(`fx-l${level}-${p}`, level, user.slice(p * size, (p + 1) * size)));
        out.push(await putSeg(`fx-l${level}-dedup`, level, layer.filter((r) => isSystemModel(r.key.model))));
        return out;
      };
      const l2 = await leveled(2, 3, randomLayer(rand, { ids: 280, pick: 0.8, seqBase: 0, models, dedupTag: "d2" }));
      const l1 = await leveled(1, 2, randomLayer(rand, { ids: 280, pick: 0.45, seqBase: 1_000, models, dedupTag: "d1" }));
      const l0a = await putSeg("fx-l0-a", 0, randomLayer(rand, { ids: 280, pick: 0.3, seqBase: 2_000, models, dedupTag: "d0a" }));
      const l0b = await putSeg("fx-l0-b", 0, randomLayer(rand, { ids: 280, pick: 0.3, seqBase: 3_000, models, dedupTag: "d0b" }));
      // Every segment with user rows spans many data blocks.
      for (const seg of [...l2, ...l1, l0a, l0b]) {
        if (!isSystemModel(seg.minKey!.model)) expect(seg.byteSize).toBeGreaterThan(8 * 512);
      }

      const levels = await writeLevelsManifest(srcStore, PREFIX, [...l1, ...l2]);
      const root: ManifestV2 = { formatVersion: 3, index: emptyManifestIndex(), epoch: 0, compactorEpoch: 0, flushedSeq: 4_000, l0: [l0a, l0b], levels, tombstoneWatermark: 0, schemaVersion: 1 };
      await new ObjectManifestStore(srcStore, PREFIX).swap(null, root);
      const objects: Array<[string, Uint8Array]> = [];
      for (const key of srcStore.keys()) {
        const obj = await srcStore.get(key);
        if (obj) objects.push([key, new Uint8Array(await obj.arrayBuffer())]);
      }
      return { objects, copies };
    })();
    leveledFixtureCache.set(cacheKey, entry);
  }
  const tpl = await entry;
  const store = new MemoryObjectStore();
  for (const [key, bytes] of tpl.objects) await store.put(key, bytes.slice());
  const copies = tpl.copies;

  const fixture: Fixture = { store, wasmCodec, copies, segmentGets: [], segmentPuts: [], timeline: [] };
  const get = store.get.bind(store) as (key: string, opts?: { range?: { length?: number; suffix?: number } }) => Promise<unknown>;
  (store as { get: unknown }).get = async (key: string, opts?: { range?: { length?: number; suffix?: number } }) => {
    if (key.endsWith(".sbseg")) {
      fixture.segmentGets.push({ key, range: opts?.range !== undefined, length: opts?.range?.length ?? opts?.range?.suffix ?? -1 });
      fixture.timeline.push(`get:${key}`);
    }
    return get(key, opts);
  };
  const putObject = store.put.bind(store);
  (store as { put: unknown }).put = async (...args: Parameters<typeof putObject>) => {
    if (args[0].endsWith(".sbseg")) {
      fixture.segmentPuts.push(args[0]);
      fixture.timeline.push(`put:${args[0]}`);
    }
    return putObject(...args);
  };
  return fixture;
}

const rowKeyString = (key: RowKey) => `${key.model}\x1f${key.id}`;

/** In-memory oracle: every copy of a row folded with `mergeRowStates`, deepest level first. */
function foldCopies(copies: TestRow[][]): Map<string, TestRow> {
  const out = new Map<string, TestRow>();
  for (const rows of copies) {
    for (const { key, row } of rows) {
      const prev = out.get(rowKeyString(key));
      out.set(rowKeyString(key), { key, row: prev ? mergeRowStates(prev.row, row) : row });
    }
  }
  return out;
}

/** What the workspace holds now: all segments read whole (outside the recorded reads), folded deepest level first. */
async function workspaceState(fx: Fixture): Promise<{ state: Map<string, TestRow>; perSegment: Map<string, TestRow[]>; segments: Awaited<ReturnType<typeof resolved>>["segments"]; root: ManifestV2 }> {
  const mark = { gets: fx.segmentGets.length, timeline: fx.timeline.length };
  const { root, segments } = await resolved(fx.store);
  const perSegment = new Map<string, TestRow[]>();
  const ordered = [...Array.from(segments.byLevel.keys()).sort((a, b) => b - a).flatMap((l) => segments.byLevel.get(l)!), ...root.l0];
  for (const seg of ordered) {
    const obj = await fx.store.get(segmentObjectKey(PREFIX, seg.id));
    const rows = fx.wasmCodec.readRows(new Uint8Array(await obj!.arrayBuffer()));
    // Every segment is sorted, without duplicate keys, and its metadata matches.
    for (let i = 1; i < rows.length; i++) expect(cmpRowKeysBytewise(rows[i - 1]!.key, rows[i]!.key)).toBeLessThan(0);
    expect(rows.length).toBe(seg.rowCount);
    expect(rowKeyBounds(rows)).toEqual({ minKey: seg.minKey!, maxKey: seg.maxKey!, ...(seg.dedupMinKey ? { dedupMinKey: seg.dedupMinKey, dedupMaxKey: seg.dedupMaxKey! } : {}) });
    perSegment.set(seg.id, rows);
  }
  fx.segmentGets.length = mark.gets;
  fx.timeline.length = mark.timeline;
  // Only referenced segment objects exist.
  expect(fx.store.keys().filter((k) => k.includes("/segments/")).sort()).toEqual(ordered.map((s) => segmentObjectKey(PREFIX, s.id)).sort());
  return { state: foldCopies(ordered.map((s) => perSegment.get(s.id)!)), perSegment, segments, root };
}

const sortedEntries = (state: Map<string, TestRow>) => Array.from(state.values()).sort((a, b) => cmpRowKeysBytewise(a.key, b.key));

describe("RFC 0002 hardening: block-streaming compaction", () => {
  test("a k-way merge over L0 + L1 + L2 reads segments only by range and matches an in-memory oracle", async () => {
    const fx = await buildLeveledFixture(11, ["Issue"]);
    const oracle = foldCopies(fx.copies);
    // The fixture has what the merge must get right: keys in several levels, tombstones, CRDT fields, dedup rows.
    const seenIn = new Map<string, number>();
    for (const rows of fx.copies) for (const r of rows) seenIn.set(rowKeyString(r.key), (seenIn.get(rowKeyString(r.key)) ?? 0) + 1);
    expect(Array.from(seenIn.values()).filter((n) => n >= 3).length).toBeGreaterThan(20);
    expect(sortedEntries(oracle).filter((r) => isRowDeleted(r.row)).length).toBeGreaterThan(20);
    expect(sortedEntries(oracle).filter((r) => r.row.fields.notes?.kind === "crdt" && r.row.fields.notes.value.updates.length > 1).length).toBeGreaterThan(5);
    expect(sortedEntries(oracle).filter((r) => r.key.model === "__sb_dedup")).toHaveLength(48);

    const options = { maxSegmentBytes: 6 * 1024, levelSizeMultiplier: 2, tombstoneRetentionMs: null };
    const params = { store: fx.store, prefix: PREFIX, schema: streamSchema, codec: fx.wasmCodec, options };
    const first = (await compactLeveledOnce({ ...params, force: true }))!;
    expect(first.status).toBe("compacted");
    expect(first.migration).toBe(false);
    expect([first.sourceLevel, first.targetLevel]).toEqual([0, 1]);
    expect(first.inputs.map((s) => s.id).sort()).toEqual(["fx-l0-a", "fx-l0-b", "fx-l1-0", "fx-l1-1"]);
    expect(first.outputs.length).toBeGreaterThan(3);
    // Outputs were uploaded while inputs were still being read: nothing was collected first.
    const firstPut = fx.timeline.findIndex((e) => e.startsWith("put:"));
    expect(firstPut).toBeGreaterThan(0);
    expect(fx.timeline.slice(firstPut).some((e) => e.startsWith("get:"))).toBe(true);

    // Let L1 spill into L2 (and further) until the levels settle.
    let steps = 1;
    for (; steps < 400; steps++) {
      const step = await compactLeveledOnce(params);
      if (!step) break;
      expect(step.status).toBe("compacted");
    }
    expect(steps).toBeGreaterThan(1);
    expect(steps).toBeLessThan(400);

    // Not one whole-object segment read: footers (from SegmentMeta.footer) and read-ahead windows of data blocks only.
    expect(fx.segmentGets.length).toBeGreaterThan(50);
    expect(fx.segmentGets.filter((g) => !g.range)).toEqual([]);
    // No read is larger than a read-ahead window, whatever the segment size.
    for (const g of fx.segmentGets) expect(g.length).toBeLessThanOrEqual(DEFAULT_READ_AHEAD_BYTES);

    const after = await workspaceState(fx);
    expect(after.root.l0).toEqual([]);
    expect(after.segments.byLevel.size).toBeGreaterThanOrEqual(2);
    expectLeveled(after.segments.byLevel, options.maxSegmentBytes);
    expect(sortedEntries(after.state)).toEqual(sortedEntries(oracle));
    // Nothing is stored twice within a level, and user and dedup rows never share an L1+ segment.
    for (const seg of after.segments.levels) expect(new Set(after.perSegment.get(seg.id)!.map((r) => isSystemModel(r.key.model))).size).toBe(1);
  });

  test("the engine's merge folds CRDT updates with the host's functions, as the merge in JS does", async () => {
    const merged = async (inEngine: boolean) => {
      const fx = await buildLeveledFixture(12, ["Issue"]);
      const codec = inEngine ? fx.wasmCodec : { ...fx.wasmCodec, searchIndex: undefined };
      let built = 0;
      const buildSegment: typeof codec.buildSegment = (...args) => { built++; return fx.wasmCodec.buildSegment(...args); };
      const crdtCompactors = { "Issue.notes": (updates: Uint8Array[]) => {
        if (updates.some((u) => u[0]! % 5 === 0)) throw new Error("damaged");
        return Uint8Array.from(Buffer.concat(updates));
      } };
      const step = (await compactLeveledOnce({ store: fx.store, prefix: PREFIX, schema: streamSchema, codec: { ...codec, buildSegment }, crdtCompactors, force: true }))!;
      expect(step.status).toBe("compacted");
      expect(built > 0).toBe(!inEngine);
      return sortedEntries((await workspaceState(fx)).state);
    };
    const rows = await merged(true), notes = rows.flatMap((r) => r.row.fields.notes?.kind === "crdt" ? [r.row.fields.notes.value] : []);
    expect(notes.filter((n) => n.checkpoint.length > 3).length).toBeGreaterThan(3);
    expect(notes.filter((n) => n.updates.length).length).toBeGreaterThan(3);
    expect(rows).toEqual(await merged(false));
  });

  test("adjacent data blocks of an input segment come from a few read-ahead range reads, capped by readAheadBytes", async () => {
    const run = async (readAheadBytes: number | undefined) => {
      const fx = await buildLeveledFixture(11, ["Issue"]);
      // Data block counts per input, read with a codec of its own so the fixture's footer cache stays cold.
      const counter = createWasmSegmentCodec((await loadSyncbaseWasm()) as unknown as Parameters<typeof createWasmSegmentCodec>[0]);
      const r2 = fx.store as unknown as R2BucketLike;
      const inputs = ["fx-l0-a", "fx-l0-b", "fx-l1-0", "fx-l1-1"].map((id) => segmentObjectKey(PREFIX, id));
      const blocks = new Map<string, number>();
      for (const key of inputs) {
        let n = 0;
        for await (const _ of counter.streamRowsRange!(r2, key)) n++;
        blocks.set(key, n);
        expect(n).toBeGreaterThanOrEqual(20);
      }
      // Record every segment read with its byte range.
      const reads: Array<{ key: string; range?: { offset?: number; length?: number; suffix?: number } }> = [];
      const get = fx.store.get.bind(fx.store) as (key: string, opts?: { range?: { offset?: number; length?: number; suffix?: number } }) => Promise<unknown>;
      (fx.store as { get: unknown }).get = async (key: string, opts?: { range?: { offset?: number; length?: number; suffix?: number } }) => {
        if (key.endsWith(".sbseg")) reads.push({ key, ...(opts?.range ? { range: opts.range } : {}) });
        return get(key, opts);
      };
      const oracle = foldCopies(fx.copies);
      const step = (await compactLeveledOnce({
        store: fx.store,
        prefix: PREFIX,
        schema: streamSchema,
        codec: fx.wasmCodec,
        force: true,
        options: { tombstoneRetentionMs: null, ...(readAheadBytes === undefined ? {} : { readAheadBytes }) },
      }))!;
      expect(step.status).toBe("compacted");
      expect(step.inputs.map((s) => segmentObjectKey(PREFIX, s.id)).sort()).toEqual(inputs);
      (fx.store as { get: unknown }).get = get;
      // The merge result does not depend on the window size.
      expect(sortedEntries((await workspaceState(fx)).state)).toEqual(sortedEntries(oracle));

      // Not one whole-object read, and per input: the footer (from SegmentMeta.footer), then data windows in file order.
      expect(reads.filter((r) => !r.range)).toEqual([]);
      const dataReads = new Map<string, Array<{ offset: number; length: number }>>();
      for (const key of inputs) {
        const own = reads.filter((r) => r.key === key).map((r) => r.range!);
        expect(own[0]!.offset).toBeGreaterThan(0);
        const data = own.slice(1).map((r) => ({ offset: r.offset!, length: r.length! }));
        for (let i = 1; i < data.length; i++) expect(data[i]!.offset).toBeGreaterThanOrEqual(data[i - 1]!.offset + data[i - 1]!.length);
        // The windows stop where the footer starts.
        expect(data[data.length - 1]!.offset + data[data.length - 1]!.length).toBeLessThanOrEqual(own[0]!.offset!);
        dataReads.set(key, data);
      }
      return { blocks, dataReads };
    };

    // Default window (256 KB): every input (20+ blocks of about 512 bytes) is read in one data range GET.
    const wide = await run(undefined);
    for (const [key, data] of wide.dataReads) {
      expect(data.length).toBeLessThanOrEqual(2);
      expect(data.length).toBeLessThan(wide.blocks.get(key)! / 10);
      for (const r of data) expect(r.length).toBeLessThanOrEqual(DEFAULT_READ_AHEAD_BYTES);
    }

    // A 2 KB cap: more reads, none above the cap, still far fewer than one per block.
    const capped = await run(2048);
    for (const [key, data] of capped.dataReads) {
      for (const r of data) expect(r.length).toBeLessThanOrEqual(2048);
      expect(data.length).toBeGreaterThan(wide.dataReads.get(key)!.length);
      expect(data.length).toBeLessThanOrEqual(Math.ceil(capped.blocks.get(key)! / 2));
      // The same bytes are covered either way.
      const span = (rs: Array<{ offset: number; length: number }>) => [rs[0]!.offset, rs[rs.length - 1]!.offset + rs[rs.length - 1]!.length];
      expect(span(data)).toEqual(span(wide.dataReads.get(key)!));
    }

    // A cap below the block size degrades to one block per read, never to an empty window.
    expect(readAheadWindows([{ offset: 0, len: 600 }, { offset: 600, len: 600 }, { offset: 1200, len: 10 }], 100).map((w) => w.length)).toEqual([1, 1, 1]);
    expect(readAheadWindows([{ offset: 0, len: 600 }, { offset: 600, len: 600 }, { offset: 1200, len: 10 }], 1200).map((w) => w.length)).toEqual([2, 1]);
    expect(readAheadWindows([], 100)).toEqual([]);
  });

  test("a compaction leaves the codec's block cache to foreground reads", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as Parameters<typeof createWasmSegmentCodec>[0];
    const inputs = ["fx-l0-a", "fx-l0-b", "fx-l1-0", "fx-l1-1"];
    type Hot = { key: string; rowKey: RowKey };
    // A foreground point read, with a codec of its own each time: only the block cache carries over.
    const readRow = (r2: R2BucketLike, cache: MemorySegmentBlockCache, h: Hot) =>
      createWasmSegmentCodec(wasm, { blockCache: cache }).getRawRowsRange!(r2, h.key, [h.rowKey]);
    const compact = async (role: "compactor" | "main") => {
      const fx = await buildLeveledFixture(11, ["Issue"]);
      const r2 = fx.store as unknown as R2BucketLike;
      const metas = (await workspaceState(fx)).segments.all;
      // One segment the compaction does not read, and one of its inputs.
      const hot: Hot[] = ["fx-l2-0", "fx-l1-0"].map((id) => ({
        key: segmentObjectKey(PREFIX, id),
        rowKey: metas.find((s) => s.id === id)!.minKey!,
      }));
      const readHot = async (cache: MemorySegmentBlockCache) => {
        for (const h of hot) expect(await readRow(r2, cache, h)).toHaveLength(1);
      };
      // Trailer, footer and one data block of each hot segment.
      const sized = new MemorySegmentBlockCache();
      await readHot(sized);
      expect(sized.size).toBe(6);
      // Exactly full: any insert evicts a hot entry.
      const cache = new MemorySegmentBlockCache(sized.byteSize);
      await readHot(cache);
      const warm = { inserts: cache.inserts, hits: cache.hits, misses: cache.misses, bytes: cache.byteSize };
      expect([warm.inserts, cache.evictions, warm.bytes]).toEqual([6, 0, sized.byteSize]);

      const codec = createWasmSegmentCodec(wasm, { blockSize: 512, blockCache: cache });
      const scan = codec.streamRowsRange!.bind(codec);
      // `"main"` is the control: the same scan read as a foreground role.
      if (role === "main") codec.streamRowsRange = (bucket, key, c, readAhead) => scan(bucket, key, c, readAhead, "main");
      const gets = fx.segmentGets.length;
      const step = (await compactLeveledOnce({ store: fx.store, prefix: PREFIX, schema: streamSchema, codec, force: true, options: { tombstoneRetentionMs: null } }))!;
      expect(step.status).toBe("compacted");
      expect(step.inputs.map((s) => s.id).sort()).toEqual(inputs);
      const trailerGets = fx.segmentGets.slice(gets).filter((g) => g.length === 32).map((g) => g.key);
      return { fx, cache, warm, trailerGets, readUntouched: () => readRow(r2, cache, hot[0]!) };
    };

    const { fx, cache, warm, readUntouched } = await compact("compactor");
    // Nothing was added, dropped or marked used by the engine's streaming compaction.
    expect([cache.inserts, cache.evictions, cache.size, cache.byteSize]).toEqual([warm.inserts, 0, 6, warm.bytes]);
    expect([cache.hits, cache.misses]).toEqual([warm.hits, warm.misses]);
    // The hot row of the segment that is still there is read without a request to the store.
    const before = fx.segmentGets.length;
    expect(await readUntouched()).toHaveLength(1);
    expect(fx.segmentGets.length).toBe(before);

    // Direct `streamRowsRange` as `compactor` vs `main` (used by migrations/reindex) keeps its cache policy.
    const scanCheck = async (role: "compactor" | "main") => {
      const fx2 = await buildLeveledFixture(11, ["Issue"]);
      const r2 = fx2.store as unknown as R2BucketLike;
      const metas = (await workspaceState(fx2)).segments.all;
      const hot: Hot[] = ["fx-l2-0", "fx-l1-0"].map((id) => ({
        key: segmentObjectKey(PREFIX, id),
        rowKey: metas.find((s) => s.id === id)!.minKey!,
      }));
      const sized = new MemorySegmentBlockCache();
      for (const h of hot) expect(await readRow(r2, sized, h)).toHaveLength(1);
      const cache2 = new MemorySegmentBlockCache(sized.byteSize);
      for (const h of hot) expect(await readRow(r2, cache2, h)).toHaveLength(1);
      const warm2 = { inserts: cache2.inserts, hits: cache2.hits, misses: cache2.misses, bytes: cache2.byteSize };
      const codec2 = createWasmSegmentCodec(wasm, { blockSize: 512, blockCache: cache2 });
      for (const id of inputs) {
        for await (const _ of codec2.streamRowsRange!(r2, segmentObjectKey(PREFIX, id), undefined, undefined, role)) {
          // drain
        }
      }
      return { cache: cache2, warm: warm2 };
    };
    const compScan = await scanCheck("compactor");
    expect([compScan.cache.inserts, compScan.cache.evictions]).toEqual([compScan.warm.inserts, 0]);
    expect([compScan.cache.peekHits, compScan.cache.peekMisses]).toEqual([2, 6]);
    const mainScan = await scanCheck("main");
    expect(mainScan.cache.inserts).toBeGreaterThanOrEqual(mainScan.warm.inserts + 6);
    expect(mainScan.cache.evictions).toBeGreaterThanOrEqual(6);
  });

  test("a scan as `compactor` reads footers the codec holds and keeps none of its own", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as Parameters<typeof createWasmSegmentCodec>[0];
    const codec = createWasmSegmentCodec(wasm, { blockSize: 512, maxCachedFooters: 2 });
    const store = new MemoryObjectStore();
    const r2 = store as unknown as R2BucketLike;
    const keys = await Promise.all(
      Array.from({ length: 6 }, async (_, s) => {
        const rows: TestRow[] = Array.from({ length: 40 }, (_, i) => ({
          key: { model: "Issue", id: rid(`s${s}-${pad(i)}`) },
          row: {
            fields: { title: { seq: 1 + i, kind: "scalar", value: `row ${i} of segment ${s} ${"lorem ipsum ".repeat(4)}` } },
            deletedAt: null,
            recreatedSeq: 0,
            syncGroupsSeq: 1,
            syncGroups: ["team:a"],
            updatedSeq: 1 + i,
          },
        }));
        const key = segmentObjectKey(PREFIX, `scan-${s}`);
        await store.put(key, codec.buildSegment(streamSchema, rows, `scan-${s}`, 0, 1));
        return key;
      }),
    );
    const hot = keys.slice(0, 2);
    const readHotFooters = async (): Promise<number> => {
      store.resetStats();
      for (const key of hot) expect(await codec.readSegmentKeyBounds!(r2, key)).not.toBeNull();
      return store.rangeReadCount;
    };
    const scan = async (key: string, role: "compactor" | "gc" | "main"): Promise<number> => {
      store.resetStats();
      let blocks = 0;
      for await (const _ of codec.streamRowsRange!(r2, key, undefined, undefined, role)) blocks++;
      expect(blocks).toBeGreaterThan(4);
      return store.rangeReadCount;
    };
    // Trailer and footer of both, then the codec holds as many footers as it may.
    expect(await readHotFooters()).toBe(4);
    expect(await readHotFooters()).toBe(0);

    for (const role of ["compactor", "gc"] as const) {
      // A cold input: trailer, footer and one window of data blocks, every time (its footer is not kept).
      for (const key of keys.slice(2)) expect(await scan(key, role)).toBe(3);
      expect(await scan(keys[2]!, role)).toBe(3);
      // A hot input: its footer comes from the codec.
      expect(await scan(hot[0]!, role)).toBe(1);
      // The foreground still finds both of its footers.
      expect(await readHotFooters()).toBe(0);
    }

    // A foreground scan of two other segments replaces both.
    for (const key of keys.slice(2, 4)) expect(await scan(key, "main")).toBe(3);
    expect(await scan(keys[2]!, "main")).toBe(1);
    expect(await readHotFooters()).toBe(4);
  });

  test("the merge stays correct for keys whose UTF-16 order differs from the engine's byte order", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as Parameters<typeof createWasmSegmentCodec>[0];
    const wasmCodec = createWasmSegmentCodec(wasm, { blockSize: 512 });
    const store = new MemoryObjectStore();
    // U+FF5E sorts after U+1F600 in UTF-16 code units and before it in UTF-8 bytes.
    const ids = ["a", "z", "\uff5e-wide", "\u{1f600}-astral"];
    expect([...ids].sort()).not.toEqual(ids);
    const mk = (id: string, seq: number, title: string): TestRow => ({
      key: { model: "Issue", id },
      row: { fields: { title: { seq, kind: "scalar", value: title } }, deletedAt: null, recreatedSeq: 0, syncGroupsSeq: 1, syncGroups: ["team:a"], updatedSeq: seq },
    });
    const metas: SegmentMeta[] = [];
    for (const [n, tag] of ["old", "new"].entries()) {
      const rows = ids.map((id, i) => mk(id, 10 * (n + 1) + i, `${tag} ${i}`));
      const bytes = wasmCodec.buildSegment(streamSchema, rows, rid(`u-${tag}`), 0, 1);
      await store.put(segmentObjectKey(PREFIX, rid(`u-${tag}`)), bytes);
      metas.push({ id: rid(`u-${tag}`), level: 0, minSeq: 1, maxSeq: 30, byteSize: bytes.byteLength, rowCount: rows.length, syncGroups: [], schemaVersion: 1, footer: segmentFooterLoc(bytes), ...rowKeyBounds(rows)! });
    }
    await new ObjectManifestStore(store, PREFIX).swap(null, { formatVersion: 3, index: emptyManifestIndex(), epoch: 0, compactorEpoch: 0, flushedSeq: 30, l0: metas, levels: null, tombstoneWatermark: 0, schemaVersion: 1 });
    const step = (await compactLeveledOnce({ store, prefix: PREFIX, schema: streamSchema, codec: wasmCodec, force: true }))!;
    expect(step.outputs).toHaveLength(1);
    const obj = await store.get(segmentObjectKey(PREFIX, step.outputs[0]!.id));
    const rows = wasmCodec.readRows(new Uint8Array(await obj!.arrayBuffer()));
    expect(rows.map((r) => r.key.id)).toEqual(ids);
    expect(rows.map((r) => (r.row.fields.title as { value: unknown }).value)).toEqual(["new 0", "new 1", "new 2", "new 3"]);
  });
});

describe("RFC 0002 hardening: per-segment streaming migration", () => {
  test("a key-preserving migration rewrites each outdated segment in place, one at a time, by range reads", async () => {
    const fx = await buildLeveledFixture(11, ["Issue"]);
    const migrations = [{ fromVersion: 1, toVersion: 2, steps: [{ kind: "addField" as const, model: "Issue", field: "estimate", defaultValue: 5 }] }];
    const registry = new MigrationRegistry(migrations);
    const oracle = foldCopies(fx.copies.map((rows) => registry.migrateRows(rows, 1, 2)));
    const before = await workspaceState(fx);
    const shape = (s: Awaited<ReturnType<typeof workspaceState>>) => ({
      l0: s.root.l0.map((seg) => seg.rowCount).sort(),
      levels: Array.from(s.segments.byLevel, ([level, segs]) => [level, segs.map((seg) => [seg.minKey, seg.maxKey, seg.rowCount])]),
    });

    const step = (await compactLeveledOnce({ store: fx.store, prefix: PREFIX, schema: streamSchema, codec: fx.wasmCodec, schemaVersion: 2, migrations, options: { maxSegmentBytes: 64 * 1024 } }))!;
    expect(step.status).toBe("compacted");
    expect(step.migration).toBe(true);
    expect(step.inputs).toHaveLength(before.segments.all.length);
    expect(step.prunedTombstones).toBe(0);

    // Range reads only, and one input segment at a time: each segment's reads form one unbroken run.
    expect(fx.segmentGets.filter((g) => !g.range)).toEqual([]);
    const readOrder = fx.segmentGets.map((g) => g.key).filter((key, i, all) => key !== all[i - 1]);
    expect(readOrder).toHaveLength(before.segments.all.length);
    expect(new Set(readOrder).size).toBe(readOrder.length);
    // Each segment's output is uploaded before the next segment is opened.
    const firstGetOf = (key: string) => fx.timeline.indexOf(`get:${key}`);
    const putsBefore = (index: number) => fx.timeline.slice(0, index).filter((e) => e.startsWith("put:")).length;
    readOrder.forEach((key, i) => expect(putsBefore(firstGetOf(key))).toBeGreaterThanOrEqual(i));

    const after = await workspaceState(fx);
    expect(after.root.schemaVersion).toBe(2);
    expect(after.segments.all.every((s) => s.schemaVersion === 2)).toBe(true);
    // Same levels, same key ranges, same row counts: every segment stayed where it was.
    // (An `l0` segment is written back as a user segment plus a dedup segment.)
    expect(shape(after).levels).toEqual(shape(before).levels);
    expect(after.root.l0).toHaveLength(4);
    expect(after.root.l0.reduce((n, s) => n + s.rowCount, 0)).toBe(before.root.l0.reduce((n, s) => n + s.rowCount, 0));
    expect(after.root.l0.every((s) => s.level === 0)).toBe(true);
    expect(sortedEntries(after.state)).toEqual(sortedEntries(oracle));
    const users = sortedEntries(after.state).filter((r) => !isSystemModel(r.key.model));
    expect(users.every((r) => r.row.fields.estimate?.kind === "scalar" && r.row.fields.estimate.value === 5)).toBe(true);
    // Done in that one step.
    expect(await compactLeveledOnce({ store: fx.store, prefix: PREFIX, schema: streamSchema, codec: fx.wasmCodec, schemaVersion: 2, migrations, options: { maxSegmentBytes: 64 * 1024 } })).toBeNull();
  });

  test("a model rename goes through sorted runs and a k-way merge into the deepest level", async () => {
    const fx = await buildLeveledFixture(23, ["Draft", "Issue"]);
    const migrations = [{ fromVersion: 1, toVersion: 2, steps: [{ kind: "renameModel" as const, from: "Draft", to: "Ticket" }] }];
    const registry = new MigrationRegistry(migrations);
    const oracle = foldCopies(fx.copies.map((rows) => registry.migrateRows(rows, 1, 2)));
    const before = await workspaceState(fx);
    const issueRowsPerLevel = (s: Awaited<ReturnType<typeof workspaceState>>) => {
      const count = (segs: SegmentMeta[]) => segs.reduce((n, seg) => n + s.perSegment.get(seg.id)!.filter((r) => r.key.model === "Issue").length, 0);
      return [count(s.root.l0), count(s.segments.byLevel.get(1) ?? []), count(s.segments.byLevel.get(2) ?? [])];
    };

    const maxSegmentBytes = 4 * 1024;
    const step = (await compactLeveledOnce({ store: fx.store, prefix: PREFIX, schema: streamSchema, codec: fx.wasmCodec, schemaVersion: 2, migrations, options: { maxSegmentBytes } }))!;
    expect(step.status).toBe("compacted");
    expect(step.migration).toBe(true);
    expect(step.targetLevel).toBe(2);
    // Several sorted runs were written, read back by range, and deleted again.
    const runPuts = fx.segmentPuts.filter((k) => k.includes("/seg-run-"));
    expect(runPuts.length).toBeGreaterThan(3);
    expect(fx.store.keys().filter((k) => k.includes("/seg-run-"))).toEqual([]);
    expect(fx.segmentGets.filter((g) => g.key.includes("/seg-run-")).length).toBeGreaterThanOrEqual(runPuts.length * 2);
    expect(fx.segmentGets.filter((g) => !g.range)).toEqual([]);

    // `workspaceState` checks that every segment is sorted and that no unreferenced segment is left.
    const after = await workspaceState(fx);
    expect(after.root.schemaVersion).toBe(2);
    expect(after.segments.all.every((s) => s.schemaVersion === 2)).toBe(true);
    expectLeveled(after.segments.byLevel, maxSegmentBytes);
    expect(sortedEntries(after.state)).toEqual(sortedEntries(oracle));
    const all = Array.from(after.perSegment.values()).flat();
    expect(all.some((r) => r.key.model === "Draft")).toBe(false);
    // Rows that kept their key stayed in their level; every renamed row is in the deepest one, once.
    expect(issueRowsPerLevel(after)).toEqual(issueRowsPerLevel(before));
    const tickets = (segs: SegmentMeta[]) => segs.flatMap((seg) => after.perSegment.get(seg.id)!.filter((r) => r.key.model === "Ticket"));
    expect(tickets([...after.root.l0, ...(after.segments.byLevel.get(1) ?? [])])).toEqual([]);
    const deepest = tickets(after.segments.byLevel.get(2)!);
    expect(deepest.length).toBe(sortedEntries(oracle).filter((r) => r.key.model === "Ticket").length);
    expect(deepest.length).toBeGreaterThan(100);
    const next = await compactLeveledOnce({ store: fx.store, prefix: PREFIX, schema: streamSchema, codec: fx.wasmCodec, schemaVersion: 2, migrations, options: { maxSegmentBytes: 1024 * 1024 } });
    expect(next?.migration ?? false).toBe(false);
  });

  test("the engine's merge migrates rows with the host's functions, as the merge in JS does, and holds no output whole", async () => {
    const steps = [
      { kind: "renameModel" as const, from: "Draft", to: "Ticket" },
      { kind: "addField" as const, model: "Ticket", field: "estimate", defaultValue: 5 },
      { kind: "dropModel" as const, model: "Comment" },
    ];
    const migrations = [
      { fromVersion: 1, toVersion: 2, steps },
      defineMigration({ fromVersion: 2, toVersion: 3, model: "Issue", keepsKeys: true, up: (row) => (row.updatedSeq % 7 === 0 ? null : { ...row, fields: { ...row.fields, votes: { seq: row.updatedSeq, kind: "scalar", value: 1 } } }) }),
    ];
    const crdtCompactors = { "Issue.notes": (updates: Uint8Array[]) => Uint8Array.from(Buffer.concat([...updates, new Uint8Array(3)])) };
    const migrated = async (inEngine: boolean) => {
      const fx = await buildLeveledFixture(31, ["Comment", "Draft", "Issue", "Ticket"]);
      const built: string[] = [];
      const buildSegment: typeof codec.buildSegment = (...args) => { built.push(args[2]); return fx.wasmCodec.buildSegment(...args); };
      const wasmCodec = { ...fx.wasmCodec, buildSegment, ...(!inEngine && { searchIndex: undefined }) };
      const step = (await compactLeveledOnce({ store: fx.store, prefix: PREFIX, schema: streamSchema, codec: wasmCodec, crdtCompactors, schemaVersion: 3, migrations, options: { maxSegmentBytes: 16 * 1024 } }))!;
      expect([step.status, step.migration]).toEqual(["compacted", true]);
      // Only the sorted runs of renamed rows are still put together at once.
      expect(built.every((id) => id.startsWith("seg-run-"))).toBe(inEngine);
      expect(built.length).toBeGreaterThan(1);
      const { perSegment, segments, root } = await workspaceState(fx);
      expect(segments.all.every((s) => s.schemaVersion === 3)).toBe(true);
      const levels = [root.l0, ...[...segments.byLevel].sort(([a], [b]) => a - b).map(([, segs]) => segs)];
      return levels.map((segs) => segs.flatMap((seg) => perSegment.get(seg.id)!));
    };
    const rows = await migrated(true);
    expect(new Set(rows.flat().map((r) => r.key.model))).toEqual(new Set(["__sb_dedup", "Issue", "Ticket"]));
    expect(rows.flat().some((r) => r.row.fields.notes?.kind === "crdt" && r.row.fields.notes.value.checkpoint.length > 3)).toBe(true);
    expect(rows).toEqual(await migrated(false));
  });

  test("a migration that returns a row ID no write can name fails and publishes nothing", async () => {
    const store = new MemoryObjectStore();
    const v1 = v2Sequencer(store, bunSqlite());
    await v1.commitBatch(entry(uniqueTag("g"), [put(rid("i1"), { title: "kept", votes: 1 }, ["team:a"])]));
    await v1.flushL0ToR2();
    const before = store.keys().sort();
    const root = await (await store.get(`${PREFIX}/manifest.json`))!.text();
    const bad = defineMigration({ fromVersion: 1, toVersion: 2, up: (row, key) => ({ key: { model: key.model, id: "bad" }, row }) });
    await expect(compactLeveledOnce({ store, prefix: PREFIX, schema, codec, schemaVersion: 2, migrations: [bad] })).rejects.toThrow(
      `migration v1 -> v2 of Issue '${rid("i1")}': invalid row ID 'bad'`,
    );
    expect(store.keys().sort()).toEqual(before);
    expect(await (await store.get(`${PREFIX}/manifest.json`))!.text()).toBe(root);
    // The key it gets is a copy: changing that renames nothing.
    const inPlace = defineMigration({ fromVersion: 1, toVersion: 2, up: (row, key) => { key.id = "bad"; return row; } });
    await compactLeveledOnce({ store, prefix: PREFIX, schema, codec, schemaVersion: 2, migrations: [inPlace] });
    expect((await bootstrapTitles(store)).map(([id]) => id)).toEqual([rid("i1")]);
  });

  test("a failed migration deletes everything it uploaded", async () => {
    const fx = await buildLeveledFixture(23, ["Draft", "Issue"]);
    const before = fx.store.keys().sort();
    let calls = 0;
    const failing = defineMigration({
      fromVersion: 1,
      toVersion: 2,
      up: (row, key) => {
        if (++calls > 500) throw new Error("migration blew up");
        return key.model === "Draft" ? { key: { model: "Ticket", id: key.id }, row } : row;
      },
    });
    await expect(
      compactLeveledOnce({ store: fx.store, prefix: PREFIX, schema: streamSchema, codec: fx.wasmCodec, schemaVersion: 2, migrations: [failing], options: { maxSegmentBytes: 2 * 1024 } }),
    ).rejects.toThrow("migration blew up");
    expect(fx.segmentPuts.length).toBeGreaterThan(2);
    expect(fx.store.keys().sort()).toEqual(before);
  });
});

describe("RFC 0002 hardening: automatic tombstone watermark", () => {
  const DAY = 24 * 60 * 60 * 1000;

  test("checkpoints stay bounded and the watermark trails flushedSeq by the retention", () => {
    const retention = 30 * DAY;
    const bucket = retention / 24;
    let manifest: Pick<ManifestV2, "tombstoneWatermark" | "seqCheckpoints"> = { tombstoneWatermark: 0 };
    const history: Array<{ seq: number; atMs: number }> = [];
    let previous = 0;
    let oldIdx = -1;
    let lagIdx = -1;
    // A consolidation every 2 hours for 100 days.
    for (let i = 1; i <= 100 * 12; i++) {
      const atMs = 1_700_000_000_000 + i * 2 * 60 * 60 * 1000;
      history.push({ seq: i * 60, atMs });
      manifest = recordSeqCheckpoint(manifest, i * 60, atMs, retention);
      expect(manifest.seqCheckpoints!.length).toBeLessThanOrEqual(MAX_SEQ_CHECKPOINTS);
      expect(manifest.tombstoneWatermark).toBeGreaterThanOrEqual(previous);
      previous = manifest.tombstoneWatermark;
      // Never past what was consolidated a full retention ago, and at most two buckets behind it.
      while (oldIdx + 1 < history.length && atMs - history[oldIdx + 1]!.atMs >= retention) oldIdx++;
      while (lagIdx + 1 < history.length && atMs - history[lagIdx + 1]!.atMs >= retention + 2 * bucket) lagIdx++;
      expect(manifest.tombstoneWatermark).toBeLessThanOrEqual(oldIdx >= 0 ? history[oldIdx]!.seq : 0);
      expect(manifest.tombstoneWatermark).toBeGreaterThanOrEqual(lagIdx >= 0 ? history[lagIdx]!.seq : 0);
      expect(manifest.seqCheckpoints!.every((cp) => cp.seq > manifest.tombstoneWatermark)).toBe(true);
    }
    expect(manifest.tombstoneWatermark).toBeGreaterThan(40_000);
    expect(retainedTombstoneWatermark(manifest, retention, 1_700_000_000_000)).toBe(manifest.tombstoneWatermark);

    // Retention 0: the watermark is flushedSeq. Disabled: nothing moves, nothing is recorded.
    expect(recordSeqCheckpoint({ tombstoneWatermark: 3 }, 9, 1_000, 0)).toEqual({ tombstoneWatermark: 9, seqCheckpoints: [] });
    for (const off of [null, Infinity, undefined]) {
      expect(recordSeqCheckpoint({ tombstoneWatermark: 3 }, 9, 1_000, off)).toEqual({ tombstoneWatermark: 3, seqCheckpoints: [] });
    }
    // A checkpoint list survives a manifest round trip, and an explicit floor still wins in a compaction.
    const root: ManifestV2 = { formatVersion: 3, index: emptyManifestIndex(), epoch: 0, compactorEpoch: 0, flushedSeq: 9, l0: [], levels: null, tombstoneWatermark: 3, schemaVersion: 1, seqCheckpoints: [{ seq: 9, atMs: 1_000 }] };
    expect(parseManifestV2(serializeManifestV2(root))).toEqual(root);
    expect(serializeManifestV2({ ...root, seqCheckpoints: [] })).not.toContain("seqCheckpoints");
  });

  test("the watermark advances after the retention; bottom-level compaction drops old tombstones only where nothing lies below", async () => {
    const realNow = Date.now;
    let now = 1_800_000_000_000;
    Date.now = () => now;
    try {
      const store = new MemoryObjectStore();
      // Default retention: 30 days.
      const seq = v2Sequencer(store, bunSqlite(), { catchUpFactor: 1_000_000 });
      const live = (name: string) => put(rid(name), { title: `${name} v1`, votes: 1 }, ["team:a"]);
      await seq.commitBatch(entry(uniqueTag("w"), ["doomed", "keeper", "late", "shadowed", "zebra"].map(live)));
      await seq.flushL0ToR2();
      const offlineSince = seq.manifest.headSeq;
      now += 2 * DAY;
      await seq.commitBatch(entry(uniqueTag("w"), [del(rid("doomed")), del(rid("shadowed"))]));
      await seq.flushL0ToR2();
      const earlyDeletes = seq.manifest.headSeq;
      now += 2 * DAY;
      await seq.commitBatch(entry(uniqueTag("w"), [del(rid("late"))]));
      await seq.flushL0ToR2();
      const lateDelete = seq.manifest.headSeq;
      // Nothing is old enough yet.
      expect(seq.manifestV2!.tombstoneWatermark).toBe(0);
      expect(seq.manifestV2!.seqCheckpoints!.map((cp) => cp.seq)).toEqual([offlineSince, earlyDeletes, lateDelete]);

      // Arrange the levels by hand: the first copies of doomed/keeper/late sit in
      // L1, those of shadowed/zebra one level further down, the tombstones in l0.
      const [first, ...tombstones] = seq.manifestV2!.l0;
      const firstRows = await segmentRows(store, first!);
      const putSeg = async (id: string, level: number, ids: string[]): Promise<SegmentMeta> => {
        const rows = firstRows.filter((r) => ids.includes(r.key.id));
        const bytes = codec.buildSegment(schema, rows, id, level, 1);
        await store.put(segmentObjectKey(PREFIX, id), bytes);
        return { id, level, minSeq: 1, maxSeq: offlineSince, byteSize: bytes.byteLength, rowCount: rows.length, syncGroups: ["team:a"], schemaVersion: 1, footer: segmentFooterLoc(bytes), ...rowKeyBounds(rows)! };
      };
      const l1 = await putSeg("seg-l1-first", 1, [rid("doomed"), rid("keeper"), rid("late")]);
      const l2 = await putSeg("seg-l2-first", 2, [rid("shadowed"), rid("zebra")]);
      const manifests = new ObjectManifestStore(store, PREFIX);
      const cur = (await manifests.load())!;
      await manifests.swap(cur.etag, { ...cur.manifest, l0: tombstones, levels: await writeLevelsManifest(store, PREFIX, [l1, l2]) });
      await store.delete(segmentObjectKey(PREFIX, first!.id));
      await seq.refreshManifest();

      // 30 days after the early deletes were consolidated, the next consolidation moves the watermark over them.
      now += 28 * DAY + 60_000;
      await seq.commitBatch(entry(uniqueTag("w"), [live("fresh")]));
      await seq.flushL0ToR2();
      expect(seq.manifestV2!.tombstoneWatermark).toBe(earlyDeletes);
      expect(seq.manifestV2!.seqCheckpoints!.map((cp) => cp.seq)).toEqual([lateDelete, seq.manifest.headSeq]);

      const userRows = async () => {
        const { root, segments } = await resolved(store);
        const rows = new Map<string, Array<{ level: number; deleted: boolean }>>();
        for (const seg of segments.all) {
          for (const r of await segmentRows(store, seg)) {
            if (isSystemModel(r.key.model)) continue;
            rows.set(r.key.id, [...(rows.get(r.key.id) ?? []), { level: seg.level, deleted: isRowDeleted(r.row) }]);
          }
        }
        return { root, rows };
      };

      const [toL1] = await seq.compactLeveled({ force: true, l0FanIn: 100 });
      expect(toL1!.status).toBe("compacted");
      expect([toL1!.sourceLevel, toL1!.targetLevel]).toEqual([0, 1]);
      // "doomed": deleted long ago and no deeper segment covers its key: gone, tombstone and old copy.
      expect(toL1!.prunedTombstones).toBe(1);
      let state = await userRows();
      expect(state.rows.has(rid("doomed"))).toBe(false);
      // "shadowed": just as old, but L2 still holds a copy under it: the tombstone stays.
      expect(state.rows.get(rid("shadowed"))).toEqual([{ level: 1, deleted: true }, { level: 2, deleted: false }]);
      // "late": at the bottom for its key, but deleted after the watermark: stays.
      expect(state.rows.get(rid("late"))).toEqual([{ level: 1, deleted: true }]);
      expect(state.root.tombstoneWatermark).toBe(earlyDeletes);
      expect(await bootstrapTitles(store)).toEqual([[rid("fresh"), "fresh v1"], [rid("keeper"), "keeper v1"], [rid("zebra"), "zebra v1"]]);

      // A client offline since before the deletes still gets every one of them from the delta packs.
      const delta = await seq.readDelta(offlineSince, ["team:a"]);
      expect(delta.rebootstrapRequired).toBe(false);
      expect(delta.events.filter((e) => e.op.op === "delete").map((e) => e.op.id).sort()).toEqual([rid("doomed"), rid("late"), rid("shadowed")]);
      expect(delta.events.some((e) => e.op.op === "put" && e.op.id === rid("fresh"))).toBe(true);
      const cold = await v2Sequencer(store, undefined, { catchUpFactor: 1_000_000 }).readDelta(offlineSince, ["team:a"]);
      expect(cold.events.filter((e) => e.op.op === "delete").map((e) => e.op.id).sort()).toEqual([rid("doomed"), rid("late"), rid("shadowed")]);

      // Two more days: the late delete ages out as well, and the next compaction drops it.
      now += 2 * DAY;
      await seq.commitBatch(entry(uniqueTag("w"), [live("fresher")]));
      await seq.flushL0ToR2();
      expect(seq.manifestV2!.tombstoneWatermark).toBe(lateDelete);
      const [again] = await seq.compactLeveled({ force: true, l0FanIn: 100 });
      expect(again!.prunedTombstones).toBe(1);
      state = await userRows();
      expect(state.rows.has(rid("late"))).toBe(false);
      expect(state.rows.get(rid("shadowed"))).toEqual([{ level: 1, deleted: true }, { level: 2, deleted: false }]);
      expect(state.root.seqCheckpoints!.length).toBeLessThanOrEqual(MAX_SEQ_CHECKPOINTS);

      // A compaction run outside the sequencer derives the same watermark from the checkpoints
      // and its own clock; a disabled retention leaves it alone.
      const outside = new MemoryObjectStore();
      const other = v2Sequencer(outside, bunSqlite(), { tombstoneRetentionMs: null });
      await other.commitBatch(entry(uniqueTag("w"), [live("a"), live("x"), live("zz")]));
      await other.commitBatch(entry(uniqueTag("w"), [del(rid("x"))]));
      await other.flushL0ToR2();
      expect(other.manifestV2!.seqCheckpoints).toBeUndefined();
      const m = new ObjectManifestStore(outside, PREFIX);
      const loaded = (await m.load())!;
      await m.swap(loaded.etag, { ...loaded.manifest, seqCheckpoints: [{ seq: loaded.manifest.flushedSeq, atMs: now }] });
      const common = { store: outside, prefix: PREFIX, schema, codec, force: true };
      const kept = (await compactLeveledOnce({ ...common, options: { nowMs: now + 29 * DAY } }))!;
      expect(kept.prunedTombstones).toBe(0);
      expect(kept.manifest.seqCheckpoints).toHaveLength(1);
      await other.refreshManifest();
      await other.commitBatch(entry(uniqueTag("w"), [live("y")]));
      await other.flushL0ToR2();
      const off = (await compactLeveledOnce({ ...common, options: { nowMs: now + 31 * DAY, tombstoneRetentionMs: null } }))!;
      expect(off.prunedTombstones).toBe(0);
      await other.refreshManifest();
      // Like "y": inside the key range of the L1 segment holding the tombstone, so the merge reads it.
      await other.commitBatch(entry(uniqueTag("w"), [live("xx")]));
      await other.flushL0ToR2();
      const dropped = (await compactLeveledOnce({ ...common, options: { nowMs: now + 31 * DAY } }))!;
      expect(dropped.prunedTombstones).toBe(1);
      expect(dropped.manifest.tombstoneWatermark).toBe(loaded.manifest.flushedSeq);
      expect(dropped.manifest.seqCheckpoints).toBeUndefined();
    } finally {
      Date.now = realNow;
    }
  });
});

// -----------------------------------------------------------------------------
// Compaction checkpoints
// -----------------------------------------------------------------------------

describe("compaction checkpoints", () => {
  const LIFETIME = DEFAULT_CHECKPOINT_LIFETIME_MS;
  const BUCKET = LIFETIME / CHECKPOINT_BUCKETS;
  const DAY = 24 * 60 * 60 * 1000;

  /** Every object under `segments/`, `index/` and `manifests/`. */
  const dataKeys = (store: MemoryObjectStore) => store.keys().filter((k) => /\/(segments|index|manifests)\//.test(k)).sort();
  const checkpointObjects = (store: MemoryObjectStore) => store.keys().filter((k) => k.includes("/manifests/ckpt-")).sort();
  /** What `manifest.json` names itself. */
  const namedKeys = async (store: MemoryObjectStore) => [...(await manifestObjectKeys(store, PREFIX, (await resolved(store)).root))].sort();
  const present = async (store: MemoryObjectStore, keys: string[]) => {
    const found: string[] = [];
    for (const key of keys) if (await store.head(key)) found.push(key);
    return found.sort();
  };
  /** Live rows of a manifest's segments, oldest version first (deepest level, then `l0` in order). */
  async function titlesOf(store: MemoryObjectStore, segments: Awaited<ReturnType<typeof resolved>>["segments"]) {
    const merged = new Map<string, RowState>();
    const ordered = [...Array.from(segments.byLevel.keys()).sort((a, b) => b - a).flatMap((l) => segments.byLevel.get(l)!), ...segments.l0];
    for (const seg of ordered) {
      for (const { key, row } of await segmentRows(store, seg)) {
        if (isSystemModel(key.model)) continue;
        const prev = merged.get(key.id);
        merged.set(key.id, prev ? mergeRowStates(prev, row) : row);
      }
    }
    return Array.from(merged)
      .filter(([, row]) => !isRowDeleted(row))
      .map(([id, row]) => [id, row.fields.title?.kind === "scalar" ? row.fields.title.value : null] as [string, unknown])
      .sort((a, b) => a[0].localeCompare(b[0]));
  }
  /** Three consolidations of six rows each. */
  async function threeSegments(options: Parameters<typeof v2Sequencer>[2] = {}) {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite(), options);
    for (let round = 0; round < 3; round++) {
      await seq.commitBatch(entry(uniqueTag("c"), Array.from({ length: 6 }, (_, i) => put(rid(`i-${round}-${i}`), { title: `r${round} ${i}`, votes: i, teamId: "eng" }, ["team:a"]))));
      await seq.flushL0ToR2();
    }
    return { store, seq };
  }

  test("a step keeps what it replaced until its checkpoint expires; the sweeper then removes the checkpoint and deletes it", async () => {
    const { store } = await threeSegments();
    const before = await resolved(store);
    const beforeKeys = await namedKeys(store);
    const titles = await bootstrapTitles(store);
    const t0 = Date.now();

    const step = (await compactLeveledOncePinned({ store, prefix: PREFIX, schema, codec, force: true, options: { nowMs: t0 } }))!;
    expect(step.status).toBe("compacted");
    expect(step.deletedKeys).toEqual([]);
    expect([...step.pinnedKeys].sort()).toEqual(before.segments.all.map((s) => segmentObjectKey(PREFIX, s.id)).sort());

    // One small entry in `manifest.json`; the keys are in the checkpoint object.
    const { root } = await resolved(store);
    expect(root.checkpoints).toEqual([{ id: expect.any(String), createdAtMs: t0, expiresAtMs: t0 + LIFETIME }]);
    const cp = root.checkpoints![0]!;
    expect([...(await loadCheckpoint(store, PREFIX, cp.id)).keys].sort()).toEqual([...step.pinnedKeys].sort());
    for (const seg of before.segments.all) expect(serializeManifestV2(root)).not.toContain(seg.id);
    expect(parseManifestV2(serializeManifestV2(root))).toEqual(root);

    // Everything the previous manifest named is still there, next to what the new one names.
    expect(await present(store, beforeKeys)).toEqual(beforeKeys);
    expect(dataKeys(store)).toEqual([...new Set([...beforeKeys, ...(await namedKeys(store)), checkpointObjectKey(PREFIX, cp.id)])].sort());

    // The sweeper keeps it all while the checkpoint lives, whatever the grace.
    const early = await sweepOrphans(store, PREFIX, { graceMs: 0, nowMs: t0 + LIFETIME - 1 });
    expect(early.deleted).toEqual([]);
    expect(early.expiredCheckpoints).toEqual([]);
    // A fenced owner removes nothing, expired or not.
    const fenced = await sweepOrphans(store, PREFIX, { graceMs: 0, nowMs: t0 + LIFETIME, ownerEpoch: root.epoch - 1 });
    expect(fenced.deleted).toEqual([]);
    expect(fenced.expiredCheckpoints).toEqual([]);
    expect((await resolved(store)).root).toEqual(root);

    // Expired: the checkpoint leaves the manifest and what it kept goes. The
    // grace (for objects no manifest names yet) does not apply to them.
    const swept = await sweepOrphans(store, PREFIX, { graceMs: DAY, nowMs: t0 + LIFETIME });
    expect(swept.expiredCheckpoints).toEqual([cp.id]);
    expect([...swept.deleted].sort()).toEqual([...step.pinnedKeys, checkpointObjectKey(PREFIX, cp.id)].sort());
    const { checkpoints: _gone, ...rest } = root;
    expect((await resolved(store)).root).toEqual(rest);
    expect(serializeManifestV2((await resolved(store)).root)).not.toContain("checkpoints");
    expect(dataKeys(store)).toEqual(await namedKeys(store));
    expect(await bootstrapTitles(store)).toEqual(titles);
    expect((await sweepOrphans(store, PREFIX, { graceMs: 0, nowMs: t0 + 2 * LIFETIME })).deleted).toEqual([]);
  });

  test("a dry run reports what an expired checkpoint kept and changes nothing; each kind decides for its own objects", async () => {
    const { store } = await threeSegments();
    const t0 = Date.now();
    const step = (await compactLeveledOncePinned({ store, prefix: PREFIX, schema, codec, force: true, options: { nowMs: t0 } }))!;
    const cp = (await resolved(store)).root.checkpoints![0]!;
    const cpKey = checkpointObjectKey(PREFIX, cp.id);
    expect(orphanKindOf(PREFIX, cpKey)).toBe("manifests");
    const pinnedSegments = step.pinnedKeys.filter((k) => orphanKindOf(PREFIX, k) === "segments").sort();
    const pinnedOther = step.pinnedKeys.filter((k) => orphanKindOf(PREFIX, k) !== "segments").sort();
    expect(pinnedSegments).toHaveLength(3);
    const snapshot = async () => ({ manifest: await (await store.get(`${PREFIX}/manifest.json`))!.text(), keys: dataKeys(store) });
    const untouched = await snapshot();
    const expired = { graceMs: 0, nowMs: t0 + LIFETIME };

    // Dry run: the manifest keeps its checkpoint and every object stays.
    const dry = await sweepOrphans(store, PREFIX, { ...expired, dryRun: true });
    expect(dry.deleted).toEqual([]);
    expect(dry.expiredCheckpoints).toEqual([]);
    expect([...dry.wouldDelete].sort()).toEqual([...step.pinnedKeys, cpKey].sort());
    expect([...dry.byKind.segments.wouldDelete].sort()).toEqual(pinnedSegments);
    expect(dry.byKind.manifests.wouldDelete).toContain(cpKey);
    expect(await snapshot()).toEqual(untouched);

    // `manifests` is what removes checkpoints: off, or the only dry-run kind, and the checkpoint stays.
    const off = await sweepOrphans(store, PREFIX, { ...expired, kinds: { manifests: false } });
    expect([off.deleted, off.wouldDelete, off.expiredCheckpoints]).toEqual([[], [], []]);
    const dryManifests = await sweepOrphans(store, PREFIX, { ...expired, kinds: { manifests: { dryRun: true } } });
    expect([dryManifests.deleted, dryManifests.expiredCheckpoints]).toEqual([[], []]);
    expect(dryManifests.wouldDelete).toContain(cpKey);
    // Segments are swept for real here, so the dry run of `manifests` does not speak for them.
    expect(dryManifests.byKind.segments).toEqual({ deleted: [], wouldDelete: [] });
    expect(await snapshot()).toEqual(untouched);

    // The checkpoint goes for real while `segments` only reports: its segments stay, now named by nothing.
    const mixed = await sweepOrphans(store, PREFIX, { ...expired, kinds: { segments: { dryRun: true } } });
    expect(mixed.expiredCheckpoints).toEqual([cp.id]);
    expect([...mixed.deleted].sort()).toEqual([...pinnedOther, cpKey].sort());
    expect([...mixed.wouldDelete].sort()).toEqual(pinnedSegments);
    expect((await resolved(store)).root.checkpoints).toBeUndefined();
    expect(await present(store, pinnedSegments)).toEqual(pinnedSegments);

    // A real sweep of every kind finishes the job.
    const real = await sweepOrphans(store, PREFIX, expired);
    expect([...real.deleted].sort()).toEqual(pinnedSegments);
    expect(dataKeys(store)).toEqual(await namedKeys(store));
  });

  test("steps delete what expired themselves, and the list stays short however often compaction runs", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    const replacedAt = new Map<string, number>();
    let now = Date.now();
    let mostEntries = 0;
    let mostKeysInOneEntry = 0;
    let firstStepKeys = 0;
    const steps = 24;
    for (let i = 0; i < steps; i++) {
      await seq.commitBatch(entry(uniqueTag("b"), [put(rid(`i-${pad(i % 7)}`), { title: `round ${i}`, votes: i }, ["team:a"]), put(rid(`j-${pad(i)}`), { title: "kept", votes: 1 }, ["team:a"])]));
      await seq.flushL0ToR2();
      const step = (await compactLeveledOncePinned({ store, prefix: PREFIX, schema, codec, force: true, options: { nowMs: now } }))!;
      expect(step.status).toBe("compacted");
      expect(step.pinnedKeys.length).toBeGreaterThan(0);
      if (i === 0) firstStepKeys = step.pinnedKeys.length;
      for (const key of step.pinnedKeys) replacedAt.set(key, now);

      const { root } = await resolved(store);
      const entries = root.checkpoints ?? [];
      mostEntries = Math.max(mostEntries, entries.length);
      // Every checkpoint object in the store is listed, and none is missing.
      expect(checkpointObjects(store)).toEqual(entries.map((cp) => checkpointObjectKey(PREFIX, cp.id)).sort());
      for (const cp of entries) mostKeysInOneEntry = Math.max(mostKeysInOneEntry, (await loadCheckpoint(store, PREFIX, cp.id)).keys.length);
      for (const [key, at] of replacedAt) {
        const there = (await store.head(key)) !== null;
        // Kept for the lifetime, and at most one bucket longer.
        if (now - at < LIFETIME) expect(there, `${key} replaced ${now - at} ms ago`).toBe(true);
        if (now - at >= LIFETIME + BUCKET) expect(there, `${key} replaced ${now - at} ms ago`).toBe(false);
      }
      now += LIFETIME / 10;
    }
    // 24 steps over 2.4 lifetimes: entries are shared per bucket, never one per step.
    expect(mostEntries).toBeGreaterThan(2);
    expect(mostEntries).toBeLessThanOrEqual(CHECKPOINT_BUCKETS + 2);
    expect(mostKeysInOneEntry).toBeGreaterThan(firstStepKeys);
    expect(Array.from(replacedAt.values()).filter((at) => now - at >= LIFETIME + BUCKET).length).toBeGreaterThan(10);
    await seq.refreshManifest();
    expect(new Map(await bootstrapTitles(store)).size).toBe(7 + steps);
  });

  test("a rebased swap carries its checkpoint, shares the entry of a compaction that landed meanwhile, and an aborted step leaves none", async () => {
    const { store, seq } = await threeSegments();
    // A consolidation lands before the swap: same checkpoint object, second attempt.
    const rebased = (await compactLeveledOncePinned({
      store,
      prefix: PREFIX,
      schema,
      codec,
      options: { l0FanIn: 3 },
      beforeSwap: async (attempt) => {
        if (attempt !== 1) return;
        await seq.commitBatch(entry(uniqueTag("c"), [put(rid("i-late"), { title: "late", votes: 1, teamId: "eng" }, ["team:a"])]));
        await seq.flushL0ToR2();
      },
    }))!;
    expect(rebased.status).toBe("compacted");
    expect(rebased.swapAttempts).toBe(2);
    let { root } = await resolved(store);
    expect(root.l0).toHaveLength(1);
    expect(root.checkpoints).toHaveLength(1);
    expect(checkpointObjects(store)).toEqual([checkpointObjectKey(PREFIX, root.checkpoints![0]!.id)]);
    expect([...(await loadCheckpoint(store, PREFIX, root.checkpoints![0]!.id)).keys].sort()).toEqual([...rebased.pinnedKeys].sort());

    // An index compaction lands before a row compaction's swap: the row step
    // rebases and both sets of replaced objects end up in one entry.
    await seq.commitBatch(entry(uniqueTag("c"), [put(rid("i-more"), { title: "more", votes: 2, teamId: "ops" }, ["team:a"])]));
    await seq.flushL0ToR2();
    let index: Awaited<ReturnType<typeof compactIndexOnce>> = null;
    const rows = (await compactLeveledOncePinned({
      store,
      prefix: PREFIX,
      schema,
      codec,
      force: true,
      beforeSwap: async (attempt) => {
        if (attempt === 1) index = await compactIndexOnce({ store, prefix: PREFIX, schema, codec, options: { force: true } });
      },
    }))!;
    expect(index!.status).toBe("compacted");
    expect(index!.pinnedKeys.length).toBeGreaterThan(0);
    expect(index!.deletedKeys).toEqual([]);
    expect(rows.status).toBe("compacted");
    expect(rows.swapAttempts).toBe(2);
    ({ root } = await resolved(store));
    expect(root.checkpoints).toHaveLength(1);
    expect(checkpointObjects(store)).toEqual([checkpointObjectKey(PREFIX, root.checkpoints![0]!.id)]);
    const all = [...rebased.pinnedKeys, ...index!.pinnedKeys, ...rows.pinnedKeys].sort();
    expect([...(await loadCheckpoint(store, PREFIX, root.checkpoints![0]!.id)).keys].sort()).toEqual(all);
    expect(await present(store, all)).toEqual(all);

    // Two compactions race for the same l0: the loser leaves no checkpoint object behind.
    await seq.commitBatch(entry(uniqueTag("c"), [put(rid("i-race"), { title: "race", votes: 3, teamId: "eng" }, ["team:a"])]));
    await seq.flushL0ToR2();
    let winner: Awaited<ReturnType<typeof compactLeveledOncePinned>> = null;
    const loser = (await compactLeveledOncePinned({
      store,
      prefix: PREFIX,
      schema,
      codec,
      force: true,
      beforeSwap: async (attempt) => {
        if (attempt === 1) winner = await compactLeveledOncePinned({ store, prefix: PREFIX, schema, codec, force: true });
      },
    }))!;
    expect(winner!.status).toBe("compacted");
    expect(loser.status).toBe("aborted");
    expect(loser.pinnedKeys).toEqual([]);
    ({ root } = await resolved(store));
    expect(checkpointObjects(store)).toEqual(root.checkpoints!.map((cp) => checkpointObjectKey(PREFIX, cp.id)).sort());
    expect(dataKeys(store)).toEqual([...new Set([...(await namedKeys(store)), ...all, ...winner!.pinnedKeys, ...checkpointObjects(store)])].sort());
    // Nothing is an orphan: every object is named by the manifest or pinned.
    expect((await sweepOrphans(store, PREFIX, { graceMs: 0 })).deleted).toEqual([]);
    expect(new Map(await bootstrapTitles(store)).size).toBe(21);
  });

  test("the sequencer reclaims on its own: at the next compaction, consolidation, or reclaimCheckpoints()", async () => {
    // No `autoCompaction`: reclaiming does not depend on it.
    const lifetime = 60_000;
    const { store, seq } = await threeSegments({ checkpointLifetimeMs: lifetime });
    const realNow = Date.now;
    onTestFinished(() => {
      Date.now = realNow;
    });
    let ahead = 0;
    Date.now = () => realNow() + ahead;
    const replaced = await namedKeys(store);
    // The legacy compactor swaps through `commitCompaction`, which pins what it removes.
    await compactWorkspaceR2({ workspaceId: "ws", schema, r2: store, sequencer: seq, codec });
    expect(seq.manifestV2!.checkpoints).toHaveLength(1);
    expect(await present(store, replaced)).toEqual(replaced);
    ahead += 2 * lifetime;
    await seq.reclaimCheckpoints();
    expect(seq.manifestV2!.checkpoints).toBeUndefined();
    expect(dataKeys(store)).toEqual(await namedKeys(store));

    // A forced compaction pins; a consolidation after the lifetime reclaims
    // although no compaction is due.
    await seq.commitBatch(entry(uniqueTag("c"), [put(rid("i-x"), { title: "x", votes: 1, teamId: "eng" }, ["team:a"])]));
    await seq.flushL0ToR2();
    await seq.compactLeveled({ force: true });
    // Rows and index were merged.
    expect(seq.manifestV2!.checkpoints!.length).toBeGreaterThan(0);
    expect(dataKeys(store).length).toBeGreaterThan((await namedKeys(store)).length);
    ahead += 2 * lifetime;
    await seq.commitBatch(entry(uniqueTag("c"), [put(rid("i-y"), { title: "y", votes: 1, teamId: "eng" }, ["team:a"])]));
    await seq.flushL0ToR2();
    expect(seq.manifestV2!.l0).toHaveLength(1);
    expect(seq.manifestV2!.checkpoints).toBeUndefined();
    expect(dataKeys(store)).toEqual(await namedKeys(store));
    expect(new Map(await bootstrapTitles(store)).size).toBe(20);
  });

  test("createCheckpoint pins a manifest as it is: compactions keep its objects until it is released", async () => {
    expect(await createCheckpoint(new MemoryObjectStore(), PREFIX)).toBeNull();
    // Compactions here delete at once (lifetime 0): only the snapshot keeps anything.
    const { store, seq } = await threeSegments();
    await seq.compactLeveled({ force: true });
    await seq.commitBatch(entry(uniqueTag("c"), [patch(rid("i-0-0"), { title: "second version" })]));
    await seq.flushL0ToR2();

    const titles = await bootstrapTitles(store);
    const pinnedKeys = await namedKeys(store);
    const snap = (await createCheckpoint(store, PREFIX, { name: "backup" }))!;
    expect(snap.checkpoint).toEqual({ id: expect.any(String), createdAtMs: expect.any(Number), kind: "snapshot", name: "backup" });
    expect(snap.manifest.checkpoints).toBeUndefined();
    expect((await resolved(store)).root).toEqual({ ...snap.manifest, checkpoints: [snap.checkpoint] });

    // Writes and compactions of rows and index go on.
    await seq.commitBatch(entry(uniqueTag("c"), [patch(rid("i-0-0"), { title: "third version" }), del(rid("i-1-1")), put(rid("i-new"), { title: "new", votes: 1, teamId: "eng" }, ["team:a"])]));
    await seq.flushL0ToR2();
    const lateSegment = segmentObjectKey(PREFIX, seq.manifestV2!.l0.at(-1)!.id);
    const [step] = await seq.compactLeveled({ force: true });
    // What the snapshot names stays; the segment written after it goes at once.
    expect(step!.deletedKeys).toEqual([lateSegment]);
    expect(step!.pinnedKeys.length).toBeGreaterThan(0);
    expect(await present(store, pinnedKeys)).toEqual(pinnedKeys);
    // Rows and index were rewritten: only the snapshot still names most of its objects.
    const named = await namedKeys(store);
    const onlySnapshot = pinnedKeys.filter((k) => !named.includes(k));
    expect(onlySnapshot.length).toBeGreaterThan(pinnedKeys.length / 2);
    expect(new Map(await bootstrapTitles(store)).get(rid("i-0-0"))).toBe("third version");

    // The snapshot reads as the workspace was, and never expires on its own.
    const view = (await readCheckpoint(store, PREFIX, "backup"))!;
    expect(view.checkpoint).toEqual(snap.checkpoint);
    expect(view.manifest).toEqual(snap.manifest);
    expect(view.view.headSeq).toBe(snap.manifest.flushedSeq);
    expect(await titlesOf(store, view.segments)).toEqual(titles);
    expect((await readCheckpoint(store, PREFIX, snap.checkpoint.id))!.manifest).toEqual(snap.manifest);
    expect(await readCheckpoint(store, PREFIX, "other")).toBeNull();
    expect((await sweepOrphans(store, PREFIX, { graceMs: 0, nowMs: Date.now() + 365 * DAY })).deleted).toEqual([]);

    // Released: what only the snapshot kept is deleted, the live data stays.
    const live = await bootstrapTitles(store);
    const released = await releaseCheckpoint(store, PREFIX, "backup");
    expect(released.removed).toEqual([snap.checkpoint]);
    expect([...released.deleted].sort()).toEqual([...onlySnapshot, checkpointObjectKey(PREFIX, snap.checkpoint.id)].sort());
    expect((await resolved(store)).root.checkpoints).toBeUndefined();
    expect(dataKeys(store)).toEqual(await namedKeys(store));
    expect(await bootstrapTitles(store)).toEqual(live);
    expect(await readCheckpoint(store, PREFIX, "backup")).toBeNull();
    expect(await releaseCheckpoint(store, PREFIX, "backup")).toEqual({ removed: [], deleted: [], wouldDelete: [] });
  });

  test("a snapshot with a lifetime expires, and an object two checkpoints pin goes with the last of them", async () => {
    const { store, seq } = await threeSegments();
    const t0 = Date.now();
    const pinnedKeys = await namedKeys(store);
    const snap = (await createCheckpoint(store, PREFIX, { lifetimeMs: 2 * LIFETIME, nowMs: t0 }))!;
    expect(snap.checkpoint.expiresAtMs).toBe(t0 + 2 * LIFETIME);
    // The compaction's own checkpoint pins the same segments.
    const step = (await compactLeveledOncePinned({ store, prefix: PREFIX, schema, codec, force: true, options: { nowMs: t0 } }))!;
    expect(step.pinnedKeys.every((k) => pinnedKeys.includes(k))).toBe(true);
    await seq.refreshManifest();
    expect(seq.manifestV2!.checkpoints).toHaveLength(2);

    // The compaction's checkpoint expires first: the snapshot still holds every object.
    const first = await sweepOrphans(store, PREFIX, { graceMs: 0, nowMs: t0 + LIFETIME });
    expect(first.expiredCheckpoints).toHaveLength(1);
    expect(first.deleted.filter((k) => !k.includes("/manifests/ckpt-"))).toEqual([]);
    expect(await present(store, pinnedKeys)).toEqual(pinnedKeys);
    expect((await readCheckpoint(store, PREFIX, snap.checkpoint.id, { nowMs: t0 + 2 * LIFETIME - 1 }))!.manifest).toEqual(snap.manifest);
    expect(await readCheckpoint(store, PREFIX, snap.checkpoint.id, { nowMs: t0 + 2 * LIFETIME })).toBeNull();

    const second = await sweepOrphans(store, PREFIX, { graceMs: 0, nowMs: t0 + 2 * LIFETIME });
    expect(second.expiredCheckpoints).toEqual([snap.checkpoint.id]);
    // The segments are gone; the index files the manifest still names are not.
    const named = await namedKeys(store);
    expect(await present(store, pinnedKeys)).toEqual(pinnedKeys.filter((k) => named.includes(k)));
    expect(await present(store, step.pinnedKeys)).toEqual([]);
    expect(dataKeys(store)).toEqual(named);
    expect(new Map(await bootstrapTitles(store)).size).toBe(18);
  });

  test("manifest.json drops malformed checkpoint entries and does not write an empty list", () => {
    const base: ManifestV2 = { formatVersion: 3, index: emptyManifestIndex(), epoch: 0, compactorEpoch: 0, flushedSeq: 0, l0: [], levels: null, tombstoneWatermark: 0, schemaVersion: 1 };
    const cp = { id: "a", createdAtMs: 1, expiresAtMs: 2 };
    const snap = { id: "b", createdAtMs: 3, kind: "snapshot" as const, name: "backup" };
    expect(parseManifestV2(serializeManifestV2({ ...base, checkpoints: [cp, snap] })).checkpoints).toEqual([cp, snap]);
    expect(serializeManifestV2({ ...base, checkpoints: [] })).not.toContain("checkpoints");
    expect(parseManifestV2({ ...base, checkpoints: [null, { id: 7 }, { id: "c" }, { ...cp, kind: "other", keys: ["x"] }] }).checkpoints).toEqual([cp]);
  });
});
