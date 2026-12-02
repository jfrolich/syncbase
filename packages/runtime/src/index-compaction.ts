/**
 * RFC 0003 Phase 4a: compaction of the server's search index, and reindex.
 *
 * Index files form their own leveled tree (RFC 0003 section 6.3): `l0`
 * files from consolidation (`manifest.index.l0`), then levels of files with
 * disjoint posting-key ranges listed by an immutable
 * `manifests/idx-<id>.json` (`manifest.index.levels`). Rust picks each step
 * (`indexPickJob`), merges with a resumable `IndexMergeJob` over range reads
 * (`runIndexMerge`), and computes the swap (`indexRebase`); this module
 * moves the bytes and CAS-swaps `manifest.json`.
 *
 * - A step is rebased onto a manifest that only gained `l0` files and row
 *   segments meanwhile (consolidations); anything else aborts it and its
 *   outputs are deleted.
 * - `__del` lists are dropped only by a merge of every file (`force`, or a
 *   step whose inputs happen to be all files).
 * - A reindex (section 8.3) runs when `manifest.index.schema` is not the
 *   fingerprint of the server's schema and schema version and no row
 *   migration is pending: every flushed row is streamed with its stored
 *   document id (k-way merge over range reads, as row compaction) into sorted
 *   runs that an interleaving merge joins. Ids are kept, so consolidations
 *   that land meanwhile stay valid and the swap rebases onto them.
 *
 * Memory of a merge: per input one read-ahead window plus the blocks of the
 * key being merged, the delete set, and one output file (cut at
 * `maxFileBytes`). A reindex adds one data block per row stream and one run
 * (`runBudgetBytes`, 8 MB of postings by default); runs are merged at most
 * `RUN_FAN_IN` at a time.
 */

import {
  type DeclarativeMigration,
  type MigrationRegistry,
  type SchemaDescriptor,
  type SchemaMigration,
  rowStateToRustJson,
  toMigrationRegistry,
} from "@syncbase/client";
import type { SegmentCodec, SegmentMeta } from "./bindings.ts";
import { chainSegments, mergeSortedStreams, segmentBlocks } from "./leveled-compaction.ts";
import {
  type LevelsManifestCache,
  type ManifestV2,
  ObjectManifestStore,
  resolveAllSegments,
  segmentObjectKey,
  toManifestV2,
  uniqueObjectId,
} from "./manifest-v2.ts";
import { type ObjectStoreLike, objectStoreAsR2Bucket } from "./object-store.ts";
import {
  type IndexCompactionOptions,
  type IndexFileMeta,
  type IndexJob,
  type IndexLevelsCache,
  type ManifestIndex,
  type MergeIo,
  type SyncbaseIndexWasm,
  footerCacheFor,
  indexObjectKey,
  parseManifestIndex,
  putIndexFile,
  resolveIndexLevels,
  runIndexMerge,
  writeIndexLevels,
} from "./search-index.ts";
import { isRangeReadableCodec, resolveDefaultSegmentCodec } from "./wasm-codec.ts";

/** Reindex runs merged at once; more are first merged in groups. */
export const RUN_FAN_IN = 16;
const ROWS_PER_CALL = 256;

export interface IndexCompactionStepOptions extends IndexCompactionOptions {
  /** Largest range one read of an input covers (default 256 KB). */
  readAheadBytes?: number;
  /** Postings buffered per reindex run before it is written (default 8 MB). */
  runBudgetBytes?: number;
}

export interface CompactIndexParams {
  store: ObjectStoreLike;
  prefix: string;
  schema: SchemaDescriptor;
  /** A codec with the search index exports (the WASM codec). Without one nothing runs. */
  codec?: SegmentCodec;
  options?: IndexCompactionStepOptions;
  /** Schema version the server runs at (default: the manifest's). */
  schemaVersion?: number;
  /** Row migrations: a reindex waits until no segment needs one. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  levelsCache?: LevelsManifestCache;
  indexLevelsCache?: IndexLevelsCache;
  /** How often a swap that lost to a consolidation is rebased (default 8). */
  maxSwapAttempts?: number;
  /** Runs before every swap attempt (tests interleave writes here). */
  beforeSwap?: (attempt: number) => Promise<void> | void;
}

export interface IndexCompactionResult {
  /** `"aborted"`: the manifest changed other than by consolidation; outputs were deleted. */
  status: "compacted" | "aborted";
  kind: "merge" | "reindex";
  sourceLevel: number;
  targetLevel: number;
  /** The step merged every file of the index (delete lists dropped). */
  whole: boolean;
  inputs: IndexFileMeta[];
  outputs: IndexFileMeta[];
  /** Index bytes read (ranges) and written (files, runs and the levels object). */
  bytesRead: number;
  bytesWritten: number;
  objectsWritten: number;
  io: MergeIo;
  /** Reindex: live documents and runs written. */
  docs?: number;
  runs?: number;
  manifest: ManifestV2;
  etag: string;
  swapAttempts: number;
  deletedKeys: string[];
}

function wasmOf(codec: SegmentCodec): SyncbaseIndexWasm | null {
  return isRangeReadableCodec(codec) && codec.searchIndex ? codec.searchIndex : null;
}

/** True when the index was built for another schema (or version) than `fingerprint`. */
export function indexNeedsReindex(index: ManifestIndex, fingerprint: string, hasRows: boolean): boolean {
  if (index.schema === fingerprint) return false;
  return hasRows || index.l0.length > 0 || index.levels !== null;
}

/** Run one index compaction step (or a reindex) if one is due; `null` otherwise. */
export async function compactIndexOnce(params: CompactIndexParams): Promise<IndexCompactionResult | null> {
  const codec = params.codec ?? (await resolveDefaultSegmentCodec());
  const wasm = wasmOf(codec);
  if (!wasm) return null;
  const { store, prefix } = params;
  const manifestStore = new ObjectManifestStore(store, prefix);
  const loaded = await manifestStore.load();
  if (!loaded) return null;
  const base = loaded.manifest;
  const schemaJson = JSON.stringify(params.schema);
  const targetVersion = Math.max(1, params.schemaVersion ?? base.schemaVersion ?? 1);
  const fingerprint = wasm.indexSchemaFingerprint(schemaJson, targetVersion);
  const segments = await resolveAllSegments(store, prefix, base, params.levelsCache ? { cache: params.levelsCache } : {});
  const levelFiles = await resolveIndexLevels(store, base.index, params.indexLevelsCache);
  const registry = toMigrationRegistry(params.migrations);
  const migrationPending = segments.all.some(
    (s) => (s.schemaVersion ?? 1) < targetVersion && registry.canMigrate(s.schemaVersion ?? 1, targetVersion),
  );
  const hasRows = segments.all.length > 0;
  if (!migrationPending && indexNeedsReindex(base.index, fingerprint, hasRows)) {
    return reindex({ ...params, codec, wasm, base, etag: loaded.etag, segments: segments.all, levelFiles, fingerprint, schemaJson });
  }

  const opts = params.options ?? {};
  const maxFileBytes = Math.max(1, opts.maxFileBytes ?? 16 * 1024 * 1024);
  const jobJson = wasm.indexPickJob(
    JSON.stringify(base.index.l0),
    JSON.stringify(levelFiles),
    JSON.stringify({
      l0FanIn: Math.max(1, opts.l0FanIn ?? 8),
      maxFileBytes,
      levelSizeMultiplier: Math.max(2, opts.levelSizeMultiplier ?? 8),
      force: opts.force === true,
    }),
  );
  const job = JSON.parse(jobJson) as IndexJob | null;
  if (!job) return null;

  const allFiles = [...levelFiles, ...base.index.l0];
  const footerCache = footerCacheFor(wasm, store, prefix);
  const runId = uniqueObjectId();
  const specJson = wasm.indexJobMergeSpec(
    jobJson,
    JSON.stringify(allFiles),
    schemaJson,
    `idx-l${job.targetLevel}-${runId}`,
    maxFileBytes,
    opts.readAheadBytes ?? null,
  );
  const uploaded: string[] = [];
  let merged: Awaited<ReturnType<typeof runIndexMerge>>;
  let levelsKey: string | null = null;
  let levelsBytes = 0;
  try {
    merged = await runIndexMerge({ wasm, store, prefix, specJson, footerCache, uploaded });
    const nextLevels = JSON.parse(
      wasm.indexLevelsAfterJob(JSON.stringify(levelFiles), jobJson, JSON.stringify(merged.outputs)),
    ) as IndexFileMeta[];
    if (nextLevels.length > 0) {
      levelsKey = await writeIndexLevels(store, prefix, runId, nextLevels);
      uploaded.push(levelsKey);
      levelsBytes = JSON.stringify(nextLevels).length;
    }
  } catch (err) {
    if (uploaded.length > 0) await store.delete(uploaded).catch(() => {});
    throw err;
  }

  const inputs = job.inputs.flat();
  const baseL0 = new Set(base.index.l0.map((f) => f.id));
  const removedL0 = inputs.filter((f) => baseL0.has(f.id)).map((f) => f.id);
  const swap = await swapIndex({
    wasm,
    manifestStore,
    base,
    etag: loaded.etag,
    removedL0,
    levelsKey,
    reindexJson: null,
    maxAttempts: params.maxSwapAttempts,
    beforeSwap: params.beforeSwap,
  });
  const common = {
    kind: "merge" as const,
    sourceLevel: job.sourceLevel,
    targetLevel: job.targetLevel,
    whole: job.whole,
    inputs,
    bytesRead: merged.io.bytes,
    io: merged.io,
    swapAttempts: swap.attempts,
  };
  if (!swap.swapped) {
    await store.delete(uploaded).catch(() => {});
    return {
      ...common,
      status: "aborted",
      outputs: [],
      bytesWritten: 0,
      objectsWritten: 0,
      manifest: swap.manifest,
      etag: swap.etag,
      deletedKeys: [],
    };
  }
  const deletedKeys = [
    ...inputs.map((f) => indexObjectKey(prefix, f.id)),
    ...(base.index.levels && base.index.levels !== levelsKey ? [base.index.levels] : []),
  ];
  if (deletedKeys.length > 0) await store.delete(deletedKeys);
  return {
    ...common,
    status: "compacted",
    outputs: merged.outputs,
    bytesWritten: merged.bytesWritten + levelsBytes,
    objectsWritten: merged.outputs.length + (levelsKey ? 1 : 0),
    manifest: swap.manifest,
    etag: swap.etag,
    deletedKeys,
  };
}

/**
 * CAS-swap `manifest.json` to `base`'s index with `removedL0` out of `l0`
 * and `levels` set to `levelsKey`, rebased onto manifests that only gained
 * `l0` files (Rust `rebase_index`).
 */
async function swapIndex(p: {
  wasm: SyncbaseIndexWasm;
  manifestStore: ObjectManifestStore;
  base: ManifestV2;
  etag: string;
  removedL0: string[];
  levelsKey: string | null;
  reindexJson: string | null;
  maxAttempts?: number;
  beforeSwap?: (attempt: number) => Promise<void> | void;
}): Promise<{ swapped: boolean; manifest: ManifestV2; etag: string; attempts: number }> {
  const maxAttempts = Math.max(1, p.maxAttempts ?? 8);
  let current = p.base;
  let etag = p.etag;
  let attempts = 0;
  while (attempts < maxAttempts) {
    attempts++;
    await p.beforeSwap?.(attempts);
    if (current.epoch !== p.base.epoch) break;
    const rebased = JSON.parse(
      p.wasm.indexRebase(
        JSON.stringify(p.base.index),
        JSON.stringify(current.index),
        JSON.stringify(p.removedL0),
        p.levelsKey,
        p.reindexJson,
      ),
    ) as ManifestIndex | null;
    if (!rebased) break;
    const next: ManifestV2 = { ...toManifestV2(current), index: parseManifestIndex(rebased) };
    const res = await p.manifestStore.swap(etag, next);
    if (res !== "conflict") return { swapped: true, manifest: next, etag: res.etag, attempts };
    const latest = await p.manifestStore.load();
    if (!latest) break;
    current = latest.manifest;
    etag = latest.etag;
  }
  return { swapped: false, manifest: toManifestV2(current), etag, attempts };
}

async function reindex(
  p: CompactIndexParams & {
    codec: SegmentCodec;
    wasm: SyncbaseIndexWasm;
    base: ManifestV2;
    etag: string;
    segments: SegmentMeta[];
    levelFiles: IndexFileMeta[];
    fingerprint: string;
    schemaJson: string;
  },
): Promise<IndexCompactionResult> {
  const { store, prefix, wasm, base } = p;
  const opts = p.options ?? {};
  const maxFileBytes = Math.max(1, opts.maxFileBytes ?? 16 * 1024 * 1024);
  const readAhead = opts.readAheadBytes;
  const r2 = objectStoreAsR2Bucket(store);
  const runId = uniqueObjectId();
  const uploaded: string[] = [];
  let bytesWritten = 0;
  let bytesRead = 0;
  const io: MergeIo = { rounds: 0, requests: 0, bytes: 0, peakBlockBytes: 0, deletedIds: 0 };
  const builder = new wasm.WasmIndexRunBuilder(p.schemaJson, opts.runBudgetBytes ?? null);
  let chains: IndexFileMeta[][] = [];
  let runNum = 0;
  let outputs: IndexFileMeta[] = [];
  let levelsKey: string | null = null;
  let result: { stats: unknown; nextDocId: Record<string, number>; docs: number; runs: number };
  try {
    const takeRun = async () => {
      const run = builder.takeRun(`idx-run-${runId}-${String(runNum++).padStart(4, "0")}`);
      if (!run) return;
      const [metaJson, bytes] = run;
      const meta = JSON.parse(metaJson) as IndexFileMeta;
      uploaded.push(await putIndexFile(store, prefix, meta.id, bytes));
      bytesWritten += bytes.byteLength;
      chains.push([meta]);
    };
    // Every flushed row, merged over its versions, in key order (one data
    // block per stream in memory, as row compaction).
    const streams = chainSegments([...p.segments]).map((chain) =>
      (async function* () {
        for (const seg of chain) yield* segmentBlocks(store, r2, p.codec, segmentObjectKey(prefix, seg.id), readAhead);
      })(),
    );
    let batch: unknown[] = [];
    const flushBatch = async () => {
      if (batch.length === 0) return;
      builder.add(JSON.stringify(batch));
      batch = [];
      if (builder.isFull()) await takeRun();
    };
    await mergeSortedStreams(streams, async (item) => {
      batch.push([item.key, rowStateToRustJson(item.row), item.docId ?? null]);
      if (batch.length >= ROWS_PER_CALL) await flushBatch();
    });
    await flushBatch();
    await takeRun();
    result = JSON.parse(builder.resultJson());

    // Join the runs: groups of at most RUN_FAN_IN, then the final merge.
    const targetLevel = Math.max(1, ...p.levelFiles.map((f) => f.level));
    const footerCache = footerCacheFor(wasm, store, prefix);
    let round = 0;
    while (chains.length > 0) {
      const final = chains.length <= RUN_FAN_IN;
      const groups: IndexFileMeta[][][] = [];
      for (let i = 0; i < chains.length; i += RUN_FAN_IN) groups.push(chains.slice(i, i + RUN_FAN_IN));
      const next: IndexFileMeta[][] = [];
      for (const [g, group] of groups.entries()) {
        const idPrefix = final ? `idx-l${targetLevel}-${runId}` : `idx-rm${round}-${g}-${runId}`;
        const specJson = wasm.indexRunsMergeSpec(
          JSON.stringify(group),
          p.schemaJson,
          final ? targetLevel : 0,
          idPrefix,
          maxFileBytes,
          readAhead ?? null,
        );
        const merged = await runIndexMerge({ wasm, store, prefix, specJson, footerCache, uploaded });
        bytesRead += merged.io.bytes;
        bytesWritten += merged.bytesWritten;
        io.rounds += merged.io.rounds;
        io.requests += merged.io.requests;
        io.bytes += merged.io.bytes;
        io.peakBlockBytes = Math.max(io.peakBlockBytes, merged.io.peakBlockBytes);
        // Consumed runs are not needed any more.
        const consumed = group.flat().map((f) => indexObjectKey(prefix, f.id));
        await store.delete(consumed);
        for (const k of consumed) uploaded.splice(uploaded.indexOf(k), 1);
        if (final) outputs = merged.outputs;
        else next.push(merged.outputs);
      }
      if (final) break;
      chains = next;
      round++;
    }
    if (outputs.length > 0) {
      levelsKey = await writeIndexLevels(store, prefix, runId, outputs);
      uploaded.push(levelsKey);
    }
  } catch (err) {
    if (uploaded.length > 0) await store.delete(uploaded).catch(() => {});
    throw err;
  } finally {
    builder.free?.();
  }

  const swap = await swapIndex({
    wasm,
    manifestStore: new ObjectManifestStore(store, prefix),
    base,
    etag: p.etag,
    removedL0: base.index.l0.map((f) => f.id),
    levelsKey,
    reindexJson: JSON.stringify({ stats: result.stats, nextDocId: result.nextDocId, schema: p.fingerprint }),
    maxAttempts: p.maxSwapAttempts,
    beforeSwap: p.beforeSwap,
  });
  const inputs = [...p.levelFiles, ...base.index.l0];
  const common = {
    kind: "reindex" as const,
    sourceLevel: 0,
    targetLevel: outputs[0]?.level ?? 1,
    whole: true,
    inputs,
    bytesRead,
    io,
    docs: result.docs,
    runs: result.runs,
    swapAttempts: swap.attempts,
  };
  if (!swap.swapped) {
    await store.delete(uploaded).catch(() => {});
    return {
      ...common,
      status: "aborted",
      outputs: [],
      bytesWritten: 0,
      objectsWritten: 0,
      manifest: swap.manifest,
      etag: swap.etag,
      deletedKeys: [],
    };
  }
  const deletedKeys = [
    ...inputs.map((f) => indexObjectKey(prefix, f.id)),
    ...(base.index.levels ? [base.index.levels] : []),
  ];
  if (deletedKeys.length > 0) await store.delete(deletedKeys);
  return {
    ...common,
    status: "compacted",
    outputs,
    bytesWritten,
    objectsWritten: outputs.length + (levelsKey ? 1 : 0),
    manifest: swap.manifest,
    etag: swap.etag,
    deletedKeys,
  };
}

/** Run index steps until none is due (at most `maxRounds`, default 8). */
export async function compactIndexLeveled(
  params: CompactIndexParams & { maxRounds?: number },
): Promise<IndexCompactionResult[]> {
  const results: IndexCompactionResult[] = [];
  const maxRounds = Math.max(1, params.maxRounds ?? 8);
  let options = params.options;
  for (let round = 0; round < maxRounds; round++) {
    const result = await compactIndexOnce({ ...params, ...(options ? { options } : {}) });
    if (!result) break;
    results.push(result);
    if (result.status === "aborted") break;
    // `force` (a whole merge) applies to the first merge only.
    if (result.kind === "merge" && options?.force) options = { ...options, force: false };
  }
  return results;
}
