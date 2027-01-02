/**
 * RFC 0003 Phase 4a: compaction of the server's search index, and reindex.
 *
 * Index files form tiered sorted runs (RFC 0003 section 6.3,
 * `blood/core/index_runs.blood`, the same policy the engine uses): consolidation adds a
 * one-file run of tier 0; when a tier holds `fanIn` (8) runs they are
 * merged into one run of the next tier; a run whose superseded share passes
 * 30% is rewritten on its own (reclaim); `force` merges every run into one.
 * `manifest.json` lists every run's summary and the files of the runs
 * consolidation wrote; an immutable `manifests/idx-<id>.json`
 * (`manifest.index.levels`) lists the files of the others. The engine picks each
 * step (`indexPickJob`), merges with a resumable `IndexMergeJob` over range
 * reads (`runIndexMerge`), lays out the result (`indexAfterJob`) and
 * computes the swap (`indexRebase`); this module moves the bytes and
 * CAS-swaps `manifest.json`.
 *
 * - A step is rebased onto a manifest that only gained runs from
 *   consolidation (and superseded counts on existing runs) meanwhile, also
 *   across an owner takeover; anything else aborts it and its outputs are
 *   deleted. It runs under one `manifest.compactorEpoch`, like a row
 *   compaction step (`leveled-compaction.ts`).
 * - The swap adds a checkpoint that pins the index files and the levels
 *   object it replaced for `checkpointLifetimeMs` (`checkpoints.ts`), so a
 *   query that loaded the previous manifest still finds them.
 * - A merge keeps a `__del` entry only when its id lies in the range of a
 *   run outside the merge; a merge of every run drops them all.
 * - A reindex (section 8.3) runs when a model of the server's schema has
 *   documents indexed for another fingerprint (`indexedFor`) and no row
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
import { CompactionCheckpoint, withCheckpoints } from "./checkpoints.ts";
import {
  assertCompactorSchemaVersion,
  chainSegments,
  discardStepOutputs,
  loadStepBase,
  mergeSortedStreams,
  segmentBlocks,
} from "./leveled-compaction.ts";
import {
  CompactorFencedError,
  type LevelsManifestCache,
  type ManifestV2,
  ObjectManifestStore,
  compactorObjectId,
  resolveAllSegments,
  segmentObjectKey,
  toManifestV2,
} from "./manifest-v2.ts";
import { type ObjectStoreLike, objectStoreAsR2Bucket } from "./object-store.ts";
import {
  type CompactionSliceBudget,
  type IndexCompactionOptions,
  type IndexFileMeta,
  type IndexJob,
  type IndexLayout,
  type IndexLevelsCache,
  type IndexLevelsObject,
  type ManifestIndex,
  type MergeIo,
  type PostingKey,
  type SyncbaseIndexWasm,
  footerCacheFor,
  indexFilesOf,
  indexObjectKey,
  indexedFor,
  neverIndexed,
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
  /**
   * How long the index files and the levels object a step replaced stay in
   * the store, pinned by a checkpoint in the manifest (default 15 minutes).
   * `0` deletes them right after the swap.
   */
  checkpointLifetimeMs?: number;
  /** Clock for `checkpointLifetimeMs` (default `Date.now()`). */
  nowMs?: number;
}

/**
 * Serializable checkpoint returned by `compactIndexOnce` when a `slice` budget
 * pauses an index merge between output files. Pass back as `resume` on the
 * next invocation (e.g. the next Durable Object alarm).
 */
export interface IndexCompactionCheckpoint {
  kind: "index";
  compactorEpoch: number;
  baseIndex: ManifestIndex;
  job: IndexJob;
  runId: string;
  maxFileBytes: number;
  readAheadBytes?: number;
  resumeAfterKey: PostingKey;
  nextOutputNum: number;
  outputs: IndexFileMeta[];
  uploadedKeys: string[];
  bytesRead: number;
  bytesWritten: number;
  io: MergeIo;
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
  /** The compactor epoch this step runs under; see `CompactLeveledParams.compactorEpoch`. */
  compactorEpoch?: number;
  /** How often a swap that lost to a consolidation is rebased (default 8). */
  maxSwapAttempts?: number;
  /** Runs before every swap attempt (tests interleave writes here). */
  beforeSwap?: (attempt: number) => Promise<void> | void;
  /** Bound one invocation's I/O (e.g. a Durable Object alarm); returns `status: "in_progress"` + `checkpoint`. */
  slice?: CompactionSliceBudget;
  /** Resume a paused index compaction from a prior `checkpoint`. */
  resume?: IndexCompactionCheckpoint;
}

export interface IndexCompactionResult {
  /**
   * `"aborted"`: the manifest changed other than by consolidation (or a compactor claimed under a step without `compactorEpoch`); outputs were deleted.
   * `"in_progress"`: the step paused at a clean output-file boundary after hitting `slice`; pass `checkpoint` back as `resume`.
   */
  status: "compacted" | "aborted" | "in_progress";
  kind: "merge" | "reclaim" | "force" | "reindex";
  /** Tier of the output run. */
  tier: number;
  /** Input runs of the step. */
  inputRuns: number;
  /** The step merged every run of the index (delete lists dropped). */
  whole: boolean;
  /** Input files. */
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
  /** Object keys the step deleted after its swap (the ones it replaced when `checkpointLifetimeMs` is 0). */
  deletedKeys: string[];
  /** Object keys the step replaced that a checkpoint keeps until it expires. */
  pinnedKeys: string[];
  /** Present when `status === "in_progress"`: pass as `resume` to continue. */
  checkpoint?: IndexCompactionCheckpoint;
}

function wasmOf(codec: SegmentCodec): SyncbaseIndexWasm | null {
  return isRangeReadableCodec(codec) && codec.searchIndex ? codec.searchIndex : null;
}

function caches(params: CompactIndexParams): { cache?: LevelsManifestCache; indexLevelsCache?: IndexLevelsCache } {
  return {
    ...(params.levelsCache ? { cache: params.levelsCache } : {}),
    ...(params.indexLevelsCache ? { indexLevelsCache: params.indexLevelsCache } : {}),
  };
}

/**
 * True when the index of a model was built for another schema (or version) than the one with these
 * fingerprints (`indexSchemaFingerprints`). A model this schema lacks is left to a server that has it.
 */
export function indexNeedsReindex(index: ManifestIndex, fingerprints: Readonly<Record<string, string>>, segments: readonly SegmentMeta[]): boolean {
  return neverIndexed(index, segments) || Object.keys(fingerprints).some((model) => !indexedFor(index, model, fingerprints[model]));
}

/** `IndexCompactionOptions` as the engine's JSON, with the host defaults. */
export function indexCompactionOptionsJson(opts: IndexCompactionOptions = {}): string {
  return JSON.stringify({
    fanIn: Math.max(2, opts.fanIn ?? 8),
    maxFileBytes: Math.max(1, opts.maxFileBytes ?? 16 * 1024 * 1024),
    force: opts.force === true,
  });
}

/** Run one index compaction step (or a reindex) if one is due; `null` otherwise. */
export async function compactIndexOnce(params: CompactIndexParams): Promise<IndexCompactionResult | null> {
  const codec = params.codec ?? (await resolveDefaultSegmentCodec());
  const wasm = wasmOf(codec);
  if (!wasm) return null;
  const { store, prefix } = params;
  const manifestStore = new ObjectManifestStore(store, prefix);
  let loaded: { manifest: ManifestV2; etag: string } | null;
  try {
    loaded = await loadStepBase(manifestStore, {
      ...(params.compactorEpoch !== undefined ? { compactorEpoch: params.compactorEpoch } : {}),
      ...(params.options?.nowMs !== undefined ? { nowMs: params.options.nowMs } : {}),
      ...caches(params),
    });
  } catch (err) {
    if (err instanceof CompactorFencedError && params.resume && params.resume.uploadedKeys.length > 0) {
      const latest = await manifestStore.load().catch(() => null);
      if (latest) {
        await discardStepOutputs(store, prefix, latest.manifest, params.resume.uploadedKeys, caches(params));
      }
    }
    throw err;
  }
  if (!loaded) return null;
  const current = loaded.manifest;
  const schemaJson = JSON.stringify(params.schema);
  const targetVersion = Math.max(1, params.schemaVersion ?? current.schemaVersion ?? 1);
  assertCompactorSchemaVersion(current, targetVersion);
  const resume = params.resume;

  let base: ManifestV2 = current;
  let job: IndexJob;
  let indexJson: string;
  let levelsJson: string;
  let jobJson: string;
  let runId: string;
  let maxFileBytes: number;
  let readAheadBytes: number | undefined;
  const uploaded: string[] = resume ? [...resume.uploadedKeys] : [];

  if (resume) {
    const stillValid =
      current.compactorEpoch === resume.compactorEpoch &&
      current.index.levels === resume.baseIndex.levels &&
      current.index.runs.length >= resume.baseIndex.runs.length &&
      resume.baseIndex.runs.every((r, i) => current.index.runs[i]?.id === r.id);
    if (!stillValid) {
      await discardStepOutputs(store, prefix, current, resume.uploadedKeys, caches(params));
      if (current.compactorEpoch !== resume.compactorEpoch && params.compactorEpoch !== undefined) {
        throw new CompactorFencedError(params.compactorEpoch, current.compactorEpoch);
      }
      const inputs = resume.job.inputs.flatMap((r) => r.files ?? []);
      return {
        status: "aborted",
        kind: resume.job.kind,
        tier: resume.job.tier,
        inputRuns: resume.job.inputs.length,
        whole: resume.job.whole,
        inputs,
        outputs: [],
        bytesRead: resume.bytesRead,
        bytesWritten: 0,
        objectsWritten: 0,
        io: resume.io,
        manifest: toManifestV2(current),
        etag: loaded.etag,
        swapAttempts: 0,
        deletedKeys: [],
        pinnedKeys: [],
      };
    }
    base = { ...toManifestV2(current), index: resume.baseIndex };
    const levels = await resolveIndexLevels(store, resume.baseIndex, params.indexLevelsCache);
    job = resume.job;
    indexJson = JSON.stringify(resume.baseIndex);
    levelsJson = JSON.stringify(levels);
    jobJson = JSON.stringify(job);
    runId = resume.runId;
    maxFileBytes = resume.maxFileBytes;
    readAheadBytes = resume.readAheadBytes;
  } else {
    const fingerprints = JSON.parse(wasm.indexSchemaFingerprints(schemaJson, targetVersion)) as Record<string, string>;
    const segments = await resolveAllSegments(
      store,
      prefix,
      current,
      params.levelsCache ? { cache: params.levelsCache } : {},
    );
    const levels = await resolveIndexLevels(store, current.index, params.indexLevelsCache);
    const registry = toMigrationRegistry(params.migrations);
    const migrationPending = segments.all.some(
      (s) => (s.schemaVersion ?? 1) < targetVersion && registry.canMigrate(s.schemaVersion ?? 1, targetVersion),
    );
    if (!migrationPending && indexNeedsReindex(current.index, fingerprints, segments.all)) {
      return reindex({
        ...params,
        codec,
        wasm,
        base: current,
        etag: loaded.etag,
        segments: segments.all,
        levels,
        fingerprints,
        schemaJson,
      });
    }

    const opts = params.options ?? {};
    maxFileBytes = Math.max(1, opts.maxFileBytes ?? 16 * 1024 * 1024);
    readAheadBytes = opts.readAheadBytes;
    indexJson = JSON.stringify(current.index);
    levelsJson = JSON.stringify(levels);
    jobJson = wasm.indexPickJob(indexJson, levelsJson, indexCompactionOptionsJson(opts));
    const picked = JSON.parse(jobJson) as IndexJob | null;
    if (!picked) return null;
    job = picked;
    runId = compactorObjectId(params.compactorEpoch);
  }

  const footerCache = footerCacheFor(wasm, store, prefix);
  let specJson = wasm.indexJobMergeSpec(
    jobJson,
    indexJson,
    levelsJson,
    schemaJson,
    `idx-t${job.tier}-${runId}`,
    maxFileBytes,
    readAheadBytes ?? null,
  );
  if (resume) {
    const parsedSpec = JSON.parse(specJson) as Record<string, unknown>;
    parsedSpec.resumeAfterKey = resume.resumeAfterKey;
    parsedSpec.startOutputNum = resume.nextOutputNum;
    specJson = JSON.stringify(parsedSpec);
  }
  let merged: Awaited<ReturnType<typeof runIndexMerge>>;
  let allOutputs: IndexFileMeta[];
  let totalIo: MergeIo;
  let totalBytesWritten: number;
  let layout: IndexLayout;
  let levelsKey: string | null = null;
  let levelsBytes = 0;
  try {
    merged = await runIndexMerge({ wasm, store, prefix, specJson, footerCache, uploaded, slice: params.slice });
    allOutputs = resume ? [...resume.outputs, ...merged.outputs] : merged.outputs;
    totalIo = resume
      ? {
          rounds: resume.io.rounds + merged.io.rounds,
          requests: resume.io.requests + merged.io.requests,
          bytes: resume.io.bytes + merged.io.bytes,
          peakBlockBytes: Math.max(resume.io.peakBlockBytes, merged.io.peakBlockBytes),
          deletedIds: Math.max(resume.io.deletedIds, merged.io.deletedIds),
        }
      : merged.io;
    totalBytesWritten = (resume ? resume.bytesWritten : 0) + merged.bytesWritten;

    if (merged.pausedAfterKey) {
      const inputs = job.inputs.flatMap((r) => r.files ?? []);
      return {
        status: "in_progress",
        kind: job.kind,
        tier: job.tier,
        inputRuns: job.inputs.length,
        whole: job.whole,
        inputs,
        outputs: [],
        bytesRead: totalIo.bytes,
        bytesWritten: totalBytesWritten,
        objectsWritten: allOutputs.length,
        io: totalIo,
        manifest: toManifestV2(current),
        etag: loaded.etag,
        swapAttempts: 0,
        deletedKeys: [],
        pinnedKeys: [],
        checkpoint: {
          kind: "index",
          compactorEpoch: base.compactorEpoch,
          baseIndex: base.index,
          job,
          runId,
          maxFileBytes,
          ...(readAheadBytes !== undefined ? { readAheadBytes } : {}),
          resumeAfterKey: merged.pausedAfterKey,
          nextOutputNum: allOutputs.length,
          outputs: allOutputs,
          uploadedKeys: [...uploaded],
          bytesRead: totalIo.bytes,
          bytesWritten: totalBytesWritten,
          io: totalIo,
        },
      };
    }

    layout = JSON.parse(wasm.indexAfterJob(indexJson, levelsJson, jobJson, JSON.stringify(allOutputs))) as IndexLayout;
    if (layout.levels) {
      const written = await writeIndexLevels(store, prefix, runId, layout.levels, params.indexLevelsCache);
      levelsKey = written.key;
      levelsBytes = written.bytes;
      uploaded.push(levelsKey);
    }
  } catch (err) {
    if (uploaded.length > 0) await store.delete(uploaded).catch(() => {});
    throw err;
  }

  const inputs = job.inputs.flatMap((r) => r.files ?? []);
  const pin = replacedPin(params, [
    ...inputs.map((f) => indexObjectKey(prefix, f.id)),
    ...(base.index.levels && base.index.levels !== levelsKey ? [base.index.levels] : []),
  ]);
  const swap = await swapIndex({
    wasm,
    manifestStore,
    base,
    current,
    etag: loaded.etag,
    layout,
    replaced: job.inputs.map((r) => r.id),
    levelsKey,
    reindexJson: null,
    pin,
    uploaded,
    caches: caches(params),
    maxAttempts: params.maxSwapAttempts,
    beforeSwap: params.beforeSwap,
  });
  const common = {
    kind: job.kind,
    tier: job.tier,
    inputRuns: job.inputs.length,
    whole: job.whole,
    inputs,
    bytesRead: totalIo.bytes,
    io: totalIo,
    swapAttempts: swap.attempts,
  };
  if (!swap.swapped) {
    await discardStepOutputs(store, prefix, swap.manifest, uploaded, caches(params));
    if (swap.fenced && params.compactorEpoch !== undefined) {
      throw new CompactorFencedError(params.compactorEpoch, swap.manifest.compactorEpoch);
    }
    return {
      ...common,
      status: "aborted",
      outputs: [],
      bytesWritten: 0,
      objectsWritten: 0,
      manifest: swap.manifest,
      etag: swap.etag,
      deletedKeys: [],
      pinnedKeys: [],
    };
  }
  return {
    ...common,
    status: "compacted",
    outputs: allOutputs,
    bytesWritten: totalBytesWritten + levelsBytes,
    objectsWritten: allOutputs.length + (levelsKey ? 1 : 0),
    manifest: swap.manifest,
    etag: swap.etag,
    deletedKeys: swap.deletedKeys,
    pinnedKeys: swap.pinnedKeys,
  };
}

/** The checkpoint that keeps `keys` (what a step's swap replaces) for the configured lifetime. */
function replacedPin(params: CompactIndexParams, keys: string[]): CompactionCheckpoint {
  const opts = params.options ?? {};
  return new CompactionCheckpoint(params.store, params.prefix, keys, {
    ...(opts.checkpointLifetimeMs !== undefined ? { lifetimeMs: opts.checkpointLifetimeMs } : {}),
    ...(opts.nowMs !== undefined ? { nowMs: opts.nowMs } : {}),
    ...(params.compactorEpoch !== undefined ? { compactorEpoch: params.compactorEpoch } : {}),
  });
}

/**
 * CAS-swap `manifest.json` to `base`'s index with its runs replaced by
 * `layout.runs` and `levels` set to `levelsKey`, rebased onto manifests that
 * only gained runs from consolidation (the engine's `rebase_index`). The swap adds
 * `pin`'s checkpoint. `fenced`: the manifest names another compactor epoch
 * than `base`. A swap given up leaves the step's outputs to the caller
 * (`discardStepOutputs` on the returned manifest).
 */
async function swapIndex(p: {
  wasm: SyncbaseIndexWasm;
  manifestStore: ObjectManifestStore;
  base: ManifestV2;
  /** Latest manifest to CAS-swap against (defaults to `base`; differs when resuming across slices). */
  current?: ManifestV2;
  etag: string;
  layout: IndexLayout;
  replaced: string[];
  levelsKey: string | null;
  reindexJson: string | null;
  pin: CompactionCheckpoint;
  /** The step's outputs and the caches to resolve a manifest with, for the cleanup when `pin` cannot be written. */
  uploaded: string[];
  caches: ReturnType<typeof caches>;
  maxAttempts?: number;
  beforeSwap?: (attempt: number) => Promise<void> | void;
}): Promise<{
  swapped: boolean;
  fenced: boolean;
  manifest: ManifestV2;
  etag: string;
  attempts: number;
  deletedKeys: string[];
  pinnedKeys: string[];
}> {
  const maxAttempts = Math.max(1, p.maxAttempts ?? 8);
  let current = p.current ?? p.base;
  let etag = p.etag;
  let attempts = 0;
  // The new manifest no longer names the inputs; its checkpoint keeps them
  // for the readers of the previous one (deleted here only with lifetime 0).
  const landed = async (manifest: ManifestV2, landedEtag: string) => {
    const { deleted, pinned } = await p.pin.committed();
    return { swapped: true, fenced: false, manifest, etag: landedEtag, attempts, deletedKeys: deleted, pinnedKeys: pinned };
  };
  const gaveUp = async (fenced: boolean) => {
    // The checkpoint object stays when `current` lists it after all.
    await p.pin.aborted(current.checkpoints);
    return { swapped: false, fenced, manifest: toManifestV2(current), etag, attempts, deletedKeys: [], pinnedKeys: [] };
  };
  while (attempts < maxAttempts) {
    attempts++;
    await p.beforeSwap?.(attempts);
    if (current.compactorEpoch !== p.base.compactorEpoch) return gaveUp(true);
    const rebased = JSON.parse(
      p.wasm.indexRebase(
        JSON.stringify(p.base.index),
        JSON.stringify(current.index),
        JSON.stringify(p.layout.runs),
        JSON.stringify(p.replaced),
        p.levelsKey,
        p.reindexJson,
      ),
    ) as ManifestIndex | null;
    if (!rebased) break;
    let next: ManifestV2;
    try {
      next = withCheckpoints(
        { ...toManifestV2(current), index: parseManifestIndex(rebased) },
        await p.pin.apply(current.checkpoints),
      );
    } catch (err) {
      await p.pin.aborted(current.checkpoints);
      await discardStepOutputs(p.manifestStore.store, p.manifestStore.prefix, current, p.uploaded, p.caches);
      throw err;
    }
    const res = await p.manifestStore.swap(etag, next);
    if (res !== "conflict") return landed(next, res.etag);
    const latest = await p.manifestStore.load();
    if (!latest) break;
    current = latest.manifest;
    etag = latest.etag;
    // "conflict" also answers a swap that was applied and then retried by the
    // store: the manifest naming this step's levels object, or listing its
    // checkpoint, is that swap.
    if ((p.levelsKey !== null && current.index.levels === p.levelsKey) || p.pin.appliedIn(current.checkpoints)) {
      return landed(toManifestV2(current), etag);
    }
  }
  return gaveUp(false);
}

async function reindex(
  p: CompactIndexParams & {
    codec: SegmentCodec;
    wasm: SyncbaseIndexWasm;
    base: ManifestV2;
    etag: string;
    segments: SegmentMeta[];
    levels: IndexLevelsObject | null;
    fingerprints: Record<string, string>;
    schemaJson: string;
  },
): Promise<IndexCompactionResult> {
  const { store, prefix, wasm, base } = p;
  const opts = p.options ?? {};
  const maxFileBytes = Math.max(1, opts.maxFileBytes ?? 16 * 1024 * 1024);
  const readAhead = opts.readAheadBytes;
  const r2 = objectStoreAsR2Bucket(store);
  const runId = compactorObjectId(p.compactorEpoch);
  const uploaded: string[] = [];
  let bytesWritten = 0;
  let bytesRead = 0;
  const io: MergeIo = { rounds: 0, requests: 0, bytes: 0, peakBlockBytes: 0, deletedIds: 0 };
  const builder = new wasm.WasmIndexRunBuilder(p.schemaJson, opts.runBudgetBytes ?? null);
  let chains: IndexFileMeta[][] = [];
  let runNum = 0;
  let outputs: IndexFileMeta[] = [];
  let levelsKey: string | null = null;
  let layout: IndexLayout = { runs: [], levels: null };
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
    const footerCache = footerCacheFor(wasm, store, prefix);
    let round = 0;
    while (chains.length > 0) {
      const final = chains.length <= RUN_FAN_IN;
      const groups: IndexFileMeta[][][] = [];
      for (let i = 0; i < chains.length; i += RUN_FAN_IN) groups.push(chains.slice(i, i + RUN_FAN_IN));
      const next: IndexFileMeta[][] = [];
      for (const [g, group] of groups.entries()) {
        const idPrefix = final ? `idx-r-${runId}` : `idx-rm${round}-${g}-${runId}`;
        const specJson = wasm.indexRunsMergeSpec(
          JSON.stringify(group),
          p.schemaJson,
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
    layout = JSON.parse(wasm.indexAfterReindex(JSON.stringify(base.index), JSON.stringify(outputs))) as IndexLayout;
    if (layout.levels) {
      const written = await writeIndexLevels(store, prefix, runId, layout.levels, p.indexLevelsCache);
      levelsKey = written.key;
      bytesWritten += written.bytes;
      uploaded.push(levelsKey);
    }
  } catch (err) {
    if (uploaded.length > 0) await store.delete(uploaded).catch(() => {});
    throw err;
  } finally {
    builder.free?.();
  }

  const inputs = indexFilesOf(base.index, p.levels);
  const swap = await swapIndex({
    wasm,
    manifestStore: new ObjectManifestStore(store, prefix),
    base,
    etag: p.etag,
    layout,
    replaced: base.index.runs.map((r) => r.id),
    levelsKey,
    reindexJson: JSON.stringify({ stats: result.stats, nextDocId: result.nextDocId, schemas: p.fingerprints }),
    pin: replacedPin(p, [
      ...inputs.map((f) => indexObjectKey(prefix, f.id)),
      ...(base.index.levels ? [base.index.levels] : []),
    ]),
    uploaded,
    caches: caches(p),
    maxAttempts: p.maxSwapAttempts,
    beforeSwap: p.beforeSwap,
  });
  const common = {
    kind: "reindex" as const,
    tier: layout.runs[0]?.tier ?? 1,
    inputRuns: base.index.runs.length,
    whole: true,
    inputs,
    bytesRead,
    io,
    docs: result.docs,
    runs: result.runs,
    swapAttempts: swap.attempts,
  };
  if (!swap.swapped) {
    await discardStepOutputs(store, prefix, swap.manifest, uploaded, caches(p));
    if (swap.fenced && p.compactorEpoch !== undefined) {
      throw new CompactorFencedError(p.compactorEpoch, swap.manifest.compactorEpoch);
    }
    return {
      ...common,
      status: "aborted",
      outputs: [],
      bytesWritten: 0,
      objectsWritten: 0,
      manifest: swap.manifest,
      etag: swap.etag,
      deletedKeys: [],
      pinnedKeys: [],
    };
  }
  return {
    ...common,
    status: "compacted",
    outputs,
    bytesWritten,
    objectsWritten: outputs.length + (levelsKey ? 1 : 0),
    manifest: swap.manifest,
    etag: swap.etag,
    deletedKeys: swap.deletedKeys,
    pinnedKeys: swap.pinnedKeys,
  };
}

/** Run index steps until none is due (at most `maxRounds`, default 8). */
export async function compactIndexUntilDone(
  params: CompactIndexParams & { maxRounds?: number },
): Promise<IndexCompactionResult[]> {
  const results: IndexCompactionResult[] = [];
  const maxRounds = Math.max(1, params.maxRounds ?? 8);
  let options = params.options;
  for (let round = 0; round < maxRounds; round++) {
    const result = await compactIndexOnce({ ...params, ...(options ? { options } : {}) });
    if (!result) break;
    results.push(result);
    if (result.status !== "compacted") break;
    // `force` (a whole merge) applies to the first merge only.
    if (result.kind !== "reindex" && options?.force) options = { ...options, force: false };
  }
  return results;
}
