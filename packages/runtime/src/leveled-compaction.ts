/**
 * RFC 0002 Phase 3: automatic leveled compaction and the orphan sweeper.
 *
 * - `l0` segments come from consolidation and may overlap. Once there are
 *   `l0FanIn` of them they are merged with only the L1 segments their key
 *   range overlaps, and the result is split into segments of at most
 *   `maxSegmentBytes` with disjoint key ranges.
 * - When a level `L >= 1` grows past `maxSegmentBytes * levelSizeMultiplier^L`
 *   bytes, one of its segments is merged into the overlapping segments of
 *   level `L + 1`.
 *
 * A compaction uploads its output segments and a new immutable
 * `manifests/<id>.json` and CAS-swaps `manifest.json`. The same swap adds a
 * checkpoint that pins what it replaced for `checkpointLifetimeMs`
 * (`checkpoints.ts`), so a reader of the previous manifest still finds every
 * object; the next step or `sweepOrphans` deletes them once it expired. It
 * never blocks consolidation: when a consolidation (also one of a new owner,
 * which raises `manifest.epoch`) added `l0` segments in the meantime, the
 * swap is rebased onto the newer manifest.
 *
 * Fencing: a step runs under one `manifest.compactorEpoch` (the one its
 * compactor claimed, see `WorkspaceCompactor`) and its swap only lands over a
 * manifest that still names it, whatever the writer's `epoch` did meanwhile.
 *
 * Memory: a step is a streaming k-way merge. Each input stream (one per
 * overlapping upper segment, one for a chain of disjoint lower segments) holds
 * a single decoded data block, read with a range request, and the rows go
 * straight into the output segment being built, which is uploaded in parts:
 * `O(k blocks + 2 parts)`, whatever the segments or the workspace weigh. This
 * needs the WASM codec and a store with `upload`. Without `upload` an output is
 * in memory whole, and so is its input with `JsonFallbackSegmentCodec`.
 *
 * Schema migrations rewrite the outdated segments one at a time in place, in
 * the same step and with the same bound, plus `MIGRATION_RUN_BYTES` of rows
 * whose key they change (see `compactLeveledOnce`).
 */

import {
  type DeclarativeMigration,
  type MigrationRegistry,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type SchemaMigration,
  isRowDeleted,
  toMigrationRegistry,
  rowStateToRustJson,
  rustJsonToRowState,
} from "@syncbase/client";
import { mergeRowStates } from "./row-merge.ts";
import type { R2BucketLike, SegmentCodec, SegmentMeta } from "./bindings.ts";
import {
  CheckpointMissingError,
  CompactionCheckpoint,
  checkpointPinnedKeys,
  hasExpiredCheckpoints,
  reclaimExpiredCheckpoints,
  withCheckpoints,
} from "./checkpoints.ts";
import { type CrdtMergeFn, compactRowCrdtFields } from "./crdt-row-compaction.ts";
import {
  CompactorFencedError,
  DEFAULT_MAX_SYNC_GROUPS_PER_SEGMENT,
  type LevelsManifestCache,
  LevelsManifestMissingError,
  type ManifestV2,
  ObjectManifestStore,
  DEFAULT_TOMBSTONE_RETENTION_MS,
  capSyncGroups,
  checkpointObjectKey,
  cmpRowKeys,
  compactorEpochOfKey,
  compactorObjectId,
  levelsManifestKeys,
  manifestObjectKey,
  manifestObjectKeys,
  parseManifestV2,
  pruneSeqCheckpoints,
  resolveAllSegments,
  retainedTombstoneWatermark,
  segmentMayContainKey,
  segmentObjectKey,
  sortLevelSegments,
  toManifestV2,
  writeLevelsManifest,
} from "./manifest-v2.ts";
import { type ObjectStoreLike, PartWriter, objectStoreAsR2Bucket } from "./object-store.ts";
import { approxBytes } from "./pack.ts";
import { decodeDedupRow, isDedupOnlySegment, isSystemModel, rowKeyBounds, segmentFooterLoc } from "./row-source.ts";
import {
  type BlockRequest,
  type CompactionSliceBudget,
  IMMUTABLE_METADATA,
  type IndexLevelsCache,
  IndexLevelsMissingError,
  MERGE_PART_BYTES,
  type WasmRowMergeLike,
} from "./search-index.ts";
import {
  DEFAULT_READ_AHEAD_BYTES,
  SegmentObjectMissingError,
  cmpRowKeysBytewise,
  isRangeReadableCodec,
  resolveDefaultSegmentCodec,
} from "./wasm-codec.ts";

export const DEFAULT_MAX_SEGMENT_BYTES = 16 * 1024 * 1024;
export const DEFAULT_L0_FAN_IN = 8;
export const DEFAULT_LEVEL_SIZE_MULTIPLIER = 8;
/** How many bytes of rows with a new key a migration collects, before it sorts them and writes them out. */
const MIGRATION_RUN_BYTES = 4 * 1024 * 1024;
/** What the merge of those reads ahead for all its streams together: with many, each gets less. */
const MIGRATION_READ_AHEAD_BYTES = 16 * 1024 * 1024;

export interface LeveledCompactionOptions {
  /** Largest segment a compaction writes (default 16 MB). A single row larger than this still gets its own segment. */
  maxSegmentBytes?: number;
  /** Compact `l0` once it holds this many segments (default 8). */
  l0FanIn?: number;
  /** Level `L >= 1` may hold `maxSegmentBytes * levelSizeMultiplier^L` bytes (default 8). */
  levelSizeMultiplier?: number;
  /**
   * Once more than this many L1+ segments exist, `manifest.levels` becomes a
   * per-level map (`Record<number, string>`) so a compaction rewrites only the
   * lists of the levels it touched. Unset: one `manifests/<id>.json` for all levels.
   */
  perLevelManifestThresholdSegments?: number;
  /** Cap of a segment's `syncGroups` list (default 64); above it the list is omitted. */
  maxSyncGroupsPerSegment?: number;
  /** Drop `__sb_dedup` rows committed at or before `beforeSeq`, or consolidated before `beforeCreatedAtMs`. */
  dedupRetention?: { beforeSeq?: number; beforeCreatedAtMs?: number };
  /** Advance the manifest's tombstone watermark to at least this (never lowers it). */
  tombstoneWatermark?: number;
  /**
   * How long a delete marker stays in segments (default 30 days). The
   * watermark follows `manifest.seqCheckpoints`: everything consolidated at
   * least this long ago may lose its tombstones at the bottom level. `0`
   * prunes as soon as a tombstone reaches the bottom; `null` or `Infinity`
   * leaves the watermark to `tombstoneWatermark` alone.
   */
  tombstoneRetentionMs?: number | null;
  /**
   * How long the segments and levels objects a step replaced stay in the
   * store, pinned by a checkpoint in the manifest (default 15 minutes). `0`
   * deletes them right after the swap.
   */
  checkpointLifetimeMs?: number;
  /** Clock for `tombstoneRetentionMs` and `checkpointLifetimeMs` (default `Date.now()`). */
  nowMs?: number;
  /**
   * Largest byte span one range GET of an input segment covers (default
   * 256 KB, `DEFAULT_READ_AHEAD_BYTES`). Adjacent data blocks inside the span
   * come from one request; a merge of `k` streams holds at most `k` such windows.
   */
  readAheadBytes?: number;
}

/**
 * Serializable checkpoint returned by `compactLeveledOnce` when a `slice`
 * budget pauses a streaming row compaction between output segments. Pass it
 * back as `resume` on the next call (e.g. the next Durable Object alarm).
 */
export interface RowCompactionCheckpoint {
  kind: "rows";
  compactorEpoch: number;
  baseLevelsFingerprint: string;
  runId: string;
  sourceLevel: number;
  targetLevel: number;
  outVersion: number;
  upper: SegmentMeta[];
  lower: SegmentMeta[];
  deeperRanges: Array<{ minKey: RowKey; maxKey: RowKey }>;
  pruneTombstones: boolean;
  watermark: number;
  dedupRetention?: { beforeSeq?: number; beforeCreatedAtMs?: number };
  maxSegmentBytes: number;
  maxSyncGroups: number;
  readAheadBytes?: number;
  resumeAfterKey: RowKey;
  nextOutputNum: number;
  outputs: SegmentMeta[];
  uploadedKeys: string[];
  prunedTombstones: number;
}

export interface CompactLeveledParams {
  store: ObjectStoreLike;
  /** Storage prefix of the workspace partition (`workspaceStoragePrefix`). */
  prefix: string;
  schema: SchemaDescriptor;
  codec?: SegmentCodec;
  options?: LeveledCompactionOptions;
  /** Compact `l0` even when it holds fewer than `l0FanIn` segments. */
  force?: boolean;
  /** Schema version output segments are written at (default: the manifest's). */
  schemaVersion?: number;
  /** Forward migrations for input segments older than `schemaVersion`. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  /** Collapse CRDT update lists into checkpoints while merging. */
  crdtCompactors?: Record<string, CrdtMergeFn>;
  levelsCache?: LevelsManifestCache;
  /**
   * The compactor epoch this step runs under (`WorkspaceCompactor` passes the
   * one it claimed). The step throws `CompactorFencedError` when
   * `manifest.compactorEpoch` is anything else, before it starts or at its
   * swap (after deleting what it uploaded). Unset: the step runs under the
   * epoch it finds and is aborted when a compactor claims meanwhile.
   */
  compactorEpoch?: number;
  /** How often a swap that lost to a consolidation is rebased before giving up (default 8). */
  maxSwapAttempts?: number;
  /** Runs before every swap attempt (tests use it to interleave a consolidation). */
  beforeSwap?: (attempt: number) => Promise<void> | void;
  /** Bound one invocation's I/O (e.g. a Durable Object alarm); returns `status: "in_progress"` + `checkpoint`. */
  slice?: CompactionSliceBudget;
  /** Resume a paused streaming row compaction from a prior `checkpoint`. */
  resume?: RowCompactionCheckpoint;
}

export interface LeveledCompactionResult {
  /**
   * `"aborted"`: the manifest changed in a way the step cannot be rebased onto
   * (another compaction replaced the levels or its inputs, or a compactor
   * claimed under a step without `compactorEpoch`); the outputs were deleted again.
   * `"in_progress"`: the step paused at a clean output-segment boundary after
   * hitting `slice`; pass `checkpoint` back as `resume` on the next call.
   */
  status: "compacted" | "aborted" | "in_progress";
  /**
   * The step rewrote outdated segments to the target schema version instead of
   * moving data down: each segment in its own level, plus a merge into
   * `targetLevel` (the deepest level) for rows whose key the migration changed.
   */
  migration: boolean;
  /** 0 for an `l0` compaction and for a migration. */
  sourceLevel: number;
  targetLevel: number;
  inputs: SegmentMeta[];
  outputs: SegmentMeta[];
  /** The manifest now in `manifest.json` (the latest one read when aborted). */
  manifest: ManifestV2;
  etag: string;
  /** Swap attempts made; more than 1 means the swap was rebased. */
  swapAttempts: number;
  /** Tombstones dropped because the merge wrote into the bottom level for their key. */
  prunedTombstones: number;
  /** Object keys the step deleted after its swap (the ones it replaced when `checkpointLifetimeMs` is 0). */
  deletedKeys: string[];
  /** Object keys the step replaced that a checkpoint keeps until it expires. */
  pinnedKeys: string[];
  /** Present when `status === "in_progress"`: pass as `resume` to continue. */
  checkpoint?: RowCompactionCheckpoint;
}

/** A row with the largest document id stored with its versions (RFC 0003: merges keep it). */
type Row = { key: RowKey; row: RowState; docId?: number | null };

function maxDocId(a: number | null | undefined, b: number | null | undefined): number | null {
  if (a === null || a === undefined) return b ?? null;
  if (b === null || b === undefined) return a;
  return Math.max(a, b);
}

interface Job {
  sourceLevel: number;
  targetLevel: number;
  /** Segments of the source level (all of `l0`, or one segment of level `L`). */
  upper: SegmentMeta[];
  /** Target-level segments whose key range the upper segments overlap. */
  lower: SegmentMeta[];
}

// -----------------------------------------------------------------------------
// Streaming k-way merge
// -----------------------------------------------------------------------------

/**
 * One sorted stream of rows, pulled a block at a time: at most one decoded
 * data block of its segment is in memory.
 */
class SegmentRowCursor {
  current: Row | null = null;
  private _block: Row[] = [];
  private _pos = 0;

  constructor(
    /** Ties between cursors at the same key are merged in `index` order. */
    readonly index: number,
    private readonly _blocks: AsyncIterator<Row[]>,
  ) {}

  async advance(): Promise<Row | null> {
    while (this._pos >= this._block.length) {
      const next = await this._blocks.next();
      if (next.done) {
        this._block = [];
        this._pos = 0;
        this.current = null;
        return null;
      }
      this._block = next.value;
      this._pos = 0;
    }
    this.current = this._block[this._pos++]!;
    return this.current;
  }
}

function cursorBefore(a: SegmentRowCursor, b: SegmentRowCursor): boolean {
  const c = cmpRowKeysBytewise(a.current!.key, b.current!.key);
  return c < 0 || (c === 0 && a.index < b.index);
}

/** Binary min-heap of cursors by their current key. */
class CursorHeap {
  private readonly _items: SegmentRowCursor[] = [];

  get size(): number {
    return this._items.length;
  }

  peek(): SegmentRowCursor | undefined {
    return this._items[0];
  }

  push(cursor: SegmentRowCursor): void {
    const items = this._items;
    let i = items.length;
    items.push(cursor);
    while (i > 0) {
      const parent = (i - 1) >> 1;
      if (!cursorBefore(items[i]!, items[parent]!)) break;
      [items[i], items[parent]] = [items[parent]!, items[i]!];
      i = parent;
    }
  }

  pop(): SegmentRowCursor | undefined {
    const items = this._items;
    const top = items[0];
    const last = items.pop();
    if (items.length > 0 && last) {
      items[0] = last;
      let i = 0;
      for (;;) {
        const left = 2 * i + 1;
        const right = left + 1;
        let min = i;
        if (left < items.length && cursorBefore(items[left]!, items[min]!)) min = left;
        if (right < items.length && cursorBefore(items[right]!, items[min]!)) min = right;
        if (min === i) break;
        [items[i], items[min]] = [items[min]!, items[i]!];
        i = min;
      }
    }
    return top;
  }
}

/**
 * Merge sorted row streams into one sorted stream: rows with the same key are
 * folded with `mergeRowStates` and handed to `emit` once. Holds one block per
 * stream. Throws when a stream is not sorted, since writing its rows out of
 * order would silently drop one of two copies of a key.
 */
export async function mergeSortedStreams(
  streams: Array<AsyncIterator<Row[]>>,
  emit: (item: Row) => Promise<void>,
): Promise<void> {
  const heap = new CursorHeap();
  for (let i = 0; i < streams.length; i++) {
    const cursor = new SegmentRowCursor(i, streams[i]!);
    if (await cursor.advance()) heap.push(cursor);
  }
  let last: RowKey | null = null;
  while (heap.size > 0) {
    let cursor = heap.pop()!;
    const key = cursor.current!.key;
    if (last && cmpRowKeysBytewise(key, last) <= 0) {
      throw new Error(
        `compaction input is not sorted: ${key.model}/${key.id} after ${last.model}/${last.id}`,
      );
    }
    let row = cursor.current!.row;
    let docId = cursor.current!.docId ?? null;
    if (await cursor.advance()) heap.push(cursor);
    while (heap.size > 0 && cmpRowKeysBytewise(heap.peek()!.current!.key, key) === 0) {
      cursor = heap.pop()!;
      row = mergeRowStates(row, cursor.current!.row);
      docId = maxDocId(docId, cursor.current!.docId);
      if (await cursor.advance()) heap.push(cursor);
    }
    last = key;
    await emit({ key, row, docId });
  }
}

/** Sort rows by key and fold rows that share one. */
function sortAndMergeRows(rows: Row[]): Row[] {
  rows.sort((a, b) => cmpRowKeysBytewise(a.key, b.key));
  const out: Row[] = [];
  for (const item of rows) {
    const prev = out[out.length - 1];
    if (prev && cmpRowKeysBytewise(prev.key, item.key) === 0) {
      prev.row = mergeRowStates(prev.row, item.row);
      prev.docId = maxDocId(prev.docId, item.docId);
    } else {
      out.push({ key: item.key, row: item.row, docId: item.docId ?? null });
    }
  }
  return out;
}

/**
 * The rows of a segment in key order, a block at a time. A range-readable
 * codec reads the footer and then one data block per step; any other codec
 * (`JsonFallbackSegmentCodec`) has to load the whole object.
 *
 * This is the scan of compaction and reindex, so it reads as the
 * `"compactor"` cache role (`cachePolicy`): the codec's footer cache and
 * its `blockCache` serve what they hold and are left as they were. Data
 * blocks are read from the store, through no cache.
 */
export async function* segmentBlocks(
  store: ObjectStoreLike,
  r2: R2BucketLike,
  codec: SegmentCodec,
  objectKey: string,
  readAheadBytes: number | undefined,
): AsyncGenerator<Row[]> {
  if (isRangeReadableCodec(codec) && codec.streamRowsRange) {
    yield* codec.streamRowsRange(r2, objectKey, undefined, readAheadBytes, "compactor");
    return;
  }
  const obj = await store.get(objectKey);
  if (!obj || obj === "not-modified") throw new SegmentObjectMissingError(objectKey);
  yield sortAndMergeRows(codec.readRows(new Uint8Array(await obj.arrayBuffer())));
}

/**
 * Group segments into chains of segments with disjoint, ascending key ranges.
 * A chain is read back to back as one sorted stream, so merging a level's
 * (disjoint) segments costs one open block, not one per segment. A segment
 * whose bounds do not span all its rows (user rows mixed with `__sb_dedup`,
 * or no bounds at all) gets a chain of its own.
 */
export function chainSegments(segments: SegmentMeta[]): SegmentMeta[][] {
  const chains: SegmentMeta[][] = [];
  const open: Array<{ chain: SegmentMeta[]; maxKey: RowKey }> = [];
  const chainable = (seg: SegmentMeta) =>
    seg.minKey !== undefined && seg.maxKey !== undefined && (!seg.dedupMinKey || isDedupOnlySegment(seg));
  const sorted = segments
    .filter(chainable)
    .sort((a, b) => cmpRowKeysBytewise(a.minKey!, b.minKey!));
  for (const seg of sorted) {
    const fit = open.find((c) => cmpRowKeysBytewise(c.maxKey, seg.minKey!) < 0);
    if (fit) {
      fit.chain.push(seg);
      fit.maxKey = seg.maxKey!;
    } else {
      const chain = [seg];
      chains.push(chain);
      open.push({ chain, maxKey: seg.maxKey! });
    }
  }
  for (const seg of segments) if (!chainable(seg)) chains.push([seg]);
  return chains;
}

function overlapping(level: SegmentMeta[], upper: SegmentMeta[]): SegmentMeta[] {
  // Compute separate unions for user rows and `__sb_dedup` rows so an L0
  // segment holding both does not pull in every L1 segment between them.
  let uMin: RowKey | undefined;
  let uMax: RowKey | undefined;
  let dMin: RowKey | undefined;
  let dMax: RowKey | undefined;
  let unbounded = false;
  for (const seg of upper) {
    if (!seg.minKey || !seg.maxKey) {
      unbounded = true;
      break;
    }
    if (!isDedupOnlySegment(seg)) {
      if (!uMin || cmpRowKeys(seg.minKey, uMin) < 0) uMin = seg.minKey;
      if (!uMax || cmpRowKeys(seg.maxKey, uMax) > 0) uMax = seg.maxKey;
    }
    const dsMin = seg.dedupMinKey ?? (isDedupOnlySegment(seg) ? seg.minKey : undefined);
    const dsMax = seg.dedupMaxKey ?? (isDedupOnlySegment(seg) ? seg.maxKey : undefined);
    if (dsMin && dsMax) {
      if (!dMin || cmpRowKeys(dsMin, dMin) < 0) dMin = dsMin;
      if (!dMax || cmpRowKeys(dsMax, dMax) > 0) dMax = dsMax;
    }
  }
  if (unbounded) return [...level];
  return level.filter((seg) => {
    if (!seg.minKey || !seg.maxKey) return true;
    if (!isDedupOnlySegment(seg) && uMin && uMax) {
      if (cmpRowKeys(seg.minKey, uMax) <= 0 && cmpRowKeys(uMin, seg.maxKey) <= 0) return true;
    }
    const dsMin = seg.dedupMinKey ?? (isDedupOnlySegment(seg) ? seg.minKey : undefined);
    const dsMax = seg.dedupMaxKey ?? (isDedupOnlySegment(seg) ? seg.maxKey : undefined);
    if (dsMin && dsMax && dMin && dMax) {
      if (cmpRowKeys(dsMin, dMax) <= 0 && cmpRowKeys(dMin, dsMax) <= 0) return true;
    }
    return false;
  });
}

function levelByteTarget(level: number, maxSegmentBytes: number, multiplier: number): number {
  return maxSegmentBytes * multiplier ** level;
}

function pickJob(
  l0: SegmentMeta[],
  byLevel: Map<number, SegmentMeta[]>,
  opts: Required<Pick<LeveledCompactionOptions, "maxSegmentBytes" | "l0FanIn" | "levelSizeMultiplier">>,
  force: boolean,
): Job | null {
  if (l0.length > 0 && (l0.length >= opts.l0FanIn || force)) {
    return {
      sourceLevel: 0,
      targetLevel: 1,
      upper: [...l0],
      lower: overlapping(byLevel.get(1) ?? [], l0),
    };
  }
  for (const level of Array.from(byLevel.keys()).sort((a, b) => a - b)) {
    const segments = byLevel.get(level)!;
    const bytes = segments.reduce((n, s) => n + s.byteSize, 0);
    if (bytes <= levelByteTarget(level, opts.maxSegmentBytes, opts.levelSizeMultiplier)) continue;
    // Oldest first, so every key range of the level gets its turn.
    const picked = [...segments].sort((a, b) => a.maxSeq - b.maxSeq || a.id.localeCompare(b.id))[0]!;
    return {
      sourceLevel: level,
      targetLevel: level + 1,
      upper: [picked],
      lower: overlapping(byLevel.get(level + 1) ?? [], [picked]),
    };
  }
  return null;
}

/** True when a non-forced row compaction step is currently due on `l0` / `byLevel`. */
export function isRowCompactionDue(
  l0: SegmentMeta[],
  byLevel: Map<number, SegmentMeta[]>,
  options: LeveledCompactionOptions = {},
): boolean {
  const maxSegmentBytes = Math.max(1, options.maxSegmentBytes ?? DEFAULT_MAX_SEGMENT_BYTES);
  const l0FanIn = Math.max(1, options.l0FanIn ?? DEFAULT_L0_FAN_IN);
  const levelSizeMultiplier = Math.max(2, options.levelSizeMultiplier ?? DEFAULT_LEVEL_SIZE_MULTIPLIER);
  return pickJob(l0, byLevel, { maxSegmentBytes, l0FanIn, levelSizeMultiplier }, false) !== null;
}

type WasmRowMergeCtor = new (specJson: string) => WasmRowMergeLike;

function wasmRowMergeOf(codec: SegmentCodec): WasmRowMergeCtor | null {
  if (!isRangeReadableCodec(codec)) return null;
  const ctor = codec.searchIndex?.WasmRowMerge;
  return typeof ctor === "function" ? ctor : null;
}

function buildDeeperRanges(deeper: SegmentMeta[]): {
  pruneTombstones: boolean;
  deeperRanges: Array<{ minKey: RowKey; maxKey: RowKey }>;
} {
  const deeperRanges: Array<{ minKey: RowKey; maxKey: RowKey }> = [];
  for (const seg of deeper) {
    if (!seg.minKey || !seg.maxKey) {
      // Unbounded deeper segment: never prune tombstones.
      return { pruneTombstones: false, deeperRanges: [] };
    }
    if (!isDedupOnlySegment(seg)) {
      deeperRanges.push({ minKey: seg.minKey, maxKey: seg.maxKey });
    }
    const dsMin = seg.dedupMinKey ?? (isDedupOnlySegment(seg) ? seg.minKey : undefined);
    const dsMax = seg.dedupMaxKey ?? (isDedupOnlySegment(seg) ? seg.maxKey : undefined);
    if (dsMin && dsMax) {
      deeperRanges.push({ minKey: dsMin, maxKey: dsMax });
    }
  }
  return { pruneTombstones: true, deeperRanges };
}

async function runWasmRowMerge(params: {
  WasmRowMerge: WasmRowMergeCtor;
  store: ObjectStoreLike;
  prefix: string;
  spec: Record<string, unknown>;
  uploadedKeys: string[];
  slice?: CompactionSliceBudget;
  crdtCompactors?: Record<string, CrdtMergeFn>;
  /** What becomes of a row of the models in `spec.hostMigrates`. `null` leaves it out. */
  migrate?: (item: Row) => Promise<RowState | null>;
}): Promise<{
  outputs: SegmentMeta[];
  prunedTombstones: number;
  pausedAfterKey: RowKey | null;
}> {
  const { store, slice } = params;
  const job = new params.WasmRowMerge(JSON.stringify(store.upload ? { ...params.spec, partBytes: MERGE_PART_BYTES } : params.spec));
  let file: PartWriter | undefined;
  const outputs: SegmentMeta[] = [];
  let sliceBytesRead = 0;
  let sliceBytesWritten = 0;
  let sliceRequests = 0;
  try {
    let reqsJson = "";
    let blobs: Uint8Array[] = [];
    for (;;) {
      const step = job.step(reqsJson, blobs);
      reqsJson = "";
      blobs = [];
      const kind = step[0] as string;
      if (kind === "need") {
        const reqs = JSON.parse(step[1] as string) as BlockRequest[];
        blobs = await Promise.all(
          reqs.map(async (r) => {
            const obj = await store.get(r.key, { range: { offset: r.offset, length: r.len } });
            if (!obj || obj === "not-modified") throw new SegmentObjectMissingError(r.key);
            const buf = new Uint8Array(await obj.arrayBuffer());
            if (buf.byteLength !== r.len) {
              throw new Error(`range ${r.key}@${r.offset}+${r.len} returned ${buf.byteLength} bytes`);
            }
            return buf;
          }),
        );
        sliceRequests += reqs.length;
        for (const b of blobs) sliceBytesRead += b.byteLength;
        reqsJson = step[1] as string;
      } else if (kind === "fold") {
        const { model } = JSON.parse(step[1] as string) as RowKey;
        const row = rustJsonToRowState(JSON.parse(step[2] as string));
        const folded = compactRowCrdtFields(model, row, params.crdtCompactors!);
        if (folded !== row) reqsJson = JSON.stringify(rowStateToRustJson(folded));
      } else if (kind === "migrate") {
        const row = await params.migrate!({
          key: JSON.parse(step[1] as string) as RowKey,
          row: rustJsonToRowState(JSON.parse(step[2] as string)),
          docId: step[3] ? Number(step[3]) : null,
        });
        reqsJson = JSON.stringify(row && rowStateToRustJson(row));
      } else if (kind === "part") {
        file ??= new PartWriter(store, segmentObjectKey(params.prefix, step[1] as string), IMMUTABLE_METADATA);
        await file.write(step[2] as Uint8Array);
      } else if (kind === "output") {
        const meta = JSON.parse(step[1] as string) as SegmentMeta;
        file ??= new PartWriter(store, segmentObjectKey(params.prefix, meta.id), IMMUTABLE_METADATA);
        await file.write(step[2] as Uint8Array);
        await file.finish();
        params.uploadedKeys.push(file.key);
        outputs.push(meta);
        sliceBytesWritten += file.size;
        sliceRequests += file.requests;
        file = undefined;
        if (
          slice &&
          meta.maxKey &&
          ((slice.maxOutputs !== undefined && outputs.length >= slice.maxOutputs) ||
            (slice.maxBytes !== undefined && sliceBytesRead + sliceBytesWritten >= slice.maxBytes) ||
            (slice.maxRequests !== undefined && sliceRequests >= slice.maxRequests))
        ) {
          return {
            outputs,
            prunedTombstones: 0,
            pausedAfterKey: meta.maxKey,
          };
        }
      } else {
        const stats = JSON.parse(step[1] as string) as { prunedTombstones?: number };
        return {
          outputs,
          prunedTombstones: stats.prunedTombstones ?? 0,
          pausedAfterKey: null,
        };
      }
    }
  } catch (err) {
    await file?.abort();
    throw err;
  } finally {
    job.free?.();
  }
}

/**
 * A compactor behind the workspace (an old deploy next to newer owners) would
 * stamp rows of a version it does not know with its own, and rebuild the
 * index for a schema the owners left behind.
 */
export function assertCompactorSchemaVersion(manifest: ManifestV2, targetVersion: number): void {
  if (manifest.schemaVersion > targetVersion) {
    throw new Error(
      `Workspace is at schema version ${manifest.schemaVersion}, ahead of this compactor's ${targetVersion}: compact with the owners' schema version and migrations`,
    );
  }
}

/** Run one compaction step if one is due. Returns `null` when there is nothing to do. */
export async function compactLeveledOnce(
  params: CompactLeveledParams,
): Promise<LeveledCompactionResult | null> {
  const { store, prefix } = params;
  const options = params.options ?? {};
  const maxSegmentBytes = Math.max(1, options.maxSegmentBytes ?? DEFAULT_MAX_SEGMENT_BYTES);
  const l0FanIn = Math.max(1, options.l0FanIn ?? DEFAULT_L0_FAN_IN);
  const levelSizeMultiplier = Math.max(2, options.levelSizeMultiplier ?? DEFAULT_LEVEL_SIZE_MULTIPLIER);
  const maxGroups = options.maxSyncGroupsPerSegment ?? DEFAULT_MAX_SYNC_GROUPS_PER_SEGMENT;
  const readAheadBytes = options.readAheadBytes;
  const manifestStore = new ObjectManifestStore(store, prefix);
  const cacheOpt = params.levelsCache ? { cache: params.levelsCache } : {};

  let loaded: { manifest: ManifestV2; etag: string } | null;
  try {
    loaded = await loadStepBase(manifestStore, {
      ...(params.compactorEpoch !== undefined ? { compactorEpoch: params.compactorEpoch } : {}),
      ...(options.nowMs !== undefined ? { nowMs: options.nowMs } : {}),
      ...cacheOpt,
    });
  } catch (err) {
    if (err instanceof CompactorFencedError && params.resume && params.resume.uploadedKeys.length > 0) {
      const latest = await manifestStore.load().catch(() => null);
      if (latest) {
        await discardStepOutputs(store, prefix, latest.manifest, params.resume.uploadedKeys, cacheOpt);
      }
    }
    throw err;
  }
  if (!loaded) return null;
  const base = loaded.manifest;
  const compactorEpoch = base.compactorEpoch;
  const resolved = await resolveAllSegments(store, prefix, base, cacheOpt);

  const registry = toMigrationRegistry(params.migrations);
  const targetVersion = Math.max(1, params.schemaVersion ?? base.schemaVersion ?? 1);
  assertCompactorSchemaVersion(base, targetVersion);
  const needsMigration = (seg: SegmentMeta) =>
    (seg.schemaVersion ?? 1) < targetVersion && registry.canMigrate(seg.schemaVersion ?? 1, targetVersion);

  const resume = params.resume;
  const baseLevelsFp = JSON.stringify(base.levels);
  let job: Job | null = null;
  if (resume) {
    const l0Ids = new Set(resolved.l0.map((s) => s.id));
    const stillValid =
      base.compactorEpoch === resume.compactorEpoch &&
      baseLevelsFp === resume.baseLevelsFingerprint &&
      (resume.sourceLevel !== 0 || resume.upper.every((s) => l0Ids.has(s.id)));
    if (!stillValid) {
      await discardStepOutputs(store, prefix, base, resume.uploadedKeys, cacheOpt);
      if (base.compactorEpoch !== resume.compactorEpoch && params.compactorEpoch !== undefined) {
        throw new CompactorFencedError(params.compactorEpoch, base.compactorEpoch);
      }
      return {
        status: "aborted",
        migration: false,
        sourceLevel: resume.sourceLevel,
        targetLevel: resume.targetLevel,
        inputs: [...resume.upper, ...resume.lower],
        outputs: [],
        manifest: toManifestV2(base),
        etag: loaded.etag,
        swapAttempts: 0,
        prunedTombstones: 0,
        deletedKeys: [],
        pinnedKeys: [],
      };
    }
    job = {
      sourceLevel: resume.sourceLevel,
      targetLevel: resume.targetLevel,
      upper: resume.upper,
      lower: resume.lower,
    };
  } else {
    const migrating = resolved.all.some(needsMigration);
    if (!migrating) {
      job = pickJob(
        resolved.l0,
        resolved.byLevel,
        { maxSegmentBytes, l0FanIn, levelSizeMultiplier },
        params.force === true,
      );
      if (!job) return null;
    }
  }
  const deepestLevel = Math.max(1, ...Array.from(resolved.byLevel.keys()));
  const targetLevel = job ? job.targetLevel : deepestLevel;

  const codec = params.codec ?? (await resolveDefaultSegmentCodec());
  // One view per step: a range-readable codec caches parsed footers per bucket object.
  const r2 = objectStoreAsR2Bucket(store);
  const retentionMs =
    options.tombstoneRetentionMs === undefined ? DEFAULT_TOMBSTONE_RETENTION_MS : options.tombstoneRetentionMs;
  const watermark = resume
    ? resume.watermark
    : Math.max(
        retainedTombstoneWatermark(base, retentionMs, options.nowMs ?? Date.now()),
        options.tombstoneWatermark ?? 0,
      );
  const retention = resume ? resume.dedupRetention : options.dedupRetention;
  const dedupExpired = (item: Row): boolean => {
    if (!retention) return false;
    const dedup = decodeDedupRow(item);
    if (!dedup) return false;
    return (
      (retention.beforeSeq !== undefined && dedup.seq <= retention.beforeSeq) ||
      (retention.beforeCreatedAtMs !== undefined && dedup.createdAt < retention.beforeCreatedAtMs)
    );
  };

  // A tombstone may only be dropped when no older copy of the row can survive
  // below the output: no segment of a deeper level may cover its key.
  const deeper: SegmentMeta[] = [];
  for (const [level, segments] of resolved.byLevel) {
    if (level > targetLevel) deeper.push(...segments);
  }
  const isBottomFor = (key: RowKey) => !deeper.some((seg) => segmentMayContainKey(seg, key));

  const uploadedKeys: string[] = resume ? [...resume.uploadedKeys] : [];
  let prunedTombstones = resume ? resume.prunedTombstones : 0;
  // Every object of the step carries the claimed epoch in its id (`sweepOrphans`).
  const runId = resume ? resume.runId : compactorObjectId(params.compactorEpoch);
  let outputNum = resume ? resume.nextOutputNum : 0;

  /** What a merged row becomes on its way out; `null` drops it. */
  const prepare = (item: Row, pruneTombstones: boolean): Row | null => {
    if (dedupExpired(item)) return null;
    const row = item.row;
    if (
      pruneTombstones &&
      isRowDeleted(row) &&
      row.deletedAt !== null &&
      row.deletedAt <= watermark &&
      isBottomFor(item.key)
    ) {
      prunedTombstones++;
      return null;
    }
    return params.crdtCompactors
      ? {
          key: item.key,
          row: compactRowCrdtFields(item.key.model, row, params.crdtCompactors),
          docId: item.docId ?? null,
        }
      : item;
  };

  /**
   * Builds output segments from rows arriving in key order, where the engine
   * doesn't (`runWasmRowMerge`): sorted runs, and everything with a codec without it. A chunk is cut
   * once its estimated size reaches the cap (and halved when its encoding is
   * still too big), so one output segment is buffered at a time.
   */
  const newWriter = (level: number, version: number, tag = `l${level}`) => {
    const metas: SegmentMeta[] = [];
    let pending: Row[] = [];
    let pendingBytes = 0;

    const upload = async (rows: Row[]): Promise<void> => {
      if (rows.length === 0) return;
      const id = `seg-${tag}-${runId}-${String(outputNum).padStart(4, "0")}`;
      const bytes = codec.buildSegment(params.schema, rows, id, level, version);
      if (bytes.byteLength > maxSegmentBytes && rows.length > 1) {
        const mid = rows.length >> 1;
        await upload(rows.slice(0, mid));
        await upload(rows.slice(mid));
        return;
      }
      outputNum++;
      const objectKey = segmentObjectKey(prefix, id);
      await store.put(objectKey, bytes, {
        httpMetadata: {
          contentType: "application/octet-stream",
          cacheControl: "public, max-age=31536000, immutable",
        },
      });
      uploadedKeys.push(objectKey);
      let minSeq = Number.MAX_SAFE_INTEGER;
      let maxSeq = 0;
      const groups = new Set<string>();
      let hasPublicRow = false;
      for (const { key, row } of rows) {
        if (row.updatedSeq < minSeq) minSeq = row.updatedSeq;
        if (row.updatedSeq > maxSeq) maxSeq = row.updatedSeq;
        for (const g of row.syncGroups) groups.add(g);
        if (row.syncGroups.length === 0 && !isSystemModel(key.model)) hasPublicRow = true;
      }
      metas.push({
        id,
        level,
        minSeq: minSeq === Number.MAX_SAFE_INTEGER ? 0 : minSeq,
        maxSeq,
        byteSize: bytes.byteLength,
        rowCount: rows.length,
        syncGroups: capSyncGroups(groups, maxGroups, hasPublicRow),
        schemaVersion: version,
        ...(rowKeyBounds(rows) ?? {}),
        footer: segmentFooterLoc(bytes),
      });
    };
    const cut = async (): Promise<void> => {
      const chunk = pending;
      pending = [];
      pendingBytes = 0;
      await upload(chunk);
    };

    return {
      async add(item: Row): Promise<void> {
        // Keep output segments strictly user-only or dedup-only so system rows
        // never stretch a user segment's key range across untouched segments.
        if (pending.length > 0 && isSystemModel(pending[0]!.key.model) !== isSystemModel(item.key.model)) {
          await cut();
        }
        pending.push(item);
        pendingBytes += approxBytes(item.row) + item.key.model.length + item.key.id.length;
        if (pendingBytes >= maxSegmentBytes) await cut();
      },
      async finish(): Promise<SegmentMeta[]> {
        await cut();
        return metas;
      },
    };
  };

  /** One sorted stream per chain of disjoint segments. */
  const chainStreams = (segments: SegmentMeta[]): Array<AsyncIterator<Row[]>> =>
    chainSegments(segments).map((chain) =>
      (async function* () {
        for (const seg of chain) yield* segmentBlocks(store, r2, codec, segmentObjectKey(prefix, seg.id), readAheadBytes);
      })(),
    );

  // What the swap changes: `l0` entries replaced (by nothing when they moved
  // down), segments leaving a level, and segments joining one.
  const inputs: SegmentMeta[] = [];
  const l0Replace = new Map<string, SegmentMeta[]>();
  const removedFromLevels = new Set<string>();
  const addedToLevel = new Map<number, SegmentMeta[]>();
  const addToLevel = (level: number, segments: SegmentMeta[]) => {
    if (segments.length > 0) addedToLevel.set(level, [...(addedToLevel.get(level) ?? []), ...segments]);
  };
  /** Outputs of this step that a later phase of it merged away again. */
  const supersededKeys: string[] = [];
  let outVersion = resume ? resume.outVersion : targetVersion;
  const WasmRowMerge = wasmRowMergeOf(codec);
  const codecBlockSize = (codec as { blockSize?: number }).blockSize;
  /** What every merge in the engine has in its spec. */
  const mergeSpec = (chains: SegmentMeta[][], level: number, version: number): Record<string, unknown> => ({
    inputs: chains.map((chain) =>
      chain.map((seg) => ({
        key: segmentObjectKey(prefix, seg.id),
        byteSize: seg.byteSize,
        ...(seg.footer ? { footer: seg.footer } : {}),
        ...(seg.minKey ? { minKey: seg.minKey } : {}),
        ...(seg.maxKey ? { maxKey: seg.maxKey } : {}),
        ...(seg.dedupMinKey ? { dedupMinKey: seg.dedupMinKey } : {}),
        ...(seg.dedupMaxKey ? { dedupMaxKey: seg.dedupMaxKey } : {}),
      })),
    ),
    targetLevel: level,
    schemaVersion: version,
    ...(codecBlockSize !== undefined ? { blockSize: codecBlockSize } : {}),
    maxSegmentBytes,
    ...(readAheadBytes !== undefined ? { readAheadBytes } : {}),
    maxSyncGroups: maxGroups,
    idPrefix: `seg-l${level}-${runId}`,
    startOutputNum: outputNum,
    ...(retention?.beforeSeq !== undefined ? { dedupBeforeSeq: retention.beforeSeq } : {}),
    ...(retention?.beforeCreatedAtMs !== undefined ? { dedupBeforeCreatedAtMs: retention.beforeCreatedAtMs } : {}),
    compactBuiltinCrdts: false,
    hostFolds: params.crdtCompactors !== undefined,
  });

  try {
    if (job) {
      if (!resume) {
        // Inputs no migration reaches keep their (older) version, and so does the output.
        for (const seg of [...job.upper, ...job.lower]) {
          if ((seg.schemaVersion ?? 1) < targetVersion) outVersion = Math.min(outVersion, seg.schemaVersion ?? 1);
        }
      }
      let mergedOutputs: SegmentMeta[];
      if (WasmRowMerge) {
        const effMaxSegBytes = resume ? resume.maxSegmentBytes : maxSegmentBytes;
        const effMaxGroups = resume ? resume.maxSyncGroups : maxGroups;
        const effReadAhead = resume ? resume.readAheadBytes : readAheadBytes;
        const { pruneTombstones, deeperRanges } = resume
          ? { pruneTombstones: resume.pruneTombstones, deeperRanges: resume.deeperRanges }
          : buildDeeperRanges(deeper);
        const spec = {
          ...mergeSpec([...chainSegments(job.lower), ...chainSegments(job.upper)], targetLevel, outVersion),
          maxSegmentBytes: effMaxSegBytes,
          ...(effReadAhead !== undefined ? { readAheadBytes: effReadAhead } : {}),
          maxSyncGroups: effMaxGroups,
          tombstoneWatermark: watermark,
          pruneTombstones,
          deeperRanges,
          ...(resume ? { resumeAfterKey: resume.resumeAfterKey } : {}),
        };
        const res = await runWasmRowMerge({
          WasmRowMerge,
          store,
          prefix,
          spec,
          uploadedKeys,
          slice: params.slice,
          crdtCompactors: params.crdtCompactors,
        });
        prunedTombstones += res.prunedTombstones;
        const allOutputs = resume ? [...resume.outputs, ...res.outputs] : res.outputs;
        outputNum += res.outputs.length;
        if (res.pausedAfterKey) {
          return {
            status: "in_progress",
            migration: false,
            sourceLevel: job.sourceLevel,
            targetLevel,
            inputs: [...job.upper, ...job.lower],
            outputs: [],
            manifest: toManifestV2(base),
            etag: loaded.etag,
            swapAttempts: 0,
            prunedTombstones,
            deletedKeys: [],
            pinnedKeys: [],
            checkpoint: {
              kind: "rows",
              compactorEpoch,
              baseLevelsFingerprint: baseLevelsFp,
              runId,
              sourceLevel: job.sourceLevel,
              targetLevel,
              outVersion,
              upper: job.upper,
              lower: job.lower,
              deeperRanges,
              pruneTombstones,
              watermark,
              ...(retention ? { dedupRetention: retention } : {}),
              maxSegmentBytes: effMaxSegBytes,
              maxSyncGroups: effMaxGroups,
              ...(effReadAhead !== undefined ? { readAheadBytes: effReadAhead } : {}),
              resumeAfterKey: res.pausedAfterKey,
              nextOutputNum: outputNum,
              outputs: allOutputs,
              uploadedKeys: [...uploadedKeys],
              prunedTombstones,
            },
          };
        }
        mergedOutputs = allOutputs;
      } else {
        const writer = newWriter(targetLevel, outVersion);
        // Lower level first, so equal keys fold in the order old-to-new.
        await mergeSortedStreams([...chainStreams(job.lower), ...chainStreams(job.upper)], async (item) => {
          const out = prepare(item, true);
          if (out) await writer.add(out);
        });
        mergedOutputs = await writer.finish();
      }
      inputs.push(...job.upper, ...job.lower);
      const l0Ids = new Set(resolved.l0.map((s) => s.id));
      for (const seg of inputs) {
        if (l0Ids.has(seg.id)) l0Replace.set(seg.id, []);
        else removedFromLevels.add(seg.id);
      }
      addToLevel(targetLevel, mergedOutputs);
    } else {
      // Migration. Every outdated segment is rewritten on its own, a block at a
      // time, into the level it already is in: a row whose key the migration
      // keeps stays where it was, so the level structure (and which copy of a
      // row sits below which) is untouched. Rows whose key changes can land
      // anywhere, so they are set aside in sorted runs and then merged into the
      // deepest level. Tombstones are never pruned here.
      const located: Array<{ seg: SegmentMeta; level: number }> = [
        ...resolved.l0.map((seg) => ({ seg, level: 0 })),
        ...Array.from(resolved.byLevel, ([level, segments]) => segments.map((seg) => ({ seg, level }))).flat(),
      ].filter(({ seg }) => needsMigration(seg));

      const runs: SegmentMeta[] = [];
      const runBytes = Math.min(maxSegmentBytes, MIGRATION_RUN_BYTES);
      let moved: Row[] = [];
      let movedBytes = 0;
      const flushRun = async (): Promise<void> => {
        if (moved.length === 0) return;
        const rows = sortAndMergeRows(moved);
        moved = [];
        movedBytes = 0;
        const writer = newWriter(deepestLevel, targetVersion, "run");
        for (const item of rows) await writer.add(item);
        runs.push(...await writer.finish());
      };
      /** The row at the target version when it keeps its key. Otherwise `null`, and a row with a new key joins a run. */
      const migrate = async (item: Row, segVersion: number): Promise<Row | null> => {
        const out = registry.migrateRows([{ key: item.key, row: item.row }], segVersion, targetVersion)[0];
        if (!out) return null;
        // The document id follows the row, also to a new key.
        const migrated: Row = { ...out, docId: item.docId ?? null };
        if (cmpRowKeysBytewise(migrated.key, item.key) === 0) return prepare(migrated, false);
        moved.push(migrated);
        movedBytes += approxBytes(migrated.row) + migrated.key.model.length + migrated.key.id.length;
        if (movedBytes >= runBytes) await flushRun();
        return null;
      };

      for (const { seg, level } of located) {
        const segVersion = seg.schemaVersion ?? 1;
        let outs: SegmentMeta[];
        if (WasmRowMerge) {
          const spec = {
            ...mergeSpec([[seg]], level, targetVersion),
            hostMigrates: registry.keyChanges(segVersion, targetVersion).models ?? ["*"],
          };
          ({ outputs: outs } = await runWasmRowMerge({
            WasmRowMerge,
            store,
            prefix,
            spec,
            uploadedKeys,
            crdtCompactors: params.crdtCompactors,
            migrate: async (item) => (await migrate(item, segVersion))?.row ?? null,
          }));
          outputNum += outs.length;
        } else {
          const writer = newWriter(level, targetVersion);
          for await (const block of segmentBlocks(store, r2, codec, segmentObjectKey(prefix, seg.id), readAheadBytes)) {
            for (const item of block) {
              const out = isSystemModel(item.key.model) ? prepare(item, false) : await migrate(item, segVersion);
              if (out) await writer.add(out);
            }
          }
          outs = await writer.finish();
        }
        inputs.push(seg);
        if (level === 0) {
          l0Replace.set(seg.id, outs);
        } else {
          removedFromLevels.add(seg.id);
          addToLevel(level, outs);
        }
      }
      await flushRun();

      if (runs.length > 0) {
        // Merge the runs with the segments of the deepest level they overlap
        // (as that level stands after the rewrite above), keeping it disjoint.
        const ownOutputs = addedToLevel.get(deepestLevel) ?? [];
        const ownIds = new Set(ownOutputs.map((s) => s.id));
        const levelNow = [
          ...(resolved.byLevel.get(deepestLevel) ?? []).filter((s) => !removedFromLevels.has(s.id)),
          ...ownOutputs,
        ];
        const lower = overlapping(levelNow, runs);
        for (const seg of lower) {
          if ((seg.schemaVersion ?? 1) < targetVersion) outVersion = Math.min(outVersion, seg.schemaVersion ?? 1);
        }
        let merged: SegmentMeta[];
        if (WasmRowMerge) {
          const chains = [...chainSegments(lower), ...chainSegments(runs)];
          const share = Math.max(64 * 1024, Math.floor(MIGRATION_READ_AHEAD_BYTES / chains.length));
          const spec = {
            ...mergeSpec(chains, deepestLevel, outVersion),
            readAheadBytes: Math.min(readAheadBytes ?? DEFAULT_READ_AHEAD_BYTES, share),
          };
          ({ outputs: merged } = await runWasmRowMerge({
            WasmRowMerge,
            store,
            prefix,
            spec,
            uploadedKeys,
            crdtCompactors: params.crdtCompactors,
          }));
          outputNum += merged.length;
        } else {
          const writer = newWriter(deepestLevel, outVersion);
          await mergeSortedStreams([...chainStreams(lower), ...chainStreams(runs)], async (item) => {
            const out = prepare(item, false);
            if (out) await writer.add(out);
          });
          merged = await writer.finish();
        }
        const lowerIds = new Set(lower.map((s) => s.id));
        for (const seg of lower) {
          if (ownIds.has(seg.id)) {
            supersededKeys.push(segmentObjectKey(prefix, seg.id));
          } else {
            inputs.push(seg);
            removedFromLevels.add(seg.id);
          }
        }
        addedToLevel.set(deepestLevel, [...ownOutputs.filter((s) => !lowerIds.has(s.id)), ...merged]);
        // The runs were only ever inputs of the merge above.
        const runKeys = runs.map((s) => segmentObjectKey(prefix, s.id));
        await store.delete(runKeys);
        for (const key of runKeys) uploadedKeys.splice(uploadedKeys.indexOf(key), 1);
      }
      if (supersededKeys.length > 0) {
        await store.delete(supersededKeys);
        for (const key of supersededKeys) uploadedKeys.splice(uploadedKeys.indexOf(key), 1);
      }
    }
  } catch (err) {
    if (uploadedKeys.length > 0) await store.delete(uploadedKeys).catch(() => {});
    throw err;
  }

  // New level lists: consumed entries out, outputs in.
  const outputs = [...Array.from(l0Replace.values()).flat(), ...Array.from(addedToLevel.values()).flat()];
  const nextByLevel = new Map<number, SegmentMeta[]>();
  const touched = new Set<number>(addedToLevel.keys());
  for (const [level, segments] of resolved.byLevel) {
    const kept = segments.filter((s) => !removedFromLevels.has(s.id));
    if (kept.length !== segments.length) touched.add(level);
    if (kept.length > 0) nextByLevel.set(level, kept);
  }
  for (const [level, segments] of addedToLevel) {
    if (segments.length === 0) continue;
    nextByLevel.set(level, sortLevelSegments([...(nextByLevel.get(level) ?? []), ...segments]));
  }
  const totalLevelSegments = Array.from(nextByLevel.values()).reduce((n, s) => n + s.length, 0);
  const baseLevels = base.levels;
  const perLevel =
    (baseLevels !== null && typeof baseLevels === "object") ||
    (options.perLevelManifestThresholdSegments !== undefined &&
      totalLevelSegments > options.perLevelManifestThresholdSegments);

  const newManifestKeys: string[] = [];
  let nextLevels: ManifestV2["levels"] = null;
  try {
    if (totalLevelSegments === 0) {
      nextLevels = null;
    } else if (!perLevel) {
      const flat = Array.from(nextByLevel.keys())
        .sort((a, b) => a - b)
        .flatMap((level) => nextByLevel.get(level)!);
      const key = await writeLevelsManifest(store, prefix, flat, undefined, params.compactorEpoch);
      newManifestKeys.push(key);
      nextLevels = key;
    } else {
      const map: Record<number, string> = {};
      const existing = baseLevels !== null && typeof baseLevels === "object" ? baseLevels : {};
      for (const level of Array.from(nextByLevel.keys()).sort((a, b) => a - b)) {
        const reuse = existing[level];
        if (reuse !== undefined && !touched.has(level)) {
          map[level] = reuse;
          continue;
        }
        const key = await writeLevelsManifest(store, prefix, nextByLevel.get(level)!, level, params.compactorEpoch);
        newManifestKeys.push(key);
        map[level] = key;
      }
      nextLevels = map;
    }
  } catch (err) {
    await store.delete([...uploadedKeys, ...newManifestKeys]).catch(() => {});
    throw err;
  }

  const levelsFingerprint = (m: ManifestV2): string => JSON.stringify(m.levels);
  const baseFingerprint = levelsFingerprint(base);
  const levelsAtTarget = Array.from(nextByLevel.values()).every((segments) =>
    segments.every((s) => (s.schemaVersion ?? 1) >= targetVersion),
  );

  // What the swap leaves without a reference: pinned by a checkpoint it adds.
  const keptManifestKeys = new Set(levelsManifestKeys(nextLevels));
  const replacedKeys = [
    ...inputs.map((s) => segmentObjectKey(prefix, s.id)),
    ...levelsManifestKeys(base.levels).filter((k) => !keptManifestKeys.has(k)),
  ];
  const pin = new CompactionCheckpoint(store, prefix, replacedKeys, {
    ...(options.checkpointLifetimeMs !== undefined ? { lifetimeMs: options.checkpointLifetimeMs } : {}),
    ...(options.nowMs !== undefined ? { nowMs: options.nowMs } : {}),
    ...(params.compactorEpoch !== undefined ? { compactorEpoch: params.compactorEpoch } : {}),
  });

  // Swap, rebasing onto a manifest that only gained `l0` segments in the
  // meantime (from the owner, or from a new owner that took over).
  const maxAttempts = Math.max(1, params.maxSwapAttempts ?? 8);
  let current = base;
  let etag = loaded.etag;
  let swapped: { manifest: ManifestV2; etag: string } | null = null;
  let attempts = 0;
  let fenced = false;
  while (attempts < maxAttempts) {
    attempts++;
    await params.beforeSwap?.(attempts);
    const l0 = current.l0.flatMap((s) => l0Replace.get(s.id) ?? [s]);
    const tombstoneWatermark = Math.max(current.tombstoneWatermark, watermark);
    const { seqCheckpoints: _dropped, ...rest } = toManifestV2(current);
    const seqCheckpoints = pruneSeqCheckpoints(current.seqCheckpoints, tombstoneWatermark);
    let checkpoints: Awaited<ReturnType<CompactionCheckpoint["apply"]>>;
    try {
      checkpoints = await pin.apply(current.checkpoints);
    } catch (err) {
      await pin.aborted(current.checkpoints);
      await discardStepOutputs(store, prefix, current, [...uploadedKeys, ...newManifestKeys], cacheOpt);
      throw err;
    }
    const next: ManifestV2 = withCheckpoints(
      {
        ...rest,
        l0,
        levels: nextLevels,
        tombstoneWatermark,
        // A migration only raises the version once no segment is left behind it.
        schemaVersion: job
          ? Math.max(current.schemaVersion, outVersion)
          : levelsAtTarget && l0.every((s) => (s.schemaVersion ?? 1) >= targetVersion)
            ? Math.max(current.schemaVersion, targetVersion)
            : current.schemaVersion,
        ...(seqCheckpoints ? { seqCheckpoints } : {}),
      },
      checkpoints,
    );
    const res = await manifestStore.swap(etag, next);
    if (res !== "conflict") {
      swapped = { manifest: next, etag: res.etag };
      break;
    }
    const latest = await manifestStore.load();
    if (!latest) break;
    current = latest.manifest;
    etag = latest.etag;
    // "conflict" also answers a swap that was applied and then retried by the
    // store: the manifest naming this step's levels objects, or listing its
    // checkpoint, is that swap.
    const namedLevels = new Set(levelsManifestKeys(current.levels));
    if (
      (newManifestKeys.length > 0 && newManifestKeys.every((key) => namedLevels.has(key))) ||
      pin.appliedIn(current.checkpoints)
    ) {
      swapped = { manifest: toManifestV2(current), etag };
      break;
    }
    if (current.compactorEpoch !== compactorEpoch) {
      // Another compactor claimed the workspace: this step must not land.
      fenced = true;
      break;
    }
    const l0Ids = new Set(current.l0.map((s) => s.id));
    const rebasable =
      levelsFingerprint(current) === baseFingerprint &&
      Array.from(l0Replace.keys()).every((id) => l0Ids.has(id));
    if (!rebasable) break;
  }

  const sourceLevel = job ? job.sourceLevel : 0;
  if (!swapped) {
    // Neither the outputs nor the checkpoint object go when `current` names them after all.
    await pin.aborted(current.checkpoints);
    await discardStepOutputs(store, prefix, current, [...uploadedKeys, ...newManifestKeys], cacheOpt);
    if (fenced && params.compactorEpoch !== undefined) {
      throw new CompactorFencedError(params.compactorEpoch, current.compactorEpoch);
    }
    return {
      status: "aborted",
      migration: !job,
      sourceLevel,
      targetLevel,
      inputs,
      outputs: [],
      manifest: toManifestV2(current),
      etag,
      swapAttempts: attempts,
      prunedTombstones: 0,
      deletedKeys: [],
      pinnedKeys: [],
    };
  }

  // The new manifest no longer names the inputs; its checkpoint keeps them
  // for the readers of the previous one (deleted here only with lifetime 0).
  const { deleted: deletedKeys, pinned: pinnedKeys } = await pin.committed();

  return {
    status: "compacted",
    migration: !job,
    sourceLevel,
    targetLevel,
    inputs,
    outputs,
    manifest: swapped.manifest,
    etag: swapped.etag,
    swapAttempts: attempts,
    prunedTombstones,
    deletedKeys,
    pinnedKeys,
  };
}

/**
 * Run compaction steps until none is due (at most `maxRounds`, default 8).
 * Returns the steps that ran.
 */
export async function compactLeveled(
  params: CompactLeveledParams & { maxRounds?: number },
): Promise<LeveledCompactionResult[]> {
  const results: LeveledCompactionResult[] = [];
  const maxRounds = Math.max(1, params.maxRounds ?? 8);
  let force = params.force === true;
  for (let round = 0; round < maxRounds; round++) {
    const result = await compactLeveledOnce({ ...params, force });
    if (!result) break;
    results.push(result);
    if (result.status !== "compacted") break;
    // `force` applies to the first compaction only (a migration step leaves
    // `l0` where it is): later steps follow the level targets.
    if (!result.migration) force = false;
  }
  return results;
}

// -----------------------------------------------------------------------------
// Orphan sweeper
// -----------------------------------------------------------------------------

/**
 * The manifest a compaction step starts from. Throws `CompactorFencedError`
 * when `compactorEpoch` is given and the manifest names another one. Before
 * that, the checkpoints that expired leave the manifest and what they kept
 * is deleted (`reclaimExpiredCheckpoints`), so a workspace that is compacted
 * needs no sweeper for it; a fenced compactor removes none. `null`: there is
 * no manifest.
 */
export async function loadStepBase(
  manifestStore: ObjectManifestStore,
  options: { compactorEpoch?: number; nowMs?: number; cache?: LevelsManifestCache; indexLevelsCache?: IndexLevelsCache } = {},
): Promise<{ manifest: ManifestV2; etag: string } | null> {
  const fence = (manifest: ManifestV2) => {
    if (options.compactorEpoch !== undefined && manifest.compactorEpoch !== options.compactorEpoch) {
      throw new CompactorFencedError(options.compactorEpoch, manifest.compactorEpoch);
    }
  };
  let loaded = await manifestStore.load();
  if (!loaded) return null;
  fence(loaded.manifest);
  if (hasExpiredCheckpoints(loaded.manifest, options.nowMs ?? Date.now())) {
    await reclaimExpiredCheckpoints(manifestStore.store, manifestStore.prefix, options);
    loaded = await manifestStore.load();
    if (!loaded) return null;
    fence(loaded.manifest);
  }
  return loaded;
}

/**
 * Delete what a compaction step uploaded (`keys`) once its swap did not land
 * on `latest`, the manifest it lost to. Keys `latest` names are kept: a swap
 * the store reported as lost may have been applied (and built upon) after
 * all. So are keys one of its checkpoints pins: outputs that were named and
 * replaced again since. When `latest` cannot be resolved nothing is deleted
 * and the orphan sweeper takes over.
 */
export async function discardStepOutputs(
  store: ObjectStoreLike,
  prefix: string,
  latest: ManifestV2,
  keys: string[],
  options: { cache?: LevelsManifestCache; indexLevelsCache?: IndexLevelsCache } = {},
): Promise<void> {
  if (keys.length === 0) return;
  try {
    const named = await manifestObjectKeys(store, prefix, latest, options);
    for (const key of await checkpointPinnedKeys(store, prefix, latest.checkpoints)) named.add(key);
    const unnamed = keys.filter((key) => !named.has(key));
    if (unnamed.length > 0) await store.delete(unnamed);
  } catch {
    // Left for `sweepOrphans`.
  }
}

async function listAll(
  store: ObjectStoreLike,
  prefix: string,
): Promise<Array<{ key: string; size: number; lastModifiedMs?: number }>> {
  const out: Array<{ key: string; size: number; lastModifiedMs?: number }> = [];
  let startAfter: string | undefined;
  for (;;) {
    const page = await store.list({ prefix, ...(startAfter !== undefined ? { startAfter } : {}) });
    out.push(...page.objects);
    const next = page.nextCursor ?? page.objects[page.objects.length - 1]?.key;
    if (!page.truncated || !next) break;
    startAfter = next;
  }
  return out;
}

/** The kinds of object `sweepOrphans` judges. */
export const ORPHAN_KINDS = ["segments", "manifests", "index"] as const;
/**
 * - `segments`: `segments/*.sbseg`.
 * - `manifests`: the levels manifests `manifests/<id>.json` and the checkpoint objects `manifests/ckpt-<id>.json`.
 * - `index`: the search index, `index/*.sbidx` and its levels objects `manifests/idx-<id>.json`.
 */
export type OrphanKind = (typeof ORPHAN_KINDS)[number];

export interface OrphanSweepKindOptions {
  /** Minimum age of an orphan of this kind (default: the sweep's `graceMs`). */
  graceMs?: number;
  /** Report orphans of this kind in `wouldDelete` and delete none (default: the sweep's `dryRun`). */
  dryRun?: boolean;
}

export interface OrphanSweepOptions {
  /** Minimum age of an orphan before it is deleted (default 10 minutes). */
  graceMs?: number;
  nowMs?: number;
  levelsCache?: LevelsManifestCache;
  /** Epoch of the owner running the sweep: nothing is deleted once the manifest names a later one. */
  ownerEpoch?: number;
  /** The compactor epoch the caller holds: only then are unreferenced outputs of the manifest's compactor epoch deleted. */
  compactorEpoch?: number;
  /** Report in `wouldDelete` and change nothing: no object is deleted and no checkpoint leaves the manifest. */
  dryRun?: boolean;
  /**
   * Per kind: `false` leaves the kind alone (it is not even listed), an
   * object overrides `graceMs` and `dryRun` for it. Kinds left out are swept
   * with the sweep's own options.
   */
  kinds?: Partial<Record<OrphanKind, OrphanSweepKindOptions | boolean>>;
}

export interface OrphanSweepResult {
  /** Keys deleted: what the removed checkpoints kept, and the unreferenced objects. */
  deleted: string[];
  /** Keys a dry run found and left in the store. */
  wouldDelete: string[];
  /** Objects of the swept kinds that are referenced, pinned, too young, or 0-byte. */
  kept: number;
  /** Ids of the checkpoints this sweep removed from `manifest.json` (none in a dry run of `manifests`). */
  expiredCheckpoints: string[];
  byKind: Record<OrphanKind, { deleted: string[]; wouldDelete: string[] }>;
}

/** The kind of an object key under `segments/`, `index/` or `manifests/` of `prefix`; `null` for any other key. */
export function orphanKindOf(prefix: string, key: string): OrphanKind | null {
  if (key.startsWith(`${prefix}/txstate/`)) return "manifests";
  if (key.startsWith(`${prefix}/segments/`)) return "segments";
  if (key.startsWith(`${prefix}/index/`)) return "index";
  const manifests = `${prefix}/manifests/`;
  if (!key.startsWith(manifests)) return null;
  // `writeIndexLevels` names its objects `idx-<id>.json`. Levels manifests (`<id>.json`) and
  // checkpoint objects (`ckpt-<id>.json`) are `manifests`.
  return key.startsWith("idx-", manifests.length) ? "index" : "manifests";
}

/**
 * Garbage collection of one workspace prefix. First the checkpoints that
 * expired leave `manifest.json` (one CAS swap, `reclaimExpiredCheckpoints`)
 * and the objects only they kept are deleted. Then every object under
 * `segments/`, `index/` and `manifests/` that neither the manifest nor one of
 * its checkpoints references goes: outputs of a compaction or consolidation
 * that crashed before its swap (or of a fenced owner, whose swap failed), and
 * anything an interrupted delete left behind.
 *
 * An object uploaded just before its manifest swap is unreferenced for a
 * moment, so only objects older than `graceMs` (default 10 minutes) are
 * deleted in that second pass; an object whose age the store does not report
 * is kept unless `graceMs` is 0. Never touches `packs/`, `manifest.json`, or
 * 0-byte seal files.
 *
 * With `ownerEpoch` (the epoch of the owner running the sweep) nothing is
 * deleted and no checkpoint removed once the manifest names a later epoch: a
 * fenced owner must not judge what the owner that replaced it is still about
 * to reference.
 *
 * A compactor that claimed an epoch writes it into the ids of its outputs
 * (`compactorObjectId`, also of its checkpoint objects), and a step of the
 * manifest's compactor epoch may take longer than any grace period. So its
 * unreferenced outputs are only deleted for a caller that passes that epoch
 * as `compactorEpoch`: the compactor itself, which knows no step of its own
 * is in flight (`WorkspaceCompactor.sweepOrphans`). Outputs of an earlier
 * compactor epoch can never be referenced again and go after the grace
 * period, whoever sweeps. A caller whose `compactorEpoch` the manifest no
 * longer names (a fenced compactor) removes no checkpoint either.
 *
 * `kinds` sweeps segments, levels manifests and the search index each with
 * its own `graceMs` and `dryRun`, or not at all. Checkpoints belong to
 * `manifests`: they leave the manifest only in a sweep that deletes that
 * kind. Of what they kept, such a sweep deletes the kinds it deletes; the
 * rest is unreferenced from then on and judged like any orphan of its kind.
 *
 * A dry run changes nothing: it swaps no manifest and deletes no object. It
 * reports the unreferenced objects in `wouldDelete`, and a dry run of
 * `manifests` also the expired checkpoints' objects and what they kept of
 * the kinds that are a dry run too.
 */
export async function sweepOrphans(
  store: ObjectStoreLike,
  prefix: string,
  options: OrphanSweepOptions = {},
): Promise<OrphanSweepResult> {
  const now = options.nowMs ?? Date.now();
  const policy = new Map<OrphanKind, { graceMs: number; dryRun: boolean }>();
  for (const kind of ORPHAN_KINDS) {
    const k = options.kinds?.[kind] ?? true;
    if (k === false) continue;
    const own = k === true ? {} : k;
    policy.set(kind, {
      graceMs: own.graceMs ?? options.graceMs ?? 10 * 60 * 1000,
      dryRun: own.dryRun ?? options.dryRun === true,
    });
  }
  const cacheOpt = options.levelsCache ? { cache: options.levelsCache } : {};
  const fenced = (manifest: ManifestV2) => options.ownerEpoch !== undefined && manifest.epoch > options.ownerEpoch;
  // Who may remove checkpoints: not a fenced owner, and not a compactor the manifest no longer names.
  const guards = {
    ...(options.ownerEpoch !== undefined ? { ownerEpoch: options.ownerEpoch } : {}),
    ...(options.compactorEpoch !== undefined ? { compactorEpoch: options.compactorEpoch } : {}),
  };
  const result: OrphanSweepResult = {
    deleted: [],
    wouldDelete: [],
    kept: 0,
    expiredCheckpoints: [],
    byKind: {
      segments: { deleted: [], wouldDelete: [] },
      manifests: { deleted: [], wouldDelete: [] },
      index: { deleted: [], wouldDelete: [] },
    },
  };
  const record = (key: string, kind: OrphanKind, outcome: "deleted" | "wouldDelete") => {
    result[outcome].push(key);
    result.byKind[kind][outcome].push(key);
  };

  const checkpoints = policy.get("manifests");
  const first = checkpoints ? await store.get(manifestObjectKey(prefix)) : null;
  if (checkpoints && first && first !== "not-modified") {
    const manifest = parseManifestV2(await first.text());
    if (hasExpiredCheckpoints(manifest, now)) {
      const { dryRun } = checkpoints;
      const kindOf = (key: string) => orphanKindOf(prefix, key);
      const reclaimed = await reclaimExpiredCheckpoints(store, prefix, {
        nowMs: now,
        ...guards,
        ...cacheOpt,
        dryRun,
        // Only kinds swept the way `manifests` is: what another kind would lose stays for a sweep of that kind.
        deletable: (key) => policy.get(kindOf(key) ?? "manifests")?.dryRun === dryRun,
      });
      if (!dryRun) result.expiredCheckpoints.push(...reclaimed.removed.map((cp) => cp.id));
      for (const key of reclaimed.deleted) record(key, kindOf(key) ?? "manifests", "deleted");
      for (const key of reclaimed.wouldDelete) record(key, kindOf(key) ?? "manifests", "wouldDelete");
    }
  }

  // List first: everything listed existed before the manifest read below.
  const listed: Array<{ key: string; size: number; lastModifiedMs?: number; kind: OrphanKind }> = [];
  const listKinds = async (dir: string) => {
    for (const obj of await listAll(store, `${prefix}/${dir}/`)) {
      const kind = orphanKindOf(prefix, obj.key);
      if (kind && policy.has(kind)) listed.push({ ...obj, kind });
    }
  };
  if (policy.has("segments")) await listKinds("segments");
  if (policy.has("index")) await listKinds("index");
  if (policy.has("manifests")) await listKinds("txstate");
  if (policy.has("manifests") || policy.has("index")) await listKinds("manifests");
  result.kept = listed.length;
  if (listed.length === 0) return result;

  let referenced: Set<string> | null = null;
  let manifestCompactorEpoch = 0;
  for (let attempt = 0; attempt < 2 && !referenced; attempt++) {
    const obj = await store.get(manifestObjectKey(prefix));
    // Without a manifest nothing is known to be unreferenced.
    if (!obj || obj === "not-modified") return result;
    const manifest = parseManifestV2(await obj.text());
    if (fenced(manifest)) return result;
    manifestCompactorEpoch = manifest.compactorEpoch;
    try {
      referenced = new Set([
        ...(await manifestObjectKeys(store, prefix, manifest, cacheOpt)),
        // What a checkpoint pins, and the objects that say so.
        ...(manifest.checkpoints ?? []).map((cp) => checkpointObjectKey(prefix, cp.id)),
        ...(await checkpointPinnedKeys(store, prefix, manifest.checkpoints)),
      ]);
    } catch (err) {
      if (
        !(err instanceof LevelsManifestMissingError) &&
        !(err instanceof IndexLevelsMissingError) &&
        !(err instanceof CheckpointMissingError)
      ) {
        throw err;
      }
    }
  }
  if (!referenced) return result;

  const orphans: string[] = [];
  for (const obj of listed) {
    if (obj.size === 0 || referenced.has(obj.key)) continue;
    const { graceMs, dryRun } = policy.get(obj.kind)!;
    if (graceMs > 0 && (obj.lastModifiedMs === undefined || now - obj.lastModifiedMs < graceMs)) continue;
    // Possibly an output of a step the manifest's compactor has in flight.
    const writtenUnder = compactorEpochOfKey(obj.key);
    if (
      writtenUnder !== null &&
      writtenUnder >= manifestCompactorEpoch &&
      options.compactorEpoch !== manifestCompactorEpoch
    ) {
      continue;
    }
    if (!dryRun) orphans.push(obj.key);
    record(obj.key, obj.kind, dryRun ? "wouldDelete" : "deleted");
  }
  if (orphans.length > 0) await store.delete(orphans);
  const found = new Set([...result.deleted, ...result.wouldDelete]);
  result.kept = listed.filter((obj) => !found.has(obj.key)).length;
  return result;
}
