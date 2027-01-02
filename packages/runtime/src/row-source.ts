/**
 * RFC 0002 Phase 2: lazy row read-through. A `RowSource` answers "what is the
 * raw state of this row" without hydrating the workspace: hot overlay first,
 * then a row LRU, then point lookups in the segments whose key range can hold
 * the row (range reads of one data block each, skipped by the segment's key
 * Bloom filter when the row is not there).
 *
 * It also owns the `__sb_dedup` system rows: committed client event ids are
 * written into segments at consolidation, so idempotency survives a cold
 * restart after the WAL (and its dedup table) was trimmed.
 */

import {
  type CommittedEvent,
  type RowKey,
  type RowState,
} from "@syncbase/client";
import { approxBytes } from "./pack.ts";
import { mergeRowStates } from "./row-merge.ts";
import type { FooterLoc, R2BucketLike, SegmentCodec, SegmentMeta } from "./bindings.ts";
import type { ObjectStoreLike, SegmentBlockCache } from "./object-store.ts";
import { type RangeReadableSegmentCodec, type SegmentRow, SegmentObjectMissingError } from "./wasm-codec.ts";

/** Models starting with this prefix are engine-internal and never reach a client. */
export const SYSTEM_MODEL_PREFIX = "__sb_";
/** System model holding one row per committed client event id. */
export const DEDUP_MODEL = "__sb_dedup";

export function isSystemModel(model: string): boolean {
  return model.startsWith(SYSTEM_MODEL_PREFIX);
}

/** Drop system rows (`__sb_*`) from rows about to leave the server. */
export function withoutSystemRows<T extends { key: RowKey }>(rows: T[]): T[] {
  for (const r of rows) {
    if (isSystemModel(r.key.model)) return rows.filter((x) => !isSystemModel(x.key.model));
  }
  return rows;
}

export interface DedupEntry {
  clientEventId: string;
  seq: number;
  createdAt: number;
}

/** `__sb_dedup` row for one committed client event id. */
export function encodeDedupRow(
  clientEventId: string,
  seq: number,
  createdAt: number,
): { key: RowKey; row: RowState } {
  return {
    key: { model: DEDUP_MODEL, id: clientEventId },
    row: {
      fields: {
        seq: { seq, kind: "scalar", value: seq },
        createdAt: { seq, kind: "scalar", value: createdAt },
      },
      deletedAt: null,
      recreatedSeq: 0,
      syncGroupsSeq: 0,
      syncGroups: [],
      updatedSeq: seq,
    },
  };
}

export function decodeDedupRow(item: { key: RowKey; row: RowState }): DedupEntry | null {
  if (item.key.model !== DEDUP_MODEL) return null;
  const seq = item.row.fields.seq;
  const createdAt = item.row.fields.createdAt;
  const seqValue = seq && seq.kind === "scalar" ? Number(seq.value) : item.row.updatedSeq;
  return {
    clientEventId: item.key.id,
    seq: Number.isFinite(seqValue) ? seqValue : item.row.updatedSeq,
    createdAt: createdAt && createdAt.kind === "scalar" ? Number(createdAt.value) || 0 : 0,
  };
}

function cmpRowKey(a: RowKey, b: RowKey): number {
  return a.model < b.model ? -1 : a.model > b.model ? 1 : a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

export function isDedupOnlySegment(seg: SegmentMeta): boolean {
  return (
    seg.minKey !== undefined &&
    seg.maxKey !== undefined &&
    isSystemModel(seg.minKey.model) &&
    isSystemModel(seg.maxKey.model)
  );
}

/**
 * Key bounds of `rows` in segment key order for `SegmentMeta`.
 *
 * When a segment holds both user rows and `__sb_dedup` system rows (L0),
 * `minKey`/`maxKey` cover the user rows and `dedupMinKey`/`dedupMaxKey` cover
 * the system rows so leveled compaction and user lookups never treat the gap
 * between user models and `__sb_dedup` as live data. Pure system-row segments
 * (compacted L1+ dedup segments) store their bounds in both pairs.
 */
/**
 * The footer location a segment's 32-byte trailer names (`SBSEG001`:
 * footer offset u64, length u32, CRC32 u32, little-endian), for its
 * `SegmentMeta.footer`.
 */
export function segmentFooterLoc(bytes: Uint8Array): FooterLoc {
  const magic = bytes.byteLength >= 40 ? String.fromCharCode(...bytes.subarray(bytes.byteLength - 8)) : "";
  if (magic !== "SBSEG001") throw new Error("segment bytes without an SBSEG001 trailer");
  const t = new DataView(bytes.buffer, bytes.byteOffset + bytes.byteLength - 32, 32);
  const offset = Number(t.getBigUint64(0, true));
  return { offset, len: t.getUint32(8, true), crc32: t.getUint32(12, true) };
}

export function rowKeyBounds(
  rows: ReadonlyArray<{ key: RowKey }>,
): { minKey: RowKey; maxKey: RowKey; dedupMinKey?: RowKey; dedupMaxKey?: RowKey } | null {
  if (rows.length === 0) return null;
  let uMin: RowKey | undefined;
  let uMax: RowKey | undefined;
  let sMin: RowKey | undefined;
  let sMax: RowKey | undefined;
  for (const { key } of rows) {
    if (isSystemModel(key.model)) {
      if (!sMin || cmpRowKey(key, sMin) < 0) sMin = key;
      if (!sMax || cmpRowKey(key, sMax) > 0) sMax = key;
    } else {
      if (!uMin || cmpRowKey(key, uMin) < 0) uMin = key;
      if (!uMax || cmpRowKey(key, uMax) > 0) uMax = key;
    }
  }
  if (uMin && uMax) {
    return {
      minKey: { ...uMin },
      maxKey: { ...uMax },
      ...(sMin && sMax ? { dedupMinKey: { ...sMin }, dedupMaxKey: { ...sMax } } : {}),
    };
  }
  if (sMin && sMax) {
    return {
      minKey: { ...sMin },
      maxKey: { ...sMax },
      dedupMinKey: { ...sMin },
      dedupMaxKey: { ...sMax },
    };
  }
  return null;
}

/** True when `key` falls inside `seg`'s recorded user or dedup key range. */
export function segmentCanHoldKey(seg: SegmentMeta, key: RowKey): boolean {
  if (isSystemModel(key.model)) {
    if (seg.dedupMinKey && seg.dedupMaxKey) {
      return cmpRowKey(key, seg.dedupMinKey) >= 0 && cmpRowKey(key, seg.dedupMaxKey) <= 0;
    }
    if (isDedupOnlySegment(seg)) {
      return cmpRowKey(key, seg.minKey!) >= 0 && cmpRowKey(key, seg.maxKey!) <= 0;
    }
    // User-only segment with bounds (no `dedupMinKey` and maxKey is not a system model).
    if (seg.minKey && seg.maxKey && !isSystemModel(seg.maxKey.model)) return false;
    return (
      (!seg.minKey || cmpRowKey(key, seg.minKey) >= 0) &&
      (!seg.maxKey || cmpRowKey(key, seg.maxKey) <= 0)
    );
  }
  if (isDedupOnlySegment(seg)) return false;
  return (
    (!seg.minKey || cmpRowKey(key, seg.minKey) >= 0) &&
    (!seg.maxKey || cmpRowKey(key, seg.maxKey) <= 0)
  );
}

/** Merged segment state of a row and the largest document id stored with its versions. */
export interface FlushedRow {
  row: RowState;
  docId: number | null;
}

function maxDocId(a: number | null | undefined, b: number | null | undefined): number | null {
  if (a === null || a === undefined) return b ?? null;
  if (b === null || b === undefined) return a;
  return Math.max(a, b);
}

function compound(model: string, id: string): string {
  return `${model}\x1f${id}`;
}

function hasPointLookups(
  codec: SegmentCodec,
): codec is SegmentCodec & Required<Pick<RangeReadableSegmentCodec, "getRawRowsRange">> {
  return typeof (codec as Partial<RangeReadableSegmentCodec>).getRawRowsRange === "function";
}

export interface RowSourceOptions {
  /** Where segment objects live. Any `ObjectStoreLike` or `R2BucketLike`. */
  store: R2BucketLike | ObjectStoreLike;
  codec: SegmentCodec;
  /** Current segment list (`l0` plus compacted levels). Read on every lookup. */
  segments: () => readonly SegmentMeta[];
  /** Object key of a segment id. */
  segmentKey: (segmentId: string) => string;
  /** Cache for immutable segment footers and data blocks (memory, or local disk on multi-node). */
  blockCache?: SegmentBlockCache;
  /** Rows kept in the row LRU (default 10 000). */
  maxCachedRows?: number;
  /** About how many bytes of rows the row LRU keeps (default 4 MB). */
  maxCachedBytes?: number;
  /** Schema version segment rows are read at. Rows of older segments are migrated. */
  schemaVersion?: number;
  /** Upgrade the rows of a segment written at `fromVersion` (< `schemaVersion`). */
  migrateRows?: (
    rows: Array<{ key: RowKey; row: RowState }>,
    fromVersion: number,
  ) => Array<{ key: RowKey; row: RowState }>;
  /**
   * The models that the migrations from `fromVersion` rename or drop (`MigrationRegistry.keyChanges`).
   * `null` or left out: they may give rows any key, so older segments are read whole.
   */
  movedModels?: (fromVersion: number) => ReadonlyMap<string, string | null> | null;
  /**
   * Called when a listed segment object is gone (a compaction deleted it).
   * Reload the manifest here; the lookup is then retried once.
   */
  onSegmentMissing?: () => Promise<void> | void;
}

export interface RowSourceStats {
  /** Point lookups answered by the hot overlay. */
  overlayHits: number;
  /** Point lookups answered by the row LRU. */
  rowCacheHits: number;
  /** Keys that had to be looked up in segments. */
  segmentKeyLookups: number;
  /** `(segment, key batch)` range lookups issued. */
  segmentLookups: number;
  /** Segments read whole (no range-readable codec, or older schema version). */
  fullSegmentReads: number;
}

/** One row at a time, so each keeps its document id (also when its key changes). */
function migrateEach(rows: SegmentRow[], from: number, migrate: NonNullable<RowSourceOptions["migrateRows"]>): SegmentRow[] {
  return rows.flatMap((r) => migrate([{ key: r.key, row: r.row }], from).map((m) => ({ ...m, docId: r.docId ?? null })));
}

/**
 * Raw row lookups over hot overlay + row LRU + segments.
 *
 * Rows are RAW: tombstones are returned, since a caller folding WAL events on
 * top needs them (a patch must not revive a deleted row).
 */
export class RowSource {
  readonly stats: RowSourceStats = {
    overlayHits: 0,
    rowCacheHits: 0,
    segmentKeyLookups: 0,
    segmentLookups: 0,
    fullSegmentReads: 0,
  };

  private readonly _store: R2BucketLike;
  private readonly _codec: SegmentCodec;
  private readonly _segments: () => readonly SegmentMeta[];
  private readonly _segmentKey: (segmentId: string) => string;
  private readonly _blockCache?: SegmentBlockCache;
  private readonly _maxCachedRows: number;
  private readonly _maxCachedBytes: number;
  private readonly _schemaVersion?: number;
  private readonly _migrateRows?: RowSourceOptions["migrateRows"];
  private readonly _movedModels?: RowSourceOptions["movedModels"];
  private readonly _onSegmentMissing?: () => Promise<void> | void;

  /** Full state of rows changed by committed batches that are not in a segment yet. */
  private readonly _overlay = new Map<string, RowState>();
  /** Client event ids of committed batches that are not in a segment yet. */
  private readonly _hotDedup = new Map<string, number>();
  /** Merged segment state per key (`null`: in no segment). Insertion order is recency. */
  private readonly _rowCache = new Map<string, { flushed: FlushedRow | null; bytes: number }>();
  private _cachedBytes = 0;
  /**
   * Segment state of rows changed since the last consolidation, captured from
   * the row LRU when a commit first touches them: the flushed version (and
   * document id) consolidation replaces (RFC 0003 section 8.1). `null`: the
   * row is in no segment.
   */
  private readonly _bases = new Map<string, FlushedRow | null>();
  /** Segments that can only be read whole, decoded once. */
  private readonly _fullSegments = new Map<string, Promise<Map<string, FlushedRow> | null>>();

  constructor(options: RowSourceOptions) {
    // An `ObjectStoreLike` only returns "not-modified" for a conditional get,
    // which this class never issues, so it reads like an `R2BucketLike`.
    this._store = options.store as R2BucketLike;
    this._codec = options.codec;
    this._segments = options.segments;
    this._segmentKey = options.segmentKey;
    this._blockCache = options.blockCache;
    this._maxCachedRows = Math.max(0, options.maxCachedRows ?? 10_000);
    this._maxCachedBytes = Math.max(0, options.maxCachedBytes ?? 4 << 20);
    this._schemaVersion = options.schemaVersion;
    this._migrateRows = options.migrateRows;
    this._movedModels = options.movedModels;
    this._onSegmentMissing = options.onSegmentMissing;
  }

  /** Rows in the row LRU. */
  get cachedRowCount(): number {
    return this._rowCache.size;
  }

  /** Rows in the hot overlay. */
  get overlayRowCount(): number {
    return this._overlay.size;
  }

  // ---------------------------------------------------------------------------
  // Lookups
  // ---------------------------------------------------------------------------

  /** Raw state of one row (tombstones included), or null when it never existed. */
  async getRawRow(model: string, id: string): Promise<RowState | null> {
    const k = compound(model, id);
    const hot = this._overlay.get(k);
    if (hot) {
      this.stats.overlayHits++;
      return hot;
    }
    const rows = await this.getSegmentRows([{ model, id }]);
    return rows.get(k) ?? null;
  }

  /** Raw state of many rows, keyed by `model\x1fid`. Keys that never existed are absent. */
  async getRawRows(keys: readonly RowKey[]): Promise<Map<string, RowState>> {
    const out = new Map<string, RowState>();
    const cold: RowKey[] = [];
    for (const key of keys) {
      const hot = this._overlay.get(compound(key.model, key.id));
      if (hot) {
        this.stats.overlayHits++;
        out.set(compound(key.model, key.id), hot);
      } else {
        cold.push(key);
      }
    }
    for (const [k, row] of await this.getSegmentRows(cold)) out.set(k, row);
    return out;
  }

  /** Warm the row LRU for `keys` with one batched lookup per segment, in parallel. */
  async prefetchRows(keys: readonly RowKey[]): Promise<void> {
    const cold = keys.filter((key) => !this._overlay.has(compound(key.model, key.id)));
    if (cold.length > 0) await this.getSegmentRows(cold);
  }

  /**
   * Merged SEGMENT state of `keys` (hot overlay not consulted), keyed by
   * `model\x1fid`. One batched point lookup per overlapping segment, all
   * segments in parallel; states of a key found in several segments are
   * joined with `mergeRowStates`.
   */
  async getSegmentRows(keys: readonly RowKey[]): Promise<Map<string, RowState>> {
    const out = new Map<string, RowState>();
    for (const [k, flushed] of await this.getSegmentRowsWithDocIds(keys)) out.set(k, flushed.row);
    return out;
  }

  /** `getSegmentRows` with the largest document id stored with each row's versions. */
  async getSegmentRowsWithDocIds(keys: readonly RowKey[]): Promise<Map<string, FlushedRow>> {
    const out = new Map<string, FlushedRow>();
    const missing = new Map<string, RowKey>();
    for (const key of keys) {
      const k = compound(key.model, key.id);
      if (this._rowCache.has(k)) {
        this.stats.rowCacheHits++;
        const cached = this._rowCache.get(k)!;
        // Refresh recency.
        this._rowCache.delete(k);
        this._rowCache.set(k, cached);
        if (cached.flushed) out.set(k, cached.flushed);
      } else {
        missing.set(k, key);
      }
    }
    if (missing.size === 0) return out;

    this.stats.segmentKeyLookups += missing.size;
    const wanted = Array.from(missing.values());
    let found: Map<string, FlushedRow>;
    try {
      found = await this.lookupInSegments(wanted, false);
    } catch (err) {
      if (!(err instanceof SegmentObjectMissingError)) throw err;
      // A compaction swapped the segment list under us: reload it and retry once.
      await this._onSegmentMissing?.();
      found = await this.lookupInSegments(wanted, true);
    }
    for (const k of missing.keys()) {
      const row = found.get(k) ?? null;
      this.cacheRow(k, row);
      if (row) out.set(k, row);
    }
    return out;
  }

  private async lookupInSegments(
    keys: RowKey[],
    skipMissingSegments: boolean,
  ): Promise<Map<string, FlushedRow>> {
    const segments = this._segments();
    const perSegment = await Promise.all(
      segments.map(async (seg) => {
        const candidates = keys.filter((key) => this.storedKeys(seg, key)?.some((stored) => segmentCanHoldKey(seg, stored)) ?? true);
        if (candidates.length === 0) return [];
        try {
          return await this.lookupInSegment(seg, candidates);
        } catch (err) {
          if (skipMissingSegments && err instanceof SegmentObjectMissingError) return [];
          throw err;
        }
      }),
    );
    const merged = new Map<string, FlushedRow>();
    for (const rows of perSegment) {
      for (const { key, row, docId } of rows) {
        const k = compound(key.model, key.id);
        const prev = merged.get(k);
        merged.set(
          k,
          prev
            ? { row: mergeRowStates(prev.row, row), docId: maxDocId(prev.docId, docId) }
            : { row, docId: docId ?? null },
        );
      }
    }
    return merged;
  }

  /** The keys a row with this key can have in `seg`, which may be of an older schema. `null`: any. */
  private storedKeys(seg: SegmentMeta, key: RowKey): RowKey[] | null {
    const version = seg.schemaVersion ?? 1;
    if (this._schemaVersion === undefined || !this._migrateRows || version >= this._schemaVersion || isSystemModel(key.model)) return [key];
    const moved = this._movedModels?.(version);
    if (!moved) return null;
    const before = [...moved].flatMap(([model, now]) => (now === key.model ? [{ model, id: key.id }] : []));
    return moved.has(key.model) ? before : [key, ...before];
  }

  private async lookupInSegment(
    seg: SegmentMeta,
    keys: RowKey[],
  ): Promise<SegmentRow[]> {
    const objectKey = this._segmentKey(seg.id);
    const segVersion = seg.schemaVersion ?? 1;
    const outdated =
      this._schemaVersion !== undefined && this._migrateRows !== undefined && segVersion < this._schemaVersion;
    const codec = this._codec;
    if (!outdated && hasPointLookups(codec)) {
      this.stats.segmentLookups++;
      return codec.getRawRowsRange(this._store, objectKey, keys, this._blockCache);
    }

    const stored = keys.map((key) => this.storedKeys(seg, key));
    if (outdated && hasPointLookups(codec) && stored.every((k) => k !== null)) {
      this.stats.segmentLookups++;
      return migrateEach(await codec.getRawRowsRange(this._store, objectKey, stored.flat(), this._blockCache), segVersion, this._migrateRows!);
    }

    // No point lookups for this segment: a migration may give rows other keys,
    // so its keys are only known after reading and upgrading it whole.
    let loading = this._fullSegments.get(seg.id);
    if (!loading) {
      loading = this.readWholeSegment(seg, objectKey, outdated ? segVersion : null);
      this._fullSegments.set(seg.id, loading);
      loading.catch(() => this._fullSegments.delete(seg.id));
    }
    const rows = await loading;
    if (!rows) {
      this._fullSegments.delete(seg.id);
      throw new SegmentObjectMissingError(objectKey);
    }
    const out: SegmentRow[] = [];
    for (const key of keys) {
      const found = rows.get(compound(key.model, key.id));
      if (found) out.push({ key, row: found.row, docId: found.docId });
    }
    return out;
  }

  private async readWholeSegment(
    seg: SegmentMeta,
    objectKey: string,
    migrateFrom: number | null,
  ): Promise<Map<string, FlushedRow> | null> {
    this.stats.fullSegmentReads++;
    const obj = await this._store.get(objectKey);
    if (!obj) return null;
    let rows: SegmentRow[] = this._codec.readRows(new Uint8Array(await obj.arrayBuffer()));
    const migrate = this._migrateRows;
    if (migrateFrom !== null && migrate) {
      rows = migrateEach(rows, migrateFrom, migrate);
    }
    const map = new Map<string, FlushedRow>();
    for (const { key, row, docId } of rows) {
      const k = compound(key.model, key.id);
      const prev = map.get(k);
      map.set(
        k,
        prev ? { row: mergeRowStates(prev.row, row), docId: maxDocId(prev.docId, docId) } : { row, docId: docId ?? null },
      );
    }
    return map;
  }

  private cacheRow(k: string, row: FlushedRow | null): void {
    if (this._maxCachedRows === 0) return;
    // An unseen client event id is the common case and costs no read (Bloom
    // filter), so it is not worth a cache slot.
    if (row === null && k.startsWith(`${DEDUP_MODEL}\x1f`)) return;
    this.uncacheRow(k);
    const bytes = k.length + approxBytes(row);
    this._rowCache.set(k, { flushed: row, bytes });
    this._cachedBytes += bytes;
    while (this._rowCache.size > this._maxCachedRows || this._cachedBytes > this._maxCachedBytes) {
      const oldest = this._rowCache.keys().next();
      if (oldest.done) break;
      this.uncacheRow(oldest.value);
    }
  }

  private uncacheRow(k: string): void {
    this._cachedBytes -= this._rowCache.get(k)?.bytes ?? 0;
    this._rowCache.delete(k);
  }

  // ---------------------------------------------------------------------------
  // Hot overlay
  // ---------------------------------------------------------------------------

  /**
   * Record a committed batch that is durable in the WAL but in no segment yet:
   * its client event ids go into the hot dedup map and every row it touched
   * leaves the row LRU (the cached segment state is no longer the row's
   * state). Pass `rows`, the full post-commit raw state of the touched rows,
   * to serve them from the hot overlay; a caller with its own overlay (the
   * sequencer's engine) omits it.
   */
  recordCommittedBatch(
    events: readonly CommittedEvent[],
    rows?: ReadonlyArray<{ key: RowKey; row: RowState }>,
  ): void {
    for (const ev of events) {
      if (ev.clientEventId) this.recordDedup(ev.clientEventId, ev.seq);
      this.takeCachedAsBase(compound(ev.op.model, ev.op.id));
      if (ev.op.op === "batch") {
        for (const inner of ev.op.ops) this.takeCachedAsBase(compound(inner.model, inner.id));
      }
    }
    for (const { key, row } of rows ?? []) {
      const k = compound(key.model, key.id);
      this.uncacheRow(k);
      this._overlay.set(k, row);
    }
  }

  /** Move a row's cached segment state to `_bases` (first change since its last consolidation). */
  private takeCachedAsBase(k: string): void {
    if (this._rowCache.has(k)) {
      if (!this._bases.has(k)) this._bases.set(k, this._rowCache.get(k)!.flushed);
      this.uncacheRow(k);
    }
  }

  /**
   * The flushed version (merged segment state and largest stored document
   * id) of each of `keys`, `null` for a row in no segment: what a
   * consolidation replaces. Captured at the first commit since the row's
   * last consolidation when its segment state was cached, else looked up
   * with range reads.
   */
  async flushedBases(keys: readonly RowKey[]): Promise<Map<string, FlushedRow | null>> {
    const out = new Map<string, FlushedRow | null>();
    const missing: RowKey[] = [];
    for (const key of keys) {
      const k = compound(key.model, key.id);
      if (this._bases.has(k)) out.set(k, this._bases.get(k)!);
      else missing.push(key);
    }
    if (missing.length > 0) {
      const found = await this.getSegmentRowsWithDocIds(missing);
      for (const key of missing) {
        const k = compound(key.model, key.id);
        out.set(k, found.get(k) ?? null);
      }
    }
    return out;
  }

  /**
   * After a consolidation swapped: the written rows' segment state is their
   * full state with the document id the write gave them. Rows changed again
   * since the snapshot (`stillDirty`) keep it as their base, the others go to
   * the row LRU.
   */
  recordFlushed(
    rows: ReadonlyArray<{ key: RowKey; row: RowState; docId: number | null }>,
    stillDirty: (k: string) => boolean,
  ): void {
    for (const { key, row, docId } of rows) {
      const k = compound(key.model, key.id);
      this._bases.delete(k);
      if (stillDirty(k)) {
        this._bases.set(k, { row, docId });
        this.uncacheRow(k);
      }
      else this.cacheRow(k, { row, docId });
    }
  }

  /** Bases held for rows changed since their last consolidation. */
  get baseCount(): number {
    return this._bases.size;
  }

  /** Record client event ids restored from a durable dedup table. */
  recordDedup(clientEventId: string, seq: number): void {
    this.uncacheRow(compound(DEDUP_MODEL, clientEventId));
    this._hotDedup.set(clientEventId, seq);
  }

  /**
   * Call once a consolidation covering everything `<= upToSeq` has committed
   * to the manifest (with `__sb_dedup` rows for the covered events): hot dedup
   * ids and overlay rows it covers are dropped, since segments answer for them
   * now.
   */
  markFlushed(upToSeq: number): void {
    for (const [cid, seq] of this._hotDedup) {
      if (seq <= upToSeq) this._hotDedup.delete(cid);
    }
    for (const [k, row] of this._overlay) {
      if (row.updatedSeq <= upToSeq) {
        this._overlay.delete(k);
        // The overlay row is the row's full state, so it stays valid as cache
        // (without a document id: a host with this overlay keeps no index).
        this.cacheRow(k, { row, docId: null });
      }
    }
  }

  /** Forget cached segment state, e.g. after another process rewrote the segment list. */
  invalidate(keys?: readonly RowKey[]): void {
    if (keys) {
      for (const key of keys) this.uncacheRow(compound(key.model, key.id));
      return;
    }
    this._rowCache.clear();
    this._cachedBytes = 0;
    this._fullSegments.clear();
  }

  /** Drop whole-segment caches of segments that left the segment list. */
  pruneSegments(): void {
    if (this._fullSegments.size === 0) return;
    const live = new Set(this._segments().map((s) => s.id));
    for (const id of this._fullSegments.keys()) {
      if (!live.has(id)) this._fullSegments.delete(id);
    }
  }

  // ---------------------------------------------------------------------------
  // Dedup
  // ---------------------------------------------------------------------------

  /** Client event ids committed but not yet in a segment. */
  get hotDedupSize(): number {
    return this._hotDedup.size;
  }

  hasHotClientEventId(clientEventId: string): boolean {
    return this._hotDedup.has(clientEventId);
  }

  /** Seq a client event id was committed at, or null when it was never committed. */
  async lookupClientEventSeq(clientEventId: string): Promise<number | null> {
    const hot = this._hotDedup.get(clientEventId);
    if (hot !== undefined) return hot;
    const row = await this.getRawRow(DEDUP_MODEL, clientEventId);
    if (!row) return null;
    return decodeDedupRow({ key: { model: DEDUP_MODEL, id: clientEventId }, row })?.seq ?? null;
  }

  /** Hot dedup map first, then the `__sb_dedup` row in segments. */
  async hasClientEventId(clientEventId: string): Promise<boolean> {
    return (await this.lookupClientEventSeq(clientEventId)) !== null;
  }
}
