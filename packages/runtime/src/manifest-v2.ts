/**
 * `manifest.json`: a tiny mutable root, swapped with `If-Match`, that lists
 * only the recent `l0` segments inline and points at immutable
 * `manifests/<id>.json` objects for the compacted levels (RFC 0002 Phase 3).
 *
 * Format version 3 (RFC 0003 section 7) adds the `index` part: the search
 * index over the same flushed rows, published in the same swap. Version 2
 * roots are not readable (nothing was released). The identifiers keep their
 * RFC 0002 names (`ManifestV2`, `parseManifestV2`, ...).
 */

import type { RowKey } from "@syncbase/client";
import type { SegmentMeta, WorkspaceManifest } from "./bindings.ts";
import type { ManifestStore } from "./host-adapters.ts";
import type { ObjectStoreLike } from "./object-store.ts";
import { isDedupOnlySegment, segmentCanHoldKey } from "./row-source.ts";
import {
  type IndexLevelsCache,
  type ManifestIndex,
  emptyManifestIndex,
  indexFilesOf,
  indexObjectKey,
  parseManifestIndex,
  resolveIndexLevels,
} from "./search-index.ts";

/** `manifest.json` format version this build reads and writes. */
export const MANIFEST_FORMAT_VERSION = 3;

export interface ManifestV2 {
  formatVersion: 3 | 4;
  flushedCommitPosition?: number;
  txStateSnapshotKey?: string;
  /** `flushedSeq` when the source moved to v4: commands up to it are known by `__sb_dedup`, not by receipts. */
  receiptsFrom?: number;
  /** Of the data itself (`SyncHead.dataIds`), from the first owner's takeover on. Unset where SQLite keeps it. */
  dataId?: string;
  /** Monotonic owner epoch (0 on Durable Objects unless migrating between hosts). */
  epoch: number;
  /**
   * Monotonic compactor epoch, independent of `epoch`: a compactor claims the
   * workspace by raising it (`WorkspaceCompactor.claim`), and a compaction
   * swap only lands while the manifest still names the epoch the step ran
   * under. Consolidation and takeover swaps carry it over unchanged. 0 until
   * a compactor claimed.
   */
  compactorEpoch: number;
  /** Segments and packs cover everything `<=` this. */
  flushedSeq: number;
  /** Segments written by consolidation since `levels` was last rewritten. May overlap in key range. */
  l0: SegmentMeta[];
  /**
   * Key of the immutable `manifests/<id>.json` listing every L1+ segment, or
   * (large workspaces) one such key per level, or `null` when nothing is compacted yet.
   */
  levels: string | Record<number, string> | null;
  /** Delete markers `<=` this may be dropped at the bottom level. */
  tombstoneWatermark: number;
  schemaVersion: number;
  partitionId?: string;
  /**
   * `flushedSeq` at a few past consolidations (oldest first, at most
   * `MAX_SEQ_CHECKPOINTS`), from which `tombstoneWatermark` advances once a
   * checkpoint is older than the tombstone retention. See `recordSeqCheckpoint`.
   */
  seqCheckpoints?: SeqCheckpoint[];
  /**
   * The search index over the rows `l0` and `levels` hold (RFC 0003): every
   * swap that changes rows carries it, and consolidation and index
   * compaction change it in the same swap as the rows they write.
   */
  index: ManifestIndex;
  /**
   * Objects this manifest no longer names (or, for a snapshot, the ones it
   * named when the snapshot was taken) that must stay in the store while the
   * checkpoint is listed here. A compaction adds one in the swap that drops
   * its inputs; the garbage collector removes it once expired and only then
   * deletes what it pinned. See `checkpoints.ts`.
   */
  checkpoints?: ManifestCheckpoint[];
}

/**
 * One entry of `ManifestV2.checkpoints`. The pinned object keys are not in
 * `manifest.json`: the immutable `manifests/ckpt-<id>.json` lists them.
 */
export interface ManifestCheckpoint {
  id: string;
  /** Wall clock of the writer that created it. */
  createdAtMs: number;
  /** Wall clock from which the checkpoint may be removed. Absent: it stays until released. */
  expiresAtMs?: number;
  /**
   * `"snapshot"`: every object a manifest named, pinned by `createCheckpoint`.
   * Absent: the objects compactions replaced.
   */
  kind?: "snapshot";
  /** Snapshots only: a caller's name for it (not necessarily unique). */
  name?: string;
}

/** How long a compaction keeps the objects it replaced readable (15 minutes). */
export const DEFAULT_CHECKPOINT_LIFETIME_MS = 15 * 60 * 1000;

function normalizeCheckpoints(raw: unknown): ManifestCheckpoint[] | undefined {
  if (!Array.isArray(raw)) return undefined;
  const out: ManifestCheckpoint[] = [];
  for (const cp of raw as Array<Partial<ManifestCheckpoint> | null>) {
    if (!cp || typeof cp.id !== "string" || typeof cp.createdAtMs !== "number") continue;
    out.push({
      id: cp.id,
      createdAtMs: cp.createdAtMs,
      ...(typeof cp.expiresAtMs === "number" ? { expiresAtMs: cp.expiresAtMs } : {}),
      ...(cp.kind === "snapshot" ? { kind: "snapshot" as const } : {}),
      ...(typeof cp.name === "string" ? { name: cp.name } : {}),
    });
  }
  return out.length > 0 ? out : undefined;
}

/** "Everything `<= seq` was consolidated by `atMs`" (wall clock of the consolidating owner). */
export interface SeqCheckpoint {
  seq: number;
  atMs: number;
}

/**
 * Thrown by a compaction step, and by `WorkspaceCompactor`, when
 * `manifest.compactorEpoch` is not the epoch the compactor runs under:
 * another compactor claimed the workspace (or the manifest was replaced).
 * Whatever the step uploaded is deleted first. The compactor must stop; a
 * new one claims a new epoch.
 */
export class CompactorFencedError extends Error {
  /** The epoch the fenced compactor ran under. */
  readonly compactorEpoch: number;
  /** The epoch `manifest.json` names now. */
  readonly manifestCompactorEpoch: number;
  constructor(compactorEpoch: number, manifestCompactorEpoch: number) {
    super(`Compactor fenced: manifest compactorEpoch is ${manifestCompactorEpoch}, this compactor runs under ${compactorEpoch}`);
    this.name = "CompactorFencedError";
    this.compactorEpoch = compactorEpoch;
    this.manifestCompactorEpoch = manifestCompactorEpoch;
  }
}

export const MAX_SEQ_CHECKPOINTS = 32;
/** Delete markers are kept in segments for 30 days by default. */
export const DEFAULT_TOMBSTONE_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;

/** `null`, `Infinity` or a negative/NaN value: the watermark never advances on its own. */
function retentionEnabled(retentionMs: number | null | undefined): retentionMs is number {
  return typeof retentionMs === "number" && Number.isFinite(retentionMs) && retentionMs >= 0;
}

/**
 * The tombstone watermark a manifest is entitled to at `nowMs`: the highest
 * checkpoint recorded at least `retentionMs` ago, never below the manifest's
 * own `tombstoneWatermark`.
 */
export function retainedTombstoneWatermark(
  manifest: Pick<ManifestV2, "tombstoneWatermark" | "seqCheckpoints">,
  retentionMs: number | null | undefined,
  nowMs: number,
): number {
  let watermark = manifest.tombstoneWatermark;
  if (!retentionEnabled(retentionMs)) return watermark;
  for (const cp of manifest.seqCheckpoints ?? []) {
    if (nowMs - cp.atMs >= retentionMs && cp.seq > watermark) watermark = cp.seq;
  }
  return watermark;
}

/** Drop the checkpoints `watermark` already covers; `undefined` when none is left. */
export function pruneSeqCheckpoints(
  checkpoints: readonly SeqCheckpoint[] | undefined,
  watermark: number,
): SeqCheckpoint[] | undefined {
  const kept = (checkpoints ?? []).filter((cp) => cp.seq > watermark);
  return kept.length > 0 ? kept : undefined;
}

/**
 * Called by a consolidation that raised `flushedSeq` to `seq` at `nowMs`:
 * records a checkpoint (at most one per `retentionMs / 24`, so the list stays
 * well under `MAX_SEQ_CHECKPOINTS`), advances `tombstoneWatermark` to the
 * newest checkpoint older than `retentionMs`, and drops the checkpoints the
 * watermark now covers. With retention `0` the watermark follows `flushedSeq`.
 * Returns both fields to write (an empty list is not serialized); never lowers the watermark.
 */
export function recordSeqCheckpoint(
  manifest: Pick<ManifestV2, "tombstoneWatermark" | "seqCheckpoints">,
  seq: number,
  nowMs: number,
  retentionMs: number | null | undefined,
): { tombstoneWatermark: number; seqCheckpoints: SeqCheckpoint[] } {
  if (!retentionEnabled(retentionMs)) {
    return { tombstoneWatermark: manifest.tombstoneWatermark, seqCheckpoints: manifest.seqCheckpoints ?? [] };
  }
  let checkpoints = [...(manifest.seqCheckpoints ?? [])];
  const last = checkpoints[checkpoints.length - 1];
  const bucketMs = Math.max(1, Math.floor(retentionMs / 24));
  if (seq > Math.max(manifest.tombstoneWatermark, last?.seq ?? 0) && (!last || nowMs - last.atMs >= bucketMs)) {
    checkpoints.push({ seq, atMs: nowMs });
  }
  const tombstoneWatermark = retainedTombstoneWatermark(
    { tombstoneWatermark: manifest.tombstoneWatermark, seqCheckpoints: checkpoints },
    retentionMs,
    nowMs,
  );
  checkpoints = pruneSeqCheckpoints(checkpoints, tombstoneWatermark) ?? [];
  // Dropping the oldest checkpoint only delays the watermark: the next one covers its seq later.
  if (checkpoints.length > MAX_SEQ_CHECKPOINTS) checkpoints = checkpoints.slice(-MAX_SEQ_CHECKPOINTS);
  return { tombstoneWatermark, seqCheckpoints: checkpoints };
}

function normalizeSeqCheckpoints(raw: unknown): SeqCheckpoint[] | undefined {
  if (!Array.isArray(raw)) return undefined;
  const out: SeqCheckpoint[] = [];
  for (const cp of raw as Array<Partial<SeqCheckpoint> | null>) {
    if (cp && typeof cp.seq === "number" && typeof cp.atMs === "number") out.push({ seq: cp.seq, atMs: cp.atMs });
  }
  return out.length > 0 ? out.slice(-MAX_SEQ_CHECKPOINTS) : undefined;
}

/** Contents of an immutable `manifests/<id>.json` object. */
export interface LevelsManifest {
  formatVersion: 1;
  /** Set when the object lists one level only (per-level `levels` map). */
  level?: number;
  segments: SegmentMeta[];
}

/** Thrown when a `manifests/<id>.json` object named by a manifest is gone (a compaction replaced it). */
export class LevelsManifestMissingError extends Error {
  readonly objectKey: string;
  constructor(objectKey: string) {
    super(`levels manifest object not found: ${objectKey}`);
    this.name = "LevelsManifestMissingError";
    this.objectKey = objectKey;
  }
}

export const DEFAULT_MAX_SYNC_GROUPS_PER_SEGMENT = 64;

/**
 * Cap a segment's `syncGroups` list so a workspace with thousands of groups
 * never bloats manifests. `[]` means "never skip this segment by sync group":
 * returned when there are more than `maxGroups` groups, or when the segment
 * holds a public row (`hasPublicRow`).
 */
export function capSyncGroups(
  groups: Iterable<string>,
  maxGroups = DEFAULT_MAX_SYNC_GROUPS_PER_SEGMENT,
  hasPublicRow = false,
): string[] {
  if (hasPublicRow) return [];
  const unique = Array.from(new Set(groups));
  return unique.length > maxGroups ? [] : unique;
}

export function cmpRowKeys(a: RowKey, b: RowKey): number {
  return a.model < b.model ? -1 : a.model > b.model ? 1 : a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

function dedupRange(seg: SegmentMeta): { min: RowKey; max: RowKey } | null {
  if (seg.dedupMinKey && seg.dedupMaxKey) return { min: seg.dedupMinKey, max: seg.dedupMaxKey };
  if (isDedupOnlySegment(seg)) return { min: seg.minKey!, max: seg.maxKey! };
  return null;
}

function userRange(seg: SegmentMeta): { min: RowKey; max: RowKey } | null {
  if (isDedupOnlySegment(seg)) return null;
  if (!seg.minKey || !seg.maxKey) return null;
  return { min: seg.minKey, max: seg.maxKey };
}

/** True when the key ranges of two segments can share a key. A segment without bounds overlaps everything. */
export function segmentsOverlap(a: SegmentMeta, b: SegmentMeta): boolean {
  if (!a.minKey || !a.maxKey || !b.minKey || !b.maxKey) return true;
  const ua = userRange(a);
  const ub = userRange(b);
  if (ua && ub && cmpRowKeys(ua.min, ub.max) <= 0 && cmpRowKeys(ub.min, ua.max) <= 0) {
    return true;
  }
  const da = dedupRange(a);
  const db = dedupRange(b);
  if (da && db && cmpRowKeys(da.min, db.max) <= 0 && cmpRowKeys(db.min, da.max) <= 0) {
    return true;
  }
  return false;
}

/** True when `key` can be in `seg` going by its key bounds. */
export function segmentMayContainKey(seg: SegmentMeta, key: RowKey): boolean {
  return segmentCanHoldKey(seg, key);
}

/** Sort a level's segments by key range. */
export function sortLevelSegments(segments: SegmentMeta[]): SegmentMeta[] {
  return [...segments].sort((a, b) =>
    a.minKey && b.minKey ? cmpRowKeys(a.minKey, b.minKey) : a.minKey ? 1 : b.minKey ? -1 : 0,
  );
}

/** Empty v2 root manifest for a brand-new workspace before its first swap. */
export function emptyManifestV2(options: { schemaVersion?: number; partitionId?: string } = {}): ManifestV2 {
  return {
    formatVersion: 3,
    epoch: 0,
    compactorEpoch: 0,
    flushedSeq: 0,
    l0: [],
    levels: null,
    tombstoneWatermark: 0,
    schemaVersion: options.schemaVersion ?? 1,
    ...(options.partitionId ? { partitionId: options.partitionId } : {}),
    index: emptyManifestIndex(),
  };
}

/** Parse a `manifest.json` v3 root (JSON text or an already parsed object). */
export function parseManifestV2(json: string | unknown): ManifestV2 {
  const raw = (typeof json === "string" ? JSON.parse(json) : json) as Partial<ManifestV2> | null;
  if (!raw || typeof raw !== "object") throw new Error("manifest.json is not an object");
  if (raw.formatVersion !== MANIFEST_FORMAT_VERSION && raw.formatVersion !== 4) {
    throw new Error(`unsupported manifest formatVersion ${String(raw.formatVersion)}`);
  }
  if (raw.formatVersion === 4 && (!Number.isSafeInteger(raw.flushedCommitPosition) || raw.flushedCommitPosition! < 0 || !Number.isSafeInteger(raw.receiptsFrom) ||
    (raw.txStateSnapshotKey !== undefined && typeof raw.txStateSnapshotKey !== "string"))) {
    throw new Error("invalid v4 transaction cut");
  }
  return {
    formatVersion: raw.formatVersion,
    ...(raw.formatVersion === 4 && { flushedCommitPosition: raw.flushedCommitPosition, txStateSnapshotKey: raw.txStateSnapshotKey, receiptsFrom: raw.receiptsFrom }),
    ...(raw.dataId ? { dataId: raw.dataId } : {}),
    epoch: raw.epoch ?? 0,
    compactorEpoch: raw.compactorEpoch ?? 0,
    flushedSeq: raw.flushedSeq ?? 0,
    l0: Array.isArray(raw.l0) ? raw.l0 : [],
    levels: raw.levels ?? null,
    tombstoneWatermark: raw.tombstoneWatermark ?? 0,
    schemaVersion: raw.schemaVersion ?? 1,
    ...(raw.partitionId ? { partitionId: raw.partitionId } : {}),
    ...(normalizeSeqCheckpoints(raw.seqCheckpoints) ? { seqCheckpoints: normalizeSeqCheckpoints(raw.seqCheckpoints) } : {}),
    index: parseManifestIndex(raw.index),
    ...(normalizeCheckpoints(raw.checkpoints) ? { checkpoints: normalizeCheckpoints(raw.checkpoints) } : {}),
  };
}

/** Normalize the fields written to `manifest.json`. */
export function toManifestV2(manifest: ManifestV2): ManifestV2 {
  return {
    formatVersion: manifest.formatVersion,
    ...(manifest.formatVersion === 4 && { flushedCommitPosition: manifest.flushedCommitPosition, txStateSnapshotKey: manifest.txStateSnapshotKey, receiptsFrom: manifest.receiptsFrom }),
    ...(manifest.dataId ? { dataId: manifest.dataId } : {}),
    epoch: manifest.epoch,
    compactorEpoch: manifest.compactorEpoch,
    flushedSeq: manifest.flushedSeq,
    l0: manifest.l0,
    levels: manifest.levels,
    tombstoneWatermark: manifest.tombstoneWatermark,
    schemaVersion: manifest.schemaVersion,
    ...(manifest.partitionId ? { partitionId: manifest.partitionId } : {}),
    ...(manifest.seqCheckpoints?.length ? { seqCheckpoints: manifest.seqCheckpoints } : {}),
    index: manifest.index,
    ...(manifest.checkpoints?.length ? { checkpoints: manifest.checkpoints } : {}),
  };
}

export function serializeManifestV2(manifest: ManifestV2): string {
  return JSON.stringify(toManifestV2(manifest));
}

// -----------------------------------------------------------------------------
// Keys
// -----------------------------------------------------------------------------

export function manifestObjectKey(prefix: string): string {
  return `${prefix}/manifest.json`;
}

export function levelsManifestObjectKey(prefix: string, id: string): string {
  return `${prefix}/manifests/${id}.json`;
}

export function segmentObjectKey(prefix: string, segmentId: string): string {
  return `${prefix}/segments/${segmentId}.sbseg`;
}

/** The immutable object listing what checkpoint `id` pins. */
export function checkpointObjectKey(prefix: string, id: string): string {
  return `${prefix}/manifests/ckpt-${id}.json`;
}

let uniqueCounter = 0;

/** Sortable unique id for immutable objects: `<ms, base36>-<random>`. */
export function uniqueObjectId(nowMs: number = Date.now()): string {
  const c = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  const random = c?.randomUUID
    ? c.randomUUID().replace(/-/g, "").slice(0, 12)
    : `${Math.random().toString(36).slice(2, 10)}${(uniqueCounter++).toString(36)}`;
  return `${nowMs.toString(36).padStart(9, "0")}-${random}`;
}

/**
 * `uniqueObjectId()` for the objects of one step of a compactor that claimed
 * `compactorEpoch`: the epoch is part of the id (`<id>_c<epoch>`), so
 * `sweepOrphans` can tell the outputs of a step that may still be in flight
 * (the manifest's epoch) from those of a fenced compactor. Without an epoch
 * the id is a plain `uniqueObjectId()`.
 */
export function compactorObjectId(compactorEpoch?: number): string {
  const id = uniqueObjectId();
  return compactorEpoch !== undefined && compactorEpoch > 0 ? `${id}_c${compactorEpoch}` : id;
}

/** The compactor epoch in an object key written with a `compactorObjectId`, or `null`. */
export function compactorEpochOfKey(key: string): number | null {
  const match = /_c(\d+)(?=[-.])/.exec(key.slice(key.lastIndexOf("/") + 1));
  return match ? Number(match[1]) : null;
}

/** Every `manifests/` object key a manifest points at. */
export function levelsManifestKeys(levels: ManifestV2["levels"]): string[] {
  if (!levels) return [];
  if (typeof levels === "string") return [levels];
  return Object.values(levels);
}

// -----------------------------------------------------------------------------
// Resolving levels
// -----------------------------------------------------------------------------

/** What `resolveAllSegments` reads from: any `ObjectStoreLike` or `R2BucketLike`. */
export interface ManifestReadStore {
  get(key: string): Promise<{ text(): Promise<string> } | "not-modified" | null>;
}

/** Cache of parsed immutable `manifests/<id>.json` objects, by object key. */
export interface LevelsManifestCache {
  get(key: string): LevelsManifest | undefined;
  set(key: string, value: LevelsManifest): void;
}

/** Small LRU `LevelsManifestCache`. Objects under `manifests/` never change, so entries never go stale. */
export class MemoryLevelsManifestCache implements LevelsManifestCache {
  private readonly _entries = new Map<string, LevelsManifest>();
  public hits = 0;
  public misses = 0;
  constructor(readonly maxEntries = 64) {}

  get(key: string): LevelsManifest | undefined {
    const hit = this._entries.get(key);
    if (!hit) {
      this.misses++;
      return undefined;
    }
    this.hits++;
    this._entries.delete(key);
    this._entries.set(key, hit);
    return hit;
  }

  set(key: string, value: LevelsManifest): void {
    this._entries.delete(key);
    this._entries.set(key, value);
    while (this._entries.size > this.maxEntries) {
      const oldest = this._entries.keys().next();
      if (oldest.done) break;
      this._entries.delete(oldest.value);
    }
  }
}

/** Default cache per store instance, so callers that pass none still read each object once. */
const defaultLevelsCaches = new WeakMap<object, MemoryLevelsManifestCache>();

function defaultLevelsCache(store: object): MemoryLevelsManifestCache {
  let cache = defaultLevelsCaches.get(store);
  if (!cache) {
    cache = new MemoryLevelsManifestCache();
    defaultLevelsCaches.set(store, cache);
  }
  return cache;
}

export interface ResolvedSegments {
  l0: SegmentMeta[];
  /** Segments per compacted level (1, 2, ...), each sorted by key range. */
  byLevel: Map<number, SegmentMeta[]>;
  /** Every L1+ segment, shallowest level first. */
  levels: SegmentMeta[];
  /** `l0` followed by `levels`. */
  all: SegmentMeta[];
}

async function loadLevelsManifest(
  store: ManifestReadStore,
  key: string,
  cache: LevelsManifestCache,
): Promise<LevelsManifest> {
  const hit = cache.get(key);
  if (hit) return hit;
  const obj = await store.get(key);
  if (!obj || obj === "not-modified") throw new LevelsManifestMissingError(key);
  const parsed = JSON.parse(await obj.text()) as Partial<LevelsManifest>;
  const value: LevelsManifest = {
    formatVersion: 1,
    ...(typeof parsed.level === "number" ? { level: parsed.level } : {}),
    segments: Array.isArray(parsed.segments) ? parsed.segments : [],
  };
  cache.set(key, value);
  return value;
}

/**
 * Every segment of a manifest: `l0` plus the segments listed by its `levels`
 * (`null`, one `manifests/<id>.json` key, or a per-level map of keys). Levels
 * manifest objects are immutable and cached by key. `_prefix` is unused for v2
 * roots (they hold full object keys) and kept for symmetry with the writers.
 * Throws `LevelsManifestMissingError` when a levels object is gone: reload
 * `manifest.json` and resolve again.
 */
export async function resolveAllSegments(
  store: ManifestReadStore,
  _prefix: string,
  manifest: ManifestV2,
  options: { cache?: LevelsManifestCache } = {},
): Promise<ResolvedSegments> {
  const cache = options.cache ?? defaultLevelsCache(store);
  const byLevel = new Map<number, SegmentMeta[]>();
  const add = (seg: SegmentMeta, level = seg.level) => {
    const lvl = Math.max(1, level);
    const list = byLevel.get(lvl);
    if (list) list.push(seg);
    else byLevel.set(lvl, [seg]);
  };

  const levels = manifest.levels;
  if (typeof levels === "string") {
    for (const seg of (await loadLevelsManifest(store, levels, cache)).segments) add(seg);
  } else if (levels) {
    const entries = Object.entries(levels);
    const loaded = await Promise.all(entries.map(([, key]) => loadLevelsManifest(store, key, cache)));
    entries.forEach(([level], i) => {
      for (const seg of loaded[i]!.segments) add(seg, Number(level));
    });
  }

  const sortedLevels = Array.from(byLevel.keys()).sort((a, b) => a - b);
  const flat: SegmentMeta[] = [];
  for (const level of sortedLevels) {
    const sorted = sortLevelSegments(byLevel.get(level)!);
    byLevel.set(level, sorted);
    flat.push(...sorted);
  }
  return { l0: [...manifest.l0], byLevel, levels: flat, all: [...manifest.l0, ...flat] };
}

export interface ResolvedManifest {
  manifest: ManifestV2;
  segments: ResolvedSegments;
  view: WorkspaceManifest;
}

/**
 * What the last `manifest.json` read under each prefix resolved to. A reader that passes one to
 * `readResolvedManifest` gets the same (shared, read-only) object back for as long as the
 * manifest's text is unchanged, which is every read between two flushes: the text is still read
 * every time, but not parsed and resolved again. Least recently used prefixes go first.
 */
export class ResolvedManifestMemo {
  private readonly _entries = new Map<string, { text: string; resolved: ResolvedManifest }>();

  constructor(public readonly maxEntries = 256) {}

  get(prefix: string, text: string): ResolvedManifest | undefined {
    const hit = this._entries.get(prefix);
    if (!hit || hit.text !== text) return undefined;
    this._entries.delete(prefix);
    this._entries.set(prefix, hit);
    return hit.resolved;
  }

  set(prefix: string, text: string, resolved: ResolvedManifest): void {
    this._entries.delete(prefix);
    this._entries.set(prefix, { text, resolved });
    while (this._entries.size > this.maxEntries) {
      const oldest = this._entries.keys().next();
      if (oldest.done) break;
      this._entries.delete(oldest.value);
    }
  }
}

/**
 * Every `segments/`, `index/` and `manifests/` object key `manifest` names
 * itself (not what its checkpoints keep, see `checkpoints.ts`). Throws
 * `LevelsManifestMissingError` or `IndexLevelsMissingError` when a levels
 * object is gone: the manifest is stale.
 */
export async function manifestObjectKeys(
  store: ManifestReadStore,
  prefix: string,
  manifest: ManifestV2,
  options: { cache?: LevelsManifestCache; indexLevelsCache?: IndexLevelsCache } = {},
): Promise<Set<string>> {
  const segments = await resolveAllSegments(store, prefix, manifest, options.cache ? { cache: options.cache } : {});
  const indexLevels = await resolveIndexLevels(store, manifest.index, options.indexLevelsCache);
  return new Set([
    ...(manifest.txStateSnapshotKey ? [manifest.txStateSnapshotKey] : []),
    ...segments.all.map((s) => segmentObjectKey(prefix, s.id)),
    ...levelsManifestKeys(manifest.levels),
    ...indexFilesOf(manifest.index, indexLevels).map((f) => indexObjectKey(prefix, f.id)),
    ...(manifest.index.levels ? [manifest.index.levels] : []),
  ]);
}

/**
 * Flat view of a `ManifestV2` and its resolved segments, for callers that read
 * `segments` and `headSeq`.
 */
export function manifestFlatView(
  manifest: ManifestV2,
  segments: readonly SegmentMeta[],
): WorkspaceManifest {
  return {
    generation: 0,
    headSeq: manifest.flushedSeq,
    flushedSeq: manifest.flushedSeq,
    tombstoneWatermark: manifest.tombstoneWatermark,
    schemaVersion: manifest.schemaVersion,
    segments: [...segments],
    ...(manifest.partitionId ? { partitionId: manifest.partitionId } : {}),
  };
}

/**
 * Read `<prefix>/manifest.json` and resolve its segments.
 * Returns `null` when there is no manifest. Retries once when a levels object
 * was replaced between the two reads.
 */
export async function readResolvedManifest(
  store: ManifestReadStore,
  prefix: string,
  options: { cache?: LevelsManifestCache; memo?: ResolvedManifestMemo } = {},
): Promise<ResolvedManifest | null> {
  for (let attempt = 0; ; attempt++) {
    const obj = await store.get(manifestObjectKey(prefix));
    if (!obj || obj === "not-modified") return null;
    const text = await obj.text();
    const kept = options.memo?.get(prefix, text);
    if (kept) return kept;
    const manifest = parseManifestV2(text);
    try {
      const segments = await resolveAllSegments(store, prefix, manifest, options);
      const resolved = { manifest, segments, view: manifestFlatView(manifest, segments.all) };
      options.memo?.set(prefix, text, resolved);
      return resolved;
    } catch (err) {
      if (!(err instanceof LevelsManifestMissingError) || attempt >= 1) throw err;
    }
  }
}

// -----------------------------------------------------------------------------
// Writing levels
// -----------------------------------------------------------------------------

const LEVELS_HTTP_METADATA = {
  contentType: "application/json",
  cacheControl: "public, max-age=31536000, immutable",
};

/**
 * Upload one immutable `manifests/<id>.json` object and return its key.
 * `compactorEpoch`: the epoch of the compactor writing it (`compactorObjectId`).
 */
export async function writeLevelsManifest(
  store: ObjectStoreLike,
  prefix: string,
  segments: SegmentMeta[],
  level?: number,
  compactorEpoch?: number,
): Promise<string> {
  const unique = compactorObjectId(compactorEpoch);
  const id = level === undefined ? unique : `${unique}-l${level}`;
  const key = levelsManifestObjectKey(prefix, id);
  const body: LevelsManifest = {
    formatVersion: 1,
    ...(level !== undefined ? { level } : {}),
    segments,
  };
  const res = await store.put(key, JSON.stringify(body), {
    httpMetadata: LEVELS_HTTP_METADATA,
    onlyIf: { absent: true },
  });
  if (res === "conflict") throw new Error(`levels manifest id collision: ${key}`);
  return key;
}

// -----------------------------------------------------------------------------
// Manifest store
// -----------------------------------------------------------------------------

/**
 * `ManifestStore` over an `ObjectStoreLike`: `<prefix>/manifest.json`, created
 * with `If-None-Match: *` and replaced with `If-Match`.
 */
export class ObjectManifestStore implements ManifestStore<ManifestV2> {
  readonly store: ObjectStoreLike;
  readonly prefix: string;

  constructor(store: ObjectStoreLike, prefix: string) {
    this.store = store;
    this.prefix = prefix;
  }

  get key(): string {
    return manifestObjectKey(this.prefix);
  }

  async load(): Promise<{ manifest: ManifestV2; etag: string } | null> {
    const obj = await this.store.get(this.key);
    if (!obj || obj === "not-modified") return null;
    return { manifest: parseManifestV2(await obj.text()), etag: obj.etag };
  }

  /** Conditional GET: `"not-modified"` when the stored etag still equals `etag`. */
  async loadIfChanged(
    etag: string,
  ): Promise<{ manifest: ManifestV2; etag: string } | "not-modified" | null> {
    const obj = await this.store.get(this.key, { ifNoneMatch: etag });
    if (obj === "not-modified") return "not-modified";
    if (!obj) return null;
    return { manifest: parseManifestV2(await obj.text()), etag: obj.etag };
  }

  /** `expectedEtag: null` creates the manifest (`If-None-Match: *`). */
  async swap(expectedEtag: string | null, next: ManifestV2): Promise<{ etag: string } | "conflict"> {
    return this.store.put(this.key, serializeManifestV2(next), {
      httpMetadata: { contentType: "application/json", cacheControl: "no-cache" },
      onlyIf: expectedEtag === null ? { absent: true } : { etag: expectedEtag },
    });
  }

  /** Resolve the segments of a manifest loaded from this store. */
  resolve(manifest: ManifestV2, cache?: LevelsManifestCache): Promise<ResolvedSegments> {
    return resolveAllSegments(this.store, this.prefix, manifest, cache ? { cache } : {});
  }
}
