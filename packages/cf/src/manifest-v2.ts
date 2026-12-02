/**
 * RFC 0002 Phase 3: manifest v2. `manifest.json` is a tiny mutable root,
 * swapped with `If-Match`, that lists only the recent `l0` segments inline and
 * points at immutable `manifests/<id>.json` objects for the compacted levels.
 *
 * Legacy v1 manifests (`WorkspaceManifest`, a flat `segments` list) are read
 * transparently: `parseManifestAny` maps one onto the v2 shape, and the first
 * writer that swaps the root (`materializeLevels`) moves its L1+ segments into
 * a `manifests/<id>.json` object.
 */

import type { RowKey } from "@syncbase/client";
import type { SegmentMeta, WorkspaceManifest } from "./bindings.ts";
import type { ManifestStore } from "./host-adapters.ts";
import type { ObjectStoreLike } from "./object-store.ts";
import { isDedupOnlySegment, segmentCanHoldKey } from "./row-source.ts";

export interface ManifestV2 {
  formatVersion: 2;
  /** Monotonic owner epoch (0 on Durable Objects unless migrating between hosts). */
  epoch: number;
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
}

/** Contents of an immutable `manifests/<id>.json` object. */
export interface LevelsManifest {
  formatVersion: 1;
  /** Set when the object lists one level only (per-level `levels` map). */
  level?: number;
  segments: SegmentMeta[];
}

/**
 * A manifest read from storage, in v2 shape. For a legacy v1 manifest
 * `legacy` is set and holds what v2 keeps elsewhere.
 */
export type ParsedManifest = ManifestV2 & {
  legacy?: {
    generation: number;
    headSeq: number;
    /** L1+ segments a v1 manifest listed inline (`levels` is `null` until they are materialized). */
    levelSegments: SegmentMeta[];
  };
};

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

function levelIsDisjoint(segments: SegmentMeta[]): boolean {
  if (segments.length <= 1) return true;
  const sorted = sortLevelSegments(segments);
  for (let i = 0; i < sorted.length; i++) {
    if (!sorted[i]!.minKey || !sorted[i]!.maxKey) return false;
    if (i > 0 && cmpRowKeys(sorted[i - 1]!.maxKey!, sorted[i]!.minKey!) >= 0) return false;
  }
  return true;
}

/**
 * Map a legacy v1 manifest onto the v2 shape: level-0 segments become `l0`,
 * L1+ segments become `legacy.levelSegments`. A legacy level whose segments
 * overlap in key range (v2 levels must be disjoint) is moved into `l0`, which
 * is always correct since `l0` segments may overlap anything.
 */
export function manifestV2FromV1(v1: WorkspaceManifest): ParsedManifest {
  const l0: SegmentMeta[] = [];
  const byLevel = new Map<number, SegmentMeta[]>();
  for (const seg of v1.segments ?? []) {
    if (seg.level <= 0) l0.push(seg);
    else byLevel.set(seg.level, [...(byLevel.get(seg.level) ?? []), seg]);
  }
  const levelSegments: SegmentMeta[] = [];
  for (const segs of byLevel.values()) {
    if (levelIsDisjoint(segs)) levelSegments.push(...segs);
    else l0.push(...segs);
  }
  return {
    formatVersion: 2,
    epoch: 0,
    flushedSeq: v1.flushedSeq ?? 0,
    l0,
    levels: null,
    tombstoneWatermark: v1.tombstoneWatermark ?? 0,
    schemaVersion: v1.schemaVersion ?? 1,
    ...(v1.partitionId ? { partitionId: v1.partitionId } : {}),
    legacy: {
      generation: v1.generation ?? 0,
      headSeq: v1.headSeq ?? v1.flushedSeq ?? 0,
      levelSegments,
    },
  };
}

/** Parse `manifest.json` in either format (JSON text or an already parsed value). */
export function parseManifestAny(json: string | unknown): ParsedManifest {
  const raw = (typeof json === "string" ? JSON.parse(json) : json) as
    | (Partial<ManifestV2> & { formatVersion?: number })
    | WorkspaceManifest
    | null;
  if (!raw || typeof raw !== "object") throw new Error("manifest.json is not an object");
  if ((raw as { formatVersion?: number }).formatVersion === 2) {
    const m = raw as Partial<ManifestV2>;
    return {
      formatVersion: 2,
      epoch: m.epoch ?? 0,
      flushedSeq: m.flushedSeq ?? 0,
      l0: Array.isArray(m.l0) ? m.l0 : [],
      levels: m.levels ?? null,
      tombstoneWatermark: m.tombstoneWatermark ?? 0,
      schemaVersion: m.schemaVersion ?? 1,
      ...(m.partitionId ? { partitionId: m.partitionId } : {}),
    };
  }
  if ((raw as { formatVersion?: number }).formatVersion !== undefined) {
    throw new Error(
      `unsupported manifest formatVersion ${(raw as { formatVersion?: number }).formatVersion}`,
    );
  }
  return manifestV2FromV1(raw as WorkspaceManifest);
}

/** The fields written to `manifest.json` (drops `legacy`). */
export function toManifestV2(manifest: ManifestV2): ManifestV2 {
  return {
    formatVersion: 2,
    epoch: manifest.epoch,
    flushedSeq: manifest.flushedSeq,
    l0: manifest.l0,
    levels: manifest.levels,
    tombstoneWatermark: manifest.tombstoneWatermark,
    schemaVersion: manifest.schemaVersion,
    ...(manifest.partitionId ? { partitionId: manifest.partitionId } : {}),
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

let uniqueCounter = 0;

/** Sortable unique id for immutable objects: `<ms, base36>-<random>`. */
export function uniqueObjectId(nowMs: number = Date.now()): string {
  const c = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  const random = c?.randomUUID
    ? c.randomUUID().replace(/-/g, "").slice(0, 12)
    : `${Math.random().toString(36).slice(2, 10)}${(uniqueCounter++).toString(36)}`;
  return `${nowMs.toString(36).padStart(9, "0")}-${random}`;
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
  manifest: ParsedManifest | ManifestV2,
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
  for (const seg of (manifest as ParsedManifest).legacy?.levelSegments ?? []) {
    if (!levels) add(seg);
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

/**
 * Flat v1 view of a v2 manifest and its resolved segments, for code that reads
 * `segments` and `headSeq`. `headSeq` is `flushedSeq` (they are equal at rest)
 * unless the source was a legacy manifest.
 */
export function manifestV1View(
  manifest: ParsedManifest | ManifestV2,
  segments: readonly SegmentMeta[],
): WorkspaceManifest {
  const legacy = (manifest as ParsedManifest).legacy;
  return {
    generation: legacy?.generation ?? 0,
    headSeq: Math.max(legacy?.headSeq ?? 0, manifest.flushedSeq),
    flushedSeq: manifest.flushedSeq,
    tombstoneWatermark: manifest.tombstoneWatermark,
    schemaVersion: manifest.schemaVersion,
    segments: [...segments],
    ...(manifest.partitionId ? { partitionId: manifest.partitionId } : {}),
  };
}

/**
 * Read `<prefix>/manifest.json` in either format and resolve its segments.
 * Returns `null` when there is no manifest. Retries once when a levels object
 * was replaced between the two reads.
 */
export async function readResolvedManifest(
  store: ManifestReadStore,
  prefix: string,
  options: { cache?: LevelsManifestCache } = {},
): Promise<{ manifest: ParsedManifest; segments: ResolvedSegments; view: WorkspaceManifest } | null> {
  for (let attempt = 0; ; attempt++) {
    const obj = await store.get(manifestObjectKey(prefix));
    if (!obj || obj === "not-modified") return null;
    const manifest = parseManifestAny(await obj.text());
    try {
      const segments = await resolveAllSegments(store, prefix, manifest, options);
      return { manifest, segments, view: manifestV1View(manifest, segments.all) };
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

/** Upload one immutable `manifests/<id>.json` object and return its key. */
export async function writeLevelsManifest(
  store: ObjectStoreLike,
  prefix: string,
  segments: SegmentMeta[],
  level?: number,
): Promise<string> {
  const id = level === undefined ? uniqueObjectId() : `${uniqueObjectId()}-l${level}`;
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

/**
 * A manifest that can be written as a v2 root: the inline L1+ segments of a
 * legacy manifest are uploaded as a `manifests/<id>.json` object first.
 * Returns the manifest unchanged when there is nothing to move.
 */
export async function materializeLevels(
  store: ObjectStoreLike,
  prefix: string,
  manifest: ParsedManifest | ManifestV2,
): Promise<ManifestV2> {
  const legacy = (manifest as ParsedManifest).legacy;
  if (!legacy || manifest.levels || legacy.levelSegments.length === 0) return toManifestV2(manifest);
  const key = await writeLevelsManifest(store, prefix, sortLevelSegments(legacy.levelSegments));
  return { ...toManifestV2(manifest), levels: key };
}

// -----------------------------------------------------------------------------
// Manifest store
// -----------------------------------------------------------------------------

/**
 * `ManifestStore` over an `ObjectStoreLike`: `<prefix>/manifest.json`, created
 * with `If-None-Match: *` and replaced with `If-Match`. Reads accept a legacy
 * v1 manifest and return it in v2 shape (see `ParsedManifest.legacy`); pass a
 * manifest through `materializeLevels` before swapping it back.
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

  async load(): Promise<{ manifest: ParsedManifest; etag: string } | null> {
    const obj = await this.store.get(this.key);
    if (!obj || obj === "not-modified") return null;
    return { manifest: parseManifestAny(await obj.text()), etag: obj.etag };
  }

  /** Conditional GET: `"not-modified"` when the stored etag still equals `etag`. */
  async loadIfChanged(
    etag: string,
  ): Promise<{ manifest: ParsedManifest; etag: string } | "not-modified" | null> {
    const obj = await this.store.get(this.key, { ifNoneMatch: etag });
    if (obj === "not-modified") return "not-modified";
    if (!obj) return null;
    return { manifest: parseManifestAny(await obj.text()), etag: obj.etag };
  }

  /** `expectedEtag: null` creates the manifest (`If-None-Match: *`). */
  async swap(expectedEtag: string | null, next: ManifestV2): Promise<{ etag: string } | "conflict"> {
    return this.store.put(this.key, serializeManifestV2(next), {
      httpMetadata: { contentType: "application/json", cacheControl: "no-cache" },
      onlyIf: expectedEtag === null ? { absent: true } : { etag: expectedEtag },
    });
  }

  /** Resolve the segments of a manifest loaded from this store. */
  resolve(manifest: ParsedManifest | ManifestV2, cache?: LevelsManifestCache): Promise<ResolvedSegments> {
    return resolveAllSegments(this.store, this.prefix, manifest, cache ? { cache } : {});
  }
}
