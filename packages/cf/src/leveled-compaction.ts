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
 * `manifests/<id>.json`, CAS-swaps `manifest.json`, and only then deletes what
 * it replaced. It never blocks consolidation: when a consolidation added `l0`
 * segments in the meantime, the swap is rebased onto the newer manifest.
 *
 * Memory: the upper inputs (all of `l0`, or one segment of level `L`) are held
 * in memory, and the lower level is read one segment at a time.
 */

import {
  type DeclarativeMigration,
  type MigrationRegistry,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type SchemaMigration,
  isRowDeleted,
  mergeRowStates,
  toMigrationRegistry,
} from "@syncbase/client";
import type { SegmentCodec, SegmentMeta } from "./bindings.ts";
import { type CrdtMergeFn, compactRowCrdtFields } from "./crdt-row-compaction.ts";
import {
  DEFAULT_MAX_SYNC_GROUPS_PER_SEGMENT,
  type LevelsManifestCache,
  LevelsManifestMissingError,
  type ManifestV2,
  ObjectManifestStore,
  capSyncGroups,
  cmpRowKeys,
  levelsManifestKeys,
  manifestObjectKey,
  parseManifestV2,
  resolveAllSegments,
  segmentMayContainKey,
  segmentObjectKey,
  segmentsOverlap,
  sortLevelSegments,
  toManifestV2,
  uniqueObjectId,
  writeLevelsManifest,
} from "./manifest-v2.ts";
import type { ObjectStoreLike } from "./object-store.ts";
import { approxBytes } from "./pack.ts";
import { decodeDedupRow, isDedupOnlySegment, isSystemModel, rowKeyBounds } from "./row-source.ts";
import { SegmentObjectMissingError, resolveDefaultSegmentCodec } from "./wasm-codec.ts";

export const DEFAULT_MAX_SEGMENT_BYTES = 16 * 1024 * 1024;
export const DEFAULT_L0_FAN_IN = 8;
export const DEFAULT_LEVEL_SIZE_MULTIPLIER = 8;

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
  /** Advance the manifest's tombstone watermark to this (never lowers it). */
  tombstoneWatermark?: number;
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
  /** How often a swap that lost to a consolidation is rebased before giving up (default 8). */
  maxSwapAttempts?: number;
  /** Runs before every swap attempt (tests use it to interleave a consolidation). */
  beforeSwap?: (attempt: number) => Promise<void> | void;
}

export interface LeveledCompactionResult {
  /** `"aborted"`: another compaction or a new owner changed the manifest; the outputs were deleted again. */
  status: "compacted" | "aborted";
  /** 0 for an `l0` compaction. */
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
  /** Object keys deleted after the swap. */
  deletedKeys: string[];
}

type Row = { key: RowKey; row: RowState };

interface Job {
  sourceLevel: number;
  targetLevel: number;
  /** Held in memory together. */
  upper: SegmentMeta[];
  /** Target-level segments merged in, one at a time, in key order. */
  lower: SegmentMeta[];
  /** A migration rewrites everything into one level. */
  full: boolean;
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
      full: false,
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
      full: false,
    };
  }
  return null;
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
  const manifestStore = new ObjectManifestStore(store, prefix);
  const cacheOpt = params.levelsCache ? { cache: params.levelsCache } : {};

  const loaded = await manifestStore.load();
  if (!loaded) return null;
  const base = loaded.manifest;
  const resolved = await resolveAllSegments(store, prefix, base, cacheOpt);

  const registry = toMigrationRegistry(params.migrations);
  const targetVersion = Math.max(1, params.schemaVersion ?? base.schemaVersion ?? 1);
  const needsMigration = (seg: SegmentMeta) =>
    (seg.schemaVersion ?? 1) < targetVersion && registry.canMigrate(seg.schemaVersion ?? 1, targetVersion);

  let job: Job | null;
  if (resolved.all.some(needsMigration)) {
    // A migration can rename models, so key ranges of outdated segments say
    // nothing about where their rows end up: rewrite everything into one level.
    const deepest = Math.max(1, ...Array.from(resolved.byLevel.keys()));
    job = { sourceLevel: 0, targetLevel: deepest, upper: [...resolved.all], lower: [], full: true };
  } else {
    job = pickJob(
      resolved.l0,
      resolved.byLevel,
      { maxSegmentBytes, l0FanIn, levelSizeMultiplier },
      params.force === true,
    );
  }
  if (!job) return null;
  const { targetLevel } = job;

  const codec = params.codec ?? (await resolveDefaultSegmentCodec());
  const watermark = Math.max(base.tombstoneWatermark, options.tombstoneWatermark ?? 0);
  const retention = options.dedupRetention;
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
  if (!job.full) {
    for (const [level, segments] of resolved.byLevel) {
      if (level > targetLevel) deeper.push(...segments);
    }
  }
  const isBottomFor = (key: RowKey) => !deeper.some((seg) => segmentMayContainKey(seg, key));

  let outVersion = targetVersion;
  const readSegment = async (seg: SegmentMeta): Promise<Row[]> => {
    const objectKey = segmentObjectKey(prefix, seg.id);
    const obj = await store.get(objectKey);
    if (!obj || obj === "not-modified") throw new SegmentObjectMissingError(objectKey);
    let rows = codec.readRows(new Uint8Array(await obj.arrayBuffer()));
    const segVersion = seg.schemaVersion ?? 1;
    if (segVersion < targetVersion) {
      if (registry.canMigrate(segVersion, targetVersion)) {
        rows = registry.migrateRows(rows, segVersion, targetVersion);
      } else {
        outVersion = Math.min(outVersion, segVersion);
      }
    }
    return rows;
  };

  // Upper inputs: merged in memory, then walked in key order.
  const upperMap = new Map<string, Row>();
  for (const seg of job.upper) {
    for (const { key, row } of await readSegment(seg)) {
      const k = `${key.model}\x1f${key.id}`;
      const prev = upperMap.get(k);
      upperMap.set(k, prev ? { key, row: mergeRowStates(prev.row, row) } : { key, row });
    }
  }
  const upperRows = Array.from(upperMap.values()).sort((a, b) => cmpRowKeys(a.key, b.key));
  upperMap.clear();

  const outputs: SegmentMeta[] = [];
  const uploadedKeys: string[] = [];
  let prunedTombstones = 0;
  const runId = uniqueObjectId();
  let outputNum = 0;

  const upload = async (rows: Row[]): Promise<void> => {
    if (rows.length === 0) return;
    const id = `seg-l${targetLevel}-${runId}-${String(outputNum).padStart(4, "0")}`;
    const bytes = codec.buildSegment(params.schema, rows, id, targetLevel, outVersion);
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
    outputs.push({
      id,
      level: targetLevel,
      minSeq: minSeq === Number.MAX_SAFE_INTEGER ? 0 : minSeq,
      maxSeq,
      byteSize: bytes.byteLength,
      rowCount: rows.length,
      syncGroups: capSyncGroups(groups, maxGroups, hasPublicRow),
      schemaVersion: outVersion,
      ...(rowKeyBounds(rows) ?? {}),
    });
  };

  // Rows arrive here in key order; a chunk is cut once its estimated size
  // reaches the cap (`upload` halves a chunk whose encoding is still too big).
  let pending: Row[] = [];
  let pendingBytes = 0;
  const emit = async (item: Row): Promise<void> => {
    let row = item.row;
    if (dedupExpired(item)) return;
    if (
      isRowDeleted(row) &&
      row.deletedAt !== null &&
      row.deletedAt <= watermark &&
      isBottomFor(item.key)
    ) {
      prunedTombstones++;
      return;
    }
    if (params.crdtCompactors) row = compactRowCrdtFields(item.key.model, row, params.crdtCompactors);
    // Keep L1+ segments strictly user-only or dedup-only so system rows never
    // stretch a user segment's key range across untouched segments.
    if (
      pending.length > 0 &&
      isSystemModel(pending[0]!.key.model) !== isSystemModel(item.key.model)
    ) {
      const chunk = pending;
      pending = [];
      pendingBytes = 0;
      await upload(chunk);
    }
    pending.push({ key: item.key, row });
    pendingBytes += approxBytes(row) + item.key.model.length + item.key.id.length;
    if (pendingBytes >= maxSegmentBytes) {
      const chunk = pending;
      pending = [];
      pendingBytes = 0;
      await upload(chunk);
    }
  };

  try {
    let cursor = 0;
    for (const seg of sortLevelSegments(job.lower)) {
      const lowerMap = new Map<string, Row>();
      for (const item of await readSegment(seg)) {
        lowerMap.set(`${item.key.model}\x1f${item.key.id}`, item);
      }
      // Upper rows up to the end of this segment's key range join this step.
      while (
        cursor < upperRows.length &&
        (!seg.maxKey || cmpRowKeys(upperRows[cursor]!.key, seg.maxKey) <= 0)
      ) {
        const item = upperRows[cursor++]!;
        const k = `${item.key.model}\x1f${item.key.id}`;
        const prev = lowerMap.get(k);
        lowerMap.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item);
      }
      const step = Array.from(lowerMap.values()).sort((a, b) => cmpRowKeys(a.key, b.key));
      for (const item of step) await emit(item);
    }
    while (cursor < upperRows.length) await emit(upperRows[cursor++]!);
    await upload(pending);
    pending = [];
  } catch (err) {
    if (uploadedKeys.length > 0) await store.delete(uploadedKeys).catch(() => {});
    throw err;
  }

  // New level lists: consumed entries out, outputs in.
  const inputs = [...job.upper, ...job.lower];
  const consumed = new Set(inputs.map((s) => s.id));
  const consumedL0 = new Set(resolved.l0.filter((s) => consumed.has(s.id)).map((s) => s.id));
  const nextByLevel = new Map<number, SegmentMeta[]>();
  const touched = new Set<number>([targetLevel]);
  for (const [level, segments] of resolved.byLevel) {
    const kept = segments.filter((s) => !consumed.has(s.id));
    if (kept.length !== segments.length) touched.add(level);
    if (kept.length > 0) nextByLevel.set(level, kept);
  }
  if (outputs.length > 0) {
    nextByLevel.set(targetLevel, sortLevelSegments([...(nextByLevel.get(targetLevel) ?? []), ...outputs]));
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
      const key = await writeLevelsManifest(store, prefix, flat);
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
        const key = await writeLevelsManifest(store, prefix, nextByLevel.get(level)!, level);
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

  // Swap, rebasing onto a manifest that only gained `l0` segments in the meantime.
  const maxAttempts = Math.max(1, params.maxSwapAttempts ?? 8);
  let current = base;
  let etag = loaded.etag;
  let swapped: { manifest: ManifestV2; etag: string } | null = null;
  let attempts = 0;
  while (attempts < maxAttempts) {
    attempts++;
    await params.beforeSwap?.(attempts);
    const next: ManifestV2 = {
      ...toManifestV2(current),
      l0: current.l0.filter((s) => !consumedL0.has(s.id)),
      levels: nextLevels,
      tombstoneWatermark: Math.max(current.tombstoneWatermark, watermark),
      schemaVersion: Math.max(current.schemaVersion, outVersion),
    };
    const res = await manifestStore.swap(etag, next);
    if (res !== "conflict") {
      swapped = { manifest: next, etag: res.etag };
      break;
    }
    const latest = await manifestStore.load();
    if (!latest) break;
    current = latest.manifest;
    etag = latest.etag;
    const l0Ids = new Set(current.l0.map((s) => s.id));
    const rebasable =
      current.epoch === base.epoch &&
      levelsFingerprint(current) === baseFingerprint &&
      Array.from(consumedL0).every((id) => l0Ids.has(id));
    if (!rebasable) break;
  }

  if (!swapped) {
    await store.delete([...uploadedKeys, ...newManifestKeys]).catch(() => {});
    return {
      status: "aborted",
      sourceLevel: job.sourceLevel,
      targetLevel,
      inputs,
      outputs: [],
      manifest: toManifestV2(current),
      etag,
      swapAttempts: attempts,
      prunedTombstones: 0,
      deletedKeys: [],
    };
  }

  // Only now is it safe to delete what the new manifest no longer references.
  const keptManifestKeys = new Set(levelsManifestKeys(nextLevels));
  const deletedKeys = [
    ...inputs.map((s) => segmentObjectKey(prefix, s.id)),
    ...levelsManifestKeys(base.levels).filter((k) => !keptManifestKeys.has(k)),
  ];
  if (deletedKeys.length > 0) await store.delete(deletedKeys);

  return {
    status: "compacted",
    sourceLevel: job.sourceLevel,
    targetLevel,
    inputs,
    outputs,
    manifest: swapped.manifest,
    etag: swapped.etag,
    swapAttempts: attempts,
    prunedTombstones,
    deletedKeys,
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
  for (let round = 0; round < maxRounds; round++) {
    // `force` applies to the first step only: later steps follow the level targets.
    const result = await compactLeveledOnce(round === 0 ? params : { ...params, force: false });
    if (!result) break;
    results.push(result);
    if (result.status === "aborted") break;
  }
  return results;
}

// -----------------------------------------------------------------------------
// Orphan sweeper
// -----------------------------------------------------------------------------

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

/**
 * Delete objects under `segments/` and `manifests/` that the current manifest
 * does not reference: outputs of a compaction or consolidation that crashed
 * before its swap, and inputs a compaction did not get to delete.
 *
 * An object uploaded just before its manifest swap is unreferenced for a
 * moment, so only objects older than `graceMs` (default 10 minutes) are
 * deleted; an object whose age the store does not report is kept unless
 * `graceMs` is 0. Never touches `packs/`, `manifest.json`, or 0-byte seal files.
 *
 * With `ownerEpoch` (the epoch of the owner running the sweep) nothing is
 * deleted once the manifest names a later epoch: a fenced owner must not
 * judge what the owner that replaced it is still about to reference.
 */
export async function sweepOrphans(
  store: ObjectStoreLike,
  prefix: string,
  options: { graceMs?: number; nowMs?: number; levelsCache?: LevelsManifestCache; ownerEpoch?: number } = {},
): Promise<{ deleted: string[]; kept: number }> {
  const graceMs = options.graceMs ?? 10 * 60 * 1000;
  const now = options.nowMs ?? Date.now();
  // List first: everything listed existed before the manifest read below.
  const listed = [
    ...(await listAll(store, `${prefix}/segments/`)),
    ...(await listAll(store, `${prefix}/manifests/`)),
  ];
  if (listed.length === 0) return { deleted: [], kept: 0 };

  let referenced: Set<string> | null = null;
  for (let attempt = 0; attempt < 2 && !referenced; attempt++) {
    const obj = await store.get(manifestObjectKey(prefix));
    // Without a manifest nothing is known to be unreferenced.
    if (!obj || obj === "not-modified") return { deleted: [], kept: listed.length };
    const manifest = parseManifestV2(await obj.text());
    if (options.ownerEpoch !== undefined && manifest.epoch > options.ownerEpoch) {
      return { deleted: [], kept: listed.length };
    }
    try {
      const segments = await resolveAllSegments(
        store,
        prefix,
        manifest,
        options.levelsCache ? { cache: options.levelsCache } : {},
      );
      referenced = new Set([
        ...segments.all.map((s) => segmentObjectKey(prefix, s.id)),
        ...levelsManifestKeys(manifest.levels),
      ]);
    } catch (err) {
      if (!(err instanceof LevelsManifestMissingError)) throw err;
    }
  }
  if (!referenced) return { deleted: [], kept: listed.length };

  const orphans: string[] = [];
  for (const obj of listed) {
    if (obj.size === 0 || referenced.has(obj.key)) continue;
    if (graceMs > 0 && (obj.lastModifiedMs === undefined || now - obj.lastModifiedMs < graceMs)) continue;
    orphans.push(obj.key);
  }
  if (orphans.length > 0) await store.delete(orphans);
  return { deleted: orphans, kept: listed.length - orphans.length };
}
