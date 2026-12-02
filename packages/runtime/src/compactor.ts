import {
  type AggregateResult,
  type CommittedEvent,
  type ServerBatch,
  type DeclarativeMigration,
  type ExplainReport,
  type MigrationRegistry,
  type QueryResult,
  type QuerySpec,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type SchemaMigration,
  isRowDeleted,
  mergeRowStates,
  toMigrationRegistry,
  tokenizeFullText,
} from "@syncbase/client";
import {
  type R2BucketLike,
  type SegmentCodec,
  type SegmentMeta,
  type WorkspaceManifest,
} from "./bindings.ts";
import {
  type LevelsManifestCache,
  type ManifestV2,
  MemoryLevelsManifestCache,
  type ResolvedSegments,
  readResolvedManifest,
} from "./manifest-v2.ts";
import {
  type KeyPrefixMode,
  type ObjectStoreLike,
  type SegmentBlockCache,
  workspaceStoragePrefix,
  wrapR2Bucket,
} from "./object-store.ts";
import { DeltaFold, catchUpFromPacks, visibleSegmentBytes } from "./pack.ts";
import { decodeDedupRow, isDedupOnlySegment, isSystemModel, rowKeyBounds } from "./row-source.ts";
import type { WorkspaceSequencer } from "./sequencer.ts";
import {
  aggregateSegmentsDeclarative,
  explainSegmentsDeclarative,
  isRangeReadableCodec,
  querySegmentsDeclarative,
  resolveDefaultSegmentCodec,
} from "./wasm-codec.ts";

/** Inputs shared by the `EdgeSegmentReader.readDeclarative*` methods. */
export interface DeclarativeReadOptions {
  workspaceId: string;
  schema: SchemaDescriptor;
  spec: QuerySpec;
  /** Caller's authorized sync groups, always enforced by the Rust engine. */
  syncGroups: string[];
  /** Unflushed DO rows (tombstones, metadata-only shadows, and partial rows included). */
  hotRows?: Array<{ key: RowKey; row: RowState }>;
  /** Override the reader's migration registry for outdated segments. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  /** Override the reader's target schema version for outdated segments. */
  targetSchemaVersion?: number;
}

/**
 * Out-of-band R2 segment compactor with optional forward schema migration &
 * posting-list index backfill.
 *
 * Reads L0/L1 immutable segments from R2, migrates any outdated segments up to
 * `schemaVersion`, merges per-field LWW entries and CRDT update lists into a
 * single compacted level-1 segment (rebuilding posting indexes & sync-group
 * postings under the current `schema`), writes it to R2, and atomically swaps
 * the manifest on the Sequencer DO (never blocking writes!).
 */
export async function compactWorkspaceR2(params: {
  workspaceId: string;
  schema: SchemaDescriptor;
  r2: R2BucketLike;
  sequencer: Pick<WorkspaceSequencer, "manifest" | "commitCompaction" | "segmentR2Key"> & {
    schemaVersion?: number;
    migrations?: MigrationRegistry;
  };
  codec?: SegmentCodec;
  tombstoneWatermark?: number;
  /** Target schema version for the compacted segment (defaults to `sequencer.schemaVersion` or max input). */
  schemaVersion?: number;
  /** Forward schema migrations to upgrade outdated segments during compaction. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  /**
   * Dedup window: drop `__sb_dedup` system rows committed at or before
   * `beforeSeq`, or consolidated before `beforeCreatedAtMs`. A retry of a
   * dropped client event id is applied again, so keep the window longer than
   * any client stays offline with pending mutations. Default: keep all.
   */
  dedupRetention?: { beforeSeq?: number; beforeCreatedAtMs?: number };
}): Promise<SegmentMeta | null> {
  const retention = params.dedupRetention;
  const dedupExpired = (item: { key: RowKey; row: RowState }): boolean => {
    if (!retention) return false;
    const dedup = decodeDedupRow(item);
    if (!dedup) return false;
    return (
      (retention.beforeSeq !== undefined && dedup.seq <= retention.beforeSeq) ||
      (retention.beforeCreatedAtMs !== undefined && dedup.createdAt < retention.beforeCreatedAtMs)
    );
  };
  let keyBounds: ReturnType<typeof rowKeyBounds> = null;
  // A row without sync groups is visible to everyone, so a segment holding one
  // must never be skipped by sync group: its list stays empty ("do not skip").
  let hasPublicRow = false;
  const codec = params.codec ?? (await resolveDefaultSegmentCodec());
  const manifest = params.sequencer.manifest;
  if (manifest.segments.length === 0) {
    return null;
  }

  const maxSegVer = manifest.segments.reduce((m, s) => Math.max(m, s.schemaVersion ?? 1), 1);
  const targetSchemaVersion = Math.max(
    1,
    params.schemaVersion ?? params.sequencer.schemaVersion ?? manifest.schemaVersion ?? maxSegVer,
  );
  const registry = params.migrations
    ? toMigrationRegistry(params.migrations)
    : (params.sequencer.migrations ?? toMigrationRegistry());

  const hasOutdated = manifest.segments.some((s) => (s.schemaVersion ?? 1) < targetSchemaVersion);
  if (manifest.segments.length < 2 && !hasOutdated) {
    return null;
  }

  const outId = hasOutdated
    ? `seg-l1-g${manifest.generation + 1}-s${manifest.headSeq}-v${targetSchemaVersion}`
    : `seg-l1-g${manifest.generation + 1}-s${manifest.headSeq}`;
  const watermark = params.tombstoneWatermark ?? manifest.tombstoneWatermark;
  let outBytes: Uint8Array;
  let rowCount = 0;
  let minSeq = Number.MAX_SAFE_INTEGER;
  let maxSeq = 0;
  const syncGroups = new Set<string>();

  const declarativeIR = registry.declarativeIR();
  const canUseWasmMigrationCompact =
    isRangeReadableCodec(codec) &&
    (!hasOutdated || (declarativeIR !== null && typeof codec.compactBlobsWithMigrations === "function"));

  if (canUseWasmMigrationCompact && isRangeReadableCodec(codec)) {
    const blobs: Uint8Array[] = [];
    for (const seg of manifest.segments) {
      const obj = await params.r2.get(params.sequencer.segmentR2Key(seg.id));
      if (obj) blobs.push(new Uint8Array(await obj.arrayBuffer()));
    }
    if (hasOutdated && codec.compactBlobsWithMigrations && declarativeIR !== null) {
      outBytes = codec.compactBlobsWithMigrations(
        params.schema,
        blobs,
        watermark,
        outId,
        1,
        targetSchemaVersion,
        declarativeIR,
      );
    } else {
      outBytes = codec.compactBlobs(params.schema, blobs, watermark, outId, 1);
    }
    let compactedRows = codec.readRows(outBytes);
    if (retention && compactedRows.some(dedupExpired)) {
      // The Rust merge keeps every row: rebuild without the expired dedup rows.
      compactedRows = compactedRows.filter((item) => !dedupExpired(item));
      outBytes = codec.buildSegment(params.schema, compactedRows, outId, 1, targetSchemaVersion);
    }
    keyBounds = rowKeyBounds(compactedRows);
    rowCount = compactedRows.length;
    for (const item of compactedRows) {
      if (item.row.updatedSeq < minSeq) minSeq = item.row.updatedSeq;
      if (item.row.updatedSeq > maxSeq) maxSeq = item.row.updatedSeq;
      for (const g of item.row.syncGroups) syncGroups.add(g);
      if (item.row.syncGroups.length === 0 && !isSystemModel(item.key.model)) hasPublicRow = true;
    }
  } else {
    // Merge segments oldest-to-newest, upgrading any outdated segment rows first
    // so renamed models/fields merge cleanly and get fresh posting indexes.
    const ordered = [...manifest.segments].sort(
      (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
    );
    // Document ids (RFC 0003) follow their row through merges and migrations (largest wins).
    const merged = new Map<string, { key: RowKey; row: RowState; docId: number | null }>();

    for (const seg of ordered) {
      const obj = await params.r2.get(params.sequencer.segmentR2Key(seg.id));
      if (!obj) continue;
      const bytes = new Uint8Array(await obj.arrayBuffer());
      let rows = codec.readRows(bytes);
      const segVer = seg.schemaVersion ?? 1;
      if (segVer < targetSchemaVersion) {
        rows = rows.flatMap((r) =>
          registry
            .migrateRows([{ key: r.key, row: r.row }], segVer, targetSchemaVersion)
            .map((m) => ({ ...m, docId: r.docId ?? null })),
        );
      }
      for (const { key, row, docId } of rows) {
        const k = `${key.model}\x1f${key.id}`;
        const existing = merged.get(k);
        if (!existing) {
          merged.set(k, { key, row, docId: docId ?? null });
        } else {
          const ids = [existing.docId, docId].filter((d): d is number => typeof d === "number");
          merged.set(k, {
            key,
            row: mergeRowStates(existing.row, row),
            docId: ids.length > 0 ? Math.max(...ids) : null,
          });
        }
      }
    }

    const liveRows: Array<{ key: RowKey; row: RowState; docId: number | null }> = [];
    for (const item of merged.values()) {
      if (isRowDeleted(item.row) && item.row.deletedAt !== null && item.row.deletedAt <= watermark) {
        continue;
      }
      if (dedupExpired(item)) continue;
      liveRows.push(item);
      if (item.row.updatedSeq < minSeq) minSeq = item.row.updatedSeq;
      if (item.row.updatedSeq > maxSeq) maxSeq = item.row.updatedSeq;
      for (const g of item.row.syncGroups) syncGroups.add(g);
      if (item.row.syncGroups.length === 0 && !isSystemModel(item.key.model)) hasPublicRow = true;
    }

    liveRows.sort(
      (a, b) => a.key.model.localeCompare(b.key.model) || a.key.id.localeCompare(b.key.id),
    );
    rowCount = liveRows.length;
    keyBounds = rowKeyBounds(liveRows);
    outBytes = codec.buildSegment(params.schema, liveRows, outId, 1, targetSchemaVersion);
  }

  await params.r2.put(params.sequencer.segmentR2Key(outId), outBytes, {
    httpMetadata: {
      contentType: "application/octet-stream",
      cacheControl: "public, max-age=31536000, immutable",
    },
  });

  const newMeta: SegmentMeta = {
    id: outId,
    level: 1,
    minSeq: minSeq === Number.MAX_SAFE_INTEGER ? 0 : minSeq,
    maxSeq,
    byteSize: outBytes.byteLength,
    rowCount,
    syncGroups: hasPublicRow ? [] : Array.from(syncGroups),
    schemaVersion: targetSchemaVersion,
    ...(keyBounds ?? {}),
  };

  const removeIds = manifest.segments.map((s) => s.id);
  await params.sequencer.commitCompaction({
    expectedGeneration: manifest.generation,
    removeIds,
    addSegments: [newMeta],
    tombstoneWatermark: watermark,
    schemaVersion: targetSchemaVersion,
  });

  // Delete superseded segment blobs from R2 after manifest swap commits.
  await Promise.all(
    removeIds.map((id) => params.r2.delete(params.sequencer.segmentR2Key(id))),
  );

  return newMeta;
}

/** Max of a manifest `headSeq` and the `updatedSeq` of every unflushed hot row. */
export function headSeqWithHotRows(
  headSeq: number,
  hotRows: ReadonlyArray<{ row: RowState }>,
): number {
  let max = headSeq;
  for (const { row } of hotRows) if (row.updatedSeq > max) max = row.updatedSeq;
  return max;
}

/**
 * Gather the segment blobs of one manifest (a workspace or one partition) that
 * a declarative query needs, oldest first:
 * - an oldest-first run of segments whose `syncGroups` are all outside the
 *   caller's groups is skipped (once a segment is included, every newer one
 *   is too, since it may tombstone or move a row the caller can see; flushes
 *   write full row states, so a newer segment supersedes the skipped copy);
 * - outdated segments (`schemaVersion < target`) are decoded, migrated, and
 *   rebuilt at the target version so the engine indexes the new schema.
 */
export async function loadDeclarativeSegmentBlobs(params: {
  r2: R2BucketLike;
  manifest: WorkspaceManifest | null;
  segmentKey: (segmentId: string) => string;
  schema: SchemaDescriptor;
  syncGroups: readonly string[];
  targetSchemaVersion: number;
  migrations: MigrationRegistry;
  getCodec: () => Promise<SegmentCodec>;
}): Promise<Uint8Array[]> {
  const { manifest, migrations: registry } = params;
  if (!manifest || manifest.segments.length === 0) return [];
  const target = Math.max(1, params.targetSchemaVersion);
  const allowed = new Set(params.syncGroups);
  const ordered = [...manifest.segments].sort(
    (a, b) => a.minSeq - b.minSeq || a.maxSeq - b.maxSeq,
  );

  const selected: SegmentMeta[] = [];
  for (const seg of ordered) {
    if (isDedupOnlySegment(seg)) continue;
    const segVer = seg.schemaVersion ?? 1;
    const mayRecomputeGroups =
      segVer < target &&
      registry.canMigrate(segVer, target) &&
      registry.needsReindex(segVer, target);
    if (
      selected.length === 0 &&
      !mayRecomputeGroups &&
      seg.syncGroups.length > 0 &&
      !seg.syncGroups.some((g) => allowed.has(g))
    ) {
      continue;
    }
    selected.push(seg);
  }

  const codec = selected.some((s) => (s.schemaVersion ?? 1) < target)
    ? await params.getCodec()
    : null;
  const blobs = await Promise.all(
    selected.map(async (seg) => {
      const obj = await params.r2.get(params.segmentKey(seg.id));
      if (!obj) return null;
      const bytes = new Uint8Array(await obj.arrayBuffer());
      const segVer = seg.schemaVersion ?? 1;
      if (codec && segVer < target && registry.canMigrate(segVer, target)) {
        const migrated = registry
          .migrateRows(codec.readRows(bytes), segVer, target)
          .sort(
            (a, b) =>
              a.key.model.localeCompare(b.key.model) || a.key.id.localeCompare(b.key.id),
          );
        return codec.buildSegment(params.schema, migrated, `${seg.id}-v${target}`, seg.level, target);
      }
      return bytes;
    }),
  );
  return blobs.filter((b): b is Uint8Array => b !== null);
}

export interface EdgeSegmentReaderOptions {
  /** Authoritative server schema version; older R2 segments are migrated on read. */
  schemaVersion?: number;
  /** Forward schema migrations applied on read for outdated segments prior to compaction. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  /** `"plain"` (default) or `"hashed"` object key prefixes; must match the sequencer's. */
  keyPrefixMode?: KeyPrefixMode;
  /** Cache of immutable `manifests/<id>.json` objects (share one per isolate). */
  levelsCache?: LevelsManifestCache;
  /**
   * Store used to list and range-read delta packs (`readDeltaFromPacks`).
   * Default: the reader's bucket, when it can `list`.
   */
  objectStore?: ObjectStoreLike;
  /** Cache for immutable pack footers and blocks. */
  blockCache?: SegmentBlockCache;
}

/** Options of `EdgeSegmentReader.readDeltaFromPacks`. */
export interface PackDeltaOptions {
  /**
   * The owner's hot delta after `flushedSeq` (its `readDelta(flushedSeq, syncGroups)`),
   * appended to the pack events. Without it the result ends at `flushedSeq`.
   */
  hotTail?: (flushedSeq: number) => Promise<ServerBatch> | ServerBatch;
  /** Hot WAL bytes, counted against the catch-up cutoff (default 0). */
  walBytes?: number;
  /** Catch-up cutoff factor (default 1.0, see `shouldCatchUpFromPacks`). */
  factor?: number;
  limit?: number;
}

/** Where `readDeltaFromPacksAt` reads one workspace partition's manifest and packs. */
export interface PackDeltaContext {
  r2: R2BucketLike;
  /** `null`: the bucket cannot list, so nothing can be served from packs. */
  packStore: ObjectStoreLike | null;
  /** Storage prefix of the workspace or workspace partition. */
  prefix: string;
  levelsCache?: LevelsManifestCache;
  blockCache?: SegmentBlockCache;
}

/**
 * Delta catch-up from the delta packs under `ctx.prefix`, shared by
 * `EdgeSegmentReader` and `PartitionedEdgeSegmentReader`.
 */
export async function readDeltaFromPacksAt(
  ctx: PackDeltaContext,
  afterSeq: number,
  syncGroups: string[],
  options: PackDeltaOptions = {},
): Promise<ServerBatch> {
  const resolved = await readResolvedManifest(ctx.r2, ctx.prefix, { cache: ctx.levelsCache });
  const flushedSeq = resolved?.manifest.flushedSeq ?? 0;
  const rebootstrap = (headSeq: number): ServerBatch => ({
    events: [],
    rejected: [],
    headSeq,
    rebootstrapRequired: true,
    hasMore: false,
  });

  let fold = new DeltaFold(syncGroups, afterSeq);
  if (afterSeq < flushedSeq) {
    if (!ctx.packStore || !resolved) return rebootstrap(flushedSeq);
    const caughtUp = await catchUpFromPacks(ctx.packStore, ctx.prefix, {
      afterSeq,
      flushedSeq,
      syncGroups,
      walBytes: options.walBytes ?? 0,
      visibleSegmentBytes: visibleSegmentBytes(resolved.segments.all, syncGroups),
      factor: options.factor,
      cache: ctx.blockCache,
    });
    if (caughtUp.status !== "ok") return rebootstrap(flushedSeq);
    fold = caughtUp.fold;
  }

  let headSeq = Math.max(flushedSeq, fold.lastSeq);
  const events: CommittedEvent[] = fold.events;
  const evicted = new Map(fold.evictedKeys.map((k) => [`${k.model}\x1f${k.id}`, k]));
  let tailHasMore = false;
  if (options.hotTail) {
    const tail = await options.hotTail(Math.max(flushedSeq, afterSeq));
    if (tail.rebootstrapRequired) return rebootstrap(Math.max(headSeq, tail.headSeq));
    for (const ev of tail.events) {
      if (ev.seq <= fold.lastSeq) continue;
      events.push(ev);
      // Visible again after a pack event evicted it.
      evicted.delete(`${ev.op.model}\x1f${ev.op.id}`);
    }
    for (const k of tail.evictedKeys ?? []) evicted.set(`${k.model}\x1f${k.id}`, k);
    headSeq = Math.max(headSeq, tail.headSeq);
    tailHasMore = tail.hasMore === true;
  }
  const limit = options.limit ?? 0;
  const sliced = limit > 0 && events.length > limit;
  const evictedKeys = Array.from(evicted.values());
  return {
    events: sliced ? events.slice(0, limit) : events,
    rejected: [],
    headSeq,
    rebootstrapRequired: false,
    hasMore: sliced || tailHasMore,
    ...(evictedKeys.length > 0 ? { evictedKeys } : {}),
  };
}

/**
 * Stateless Edge Worker reader serving `/sync/bootstrap` and `/sync/partial`
 * directly from R2 immutable segments (bypassing the Sequencer DO for cold data).
 *
 * When a workspace upgrades to a newer `schemaVersion`, `EdgeSegmentReader`
 * transparently migrates any not-yet-compacted older segments on the fly so
 * zero-downtime deploys serve the new schema immediately while background
 * compaction backfills R2 segments and posting indexes.
 */
export class EdgeSegmentReader {
  private readonly _r2: R2BucketLike;
  private _codec?: SegmentCodec;
  private readonly _schemaVersion: number;
  private readonly _migrations: MigrationRegistry;
  private readonly _keyPrefixMode: KeyPrefixMode;
  private readonly _levelsCache: LevelsManifestCache;
  private readonly _packStore: ObjectStoreLike | null;
  private readonly _blockCache?: SegmentBlockCache;
  /** Reads that reloaded `manifest.json` because a listed segment object was gone. */
  public manifestReloads = 0;

  constructor(
    r2: R2BucketLike,
    codec?: SegmentCodec,
    options?: EdgeSegmentReaderOptions,
  ) {
    this._r2 = r2;
    this._codec = codec;
    this._schemaVersion = Math.max(1, options?.schemaVersion ?? 1);
    this._migrations = toMigrationRegistry(options?.migrations);
    this._keyPrefixMode = options?.keyPrefixMode ?? "plain";
    this._levelsCache = options?.levelsCache ?? new MemoryLevelsManifestCache();
    // Pack reads only `get` and `list`, which `wrapR2Bucket` passes through for any bucket.
    this._packStore =
      options?.objectStore ??
      (typeof (r2 as { list?: unknown }).list === "function" ? wrapR2Bucket(r2) : null);
    this._blockCache = options?.blockCache;
  }

  /** Object key prefix of a workspace. */
  prefix(workspaceId: string): string {
    return workspaceStoragePrefix(workspaceId, undefined, this._keyPrefixMode);
  }

  private segmentKey(workspaceId: string, segmentId: string): string {
    return `${this.prefix(workspaceId)}/segments/${segmentId}.sbseg`;
  }

  /** The v2 manifest root, its resolved segments, and a flat view. */
  async readManifestResolved(
    workspaceId: string,
  ): Promise<{ manifest: ManifestV2; segments: ResolvedSegments; view: WorkspaceManifest } | null> {
    return readResolvedManifest(this._r2, this.prefix(workspaceId), { cache: this._levelsCache });
  }

  /**
   * Run a read against the current manifest. A compaction deletes the segments
   * it replaced right after its manifest swap, so a read holding the older
   * manifest can hit a missing object: the manifest is then reloaded once and
   * the read repeated (unless the reloaded manifest still lists the missing
   * segments, in which case they are simply gone and are skipped as before).
   */
  private async withManifest<T>(
    workspaceId: string,
    read: (manifest: WorkspaceManifest | null, r2: R2BucketLike) => Promise<T>,
  ): Promise<T> {
    const manifest = await this.readManifest(workspaceId);
    const missing: string[] = [];
    const tracking: R2BucketLike = {
      get: async (key, options) => {
        const obj = await this._r2.get(key, options);
        if (!obj && key.endsWith(".sbseg")) missing.push(key);
        return obj;
      },
      put: (key, value, options) => this._r2.put(key, value, options),
      delete: (key) => this._r2.delete(key),
    };
    const first = await read(manifest, tracking);
    if (missing.length === 0) return first;
    const reloaded = await this.readManifest(workspaceId);
    const live = new Set((reloaded?.segments ?? []).map((seg) => this.segmentKey(workspaceId, seg.id)));
    if (missing.every((key) => live.has(key))) return first;
    this.manifestReloads++;
    return read(reloaded, this._r2);
  }

  /**
   * Delta catch-up for a client behind the hot WAL, served from delta packs
   * without the owner: lists `packs/` after `afterSeq`, applies the
   * catch-up-vs-bootstrap byte cutoff, and range-reads only the pack blocks
   * after the cursor that `syncGroups` can see. `rebootstrapRequired: true`
   * when a bootstrap is cheaper, or packs do not reach back to the cursor (a
   * workspace consolidated before packs existed).
   */
  async readDeltaFromPacks(
    workspaceId: string,
    afterSeq: number,
    syncGroups: string[],
    options: PackDeltaOptions = {},
  ): Promise<ServerBatch> {
    return readDeltaFromPacksAt(
      {
        r2: this._r2,
        packStore: this._packStore,
        prefix: this.prefix(workspaceId),
        levelsCache: this._levelsCache,
        blockCache: this._blockCache,
      },
      afterSeq,
      syncGroups,
      options,
    );
  }

  private async getCodec(): Promise<SegmentCodec> {
    if (!this._codec) {
      this._codec = await resolveDefaultSegmentCodec();
    }
    return this._codec;
  }

  /** Flat (v1-shaped) view of the manifest, whichever format is stored. */
  async readManifest(workspaceId: string): Promise<WorkspaceManifest | null> {
    return (await this.readManifestResolved(workspaceId))?.view ?? null;
  }

  /** Segment blobs for a declarative query (see `loadDeclarativeSegmentBlobs`). */
  private async loadDeclarativeSegments(
    opts: DeclarativeReadOptions,
  ): Promise<{ blobs: Uint8Array[]; headSeq: number }> {
    const target = Math.max(1, opts.targetSchemaVersion ?? this._schemaVersion);
    const registry =
      opts.migrations !== undefined ? toMigrationRegistry(opts.migrations) : this._migrations;
    return this.withManifest(opts.workspaceId, async (manifest, r2) => {
      const blobs = await loadDeclarativeSegmentBlobs({
        r2,
        manifest,
        segmentKey: (id) => this.segmentKey(opts.workspaceId, id),
        schema: opts.schema,
        syncGroups: opts.syncGroups,
        targetSchemaVersion: target,
        migrations: registry,
        getCodec: () => this.getCodec(),
      });
      return { blobs, headSeq: manifest?.headSeq ?? 0 };
    });
  }

  private static headSeqWith(
    headSeq: number,
    hotRows: ReadonlyArray<{ row: RowState }>,
  ): number {
    return headSeqWithHotRows(headSeq, hotRows);
  }

  /** Declarative `QuerySpec` over R2 segments + hot rows, sync groups enforced in Rust. */
  async readDeclarativeQuery(
    opts: DeclarativeReadOptions,
  ): Promise<QueryResult & { headSeq: number }> {
    const hotRows = opts.hotRows ?? [];
    const { blobs, headSeq } = await this.loadDeclarativeSegments(opts);
    const result = await querySegmentsDeclarative(
      opts.schema,
      blobs,
      hotRows,
      opts.spec,
      opts.syncGroups,
    );
    return { ...result, headSeq: EdgeSegmentReader.headSeqWith(headSeq, hotRows) };
  }

  /** Grouped aggregate over R2 segments + hot rows, sync groups enforced in Rust. */
  async readDeclarativeAggregate(
    opts: DeclarativeReadOptions,
  ): Promise<AggregateResult & { headSeq: number }> {
    const hotRows = opts.hotRows ?? [];
    const { blobs, headSeq } = await this.loadDeclarativeSegments(opts);
    const result = await aggregateSegmentsDeclarative(
      opts.schema,
      blobs,
      hotRows,
      opts.spec,
      opts.syncGroups,
    );
    return { ...result, headSeq: EdgeSegmentReader.headSeqWith(headSeq, hotRows) };
  }

  /** `EXPLAIN` / `EXPLAIN ANALYZE` over R2 segments + hot rows, sync groups enforced in Rust. */
  async readDeclarativeExplain(
    opts: DeclarativeReadOptions & { analyze?: boolean },
  ): Promise<ExplainReport & { headSeq: number }> {
    const hotRows = opts.hotRows ?? [];
    const { blobs, headSeq } = await this.loadDeclarativeSegments(opts);
    const report = await explainSegmentsDeclarative(
      opts.schema,
      blobs,
      hotRows,
      opts.spec,
      opts.syncGroups,
      opts.analyze ?? false,
    );
    return { ...report, headSeq: EdgeSegmentReader.headSeqWith(headSeq, hotRows) };
  }

  /** Serve a filtered bootstrap snapshot directly from R2 segments. */
  async readBootstrap(
    workspaceId: string,
    syncGroups: string[],
    hotRows: Array<{ key: RowKey; row: RowState }> = [],
  ): Promise<{ rows: Array<{ key: RowKey; row: RowState }>; headSeq: number; schemaVersion: number }> {
    return this.withManifest(workspaceId, (manifest, r2) =>
      this.readBootstrapWith(manifest, r2, workspaceId, syncGroups, hotRows),
    );
  }

  private async readBootstrapWith(
    manifest: WorkspaceManifest | null,
    r2: R2BucketLike,
    workspaceId: string,
    syncGroups: string[],
    hotRows: Array<{ key: RowKey; row: RowState }>,
  ): Promise<{ rows: Array<{ key: RowKey; row: RowState }>; headSeq: number; schemaVersion: number }> {
    const codec = await this.getCodec();
    const allowed = new Set(syncGroups);
    const merged = new Map<string, { key: RowKey; row: RowState }>();

    if (manifest) {
      const ordered = [...manifest.segments].sort(
        (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
      );
      for (const seg of ordered) {
        const segVer = seg.schemaVersion ?? 1;
        const needsMigration =
          segVer < this._schemaVersion && this._migrations.canMigrate(segVer, this._schemaVersion);
        const mayRecomputeGroups =
          needsMigration && this._migrations.needsReindex(segVer, this._schemaVersion);

        if (isDedupOnlySegment(seg)) continue;
        // Safe to skip a segment only when no earlier rows are in `merged` yet;
        // once `merged` is non-empty, newer segments may tombstone or remove a row
        // from `allowed` syncGroups, so they must be merged before auth filtering.
        if (
          merged.size === 0 &&
          !mayRecomputeGroups &&
          seg.syncGroups.length > 0 &&
          !seg.syncGroups.some((g) => allowed.has(g))
        ) {
          continue;
        }
        const obj = await r2.get(this.segmentKey(workspaceId, seg.id));
        if (!obj) continue;
        const bytes = new Uint8Array(await obj.arrayBuffer());
        let rows = codec.readRows(bytes);
        if (needsMigration) {
          rows = this._migrations.migrateRows(rows, segVer, this._schemaVersion);
        }
        for (const item of rows) {
          const k = `${item.key.model}\x1f${item.key.id}`;
          const prev = merged.get(k);
          const itemAllowed =
            item.row.syncGroups.length === 0 ||
            item.row.syncGroups.some((g) => allowed.has(g));
          if (!prev && !itemAllowed) continue;
          merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row });
        }
      }
    }

    for (const item of hotRows) {
      const k = `${item.key.model}\x1f${item.key.id}`;
      const prev = merged.get(k);
      const itemAllowed =
        item.row.syncGroups.length === 0 ||
        item.row.syncGroups.some((g) => allowed.has(g));
      if (!prev && !itemAllowed) continue;
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row });
    }

    const rows = Array.from(merged.values()).filter(
      (r) =>
        !isRowDeleted(r.row) &&
        !isSystemModel(r.key.model) &&
        (r.row.syncGroups.length === 0 || r.row.syncGroups.some((g) => allowed.has(g))),
    );
    return { rows, headSeq: manifest?.headSeq ?? 0, schemaVersion: this._schemaVersion };
  }

  /** Serve an indexed partial slice (`model`, `indexName`, `keyValue`) from R2 segments. */
  async readPartial(params: {
    workspaceId: string;
    model: string;
    indexName: string;
    keyValue: string;
    syncGroups: string[];
    hotRows?: Array<{ key: RowKey; row: RowState }>;
  }): Promise<{ rows: Array<{ key: RowKey; row: RowState }>; firstSeq: number; schemaVersion: number }> {
    return this.withManifest(params.workspaceId, (manifest, r2) =>
      this.readPartialWith(manifest, r2, params),
    );
  }

  private async readPartialWith(
    manifest: WorkspaceManifest | null,
    r2: R2BucketLike,
    params: Parameters<EdgeSegmentReader["readPartial"]>[0],
  ): Promise<{ rows: Array<{ key: RowKey; row: RowState }>; firstSeq: number; schemaVersion: number }> {
    const codec = await this.getCodec();
    const allowed = new Set(params.syncGroups);
    const merged = new Map<string, { key: RowKey; row: RowState }>();

    if (manifest) {
      const ordered = [...manifest.segments].sort(
        (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
      );
      for (const seg of ordered) {
        if (isDedupOnlySegment(seg)) continue;
        const r2Key = this.segmentKey(params.workspaceId, seg.id);
        const segVer = seg.schemaVersion ?? 1;
        const needsMigration =
          segVer < this._schemaVersion && this._migrations.canMigrate(segVer, this._schemaVersion);

        let items: Array<{ key: RowKey; row: RowState }>;
        if (needsMigration) {
          // Outdated segment may have pre-migration field/model names or missing new posting lists:
          // migrate rows on the fly and evaluate the index predicate directly until compacted.
          const obj = await r2.get(r2Key);
          if (!obj) continue;
          const bytes = new Uint8Array(await obj.arrayBuffer());
          const migrated = this._migrations.migrateRows(
            codec.readRows(bytes),
            segVer,
            this._schemaVersion,
          );
          items = migrated.filter((item) =>
            matchesPartialPredicate(item, params.model, params.indexName, params.keyValue),
          );
        } else if (isRangeReadableCodec(codec)) {
          items = await codec.queryIndexRange(
            r2,
            r2Key,
            params.model,
            params.indexName,
            params.keyValue,
          );
        } else {
          const obj = await r2.get(r2Key);
          if (!obj) continue;
          const bytes = new Uint8Array(await obj.arrayBuffer());
          items = codec.queryIndex(
            bytes,
            params.model,
            params.indexName,
            params.keyValue,
          );
        }
        for (const item of items) {
          const k = `${item.key.model}\x1f${item.key.id}`;
          const prev = merged.get(k);
          const itemAllowed =
            item.row.syncGroups.length === 0 ||
            item.row.syncGroups.some((g) => allowed.has(g));
          if (!prev && !itemAllowed) continue;
          merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row });
        }
      }
    }

    for (const item of params.hotRows ?? []) {
      if (!matchesPartialPredicate(item, params.model, params.indexName, params.keyValue)) continue;
      const k = `${item.key.model}\x1f${item.key.id}`;
      const prev = merged.get(k);
      const itemAllowed =
        item.row.syncGroups.length === 0 ||
        item.row.syncGroups.some((g) => allowed.has(g));
      if (!prev && !itemAllowed) continue;
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row });
    }

    const rows = Array.from(merged.values()).filter(
      (r) =>
        !isRowDeleted(r.row) &&
        !isSystemModel(r.key.model) &&
        (r.row.syncGroups.length === 0 || r.row.syncGroups.some((g) => allowed.has(g))),
    );
    return { rows, firstSeq: manifest?.headSeq ?? 0, schemaVersion: this._schemaVersion };
  }

  /**
   * Serve a paginated server-side range, composite-prefix, or full-text query
   * directly off R2 `SBSEG001` posting indexes + hot rows.
   */
  async readQuery(params: {
    workspaceId: string;
    model: string;
    schema?: SchemaDescriptor;
    syncGroups: string[];
    hotRows?: Array<{ key: RowKey; row: RowState }>;
    /** Range / composite-prefix index query options. */
    indexName?: string;
    minKey?: string;
    maxKey?: string;
    prefix?: string;
    inclusiveMin?: boolean;
    inclusiveMax?: boolean;
    descending?: boolean;
    /** Full-text search query options (`fullText: true` field). */
    fullTextField?: string;
    searchQuery?: string;
    /** Opaque pagination cursor (last returned `sortKey\x1fid`). */
    cursor?: string;
    limit?: number;
  }): Promise<{
    rows: Array<{ key: RowKey; row: RowState }>;
    nextCursor: string | null;
    hasMore: boolean;
    headSeq: number;
    schemaVersion: number;
  }> {
    return this.withManifest(params.workspaceId, (manifest, r2) =>
      this.readQueryWith(manifest, r2, params),
    );
  }

  private async readQueryWith(
    manifest: WorkspaceManifest | null,
    r2: R2BucketLike,
    params: Parameters<EdgeSegmentReader["readQuery"]>[0],
  ): Promise<Awaited<ReturnType<EdgeSegmentReader["readQuery"]>>> {
    const codec = await this.getCodec();
    const allowed = new Set(params.syncGroups);
    const merged = new Map<string, { key: RowKey; row: RowState }>();

    const effectiveMin =
      params.prefix !== undefined ? params.prefix : params.minKey;
    const effectiveMax =
      params.prefix !== undefined ? `${params.prefix}\u{10ffff}` : params.maxKey;
    const incMin = params.inclusiveMin ?? true;
    const incMax = params.inclusiveMax ?? true;

    const addItem = (item: { key: RowKey; row: RowState }) => {
      if (item.key.model !== params.model) return;
      const k = `${item.key.model}\x1f${item.key.id}`;
      const prev = merged.get(k);
      const itemAllowed =
        item.row.syncGroups.length === 0 ||
        item.row.syncGroups.some((g) => allowed.has(g));
      if (!prev && !itemAllowed) return;
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row });
    };

    if (manifest) {
      const ordered = [...manifest.segments].sort(
        (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
      );
      for (const seg of ordered) {
        if (isDedupOnlySegment(seg)) continue;
        const r2Key = this.segmentKey(params.workspaceId, seg.id);
        const segVer = seg.schemaVersion ?? 1;
        const needsMigration =
          segVer < this._schemaVersion && this._migrations.canMigrate(segVer, this._schemaVersion);

        let items: Array<{ key: RowKey; row: RowState }>;
        if (!needsMigration && params.fullTextField && params.searchQuery && isRangeReadableCodec(codec) && codec.queryFullTextRange) {
          items = await codec.queryFullTextRange(
            r2,
            r2Key,
            params.model,
            params.fullTextField,
            params.searchQuery,
          );
        } else if (!needsMigration && params.indexName && isRangeReadableCodec(codec) && codec.queryIndexBoundsRange) {
          const hits = await codec.queryIndexBoundsRange(
            r2,
            r2Key,
            params.model,
            params.indexName,
            {
              minKey: effectiveMin,
              maxKey: effectiveMax,
              inclusiveMin: incMin,
              inclusiveMax: incMax,
              descending: params.descending,
            },
          );
          items = hits.map(({ key, row }) => ({ key, row }));
        } else {
          const obj = await r2.get(r2Key);
          if (!obj) continue;
          const bytes = new Uint8Array(await obj.arrayBuffer());
          items = codec.readRows(bytes);
          if (needsMigration) {
            items = this._migrations.migrateRows(items, segVer, this._schemaVersion);
          }
        }
        for (const item of items) addItem(item);
      }
    }

    for (const item of params.hotRows ?? []) {
      addItem(item);
    }

    // Re-verify live merged rows against exact query predicate so updated/deleted
    // hot rows never leak stale lower-segment matches.
    const live = Array.from(merged.values()).filter(
      (r) =>
        !isRowDeleted(r.row) &&
        !isSystemModel(r.key.model) &&
        (r.row.syncGroups.length === 0 || r.row.syncGroups.some((g) => allowed.has(g))),
    );

    const ftTokens =
      params.fullTextField && params.searchQuery
        ? tokenizeFullText(params.searchQuery)
        : null;

    const scored: Array<{ sortKey: string; key: RowKey; row: RowState }> = [];
    for (const item of live) {
      if (ftTokens !== null) {
        if (ftTokens.length === 0) continue;
        const fEntry = item.row.fields[params.fullTextField!];
        if (!fEntry || fEntry.kind !== "scalar" || typeof fEntry.value !== "string") continue;
        const rowToks = new Set(tokenizeFullText(fEntry.value));
        if (!ftTokens.every((t) => rowToks.has(t))) continue;
      }

      let sortKey = item.key.id;
      if (params.indexName) {
        const idxVal = extractIndexKeyFromRow(item.row, params.model, params.indexName, params.schema);
        if (idxVal === undefined) continue;
        if (effectiveMin !== undefined && (incMin ? idxVal < effectiveMin : idxVal <= effectiveMin)) {
          continue;
        }
        if (effectiveMax !== undefined && (incMax ? idxVal > effectiveMax : idxVal >= effectiveMax)) {
          continue;
        }
        sortKey = `${idxVal}\x1f${item.key.id}`;
      }
      scored.push({ sortKey, key: item.key, row: item.row });
    }

    const dir = params.descending ? -1 : 1;
    scored.sort((a, b) => (a.sortKey < b.sortKey ? -1 : a.sortKey > b.sortKey ? 1 : 0) * dir);

    const afterCursor = params.cursor
      ? scored.filter((item) =>
          params.descending ? item.sortKey < params.cursor! : item.sortKey > params.cursor!,
        )
      : scored;

    const limit = params.limit !== undefined && params.limit > 0 ? params.limit : afterCursor.length;
    const hasMore = afterCursor.length > limit;
    const page = afterCursor.slice(0, limit);
    const nextCursor = hasMore && page.length > 0 ? page[page.length - 1]!.sortKey : null;

    return {
      rows: page.map(({ key, row }) => ({ key, row })),
      nextCursor,
      hasMore,
      headSeq: manifest?.headSeq ?? 0,
      schemaVersion: this._schemaVersion,
    };
  }
}

function extractIndexKeyFromRow(
  row: RowState,
  modelName: string,
  indexName: string,
  schema?: SchemaDescriptor,
): string | undefined {
  const composite = schema?.models[modelName]?.indexes.find((i) => i.name === indexName);
  if (composite && composite.fields.length > 0) {
    const parts: string[] = [];
    for (const fname of composite.fields) {
      const entry = row.fields[fname];
      if (!entry || entry.kind !== "scalar" || entry.value === null || entry.value === undefined) {
        return undefined;
      }
      parts.push(typeof entry.value === "boolean" ? (entry.value ? "1" : "0") : String(entry.value));
    }
    return parts.join("\x1f");
  }
  const entry = row.fields[indexName];
  if (!entry || entry.kind !== "scalar" || entry.value === null || entry.value === undefined) {
    return undefined;
  }
  return typeof entry.value === "boolean" ? (entry.value ? "1" : "0") : String(entry.value);
}

function matchesPartialPredicate(
  item: { key: RowKey; row: RowState },
  model: string,
  indexName: string,
  keyValue: string,
): boolean {
  if (item.key.model !== model) return false;
  if (indexName === "id") return item.key.id === keyValue;
  const entry = item.row.fields[indexName];
  if (!entry || entry.kind !== "scalar" || entry.value === null || entry.value === undefined) {
    return false;
  }
  if (typeof entry.value === "boolean") {
    return (entry.value ? "1" : "0") === keyValue || String(entry.value) === keyValue;
  }
  return String(entry.value) === keyValue;
}


