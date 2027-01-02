import {
  type AggregateResult,
  type CommittedEvent,
  type ServerBatch,
  type DeclarativeMigration,
  type ExplainReport,
  type FilterExpr,
  type MigrationRegistry,
  type QueryCursor,
  type QueryResult,
  type QuerySpec,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type SchemaMigration,
  type WireAggregateResult,
  type WireQueryResult,
  encodeWire,
  fromWireAggregateResult,
  fromWireExplainReport,
  fromWireQueryResult,
  indexKeyFields,
  isRowDeleted,
  toMigrationRegistry,
} from "@syncbase/client";
import { mergeRowStates } from "./row-merge.ts";
import { chainSegments } from "./leveled-compaction.ts";
import {
  type R2BucketLike,
  type SegmentCodec,
  type SegmentMeta,
  type WorkspaceManifest,
} from "./bindings.ts";
import { EdgeIndexCaches, runEdgeQuery } from "./edge-query.ts";
import {
  type LevelsManifestCache,
  type ManifestV2,
  MemoryLevelsManifestCache,
  type ResolvedManifest,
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
import { decodeDedupRow, isDedupOnlySegment, isSystemModel, rowKeyBounds, segmentFooterLoc } from "./row-source.ts";
import type { RangeReadStats, SyncbaseIndexWasm, TailSnapshot } from "./search-index.ts";
import type { WorkspaceSequencer } from "./sequencer.ts";
import { DeclarativeQueryError, SegmentObjectMissingError, cmpRowKeysBytewise, isRangeReadableCodec, resolveDefaultSegmentCodec } from "./wasm-codec.ts";

/** What a streamed bootstrap reads of a file at once: more is fewer requests, and is in memory for every level. */
const BOOTSTRAP_READ_AHEAD_BYTES = 1024 * 1024;

/** A JSON HTTP response body: `JSON.stringify` with each `Uint8Array` as `{ __u8: [...] }`. */
export function responseJson(payload: unknown): string {
  return JSON.stringify(payload, (_k, v) => (v instanceof Uint8Array ? { __u8: Array.from(v) } : v));
}

/**
 * Where the edge reader gets the owner's unflushed rows: `readTail(model)` of
 * the sequencer (keyed by partition id). `fresh`: the previous snapshot was
 * older than the manifest; a memoizing source must not return it again.
 */
export type TailSource = (
  model: string,
  partitionIds: string[],
  fresh?: boolean,
) => Promise<Record<string, TailSnapshot>> | Record<string, TailSnapshot>;

/** Inputs shared by the `EdgeSegmentReader.readDeclarative*` methods. */
export interface DeclarativeReadOptions {
  workspaceId: string;
  schema: SchemaDescriptor;
  spec: QuerySpec;
  /** Caller's authorized sync groups, always enforced by the engine's executor. */
  syncGroups: readonly string[] | undefined;
  /** The owner's unflushed rows (`WorkspaceSequencer.readTail`); none: the answer is as of the manifest. */
  tail?: TailSource;
  /** The owner's root in memory (`WorkspaceSequencer.currentResolvedManifest`), read instead of `manifest.json`. */
  manifest?: () => ResolvedManifest | null;
  /** Bytes and requests read, for tests and benchmarks. */
  stats?: RangeReadStats;
}

/** Inputs of `readPartial`: the rows of one key of one index, paged by cursor. */
export interface PartialReadOptions {
  workspaceId: string;
  model: string;
  /** A field, a declared index, or `"id"`. */
  indexName: string;
  keyValue: string;
  syncGroups: readonly string[] | undefined;
  tail?: TailSource;
  manifest?: () => ResolvedManifest | null;
  /** Server schema: types the index value and runs the query. */
  schema: SchemaDescriptor;
  /** Page size (default: every row). */
  limit?: number;
  /** `nextCursor` of the previous page. */
  cursor?: QueryCursor;
  stats?: RangeReadStats;
}

export interface PartialReadResult {
  rows: Array<{ key: RowKey; row: RowState }>;
  firstSeq: number;
  schemaVersion: number;
  /** Present when more rows follow. */
  nextCursor?: QueryCursor;
}

/**
 * The `QuerySpec` of a partial load: `indexName = keyValue` as an `eq`
 * (an `and` of `eq`s for a compound index, `\x1f`-joined values typed by
 * field), ordered by `_id`.
 */
export function partialQuerySpec(
  schema: SchemaDescriptor,
  model: string,
  indexName: string,
  keyValue: string,
): QuerySpec {
  let filter: FilterExpr;
  if (indexName === "id" || indexName === "_id") {
    filter = { type: "eq", field: "_id", value: keyValue };
  } else {
    const clauses: FilterExpr[] = indexKeyFields(schema, model, indexName, keyValue).map(([field, value]) => ({ type: "eq", field, value }));
    filter = clauses.length === 1 ? clauses[0]! : { type: "and", clauses };
  }
  return { model, filter, sort: [{ field: "_id", direction: "asc" }] };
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
      // The engine's merge keeps every row: rebuild without the expired dedup rows.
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
    footer: segmentFooterLoc(outBytes),
  };

  const removeIds = manifest.segments.map((s) => s.id);
  await params.sequencer.commitCompaction({
    expectedGeneration: manifest.generation,
    removeIds,
    addSegments: [newMeta],
    tombstoneWatermark: watermark,
    schemaVersion: targetSchemaVersion,
  });

  // `commitCompaction` deletes the superseded segments (after the sequencer's
  // `checkpointLifetimeMs`, so readers of the previous manifest still find them).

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

export interface EdgeSegmentReaderOptions {
  storagePrefix?: string;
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
  /**
   * Caches of immutable index and segment footers, index levels objects and
   * byte ranges for queries; share one per isolate (default: one per reader).
   */
  indexCaches?: EdgeIndexCaches;
}

/** Options of `EdgeSegmentReader.readDeltaFromPacks`. */
export interface PackDeltaOptions {
  /**
   * The owner's hot delta after `flushedSeq` (its `readDelta(flushedSeq, syncGroups)`),
   * appended to the pack events. Without it the result ends at `flushedSeq`.
   */
  hotTail?: (flushedSeq: number, remaining?: number) => Promise<ServerBatch> | ServerBatch;
  subscriptions?: number[];
  through?: import("@syncbase/client").SyncHead;
  /** Hot WAL bytes, counted against the catch-up cutoff (default 0). */
  walBytes?: number;
  /** Catch-up cutoff factor (default 1.0, see `shouldCatchUpFromPacks`). */
  factor?: number;
  limit?: number;
}

/** Where `readDeltaFromPacksAt` reads one workspace partition's manifest and packs. */
export interface PackDeltaContext {
  r2: R2BucketLike;
  partitionId?: string;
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
  syncGroups: string[] | undefined,
  options: PackDeltaOptions = {},
): Promise<ServerBatch> {
  const resolved = await readResolvedManifest(ctx.r2, ctx.prefix, { cache: ctx.levelsCache });
  const flushedSeq = Math.min(resolved?.manifest.flushedSeq ?? 0, options.through?.headSeq ?? Infinity);
  const rebootstrap = (headSeq: number): ServerBatch => ({
    events: [],
    rejected: [],
    headSeq,
    rebootstrapRequired: true,
    hasMore: false,
  });

  let fold = new DeltaFold(syncGroups, afterSeq, options);
  if (afterSeq < flushedSeq) {
    if (!ctx.packStore || !resolved) return rebootstrap(flushedSeq);
    const caughtUp = await catchUpFromPacks(ctx.packStore, ctx.prefix, {
      limit: options.limit, subscriptions: options.subscriptions,
      afterSeq,
      flushedSeq,
      syncGroups,
      walBytes: options.walBytes ?? 0,
      visibleSegmentBytes: syncGroups ? visibleSegmentBytes(resolved.segments.all, syncGroups) : Infinity,
      factor: options.factor,
      cache: ctx.blockCache,
    });
    if (caughtUp.status !== "ok") return rebootstrap(flushedSeq);
    fold = caughtUp.fold;
  }

  let headSeq = Math.max(flushedSeq, fold.lastSeq);
  const events: CommittedEvent[] = fold.events;
  const evicted = new Map(fold.evictions(ctx.partitionId).map((k) => [`${k.model}\x1f${k.id}`, k]));
  let hasMore = fold.full && fold.lastSeq < headSeq;
  if (hasMore) headSeq = fold.lastSeq;
  if (!hasMore && options.hotTail && headSeq < (options.through?.headSeq ?? Infinity)) {
    const remaining = options.limit ? options.limit - events.length : undefined;
    const tail = await options.hotTail(headSeq, remaining === 0 ? 1 : remaining);
    if (tail.rebootstrapRequired) return rebootstrap(tail.headSeq);
    // A callback may ignore the budget. Never slice an already-folded eviction set.
    if (remaining === 0) {
      hasMore = tail.headSeq > headSeq;
    } else if (remaining !== undefined && tail.events.length > remaining && tail.evictedKeys?.length) {
      if (!events.length) return rebootstrap(tail.headSeq);
      hasMore = true;
    } else {
      for (const ev of tail.events) {
        if (ev.seq <= headSeq) continue;
        if (fold.full) { hasMore = true; break; }
        events.push(ev);
        headSeq = ev.seq;
        for (const op of ev.op.op === "batch" ? ev.op.ops : [ev.op]) evicted.delete(`${op.model}\x1f${op.id}`);
      }
      if (!hasMore) {
        for (const k of tail.evictedKeys ?? []) evicted.set(`${k.model}\x1f${k.id}`, k);
        headSeq = Math.max(headSeq, tail.headSeq);
        hasMore = !!tail.hasMore;
      }
    }
  }
  const evictedKeys = Array.from(evicted.values());
  return {
    events,
    rejected: [],
    headSeq,
    rebootstrapRequired: false,
    hasMore,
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
  private readonly _indexCaches: EdgeIndexCaches;
  /** Reads that reloaded `manifest.json` because a listed segment object was gone. */
  public manifestReloads = 0;

  constructor(
    r2: R2BucketLike,
    codec?: SegmentCodec,
    private readonly options?: EdgeSegmentReaderOptions,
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
    this._indexCaches = options?.indexCaches ?? new EdgeIndexCaches({ levels: this._levelsCache });
  }

  /** Object key prefix of a workspace. */
  prefix(workspaceId: string): string {
    return this.options?.storagePrefix ?? workspaceStoragePrefix(workspaceId, undefined, this._keyPrefixMode);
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

  /** The search index exports of the bundle (the WASM codec's). */
  private async indexWasm(): Promise<SyncbaseIndexWasm> {
    const codec = await this.getCodec();
    const wasm = (codec as { searchIndex?: SyncbaseIndexWasm }).searchIndex;
    if (!wasm) throw new Error("EdgeSegmentReader: queries need the WASM segment codec (search index)");
    return wasm;
  }

  private async run(
    opts: Pick<DeclarativeReadOptions, "workspaceId" | "schema" | "spec" | "syncGroups" | "tail" | "manifest" | "stats">,
    kind: "query" | "aggregate" | "count",
    explain?: "dry" | "analyze",
    client?: "json" | "wire",
  ) {
    const tail = opts.tail;
    const out = await runEdgeQuery({
      wasm: await this.indexWasm(),
      r2: this._r2,
      schema: opts.schema,
      schemaVersion: this._schemaVersion,
      kind,
      spec: opts.spec,
      syncGroups: opts.syncGroups,
      partitions: [{ id: "", prefix: this.prefix(opts.workspaceId) }],
      readTail: async (ids, fresh) => (tail ? await tail(opts.spec.model, ids, fresh) : {}),
      ...(opts.manifest ? { manifest: opts.manifest } : {}),
      caches: this._indexCaches,
      ...(client === "json" ? { clientJson: true } : client === "wire" ? { clientWire: true } : {}),
      ...(explain ? { explain } : {}),
      ...(opts.stats ? { stats: opts.stats } : {}),
    });
    this.manifestReloads += out.restarts;
    return out;
  }

  /** Declarative `QuerySpec` over range reads of the index and segments plus the tail. */
  async readDeclarativeQuery(opts: DeclarativeReadOptions): Promise<QueryResult & { headSeq: number }> {
    const out = await this.run(opts, "query");
    return { ...fromWireQueryResult(JSON.parse(out.json!) as WireQueryResult), headSeq: out.headSeq };
  }

  /** Grouped aggregate over range reads plus the tail. */
  async readDeclarativeAggregate(opts: DeclarativeReadOptions): Promise<AggregateResult & { headSeq: number }> {
    if (!opts.spec.aggregate) {
      throw new DeclarativeQueryError("invalid query: aggregate requires spec.aggregate", true);
    }
    const out = await this.run(opts, "aggregate");
    return { ...fromWireAggregateResult(JSON.parse(out.json!) as WireAggregateResult), headSeq: out.headSeq };
  }

  /**
   * `readDeclarativeQuery` as the JSON text of its HTTP response (`responseJson` of it),
   * written by the engine without the wire result and the objects in between.
   */
  async readDeclarativeQueryJson(opts: DeclarativeReadOptions): Promise<string> {
    const out = await this.run(opts, "query", undefined, "json");
    if (out.client) return out.json!;
    return responseJson({ ...fromWireQueryResult(JSON.parse(out.json!) as WireQueryResult), headSeq: out.headSeq });
  }

  /** `readDeclarativeAggregate` as the JSON text of its HTTP response (`responseJson` of it). */
  async readDeclarativeAggregateJson(opts: DeclarativeReadOptions): Promise<string> {
    if (!opts.spec.aggregate) {
      throw new DeclarativeQueryError("invalid query: aggregate requires spec.aggregate", true);
    }
    const out = await this.run(opts, "aggregate", undefined, "json");
    if (out.client) return out.json!;
    return responseJson({ ...fromWireAggregateResult(JSON.parse(out.json!) as WireAggregateResult), headSeq: out.headSeq });
  }

  /**
   * `readDeclarativeQuery` as the `SBW1` body of its HTTP response (`encodeWire` of it), written
   * by the engine without the wire result and the objects in between.
   */
  async readDeclarativeQueryWire(opts: DeclarativeReadOptions): Promise<Uint8Array<ArrayBuffer>> {
    const out = await this.run(opts, "query", undefined, "wire");
    if (out.wire) return out.wire;
    return encodeWire({ ...fromWireQueryResult(JSON.parse(out.json!) as WireQueryResult), headSeq: out.headSeq });
  }

  /** `readDeclarativeAggregate` as the `SBW1` body of its HTTP response (`encodeWire` of it). */
  async readDeclarativeAggregateWire(opts: DeclarativeReadOptions): Promise<Uint8Array<ArrayBuffer>> {
    if (!opts.spec.aggregate) {
      throw new DeclarativeQueryError("invalid query: aggregate requires spec.aggregate", true);
    }
    const out = await this.run(opts, "aggregate", undefined, "wire");
    if (out.wire) return out.wire;
    return encodeWire({ ...fromWireAggregateResult(JSON.parse(out.json!) as WireAggregateResult), headSeq: out.headSeq });
  }

  /** `EXPLAIN` (dry) or `EXPLAIN ANALYZE` (runs it; real I/O counters). */
  async readDeclarativeExplain(
    opts: DeclarativeReadOptions & { analyze?: boolean },
  ): Promise<ExplainReport & { headSeq: number }> {
    const out = await this.run(opts, opts.spec.aggregate ? "aggregate" : "query", opts.analyze ? "analyze" : "dry");
    return { ...fromWireExplainReport(out.explain as unknown as ExplainReport), headSeq: out.headSeq };
  }

  /** Rows of one index key (`/sync/partial`), through the index, paged by cursor. */
  async readPartial(params: PartialReadOptions): Promise<PartialReadResult> {
    const spec: QuerySpec = {
      ...partialQuerySpec(params.schema, params.model, params.indexName, params.keyValue),
      ...(params.limit !== undefined ? { limit: params.limit } : {}),
      ...(params.cursor ? { after: params.cursor } : {}),
    };
    const result = await this.readDeclarativeQuery({
      workspaceId: params.workspaceId,
      schema: params.schema,
      spec,
      syncGroups: params.syncGroups,
      ...(params.tail ? { tail: params.tail } : {}),
      ...(params.manifest ? { manifest: params.manifest } : {}),
      ...(params.stats ? { stats: params.stats } : {}),
    });
    return partialResult(params.model, result, this._schemaVersion);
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

  async readScopeBootstrap(workspaceId: string, hotRows: Array<{ key: RowKey; row: RowState }>, groups: string[]) {
    return this.withManifest(workspaceId, async (manifest, r2) => {
      const result = await this.readBootstrapWith(manifest, r2, workspaceId, undefined, hotRows);
      for (const { row } of hotRows) result.headSeq = Math.max(result.headSeq, row.updatedSeq);
      for (const r of result.rows) r.row = { ...r.row, syncGroups: groups };
      return result;
    });
  }

  /**
   * `readScopeBootstrap` a batch of rows at a time, in key order, so a large scope is never in memory
   * whole. It merges one open file per chain of disjoint segments, each read `BOOTSTRAP_READ_AHEAD_BYTES`
   * at a time. Rows of segments of an older schema are migrated as they are read. Those of a renamed model
   * are in the order of its old name, so they are read as if they were a file of their own. `null` when that
   * can't be done and the scope has to be read at once: with a codec that can't read ranges, or segments whose
   * migration may give rows other ids (`MigrationRegistry.keyChanges`).
   */
  async streamScopeBootstrap(workspaceId: string, hotRows: Array<{ key: RowKey; row: RowState }>, groups: string[]): Promise<{
    headSeq: number; schemaVersion: number; rows: AsyncGenerator<Array<{ key: RowKey; row: RowState }>>;
  } | null> {
    type Item = { key: RowKey; row: RowState };
    interface Chain { next: () => Promise<IteratorResult<Item[]>>; close: () => Promise<unknown>; block: Item[]; at: number }
    const codec = await this.getCodec();
    if (!isRangeReadableCodec(codec) || !codec.streamRowsRange) return null;
    const read = codec.streamRowsRange.bind(codec), r2 = this._r2, keyOf = (id: string) => this.segmentKey(workspaceId, id);
    const versionOf = (seg: SegmentMeta) => seg.schemaVersion ?? 1;
    /** Goes to the next block when this one is done. False at the end. */
    const fill = async (c: Chain): Promise<boolean> => {
      while (c.at >= c.block.length) {
        const { done, value } = await c.next();
        if (done) return false;
        c.block = value; c.at = 0;
      }
      return true;
    };
    const open = async (manifest: WorkspaceManifest | null): Promise<Chain[] | null> => {
      const segments = (manifest?.segments ?? []).filter((seg) => !isDedupOnlySegment(seg));
      /** Of each older version there are migrations for: the models it renames or drops. */
      const older = new Map<number, Map<string, string | null>>();
      for (const version of new Set(segments.map(versionOf))) {
        if (version >= this._schemaVersion || !this._migrations.canMigrate(version, this._schemaVersion)) continue;
        const { moved } = this._migrations.keyChanges(version, this._schemaVersion);
        if (!moved) return null;
        older.set(version, moved);
      }
      const migrations = this._migrations, target = this._schemaVersion;
      /** The rows of `files` as they are now: of the models that keep their name, or of `renamed` alone. */
      async function* rowsOf(files: SegmentMeta[], renamed?: string): AsyncGenerator<Item[]> {
        for (const seg of files) {
          const version = versionOf(seg), moved = older.get(version);
          const has = (model: string) => renamed === undefined ? !moved?.has(model) : model === renamed;
          const wanted = (a: RowKey, b: RowKey) => renamed === undefined ? a.model !== b.model || has(a.model)
            : cmpRowKeysBytewise({ model: a.model, id: "" }, { model: renamed, id: "" }) <= 0 && cmpRowKeysBytewise({ model: renamed, id: "" }, { model: b.model, id: "" }) <= 0;
          for await (const block of read(r2, keyOf(seg.id), undefined, BOOTSTRAP_READ_AHEAD_BYTES, "compactor", wanted)) {
            yield moved ? migrations.migrateRows(block.filter((r) => has(r.key.model)), version, target) : block;
          }
        }
      }
      const byLevel = new Map<number, SegmentMeta[]>();
      for (const seg of segments) byLevel.set(seg.level, [...(byLevel.get(seg.level) ?? []), seg]);
      const chains = [...byLevel.keys()].sort((a, b) => b - a).flatMap((level) => chainSegments(byLevel.get(level)!)).flatMap((files) => [
        rowsOf(files),
        ...[...older].flatMap(([version, moved]) => {
          const old = files.filter((seg) => versionOf(seg) === version);
          return old.length ? [...moved].flatMap(([model, now]) => now === null ? [] : [rowsOf(old, model)]) : [];
        }),
      ]).map((blocks): Chain => ({ next: () => blocks.next(), close: () => blocks.return(undefined), block: [], at: 0 }));
      const hot = [...hotRows].sort((a, b) => cmpRowKeysBytewise(a.key, b.key));
      chains.push({ next: async () => ({ done: true, value: undefined }), close: async () => {}, block: hot, at: 0 });
      const more = await Promise.all(chains.map(fill));
      return chains.filter((_, i) => more[i]);
    };
    let manifest = await this.readManifest(workspaceId), chains: Chain[] | null;
    try { chains = await open(manifest); } catch (err) {
      // Merged into another file since the manifest was read.
      if (!(err instanceof SegmentObjectMissingError)) throw err;
      this.manifestReloads++;
      manifest = await this.readManifest(workspaceId);
      chains = await open(manifest);
    }
    if (!chains) return null;
    let left = chains;
    async function* rows(): AsyncGenerator<Item[]> {
      try {
        let batch: Item[] = [];
        while (left.length) {
          let key = left[0]!.block[left[0]!.at]!.key;
          for (const c of left) { const k = c.block[c.at]!.key; if (cmpRowKeysBytewise(k, key) < 0) key = k; }
          let row: RowState | undefined, ended = false;
          for (const c of left) {
            // A file of before keys were unique in it can have one twice.
            while (c.at < c.block.length && cmpRowKeysBytewise(c.block[c.at]!.key, key) === 0) {
              const version = c.block[c.at++]!.row;
              row = row ? mergeRowStates(row, version) : version;
              if (c.at < c.block.length) continue;
              if (batch.length) { yield batch; batch = []; }
              if (!await fill(c)) { ended = true; break; }
            }
          }
          if (ended) left = left.filter((c) => c.at < c.block.length);
          if (row && !isRowDeleted(row) && !isSystemModel(key.model)) batch.push({ key, row: { ...row, syncGroups: groups } });
        }
        if (batch.length) yield batch;
      } finally { await Promise.all(chains!.map((c) => c.close().catch(() => {}))); }
    }
    const headSeq = hotRows.reduce((most, { row }) => Math.max(most, row.updatedSeq), manifest?.headSeq ?? 0);
    return { headSeq, schemaVersion: this._schemaVersion, rows: rows() };
  }

  private async readBootstrapWith(
    manifest: WorkspaceManifest | null,
    r2: R2BucketLike,
    workspaceId: string,
    syncGroups: string[] | undefined,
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
          syncGroups && merged.size === 0 &&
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
            !syncGroups || item.row.syncGroups.length === 0 ||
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
        !syncGroups || item.row.syncGroups.length === 0 ||
        item.row.syncGroups.some((g) => allowed.has(g));
      if (!prev && !itemAllowed) continue;
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row });
    }

    const rows = Array.from(merged.values()).filter(
      (r) =>
        !isRowDeleted(r.row) &&
        !isSystemModel(r.key.model) &&
        (!syncGroups || r.row.syncGroups.length === 0 || r.row.syncGroups.some((g) => allowed.has(g))),
    );
    return { rows, headSeq: manifest?.headSeq ?? 0, schemaVersion: this._schemaVersion };
  }
}

/** A partial load's rows (full rows; hits carry them) and cursor. */
export function partialResult(
  model: string,
  result: QueryResult & { headSeq: number },
  schemaVersion: number,
): PartialReadResult {
  return {
    rows: result.hits.map((h) => ({ key: { model, id: h.id }, row: h.row! })),
    firstSeq: result.headSeq,
    schemaVersion,
    ...(result.nextCursor ? { nextCursor: result.nextCursor } : {}),
  };
}
