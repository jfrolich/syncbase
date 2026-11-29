import {
  type DeclarativeMigration,
  type MigrationRegistry,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type SchemaMigration,
  toMigrationRegistry,
} from "@syncbase/client";
import {
  JsonFallbackSegmentCodec,
  type R2BucketLike,
  type SegmentCodec,
  type SegmentMeta,
  type WorkspaceManifest,
} from "./bindings.ts";
import type { WorkspaceSequencer } from "./sequencer.ts";
import { isRangeReadableCodec } from "./wasm-codec.ts";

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
}): Promise<SegmentMeta | null> {
  const codec = params.codec ?? JsonFallbackSegmentCodec;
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
    const compactedRows = codec.readRows(outBytes);
    rowCount = compactedRows.length;
    for (const item of compactedRows) {
      if (item.row.updatedSeq < minSeq) minSeq = item.row.updatedSeq;
      if (item.row.updatedSeq > maxSeq) maxSeq = item.row.updatedSeq;
      for (const g of item.row.syncGroups) syncGroups.add(g);
    }
  } else {
    // Merge segments oldest-to-newest, upgrading any outdated segment rows first
    // so renamed models/fields merge cleanly and get fresh posting indexes.
    const ordered = [...manifest.segments].sort(
      (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
    );
    const merged = new Map<string, { key: RowKey; row: RowState }>();

    for (const seg of ordered) {
      const obj = await params.r2.get(params.sequencer.segmentR2Key(seg.id));
      if (!obj) continue;
      const bytes = new Uint8Array(await obj.arrayBuffer());
      let rows = codec.readRows(bytes);
      const segVer = seg.schemaVersion ?? 1;
      if (segVer < targetSchemaVersion) {
        rows = registry.migrateRows(rows, segVer, targetSchemaVersion);
      }
      for (const { key, row } of rows) {
        const k = `${key.model}\x1f${key.id}`;
        const existing = merged.get(k);
        if (!existing) {
          merged.set(k, { key, row });
        } else {
          merged.set(k, { key, row: mergeRowStates(existing.row, row) });
        }
      }
    }

    const liveRows: Array<{ key: RowKey; row: RowState }> = [];
    for (const item of merged.values()) {
      if (item.row.deletedAt !== null && item.row.deletedAt <= watermark) {
        continue;
      }
      liveRows.push(item);
      if (item.row.updatedSeq < minSeq) minSeq = item.row.updatedSeq;
      if (item.row.updatedSeq > maxSeq) maxSeq = item.row.updatedSeq;
      for (const g of item.row.syncGroups) syncGroups.add(g);
    }

    liveRows.sort(
      (a, b) => a.key.model.localeCompare(b.key.model) || a.key.id.localeCompare(b.key.id),
    );
    rowCount = liveRows.length;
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
    syncGroups: Array.from(syncGroups),
    schemaVersion: targetSchemaVersion,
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

export interface EdgeSegmentReaderOptions {
  /** Authoritative server schema version; older R2 segments are migrated on read. */
  schemaVersion?: number;
  /** Forward schema migrations applied on read for outdated segments prior to compaction. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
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
  private readonly _codec: SegmentCodec;
  private readonly _schemaVersion: number;
  private readonly _migrations: MigrationRegistry;

  constructor(
    r2: R2BucketLike,
    codec: SegmentCodec = JsonFallbackSegmentCodec,
    options?: EdgeSegmentReaderOptions,
  ) {
    this._r2 = r2;
    this._codec = codec;
    this._schemaVersion = Math.max(1, options?.schemaVersion ?? 1);
    this._migrations = toMigrationRegistry(options?.migrations);
  }

  async readManifest(workspaceId: string): Promise<WorkspaceManifest | null> {
    const obj = await this._r2.get(`workspaces/${workspaceId}/manifest.json`);
    if (!obj) return null;
    return JSON.parse(await obj.text()) as WorkspaceManifest;
  }

  /** Serve a filtered bootstrap snapshot directly from R2 segments. */
  async readBootstrap(
    workspaceId: string,
    syncGroups: string[],
    hotRows: Array<{ key: RowKey; row: RowState }> = [],
  ): Promise<{ rows: Array<{ key: RowKey; row: RowState }>; headSeq: number; schemaVersion: number }> {
    const allowed = new Set(syncGroups);
    const manifest = await this.readManifest(workspaceId);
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

        if (
          !mayRecomputeGroups &&
          seg.syncGroups.length > 0 &&
          !seg.syncGroups.some((g) => allowed.has(g))
        ) {
          continue;
        }
        const obj = await this._r2.get(
          `workspaces/${workspaceId}/segments/${seg.id}.sbseg`,
        );
        if (!obj) continue;
        const bytes = new Uint8Array(await obj.arrayBuffer());
        let rows = this._codec.readRows(bytes);
        if (needsMigration) {
          rows = this._migrations.migrateRows(rows, segVer, this._schemaVersion);
        }
        for (const item of rows) {
          if (
            item.row.syncGroups.length > 0 &&
            !item.row.syncGroups.some((g) => allowed.has(g))
          ) {
            continue;
          }
          const k = `${item.key.model}\x1f${item.key.id}`;
          const prev = merged.get(k);
          merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item);
        }
      }
    }

    for (const item of hotRows) {
      if (
        item.row.syncGroups.length > 0 &&
        !item.row.syncGroups.some((g) => allowed.has(g))
      ) {
        continue;
      }
      const k = `${item.key.model}\x1f${item.key.id}`;
      const prev = merged.get(k);
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item);
    }

    const rows = Array.from(merged.values()).filter((r) => r.row.deletedAt === null);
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
    const allowed = new Set(params.syncGroups);
    const manifest = await this.readManifest(params.workspaceId);
    const merged = new Map<string, { key: RowKey; row: RowState }>();

    if (manifest) {
      const ordered = [...manifest.segments].sort(
        (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
      );
      for (const seg of ordered) {
        const r2Key = `workspaces/${params.workspaceId}/segments/${seg.id}.sbseg`;
        const segVer = seg.schemaVersion ?? 1;
        const needsMigration =
          segVer < this._schemaVersion && this._migrations.canMigrate(segVer, this._schemaVersion);

        let items: Array<{ key: RowKey; row: RowState }>;
        if (needsMigration) {
          // Outdated segment may have pre-migration field/model names or missing new posting lists:
          // migrate rows on the fly and evaluate the index predicate directly until compacted.
          const obj = await this._r2.get(r2Key);
          if (!obj) continue;
          const bytes = new Uint8Array(await obj.arrayBuffer());
          const migrated = this._migrations.migrateRows(
            this._codec.readRows(bytes),
            segVer,
            this._schemaVersion,
          );
          items = migrated.filter((item) =>
            matchesPartialPredicate(item, params.model, params.indexName, params.keyValue),
          );
        } else if (isRangeReadableCodec(this._codec)) {
          items = await this._codec.queryIndexRange(
            this._r2,
            r2Key,
            params.model,
            params.indexName,
            params.keyValue,
          );
        } else {
          const obj = await this._r2.get(r2Key);
          if (!obj) continue;
          const bytes = new Uint8Array(await obj.arrayBuffer());
          items = this._codec.queryIndex(
            bytes,
            params.model,
            params.indexName,
            params.keyValue,
          );
        }
        for (const item of items) {
          if (
            item.row.syncGroups.length > 0 &&
            !item.row.syncGroups.some((g) => allowed.has(g))
          ) {
            continue;
          }
          const k = `${item.key.model}\x1f${item.key.id}`;
          const prev = merged.get(k);
          merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item);
        }
      }
    }

    for (const item of params.hotRows ?? []) {
      if (!matchesPartialPredicate(item, params.model, params.indexName, params.keyValue)) continue;
      if (
        item.row.syncGroups.length > 0 &&
        !item.row.syncGroups.some((g) => allowed.has(g))
      ) {
        continue;
      }
      const k = `${item.key.model}\x1f${item.key.id}`;
      const prev = merged.get(k);
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item);
    }

    const rows = Array.from(merged.values()).filter((r) => r.row.deletedAt === null);
    return { rows, firstSeq: manifest?.headSeq ?? 0, schemaVersion: this._schemaVersion };
  }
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

function mergeRowStates(a: RowState, b: RowState): RowState {
  const bNewer = b.updatedSeq >= a.updatedSeq;
  const fields: RowState["fields"] = { ...a.fields };
  for (const [k, bEntry] of Object.entries(b.fields)) {
    const aEntry = fields[k];
    if (!aEntry) {
      fields[k] = bEntry;
    } else if (aEntry.kind === "crdt" && bEntry.kind === "crdt") {
      const updates = [...aEntry.value.updates, ...bEntry.value.updates].sort(
        (x, y) => x.seq - y.seq,
      );
      fields[k] = {
        seq: Math.max(aEntry.seq, bEntry.seq),
        kind: "crdt",
        value: {
          checkpoint:
            bEntry.value.checkpoint.length > 0
              ? bEntry.value.checkpoint
              : aEntry.value.checkpoint,
          updates,
        },
      };
    } else if (bEntry.seq >= aEntry.seq) {
      fields[k] = bEntry;
    }
  }
  const deletedAt =
    a.deletedAt === null
      ? b.deletedAt
      : b.deletedAt === null
        ? a.deletedAt
        : Math.max(a.deletedAt, b.deletedAt);
  return {
    fields,
    deletedAt,
    syncGroups:
      (b.syncGroups.length > 0 && bNewer) || a.syncGroups.length === 0
        ? [...b.syncGroups]
        : [...a.syncGroups],
    updatedSeq: Math.max(a.updatedSeq, b.updatedSeq),
  };
}
