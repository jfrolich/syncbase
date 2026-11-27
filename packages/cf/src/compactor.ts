import type { RowKey, RowState, SchemaDescriptor } from "@syncbase/client";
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
 * Out-of-band R2 segment compactor.
 *
 * Reads L0/L1 immutable segments from R2, merges per-field LWW entries and CRDT
 * update lists into a single compacted level-1 segment, writes it to R2, and
 * atomically swaps the manifest on the Sequencer DO (never blocking writes!).
 */
export async function compactWorkspaceR2(params: {
  workspaceId: string;
  schema: SchemaDescriptor;
  r2: R2BucketLike;
  sequencer: Pick<WorkspaceSequencer, "manifest" | "commitCompaction" | "segmentR2Key">;
  codec?: SegmentCodec;
  tombstoneWatermark?: number;
}): Promise<SegmentMeta | null> {
  const codec = params.codec ?? JsonFallbackSegmentCodec;
  const manifest = params.sequencer.manifest;
  if (manifest.segments.length < 2) {
    return null;
  }

  const outId = `seg-l1-g${manifest.generation + 1}-s${manifest.headSeq}`;
  const watermark = params.tombstoneWatermark ?? manifest.tombstoneWatermark;
  let outBytes: Uint8Array;
  let rowCount = 0;
  let minSeq = Number.MAX_SAFE_INTEGER;
  let maxSeq = 0;
  const syncGroups = new Set<string>();

  if (isRangeReadableCodec(codec)) {
    const blobs: Uint8Array[] = [];
    for (const seg of manifest.segments) {
      const obj = await params.r2.get(params.sequencer.segmentR2Key(seg.id));
      if (obj) blobs.push(new Uint8Array(await obj.arrayBuffer()));
    }
    outBytes = codec.compactBlobs(params.schema, blobs, watermark, outId, 1);
    const compactedRows = codec.readRows(outBytes);
    rowCount = compactedRows.length;
    for (const item of compactedRows) {
      if (item.row.updatedSeq < minSeq) minSeq = item.row.updatedSeq;
      if (item.row.updatedSeq > maxSeq) maxSeq = item.row.updatedSeq;
      for (const g of item.row.syncGroups) syncGroups.add(g);
    }
  } else {
    // Merge segments oldest-to-newest so higher seq wins per field.
    const ordered = [...manifest.segments].sort(
      (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
    );
    const merged = new Map<string, { key: RowKey; row: RowState }>();

    for (const seg of ordered) {
      const obj = await params.r2.get(params.sequencer.segmentR2Key(seg.id));
      if (!obj) continue;
      const bytes = new Uint8Array(await obj.arrayBuffer());
      for (const { key, row } of codec.readRows(bytes)) {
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
    outBytes = codec.buildSegment(params.schema, liveRows, outId, 1);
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
  };

  const removeIds = manifest.segments.map((s) => s.id);
  await params.sequencer.commitCompaction({
    expectedGeneration: manifest.generation,
    removeIds,
    addSegments: [newMeta],
    tombstoneWatermark: watermark,
  });

  // Delete superseded segment blobs from R2 after manifest swap commits.
  await Promise.all(
    removeIds.map((id) => params.r2.delete(params.sequencer.segmentR2Key(id))),
  );

  return newMeta;
}

/**
 * Stateless Edge Worker reader serving `/sync/bootstrap` and `/sync/partial`
 * directly from R2 immutable segments (bypassing the Sequencer DO for cold data).
 */
export class EdgeSegmentReader {
  private readonly _r2: R2BucketLike;
  private readonly _codec: SegmentCodec;

  constructor(r2: R2BucketLike, codec: SegmentCodec = JsonFallbackSegmentCodec) {
    this._r2 = r2;
    this._codec = codec;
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
  ): Promise<{ rows: Array<{ key: RowKey; row: RowState }>; headSeq: number }> {
    const allowed = new Set(syncGroups);
    const manifest = await this.readManifest(workspaceId);
    const merged = new Map<string, { key: RowKey; row: RowState }>();

    if (manifest) {
      const ordered = [...manifest.segments].sort(
        (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
      );
      for (const seg of ordered) {
        if (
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
        for (const item of this._codec.readRows(bytes)) {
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
    return { rows, headSeq: manifest?.headSeq ?? 0 };
  }

  /** Serve an indexed partial slice (`model`, `indexName`, `keyValue`) from R2 segments. */
  async readPartial(params: {
    workspaceId: string;
    model: string;
    indexName: string;
    keyValue: string;
    syncGroups: string[];
    hotRows?: Array<{ key: RowKey; row: RowState }>;
  }): Promise<{ rows: Array<{ key: RowKey; row: RowState }>; firstSeq: number }> {
    const allowed = new Set(params.syncGroups);
    const manifest = await this.readManifest(params.workspaceId);
    const merged = new Map<string, { key: RowKey; row: RowState }>();

    if (manifest) {
      const ordered = [...manifest.segments].sort(
        (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
      );
      for (const seg of ordered) {
        const r2Key = `workspaces/${params.workspaceId}/segments/${seg.id}.sbseg`;
        let items: Array<{ key: RowKey; row: RowState }>;
        if (isRangeReadableCodec(this._codec)) {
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
      if (item.key.model !== params.model) continue;
      const matches =
        params.indexName === "id"
          ? item.key.id === params.keyValue
          : item.row.fields[params.indexName]?.kind === "scalar" &&
            String(item.row.fields[params.indexName]!.value) === params.keyValue;
      if (!matches) continue;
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
    return { rows, firstSeq: manifest?.headSeq ?? 0 };
  }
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
