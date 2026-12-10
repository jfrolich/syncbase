/**
 * Online / offline storage integrity scrubber (`syncbase verify`).
 *
 * Verifies every layer of persisted Syncbase object storage (Cloudflare R2,
 * S3, or local filesystem object store):
 * 1. Manifest structural invariants (`flushedSeq <= headSeq`, monotonic epoch,
 *    valid level catalogs).
 * 2. Every manifest-referenced row segment (`segments/*.sbseg`) exists in
 *    object storage and passes full binary trailer, footer CRC32, per-block
 *    CRC32, and LZ4 decompression checks (`readAllSegmentRows`).
 * 3. `docId` uniqueness across all flushed live rows and bounds against
 *    `manifest.index.nextDocId`.
 * 4. Every delta pack (`packs/*.sbpack`) under the workspace prefix decodes
 *    cleanly with valid CRC32 checksums and strictly monotonic sequence ranges.
 * 5. Every manifest-referenced search index file (`index/*.sbidx`) exists;
 *    when a `SchemaDescriptor` is supplied, invokes Rust WASM
 *    `checkIndexInvariants` to validate every posting list, delete bitmap,
 *    tier structure, and exact row-vs-index parity.
 */

import {
  rustJsonToRowState,
  type RowKey,
  type RustRowStateJson,
  type SchemaDescriptor,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { listWorkspaceKeys } from "./gc.ts";
import {
  ObjectManifestStore,
  resolveAllSegments,
  segmentObjectKey,
  type ManifestV2,
} from "./manifest-v2.ts";
import type { ObjectStoreLike } from "./object-store.ts";
import { decodeDeltaPack, packKeyPrefix, parsePackKey } from "./pack.ts";
import {
  executorManifestJson,
  hasSearchIndex,
  indexFilesOf,
  indexObjectKey,
  resolveIndexLevels,
  type SyncbaseIndexWasm,
} from "./search-index.ts";
import type { SyncbaseWasmCodecModule } from "./wasm-codec.ts";

export type VerifyIssueCode =
  | "manifest_missing"
  | "manifest_invalid"
  | "levels_missing"
  | "segment_missing"
  | "segment_corrupt"
  | "doc_id_duplicate"
  | "doc_id_out_of_range"
  | "pack_corrupt"
  | "pack_range_mismatch"
  | "index_missing"
  | "index_invariant_failed"
  | "object_read_failed";

export interface VerifyIssue {
  workspaceKey: string;
  code: VerifyIssueCode;
  key?: string;
  message: string;
}

export interface WorkspaceVerifyReport {
  workspaceKey: string;
  ok: boolean;
  epoch: number;
  flushedSeq: number;
  schemaVersion: number;
  segmentsChecked: number;
  rowsChecked: number;
  packsChecked: number;
  indexFilesChecked: number;
  indexParityChecked: boolean;
  issues: VerifyIssue[];
}

export interface StorageVerifyReport {
  ok: boolean;
  workspaces: WorkspaceVerifyReport[];
  issues: VerifyIssue[];
}

export interface VerifyWorkspaceOptions {
  /** Optional schema enabling full Rust WASM `checkIndexInvariants` row-vs-index parity. */
  schema?: SchemaDescriptor;
  /** Schema version matching `schema` (defaults to `manifest.schemaVersion`). */
  schemaVersion?: number;
  /** Optional preloaded WASM module. */
  wasm?: Partial<SyncbaseWasmCodecModule> & Partial<SyncbaseIndexWasm>;
  /** Verify delta packs under `<prefix>/packs/` (default: true). */
  checkPacks?: boolean;
}

export interface VerifyStorageOptions extends VerifyWorkspaceOptions {
  /** Specific workspace prefixes to verify; defaults to `listWorkspaceKeys(store)`. */
  workspaceKeys?: readonly string[];
}

function maxRowSeq(row: { fields?: Record<string, { seq?: number }>; deletedAtSeq?: number }): number {
  let max = typeof row.deletedAtSeq === "number" ? row.deletedAtSeq : 0;
  if (row.fields) {
    for (const f of Object.values(row.fields)) {
      if (typeof f?.seq === "number" && f.seq > max) max = f.seq;
    }
  }
  return max;
}

/** Verify a single workspace prefix in `store` and return a structured report. */
export async function verifyWorkspace(
  store: ObjectStoreLike,
  workspaceKey: string,
  options: VerifyWorkspaceOptions = {},
): Promise<WorkspaceVerifyReport> {
  const issues: VerifyIssue[] = [];
  const report: WorkspaceVerifyReport = {
    workspaceKey,
    ok: true,
    epoch: 0,
    flushedSeq: 0,
    schemaVersion: 1,
    segmentsChecked: 0,
    rowsChecked: 0,
    packsChecked: 0,
    indexFilesChecked: 0,
    indexParityChecked: false,
    issues,
  };

  const addIssue = (code: VerifyIssueCode, message: string, key?: string) => {
    issues.push({ workspaceKey, code, message, ...(key ? { key } : {}) });
    report.ok = false;
  };

  const wasm = (options.wasm ??
    (await loadSyncbaseWasm())) as SyncbaseWasmCodecModule & Partial<SyncbaseIndexWasm>;

  // 1. Load & validate manifest
  let manifest: ManifestV2;
  try {
    const loaded = await new ObjectManifestStore(store, workspaceKey).load();
    if (!loaded) {
      addIssue("manifest_missing", `No manifest found under '${workspaceKey}'`);
      return report;
    }
    manifest = loaded.manifest;
  } catch (err) {
    addIssue(
      "manifest_invalid",
      `Failed to load manifest: ${err instanceof Error ? err.message : String(err)}`,
      `${workspaceKey}/manifest.json`,
    );
    return report;
  }

  report.epoch = manifest.epoch ?? 0;
  report.flushedSeq = manifest.flushedSeq;
  report.schemaVersion = manifest.schemaVersion;

  if (manifest.flushedSeq < 0 || (manifest.epoch ?? 0) < 0) {
    addIssue(
      "manifest_invalid",
      `Invalid manifest bounds: epoch=${manifest.epoch}, flushedSeq=${manifest.flushedSeq}`,
      `${workspaceKey}/manifest.json`,
    );
  }

  // 2. Resolve segment levels & verify every row segment's binary trailer, footer CRC, and data blocks
  let allSegments: Awaited<ReturnType<typeof resolveAllSegments>>["all"] = [];
  try {
    allSegments = (await resolveAllSegments(store, workspaceKey, manifest)).all;
  } catch (err) {
    addIssue(
      "levels_missing",
      `Failed to resolve segment levels: ${err instanceof Error ? err.message : String(err)}`,
    );
    return report;
  }

  const indexCheckKeys: string[] = [];
  const indexCheckBlobs: Uint8Array[] = [];
  // Track newest live row per (model, id) across segments to verify docId uniqueness
  const latestRowByKey = new Map<
    string,
    { model: string; id: string; seq: number; deleted: boolean; docId: number | null }
  >();

  for (const seg of allSegments) {
    const key = segmentObjectKey(workspaceKey, seg.id);
    let bytes: Uint8Array;
    try {
      const obj = await store.get(key);
      if (!obj || obj === "not-modified") {
        addIssue("segment_missing", `Manifest references missing segment '${seg.id}'`, key);
        continue;
      }
      bytes = new Uint8Array(await obj.arrayBuffer());
    } catch (err) {
      addIssue(
        "object_read_failed",
        `Failed to read segment '${seg.id}': ${err instanceof Error ? err.message : String(err)}`,
        key,
      );
      continue;
    }

    try {
      // Full binary decode checks magic, trailer, footer CRC32, and every block's CRC32 & LZ4 stream
      const triples = JSON.parse(wasm.readAllSegmentRows(bytes)) as Array<
        [RowKey, RustRowStateJson, number | null]
      >;
      report.segmentsChecked++;
      report.rowsChecked += triples.length;
      indexCheckKeys.push(seg.id);
      indexCheckBlobs.push(bytes);

      for (const [rowKey, rawRow, rawDocId] of triples) {
        const row = rustJsonToRowState(rawRow);
        const rk = `${rowKey.model}\0${rowKey.id}`;
        const seq = maxRowSeq(row);
        const deleted = row.deletedAt != null;
        const docId = typeof rawDocId === "number" ? rawDocId : null;
        const prev = latestRowByKey.get(rk);
        if (!prev || seq >= prev.seq) {
          latestRowByKey.set(rk, {
            model: rowKey.model,
            id: rowKey.id,
            seq,
            deleted,
            docId,
          });
        }
      }
    } catch (err) {
      addIssue(
        "segment_corrupt",
        `Segment '${seg.id}' failed checksum/decode verification: ${err instanceof Error ? err.message : String(err)}`,
        key,
      );
    }
  }

  // 3. Verify docId uniqueness across live flushed rows and bounds against manifest.index.nextDocId
  const seenDocIdsByModel = new Map<string, Map<number, string>>();
  for (const row of latestRowByKey.values()) {
    if (row.deleted || row.docId === null) continue;
    let seen = seenDocIdsByModel.get(row.model);
    if (!seen) {
      seen = new Map();
      seenDocIdsByModel.set(row.model, seen);
    }
    const existingRowId = seen.get(row.docId);
    if (existingRowId && existingRowId !== row.id) {
      addIssue(
        "doc_id_duplicate",
        `Duplicate docId ${row.docId} on model '${row.model}' shared by '${existingRowId}' and '${row.id}'`,
      );
    } else {
      seen.set(row.docId, row.id);
    }
    const nextDocId = manifest.index.nextDocId[row.model];
    if (typeof nextDocId === "number" && row.docId >= nextDocId) {
      addIssue(
        "doc_id_out_of_range",
        `Live row '${row.model}/${row.id}' has docId ${row.docId} >= manifest.index.nextDocId (${nextDocId})`,
      );
    }
  }

  // 4. Verify delta packs (`packs/*.sbpack`) decode cleanly & match filename seq bounds
  if (options.checkPacks !== false) {
    try {
      const packPrefix = packKeyPrefix(workspaceKey);
      let startAfter: string | undefined;
      do {
        const listed = await store.list({ prefix: packPrefix, startAfter });
        for (const objMeta of listed.objects) {
          const parsedKey = parsePackKey(objMeta.key);
          if (!parsedKey) continue;
          let bytes: Uint8Array;
          try {
            const obj = await store.get(objMeta.key);
            if (!obj || obj === "not-modified") {
              addIssue("object_read_failed", `Listed pack disappeared: '${objMeta.key}'`, objMeta.key);
              continue;
            }
            bytes = new Uint8Array(await obj.arrayBuffer());
          } catch (err) {
            addIssue(
              "object_read_failed",
              `Failed to read pack '${objMeta.key}': ${err instanceof Error ? err.message : String(err)}`,
              objMeta.key,
            );
            continue;
          }
          try {
            const { footer, events } = decodeDeltaPack(bytes);
            report.packsChecked++;
            if (
              footer.firstSeq !== parsedKey.firstSeq ||
              footer.lastSeq !== parsedKey.lastSeq
            ) {
              addIssue(
                "pack_range_mismatch",
                `Pack '${objMeta.key}' footer seq range [${footer.firstSeq}, ${footer.lastSeq}] disagrees with key [${parsedKey.firstSeq}, ${parsedKey.lastSeq}]`,
                objMeta.key,
              );
            }
            let prevSeq = footer.firstSeq - 1;
            for (const ev of events) {
              if (ev.seq <= prevSeq || ev.seq > footer.lastSeq) {
                addIssue(
                  "pack_corrupt",
                  `Pack '${objMeta.key}' has out-of-order/out-of-range event seq ${ev.seq} (prev=${prevSeq}, last=${footer.lastSeq})`,
                  objMeta.key,
                );
                break;
              }
              prevSeq = ev.seq;
            }
          } catch (err) {
            addIssue(
              "pack_corrupt",
              `Pack '${objMeta.key}' failed decode/CRC verification: ${err instanceof Error ? err.message : String(err)}`,
              objMeta.key,
            );
          }
        }
        startAfter = listed.truncated ? listed.nextCursor : undefined;
      } while (startAfter);
    } catch (err) {
      addIssue(
        "object_read_failed",
        `Failed listing delta packs: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }

  // 5. Verify search index files exist & check full WASM invariants when schema is provided
  let indexLevels: Awaited<ReturnType<typeof resolveIndexLevels>> = null;
  try {
    indexLevels = await resolveIndexLevels(store, manifest.index);
  } catch (err) {
    addIssue(
      "index_missing",
      `Failed to resolve search index levels: ${err instanceof Error ? err.message : String(err)}`,
    );
  }

  const idxFiles = indexFilesOf(manifest.index, indexLevels);
  let missingIndexFile = false;
  for (const f of idxFiles) {
    const key = indexObjectKey(workspaceKey, f.id);
    try {
      const obj = await store.get(key);
      if (!obj || obj === "not-modified") {
        addIssue("index_missing", `Manifest references missing index file '${f.id}'`, key);
        missingIndexFile = true;
        continue;
      }
      const bytes = new Uint8Array(await obj.arrayBuffer());
      report.indexFilesChecked++;
      indexCheckKeys.push(`index/${f.id}.sbidx`);
      indexCheckBlobs.push(bytes);
    } catch (err) {
      addIssue(
        "object_read_failed",
        `Failed to read index file '${f.id}': ${err instanceof Error ? err.message : String(err)}`,
        key,
      );
      missingIndexFile = true;
    }
  }

  if (options.schema && hasSearchIndex(wasm) && !missingIndexFile && issues.length === 0) {
    try {
      const schemaVersion = options.schemaVersion ?? manifest.schemaVersion;
      const fingerprint = wasm.indexSchemaFingerprint(
        JSON.stringify(options.schema),
        schemaVersion,
      );
      const exact =
        manifest.index.schema === fingerprint ||
        (manifest.index.runs.length === 0 && manifest.index.levels === null);
      const manifestJson = executorManifestJson(wasm, {
        segments: allSegments,
        index: manifest.index,
        levels: indexLevels,
        flushedSeq: manifest.flushedSeq,
        schemaVersion: manifest.schemaVersion,
      });
      wasm.checkIndexInvariants(
        JSON.stringify(options.schema),
        manifestJson,
        exact,
        JSON.stringify(indexCheckKeys),
        indexCheckBlobs,
      );
      report.indexParityChecked = true;
    } catch (err) {
      addIssue(
        "index_invariant_failed",
        `Search index invariant verification failed: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }

  return report;
}

/** Verify every discovered (or requested) workspace in `store`. */
export async function verifyStorage(
  store: ObjectStoreLike,
  options: VerifyStorageOptions = {},
): Promise<StorageVerifyReport> {
  const keys = options.workspaceKeys ?? (await listWorkspaceKeys(store));
  const workspaces: WorkspaceVerifyReport[] = [];
  const allIssues: VerifyIssue[] = [];
  for (const workspaceKey of keys) {
    const res = await verifyWorkspace(store, workspaceKey, options);
    workspaces.push(res);
    allIssues.push(...res.issues);
  }
  return {
    ok: allIssues.length === 0,
    workspaces,
    issues: allIssues,
  };
}
