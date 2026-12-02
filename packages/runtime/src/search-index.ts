/**
 * RFC 0003 Phase 4a: the server's search index, host side.
 *
 * Everything that builds, merges, decodes or evaluates index data runs in
 * Rust (`syncbase-core` `index::server`, `IndexMergeJob`, `IndexExecution`,
 * reached through `syncbase-wasm`). This module only types those exports and
 * moves bytes: range reads of the requested `{ key, offset, len }` ranges,
 * uploads of the files Rust returns, and the immutable `manifests/` object
 * listing the L1+ index files. Consolidation (`sequencer.ts`), index
 * compaction and reindex (`index-compaction.ts`) and the test host loop of
 * the executor build on it.
 *
 * Object keys inside Rust are segment ids (row segments) and
 * `index/<id>.sbidx` (index files); `storeKeyOf` maps them under a
 * workspace prefix.
 */

import { type RowKey, type RowState, rowStateToRustJson } from "@syncbase/client";
import type { SegmentMeta } from "./bindings.ts";
import type { SegmentBlockCache } from "./object-store.ts";
import type { ObjectStoreLike } from "./object-store.ts";

// -----------------------------------------------------------------------------
// Manifest part
// -----------------------------------------------------------------------------

/** Rust `PostingKey` (serde field names). */
export interface PostingKey {
  model: string;
  index_name: string;
  key_value: string;
}

/** Manifest entry of one `SBIDX001` file (RFC 0003 section 7). */
export interface IndexFileMeta {
  id: string;
  level: number;
  minKey: PostingKey;
  maxKey: PostingKey;
  /** Smallest and largest docId per model, `__del` lists excluded. */
  docRanges: Record<string, [number, number]>;
  byteSize: number;
  /** Analyzer id per `<model>.<field>`. */
  analyzers: Record<string, string>;
}

export interface FieldStats {
  docs: number;
  tokens: number;
}

/** The `index` part of `manifest.json` v3 (Rust `ServerIndex`). */
export interface ManifestIndex {
  /** Files written by consolidation since `levels` was rewritten, oldest first. */
  l0: IndexFileMeta[];
  /** Key of the immutable `manifests/idx-*.json` listing every L1+ index file. */
  levels: string | null;
  /** Next unallocated document id per model. */
  nextDocId: Record<string, number>;
  /** Exact `{ docs, tokens }` per model and full-text field over live documents. */
  stats: Record<string, Record<string, FieldStats>>;
  /** Fingerprint of the schema and schema version the files were built for. */
  schema: string;
}

export function emptyManifestIndex(): ManifestIndex {
  return { l0: [], levels: null, nextDocId: {}, stats: {}, schema: "" };
}

/** Normalize a parsed `index` part (missing fields default). */
export function parseManifestIndex(raw: unknown): ManifestIndex {
  const r = (raw ?? {}) as Partial<ManifestIndex>;
  return {
    l0: Array.isArray(r.l0) ? r.l0 : [],
    levels: typeof r.levels === "string" ? r.levels : null,
    nextDocId: r.nextDocId && typeof r.nextDocId === "object" ? r.nextDocId : {},
    stats: r.stats && typeof r.stats === "object" ? r.stats : {},
    schema: typeof r.schema === "string" ? r.schema : "",
  };
}

/** What one consolidation changes in the index (Rust `IndexUpdate`). */
export interface IndexUpdate {
  baseNextDocId: Record<string, number>;
  nextDocId: Record<string, number>;
  statsDelta: Record<string, Record<string, [number, number]>>;
  file: IndexFileMeta | null;
  schema: string;
}

/** One index compaction step (Rust `IndexJob`). */
export interface IndexJob {
  sourceLevel: number;
  targetLevel: number;
  inputs: IndexFileMeta[][];
  whole: boolean;
}

export interface IndexCompactionOptions {
  /** Merge `l0` into L1 once it holds this many files (default 8). */
  l0FanIn?: number;
  /** Output files are cut after the list reaching this size (default 16 MB). */
  maxFileBytes?: number;
  /** Level `L` may hold `maxFileBytes * multiplier^L` bytes (default 8). */
  levelSizeMultiplier?: number;
  /** Merge every file into the deepest level, dropping the delete lists. */
  force?: boolean;
}

/** One byte range of one object, as the Rust jobs request it. */
export interface BlockRequest {
  key: string;
  offset: number;
  len: number;
}

// -----------------------------------------------------------------------------
// WASM exports
// -----------------------------------------------------------------------------

export interface WasmFooterCacheLike {
  size(): number;
  clear(): void;
  retain(liveKeysJson: string): void;
  free?(): void;
}

export interface WasmIndexMergeLike {
  step(requestsJson: string, blobs: Uint8Array[]): Array<string | Uint8Array>;
  ioJson(): string;
  absorbInto(cache: WasmFooterCacheLike): void;
  free?(): void;
}

export interface WasmIndexRunBuilderLike {
  add(rowsJson: string): void;
  isFull(): boolean;
  takeRun(id: string): [string, Uint8Array] | undefined;
  resultJson(): string;
  free?(): void;
}

export interface WasmIndexExecutionLike {
  step(requestsJson: string, blobs: Uint8Array[]): [string, string];
  explainJson(): string;
  absorbInto(cache: WasmFooterCacheLike): void;
  free?(): void;
}

/** The `syncbase-wasm` exports of the server's search index. */
export interface SyncbaseIndexWasm {
  indexSchemaFingerprint(schemaJson: string, schemaVersion: number): string;
  indexConsolidate(
    schemaJson: string,
    indexJson: string,
    fingerprint: string,
    rowsJson: string,
    segmentId: string,
    indexFileId: string,
    schemaVersion: number,
    blockSize?: number | null,
  ): [Uint8Array, Uint8Array | undefined, string];
  indexApplyUpdate(currentJson: string, updateJson: string): string;
  indexPickJob(l0Json: string, levelsJson: string, optionsJson: string): string;
  indexJobMergeSpec(
    jobJson: string,
    allFilesJson: string,
    schemaJson: string,
    idPrefix: string,
    maxFileBytes: number,
    readAheadBytes?: number | null,
  ): string;
  indexRunsMergeSpec(
    chainsJson: string,
    schemaJson: string,
    level: number,
    idPrefix: string,
    maxFileBytes: number,
    readAheadBytes?: number | null,
  ): string;
  indexLevelsAfterJob(levelsJson: string, jobJson: string, outputsJson: string): string;
  indexRebase(
    baseJson: string,
    currentJson: string,
    removedL0Json: string,
    newLevels?: string | null,
    reindexJson?: string | null,
  ): string;
  indexExecutorManifest(
    segmentsJson: string,
    indexJson: string,
    levelFilesJson: string,
    flushedSeq: number,
    schemaVersion: number,
  ): string;
  checkIndexInvariants(
    schemaJson: string,
    manifestJson: string,
    exact: boolean,
    keysJson: string,
    blobs: Uint8Array[],
  ): string;
  WasmFooterCache: new () => WasmFooterCacheLike;
  WasmIndexMerge: new (specJson: string, cache: WasmFooterCacheLike) => WasmIndexMergeLike;
  WasmIndexRunBuilder: new (schemaJson: string, budgetBytes?: number | null) => WasmIndexRunBuilderLike;
  WasmIndexExecution: new (
    kind: "query" | "aggregate",
    schemaJson: string,
    manifestJson: string,
    specJson: string,
    syncFilterJson: string | null | undefined,
    tailJson: string,
    limitsJson: string | null | undefined,
    cache: WasmFooterCacheLike,
  ) => WasmIndexExecutionLike;
}

/** True when the bundle exports the server's search index. */
export function hasSearchIndex(wasm: unknown): wasm is SyncbaseIndexWasm {
  const w = wasm as Partial<SyncbaseIndexWasm> | null;
  return !!w && typeof w.indexConsolidate === "function" && typeof w.WasmIndexMerge === "function";
}

/** Footer caches per (WASM module, storage root): footers of immutable objects never go stale. */
const footerCaches = new WeakMap<object, Map<string, WasmFooterCacheLike>>();

export function footerCacheFor(wasm: SyncbaseIndexWasm, store: object, prefix: string): WasmFooterCacheLike {
  let perStore = footerCaches.get(store);
  if (!perStore) {
    perStore = new Map();
    footerCaches.set(store, perStore);
  }
  let cache = perStore.get(prefix);
  if (!cache) {
    cache = new wasm.WasmFooterCache();
    perStore.set(prefix, cache);
  }
  return cache;
}

// -----------------------------------------------------------------------------
// Keys and objects
// -----------------------------------------------------------------------------

export function indexObjectKey(prefix: string, id: string): string {
  return `${prefix}/index/${id}.sbidx`;
}

/** Store key of an object key Rust uses (`index/<id>.sbidx` or a segment id). */
export function storeKeyOf(prefix: string, rustKey: string): string {
  return rustKey.startsWith("index/") ? `${prefix}/${rustKey}` : `${prefix}/segments/${rustKey}.sbseg`;
}

/** Contents of the immutable `manifests/idx-<id>.json` named by `ManifestIndex.levels`. */
export interface IndexLevelsObject {
  formatVersion: 1;
  kind: "index";
  files: IndexFileMeta[];
}

/** Thrown when the `manifests/` object named by `index.levels` is gone (a compaction replaced it). */
export class IndexLevelsMissingError extends Error {
  readonly objectKey: string;
  constructor(objectKey: string) {
    super(`index levels object not found: ${objectKey}`);
    this.name = "IndexLevelsMissingError";
    this.objectKey = objectKey;
  }
}

/** Parsed index levels objects by key (immutable, so never stale). */
export class IndexLevelsCache {
  private readonly _entries = new Map<string, IndexFileMeta[]>();
  constructor(readonly maxEntries = 16) {}
  get(key: string): IndexFileMeta[] | undefined {
    return this._entries.get(key);
  }
  set(key: string, files: IndexFileMeta[]): void {
    this._entries.delete(key);
    this._entries.set(key, files);
    while (this._entries.size > this.maxEntries) {
      const oldest = this._entries.keys().next();
      if (oldest.done) break;
      this._entries.delete(oldest.value);
    }
  }
}

const defaultLevelsCaches = new WeakMap<object, IndexLevelsCache>();

/** Every L1+ index file a manifest names (shallowest level first). */
export async function resolveIndexLevels(
  store: Pick<ObjectStoreLike, "get">,
  index: ManifestIndex,
  cache?: IndexLevelsCache,
): Promise<IndexFileMeta[]> {
  if (!index.levels) return [];
  let c = cache;
  if (!c) {
    c = defaultLevelsCaches.get(store);
    if (!c) {
      c = new IndexLevelsCache();
      defaultLevelsCaches.set(store, c);
    }
  }
  const hit = c.get(index.levels);
  if (hit) return hit;
  const obj = await store.get(index.levels);
  if (!obj || obj === "not-modified") throw new IndexLevelsMissingError(index.levels);
  const parsed = JSON.parse(await obj.text()) as Partial<IndexLevelsObject>;
  const files = Array.isArray(parsed.files) ? parsed.files : [];
  c.set(index.levels, files);
  return files;
}

const IMMUTABLE = { contentType: "application/octet-stream", cacheControl: "public, max-age=31536000, immutable" };

/** Upload one immutable `manifests/idx-<id>.json` and return its key. */
export async function writeIndexLevels(
  store: ObjectStoreLike,
  prefix: string,
  id: string,
  files: IndexFileMeta[],
): Promise<string> {
  const key = `${prefix}/manifests/idx-${id}.json`;
  const body: IndexLevelsObject = { formatVersion: 1, kind: "index", files };
  const res = await store.put(key, JSON.stringify(body), {
    httpMetadata: { contentType: "application/json", cacheControl: "public, max-age=31536000, immutable" },
    onlyIf: { absent: true },
  });
  if (res === "conflict") throw new Error(`index levels id collision: ${key}`);
  return key;
}

export async function putIndexFile(
  store: ObjectStoreLike,
  prefix: string,
  id: string,
  bytes: Uint8Array,
): Promise<string> {
  const key = indexObjectKey(prefix, id);
  await store.put(key, bytes, { httpMetadata: IMMUTABLE });
  return key;
}

/** Bytes read by `fetchRanges`, for tests and benchmarks. */
export interface RangeReadStats {
  requests: number;
  bytes: number;
}

/**
 * Fetch every requested range in parallel (one round trip), through `cache`
 * when given. Never reads a whole object.
 */
export async function fetchRanges(
  store: Pick<ObjectStoreLike, "get">,
  prefix: string,
  requests: readonly BlockRequest[],
  options: { cache?: SegmentBlockCache; stats?: RangeReadStats } = {},
): Promise<Uint8Array[]> {
  const { cache, stats } = options;
  return Promise.all(
    requests.map(async (r) => {
      const key = storeKeyOf(prefix, r.key);
      const cacheKey = `${key}#${r.offset}+${r.len}`;
      if (cache) {
        const hit = await cache.get(cacheKey);
        if (hit) return hit;
      }
      const obj = await store.get(key, { range: { offset: r.offset, length: r.len } });
      if (!obj || obj === "not-modified") throw new IndexObjectMissingError(key);
      const bytes = new Uint8Array(await obj.arrayBuffer());
      if (bytes.byteLength !== r.len) {
        throw new Error(`range ${key}@${r.offset}+${r.len} returned ${bytes.byteLength} bytes`);
      }
      if (stats) {
        stats.requests++;
        stats.bytes += bytes.byteLength;
      }
      if (cache) await cache.set(cacheKey, bytes);
      return bytes;
    }),
  );
}

/** A range read hit an object that is gone (a compaction replaced it): reload the manifest. */
export class IndexObjectMissingError extends Error {
  readonly objectKey: string;
  constructor(objectKey: string) {
    super(`object not found: ${objectKey}`);
    this.name = "IndexObjectMissingError";
    this.objectKey = objectKey;
  }
}

// -----------------------------------------------------------------------------
// Merge driver
// -----------------------------------------------------------------------------

export interface MergeIo {
  rounds: number;
  requests: number;
  bytes: number;
  peakBlockBytes: number;
  deletedIds: number;
}

export interface MergeStats {
  framesCopied: number;
  framesDecoded: number;
  postingsDropped: number;
  filesWritten: number;
}

/**
 * Drive a Rust `IndexMergeJob` (`specJson` from `indexJobMergeSpec` or
 * `indexRunsMergeSpec`) over `store`: fetch what it asks for, upload every
 * output file as `index/<id>.sbidx` under `prefix`. Returns the outputs.
 * The caller deletes uploaded outputs when it abandons the job.
 */
export async function runIndexMerge(params: {
  wasm: SyncbaseIndexWasm;
  store: ObjectStoreLike;
  prefix: string;
  specJson: string;
  footerCache: WasmFooterCacheLike;
  uploaded: string[];
}): Promise<{ outputs: IndexFileMeta[]; stats: MergeStats; io: MergeIo; bytesWritten: number }> {
  const { wasm, store, prefix } = params;
  const job = new wasm.WasmIndexMerge(params.specJson, params.footerCache);
  const outputs: IndexFileMeta[] = [];
  let bytesWritten = 0;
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
        blobs = await fetchRanges(store, prefix, reqs);
        reqsJson = step[1] as string;
      } else if (kind === "output") {
        const meta = JSON.parse(step[1] as string) as IndexFileMeta;
        const bytes = step[2] as Uint8Array;
        params.uploaded.push(await putIndexFile(store, prefix, meta.id, bytes));
        bytesWritten += bytes.byteLength;
        outputs.push(meta);
      } else {
        job.absorbInto(params.footerCache);
        return {
          outputs,
          stats: JSON.parse(step[1] as string) as MergeStats,
          io: JSON.parse(job.ioJson()) as MergeIo,
          bytesWritten,
        };
      }
    }
  } finally {
    job.free?.();
  }
}

// -----------------------------------------------------------------------------
// Consolidation
// -----------------------------------------------------------------------------

/** A row a consolidation writes, with its flushed version and stored document id. */
export interface ConsolidationInput {
  key: RowKey;
  row: RowState;
  old: RowState | null;
  oldDocId: number | null;
}

export interface ConsolidationOutput {
  segment: Uint8Array;
  indexFile: Uint8Array | null;
  update: IndexUpdate;
  /** Per input row: the largest document id its segment versions carry after the write. */
  docIds: Array<number | null>;
}

/** Build the L0 segment and L0 index file of one consolidation in Rust. */
export function consolidateIndex(
  wasm: SyncbaseIndexWasm,
  params: {
    schemaJson: string;
    index: ManifestIndex;
    fingerprint: string;
    rows: readonly ConsolidationInput[];
    segmentId: string;
    indexFileId: string;
    schemaVersion: number;
    blockSize?: number;
  },
): ConsolidationOutput {
  const rowsJson = JSON.stringify(
    params.rows.map((r) => [
      r.key,
      rowStateToRustJson(r.row),
      r.old ? rowStateToRustJson(r.old) : null,
      r.oldDocId,
    ]),
  );
  const [segment, indexFile, json] = wasm.indexConsolidate(
    params.schemaJson,
    JSON.stringify(params.index),
    params.fingerprint,
    rowsJson,
    params.segmentId,
    params.indexFileId,
    params.schemaVersion,
    params.blockSize ?? null,
  );
  const parsed = JSON.parse(json) as { update: IndexUpdate; docIds: Array<number | null> };
  return { segment, indexFile: indexFile ?? null, update: parsed.update, docIds: parsed.docIds };
}

/** The index a consolidation's swap writes over `current` (throws on an id allocation race). */
export function applyIndexUpdate(wasm: SyncbaseIndexWasm, current: ManifestIndex, update: IndexUpdate): ManifestIndex {
  return parseManifestIndex(JSON.parse(wasm.indexApplyUpdate(JSON.stringify(current), JSON.stringify(update))));
}

// -----------------------------------------------------------------------------
// Executor (typed binding; the host loop lives with its caller)
// -----------------------------------------------------------------------------

/** A row the index does not hold yet (Rust `TailRow`). */
export interface IndexTailRow {
  key: RowKey;
  row: RowState;
  flushedDocId: number | null;
}

/**
 * The engine manifest the executor reads: every row segment and every
 * index file (deepest level first, then `l0`).
 */
export function executorManifestJson(
  wasm: SyncbaseIndexWasm,
  params: {
    segments: readonly SegmentMeta[];
    index: ManifestIndex;
    levelFiles: readonly IndexFileMeta[];
    flushedSeq: number;
    schemaVersion: number;
  },
): string {
  return wasm.indexExecutorManifest(
    JSON.stringify(params.segments),
    JSON.stringify(params.index),
    JSON.stringify(params.levelFiles),
    params.flushedSeq,
    params.schemaVersion,
  );
}

export type IndexStep<T> = { need: BlockRequest[]; requestsJson: string } | { done: T };

/**
 * Typed handle on a Rust `IndexExecution`. `step(blobs)` takes the bytes of
 * the previous `need` (in order) and returns the next `need` or the wire
 * result (`WireQueryResult` / `WireAggregateResult` JSON, parse with
 * `fromWire*`).
 */
export class IndexQueryExecution {
  private readonly _exec: WasmIndexExecutionLike;
  private _pending = "";

  constructor(
    wasm: SyncbaseIndexWasm,
    params: {
      kind: "query" | "aggregate";
      schemaJson: string;
      manifestJson: string;
      /** Wire `QuerySpec` JSON (`toWireQuerySpec`). */
      specJson: string;
      syncFilterJson?: string | null;
      tail: readonly IndexTailRow[];
      limitsJson?: string | null;
      footerCache: WasmFooterCacheLike;
    },
  ) {
    this._exec = new wasm.WasmIndexExecution(
      params.kind,
      params.schemaJson,
      params.manifestJson,
      params.specJson,
      params.syncFilterJson ?? null,
      JSON.stringify(
        params.tail.map((t) => ({ key: t.key, row: rowStateToRustJson(t.row), flushedDocId: t.flushedDocId })),
      ),
      params.limitsJson ?? null,
      params.footerCache,
    );
  }

  step(blobs: Uint8Array[] = []): IndexStep<string> {
    const [kind, json] = this._exec.step(this._pending, blobs);
    if (kind === "need") {
      this._pending = json;
      return { need: JSON.parse(json) as BlockRequest[], requestsJson: json };
    }
    this._pending = "";
    return { done: json };
  }

  /** `IndexExplain` JSON with `text`: dry before the first step, actual I/O once done. */
  explain(): Record<string, unknown> & { text: string } {
    return JSON.parse(this._exec.explainJson()) as Record<string, unknown> & { text: string };
  }

  /** Keep the footers this execution read for later executions. */
  keepFooters(cache: WasmFooterCacheLike): void {
    this._exec.absorbInto(cache);
  }

  free(): void {
    this._exec.free?.();
  }
}
