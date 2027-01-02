/**
 * RFC 0003 Phase 4a: the server's search index, host side.
 *
 * Everything that builds, merges, decodes or evaluates index data runs in the
 * engine (`blood/core/index_server.blood`, `IndexMergeJob`, `IndexExecution`,
 * reached through `@syncbase/wasm`). This module only types those exports and
 * moves bytes: range reads of the requested `{ key, offset, len }` ranges,
 * uploads of the files the engine returns, and the immutable `manifests/` object
 * listing the files of the runs compaction wrote (RFC 0003 section 6.3:
 * index files form tiered sorted runs; `manifest.json` lists every run's
 * summary and the files of the runs consolidation wrote). Consolidation (`sequencer.ts`), index
 * compaction and reindex (`index-compaction.ts`) and the test host loop of
 * the executor build on it.
 *
 * Object keys inside the engine are segment ids (row segments) and
 * `index/<id>.sbidx` (index files); `storeKeyOf` maps them under a
 * workspace prefix.
 */

import { type RowKey, type RowState, rowStateToRustJson } from "@syncbase/client";
import type { FooterLoc, SegmentMeta } from "./bindings.ts";
import { type CacheRole, PartWriter, type SegmentBlockCache, cacheForRole } from "./object-store.ts";
import type { ObjectStoreLike } from "./object-store.ts";
import { isDedupOnlySegment } from "./row-source.ts";

// -----------------------------------------------------------------------------
// Manifest part
// -----------------------------------------------------------------------------

/** The engine's `PostingKey` (its JSON's field names). */
export interface PostingKey {
  model: string;
  index_name: string;
  key_value: string;
}

/** Manifest entry of one `SBIDX001` file (RFC 0003 section 7). */
export interface IndexFileMeta {
  id: string;
  minKey: PostingKey;
  maxKey: PostingKey;
  /** Smallest and largest docId per model, `__del` lists excluded. */
  docRanges: Record<string, [number, number]>;
  /** Entries of the file's `__doc` lists. */
  docs: number;
  /** Entries of the file's `__del` lists. */
  deletes: number;
  byteSize: number;
  /** Analyzer id per `<model>.<field>`. */
  analyzers: Record<string, string>;
  /** The footer's location (required: stores written before it was recorded are rebuilt). */
  footer: FooterLoc;
}

/**
 * One sorted run of index files (the engine's `IndexRun`): key-disjoint files in key
 * order, written by one consolidation or one merge. Runs are listed oldest
 * first; their id ranges ascend per model.
 */
export interface IndexRun {
  id: string;
  tier: number;
  /** Union of the files' `docRanges`. */
  docRanges: Record<string, [number, number]>;
  /** Documents the run was written with. */
  docs: number;
  /** Of them, superseded since (drives the reclaim rewrite). */
  dead: number;
  /** Entries of the run's `__del` lists. */
  deletes: number;
  byteSize: number;
  /** Present for runs written by consolidation; the levels object lists the others' files. */
  files?: IndexFileMeta[];
}

export interface FieldStats {
  docs: number;
  tokens: number;
}

/** The `index` part of `manifest.json` v3 (the engine's `ServerIndex`). */
export interface ManifestIndex {
  /** Every run, oldest first: summaries, plus the files of runs consolidation wrote. */
  runs: IndexRun[];
  /** Key of the immutable `manifests/idx-*.json` listing the files of every other run. */
  levels: string | null;
  /** Next unallocated document id per model. */
  nextDocId: Record<string, number>;
  /** Exact `{ docs, tokens }` per model and full-text field over live documents. */
  stats: Record<string, Record<string, FieldStats>>;
  /** What the documents of each model were indexed for (`indexedFor`). */
  schemas: IndexedFor;
}

/**
 * Per model and writer's fingerprint (`indexSchemaFingerprints`, empty for a schema without the
 * model): writes to the model since its index was last built.
 */
export type IndexedFor = Record<string, Record<string, number>>;

/** Whether rows were written that no index was made for (or one whose manifest did not say for which schema). */
export function neverIndexed(index: ManifestIndex, segments: readonly SegmentMeta[]): boolean {
  return Object.keys(index.schemas).length === 0 && !segments.every(isDedupOnlySegment);
}

/** Whether the index of `model` answers for a schema with this fingerprint of the model: it has no document, or all were indexed for it. */
export function indexedFor(index: ManifestIndex, model: string, fingerprint: string | undefined): boolean {
  if (!index.nextDocId[model]) return true;
  const writers = Object.keys(index.schemas[model] ?? {});
  return writers.length === 1 && writers[0] === fingerprint;
}

export function emptyManifestIndex(): ManifestIndex {
  return { runs: [], levels: null, nextDocId: {}, stats: {}, schemas: {} };
}

/** Normalize a parsed `index` part (missing fields default). */
export function parseManifestIndex(raw: unknown): ManifestIndex {
  const r = (raw ?? {}) as Partial<ManifestIndex>;
  return {
    runs: Array.isArray(r.runs) ? r.runs : [],
    levels: typeof r.levels === "string" ? r.levels : null,
    nextDocId: r.nextDocId && typeof r.nextDocId === "object" ? r.nextDocId : {},
    stats: r.stats && typeof r.stats === "object" ? r.stats : {},
    schemas: r.schemas && typeof r.schemas === "object" ? r.schemas : {},
  };
}

/** What one consolidation changes in the index (the engine's `IndexUpdate`). */
export interface IndexUpdate {
  baseNextDocId: Record<string, number>;
  nextDocId: Record<string, number>;
  statsDelta: Record<string, Record<string, [number, number]>>;
  /** Ids superseded, per model (counted against the runs holding them). */
  deleted: Record<string, number[]>;
  file: IndexFileMeta | null;
  /** The writer's fingerprint of every model it wrote a row of. */
  schemas: Record<string, string>;
}

/** One compaction step over runs (the engine's `RunJob`). */
export interface IndexJob {
  /** `merge`: `fanIn` runs of one tier into one run of the next; `reclaim`: one run rewritten to drop superseded documents; `force`: every run into one. */
  kind: "merge" | "reclaim" | "force";
  /** Input runs (with their files), oldest first. */
  inputs: IndexRun[];
  /** Tier of the output run. */
  tier: number;
  /** The inputs are every run (every delete list is dropped). */
  whole: boolean;
  keepDeletes: Record<string, Array<[number, number]>>;
}

export interface IndexCompactionOptions {
  /** Runs of one tier merged into one run of the next (default 8). */
  fanIn?: number;
  /** Output files of a run are cut after the list reaching this size (default 16 MB). */
  maxFileBytes?: number;
  /** Merge every run into one, dropping every delete list. */
  force?: boolean;
}

/** The base's runs after a step, and the levels object listing the files of the runs not kept inline (the engine's `IndexLayout`). */
export interface IndexLayout {
  runs: IndexRun[];
  levels: IndexLevelsObject | null;
}

/** One byte range of one object, as the engine's jobs request it. */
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

export interface WasmRowMergeLike {
  step(requestsJson: string, blobs: Uint8Array[]): Array<string | Uint8Array>;
  ioJson(): string;
  free?(): void;
}

/**
 * Work budget for one resumable compaction slice (e.g. one Durable Object
 * alarm). When any limit is reached right after uploading an immutable output
 * segment or index file, the step stops cleanly and returns a small
 * serializable checkpoint to resume in the next invocation.
 */
export interface CompactionSliceBudget {
  /** Pause after uploading an output once `bytesRead + bytesWritten >= maxBytes`. */
  maxBytes?: number;
  /** Pause after uploading an output once object-store requests `>= maxRequests`. */
  maxRequests?: number;
  /** Pause after uploading this many output segments/files in one slice. */
  maxOutputs?: number;
}

export interface WasmIndexRunBuilderLike {
  add(rowsJson: string): void;
  isFull(): boolean;
  takeRun(id: string): [string, Uint8Array] | undefined;
  resultJson(): string;
  free?(): void;
}

/** An `executorManifestJson` parsed once, for every execution over one manifest version. */
export interface WasmExecutorManifestLike {
  free?(): void;
}

/** Decoded blocks and lists of immutable objects, kept across executions (the engine's `ReadCaches`). */
export interface WasmReadCachesLike {
  free?(): void;
}

/**
 * The unflushed rows of one model under one storage root, indexed for queries and kept between
 * them (the engine's `HostTail`): `update` indexes only the rows that changed since the last one.
 */
export interface WasmTailLike {
  /** Hold exactly these rows (`TailRow[]` JSON; `""` for none). */
  update(tailJson: string): void;
  /** Change only these rows: `removedJson` (`RowKey[]`) leave, `upsertsJson` (`TailRow[]`) are added or replaced. */
  apply?(upsertsJson: string, removedJson: string): void;
  free?(): void;
}

export interface WasmIndexExecutionLike {
  addPartition(id: string, manifestJson: string, tailJson: string, cache: WasmFooterCacheLike): void;
  /** Finish with the HTTP response's JSON text (`IndexQueryExecution.clientJson`). */
  setClientJson?(headSeq: number): void;
  /** Finish with the HTTP response's `SBW1` bytes (`IndexQueryExecution.clientWire`). */
  setClientWire?(headSeq: number): void;
  addPartitionCached?(
    id: string,
    manifest: WasmExecutorManifestLike,
    tailJson: string,
    cache: WasmFooterCacheLike,
    shared: WasmReadCachesLike,
    namespace: string,
  ): void;
  addPartitionTail?(
    id: string,
    manifest: WasmExecutorManifestLike,
    tail: WasmTailLike,
    cache: WasmFooterCacheLike,
    shared: WasmReadCachesLike,
    namespace: string,
  ): void;
  /** `["need", requestsJson]`, or `["done", json]` (`Uint8Array` bytes after `setClientWire`). */
  step(requestsJson: string, blobs: Uint8Array[]): [string, string | Uint8Array<ArrayBuffer>];
  explainJson(): string;
  absorbInto(partition: number, cache: WasmFooterCacheLike): void;
  free?(): void;
}

/** The `@syncbase/wasm` exports of the server's search index. */
export interface SyncbaseIndexWasm {
  /** JSON `{ [model]: fingerprint }`. */
  indexSchemaFingerprints(schemaJson: string, schemaVersion: number): string;
  indexConsolidate(
    schemaJson: string,
    indexJson: string,
    rowsJson: string,
    segmentId: string,
    indexFileId: string,
    schemaVersion: number,
    blockSize?: number | null,
  ): [Uint8Array, Uint8Array | undefined, string];
  indexApplyUpdate(currentJson: string, updateJson: string): string;
  indexPickJob(indexJson: string, levelsJson: string, optionsJson: string): string;
  indexJobDue(indexJson: string, optionsJson: string): boolean;
  indexJobMergeSpec(
    jobJson: string,
    indexJson: string,
    levelsJson: string,
    schemaJson: string,
    idPrefix: string,
    maxFileBytes: number,
    readAheadBytes?: number | null,
  ): string;
  indexRunsMergeSpec(
    chainsJson: string,
    schemaJson: string,
    idPrefix: string,
    maxFileBytes: number,
    readAheadBytes?: number | null,
  ): string;
  indexAfterJob(indexJson: string, levelsJson: string, jobJson: string, outputsJson: string): string;
  indexAfterReindex(indexJson: string, outputsJson: string): string;
  indexRebase(
    baseJson: string,
    currentJson: string,
    runsJson: string,
    replacedJson: string,
    newLevels?: string | null,
    reindexJson?: string | null,
  ): string;
  indexExecutorManifest(
    segmentsJson: string,
    indexJson: string,
    levelsJson: string,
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
  /** `segmentFooterBytes`: budget of decoded segment footers, least recently used out first (absent: keep all). */
  WasmFooterCache: new (segmentFooterBytes?: number) => WasmFooterCacheLike;
  WasmReadCaches?: new (budgetBytes: number) => WasmReadCachesLike;
  WasmExecutorManifest?: new (manifestJson: string) => WasmExecutorManifestLike;
  WasmTail?: new (schemaJson: string, model: string) => WasmTailLike;
  WasmIndexMerge: new (specJson: string, cache: WasmFooterCacheLike) => WasmIndexMergeLike;
  WasmRowMerge?: new (specJson: string) => WasmRowMergeLike;
  WasmIndexRunBuilder: new (schemaJson: string, budgetBytes?: number | null) => WasmIndexRunBuilderLike;
  WasmIndexExecution: new (
    kind: "query" | "aggregate" | "count",
    schemaJson: string,
    specJson: string,
    syncFilterJson: string | null | undefined,
    limitsJson: string | null | undefined,
  ) => WasmIndexExecutionLike;
}

/** True when the bundle exports the server's search index. */
export function hasSearchIndex(wasm: unknown): wasm is SyncbaseIndexWasm {
  const w = wasm as Partial<SyncbaseIndexWasm> | null;
  return !!w && typeof w.indexConsolidate === "function" && typeof w.WasmIndexMerge === "function";
}

/**
 * Footer caches per (WASM module, storage root): footers of immutable objects
 * never go stale. Only index compaction uses these: a merge adds the footers
 * it read here, not to the footer caches of queries (`EdgeIndexCaches`).
 */
/** Default budget of the decoded blocks and lists the query path keeps (`decodedCachesFor`). */
export const DEFAULT_DECODED_CACHE_BYTES = 32 * 1024 * 1024;

const decodedCaches = new WeakMap<object, { caches: WasmReadCachesLike; budgetBytes: number }>();

/**
 * The decoded index blocks, posting lists and data blocks the query path keeps across requests:
 * one set per WASM instance (their memory is its linear memory), shared by every reader and
 * storage root. A query whose lists are in it fetches and decodes nothing. `undefined` for a
 * bundle without them.
 */
export function decodedCachesFor(wasm: SyncbaseIndexWasm): WasmReadCachesLike | undefined {
  if (!wasm.WasmReadCaches) return undefined;
  let entry = decodedCaches.get(wasm);
  if (!entry) {
    entry = { caches: new wasm.WasmReadCaches(DEFAULT_DECODED_CACHE_BYTES), budgetBytes: DEFAULT_DECODED_CACHE_BYTES };
    decodedCaches.set(wasm, entry);
  }
  return entry.budgetBytes > 0 ? entry.caches : undefined;
}

/**
 * Set the budget of {@link decodedCachesFor} (up to a quarter each for index blocks and posting
 * lists, the rest for data blocks; 0 turns them off). What was kept under another budget is dropped.
 * A server with memory to spare raises it; a Cloudflare isolate keeps the default.
 */
export function setDecodedCacheBytes(wasm: SyncbaseIndexWasm, budgetBytes: number): void {
  if (!wasm.WasmReadCaches) return;
  const current = decodedCaches.get(wasm);
  if (current?.budgetBytes === budgetBytes) return;
  current?.caches.free?.();
  decodedCaches.set(wasm, { caches: new wasm.WasmReadCaches(budgetBytes), budgetBytes });
}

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

/** Store key of an object key the engine uses (`index/<id>.sbidx` or a segment id). */
export function storeKeyOf(prefix: string, rustKey: string): string {
  return rustKey.startsWith("index/") ? `${prefix}/${rustKey}` : `${prefix}/segments/${rustKey}.sbseg`;
}

/** Contents of the immutable `manifests/idx-<id>.json` named by `ManifestIndex.levels` (the engine's `IndexLevels`). */
export interface IndexLevelsObject {
  formatVersion: 2;
  kind: "index";
  /** Files (in key order) of every run `manifest.json` lists without files, by run id. */
  runs: Record<string, IndexFileMeta[]>;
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
  private readonly _entries = new Map<string, IndexLevelsObject>();
  constructor(readonly maxEntries = 16) {}
  get(key: string): IndexLevelsObject | undefined {
    return this._entries.get(key);
  }
  set(key: string, levels: IndexLevelsObject): void {
    this._entries.delete(key);
    this._entries.set(key, levels);
    while (this._entries.size > this.maxEntries) {
      const oldest = this._entries.keys().next();
      if (oldest.done) break;
      this._entries.delete(oldest.value);
    }
  }
}

const defaultLevelsCaches = new WeakMap<object, IndexLevelsCache>();

function levelsCacheFor(store: object, cache?: IndexLevelsCache): IndexLevelsCache {
  if (cache) return cache;
  let c = defaultLevelsCaches.get(store);
  if (!c) {
    c = new IndexLevelsCache();
    defaultLevelsCaches.set(store, c);
  }
  return c;
}

/** The levels object a manifest names, or `null` when it names none. */
export async function resolveIndexLevels(
  store: { get(key: string): Promise<{ text(): Promise<string> } | "not-modified" | null> },
  index: ManifestIndex,
  cache?: IndexLevelsCache,
): Promise<IndexLevelsObject | null> {
  if (!index.levels) return null;
  const c = levelsCacheFor(store, cache);
  const hit = c.get(index.levels);
  if (hit) return hit;
  const obj = await store.get(index.levels);
  if (!obj || obj === "not-modified") throw new IndexLevelsMissingError(index.levels);
  const parsed = JSON.parse(await obj.text()) as Partial<IndexLevelsObject>;
  const levels: IndexLevelsObject = {
    formatVersion: 2,
    kind: "index",
    runs: parsed.runs && typeof parsed.runs === "object" ? parsed.runs : {},
  };
  c.set(index.levels, levels);
  return levels;
}

/** Every index file a manifest names: the inline runs' and the levels object's. */
export function indexFilesOf(index: ManifestIndex, levels: IndexLevelsObject | null): IndexFileMeta[] {
  return index.runs.flatMap((r) => (r.files && r.files.length > 0 ? r.files : (levels?.runs[r.id] ?? [])));
}

/** Of an object that is written once. */
export const IMMUTABLE_METADATA = { contentType: "application/octet-stream", cacheControl: "public, max-age=31536000, immutable" };

/**
 * Upload one immutable `manifests/idx-<id>.json` and return its key and size.
 * With `cache`, the parsed object goes straight into it, so the next step
 * does not read it back.
 */
export async function writeIndexLevels(
  store: ObjectStoreLike,
  prefix: string,
  id: string,
  levels: IndexLevelsObject,
  cache?: IndexLevelsCache,
): Promise<{ key: string; bytes: number }> {
  const key = `${prefix}/manifests/idx-${id}.json`;
  const body = JSON.stringify(levels);
  const res = await store.put(key, body, {
    httpMetadata: { contentType: "application/json", cacheControl: "public, max-age=31536000, immutable" },
    onlyIf: { absent: true },
  });
  if (res === "conflict") throw new Error(`index levels id collision: ${key}`);
  levelsCacheFor(store, cache).set(key, levels);
  return { key, bytes: body.length };
}

export async function putIndexFile(
  store: ObjectStoreLike,
  prefix: string,
  id: string,
  bytes: Uint8Array,
): Promise<string> {
  const key = indexObjectKey(prefix, id);
  await store.put(key, bytes, { httpMetadata: IMMUTABLE_METADATA });
  return key;
}

/** How much of a merged file the engine gives out at once. Its own memory never shrinks, so it holds little. */
export const MERGE_PART_BYTES = 1024 * 1024;

/** Bytes read by `fetchRanges`, for tests and benchmarks. */
export interface RangeReadStats {
  requests: number;
  bytes: number;
}

/** What `fetchRanges` needs of a store: ranged GETs (an `ObjectStoreLike` or an `R2BucketLike`). */
export interface RangeReadStore {
  get(
    key: string,
    options?: { range?: { offset: number; length: number } },
  ): Promise<{ arrayBuffer(): Promise<ArrayBuffer> } | "not-modified" | null>;
}

/**
 * Ranges of one object that lie at most this far apart are read as one request. A scan asks
 * for a run of consecutive blocks (5,000 rows in 834 blocks of 0.5 KB, a posting list in 193
 * blocks), and a request costs far more than the bytes between two blocks: a round trip each,
 * and on Cloudflare Workers a subrequest of the 50 a request on the Free plan may make.
 */
export const RANGE_MERGE_GAP_BYTES = 64 * 1024;
/** A merged request is at most this long (a range longer than this is still read whole). */
export const RANGE_MERGE_MAX_BYTES = 8 * 1024 * 1024;

/**
 * Fetch every requested range in parallel (one round trip), through `cache`
 * when given, as `role` may use it (default `"main"`, see `cachePolicy`).
 * Never reads a whole object. Ranges of one object that touch or lie close
 * together are one request (`RANGE_MERGE_GAP_BYTES`); the cache holds each
 * requested range under its own key all the same. `stats` counts the requests
 * made and the bytes they returned, the gaps included. `storeKey` maps a
 * requested key to its object key (default: `storeKeyOf(prefix, key)`).
 */
export async function fetchRanges(
  store: RangeReadStore,
  prefix: string,
  requests: readonly BlockRequest[],
  options: {
    cache?: SegmentBlockCache;
    role?: CacheRole;
    stats?: RangeReadStats;
    storeKey?: (key: string) => string;
  } = {},
): Promise<Uint8Array[]> {
  const { stats } = options;
  const cache = cacheForRole(options.cache, options.role ?? "main");
  const toStoreKey = options.storeKey ?? ((k: string) => storeKeyOf(prefix, k));
  const out = new Array<Uint8Array>(requests.length);
  // The ranges the cache does not hold, by object.
  const missing = new Map<string, Array<{ at: number; offset: number; len: number }>>();
  await Promise.all(
    requests.map(async (r, at) => {
      const key = toStoreKey(r.key);
      const hit = cache ? await cache.get(`${key}#${r.offset}+${r.len}`) : undefined;
      if (hit) {
        out[at] = hit;
        return;
      }
      let list = missing.get(key);
      if (!list) missing.set(key, (list = []));
      list.push({ at, offset: r.offset, len: r.len });
    }),
  );
  const reads: Promise<void>[] = [];
  for (const [key, list] of missing) {
    list.sort((a, b) => a.offset - b.offset);
    for (let i = 0; i < list.length; ) {
      const start = list[i]!.offset;
      let end = start + list[i]!.len;
      let j = i + 1;
      while (j < list.length) {
        const next = list[j]!;
        const nextEnd = Math.max(end, next.offset + next.len);
        if (next.offset > end + RANGE_MERGE_GAP_BYTES || nextEnd - start > RANGE_MERGE_MAX_BYTES) break;
        end = nextEnd;
        j++;
      }
      const run = list.slice(i, j);
      i = j;
      reads.push(
        (async () => {
          const obj = await store.get(key, { range: { offset: start, length: end - start } });
          if (!obj || obj === "not-modified") throw new IndexObjectMissingError(key);
          const bytes = new Uint8Array(await obj.arrayBuffer());
          if (bytes.byteLength !== end - start) {
            throw new Error(`range ${key}@${start}+${end - start} returned ${bytes.byteLength} bytes`);
          }
          if (stats) {
            stats.requests++;
            stats.bytes += bytes.byteLength;
          }
          for (const r of run) {
            // A copy, so a cached range does not keep the whole response alive.
            const part = run.length === 1 ? bytes : bytes.slice(r.offset - start, r.offset - start + r.len);
            out[r.at] = part;
            if (cache) await cache.set(`${key}#${r.offset}+${r.len}`, part);
          }
        })(),
      );
    }
  }
  await Promise.all(reads);
  return out;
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
 * Drive an `IndexMergeJob` of the engine (`specJson` from `indexJobMergeSpec` or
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
  slice?: CompactionSliceBudget;
}): Promise<{
  outputs: IndexFileMeta[];
  stats: MergeStats | null;
  io: MergeIo;
  bytesWritten: number;
  pausedAfterKey: PostingKey | null;
}> {
  const { wasm, store, prefix, slice } = params;
  const job = new wasm.WasmIndexMerge(
    store.upload ? JSON.stringify({ ...JSON.parse(params.specJson), partBytes: MERGE_PART_BYTES }) : params.specJson,
    params.footerCache,
  );
  let file: PartWriter | undefined;
  const outputs: IndexFileMeta[] = [];
  let bytesWritten = 0;
  let sliceBytesRead = 0;
  let sliceRequests = 0;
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
        // No block cache: a merge reads its inputs once, in windows no query asks for.
        blobs = await fetchRanges(store, prefix, reqs);
        sliceRequests += reqs.length;
        for (const b of blobs) sliceBytesRead += b.byteLength;
        reqsJson = step[1] as string;
      } else if (kind === "part") {
        file ??= new PartWriter(store, indexObjectKey(prefix, step[1] as string), IMMUTABLE_METADATA);
        await file.write(step[2] as Uint8Array);
      } else if (kind === "output") {
        const meta = JSON.parse(step[1] as string) as IndexFileMeta;
        file ??= new PartWriter(store, indexObjectKey(prefix, meta.id), IMMUTABLE_METADATA);
        await file.write(step[2] as Uint8Array);
        params.uploaded.push(file.key);
        await file.finish();
        bytesWritten += file.size;
        sliceRequests += file.requests;
        file = undefined;
        outputs.push(meta);
        if (
          slice &&
          ((slice.maxOutputs !== undefined && outputs.length >= slice.maxOutputs) ||
            (slice.maxBytes !== undefined && sliceBytesRead + bytesWritten >= slice.maxBytes) ||
            (slice.maxRequests !== undefined && sliceRequests >= slice.maxRequests))
        ) {
          job.absorbInto(params.footerCache);
          return {
            outputs,
            stats: null,
            io: JSON.parse(job.ioJson()) as MergeIo,
            bytesWritten,
            pausedAfterKey: meta.maxKey,
          };
        }
      } else {
        job.absorbInto(params.footerCache);
        return {
          outputs,
          stats: JSON.parse(step[1] as string) as MergeStats,
          io: JSON.parse(job.ioJson()) as MergeIo,
          bytesWritten,
          pausedAfterKey: null,
        };
      }
    }
  } catch (err) {
    await file?.abort();
    throw err;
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

/** Build the L0 segment and L0 index file of one consolidation in the engine. */
export function consolidateIndex(
  wasm: SyncbaseIndexWasm,
  params: {
    schemaJson: string;
    index: ManifestIndex;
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

/** A row the index does not hold yet (the engine's `TailRow`). */
export interface IndexTailRow {
  /** Full current state, tombstones included. */
  key: RowKey;
  row: RowState;
  /** Document id of the flushed version this row supersedes, if any. */
  flushedDocId: number | null;
  /** Token counts of that flushed version's full-text fields (keeps statistics exact). */
  flushedLens?: Record<string, number>;
}

/**
 * The unflushed rows of one partition (`WorkspaceSequencer.readTail`) with
 * the `flushedSeq` of the manifest their `flushedDocId`s belong to.
 */
export interface TailSnapshot {
  rows: IndexTailRow[];
  flushedSeq: number;
  headSeq: number;
  /**
   * How `rows` differ from the `rows` of an earlier snapshot of the same source (`base`, the
   * same array): rows written since (`upserts`) and rows that left (`removed`). A reader whose
   * tail holds `base` applies only these (`WasmTail.apply`); any other reads `rows`.
   */
  delta?: TailDelta;
}

export interface TailDelta {
  base: readonly IndexTailRow[];
  upserts: readonly IndexTailRow[];
  removed: readonly RowKey[];
}

/**
 * The engine manifest the executor reads: every row segment and every run
 * (oldest first) with its files.
 */
export function executorManifestJson(
  wasm: SyncbaseIndexWasm,
  params: {
    segments: readonly SegmentMeta[];
    index: ManifestIndex;
    levels: IndexLevelsObject | null;
    flushedSeq: number;
    schemaVersion: number;
  },
): string {
  return wasm.indexExecutorManifest(
    JSON.stringify(params.segments),
    JSON.stringify(params.index),
    JSON.stringify(params.levels),
    params.flushedSeq,
    params.schemaVersion,
  );
}

export type IndexStep<T> = { need: BlockRequest[]; requestsJson: string } | { done: T };

/** `"<i>:<key>"` of a request: partition position and the key under its root. */
export function splitPartitionKey(key: string): { partition: number; key: string } {
  const at = key.indexOf(":");
  if (at <= 0) throw new Error(`range key ${key} names no partition`);
  return { partition: Number(key.slice(0, at)), key: key.slice(at + 1) };
}

/**
 * Typed handle on a `PartitionedExecution` of the engine: one query, count or
 * aggregate over one or more partitions (storage roots). Add every
 * partition, then `step(blobs)` with the bytes of the previous `need` (in
 * order) until done; the result is the wire `QueryResult` /
 * `AggregateResult` / count JSON (parse with `fromWire*`). Requested keys
 * are `"<i>:<key>"` (`splitPartitionKey`).
 */
export class IndexQueryExecution {
  private readonly _exec: WasmIndexExecutionLike;
  private _pending = "";
  private _partitions = 0;

  constructor(
    wasm: SyncbaseIndexWasm,
    params: {
      kind: "query" | "aggregate" | "count";
      schemaJson: string;
      /** Wire `QuerySpec` JSON (`toWireQuerySpec`). */
      specJson: string;
      syncFilterJson?: string | null;
      limitsJson?: string | null;
    },
  ) {
    this._exec = new wasm.WasmIndexExecution(
      params.kind,
      params.schemaJson,
      params.specJson,
      params.syncFilterJson ?? null,
      params.limitsJson ?? null,
    );
  }

  /**
   * Add partition `id` (position = number of partitions added before). With `kept` the
   * partition uses what the host kept from earlier executions: its manifest parsed, the
   * decoded blocks and lists under `namespace` (its storage prefix: object keys are unique
   * within a prefix only), and `kept.tail`, which holds `tail` indexed (`updateWasmTail`).
   */
  addPartition(
    id: string,
    manifestJson: string,
    tail: readonly IndexTailRow[],
    footerCache: WasmFooterCacheLike,
    kept?: { manifest: WasmExecutorManifestLike; caches: WasmReadCachesLike; namespace: string; tail?: WasmTailLike },
  ): number {
    if (kept?.tail && this._exec.addPartitionTail) {
      this._exec.addPartitionTail(id, kept.manifest, kept.tail, footerCache, kept.caches, kept.namespace);
    } else if (kept && this._exec.addPartitionCached) {
      this._exec.addPartitionCached(id, kept.manifest, tailRowsJson(tail), footerCache, kept.caches, kept.namespace);
    } else {
      this._exec.addPartition(id, manifestJson, tailRowsJson(tail), footerCache);
    }
    return this._partitions++;
  }

  /** `done` is JSON text, or the response's `SBW1` bytes after `clientWire`. */
  step(blobs: Uint8Array[] = []): IndexStep<string | Uint8Array<ArrayBuffer>> {
    const [kind, out] = this._exec.step(this._pending, blobs);
    if (kind === "need") {
      const json = out as string;
      this._pending = json;
      return { need: JSON.parse(json) as BlockRequest[], requestsJson: json };
    }
    this._pending = "";
    return { done: out };
  }

  /**
   * Make a query or aggregate finish (`done`) with the JSON text of its HTTP response,
   * `JSON.stringify({ ...fromWireQueryResult(result), headSeq }, bytesAsU8)` (or the aggregate's),
   * written by the engine. `false` for a bundle without it: `done` stays the wire result.
   */
  clientJson(headSeq: number): boolean {
    if (!this._exec.setClientJson) return false;
    this._exec.setClientJson(headSeq);
    return true;
  }

  /**
   * `clientJson`, finishing with the bytes `encodeWire` writes for that object instead (the
   * `SBW1` body of an `application/x-syncbase-bin` response). `false` for a bundle without it.
   */
  clientWire(headSeq: number): boolean {
    if (!this._exec.setClientWire) return false;
    this._exec.setClientWire(headSeq);
    return true;
  }

  /** `IndexExplain` JSON with `text`: dry before the first step, actual I/O once done. */
  explain(): Record<string, unknown> & { text: string } {
    return JSON.parse(this._exec.explainJson()) as Record<string, unknown> & { text: string };
  }

  /** Keep the footers partition `i` read in its root's cache. */
  keepFooters(partition: number, cache: WasmFooterCacheLike): void {
    this._exec.absorbInto(partition, cache);
  }

  free(): void {
    this._exec.free?.();
  }
}

/**
 * Make `tail` hold exactly `rows`. With `delta` (whose `base` must be the rows `tail` holds), only
 * the rows it names are written, when the bundle can.
 */
export function updateWasmTail(tail: WasmTailLike, rows: readonly IndexTailRow[], delta?: TailDelta): void {
  if (delta && tail.apply) {
    tail.apply(tailRowsJson(delta.upserts), delta.removed.length > 0 ? JSON.stringify(delta.removed) : "");
    return;
  }
  tail.update(tailRowsJson(rows));
}

function tailRowsJson(tail: readonly IndexTailRow[]): string {
  if (tail.length === 0) return "";
  return JSON.stringify(
    tail.map((t) => ({
      key: t.key,
      row: rowStateToRustJson(t.row),
      flushedDocId: t.flushedDocId,
      ...(t.flushedLens && Object.keys(t.flushedLens).length > 0 ? { flushedLens: t.flushedLens } : {}),
    })),
  );
}
