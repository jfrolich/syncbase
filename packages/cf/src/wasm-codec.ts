import {
  type AggregateResult,
  type DeclarativeMigration,
  type ExplainReport,
  type QueryResult,
  type QuerySpec,
  type RowKey,
  type RowState,
  type RustRowStateJson,
  type RustWasmModule,
  type ScanIndexRangeOptions,
  type SchemaDescriptor,
  type WireAggregateResult,
  type WireQueryResult,
  fromWireAggregateResult,
  fromWireExplainReport,
  fromWireQueryResult,
  isRowDeleted,
  rowStateToRustJson,
  rustJsonToRowState,
  toWireQuerySpec,
  tokenizeFullText,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { JsonFallbackSegmentCodec, type R2BucketLike, type SegmentCodec } from "./bindings.ts";
import { type SegmentBlockCache, segmentBlockCacheKey } from "./object-store.ts";

/**
 * Structural interface matching the compiled Rust `syncbase-wasm` stateless
 * segment building, range-read decoding, and streaming compaction exports.
 */
export interface SyncbaseWasmCodecModule {
  buildSegmentFromRows(
    schemaJson: string,
    rowsJson: string,
    segmentId: string,
    level: number,
    blockSize?: number | null,
  ): Uint8Array;
  buildSegmentFromRowsWithVersion?(
    schemaJson: string,
    rowsJson: string,
    segmentId: string,
    level: number,
    blockSize: number | null | undefined,
    schemaVersion: number,
  ): Uint8Array;
  decodeSegmentTrailer(trailer32: Uint8Array): string;
  decodeSegmentFooterBytes(footerBytes: Uint8Array, expectedCrc32: number): string;
  decodeDataBlockBytes(
    blockBytes: Uint8Array,
    expectedCrc32: number,
    compressed?: boolean,
    version?: number | null,
  ): string;
  decodePostingBlockBytes(blockBytes: Uint8Array, expectedCrc32: number, compressed?: boolean): string;
  readAllSegmentRows(segmentBytes: Uint8Array): string;
  querySegmentIndex(
    segmentBytes: Uint8Array,
    model: string,
    indexName: string,
    keyValue: string,
  ): string;
  compactSegmentBlobs(
    schemaJson: string,
    blobs: Uint8Array[],
    tombstoneWatermark: bigint,
    outSegmentId: string,
    targetLevel: number,
  ): Uint8Array;
  compactSegmentBlobsWithMigrations?(
    schemaJson: string,
    blobs: Uint8Array[],
    tombstoneWatermark: bigint,
    outSegmentId: string,
    targetLevel: number,
    targetSchemaVersion: number,
    migrationsJson: string,
  ): Uint8Array;
  executeDeclarativeQueryOnSegments?(
    schemaJson: string,
    segmentBlobs: Uint8Array[],
    hotRowsJson: string,
    specJson: string,
    filterJson?: string | null,
  ): string;
  executeDeclarativeAggregateOnSegments?(
    schemaJson: string,
    segmentBlobs: Uint8Array[],
    hotRowsJson: string,
    specJson: string,
    filterJson?: string | null,
  ): string;
  explainDeclarativeQueryOnSegments?(
    schemaJson: string,
    segmentBlobs: Uint8Array[],
    hotRowsJson: string,
    specJson: string,
    filterJson: string | null | undefined,
    analyze: boolean,
  ): string;
}

interface RustTrailer {
  footerOffset: number;
  footerLen: number;
  footerCrc32: number;
}

interface RustDataBlockEntry {
  min_key: RowKey;
  max_key: RowKey;
  offset: number;
  len: number;
  crc32: number;
  row_count: number;
  /** LZ4 block (SBSEG v2); absent/false for v1 segments. */
  compressed?: boolean;
}

interface RustPostingKey {
  model: string;
  index_name: string;
  key_value: string;
}

interface RustPostingBlockEntry {
  min_key: RustPostingKey;
  max_key: RustPostingKey;
  offset: number;
  len: number;
  crc32: number;
  /** LZ4 block (SBSEG v2); absent/false for v1 segments. */
  compressed?: boolean;
}

interface RustSegmentFooter {
  version: number;
  min_seq: number;
  max_seq: number;
  row_count: number;
  data_blocks: RustDataBlockEntry[];
  posting_blocks: RustPostingBlockEntry[];
  sync_groups: string[];
  /** v5+ split-block Bloom filter over every row key (`seed` loses precision in JSON; see `bloomSeed`). */
  key_bloom?: { seed: number; lanes: number[] } | null;
  /** Exact `key_bloom.seed`, parsed from the footer JSON text. */
  bloomSeed?: bigint;
}

/** Thrown by `getRawRowsRange` when the segment object is gone (e.g. deleted by compaction). */
export class SegmentObjectMissingError extends Error {
  readonly objectKey: string;
  constructor(objectKey: string) {
    super(`segment object not found: ${objectKey}`);
    this.name = "SegmentObjectMissingError";
    this.objectKey = objectKey;
  }
}

const U64 = (1n << 64n) - 1n;
const BLOOM_SALT = [
  0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];
const bloomUtf8 = new TextEncoder();

function splitmix64(input: bigint): bigint {
  let z = (input + 0x9e3779b97f4a7c15n) & U64;
  z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & U64;
  z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & U64;
  return z ^ (z >> 31n);
}

/** Port of `syncbase_core::query::bloom::row_key_hash` (seeded SplitMix64 over `u32 len(model) || model || id`). */
function rowKeyBloomHash(seed: bigint, key: RowKey): bigint {
  const model = bloomUtf8.encode(key.model);
  const id = bloomUtf8.encode(key.id);
  const bytes = new Uint8Array(4 + model.length + id.length);
  new DataView(bytes.buffer).setUint32(0, model.length, true);
  bytes.set(model, 4);
  bytes.set(id, 4 + model.length);

  let h = splitmix64(seed ^ ((BigInt(bytes.length) * 0xff51afd7ed558ccdn) & U64));
  const full = bytes.length - (bytes.length % 8);
  const view = new DataView(bytes.buffer);
  for (let i = 0; i < full; i += 8) {
    h = splitmix64(h ^ view.getBigUint64(i, true));
  }
  if (full < bytes.length) {
    let word = 0n;
    for (let i = bytes.length - 1; i >= full; i--) word = (word << 8n) | BigInt(bytes[i]!);
    h = splitmix64(h ^ word ^ 0x8000000000000000n);
  }
  return splitmix64(h);
}

/**
 * `false` when the segment definitely holds no row (live or tombstone) for
 * `key`: outside the data-block key span or rejected by the v5 key Bloom
 * filter. Mirrors `SegmentFooter::may_contain_key`.
 */
function footerMayContainKey(footer: RustSegmentFooter, key: RowKey): boolean {
  const blocks = footer.data_blocks;
  if (blocks.length === 0) return false;
  if (cmpRowKey(key, blocks[0]!.min_key) < 0) return false;
  if (cmpRowKey(key, blocks[blocks.length - 1]!.max_key) > 0) return false;
  const bloom = footer.key_bloom;
  if (!bloom || footer.bloomSeed === undefined) return true;
  const lanes = bloom.lanes;
  if (lanes.length === 0) return false;
  const hash = rowKeyBloomHash(footer.bloomSeed, key);
  const numBlocks = BigInt(lanes.length / 8);
  const base = Number(((hash >> 32n) * numBlocks) >> 32n) * 8;
  const x = Number(hash & 0xffffffffn);
  for (let lane = 0; lane < 8; lane++) {
    const bit = (Math.imul(x, BLOOM_SALT[lane]!) >>> 0) >>> 27;
    if (((lanes[base + lane]! >>> bit) & 1) === 0) return false;
  }
  return true;
}

/** Index of the data block whose `[min_key, max_key]` holds `key`, or -1 (binary search). */
function findDataBlock(blocks: RustDataBlockEntry[], key: RowKey): number {
  let lo = 0;
  let hi = blocks.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const block = blocks[mid]!;
    if (cmpRowKey(key, block.min_key) < 0) hi = mid - 1;
    else if (cmpRowKey(key, block.max_key) > 0) lo = mid + 1;
    else return mid;
  }
  return -1;
}

export interface RangeReadableSegmentCodec extends SegmentCodec {
  queryIndexRange(
    r2: R2BucketLike,
    r2Key: string,
    model: string,
    indexName: string,
    keyValue: string,
  ): Promise<Array<{ key: RowKey; row: RowState }>>;

  /**
   * Serve an index range or composite-prefix query via HTTP Range reads on
   * ONLY the overlapping posting & data blocks in an R2 `SBSEG001` segment.
   */
  queryIndexBoundsRange?(
    r2: R2BucketLike,
    r2Key: string,
    model: string,
    indexName: string,
    options?: ScanIndexRangeOptions,
  ): Promise<Array<{ key: RowKey; row: RowState; indexValue: string }>>;

  /**
   * Serve a multi-token full-text search via HTTP Range reads on ONLY the
   * exact `__ft:<fieldName>` posting blocks for the query tokens.
   */
  queryFullTextRange?(
    r2: R2BucketLike,
    r2Key: string,
    model: string,
    fieldName: string,
    query: string,
    limit?: number,
  ): Promise<Array<{ key: RowKey; row: RowState }>>;

  /**
   * Point lookups: the RAW stored state of each of `keys` found in the
   * segment, tombstones included (nothing is filtered, unlike
   * `queryIndexRange`). Reads only the footer (cached) and the data blocks
   * holding the keys, skipping keys the footer's key span or key Bloom filter
   * rules out. `cache` (or the codec's own `blockCache`) holds the immutable
   * trailer, footer and data block bytes. Throws `SegmentObjectMissingError`
   * when the segment object does not exist.
   */
  getRawRowsRange?(
    r2: R2BucketLike,
    r2Key: string,
    keys: readonly RowKey[],
    cache?: SegmentBlockCache,
  ): Promise<Array<{ key: RowKey; row: RowState }>>;

  /** Smallest and largest row key of a segment, from its footer (null for an empty or missing segment). */
  readSegmentKeyBounds?(
    r2: R2BucketLike,
    r2Key: string,
    cache?: SegmentBlockCache,
  ): Promise<{ minKey: RowKey; maxKey: RowKey } | null>;

  compactBlobs(
    schema: SchemaDescriptor,
    blobs: Uint8Array[],
    tombstoneWatermark: number,
    outSegmentId: string,
    targetLevel: number,
  ): Uint8Array;

  compactBlobsWithMigrations?(
    schema: SchemaDescriptor,
    blobs: Uint8Array[],
    tombstoneWatermark: number,
    outSegmentId: string,
    targetLevel: number,
    targetSchemaVersion: number,
    migrations: readonly DeclarativeMigration[],
  ): Uint8Array;
}

export function isRangeReadableCodec(
  codec: SegmentCodec,
): codec is RangeReadableSegmentCodec {
  return typeof (codec as Partial<RangeReadableSegmentCodec>).queryIndexRange === "function";
}

function cmpRowKey(a: RowKey, b: RowKey): number {
  return a.model < b.model ? -1 : a.model > b.model ? 1 : a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

function cmpPostingKey(a: RustPostingKey, b: RustPostingKey): number {
  if (a.model !== b.model) return a.model < b.model ? -1 : 1;
  if (a.index_name !== b.index_name) return a.index_name < b.index_name ? -1 : 1;
  if (a.key_value !== b.key_value) return a.key_value < b.key_value ? -1 : 1;
  return 0;
}

/**
 * Create a production `RangeReadableSegmentCodec` backed by the compiled Rust
 * `syncbase-wasm` `SBSEG001` binary segment engine.
 */
export function createWasmSegmentCodec(
  wasm: SyncbaseWasmCodecModule,
  options?: { blockSize?: number; blockCache?: SegmentBlockCache },
): RangeReadableSegmentCodec {
  // Scope parsed footers to the bucket instance so two buckets sharing a codec
  // never collide on identical segment keys (e.g. multi-tenant or tests).
  const footerCaches = new WeakMap<R2BucketLike, Map<string, RustSegmentFooter>>();
  const MAX_FOOTERS_PER_BUCKET = 2_048;
  const defaultBlockCache = options?.blockCache;

  function getBucketFooterCache(r2: R2BucketLike): Map<string, RustSegmentFooter> {
    let cache = footerCaches.get(r2);
    if (!cache) {
      cache = new Map();
      footerCaches.set(r2, cache);
    }
    return cache;
  }

  /** Range read through `cache` (segment bytes are immutable, so a hit is always valid). */
  async function readCached(
    r2: R2BucketLike,
    r2Key: string,
    cache: SegmentBlockCache | undefined,
    cacheKey: string,
    range: { offset?: number; length?: number; suffix?: number },
  ): Promise<Uint8Array | null> {
    if (cache) {
      const hit = await cache.get(cacheKey);
      if (hit) return hit;
    }
    const obj = await r2.get(r2Key, { range });
    if (!obj) return null;
    const bytes = new Uint8Array(await obj.arrayBuffer());
    if (cache) await cache.set(cacheKey, bytes);
    return bytes;
  }

  async function loadFooter(
    r2: R2BucketLike,
    r2Key: string,
    cache: SegmentBlockCache | undefined = defaultBlockCache,
  ): Promise<RustSegmentFooter | null> {
    const footerCache = getBucketFooterCache(r2);
    const cached = footerCache.get(r2Key);
    if (cached) return cached;

    const trailerBytes = await readCached(
      r2,
      r2Key,
      cache,
      segmentBlockCacheKey(r2Key, "trailer"),
      { suffix: 32 },
    );
    if (!trailerBytes) return null;
    const trailer = JSON.parse(wasm.decodeSegmentTrailer(trailerBytes)) as RustTrailer;

    const footerBytes = await readCached(
      r2,
      r2Key,
      cache,
      segmentBlockCacheKey(r2Key, "footer", trailer.footerOffset, trailer.footerLen),
      { offset: trailer.footerOffset, length: trailer.footerLen },
    );
    if (!footerBytes) return null;
    const footerJson = wasm.decodeSegmentFooterBytes(footerBytes, trailer.footerCrc32);
    const footer = JSON.parse(footerJson) as RustSegmentFooter;
    // The u64 seed does not survive `JSON.parse`; read its exact digits.
    const seed = /"key_bloom":\{"seed":(\d+)/.exec(footerJson);
    if (seed) footer.bloomSeed = BigInt(seed[1]!);
    if (footerCache.size >= MAX_FOOTERS_PER_BUCKET) {
      const oldest = footerCache.keys().next();
      if (!oldest.done) footerCache.delete(oldest.value);
    }
    footerCache.set(r2Key, footer);
    return footer;
  }

  async function fetchRowsByKeys(
    r2: R2BucketLike,
    r2Key: string,
    footer: RustSegmentFooter,
    keys: RowKey[],
  ): Promise<Array<{ key: RowKey; row: RowState }>> {
    const byBlock = new Map<RustDataBlockEntry, Set<string>>();
    for (const key of keys) {
      for (const block of footer.data_blocks) {
        if (cmpRowKey(key, block.min_key) >= 0 && cmpRowKey(key, block.max_key) <= 0) {
          let set = byBlock.get(block);
          if (!set) {
            set = new Set();
            byBlock.set(block, set);
          }
          set.add(`${key.model}\x1f${key.id}`);
          break;
        }
      }
    }

    const out: Array<{ key: RowKey; row: RowState }> = [];
    for (const [block, wanted] of byBlock) {
      const obj = await r2.get(r2Key, { range: { offset: block.offset, length: block.len } });
      if (!obj) continue;
      const bytes = new Uint8Array(await obj.arrayBuffer());
      const decoded = JSON.parse(
        wasm.decodeDataBlockBytes(bytes, block.crc32, block.compressed ?? false, footer.version),
      ) as Array<[RowKey, RustRowStateJson]>;
      for (const [k, rawRow] of decoded) {
        if (wanted.has(`${k.model}\x1f${k.id}`)) {
          const row = rustJsonToRowState(rawRow);
          if (!isRowDeleted(row)) {
            out.push({ key: k, row });
          }
        }
      }
    }
    return out;
  }

  return {
    buildSegment(schema, rows, segmentId, level, schemaVersion) {
      const pairs = rows.map(({ key, row }) => [key, rowStateToRustJson(row)]);
      if (wasm.buildSegmentFromRowsWithVersion && schemaVersion !== undefined) {
        return wasm.buildSegmentFromRowsWithVersion(
          JSON.stringify(schema),
          JSON.stringify(pairs),
          segmentId,
          level,
          options?.blockSize ?? null,
          schemaVersion,
        );
      }
      return wasm.buildSegmentFromRows(
        JSON.stringify(schema),
        JSON.stringify(pairs),
        segmentId,
        level,
        options?.blockSize ?? null,
      );
    },

    readRows(segmentBytes) {
      const pairs = JSON.parse(wasm.readAllSegmentRows(segmentBytes)) as Array<
        [RowKey, RustRowStateJson]
      >;
      return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
    },

    queryIndex(segmentBytes, model, indexName, keyValue) {
      if (indexName === "id") {
        return this.readRows(segmentBytes).filter(
          ({ key }) => key.model === model && key.id === keyValue,
        );
      }
      const pairs = JSON.parse(
        wasm.querySegmentIndex(segmentBytes, model, indexName, keyValue),
      ) as Array<[RowKey, RustRowStateJson]>;
      return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
    },

    async getRawRowsRange(r2, r2Key, keys, cache = defaultBlockCache) {
      if (keys.length === 0) return [];
      const footer = await loadFooter(r2, r2Key, cache);
      if (!footer) throw new SegmentObjectMissingError(r2Key);

      const byBlock = new Map<number, Set<string>>();
      for (const key of keys) {
        if (!footerMayContainKey(footer, key)) continue;
        const idx = findDataBlock(footer.data_blocks, key);
        if (idx < 0) continue;
        let wanted = byBlock.get(idx);
        if (!wanted) {
          wanted = new Set();
          byBlock.set(idx, wanted);
        }
        wanted.add(`${key.model}\x1f${key.id}`);
      }

      const perBlock = await Promise.all(
        Array.from(byBlock, async ([idx, wanted]) => {
          const block = footer.data_blocks[idx]!;
          const bytes = await readCached(
            r2,
            r2Key,
            cache,
            segmentBlockCacheKey(r2Key, "block", block.offset, block.len),
            { offset: block.offset, length: block.len },
          );
          if (!bytes) throw new SegmentObjectMissingError(r2Key);
          const decoded = JSON.parse(
            wasm.decodeDataBlockBytes(bytes, block.crc32, block.compressed ?? false, footer.version),
          ) as Array<[RowKey, RustRowStateJson]>;
          const found: Array<{ key: RowKey; row: RowState }> = [];
          for (const [k, rawRow] of decoded) {
            if (wanted.has(`${k.model}\x1f${k.id}`)) {
              found.push({ key: k, row: rustJsonToRowState(rawRow) });
            }
          }
          return found;
        }),
      );
      return perBlock.flat();
    },

    async readSegmentKeyBounds(r2, r2Key, cache = defaultBlockCache) {
      const footer = await loadFooter(r2, r2Key, cache);
      if (!footer || footer.data_blocks.length === 0) return null;
      return {
        minKey: footer.data_blocks[0]!.min_key,
        maxKey: footer.data_blocks[footer.data_blocks.length - 1]!.max_key,
      };
    },

    async queryIndexRange(r2, r2Key, model, indexName, keyValue) {
      const footer = await loadFooter(r2, r2Key);
      if (!footer) return [];

      if (indexName === "id") {
        return fetchRowsByKeys(r2, r2Key, footer, [{ model, id: keyValue }]);
      }

      const target: RustPostingKey = {
        model,
        index_name: indexName,
        key_value: keyValue,
      };
      const block = footer.posting_blocks.find(
        (b) => cmpPostingKey(target, b.min_key) >= 0 && cmpPostingKey(target, b.max_key) <= 0,
      );
      if (!block) return [];

      const pObj = await r2.get(r2Key, { range: { offset: block.offset, length: block.len } });
      if (!pObj) return [];
      const pBytes = new Uint8Array(await pObj.arrayBuffer());
      const entries = JSON.parse(
        wasm.decodePostingBlockBytes(pBytes, block.crc32, block.compressed ?? false),
      ) as Array<[RustPostingKey, RowKey[]]>;

      const match = entries.find(([pk]) => cmpPostingKey(pk, target) === 0);
      if (!match || match[1].length === 0) return [];
      return fetchRowsByKeys(r2, r2Key, footer, match[1]);
    },

    async queryIndexBoundsRange(r2, r2Key, model, indexName, rangeOpts) {
      const footer = await loadFooter(r2, r2Key);
      if (!footer) return [];

      const minKey = rangeOpts?.minKey;
      const maxKey = rangeOpts?.maxKey;
      const incMin = rangeOpts?.inclusiveMin ?? true;
      const incMax = rangeOpts?.inclusiveMax ?? true;
      const lowerBound: RustPostingKey = {
        model,
        index_name: indexName,
        key_value: minKey ?? "",
      };
      const upperBound: RustPostingKey | null =
        maxKey !== undefined ? { model, index_name: indexName, key_value: maxKey } : null;

      // Read ONLY posting blocks whose [min_key, max_key] overlaps (model, indexName, min..max).
      const candidateBlocks = footer.posting_blocks.filter((b) => {
        if (b.max_key.model < model) return false;
        if (b.min_key.model > model) return false;
        if (b.max_key.model === model && b.max_key.index_name < indexName) return false;
        if (b.min_key.model === model && b.min_key.index_name > indexName) return false;
        if (minKey !== undefined && cmpPostingKey(b.max_key, lowerBound) < 0) return false;
        if (upperBound !== null && cmpPostingKey(b.min_key, upperBound) > 0) return false;
        return true;
      });
      if (candidateBlocks.length === 0) return [];

      const pairs: Array<{ indexValue: string; key: RowKey }> = [];
      for (const block of candidateBlocks) {
        const pObj = await r2.get(r2Key, { range: { offset: block.offset, length: block.len } });
        if (!pObj) continue;
        const pBytes = new Uint8Array(await pObj.arrayBuffer());
        const entries = JSON.parse(
          wasm.decodePostingBlockBytes(pBytes, block.crc32, block.compressed ?? false),
        ) as Array<[RustPostingKey, RowKey[]]>;
        for (const [pk, keys] of entries) {
          if (pk.model !== model || pk.index_name !== indexName) continue;
          if (minKey !== undefined && (incMin ? pk.key_value < minKey : pk.key_value <= minKey)) {
            continue;
          }
          if (maxKey !== undefined && (incMax ? pk.key_value > maxKey : pk.key_value >= maxKey)) {
            continue;
          }
          for (const k of keys) {
            pairs.push({ indexValue: pk.key_value, key: k });
          }
        }
      }
      if (pairs.length === 0) return [];

      const dir = rangeOpts?.descending ? -1 : 1;
      pairs.sort((a, b) => {
        if (a.indexValue !== b.indexValue) return (a.indexValue < b.indexValue ? -1 : 1) * dir;
        return cmpRowKey(a.key, b.key) * dir;
      });

      const limited =
        rangeOpts?.limit !== undefined ? pairs.slice(0, rangeOpts.limit) : pairs;
      const fetched = await fetchRowsByKeys(
        r2,
        r2Key,
        footer,
        limited.map((p) => p.key),
      );
      const rowMap = new Map(fetched.map((r) => [`${r.key.model}\x1f${r.key.id}`, r.row]));
      const out: Array<{ key: RowKey; row: RowState; indexValue: string }> = [];
      const seen = new Set<string>();
      for (const p of limited) {
        const rk = `${p.key.model}\x1f${p.key.id}`;
        if (seen.has(rk)) continue;
        const row = rowMap.get(rk);
        if (!row) continue;
        seen.add(rk);
        out.push({ key: p.key, row, indexValue: p.indexValue });
      }
      return out;
    },

    async queryFullTextRange(r2, r2Key, model, fieldName, query, limit) {
      const tokens = tokenizeFullText(query);
      if (tokens.length === 0) return [];
      const footer = await loadFooter(r2, r2Key);
      if (!footer) return [];

      const ftIndex = `__ft:${fieldName}`;
      const blockCache = new Map<RustPostingBlockEntry, Array<[RustPostingKey, RowKey[]]>>();
      let intersected: Map<string, RowKey> | null = null;

      for (const tok of tokens) {
        const target: RustPostingKey = { model, index_name: ftIndex, key_value: tok };
        const block = footer.posting_blocks.find(
          (b) => cmpPostingKey(target, b.min_key) >= 0 && cmpPostingKey(target, b.max_key) <= 0,
        );
        if (!block) return [];

        let entries = blockCache.get(block);
        if (!entries) {
          const pObj = await r2.get(r2Key, { range: { offset: block.offset, length: block.len } });
          if (!pObj) return [];
          const pBytes = new Uint8Array(await pObj.arrayBuffer());
          entries = JSON.parse(
            wasm.decodePostingBlockBytes(pBytes, block.crc32, block.compressed ?? false),
          ) as Array<[RustPostingKey, RowKey[]]>;
          blockCache.set(block, entries);
        }

        const match = entries.find(([pk]) => cmpPostingKey(pk, target) === 0);
        if (!match || match[1].length === 0) return [];

        const nextSet = new Map<string, RowKey>();
        for (const k of match[1]) {
          const rk = `${k.model}\x1f${k.id}`;
          if (intersected === null || intersected.has(rk)) {
            nextSet.set(rk, k);
          }
        }
        intersected = nextSet;
        if (intersected.size === 0) return [];
      }

      const keys = Array.from(intersected!.values()).sort(cmpRowKey);
      const sliced = limit !== undefined ? keys.slice(0, limit) : keys;
      return fetchRowsByKeys(r2, r2Key, footer, sliced);
    },

    compactBlobs(schema, blobs, tombstoneWatermark, outSegmentId, targetLevel) {
      return wasm.compactSegmentBlobs(
        JSON.stringify(schema),
        blobs,
        BigInt(tombstoneWatermark),
        outSegmentId,
        targetLevel,
      );
    },

    ...(wasm.compactSegmentBlobsWithMigrations
      ? {
          compactBlobsWithMigrations(
            schema: SchemaDescriptor,
            blobs: Uint8Array[],
            tombstoneWatermark: number,
            outSegmentId: string,
            targetLevel: number,
            targetSchemaVersion: number,
            migrations: readonly DeclarativeMigration[],
          ) {
            return wasm.compactSegmentBlobsWithMigrations!(
              JSON.stringify(schema),
              blobs,
              BigInt(tombstoneWatermark),
              outSegmentId,
              targetLevel,
              targetSchemaVersion,
              JSON.stringify(migrations),
            );
          },
        }
      : {}),
  };
}

export type SyncbaseServerWasmModule = RustWasmModule & SyncbaseWasmCodecModule;

let defaultWasmPromise: Promise<SyncbaseServerWasmModule | null> | null = null;
let defaultCodecPromise: Promise<SegmentCodec> | null = null;

/**
 * Lazily load the compiled Rust `syncbase-wasm` module once per runtime.
 * Returns `null` only in environments where WASM cannot be initialized from disk/URL
 * without an explicit `WebAssembly.Module` (e.g. Cloudflare Workers before `initSyncbaseWasmSync`).
 */
export function loadDefaultWasmModule(): Promise<SyncbaseServerWasmModule | null> {
  if (!defaultWasmPromise) {
    defaultWasmPromise = loadSyncbaseWasm()
      .then((mod) => mod as unknown as SyncbaseServerWasmModule)
      .catch(() => null);
  }
  return defaultWasmPromise;
}

/**
 * Resolve the default `SegmentCodec`, preferring Rust `syncbase-wasm` `SBSEG001`
 * binary segments and falling back to `JsonFallbackSegmentCodec` only if WASM
 * cannot be loaded automatically.
 */
export function resolveDefaultSegmentCodec(): Promise<SegmentCodec> {
  if (!defaultCodecPromise) {
    defaultCodecPromise = loadDefaultWasmModule().then((wasm) =>
      wasm ? createWasmSegmentCodec(wasm) : JsonFallbackSegmentCodec,
    );
  }
  return defaultCodecPromise;
}

// =============================================================================
// Stateless declarative query pushdown over segment blobs + hot rows
// =============================================================================

/**
 * Error raised by the Rust declarative query engine for a stateless edge
 * query (`invalid query`, `query limit exceeded`, `unknown model`, a bad
 * cursor, or a malformed spec). `clientError` is false for storage faults
 * (corrupt segment, checksum mismatch, ...), which are server errors.
 */
export class DeclarativeQueryError extends Error {
  readonly clientError: boolean;
  constructor(message: string, clientError: boolean) {
    super(message);
    this.name = "DeclarativeQueryError";
    this.clientError = clientError;
  }
}

const SERVER_FAULT_PREFIXES = [
  "corrupt segment",
  "checksum mismatch",
  "unexpected eof",
  "invalid wire tag",
  "object not found",
  "storage error",
  "segment_blobs[",
];

function toDeclarativeQueryError(err: unknown): DeclarativeQueryError {
  const message = err instanceof Error ? err.message : String(err);
  const serverFault = SERVER_FAULT_PREFIXES.some((p) => message.startsWith(p));
  return new DeclarativeQueryError(message, !serverFault);
}

/** `SchemaDescriptor` JSON for the Rust engine (the TS descriptor is already serde-shaped). */
export function schemaToRustJson(schema: SchemaDescriptor): string {
  return JSON.stringify(schema);
}

/** `[RowKey, RowState][]` JSON (tombstones and partial rows included) for `SegmentSnapshot`. */
export function hotRowsToRustJson(hotRows: ReadonlyArray<{ key: RowKey; row: RowState }>): string {
  return JSON.stringify(hotRows.map(({ key, row }) => [key, rowStateToRustJson(row)]));
}

/**
 * Rust `SyncFilter` JSON for an authenticated caller. Rows with empty
 * `syncGroups` stay public; every other row needs one of `syncGroups`, so an
 * empty list only sees public rows. `undefined` means trusted (no filter).
 */
export function syncFilterJson(syncGroups: readonly string[] | undefined): string | null {
  if (syncGroups === undefined) return null;
  return JSON.stringify({ syncGroups: [...syncGroups], subscriptions: [] });
}

type DeclarativeSegmentsModule = Required<
  Pick<
    SyncbaseWasmCodecModule,
    | "executeDeclarativeQueryOnSegments"
    | "executeDeclarativeAggregateOnSegments"
    | "explainDeclarativeQueryOnSegments"
  >
>;

async function requireDeclarativeWasm(
  wasm?: SyncbaseWasmCodecModule,
): Promise<DeclarativeSegmentsModule> {
  const mod = wasm ?? (await loadDefaultWasmModule());
  if (
    !mod ||
    typeof mod.executeDeclarativeQueryOnSegments !== "function" ||
    typeof mod.executeDeclarativeAggregateOnSegments !== "function" ||
    typeof mod.explainDeclarativeQueryOnSegments !== "function"
  ) {
    throw new Error("syncbase-wasm bundle does not export the declarative *OnSegments helpers");
  }
  return mod as DeclarativeSegmentsModule;
}

function runDeclarative(fn: () => string): unknown {
  let json: string;
  try {
    json = fn();
  } catch (err) {
    throw toDeclarativeQueryError(err);
  }
  return JSON.parse(json);
}

function wireSpecJson(spec: QuerySpec): string {
  try {
    return JSON.stringify(toWireQuerySpec(spec));
  } catch (err) {
    throw new DeclarativeQueryError(err instanceof Error ? err.message : String(err), true);
  }
}

/**
 * Run a declarative `QuerySpec` over immutable segment blobs (any order and
 * segment version) with `hotRows` merged over their segment state, using the
 * same Rust planner and executor as `WasmEngine`. Pass the caller's
 * `syncGroups` to enforce row-level authorization inside the engine.
 */
export async function querySegmentsDeclarative(
  schema: SchemaDescriptor,
  segmentBlobs: Uint8Array[],
  hotRows: ReadonlyArray<{ key: RowKey; row: RowState }>,
  spec: QuerySpec,
  syncGroups?: readonly string[],
  wasm?: SyncbaseWasmCodecModule,
): Promise<QueryResult> {
  const mod = await requireDeclarativeWasm(wasm);
  const specJson = wireSpecJson(spec);
  const wire = runDeclarative(() =>
    mod.executeDeclarativeQueryOnSegments(
      schemaToRustJson(schema),
      segmentBlobs,
      hotRowsToRustJson(hotRows),
      specJson,
      syncFilterJson(syncGroups),
    ),
  ) as WireQueryResult;
  return fromWireQueryResult(wire);
}

/** Grouped aggregate (`spec.aggregate`) over segment blobs plus hot rows. */
export async function aggregateSegmentsDeclarative(
  schema: SchemaDescriptor,
  segmentBlobs: Uint8Array[],
  hotRows: ReadonlyArray<{ key: RowKey; row: RowState }>,
  spec: QuerySpec,
  syncGroups?: readonly string[],
  wasm?: SyncbaseWasmCodecModule,
): Promise<AggregateResult> {
  if (!spec.aggregate) {
    throw new DeclarativeQueryError("invalid query: aggregate requires spec.aggregate", true);
  }
  const mod = await requireDeclarativeWasm(wasm);
  const specJson = wireSpecJson(spec);
  const wire = runDeclarative(() =>
    mod.executeDeclarativeAggregateOnSegments(
      schemaToRustJson(schema),
      segmentBlobs,
      hotRowsToRustJson(hotRows),
      specJson,
      syncFilterJson(syncGroups),
    ),
  ) as WireAggregateResult;
  return fromWireAggregateResult(wire);
}

/** `EXPLAIN` (or `EXPLAIN ANALYZE` with `analyze`) over segment blobs plus hot rows. */
export async function explainSegmentsDeclarative(
  schema: SchemaDescriptor,
  segmentBlobs: Uint8Array[],
  hotRows: ReadonlyArray<{ key: RowKey; row: RowState }>,
  spec: QuerySpec,
  syncGroups?: readonly string[],
  analyze = false,
  wasm?: SyncbaseWasmCodecModule,
): Promise<ExplainReport> {
  const mod = await requireDeclarativeWasm(wasm);
  const specJson = wireSpecJson(spec);
  const report = runDeclarative(() =>
    mod.explainDeclarativeQueryOnSegments(
      schemaToRustJson(schema),
      segmentBlobs,
      hotRowsToRustJson(hotRows),
      specJson,
      syncFilterJson(syncGroups),
      analyze,
    ),
  ) as ExplainReport;
  return fromWireExplainReport(report);
}
