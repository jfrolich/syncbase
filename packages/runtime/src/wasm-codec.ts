import {
  type DeclarativeMigration,
  type MigrationWasm,
  type RowKey,
  type RowState,
  type RustRowStateJson,
  type RustWasmModule,
  type SchemaDescriptor,
  rowStateToRustJson,
  rustJsonToRowState,
  setMigrationWasm,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import type { R2BucketLike, SegmentCodec } from "./bindings.ts";
import {
  type CacheRole,
  type SegmentBlockCache,
  cacheForRole,
  cachePolicy,
  segmentBlockCacheKey,
} from "./object-store.ts";
import { type SyncbaseIndexWasm, hasSearchIndex } from "./search-index.ts";

/**
 * A row as segment codecs read and write it. `docId` is the document id
 * segment v6 stores with the row (RFC 0003): readers report it (`null` when
 * the row has none), writers store it when given.
 */
export interface SegmentRow {
  key: RowKey;
  row: RowState;
  docId?: number | null;
}

/**
 * Structural interface matching the compiled `syncbase-wasm` stateless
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
  bloomMayContainKey?(lanes: Uint32Array, seed: bigint, model: string, id: string): boolean;
  decodeDataBlockBytes(
    blockBytes: Uint8Array,
    expectedCrc32: number,
    compressed?: boolean,
    version?: number | null,
  ): string;
  readAllSegmentRows(segmentBytes: Uint8Array): string;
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

interface RustSegmentFooter {
  version: number;
  min_seq: number;
  max_seq: number;
  row_count: number;
  data_blocks: RustDataBlockEntry[];
  sync_groups: string[];
  /** v5+ split-block Bloom filter over every row key (`seed` loses precision in JSON; see `bloomSeed`). */
  key_bloom?: { seed: number; lanes: number[] } | null;
  /** Exact `key_bloom.seed`, parsed from the footer JSON text. */
  bloomSeed?: bigint;
  /** Pre-packed `key_bloom.lanes` for zero-copy probing in `syncbase-wasm`. */
  bloomLanes?: Uint32Array;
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

/**
 * `false` when the segment definitely holds no row (live or tombstone) for
 * `key`: outside the data-block key span or rejected by the v5 key Bloom
 * filter. Mirrors `SegmentFooter::may_contain_key`.
 */
function footerMayContainKey(
  wasm: SyncbaseWasmCodecModule,
  footer: RustSegmentFooter,
  key: RowKey,
): boolean {
  const blocks = footer.data_blocks;
  if (blocks.length === 0) return false;
  if (cmpRowKey(key, blocks[0]!.min_key) < 0) return false;
  if (cmpRowKey(key, blocks[blocks.length - 1]!.max_key) > 0) return false;
  if (!footer.bloomLanes || footer.bloomSeed === undefined) return true;
  if (footer.bloomLanes.length === 0) return false;
  if (typeof wasm.bloomMayContainKey !== "function") return true;
  return wasm.bloomMayContainKey(footer.bloomLanes, footer.bloomSeed, key.model, key.id);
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
  /**
   * Point lookups: the RAW stored state of each of `keys` found in the
   * segment, tombstones included (nothing is filtered). Reads only the footer (cached) and the data blocks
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
  ): Promise<SegmentRow[]>;

  /**
   * Every row of a segment (tombstones included), one data block at a time in
   * `(model, id)` order: the footer is range-read first, then the data blocks
   * are range-read in read-ahead windows and decoded only when the consumer
   * asks for them. A window is a run of adjacent blocks spanning at most
   * `readAheadBytes` (default `DEFAULT_READ_AHEAD_BYTES`; a block larger than
   * that is a window of its own) fetched with one range GET, so one window of
   * bytes and one decoded block are held at a time and the whole object is
   * never read. Blocks and the rows inside them are sorted by the engine's key
   * order (UTF-8 bytes, see `cmpRowKeysBytewise`). `cache` holds the block
   * bytes when given (the trailer and footer also use the codec's own
   * `blockCache`). `role` (default `"main"`) is who reads (`cachePolicy`): a
   * compaction passes `"compactor"`, and its scan then leaves `cache`, the
   * codec's `blockCache` and the codec's footer cache as they were. Blocks for
   * which `wanted` is false of their first and last key are skipped. Throws
   * `SegmentObjectMissingError` when the segment object does not exist.
   */
  streamRowsRange?(
    r2: R2BucketLike,
    r2Key: string,
    cache?: SegmentBlockCache,
    readAheadBytes?: number,
    role?: CacheRole,
    wanted?: (first: RowKey, last: RowKey) => boolean,
  ): AsyncIterable<SegmentRow[]>;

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

  /** The bundle's search index exports (RFC 0003), when it has them. */
  searchIndex?: SyncbaseIndexWasm;
  /** Data block size the codec builds segments with (`undefined`: the Rust default). */
  blockSize?: number;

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
  return typeof (codec as Partial<RangeReadableSegmentCodec>).compactBlobs === "function";
}

/** Compare strings by Unicode code point, which is the order of their UTF-8 bytes. */
function cmpCodePoints(a: string, b: string): number {
  if (a === b) return 0;
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    let x = a.charCodeAt(i);
    let y = b.charCodeAt(i);
    if (x === y) continue;
    // UTF-16 puts surrogates (astral characters) below U+E000..U+FFFF; UTF-8 does not.
    if (x >= 0xd800) x += x < 0xe000 ? 0x2000 : -0x800;
    if (y >= 0xd800) y += y < 0xe000 ? 0x2000 : -0x800;
    return x < y ? -1 : 1;
  }
  return a.length < b.length ? -1 : 1;
}

/**
 * Row key order of the engine (`RowKey: Ord`, strings by UTF-8 bytes),
 * which is the order rows have inside a segment. Differs from comparing with
 * `<` only for keys mixing astral characters with U+E000..U+FFFF.
 */
export function cmpRowKeysBytewise(a: RowKey, b: RowKey): number {
  return cmpCodePoints(a.model, b.model) || cmpCodePoints(a.id, b.id);
}

function cmpRowKey(a: RowKey, b: RowKey): number {
  return a.model < b.model ? -1 : a.model > b.model ? 1 : a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

/** Default span of one `streamRowsRange` range GET (256 KB). */
export const DEFAULT_READ_AHEAD_BYTES = 256 * 1024;

/**
 * Split a segment's data blocks (in file order) into read-ahead windows: runs
 * of blocks whose byte span, gaps included, is at most `readAheadBytes`. Every
 * window holds at least one block, so a block larger than the cap is read alone.
 */
export function readAheadWindows<B extends { offset: number; len: number }>(
  blocks: readonly B[],
  readAheadBytes: number = DEFAULT_READ_AHEAD_BYTES,
): B[][] {
  const windows: B[][] = [];
  let current: B[] = [];
  for (const block of blocks) {
    const first = current[0];
    const prev = current[current.length - 1];
    if (
      first &&
      prev &&
      (block.offset < prev.offset + prev.len || block.offset + block.len - first.offset > readAheadBytes)
    ) {
      windows.push(current);
      current = [];
    }
    current.push(block);
  }
  if (current.length > 0) windows.push(current);
  return windows;
}

/**
 * Create a production `RangeReadableSegmentCodec` backed by the compiled
 * `syncbase-wasm` `SBSEG001` binary segment engine.
 *
 * `blockCache` holds trailer, footer and data block bytes for calls that
 * pass no cache of their own. The codec also keeps the footers it parsed,
 * at most `maxCachedFooters` (default 2,048) that were at most
 * `maxCachedFooterBytes` in their segments (default 32 MB) per bucket object,
 * oldest out first. Both follow the `role` of each read.
 */
export function createWasmSegmentCodec(
  wasm: SyncbaseWasmCodecModule,
  options?: { blockSize?: number; blockCache?: SegmentBlockCache; maxCachedFooters?: number; maxCachedFooterBytes?: number },
): RangeReadableSegmentCodec {
  // Declarative migrations run in this module (`MigrationRegistry`, RFC 0004 section 10.10).
  setMigrationWasm(wasm as unknown as MigrationWasm);
  // Scope parsed footers to the bucket instance so two buckets sharing a codec
  // never collide on identical segment keys (e.g. multi-tenant or tests).
  const footerCaches = new WeakMap<R2BucketLike, { footers: Map<string, { footer: RustSegmentFooter; bytes: number }>; bytes: number }>();
  const MAX_FOOTERS_PER_BUCKET = Math.max(0, options?.maxCachedFooters ?? 2_048);
  const MAX_FOOTER_BYTES_PER_BUCKET = Math.max(0, options?.maxCachedFooterBytes ?? 32 << 20);
  const defaultBlockCache = options?.blockCache;

  function getBucketFooterCache(r2: R2BucketLike) {
    let cache = footerCaches.get(r2);
    if (!cache) {
      cache = { footers: new Map(), bytes: 0 };
      footerCaches.set(r2, cache);
    }
    return cache;
  }

  /**
   * Range read through `cache` (segment bytes are immutable, so a hit is
   * always valid). `cache` is the view of the reader's role (`cacheForRole`).
   */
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

  /**
   * The parsed footer of a segment, as `role` may use the footer cache and
   * `blockCache` (default: the codec's own).
   */
  async function loadFooter(
    r2: R2BucketLike,
    r2Key: string,
    blockCache: SegmentBlockCache | undefined,
    role: CacheRole,
  ): Promise<RustSegmentFooter | null> {
    const footerCache = getBucketFooterCache(r2);
    const cached = footerCache.footers.get(r2Key);
    if (cached) return cached.footer;

    const cache = cacheForRole(blockCache ?? defaultBlockCache, role);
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
    if (seed && footer.key_bloom) {
      footer.bloomSeed = BigInt(seed[1]!);
      footer.bloomLanes = new Uint32Array(footer.key_bloom.lanes);
    }
    if (!cachePolicy(role).admit || MAX_FOOTERS_PER_BUCKET === 0) return footer;
    // Another call may have loaded it meanwhile.
    footerCache.bytes += trailer.footerLen - (footerCache.footers.get(r2Key)?.bytes ?? 0);
    footerCache.footers.set(r2Key, { footer, bytes: trailer.footerLen });
    for (const [key, { bytes }] of footerCache.footers) {
      if (footerCache.footers.size <= MAX_FOOTERS_PER_BUCKET && footerCache.bytes <= MAX_FOOTER_BYTES_PER_BUCKET) break;
      footerCache.footers.delete(key);
      footerCache.bytes -= bytes;
    }
    return footer;
  }

  return {
    ...(hasSearchIndex(wasm) ? { searchIndex: wasm } : {}),
    ...(options?.blockSize !== undefined ? { blockSize: options.blockSize } : {}),
    buildSegment(schema, rows, segmentId, level, schemaVersion) {
      const pairs = (rows as SegmentRow[]).map(({ key, row, docId }) => [key, rowStateToRustJson(row), docId ?? null]);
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
      const triples = JSON.parse(wasm.readAllSegmentRows(segmentBytes)) as Array<
        [RowKey, RustRowStateJson, number | null]
      >;
      return triples.map(([key, r, docId]) => ({ key, row: rustJsonToRowState(r), docId: docId ?? null }));
    },

    async getRawRowsRange(r2, r2Key, keys, cache = defaultBlockCache) {
      if (keys.length === 0) return [];
      const footer = await loadFooter(r2, r2Key, cache, "main");
      if (!footer) throw new SegmentObjectMissingError(r2Key);

      const byBlock = new Map<number, Set<string>>();
      for (const key of keys) {
        if (!footerMayContainKey(wasm, footer, key)) continue;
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
          ) as Array<[RowKey, RustRowStateJson, number | null]>;
          const found: SegmentRow[] = [];
          for (const [k, rawRow, docId] of decoded) {
            if (wanted.has(`${k.model}\x1f${k.id}`)) {
              found.push({ key: k, row: rustJsonToRowState(rawRow), docId: docId ?? null });
            }
          }
          return found;
        }),
      );
      return perBlock.flat();
    },

    async *streamRowsRange(r2, r2Key, blockCache, readAheadBytes = DEFAULT_READ_AHEAD_BYTES, role = "main", wanted) {
      const footer = await loadFooter(r2, r2Key, blockCache, role);
      if (!footer) throw new SegmentObjectMissingError(r2Key);
      // Data blocks only go through a cache the caller gave.
      const cache = cacheForRole(blockCache, role);
      const decode = (block: RustDataBlockEntry, bytes: Uint8Array): SegmentRow[] =>
        (
          JSON.parse(
            wasm.decodeDataBlockBytes(bytes, block.crc32, block.compressed ?? false, footer.version),
          ) as Array<[RowKey, RustRowStateJson, number | null]>
        ).map(([key, raw, docId]) => ({ key, row: rustJsonToRowState(raw), docId: docId ?? null }));

      const blocks = wanted ? footer.data_blocks.filter((b) => wanted(b.min_key, b.max_key)) : footer.data_blocks;
      for (const window of readAheadWindows(blocks, readAheadBytes)) {
        const cacheKeys = window.map((b) => segmentBlockCacheKey(r2Key, "block", b.offset, b.len));
        const cached = cache ? await Promise.all(cacheKeys.map((k) => cache.get(k))) : [];
        if (cache && cached.every((hit) => hit)) {
          for (let i = 0; i < window.length; i++) yield decode(window[i]!, cached[i]!);
          continue;
        }
        // One range GET for the whole window, never the whole object.
        const first = window[0]!;
        const last = window[window.length - 1]!;
        const obj = await r2.get(r2Key, {
          range: { offset: first.offset, length: last.offset + last.len - first.offset },
        });
        if (!obj) throw new SegmentObjectMissingError(r2Key);
        const buffer = new Uint8Array(await obj.arrayBuffer());
        for (let i = 0; i < window.length; i++) {
          const block = window[i]!;
          const start = block.offset - first.offset;
          const bytes = buffer.subarray(start, start + block.len);
          // A cache gets its own copy, so it does not keep the window buffer alive.
          if (cache && !cached[i]) await cache.set(cacheKeys[i]!, bytes.slice());
          yield decode(block, bytes);
        }
      }
    },

    async readSegmentKeyBounds(r2, r2Key, cache = defaultBlockCache) {
      const footer = await loadFooter(r2, r2Key, cache, "main");
      if (!footer || footer.data_blocks.length === 0) return null;
      return {
        minKey: footer.data_blocks[0]!.min_key,
        maxKey: footer.data_blocks[footer.data_blocks.length - 1]!.max_key,
      };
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

let defaultWasmPromise: Promise<SyncbaseServerWasmModule> | null = null;
let defaultCodecPromise: Promise<SegmentCodec> | null = null;

/**
 * Load the compiled `syncbase-wasm` module once per runtime (no
 * configuration needed in Bun and Node). The server needs it: it fails
 * where WASM cannot be initialized without an explicit `WebAssembly.Module`
 * (Cloudflare Workers: call `initSyncbaseWasmSync` and pass `wasm`).
 */
export function loadDefaultWasmModule(): Promise<SyncbaseServerWasmModule> {
  if (!defaultWasmPromise) {
    defaultWasmPromise = loadSyncbaseWasm()
      .then((mod) => mod as unknown as SyncbaseServerWasmModule)
      .catch((err: unknown) => {
        defaultWasmPromise = null;
        throw new Error(
          `syncbase server: the syncbase-wasm module could not be loaded (${err instanceof Error ? err.message : String(err)}); ` +
            "pass `wasm` (on Cloudflare Workers, from initSyncbaseWasmSync)",
        );
      });
  }
  return defaultWasmPromise;
}

/** The `SBSEG001` segment codec of the default `syncbase-wasm` module. */
export function resolveDefaultSegmentCodec(): Promise<SegmentCodec> {
  if (!defaultCodecPromise) {
    defaultCodecPromise = loadDefaultWasmModule().then((wasm) => createWasmSegmentCodec(wasm));
    defaultCodecPromise.catch(() => {
      defaultCodecPromise = null;
    });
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
  "validation error",
];

export function toDeclarativeQueryError(err: unknown): DeclarativeQueryError {
  const message = err instanceof Error ? err.message : String(err);
  // A trap (`unreachable`, out of memory) is a server fault whatever its
  // message; engine errors arrive as strings.
  const trap = typeof WebAssembly !== "undefined" && err instanceof WebAssembly.RuntimeError;
  const serverFault = trap || SERVER_FAULT_PREFIXES.some((p) => message.startsWith(p));
  return new DeclarativeQueryError(message, !serverFault);
}

/** `SchemaDescriptor` JSON for the engine (the TS descriptor is already serde-shaped). */
export function schemaToRustJson(schema: SchemaDescriptor): string {
  return JSON.stringify(schema);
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
