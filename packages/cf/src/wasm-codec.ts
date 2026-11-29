import {
  type DeclarativeMigration,
  type RowKey,
  type RowState,
  type RustRowStateJson,
  type RustWasmModule,
  type SchemaDescriptor,
  isRowDeleted,
  rowStateToRustJson,
  rustJsonToRowState,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { JsonFallbackSegmentCodec, type R2BucketLike, type SegmentCodec } from "./bindings.ts";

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
}

export interface RangeReadableSegmentCodec extends SegmentCodec {
  queryIndexRange(
    r2: R2BucketLike,
    r2Key: string,
    model: string,
    indexName: string,
    keyValue: string,
  ): Promise<Array<{ key: RowKey; row: RowState }>>;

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
  options?: { blockSize?: number },
): RangeReadableSegmentCodec {
  const footerCache = new Map<string, RustSegmentFooter>();

  async function loadFooter(r2: R2BucketLike, r2Key: string): Promise<RustSegmentFooter | null> {
    const cached = footerCache.get(r2Key);
    if (cached) return cached;

    const trailerObj = await r2.get(r2Key, { range: { suffix: 32 } });
    if (!trailerObj) return null;
    const trailerBytes = new Uint8Array(await trailerObj.arrayBuffer());
    const trailer = JSON.parse(wasm.decodeSegmentTrailer(trailerBytes)) as RustTrailer;

    const footerObj = await r2.get(r2Key, {
      range: { offset: trailer.footerOffset, length: trailer.footerLen },
    });
    if (!footerObj) return null;
    const footerBytes = new Uint8Array(await footerObj.arrayBuffer());
    const footer = JSON.parse(
      wasm.decodeSegmentFooterBytes(footerBytes, trailer.footerCrc32),
    ) as RustSegmentFooter;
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
