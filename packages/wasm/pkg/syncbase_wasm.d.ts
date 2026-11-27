/* tslint:disable */
/* eslint-disable */

/**
 * Stateful Rust database engine exposed to both browser OPFS Workers and
 * Cloudflare Durable Objects / Workers.
 */
export class WasmEngine {
    free(): void;
    [Symbol.dispose](): void;
    applyLocal(client_event_id: string, op_json: string): string;
    applyServerBatch(batch_json: string): string;
    commitAuthoritative(client_event_id: string | null | undefined, op_json: string): string;
    compactAll(tombstone_watermark: bigint): string | undefined;
    exportSegment(segment_id: string): Uint8Array;
    /**
     * Flush the confirmed memtable into an immutable segment and return its
     * JSON metadata (call `exportSegment(id)` to persist bytes to OPFS or R2).
     */
    flushL0(): string | undefined;
    get(model: string, id: string): string | undefined;
    headSeq(): bigint;
    hydrateRows(rows_json: string, head_seq?: bigint | null): string;
    importSegment(segment_id: string, level: number, bytes: Uint8Array | number[]): string;
    isPartialLoaded(model: string, index_name: string, key_value: string): boolean;
    manifestJson(): string;
    markPartialLoaded(model: string, index_name: string, key_value: string): number;
    constructor(schema_json: string);
    scanIndex(model: string, index_name: string, key_value: string, filter_json?: string | null): string;
    scanModel(model: string, filter_json?: string | null): string;
}

/**
 * Stateless helper for Cloudflare Workers / Compactors: build an immutable
 * segment blob from a JSON array of `[RowKey, RowState]` pairs.
 */
export function buildSegmentFromRows(schema_json: string, rows_json: string, segment_id: string, level: number, block_size?: number | null): Uint8Array;

/**
 * Stateless streaming k-way compaction over multiple segment blobs.
 */
export function compactSegmentBlobs(schema_json: string, blobs: Uint8Array[], tombstone_watermark: bigint, out_segment_id: string, target_level: number): Uint8Array;

/**
 * Stateless range-read helper: verify CRC32 and decode one data block range.
 */
export function decodeDataBlockBytes(block_bytes: Uint8Array | number[], expected_crc32: number): string;

/**
 * Stateless range-read helper: verify CRC32 and decode one posting-list block range.
 */
export function decodePostingBlockBytes(block_bytes: Uint8Array | number[], expected_crc32: number): string;

/**
 * Stateless helper: decode a segment's footer (verifying CRC32) and return JSON.
 */
export function decodeSegmentFooter(segment_bytes: Uint8Array | number[]): string;

/**
 * Stateless range-read helper: verify CRC32 and decode footer range bytes.
 */
export function decodeSegmentFooterBytes(footer_bytes: Uint8Array | number[], expected_crc32: number): string;

/**
 * Stateless range-read helper: decode the last 32 bytes (trailer) of an R2/OPFS segment.
 */
export function decodeSegmentTrailer(trailer32: Uint8Array | number[]): string;

/**
 * Stateless helper: query a posting-list index in a single segment blob.
 */
export function querySegmentIndex(segment_bytes: Uint8Array | number[], model: string, index_name: string, key_value: string): string;

/**
 * Stateless helper: decode all rows from a complete segment blob.
 */
export function readAllSegmentRows(segment_bytes: Uint8Array | number[]): string;

/**
 * 30-bit FNV-1a subscription hash matching Linear's compact subscription key.
 */
export function subscription_hash(model: string, index_name: string, key_value: string): number;

export type InitInput = RequestInfo | URL | Response | BufferSource | WebAssembly.Module;

export interface InitOutput {
    readonly memory: WebAssembly.Memory;
    readonly __wbg_wasmengine_free: (a: number, b: number) => void;
    readonly buildSegmentFromRows: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number) => [number, number, number];
    readonly compactSegmentBlobs: (a: number, b: number, c: number, d: number, e: bigint, f: number, g: number, h: number) => [number, number, number];
    readonly decodeDataBlockBytes: (a: number, b: number, c: number) => [number, number, number, number];
    readonly decodePostingBlockBytes: (a: number, b: number, c: number) => [number, number, number, number];
    readonly decodeSegmentFooter: (a: number, b: number) => [number, number, number, number];
    readonly decodeSegmentFooterBytes: (a: number, b: number, c: number) => [number, number, number, number];
    readonly decodeSegmentTrailer: (a: number, b: number) => [number, number, number, number];
    readonly querySegmentIndex: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number) => [number, number, number, number];
    readonly readAllSegmentRows: (a: number, b: number) => [number, number, number, number];
    readonly subscription_hash: (a: number, b: number, c: number, d: number, e: number, f: number) => number;
    readonly wasmengine_applyLocal: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_applyServerBatch: (a: number, b: number, c: number) => [number, number, number, number];
    readonly wasmengine_commitAuthoritative: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_compactAll: (a: number, b: bigint) => [number, number, number, number];
    readonly wasmengine_exportSegment: (a: number, b: number, c: number) => [number, number, number];
    readonly wasmengine_flushL0: (a: number) => [number, number, number, number];
    readonly wasmengine_get: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_headSeq: (a: number) => bigint;
    readonly wasmengine_hydrateRows: (a: number, b: number, c: number, d: number, e: bigint) => [number, number, number, number];
    readonly wasmengine_importSegment: (a: number, b: number, c: number, d: number, e: number, f: number) => [number, number, number, number];
    readonly wasmengine_isPartialLoaded: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => number;
    readonly wasmengine_manifestJson: (a: number) => [number, number, number, number];
    readonly wasmengine_markPartialLoaded: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => number;
    readonly wasmengine_new: (a: number, b: number) => [number, number, number];
    readonly wasmengine_scanIndex: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number) => [number, number, number, number];
    readonly wasmengine_scanModel: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly __wbindgen_externrefs: WebAssembly.Table;
    readonly __wbindgen_malloc: (a: number, b: number) => number;
    readonly __wbindgen_realloc: (a: number, b: number, c: number, d: number) => number;
    readonly __wbindgen_free: (a: number, b: number, c: number) => void;
    readonly __externref_table_dealloc: (a: number) => void;
    readonly __externref_table_alloc: () => number;
    readonly __externref_drop_slice: (a: number, b: number) => void;
    readonly __wbindgen_start: () => void;
}

export type SyncInitInput = BufferSource | WebAssembly.Module;

/**
 * Instantiates the given `module`, which can either be bytes or
 * a precompiled `WebAssembly.Module`.
 *
 * @param {{ module: SyncInitInput }} module - Passing `SyncInitInput` directly is deprecated.
 *
 * @returns {InitOutput}
 */
export function initSync(module: { module: SyncInitInput } | SyncInitInput): InitOutput;

/**
 * If `module_or_path` is {RequestInfo} or {URL}, makes a request and
 * for everything else, calls `WebAssembly.instantiate` directly.
 *
 * @param {{ module_or_path: InitInput | Promise<InitInput> }} module_or_path - Passing `InitInput` directly is deprecated.
 *
 * @returns {Promise<InitOutput>}
 */
export default function __wbg_init (module_or_path?: { module_or_path: InitInput | Promise<InitInput> } | InitInput | Promise<InitInput>): Promise<InitOutput>;
