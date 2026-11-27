import type { RowKey, RowState, SchemaDescriptor } from "@syncbase/client";

/** Minimal Cloudflare DO SQLite storage interface (`ctx.storage.sql`). */
export interface SqlCursorLike<T = Record<string, unknown>> {
  toArray(): T[];
}

export interface SqlStorageLike {
  exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]): SqlCursorLike<T>;
}

/** Minimal Cloudflare R2 object & bucket interfaces (supporting byte-range reads). */
export interface R2ObjectBodyLike {
  readonly key: string;
  readonly size: number;
  arrayBuffer(): Promise<ArrayBuffer>;
  text(): Promise<string>;
}

export interface R2GetOptionsLike {
  range?: { offset?: number; length?: number; suffix?: number };
}

export interface R2BucketLike {
  get(key: string, options?: R2GetOptionsLike): Promise<R2ObjectBodyLike | null>;
  put(
    key: string,
    value: ArrayBuffer | ArrayBufferView | string,
    options?: { httpMetadata?: { contentType?: string; cacheControl?: string } },
  ): Promise<unknown>;
  delete(key: string | string[]): Promise<void>;
}

/** Minimal Cloudflare hibernatable WebSocket interface. */
export interface HibernatableWebSocket {
  send(message: string | ArrayBuffer): void;
  close(code?: number, reason?: string): void;
  serializeAttachment(attachment: unknown): void;
  deserializeAttachment(): unknown;
}

export interface DurableObjectStateLike {
  storage: {
    sql: SqlStorageLike;
    setAlarm?(scheduledTime: number): Promise<void>;
  };
  acceptWebSocket?(ws: HibernatableWebSocket, tags?: string[]): void;
  getWebSockets?(tag?: string): HibernatableWebSocket[];
}

/**
 * Segment metadata mirrored from `syncbase-core::Manifest`.
 */
export interface SegmentMeta {
  id: string;
  level: number;
  minSeq: number;
  maxSeq: number;
  byteSize: number;
  rowCount: number;
  syncGroups: string[];
}

export interface WorkspaceManifest {
  generation: number;
  headSeq: number;
  flushedSeq: number;
  tombstoneWatermark: number;
  segments: SegmentMeta[];
}

/**
 * Pluggable segment binary codec.
 *
 * In production Cloudflare Workers, pass the `syncbase-wasm` exports
 * (`buildSegmentFromRows`, `querySegmentIndex`, `compactSegmentBlobs`).
 * Defaults to a deterministic JSON-envelope fallback for pure-TS tests.
 */
export interface SegmentCodec {
  buildSegment(
    schema: SchemaDescriptor,
    rows: Array<{ key: RowKey; row: RowState }>,
    segmentId: string,
    level: number,
  ): Uint8Array;
  readRows(segmentBytes: Uint8Array): Array<{ key: RowKey; row: RowState }>;
  queryIndex(
    segmentBytes: Uint8Array,
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }>;
}

/**
 * Default JS codec used when `syncbase-wasm` is not explicitly injected.
 * Preserves binary Uint8Array fields via base64 so tests exercise full CRDT roundtrips.
 */
export const JsonFallbackSegmentCodec: SegmentCodec = {
  buildSegment(_schema, rows) {
    return new TextEncoder().encode(JSON.stringify(rows, replacer));
  },
  readRows(segmentBytes) {
    return JSON.parse(new TextDecoder().decode(segmentBytes), reviver) as Array<{
      key: RowKey;
      row: RowState;
    }>;
  },
  queryIndex(segmentBytes, model, indexName, keyValue) {
    const rows = this.readRows(segmentBytes);
    return rows.filter(({ key, row }) => {
      if (key.model !== model) return false;
      if (indexName === "id") return key.id === keyValue;
      const entry = row.fields[indexName];
      if (!entry || entry.kind !== "scalar" || entry.value === null || entry.value === undefined) {
        return false;
      }
      return String(entry.value) === keyValue;
    });
  },
};

function replacer(_key: string, value: unknown): unknown {
  if (value instanceof Uint8Array) {
    return { __u8: Array.from(value) };
  }
  return value;
}

function reviver(_key: string, value: unknown): unknown {
  if (
    value &&
    typeof value === "object" &&
    "__u8" in value &&
    Array.isArray((value as { __u8: unknown }).__u8)
  ) {
    return new Uint8Array((value as { __u8: number[] }).__u8);
  }
  return value;
}

/**
 * In-memory R2 bucket for unit & integration tests (supports byte-range reads).
 */
export class MemoryR2Bucket implements R2BucketLike {
  private readonly _objects = new Map<string, Uint8Array>();
  public rangeReadCount = 0;
  public fullReadCount = 0;
  public bytesRead = 0;

  resetStats(): void {
    this.rangeReadCount = 0;
    this.fullReadCount = 0;
    this.bytesRead = 0;
  }

  async get(key: string, options?: R2GetOptionsLike): Promise<R2ObjectBodyLike | null> {
    const buf = this._objects.get(key);
    if (!buf) return null;
    let slice = buf;
    if (options?.range) {
      this.rangeReadCount++;
      const { offset, length, suffix } = options.range;
      if (suffix !== undefined) {
        slice = buf.subarray(Math.max(0, buf.length - suffix));
      } else {
        const start = offset ?? 0;
        const end = length !== undefined ? start + length : buf.length;
        slice = buf.subarray(start, end);
      }
    } else {
      this.fullReadCount++;
    }
    this.bytesRead += slice.byteLength;
    const copy = new Uint8Array(slice);
    return {
      key,
      size: buf.length,
      async arrayBuffer() {
        return copy.buffer.slice(copy.byteOffset, copy.byteOffset + copy.byteLength);
      },
      async text() {
        return new TextDecoder().decode(copy);
      },
    };
  }

  async put(
    key: string,
    value: ArrayBuffer | ArrayBufferView | string,
  ): Promise<void> {
    if (typeof value === "string") {
      this._objects.set(key, new TextEncoder().encode(value));
    } else if (value instanceof ArrayBuffer) {
      this._objects.set(key, new Uint8Array(value.slice(0)));
    } else {
      this._objects.set(
        key,
        new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength)),
      );
    }
  }

  async delete(key: string | string[]): Promise<void> {
    const keys = Array.isArray(key) ? key : [key];
    for (const k of keys) this._objects.delete(k);
  }

  keys(): string[] {
    return Array.from(this._objects.keys());
  }
}
