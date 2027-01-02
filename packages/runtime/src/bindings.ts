import type { RowKey, RowState, SchemaDescriptor } from "@syncbase/client";

export * from "./object-store.ts";

/** Minimal Cloudflare DO SQLite storage interface (`ctx.storage.sql`). */
export interface SqlCursorLike<T = Record<string, unknown>> {
  toArray(): T[];
}

export interface SqlStorageLike {
  exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]): SqlCursorLike<T>;
  /** Optional synchronous transaction wrapper (matches DO `ctx.storage.transactionSync`). */
  transactionSync?<T>(fn: () => T): T;
}

/**
 * Minimal Cloudflare R2 object & bucket interfaces (supporting byte-range reads).
 *
 * New storage code should take `ObjectStoreLike` (`object-store.ts`), which adds
 * etags, conditional writes and listing. `R2BucketLike` stays supported, and
 * every `ObjectStoreLike` implementation in this repo also satisfies it.
 */
export interface R2ObjectBodyLike {
  readonly key: string;
  readonly size: number;
  readonly body?: ReadableStream<Uint8Array>;
  arrayBuffer(): Promise<ArrayBuffer>;
  text(): Promise<string>;
}

export interface R2GetOptionsLike {
  range?: { offset?: number; length?: number; suffix?: number };
  /** Answer with `body` before all of it is read. R2 always does. */
  stream?: boolean;
}

export interface R2BucketLike {
  get(key: string, options?: R2GetOptionsLike): Promise<R2ObjectBodyLike | null>;
  put(
    key: string,
    value: ArrayBuffer | ArrayBufferView | string | ReadableStream<Uint8Array>,
    /** `size`: how long a stream is. */
    options?: { httpMetadata?: { contentType?: string; cacheControl?: string }; size?: number },
  ): Promise<unknown>;
  delete(key: string | string[]): Promise<void>;
}

/** Minimal Cloudflare hibernatable WebSocket interface. */
export interface HibernatableWebSocket {
  send(message: string | ArrayBuffer | Uint8Array): void;
  close(code?: number, reason?: string): void;
  serializeAttachment(attachment: unknown): void;
  deserializeAttachment(): unknown;
}

/**
 * Cache API calls one request may make on the Workers Free plan (Workers Paid allows 1,000).
 * A request that makes more fails with "Too many subrequests"; calls to R2 have their own,
 * larger allowance (1,000 on Free).
 */
export const EDGE_CACHE_CALLS_PER_REQUEST = 50;

/**
 * Wraps an `R2BucketLike` with Cloudflare's Edge Cache API (`caches.default`)
 * for immutable objects: segments and index files (`*.sbseg`, `*.sbidx`),
 * keyed by R2 object key + exact byte range, and the objects under
 * `manifests/`. Mutable keys (`manifest.json`) always bypass the edge cache.
 *
 * Make one per request: it spends at most `maxCacheCalls` Cache API calls
 * (default `EDGE_CACHE_CALLS_PER_REQUEST`), two for a read the cache does not
 * hold (the lookup and the store) and one for a read it holds. The reads past
 * that go to the bucket, as does a read whose lookup fails, so a request that
 * reads many ranges fills the cache a part at a time instead of failing.
 */
/** `manifests/<id>.json`: levels manifests, index levels objects and checkpoints, each written once. */
const IMMUTABLE_MANIFEST_KEY = /\/manifests\/[^/]+\.json$/;

export function createEdgeCachedR2(
  bucket: R2BucketLike,
  options: { maxCacheCalls?: number } = {},
): R2BucketLike {
  const cfCaches = (globalThis as { caches?: { default?: Cache } }).caches?.default;
  if (!cfCaches) return bucket;
  let callsLeft = options.maxCacheCalls ?? EDGE_CACHE_CALLS_PER_REQUEST;

  return {
    async get(key, options) {
      if (!key.endsWith(".sbseg") && !key.endsWith(".sbidx") && !IMMUTABLE_MANIFEST_KEY.test(key)) {
        return bucket.get(key, options);
      }
      // Room for the lookup and the store, or the lookup alone would use up a call for nothing.
      if (callsLeft < 2) return bucket.get(key, options);
      callsLeft -= 2;
      const rangeTag = options?.range
        ? `o=${options.range.offset ?? ""}&l=${options.range.length ?? ""}&s=${options.range.suffix ?? ""}`
        : "full";
      const cacheKey = new Request(`https://syncbase-r2-cache.internal/${encodeURIComponent(key)}?${rangeTag}`);
      let cached: Response | undefined;
      try {
        cached = await cfCaches.match(cacheKey);
      } catch {
        // The request spent its calls elsewhere: no more lookups or stores.
        callsLeft = 0;
        return bucket.get(key, options);
      }
      if (cached) {
        callsLeft += 1;
        const buf = await cached.arrayBuffer();
        return {
          key,
          size: buf.byteLength,
          arrayBuffer: async () => buf,
          text: async () => new TextDecoder().decode(buf),
        };
      }
      const obj = await bucket.get(key, options);
      if (!obj) return null;
      const buf = await obj.arrayBuffer();
      try {
        await cfCaches.put(
          cacheKey,
          new Response(buf.slice(0), {
            headers: {
              "content-type": "application/octet-stream",
              "cache-control": "public, max-age=31536000, immutable",
            },
          }),
        );
      } catch {
        // Cache API put is best-effort
      }
      return {
        key: obj.key,
        size: buf.byteLength,
        arrayBuffer: async () => buf,
        text: async () => new TextDecoder().decode(buf),
      };
    },
    put: (k, v, o) => bucket.put(k, v, o),
    delete: (k) => bucket.delete(k),
  };
}

export interface DurableObjectStateLike {
  storage: {
    sql: SqlStorageLike;
    getAlarm?(): Promise<number | null>;
    setAlarm?(scheduledTime: number): Promise<void>;
    transactionSync?<T>(fn: () => T): T;
  };
  waitUntil?(promise: Promise<unknown>): void;
  acceptWebSocket?(ws: HibernatableWebSocket, tags?: string[]): void;
  getWebSockets?(tag?: string): HibernatableWebSocket[];
}

/**
 * Segment metadata mirrored from the engine's `Manifest`.
 */
/**
 * Where an immutable object's footer lies (the engine's `FooterLoc`): what its
 * trailer says, so a reader fetches the footer without reading the trailer.
 */
export interface FooterLoc {
  offset: number;
  len: number;
  crc32: number;
}

export interface SegmentMeta {
  id: string;
  level: number;
  minSeq: number;
  maxSeq: number;
  byteSize: number;
  rowCount: number;
  syncGroups: string[];
  /** Schema version that produced this segment (defaults to 1 for legacy segments). */
  schemaVersion?: number;
  /** Smallest row key in the segment (user rows when present; system rows on dedup-only segments). */
  minKey?: RowKey;
  /** Largest row key in the segment. */
  maxKey?: RowKey;
  /** Key bounds of `__sb_dedup` rows in this segment when mixed with user rows (L0). */
  dedupMinKey?: RowKey;
  dedupMaxKey?: RowKey;
  /** The footer's location (required: stores written before it was recorded are rebuilt). */
  footer: FooterLoc;
}

export interface WorkspaceManifest {
  generation: number;
  headSeq: number;
  flushedSeq: number;
  tombstoneWatermark: number;
  /** Schema version of the workspace (defaults to 1 for legacy manifests). */
  schemaVersion?: number;
  segments: SegmentMeta[];
  /** Optional owning partition ID when running partitioned workspace sequencers. */
  partitionId?: string;
}

/**
 * Pluggable segment binary codec.
 *
 * In production Cloudflare Workers, pass the `@syncbase/wasm` exports
 * (`buildSegmentFromRows`, `querySegmentIndex`, `compactSegmentBlobs`).
 * Defaults to a deterministic JSON-envelope fallback for pure-TS tests.
 */
export interface SegmentCodec {
  /** `docId`: the document id stored with the row (segment v6, RFC 0003). */
  buildSegment(
    schema: SchemaDescriptor,
    rows: Array<{ key: RowKey; row: RowState; docId?: number | null }>,
    segmentId: string,
    level: number,
    schemaVersion?: number,
  ): Uint8Array;
  readRows(segmentBytes: Uint8Array): Array<{ key: RowKey; row: RowState; docId?: number | null }>;
}

/**
 * In-memory R2 bucket for unit & integration tests (supports byte-range reads).
 */
export class MemoryR2Bucket implements R2BucketLike {
  private readonly _objects = new Map<string, { bytes: Uint8Array; etag: string; uploaded: Date }>();
  private _version = 0;
  public rangeReadCount = 0;
  public fullReadCount = 0;
  public bytesRead = 0;

  resetStats(): void {
    this.rangeReadCount = 0;
    this.fullReadCount = 0;
    this.bytesRead = 0;
  }

  async get(
    key: string,
    options?: R2GetOptionsLike & { onlyIf?: { etagDoesNotMatch?: string; etagMatches?: string } },
  ): Promise<(R2ObjectBodyLike & { etag: string; httpEtag: string; uploaded: Date }) | null> {
    const entry = this._objects.get(key);
    if (!entry) return null;
    if (options?.onlyIf?.etagDoesNotMatch && options.onlyIf.etagDoesNotMatch === entry.etag) {
      return {
        key,
        size: entry.bytes.length,
        etag: entry.etag,
        httpEtag: `"${entry.etag}"`,
        uploaded: entry.uploaded,
      } as unknown as R2ObjectBodyLike & { etag: string; httpEtag: string; uploaded: Date };
    }
    if (options?.onlyIf?.etagMatches && options.onlyIf.etagMatches !== entry.etag) {
      return null;
    }
    const buf = entry.bytes;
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
      etag: entry.etag,
      httpEtag: `"${entry.etag}"`,
      uploaded: entry.uploaded,
      async arrayBuffer() {
        return copy.buffer.slice(copy.byteOffset, copy.byteOffset + copy.byteLength);
      },
      async text() {
        return new TextDecoder().decode(copy);
      },
    };
  }

  async head(
    key: string,
  ): Promise<{ key: string; size: number; etag: string; httpEtag: string; uploaded: Date } | null> {
    const entry = this._objects.get(key);
    if (!entry) return null;
    return {
      key,
      size: entry.bytes.length,
      etag: entry.etag,
      httpEtag: `"${entry.etag}"`,
      uploaded: entry.uploaded,
    };
  }

  async put(
    key: string,
    value: ArrayBuffer | ArrayBufferView | string | ReadableStream<Uint8Array>,
    options?: {
      httpMetadata?: { contentType?: string; cacheControl?: string };
      onlyIf?: Headers | { etagMatches?: string; etagDoesNotMatch?: string };
    },
  ): Promise<{ key: string; size: number; etag: string; httpEtag: string; uploaded: Date } | null> {
    if (value instanceof ReadableStream) value = await new Response(value).arrayBuffer();
    const existing = this._objects.get(key);
    const cond = options?.onlyIf;
    if (cond) {
      if (cond instanceof Headers) {
        const inm = cond.get("If-None-Match");
        if (inm === "*" && existing) return null;
        if (inm && inm !== "*" && existing && existing.etag === inm.replace(/^"|"$/g, "")) return null;
        const im = cond.get("If-Match");
        if (im && (!existing || existing.etag !== im.replace(/^"|"$/g, ""))) return null;
      } else {
        if (cond.etagDoesNotMatch === "*" && existing) return null;
        if (cond.etagDoesNotMatch && existing && existing.etag === cond.etagDoesNotMatch) return null;
        if (cond.etagMatches !== undefined && (!existing || existing.etag !== cond.etagMatches)) {
          return null;
        }
      }
    }
    let bytes: Uint8Array;
    if (typeof value === "string") {
      bytes = new TextEncoder().encode(value);
    } else if (value instanceof ArrayBuffer) {
      bytes = new Uint8Array(value.slice(0));
    } else {
      bytes = new Uint8Array(
        value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength),
      );
    }
    const etag = `r2m${(++this._version).toString(16).padStart(8, "0")}`;
    const uploaded = new Date();
    this._objects.set(key, { bytes, etag, uploaded });
    return { key, size: bytes.length, etag, httpEtag: `"${etag}"`, uploaded };
  }

  async list(options?: {
    prefix?: string;
    startAfter?: string;
    limit?: number;
  }): Promise<{
    objects: Array<{ key: string; size: number; etag: string; httpEtag: string; uploaded: Date }>;
    truncated: boolean;
  }> {
    const prefix = options?.prefix ?? "";
    const startAfter = options?.startAfter;
    const keys = Array.from(this._objects.keys())
      .filter((k) => k.startsWith(prefix) && (startAfter === undefined || k > startAfter))
      .sort();
    const limit = options?.limit !== undefined && options.limit > 0 ? options.limit : keys.length;
    const page = keys.slice(0, limit);
    return {
      objects: page.map((k) => {
        const entry = this._objects.get(k)!;
        return {
          key: k,
          size: entry.bytes.length,
          etag: entry.etag,
          httpEtag: `"${entry.etag}"`,
          uploaded: entry.uploaded,
        };
      }),
      truncated: keys.length > page.length,
    };
  }

  async delete(key: string | string[]): Promise<void> {
    const keys = Array.isArray(key) ? key : [key];
    for (const k of keys) this._objects.delete(k);
  }

  keys(): string[] {
    return Array.from(this._objects.keys());
  }
}
