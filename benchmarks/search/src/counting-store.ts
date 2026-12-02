/**
 * Counting wrapper around any `ObjectStoreLike` (which in this repo also
 * satisfies `R2BucketLike`). It records reads only; it never changes them.
 * Independent of the implementation under test: hand it to whatever reader
 * the implementation builds, and read `snapshot()` after each query.
 */

import type {
  ObjectStoreBody,
  ObjectStoreBytes,
  ObjectStoreGetOptions,
  ObjectStoreHead,
  ObjectStoreLike,
  ObjectStoreListOptions,
  ObjectStoreListResult,
  ObjectStorePutOptions,
  R2BucketLike,
  R2GetOptionsLike,
} from "../../../packages/cf/src/index.ts";

export interface ReadCounters {
  /** Whole-object `get` calls that returned a body. */
  gets: number;
  /** Ranged `get` calls (offset/length or suffix) that returned a body. */
  rangeGets: number;
  /** `get` calls answered `null` (missing) or `"not-modified"`. */
  emptyGets: number;
  heads: number;
  lists: number;
  /** Body bytes returned by `get`s. */
  bytesRead: number;
  /** Distinct object keys touched by `get` or `head`. */
  distinctObjects: number;
  /** Bytes read per object-key class (`segments`, `manifest`, `manifests`, `packs`, other). */
  bytesByClass: Record<string, number>;
  /** Objects read per object-key class. */
  objectsByClass: Record<string, number>;
}

export function keyClass(key: string): string {
  if (key.endsWith("/manifest.json")) return "manifest";
  const m = /\/(segments|manifests|packs|wal|index)\//.exec(key);
  return m ? m[1]! : "other";
}

export class CountingObjectStore implements ObjectStoreLike, R2BucketLike {
  private c = CountingObjectStore.zero();
  private keys = new Set<string>();

  constructor(readonly inner: ObjectStoreLike & R2BucketLike) {}

  static zero(): Omit<ReadCounters, "distinctObjects"> {
    return { gets: 0, rangeGets: 0, emptyGets: 0, heads: 0, lists: 0, bytesRead: 0, bytesByClass: {}, objectsByClass: {} };
  }

  reset(): void {
    this.c = CountingObjectStore.zero();
    this.keys = new Set();
  }

  snapshot(): ReadCounters {
    return {
      ...this.c,
      bytesByClass: { ...this.c.bytesByClass },
      objectsByClass: { ...this.c.objectsByClass },
      distinctObjects: this.keys.size,
    };
  }

  private touch(key: string): void {
    if (this.keys.has(key)) return;
    this.keys.add(key);
    const cls = keyClass(key);
    this.c.objectsByClass[cls] = (this.c.objectsByClass[cls] ?? 0) + 1;
  }

  get(key: string, opts?: R2GetOptionsLike): Promise<ObjectStoreBody | null>;
  get(key: string, opts?: ObjectStoreGetOptions): Promise<ObjectStoreBody | "not-modified" | null>;
  async get(key: string, opts?: ObjectStoreGetOptions): Promise<ObjectStoreBody | "not-modified" | null> {
    const res = await this.inner.get(key, opts);
    this.touch(key);
    if (res === null || res === "not-modified") {
      this.c.emptyGets++;
      return res;
    }
    if (opts?.range) this.c.rangeGets++;
    else this.c.gets++;
    // Count the bytes once, when the caller reads the body.
    let counted = false;
    const count = (n: number) => {
      if (counted) return;
      counted = true;
      this.c.bytesRead += n;
      const cls = keyClass(key);
      this.c.bytesByClass[cls] = (this.c.bytesByClass[cls] ?? 0) + n;
    };
    return {
      key: res.key,
      size: res.size,
      etag: res.etag,
      arrayBuffer: async () => {
        const buf = await res.arrayBuffer();
        count(buf.byteLength);
        return buf;
      },
      text: async () => {
        const text = await res.text();
        count(new TextEncoder().encode(text).byteLength);
        return text;
      },
    };
  }

  async head(key: string): Promise<ObjectStoreHead | null> {
    this.c.heads++;
    this.touch(key);
    return this.inner.head ? this.inner.head(key) : null;
  }

  put(key: string, value: ObjectStoreBytes, opts?: ObjectStorePutOptions): Promise<{ etag: string } | "conflict"> {
    return this.inner.put(key, value, opts);
  }

  async list(opts: ObjectStoreListOptions): Promise<ObjectStoreListResult> {
    this.c.lists++;
    return this.inner.list(opts);
  }

  delete(keys: string | string[]): Promise<void> {
    return this.inner.delete(keys);
  }
}
