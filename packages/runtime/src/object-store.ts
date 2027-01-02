/**
 * RFC 0002 Phase 0: `ObjectStoreLike`, the conditional-write object store
 * contract shared by R2, S3, GCS, MinIO, and local disk, plus an in-memory
 * store, a fault-injecting wrapper, an R2 binding adapter, an immutable
 * segment block cache, and storage prefix helpers.
 *
 * `ObjectStoreLike` is a separate interface from `R2BucketLike`: existing
 * `R2BucketLike` callers are untouched. Stores in this module implement both
 * (through overloads), so one instance can back a `WorkspaceSequencer` (which
 * takes `R2BucketLike`) and the conditional-write protocols at the same time.
 */

import type { R2BucketLike, R2GetOptionsLike, R2ObjectBodyLike } from "./bindings.ts";
import { parseScopeKey } from "@syncbase/client";

export type ObjectStoreRange = NonNullable<R2GetOptionsLike["range"]>;
export type ObjectStoreBytes = ArrayBuffer | ArrayBufferView | string;
/** What `put` takes. A stream needs the option `size`, and is sent once: a failed `put` of one is not retried. */
export type ObjectStoreValue = ObjectStoreBytes | ReadableStream<Uint8Array>;

/** Body of a stored object. `size` is the size of the whole object, also on range reads. */
export interface ObjectStoreBody {
  readonly key: string;
  readonly size: number;
  readonly etag: string;
  /** With the option `stream`, where the store can. Read either this or the methods, once. */
  readonly body?: ReadableStream<Uint8Array>;
  arrayBuffer(): Promise<ArrayBuffer>;
  text(): Promise<string>;
}

export interface ObjectStoreGetOptions {
  range?: ObjectStoreRange;
  /** Return `"not-modified"` when the stored etag equals this one (HTTP `If-None-Match`). */
  ifNoneMatch?: string;
  stream?: boolean;
}

export interface ObjectStorePutOptions {
  /** How long a stream is. */
  size?: number;
  httpMetadata?: { contentType?: string; cacheControl?: string };
  /**
   * `{ absent: true }`: create only if the key does not exist (`If-None-Match: *`).
   * `{ etag }`: replace only if the stored etag still equals `etag` (`If-Match`).
   */
  onlyIf?: { absent: true } | { etag: string };
}

export interface ObjectStoreListOptions {
  prefix: string;
  /** Return only keys strictly greater than this key. */
  startAfter?: string;
  limit?: number;
}

export interface ObjectStoreListEntry {
  key: string;
  size: number;
  etag?: string;
  /** When the object was last written (wall-clock ms), where the store reports it. */
  lastModifiedMs?: number;
}

export interface ObjectStoreListResult {
  /** Sorted by key (UTF-16 code unit order in the in-memory and disk stores). */
  objects: ObjectStoreListEntry[];
  truncated: boolean;
  /** Pass as `startAfter` to read the next page when `truncated`. */
  nextCursor?: string;
}

export interface ObjectStoreHead {
  key: string;
  size: number;
  etag: string;
}

/**
 * Object store with etags, conditional writes, conditional reads, and listing.
 * Needs strong read-after-write consistency. A failed precondition is the
 * value `"conflict"`, never an exception.
 */
/** Symbol marking objects that natively implement `ObjectStoreLike`. */
export const OBJECT_STORE_BRAND: unique symbol = Symbol.for("syncbase.ObjectStoreLike") as unknown as typeof OBJECT_STORE_BRAND;

/**
 * An object that is stored in parts, and is there once `finish` is done. All parts but the last
 * are of one size, at least `UPLOAD_PART_BYTES`, which is what R2 and S3 ask for.
 */
export interface ObjectUpload {
  /** `number` counts from 1. Parts are sent one after the other. */
  part(number: number, bytes: Uint8Array): Promise<void>;
  finish(): Promise<void>;
  /** Drop what was sent. */
  abort(): Promise<void>;
}

export const UPLOAD_PART_BYTES = 5 * 1024 * 1024;

/**
 * Stores an object from bytes as they come, holding one part of it. An object that fits in one
 * part, or a store without `upload`, gets a plain `put`.
 */
export class PartWriter {
  private _held: Uint8Array[] = [];
  private _heldBytes = 0;
  private _upload?: ObjectUpload;
  private _sent = 0;
  size = 0;
  /** Requests made to the store. */
  requests = 0;

  constructor(
    private readonly store: ObjectStoreLike,
    readonly key: string,
    private readonly httpMetadata?: ObjectStorePutOptions["httpMetadata"],
  ) {}

  async write(bytes: Uint8Array): Promise<void> {
    this._held.push(bytes);
    this._heldBytes += bytes.byteLength;
    this.size += bytes.byteLength;
    // One byte more than a part: the last part may not be empty.
    while (this.store.upload && this._heldBytes > UPLOAD_PART_BYTES) {
      if (!this._upload) {
        this.requests++;
        this._upload = await this.store.upload(this.key, this.httpMetadata);
      }
      await this.send(UPLOAD_PART_BYTES);
    }
  }

  async finish(): Promise<void> {
    if (!this._upload) {
      this.requests++;
      await this.store.put(this.key, this.take(this._heldBytes), { httpMetadata: this.httpMetadata });
      return;
    }
    await this.send(this._heldBytes);
    this.requests++;
    await this._upload.finish();
    this._upload = undefined;
  }

  /** After a failure. Does nothing once finished. */
  async abort(): Promise<void> {
    this._held = [];
    await this._upload?.abort().catch(() => {});
  }

  private async send(length: number): Promise<void> {
    this.requests++;
    await this._upload!.part(++this._sent, this.take(length));
  }

  private take(length: number): Uint8Array {
    const first = this._held[0];
    if (first && this._held.length === 1 && first.byteLength === length) {
      this._held = [];
      this._heldBytes = 0;
      return first;
    }
    const out = new Uint8Array(length);
    let at = 0;
    while (at < length) {
      const next = this._held[0]!, used = Math.min(next.byteLength, length - at);
      out.set(next.subarray(0, used), at);
      at += used;
      if (used === next.byteLength) this._held.shift();
      else this._held[0] = next.subarray(used);
    }
    this._heldBytes -= length;
    return out;
  }
}

export interface ObjectStoreLike {
  readonly [OBJECT_STORE_BRAND]?: true;
  get(key: string, opts?: ObjectStoreGetOptions): Promise<ObjectStoreBody | "not-modified" | null>;
  head?(key: string): Promise<ObjectStoreHead | null>;
  put(
    key: string,
    body: ObjectStoreValue,
    opts?: ObjectStorePutOptions,
  ): Promise<{ etag: string } | "conflict">;
  /** Store an object in parts (`PartWriter`). Without it a large one is in memory whole. */
  upload?(key: string, httpMetadata?: ObjectStorePutOptions["httpMetadata"]): Promise<ObjectUpload>;
  list(opts: ObjectStoreListOptions): Promise<ObjectStoreListResult>;
  /** Atomic If-Match removal. Hosts without it must leave stale discovery records alone. */
  deleteIfMatch?(key: string, etag: string): Promise<boolean>;
  delete(keys: string | string[]): Promise<void>;
}

export function isNotModified(value: unknown): value is "not-modified" {
  return value === "not-modified";
}

/** Error from an object store call. `status` is the HTTP status when there is one. */
export class ObjectStoreError extends Error {
  readonly status?: number;
  /** True for throttling and races the caller should retry with backoff (`409`, `429`, `5xx`). */
  readonly retryable: boolean;
  /** True when the request may have been applied even though it failed (timeout, dropped response). */
  readonly ambiguous: boolean;
  constructor(
    message: string,
    opts: { status?: number; retryable?: boolean; ambiguous?: boolean; cause?: unknown } = {},
  ) {
    super(message, opts.cause !== undefined ? { cause: opts.cause } : undefined);
    this.name = "ObjectStoreError";
    this.status = opts.status;
    this.retryable = opts.retryable ?? false;
    this.ambiguous = opts.ambiguous ?? false;
  }
}

/**
 * Run `fn`, retrying retryable, unambiguous `ObjectStoreError`s (`409`, `429`)
 * with exponential backoff. Ambiguous failures are rethrown at once: the
 * caller has to read the object back to learn whether its write landed.
 */
export async function withObjectStoreRetry<T>(
  fn: () => Promise<T>,
  opts: { attempts?: number; baseDelayMs?: number; sleep?: (ms: number) => Promise<void> } = {},
): Promise<T> {
  const attempts = opts.attempts ?? 5;
  const base = opts.baseDelayMs ?? 20;
  const sleep = opts.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  for (let attempt = 1; ; attempt++) {
    try {
      return await fn();
    } catch (err) {
      const retry = err instanceof ObjectStoreError && err.retryable && !err.ambiguous;
      if (!retry || attempt >= attempts) throw err;
      await sleep(base * 2 ** (attempt - 1));
    }
  }
}

export type ObjectStoreCapability = "conditional-create" | "conditional-update" | "range-read";

/**
 * A store failed `probeObjectStoreCapabilities`: it does not honor a request
 * condition the single-owner protocol is built on. Running on such a store
 * loses data without any error (two owners, overwritten manifests).
 */
export class ObjectStoreCapabilityError extends Error {
  readonly capability: ObjectStoreCapability;
  constructor(capability: ObjectStoreCapability, detail: string) {
    super(`object store failed the ${capability} check: ${detail}`);
    this.name = "ObjectStoreCapabilityError";
    this.capability = capability;
  }
}

export interface ObjectStoreProbeResult {
  /** The key the probe wrote and deleted. */
  key: string;
  /** The capabilities verified, in the order they were checked. */
  checked: ObjectStoreCapability[];
  durationMs: number;
}

/**
 * Check that a store honors `If-None-Match: *`, `If-Match` and `Range` by
 * writing one small object under `<prefix>capability-check-<uuid>` and
 * deleting it again. Some S3-compatible stores accept these headers and
 * ignore them; this is the only way to find out before data is at stake.
 * Throws `ObjectStoreCapabilityError` naming the first capability that fails.
 */
export async function probeObjectStoreCapabilities(
  store: ObjectStoreLike,
  options: { prefix?: string } = {},
): Promise<ObjectStoreProbeResult> {
  const started = Date.now();
  const key = `${options.prefix ?? "probe/"}capability-check-${crypto.randomUUID()}`;
  const first = new Uint8Array(32).map((_, i) => 255 - i);
  const second = new Uint8Array(64).map((_, i) => (i * 7 + 3) & 0xff);
  let failed = false;
  try {
    const created = await store.put(key, first, { onlyIf: { absent: true } });
    if (created === "conflict") {
      throw new ObjectStoreCapabilityError(
        "conditional-create",
        `a create with If-None-Match: * on the new key ${key} was refused`,
      );
    }
    const duplicate = await store.put(key, first, { onlyIf: { absent: true } });
    if (duplicate !== "conflict") {
      throw new ObjectStoreCapabilityError(
        "conditional-create",
        "a second create with If-None-Match: * overwrote an existing object (the store ignores If-None-Match: *)",
      );
    }

    const updated = await store.put(key, second, { onlyIf: { etag: created.etag } });
    if (updated === "conflict") {
      throw new ObjectStoreCapabilityError(
        "conditional-update",
        "an update with If-Match set to the current etag was refused",
      );
    }
    const staleEtag = created.etag !== updated.etag ? created.etag : `${created.etag}-stale`;
    const stale = await store.put(key, first, { onlyIf: { etag: staleEtag } });
    if (stale !== "conflict") {
      throw new ObjectStoreCapabilityError(
        "conditional-update",
        "an update with If-Match set to a stale etag overwrote the object (the store ignores If-Match)",
      );
    }

    const part = await store.get(key, { range: { offset: 8, length: 16 } });
    if (!part || part === "not-modified") {
      throw new ObjectStoreCapabilityError("range-read", "a range read of the object just written returned nothing");
    }
    const got = new Uint8Array(await part.arrayBuffer());
    const want = second.subarray(8, 24);
    if (got.length !== want.length || got.some((b, i) => b !== want[i])) {
      throw new ObjectStoreCapabilityError(
        "range-read",
        got.length === second.length
          ? "a read of bytes 8-23 returned the whole object (the store ignores Range)"
          : `a read of bytes 8-23 returned ${got.length} bytes that are not that range`,
      );
    }
    return { key, checked: ["conditional-create", "conditional-update", "range-read"], durationMs: Date.now() - started };
  } catch (err) {
    failed = true;
    throw err;
  } finally {
    try {
      await store.delete(key);
    } catch (err) {
      // A failed check is the error to report; a failed delete only matters when nothing else went wrong.
      if (!failed) throw err;
    }
  }
}

export function objectStoreBytes(value: ObjectStoreBytes): Uint8Array {
  if (typeof value === "string") return new TextEncoder().encode(value);
  if (value instanceof ArrayBuffer) return new Uint8Array(value.slice(0));
  return new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength));
}

export function sliceObjectRange(buf: Uint8Array, range: ObjectStoreRange | undefined): Uint8Array {
  if (!range) return buf;
  if (range.suffix !== undefined) return buf.subarray(Math.max(0, buf.length - range.suffix));
  const start = range.offset ?? 0;
  const end = range.length !== undefined ? start + range.length : buf.length;
  return buf.subarray(start, end);
}

function bodyOf(key: string, size: number, etag: string, bytes: Uint8Array): ObjectStoreBody {
  return {
    key,
    size,
    etag,
    async arrayBuffer() {
      return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
    },
    async text() {
      return new TextDecoder().decode(bytes);
    },
  };
}

/** Strip the quotes and weak marker of an HTTP `ETag` header value. */
export function normalizeEtag(etag: string | null | undefined): string {
  if (!etag) return "";
  return etag.replace(/^W\//, "").replace(/^"|"$/g, "");
}

// -----------------------------------------------------------------------------
// In-memory store
// -----------------------------------------------------------------------------

/**
 * In-memory `ObjectStoreLike` that is also a valid `R2BucketLike`. Every
 * operation is atomic (no await between check and write), so concurrent
 * conditional writes have exactly one winner.
 */
export function isObjectStoreLike(value: unknown): value is ObjectStoreLike {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as Record<symbol, unknown>)[OBJECT_STORE_BRAND] === true
  );
}

export class MemoryObjectStore implements ObjectStoreLike, R2BucketLike {
  readonly [OBJECT_STORE_BRAND] = true;
  private readonly _objects = new Map<string, { bytes: Uint8Array; etag: string; modifiedMs: number }>();
  private _version = 0;
  public rangeReadCount = 0;
  public fullReadCount = 0;
  public bytesRead = 0;

  resetStats(): void {
    this.rangeReadCount = 0;
    this.fullReadCount = 0;
    this.bytesRead = 0;
  }

  get(key: string, opts?: R2GetOptionsLike): Promise<ObjectStoreBody | null>;
  get(key: string, opts?: ObjectStoreGetOptions): Promise<ObjectStoreBody | "not-modified" | null>;
  async get(
    key: string,
    opts?: ObjectStoreGetOptions,
  ): Promise<ObjectStoreBody | "not-modified" | null> {
    const obj = this._objects.get(key);
    if (!obj) return null;
    if (opts?.ifNoneMatch !== undefined && opts.ifNoneMatch === obj.etag) return "not-modified";
    if (opts?.range) this.rangeReadCount++;
    else this.fullReadCount++;
    const slice = new Uint8Array(sliceObjectRange(obj.bytes, opts?.range));
    this.bytesRead += slice.byteLength;
    return bodyOf(key, obj.bytes.length, obj.etag, slice);
  }

  async head(key: string): Promise<ObjectStoreHead | null> {
    const obj = this._objects.get(key);
    return obj ? { key, size: obj.bytes.length, etag: obj.etag } : null;
  }

  async put(
    key: string,
    body: ObjectStoreValue,
    opts?: ObjectStorePutOptions,
  ): Promise<{ etag: string } | "conflict"> {
    if (body instanceof ReadableStream) body = await new Response(body).arrayBuffer();
    const existing = this._objects.get(key);
    const cond = opts?.onlyIf;
    if (cond) {
      if ("absent" in cond) {
        if (existing) return "conflict";
      } else if (!existing || existing.etag !== cond.etag) {
        return "conflict";
      }
    }
    const etag = `m${(++this._version).toString(16).padStart(8, "0")}`;
    this._objects.set(key, { bytes: objectStoreBytes(body), etag, modifiedMs: Date.now() });
    return { etag };
  }

  async upload(key: string): Promise<ObjectUpload> {
    const parts: Uint8Array[] = [];
    return {
      part: async (number, bytes) => { parts[number - 1] = bytes.slice(); },
      finish: async () => { await this.put(key, await new Blob(parts as BlobPart[]).arrayBuffer()); },
      abort: async () => { parts.length = 0; },
    };
  }

  async list(opts: ObjectStoreListOptions): Promise<ObjectStoreListResult> {
    const keys = Array.from(this._objects.keys())
      .filter((k) => k.startsWith(opts.prefix) && (opts.startAfter === undefined || k > opts.startAfter))
      .sort();
    const limit = opts.limit !== undefined && opts.limit > 0 ? opts.limit : keys.length;
    const page = keys.slice(0, limit);
    const truncated = keys.length > page.length;
    return {
      objects: page.map((k) => {
        const o = this._objects.get(k)!;
        return { key: k, size: o.bytes.length, etag: o.etag, lastModifiedMs: o.modifiedMs };
      }),
      truncated,
      ...(truncated ? { nextCursor: page[page.length - 1]! } : {}),
    };
  }

  async deleteIfMatch(key: string, etag: string) {
    return this._objects.get(key)?.etag === etag && this._objects.delete(key);
  }

  async delete(keys: string | string[]): Promise<void> {
    for (const k of Array.isArray(keys) ? keys : [keys]) this._objects.delete(k);
  }

  keys(): string[] {
    return Array.from(this._objects.keys());
  }

  /** This store already satisfies `R2BucketLike`; kept for call sites that want the narrower type. */
  asR2Bucket(): R2BucketLike {
    return this;
  }
}

// -----------------------------------------------------------------------------
// Fault injection
// -----------------------------------------------------------------------------

export type ObjectStoreOp = "get" | "head" | "put" | "list" | "delete";

/**
 * - `"conflict-409"` / `"throttle-429"`: the request fails before it is applied
 *   (S3 delete-vs-conditional-put race, R2 `10058` throttling). Retryable.
 * - `"timeout"`: the request is not applied and fails as ambiguous.
 * - `"dropped-after-write"`: the request IS applied, then the response is lost.
 */
export type ObjectStoreFaultKind = "conflict-409" | "throttle-429" | "timeout" | "dropped-after-write";

export interface ObjectStoreFault {
  op: ObjectStoreOp;
  kind: ObjectStoreFaultKind;
  /** Only requests on a matching key (for `list`: the prefix). Default: every key. */
  key?: string | RegExp;
  /** How many matching requests fail (default 1). */
  times?: number;
  /** Let this many matching requests through first (default 0). */
  skip?: number;
}

export interface FaultInjectingObjectStoreOptions {
  /** Artificial latency per operation, in ms, or a function of the operation. */
  delayMs?: number | ((op: ObjectStoreOp, key: string) => number);
  sleep?: (ms: number) => Promise<void>;
}

export type ObjectStoreCounters = Record<ObjectStoreOp, number> & {
  conditionalPuts: number;
  conflicts: number;
  notModified: number;
  rangeReads: number;
  faults: number;
};

function zeroCounters(): ObjectStoreCounters {
  return {
    get: 0,
    head: 0,
    put: 0,
    list: 0,
    delete: 0,
    conditionalPuts: 0,
    conflicts: 0,
    notModified: 0,
    rangeReads: 0,
    faults: 0,
  };
}

/**
 * Wraps any `ObjectStoreLike` with artificial delays, injected faults, and
 * operation counters. Without faults or delays it behaves exactly like the
 * wrapped store, so it passes the same conformance suite.
 */
export class FaultInjectingObjectStore implements ObjectStoreLike, R2BucketLike {
  readonly [OBJECT_STORE_BRAND] = true;
  readonly inner: ObjectStoreLike;
  counters: ObjectStoreCounters = zeroCounters();
  private readonly _faults: Array<{ fault: ObjectStoreFault; remaining: number; skip: number }> = [];
  private readonly _delay?: FaultInjectingObjectStoreOptions["delayMs"];
  private readonly _sleep: (ms: number) => Promise<void>;

  constructor(inner: ObjectStoreLike, options: FaultInjectingObjectStoreOptions = {}) {
    this.inner = inner;
    this._delay = options.delayMs;
    this._sleep = options.sleep ?? ((ms) => new Promise<void>((r) => setTimeout(r, ms)));
  }

  /** Queue a fault. Faults are matched in the order they were injected. */
  inject(fault: ObjectStoreFault): this {
    this._faults.push({ fault, remaining: fault.times ?? 1, skip: fault.skip ?? 0 });
    return this;
  }

  clearFaults(): void {
    this._faults.length = 0;
  }

  resetCounters(): void {
    this.counters = zeroCounters();
  }

  private takeFault(op: ObjectStoreOp, key: string): ObjectStoreFaultKind | null {
    for (let i = 0; i < this._faults.length; i++) {
      const f = this._faults[i]!;
      if (f.fault.op !== op) continue;
      const k = f.fault.key;
      if (k !== undefined && !(typeof k === "string" ? k === key : k.test(key))) continue;
      if (f.skip > 0) {
        f.skip--;
        return null;
      }
      if (--f.remaining <= 0) this._faults.splice(i, 1);
      this.counters.faults++;
      return f.fault.kind;
    }
    return null;
  }

  private async run<T>(op: ObjectStoreOp, key: string, fn: () => Promise<T>): Promise<T> {
    this.counters[op]++;
    const delay = typeof this._delay === "function" ? this._delay(op, key) : this._delay;
    if (delay && delay > 0) await this._sleep(delay);
    const fault = this.takeFault(op, key);
    if (fault === "conflict-409") {
      throw new ObjectStoreError(`injected 409 on ${op} ${key}`, { status: 409, retryable: true });
    }
    if (fault === "throttle-429") {
      throw new ObjectStoreError(`injected 429 on ${op} ${key}`, { status: 429, retryable: true });
    }
    if (fault === "timeout") {
      throw new ObjectStoreError(`injected timeout on ${op} ${key}`, { retryable: true, ambiguous: true });
    }
    const result = await fn();
    if (fault === "dropped-after-write") {
      throw new ObjectStoreError(`injected dropped response on ${op} ${key}`, {
        retryable: true,
        ambiguous: true,
      });
    }
    return result;
  }

  get(key: string, opts?: R2GetOptionsLike): Promise<ObjectStoreBody | null>;
  get(key: string, opts?: ObjectStoreGetOptions): Promise<ObjectStoreBody | "not-modified" | null>;
  async get(
    key: string,
    opts?: ObjectStoreGetOptions,
  ): Promise<ObjectStoreBody | "not-modified" | null> {
    if (opts?.range) this.counters.rangeReads++;
    const res = await this.run("get", key, () => this.inner.get(key, opts));
    if (res === "not-modified") this.counters.notModified++;
    return res;
  }

  async head(key: string): Promise<ObjectStoreHead | null> {
    return this.run("head", key, async () => {
      if (this.inner.head) return this.inner.head(key);
      const obj = await this.inner.get(key, { range: { offset: 0, length: 0 } });
      return obj && obj !== "not-modified" ? { key, size: obj.size, etag: obj.etag } : null;
    });
  }

  async put(
    key: string,
    body: ObjectStoreValue,
    opts?: ObjectStorePutOptions,
  ): Promise<{ etag: string } | "conflict"> {
    if (opts?.onlyIf) this.counters.conditionalPuts++;
    const res = await this.run("put", key, () => this.inner.put(key, body, opts));
    if (res === "conflict") this.counters.conflicts++;
    return res;
  }

  /** Each request counts as a `put`, and fails as one. */
  get upload(): ObjectStoreLike["upload"] {
    if (!this.inner.upload) return undefined;
    return async (key, httpMetadata) => {
      const inner = await this.run("put", key, () => this.inner.upload!(key, httpMetadata));
      return {
        part: (number, bytes) => this.run("put", key, () => inner.part(number, bytes)),
        finish: () => this.run("put", key, () => inner.finish()),
        abort: () => inner.abort(),
      };
    };
  }

  list(opts: ObjectStoreListOptions): Promise<ObjectStoreListResult> {
    return this.run("list", opts.prefix, () => this.inner.list(opts));
  }

  delete(keys: string | string[]): Promise<void> {
    const first = Array.isArray(keys) ? (keys[0] ?? "") : keys;
    return this.run("delete", first, () => this.inner.delete(keys));
  }
  deleteIfMatch(key: string, etag: string) {
    return this.run("delete", key, () => this.inner.deleteIfMatch?.(key, etag) ?? Promise.resolve(false));
  }
}

// -----------------------------------------------------------------------------
// R2 binding adapter
// -----------------------------------------------------------------------------

/** The parts of a Cloudflare R2 bucket binding that `wrapR2Bucket` uses. */
export interface R2ConditionalBucketLike {
  get(
    key: string,
    options?: {
      range?: ObjectStoreRange;
      onlyIf?: { etagDoesNotMatch?: string; etagMatches?: string } | Headers;
    },
  ): Promise<unknown>;
  put(
    key: string,
    value: ObjectStoreValue,
    options?: {
      httpMetadata?: { contentType?: string; cacheControl?: string };
      onlyIf?: { etagMatches?: string } | Headers;
    },
  ): Promise<unknown>;
  delete(key: string | string[]): Promise<unknown>;
  head?(key: string): Promise<unknown>;
  createMultipartUpload?(
    key: string,
    options?: { httpMetadata?: { contentType?: string; cacheControl?: string } },
  ): Promise<{
    uploadPart(number: number, value: ArrayBufferView): Promise<{ partNumber: number; etag: string }>;
    complete(parts: Array<{ partNumber: number; etag: string }>): Promise<unknown>;
    abort(): Promise<void>;
  }>;
  list?(options?: {
    prefix?: string;
    startAfter?: string;
    limit?: number;
    cursor?: string;
  }): Promise<unknown>;
}

interface R2ObjectShape {
  key?: string;
  size?: number;
  uploaded?: Date | number | string;
  etag?: string;
  httpEtag?: string;
  arrayBuffer?: () => Promise<ArrayBuffer>;
  text?: () => Promise<string>;
}

function r2Etag(obj: R2ObjectShape | null | undefined): string {
  return obj?.etag ?? normalizeEtag(obj?.httpEtag);
}

/** Map an exception thrown by an R2 binding onto the store contract. */
function classifyR2Error(err: unknown): "conflict" | ObjectStoreError {
  const message = err instanceof Error ? err.message : String(err);
  const status = (err as { status?: number } | null)?.status;
  if (status === 412 || /\b412\b|precondition/i.test(message)) return "conflict";
  if (status === 429 || /\b429\b|\b10058\b|concurrent request rate/i.test(message)) {
    return new ObjectStoreError(message, { status: 429, retryable: true });
  }
  if (status === 409 || /\b409\b/.test(message)) {
    return new ObjectStoreError(message, { status: 409, retryable: true });
  }
  return new ObjectStoreError(message, {
    status,
    retryable: status !== undefined && status >= 500,
    cause: err,
  });
}

/**
 * Adapt a Cloudflare R2 bucket binding to `ObjectStoreLike`.
 *
 * - `onlyIf: { absent: true }` becomes `onlyIf: new Headers({ "If-None-Match": "*" })`
 *   and `onlyIf: { etag }` becomes `onlyIf: { etagMatches: etag }` (RFC 0002 section 11).
 * - A conditional `put` that resolves `null`, or fails with 412, is `"conflict"`.
 * - 409 and 429 (`10058`) are retried with backoff, then thrown as `ObjectStoreError`.
 *
 * `list` needs a binding with `list` (every real R2 binding has one).
 */
export function wrapR2Bucket(
  r2: R2ConditionalBucketLike | R2BucketLike,
  options: { retryAttempts?: number; retryBaseDelayMs?: number } = {},
): ObjectStoreLike {
  if (isObjectStoreLike(r2)) return r2;
  const bucket = r2 as R2ConditionalBucketLike;
  const retry = { attempts: options.retryAttempts ?? 4, baseDelayMs: options.retryBaseDelayMs ?? 25 };

  async function call<T>(fn: () => Promise<T>, once = false): Promise<T | "conflict"> {
    try {
      return await withObjectStoreRetry(async () => {
        try {
          return await fn();
        } catch (err) {
          if (err instanceof ObjectStoreError) throw err;
          const mapped = classifyR2Error(err);
          if (mapped === "conflict") throw new PreconditionSignal();
          throw mapped;
        }
      }, once ? { ...retry, attempts: 1 } : retry);
    } catch (err) {
      if (err instanceof PreconditionSignal) return "conflict";
      throw err;
    }
  }

  return {
    [OBJECT_STORE_BRAND]: true,
    async get(key, opts) {
      const res = await call(() =>
        bucket.get(key, {
          ...(opts?.range ? { range: opts.range } : {}),
          ...(opts?.ifNoneMatch !== undefined
            ? { onlyIf: { etagDoesNotMatch: opts.ifNoneMatch } }
            : {}),
        }),
      );
      if (res === "conflict") return opts?.ifNoneMatch !== undefined ? "not-modified" : null;
      const obj = res as R2ObjectShape | null;
      if (!obj) return null;
      const etag = r2Etag(obj);
      // A failed `onlyIf` on get resolves to object metadata without a body.
      if (typeof obj.arrayBuffer !== "function") {
        return opts?.ifNoneMatch !== undefined ? "not-modified" : null;
      }
      if (opts?.ifNoneMatch !== undefined && etag !== "" && etag === opts.ifNoneMatch) {
        return "not-modified";
      }
      return {
        key,
        size: obj.size ?? 0,
        etag,
        arrayBuffer: () => obj.arrayBuffer!(),
        text: async () =>
          obj.text ? obj.text() : new TextDecoder().decode(await obj.arrayBuffer!()),
      };
    },

    async head(key) {
      if (!bucket.head) {
        const obj = await this.get(key, { range: { offset: 0, length: 0 } });
        return obj && obj !== "not-modified" ? { key, size: obj.size, etag: obj.etag } : null;
      }
      const res = await call(() => bucket.head!(key));
      const obj = res === "conflict" ? null : (res as R2ObjectShape | null);
      return obj ? { key, size: obj.size ?? 0, etag: r2Etag(obj) } : null;
    },

    async put(key, body, opts) {
      const cond = opts?.onlyIf;
      const onlyIf = cond
        ? "absent" in cond
          ? new Headers({ "If-None-Match": "*" })
          : { etagMatches: cond.etag }
        : undefined;
      const res = await call(() =>
        bucket.put(key, body, {
          ...(opts?.httpMetadata ? { httpMetadata: opts.httpMetadata } : {}),
          ...(onlyIf ? { onlyIf } : {}),
        }),
        body instanceof ReadableStream,
      );
      if (res === "conflict") return "conflict";
      // R2 resolves `null` when a conditional put's precondition fails.
      if (cond && (res === null || res === undefined)) return "conflict";
      return { etag: r2Etag(res as R2ObjectShape | null) };
    },

    ...(typeof bucket.createMultipartUpload === "function" && {
      async upload(key: string, httpMetadata?: ObjectStorePutOptions["httpMetadata"]): Promise<ObjectUpload> {
        // Nothing here has a precondition, so none of it can be a conflict.
        const sure = async <T>(fn: () => Promise<T>, once = false): Promise<T> => {
          const res = await call(fn, once);
          if (res === "conflict") throw new ObjectStoreError(`upload of ${key} was refused`, { status: 412 });
          return res;
        };
        const upload = await sure(() => bucket.createMultipartUpload!(key, httpMetadata ? { httpMetadata } : {}));
        const parts: Array<{ partNumber: number; etag: string }> = [];
        return {
          async part(number, bytes) { parts.push(await sure(() => upload.uploadPart(number, bytes))); },
          // Once: a second try after one that did complete would find no upload.
          async finish() { await sure(() => upload.complete(parts), true); },
          abort: () => upload.abort(),
        };
      },
    }),

    async list(opts) {
      if (!bucket.list) {
        throw new ObjectStoreError("this R2 binding has no list(): cannot list objects");
      }
      const res = await call(() =>
        bucket.list!({
          prefix: opts.prefix,
          ...(opts.startAfter !== undefined ? { startAfter: opts.startAfter } : {}),
          ...(opts.limit !== undefined ? { limit: opts.limit } : {}),
        }),
      );
      const listed = (res === "conflict" ? null : res) as {
        objects?: R2ObjectShape[];
        truncated?: boolean;
      } | null;
      const objects = (listed?.objects ?? []).map((o) => ({
        key: o.key ?? "",
        size: o.size ?? 0,
        ...(r2Etag(o) ? { etag: r2Etag(o) } : {}),
        ...(o.uploaded !== undefined && Number.isFinite(new Date(o.uploaded).getTime())
          ? { lastModifiedMs: new Date(o.uploaded).getTime() }
          : {}),
      }));
      const truncated = listed?.truncated === true;
      return {
        objects,
        truncated,
        ...(truncated && objects.length > 0 ? { nextCursor: objects[objects.length - 1]!.key } : {}),
      };
    },

    async delete(keys) {
      await call(async () => {
        await bucket.delete(keys);
      });
    },
  };
}

class PreconditionSignal extends Error {}

/**
 * View an `ObjectStoreLike` as an `R2BucketLike` for code that only reads and
 * writes unconditionally (`WorkspaceSequencer`, `EdgeSegmentReader`).
 */
export function objectStoreAsR2Bucket(store: ObjectStoreLike): R2BucketLike {
  return {
    async get(key, options): Promise<R2ObjectBodyLike | null> {
      const res = await store.get(key, { range: options?.range, stream: options?.stream });
      return res === "not-modified" ? null : res;
    },
    put: (key, value, options) =>
      store.put(key, value, { httpMetadata: options?.httpMetadata, size: options?.size }),
    delete: (key) => store.delete(key),
  };
}

// -----------------------------------------------------------------------------
// Segment block cache
// -----------------------------------------------------------------------------

/**
 * Cache for immutable segment footers and data blocks. Segment objects never
 * change, so an entry never needs invalidation, only eviction. Keys are built
 * with `segmentBlockCacheKey`.
 */
export interface SegmentBlockCache {
  get(key: string): Uint8Array | undefined | Promise<Uint8Array | undefined>;
  set(key: string, bytes: Uint8Array): void | Promise<void>;
  delete?(key: string): void | Promise<void>;
  /**
   * `get` that does not mark the entry used. Background roles read through
   * it (`cacheForRole`); a cache without it is not read by them at all.
   */
  peek?(key: string): Uint8Array | undefined | Promise<Uint8Array | undefined>;
}

/**
 * Who reads through a cache (the kinds of SlateDB's `TableStoreKind`; the
 * engine's `CacheRole`):
 *
 * - `"main"`: foreground reads of the workspace owner (`RowSource`, the engine).
 * - `"reader"`: foreground reads of a stateless reader (`EdgeSegmentReader`, edge queries).
 * - `"compactor"`: compaction and reindex, which scan whole segments.
 * - `"gc"`: garbage collection.
 */
export type CacheRole = "main" | "reader" | "compactor" | "gc";

/** What a read may do to a cache besides being served from it. */
export interface CachePolicy {
  /** A hit marks the entry most recently used. */
  promote: boolean;
  /** A miss is inserted, which can evict other entries. */
  admit: boolean;
}

const FOREGROUND_POLICY: CachePolicy = { promote: true, admit: true };
const BACKGROUND_POLICY: CachePolicy = { promote: false, admit: false };

/**
 * The policy of `role`. Foreground roles use a cache in full. A background
 * role reads every block of its inputs once: it is served what is cached,
 * but never marks an entry used, inserts one or evicts one, so the working
 * set of the foreground stays as it was.
 */
export function cachePolicy(role: CacheRole): CachePolicy {
  return role === "compactor" || role === "gc" ? BACKGROUND_POLICY : FOREGROUND_POLICY;
}

/**
 * `cache` as `role` may use it (`cachePolicy`): the cache itself for a
 * foreground role, and for a background role a view that only peeks, or
 * `undefined` (read the store) when the cache cannot `peek`.
 */
export function cacheForRole(
  cache: SegmentBlockCache | undefined,
  role: CacheRole,
): SegmentBlockCache | undefined {
  if (!cache || cachePolicy(role).admit) return cache;
  const peek = cache.peek?.bind(cache);
  return peek && { get: peek, set() {} };
}

/** `kind` is `"trailer"`, `"footer"`, or `"block"`. */
export function segmentBlockCacheKey(
  objectKey: string,
  kind: "trailer" | "footer" | "block",
  offset = 0,
  length = 0,
): string {
  return `${objectKey}#${kind}:${offset}+${length}`;
}

/** Byte-bounded LRU `SegmentBlockCache` held in memory. */
export class MemorySegmentBlockCache implements SegmentBlockCache {
  readonly maxBytes: number;
  private readonly _entries = new Map<string, Uint8Array>();
  private _bytes = 0;
  public hits = 0;
  public misses = 0;
  /** `peek` calls that found an entry, and that did not. */
  public peekHits = 0;
  public peekMisses = 0;
  /** Entries `set` stored. */
  public inserts = 0;
  /** Entries dropped to stay within `maxBytes`. */
  public evictions = 0;

  constructor(maxBytes = 32 * 1024 * 1024) {
    this.maxBytes = maxBytes;
  }

  get byteSize(): number {
    return this._bytes;
  }

  get size(): number {
    return this._entries.size;
  }

  get(key: string): Uint8Array | undefined {
    const hit = this._entries.get(key);
    if (!hit) {
      this.misses++;
      return undefined;
    }
    this.hits++;
    // Re-insert so the entry becomes the most recently used.
    this._entries.delete(key);
    this._entries.set(key, hit);
    return hit;
  }

  peek(key: string): Uint8Array | undefined {
    const hit = this._entries.get(key);
    if (hit) this.peekHits++;
    else this.peekMisses++;
    return hit;
  }

  set(key: string, bytes: Uint8Array): void {
    const prev = this._entries.get(key);
    if (prev) {
      this._bytes -= prev.byteLength;
      this._entries.delete(key);
    }
    if (bytes.byteLength > this.maxBytes) return;
    this._entries.set(key, bytes);
    this._bytes += bytes.byteLength;
    this.inserts++;
    for (const [k, v] of this._entries) {
      if (this._bytes <= this.maxBytes) break;
      this._entries.delete(k);
      this._bytes -= v.byteLength;
      this.evictions++;
    }
  }

  delete(key: string): void {
    const prev = this._entries.get(key);
    if (!prev) return;
    this._bytes -= prev.byteLength;
    this._entries.delete(key);
  }

  clear(): void {
    this._entries.clear();
    this._bytes = 0;
  }
}

/** The slice of a SQLite handle `SqlPageCache` needs (a Durable Object's `ctx.storage.sql`). */
export interface PageCacheSql {
  exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]): { toArray(): T[] };
}

/** A byte range of an object. */
export interface ObjectRange {
  key: string;
  offset: number;
  length: number;
}

/**
 * The parts of a bucket's immutable objects that every query reads, kept on a reader's own disk
 * in pages: the small cache of a reader that all of a workspace's queries are routed to (a
 * Durable Object next to the bucket).
 *
 * A read from the bucket is a round trip (100 ms and more from a Worker to R2), and a query that
 * was never asked before makes several in a row: the index's key blocks, its posting lists, the
 * footers of the segments it reaches, then its rows. A cache of the exact ranges a query asked
 * for helps only the same query. This one holds the ranges a host names (`fill`: the index
 * files and the segments' footers), whoever asks, so a query never asked before reads only its
 * rows from the bucket, in one round.
 *
 * - **It is small.** A host's disk is not a second copy of the bucket: rows are not kept here.
 *   `fill` stops when the table would pass `maxBytes`, and nothing is evicted.
 * - **A range is answered from the table when all its pages are there**, and otherwise read
 *   from the bucket as it was asked for; nothing is stored on the way.
 * - **Only objects named by `setObjects`** (a manifest's live objects, with their sizes) have
 *   pages. Pages of objects that are named no longer are deleted.
 *
 * The table survives the reader's restarts.
 */
export class SqlPageCache {
  readonly pageBytes: number;
  readonly maxBytes: number;
  private readonly _sql: PageCacheSql;
  private readonly _sizes = new Map<string, number>();
  private _bytes: number | null = null;
  /** Ranges answered from the table, and ranges of paged objects read from the bucket. */
  public hits = 0;
  public misses = 0;

  constructor(
    sql: PageCacheSql,
    options: {
      /** Default 64 KiB. A table made with another size is emptied. */
      pageBytes?: number;
      /** Default 256 MiB. */
      maxBytes?: number;
    } = {},
  ) {
    this._sql = sql;
    this.pageBytes = options.pageBytes ?? 64 * 1024;
    this.maxBytes = options.maxBytes ?? 256 * 1024 * 1024;
    sql.exec("CREATE TABLE IF NOT EXISTS sb_page_objects (k TEXT PRIMARY KEY, size INTEGER NOT NULL, page INTEGER NOT NULL) WITHOUT ROWID");
    // The bytes last: SQLite walks a row's overflow pages to reach a column behind them.
    sql.exec("CREATE TABLE IF NOT EXISTS sb_pages (k TEXT NOT NULL, p INTEGER NOT NULL, n INTEGER NOT NULL, v BLOB NOT NULL, UNIQUE (k, p))");
    // The table's size on a start is summed from this, not from the rows with their bytes.
    sql.exec("CREATE INDEX IF NOT EXISTS sb_pages_size ON sb_pages (n)");
    const known = sql.exec<{ k: string; size: number; page: number }>("SELECT k, size, page FROM sb_page_objects").toArray();
    if (known.some((o) => Number(o.page) !== this.pageBytes)) {
      sql.exec("DELETE FROM sb_pages");
      sql.exec("DELETE FROM sb_page_objects");
    } else {
      for (const o of known) this._sizes.set(o.k, Number(o.size));
    }
  }

  /** Bytes of the pages in the table. */
  get byteSize(): number {
    return (this._bytes ??= Number(this._sql.exec<{ b: number }>("SELECT COALESCE(SUM(n), 0) AS b FROM sb_pages").toArray()[0]?.b ?? 0));
  }

  /** The objects that may have pages, by key. */
  get objects(): ReadonlyMap<string, number> {
    return this._sizes;
  }

  /**
   * The objects under `prefix` that may have pages, with their sizes: a manifest's live segments
   * and index files. Pages of other objects under `prefix` (a compaction replaced them) are
   * deleted.
   */
  setObjects(prefix: string, objects: ReadonlyMap<string, number>): void {
    const drop = (key: string) => {
      this._sql.exec("DELETE FROM sb_pages WHERE k = ?", key);
      this._bytes = null;
    };
    for (const key of [...this._sizes.keys()]) {
      if (!key.startsWith(prefix) || objects.has(key)) continue;
      this._sizes.delete(key);
      drop(key);
      this._sql.exec("DELETE FROM sb_page_objects WHERE k = ?", key);
    }
    for (const [key, size] of objects) {
      if (this._sizes.get(key) === size) continue;
      // An object of another size under a known key is another object.
      if (this._sizes.has(key)) drop(key);
      this._sizes.set(key, size);
      this._sql.exec("INSERT OR REPLACE INTO sb_page_objects (k, size, page) VALUES (?, ?, ?)", key, size, this.pageBytes);
    }
  }

  /** `bucket` with the range reads that lie in the table's pages answered from them. */
  through(bucket: R2BucketLike): R2BucketLike {
    return {
      get: async (key, options) => {
        const { offset, length } = options?.range ?? {};
        const size = this._sizes.get(key);
        if (size === undefined || offset === undefined || length === undefined || length <= 0 || offset >= size) {
          return bucket.get(key, options);
        }
        const bytes = this.read({ key, offset, length: Math.min(length, size - offset) });
        if (!bytes) {
          this.misses++;
          return bucket.get(key, options);
        }
        this.hits++;
        return {
          key,
          size,
          arrayBuffer: async () => bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer,
          text: async () => new TextDecoder().decode(bytes),
        };
      },
      put: (key, value, options) => bucket.put(key, value, options),
      delete: (key) => bucket.delete(key),
    };
  }

  /**
   * Read `ranges` into pages, in order, until `budgetBytes` were read from `bucket` or the next
   * request would take the table past `maxBytes`; `concurrency` requests at a time (default 2),
   * each of at most `requestBytes` (default 4 MiB). Resolves with the bytes read, how many of
   * the ranges are in the table now, counted from the first (`ranges`: a caller goes on from
   * there), and whether it stopped for lack of room (`full`).
   */
  async fill(
    bucket: R2BucketLike,
    ranges: readonly ObjectRange[],
    options: { budgetBytes: number; requestBytes?: number; concurrency?: number },
  ): Promise<{ bytes: number; ranges: number; full: boolean }> {
    const perRequest = Math.max(this.pageBytes, options.requestBytes ?? 4 * 1024 * 1024);
    const plan: Array<{ key: string; size: number; first: number; last: number }> = [];
    let bytes = 0;
    let complete = 0;
    let full = false;
    plan: for (const range of ranges) {
      const size = this._sizes.get(range.key);
      if (size === undefined || range.length <= 0 || range.offset >= size) {
        complete++;
        continue;
      }
      const first = Math.floor(range.offset / this.pageBytes);
      const last = Math.floor((Math.min(size, range.offset + range.length) - 1) / this.pageBytes);
      const held = this.heldPages(range.key, first, last);
      for (let p = first; p <= last; ) {
        if (held.has(p)) {
          p++;
          continue;
        }
        let q = p;
        while (q < last && !held.has(q + 1) && (q + 2 - p) * this.pageBytes <= perRequest) q++;
        const length = Math.min(size, (q + 1) * this.pageBytes) - p * this.pageBytes;
        if (this.byteSize + bytes + length > this.maxBytes) {
          full = true;
          break plan;
        }
        if (bytes + length > options.budgetBytes && bytes > 0) break plan;
        bytes += length;
        plan.push({ key: range.key, size, first: p, last: q });
        p = q + 1;
      }
      complete++;
    }
    let next = 0;
    const work = async () => {
      for (let r = plan[next++]; r; r = plan[next++]) await this.fetchPages(bucket, r.key, r.size, r.first, r.last);
    };
    await Promise.all(Array.from({ length: Math.max(1, options.concurrency ?? 2) }, work));
    return { bytes, ranges: complete, full };
  }

  /** The bytes of a range within a paged object; `null` when one of its pages is not in the table. */
  private read(range: ObjectRange): Uint8Array | null {
    const page = this.pageBytes;
    const first = Math.floor(range.offset / page);
    const last = Math.floor((range.offset + range.length - 1) / page);
    const out = new Uint8Array(range.length);
    for (let p = first; p <= last; p++) {
      const from = Math.max(range.offset, p * page);
      const to = Math.min(range.offset + range.length, (p + 1) * page);
      const row = this._sql
        .exec<{ v: ArrayBuffer | Uint8Array }>("SELECT substr(v, ?, ?) AS v FROM sb_pages WHERE k = ? AND p = ?", from - p * page + 1, to - from, range.key, p)
        .toArray()[0];
      if (!row) return null;
      const part = row.v instanceof ArrayBuffer ? new Uint8Array(row.v) : row.v;
      if (part.byteLength !== to - from) return null;
      out.set(part, from - range.offset);
    }
    return out;
  }

  /**
   * Pages `first..last` of an object, read from the bucket in one request and stored. Nothing
   * is stored of an object the bucket does not have, or that `setObjects` dropped meanwhile.
   */
  private async fetchPages(bucket: R2BucketLike, key: string, size: number, first: number, last: number): Promise<void> {
    const page = this.pageBytes;
    const offset = first * page;
    const length = Math.min(size, (last + 1) * page) - offset;
    const obj = await bucket.get(key, { range: { offset, length } });
    if (!obj) return;
    const bytes = new Uint8Array(await obj.arrayBuffer());
    if (bytes.byteLength !== length || this._sizes.get(key) !== size) return;
    const held = this.heldPages(key, first, last);
    let total = this.byteSize;
    try {
      for (let p = first; p <= last; p++) {
        if (held.has(p)) continue;
        // Its own buffer: the driver is handed an ArrayBuffer, and the response's is all of it.
        const part = bytes.slice((p - first) * page, Math.min(length, (p - first + 1) * page));
        const prev = this._sql
          .exec<{ n: number }>("SELECT n FROM sb_pages WHERE k = ? AND p = ?", key, p)
          .toArray()[0];
        if (prev) continue;
        this._sql.exec("INSERT OR IGNORE INTO sb_pages (k, p, n, v) VALUES (?, ?, ?, ?)", key, p, part.byteLength, part.buffer);
        total += part.byteLength;
      }
    } catch {
      // The disk is full (a Durable Object's holds 10 GB): the pages stored so far stay.
      this._bytes = null;
      return;
    }
    this._bytes = total;
  }

  private heldPages(key: string, first: number, last: number): Set<number> {
    const rows = this._sql.exec<{ p: number }>("SELECT p FROM sb_pages WHERE k = ? AND p BETWEEN ? AND ?", key, first, last).toArray();
    return new Set(rows.map((r) => Number(r.p)));
  }
}

// -----------------------------------------------------------------------------
// Storage prefixes
// -----------------------------------------------------------------------------

export type KeyPrefixMode = "plain" | "hashed";

function fnv1a32(input: string): number {
  const bytes = new TextEncoder().encode(input);
  let h = 0x811c9dc5;
  for (let i = 0; i < bytes.length; i++) {
    h ^= bytes[i]!;
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

/**
 * Object-store prefix of one workspace (or one of its partitions).
 *
 * - `"plain"` (default): `workspaces/<ws>[/partitions/<part>]`, today's layout.
 * - `"hashed"`: the same path behind `<2-hex>/`, the low byte of FNV-1a 32 of
 *   the workspace id, so tenants spread over 256 S3 key prefixes. Every
 *   partition of a workspace shares its workspace's hash.
 */
export function workspaceStoragePrefix(
  workspaceId: string,
  partitionId?: string,
  keyPrefixMode: KeyPrefixMode = "plain",
): string {
  const plain = partitionId
    ? `workspaces/${workspaceId}/partitions/${encodeURIComponent(partitionId)}`
    : `workspaces/${workspaceId}`;
  if (keyPrefixMode !== "hashed") return plain;
  const hex = (fnv1a32(workspaceId) & 0xff).toString(16).padStart(2, "0");
  return `${hex}/${plain}`;
}

export function scopeStoragePrefix(workspaceId: string, scopeKey: string, mode?: KeyPrefixMode): string {
  const { kind, id } = parseScopeKey(scopeKey);
  return `${workspaceStoragePrefix(workspaceId, undefined, mode)}/scopes/${kind}/${encodeURIComponent(id)}`;
}

export function scopeTombstoneKey(workspaceId: string, scopeKey: string, mode?: KeyPrefixMode): string {
  parseScopeKey(scopeKey);
  return `${workspaceStoragePrefix(workspaceId, undefined, mode)}/scope-tombstones/${encodeURIComponent(scopeKey)}.json`;
}
