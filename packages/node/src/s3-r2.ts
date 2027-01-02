/**
 * Zero-dependency AWS Signature Version 4 (SigV4) S3 / Cloudflare R2 / MinIO
 * `ObjectStoreLike` + `R2BucketLike` adapter using standard WebCrypto (`crypto.subtle` HMAC-SHA256).
 *
 * Supports true HTTP `Range: bytes=...` reads so self-hosted `@syncbase/node`
 * servers can serve partial & range queries straight off immutable `SBSEG001`
 * segments stored in AWS S3, Cloudflare R2, or MinIO.
 */

import {
  OBJECT_STORE_BRAND,
  type ObjectStoreBody,
  type ObjectStoreValue,
  ObjectStoreError,
  type ObjectStoreGetOptions,
  type ObjectStoreHead,
  type ObjectStoreLike,
  type ObjectStoreListOptions,
  type ObjectStoreListResult,
  type ObjectStorePutOptions,
  type ObjectUpload,
  type R2BucketLike,
  type R2GetOptionsLike,
  normalizeEtag,
} from "@syncbase/runtime";

export interface S3ObjectStoreOptions {
  /** S3 endpoint URL, e.g. `https://<account>.r2.cloudflarestorage.com`, `https://s3.us-east-1.amazonaws.com`, or `http://127.0.0.1:9000` (MinIO). */
  endpoint: string;
  bucket: string;
  /** AWS region (`"auto"` for Cloudflare R2, `"us-east-1"` for MinIO/AWS). */
  region?: string;
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  /** Optional key prefix inside the bucket (e.g. `"syncbase/"`). */
  keyPrefix?: string;
  /** Use path-style URLs (`endpoint/bucket/key`, default `true` for R2/MinIO compatibility). */
  forcePathStyle?: boolean;
  /** Custom `fetch` implementation (handy for tests or custom TLS/proxy agents). */
  fetch?: typeof globalThis.fetch;
  /** Attempts per request when the store answers 409, 429 or 5xx (default 5). */
  retryAttempts?: number;
  /** First backoff delay in ms, doubled per attempt (default 50). */
  retryBaseDelayMs?: number;
  /** Maximum concurrent HTTP DELETE requests for multi-key `delete(keys)` (default 8). */
  deleteConcurrency?: number;
}

const textEncoder = new TextEncoder();

function toHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

async function sha256Hex(data: Uint8Array | string): Promise<string> {
  const bytes = typeof data === "string" ? textEncoder.encode(data) : data;
  const copy = new Uint8Array(bytes.byteLength);
  copy.set(bytes);
  const hash = await crypto.subtle.digest("SHA-256", copy);
  return toHex(new Uint8Array(hash));
}

async function hmacSha256(key: Uint8Array, data: string): Promise<Uint8Array> {
  const keyCopy = new Uint8Array(key.byteLength);
  keyCopy.set(key);
  const cryptoKey = await crypto.subtle.importKey(
    "raw",
    keyCopy,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const sig = await crypto.subtle.sign("HMAC", cryptoKey, textEncoder.encode(data));
  return new Uint8Array(sig);
}

function encodeRfc3986(str: string): string {
  return encodeURIComponent(str).replace(
    /[!'()*]/g,
    (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`,
  );
}

function canonicalUri(pathname: string): string {
  return pathname
    .split("/")
    .map((seg) => encodeRfc3986(decodeURIComponent(seg)))
    .join("/");
}

function canonicalQuery(searchParams: URLSearchParams): string {
  const entries = Array.from(searchParams.entries()).sort(([ak, av], [bk, bv]) =>
    ak < bk ? -1 : ak > bk ? 1 : av < bv ? -1 : av > bv ? 1 : 0,
  );
  return entries.map(([k, v]) => `${encodeRfc3986(k)}=${encodeRfc3986(v)}`).join("&");
}

function formatAmzDate(date: Date): { amzDate: string; dateStamp: string } {
  const iso = date.toISOString().replace(/[:-]|\.\d{3}/g, "");
  return { amzDate: iso, dateStamp: iso.slice(0, 8) };
}

export interface SignedAwsRequest {
  url: string;
  headers: Record<string, string>;
}

/**
 * Compute AWS Signature Version 4 headers for any S3/R2 HTTP request.
 */
export async function signAwsV4Request(params: {
  method: string;
  url: string | URL;
  region: string;
  service?: string;
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  headers?: Record<string, string>;
  /** A stream is not hashed: `UNSIGNED-PAYLOAD`. */
  body?: Uint8Array | string | ReadableStream<Uint8Array>;
  now?: Date;
}): Promise<SignedAwsRequest> {
  const parsed = typeof params.url === "string" ? new URL(params.url) : params.url;
  const service = params.service ?? "s3";
  const { amzDate, dateStamp } = formatAmzDate(params.now ?? new Date());
  const payloadHash = params.body instanceof ReadableStream ? "UNSIGNED-PAYLOAD" : await sha256Hex(params.body ?? "");

  const hdrs: Record<string, string> = {};
  for (const [k, v] of Object.entries(params.headers ?? {})) {
    hdrs[k.toLowerCase()] = v.trim();
  }
  hdrs["host"] = parsed.host;
  hdrs["x-amz-date"] = amzDate;
  hdrs["x-amz-content-sha256"] = payloadHash;
  if (params.sessionToken) {
    hdrs["x-amz-security-token"] = params.sessionToken;
  }

  const sortedKeys = Object.keys(hdrs).sort();
  const canonicalHeaders = sortedKeys.map((k) => `${k}:${hdrs[k]!}\n`).join("");
  const signedHeaders = sortedKeys.join(";");

  const canonicalReq = [
    params.method.toUpperCase(),
    canonicalUri(parsed.pathname),
    canonicalQuery(parsed.searchParams),
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join("\n");

  const credentialScope = `${dateStamp}/${params.region}/${service}/aws4_request`;
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    credentialScope,
    await sha256Hex(canonicalReq),
  ].join("\n");

  const kDate = await hmacSha256(textEncoder.encode(`AWS4${params.secretAccessKey}`), dateStamp);
  const kRegion = await hmacSha256(kDate, params.region);
  const kService = await hmacSha256(kRegion, service);
  const kSigning = await hmacSha256(kService, "aws4_request");
  const signature = toHex(await hmacSha256(kSigning, stringToSign));

  hdrs["authorization"] =
    `AWS4-HMAC-SHA256 Credential=${params.accessKeyId}/${credentialScope}, ` +
    `SignedHeaders=${signedHeaders}, Signature=${signature}`;

  return { url: parsed.toString(), headers: hdrs };
}

function decodeXmlText(text: string): string {
  return text
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&#x([0-9a-fA-F]+);/g, (_m, hex: string) => String.fromCodePoint(parseInt(hex, 16)))
    .replace(/&#(\d+);/g, (_m, dec: string) => String.fromCodePoint(Number(dec)))
    .replace(/&amp;/g, "&");
}

function xmlTag(xml: string, tag: string): string | undefined {
  const m = new RegExp(`<${tag}>([\\s\\S]*?)</${tag}>`).exec(xml);
  return m ? decodeXmlText(m[1]!) : undefined;
}

/**
 * Parse the `<Contents>` entries and truncation flag of a `ListObjectsV2`
 * response. `lastModifiedMs` is what gives garbage collection its grace period.
 */
export function parseListObjectsV2(xml: string): {
  objects: Array<{ key: string; size: number; etag?: string; lastModifiedMs?: number }>;
  truncated: boolean;
} {
  const objects: Array<{ key: string; size: number; etag?: string; lastModifiedMs?: number }> = [];
  for (const m of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
    const body = m[1]!;
    const key = xmlTag(body, "Key");
    if (key === undefined) continue;
    const etag = xmlTag(body, "ETag");
    const modified = Date.parse(xmlTag(body, "LastModified") ?? "");
    objects.push({
      key,
      size: Number(xmlTag(body, "Size") ?? "0") || 0,
      ...(etag ? { etag: normalizeEtag(etag) } : {}),
      ...(Number.isFinite(modified) ? { lastModifiedMs: modified } : {}),
    });
  }
  return { objects, truncated: xmlTag(xml, "IsTruncated") === "true" };
}

/**
 * Production S3 / Cloudflare R2 / MinIO object store implementing
 * `ObjectStoreLike` (etags, `If-Match`, `If-None-Match`, `ListObjectsV2`) and
 * `R2BucketLike`, with AWS SigV4 signing and byte-offset HTTP Range reads.
 *
 * - Conditional `put`: `onlyIf: { absent: true }` sends `If-None-Match: *`,
 *   `onlyIf: { etag }` sends `If-Match`; HTTP 412 is `"conflict"`.
 * - Conditional `get`: `ifNoneMatch` sends `If-None-Match`; HTTP 304 is `"not-modified"`.
 * - HTTP 409 (S3 `ConditionalRequestConflict`, a delete racing a conditional
 *   put), 429 and 5xx are retried with exponential backoff, then thrown as a
 *   retryable `ObjectStoreError`.
 */
export class S3ObjectStore implements ObjectStoreLike, R2BucketLike {
  readonly [OBJECT_STORE_BRAND] = true;
  readonly bucket: string;
  readonly region: string;
  public rangeReadCount = 0;

  private readonly _endpoint: string;
  private readonly _accessKeyId: string;
  private readonly _secretAccessKey: string;
  private readonly _sessionToken?: string;
  private readonly _keyPrefix: string;
  private readonly _forcePathStyle: boolean;
  private readonly _fetch: typeof globalThis.fetch;
  private readonly _retryAttempts: number;
  private readonly _retryBaseDelayMs: number;
  private readonly _deleteConcurrency: number;

  constructor(options: S3ObjectStoreOptions) {
    this._endpoint = options.endpoint.replace(/\/+$/, "");
    this.bucket = options.bucket;
    this.region = options.region ?? "auto";
    this._accessKeyId = options.accessKeyId;
    this._secretAccessKey = options.secretAccessKey;
    this._sessionToken = options.sessionToken;
    this._keyPrefix = (options.keyPrefix ?? "").replace(/^\/+|\/+$/g, "");
    this._forcePathStyle = options.forcePathStyle ?? true;
    this._fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
    this._retryAttempts = Math.max(1, options.retryAttempts ?? 5);
    this._retryBaseDelayMs = options.retryBaseDelayMs ?? 50;
    this._deleteConcurrency = Math.max(1, Math.floor(options.deleteConcurrency ?? 8));
  }

  private fullKey(key: string): string {
    const clean = key.replace(/^\/+/, "");
    return this._keyPrefix ? `${this._keyPrefix}/${clean}` : clean;
  }

  private stripPrefix(fullKey: string): string {
    return this._keyPrefix && fullKey.startsWith(`${this._keyPrefix}/`)
      ? fullKey.slice(this._keyPrefix.length + 1)
      : fullKey;
  }

  private objectUrl(key: string): URL {
    const full = this.fullKey(key);
    const encodedKey = full
      .split("/")
      .map((s) => encodeRfc3986(s))
      .join("/");
    if (this._forcePathStyle) {
      return new URL(`${this._endpoint}/${encodeRfc3986(this.bucket)}/${encodedKey}`);
    }
    const base = new URL(this._endpoint);
    base.hostname = `${this.bucket}.${base.hostname}`;
    base.pathname = `/${encodedKey}`;
    return base;
  }

  private bucketUrl(): URL {
    if (this._forcePathStyle) {
      return new URL(`${this._endpoint}/${encodeRfc3986(this.bucket)}`);
    }
    const u = new URL(this._endpoint);
    u.hostname = `${this.bucket}.${u.hostname}`;
    return u;
  }

  /**
   * Sign and send one request, retrying 409 / 429 / 5xx with backoff. Every
   * attempt is signed again (the signature covers the timestamp). A stream is
   * gone after one attempt.
   */
  private async send(
    method: string,
    url: URL,
    headers: Record<string, string>,
    body: Uint8Array | ReadableStream<Uint8Array> | undefined,
    label: string,
  ): Promise<Response> {
    for (let attempt = 1; ; attempt++) {
      const signed = await signAwsV4Request({
        method,
        url,
        region: this.region,
        accessKeyId: this._accessKeyId,
        secretAccessKey: this._secretAccessKey,
        sessionToken: this._sessionToken,
        headers,
        ...(body ? { body } : {}),
      });
      let bodyCopy: Uint8Array<ArrayBuffer> | ReadableStream<Uint8Array> | undefined;
      if (body instanceof ReadableStream) bodyCopy = body;
      else if (body) {
        bodyCopy = new Uint8Array(body.byteLength);
        bodyCopy.set(body);
      }
      const res = await this._fetch(signed.url, {
        method,
        headers: signed.headers,
        ...(bodyCopy ? { body: bodyCopy } : {}),
      });
      const retryable = res.status === 409 || res.status === 429 || res.status >= 500;
      if (!retryable) return res;
      const detail = await res.text();
      if (attempt >= this._retryAttempts || body instanceof ReadableStream) {
        throw new ObjectStoreError(`S3 ${label} failed (${res.status}): ${detail}`, {
          status: res.status,
          retryable: true,
        });
      }
      await new Promise<void>((r) => setTimeout(r, this._retryBaseDelayMs * 2 ** (attempt - 1)));
    }
  }

  get(key: string, options?: R2GetOptionsLike): Promise<ObjectStoreBody | null>;
  get(key: string, options?: ObjectStoreGetOptions): Promise<ObjectStoreBody | "not-modified" | null>;
  async get(
    key: string,
    options?: ObjectStoreGetOptions,
  ): Promise<ObjectStoreBody | "not-modified" | null> {
    const headers: Record<string, string> = {};
    if (options?.range) {
      this.rangeReadCount++;
      if (options.range.suffix !== undefined) {
        headers["range"] = `bytes=-${options.range.suffix}`;
      } else {
        const start = options.range.offset ?? 0;
        const end =
          options.range.length !== undefined ? start + options.range.length - 1 : "";
        headers["range"] = `bytes=${start}-${end}`;
      }
    }
    if (options?.ifNoneMatch !== undefined) {
      headers["if-none-match"] = `"${normalizeEtag(options.ifNoneMatch)}"`;
    }

    const res = await this.send("GET", this.objectUrl(key), headers, undefined, `GET ${key}`);
    if (res.status === 404) return null;
    if (res.status === 304) return "not-modified";
    if (!res.ok) {
      throw new ObjectStoreError(`S3 GET ${key} failed (${res.status}): ${await res.text()}`, {
        status: res.status,
      });
    }
    // On a range read the object's size is the total after the slash in `Content-Range`.
    const total = /\/(\d+)\s*$/.exec(res.headers.get("content-range") ?? "")?.[1];
    if (options?.stream && res.body) {
      return { key, size: Number(total ?? res.headers.get("content-length")), etag: normalizeEtag(res.headers.get("etag")), body: res.body, arrayBuffer: () => res.arrayBuffer(), text: () => res.text() };
    }
    const buf = new Uint8Array(await res.arrayBuffer());
    return {
      key,
      size: total ? Number(total) : buf.byteLength,
      etag: normalizeEtag(res.headers.get("etag")),
      arrayBuffer: async () => buf.slice().buffer,
      text: async () => new TextDecoder().decode(buf),
    };
  }

  async head(key: string): Promise<ObjectStoreHead | null> {
    const res = await this.send("HEAD", this.objectUrl(key), {}, undefined, `HEAD ${key}`);
    if (res.status === 404) return null;
    if (!res.ok) {
      throw new ObjectStoreError(`S3 HEAD ${key} failed (${res.status})`, { status: res.status });
    }
    return {
      key,
      size: Number(res.headers.get("content-length") ?? "0") || 0,
      etag: normalizeEtag(res.headers.get("etag")),
    };
  }

  async put(
    key: string,
    value: ObjectStoreValue,
    options?: ObjectStorePutOptions,
  ): Promise<{ etag: string } | "conflict"> {
    const bytes =
      typeof value === "string"
        ? textEncoder.encode(value)
        : value instanceof ReadableStream
          ? value
          : value instanceof ArrayBuffer
          ? new Uint8Array(value)
          : new Uint8Array(value.buffer, value.byteOffset, value.byteLength);

    const headers: Record<string, string> = {
      "content-type": options?.httpMetadata?.contentType ?? "application/octet-stream",
    };
    if (value instanceof ReadableStream) headers["content-length"] = String(options?.size);
    if (options?.httpMetadata?.cacheControl) {
      headers["cache-control"] = options.httpMetadata.cacheControl;
    }
    const cond = options?.onlyIf;
    if (cond) {
      if ("absent" in cond) headers["if-none-match"] = "*";
      else headers["if-match"] = `"${normalizeEtag(cond.etag)}"`;
    }

    const res = await this.send("PUT", this.objectUrl(key), headers, bytes, `PUT ${key}`);
    if (res.status === 412) {
      await res.arrayBuffer();
      return "conflict";
    }
    // `If-Match` on a key that does not exist answers 404 on S3.
    if (res.status === 404 && cond && "etag" in cond) {
      await res.arrayBuffer();
      return "conflict";
    }
    if (!res.ok) {
      throw new ObjectStoreError(`S3 PUT ${key} failed (${res.status}): ${await res.text()}`, {
        status: res.status,
      });
    }
    await res.arrayBuffer();
    return { etag: normalizeEtag(res.headers.get("etag")) };
  }

  /** An S3 multipart upload. One that neither finishes nor aborts (a crash) takes room until a lifecycle rule of the bucket ends it. */
  async upload(key: string, httpMetadata?: ObjectStorePutOptions["httpMetadata"]): Promise<ObjectUpload> {
    const request = async (method: string, query: Record<string, string>, headers: Record<string, string> = {}, body?: Uint8Array) => {
      const url = this.objectUrl(key);
      for (const [k, v] of Object.entries(query)) url.searchParams.set(k, v);
      const res = await this.send(method, url, headers, body, `${method} ${key} (multipart)`);
      const text = await res.text();
      // S3 can answer 200 to the request that completes an upload and then an error.
      if (!res.ok || /<Error>/.test(text)) {
        throw new ObjectStoreError(`S3 ${method} ${key} (multipart) failed (${res.status}): ${text}`, { status: res.status });
      }
      return { text, etag: res.headers.get("etag") ?? "" };
    };
    const started = await request("POST", { uploads: "" }, {
      "content-type": httpMetadata?.contentType ?? "application/octet-stream",
      ...(httpMetadata?.cacheControl ? { "cache-control": httpMetadata.cacheControl } : {}),
    });
    const uploadId = xmlTag(started.text, "UploadId");
    if (!uploadId) throw new ObjectStoreError(`S3 POST ${key} (multipart) gave no UploadId`);
    const parts: string[] = [];
    return {
      async part(number, bytes) {
        const { etag } = await request("PUT", { partNumber: String(number), uploadId }, {}, bytes);
        parts.push(`<Part><PartNumber>${number}</PartNumber><ETag>"${normalizeEtag(etag)}"</ETag></Part>`);
      },
      async finish() {
        const xml = `<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${parts.join("")}</CompleteMultipartUpload>`;
        await request("POST", { uploadId }, { "content-type": "application/xml" }, textEncoder.encode(xml));
      },
      async abort() { await request("DELETE", { uploadId }); },
    };
  }

  /**
   * Some S3-compatible stores ignore `If-Match` on DELETE and remove the object whatever its etag
   * is. On those nothing is deleted here (`false`): the caller leaves the object alone.
   */
  async deleteIfMatch(key: string, etag: string) {
    if (!await (this._conditionalDeletes ??= this.probeConditionalDeletes())) return false;
    const res = await this.send("DELETE", this.objectUrl(key), { "if-match": `"${normalizeEtag(etag)}"` }, undefined, `DELETE ${key}`);
    if (res.status === 412 || res.status === 404) return false;
    if (!res.ok) throw new ObjectStoreError(`S3 DELETE failed (${res.status})`, { status: res.status });
    return true;
  }

  /** Whether the store refuses a DELETE whose `If-Match` is not the object's etag. */
  private _conditionalDeletes?: Promise<boolean>;

  private async probeConditionalDeletes(): Promise<boolean> {
    const key = `probe/conditional-delete-${crypto.randomUUID()}`;
    try {
      await this.put(key, "x");
      const res = await this.send("DELETE", this.objectUrl(key), { "if-match": '"stale"' }, undefined, `DELETE ${key}`);
      await res.arrayBuffer();
      if (res.status !== 412 && res.status !== 501 && !res.ok) {
        throw new ObjectStoreError(`S3 DELETE failed (${res.status})`, { status: res.status });
      }
      return res.status === 412;
    } catch (err) {
      // Asked again by the next call.
      this._conditionalDeletes = undefined;
      throw err;
    } finally {
      await this.delete(key).catch(() => {});
    }
  }

  async delete(key: string | string[]): Promise<void> {
    const keys = Array.isArray(key) ? key : [key];
    if (keys.length === 0) return;
    const workers = Math.min(this._deleteConcurrency, keys.length);
    let next = 0;
    let firstErr: unknown = null;
    await Promise.all(
      Array.from({ length: workers }, async () => {
        while (firstErr === null) {
          const idx = next++;
          if (idx >= keys.length) return;
          const k = keys[idx]!;
          try {
            const res = await this.send("DELETE", this.objectUrl(k), {}, undefined, `DELETE ${k}`);
            if (!res.ok && res.status !== 404) {
              throw new ObjectStoreError(`S3 DELETE ${k} failed (${res.status}): ${await res.text()}`, {
                status: res.status,
              });
            }
          } catch (err) {
            if (firstErr === null) firstErr = err;
            return;
          }
        }
      }),
    );
    if (firstErr !== null) throw firstErr;
  }

  /** List object keys matching `prefix` via S3 ListObjectsV2 (first page). */
  list(prefix?: string): Promise<string[]>;
  /** List objects with sizes and etags via S3 ListObjectsV2 (`prefix`, `start-after`, `max-keys`). */
  list(options: ObjectStoreListOptions): Promise<ObjectStoreListResult>;
  async list(arg: string | ObjectStoreListOptions = ""): Promise<string[] | ObjectStoreListResult> {
    const opts: ObjectStoreListOptions = typeof arg === "string" ? { prefix: arg } : arg;
    const url = this.bucketUrl();
    url.searchParams.set("list-type", "2");
    const fullPrefix = this.fullKey(opts.prefix);
    if (fullPrefix) url.searchParams.set("prefix", fullPrefix);
    if (opts.startAfter !== undefined) {
      url.searchParams.set("start-after", this.fullKey(opts.startAfter));
    }
    if (opts.limit !== undefined && opts.limit > 0) {
      url.searchParams.set("max-keys", String(opts.limit));
    }

    const res = await this.send("GET", url, {}, undefined, "LIST");
    if (!res.ok) {
      throw new ObjectStoreError(`S3 LIST failed (${res.status}): ${await res.text()}`, {
        status: res.status,
      });
    }
    const parsed = parseListObjectsV2(await res.text());
    const objects = parsed.objects.map((o) => ({ ...o, key: this.stripPrefix(o.key) }));
    if (typeof arg === "string") return objects.map((o) => o.key);
    return {
      objects,
      truncated: parsed.truncated,
      ...(parsed.truncated && objects.length > 0
        ? { nextCursor: objects[objects.length - 1]!.key }
        : {}),
    };
  }
}
