/**
 * Zero-dependency AWS Signature Version 4 (SigV4) S3 / Cloudflare R2 / MinIO
 * `R2BucketLike` adapter using standard WebCrypto (`crypto.subtle` HMAC-SHA256).
 *
 * Supports true HTTP `Range: bytes=...` reads so self-hosted `@syncbase/node`
 * servers can serve partial & range queries straight off immutable `SBSEG001`
 * segments stored in AWS S3, Cloudflare R2, or MinIO.
 */

import type { R2BucketLike, R2GetOptionsLike, R2ObjectBodyLike } from "@syncbase/cf";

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
  body?: Uint8Array | string;
  now?: Date;
}): Promise<SignedAwsRequest> {
  const parsed = typeof params.url === "string" ? new URL(params.url) : params.url;
  const service = params.service ?? "s3";
  const { amzDate, dateStamp } = formatAmzDate(params.now ?? new Date());
  const payloadHash = await sha256Hex(params.body ?? "");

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

/**
 * Production S3 / Cloudflare R2 / MinIO object store implementing `R2BucketLike`
 * with AWS SigV4 signing and byte-offset HTTP Range reads.
 */
export class S3ObjectStore implements R2BucketLike {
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
  }

  private fullKey(key: string): string {
    const clean = key.replace(/^\/+/, "");
    return this._keyPrefix ? `${this._keyPrefix}/${clean}` : clean;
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

  async get(key: string, options?: R2GetOptionsLike): Promise<R2ObjectBodyLike | null> {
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

    const signed = await signAwsV4Request({
      method: "GET",
      url: this.objectUrl(key),
      region: this.region,
      accessKeyId: this._accessKeyId,
      secretAccessKey: this._secretAccessKey,
      sessionToken: this._sessionToken,
      headers,
    });

    const res = await this._fetch(signed.url, { method: "GET", headers: signed.headers });
    if (res.status === 404) return null;
    if (!res.ok) {
      throw new Error(`S3 GET ${key} failed (${res.status}): ${await res.text()}`);
    }
    const buf = new Uint8Array(await res.arrayBuffer());
    return {
      key,
      size: buf.byteLength,
      arrayBuffer: async () => buf.slice().buffer,
      text: async () => new TextDecoder().decode(buf),
    };
  }

  async put(key: string, value: ArrayBuffer | ArrayBufferView | string): Promise<void> {
    const bytes =
      typeof value === "string"
        ? textEncoder.encode(value)
        : value instanceof ArrayBuffer
          ? new Uint8Array(value)
          : new Uint8Array(value.buffer, value.byteOffset, value.byteLength);

    const signed = await signAwsV4Request({
      method: "PUT",
      url: this.objectUrl(key),
      region: this.region,
      accessKeyId: this._accessKeyId,
      secretAccessKey: this._secretAccessKey,
      sessionToken: this._sessionToken,
      headers: { "content-type": "application/octet-stream" },
      body: bytes,
    });

    const bodyCopy = new Uint8Array(bytes.byteLength);
    bodyCopy.set(bytes);
    const res = await this._fetch(signed.url, {
      method: "PUT",
      headers: signed.headers,
      body: bodyCopy,
    });
    if (!res.ok) {
      throw new Error(`S3 PUT ${key} failed (${res.status}): ${await res.text()}`);
    }
  }

  async delete(key: string | string[]): Promise<void> {
    const keys = Array.isArray(key) ? key : [key];
    for (const k of keys) {
      const signed = await signAwsV4Request({
        method: "DELETE",
        url: this.objectUrl(k),
        region: this.region,
        accessKeyId: this._accessKeyId,
        secretAccessKey: this._secretAccessKey,
        sessionToken: this._sessionToken,
      });
      const res = await this._fetch(signed.url, { method: "DELETE", headers: signed.headers });
      if (!res.ok && res.status !== 404) {
        throw new Error(`S3 DELETE ${k} failed (${res.status}): ${await res.text()}`);
      }
    }
  }

  /** List object keys matching `prefix` via S3 ListObjectsV2. */
  async list(prefix = ""): Promise<string[]> {
    const fullPrefix = this.fullKey(prefix);
    const url = this._forcePathStyle
      ? new URL(`${this._endpoint}/${encodeRfc3986(this.bucket)}`)
      : (() => {
          const u = new URL(this._endpoint);
          u.hostname = `${this.bucket}.${u.hostname}`;
          return u;
        })();
    url.searchParams.set("list-type", "2");
    if (fullPrefix) url.searchParams.set("prefix", fullPrefix);

    const signed = await signAwsV4Request({
      method: "GET",
      url,
      region: this.region,
      accessKeyId: this._accessKeyId,
      secretAccessKey: this._secretAccessKey,
      sessionToken: this._sessionToken,
    });
    const res = await this._fetch(signed.url, { method: "GET", headers: signed.headers });
    if (!res.ok) {
      throw new Error(`S3 LIST failed (${res.status}): ${await res.text()}`);
    }
    const xml = await res.text();
    const keys: string[] = [];
    for (const m of xml.matchAll(/<Key>([^<]+)<\/Key>/g)) {
      let k = m[1]!;
      if (this._keyPrefix && k.startsWith(`${this._keyPrefix}/`)) {
        k = k.slice(this._keyPrefix.length + 1);
      }
      keys.push(k);
    }
    return keys;
  }
}
