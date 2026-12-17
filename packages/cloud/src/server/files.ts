import { z } from "zod";
import type { ApiResults, SignedUrlResult, StorageBucket, StorageObject } from "../shared/types.ts";
import { ApiFailure, check, found } from "./http.ts";
import type { Bucket, BucketObject, Records } from "./platform.ts";

export type StorageKv = Pick<Records, "get" | "set" | "remove" | "list">;
export type StorageBackend = Pick<Bucket, "get" | "put" | "delete" | "list" | "head">;

export const BUCKET_NAME_RE = /^[a-z0-9][a-z0-9._-]{0,62}$/;

const BUCKET_PREFIX = "bucket:";
const MAX_BUCKETS = 50;
const MIN_FILE_SIZE_BYTES = 1024;
const MAX_FILE_SIZE_BYTES = 104_857_600;
const DEFAULT_FILE_SIZE_BYTES = 10_485_760;
const MAX_ALLOWED_MIME_TYPES = 32;
const MAX_OBJECT_KEY_LENGTH = 512;
const MIN_SIGNED_URL_TTL_SECONDS = 60;
const MAX_SIGNED_URL_TTL_SECONDS = 7 * 86_400;
const DEFAULT_SIGNED_URL_TTL_SECONDS = 3600;
const CONTROL_CHAR_RE = /[\x00-\x1f\x7f]/;
const PCT_ENCODED_RE = /%[0-9a-fA-F]{2}/;

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function toHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

function toBase64Url(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]!);
  }
  return btoa(binary).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");
}

function fromBase64Url(encoded: string): Uint8Array | null {
  if (!encoded || encoded.length % 4 === 1 || !/^[A-Za-z0-9_-]+$/.test(encoded)) return null;
  const padded = encoded.replaceAll("-", "+").replaceAll("_", "/") + "=".repeat((4 - (encoded.length % 4)) % 4);
  try {
    const binary = atob(padded);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) {
      bytes[i] = binary.charCodeAt(i);
    }
    return toBase64Url(bytes) === encoded ? bytes : null;
  } catch {
    return null;
  }
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function decodePathSegment(segment: string): string {
  if (!PCT_ENCODED_RE.test(segment)) return segment;
  try {
    return decodeURIComponent(segment);
  } catch {
    throw new ApiFailure(400, "Invalid object key");
  }
}

export function validateObjectKey(rawKey: string): string {
  check(typeof rawKey === "string", 400, "Object key is required");
  const stripped = rawKey.startsWith("/") ? rawKey.slice(1) : rawKey;
  check(stripped.length > 0, 400, "Object key is required");
  check(!stripped.endsWith("/"), 400, "Object key must not end with '/'");

  const decoded = stripped.split("/").map(decodePathSegment).join("/");
  check(decoded.length > 0, 400, "Object key is required");
  check(decoded.length <= MAX_OBJECT_KEY_LENGTH, 400, `Object key must be at most ${MAX_OBJECT_KEY_LENGTH} characters`);
  check(!decoded.endsWith("/"), 400, "Object key must not end with '/'");
  check(!CONTROL_CHAR_RE.test(decoded), 400, "Object key contains invalid control characters");

  const segments = decoded.split("/");
  for (const segment of segments) {
    check(segment.length > 0, 400, "Object key must not contain empty path segments");
    check(segment !== "." && segment !== "..", 400, "Object key must not contain '.' or '..' segments");
  }
  return decoded;
}

export function matchesMime(contentType: string, allowed: string[]): boolean {
  if (allowed.length === 0) return true;
  const normalized = contentType.split(";")[0]!.trim().toLowerCase();
  for (const rawPattern of allowed) {
    const pattern = rawPattern.split(";")[0]!.trim().toLowerCase();
    if (!pattern) continue;
    if (pattern === "*/*") return true;
    if (pattern.endsWith("/*")) {
      const prefix = pattern.slice(0, -1);
      if (normalized.startsWith(prefix) && normalized.length > prefix.length) return true;
    } else if (pattern === normalized) {
      return true;
    }
  }
  return false;
}

const maxFileSizeSchema = z
  .number()
  .int("maxFileSizeBytes must be an integer")
  .min(MIN_FILE_SIZE_BYTES, `maxFileSizeBytes must be at least ${MIN_FILE_SIZE_BYTES}`)
  .max(MAX_FILE_SIZE_BYTES, `maxFileSizeBytes must be at most ${MAX_FILE_SIZE_BYTES}`);

const allowedMimeTypesSchema = z
  .array(z.string().trim().min(1, "MIME type must not be empty").max(128))
  .max(MAX_ALLOWED_MIME_TYPES, `At most ${MAX_ALLOWED_MIME_TYPES} MIME types are allowed`)
  .transform((values) => [...new Set(values)]);

const createBucketSchema = z.strictObject({
  name: z
    .string()
    .regex(
      BUCKET_NAME_RE,
      "Bucket name must start with a lowercase letter or digit and contain only lowercase letters, digits, '.', '_', or '-' (max 63 characters)",
    ),
  public: z.boolean().default(false),
  maxFileSizeBytes: maxFileSizeSchema.default(DEFAULT_FILE_SIZE_BYTES),
  allowedMimeTypes: allowedMimeTypesSchema.default([]),
});

const updateBucketSchema = z.strictObject({
  public: z.boolean().optional(),
  maxFileSizeBytes: maxFileSizeSchema.optional(),
  allowedMimeTypes: allowedMimeTypesSchema.optional(),
});

function parseOrThrow<T>(schema: z.ZodType<T>, input: unknown): T {
  const parsed = schema.safeParse(input);
  if (!parsed.success) {
    const issue = parsed.error.issues[0];
    throw new ApiFailure(400, issue?.message || "Invalid bucket configuration");
  }
  return parsed.data;
}

/** Persistent metadata store for project file storage buckets. */
export class BucketStore {
  constructor(private db: StorageKv) {}

  list(): StorageBucket[] {
    return this.db
      .list<StorageBucket>(BUCKET_PREFIX)
      .sort((a, b) => a.name.localeCompare(b.name));
  }

  get(name: string): StorageBucket | undefined {
    return this.db.get<StorageBucket>(`${BUCKET_PREFIX}${name}`);
  }

  count(): number {
    return this.db.list<StorageBucket>(BUCKET_PREFIX).length;
  }

  create(input: unknown): StorageBucket {
    const data = parseOrThrow(createBucketSchema, input);
    check(!this.get(data.name), 409, "Bucket already exists");
    check(this.count() < MAX_BUCKETS, 400, `Maximum of ${MAX_BUCKETS} buckets per project reached`);

    const bucket: StorageBucket = {
      name: data.name,
      public: data.public,
      createdAt: Date.now(),
      maxFileSizeBytes: data.maxFileSizeBytes,
      allowedMimeTypes: data.allowedMimeTypes,
    };
    this.db.set(`${BUCKET_PREFIX}${bucket.name}`, bucket);
    return bucket;
  }

  update(name: string, input: unknown): StorageBucket {
    const existing = found(this.get(name));
    const patch = parseOrThrow(updateBucketSchema, input);
    const updated: StorageBucket = {
      ...existing,
      public: patch.public ?? existing.public,
      maxFileSizeBytes: patch.maxFileSizeBytes ?? existing.maxFileSizeBytes,
      allowedMimeTypes: patch.allowedMimeTypes ?? existing.allowedMimeTypes,
    };
    this.db.set(`${BUCKET_PREFIX}${name}`, updated);
    return updated;
  }

  remove(name: string): void {
    found(this.get(name));
    this.db.remove(`${BUCKET_PREFIX}${name}`);
  }
}

export function storageRoot(projectId: string, workspaceId: string, bucketName: string): string {
  return `projects/${projectId}/storage/${workspaceId}/${bucketName}/`;
}

function normalizeListPrefix(rawPrefix?: string): string {
  if (!rawPrefix) return "";
  const stripped = rawPrefix.startsWith("/") ? rawPrefix.slice(1) : rawPrefix;
  if (!stripped) return "";
  const trimmed = stripped.endsWith("/") ? stripped.slice(0, -1) : stripped;
  check(trimmed.length <= MAX_OBJECT_KEY_LENGTH, 400, `Prefix must be at most ${MAX_OBJECT_KEY_LENGTH} characters`);
  check(!CONTROL_CHAR_RE.test(trimmed), 400, "Prefix contains invalid control characters");

  const segments = trimmed.split("/");
  for (const segment of segments) {
    check(segment.length > 0, 400, "Prefix must not contain empty path segments");
    check(segment !== "." && segment !== "..", 400, "Prefix must not contain '.' or '..' segments");
  }
  return `${trimmed}/`;
}

export async function listObjects(
  backend: StorageBackend,
  projectId: string,
  workspaceId: string,
  bucketName: string,
  opts?: { prefix?: string; cursor?: string; limit?: number },
): Promise<ApiResults["objects"]> {
  const root = storageRoot(projectId, workspaceId, bucketName);
  const subPrefix = normalizeListPrefix(opts?.prefix);
  const rawLimit = opts?.limit ?? 100;
  const limit = Math.max(1, Math.min(200, Number.isFinite(rawLimit) ? Math.trunc(rawLimit) : 100));

  const page = await backend.list({
    prefix: root + subPrefix,
    delimiter: "/",
    cursor: opts?.cursor,
    limit,
    include: ["httpMetadata"],
  });

  const prefixes = (page.delimitedPrefixes ?? []).map((p) => (p.startsWith(root) ? p.slice(root.length) : p));
  const objects: StorageObject[] = page.objects.map((o) => ({
    key: o.key.startsWith(root) ? o.key.slice(root.length) : o.key,
    size: o.size,
    contentType: o.httpMetadata?.contentType ?? "application/octet-stream",
    etag: o.etag,
    uploadedAt: o.uploaded instanceof Date ? o.uploaded.getTime() : Number(o.uploaded ?? Date.now()),
  }));

  return {
    objects,
    prefixes,
    truncated: page.truncated,
    ...(page.truncated && page.cursor ? { cursor: page.cursor } : {}),
  };
}

export async function putObject(
  backend: StorageBackend,
  projectId: string,
  workspaceId: string,
  bucket: StorageBucket,
  rawKey: string,
  request: Request,
): Promise<StorageObject> {
  const key = validateObjectKey(rawKey);
  const contentType =
    (request.headers.get("content-type") || "application/octet-stream").split(";")[0]!.trim() ||
    "application/octet-stream";
  check(matchesMime(contentType, bucket.allowedMimeTypes), 415, "File type not allowed in this bucket");

  const declaredLength = request.headers.get("content-length");
  if (declaredLength !== null) {
    const parsedLength = Number(declaredLength);
    if (Number.isFinite(parsedLength) && parsedLength > bucket.maxFileSizeBytes) {
      throw new ApiFailure(413, "File exceeds bucket size limit");
    }
  }

  const buf = await request.arrayBuffer();
  check(buf.byteLength <= bucket.maxFileSizeBytes, 413, "File exceeds bucket size limit");

  const fullKey = storageRoot(projectId, workspaceId, bucket.name) + key;
  await backend.put(fullKey, buf, { httpMetadata: { contentType } });

  const meta = await backend.head(fullKey);
  const uploadedAt =
    meta?.uploaded instanceof Date
      ? meta.uploaded.getTime()
      : meta?.uploaded !== undefined
        ? Number(meta.uploaded)
        : Date.now();
  const etag = meta?.etag ?? toHex(new Uint8Array(await crypto.subtle.digest("SHA-256", buf)));

  return {
    key,
    size: meta?.size ?? buf.byteLength,
    contentType: meta?.httpMetadata?.contentType ?? contentType,
    etag,
    uploadedAt,
  };
}

export async function getObject(
  backend: StorageBackend,
  projectId: string,
  workspaceId: string,
  bucketName: string,
  rawKey: string,
  opts?: { download?: boolean },
): Promise<Response> {
  const key = validateObjectKey(rawKey);
  const obj = found(await backend.get(storageRoot(projectId, workspaceId, bucketName) + key)) as Awaited<
    ReturnType<StorageBackend["get"]>
  > &
    Partial<BucketObject>;
  const contentType = obj.httpMetadata?.contentType ?? "application/octet-stream";

  const headers = new Headers();
  headers.set("content-type", contentType);
  headers.set("x-content-type-options", "nosniff");
  if (obj.etag) headers.set("etag", obj.etag);
  if (typeof obj.size === "number") headers.set("content-length", String(obj.size));
  if (opts?.download) {
    const baseName = key.split("/").pop() || "download";
    const safeName = baseName.replace(/["\\\r\n]/g, "_");
    headers.set("content-disposition", `attachment; filename="${safeName}"`);
  }

  return new Response(obj.body ?? (await obj.arrayBuffer()), { headers });
}

export async function deleteObject(
  backend: StorageBackend,
  projectId: string,
  workspaceId: string,
  bucketName: string,
  rawKey: string,
): Promise<void> {
  const key = validateObjectKey(rawKey);
  await backend.delete(storageRoot(projectId, workspaceId, bucketName) + key);
}

export async function deleteBucketObjects(
  backend: StorageBackend,
  projectId: string,
  bucketName: string,
): Promise<void> {
  const prefix = `projects/${projectId}/storage/`;
  const matcher = new RegExp(`^projects/[^/]+/storage/[^/]+/${escapeRegExp(bucketName)}/`);
  let cursor: string | undefined;

  do {
    const page = await backend.list({ prefix, cursor, limit: 200 });
    const keys = page.objects.filter((o) => matcher.test(o.key)).map((o) => o.key);
    if (keys.length > 0) {
      await backend.delete(keys);
    }
    cursor = page.truncated ? page.cursor : undefined;
  } while (cursor);
}

interface SignedPayload {
  p: string;
  w: string;
  b: string;
  k: string;
  exp: number;
}

const signedPayloadSchema = z.strictObject({
  p: z.string().min(1),
  w: z.string().min(1),
  b: z.string().regex(BUCKET_NAME_RE),
  k: z.string().min(1),
  exp: z.number().finite(),
});

async function hmacSha256(secret: string, data: string): Promise<Uint8Array> {
  const key = await crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const sig = await crypto.subtle.sign("HMAC", key, encoder.encode(data));
  return new Uint8Array(sig);
}

function constantTimeEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) {
    diff |= a[i]! ^ b[i]!;
  }
  return diff === 0;
}

export async function signObjectUrl(
  origin: string,
  projectId: string,
  workspaceId: string,
  bucketName: string,
  rawKey: string,
  secret: string,
  expiresInSeconds = DEFAULT_SIGNED_URL_TTL_SECONDS,
): Promise<SignedUrlResult> {
  const key = validateObjectKey(rawKey);
  check(secret.length > 0, 500, "Signing secret is not configured");

  const ttlSeconds = Math.max(
    MIN_SIGNED_URL_TTL_SECONDS,
    Math.min(
      MAX_SIGNED_URL_TTL_SECONDS,
      Number.isFinite(expiresInSeconds) ? Math.floor(expiresInSeconds) : DEFAULT_SIGNED_URL_TTL_SECONDS,
    ),
  );
  const expiresAt = Date.now() + ttlSeconds * 1000;

  const payload: SignedPayload = {
    p: projectId,
    w: workspaceId,
    b: bucketName,
    k: key,
    exp: expiresAt,
  };
  const encodedPayload = toBase64Url(encoder.encode(JSON.stringify(payload)));
  const signature = toBase64Url(await hmacSha256(secret, encodedPayload));
  const token = `${encodedPayload}.${signature}`;
  const baseOrigin = origin.replace(/\/+$/, "");

  return {
    url: `${baseOrigin}/v1/storage/signed/${token}`,
    expiresAt,
  };
}

export async function verifySignedToken(
  token: string,
  lookupSecrets: (projectId: string) => Promise<string[]>,
  now = Date.now(),
): Promise<{ projectId: string; workspaceId: string; bucketName: string; key: string }> {
  const parts = token.split(".");
  check(parts.length === 2 && parts[0]!.length > 0 && parts[1]!.length > 0, 401, "Invalid signed URL token");

  const [encodedPayload, encodedSig] = parts as [string, string];
  const payloadBytes = fromBase64Url(encodedPayload);
  const sigBytes = fromBase64Url(encodedSig);
  check(payloadBytes !== null && sigBytes !== null && sigBytes.length === 32, 401, "Invalid signed URL token");

  let rawPayload: unknown;
  try {
    rawPayload = JSON.parse(decoder.decode(payloadBytes));
  } catch {
    throw new ApiFailure(401, "Invalid signed URL token");
  }

  const parsed = signedPayloadSchema.safeParse(rawPayload);
  check(parsed.success, 401, "Invalid signed URL token");

  let key: string;
  try {
    key = validateObjectKey(parsed.data.k);
  } catch {
    throw new ApiFailure(401, "Invalid signed URL token");
  }

  check(parsed.data.exp > now, 403, "Signed URL has expired");

  const secrets = await lookupSecrets(parsed.data.p);
  let matched = false;
  for (const candidate of secrets) {
    if (!candidate) continue;
    const expected = await hmacSha256(candidate, encodedPayload);
    if (constantTimeEqual(sigBytes, expected)) {
      matched = true;
    }
  }
  check(matched, 403, "Invalid signed URL signature");

  return {
    projectId: parsed.data.p,
    workspaceId: parsed.data.w,
    bucketName: parsed.data.b,
    key,
  };
}
