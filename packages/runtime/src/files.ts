import type { SyncbaseFile } from "@syncbase/client";
import { signFileLink, verifyFileLink } from "./auth.ts";
import type { R2BucketLike } from "./bindings.ts";
import { type KeyPrefixMode, workspaceStoragePrefix } from "./object-store.ts";
import type { AuthenticatedUser } from "./worker.ts";

const filePath = /^\/sync\/files\/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})(\/sign)?$/;
const headers = { "access-control-allow-origin": "*", "cache-control": "private, no-store" };

export function isFileRequest(pathname: string): boolean {
  return pathname === "/sync/files" || pathname.startsWith("/sync/files/");
}

export function syncPreflight(): Response {
  return new Response(null, {
    status: 204,
    headers: {
      "access-control-allow-origin": "*",
      "access-control-allow-methods": "GET, POST, DELETE, OPTIONS",
      "access-control-allow-headers": "content-type, authorization, accept, x-user, x-syncbase-schema-version",
    },
  });
}

// The S3 signer needs the bytes up front. Count actual bytes even for chunked requests,
// without retaining a separate buffer for every small chunk.
async function readUpload(request: Request, limit: number): Promise<Uint8Array<ArrayBuffer> | null> {
  const length = Number(request.headers.get("content-length"));
  if (length > limit) return null;
  const reader = request.body?.getReader();
  if (!reader) return new Uint8Array();
  let bytes = new Uint8Array(0);
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return bytes.subarray(0, size);
    const next = size + value.byteLength;
    if (next > limit) {
      await reader.cancel();
      return null;
    }
    if (next > bytes.length) {
      const capacity = Math.min(limit, Math.max(length || 0, next, bytes.length * 2));
      const grown = new Uint8Array(capacity);
      grown.set(bytes);
      bytes = grown;
    }
    bytes.set(value, size);
    size = next;
  }
}

/** Files are independent of the WAL. Any replica can serve them from the shared bucket. */
export async function handleFileRequest(
  request: Request,
  url: URL,
  auth: AuthenticatedUser | null,
  bucket: R2BucketLike,
  options: { maxFileBytes?: number; keyPrefixMode?: KeyPrefixMode; fileSigningSecret?: string; workspaceId?: string },
): Promise<Response> {
  const { maxFileBytes = 0, keyPrefixMode, fileSigningSecret } = options;
  const error = (status: number, error: string) => Response.json({ error }, { status, headers });
  const link = url.searchParams.get("link");
  if (!auth && link === null) return error(401, "Unauthorized");
  if (maxFileBytes <= 0 || !Number.isSafeInteger(maxFileBytes)) return error(404, "Files disabled");
  const match = filePath.exec(url.pathname);
  const id = match?.[1];
  const signing = !!match?.[2];
  let workspaceId = auth?.workspaceId;
  if (link !== null) {
    if (!fileSigningSecret || !id || signing || request.method !== "GET") return error(403, "Invalid file link");
    const verified = await verifyFileLink(id, link, fileSigningSecret);
    if (!verified) return error(403, "Invalid or expired file link");
    workspaceId = verified;
  }
  if (!workspaceId || (options.workspaceId !== undefined && options.workspaceId !== workspaceId)) {
    return error(401, "Unauthorized");
  }
  const workspace = encodeURIComponent(workspaceId);
  if (!workspace || workspace === "." || workspace === "..") return error(400, "Invalid workspace");
  const prefix = `${workspaceStoragePrefix(workspace, undefined, keyPrefixMode)}/files/`;

  if (auth && url.pathname === "/sync/files") {
    if (request.method !== "POST") return error(405, "Expected POST");
    const name = url.searchParams.get("name") ?? "file";
    if (!name || name.length > 255 || /[\x00-\x1f\x7f/\\]/.test(name) || name === "." || name === "..") {
      return error(400, "Invalid filename");
    }
    const syncGroups = [...new Set(url.searchParams.getAll("syncGroup"))];
    if (syncGroups.some((group) => !group || !auth.syncGroups.includes(group))) return error(403, "Forbidden group");
    const contentType = request.headers.get("content-type") || "application/octet-stream";
    if (contentType.length > 255 || /[^\x20-\x7e]/.test(contentType)) return error(400, "Invalid content type");
    const bytes = await readUpload(request, maxFileBytes);
    if (!bytes) return error(413, `File exceeds ${maxFileBytes} bytes`);
    const file: SyncbaseFile = { id: crypto.randomUUID(), name, contentType, size: bytes.length, syncGroups };
    const key = prefix + file.id;
    // Publish access metadata last. Keep the content object byte-for-byte identical on every backend.
    try {
      const stored = await bucket.put(key, bytes, { httpMetadata: { contentType } });
      if (stored === null || stored === "conflict") return error(502, "File storage failed");
      const published = await bucket.put(`${key}.json`, JSON.stringify({ ...file, owner: auth.userId }));
      if (published === null || published === "conflict") throw new Error("File metadata storage failed");
    } catch {
      // Either write may have landed before a timeout. The id has not been handed out yet.
      await bucket.delete([key, `${key}.json`]);
      return error(502, "File storage failed");
    }
    return Response.json(file, { status: 201, headers });
  }

  if (!id) return error(404, "File not found");
  if (signing ? request.method !== "POST" : request.method !== "GET" && request.method !== "DELETE") {
    return error(405, signing ? "Expected POST" : "Expected GET or DELETE");
  }
  const key = prefix + id;
  const meta = await bucket.get(`${key}.json`);
  if (!meta) return error(404, "File not found");
  const file = JSON.parse(await meta.text()) as SyncbaseFile & { owner: string };
  if (link === null && auth) {
    const owner = file.owner === auth.userId;
    const visible = file.syncGroups.length ? file.syncGroups.some((group) => auth.syncGroups.includes(group)) : owner;
    if (!visible) return error(404, "File not found");
    if (signing) {
      if (!fileSigningSecret) return error(404, "Signed file links disabled");
      const ttl = Number(url.searchParams.get("expiresInSeconds") ?? 300);
      if (!Number.isInteger(ttl) || ttl < 1 || ttl > 3600) return error(400, "Link lifetime must be 1 to 3600 seconds");
      const token = await signFileLink(id, workspaceId, Date.now() + ttl * 1000, fileSigningSecret);
      return Response.json({ link: token }, { headers });
    }
    if (request.method === "DELETE") {
      if (!owner) return error(403, "Only the uploader can delete a file");
      await bucket.delete(key);
      await bucket.delete(`${key}.json`);
      return new Response(null, { status: 204, headers });
    }
  }
  const object = await bucket.get(key);
  if (!object) return error(404, "File not found");
  const filename = encodeURIComponent(file.name).replace(/['()*]/g, (c) => `%${c.charCodeAt(0).toString(16)}`);
  const inline = link !== null && /^image\/(png|jpeg|gif|webp|avif)$/i.test(file.contentType);
  return new Response(object.body ?? await object.arrayBuffer(), {
    headers: {
      ...headers,
      "content-type": file.contentType,
      "content-disposition": `${inline ? "inline" : "attachment"}; filename*=UTF-8''${filename}`,
      "referrer-policy": "no-referrer",
      "x-content-type-options": "nosniff",
      "content-security-policy": "default-src 'none'; sandbox",
    },
  });
}
