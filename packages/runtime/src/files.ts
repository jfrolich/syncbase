import { MAX_FILE_PARTS, type SyncbaseFile, streamParts } from "@syncbase/client";
import { signFileLink, verifyFileLink } from "./auth.ts";
import type { R2BucketLike } from "./bindings.ts";
import { type KeyPrefixMode, workspaceStoragePrefix } from "./object-store.ts";
import type { AuthenticatedUser } from "./worker.ts";

const fileId = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
/** An upload that does not say its length is cut in pieces of this size: a bucket has to know the size of what it gets. */
const PIECE_BYTES = 8 * 1024 * 1024;
const filePath = /^\/sync\/files\/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})(\/sign)?$/;
const headers = { "access-control-allow-origin": "*", "access-control-expose-headers": "accept-ranges, content-range, etag", "cache-control": "private, no-store" };

export function isFileRequest(pathname: string): boolean {
  return pathname === "/sync/files" || pathname.startsWith("/sync/files/");
}

export function syncPreflight(): Response {
  return new Response(null, {
    status: 204,
    headers: {
      "access-control-allow-origin": "*",
      "access-control-allow-methods": "GET, POST, DELETE, OPTIONS",
      "access-control-allow-headers": "content-type, authorization, accept, x-user, x-syncbase-schema-version, range, if-range",
    },
  });
}

/** What a bucket holds about a file. The bytes of one that came in parts are in those. Older files do not have the `sizes` of theirs. */
interface StoredFile extends SyncbaseFile { owner: string; parts?: string[]; sizes?: number[] }

interface Span { offset: number; length: number }

/** The one range a request asks for. Null is all of it, also for a header we do not follow: HTTP lets a server ignore those. */
function rangeOf(header: string | null, size: number): Span | "outside" | null {
  const [, from, to] = /^bytes=(\d*)-(\d*)$/i.exec(header?.trim() ?? "") ?? [];
  if (from === undefined || to === undefined || (!from && !to)) return null;
  if (!from) return Number(to) && size ? { offset: Math.max(0, size - Number(to)), length: Math.min(size, Number(to)) } : "outside";
  if (to && Number(to) < Number(from)) return null;
  if (Number(from) >= size) return "outside";
  return { offset: Number(from), length: (to ? Math.min(size, Number(to) + 1) : size) - Number(from) };
}

/** Where a range of a file is in its parts. */
function within(sizes: number[], { offset, length }: Span): { part: number; range: Span }[] {
  const out: { part: number; range: Span }[] = [];
  let start = 0;
  sizes.forEach((size, part) => {
    const from = Math.max(offset, start), to = Math.min(offset + length, start + size);
    if (from < to) out.push({ part, range: { offset: from - start, length: to - from } });
    start += size;
  });
  return out;
}

/** The objects, or a range of each, one after the other. */
function joined(bucket: R2BucketLike, pieces: { key: string; range?: Span }[], size: number): ReadableStream<Uint8Array> {
  // On Workers a response has a Content-Length only when its stream knows it.
  const { FixedLengthStream = null } = globalThis as { FixedLengthStream?: new (size: number) => TransformStream<Uint8Array, Uint8Array> };
  const { readable, writable } = FixedLengthStream ? new FixedLengthStream(size) : new TransformStream<Uint8Array, Uint8Array>();
  void (async () => {
    for (const { key, range } of pieces) {
      const part = await bucket.get(key, { stream: true, range });
      if (!part) throw new Error(`Part of a file is missing: ${key}`);
      await (part.body ?? new Response(await part.arrayBuffer()).body!).pipeTo(writable, { preventClose: true });
    }
    await writable.close();
  })().catch((err) => writable.abort(err).catch(() => {}));
  return readable;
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
    // A large file comes as files of its own first, and this makes them one.
    const parts = url.searchParams.getAll("part");
    if (parts.length) {
      if (parts.length > MAX_FILE_PARTS || new Set(parts).size < parts.length || !parts.every((part) => fileId.test(part))) return error(400, "Invalid parts");
      const found = await Promise.all(parts.map(async (part) => {
        const meta = await bucket.get(`${prefix}${part}.json`);
        return meta && JSON.parse(await meta.text()) as StoredFile;
      }));
      if (!found.every((part) => part && part.owner === auth.userId && !part.parts)) return error(404, "File not found");
      const sizes = found.map((part) => part!.size), size = sizes.reduce((sum, n) => sum + n, 0);
      if (size > maxFileBytes) return error(413, `File exceeds ${maxFileBytes} bytes`);
      const file: SyncbaseFile = { id: crypto.randomUUID(), name, contentType, size, syncGroups };
      try {
        await bucket.put(`${prefix}${file.id}.json`, JSON.stringify({ ...file, owner: auth.userId, parts, sizes }));
      } catch {
        await bucket.delete(`${prefix}${file.id}.json`);
        return error(502, "File storage failed");
      }
      // From here on they are only reached through the whole.
      await bucket.delete(parts.map((part) => `${prefix}${part}.json`));
      return Response.json(file, { status: 201, headers });
    }
    // The file goes to the bucket as it comes in and is never in memory whole.
    const length = request.headers.get("content-length") ?? (request.body ? null : "0"), id = crypto.randomUUID(), key = prefix + id;
    const tooLarge = () => error(413, `File exceeds ${maxFileBytes} bytes`);
    if (Number(length) > maxFileBytes) return tooLarge();
    const pieces: string[] = [], sizes: number[] = [];
    const store = async (key: string, bytes: ReadableStream<Uint8Array> | Uint8Array | string, size: number) => {
      const stored = await bucket.put(key, bytes, { httpMetadata: { contentType }, size });
      if (stored === null || stored === "conflict") throw new Error("File storage failed");
    };
    // Either write may have landed before a timeout. The id has not been handed out yet.
    const undo = () => bucket.delete([key, `${key}.json`, ...pieces.map((piece) => prefix + piece)]);
    let size = Number(length);
    try {
      if (length !== null) await store(key, request.body ?? "", size);
      else for await (const { bytes, last } of streamParts(request.body!, PIECE_BYTES)) {
        size += bytes.byteLength;
        if (size > maxFileBytes) {
          await undo();
          return tooLarge();
        }
        // A small one is stored like any other.
        if (last && !pieces.length) { await store(key, bytes, size); break; }
        pieces.push(crypto.randomUUID());
        sizes.push(bytes.byteLength);
        await store(prefix + pieces.at(-1), bytes, bytes.byteLength);
      }
      const file: SyncbaseFile = { id, name, contentType, size, syncGroups };
      // Publish access metadata last. Keep the content byte-for-byte identical on every backend.
      const published = await bucket.put(`${key}.json`, JSON.stringify({ ...file, owner: auth.userId, ...(pieces.length ? { parts: pieces, sizes } : {}) }));
      if (published === null || published === "conflict") throw new Error("File metadata storage failed");
      return Response.json(file, { status: 201, headers });
    } catch {
      await undo();
      return error(502, "File storage failed");
    }
  }

  if (!id) return error(404, "File not found");
  if (signing ? request.method !== "POST" : request.method !== "GET" && request.method !== "DELETE") {
    return error(405, signing ? "Expected POST" : "Expected GET or DELETE");
  }
  const key = prefix + id;
  const meta = await bucket.get(`${key}.json`);
  if (!meta) return error(404, "File not found");
  const file = JSON.parse(await meta.text()) as StoredFile;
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
      await bucket.delete(file.parts?.map((part) => prefix + part) ?? key);
      await bucket.delete(`${key}.json`);
      return new Response(null, { status: 204, headers });
    }
  }
  // A file never changes, so its id says which bytes these are.
  const etag = `"${id}"`, ifRange = request.headers.get("if-range"), ranges = !file.parts || !!file.sizes;
  const range = ranges && (ifRange === null || ifRange === etag) ? rangeOf(request.headers.get("range"), file.size) : null;
  if (range === "outside") return Response.json({ error: "Range outside the file" }, { status: 416, headers: { ...headers, "content-range": `bytes */${file.size}` } });
  const length = range ? range.length : file.size;
  let body: ReadableStream<Uint8Array> | ArrayBuffer;
  if (file.parts) {
    const { parts, sizes } = file;
    body = joined(bucket, range ? within(sizes!, range).map(({ part, range }) => ({ key: prefix + parts[part], range })) : parts.map((part) => ({ key: prefix + part })), length);
  } else {
    const object = await bucket.get(key, { stream: true, ...(range ? { range } : {}) });
    if (!object) return error(404, "File not found");
    body = object.body ?? await object.arrayBuffer();
  }
  const filename = encodeURIComponent(file.name).replace(/['()*]/g, (c) => `%${c.charCodeAt(0).toString(16)}`);
  const inline = link !== null && /^image\/(png|jpeg|gif|webp|avif)$/i.test(file.contentType);
  return new Response(body, {
    status: range ? 206 : 200,
    headers: {
      ...headers,
      ...(ranges ? { "accept-ranges": "bytes" } : {}),
      ...(range ? { "content-range": `bytes ${range.offset}-${range.offset + length - 1}/${file.size}` } : {}),
      etag,
      "content-type": file.contentType,
      "content-length": String(length),
      "content-disposition": `${inline ? "inline" : "attachment"}; filename*=UTF-8''${filename}`,
      "referrer-policy": "no-referrer",
      "x-content-type-options": "nosniff",
      "content-security-policy": "default-src 'none'; sandbox",
    },
  });
}
