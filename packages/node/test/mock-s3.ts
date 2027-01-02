/** In-process S3 endpoint shared by the object-store and cluster tests. */

import { MemoryObjectStore, type ObjectUpload } from "@syncbase/runtime";

export interface MockS3Quirks {
  /** A PUT with `If-None-Match: *` overwrites an existing object. */
  ignoreIfNoneMatch?: boolean;
  /** A PUT with `If-Match` succeeds whatever the stored etag. */
  ignoreIfMatch?: boolean;
  /** A DELETE with `If-Match` removes the object whatever its etag. */
  ignoreIfMatchOnDelete?: boolean;
  /** A GET with `Range` answers 200 with the whole object. */
  ignoreRange?: boolean;
}

const xmlEscape = (s: string) =>
  s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

/**
 * In-process S3 endpoint with the conditional-request behavior of AWS S3:
 * `If-None-Match: *` and `If-Match` on PUT (412), `If-Match` on DELETE (412),
 * `If-None-Match` on GET (304), `Content-Range` on range reads, and ListObjectsV2 with `prefix`,
 * `start-after` and `max-keys`. Every request is recorded in `requests`, and
 * one without an AWS SigV4 `Authorization` header is refused.
 *
 * `quirks` (mutable on the returned handle) turn it into a store that accepts
 * a conditional or range header and ignores it, as some S3-compatible
 * services do.
 */
export function startMockS3(bucket: string, initialQuirks: MockS3Quirks = {}) {
  const quirks: MockS3Quirks = { ...initialQuirks };
  const mem = new MemoryObjectStore();
  const requests: Array<{ method: string; path: string; headers: Record<string, string> }> = [];
  const failNext: number[] = [];
  const uploads = new Map<string, ObjectUpload>();
  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const headers = Object.fromEntries(req.headers.entries());
      requests.push({ method: req.method, path: url.pathname + url.search, headers });
      if (!headers["authorization"]?.startsWith("AWS4-HMAC-SHA256")) {
        return new Response("AccessDenied", { status: 403 });
      }
      const injected = failNext.shift();
      if (injected) return new Response(`<Error><Code>Injected${injected}</Code></Error>`, { status: injected });

      const parts = url.pathname.split("/").filter(Boolean);
      if (parts[0] !== bucket) return new Response("NoSuchBucket", { status: 404 });
      const key = decodeURIComponent(parts.slice(1).join("/"));
      const quoted = (etag: string) => `"${etag}"`;

      if (req.method === "GET" && url.searchParams.get("list-type") === "2") {
        const res = await mem.list({
          prefix: url.searchParams.get("prefix") ?? "",
          startAfter: url.searchParams.get("start-after") ?? undefined,
          limit: url.searchParams.has("max-keys") ? Number(url.searchParams.get("max-keys")) : 1000,
        });
        const contents = res.objects
          .map(
            (o) =>
              `<Contents><Key>${xmlEscape(o.key)}</Key><LastModified>${new Date(o.lastModifiedMs ?? 0).toISOString()}</LastModified>` +
              `<ETag>${xmlEscape(quoted(o.etag!))}</ETag><Size>${o.size}</Size><StorageClass>STANDARD</StorageClass></Contents>`,
          )
          .join("");
        return new Response(
          `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>${bucket}</Name>` +
            `<KeyCount>${res.objects.length}</KeyCount><IsTruncated>${res.truncated}</IsTruncated>${contents}</ListBucketResult>`,
          { headers: { "content-type": "application/xml" } },
        );
      }

      if (req.method === "POST" && url.searchParams.has("uploads")) {
        const id = `upload-${uploads.size + 1}`;
        uploads.set(id, await mem.upload(key));
        return new Response(`<InitiateMultipartUploadResult><UploadId>${id}</UploadId></InitiateMultipartUploadResult>`);
      }
      const upload = uploads.get(url.searchParams.get("uploadId") ?? "");
      if (url.searchParams.has("uploadId") && !upload) return new Response("<Error><Code>NoSuchUpload</Code></Error>", { status: 404 });
      if (upload && req.method === "PUT") {
        const number = Number(url.searchParams.get("partNumber"));
        await upload.part(number, new Uint8Array(await req.arrayBuffer()));
        return new Response(null, { headers: { etag: quoted(`part-${number}`) } });
      }
      if (upload) {
        uploads.delete(url.searchParams.get("uploadId")!);
        if (req.method === "DELETE") {
          await upload.abort();
          return new Response(null, { status: 204 });
        }
        const named = [...(await req.text()).matchAll(/<PartNumber>(\d+)<\/PartNumber><ETag>"part-\1"<\/ETag>/g)];
        if (!named.length) return new Response("<Error><Code>InvalidPart</Code></Error>");
        await upload.finish();
        return new Response("<CompleteMultipartUploadResult/>");
      }

      if (req.method === "PUT") {
        const body = new Uint8Array(await req.arrayBuffer());
        const ifNoneMatch = quirks.ignoreIfNoneMatch ? undefined : headers["if-none-match"];
        const ifMatch = quirks.ignoreIfMatch ? undefined : headers["if-match"];
        const res = await mem.put(
          key,
          body,
          ifNoneMatch === "*"
            ? { onlyIf: { absent: true } }
            : ifMatch
              ? { onlyIf: { etag: ifMatch.replace(/"/g, "") } }
              : undefined,
        );
        if (res === "conflict") {
          // AWS answers 404 for If-Match on a missing key, 412 otherwise.
          const exists = (await mem.head(key)) !== null;
          return new Response("<Error><Code>PreconditionFailed</Code></Error>", {
            status: ifMatch && !exists ? 404 : 412,
          });
        }
        return new Response(null, { status: 200, headers: { etag: quoted(res.etag) } });
      }

      if (req.method === "DELETE") {
        const ifMatch = quirks.ignoreIfMatchOnDelete ? undefined : headers["if-match"]?.replace(/"/g, "");
        if (ifMatch !== undefined && !(await mem.deleteIfMatch(key, ifMatch))) {
          return new Response("<Error/>", { status: (await mem.head(key)) ? 412 : 404 });
        }
        await mem.delete(key);
        return new Response(null, { status: 204 });
      }

      if (req.method === "HEAD") {
        const head = await mem.head(key);
        if (!head) return new Response(null, { status: 404 });
        return new Response(null, {
          status: 200,
          headers: { etag: quoted(head.etag), "content-length": String(head.size) },
        });
      }

      if (req.method === "GET") {
        const head = await mem.head(key);
        if (!head) return new Response("<Error><Code>NoSuchKey</Code></Error>", { status: 404 });
        if (headers["if-none-match"]?.replace(/"/g, "") === head.etag) {
          return new Response(null, { status: 304, headers: { etag: quoted(head.etag) } });
        }
        const range = quirks.ignoreRange ? undefined : headers["range"];
        let opts: { offset?: number; length?: number; suffix?: number } | undefined;
        const suffix = /^bytes=-(\d+)$/.exec(range ?? "");
        const span = /^bytes=(\d+)-(\d*)$/.exec(range ?? "");
        if (suffix) opts = { suffix: Number(suffix[1]) };
        else if (span) {
          opts = { offset: Number(span[1]), ...(span[2] ? { length: Number(span[2]) - Number(span[1]) + 1 } : {}) };
        }
        const obj = (await mem.get(key, { range: opts }))!;
        const bytes = new Uint8Array(await obj.arrayBuffer());
        return new Response(bytes, {
          status: opts ? 206 : 200,
          headers: {
            etag: quoted(obj.etag),
            ...(opts ? { "content-range": `bytes 0-${Math.max(0, bytes.length - 1)}/${head.size}` } : {}),
          },
        });
      }
      return new Response("MethodNotAllowed", { status: 405 });
    },
  });
  return { server, mem, requests, failNext, quirks };
}

export type MockS3 = ReturnType<typeof startMockS3>;
