import { describe, expect, test } from "bun:test";
import { mkdtempSync, readdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { MemoryObjectStore, ObjectStoreError, segmentBlockCacheKey } from "@syncbase/cf";
import { runObjectStoreConformance } from "../../cf/test/store-conformance.ts";
import {
  DiskSegmentBlockCache,
  FileSystemObjectStore,
  S3ObjectStore,
  parseListObjectsV2,
} from "../src/index.ts";

const xmlEscape = (s: string) =>
  s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

/**
 * In-process S3 endpoint with the conditional-request behavior of AWS S3:
 * `If-None-Match: *` and `If-Match` on PUT (412), `If-None-Match` on GET
 * (304), `Content-Range` on range reads, and ListObjectsV2 with `prefix`,
 * `start-after` and `max-keys`.
 */
function startMockS3(bucket: string) {
  const mem = new MemoryObjectStore();
  const requests: Array<{ method: string; path: string; headers: Record<string, string> }> = [];
  const failNext: number[] = [];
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
              `<Contents><Key>${xmlEscape(o.key)}</Key><LastModified>2026-12-01T00:00:00.000Z</LastModified>` +
              `<ETag>${xmlEscape(quoted(o.etag!))}</ETag><Size>${o.size}</Size><StorageClass>STANDARD</StorageClass></Contents>`,
          )
          .join("");
        return new Response(
          `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>${bucket}</Name>` +
            `<KeyCount>${res.objects.length}</KeyCount><IsTruncated>${res.truncated}</IsTruncated>${contents}</ListBucketResult>`,
          { headers: { "content-type": "application/xml" } },
        );
      }

      if (req.method === "PUT") {
        const body = new Uint8Array(await req.arrayBuffer());
        const ifNoneMatch = headers["if-none-match"];
        const ifMatch = headers["if-match"];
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
        const range = headers["range"];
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
  return { server, mem, requests, failNext };
}

describe("ObjectStoreLike conformance: S3ObjectStore against an S3-compatible HTTP endpoint", () => {
  let mock: ReturnType<typeof startMockS3> | null = null;
  let n = 0;
  runObjectStoreConformance(
    () => {
      mock = startMockS3("syncbase-test");
      return new S3ObjectStore({
        endpoint: `http://127.0.0.1:${mock.server.port}`,
        bucket: "syncbase-test",
        region: "auto",
        accessKeyId: "k",
        secretAccessKey: "s",
        // A key prefix, so prefix handling in list/start-after is covered too.
        keyPrefix: `env/run-${n++}`,
      });
    },
    { cleanup: () => void mock?.server.stop(true) },
  );
});

describe("S3ObjectStore conditional requests", () => {
  function setup(options: { retryAttempts?: number } = {}) {
    const mock = startMockS3("b");
    const store = new S3ObjectStore({
      endpoint: `http://127.0.0.1:${mock.server.port}`,
      bucket: "b",
      accessKeyId: "k",
      secretAccessKey: "s",
      keyPrefix: "p",
      retryBaseDelayMs: 1,
      ...options,
    });
    return { mock, store };
  }

  test("sends If-None-Match: *, If-Match and If-None-Match, signed, and maps 412 / 304", async () => {
    const { mock, store } = setup();
    try {
      const created = await store.put("ws/manifest.json", "{}", {
        onlyIf: { absent: true },
        httpMetadata: { contentType: "application/json", cacheControl: "no-cache" },
      });
      if (created === "conflict") throw new Error("unexpected conflict");
      let last = mock.requests.at(-1)!;
      expect(last.headers["if-none-match"]).toBe("*");
      expect(last.headers["content-type"]).toBe("application/json");
      expect(last.headers["cache-control"]).toBe("no-cache");
      // Conditional headers are part of the signature, or S3 rejects the request.
      expect(last.headers["authorization"]).toContain("if-none-match");

      expect(await store.put("ws/manifest.json", "{}", { onlyIf: { absent: true } })).toBe("conflict");

      const swapped = await store.put("ws/manifest.json", '{"g":1}', { onlyIf: { etag: created.etag } });
      last = mock.requests.at(-1)!;
      expect(last.headers["if-match"]).toBe(`"${created.etag}"`);
      expect(last.headers["authorization"]).toContain("if-match");
      expect(swapped).not.toBe("conflict");
      expect(await store.put("ws/manifest.json", "x", { onlyIf: { etag: created.etag } })).toBe("conflict");

      const etag = (swapped as { etag: string }).etag;
      expect(await store.get("ws/manifest.json", { ifNoneMatch: etag })).toBe("not-modified");
      expect(mock.requests.at(-1)!.headers["if-none-match"]).toBe(`"${etag}"`);

      // If-Match on a key that does not exist (404 on S3) is a conflict, not an error.
      expect(await store.put("ws/none.json", "x", { onlyIf: { etag } })).toBe("conflict");
    } finally {
      mock.server.stop(true);
    }
  });

  test("retries 409 and 429 with backoff, then throws a retryable ObjectStoreError", async () => {
    const { mock, store } = setup({ retryAttempts: 3 });
    try {
      // S3 answers 409 when a delete races a conditional put; R2 answers 429 under same-key pressure.
      mock.failNext.push(409, 429);
      const before = mock.requests.length;
      const res = await store.put("wal/1", "batch", { onlyIf: { absent: true } });
      expect(res).not.toBe("conflict");
      expect(mock.requests.length - before).toBe(3);

      mock.failNext.push(429, 429, 429);
      const err = await store.put("wal/2", "batch", { onlyIf: { absent: true } }).then(
        () => null,
        (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(ObjectStoreError);
      expect((err as ObjectStoreError).status).toBe(429);
      expect((err as ObjectStoreError).retryable).toBe(true);
      expect(await store.get("wal/2")).toBeNull();

      mock.failNext.push(503);
      expect(await store.list({ prefix: "wal/" })).toMatchObject({ objects: [{ key: "wal/1", size: 5 }] });
    } finally {
      mock.server.stop(true);
    }
  });

  test("ListObjectsV2 sends prefix, start-after and max-keys under the key prefix and strips it again", async () => {
    const { mock, store } = setup();
    try {
      for (const k of ["packs/a&b", "packs/c<d>", "packs/e"]) await store.put(k, k);
      const page = await store.list({ prefix: "packs/", startAfter: "packs/a&b", limit: 1 });
      const sent = new URL(`http://x${mock.requests.at(-1)!.path}`).searchParams;
      expect(sent.get("list-type")).toBe("2");
      expect(sent.get("prefix")).toBe("p/packs/");
      expect(sent.get("start-after")).toBe("p/packs/a&b");
      expect(sent.get("max-keys")).toBe("1");
      // XML entities in keys are decoded.
      expect(page).toEqual({
        objects: [{ key: "packs/c<d>", size: 10, etag: expect.any(String) }],
        truncated: true,
        nextCursor: "packs/c<d>",
      });
      expect(page.objects[0]!.etag).not.toContain('"');
      // The legacy string form still returns keys only.
      expect(await store.list("packs/")).toEqual(["packs/a&b", "packs/c<d>", "packs/e"]);
    } finally {
      mock.server.stop(true);
    }
  });

  test("parseListObjectsV2 reads Key, Size, ETag and IsTruncated", () => {
    const xml =
      `<ListBucketResult><IsTruncated>true</IsTruncated>` +
      `<Contents><Key>a/1.sbpack</Key><Size>120</Size><ETag>&quot;abc123&quot;</ETag></Contents>` +
      `<Contents><Key>a/2 &amp; 3.sbpack</Key><ETag>"def"</ETag><Size>7</Size></Contents>` +
      `<Contents><Key>a/no-meta</Key></Contents></ListBucketResult>`;
    expect(parseListObjectsV2(xml)).toEqual({
      objects: [
        { key: "a/1.sbpack", size: 120, etag: "abc123" },
        { key: "a/2 & 3.sbpack", size: 7, etag: "def" },
        { key: "a/no-meta", size: 0 },
      ],
      truncated: true,
    });
    expect(parseListObjectsV2("<ListBucketResult></ListBucketResult>")).toEqual({ objects: [], truncated: false });
  });
});

describe("FileSystemObjectStore on disk", () => {
  test("writes are atomic renames: no temp or lock file is ever listed, and keys cannot escape the root", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-fs-store-"));
    try {
      const store = new FileSystemObjectStore(dir);
      await store.put("ws/manifest.json", "{}", { onlyIf: { absent: true } });
      await store.put("ws/segments/s1.sbseg", new Uint8Array(1000));
      const listed = await store.list({ prefix: "" });
      expect(listed.objects.map((o) => [o.key, o.size])).toEqual([
        ["ws/manifest.json", 2],
        ["ws/segments/s1.sbseg", 1000],
      ]);
      // Nothing is left behind in the temp directory.
      expect(readdirSync(path.join(dir, ".sb-tmp"))).toEqual([]);
      await expect(store.put("../outside", "x")).rejects.toThrow("Invalid object key");
      await expect(store.get(".sb-tmp/x")).rejects.toThrow("Invalid object key");

      // The etag is stable across reads and across a second handle (another process).
      const other = new FileSystemObjectStore(dir);
      const a = await store.head("ws/manifest.json");
      const b = await other.head("ws/manifest.json");
      expect(b).toEqual(a);
      const swapped = await other.put("ws/manifest.json", '{"g":1}', { onlyIf: { etag: a!.etag } });
      expect(swapped).not.toBe("conflict");
      expect(await store.put("ws/manifest.json", "stale", { onlyIf: { etag: a!.etag } })).toBe("conflict");
      expect(await (await store.get("ws/manifest.json"))!.text()).toBe('{"g":1}');
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("DiskSegmentBlockCache", () => {
  test("persists blocks across instances and evicts least recently used files beyond maxBytes", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-block-cache-"));
    try {
      const key = (n: number) => segmentBlockCacheKey("ws/segments/s1.sbseg", "block", n * 100, 100);
      const cache = new DiskSegmentBlockCache(dir, { maxBytes: 250 });
      expect(await cache.get(key(0))).toBeUndefined();
      await cache.set(key(0), new Uint8Array(100).fill(1));
      await cache.set(key(1), new Uint8Array(100).fill(2));
      expect(cache.byteSize).toBe(200);
      expect((await cache.get(key(0)))![0]).toBe(1); // key 0 is now the most recent
      await cache.set(key(2), new Uint8Array(100).fill(3));
      expect(cache.byteSize).toBe(200);
      expect(await cache.get(key(1))).toBeUndefined();
      expect(readdirSync(dir)).toHaveLength(2);

      // A new process adopts the files on disk.
      const reopened = new DiskSegmentBlockCache(dir, { maxBytes: 250 });
      expect(reopened.size).toBe(2);
      expect(reopened.byteSize).toBe(200);
      expect((await reopened.get(key(2)))![99]).toBe(3);
      expect((await reopened.get(key(0)))![0]).toBe(1);
      expect(reopened.hits).toBe(2);

      // A smaller budget trims on open; an oversized block is not stored.
      const small = new DiskSegmentBlockCache(dir, { maxBytes: 100 });
      expect(small.size).toBe(1);
      await small.set(key(9), new Uint8Array(101));
      expect(await small.get(key(9))).toBeUndefined();
      await small.delete(key(0));
      await small.delete(key(2));
      expect(readdirSync(dir)).toEqual([]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
