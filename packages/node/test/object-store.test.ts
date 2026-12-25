import { describe, expect, test } from "bun:test";
import { mkdtempSync, readdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { ObjectStoreError, cacheForRole, segmentBlockCacheKey } from "@syncbase/runtime";
import { runObjectStoreConformance } from "../../runtime/test/store-conformance.ts";
import {
  DiskSegmentBlockCache,
  FileSystemObjectStore,
  S3ObjectStore,
  parseListObjectsV2,
} from "../src/index.ts";
import { startMockS3 } from "./mock-s3.ts";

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

  test("deleteIfMatch never removes an object another writer changed, also on a store that ignores If-Match there", async () => {
    for (const ignoreIfMatchOnDelete of [false, true]) {
      const { mock, store } = setup();
      mock.quirks.ignoreIfMatchOnDelete = ignoreIfMatchOnDelete;
      try {
        const old = await store.put("work/a", "idle") as { etag: string };
        const now = await store.put("work/a", "due now") as { etag: string };
        expect(await store.deleteIfMatch("work/a", old.etag)).toBe(false);
        expect(await (await store.get("work/a") as { text(): Promise<string> }).text()).toBe("due now");
        expect(await store.deleteIfMatch("work/a", now.etag)).toBe(!ignoreIfMatchOnDelete);
        expect(await store.list("")).toEqual(ignoreIfMatchOnDelete ? ["work/a"] : []);
      } finally {
        mock.server.stop(true);
      }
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
        objects: [{ key: "packs/c<d>", size: 10, etag: expect.any(String), lastModifiedMs: expect.any(Number) }],
        truncated: true,
        nextCursor: "packs/c<d>",
      });
      expect(page.objects[0]!.etag).not.toContain('"');
      // The age garbage collection goes by.
      expect(Math.abs(Date.now() - page.objects[0]!.lastModifiedMs!)).toBeLessThan(60_000);
      // The legacy string form still returns keys only.
      expect(await store.list("packs/")).toEqual(["packs/a&b", "packs/c<d>", "packs/e"]);
    } finally {
      mock.server.stop(true);
    }
  });

  test("parseListObjectsV2 reads Key, Size, ETag, LastModified and IsTruncated", () => {
    const xml =
      `<ListBucketResult><IsTruncated>true</IsTruncated>` +
      `<Contents><Key>a/1.sbpack</Key><LastModified>2026-12-01T10:00:00.000Z</LastModified><Size>120</Size><ETag>&quot;abc123&quot;</ETag></Contents>` +
      `<Contents><Key>a/2 &amp; 3.sbpack</Key><ETag>"def"</ETag><Size>7</Size></Contents>` +
      `<Contents><Key>a/no-meta</Key></Contents></ListBucketResult>`;
    expect(parseListObjectsV2(xml)).toEqual({
      objects: [
        { key: "a/1.sbpack", size: 120, etag: "abc123", lastModifiedMs: Date.UTC(2026, 11, 1, 10) },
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

describe("S3ObjectStore bounded-concurrency delete", () => {
  test("deletes many keys concurrently up to deleteConcurrency without exceeding the cap", async () => {
    let inFlight = 0;
    let maxInFlight = 0;
    const deleted: string[] = [];
    const customFetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (init?.method === "DELETE") {
        inFlight++;
        if (inFlight > maxInFlight) maxInFlight = inFlight;
        await new Promise((r) => setTimeout(r, 10));
        deleted.push(url);
        inFlight--;
        return new Response(null, { status: 204 });
      }
      return new Response("unexpected", { status: 500 });
    }) as typeof fetch;

    const store = new S3ObjectStore({
      endpoint: "http://127.0.0.1:9000",
      bucket: "b",
      region: "us-east-1",
      accessKeyId: "k",
      secretAccessKey: "s",
      fetch: customFetch,
      deleteConcurrency: 4,
    });
    const keys = Array.from({ length: 16 }, (_, i) => `seg-${i}.sbseg`);
    await store.delete(keys);
    expect(deleted).toHaveLength(16);
    expect(maxInFlight).toBeGreaterThanOrEqual(2);
    expect(maxInFlight).toBeLessThanOrEqual(4);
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

  test("a compaction scan is served cached blocks and leaves the files and their eviction order alone", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-block-cache-"));
    try {
      const key = (n: number) => segmentBlockCacheKey("ws/segments/hot.sbseg", "block", n * 100, 100);
      const scanned = (n: number) => segmentBlockCacheKey("ws/segments/input.sbseg", "block", n * 100, 100);
      // Full: blocks 0, 1, 2 with 0 the least recently used.
      const cache = new DiskSegmentBlockCache(dir, { maxBytes: 300 });
      for (const n of [0, 1, 2]) await cache.set(key(n), new Uint8Array(100).fill(n + 1));
      const files = readdirSync(dir).sort();
      expect(files).toHaveLength(3);

      for (const role of ["compactor", "gc"] as const) {
        const view = cacheForRole(cache, role)!;
        expect((await view.get(key(0)))![99]).toBe(1);
        // A scan far larger than the cache.
        for (let n = 0; n < 200; n++) {
          expect(await view.get(scanned(n))).toBeUndefined();
          await view.set(scanned(n), new Uint8Array(100));
        }
      }
      expect(readdirSync(dir).sort()).toEqual(files);
      expect([cache.inserts, cache.evictions, cache.size, cache.byteSize]).toEqual([3, 0, 3, 300]);
      expect([cache.hits, cache.misses, cache.peekHits, cache.peekMisses]).toEqual([0, 0, 2, 400]);

      // Block 0 was read by both scans and is still the first to go.
      await cache.set(key(3), new Uint8Array(100).fill(4));
      expect(cache.evictions).toBe(1);
      expect(await cache.peek(key(0))).toBeUndefined();
      for (const n of [1, 2, 3]) expect((await cache.get(key(n)))![0]).toBe(n + 1);
      expect(cacheForRole(cache, "main")).toBe(cache);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
