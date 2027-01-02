import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { FileSystemObjectStore } from "../../node/src/index.ts";
import {
  FaultInjectingObjectStore,
  MemoryObjectStore,
  MemorySegmentBlockCache,
  type PageCacheSql,
  type SegmentBlockCache,
  SqlPageCache,
  UPLOAD_PART_BYTES,
  cacheForRole,
  cachePolicy,
  ObjectStoreCapabilityError,
  ObjectStoreError,
  type ObjectStoreLike,
  type R2BucketLike,
  type R2ObjectBodyLike,
  WorkspaceSequencer,
  createEdgeCachedR2,
  objectStoreAsR2Bucket,
  probeObjectStoreCapabilities,
  segmentBlockCacheKey,
  withObjectStoreRetry,
  workspaceStoragePrefix,
  wrapR2Bucket,
} from "../src/index.ts";
import { runObjectStoreConformance } from "./store-conformance.ts";
import { rid } from "../../client/test/rid.ts";

describe("ObjectStoreLike conformance: MemoryObjectStore", () => {
  runObjectStoreConformance(() => new MemoryObjectStore());
});

describe("ObjectStoreLike conformance: FaultInjectingObjectStore (no faults)", () => {
  runObjectStoreConformance(() => new FaultInjectingObjectStore(new MemoryObjectStore()));
});

describe("ObjectStoreLike conformance: FaultInjectingObjectStore (random delays)", () => {
  // Delays reorder concurrent requests, so winners are decided by the store, not by call order.
  runObjectStoreConformance(
    () =>
      new FaultInjectingObjectStore(new MemoryObjectStore(), {
        delayMs: () => Math.random() * 3,
      }),
  );
});

describe("ObjectStoreLike conformance: FileSystemObjectStore", () => {
  let dir = "";
  runObjectStoreConformance(
    () => {
      dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-store-conformance-"));
      return new FileSystemObjectStore(dir);
    },
    { cleanup: () => rmSync(dir, { recursive: true, force: true }) },
  );
});

describe("ObjectStoreLike conformance: two FileSystemObjectStore instances on one directory", () => {
  // Two handles on one directory stand in for two processes: contended writes
  // go to both, so the winner is decided on disk.
  let dir = "";
  runObjectStoreConformance(
    () => {
      dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-store-conformance-"));
      const a = new FileSystemObjectStore(dir);
      const b = new FileSystemObjectStore(dir);
      let flip = 0;
      return {
        get: (k, o) => a.get(k, o),
        head: (k) => b.head(k),
        put: (k, v, o) => (flip++ % 2 === 0 ? a : b).put(k, v, o),
        list: (o) => b.list(o),
        delete: (k) => a.delete(k),
      };
    },
    { cleanup: () => rmSync(dir, { recursive: true, force: true }) },
  );
});

describe("ObjectStoreLike conformance: wrapR2Bucket over an R2-shaped binding", () => {
  runObjectStoreConformance(() => wrapR2Bucket(fakeR2Binding().binding));
});

/** Just enough of the Cloudflare R2 binding surface for `wrapR2Bucket`. */
function fakeR2Binding() {
  const mem = new MemoryObjectStore();
  const seen: Array<{ op: string; onlyIf?: unknown }> = [];
  const binding = {
    async get(key: string, options?: { range?: any; onlyIf?: any }) {
      const head = await mem.head(key);
      if (!head) return null;
      // A failed precondition resolves to the object without a body.
      if (options?.onlyIf?.etagDoesNotMatch === head.etag) {
        return { key, size: head.size, etag: head.etag, httpEtag: `"${head.etag}"` };
      }
      const obj = (await mem.get(key, { range: options?.range }))!;
      return {
        key,
        size: obj.size,
        etag: obj.etag,
        httpEtag: `"${obj.etag}"`,
        arrayBuffer: () => obj.arrayBuffer(),
        text: () => obj.text(),
      };
    },
    async head(key: string) {
      return mem.head(key);
    },
    async put(key: string, value: any, options?: { onlyIf?: any; httpMetadata?: any }) {
      seen.push({ op: "put", onlyIf: options?.onlyIf });
      const onlyIf = options?.onlyIf;
      let cond: { absent: true } | { etag: string } | undefined;
      if (onlyIf instanceof Headers) {
        if (onlyIf.get("If-None-Match") === "*") cond = { absent: true };
      } else if (onlyIf?.etagMatches !== undefined) {
        cond = { etag: onlyIf.etagMatches };
      }
      const res = await mem.put(key, value, cond ? { onlyIf: cond } : undefined);
      // R2 resolves null when the precondition fails.
      return res === "conflict" ? null : { key, etag: res.etag, httpEtag: `"${res.etag}"` };
    },
    async createMultipartUpload(key: string) {
      const upload = await mem.upload(key);
      const sizes: number[] = [];
      return {
        async uploadPart(partNumber: number, value: ArrayBufferView) {
          sizes[partNumber - 1] = value.byteLength;
          await upload.part(partNumber, value as Uint8Array);
          return { partNumber, etag: `part-${partNumber}` };
        },
        async complete(parts: Array<{ partNumber: number; etag: string }>) {
          // What R2 refuses: a part that is missing, and parts of unequal or too small size.
          expect(parts).toEqual(sizes.map((_, i) => ({ partNumber: i + 1, etag: `part-${i + 1}` })));
          for (const size of sizes.slice(0, -1)) expect(size).toBe(UPLOAD_PART_BYTES);
          expect(sizes.at(-1)).toBeLessThanOrEqual(UPLOAD_PART_BYTES);
          await upload.finish();
        },
        abort: () => upload.abort(),
      };
    },
    async delete(key: string | string[]) {
      await mem.delete(key);
    },
    async list(options?: { prefix?: string; startAfter?: string; limit?: number }) {
      const res = await mem.list({
        prefix: options?.prefix ?? "",
        startAfter: options?.startAfter,
        limit: options?.limit,
      });
      return { objects: res.objects, truncated: res.truncated };
    },
  };
  return { binding, seen, mem };
}

describe("wrapR2Bucket", () => {
  test("maps onlyIf to the R2 forms verified in RFC 0002 section 11", async () => {
    const { binding, seen } = fakeR2Binding();
    const store = wrapR2Bucket(binding);
    const created = await store.put("k", "v1", { onlyIf: { absent: true } });
    if (created === "conflict") throw new Error("unexpected conflict");
    const first = seen.at(-1)!.onlyIf;
    expect(first).toBeInstanceOf(Headers);
    expect((first as Headers).get("If-None-Match")).toBe("*");

    await store.put("k", "v2", { onlyIf: { etag: created.etag } });
    expect(seen.at(-1)!.onlyIf).toEqual({ etagMatches: created.etag });
    await store.put("k", "v3");
    expect(seen.at(-1)!.onlyIf).toBeUndefined();
  });

  test("a thrown 412 is a conflict; 429 (10058) and 409 are retried, then surface as retryable", async () => {
    let calls = 0;
    const failing = (message: string, failures: number) => ({
      ...fakeR2Binding().binding,
      async put() {
        calls++;
        if (calls <= failures) throw new Error(message);
        return { etag: "e1" };
      },
    });

    calls = 0;
    const precond = wrapR2Bucket(failing("put: Precondition Failed (412)", 99));
    expect(await precond.put("k", "v", { onlyIf: { etag: "x" } })).toBe("conflict");
    expect(calls).toBe(1);

    calls = 0;
    const throttled = wrapR2Bucket(
      failing("Reduce your concurrent request rate for the same object. (10058)", 2),
      { retryBaseDelayMs: 1 },
    );
    expect(await throttled.put("k", "v")).toEqual({ etag: "e1" });
    expect(calls).toBe(3);

    calls = 0;
    const stuck = wrapR2Bucket(failing("conflict (409)", 99), { retryAttempts: 3, retryBaseDelayMs: 1 });
    const err = await stuck.put("k", "v").then(
      () => null,
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(ObjectStoreError);
    expect((err as ObjectStoreError).status).toBe(409);
    expect((err as ObjectStoreError).retryable).toBe(true);
    expect(calls).toBe(3);
  });
});

describe("FaultInjectingObjectStore faults and counters", () => {
  test("409 and 429 fail before the write is applied and are retryable", async () => {
    const store = new FaultInjectingObjectStore(new MemoryObjectStore());
    store.inject({ op: "put", kind: "conflict-409" }).inject({ op: "put", kind: "throttle-429" });

    const first = await store.put("k", "v", { onlyIf: { absent: true } }).catch((e: unknown) => e);
    expect(first).toBeInstanceOf(ObjectStoreError);
    expect((first as ObjectStoreError).status).toBe(409);
    expect((first as ObjectStoreError).ambiguous).toBe(false);
    expect(await store.get("k")).toBeNull();

    // The second queued fault (429) is consumed by the retry helper's first attempt.
    const res = await withObjectStoreRetry(() => store.put("k", "v", { onlyIf: { absent: true } }), {
      baseDelayMs: 1,
    });
    expect(res).not.toBe("conflict");
    expect(store.counters.put).toBe(3);
    expect(store.counters.faults).toBe(2);
    expect(store.counters.conditionalPuts).toBe(3);
  });

  test("a timeout is not applied; a dropped response IS applied; both are ambiguous", async () => {
    const store = new FaultInjectingObjectStore(new MemoryObjectStore());
    store.inject({ op: "put", kind: "timeout", key: "wal/1" });
    const timeout = await store.put("wal/1", "batch-a", { onlyIf: { absent: true } }).catch((e: unknown) => e);
    expect((timeout as ObjectStoreError).ambiguous).toBe(true);
    expect(await store.get("wal/1")).toBeNull();

    store.inject({ op: "put", kind: "dropped-after-write", key: /^wal\// });
    const dropped = await store.put("wal/1", "batch-a", { onlyIf: { absent: true } }).catch((e: unknown) => e);
    expect((dropped as ObjectStoreError).ambiguous).toBe(true);
    // The owner reads the slot back to learn that its batch landed (RFC 0002 section 6.6).
    const back = await store.get("wal/1");
    if (!back) throw new Error("expected the dropped write to have landed");
    expect(await back.text()).toBe("batch-a");
    // An ambiguous failure is never retried blindly: a retry would hit its own write.
    store.inject({ op: "put", kind: "dropped-after-write" });
    let attempts = 0;
    await withObjectStoreRetry(
      () => {
        attempts++;
        return store.put("wal/2", "batch-b", { onlyIf: { absent: true } });
      },
      { baseDelayMs: 1 },
    ).catch(() => {});
    expect(attempts).toBe(1);
  });

  test("faults match by op and key, honor skip and times, and count operations", async () => {
    const store = new FaultInjectingObjectStore(new MemoryObjectStore());
    store.inject({ op: "get", kind: "throttle-429", key: "b", skip: 1, times: 2 });
    await store.put("a", "1");
    await store.put("b", "2");
    expect(await store.get("a")).not.toBeNull(); // other key: untouched
    expect(await store.get("b")).not.toBeNull(); // skipped once
    await expect(store.get("b")).rejects.toThrow("429");
    await expect(store.get("b")).rejects.toThrow("429");
    expect(await store.get("b")).not.toBeNull();
    await store.get("b", { range: { offset: 0, length: 1 } });
    expect(await store.put("a", "x", { onlyIf: { absent: true } })).toBe("conflict");
    await store.list({ prefix: "" });
    await store.delete("a");
    expect(store.counters).toMatchObject({
      put: 3,
      get: 6,
      list: 1,
      delete: 1,
      rangeReads: 1,
      conflicts: 1,
      conditionalPuts: 1,
      faults: 2,
    });
    store.resetCounters();
    expect(store.counters.get).toBe(0);
  });

  test("artificial delays apply per operation", async () => {
    const slept: number[] = [];
    const store = new FaultInjectingObjectStore(new MemoryObjectStore(), {
      delayMs: (op) => (op === "put" ? 250 : 40),
      sleep: async (ms) => {
        slept.push(ms);
      },
    });
    await store.put("k", "v");
    await store.get("k");
    expect(slept).toEqual([250, 40]);
  });
});

describe("stores stay usable as R2BucketLike", () => {
  test("a WorkspaceSequencer flushes segments and its manifest into each store", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-store-r2-"));
    try {
      const stores: Array<[string, R2BucketLike, MemoryObjectStore | FileSystemObjectStore]> = [];
      const mem = new MemoryObjectStore();
      stores.push(["memory", mem, mem]);
      const fs = new FileSystemObjectStore(dir);
      stores.push(["disk", fs, fs]);
      const inner = new MemoryObjectStore();
      stores.push(["adapter", objectStoreAsR2Bucket(new FaultInjectingObjectStore(inner)), inner]);

      for (const [name, r2, backing] of stores) {
        const seq = new WorkspaceSequencer({
          workspaceId: `ws-${name}`,
          schema: { models: {} },
          r2,
        });
        await seq.commitBatch({
          userId: "u",
          syncGroups: [],
          mutations: [
            { localSeq: 1, clientEventId: "c1", op: { op: "put", model: "Doc", id: rid("d1"), fields: { t: "x" }, syncGroups: [] } },
          ],
        });
        const meta = await seq.flushL0ToR2();
        expect(meta).not.toBeNull();
        const listed = await backing.list({ prefix: `workspaces/ws-${name}/` });
        const root = JSON.parse(await (await backing.get(`workspaces/ws-${name}/manifest.json`))!.text());
        // RFC 0003: the consolidation's index file (a run of tier 0) is named by the same swap.
        expect(root.index.runs).toHaveLength(1);
        const file = root.index.runs[0].files[0];
        expect(listed.objects.map((o) => o.key)).toEqual([
          `workspaces/ws-${name}/index/${file.id}.sbidx`,
          `workspaces/ws-${name}/manifest.json`,
          `workspaces/ws-${name}/packs/00000000000000000001-00000000000000000001.sbpack`,
          `workspaces/ws-${name}/segments/${meta!.id}.sbseg`,
        ]);
        expect(listed.objects[0]!.size).toBe(file.byteSize);
        expect(listed.objects[3]!.size).toBe(meta!.byteSize);
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("createEdgeCachedR2", () => {
  /** `caches.default` as a Worker has it: a request may make `limit` calls, then every call throws. */
  function fakeEdgeCache(limit: number) {
    const held = new Map<string, ArrayBuffer>();
    const state = { calls: 0, refused: 0, limit };
    const call = () => {
      if (state.calls >= state.limit) {
        state.refused++;
        throw new Error("Too many subrequests by single Worker invocation.");
      }
      state.calls++;
    };
    const cache = {
      async match(request: Request) {
        call();
        const hit = held.get(request.url);
        return hit ? new Response(hit.slice(0)) : undefined;
      },
      async put(request: Request, response: Response) {
        call();
        held.set(request.url, await response.arrayBuffer());
      },
    };
    return { cache, state, nextRequest: () => ((state.calls = 0), (state.refused = 0)) };
  }

  test("a request spends no more cache calls than it may, reads the rest from the bucket, and the cache fills over requests", async () => {
    const bytes = new Uint8Array(1000).map((_, i) => (i * 7) & 0xff);
    const inner = new MemoryObjectStore();
    await inner.put("w/segments/a.sbseg", bytes);
    await inner.put("w/manifest.json", "{}");
    let gets = 0;
    const bucket: R2BucketLike = {
      get: (key, options) => (gets++, inner.get(key, options)),
      put: (k, v, o) => inner.put(k, v as Uint8Array, o),
      delete: (k) => inner.delete(k),
    };
    const ranges = [0, 100, 200, 300, 400].map((offset) => ({ offset, length: 100 }));
    const read = async (r2: R2BucketLike, range: { offset: number; length: number }) => {
      const got = new Uint8Array(await (await r2.get("w/segments/a.sbseg", { range }))!.arrayBuffer());
      expect(Array.from(got)).toEqual(Array.from(bytes.slice(range.offset, range.offset + range.length)));
    };
    const edge = fakeEdgeCache(6);
    const globals = globalThis as { caches?: unknown };
    const before = globals.caches;
    globals.caches = { default: edge.cache };
    try {
      // Cold, all at once: three ranges are looked up and stored (six calls), two are read directly.
      let r2 = createEdgeCachedR2(bucket, { maxCacheCalls: 6 });
      await Promise.all(ranges.map((range) => read(r2, range)));
      expect({ gets, ...edge.state }).toEqual({ gets: 5, calls: 6, refused: 0, limit: 6 });

      // A hit costs one call, so each later request has calls left to store another range.
      const perRequest: Array<{ gets: number; calls: number; refused: number }> = [];
      for (let request = 0; request < 3; request++) {
        gets = 0;
        edge.nextRequest();
        r2 = createEdgeCachedR2(bucket, { maxCacheCalls: 6 });
        for (const range of ranges) await read(r2, range);
        perRequest.push({ gets, calls: edge.state.calls, refused: edge.state.refused });
      }
      expect(perRequest).toEqual([
        { gets: 2, calls: 5, refused: 0 },
        { gets: 1, calls: 6, refused: 0 },
        { gets: 0, calls: 5, refused: 0 },
      ]);

      // The manifest changes in place: never cached.
      edge.nextRequest();
      expect(await (await r2.get("w/manifest.json"))!.text()).toBe("{}");
      expect(edge.state.calls).toBe(0);

      // The request spent its calls elsewhere: the first lookup fails, and every read is still answered.
      edge.state.limit = 0;
      gets = 0;
      r2 = createEdgeCachedR2(bucket);
      for (const range of ranges) await read(r2, range);
      expect({ gets, ...edge.state }).toEqual({ gets: 5, calls: 0, refused: 1, limit: 0 });
    } finally {
      globals.caches = before;
    }
  });
});

/** SQLite as a Durable Object's `ctx.storage.sql` gives it: BLOBs are bound and returned as `ArrayBuffer`. */
function durableObjectSql(db: Database): PageCacheSql {
  return {
    exec<T>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      const args = bindings.map((b) => (b instanceof ArrayBuffer ? new Uint8Array(b) : b)) as any[];
      if (!/^\s*SELECT/i.test(query)) {
        stmt.run(...args);
        return { toArray: () => [] as T[] };
      }
      const rows = (stmt.all(...args) as Record<string, unknown>[]).map((r) =>
        Object.fromEntries(Object.entries(r).map(([k, v]) => [k, v instanceof Uint8Array ? v.slice().buffer : v])),
      );
      return { toArray: () => rows as T[] };
    },
  };
}

describe("SqlPageCache", () => {
  /** An object of `size` bytes whose byte `i` is `(seed + i * 7) % 251`. */
  const content = (seed: number, size: number) => Uint8Array.from({ length: size }, (_, i) => (seed + i * 7) % 251);
  const slice = (seed: number, offset: number, length: number) => Array.from(content(seed, offset + length).subarray(offset));
  /** A bucket of two objects (`a`: 1,000 bytes, `b`: 130) that records every range read from it. */
  function bucket() {
    const store = new MemoryObjectStore();
    const reads: string[] = [];
    const r2: R2BucketLike = {
      async get(key, options) {
        const r = options?.range;
        reads.push(r ? `${key}@${r.offset}+${r.length}` : key);
        return store.get(key, options) as Promise<R2ObjectBodyLike | null>;
      },
      put: (key, value, options) => store.put(key, value as Uint8Array, options),
      delete: (key) => store.delete(key),
    };
    return { store, reads, r2 };
  }
  const read = async (r2: R2BucketLike, key: string, offset: number, length: number) =>
    Array.from(new Uint8Array(await (await r2.get(key, { range: { offset, length } }))!.arrayBuffer()));

  test("a range inside what fill read is answered from the table, also after a restart; any other is the bucket's, and stores nothing", async () => {
    const { store, reads, r2 } = bucket();
    await store.put("a", content(3, 1000));
    await store.put("b", content(9, 130));
    const db = new Database(":memory:");
    const cache = new SqlPageCache(durableObjectSql(db), { pageBytes: 100 });
    cache.setObjects("", new Map([["a", 1000], ["b", 130]]));
    // Bytes 250..550 of `a` lie in pages 2..5, and `b` is two pages, the last one short.
    const ranges = [{ key: "a", offset: 250, length: 300 }, { key: "b", offset: 0, length: 130 }];
    expect(await cache.fill(r2, ranges, { budgetBytes: 10_000, concurrency: 1 })).toEqual({ bytes: 530, ranges: 2, full: false });
    expect(reads).toEqual(["a@200+400", "b@0+130"]);
    reads.length = 0;
    const paged = cache.through(r2);
    // Ranges in those pages, whoever asks and also across their boundaries, read nothing.
    expect(await read(paged, "a", 200, 1)).toEqual(slice(3, 200, 1));
    expect(await read(paged, "a", 350, 70)).toEqual(slice(3, 350, 70));
    expect(await read(paged, "a", 499, 101)).toEqual(slice(3, 499, 101));
    expect(await read(paged, "b", 95, 35)).toEqual(slice(9, 95, 35));
    expect([reads, cache.hits]).toEqual([[], 4]);
    // A range that reaches past them (page 6) is read from the bucket as it was asked for, every time.
    for (let i = 0; i < 2; i++) expect(await read(paged, "a", 580, 40)).toEqual(slice(3, 580, 40));
    expect(reads).toEqual(["a@580+40", "a@580+40"]);
    expect([cache.byteSize, cache.misses]).toEqual([530, 2]);

    // The reader was evicted from memory and started again: the table still answers.
    const restarted = new SqlPageCache(durableObjectSql(db), { pageBytes: 100 });
    expect([restarted.byteSize, [...restarted.objects.keys()]]).toEqual([530, ["a", "b"]]);
    reads.length = 0;
    expect(await read(restarted.through(r2), "a", 250, 300)).toEqual(slice(3, 250, 300));
    expect(reads).toEqual([]);
    // An object it was not told of, and a read without a range, go to the bucket as they are.
    await store.put("c", content(1, 50));
    expect(await read(restarted.through(r2), "c", 10, 20)).toEqual(slice(1, 10, 20));
    expect(new Uint8Array(await (await restarted.through(r2).get("a"))!.arrayBuffer())).toHaveLength(1000);
    expect(reads).toEqual(["c@10+20", "a"]);
  });

  test("fill reads in order and within its budget, goes on where it stopped, and stops when the table is full", async () => {
    const { store, reads, r2 } = bucket();
    await store.put("a", content(3, 1000));
    await store.put("b", content(9, 130));
    const cache = new SqlPageCache(durableObjectSql(new Database(":memory:")), { pageBytes: 100, maxBytes: 750 });
    cache.setObjects("", new Map([["a", 1000], ["b", 130]]));
    const ranges = [
      { key: "b", offset: 0, length: 130 },
      { key: "a", offset: 250, length: 500 },
      { key: "a", offset: 0, length: 1000 },
    ];
    // 450 bytes at most, 300 a request: all of `b`, then pages 2..4 of `a`; pages 5..7 would pass the budget.
    expect(await cache.fill(r2, ranges, { budgetBytes: 450, requestBytes: 300, concurrency: 1 })).toEqual({ bytes: 430, ranges: 1, full: false });
    expect(reads).toEqual(["b@0+130", "a@200+300"]);
    // The next call goes on from the first range not held, and stops at the request the table has no room for.
    reads.length = 0;
    expect(await cache.fill(r2, ranges.slice(1), { budgetBytes: 10_000, requestBytes: 300, concurrency: 1 })).toEqual({ bytes: 300, ranges: 1, full: true });
    expect(reads).toEqual(["a@500+300"]);
    expect(cache.byteSize).toBe(730);
    // Everything a range names is held: nothing is read.
    reads.length = 0;
    expect(await cache.fill(r2, ranges.slice(0, 2), { budgetBytes: 10_000 })).toEqual({ bytes: 0, ranges: 2, full: false });
    expect(await read(cache.through(r2), "a", 250, 500)).toEqual(slice(3, 250, 500));
    expect(reads).toEqual([]);
  });

  test("pages of objects that are named no longer go at once", async () => {
    const { store, reads, r2 } = bucket();
    await store.put("a", content(3, 1000));
    await store.put("b", content(9, 130));
    const cache = new SqlPageCache(durableObjectSql(new Database(":memory:")), { pageBytes: 100 });
    cache.setObjects("", new Map([["a", 1000], ["b", 130]]));
    const paged = cache.through(r2);
    await cache.fill(r2, [{ key: "a", offset: 0, length: 300 }, { key: "b", offset: 0, length: 130 }], { budgetBytes: 10_000 });
    expect(cache.byteSize).toBe(430);
    // A compaction replaced `a`: its pages go, and a read of it is the bucket's.
    cache.setObjects("", new Map([["b", 130]]));
    expect(cache.byteSize).toBe(130);
    reads.length = 0;
    expect(await read(paged, "a", 0, 100)).toEqual(slice(3, 0, 100));
    expect(reads).toEqual(["a@0+100"]);
    // Objects of another storage root stay when one root's objects are named.
    cache.setObjects("x/", new Map([["x/c", 50]]));
    expect([cache.byteSize, [...cache.objects.keys()]]).toEqual([130, ["b", "x/c"]]);
    expect(await read(paged, "b", 100, 30)).toEqual(slice(9, 100, 30));
    expect(reads).toEqual(["a@0+100"]);
    // An object of another size under a known key is another object.
    cache.setObjects("", new Map([["b", 120]]));
    expect(cache.byteSize).toBe(0);
    // An object the bucket does not have reads as missing (the reader then loads a fresh manifest).
    expect(await paged.get("x/c", { range: { offset: 0, length: 10 } })).toBeNull();
  });
});

describe("MemorySegmentBlockCache", () => {
  test("is byte-bounded and evicts the least recently used block", () => {
    const cache = new MemorySegmentBlockCache(100);
    const key = (n: number) => segmentBlockCacheKey("ws/segments/s1.sbseg", "block", n * 40, 40);
    cache.set(key(0), new Uint8Array(40).fill(1));
    cache.set(key(1), new Uint8Array(40).fill(2));
    expect(cache.byteSize).toBe(80);
    expect(cache.get(key(0))![0]).toBe(1); // 0 is now more recent than 1
    cache.set(key(2), new Uint8Array(40).fill(3));
    expect(cache.byteSize).toBe(80);
    expect(cache.get(key(1))).toBeUndefined();
    expect(cache.get(key(0))).toBeDefined();
    expect(cache.get(key(2))).toBeDefined();
    // Replacing an entry accounts for its old size; an oversized block is not cached.
    cache.set(key(2), new Uint8Array(10));
    expect(cache.byteSize).toBe(50);
    cache.set(key(3), new Uint8Array(101));
    expect(cache.get(key(3))).toBeUndefined();
    expect(cache.size).toBe(2);
    expect(cache.hits).toBe(3);
    cache.delete(key(0));
    expect(cache.byteSize).toBe(10);
  });

  test("a background role is served cached blocks and neither marks them used, inserts nor evicts", async () => {
    const key = (n: number) => segmentBlockCacheKey("ws/segments/hot.sbseg", "block", n * 40, 40);
    const scanned = (n: number) => segmentBlockCacheKey("ws/segments/input.sbseg", "block", n * 40, 40);
    for (const role of ["compactor", "gc"] as const) {
      expect(cachePolicy(role)).toEqual({ promote: false, admit: false });
      // Full: blocks 0, 1, 2 with 0 the least recently used.
      const cache = new MemorySegmentBlockCache(120);
      for (const n of [0, 1, 2]) cache.set(key(n), new Uint8Array(40).fill(n + 1));
      const view = cacheForRole(cache, role)!;
      expect((await view.get(key(0)))![0]).toBe(1);
      // A scan far larger than the cache.
      for (let n = 0; n < 500; n++) {
        expect(await view.get(scanned(n))).toBeUndefined();
        await view.set(scanned(n), new Uint8Array(40));
      }
      expect([cache.inserts, cache.evictions, cache.size, cache.byteSize]).toEqual([3, 0, 3, 120]);
      expect([cache.hits, cache.misses, cache.peekHits, cache.peekMisses]).toEqual([0, 0, 1, 500]);
      // Block 0 was read by the scan and is still the least recently used.
      cache.set(key(3), new Uint8Array(40));
      expect(cache.evictions).toBe(1);
      expect([0, 1, 2, 3].map((n) => cache.peek(key(n)) !== undefined)).toEqual([false, true, true, true]);
    }

    // Foreground roles use the cache itself.
    const cache = new MemorySegmentBlockCache(120);
    for (const role of ["main", "reader"] as const) {
      expect(cachePolicy(role)).toEqual({ promote: true, admit: true });
      expect(cacheForRole(cache, role)).toBe(cache);
      expect(cacheForRole(undefined, role)).toBeUndefined();
    }
    // A cache that cannot peek would mark what a scan reads as used: the scan reads the store instead.
    const noPeek: SegmentBlockCache = { get: () => undefined, set() {} };
    expect(cacheForRole(noPeek, "compactor")).toBeUndefined();
    expect(cacheForRole(noPeek, "main")).toBe(noPeek);
  });

  test("footer, trailer and block keys of one segment never collide", () => {
    const k = "ws/segments/s1.sbseg";
    const keys = new Set([
      segmentBlockCacheKey(k, "trailer"),
      segmentBlockCacheKey(k, "footer", 100, 32),
      segmentBlockCacheKey(k, "block", 100, 32),
      segmentBlockCacheKey(k, "block", 8, 92),
      segmentBlockCacheKey(`${k}2`, "block", 8, 92),
    ]);
    expect(keys.size).toBe(5);
  });
});

describe("workspaceStoragePrefix", () => {
  test("plain mode is today's layout", () => {
    expect(workspaceStoragePrefix("ws1")).toBe("workspaces/ws1");
    expect(workspaceStoragePrefix("ws1", undefined, "plain")).toBe("workspaces/ws1");
    expect(workspaceStoragePrefix("ws1", "team:eng/a")).toBe("workspaces/ws1/partitions/team%3Aeng%2Fa");
    const seq = new WorkspaceSequencer({
      workspaceId: "ws1",
      partitionId: "team:eng",
      schema: { models: {} },
      r2: new MemoryObjectStore(),
    });
    expect(seq.r2Prefix()).toBe(workspaceStoragePrefix("ws1", "team:eng"));
  });

  test("hashed mode prepends a stable 2-hex FNV-1a byte and spreads workspaces", () => {
    const hashed = workspaceStoragePrefix("ws1", undefined, "hashed");
    expect(hashed).toMatch(/^[0-9a-f]{2}\/workspaces\/ws1$/);
    expect(workspaceStoragePrefix("ws1", undefined, "hashed")).toBe(hashed);
    // FNV-1a 32 of "a" is 0xe40c292c: low byte 2c.
    expect(workspaceStoragePrefix("a", undefined, "hashed")).toBe("2c/workspaces/a");
    // Partitions of one workspace share its hash prefix.
    expect(workspaceStoragePrefix("ws1", "p1", "hashed")).toBe(`${hashed}/partitions/p1`);
    const buckets = new Set<string>();
    for (let i = 0; i < 2000; i++) {
      buckets.add(workspaceStoragePrefix(`workspace-${i}`, undefined, "hashed").slice(0, 2));
    }
    expect(buckets.size).toBeGreaterThan(240);
  });
});

describe("probeObjectStoreCapabilities", () => {
  /** A store that accepts every request but drops one kind of condition, as some S3-compatible stores do. */
  function brokenStore(ignores: "if-none-match" | "if-match" | "range" | "nothing", opts: { failDelete?: boolean } = {}) {
    const mem = new MemoryObjectStore();
    const store: ObjectStoreLike = {
      get: (key, o) => mem.get(key, ignores === "range" && o ? { ...o, range: undefined } : o),
      put: (key, body, o) => {
        const cond = o?.onlyIf;
        const dropped =
          (ignores === "if-none-match" && cond && "absent" in cond) || (ignores === "if-match" && cond && "etag" in cond);
        return mem.put(key, body, dropped ? { ...o, onlyIf: undefined } : o);
      },
      list: (o) => mem.list(o),
      delete: async (keys) => {
        if (opts.failDelete) throw new Error("delete refused");
        await mem.delete(keys);
      },
    };
    return { mem, store };
  }

  async function capabilityError(store: ObjectStoreLike): Promise<ObjectStoreCapabilityError> {
    try {
      await probeObjectStoreCapabilities(store);
    } catch (err) {
      expect(err).toBeInstanceOf(ObjectStoreCapabilityError);
      return err as ObjectStoreCapabilityError;
    }
    throw new Error("expected the probe to fail");
  }

  test("passes on MemoryObjectStore and on a disk store, and leaves no object behind", async () => {
    const mem = new MemoryObjectStore();
    const result = await probeObjectStoreCapabilities(mem);
    expect(result.checked).toEqual(["conditional-create", "conditional-update", "range-read"]);
    expect(result.key).toMatch(/^probe\/capability-check-[0-9a-f-]{36}$/);
    expect(mem.keys()).toEqual([]);

    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-store-probe-"));
    try {
      const disk = new FileSystemObjectStore(dir);
      await probeObjectStoreCapabilities(disk, { prefix: "tenant-a/checks/" });
      expect((await disk.list({ prefix: "" })).objects).toEqual([]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("uses the given prefix and a fresh key per run, and does not touch other objects", async () => {
    const mem = new MemoryObjectStore();
    await mem.put("tenant-a/manifest.json", "keep");
    const a = await probeObjectStoreCapabilities(mem, { prefix: "tenant-a/" });
    const b = await probeObjectStoreCapabilities(mem, { prefix: "tenant-a/" });
    expect(a.key.startsWith("tenant-a/capability-check-")).toBe(true);
    expect(a.key).not.toBe(b.key);
    expect(mem.keys()).toEqual(["tenant-a/manifest.json"]);
  });

  test("a store that ignores If-None-Match: * fails conditional-create", async () => {
    const { mem, store } = brokenStore("if-none-match");
    const err = await capabilityError(store);
    expect(err.capability).toBe("conditional-create");
    expect(err.message).toContain("If-None-Match: *");
    expect(mem.keys()).toEqual([]);
  });

  test("a store that ignores If-Match fails conditional-update", async () => {
    const { mem, store } = brokenStore("if-match");
    const err = await capabilityError(store);
    expect(err.capability).toBe("conditional-update");
    expect(err.message).toContain("If-Match");
    expect(mem.keys()).toEqual([]);
  });

  test("a store that ignores Range fails range-read", async () => {
    const { mem, store } = brokenStore("range");
    const err = await capabilityError(store);
    expect(err.capability).toBe("range-read");
    expect(err.message).toContain("whole object");
    expect(mem.keys()).toEqual([]);
  });

  test("a store that refuses every conditional create fails conditional-create", async () => {
    const mem = new MemoryObjectStore();
    const err = await capabilityError({
      get: (k, o) => mem.get(k, o),
      put: async (k, b, o) => (o?.onlyIf && "absent" in o.onlyIf ? "conflict" : mem.put(k, b, o)),
      list: (o) => mem.list(o),
      delete: (k) => mem.delete(k),
    });
    expect(err.capability).toBe("conditional-create");
    expect(mem.keys()).toEqual([]);
  });

  test("a failed cleanup is reported on a passing store, and hidden behind the capability error on a failing one", async () => {
    await expect(probeObjectStoreCapabilities(brokenStore("nothing", { failDelete: true }).store)).rejects.toThrow(
      "delete refused",
    );
    const err = await capabilityError(brokenStore("if-match", { failDelete: true }).store);
    expect(err.capability).toBe("conditional-update");
  });
});
