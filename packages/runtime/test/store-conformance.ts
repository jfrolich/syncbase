import { expect, test } from "bun:test";
import { type ObjectStoreBody, type ObjectStoreLike, PartWriter, UPLOAD_PART_BYTES } from "../src/index.ts";

async function bodyText(res: ObjectStoreBody | "not-modified" | null): Promise<string> {
  if (!res || res === "not-modified") throw new Error(`expected an object, got ${String(res)}`);
  return res.text();
}

function etagOf(res: { etag: string } | "conflict"): string {
  if (res === "conflict") throw new Error("unexpected conflict");
  return res.etag;
}

/**
 * RFC 0002 Phase 0 conformance suite for `ObjectStoreLike`. Call inside a
 * `describe`; `makeStore` returns a fresh, empty store (or a fresh prefix).
 */
export function runObjectStoreConformance(
  makeStore: () => Promise<ObjectStoreLike> | ObjectStoreLike,
  options: { cleanup?: () => Promise<void> | void } = {},
): void {
  const withStore = (name: string, fn: (store: ObjectStoreLike) => Promise<void>) =>
    test(name, async () => {
      const store = await makeStore();
      try {
        await fn(store);
      } finally {
        await options.cleanup?.();
      }
    });

  withStore("read-after-write returns the bytes, the full size and the put's etag", async (store) => {
    expect(await store.get("a/missing")).toBeNull();
    const put = await store.put("a/one.json", JSON.stringify({ v: 1 }));
    const etag = etagOf(put);
    expect(etag.length).toBeGreaterThan(0);
    const got = await store.get("a/one.json");
    expect(got).not.toBeNull();
    if (!got || got === "not-modified") throw new Error("unreachable");
    expect(got.etag).toBe(etag);
    expect(got.size).toBe(7);
    expect(await got.text()).toBe('{"v":1}');

    const bin = new Uint8Array(64).map((_, i) => i);
    await store.put("a/bin", bin);
    const full = await store.get("a/bin");
    if (!full || full === "not-modified") throw new Error("unreachable");
    expect(new Uint8Array(await full.arrayBuffer())).toEqual(bin);
    // A view into a larger buffer stores only the view.
    await store.put("a/view", bin.subarray(8, 16));
    const view = await store.get("a/view");
    if (!view || view === "not-modified") throw new Error("unreachable");
    expect(new Uint8Array(await view.arrayBuffer())).toEqual(bin.slice(8, 16));
  });

  withStore("range reads return the slice and report the whole object's size", async (store) => {
    const bin = new Uint8Array(100).map((_, i) => i);
    await store.put("r/bin", bin);
    const mid = await store.get("r/bin", { range: { offset: 10, length: 8 } });
    if (!mid || mid === "not-modified") throw new Error("unreachable");
    expect(new Uint8Array(await mid.arrayBuffer())).toEqual(bin.slice(10, 18));
    expect(mid.size).toBe(100);
    const tail = await store.get("r/bin", { range: { suffix: 16 } });
    if (!tail || tail === "not-modified") throw new Error("unreachable");
    expect(new Uint8Array(await tail.arrayBuffer())).toEqual(bin.slice(84));
    const rest = await store.get("r/bin", { range: { offset: 90 } });
    if (!rest || rest === "not-modified") throw new Error("unreachable");
    expect(new Uint8Array(await rest.arrayBuffer())).toEqual(bin.slice(90));
  });

  withStore("concurrent create-if-absent (If-None-Match: *) has exactly one winner", async (store) => {
    for (const contenders of [2, 8, 20]) {
      const key = `wal/e0000000001/${String(contenders).padStart(10, "0")}.sbwal`;
      const results = await Promise.all(
        Array.from({ length: contenders }, (_, i) =>
          store.put(key, `writer-${i}`, { onlyIf: { absent: true } }),
        ),
      );
      const winners = results.flatMap((r, i) => (r === "conflict" ? [] : [i]));
      expect(winners).toHaveLength(1);
      expect(results.filter((r) => r === "conflict")).toHaveLength(contenders - 1);
      // The stored object is the winner's, whole.
      expect(await bodyText(await store.get(key))).toBe(`writer-${winners[0]}`);
      // Creating it again still fails.
      expect(await store.put(key, "late", { onlyIf: { absent: true } })).toBe("conflict");
    }
  });

  withStore("If-Match swaps succeed only against the current etag", async (store) => {
    // If-Match on a key that does not exist is a conflict.
    expect(await store.put("m/manifest.json", "x", { onlyIf: { etag: "nope" } })).toBe("conflict");
    expect(await store.get("m/manifest.json")).toBeNull();

    let etag = etagOf(await store.put("m/manifest.json", "gen-0", { onlyIf: { absent: true } }));
    for (let gen = 1; gen <= 5; gen++) {
      const next = await store.put("m/manifest.json", `gen-${gen}`, { onlyIf: { etag } });
      const nextEtag = etagOf(next);
      expect(nextEtag).not.toBe(etag);
      // The etag just replaced no longer matches.
      expect(await store.put("m/manifest.json", "stale", { onlyIf: { etag } })).toBe("conflict");
      etag = nextEtag;
    }
    expect(await bodyText(await store.get("m/manifest.json"))).toBe("gen-5");

    // An unconditional put changes the etag too, so an older etag stops matching.
    const before = etag;
    etag = etagOf(await store.put("m/manifest.json", "plain"));
    expect(etag).not.toBe(before);
    expect(await store.put("m/manifest.json", "stale", { onlyIf: { etag: before } })).toBe("conflict");
    expect(await bodyText(await store.get("m/manifest.json"))).toBe("plain");
  });

  withStore("concurrent If-Match swaps with the same etag have exactly one winner", async (store) => {
    let etag = etagOf(await store.put("m/lease.json", "epoch-0"));
    for (const contenders of [5, 20]) {
      const results = await Promise.all(
        Array.from({ length: contenders }, (_, i) =>
          // Bodies differ between rounds: on S3 the etag is the content's MD5, so writing the
          // previous winner's bytes again would leave the etag unchanged and let a second swap through.
          store.put("m/lease.json", `owner-${contenders}-${i}`, { onlyIf: { etag } }),
        ),
      );
      const winners = results.flatMap((r, i) => (r === "conflict" ? [] : [i]));
      expect(winners).toHaveLength(1);
      const got = await store.get("m/lease.json");
      if (!got || got === "not-modified") throw new Error("unreachable");
      expect(await got.text()).toBe(`owner-${contenders}-${winners[0]}`);
      expect(got.etag).toBe(etagOf(results[winners[0]!]!));
      etag = got.etag;
    }
  });

  withStore("conditional GET answers not-modified (304) only for the current etag", async (store) => {
    const etag = etagOf(await store.put("c/own.json", "v1"));
    expect(await store.get("c/own.json", { ifNoneMatch: etag })).toBe("not-modified");
    expect(await bodyText(await store.get("c/own.json", { ifNoneMatch: "other" }))).toBe("v1");
    const etag2 = etagOf(await store.put("c/own.json", "v2", { onlyIf: { etag } }));
    const changed = await store.get("c/own.json", { ifNoneMatch: etag });
    if (!changed || changed === "not-modified") throw new Error("expected the new body");
    expect(await changed.text()).toBe("v2");
    expect(changed.etag).toBe(etag2);
    expect(await store.get("c/own.json", { ifNoneMatch: etag2 })).toBe("not-modified");
    expect(await store.get("c/absent.json", { ifNoneMatch: etag2 })).toBeNull();
  });

  withStore("list is sorted, scoped to the prefix, carries sizes, and pages with startAfter", async (store) => {
    const pack = (n: number) => `ws/packs/${String(n).padStart(20, "0")}.sbpack`;
    // Written out of order on purpose.
    for (const n of [30, 10, 50, 20, 40]) await store.put(pack(n), "x".repeat(n));
    await store.put("ws/segments/seg-1.sbseg", "segment");
    await store.put("ws/packs-other/zzz", "decoy");
    await store.put("other/packs/1", "decoy");

    const all = await store.list({ prefix: "ws/packs/" });
    expect(all.truncated).toBe(false);
    expect(all.objects.map((o) => o.key)).toEqual([10, 20, 30, 40, 50].map(pack));
    expect(all.objects.map((o) => o.size)).toEqual([10, 20, 30, 40, 50]);

    // startAfter is exclusive and need not be an existing key.
    const after = await store.list({ prefix: "ws/packs/", startAfter: pack(20) });
    expect(after.objects.map((o) => o.key)).toEqual([30, 40, 50].map(pack));
    const afterGap = await store.list({ prefix: "ws/packs/", startAfter: pack(25) });
    expect(afterGap.objects.map((o) => o.key)).toEqual([30, 40, 50].map(pack));

    // Paging with limit + nextCursor visits every key once.
    const seen: string[] = [];
    let cursor: string | undefined;
    for (let page = 0; page < 10; page++) {
      const res = await store.list({ prefix: "ws/packs/", limit: 2, startAfter: cursor });
      seen.push(...res.objects.map((o) => o.key));
      expect(res.objects.length).toBeLessThanOrEqual(2);
      if (!res.truncated) break;
      cursor = res.nextCursor ?? res.objects[res.objects.length - 1]!.key;
    }
    expect(seen).toEqual([10, 20, 30, 40, 50].map(pack));

    // A prefix that is not a directory boundary.
    const partial = await store.list({ prefix: "ws/pack" });
    expect(partial.objects.map((o) => o.key)).toEqual([
      "ws/packs-other/zzz",
      ...[10, 20, 30, 40, 50].map(pack),
    ]);
    expect((await store.list({ prefix: "ws/none/" })).objects).toEqual([]);

    // list-after-write: a new object and a deletion show up at once.
    await store.put(pack(60), "y".repeat(60));
    await store.delete(pack(10));
    const again = await store.list({ prefix: "ws/packs/" });
    expect(again.objects.map((o) => o.key)).toEqual([20, 30, 40, 50, 60].map(pack));
    expect(again.objects.at(-1)!.size).toBe(60);
  });

  withStore("delete then recreate: the key is absent, creatable again, and old etags are dead", async (store) => {
    const etag = etagOf(await store.put("d/seal", "first", { onlyIf: { absent: true } }));
    await store.delete("d/seal");
    expect(await store.get("d/seal")).toBeNull();
    expect((await store.list({ prefix: "d/" })).objects).toEqual([]);
    // Deleting a missing key is not an error.
    await store.delete("d/seal");
    // The old etag cannot resurrect the key.
    expect(await store.put("d/seal", "zombie", { onlyIf: { etag } })).toBe("conflict");
    expect(await store.get("d/seal")).toBeNull();

    const recreated = await store.put("d/seal", "second", { onlyIf: { absent: true } });
    expect(recreated).not.toBe("conflict");
    expect(await bodyText(await store.get("d/seal"))).toBe("second");
    expect(await store.put("d/seal", "third", { onlyIf: { absent: true } })).toBe("conflict");

    await store.put("d/a", "1");
    await store.put("d/b", "2");
    await store.delete(["d/a", "d/b", "d/never-existed"]);
    expect((await store.list({ prefix: "d/" })).objects.map((o) => o.key)).toEqual(["d/seal"]);
  });

  withStore("an object written in parts is there whole once it is finished, and not at all when aborted", async (store) => {
    const chunk = new Uint8Array(UPLOAD_PART_BYTES / 2 + 1000).map((_, i) => i % 251);
    const file = new PartWriter(store, "u/large");
    for (let i = 0; i < 3; i++) await file.write(chunk);
    expect((await store.list({ prefix: "u/" })).objects).toEqual([]);
    await file.finish();
    const got = await store.get("u/large");
    if (!got || got === "not-modified") throw new Error("unreachable");
    expect(file.size).toBe(3 * chunk.length);
    expect(Buffer.from(await got.arrayBuffer()).equals(Buffer.concat([chunk, chunk, chunk]))).toBe(true);

    const dropped = new PartWriter(store, "u/dropped");
    for (let i = 0; i < 3; i++) await dropped.write(chunk);
    await dropped.abort();
    expect((await store.list({ prefix: "u/" })).objects.map((o) => o.key)).toEqual(["u/large"]);
  });

  withStore("head reports size and etag without a body", async (store) => {
    if (!store.head) return;
    expect(await store.head("h/none")).toBeNull();
    const etag = etagOf(await store.put("h/obj", "12345"));
    expect(await store.head("h/obj")).toEqual({ key: "h/obj", size: 5, etag });
  });
}
