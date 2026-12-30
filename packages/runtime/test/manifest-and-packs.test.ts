import { loadSyncbaseWasm } from "@syncbase/wasm";
import { describe, expect, setSystemTime, test } from "bun:test";
import type { CommittedEvent, MutationOp, RowKey, ServerBatch } from "@syncbase/client";
import { createInProcessHost, decodeRow, modelSubscriptionHash, subscriptionHash } from "@syncbase/client";
import { emittingTransport, hostWasm, memoryOpfs } from "./host-helpers.ts";
import { defineServerCommand, RustEngine, WorkspaceFanout, PartitionedWorkspaceSequencer, PartitionedEdgeSegmentReader, syncGroupPartitionResolver } from "../src/index.ts";
import {
  DeltaFold,
  EdgeSegmentReader,
  FaultInjectingObjectStore,
  type ManifestV2,
  MemoryLevelsManifestCache,
  MemoryObjectStore,
  ObjectManifestStore,
  type SegmentMeta,
  WorkspaceSequencer,
  type WorkspaceManifest,
  capSyncGroups,
  catchUpFromPacks,
  compactWorkspaceR2,
  createSyncbaseWorker,
  decodeDeltaPack,
  encodeDeltaPack,
  listPacksAfter,
  manifestFlatView,
  mergeAdjacentPacks,
  packObjectKey,
  parseManifestV2,
  parsePackKey,
  readPackEventsRange,
  readPackFooter,
  resolveAllSegments,
  shouldCatchUpFromPacks,
  workspaceStoragePrefix,
  writeLevelsManifest,
  emptyManifestIndex,
  createWasmSegmentCodec,
} from "../src/index.ts";
import { ALL_GROUPS, at, bunSqlite, del, entry, pad, patch, put, schema, sortRows, uniqueTag } from "./phase3-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const codec = createWasmSegmentCodec(await loadSyncbaseWasm());

function seg(id: string, level: number, minId?: string, maxId?: string, groups: string[] = []): SegmentMeta {
  return {
    footer: { offset: 8, len: 1, crc32: 0 },
    id,
    level,
    minSeq: 1,
    maxSeq: 1,
    byteSize: 100,
    rowCount: 1,
    syncGroups: groups,
    ...(minId ? { minKey: { model: "Issue", id: minId } } : {}),
    ...(maxId ? { maxKey: { model: "Issue", id: maxId } } : {}),
  };
}

/** A patch of a row now in `groups` that was in `before`. */
function ev(seq: number, id: string, groups: string[], before: string[] = groups): CommittedEvent {
  return {
    seq,
    clientEventId: `c-${seq}`,
    op: { op: "patch", model: "Issue", id, fields: { title: `title at ${seq} ${"x".repeat(40)}` } },
    ...(groups.length > 0 ? { syncGroups: groups } : {}),
    routes: [{ model: "Issue", id, before: { groups: before, hashes: [] }, after: { groups, hashes: [] } }],
  };
}

function v2Sequencer(
  store: MemoryObjectStore | FaultInjectingObjectStore,
  sql: ReturnType<typeof bunSqlite> | undefined,
  options: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {},
): WorkspaceSequencer {
  return new WorkspaceSequencer({
    workspaceId: "ws",
    schema,
    sql,
    objectStore: store,
    segmentCodec: codec,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
    maxMutationsPerBatch: 10_000,
    ...options,
  });
}

function deltaShape(batch: ServerBatch) {
  return {
    seqs: batch.events.map((e) => e.seq),
    ops: batch.events.map((e) => JSON.stringify(e.op)),
    evicted: (batch.evictedKeys ?? []).map((k: RowKey) => `${k.model}/${k.id}`).sort(),
    rebootstrapRequired: batch.rebootstrapRequired,
  };
}

// =============================================================================
// Manifest v2
// =============================================================================

describe("RFC 0002 Phase 3: manifest v2", () => {
  test("capSyncGroups caps the list and never lets a public segment be skipped", () => {
    expect(capSyncGroups([rid("a"), rid("b"), rid("a")])).toEqual([rid("a"), rid("b")]);
    expect(capSyncGroups([rid("a"), rid("b"), rid("c")], 2)).toEqual([]);
    expect(capSyncGroups([rid("a"), rid("b")], 2)).toEqual([rid("a"), rid("b")]);
    expect(capSyncGroups([rid("a")], 64, true)).toEqual([]);
    const many = Array.from({ length: 65 }, (_, i) => `g${i}`);
    expect(capSyncGroups(many)).toEqual([]);
    expect(capSyncGroups(many.slice(0, 64))).toHaveLength(64);
  });

  test("parseManifestV2 reads v3 roots and rejects unknown format versions", () => {
    const v2: ManifestV2 = {
      formatVersion: 3,
      index: emptyManifestIndex(),
      epoch: 3,
      compactorEpoch: 0,
      flushedSeq: 9,
      l0: [seg("n", 0)],
      levels: "ws/manifests/abc.json",
      tombstoneWatermark: 0,
      schemaVersion: 1,
    };
    const parsed = parseManifestV2(JSON.stringify(v2));
    expect(parsed).toEqual(v2);
    const view = manifestFlatView(parsed, parsed.l0);
    expect(view.headSeq).toBe(9);
    expect(view.flushedSeq).toBe(9);
    expect(view.segments).toEqual(parsed.l0);
    expect(() => parseManifestV2({ formatVersion: 9 })).toThrow();
    expect(() => parseManifestV2({ segments: [] })).toThrow();
  });

  test("resolveAllSegments handles null, one key, and a per-level map, and caches immutable manifests", async () => {
    const store = new MemoryObjectStore();
    const prefix = "workspaces/ws";
    const base: ManifestV2 = {
      formatVersion: 3,
      index: emptyManifestIndex(),
      epoch: 0,
      compactorEpoch: 0,
      flushedSeq: 5,
      l0: [seg("l0-a", 0)],
      levels: null,
      tombstoneWatermark: 0,
      schemaVersion: 1,
    };
    expect((await resolveAllSegments(store, prefix, base)).all.map((s) => s.id)).toEqual(["l0-a"]);

    const single = await writeLevelsManifest(store, prefix, [seg("b", 1, "m", "z"), seg("a", 1, "a", "c"), seg("c", 2, "a", "z")]);
    expect(single.startsWith(`${prefix}/manifests/`)).toBe(true);
    const cache = new MemoryLevelsManifestCache();
    store.resetStats();
    const one = await resolveAllSegments(store, prefix, { ...base, levels: single }, { cache });
    expect(one.all.map((s) => s.id)).toEqual(["l0-a", "a", "b", "c"]);
    expect(one.byLevel.get(1)!.map((s) => s.id)).toEqual(["a", "b"]);
    expect(one.byLevel.get(2)!.map((s) => s.id)).toEqual(["c"]);
    await resolveAllSegments(store, prefix, { ...base, levels: single }, { cache });
    await resolveAllSegments(store, prefix, { ...base, levels: single }, { cache });
    expect(store.fullReadCount).toBe(1);
    expect(cache.hits).toBe(2);

    const l1 = await writeLevelsManifest(store, prefix, [seg("a", 1, "a", "c")], 1);
    const l2 = await writeLevelsManifest(store, prefix, [seg("c", 2, "a", "z")], 2);
    const perLevel = await resolveAllSegments(store, prefix, { ...base, levels: { 1: l1, 2: l2 } });
    expect(perLevel.levels.map((s) => `${s.level}:${s.id}`)).toEqual(["1:a", "2:c"]);

    await store.delete(l2);
    await expect(
      resolveAllSegments(store, prefix, { ...base, levels: { 1: l1, 2: l2 } }, { cache: new MemoryLevelsManifestCache() }),
    ).rejects.toThrow(/levels manifest object not found/);
  });

  test("ObjectManifestStore: create-if-absent, If-Match swap, conflict, conditional GET", async () => {
    const store = new MemoryObjectStore();
    const manifests = new ObjectManifestStore(store, "workspaces/ws");
    expect(await manifests.load()).toBeNull();
    const m0: ManifestV2 = {
      formatVersion: 3,
      index: emptyManifestIndex(),
      epoch: 0,
      compactorEpoch: 0,
      flushedSeq: 0,
      l0: [],
      levels: null,
      tombstoneWatermark: 0,
      schemaVersion: 1,
    };
    const created = await manifests.swap(null, m0);
    expect(created).not.toBe("conflict");
    expect(await manifests.swap(null, m0)).toBe("conflict");
    const etag0 = (created as { etag: string }).etag;
    expect(await manifests.loadIfChanged(etag0)).toBe("not-modified");

    // Two writers from the same etag: exactly one wins, the loser rebases.
    const [a, b] = await Promise.all([
      manifests.swap(etag0, { ...m0, flushedSeq: 5, l0: [seg(rid("a"), 0)] }),
      manifests.swap(etag0, { ...m0, tombstoneWatermark: 4 }),
    ]);
    expect([a, b].filter((r) => r === "conflict")).toHaveLength(1);
    const latest = (await manifests.load())!;
    expect(latest.etag).not.toBe(etag0);
    const changed = await manifests.loadIfChanged(etag0);
    expect(changed).not.toBe("not-modified");
    const rebased = await manifests.swap(latest.etag, { ...latest.manifest, tombstoneWatermark: 4, flushedSeq: 5, l0: [seg(rid("a"), 0)] });
    expect(rebased).not.toBe("conflict");
    expect((await manifests.load())!.manifest).toMatchObject({ flushedSeq: 5, tombstoneWatermark: 4 });
    expect(await manifests.swap(etag0, m0)).toBe("conflict");
  });

  test("v2 root stores compacted levels in manifests/<id>.json and survives cold restart", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const v2 = v2Sequencer(store, sql);
    for (let round = 0; round < 3; round++) {
      await v2.commitBatch(
        entry(uniqueTag("v2"), Array.from({ length: 10 }, (_, i) => put(rid(`i-${round}-${pad(i)}`), { title: `r${round} ${i}`, votes: i }, ["team:a"]))),
      );
      await v2.flushL0ToR2();
    }
    await compactWorkspaceR2({ workspaceId: "ws", schema, r2: store, sequencer: v2, codec });
    await v2.commitBatch(entry(uniqueTag("v2"), [put(rid("i-late"), { title: "late", votes: 1 }, ["team:a"])]));
    await v2.flushL0ToR2();
    await v2.commitBatch(entry(uniqueTag("v2"), [patch(rid("i-0-0000"), { title: "hot" }), put(rid("i-v2"), { title: "written by v2", votes: 2 }, ["team:a"])]));
    await v2.flushL0ToR2();

    const root = JSON.parse(await (await store.get("workspaces/ws/manifest.json"))!.text()) as ManifestV2;
    expect(root.formatVersion).toBe(3);
    expect(root.l0).toHaveLength(2);
    expect(typeof root.levels).toBe("string");
    expect(root.flushedSeq).toBe(v2.manifest.headSeq);
    expect((root as unknown as { segments?: unknown }).segments).toBeUndefined();
    const levels = JSON.parse(await (await store.get(root.levels as string))!.text());
    expect(levels.segments.map((s: SegmentMeta) => s.level)).toEqual([1]);

    const reader = new EdgeSegmentReader(store, codec);
    const after = await reader.readBootstrap("ws", ["team:a"]);
    expect(after.rows).toHaveLength(32);
    expect(after.headSeq).toBe(root.flushedSeq);
    expect(after.rows.find((r) => r.key.id === rid("i-0-0000"))!.row.fields.title).toMatchObject({ value: "hot" });

    // A cold restart reads the v2 root from the object store.
    const restarted = v2Sequencer(store, sql);
    await restarted.ensureInitialized();
    expect(restarted.manifest.segments.map((s) => s.id).sort()).toEqual(v2.manifest.segments.map((s) => s.id).sort());
    expect(restarted.manifest.flushedSeq).toBe(root.flushedSeq);
    expect((await restarted.getAuthoritativeRow("Issue", rid("i-1-0003")))!.fields.title).toMatchObject({ value: "r1 3" });
    expect((await restarted.getAuthoritativeRow("Issue", rid("i-v2")))!.fields.title).toMatchObject({ value: "written by v2" });
    const dup = await restarted.commitBatch(entry(uniqueTag("v2"), [patch(rid("i-v2"), { votes: 3 })]));
    expect(dup.events).toHaveLength(1);
  });

  test("consolidation rebases its If-Match swap when another writer swapped the manifest first", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const seq = v2Sequencer(store, sql);
    await seq.commitBatch(entry(uniqueTag("a"), [put(rid("i-1"), { title: "one", votes: 1 }, ["team:a"])]));
    await seq.flushL0ToR2();
    const etagBefore = (await store.head("workspaces/ws/manifest.json"))!.etag;

    // Another writer (an out-of-band compactor, or a takeover) swaps the root.
    const manifests = new ObjectManifestStore(store, "workspaces/ws");
    const current = (await manifests.load())!;
    expect(await manifests.swap(current.etag, { ...current.manifest, tombstoneWatermark: 1 })).not.toBe("conflict");

    // seq still holds the old etag: its swap conflicts, reloads, and lands on top.
    await seq.commitBatch(entry(uniqueTag("a"), [put(rid("i-2"), { title: "two", votes: 2 }, ["team:a"])]));
    await seq.flushL0ToR2();
    const final = (await manifests.load())!;
    expect(final.etag).not.toBe(etagBefore);
    expect(final.manifest.tombstoneWatermark).toBe(1);
    expect(final.manifest.l0).toHaveLength(2);
    expect(final.manifest.flushedSeq).toBe(2);
    expect(seq.manifest.tombstoneWatermark).toBe(1);

    const rows = await new EdgeSegmentReader(store, codec).readBootstrap("ws", ["team:a"]);
    expect(rows.rows.map((r) => r.key.id).sort()).toEqual([rid("i-1"), rid("i-2")]);

    // A newer epoch fences the old owner instead of being overwritten.
    const fenced = (await manifests.load())!;
    await manifests.swap(fenced.etag, { ...fenced.manifest, epoch: 1 });
    await seq.commitBatch(entry(uniqueTag("a"), [put(rid("i-3"), { title: "three", votes: 3 }, ["team:a"])]));
    await expect(seq.flushL0ToR2()).rejects.toThrow(/fenced/);
    expect((await manifests.load())!.manifest.l0).toHaveLength(2);
  });

  test("keyPrefixMode hashed puts every object behind a 2-hex prefix and readers follow", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite(), { keyPrefixMode: "hashed" });
    await seq.commitBatch(entry(uniqueTag("h"), [put(rid("i-1"), { title: "one", votes: 1 }, ["team:a"])]));
    await seq.flushL0ToR2();
    const prefix = workspaceStoragePrefix("ws", undefined, "hashed");
    expect(prefix).toMatch(/^[0-9a-f]{2}\/workspaces\/ws$/);
    expect(store.keys().every((k) => k.startsWith(`${prefix}/`))).toBe(true);
    expect(store.keys().some((k) => k.includes("/packs/"))).toBe(true);
    const reader = new EdgeSegmentReader(store, codec, { keyPrefixMode: "hashed" });
    expect((await reader.readBootstrap("ws", ["team:a"])).rows).toHaveLength(1);
    expect((await new EdgeSegmentReader(store, codec).readBootstrap("ws", ["team:a"])).rows).toHaveLength(0);
  });
});

// =============================================================================
// Delta packs
// =============================================================================

describe("RFC 0002 Phase 3: delta packs", () => {
  test("pack keys sort by lastSeq and round-trip", () => {
    const key = packObjectKey("workspaces/ws", 11, 20);
    expect(key).toBe("workspaces/ws/packs/00000000000000000020-00000000000000000011.sbpack");
    expect(parsePackKey(key)).toEqual({ firstSeq: 11, lastSeq: 20 });
    expect(parsePackKey("workspaces/ws/segments/x.sbseg")).toBeNull();
    expect(packObjectKey("p", 1, 9) < packObjectKey("p", 10, 10)).toBe(true);
  });

  test("encode / decode keeps events, binary payloads and seq order", () => {
    const events: CommittedEvent[] = [
      ev(3, rid("i-3"), ["team:a"]),
      ev(1, rid("i-1"), []),
      {
        seq: 2,
        clientEventId: "c-2",
        op: { op: "crdtUpdate", model: "Issue", id: rid("i-2"), field: "notes", update: new Uint8Array([1, 2, 250, 0]) },
        syncGroups: ["team:b"],
        routes: [{ model: "Issue", id: rid("i-2"), before: { groups: ["team:a"], hashes: [] }, after: { groups: ["team:b"], hashes: [] } }],
      },
    ];
    const bytes = encodeDeltaPack(events, { blockTargetBytes: 64 });
    expect(new TextDecoder().decode(bytes.subarray(bytes.length - 16, bytes.length - 8))).toBe("SBPK001\0");
    const decoded = decodeDeltaPack(bytes);
    expect(decoded.events.map((e) => e.seq)).toEqual([1, 2, 3]);
    expect(decoded.footer).toMatchObject({ version: 1, firstSeq: 1, lastSeq: 3, eventCount: 3 });
    expect(decoded.footer.blocks.length).toBeGreaterThan(1);
    const crdt = decoded.events[1]!;
    expect(crdt.op.op === "crdtUpdate" && Array.from(crdt.op.update)).toEqual([1, 2, 250, 0]);
    expect(crdt.routes).toEqual(events[2]!.routes);
    // Block index: a public event makes its block unskippable, groups a row left are indexed.
    const blockOf = (seq: number) => decoded.footer.blocks.find((b) => b.firstSeq <= seq && b.lastSeq >= seq)!;
    expect(blockOf(1).syncGroups).toEqual([]);
    expect(blockOf(2).syncGroups.sort()).toEqual(["team:a", "team:b"]);
    expect(decodeDeltaPack(encodeDeltaPack([])).events).toEqual([]);
    // Too many groups in one block: the list is dropped rather than bloating the footer.
    const wide = encodeDeltaPack(
      Array.from({ length: 10 }, (_, i) => ev(i + 1, rid(`i-${i}`), [`team:${i}`])),
      { blockTargetBytes: 1_000_000, maxBlockSyncGroups: 4 },
    );
    expect(decodeDeltaPack(wide).footer.blocks[0]!.syncGroups).toEqual([]);
  });

  test("range reads fetch only the footer and the blocks matching the cursor and sync groups", async () => {
    const store = new MemoryObjectStore();
    const events: CommittedEvent[] = [];
    for (let seq = 1; seq <= 600; seq++) {
      events.push(ev(seq, rid(`i-${pad(seq)}`), [seq <= 300 ? "team:a" : "team:b"]));
    }
    const bytes = encodeDeltaPack(events, { blockTargetBytes: 4096 });
    const key = packObjectKey("workspaces/ws", 1, 600);
    await store.put(key, bytes);
    const footer = await readPackFooter(store, key);
    expect(footer.blocks.length).toBeGreaterThan(20);
    for (const b of footer.blocks) expect(b.len).toBeLessThan(8 * 1024);

    // Cursor near the end: only the tail blocks.
    store.resetStats();
    const tail = await readPackEventsRange(store, key, 580, ["team:a", "team:b"]);
    expect(tail.events.map((e) => e.seq)).toEqual(Array.from({ length: 20 }, (_, i) => 581 + i));
    expect(tail.lastSeq).toBe(600);
    expect(store.fullReadCount).toBe(0);
    expect(store.rangeReadCount).toBeGreaterThan(0);
    expect(store.bytesRead).toBeLessThan(bytes.byteLength / 3);

    // Only team:a: every team:b block is skipped by the footer index.
    store.resetStats();
    const onlyA = await readPackEventsRange(store, key, 0, ["team:a"]);
    expect(onlyA.events.map((e) => e.seq)).toEqual(Array.from({ length: 300 }, (_, i) => i + 1));
    expect(onlyA.evictedKeys).toEqual([]);
    expect(store.bytesRead).toBeLessThan(bytes.byteLength * 0.7);

    // A group with nothing in the pack reads the footer only.
    store.resetStats();
    const none = await readPackEventsRange(store, key, 0, ["team:zzz"]);
    expect(none.events).toEqual([]);
    expect(none.lastSeq).toBe(600);
    expect(store.rangeReadCount).toBeLessThanOrEqual(2);
    expect(store.bytesRead).toBeLessThan(bytes.byteLength / 5);

    await expect(readPackEventsRange(store, packObjectKey("workspaces/ws", 700, 800), 0, [])).rejects.toThrow(
      /pack object not found/,
    );
  });

  test("evictions survive packs: a row that left the client's groups is reported, unless it came back", async () => {
    const store = new MemoryObjectStore();
    const events: CommittedEvent[] = [
      ev(1, "stays", ["team:a"]),
      ev(2, "leaves", ["team:a"]),
      ev(3, "returns", ["team:a"]),
      ev(4, "leaves", ["team:b"], ["team:a"]),
      ev(5, "returns", ["team:b"], ["team:a"]),
      ev(6, "other", ["team:b"]),
      ev(7, "returns", ["team:a"], ["team:b"]),
    ];
    const key = packObjectKey("workspaces/ws", 1, 7);
    await store.put(key, encodeDeltaPack(events, { blockTargetBytes: 1 }));
    const a = await readPackEventsRange(store, key, 0, ["team:a"]);
    expect(a.events.map((e) => e.seq)).toEqual([1, 2, 3, 7]);
    expect(a.evictedKeys).toEqual([{ model: "Issue", id: "leaves", seq: 4 }]);
    const b = await readPackEventsRange(store, key, 3, ["team:b"]);
    expect(b.events.map((e) => e.seq)).toEqual([4, 5, 6]);
    expect(b.evictedKeys).toEqual([{ model: "Issue", id: "returns", seq: 7 }]);

    // Same answer when the events are spread over several packs.
    const split = new MemoryObjectStore();
    await split.put(packObjectKey("workspaces/ws", 1, 3), encodeDeltaPack(events.slice(0, 3)));
    await split.put(packObjectKey("workspaces/ws", 4, 5), encodeDeltaPack(events.slice(3, 5)));
    await split.put(packObjectKey("workspaces/ws", 6, 7), encodeDeltaPack(events.slice(5)));
    const caught = await catchUpFromPacks(split, "workspaces/ws", {
      afterSeq: 0,
      flushedSeq: 7,
      syncGroups: ["team:a"],
      visibleSegmentBytes: 1,
      factor: Number.POSITIVE_INFINITY,
    });
    expect(caught.status).toBe("ok");
    if (caught.status !== "ok") throw new Error("unreachable");
    expect(caught.fold.events.map((e) => e.seq)).toEqual([1, 2, 3, 7]);
    expect(caught.fold.evictions()).toEqual([{ model: "Issue", id: "leaves", seq: 4 }]);

    // A public reader cannot skip a block that only restricts a formerly public row.
    const restricted = packObjectKey("workspaces/ws", 8, 8);
    await store.put(restricted, encodeDeltaPack([ev(8, "public", ["team:b"], [])]));
    const guest = await readPackEventsRange(store, restricted, 7, []);
    expect(guest.events).toEqual([]);
    expect(guest.evictedKeys).toEqual([{ model: "Issue", id: "public", seq: 8 }]);
  });

  test("listPacksAfter starts after the cursor, and overlapping packs deliver each seq once", async () => {
    const store = new MemoryObjectStore();
    const prefix = "workspaces/ws";
    const all = Array.from({ length: 30 }, (_, i) => ev(i + 1, rid(`i-${i}`), ["team:a"]));
    await store.put(packObjectKey(prefix, 1, 10), encodeDeltaPack(all.slice(0, 10)));
    await store.put(packObjectKey(prefix, 11, 20), encodeDeltaPack(all.slice(10, 20)));
    await store.put(packObjectKey(prefix, 21, 30), encodeDeltaPack(all.slice(20)));
    // A merged pack whose inputs were not deleted yet.
    await store.put(packObjectKey(prefix, 1, 20), encodeDeltaPack(all.slice(0, 20)));
    // Not packs: never listed.
    await store.put(`${prefix}/packs/README.txt`, rid("x"));
    await store.put(`${prefix}/segments/00000000000000000099-00000000000000000001.sbpack`, rid("x"));

    expect((await listPacksAfter(store, prefix, 0)).map((p) => [p.firstSeq, p.lastSeq])).toEqual([
      [1, 10],
      [1, 20],
      [11, 20],
      [21, 30],
    ]);
    expect((await listPacksAfter(store, prefix, 10)).map((p) => [p.firstSeq, p.lastSeq])).toEqual([
      [1, 20],
      [11, 20],
      [21, 30],
    ]);
    expect((await listPacksAfter(store, prefix, 20)).map((p) => [p.firstSeq, p.lastSeq])).toEqual([[21, 30]]);
    expect(await listPacksAfter(store, prefix, 30)).toEqual([]);
    const sized = await listPacksAfter(store, prefix, 20);
    expect(sized[0]!.size).toBe((await store.head(sized[0]!.key))!.size);

    for (const afterSeq of [0, 5, 10, 15, 20, 25]) {
      const caught = await catchUpFromPacks(store, prefix, {
        afterSeq,
        flushedSeq: 30,
        syncGroups: ["team:a"],
        visibleSegmentBytes: 1,
        factor: Number.POSITIVE_INFINITY,
      });
      if (caught.status !== "ok") throw new Error(`expected ok at ${afterSeq}`);
      expect(caught.fold.events.map((e) => e.seq)).toEqual(
        Array.from({ length: 30 - afterSeq }, (_, i) => afterSeq + 1 + i),
      );
    }

    // DeltaFold itself skips seqs it has seen.
    const fold = new DeltaFold(["team:a"], 0);
    for (const e of [...all.slice(0, 10), ...all.slice(5, 15)]) fold.push(e);
    expect(fold.events.map((e) => e.seq)).toEqual(Array.from({ length: 15 }, (_, i) => i + 1));

    // A gap before the cursor's next seq means the packs cannot serve it.
    await store.delete([packObjectKey(prefix, 11, 20), packObjectKey(prefix, 1, 20)]);
    const gap = await catchUpFromPacks(store, prefix, {
      afterSeq: 5,
      flushedSeq: 30,
      syncGroups: ["team:a"],
      visibleSegmentBytes: 1,
      factor: Number.POSITIVE_INFINITY,
    });
    expect(gap).toMatchObject({ status: "rebootstrap", reason: "gap" });
  });

  test("many small packs are read side by side, one request each, and still fold in order", async () => {
    const store = new MemoryObjectStore();
    const prefix = "workspaces/ws";
    for (let seq = 1; seq <= 40; seq++) {
      await store.put(packObjectKey(prefix, seq, seq), encodeDeltaPack([ev(seq, rid(`i-${seq}`), ["team:a"])]));
    }
    let gets = 0, open = 0, most = 0;
    const slow = new FaultInjectingObjectStore(store);
    const get = slow.get.bind(slow);
    slow.get = async (key, options) => {
      const nth = gets++;
      most = Math.max(most, ++open);
      // Later requests of a window answer first.
      await new Promise((resolve) => setTimeout(resolve, 6 - (nth % 6)));
      open--;
      return get(key, options);
    };
    const read = async (limit?: number) => {
      gets = most = 0;
      const caught = await catchUpFromPacks(slow, prefix, {
        afterSeq: 3, flushedSeq: 38, syncGroups: ["team:a"], visibleSegmentBytes: 1, factor: Number.POSITIVE_INFINITY, limit,
      });
      if (caught.status !== "ok") throw new Error("expected ok");
      return caught.fold.events.map((e) => e.seq);
    };
    expect(await read()).toEqual(Array.from({ length: 35 }, (_, i) => 4 + i));
    expect(gets).toBe(35);
    expect(most).toBe(6);
    // A page that is full stops asking for more.
    expect(await read(5)).toEqual([4, 5, 6, 7, 8]);
    expect(gets).toBeLessThanOrEqual(11);
  });

  test("a slow store gives a client pages that move on, never one that takes too long", async () => {
    const store = new MemoryObjectStore(), sql = bunSqlite(), write = v2Sequencer(store, sql);
    for (let i = 1; i <= 30; i++) {
      await write.commitBatch(entry(`c${i}`, [put(rid(`i-${i}`), { title: `t${i}` }, ["team:a"])]));
      if (i <= 28) await write.flushL0ToR2();
    }
    const slow = new FaultInjectingObjectStore(store);
    const get = slow.get.bind(slow);
    let now = Date.now();
    const seq = v2Sequencer(slow, sql, { catchUpFactor: Number.POSITIVE_INFINITY });
    await seq.ensureInitialized();
    slow.get = async (key, options) => { setSystemTime(new Date(now += 500)); return get(key, options); };
    try {
      const seqs: number[] = [];
      let pages = 0;
      for (let at = 0, more = true; more; pages++) {
        const before = now, page = await seq.readDelta(at, ["team:a"], { limit: 250, through: { headSeq: 30 } });
        expect(page.rebootstrapRequired).toBe(false);
        expect(now - before).toBeLessThan(8_000);
        expect(page.headSeq).toBeGreaterThan(at);
        seqs.push(...page.events.map((e) => e.seq));
        [at, more] = [page.headSeq, page.hasMore!];
      }
      expect(seqs).toEqual(Array.from({ length: 30 }, (_, i) => i + 1));
      expect(pages).toBeGreaterThan(1);
    } finally { setSystemTime(); }
  });

  test("mergeAdjacentPacks merges a run of small packs, deletes inputs afterwards, and leaves the manifest alone", async () => {
    const store = new MemoryObjectStore();
    const prefix = "workspaces/ws";
    const manifests = new ObjectManifestStore(store, prefix);
    await manifests.swap(null, {
      formatVersion: 3,
      index: emptyManifestIndex(),
      epoch: 0,
      compactorEpoch: 0,
      flushedSeq: 50,
      l0: [],
      levels: null,
      tombstoneWatermark: 0,
      schemaVersion: 1,
    });
    const manifestEtag = (await store.head(`${prefix}/manifest.json`))!.etag;
    const all = Array.from({ length: 50 }, (_, i) => ev(i + 1, rid(`i-${i}`), ["team:a"]));
    // One big pack, then four small adjacent ones.
    const big = Array.from({ length: 10 }, (_, i) => ({ ...all[i]!, op: { ...all[i]!.op, fields: { title: "y".repeat(2000) } } })) as CommittedEvent[];
    await store.put(packObjectKey(prefix, 1, 10), encodeDeltaPack(big));
    for (const [first, last] of [[11, 20], [21, 30], [31, 40], [41, 50]] as const) {
      await store.put(packObjectKey(prefix, first, last), encodeDeltaPack(all.slice(first - 1, last)));
    }
    const read = async () => {
      const caught = await catchUpFromPacks(store, prefix, {
        afterSeq: 0,
        flushedSeq: 50,
        syncGroups: ["team:a"],
        visibleSegmentBytes: 1,
        factor: Number.POSITIVE_INFINITY,
      });
      if (caught.status !== "ok") throw new Error("expected ok");
      return caught.fold.events.map((e) => JSON.stringify(e));
    };
    const before = await read();

    // The merged pack must exist before any input is deleted.
    const order: string[] = [];
    const spy = new FaultInjectingObjectStore(store);
    const put = spy.put.bind(spy);
    const del = spy.delete.bind(spy);
    spy.put = async (key, body, opts) => {
      order.push(`put ${key}`);
      return put(key, body, opts);
    };
    spy.delete = async (keys) => {
      order.push(`delete ${Array.isArray(keys) ? keys.length : 1}`);
      return del(keys);
    };
    const merged = await mergeAdjacentPacks(spy, prefix, { minSmallPackBytes: 4096, targetMergedBytes: 1 << 20 });
    expect(merged).toBe(packObjectKey(prefix, 11, 50));
    expect(order).toEqual([`put ${merged}`, "delete 4"]);
    expect(spy.counters.conditionalPuts).toBe(1);
    expect((await listPacksAfter(store, prefix, 0)).map((p) => [p.firstSeq, p.lastSeq])).toEqual([
      [1, 10],
      [11, 50],
    ]);
    expect(await read()).toEqual(before);
    expect((await store.head(`${prefix}/manifest.json`))!.etag).toBe(manifestEtag);
    // Nothing left to merge: the big pack is not a candidate and one small pack is no run.
    expect(await mergeAdjacentPacks(store, prefix, { minSmallPackBytes: 4096 })).toBeNull();

    // A crash after the merged upload leaves overlapping packs: harmless, and cleaned up next time.
    await store.put(packObjectKey(prefix, 11, 20), encodeDeltaPack(all.slice(10, 20)));
    expect(await read()).toEqual(before);
    expect(await mergeAdjacentPacks(store, prefix, { minSmallPackBytes: 1 })).toBeNull();
    expect((await listPacksAfter(store, prefix, 0)).map((p) => [p.firstSeq, p.lastSeq])).toEqual([
      [1, 10],
      [11, 50],
    ]);

    // Runs respect minRunLength and targetMergedBytes.
    const store2 = new MemoryObjectStore();
    for (const [first, last] of [[1, 10], [11, 20], [21, 30]] as const) {
      await store2.put(packObjectKey(prefix, first, last), encodeDeltaPack(all.slice(first - 1, last)));
    }
    expect(await mergeAdjacentPacks(store2, prefix, { minRunLength: 4 })).toBeNull();
    const sizes = (await listPacksAfter(store2, prefix, 0)).map((p) => p.size);
    expect(await mergeAdjacentPacks(store2, prefix, { targetMergedBytes: sizes[0]! + sizes[1]! })).toBe(
      packObjectKey(prefix, 1, 20),
    );
  });

  test("shouldCatchUpFromPacks is the byte cutoff", () => {
    expect(shouldCatchUpFromPacks({ packBytes: 60, walBytes: 40, visibleSegmentBytes: 100 })).toBe(true);
    expect(shouldCatchUpFromPacks({ packBytes: 60, walBytes: 41, visibleSegmentBytes: 100 })).toBe(false);
    expect(shouldCatchUpFromPacks({ packBytes: 150, walBytes: 0, visibleSegmentBytes: 100, factor: 2 })).toBe(true);
    expect(shouldCatchUpFromPacks({ packBytes: 10, walBytes: 0, visibleSegmentBytes: 100, factor: 0.05 })).toBe(false);
    expect(shouldCatchUpFromPacks({ packBytes: 0, walBytes: 0, visibleSegmentBytes: 0 })).toBe(true);
    expect(shouldCatchUpFromPacks({ packBytes: 1, walBytes: 0, visibleSegmentBytes: 0 })).toBe(false);
  });
});

// =============================================================================
// Consolidation, catch-up cutoff, end to end
// =============================================================================

describe("authorized page prefixes", () => {
  const groups = ["team:a"];
  test("a rejected partition page leaves the same position retryable", async () => {
    const client = new RustEngine(await loadSyncbaseWasm(), schema);
    const page = (partitionId: string, id: string): ServerBatch => ({ partitionId, headSeq: 1, rejected: [],
      events: [{ seq: 1, clientEventId: null, op: put(id, { title: id }, [partitionId]) }] });
    client.applyCommitted(page("A", rid("x")));
    const evictedKeys = [{ model: "Issue", id: rid("x"), partitionId: "B", seq: 5 }];
    expect(() => client.applyCommitted({ ...page("B", rid("y")), evictedKeys })).toThrow("eviction outside covered prefix");
    expect(client.partitionSeqs()).toEqual({ A: 1 });
    client.applyCommitted(page("B", rid("y")));
    expect(client.get("Issue", rid("y"))?.partition).toBe("B");
    expect(client.partitionSeqs()).toEqual({ A: 1, B: 1 });
  });

  test("the server takes only writes that name the partition their row belongs in", async () => {
    const store = new MemoryObjectStore();
    const ran: string[] = [];
    const add = defineServerCommand<string>({ name: "add", model: "Issue", execute: ({ id, payload }) => {
      ran.push(id);
      return [put(id, {}, [payload])];
    } });
    const databases = ALL_GROUPS.map(() => bunSqlite());
    const open = () => {
      const targets = ALL_GROUPS.map((partitionId, i) => v2Sequencer(store, databases[i], { partitionId, serverCommands: [add] }));
      return new PartitionedWorkspaceSequencer({ workspaceId: "ws", resolver: syncGroupPartitionResolver(),
        getPartition: pid => targets[ALL_GROUPS.indexOf(pid)]! });
    };
    const router = open();
    const seeded = await router.commitBatch(entry("seed", [at("team:a", put(rid("x"), { title: "x" }, groups)),
      at("team:b", put(rid("both"), {}, ["team:b", "team:a"]))]));
    // The partition is on the event, not in the stored op.
    expect(seeded.events.map(ev => [ev.partitionId, ev.op.partition])).toEqual([["team:a", undefined], ["team:b", undefined]]);
    const command = (id: string, group: string): MutationOp => ({ op: "command", name: "add", model: "Issue", id, payload: group });
    const cases: Array<[MutationOp, string | undefined, string[]?]> = [
      [put(rid("new"), {}, groups), "partition_required: a write to 'Issue' must name its partition"],
      [patch(rid("x"), { title: "no" }), "partition_required: a write to 'Issue' must name its partition"],
      [at("team:b", put(rid("new"), {}, ["team:b"])), "forbidden: no access to partition 'team:b'", groups],
      [at("nowhere", put(rid("new"), {}, groups)), "forbidden: no access to partition 'nowhere'"],
      [at("team:b", put(rid("new"), {}, groups)), `cross-partition write: the data of Issue '${rid("new")}' belongs in 'team:a', not 'team:b'`],
      [at("team:a", patch(rid("x"), {}, ["team:b"])), "immutable_partition_key"],
      [at("team:a", put(rid("x"), {}, ["team:b"])), "immutable_partition_key"],
      [at("team:b", patch(rid("x"), { title: "no" })), `row_not_in_partition: 'team:b' has no Issue '${rid("x")}'`],
      [at("team:b", del(rid("x"))), `row_not_in_partition: 'team:b' has no Issue '${rid("x")}'`],
      [at("team:a", command(rid("away"), "team:b")), `cross-partition write: the data of Issue '${rid("away")}' belongs in 'team:b', not 'team:a'`],
      [at("team:a", { op: "batch", model: "Issue", id: rid("x"), ops: [patch(rid("x"), { title: "no" }), put(rid("y"), {}, ["team:b"])] }),
        `cross-partition write: the data of Issue '${rid("y")}' belongs in 'team:b', not 'team:a'`],
      // A batch's own groups go to its row, or to the rows it writes without any.
      [at("team:a", { op: "batch", model: "Issue", id: rid("x"), syncGroups: ["team:b"], ops: [patch(rid("x"), { title: "no" })] }), "immutable_partition_key"],
      [at("team:a", { op: "batch", model: "Issue", id: rid("none"), syncGroups: ["team:b"], ops: [put(rid("y"), {}, [])] }),
        `cross-partition write: the data of Issue '${rid("y")}' belongs in 'team:b', not 'team:a'`],
      [at("team:a", patch(rid("x"), { title: "yes" })), undefined],
      [at("team:a", command(rid("made"), "team:a")), undefined],
      // Rows keep their groups sorted: "both" now lists team:a first and still belongs to team:b.
      [at("team:b", patch(rid("both"), { title: "yes" })), undefined],
      [at("team:b", patch(rid("both"), {}, ["team:a", "team:b"])), undefined],
    ];
    const check = async (r: PartitionedWorkspaceSequencer) => {
      const run = uniqueTag("case");
      for (const [i, [op, reason, allowed]] of cases.entries()) {
        const batch = await r.commitBatch({ ...entry(`${run}-${i}`, [op], allowed), requestId: `${run}-${i}` });
        expect(batch.rejected.map(x => x.reason), JSON.stringify(op)).toEqual(reason ? [reason] : []);
        // A fan-out delivers each caller's rejections by request.
        expect((batch as unknown as { requestResults: Array<{ requestId: string; rejected: unknown[] }> }).requestResults)
          .toMatchObject([{ requestId: `${run}-${i}`, rejected: batch.rejected }]);
        expect(batch.events).toHaveLength(reason ? 0 : 1);
      }
    };
    await check(router);
    await router.flushAllL0ToR2();
    await check(open());
    // A command to a partition the caller cannot reach never runs.
    ran.length = 0;
    await router.commitBatch(entry("denied", [at("team:b", command(rid("denied"), "team:b"))], groups));
    expect(ran).toEqual([]);
    // No lookup and nothing stored beside the log.
    expect(store.keys().filter(k => !/\/(manifests?|segments|index|packs)(\/|\.json$)/.test(k))).toEqual([]);
    // A workspace without a split takes no partition.
    const single = v2Sequencer(new MemoryObjectStore(), bunSqlite());
    expect((await single.commitBatch(entry("one", [at("team:a", put(rid("x"), {}, groups))]))).rejected[0]?.reason)
      .toBe("partition_not_supported: this source takes no partition");
  });

  test("a partition that follows from the key still takes writes only from callers it is open to", async () => {
    // Public rows: the partition is the only thing that keeps other teams out.
    const resolver = { fixedByKey: true, resolveOp: () => "team:b", partitionsForUser: (g: readonly string[]) => [...g] };
    const owner = v2Sequencer(new MemoryObjectStore(), bunSqlite(), { partitionId: "team:b", partitions: resolver });
    const router = new PartitionedWorkspaceSequencer({ workspaceId: "ws", resolver, getPartition: () => owner });
    expect((await router.commitBatch(entry("own", [put(rid("x"), { title: "mine" }, [])], ["team:b"]))).rejected).toEqual([]);
    const writes = [patch(rid("x"), { title: "theirs" }), del(rid("x")), put(rid("y"), {}, [])];
    // Through the router, and at an owner reached over RPC.
    for (const target of [router, owner]) {
      const batch = await target.commitBatch(entry(uniqueTag("other"), writes, groups));
      expect(batch.rejected.map(r => r.reason)).toEqual(writes.map(() => "forbidden: no access to partition 'team:b'"));
    }
    expect((await owner.getAuthoritativeRow("Issue", rid("x")))?.fields.title?.value).toBe("mine");
    expect((await owner.commitTrusted(entry("trusted", [patch(rid("x"), { title: "job" })], []))).rejected).toEqual([]);
  });

  test("a new ID and deletion survive both partition orders across one-event SQLite pages", async () => {
    const store = new MemoryObjectStore();
    const a = v2Sequencer(store, bunSqlite(), { partitionId: "team:a" });
    const b = v2Sequencer(store, bunSqlite(), { partitionId: "team:b" });
    const router = new PartitionedWorkspaceSequencer({ workspaceId: "ws", resolver: syncGroupPartitionResolver(), getPartition: pid => pid === "team:a" ? a : b });
    await router.commitBatch(entry("source", [at("team:b", put(rid("old"), { title: "old" }, ["team:b"]))]));
    await router.commitBatch(entry("copy", [at("team:a", put(rid("x"), { title: "copy" }, groups))]));
    await router.commitBatch(entry("delete", [at("team:b", del(rid("old")))]));
    await a.commitBatch(entry("edit", [patch(rid("x"), { title: "new" })]));
    for (const order of [ALL_GROUPS, [...ALL_GROUPS].reverse()]) {
      const client = new RustEngine(await loadSyncbaseWasm(), schema);
      const seen: number[] = [];
      for (let i = 0; i < 4; i++) {
        const page = await router.readDelta(0, order, { partitionSeqs: client.partitionSeqs(), limit: 1 });
        seen.push(page.events[0]!.seq);
        await client.applyServerBatch(page);
      }
      expect(seen).toEqual([1, 2, 1, 2]);
      expect(client.getRawConfirmed("Issue", rid("old"))?.deletedAt).toBe(2);
      expect(client.get("Issue", rid("x"))).toMatchObject({ partition: "team:a", fields: { title: { value: "new", seq: 2 } }, deletedAt: null });
    }
  });

  test("partitioned evictions keep the leaving event's position through fanout, SQLite and packs", async () => {
    const store = new MemoryObjectStore();
    const partitionId = "team:a";
    const seq = v2Sequencer(store, bunSqlite(), { partitionId });
    const mirror = new WorkspaceFanout({}, seq);
    const frames: Array<{ batch: ServerBatch }> = [];
    let attachment: unknown;
    const socket = { send: (data: unknown) => frames.push(JSON.parse(String(data))), close() {},
      serializeAttachment(a: unknown) { attachment = a; }, deserializeAttachment: () => attachment };
    mirror.acceptClient(socket, { clientId: "c", userId: "u", syncGroups: ALL_GROUPS, subscriptions: [] });
    await mirror.onWebSocketMessage(socket, JSON.stringify({ type: "hello", syncGroups: groups }));
    const batch = await seq.commitBatch(entry("history", [put(rid("x"), {}, groups), patch(rid("x"), { title: "hidden" }, ["team:b"]), put(rid("y"), {}, groups)]));
    await mirror.broadcastDelta(batch);
    const router = new PartitionedWorkspaceSequencer({ workspaceId: "ws", resolver: syncGroupPartitionResolver(), getPartition: () => seq });
    const options = { partitionSeqs: { [partitionId]: 0 } };
    const pages = [frames.at(-1)!.batch, mirror.readDelta(0, groups, options).batch!, await router.readDelta(0, groups, options)];
    await seq.flushL0ToR2();
    pages.push(await new PartitionedEdgeSegmentReader(store, codec).readDeltaFromPacks("ws", partitionId, 0, groups, { factor: Infinity }));
    for (const page of pages) {
      expect(page.headSeq).toBe(3);
      expect(page.evictedKeys).toEqual([{ model: "Issue", id: rid("x"), partitionId, seq: 2 }]);
      const replica = new RustEngine(await loadSyncbaseWasm(), schema);
      await replica.applyServerBatch(page);
      expect(replica.get("Issue", rid("x"))).toBeNull();
      expect(replica.get("Issue", rid("y"))).not.toBeNull();
    }
  });

  test("a failed entering-row read leaves the entire SQLite page out of OPFS until retry", async () => {
    const store = new MemoryObjectStore();
    const partial = { models: { Issue: { ...schema.models.Issue!, loadStrategy: "partial" as const } } };
    const seq = v2Sequencer(store, bunSqlite(), { schema: partial, catchUpFactor: Infinity });
    const edge = new EdgeSegmentReader(store, codec);
    const groups = ["team:a"];
    await seq.commitBatch(entry("seed", [put(rid("x"), { title: "base", teamId: "other" }, groups),
      put(rid("y"), { title: "old", teamId: "eng" }, groups), put(rid("z"), { title: "secret", teamId: "eng" }, groups)]));
    const { transport } = emittingTransport({ headSeq: 3 });
    let repair!: NonNullable<Parameters<typeof transport.connect>[0]["repair"]>;
    transport.connect = async p => { repair = p.repair!; };
    // A whole-model window also follows x outside the loaded slice, so
    // SQLite sends the entering patch rather than synthesizing a full put.
    transport.fetchDelta = (after, allowed, opts) => seq.readDelta(after, allowed as string[], {
      ...opts, subscriptions: [...opts?.subscriptions ?? [], modelSubscriptionHash("Issue")],
    });
    let fail = "throw";
    transport.fetchPartial = async req => {
      const result = await edge.readPartial({ ...req, syncGroups: req.syncGroups as string[], workspaceId: "ws", schema: partial, tail: model => seq.readTail(model) });
      if (req.indexName === "id" && req.keyValue === rid("x")) {
        if (fail === "throw") throw Error("point read failed");
        if (fail === "behind") return { ...result, rows: [], firstSeq: 3 };
        if (fail === "stale") result.rows[0]!.row.updatedSeq = 1;
      }
      return result;
    };
    const root = memoryOpfs();
    const open = () => createInProcessHost({ schema: partial, wasm: hostWasm, dbName: "page", transport,
      opfsOptions: { getOpfsRoot: async () => root, idleFlushMs: 0 } });
    const first = open();
    const sync = first.host.sync;
    const params = { userId: "u", clientId: "c", schemaVersion: 1, syncGroups: groups };
    await sync.connect("tab", params);
    await sync.loadPartial([{ model: "Issue", indexName: "teamId", keyValue: "eng" }]);
    const page = await seq.commitBatch(entry("page", [patch(rid("z"), {}, ["team:b"]),
      { op: "batch", model: "Issue", id: rid("x"), ops: [patch(rid("x"), { teamId: "eng" }), patch(rid("y"), { title: "new" })] }]));
    expect(page.headSeq).toBe(5);
    await expect(repair(groups, { headSeq: 5 })).rejects.toThrow("point read failed");
    for (fail of ["behind", "stale"]) {
      await expect(repair(groups, { headSeq: 5 })).rejects.toThrow("missing or stale entering-row response");
      expect(first.host.opfsHost!.workspaceCursor).toBe(3);
    }
    await first.host.opfsHost!.flushL0();
    first.host.dispose();
    const reopened = open();
    await reopened.host.withEngine(async h => {
      await h.init(JSON.stringify(partial), "page");
      expect(h.workspaceCursor).toBe(3);
      expect(h.engine!.getRawConfirmed!("Issue", rid("x"))).toBeUndefined();
      expect(decodeRow(h.engine!.get("Issue", rid("y"))!).fields.title?.value).toBe("old");
      expect(h.engine!.get("Issue", rid("z"))).toBeDefined();
    });
    fail = "";
    await reopened.host.sync.connect("tab", params);
    await repair(groups, { headSeq: 5 });
    const replica = reopened.host.opfsHost!;
    expect(replica.workspaceCursor).toBe(5);
    expect(decodeRow(replica.engine!.get("Issue", rid("x"))!).fields.title?.value).toBe("base");
    expect(decodeRow(replica.engine!.get("Issue", rid("y"))!).fields.title?.value).toBe("new");
    expect(replica.engine!.get("Issue", rid("z"))).toBeUndefined();
    reopened.host.dispose();
  });

  test("a row that enters a loaded slice and is gone again cannot block repair, and appears once it returns", async () => {
    const partial = { models: { Issue: { ...schema.models.Issue!, loadStrategy: "partial" as const } } };
    const gone: Record<string, MutationOp> = { evicted: patch(rid("x"), {}, ["team:b"]), deleted: { op: "delete", model: "Issue", id: rid("x") } };
    for (const [how, leave] of Object.entries(gone)) for (const pageSize of [1, 100]) {
      const store = new MemoryObjectStore();
      const seq = v2Sequencer(store, bunSqlite(), { schema: partial, catchUpFactor: Infinity });
      const edge = new EdgeSegmentReader(store, codec);
      await seq.commitBatch(entry("seed", [put(rid("x"), { title: "base", teamId: "other" }, ["team:a"])]));
      const { transport } = emittingTransport({ headSeq: 1 });
      let repair!: NonNullable<Parameters<typeof transport.connect>[0]["repair"]>;
      transport.connect = async p => { repair = p.repair!; };
      transport.fetchDelta = (after, allowed, opts) => seq.readDelta(after, allowed as string[], {
        ...opts, limit: pageSize, subscriptions: [...opts?.subscriptions ?? [], modelSubscriptionHash("Issue")],
      });
      transport.fetchPartial = req => edge.readPartial({ ...req, syncGroups: req.syncGroups as string[], workspaceId: "ws", schema: partial, tail: model => seq.readTail(model) });
      const { host } = createInProcessHost({ schema: partial, wasm: hostWasm, dbName: `${how}-${pageSize}`, transport,
        opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 } });
      await host.sync.connect("tab", { userId: "u", clientId: "c", schemaVersion: 1, syncGroups: ["team:a"] });
      await host.sync.loadPartial([{ model: "Issue", indexName: "teamId", keyValue: "eng" }]);
      await seq.commitBatch(entry("move", [patch(rid("x"), { teamId: "eng" }), leave]));
      await repair(["team:a"], { headSeq: 3 });
      expect(host.opfsHost!.workspaceCursor).toBe(3);
      expect(host.opfsHost!.engine!.get("Issue", rid("x"))).toBeUndefined();
      await seq.commitBatch(entry("back", [put(rid("x"), { title: "back", teamId: "eng" }, ["team:a"])]));
      await repair(["team:a"], { headSeq: 4 });
      expect(decodeRow(host.opfsHost!.engine!.get("Issue", rid("x"))!).fields.title?.value).toBe("back");
      host.dispose();
    }
  });

  test("a point read covers a partition's unflushed tail, so repair passes a row deleted since the last flush", async () => {
    const partial = { models: { Issue: { ...schema.models.Issue!, loadStrategy: "partial" as const } } };
    const store = new MemoryObjectStore();
    const [a, b] = ALL_GROUPS.map(partitionId => v2Sequencer(store, bunSqlite(), { schema: partial, catchUpFactor: Infinity, partitionId }));
    const router = new PartitionedWorkspaceSequencer({ workspaceId: "ws", resolver: syncGroupPartitionResolver(), getPartition: pid => pid === "team:a" ? a! : b! });
    const edge = new PartitionedEdgeSegmentReader(store, codec);
    // B is far ahead of A: its position says nothing about A's.
    await router.commitBatch(entry("b", Array.from({ length: 9 }, (_, i) => at("team:b", put(rid(`b${i}`), { teamId: "other" }, ["team:b"])))));
    await router.commitBatch(entry("seed", [at("team:a", put(rid("x"), { title: "base", teamId: "other" }, ["team:a"]))]));
    await a!.flushL0ToR2();
    const { transport } = emittingTransport(await router.getHeadSeq(ALL_GROUPS));
    let repair!: NonNullable<Parameters<typeof transport.connect>[0]["repair"]>;
    transport.connect = async p => { repair = p.repair!; };
    transport.fetchDelta = (after, allowed, opts) => router.readDelta(after, allowed as string[], {
      ...opts, subscriptions: [...opts?.subscriptions ?? [], modelSubscriptionHash("Issue")],
    });
    const covered: unknown[] = [];
    transport.fetchPartial = async req => {
      const result = await edge.readPartial({ ...req, syncGroups: req.syncGroups as string[], workspaceId: "ws", partitionIds: ALL_GROUPS, schema: partial, tail: (model, ids) => router.readTail(model, ids) });
      covered.push(result.partitionSeqs);
      return result;
    };
    const { host } = createInProcessHost({ schema: partial, wasm: hostWasm, dbName: "point", transport,
      opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 } });
    await host.sync.connect("tab", { userId: "u", clientId: "c", schemaVersion: 1, syncGroups: ALL_GROUPS });
    await host.sync.loadPartial([{ model: "Issue", indexName: "teamId", keyValue: "eng" }]);
    await router.commitBatch(entry("enter", [at("team:a", patch(rid("x"), { teamId: "eng" }, ["team:a"]))]));
    const target = await router.getHeadSeq(ALL_GROUPS);
    await router.commitBatch(entry("leave", [at("team:a", del(rid("x")))]));
    await repair(ALL_GROUPS, target);
    expect(covered).toEqual([{ "team:a": 1, "team:b": 9 }, { "team:a": 3, "team:b": 9 }]);
    expect(host.opfsHost!.partitionSeqs).toEqual({ "team:a": 2, "team:b": 9 });
    expect(host.opfsHost!.engine!.get("Issue", rid("x"))).toBeUndefined();
    host.dispose();
  });

  test("live disconnect, SQLite restart, mirror, partition and pack pages agree on secondary evictions", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const seq = v2Sequencer(store, sql);
    const mirror = new WorkspaceFanout({}, seq);
    const seen: any[] = [];
    let attachment: unknown;
    const socket = { send: (data: unknown) => seen.push(JSON.parse(String(data))), close() {},
      serializeAttachment(a: unknown) { attachment = a; }, deserializeAttachment: () => attachment };
    const subscriptions = [subscriptionHash("Issue", "teamId", "eng")];
    mirror.acceptClient(socket, { clientId: "reader", userId: "u", syncGroups: groups, subscriptions });
    const seed = await seq.commitBatch(entry("seed", [put(rid("one"), { title: "one", teamId: "eng" }, groups),
      put(rid("two"), { title: "two", teamId: "eng" }, groups), put(rid("three"), { title: "three", teamId: "other" }, groups)]));
    await mirror.broadcastDelta(seed);
    const moved = await seq.commitBatch(entry("move", [{ op: "batch", model: "Issue", id: rid("one"), ops: [
      patch(rid("one"), { title: "updated" }), patch(rid("two"), { title: "secret" }, ["team:b"]), patch(rid("three"), { title: "outside" }),
    ] }]));
    expect(moved.rejected).toEqual([]);
    await mirror.broadcastDelta(moved);
    mirror.onWebSocketClose(socket);
    expect(seen.map(f => f.type)).toEqual(["delta", "delta"]);
    const last = seen.at(-1).batch;
    expect(last.evictedKeys).toEqual([{ model: "Issue", id: rid("two"), seq: last.headSeq }]);
    expect(last.events[0].op.ops.map((o: RowKey) => o.id)).toEqual([rid("one")]);
    const edge = new EdgeSegmentReader(store, codec);
    const fresh = await edge.readBootstrap("ws", groups, seq.readHotRows(groups));
    expect(fresh.rows.filter(r => r.row.fields.teamId?.value === "eng").map(r => r.key.id)).toEqual([rid("one")]);
    expect((await seq.readDelta(last.headSeq, groups, { subscriptions })).events).toEqual([]);
    const changes = await seq.commitBatch(entry("slice", [patch(rid("one"), { teamId: "other" }), patch(rid("three"), { teamId: "eng" }), patch(rid("one"), { teamId: "eng" })]));
    await mirror.broadcastDelta(changes);
    const reopened = v2Sequencer(store, sql, { catchUpFactor: Infinity });
    const router = new PartitionedWorkspaceSequencer({ workspaceId: "ws", resolver: syncGroupPartitionResolver(), getPartition: () => reopened });
    const check = async (read: (cursor: number, limit: number) => Promise<ServerBatch>) => {
      for (const [cursor, limit, head, seqs, lost] of [
        [0, 2, 2, [1, 2], []], [2, 1, 4, [4], [rid("two")]], [4, 1, 6, [6], [rid("one")]], [4, 2, 7, [6, 7], []],
      ] as const) {
        const page = await read(cursor, limit);
        expect([page.headSeq, page.hasMore, page.events.map(e => e.seq), (page.evictedKeys ?? []).map(k => k.id)])
          .toEqual([head, head < 7, [...seqs], [...lost]]);
        if (cursor === 4) expect(page.events[0]?.op).toMatchObject({ op: "put", fields: { title: "outside" } });
        expect(JSON.stringify(page)).not.toContain("secret");
      }
    };
    await check((n, limit) => reopened.readDelta(n, groups, { subscriptions, limit }));
    await check(async (n, limit) => mirror.readDelta(n, groups, { subscriptions, limit }).batch!);
    await check((n, limit) => router.readDelta(1000, groups, { partitionSeqs: { "team:a": n }, subscriptions, limit }));
    await reopened.flushL0ToR2();
    await check((n, limit) => edge.readDeltaFromPacks("ws", n, groups, { subscriptions, limit, factor: Infinity }));
    const worker = createSyncbaseWorker<object>({ schema, getR2: () => store, getSequencer: () => reopened,
      authenticate: async () => ({ workspaceId: "ws", userId: "u", syncGroups: groups }),
      upgradeToFanout: async () => new Response(null, { status: 500 }), segmentCodec: codec });
    await check(async (n, limit) => await (await worker.fetch(new Request(`https://x/sync/delta?lastSeq=${n}&subscriptions=${subscriptions}&limit=${limit}`), {})).json() as ServerBatch);
    // The last visible event fills the page at the pack boundary. Even an
    // eviction-only hot tail belongs to the next page.
    await reopened.commitBatch(entry("leave", [patch(rid("one"), { teamId: "other" })]));
    const read = (n: number) => edge.readDeltaFromPacks("ws", n, groups, {
      subscriptions, limit: 1, factor: Infinity,
      hotTail: (cursor, limit) => reopened.readDelta(cursor, groups, { subscriptions, limit }),
    });
    const first = await read(6);
    expect([first.headSeq, first.hasMore, first.evictedKeys]).toEqual([7, true, undefined]);
    expect(await read(7)).toMatchObject({ events: [], headSeq: 8, hasMore: false, evictedKeys: [{ model: "Issue", id: rid("one") }] });
  });

  test("a secondary row's previous group alone keeps a pack block readable", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    const other = ["team:b"];
    await seq.commitBatch(entry("seed", [put(rid("primary"), {}, other), put(rid("secondary"), {}, groups)]));
    const moved = await seq.commitBatch(entry("move", [{ op: "batch", model: "Issue", id: rid("primary"), ops: [
      patch(rid("primary"), { title: "hidden" }), patch(rid("secondary"), {}, other),
    ] }]));
    const key = packObjectKey("workspaces/ws", 3, 3);
    await store.put(key, encodeDeltaPack(moved.events));
    const page = await readPackEventsRange(store, key, 2, groups);
    expect(page.events).toEqual([]);
    expect(page.evictedKeys).toEqual([{ model: "Issue", id: rid("secondary"), seq: 3 }]);
  });

  test("1,3,2 invalidates hot coverage and HTTP falls back to the authoritative prefix", async () => {
    const store = new MemoryObjectStore();
    const seq = v2Sequencer(store, bunSqlite());
    const all = await seq.commitBatch(entry("gap", [rid("a"), rid("b"), rid("c")].map(id => put(id, { title: id }, groups))));
    const mirror = new WorkspaceFanout({}, seq);
    for (const i of [0, 2, 1]) {
      const e = all.events[i]!;
      await mirror.broadcastDelta({ events: [e], headSeq: e.seq, rejected: [] });
    }
    expect(mirror.readDelta(1, groups).hit).toBeFalse();
    const worker = createSyncbaseWorker<object>({ schema, getR2: () => store, getSequencer: () => seq, getFanout: () => mirror,
      authenticate: async () => ({ workspaceId: "ws", userId: "u", syncGroups: groups }),
      upgradeToFanout: async () => new Response(null, { status: 500 }), segmentCodec: codec });
    const delta = await (await worker.fetch(new Request("https://x/sync/delta?lastSeq=1"), {})).json() as ServerBatch;
    expect(delta.events.map(e => e.seq)).toEqual([2, 3]);
  });

  test("unknown B starts at zero even with A at 1000, and an untouched partition retains its cursor", async () => {
    const b = v2Sequencer(new MemoryObjectStore(), bunSqlite());
    await b.commitBatch(entry("B", Array.from({ length: 12 }, (_, i) => put(rid(String(i)), { title: "B" }, ["team:b"]))));
    const router = new PartitionedWorkspaceSequencer({ workspaceId: "ws", resolver: syncGroupPartitionResolver(), getPartition: () => b });
    const page = await router.readDelta(1000, ["team:b", "team:a"], { partitionSeqs: { "team:a": 1000 }, limit: 5 });
    expect(page.partitionSeqs).toEqual({ "team:a": 1000, "team:b": 5 });
    expect(page.events.map(e => e.seq)).toEqual([1, 2, 3, 4, 5]);
  });
});

describe("RFC 0002 Phase 3: consolidation writes packs, and deltas are served from them", () => {
  test("size-triggered consolidation writes the pack before the manifest swap and the WAL trim", async () => {
    const store = new MemoryObjectStore();
    const fault = new FaultInjectingObjectStore(store);
    const sql = bunSqlite();
    const seq = v2Sequencer(fault, sql, { flushThresholdBytes: 2048 });
    // Below the byte target: nothing is consolidated, the WAL stays durable in SQLite.
    await seq.commitBatch(entry(uniqueTag("s"), [put(rid("i-0"), { title: "small", votes: 0 }, ["team:a"])]));
    expect(seq.manifest.flushedSeq).toBe(0);
    expect(store.keys()).toEqual([]);

    // The swap fails once: the pack is already there, and nothing was trimmed.
    fault.inject({ op: "put", kind: "timeout", key: /manifest\.json$/ });
    const big = Array.from({ length: 12 }, (_, i) => put(rid(`i-${i + 1}`), { title: "t".repeat(200), votes: i }, ["team:a"]));
    await expect(seq.commitBatch(entry(uniqueTag("s"), big))).rejects.toThrow(/timeout/);
    expect(store.keys().filter((k) => k.includes("/packs/"))).toEqual([packObjectKey("workspaces/ws", 1, 13)]);
    expect(store.keys().some((k) => k.endsWith("manifest.json"))).toBe(false);
    expect(seq.manifest.flushedSeq).toBe(0);
    expect(sql.count("sb_wal")).toBe(13);
    expect((await seq.readDelta(0, ["team:a"])).events).toHaveLength(13);

    // The next commit crosses the threshold again and the consolidation goes through.
    await seq.commitBatch(entry(uniqueTag("s"), [put(rid("i-99"), { title: "after", votes: 1 }, ["team:a"])]));
    expect(seq.manifest.flushedSeq).toBe(14);
    expect(sql.count("sb_wal")).toBe(0);
    expect(seq.walSize).toBe(0);
    const root = (await new ObjectManifestStore(store, "workspaces/ws").load())!.manifest;
    expect(root).toMatchObject({ formatVersion: 3, flushedSeq: 14 });
    expect(root.l0).toHaveLength(1);
    // The pack of the failed attempt overlaps the final one; readers see each seq once.
    expect((await listPacksAfter(store, "workspaces/ws", 0)).map((p) => [p.firstSeq, p.lastSeq])).toEqual([
      [1, 13],
      [1, 14],
    ]);
    const delta = await v2Sequencer(store, sql, { catchUpFactor: 100 }).readDelta(0, ["team:a"]);
    expect(delta.rebootstrapRequired).toBe(false);
    expect(delta.events.map((e) => e.seq)).toEqual(Array.from({ length: 14 }, (_, i) => i + 1));
    // The orphan segment of the failed attempt is unreferenced.
    const referenced = new Set(root.l0.map((s) => `workspaces/ws/segments/${s.id}.sbseg`));
    expect(store.keys().filter((k) => k.includes("/segments/") && !referenced.has(k))).toHaveLength(1);
  });

  test("a crash between the manifest swap and the WAL trim is repaired on wake", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const seq = v2Sequencer(store, sql);
    await seq.commitBatch(entry(uniqueTag("c"), [put(rid("i-1"), { title: "one", votes: 1 }, ["team:a"])]));
    await seq.flushL0ToR2();
    await seq.commitBatch(entry("crash-dedup", [put(rid("i-2"), { title: "two", votes: 2 }, ["team:a"])]));
    // Simulate: the swap landed (flushedSeq 2 in the store) but SQLite still has the WAL row.
    const walRows = sql.exec<{ seq: number; client_event_id: string; op_json: string }>("SELECT * FROM sb_wal").toArray();
    const manifestRow = sql.exec<{ json: string }>("SELECT json FROM sb_manifest WHERE id = 1").toArray()[0]!;
    await seq.flushL0ToR2();
    expect(sql.count("sb_wal")).toBe(0);
    for (const w of walRows) {
      sql.exec("INSERT INTO sb_wal (seq, client_event_id, op_json) VALUES (?, ?, ?)", w.seq, w.client_event_id, w.op_json);
    }
    sql.exec("INSERT OR REPLACE INTO sb_manifest (id, json) VALUES (1, ?)", manifestRow.json);

    const woke = v2Sequencer(store, sql);
    await woke.ensureInitialized();
    expect(woke.manifest.flushedSeq).toBe(2);
    expect(woke.manifest.headSeq).toBe(2);
    expect(woke.walSize).toBe(0);
    expect(sql.count("sb_wal")).toBe(0);
    expect(woke.manifest.segments).toHaveLength(2);
    // Nothing is flushed twice and new writes continue after seq 2.
    expect(await woke.flushL0ToR2()).toBeNull();
    const next = await woke.commitBatch(entry(uniqueTag("c"), [patch(rid("i-2"), { votes: 9 })]));
    expect(next.events.map((e) => e.seq)).toEqual([3]);
  });

  test("readDelta from packs + hot WAL equals readDelta from an untrimmed WAL, for every cursor and group", async () => {
    // Oracle: never consolidates, so every delta comes from the WAL.
    const oracle = new WorkspaceSequencer({
      workspaceId: "ws",
      schema,
      r2: new MemoryObjectStore(),
      segmentCodec: codec,
      flushThresholdEvents: 1_000_000,
    });
    const store = new MemoryObjectStore();
    const packed = v2Sequencer(store, bunSqlite(), { catchUpFactor: Number.POSITIVE_INFINITY });

    let n = 0;
    const commit = async (ops: Parameters<typeof entry>[1]) => {
      const tag = `o-${n++}`;
      const a = await oracle.commitBatch(entry(tag, ops));
      const b = await packed.commitBatch(entry(tag, ops));
      expect(b.events.map((e) => e.seq)).toEqual(a.events.map((e) => e.seq));
      expect(b.rejected).toEqual(a.rejected);
    };
    for (let round = 0; round < 4; round++) {
      await commit([
        put(rid(`a-${round}`), { title: `a ${round}`, votes: round }, ["team:a"]),
        put(rid(`b-${round}`), { title: `b ${round}`, votes: round }, ["team:b"]),
        put(rid(`pub-${round}`), { title: `public ${round}`, votes: round }, []),
      ]);
      // Move a row out of team:a, and one back in.
      await commit([patch(rid(`a-${round}`), { title: "moved to b" }, ["team:b"])]);
      if (round % 2 === 0) await commit([patch(rid(`a-${round}`), { title: "back in a" }, ["team:a"])]);
      if (round > 0) await commit([del(rid(`b-${round - 1}`)), patch(rid(`pub-${round - 1}`), { votes: 100 + round })]);
      if (round < 3) await packed.flushL0ToR2();
    }
    expect(packed.walSize).toBeGreaterThan(0);
    expect(packed.manifest.flushedSeq).toBeGreaterThan(0);
    expect((await listPacksAfter(store, "workspaces/ws", 0)).length).toBe(3);
    const head = oracle.manifest.headSeq;
    expect(packed.manifest.headSeq).toBe(head);

    for (const groups of [["team:a"], ["team:b"], ["team:a", "team:b"], [], ["team:none"]]) {
      for (let afterSeq = 0; afterSeq <= head; afterSeq++) {
        const expected = deltaShape(await oracle.readDelta(afterSeq, groups));
        const actual = deltaShape(await packed.readDelta(afterSeq, groups));
        expect(actual).toEqual(expected);
      }
    }
    const evicting = await packed.readDelta(0, ["team:a"]);
    expect((evicting.evictedKeys ?? []).length).toBeGreaterThan(0);
    // Pagination still applies to pack-served deltas.
    const page = await packed.readDelta(0, ALL_GROUPS, { limit: 5 });
    expect(page.events).toHaveLength(5);
    expect(page.hasMore).toBe(true);
  });

  test("end to end: an offline client catches up across consolidations when cheap, and re-bootstraps past the cutoff", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const seq = v2Sequencer(store, sql);
    const reader = new EdgeSegmentReader(store, codec);

    // A workspace with real weight: ~40 KB of rows.
    await seq.commitBatch(
      entry("seed", Array.from({ length: 120 }, (_, i) => put(rid(`i-${pad(i)}`), { title: `Issue ${i} ${"lorem ".repeat(20)}`, votes: i, teamId: "eng" }, ["team:a"]))),
    );
    await seq.flushL0ToR2();

    // The client bootstraps, then goes offline.
    const boot = await reader.readBootstrap("ws", ["team:a"], seq.readHotRows(["team:a"]));
    expect(boot.rows).toHaveLength(120);
    const cursor = boot.headSeq;
    expect(cursor).toBe(120);
    const local = new Map(boot.rows.map((r) => [r.key.id, r.row.fields.title && r.row.fields.title.kind === "scalar" ? r.row.fields.title.value : null]));

    // Meanwhile: three consolidations of small edits, and a hot tail.
    for (let round = 0; round < 3; round++) {
      await seq.commitBatch(
        entry(uniqueTag("edit"), Array.from({ length: 5 }, (_, i) => patch(rid(`i-${pad(round * 5 + i)}`), { title: `edited in round ${round}` }))),
      );
      await seq.flushL0ToR2();
    }
    await seq.commitBatch(entry(uniqueTag("edit"), [patch(rid("i-0100"), { title: "hot edit" })]));
    expect(seq.manifest.flushedSeq).toBe(135);
    expect(seq.walSize).toBe(1);

    // Back online: far behind the hot WAL, but the packs are tiny next to a bootstrap.
    const bootstrapsBefore = store.keys().length;
    const delta = await seq.readDelta(cursor, ["team:a"]);
    expect(delta.rebootstrapRequired).toBe(false);
    expect(delta.events.map((e) => e.seq)).toEqual(Array.from({ length: 16 }, (_, i) => 121 + i));
    expect(delta.headSeq).toBe(136);
    for (const e of delta.events) {
      if (e.op.op === "patch") local.set(e.op.id, e.op.fields.title as string);
    }
    // The caught-up client equals a fresh bootstrap.
    const fresh = await reader.readBootstrap("ws", ["team:a"], seq.readHotRows(["team:a"]));
    for (const r of fresh.rows) {
      expect(local.get(r.key.id)).toBe(r.row.fields.title!.kind === "scalar" ? (r.row.fields.title!.value as string) : "");
    }
    expect(store.keys().length).toBe(bootstrapsBefore);

    // The same catch-up served by a stateless Worker for an owner that only has its hot WAL.
    const hotOnlyOwner = {
      commitBatch: (e: Parameters<WorkspaceSequencer["commitBatch"]>[0]) => seq.commitBatch(e),
      readHotRows: (g: string[], m?: string) => seq.readHotRows(g, m),
      readTail: (m: string) => seq.readTail(m),
      readDelta: async (afterSeq: number, groups: string[]): Promise<ServerBatch> =>
        afterSeq < seq.manifest.flushedSeq
          ? { events: [], rejected: [], headSeq: seq.manifest.headSeq, rebootstrapRequired: true, hasMore: false }
          : seq.readDelta(afterSeq, groups),
    };
    const worker = createSyncbaseWorker<object>({
      schema,
      authenticate: async () => ({ workspaceId: "ws", userId: "alice", syncGroups: ["team:a"] }),
      getR2: () => store,
      getSequencer: () => hotOnlyOwner,
      upgradeToFanout: async () => new Response(null, { status: 500 }),
      segmentCodec: codec,
    });
    const viaWorker = (await (await worker.fetch(new Request(`https://x/sync/delta?lastSeq=${cursor}`), {})).json()) as ServerBatch;
    expect(viaWorker.rebootstrapRequired).toBe(false);
    expect(viaWorker.events.map((e) => e.seq)).toEqual(delta.events.map((e) => e.seq));
    expect(viaWorker.headSeq).toBe(136);
    const direct = await reader.readDeltaFromPacks("ws", cursor, ["team:a"]);
    expect(direct.events.map((e) => e.seq)).toEqual(Array.from({ length: 15 }, (_, i) => 121 + i));
    expect(direct.headSeq).toBe(135);

    // Repeated overwrites of five rows put more bytes in packs than in the compacted workspace.
    // Use longer edits instead of hundreds of commits to exercise the byte cutoff.
    const churn = (round: number, i: number) => `churn ${round}-${i} ${"z".repeat(1024)}`;
    for (let round = 0; round < 3; round++) {
      await seq.commitBatch(
        entry(uniqueTag("churn"), Array.from({ length: 20 }, (_, i) => patch(rid(`i-${pad(i % 5)}`), { title: churn(round, i) }))),
      );
      await seq.flushL0ToR2();
    }
    // Compaction keeps the workspace at its real size, so the comparison is honest.
    await seq.compactLeveled({ force: true });
    expect(seq.manifest.segments.length).toBeLessThan(3);
    const stale = await seq.readDelta(cursor, ["team:a"]);
    expect(stale.rebootstrapRequired).toBe(true);
    expect(stale.events).toEqual([]);
    const staleViaWorker = (await (await worker.fetch(new Request(`https://x/sync/delta?lastSeq=${cursor}`), {})).json()) as ServerBatch;
    expect(staleViaWorker.rebootstrapRequired).toBe(true);
    expect((await reader.readDeltaFromPacks("ws", cursor, ["team:a"])).rebootstrapRequired).toBe(true);
    // ...while a client that is only a little behind still catches up.
    // (WASM segments are LZ4-compressed, so this workspace is smaller than one
    // churn pack: the client is behind by one small consolidation.)
    await seq.commitBatch(entry(uniqueTag("edit"), Array.from({ length: 5 }, (_, i) => patch(rid(`i-${pad(10 + i)}`), { title: "late" }))));
    await seq.flushL0ToR2();
    const recent = await seq.readDelta(seq.manifest.flushedSeq - 5, ["team:a"]);
    expect(recent.rebootstrapRequired).toBe(false);
    expect(recent.events).toHaveLength(5);
    // The re-bootstrap gives the stale client the current state.
    const reboot = await reader.readBootstrap("ws", ["team:a"], seq.readHotRows(["team:a"]));
    expect(reboot.rows).toHaveLength(120);
    expect(reboot.rows.find((r) => r.key.id === rid("i-0004"))!.row.fields.title).toMatchObject({ value: churn(2, 19) });
  });

  test("a workspace consolidated before packs existed re-bootstraps clients behind its first pack", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const noPacks = new WorkspaceSequencer({
      workspaceId: "ws",
      schema,
      sql,
      r2: store,
      segmentCodec: codec,
      deltaPacks: false,
      flushThresholdEvents: 1_000_000,
    });
    await noPacks.commitBatch(entry(uniqueTag("m"), Array.from({ length: 10 }, (_, i) => put(rid(`i-${i}`), { title: `t${i}`, votes: i }, ["team:a"]))));
    await noPacks.flushL0ToR2();
    expect((await noPacks.readDelta(3, ["team:a"])).rebootstrapRequired).toBe(true);
    expect(store.keys().some((k) => k.includes("/packs/"))).toBe(false);

    const v2 = v2Sequencer(store, sql, { catchUpFactor: Number.POSITIVE_INFINITY });
    await v2.commitBatch(entry(uniqueTag("m"), [patch(rid("i-1"), { title: "after upgrade" })]));
    await v2.flushL0ToR2();
    await v2.commitBatch(entry(uniqueTag("m"), [patch(rid("i-2"), { title: "hot" })]));
    // Seqs 4..10 were never packed.
    expect((await v2.readDelta(3, ["team:a"])).rebootstrapRequired).toBe(true);
    expect((await v2.readDelta(9, ["team:a"])).rebootstrapRequired).toBe(true);
    // From the first pack on, deltas are served.
    const ok = await v2.readDelta(10, ["team:a"]);
    expect(ok.rebootstrapRequired).toBe(false);
    expect(ok.events.map((e) => e.seq)).toEqual([11, 12]);
  });
});
