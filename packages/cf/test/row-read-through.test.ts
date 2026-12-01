import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  type CommittedEvent,
  type MutationOp,
  type PendingMutation,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type ServerBatch,
  defineCommand,
  isRowDeleted,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type BeforeWriteHook,
  type CommitBatchEntry,
  DEDUP_MODEL,
  EdgeSegmentReader,
  type HydrationMode,
  JsonFallbackSegmentCodec,
  MemoryObjectStore,
  MemorySegmentBlockCache,
  type RangeReadableSegmentCodec,
  type RowEviction,
  RowSource,
  type SegmentMeta,
  type SqlStorageLike,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
  decodeDedupRow,
  encodeDedupRow,
  isSystemModel,
  rowKeyBounds,
} from "../src/index.ts";

function bunSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        const rows = stmt.all(...(bindings as any[])) as T[];
        return { toArray: () => rows };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      db.exec("BEGIN");
      try {
        const res = fn();
        db.exec("COMMIT");
        return res;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    },
  };
}

const schema: SchemaDescriptor = {
  models: {
    Issue: {
      name: "Issue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "votes", fieldType: "number", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        { name: "notes", fieldType: "crdt", indexed: false, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

const upvote = defineCommand<{ by: number }>({
  name: "upvote",
  model: "Issue",
  // Reads the current row, so a sequencer that has not loaded it computes a wrong total.
  apply: ({ id, current, payload }) => {
    const prev =
      current?.fields.votes?.kind === "scalar" && typeof current.fields.votes.value === "number"
        ? current.fields.votes.value
        : 0;
    return [{ op: "patch", model: "Issue", id, fields: { votes: prev + payload.by } }];
  },
});

const link = defineCommand<{ other: string }>({
  name: "link",
  model: "Issue",
  // Expands to a batch that also writes a second row the request never named.
  apply: ({ id, payload }) => [
    { op: "patch", model: "Issue", id, fields: { title: `links ${payload.other}` } },
    { op: "patch", model: "Issue", id: payload.other, fields: { title: `linked from ${id}` } },
  ],
});

const beforeWrite: BeforeWriteHook = ({ op, currentRow }) => {
  const votes = currentRow?.fields.votes;
  if (
    op.op === "patch" &&
    "title" in op.fields &&
    votes?.kind === "scalar" &&
    typeof votes.value === "number" &&
    votes.value > 40
  ) {
    return { ok: false, reason: "locked: popular issues keep their title" };
  }
  return { ok: true };
};

async function wasmCodec(blockSize = 512): Promise<RangeReadableSegmentCodec> {
  return createWasmSegmentCodec(await loadSyncbaseWasm(), { blockSize });
}

function sortRows<T extends { key: RowKey }>(rows: T[]): T[] {
  return [...rows].sort((a, b) =>
    a.key.model < b.key.model ? -1 : a.key.model > b.key.model ? 1 : a.key.id < b.key.id ? -1 : a.key.id > b.key.id ? 1 : 0,
  );
}

function scalarRow(seq: number, fields: Record<string, string | number>, syncGroups: string[] = []): RowState {
  return {
    fields: Object.fromEntries(
      Object.entries(fields).map(([k, v]) => [k, { seq, kind: "scalar" as const, value: v }]),
    ),
    deletedAt: null,
    recreatedSeq: 0,
    syncGroupsSeq: syncGroups.length > 0 ? seq : 0,
    syncGroups,
    updatedSeq: seq,
  };
}

function put(id: string, fields: Record<string, string | number>, groups: string[]): MutationOp {
  return { op: "put", model: "Issue", id, fields, syncGroups: groups };
}

// =============================================================================
// O(touched rows) wake
// =============================================================================

describe("RFC 0002 Phase 2: cold wake reads O(touched rows), not O(workspace)", () => {
  const SEGMENTS = 8;
  const ROWS_PER_SEGMENT = 1500;

  async function buildWorkspace(store: MemoryObjectStore, sql: SqlStorageLike, codec: RangeReadableSegmentCodec) {
    const writer = new WorkspaceSequencer({
      workspaceId: "ws-big",
      schema,
      sql,
      r2: store,
      segmentCodec: codec,
      hydrationMode: "read-through",
      flushThresholdEvents: 1_000_000,
      maxMutationsPerBatch: 10_000,
    });
    for (let s = 0; s < SEGMENTS; s++) {
      const mutations: PendingMutation[] = [];
      for (let i = 0; i < ROWS_PER_SEGMENT; i++) {
        const n = s * ROWS_PER_SEGMENT + i;
        mutations.push({
          localSeq: n + 1,
          clientEventId: `ev-${(n * 2654435761 >>> 0).toString(16).padStart(8, "0")}`,
          op: put(`i-${String(s).padStart(2, "0")}-${String(i).padStart(4, "0")}`, {
            title: `Issue ${n} with a reasonably long title to fill data blocks`,
            votes: n % 7,
            teamId: "eng",
          }, ["team:eng"]),
        });
      }
      const res = await writer.commitBatch({ userId: "alice", syncGroups: ["team:eng"], mutations });
      expect(res.events).toHaveLength(ROWS_PER_SEGMENT);
      await writer.flushL0ToR2();
    }
    expect(writer.manifest.segments).toHaveLength(SEGMENTS);
    return writer.manifest;
  }

  function patchBatch(ids: string[], tag: string): CommitBatchEntry {
    return {
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: ids.map((id, i) => ({
        localSeq: i + 1,
        clientEventId: `ev-${tag}-${i}-${Math.random().toString(16).slice(2, 10)}`,
        op: { op: "patch", model: "Issue", id, fields: { title: `patched ${tag}` } },
      })),
    };
  }

  test("a read-through wake downloads no segment and a commit range-reads only the blocks of its rows", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const codec = await wasmCodec(4096);
    const manifest = await buildWorkspace(store, sql, codec);
    const totalSegmentBytes = manifest.segments.reduce((n, s) => n + s.byteSize, 0);
    expect(manifest.segments.every((s) => s.minKey && s.maxKey)).toBe(true);

    // ---- Eager wake: every segment is downloaded whole. --------------------
    store.resetStats();
    const eager = new WorkspaceSequencer({
      workspaceId: "ws-big",
      schema,
      sql,
      r2: store,
      segmentCodec: await wasmCodec(4096),
      hydrationMode: "eager",
    });
    await eager.ensureInitialized();
    expect(store.fullReadCount).toBe(SEGMENTS);
    expect(store.bytesRead).toBeGreaterThanOrEqual(totalSegmentBytes);
    const eagerBytes = store.bytesRead;

    // ---- Read-through wake: nothing is read from the object store. ---------
    store.resetStats();
    const lazy = new WorkspaceSequencer({
      workspaceId: "ws-big",
      schema,
      sql,
      r2: store,
      // A fresh codec: no footer cached from the build.
      segmentCodec: await wasmCodec(4096),
      hydrationMode: "read-through",
      flushThresholdEvents: 1_000_000,
    });
    await lazy.ensureInitialized();
    expect(lazy.hydrationMode).toBe("read-through");
    expect(store.fullReadCount).toBe(0);
    expect(store.rangeReadCount).toBe(0);
    expect(lazy.loadedRowCount).toBe(0);

    // ---- Touch 3 rows in 3 different segments. -----------------------------
    const three = ["i-01-0007", "i-04-0200", "i-07-1499"];
    const res = await lazy.commitMultiUserBatch([patchBatch(three, "a")]);
    expect(res.events).toHaveLength(3);
    expect(res.rejected).toEqual([]);
    expect(store.fullReadCount).toBe(0);
    // Trailer + footer once per segment (for the Bloom filters), then one data block per row.
    expect(store.rangeReadCount).toBeLessThanOrEqual(2 * SEGMENTS + 2 * three.length);
    expect(store.rangeReadCount).toBeGreaterThanOrEqual(three.length);
    // Mostly footers (key Bloom filters, about 5 bytes per key), read once per segment.
    expect(store.bytesRead).toBeLessThan(eagerBytes / 4);
    expect(lazy.loadedRowCount).toBe(three.length);
    // The patch folded over the row's flushed state instead of creating a partial row.
    const patched = lazy.getAuthoritativeRow("Issue", "i-04-0200")!;
    expect(patched.fields.title).toMatchObject({ kind: "scalar", value: "patched a" });
    expect(patched.fields.votes).toMatchObject({ kind: "scalar", value: (4 * ROWS_PER_SEGMENT + 200) % 7 });
    expect(patched.syncGroups).toEqual(["team:eng"]);

    // ---- The same rows again: nothing more to read. ------------------------
    const afterFirst = store.rangeReadCount;
    const bytesAfterFirst = store.bytesRead;
    await lazy.commitMultiUserBatch([patchBatch(three, "b")]);
    expect(store.rangeReadCount).toBe(afterFirst);

    // ---- 30 more rows: reads grow with touched rows, footers are cached. ---
    const thirty = Array.from({ length: 30 }, (_, i) => `i-${String(i % SEGMENTS).padStart(2, "0")}-${String(10 + i * 11).padStart(4, "0")}`);
    await lazy.commitMultiUserBatch([patchBatch(thirty, "c")]);
    expect(store.rangeReadCount - afterFirst).toBeLessThanOrEqual(thirty.length + 2);
    expect(store.fullReadCount).toBe(0);
    expect(lazy.loadedRowCount).toBe(33);
    // With footers cached, 30 rows cost 30 data blocks: a sliver of the workspace.
    expect(store.bytesRead - bytesAfterFirst).toBeLessThan(eagerBytes / 20);

    // ---- Fields the patches left alone match the fully hydrated sequencer. --
    for (const id of [...three, ...thirty]) {
      const a = eager.getAuthoritativeRow("Issue", id)!;
      const b = lazy.getAuthoritativeRow("Issue", id)!;
      expect(b.fields.votes).toEqual(a.fields.votes);
      expect(b.fields.teamId).toEqual(a.fields.teamId);
      expect(b.syncGroups).toEqual(a.syncGroups);
      expect(b.fields.title).not.toEqual(a.fields.title);
    }

    // ---- A cold row is null for the sync accessor and loads on demand. -----
    expect(lazy.getAuthoritativeRow("Issue", "i-05-0123")).toBeNull();
    const cold = await lazy.loadAuthoritativeRow("Issue", "i-05-0123");
    expect(cold?.fields.teamId).toMatchObject({ value: "eng" });
    expect(await lazy.loadAuthoritativeRow("Issue", "never-existed")).toBeNull();
  });

  test("a shared block cache makes the next cold wake read nothing for the same rows", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    await buildWorkspace(store, sql, await wasmCodec());
    const blockCache = new MemorySegmentBlockCache(64 * 1024 * 1024);
    const ids = ["i-00-0001", "i-03-0150", "i-06-0300"];

    const wake = async () => {
      const seq = new WorkspaceSequencer({
        workspaceId: "ws-big",
        schema,
        sql,
        r2: store,
        segmentCodec: await wasmCodec(),
        hydrationMode: "read-through",
        blockCache,
        flushThresholdEvents: 1_000_000,
      });
      for (const id of ids) expect(await seq.loadAuthoritativeRow("Issue", id)).not.toBeNull();
      return seq;
    };

    store.resetStats();
    await wake();
    const firstWakeReads = store.rangeReadCount;
    expect(firstWakeReads).toBeGreaterThan(0);
    expect(blockCache.size).toBeGreaterThan(0);

    // A new process with an empty footer cache, but the same block cache (local disk on multi-node).
    store.resetStats();
    await wake();
    expect(store.rangeReadCount).toBe(0);
    expect(store.fullReadCount).toBe(0);
    expect(blockCache.hits).toBeGreaterThan(0);
  });

  test("flushed rows are evicted from memory beyond maxLoadedRows and reload correctly", async () => {
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    await buildWorkspace(store, sql, await wasmCodec());
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-big",
      schema,
      sql,
      r2: store,
      segmentCodec: await wasmCodec(),
      hydrationMode: "read-through",
      maxLoadedRows: 10,
      rowCacheSize: 4,
      commands: [upvote],
      flushThresholdEvents: 1_000_000,
    });
    const ids = Array.from({ length: 40 }, (_, i) => `i-02-${String(i * 5).padStart(4, "0")}`);
    const upvoteAll = (round: number): CommitBatchEntry => ({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: ids.map((id, i) => ({
        localSeq: i + 1,
        clientEventId: `up-${round}-${i}`,
        op: { op: "command", name: "upvote", model: "Issue", id, payload: { by: 10 } } as MutationOp,
      })),
    });
    for (let round = 1; round <= 3; round++) {
      const res = await seq.commitMultiUserBatch([upvoteAll(round)]);
      expect(res.events).toHaveLength(ids.length);
      await seq.flushL0ToR2();
      // Everything is flushed, so memory is back under the cap.
      expect(seq.loadedRowCount).toBeLessThanOrEqual(10);
    }
    // Each upvote read the row's true total, also after the row was evicted and reloaded.
    for (const [i, id] of ids.entries()) {
      const row = await seq.loadAuthoritativeRow("Issue", id);
      const base = (2 * ROWS_PER_SEGMENT + i * 5) % 7;
      expect(row!.fields.votes).toMatchObject({ kind: "scalar", value: base + 30 });
      expect(row!.fields.title?.kind).toBe("scalar");
    }
  });
});

// =============================================================================
// RowSource
// =============================================================================

describe("RowSource point lookups", () => {
  async function setup() {
    const codec = await wasmCodec(256);
    const store = new MemoryObjectStore();
    const segments: SegmentMeta[] = [];
    const segmentKey = (id: string) => `ws/segments/${id}.sbseg`;
    const addSegment = async (id: string, level: number, rows: Array<{ key: RowKey; row: RowState }>) => {
      const bytes = codec.buildSegment(schema, rows, id, level, 1);
      await store.put(segmentKey(id), bytes);
      segments.push({
        id,
        level,
        minSeq: Math.min(...rows.map((r) => r.row.updatedSeq)),
        maxSeq: Math.max(...rows.map((r) => r.row.updatedSeq)),
        byteSize: bytes.byteLength,
        rowCount: rows.length,
        syncGroups: [],
        ...(rowKeyBounds(rows) ?? {}),
      });
    };
    const issue = (id: string): RowKey => ({ model: "Issue", id });
    return { codec, store, segments, segmentKey, addSegment, issue };
  }

  test("returns raw rows including tombstones, merged across overlapping segments", async () => {
    const { codec, store, segments, segmentKey, addSegment, issue } = await setup();
    // Old compacted segment: 200 live rows.
    await addSegment(
      "l1",
      1,
      Array.from({ length: 200 }, (_, i) => ({
        key: issue(`r${String(i).padStart(3, "0")}`),
        row: scalarRow(i + 1, { title: `t${i}`, votes: i }),
      })),
    );
    // Newer L0: a tombstone for r010 and a newer title for r020 (votes untouched).
    const tombstone: RowState = { ...scalarRow(11, { title: "t10", votes: 10 }), deletedAt: 300, updatedSeq: 300 };
    await addSegment("l0-a", 0, [
      { key: issue("r010"), row: tombstone },
      { key: issue("r020"), row: { ...scalarRow(301, { title: "newer" }), updatedSeq: 301 } },
    ]);

    // The codec lookup itself does not filter tombstones (queryIndexRange does).
    const raw = await codec.getRawRowsRange!(store, segmentKey("l0-a"), [issue("r010"), issue("zzz")]);
    expect(raw).toHaveLength(1);
    expect(raw[0]!.row.deletedAt).toBe(300);
    expect(isRowDeleted(raw[0]!.row)).toBe(true);
    expect(await codec.queryIndexRange(store, segmentKey("l0-a"), "Issue", "id", "r010")).toEqual([]);
    expect(await codec.readSegmentKeyBounds!(store, segmentKey("l0-a"))).toEqual({
      minKey: issue("r010"),
      maxKey: issue("r020"),
    });

    const source = new RowSource({ store, codec, segments: () => segments, segmentKey });
    const deleted = await source.getRawRow("Issue", "r010");
    expect(deleted).not.toBeNull();
    expect(isRowDeleted(deleted!)).toBe(true);

    const merged = await source.getRawRow("Issue", "r020");
    expect(merged!.fields.title).toMatchObject({ seq: 301, value: "newer" });
    expect(merged!.fields.votes).toMatchObject({ seq: 21, value: 20 });
    expect(merged!.updatedSeq).toBe(301);

    expect(await source.getRawRow("Issue", "r150")).toMatchObject({ updatedSeq: 151 });
    expect(await source.getRawRow("Issue", "nope")).toBeNull();
    expect(await source.getRawRow("Other", "r150")).toBeNull();
  });

  test("prefetchRows batches one lookup per segment in parallel; the LRU then answers", async () => {
    const { codec, store, segments, segmentKey, addSegment, issue } = await setup();
    for (let s = 0; s < 4; s++) {
      await addSegment(
        `l0-${s}`,
        0,
        Array.from({ length: 150 }, (_, i) => ({
          key: issue(`s${s}-${String(i).padStart(3, "0")}`),
          row: scalarRow(s * 1000 + i + 1, { title: `t${s}-${i}`, votes: i }),
        })),
      );
    }
    const source = new RowSource({ store, codec, segments: () => segments, segmentKey, maxCachedRows: 100 });
    const keys = [0, 1, 2, 3].flatMap((s) => [3, 77, 149].map((i) => issue(`s${s}-${String(i).padStart(3, "0")}`)));

    let inFlight = 0;
    let maxInFlight = 0;
    const realGet = store.get.bind(store);
    (store as any).get = async (key: string, opts?: any) => {
      inFlight++;
      maxInFlight = Math.max(maxInFlight, inFlight);
      await new Promise((r) => setTimeout(r, 1));
      try {
        return await realGet(key, opts);
      } finally {
        inFlight--;
      }
    };

    store.resetStats();
    await source.prefetchRows(keys);
    // Key ranges are disjoint, so each key is looked up in exactly one segment.
    expect(source.stats.segmentLookups).toBe(4);
    expect(maxInFlight).toBeGreaterThanOrEqual(4);
    // 4 x (trailer + footer) + at most one block per key.
    expect(store.rangeReadCount).toBeLessThanOrEqual(8 + keys.length);
    expect(store.fullReadCount).toBe(0);

    const reads = store.rangeReadCount;
    const rows = await source.getRawRows(keys);
    expect(rows.size).toBe(keys.length);
    expect(rows.get("Issue\x1fs2-077")!.fields.title).toMatchObject({ value: "t2-77" });
    expect(store.rangeReadCount).toBe(reads);
    expect(source.stats.rowCacheHits).toBe(keys.length);
  });

  test("hot overlay wins over segments until it is flushed; committed rows leave the LRU", async () => {
    const { codec, store, segments, segmentKey, addSegment, issue } = await setup();
    await addSegment("l1", 1, [{ key: issue("a"), row: scalarRow(1, { title: "old", votes: 1 }) }]);
    const source = new RowSource({ store, codec, segments: () => segments, segmentKey });
    expect((await source.getRawRow("Issue", "a"))!.fields.title).toMatchObject({ value: "old" });

    const ev: CommittedEvent = {
      seq: 2,
      clientEventId: "c-2",
      coalescedClientEventIds: ["c-2", "c-2b"],
      op: { op: "patch", model: "Issue", id: "a", fields: { title: "hot" } },
    };
    const hot: RowState = { ...scalarRow(1, { title: "old", votes: 1 }), updatedSeq: 2 };
    hot.fields.title = { seq: 2, kind: "scalar", value: "hot" };
    source.recordCommittedBatch([ev], [{ key: issue("a"), row: hot }]);
    expect((await source.getRawRow("Issue", "a"))!.fields.title).toMatchObject({ value: "hot" });
    expect(source.overlayRowCount).toBe(1);
    expect(await source.hasClientEventId("c-2")).toBe(true);
    expect(await source.hasClientEventId("c-2b")).toBe(true);
    expect(await source.hasClientEventId("c-3")).toBe(false);

    // Consolidation writes the row and its dedup rows, then the overlay is dropped.
    await addSegment("l0", 0, [
      { key: issue("a"), row: hot },
      encodeDedupRow("c-2", 2, 1700000000000),
      encodeDedupRow("c-2b", 2, 1700000000000),
    ]);
    source.markFlushed(2);
    expect(source.overlayRowCount).toBe(0);
    expect(source.hotDedupSize).toBe(0);
    expect((await source.getRawRow("Issue", "a"))!.fields.title).toMatchObject({ value: "hot" });
    expect(await source.lookupClientEventSeq("c-2b")).toBe(2);
    expect(await source.hasClientEventIds(["c-2", "c-2b"])).toBe(true);
    expect(await source.hasClientEventIds(["c-2", "c-3"])).toBe(false);

    // Without overlay rows, a commit still invalidates the cached segment state.
    const cold = new RowSource({ store, codec, segments: () => segments, segmentKey });
    await cold.getRawRow("Issue", "a");
    expect(cold.cachedRowCount).toBe(1);
    cold.recordCommittedBatch([{ ...ev, seq: 3, clientEventId: "c-4", coalescedClientEventIds: undefined }]);
    expect(cold.cachedRowCount).toBe(0);
    expect(cold.hasHotClientEventId("c-4")).toBe(true);
  });

  test("an unseen key costs no data block read (key Bloom filter), also inside the key range", async () => {
    const { codec, store, segments, segmentKey, addSegment, issue } = await setup();
    await addSegment(
      "l0",
      0,
      Array.from({ length: 500 }, (_, i) => ({
        key: issue(`k${String(i * 2).padStart(5, "0")}`),
        row: scalarRow(i + 1, { title: `t${i}`, votes: i }),
      })),
    );
    const source = new RowSource({ store, codec, segments: () => segments, segmentKey, maxCachedRows: 0 });
    await source.getRawRow("Issue", "k00000"); // loads trailer + footer + one block
    const warm = store.rangeReadCount;
    expect(warm).toBe(3);

    // 300 absent keys that sort between existing ones.
    let found = 0;
    for (let i = 0; i < 300; i++) {
      if (await source.getRawRow("Issue", `k${String(i * 2 + 1).padStart(5, "0")}`)) found++;
    }
    expect(found).toBe(0);
    // False positives are ~2^-16 per probe; allow one stray block read.
    expect(store.rangeReadCount - warm).toBeLessThanOrEqual(1);

    // No false negatives: every stored key is found.
    const all = await source.getRawRows(
      Array.from({ length: 500 }, (_, i) => issue(`k${String(i * 2).padStart(5, "0")}`)),
    );
    expect(all.size).toBe(500);
  });

  test("a segment deleted by compaction triggers one manifest reload and a retry", async () => {
    const { codec, store, segments, segmentKey, addSegment, issue } = await setup();
    await addSegment("l0-a", 0, [{ key: issue("a"), row: scalarRow(1, { title: "a1", votes: 1 }) }]);
    await addSegment("l0-b", 0, [{ key: issue("a"), row: scalarRow(2, { votes: 2 }) }]);
    const stale = [...segments];
    // Compaction: both merged into l1, inputs deleted.
    segments.length = 0;
    const merged = scalarRow(1, { title: "a1", votes: 1 });
    merged.fields.votes = { seq: 2, kind: "scalar", value: 2 };
    merged.updatedSeq = 2;
    await addSegment("l1", 1, [{ key: issue("a"), row: merged }]);
    await store.delete([segmentKey("l0-a"), segmentKey("l0-b")]);

    let current = stale;
    let reloads = 0;
    const source = new RowSource({
      store,
      codec,
      segments: () => current,
      segmentKey,
      onSegmentMissing: () => {
        reloads++;
        current = segments;
      },
    });
    const row = await source.getRawRow("Issue", "a");
    expect(reloads).toBe(1);
    expect(row!.fields.votes).toMatchObject({ seq: 2, value: 2 });
    expect(row!.fields.title).toMatchObject({ value: "a1" });
  });

  test("codecs without range reads and segments of an older schema version are read whole, once", async () => {
    const store = new MemoryObjectStore();
    const rows = Array.from({ length: 20 }, (_, i) => ({
      key: { model: "Issue", id: `j${i}` },
      row: scalarRow(i + 1, { title: `t${i}`, votes: i }),
    }));
    await store.put("ws/segments/j.sbseg", JsonFallbackSegmentCodec.buildSegment(schema, rows, "j", 0));
    const meta: SegmentMeta = { id: "j", level: 0, minSeq: 1, maxSeq: 20, byteSize: 0, rowCount: 20, syncGroups: [] };
    const source = new RowSource({
      store,
      codec: JsonFallbackSegmentCodec,
      segments: () => [meta],
      segmentKey: (id) => `ws/segments/${id}.sbseg`,
      maxCachedRows: 0,
    });
    expect((await source.getRawRow("Issue", "j7"))!.fields.votes).toMatchObject({ value: 7 });
    expect(await source.getRawRow("Issue", "j99")).toBeNull();
    await source.getRawRows(rows.map((r) => r.key));
    expect(store.fullReadCount).toBe(1);

    // Older schema version: rows are migrated (here: a model rename) before lookup.
    const codec = await wasmCodec();
    const old = [{ key: { model: "Ticket", id: "x1" }, row: scalarRow(1, { title: "legacy", votes: 3 }) }];
    await store.put("ws/segments/old.sbseg", codec.buildSegment(schema, old, "old", 0, 1));
    const oldMeta: SegmentMeta = { id: "old", level: 0, minSeq: 1, maxSeq: 1, byteSize: 0, rowCount: 1, syncGroups: [], schemaVersion: 1 };
    const migrating = new RowSource({
      store,
      codec,
      segments: () => [oldMeta],
      segmentKey: (id) => `ws/segments/${id}.sbseg`,
      schemaVersion: 2,
      migrateRows: (rs, from) => {
        expect(from).toBe(1);
        return rs.map((r) => ({ key: { model: "Issue", id: r.key.id }, row: r.row }));
      },
    });
    expect((await migrating.getRawRow("Issue", "x1"))!.fields.title).toMatchObject({ value: "legacy" });
    expect(migrating.stats.fullSegmentReads).toBe(1);
  });

  test("dedup rows encode and decode", () => {
    const item = encodeDedupRow("client-ev-1", 42, 1700000000000);
    expect(item.key).toEqual({ model: DEDUP_MODEL, id: "client-ev-1" });
    expect(item.row.syncGroups).toEqual([]);
    expect(item.row.updatedSeq).toBe(42);
    expect(decodeDedupRow(item)).toEqual({ clientEventId: "client-ev-1", seq: 42, createdAt: 1700000000000 });
    expect(decodeDedupRow({ key: { model: "Issue", id: "x" }, row: item.row })).toBeNull();
    expect(isSystemModel(DEDUP_MODEL)).toBe(true);
    expect(isSystemModel("Issue")).toBe(false);
  });
});

// =============================================================================
// Differential equivalence: read-through vs eager
// =============================================================================

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

type Step =
  | { kind: "commit"; entries: CommitBatchEntry[] }
  | { kind: "flush" }
  | { kind: "restart" }
  | { kind: "compact" }
  | { kind: "read"; groups: string[]; afterSeqBack: number };

const TEAMS = ["team:a", "team:b", "team:c"];
const USERS: Array<{ userId: string; syncGroups: string[] }> = [
  { userId: "ann", syncGroups: ["team:a", "team:b", "team:c"] },
  { userId: "bob", syncGroups: ["team:a"] },
  { userId: "cy", syncGroups: ["team:b", "team:c"] },
  { userId: "dee", syncGroups: [] },
];
const IDS = Array.from({ length: 28 }, (_, i) => `iss-${String(i).padStart(2, "0")}`);

function generateScript(seed: number, steps: number): Step[] {
  const rnd = mulberry32(seed);
  const pick = <T,>(xs: readonly T[]): T => xs[Math.floor(rnd() * xs.length)]!;
  const sent: Array<{ user: (typeof USERS)[number]; mutation: PendingMutation }> = [];
  let nextEvent = 1;
  let localSeq = 1;

  const randomOp = (): MutationOp => {
    const id = pick(IDS);
    const r = rnd();
    if (r < 0.26) {
      const team = pick(TEAMS);
      // A put on a deleted row resurrects it.
      return put(id, { title: `put ${nextEvent}`, votes: Math.floor(rnd() * 60), teamId: team.slice(5) }, [team]);
    }
    if (r < 0.46) {
      const fields: Record<string, string | number> = rnd() < 0.5 ? { title: `patch ${nextEvent}` } : { votes: Math.floor(rnd() * 60) };
      // Sometimes a patch moves the row to another sync group (evictions).
      const move = rnd() < 0.3;
      return { op: "patch", model: "Issue", id, fields, ...(move ? { syncGroups: [pick(TEAMS)] } : {}) };
    }
    if (r < 0.58) return { op: "delete", model: "Issue", id };
    if (r < 0.72) {
      const update = new Uint8Array(1 + Math.floor(rnd() * 12)).map(() => Math.floor(rnd() * 256));
      return { op: "crdtUpdate", model: "Issue", id, field: "notes", update };
    }
    if (r < 0.86) return { op: "command", name: "upvote", model: "Issue", id, payload: { by: 1 + Math.floor(rnd() * 5) } };
    if (r < 0.93) return { op: "command", name: "link", model: "Issue", id, payload: { other: pick(IDS) } };
    return {
      op: "batch",
      model: "Issue",
      id,
      ops: [
        { op: "patch", model: "Issue", id, fields: { title: `batch ${nextEvent}` } },
        { op: "crdtUpdate", model: "Issue", id, field: "notes", update: new Uint8Array([nextEvent & 255, 7]) },
      ],
    };
  };

  const script: Step[] = [];
  for (let s = 0; s < steps; s++) {
    const r = rnd();
    if (r < 0.74 || s < 6) {
      const entries: CommitBatchEntry[] = [];
      const users = 1 + Math.floor(rnd() * 2);
      for (let u = 0; u < users; u++) {
        const user = pick(USERS);
        const mutations: PendingMutation[] = [];
        const count = 1 + Math.floor(rnd() * 4);
        for (let m = 0; m < count; m++) {
          if (sent.length > 0 && rnd() < 0.16) {
            // Client retry of an event sent any time before (possibly flushed, compacted and restarted since).
            const old = pick(sent);
            if (old.user === user) {
              mutations.push(old.mutation);
              continue;
            }
          }
          const clientEventId = `s${seed}-e${nextEvent++}`;
          const mutation: PendingMutation = {
            localSeq: localSeq++,
            clientEventId,
            op: randomOp(),
            ...(rnd() < 0.08 ? { coalescedClientEventIds: [`${clientEventId}-co1`, `${clientEventId}-co2`] } : {}),
          };
          mutations.push(mutation);
          sent.push({ user, mutation });
          if (mutation.coalescedClientEventIds && rnd() < 0.5) {
            // A later retry may carry only one of the coalesced ids.
            sent.push({ user, mutation: { ...mutation, clientEventId: `${clientEventId}-co1`, coalescedClientEventIds: undefined } });
          }
        }
        entries.push({ userId: user.userId, syncGroups: user.syncGroups, mutations });
      }
      script.push({ kind: "commit", entries });
    } else if (r < 0.85) {
      script.push({ kind: "flush" });
    } else if (r < 0.91) {
      script.push({ kind: "restart" });
    } else if (r < 0.94) {
      script.push({ kind: "compact" });
    } else {
      script.push({ kind: "read", groups: pick(USERS).syncGroups, afterSeqBack: Math.floor(rnd() * 12) });
    }
  }
  return script;
}

interface Harness {
  mode: HydrationMode;
  store: MemoryObjectStore;
  sql: SqlStorageLike;
  codec: RangeReadableSegmentCodec;
  seq: WorkspaceSequencer;
  broadcasts: Array<{ batch: ServerBatch; hashes: Record<number, number[]>; evictions?: Record<number, RowEviction[]> }>;
  open(): Promise<void>;
}

async function makeHarness(mode: HydrationMode, workspaceId: string): Promise<Harness> {
  const h: Harness = {
    mode,
    store: new MemoryObjectStore(),
    sql: bunSqlite(),
    codec: await wasmCodec(256),
    seq: undefined as unknown as WorkspaceSequencer,
    broadcasts: [],
    async open() {
      // A new codec per wake: no footer survives the "restart".
      h.codec = await wasmCodec(256);
      h.seq = new WorkspaceSequencer({
        workspaceId,
        schema,
        sql: h.sql,
        r2: h.store,
        segmentCodec: h.codec,
        hydrationMode: mode,
        commands: [upvote, link],
        beforeWrite,
        flushThresholdEvents: 1_000_000,
        // Tiny caps so rows are evicted and reloaded constantly.
        maxLoadedRows: 6,
        rowCacheSize: 3,
        fanoutTargets: [
          {
            broadcastDelta: async (batch, hashes, evictions) => {
              h.broadcasts.push({ batch, hashes, evictions });
            },
          },
        ],
      });
      await h.seq.ensureInitialized();
    },
  };
  await h.open();
  return h;
}

async function bootstrapOf(h: Harness, workspaceId: string, groups: string[]) {
  const reader = new EdgeSegmentReader(h.store, h.codec);
  const boot = await reader.readBootstrap(workspaceId, groups, h.seq.readHotRows(groups));
  return { rows: sortRows(boot.rows), headSeq: boot.headSeq };
}

describe("RFC 0002 Phase 2: read-through and eager sequencers are equivalent", () => {
  for (const seed of [1, 7, 42, 2026, 90210]) {
    test(`random puts, patches, deletes, resurrections, CRDT updates, commands, evictions and retries (seed ${seed})`, async () => {
      const ws = `ws-diff-${seed}`;
      const eager = await makeHarness("eager", ws);
      const lazy = await makeHarness("read-through", ws);
      expect(eager.seq.hydrationMode).toBe("eager");
      expect(lazy.seq.hydrationMode).toBe("read-through");
      const script = generateScript(seed, 260);

      const seen = { committed: 0, rejected: 0, acked: 0, evictions: 0, restarts: 0, compactions: 0, resurrections: 0 };
      for (const [i, step] of script.entries()) {
        const at = `seed ${seed} step ${i} (${step.kind})`;
        if (step.kind === "commit") {
          const a = await eager.seq.commitMultiUserBatch(step.entries);
          const b = await lazy.seq.commitMultiUserBatch(step.entries);
          expect(b, at).toEqual(a);
          seen.committed += a.events.length;
          seen.rejected += a.rejected.length;
          seen.acked += a.ackedClientEventIds?.length ?? 0;
        } else if (step.kind === "flush") {
          const a = await eager.seq.flushL0ToR2();
          const b = await lazy.seq.flushL0ToR2();
          expect(b === null, at).toBe(a === null);
          if (a && b) {
            expect({ ...b, byteSize: 0, rowCount: 0, minKey: null, maxKey: null }, at).toEqual({
              ...a,
              byteSize: 0,
              rowCount: 0,
              minKey: null,
              maxKey: null,
            });
          }
        } else if (step.kind === "restart") {
          await eager.open();
          await lazy.open();
          seen.restarts++;
        } else if (step.kind === "compact") {
          for (const h of [eager, lazy]) {
            await h.seq.flushL0ToR2();
            await compactWorkspaceR2({ workspaceId: ws, schema, r2: h.store, sequencer: h.seq, codec: h.codec });
          }
          seen.compactions++;
        } else {
          const afterSeq = Math.max(0, eager.seq.manifest.headSeq - step.afterSeqBack);
          expect(await lazy.seq.readDelta(afterSeq, step.groups), at).toEqual(
            await eager.seq.readDelta(afterSeq, step.groups),
          );
          expect(await bootstrapOf(lazy, ws, step.groups), at).toEqual(await bootstrapOf(eager, ws, step.groups));
        }
        expect(lazy.seq.manifest.headSeq, at).toBe(eager.seq.manifest.headSeq);
        expect(lazy.seq.walSize, at).toBe(eager.seq.walSize);
      }

      // Everything pushed to fan-out is identical: events, subscription hashes, evictions.
      expect(lazy.broadcasts).toEqual(eager.broadcasts);
      for (const b of eager.broadcasts) {
        seen.evictions += Object.keys(b.evictions ?? {}).length;
        for (const ev of b.batch.events) if (ev.op.op === "put") seen.resurrections++;
      }

      // Final state: every row, tombstones included, after consolidating both to one segment.
      for (const h of [eager, lazy]) {
        await h.seq.flushL0ToR2();
        await compactWorkspaceR2({ workspaceId: ws, schema, r2: h.store, sequencer: h.seq, codec: h.codec });
      }
      const finalRows = async (h: Harness) => {
        const all: Array<{ key: RowKey; row: RowState }> = [];
        for (const seg of h.seq.manifest.segments) {
          const obj = await h.store.get(h.seq.segmentR2Key(seg.id));
          all.push(...h.codec.readRows(new Uint8Array(await obj!.arrayBuffer())));
        }
        return all;
      };
      const eagerRows = await finalRows(eager);
      const lazyRows = await finalRows(lazy);
      expect(eagerRows.some((r) => isSystemModel(r.key.model))).toBe(false);
      expect(sortRows(lazyRows.filter((r) => !isSystemModel(r.key.model)))).toEqual(sortRows(eagerRows));
      expect(eagerRows.some((r) => isRowDeleted(r.row))).toBe(true);

      for (const id of IDS) {
        expect(await lazy.seq.loadAuthoritativeRow("Issue", id), id).toEqual(eager.seq.getAuthoritativeRow("Issue", id));
      }
      for (const user of USERS) {
        expect(await bootstrapOf(lazy, ws, user.syncGroups)).toEqual(await bootstrapOf(eager, ws, user.syncGroups));
      }

      // The script really exercised what the test name claims.
      expect(seen.committed).toBeGreaterThan(150);
      expect(seen.rejected).toBeGreaterThan(10);
      expect(seen.acked).toBeGreaterThan(5);
      expect(seen.evictions).toBeGreaterThan(3);
      expect(seen.restarts).toBeGreaterThan(3);
      expect(seen.compactions).toBeGreaterThan(1);
      expect(seen.resurrections).toBeGreaterThan(10);
      // The read-through side never hydrated the workspace.
      expect(lazy.store.fullReadCount).toBeLessThan(eager.store.fullReadCount);
    });
  }
});

// =============================================================================
// __sb_dedup
// =============================================================================

describe("RFC 0002 Phase 2: __sb_dedup system rows", () => {
  const count = (sql: SqlStorageLike, table: string) =>
    sql.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table}`).toArray()[0]!.n;

  async function openSeq(
    mode: HydrationMode,
    sql: SqlStorageLike,
    store: MemoryObjectStore,
    extra: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {},
  ) {
    const codec = await wasmCodec();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-dedup",
      schema,
      sql,
      r2: store,
      segmentCodec: codec,
      hydrationMode: mode,
      commands: [upvote],
      flushThresholdEvents: 1_000_000,
      ...extra,
    });
    await seq.ensureInitialized();
    return { seq, codec };
  }

  const firstBatch = (): CommitBatchEntry => ({
    userId: "ann",
    syncGroups: ["team:a"],
    mutations: [
      { localSeq: 1, clientEventId: "c-1", op: put("i1", { title: "one", votes: 1, teamId: "a" }, ["team:a"]) },
      { localSeq: 2, clientEventId: "c-2", op: { op: "command", name: "upvote", model: "Issue", id: "i1", payload: { by: 5 } } },
      {
        localSeq: 3,
        clientEventId: "c-3",
        coalescedClientEventIds: ["c-3", "c-3b", "c-3c"],
        op: { op: "patch", model: "Issue", id: "i1", fields: { title: "three" } },
      },
    ],
  });

  test("a retry after flush, WAL trim and cold restart is acknowledged, not committed twice", async () => {
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    let { seq } = await openSeq("read-through", sql, store);
    const first = await seq.commitMultiUserBatch([firstBatch()]);
    expect(first.events.map((e) => e.seq)).toEqual([1, 2, 3]);
    expect(count(sql, "sb_dedup")).toBe(5);

    const meta = await seq.flushL0ToR2();
    // Consolidation trims WAL and dedup table: the ids now live in the segment.
    expect(count(sql, "sb_wal")).toBe(0);
    expect(count(sql, "sb_dedup")).toBe(0);
    const { codec } = await openSeq("eager", bunSqlite(), new MemoryObjectStore());
    const segObj = await store.get(seq.segmentR2Key(meta!.id));
    const segRows = codec.readRows(new Uint8Array(await segObj!.arrayBuffer()));
    const dedupRows = segRows.filter((r) => r.key.model === DEDUP_MODEL).map((r) => decodeDedupRow(r)!);
    expect(dedupRows.map((d) => [d.clientEventId, d.seq])).toEqual([
      ["c-1", 1],
      ["c-2", 2],
      ["c-3", 3],
      ["c-3b", 3],
      ["c-3c", 3],
    ]);
    expect(dedupRows.every((d) => d.createdAt > 1_600_000_000_000)).toBe(true);
    // The user-visible row count in the manifest still covers the segment.
    expect(meta!.rowCount).toBe(6);
    expect(meta!.maxKey).toEqual({ model: DEDUP_MODEL, id: "c-3c" });

    // ---- Cold restart: nothing in SQLite remembers the ids. ----------------
    ({ seq } = await openSeq("read-through", sql, store));
    store.resetStats();
    const retry = await seq.commitMultiUserBatch([firstBatch()]);
    expect(retry.events).toEqual([]);
    expect(retry.rejected).toEqual([]);
    expect(retry.ackedClientEventIds).toEqual(["c-1", "c-2", "c-3", "c-3b", "c-3c"]);
    expect(retry.headSeq).toBe(3);
    expect(store.fullReadCount).toBe(0);
    // The upvote was not applied a second time.
    expect((await seq.loadAuthoritativeRow("Issue", "i1"))!.fields.votes).toMatchObject({ value: 6 });

    // A retry carrying only a coalesced id is acknowledged too.
    const coalescedRetry = await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [{ localSeq: 9, clientEventId: "c-3b", op: { op: "patch", model: "Issue", id: "i1", fields: { title: "three" } } }],
    });
    expect(coalescedRetry.events).toEqual([]);
    expect(coalescedRetry.ackedClientEventIds).toEqual(["c-3b"]);

    // A new id commits, and a mixed batch only commits the new one.
    const mixed = await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [
        firstBatch().mutations[1]!,
        { localSeq: 10, clientEventId: "c-4", op: { op: "command", name: "upvote", model: "Issue", id: "i1", payload: { by: 1 } } },
      ],
    });
    expect(mixed.events.map((e) => [e.seq, e.clientEventId])).toEqual([[4, "c-4"]]);
    expect(mixed.ackedClientEventIds).toEqual(["c-2"]);
    expect((await seq.loadAuthoritativeRow("Issue", "i1"))!.fields.votes).toMatchObject({ value: 7 });

    // ---- Survives a second flush, compaction and another restart. ----------
    await seq.flushL0ToR2();
    const { codec: c2 } = await openSeq("eager", bunSqlite(), new MemoryObjectStore());
    await compactWorkspaceR2({ workspaceId: "ws-dedup", schema, r2: store, sequencer: seq, codec: c2 });
    expect(seq.manifest.segments).toHaveLength(1);
    ({ seq } = await openSeq("read-through", sql, store));
    const afterCompaction = await seq.commitMultiUserBatch([firstBatch()]);
    expect(afterCompaction.events).toEqual([]);
    expect(afterCompaction.ackedClientEventIds).toHaveLength(5);
    expect(seq.manifest.headSeq).toBe(4);
  });

  test("an eager sequencer without dedup rows would commit the retry twice only if sb_dedup were trimmed (control)", async () => {
    // Control: eager mode keeps sb_dedup forever, which is what read-through replaces.
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    let { seq } = await openSeq("eager", sql, store);
    await seq.commitMultiUserBatch([firstBatch()]);
    await seq.flushL0ToR2();
    expect(count(sql, "sb_dedup")).toBe(5);
    // Simulate what an unbounded table must never do: lose the ids.
    sql.exec("DELETE FROM sb_dedup");
    ({ seq } = await openSeq("eager", sql, store));
    const retry = await seq.commitMultiUserBatch([firstBatch()]);
    expect(retry.events.length).toBe(3); // duplicated: this is the failure __sb_dedup prevents
  });

  test("an eager sequencer waking on read-through segments restores dedup from them", async () => {
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    const { seq: writer } = await openSeq("read-through", sql, store);
    await writer.commitMultiUserBatch([firstBatch()]);
    await writer.flushL0ToR2();
    expect(count(sql, "sb_dedup")).toBe(0);

    const { seq: eager } = await openSeq("eager", sql, store);
    const retry = await eager.commitMultiUserBatch([firstBatch()]);
    expect(retry.events).toEqual([]);
    expect(retry.ackedClientEventIds).toHaveLength(5);
    expect(eager.readHotRows(["team:a"]).some((r) => isSystemModel(r.key.model))).toBe(false);
    expect(eager.getAuthoritativeRow(DEDUP_MODEL, "c-1")).toBeNull();
  });

  test("switching an existing eager workspace to read-through moves sb_dedup into segments", async () => {
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    const { seq: eager } = await openSeq("eager", sql, store);
    await eager.commitMultiUserBatch([firstBatch()]);
    await eager.flushL0ToR2();
    expect(count(sql, "sb_dedup")).toBe(5);

    let { seq } = await openSeq("read-through", sql, store);
    // Still deduped from the table before anything is flushed.
    expect((await seq.commitMultiUserBatch([firstBatch()])).events).toEqual([]);
    await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [{ localSeq: 5, clientEventId: "c-9", op: { op: "patch", model: "Issue", id: "i1", fields: { votes: 9 } } }],
    });
    await seq.flushL0ToR2();
    expect(count(sql, "sb_dedup")).toBe(0);
    ({ seq } = await openSeq("read-through", sql, store));
    const retry = await seq.commitMultiUserBatch([firstBatch()]);
    expect(retry.events).toEqual([]);
    expect(retry.ackedClientEventIds).toHaveLength(5);
  });

  test("dedup rows never reach bootstrap, partial, query, delta, hot rows, or client writes", async () => {
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    let { seq, codec } = await openSeq("read-through", sql, store);
    await seq.commitMultiUserBatch([firstBatch()]);
    await seq.flushL0ToR2();
    // Some hot (unflushed) state as well.
    await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [{ localSeq: 4, clientEventId: "c-hot", op: put("i2", { title: "two", votes: 2, teamId: "a" }, ["team:a"]) }],
    });
    ({ seq, codec } = await openSeq("read-through", sql, store));

    const reader = new EdgeSegmentReader(store, codec);
    for (const groups of [["team:a"], [], ["team:zzz"]]) {
      const hot = seq.readHotRows(groups);
      expect(hot.some((r) => isSystemModel(r.key.model))).toBe(false);
      expect(seq.readHotRows(groups, DEDUP_MODEL)).toEqual([]);
      const boot = await reader.readBootstrap("ws-dedup", groups, hot);
      expect(boot.rows.some((r) => isSystemModel(r.key.model))).toBe(false);
      // Dedup rows have no sync groups, which would otherwise make them public.
      expect(boot.rows.map((r) => r.key.id).sort()).toEqual(groups.includes("team:a") ? ["i1", "i2"] : []);

      const partial = await reader.readPartial({
        workspaceId: "ws-dedup",
        model: DEDUP_MODEL,
        indexName: "id",
        keyValue: "c-1",
        syncGroups: groups,
        hotRows: hot,
      });
      expect(partial.rows).toEqual([]);

      const query = await reader.readQuery({ workspaceId: "ws-dedup", model: DEDUP_MODEL, schema, syncGroups: groups, hotRows: hot });
      expect(query.rows).toEqual([]);

      const declarative = await reader
        .readDeclarativeQuery({ workspaceId: "ws-dedup", schema, spec: { model: DEDUP_MODEL }, syncGroups: groups, hotRows: hot })
        .then(
          (res) => res.hits,
          () => [],
        );
      expect(declarative).toEqual([]);

      const delta = await seq.readDelta(3, groups);
      expect(delta.events.some((e) => isSystemModel(e.op.model))).toBe(false);
    }

    // The declarative engine still answers for real models over the same blobs.
    const issues = await reader.readDeclarativeQuery({
      workspaceId: "ws-dedup",
      schema,
      spec: { model: "Issue" },
      syncGroups: ["team:a"],
      hotRows: seq.readHotRows(["team:a"]),
    });
    expect(issues.hits.length).toBe(2);

    // A client cannot forge or erase dedup state.
    const forged = await seq.commitBatch({
      userId: "mallory",
      syncGroups: ["team:a"],
      mutations: [
        { localSeq: 1, clientEventId: "m-1", op: { op: "put", model: DEDUP_MODEL, id: "c-99", fields: { seq: 1 }, syncGroups: [] } },
        { localSeq: 2, clientEventId: "m-2", op: { op: "delete", model: DEDUP_MODEL, id: "c-1" } },
        {
          localSeq: 3,
          clientEventId: "m-3",
          op: {
            op: "batch",
            model: "Issue",
            id: "i1",
            ops: [{ op: "delete", model: DEDUP_MODEL, id: "c-1" }],
          },
        },
      ],
    });
    expect(forged.events).toEqual([]);
    expect(forged.rejected.map((r) => r.reason)).toEqual([
      "forbidden: reserved system model",
      "forbidden: reserved system model",
      "forbidden: reserved system model",
    ]);
    expect((await seq.commitMultiUserBatch([firstBatch()])).events).toEqual([]);
  });

  test("compaction expires dedup rows past the dedup window and keeps the rest", async () => {
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    let { seq, codec } = await openSeq("read-through", sql, store);
    await seq.commitMultiUserBatch([firstBatch()]); // seq 1..3
    await seq.flushL0ToR2();
    await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [{ localSeq: 4, clientEventId: "c-late", op: { op: "patch", model: "Issue", id: "i1", fields: { votes: 50 } } }],
    }); // seq 4
    await seq.flushL0ToR2();

    const compacted = await compactWorkspaceR2({
      workspaceId: "ws-dedup",
      schema,
      r2: store,
      sequencer: seq,
      codec,
      dedupRetention: { beforeSeq: 2 },
    });
    const obj = await store.get(seq.segmentR2Key(compacted!.id));
    const rows = codec.readRows(new Uint8Array(await obj!.arrayBuffer()));
    expect(rows.filter((r) => r.key.model === DEDUP_MODEL).map((r) => r.key.id)).toEqual(["c-3", "c-3b", "c-3c", "c-late"]);
    expect(rows.filter((r) => r.key.model === "Issue")).toHaveLength(1);
    expect(compacted!.rowCount).toBe(5);

    ({ seq } = await openSeq("read-through", sql, store));
    // Inside the window: still acknowledged.
    const kept = await seq.commitBatch({ userId: "ann", syncGroups: ["team:a"], mutations: [firstBatch().mutations[2]!] });
    expect(kept.events).toEqual([]);
    expect(kept.ackedClientEventIds).toEqual(["c-3", "c-3b", "c-3c"]);
    // Past the window: the id is forgotten, so the retry is a new commit.
    const expired = await seq.commitBatch({ userId: "ann", syncGroups: ["team:a"], mutations: [firstBatch().mutations[1]!] });
    expect(expired.events.map((e) => e.clientEventId)).toEqual(["c-2"]);
  });

  test("the sb_dedup table stays bounded by the unflushed WAL in read-through mode", async () => {
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    const { seq } = await openSeq("read-through", sql, store, { flushThresholdEvents: 20 });
    let peak = 0;
    for (let i = 0; i < 200; i++) {
      await seq.commitBatch({
        userId: "ann",
        syncGroups: ["team:a"],
        mutations: [{ localSeq: i + 1, clientEventId: `bulk-${i}`, op: put(`b${i % 9}`, { title: `t${i}`, votes: i, teamId: "a" }, ["team:a"]) }],
      });
      peak = Math.max(peak, count(sql, "sb_dedup"));
    }
    expect(peak).toBeLessThanOrEqual(20);
    expect(count(sql, "sb_dedup")).toBe(0);
    expect(seq.manifest.segments).toHaveLength(10);

    const { seq: eager } = await openSeq("eager", bunSqlite(), new MemoryObjectStore(), { flushThresholdEvents: 20 });
    for (let i = 0; i < 200; i++) {
      await eager.commitBatch({
        userId: "ann",
        syncGroups: ["team:a"],
        mutations: [{ localSeq: i + 1, clientEventId: `bulk-${i}`, op: put(`b${i % 9}`, { title: `t${i}`, votes: i, teamId: "a" }, ["team:a"]) }],
      });
    }
    // Every retry of every id ever sent is still answered from segments.
    const retries = await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [0, 57, 123, 199].map((i) => ({
        localSeq: 1000 + i,
        clientEventId: `bulk-${i}`,
        op: put(`b${i % 9}`, { title: `t${i}`, votes: i, teamId: "a" }, ["team:a"]),
      })),
    });
    expect(retries.events).toEqual([]);
    expect(retries.ackedClientEventIds).toEqual(["bulk-0", "bulk-57", "bulk-123", "bulk-199"]);
  });
});
