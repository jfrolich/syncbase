import { segmentFooterLoc } from "../src/row-source.ts";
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
  MigrationRegistry,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type BeforeWriteHook,
  type CommitBatchEntry,
  DEDUP_MODEL,
  EdgeSegmentReader,
  MemoryObjectStore,
  MemorySegmentBlockCache,
  type RangeReadableSegmentCodec,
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
import { rid } from "../../client/test/rid.ts";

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
  const SEGMENTS = 6;
  const ROWS_PER_SEGMENT = 80;

  let templatePromise: Promise<{ store: MemoryObjectStore; manifest: WorkspaceSequencer["manifest"] }> | null = null;
  async function clonedWorkspace() {
    if (!templatePromise) {
      templatePromise = (async () => {
        const store = new MemoryObjectStore();
        const sql = bunSqlite();
        const codec = await wasmCodec(1024);
        const writer = new WorkspaceSequencer({
          workspaceId: "ws-big",
          schema,
          sql,
          r2: store,
          segmentCodec: codec,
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
              op: put(rid(`i-${String(s).padStart(2, "0")}-${String(i).padStart(4, "0")}`), {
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
        return { store, manifest: writer.manifest };
      })();
    }
    const tpl = await templatePromise;
    const store = new MemoryObjectStore();
    for (const key of tpl.store.keys()) {
      const obj = await tpl.store.get(key);
      if (obj) await store.put(key, new Uint8Array(await obj.arrayBuffer()));
    }
    return { store, sql: bunSqlite(), manifest: tpl.manifest };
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

  test("a cold wake downloads no segment and a commit range-reads only the blocks of its rows", async () => {
    const { store, sql, manifest } = await clonedWorkspace();
    const totalSegmentBytes = manifest.segments.reduce((n, s) => n + s.byteSize, 0);
    expect(manifest.segments.every((s) => s.minKey && s.maxKey)).toBe(true);

    // ---- Cold wake: nothing is read from the object store. -----------------
    store.resetStats();
    const lazy = new WorkspaceSequencer({
      workspaceId: "ws-big",
      schema,
      sql,
      r2: store,
      // A fresh codec: no footer cached from the build.
      segmentCodec: await wasmCodec(1024),
      flushThresholdEvents: 1_000_000,
    });
    await lazy.ensureInitialized();
    // Only the small root `manifest.json` was read — zero segments downloaded.
    expect(store.fullReadCount).toBe(1);
    expect(store.rangeReadCount).toBe(0);
    expect(lazy.loadedRowCount).toBe(0);

    // ---- Touch 3 rows in 3 different segments. -----------------------------
    const names = ["i-01-0007", "i-03-0040", "i-05-0079"];
    const three = names.map(rid);
    const res = await lazy.commitMultiUserBatch([patchBatch(three, "a")]);
    expect(res.events).toHaveLength(3);
    expect(res.rejected).toEqual([]);
    expect(store.fullReadCount).toBe(1);
    // Trailer + footer once per segment (for the Bloom filters), then one data block per row.
    expect(store.rangeReadCount).toBeLessThanOrEqual(2 * SEGMENTS + 2 * three.length);
    expect(store.rangeReadCount).toBeGreaterThanOrEqual(three.length);
    // Mostly footers (key Bloom filters, about 5 bytes per key), read once per segment.
    expect(store.bytesRead).toBeLessThan(totalSegmentBytes / 2.5);
    expect(lazy.loadedRowCount).toBe(three.length);
    // The patch folded over the row's flushed state instead of creating a partial row.
    const patched = (await lazy.getAuthoritativeRow("Issue", rid("i-03-0040")))!;
    expect(patched.fields.title).toMatchObject({ kind: "scalar", value: "patched a" });
    expect(patched.fields.votes).toMatchObject({ kind: "scalar", value: (3 * ROWS_PER_SEGMENT + 40) % 7 });
    expect(patched.syncGroups).toEqual(["team:eng"]);

    // ---- The same rows again: nothing more to read. ------------------------
    const afterFirst = store.rangeReadCount;
    const bytesAfterFirst = store.bytesRead;
    await lazy.commitMultiUserBatch([patchBatch(three, "b")]);
    expect(store.rangeReadCount).toBe(afterFirst);

    // ---- 20 more rows: reads grow with touched rows, footers are cached. ---
    names.push(...Array.from({ length: 20 }, (_, i) => `i-${String(i % SEGMENTS).padStart(2, "0")}-${String(10 + i * 3).padStart(4, "0")}`));
    const twenty = names.slice(3).map(rid);
    await lazy.commitMultiUserBatch([patchBatch(twenty, "c")]);
    expect(store.rangeReadCount - afterFirst).toBeLessThanOrEqual(twenty.length + 2);
    expect(store.fullReadCount).toBe(1);
    expect(lazy.loadedRowCount).toBe(23);
    // With footers cached, 20 rows cost 20 data blocks: a fraction of the workspace.
    expect(store.bytesRead - bytesAfterFirst).toBeLessThan(totalSegmentBytes / 4);

    // ---- Fields the patches left alone match their original flushed values. -
    for (const name of names) {
      const [, segStr, idxStr] = name.split("-");
      const n = Number(segStr) * ROWS_PER_SEGMENT + Number(idxStr);
      const row = (await lazy.getAuthoritativeRow("Issue", rid(name)))!;
      expect(row.fields.votes).toMatchObject({ kind: "scalar", value: n % 7 });
      expect(row.fields.teamId).toMatchObject({ kind: "scalar", value: "eng" });
      expect(row.syncGroups).toEqual(["team:eng"]);
      expect(row.fields.title).not.toMatchObject({ value: `Issue ${n} with a reasonably long title to fill data blocks` });
    }

    // ---- A cold row loads on demand; missing rows return null. -------------
    const cold = await lazy.getAuthoritativeRow("Issue", rid("i-04-0073"));
    expect(cold?.fields.teamId).toMatchObject({ value: "eng" });
    expect(await lazy.getAuthoritativeRow("Issue", rid("never-existed"))).toBeNull();
  });

  test("a shared block cache makes the next cold wake read nothing for the same rows", async () => {
    const { store, sql } = await clonedWorkspace();
    const blockCache = new MemorySegmentBlockCache(64 * 1024 * 1024);
    const ids = [rid("i-00-0001"), rid("i-03-0040"), rid("i-05-0060")];

    const wake = async () => {
      const seq = new WorkspaceSequencer({
        workspaceId: "ws-big",
        schema,
        sql,
        r2: store,
        segmentCodec: await wasmCodec(1024),
        blockCache,
        flushThresholdEvents: 1_000_000,
      });
      for (const id of ids) expect(await seq.getAuthoritativeRow("Issue", id)).not.toBeNull();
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
    expect(store.fullReadCount).toBe(1); // manifest.json only; zero segment reads
    expect(blockCache.hits).toBeGreaterThan(0);
  });

  test("flushed rows are evicted from memory beyond maxLoadedRows and reload correctly", async () => {
    const { store, sql } = await clonedWorkspace();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-big",
      schema,
      sql,
      r2: store,
      segmentCodec: await wasmCodec(1024),
      maxLoadedRows: 10,
      rowCacheSize: 4,
      commands: [upvote],
      flushThresholdEvents: 1_000_000,
    });
    const ids = Array.from({ length: 25 }, (_, i) => rid(`i-02-${String(i * 2).padStart(4, "0")}`));
    const upvoteAll = (round: number): CommitBatchEntry => ({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: ids.map((id, i) => ({
        localSeq: i + 1,
        clientEventId: `up-${round}-${i}`,
        op: { op: "command", name: "upvote", model: "Issue", id, payload: { by: 10 } } as MutationOp,
      })),
    });
    for (let round = 1; round <= 2; round++) {
      const res = await seq.commitMultiUserBatch([upvoteAll(round)]);
      expect(res.events).toHaveLength(ids.length);
      await seq.flushL0ToR2();
      // Everything is flushed, so memory is back under the cap.
      expect(seq.loadedRowCount).toBeLessThanOrEqual(10);
    }
    // Each upvote read the row's true total, also after the row was evicted and reloaded.
    for (const [i, id] of ids.entries()) {
      const row = await seq.getAuthoritativeRow("Issue", id);
      const base = (2 * ROWS_PER_SEGMENT + i * 2) % 7;
      expect(row!.fields.votes).toMatchObject({ kind: "scalar", value: base + 20 });
      expect(row!.fields.title?.kind).toBe("scalar");
    }
  });

  test("a few large rows are evicted from memory by their size", async () => {
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-large", schema, sql: bunSqlite(), r2: new MemoryObjectStore(), segmentCodec: await wasmCodec(1024),
      maxLoadedBytes: 100_000, rowCacheBytes: 50_000, flushThresholdEvents: 1_000_000,
    });
    const title = (i: number) => `${i}`.padEnd(20_000, "x");
    for (let i = 0; i < 20; i++) {
      await seq.commitBatch({ userId: "alice", syncGroups: ["team:eng"], mutations: [{ localSeq: 1, clientEventId: `large-${i}`,
        op: { op: "put", model: "Issue", id: rid(`large-${i}`), fields: { title: title(i) }, syncGroups: ["team:eng"] } }] });
      // Not in a segment yet, so nothing may go.
      if (i === 9) { expect(seq.loadedRowCount).toBe(10); await seq.flushL0ToR2(); expect(seq.loadedRowCount).toBeLessThan(6); }
    }
    await seq.flushL0ToR2();
    expect(seq.loadedRowCount).toBeLessThan(6);
    for (let i = 0; i < 20; i++) expect((await seq.getAuthoritativeRow("Issue", rid(`large-${i}`)))!.fields.title).toMatchObject({ value: title(i) });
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
        footer: segmentFooterLoc(bytes),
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

    // The codec lookup itself does not filter tombstones.
    const raw = await codec.getRawRowsRange!(store, segmentKey("l0-a"), [issue("r010"), issue("zzz")]);
    expect(raw).toHaveLength(1);
    expect(raw[0]!.row.deletedAt).toBe(300);
    expect(isRowDeleted(raw[0]!.row)).toBe(true);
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
      op: { op: "patch", model: "Issue", id: "a", fields: { title: "hot" } },
    };
    const hot: RowState = { ...scalarRow(1, { title: "old", votes: 1 }), updatedSeq: 2 };
    hot.fields.title = { seq: 2, kind: "scalar", value: "hot" };
    source.recordCommittedBatch([ev], [{ key: issue("a"), row: hot }]);
    expect((await source.getRawRow("Issue", "a"))!.fields.title).toMatchObject({ value: "hot" });
    expect(source.overlayRowCount).toBe(1);
    expect(await source.hasClientEventId("c-2")).toBe(true);
    expect(await source.hasClientEventId("c-3")).toBe(false);

    // Consolidation writes the row and its dedup rows, then the overlay is dropped.
    await addSegment("l0", 0, [
      { key: issue("a"), row: hot },
      encodeDedupRow("c-2", 2, 1700000000000),
    ]);
    source.markFlushed(2);
    expect(source.overlayRowCount).toBe(0);
    expect(source.hotDedupSize).toBe(0);
    expect((await source.getRawRow("Issue", "a"))!.fields.title).toMatchObject({ value: "hot" });
    expect(await source.lookupClientEventSeq("c-2")).toBe(2);

    // Without overlay rows, a commit still invalidates the cached segment state.
    const cold = new RowSource({ store, codec, segments: () => segments, segmentKey });
    await cold.getRawRow("Issue", "a");
    expect(cold.cachedRowCount).toBe(1);
    cold.recordCommittedBatch([{ ...ev, seq: 3, clientEventId: "c-4" }]);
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

  test("segments of an older schema version are read whole, once", async () => {
    const store = new MemoryObjectStore();
    // Older schema version: rows are migrated (here: a model rename) before lookup.
    const codec = await wasmCodec();
    const old = [{ key: { model: "Ticket", id: "x1" }, row: scalarRow(1, { title: "legacy", votes: 3 }) }];
    const oldBytes = codec.buildSegment(schema, old, "old", 0, 1);
    await store.put("ws/segments/old.sbseg", oldBytes);
    const oldMeta: SegmentMeta = { id: "old", level: 0, minSeq: 1, maxSeq: 1, byteSize: 0, rowCount: 1, syncGroups: [], schemaVersion: 1, footer: segmentFooterLoc(oldBytes) };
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

  test("a row of an older segment is looked up by the keys it can have there", async () => {
    const store = new MemoryObjectStore(), codec = await wasmCodec(), whole: string[] = [];
    const key = (model: string, id: string) => ({ model, id });
    const rows = [
      { key: key("Draft", "x1"), row: scalarRow(1, { title: "draft" }) },
      { key: key("Issue", "x1"), row: scalarRow(2, { votes: 3 }) },
      { key: key("Issue", "x2"), row: scalarRow(3, { title: "issue" }) },
      { key: key("Note", "x3"), row: scalarRow(4, { title: "note" }) },
    ];
    const bytes = codec.buildSegment(schema, rows, "old", 0, 1);
    await store.put("ws/segments/old.sbseg", bytes);
    const meta: SegmentMeta = { id: "old", level: 0, minSeq: 1, maxSeq: 4, byteSize: bytes.byteLength, rowCount: 4, syncGroups: [], schemaVersion: 1, footer: segmentFooterLoc(bytes) };
    const registry = new MigrationRegistry([{ fromVersion: 1, toVersion: 2, steps: [{ kind: "renameModel", from: "Draft", to: "Issue" }, { kind: "renameModel", from: "Note", to: "Memo" }] }]);
    const get = store.get.bind(store) as (k: string, o?: { range?: unknown }) => Promise<unknown>;
    (store as { get: unknown }).get = (k: string, o?: { range?: unknown }) => { if (!o?.range) whole.push(k); return get(k, o); };
    const source = new RowSource({
      store, codec, segments: () => [meta], segmentKey: (id) => `ws/segments/${id}.sbseg`, schemaVersion: 2,
      migrateRows: (rs, from) => registry.migrateRows(rs, from, 2), movedModels: (from) => registry.keyChanges(from, 2).moved,
    });
    // Two rows that became one.
    expect((await source.getRawRow("Issue", "x1"))!.fields).toMatchObject({ title: { value: "draft" }, votes: { value: 3 } });
    expect((await source.getRawRow("Issue", "x2"))!.fields).toMatchObject({ title: { value: "issue" } });
    expect((await source.getRawRow("Memo", "x3"))!.fields).toMatchObject({ title: { value: "note" } });
    // Nothing is left under the old names.
    expect([await source.getRawRow("Draft", "x1"), await source.getRawRow("Note", "x3")]).toEqual([null, null]);
    expect([source.stats.fullSegmentReads, whole]).toEqual([0, []]);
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
// __sb_dedup
// =============================================================================

describe("RFC 0002 Phase 2: __sb_dedup system rows", () => {
  const count = (sql: SqlStorageLike, table: string) =>
    sql.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table}`).toArray()[0]!.n;

  async function openSeq(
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
      { localSeq: 1, clientEventId: "c-1", op: put(rid("i1"), { title: "one", votes: 1, teamId: "a" }, ["team:a"]) },
      { localSeq: 2, clientEventId: "c-2", op: { op: "command", name: "upvote", model: "Issue", id: rid("i1"), payload: { by: 5 } } },
      {
        localSeq: 3,
        clientEventId: "c-3",
        op: { op: "patch", model: "Issue", id: rid("i1"), fields: { title: "three" } },
      },
    ],
  });

  test("a retry after flush, WAL trim and cold restart is acknowledged, not committed twice", async () => {
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    let { seq } = await openSeq(sql, store);
    const first = await seq.commitMultiUserBatch([firstBatch()]);
    expect(first.events.map((e) => e.seq)).toEqual([1, 2, 3]);
    expect(count(sql, "sb_dedup")).toBe(3);

    const meta = await seq.flushL0ToR2();
    // Consolidation trims WAL and dedup table: the ids now live in the segment.
    expect(count(sql, "sb_wal")).toBe(0);
    expect(count(sql, "sb_dedup")).toBe(0);
    const codec = await wasmCodec();
    const segObj = await store.get(seq.segmentR2Key(meta!.id));
    const segRows = codec.readRows(new Uint8Array(await segObj!.arrayBuffer()));
    const dedupRows = segRows.filter((r) => r.key.model === DEDUP_MODEL).map((r) => decodeDedupRow(r)!);
    expect(dedupRows.map((d) => [d.clientEventId, d.seq])).toEqual([
      ["c-1", 1],
      ["c-2", 2],
      ["c-3", 3],
    ]);
    expect(dedupRows.every((d) => d.createdAt > 1_600_000_000_000)).toBe(true);
    // The manifest records both user key bounds and dedup key bounds separately.
    expect(meta!.rowCount).toBe(4);
    expect(meta!.maxKey).toEqual({ model: "Issue", id: rid("i1") });
    expect(meta!.dedupMaxKey).toEqual({ model: DEDUP_MODEL, id: "c-3" });

    // ---- Cold restart: nothing in SQLite remembers the ids. ----------------
    ({ seq } = await openSeq(sql, store));
    store.resetStats();
    const retry = await seq.commitMultiUserBatch([firstBatch()]);
    expect(retry.events).toEqual([]);
    expect(retry.rejected).toEqual([]);
    expect(retry.ackedClientEventIds).toEqual(["c-1", "c-2", "c-3"]);
    expect(retry.headSeq).toBe(3);
    expect(store.fullReadCount).toBe(0);
    // The upvote was not applied a second time.
    expect((await seq.getAuthoritativeRow("Issue", rid("i1")))!.fields.votes).toMatchObject({ value: 6 });

    // A new id commits, and a mixed batch only commits the new one.
    const mixed = await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [
        firstBatch().mutations[1]!,
        { localSeq: 10, clientEventId: "c-4", op: { op: "command", name: "upvote", model: "Issue", id: rid("i1"), payload: { by: 1 } } },
      ],
    });
    expect(mixed.events.map((e) => [e.seq, e.clientEventId])).toEqual([[4, "c-4"]]);
    expect(mixed.ackedClientEventIds).toEqual(["c-2"]);
    expect((await seq.getAuthoritativeRow("Issue", rid("i1")))!.fields.votes).toMatchObject({ value: 7 });

    // ---- Survives a second flush, compaction and another restart. ----------
    await seq.flushL0ToR2();
    const c2 = await wasmCodec();
    await compactWorkspaceR2({ workspaceId: "ws-dedup", schema, r2: store, sequencer: seq, codec: c2 });
    expect(seq.manifest.segments).toHaveLength(1);
    ({ seq } = await openSeq(sql, store));
    const afterCompaction = await seq.commitMultiUserBatch([firstBatch()]);
    expect(afterCompaction.events).toEqual([]);
    expect(afterCompaction.ackedClientEventIds).toEqual(["c-1", "c-2", "c-3"]);
    expect(seq.manifest.headSeq).toBe(4);
  });

  test("dedup rows never reach bootstrap, partial, query, delta, hot rows, or client writes", async () => {
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    let { seq, codec } = await openSeq(sql, store);
    await seq.commitMultiUserBatch([firstBatch()]);
    await seq.flushL0ToR2();
    // Some hot (unflushed) state as well.
    await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [{ localSeq: 4, clientEventId: "c-hot", op: put(rid("i2"), { title: "two", votes: 2, teamId: "a" }, ["team:a"]) }],
    });
    ({ seq, codec } = await openSeq(sql, store));

    const reader = new EdgeSegmentReader(store, codec);
    for (const groups of [["team:a"], [], ["team:zzz"]]) {
      const hot = seq.readHotRows(groups);
      expect(hot.some((r) => isSystemModel(r.key.model))).toBe(false);
      expect(seq.readHotRows(groups, DEDUP_MODEL)).toEqual([]);
      const boot = await reader.readBootstrap("ws-dedup", groups, hot);
      expect(boot.rows.some((r) => isSystemModel(r.key.model))).toBe(false);
      // Dedup rows have no sync groups, which would otherwise make them public.
      expect(boot.rows.map((r) => r.key.id).sort()).toEqual(groups.includes("team:a") ? [rid("i1"), rid("i2")] : []);

      // `__sb_dedup` is no model of the schema: queries and partial loads refuse it.
      const tail = (m: string) => seq.readTail(m);
      const partial = await reader
        .readPartial({ workspaceId: "ws-dedup", model: DEDUP_MODEL, indexName: "id", keyValue: "c-1", syncGroups: groups, schema, tail })
        .then(
          (res) => res.rows,
          () => [],
        );
      expect(partial).toEqual([]);

      const declarative = await reader
        .readDeclarativeQuery({ workspaceId: "ws-dedup", schema, spec: { model: DEDUP_MODEL }, syncGroups: groups, tail })
        .then(
          (res) => res.hits,
          () => [],
        );
      expect(declarative).toEqual([]);

      const delta = await seq.readDelta(3, groups);
      expect(delta.events.some((e) => isSystemModel(e.op.model))).toBe(false);
    }

    // The executor still answers for real models over the same segments.
    const issues = await reader.readDeclarativeQuery({
      workspaceId: "ws-dedup",
      schema,
      spec: { model: "Issue" },
      syncGroups: ["team:a"],
      tail: (m) => seq.readTail(m),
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
            id: rid("i1"),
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
    let { seq, codec } = await openSeq(sql, store);
    await seq.commitMultiUserBatch([firstBatch()]); // seq 1..3
    await seq.flushL0ToR2();
    await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [{ localSeq: 4, clientEventId: "c-late", op: { op: "patch", model: "Issue", id: rid("i1"), fields: { votes: 50 } } }],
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
    expect(rows.filter((r) => r.key.model === DEDUP_MODEL).map((r) => r.key.id)).toEqual(["c-3", "c-late"]);
    expect(rows.filter((r) => r.key.model === "Issue")).toHaveLength(1);
    expect(compacted!.rowCount).toBe(3);

    ({ seq } = await openSeq(sql, store));
    // Inside the window: still acknowledged.
    const kept = await seq.commitBatch({ userId: "ann", syncGroups: ["team:a"], mutations: [firstBatch().mutations[2]!] });
    expect(kept.events).toEqual([]);
    expect(kept.ackedClientEventIds).toEqual(["c-3"]);
    // Past the window: the id is forgotten, so the retry is a new commit.
    const expired = await seq.commitBatch({ userId: "ann", syncGroups: ["team:a"], mutations: [firstBatch().mutations[1]!] });
    expect(expired.events.map((e) => e.clientEventId)).toEqual(["c-2"]);
  });

  test("the sb_dedup table stays bounded by the unflushed WAL", async () => {
    const sql = bunSqlite();
    const store = new MemoryObjectStore();
    const { seq } = await openSeq(sql, store, { flushThresholdEvents: 10 });
    let peak = 0;
    for (let i = 0; i < 60; i++) {
      await seq.commitBatch({
        userId: "ann",
        syncGroups: ["team:a"],
        mutations: [{ localSeq: i + 1, clientEventId: `bulk-${i}`, op: put(rid(`b${i % 9}`), { title: `t${i}`, votes: i, teamId: "a" }, ["team:a"]) }],
      });
      peak = Math.max(peak, count(sql, "sb_dedup"));
    }
    expect(peak).toBeLessThanOrEqual(10);
    expect(count(sql, "sb_dedup")).toBe(0);
    expect(seq.manifest.segments).toHaveLength(6);

    // Every retry of every id ever sent is still answered from segments.
    const retries = await seq.commitBatch({
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [0, 17, 33, 59].map((i) => ({
        localSeq: 1000 + i,
        clientEventId: `bulk-${i}`,
        op: put(rid(`b${i % 9}`), { title: `t${i}`, votes: i, teamId: "a" }, ["team:a"]),
      })),
    });
    expect(retries.events).toEqual([]);
    expect(retries.ackedClientEventIds).toEqual(["bulk-0", "bulk-17", "bulk-33", "bulk-59"]);
  });
});
