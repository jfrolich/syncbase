import { describe, expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import {
  FractionalOrderCrdtCodec,
  LwwSetCrdtCodec,
  Model,
  PnCounterCrdtCodec,
  buildSchemaDescriptor,
  crdtField,
  encodeCompositeIndexKey,
  field,
  model,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createSyncbaseWorker,
  createWasmSegmentCodec,
} from "../src/index.ts";

function createMemorySql(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
  };
}

@model({
  name: "Doc",
  loadStrategy: "partial",
  indexes: [{ name: "team_due", fields: ["teamId", "dueDate"] }],
})
class Doc extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field({ indexed: true }) accessor dueDate = "";
  @field({ fullText: true }) accessor title = "";
  @crdtField(PnCounterCrdtCodec) accessor votes!: any;
  @crdtField(LwwSetCrdtCodec) accessor tags!: any;
  @crdtField(FractionalOrderCrdtCodec) accessor order!: any;
}

describe("Server-side /sync/query (range, composite prefix, full-text) & Rust WASM BuiltInCrdtMerger compaction", () => {
  test("Edge /sync/query serves paginated composite-prefix range scans and multi-token full-text searches via R2 HTTP Range reads", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Doc]);
    const r2 = new MemoryR2Bucket();
    const sql = createMemorySql();
    const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });

    const seq = new WorkspaceSequencer({
      workspaceId: "ws-query",
      schema,
      sql,
      r2,
      wasm,
      segmentCodec: codec,
    });

    const docs = [
      { id: "d1", teamId: "eng", dueDate: "2026-01-05", title: "Rust storage engine design" },
      { id: "d2", teamId: "eng", dueDate: "2026-01-10", title: "Rust WASM range query planner" },
      { id: "d3", teamId: "eng", dueDate: "2026-01-15", title: "Cloudflare R2 range read caching" },
      { id: "d4", teamId: "eng", dueDate: "2026-01-20", title: "Rust full-text inverted index" },
      { id: "d5", teamId: "design", dueDate: "2026-01-12", title: "Rust design system tokens" },
    ];

    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng", "team:design"],
      mutations: docs.map((d, i) => ({
        localSeq: i + 1,
        clientEventId: `seed-${d.id}`,
        op: {
          op: "put",
          model: "Doc",
          id: d.id,
          fields: { teamId: d.teamId, dueDate: d.dueDate, title: d.title },
          syncGroups: [`team:${d.teamId}`],
        },
      })),
    });

    await seq.flushL0ToR2();

    const worker = createSyncbaseWorker({
      schema,
      segmentCodec: codec,
      authenticate: async () => ({
        workspaceId: "ws-query",
        userId: "alice",
        syncGroups: ["team:eng"],
      }),
      getR2: () => r2,
      getSequencer: () => seq,
      upgradeToFanout: async () => new Response("ws"),
    });

    // 1. Composite-prefix + date range paginated query (`team_due` for team=eng, 2026-01-05..2026-01-20, page size 2)
    const min = encodeCompositeIndexKey(["eng", "2026-01-05"]);
    const max = encodeCompositeIndexKey(["eng", "2026-01-20"]);
    const p1Res = await worker.fetch(
      new Request(
        `https://edge.test/sync/query?model=Doc&index=team_due&min=${encodeURIComponent(min)}&max=${encodeURIComponent(max)}&limit=2`,
      ),
      {},
    );
    expect(p1Res.status).toBe(200);
    const page1 = (await p1Res.json()) as {
      rows: Array<{ key: { id: string } }>;
      nextCursor: string | null;
      hasMore: boolean;
    };
    expect(page1.rows.map((r) => r.key.id)).toEqual(["d1", "d2"]);
    expect(page1.hasMore).toBe(true);
    expect(page1.nextCursor).not.toBeNull();

    // Fetch page 2 using opaque cursor
    const p2Res = await worker.fetch(
      new Request(
        `https://edge.test/sync/query?model=Doc&index=team_due&min=${encodeURIComponent(min)}&max=${encodeURIComponent(max)}&limit=2&cursor=${encodeURIComponent(page1.nextCursor!)}`,
      ),
      {},
    );
    const page2 = (await p2Res.json()) as {
      rows: Array<{ key: { id: string } }>;
      nextCursor: string | null;
      hasMore: boolean;
    };
    expect(page2.rows.map((r) => r.key.id)).toEqual(["d3", "d4"]);
    expect(page2.hasMore).toBe(false);
    expect(page2.nextCursor).toBeNull();

    // 2. Multi-token full-text search via R2 posting blocks (sync-group filtered: excludes team:design's d5!)
    const ftRes = await worker.fetch(
      new Request(
        `https://edge.test/sync/query?model=Doc&fullTextField=title&q=${encodeURIComponent("rust range")}`,
      ),
      {},
    );
    expect(ftRes.status).toBe(200);
    const ft = (await ftRes.json()) as { rows: Array<{ key: { id: string } }> };
    expect(ft.rows.map((r) => r.key.id)).toEqual(["d2"]);
  });

  test("L0->L1 Rust WASM compaction folds built-in PN-Counter, LWW-Set, and FractionalOrder CRDT logs without JS hooks", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Doc]);
    const r2 = new MemoryR2Bucket();
    const sql = createMemorySql();
    const codec = createWasmSegmentCodec(wasm);

    const seq = new WorkspaceSequencer({
      workspaceId: "ws-crdt-compact",
      schema,
      sql,
      r2,
      wasm,
      segmentCodec: codec,
    });

    // Two separate L0 flushes with multiple built-in CRDT updates on the same row
    const c1 = PnCounterCrdtCodec.createDoc();
    const uC1 = c1.increment("alice", 3);
    const c2 = PnCounterCrdtCodec.createDoc();
    const uC2 = c2.increment("bob", 5);

    const s1 = LwwSetCrdtCodec.createDoc();
    const uS1 = s1.add("urgent", 10);
    const s2 = LwwSetCrdtCodec.createDoc();
    const uS2 = s2.add("backend", 12);

    const o1 = FractionalOrderCrdtCodec.createDoc();
    o1.moveBetween("a", null, null, 1);
    const uO1 = FractionalOrderCrdtCodec.encodeState(o1);
    const o2 = FractionalOrderCrdtCodec.createDoc();
    o2.moveBetween("a", null, null, 1);
    o2.moveBetween("b", "a", null, 2);
    const uO2 = FractionalOrderCrdtCodec.encodeState(o2);

    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "crdt-put",
          op: {
            op: "put",
            model: "Doc",
            id: "doc-1",
            fields: { teamId: "eng", dueDate: "2026-01-01", title: "CRDT doc" },
            syncGroups: ["team:eng"],
          },
        },
        {
          localSeq: 2,
          clientEventId: "c1",
          op: {
            op: "crdtUpdate",
            model: "Doc",
            id: "doc-1",
            field: "votes",
            update: uC1,
            syncGroups: ["team:eng"],
          },
        },
        {
          localSeq: 3,
          clientEventId: "s1",
          op: {
            op: "crdtUpdate",
            model: "Doc",
            id: "doc-1",
            field: "tags",
            update: uS1,
            syncGroups: ["team:eng"],
          },
        },
        {
          localSeq: 4,
          clientEventId: "o1",
          op: {
            op: "crdtUpdate",
            model: "Doc",
            id: "doc-1",
            field: "order",
            update: uO1,
            syncGroups: ["team:eng"],
          },
        },
      ],
    });
    await seq.flushL0ToR2();

    await seq.commitBatch({
      userId: "bob",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "c2",
          op: {
            op: "crdtUpdate",
            model: "Doc",
            id: "doc-1",
            field: "votes",
            update: uC2,
            syncGroups: ["team:eng"],
          },
        },
        {
          localSeq: 2,
          clientEventId: "s2",
          op: {
            op: "crdtUpdate",
            model: "Doc",
            id: "doc-1",
            field: "tags",
            update: uS2,
            syncGroups: ["team:eng"],
          },
        },
        {
          localSeq: 3,
          clientEventId: "o2",
          op: {
            op: "crdtUpdate",
            model: "Doc",
            id: "doc-1",
            field: "order",
            update: uO2,
            syncGroups: ["team:eng"],
          },
        },
      ],
    });
    await seq.flushL0ToR2();

    // Compact L0->L1 purely inside Rust WASM (no JS crdtCompactors passed!)
    const compacted = await compactWorkspaceR2({
      r2,
      workspaceId: "ws-crdt-compact",
      schema,
      sequencer: seq,
      tombstoneWatermark: 0,
      codec,
    });
    expect(compacted).not.toBeNull();

    const segObj = await r2.get(`workspaces/ws-crdt-compact/segments/${compacted!.id}.sbseg`);
    expect(segObj).not.toBeNull();
    const rows = codec
      .readRows(new Uint8Array(await segObj!.arrayBuffer()))
      .filter((r) => !r.key.model.startsWith("__sb_"));
    expect(rows).toHaveLength(1);
    const row = rows[0]!.row;

    // Every built-in CRDT field was collapsed into ONE checkpoint with 0 pending log updates!
    const votesField = row.fields.votes;
    expect(votesField?.kind).toBe("crdt");
    if (votesField?.kind === "crdt") {
      expect(votesField.value.updates).toHaveLength(0);
      expect(votesField.value.checkpoint.byteLength).toBeGreaterThan(0);
      const doc = PnCounterCrdtCodec.createDoc();
      PnCounterCrdtCodec.applyUpdate(doc, votesField.value.checkpoint);
      expect(doc.value).toBe(8);
    }

    const tagsField = row.fields.tags;
    expect(tagsField?.kind).toBe("crdt");
    if (tagsField?.kind === "crdt") {
      expect(tagsField.value.updates).toHaveLength(0);
      const doc = LwwSetCrdtCodec.createDoc();
      LwwSetCrdtCodec.applyUpdate(doc, tagsField.value.checkpoint);
      expect(doc.values().sort()).toEqual(["backend", "urgent"]);
    }

    const orderField = row.fields.order;
    expect(orderField?.kind).toBe("crdt");
    if (orderField?.kind === "crdt") {
      expect(orderField.value.updates).toHaveLength(0);
      const doc = FractionalOrderCrdtCodec.createDoc();
      FractionalOrderCrdtCodec.applyUpdate(doc, orderField.value.checkpoint);
      expect(doc.orderedIds()).toEqual(["a", "b"]);
    }
  });
});
