import { describe, expect, test } from "bun:test";
import {
  Model,
  OpfsWorkerHost,
  SyncedStore,
  WasmLocalEngine,
  buildSchemaDescriptor,
  decodeRow,
  field,
  model,
  subscriptionHash,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  EdgeSegmentReader,
  MemoryR2Bucket,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
} from "../src/index.ts";

@model({
  name: "Issue",
  loadStrategy: "partial",
  syncGroups: (i: Issue) => (i.teamId ? [`team:${i.teamId}`] : []),
})
class Issue extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
  @field({ type: "number", default: () => 0 }) accessor priority = 0;
}

describe("Real Rust syncbase-wasm end-to-end integration", () => {
  test("Rust WASM subscription_hash matches TypeScript bit-for-bit", async () => {
    const wasm = await loadSyncbaseWasm();
    for (const [m, idx, val] of [
      ["Issue", "teamId", "eng"],
      ["Comment", "issueId", "iss-12345"],
      ["Todo", "id", "00000000-0000-0000-0000-000000000001"],
    ] as const) {
      expect(wasm.subscription_hash(m, idx, val)).toBe(subscriptionHash(m, idx, val));
    }
  });

  test("WasmLocalEngine powers SyncedStore with SBSEG001 flush, segment import, and optimistic rebase", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Issue]);
    const localEngine = new WasmLocalEngine(wasm, schema);
    const store = new SyncedStore({ models: [Issue], localEngine });

    // Apply initial confirmed row via server batch and flush to immutable SBSEG001 bytes!
    await store.applyServerBatch({
      headSeq: 1,
      rejected: [],
      events: [
        {
          seq: 1,
          clientEventId: null,
          op: {
            op: "put",
            model: "Issue",
            id: "i1",
            fields: { title: "Server title", teamId: "eng", priority: 2 },
            syncGroups: ["team:eng"],
          },
        },
      ],
    });

    const seg = localEngine.flushL0();
    expect(seg).not.toBeNull();
    // Verify SBSEG001 magic header!
    expect(new TextDecoder().decode(seg!.bytes.subarray(0, 8))).toBe("SBSEG001");

    // Import that exact binary segment into a brand-new WasmLocalEngine (simulating bootstrap/OPFS restore).
    const freshEngine = new WasmLocalEngine(wasm, schema);
    freshEngine.importSegment(seg!.id, 0, seg!.bytes);
    const freshStore = new SyncedStore({ models: [Issue], localEngine: freshEngine });
    const restored = freshStore.get(Issue, "i1");
    expect(restored?.title).toBe("Server title");
    expect(restored?.priority).toBe(2);

    // Local optimistic edit on restored store, then server rejects it -> reverts cleanly.
    restored!.title = "Optimistic edit";
    await restored!.save();
    expect(restored!.title).toBe("Optimistic edit");
    const pendingId = freshEngine.pendingMutations()[0]!.clientEventId;

    await freshStore.applyServerBatch({
      headSeq: 2,
      rejected: [{ clientEventId: pendingId, reason: "conflict" }],
      events: [],
    });
    expect(restored!.title).toBe("Server title");
  });

  test("Cloudflare R2 + Rust WASM codec serves multi-block partial queries via HTTP Range reads and Rust compaction", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Issue]);
    // Small blockSize forces multiple data & posting blocks inside one segment.
    const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });
    const r2 = new MemoryR2Bucket();

    const seq = new WorkspaceSequencer({
      workspaceId: "ws-wasm",
      schema,
      r2,
      segmentCodec: codec,
      flushThresholdEvents: 100,
    });

    // Write 40 issues across 5 teams (8 issues per team) and flush L0 #1 to R2.
    const batch1 = [];
    for (let i = 0; i < 40; i++) {
      const team = `t${i % 5}`;
      batch1.push({
        localSeq: i + 1,
        clientEventId: `b1-${i}`,
        op: {
          op: "put" as const,
          model: "Issue",
          id: `iss-${String(i).padStart(3, "0")}`,
          fields: {
            title: `Issue #${i} with enough description padding to span multiple data blocks cleanly`,
            teamId: team,
            priority: i % 4,
          },
          syncGroups: [`team:${team}`],
        },
      });
    }
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:t0", "team:t1", "team:t2", "team:t3", "team:t4"],
      mutations: batch1,
    });
    const seg1 = await seq.flushL0ToR2();
    expect(seg1).not.toBeNull();
    expect(seg1!.byteSize).toBeGreaterThan(3000);

    // Query team `t2` via EdgeSegmentReader using TRUE R2 range reads!
    r2.resetStats();
    const reader = new EdgeSegmentReader(r2, codec);
    const partial = await reader.readPartial({
      workspaceId: "ws-wasm",
      model: "Issue",
      indexName: "teamId",
      keyValue: "t2",
      syncGroups: ["team:t2"],
      schema,
    });

    expect(partial.rows.length).toBe(8);
    // Only manifest.json was a full read (1); segment itself used ONLY range reads!
    expect(r2.fullReadCount).toBe(1);
    expect(r2.rangeReadCount).toBeGreaterThanOrEqual(3); // trailer + footer + posting + data block(s)

    // Patch one issue in L0 #2, flush, and run real Rust WASM k-way compaction!
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:t2"],
      mutations: [
        {
          localSeq: 41,
          clientEventId: "b2-patch",
          op: {
            op: "patch",
            model: "Issue",
            id: "iss-002",
            fields: { title: "Updated via WASM compaction" },
          },
        },
      ],
    });
    await seq.flushL0ToR2();
    expect(seq.manifest.segments.length).toBe(2);

    const compacted = await compactWorkspaceR2({
      workspaceId: "ws-wasm",
      schema,
      r2,
      sequencer: seq,
      codec,
    });
    expect(compacted?.level).toBe(1);
    expect(seq.manifest.segments.length).toBe(1);

    const after = await reader.readPartial({
      workspaceId: "ws-wasm",
      model: "Issue",
      indexName: "teamId",
      keyValue: "t2",
      syncGroups: ["team:t2"],
      schema,
    });
    const iss2 = after.rows.find((r) => r.key.id === "iss-002");
    expect(iss2?.row.fields.title).toEqual({
      seq: 41,
      kind: "scalar",
      value: "Updated via WASM compaction",
    });
  });

  test("OpfsWorkerHost handles init, applyLocal, flushL0, and get over Rust WASM", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Issue]);
    const host = new OpfsWorkerHost(wasm);

    const initRes = await host.handle({
      id: 1,
      type: "init",
      schemaJson: JSON.stringify(schema),
      dbName: "test-db",
    });
    expect(initRes.ok).toBe(true);

    const applyRes = await host.handle({
      id: 2,
      type: "applyLocal",
      clientEventId: "c-1",
      opJson: JSON.stringify({
        op: "put",
        model: "Issue",
        id: "w-1",
        fields: { title: { t: "String", v: "Stored in Worker" }, teamId: { t: "String", v: "eng" } },
        sync_groups: ["team:eng"],
      }),
    });
    expect(applyRes.ok).toBe(true);

    const getRes = await host.handle({ id: 3, type: "get", model: "Issue", rowId: "w-1" });
    expect(getRes.ok).toBe(true);
    const row = decodeRow((getRes as { ok: true; result: Uint8Array }).result);
    expect(row.fields.title).toEqual({ seq: 1, kind: "scalar", value: "Stored in Worker" });
  });

  test("Rust WASM overlay sits as top LSM layer: posting indexes, sync groups, range scans & named forks", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Issue]);
    const engine = new WasmLocalEngine(wasm, schema);
    const store = new SyncedStore({ models: [Issue], localEngine: engine });

    // Seed two confirmed rows and flush i1 into an immutable SBSEG001 segment while i2 stays in memtable.
    await store.applyServerBatch({
      headSeq: 1,
      rejected: [],
      events: [
        {
          seq: 1,
          clientEventId: null,
          op: {
            op: "put",
            model: "Issue",
            id: "i1",
            fields: { title: "Flushed segment issue", teamId: "eng", priority: 1 },
            syncGroups: ["team:eng"],
          },
        },
      ],
    });
    expect(engine.flushL0()).not.toBeNull();

    await store.applyServerBatch({
      headSeq: 2,
      rejected: [],
      events: [
        {
          seq: 2,
          clientEventId: null,
          op: {
            op: "put",
            model: "Issue",
            id: "i2",
            fields: { title: "Hot memtable issue", teamId: "eng", priority: 2 },
            syncGroups: ["team:eng"],
          },
        },
      ],
    });

    // Optimistic edits in the top overlay layer: move i1 to team:design, delete i2, add i3.
    await engine.applyLocal("ov-1", {
      op: "patch",
      model: "Issue",
      id: "i1",
      fields: { teamId: "design" },
      syncGroups: ["team:design"],
    });
    await engine.applyLocal("ov-2", {
      op: "delete",
      model: "Issue",
      id: "i2",
    });
    await engine.applyLocal("ov-3", {
      op: "put",
      model: "Issue",
      id: "i3",
      fields: { title: "Unconfirmed issue", teamId: "eng", priority: 3 },
      syncGroups: ["team:eng"],
    });

    // Posting-list index scans, sync-group scans, and range scans all see the overlay automatically!
    expect(engine.scanIndex("Issue", "teamId", "eng").map((r) => r.key.id)).toEqual(["i3"]);
    expect(engine.scanIndex("Issue", "teamId", "design").map((r) => r.key.id)).toEqual(["i1"]);
    expect(engine.scanSyncGroup("team:eng", "Issue").map((r) => r.key.id)).toEqual(["i3"]);
    expect(engine.scanSyncGroup("team:design", "Issue").map((r) => r.key.id)).toEqual(["i1"]);
    expect(
      engine.scanRange("Issue", { startId: "i1", endId: "i4", limit: 10 }).map((r) => r.key.id),
    ).toEqual(["i1", "i3"]);
    // Confirmed base is untouched by the overlay.
    expect(engine.getConfirmed("Issue", "i1")?.fields.teamId).toEqual({
      seq: 1,
      kind: "scalar",
      value: "eng",
    });
    expect(engine.getConfirmed("Issue", "i2")).not.toBeNull();

    // Named fork overlays share the same confirmed base (segments + memtable) with full isolation!
    store.createOverlay("agent-draft");
    expect(store.listOverlays()).toEqual(["agent-draft"]);
    await store.applyLocalToOverlay("agent-draft", {
      op: "patch",
      model: "Issue",
      id: "i2",
      fields: { teamId: "ops", title: "Moved in draft" },
      syncGroups: ["team:ops"],
    });

    expect(
      engine.scanIndexInOverlay("agent-draft", "Issue", "teamId", "ops").map((r) => r.key.id),
    ).toEqual(["i2"]);
    expect(
      engine.scanIndexInOverlay("agent-draft", "Issue", "teamId", "eng").map((r) => r.key.id),
    ).toEqual(["i1"]);
    expect(engine.scanIndex("Issue", "teamId", "ops")).toEqual([]);

    // Reject the default overlay's delete of i2 so i2 comes back, then promote agent-draft!
    await store.applyServerBatch({
      headSeq: 3,
      rejected: [{ clientEventId: "ov-2", reason: "denied" }],
      events: [],
    });
    expect(engine.scanIndex("Issue", "teamId", "eng").map((r) => r.key.id)).toEqual(["i2", "i3"]);

    await store.promoteOverlay("agent-draft");
    expect(store.listOverlays()).toEqual([]);
    expect(engine.scanIndex("Issue", "teamId", "ops").map((r) => r.key.id)).toEqual(["i2"]);
    expect(store.get(Issue, "i2")?.teamId).toBe("ops");
    expect(store.get(Issue, "i2")?.title).toBe("Moved in draft");
  });
});
