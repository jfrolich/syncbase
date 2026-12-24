import { describe, expect, test } from "bun:test";
import {
  Model,
  OpfsWorkerHost,
  type RustWasmModule,
  buildSchemaDescriptor,
  decodeRow,
  field,
  model,
  subscriptionHash,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { emittingTransport, hostStore, memoryOpfs } from "./host-helpers.ts";
import {
  EdgeSegmentReader,
  MemoryR2Bucket,
  RustEngine,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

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

  test("a host-backed SyncedStore: SBSEG001 flush to OPFS, segment import by a new host, and optimistic rebase", async () => {
    // RFC 0004 Phase 2b: the engine runs in the host, which saves segments to its OPFS replica.
    const opfs = memoryOpfs();
    const up1 = emittingTransport();
    const tab1 = hostStore({ models: [Issue], transport: up1.transport, opfs, syncGroups: ["team:eng"] });
    await tab1.store.connect();
    // The replica follows the row: one of a partial model that nothing asked for goes at the next start.
    await tab1.store.load(Issue, rid("i1"));

    // Apply initial confirmed row via server batch and flush to immutable SBSEG001 bytes!
    up1.emit({
      headSeq: 1,
      rejected: [],
      events: [
        {
          seq: 1,
          clientEventId: null,
          op: {
            op: "put",
            model: "Issue",
            id: rid("i1"),
            fields: { title: "Server title", teamId: "eng", priority: 2 },
            syncGroups: ["team:eng"],
          },
        },
      ],
    });
    await tab1.settled();
    await tab1.flush();
    const segs = [...opfs.files.entries()].filter(([k]) => k.endsWith(".sbseg"));
    expect(segs.length).toBe(1);
    // Verify SBSEG001 magic header!
    expect(new TextDecoder().decode(segs[0]![1].subarray(0, 8))).toBe("SBSEG001");
    tab1.dispose();

    // A new host on the same OPFS imports that exact segment (an OPFS restore).
    const up2 = emittingTransport();
    const tab2 = hostStore({ models: [Issue], transport: up2.transport, opfs, syncGroups: ["team:eng"] });
    const freshStore = tab2.store;
    const restored = await freshStore.load(Issue, rid("i1"));
    expect(restored?.title).toBe("Server title");
    expect(restored?.priority).toBe(2);
    await freshStore.connect();

    // Local optimistic edit on restored store, then server rejects it -> reverts cleanly.
    restored!.title = "Optimistic edit";
    await restored!.save();
    expect(restored!.title).toBe("Optimistic edit");
    const pendingId = tab2.host.host.opfsHost!.liveWrites()[0]!.clientEventId;

    up2.emit({
      headSeq: 1,
      rejected: [{ clientEventId: pendingId, reason: "conflict" }],
      events: [],
    });
    await tab2.settled();
    expect(restored!.title).toBe("Server title");
    tab2.dispose();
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
          id: rid(`iss-${String(i).padStart(3, "0")}`),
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
            id: rid("iss-002"),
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
    const iss2 = after.rows.find((r) => r.key.id === rid("iss-002"));
    expect(iss2?.row.fields.title).toEqual({
      seq: 41,
      kind: "scalar",
      value: "Updated via WASM compaction",
    });
  });

  test("OpfsWorkerHost handles init, a local write, flushL0, and get over Rust WASM", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Issue]);
    const host = new OpfsWorkerHost(wasm);

    const init = await host.init(JSON.stringify(schema), "test-db");
    expect(init.headSeq).toBe(0);

    host.engine!.applyLocal(
      "c-1",
      JSON.stringify({
        op: "put",
        model: "Issue",
        id: rid("w-1"),
        fields: { title: { t: "String", v: "Stored in Worker" }, teamId: { t: "String", v: "eng" } },
        sync_groups: ["team:eng"],
      }),
    );
    await host.flushL0();

    const raw = host.engine!.get("Issue", rid("w-1"));
    expect(raw).toBeDefined();
    const row = decodeRow(raw!);
    expect(row.fields.title).toEqual({ seq: 1, kind: "scalar", value: "Stored in Worker" });
  });

  test("Rust WASM overlay sits as top LSM layer: posting indexes, sync groups, range scans & named forks", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Issue]);
    // The engine on its own (a host runs the same engine; its overlays are covered by the host suites).
    const engine = new RustEngine(wasm as unknown as RustWasmModule, schema);

    // Seed two confirmed rows and flush i1 into an immutable SBSEG001 segment while i2 stays in memtable.
    await engine.applyServerBatch({
      headSeq: 1,
      rejected: [],
      events: [
        {
          seq: 1,
          clientEventId: null,
          op: {
            op: "put",
            model: "Issue",
            id: rid("i1"),
            fields: { title: "Flushed segment issue", teamId: "eng", priority: 1 },
            syncGroups: ["team:eng"],
          },
        },
      ],
    });
    expect(engine.flushL0()).not.toBeNull();

    await engine.applyServerBatch({
      headSeq: 2,
      rejected: [],
      events: [
        {
          seq: 2,
          clientEventId: null,
          op: {
            op: "put",
            model: "Issue",
            id: rid("i2"),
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
      id: rid("i1"),
      fields: { teamId: "design" },
      syncGroups: ["team:design"],
    });
    await engine.applyLocal("ov-2", {
      op: "delete",
      model: "Issue",
      id: rid("i2"),
    });
    await engine.applyLocal("ov-3", {
      op: "put",
      model: "Issue",
      id: rid("i3"),
      fields: { title: "Unconfirmed issue", teamId: "eng", priority: 3 },
      syncGroups: ["team:eng"],
    });

    // Posting-list index scans, sync-group scans, and range scans all see the overlay automatically!
    expect(engine.scanIndex("Issue", "teamId", "eng").map((r) => r.key.id)).toEqual([rid("i3")]);
    expect(engine.scanIndex("Issue", "teamId", "design").map((r) => r.key.id)).toEqual([rid("i1")]);
    expect(engine.scanSyncGroup("team:eng", "Issue").map((r) => r.key.id)).toEqual([rid("i3")]);
    expect(engine.scanSyncGroup("team:design", "Issue").map((r) => r.key.id)).toEqual([rid("i1")]);
    expect(
      engine.scanRange("Issue", { startId: rid("i1"), endId: rid("i4"), limit: 10 }).map((r) => r.key.id),
    ).toEqual([rid("i1"), rid("i3")]);
    // Confirmed base is untouched by the overlay.
    expect(engine.getConfirmed("Issue", rid("i1"))?.fields.teamId).toEqual({
      seq: 1,
      kind: "scalar",
      value: "eng",
    });
    expect(engine.getConfirmed("Issue", rid("i2"))).not.toBeNull();

    // Named fork overlays share the same confirmed base (segments + memtable) with full isolation!
    engine.createOverlay("agent-draft");
    expect(engine.listOverlays()).toEqual(["agent-draft"]);
    await engine.applyLocalToOverlay("agent-draft", "draft-1", {
      op: "patch",
      model: "Issue",
      id: rid("i2"),
      fields: { teamId: "ops", title: "Moved in draft" },
      syncGroups: ["team:ops"],
    });

    expect(
      engine.scanIndexInOverlay("agent-draft", "Issue", "teamId", "ops").map((r) => r.key.id),
    ).toEqual([rid("i2")]);
    expect(
      engine.scanIndexInOverlay("agent-draft", "Issue", "teamId", "eng").map((r) => r.key.id),
    ).toEqual([rid("i1")]);
    expect(engine.scanIndex("Issue", "teamId", "ops")).toEqual([]);

    // Reject the default overlay's delete of i2 so i2 comes back, then promote agent-draft!
    await engine.applyServerBatch({
      headSeq: 3,
      rejected: [{ clientEventId: "ov-2", reason: "denied" }],
      events: [],
    });
    expect(engine.scanIndex("Issue", "teamId", "eng").map((r) => r.key.id)).toEqual([rid("i2"), rid("i3")]);

    await engine.promoteOverlay("agent-draft");
    expect(engine.listOverlays()).toEqual([]);
    expect(engine.scanIndex("Issue", "teamId", "ops").map((r) => r.key.id)).toEqual([rid("i2")]);
    expect(engine.get("Issue", rid("i2"))?.fields.teamId).toMatchObject({ value: "ops" });
    expect(engine.get("Issue", rid("i2"))?.fields.title).toMatchObject({ value: "Moved in draft" });
  });
});
