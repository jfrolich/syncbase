import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import {
  FractionalOrderCrdtCodec,
  FractionalOrderDoc,
  LwwSetCrdtCodec,
  LwwSetDoc,
  MemoryLocalEngine,
  MigrationRegistry,
  type MutationOp,
  PnCounterCrdtCodec,
  PnCounterDoc,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  WasmLocalEngine,
  compileDeclarativeMigrations,
  isRowDeleted,
  rowStateToRustJson,
  rustJsonToRowState,
} from "@syncbase/client";
import { cmd, compileSchemaToIR, defineSchema, f, m } from "@syncbase/schema";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  JsonFallbackSegmentCodec,
  MemoryR2Bucket,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
} from "../src/index.ts";

const paritySchema: SchemaDescriptor = {
  models: {
    Issue: {
      name: "Issue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        { name: "status", fieldType: "string", indexed: true, lazy: false },
        { name: "votes", fieldType: "number", indexed: false, lazy: false },
        { name: "body", fieldType: "crdt", indexed: false, lazy: false },
      ],
      indexes: [{ name: "team_status", fields: ["teamId", "status"] }],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

function normalizeRow(row: RowState | null): unknown {
  if (!row) return null;
  const fields: Record<string, unknown> = {};
  for (const k of Object.keys(row.fields).sort()) {
    const e = row.fields[k]!;
    if (e.kind === "scalar") {
      fields[k] = {
        seq: e.seq,
        kind: "scalar",
        value: e.value instanceof Uint8Array ? Array.from(e.value) : e.value,
      };
    } else {
      fields[k] = {
        seq: e.seq,
        kind: "crdt",
        checkpoint: Array.from(e.value.checkpoint),
        checkpointCoveredSeq: e.value.checkpointCoveredSeq ?? 0,
        updates: e.value.updates.map((u) => [u.seq, Array.from(u.bytes)]),
      };
    }
  }
  return {
    deletedAt: row.deletedAt,
    recreatedSeq: row.recreatedSeq ?? 0,
    syncGroupsSeq: row.syncGroupsSeq ?? 0,
    syncGroups: [...row.syncGroups].sort(),
    updatedSeq: row.updatedSeq,
    fields,
  };
}

function normalizeRows(rows: Array<{ key: RowKey; row: RowState }>): unknown[] {
  return [...rows]
    .sort((a, b) => a.key.model.localeCompare(b.key.model) || a.key.id.localeCompare(b.key.id))
    .map(({ key, row }) => ({ key, row: normalizeRow(row) }));
}

const arbId = fc.constantFrom("i1", "i2", "i3", "i4");
const arbTeam = fc.constantFrom("eng", "design", "ops");
const arbStatus = fc.constantFrom("open", "done");
const arbGroups = fc.subarray(["team:eng", "team:design", "team:ops"], { minLength: 1, maxLength: 2 });
const arbBytes = fc.uint8Array({ minLength: 1, maxLength: 8 });

const arbPrimitiveOp: fc.Arbitrary<MutationOp> = fc.oneof(
  fc.record({
    op: fc.constant("put" as const),
    model: fc.constant("Issue"),
    id: arbId,
    fields: fc.record({
      title: fc.string({ maxLength: 12 }),
      teamId: arbTeam,
      status: arbStatus,
      votes: fc.integer({ min: -10, max: 100 }),
    }),
    syncGroups: arbGroups,
  }),
  fc.record({
    op: fc.constant("patch" as const),
    model: fc.constant("Issue"),
    id: arbId,
    fields: fc.oneof(
      fc.record({ title: fc.string({ maxLength: 12 }) }),
      fc.record({ status: arbStatus }),
      fc.record({ teamId: arbTeam, votes: fc.integer({ min: -10, max: 100 }) }),
    ),
    syncGroups: fc.option(arbGroups, { nil: undefined }),
  }),
  fc.record({
    op: fc.constant("delete" as const),
    model: fc.constant("Issue"),
    id: arbId,
    syncGroups: fc.option(arbGroups, { nil: undefined }),
  }),
  fc.record({
    op: fc.constant("crdtUpdate" as const),
    model: fc.constant("Issue"),
    id: arbId,
    field: fc.constant("body"),
    update: arbBytes,
    syncGroups: fc.option(arbGroups, { nil: undefined }),
  }),
  fc.record({
    op: fc.constant("crdtCheckpoint" as const),
    model: fc.constant("Issue"),
    id: arbId,
    field: fc.constant("body"),
    checkpoint: arbBytes,
    coveredSeq: fc.integer({ min: 0, max: 25 }),
  }),
);

describe("Layer 6: Cross-implementation Rust/WASM vs TypeScript differential parity (fast-check)", () => {
  test("WasmLocalEngine and MemoryLocalEngine match across random op streams, flushes, overlays and evictions", async () => {
    const wasm = await loadSyncbaseWasm();

    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.oneof(
            fc.record({ kind: fc.constant("server" as const), op: arbPrimitiveOp }),
            fc.record({ kind: fc.constant("local" as const), op: arbPrimitiveOp }),
            fc.record({ kind: fc.constant("confirmOldest" as const), reject: fc.boolean() }),
            fc.record({ kind: fc.constant("flushWasm" as const) }),
            fc.record({ kind: fc.constant("compactWasm" as const), watermark: fc.integer({ min: 0, max: 10 }) }),
            fc.record({ kind: fc.constant("evict" as const), id: arbId }),
            fc.record({ kind: fc.constant("purge" as const), allowed: arbGroups }),
            fc.record({ kind: fc.constant("overlayFork" as const), op: arbPrimitiveOp, promote: fc.boolean() }),
          ),
          { minLength: 1, maxLength: 35 },
        ),
        async (steps) => {
          const ts = new MemoryLocalEngine(paritySchema);
          const rust = new WasmLocalEngine(wasm as any, paritySchema);
          let seq = 0;
          let localIdCounter = 0;
          const pendingIds: Array<{ id: string; op: MutationOp }> = [];

          const assertParity = () => {
            expect(rust.headSeq()).toBe(ts.headSeq());
            for (const id of ["i1", "i2", "i3", "i4"]) {
              expect(normalizeRow(rust.get("Issue", id))).toEqual(normalizeRow(ts.get("Issue", id)));
              expect(normalizeRow(rust.getConfirmed("Issue", id))).toEqual(
                normalizeRow(ts.getConfirmed("Issue", id)),
              );
            }
            expect(normalizeRows(rust.scanModel("Issue"))).toEqual(normalizeRows(ts.scanModel("Issue")));
            expect(normalizeRows(rust.scanRange("Issue", { startId: "i2", endId: "i4" }))).toEqual(
              normalizeRows(ts.scanRange("Issue", { startId: "i2", endId: "i4" })),
            );
            for (const team of ["eng", "design", "ops"]) {
              expect(normalizeRows(rust.scanIndex("Issue", "teamId", team))).toEqual(
                normalizeRows(ts.scanIndex("Issue", "teamId", team)),
              );
            }
            for (const sg of ["team:eng", "team:design", "team:ops"]) {
              expect(normalizeRows(rust.scanSyncGroup(sg, "Issue"))).toEqual(
                normalizeRows(ts.scanSyncGroup(sg, "Issue")),
              );
            }
          };

          for (const step of steps) {
            switch (step.kind) {
              case "server": {
                seq++;
                const batch = {
                  events: [{ seq, clientEventId: null, op: step.op }],
                  rejected: [],
                  headSeq: seq,
                };
                await ts.applyServerBatch(batch);
                await rust.applyServerBatch(batch);
                break;
              }
              case "local": {
                const cid = `loc-${++localIdCounter}`;
                await ts.applyLocal(cid, step.op);
                await rust.applyLocal(cid, step.op);
                pendingIds.push({ id: cid, op: step.op });
                break;
              }
              case "confirmOldest": {
                const next = pendingIds.shift();
                if (!next) break;
                if (step.reject) {
                  const batch = {
                    events: [],
                    rejected: [{ clientEventId: next.id, reason: "rejected" }],
                    headSeq: seq,
                  };
                  await ts.applyServerBatch(batch);
                  await rust.applyServerBatch(batch);
                } else {
                  seq++;
                  const batch = {
                    events: [{ seq, clientEventId: next.id, op: next.op }],
                    rejected: [],
                    headSeq: seq,
                  };
                  await ts.applyServerBatch(batch);
                  await rust.applyServerBatch(batch);
                }
                break;
              }
              case "flushWasm": {
                // Only flush WASM storage; reads must remain identical to in-memory TS engine!
                rust.flushL0();
                break;
              }
              case "compactWasm": {
                rust.compactAll(step.watermark);
                break;
              }
              case "evict": {
                ts.evictRows([{ model: "Issue", id: step.id }]);
                rust.evictRows([{ model: "Issue", id: step.id }]);
                break;
              }
              case "purge": {
                const allowed = new Set(step.allowed);
                ts.purgeUnauthorizedRows(allowed);
                rust.purgeUnauthorizedRows(allowed);
                break;
              }
              case "overlayFork": {
                ts.createOverlay("draft", { fromOptimistic: false });
                rust.createOverlay("draft", { fromOptimistic: false });
                const cid = `ov-${++localIdCounter}`;
                await ts.applyLocalToOverlay("draft", cid, step.op);
                await rust.applyLocalToOverlay("draft", cid, step.op);
                expect(normalizeRows(rust.scanModelInOverlay("draft", "Issue"))).toEqual(
                  normalizeRows(ts.scanModelInOverlay("draft", "Issue")),
                );
                if (step.promote) {
                  await ts.promoteOverlay("draft");
                  await rust.promoteOverlay("draft");
                  pendingIds.push({ id: cid, op: step.op });
                } else {
                  ts.discardOverlay("draft");
                  rust.discardOverlay("draft");
                }
                break;
              }
            }
            assertParity();
          }
        },
      ),
      { numRuns: 40 },
    );
  });

  test("WASM compactBlobs matches TS fallback compactor across random multi-segment L0 streams", async () => {
    const wasm = await loadSyncbaseWasm();
    const wasmCodec = createWasmSegmentCodec(wasm as any);

    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.array(arbPrimitiveOp, { minLength: 1, maxLength: 6 }), {
          minLength: 2,
          maxLength: 4,
        }),
        fc.integer({ min: 0, max: 12 }),
        async (batches, watermark) => {
          const r2Wasm = new MemoryR2Bucket();
          const r2Json = new MemoryR2Bucket();
          const seqWasm = new WorkspaceSequencer({
            workspaceId: "ws-p",
            schema: paritySchema,
            r2: r2Wasm,
            segmentCodec: wasmCodec,
            flushThresholdEvents: 1000,
          });
          const seqJson = new WorkspaceSequencer({
            workspaceId: "ws-p",
            schema: paritySchema,
            r2: r2Json,
            segmentCodec: JsonFallbackSegmentCodec,
            engine: new MemoryLocalEngine(paritySchema),
            flushThresholdEvents: 1000,
          });

          let idCounter = 0;
          for (const ops of batches) {
            const muts = ops.map((op) => ({
              localSeq: ++idCounter,
              clientEventId: `e-${idCounter}`,
              op,
            }));
            await seqWasm.commitBatch({
              userId: "alice",
              syncGroups: ["team:eng", "team:design", "team:ops"],
              mutations: muts,
            });
            await seqJson.commitBatch({
              userId: "alice",
              syncGroups: ["team:eng", "team:design", "team:ops"],
              mutations: muts,
            });
            await seqWasm.flushL0ToR2();
            await seqJson.flushL0ToR2();
          }

          const metaWasm = await compactWorkspaceR2({
            workspaceId: "ws-p",
            schema: paritySchema,
            r2: r2Wasm,
            sequencer: seqWasm,
            codec: wasmCodec,
            tombstoneWatermark: watermark,
          });
          const metaJson = await compactWorkspaceR2({
            workspaceId: "ws-p",
            schema: paritySchema,
            r2: r2Json,
            sequencer: seqJson,
            codec: JsonFallbackSegmentCodec,
            tombstoneWatermark: watermark,
          });

          expect(metaWasm === null).toBe(metaJson === null);
          if (metaWasm && metaJson) {
            const objWasm = await r2Wasm.get(seqWasm.segmentR2Key(metaWasm.id));
            const objJson = await r2Json.get(seqJson.segmentR2Key(metaJson.id));
            const rowsWasm = wasmCodec
              .readRows(new Uint8Array(await objWasm!.arrayBuffer()))
              .filter((r) => !r.key.model.startsWith("__sb_"));
            const rowsJson = JsonFallbackSegmentCodec.readRows(
              new Uint8Array(await objJson!.arrayBuffer()),
            ).filter((r) => !r.key.model.startsWith("__sb_"));
            expect(normalizeRows(rowsWasm)).toEqual(normalizeRows(rowsJson));
            // Verify live rows also agree
            expect(rowsWasm.filter((r) => !isRowDeleted(r.row)).length).toBe(
              rowsJson.filter((r) => !isRowDeleted(r.row)).length,
            );
          }
        },
      ),
      { numRuns: 30 },
    );
  });

  test("Rust mergeBuiltinCrdt is byte-identical to TS mergeUpdates on random PN-Counter, LWW-Set, FractionalOrder streams", async () => {
    const wasm = await loadSyncbaseWasm();

    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            replica: fc.constantFrom("a", "b", "0", "7", "10", "rep-x"),
            delta: fc.integer({ min: -20, max: 20 }),
          }),
          { minLength: 1, maxLength: 12 },
        ),
        (ops) => {
          const updates: Uint8Array[] = [];
          const doc = new PnCounterDoc();
          for (const op of ops) {
            if (op.delta >= 0) updates.push(doc.increment(op.replica, op.delta));
            else updates.push(doc.decrement(op.replica, -op.delta));
          }
          const ts = PnCounterCrdtCodec.mergeUpdates!(updates);
          const rust = wasm.mergeBuiltinCrdt("pn_counter", updates);
          expect(Array.from(rust)).toEqual(Array.from(ts));
        },
      ),
      { numRuns: 60 },
    );

    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            item: fc.constantFrom("bug", "ui", "perf", "ü-tag", "0", "42"),
            add: fc.boolean(),
            ts: fc.integer({ min: 1, max: 100 }),
          }),
          { minLength: 1, maxLength: 12 },
        ),
        (ops) => {
          const updates: Uint8Array[] = [];
          const doc = new LwwSetDoc();
          for (const op of ops) {
            updates.push(op.add ? doc.add(op.item, op.ts) : doc.remove(op.item, op.ts));
          }
          const ts = LwwSetCrdtCodec.mergeUpdates!(updates);
          const rust = wasm.mergeBuiltinCrdt("lww_set", updates);
          expect(Array.from(rust)).toEqual(Array.from(ts));
        },
      ),
      { numRuns: 60 },
    );

    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            id: fc.constantFrom("x", "y", "z", "w"),
            after: fc.constantFrom(null, "x", "y", "z"),
            ts: fc.integer({ min: 1, max: 100 }),
          }),
          { minLength: 1, maxLength: 10 },
        ),
        (ops) => {
          const updates: Uint8Array[] = [];
          const doc = new FractionalOrderDoc();
          for (const op of ops) {
            const after = op.after === op.id ? null : op.after;
            doc.moveBetween(op.id, after, null, op.ts);
            updates.push(FractionalOrderCrdtCodec.encodeState(doc));
          }
          const ts = FractionalOrderCrdtCodec.mergeUpdates!(updates);
          const rust = wasm.mergeBuiltinCrdt("fractional_order", updates);
          expect(Array.from(rust)).toEqual(Array.from(ts));
        },
      ),
      { numRuns: 60 },
    );
  });

  test("Rust SchemaIR declarative migrations, syncGroups and commands match TS across random rows", async () => {
    const wasm = await loadSyncbaseWasm();
    const schemaDef = defineSchema({
      version: 2,
      models: {
        Issue: m.model({
          syncGroups: ["team:{teamId}"],
          fields: {
            teamId: f.string(),
            votes: f.int(),
            tags: f.json(),
            summary: f.string(),
          },
        }),
      },
      commands: {
        vote: cmd.for("Issue", { payload: { by: f.int() }, op: cmd.increment("votes", "by") }),
        tag: cmd.for("Issue", { payload: { tag: f.string() }, op: cmd.setAdd("tags", "tag") }),
      },
    });
    const ir = compileSchemaToIR(schemaDef);
    const issueIR = ir.models.find((x) => x.name === "Issue")!;
    const voteCmd = ir.commands.find((c) => c.name === "vote")!;

    const declMigs = [
      {
        fromVersion: 1,
        toVersion: 2,
        steps: [
          { kind: "renameField" as const, model: "Issue", from: "title", to: "summary" },
          { kind: "castField" as const, model: "Issue", field: "votes", toKind: "int" as const },
          { kind: "addField" as const, model: "Issue", field: "archived", defaultValue: false },
          { kind: "recomputeSyncGroups" as const, model: "Issue", templates: ["team:{teamId}"] },
        ],
      },
    ];
    const tsReg = new MigrationRegistry(compileDeclarativeMigrations(declMigs));

    fc.assert(
      fc.property(
        fc.string({ minLength: 1, maxLength: 8 }),
        fc.constantFrom("eng", "design", "ops"),
        fc.integer({ min: -50, max: 50 }),
        fc.integer({ min: -10, max: 10 }),
        (title, teamId, votes, by) => {
          // 1. Sync groups parity
          const rowJson = JSON.stringify({ id: "i1", teamId, votes });
          const rustSg = JSON.parse(wasm.evalSyncGroups(JSON.stringify(issueIR.syncGroups), rowJson));
          expect(rustSg).toEqual([`team:${teamId}`]);

          // 2. Declarative command parity
          const rustCmd = JSON.parse(
            wasm.evalDeclarativeCommand(JSON.stringify(voteCmd), rowJson, JSON.stringify({ by })),
          );
          expect(rustCmd).toEqual({ votes: votes + by });

          // 3. Declarative row migration parity
          const inputRows: Array<{ key: RowKey; row: RowState }> = [
            {
              key: { model: "Issue", id: "i1" },
              row: {
                updatedSeq: 3,
                deletedAt: null,
                recreatedSeq: 1,
                syncGroupsSeq: 1,
                syncGroups: ["team:old"],
                fields: {
                  title: { seq: 2, kind: "scalar", value: title },
                  teamId: { seq: 1, kind: "scalar", value: teamId },
                  votes: { seq: 3, kind: "scalar", value: String(votes) },
                },
              },
            },
          ];
          const tsOut = tsReg.migrateRows(inputRows, 1, 2);
          const rustPairs = inputRows.map(({ key, row }) => [key, rowStateToRustJson(row)]);
          const rustRaw = JSON.parse(
            wasm.migrateRowsJson(JSON.stringify(rustPairs), 1, 2, JSON.stringify(declMigs)),
          ) as Array<[RowKey, any]>;
          const rustOut = rustRaw.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));

          expect(rustOut[0]!.key).toEqual(tsOut[0]!.key);
          expect(rustOut[0]!.row.syncGroups).toEqual(tsOut[0]!.row.syncGroups);
          expect(rustOut[0]!.row.fields.summary).toEqual(tsOut[0]!.row.fields.summary);
          expect(rustOut[0]!.row.fields.votes).toEqual(tsOut[0]!.row.fields.votes);
          expect(rustOut[0]!.row.fields.archived).toEqual(tsOut[0]!.row.fields.archived);
        },
      ),
      { numRuns: 50 },
    );
  });
});
