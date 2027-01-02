import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import {
  FractionalOrderCrdtCodec,
  FractionalOrderDoc,
  LwwSetCrdtCodec,
  LwwSetDoc,
  MigrationRegistry,
  PnCounterCrdtCodec,
  PnCounterDoc,
  type RowKey,
  type RowState,
  compileDeclarativeMigrations,
  decodeRows,
  encodeRows,
  setMigrationWasm,
} from "@syncbase/client";
import { cmd, compileSchemaToIR, defineSchema, f, m } from "@syncbase/schema";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  MemoryR2Bucket,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
} from "../src/index.ts";

describe("Layer 6: WASM vs TypeScript CRDT codecs and migrations, differential (fast-check)", () => {
  test("the engine's mergeBuiltinCrdt is byte-identical to TS mergeUpdates on random PN-Counter, LWW-Set, FractionalOrder streams", async () => {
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

  test("the engine's SchemaIR declarative migrations, syncGroups and commands match TS across random rows", async () => {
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
    setMigrationWasm(wasm);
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
          const rustOut = decodeRows(wasm.migrateRowsFrame(encodeRows(inputRows), 1, 2, JSON.stringify(declMigs)));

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

  test("the engine spells every number as JavaScript does", async () => {
    const wasm = (await loadSyncbaseWasm()) as any;
    const step = JSON.stringify([{ fromVersion: 1, toVersion: 2, steps: [{ kind: "castField", model: "N", field: "n", toKind: "string" }] }]);
    const bits = new DataView(new ArrayBuffer(8));
    const word = () => Math.floor(Math.random() * 2 ** 32);
    const anyDouble = () => {
      bits.setUint32(0, word());
      bits.setUint32(4, word());
      return bits.getFloat64(0);
    };
    // Where the spacing of doubles is close to a power of ten, two short spellings are often equally close.
    const nearATie = () => (word() * 2 ** 21 + (word() >>> 11)) / 2 ** (word() % 60);
    for (let round = 0; round < 40; round++) {
      const numbers = Array.from({ length: 25_000 }, (_, i) => (i % 2 ? anyDouble() : nearATie())).filter(Number.isFinite);
      const rows = numbers.map((value, i) => ({
        key: { model: "N", id: String(i) },
        row: { updatedSeq: 1, deletedAt: null, recreatedSeq: 1, syncGroupsSeq: 1, syncGroups: [], fields: { n: { seq: 1, kind: "scalar" as const, value } } },
      }));
      const spelled = decodeRows(wasm.migrateRowsFrame(encodeRows(rows), 1, 2, step)).map((r) => (r.row.fields.n as { value: unknown }).value);
      expect(spelled).toEqual(numbers.map(String));
    }
  }, 60_000);
});
