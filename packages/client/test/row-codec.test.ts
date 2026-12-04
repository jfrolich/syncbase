import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type FieldEntry,
  type RowState,
  type RustWasmModule,
  type SchemaDescriptor,
  decodeRow,
  decodeRows,
  encodeRow,
  encodeRows,
} from "../src/index.ts";

const schema = {
  models: {
    M: {
      name: "M",
      loadStrategy: "instant",
      fields: [{ name: "s", fieldType: "string", indexed: true, lazy: false }],
      indexes: [],
    },
  },
} as unknown as SchemaDescriptor;

const seq = fc.integer({ min: 0, max: Number.MAX_SAFE_INTEGER });
const scalar = fc.oneof(
  fc.constant(null),
  fc.boolean(),
  fc.integer({ min: Number.MIN_SAFE_INTEGER, max: Number.MAX_SAFE_INTEGER }),
  fc.double({ noNaN: true, noDefaultInfinity: true }).filter((d) => !Number.isInteger(d)),
  fc.string({ unit: "grapheme" }),
  fc.uint8Array({ maxLength: 8 }),
  fc.dictionary(fc.string({ maxLength: 4 }), fc.integer(), { maxKeys: 2 }),
);
const crdt = fc.record({
  checkpoint: fc.uint8Array({ maxLength: 8 }),
  checkpointCoveredSeq: seq,
  updates: fc.array(fc.record({ seq, bytes: fc.uint8Array({ maxLength: 4 }) }), { maxLength: 3 }),
});
const entry: fc.Arbitrary<FieldEntry> = fc.oneof(
  fc.record({ seq, kind: fc.constant("scalar" as const), value: scalar }),
  fc.record({ seq, kind: fc.constant("crdt" as const), value: crdt }),
);
const row: fc.Arbitrary<RowState> = fc
  .record({
    fields: fc.dictionary(fc.string({ unit: "grapheme", maxLength: 6 }), entry, { maxKeys: 4 }),
    deletedAt: fc.option(seq, { nil: null }),
    recreatedSeq: seq,
    syncGroupsSeq: seq,
    syncGroups: fc.uniqueArray(fc.string({ maxLength: 6 }), { maxLength: 3 }).map((g) => [...g].sort()),
    updatedSeq: seq,
    incomplete: fc.boolean(),
    partition: fc.option(fc.string({ unit: "grapheme", maxLength: 4 }), { nil: undefined }),
  })
  // The flag and the partition are only present when set (as the decoder reads them).
  .map(({ incomplete, partition, ...r }): RowState => ({ ...r, ...(incomplete ? { incomplete: true } : {}), ...(partition !== undefined ? { partition } : {}) }));
const id = fc.string({ unit: "grapheme", minLength: 1, maxLength: 8 });


describe("row codec", () => {
  test("TypeScript encode and decode round-trip", () => {
    fc.assert(
      fc.property(fc.array(fc.tuple(id, row), { maxLength: 5 }), (rows) => {
        const input = rows.map(([i, r]) => ({ key: { model: "M", id: i }, row: r }));
        expect(decodeRows(encodeRows(input))).toEqual(input);
        for (const { row: r } of input) expect(decodeRow(encodeRow(r))).toEqual(r);
      }),
      { numRuns: 300 },
    );
  });

  test("rows written by TypeScript read back from Rust byte for byte", async () => {
    const wasm = await loadSyncbaseWasm();
    fc.assert(
      fc.property(fc.uniqueArray(fc.tuple(id, row), { maxLength: 5, selector: ([i]) => i }), (rows) => {
        const engine = new (wasm as unknown as RustWasmModule).WasmEngine(JSON.stringify(schema));
        const input = rows.map(([i, r]) => ({ key: { model: "M", id: i }, row: r }));
        engine.hydrateRows(encodeRows(input));
        for (const { key, row: r } of input) {
          const raw = engine.getRawConfirmed!(key.model, key.id)!;
          expect(decodeRow(raw)).toEqual(r);
          // TypeScript writes fields and sync groups in Rust's (byte) order: the same bytes.
          expect(raw).toEqual(encodeRow(r));
        }
        engine.free?.();
      }),
      { numRuns: 200 },
    );
  });

  // fast-check seed 570067444: fields "0" and "" (a JS object lists the integer-like "0"
  // first; Rust writes "" first), and characters whose UTF-16 and UTF-8 orders differ.
  test("fields and sync groups are written in Rust's byte order, whatever the object order", async () => {
    const wasm = await loadSyncbaseWasm();
    const e = (v: unknown): FieldEntry => ({ seq: 1, kind: "scalar", value: v }) as FieldEntry;
    const rows: RowState[] = [
      { fields: { "": e(1), "0": e(2) }, deletedAt: null, recreatedSeq: 0, syncGroupsSeq: 0, syncGroups: [], updatedSeq: 1 },
      { fields: { "\u{1F600}": e(1), "\uFF61": e(2), b: e(3), "10": e(4), "9": e(5) }, deletedAt: null, recreatedSeq: 0, syncGroupsSeq: 1, syncGroups: ["\u{1F600}", "\uFF61", "a"], updatedSeq: 1 },
    ];
    expect(Object.keys(rows[0]!.fields)).toEqual(["0", ""]);
    const engine = new (wasm as unknown as RustWasmModule).WasmEngine(JSON.stringify(schema));
    engine.hydrateRows(encodeRows(rows.map((row, i) => ({ key: { model: "M", id: `r${i}` }, row }))));
    rows.forEach((row, i) => {
      const raw = engine.getRawConfirmed!("M", `r${i}`)!;
      expect(encodeRow(row)).toEqual(raw);
      // Groups come back in byte order ("\uFF61" before the astral "\u{1F600}"; UTF-16 sorts them the other way).
      expect(decodeRow(raw)).toEqual({ ...row, syncGroups: i === 0 ? [] : ["a", "\uFF61", "\u{1F600}"] });
    });
    engine.free?.();
  });
});
