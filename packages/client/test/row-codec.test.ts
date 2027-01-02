import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type FieldEntry,
  type RowState,
  type RustWasmModule,
  type SchemaDescriptor,
  decodeRow,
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

describe("row codec", () => {
  // fast-check seed 570067444: fields "0" and "" (a JS object lists the integer-like "0"
  // first; the engine writes "" first), and characters whose UTF-16 and UTF-8 orders differ.
  test("fields and sync groups are written in the engine's byte order, whatever the object order", async () => {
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
