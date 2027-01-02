import { describe, expect, test } from "bun:test";
import {
  FractionalOrderCrdtCodec,
  FractionalOrderDoc,
  LwwSetCrdtCodec,
  LwwSetDoc,
  PnCounterCrdtCodec,
  PnCounterDoc,
  decodeWire,
  encodeWire,
} from "@syncbase/client";
import { cmd, compileSchemaToIR, defineSchema, f, m } from "@syncbase/schema";
import { loadSyncbaseWasm } from "@syncbase/wasm";

describe("@syncbase/wasm parity with TypeScript (SBW1, built-in CRDTs, SchemaIR)", () => {
  test("the engine's mergeBuiltinCrdt is byte-identical to TS mergeUpdates", async () => {
    const wasm = await loadSyncbaseWasm();

    const c1 = new PnCounterDoc();
    const c2 = new PnCounterDoc();
    const counterUpdates = [
      c1.increment("replica-a", 3),
      c2.increment("7", 2),
      c2.decrement("replica-b", 1.5),
      new Uint8Array(),
      c1.increment("2", 5),
    ];

    const s1 = new LwwSetDoc();
    const s2 = new LwwSetDoc();
    const setUpdates = [s1.add("bug", 10), s2.remove("bug", 20), s1.add("ui", 30), s2.add("ü-tag", 5)];

    const o1 = new FractionalOrderDoc();
    o1.moveBetween("x", null, null, 1);
    o1.moveBetween("y", "x", null, 1);
    const o2 = new FractionalOrderDoc();
    o2.mergeState(o1.toState());
    o2.moveBetween("y", null, "x", 5);
    o2.moveBetween("z", "x", null, 2_000_000_000_000);
    const orderUpdates = [FractionalOrderCrdtCodec.encodeState(o1), FractionalOrderCrdtCodec.encodeState(o2)];

    for (const [codec, updates] of [
      [PnCounterCrdtCodec, counterUpdates],
      [LwwSetCrdtCodec, setUpdates],
      [FractionalOrderCrdtCodec, orderUpdates],
    ] as const) {
      const ts = codec.mergeUpdates!(updates);
      const engine = wasm.mergeBuiltinCrdt(codec.name, updates);
      expect(Array.from(engine)).toEqual(Array.from(ts));
      // The engine's output decodes with the TS wire codec.
      expect(decodeWire(engine)).toEqual(decodeWire(ts));
    }
    expect(() => wasm.mergeBuiltinCrdt("nope", [encodeWire({})])).toThrow();
  });

  test("the engine evaluates SchemaIR sync groups and declarative commands like TS codegen", async () => {
    const wasm = await loadSyncbaseWasm();
    const ir = compileSchemaToIR(
      defineSchema({
        version: 1,
        models: {
          Team: m.model({ fields: { name: f.string() } }),
          Issue: m.model({
            syncGroups: ["team:{teamId}"],
            fields: {
              teamId: f.ref("Team"),
              votes: f.int(),
              tags: f.json(),
              log: f.string(),
            },
          }),
        },
        commands: {
          vote: cmd.for("Issue", { payload: { by: f.int() }, op: cmd.increment("votes", "by") }),
          tag: cmd.for("Issue", { payload: { tag: f.string() }, op: cmd.setAdd("tags", "tag") }),
          untag: cmd.for("Issue", { payload: { tag: f.string() }, op: cmd.setRemove("tags", "tag") }),
          note: cmd.for("Issue", { payload: { s: f.string() }, op: cmd.append("log", "s") }),
          close: cmd.for("Issue", { payload: {}, serverOnly: true }),
        },
      }),
    );
    const issue = ir.models.find((x) => x.name === "Issue")!;
    const row = { id: "i1", teamId: "eng", votes: 2, tags: ["a"], log: "x" };
    expect(JSON.parse(wasm.evalSyncGroups(JSON.stringify(issue.syncGroups), JSON.stringify(row)))).toEqual([
      "team:eng",
    ]);

    const run = (name: string, current: unknown, payload: unknown) =>
      JSON.parse(
        wasm.evalDeclarativeCommand(
          JSON.stringify(ir.commands.find((c) => c.name === name)!),
          current === null ? undefined : JSON.stringify(current),
          JSON.stringify(payload),
        ),
      );
    expect(run("vote", row, { by: 3 })).toEqual({ votes: 5 });
    expect(run("vote", null, { by: 1 })).toEqual({ votes: 1 });
    expect(run("tag", row, { tag: "b" })).toEqual({ tags: ["a", "b"] });
    expect(run("untag", row, { tag: "a" })).toEqual({ tags: [] });
    expect(run("note", row, { s: "y" })).toEqual({ log: "xy" });
    expect(run("close", row, {})).toBeNull();
  });

  test("segments use LZ4-compressed v2 blocks and still decode via range-read helpers", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = JSON.stringify({
      models: {
        Issue: {
          name: "Issue",
          fields: [{ name: "teamId", fieldType: "string", indexed: true }],
          indexes: [],
        },
      },
    });
    const rows = Array.from({ length: 200 }, (_, i) => [
      { model: "Issue", id: `issue-${String(i).padStart(4, "0")}` },
      {
        fields: {
          teamId: { seq: i + 1, value: { kind: "Scalar", data: { t: "String", v: `team-${i % 4}` } } },
          title: { seq: i + 1, value: { kind: "Scalar", data: { t: "String", v: `Repeated title text for issue ${i}` } } },
        },
        deleted_at: null,
        sync_groups: [`team:team-${i % 4}`],
        updated_seq: i + 1,
      },
    ]);
    const bytes = wasm.buildSegmentFromRows(schema, JSON.stringify(rows), "seg-1", 0, 2048);
    const footer = JSON.parse(wasm.decodeSegmentFooter(bytes));
    expect(footer.version).toBe(8);
    // Since v7: no posting blocks (queries read the search index).
    // v8: row keys prefix-compressed in data blocks.
    expect(footer.posting_blocks).toBeUndefined();
    expect(footer.schema_version).toBe(1);
    expect(footer.data_blocks.length).toBeGreaterThan(1);
    expect(footer.data_blocks.every((b: { compressed: boolean }) => b.compressed)).toBe(true);

    // The filter has 32 blocks: a wrong block or bit loses keys.
    const { seed, lanes } = JSON.parse(wasm.decodeSegmentFooter(bytes).replace(/"seed":(\d+)/, '"seed":"$1"')).key_bloom;
    const mayContain = (id: string, of: number[] | Uint32Array = Uint32Array.from(lanes)) => wasm.bloomMayContainKey(of, BigInt(seed), "Issue", id);
    const ids = rows.map(([key]) => (key as { id: string }).id);
    expect(lanes).toHaveLength(256);
    expect(ids.filter((id) => !mayContain(id) || !mayContain(id, lanes))).toEqual([]);
    expect(ids.filter((id) => mayContain(`${id}x`))).toEqual([]);
    expect([[], lanes.slice(0, 7)].map((of) => mayContain(ids[0]!, of))).toEqual([false, false]);

    const block = footer.data_blocks[0];
    const decoded = JSON.parse(
      wasm.decodeDataBlockBytes(bytes.subarray(block.offset, block.offset + block.len), block.crc32, true),
    );
    expect(decoded.length).toBe(block.row_count);
    expect(JSON.parse(wasm.readAllSegmentRows(bytes)).length).toBe(200);
  });
});
