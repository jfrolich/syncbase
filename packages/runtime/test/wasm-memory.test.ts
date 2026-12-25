import { expect, test } from "bun:test";
import { Model, buildSchemaDescriptor, decodeRow, field, model } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { rid } from "../../client/test/rid.ts";

@model({ name: "Doc" })
class Doc extends Model {
  @field() accessor body = "";
}

test("deferred jobs release the decoded blocks of the segments they replace", async () => {
  const wasm = await loadSyncbaseWasm();
  const engine = new wasm.WasmEngine(JSON.stringify(buildSchemaDescriptor([Doc])));
  const memory = () => (wasm.initSync(undefined as never).memory as WebAssembly.Memory).buffer.byteLength;
  const run = (kind: string) => {
    if (engine.startJob(kind, null, null)) while (JSON.parse(engine.stepJob(1_000)).state === "running");
    while (!engine.reclaimStep(5_000));
  };
  engine.setDeferJobs(true);

  // Each round replaces a segment of about 1 MB that was just read.
  const round = (n: number) => {
    const events = Array.from({ length: 250 }, (_, i) => ({
      seq: n * 250 + i + 1,
      clientEventId: null,
      op: { op: "put", model: "Doc", id: rid(`doc-${i}`), fields: { body: { t: "String", v: `${n} ${"x".repeat(4_000)}` } }, sync_groups: [] },
    }));
    engine.applyServerBatch(JSON.stringify({ headSeq: (n + 1) * 250, rejected: [], events }));
    run("flush");
    run("compact");
    for (let i = 0; i < 250; i += 5) expect(engine.get("Doc", rid(`doc-${i}`))).toBeDefined();
  };
  for (let n = 0; n < 3; n++) round(n);
  const before = memory();
  for (let n = 3; n < 13; n++) round(n);
  engine.free();
  // Ten more rounds would add over 10 MB if the blocks stayed.
  expect(memory() - before).toBeLessThan(4 << 20);
});

test("arguments of any size arrive, also in a command that calls the engine while the memory grows", async () => {
  const wasm = await loadSyncbaseWasm();
  const schema = JSON.stringify(buildSchemaDescriptor([Doc]));
  const put = (id: string, v: string) => JSON.stringify({ op: "put", model: "Doc", id, fields: { body: { t: "String", v } } });
  const body = (engine: InstanceType<typeof wasm.WasmEngine>, id: string) => decodeRow(engine.get("Doc", id)!).fields.body;
  const outer = new wasm.WasmEngine(schema);
  const inner = new wasm.WasmEngine(schema);
  outer.registerCommand("copy", (_model: string, id: string, _row: Uint8Array | undefined, payload: string) => {
    const { v } = JSON.parse(payload) as { v: string };
    inner.applyLocal(`inner-${id}`, put(id, v));
    expect(body(inner, id)).toMatchObject({ value: v });
    return `[${put(id, v)}]`;
  });
  for (const text of ["a", "é", "中"]) {
    for (const size of [0, 31, 33, 1_400, 4_096, 4_097, 21_900, 65_536, 300_000]) {
      const [id, v] = [rid(`${text}-${size}`), text.repeat(size)];
      outer.applyLocal(id, JSON.stringify({ op: "command", model: "Doc", id, name: "copy", payload: { t: "String", v } }));
      expect(body(outer, id)).toMatchObject({ value: v });
    }
  }
  inner.free();
  outer.free();
});
