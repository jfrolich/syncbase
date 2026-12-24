import { expect, test } from "bun:test";
import { Model, buildSchemaDescriptor, field, model } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";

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
      op: { op: "put", model: "Doc", id: `doc-${i}`, fields: { body: { t: "String", v: `${n} ${"x".repeat(4_000)}` } }, sync_groups: [] },
    }));
    engine.applyServerBatch(JSON.stringify({ headSeq: (n + 1) * 250, rejected: [], events }));
    run("flush");
    run("compact");
    for (let i = 0; i < 250; i += 5) expect(engine.get("Doc", `doc-${i}`)).toBeDefined();
  };
  for (let n = 0; n < 3; n++) round(n);
  const before = memory();
  for (let n = 3; n < 13; n++) round(n);
  engine.free();
  // Ten more rounds would add over 10 MB if the blocks stayed.
  expect(memory() - before).toBeLessThan(4 << 20);
});
