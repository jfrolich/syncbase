/**
 * Worker half of `boundary.ts`: a WASM engine with `rows` issues that answers
 * `{ id, limit, mode }` with the query result either as the engine's binary
 * query frame (transferred) or as decoded `QueryResult` objects (structured clone).
 */

import type { QuerySpec, RustWasmModule } from "../../../packages/client/src/index.ts";
import { queryResultFromFrame } from "../../../packages/client/src/engine-binding.ts";
import { toWireQuerySpec } from "../../../packages/client/src/query-types.ts";
import { RustEngine } from "../../../packages/runtime/src/rust-engine.ts";
import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import { MODEL, generateValues, schema, snapshotRows } from "./data.ts";

declare const self: Worker;

const rows = Number(process.env.SB_BOUNDARY_ROWS ?? "50000");
const wasm = await loadSyncbaseWasm();
const eng = new RustEngine(wasm as unknown as RustWasmModule, schema as never);
const values = generateValues(rows);
for (let b = 0; b < rows; b += 5000) await eng.hydrateRows(snapshotRows(values, b, Math.min(rows, b + 5000)), rows);
const raw = (eng as unknown as { raw: { query(spec: string, cursor: null): Uint8Array } }).raw;

self.onmessage = (ev: MessageEvent<{ id: number; limit: number; mode: "frame" | "clone" }>) => {
  const { id, limit, mode } = ev.data;
  const spec = { model: MODEL, filter: { type: "eq", field: "teamId", value: "t" + (id % 20) }, limit } as unknown as QuerySpec;
  const t0 = performance.now();
  const frame = raw.query(JSON.stringify(toWireQuerySpec(spec)), null);
  const queryMs = performance.now() - t0;
  if (mode === "frame") {
    self.postMessage({ id, queryMs, frame }, [frame.buffer]);
  } else {
    self.postMessage({ id, queryMs, result: queryResultFromFrame(frame) });
  }
};
self.postMessage({ ready: true });
