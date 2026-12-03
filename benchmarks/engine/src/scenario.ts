/**
 * One engine benchmark scenario in its own process (so RSS is its own):
 *
 *   bun benchmarks/engine/src/scenario.ts --engine ts|wasm --load hydrate|batch [--rows 50000]
 *
 * Loads `rows` synthetic issues (see `data.ts`) through `hydrateRows` or
 * `applyServerBatch` in batches of 5,000, then times reads, queries, an
 * optimistic patch and `evictRows`. The WASM engine is measured again after
 * `flushL0` ("flushed": rows read from row segments). Prints one JSON object.
 *
 * `SB_WASM_FILE=<path>` loads another build of the bundle (profiling builds,
 * other opt levels) with the committed JS glue.
 */

import { readFileSync } from "node:fs";
import path from "node:path";
import { MemoryLocalEngine, WasmLocalEngine } from "../../../packages/client/src/index.ts";
import type { LocalEngineAdapter, QuerySpec } from "../../../packages/client/src/index.ts";
import * as glue from "../../../packages/wasm/pkg/syncbase_wasm.js";
import { MODEL, STATUSES, WORDS, generateValues, idOf, putBatch, schema, snapshotRows } from "./data.ts";

function arg(name: string, fallback: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1]! : fallback;
}

const engineKind = arg("engine", "wasm") as "ts" | "wasm";
const loadKind = arg("load", "hydrate") as "hydrate" | "batch";
const ROWS = Number(arg("rows", "50000"));
const BATCH = 5000;

const pkgDir = path.resolve(import.meta.dir, "../../../packages/wasm/pkg");
const wasmFile = process.env.SB_WASM_FILE ?? path.join(pkgDir, "syncbase_wasm_bg.wasm");

type Stats = { p50Us: number; p95Us: number; n: number };

function stats(samples: number[]): Stats {
  samples.sort((a, b) => a - b);
  const at = (q: number) => +(samples[Math.min(samples.length - 1, Math.floor(samples.length * q))]! * 1000).toFixed(1);
  return { p50Us: at(0.5), p95Us: at(0.95), n: samples.length };
}

/** Warm up, then time `n` calls (sync or async) one by one. */
async function time(n: number, f: (i: number) => unknown, warmup = Math.min(n, 20)): Promise<Stats> {
  for (let i = 0; i < warmup; i++) await f(i);
  const out: number[] = [];
  for (let i = 0; i < n; i++) {
    const t0 = performance.now();
    const r = f(i);
    if (r instanceof Promise) await r;
    out.push(performance.now() - t0);
  }
  return stats(out);
}

function mem() {
  Bun.gc(true);
  const m = process.memoryUsage();
  return { rss: m.rss, heap: m.heapUsed };
}

const mb = (b: number) => +(b / 1e6).toFixed(1);

// WASM calls are timed through a proxy over the raw engine, whatever the boundary format.
const wasmCallMs = new Map<string, number>();
function timedRaw<T extends object>(raw: T): T {
  return new Proxy(raw, {
    get(target, prop, receiver) {
      const v = Reflect.get(target, prop, receiver);
      if (typeof v !== "function") return v;
      return (...args: unknown[]) => {
        const t0 = performance.now();
        try {
          return (v as (...a: unknown[]) => unknown).apply(target, args);
        } finally {
          const name = String(prop);
          wasmCallMs.set(name, (wasmCallMs.get(name) ?? 0) + performance.now() - t0);
        }
      };
    },
  });
}

let wasmMemory = null as WebAssembly.Memory | null;
function makeEngine(): LocalEngineAdapter & Record<string, any> {
  if (engineKind === "ts") return new MemoryLocalEngine(schema) as any;
  const exports = glue.initSync({ module: readFileSync(wasmFile) }) as unknown as { memory: WebAssembly.Memory };
  wasmMemory = exports.memory;
  const eng = new WasmLocalEngine(glue as any, schema) as any;
  eng._wasm = timedRaw(eng._wasm);
  return eng;
}

const values = generateValues(ROWS);
// Inputs are built before the clock starts: generating them is not engine work.
const inputs =
  loadKind === "hydrate"
    ? Array.from({ length: Math.ceil(ROWS / BATCH) }, (_, b) => snapshotRows(values, b * BATCH, Math.min(ROWS, (b + 1) * BATCH)))
    : Array.from({ length: Math.ceil(ROWS / BATCH) }, (_, b) => putBatch(values, b * BATCH, Math.min(ROWS, (b + 1) * BATCH)));

const m0 = mem();
const eng = makeEngine();
const wasmBytes0 = wasmMemory?.buffer.byteLength ?? 0;
const out: Record<string, unknown> = { engine: engineKind, load: loadKind, rows: ROWS, wasmFile: engineKind === "wasm" ? path.basename(wasmFile) : undefined };

let t = performance.now();
for (const input of inputs) {
  if (loadKind === "hydrate") await eng.hydrateRows(input as any, ROWS);
  else await eng.applyServerBatch(input as any);
}
const loadMs = performance.now() - t;
const wasmLoadMs = Array.from(wasmCallMs.values()).reduce((a, b) => a + b, 0);
out.loadMs = Math.round(loadMs);
if (engineKind === "wasm") {
  out.loadWasmMs = Math.round(wasmLoadMs);
  out.loadJsMs = Math.round(loadMs - wasmLoadMs);
  out.loadWasmCalls = Object.fromEntries(Array.from(wasmCallMs, ([k, v]) => [k, Math.round(v)]));
}
const m1 = mem();
out.rssGrowthMB = mb(m1.rss - m0.rss);
out.jsHeapGrowthMB = mb(m1.heap - m0.heap);
if (wasmMemory) out.wasmMemoryMB = mb(wasmMemory.buffer.byteLength - wasmBytes0);

const teamFilter = (i: number) => ({ type: "eq", field: "teamId", value: "t" + ((i % 4) * 5) });
/** A list group of examples/linear: a team's issues in one status, by `sortOrder`. */
const linearGroup = (i: number, limit?: number) => ({
  model: MODEL,
  filter: { type: "and", clauses: [teamFilter(i), { type: "eq", field: "status", value: STATUSES[i % STATUSES.length] }] },
  ...(limit !== undefined ? { sort: [{ field: "sortOrder", direction: "asc" }], limit } : {}),
});
const queries = {
  /** 2,500 matches (one team of 20). */
  count: (i: number) => eng.countQuery!({ model: MODEL, filter: teamFilter(i) } as unknown as QuerySpec),
  listUnsorted: (i: number) => eng.query!({ model: MODEL, filter: teamFilter(i), limit: 50 } as unknown as QuerySpec),
  listSorted: (i: number) =>
    eng.query!({ model: MODEL, filter: teamFilter(i), sort: [{ field: "priority", direction: "desc" }], limit: 50 } as unknown as QuerySpec),
  fullTextTop20: (i: number) =>
    eng.query!({
      model: MODEL,
      filter: { type: "text", field: "title", query: WORDS[(i * 13) % 300]! },
      sort: [{ field: "_score", direction: "desc" }],
      limit: 20,
    } as unknown as QuerySpec),
  scanIndex: (i: number) => eng.scanIndex(MODEL, "teamId", "t" + ((i % 4) * 5)),
  // examples/linear's list: per status group a page in manual order and a count (500 matches).
  linearGroupPage: (i: number) => eng.query!(linearGroup(i, 100) as unknown as QuerySpec),
  linearGroupCount: (i: number) => eng.countQuery!(linearGroup(i) as unknown as QuerySpec),
  // Its search box: a team's issues whose title has a word starting with what is typed.
  linearSearchPrefix: (i: number) =>
    eng.query!({
      model: MODEL,
      filter: { type: "and", clauses: [teamFilter(i), { type: "text", field: "title", query: WORDS[(i * 13) % 300]!.slice(0, 3), prefix: true }] },
      sort: [{ field: "sortOrder", direction: "asc" }],
      limit: 100,
    } as unknown as QuerySpec),
};

async function reads(tag: string) {
  // Cold: the first read of each of 5,000 rows spread over the key space; repeated: the same rows again.
  const ids = Array.from({ length: 5000 }, (_, i) => idOf((i * 7919 + 13) % ROWS));
  const cold: number[] = [];
  for (const id of ids) {
    const t0 = performance.now();
    eng.get(MODEL, id);
    cold.push(performance.now() - t0);
  }
  out[`${tag}.getCold`] = stats(cold);
  out[`${tag}.getRepeated`] = await time(20000, (i) => eng.get(MODEL, ids[i % ids.length]!));
  out[`${tag}.count2500`] = await time(40, queries.count);
  out[`${tag}.listUnsorted50of2500`] = await time(40, queries.listUnsorted);
  out[`${tag}.listSorted50of2500`] = await time(40, queries.listSorted);
  out[`${tag}.fullTextTop20`] = await time(100, queries.fullTextTop20);
  out[`${tag}.linearGroupPage100of500`] = await time(100, queries.linearGroupPage);
  out[`${tag}.linearGroupCount500`] = await time(100, queries.linearGroupCount);
  out[`${tag}.linearSearchPrefix100`] = await time(100, queries.linearSearchPrefix);
  const scanWasm0 = wasmCallMs.get("scanIndex") ?? 0;
  out[`${tag}.scanIndex2500`] = await time(20, queries.scanIndex);
  // Of which inside WASM (engine work and encoding the rows), per call; the
  // rest is decoding the rows in JS.
  if (engineKind === "wasm") out[`${tag}.scanIndex2500WasmUs`] = +((((wasmCallMs.get("scanIndex") ?? 0) - scanWasm0) / 40) * 1000).toFixed(1);
}

await reads("loaded");
out["loaded.optimisticPatch"] = await time(2000, (i) =>
  eng.applyLocal("c" + i, { op: "patch", model: MODEL, id: idOf((i * 31) % ROWS), fields: { status: STATUSES[(i + 1) % 5] } } as any),
);

const evictKeys = (from: number) => Array.from({ length: 5000 }, (_, i) => ({ model: MODEL, id: idOf(from + i * 10) }));
t = performance.now();
eng.evictRows!(evictKeys(0));
out["loaded.evict5000Ms"] = +(performance.now() - t).toFixed(1);

if (engineKind === "wasm") {
  t = performance.now();
  eng.raw.flushL0();
  out.flushL0Ms = Math.round(performance.now() - t);
  await reads("flushed");
  t = performance.now();
  eng.evictRows!(evictKeys(1));
  out["flushed.evict5000Ms"] = +(performance.now() - t).toFixed(1);
}
const m2 = mem();
out.rssEndMB = mb(m2.rss - m0.rss);
console.log(JSON.stringify(out));
