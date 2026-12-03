/**
 * Query results across the worker -> main thread hop (RFC 0004):
 *
 *   bun benchmarks/engine/src/boundary.ts [--rows 50000]
 *
 * A worker holds a WASM engine with `rows` issues. The main thread asks for
 * 50-row and 2,500-row results of an indexed equality query and receives
 * either the engine's binary query frame (transferred, decoded on the main
 * thread) or decoded objects (structured clone). Reports, per size and mode,
 * the round trip (post -> result usable on the main thread) and the main
 * thread's own share: frame decode, or for clones an estimate from
 * `structuredClone` of the same objects (serialize + deserialize, so an upper
 * bound on the deserialize the main thread pays). Prints one JSON object.
 */

import { queryResultFromFrame } from "../../../packages/client/src/engine-binding.ts";

function arg(name: string, fallback: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1]! : fallback;
}
const rows = arg("rows", "50000");

const worker = new Worker(new URL("./boundary-worker.ts", import.meta.url).href, {
  env: { ...process.env, SB_BOUNDARY_ROWS: rows },
} as WorkerOptions);
await new Promise<void>((resolve) => {
  worker.onmessage = (ev) => ev.data.ready && resolve();
});

type Reply = { id: number; queryMs: number; frame?: Uint8Array; result?: unknown };
let pending: ((r: Reply) => void) | null = null;
worker.onmessage = (ev: MessageEvent<Reply>) => pending?.(ev.data);
const ask = (id: number, limit: number, mode: "frame" | "clone") =>
  new Promise<Reply>((resolve) => {
    pending = resolve;
    worker.postMessage({ id, limit, mode });
  });

const p = (xs: number[], q: number) => +[...xs].sort((a, b) => a - b)[Math.floor(xs.length * q)]!.toFixed(3);
const out: Record<string, unknown> = { rows: Number(rows) };
for (const limit of [50, 2500]) {
  for (const mode of ["frame", "clone"] as const) {
    const n = limit === 50 ? 400 : 60;
    const rt: number[] = [];
    const main: number[] = [];
    const worker: number[] = [];
    let bytes = 0;
    for (let i = -10; i < n; i++) {
      const t0 = performance.now();
      const r = await ask(i + 10, limit, mode);
      let mainMs: number;
      if (mode === "frame") {
        const t1 = performance.now();
        const res = queryResultFromFrame(r.frame!);
        mainMs = performance.now() - t1;
        if (res.hits.length !== limit) throw new Error(`got ${res.hits.length} hits`);
        bytes = r.frame!.byteLength;
      } else {
        const t1 = performance.now();
        structuredClone(r.result);
        mainMs = performance.now() - t1;
      }
      const total = performance.now() - t0;
      if (i < 0) continue;
      rt.push(total);
      main.push(mainMs);
      worker.push(r.queryMs);
    }
    out[`${limit}.${mode}`] = {
      roundTripP50Ms: p(rt, 0.5),
      roundTripP95Ms: p(rt, 0.95),
      mainThreadP50Ms: p(main, 0.5),
      workerQueryP50Ms: p(worker, 0.5),
      ...(mode === "frame" ? { frameBytes: bytes } : {}),
    };
  }
}
console.log(JSON.stringify(out));
worker.terminate();
