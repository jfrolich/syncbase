/**
 * Worker latency of the engine host (RFC 0004 sections 10.2 and 10.3):
 * `serveSyncbaseHost` in a real Bun Worker, a `LiveHostClient` on the main
 * thread, 50k issues of about 1 KB.
 *
 *   bun benchmarks/engine/src/worker-latency.ts [--rows 50000] [--label rfc0004-phase1]
 *
 * Measures, end to end (subscribe message to the result's update frame on
 * the main thread, both postMessage hops included):
 * 1. query latency of the 10.2 queries, in memory and flushed (p50 / p95);
 * 2. one server write re-running the affected subscriptions of a screen of
 *    10 subscriptions (in-worker time and end to end), and the share of
 *    subscriptions re-run per change;
 * 3. worst queue delay of a query issued every 2 ms while a flushL0, a
 *    memtable checkpoint, an eviction of 5,000 flushed rows, a compaction
 *    and a 50k-row hydration (slices of 500) run;
 * 4. the longest single engine call observed.
 * Writes `results/<label>-worker.json` and `.md`. Chrome is not measured
 * (RFC 0004 Phase 3).
 */
import { writeFileSync } from "node:fs";
import path from "node:path";
import { LiveHostClient, type LiveSubscribeRequest, type QuerySpec, type SharedPortLike } from "../../../packages/client/src/index.ts";
import { MODEL, WORDS, idOf } from "./data.ts";

const arg = (n: string, d: string) => {
  const i = process.argv.indexOf(`--${n}`);
  return i >= 0 ? process.argv[i + 1]! : d;
};
const ROWS = Number(arg("rows", "50000"));
const label = arg("label", "rfc0004-phase1");

const worker = new Worker(new URL("./worker-latency-worker.ts", import.meta.url).href);
const benchWaiters = new Map<number, (d: any) => void>();
let benchId = 1;
let ready!: () => void;
const readyP = new Promise<void>((r) => (ready = r));
const listeners = new Set<(ev: { data: unknown }) => void>();
worker.addEventListener("message", (ev: MessageEvent) => {
  const d = ev.data as any;
  if (d && typeof d === "object" && "bench" in d) {
    if (d.bench === "ready") ready();
    else benchWaiters.get(d.id)?.(d);
    return;
  }
  for (const l of listeners) l({ data: d });
});
const port: SharedPortLike = {
  postMessage: (d) => worker.postMessage(d),
  addEventListener: (_t, l) => listeners.add(l),
  removeEventListener: (_t, l) => listeners.delete(l),
};
const bench = (msg: Record<string, unknown>): Promise<any> => {
  const id = benchId++;
  return new Promise((r) => {
    benchWaiters.set(id, r);
    worker.postMessage({ ...msg, id });
  });
};
await readyP;
const client = new LiveHostClient(port);

const pct = (xs: number[], q: number) => +[...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor(xs.length * q))]!.toFixed(2);
const sum = (xs: number[]) => ({ p50: pct(xs, 0.5), p95: pct(xs, 0.95), max: pct(xs, 1) });

/** Subscribe, wait for the result, unsubscribe: the round trip in ms. */
function roundTrip(req: Omit<LiveSubscribeRequest, "subId">): Promise<number> {
  return new Promise((resolve) => {
    const t = performance.now();
    let sub = 0;
    const off = client.onUpdate((h) => {
      if (h.results?.some((r) => r.subId === sub)) {
        off();
        client.unsubscribe(sub);
        resolve(performance.now() - t);
      }
    });
    sub = client.subscribe(req);
  });
}

const team = (i: number) => ({ type: "eq", field: "teamId", value: "t" + ((i % 4) * 5) });
const QUERIES: Record<string, (i: number) => Omit<LiveSubscribeRequest, "subId">> = {
  count2500: (i) => ({ spec: { model: MODEL, filter: team(i) } as unknown as QuerySpec, mode: "count" }),
  listUnsorted50of2500: (i) => ({ spec: { model: MODEL, filter: team(i), limit: 50 } as unknown as QuerySpec, mode: "rows" }),
  listSorted50of2500: (i) => ({ spec: { model: MODEL, filter: team(i), sort: [{ field: "priority", direction: "desc" }], limit: 50 } as unknown as QuerySpec, mode: "rows" }),
  fullTextTop20: (i) => ({ spec: { model: MODEL, filter: { type: "text", field: "title", query: WORDS[(i * 13) % 300]! }, sort: [{ field: "_score", direction: "desc" }], limit: 20 } as unknown as QuerySpec, mode: "rows" }),
  point: (i) => ({ spec: { model: MODEL } as QuerySpec, mode: "get", ids: [idOf((i * 7919) % ROWS)] }),
};

const out: Record<string, unknown> = { rows: ROWS, bun: Bun.version };
out.loadMs = Math.round((await bench({ bench: "load", rows: ROWS })).ms);

async function queries(tag: string) {
  for (const [name, q] of Object.entries(QUERIES)) {
    const xs: number[] = [];
    for (let i = 0; i < 60; i++) {
      const ms = await roundTrip(q(i));
      if (i >= 10) xs.push(ms);
    }
    out[`${tag}.${name}`] = sum(xs);
  }
}
await queries("memtable");

// A screen of 10 subscriptions on one tab (lists, counts, a search, point reads).
const screen: Array<Omit<LiveSubscribeRequest, "subId">> = [
  QUERIES.listSorted50of2500!(0), QUERIES.listUnsorted50of2500!(1), QUERIES.count2500!(0), QUERIES.count2500!(2),
  QUERIES.fullTextTop20!(3), QUERIES.listSorted50of2500!(2), QUERIES.point!(1), QUERIES.point!(2),
  { spec: { model: MODEL, filter: { type: "and", clauses: [team(0), { type: "eq", field: "status", value: "todo" }] }, sort: [{ field: "priority" }], limit: 50 } as unknown as QuerySpec, mode: "rows" },
  { spec: { model: MODEL, filter: team(3), sort: [{ field: "priority", direction: "desc" }], limit: 25 } as unknown as QuerySpec, mode: "ids" },
];
async function writes(tag: string, offset: number) {
  const subs = screen.map((s) => client.subscribe(s));
  await new Promise((r) => setTimeout(r, 200));
  await bench({ bench: "stats", reset: true });
  const inWorker: number[] = [];
  const e2e: number[] = [];
  for (let n = 0; n < 220; n++) {
    const t = performance.now();
    const r = await bench({ bench: "write", n, offset });
    if (n >= 20) {
      inWorker.push(r.applyMs + r.rerunMs);
      e2e.push(performance.now() - t);
    }
  }
  const { stats } = await bench({ bench: "stats", reset: true });
  out[`${tag}.writeAndRerun10Subs`] = sum(inWorker);
  out[`${tag}.writeAndRerun10SubsEndToEnd`] = sum(e2e);
  out[`${tag}.rerunShare`] = +(stats.marked / Math.max(1, stats.subsAtChanges)).toFixed(3);
  out[`${tag}.footprintStats`] = stats;
  for (const s of subs) client.unsubscribe(s);
}
await writes("memtable", 0);

/** Worst delay of a query issued every 2 ms while `job` runs. */
async function queueDelay(job: Record<string, unknown>): Promise<{ jobMs: number; worstQueryMs: number; queries: number }> {
  const delays: number[] = [];
  let running = true;
  const pump = (async () => {
    let i = 0;
    while (running) {
      const ms = await roundTrip(QUERIES.listSorted50of2500!(i++));
      delays.push(ms);
      await new Promise((r) => setTimeout(r, 2));
    }
  })();
  await new Promise((r) => setTimeout(r, 10));
  const r = await bench({ bench: "job", ...job });
  running = false;
  await pump;
  return { jobMs: +r.ms.toFixed(1), worstQueryMs: pct(delays, 1), queries: delays.length };
}

out["delay.flushL0"] = await queueDelay({ job: "flushL0" });
await queries("flushed");
await writes("flushed", 1);
await bench({ bench: "job", job: "memtable", rows: 20000 });
out["delay.checkpoint"] = await queueDelay({ job: "checkpoint" });
await bench({ bench: "job", job: "flushL0" });
out["delay.evict5000Flushed"] = await queueDelay({ job: "evict5000", from: 1 });
out["delay.compaction"] = await queueDelay({ job: "compact" });
await bench({ bench: "prepare", rows: ROWS });
out["delay.hydrate50k"] = await queueDelay({ job: "hydrate", rows: ROWS });
out.longestEngineCallMs = Object.fromEntries(Object.entries((await bench({ bench: "stats", reset: false })).longest).map(([k, v]) => [k, +(v as number).toFixed(1)]));
worker.terminate();

const dir = path.join(import.meta.dir, "../results");
writeFileSync(path.join(dir, `${label}-worker.json`), JSON.stringify(out, null, 2) + "\n");
const row = (k: string) => {
  const v = out[k] as any;
  return v && typeof v === "object" && "p95" in v ? `| ${k} | ${v.p50} ms | ${v.p95} ms | ${v.max} ms |` : "";
};
const md = [
  `# Engine host worker latency: ${label}`,
  "",
  `${ROWS} issues of about 1 KB, \`serveSyncbaseHost\` in a Bun ${Bun.version} Worker, \`LiveHostClient\` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: ${out.loadMs} ms. Chrome is not measured (Phase 3).`,
  "",
  "| measurement | p50 | p95 | max |",
  "| --- | --- | --- | --- |",
  ...Object.keys(out).map(row).filter(Boolean),
  "",
  `Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable ${out["memtable.rerunShare"]}, flushed ${out["flushed.rerunShare"]}.`,
  "",
  "| job running | job | worst query delay | queries issued |",
  "| --- | --- | --- | --- |",
  ...Object.keys(out).filter((k) => k.startsWith("delay.")).map((k) => {
    const v = out[k] as any;
    return `| ${k.slice(6)} | ${v.jobMs} ms | ${v.worstQueryMs} ms | ${v.queries} |`;
  }),
  "",
  `Longest single engine call per kind (ms): ${JSON.stringify(out.longestEngineCallMs)}`,
  "",
].join("\n");
writeFileSync(path.join(dir, `${label}-worker.md`), md);
console.log(md);
