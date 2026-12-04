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
 * 3. worst queue delay of a query issued every 2 ms, with a server write
 *    landing every 5 ms, while a flushL0, a memtable checkpoint, an
 *    eviction of 5,000 flushed rows, an index merge, a compaction and a
 *    50k-row hydration (one request, merged by the host in slices) run; jobs run as the host runs them
 *    (resumable, steps of about 4 ms through its queue);
 * 4. the longest single engine call observed, per job kind its longest step;
 * 5. a read right after a job publishes (RFC 0004 Phase 2b): the first query
 *    of each of 8 teams after a flush of 20,000 memtable rows, and after an
 *    eviction of 5,000 flushed rows (cold blocks of the new segments), then
 *    the same query again (warm).
 * Writes `results/<label>-worker.json` and `.md`. Chrome is not measured
 * (RFC 0004 Phase 3).
 */
import { writeFileSync } from "node:fs";
import path from "node:path";
import { LiveHostClient, type LiveSubscribeRequest, type QuerySpec, type SharedPortLike } from "../../../packages/client/src/index.ts";
import { MODEL, STATUSES, WORDS, idOf } from "./data.ts";

const arg = (n: string, d: string) => {
  const i = process.argv.indexOf(`--${n}`);
  return i >= 0 ? process.argv[i + 1]! : d;
};
const ROWS = Number(arg("rows", "50000"));
const label = arg("label", "rfc0004-phase1b");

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
/** A list group of examples/linear: team `t<5k>`'s issues in one status, by `sortOrder`. */
const linearGroup = (k: number, status: string, limit?: number) =>
  ({
    model: MODEL,
    filter: { type: "and", clauses: [team(k), { type: "eq", field: "status", value: status }] },
    ...(limit !== undefined ? { sort: [{ field: "sortOrder", direction: "asc" }], limit } : {}),
  }) as unknown as QuerySpec;
const QUERIES: Record<string, (i: number) => Omit<LiveSubscribeRequest, "subId">> = {
  count2500: (i) => ({ spec: { model: MODEL, filter: team(i) } as unknown as QuerySpec, mode: "count" }),
  listUnsorted50of2500: (i) => ({ spec: { model: MODEL, filter: team(i), limit: 50 } as unknown as QuerySpec, mode: "rows" }),
  listSorted50of2500: (i) => ({ spec: { model: MODEL, filter: team(i), sort: [{ field: "priority", direction: "desc" }], limit: 50 } as unknown as QuerySpec, mode: "rows" }),
  fullTextTop20: (i) => ({ spec: { model: MODEL, filter: { type: "text", field: "title", query: WORDS[(i * 13) % 300]! }, sort: [{ field: "_score", direction: "desc" }], limit: 20 } as unknown as QuerySpec, mode: "rows" }),
  point: (i) => ({ spec: { model: MODEL } as QuerySpec, mode: "get", ids: [idOf((i * 7919) % ROWS)] }),
  // examples/linear's list: per status group a page in manual order and a count.
  linearGroupPage100of500: (i) => ({ spec: linearGroup(i % 4, STATUSES[i % 5]!, 100), mode: "rows" }),
  linearGroupCount500: (i) => ({ spec: linearGroup(i % 4, STATUSES[i % 5]!), mode: "count" }),
  linearSearchPrefix100: (i) => ({
    spec: {
      model: MODEL,
      filter: { type: "and", clauses: [team(i), { type: "text", field: "title", query: WORDS[(i * 13) % 300]!.slice(0, 3), prefix: true }] },
      sort: [{ field: "sortOrder", direction: "asc" }],
      limit: 100,
    } as unknown as QuerySpec,
    mode: "rows",
  }),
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
/**
 * examples/linear's list of team t0: per status a page of 100 in manual order and a count. The
 * writes below move a row of t0 between statuses: two pages and two counts change per write.
 */
const linearScreen: Array<Omit<LiveSubscribeRequest, "subId">> = STATUSES.flatMap((st) => [
  { spec: linearGroup(0, st, 100), mode: "rows" as const },
  { spec: linearGroup(0, st), mode: "count" as const },
]);
async function writes(tag: string, offset: number, subscriptions = screen) {
  const subs = subscriptions.map((s) => client.subscribe(s));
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
await writes("memtable.linear", 2, linearScreen);

/** Worst delay of a query issued every 2 ms, with a server write every 5 ms, while `job` runs. */
async function queueDelay(job: Record<string, unknown>): Promise<{ jobMs: number; worstQueryMs: number; queries: number; writes: number }> {
  // Start warm: the setup before a window (a flush, a rewrite of the memtable) leaves cold
  // caches, and the first read after it is not the job's cost. Reads after the job publishes
  // inside the window are cold and are counted.
  for (let i = 0; i < 8; i++) await roundTrip(QUERIES.listSorted50of2500!(i));
  const delays: number[] = [];
  const slow: Array<{ t0: number; ms: number }> = [];
  const started = performance.now();
  let running = true;
  let writes = 0;
  const writer = (async () => {
    while (running) {
      await bench({ bench: "writeQuick", n: writes++ });
      await new Promise((r) => setTimeout(r, 5));
    }
  })();
  const pump = (async () => {
    let i = 0;
    while (running) {
      const t0 = performance.now();
      const ms = await roundTrip(QUERIES.listSorted50of2500!(i++));
      delays.push(ms);
      if (process.env.DIAG && ms > Number(process.env.DIAG_MS ?? 8)) slow.push({ t0, ms });
      await new Promise((r) => setTimeout(r, 2));
    }
  })();
  await new Promise((r) => setTimeout(r, 10));
  const r = await bench({ bench: "job", ...job });
  running = false;
  await pump;
  await writer;
  // DIAG=1: each query slower than DIAG_MS (default 8) with the engine calls it waited behind (its
  // own included), relative to its send; fetched after the window so the trace does not move it.
  if (process.env.DIAG) {
    // Where the window went: engine time per call kind, and what is left (host JavaScript, idle).
    const at = performance.timeOrigin + started;
    const { calls } = await bench({ bench: "trace", from: at, to: at + r.ms + 10 });
    const by: Record<string, number> = {};
    for (const c of calls) by[c.name] = (by[c.name] ?? 0) + c.ms;
    const busy = Object.values(by).reduce((a, b) => a + b, 0);
    const top = Object.entries(by).sort((a, b) => b[1] - a[1]).slice(0, 6).map(([k, v]) => `${k} ${v.toFixed(0)}`);
    console.error(`DIAG window ${JSON.stringify(job)}: ${(r.ms + 10).toFixed(0)} ms, engine ${busy.toFixed(0)} ms (${top.join(", ")}), ${calls.length} calls`);
  }
  for (const { t0, ms } of slow) {
    console.error(`DIAG slow query ${ms.toFixed(1)} ms at +${(t0 - started).toFixed(0)} ms (${JSON.stringify(job)})`);
    const at = performance.timeOrigin + t0;
    const { calls } = await bench({ bench: "trace", from: at, to: at + ms });
    for (const c of calls) console.error(`  +${(c.at - at).toFixed(2)} ${c.name} ${c.ms.toFixed(2)} ms${c.job ? ` job=${c.job}` : ""}${c.phase ? ` phase=${c.phase}` : ""}`);
  }
  return { jobMs: +r.ms.toFixed(1), worstQueryMs: pct(delays, 1), queries: delays.length, writes };
}

out["delay.flushL0"] = await queueDelay({ job: "flushL0" });
await queries("flushed");
await writes("flushed", 1);
await writes("flushed.linear", 3, linearScreen);
await bench({ bench: "job", job: "memtable", rows: 20000 });
out["delay.checkpoint"] = await queueDelay({ job: "checkpoint" });
await bench({ bench: "job", job: "flushL0" });
out["delay.evict5000Flushed"] = await queueDelay({ job: "evict5000", from: 1 });
out["delay.indexMerge"] = await queueDelay({ job: "indexMerge" });
await bench({ bench: "job", job: "memtable", rows: 20000 });
await bench({ bench: "job", job: "flushL0" });
out["delay.compaction"] = await queueDelay({ job: "compact" });
/** First query of each of 8 teams right after `job` publishes, then the same query again. */
async function coldAfterPublish(job: Record<string, unknown>): Promise<{ cold: ReturnType<typeof sum>; warm: ReturnType<typeof sum> }> {
  await bench({ bench: "job", ...job });
  const cold: number[] = [];
  const warm: number[] = [];
  for (let i = 0; i < 8; i++) {
    cold.push(await roundTrip(QUERIES.listSorted50of2500!(i)));
    warm.push(await roundTrip(QUERIES.listSorted50of2500!(i)));
  }
  return { cold: sum(cold), warm: sum(warm) };
}
await bench({ bench: "job", job: "memtable", rows: 20000 });
out["coldAfterPublish.flushL0"] = await coldAfterPublish({ job: "flushL0" });
out["coldAfterPublish.evict5000Flushed"] = await coldAfterPublish({ job: "evict5000", from: 2 });
await bench({ bench: "prepare", rows: ROWS });
out["delay.hydrate50k"] = await queueDelay({ job: "hydrate", rows: ROWS });
const finalStats = await bench({ bench: "stats", reset: false });
out.longestEngineCallMs = Object.fromEntries(Object.entries(finalStats.longest).map(([k, v]) => [k, +(v as number).toFixed(1)]));
out.jobSteps = finalStats.steps;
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
  "| job running | job | worst query delay | queries issued | writes landed |",
  "| --- | --- | --- | --- | --- |",
  ...Object.keys(out).filter((k) => k.startsWith("delay.")).map((k) => {
    const v = out[k] as any;
    return `| ${k.slice(6)} | ${v.jobMs} ms | ${v.worstQueryMs} ms | ${v.queries} | ${v.writes} |`;
  }),
  "",
  "| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |",
  "| --- | --- | --- | --- | --- |",
  ...Object.keys(out).filter((k) => k.startsWith("coldAfterPublish.")).map((k) => {
    const v = out[k] as any;
    return `| after ${k.slice(17)} | ${v.cold.p50} ms | ${v.cold.max} ms | ${v.warm.p50} ms | ${v.warm.max} ms |`;
  }),
  "",
  `Longest single engine call per kind (ms; \`step.<job>\` is the longest step of that job): ${JSON.stringify(out.longestEngineCallMs)}`,
  "",
  `Job steps taken: ${JSON.stringify(out.jobSteps)}`,
  "",
].join("\n");
writeFileSync(path.join(dir, `${label}-worker.md`), md);
console.log(md);
