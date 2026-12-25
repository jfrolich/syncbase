/**
 * Engine host in a Bun Worker for `worker-latency.ts`: `serveSyncbaseHost`
 * (the worker entry an app bundles) plus benchmark controls, which carry a
 * `bench` key and no `type`, so the host ignores them.
 */
import { encodeRows, serveSyncbaseHost } from "../../../packages/client/src/index.ts";
import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import { MODEL, STATUSES, generateValues, idOf, schema, snapshotRows } from "./data.ts";

const wasm = await loadSyncbaseWasm();
const host = serveSyncbaseHost({ schema, dbName: "bench", loadWasm: () => wasm as never, opfsOptions: { getOpfsRoot: async () => null } });
const engine = (await (host as unknown as { liveEngine(): Promise<any> }).liveEngine()) as any;
// DIAG=1: log engine calls over 6 ms with the running job, and keep the last engine calls
// (wall clock start, length, job, the phase a job step started in) for `trace` (a slow query's
// window, printed by worker-latency.ts).
type Call = { name: string; at: number; ms: number; job: string; phase?: string };
const calls: Call[] = [];
if (process.env.DIAG) {
  const proto = Object.getPrototypeOf(engine);
  for (const name of Object.getOwnPropertyNames(proto)) {
    const f = proto[name];
    if (typeof f !== "function" || name === "constructor" || name === "jobKind") continue;
    engine[name] = function (...args: unknown[]) {
      const job = proto.jobKind.call(engine) ?? "";
      const t = performance.now();
      const out = f.apply(engine, args);
      const ms = performance.now() - t;
      const call: Call = { name, at: performance.timeOrigin + t, ms, job };
      if (name === "stepJob" && typeof out === "string") call.phase = (JSON.parse(out) as { phase?: string }).phase;
      calls.push(call);
      if (calls.length > 40000) calls.splice(0, 20000);
      if (ms > 6) console.error(`DIAG ${name} ${ms.toFixed(1)} ms job=${job}`);
      return out;
    };
  }
}
const scope0 = globalThis as unknown as { addEventListener(t: string, l: (ev: { data: any }) => void): void };
// DIAG=1: when each tab message reached the worker (before the host's listener runs).
if (process.env.DIAG) {
  scope0.addEventListener("message", (ev) => {
    const d = ev.data;
    if (d && typeof d === "object" && !("bench" in d)) calls.push({ name: `msg.${d.type ?? "?"}`, at: performance.timeOrigin + performance.now(), ms: 0, job: "" });
  });
}
const scope = globalThis as unknown as { postMessage(d: unknown): void; addEventListener(t: string, l: (ev: { data: any }) => void): void };

let values: ReturnType<typeof generateValues> = [];
let preparedFrame: Uint8Array | null = null;
let seq = 1;
const longest: Record<string, number> = {};
function timed<T>(name: string, f: () => T): T {
  const t = performance.now();
  const out = f();
  const ms = performance.now() - t;
  longest[name] = Math.max(longest[name] ?? 0, ms);
  return out;
}
const flushUpdates = () => (host as unknown as { settled(): Promise<void> }).settled();
const runHostJob = (kind: string, opts: Record<string, unknown> = {}) =>
  (host as unknown as { runJob(kind: string, opts?: Record<string, unknown>): Promise<unknown> }).runJob(kind, opts);

// Every job step the host makes, timed per job kind (the longest single engine call).
const stepJob = engine.stepJob.bind(engine) as (budgetMs: number) => string;
const steps: Record<string, number> = {};
engine.stepJob = (budgetMs: number) => {
  const kind = engine.jobKind() ?? "none";
  const t = performance.now();
  const out = stepJob(budgetMs);
  const ms = performance.now() - t;
  longest[`step.${kind}`] = Math.max(longest[`step.${kind}`] ?? 0, ms);
  // Per phase the step started in (`flush.rows`, `evict.publish`, ...), and where it ended.
  const phase = (JSON.parse(out) as { phase?: string }).phase;
  const key = `phase.${phase}${engine.jobKind() ? "" : "->done"}`;
  if (phase) longest[key] = Math.max(longest[key] ?? 0, ms);
  steps[kind] = (steps[kind] ?? 0) + 1;
  return out;
};
const reclaimStep = engine.reclaimStep.bind(engine) as (max: number) => boolean;
engine.reclaimStep = (max: number) => timed("reclaimStep", () => reclaimStep(max));

scope.addEventListener("message", async (ev) => {
  const m = ev.data;
  if (!m || typeof m !== "object" || !("bench" in m)) return;
  const reply = (data: Record<string, unknown>) => scope.postMessage({ bench: m.bench, id: m.id, ...data });
  switch (m.bench) {
    case "load": {
      values = generateValues(m.rows);
      const t = performance.now();
      for (let i = 0; i < m.rows; i += 5000) timed("hydrate5000", () => engine.hydrateRows(encodeRows(snapshotRows(values, i, Math.min(m.rows, i + 5000))), 1n));
      reply({ ms: performance.now() - t });
      break;
    }
    case "write": {
      // One server event patching a row of team t0 (status and priority), then
      // the host turn: re-run of the affected subscriptions, frames posted.
      const i = (m.n * 20) % values.length;
      seq++;
      const k = m.n + (m.offset ?? 0);
      const ev = { seq, clientEventId: null, op: { op: "patch", model: MODEL, id: idOf(i), fields: { status: { t: "String", v: STATUSES[k % 5] }, priority: { t: "I64", v: k % 4 } } } };
      const t = performance.now();
      timed("applyServerBatch", () => engine.applyServerBatch(JSON.stringify({ events: [ev], rejected: [], headSeq: seq })));
      const tApplied = performance.now();
      const frames = [];
      for (let tab = 1; tab <= 4; tab++) {
        const f = timed("liveTakeUpdate", () => engine.liveTakeUpdate(tab));
        if (f) frames.push(f);
      }
      const done = performance.now();
      await flushUpdates();
      reply({ applyMs: tApplied - t, rerunMs: done - tApplied, frames: frames.length });
      break;
    }
    case "patchIds": {
      // One server batch patching `field` of the given rows (cache-main-thread.ts), then the
      // host turn: updates posted to the tabs before this reply.
      const events = (m.ids as string[]).map((id) => {
        seq++;
        return { seq, clientEventId: null, op: { op: "patch", model: MODEL, id, fields: { [m.field]: m.field === "priority" ? { t: "I64", v: m.value } : { t: "String", v: `${m.value}` } } } };
      });
      engine.applyServerBatch(JSON.stringify({ events, rejected: [], headSeq: seq }));
      await flushUpdates();
      reply({});
      break;
    }
    case "writeQuick": {
      // A server write landing while a job runs (no wait for the host to settle).
      const i = (m.n * 7 + 3) % values.length;
      seq++;
      const ev = { seq, clientEventId: null, op: { op: "patch", model: MODEL, id: idOf(i), fields: { priority: { t: "I64", v: m.n % 4 } } } };
      timed("applyServerBatch", () => engine.applyServerBatch(JSON.stringify({ events: [ev], rejected: [], headSeq: seq })));
      reply({});
      break;
    }
    case "job": {
      const t = performance.now();
      // Jobs run as the host runs them: resumable, one step of about 4 ms per queue task.
      if (m.job === "flushL0") await runHostJob("flush");
      else if (m.job === "checkpoint") await runHostJob("checkpoint");
      else if (m.job === "evict5000") {
        const keys = Array.from({ length: 5000 }, (_, i) => ({ model: MODEL, id: idOf((m.from ?? 0) + i * 10) }));
        await runHostJob("evict", { keys });
      } else if (m.job === "compact") await runHostJob("compact");
      else if (m.job === "indexMerge") await runHostJob("indexMerge");
      else if (m.job === "hydrate") {
        // One hydration request of every row (encoded beforehand): the host merges it in
        // slices through its queue (RFC 0004 section 10.3).
        await host.withEngine((o) => o.hydrateRows(preparedFrame!, 1), { stepped: true });
      } else if (m.job === "memtable") {
        // Rewrite rows so the memtable holds them again (for the next flush).
        seq++;
        const events = [];
        for (let i = 0; i < m.rows; i++) {
          events.push({ seq: seq + i, clientEventId: null, op: { op: "patch", model: MODEL, id: idOf(i), fields: { priority: { t: "I64", v: (i + seq) % 4 } } } });
        }
        seq += m.rows;
        for (let i = 0; i < events.length; i += 1000) engine.applyServerBatch(JSON.stringify({ events: events.slice(i, i + 1000), rejected: [], headSeq: events[Math.min(events.length, i + 1000) - 1].seq }));
      }
      reply({ ms: performance.now() - t });
      break;
    }
    case "prepare": {
      const more = generateValues(m.rows);
      const rows = snapshotRows(more, 0, m.rows).map((r) => ({ ...r, key: { model: MODEL, id: "1" + r.key.id.slice(1) } }));
      preparedFrame = encodeRows(rows);
      reply({});
      break;
    }
    case "trace":
      // Engine calls that ran in [from, to] (wall clock ms), for a slow query of DIAG=1.
      reply({ calls: calls.filter((c) => c.at + c.ms >= m.from && c.at <= m.to) });
      break;
    case "stats":
      reply({ stats: JSON.parse(engine.liveStats(Boolean(m.reset))), longest, steps });
      break;
  }
});
scope.postMessage({ bench: "ready" });
