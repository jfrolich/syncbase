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
const scope = globalThis as unknown as { postMessage(d: unknown): void; addEventListener(t: string, l: (ev: { data: any }) => void): void };

let values: ReturnType<typeof generateValues> = [];
let prepared: ReturnType<typeof generateValues> | null = null;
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
    case "job": {
      const t = performance.now();
      if (m.job === "flushL0") timed("flushL0", () => engine.flushL0());
      else if (m.job === "checkpoint") timed("checkpointMemtable", () => engine.checkpointMemtable());
      else if (m.job === "evict5000") {
        const keys = Array.from({ length: 5000 }, (_, i) => ({ model: MODEL, id: idOf((m.from ?? 0) + i * 10) }));
        timed("evictRows5000", () => engine.evictRows(JSON.stringify(keys)));
      } else if (m.job === "compact") timed("compactAll", () => engine.compactAll(0n));
      else if (m.job === "hydrate") {
        // Hydration fed in slices of 500 rows, yielding between slices so the
        // host's queue can serve queries.
        const more = prepared!;
        for (let i = 0; i < m.rows; i += 500) {
          const rows = snapshotRows(more, i, Math.min(m.rows, i + 500)).map((r) => ({ ...r, key: { model: MODEL, id: "h" + r.key.id } }));
          timed("hydrate500", () => engine.hydrateRows(encodeRows(rows), 1n));
          await new Promise((r) => setTimeout(r, 0));
        }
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
    case "prepare":
      prepared = generateValues(m.rows);
      reply({});
      break;
    case "stats":
      reply({ stats: JSON.parse(engine.liveStats(Boolean(m.reset))), longest });
      break;
  }
});
scope.postMessage({ bench: "ready" });
