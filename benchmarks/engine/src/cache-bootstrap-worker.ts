/**
 * Engine host in a Bun Worker for the load benchmark of `cache-main-thread.ts`
 * (RFC 0004 Phase 2b): `serveSyncbaseHost` with an upstream transport whose
 * bootstrap serves `rows` issues of about 1 KB, so the host runs the first
 * bootstrap itself (in slices) while a tab's view is mounted. Benchmark
 * controls carry a `bench` key and no `type`, so the host ignores them.
 *
 * Measured here: how long a live query waited in the host's queue (from the
 * tab's message to the start of its task), the longest engine call of the
 * bootstrap's ingest, and when the bootstrap finished.
 */
import { serveSyncbaseHost, type BootstrapResult, type ServerBatch, type SyncTransport } from "../../../packages/client/src/index.ts";
import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import { generateValues, schema as issueSchema, snapshotRows } from "./data.ts";

const scope = globalThis as unknown as { postMessage(d: unknown): void; addEventListener(t: string, l: (ev: { data: any }) => void): void };
const rows = Number(process.env.BOOT_ROWS ?? "5000");
const values = generateValues(rows);
const wasm = await loadSyncbaseWasm();
// `Note`: a model the bootstrap has no rows of, so its queries are not held by it (RFC 0004
// section 6.8): the main thread's probes measure how long any query waits while the host ingests.
const schema = {
  models: {
    ...issueSchema.models,
    Note: { name: "Note", loadStrategy: "instant", fields: [{ name: "text", fieldType: "string", indexed: true, lazy: false }], indexes: [] },
  },
} as unknown as typeof issueSchema;

let bootstrapDone = 0;
const transport: SyncTransport = {
  connect: async ({ repair, syncGroups }) => repair?.(syncGroups),
  disconnect() {},
  async sendMutations() {},
  async updateSubscriptions() {},
  async fetchBootstrap(): Promise<BootstrapResult> {
    return { rows: snapshotRows(values, 0, rows), headSeq: 1 };
  },
  async fetchPartial() {
    return { rows: [], firstSeq: 1 };
  },
  async fetchDelta(lastSeq: number): Promise<ServerBatch> {
    return { events: [], rejected: [], headSeq: lastSeq };
  },
  sendAwareness() {},
  onServerBatch: () => () => {},
  onAwareness: () => () => {},
};

const host = serveSyncbaseHost({ schema, dbName: "bench-boot", transport, loadWasm: () => wasm as never, opfsOptions: { getOpfsRoot: async () => null } });

// Live queries' wait in the host's queue: a priority-0 task's start minus its enqueue.
const queue = (host as unknown as { _queue: { run<T>(p: number, f: () => Promise<T> | T): Promise<T> } })._queue;
const run = queue.run.bind(queue);
let worstLiveWait = 0;
const waits: number[] = [];
queue.run = <T,>(p: number, f: () => Promise<T> | T): Promise<T> => {
  if (p !== 0) return run(p, f);
  const t = performance.now();
  return run(p, () => {
    const w = performance.now() - t;
    waits.push(w);
    if (w > worstLiveWait) worstLiveWait = w;
    return f();
  });
};

// The longest single engine call of the ingest (hydrate slices).
const engine = (await (host as unknown as { liveEngine(): Promise<any> }).liveEngine()) as Record<string, (...a: unknown[]) => unknown>;
let longestEngineCall = 0;
let longestEngineCallName = "";
const proto = Object.getPrototypeOf(engine) as Record<string, unknown>;
for (const name of Object.getOwnPropertyNames(proto).filter((n) => n !== "constructor" && typeof proto[n] === "function")) {
  const f = engine[name];
  if (typeof f !== "function") continue;
  const bound = f.bind(engine);
  engine[name] = (...args: unknown[]) => {
    const t = performance.now();
    const out = bound(...args);
    const ms = performance.now() - t;
    if (ms > longestEngineCall) {
      longestEngineCall = ms;
      longestEngineCallName = name;
    }
    return out;
  };
}

const sync = (host as unknown as { sync: { status(h: unknown): { bootstrapped: boolean; syncing: unknown } } }).sync;
const opfsHost = () => (host as unknown as { opfsHost: unknown }).opfsHost;
const t0 = performance.now();
const poll = setInterval(() => {
  const st = sync.status(opfsHost());
  if (!bootstrapDone && st.bootstrapped && !st.syncing) {
    bootstrapDone = performance.now() - t0;
    clearInterval(poll);
  }
}, 1);

scope.addEventListener("message", (ev) => {
  const m = ev.data;
  if (!m || typeof m !== "object" || !("bench" in m)) return;
  if (m.bench === "stats") {
    const sorted = [...waits].sort((a, b) => a - b);
    scope.postMessage({
      bench: "stats",
      id: m.id,
      worstLiveWaitMs: +worstLiveWait.toFixed(2),
      p95LiveWaitMs: +(sorted[Math.floor(sorted.length * 0.95)] ?? 0).toFixed(2),
      liveTasks: waits.length,
      longestEngineCallMs: +longestEngineCall.toFixed(2),
      longestEngineCallName,
      bootstrapHostMs: +bootstrapDone.toFixed(1),
    });
  }
});
scope.postMessage({ bench: "ready" });
