/**
 * Where the engine host's WebAssembly memory goes, phase by phase (RFC 0004 section 10.9): the
 * linear app's first load against its dev server, on an in-process host as the browser's
 * SharedWorker runs it (in-memory OPFS), then the browser benchmark's step 8 (a 2,500-row view
 * and ten server batches that patch every row of it). After each phase, the linear memory's
 * size: its high-water mark, which never shrinks.
 *
 * ```text
 * PORT=18931 SEED_ISSUES=50000 TEST_HOOKS=1 bun examples/linear/server/dev-server.ts
 * bun benchmarks/engine/src/memory-phases.ts http://127.0.0.1:18931
 * ```
 *
 * The numbers move from run to run by tens of megabytes: the allocator's fragmentation follows
 * the order the host's jobs interleave with ingest. Compare medians of several runs.
 */
import { autorun } from "@syncbase/reactive";
import {
  SyncedStore,
  WebSocketSyncTransport,
  createInProcessHost,
  type RustWasmModule,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  groupQuery,
  preloadView,
} from "../../../examples/linear/src/client/queries.ts";
import {
  LINEAR_COMMANDS,
  LINEAR_MODELS,
  TEAM_GROUPS,
  TEAM_IDS,
} from "../../../examples/linear/src/shared/models.ts";
import lockfile from "../../../examples/linear/syncbase.lock.json";
import { memoryOpfs } from "../../../packages/client/test/scripted-server.ts";

const baseUrl = process.argv[2] ?? "http://127.0.0.1:8888";
const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
const glue = (await import("@syncbase/wasm")) as unknown as {
  initSync: () => { memory: WebAssembly.Memory };
  /** Only in a measurement build with a counting allocator (never committed): live bytes, peak
   * live bytes and the largest single allocation since the last reset. */
  allocStats?: () => Float64Array;
  allocResetPeak?: () => void;
  allocGrows?: () => Float64Array;
};
/** `ALLOC_TRACE=1`: every growth of the memory, with the request that caused it and the engine call. */
const grows: Array<{ call: string; requestKB: string; grewMB: string; liveMB: string; at: string }> = [];
let currentPhase = "start";
const memory = glue.initSync().memory;

/** With a counting allocator and `ALLOC_TRACE=1`: per engine method, the largest rise of live bytes
 * within one call over the live bytes before it, and the live bytes at that call's start. */
const callPeaks = new Map<string, { rise: number; base: number; calls: number }>();
let phasePeak = 0;
if (glue.allocStats && process.env.ALLOC_TRACE) {
  const proto = (glue as unknown as { WasmEngine: { prototype: Record<string, unknown> } }).WasmEngine
    .prototype;
  for (const name of Object.getOwnPropertyNames(proto)) {
    const fn = proto[name];
    if (name === "constructor" || typeof fn !== "function") continue;
    proto[name] = function (this: unknown, ...args: unknown[]) {
      const before = glue.allocStats!();
      phasePeak = Math.max(phasePeak, before[1]!);
      glue.allocResetPeak!();
      try {
        return (fn as (...a: unknown[]) => unknown).apply(this, args);
      } finally {
        const after = glue.allocStats!();
        phasePeak = Math.max(phasePeak, after[1]!);
        const g = glue.allocGrows?.() ?? [];
        for (let i = 0; i + 2 < g.length; i += 3)
          grows.push({ call: name, requestKB: (g[i]! / 1024).toFixed(0), grewMB: mb(g[i + 1]!), liveMB: mb(g[i + 2]!), at: currentPhase });
        const e = callPeaks.get(name) ?? { rise: 0, base: 0, calls: 0 };
        e.calls++;
        if (after[1]! - before[0]! > e.rise) {
          e.rise = after[1]! - before[0]!;
          e.base = before[0]!;
        }
        callPeaks.set(name, e);
      }
    };
  }
}
const mb = (n: number) => (n / 1e6).toFixed(1);

const opfs = memoryOpfs();
const host = createInProcessHost({
  models: LINEAR_MODELS,
  lockfile,
  commands: LINEAR_COMMANDS,
  wasm,
  transport: new WebSocketSyncTransport({ baseUrl, userId: "jaap" }),
  dbName: "linear-memory",
  opfsOptions: { getOpfsRoot: async () => opfs },
});
const store = new SyncedStore({
  models: LINEAR_MODELS,
  lockfile,
  host,
  userId: "jaap",
  syncGroups: TEAM_GROUPS,
});
const sync = (
  host.host as unknown as {
    sync: {
      slices(): Array<{ model: string; indexName: string; keyValue: string }>;
    };
  }
).sync;

const rows: Array<Record<string, string>> = [];
function mark(phase: string, started: number): void {
  const row: Record<string, string> = {
    phase,
    ms: (performance.now() - started).toFixed(0),
    memoryMB: mb(memory.buffer.byteLength),
  };
  const stats = glue.allocStats?.();
  if (stats) {
    row.liveMB = mb(stats[0]!);
    row.peakLiveMB = mb(Math.max(stats[1]!, phasePeak));
    phasePeak = 0;
    row.largestMB = mb(stats[2]!);
    glue.allocResetPeak?.();
  }
  rows.push(row);
  currentPhase = `after ${phase}`;
}
async function settle(): Promise<void> {
  for (let i = 0; i < 3; i++) {
    await host.settled();
    await store.settled();
  }
}
/** Wait for the host's background jobs (flush, merges, compaction) to go idle. */
async function idle(ms: number): Promise<void> {
  await Bun.sleep(ms);
  await settle();
  await host.host.opfsHost?.jobsIdle();
}

let t = performance.now();
await store.connect();
await settle();
mark("connect + instant bootstrap", t);
for (const teamId of Object.values(TEAM_IDS)) {
  t = performance.now();
  await preloadView(store, { kind: "team", teamId, filter: "all" });
  mark(`team ${teamId}: first screen`, t);
  // The view's queries are held while the host loads their slice (RFC 0004 section 6.8): wait
  // for it, as the app does.
  t = performance.now();
  while (
    !sync
      .slices()
      .some(
        (sl) =>
          sl.model === "Issue" &&
          sl.indexName === "teamId" &&
          sl.keyValue === teamId,
      )
  )
    await Bun.sleep(20);
  await settle();
  mark(`team ${teamId}: slice in`, t);
  t = performance.now();
  await idle(3000);
  mark(`team ${teamId}: jobs idle`, t);
}

// The browser benchmark's step 8.
t = performance.now();
const off = autorun(
  () =>
    void groupQuery(
      store,
      { kind: "team", teamId: TEAM_IDS.eng, filter: "all" },
      "backlog",
      "",
      2500,
    ).all({ suspend: false }),
);
await settle();
await Bun.sleep(500);
const cache = (
  store as unknown as {
    _cache: {
      entries(): Array<{
        req: { mode: string };
        watchers: number;
        model: string;
        result?: { ids?: string[] };
      }>;
    };
  }
)._cache;
const ids = cache
  .entries()
  .filter(
    (x) =>
      x.req.mode === "rows" &&
      x.watchers > 0 &&
      x.model === "Issue" &&
      x.result?.ids,
  )
  .flatMap((x) => x.result!.ids!);
mark(`2,500-row view (${ids.length} ids)`, t);
for (let i = 0; i < 10; i++) {
  t = performance.now();
  await fetch(`${baseUrl}/api/test/batch?team=eng`, {
    method: "POST",
    body: JSON.stringify({ ids }),
  });
  await Bun.sleep(600);
  await settle();
  mark(`batch ${i + 1}`, t);
}
t = performance.now();
await idle(3000);
mark("batches: jobs idle", t);
off();
console.table(rows);
{
  // What the engine stores (its segment and index files, also held in its memory) at the end.
  const o = opfs as unknown as { keys(): string[]; get(k: string): Uint8Array | undefined };
  let seg = 0;
  let idx = 0;
  for (const k of o.keys()) {
    const n = o.get(k)?.length ?? 0;
    if (k.endsWith(".sbseg")) seg += n;
    else if (k.endsWith(".sbidx")) idx += n;
  }
  console.log(`OPFS objects at the end: segments ${mb(seg)} MB, index files ${mb(idx)} MB (every file written, deleted ones included until swept)`);
}
if (grows.length > 0) console.table(grows);
if (callPeaks.size > 0)
  console.table(
    [...callPeaks]
      .sort((a, b) => b[1].rise - a[1].rise)
      .slice(0, 15)
      .map(([name, e]) => ({ name, calls: e.calls, riseMB: mb(e.rise), liveBeforeMB: mb(e.base) })),
  );
store.dispose();
host.host.dispose();
process.exit(0);
