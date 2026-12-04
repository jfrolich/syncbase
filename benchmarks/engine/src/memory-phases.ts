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
} from "../../../examples/linear/src/shared/models.ts";
import { memoryOpfs } from "../../../packages/client/test/scripted-server.ts";

const baseUrl = process.argv[2] ?? "http://127.0.0.1:8888";
const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
const glue = (await import("@syncbase/wasm")) as unknown as {
  initSync: () => { memory: WebAssembly.Memory };
};
const memory = glue.initSync().memory;
const mb = (n: number) => (n / 1e6).toFixed(1);

const opfs = memoryOpfs();
const host = createInProcessHost({
  models: LINEAR_MODELS,
  commands: LINEAR_COMMANDS,
  wasm,
  transport: new WebSocketSyncTransport({ baseUrl, userId: "jaap" }),
  dbName: "linear-memory",
  opfsOptions: { getOpfsRoot: async () => opfs },
});
const store = new SyncedStore({
  models: LINEAR_MODELS,
  host,
  userId: "jaap",
  syncGroups: ["team:eng", "team:des", "team:plt"],
});
const sync = (
  host.host as unknown as {
    sync: {
      slices(): Array<{ model: string; indexName: string; keyValue: string }>;
    };
  }
).sync;

const rows: Array<{ phase: string; ms: string; memoryMB: string }> = [];
function mark(phase: string, started: number): void {
  rows.push({
    phase,
    ms: (performance.now() - started).toFixed(0),
    memoryMB: mb(memory.buffer.byteLength),
  });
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
for (const teamId of ["eng", "des", "plt"]) {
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
      { kind: "team", teamId: "eng", filter: "all" },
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
store.dispose();
host.host.dispose();
process.exit(0);
