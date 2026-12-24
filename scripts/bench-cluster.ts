/**
 * RFC 0002 local benchmark: a 3-replica cluster's commit path, leveled
 * compaction over multi-block segments, and delta pack catch-up.
 *
 *   bun run scripts/bench-cluster.ts            # in-process object store
 *   SYNCBASE_LIVE_S3_ENDPOINT=http://127.0.0.1:9000 bun run scripts/bench-cluster.ts
 *
 * With `SYNCBASE_LIVE_S3_ENDPOINT` (and the other `SYNCBASE_LIVE_S3_*`
 * variables of `packages/node/test/live-s3.test.ts`) every object goes to that
 * S3 endpoint over HTTP under a `bench-<uuid>/` prefix that is deleted at the
 * end. Flags: `--only cluster|compaction|packs`, `--commits <n>` (default 300),
 * `--rows <n>` (one more compaction case of that many rows), `--read-ahead <bytes>`
 * (span of one compaction range read; 1 gives one data block per GET).
 *
 * The numbers are for one machine with all three replicas in one process:
 * they show the cost of the code paths, not of a network.
 */

import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  type AuthenticatedUser,
  MemoryObjectStore,
  OBJECT_STORE_BRAND,
  type ObjectStoreBytes,
  type ObjectStoreGetOptions,
  type ObjectStoreLike,
  type ObjectStoreListOptions,
  type ObjectStorePutOptions,
  WorkspaceSequencer,
  catchUpFromPacks,
  createWasmSegmentCodec,
  encodeDeltaPack,
  listPacksAfter,
  packObjectKey,
  readPackEventsRange,
  resolveAllSegments,
  ObjectManifestStore,
  workspaceStoragePrefix,
} from "../packages/runtime/src/index.ts";
import type { CommittedEvent, SchemaDescriptor } from "../packages/client/src/index.ts";
import {
  type ClusterSyncbaseServer,
  type ClusterWalMode,
  S3ObjectStore,
  createClusterSyncbaseServer,
} from "../packages/node/src/index.ts";
import { loadSyncbaseWasm } from "../packages/wasm/src/index.ts";

// ---------------------------------------------------------------------------
// Setup
// ---------------------------------------------------------------------------

const args = process.argv.slice(2);
const flag = (name: string): string | undefined => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? args[i + 1] : undefined;
};
const ONLY = flag("only");
const COMMITS = Number(flag("commits") ?? 300);
/** `--read-ahead <bytes>`: span of one compaction range read (default: the codec's 256 KB; 1 reads one block per GET). */
const READ_AHEAD_BYTES = flag("read-ahead") ? Number(flag("read-ahead")) : undefined;

const ENDPOINT = process.env.SYNCBASE_LIVE_S3_ENDPOINT?.replace(/\/+$/, "") || undefined;
const S3 = {
  bucket: process.env.SYNCBASE_LIVE_S3_BUCKET || "syncbase-ci",
  region: process.env.SYNCBASE_LIVE_S3_REGION || "us-east-1",
  accessKeyId: process.env.SYNCBASE_LIVE_S3_ACCESS_KEY || "rustfsadmin",
  secretAccessKey: process.env.SYNCBASE_LIVE_S3_SECRET_KEY || "rustfsadmin",
};
const RUN_PREFIX = `bench-${crypto.randomUUID()}`;
const STORE_LABEL = ENDPOINT ? `S3 over HTTP (${ENDPOINT})` : "in-process MemoryObjectStore";

const memoryStores = new Map<string, MemoryObjectStore>();
/** The object store of one benchmark scope: a key prefix on the S3 endpoint, or one shared in-memory store. */
function baseStore(scopeName: string): ObjectStoreLike {
  if (ENDPOINT) return new S3ObjectStore({ endpoint: ENDPOINT, ...S3, keyPrefix: `${RUN_PREFIX}/${scopeName}` });
  let mem = memoryStores.get(scopeName);
  if (!mem) memoryStores.set(scopeName, (mem = new MemoryObjectStore()));
  return mem;
}

interface StoreCounters {
  get: number;
  head: number;
  list: number;
  put: number;
  delete: number;
  /** Bytes returned by `get`, and the largest single `get`. */
  bytesRead: number;
  maxGetBytes: number;
  bytesWritten: number;
  /** Highest RSS seen at any store call. */
  peakRss: number;
  /**
   * `"live"` sampling: highest heap in use right after a forced collection,
   * minus what an in-memory store holds for the objects written since.
   */
  peakLiveHeap: number;
  calls: number;
  /** Wall time spent inside `get` / `put` / `delete` calls (overlapping calls count twice). */
  getMs: number;
  putMs: number;
  deleteMs: number;
}

/** `"rss"`: cheap, for timed runs. `"live"`: a full GC every 4th store call, for the memory pass. */
type MemorySampling = "off" | "rss" | "live";

const newCounters = (): StoreCounters => ({
  get: 0, head: 0, list: 0, put: 0, delete: 0, bytesRead: 0, maxGetBytes: 0, bytesWritten: 0, peakRss: 0, peakLiveHeap: 0, calls: 0, getMs: 0, putMs: 0, deleteMs: 0,
});

/**
 * Counts every call into a store and samples memory at each one. A merge that
 * streams awaits the store between blocks, so its peak shows up here even
 * when no timer gets to run. Bun only refreshes `heapUsed` at a collection,
 * so the live heap is read after a forced one.
 */
function counting(inner: ObjectStoreLike, counters: StoreCounters, sampling: MemorySampling = "off"): ObjectStoreLike {
  const sample = () => {
    if (sampling === "off") return;
    const rss = process.memoryUsage.rss();
    if (rss > counters.peakRss) counters.peakRss = rss;
    if (sampling !== "live" || counters.calls++ % 4 !== 0) return;
    Bun.gc(true);
    // An in-memory store keeps the written objects on the heap; that is the store's data, not the merge's.
    const live = process.memoryUsage().heapUsed - (ENDPOINT ? 0 : counters.bytesWritten);
    if (live > counters.peakLiveHeap) counters.peakLiveHeap = live;
  };
  const size = (b: ObjectStoreBytes) => (typeof b === "string" ? b.length : b.byteLength);
  return {
    [OBJECT_STORE_BRAND]: true as const,
    async get(key: string, opts?: ObjectStoreGetOptions) {
      counters.get++;
      const started = performance.now();
      const res = await inner.get(key, opts);
      counters.getMs += performance.now() - started;
      if (res && res !== "not-modified") {
        // On a range read `size` is the whole object: the range's length is what was fetched.
        const range = opts?.range;
        const fetched = range ? Math.min(res.size, range.length ?? range.suffix ?? res.size - (range.offset ?? 0)) : res.size;
        counters.bytesRead += fetched;
        if (fetched > counters.maxGetBytes) counters.maxGetBytes = fetched;
      }
      sample();
      return res;
    },
    async head(key: string) {
      counters.head++;
      return inner.head ? inner.head(key) : null;
    },
    async put(key: string, body: ObjectStoreBytes, opts?: ObjectStorePutOptions) {
      counters.put++;
      counters.bytesWritten += size(body);
      sample();
      const started = performance.now();
      try {
        return await inner.put(key, body, opts);
      } finally {
        counters.putMs += performance.now() - started;
      }
    },
    list(opts: ObjectStoreListOptions) {
      counters.list++;
      return inner.list(opts);
    },
    async delete(keys: string | string[]) {
      counters.delete++;
      const started = performance.now();
      try {
        return await inner.delete(keys);
      } finally {
        counters.deleteMs += performance.now() - started;
      }
    },
  };
}

function percentile(values: number[], p: number): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))]!;
}
const ms = (n: number) => (n < 10 ? n.toFixed(2) : n < 100 ? n.toFixed(1) : n.toFixed(0));
const mb = (bytes: number) => (bytes / (1024 * 1024)).toFixed(1);
const kb = (bytes: number) => (bytes / 1024).toFixed(0);

function table(title: string, headers: string[], rows: Array<Array<string | number>>): void {
  const cells = [headers, ...rows.map((r) => r.map(String))];
  const widths = headers.map((_, c) => Math.max(...cells.map((r) => r[c]!.length)));
  const line = (r: string[]) => `| ${r.map((v, c) => v.padEnd(widths[c]!)).join(" | ")} |`;
  console.log(`\n### ${title}\n`);
  console.log(line(headers));
  console.log(`| ${widths.map((w) => "-".repeat(w)).join(" | ")} |`);
  for (const r of cells.slice(1)) console.log(line(r));
}

async function until(cond: () => boolean | Promise<boolean>, what: string, timeoutMs = 20_000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(5);
  }
}

const schema: SchemaDescriptor = {
  models: {
    Issue: {
      name: "Issue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "votes", fieldType: "number", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};
const GROUPS = ["team:a"];
const rowId = (n: number) => `00000000-0000-0000-0000-${String(n).padStart(12, "0")}`;
const TITLE = "x".repeat(160);

// ---------------------------------------------------------------------------
// 1. Cluster commit path
// ---------------------------------------------------------------------------

function authenticate(req: Request): AuthenticatedUser | null {
  const header = req.headers.get("authorization");
  const [workspaceId, userId] = (header?.startsWith("Bearer ") ? header.slice(7) : "").split("|");
  return workspaceId && userId ? { workspaceId, userId, syncGroups: GROUPS } : null;
}

let mutationSeq = 0;
async function mutate(replica: ClusterSyncbaseServer, ws: string): Promise<number> {
  const n = ++mutationSeq;
  const started = performance.now();
  const res = await fetch(`${replica.url}/sync/mutate`, {
    method: "POST",
    headers: { authorization: `Bearer ${ws}|bench`, "content-type": "application/json" },
    body: JSON.stringify({
      mutations: [
        {
          localSeq: n,
          clientEventId: `bench-${n}`,
          op: { op: "put", model: "Issue", id: rowId(n), fields: { title: TITLE, votes: n, teamId: "a" }, syncGroups: GROUPS },
        },
      ],
    }),
  });
  if (res.status !== 200) throw new Error(`mutate failed: ${res.status} ${await res.text()}`);
  await res.arrayBuffer();
  return performance.now() - started;
}

interface ClusterRow {
  walMode: ClusterWalMode;
  via: string;
  concurrency: number;
  commits: number;
  perSec: number;
  p50: number;
  p95: number;
  gets: number;
  puts: number;
}

async function benchCluster(walMode: ClusterWalMode): Promise<ClusterRow[]> {
  const dir = mkdtempSync(path.join(os.tmpdir(), `syncbase-bench-${walMode}-`));
  const counters = newCounters();
  const replicas: ClusterSyncbaseServer[] = [];
  for (let i = 0; i < 3; i++) {
    replicas.push(
      await createClusterSyncbaseServer({
        schema,
        objectStore: counting(baseStore(`cluster-${walMode}`), counters),
        dataDir: path.join(dir, `replica-${i}`),
        nodeName: `r${i}`,
        port: 0,
        authenticate,
        walMode,
        clusterSecret: "bench-secret",
        // The steady state under test is the commit path alone: no consolidation, no GC,
        // and no periodic reload of the node leases while requests are counted.
        flushThresholdEvents: 1_000_000,
        flushThresholdBytes: 0,
        autoCompaction: false,
        idleEvictMs: 0,
        gcIntervalMs: 0,
        peerRefreshMs: 600_000,
      }),
    );
  }
  try {
    await Promise.all(replicas.map((r) => r.refreshPeers()));
    const ws = `bench-${walMode}`;
    await mutate(replicas[0]!, ws);
    await until(() => replicas.some((r) => r.ownedWorkspaceIds().includes(ws)), "an owner");
    const owner = replicas.find((r) => r.ownedWorkspaceIds().includes(ws))!;
    const other = replicas.find((r) => r !== owner)!;
    // Warm both routes, so the non-owner has the owner cached.
    for (let i = 0; i < 20; i++) {
      await mutate(owner, ws);
      await mutate(other, ws);
    }

    const rows: ClusterRow[] = [];
    for (const [via, replica] of [["owner", owner], ["non-owner (forwarded)", other]] as const) {
      for (const concurrency of [1, 16]) {
        const total = concurrency === 1 ? COMMITS : COMMITS * 4;
        const before = { ...counters };
        const latencies: number[] = [];
        let next = 0;
        const started = performance.now();
        await Promise.all(
          Array.from({ length: concurrency }, async () => {
            while (next++ < total) latencies.push(await mutate(replica, ws));
          }),
        );
        const elapsed = performance.now() - started;
        rows.push({
          walMode,
          via,
          concurrency,
          commits: latencies.length,
          perSec: (latencies.length / elapsed) * 1000,
          p50: percentile(latencies, 50),
          p95: percentile(latencies, 95),
          gets: counters.get + counters.head + counters.list - (before.get + before.head + before.list),
          puts: counters.put - before.put,
        });
      }
    }
    if (replicas.filter((r) => r.ownedWorkspaceIds().includes(ws)).length !== 1) throw new Error("ownership moved during the benchmark");
    return rows;
  } finally {
    await Promise.all(replicas.map((r) => r.stop({ release: false }).catch(() => {})));
    rmSync(dir, { recursive: true, force: true });
  }
}

// ---------------------------------------------------------------------------
// 2. Leveled compaction over multi-block segments
// ---------------------------------------------------------------------------

interface CompactionRow {
  rows: number;
  l0Segments: number;
  /** `undefined`: the 16 MB default. */
  maxSegmentBytes?: number;
  steps: number;
  inputSegments: number;
  inputBytes: number;
  largestSegmentBytes: number;
  blocks: number;
  durationMs: number;
  /** Object store `get` calls of the compaction (manifests, trailers, footers and data windows). */
  gets: number;
  getMs: number;
  putMs: number;
  deleteMs: number;
  maxGetBytes: number;
  peakLiveHeapDelta: number;
  peakRssDelta: number;
  outputs: number;
}

/**
 * One compaction over a fresh fixture. `"rss"` gives the time (and the RSS
 * peak); `"live"` gives the live heap peak and a time slowed by its collections.
 */
async function runCompaction(
  totalRows: number,
  l0Segments: number,
  sampling: "rss" | "live",
  pass: string,
  maxSegmentBytes?: number,
): Promise<CompactionRow> {
  const BLOCK_SIZE = 4096;
  const codec = createWasmSegmentCodec(await loadSyncbaseWasm(), { blockSize: BLOCK_SIZE });
  const counters = newCounters();
  const scope = `compaction-${totalRows}-${l0Segments}-${maxSegmentBytes ?? "default"}-${pass}`;
  const compactionOptions = {
    force: true,
    ...(maxSegmentBytes !== undefined ? { maxSegmentBytes } : {}),
    ...(READ_AHEAD_BYTES !== undefined ? { readAheadBytes: READ_AHEAD_BYTES } : {}),
  };
  const store = counting(baseStore(scope), counters, sampling);
  const sequencer = new WorkspaceSequencer({
    workspaceId: "bench",
    schema,
    objectStore: store,
    segmentCodec: codec,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
    maxMutationsPerBatch: 100_000,
    autoCompaction: false,
  });
  const prefix = sequencer.r2Prefix();
  let event = 0;
  const writeSegment = async (ids: number[]) => {
    for (let i = 0; i < ids.length; i += 500) {
      await sequencer.commitBatch({
        userId: "bench",
        syncGroups: GROUPS,
        mutations: ids.slice(i, i + 500).map((id, j) => ({
          localSeq: j + 1,
          clientEventId: `c-${++event}`,
          op: { op: "put", model: "Issue", id: rowId(id), fields: { title: `${TITLE} ${event}`, votes: event, teamId: "a" }, syncGroups: GROUPS },
        })),
      });
    }
    await sequencer.flushL0ToR2();
  };

  // Half of the rows go to L1 first; the other half arrives as `l0Segments` L0
  // segments that overlap it (every second key is an update of an L1 row).
  const half = Math.floor(totalRows / 2);
  await writeSegment(Array.from({ length: half }, (_, i) => i * 2));
  await sequencer.compactLeveled(compactionOptions);
  const perSegment = Math.ceil(half / l0Segments);
  for (let s = 0; s < l0Segments; s++) {
    await writeSegment(Array.from({ length: perSegment }, (_, i) => (s + i * l0Segments) % (half * 2)));
  }

  const loaded = (await new ObjectManifestStore(store, prefix).load())!;
  const inputs = (await resolveAllSegments(store, prefix, loaded.manifest)).all;
  const inputBytes = inputs.reduce((n, s) => n + s.byteSize, 0);

  Bun.gc(true);
  const base = process.memoryUsage();
  Object.assign(counters, newCounters());
  counters.peakRss = base.rss;
  counters.peakLiveHeap = base.heapUsed;
  const started = performance.now();
  const steps = await sequencer.compactLeveled(compactionOptions);
  const durationMs = performance.now() - started;
  if (steps.length === 0 || steps.some((s) => s.status !== "compacted")) throw new Error("compaction did not run");
  return {
    rows: totalRows,
    l0Segments,
    maxSegmentBytes,
    steps: steps.length,
    inputSegments: inputs.length,
    inputBytes,
    largestSegmentBytes: Math.max(...inputs.map((s) => s.byteSize)),
    blocks: Math.ceil(inputBytes / BLOCK_SIZE),
    durationMs,
    gets: counters.get,
    getMs: counters.getMs,
    putMs: counters.putMs,
    deleteMs: counters.deleteMs,
    maxGetBytes: counters.maxGetBytes,
    peakLiveHeapDelta: counters.peakLiveHeap - base.heapUsed,
    peakRssDelta: counters.peakRss - base.rss,
    outputs: steps.reduce((n, s) => n + s.outputs.length, 0),
  };
}

async function benchCompaction(totalRows: number, l0Segments: number, maxSegmentBytes?: number): Promise<CompactionRow> {
  const timed = await runCompaction(totalRows, l0Segments, "rss", "time", maxSegmentBytes);
  const memory = await runCompaction(totalRows, l0Segments, "live", "memory", maxSegmentBytes);
  return { ...timed, peakLiveHeapDelta: memory.peakLiveHeapDelta };
}

// ---------------------------------------------------------------------------
// 3. Delta pack catch-up
// ---------------------------------------------------------------------------

async function benchPacks(): Promise<Array<Array<string | number>>> {
  const PACKS = 50;
  const PER_PACK = 200;
  const counters = newCounters();
  const store = counting(baseStore("packs"), counters);
  const prefix = workspaceStoragePrefix("bench-packs");
  const event = (seq: number): CommittedEvent => ({
    seq,
    clientEventId: `e-${seq}`,
    op: { op: "put", model: "Issue", id: rowId(seq), fields: { title: TITLE, votes: seq, teamId: "a" }, syncGroups: GROUPS },
    syncGroups: GROUPS,
  });
  let packBytes = 0;
  for (let p = 0; p < PACKS; p++) {
    const first = p * PER_PACK + 1;
    const bytes = encodeDeltaPack(Array.from({ length: PER_PACK }, (_, i) => event(first + i)));
    packBytes += bytes.byteLength;
    await store.put(packObjectKey(prefix, first, first + PER_PACK - 1), bytes);
  }
  const head = PACKS * PER_PACK;
  const all = await listPacksAfter(store, prefix, 0);
  if (all.length !== PACKS) throw new Error(`expected ${PACKS} packs, listed ${all.length}`);

  const measure = async (rounds: number, fn: (round: number) => Promise<void>) => {
    const samples: number[] = [];
    const before = { ...counters };
    for (let r = 0; r < rounds; r++) {
      const started = performance.now();
      await fn(r);
      samples.push(performance.now() - started);
    }
    return {
      p50: percentile(samples, 50),
      p95: percentile(samples, 95),
      lists: (counters.list - before.list) / rounds,
      gets: (counters.get - before.get) / rounds,
      bytes: (counters.bytesRead - before.bytesRead) / rounds,
    };
  };
  const row = (name: string, m: Awaited<ReturnType<typeof measure>>) => [name, ms(m.p50), ms(m.p95), m.lists.toFixed(0), m.gets.toFixed(0), kb(m.bytes)];

  const out: Array<Array<string | number>> = [];
  out.push(row(`list packs/ after a cursor (${PACKS} packs)`, await measure(100, async (r) => {
    const seen = r % PACKS;
    const packs = await listPacksAfter(store, prefix, seen * PER_PACK);
    if (packs.length !== PACKS - seen) throw new Error("wrong listing");
  })));
  out.push(row("range-read the tail of one pack (20 events)", await measure(100, async (r) => {
    const pack = all[r % PACKS]!;
    const res = await readPackEventsRange(store, pack.key, pack.lastSeq - 20, GROUPS);
    if (res.events.length !== 20) throw new Error("wrong tail");
  })));
  for (const behind of [1, 5, PACKS]) {
    out.push(row(`catch-up, client ${behind} pack${behind === 1 ? "" : "s"} behind (${behind * PER_PACK} events)`, await measure(20, async () => {
      const res = await catchUpFromPacks(store, prefix, {
        afterSeq: head - behind * PER_PACK,
        flushedSeq: head,
        syncGroups: GROUPS,
        // Large enough that the byte cutoff never sends this client to a bootstrap.
        visibleSegmentBytes: Number.MAX_SAFE_INTEGER,
      });
      if (res.status !== "ok" || res.fold.events.length !== behind * PER_PACK) throw new Error(`catch-up failed: ${res.status}`);
    })));
  }
  console.log(`\n${PACKS} packs of ${PER_PACK} events, ${kb(packBytes / PACKS)} KB each (${mb(packBytes)} MB in all).`);
  return out;
}

// ---------------------------------------------------------------------------

async function cleanup(): Promise<void> {
  if (!ENDPOINT) return;
  const root = new S3ObjectStore({ endpoint: ENDPOINT, ...S3 });
  for (;;) {
    const page = await root.list({ prefix: `${RUN_PREFIX}/` });
    if (page.objects.length === 0) return;
    // A few at a time: hundreds of parallel requests make a local server drop connections.
    for (let i = 0; i < page.objects.length; i += 16) {
      await Promise.all(page.objects.slice(i, i + 16).map((o) => root.delete(o.key)));
    }
  }
}

console.log(`# Syncbase cluster & compaction benchmark`);
console.log(`\nObject store: ${STORE_LABEL}. ${os.cpus()[0]?.model ?? "unknown CPU"}, ${os.cpus().length} cores, Bun ${Bun.version}.`);

try {
  if (!ONLY || ONLY === "cluster") {
    const rows: ClusterRow[] = [];
    for (const walMode of ["follower", "epoch"] as const) rows.push(...(await benchCluster(walMode)));
    table(
      "3-replica cluster: commit throughput and latency (one mutation per HTTP request)",
      ["WAL mode", "request sent to", "clients", "commits", "commits/s", "p50 ms", "p95 ms", "store GET/HEAD/LIST", "store PUT"],
      rows.map((r) => [r.walMode, r.via, r.concurrency, r.commits, r.perSec.toFixed(0), ms(r.p50), ms(r.p95), r.gets, r.puts]),
    );
    const reads = rows.reduce((n, r) => n + r.gets, 0);
    console.log(`\nSteady-state object-store reads across all runs: ${reads}${reads === 0 ? " (none: routing and commits read nothing)" : ""}.`);
  }
  if (!ONLY || ONLY === "compaction") {
    const rows: CompactionRow[] = [];
    // Warm-up, so the WASM module and the JIT are not in the first timing.
    await runCompaction(2000, 4, "rss", "warmup");
    const KB = 1024;
    const cases: Array<[rows: number, l0: number, maxSegmentBytes?: number]> = [
      [2000, 4], [5000, 2], [5000, 4], [5000, 8], [5000, 16], [20000, 8],
      // The same data with a small output segment cap: memory follows the cap, not the input.
      [20000, 8, 256 * KB], [20000, 8, 64 * KB],
    ];
    // `--rows <n>`: one more case at the default cap, e.g. 200000 to fill a 16 MB output segment.
    if (flag("rows")) cases.push([Number(flag("rows")), 8]);
    for (const [totalRows, l0, cap] of cases) rows.push(await benchCompaction(totalRows, l0, cap));
    table(
      `Leveled compaction: L0 segments merged into an overlapping L1 (4 KB blocks, block-streaming k-way merge, ${READ_AHEAD_BYTES === undefined ? "256 KB read-ahead windows" : `read-ahead ${READ_AHEAD_BYTES} bytes`})`,
      ["rows", "L0 segments", "segment cap", "input segments", "input MB", "largest segment KB", "~blocks", "steps", "ms", "rows/s", "store GETs", "ms in GET / PUT / DELETE", "largest GET KB", "peak live heap +MB", "peak RSS +MB", "outputs"],
      rows.map((r) => [
        r.rows, r.l0Segments, r.maxSegmentBytes ? `${kb(r.maxSegmentBytes)} KB` : "16 MB", r.inputSegments, mb(r.inputBytes), kb(r.largestSegmentBytes), r.blocks, r.steps, ms(r.durationMs),
        ((r.rows / r.durationMs) * 1000).toFixed(0), r.gets, `${ms(r.getMs)} / ${ms(r.putMs)} / ${ms(r.deleteMs)}`, kb(r.maxGetBytes), mb(r.peakLiveHeapDelta), mb(r.peakRssDelta), r.outputs,
      ]),
    );
    console.log(
      "\nPeak live heap: heap in use after a forced collection at every 4th store call of a second, untimed run, over the heap before the compaction" +
        (ENDPOINT ? "." : " (the output objects the in-memory store keeps are subtracted)."),
    );
  }
  if (!ONLY || ONLY === "packs") {
    const rows = await benchPacks();
    table("Delta pack catch-up", ["operation", "p50 ms", "p95 ms", "LIST calls", "GET calls", "KB read"], rows);
  }
} finally {
  await cleanup();
}
process.exit(0);
