/**
 * Runs ONE query class against one cached workspace in its own process, so
 * the process's peak RSS (`getrusage` `ru_maxrss`) belongs to that class:
 * `bun benchmarks/search/src/query-runner.ts <rows> <classId> [impl]`.
 *
 * Cold run: a fresh reader from `impl.open` (empty in-process caches).
 * Warm run: the same reader again. `SB_BENCH_COLD_RUNS` cold runs (default 3)
 * each followed by `SB_BENCH_WARM_RUNS` warm runs (default 3) on that reader.
 * Prints one JSON object on stdout.
 */

import { readFileSync } from "node:fs";
import path from "node:path";
import { FileSystemObjectStore } from "../../../packages/node/src/index.ts";
import { CountingObjectStore, type ReadCounters } from "./counting-store.ts";
import { SCHEMA } from "./generator.ts";
import type { SearchImplementation, SearchOutcome } from "./implementation.ts";
import { todayImplementation } from "./impl-today.ts";
import { cacheDirFor, storeDirFor, type WorkspaceMeta } from "./paths.ts";
import { buildQueryClasses } from "./query-classes.ts";

/** Implementations the runner can select by name. A later phase adds its own here. */
export const IMPLEMENTATIONS: Record<string, SearchImplementation> = {
  [todayImplementation.name]: todayImplementation,
};

export interface RunSample {
  ms: number;
  /** User + system CPU time of this process during the query (all threads). */
  cpuMs: number;
  reads: ReadCounters;
  outcome: SearchOutcome;
}

export interface QueryRunReport {
  rows: number;
  implementation: string;
  classId: string;
  cold: RunSample[];
  warm: RunSample[];
  coldRuns: number;
  warmRunsPerCold: number;
  /** Process RSS after loading WASM and opening the store, before any query. */
  baselineRssBytes: number;
  /** `getrusage` max RSS of this process at the end (whole process lifetime). */
  peakRssBytes: number;
}

async function main() {
  const rows = Number(process.argv[2]);
  const classId = process.argv[3]!;
  const implName = process.argv[4] ?? todayImplementation.name;
  const impl = IMPLEMENTATIONS[implName];
  if (!impl) throw new Error(`unknown implementation ${implName}`);
  const coldRuns = Number(process.env.SB_BENCH_COLD_RUNS ?? 3);
  const warmRuns = Number(process.env.SB_BENCH_WARM_RUNS ?? 3);

  const meta = JSON.parse(readFileSync(path.join(cacheDirFor(rows), "meta.json"), "utf8")) as WorkspaceMeta;
  const qc = buildQueryClasses(meta).find((q) => q.id === classId);
  if (!qc) throw new Error(`unknown query class ${classId}`);
  const store = new FileSystemObjectStore(storeDirFor(rows));
  const ctx = { workspaceId: meta.workspaceId, schema: SCHEMA };

  // Load WASM before the baseline so it is not attributed to the query.
  await impl.open(new CountingObjectStore(store), ctx);
  Bun.gc(true);
  const baselineRssBytes = process.memoryUsage().rss;

  const cold: RunSample[] = [];
  const warm: RunSample[] = [];
  const once = async (reader: Awaited<ReturnType<SearchImplementation["open"]>>, counting: CountingObjectStore) => {
    counting.reset();
    // Progress on stderr, so a run killed for RSS or time still shows how far it got.
    const progress = setInterval(() => {
      const r = counting.snapshot();
      console.error(
        `[progress] ${r.gets + r.rangeGets} reads, ${r.bytesRead} bytes, rss ${process.memoryUsage().rss} bytes`,
      );
    }, 1000);
    const cpu0 = process.cpuUsage();
    const t0 = performance.now();
    let outcome: SearchOutcome;
    try {
      outcome = await reader.query(qc.spec, qc.syncGroups);
    } catch (err) {
      const r = counting.snapshot();
      console.error(
        `[error] query failed after ${(performance.now() - t0).toFixed(0)} ms, ${r.gets + r.rangeGets} reads, ${r.bytesRead} bytes read, rss ${process.memoryUsage().rss} bytes: ${err instanceof Error ? (err.stack ?? err.message) : String(err)}`,
      );
      process.exit(2);
    } finally {
      clearInterval(progress);
    }
    const ms = performance.now() - t0;
    const cpu = process.cpuUsage(cpu0);
    const reads = counting.snapshot();
    // Release this run's segment blobs before the next run (untimed), so the
    // process's peak RSS is that of one query rather than of garbage piling up.
    Bun.gc(true);
    return { ms, cpuMs: (cpu.user + cpu.system) / 1000, reads, outcome };
  };
  for (let c = 0; c < coldRuns; c++) {
    const counting = new CountingObjectStore(store);
    const reader = await impl.open(counting, ctx);
    cold.push(await once(reader, counting));
    for (let w = 0; w < warmRuns; w++) warm.push(await once(reader, counting));
  }
  const report: QueryRunReport = {
    rows,
    implementation: impl.name,
    classId,
    cold,
    warm,
    coldRuns,
    warmRunsPerCold: warmRuns,
    baselineRssBytes,
    peakRssBytes: process.resourceUsage().maxRSS * 1024,
  };
  process.stdout.write(JSON.stringify(report));
}

if (import.meta.main) await main();
