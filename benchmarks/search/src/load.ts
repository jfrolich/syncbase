/**
 * Builds one benchmark workspace the way production does and caches it on
 * disk: `bun benchmarks/search/src/load.ts <rows>`.
 *
 * Commits go through `WorkspaceSequencer` over a `FileSystemObjectStore`
 * (`.cache/<rows>/store`), with a DO-SQLite-shaped hot WAL in memory, the
 * default consolidation thresholds (200 events or 256 KB), delta packs on,
 * and automatic leveled compaction with default options (the cluster server
 * default). At the end the remaining hot WAL is consolidated and compaction
 * drained, so every row is in object storage and queries need no hot rows.
 *
 * Writes `.cache/<rows>/meta.json` (term frequencies, team sizes, timings)
 * only on success. Aborts with exit code 3 once RSS passes the limit or the
 * load passes the time budget, after writing `.cache/<rows>/failure.json`.
 */

import { Database } from "bun:sqlite";
import { existsSync, mkdirSync, renameSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import { type MutationOp, type RustWasmModule, type ScalarValue } from "../../../packages/client/src/index.ts";
import { RustEngine } from "../../../packages/runtime/src/rust-engine.ts";
import {
  type SqlStorageLike,
  WorkspaceSequencer,
  createWasmSegmentCodec,
} from "../../../packages/cf/src/index.ts";
import { FileSystemObjectStore } from "../../../packages/node/src/index.ts";
import {
  ALL_TEAM_GROUPS,
  DEFAULT_SEED,
  GENERATOR_VERSION,
  IssueGenerator,
  MODEL,
  SCHEMA,
  TEAM_COUNT,
  VOCAB_SIZE,
  ZIPF_S,
  teamId,
} from "./generator.ts";
import { CACHE_DIR, WORKSPACE_ID, cacheDirFor, wasmBundleHash, type WorkspaceMeta } from "./paths.ts";

const COMMIT_SIZE = 100;
const GB = 1024 ** 3;

function memorySql(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
}

async function main() {
  const rows = Number(process.argv[2]);
  if (!Number.isInteger(rows) || rows <= 0) throw new Error("usage: load.ts <rows>");
  const maxRssBytes = Number(process.env.SB_BENCH_MAX_RSS_GB ?? 6) * GB;
  const maxMs = Number(process.env.SB_BENCH_MAX_LOAD_MIN ?? 30) * 60_000;

  // Opt-in, recorded in meta.json: the sequencer's in-memory row limit. It
  // changes load time and memory, not what is written to object storage.
  const maxLoadedRows = process.env.SB_BENCH_MAX_LOADED_ROWS ? Number(process.env.SB_BENCH_MAX_LOADED_ROWS) : undefined;

  const dir = cacheDirFor(rows);
  // Keep earlier load failures of this size: they are results too.
  const failurePath = path.join(dir, "failure.json");
  if (existsSync(failurePath)) {
    mkdirSync(path.join(dir, "load-failures"), { recursive: true });
    renameSync(failurePath, path.join(dir, "load-failures", `${Date.now()}.json`));
  }
  rmSync(path.join(dir, "store"), { recursive: true, force: true });
  rmSync(path.join(dir, "meta.json"), { force: true });
  mkdirSync(dir, { recursive: true });
  const store = new FileSystemObjectStore(path.join(dir, "store"));
  const wasm = await loadSyncbaseWasm();
  const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
  const metrics = { flushes: 0, compactions: 0, compactionErrors: [] as string[] };
  // Opt-in: drop the sequencer and its engine every N rows and open a new one
  // over the same SQLite WAL and store, as a Durable Object restart does.
  const restartEvery = process.env.SB_BENCH_RESTART_EVERY_ROWS ? Number(process.env.SB_BENCH_RESTART_EVERY_ROWS) : undefined;
  const sql = memorySql();
  let engine: RustEngine | null = null;
  const openSequencer = () => {
    engine = new RustEngine(wasm as unknown as RustWasmModule, SCHEMA);
    return new WorkspaceSequencer({
      workspaceId: WORKSPACE_ID,
      schema: SCHEMA,
      sql,
      objectStore: store,
      r2: store,
      wasm,
      engine,
      segmentCodec: codec,
      autoCompaction: true,
      ...(maxLoadedRows !== undefined ? { maxLoadedRows } : {}),
      onMetric: (e) => {
        if (e.type === "flush_l0") metrics.flushes++;
        else if (e.type === "compact") metrics.compactions++;
        else if (e.type === "reject" && e.reason?.startsWith("compaction_error")) metrics.compactionErrors.push(e.reason);
      },
    });
  };
  let seq = openSequencer();
  let restarts = 0;

  const gen = new IssueGenerator(DEFAULT_SEED);
  const started = performance.now();
  let peakRss = 0;
  let localSeq = 0;
  let textBytes = 0;
  const progressEvery = Math.max(COMMIT_SIZE, Math.floor(rows / 20 / COMMIT_SIZE) * COMMIT_SIZE);

  const fail = (reason: string, at: number) => {
    const failure = {
      rows,
      generatorVersion: GENERATOR_VERSION,
      wasmBundleHash: wasmBundleHash(),
      limits: { maxRssBytes, maxMs },
      maxLoadedRows: maxLoadedRows ?? "default",
      restartEveryRows: restartEvery ?? null,
      restarts,
      stoppedAtRow: at,
      reason,
      elapsedMs: Math.round(performance.now() - started),
      rssBytes: process.memoryUsage().rss,
      peakRssBytes: Math.max(peakRss, process.resourceUsage().maxRSS * 1024),
      flushes: metrics.flushes,
      compactions: metrics.compactions,
    };
    writeFileSync(path.join(dir, "failure.json"), JSON.stringify(failure, null, 2));
    console.error(`[load ${rows}] ABORT: ${reason}`, failure);
    process.exit(3);
  };

  for (let i = 0; i < rows; i += COMMIT_SIZE) {
    const ops: MutationOp[] = [];
    for (let j = i; j < Math.min(rows, i + COMMIT_SIZE); j++) {
      const r = gen.row(j);
      textBytes += r.title.length + r.description.length;
      const fields: Record<string, ScalarValue> = {
        title: r.title,
        description: r.description,
        teamId: r.teamId,
        status: r.status,
      };
      ops.push({ op: "put", model: MODEL, id: r.id, fields, syncGroups: r.syncGroups });
    }
    await seq.commitBatch({
      userId: "loader",
      syncGroups: ALL_TEAM_GROUPS,
      mutations: ops.map((op) => ({ localSeq: ++localSeq, clientEventId: `load-${localSeq}`, op })),
    });
    const done = i + ops.length;
    if (restartEvery && done % restartEvery === 0 && done < rows) {
      await seq.waitForBackgroundWork();
      (engine as RustEngine | null)?.raw.free?.();
      seq = openSequencer();
      restarts++;
    }
    const rss = process.memoryUsage().rss;
    if (rss > peakRss) peakRss = rss;
    if (rss > maxRssBytes) fail(`RSS ${(rss / GB).toFixed(2)} GiB over the ${(maxRssBytes / GB).toFixed(1)} GiB limit`, i + ops.length);
    if (performance.now() - started > maxMs) fail(`load time over ${maxMs / 60_000} min`, i + ops.length);
    if ((i + ops.length) % progressEvery === 0) {
      console.error(
        `[load ${rows}] ${i + ops.length} rows, ${((performance.now() - started) / 1000).toFixed(0)} s, rss ${(rss / GB).toFixed(2)} GiB, flushes ${metrics.flushes}, compactions ${metrics.compactions}`,
      );
    }
  }
  await seq.flushL0ToR2();
  await seq.waitForBackgroundWork();
  // Drain: keep compacting until l0 is below the fan-in (no forced compaction).
  for (let k = 0; k < 8; k++) {
    const res = await seq.compactLeveled();
    if (!res.some((r) => r.status === "compacted")) break;
  }
  await seq.waitForBackgroundWork();
  const loadMs = performance.now() - started;
  const remainingHot = seq.walSize;

  const meta: WorkspaceMeta = {
    rows,
    generatorVersion: GENERATOR_VERSION,
    seed: DEFAULT_SEED,
    vocabSize: VOCAB_SIZE,
    zipfS: ZIPF_S,
    wasmBundleHash: wasmBundleHash(),
    workspaceId: WORKSPACE_ID,
    commitSize: COMMIT_SIZE,
    maxLoadedRows: maxLoadedRows ?? null,
    restartEveryRows: restartEvery ?? null,
    restarts,
    textBytes,
    loadMs: Math.round(loadMs),
    loadPeakRssBytes: Math.max(peakRss, process.resourceUsage().maxRSS * 1024),
    flushes: metrics.flushes,
    compactions: metrics.compactions,
    compactionErrors: metrics.compactionErrors,
    remainingHotEvents: remainingHot,
    teams: Array.from({ length: TEAM_COUNT }, (_, t) => ({ teamId: teamId(t), rows: gen.teamRows[t]! })),
    words: gen.words,
    descriptionDf: Array.from(gen.descriptionDf),
    descriptionDfByTeam: gen.descriptionDfByTeam.map((a) => Array.from(a)),
  };
  writeFileSync(path.join(dir, "meta.json"), JSON.stringify(meta));
  console.error(
    `[load ${rows}] done in ${(loadMs / 1000).toFixed(0)} s, peak rss ${(meta.loadPeakRssBytes / GB).toFixed(2)} GiB, flushes ${metrics.flushes}, compactions ${metrics.compactions}, hot events left ${remainingHot}`,
  );
  void CACHE_DIR;
}

await main();
