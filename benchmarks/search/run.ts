/**
 * Search benchmark driver (RFC 0003 Phase 0).
 *
 *   bun benchmarks/search/run.ts [--sizes 100000,1000000] [--impl <name>] [--classes a,b] [--rebuild]
 *
 * For every size: build (or reuse) the cached workspace in its own Bun
 * process, then run every query class in its own Bun process, each watched
 * for RSS and time. Writes `results/<date>-<label>.json` and `.md`.
 */

import { existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { FileSystemObjectStore } from "../../packages/node/src/index.ts";
import { GENERATOR_VERSION } from "./src/generator.ts";
import type { QueryRunReport, RunSample } from "./src/query-runner.ts";
import { buildQueryClasses, type QueryClass } from "./src/query-classes.ts";
import { RESULTS_DIR, cacheDirFor, storeDirFor, wasmBundleHash, type WorkspaceMeta } from "./src/paths.ts";
import { type StoreStats, storeStats } from "./src/store-stats.ts";

const GB = 1024 ** 3;
const MAX_RSS_BYTES = Number(process.env.SB_BENCH_MAX_RSS_GB ?? 6) * GB;
const MAX_LOAD_MS = Number(process.env.SB_BENCH_MAX_LOAD_MIN ?? 30) * 60_000;
const MAX_QUERY_MS = Number(process.env.SB_BENCH_MAX_QUERY_MIN ?? 15) * 60_000;
/** Added when the largest size cannot be built or queried within the limits. */
const FALLBACK_SIZE = 300_000;

function arg(name: string): string | undefined {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1] : undefined;
}

interface ChildOutcome {
  ok: boolean;
  exitCode: number | null;
  signal: string | null;
  /** Why the watcher killed the child, if it did. */
  killedFor?: string;
  elapsedMs: number;
  /** Largest RSS the watcher saw (sampled every 500 ms with `ps`). */
  maxSampledRssBytes: number;
  stdout: string;
  stderrTail: string;
}

/** Spawn a Bun child, sample its RSS with `ps`, and kill it over the limits. */
async function runWatched(args: string[], maxMs: number, echo: boolean): Promise<ChildOutcome> {
  const started = performance.now();
  const child = Bun.spawn(["bun", ...args], { stdout: "pipe", stderr: "pipe", cwd: import.meta.dir });
  let maxRss = 0;
  let killedFor: string | undefined;
  const stderrChunks: string[] = [];
  const readErr = (async () => {
    const dec = new TextDecoder();
    const reader = (child.stderr as ReadableStream<Uint8Array>).getReader();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      const text = dec.decode(value, { stream: true });
      stderrChunks.push(text);
      if (echo) process.stderr.write(text);
    }
  })();
  const timer = setInterval(() => {
    const ps = Bun.spawnSync(["ps", "-o", "rss=", "-p", String(child.pid)]);
    const kb = Number(new TextDecoder().decode(ps.stdout).trim());
    if (Number.isFinite(kb) && kb > 0) maxRss = Math.max(maxRss, kb * 1024);
    if (!killedFor && maxRss > MAX_RSS_BYTES) {
      killedFor = `RSS ${(maxRss / GB).toFixed(2)} GiB over the ${(MAX_RSS_BYTES / GB).toFixed(1)} GiB limit`;
      child.kill("SIGKILL");
    } else if (!killedFor && performance.now() - started > maxMs) {
      killedFor = `over the ${(maxMs / 60_000).toFixed(0)} min limit`;
      child.kill("SIGKILL");
    }
  }, 500);
  const stdout = await new Response(child.stdout).text();
  const exitCode = await child.exited;
  clearInterval(timer);
  await readErr;
  const stderr = stderrChunks.join("");
  return {
    ok: exitCode === 0 && !killedFor,
    exitCode,
    signal: child.signalCode === null ? null : String(child.signalCode),
    ...(killedFor ? { killedFor } : {}),
    elapsedMs: Math.round(performance.now() - started),
    maxSampledRssBytes: maxRss,
    stdout,
    stderrTail: stderr.slice(-2000),
  };
}

function readMeta(rows: number): WorkspaceMeta | null {
  const p = path.join(cacheDirFor(rows), "meta.json");
  if (!existsSync(p)) return null;
  const meta = JSON.parse(readFileSync(p, "utf8")) as WorkspaceMeta;
  if (meta.generatorVersion !== GENERATOR_VERSION || meta.wasmBundleHash !== wasmBundleHash()) return null;
  return meta;
}

const median = (xs: number[]) => {
  if (xs.length === 0) return NaN;
  const s = [...xs].sort((a, b) => a - b);
  const m = s.length >> 1;
  return s.length % 2 ? s[m]! : (s[m - 1]! + s[m]!) / 2;
};

interface ModeSummary {
  runs: number;
  medianMs: number;
  minMs: number;
  maxMs: number;
  medianCpuMs: number;
  /** Counters of the first run of this mode (they are identical across runs of a mode). */
  gets: number;
  rangeGets: number;
  objectReads: number;
  distinctObjects: number;
  bytesRead: number;
  bytesByClass: Record<string, number>;
  /** Whether every run of this mode read the same counts. */
  countsStable: boolean;
}

function summarize(samples: RunSample[]): ModeSummary | null {
  if (samples.length === 0) return null;
  const first = samples[0]!.reads;
  return {
    runs: samples.length,
    medianMs: median(samples.map((s) => s.ms)),
    minMs: Math.min(...samples.map((s) => s.ms)),
    maxMs: Math.max(...samples.map((s) => s.ms)),
    medianCpuMs: median(samples.map((s) => s.cpuMs)),
    gets: first.gets,
    rangeGets: first.rangeGets,
    objectReads: first.gets + first.rangeGets,
    distinctObjects: first.distinctObjects,
    bytesRead: first.bytesRead,
    bytesByClass: first.bytesByClass,
    countsStable: samples.every(
      (s) => s.reads.gets === first.gets && s.reads.rangeGets === first.rangeGets && s.reads.bytesRead === first.bytesRead,
    ),
  };
}

interface QueryResultRow {
  classId: string;
  description: string;
  syncGroups: string[];
  spec: QueryClass["spec"];
  terms: QueryClass["terms"];
  expectedMatches?: number;
  ok: boolean;
  failure?: Omit<ChildOutcome, "stdout">;
  hits?: number;
  total?: number;
  responseBytes?: number;
  topIds?: string[];
  cold?: ModeSummary | null;
  warm?: ModeSummary | null;
  baselineRssBytes?: number;
  peakRssBytes?: number;
  runs?: { cold: number; warmPerCold: number };
}

interface SizeResult {
  rows: number;
  load: {
    ok: boolean;
    cached: boolean;
    meta?: Omit<WorkspaceMeta, "words" | "descriptionDf" | "descriptionDfByTeam">;
    failure?: unknown;
    /** Earlier aborted loads of this size (`.cache/<rows>/load-failures/`), e.g. with default settings. */
    earlierFailures?: unknown[];
  };
  store?: StoreStats;
  queries: QueryResultRow[];
}

async function runSize(rows: number, impl: string, classFilter: Set<string> | null, rebuild: boolean): Promise<SizeResult> {
  let meta = rebuild ? null : readMeta(rows);
  const cached = meta !== null;
  const failurePath = path.join(cacheDirFor(rows), "failure.json");
  if (!meta && !rebuild && existsSync(failurePath)) {
    // A load that already failed with this generator and bundle is not retried (it takes up to the time limit).
    const failure = JSON.parse(readFileSync(failurePath, "utf8"));
    if (failure.generatorVersion === GENERATOR_VERSION && failure.wasmBundleHash === wasmBundleHash()) {
      console.error(`== ${rows} rows: reusing the recorded load failure (${failure.reason}); pass --rebuild to retry`);
      return { rows, load: { ok: false, cached: true, failure: { loaderFailure: failure } }, queries: [] };
    }
  }
  if (!meta) {
    console.error(`== building ${rows} rows`);
    const out = await runWatched(["src/load.ts", String(rows)], MAX_LOAD_MS, true);
    if (!out.ok) {
      const failure = existsSync(failurePath) ? JSON.parse(readFileSync(failurePath, "utf8")) : null;
      const lastProgress = out.stderrTail.split("\n").filter((l) => l.startsWith(`[load ${rows}]`)).pop();
      return {
        rows,
        load: { ok: false, cached: false, failure: { ...out, stdout: undefined, lastProgress, loaderFailure: failure } },
        queries: [],
      };
    }
    meta = readMeta(rows)!;
  }
  const { words: _w, descriptionDf: _d, descriptionDfByTeam: _t, ...metaSummary } = meta;
  const store = await storeStats(new FileSystemObjectStore(storeDirFor(rows)), meta.workspaceId);
  const failuresDir = path.join(cacheDirFor(rows), "load-failures");
  const earlierFailures = existsSync(failuresDir)
    ? readdirSync(failuresDir)
        .sort()
        .map((f) => JSON.parse(readFileSync(path.join(failuresDir, f), "utf8")) as unknown)
    : [];
  const result: SizeResult = {
    rows,
    load: { ok: true, cached, meta: metaSummary, ...(earlierFailures.length > 0 ? { earlierFailures } : {}) },
    store,
    queries: [],
  };

  for (const qc of buildQueryClasses(meta)) {
    if (classFilter && !classFilter.has(qc.id)) continue;
    console.error(`== ${rows} rows: ${qc.id}`);
    const out = await runWatched(["src/query-runner.ts", String(rows), qc.id, impl], MAX_QUERY_MS, false);
    const base: QueryResultRow = {
      classId: qc.id,
      description: qc.description,
      syncGroups: qc.syncGroups,
      spec: qc.spec,
      terms: qc.terms,
      ...(qc.expectedMatches !== undefined ? { expectedMatches: qc.expectedMatches } : {}),
      ok: out.ok,
    };
    if (!out.ok) {
      const { stdout: _s, ...failure } = out;
      console.error(`   FAILED: ${out.killedFor ?? `exit ${out.exitCode}`}\n${out.stderrTail.slice(-600)}`);
      result.queries.push({ ...base, failure });
      continue;
    }
    const report = JSON.parse(out.stdout) as QueryRunReport;
    const first = report.cold[0]!.outcome;
    const row: QueryResultRow = {
      ...base,
      hits: first.hits,
      ...(first.total !== undefined ? { total: first.total } : {}),
      ...(first.responseBytes !== undefined ? { responseBytes: first.responseBytes } : {}),
      topIds: first.ids,
      cold: summarize(report.cold),
      warm: summarize(report.warm),
      baselineRssBytes: report.baselineRssBytes,
      peakRssBytes: report.peakRssBytes,
      runs: { cold: report.coldRuns, warmPerCold: report.warmRunsPerCold },
    };
    console.error(
      `   cold ${fmtMs(row.cold!.medianMs)} ms, ${row.cold!.objectReads} reads, ${fmtBytes(row.cold!.bytesRead)}; warm ${fmtMs(row.warm?.medianMs)} ms; peak RSS ${fmtBytes(report.peakRssBytes)}`,
    );
    result.queries.push(row);
  }
  return result;
}

const fmtBytes = (n: number | undefined) =>
  n === undefined ? "" : n >= 1e9 ? `${(n / 1e9).toFixed(2)} GB` : n >= 1e6 ? `${(n / 1e6).toFixed(1)} MB` : n >= 1e3 ? `${(n / 1e3).toFixed(1)} KB` : `${n} B`;
const fmtMs = (n: number | undefined) => (n === undefined || Number.isNaN(n) ? "" : n >= 100 ? n.toFixed(0) : n.toFixed(1));

function markdown(report: { date: string; label: string; implementation: string; host: string; sizes: SizeResult[]; notes: string[] }): string {
  const out: string[] = [];
  out.push(`# Search benchmark ${report.label}, ${report.date}`, "");
  out.push(`Implementation: \`${report.implementation}\`. Host: ${report.host}.`, "");
  out.push(
    "Columns: *reads* = object `get`s (whole) + range `get`s; *objects* = distinct keys; *bytes* = body bytes read; *ms* = median wall time and *cpu ms* = median user+system CPU time, both in the runner process (store on local disk in the OS page cache, so no network latency); *peak RSS* = `getrusage` max RSS of the runner process, which ran only this class. Cold = fresh reader (empty in-process caches); warm = the same reader again. Bytes are decimal (1 MB = 10^6 B).",
    "",
  );
  for (const size of report.sizes) {
    out.push(`## ${size.rows.toLocaleString("en-US")} rows`, "");
    if (!size.load.ok) {
      out.push("**Load failed:**", "", "```json", JSON.stringify(size.load.failure, null, 2), "```", "");
      continue;
    }
    const m = size.load.meta!;
    const s = size.store!;
    out.push(
      `Load: ${(m.loadMs / 1000).toFixed(0)} s, peak RSS ${fmtBytes(m.loadPeakRssBytes)}, ${m.flushes} consolidations, ${m.compactions} compactions${m.maxLoadedRows ? `, **sequencer \`maxLoadedRows\` ${m.maxLoadedRows}${m.restartEveryRows ? ` and a sequencer restart every ${m.restartEveryRows} rows` : ""}** (load knobs: change load time and memory, not the stored layout)` : ""}${size.load.cached ? " (cached store reused)" : ""}. Text: ${fmtBytes(m.textBytes)}.`,
      "",
      ...(size.load.earlierFailures ?? []).flatMap((f) => ["Earlier aborted load of this size:", "", "```json", JSON.stringify(f, null, 2), "```", ""]),
      `Store: ${s.segments} segments (${Object.entries(s.segmentsByLevel).map(([l, n]) => `L${l}: ${n}`).join(", ")}; ${s.dedupOnlySegments} dedup-only), segment bytes ${fmtBytes(s.segmentBytes)} (largest ${fmtBytes(s.largestSegmentBytes)}), total stored ${fmtBytes(s.totalStoredBytes)} (${Object.entries(s.storedBytesByClass).map(([c, n]) => `${c} ${fmtBytes(n)}`).join(", ")}). Posting blocks ${fmtBytes(s.postingBlockBytes)} = ${(s.postingShareOfSegmentBytes * 100).toFixed(1)}% of segment bytes (full-text ${(s.fullTextPostingShareOfSegmentBytes * 100).toFixed(1)}%); data blocks ${fmtBytes(s.dataBlockBytes)}; footers ${fmtBytes(s.footerBytes)}.`,
      "",
      "| query | terms (df) | matches | hits | cold reads | cold objects | cold bytes | cold ms | cold cpu ms | warm reads | warm bytes | warm ms | peak RSS |",
      "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    );
    for (const q of size.queries) {
      const terms = q.terms.map((t) => `${t.word} (${t.df.toLocaleString("en-US")})`).join(", ") || "-";
      const matches = q.total !== undefined ? `${q.total} (total)` : q.expectedMatches !== undefined ? String(q.expectedMatches) : "";
      if (!q.ok) {
        out.push(`| ${q.classId} | ${terms} | ${matches} | FAILED: ${q.failure?.killedFor ?? `exit ${q.failure?.exitCode}`} | | | | | | | | | ${fmtBytes(q.failure?.maxSampledRssBytes)} (sampled) |`);
        continue;
      }
      out.push(
        `| ${q.classId} | ${terms} | ${matches} | ${q.hits} | ${q.cold?.objectReads ?? ""} | ${q.cold?.distinctObjects ?? ""} | ${fmtBytes(q.cold?.bytesRead)} | ${fmtMs(q.cold?.medianMs)} | ${fmtMs(q.cold?.medianCpuMs)} | ${q.warm?.objectReads ?? "-"} | ${fmtBytes(q.warm?.bytesRead)} | ${fmtMs(q.warm?.medianMs)} | ${fmtBytes(q.peakRssBytes)} |`,
      );
    }
    out.push("");
    const failed = size.queries.filter((q) => !q.ok);
    if (failed.length > 0) {
      out.push("Failures:", "");
      for (const q of failed) {
        const f = q.failure!;
        const errLine = f.stderrTail.trim().split("\n").filter((l) => /error|panic|abort|memory|RangeError/i.test(l)).slice(-3).join(" / ");
        const lastProgress = f.stderrTail.split("\n").filter((l) => l.startsWith("[progress]")).pop();
        out.push(
          `- \`${q.classId}\`: ${f.killedFor ?? `exit ${f.exitCode}${f.signal ? ` (${f.signal})` : ""}`} after ${(f.elapsedMs / 1000).toFixed(1)} s, max sampled RSS ${fmtBytes(f.maxSampledRssBytes)}${lastProgress ? `; last progress: \`${lastProgress}\`` : ""}${errLine ? `; error: \`${errLine.slice(0, 400)}\`` : ""}`,
        );
      }
      out.push("");
    }
  }
  if (report.notes.length > 0) out.push("## Notes", "", ...report.notes.map((n) => `- ${n}`), "");
  return out.join("\n");
}

async function main() {
  const sizes = (arg("sizes") ?? "100000,1000000").split(",").map(Number);
  const impl = arg("impl") ?? "today-worker-sync-query";
  const label = arg("label") ?? "baseline";
  const classes = arg("classes");
  const classFilter = classes ? new Set(classes.split(",")) : null;
  const rebuild = process.argv.includes("--rebuild");
  const date = new Date().toISOString().slice(0, 10);
  const notes: string[] = [
    `Runs per query class: ${process.env.SB_BENCH_COLD_RUNS ?? 3} cold, each followed by ${process.env.SB_BENCH_WARM_RUNS ?? 3} warm, all in one process. Limits: RSS ${(MAX_RSS_BYTES / GB).toFixed(1)} GiB (sampled every 500 ms with \`ps\`), load ${MAX_LOAD_MS / 60_000} min, query class ${MAX_QUERY_MS / 60_000} min.`,
  ];

  const results: SizeResult[] = [];
  for (const rows of sizes) {
    const r = await runSize(rows, impl, classFilter, rebuild);
    results.push(r);
    const largest = rows === Math.max(...sizes);
    const queriesFailed = r.queries.some((q) => !q.ok);
    if (largest && (!r.load.ok || queriesFailed) && !sizes.includes(FALLBACK_SIZE) && rows > FALLBACK_SIZE) {
      notes.push(`${rows} rows did not complete within the limits; added ${FALLBACK_SIZE} rows.`);
      results.push(await runSize(FALLBACK_SIZE, impl, classFilter, rebuild));
    }
  }
  results.sort((a, b) => a.rows - b.rows);

  const host = `${process.platform} ${process.arch}, Bun ${Bun.version}, ${navigator.hardwareConcurrency} cores`;
  const report = { date, label, implementation: impl, host, wasmBundleHash: wasmBundleHash(), limits: { maxRssBytes: MAX_RSS_BYTES, maxLoadMs: MAX_LOAD_MS, maxQueryMs: MAX_QUERY_MS }, sizes: results, notes };
  mkdirSync(RESULTS_DIR, { recursive: true });
  const base = path.join(RESULTS_DIR, `${date}-${label}`);
  writeFileSync(`${base}.json`, JSON.stringify(report, null, 2) + "\n");
  writeFileSync(`${base}.md`, markdown(report));
  console.error(`wrote ${base}.json and ${base}.md`);
}

await main();
