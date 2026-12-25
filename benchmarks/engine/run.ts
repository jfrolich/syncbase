/**
 * Engine benchmark driver: the Rust engine (WASM), rows loaded by
 * `hydrateRows` and by `applyServerBatch`. The TypeScript engine it was
 * compared with is gone (RFC 0004 Phase 4); its last numbers are in
 * `results/rfc0004-phase3b-engine.md` (the `ts/*` columns).
 *
 *   bun run bench:engine [--rows 50000] [--label after] [--runs 1]
 *
 * Every load runs `src/scenario.ts` in its own Bun process; with `--runs n`
 * each runs n times and every number is the median.
 * Writes `results/<label>.json` and `results/<label>.md`.
 * `SYNCBASE_ENGINE=blood` benchmarks the Blood engine instead of the Rust one.
 * `SB_WASM_FILE=<path>` benchmarks another build of the WASM bundle.
 */

import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { engineEnv } from "../../scripts/blood-engine.ts";

function arg(name: string, fallback: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1]! : fallback;
}

const rows = arg("rows", "50000");
const label = arg("label", new Date().toISOString().slice(0, 10));
const runs = Number(arg("runs", "1"));
const pairs = [
  ["wasm", "hydrate"],
  ["wasm", "batch"],
] as const;

type Result = Record<string, unknown>;

async function scenario(engine: string, load: string): Promise<Result> {
  const child = Bun.spawn(
    ["bun", path.join(import.meta.dir, "src/scenario.ts"), "--load", load, "--rows", rows],
    { stdout: "pipe", stderr: "inherit", env: engineEnv() },
  );
  const text = await new Response(child.stdout).text();
  if ((await child.exited) !== 0) throw new Error(`${engine}/${load} failed:\n${text}`);
  return JSON.parse(text.trim().split("\n").pop()!) as Result;
}

function median(xs: number[]): number {
  const s = [...xs].sort((a, b) => a - b);
  return s[s.length >> 1]!;
}

/** Median of every numeric field (and of every `p50Us`/`p95Us`) across runs. */
function combine(results: Result[]): Result {
  const out: Result = { ...results[0] };
  for (const [k, v] of Object.entries(results[0]!)) {
    if (typeof v === "number") out[k] = median(results.map((r) => r[k] as number));
    else if (v && typeof v === "object" && "p50Us" in v) {
      out[k] = {
        p50Us: median(results.map((r) => (r[k] as { p50Us: number }).p50Us)),
        p95Us: median(results.map((r) => (r[k] as { p95Us: number }).p95Us)),
        n: (v as unknown as { n: number }).n,
      };
    }
  }
  if (runs > 1) out.runs = runs;
  return out;
}

const results: Record<string, Result> = {};
for (const [engine, load] of pairs) {
  const all: Result[] = [];
  for (let r = 0; r < runs; r++) {
    process.stderr.write(`${engine}/${load} run ${r + 1}/${runs}...\n`);
    all.push(await scenario(engine, load));
  }
  results[`${engine}/${load}`] = combine(all);
}

const fmtUs = (us: number) => (us >= 1000 ? `${(us / 1000).toFixed(1)} ms` : `${us.toFixed(1)} us`);
const cell = (r: Result | undefined, key: string): string => {
  const v = r?.[key];
  if (v === undefined) return "-";
  if (typeof v === "number") return key.endsWith("MB") ? `${v} MB` : `${v} ms`;
  if (typeof v === "object" && v && "p50Us" in v) return fmtUs((v as { p50Us: number }).p50Us);
  return String(v);
};

const rowsOf: Array<[string, string]> = [
  ["load (total)", "loadMs"],
  ["load, JS side", "loadJsMs"],
  ["load, inside WASM", "loadWasmMs"],
  ["RSS growth after load", "rssGrowthMB"],
  ["WASM memory after load", "wasmMemoryMB"],
  ["get, first read (p50)", "loaded.getCold"],
  ["get, repeated (p50)", "loaded.getRepeated"],
  ["count, 2,500 matches", "loaded.count2500"],
  ["list top 50 of 2,500, unsorted", "loaded.listUnsorted50of2500"],
  ["list top 50 of 2,500, sorted by priority", "loaded.listSorted50of2500"],
  ["full text top 20", "loaded.fullTextTop20"],
  ["scanIndex, 2,500 rows", "loaded.scanIndex2500"],
  ["linear list group: page of 100 of 500, by sortKey", "loaded.linearGroupPage100of500"],
  ["linear list group: count of 500", "loaded.linearGroupCount500"],
  ["linear search: team + title prefix, 100 by sortKey", "loaded.linearSearchPrefix100"],
  ["optimistic patch (applyLocal)", "loaded.optimisticPatch"],
  ["evictRows 5,000 (loaded rows)", "loaded.evict5000Ms"],
  ["flushL0 (WASM)", "flushL0Ms"],
  ["flushed: get, first read", "flushed.getCold"],
  ["flushed: get, repeated", "flushed.getRepeated"],
  ["flushed: count, 2,500", "flushed.count2500"],
  ["flushed: list unsorted", "flushed.listUnsorted50of2500"],
  ["flushed: list sorted", "flushed.listSorted50of2500"],
  ["flushed: full text top 20", "flushed.fullTextTop20"],
  ["flushed: scanIndex 2,500", "flushed.scanIndex2500"],
  ["flushed: linear group page", "flushed.linearGroupPage100of500"],
  ["flushed: linear group count", "flushed.linearGroupCount500"],
  ["flushed: linear search prefix", "flushed.linearSearchPrefix100"],
  ["flushed: evictRows 5,000", "flushed.evict5000Ms"],
];

const cols = pairs.map(([e, l]) => `${e}/${l}`);
const md = [
  `# Engine benchmark: ${label}`,
  "",
  `${rows} rows of about 1 KB, p50 of each operation, Bun ${Bun.version}, ${runs} run(s) per column (median).`,
  "Columns: engine / how the rows were loaded. \"flushed\" rows are read from row segments after `flushL0`.",
  "The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.",
  "",
  `| operation | ${cols.join(" | ")} |`,
  `| --- | ${cols.map(() => "---").join(" | ")} |`,
  ...rowsOf.map(([name, key]) => `| ${name} | ${cols.map((c) => cell(results[c], key)).join(" | ")} |`),
  "",
].join("\n");

const dir = path.join(import.meta.dir, "results");
mkdirSync(dir, { recursive: true });
writeFileSync(path.join(dir, `${label}.json`), JSON.stringify({ label, rows: Number(rows), runs, bun: Bun.version, results }, null, 2) + "\n");
writeFileSync(path.join(dir, `${label}.md`), md);
console.log(md);
