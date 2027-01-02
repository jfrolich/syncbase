/**
 * Syncbase next to Postgres, MySQL and SQLite: the same rows, the same
 * questions, one client machine. See README.md.
 *
 *   bun benchmarks/compare/run.ts [--rows 100000] [--systems syncbase-server,postgres,mysql]
 *                                 [--label name] [--iterations 300] [--concurrency 16]
 *                                 [--skip countByStatus,searchCommon]
 *
 * Systems: syncbase-server, syncbase-native, syncbase-native-bin, syncbase-native-ws,
 * syncbase-engine, postgres, postgres-async, mysql, mysql-relaxed, sqlite.
 * `syncbase-native`, `syncbase-native-bin` (`SBW1` bodies) and `syncbase-native-ws`
 * (`SBW1` frames over `/sync/ws`) run `target/syncbase-server`
 * (in `blood/`: `blood build server-main --release --lto full -o ../target/syncbase-server`). Postgres and MySQL are reached
 * at `PG_URL` and `MYSQL_URL` (defaults: the containers of the README).
 * Writes `results/<label>.json` and `results/<label>.md` after every system.
 * A run with a label that has results of the same size adds its systems to
 * them, so systems can run one at a time on a machine short of memory.
 */

import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { CREATED_AT_BASE, CREATED_AT_STEP_MS, Dataset, type Issue, type QueryPlan, STATUSES, TEAM_COUNT, extraRow, planOf, rowId, teamId } from "./src/dataset.ts";
import { type System, mysql, postgres, sqlite, syncbaseEmbedded, syncbaseNative, syncbaseServer } from "./src/systems.ts";

function arg(name: string, fallback: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1]! : fallback;
}

const ROWS = Number(arg("rows", "100000"));
const ITERATIONS = Number(arg("iterations", "300"));
const CONCURRENCY = Number(arg("concurrency", "16"));
const CONCURRENT_MS = Number(arg("concurrent-ms", "3000"));
const LOAD_BATCH = 500;
/** Reads left out (a system that cannot finish one still gets its other numbers). */
const SKIP = new Set(arg("skip", "").split(",").filter(Boolean));
const LABEL = arg("label", new Date().toISOString().slice(0, 10));
const SCRATCH = path.resolve(arg("scratch", path.join(import.meta.dir, ".cache")));
const PG_URL = process.env.PG_URL ?? "postgres://postgres:bench@127.0.0.1:5432/postgres";
const MYSQL_URL = process.env.MYSQL_URL ?? "mysql://root@127.0.0.1:3306/bench";

const FACTORIES: Record<string, () => System> = {
  "syncbase-server": () => syncbaseServer(path.join(SCRATCH, "syncbase-server")),
  "syncbase-native": () => syncbaseNative(path.join(SCRATCH, "syncbase-native")),
  "syncbase-native-bin": () => syncbaseNative(path.join(SCRATCH, "syncbase-native-bin"), { binary: true }),
  "syncbase-native-ws": () => syncbaseNative(path.join(SCRATCH, "syncbase-native-ws"), { ws: true }),
  "syncbase-engine": () => syncbaseEmbedded(),
  postgres: () => postgres(PG_URL),
  "postgres-async": () => postgres(PG_URL, { asyncCommit: true }),
  mysql: () => mysql(MYSQL_URL),
  "mysql-relaxed": () => mysql(MYSQL_URL, { relaxedFlush: true }),
  sqlite: () => sqlite(path.join(SCRATCH, "sqlite")),
};
const SYSTEMS = arg("systems", "syncbase-server,syncbase-engine,postgres,mysql,sqlite").split(",");
for (const s of SYSTEMS) if (!FACTORIES[s]) throw new Error(`unknown system ${s}; one of ${Object.keys(FACTORIES).join(", ")}`);

interface Timing {
  /** Milliseconds per call, one client. */
  p50: number;
  p95: number;
  p99: number;
  mean: number;
  n: number;
  /** Calls per second with `CONCURRENCY` clients (absent for writes measured one way only). */
  qps?: number;
  /** What the first `VERIFY_CALLS` calls returned (rows or a count): equal across systems when they agree. */
  results: number[];
}

const VERIFY_CALLS = 20;

function summarize(samples: number[], results: number[]): Timing {
  const s = [...samples].sort((a, b) => a - b);
  const at = (q: number) => +s[Math.min(s.length - 1, Math.floor(s.length * q))]!.toFixed(3);
  return { p50: at(0.5), p95: at(0.95), p99: at(0.99), mean: +(s.reduce((a, b) => a + b, 0) / s.length).toFixed(3), n: s.length, results };
}

/** `n` calls one after another, after a warm-up that is not timed. */
async function sequential(n: number, call: (i: number) => Promise<number | void>, warmup = Math.min(30, n)): Promise<Timing> {
  for (let i = 0; i < warmup; i++) await call(i);
  const samples: number[] = [];
  const results: number[] = [];
  for (let i = 0; i < n; i++) {
    const t0 = performance.now();
    const r = await call(i);
    samples.push(performance.now() - t0);
    if (i < VERIFY_CALLS && typeof r === "number") results.push(r);
  }
  return summarize(samples, results);
}

/** Calls per second of `clients` loops running for `ms`. */
async function concurrent(clients: number, ms: number, call: (i: number) => Promise<unknown>): Promise<number> {
  let next = 0;
  let done = 0;
  const started = performance.now();
  const deadline = started + ms;
  await Promise.all(
    Array.from({ length: clients }, async () => {
      while (performance.now() < deadline) {
        await call(next++);
        done++;
      }
    }),
  );
  return Math.round((done / (performance.now() - started)) * 1000);
}

interface SystemReport {
  /** The system's name in `--systems`. */
  key: string;
  name: string;
  description: string;
  loadMs: number;
  settleMs: number;
  loadRowsPerSec: number;
  storageBytes: number;
  timings: Record<string, Timing>;
}

const READS: Array<{ id: string; title: string }> = [
  { id: "get", title: "row by primary key" },
  { id: "teamPage", title: "team's first 50 rows by id (secondary index)" },
  { id: "teamStatusNewest", title: "team + status, newest 50 (compound index, sorted)" },
  { id: "createdRange", title: "createdAt range, first 50 (range scan)" },
  { id: "countTeam", title: "count of a team's rows" },
  { id: "countByStatus", title: "count per status, whole table" },
  { id: "searchRare", title: "full text, rarest word, top 10" },
  { id: "searchMid", title: "full text, word in about 2% of rows, top 10" },
  { id: "searchCommon", title: "full text, word in almost every row, top 10" },
  { id: "searchAnd2", title: "full text, two words, top 10" },
  { id: "searchInTeam", title: "full text within one team, top 10" },
];
const WRITES: Array<{ id: string; title: string }> = [
  { id: "insert1", title: "insert, 1 row per commit" },
  { id: "insert100", title: "insert, 100 rows per commit" },
  { id: "update1", title: "update one field of one row" },
];
/** Rows updated, after a settle, before the reads of `RECENT`. */
const RECENT_WRITES = 100;
/**
 * Reads next to writes. A store that keeps new rows apart from its index until a flush (Syncbase,
 * any LSM tree) reads both; the settled reads above do not show what that costs.
 */
const RECENT: Array<{ id: string; read: string; title: string }> = [
  { id: "get@recent", read: "get", title: `row by primary key, ${RECENT_WRITES} rows updated just before` },
  { id: "teamStatusNewest@recent", read: "teamStatusNewest", title: `team + status, newest 50, ${RECENT_WRITES} rows updated just before` },
  { id: "searchMid@recent", read: "searchMid", title: `full text, word in about 2% of rows, ${RECENT_WRITES} rows updated just before` },
  { id: "get@writing", read: "get", title: "row by primary key while another client updates rows" },
  { id: "searchMid@writing", read: "searchMid", title: "full text, word in about 2% of rows, while another client updates rows" },
];

/** `plan` is computed once, before any system's writes add rows to the generator's term counts. */
async function benchSystem(key: string, data: Dataset, issues: Issue[], plan: QueryPlan): Promise<SystemReport> {
  const sys = FACTORIES[key]!();
  const log = (msg: string) => process.stderr.write(`[${sys.name}] ${msg}\n`);
  try {
    await sys.reset();
    log(`loading ${ROWS} rows in commits of ${LOAD_BATCH}`);
    let t0 = performance.now();
    for (let i = 0; i < issues.length; i += LOAD_BATCH) await sys.insert(issues.slice(i, i + LOAD_BATCH));
    const loadMs = performance.now() - t0;
    t0 = performance.now();
    await sys.settle();
    const settleMs = performance.now() - t0;
    log(`loaded in ${(loadMs / 1000).toFixed(1)} s, settled in ${(settleMs / 1000).toFixed(1)} s`);
    // Before the reads: it says what state they ran on.
    const description = await sys.describe();

    // Parameters are a function of the iteration, so every system gets the same calls.
    const id = (i: number) => rowId((i * 7919 + 13) % ROWS);
    const team = (i: number) => teamId(i % TEAM_COUNT);
    const status = (i: number) => STATUSES[(i * 5 + Math.floor(i / TEAM_COUNT)) % STATUSES.length]!;
    const from = (i: number) => CREATED_AT_BASE + ((i * 104_729) % Math.max(1, ROWS - 200)) * CREATED_AT_STEP_MS;
    const reads: Record<string, (i: number) => Promise<number>> = {
      get: (i) => sys.get(id(i)),
      teamPage: (i) => sys.teamPage(team(i)),
      teamStatusNewest: (i) => sys.teamStatusNewest(team(i), status(i)),
      createdRange: (i) => sys.createdRange(from(i), from(i) + 199 * CREATED_AT_STEP_MS),
      countTeam: (i) => sys.countTeam(team(i)),
      countByStatus: () => sys.countByStatus(),
      searchRare: () => sys.search([plan.rareTerm]),
      searchMid: () => sys.search([plan.midTerm]),
      searchCommon: () => sys.search([plan.commonTerm]),
      searchAnd2: () => sys.search(plan.and2),
      searchInTeam: (i) => sys.searchInTeam([plan.midTerm], team(i)),
    };
    const timings: Record<string, Timing> = {};
    for (const { id: name } of READS) {
      if (SKIP.has(name)) continue;
      const call = reads[name]!;
      // Slow calls get fewer iterations: a 300 ms query is measured well enough by 30 of them.
      for (let i = 0; i < 3; i++) await call(i);
      const probe = performance.now();
      await call(3);
      const one = performance.now() - probe;
      const n = one > 100 ? VERIFY_CALLS : one > 10 ? Math.max(VERIFY_CALLS, Math.round(ITERATIONS / 3)) : ITERATIONS;
      const t = await sequential(n, call);
      t.qps = await concurrent(CONCURRENCY, CONCURRENT_MS, call);
      timings[name] = t;
      log(`${name}: p50 ${t.p50} ms, p99 ${t.p99} ms, ${t.qps}/s with ${CONCURRENCY} clients`);
    }

    // Writes go after the reads, so the reads saw the same settled data everywhere.
    let extra = ROWS;
    const fresh = (n: number) => Array.from({ length: n }, () => extraRow(data.gen, extra++, ROWS));
    timings.insert1 = await sequential(ITERATIONS, () => sys.insert(fresh(1)));
    timings.insert1.qps = await concurrent(CONCURRENCY, CONCURRENT_MS, () => sys.insert(fresh(1)));
    log(`insert1: p50 ${timings.insert1.p50} ms, ${timings.insert1.qps}/s with ${CONCURRENCY} clients`);
    timings.insert100 = await sequential(Math.max(10, Math.round(ITERATIONS / 10)), () => sys.insert(fresh(100)), 3);
    log(`insert100: p50 ${timings.insert100.p50} ms`);
    timings.update1 = await sequential(ITERATIONS, (i) => sys.setStatus(id(i), status(i + 1)));
    timings.update1.qps = await concurrent(CONCURRENCY, CONCURRENT_MS, (i) => sys.setStatus(id(i), status(i + 2)));
    log(`update1: p50 ${timings.update1.p50} ms, ${timings.update1.qps}/s with ${CONCURRENCY} clients`);
    // A read after the writes: the rows written last are visible.
    const last = rowId(extra - 1);
    if ((await sys.get(last)) !== 1) throw new Error(`${sys.name}: ${last} is not readable after its commit`);

    // Reads right after writes, then during them. Every system starts with nothing unflushed.
    await (sys.checkpoint ? sys.checkpoint() : sys.settle());
    for (let i = 0; i < RECENT_WRITES; i++) await sys.setStatus(id(i + 31), status(i + 3));
    for (const { id: name, read } of RECENT.filter((r) => r.id.endsWith("@recent"))) {
      timings[name] = await sequential(Math.round(ITERATIONS / 2), reads[read]!);
      log(`${name}: p50 ${timings[name]!.p50} ms, p99 ${timings[name]!.p99} ms`);
    }
    let writing = true;
    const writer = (async () => {
      for (let i = 0; writing; i++) await sys.setStatus(id(i + 77), status(i + 4));
    })();
    try {
      for (const { id: name, read } of RECENT.filter((r) => r.id.endsWith("@writing"))) {
        timings[name] = await sequential(ITERATIONS, reads[read]!);
        log(`${name}: p50 ${timings[name]!.p50} ms, p99 ${timings[name]!.p99} ms`);
      }
    } finally {
      writing = false;
      await writer;
    }

    return {
      key,
      name: sys.name,
      description,
      loadMs: Math.round(loadMs),
      settleMs: Math.round(settleMs),
      loadRowsPerSec: Math.round((ROWS / loadMs) * 1000),
      storageBytes: await sys.storageBytes(),
      timings,
    };
  } finally {
    await sys.close();
  }
}

// ---------------------------------------------------------------------------

const data = new Dataset(ROWS);
const issues = Array.from({ length: ROWS }, (_, i) => data.row(i));
const plan = planOf(data);
const textBytes = issues.reduce((a, r) => a + r.title.length + r.description.length, 0);

const resultsDir = path.join(import.meta.dir, "results");
const resultsFile = path.join(resultsDir, `${LABEL}.json`);
mkdirSync(resultsDir, { recursive: true });

/** Reports of earlier runs with this label, when they measured the same thing. */
function earlierReports(): SystemReport[] {
  if (!existsSync(resultsFile)) return [];
  const earlier = JSON.parse(readFileSync(resultsFile, "utf8")) as { rows: number; iterations: number; concurrency: number; reports: SystemReport[] };
  if (earlier.rows !== ROWS || earlier.iterations !== ITERATIONS || earlier.concurrency !== CONCURRENCY) {
    throw new Error(`${resultsFile} holds a run of another size; pick another --label or delete it`);
  }
  return earlier.reports;
}

const fmtMs = (ms: number) => (ms >= 100 ? ms.toFixed(0) : ms >= 10 ? ms.toFixed(1) : ms >= 1 ? ms.toFixed(2) : ms.toFixed(3));
const fmtBytes = (b: number) => (b === 0 ? "-" : b >= 1e9 ? `${(b / 1e9).toFixed(2)} GB` : `${(b / 1e6).toFixed(0)} MB`);
const table = (header: string[], rows: string[][]) => [
  `| ${header.join(" | ")} |`,
  `| ${header.map(() => "---").join(" | ")} |`,
  ...rows.map((r) => `| ${r.join(" | ")} |`),
];

/** Writes the reports so far, in the order of `FACTORIES`. */
function writeResults(reports: SystemReport[]): string {
  // Systems must agree on what every read returned.
  const disagreements: string[] = [];
  for (const { id } of READS) {
    const answers = new Map(reports.flatMap((r) => (r.timings[id] ? [[r.name, r.timings[id]!.results.join(",")] as const] : [])));
    if (new Set(answers.values()).size > 1) disagreements.push(`${id}: ${Array.from(answers, ([n, v]) => `${n} [${v}]`).join("; ")}`);
  }
  const names = reports.map((r) => r.name);
  const timingRows = (ops: typeof READS, cell: (t: Timing) => string) =>
    ops.map(({ id, title }) => [title, ...reports.map((r) => (r.timings[id] ? cell(r.timings[id]!) : "-"))]);

  const md = [
    `# Database comparison: ${LABEL}`,
    "",
    `${ROWS.toLocaleString("en-US")} issues (${(textBytes / 1e6).toFixed(1)} MB of text), ${os.cpus().length} CPUs (${os.cpus()[0]?.model.trim()}), ${(os.totalmem() / 2 ** 30).toFixed(1)} GiB RAM, ${os.platform()} ${os.arch()}, Bun ${Bun.version}. Client and databases share the machine.`,
    "",
    "## Systems",
    "",
    ...reports.map((r) => `- **${r.name}**: ${r.description}`),
    "",
    "## Reads, one client: p50 ms (p99)",
    "",
    ...table(["query", ...names], timingRows(READS, (t) => `${fmtMs(t.p50)} (${fmtMs(t.p99)})`)),
    "",
    `## Reads, ${CONCURRENCY} clients: queries per second`,
    "",
    ...table(["query", ...names], timingRows(READS, (t) => (t.qps ?? 0).toLocaleString("en-US"))),
    "",
    "## Reads next to writes, one client: p50 ms (p99)",
    "",
    ...table(["query", ...names], timingRows(RECENT, (t) => `${fmtMs(t.p50)} (${fmtMs(t.p99)})`)),
    "",
    "## Writes",
    "",
    ...table(
      ["write", ...names],
      [
        ...timingRows(WRITES, (t) => `${fmtMs(t.p50)} (${fmtMs(t.p99)})`).map((r) => [`${r[0]}: p50 ms (p99)`, ...r.slice(1)]),
        ...timingRows(
          WRITES.filter((w) => w.id !== "insert100"),
          (t) => (t.qps ?? 0).toLocaleString("en-US"),
        ).map((r) => [`${r[0]}: commits/s, ${CONCURRENCY} clients`, ...r.slice(1)]),
        [`bulk load, ${LOAD_BATCH} rows per commit: rows/s`, ...reports.map((r) => r.loadRowsPerSec.toLocaleString("en-US"))],
        ["settle after the load (s)", ...reports.map((r) => (r.settleMs / 1000).toFixed(1))],
        ["size after the load", ...reports.map((r) => fmtBytes(r.storageBytes))],
      ],
    ),
    "",
    "## Query terms",
    "",
    `Rarest word \`${plan.rareTerm}\` (${plan.termDf[plan.rareTerm]} rows), mid word \`${plan.midTerm}\` (${plan.termDf[plan.midTerm]}), most common word \`${plan.commonTerm}\` (${plan.termDf[plan.commonTerm]}), pair \`${plan.and2.join(" ")}\` (${plan.and2.map((w) => plan.termDf[w]).join(" and ")}).`,
    "",
    disagreements.length === 0
      ? `Every system returned the same number of rows (or the same count) for the first ${VERIFY_CALLS} calls of every read.`
      : `**The systems disagree** on:\n\n${disagreements.map((d) => `- ${d}`).join("\n")}`,
    "",
  ].join("\n");

  writeFileSync(
    resultsFile,
    JSON.stringify(
      {
        label: LABEL,
        rows: ROWS,
        iterations: ITERATIONS,
        concurrency: CONCURRENCY,
        host: { cpus: os.cpus().length, cpu: os.cpus()[0]?.model, memBytes: os.totalmem(), platform: os.platform(), arch: os.arch(), bun: Bun.version },
        plan: { ...plan, teamRows: plan.teamRows },
        disagreements,
        reports,
      },
      null,
      2,
    ),
  );
  writeFileSync(path.join(resultsDir, `${LABEL}.md`), md);
  return md;
}

const order = Object.keys(FACTORIES);
let reports = earlierReports();
let md = "";
for (const key of SYSTEMS) {
  const report = await benchSystem(key, data, issues, plan);
  reports = [...reports.filter((r) => r.key !== key), report].sort((x, y) => order.indexOf(x.key) - order.indexOf(y.key));
  md = writeResults(reports);
}
console.log(md);
