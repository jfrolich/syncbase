/** Metrics of one benchmark session and the Markdown report (pass/fail rows of RFC 0004 section 13). */

export interface UpdateCost {
  hostMs: number[];
  reactMs: number[];
  messages: number[];
  rows: number;
}

export interface Metrics {
  rows: number;
  throttle: number;
  firstScreenMs: number;
  firstLoadLongTasksOver50: number;
  firstLoadLongestTaskMs: number;
  interactiveMs: number;
  fallbacksAtFirstScreen: number;
  serverColdSwitchMs: number[];
  switchPreloadedMs: number[];
  switchColdMs: number[];
  statusChangeMs: number[];
  /** Status change: click to the paint of the row's new status (the command's preview), per sample. */
  statusOptimisticMs?: number[];
  /** Screen changes after a load's paint through the hand-over to local results (0 required), per load. */
  handOverChanges?: Record<string, number>;
  searchKeystrokeMs: number[];
  titleEditPaintMs: number[];
  titleEditEventTimingMax: number;
  titleEditEventsOver16: number;
  batchScrollLongTasksOver50: number;
  batchScrollLongestTaskMs: number;
  batchScrollFramesOver50: number;
  batchScrollLongestFrameMs: number;
  batchScrollHostMsgMaxMs: number;
  update50: UpdateCost | null;
  update2500: UpdateCost | null;
  pageHeapMB: number;
  workerHeapMB?: number;
  workerBackingMB?: number;
  workerWasmMB?: number;
  /** Slice fetches during the ten cold switches (0 required). */
  coldSwitchFetches?: number;
  /** Worker WebAssembly memory growth over the cold switches (8 MB at most). */
  coldSwitchWasmGrowthMB?: number;
  domNodes?: number;
  fallbacksAfterFirstScreen: number;
  secondLoadFirstScreenMs: number;
  secondLoadLongTasksOver50: number;
  /** Screens that broke a rule of RFC 0004 section 10.4 (see `checkScreens` in run.ts). */
  flicker?: string[];
  /** `--trace-breakdown`: per interaction, the attribution of its input-to-paint time. */
  breakdown?: Record<string, string[]>;
  /**
   * Load attribution (RFC 0004 section 10.6): per load (first load, each server-cold switch,
   * the OPFS reopen), the page's and the engine host's phases in time order.
   */
  loadTimelines?: Record<string, string[]>;
  /** Why the session stopped before its last step (its later cells read n/a); fails the run. */
  stopped?: string;
  errors: string[];
}

export interface RunResult {
  rows: number;
  throttle: number;
  run: number;
  metrics: Metrics;
}

export const pct = (xs: number[] | undefined, q: number): number => {
  if (!xs || xs.length === 0) return Number.NaN;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.max(0, Math.ceil(s.length * q) - 1))]!;
};

const f = (x: number) => (Number.isFinite(x) ? (Math.abs(x) >= 100 ? x.toFixed(0) : x.toFixed(x < 1 ? 2 : 1)) : "n/a");

/** A value per run, shown as "median (min to max)" over runs. */
function spread(vals: number[]): string {
  const v = vals.filter(Number.isFinite);
  if (v.length === 0) return "n/a";
  if (v.length === 1) return f(v[0]!);
  const s = [...v].sort((a, b) => a - b);
  return `${f(s[Math.floor((s.length - 1) / 2)]!)} (${f(s[0]!)} to ${f(s[s.length - 1]!)})`;
}

interface Row {
  label: string;
  target: string;
  value: (m: Metrics) => number;
  pass?: (worst: number) => boolean;
}

const ROWS: Row[] = [
  { label: "status change, row leaves a filtered list: click to paint p95", target: "< 33 ms", value: (m) => pct(m.statusChangeMs, 0.95), pass: (x) => x < 33 },
  { label: "status change: optimistic paint (the new status in the click's frame) p95", target: "< 16 ms", value: (m) => pct(m.statusOptimisticMs, 0.95), pass: (x) => x < 16 },
  { label: "team view switch, preloaded on hover: click to paint p95", target: "< 33 ms", value: (m) => pct(m.switchPreloadedMs, 0.95), pass: (x) => x < 33 },
  { label: "team view switch, cold (tab cache dropped, rows in the host): click to paint p95", target: "< 33 ms", value: (m) => pct(m.switchColdMs, 0.95), pass: (x) => x < 33 },
  { label: "search keystroke: key to paint p95", target: "< 33 ms", value: (m) => pct(m.searchKeystrokeMs, 0.95), pass: (x) => x < 33 },
  { label: "title edit: key to paint p95", target: "< 16 ms", value: (m) => pct(m.titleEditPaintMs, 0.95), pass: (x) => x < 16 },
  { label: "title edit: Event Timing entries over 16 ms", target: "0", value: (m) => m.titleEditEventsOver16, pass: (x) => x === 0 },
  { label: "server batch of 1,000 rows + flush while scrolling: frames over 50 ms", target: "0", value: (m) => m.batchScrollFramesOver50, pass: (x) => x === 0 },
  { label: "server batch + flush while scrolling: long tasks over 50 ms", target: "0", value: (m) => m.batchScrollLongTasksOver50, pass: (x) => x === 0 },
  { label: "server batch + flush while scrolling: longest main-thread task (trace)", target: "reported", value: (m) => m.batchScrollLongestTaskMs },
  { label: "server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only)", target: "reported", value: (m) => m.batchScrollLongestFrameMs },
  { label: "host update, 50-row view: main-thread script p95 (excl. React)", target: "< 2 ms", value: (m) => pct(m.update50?.hostMs, 0.95), pass: (x) => x < 2 },
  { label: "host update, 50-row view: React render + commit p95", target: "reported", value: (m) => pct(m.update50?.reactMs, 0.95) },
  { label: "host update, 2,500-row virtualized view: main-thread script p95 (excl. React)", target: "< 4 ms", value: (m) => pct(m.update2500?.hostMs, 0.95), pass: (x) => x < 4 },
  { label: "host update, 2,500-row virtualized view: React render + commit p95", target: "reported", value: (m) => pct(m.update2500?.reactMs, 0.95) },
  { label: "first load, empty replica: main-thread long tasks over 50 ms", target: "0", value: (m) => m.firstLoadLongTasksOver50, pass: (x) => x === 0 },
  { label: "first load: longest main-thread task (trace)", target: "reported", value: (m) => m.firstLoadLongestTaskMs },
  { label: "first load: time to first screen", target: "reported", value: (m) => m.firstScreenMs },
  { label: "first load: time until interactive", target: "reported", value: (m) => m.interactiveMs },
  { label: "second load (OPFS): time to first screen", target: "reported", value: (m) => m.secondLoadFirstScreenMs },
  { label: "Suspense fallbacks rendered after the first screen", target: "0", value: (m) => m.fallbacksAfterFirstScreen, pass: (x) => x === 0 },
  {
    label: "flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts",
    target: "0",
    value: (m) => m.flicker?.length ?? Number.NaN,
    pass: (x) => x === 0,
  },
  { label: "page JS heap, list mounted (MB)", target: "50k within 30 MB of 5k", value: (m) => m.pageHeapMB },
  { label: "worker JS heap (MB)", target: "reported", value: (m) => m.workerHeapMB ?? Number.NaN },
  { label: "worker ArrayBuffer backing store (MB)", target: "reported", value: (m) => m.workerBackingMB ?? Number.NaN },
  { label: "worker WebAssembly memory, the engine (MB)", target: "< 150 MB", value: (m) => m.workerWasmMB ?? Number.NaN, pass: (x) => x < 150 },
  {
    label: "screen changes during the hand-over to local results (first load and server-cold switches)",
    target: "0",
    value: (m) => (m.handOverChanges ? Object.values(m.handOverChanges).reduce((a, b) => a + b, 0) : Number.NaN),
    pass: (x) => x === 0,
  },
  { label: "slice fetches during the cold switches", target: "0", value: (m) => m.coldSwitchFetches ?? Number.NaN },
  { label: "worker WebAssembly growth over the cold switches (MB)", target: "8 at most", value: (m) => m.coldSwitchWasmGrowthMB ?? Number.NaN },
  { label: "server-cold view switch (the team's issues not local yet)", target: "reported", value: (m) => pct(m.serverColdSwitchMs, 1) },
  { label: "sessions stopped before the last step (the reason is under the table; the run fails)", target: "0", value: (m) => (m.stopped ? 1 : 0), pass: (x) => x === 0 },
];

export function renderMarkdown(label: string, results: RunResult[], meta: { root: string; samples: number; chrome: string }): string {
  const groups = new Map<string, RunResult[]>();
  for (const r of results) {
    const k = `${r.rows}:${r.throttle}`;
    if (!groups.has(k)) groups.set(k, []);
    groups.get(k)!.push(r);
  }
  const keys = [...groups.keys()];
  const head = keys.map((k) => {
    const [rows, thr] = k.split(":").map(Number);
    return `${rows!.toLocaleString("en-US")} issues${thr! > 1 ? `, ${thr}x CPU ("phone")` : ""} (${groups.get(k)!.length} run${groups.get(k)!.length > 1 ? "s" : ""})`;
  });
  const lines: string[] = [];
  lines.push(`# Chrome benchmark: ${label}`);
  lines.push("");
  lines.push(`examples/linear, production build (vite build, React production mode) served by its Bun server; ${meta.chrome}. Tree: \`${meta.root}\`. ${meta.samples} samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.`);
  lines.push("");
  lines.push(`| measurement | target | ${head.join(" | ")} |`);
  lines.push(`| --- | --- | ${keys.map(() => "---").join(" | ")} |`);
  for (const row of ROWS) {
    const cells = keys.map((k) => {
      const vals = groups.get(k)!.map((r) => row.value(r.metrics));
      const worst = Math.max(...vals.filter(Number.isFinite));
      const thr = Number(k.split(":")[1]);
      const verdict = row.pass && thr === 1 && Number.isFinite(worst) ? (row.pass(worst) ? " pass" : " **fail**") : "";
      return `${spread(vals)}${verdict}`;
    });
    lines.push(`| ${row.label} | ${row.target} | ${cells.join(" | ")} |`);
  }
  // Section 13: heap at 50k within 30 MB of 5k, and the main thread's numbers the same at both sizes.
  const big = groups.get("50000:1");
  const small = groups.get("5000:1");
  if (big && small) {
    const med = (rs: RunResult[], f: (m: Metrics) => number) => {
      const v = rs.map((r) => f(r.metrics)).filter(Number.isFinite).sort((a, b) => a - b);
      return v.length ? v[Math.floor((v.length - 1) / 2)]! : Number.NaN;
    };
    const heapDelta = med(big, (m) => m.pageHeapMB) - med(small, (m) => m.pageHeapMB);
    lines.push("");
    lines.push(`Page heap, 50,000 minus 5,000 issues: ${f(heapDelta)} MB (target at most 30 MB): ${Number.isFinite(heapDelta) ? (heapDelta <= 30 ? "pass" : "**fail**") : "n/a"}.`);
    lines.push("");
    lines.push("Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):");
    lines.push("");
    lines.push("| measurement | 5,000 | 50,000 |");
    lines.push("| --- | --- | --- |");
    const cmp: Array<[string, (m: Metrics) => number]> = [
      ["status change p95 (ms)", (m) => pct(m.statusChangeMs, 0.95)],
      ["view switch, preloaded p95 (ms)", (m) => pct(m.switchPreloadedMs, 0.95)],
      ["search keystroke p95 (ms)", (m) => pct(m.searchKeystrokeMs, 0.95)],
      ["title edit p95 (ms)", (m) => pct(m.titleEditPaintMs, 0.95)],
      ["host update, 50-row view, script p95 (ms)", (m) => pct(m.update50?.hostMs, 0.95)],
      ["host update, 2,500-row view, script p95 (ms)", (m) => pct(m.update2500?.hostMs, 0.95)],
      ["page JS heap (MB)", (m) => m.pageHeapMB],
    ];
    for (const [label, fn] of cmp) lines.push(`| ${label} | ${f(med(small, fn))} | ${f(med(big, fn))} |`);
  }
  lines.push("");
  lines.push("Rows per update view: " + keys.map((k) => `${k}: 50-row view ${groups.get(k)![0]!.metrics.update50?.rows ?? "n/a"} rows, 2,500-row view ${groups.get(k)![0]!.metrics.update2500?.rows ?? "n/a"} rows`).join("; "));
  const flicker = results.flatMap((r) => (r.metrics.flicker ?? []).map((x) => `${r.rows.toLocaleString("en-US")} issues${r.throttle > 1 ? `, ${r.throttle}x CPU` : ""}, run ${r.run + 1}: ${x}`));
  if (flicker.length) {
    lines.push("");
    lines.push("Flicker (screens painted between an interaction and its result that break RFC 0004 section 10.4):");
    lines.push("");
    for (const x of flicker.slice(0, 20)) lines.push(`- ${x.slice(0, 600)}`);
  }
  const traced = results.filter((r) => r.metrics.breakdown && Object.keys(r.metrics.breakdown).length > 0);
  if (traced.length) {
    lines.push("");
    lines.push("## Attribution (`--trace-breakdown`: the first sample of each interaction, traced; tracing slows it)");
    for (const r of traced) {
      for (const [kind, text] of Object.entries(r.metrics.breakdown!)) {
        lines.push("");
        lines.push(`${kind}, ${r.rows.toLocaleString("en-US")} issues${r.throttle > 1 ? `, ${r.throttle}x CPU` : ""}, run ${r.run + 1}:`);
        lines.push("");
        lines.push("```text");
        lines.push(...text);
        lines.push("```");
      }
    }
  }
  const timed = results.filter((r) => r.metrics.loadTimelines && Object.keys(r.metrics.loadTimelines).length > 0 && r.run === 0);
  if (timed.length) {
    lines.push("");
    lines.push("## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)");
    for (const r of timed) {
      for (const [kind, text] of Object.entries(r.metrics.loadTimelines!)) {
        lines.push("");
        lines.push(`${kind}, ${r.rows.toLocaleString("en-US")} issues${r.throttle > 1 ? `, ${r.throttle}x CPU` : ""}:`);
        lines.push("");
        lines.push("```text");
        lines.push(...text);
        lines.push("```");
      }
    }
  }
  const errs = results.flatMap((r) => r.metrics.errors ?? []);
  if (errs.length) {
    lines.push("");
    lines.push("Page errors and stopped sessions: " + [...new Set(errs)].slice(0, 5).map((e) => `\`${e.split("\n")[0]}\``).join(", "));
  }
  lines.push("");
  return lines.join("\n");
}
