/**
 * Chrome benchmark of `examples/linear` (RFC 0004 section 13, Phase 3): the production build
 * (`vite build`, React production mode) served by the example's Bun server, seeded with
 * realistic issues across three teams, driven by a scripted session in headless Chrome over
 * CDP. Measurements come from the page's PerformanceObserver entries (Event Timing, long
 * tasks, long animation frames), paints observed after DOM changes, CDP tracing (main-thread
 * tasks) and CDP heap counters; nothing is timed inside the app.
 *
 *   bun benchmarks/browser/run.ts                       # 50,000 and 5,000 issues, 3 runs, plus 4x CPU throttling
 *   bun benchmarks/browser/run.ts --rows 50000 --runs 1 --no-throttle
 *   bun benchmarks/browser/run.ts --root /path/to/old/checkout --label before   # the same session on another tree
 *   bun benchmarks/browser/run.ts --rows 5000 --runs 1 --trace-breakdown           # attribution timelines and filmstrips
 *
 * Every interaction is timed to the first paint of the screen it settles on, and the screens
 * painted on the way are checked (no empty state or fallback before the result, no group header
 * without rows, one screen per view switch): a run with flicker exits with status 1.
 *
 * Writes `results/<label>.json` and `results/<label>.md` (label default `rfc0004-phase3`).
 * See README.md for the session and the pass/fail rows.
 */
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Chrome, type Page } from "./src/cdp.ts";
import { PAGE_INSTRUMENTATION } from "./src/inject.ts";
import { type Metrics, type RunResult, renderMarkdown } from "./src/report.ts";
import { TEAM_IDS } from "../../examples/linear/src/shared/models.ts";

const argv = process.argv.slice(2);
const arg = (name: string, def: string) => {
  const i = argv.indexOf(`--${name}`);
  return i >= 0 ? argv[i + 1]! : def;
};
const flag = (name: string) => argv.includes(`--${name}`);
const REPO = path.resolve(import.meta.dir, "../..");
const ROOT = path.resolve(arg("root", REPO));
const LABEL = arg("label", "rfc0004-phase3");
const ROWS = arg("rows", "50000,5000").split(",").map(Number);
const RUNS = Number(arg("runs", "3"));
const THROTTLE = !flag("no-throttle");
/** Only the phone column (4x CPU), for working on it. */
const PHONE_ONLY = flag("phone-only");
const SAMPLES = Number(arg("samples", "10"));
const PORT = Number(arg("port", String(18900 + Math.floor(Math.random() * 90))));
const HEADFUL = flag("headful");
const OUT = path.resolve(arg("out", path.join(import.meta.dir, "results")));
/**
 * Trace the first sample of each interaction with every thread (the engine host's worker
 * included) and screenshots: an attribution of the time from input to paint, and a filmstrip
 * of the frames. Tracing slows those samples: use it for the breakdown, not for the numbers.
 */
const BREAKDOWN = flag("trace-breakdown");
const APP = path.join(ROOT, "examples/linear");
const ORIGIN = `http://127.0.0.1:${PORT}`;

const log = (...a: unknown[]) => console.log(`[bench ${new Date().toISOString().slice(11, 19)}]`, ...a);

// ─────────────────────────────── server ───────────────────────────────

async function build(): Promise<void> {
  if (flag("no-build")) return;
  log(`vite build ${APP}`);
  const p = Bun.spawn(["bun", "run", "build:web"], { cwd: APP, stdout: "ignore", stderr: "pipe" });
  if ((await p.exited) !== 0) throw new Error(`build failed: ${await new Response(p.stderr).text()}`);
}

async function startServer(rows: number): Promise<{ stop(): Promise<void> }> {
  const proc = Bun.spawn(["bun", "run", "server/dev-server.ts"], {
    cwd: APP,
    env: { ...process.env, PORT: String(PORT), SEED_ISSUES: String(rows), TEST_HOOKS: "1" },
    stdout: "pipe",
    stderr: "pipe",
  });
  const reader = (proc.stdout as ReadableStream<Uint8Array>).getReader();
  let out = "";
  const ready = (async () => {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) throw new Error(`server exited: ${out}${await new Response(proc.stderr).text()}`);
      out += new TextDecoder().decode(value);
      if (out.includes("listening")) return;
    }
  })();
  await Promise.race([ready, Bun.sleep(180_000).then(() => Promise.reject(new Error(`server did not start: ${out}`)))]);
  void (async () => {
    for (;;) if ((await reader.read()).done) break;
  })();
  log(out.trim().split("\n").join(" | "));
  return {
    async stop() {
      proc.kill();
      await proc.exited;
    },
  };
}

const post = (p: string, body?: unknown) =>
  fetch(`${ORIGIN}${p}`, { method: "POST", ...(body ? { body: JSON.stringify(body), headers: { "content-type": "application/json" } } : {}) }).then((r) => r.json());

// ─────────────────────────────── page helpers ───────────────────────────────

const now = (page: Page) => page.eval<number>("performance.now()");

/** Center of the first element matching `selector` holding an element whose own text is `text`, or null. */
const findText = (page: Page, selector: string, text: string) =>
  page.eval<{ x: number; y: number } | null>(
    `(() => { for (const el of document.querySelectorAll(${JSON.stringify(selector)})) { const hit = el.textContent.trim() === ${JSON.stringify(text)} || [...el.querySelectorAll("*")].some((c) => c.children.length === 0 && c.textContent.trim() === ${JSON.stringify(text)}); if (!hit) continue; const r = el.getBoundingClientRect(); if (r.width) return { x: r.left + r.width / 2, y: r.top + r.height / 2 }; } return null; })()`,
  );

/** Rows of the list (both builds render issue rows as role=button with the identifier inside). */
const visibleRows = (page: Page) =>
  page.eval<Array<{ id: string; title: string; y: number }>>(
    `[...document.querySelectorAll("main [role=button]")].map((el) => { const r = el.getBoundingClientRect(); return { id: el.getAttribute("data-issue-id") ?? el.textContent.slice(0, 40), title: el.textContent, y: r.top + r.height / 2, top: r.top, bottom: r.bottom }; }).filter((r) => r.top >= 80 && r.bottom <= innerHeight - 10)`,
  );

/**
 * The session's screen: a desktop window, or with CPU throttling a phone (390x844, touch, the
 * navigation in a sheet). Coordinates below are relative to it.
 */
let VIEW = { width: 1440, height: 900, phone: false };
/** A click on the desktop, a tap on the phone (its mouse events would be turned into touches). */
const press = (page: Page, x: number, y: number) => (VIEW.phone ? page.tap(x, y) : page.click(x, y));
const viewOf = (throttle: number) => (throttle > 1 ? { width: 390, height: 844, phone: true } : { width: 1440, height: 900, phone: false });

/** Screens that broke a rule of RFC 0004 section 10.4, per session (`checkScreens`). */
let flicker: string[] = [];
/** The last timed interaction's input and paint (`performance.now()` of the page). */
let lastTiming: { input: number; paint: number } | null = null;
/** `--trace-breakdown`: per interaction kind, its attribution lines (the first sample only). */
let breakdowns: Record<string, string[]> = {};
let filmstripDir = "";
/** The Chrome of the session running (`hostWork`). */
let sessionChrome: Chrome | null = null;

/**
 * `--trace-breakdown`: run `fn` (one timed interaction) under a trace of every thread with
 * screenshots, once per `kind`; then attribute its input-to-paint time (from the trace and the
 * page's per-message timings) and write its frames as a filmstrip.
 */
async function breakdown<T>(page: Page, kind: string, fn: () => Promise<T>, filmTailMs = 120): Promise<T> {
  if (!BREAKDOWN || breakdowns[kind]) return fn();
  breakdowns[kind] = [];
  const events: any[] = [];
  const offData = page.cdp.on("Tracing.dataCollected", (p) => events.push(...p.value));
  const done = new Promise<void>((r) => {
    const off = page.cdp.on("Tracing.tracingComplete", () => {
      off();
      r();
    });
  });
  await page.cdp.send("Tracing.start", {
    categories: "devtools.timeline,disabled-by-default-devtools.timeline,disabled-by-default-devtools.timeline.frame,blink.user_timing,toplevel",
    transferMode: "ReportEvents",
  });
  // Frames as Chrome swaps them (headless traces carry no screenshots); their timestamps are
  // wall-clock seconds, `performance.timeOrigin` maps them onto the page's clock.
  const origin = await page.eval<number>("performance.timeOrigin");
  const shots: Array<{ t: number; img: string }> = [];
  const offShots = filmstripDir
    ? page.on("Page.screencastFrame", (f: any) => {
        shots.push({ t: f.metadata.timestamp * 1000 - origin, img: f.data });
        void page.send("Page.screencastFrameAck", { sessionId: f.sessionId }).catch(() => {});
      })
    : () => {};
  if (filmstripDir) await page.send("Page.startScreencast", { format: "jpeg", quality: 70, everyNthFrame: 1 });
  const sync = await page.eval<number>(`(performance.mark("sb-sync"), performance.now())`);
  lastTiming = null;
  const value = await fn();
  await Bun.sleep(Math.max(150, filmTailMs + 30));
  if (filmstripDir) await page.send("Page.stopScreencast").catch(() => {});
  offShots();
  await page.cdp.send("Tracing.end");
  await done;
  offData();
  const timing = lastTiming as { input: number; paint: number } | null;
  if (!timing) {
    breakdowns[kind] = ["no paint measured"];
    return value;
  }
  const work = await page.eval<{ host: Array<{ start: number; dur: number }>; react: Array<{ start: number; dur: number }> }>("({ host: __sbBench.host, react: __sbBench.react })");
  breakdowns[kind] = [...attribute(events, sync, timing, work), ...(await hostWork(page, timing))];
  if (filmstripDir) await filmstrip(shots, timing, path.join(filmstripDir, kind.replace(/[^a-z0-9]+/gi, "-")), filmTailMs);
  return value;
}

/**
 * What the engine host did from 5 ms before the input to its paint (`HostTrace.recent`: live
 * messages from arrival, with the time spent in them, update parts, job and ingest steps).
 */
async function hostWork(page: Page, t: { input: number; paint: number }): Promise<string[]> {
  const wt = (await sessionChrome!.targets()).find((x) => x.type === "shared_worker");
  if (!wt) return [];
  const w = await sessionChrome!.attach(wt.targetId);
  const r = await w.send("Runtime.evaluate", { expression: `JSON.stringify(self.__syncbaseHost ? self.__syncbaseHost.trace.recent : [])`, returnByValue: true }).catch(() => null);
  if (!r?.result?.value) return [];
  const origin = await page.eval<number>("performance.timeOrigin");
  const entries = (JSON.parse(r.result.value) as Array<{ name: string; at: number; ms: number; n?: number; bytes?: number; busyMs?: number }>)
    .map((e) => ({ ...e, t: e.at - origin - t.input }))
    .filter((e) => e.t >= -5 && e.t <= t.paint - t.input);
  if (entries.length === 0) return [];
  return [
    "  engine host (ms from the input; live messages from their arrival, `busy` their handling):",
    ...entries.map((e) => `    ${e.t.toFixed(1).padStart(6)} ms  ${e.name} ${e.ms.toFixed(1)} ms${e.busyMs !== undefined ? ` busy ${e.busyMs.toFixed(1)}` : ""}${e.n !== undefined ? ` n=${e.n}` : ""}${e.bytes ? ` ${(e.bytes / 1e3).toFixed(1)} KB` : ""}`),
  ];
}

/** Input-to-paint attribution of one traced interaction: totals per kind of work, and the tasks in order. */
function attribute(events: any[], sync: number, t: { input: number; paint: number }, work: { host: Array<{ start: number; dur: number }>; react: Array<{ start: number; dur: number }> }): string[] {
  const threads = new Map<string, string>();
  for (const e of events) if (e.name === "thread_name") threads.set(`${e.pid}:${e.tid}`, e.args.name);
  const tn = (e: any) => threads.get(`${e.pid}:${e.tid}`) ?? "?";
  const mark = events.find((e) => e.name === "sb-sync" && tn(e) === "CrRendererMain");
  if (!mark) return ["no sync mark in the trace"];
  const now = (ts: number) => sync + (ts - mark.ts) / 1000;
  const from = t.input;
  const to = t.paint;
  const overlap = (s: number, d: number) => Math.max(0, Math.min(s + d, to) - Math.max(s, from));
  const isMain = (e: any) => e.pid === mark.pid && tn(e) === "CrRendererMain";
  const isWorker = (e: any) => /Worker/.test(tn(e));
  const tasks = events.filter((e) => e.name === "RunTask" && e.ph === "X" && (isMain(e) || isWorker(e)));
  const kids = (task: any, names: string[]) => events.filter((c) => c.pid === task.pid && c.tid === task.tid && c.ph === "X" && c !== task && c.ts >= task.ts && c.ts < task.ts + task.dur && names.includes(c.name));
  let mainBusy = 0;
  let workerBusy = 0;
  let input = 0;
  let render = 0;
  const lines: string[] = [];
  for (const task of tasks) {
    const s = now(task.ts);
    const d = (task.dur ?? 0) / 1000;
    const o = overlap(s, d);
    if (o <= 0) continue;
    const dispatch = kids(task, ["EventDispatch"]).map((c) => c.args?.data?.type).filter(Boolean);
    const layout = kids(task, ["UpdateLayoutTree", "Layout", "PrePaint", "Paint", "Layerize", "Commit"]).reduce((a, c) => a + c.dur / 1000, 0);
    if (isWorker(task)) workerBusy += o;
    else {
      mainBusy += o;
      render += Math.min(o, layout);
      if (dispatch.some((x: string) => /^(pointer|mouse|click|key|input|beforeinput|focus)/.test(x))) input += o;
    }
    if (d >= 0.3) lines.push(`    ${(s - from).toFixed(1).padStart(6)} ms  ${(isWorker(task) ? "worker" : "main").padEnd(6)} ${d.toFixed(1).padStart(5)} ms${dispatch.length ? `  events: ${[...new Set(dispatch)].slice(0, 4).join(", ")}` : ""}${layout >= 0.1 ? `  style/layout/paint ${layout.toFixed(1)}` : ""}`);
  }
  const within = (xs: Array<{ start: number; dur: number }>) => xs.reduce((a, x) => a + overlap(x.start, x.dur), 0);
  // The host's messages and React's scheduler tasks on the main thread, as they ran.
  const marks = [
    ...work.host.filter((x) => overlap(x.start, Math.max(x.dur, 0.01)) > 0).map((x) => ({ ...x, what: "host message" })),
    ...work.react.filter((x) => overlap(x.start, Math.max(x.dur, 0.01)) > 0 && x.dur >= 0.05).map((x) => ({ ...x, what: "React task" })),
  ].sort((a, b) => a.start - b.start);
  if (marks.length > 0) lines.push("  main thread, host messages and React scheduler tasks (ms from the input):", ...marks.map((x) => `    ${(x.start - from).toFixed(1).padStart(6)} ms  ${x.what} ${x.dur.toFixed(2)} ms`));
  const host = within(work.host);
  const react = within(work.react);
  const total = to - from;
  const other = Math.max(0, mainBusy - input - host - react - render);
  return [
    `  input to paint ${total.toFixed(1)} ms: main thread busy ${mainBusy.toFixed(1)} (input handlers ${input.toFixed(1)}, host messages ${host.toFixed(1)}, React scheduler tasks ${react.toFixed(1)}, style/layout/paint ${render.toFixed(1)}, other ${other.toFixed(1)}); engine host worker busy ${workerBusy.toFixed(1)}; main thread idle ${Math.max(0, total - mainBusy).toFixed(1)}`,
    ...lines,
  ];
}

/**
 * Every frame of a traced interaction (from 40 ms before the input to 120 ms after its paint),
 * as files named by their time from the input, and one strip of them all (ffmpeg).
 */
async function filmstrip(frames: Array<{ t: number; img: string }>, t: { input: number; paint: number }, dir: string, tailMs = 120): Promise<void> {
  const shots = frames.map((x) => ({ t: x.t - t.input, img: x.img })).filter((x) => x.t > -40 && x.t < t.paint - t.input + tailMs);
  if (shots.length === 0) return;
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  shots.forEach((x, i) => writeFileSync(path.join(dir, `${String(i).padStart(3, "0")}_${x.t.toFixed(1)}ms.jpg`), Buffer.from(x.img, "base64")));
  const files = readdirSync(dir).filter((f) => f.endsWith(".jpg")).sort();
  const cols = Math.min(6, files.length);
  const proc = Bun.spawn(["ffmpeg", "-y", "-loglevel", "error", "-pattern_type", "glob", "-i", path.join(dir, "*.jpg"), "-vf", `scale=480:-1,tile=${cols}x${Math.ceil(files.length / cols)}:padding=4`, "-frames:v", "1", path.join(dir, "strip.png")], { stdout: "ignore", stderr: "ignore" });
  await proc.exited.catch(() => {});
  await recording(dir, files, shots.map((x) => x.t));
}

/** The frames of `dir` (`files`, shown at times `at` in ms) as a video at their real pace (`recording.mp4`). */
async function recording(dir: string, files: string[], at: number[]): Promise<void> {
  if (files.length === 0) return;
  const lines: string[] = [];
  files.forEach((f, i) => {
    lines.push(`file '${f}'`);
    lines.push(`duration ${(Math.max(1, (at[i + 1] ?? at[i]! + 500) - at[i]!) / 1000).toFixed(4)}`);
  });
  // The last frame again: the concat demuxer ignores the last duration otherwise.
  lines.push(`file '${files.at(-1)}'`);
  writeFileSync(path.join(dir, "frames.txt"), lines.join("\n") + "\n");
  const proc = Bun.spawn(["ffmpeg", "-y", "-loglevel", "error", "-f", "concat", "-safe", "0", "-i", path.join(dir, "frames.txt"), "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2,format=yuv420p", "-r", "60", path.join(dir, "recording.mp4")], { stdout: "ignore", stderr: "ignore" });
  await proc.exited.catch(() => {});
}

/**
 * `--trace-breakdown`: the frames of a load (from navigation to `untilMs` after it) as a
 * filmstrip and a recording. Starts filming; the returned function stops and writes them.
 */
async function filmLoad(page: Page, name: string): Promise<(paintMs: number) => Promise<void>> {
  if (!filmstripDir) return async () => {};
  const shots: Array<{ wall: number; img: string }> = [];
  const off = page.on("Page.screencastFrame", (f: any) => {
    shots.push({ wall: f.metadata.timestamp * 1000, img: f.data });
    void page.send("Page.screencastFrameAck", { sessionId: f.sessionId }).catch(() => {});
  });
  await page.send("Page.startScreencast", { format: "jpeg", quality: 70, everyNthFrame: 1 });
  return async (paintMs: number) => {
    await page.send("Page.stopScreencast").catch(() => {});
    off();
    const origin = await page.eval<number>("performance.timeOrigin");
    const frames = shots.map((x) => ({ t: x.wall - origin, img: x.img }));
    // Through the hand-over to local results (HANDOVER_MS after the paint).
    await filmstrip(frames, { input: 0, paint: paintMs }, path.join(filmstripDir, name), HANDOVER_MS);
  };
}

/**
 * The screens an interaction painted (`__sbBench.screens`) from `since` on: the paint of the
 * first one equal to the screen it settled on (null if none changed), and each rule broken on
 * the way: an empty state or the Suspense fallback the final screen does not show, a group
 * header without rows, or more screens than `maxScreens` (a view that arrives in parts: a
 * title before its rows, a count before its rows, one group before another).
 */
async function checkScreens(page: Page, name: string, since: number, maxScreens: number): Promise<number | null> {
  const { before, after } = await page.eval<{ before: string | null; after: Array<{ t: number; s: string }> }>(`__sbBench.screensSince(${since})`);
  if (after.length === 0) return null;
  const final = after[after.length - 1]!.s;
  const problems: string[] = [];
  for (const x of after) {
    if (x.s.includes(" EMPTY") && !final.includes(" EMPTY")) problems.push(`empty state before the result: ${x.s}`);
    if (x.s.includes(" FALLBACK")) problems.push(`Suspense fallback: ${x.s}`);
    if (x.s.includes("HEADER-WITHOUT-ROWS")) problems.push(`a group header without rows: ${x.s}`);
  }
  const shown = after.filter((x) => x.s !== before);
  if (shown.length > maxScreens) problems.push(`${shown.length} screens (at most ${maxScreens}): ${shown.map((x) => x.s).join("  =>  ")}`);
  for (const p of new Set(problems)) flicker.push(`${name}: ${p}`);
  if (problems.length) log(`  FLICKER ${name}: ${problems[0]!.slice(0, 400)}`);
  return after.find((x) => x.s === final)!.t;
}

/**
 * Click, then the time from the click's input timestamp to the paint of the screen it settles
 * on: the first paint where `until` (a page expression) holds, if given, then until <main>
 * stays unchanged for `quietMs`; the time is to the first paint of that final screen
 * (`checkScreens`, which also checks the screens on the way).
 */
async function clickToPaint(page: Page, x: number, y: number, quietMs = 150, until?: string, check?: { name: string; maxScreens: number }): Promise<number | null> {
  await page.eval(`window.__sbInput = 0; addEventListener("click", (e) => { window.__sbInput = e.timeStamp; }, { capture: true, once: true })`);
  const since = await now(page);
  await press(page, x, y);
  let paint: number | null;
  if (until) {
    const reached = await page.eval<number | null>(`__sbBench.paintWhen(() => (${until}), 60000)`);
    if (reached === null) return null;
    // What else that change brings within quietMs (rows and counts of the new screen).
    paint = (await page.eval<number | null>(`__sbBench.settled(${reached}, ${quietMs})`)) ?? reached;
  } else {
    paint = await page.eval<number | null>(`__sbBench.settled(${since}, ${quietMs})`);
  }
  const input = await page.eval<number>("window.__sbInput || 0");
  if (paint !== null && check) paint = (await checkScreens(page, check.name, since, check.maxScreens)) ?? paint;
  if (paint !== null) lastTiming = { input: input || since, paint };
  return paint === null ? null : paint - (input || since);
}

async function waitRows(page: Page, min = 10, timeoutMs = 120_000): Promise<number> {
  return page.waitFor<number>(`document.querySelectorAll("main [role=button]").length >= ${min} && performance.now()`, timeoutMs, 10);
}

/** The phone's navigation sheet (a Base UI dialog) while it closes, and the items of an open, settled one. */
const CLOSING_SHEET = "[role=dialog][data-ending-style], [role=dialog][data-closed]";
const OPEN_SHEET_ITEMS = "[role=dialog][data-open]:not([data-starting-style]):not([data-ending-style]) button";

async function navClick(page: Page, label: string, hoverFirstMs: number | null, kind = "view switch"): Promise<number | null> {
  if (VIEW.phone) {
    // The navigation is a sheet: open it (not timed), then touch the item. Touching an item
    // closes the sheet with a transition, and under load (slow frames at 50k) the next switch
    // can come while it is still closing: its items are found, the sheet is not opened, and
    // they are gone by the touch (`no nav item`, RFC 0004 section 10.11). So wait for a closing
    // sheet to leave, and use only an open, settled one.
    const closing = await page.eval<boolean>(`document.querySelector(${JSON.stringify(CLOSING_SHEET)}) !== null`);
    if (closing) {
      const t0 = performance.now();
      await page.waitFor(`document.querySelector(${JSON.stringify(CLOSING_SHEET)}) === null`, 15_000);
      log(`    waited ${(performance.now() - t0).toFixed(0)} ms for the navigation sheet to close before ${label}`);
    }
    const toggle = await page.waitFor<{ x: number; y: number }>(
      `(() => { const el = document.querySelector("[aria-label='Open navigation']"); if (!el) return null; const r = el.getBoundingClientRect(); return r.width ? { x: r.left + r.width / 2, y: r.top + r.height / 2 } : null; })()`,
      15_000,
    );
    if (!(await findText(page, OPEN_SHEET_ITEMS, label))) {
      await press(page, toggle.x, toggle.y);
      await page.waitFor(`(() => { for (const el of document.querySelectorAll(${JSON.stringify(OPEN_SHEET_ITEMS)})) if (el.textContent.includes(${JSON.stringify(label)})) return true; return false; })()`, 15_000);
      await Bun.sleep(350);
    }
  }
  const at = await findText(page, VIEW.phone ? OPEN_SHEET_ITEMS : "aside button", label);
  if (!at) throw new Error(`no nav item ${label}${VIEW.phone ? " in the open navigation sheet" : ""}`);
  if (VIEW.phone && hoverFirstMs !== null) {
    // A touch preloads on touchstart: hold the finger down, then lift it (the click).
    await page.eval(`window.__sbInput = 0; addEventListener("click", (e) => { window.__sbInput = e.timeStamp; }, { capture: true, once: true })`);
    const since = await now(page);
    await page.send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [{ x: at.x, y: at.y }] });
    await Bun.sleep(hoverFirstMs);
    await page.send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
    const crumb = label === "Issues" ? "All issues" : label;
    const until = `[...document.querySelectorAll("main header span")].some((e) => e.textContent.trim() === ${JSON.stringify(crumb)}) && document.querySelector("main [role=button], main [data-empty]") !== null`;
    const reached = await page.eval<number | null>(`__sbBench.paintWhen(() => (${until}), 60000)`);
    if (reached === null) return null;
    let paint = (await page.eval<number | null>(`__sbBench.settled(${reached}, 150)`)) ?? reached;
    const input = await page.eval<number>("window.__sbInput || 0");
    paint = (await checkScreens(page, `${kind} to ${label}`, since, 1)) ?? paint;
    lastTiming = { input: input || since, paint };
    return paint - (input || since);
  }
  if (hoverFirstMs !== null) {
    await page.mouseMove(at.x, at.y);
    await Bun.sleep(hoverFirstMs);
  } else if (!VIEW.phone) {
    // Arrive from elsewhere without passing over other items' hover preload.
    await page.mouseMove(at.x + 600, at.y);
  }
  // The target view is on screen: its title in the header and rows (or an empty state) below.
  const crumb = label === "Issues" ? "All issues" : label;
  // One screen: the new view whole, in one paint.
  return clickToPaint(page, at.x, at.y, 150, `[...document.querySelectorAll("main header span")].some((e) => e.textContent.trim() === ${JSON.stringify(crumb)}) && document.querySelector("main [role=button], main [data-empty]") !== null`, { name: `${kind} to ${label}`, maxScreens: 1 });
}

/** Drop every cache entry no view watches (the tab's cache goes cold; the host keeps its rows). */
const dropIdleEntries = (page: Page) =>
  page.eval(`(() => { const s = window.__syncbase; if (!s?.cache) return -1; let n = 0; for (const e of s.cache.entries()) if (e.watchers === 0 && e.holds === 0) { s.cache.drop(e); n++; } return n; })()`);

async function trace<T>(page: Page, fn: () => Promise<T>): Promise<{ value: T; tasks: Array<{ start: number; dur: number }> }> {
  const events: any[] = [];
  const offData = page.cdp.on("Tracing.dataCollected", (p) => events.push(...p.value));
  const done = new Promise<void>((r) => {
    const off = page.cdp.on("Tracing.tracingComplete", () => {
      off();
      r();
    });
  });
  await page.cdp.send("Tracing.start", { categories: "devtools.timeline,disabled-by-default-devtools.timeline", transferMode: "ReportEvents" });
  const value = await fn();
  await page.cdp.send("Tracing.end");
  await done;
  offData();
  // Main-thread tasks of the page's renderer: RunTask on CrRendererMain.
  const mainTids = new Set(events.filter((e) => e.name === "thread_name" && e.args?.name === "CrRendererMain").map((e) => `${e.pid}:${e.tid}`));
  const tasks = events
    .filter((e) => e.name === "RunTask" && e.ph === "X" && mainTids.has(`${e.pid}:${e.tid}`))
    .map((e) => ({ start: e.ts / 1000, dur: (e.dur ?? 0) / 1000 }));
  return { value, tasks };
}

/**
 * Load attribution (RFC 0004 section 10.6): the page's navigation and the engine host's phases
 * (`SharedSyncbaseHost.trace`, read from the SharedWorker) from `from` (an absolute time,
 * `timeOrigin + now`) for `windowMs`, one line each, ms from `from`.
 */
async function loadTimeline(chrome: Chrome, page: Page, from: number, windowMs: number, paintAbs?: number): Promise<string[]> {
  const lines: Array<[number, string]> = [];
  const nav = await page
    .eval<{ origin: number; nav: Record<string, number> | null }>(
      `(() => { const n = performance.getEntriesByType("navigation")[0]; return { origin: performance.timeOrigin, nav: n ? { responseEnd: n.responseEnd, domContentLoaded: n.domContentLoadedEventEnd, load: n.loadEventEnd } : null }; })()`,
    )
    .catch(() => null);
  if (nav?.nav && Math.abs(nav.origin - from) < 5) {
    lines.push([nav.nav.responseEnd!, "page  html received"]);
    lines.push([nav.nav.domContentLoaded!, "page  DOMContentLoaded (main bundle ran)"]);
  }
  const wt = (await chrome.targets()).find((t) => t.type === "shared_worker");
  if (wt) {
    const w = await chrome.attach(wt.targetId);
    const r = await w
      .send("Runtime.evaluate", {
        expression: `JSON.stringify({ origin: performance.timeOrigin, res: performance.getEntriesByType("resource").map((e) => ({ name: e.name.split("/").pop(), start: e.startTime, end: e.responseEnd, size: e.encodedBodySize })), trace: self.__syncbaseHost ? self.__syncbaseHost.trace.entries : [] })`,
        returnByValue: true,
      })
      .catch(() => null);
    const v = r?.result?.value ? (JSON.parse(r.result.value) as { origin: number; res: Array<{ name: string; start: number; end: number; size: number }>; trace: Array<{ name: string; at: number; ms: number; n?: number; bytes?: number; busyMs?: number }> }) : null;
    if (v) {
      if (v.origin >= from - 1 && v.origin < from + windowMs) lines.push([v.origin - from, "worker started"]);
      for (const e of v.res) {
        const at = v.origin + e.start - from;
        if (at >= -1 && at < windowMs) lines.push([at, `worker fetch ${e.name} ${(e.end - e.start).toFixed(1)} ms${e.size ? ` ${(e.size / 1e3).toFixed(0)} KB` : ""}`]);
      }
      for (const e of v.trace) {
        const at = e.at - from;
        if (at < -1 || at > windowMs) continue;
        if (e.name === "live.update" && e.ms < 1 && (e.bytes ?? 0) < 1000) continue;
        lines.push([at, `host  ${e.name} ${e.ms.toFixed(1)} ms${e.n !== undefined ? ` n=${e.n}` : ""}${e.bytes ? ` ${(e.bytes / 1e3).toFixed(0)} KB` : ""}${e.busyMs !== undefined ? ` busy ${e.busyMs.toFixed(0)} ms` : ""}`]);
      }
    }
  }
  if (paintAbs !== undefined) lines.push([paintAbs - from, "page  first paint of the screen"]);
  return lines.sort((a, b) => a[0] - b[0]).slice(0, 200).map(([t, x]) => `  ${t.toFixed(0).padStart(6)}  ${x}`);
}

/**
 * The SharedWorker's slice fetches (`/sync/partial` requests and the host's `slice.fetch` trace
 * entries) since `since` (absolute ms), and its WebAssembly memory now.
 */
/** The worker's WebAssembly memory at a step boundary, in the log (where the session's peak comes from). */
async function logWasm(chrome: Chrome, at: string): Promise<void> {
  const { wasmBytes } = await workerProbe(chrome, 0);
  if (wasmBytes !== null) log(`  worker WASM ${at}: ${(wasmBytes / 1e6).toFixed(1)} MB`);
}

async function workerProbe(chrome: Chrome, since: number): Promise<{ fetches: number; wasmBytes: number | null }> {
  const wt = (await chrome.targets()).find((t) => t.type === "shared_worker");
  if (!wt) return { fetches: 0, wasmBytes: null };
  const w = await chrome.attach(wt.targetId);
  const r = await w
    .send("Runtime.evaluate", {
      expression: `(async () => JSON.stringify({ origin: performance.timeOrigin, res: performance.getEntriesByType("resource").filter((e) => e.name.includes("/sync/partial")).map((e) => e.startTime), trace: (self.__syncbaseHost ? self.__syncbaseHost.trace.entries : []).filter((e) => e.name === "slice.fetch").map((e) => e.at), wasm: self.__syncbaseWasmBytes ? await self.__syncbaseWasmBytes() : null }))()`,
      awaitPromise: true,
      returnByValue: true,
    })
    .catch(() => null);
  if (!r?.result?.value) return { fetches: 0, wasmBytes: null };
  const v = JSON.parse(r.result.value) as { origin: number; res: number[]; trace: number[]; wasm: number | null };
  const fetches = v.res.filter((t) => v.origin + t >= since).length + v.trace.filter((t) => t >= since).length;
  return { fetches, wasmBytes: v.wasm };
}

/** Harness checks a run must pass besides flicker (exit 1 otherwise). */
const harnessFailures: string[] = [];

/** How long after a load's paint the harness watches the screen: through the slice's load and go-local. */
const HANDOVER_MS = 2500;

/**
 * The hand-over of a load (first load, server-cold switch) from the server's answer to the
 * replica's (RFC 0004 section 6.8): the screen painted at `paint` must not change afterwards
 * (nothing on the server changes in that window, so any change is the hand-over showing).
 * Each change is listed, and fails the run.
 */
async function checkHandOver(page: Page, m: Metrics, what: string, paint: number): Promise<void> {
  const { before, after } = await page.eval<{ before: string | null; after: Array<{ t: number; s: string }> }>(`__sbBench.screensSince(${paint - 1})`);
  const shown = after.length > 0 ? after[0]! : before !== null ? { t: paint, s: before } : null;
  if (!shown) return;
  const changes = after.filter((x) => x.t > shown.t + 0.5 && x.t <= paint + HANDOVER_MS && x.s !== shown.s);
  (m.handOverChanges ??= {})[what] = changes.length;
  for (const c of changes) {
    const msg = `${m.rows} rows${VIEW.phone ? " (phone)" : ""}: ${what}: the screen changed ${(c.t - paint).toFixed(0)} ms after the paint: ${shown.s.slice(0, 200)}  =>  ${c.s.slice(0, 200)}`;
    harnessFailures.push(msg);
    log(`  HAND-OVER ${msg}`);
  }
}

const p = (xs: number[], q: number) => (xs.length ? [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.ceil(xs.length * q) - 1)]! : NaN);
const r2 = (x: number) => Math.round(x * 100) / 100;

// ─────────────────────────────── the session ───────────────────────────────

async function session(rows: number, throttle: number): Promise<Metrics> {
  const profile = mkdtempSync(path.join(os.tmpdir(), "syncbase-bench-"));
  const chrome = await Chrome.launch({ headless: !HEADFUL, userDataDir: profile });
  sessionChrome = chrome;
  const m: Metrics = { rows, throttle } as Metrics;
  flicker = [];
  breakdowns = {};
  filmstripDir = BREAKDOWN ? path.join(OUT, "filmstrips", `${LABEL}-${rows}${throttle > 1 ? `-cpu${throttle}x` : ""}`) : "";
  let page!: Page;
  const errorsSeen: string[] = [];
  try {
    VIEW = viewOf(throttle);
    page = await chrome.newPage({ width: VIEW.width, height: VIEW.height, mobile: VIEW.phone });
    await page.send("Page.addScriptToEvaluateOnNewDocument", { source: PAGE_INSTRUMENTATION });
    const errors: string[] = errorsSeen;
    page.on("Runtime.exceptionThrown", (e) => errors.push(e.exceptionDetails.exception?.description ?? e.exceptionDetails.text));
    const throttleWorkers = async () => {
      if (throttle <= 1) return;
      for (const t of await chrome.targets()) {
        if (t.type !== "shared_worker" && t.type !== "worker") continue;
        const w = await chrome.attach(t.targetId);
        await w.send("Emulation.setCPUThrottlingRate", { rate: throttle }).catch(() => {});
      }
    };
    if (throttle > 1) await page.send("Emulation.setCPUThrottlingRate", { rate: throttle });

    // 1. First load from an empty replica: the default view (team eng, all issues).
    await logWasm(chrome, "before step 1");
    log(`  step 1: First load from an empty replica: the default view (team eng`);
    log(`rows=${rows} throttle=${throttle}: first load`);
    const filmed = await filmLoad(page, "first-load");
    const first = await trace(page, async () => {
      await page.goto(`${ORIGIN}/team/${TEAM_IDS.eng}/all`);
      void throttleWorkers();
      const firstRows = await waitRows(page, 10, 300_000);
      const paint = await page.eval<number>(`new Promise((r) => requestAnimationFrame(() => { const c = new MessageChannel(); c.port1.onmessage = () => r(performance.now()); c.port2.postMessage(0); }))`);
      // The hand-over: the slice loads and the view goes local about 2 s after the paint at 50k.
      await Bun.sleep(HANDOVER_MS);
      return { firstRows, paint };
    });
    await filmed(first.value.paint);
    await checkHandOver(page, m, "first load", first.value.paint);
    const nav0 = await page.eval<number>("performance.timeOrigin");
    m.firstScreenMs = r2(first.value.paint);
    m.loadTimelines = { "first load (empty replica)": await loadTimeline(chrome, page, nav0, first.value.paint + 3000, nav0 + first.value.paint) };
    const fl = await page.eval<{ long: Array<{ start: number; dur: number }> }>("({ long: __sbBench.long })");
    m.firstLoadLongTasksOver50 = fl.long.length;
    const traceOrigin = first.tasks.length ? Math.min(...first.tasks.map((t) => t.start)) : 0;
    void traceOrigin;
    m.firstLoadLongestTaskMs = r2(Math.max(0, ...first.tasks.map((t) => t.dur)));
    // Interactive: the end of the first task over 50 ms after the first screen, or the first screen.
    const lastLong = fl.long.filter((t) => t.start + t.dur > first.value.paint - 1).reduce((a, t) => Math.max(a, t.start + t.dur), 0);
    m.interactiveMs = r2(Math.max(first.value.paint, lastLong));
    m.fallbacksAtFirstScreen = await page.eval<number>("window.__syncbaseFallbacks ?? 0");
    void nav0;

    // 2. The other teams' issues reach the host (every issue local): visit each team once.
    await logWasm(chrome, "before step 2");
    log(`  step 2: The other teams' issues reach the host (every issue local): `);
    for (const team of ["Product Design", "Cloud Platform"]) {
      const t = await breakdown(page, "view switch, server-cold", () => navClick(page, team, 0, "server-cold switch"), HANDOVER_MS);
      log(`  server-cold switch to ${team}: ${t?.toFixed(0)} ms`);
      (m.serverColdSwitchMs ??= []).push(r2(t ?? NaN));
      await waitRows(page, 10);
      if (lastTiming) {
        // The slice keeps loading after the screen: its phases too.
        const paintAt = lastTiming.paint;
        await Bun.sleep(3000);
        await checkHandOver(page, m, `server-cold switch to ${team}`, paintAt);
        m.loadTimelines![`server-cold switch to ${team}`] = await loadTimeline(chrome, page, nav0 + lastTiming.input, 3500, nav0 + lastTiming.paint);
      }
    }
    await navClick(page, "Sync Engine", 0);
    await waitRows(page, 10);
    await Bun.sleep(1000);
    await page.eval("__sbBench.clear()");

    // 3. View switches between teams: hover-preloaded, then cold (the tab's cache dropped).
    await logWasm(chrome, "before step 3");
    log(`  step 3: View switches between teams: hover-preloaded, then cold (the`);
    const teams = ["Product Design", "Cloud Platform", "Sync Engine"];
    m.switchPreloadedMs = [];
    m.switchColdMs = [];
    for (let i = 0; i < SAMPLES; i++) {
      const t = await breakdown(page, "view switch, preloaded", () => navClick(page, teams[i % 3]!, 250, "preloaded switch"));
      if (t !== null) m.switchPreloadedMs.push(r2(t));
    }
    // A tab's cache entries going away never unload a slice from the host's replica (RFC 0004
    // section 9): the cold switches fetch nothing and the worker's memory stays where it was.
    const coldFrom = (await page.eval<number>("performance.timeOrigin + performance.now()")) ?? Date.now();
    const coldBefore = await workerProbe(chrome, coldFrom);
    for (let i = 0; i < SAMPLES; i++) {
      await Bun.sleep(100);
      await dropIdleEntries(page);
      // From the team the preloaded switches ended on to another one: a switch to the view on
      // screen changes nothing (the first cold sample used to be one).
      const t = await breakdown(page, "view switch, cold", () => navClick(page, teams[(i + SAMPLES) % 3]!, null, "cold switch"));
      if (t !== null) m.switchColdMs.push(r2(t));
    }
    await Bun.sleep(500);
    const coldAfter = await workerProbe(chrome, coldFrom);
    m.coldSwitchFetches = coldAfter.fetches;
    if (coldBefore.wasmBytes !== null && coldAfter.wasmBytes !== null) m.coldSwitchWasmGrowthMB = r2((coldAfter.wasmBytes - coldBefore.wasmBytes) / 1e6);
    log(`  cold switches: ${coldAfter.fetches} slice fetches, worker WASM ${m.coldSwitchWasmGrowthMB ?? "?"} MB growth`);
    if (coldAfter.fetches > 0) harnessFailures.push(`${rows} rows${VIEW.phone ? " (phone)" : ""}: the cold switches fetched ${coldAfter.fetches} slices (a dropped cache entry unloaded a slice)`);
    if ((m.coldSwitchWasmGrowthMB ?? 0) > 8) harnessFailures.push(`${rows} rows${VIEW.phone ? " (phone)" : ""}: worker WASM memory grew ${m.coldSwitchWasmGrowthMB} MB over the cold switches`);

    // 4. Status change in a filtered view: the row leaves "Active" when set to Backlog.
    await logWasm(chrome, "before step 4");
    log(`  step 4: Status change in a filtered view: the row leaves "Active" wh`);
    await navClick(page, "Sync Engine", 0);
    await navClick(page, "Active", 0);
    await Bun.sleep(500);
    m.statusChangeMs = [];
    for (let i = 0; i < SAMPLES; i++) {
      const row = (await visibleRows(page))[2 + (i % 5)];
      if (!row) break;
      const ident = /[A-Z]+-\d+/.exec(row.title)?.[0] ?? "";
      const trigger = await page.eval<{ x: number; y: number } | null>(
        `(() => { const el = [...document.querySelectorAll("main [role=button]")].find((e) => Math.abs(e.getBoundingClientRect().top + e.getBoundingClientRect().height / 2 - ${row.y}) < 2); const b = el?.querySelector("[aria-label=Status]"); if (!b) return null; const r = b.getBoundingClientRect(); return { x: r.left + r.width / 2, y: r.top + r.height / 2 }; })()`,
      );
      if (!trigger) break;
      await press(page, trigger.x, trigger.y);
      const option = await page.waitFor<{ x: number; y: number }>(
        `(() => { const o = [...document.querySelectorAll("[role=option]")].find((e) => e.textContent.trim() === "Backlog"); if (!o) return null; const r = o.getBoundingClientRect(); return r.width ? { x: r.left + r.width / 2, y: r.top + r.height / 2 } : null; })()`,
        5000,
      );
      await Bun.sleep(200);
      const gone = `![...document.querySelectorAll("main [role=button]")].some((e) => (e.textContent.match(/[A-Z]+-\\d+/) ?? [])[0] === ${JSON.stringify(ident)})`;
      // The optimistic frame: the first paint showing the row's new status (Backlog's dashed
      // ring, the command's preview from the patch layer), or the row gone if that came first.
      await page.eval(
        `window.__sbOptimistic = new Promise((resolve) => { const test = () => { const el = [...document.querySelectorAll("main [role=button]")].find((e) => (e.textContent.match(/[A-Z]+-\\d+/) ?? [])[0] === ${JSON.stringify(ident)}); return !el || el.querySelector("[aria-label=Status] [stroke-dasharray='1.4 1.75']") !== null; }; let done = false; const mo = new MutationObserver(() => { if (done || !test()) return; done = true; mo.disconnect(); requestAnimationFrame(() => { const c = new MessageChannel(); c.port1.onmessage = () => resolve(performance.now()); c.port2.postMessage(0); }); }); mo.observe(document.querySelector("main"), { subtree: true, childList: true, attributes: true, characterData: true }); setTimeout(() => { if (!done) { done = true; mo.disconnect(); resolve(null); } }, 10000); }); 0`,
      );
      // The new status in the click's frame (not a screen change here), then the row leaves.
      const t = await breakdown(page, "status change", () => clickToPaint(page, option.x, option.y, 150, gone, { name: "status change", maxScreens: 2 }));
      if (t !== null) m.statusChangeMs.push(r2(t));
      const optimistic = await page.eval<number | null>("window.__sbOptimistic");
      const input = await page.eval<number>("window.__sbInput || 0");
      if (optimistic !== null && input) (m.statusOptimisticMs ??= []).push(r2(optimistic - input));
      await Bun.sleep(300);
    }

    // 5. Search keystrokes in the team view: each keystroke a new query.
    await logWasm(chrome, "before step 5");
    log(`  step 5: Search keystrokes in the team view: each keystroke a new que`);
    await navClick(page, "Issues", 0);
    await Bun.sleep(500);
    const filter = await page.center("main input[placeholder=Filter]");
    m.searchKeystrokeMs = [];
    // The new build marks the query its list shows (data-search); the old one filters in the
    // keystroke's own render.
    const marked = await page.eval<boolean>(`document.querySelector("[data-search]") !== null`);
    let typed = "";
    if (filter) await press(page, filter.x, filter.y);
    for (const ch of "segment compaction") {
      if (!filter) break;
      typed += ch;
      const t = await breakdown(page, "search keystroke", async () => {
        await page.eval(`window.__sbInput = 0; addEventListener("keydown", (e) => { window.__sbInput = e.timeStamp; }, { capture: true, once: true })`);
        const since = await now(page);
        await page.type(ch);
        let paint: number | null;
        if (marked) {
          const reached = await page.eval<number | null>(`__sbBench.paintWhen(() => document.querySelector("[data-search]").getAttribute("data-search") === ${JSON.stringify(typed)}, 10000)`);
          paint = reached === null ? null : ((await page.eval<number | null>(`__sbBench.settled(${reached}, 100, 5000)`)) ?? reached);
          if (paint !== null) paint = (await checkScreens(page, `search keystroke "${typed}"`, since, 1)) ?? paint;
        } else {
          paint = await page.eval<number | null>(`__sbBench.settled(${since}, 150, 5000)`);
        }
        const input = await page.eval<number>("window.__sbInput || 0");
        if (paint === null) return null;
        lastTiming = { input: input || since, paint };
        return paint - (input || since);
      });
      if (t !== null) m.searchKeystrokeMs.push(r2(t));
    }
    // Clear the search.
    if (filter) {
      await press(page, filter.x, filter.y);
      await page.eval(`(() => { const i = document.querySelector("main input[placeholder=Filter]"); const set = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value").set; set.call(i, ""); i.dispatchEvent(new Event("input", { bubbles: true })); })()`);
      await Bun.sleep(800);
    }

    // 6. Field edit: type into an open issue's title; Event Timing gives input to next paint.
    await logWasm(chrome, "before step 6");
    log(`  step 6: Field edit: type into an open issue's title; Event Timing gi`);
    const firstRow = (await visibleRows(page))[1];
    if (firstRow) {
      await press(page, VIEW.phone ? VIEW.width / 2 : 700, firstRow.y);
      await page.waitFor(`!!document.querySelector("textarea[aria-label=Title]")`, 10_000);
      const ta = await page.center("textarea[aria-label=Title]");
      await press(page, VIEW.phone ? ta!.x : ta!.x + 200, ta!.y);
      await page.key("End", "End", 35);
      await page.eval("__sbBench.clear()");
      await Bun.sleep(200);
      // Entries of the keys typed below only: an earlier input's entry can arrive after clear().
      const editStart = await now(page);
      m.titleEditPaintMs = [];
      for (const ch of " edited") {
        await page.eval(`window.__sbInput = 0; addEventListener("keydown", (e) => { window.__sbInput = e.timeStamp; }, { capture: true, once: true })`);
        const t = await breakdown(page, "title edit", async () => {
          const since = await now(page);
          await page.type(ch);
          const paint = await page.eval<number | null>(`__sbBench.settled(${since}, 60, 3000)`);
          const input = await page.eval<number>("window.__sbInput || 0");
          if (paint === null) return null;
          lastTiming = { input: input || since, paint };
          return paint - (input || since);
        });
        if (t !== null) m.titleEditPaintMs.push(r2(t));
      }
      const ev = (await page.eval<Array<{ name: string; start: number; dur: number; proc: number }>>("__sbBench.events")).filter((e) => e.start >= editStart);
      m.titleEditEventTimingMax = r2(Math.max(0, ...ev.filter((e) => ["keydown", "keypress", "input", "keyup", "beforeinput"].includes(e.name)).map((e) => e.dur)));
      const over = ev.filter((e) => ["keydown", "keypress", "input", "beforeinput"].includes(e.name) && e.dur > 16);
      m.titleEditEventsOver16 = over.length;
      if (over.length) {
        log(`  title edit: Event Timing over 16 ms: ${over.map((e) => `${e.name} ${e.dur} ms (handlers ${e.proc.toFixed(1)}) at ${(e.start - editStart).toFixed(0)}`).join(", ")}`);
        // What the engine host did around them (its trace, ms from the first key).
        const origin = await page.eval<number>("performance.timeOrigin");
        for (const l of await loadTimeline(chrome, page, origin + editStart, 3000)) log(`    ${l}`);
      }
      await page.key("Escape", "Escape", 27);
      await press(page, VIEW.width / 2, VIEW.height - 40);
      await Bun.sleep(500);
    }

    // 7. A server batch of 1,000 changed rows, and the host's flush after it, while the list scrolls.
    await logWasm(chrome, "before step 7");
    log(`  step 7: A server batch of 1,000 changed rows, and the host's flush a`);
    await navClick(page, "Issues", 0);
    await Bun.sleep(800);
    await page.eval("__sbBench.clear()");
    const scrollWindow = await trace(page, async () => {
      const t0 = await now(page);
      const scrolling = (async () => {
        for (let i = 0; i < 180; i++) {
          await page.wheel(VIEW.width / 2, VIEW.height / 2, i < 90 ? 120 : -120);
          await Bun.sleep(16);
        }
      })();
      await Bun.sleep(400);
      const batch = await post("/api/test/batch?n=1000&team=eng");
      await scrolling;
      await Bun.sleep(1500);
      return { t0, t1: await now(page), batch };
    });
    const sw = await page.eval<{ long: any[]; loaf: any[]; host: any[]; react: any[] }>("({ long: __sbBench.long, loaf: __sbBench.loaf, host: __sbBench.host, react: __sbBench.react })");
    m.batchScrollLongTasksOver50 = sw.long.length;
    m.batchScrollLongestTaskMs = r2(Math.max(0, ...scrollWindow.tasks.map((t) => t.dur)));
    m.batchScrollFramesOver50 = sw.loaf.length;
    m.batchScrollLongestFrameMs = r2(Math.max(0, ...sw.loaf.map((f) => f.dur)));
    m.batchScrollHostMsgMaxMs = r2(Math.max(0, ...sw.host.map((h) => h.dur)));

    // 8. Main-thread work per host update: a 50-row view and a 2,500-row virtualized view.
    await logWasm(chrome, "before step 8");
    log(`  step 8: Main-thread work per host update: a 50-row view and a 2,500-`);
    m.update50 = await perUpdate(page, "50");
    m.update2500 = await perUpdate(page, "2500");

    // 9. Heap of the page at this many loaded rows with the list mounted, and the worker's.
    await logWasm(chrome, "before step 9");
    log(`  step 9: Heap of the page at this many loaded rows with the list moun`);
    await navClick(page, "Issues", 0);
    await Bun.sleep(1000);
    await page.send("HeapProfiler.collectGarbage");
    const heap = await page.send("Runtime.getHeapUsage");
    m.pageHeapMB = r2(heap.usedSize / 1e6);
    const wt = (await chrome.targets()).find((t) => t.type === "shared_worker");
    if (wt) {
      const w = await chrome.attach(wt.targetId);
      await w.send("HeapProfiler.collectGarbage").catch(() => {});
      const wh = await w.send("Runtime.getHeapUsage").catch(() => null);
      if (wh) {
        m.workerHeapMB = r2(wh.usedSize / 1e6);
        if (wh.backingStorageSize !== undefined) m.workerBackingMB = r2(wh.backingStorageSize / 1e6);
      }
      const wasm = await w.send("Runtime.evaluate", { expression: "self.__syncbaseWasmBytes ? self.__syncbaseWasmBytes() : null", awaitPromise: true, returnByValue: true }).catch(() => null);
      if (typeof wasm?.result?.value === "number") m.workerWasmMB = r2(wasm.result.value / 1e6);
    }
    const mem = await page.send("Memory.getDOMCounters").catch(() => null);
    if (mem) m.domNodes = mem.nodes;

    // 10. No Suspense fallback after the first screen.
    await logWasm(chrome, "before step 10");
    log(`  step 10: No Suspense fallback after the first screen.`);
    m.fallbacksAfterFirstScreen = (await page.eval<number>("window.__syncbaseFallbacks ?? 0")) - m.fallbacksAtFirstScreen;

    // 11. Second load from OPFS: close the tab, wait for the host to go, open a new one.
    await logWasm(chrome, "before step 11");
    log(`  step 11: Second load from OPFS: close the tab, wait for the host to g`);
    await page.close();
    for (let i = 0; i < 100; i++) {
      if (!(await chrome.targets()).some((t) => t.type === "shared_worker")) break;
      await Bun.sleep(100);
    }
    await Bun.sleep(500);
    const page2 = await chrome.newPage({ width: VIEW.width, height: VIEW.height, mobile: VIEW.phone });
    page = page2;
    page2.on("Runtime.exceptionThrown", (e) => errors.push(e.exceptionDetails.exception?.description ?? e.exceptionDetails.text));
    await page2.send("Page.addScriptToEvaluateOnNewDocument", { source: PAGE_INSTRUMENTATION });
    if (throttle > 1) await page2.send("Emulation.setCPUThrottlingRate", { rate: throttle });
    let released = false;
    const release = (async () => {
      while (!released) {
        // Polled, so the second load may count up to one interval of a paused worker.
        await chrome.releaseWorkers().catch(() => {});
        await Bun.sleep(20);
      }
    })();
    await page2.goto(`${ORIGIN}/team/${TEAM_IDS.eng}/all`);
    void throttleWorkers();
    await waitRows(page2, 10, 300_000).finally(() => {
      released = true;
    });
    await release;
    m.secondLoadFirstScreenMs = r2(await page2.eval<number>(`new Promise((r) => requestAnimationFrame(() => { const c = new MessageChannel(); c.port1.onmessage = () => r(performance.now()); c.port2.postMessage(0); }))`));
    const nav2 = await page2.eval<number>("performance.timeOrigin");
    m.loadTimelines!["second load (OPFS replica)"] = await loadTimeline(chrome, page2, nav2, m.secondLoadFirstScreenMs + 2000, nav2 + m.secondLoadFirstScreenMs);
    const l2 = await page2.eval<any[]>("__sbBench.long");
    m.secondLoadLongTasksOver50 = l2.length;
    m.errors = errors.slice(0, 10);
    m.flicker = flicker.slice();
    if (BREAKDOWN) m.breakdown = breakdowns;
    await page2.close();
  } catch (err) {
    // The rest of the session is not measured: its cells read n/a, and the reason is reported.
    await Promise.race([page?.screenshot(path.join(OUT, `failure-${rows}-${throttle}.png`)), Bun.sleep(10_000)]).catch(() => {});
    if (errorsSeen.length) log(`  page errors: ${errorsSeen.slice(0, 3).join(" | ").slice(0, 1500)}`);
    const reason = String(err).split("\n")[0]!;
    log(`  session stopped: ${reason}`);
    m.stopped = reason;
    m.errors = [...errorsSeen.slice(0, 10), `session stopped: ${reason}`];
    harnessFailures.push(`${rows} rows${throttle > 1 ? " (phone)" : ""}: session stopped: ${reason}`);
    m.flicker = flicker.slice();
  } finally {
    await chrome.close();
    rmSync(profile, { recursive: true, force: true });
  }
  return m;
}

/**
 * One kind of view, a server batch changing every row of its result (priority and estimate,
 * so membership stays), `SAMPLES` times: the main thread's handling of the host's messages
 * (the cache, decode, reactions) and React's render and commit after it, per update.
 */
async function perUpdate(page: Page, kind: "50" | "2500"): Promise<{ hostMs: number[]; reactMs: number[]; messages: number[]; rows: number } | null> {
  const store = "window.__syncbase";
  const has = await page.eval<boolean>(`Boolean(${store}?.cache)`);
  if (has) {
    // The ids of the view's result, from the tab's cache (the host's answer).
    if (kind === "50") {
      await navClick(page, "Issues", 0);
      const filter = await page.center("main input[placeholder=Filter]");
      await press(page, filter!.x, filter!.y);
      // A tap does not always focus the input on the phone (the emulated touch lands while the
      // view's transition is still running), and the keys then go nowhere: focus it first.
      await page.eval(`document.querySelector("main input[placeholder=Filter]")?.focus()`);
      await page.type("ship command palette");
      await Bun.sleep(1000);
      const typed = await page.eval<string>(`document.querySelector("main input[placeholder=Filter]")?.value ?? ""`);
      if (typed !== "ship command palette") throw new Error(`the filter holds "${typed}", not the typed text`);
    } else {
      await navClick(page, "Backlog", 0);
      await Bun.sleep(500);
      // Scroll the Backlog group until its page holds 2,500 rows.
      for (let i = 0; i < 400; i++) {
        const loaded = await page.eval<number>(`(() => { const e = ${store}.cache.entries().filter((x) => x.req.mode === "rows" && x.watchers > 0 && x.result?.ids).map((x) => x.result.ids.length); return Math.max(0, ...e); })()`);
        if (loaded >= 2500) break;
        await page.wheel(VIEW.width / 2, VIEW.height / 2, 2000);
        await Bun.sleep(30);
      }
      await Bun.sleep(800);
    }
  } else {
    return null;
  }
  const ids = await page.eval<string[]>(
    `(() => { const es = ${store}.cache.entries().filter((x) => x.req.mode === "rows" && x.watchers > 0 && x.result?.ids && x.model === "Issue"); const all = new Set(); for (const e of es) for (const id of e.result.ids) all.add(id); return [...all]; })()`,
  );
  // A batch of no rows sends nothing, and the wait below would time out.
  if (ids.length === 0) throw new Error(`the ${kind}-row view at ${await page.eval<string>("location.pathname")} shows no issues: ${await page.eval<string>("__sbBench.screen ? __sbBench.screen() : ''")}`);
  // The batch goes to the team the view shows (the phone's navigation can leave it on another one).
  const team = (await page.eval<string>("location.pathname")).match(/^\/team\/([^/]+)/)?.[1] ?? TEAM_IDS.eng;
  const out = { hostMs: [] as number[], reactMs: [] as number[], messages: [] as number[], rows: ids.length };
  for (let i = 0; i < SAMPLES; i++) {
    await page.eval("__sbBench.clear()");
    await post(`/api/test/batch?team=${team}`, { ids });
    await page.waitFor("__sbBench.host.length > 0", 10_000).catch(async (e) => {
      throw new Error(`${e}: no host update for a batch of ${ids.length} issues (${ids.slice(0, 3).join(", ")}) at ${await page.eval<string>("location.pathname")}, screen ${(await page.eval<string>("__sbBench.screen()")).slice(0, 300)}`);
    });
    await Bun.sleep(600);
    const w = await page.eval<{ host: any[]; react: any[] }>("({ host: __sbBench.host, react: __sbBench.react })");
    out.hostMs.push(r2(w.host.reduce((a, h) => a + h.dur, 0)));
    out.messages.push(w.host.length);
    out.reactMs.push(r2(w.react.reduce((a, h) => a + h.dur, 0)));
  }
  // Leave the view as it was.
  if (kind === "50") {
    await page.eval(`(() => { const i = document.querySelector("main input[placeholder=Filter]"); const set = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value").set; set.call(i, ""); i.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    await Bun.sleep(500);
  } else {
    await navClick(page, "Issues", 0);
  }
  return out;
}

// ─────────────────────────────── main ───────────────────────────────

mkdirSync(OUT, { recursive: true });
await build();
const results: RunResult[] = [];
for (const rows of ROWS) {
  const server = await startServer(rows);
  try {
    for (const throttle of PHONE_ONLY ? [4] : THROTTLE ? [1, 4] : [1]) {
      const runs = throttle === 1 ? RUNS : 1;
      for (let run = 0; run < runs; run++) {
        const t = performance.now();
        const metrics = await session(rows, throttle);
        log(`rows=${rows} throttle=${throttle} run ${run + 1}/${runs} in ${((performance.now() - t) / 1000).toFixed(0)} s`);
        results.push({ rows, throttle, run, metrics });
        writeFileSync(path.join(OUT, `${LABEL}.json`), JSON.stringify({ label: LABEL, root: ROOT, samples: SAMPLES, results }, null, 2));
      }
    }
  } finally {
    await server.stop();
  }
}
writeFileSync(path.join(OUT, `${LABEL}.md`), renderMarkdown(LABEL, results, { root: ROOT, samples: SAMPLES, chrome: "headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation)" }));
log(`wrote ${path.join(OUT, `${LABEL}.md`)}`);
const flickered = results.flatMap((r) => r.metrics.flicker ?? []);
if (harnessFailures.length > 0) {
  for (const f of harnessFailures) log(`FAIL: ${f}`);
  process.exitCode = 1;
}
if (flickered.length > 0) {
  log(`FAIL: ${flickered.length} screens broke RFC 0004 section 10.4 (see the report)`);
  process.exitCode = 1;
}
void existsSync;
void p;
