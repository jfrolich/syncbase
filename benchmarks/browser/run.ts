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
 *
 * Writes `results/<label>.json` and `results/<label>.md` (label default `rfc0004-phase3`).
 * See README.md for the session and the pass/fail rows.
 */
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Chrome, type Page } from "./src/cdp.ts";
import { PAGE_INSTRUMENTATION } from "./src/inject.ts";
import { type Metrics, type RunResult, renderMarkdown } from "./src/report.ts";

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
const SAMPLES = Number(arg("samples", "10"));
const PORT = Number(arg("port", String(18900 + Math.floor(Math.random() * 90))));
const HEADFUL = flag("headful");
const OUT = path.resolve(arg("out", path.join(import.meta.dir, "results")));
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
 * Click, then the time from the click's input timestamp to the paint of the screen it settles
 * on: the first paint where `until` (a page expression) holds, if given, then until <main>
 * stays unchanged for `quietMs`.
 */
async function clickToPaint(page: Page, x: number, y: number, quietMs = 150, until?: string): Promise<number | null> {
  await page.eval(`window.__sbInput = 0; addEventListener("click", (e) => { window.__sbInput = e.timeStamp; }, { capture: true, once: true })`);
  const since = await now(page);
  await page.click(x, y);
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
  return paint === null ? null : paint - (input || since);
}

async function waitRows(page: Page, min = 10, timeoutMs = 120_000): Promise<number> {
  return page.waitFor<number>(`document.querySelectorAll("main [role=button]").length >= ${min} && performance.now()`, timeoutMs, 10);
}

async function navClick(page: Page, label: string, hoverFirstMs: number | null): Promise<number | null> {
  const at = await findText(page, "aside button", label);
  if (!at) throw new Error(`no nav item ${label}`);
  if (hoverFirstMs !== null) {
    await page.mouseMove(at.x, at.y);
    await Bun.sleep(hoverFirstMs);
  } else {
    // Arrive from elsewhere without passing over other items' hover preload.
    await page.mouseMove(at.x + 600, at.y);
  }
  // The target view is on screen: its title in the header and rows (or an empty state) below.
  const crumb = label === "Issues" ? "All issues" : label;
  return clickToPaint(page, at.x, at.y, 150, `[...document.querySelectorAll("main header span")].some((e) => e.textContent.trim() === ${JSON.stringify(crumb)}) && document.querySelector("main [role=button], main [data-empty]") !== null`);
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

const p = (xs: number[], q: number) => (xs.length ? [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.ceil(xs.length * q) - 1)]! : NaN);
const r2 = (x: number) => Math.round(x * 100) / 100;

// ─────────────────────────────── the session ───────────────────────────────

async function session(rows: number, throttle: number): Promise<Metrics> {
  const profile = mkdtempSync(path.join(os.tmpdir(), "syncbase-bench-"));
  const chrome = await Chrome.launch({ headless: !HEADFUL, userDataDir: profile });
  const m: Metrics = { rows, throttle } as Metrics;
  let page!: Page;
  const errorsSeen: string[] = [];
  try {
    page = await chrome.newPage({ width: 1440, height: 900 });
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
    log(`  step 1: First load from an empty replica: the default view (team eng`);
    log(`rows=${rows} throttle=${throttle}: first load`);
    const first = await trace(page, async () => {
      await page.goto(`${ORIGIN}/team/eng/all`);
      void throttleWorkers();
      const firstRows = await waitRows(page, 10, 300_000);
      const paint = await page.eval<number>(`new Promise((r) => requestAnimationFrame(() => { const c = new MessageChannel(); c.port1.onmessage = () => r(performance.now()); c.port2.postMessage(0); }))`);
      await Bun.sleep(1500);
      return { firstRows, paint };
    });
    const nav0 = await page.eval<number>("performance.timeOrigin");
    m.firstScreenMs = r2(first.value.paint);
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
    log(`  step 2: The other teams' issues reach the host (every issue local): `);
    for (const team of ["Product Design", "Cloud Platform"]) {
      const t = await navClick(page, team, 0);
      log(`  server-cold switch to ${team}: ${t?.toFixed(0)} ms`);
      (m.serverColdSwitchMs ??= []).push(r2(t ?? NaN));
      await waitRows(page, 10);
    }
    await navClick(page, "Sync Engine", 0);
    await waitRows(page, 10);
    await Bun.sleep(1000);
    await page.eval("__sbBench.clear()");

    // 3. View switches between teams: hover-preloaded, then cold (the tab's cache dropped).
    log(`  step 3: View switches between teams: hover-preloaded, then cold (the`);
    const teams = ["Product Design", "Cloud Platform", "Sync Engine"];
    m.switchPreloadedMs = [];
    m.switchColdMs = [];
    for (let i = 0; i < SAMPLES; i++) {
      const t = await navClick(page, teams[i % 3]!, 250);
      if (t !== null) m.switchPreloadedMs.push(r2(t));
    }
    for (let i = 0; i < SAMPLES; i++) {
      await Bun.sleep(100);
      await dropIdleEntries(page);
      const t = await navClick(page, teams[i % 3]!, null);
      if (t !== null) m.switchColdMs.push(r2(t));
    }

    // 4. Status change in a filtered view: the row leaves "Active" when set to Backlog.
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
      await page.click(trigger.x, trigger.y);
      const option = await page.waitFor<{ x: number; y: number }>(
        `(() => { const o = [...document.querySelectorAll("[role=option]")].find((e) => e.textContent.trim() === "Backlog"); if (!o) return null; const r = o.getBoundingClientRect(); return r.width ? { x: r.left + r.width / 2, y: r.top + r.height / 2 } : null; })()`,
        5000,
      );
      await Bun.sleep(200);
      const gone = `![...document.querySelectorAll("main [role=button]")].some((e) => (e.textContent.match(/[A-Z]+-\\d+/) ?? [])[0] === ${JSON.stringify(ident)})`;
      const t = await clickToPaint(page, option.x, option.y, 150, gone);
      if (t !== null) m.statusChangeMs.push(r2(t));
      await Bun.sleep(300);
    }

    // 5. Search keystrokes in the team view: each keystroke a new query.
    log(`  step 5: Search keystrokes in the team view: each keystroke a new que`);
    await navClick(page, "Issues", 0);
    await Bun.sleep(500);
    const filter = await page.center("main input[placeholder=Filter]");
    m.searchKeystrokeMs = [];
    // The new build marks the query its list shows (data-search); the old one filters in the
    // keystroke's own render.
    const marked = await page.eval<boolean>(`document.querySelector("[data-search]") !== null`);
    let typed = "";
    if (filter) await page.click(filter.x, filter.y);
    for (const ch of "segment compaction") {
      if (!filter) break;
      typed += ch;
      await page.eval(`window.__sbInput = 0; addEventListener("keydown", (e) => { window.__sbInput = e.timeStamp; }, { capture: true, once: true })`);
      const since = await now(page);
      await page.type(ch);
      let paint: number | null;
      if (marked) {
        const reached = await page.eval<number | null>(`__sbBench.paintWhen(() => document.querySelector("[data-search]").getAttribute("data-search") === ${JSON.stringify(typed)}, 10000)`);
        paint = reached === null ? null : ((await page.eval<number | null>(`__sbBench.settled(${reached}, 100, 5000)`)) ?? reached);
      } else {
        paint = await page.eval<number | null>(`__sbBench.settled(${since}, 150, 5000)`);
      }
      const input = await page.eval<number>("window.__sbInput || 0");
      if (paint !== null) m.searchKeystrokeMs.push(r2(paint - (input || since)));
    }
    // Clear the search.
    if (filter) {
      await page.click(filter.x, filter.y);
      await page.eval(`(() => { const i = document.querySelector("main input[placeholder=Filter]"); const set = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value").set; set.call(i, ""); i.dispatchEvent(new Event("input", { bubbles: true })); })()`);
      await Bun.sleep(800);
    }

    // 6. Field edit: type into an open issue's title; Event Timing gives input to next paint.
    log(`  step 6: Field edit: type into an open issue's title; Event Timing gi`);
    const firstRow = (await visibleRows(page))[1];
    if (firstRow) {
      await page.click(700, firstRow.y);
      await page.waitFor(`!!document.querySelector("textarea[aria-label=Title]")`, 10_000);
      const ta = await page.center("textarea[aria-label=Title]");
      await page.click(ta!.x + 200, ta!.y);
      await page.key("End", "End", 35);
      await page.eval("__sbBench.clear()");
      m.titleEditPaintMs = [];
      for (const ch of " edited") {
        await page.eval(`window.__sbInput = 0; addEventListener("keydown", (e) => { window.__sbInput = e.timeStamp; }, { capture: true, once: true })`);
        const since = await now(page);
        await page.type(ch);
        const paint = await page.eval<number | null>(`__sbBench.settled(${since}, 60, 3000)`);
        const input = await page.eval<number>("window.__sbInput || 0");
        if (paint !== null) m.titleEditPaintMs.push(r2(paint - (input || since)));
      }
      const ev = await page.eval<Array<{ name: string; dur: number }>>("__sbBench.events");
      m.titleEditEventTimingMax = r2(Math.max(0, ...ev.filter((e) => ["keydown", "keypress", "input", "keyup", "beforeinput"].includes(e.name)).map((e) => e.dur)));
      m.titleEditEventsOver16 = ev.filter((e) => ["keydown", "keypress", "input", "beforeinput"].includes(e.name) && e.dur > 16).length;
      await page.key("Escape", "Escape", 27);
      await page.click(700, 860);
      await Bun.sleep(500);
    }

    // 7. A server batch of 1,000 changed rows, and the host's flush after it, while the list scrolls.
    log(`  step 7: A server batch of 1,000 changed rows, and the host's flush a`);
    await navClick(page, "Issues", 0);
    await Bun.sleep(800);
    await page.eval("__sbBench.clear()");
    const scrollWindow = await trace(page, async () => {
      const t0 = await now(page);
      const scrolling = (async () => {
        for (let i = 0; i < 180; i++) {
          await page.wheel(700, 500, i < 90 ? 120 : -120);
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
    log(`  step 8: Main-thread work per host update: a 50-row view and a 2,500-`);
    m.update50 = await perUpdate(page, "50");
    m.update2500 = await perUpdate(page, "2500");

    // 9. Heap of the page at this many loaded rows with the list mounted, and the worker's.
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
    log(`  step 10: No Suspense fallback after the first screen.`);
    m.fallbacksAfterFirstScreen = (await page.eval<number>("window.__syncbaseFallbacks ?? 0")) - m.fallbacksAtFirstScreen;

    // 11. Second load from OPFS: close the tab, wait for the host to go, open a new one.
    log(`  step 11: Second load from OPFS: close the tab, wait for the host to g`);
    await page.close();
    for (let i = 0; i < 100; i++) {
      if (!(await chrome.targets()).some((t) => t.type === "shared_worker")) break;
      await Bun.sleep(100);
    }
    await Bun.sleep(500);
    const page2 = await chrome.newPage({ width: 1440, height: 900 });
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
    await page2.goto(`${ORIGIN}/team/eng/all`);
    void throttleWorkers();
    await waitRows(page2, 10, 300_000).finally(() => {
      released = true;
    });
    await release;
    m.secondLoadFirstScreenMs = r2(await page2.eval<number>(`new Promise((r) => requestAnimationFrame(() => { const c = new MessageChannel(); c.port1.onmessage = () => r(performance.now()); c.port2.postMessage(0); }))`));
    const l2 = await page2.eval<any[]>("__sbBench.long");
    m.secondLoadLongTasksOver50 = l2.length;
    m.errors = errors.slice(0, 10);
    await page2.close();
  } catch (err) {
    // The rest of the session is not measured: its cells read n/a, and the reason is reported.
    await Promise.race([page?.screenshot(path.join(OUT, `failure-${rows}-${throttle}.png`)), Bun.sleep(10_000)]).catch(() => {});
    if (errorsSeen.length) log(`  page errors: ${errorsSeen.slice(0, 3).join(" | ").slice(0, 1500)}`);
    log(`  session stopped: ${String(err).split("\n")[0]}`);
    m.errors = [...errorsSeen.slice(0, 10), `session stopped: ${String(err).split("\n")[0]}`];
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
      await page.click(filter!.x, filter!.y);
      await page.type("ship command palette");
      await Bun.sleep(1000);
    } else {
      await navClick(page, "Backlog", 0);
      await Bun.sleep(500);
      // Scroll the Backlog group until its page holds 2,500 rows.
      for (let i = 0; i < 400; i++) {
        const loaded = await page.eval<number>(`(() => { const e = ${store}.cache.entries().filter((x) => x.req.mode === "rows" && x.watchers > 0 && x.result?.ids).map((x) => x.result.ids.length); return Math.max(0, ...e); })()`);
        if (loaded >= 2500) break;
        await page.wheel(700, 500, 2000);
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
  const out = { hostMs: [] as number[], reactMs: [] as number[], messages: [] as number[], rows: ids.length };
  for (let i = 0; i < SAMPLES; i++) {
    await page.eval("__sbBench.clear()");
    await post(`/api/test/batch?team=eng`, { ids });
    await page.waitFor("__sbBench.host.length > 0", 10_000);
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
    for (const throttle of THROTTLE ? [1, 4] : [1]) {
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
writeFileSync(path.join(OUT, `${LABEL}.md`), renderMarkdown(LABEL, results, { root: ROOT, samples: SAMPLES, chrome: "headless Chrome (installed), desktop 1440x900" }));
log(`wrote ${path.join(OUT, `${LABEL}.md`)}`);
void p;
