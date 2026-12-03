# Chrome benchmark (RFC 0004 Phase 3)

Measures `examples/linear` in headless Chrome against the targets of RFC 0004 section 13: the
production build (`vite build`, React production mode) served by the example's own Bun server,
seeded through the server with realistic issues, and driven over the Chrome DevTools Protocol.

```sh
bun run bench:browser                                   # 50,000 and 5,000 issues, 3 runs each, plus a 4x CPU "phone" run
bun benchmarks/browser/run.ts --rows 50000 --runs 1 --no-throttle --samples 4   # a quick check
bun benchmarks/browser/run.ts --root /tmp/before --label before                 # the same session on another tree
```

It needs Google Chrome (`/Applications/Google Chrome.app` on macOS, `google-chrome` or
`chromium` on Linux, or `CHROME_PATH=/path/to/chrome`). Results go to `results/<label>.md` and
`results/<label>.json` (default label `rfc0004-phase3`; `--out <dir>` writes elsewhere).

Options: `--rows 50000,5000`, `--runs 3`, `--samples 10` (samples per interaction per run),
`--no-throttle` (skip the 4x CPU row), `--root <tree>` (another checkout with
`examples/linear`), `--no-build` (reuse its `dist/`), `--port`, `--headful`, `--label`, `--out`.

## Data

`SEED_ISSUES=<n>` makes the linear dev server commit `n` generated issues (about 1 KB each,
with a Yjs description) through its sequencer in 500-mutation batches before it listens: three
teams, a realistic status mix, titles from a vocabulary, so search terms hit a few hundred rows.
`TEST_HOOKS=1` adds `POST /api/test/batch?n=&team=` (one server batch changing `n` issues: titles,
or priority and estimate of the ids in the body) and `POST /api/test/drop-sockets`.

## The session

Each run is a fresh Chrome profile (empty OPFS) at 1440x900:

1. **First load** of `/team/eng/all`, traced: time to the first screen with rows, time until a
   click is handled, main-thread tasks over 50 ms (CDP trace `RunTask` on the renderer main thread).
2. The other two teams once (server-cold view switches: their issues are fetched by the host).
3. **View switches** between teams: hovered first (the app preloads on hover, as on touchstart),
   then cold (the tab's cache entries are dropped; the rows stay in the host).
4. **Status change** in the Active view: the issue is set to Backlog and leaves the list.
5. **Search**: "segment compaction" typed one key at a time; each keystroke is timed to the
   paint of the list for that text (the list marks the query it shows with `data-search`).
6. **Field edit**: typing into an open issue's title; key to paint, plus Event Timing entries.
7. **Server batch of 1,000 rows** plus the host's flush while the list scrolls: frames and long
   tasks over 50 ms (PerformanceObserver `long-animation-frame` and `longtask`, and the trace).
8. **Main-thread work per host update**, for a 50-row view (a search) and a 2,500-row
   virtualized view (Backlog scrolled): server batches change every row of the view; the
   host's messages are timed in their `MessagePort` listeners and React's work in its scheduler
   tasks, separately.
9. **Heap**: page JS heap with the list mounted after a GC, and the host worker's JS heap and
   ArrayBuffer backing store (CDP `Runtime.getHeapUsage` on the worker target).
10. **Fallbacks**: the app counts Suspense fallback mounts; none may happen after the first screen.
11. **Second load**: the tab closes, the host worker exits, and a new tab opens from the OPFS replica.

Click (or key) to paint is the event's `timeStamp` to the first `requestAnimationFrame` plus
`MessageChannel` tick after the DOM change that completes the interaction (a MutationObserver on
`<main>`), and then until `<main>` stays unchanged for 100 to 150 ms, so a later count or row
fill counts too.

Notes:

- Attaching DevTools to a SharedWorker makes Chrome start the next instance of that worker
  paused until a client resumes it (`Runtime.runIfWaitingForDebugger`); the harness resumes
  workers while it waits for the second load (`Chrome.releaseWorkers`), and the second load may
  include up to one 20 ms polling interval of that.
- A page whose main thread does not answer within 120 s stops the session: the remaining cells
  read n/a and the reason is listed under the table (the old engine-in-tab path at 50,000 issues).
