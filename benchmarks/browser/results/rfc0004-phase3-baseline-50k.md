# Chrome benchmark: baseline-50k

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900. Tree: `git archive 95cc166` (Phase 2, the engine in the tab), with this tree's seed and test hooks in its dev server. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (1 run) |
| --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | n/a |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | n/a |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | n/a |
| search keystroke: key to paint p95 | < 33 ms | n/a |
| title edit: key to paint p95 | < 16 ms | n/a |
| title edit: Event Timing entries over 16 ms | 0 | n/a |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | n/a |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | n/a |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | n/a |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | n/a |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | n/a |
| host update, 50-row view: React render + commit p95 | reported | n/a |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | n/a |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | n/a |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 7.0 **fail** |
| first load: longest main-thread task (trace) | reported | 55514 |
| first load: time to first screen | reported | 123920 |
| first load: time until interactive | reported | 123920 |
| second load (OPFS): time to first screen | reported | n/a |
| Suspense fallbacks rendered after the first screen | 0 | n/a |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | n/a |
| worker JS heap (MB) | reported | n/a |
| worker ArrayBuffer backing store (MB) | reported | n/a |
| worker WebAssembly memory, the engine (MB) | reported | n/a |
| server-cold view switch (the team's issues not local yet) | reported | n/a |

Rows per update view: 50000:1: 50-row view n/a rows, 2,500-row view n/a rows

Page errors and stopped sessions: `session stopped: Error: page did not answer within 120000 ms (main thread busy?)`
