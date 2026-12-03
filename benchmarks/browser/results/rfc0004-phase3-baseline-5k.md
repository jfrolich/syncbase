# Chrome benchmark: baseline-5k

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900. Tree: `git archive 95cc166` (Phase 2, the engine in the tab), with this tree's seed and test hooks in its dev server. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 384 (360 to 388) **fail** | 771 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 1385 (1342 to 1405) **fail** | 5392 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 1659 (1630 to 1759) **fail** | 8565 |
| search keystroke: key to paint p95 | < 33 ms | 497 (493 to 499) **fail** | 1911 |
| title edit: key to paint p95 | < 16 ms | 801 (591 to 871) **fail** | 1955 |
| title edit: Event Timing entries over 16 ms | 0 | 25.0 (25.0 to 25.0) **fail** | 25.0 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 128 (4.0 to 131) **fail** | 189 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 361 (187 to 362) **fail** | 266 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 346 (346 to 394) | 1339 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 102 (98.9 to 134) | 763 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | n/a | n/a |
| host update, 50-row view: React render + commit p95 | reported | n/a | n/a |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | n/a | n/a |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | n/a | n/a |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 3.0 (3.0 to 3.0) **fail** | 6.0 |
| first load: longest main-thread task (trace) | reported | 357 (351 to 359) | 1452 |
| first load: time to first screen | reported | 2019 (1975 to 2068) | 5757 |
| first load: time until interactive | reported | 2019 (1975 to 2068) | 5757 |
| second load (OPFS): time to first screen | reported | 1516 (1503 to 1523) | 5212 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 325 (325 to 325) | 325 |
| worker JS heap (MB) | reported | 0.92 (0.92 to 0.92) | 0.91 |
| worker ArrayBuffer backing store (MB) | reported | 0.10 (0.10 to 0.10) | 0.10 |
| worker WebAssembly memory, the engine (MB) | reported | n/a | n/a |
| server-cold view switch (the team's issues not local yet) | reported | 1534 (1494 to 1580) | 5422 |

Rows per update view: 5000:1: 50-row view n/a rows, 2,500-row view n/a rows; 5000:4: 50-row view n/a rows, 2,500-row view n/a rows
