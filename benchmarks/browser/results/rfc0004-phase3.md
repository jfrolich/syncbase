# Chrome benchmark: rfc0004-phase3

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900. Tree: this checkout (RFC 0004 Phase 3). 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 98.6 (98.6 to 99.8) **fail** | 643 | 60.5 (60.3 to 64.3) **fail** | 50.8 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 61.7 (59.0 to 83.2) **fail** | 80.9 | 79.6 (61.8 to 81.2) **fail** | 69.3 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 129 (127 to 130) **fail** | 129 | 71.1 (58.2 to 74.3) **fail** | 78.8 |
| search keystroke: key to paint p95 | < 33 ms | 61.7 (57.7 to 73.3) **fail** | 89.8 | 58.4 (51.2 to 62.0) **fail** | 77.0 |
| title edit: key to paint p95 | < 16 ms | 12.5 (12.1 to 20.4) **fail** | 22.9 | 16.5 (12.7 to 17.5) **fail** | 18.1 |
| title edit: Event Timing entries over 16 ms | 0 | 7.0 (5.0 to 9.0) **fail** | 9.0 | 5.0 (5.0 to 9.0) **fail** | 9.0 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 4.6 (4.4 to 6.4) | 9.5 | 5.8 (5.5 to 5.9) | 11.9 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.70 (0.50 to 0.90) pass | 2.0 | 0.60 (0.50 to 0.90) pass | 1.5 |
| host update, 50-row view: React render + commit p95 | reported | 7.1 (6.8 to 7.9) | 23.7 | 8.0 (7.9 to 8.4) | 8.4 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 12.9 (12.5 to 13.2) **fail** | 51.7 | 4.2 (4.1 to 4.6) **fail** | 16.2 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 39.5 (37.8 to 42.4) | 162 | 6.3 (6.1 to 6.4) | 28.2 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 2.0 | 0.00 (0.00 to 0.00) pass | 2.0 |
| first load: longest main-thread task (trace) | reported | 23.2 (23.0 to 24.0) | 99.8 | 24.1 (23.5 to 24.3) | 96.2 |
| first load: time to first screen | reported | 6060 (4472 to 7388) | 9327 | 911 (780 to 1009) | 1420 |
| first load: time until interactive | reported | 6060 (4472 to 7388) | 9327 | 911 (780 to 1009) | 1420 |
| second load (OPFS): time to first screen | reported | 1597 (1590 to 1617) | 1830 | 631 (596 to 639) | 707 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 20.4 (20.4 to 20.7) | 26.1 | 27.4 (27.4 to 27.5) | 27.3 |
| worker JS heap (MB) | reported | 1.7 (1.7 to 1.8) | 1.7 | 1.7 (1.7 to 1.7) | 1.7 |
| worker ArrayBuffer backing store (MB) | reported | 0.30 (0.30 to 0.30) | 0.30 | 0.30 (0.30 to 0.30) | 0.30 |
| worker WebAssembly memory, the engine (MB) | reported | 358 (328 to 359) | 365 | 41.3 (41.3 to 41.4) | 37.2 |
| server-cold view switch (the team's issues not local yet) | reported | 2816 (2399 to 2930) | 2933 | 183 (176 to 204) | 222 |

Page heap, 50,000 minus 5,000 issues: -7.05 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 60.5 | 98.6 |
| view switch, preloaded p95 (ms) | 79.6 | 61.7 |
| search keystroke p95 (ms) | 58.4 | 61.7 |
| title edit p95 (ms) | 16.5 | 12.5 |
| host update, 50-row view, script p95 (ms) | 0.60 | 0.70 |
| host update, 2,500-row view, script p95 (ms) | 4.2 | 12.9 |
| page JS heap (MB) | 27.4 | 20.4 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2500 rows; 50000:4: 50-row view 58 rows, 2,500-row view 2500 rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view 2 rows, 2,500-row view 533 rows
