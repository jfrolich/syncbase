# Chrome benchmark: rfc0004-phase3b

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 36.8 (33.5 to 38.8) **fail** | 61.4 | 38.8 (33.9 to 39.5) **fail** | 56.7 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 31.7 (27.9 to 33.8) **fail** | 39.7 | 33.4 (30.1 to 37.4) **fail** | 38.5 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 62.2 (49.0 to 63.2) **fail** | 60.1 | 43.8 (40.7 to 46.8) **fail** | 57.4 |
| search keystroke: key to paint p95 | < 33 ms | 50.3 (45.6 to 51.3) **fail** | 42.2 | 34.1 (33.5 to 36.2) **fail** | 40.4 |
| title edit: key to paint p95 | < 16 ms | 8.6 (8.1 to 9.2) pass | 8.1 | 8.6 (8.3 to 8.9) pass | 8.4 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 4.0) **fail** | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 6.2 (5.8 to 6.5) | 6.3 | 7.1 (5.6 to 10.4) | 5.9 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.60 (0.60 to 0.80) pass | n/a | 0.70 (0.70 to 0.90) pass | n/a |
| host update, 50-row view: React render + commit p95 | reported | 2.9 (2.9 to 3.3) | n/a | 6.9 (6.8 to 8.1) | n/a |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 13.1 (13.1 to 13.7) **fail** | n/a | 3.5 (3.4 to 3.5) pass | n/a |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 45.5 (45.0 to 47.5) | n/a | 8.8 (8.8 to 8.9) | n/a |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 1.0 | 0.00 (0.00 to 0.00) pass | 1.0 |
| first load: longest main-thread task (trace) | reported | 23.7 (23.6 to 24.3) | 96.5 | 22.9 (22.5 to 23.7) | 97.0 |
| first load: time to first screen | reported | 6612 (5150 to 7906) | 9733 | 905 (790 to 1009) | 1380 |
| first load: time until interactive | reported | 6612 (5150 to 7906) | 9733 | 905 (790 to 1009) | 1380 |
| second load (OPFS): time to first screen | reported | 2212 (2174 to 2235) | n/a | 633 (629 to 645) | n/a |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | n/a | 0.00 (0.00 to 0.00) pass | n/a |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 27.1 (27.0 to 27.1) | n/a | 18.1 (18.0 to 18.1) | n/a |
| worker JS heap (MB) | reported | 1.8 (1.8 to 1.8) | n/a | 1.7 (1.7 to 1.7) | n/a |
| worker ArrayBuffer backing store (MB) | reported | 0.30 (0.30 to 0.30) | n/a | 0.30 (0.30 to 0.30) | n/a |
| worker WebAssembly memory, the engine (MB) | reported | 353 (352 to 373) | n/a | 54.2 (49.6 to 56.6) | n/a |
| server-cold view switch (the team's issues not local yet) | reported | 2755 (2525 to 2825) | 2949 | 169 (168 to 199) | 211 |

Page heap, 50,000 minus 5,000 issues: 9.0 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 38.8 | 36.8 |
| view switch, preloaded p95 (ms) | 33.4 | 31.7 |
| search keystroke p95 (ms) | 34.1 | 50.3 |
| title edit p95 (ms) | 8.6 | 8.6 |
| host update, 50-row view, script p95 (ms) | 0.70 | 0.60 |
| host update, 2,500-row view, script p95 (ms) | 3.5 | 13.1 |
| page JS heap (MB) | 18.1 | 27.1 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2500 rows; 50000:4: 50-row view n/a rows, 2,500-row view n/a rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view n/a rows, 2,500-row view n/a rows

Page errors and stopped sessions: `session stopped: Error: timed out waiting for __sbBench.host.length > 0`
