# Chrome benchmark: rfc0004-phase4

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 38.7 (34.6 to 38.9) **fail** | 61.3 | 35.1 (34.6 to 37.1) **fail** | 56.1 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 22.8 (22.5 to 24.7) pass | 39.7 | 32.6 (30.2 to 36.0) **fail** | 38.3 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 52.8 (48.5 to 62.6) **fail** | 52.5 | 38.7 (36.5 to 43.8) **fail** | 53.3 |
| search keystroke: key to paint p95 | < 33 ms | 50.3 (46.6 to 54.7) **fail** | 46.8 | 31.9 (30.3 to 40.4) **fail** | 37.6 |
| title edit: key to paint p95 | < 16 ms | 9.2 (8.6 to 10.3) pass | 7.2 | 8.8 (8.2 to 9.1) pass | 8.8 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 3.0 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 5.8 (5.8 to 6.0) | 5.3 | 6.6 (6.5 to 8.6) | 6.0 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.60 (0.60 to 0.60) pass | n/a | 0.90 (0.60 to 0.90) pass | n/a |
| host update, 50-row view: React render + commit p95 | reported | 3.0 (3.0 to 3.1) | n/a | 7.3 (6.5 to 8.6) | n/a |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 13.9 (13.7 to 14.7) **fail** | n/a | 3.9 (3.2 to 4.3) **fail** | n/a |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 48.4 (47.0 to 49.7) | n/a | 9.2 (8.8 to 10.0) | n/a |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 1.0 | 0.00 (0.00 to 0.00) pass | 2.0 |
| first load: longest main-thread task (trace) | reported | 21.4 (21.0 to 24.5) | 88.7 | 22.6 (22.4 to 22.6) | 88.9 |
| first load: time to first screen | reported | 6809 (5228 to 8129) | 10443 | 908 (763 to 1037) | 1488 |
| first load: time until interactive | reported | 6809 (5228 to 8129) | 10443 | 908 (763 to 1037) | 1488 |
| second load (OPFS): time to first screen | reported | 2219 (2189 to 2240) | n/a | 647 (623 to 650) | n/a |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | n/a | 0.00 (0.00 to 0.00) pass | n/a |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 27.0 (26.8 to 27.0) | n/a | 18.0 (17.9 to 18.1) | n/a |
| worker JS heap (MB) | reported | 1.8 (1.8 to 1.8) | n/a | 1.6 (1.6 to 1.6) | n/a |
| worker ArrayBuffer backing store (MB) | reported | 0.29 (0.29 to 0.29) | n/a | 0.29 (0.29 to 0.29) | n/a |
| worker WebAssembly memory, the engine (MB) | reported | 353 (353 to 361) | n/a | 51.0 (49.5 to 56.8) | n/a |
| server-cold view switch (the team's issues not local yet) | reported | 2769 (2592 to 2887) | 2956 | 202 (171 to 205) | 210 |

Page heap, 50,000 minus 5,000 issues: 8.9 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 35.1 | 38.7 |
| view switch, preloaded p95 (ms) | 32.6 | 22.8 |
| search keystroke p95 (ms) | 31.9 | 50.3 |
| title edit p95 (ms) | 8.8 | 9.2 |
| host update, 50-row view, script p95 (ms) | 0.90 | 0.60 |
| host update, 2,500-row view, script p95 (ms) | 3.9 | 13.9 |
| page JS heap (MB) | 18.0 | 27.0 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2500 rows; 50000:4: 50-row view n/a rows, 2,500-row view n/a rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view n/a rows, 2,500-row view n/a rows

Page errors and stopped sessions: `session stopped: Error: timed out waiting for __sbBench.host.length > 0`
