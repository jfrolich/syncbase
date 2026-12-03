# Chrome benchmark: rfc0004-perf

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 38.4 (34.0 to 39.8) **fail** | 58.3 | 34.1 (32.2 to 34.9) **fail** | 53.6 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 24.9 (24.6 to 31.0) pass | 41.4 | 26.6 (22.6 to 31.1) pass | 42.0 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 55.5 (46.6 to 57.6) **fail** | 68.7 | 38.2 (34.9 to 45.8) **fail** | 53.0 |
| search keystroke: key to paint p95 | < 33 ms | 52.4 (43.9 to 53.9) **fail** | 55.0 | 34.7 (32.0 to 35.8) **fail** | 37.2 |
| title edit: key to paint p95 | < 16 ms | 8.9 (8.7 to 9.6) pass | 8.7 | 8.2 (7.7 to 9.2) pass | 8.9 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 6.2 (5.5 to 6.5) | 5.5 | 6.6 (5.3 to 6.8) | 5.2 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.80 (0.70 to 0.80) pass | 14.7 | 0.80 (0.70 to 0.90) pass | n/a |
| host update, 50-row view: React render + commit p95 | reported | 3.4 (3.2 to 3.5) | 43.7 | 6.7 (6.7 to 8.2) | n/a |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 12.9 (12.6 to 13.0) **fail** | 54.0 | 3.7 (3.1 to 4.3) **fail** | n/a |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 44.0 (43.0 to 47.3) | 181 | 9.9 (8.8 to 10.1) | n/a |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 2.0 | 0.00 (0.00 to 0.00) pass | 2.0 |
| first load: longest main-thread task (trace) | reported | 22.5 (22.1 to 23.1) | 88.0 | 22.3 (21.9 to 22.4) | 87.9 |
| first load: time to first screen | reported | 692 (661 to 730) | 890 | 581 (572 to 726) | 758 |
| first load: time until interactive | reported | 692 (661 to 730) | 890 | 581 (572 to 726) | 758 |
| second load (OPFS): time to first screen | reported | 472 (445 to 479) | 600 | 451 (449 to 466) | n/a |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | n/a |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 26.8 (26.7 to 26.8) | 26.3 | 16.6 (16.6 to 16.6) | n/a |
| worker JS heap (MB) | reported | 2.0 (2.0 to 2.0) | 1.8 | 1.8 (1.8 to 1.8) | n/a |
| worker ArrayBuffer backing store (MB) | reported | 0.30 (0.30 to 0.30) | 0.30 | 0.30 (0.30 to 0.30) | n/a |
| worker WebAssembly memory, the engine (MB) | reported | 258 (258 to 258) | 242 | 35.3 (35.2 to 35.4) | n/a |
| server-cold view switch (the team's issues not local yet) | reported | 98.8 (87.7 to 102) | 482 | 55.9 (46.3 to 73.2) | 99.0 |

Page heap, 50,000 minus 5,000 issues: 10.2 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 34.1 | 38.4 |
| view switch, preloaded p95 (ms) | 26.6 | 24.9 |
| search keystroke p95 (ms) | 34.7 | 52.4 |
| title edit p95 (ms) | 8.2 | 8.9 |
| host update, 50-row view, script p95 (ms) | 0.80 | 0.80 |
| host update, 2,500-row view, script p95 (ms) | 3.7 | 12.9 |
| page JS heap (MB) | 16.6 | 26.8 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2500 rows; 50000:4: 50-row view 800 rows, 2,500-row view 2500 rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view n/a rows, 2,500-row view n/a rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues:

```text
     108  page  html received
     179  page  DOMContentLoaded (main bundle ran)
     188  worker started
     193  worker fetch src-D-xEYmJ2.js 0.5 ms 49 KB
     195  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 12.5 ms 2803 KB
     208  host  open.dirs 86.7 ms
     208  host  open 89.3 ms n=0
     295  host  open.restore 0.2 ms n=0
     298  host  bootstrap.fetch 15.5 ms n=10
     298  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 14.9 ms 3 KB
     313  host  bootstrap.ingest 3.2 ms n=10
     318  host  live.update 1.2 ms 0 KB
     321  host  live.update 4.8 ms 1 KB
     335  host  remote.answer 10.2 ms 0 KB
     335  worker fetch query 9.4 ms 2 KB
     335  host  slice.subscribe 9.7 ms n=1
     336  host  remote.answer 30.4 ms 128 KB
     336  worker fetch query 27.7 ms 176 KB
     336  host  remote.answer 38.9 ms 0 KB
     336  worker fetch query 38.6 ms 2 KB
     336  worker fetch query 49.2 ms 176 KB
     336  host  remote.answer 51.2 ms 128 KB
     336  worker fetch query 55.0 ms 2 KB
     336  host  remote.answer 55.2 ms 0 KB
     336  worker fetch query 67.1 ms 173 KB
     336  host  remote.answer 34.9 ms 0 KB
     336  host  remote.answer 68.9 ms 126 KB
     336  worker fetch query 34.6 ms 2 KB
     336  worker fetch query 100.4 ms 175 KB
     336  host  remote.answer 102.2 ms 127 KB
     336  worker fetch query 72.8 ms 2 KB
     336  host  remote.answer 73.0 ms 0 KB
     336  worker fetch query 85.5 ms 174 KB
     336  host  remote.answer 87.2 ms 127 KB
     345  host  slice.awaitRemote 94.2 ms
     367  host  live.update 1.1 ms 131 KB
     387  host  live.update 0.7 ms 130 KB
     405  host  live.update 0.7 ms 128 KB
     424  host  live.update 0.7 ms 129 KB
     439  host  live.update 0.5 ms 129 KB
     439  host  slice.fetch 739.9 ms n=16673
     439  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 587.7 ms 26126 KB
     627  host  flush 6.8 ms n=10
     661  page  first paint of the screen
    1179  host  slice.encode 38.3 ms n=16673 21313 KB
    1218  host  ingest 463.2 ms n=71 21313 KB busy 239 ms
    1218  host  slice.hydrate 463.2 ms n=16673
    1424  host  flush 342.5 ms n=9792
    1696  host  live.update 2.6 ms 0 KB
    1991  host  flush 115.9 ms n=6881
```

server-cold switch to Product Design, 50,000 issues:

```text
       5  host  slice.awaitRemote 59.2 ms
       6  host  live.update 0.5 ms 130 KB
      18  host  live.update 0.6 ms 131 KB
      32  host  live.update 0.5 ms 130 KB
      49  host  live.update 0.5 ms 129 KB
      63  host  live.update 0.4 ms 130 KB
      64  host  slice.fetch 714.7 ms n=16669
      64  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 556.2 ms 26165 KB
      72  page  first paint of the screen
     779  host  slice.encode 37.8 ms n=16669 21353 KB
     816  host  ingest 418.2 ms n=66 21353 KB busy 218 ms
     816  host  slice.hydrate 418.2 ms n=16669
    1022  host  flush 307.5 ms n=10240
    1249  host  live.update 1.2 ms 0 KB
    1545  host  flush 125.7 ms n=6429
```

server-cold switch to Cloud Platform, 50,000 issues:

```text
      22  host  slice.awaitRemote 66.8 ms
      24  host  live.update 0.9 ms 131 KB
      40  host  live.update 0.7 ms 130 KB
      55  host  live.update 0.5 ms 130 KB
      72  host  live.update 0.6 ms 130 KB
      88  host  live.update 0.6 ms 130 KB
      89  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 555.9 ms 26125 KB
      89  host  slice.fetch 701.1 ms n=16667
      99  page  first paint of the screen
     790  host  slice.encode 39.9 ms n=16667 21313 KB
     830  host  ingest 429.5 ms n=66 21313 KB busy 223 ms
     830  host  slice.hydrate 429.6 ms n=16667
    1039  host  flush 312.1 ms n=10176
    1273  host  live.update 1.2 ms 0 KB
    1570  host  flush 115.5 ms n=6491
```

second load (OPFS replica), 50,000 issues:

```text
       1  page  html received
      55  page  DOMContentLoaded (main bundle ran)
      66  worker started
      71  worker fetch src-D-xEYmJ2.js 0.9 ms 49 KB
      73  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 11.3 ms 2803 KB
      85  host  open.dirs 0.8 ms
      85  host  open 17.9 ms n=0
      85  host  open.restore 15.7 ms n=6
     103  worker fetch delta?lastSeq=126614&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
     106  host  live.update 8.2 ms 1 KB
     123  host  live.update 1.6 ms 0 KB
     125  host  live.update 6.7 ms 131 KB
     132  host  live.update 4.5 ms 130 KB
     138  host  live.update 4.9 ms 129 KB
     143  host  live.update 13.1 ms 129 KB
     157  host  live.update 5.3 ms 129 KB
     407  host  flush 2.8 ms n=0
     479  page  first paint of the screen
```

first load (empty replica), 50,000 issues, 4x CPU:

```text
     189  page  html received
     336  page  DOMContentLoaded (main bundle ran)
     375  worker started
     381  worker fetch src-D-xEYmJ2.js 0.9 ms 49 KB
     382  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 14.6 ms 2803 KB
     398  host  open.dirs 86.7 ms
     398  host  open 89.2 ms n=0
     485  host  open.restore 0.3 ms n=0
     487  host  bootstrap.fetch 3.7 ms n=10
     487  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 3.3 ms 3 KB
     491  host  bootstrap.ingest 3.1 ms n=10
     497  host  live.update 1.1 ms 0 KB
     503  host  live.update 4.7 ms 1 KB
     542  host  remote.answer 5.4 ms 0 KB
     542  worker fetch query 4.8 ms 2 KB
     542  host  slice.subscribe 4.9 ms n=1
     542  host  remote.answer 25.6 ms 128 KB
     542  worker fetch query 22.8 ms 176 KB
     542  worker fetch query 35.5 ms 2 KB
     542  worker fetch query 49.0 ms 176 KB
     542  host  remote.answer 35.7 ms 0 KB
     542  host  remote.answer 51.1 ms 128 KB
     542  worker fetch query 54.1 ms 2 KB
     542  host  remote.answer 54.3 ms 0 KB
     542  host  remote.answer 71.9 ms 126 KB
     543  worker fetch query 70.0 ms 173 KB
     543  worker fetch query 30.5 ms 2 KB
     543  worker fetch query 189.7 ms 174 KB
     543  host  remote.answer 31.0 ms 0 KB
     543  host  remote.answer 191.5 ms 127 KB
     543  worker fetch query 74.9 ms 2 KB
     543  host  remote.answer 75.1 ms 0 KB
     543  worker fetch query 91.4 ms 174 KB
     543  host  remote.answer 93.1 ms 127 KB
     547  host  slice.awaitRemote 188.1 ms
     568  host  live.update 1.0 ms 131 KB
     594  host  live.update 0.7 ms 130 KB
     615  host  live.update 0.7 ms 129 KB
     636  host  live.update 0.7 ms 129 KB
     734  host  live.update 0.6 ms 129 KB
     795  host  flush 7.0 ms n=10
     890  page  first paint of the screen
```

server-cold switch to Product Design, 50,000 issues, 4x CPU:

```text
       2  host  remote.answer 382.1 ms 127 KB
       2  worker fetch query 380.3 ms 175 KB
       2  host  slice.subscribe 380.3 ms n=1
       2  host  remote.answer 384.3 ms 0 KB
       2  worker fetch query 383.9 ms 2 KB
       2  worker fetch query 394.3 ms 176 KB
       2  host  remote.answer 396.0 ms 128 KB
       2  host  remote.answer 397.5 ms 0 KB
       2  worker fetch query 397.3 ms 2 KB
       2  worker fetch query 408.6 ms 175 KB
       2  worker fetch query 415.7 ms 2 KB
       2  host  remote.answer 410.2 ms 128 KB
       2  host  remote.answer 415.8 ms 0 KB
       2  worker fetch query 428.1 ms 175 KB
       2  worker fetch query 432.0 ms 2 KB
       2  worker fetch query 443.7 ms 174 KB
       2  host  remote.answer 429.8 ms 128 KB
       2  host  remote.answer 432.1 ms 0 KB
       2  host  remote.answer 445.3 ms 127 KB
       2  worker fetch query 447.4 ms 2 KB
       2  host  remote.answer 447.5 ms 0 KB
     382  host  slice.awaitRemote 68.0 ms
     384  host  live.update 0.6 ms 130 KB
     398  host  live.update 0.5 ms 131 KB
     413  host  live.update 0.6 ms 130 KB
     432  host  live.update 0.5 ms 130 KB
     448  host  live.update 0.5 ms 129 KB
     450  host  slice.fetch 990.5 ms n=16669
     450  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 814.6 ms 26165 KB
     482  page  first paint of the screen
    1210  host  slice.encode 37.0 ms n=16673 21318 KB
    1247  host  ingest 669.2 ms n=73 21318 KB busy 252 ms
    1247  host  slice.hydrate 669.2 ms n=16673
    1638  host  flush 632.1 ms n=9792
    1916  host  slice.encode 41.6 ms n=16669 21353 KB
    1958  host  ingest 491.3 ms n=66 21353 KB busy 236 ms
    1958  host  slice.hydrate 491.3 ms n=16669
    1982  host  live.update 3.1 ms 0 KB
    2270  host  flush 424.0 ms n=18209
    2462  host  live.update 1.2 ms 0 KB
    2694  host  flush 76.5 ms n=5341
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.1 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.1 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.1 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.0 ms n=0
    2771  host  flush 0.1 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.1 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.1 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.1 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
    2772  host  flush 0.0 ms n=0
```

server-cold switch to Cloud Platform, 50,000 issues, 4x CPU:

```text
       1  host  remote.answer 15.5 ms 128 KB
       1  worker fetch query 13.7 ms 176 KB
       1  host  slice.subscribe 13.7 ms n=1
       1  worker fetch query 16.9 ms 2 KB
       1  host  remote.answer 17.1 ms 0 KB
       1  worker fetch query 30.1 ms 175 KB
       1  host  remote.answer 31.5 ms 128 KB
       1  host  remote.answer 33.8 ms 0 KB
       1  worker fetch query 33.5 ms 2 KB
       1  worker fetch query 47.8 ms 174 KB
       1  worker fetch query 51.7 ms 2 KB
       1  host  remote.answer 49.4 ms 127 KB
       1  host  remote.answer 51.7 ms 0 KB
       1  host  remote.answer 90.2 ms 128 KB
       2  worker fetch query 88.7 ms 175 KB
       2  worker fetch query 55.7 ms 2 KB
       2  worker fetch query 70.4 ms 175 KB
       2  worker fetch query 74.5 ms 2 KB
       2  host  remote.answer 55.9 ms 0 KB
       2  host  remote.answer 72.0 ms 128 KB
       2  host  remote.answer 74.7 ms 0 KB
      15  host  slice.awaitRemote 77.8 ms
      17  host  live.update 0.6 ms 131 KB
      33  host  live.update 0.5 ms 130 KB
      51  host  live.update 0.6 ms 130 KB
      74  host  live.update 0.6 ms 130 KB
      92  host  live.update 0.7 ms 130 KB
      93  host  slice.fetch 932.3 ms n=16667
      93  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 770.9 ms 26125 KB
     127  page  first paint of the screen
    1025  host  slice.encode 35.0 ms n=16667 21313 KB
    1060  host  ingest 440.7 ms n=66 21313 KB busy 230 ms
    1060  host  slice.hydrate 440.8 ms n=16667
    1274  host  flush 326.9 ms n=10176
    1515  host  live.update 1.3 ms 0 KB
    1812  host  flush 98.6 ms n=6491
```

second load (OPFS replica), 50,000 issues, 4x CPU:

```text
       1  page  html received
     124  page  DOMContentLoaded (main bundle ran)
     169  worker started
     175  worker fetch src-D-xEYmJ2.js 1.2 ms 49 KB
     177  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 13.5 ms 2803 KB
     191  host  open.dirs 0.6 ms
     191  host  open 21.6 ms n=0
     192  host  open.restore 19.0 ms n=5
     213  worker fetch delta?lastSeq=213807&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.4 ms 0 KB
     220  host  live.update 8.6 ms 1 KB
     266  host  live.update 1.8 ms 0 KB
     268  host  live.update 6.5 ms 131 KB
     274  host  live.update 5.9 ms 130 KB
     281  host  live.update 4.5 ms 129 KB
     286  host  live.update 11.2 ms 129 KB
     298  host  live.update 5.3 ms 129 KB
     515  host  flush 0.8 ms n=0
     600  page  first paint of the screen
```

first load (empty replica), 5,000 issues:

```text
     176  page  html received
     253  page  DOMContentLoaded (main bundle ran)
     263  worker started
     269  worker fetch src-D-xEYmJ2.js 0.8 ms 49 KB
     270  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 12.1 ms 2803 KB
     283  host  open.dirs 83.0 ms
     283  host  open 85.5 ms n=0
     366  host  open.restore 0.1 ms n=0
     369  host  bootstrap.fetch 7.3 ms n=10
     369  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 6.7 ms 3 KB
     376  host  bootstrap.ingest 3.5 ms n=10
     382  host  live.update 1.1 ms 0 KB
     385  host  live.update 4.8 ms 1 KB
     399  host  remote.answer 4.7 ms 0 KB
     400  worker fetch query 3.9 ms 2 KB
     400  host  slice.subscribe 4.0 ms n=1
     400  worker fetch query 13.7 ms 176 KB
     400  host  remote.answer 16.4 ms 128 KB
     400  worker fetch query 20.0 ms 2 KB
     400  worker fetch query 26.4 ms 131 KB
     400  host  remote.answer 20.1 ms 0 KB
     400  host  remote.answer 28.1 ms 96 KB
     400  worker fetch query 29.2 ms 2 KB
     400  host  remote.answer 29.5 ms 0 KB
     400  worker fetch query 36.0 ms 173 KB
     400  host  remote.answer 38.1 ms 126 KB
     400  worker fetch query 16.5 ms 2 KB
     400  host  remote.answer 18.5 ms 0 KB
     401  worker fetch query 51.6 ms 174 KB
     401  host  remote.answer 39.1 ms 0 KB
     401  host  remote.answer 53.4 ms 127 KB
     401  worker fetch query 37.2 ms 2 KB
     401  worker fetch query 44.5 ms 174 KB
     401  host  remote.answer 46.4 ms 127 KB
     404  host  slice.awaitRemote 51.1 ms
     417  host  live.update 1.1 ms 131 KB
     428  host  live.update 0.4 ms 97 KB
     439  host  live.update 0.8 ms 128 KB
     447  host  live.update 0.6 ms 129 KB
     454  host  live.update 0.6 ms 129 KB
     455  host  slice.fetch 93.0 ms n=1673
     455  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 76.7 ms 2616 KB
     548  host  slice.encode 4.2 ms n=1673 2133 KB
     552  host  slice.hydrate 41.9 ms n=1673
     552  host  ingest 41.8 ms n=8 2133 KB busy 26 ms
     599  host  live.update 2.0 ms 0 KB
     726  page  first paint of the screen
     900  host  flush 59.2 ms n=1683
```

server-cold switch to Product Design, 5,000 issues:

```text
       4  host  live.update 0.7 ms 130 KB
       5  host  slice.awaitRemote 25.8 ms
      10  host  live.update 0.4 ms 99 KB
      16  host  live.update 0.5 ms 130 KB
      23  host  live.update 0.5 ms 129 KB
      30  host  live.update 0.5 ms 130 KB
      31  host  slice.fetch 75.1 ms n=1669
      31  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 60.6 ms 2616 KB
      55  page  first paint of the screen
     106  host  slice.encode 3.9 ms n=1669 2134 KB
     110  host  ingest 35.5 ms n=7 2134 KB busy 21 ms
     110  host  slice.hydrate 35.5 ms n=1669
     149  host  live.update 2.6 ms 0 KB
     456  host  flush 46.5 ms n=1669
```

server-cold switch to Cloud Platform, 5,000 issues:

```text
       6  host  slice.awaitRemote 40.6 ms
       9  host  live.update 0.9 ms 130 KB
      19  host  live.update 0.7 ms 119 KB
      29  host  live.update 0.7 ms 129 KB
      39  host  live.update 0.7 ms 130 KB
      46  host  live.update 0.6 ms 130 KB
      47  host  slice.fetch 76.9 ms n=1667
      47  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 61.8 ms 2611 KB
      56  page  first paint of the screen
     124  host  slice.encode 3.6 ms n=1667 2130 KB
     127  host  ingest 38.2 ms n=7 2130 KB busy 21 ms
     127  host  slice.hydrate 38.2 ms n=1667
     476  host  flush 44.9 ms n=1667
```

second load (OPFS replica), 5,000 issues:

```text
       1  page  html received
      54  page  DOMContentLoaded (main bundle ran)
      65  worker started
      70  worker fetch src-D-xEYmJ2.js 0.5 ms 49 KB
      71  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 13.7 ms 2803 KB
      86  host  open.dirs 0.6 ms
      86  host  open 7.9 ms n=0
      87  host  open.restore 6.7 ms n=8
      94  worker fetch delta?lastSeq=16084&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.8 ms 0 KB
      97  host  live.update 7.5 ms 1 KB
     115  host  live.update 5.0 ms 131 KB
     121  host  live.update 2.0 ms 97 KB
     123  host  live.update 1.9 ms 128 KB
     125  host  live.update 8.1 ms 129 KB
     134  host  live.update 2.1 ms 129 KB
     401  host  flush 3.8 ms n=0
     466  page  first paint of the screen
```

first load (empty replica), 5,000 issues, 4x CPU:

```text
      52  page  html received
     196  page  DOMContentLoaded (main bundle ran)
     238  worker started
     245  worker fetch src-D-xEYmJ2.js 0.8 ms 49 KB
     247  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 11.9 ms 2803 KB
     260  host  open.dirs 88.0 ms
     260  host  open 90.5 ms n=0
     348  host  open.restore 0.1 ms n=0
     350  host  bootstrap.fetch 2.7 ms n=10
     350  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2.3 ms 3 KB
     353  host  bootstrap.ingest 3.2 ms n=10
     359  host  live.update 1.1 ms 0 KB
     366  host  live.update 4.8 ms 1 KB
     406  host  remote.answer 4.1 ms 0 KB
     406  worker fetch query 3.4 ms 2 KB
     406  host  slice.subscribe 3.6 ms n=1
     406  worker fetch query 11.0 ms 176 KB
     406  host  remote.answer 13.5 ms 128 KB
     407  worker fetch query 16.4 ms 2 KB
     407  host  remote.answer 16.5 ms 0 KB
     407  worker fetch query 22.5 ms 132 KB
     407  host  remote.answer 24.2 ms 96 KB
     407  host  remote.answer 26.5 ms 0 KB
     407  worker fetch query 26.1 ms 2 KB
     407  worker fetch query 35.8 ms 173 KB
     407  host  remote.answer 37.7 ms 126 KB
     407  worker fetch query 13.9 ms 2 KB
     407  host  remote.answer 15.2 ms 0 KB
     407  worker fetch query 74.9 ms 175 KB
     407  host  remote.answer 38.6 ms 0 KB
     407  host  remote.answer 76.6 ms 127 KB
     407  worker fetch query 37.4 ms 2 KB
     407  worker fetch query 45.6 ms 174 KB
     407  host  remote.answer 47.5 ms 127 KB
     410  host  slice.awaitRemote 74.8 ms
     421  host  live.update 1.1 ms 131 KB
     431  host  live.update 0.5 ms 97 KB
     445  host  live.update 0.7 ms 128 KB
     455  host  live.update 0.7 ms 129 KB
     484  host  live.update 0.6 ms 130 KB
     485  host  slice.fetch 209.8 ms n=1673
     485  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 192.9 ms 2619 KB
     658  host  flush 6.9 ms n=10
     694  host  slice.encode 4.2 ms n=1673 2136 KB
     699  host  ingest 47.1 ms n=9 2136 KB busy 29 ms
     699  host  slice.hydrate 47.1 ms n=1673
     750  host  live.update 3.0 ms 0 KB
     758  page  first paint of the screen
    1047  host  flush 32.9 ms n=1673
```

server-cold switch to Product Design, 5,000 issues, 4x CPU:

```text
       2  worker fetch query 6.8 ms 175 KB
       2  host  remote.answer 8.5 ms 128 KB
       2  host  slice.subscribe 6.8 ms n=1
       2  worker fetch query 8.6 ms 2 KB
       2  host  remote.answer 9.1 ms 0 KB
       2  host  remote.answer 14.6 ms 97 KB
       2  worker fetch query 13.4 ms 133 KB
       2  worker fetch query 14.8 ms 2 KB
       2  host  remote.answer 15.1 ms 0 KB
       2  worker fetch query 21.5 ms 174 KB
       2  worker fetch query 23.2 ms 2 KB
       2  host  remote.answer 23.0 ms 128 KB
       2  host  remote.answer 23.9 ms 0 KB
       2  worker fetch query 24.6 ms 2 KB
       2  worker fetch query 39.2 ms 175 KB
       2  host  remote.answer 24.6 ms 0 KB
       2  host  remote.answer 40.8 ms 128 KB
       2  worker fetch query 30.5 ms 174 KB
       2  worker fetch query 32.2 ms 2 KB
       2  host  remote.answer 32.0 ms 127 KB
       2  host  remote.answer 33.1 ms 0 KB
       9  host  slice.awaitRemote 35.3 ms
      10  host  live.update 0.6 ms 130 KB
      17  host  live.update 0.4 ms 99 KB
      25  host  live.update 0.5 ms 130 KB
      35  host  live.update 0.5 ms 129 KB
      43  host  live.update 0.5 ms 130 KB
      44  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 61.4 ms 2616 KB
      44  host  slice.fetch 77.4 ms n=1669
      99  page  first paint of the screen
     121  host  slice.encode 4.0 ms n=1669 2134 KB
     125  host  slice.hydrate 36.7 ms n=1669
     125  host  ingest 36.6 ms n=7 2134 KB busy 21 ms
     166  host  live.update 2.0 ms 0 KB
     463  host  flush 26.0 ms n=1669
```

server-cold switch to Cloud Platform, 5,000 issues, 4x CPU:

```text
       1  host  remote.answer 9.1 ms 128 KB
       1  worker fetch query 7.2 ms 176 KB
       1  host  slice.subscribe 7.1 ms n=1
       1  worker fetch query 8.7 ms 2 KB
       1  host  remote.answer 9.7 ms 0 KB
       1  worker fetch query 15.9 ms 160 KB
       1  worker fetch query 17.6 ms 2 KB
       1  host  remote.answer 17.4 ms 117 KB
       1  host  remote.answer 18.2 ms 0 KB
       1  worker fetch query 24.3 ms 174 KB
       1  worker fetch query 25.7 ms 2 KB
       1  worker fetch query 43.3 ms 175 KB
       1  host  remote.answer 25.7 ms 127 KB
       1  host  remote.answer 26.6 ms 0 KB
       1  host  remote.answer 44.7 ms 128 KB
       1  host  remote.answer 27.1 ms 0 KB
       1  worker fetch query 26.9 ms 2 KB
       1  worker fetch query 34.3 ms 174 KB
       1  worker fetch query 36.1 ms 2 KB
       1  host  remote.answer 35.9 ms 127 KB
       1  host  remote.answer 36.8 ms 0 KB
       8  host  slice.awaitRemote 38.6 ms
      10  host  live.update 0.6 ms 130 KB
      19  host  live.update 0.5 ms 119 KB
      27  host  live.update 0.6 ms 129 KB
      37  host  live.update 0.6 ms 130 KB
      46  host  live.update 0.5 ms 130 KB
      47  host  slice.fetch 90.8 ms n=1667
      47  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 74.1 ms 2611 KB
      90  page  first paint of the screen
     137  host  slice.encode 3.9 ms n=1667 2130 KB
     141  host  ingest 40.0 ms n=7 2130 KB busy 22 ms
     141  host  slice.hydrate 40.0 ms n=1667
     482  host  flush 25.1 ms n=1667
```

Page errors and stopped sessions: `session stopped: Error: timed out waiting for __sbBench.host.length > 0`
