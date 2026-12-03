# Chrome benchmark: phone50k

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 56.5 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 39.7 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 52.9 |
| search keystroke: key to paint p95 | < 33 ms | 41.2 |
| title edit: key to paint p95 | < 16 ms | 8.9 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 6.0 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 2.5 |
| host update, 50-row view: React render + commit p95 | reported | 11.9 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 49.2 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 206 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 2.0 |
| first load: longest main-thread task (trace) | reported | 89.3 |
| first load: time to first screen | reported | 787 |
| first load: time until interactive | reported | 787 |
| second load (OPFS): time to first screen | reported | 587 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 26.7 |
| worker JS heap (MB) | reported | 1.9 |
| worker ArrayBuffer backing store (MB) | reported | 0.30 |
| worker WebAssembly memory, the engine (MB) | reported | 255 |
| server-cold view switch (the team's issues not local yet) | reported | 119 |

Rows per update view: 50000:4: 50-row view 63 rows, 2,500-row view 2500 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues, 4x CPU:

```text
      78  page  html received
     215  page  DOMContentLoaded (main bundle ran)
     255  worker started
     261  worker fetch src-D-xEYmJ2.js 0.8 ms 49 KB
     263  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 14.7 ms 2803 KB
     278  host  open.dirs 89.3 ms
     278  host  open 91.7 ms n=0
     367  host  open.restore 0.1 ms n=0
     370  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 14.7 ms 3 KB
     370  host  bootstrap.fetch 15.2 ms n=10
     385  host  bootstrap.ingest 3.2 ms n=10
     392  host  live.update 1.2 ms 0 KB
     398  host  live.update 4.9 ms 1 KB
     439  host  remote.answer 9.2 ms 0 KB
     439  worker fetch query 8.6 ms 2 KB
     439  host  slice.subscribe 8.8 ms n=1
     439  worker fetch query 26.5 ms 176 KB
     439  host  remote.answer 29.4 ms 128 KB
     440  host  remote.answer 39.7 ms 0 KB
     440  worker fetch query 39.3 ms 2 KB
     440  worker fetch query 51.5 ms 175 KB
     440  worker fetch query 57.6 ms 2 KB
     440  host  remote.answer 53.4 ms 127 KB
     440  host  remote.answer 57.8 ms 0 KB
     440  worker fetch query 70.5 ms 173 KB
     440  host  remote.answer 72.4 ms 126 KB
     440  worker fetch query 35.3 ms 2 KB
     440  host  remote.answer 35.5 ms 0 KB
     440  worker fetch query 76.5 ms 2 KB
     440  worker fetch query 106.3 ms 174 KB
     440  host  remote.answer 76.6 ms 0 KB
     440  host  remote.answer 108.1 ms 127 KB
     440  worker fetch query 90.2 ms 174 KB
     440  host  remote.answer 92.0 ms 127 KB
     448  host  slice.awaitRemote 101.1 ms
     469  host  live.update 1.1 ms 130 KB
     493  host  live.update 0.7 ms 130 KB
     512  host  live.update 0.6 ms 128 KB
     532  host  live.update 0.6 ms 129 KB
     548  host  live.update 0.5 ms 129 KB
     549  host  slice.fetch 779.0 ms n=16673
     549  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 613.0 ms 26049 KB
     689  host  flush 7.0 ms n=10
     787  page  first paint of the screen
    1328  host  slice.encode 40.3 ms n=16673 21236 KB
    1368  host  slice.hydrate 488.9 ms n=16673
    1369  host  ingest 488.7 ms n=72 21236 KB busy 249 ms
    1586  host  flush 369.5 ms n=9920
    1872  host  live.update 2.7 ms 0 KB
    2160  host  flush 99.3 ms n=6753
```

server-cold switch to Product Design, 50,000 issues, 4x CPU:

```text
       2  host  remote.answer 13.6 ms 127 KB
       2  worker fetch query 11.5 ms 174 KB
       2  host  slice.subscribe 11.4 ms n=1
       2  worker fetch query 14.1 ms 2 KB
       2  host  remote.answer 14.3 ms 0 KB
       2  worker fetch query 24.9 ms 175 KB
       2  worker fetch query 27.7 ms 2 KB
       2  worker fetch query 38.8 ms 174 KB
       2  host  remote.answer 26.5 ms 128 KB
       2  host  remote.answer 27.8 ms 0 KB
       2  host  remote.answer 40.4 ms 127 KB
       2  host  remote.answer 41.8 ms 0 KB
       2  worker fetch query 41.6 ms 2 KB
       2  worker fetch query 73.3 ms 175 KB
       2  host  remote.answer 74.9 ms 128 KB
       3  worker fetch query 44.4 ms 2 KB
       3  host  remote.answer 44.5 ms 0 KB
       3  host  remote.answer 59.2 ms 127 KB
       3  worker fetch query 57.5 ms 173 KB
       3  worker fetch query 61.1 ms 2 KB
       3  host  remote.answer 61.3 ms 0 KB
      14  host  slice.awaitRemote 64.7 ms
      16  host  live.update 0.5 ms 129 KB
      29  host  live.update 0.6 ms 130 KB
      43  host  live.update 0.5 ms 129 KB
      62  host  live.update 0.5 ms 129 KB
      78  host  live.update 0.6 ms 130 KB
      78  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 577.1 ms 26088 KB
      78  host  slice.fetch 745.4 ms n=16669
     119  page  first paint of the screen
     824  host  slice.encode 40.2 ms n=16669 21276 KB
     864  host  ingest 434.3 ms n=66 21276 KB busy 228 ms
     864  host  slice.hydrate 434.3 ms n=16669
    1075  host  flush 327.6 ms n=10176
    1313  host  live.update 1.2 ms 0 KB
    1599  host  flush 96.3 ms n=6493
```

server-cold switch to Cloud Platform, 50,000 issues, 4x CPU:

```text
       0  host  remote.answer 12.4 ms 128 KB
       0  worker fetch query 10.6 ms 176 KB
       0  host  slice.subscribe 10.7 ms n=1
       1  worker fetch query 13.0 ms 2 KB
       1  worker fetch query 21.9 ms 175 KB
       1  host  remote.answer 13.1 ms 0 KB
       1  host  remote.answer 23.4 ms 128 KB
       1  worker fetch query 25.5 ms 2 KB
       1  host  remote.answer 25.7 ms 0 KB
       1  worker fetch query 36.8 ms 174 KB
       1  worker fetch query 40.6 ms 2 KB
       1  worker fetch query 43.7 ms 2 KB
       1  worker fetch query 71.7 ms 175 KB
       1  host  remote.answer 38.4 ms 127 KB
       1  host  remote.answer 40.8 ms 0 KB
       1  host  remote.answer 43.8 ms 0 KB
       1  host  remote.answer 73.3 ms 128 KB
       1  worker fetch query 56.1 ms 175 KB
       1  host  remote.answer 57.7 ms 128 KB
       1  host  remote.answer 59.7 ms 0 KB
       1  worker fetch query 59.4 ms 2 KB
      11  host  slice.awaitRemote 63.9 ms
      13  host  live.update 0.5 ms 131 KB
      24  host  live.update 0.7 ms 130 KB
      39  host  live.update 0.7 ms 130 KB
      59  host  live.update 0.6 ms 130 KB
      74  host  live.update 0.6 ms 130 KB
      75  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 578.1 ms 26125 KB
      75  host  slice.fetch 733.1 ms n=16667
     119  page  first paint of the screen
     808  host  slice.encode 35.0 ms n=16667 21313 KB
     843  host  slice.hydrate 469.6 ms n=16667
     843  host  ingest 469.5 ms n=67 21313 KB busy 240 ms
    1073  host  flush 335.2 ms n=10176
    1327  host  live.update 1.2 ms 0 KB
    1623  host  flush 94.9 ms n=6491
```

second load (OPFS replica), 50,000 issues, 4x CPU:

```text
       1  page  html received
     121  page  DOMContentLoaded (main bundle ran)
     162  worker started
     168  worker fetch src-D-xEYmJ2.js 0.8 ms 49 KB
     169  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 14.1 ms 2803 KB
     184  host  open.dirs 0.7 ms
     184  host  open 17.2 ms n=0
     185  host  open.restore 14.9 ms n=5
     202  worker fetch delta?lastSeq=126664&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.9 ms 0 KB
     209  host  live.update 8.5 ms 1 KB
     252  host  live.update 1.8 ms 0 KB
     254  host  live.update 7.8 ms 130 KB
     262  host  live.update 4.2 ms 130 KB
     267  host  live.update 4.5 ms 128 KB
     272  host  live.update 4.8 ms 129 KB
     277  host  live.update 5.0 ms 129 KB
     503  host  flush 0.8 ms n=0
     587  page  first paint of the screen
```
