# Chrome benchmark: phone5k

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 55.7 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 42.4 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 57.2 |
| search keystroke: key to paint p95 | < 33 ms | 54.3 |
| title edit: key to paint p95 | < 16 ms | 9.2 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 5.1 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 1.0 |
| host update, 50-row view: React render + commit p95 | reported | 7.9 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 14.2 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 34.2 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 2.0 |
| first load: longest main-thread task (trace) | reported | 88.3 |
| first load: time to first screen | reported | 742 |
| first load: time until interactive | reported | 742 |
| second load (OPFS): time to first screen | reported | 600 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 16.4 |
| worker JS heap (MB) | reported | 1.8 |
| worker ArrayBuffer backing store (MB) | reported | 0.30 |
| worker WebAssembly memory, the engine (MB) | reported | 35.1 |
| server-cold view switch (the team's issues not local yet) | reported | 111 |

Rows per update view: 5000:4: 50-row view 7 rows, 2,500-row view 506 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 5,000 issues, 4x CPU:

```text
      48  page  html received
     188  page  DOMContentLoaded (main bundle ran)
     230  worker started
     235  worker fetch src-D-xEYmJ2.js 0.8 ms 49 KB
     237  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 14.4 ms 2803 KB
     252  host  open.dirs 81.2 ms
     252  host  open 83.8 ms n=0
     333  host  open.restore 0.2 ms n=0
     336  host  bootstrap.fetch 7.5 ms n=10
     336  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 7.0 ms 3 KB
     344  host  bootstrap.ingest 3.5 ms n=10
     350  host  live.update 1.1 ms 0 KB
     356  host  live.update 5.0 ms 1 KB
     397  worker fetch query 4.0 ms 2 KB
     397  host  remote.answer 4.4 ms 0 KB
     398  host  slice.subscribe 4.0 ms n=1
     398  worker fetch query 12.6 ms 176 KB
     398  host  remote.answer 15.1 ms 128 KB
     398  worker fetch query 17.9 ms 2 KB
     398  host  remote.answer 18.0 ms 0 KB
     398  worker fetch query 24.8 ms 131 KB
     398  worker fetch query 29.6 ms 2 KB
     398  host  remote.answer 26.5 ms 96 KB
     398  host  remote.answer 29.8 ms 0 KB
     398  worker fetch query 14.9 ms 2 KB
     398  worker fetch query 37.7 ms 172 KB
     398  host  remote.answer 17.0 ms 0 KB
     398  host  remote.answer 39.7 ms 125 KB
     398  worker fetch query 39.4 ms 2 KB
     398  worker fetch query 54.5 ms 174 KB
     398  host  remote.answer 40.8 ms 0 KB
     398  host  remote.answer 56.2 ms 126 KB
     398  host  remote.answer 49.2 ms 126 KB
     398  worker fetch query 47.2 ms 173 KB
     402  host  slice.awaitRemote 54.0 ms
     414  host  live.update 1.1 ms 130 KB
     425  host  live.update 0.5 ms 97 KB
     438  host  live.update 0.7 ms 128 KB
     448  host  live.update 0.6 ms 128 KB
     455  host  live.update 0.6 ms 129 KB
     456  host  slice.fetch 98.7 ms n=1673
     456  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 82.0 ms 2608 KB
     554  host  slice.encode 4.3 ms n=1673 2125 KB
     559  host  slice.hydrate 42.6 ms n=1673
     559  host  ingest 42.5 ms n=8 2125 KB busy 27 ms
     606  host  live.update 2.6 ms 0 KB
     742  page  first paint of the screen
     905  host  flush 36.5 ms n=1683
```

server-cold switch to Product Design, 5,000 issues, 4x CPU:

```text
       1  host  remote.answer 8.6 ms 128 KB
       1  worker fetch query 6.7 ms 175 KB
       2  host  slice.subscribe 13.6 ms n=1
       2  worker fetch query 14.5 ms 2 KB
       2  host  remote.answer 15.8 ms 0 KB
       2  worker fetch query 18.7 ms 133 KB
       2  worker fetch query 19.6 ms 2 KB
       2  host  remote.answer 19.9 ms 97 KB
       2  host  remote.answer 20.5 ms 0 KB
       2  worker fetch query 25.8 ms 174 KB
       2  host  remote.answer 27.4 ms 128 KB
       2  host  remote.answer 28.5 ms 0 KB
       2  worker fetch query 13.1 ms 175 KB
       2  worker fetch query 26.7 ms 2 KB
       2  worker fetch query 27.7 ms 2 KB
       2  worker fetch query 33.6 ms 174 KB
       2  host  remote.answer 14.7 ms 128 KB
       2  host  remote.answer 28.5 ms 0 KB
       2  host  remote.answer 35.1 ms 127 KB
       2  worker fetch query 34.5 ms 2 KB
       2  host  remote.answer 35.9 ms 0 KB
      10  host  live.update 0.6 ms 130 KB
      15  host  slice.awaitRemote 22.9 ms
      17  host  live.update 0.5 ms 130 KB
      22  host  live.update 0.4 ms 99 KB
      29  host  live.update 0.5 ms 130 KB
      37  host  live.update 0.6 ms 129 KB
      38  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 75.4 ms 2616 KB
      38  host  slice.fetch 91.1 ms n=1669
     111  page  first paint of the screen
     129  host  slice.encode 4.0 ms n=1669 2134 KB
     133  host  ingest 37.8 ms n=7 2134 KB busy 22 ms
     133  host  slice.hydrate 37.8 ms n=1669
     175  host  live.update 2.8 ms 0 KB
     475  host  flush 25.8 ms n=1669
```

server-cold switch to Cloud Platform, 5,000 issues, 4x CPU:

```text
       1  host  remote.answer 8.1 ms 128 KB
       1  worker fetch query 6.3 ms 175 KB
       1  host  slice.subscribe 6.4 ms n=1
       1  worker fetch query 7.2 ms 2 KB
       1  host  remote.answer 8.8 ms 0 KB
       1  worker fetch query 12.1 ms 159 KB
       1  worker fetch query 12.9 ms 2 KB
       1  host  remote.answer 13.5 ms 116 KB
       1  host  remote.answer 14.3 ms 0 KB
       2  worker fetch query 17.9 ms 173 KB
       2  worker fetch query 18.8 ms 2 KB
       2  worker fetch query 19.9 ms 2 KB
       2  worker fetch query 33.4 ms 175 KB
       2  host  remote.answer 19.4 ms 126 KB
       2  host  remote.answer 20.3 ms 0 KB
       2  host  remote.answer 20.4 ms 0 KB
       2  host  remote.answer 34.9 ms 127 KB
       2  worker fetch query 26.6 ms 174 KB
       2  worker fetch query 27.7 ms 2 KB
       2  host  remote.answer 28.1 ms 127 KB
       2  host  remote.answer 29.0 ms 0 KB
       8  host  slice.awaitRemote 29.6 ms
       9  host  live.update 0.5 ms 130 KB
      15  host  live.update 0.5 ms 118 KB
      21  host  live.update 0.5 ms 129 KB
      30  host  live.update 0.6 ms 129 KB
      37  host  live.update 0.5 ms 130 KB
      37  host  slice.fetch 87.0 ms n=1667
      37  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 69.9 ms 2603 KB
      93  page  first paint of the screen
     124  host  slice.encode 4.0 ms n=1667 2122 KB
     128  host  slice.hydrate 39.8 ms n=1667
     128  host  ingest 39.7 ms n=7 2122 KB busy 21 ms
     473  host  flush 25.1 ms n=1667
```

second load (OPFS replica), 5,000 issues, 4x CPU:

```text
       1  page  html received
     121  page  DOMContentLoaded (main bundle ran)
     162  worker started
     168  worker fetch src-D-xEYmJ2.js 0.9 ms 49 KB
     170  worker fetch syncbase_wasm_bg-RnIReyzF.wasm 14.7 ms 2803 KB
     186  host  open.dirs 0.7 ms
     186  host  open 8.4 ms n=0
     186  host  open.restore 7.1 ms n=8
     194  worker fetch delta?lastSeq=16164&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
     202  host  live.update 7.9 ms 1 KB
     247  host  live.update 5.3 ms 130 KB
     252  host  live.update 2.0 ms 97 KB
     255  host  live.update 1.8 ms 128 KB
     257  host  live.update 1.6 ms 129 KB
     258  host  live.update 1.4 ms 128 KB
     494  host  flush 0.9 ms n=0
     600  page  first paint of the screen
```
