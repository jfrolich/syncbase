# Chrome benchmark: head-frame

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/.opensession-session-scratch/bks-b40d57e4-80fe-79da-a94f-3d240481ce93/head`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (1 run) | 5,000 issues (1 run) |
| --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 32.7 pass | 39.6 **fail** |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 22.9 pass | 33.6 **fail** |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 53.4 **fail** | 36.3 **fail** |
| search keystroke: key to paint p95 | < 33 ms | 46.0 **fail** | 37.3 **fail** |
| title edit: key to paint p95 | < 16 ms | 7.9 pass | 9.0 pass |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 pass | 0.00 pass |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 pass | 0.00 pass |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 pass | 0.00 pass |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 6.7 | 6.6 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.80 pass | 0.60 pass |
| host update, 50-row view: React render + commit p95 | reported | 3.0 | 6.4 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 17.8 **fail** | 4.7 **fail** |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 6.0 | 3.7 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 pass | 0.00 pass |
| first load: longest main-thread task (trace) | reported | 22.1 | 21.8 |
| first load: time to first screen | reported | 589 | 617 |
| first load: time until interactive | reported | 589 | 617 |
| second load (OPFS): time to first screen | reported | 468 | 461 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 pass | 0.00 pass |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 pass | 0.00 pass |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 26.2 | 16.4 |
| worker JS heap (MB) | reported | 2.0 | 1.8 |
| worker ArrayBuffer backing store (MB) | reported | 0.30 | 0.30 |
| worker WebAssembly memory, the engine (MB) | reported | 259 | 35.7 |
| slice fetches during the cold switches | 0 | 0.00 | 0.00 |
| worker WebAssembly growth over the cold switches (MB) | 8 at most | 0.00 | 3.0 |
| server-cold view switch (the team's issues not local yet) | reported | 82.6 | 56.0 |

Page heap, 50,000 minus 5,000 issues: 9.8 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 39.6 | 32.7 |
| view switch, preloaded p95 (ms) | 33.6 | 22.9 |
| search keystroke p95 (ms) | 37.3 | 46.0 |
| title edit p95 (ms) | 9.0 | 7.9 |
| host update, 50-row view, script p95 (ms) | 0.60 | 0.80 |
| host update, 2,500-row view, script p95 (ms) | 4.7 | 17.8 |
| page JS heap (MB) | 16.4 | 26.2 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2500 rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues:

```text
      27  page  html received
      94  page  DOMContentLoaded (main bundle ran)
     109  worker started
     115  worker fetch src-CB_HfbUG.js 0.9 ms 49 KB
     116  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 12.6 ms 2813 KB
     130  host  open.dirs 85.9 ms
     130  host  open 88.6 ms n=0
     215  host  open.restore 0.3 ms n=0
     218  host  bootstrap.fetch 14.4 ms n=10
     219  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 13.7 ms 3 KB
     233  host  bootstrap.ingest 3.5 ms n=10
     239  host  live.update 1.2 ms 0 KB
     242  host  live.update 5.0 ms 1 KB
     257  host  remote.answer 9.2 ms 0 KB
     257  worker fetch query 8.6 ms 2 KB
     257  host  slice.subscribe 8.7 ms n=1
     257  host  remote.answer 31.7 ms 127 KB
     257  worker fetch query 29.0 ms 175 KB
     257  worker fetch query 40.7 ms 2 KB
     257  host  remote.answer 40.9 ms 0 KB
     257  worker fetch query 52.9 ms 175 KB
     257  host  remote.answer 54.9 ms 127 KB
     257  worker fetch query 58.7 ms 2 KB
     257  host  remote.answer 58.9 ms 0 KB
     258  worker fetch query 36.8 ms 2 KB
     258  worker fetch query 71.1 ms 172 KB
     258  host  remote.answer 37.1 ms 0 KB
     258  host  remote.answer 73.0 ms 125 KB
     258  worker fetch query 105.6 ms 174 KB
     258  host  remote.answer 107.4 ms 126 KB
     258  worker fetch query 77.2 ms 2 KB
     258  worker fetch query 90.2 ms 173 KB
     258  host  remote.answer 77.4 ms 0 KB
     258  host  remote.answer 92.0 ms 126 KB
     266  host  slice.awaitRemote 100.3 ms
     289  host  live.update 1.1 ms 130 KB
     312  host  live.update 0.8 ms 129 KB
     331  host  live.update 0.7 ms 128 KB
     350  host  live.update 0.6 ms 129 KB
     365  host  live.update 0.6 ms 129 KB
     366  host  slice.fetch 736.8 ms n=16673
     366  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 583.7 ms 25972 KB
     547  host  flush 6.8 ms n=10
     589  page  first paint of the screen
    1103  host  slice.encode 39.6 ms n=16673 21159 KB
    1142  host  slice.hydrate 463.5 ms n=16673
    1143  host  ingest 463.3 ms n=70 21159 KB busy 240 ms
    1354  host  flush 344.6 ms n=10048
    1621  host  live.update 2.6 ms 0 KB
    1916  host  flush 118.7 ms n=6625
```

server-cold switch to Product Design, 50,000 issues:

```text
      10  host  live.update 0.5 ms 131 KB
      25  host  live.update 0.5 ms 130 KB
      43  host  live.update 0.5 ms 129 KB
      57  host  live.update 0.5 ms 130 KB
      58  host  slice.fetch 727.7 ms n=16669
      58  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 568.2 ms 26165 KB
      70  page  first paint of the screen
     785  host  slice.encode 37.5 ms n=16669 21353 KB
     823  host  ingest 416.0 ms n=66 21353 KB busy 217 ms
     823  host  slice.hydrate 416.0 ms n=16669
    1024  host  flush 313.4 ms n=10240
    1253  host  live.update 1.1 ms 0 KB
    1549  host  flush 116.4 ms n=6429
```

server-cold switch to Cloud Platform, 50,000 issues:

```text
       2  host  slice.awaitRemote 68.3 ms
       5  host  live.update 0.8 ms 131 KB
      21  host  live.update 0.7 ms 130 KB
      36  host  live.update 0.5 ms 130 KB
      55  host  live.update 0.6 ms 130 KB
      70  host  live.update 0.6 ms 130 KB
      70  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 560.6 ms 26125 KB
      70  host  slice.fetch 711.4 ms n=16667
      83  page  first paint of the screen
     782  host  slice.encode 34.1 ms n=16667 21313 KB
     816  host  ingest 446.4 ms n=66 21313 KB busy 229 ms
     816  host  slice.hydrate 446.4 ms n=16667
    1036  host  flush 319.8 ms n=10176
    1276  host  live.update 1.3 ms 0 KB
    1570  host  flush 124.5 ms n=6491
```

second load (OPFS replica), 50,000 issues:

```text
       1  page  html received
      52  page  DOMContentLoaded (main bundle ran)
      61  worker started
      69  worker fetch src-CB_HfbUG.js 1.3 ms 49 KB
      71  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 14.6 ms 2813 KB
      87  host  open.dirs 0.7 ms
      87  host  open 18.1 ms n=0
      87  host  open.restore 15.5 ms n=6
     105  worker fetch delta?lastSeq=126614&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
     108  host  live.update 7.9 ms 1 KB
     125  host  live.update 1.7 ms 0 KB
     127  host  live.update 6.7 ms 130 KB
     134  host  live.update 4.5 ms 129 KB
     139  host  live.update 4.7 ms 128 KB
     145  host  live.update 13.7 ms 129 KB
     159  host  live.update 5.5 ms 129 KB
     409  host  flush 2.3 ms n=0
     468  page  first paint of the screen
```

first load (empty replica), 5,000 issues:

```text
      28  page  html received
     142  page  DOMContentLoaded (main bundle ran)
     156  worker started
     161  worker fetch src-CB_HfbUG.js 1.1 ms 49 KB
     163  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 12.7 ms 2813 KB
     177  host  open.dirs 78.4 ms
     177  host  open 80.9 ms n=0
     255  host  open.restore 0.1 ms n=0
     258  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 6.7 ms 3 KB
     258  host  bootstrap.fetch 7.1 ms n=10
     265  host  bootstrap.ingest 3.1 ms n=10
     270  host  live.update 1.1 ms 0 KB
     273  host  live.update 4.5 ms 1 KB
     288  host  remote.answer 4.7 ms 0 KB
     288  worker fetch query 4.0 ms 2 KB
     288  host  slice.subscribe 4.2 ms n=1
     289  worker fetch query 14.1 ms 176 KB
     289  host  remote.answer 16.7 ms 128 KB
     289  host  remote.answer 21.0 ms 0 KB
     289  worker fetch query 20.7 ms 2 KB
     289  worker fetch query 27.0 ms 131 KB
     289  worker fetch query 30.3 ms 2 KB
     289  host  remote.answer 28.6 ms 96 KB
     289  host  remote.answer 30.5 ms 0 KB
     289  worker fetch query 37.3 ms 173 KB
     289  host  remote.answer 39.3 ms 126 KB
     289  worker fetch query 17.2 ms 2 KB
     289  worker fetch query 53.4 ms 174 KB
     289  host  remote.answer 18.7 ms 0 KB
     289  host  remote.answer 55.1 ms 127 KB
     289  worker fetch query 38.5 ms 2 KB
     289  worker fetch query 46.2 ms 174 KB
     289  host  remote.answer 40.3 ms 0 KB
     289  host  remote.answer 48.2 ms 127 KB
     292  host  slice.awaitRemote 52.7 ms
     306  host  live.update 1.0 ms 131 KB
     318  host  live.update 0.6 ms 97 KB
     328  host  live.update 0.7 ms 128 KB
     337  host  live.update 0.6 ms 129 KB
     344  host  live.update 0.6 ms 129 KB
     345  host  slice.fetch 92.1 ms n=1673
     345  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 76.4 ms 2616 KB
     437  host  slice.encode 4.0 ms n=1673 2133 KB
     441  host  slice.hydrate 45.5 ms n=1673
     442  host  ingest 45.4 ms n=9 2133 KB busy 26 ms
     617  page  first paint of the screen
     798  host  flush 62.5 ms n=1683
```

server-cold switch to Product Design, 5,000 issues:

```text
       0  host  live.update 0.5 ms 130 KB
       8  host  live.update 0.4 ms 99 KB
      14  host  live.update 0.5 ms 130 KB
      20  host  live.update 0.5 ms 129 KB
      28  host  live.update 0.5 ms 130 KB
      29  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 59.0 ms 2616 KB
      29  host  slice.fetch 73.5 ms n=1669
      38  page  first paint of the screen
     102  host  slice.encode 3.7 ms n=1669 2134 KB
     106  host  ingest 36.8 ms n=7 2134 KB busy 20 ms
     106  host  slice.hydrate 36.8 ms n=1669
     451  host  flush 70.5 ms n=1669
```

server-cold switch to Cloud Platform, 5,000 issues:

```text
       7  host  slice.awaitRemote 40.7 ms
      10  host  live.update 0.9 ms 130 KB
      19  host  live.update 0.8 ms 119 KB
      29  host  live.update 0.7 ms 129 KB
      39  host  live.update 0.5 ms 130 KB
      47  host  live.update 0.5 ms 130 KB
      47  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 61.1 ms 2611 KB
      47  host  slice.fetch 76.0 ms n=1667
      56  page  first paint of the screen
     123  host  slice.encode 3.6 ms n=1667 2130 KB
     127  host  ingest 35.6 ms n=7 2130 KB busy 20 ms
     127  host  slice.hydrate 35.7 ms n=1667
     473  host  flush 47.5 ms n=1667
```

second load (OPFS replica), 5,000 issues:

```text
       1  page  html received
      53  page  DOMContentLoaded (main bundle ran)
      63  worker started
      68  worker fetch src-CB_HfbUG.js 0.4 ms 49 KB
      69  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 12.2 ms 2813 KB
      83  host  open.dirs 0.7 ms
      83  host  open 8.8 ms n=0
      83  host  open.restore 6.6 ms n=8
      92  worker fetch delta?lastSeq=16084&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
      95  host  live.update 7.2 ms 1 KB
     112  host  live.update 4.9 ms 131 KB
     118  host  live.update 1.9 ms 97 KB
     120  host  live.update 2.1 ms 128 KB
     122  host  live.update 8.3 ms 129 KB
     130  host  live.update 1.6 ms 129 KB
     395  host  flush 2.1 ms n=0
     461  page  first paint of the screen
```
