# Chrome benchmark: rfc0004-rest

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 39.3 (35.6 to 43.9) **fail** | 55.7 | 38.6 (34.4 to 41.1) **fail** | 57.0 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 33.6 (32.9 to 34.7) **fail** | 38.2 | 27.3 (26.1 to 31.5) pass | 43.6 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 47.1 (45.0 to 50.3) **fail** | 61.1 | 42.5 (40.4 to 45.0) **fail** | 53.5 |
| search keystroke: key to paint p95 | < 33 ms | 48.5 (48.3 to 54.1) **fail** | 45.2 | 32.7 (29.6 to 38.7) **fail** | 38.7 |
| title edit: key to paint p95 | < 16 ms | 8.7 (8.1 to 9.6) pass | 8.8 | 8.3 (6.8 to 24.9) **fail** | 7.9 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 4.0 (0.00 to 4.0) **fail** | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 6.6 (6.0 to 12.2) | 6.5 | 6.6 (6.3 to 7.5) | 7.1 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.60 (0.60 to 0.60) pass | 2.2 | 0.80 (0.70 to 0.90) pass | 1.1 |
| host update, 50-row view: React render + commit p95 | reported | 3.3 (3.2 to 3.3) | 11.1 | 7.5 (6.8 to 8.5) | 7.2 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 16.5 (15.7 to 17.0) **fail** | 58.4 | 3.7 (3.6 to 3.9) pass | 13.0 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 6.0 (5.8 to 8.6) | 28.3 | 3.5 (3.4 to 3.9) | 14.5 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 2.0 | 0.00 (0.00 to 0.00) pass | 1.0 |
| first load: longest main-thread task (trace) | reported | 23.1 (21.1 to 23.5) | 88.1 | 22.3 (20.8 to 22.5) | 88.5 |
| first load: time to first screen | reported | 714 (555 to 725) | 857 | 588 (579 to 669) | 750 |
| first load: time until interactive | reported | 714 (555 to 725) | 857 | 588 (579 to 669) | 750 |
| second load (OPFS): time to first screen | reported | 476 (474 to 477) | 630 | 466 (453 to 469) | 599 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 26.3 (26.0 to 26.3) | 25.8 | 16.5 (16.5 to 16.5) | 16.4 |
| worker JS heap (MB) | reported | 2.0 (1.9 to 2.0) | 1.8 | 1.8 (1.8 to 1.8) | 1.8 |
| worker ArrayBuffer backing store (MB) | reported | 0.30 (0.30 to 0.30) | 0.30 | 0.30 (0.30 to 0.30) | 0.30 |
| worker WebAssembly memory, the engine (MB) | reported | 259 (258 to 260) | 260 | 35.7 (35.2 to 36.5) | 44.0 |
| slice fetches during the cold switches | 0 | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| worker WebAssembly growth over the cold switches (MB) | 8 at most | 0.00 (0.00 to 0.00) | 0.00 | 3.4 (2.8 to 4.1) | 0.00 |
| server-cold view switch (the team's issues not local yet) | reported | 90.8 (89.6 to 100) | 128 | 56.6 (55.5 to 68.2) | 111 |

Page heap, 50,000 minus 5,000 issues: 9.8 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 38.6 | 39.3 |
| view switch, preloaded p95 (ms) | 27.3 | 33.6 |
| search keystroke p95 (ms) | 32.7 | 48.5 |
| title edit p95 (ms) | 8.3 | 8.7 |
| host update, 50-row view, script p95 (ms) | 0.80 | 0.60 |
| host update, 2,500-row view, script p95 (ms) | 3.7 | 16.5 |
| page JS heap (MB) | 16.5 | 26.3 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2500 rows; 50000:4: 50-row view 58 rows, 2,500-row view 2500 rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view 2 rows, 2,500-row view 533 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues:

```text
       4  page  html received
      69  page  DOMContentLoaded (main bundle ran)
      79  worker started
      85  worker fetch src-CB_HfbUG.js 0.9 ms 49 KB
      87  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 17.5 ms 2813 KB
     105  host  open.dirs 77.4 ms
     105  host  open 80.4 ms n=0
     182  host  open.restore 0.2 ms n=0
     186  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 14.2 ms 3 KB
     186  host  bootstrap.fetch 14.6 ms n=10
     200  host  bootstrap.ingest 3.6 ms n=10
     210  host  live.update 1.1 ms 0 KB
     213  host  live.update 4.7 ms 1 KB
     227  host  remote.answer 10.2 ms 0 KB
     228  worker fetch query 9.5 ms 2 KB
     228  host  slice.subscribe 9.7 ms n=1
     228  host  remote.answer 30.5 ms 128 KB
     228  worker fetch query 27.6 ms 176 KB
     228  worker fetch query 39.4 ms 2 KB
     228  worker fetch query 51.4 ms 175 KB
     228  host  remote.answer 39.6 ms 0 KB
     228  host  remote.answer 53.5 ms 127 KB
     228  worker fetch query 57.5 ms 2 KB
     228  host  remote.answer 57.8 ms 0 KB
     228  worker fetch query 69.6 ms 173 KB
     228  host  remote.answer 71.4 ms 126 KB
     228  worker fetch query 35.6 ms 2 KB
     228  host  remote.answer 35.9 ms 0 KB
     229  worker fetch query 75.0 ms 2 KB
     229  worker fetch query 104.3 ms 174 KB
     229  host  remote.answer 75.2 ms 0 KB
     229  host  remote.answer 106.2 ms 127 KB
     229  worker fetch query 88.0 ms 174 KB
     229  host  remote.answer 89.8 ms 127 KB
     237  host  slice.awaitRemote 98.5 ms
     259  host  live.update 1.2 ms 130 KB
     282  host  live.update 0.8 ms 130 KB
     300  host  live.update 0.6 ms 128 KB
     319  host  live.update 0.6 ms 129 KB
     335  host  live.update 0.7 ms 129 KB
     336  host  slice.fetch 747.0 ms n=16673
     336  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 586.9 ms 26049 KB
     515  host  flush 7.0 ms n=10
     555  page  first paint of the screen
    1083  host  slice.encode 40.7 ms n=16673 21236 KB
    1124  host  slice.hydrate 463.8 ms n=16673
    1124  host  ingest 463.6 ms n=70 21236 KB busy 241 ms
    1336  host  flush 341.6 ms n=10048
    1603  host  live.update 2.7 ms 0 KB
    1889  host  flush 137.9 ms n=6625
```

server-cold switch to Product Design, 50,000 issues:

```text
       5  host  slice.awaitRemote 59.6 ms
       6  host  live.update 0.5 ms 129 KB
      18  host  live.update 0.5 ms 130 KB
      32  host  live.update 0.5 ms 130 KB
      50  host  live.update 0.5 ms 129 KB
      64  host  live.update 0.5 ms 130 KB
      64  host  slice.fetch 713.1 ms n=16669
      64  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 558.6 ms 26088 KB
      73  page  first paint of the screen
     777  host  slice.encode 34.0 ms n=16669 21276 KB
     811  host  ingest 408.9 ms n=65 21276 KB busy 216 ms
     811  host  slice.hydrate 409.0 ms n=16669
    1014  host  flush 320.7 ms n=10240
    1235  host  live.update 1.2 ms 0 KB
    1531  host  flush 128.2 ms n=6429
```

server-cold switch to Cloud Platform, 50,000 issues:

```text
      15  host  slice.awaitRemote 67.9 ms
      18  host  live.update 0.9 ms 130 KB
      34  host  live.update 0.8 ms 129 KB
      49  host  live.update 0.5 ms 128 KB
      67  host  live.update 0.6 ms 129 KB
      82  host  live.update 0.5 ms 129 KB
      83  host  slice.fetch 702.9 ms n=16667
      83  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 552.9 ms 25971 KB
      91  page  first paint of the screen
     786  host  slice.encode 42.3 ms n=16667 21159 KB
     828  host  ingest 457.6 ms n=68 21159 KB busy 233 ms
     828  host  slice.hydrate 457.6 ms n=16667
    1043  host  flush 321.1 ms n=9600
    1300  host  live.update 1.2 ms 0 KB
    1588  host  flush 118.0 ms n=7067
```

second load (OPFS replica), 50,000 issues:

```text
       1  page  html received
      55  page  DOMContentLoaded (main bundle ran)
      65  worker started
      70  worker fetch src-CB_HfbUG.js 0.5 ms 49 KB
      72  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 14.1 ms 2813 KB
      86  host  open.dirs 0.9 ms
      86  host  open 17.3 ms n=0
      87  host  open.restore 14.8 ms n=6
     104  worker fetch delta?lastSeq=126614&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.8 ms 0 KB
     107  host  live.update 8.3 ms 1 KB
     125  host  live.update 1.7 ms 0 KB
     127  host  live.update 6.9 ms 130 KB
     134  host  live.update 4.4 ms 130 KB
     139  host  live.update 4.8 ms 128 KB
     145  host  live.update 13.2 ms 129 KB
     158  host  live.update 5.3 ms 129 KB
     408  host  flush 2.5 ms n=0
     476  page  first paint of the screen
```

first load (empty replica), 50,000 issues, 4x CPU:

```text
     156  page  html received
     300  page  DOMContentLoaded (main bundle ran)
     339  worker started
     346  worker fetch src-CB_HfbUG.js 0.4 ms 49 KB
     347  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 11.3 ms 2813 KB
     359  host  open.dirs 88.2 ms
     359  host  open 90.6 ms n=0
     447  host  open.restore 0.2 ms n=0
     450  host  bootstrap.fetch 3.6 ms n=10
     450  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 3.0 ms 3 KB
     454  host  bootstrap.ingest 3.2 ms n=10
     460  host  live.update 1.2 ms 0 KB
     466  host  live.update 5.0 ms 1 KB
     506  host  remote.answer 5.5 ms 0 KB
     506  worker fetch query 5.0 ms 2 KB
     506  host  slice.subscribe 5.0 ms n=1
     507  worker fetch query 23.7 ms 176 KB
     507  worker fetch query 36.6 ms 2 KB
     507  host  remote.answer 26.3 ms 128 KB
     507  host  remote.answer 36.8 ms 0 KB
     507  worker fetch query 50.0 ms 175 KB
     507  host  remote.answer 52.0 ms 127 KB
     507  worker fetch query 55.1 ms 2 KB
     507  host  remote.answer 55.3 ms 0 KB
     507  worker fetch query 32.3 ms 2 KB
     507  worker fetch query 71.2 ms 173 KB
     507  host  remote.answer 32.5 ms 0 KB
     507  host  remote.answer 73.0 ms 126 KB
     507  worker fetch query 189.9 ms 174 KB
     507  host  remote.answer 191.6 ms 127 KB
     507  worker fetch query 76.1 ms 2 KB
     507  host  remote.answer 76.2 ms 0 KB
     507  worker fetch query 92.7 ms 174 KB
     507  host  remote.answer 94.4 ms 127 KB
     511  host  slice.awaitRemote 188.2 ms
     534  host  live.update 1.1 ms 130 KB
     559  host  live.update 0.7 ms 130 KB
     580  host  live.update 0.7 ms 128 KB
     602  host  live.update 0.6 ms 129 KB
     699  host  live.update 0.6 ms 129 KB
     700  host  slice.fetch 2809.5 ms n=16673
     700  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2645.3 ms 26054 KB
     758  host  flush 6.7 ms n=10
     857  page  first paint of the screen
    3509  host  slice.encode 40.3 ms n=16673 21241 KB
    3549  host  slice.hydrate 481.2 ms n=16673
    3550  host  ingest 481.1 ms n=72 21241 KB busy 247 ms
    3764  host  flush 357.1 ms n=9920
```

server-cold switch to Product Design, 50,000 issues, 4x CPU:

```text
       1  worker fetch query 13.4 ms 174 KB
       1  host  remote.answer 15.1 ms 127 KB
       2  host  slice.subscribe 13.3 ms n=1
       2  host  remote.answer 18.5 ms 0 KB
       2  worker fetch query 18.2 ms 2 KB
       2  worker fetch query 29.0 ms 175 KB
       2  worker fetch query 32.3 ms 2 KB
       2  host  remote.answer 30.6 ms 128 KB
       2  host  remote.answer 32.4 ms 0 KB
       2  worker fetch query 45.2 ms 174 KB
       2  worker fetch query 49.1 ms 2 KB
       2  host  remote.answer 46.7 ms 128 KB
       2  host  remote.answer 49.9 ms 0 KB
       2  host  remote.answer 83.5 ms 128 KB
       2  worker fetch query 52.9 ms 2 KB
       2  worker fetch query 81.8 ms 174 KB
       2  host  remote.answer 53.0 ms 0 KB
       2  host  remote.answer 67.0 ms 126 KB
       2  worker fetch query 65.4 ms 173 KB
       2  worker fetch query 69.5 ms 2 KB
       2  host  remote.answer 69.7 ms 0 KB
      15  host  slice.awaitRemote 71.3 ms
      17  host  live.update 0.5 ms 129 KB
      33  host  live.update 0.5 ms 130 KB
      49  host  live.update 0.5 ms 130 KB
      69  host  live.update 0.6 ms 129 KB
      86  host  live.update 0.5 ms 130 KB
      86  host  slice.fetch 760.1 ms n=16669
      86  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 594.6 ms 26088 KB
     126  page  first paint of the screen
     846  host  slice.encode 38.7 ms n=16669 21276 KB
     885  host  ingest 427.6 ms n=66 21276 KB busy 223 ms
     885  host  slice.hydrate 427.6 ms n=16669
    1095  host  flush 315.9 ms n=10240
    1327  host  live.update 1.2 ms 0 KB
    1613  host  flush 93.7 ms n=6429
```

server-cold switch to Cloud Platform, 50,000 issues, 4x CPU:

```text
       1  host  remote.answer 15.3 ms 127 KB
       1  worker fetch query 13.5 ms 175 KB
       1  host  slice.subscribe 13.3 ms n=1
       1  host  remote.answer 17.1 ms 0 KB
       1  worker fetch query 16.9 ms 2 KB
       1  worker fetch query 30.2 ms 174 KB
       1  host  remote.answer 31.8 ms 127 KB
       1  worker fetch query 33.3 ms 2 KB
       1  worker fetch query 47.2 ms 173 KB
       1  host  remote.answer 33.3 ms 0 KB
       1  host  remote.answer 48.8 ms 126 KB
       2  worker fetch query 51.3 ms 2 KB
       2  worker fetch query 55.0 ms 2 KB
       2  worker fetch query 89.0 ms 174 KB
       2  host  remote.answer 51.6 ms 0 KB
       2  host  remote.answer 55.2 ms 0 KB
       2  host  remote.answer 90.5 ms 127 KB
       2  worker fetch query 70.6 ms 174 KB
       2  worker fetch query 74.5 ms 2 KB
       2  host  remote.answer 72.2 ms 127 KB
       2  host  remote.answer 74.7 ms 0 KB
      15  host  slice.awaitRemote 78.4 ms
      16  host  live.update 0.6 ms 130 KB
      33  host  live.update 0.6 ms 129 KB
      51  host  live.update 0.6 ms 128 KB
      74  host  live.update 0.6 ms 129 KB
      92  host  live.update 0.6 ms 129 KB
      93  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 840.9 ms 25971 KB
      93  host  slice.fetch 1010.5 ms n=16667
     128  page  first paint of the screen
    1103  host  slice.encode 44.3 ms n=16667 21159 KB
    1148  host  ingest 470.1 ms n=68 21159 KB busy 243 ms
    1148  host  slice.hydrate 470.1 ms n=16667
    1375  host  flush 334.5 ms n=10048
    1632  host  live.update 1.4 ms 0 KB
    1919  host  flush 94.9 ms n=6619
```

second load (OPFS replica), 50,000 issues, 4x CPU:

```text
       2  page  html received
     124  page  DOMContentLoaded (main bundle ran)
     171  worker started
     177  worker fetch src-CB_HfbUG.js 1.5 ms 49 KB
     180  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 20.5 ms 2813 KB
     201  host  open.dirs 0.7 ms
     201  host  open 23.0 ms n=0
     202  host  open.restore 20.4 ms n=6
     224  worker fetch delta?lastSeq=206387&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.6 ms 0 KB
     233  host  live.update 8.5 ms 1 KB
     278  host  live.update 1.7 ms 0 KB
     280  host  live.update 6.7 ms 130 KB
     287  host  live.update 4.3 ms 130 KB
     292  host  live.update 4.7 ms 128 KB
     297  host  live.update 13.8 ms 129 KB
     312  host  live.update 5.2 ms 129 KB
     525  host  flush 0.9 ms n=0
     630  page  first paint of the screen
```

first load (empty replica), 5,000 issues:

```text
      33  page  html received
     202  page  DOMContentLoaded (main bundle ran)
     212  worker started
     218  worker fetch src-CB_HfbUG.js 1.1 ms 49 KB
     220  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 13.8 ms 2813 KB
     234  host  open.dirs 83.6 ms
     234  host  open 86.4 ms n=0
     318  host  open.restore 0.1 ms n=0
     321  host  bootstrap.fetch 7.7 ms n=10
     321  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 7.3 ms 3 KB
     329  host  bootstrap.ingest 3.5 ms n=10
     335  host  live.update 1.2 ms 0 KB
     338  host  live.update 5.0 ms 1 KB
     352  host  remote.answer 5.0 ms 0 KB
     352  worker fetch query 4.3 ms 2 KB
     352  host  slice.subscribe 4.4 ms n=1
     353  worker fetch query 13.9 ms 176 KB
     353  worker fetch query 19.6 ms 2 KB
     353  host  remote.answer 16.5 ms 128 KB
     353  host  remote.answer 19.9 ms 0 KB
     353  worker fetch query 26.3 ms 131 KB
     353  host  remote.answer 27.9 ms 95 KB
     353  worker fetch query 29.5 ms 2 KB
     353  host  remote.answer 29.7 ms 0 KB
     353  host  remote.answer 38.5 ms 125 KB
     353  worker fetch query 36.3 ms 172 KB
     353  worker fetch query 16.1 ms 2 KB
     353  host  remote.answer 18.6 ms 0 KB
     353  worker fetch query 37.4 ms 2 KB
     353  worker fetch query 51.3 ms 174 KB
     353  host  remote.answer 39.4 ms 0 KB
     353  host  remote.answer 53.1 ms 127 KB
     353  worker fetch query 44.2 ms 174 KB
     353  host  remote.answer 46.0 ms 126 KB
     357  host  slice.awaitRemote 50.5 ms
     370  host  live.update 1.0 ms 130 KB
     381  host  live.update 0.5 ms 97 KB
     392  host  live.update 0.7 ms 128 KB
     399  host  live.update 0.7 ms 129 KB
     406  host  live.update 0.7 ms 129 KB
     407  host  slice.fetch 92.3 ms n=1673
     407  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 76.1 ms 2608 KB
     500  host  slice.encode 4.3 ms n=1673 2125 KB
     504  host  ingest 42.2 ms n=8 2125 KB busy 27 ms
     504  host  slice.hydrate 42.3 ms n=1673
     551  host  live.update 1.9 ms 0 KB
     669  page  first paint of the screen
     858  host  flush 59.4 ms n=1683
```

server-cold switch to Product Design, 5,000 issues:

```text
      -1  host  live.update 0.5 ms 130 KB
       6  host  live.update 0.3 ms 99 KB
      12  host  live.update 0.5 ms 130 KB
      20  host  live.update 0.5 ms 129 KB
      27  host  live.update 0.5 ms 130 KB
      27  host  slice.fetch 76.4 ms n=1669
      27  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 61.5 ms 2616 KB
      37  page  first paint of the screen
     104  host  slice.encode 3.8 ms n=1669 2134 KB
     107  host  ingest 35.5 ms n=7 2134 KB busy 21 ms
     107  host  slice.hydrate 35.6 ms n=1669
     147  host  live.update 2.6 ms 0 KB
     454  host  flush 30.4 ms n=1669
```

server-cold switch to Cloud Platform, 5,000 issues:

```text
       6  host  slice.awaitRemote 40.5 ms
       9  host  live.update 1.1 ms 130 KB
      20  host  live.update 0.7 ms 119 KB
      29  host  live.update 0.7 ms 129 KB
      39  host  live.update 0.6 ms 130 KB
      46  host  live.update 0.5 ms 130 KB
      47  host  slice.fetch 76.4 ms n=1667
      47  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 61.1 ms 2611 KB
      56  page  first paint of the screen
     123  host  slice.encode 3.6 ms n=1667 2130 KB
     127  host  ingest 37.7 ms n=7 2130 KB busy 20 ms
     127  host  slice.hydrate 37.7 ms n=1667
     475  host  flush 51.5 ms n=1667
```

second load (OPFS replica), 5,000 issues:

```text
       1  page  html received
      53  page  DOMContentLoaded (main bundle ran)
      63  worker started
      68  worker fetch src-CB_HfbUG.js 1.1 ms 49 KB
      70  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 14.4 ms 2813 KB
      86  host  open.dirs 1.1 ms
      86  host  open 8.4 ms n=0
      87  host  open.restore 6.6 ms n=8
      94  worker fetch delta?lastSeq=16084&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.8 ms 0 KB
      97  host  live.update 7.5 ms 1 KB
     115  host  live.update 5.1 ms 130 KB
     121  host  live.update 1.9 ms 97 KB
     123  host  live.update 1.8 ms 128 KB
     125  host  live.update 8.3 ms 129 KB
     133  host  live.update 1.6 ms 129 KB
     395  host  flush 2.0 ms n=0
     469  page  first paint of the screen
```

first load (empty replica), 5,000 issues, 4x CPU:

```text
      69  page  html received
     208  page  DOMContentLoaded (main bundle ran)
     249  worker started
     256  worker fetch src-CB_HfbUG.js 0.8 ms 49 KB
     258  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 11.8 ms 2813 KB
     271  host  open.dirs 84.1 ms
     271  host  open 86.6 ms n=0
     355  host  open.restore 0.1 ms n=0
     358  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2.1 ms 3 KB
     358  host  bootstrap.fetch 2.4 ms n=10
     360  host  bootstrap.ingest 3.2 ms n=10
     366  host  live.update 1.3 ms 0 KB
     372  host  live.update 4.8 ms 1 KB
     411  host  remote.answer 4.1 ms 0 KB
     412  worker fetch query 3.4 ms 2 KB
     412  host  slice.subscribe 3.5 ms n=1
     412  worker fetch query 11.4 ms 176 KB
     412  host  remote.answer 13.9 ms 128 KB
     412  worker fetch query 16.3 ms 2 KB
     412  worker fetch query 23.7 ms 131 KB
     412  host  remote.answer 16.5 ms 0 KB
     412  host  remote.answer 25.6 ms 96 KB
     412  worker fetch query 27.0 ms 2 KB
     412  host  remote.answer 27.3 ms 0 KB
     412  host  remote.answer 37.8 ms 126 KB
     412  worker fetch query 13.6 ms 2 KB
     412  worker fetch query 35.8 ms 173 KB
     412  host  remote.answer 15.7 ms 0 KB
     412  worker fetch query 74.7 ms 174 KB
     412  host  remote.answer 76.5 ms 127 KB
     413  worker fetch query 37.5 ms 2 KB
     413  host  remote.answer 38.5 ms 0 KB
     413  host  remote.answer 48.1 ms 127 KB
     413  worker fetch query 46.2 ms 174 KB
     415  host  slice.awaitRemote 74.6 ms
     427  host  live.update 1.0 ms 130 KB
     438  host  live.update 0.5 ms 97 KB
     450  host  live.update 0.8 ms 128 KB
     461  host  live.update 0.6 ms 129 KB
     489  host  live.update 0.6 ms 129 KB
     490  host  slice.fetch 208.1 ms n=1673
     490  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 191.5 ms 2611 KB
     664  host  flush 7.0 ms n=10
     698  host  slice.encode 4.1 ms n=1673 2128 KB
     702  host  ingest 47.9 ms n=9 2128 KB busy 29 ms
     702  host  slice.hydrate 47.9 ms n=1673
     750  page  first paint of the screen
     755  host  live.update 3.0 ms 0 KB
    1056  host  flush 33.3 ms n=1673
```

server-cold switch to Product Design, 5,000 issues, 4x CPU:

```text
       1  worker fetch query 7.0 ms 175 KB
       1  host  remote.answer 8.7 ms 128 KB
       1  host  slice.subscribe 6.9 ms n=1
       1  host  remote.answer 9.0 ms 0 KB
       2  worker fetch query 8.3 ms 2 KB
       2  worker fetch query 12.9 ms 133 KB
       2  worker fetch query 14.4 ms 2 KB
       2  worker fetch query 20.2 ms 174 KB
       2  host  remote.answer 14.2 ms 97 KB
       2  host  remote.answer 14.8 ms 0 KB
       2  host  remote.answer 21.8 ms 128 KB
       2  worker fetch query 21.7 ms 2 KB
       2  worker fetch query 23.3 ms 2 KB
       2  worker fetch query 38.5 ms 175 KB
       2  host  remote.answer 22.4 ms 0 KB
       2  host  remote.answer 23.3 ms 0 KB
       2  host  remote.answer 30.8 ms 127 KB
       2  host  remote.answer 40.0 ms 128 KB
       2  worker fetch query 29.1 ms 174 KB
       2  worker fetch query 31.4 ms 2 KB
       2  host  remote.answer 31.8 ms 0 KB
       8  host  slice.awaitRemote 34.8 ms
      10  host  live.update 0.5 ms 130 KB
      16  host  live.update 0.4 ms 99 KB
      24  host  live.update 0.5 ms 130 KB
      33  host  live.update 0.5 ms 129 KB
      42  host  live.update 0.6 ms 130 KB
      43  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 72.0 ms 2616 KB
      43  host  slice.fetch 88.2 ms n=1669
     111  page  first paint of the screen
     131  host  slice.encode 4.1 ms n=1669 2134 KB
     135  host  ingest 37.6 ms n=7 2134 KB busy 22 ms
     135  host  slice.hydrate 37.6 ms n=1669
     177  host  live.update 2.1 ms 0 KB
     474  host  flush 25.7 ms n=1669
```

server-cold switch to Cloud Platform, 5,000 issues, 4x CPU:

```text
       1  host  remote.answer 9.2 ms 128 KB
       1  worker fetch query 7.4 ms 176 KB
       1  host  slice.subscribe 7.4 ms n=1
       1  worker fetch query 8.7 ms 2 KB
       1  worker fetch query 16.1 ms 160 KB
       1  host  remote.answer 9.7 ms 0 KB
       1  host  remote.answer 17.5 ms 117 KB
       1  host  remote.answer 18.3 ms 0 KB
       1  worker fetch query 17.8 ms 2 KB
       1  worker fetch query 24.3 ms 174 KB
       1  worker fetch query 25.7 ms 2 KB
       1  host  remote.answer 25.7 ms 127 KB
       1  host  remote.answer 26.7 ms 0 KB
       2  worker fetch query 43.1 ms 175 KB
       2  host  remote.answer 44.6 ms 128 KB
       2  worker fetch query 27.0 ms 2 KB
       2  worker fetch query 34.4 ms 174 KB
       2  worker fetch query 36.0 ms 2 KB
       2  host  remote.answer 27.2 ms 0 KB
       2  host  remote.answer 35.9 ms 127 KB
       2  host  remote.answer 36.8 ms 0 KB
       9  host  slice.awaitRemote 38.5 ms
      10  host  live.update 0.6 ms 130 KB
      19  host  live.update 0.5 ms 119 KB
      27  host  live.update 0.5 ms 129 KB
      38  host  live.update 0.5 ms 130 KB
      46  host  live.update 0.6 ms 130 KB
      47  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 74.8 ms 2611 KB
      47  host  slice.fetch 92.0 ms n=1667
      93  page  first paint of the screen
     139  host  slice.encode 3.8 ms n=1667 2130 KB
     143  host  ingest 39.7 ms n=7 2130 KB busy 22 ms
     143  host  slice.hydrate 39.7 ms n=1667
     483  host  flush 25.1 ms n=1667
```

second load (OPFS replica), 5,000 issues, 4x CPU:

```text
       1  page  html received
     119  page  DOMContentLoaded (main bundle ran)
     161  worker started
     167  worker fetch src-CB_HfbUG.js 0.4 ms 49 KB
     168  worker fetch syncbase_wasm_bg-C2gP8Rzv.wasm 14.6 ms 2813 KB
     184  host  open.dirs 0.8 ms
     184  host  open 6.6 ms n=0
     184  host  open.restore 5.0 ms n=2
     191  worker fetch delta?lastSeq=34867&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.5 ms 0 KB
     199  host  live.update 7.9 ms 1 KB
     245  host  live.update 4.6 ms 130 KB
     250  host  live.update 1.7 ms 97 KB
     252  host  live.update 1.9 ms 128 KB
     254  host  live.update 1.7 ms 129 KB
     256  host  live.update 1.9 ms 129 KB
     491  host  flush 0.7 ms n=0
     599  page  first paint of the screen
```
