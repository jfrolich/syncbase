# Chrome benchmark: rfc0004-frame

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 35.3 (31.3 to 44.2) **fail** | 58.4 | 35.5 (33.5 to 37.3) **fail** | 54.6 |
| status change: optimistic paint (the new status in the click's frame) p95 | < 16 ms | 20.4 (20.4 to 21.1) **fail** | 42.8 | 19.1 (18.2 to 20.9) **fail** | 41.0 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 31.5 (19.1 to 36.1) **fail** | 35.3 | 35.2 (32.3 to 36.9) **fail** | 33.9 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 39.9 (32.8 to 43.6) **fail** | 65.5 | 41.5 (34.5 to 41.7) **fail** | 53.5 |
| search keystroke: key to paint p95 | < 33 ms | 48.5 (42.5 to 48.6) **fail** | 35.6 | 32.1 (32.0 to 32.8) pass | 34.8 |
| title edit: key to paint p95 | < 16 ms | 9.2 (9.1 to 9.4) pass | 9.0 | 8.8 (8.4 to 8.9) pass | 8.6 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 4.0) **fail** | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 6.3 (5.5 to 6.5) | 6.5 | 6.8 (5.8 to 6.8) | 6.8 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.80 (0.60 to 1.1) pass | 1.9 | 1.0 (0.90 to 1.6) pass | 1.0 |
| host update, 50-row view: React render + commit p95 | reported | 3.8 (2.7 to 4.0) | 10.7 | 7.0 (6.1 to 7.4) | 5.9 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 6.4 (6.1 to 6.6) **fail** | 29.2 | 1.6 (1.6 to 1.7) pass | 7.7 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 3.8 (3.5 to 4.2) | 16.7 | 2.9 (2.7 to 3.1) | 14.9 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 2.0 | 0.00 (0.00 to 0.00) pass | 1.0 |
| first load: longest main-thread task (trace) | reported | 22.6 (22.4 to 24.9) | 89.4 | 22.6 (22.0 to 22.8) | 88.5 |
| first load: time to first screen | reported | 623 (583 to 660) | 766 | 615 (575 to 637) | 738 |
| first load: time until interactive | reported | 623 (583 to 660) | 766 | 615 (575 to 637) | 738 |
| second load (OPFS): time to first screen | reported | 469 (460 to 475) | 630 | 459 (450 to 460) | 591 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 25.6 (25.5 to 25.8) | 25.5 | 15.5 (15.5 to 15.5) | 15.6 |
| worker JS heap (MB) | reported | 2.3 (2.2 to 2.3) | 2.1 | 2.0 (2.0 to 2.0) | 1.9 |
| worker ArrayBuffer backing store (MB) | reported | 0.31 (0.31 to 0.31) | 0.31 | 0.31 (0.31 to 0.31) | 0.31 |
| worker WebAssembly memory, the engine (MB) | < 150 MB | 254 (251 to 267) **fail** | 268 | 37.3 (36.9 to 37.3) pass | 44.7 |
| screen changes during the hand-over to local results (first load and server-cold switches) | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| slice fetches during the cold switches | 0 | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| worker WebAssembly growth over the cold switches (MB) | 8 at most | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| server-cold view switch (the team's issues not local yet) | reported | 83.2 (74.2 to 84.6) | 134 | 51.1 (50.5 to 53.5) | 93.5 |

Page heap, 50,000 minus 5,000 issues: 10.0 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 35.5 | 35.3 |
| view switch, preloaded p95 (ms) | 35.2 | 31.5 |
| search keystroke p95 (ms) | 32.1 | 48.5 |
| title edit p95 (ms) | 8.8 | 9.2 |
| host update, 50-row view, script p95 (ms) | 1.0 | 0.80 |
| host update, 2,500-row view, script p95 (ms) | 1.6 | 6.4 |
| page JS heap (MB) | 15.5 | 25.6 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2520 rows; 50000:4: 50-row view 58 rows, 2,500-row view 2580 rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view 2 rows, 2,500-row view 533 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues:

```text
      14  page  html received
      81  page  DOMContentLoaded (main bundle ran)
      97  worker started
     105  worker fetch src-CiujMYd5.js 0.6 ms 49 KB
     107  worker fetch syncbase_wasm_bg-DYA3NGHH.wasm 13.8 ms 2842 KB
     122  host  open.dirs 87.3 ms
     122  host  open 95.0 ms n=0
     210  host  open.restore 0.4 ms n=0
     218  host  bootstrap.fetch 15.4 ms n=10
     218  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 14.5 ms 3 KB
     233  host  bootstrap.ingest 4.3 ms n=10
     244  host  live.read 0.3 ms
     245  host  live.update 1.4 ms 0 KB
     249  host  live.subscribe 0.7 ms
     250  host  live.update 5.0 ms 1 KB
     256  host  live.subscribe 0.0 ms
     256  host  live.subscribe 0.1 ms
     257  host  live.subscribe 0.1 ms
     269  host  live.subscribe 1.3 ms
     270  host  remote.answer 9.5 ms 0 KB
     270  worker fetch query 8.7 ms 2 KB
     271  host  live.subscribe 0.2 ms
     271  worker fetch query 23.5 ms 106 KB
     271  host  remote.answer 25.8 ms 77 KB
     271  host  live.subscribe 0.2 ms
     271  worker fetch query 34.6 ms 2 KB
     271  host  slice.subscribe 27.3 ms n=1
     271  host  remote.answer 34.8 ms 0 KB
     271  host  live.subscribe 0.1 ms
     271  worker fetch query 42.4 ms 105 KB
     271  host  live.subscribe 0.2 ms
     271  host  remote.answer 44.2 ms 77 KB
     271  worker fetch query 48.1 ms 2 KB
     271  host  remote.answer 48.3 ms 0 KB
     271  worker fetch query 30.6 ms 2 KB
     271  worker fetch query 57.1 ms 103 KB
     271  host  live.subscribe 0.0 ms
     271  host  live.subscribe 0.1 ms
     271  host  remote.answer 31.0 ms 0 KB
     271  host  remote.answer 58.4 ms 75 KB
     271  worker fetch query 83.0 ms 104 KB
     271  host  live.subscribe 0.0 ms
     271  host  live.subscribe 0.1 ms
     271  host  remote.answer 84.1 ms 76 KB
     271  worker fetch query 61.7 ms 2 KB
     271  worker fetch query 71.7 ms 104 KB
     271  host  live.subscribe 0.1 ms
     271  host  remote.answer 62.0 ms 0 KB
     271  host  remote.answer 73.1 ms 76 KB
     297  host  live.update 0.8 ms 78 KB
     298  host  slice.awaitRemote 57.9 ms
     315  host  live.update 0.4 ms 78 KB
     330  host  live.update 0.4 ms 76 KB
     345  host  live.update 0.4 ms 77 KB
     356  host  live.update 0.3 ms 77 KB
     356  host  slice.fetch 764.7 ms n=16673
     356  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 605.9 ms 26126 KB
     539  host  flush 7.9 ms n=10
     540  host  step.p2 2.1 ms
     542  host  step.p2 0.4 ms
     542  host  step.p2 0.2 ms
     543  host  step.p2 0.3 ms
     543  host  step.p2 0.3 ms
     544  host  step.p2 0.2 ms
     583  page  first paint of the screen
    1121  host  slice.encode 40.9 ms n=16673 21313 KB
    1162  host  slice.hydrate 442.3 ms n=16673
    1162  host  ingest 442.2 ms n=78 busy 249 ms
    1164  host  step.p1 0.1 ms
    1164  host  step.p1 3.1 ms
    1168  host  step.p1 3.8 ms
    1172  host  step.p1 3.2 ms
    1176  host  step.p1 1.1 ms
    1178  host  step.p1 0.0 ms
    1178  host  step.p1 3.1 ms
    1182  host  step.p1 3.3 ms
    1186  host  step.p1 1.9 ms
    1188  host  step.p1 0.1 ms
    1188  host  step.p1 3.5 ms
    1193  host  step.p1 3.3 ms
    1197  host  step.p1 0.0 ms
    1197  host  step.p1 3.6 ms
    1201  host  step.p1 3.5 ms
    1205  host  step.p1 0.1 ms
    1205  host  step.p1 3.7 ms
    1209  host  step.p1 3.5 ms
    1214  host  step.p1 0.0 ms
    1214  host  step.p1 3.6 ms
    1218  host  step.p1 3.4 ms
    1222  host  step.p1 0.1 ms
    1222  host  step.p1 3.4 ms
    1226  host  step.p1 3.4 ms
    1230  host  step.p1 0.1 ms
    1231  host  step.p1 3.7 ms
    1235  host  step.p1 3.6 ms
    1240  host  step.p1 0.0 ms
    1240  host  step.p1 3.7 ms
    1244  host  step.p1 3.5 ms
    1248  host  step.p1 0.1 ms
    1249  host  step.p1 3.5 ms
    1254  host  step.p1 3.7 ms
    1259  host  step.p1 0.1 ms
    1259  host  step.p1 3.5 ms
    1263  host  step.p1 3.4 ms
    1267  host  step.p1 0.0 ms
    1267  host  step.p1 3.4 ms
    1271  host  step.p1 3.6 ms
    1276  host  step.p1 0.1 ms
    1276  host  step.p1 3.4 ms
    1280  host  step.p1 3.5 ms
    1284  host  step.p1 0.2 ms
    1284  host  step.p1 3.4 ms
    1288  host  step.p1 3.6 ms
    1293  host  step.p1 0.1 ms
    1293  host  step.p1 3.8 ms
    1297  host  step.p1 3.5 ms
    1302  host  step.p1 0.0 ms
    1302  host  step.p1 3.5 ms
    1306  host  step.p1 3.6 ms
    1310  host  step.p1 0.1 ms
    1310  host  step.p1 3.6 ms
    1315  host  step.p1 3.7 ms
    1319  host  step.p1 0.1 ms
    1319  host  step.p1 3.6 ms
    1324  host  step.p1 3.8 ms
    1328  host  step.p1 0.0 ms
    1328  host  step.p1 3.6 ms
    1333  host  flush 321.0 ms n=9472
    1333  host  step.p1 3.4 ms
    1337  host  step.p2 3.0 ms
    1340  host  step.p1 0.1 ms
    1340  host  step.p2 3.0 ms
    1343  host  step.p1 3.6 ms
    1348  host  step.p2 3.0 ms
    1351  host  step.p1 3.6 ms
    1355  host  step.p2 3.0 ms
    1358  host  step.p1 0.1 ms
    1358  host  step.p2 3.0 ms
    1361  host  step.p1 3.7 ms
    1366  host  step.p2 3.0 ms
    1369  host  step.p1 3.8 ms
    1374  host  step.p2 3.5 ms
    1377  host  step.p1 0.2 ms
    1377  host  step.p2 3.0 ms
    1380  host  step.p1 3.0 ms
    1384  host  step.p2 3.0 ms
    1387  host  step.p1 3.7 ms
    1392  host  step.p2 3.0 ms
    1395  host  step.p1 1.1 ms
    1397  host  step.p2 3.1 ms
    1400  host  step.p1 0.1 ms
    1400  host  step.p2 3.0 ms
    1404  host  step.p1 3.1 ms
    1408  host  step.p2 3.0 ms
    1411  host  step.p1 3.1 ms
    1415  host  step.p2 3.0 ms
    1418  host  step.p1 2.0 ms
    1421  host  step.p2 3.1 ms
    1424  host  step.p1 0.1 ms
    1424  host  step.p2 3.0 ms
    1427  host  step.p1 3.0 ms
    1431  host  step.p2 3.0 ms
    1434  host  step.p1 3.9 ms
    1439  host  step.p2 3.0 ms
    1442  host  step.p1 1.0 ms
    1444  host  step.p2 3.0 ms
    1447  host  step.p1 0.1 ms
    1447  host  step.p2 3.0 ms
    1450  host  step.p1 3.5 ms
    1454  host  step.p2 3.0 ms
    1457  host  step.p1 3.0 ms
    1461  host  step.p2 3.0 ms
    1464  host  step.p1 1.0 ms
    1466  host  step.p2 3.0 ms
    1469  host  step.p1 0.1 ms
    1469  host  step.p2 3.0 ms
    1472  host  step.p1 3.2 ms
    1477  host  step.p2 3.1 ms
    1480  host  step.p1 3.3 ms
    1484  host  step.p2 3.1 ms
    1487  host  step.p1 2.1 ms
    1490  host  step.p2 3.0 ms
    1493  host  step.p1 0.1 ms
    1493  host  step.p2 3.1 ms
    1496  host  step.p1 4.0 ms
    1502  host  step.p2 1.0 ms
    1503  host  step.p1 3.2 ms
    1507  host  step.p2 2.2 ms
    1509  host  step.p1 1.0 ms
    1511  host  step.p2 0.0 ms
    1511  host  step.p1 0.2 ms
    1511  host  step.p2 0.0 ms
    1511  host  step.p1 3.5 ms
    1516  host  step.p2 0.0 ms
    1516  host  step.p1 4.0 ms
    1520  host  step.p2 0.1 ms
    1521  host  step.p1 0.1 ms
    1521  host  step.p2 3.0 ms
    1524  host  step.p1 3.9 ms
    1529  host  step.p2 3.0 ms
```

server-cold switch to Product Design, 50,000 issues:

```text
       6  host  live.update 0.2 ms 78 KB
      14  host  slice.awaitRemote 40.3 ms
      15  host  live.update 0.2 ms 78 KB
      26  host  live.update 0.4 ms 78 KB
      42  host  live.update 0.2 ms 77 KB
      54  host  live.update 0.3 ms 78 KB
      54  host  slice.fetch 738.5 ms n=16669
      54  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 576.1 ms 26088 KB
      71  page  first paint of the screen
     793  host  slice.encode 38.4 ms n=16669 21276 KB
     831  host  ingest 375.4 ms n=69 busy 218 ms
     831  host  slice.hydrate 375.4 ms n=16669
     834  host  step.p1 0.0 ms
     834  host  step.p1 3.4 ms
     838  host  step.p1 3.1 ms
     842  host  step.p1 0.1 ms
     842  host  step.p1 3.1 ms
     846  host  step.p1 3.1 ms
     849  host  step.p1 0.0 ms
     849  host  step.p1 3.1 ms
     853  host  step.p1 3.2 ms
     856  host  step.p1 0.1 ms
     857  host  step.p1 3.2 ms
     860  host  step.p1 3.2 ms
     864  host  step.p1 0.0 ms
     864  host  step.p1 3.1 ms
     868  host  step.p1 3.1 ms
     871  host  step.p1 0.0 ms
     871  host  step.p1 3.1 ms
     875  host  step.p1 3.1 ms
     879  host  step.p1 0.1 ms
     879  host  step.p1 3.3 ms
     883  host  step.p1 3.2 ms
     887  host  step.p1 0.0 ms
     887  host  step.p1 3.5 ms
     891  host  step.p1 3.2 ms
     894  host  step.p1 0.1 ms
     895  host  step.p1 3.2 ms
     898  host  step.p1 3.1 ms
     902  host  step.p1 0.0 ms
     902  host  step.p1 3.1 ms
     906  host  step.p1 3.3 ms
     910  host  step.p1 0.0 ms
     910  host  step.p1 3.2 ms
     914  host  step.p1 3.3 ms
     917  host  step.p1 0.0 ms
     917  host  step.p1 3.3 ms
     921  host  step.p1 3.4 ms
     925  host  step.p1 0.0 ms
     925  host  step.p1 3.3 ms
     929  host  step.p1 3.3 ms
     933  host  step.p1 0.0 ms
     933  host  step.p1 3.4 ms
     937  host  step.p1 3.3 ms
     941  host  step.p1 0.0 ms
     941  host  step.p1 3.6 ms
     946  host  step.p1 3.3 ms
     950  host  step.p1 0.0 ms
     950  host  step.p1 3.2 ms
     953  host  step.p1 3.3 ms
     958  host  step.p1 0.0 ms
     958  host  step.p1 3.2 ms
     962  host  step.p1 3.3 ms
     966  host  step.p1 0.0 ms
     966  host  step.p1 3.4 ms
     970  host  step.p1 3.3 ms
     974  host  step.p1 0.0 ms
     974  host  step.p1 3.2 ms
     978  host  step.p1 3.3 ms
     982  host  step.p1 0.0 ms
     982  host  step.p1 3.3 ms
     986  host  step.p1 3.3 ms
     990  host  step.p1 0.0 ms
     990  host  flush 284.5 ms n=10240
     990  host  step.p2 3.0 ms
     993  host  step.p1 3.0 ms
     997  host  step.p2 3.0 ms
    1000  host  step.p1 3.2 ms
    1004  host  step.p2 3.0 ms
    1007  host  step.p1 0.0 ms
    1007  host  step.p2 3.0 ms
    1010  host  step.p1 3.1 ms
    1014  host  step.p2 3.0 ms
    1017  host  step.p1 3.3 ms
    1021  host  step.p2 3.0 ms
    1024  host  step.p1 0.0 ms
    1024  host  step.p2 3.0 ms
    1027  host  step.p1 3.2 ms
    1032  host  step.p2 3.0 ms
    1035  host  step.p1 3.2 ms
    1039  host  step.p2 3.1 ms
    1042  host  step.p1 0.0 ms
    1042  host  step.p2 3.0 ms
    1045  host  step.p1 3.2 ms
    1049  host  step.p2 3.0 ms
    1052  host  step.p1 3.4 ms
    1056  host  step.p2 3.0 ms
    1059  host  step.p1 0.0 ms
    1059  host  step.p2 3.0 ms
    1062  host  step.p1 3.3 ms
    1066  host  step.p2 3.0 ms
    1069  host  step.p1 3.3 ms
    1074  host  step.p2 3.0 ms
    1077  host  step.p1 0.0 ms
    1077  host  step.p2 3.0 ms
    1080  host  step.p1 3.3 ms
    1084  host  step.p2 3.0 ms
    1087  host  step.p1 3.4 ms
    1092  host  step.p2 3.1 ms
    1095  host  step.p1 0.0 ms
    1095  host  step.p2 3.0 ms
    1098  host  step.p1 3.3 ms
    1102  host  step.p2 3.0 ms
    1105  host  step.p1 3.4 ms
    1109  host  step.p2 3.0 ms
    1112  host  step.p1 0.0 ms
    1112  host  step.p2 3.0 ms
    1115  host  step.p1 3.7 ms
    1120  host  step.p2 3.0 ms
    1123  host  step.p1 3.7 ms
    1128  host  step.p2 3.0 ms
    1131  host  step.p1 0.0 ms
    1131  host  step.p2 3.0 ms
    1134  host  step.p1 3.0 ms
    1138  host  step.p2 3.0 ms
    1141  host  step.p1 3.1 ms
    1145  host  step.p2 3.0 ms
    1148  host  step.p1 2.1 ms
    1151  host  step.p2 3.0 ms
    1154  host  step.p1 0.0 ms
    1154  host  step.p2 1.4 ms
    1156  host  step.p1 3.1 ms
    1160  host  step.p2 1.6 ms
    1161  host  step.p1 3.3 ms
    1166  host  step.p2 0.0 ms
    1166  host  step.p1 0.9 ms
    1168  host  step.p2 0.0 ms
    1168  host  step.p1 0.1 ms
    1168  host  step.p2 0.1 ms
    1168  host  step.p1 3.5 ms
    1172  host  step.p2 0.0 ms
    1172  host  step.p1 3.2 ms
    1176  host  step.p2 3.0 ms
    1179  host  step.p1 0.9 ms
    1181  host  step.p2 3.0 ms
    1184  host  step.p1 0.0 ms
    1184  host  step.p2 0.3 ms
    1185  host  step.p1 3.7 ms
    1190  host  step.p2 0.0 ms
    1190  host  step.p1 4.0 ms
    1195  host  step.p2 0.0 ms
    1195  host  step.p1 0.0 ms
    1195  host  step.p2 3.0 ms
    1198  host  step.p1 3.7 ms
    1202  host  step.p2 3.0 ms
    1205  host  step.p1 0.5 ms
    1210  host  step.p2 0.7 ms
    1214  host  live.read 0.0 ms
    1214  host  step.p2 0.1 ms
    1215  host  step.p2 0.1 ms
    1215  host  step.p2 3.0 ms
    1218  host  step.p2 3.0 ms
    1221  host  step.p2 3.0 ms
    1224  host  step.p2 3.0 ms
    1227  host  step.p2 3.0 ms
    1230  host  step.p2 3.0 ms
    1233  host  step.p2 3.0 ms
    1236  host  step.p2 3.0 ms
    1239  host  step.p2 0.6 ms
    1240  host  step.p2 0.2 ms
    1240  host  step.p2 0.0 ms
    1240  host  step.p2 2.1 ms
    1242  host  step.p2 0.0 ms
    1242  host  step.p2 0.7 ms
    1243  host  step.p2 0.8 ms
    1244  host  step.p2 0.1 ms
    1244  host  step.p2 0.3 ms
    1244  host  step.p2 0.2 ms
    1244  host  step.p2 3.4 ms
    1248  host  step.p2 3.2 ms
    1251  host  step.p2 0.5 ms
    1251  host  step.p2 0.2 ms
    1252  host  step.p2 0.5 ms
    1252  host  step.p2 0.4 ms
    1252  host  step.p2 0.7 ms
    1253  host  step.p2 0.9 ms
    1254  host  step.p2 0.9 ms
    1255  host  step.p2 0.9 ms
    1256  host  step.p2 1.0 ms
    1257  host  step.p2 1.0 ms
    1258  host  step.p2 0.9 ms
    1259  host  step.p2 1.0 ms
    1260  host  step.p2 1.0 ms
    1261  host  step.p2 1.0 ms
    1262  host  step.p2 1.2 ms
    1263  host  step.p2 1.5 ms
    1264  host  step.p2 0.6 ms
    1517  host  flush 136.3 ms n=6429
    1517  host  step.p2 3.2 ms
    1521  host  step.p2 3.1 ms
```

server-cold switch to Cloud Platform, 50,000 issues:

```text
      15  host  live.update 0.5 ms 78 KB
      26  host  slice.awaitRemote 42.7 ms
      28  host  live.update 0.4 ms 78 KB
      41  host  live.update 0.3 ms 77 KB
      57  host  live.update 0.4 ms 78 KB
      69  host  live.update 0.4 ms 78 KB
      69  host  slice.fetch 730.3 ms n=16667
      69  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 571.4 ms 26048 KB
      83  page  first paint of the screen
     799  host  slice.encode 33.9 ms n=16667 21236 KB
     833  host  slice.hydrate 398.3 ms n=16667
     833  host  ingest 398.2 ms n=70 busy 229 ms
     837  host  step.p1 0.0 ms
     837  host  step.p1 3.4 ms
     846  host  step.p1 3.5 ms
     851  host  step.p1 0.0 ms
     851  host  step.p1 3.4 ms
     855  host  step.p1 3.3 ms
     859  host  step.p1 0.0 ms
     859  host  step.p1 3.3 ms
     863  host  step.p1 3.2 ms
     866  host  step.p1 0.0 ms
     866  host  step.p1 3.4 ms
     870  host  step.p1 3.4 ms
     874  host  step.p1 0.0 ms
     874  host  step.p1 3.4 ms
     878  host  step.p1 3.3 ms
     882  host  step.p1 0.0 ms
     882  host  step.p1 3.5 ms
     886  host  step.p1 3.5 ms
     890  host  step.p1 0.0 ms
     890  host  step.p1 3.5 ms
     894  host  step.p1 3.4 ms
     898  host  step.p1 0.0 ms
     898  host  step.p1 3.5 ms
     903  host  step.p1 3.4 ms
     907  host  step.p1 0.0 ms
     907  host  step.p1 3.5 ms
     911  host  step.p1 3.4 ms
     915  host  step.p1 0.0 ms
     915  host  step.p1 3.4 ms
     919  host  step.p1 3.2 ms
     923  host  step.p1 0.0 ms
     923  host  step.p1 3.3 ms
     927  host  step.p1 3.3 ms
     931  host  step.p1 0.0 ms
     931  host  step.p1 3.4 ms
     935  host  step.p1 3.4 ms
     939  host  step.p1 0.0 ms
     939  host  step.p1 3.5 ms
     943  host  step.p1 3.5 ms
     947  host  step.p1 0.0 ms
     947  host  step.p1 3.3 ms
     951  host  step.p1 3.5 ms
     956  host  step.p1 0.0 ms
     956  host  step.p1 3.7 ms
     960  host  step.p1 3.3 ms
     964  host  step.p1 0.0 ms
     964  host  step.p1 3.5 ms
     968  host  step.p1 3.3 ms
     973  host  step.p1 0.0 ms
     973  host  step.p1 3.4 ms
     977  host  step.p1 3.3 ms
     981  host  step.p1 0.1 ms
     981  host  step.p1 3.4 ms
     985  host  step.p1 3.4 ms
     989  host  step.p1 0.1 ms
     990  host  step.p1 3.3 ms
     994  host  step.p1 3.4 ms
     998  host  step.p1 0.0 ms
     998  host  step.p1 3.4 ms
    1002  host  step.p1 3.6 ms
    1006  host  flush 297.5 ms n=10240
    1007  host  step.p1 0.0 ms
    1007  host  step.p2 3.0 ms
    1010  host  step.p1 3.1 ms
    1014  host  step.p2 3.0 ms
    1017  host  step.p1 3.2 ms
    1021  host  step.p2 3.0 ms
    1024  host  step.p1 0.0 ms
    1024  host  step.p2 3.0 ms
    1027  host  step.p1 3.3 ms
    1031  host  step.p2 3.0 ms
    1034  host  step.p1 3.4 ms
    1039  host  step.p2 3.0 ms
    1042  host  step.p1 0.0 ms
    1042  host  step.p2 3.0 ms
    1045  host  step.p1 3.3 ms
    1049  host  step.p2 3.0 ms
    1052  host  step.p1 3.4 ms
    1057  host  step.p2 3.1 ms
    1060  host  step.p1 0.0 ms
    1060  host  step.p2 3.0 ms
    1063  host  step.p1 3.5 ms
    1067  host  step.p2 3.0 ms
    1070  host  step.p1 3.6 ms
    1075  host  step.p2 3.0 ms
    1078  host  step.p1 0.0 ms
    1078  host  step.p2 3.0 ms
    1081  host  step.p1 3.5 ms
    1085  host  step.p2 3.0 ms
    1088  host  step.p1 3.5 ms
    1093  host  step.p2 3.0 ms
    1096  host  step.p1 0.0 ms
    1096  host  step.p2 3.0 ms
    1099  host  step.p1 3.6 ms
    1103  host  step.p2 3.0 ms
    1106  host  step.p1 3.6 ms
    1111  host  step.p2 3.0 ms
    1114  host  step.p1 0.0 ms
    1114  host  step.p2 3.0 ms
    1117  host  step.p1 3.6 ms
    1122  host  step.p2 3.0 ms
    1125  host  step.p1 3.6 ms
    1130  host  step.p2 3.0 ms
    1133  host  step.p1 0.0 ms
    1133  host  step.p2 3.0 ms
    1136  host  step.p1 3.1 ms
    1140  host  step.p2 3.0 ms
    1143  host  step.p1 3.7 ms
    1148  host  step.p2 3.0 ms
    1151  host  step.p1 0.9 ms
    1152  host  step.p2 3.0 ms
    1155  host  step.p1 0.2 ms
    1156  host  step.p2 3.0 ms
    1159  host  step.p1 3.0 ms
    1163  host  step.p2 3.0 ms
    1166  host  step.p1 3.9 ms
    1171  host  step.p2 3.0 ms
    1174  host  step.p1 1.1 ms
    1176  host  step.p2 1.9 ms
    1178  host  step.p1 0.0 ms
    1178  host  step.p2 1.6 ms
    1180  host  step.p1 3.5 ms
    1184  host  step.p2 0.1 ms
    1184  host  step.p1 3.8 ms
    1189  host  step.p2 0.0 ms
    1189  host  step.p1 0.0 ms
    1189  host  step.p2 0.0 ms
    1189  host  step.p1 3.2 ms
    1193  host  step.p2 0.1 ms
    1193  host  step.p1 3.2 ms
    1197  host  step.p2 3.0 ms
    1200  host  step.p1 2.0 ms
    1204  host  step.p2 3.0 ms
    1207  host  step.p1 0.1 ms
    1207  host  step.p2 0.1 ms
    1207  host  step.p1 3.0 ms
    1211  host  step.p2 0.1 ms
    1211  host  step.p1 3.1 ms
    1215  host  step.p2 0.0 ms
    1215  host  step.p1 2.2 ms
    1218  host  step.p2 3.0 ms
    1221  host  step.p1 0.0 ms
    1221  host  step.p2 3.0 ms
    1224  host  step.p1 3.0 ms
    1228  host  step.p2 0.8 ms
    1229  host  step.p1 1.5 ms
    1235  host  step.p2 0.1 ms
    1238  host  live.read 0.0 ms
    1238  host  step.p2 0.1 ms
    1238  host  step.p2 3.0 ms
    1241  host  step.p2 3.0 ms
    1244  host  step.p2 3.0 ms
    1247  host  step.p2 3.0 ms
    1250  host  step.p2 3.0 ms
    1253  host  step.p2 3.0 ms
    1256  host  step.p2 3.0 ms
    1259  host  step.p2 1.8 ms
    1261  host  step.p2 0.1 ms
    1261  host  step.p2 0.1 ms
    1261  host  step.p2 2.2 ms
    1263  host  step.p2 0.1 ms
    1264  host  step.p2 0.8 ms
    1264  host  step.p2 0.6 ms
    1265  host  step.p2 0.0 ms
    1265  host  step.p2 0.2 ms
    1265  host  step.p2 0.3 ms
    1266  host  step.p2 3.6 ms
    1269  host  step.p2 3.0 ms
    1272  host  step.p2 0.5 ms
    1273  host  step.p2 0.2 ms
    1273  host  step.p2 0.3 ms
    1273  host  step.p2 0.4 ms
    1274  host  step.p2 0.7 ms
    1274  host  step.p2 0.8 ms
    1275  host  step.p2 0.8 ms
    1276  host  step.p2 0.9 ms
    1277  host  step.p2 0.8 ms
    1278  host  step.p2 1.0 ms
    1279  host  step.p2 0.9 ms
    1280  host  step.p2 0.9 ms
    1280  host  step.p2 0.9 ms
    1281  host  step.p2 0.9 ms
    1282  host  step.p2 1.1 ms
    1283  host  step.p2 1.3 ms
    1285  host  step.p2 0.6 ms
    1542  host  flush 121.9 ms n=6427
    1543  host  step.p2 3.2 ms
    1546  host  step.p2 3.1 ms
```

second load (OPFS replica), 50,000 issues:

```text
       1  page  html received
      53  page  DOMContentLoaded (main bundle ran)
      62  worker started
      69  worker fetch src-CiujMYd5.js 0.8 ms 49 KB
      71  worker fetch syncbase_wasm_bg-DYA3NGHH.wasm 12.9 ms 2842 KB
      84  host  open.dirs 0.7 ms
      84  host  open 18.0 ms n=0
      85  host  open.restore 15.6 ms n=6
     103  worker fetch delta?lastSeq=126814&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
     105  host  live.subscribe 1.0 ms
     106  host  live.update 8.2 ms 1 KB
     115  host  live.subscribe 0.0 ms
     116  host  live.read 0.0 ms
     116  host  live.subscribe 0.1 ms
     116  host  live.subscribe 0.0 ms
     127  host  live.subscribe 0.8 ms
     128  host  live.subscribe 0.1 ms
     128  host  live.subscribe 0.1 ms
     128  host  live.subscribe 0.0 ms
     128  host  live.subscribe 0.0 ms
     128  host  live.subscribe 0.0 ms
     128  host  live.subscribe 0.0 ms
     128  host  live.subscribe 0.0 ms
     128  host  live.subscribe 0.0 ms
     128  host  live.subscribe 0.1 ms
     128  host  live.update 6.6 ms 79 KB
     135  host  live.update 3.7 ms 78 KB
     140  host  live.update 3.8 ms 76 KB
     144  host  live.update 9.4 ms 77 KB
     154  host  live.update 4.1 ms 78 KB
     404  host  flush 2.5 ms n=0
     469  page  first paint of the screen
```

first load (empty replica), 50,000 issues, 4x CPU:

```text
      89  page  html received
     233  page  DOMContentLoaded (main bundle ran)
     274  worker started
     280  worker fetch src-CiujMYd5.js 0.4 ms 49 KB
     281  worker fetch syncbase_wasm_bg-DYA3NGHH.wasm 14.1 ms 2842 KB
     296  host  open.dirs 82.5 ms
     296  host  open 85.0 ms n=0
     378  host  open.restore 0.2 ms n=0
     381  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2.6 ms 3 KB
     381  host  bootstrap.fetch 3.0 ms n=10
     384  host  bootstrap.ingest 3.2 ms n=10
     390  host  live.read 0.3 ms
     391  host  live.update 1.2 ms 0 KB
     397  host  live.subscribe 0.7 ms
     397  host  live.update 4.8 ms 1 KB
     405  host  live.subscribe 0.0 ms
     405  host  live.subscribe 0.0 ms
     407  host  live.subscribe 0.1 ms
     451  host  live.subscribe 0.9 ms
     452  host  remote.answer 5.5 ms 0 KB
     452  worker fetch query 4.9 ms 2 KB
     452  host  live.subscribe 0.2 ms
     452  host  remote.answer 23.3 ms 77 KB
     452  worker fetch query 21.2 ms 106 KB
     452  host  live.subscribe 0.2 ms
     452  worker fetch query 30.6 ms 2 KB
     452  host  slice.subscribe 21.3 ms n=1
     452  host  remote.answer 30.7 ms 0 KB
     452  host  live.subscribe 0.1 ms
     452  worker fetch query 40.2 ms 105 KB
     452  worker fetch query 44.9 ms 2 KB
     452  host  live.subscribe 0.1 ms
     452  host  remote.answer 41.9 ms 77 KB
     452  host  remote.answer 45.0 ms 0 KB
     452  worker fetch query 56.7 ms 103 KB
     452  host  live.subscribe 0.0 ms
     452  host  live.subscribe 0.2 ms
     452  host  remote.answer 57.8 ms 75 KB
     452  host  remote.answer 27.1 ms 0 KB
     453  worker fetch query 26.8 ms 2 KB
     453  worker fetch query 60.7 ms 2 KB
     453  worker fetch query 135.1 ms 105 KB
     453  host  live.subscribe 0.0 ms
     453  host  live.subscribe 0.1 ms
     453  host  remote.answer 60.8 ms 0 KB
     453  host  remote.answer 136.3 ms 76 KB
     453  worker fetch query 72.6 ms 104 KB
     453  host  live.subscribe 0.1 ms
     453  host  remote.answer 74.1 ms 76 KB
     473  host  slice.awaitRemote 116.1 ms
     476  host  live.update 0.9 ms 79 KB
     494  host  live.update 0.4 ms 78 KB
     510  host  live.update 0.3 ms 76 KB
     527  host  live.update 0.3 ms 78 KB
     589  host  live.update 0.4 ms 78 KB
     589  host  slice.fetch 2902.0 ms n=16673
     590  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2738.7 ms 26131 KB
     688  host  flush 8.0 ms n=10
     689  host  step.p2 2.3 ms
     691  host  step.p2 0.3 ms
     691  host  step.p2 0.4 ms
     692  host  step.p2 0.5 ms
     693  host  step.p2 0.2 ms
     693  host  step.p2 0.4 ms
     766  page  first paint of the screen
    3492  host  slice.encode 40.9 ms n=16673 21318 KB
```

server-cold switch to Product Design, 50,000 issues, 4x CPU:

```text
      -1  host  step.p2 2.7 ms
       2  host  step.p1 0.1 ms
       2  host  live.subscribe 0.2 ms
       2  host  remote.answer 18.9 ms 76 KB
       2  worker fetch query 12.1 ms 105 KB
       2  worker fetch query 17.6 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 36.2 ms 0 KB
       2  host  slice.subscribe 43.8 ms n=1
       2  host  remote.answer 59.0 ms 77 KB
       3  worker fetch query 39.4 ms 105 KB
       3  host  live.subscribe 0.2 ms
       3  host  remote.answer 64.6 ms 0 KB
       3  worker fetch query 30.0 ms 104 KB
       3  worker fetch query 43.8 ms 2 KB
       3  worker fetch query 58.1 ms 105 KB
       3  worker fetch query 65.9 ms 2 KB
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.1 ms
       3  host  remote.answer 37.6 ms 76 KB
       3  host  remote.answer 68.4 ms 77 KB
       3  host  remote.answer 71.0 ms 0 KB
       3  worker fetch query 93.9 ms 2 KB
       3  host  live.subscribe 0.1 ms
       3  host  remote.answer 83.8 ms 76 KB
       3  host  remote.answer 100.3 ms 0 KB
       3  worker fetch query 82.8 ms 104 KB
       3  worker fetch query 87.6 ms 2 KB
       3  host  live.subscribe 0.0 ms
       3  host  step.p2 0.1 ms
       3  host  remote.answer 87.8 ms 0 KB
       3  host  step.p1 3.6 ms
       9  host  step.p2 0.9 ms
       9  host  step.p1 3.6 ms
      15  host  step.p2 0.6 ms
      15  host  step.p1 2.0 ms
      19  host  step.p2 0.4 ms
      19  host  step.p1 0.0 ms
      19  host  step.p2 0.7 ms
      21  host  live.update 0.2 ms 78 KB
      22  host  step.p1 3.2 ms
      26  host  step.p2 2.6 ms
      29  host  step.p1 3.4 ms
      34  host  step.p2 1.5 ms
      35  host  step.p1 2.0 ms
      39  host  step.p2 0.3 ms
      39  host  step.p1 0.0 ms
      39  host  step.p2 0.4 ms
      41  host  live.update 0.2 ms 78 KB
      41  host  step.p1 3.1 ms
      45  host  step.p2 0.8 ms
      46  host  slice.awaitRemote 57.0 ms
      46  host  step.p1 1.8 ms
      55  host  step.p2 1.0 ms
      60  host  step.p2 0.9 ms
      62  host  live.update 4.4 ms 78 KB
      66  host  live.read 0.0 ms
      66  host  step.p2 1.0 ms
      67  host  step.p2 1.0 ms
      69  host  step.p2 1.1 ms
      71  host  live.update 0.2 ms 78 KB
      72  host  step.p2 1.0 ms
      73  host  step.p2 0.9 ms
      74  host  step.p2 0.9 ms
      75  host  step.p2 1.2 ms
      76  host  step.p2 1.6 ms
      78  host  step.p2 0.2 ms
      87  host  live.update 0.3 ms 77 KB
      94  host  flush 145.0 ms n=8225
      94  host  step.p2 3.0 ms
      97  host  step.p2 3.0 ms
     100  host  step.p2 3.0 ms
     103  host  slice.fetch 781.2 ms n=16669
     103  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 618.3 ms 26088 KB
     103  host  step.p2 3.0 ms
     107  host  step.p2 3.0 ms
     110  host  step.p2 3.0 ms
     113  host  step.p2 3.0 ms
     116  host  step.p2 3.0 ms
     119  host  step.p2 3.0 ms
     122  host  step.p2 3.0 ms
     125  host  step.p2 3.0 ms
     128  host  step.p2 3.0 ms
     131  host  step.p2 3.0 ms
     134  page  first paint of the screen
     134  host  step.p2 3.0 ms
     137  host  step.p2 3.1 ms
     140  host  step.p2 3.0 ms
     143  host  step.p2 3.0 ms
     146  host  step.p2 3.0 ms
     149  host  step.p2 3.0 ms
     152  host  step.p2 3.0 ms
     155  host  step.p2 3.0 ms
     158  host  step.p2 3.0 ms
     161  host  step.p2 3.0 ms
     164  host  step.p2 3.0 ms
     167  host  step.p2 3.0 ms
     170  host  step.p2 0.8 ms
     171  host  step.p2 2.0 ms
     173  host  step.p2 0.0 ms
     173  host  step.p2 0.1 ms
     173  host  step.p2 0.1 ms
     173  host  step.p2 3.0 ms
     176  host  step.p2 2.1 ms
     178  host  step.p2 3.0 ms
     181  host  step.p2 2.4 ms
     183  host  step.p2 0.0 ms
     183  host  step.p2 0.1 ms
     184  host  step.p2 3.0 ms
     187  host  step.p2 3.0 ms
     190  host  step.p2 3.0 ms
     193  host  step.p2 3.0 ms
     196  host  step.p2 3.0 ms
     199  host  step.p2 3.0 ms
     202  host  step.p2 1.9 ms
     203  host  step.p2 0.1 ms
     204  host  step.p2 0.1 ms
     204  host  step.p2 2.8 ms
     207  host  step.p2 0.1 ms
     207  host  step.p2 0.7 ms
     207  host  step.p2 0.5 ms
     208  host  step.p2 0.4 ms
     208  host  step.p2 0.6 ms
     209  host  step.p2 3.3 ms
     212  host  step.p2 2.4 ms
     215  host  step.p2 0.2 ms
     215  host  step.p2 0.5 ms
     215  host  step.p2 0.4 ms
     216  host  step.p2 0.8 ms
     217  host  step.p2 1.0 ms
     218  host  step.p2 0.9 ms
     218  host  step.p2 1.0 ms
     219  host  step.p2 1.0 ms
     220  host  step.p2 1.1 ms
     222  host  step.p2 1.0 ms
     223  host  step.p2 1.0 ms
     224  host  step.p2 1.4 ms
     225  host  step.p2 1.3 ms
     239  host  flush 0.1 ms n=0
     239  host  flush 0.0 ms n=0
     239  host  flush 0.1 ms n=0
     885  host  slice.encode 39.0 ms n=16669 21276 KB
     924  host  ingest 401.3 ms n=73 busy 233 ms
     924  host  slice.hydrate 401.3 ms n=16669
     927  host  step.p1 0.0 ms
     927  host  step.p1 3.4 ms
     931  host  step.p1 3.2 ms
     935  host  step.p1 0.1 ms
     935  host  step.p1 3.2 ms
     939  host  step.p1 3.4 ms
     943  host  step.p1 0.0 ms
     943  host  step.p1 3.3 ms
     947  host  step.p1 3.2 ms
     950  host  step.p1 0.0 ms
     950  host  step.p1 3.3 ms
     954  host  step.p1 3.4 ms
     958  host  step.p1 0.0 ms
     958  host  step.p1 3.3 ms
     962  host  step.p1 3.3 ms
     966  host  step.p1 0.0 ms
     966  host  step.p1 3.3 ms
     970  host  step.p1 3.3 ms
     974  host  step.p1 0.0 ms
     974  host  step.p1 3.4 ms
     978  host  step.p1 3.4 ms
     981  host  step.p1 0.1 ms
     982  host  step.p1 3.5 ms
     986  host  step.p1 3.3 ms
     989  host  step.p1 0.1 ms
     990  host  step.p1 3.3 ms
     993  host  step.p1 3.2 ms
     997  host  step.p1 0.0 ms
     997  host  step.p1 3.2 ms
    1001  host  step.p1 3.3 ms
    1005  host  step.p1 0.0 ms
    1005  host  step.p1 3.3 ms
    1009  host  step.p1 3.4 ms
    1013  host  step.p1 0.0 ms
    1013  host  step.p1 3.4 ms
    1017  host  step.p1 3.4 ms
    1021  host  step.p1 0.1 ms
    1021  host  step.p1 3.4 ms
    1025  host  step.p1 3.3 ms
    1029  host  step.p1 0.1 ms
    1029  host  step.p1 3.3 ms
    1033  host  step.p1 3.5 ms
    1037  host  step.p1 0.1 ms
    1037  host  step.p1 3.7 ms
    1042  host  step.p1 3.3 ms
    1046  host  step.p1 0.1 ms
    1046  host  step.p1 3.3 ms
    1050  host  step.p1 3.5 ms
    1054  host  step.p1 0.0 ms
    1054  host  step.p1 3.5 ms
    1058  host  step.p1 3.4 ms
    1062  host  step.p1 0.0 ms
    1062  host  step.p1 3.4 ms
```

server-cold switch to Cloud Platform, 50,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.3 ms
       1  worker fetch query 10.8 ms 105 KB
       1  host  remote.answer 11.8 ms 77 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 14.2 ms 0 KB
       1  worker fetch query 13.9 ms 2 KB
       1  worker fetch query 23.4 ms 105 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.2 ms
       1  host  slice.subscribe 23.6 ms n=1
       1  host  remote.answer 24.5 ms 76 KB
       1  host  remote.answer 27.9 ms 0 KB
       1  worker fetch query 27.7 ms 2 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 40.0 ms 76 KB
       1  worker fetch query 38.9 ms 104 KB
       1  worker fetch query 42.6 ms 2 KB
       1  worker fetch query 46.2 ms 2 KB
       1  worker fetch query 72.5 ms 105 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 42.7 ms 0 KB
       1  host  remote.answer 46.2 ms 0 KB
       1  host  remote.answer 59.0 ms 76 KB
       1  host  remote.answer 73.6 ms 76 KB
       1  worker fetch query 57.9 ms 105 KB
       1  worker fetch query 61.8 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  remote.answer 61.9 ms 0 KB
      13  host  live.update 0.6 ms 78 KB
      25  host  slice.awaitRemote 50.9 ms
      26  host  live.update 0.5 ms 78 KB
      41  host  live.update 0.3 ms 77 KB
      61  host  live.update 0.3 ms 78 KB
      75  host  live.update 0.3 ms 78 KB
      75  host  slice.fetch 948.0 ms n=16667
      76  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 786.1 ms 26048 KB
     106  page  first paint of the screen
    1023  host  slice.encode 34.0 ms n=16667 21236 KB
    1057  host  ingest 403.3 ms n=70 busy 236 ms
    1057  host  slice.hydrate 403.3 ms n=16667
    1061  host  step.p1 0.1 ms
    1061  host  step.p1 3.5 ms
    1066  host  step.p1 3.3 ms
    1070  host  step.p1 0.1 ms
    1070  host  step.p1 3.2 ms
    1074  host  step.p1 3.3 ms
    1078  host  step.p1 0.1 ms
    1078  host  step.p1 3.3 ms
    1081  host  step.p1 3.4 ms
    1085  host  step.p1 0.2 ms
    1086  host  step.p1 3.3 ms
    1089  host  step.p1 3.6 ms
    1093  host  step.p1 0.0 ms
    1094  host  step.p1 3.4 ms
    1098  host  step.p1 3.5 ms
    1102  host  step.p1 0.1 ms
    1102  host  step.p1 3.4 ms
    1106  host  step.p1 3.5 ms
    1110  host  step.p1 0.0 ms
    1110  host  step.p1 3.6 ms
    1114  host  step.p1 3.5 ms
    1118  host  step.p1 0.0 ms
    1118  host  step.p1 3.7 ms
    1122  host  step.p1 3.6 ms
    1127  host  step.p1 0.1 ms
    1127  host  step.p1 3.5 ms
    1131  host  step.p1 3.4 ms
    1135  host  step.p1 0.1 ms
    1135  host  step.p1 3.4 ms
    1139  host  step.p1 3.4 ms
    1143  host  step.p1 0.0 ms
    1143  host  step.p1 3.3 ms
    1148  host  step.p1 3.4 ms
    1152  host  step.p1 0.1 ms
    1152  host  step.p1 3.4 ms
    1156  host  step.p1 3.5 ms
    1160  host  step.p1 0.0 ms
    1160  host  step.p1 3.5 ms
    1165  host  step.p1 3.4 ms
    1169  host  step.p1 0.1 ms
    1169  host  step.p1 3.5 ms
    1173  host  step.p1 3.5 ms
    1177  host  step.p1 0.0 ms
    1177  host  step.p1 3.0 ms
    1181  host  step.p1 3.5 ms
    1185  host  step.p1 0.9 ms
    1187  host  step.p1 0.1 ms
    1187  host  step.p1 3.5 ms
    1191  host  step.p1 3.6 ms
    1195  host  step.p1 0.0 ms
    1195  host  step.p1 3.5 ms
    1200  host  step.p1 3.5 ms
    1204  host  step.p1 0.1 ms
    1204  host  step.p1 3.6 ms
    1208  host  step.p1 3.6 ms
    1213  host  step.p1 0.0 ms
    1213  host  step.p1 3.5 ms
    1217  host  step.p1 3.4 ms
    1221  host  step.p1 0.1 ms
    1221  host  step.p1 3.4 ms
    1226  host  flush 306.7 ms n=9984
    1226  host  step.p1 3.2 ms
    1230  host  step.p2 3.0 ms
    1233  host  step.p1 0.1 ms
    1233  host  step.p2 3.0 ms
    1236  host  step.p1 3.4 ms
    1240  host  step.p2 3.0 ms
    1243  host  step.p1 3.4 ms
    1248  host  step.p2 3.0 ms
    1251  host  step.p1 0.1 ms
    1251  host  step.p2 3.0 ms
    1254  host  step.p1 3.5 ms
    1258  host  step.p2 3.0 ms
    1261  host  step.p1 3.5 ms
    1266  host  step.p2 3.0 ms
    1269  host  step.p1 0.0 ms
    1269  host  step.p2 3.1 ms
    1272  host  step.p1 3.5 ms
    1276  host  step.p2 3.0 ms
    1279  host  step.p1 3.5 ms
    1284  host  step.p2 3.0 ms
    1287  host  step.p1 0.1 ms
    1287  host  step.p2 3.0 ms
    1290  host  step.p1 3.7 ms
    1295  host  step.p2 3.0 ms
    1298  host  step.p1 3.6 ms
    1302  host  step.p2 3.0 ms
    1305  host  step.p1 0.1 ms
    1305  host  step.p2 3.0 ms
    1308  host  step.p1 3.6 ms
    1313  host  step.p2 3.0 ms
    1316  host  step.p1 3.7 ms
    1321  host  step.p2 3.0 ms
    1324  host  step.p1 0.0 ms
    1324  host  step.p2 3.0 ms
    1327  host  step.p1 3.7 ms
    1332  host  step.p2 3.0 ms
    1335  host  step.p1 3.6 ms
    1339  host  step.p2 3.0 ms
    1342  host  step.p1 0.0 ms
    1342  host  step.p2 3.0 ms
    1345  host  step.p1 3.6 ms
    1350  host  step.p2 3.0 ms
    1353  host  step.p1 3.1 ms
    1357  host  step.p2 3.0 ms
    1360  host  step.p1 1.0 ms
    1362  host  step.p2 3.0 ms
    1365  host  step.p1 0.1 ms
    1365  host  step.p2 3.0 ms
    1368  host  step.p1 3.7 ms
    1373  host  step.p2 3.1 ms
    1376  host  step.p1 3.8 ms
    1381  host  step.p2 3.0 ms
    1384  host  step.p1 0.2 ms
    1384  host  step.p2 3.0 ms
    1387  host  step.p1 3.6 ms
    1392  host  step.p2 3.0 ms
    1395  host  step.p1 3.8 ms
    1400  host  step.p2 1.0 ms
    1401  host  step.p1 0.1 ms
    1401  host  step.p2 1.5 ms
    1402  host  step.p1 3.7 ms
    1407  host  step.p2 0.0 ms
    1407  host  step.p1 3.9 ms
    1412  host  step.p2 0.1 ms
    1412  host  step.p1 0.0 ms
    1412  host  step.p2 0.1 ms
    1412  host  step.p1 3.1 ms
    1416  host  step.p2 0.0 ms
    1417  host  step.p1 3.3 ms
    1421  host  step.p2 3.0 ms
    1424  host  step.p1 2.3 ms
    1428  host  step.p2 3.0 ms
    1431  host  step.p1 0.0 ms
    1431  host  step.p2 0.3 ms
    1433  host  step.p1 3.8 ms
    1438  host  step.p2 0.1 ms
    1440  host  step.p1 3.3 ms
    1444  host  step.p2 0.1 ms
    1444  host  step.p1 2.2 ms
    1447  host  step.p2 3.0 ms
    1450  host  step.p1 0.0 ms
    1450  host  step.p2 3.0 ms
    1453  host  step.p1 3.0 ms
    1458  host  step.p2 0.6 ms
    1458  host  step.p1 1.5 ms
    1465  host  step.p2 0.1 ms
    1467  host  step.p2 0.2 ms
    1467  host  live.read 0.0 ms
    1467  host  step.p2 3.0 ms
    1470  host  step.p2 3.0 ms
    1473  host  step.p2 3.0 ms
    1476  host  step.p2 3.0 ms
    1479  host  step.p2 3.0 ms
    1482  host  step.p2 3.0 ms
    1485  host  step.p2 3.0 ms
    1488  host  step.p2 1.1 ms
```

second load (OPFS replica), 50,000 issues, 4x CPU:

```text
       1  page  html received
     123  page  DOMContentLoaded (main bundle ran)
     171  worker started
     177  worker fetch src-CiujMYd5.js 1.3 ms 49 KB
     179  worker fetch syncbase_wasm_bg-DYA3NGHH.wasm 17.0 ms 2842 KB
     197  host  open.dirs 0.9 ms
     197  host  open 20.9 ms n=0
     198  host  open.restore 18.5 ms n=2
     218  worker fetch delta?lastSeq=208987&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.4 ms 0 KB
     227  host  live.subscribe 0.8 ms
     228  host  live.update 8.8 ms 1 KB
     237  host  live.read 0.0 ms
     240  host  live.subscribe 0.0 ms
     242  host  live.subscribe 0.0 ms
     243  host  live.subscribe 0.0 ms
     287  host  live.subscribe 0.7 ms
     288  host  live.subscribe 0.1 ms
     288  host  live.subscribe 0.1 ms
     288  host  live.subscribe 0.0 ms
     288  host  live.subscribe 0.0 ms
     288  host  live.subscribe 0.0 ms
     288  host  live.subscribe 0.0 ms
     288  host  live.subscribe 0.0 ms
     288  host  live.subscribe 0.0 ms
     288  host  live.subscribe 0.0 ms
     288  host  live.update 8.9 ms 79 KB
     297  host  live.update 3.3 ms 78 KB
     301  host  live.update 3.9 ms 76 KB
     304  host  live.update 4.2 ms 78 KB
     309  host  live.update 4.2 ms 78 KB
     521  host  flush 0.8 ms n=0
     630  page  first paint of the screen
```

first load (empty replica), 5,000 issues:

```text
      98  page  html received
     167  page  DOMContentLoaded (main bundle ran)
     176  worker started
     182  worker fetch src-CiujMYd5.js 0.8 ms 49 KB
     183  worker fetch syncbase_wasm_bg-DYA3NGHH.wasm 14.5 ms 2842 KB
     198  host  open.dirs 83.7 ms
     198  host  open 86.3 ms n=0
     282  host  open.restore 0.1 ms n=0
     285  host  bootstrap.fetch 9.0 ms n=10
     285  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 8.4 ms 3 KB
     294  host  bootstrap.ingest 3.5 ms n=10
     299  host  live.read 0.2 ms
     300  host  live.update 1.2 ms 0 KB
     302  host  live.subscribe 0.7 ms
     303  host  live.update 5.0 ms 1 KB
     309  host  live.subscribe 0.0 ms
     309  host  live.subscribe 0.0 ms
     309  host  live.subscribe 0.0 ms
     320  host  live.subscribe 1.1 ms
     321  host  remote.answer 4.5 ms 0 KB
     322  worker fetch query 3.8 ms 2 KB
     322  host  live.subscribe 0.2 ms
     322  worker fetch query 11.1 ms 106 KB
     322  host  live.subscribe 0.2 ms
     322  host  remote.answer 13.3 ms 77 KB
     322  host  slice.subscribe 11.2 ms n=1
     322  host  remote.answer 17.3 ms 0 KB
     322  worker fetch query 17.0 ms 2 KB
     322  host  live.subscribe 0.1 ms
     322  worker fetch query 21.9 ms 105 KB
     322  host  live.subscribe 0.1 ms
     322  host  remote.answer 23.6 ms 77 KB
     322  host  remote.answer 25.5 ms 0 KB
     322  worker fetch query 25.0 ms 2 KB
     322  host  live.subscribe 0.1 ms
     322  host  remote.answer 31.3 ms 75 KB
     322  worker fetch query 14.1 ms 2 KB
     322  worker fetch query 30.0 ms 103 KB
     322  host  live.subscribe 0.0 ms
     322  host  live.subscribe 0.1 ms
     322  host  remote.answer 14.4 ms 0 KB
     322  host  remote.answer 43.7 ms 76 KB
     322  worker fetch query 42.5 ms 104 KB
     322  host  live.subscribe 0.1 ms
     322  host  remote.answer 32.2 ms 0 KB
     322  worker fetch query 31.6 ms 2 KB
     322  worker fetch query 37.1 ms 104 KB
     322  host  live.subscribe 0.0 ms
     322  host  remote.answer 38.5 ms 76 KB
     333  host  slice.awaitRemote 33.6 ms
     336  host  live.update 0.7 ms 78 KB
     346  host  live.update 0.3 ms 78 KB
     354  host  live.update 0.3 ms 76 KB
     361  host  live.update 0.6 ms 77 KB
     366  host  live.update 0.4 ms 77 KB
     367  host  slice.fetch 93.1 ms n=1673
     367  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 76.7 ms 2616 KB
     460  host  slice.encode 4.4 ms n=1673 2133 KB
     464  host  slice.hydrate 36.7 ms n=1673
     464  host  step.p1 0.2 ms
     464  host  ingest 36.6 ms n=9 busy 27 ms
     465  host  step.p1 3.1 ms
     469  host  step.p1 3.5 ms
     473  host  step.p1 3.0 ms
     477  host  step.p1 1.1 ms
     479  host  step.p1 0.1 ms
     479  host  step.p1 3.8 ms
     484  host  step.p1 3.9 ms
     489  host  step.p1 0.0 ms
     489  host  step.p1 3.5 ms
     493  host  step.p1 3.3 ms
     498  host  step.p1 0.0 ms
     498  host  step.p1 1.9 ms
     505  host  live.read 0.0 ms
     637  page  first paint of the screen
     813  host  flush 62.5 ms n=1683
     815  host  step.p2 4.9 ms
     820  host  step.p2 3.2 ms
     823  host  step.p2 3.2 ms
     827  host  step.p2 3.0 ms
     830  host  step.p2 3.0 ms
     833  host  step.p2 3.1 ms
     836  host  step.p2 3.0 ms
     839  host  step.p2 3.0 ms
     842  host  step.p2 3.0 ms
     845  host  step.p2 3.0 ms
     848  host  step.p2 3.0 ms
     851  host  step.p2 3.0 ms
     854  host  step.p2 3.0 ms
     857  host  step.p2 3.0 ms
     860  host  step.p2 2.7 ms
     863  host  step.p2 0.3 ms
     863  host  step.p2 2.1 ms
     865  host  step.p2 0.7 ms
     866  host  step.p2 0.8 ms
     867  host  step.p2 0.5 ms
     867  host  step.p2 1.1 ms
     868  host  step.p2 1.1 ms
     869  host  step.p2 1.0 ms
```

server-cold switch to Product Design, 5,000 issues:

```text
       2  host  live.update 0.4 ms 78 KB
       7  host  slice.awaitRemote 15.0 ms
       8  host  live.update 0.3 ms 78 KB
      13  host  live.update 0.3 ms 78 KB
      18  host  live.update 0.2 ms 77 KB
      22  host  live.update 0.2 ms 78 KB
      22  host  slice.fetch 86.8 ms n=1669
      22  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 72.1 ms 2616 KB
      36  page  first paint of the screen
     109  host  slice.encode 3.6 ms n=1669 2134 KB
     113  host  step.p1 0.1 ms
     113  host  ingest 26.9 ms n=7 busy 21 ms
     113  host  slice.hydrate 26.9 ms n=1669
     113  host  step.p1 3.3 ms
     117  host  step.p1 3.0 ms
     121  host  step.p1 0.0 ms
     121  host  step.p1 3.1 ms
     125  host  step.p1 3.0 ms
     128  host  step.p1 0.0 ms
     128  host  step.p1 3.1 ms
     133  host  step.p1 3.2 ms
     137  host  step.p1 0.0 ms
     137  host  step.p1 1.8 ms
     144  host  live.read 0.0 ms
     450  host  flush 57.9 ms n=1669
     451  host  step.p2 3.1 ms
     454  host  step.p2 3.1 ms
     457  host  step.p2 3.1 ms
     460  host  step.p2 3.0 ms
     463  host  step.p2 3.2 ms
     467  host  step.p2 3.1 ms
     470  host  step.p2 3.1 ms
     473  host  step.p2 3.1 ms
     476  host  step.p2 3.0 ms
     479  host  step.p2 3.0 ms
     482  host  step.p2 3.0 ms
     485  host  step.p2 3.0 ms
     488  host  step.p2 3.0 ms
     493  host  step.p2 3.0 ms
     498  host  step.p2 0.7 ms
     499  host  step.p2 0.0 ms
     499  host  step.p2 2.1 ms
     501  host  step.p2 0.0 ms
     501  host  step.p2 0.3 ms
     502  host  step.p2 0.7 ms
     502  host  step.p2 0.9 ms
     503  host  step.p2 0.8 ms
     504  host  step.p2 0.8 ms
```

server-cold switch to Cloud Platform, 5,000 issues:

```text
      11  host  live.update 0.5 ms 78 KB
      18  host  slice.awaitRemote 23.9 ms
      19  host  live.update 0.4 ms 78 KB
      27  host  live.update 0.3 ms 77 KB
      36  host  live.update 0.3 ms 78 KB
      41  host  live.update 0.3 ms 78 KB
      42  host  slice.fetch 79.6 ms n=1667
      42  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 63.3 ms 2611 KB
      51  page  first paint of the screen
     121  host  slice.encode 3.6 ms n=1667 2130 KB
     125  host  slice.hydrate 29.4 ms n=1667
     125  host  ingest 29.2 ms n=7 busy 20 ms
     126  host  step.p1 0.1 ms
     126  host  step.p1 3.0 ms
     130  host  step.p1 3.0 ms
     134  host  step.p1 0.0 ms
     134  host  step.p1 3.1 ms
     138  host  step.p1 3.1 ms
     143  host  step.p1 0.0 ms
     143  host  step.p1 3.0 ms
     147  host  step.p1 3.4 ms
     151  host  step.p1 0.0 ms
     151  host  step.p1 1.7 ms
     157  host  live.read 0.0 ms
     464  host  flush 50.2 ms n=1667
     465  host  step.p2 3.1 ms
     468  host  step.p2 3.1 ms
     471  host  step.p2 3.2 ms
     474  host  step.p2 3.1 ms
     477  host  step.p2 3.0 ms
     480  host  step.p2 3.1 ms
     484  host  step.p2 3.0 ms
     487  host  step.p2 3.0 ms
     490  host  step.p2 3.0 ms
     493  host  step.p2 3.0 ms
     496  host  step.p2 3.0 ms
     499  host  step.p2 3.0 ms
     502  host  step.p2 3.0 ms
     505  host  step.p2 1.1 ms
     506  host  step.p2 0.1 ms
     506  host  step.p2 1.9 ms
     508  host  step.p2 0.0 ms
     508  host  step.p2 0.3 ms
     508  host  step.p2 0.6 ms
     509  host  step.p2 0.8 ms
     509  host  step.p2 0.8 ms
     510  host  step.p2 0.9 ms
```

second load (OPFS replica), 5,000 issues:

```text
       1  page  html received
      53  page  DOMContentLoaded (main bundle ran)
      63  worker started
      69  worker fetch src-CiujMYd5.js 0.4 ms 49 KB
      70  worker fetch syncbase_wasm_bg-DYA3NGHH.wasm 12.5 ms 2842 KB
      84  host  open.dirs 0.7 ms
      84  host  open 8.3 ms n=0
      84  host  open.restore 6.9 ms n=8
      92  worker fetch delta?lastSeq=16084&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
      94  host  live.subscribe 0.8 ms
      95  host  live.update 7.4 ms 1 KB
     104  host  live.subscribe 0.1 ms
     104  host  live.read 0.1 ms
     104  host  live.subscribe 0.0 ms
     105  host  live.subscribe 0.0 ms
     115  host  live.subscribe 0.6 ms
     116  host  live.subscribe 0.1 ms
     116  host  live.subscribe 0.0 ms
     116  host  live.subscribe 0.0 ms
     116  host  live.subscribe 0.0 ms
     116  host  live.subscribe 0.0 ms
     116  host  live.subscribe 0.0 ms
     116  host  live.subscribe 0.1 ms
     116  host  live.subscribe 0.1 ms
     116  host  live.subscribe 0.0 ms
     116  host  live.update 4.6 ms 79 KB
     121  host  live.update 3.3 ms 154 KB
     124  host  live.update 6.2 ms 77 KB
     131  host  live.update 1.2 ms 77 KB
     396  host  flush 2.5 ms n=0
     450  page  first paint of the screen
```

first load (empty replica), 5,000 issues, 4x CPU:

```text
      54  page  html received
     196  page  DOMContentLoaded (main bundle ran)
     237  worker started
     243  worker fetch src-CiujMYd5.js 0.9 ms 49 KB
     245  worker fetch syncbase_wasm_bg-DYA3NGHH.wasm 13.1 ms 2842 KB
     259  host  open.dirs 83.9 ms
     259  host  open 86.4 ms n=0
     343  host  open.restore 0.1 ms n=0
     346  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2.5 ms 3 KB
     346  host  bootstrap.fetch 2.9 ms n=10
     349  host  bootstrap.ingest 3.3 ms n=10
     355  host  live.read 0.4 ms
     355  host  live.update 1.1 ms 0 KB
     361  host  live.subscribe 0.7 ms
     362  host  live.update 4.9 ms 1 KB
     370  host  live.subscribe 0.0 ms
     371  host  live.subscribe 0.1 ms
     372  host  live.subscribe 0.1 ms
     413  host  live.subscribe 0.9 ms
     413  host  remote.answer 3.9 ms 0 KB
     414  worker fetch query 3.5 ms 2 KB
     414  host  live.subscribe 0.3 ms
     414  host  remote.answer 11.3 ms 77 KB
     414  worker fetch query 9.0 ms 106 KB
     414  host  live.subscribe 0.1 ms
     414  host  slice.subscribe 9.1 ms n=1
     414  host  remote.answer 16.0 ms 0 KB
     414  worker fetch query 15.7 ms 2 KB
     414  host  live.subscribe 0.1 ms
     414  worker fetch query 21.2 ms 105 KB
     414  host  live.subscribe 0.1 ms
     414  host  remote.answer 22.8 ms 77 KB
     414  worker fetch query 23.0 ms 2 KB
     414  host  live.subscribe 0.1 ms
     414  host  remote.answer 23.3 ms 0 KB
     414  host  remote.answer 30.0 ms 75 KB
     414  worker fetch query 12.6 ms 2 KB
     414  worker fetch query 28.9 ms 103 KB
     414  host  live.subscribe 0.1 ms
     414  host  remote.answer 12.8 ms 0 KB
     414  worker fetch query 53.7 ms 105 KB
     414  host  live.subscribe 0.0 ms
     414  host  live.subscribe 0.1 ms
     414  host  remote.answer 54.8 ms 76 KB
     414  worker fetch query 30.7 ms 2 KB
     414  worker fetch query 36.8 ms 104 KB
     414  host  live.subscribe 0.0 ms
     414  host  remote.answer 30.9 ms 0 KB
     414  host  remote.answer 38.2 ms 76 KB
     423  host  slice.awaitRemote 46.8 ms
     426  host  live.update 0.8 ms 79 KB
     437  host  live.update 0.4 ms 78 KB
     444  host  live.update 0.3 ms 76 KB
     453  host  live.update 0.4 ms 77 KB
     469  host  live.update 0.4 ms 78 KB
     470  host  slice.fetch 212.0 ms n=1673
     470  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 195.8 ms 2619 KB
     653  host  flush 7.9 ms n=10
     653  host  step.p2 2.2 ms
     656  host  step.p2 0.3 ms
     656  host  step.p2 0.2 ms
     657  host  step.p2 0.5 ms
     657  host  step.p2 0.2 ms
     657  host  step.p2 0.3 ms
     682  host  slice.encode 4.3 ms n=1673 2136 KB
     686  host  slice.hydrate 39.7 ms n=1673
     686  host  ingest 39.6 ms n=10 busy 29 ms
     686  host  step.p1 0.1 ms
     686  host  step.p1 3.2 ms
     691  host  step.p1 3.7 ms
     695  host  step.p1 3.2 ms
     699  host  step.p1 1.1 ms
     701  host  step.p1 0.0 ms
     701  host  step.p1 3.0 ms
     705  host  step.p1 4.0 ms
     711  host  step.p1 1.0 ms
     713  host  step.p1 0.1 ms
     713  host  step.p1 3.7 ms
     718  host  step.p1 3.7 ms
     723  host  step.p1 0.0 ms
     723  host  step.p1 2.0 ms
     731  host  live.read 0.0 ms
     738  page  first paint of the screen
    1036  host  flush 33.7 ms n=1673
    1036  host  step.p2 3.1 ms
    1039  host  step.p2 3.0 ms
    1042  host  step.p2 3.0 ms
    1045  host  step.p2 3.0 ms
    1048  host  step.p2 3.0 ms
    1051  host  step.p2 3.0 ms
    1054  host  step.p2 3.0 ms
    1057  host  step.p2 2.5 ms
    1060  host  step.p2 0.2 ms
    1060  host  step.p2 1.5 ms
    1062  host  step.p2 0.0 ms
    1062  host  step.p2 0.2 ms
    1062  host  step.p2 0.5 ms
    1062  host  step.p2 0.8 ms
    1063  host  step.p2 0.9 ms
    1064  host  step.p2 1.0 ms
```

server-cold switch to Product Design, 5,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.3 ms
       1  worker fetch query 5.5 ms 105 KB
       1  host  remote.answer 6.7 ms 76 KB
       2  worker fetch query 6.9 ms 2 KB
       2  worker fetch query 16.1 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 7.4 ms 0 KB
       2  host  slice.subscribe 16.1 ms n=1
       2  host  remote.answer 17.1 ms 77 KB
       2  worker fetch query 17.5 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 17.7 ms 0 KB
       2  host  remote.answer 23.9 ms 77 KB
       2  worker fetch query 22.7 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 24.6 ms 0 KB
       2  worker fetch query 11.5 ms 105 KB
       2  worker fetch query 24.4 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 12.5 ms 77 KB
       2  worker fetch query 29.2 ms 104 KB
       2  worker fetch query 30.8 ms 2 KB
       2  worker fetch query 32.2 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 30.3 ms 76 KB
       2  host  remote.answer 31.5 ms 0 KB
       2  host  remote.answer 32.2 ms 0 KB
       8  host  live.update 0.3 ms 78 KB
      14  host  live.update 0.3 ms 78 KB
      18  host  slice.awaitRemote 16.6 ms
      19  host  live.update 0.3 ms 78 KB
      26  host  live.update 0.2 ms 78 KB
      32  host  live.update 0.2 ms 77 KB
      34  host  slice.fetch 88.6 ms n=1669
      34  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 72.6 ms 2616 KB
      91  page  first paint of the screen
     123  host  slice.encode 3.7 ms n=1669 2134 KB
     127  host  ingest 28.0 ms n=7 busy 21 ms
     127  host  slice.hydrate 28.0 ms n=1669
     127  host  step.p1 0.0 ms
     127  host  step.p1 3.5 ms
     131  host  step.p1 3.2 ms
     135  host  step.p1 0.2 ms
     135  host  step.p1 3.0 ms
     139  host  step.p1 3.3 ms
     143  host  step.p1 0.0 ms
     143  host  step.p1 3.1 ms
     147  host  step.p1 3.1 ms
     152  host  step.p1 0.0 ms
     152  host  step.p1 1.8 ms
     158  host  live.read 0.1 ms
     463  host  flush 31.1 ms n=1669
     463  host  step.p2 3.0 ms
     466  host  step.p2 3.1 ms
     469  host  step.p2 3.0 ms
     472  host  step.p2 3.0 ms
     475  host  step.p2 3.0 ms
     478  host  step.p2 3.0 ms
     481  host  step.p2 1.5 ms
     484  host  step.p2 0.1 ms
     486  host  step.p2 1.5 ms
     488  host  step.p2 0.0 ms
     488  host  step.p2 0.3 ms
     488  host  step.p2 0.5 ms
     489  host  step.p2 0.8 ms
     489  host  step.p2 0.6 ms
     490  host  step.p2 0.8 ms
```

server-cold switch to Cloud Platform, 5,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.2 ms
       1  host  remote.answer 6.4 ms 77 KB
       1  worker fetch query 5.3 ms 106 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 7.0 ms 0 KB
       1  worker fetch query 6.7 ms 2 KB
       1  host  live.subscribe 0.1 ms
       1  worker fetch query 16.0 ms 105 KB
       1  worker fetch query 17.4 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 16.8 ms 77 KB
       1  host  slice.subscribe 17.3 ms n=1
       1  host  remote.answer 17.5 ms 0 KB
       1  worker fetch query 21.9 ms 104 KB
       1  worker fetch query 23.5 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 22.9 ms 76 KB
       1  host  remote.answer 23.6 ms 0 KB
       1  worker fetch query 11.2 ms 105 KB
       1  worker fetch query 32.3 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 12.2 ms 77 KB
       1  host  remote.answer 30.2 ms 76 KB
       1  host  remote.answer 32.4 ms 0 KB
       1  worker fetch query 29.1 ms 105 KB
       1  worker fetch query 30.8 ms 2 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 30.9 ms 0 KB
       7  host  live.update 0.4 ms 78 KB
      14  host  live.update 0.3 ms 78 KB
      18  host  live.update 0.2 ms 78 KB
      18  host  slice.awaitRemote 15.4 ms
      24  host  live.update 0.2 ms 77 KB
      32  host  live.update 0.4 ms 78 KB
      34  host  slice.fetch 102.7 ms n=1667
      34  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 85.5 ms 2611 KB
      94  page  first paint of the screen
     137  host  slice.encode 3.7 ms n=1667 2130 KB
     140  host  ingest 29.7 ms n=7 busy 21 ms
     140  host  slice.hydrate 29.7 ms n=1667
     141  host  step.p1 0.1 ms
     142  host  step.p1 3.3 ms
     146  host  step.p1 3.2 ms
     150  host  step.p1 0.1 ms
     150  host  step.p1 3.1 ms
     154  host  step.p1 3.2 ms
     158  host  step.p1 0.0 ms
     158  host  step.p1 3.1 ms
     163  host  step.p1 3.3 ms
     167  host  step.p1 0.0 ms
     167  host  step.p1 1.8 ms
     173  host  live.read 0.0 ms
     481  host  flush 26.9 ms n=1667
     481  host  step.p2 3.0 ms
     484  host  step.p2 3.0 ms
     487  host  step.p2 3.0 ms
     490  host  step.p2 3.0 ms
     493  host  step.p2 3.0 ms
     496  host  step.p2 3.1 ms
     499  host  step.p2 1.2 ms
     501  host  step.p2 0.1 ms
     501  host  step.p2 1.4 ms
     502  host  step.p2 0.1 ms
     502  host  step.p2 0.1 ms
     502  host  step.p2 0.5 ms
     503  host  step.p2 0.7 ms
     503  host  step.p2 0.6 ms
     504  host  step.p2 0.7 ms
```

second load (OPFS replica), 5,000 issues, 4x CPU:

```text
       1  page  html received
     122  page  DOMContentLoaded (main bundle ran)
     160  worker started
     166  worker fetch src-CiujMYd5.js 0.4 ms 49 KB
     167  worker fetch syncbase_wasm_bg-DYA3NGHH.wasm 12.7 ms 2842 KB
     180  host  open.dirs 0.8 ms
     180  host  open 6.6 ms n=0
     181  host  open.restore 5.2 ms n=2
     188  worker fetch delta?lastSeq=34867&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.5 ms 0 KB
     197  host  live.subscribe 1.0 ms
     198  host  live.update 8.1 ms 1 KB
     206  host  live.read 0.0 ms
     209  host  live.subscribe 0.0 ms
     211  host  live.subscribe 0.0 ms
     211  host  live.subscribe 0.0 ms
     254  host  live.subscribe 0.7 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.1 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.1 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.update 4.3 ms 79 KB
     260  host  live.update 4.3 ms 232 KB
     264  host  live.update 1.2 ms 77 KB
     488  host  flush 0.8 ms n=0
     591  page  first paint of the screen
```
