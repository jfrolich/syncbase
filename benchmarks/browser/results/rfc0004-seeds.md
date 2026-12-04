# Chrome benchmark: rfc0004-seeds

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 37.4 (35.4 to 38.5) **fail** | n/a | 33.7 (30.2 to 35.5) **fail** | 55.9 |
| status change: optimistic paint (the new status in the click's frame) p95 | < 16 ms | 20.6 (18.2 to 22.9) **fail** | n/a | 19.3 (15.9 to 21.0) **fail** | 40.0 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 32.5 (27.3 to 35.0) **fail** | 34.7 | 35.8 (20.5 to 38.9) **fail** | 33.8 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 34.7 (33.9 to 43.7) **fail** | n/a | 34.8 (31.8 to 43.1) **fail** | 50.8 |
| search keystroke: key to paint p95 | < 33 ms | 41.1 (38.4 to 45.9) **fail** | n/a | 32.5 (28.4 to 33.6) **fail** | 34.0 |
| title edit: key to paint p95 | < 16 ms | 8.1 (7.4 to 8.6) pass | n/a | 8.7 (8.6 to 9.1) pass | 8.5 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 0.00) pass | n/a | 0.00 (0.00 to 4.0) **fail** | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | n/a | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | n/a | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 6.6 (6.4 to 8.7) | n/a | 6.7 (6.0 to 10.6) | 6.5 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | n/a | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 1.0 (0.60 to 1.1) pass | n/a | 0.60 (0.50 to 0.90) pass | 0.60 |
| host update, 50-row view: React render + commit p95 | reported | 3.6 (2.8 to 3.9) | n/a | 6.5 (5.4 to 7.7) | 6.4 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 6.0 (5.7 to 6.2) **fail** | n/a | 2.0 (1.6 to 2.2) pass | 8.5 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 3.8 (3.8 to 3.8) | n/a | 3.4 (3.2 to 3.8) | 13.1 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 2.0 | 0.00 (0.00 to 0.00) pass | 1.0 |
| first load: longest main-thread task (trace) | reported | 23.4 (22.9 to 24.1) | 91.6 | 22.0 (21.8 to 22.6) | 88.1 |
| first load: time to first screen | reported | 640 (545 to 673) | 829 | 584 (582 to 606) | 757 |
| first load: time until interactive | reported | 640 (545 to 673) | 829 | 584 (582 to 606) | 757 |
| second load (OPFS): time to first screen | reported | 470 (465 to 478) | n/a | 460 (456 to 461) | 586 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | n/a | 0.00 (0.00 to 0.00) pass | 0.00 |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 25.6 (25.5 to 25.8) | n/a | 15.5 (15.4 to 15.5) | 15.5 |
| worker JS heap (MB) | reported | 2.3 (2.2 to 2.3) | n/a | 2.0 (2.0 to 2.0) | 1.9 |
| worker ArrayBuffer backing store (MB) | reported | 0.30 (0.30 to 0.30) | n/a | 0.30 (0.30 to 0.30) | 0.30 |
| worker WebAssembly memory, the engine (MB) | < 150 MB | 248 (245 to 254) **fail** | n/a | 36.5 (36.4 to 36.5) pass | 43.5 |
| screen changes during the hand-over to local results (first load and server-cold switches) | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| slice fetches during the cold switches | 0 | 0.00 (0.00 to 0.00) | n/a | 0.00 (0.00 to 0.00) | 0.00 |
| worker WebAssembly growth over the cold switches (MB) | 8 at most | 0.00 (0.00 to 0.00) | n/a | 0.00 (0.00 to 0.00) | 0.00 |
| server-cold view switch (the team's issues not local yet) | reported | 85.9 (84.1 to 88.9) | 148 | 50.9 (47.0 to 52.3) | 89.2 |

Page heap, 50,000 minus 5,000 issues: 10.2 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 33.7 | 37.4 |
| view switch, preloaded p95 (ms) | 35.8 | 32.5 |
| search keystroke p95 (ms) | 32.5 | 41.1 |
| title edit p95 (ms) | 8.7 | 8.1 |
| host update, 50-row view, script p95 (ms) | 0.60 | 1.0 |
| host update, 2,500-row view, script p95 (ms) | 2.0 | 6.0 |
| page JS heap (MB) | 15.5 | 25.6 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2520 rows; 50000:4: 50-row view n/a rows, 2,500-row view n/a rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view 2 rows, 2,500-row view 533 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues:

```text
       2  page  html received
      54  page  DOMContentLoaded (main bundle ran)
      71  worker started
      79  worker fetch src-D0QXdHo0.js 0.5 ms 49 KB
      81  worker fetch syncbase_wasm_bg-CZaEFuzc.wasm 9.0 ms 2806 KB
      92  host  open.dirs 80.5 ms
      92  host  open 87.4 ms n=0
     173  host  open.restore 0.6 ms n=0
     180  host  bootstrap.fetch 14.3 ms n=10
     180  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 13.2 ms 3 KB
     194  host  bootstrap.ingest 3.7 ms n=10
     203  host  live.read 0.3 ms
     204  host  live.update 1.0 ms 0 KB
     207  host  live.subscribe 0.7 ms
     208  host  live.update 4.9 ms 1 KB
     214  host  live.subscribe 0.0 ms
     214  host  live.subscribe 0.0 ms
     215  host  live.subscribe 0.0 ms
     228  host  live.subscribe 1.1 ms
     228  host  remote.answer 8.5 ms 0 KB
     229  worker fetch query 7.9 ms 2 KB
     229  host  live.subscribe 0.2 ms
     229  host  remote.answer 23.2 ms 77 KB
     229  worker fetch query 20.8 ms 106 KB
     229  host  live.subscribe 0.1 ms
     229  host  slice.subscribe 25.2 ms n=1
     229  worker fetch query 49.7 ms 2 KB
     229  host  live.subscribe 0.2 ms
     229  host  remote.answer 49.9 ms 0 KB
     229  worker fetch query 58.1 ms 105 KB
     229  host  live.subscribe 0.1 ms
     229  host  remote.answer 59.3 ms 77 KB
     229  host  remote.answer 62.7 ms 0 KB
     229  worker fetch query 62.5 ms 2 KB
     229  host  live.subscribe 0.1 ms
     229  worker fetch query 45.7 ms 2 KB
     229  worker fetch query 71.3 ms 103 KB
     229  host  live.subscribe 0.0 ms
     229  host  live.subscribe 0.1 ms
     229  host  remote.answer 40.6 ms 76 KB
     229  host  remote.answer 46.0 ms 0 KB
     229  host  remote.answer 72.7 ms 75 KB
     230  worker fetch query 38.7 ms 104 KB
     230  worker fetch query 76.6 ms 2 KB
     230  host  live.subscribe 0.0 ms
     230  host  live.subscribe 0.1 ms
     230  host  remote.answer 76.9 ms 0 KB
     230  worker fetch query 86.7 ms 104 KB
     230  host  remote.answer 88.0 ms 76 KB
     253  host  live.update 0.9 ms 78 KB
     254  host  slice.awaitRemote 64.1 ms
     270  host  live.update 0.4 ms 77 KB
     289  host  live.update 0.3 ms 78 KB
     302  host  live.update 0.4 ms 76 KB
     318  host  live.update 0.3 ms 77 KB
     318  host  slice.fetch 777.4 ms n=16673
     319  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 616.4 ms 26126 KB
     501  host  flush 13.6 ms n=10
     501  host  step.p2 2.3 ms
     504  host  step.p2 0.4 ms
     504  host  step.p2 0.3 ms
     504  host  step.p2 0.5 ms
     505  host  step.p2 0.2 ms
     505  host  step.p2 0.3 ms
     545  page  first paint of the screen
    1096  host  slice.encode 40.5 ms n=16673 21313 KB
    1136  host  slice.hydrate 430.5 ms n=16673
    1136  host  ingest 430.4 ms n=76 busy 244 ms
    1138  host  step.p1 0.2 ms
    1139  host  step.p1 3.1 ms
    1143  host  step.p1 3.9 ms
    1147  host  step.p1 3.5 ms
    1151  host  step.p1 2.1 ms
    1154  host  step.p1 0.0 ms
    1154  host  step.p1 3.0 ms
    1158  host  step.p1 3.2 ms
    1162  host  step.p1 1.8 ms
    1164  host  step.p1 0.0 ms
    1164  host  step.p1 3.3 ms
    1168  host  step.p1 3.3 ms
    1172  host  step.p1 0.0 ms
    1172  host  step.p1 3.5 ms
    1176  host  step.p1 3.5 ms
    1180  host  step.p1 0.0 ms
    1180  host  step.p1 3.5 ms
    1184  host  step.p1 3.4 ms
    1188  host  step.p1 0.1 ms
    1189  host  step.p1 3.3 ms
    1193  host  step.p1 3.3 ms
    1197  host  step.p1 0.0 ms
    1197  host  step.p1 3.4 ms
    1201  host  step.p1 3.3 ms
    1205  host  step.p1 0.1 ms
    1205  host  step.p1 3.6 ms
    1209  host  step.p1 3.3 ms
    1213  host  step.p1 0.1 ms
    1213  host  step.p1 3.4 ms
    1217  host  step.p1 3.4 ms
    1222  host  step.p1 0.1 ms
    1222  host  step.p1 3.8 ms
    1226  host  step.p1 3.3 ms
    1230  host  step.p1 0.2 ms
    1231  host  step.p1 3.7 ms
    1236  host  step.p1 3.5 ms
    1241  host  step.p1 0.0 ms
    1241  host  step.p1 3.5 ms
    1245  host  step.p1 3.5 ms
    1249  host  step.p1 0.0 ms
    1249  host  step.p1 3.5 ms
    1254  host  step.p1 3.5 ms
    1258  host  step.p1 0.2 ms
    1258  host  step.p1 3.5 ms
    1262  host  step.p1 3.7 ms
    1266  host  step.p1 0.0 ms
    1267  host  step.p1 3.0 ms
    1270  host  step.p1 3.5 ms
    1275  host  step.p1 0.9 ms
    1276  host  step.p1 0.0 ms
    1276  host  step.p1 3.5 ms
    1280  host  step.p1 3.6 ms
    1285  host  step.p1 0.0 ms
    1285  host  step.p1 3.7 ms
    1289  host  step.p1 3.6 ms
    1294  host  step.p1 0.1 ms
    1294  host  step.p1 3.6 ms
    1298  host  step.p1 3.8 ms
    1302  host  flush 311.4 ms n=9216
    1303  host  step.p1 0.1 ms
    1303  host  step.p2 3.0 ms
    1306  host  step.p1 3.4 ms
    1310  host  step.p2 3.0 ms
    1313  host  step.p1 3.5 ms
    1318  host  step.p2 3.0 ms
    1321  host  step.p1 0.1 ms
    1321  host  step.p2 3.0 ms
    1324  host  step.p1 3.7 ms
    1328  host  step.p2 3.0 ms
    1331  host  step.p1 3.6 ms
    1336  host  step.p2 3.0 ms
    1339  host  step.p1 0.1 ms
    1339  host  step.p2 3.0 ms
    1342  host  step.p1 3.8 ms
    1348  host  step.p2 3.0 ms
    1351  host  step.p1 3.0 ms
    1355  host  step.p2 3.1 ms
    1358  host  step.p1 0.8 ms
    1360  host  step.p2 3.1 ms
    1363  host  step.p1 0.1 ms
    1363  host  step.p2 3.0 ms
    1366  host  step.p1 3.0 ms
    1370  host  step.p2 3.0 ms
    1373  host  step.p1 3.0 ms
    1377  host  step.p2 3.0 ms
    1380  host  step.p1 2.2 ms
    1383  host  step.p2 3.0 ms
    1386  host  step.p1 0.1 ms
    1386  host  step.p2 3.0 ms
    1389  host  step.p1 3.1 ms
    1393  host  step.p2 3.0 ms
    1396  host  step.p1 3.8 ms
    1401  host  step.p2 3.0 ms
    1404  host  step.p1 1.0 ms
    1406  host  step.p2 3.0 ms
    1409  host  step.p1 0.0 ms
    1409  host  step.p2 3.1 ms
    1412  host  step.p1 3.3 ms
    1416  host  step.p2 3.0 ms
    1419  host  step.p1 3.0 ms
    1423  host  step.p2 3.1 ms
    1426  host  step.p1 1.0 ms
    1428  host  step.p2 3.0 ms
    1431  host  step.p1 0.1 ms
    1432  host  step.p2 3.0 ms
    1435  host  step.p1 3.0 ms
    1439  host  step.p2 3.0 ms
    1442  host  step.p1 3.0 ms
    1446  host  step.p2 3.1 ms
    1449  host  step.p1 2.0 ms
    1452  host  step.p2 3.0 ms
    1455  host  step.p1 0.0 ms
    1455  host  step.p2 3.0 ms
    1458  host  step.p1 3.9 ms
    1462  host  step.p2 2.3 ms
    1465  host  step.p1 3.1 ms
    1469  host  step.p2 2.0 ms
    1471  host  step.p1 0.9 ms
    1473  host  step.p2 0.0 ms
    1473  host  step.p1 0.2 ms
    1473  host  step.p2 0.0 ms
    1473  host  step.p1 3.5 ms
    1477  host  step.p2 0.0 ms
    1477  host  step.p1 3.5 ms
    1482  host  step.p2 0.1 ms
    1482  host  step.p1 0.0 ms
    1482  host  step.p2 3.0 ms
    1485  host  step.p1 3.6 ms
    1489  host  step.p2 3.0 ms
    1492  host  step.p1 3.6 ms
    1497  host  step.p2 0.3 ms
    1497  host  step.p1 0.1 ms
```

server-cold switch to Product Design, 50,000 issues:

```text
       3  host  live.update 0.3 ms 77 KB
      11  host  slice.awaitRemote 38.2 ms
      13  host  live.update 0.3 ms 78 KB
      23  host  live.update 0.3 ms 78 KB
      39  host  live.update 0.3 ms 77 KB
      49  host  live.update 0.2 ms 78 KB
      50  host  slice.fetch 727.7 ms n=16669
      50  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 568.3 ms 26088 KB
      57  page  first paint of the screen
     777  host  slice.encode 36.4 ms n=16669 21276 KB
     814  host  ingest 369.1 ms n=68 busy 215 ms
     814  host  slice.hydrate 369.1 ms n=16669
     817  host  step.p1 0.1 ms
     817  host  step.p1 3.3 ms
     821  host  step.p1 3.0 ms
     824  host  step.p1 0.0 ms
     824  host  step.p1 3.0 ms
     828  host  step.p1 3.1 ms
     832  host  step.p1 0.0 ms
     832  host  step.p1 3.1 ms
     835  host  step.p1 3.2 ms
     839  host  step.p1 0.0 ms
     839  host  step.p1 3.1 ms
     843  host  step.p1 3.2 ms
     846  host  step.p1 0.1 ms
     846  host  step.p1 3.1 ms
     850  host  step.p1 3.1 ms
     854  host  step.p1 0.1 ms
     854  host  step.p1 3.1 ms
     857  host  step.p1 3.0 ms
     861  host  step.p1 0.0 ms
     861  host  step.p1 3.2 ms
     865  host  step.p1 3.1 ms
     868  host  step.p1 0.1 ms
     869  host  step.p1 3.3 ms
     872  host  step.p1 3.2 ms
     876  host  step.p1 0.0 ms
     876  host  step.p1 3.1 ms
     880  host  step.p1 3.1 ms
     884  host  step.p1 0.0 ms
     884  host  step.p1 3.1 ms
     887  host  step.p1 3.2 ms
     891  host  step.p1 0.1 ms
     891  host  step.p1 3.1 ms
     895  host  step.p1 3.1 ms
     899  host  step.p1 0.0 ms
     899  host  step.p1 3.1 ms
     902  host  step.p1 3.2 ms
     906  host  step.p1 0.1 ms
     906  host  step.p1 3.2 ms
     910  host  step.p1 3.2 ms
     914  host  step.p1 0.1 ms
     914  host  step.p1 3.1 ms
     918  host  step.p1 3.1 ms
     922  host  step.p1 0.1 ms
     922  host  step.p1 3.5 ms
     926  host  step.p1 3.2 ms
     930  host  step.p1 0.1 ms
     930  host  step.p1 3.1 ms
     934  host  step.p1 3.2 ms
     938  host  step.p1 0.1 ms
     938  host  step.p1 3.2 ms
     942  host  step.p1 3.2 ms
     946  host  step.p1 0.1 ms
     946  host  step.p1 3.2 ms
     950  host  step.p1 3.3 ms
     954  host  step.p1 0.0 ms
     954  host  step.p1 3.2 ms
     958  host  step.p1 3.1 ms
     962  host  step.p1 0.1 ms
     962  host  step.p1 3.1 ms
     966  host  step.p1 3.2 ms
     970  host  step.p1 0.0 ms
     970  host  step.p2 3.0 ms
     970  host  flush 288.8 ms n=10240
     973  host  step.p1 3.6 ms
     977  host  step.p2 3.0 ms
     980  host  step.p1 2.3 ms
     983  host  step.p2 3.0 ms
     986  host  step.p1 0.0 ms
     986  host  step.p2 3.1 ms
     989  host  step.p1 3.1 ms
     993  host  step.p2 3.1 ms
     996  host  step.p1 3.3 ms
    1000  host  step.p2 3.0 ms
    1003  host  step.p1 0.0 ms
    1003  host  step.p2 3.1 ms
    1006  host  step.p1 3.2 ms
    1011  host  step.p2 3.0 ms
    1014  host  step.p1 3.2 ms
    1018  host  step.p2 3.1 ms
    1021  host  step.p1 0.0 ms
    1021  host  step.p2 3.0 ms
    1024  host  step.p1 3.2 ms
    1028  host  step.p2 3.0 ms
    1031  host  step.p1 3.3 ms
    1035  host  step.p2 3.0 ms
    1038  host  step.p1 0.0 ms
    1038  host  step.p2 3.0 ms
    1041  host  step.p1 3.4 ms
    1046  host  step.p2 3.0 ms
    1049  host  step.p1 3.2 ms
    1053  host  step.p2 3.0 ms
    1056  host  step.p1 0.0 ms
    1056  host  step.p2 3.0 ms
    1059  host  step.p1 3.3 ms
    1063  host  step.p2 3.0 ms
    1066  host  step.p1 3.3 ms
    1070  host  step.p2 3.0 ms
    1073  host  step.p1 0.0 ms
    1073  host  step.p2 3.1 ms
    1077  host  step.p1 3.3 ms
    1081  host  step.p2 3.0 ms
    1084  host  step.p1 3.5 ms
    1088  host  step.p2 3.0 ms
    1091  host  step.p1 0.0 ms
    1091  host  step.p2 3.0 ms
    1094  host  step.p1 3.3 ms
    1099  host  step.p2 3.0 ms
    1102  host  step.p1 3.1 ms
    1106  host  step.p2 3.0 ms
    1109  host  step.p1 2.2 ms
    1112  host  step.p2 3.0 ms
    1115  host  step.p1 0.1 ms
    1115  host  step.p2 3.0 ms
    1118  host  step.p1 3.2 ms
    1122  host  step.p2 3.0 ms
    1125  host  step.p1 3.1 ms
    1129  host  step.p2 2.8 ms
    1132  host  step.p1 2.0 ms
    1135  host  step.p2 1.6 ms
    1137  host  step.p1 0.0 ms
    1137  host  step.p2 0.0 ms
    1137  host  step.p1 3.3 ms
    1141  host  step.p2 0.0 ms
    1141  host  step.p1 3.6 ms
    1145  host  step.p2 0.0 ms
    1145  host  step.p1 0.0 ms
    1145  host  step.p2 0.1 ms
    1146  host  step.p1 3.8 ms
    1150  host  step.p2 3.0 ms
    1153  host  step.p1 3.7 ms
    1158  host  step.p2 3.0 ms
    1161  host  step.p1 0.0 ms
    1161  host  step.p2 0.4 ms
    1162  host  step.p1 3.7 ms
    1166  host  step.p2 0.1 ms
    1166  host  step.p1 3.9 ms
    1171  host  step.p2 0.0 ms
    1171  host  step.p1 0.0 ms
    1171  host  step.p2 3.0 ms
    1174  host  step.p1 3.5 ms
    1179  host  step.p2 3.0 ms
    1182  host  step.p1 0.4 ms
    1186  host  step.p2 0.6 ms
    1190  host  live.read 0.1 ms
    1190  host  step.p2 0.0 ms
    1190  host  step.p2 0.1 ms
    1190  host  step.p2 3.0 ms
    1193  host  step.p2 3.0 ms
    1196  host  step.p2 3.0 ms
    1199  host  step.p2 3.0 ms
    1202  host  step.p2 3.0 ms
    1205  host  step.p2 3.0 ms
    1208  host  step.p2 3.0 ms
    1211  host  step.p2 2.6 ms
    1214  host  step.p2 0.1 ms
    1214  host  step.p2 0.1 ms
    1214  host  step.p2 2.3 ms
    1217  host  step.p2 0.0 ms
    1217  host  step.p2 0.9 ms
    1217  host  step.p2 0.9 ms
    1218  host  step.p2 0.1 ms
    1218  host  step.p2 0.4 ms
    1219  host  step.p2 0.1 ms
    1219  host  step.p2 3.6 ms
    1223  host  step.p2 3.0 ms
    1226  host  step.p2 0.5 ms
    1226  host  step.p2 0.3 ms
    1226  host  step.p2 0.5 ms
    1227  host  step.p2 0.3 ms
    1227  host  step.p2 0.7 ms
    1228  host  step.p2 0.7 ms
    1229  host  step.p2 0.9 ms
    1230  host  step.p2 0.8 ms
    1230  host  step.p2 0.9 ms
    1231  host  step.p2 0.8 ms
    1232  host  step.p2 0.9 ms
    1233  host  step.p2 0.7 ms
    1234  host  step.p2 1.0 ms
    1235  host  step.p2 0.9 ms
    1236  host  step.p2 1.1 ms
    1237  host  step.p2 1.4 ms
    1238  host  step.p2 0.7 ms
    1493  host  flush 132.2 ms n=6429
    1494  host  step.p2 3.2 ms
    1497  host  step.p2 3.1 ms
    1500  host  step.p2 3.1 ms
    1504  host  step.p2 3.0 ms
    1507  host  step.p2 3.1 ms
```

server-cold switch to Cloud Platform, 50,000 issues:

```text
      13  host  live.update 0.5 ms 78 KB
      25  host  slice.awaitRemote 42.6 ms
      27  host  live.update 0.5 ms 78 KB
      39  host  live.update 0.3 ms 77 KB
      56  host  live.update 0.3 ms 78 KB
      67  host  live.update 0.4 ms 78 KB
      68  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 564.8 ms 26125 KB
      68  host  slice.fetch 718.0 ms n=16667
      86  page  first paint of the screen
     786  host  slice.encode 33.4 ms n=16667 21313 KB
     819  host  slice.hydrate 386.6 ms n=16667
     819  host  ingest 386.5 ms n=69 busy 223 ms
     821  host  step.p1 0.0 ms
     821  host  step.p1 3.6 ms
     825  host  step.p1 3.2 ms
     829  host  step.p1 0.0 ms
     831  host  step.p1 3.5 ms
     838  host  step.p1 3.2 ms
     842  host  step.p1 0.1 ms
     842  host  step.p1 3.1 ms
     845  host  step.p1 3.2 ms
     849  host  step.p1 0.0 ms
     849  host  step.p1 3.4 ms
     853  host  step.p1 3.3 ms
     857  host  step.p1 0.0 ms
     857  host  step.p1 3.3 ms
     861  host  step.p1 3.3 ms
     865  host  step.p1 0.0 ms
     865  host  step.p1 3.3 ms
     868  host  step.p1 3.4 ms
     872  host  step.p1 0.0 ms
     872  host  step.p1 3.4 ms
     876  host  step.p1 3.5 ms
     880  host  step.p1 0.0 ms
     880  host  step.p1 3.5 ms
     885  host  step.p1 3.3 ms
     888  host  step.p1 0.1 ms
     889  host  step.p1 3.3 ms
     893  host  step.p1 3.3 ms
     896  host  step.p1 0.1 ms
     896  host  step.p1 3.3 ms
     900  host  step.p1 3.2 ms
     904  host  step.p1 0.0 ms
     904  host  step.p1 3.4 ms
     908  host  step.p1 3.4 ms
     912  host  step.p1 0.0 ms
     912  host  step.p1 3.4 ms
     916  host  step.p1 3.4 ms
     920  host  step.p1 0.1 ms
     920  host  step.p1 3.3 ms
     924  host  step.p1 3.3 ms
     928  host  step.p1 0.0 ms
     930  host  step.p1 3.5 ms
     934  host  step.p1 3.3 ms
     938  host  step.p1 0.0 ms
     938  host  step.p1 3.7 ms
     942  host  step.p1 3.3 ms
     946  host  step.p1 0.0 ms
     946  host  step.p1 3.3 ms
     950  host  step.p1 3.3 ms
     954  host  step.p1 0.0 ms
     954  host  step.p1 3.4 ms
     959  host  step.p1 3.3 ms
     963  host  step.p1 0.0 ms
     963  host  step.p1 3.5 ms
     967  host  step.p1 3.5 ms
     971  host  step.p1 0.0 ms
     971  host  step.p1 3.5 ms
     976  host  step.p1 3.4 ms
     980  host  step.p1 0.0 ms
     980  host  step.p1 3.3 ms
     984  host  step.p1 3.4 ms
     988  host  step.p1 0.0 ms
     988  host  step.p2 3.0 ms
     988  host  flush 283.3 ms n=10240
     991  host  step.p1 3.1 ms
     995  host  step.p2 3.0 ms
     998  host  step.p1 3.2 ms
    1002  host  step.p2 3.0 ms
    1005  host  step.p1 0.0 ms
    1005  host  step.p2 3.0 ms
    1008  host  step.p1 3.3 ms
    1013  host  step.p2 3.0 ms
    1016  host  step.p1 3.3 ms
    1020  host  step.p2 3.0 ms
    1023  host  step.p1 0.0 ms
    1023  host  step.p2 3.0 ms
    1026  host  step.p1 3.3 ms
    1031  host  step.p2 3.0 ms
    1034  host  step.p1 3.3 ms
    1038  host  step.p2 3.0 ms
    1041  host  step.p1 0.0 ms
    1041  host  step.p2 3.0 ms
    1044  host  step.p1 3.4 ms
    1048  host  step.p2 3.0 ms
    1051  host  step.p1 3.5 ms
    1056  host  step.p2 3.0 ms
    1059  host  step.p1 0.1 ms
    1059  host  step.p2 3.0 ms
    1062  host  step.p1 3.4 ms
    1066  host  step.p2 3.0 ms
    1069  host  step.p1 3.5 ms
    1074  host  step.p2 3.0 ms
    1077  host  step.p1 0.0 ms
    1077  host  step.p2 3.0 ms
    1080  host  step.p1 3.5 ms
    1084  host  step.p2 3.0 ms
    1087  host  step.p1 3.4 ms
    1092  host  step.p2 3.0 ms
    1095  host  step.p1 0.0 ms
    1095  host  step.p2 3.0 ms
    1098  host  step.p1 3.5 ms
    1103  host  step.p2 3.0 ms
    1106  host  step.p1 3.4 ms
    1110  host  step.p2 3.0 ms
    1113  host  step.p1 0.0 ms
    1113  host  step.p2 3.0 ms
    1116  host  step.p1 3.6 ms
    1121  host  step.p2 3.0 ms
    1124  host  step.p1 3.4 ms
    1128  host  step.p2 3.0 ms
    1131  host  step.p1 0.0 ms
    1131  host  step.p2 3.0 ms
    1134  host  step.p1 3.0 ms
    1138  host  step.p2 3.0 ms
    1141  host  step.p1 3.8 ms
    1146  host  step.p2 3.1 ms
    1149  host  step.p1 1.1 ms
    1151  host  step.p2 3.0 ms
    1154  host  step.p1 0.1 ms
    1155  host  step.p2 0.1 ms
    1155  host  step.p1 3.1 ms
    1159  host  step.p2 1.7 ms
    1160  host  step.p1 3.4 ms
    1165  host  step.p2 0.2 ms
    1165  host  step.p1 0.8 ms
    1167  host  step.p2 0.2 ms
    1167  host  step.p1 0.0 ms
    1167  host  step.p2 0.0 ms
    1167  host  step.p1 3.6 ms
    1172  host  step.p2 0.0 ms
    1172  host  step.p1 3.9 ms
    1177  host  step.p2 3.0 ms
    1180  host  step.p1 0.0 ms
    1180  host  step.p2 3.0 ms
    1183  host  step.p1 3.4 ms
    1187  host  step.p2 0.1 ms
    1187  host  step.p1 3.1 ms
    1191  host  step.p2 0.1 ms
    1191  host  step.p1 1.0 ms
    1193  host  step.p2 0.1 ms
    1193  host  step.p1 0.0 ms
    1193  host  step.p2 3.0 ms
    1196  host  step.p1 3.7 ms
    1201  host  step.p2 3.0 ms
    1204  host  step.p1 0.4 ms
    1210  host  step.p2 0.5 ms
    1212  host  live.read 0.0 ms
    1212  host  step.p2 0.1 ms
    1212  host  step.p2 0.1 ms
    1212  host  step.p2 3.0 ms
    1215  host  step.p2 3.0 ms
    1218  host  step.p2 3.0 ms
    1221  host  step.p2 3.0 ms
    1224  host  step.p2 3.0 ms
    1227  host  step.p2 3.0 ms
    1230  host  step.p2 3.0 ms
    1233  host  step.p2 0.8 ms
    1234  host  step.p2 0.1 ms
    1234  host  step.p2 0.1 ms
    1234  host  step.p2 2.2 ms
    1236  host  step.p2 0.0 ms
    1236  host  step.p2 0.7 ms
    1237  host  step.p2 0.7 ms
    1238  host  step.p2 0.0 ms
    1238  host  step.p2 0.3 ms
    1238  host  step.p2 0.2 ms
    1238  host  step.p2 3.6 ms
    1242  host  step.p2 2.7 ms
    1245  host  step.p2 0.4 ms
    1245  host  step.p2 0.3 ms
    1246  host  step.p2 0.3 ms
    1246  host  step.p2 0.4 ms
    1246  host  step.p2 0.5 ms
    1247  host  step.p2 0.7 ms
    1247  host  step.p2 0.8 ms
    1248  host  step.p2 0.7 ms
    1249  host  step.p2 0.8 ms
    1250  host  step.p2 0.8 ms
    1251  host  step.p2 0.8 ms
    1251  host  step.p2 0.8 ms
    1252  host  step.p2 0.8 ms
    1253  host  step.p2 0.8 ms
    1254  host  step.p2 1.0 ms
    1255  host  step.p2 1.2 ms
    1256  host  step.p2 0.5 ms
    1516  host  flush 132.7 ms n=6427
    1516  host  step.p2 3.2 ms
    1520  host  step.p2 3.1 ms
    1523  host  step.p2 3.1 ms
```

second load (OPFS replica), 50,000 issues:

```text
       2  page  html received
      54  page  DOMContentLoaded (main bundle ran)
      63  worker started
      69  worker fetch src-D0QXdHo0.js 1.5 ms 49 KB
      71  worker fetch syncbase_wasm_bg-CZaEFuzc.wasm 16.3 ms 2806 KB
      89  host  open.dirs 0.7 ms
      89  host  open 22.0 ms n=0
      89  host  open.restore 19.2 ms n=12
     111  worker fetch delta?lastSeq=126814&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
     113  host  live.subscribe 0.9 ms
     114  host  live.update 7.5 ms 1 KB
     123  host  live.subscribe 0.0 ms
     123  host  live.read 0.0 ms
     123  host  live.subscribe 0.0 ms
     124  host  live.subscribe 0.1 ms
     134  host  live.subscribe 0.8 ms
     135  host  live.subscribe 0.1 ms
     135  host  live.subscribe 0.0 ms
     135  host  live.subscribe 0.0 ms
     135  host  live.subscribe 0.0 ms
     135  host  live.subscribe 0.0 ms
     135  host  live.subscribe 0.0 ms
     135  host  live.subscribe 0.0 ms
     135  host  live.subscribe 0.1 ms
     135  host  live.subscribe 0.0 ms
     135  host  live.update 8.0 ms 79 KB
     143  host  live.update 3.3 ms 78 KB
     146  host  live.update 3.6 ms 76 KB
     150  host  live.update 9.2 ms 77 KB
     160  host  live.update 4.1 ms 78 KB
     412  host  flush 2.7 ms n=0
     470  page  first paint of the screen
```

first load (empty replica), 50,000 issues, 4x CPU:

```text
      67  page  html received
     278  page  DOMContentLoaded (main bundle ran)
     320  worker started
     326  worker fetch src-D0QXdHo0.js 0.8 ms 49 KB
     328  worker fetch syncbase_wasm_bg-CZaEFuzc.wasm 14.3 ms 2806 KB
     343  host  open.dirs 81.6 ms
     343  host  open 84.1 ms n=0
     424  host  open.restore 0.2 ms n=0
     427  host  bootstrap.fetch 3.6 ms n=10
     427  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 3.1 ms 3 KB
     430  host  bootstrap.ingest 3.2 ms n=10
     436  host  live.read 0.3 ms
     437  host  live.update 1.2 ms 0 KB
     443  host  live.subscribe 0.7 ms
     444  host  live.update 4.7 ms 1 KB
     451  host  live.subscribe 0.1 ms
     452  host  live.subscribe 0.0 ms
     454  host  live.subscribe 0.0 ms
     497  host  live.subscribe 1.0 ms
     498  host  remote.answer 5.7 ms 0 KB
     498  worker fetch query 5.3 ms 2 KB
     498  host  live.subscribe 0.2 ms
     499  worker fetch query 20.5 ms 106 KB
     499  host  live.subscribe 0.1 ms
     499  host  remote.answer 22.6 ms 77 KB
     499  worker fetch query 30.3 ms 2 KB
     499  host  live.subscribe 0.2 ms
     499  host  slice.subscribe 20.7 ms n=1
     499  host  remote.answer 30.4 ms 0 KB
     499  worker fetch query 39.6 ms 105 KB
     499  worker fetch query 44.2 ms 2 KB
     499  host  live.subscribe 0.0 ms
     499  host  live.subscribe 0.1 ms
     499  host  remote.answer 41.2 ms 77 KB
     499  host  remote.answer 44.4 ms 0 KB
     499  host  remote.answer 57.1 ms 75 KB
     499  worker fetch query 55.9 ms 103 KB
     499  host  live.subscribe 0.1 ms
     499  worker fetch query 26.4 ms 2 KB
     499  worker fetch query 132.1 ms 105 KB
     499  host  live.subscribe 0.0 ms
     499  host  live.subscribe 0.1 ms
     499  host  remote.answer 26.6 ms 0 KB
     499  host  remote.answer 133.4 ms 76 KB
     499  worker fetch query 59.9 ms 2 KB
     499  worker fetch query 71.1 ms 104 KB
     499  host  live.subscribe 0.0 ms
     499  host  remote.answer 60.1 ms 0 KB
     499  host  remote.answer 72.4 ms 76 KB
     519  host  slice.awaitRemote 113.6 ms
     522  host  live.update 0.7 ms 79 KB
     540  host  live.update 0.3 ms 78 KB
     556  host  live.update 0.4 ms 76 KB
     572  host  live.update 0.3 ms 78 KB
     633  host  live.update 0.3 ms 78 KB
     633  host  slice.fetch 2881.2 ms n=16673
     633  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2714.7 ms 26131 KB
     744  host  flush 7.7 ms n=10
     744  host  step.p2 2.2 ms
     747  host  step.p2 0.3 ms
     747  host  step.p2 0.4 ms
     747  host  step.p2 0.5 ms
     748  host  step.p2 0.2 ms
     748  host  step.p2 0.3 ms
     829  page  first paint of the screen
    3514  host  slice.encode 40.0 ms n=16673 21318 KB
```

server-cold switch to Product Design, 50,000 issues, 4x CPU:

```text
      -1  host  step.p1 3.7 ms
       4  host  step.p2 2.7 ms
       7  host  live.subscribe 0.2 ms
       7  worker fetch query 11.1 ms 104 KB
       7  host  remote.answer 30.9 ms 76 KB
       7  host  live.subscribe 0.1 ms
       7  worker fetch query 14.4 ms 2 KB
       7  worker fetch query 42.7 ms 105 KB
       7  host  live.subscribe 0.1 ms
       7  host  remote.answer 30.8 ms 0 KB
       7  host  slice.subscribe 43.9 ms n=1
       7  host  remote.answer 45.6 ms 77 KB
       7  host  live.subscribe 0.1 ms
       7  worker fetch query 47.3 ms 2 KB
       7  worker fetch query 59.8 ms 105 KB
       7  worker fetch query 66.8 ms 2 KB
       7  host  live.subscribe 0.0 ms
       7  host  live.subscribe 0.1 ms
       7  host  remote.answer 47.5 ms 0 KB
       7  host  remote.answer 60.8 ms 76 KB
       7  host  remote.answer 74.8 ms 0 KB
       8  worker fetch query 29.6 ms 105 KB
       8  worker fetch query 90.0 ms 2 KB
       8  host  live.subscribe 0.0 ms
       8  host  live.subscribe 0.1 ms
       8  host  remote.answer 38.1 ms 77 KB
       8  host  remote.answer 98.0 ms 0 KB
       8  worker fetch query 79.4 ms 104 KB
       8  worker fetch query 84.6 ms 2 KB
       8  host  live.subscribe 0.0 ms
       8  host  live.subscribe 0.1 ms
       8  host  remote.answer 87.9 ms 76 KB
       8  host  remote.answer 94.8 ms 0 KB
       8  host  step.p1 3.4 ms
      13  host  step.p2 1.5 ms
      14  host  step.p1 1.0 ms
      16  host  step.p2 0.3 ms
      17  host  step.p1 0.0 ms
      17  host  step.p2 0.4 ms
      17  host  step.p1 3.8 ms
      22  host  step.p2 0.6 ms
      23  host  step.p1 0.5 ms
      31  host  step.p2 1.0 ms
      36  host  step.p2 1.0 ms
      38  host  live.update 3.2 ms 77 KB
      41  host  step.p2 1.0 ms
      43  host  step.p2 1.0 ms
      44  host  step.p2 1.0 ms
      46  host  live.update 0.2 ms 78 KB
      46  host  step.p2 0.9 ms
      47  host  step.p2 1.0 ms
      48  host  step.p2 0.7 ms
      49  host  step.p2 1.1 ms
      50  host  step.p2 1.3 ms
      51  host  slice.awaitRemote 54.6 ms
      51  host  step.p2 0.2 ms
      53  host  live.update 0.4 ms 78 KB
      57  host  live.read 0.1 ms
      69  host  live.update 0.3 ms 78 KB
      73  host  flush 148.2 ms n=8225
      73  host  step.p2 3.0 ms
      76  host  step.p2 3.0 ms
      79  host  step.p2 3.0 ms
      82  host  step.p2 3.0 ms
      85  host  step.p2 3.0 ms
      88  host  step.p2 3.0 ms
      92  host  step.p2 3.0 ms
      96  host  live.update 0.3 ms 77 KB
      96  host  step.p2 3.0 ms
      99  host  step.p2 3.0 ms
     103  host  step.p2 3.0 ms
     106  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 611.3 ms 26088 KB
     106  host  step.p2 3.0 ms
     106  host  slice.fetch 776.6 ms n=16669
     109  host  step.p2 3.0 ms
     112  host  step.p2 3.0 ms
     115  host  step.p2 3.1 ms
     118  host  step.p2 3.0 ms
     121  host  step.p2 3.0 ms
     124  host  step.p2 3.0 ms
     127  host  step.p2 3.1 ms
     130  host  step.p2 3.0 ms
     133  host  step.p2 3.0 ms
     136  host  step.p2 3.0 ms
     139  host  step.p2 3.0 ms
     142  host  step.p2 3.1 ms
     145  host  step.p2 3.0 ms
     148  page  first paint of the screen
     148  host  step.p2 3.0 ms
     151  host  step.p2 1.3 ms
     153  host  step.p2 1.9 ms
     155  host  step.p2 0.0 ms
     155  host  step.p2 0.1 ms
     155  host  step.p2 0.1 ms
     155  host  step.p2 3.0 ms
     158  host  step.p2 2.4 ms
     160  host  step.p2 3.0 ms
     163  host  step.p2 2.6 ms
     166  host  step.p2 0.2 ms
     166  host  step.p2 0.1 ms
     166  host  step.p2 3.0 ms
     169  host  step.p2 3.0 ms
     172  host  step.p2 3.0 ms
     175  host  step.p2 3.0 ms
     178  host  step.p2 3.0 ms
     181  host  step.p2 3.0 ms
     184  host  step.p2 1.1 ms
     185  host  step.p2 0.1 ms
     185  host  step.p2 0.1 ms
     185  host  step.p2 2.1 ms
     188  host  step.p2 0.0 ms
     188  host  step.p2 0.7 ms
     188  host  step.p2 0.5 ms
     189  host  step.p2 0.3 ms
     189  host  step.p2 0.6 ms
     190  host  step.p2 3.2 ms
     193  host  step.p2 2.7 ms
     196  host  step.p2 0.3 ms
     196  host  step.p2 0.5 ms
     197  host  step.p2 0.6 ms
     197  host  step.p2 0.8 ms
     198  host  step.p2 0.9 ms
     199  host  step.p2 1.1 ms
     200  host  step.p2 1.2 ms
     201  host  step.p2 1.3 ms
     203  host  step.p2 1.1 ms
     204  host  step.p2 1.1 ms
     205  host  step.p2 1.0 ms
     206  host  step.p2 1.6 ms
     207  host  step.p2 1.3 ms
     221  host  flush 0.1 ms n=0
     221  host  flush 0.0 ms n=0
     221  host  flush 0.1 ms n=0
     882  host  slice.encode 37.2 ms n=16669 21276 KB
     920  host  ingest 382.7 ms n=71 busy 223 ms
     920  host  slice.hydrate 382.8 ms n=16669
     923  host  step.p1 0.2 ms
     923  host  step.p1 3.2 ms
     927  host  step.p1 3.1 ms
     930  host  step.p1 0.1 ms
     930  host  step.p1 3.1 ms
     934  host  step.p1 3.1 ms
     938  host  step.p1 0.1 ms
     938  host  step.p1 3.1 ms
     941  host  step.p1 3.1 ms
     945  host  step.p1 0.1 ms
     945  host  step.p1 3.1 ms
     949  host  step.p1 3.4 ms
     952  host  step.p1 0.1 ms
     952  host  step.p1 3.2 ms
     956  host  step.p1 3.3 ms
     960  host  step.p1 0.0 ms
     960  host  step.p1 3.3 ms
     964  host  step.p1 3.4 ms
     968  host  step.p1 0.0 ms
     968  host  step.p1 3.4 ms
     971  host  step.p1 3.3 ms
     975  host  step.p1 0.1 ms
     975  host  step.p1 3.5 ms
     979  host  step.p1 3.3 ms
     983  host  step.p1 0.0 ms
     983  host  step.p1 3.2 ms
     987  host  step.p1 3.0 ms
     991  host  step.p1 0.1 ms
     991  host  step.p1 3.2 ms
     994  host  step.p1 3.1 ms
     998  host  step.p1 0.0 ms
     998  host  step.p1 3.3 ms
    1002  host  step.p1 3.2 ms
    1006  host  step.p1 0.0 ms
    1006  host  step.p1 3.5 ms
    1010  host  step.p1 3.4 ms
    1014  host  step.p1 0.0 ms
    1014  host  step.p1 3.3 ms
    1018  host  step.p1 3.3 ms
    1022  host  step.p1 0.0 ms
    1022  host  step.p1 3.3 ms
    1026  host  step.p1 3.2 ms
    1030  host  step.p1 0.1 ms
    1030  host  step.p1 3.5 ms
    1034  host  step.p1 3.1 ms
    1038  host  step.p1 0.0 ms
    1038  host  step.p1 3.2 ms
    1042  host  step.p1 3.2 ms
    1046  host  step.p1 0.1 ms
    1046  host  step.p1 3.2 ms
    1050  host  step.p1 3.2 ms
    1054  host  step.p1 0.0 ms
    1054  host  step.p1 3.4 ms
    1058  host  step.p1 3.3 ms
    1062  host  step.p1 0.0 ms
    1062  host  step.p1 3.3 ms
    1066  host  step.p1 3.3 ms
    1070  host  step.p1 0.0 ms
    1070  host  step.p1 3.3 ms
    1074  host  step.p1 3.4 ms
    1078  host  flush 292.5 ms n=10240
    1078  host  step.p1 0.0 ms
    1078  host  step.p2 3.1 ms
    1081  host  step.p1 3.0 ms
```

server-cold switch to Cloud Platform, 50,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.2 ms
       1  host  remote.answer 11.3 ms 77 KB
       1  worker fetch query 10.1 ms 106 KB
       1  worker fetch query 13.3 ms 2 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 13.4 ms 0 KB
       1  worker fetch query 22.2 ms 105 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  slice.subscribe 22.4 ms n=1
       1  host  remote.answer 23.4 ms 77 KB
       1  worker fetch query 26.5 ms 2 KB
       1  worker fetch query 37.7 ms 104 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 26.7 ms 0 KB
       1  host  remote.answer 38.6 ms 76 KB
       1  worker fetch query 41.8 ms 2 KB
       1  worker fetch query 45.7 ms 2 KB
       1  worker fetch query 72.9 ms 105 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 42.1 ms 0 KB
       1  host  remote.answer 45.9 ms 0 KB
       1  host  remote.answer 74.0 ms 77 KB
       1  worker fetch query 57.7 ms 105 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 58.7 ms 77 KB
       2  worker fetch query 61.6 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 61.8 ms 0 KB
      12  host  live.update 0.4 ms 78 KB
      24  host  slice.awaitRemote 52.5 ms
      25  host  live.update 0.3 ms 78 KB
      40  host  live.update 0.3 ms 77 KB
      60  host  live.update 0.3 ms 78 KB
      76  host  live.update 0.4 ms 78 KB
      76  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 778.3 ms 26125 KB
      76  host  slice.fetch 940.1 ms n=16667
     109  page  first paint of the screen
    1016  host  slice.encode 39.9 ms n=16667 21313 KB
    1056  host  ingest 409.7 ms n=71 busy 240 ms
    1056  host  slice.hydrate 409.7 ms n=16667
    1059  host  step.p1 0.0 ms
    1059  host  step.p1 3.4 ms
    1063  host  step.p1 3.4 ms
    1067  host  step.p1 0.0 ms
    1067  host  step.p1 3.4 ms
    1071  host  step.p1 3.5 ms
    1075  host  step.p1 0.0 ms
    1075  host  step.p1 3.3 ms
    1079  host  step.p1 3.4 ms
    1083  host  step.p1 0.0 ms
    1083  host  step.p1 3.5 ms
    1087  host  step.p1 3.6 ms
    1091  host  step.p1 0.0 ms
    1091  host  step.p1 3.5 ms
    1096  host  step.p1 3.5 ms
    1100  host  step.p1 0.1 ms
    1100  host  step.p1 3.5 ms
    1104  host  step.p1 3.6 ms
    1108  host  step.p1 0.0 ms
    1108  host  step.p1 3.6 ms
    1112  host  step.p1 3.6 ms
    1117  host  step.p1 0.0 ms
    1117  host  step.p1 3.8 ms
    1121  host  step.p1 3.6 ms
    1125  host  step.p1 0.0 ms
    1125  host  step.p1 3.6 ms
    1130  host  step.p1 3.5 ms
    1134  host  step.p1 0.0 ms
    1134  host  step.p1 3.5 ms
    1138  host  step.p1 3.6 ms
    1142  host  step.p1 0.1 ms
    1142  host  step.p1 3.6 ms
    1147  host  step.p1 3.6 ms
    1151  host  step.p1 0.0 ms
    1151  host  step.p1 3.6 ms
    1156  host  step.p1 3.5 ms
    1160  host  step.p1 0.0 ms
    1160  host  step.p1 3.6 ms
    1164  host  step.p1 3.5 ms
    1169  host  step.p1 0.0 ms
    1169  host  step.p1 3.5 ms
    1173  host  step.p1 3.4 ms
    1177  host  step.p1 0.1 ms
    1177  host  step.p1 3.8 ms
    1182  host  step.p1 3.5 ms
    1186  host  step.p1 0.0 ms
    1186  host  step.p1 3.5 ms
    1190  host  step.p1 3.6 ms
    1195  host  step.p1 0.1 ms
    1195  host  step.p1 3.6 ms
    1199  host  step.p1 3.6 ms
    1204  host  step.p1 0.1 ms
    1204  host  step.p1 3.6 ms
    1208  host  step.p1 3.6 ms
    1212  host  step.p1 0.1 ms
    1212  host  step.p1 3.5 ms
    1217  host  step.p1 3.6 ms
    1221  host  step.p1 0.0 ms
    1221  host  step.p1 3.6 ms
    1226  host  step.p1 3.6 ms
    1230  host  step.p1 0.0 ms
    1230  host  step.p2 3.0 ms
    1230  host  flush 306.5 ms n=10240
    1233  host  step.p1 3.3 ms
    1237  host  step.p2 3.0 ms
    1240  host  step.p1 3.4 ms
    1245  host  step.p2 3.0 ms
    1248  host  step.p1 0.0 ms
    1248  host  step.p2 3.0 ms
    1251  host  step.p1 3.4 ms
    1255  host  step.p2 3.0 ms
    1258  host  step.p1 3.5 ms
    1263  host  step.p2 3.0 ms
    1266  host  step.p1 0.1 ms
    1266  host  step.p2 3.0 ms
    1269  host  step.p1 3.5 ms
    1273  host  step.p2 3.1 ms
    1276  host  step.p1 3.5 ms
    1281  host  step.p2 3.0 ms
    1284  host  step.p1 0.0 ms
    1284  host  step.p2 3.0 ms
    1287  host  step.p1 3.6 ms
    1291  host  step.p2 3.0 ms
    1294  host  step.p1 3.8 ms
    1299  host  step.p2 3.0 ms
    1302  host  step.p1 0.1 ms
    1302  host  step.p2 3.0 ms
    1305  host  step.p1 3.7 ms
    1311  host  step.p2 3.0 ms
    1314  host  step.p1 3.6 ms
    1318  host  step.p2 3.0 ms
    1321  host  step.p1 0.0 ms
    1321  host  step.p2 3.0 ms
    1324  host  step.p1 3.7 ms
    1329  host  step.p2 3.0 ms
    1332  host  step.p1 3.6 ms
    1337  host  step.p2 3.0 ms
    1340  host  step.p1 0.0 ms
    1340  host  step.p2 3.0 ms
    1343  host  step.p1 3.6 ms
    1348  host  step.p2 3.0 ms
    1351  host  step.p1 3.8 ms
    1356  host  step.p2 3.0 ms
    1359  host  step.p1 0.0 ms
    1359  host  step.p2 3.0 ms
    1362  host  step.p1 3.0 ms
    1366  host  step.p2 3.0 ms
    1369  host  step.p1 3.1 ms
    1373  host  step.p2 3.0 ms
    1376  host  step.p1 2.2 ms
    1380  host  step.p2 3.0 ms
    1383  host  step.p1 0.1 ms
    1383  host  step.p2 3.0 ms
    1386  host  step.p1 3.3 ms
    1390  host  step.p2 3.1 ms
    1393  host  step.p1 3.5 ms
    1398  host  step.p2 3.0 ms
    1401  host  step.p1 2.3 ms
    1405  host  step.p2 3.0 ms
    1408  host  step.p1 0.0 ms
    1408  host  step.p2 1.6 ms
    1409  host  step.p1 3.4 ms
    1414  host  step.p2 1.6 ms
    1416  host  step.p1 3.6 ms
    1420  host  step.p2 0.0 ms
    1420  host  step.p1 1.1 ms
    1423  host  step.p2 0.0 ms
    1423  host  step.p1 0.0 ms
    1423  host  step.p2 0.1 ms
    1423  host  step.p1 3.0 ms
    1427  host  step.p2 0.0 ms
    1427  host  step.p1 3.3 ms
    1431  host  step.p2 3.0 ms
    1434  host  step.p1 2.0 ms
    1437  host  step.p2 3.0 ms
    1440  host  step.p1 0.0 ms
    1440  host  step.p2 0.5 ms
    1441  host  step.p1 3.2 ms
    1445  host  step.p2 0.0 ms
    1445  host  step.p1 3.2 ms
    1449  host  step.p2 0.0 ms
    1449  host  step.p1 2.2 ms
    1452  host  step.p2 3.0 ms
    1455  host  step.p1 0.0 ms
    1456  host  step.p2 3.0 ms
    1459  host  step.p1 3.9 ms
    1464  host  step.p2 0.6 ms
    1464  host  step.p1 0.5 ms
    1470  host  step.p2 0.2 ms
    1472  host  step.p2 0.1 ms
    1472  host  live.read 0.0 ms
    1472  host  step.p2 3.0 ms
    1475  host  step.p2 3.0 ms
    1478  host  step.p2 3.0 ms
    1481  host  step.p2 3.0 ms
    1484  host  step.p2 3.0 ms
    1487  host  step.p2 3.0 ms
```

first load (empty replica), 5,000 issues:

```text
      44  page  html received
     106  page  DOMContentLoaded (main bundle ran)
     121  worker started
     127  worker fetch src-D0QXdHo0.js 0.9 ms 49 KB
     129  worker fetch syncbase_wasm_bg-CZaEFuzc.wasm 12.1 ms 2806 KB
     142  host  open.dirs 86.3 ms
     142  host  open 89.3 ms n=0
     228  host  open.restore 0.4 ms n=0
     231  host  bootstrap.fetch 6.7 ms n=10
     231  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 6.2 ms 3 KB
     238  host  bootstrap.ingest 3.1 ms n=10
     243  host  live.read 0.3 ms
     243  host  live.update 1.1 ms 0 KB
     246  host  live.subscribe 0.7 ms
     246  host  live.update 5.0 ms 1 KB
     252  host  live.subscribe 0.0 ms
     252  host  live.subscribe 0.0 ms
     252  host  live.subscribe 0.0 ms
     263  host  live.subscribe 1.0 ms
     264  host  remote.answer 4.2 ms 0 KB
     264  worker fetch query 3.8 ms 2 KB
     264  host  live.subscribe 0.2 ms
     264  worker fetch query 10.4 ms 106 KB
     264  host  remote.answer 12.6 ms 77 KB
     264  worker fetch query 16.3 ms 2 KB
     264  host  live.subscribe 0.1 ms
     264  host  slice.subscribe 10.7 ms n=1
     264  host  remote.answer 16.7 ms 0 KB
     264  host  live.subscribe 0.2 ms
     264  host  remote.answer 23.3 ms 77 KB
     264  worker fetch query 21.5 ms 105 KB
     264  worker fetch query 24.3 ms 2 KB
     264  host  live.subscribe 0.0 ms
     264  host  live.subscribe 0.2 ms
     264  host  remote.answer 24.5 ms 0 KB
     265  worker fetch query 29.4 ms 103 KB
     265  host  remote.answer 30.6 ms 75 KB
     265  worker fetch query 13.0 ms 2 KB
     265  worker fetch query 42.4 ms 104 KB
     265  host  live.subscribe 0.0 ms
     265  host  live.subscribe 0.1 ms
     265  host  remote.answer 13.5 ms 0 KB
     265  host  remote.answer 43.6 ms 76 KB
     265  worker fetch query 31.0 ms 2 KB
     265  worker fetch query 36.3 ms 104 KB
     265  host  live.subscribe 0.0 ms
     265  host  live.subscribe 0.0 ms
     265  host  remote.answer 31.1 ms 0 KB
     265  host  remote.answer 37.7 ms 76 KB
     275  host  slice.awaitRemote 34.0 ms
     277  host  live.update 0.7 ms 78 KB
     288  host  live.update 0.4 ms 78 KB
     295  host  live.update 0.4 ms 76 KB
     303  host  live.update 0.4 ms 77 KB
     308  host  live.update 0.4 ms 77 KB
     309  host  slice.fetch 94.0 ms n=1673
     309  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 77.7 ms 2616 KB
     403  host  slice.encode 4.2 ms n=1673 2133 KB
     407  host  slice.hydrate 36.4 ms n=1673
     407  host  step.p1 0.1 ms
     407  host  ingest 36.2 ms n=9 busy 27 ms
     408  host  step.p1 3.0 ms
     412  host  step.p1 3.6 ms
     416  host  step.p1 3.1 ms
     420  host  step.p1 1.1 ms
     422  host  step.p1 0.0 ms
     422  host  step.p1 3.8 ms
     427  host  step.p1 3.7 ms
     432  host  step.p1 0.0 ms
     432  host  step.p1 3.2 ms
     436  host  step.p1 3.3 ms
     440  host  step.p1 0.0 ms
     440  host  step.p1 1.9 ms
     447  host  live.read 0.0 ms
     584  page  first paint of the screen
     755  host  flush 55.9 ms n=1683
     757  host  step.p2 6.6 ms
     764  host  step.p2 3.0 ms
     767  host  step.p2 3.1 ms
     770  host  step.p2 3.1 ms
     773  host  step.p2 3.0 ms
     776  host  step.p2 3.1 ms
     779  host  step.p2 3.1 ms
     783  host  step.p2 3.0 ms
     786  host  step.p2 3.1 ms
     789  host  step.p2 3.1 ms
     792  host  step.p2 3.0 ms
     795  host  step.p2 3.0 ms
     798  host  step.p2 1.7 ms
     799  host  step.p2 0.3 ms
     800  host  step.p2 1.9 ms
     802  host  step.p2 0.6 ms
     802  host  step.p2 0.7 ms
     803  host  step.p2 0.5 ms
     804  host  step.p2 1.0 ms
     805  host  step.p2 0.8 ms
     805  host  step.p2 0.9 ms
```

server-cold switch to Product Design, 5,000 issues:

```text
       0  host  live.update 0.2 ms 77 KB
       6  host  live.update 0.3 ms 78 KB
       7  host  slice.fetch 84.9 ms n=1669
       7  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 69.8 ms 2608 KB
      34  page  first paint of the screen
      92  host  slice.encode 3.3 ms n=1669 2126 KB
      95  host  step.p1 0.1 ms
      95  host  ingest 26.6 ms n=7 busy 20 ms
      95  host  slice.hydrate 26.6 ms n=1669
      95  host  step.p1 3.2 ms
      99  host  step.p1 2.8 ms
     103  host  step.p1 0.1 ms
     103  host  step.p1 3.5 ms
     107  host  step.p1 2.3 ms
     111  host  step.p1 0.0 ms
     111  host  step.p1 3.0 ms
     115  host  step.p1 3.0 ms
     119  host  step.p1 0.0 ms
     119  host  step.p1 1.6 ms
     125  host  live.read 0.0 ms
     432  host  flush 49.9 ms n=1669
     432  host  step.p2 3.2 ms
     436  host  step.p2 3.1 ms
     439  host  step.p2 3.0 ms
     442  host  step.p2 3.0 ms
     445  host  step.p2 3.0 ms
     448  host  step.p2 3.1 ms
     451  host  step.p2 3.0 ms
     454  host  step.p2 3.0 ms
     457  host  step.p2 3.0 ms
     460  host  step.p2 3.0 ms
     463  host  step.p2 3.0 ms
     466  host  step.p2 3.0 ms
     469  host  step.p2 0.5 ms
     470  host  step.p2 0.1 ms
     470  host  step.p2 1.9 ms
     472  host  step.p2 0.1 ms
     472  host  step.p2 0.4 ms
     472  host  step.p2 0.6 ms
     474  host  step.p2 1.0 ms
     477  host  step.p2 0.7 ms
     478  host  step.p2 0.8 ms
```

server-cold switch to Cloud Platform, 5,000 issues:

```text
       5  host  live.update 0.7 ms 78 KB
      13  host  slice.awaitRemote 23.8 ms
      15  host  live.update 0.5 ms 78 KB
      23  host  live.update 0.4 ms 77 KB
      31  host  live.update 0.4 ms 78 KB
      37  host  live.update 0.3 ms 78 KB
      37  host  slice.fetch 78.2 ms n=1667
      37  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 63.2 ms 2611 KB
      47  page  first paint of the screen
     115  host  slice.encode 3.6 ms n=1667 2130 KB
     119  host  slice.hydrate 28.5 ms n=1667
     119  host  ingest 28.4 ms n=7 busy 20 ms
     120  host  step.p1 0.0 ms
     121  host  step.p1 3.1 ms
     125  host  step.p1 2.9 ms
     128  host  step.p1 0.1 ms
     128  host  step.p1 3.6 ms
     133  host  step.p1 2.3 ms
     136  host  step.p1 0.0 ms
     136  host  step.p1 3.1 ms
     140  host  step.p1 3.2 ms
     145  host  step.p1 0.0 ms
     145  host  step.p1 1.6 ms
     150  host  live.read 0.0 ms
     459  host  flush 54.7 ms n=1667
     459  host  step.p2 3.1 ms
     462  host  step.p2 3.0 ms
     465  host  step.p2 3.0 ms
     468  host  step.p2 3.1 ms
     471  host  step.p2 3.1 ms
     474  host  step.p2 3.2 ms
     478  host  step.p2 3.0 ms
     481  host  step.p2 3.1 ms
     484  host  step.p2 3.0 ms
     487  host  step.p2 3.0 ms
     490  host  step.p2 3.0 ms
     493  host  step.p2 3.1 ms
     496  host  step.p2 3.0 ms
     499  host  step.p2 3.0 ms
     502  host  step.p2 1.8 ms
     504  host  step.p2 0.0 ms
     504  host  step.p2 2.1 ms
     506  host  step.p2 0.0 ms
     506  host  step.p2 0.3 ms
     506  host  step.p2 0.7 ms
     507  host  step.p2 0.8 ms
     508  host  step.p2 0.8 ms
     509  host  step.p2 0.9 ms
```

second load (OPFS replica), 5,000 issues:

```text
       1  page  html received
      54  page  DOMContentLoaded (main bundle ran)
      64  worker started
      70  worker fetch src-D0QXdHo0.js 0.5 ms 49 KB
      71  worker fetch syncbase_wasm_bg-CZaEFuzc.wasm 14.3 ms 2806 KB
      86  host  open.dirs 0.7 ms
      86  host  open 9.0 ms n=0
      87  host  open.restore 7.5 ms n=8
      95  worker fetch delta?lastSeq=16084&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
      97  host  live.subscribe 0.9 ms
      98  host  live.update 7.1 ms 1 KB
     106  host  live.subscribe 0.0 ms
     107  host  live.read 0.1 ms
     107  host  live.subscribe 0.0 ms
     107  host  live.subscribe 0.0 ms
     118  host  live.subscribe 0.5 ms
     118  host  live.subscribe 0.1 ms
     118  host  live.subscribe 0.0 ms
     118  host  live.subscribe 0.1 ms
     118  host  live.subscribe 0.1 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.update 4.7 ms 79 KB
     123  host  live.update 9.6 ms 232 KB
     133  host  live.update 1.2 ms 77 KB
     397  host  flush 2.6 ms n=0
     460  page  first paint of the screen
```

first load (empty replica), 5,000 issues, 4x CPU:

```text
      58  page  html received
     202  page  DOMContentLoaded (main bundle ran)
     246  worker started
     252  worker fetch src-D0QXdHo0.js 0.5 ms 49 KB
     253  worker fetch syncbase_wasm_bg-CZaEFuzc.wasm 13.6 ms 2806 KB
     268  host  open.dirs 79.3 ms
     268  host  open 81.8 ms n=0
     347  host  open.restore 0.2 ms n=0
     350  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2.6 ms 3 KB
     350  host  bootstrap.fetch 3.1 ms n=10
     353  host  bootstrap.ingest 3.3 ms n=10
     358  host  live.read 0.3 ms
     358  host  live.update 1.2 ms 0 KB
     365  host  live.subscribe 0.7 ms
     366  host  live.update 4.7 ms 1 KB
     373  host  live.subscribe 0.1 ms
     375  host  live.subscribe 0.0 ms
     376  host  live.subscribe 0.0 ms
     419  host  live.subscribe 0.9 ms
     419  worker fetch query 3.4 ms 2 KB
     419  host  remote.answer 3.7 ms 0 KB
     420  host  live.subscribe 0.3 ms
     420  worker fetch query 9.4 ms 106 KB
     420  host  remote.answer 11.5 ms 77 KB
     420  worker fetch query 16.1 ms 2 KB
     420  host  live.subscribe 0.0 ms
     420  host  live.subscribe 0.3 ms
     420  host  slice.subscribe 9.4 ms n=1
     420  host  remote.answer 16.3 ms 0 KB
     420  worker fetch query 21.3 ms 105 KB
     420  host  remote.answer 22.9 ms 77 KB
     420  worker fetch query 23.5 ms 2 KB
     420  worker fetch query 29.4 ms 103 KB
     420  host  live.subscribe 0.0 ms
     420  host  live.subscribe 0.0 ms
     420  host  live.subscribe 0.1 ms
     420  host  remote.answer 13.7 ms 0 KB
     420  host  remote.answer 23.6 ms 0 KB
     420  host  remote.answer 30.5 ms 75 KB
     420  worker fetch query 13.3 ms 2 KB
     420  host  live.subscribe 0.1 ms
     420  worker fetch query 31.5 ms 2 KB
     420  worker fetch query 54.5 ms 105 KB
     420  host  live.subscribe 0.0 ms
     420  host  live.subscribe 0.1 ms
     420  host  remote.answer 31.7 ms 0 KB
     420  host  remote.answer 55.7 ms 76 KB
     420  worker fetch query 37.2 ms 104 KB
     420  host  remote.answer 38.4 ms 76 KB
     429  host  slice.awaitRemote 47.3 ms
     432  host  live.update 0.7 ms 78 KB
     443  host  live.update 0.4 ms 78 KB
     451  host  live.update 0.3 ms 76 KB
     459  host  live.update 0.4 ms 77 KB
     476  host  live.update 0.4 ms 78 KB
     477  host  slice.fetch 212.1 ms n=1673
     477  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 195.6 ms 2619 KB
     657  host  flush 7.8 ms n=10
     658  host  step.p2 2.1 ms
     660  host  step.p2 0.4 ms
     661  host  step.p2 0.3 ms
     661  host  step.p2 0.6 ms
     662  host  step.p2 0.2 ms
     662  host  step.p2 0.2 ms
     689  host  slice.encode 4.4 ms n=1673 2136 KB
     693  host  ingest 39.7 ms n=10 busy 29 ms
     693  host  slice.hydrate 39.7 ms n=1673
     693  host  step.p1 0.1 ms
     693  host  step.p1 3.3 ms
     698  host  step.p1 3.7 ms
     702  host  step.p1 3.1 ms
     706  host  step.p1 1.1 ms
     708  host  step.p1 0.0 ms
     708  host  step.p1 3.1 ms
     712  host  step.p1 3.0 ms
     717  host  step.p1 2.1 ms
     720  host  step.p1 0.1 ms
     720  host  step.p1 3.7 ms
     725  host  step.p1 3.7 ms
     730  host  step.p1 0.0 ms
     730  host  step.p1 2.1 ms
     742  host  live.read 0.0 ms
     757  page  first paint of the screen
    1034  host  step.p2 3.0 ms
    1034  host  flush 33.3 ms n=1673
    1037  host  step.p2 3.0 ms
    1040  host  step.p2 3.0 ms
    1043  host  step.p2 3.0 ms
    1046  host  step.p2 3.0 ms
    1049  host  step.p2 3.0 ms
    1052  host  step.p2 3.0 ms
    1055  host  step.p2 2.7 ms
    1058  host  step.p2 0.1 ms
    1058  host  step.p2 1.5 ms
    1059  host  step.p2 0.2 ms
    1060  host  step.p2 0.3 ms
    1060  host  step.p2 0.5 ms
    1060  host  step.p2 0.8 ms
    1061  host  step.p2 0.8 ms
    1062  host  step.p2 1.0 ms
```

server-cold switch to Product Design, 5,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.3 ms
       1  host  remote.answer 6.3 ms 76 KB
       1  worker fetch query 5.2 ms 104 KB
       2  worker fetch query 6.6 ms 2 KB
       2  worker fetch query 11.4 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.2 ms
       2  host  remote.answer 7.0 ms 0 KB
       2  host  slice.subscribe 11.4 ms n=1
       2  host  remote.answer 12.3 ms 77 KB
       2  host  remote.answer 13.0 ms 0 KB
       2  worker fetch query 12.7 ms 2 KB
       2  worker fetch query 17.0 ms 105 KB
       2  worker fetch query 18.3 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 18.0 ms 76 KB
       2  host  remote.answer 18.5 ms 0 KB
       2  worker fetch query 20.0 ms 2 KB
       2  worker fetch query 25.5 ms 104 KB
       2  worker fetch query 31.6 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 20.2 ms 0 KB
       2  host  remote.answer 26.5 ms 76 KB
       2  host  remote.answer 32.6 ms 76 KB
       2  worker fetch query 27.2 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 27.4 ms 0 KB
       8  host  live.update 0.2 ms 77 KB
      13  host  slice.awaitRemote 21.9 ms
      14  host  live.update 0.3 ms 78 KB
      20  host  live.update 0.3 ms 78 KB
      28  host  live.update 0.2 ms 77 KB
      35  host  live.update 0.3 ms 78 KB
      35  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 73.7 ms 2608 KB
      35  host  slice.fetch 89.9 ms n=1669
      89  page  first paint of the screen
     125  host  slice.encode 3.7 ms n=1669 2126 KB
     128  host  slice.hydrate 27.9 ms n=1669
     129  host  step.p1 0.0 ms
     129  host  ingest 27.8 ms n=7 busy 21 ms
     129  host  step.p1 3.4 ms
     133  host  step.p1 3.1 ms
     137  host  step.p1 0.0 ms
     137  host  step.p1 3.1 ms
     141  host  step.p1 3.1 ms
     145  host  step.p1 0.0 ms
     145  host  step.p1 3.1 ms
     149  host  step.p1 3.2 ms
     154  host  step.p1 0.0 ms
     154  host  step.p1 1.7 ms
     160  host  live.read 0.0 ms
     464  host  flush 30.1 ms n=1669
     464  host  step.p2 3.0 ms
     467  host  step.p2 3.0 ms
     470  host  step.p2 3.0 ms
     473  host  step.p2 3.0 ms
     476  host  step.p2 3.0 ms
     479  host  step.p2 3.0 ms
     482  host  step.p2 1.2 ms
     483  host  step.p2 0.0 ms
     483  host  step.p2 1.4 ms
     485  host  step.p2 0.1 ms
     485  host  step.p2 0.3 ms
     485  host  step.p2 0.4 ms
     487  host  step.p2 0.8 ms
     489  host  step.p2 0.6 ms
     490  host  step.p2 0.6 ms
```

server-cold switch to Cloud Platform, 5,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.2 ms
       1  worker fetch query 5.3 ms 106 KB
       1  host  remote.answer 6.4 ms 77 KB
       1  worker fetch query 6.8 ms 2 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 7.0 ms 0 KB
       1  worker fetch query 11.5 ms 105 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  slice.subscribe 11.5 ms n=1
       1  host  remote.answer 12.4 ms 77 KB
       1  worker fetch query 12.9 ms 2 KB
       1  worker fetch query 17.6 ms 104 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 12.9 ms 0 KB
       1  host  remote.answer 18.5 ms 76 KB
       1  host  remote.answer 19.1 ms 0 KB
       1  worker fetch query 18.9 ms 2 KB
       1  worker fetch query 32.9 ms 105 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 33.8 ms 77 KB
       1  worker fetch query 20.3 ms 2 KB
       1  worker fetch query 26.2 ms 105 KB
       1  worker fetch query 27.9 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.0 ms
       1  host  remote.answer 20.4 ms 0 KB
       1  host  remote.answer 27.2 ms 76 KB
       1  host  remote.answer 28.1 ms 0 KB
       7  host  live.update 0.4 ms 78 KB
      12  host  slice.awaitRemote 22.9 ms
      14  host  live.update 0.3 ms 78 KB
      20  host  live.update 0.3 ms 77 KB
      29  host  live.update 0.3 ms 78 KB
      35  host  live.update 0.3 ms 78 KB
      35  host  slice.fetch 101.2 ms n=1667
      35  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 85.4 ms 2611 KB
      79  page  first paint of the screen
     137  host  slice.encode 3.8 ms n=1667 2130 KB
     140  host  ingest 30.1 ms n=7 busy 21 ms
     140  host  slice.hydrate 30.1 ms n=1667
     141  host  step.p1 0.1 ms
     142  host  step.p1 3.2 ms
     146  host  step.p1 3.1 ms
     150  host  step.p1 0.0 ms
     150  host  step.p1 3.2 ms
     154  host  step.p1 3.1 ms
     159  host  step.p1 0.1 ms
     159  host  step.p1 3.1 ms
     163  host  step.p1 3.3 ms
     168  host  step.p1 0.0 ms
     168  host  step.p1 1.8 ms
     174  host  live.read 0.0 ms
     481  host  flush 26.2 ms n=1667
     481  host  step.p2 3.0 ms
     484  host  step.p2 3.0 ms
     487  host  step.p2 3.0 ms
     490  host  step.p2 3.0 ms
     493  host  step.p2 3.0 ms
     496  host  step.p2 3.0 ms
     499  host  step.p2 0.8 ms
     500  host  step.p2 0.1 ms
     500  host  step.p2 1.3 ms
     501  host  step.p2 0.0 ms
     501  host  step.p2 0.2 ms
     501  host  step.p2 0.4 ms
     502  host  step.p2 0.6 ms
     502  host  step.p2 0.6 ms
     503  host  step.p2 0.6 ms
```

second load (OPFS replica), 5,000 issues, 4x CPU:

```text
       1  page  html received
     121  page  DOMContentLoaded (main bundle ran)
     160  worker started
     165  worker fetch src-D0QXdHo0.js 0.8 ms 49 KB
     167  worker fetch syncbase_wasm_bg-CZaEFuzc.wasm 12.9 ms 2806 KB
     181  host  open 7.3 ms n=0
     181  host  open.dirs 1.2 ms
     182  host  open.restore 5.2 ms n=2
     188  worker fetch delta?lastSeq=34867&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.5 ms 0 KB
     197  host  live.subscribe 0.9 ms
     198  host  live.update 7.7 ms 1 KB
     206  host  live.read 0.1 ms
     209  host  live.subscribe 0.0 ms
     211  host  live.subscribe 0.0 ms
     212  host  live.subscribe 0.0 ms
     252  host  live.subscribe 0.7 ms
     253  host  live.subscribe 0.1 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.1 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.1 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.update 4.3 ms 79 KB
     257  host  live.update 4.4 ms 232 KB
     262  host  live.update 1.1 ms 77 KB
     488  host  flush 0.8 ms n=0
     586  page  first paint of the screen
```

Page errors and stopped sessions: `session stopped: Error: no nav item Product Design`
