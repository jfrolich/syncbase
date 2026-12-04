# Chrome benchmark: rfc0004-enc

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 39.1 (34.3 to 43.8) **fail** | 55.0 | 35.4 (31.7 to 36.6) **fail** | 56.7 |
| status change: optimistic paint (the new status in the click's frame) p95 | < 16 ms | 21.0 (16.6 to 21.6) **fail** | 37.8 | 19.1 (15.6 to 21.9) **fail** | 40.9 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 23.7 (22.9 to 32.1) pass | 30.5 | 33.9 (32.3 to 35.0) **fail** | 30.3 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 45.1 (31.7 to 45.2) **fail** | 36.8 | 33.8 (32.4 to 44.2) **fail** | 39.1 |
| search keystroke: key to paint p95 | < 33 ms | 41.0 (40.8 to 44.5) **fail** | 33.7 | 32.7 (29.7 to 36.2) **fail** | 34.8 |
| title edit: key to paint p95 | < 16 ms | 8.8 (8.5 to 9.9) pass | 10.4 | 8.8 (8.7 to 8.9) pass | 8.4 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 4.0) **fail** | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 5.8 (5.5 to 6.7) | 5.8 | 6.4 (5.8 to 6.7) | 6.8 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.70 (0.70 to 1.0) pass | 2.1 | 0.60 (0.60 to 0.90) pass | 1.0 |
| host update, 50-row view: React render + commit p95 | reported | 3.3 (2.9 to 3.7) | 11.1 | 5.8 (5.7 to 6.5) | 5.5 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 6.0 (5.9 to 6.1) **fail** | 25.0 | 2.1 (1.6 to 2.2) pass | 7.4 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 3.8 (3.7 to 4.1) | 14.6 | 3.7 (3.1 to 4.0) | 13.6 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 1.0 | 0.00 (0.00 to 0.00) pass | 1.0 |
| first load: longest main-thread task (trace) | reported | 22.8 (21.9 to 24.7) | 87.6 | 22.4 (21.6 to 23.2) | 90.5 |
| first load: time to first screen | reported | 713 (562 to 714) | 803 | 623 (619 to 641) | 736 |
| first load: time until interactive | reported | 713 (562 to 714) | 803 | 623 (619 to 641) | 736 |
| second load (OPFS): time to first screen | reported | 448 (446 to 469) | 615 | 462 (452 to 463) | 584 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 25.7 (25.2 to 25.8) | 25.7 | 15.5 (15.5 to 15.6) | 15.6 |
| worker JS heap (MB) | reported | 2.3 (2.2 to 2.3) | 2.2 | 2.0 (2.0 to 2.0) | 2.0 |
| worker ArrayBuffer backing store (MB) | reported | 23.1 (23.1 to 26.8) | 23.1 | 3.7 (3.7 to 3.7) | 2.6 |
| worker WebAssembly memory, the engine (MB) | < 150 MB | 128 (124 to 128) pass | 123 | 23.7 (23.5 to 23.8) pass | 27.3 |
| screen changes during the hand-over to local results (first load and server-cold switches) | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| slice fetches during the cold switches | 0 | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| worker WebAssembly growth over the cold switches (MB) | 8 at most | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| server-cold view switch (the team's issues not local yet) | reported | 68.0 (53.5 to 79.6) | 111 | 50.6 (36.5 to 52.5) | 96.1 |
| sessions stopped before the last step (the reason is under the table; the run fails) | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |

Page heap, 50,000 minus 5,000 issues: 10.2 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 35.4 | 39.1 |
| view switch, preloaded p95 (ms) | 33.9 | 23.7 |
| search keystroke p95 (ms) | 32.7 | 41.0 |
| title edit p95 (ms) | 8.8 | 8.8 |
| host update, 50-row view, script p95 (ms) | 0.60 | 0.70 |
| host update, 2,500-row view, script p95 (ms) | 2.1 | 6.0 |
| page JS heap (MB) | 15.5 | 25.7 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2580 rows; 50000:4: 50-row view 58 rows, 2,500-row view 2580 rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view 2 rows, 2,500-row view 533 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues:

```text
       2  page  html received
      73  page  DOMContentLoaded (main bundle ran)
      90  worker started
      98  worker fetch src-PAlZM3dh.js 0.5 ms 50 KB
     101  worker fetch syncbase_wasm_bg-CI5mh3fT.wasm 12.8 ms 2817 KB
     115  host  open.dirs 76.7 ms
     115  host  open 83.4 ms n=0
     192  host  open.restore 0.5 ms n=0
     199  host  bootstrap.fetch 12.6 ms n=10
     199  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 11.7 ms 3 KB
     211  host  bootstrap.ingest 4.0 ms n=10
     221  host  live.read 0.3 ms
     221  host  live.update 1.3 ms 0 KB
     224  host  live.subscribe 0.8 ms
     225  host  live.update 4.8 ms 1 KB
     231  host  live.subscribe 0.0 ms
     231  host  live.subscribe 0.1 ms
     231  host  live.subscribe 0.0 ms
     244  host  live.subscribe 1.2 ms
     245  host  remote.answer 9.0 ms 0 KB
     246  worker fetch query 8.3 ms 2 KB
     246  host  live.subscribe 0.2 ms
     246  worker fetch query 21.4 ms 106 KB
     246  host  remote.answer 23.9 ms 77 KB
     246  host  live.subscribe 0.2 ms
     246  host  slice.subscribe 21.7 ms n=1
     246  worker fetch query 33.4 ms 2 KB
     246  host  remote.answer 33.7 ms 0 KB
     246  host  live.subscribe 0.1 ms
     246  worker fetch query 40.4 ms 105 KB
     246  worker fetch query 46.8 ms 2 KB
     246  host  live.subscribe 0.1 ms
     246  host  remote.answer 42.3 ms 77 KB
     246  host  remote.answer 47.1 ms 0 KB
     246  worker fetch query 54.9 ms 103 KB
     246  host  live.subscribe 0.0 ms
     246  host  live.subscribe 0.1 ms
     246  host  remote.answer 28.2 ms 0 KB
     246  host  remote.answer 56.0 ms 75 KB
     246  worker fetch query 27.8 ms 2 KB
     246  host  live.subscribe 0.1 ms
     246  host  remote.answer 78.5 ms 76 KB
     246  worker fetch query 77.2 ms 104 KB
     246  host  live.subscribe 0.1 ms
     246  host  remote.answer 59.7 ms 0 KB
     247  worker fetch query 59.4 ms 2 KB
     247  worker fetch query 67.8 ms 104 KB
     247  host  live.subscribe 0.0 ms
     247  host  remote.answer 69.2 ms 76 KB
     268  host  slice.awaitRemote 58.0 ms
     270  host  live.update 0.8 ms 78 KB
     289  host  live.update 0.3 ms 78 KB
     303  host  live.update 0.3 ms 76 KB
     316  host  live.update 0.4 ms 77 KB
     325  host  live.update 0.4 ms 77 KB
     326  host  slice.fetch 767.9 ms n=16673
     326  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 605.1 ms 26126 KB
     526  host  flush 7.7 ms n=10
     526  host  step.p2 2.1 ms
     529  host  step.p2 0.4 ms
     529  host  step.p2 0.2 ms
     529  host  step.p2 0.6 ms
     530  host  step.p2 0.3 ms
     530  host  step.p2 0.2 ms
     562  page  first paint of the screen
    1094  host  slice.encode 41.2 ms n=16673 21313 KB
    1135  host  slice.hydrate 454.9 ms n=16673
    1135  host  ingest 454.8 ms n=83 busy 258 ms
    1137  host  step.p1 0.1 ms
    1137  host  step.p1 3.3 ms
    1141  host  step.p1 3.9 ms
    1146  host  step.p1 3.3 ms
    1150  host  step.p1 1.2 ms
    1152  host  step.p1 0.1 ms
    1152  host  step.p1 3.2 ms
    1156  host  step.p1 3.0 ms
    1159  host  step.p1 2.1 ms
    1162  host  step.p1 0.2 ms
    1162  host  step.p1 3.8 ms
    1167  host  step.p1 3.4 ms
    1171  host  step.p1 1.1 ms
    1173  host  step.p1 0.1 ms
    1173  host  step.p1 3.0 ms
    1176  host  step.p1 3.1 ms
    1180  host  step.p1 1.9 ms
    1183  host  step.p1 0.0 ms
    1183  host  step.p1 3.0 ms
    1186  host  step.p1 3.8 ms
    1191  host  step.p1 1.0 ms
    1193  host  step.p1 0.0 ms
    1193  host  step.p1 3.8 ms
    1197  host  step.p1 3.7 ms
    1202  host  step.p1 0.1 ms
    1202  host  step.p1 3.8 ms
    1206  host  step.p1 3.7 ms
    1211  host  step.p1 0.1 ms
    1211  host  step.p1 3.1 ms
    1215  host  step.p1 3.0 ms
    1218  host  step.p1 1.9 ms
    1221  host  step.p1 0.0 ms
    1221  host  step.p1 3.9 ms
    1226  host  step.p1 3.8 ms
    1230  host  step.p1 0.1 ms
    1230  host  step.p1 3.7 ms
    1235  host  step.p1 3.8 ms
    1239  host  step.p1 0.1 ms
    1239  host  step.p1 3.7 ms
    1244  host  step.p1 3.8 ms
    1248  host  step.p1 0.1 ms
    1249  host  step.p1 3.7 ms
    1253  host  step.p1 3.7 ms
    1258  host  step.p1 0.2 ms
    1258  host  step.p1 3.2 ms
    1262  host  step.p1 3.1 ms
    1266  host  step.p1 2.1 ms
    1270  host  step.p1 0.2 ms
    1271  host  step.p1 3.0 ms
    1275  host  step.p1 3.8 ms
    1279  host  step.p1 1.0 ms
    1281  host  step.p1 0.1 ms
    1281  host  step.p1 3.2 ms
    1285  host  step.p1 3.7 ms
    1290  host  step.p1 0.9 ms
    1291  host  flush 328.6 ms n=7680
    1291  host  step.p1 0.1 ms
    1292  host  step.p2 3.0 ms
    1295  host  step.p1 3.5 ms
    1299  host  step.p2 3.0 ms
    1302  host  step.p1 3.7 ms
    1307  host  step.p2 3.0 ms
    1310  host  step.p1 0.1 ms
    1310  host  step.p2 3.0 ms
    1313  host  step.p1 3.8 ms
    1318  host  step.p2 3.0 ms
    1321  host  step.p1 3.7 ms
    1325  host  step.p2 3.0 ms
    1328  host  step.p1 0.1 ms
    1328  host  step.p2 3.1 ms
    1331  host  step.p1 3.8 ms
    1336  host  step.p2 3.0 ms
    1339  host  step.p1 3.6 ms
    1344  host  step.p2 3.0 ms
    1347  host  step.p1 1.1 ms
    1349  host  step.p2 3.0 ms
    1352  host  step.p1 0.0 ms
    1352  host  step.p2 3.1 ms
    1355  host  step.p1 3.1 ms
    1359  host  step.p2 3.0 ms
    1362  host  step.p1 3.2 ms
    1366  host  step.p2 3.1 ms
    1369  host  step.p1 2.2 ms
    1373  host  step.p2 3.0 ms
    1376  host  step.p1 0.1 ms
    1376  host  step.p2 3.1 ms
    1379  host  step.p1 3.0 ms
    1383  host  step.p2 3.0 ms
    1386  host  step.p1 3.1 ms
    1390  host  step.p2 3.0 ms
    1393  host  step.p1 2.0 ms
    1396  host  step.p2 3.0 ms
    1399  host  step.p1 0.1 ms
    1399  host  step.p2 3.0 ms
    1402  host  step.p1 3.1 ms
    1406  host  step.p2 3.0 ms
    1409  host  step.p1 3.8 ms
    1414  host  step.p2 3.0 ms
    1417  host  step.p1 1.1 ms
    1419  host  step.p2 3.0 ms
    1422  host  step.p1 0.1 ms
    1422  host  step.p2 3.0 ms
    1425  host  step.p1 3.1 ms
    1429  host  step.p2 3.0 ms
    1432  host  step.p1 3.2 ms
    1437  host  step.p2 3.1 ms
    1440  host  step.p1 1.9 ms
    1443  host  step.p2 1.0 ms
    1444  host  step.p1 0.0 ms
    1444  host  step.p2 2.0 ms
    1446  host  step.p1 3.0 ms
    1450  host  step.p2 3.0 ms
    1453  host  step.p1 3.9 ms
    1457  host  step.p2 2.0 ms
    1459  host  step.p1 1.0 ms
    1461  host  step.p2 3.0 ms
    1464  host  step.p1 0.1 ms
    1465  host  step.p2 1.8 ms
    1466  host  step.p1 3.8 ms
    1471  host  step.p2 0.1 ms
    1471  host  step.p1 3.6 ms
    1476  host  step.p2 0.0 ms
    1476  host  step.p1 0.1 ms
    1476  host  step.p2 3.0 ms
    1479  host  step.p1 3.5 ms
    1483  host  step.p2 3.0 ms
    1486  host  step.p1 3.5 ms
    1491  host  step.p2 3.0 ms
    1494  host  step.p1 0.1 ms
    1494  host  step.p2 3.0 ms
    1497  host  step.p1 3.7 ms
    1502  host  step.p2 3.0 ms
```

server-cold switch to Product Design, 50,000 issues:

```text
       4  host  slice.awaitRemote 35.4 ms
       5  host  live.update 0.3 ms 78 KB
      14  host  live.update 0.3 ms 78 KB
      29  host  live.update 0.2 ms 77 KB
      39  host  live.update 0.2 ms 78 KB
      40  host  slice.fetch 719.2 ms n=16669
      40  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 560.9 ms 26011 KB
      48  page  first paint of the screen
     759  host  slice.encode 38.5 ms n=16669 21199 KB
     797  host  ingest 437.0 ms n=80 busy 251 ms
     797  host  slice.hydrate 437.0 ms n=16669
     800  host  step.p1 0.1 ms
     800  host  step.p1 3.5 ms
     804  host  step.p1 3.5 ms
     809  host  step.p1 0.0 ms
     809  host  step.p1 3.5 ms
     813  host  step.p1 3.6 ms
     817  host  step.p1 0.1 ms
     817  host  step.p1 3.6 ms
     821  host  step.p1 3.6 ms
     825  host  step.p1 0.0 ms
     825  host  step.p1 3.6 ms
     829  host  step.p1 3.9 ms
     834  host  step.p1 0.0 ms
     834  host  step.p1 3.7 ms
     838  host  step.p1 3.7 ms
     842  host  step.p1 0.1 ms
     842  host  step.p1 3.7 ms
     847  host  step.p1 3.8 ms
     851  host  step.p1 0.0 ms
     851  host  step.p1 3.9 ms
     855  host  step.p1 3.8 ms
     860  host  step.p1 0.1 ms
     860  host  step.p1 3.1 ms
     864  host  step.p1 3.8 ms
     868  host  step.p1 1.0 ms
     870  host  step.p1 0.0 ms
     870  host  step.p1 3.8 ms
     874  host  step.p1 3.8 ms
     879  host  step.p1 0.0 ms
     879  host  step.p1 3.8 ms
     883  host  step.p1 3.8 ms
     888  host  step.p1 0.0 ms
     888  host  step.p1 3.9 ms
     892  host  step.p1 3.9 ms
     897  host  step.p1 0.0 ms
     897  host  step.p1 3.1 ms
     901  host  step.p1 3.8 ms
     905  host  step.p1 1.0 ms
     907  host  step.p1 0.0 ms
     907  host  step.p1 3.1 ms
     910  host  step.p1 3.0 ms
     914  host  step.p1 2.0 ms
     917  host  step.p1 0.0 ms
     917  host  step.p1 3.0 ms
     921  host  step.p1 3.8 ms
     925  host  step.p1 1.1 ms
     927  host  step.p1 0.0 ms
     927  host  step.p1 3.2 ms
     931  host  step.p1 3.9 ms
     935  host  step.p1 1.0 ms
     937  host  step.p1 0.1 ms
     937  host  step.p1 3.0 ms
     941  host  step.p1 3.8 ms
     945  host  step.p1 0.9 ms
     947  host  step.p1 0.0 ms
     947  host  step.p1 3.7 ms
     952  host  step.p1 3.8 ms
     956  host  step.p1 0.1 ms
     956  host  flush 312.7 ms n=8704
     956  host  step.p2 3.0 ms
     959  host  step.p1 3.5 ms
     964  host  step.p2 3.0 ms
     967  host  step.p1 3.6 ms
     971  host  step.p2 3.0 ms
     974  host  step.p1 0.0 ms
     974  host  step.p2 3.0 ms
     977  host  step.p1 3.8 ms
     982  host  step.p2 3.0 ms
     985  host  step.p1 3.7 ms
     990  host  step.p2 3.0 ms
     993  host  step.p1 0.1 ms
     993  host  step.p2 3.0 ms
     996  host  step.p1 3.0 ms
    1000  host  step.p2 3.0 ms
    1003  host  step.p1 3.8 ms
    1008  host  step.p2 3.0 ms
    1011  host  step.p1 1.0 ms
    1013  host  step.p2 3.0 ms
    1016  host  step.p1 0.1 ms
    1016  host  step.p2 3.0 ms
    1019  host  step.p1 3.0 ms
    1023  host  step.p2 3.0 ms
    1026  host  step.p1 3.7 ms
    1031  host  step.p2 3.0 ms
    1034  host  step.p1 0.9 ms
    1036  host  step.p2 3.0 ms
    1039  host  step.p1 0.1 ms
    1039  host  step.p2 3.1 ms
    1042  host  step.p1 3.0 ms
    1046  host  step.p2 3.1 ms
    1049  host  step.p1 3.9 ms
    1054  host  step.p2 3.0 ms
    1057  host  step.p1 1.0 ms
    1059  host  step.p2 3.0 ms
    1062  host  step.p1 0.0 ms
    1062  host  step.p2 3.0 ms
    1065  host  step.p1 3.8 ms
    1070  host  step.p2 3.0 ms
    1073  host  step.p1 3.0 ms
    1077  host  step.p2 3.0 ms
    1080  host  step.p1 1.0 ms
    1082  host  step.p2 3.0 ms
    1085  host  step.p1 0.1 ms
    1085  host  step.p2 3.0 ms
    1088  host  step.p1 3.0 ms
    1092  host  step.p2 3.0 ms
    1095  host  step.p1 3.1 ms
    1099  host  step.p2 3.0 ms
    1102  host  step.p1 2.1 ms
    1105  host  step.p2 3.1 ms
    1108  host  step.p1 0.1 ms
    1108  host  step.p2 3.0 ms
    1111  host  step.p1 3.3 ms
    1116  host  step.p2 0.1 ms
    1116  host  step.p1 3.0 ms
    1120  host  step.p2 1.4 ms
    1121  host  step.p1 1.9 ms
    1124  host  step.p2 0.1 ms
    1124  host  step.p1 0.0 ms
    1124  host  step.p2 0.0 ms
    1124  host  step.p1 4.0 ms
    1129  host  step.p2 0.0 ms
    1129  host  step.p1 3.9 ms
    1134  host  step.p2 0.0 ms
    1134  host  step.p1 0.0 ms
    1134  host  step.p2 3.0 ms
    1137  host  step.p1 3.8 ms
    1142  host  step.p2 2.0 ms
    1144  host  step.p1 3.7 ms
    1149  host  step.p2 0.1 ms
    1149  host  step.p1 0.1 ms
    1149  host  step.p2 0.0 ms
    1149  host  step.p1 3.8 ms
    1154  host  step.p2 3.0 ms
    1157  host  step.p1 3.7 ms
    1162  host  step.p2 2.3 ms
    1164  host  step.p1 0.0 ms
    1164  host  step.p2 0.1 ms
    1164  host  step.p1 3.0 ms
    1168  host  step.p2 0.1 ms
    1168  host  step.p1 3.0 ms
    1172  host  step.p2 3.0 ms
    1175  host  step.p1 1.9 ms
    1178  host  step.p2 3.0 ms
    1181  host  step.p1 0.0 ms
    1181  host  step.p2 3.0 ms
    1184  host  step.p1 3.7 ms
    1189  host  step.p2 3.0 ms
    1192  host  step.p1 3.7 ms
    1197  host  step.p2 3.0 ms
    1200  host  step.p1 0.2 ms
    1200  host  step.p2 3.0 ms
    1203  host  step.p1 3.9 ms
    1208  host  step.p2 0.3 ms
    1209  host  step.p1 3.8 ms
    1213  host  step.p2 0.1 ms
    1213  host  step.p1 0.1 ms
    1214  host  step.p2 0.2 ms
    1214  host  step.p1 3.2 ms
    1218  host  step.p2 1.3 ms
    1219  host  step.p1 3.0 ms
    1223  host  step.p2 0.1 ms
    1223  host  step.p1 1.9 ms
    1227  host  step.p2 0.7 ms
    1227  host  step.p1 0.0 ms
    1227  host  step.p2 0.6 ms
    1228  host  step.p1 3.6 ms
    1233  host  step.p2 0.2 ms
    1233  host  step.p1 0.4 ms
    1239  host  step.p2 0.4 ms
    1242  host  live.read 0.0 ms
    1242  host  step.p2 1.0 ms
    1244  host  step.p2 0.5 ms
    1244  host  step.p2 0.2 ms
    1245  host  step.p2 0.2 ms
    1245  host  step.p2 0.3 ms
    1245  host  step.p2 0.7 ms
    1246  host  step.p2 0.7 ms
    1247  host  step.p2 0.7 ms
    1247  host  step.p2 0.7 ms
    1248  host  step.p2 0.8 ms
    1249  host  step.p2 0.7 ms
    1249  host  step.p2 0.8 ms
    1250  host  step.p2 0.7 ms
    1251  host  step.p2 0.8 ms
    1252  host  step.p2 1.1 ms
    1253  host  step.p2 0.5 ms
    1269  host  flush 123.6 ms n=7965
    1269  host  step.p2 3.0 ms
```

server-cold switch to Cloud Platform, 50,000 issues:

```text
       8  host  slice.awaitRemote 39.2 ms
      10  host  live.update 0.5 ms 78 KB
      21  host  live.update 0.3 ms 77 KB
      37  host  live.update 0.3 ms 78 KB
      47  host  live.update 0.3 ms 78 KB
      47  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 554.8 ms 26125 KB
      47  host  slice.fetch 713.0 ms n=16667
      54  page  first paint of the screen
     760  host  slice.encode 34.8 ms n=16667 21313 KB
     795  host  ingest 457.7 ms n=85 busy 255 ms
     795  host  slice.hydrate 457.7 ms n=16667
     799  host  step.p1 0.0 ms
     799  host  step.p1 3.7 ms
     804  host  step.p1 3.6 ms
     808  host  step.p1 0.1 ms
     808  host  step.p1 3.6 ms
     812  host  step.p1 3.7 ms
     817  host  step.p1 0.0 ms
     817  host  step.p1 3.7 ms
     821  host  step.p1 3.7 ms
     825  host  step.p1 0.0 ms
     825  host  step.p1 3.8 ms
     830  host  step.p1 3.6 ms
     834  host  step.p1 0.2 ms
     834  host  step.p1 3.5 ms
     838  host  step.p1 3.6 ms
     842  host  step.p1 0.1 ms
     842  host  step.p1 3.5 ms
     847  host  step.p1 3.7 ms
     851  host  step.p1 0.1 ms
     851  host  step.p1 3.7 ms
     855  host  step.p1 3.7 ms
     861  host  step.p1 0.0 ms
     861  host  step.p1 3.0 ms
     865  host  step.p1 3.8 ms
     869  host  step.p1 1.0 ms
     871  host  step.p1 0.0 ms
     871  host  step.p1 3.8 ms
     875  host  step.p1 3.7 ms
     880  host  step.p1 0.1 ms
     880  host  step.p1 3.8 ms
     884  host  step.p1 3.8 ms
     889  host  step.p1 0.0 ms
     889  host  step.p1 3.8 ms
     893  host  step.p1 3.8 ms
     898  host  step.p1 0.0 ms
     898  host  step.p1 3.9 ms
     902  host  step.p1 3.9 ms
     907  host  step.p1 0.0 ms
     907  host  step.p1 3.0 ms
     911  host  step.p1 3.9 ms
     915  host  step.p1 1.0 ms
     917  host  step.p1 0.0 ms
     917  host  step.p1 3.0 ms
     921  host  step.p1 3.9 ms
     925  host  step.p1 1.1 ms
     927  host  step.p1 0.1 ms
     927  host  step.p1 3.2 ms
     931  host  step.p1 3.9 ms
     936  host  step.p1 1.0 ms
     938  host  step.p1 0.0 ms
     938  host  step.p1 3.8 ms
     942  host  step.p1 3.0 ms
     946  host  step.p1 1.1 ms
     948  host  step.p1 0.0 ms
     948  host  step.p1 3.0 ms
     952  host  step.p1 3.1 ms
     956  host  step.p1 2.0 ms
     959  host  flush 336.4 ms n=8704
     959  host  step.p1 0.0 ms
     959  host  step.p2 3.0 ms
     962  host  step.p1 3.9 ms
     967  host  step.p2 3.0 ms
     970  host  step.p1 3.9 ms
     975  host  step.p2 3.0 ms
     978  host  step.p1 0.0 ms
     978  host  step.p2 3.0 ms
     981  host  step.p1 3.1 ms
     985  host  step.p2 3.0 ms
     988  host  step.p1 3.0 ms
     992  host  step.p2 3.0 ms
     995  host  step.p1 2.1 ms
     998  host  step.p2 3.0 ms
    1001  host  step.p1 0.0 ms
    1001  host  step.p2 3.0 ms
    1004  host  step.p1 3.0 ms
    1008  host  step.p2 3.0 ms
    1011  host  step.p1 3.9 ms
    1016  host  step.p2 3.0 ms
    1019  host  step.p1 1.1 ms
    1021  host  step.p2 3.0 ms
    1024  host  step.p1 0.1 ms
    1024  host  step.p2 3.0 ms
    1027  host  step.p1 3.1 ms
    1032  host  step.p2 3.0 ms
    1035  host  step.p1 3.1 ms
    1039  host  step.p2 3.0 ms
    1042  host  step.p1 2.0 ms
    1045  host  step.p2 3.0 ms
    1048  host  step.p1 0.1 ms
    1048  host  step.p2 3.0 ms
    1051  host  step.p1 3.0 ms
    1055  host  step.p2 3.0 ms
    1058  host  step.p1 3.2 ms
    1062  host  step.p2 3.0 ms
    1065  host  step.p1 2.0 ms
    1068  host  step.p2 3.0 ms
    1071  host  step.p1 0.1 ms
    1071  host  step.p2 3.0 ms
    1074  host  step.p1 3.0 ms
    1078  host  step.p2 3.0 ms
    1081  host  step.p1 3.8 ms
    1086  host  step.p2 3.0 ms
    1089  host  step.p1 1.1 ms
    1091  host  step.p2 3.0 ms
    1094  host  step.p1 0.0 ms
    1094  host  step.p2 3.0 ms
    1097  host  step.p1 3.2 ms
    1102  host  step.p2 3.0 ms
    1105  host  step.p1 3.1 ms
    1109  host  step.p2 3.0 ms
    1112  host  step.p1 2.2 ms
    1115  host  step.p2 3.1 ms
    1118  host  step.p1 0.0 ms
    1118  host  step.p2 0.2 ms
    1119  host  step.p1 3.4 ms
    1123  host  step.p2 1.4 ms
    1125  host  step.p1 3.0 ms
    1129  host  step.p2 0.1 ms
    1129  host  step.p1 2.1 ms
    1132  host  step.p2 0.1 ms
    1132  host  step.p1 0.0 ms
    1132  host  step.p2 0.1 ms
    1132  host  step.p1 3.1 ms
    1136  host  step.p2 0.1 ms
    1136  host  step.p1 3.1 ms
    1140  host  step.p2 3.0 ms
    1143  host  step.p1 1.9 ms
    1146  host  step.p2 2.2 ms
    1149  host  step.p1 0.0 ms
    1149  host  step.p2 0.1 ms
    1149  host  step.p1 3.9 ms
    1154  host  step.p2 0.0 ms
    1154  host  step.p1 3.0 ms
    1158  host  step.p2 3.0 ms
    1161  host  step.p1 1.0 ms
    1163  host  step.p2 2.2 ms
    1165  host  step.p1 0.0 ms
    1165  host  step.p2 0.1 ms
    1165  host  step.p1 3.0 ms
    1169  host  step.p2 0.0 ms
    1169  host  step.p1 3.0 ms
    1173  host  step.p2 3.0 ms
    1176  host  step.p1 1.9 ms
    1179  host  step.p2 3.0 ms
    1182  host  step.p1 0.1 ms
    1183  host  step.p2 3.0 ms
    1186  host  step.p1 3.9 ms
    1191  host  step.p2 3.0 ms
    1194  host  step.p1 3.0 ms
    1198  host  step.p2 3.1 ms
    1201  host  step.p1 1.0 ms
    1203  host  step.p2 3.0 ms
    1206  host  step.p1 0.1 ms
    1206  host  step.p2 0.8 ms
    1207  host  step.p1 3.0 ms
    1211  host  step.p2 0.1 ms
    1211  host  step.p1 3.1 ms
    1215  host  step.p2 0.1 ms
    1215  host  step.p1 2.0 ms
    1218  host  step.p2 1.2 ms
    1220  host  step.p1 0.1 ms
    1220  host  step.p2 0.1 ms
    1220  host  step.p1 3.9 ms
    1225  host  step.p2 0.8 ms
    1226  host  step.p1 3.7 ms
    1231  host  step.p2 0.6 ms
    1232  host  step.p1 0.0 ms
    1232  host  step.p2 0.2 ms
    1232  host  step.p1 3.1 ms
    1236  host  step.p2 0.3 ms
    1237  host  step.p1 3.7 ms
    1242  host  step.p2 0.9 ms
    1242  host  step.p1 1.0 ms
    1245  host  step.p2 0.5 ms
    1245  host  step.p1 0.2 ms
    1245  host  step.p2 0.2 ms
    1246  host  step.p1 3.7 ms
    1251  host  step.p2 0.4 ms
    1251  host  step.p1 0.4 ms
    1256  host  step.p2 0.4 ms
    1261  host  live.read 0.1 ms
    1261  host  step.p2 0.7 ms
    1262  host  step.p2 0.7 ms
    1263  host  step.p2 0.8 ms
    1264  host  step.p2 0.8 ms
    1265  host  step.p2 0.7 ms
    1265  host  step.p2 0.9 ms
    1266  host  step.p2 0.8 ms
    1267  host  step.p2 0.6 ms
```

second load (OPFS replica), 50,000 issues:

```text
       2  page  html received
      56  page  DOMContentLoaded (main bundle ran)
      65  worker started
      71  worker fetch src-PAlZM3dh.js 1.3 ms 50 KB
      74  worker fetch syncbase_wasm_bg-CI5mh3fT.wasm 13.8 ms 2817 KB
      89  host  open.dirs 0.7 ms
      89  host  open 16.4 ms n=0
      89  host  open.restore 13.4 ms n=8
     105  worker fetch delta?lastSeq=127414&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.9 ms 0 KB
     107  host  live.subscribe 0.8 ms
     108  host  live.update 7.5 ms 1 KB
     117  host  live.subscribe 0.0 ms
     117  host  live.read 0.1 ms
     117  host  live.subscribe 0.0 ms
     118  host  live.subscribe 0.0 ms
     128  host  live.subscribe 0.7 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.1 ms
     129  host  live.subscribe 0.1 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.update 6.0 ms 79 KB
     136  host  live.update 5.9 ms 155 KB
     142  host  live.update 3.9 ms 77 KB
     146  host  live.update 3.5 ms 78 KB
     412  host  flush 2.3 ms n=0
     469  page  first paint of the screen
```

first load (empty replica), 50,000 issues, 4x CPU:

```text
     120  page  html received
     248  page  DOMContentLoaded (main bundle ran)
     289  worker started
     295  worker fetch src-PAlZM3dh.js 1.4 ms 50 KB
     297  worker fetch syncbase_wasm_bg-CI5mh3fT.wasm 18.4 ms 2817 KB
     317  host  open.dirs 81.9 ms
     317  host  open 84.4 ms n=0
     398  host  open.restore 0.2 ms n=0
     401  host  bootstrap.fetch 3.4 ms n=10
     401  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2.9 ms 3 KB
     405  host  bootstrap.ingest 3.3 ms n=10
     410  host  live.read 0.3 ms
     410  host  live.update 1.2 ms 0 KB
     417  host  live.subscribe 0.7 ms
     417  host  live.update 4.8 ms 1 KB
     425  host  live.subscribe 0.1 ms
     427  host  live.subscribe 0.0 ms
     427  host  live.subscribe 0.0 ms
     471  host  live.subscribe 0.9 ms
     471  host  remote.answer 5.3 ms 0 KB
     472  worker fetch query 4.8 ms 2 KB
     472  host  live.subscribe 0.3 ms
     472  host  remote.answer 22.7 ms 77 KB
     472  worker fetch query 20.4 ms 106 KB
     472  host  live.subscribe 0.1 ms
     472  host  slice.subscribe 20.6 ms n=1
     472  worker fetch query 30.0 ms 2 KB
     472  host  live.subscribe 0.1 ms
     472  host  remote.answer 30.2 ms 0 KB
     472  worker fetch query 38.5 ms 105 KB
     472  host  live.subscribe 0.1 ms
     472  host  remote.answer 40.2 ms 77 KB
     472  worker fetch query 42.9 ms 2 KB
     472  host  live.subscribe 0.1 ms
     472  host  remote.answer 43.1 ms 0 KB
     472  host  remote.answer 55.5 ms 75 KB
     472  worker fetch query 26.2 ms 2 KB
     472  worker fetch query 54.3 ms 103 KB
     472  host  live.subscribe 0.1 ms
     472  host  remote.answer 26.3 ms 0 KB
     472  worker fetch query 131.2 ms 105 KB
     472  host  live.subscribe 0.0 ms
     472  host  live.subscribe 0.1 ms
     472  host  remote.answer 58.2 ms 0 KB
     472  host  remote.answer 132.3 ms 76 KB
     473  worker fetch query 58.0 ms 2 KB
     473  worker fetch query 69.1 ms 104 KB
     473  host  live.subscribe 0.0 ms
     473  host  remote.answer 70.4 ms 76 KB
     493  host  slice.awaitRemote 112.9 ms
     495  host  live.update 0.8 ms 79 KB
     513  host  live.update 0.4 ms 78 KB
     528  host  live.update 0.3 ms 76 KB
     543  host  live.update 0.4 ms 78 KB
     605  host  live.update 0.4 ms 78 KB
     605  host  slice.fetch 2871.4 ms n=16673
     606  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2711.0 ms 26131 KB
     719  host  flush 7.5 ms n=10
     719  host  step.p2 2.2 ms
     722  host  step.p2 0.4 ms
     722  host  step.p2 0.2 ms
     722  host  step.p2 0.5 ms
     723  host  step.p2 0.2 ms
     723  host  step.p2 0.2 ms
     803  page  first paint of the screen
    3477  host  slice.encode 40.2 ms n=16673 21318 KB
    3517  host  ingest 463.3 ms n=84 busy 260 ms
    3517  host  slice.hydrate 463.3 ms n=16673
    3519  host  step.p1 0.2 ms
    3520  host  step.p1 3.2 ms
    3524  host  step.p1 3.9 ms
    3528  host  step.p1 3.4 ms
    3532  host  step.p1 1.2 ms
    3534  host  step.p1 0.1 ms
    3534  host  step.p1 3.9 ms
    3539  host  step.p1 3.3 ms
    3543  host  step.p1 2.0 ms
    3546  host  step.p1 0.1 ms
    3546  host  step.p1 3.7 ms
    3550  host  step.p1 3.8 ms
    3554  host  step.p1 0.1 ms
    3555  host  step.p1 3.0 ms
    3558  host  step.p1 3.0 ms
    3562  host  step.p1 2.0 ms
    3565  host  step.p1 0.0 ms
    3565  host  step.p1 3.8 ms
    3569  host  step.p1 3.7 ms
    3574  host  step.p1 0.1 ms
    3574  host  step.p1 3.6 ms
    3578  host  step.p1 3.8 ms
    3583  host  step.p1 0.0 ms
    3583  host  step.p1 3.8 ms
    3587  host  step.p1 3.8 ms
    3592  host  step.p1 0.0 ms
    3592  host  step.p1 3.1 ms
    3595  host  step.p1 3.7 ms
    3600  host  step.p1 1.1 ms
    3602  host  step.p1 0.0 ms
    3602  host  step.p1 3.9 ms
    3606  host  step.p1 3.7 ms
    3611  host  step.p1 0.1 ms
    3611  host  step.p1 3.7 ms
    3615  host  step.p1 3.8 ms
    3620  host  step.p1 0.0 ms
    3620  host  step.p1 3.8 ms
    3624  host  step.p1 3.7 ms
    3629  host  step.p1 0.1 ms
    3629  host  step.p1 3.0 ms
    3632  host  step.p1 3.8 ms
    3637  host  step.p1 0.9 ms
    3639  host  step.p1 0.1 ms
    3639  host  step.p1 3.8 ms
    3644  host  step.p1 3.9 ms
    3648  host  step.p1 0.1 ms
    3649  host  step.p1 3.0 ms
    3652  host  step.p1 3.1 ms
    3656  host  step.p1 2.0 ms
    3659  host  step.p1 0.0 ms
    3660  host  step.p1 3.7 ms
    3665  host  step.p1 3.0 ms
    3669  host  step.p1 1.9 ms
    3672  host  step.p1 0.1 ms
    3672  host  step.p1 3.8 ms
    3676  host  step.p1 3.0 ms
    3680  host  flush 337.0 ms n=8128
    3681  host  step.p1 0.9 ms
    3682  host  step.p2 3.0 ms
    3685  host  step.p1 0.0 ms
    3685  host  step.p2 3.0 ms
    3688  host  step.p1 3.6 ms
    3693  host  step.p2 3.1 ms
    3696  host  step.p1 3.7 ms
    3701  host  step.p2 3.0 ms
    3704  host  step.p1 0.1 ms
    3704  host  step.p2 3.0 ms
    3707  host  step.p1 3.6 ms
    3711  host  step.p2 3.1 ms
    3715  host  step.p1 3.0 ms
    3718  host  step.p2 3.0 ms
    3722  host  step.p1 1.1 ms
    3723  host  step.p2 3.1 ms
    3727  host  step.p1 0.0 ms
    3727  host  step.p2 3.0 ms
    3730  host  step.p1 3.1 ms
    3734  host  step.p2 3.0 ms
    3737  host  step.p1 3.8 ms
    3742  host  step.p2 3.1 ms
    3745  host  step.p1 1.1 ms
    3747  host  step.p2 3.0 ms
    3750  host  step.p1 0.1 ms
    3750  host  step.p2 3.0 ms
    3753  host  step.p1 3.3 ms
    3757  host  step.p2 3.0 ms
    3760  host  step.p1 3.2 ms
    3765  host  step.p2 3.0 ms
    3768  host  step.p1 2.0 ms
    3771  host  step.p2 3.0 ms
    3774  host  step.p1 0.0 ms
    3774  host  step.p2 3.1 ms
    3777  host  step.p1 3.0 ms
    3781  host  step.p2 3.0 ms
    3784  host  step.p1 3.0 ms
    3788  host  step.p2 3.0 ms
    3791  host  step.p1 2.1 ms
    3794  host  step.p2 3.0 ms
    3797  host  step.p1 0.1 ms
    3797  host  step.p2 3.0 ms
    3800  host  step.p1 3.7 ms
```

server-cold switch to Product Design, 50,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.3 ms
       1  host  remote.answer 11.0 ms 76 KB
       1  worker fetch query 9.9 ms 104 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 13.4 ms 0 KB
       2  worker fetch query 13.2 ms 2 KB
       2  worker fetch query 21.7 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  slice.subscribe 21.8 ms n=1
       2  host  remote.answer 23.0 ms 76 KB
       2  worker fetch query 25.2 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 25.2 ms 0 KB
       2  host  remote.answer 34.3 ms 76 KB
       2  worker fetch query 33.2 ms 104 KB
       2  worker fetch query 37.7 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 38.0 ms 0 KB
       2  worker fetch query 41.3 ms 2 KB
       2  worker fetch query 64.7 ms 104 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 41.5 ms 0 KB
       2  host  remote.answer 52.3 ms 75 KB
       2  host  remote.answer 65.6 ms 76 KB
       2  worker fetch query 51.2 ms 104 KB
       2  worker fetch query 55.2 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 55.4 ms 0 KB
      13  host  live.update 0.5 ms 77 KB
      23  host  slice.awaitRemote 44.7 ms
      25  host  live.update 0.3 ms 78 KB
      36  host  live.update 0.4 ms 78 KB
      54  host  live.update 0.3 ms 77 KB
      68  host  live.update 0.3 ms 78 KB
      68  host  slice.fetch 758.4 ms n=16669
      68  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 594.6 ms 26011 KB
     103  page  first paint of the screen
     827  host  slice.encode 39.5 ms n=16669 21199 KB
     866  host  ingest 447.9 ms n=82 busy 253 ms
     866  host  slice.hydrate 447.9 ms n=16669
     869  host  step.p1 0.0 ms
     869  host  step.p1 3.0 ms
     873  host  step.p1 3.4 ms
     877  host  step.p1 0.9 ms
     878  host  step.p1 0.0 ms
     878  host  step.p1 3.7 ms
     882  host  step.p1 3.5 ms
     886  host  step.p1 0.0 ms
     886  host  step.p1 3.6 ms
     890  host  step.p1 3.7 ms
     895  host  step.p1 0.0 ms
     895  host  step.p1 3.7 ms
     899  host  step.p1 3.8 ms
     903  host  step.p1 0.0 ms
     903  host  step.p1 3.7 ms
     908  host  step.p1 3.7 ms
     912  host  step.p1 0.0 ms
     912  host  step.p1 3.8 ms
     916  host  step.p1 3.9 ms
     921  host  step.p1 0.0 ms
     921  host  step.p1 3.8 ms
     925  host  step.p1 3.8 ms
     930  host  step.p1 0.0 ms
     930  host  step.p1 3.5 ms
     934  host  step.p1 3.1 ms
     938  host  step.p1 2.0 ms
     940  host  step.p1 0.0 ms
     940  host  step.p1 3.8 ms
     945  host  step.p1 3.8 ms
     949  host  step.p1 0.1 ms
     949  host  step.p1 3.0 ms
     953  host  step.p1 3.0 ms
     957  host  step.p1 1.9 ms
     959  host  step.p1 0.0 ms
     959  host  step.p1 3.0 ms
     963  host  step.p1 3.8 ms
     967  host  step.p1 1.1 ms
     969  host  step.p1 0.0 ms
     969  host  step.p1 3.0 ms
     972  host  step.p1 3.8 ms
     977  host  step.p1 0.9 ms
     979  host  step.p1 0.0 ms
     979  host  step.p1 3.9 ms
     983  host  step.p1 3.8 ms
     988  host  step.p1 0.1 ms
     988  host  step.p1 3.8 ms
     992  host  step.p1 3.9 ms
     997  host  step.p1 0.1 ms
     997  host  step.p1 3.3 ms
    1001  host  step.p1 3.8 ms
    1006  host  step.p1 1.1 ms
    1007  host  step.p1 0.0 ms
    1007  host  step.p1 3.8 ms
    1012  host  step.p1 3.9 ms
    1017  host  step.p1 0.1 ms
    1017  host  step.p1 3.8 ms
    1021  host  step.p1 3.0 ms
    1025  host  flush 323.0 ms n=8640
    1025  host  step.p1 0.9 ms
    1027  host  step.p2 3.0 ms
    1030  host  step.p1 0.0 ms
    1030  host  step.p2 3.0 ms
    1033  host  step.p1 3.7 ms
    1038  host  step.p2 3.0 ms
    1041  host  step.p1 3.7 ms
    1045  host  step.p2 3.0 ms
    1048  host  step.p1 0.0 ms
    1048  host  step.p2 3.0 ms
    1051  host  step.p1 3.7 ms
    1056  host  step.p2 3.0 ms
    1059  host  step.p1 3.7 ms
    1064  host  step.p2 3.0 ms
    1067  host  step.p1 0.1 ms
    1067  host  step.p2 3.0 ms
    1070  host  step.p1 3.8 ms
    1075  host  step.p2 3.0 ms
    1078  host  step.p1 3.8 ms
    1083  host  step.p2 3.0 ms
    1086  host  step.p1 0.0 ms
    1086  host  step.p2 3.0 ms
    1089  host  step.p1 3.0 ms
    1093  host  step.p2 3.0 ms
    1096  host  step.p1 3.1 ms
    1100  host  step.p2 3.1 ms
    1103  host  step.p1 2.0 ms
    1106  host  step.p2 3.0 ms
    1109  host  step.p1 0.0 ms
    1109  host  step.p2 3.0 ms
    1112  host  step.p1 3.9 ms
    1117  host  step.p2 3.0 ms
    1120  host  step.p1 3.0 ms
    1124  host  step.p2 3.0 ms
    1127  host  step.p1 1.0 ms
    1129  host  step.p2 3.0 ms
    1132  host  step.p1 0.0 ms
    1132  host  step.p2 3.1 ms
    1138  host  step.p1 3.7 ms
    1142  host  step.p2 3.0 ms
    1145  host  step.p1 3.1 ms
    1149  host  step.p2 3.0 ms
    1152  host  step.p1 1.0 ms
    1155  host  step.p2 3.0 ms
    1158  host  step.p1 0.1 ms
    1158  host  step.p2 3.0 ms
    1161  host  step.p1 3.1 ms
    1165  host  step.p2 3.0 ms
    1168  host  step.p1 3.1 ms
    1172  host  step.p2 3.0 ms
    1175  host  step.p1 2.3 ms
    1178  host  step.p2 3.0 ms
    1181  host  step.p1 0.1 ms
    1181  host  step.p2 3.0 ms
    1184  host  step.p1 3.1 ms
    1189  host  step.p2 1.5 ms
    1190  host  step.p1 3.1 ms
    1195  host  step.p2 1.4 ms
    1196  host  step.p1 2.0 ms
    1199  host  step.p2 0.0 ms
    1199  host  step.p1 0.0 ms
    1199  host  step.p2 0.1 ms
    1199  host  step.p1 3.8 ms
    1204  host  step.p2 0.0 ms
    1204  host  step.p1 4.0 ms
    1209  host  step.p2 0.1 ms
    1209  host  step.p1 0.0 ms
    1209  host  step.p2 3.0 ms
    1212  host  step.p1 3.8 ms
    1217  host  step.p2 2.2 ms
    1219  host  step.p1 3.0 ms
    1223  host  step.p2 0.1 ms
    1223  host  step.p1 0.9 ms
    1225  host  step.p2 0.0 ms
    1225  host  step.p1 0.2 ms
    1225  host  step.p2 3.0 ms
    1228  host  step.p1 3.8 ms
    1233  host  step.p2 2.4 ms
    1236  host  step.p1 3.9 ms
    1241  host  step.p2 0.0 ms
    1241  host  step.p1 0.1 ms
    1241  host  step.p2 0.1 ms
    1241  host  step.p1 3.9 ms
    1246  host  step.p2 3.0 ms
    1249  host  step.p1 3.9 ms
    1254  host  step.p2 3.0 ms
    1257  host  step.p1 0.0 ms
    1257  host  step.p2 3.0 ms
    1260  host  step.p1 3.9 ms
    1265  host  step.p2 3.0 ms
    1268  host  step.p1 3.0 ms
    1272  host  step.p2 3.0 ms
    1275  host  step.p1 1.1 ms
    1277  host  step.p2 3.0 ms
    1280  host  step.p1 0.1 ms
    1280  host  step.p2 0.9 ms
    1281  host  step.p1 3.9 ms
    1286  host  step.p2 0.2 ms
    1286  host  step.p1 3.0 ms
```

server-cold switch to Cloud Platform, 50,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.3 ms
       2  worker fetch query 11.7 ms 106 KB
       2  host  remote.answer 12.8 ms 77 KB
       2  worker fetch query 15.7 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 15.8 ms 0 KB
       2  worker fetch query 26.3 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 27.3 ms 77 KB
       2  host  slice.subscribe 28.1 ms n=1
       2  worker fetch query 31.0 ms 2 KB
       2  worker fetch query 42.2 ms 104 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 31.2 ms 0 KB
       2  host  remote.answer 43.2 ms 76 KB
       2  host  remote.answer 46.4 ms 0 KB
       2  worker fetch query 46.0 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  worker fetch query 50.0 ms 2 KB
       2  worker fetch query 75.9 ms 105 KB
       2  host  live.subscribe 0.2 ms
       2  host  remote.answer 50.1 ms 0 KB
       2  host  remote.answer 77.1 ms 77 KB
       2  worker fetch query 61.4 ms 105 KB
       2  worker fetch query 65.4 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 62.5 ms 77 KB
       2  host  remote.answer 65.5 ms 0 KB
      15  host  live.update 0.4 ms 78 KB
      30  host  live.update 0.3 ms 78 KB
      30  host  slice.awaitRemote 49.9 ms
      45  host  live.update 0.2 ms 77 KB
      65  host  live.update 0.3 ms 78 KB
      79  host  live.update 0.4 ms 78 KB
      80  host  slice.fetch 956.2 ms n=16667
      80  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 794.9 ms 26125 KB
     111  page  first paint of the screen
    1036  host  slice.encode 36.0 ms n=16667 21313 KB
    1072  host  ingest 467.1 ms n=89 busy 261 ms
    1072  host  slice.hydrate 467.1 ms n=16667
    1076  host  step.p1 0.1 ms
    1076  host  step.p1 3.8 ms
    1081  host  step.p1 3.7 ms
    1085  host  step.p1 0.0 ms
    1085  host  step.p1 3.7 ms
    1089  host  step.p1 3.8 ms
    1094  host  step.p1 0.1 ms
    1094  host  step.p1 3.7 ms
    1098  host  step.p1 3.8 ms
    1102  host  step.p1 0.0 ms
    1103  host  step.p1 3.9 ms
    1107  host  step.p1 3.0 ms
    1111  host  step.p1 1.1 ms
    1112  host  step.p1 0.0 ms
    1112  host  step.p1 3.8 ms
    1117  host  step.p1 3.0 ms
    1120  host  step.p1 1.0 ms
    1122  host  step.p1 0.0 ms
    1122  host  step.p1 3.8 ms
    1127  host  step.p1 3.9 ms
    1131  host  step.p1 0.0 ms
    1131  host  step.p1 3.9 ms
    1136  host  step.p1 3.0 ms
    1140  host  step.p1 1.0 ms
    1141  host  step.p1 0.0 ms
    1141  host  step.p1 3.2 ms
    1145  host  step.p1 3.1 ms
    1149  host  step.p1 2.0 ms
    1152  host  step.p1 0.0 ms
    1152  host  step.p1 3.1 ms
    1155  host  step.p1 3.1 ms
    1159  host  step.p1 2.0 ms
    1162  host  step.p1 0.0 ms
    1162  host  step.p1 3.1 ms
    1165  host  step.p1 3.1 ms
    1169  host  step.p1 2.1 ms
    1172  host  step.p1 0.0 ms
    1172  host  step.p1 3.0 ms
    1176  host  step.p1 3.0 ms
    1180  host  step.p1 1.9 ms
    1182  host  step.p1 0.0 ms
    1182  host  step.p1 3.0 ms
    1186  host  step.p1 3.0 ms
    1190  host  step.p1 2.1 ms
    1193  host  step.p1 0.0 ms
    1193  host  step.p1 3.2 ms
    1197  host  step.p1 3.1 ms
    1200  host  step.p1 2.1 ms
    1203  host  step.p1 0.0 ms
    1203  host  step.p1 3.2 ms
    1207  host  step.p1 3.0 ms
    1211  host  step.p1 2.0 ms
    1214  host  step.p1 0.0 ms
    1214  host  step.p1 3.4 ms
    1218  host  step.p1 3.1 ms
    1222  host  step.p1 1.9 ms
    1222  host  flush 326.7 ms n=7552
    1225  host  step.p2 3.0 ms
    1228  host  step.p1 0.1 ms
    1228  host  step.p2 3.0 ms
    1231  host  step.p1 3.1 ms
    1235  host  step.p2 3.0 ms
    1238  host  step.p1 3.0 ms
    1242  host  step.p2 3.0 ms
    1245  host  step.p1 2.1 ms
    1248  host  step.p2 3.0 ms
    1251  host  step.p1 0.1 ms
    1251  host  step.p2 3.0 ms
    1254  host  step.p1 3.2 ms
    1258  host  step.p2 3.0 ms
    1261  host  step.p1 3.1 ms
    1265  host  step.p2 3.0 ms
    1268  host  step.p1 2.1 ms
    1272  host  step.p2 3.0 ms
    1275  host  step.p1 0.0 ms
    1275  host  step.p2 3.0 ms
    1278  host  step.p1 3.1 ms
    1282  host  step.p2 3.0 ms
    1285  host  step.p1 3.1 ms
    1289  host  step.p2 3.0 ms
    1292  host  step.p1 2.1 ms
    1295  host  step.p2 3.0 ms
    1298  host  step.p1 0.0 ms
    1298  host  step.p2 3.0 ms
    1301  host  step.p1 3.2 ms
    1305  host  step.p2 3.0 ms
    1308  host  step.p1 3.0 ms
    1312  host  step.p2 3.0 ms
    1315  host  step.p1 2.1 ms
    1318  host  step.p2 3.0 ms
    1321  host  step.p1 0.0 ms
    1321  host  step.p2 3.0 ms
    1324  host  step.p1 3.0 ms
    1329  host  step.p2 3.0 ms
    1332  host  step.p1 3.0 ms
    1336  host  step.p2 3.0 ms
    1339  host  step.p1 2.0 ms
    1342  host  step.p2 3.0 ms
    1345  host  step.p1 0.0 ms
    1345  host  step.p2 3.0 ms
    1348  host  step.p1 3.1 ms
    1352  host  step.p2 3.0 ms
    1355  host  step.p1 3.1 ms
    1359  host  step.p2 3.0 ms
    1362  host  step.p1 2.0 ms
    1365  host  step.p2 0.4 ms
    1366  host  step.p1 0.0 ms
    1366  host  step.p2 1.4 ms
    1367  host  step.p1 3.9 ms
    1372  host  step.p2 3.0 ms
    1375  host  step.p1 3.1 ms
    1379  host  step.p2 1.3 ms
    1380  host  step.p1 1.1 ms
    1382  host  step.p2 3.0 ms
    1385  host  step.p1 0.0 ms
    1385  host  step.p2 1.6 ms
    1387  host  step.p1 3.0 ms
    1391  host  step.p2 0.1 ms
    1391  host  step.p1 3.8 ms
    1396  host  step.p2 0.1 ms
    1396  host  step.p1 1.0 ms
    1398  host  step.p2 3.0 ms
    1401  host  step.p1 0.0 ms
    1401  host  step.p2 3.0 ms
    1404  host  step.p1 3.0 ms
    1408  host  step.p2 3.0 ms
    1411  host  step.p1 3.8 ms
    1416  host  step.p2 3.0 ms
    1419  host  step.p1 1.0 ms
    1421  host  step.p2 3.0 ms
    1424  host  step.p1 0.0 ms
    1424  host  step.p2 1.2 ms
    1426  host  step.p1 4.0 ms
    1431  host  step.p2 0.0 ms
    1431  host  step.p1 3.0 ms
    1435  host  step.p2 0.1 ms
    1435  host  step.p1 1.0 ms
    1437  host  step.p2 1.1 ms
    1438  host  step.p1 0.1 ms
    1438  host  step.p2 0.1 ms
    1438  host  step.p1 3.8 ms
    1443  host  step.p2 0.7 ms
    1444  host  step.p1 3.7 ms
    1449  host  step.p2 0.5 ms
    1449  host  step.p1 0.1 ms
    1449  host  step.p2 0.1 ms
    1449  host  step.p1 3.7 ms
    1454  host  step.p2 0.2 ms
    1455  host  step.p1 3.7 ms
    1459  host  step.p2 1.0 ms
    1460  host  step.p1 0.0 ms
    1460  host  step.p2 0.5 ms
    1461  host  step.p1 3.7 ms
    1466  host  step.p2 0.2 ms
    1466  host  step.p1 3.8 ms
    1471  host  step.p2 0.4 ms
    1472  host  step.p1 0.1 ms
```

second load (OPFS replica), 50,000 issues, 4x CPU:

```text
       1  page  html received
     125  page  DOMContentLoaded (main bundle ran)
     166  worker started
     172  worker fetch src-PAlZM3dh.js 1.4 ms 50 KB
     174  worker fetch syncbase_wasm_bg-CI5mh3fT.wasm 15.9 ms 2817 KB
     191  host  open.dirs 0.7 ms
     191  host  open 21.3 ms n=0
     192  host  open.restore 19.1 ms n=8
     213  worker fetch delta?lastSeq=208987&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.4 ms 0 KB
     221  host  live.subscribe 0.8 ms
     222  host  live.update 8.1 ms 1 KB
     230  host  live.read 0.1 ms
     234  host  live.subscribe 0.0 ms
     235  host  live.subscribe 0.0 ms
     236  host  live.subscribe 0.0 ms
     278  host  live.subscribe 0.9 ms
     279  host  live.subscribe 0.1 ms
     279  host  live.subscribe 0.0 ms
     279  host  live.subscribe 0.0 ms
     279  host  live.subscribe 0.0 ms
     279  host  live.subscribe 0.0 ms
     279  host  live.subscribe 0.0 ms
     279  host  live.subscribe 0.0 ms
     279  host  live.subscribe 0.0 ms
     279  host  live.subscribe 0.1 ms
     279  host  live.update 6.2 ms 79 KB
     285  host  live.update 5.8 ms 155 KB
     291  host  live.update 3.8 ms 78 KB
     295  host  live.update 3.6 ms 78 KB
     514  host  flush 0.8 ms n=0
     615  page  first paint of the screen
```

first load (empty replica), 5,000 issues:

```text
      96  page  html received
     154  page  DOMContentLoaded (main bundle ran)
     164  worker started
     171  worker fetch src-PAlZM3dh.js 1.1 ms 50 KB
     173  worker fetch syncbase_wasm_bg-CI5mh3fT.wasm 14.4 ms 2817 KB
     189  host  open.dirs 83.9 ms
     189  host  open 86.7 ms n=0
     273  host  open.restore 0.2 ms n=0
     276  host  bootstrap.fetch 6.7 ms n=10
     276  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 6.1 ms 3 KB
     282  host  bootstrap.ingest 3.3 ms n=10
     287  host  live.read 0.3 ms
     288  host  live.update 1.3 ms 0 KB
     290  host  live.subscribe 0.8 ms
     291  host  live.update 4.9 ms 1 KB
     297  host  live.subscribe 0.0 ms
     297  host  live.subscribe 0.0 ms
     298  host  live.subscribe 0.0 ms
     309  host  live.subscribe 0.9 ms
     310  host  remote.answer 4.7 ms 0 KB
     310  worker fetch query 4.2 ms 2 KB
     310  host  live.subscribe 0.4 ms
     310  worker fetch query 9.1 ms 105 KB
     310  host  remote.answer 11.1 ms 77 KB
     310  host  live.subscribe 0.2 ms
     311  host  slice.subscribe 9.2 ms n=1
     311  host  remote.answer 14.5 ms 0 KB
     311  worker fetch query 14.0 ms 2 KB
     311  host  live.subscribe 0.1 ms
     311  worker fetch query 21.0 ms 105 KB
     311  host  live.subscribe 0.1 ms
     311  host  remote.answer 22.8 ms 76 KB
     311  worker fetch query 24.5 ms 2 KB
     311  host  live.subscribe 0.1 ms
     311  host  remote.answer 25.0 ms 0 KB
     311  worker fetch query 31.8 ms 103 KB
     311  host  live.subscribe 0.1 ms
     311  host  remote.answer 11.9 ms 0 KB
     311  host  remote.answer 33.1 ms 74 KB
     311  worker fetch query 10.8 ms 2 KB
     311  worker fetch query 43.9 ms 104 KB
     311  host  live.subscribe 0.0 ms
     311  host  live.subscribe 0.1 ms
     311  host  remote.answer 45.1 ms 75 KB
     311  worker fetch query 33.2 ms 2 KB
     311  worker fetch query 38.2 ms 103 KB
     311  host  live.subscribe 0.0 ms
     311  host  remote.answer 33.7 ms 0 KB
     311  host  remote.answer 39.7 ms 75 KB
     320  host  slice.awaitRemote 37.0 ms
     322  host  live.update 0.7 ms 78 KB
     334  host  live.update 0.4 ms 78 KB
     344  host  live.update 0.3 ms 76 KB
     351  host  live.update 0.4 ms 77 KB
     356  host  live.update 0.4 ms 77 KB
     357  host  slice.fetch 93.1 ms n=1673
     357  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 75.7 ms 2600 KB
     450  host  slice.encode 4.6 ms n=1673 2118 KB
     455  host  slice.hydrate 41.2 ms n=1673
     455  host  step.p1 0.1 ms
     455  host  ingest 41.0 ms n=10 busy 30 ms
     455  host  step.p1 3.2 ms
     459  host  step.p1 3.8 ms
     464  host  step.p1 3.3 ms
     468  host  step.p1 1.2 ms
     470  host  step.p1 0.0 ms
     470  host  step.p1 3.1 ms
     475  host  step.p1 3.1 ms
     479  host  step.p1 2.0 ms
     482  host  step.p1 0.1 ms
     482  host  step.p1 3.8 ms
     487  host  step.p1 3.7 ms
     492  host  step.p1 0.0 ms
     492  host  step.p1 2.1 ms
     500  host  live.read 0.0 ms
     641  page  first paint of the screen
     807  host  flush 59.4 ms n=1683
     809  host  step.p2 5.4 ms
     815  host  step.p2 3.1 ms
     818  host  step.p2 3.1 ms
     821  host  step.p2 3.0 ms
     824  host  step.p2 3.0 ms
     827  host  step.p2 3.0 ms
     830  host  step.p2 3.0 ms
     833  host  step.p2 3.1 ms
     836  host  step.p2 3.1 ms
     839  host  step.p2 3.0 ms
     842  host  step.p2 3.1 ms
     845  host  step.p2 3.0 ms
     848  host  step.p2 3.0 ms
     851  host  step.p2 3.0 ms
     854  host  step.p2 1.5 ms
     856  host  step.p2 0.3 ms
     856  host  step.p2 1.2 ms
     857  host  step.p2 0.6 ms
     858  host  step.p2 0.7 ms
     858  host  step.p2 0.2 ms
     859  host  step.p2 0.7 ms
     859  host  step.p2 0.9 ms
     860  host  step.p2 1.1 ms
```

server-cold switch to Product Design, 5,000 issues:

```text
      -1  host  live.update 0.3 ms 78 KB
       5  host  live.update 0.2 ms 78 KB
       9  host  live.update 0.2 ms 77 KB
      10  host  slice.fetch 90.2 ms n=1669
      10  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 74.6 ms 2616 KB
      37  page  first paint of the screen
     100  host  slice.encode 3.5 ms n=1669 2134 KB
     103  host  step.p1 0.1 ms
     103  host  ingest 31.5 ms n=7 busy 24 ms
     103  host  slice.hydrate 31.5 ms n=1669
     103  host  step.p1 3.8 ms
     108  host  step.p1 3.5 ms
     113  host  step.p1 0.0 ms
     113  host  step.p1 3.7 ms
     117  host  step.p1 3.5 ms
     122  host  step.p1 0.1 ms
     122  host  step.p1 3.5 ms
     127  host  step.p1 3.6 ms
     132  host  step.p1 0.0 ms
     132  host  step.p1 1.8 ms
     139  host  live.read 0.0 ms
     446  host  flush 51.6 ms n=1669
     446  host  step.p2 3.4 ms
     450  host  step.p2 3.0 ms
     453  host  step.p2 3.1 ms
     456  host  step.p2 3.1 ms
     459  host  step.p2 3.0 ms
     462  host  step.p2 3.0 ms
     465  host  step.p2 3.0 ms
     468  host  step.p2 3.1 ms
     472  host  step.p2 3.0 ms
     475  host  step.p2 3.0 ms
     478  host  step.p2 3.0 ms
     481  host  step.p2 3.0 ms
     484  host  step.p2 3.0 ms
     487  host  step.p2 3.0 ms
     490  host  step.p2 0.8 ms
     490  host  step.p2 0.0 ms
     490  host  step.p2 0.9 ms
     491  host  step.p2 0.1 ms
     491  host  step.p2 0.3 ms
     492  host  step.p2 0.2 ms
     492  host  step.p2 0.4 ms
     492  host  step.p2 0.7 ms
     493  host  step.p2 0.9 ms
```

server-cold switch to Cloud Platform, 5,000 issues:

```text
       3  host  slice.awaitRemote 23.1 ms
       5  host  live.update 0.5 ms 78 KB
      13  host  live.update 0.4 ms 77 KB
      20  host  live.update 0.4 ms 77 KB
      26  host  live.update 0.3 ms 78 KB
      26  host  slice.fetch 79.8 ms n=1667
      27  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 64.3 ms 2595 KB
      34  page  first paint of the screen
     106  host  slice.encode 5.4 ms n=1667 2114 KB
     112  host  ingest 33.3 ms n=7 busy 23 ms
     112  host  slice.hydrate 33.3 ms n=1667
     114  host  step.p1 0.1 ms
     114  host  step.p1 3.4 ms
     118  host  step.p1 3.4 ms
     123  host  step.p1 0.0 ms
     123  host  step.p1 3.5 ms
     127  host  step.p1 3.6 ms
     132  host  step.p1 0.0 ms
     132  host  step.p1 3.4 ms
     137  host  step.p1 3.5 ms
     142  host  step.p1 0.0 ms
     142  host  step.p1 2.0 ms
     148  host  live.read 0.1 ms
     456  host  flush 32.7 ms n=1667
     456  host  step.p2 3.0 ms
     459  host  step.p2 3.0 ms
     462  host  step.p2 3.0 ms
     465  host  step.p2 3.0 ms
     468  host  step.p2 3.0 ms
     471  host  step.p2 3.1 ms
     474  host  step.p2 3.0 ms
     477  host  step.p2 3.0 ms
     480  host  step.p2 2.2 ms
     483  host  step.p2 0.1 ms
     483  host  step.p2 0.6 ms
     483  host  step.p2 0.1 ms
     483  host  step.p2 0.2 ms
     484  host  step.p2 0.2 ms
     484  host  step.p2 0.3 ms
     484  host  step.p2 0.6 ms
     485  host  step.p2 0.8 ms
```

second load (OPFS replica), 5,000 issues:

```text
       1  page  html received
      56  page  DOMContentLoaded (main bundle ran)
      66  worker started
      71  worker fetch src-PAlZM3dh.js 0.7 ms 50 KB
      73  worker fetch syncbase_wasm_bg-CI5mh3fT.wasm 14.3 ms 2817 KB
      88  host  open.dirs 1.0 ms
      88  host  open 8.3 ms n=0
      89  host  open.restore 6.6 ms n=8
      97  worker fetch delta?lastSeq=16084&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
      99  host  live.subscribe 0.8 ms
     100  host  live.update 7.1 ms 1 KB
     108  host  live.subscribe 0.1 ms
     108  host  live.read 0.0 ms
     108  host  live.subscribe 0.1 ms
     108  host  live.subscribe 0.0 ms
     120  host  live.subscribe 0.6 ms
     120  host  live.subscribe 0.0 ms
     120  host  live.subscribe 0.0 ms
     120  host  live.subscribe 0.0 ms
     120  host  live.subscribe 0.1 ms
     120  host  live.subscribe 0.0 ms
     120  host  live.subscribe 0.0 ms
     120  host  live.subscribe 0.1 ms
     120  host  live.subscribe 0.0 ms
     120  host  live.subscribe 0.0 ms
     120  host  live.update 4.0 ms 78 KB
     125  host  live.update 3.4 ms 154 KB
     128  host  live.update 6.9 ms 77 KB
     135  host  live.update 1.2 ms 77 KB
     403  host  flush 2.6 ms n=0
     463  page  first paint of the screen
```

first load (empty replica), 5,000 issues, 4x CPU:

```text
      50  page  html received
     192  page  DOMContentLoaded (main bundle ran)
     234  worker started
     240  worker fetch src-PAlZM3dh.js 0.7 ms 50 KB
     242  worker fetch syncbase_wasm_bg-CI5mh3fT.wasm 14.6 ms 2817 KB
     257  host  open.dirs 81.9 ms
     257  host  open 84.5 ms n=0
     339  host  open.restore 0.1 ms n=0
     342  host  bootstrap.fetch 3.1 ms n=10
     342  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2.7 ms 3 KB
     345  host  bootstrap.ingest 3.4 ms n=10
     351  host  live.read 0.2 ms
     352  host  live.update 1.2 ms 0 KB
     358  host  live.subscribe 0.8 ms
     359  host  live.update 4.5 ms 1 KB
     366  host  live.subscribe 0.0 ms
     368  host  live.subscribe 0.0 ms
     369  host  live.subscribe 0.0 ms
     410  host  live.subscribe 1.0 ms
     410  host  remote.answer 3.8 ms 0 KB
     410  worker fetch query 3.4 ms 2 KB
     411  host  live.subscribe 0.1 ms
     411  worker fetch query 9.0 ms 105 KB
     411  host  live.subscribe 0.2 ms
     411  host  remote.answer 11.2 ms 76 KB
     411  host  slice.subscribe 9.1 ms n=1
     411  worker fetch query 15.7 ms 2 KB
     411  host  live.subscribe 0.1 ms
     411  host  remote.answer 15.9 ms 0 KB
     411  worker fetch query 20.7 ms 105 KB
     411  host  live.subscribe 0.2 ms
     411  host  remote.answer 22.3 ms 76 KB
     411  host  remote.answer 23.3 ms 0 KB
     411  worker fetch query 23.1 ms 2 KB
     411  worker fetch query 28.4 ms 103 KB
     411  host  live.subscribe 0.0 ms
     411  host  live.subscribe 0.1 ms
     411  host  remote.answer 13.2 ms 0 KB
     411  host  remote.answer 29.5 ms 74 KB
     411  worker fetch query 12.6 ms 2 KB
     411  worker fetch query 52.3 ms 104 KB
     411  host  live.subscribe 0.0 ms
     411  host  live.subscribe 0.1 ms
     411  host  remote.answer 30.2 ms 0 KB
     411  host  remote.answer 53.3 ms 76 KB
     411  worker fetch query 29.9 ms 2 KB
     411  worker fetch query 35.3 ms 104 KB
     411  host  live.subscribe 0.0 ms
     411  host  remote.answer 36.5 ms 75 KB
     420  host  slice.awaitRemote 45.4 ms
     422  host  live.update 0.7 ms 78 KB
     433  host  live.update 0.3 ms 78 KB
     441  host  live.update 0.3 ms 76 KB
     448  host  live.update 0.3 ms 77 KB
     465  host  live.update 0.4 ms 77 KB
     465  host  slice.fetch 209.4 ms n=1673
     465  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 193.2 ms 2603 KB
     649  host  flush 7.6 ms n=10
     650  host  step.p2 2.2 ms
     652  host  step.p2 0.3 ms
     652  host  step.p2 0.4 ms
     653  host  step.p2 0.4 ms
     653  host  step.p2 0.2 ms
     654  host  step.p2 0.3 ms
     675  host  slice.encode 4.5 ms n=1673 2121 KB
     679  host  ingest 43.9 ms n=11 busy 31 ms
     679  host  slice.hydrate 43.9 ms n=1673
     679  host  step.p1 0.2 ms
     679  host  step.p1 3.2 ms
     684  host  step.p1 3.9 ms
     689  host  step.p1 3.5 ms
     693  host  step.p1 1.2 ms
     696  host  step.p1 0.0 ms
     696  host  step.p1 3.2 ms
     700  host  step.p1 3.1 ms
     704  host  step.p1 2.2 ms
     708  host  step.p1 0.0 ms
     708  host  step.p1 3.1 ms
     712  host  step.p1 3.8 ms
     717  host  step.p1 1.1 ms
     719  host  step.p1 0.0 ms
     719  host  step.p1 2.2 ms
     730  host  live.read 0.0 ms
     736  page  first paint of the screen
    1024  host  flush 33.9 ms n=1673
    1024  host  step.p2 3.0 ms
    1027  host  step.p2 3.0 ms
    1030  host  step.p2 3.1 ms
    1033  host  step.p2 3.0 ms
    1036  host  step.p2 3.1 ms
    1039  host  step.p2 3.0 ms
    1042  host  step.p2 3.0 ms
    1045  host  step.p2 3.0 ms
    1048  host  step.p2 1.1 ms
    1049  host  step.p2 0.1 ms
    1049  host  step.p2 0.9 ms
    1050  host  step.p2 0.1 ms
    1050  host  step.p2 0.4 ms
    1051  host  step.p2 0.2 ms
    1051  host  step.p2 0.4 ms
    1051  host  step.p2 0.8 ms
    1052  host  step.p2 1.0 ms
```

server-cold switch to Product Design, 5,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.2 ms
       1  host  remote.answer 5.9 ms 76 KB
       2  worker fetch query 4.7 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 6.8 ms 0 KB
       2  worker fetch query 6.0 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  worker fetch query 10.2 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  host  slice.subscribe 10.2 ms n=1
       2  host  remote.answer 11.2 ms 77 KB
       2  worker fetch query 11.6 ms 2 KB
       2  worker fetch query 15.4 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 11.6 ms 0 KB
       2  host  remote.answer 16.3 ms 77 KB
       2  worker fetch query 16.8 ms 2 KB
       2  worker fetch query 18.2 ms 2 KB
       2  worker fetch query 22.3 ms 104 KB
       2  worker fetch query 29.1 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 16.8 ms 0 KB
       2  host  remote.answer 18.3 ms 0 KB
       2  host  remote.answer 23.4 ms 76 KB
       2  host  remote.answer 30.2 ms 77 KB
       2  worker fetch query 24.4 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 24.5 ms 0 KB
       7  host  live.update 0.4 ms 78 KB
      12  host  slice.awaitRemote 20.6 ms
      13  host  live.update 0.3 ms 78 KB
      18  host  live.update 0.3 ms 78 KB
      25  host  live.update 0.3 ms 77 KB
      32  host  live.update 0.2 ms 78 KB
      33  host  slice.fetch 89.8 ms n=1669
      33  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 72.5 ms 2616 KB
      96  page  first paint of the screen
     122  host  slice.encode 3.6 ms n=1669 2134 KB
     126  host  step.p1 0.1 ms
     126  host  ingest 32.7 ms n=8 busy 24 ms
     126  host  slice.hydrate 32.7 ms n=1669
     126  host  step.p1 3.1 ms
     130  host  step.p1 3.6 ms
     135  host  step.p1 0.9 ms
     136  host  step.p1 0.0 ms
     136  host  step.p1 3.7 ms
     141  host  step.p1 3.7 ms
     146  host  step.p1 0.0 ms
     146  host  step.p1 3.6 ms
     151  host  step.p1 3.5 ms
     155  host  step.p1 0.1 ms
     156  host  step.p1 1.9 ms
     162  host  live.read 0.0 ms
     459  host  flush 26.9 ms n=1669
     459  host  step.p2 3.0 ms
     462  host  step.p2 3.0 ms
     465  host  step.p2 3.0 ms
     468  host  step.p2 3.0 ms
     471  host  step.p2 3.0 ms
     474  host  step.p2 3.0 ms
     477  host  step.p2 2.8 ms
     480  host  step.p2 0.0 ms
     480  host  step.p2 0.7 ms
     481  host  step.p2 0.0 ms
     481  host  step.p2 0.3 ms
     481  host  step.p2 0.1 ms
     481  host  step.p2 0.4 ms
     482  host  step.p2 0.5 ms
     482  host  step.p2 0.7 ms
```

server-cold switch to Cloud Platform, 5,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 6.3 ms 77 KB
       2  worker fetch query 5.2 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  worker fetch query 6.6 ms 2 KB
       2  worker fetch query 11.2 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 7.0 ms 0 KB
       2  host  slice.subscribe 11.3 ms n=1
       2  host  remote.answer 12.2 ms 76 KB
       2  worker fetch query 12.7 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 12.9 ms 0 KB
       2  worker fetch query 17.9 ms 103 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 18.8 ms 75 KB
       2  worker fetch query 19.4 ms 2 KB
       2  worker fetch query 20.9 ms 2 KB
       2  worker fetch query 32.2 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 19.5 ms 0 KB
       2  host  remote.answer 21.0 ms 0 KB
       2  host  remote.answer 33.2 ms 76 KB
       2  worker fetch query 25.4 ms 104 KB
       2  worker fetch query 27.4 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 26.3 ms 76 KB
       2  host  remote.answer 27.5 ms 0 KB
       8  host  live.update 0.3 ms 78 KB
      13  host  slice.awaitRemote 22.7 ms
      14  host  live.update 0.3 ms 78 KB
      21  host  live.update 0.2 ms 77 KB
      29  host  live.update 0.2 ms 77 KB
      35  host  live.update 0.4 ms 78 KB
      36  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 74.3 ms 2595 KB
      36  host  slice.fetch 92.1 ms n=1667
      69  page  first paint of the screen
     128  host  slice.encode 3.6 ms n=1667 2114 KB
     131  host  ingest 34.3 ms n=7 busy 24 ms
     131  host  slice.hydrate 34.3 ms n=1667
     134  host  step.p1 0.1 ms
     134  host  step.p1 3.8 ms
     138  host  step.p1 3.6 ms
     143  host  step.p1 0.0 ms
     143  host  step.p1 3.5 ms
     148  host  step.p1 3.6 ms
     152  host  step.p1 0.0 ms
     152  host  step.p1 3.6 ms
     157  host  step.p1 3.6 ms
     162  host  step.p1 0.0 ms
     162  host  step.p1 2.0 ms
     169  host  live.read 0.0 ms
     475  host  flush 26.5 ms n=1667
     475  host  step.p2 3.0 ms
     478  host  step.p2 3.0 ms
     481  host  step.p2 3.0 ms
     484  host  step.p2 3.0 ms
     487  host  step.p2 3.0 ms
     490  host  step.p2 3.0 ms
     493  host  step.p2 2.5 ms
     496  host  step.p2 0.1 ms
     496  host  step.p2 0.6 ms
     496  host  step.p2 0.0 ms
     496  host  step.p2 0.2 ms
     497  host  step.p2 0.2 ms
     497  host  step.p2 0.3 ms
     497  host  step.p2 0.5 ms
     498  host  step.p2 0.8 ms
```

second load (OPFS replica), 5,000 issues, 4x CPU:

```text
       2  page  html received
     122  page  DOMContentLoaded (main bundle ran)
     161  worker started
     166  worker fetch src-PAlZM3dh.js 0.4 ms 50 KB
     168  worker fetch syncbase_wasm_bg-CI5mh3fT.wasm 15.1 ms 2817 KB
     183  host  open.dirs 0.7 ms
     183  host  open 6.4 ms n=0
     184  host  open.restore 5.1 ms n=2
     190  worker fetch delta?lastSeq=34867&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.5 ms 0 KB
     197  host  live.subscribe 0.8 ms
     198  host  live.update 8.0 ms 1 KB
     206  host  live.read 0.1 ms
     209  host  live.subscribe 0.0 ms
     211  host  live.subscribe 0.0 ms
     212  host  live.subscribe 0.0 ms
     252  host  live.subscribe 0.7 ms
     253  host  live.subscribe 0.2 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.1 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.0 ms
     253  host  live.update 3.6 ms 78 KB
     257  host  live.update 3.3 ms 154 KB
     262  host  live.update 2.5 ms 154 KB
     492  host  flush 0.8 ms n=0
     584  page  first paint of the screen
```
