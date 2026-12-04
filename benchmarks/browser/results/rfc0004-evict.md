# Chrome benchmark: rfc0004-evict

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 37.5 (37.5 to 42.9) **fail** | 58.6 | 37.3 (34.8 to 38.1) **fail** | 57.5 |
| status change: optimistic paint (the new status in the click's frame) p95 | < 16 ms | 15.1 (12.9 to 24.2) **fail** | 39.1 | 22.9 (18.7 to 24.4) **fail** | 39.8 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 28.3 (19.0 to 32.6) pass | 32.4 | 29.2 (26.7 to 30.3) pass | 32.5 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 41.6 (32.0 to 44.4) **fail** | 48.9 | 41.3 (34.2 to 43.5) **fail** | 36.8 |
| search keystroke: key to paint p95 | < 33 ms | 47.7 (39.9 to 52.1) **fail** | 33.8 | 39.0 (36.3 to 41.5) **fail** | 34.3 |
| title edit: key to paint p95 | < 16 ms | 8.8 (8.3 to 10.1) pass | 8.4 | 8.3 (8.2 to 9.9) pass | 8.5 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 4.0) **fail** | 0.00 | 0.00 (0.00 to 4.0) **fail** | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 6.2 (5.8 to 6.5) | 5.4 | 6.4 (5.6 to 8.4) | 5.7 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.60 (0.60 to 0.70) pass | 2.3 | 0.60 (0.50 to 0.70) pass | 0.50 |
| host update, 50-row view: React render + commit p95 | reported | 3.8 (2.5 to 3.9) | 9.1 | 6.3 (6.3 to 6.6) | 8.2 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 5.5 (4.9 to 5.9) **fail** | 22.9 | 1.4 (1.3 to 1.4) pass | 4.6 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 3.7 (3.6 to 4.0) | 15.4 | 3.2 (2.9 to 3.2) | 12.5 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 2.0 | 0.00 (0.00 to 0.00) pass | 1.0 |
| first load: longest main-thread task (trace) | reported | 22.9 (22.5 to 23.5) | 85.9 | 21.5 (21.5 to 22.0) | 88.8 |
| first load: time to first screen | reported | 701 (556 to 746) | 841 | 618 (612 to 665) | 765 |
| first load: time until interactive | reported | 701 (556 to 746) | 841 | 618 (612 to 665) | 765 |
| second load (OPFS): time to first screen | reported | 471 (468 to 477) | 603 | 453 (452 to 468) | 583 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 25.9 (25.7 to 25.9) | 25.8 | 15.6 (15.6 to 15.7) | 15.8 |
| worker JS heap (MB) | reported | 2.3 (2.2 to 2.3) | 2.2 | 2.0 (2.0 to 2.0) | 2.0 |
| worker ArrayBuffer backing store (MB) | reported | 23.3 (23.3 to 23.3) | 23.3 | 3.7 (3.7 to 3.7) | 2.6 |
| worker WebAssembly memory, the engine (MB) | < 150 MB | 122 (122 to 123) pass | 123 | 23.9 (23.5 to 23.9) pass | 26.8 |
| screen changes during the hand-over to local results (first load and server-cold switches) | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| slice fetches during the cold switches | 0 | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| worker WebAssembly growth over the cold switches (MB) | 8 at most | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| server-cold view switch (the team's issues not local yet) | reported | 67.6 (57.5 to 69.9) | 119 | 52.6 (33.7 to 53.2) | 92.0 |
| sessions stopped before the last step (the reason is under the table; the run fails) | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |

Page heap, 50,000 minus 5,000 issues: 10.2 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 37.3 | 37.5 |
| view switch, preloaded p95 (ms) | 29.2 | 28.3 |
| search keystroke p95 (ms) | 39.0 | 47.7 |
| title edit p95 (ms) | 8.3 | 8.8 |
| host update, 50-row view, script p95 (ms) | 0.60 | 0.60 |
| host update, 2,500-row view, script p95 (ms) | 1.4 | 5.5 |
| page JS heap (MB) | 15.6 | 25.9 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2580 rows; 50000:4: 50-row view 58 rows, 2,500-row view 2580 rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view 2 rows, 2,500-row view 533 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues:

```text
       2  page  html received
      51  page  DOMContentLoaded (main bundle ran)
      67  worker started
      76  worker fetch src-CKIcblgG.js 0.6 ms 50 KB
      78  worker fetch syncbase_wasm_bg-DIlDgjMw.wasm 11.6 ms 2800 KB
      91  host  open.dirs 88.5 ms
      91  host  open 96.5 ms n=0
     179  host  open.restore 0.4 ms n=0
     188  host  bootstrap.fetch 13.2 ms n=10
     188  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 12.4 ms 3 KB
     201  host  bootstrap.ingest 3.5 ms n=10
     210  host  live.read 0.3 ms
     211  host  live.update 1.4 ms 0 KB
     215  host  live.subscribe 0.7 ms
     216  host  live.update 4.6 ms 1 KB
     221  host  live.subscribe 0.0 ms
     222  host  live.subscribe 0.0 ms
     222  host  live.subscribe 0.1 ms
     235  host  live.subscribe 1.1 ms
     235  host  remote.answer 9.2 ms 0 KB
     236  worker fetch query 8.6 ms 2 KB
     236  host  live.subscribe 0.1 ms
     236  host  remote.answer 24.5 ms 77 KB
     236  worker fetch query 22.2 ms 106 KB
     236  host  live.subscribe 0.2 ms
     236  worker fetch query 35.2 ms 2 KB
     236  host  slice.subscribe 26.3 ms n=1
     236  host  remote.answer 35.4 ms 0 KB
     236  host  live.subscribe 0.1 ms
     236  worker fetch query 42.0 ms 105 KB
     236  worker fetch query 47.9 ms 2 KB
     236  host  live.subscribe 0.1 ms
     236  host  remote.answer 43.8 ms 77 KB
     236  host  remote.answer 48.1 ms 0 KB
     236  worker fetch query 55.4 ms 103 KB
     236  host  live.subscribe 0.0 ms
     236  host  live.subscribe 0.1 ms
     236  host  remote.answer 56.7 ms 75 KB
     236  worker fetch query 30.7 ms 2 KB
     236  worker fetch query 77.4 ms 104 KB
     236  host  live.subscribe 0.1 ms
     236  host  remote.answer 31.0 ms 0 KB
     236  host  remote.answer 78.6 ms 76 KB
     237  host  live.subscribe 0.1 ms
     237  worker fetch query 59.7 ms 2 KB
     237  worker fetch query 68.3 ms 104 KB
     237  host  live.subscribe 0.1 ms
     237  host  remote.answer 59.9 ms 0 KB
     237  host  remote.answer 69.7 ms 76 KB
     261  host  live.update 0.8 ms 78 KB
     262  host  slice.awaitRemote 53.3 ms
     280  host  live.update 0.4 ms 78 KB
     293  host  live.update 0.3 ms 76 KB
     307  host  live.update 0.3 ms 77 KB
     315  host  live.update 0.4 ms 77 KB
     316  host  slice.fetch 764.6 ms n=16673
     316  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 598.6 ms 26126 KB
     509  host  flush 7.7 ms n=10
     509  host  step.p2 2.2 ms
     512  host  step.p2 0.4 ms
     512  host  step.p2 0.3 ms
     512  host  step.p2 0.4 ms
     513  host  step.p2 0.2 ms
     513  host  step.p2 0.3 ms
     556  page  first paint of the screen
    1080  host  slice.encode 40.8 ms n=16673 21313 KB
    1121  host  slice.hydrate 450.3 ms n=16673
    1121  host  ingest 450.2 ms n=77 busy 252 ms
    1123  host  step.p1 0.2 ms
    1124  host  step.p1 3.3 ms
    1128  host  step.p1 3.9 ms
    1132  host  step.p1 3.0 ms
    1136  host  step.p1 2.2 ms
    1139  host  step.p1 0.0 ms
    1139  host  step.p1 3.1 ms
    1143  host  step.p1 3.4 ms
    1147  host  step.p1 2.0 ms
    1149  host  step.p1 0.0 ms
    1149  host  step.p1 3.8 ms
    1154  host  step.p1 3.7 ms
    1158  host  step.p1 0.0 ms
    1158  host  step.p1 3.7 ms
    1163  host  step.p1 3.7 ms
    1167  host  step.p1 0.0 ms
    1167  host  step.p1 3.7 ms
    1171  host  step.p1 3.8 ms
    1176  host  step.p1 0.0 ms
    1176  host  step.p1 3.5 ms
    1180  host  step.p1 3.7 ms
    1185  host  step.p1 0.0 ms
    1185  host  step.p1 3.6 ms
    1189  host  step.p1 3.5 ms
    1193  host  step.p1 0.0 ms
    1193  host  step.p1 3.8 ms
    1198  host  step.p1 3.6 ms
    1202  host  step.p1 0.0 ms
    1202  host  step.p1 3.8 ms
    1207  host  step.p1 3.6 ms
    1211  host  step.p1 0.0 ms
    1211  host  step.p1 3.6 ms
    1215  host  step.p1 3.6 ms
    1220  host  step.p1 0.0 ms
    1220  host  step.p1 3.6 ms
    1224  host  step.p1 3.7 ms
    1229  host  step.p1 0.0 ms
    1229  host  step.p1 3.7 ms
    1233  host  step.p1 3.7 ms
    1238  host  step.p1 0.0 ms
    1238  host  step.p1 3.7 ms
    1242  host  step.p1 3.7 ms
    1247  host  step.p1 0.0 ms
    1247  host  step.p1 3.6 ms
    1251  host  step.p1 3.7 ms
    1256  host  step.p1 0.0 ms
    1256  host  step.p1 3.1 ms
    1260  host  step.p1 3.6 ms
    1264  host  step.p1 1.1 ms
    1266  host  step.p1 0.1 ms
    1266  host  step.p1 3.9 ms
    1271  host  step.p1 3.8 ms
    1277  host  step.p1 0.0 ms
    1278  host  step.p1 3.0 ms
    1281  host  step.p1 3.0 ms
    1285  host  step.p1 1.9 ms
    1288  host  step.p1 0.2 ms
    1288  host  step.p1 3.6 ms
    1293  host  flush 322.5 ms n=8960
    1293  host  step.p1 3.4 ms
    1297  host  step.p2 3.0 ms
    1300  host  step.p1 0.0 ms
    1300  host  step.p2 3.0 ms
    1303  host  step.p1 3.7 ms
    1308  host  step.p2 3.0 ms
    1311  host  step.p1 3.7 ms
    1316  host  step.p2 3.0 ms
    1319  host  step.p1 0.0 ms
    1319  host  step.p2 3.0 ms
    1322  host  step.p1 3.8 ms
    1327  host  step.p2 3.0 ms
    1330  host  step.p1 3.8 ms
    1335  host  step.p2 3.0 ms
    1338  host  step.p1 0.1 ms
    1338  host  step.p2 3.1 ms
    1341  host  step.p1 3.9 ms
    1346  host  step.p2 3.0 ms
    1349  host  step.p1 3.0 ms
    1353  host  step.p2 3.0 ms
    1356  host  step.p1 0.9 ms
    1358  host  step.p2 3.0 ms
    1361  host  step.p1 0.0 ms
    1361  host  step.p2 3.0 ms
    1364  host  step.p1 3.0 ms
    1368  host  step.p2 3.0 ms
    1371  host  step.p1 3.8 ms
    1376  host  step.p2 3.0 ms
    1379  host  step.p1 1.1 ms
    1381  host  step.p2 3.0 ms
    1384  host  step.p1 0.1 ms
    1384  host  step.p2 3.0 ms
    1387  host  step.p1 3.8 ms
    1392  host  step.p2 3.0 ms
    1395  host  step.p1 3.8 ms
    1400  host  step.p2 3.0 ms
    1403  host  step.p1 0.1 ms
    1403  host  step.p2 3.0 ms
    1406  host  step.p1 3.0 ms
    1410  host  step.p2 3.0 ms
    1413  host  step.p1 3.0 ms
    1417  host  step.p2 3.0 ms
    1420  host  step.p1 2.0 ms
    1423  host  step.p2 3.0 ms
    1426  host  step.p1 0.0 ms
    1426  host  step.p2 3.0 ms
    1429  host  step.p1 3.1 ms
    1433  host  step.p2 3.1 ms
    1436  host  step.p1 3.1 ms
    1441  host  step.p2 3.0 ms
    1444  host  step.p1 2.0 ms
    1447  host  step.p2 3.0 ms
    1450  host  step.p1 0.1 ms
    1450  host  step.p2 3.0 ms
    1453  host  step.p1 3.0 ms
    1457  host  step.p2 3.0 ms
    1460  host  step.p1 3.1 ms
    1464  host  step.p2 3.0 ms
    1467  host  step.p1 2.1 ms
    1470  host  step.p2 1.5 ms
    1472  host  step.p1 0.1 ms
    1472  host  step.p2 2.1 ms
    1474  host  step.p1 3.5 ms
    1479  host  step.p2 0.1 ms
    1479  host  step.p1 3.8 ms
    1484  host  step.p2 0.0 ms
    1484  host  step.p1 0.1 ms
    1484  host  step.p2 0.0 ms
    1484  host  step.p1 3.8 ms
    1489  host  step.p2 0.0 ms
    1489  host  step.p1 3.7 ms
    1493  host  step.p2 3.0 ms
    1496  host  step.p1 0.0 ms
```

server-cold switch to Product Design, 50,000 issues:

```text
      -1  host  live.update 0.3 ms 79 KB
       9  host  live.update 0.3 ms 78 KB
      23  host  live.update 0.3 ms 77 KB
      33  host  live.update 0.2 ms 78 KB
      34  host  slice.fetch 718.5 ms n=16669
      34  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 557.9 ms 26165 KB
      48  page  first paint of the screen
     752  host  slice.encode 37.6 ms n=16669 21353 KB
     790  host  ingest 408.6 ms n=71 busy 238 ms
     790  host  slice.hydrate 408.6 ms n=16669
     792  host  step.p1 0.0 ms
     792  host  step.p1 3.6 ms
     797  host  step.p1 3.5 ms
     801  host  step.p1 0.0 ms
     801  host  step.p1 3.4 ms
     805  host  step.p1 3.5 ms
     809  host  step.p1 0.1 ms
     809  host  step.p1 3.5 ms
     813  host  step.p1 3.5 ms
     817  host  step.p1 0.0 ms
     817  host  step.p1 3.5 ms
     821  host  step.p1 3.7 ms
     825  host  step.p1 0.0 ms
     825  host  step.p1 3.6 ms
     830  host  step.p1 3.6 ms
     834  host  step.p1 0.0 ms
     834  host  step.p1 3.6 ms
     838  host  step.p1 3.6 ms
     842  host  step.p1 0.0 ms
     842  host  step.p1 3.7 ms
     846  host  step.p1 3.5 ms
     851  host  step.p1 0.0 ms
     851  host  step.p1 3.6 ms
     855  host  step.p1 3.6 ms
     859  host  step.p1 0.0 ms
     859  host  step.p1 3.6 ms
     863  host  step.p1 3.5 ms
     867  host  step.p1 0.0 ms
     867  host  step.p1 3.5 ms
     871  host  step.p1 3.5 ms
     876  host  step.p1 0.1 ms
     876  host  step.p1 3.5 ms
     880  host  step.p1 3.6 ms
     884  host  step.p1 0.0 ms
     884  host  step.p1 3.6 ms
     888  host  step.p1 3.5 ms
     893  host  step.p1 0.0 ms
     893  host  step.p1 3.5 ms
     897  host  step.p1 3.7 ms
     901  host  step.p1 0.1 ms
     901  host  step.p1 3.6 ms
     906  host  step.p1 3.6 ms
     910  host  step.p1 0.0 ms
     910  host  step.p1 3.0 ms
     914  host  step.p1 3.5 ms
     918  host  step.p1 0.9 ms
     920  host  step.p1 0.0 ms
     920  host  step.p1 3.6 ms
     924  host  step.p1 3.6 ms
     928  host  step.p1 0.0 ms
     928  host  step.p1 3.7 ms
     933  host  step.p1 3.6 ms
     937  host  step.p1 0.0 ms
     937  host  step.p1 3.6 ms
     942  host  step.p1 3.6 ms
     946  host  step.p1 0.1 ms
     946  host  step.p1 3.5 ms
     951  host  step.p1 3.6 ms
     955  host  step.p1 0.0 ms
     955  host  step.p1 3.5 ms
     960  host  step.p1 3.3 ms
     960  host  flush 307.8 ms n=9984
     964  host  step.p2 3.0 ms
     967  host  step.p1 0.0 ms
     967  host  step.p2 3.0 ms
     970  host  step.p1 3.5 ms
     974  host  step.p2 3.0 ms
     977  host  step.p1 3.6 ms
     982  host  step.p2 3.0 ms
     985  host  step.p1 0.0 ms
     985  host  step.p2 3.0 ms
     988  host  step.p1 3.7 ms
     993  host  step.p2 3.0 ms
     996  host  step.p1 3.8 ms
    1000  host  step.p2 3.0 ms
    1003  host  step.p1 0.0 ms
    1003  host  step.p2 3.0 ms
    1006  host  step.p1 3.7 ms
    1011  host  step.p2 3.0 ms
    1014  host  step.p1 3.7 ms
    1019  host  step.p2 3.0 ms
    1022  host  step.p1 0.2 ms
    1022  host  step.p2 3.0 ms
    1025  host  step.p1 3.9 ms
    1030  host  step.p2 3.1 ms
    1033  host  step.p1 3.7 ms
    1038  host  step.p2 3.0 ms
    1041  host  step.p1 0.0 ms
    1041  host  step.p2 3.0 ms
    1044  host  step.p1 3.8 ms
    1049  host  step.p2 3.0 ms
    1052  host  step.p1 3.7 ms
    1057  host  step.p2 3.0 ms
    1060  host  step.p1 0.1 ms
    1060  host  step.p2 3.0 ms
    1063  host  step.p1 3.0 ms
    1067  host  step.p2 3.0 ms
    1071  host  step.p1 3.8 ms
    1076  host  step.p2 3.1 ms
    1079  host  step.p1 1.0 ms
    1081  host  step.p2 3.0 ms
    1084  host  step.p1 0.0 ms
    1084  host  step.p2 3.0 ms
    1087  host  step.p1 3.0 ms
    1091  host  step.p2 3.1 ms
    1094  host  step.p1 3.0 ms
    1098  host  step.p2 3.0 ms
    1101  host  step.p1 2.0 ms
    1104  host  step.p2 3.0 ms
    1107  host  step.p1 0.0 ms
    1107  host  step.p2 3.0 ms
    1110  host  step.p1 3.0 ms
    1114  host  step.p2 3.0 ms
    1117  host  step.p1 3.8 ms
    1122  host  step.p2 3.0 ms
    1125  host  step.p1 1.0 ms
    1127  host  step.p2 3.0 ms
    1130  host  step.p1 0.0 ms
    1130  host  step.p2 3.0 ms
    1133  host  step.p1 3.8 ms
    1138  host  step.p2 3.1 ms
    1141  host  step.p1 3.8 ms
    1146  host  step.p2 1.5 ms
    1148  host  step.p1 0.1 ms
    1148  host  step.p2 1.6 ms
    1150  host  step.p1 3.5 ms
    1154  host  step.p2 0.0 ms
    1154  host  step.p1 3.8 ms
    1159  host  step.p2 0.0 ms
    1159  host  step.p1 0.1 ms
    1159  host  step.p2 0.0 ms
    1159  host  step.p1 3.7 ms
    1164  host  step.p2 0.0 ms
    1164  host  step.p1 3.8 ms
    1169  host  step.p2 3.0 ms
    1172  host  step.p1 0.0 ms
    1172  host  step.p2 3.0 ms
    1175  host  step.p1 3.7 ms
    1180  host  step.p2 0.1 ms
    1180  host  step.p1 3.0 ms
    1184  host  step.p2 0.0 ms
    1184  host  step.p1 1.0 ms
    1186  host  step.p2 0.0 ms
    1186  host  step.p1 0.1 ms
    1186  host  step.p2 3.0 ms
    1189  host  step.p1 3.6 ms
    1194  host  step.p2 3.0 ms
    1197  host  step.p1 0.4 ms
    1202  host  step.p2 0.6 ms
    1206  host  live.read 0.0 ms
    1206  host  step.p2 0.0 ms
    1206  host  step.p2 0.2 ms
    1206  host  step.p2 3.0 ms
    1209  host  step.p2 3.0 ms
    1212  host  step.p2 3.0 ms
    1215  host  step.p2 3.0 ms
    1218  host  step.p2 3.0 ms
    1221  host  step.p2 3.0 ms
    1224  host  step.p2 3.0 ms
    1227  host  step.p2 3.0 ms
    1230  host  step.p2 0.0 ms
    1230  host  step.p2 0.1 ms
    1230  host  step.p2 0.1 ms
    1230  host  step.p2 1.5 ms
    1232  host  step.p2 0.1 ms
    1232  host  step.p2 0.7 ms
    1232  host  step.p2 0.8 ms
    1233  host  step.p2 0.4 ms
    1234  host  step.p2 0.3 ms
    1234  host  step.p2 0.8 ms
    1235  host  step.p2 0.9 ms
    1236  host  step.p2 0.2 ms
    1236  host  step.p2 0.3 ms
    1236  host  step.p2 0.4 ms
    1237  host  step.p2 0.4 ms
    1237  host  step.p2 0.7 ms
    1238  host  step.p2 0.6 ms
    1238  host  step.p2 0.7 ms
    1239  host  step.p2 0.8 ms
    1240  host  step.p2 0.9 ms
    1241  host  step.p2 0.8 ms
    1242  host  step.p2 0.9 ms
    1242  host  step.p2 0.9 ms
    1243  host  step.p2 0.9 ms
    1244  host  step.p2 0.9 ms
    1245  host  step.p2 1.4 ms
    1247  host  step.p2 1.4 ms
    1509  host  flush 131.2 ms n=6685
    1509  host  step.p2 3.2 ms
    1512  host  step.p2 3.2 ms
```

server-cold switch to Cloud Platform, 50,000 issues:

```text
      11  host  live.update 0.5 ms 78 KB
      22  host  slice.awaitRemote 39.0 ms
      24  host  live.update 0.3 ms 78 KB
      35  host  live.update 0.3 ms 77 KB
      51  host  live.update 0.2 ms 78 KB
      61  host  live.update 0.3 ms 78 KB
      61  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 555.1 ms 26125 KB
      61  host  slice.fetch 712.6 ms n=16667
      68  page  first paint of the screen
     774  host  slice.encode 33.9 ms n=16667 21313 KB
     808  host  slice.hydrate 438.4 ms n=16667
     808  host  ingest 438.3 ms n=75 busy 246 ms
     811  host  step.p1 0.1 ms
     811  host  step.p1 3.5 ms
     816  host  step.p1 3.4 ms
     820  host  step.p1 0.1 ms
     820  host  step.p1 3.5 ms
     824  host  step.p1 3.6 ms
     828  host  step.p1 0.0 ms
     828  host  step.p1 3.4 ms
     832  host  step.p1 3.5 ms
     837  host  step.p1 0.0 ms
     837  host  step.p1 3.6 ms
     841  host  step.p1 3.6 ms
     845  host  step.p1 0.1 ms
     845  host  step.p1 3.6 ms
     849  host  step.p1 3.6 ms
     854  host  step.p1 0.0 ms
     854  host  step.p1 3.7 ms
     858  host  step.p1 3.7 ms
     862  host  step.p1 0.0 ms
     862  host  step.p1 3.8 ms
     867  host  step.p1 3.7 ms
     871  host  step.p1 0.1 ms
     871  host  step.p1 3.1 ms
     875  host  step.p1 3.8 ms
     879  host  step.p1 1.1 ms
     881  host  step.p1 0.0 ms
     881  host  step.p1 3.8 ms
     885  host  step.p1 3.7 ms
     890  host  step.p1 0.1 ms
     890  host  step.p1 3.7 ms
     894  host  step.p1 3.7 ms
     899  host  step.p1 0.0 ms
     899  host  step.p1 3.1 ms
     903  host  step.p1 3.9 ms
     908  host  step.p1 0.9 ms
     909  host  step.p1 0.1 ms
     909  host  step.p1 3.0 ms
     913  host  step.p1 3.8 ms
     918  host  step.p1 1.0 ms
     919  host  step.p1 0.0 ms
     919  host  step.p1 3.9 ms
     924  host  step.p1 3.8 ms
     929  host  step.p1 0.0 ms
     929  host  step.p1 3.8 ms
     933  host  step.p1 3.6 ms
     938  host  step.p1 0.0 ms
     938  host  step.p1 3.0 ms
     942  host  step.p1 3.7 ms
     946  host  step.p1 1.0 ms
     948  host  step.p1 0.0 ms
     948  host  step.p1 3.7 ms
     953  host  step.p1 3.6 ms
     957  host  step.p1 0.0 ms
     957  host  step.p1 3.7 ms
     962  host  step.p1 3.8 ms
     966  host  step.p1 0.0 ms
     967  host  step.p1 3.8 ms
     971  host  step.p1 3.8 ms
     976  host  step.p1 0.0 ms
     976  host  step.p2 3.1 ms
     976  host  flush 308.2 ms n=9216
     979  host  step.p1 3.4 ms
     984  host  step.p2 3.0 ms
     987  host  step.p1 3.6 ms
     991  host  step.p2 3.1 ms
     994  host  step.p1 0.0 ms
     994  host  step.p2 3.0 ms
     997  host  step.p1 3.7 ms
    1002  host  step.p2 3.0 ms
    1005  host  step.p1 3.8 ms
    1010  host  step.p2 3.0 ms
    1013  host  step.p1 0.1 ms
    1013  host  step.p2 3.0 ms
    1016  host  step.p1 3.7 ms
    1021  host  step.p2 3.0 ms
    1024  host  step.p1 3.7 ms
    1029  host  step.p2 3.1 ms
    1032  host  step.p1 0.1 ms
    1032  host  step.p2 3.0 ms
    1035  host  step.p1 3.8 ms
    1040  host  step.p2 3.0 ms
    1043  host  step.p1 3.0 ms
    1047  host  step.p2 3.0 ms
    1050  host  step.p1 1.0 ms
    1052  host  step.p2 3.0 ms
    1055  host  step.p1 0.0 ms
    1055  host  step.p2 3.0 ms
    1058  host  step.p1 3.9 ms
    1063  host  step.p2 3.0 ms
    1066  host  step.p1 3.0 ms
    1070  host  step.p2 3.0 ms
    1073  host  step.p1 1.0 ms
    1075  host  step.p2 3.0 ms
    1078  host  step.p1 0.1 ms
    1078  host  step.p2 3.0 ms
    1081  host  step.p1 3.0 ms
    1085  host  step.p2 3.1 ms
    1089  host  step.p1 3.9 ms
    1094  host  step.p2 3.0 ms
    1097  host  step.p1 1.0 ms
    1099  host  step.p2 3.0 ms
    1102  host  step.p1 0.1 ms
    1102  host  step.p2 3.0 ms
    1105  host  step.p1 3.0 ms
    1109  host  step.p2 3.0 ms
    1112  host  step.p1 3.0 ms
    1116  host  step.p2 3.1 ms
    1119  host  step.p1 2.0 ms
    1122  host  step.p2 3.0 ms
    1125  host  step.p1 0.0 ms
    1125  host  step.p2 3.0 ms
    1128  host  step.p1 3.1 ms
    1133  host  step.p2 3.0 ms
    1136  host  step.p1 3.0 ms
    1140  host  step.p2 3.0 ms
    1143  host  step.p1 2.0 ms
    1146  host  step.p2 1.7 ms
    1148  host  step.p1 0.1 ms
    1148  host  step.p2 1.3 ms
    1149  host  step.p1 3.8 ms
    1154  host  step.p2 0.0 ms
    1154  host  step.p1 3.9 ms
    1159  host  step.p2 0.1 ms
    1159  host  step.p1 0.0 ms
    1159  host  step.p2 0.1 ms
    1159  host  step.p1 3.8 ms
    1164  host  step.p2 0.0 ms
    1164  host  step.p1 3.8 ms
    1169  host  step.p2 3.0 ms
    1172  host  step.p1 0.0 ms
    1172  host  step.p2 2.5 ms
    1175  host  step.p1 3.8 ms
    1179  host  step.p2 0.0 ms
    1180  host  step.p1 3.7 ms
    1184  host  step.p2 0.0 ms
    1184  host  step.p1 0.0 ms
    1185  host  step.p2 3.0 ms
    1188  host  step.p1 3.6 ms
    1192  host  step.p2 2.6 ms
    1195  host  step.p1 3.7 ms
    1200  host  step.p2 0.1 ms
    1200  host  step.p1 0.1 ms
    1200  host  step.p2 0.1 ms
    1200  host  step.p1 3.7 ms
    1205  host  step.p2 3.0 ms
    1208  host  step.p1 3.7 ms
    1213  host  step.p2 3.0 ms
    1216  host  step.p1 0.0 ms
    1216  host  step.p2 3.0 ms
    1219  host  step.p1 3.6 ms
    1223  host  step.p2 3.0 ms
    1226  host  step.p1 3.7 ms
    1231  host  step.p2 3.0 ms
    1234  host  step.p1 0.0 ms
    1234  host  step.p2 3.0 ms
    1237  host  step.p1 3.3 ms
    1242  host  step.p2 1.8 ms
    1243  host  step.p1 1.4 ms
    1250  host  step.p2 0.2 ms
    1253  host  live.read 0.0 ms
    1253  host  step.p2 0.0 ms
    1253  host  step.p2 1.4 ms
    1254  host  step.p2 0.0 ms
    1254  host  step.p2 0.8 ms
    1255  host  step.p2 0.6 ms
    1255  host  step.p2 0.2 ms
    1256  host  step.p2 0.3 ms
    1256  host  step.p2 0.8 ms
    1257  host  step.p2 0.7 ms
    1257  host  step.p2 0.3 ms
    1258  host  step.p2 0.2 ms
    1258  host  step.p2 0.4 ms
    1258  host  step.p2 0.5 ms
    1259  host  step.p2 0.5 ms
    1259  host  step.p2 0.6 ms
    1260  host  step.p2 0.7 ms
    1261  host  step.p2 0.7 ms
    1261  host  step.p2 0.7 ms
    1262  host  step.p2 0.6 ms
    1263  host  step.p2 0.7 ms
    1263  host  step.p2 0.7 ms
    1264  host  step.p2 0.8 ms
    1265  host  step.p2 1.1 ms
    1266  host  step.p2 0.6 ms
    1556  host  flush 157.7 ms n=7451
    1557  host  step.p2 3.1 ms
    1560  host  step.p2 3.0 ms
    1563  host  step.p2 3.1 ms
```

second load (OPFS replica), 50,000 issues:

```text
       2  page  html received
      55  page  DOMContentLoaded (main bundle ran)
      65  worker started
      71  worker fetch src-CKIcblgG.js 1.4 ms 50 KB
      73  worker fetch syncbase_wasm_bg-DIlDgjMw.wasm 15.5 ms 2800 KB
      89  host  open.dirs 0.6 ms
      89  host  open 16.0 ms n=0
      90  host  open.restore 13.8 ms n=8
     106  worker fetch delta?lastSeq=127414&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.6 ms 0 KB
     108  host  live.subscribe 0.9 ms
     109  host  live.update 7.3 ms 1 KB
     117  host  live.subscribe 0.0 ms
     117  host  live.read 0.0 ms
     118  host  live.subscribe 0.0 ms
     118  host  live.subscribe 0.0 ms
     128  host  live.subscribe 0.6 ms
     129  host  live.subscribe 0.1 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.1 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.1 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.subscribe 0.0 ms
     129  host  live.update 6.0 ms 79 KB
     135  host  live.update 5.8 ms 155 KB
     141  host  live.update 3.8 ms 77 KB
     145  host  live.update 3.6 ms 78 KB
     410  host  flush 2.3 ms n=0
     468  page  first paint of the screen
```

first load (empty replica), 50,000 issues, 4x CPU:

```text
     162  page  html received
     295  page  DOMContentLoaded (main bundle ran)
     336  worker started
     343  worker fetch src-CKIcblgG.js 0.8 ms 50 KB
     344  worker fetch syncbase_wasm_bg-DIlDgjMw.wasm 11.9 ms 2800 KB
     357  host  open.dirs 83.0 ms
     357  host  open 85.5 ms n=0
     440  host  open.restore 0.3 ms n=0
     443  host  bootstrap.fetch 3.8 ms n=10
     443  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 3.3 ms 3 KB
     447  host  bootstrap.ingest 3.9 ms n=10
     453  host  live.read 0.3 ms
     453  host  live.update 1.2 ms 0 KB
     459  host  live.subscribe 0.8 ms
     460  host  live.update 4.8 ms 1 KB
     468  host  live.subscribe 0.0 ms
     470  host  live.subscribe 0.1 ms
     471  host  live.subscribe 0.0 ms
     514  host  live.subscribe 0.9 ms
     515  host  remote.answer 5.3 ms 0 KB
     515  worker fetch query 4.8 ms 2 KB
     515  host  live.subscribe 0.2 ms
     515  worker fetch query 20.5 ms 106 KB
     515  host  live.subscribe 0.2 ms
     515  host  remote.answer 22.5 ms 77 KB
     516  host  slice.subscribe 20.6 ms n=1
     516  host  remote.answer 29.5 ms 0 KB
     516  worker fetch query 29.3 ms 2 KB
     516  host  live.subscribe 0.1 ms
     516  worker fetch query 38.2 ms 105 KB
     516  host  live.subscribe 0.1 ms
     516  host  remote.answer 39.8 ms 77 KB
     516  host  remote.answer 42.7 ms 0 KB
     516  worker fetch query 42.5 ms 2 KB
     516  host  live.subscribe 0.1 ms
     516  worker fetch query 54.0 ms 103 KB
     516  host  live.subscribe 0.1 ms
     516  host  remote.answer 55.1 ms 75 KB
     516  worker fetch query 25.6 ms 2 KB
     516  worker fetch query 58.0 ms 2 KB
     516  worker fetch query 132.3 ms 105 KB
     516  host  live.subscribe 0.0 ms
     516  host  live.subscribe 0.1 ms
     516  host  remote.answer 25.8 ms 0 KB
     516  host  remote.answer 58.1 ms 0 KB
     516  host  remote.answer 133.5 ms 76 KB
     516  host  live.subscribe 0.1 ms
     516  worker fetch query 69.0 ms 104 KB
     516  host  remote.answer 70.2 ms 76 KB
     536  host  slice.awaitRemote 114.1 ms
     539  host  live.update 0.7 ms 79 KB
     556  host  live.update 0.4 ms 78 KB
     571  host  live.update 0.2 ms 76 KB
     587  host  live.update 0.4 ms 78 KB
     650  host  live.update 0.4 ms 78 KB
     650  host  slice.fetch 2896.7 ms n=16673
     650  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2734.0 ms 26131 KB
     753  host  flush 7.8 ms n=10
     753  host  step.p2 2.3 ms
     756  host  step.p2 0.4 ms
     756  host  step.p2 0.3 ms
     756  host  step.p2 0.5 ms
     757  host  step.p2 0.3 ms
     757  host  step.p2 0.1 ms
     841  page  first paint of the screen
    3547  host  slice.encode 40.2 ms n=16673 21318 KB
    3587  host  ingest 450.1 ms n=81 busy 252 ms
    3587  host  slice.hydrate 450.1 ms n=16673
    3589  host  step.p1 0.1 ms
    3589  host  step.p1 3.3 ms
    3594  host  step.p1 3.8 ms
    3598  host  step.p1 3.4 ms
    3602  host  step.p1 1.2 ms
    3604  host  step.p1 0.1 ms
    3604  host  step.p1 3.2 ms
    3608  host  step.p1 3.1 ms
    3611  host  step.p1 2.0 ms
    3614  host  step.p1 0.0 ms
    3614  host  step.p1 3.0 ms
    3618  host  step.p1 3.7 ms
    3622  host  step.p1 1.1 ms
    3624  host  step.p1 0.1 ms
    3624  host  step.p1 3.7 ms
    3629  host  step.p1 3.0 ms
    3632  host  step.p1 1.1 ms
    3634  host  step.p1 0.0 ms
    3634  host  step.p1 3.7 ms
    3639  host  step.p1 3.6 ms
    3643  host  step.p1 0.1 ms
    3643  host  step.p1 3.5 ms
    3647  host  step.p1 3.7 ms
    3652  host  step.p1 0.1 ms
    3652  host  step.p1 3.6 ms
    3656  host  step.p1 3.6 ms
    3660  host  step.p1 0.0 ms
    3660  host  step.p1 3.0 ms
    3664  host  step.p1 3.6 ms
    3668  host  step.p1 0.9 ms
    3670  host  step.p1 0.0 ms
    3670  host  step.p1 3.6 ms
    3674  host  step.p1 3.5 ms
    3679  host  step.p1 0.0 ms
    3679  host  step.p1 3.5 ms
    3683  host  step.p1 3.6 ms
    3687  host  step.p1 0.0 ms
    3687  host  step.p1 3.6 ms
    3691  host  step.p1 3.6 ms
    3696  host  step.p1 0.0 ms
    3696  host  step.p1 3.7 ms
    3701  host  step.p1 3.7 ms
    3705  host  step.p1 0.1 ms
    3705  host  step.p1 3.8 ms
    3710  host  step.p1 3.7 ms
    3715  host  step.p1 0.1 ms
    3715  host  step.p1 3.1 ms
    3720  host  step.p1 3.4 ms
    3724  host  step.p1 1.8 ms
    3727  host  step.p1 0.0 ms
    3727  host  step.p1 3.2 ms
    3731  host  step.p1 3.7 ms
    3736  host  step.p1 0.9 ms
    3737  host  step.p1 0.1 ms
    3737  host  step.p1 3.8 ms
    3742  host  step.p1 3.8 ms
    3747  host  flush 328.6 ms n=8192
    3747  host  step.p1 0.1 ms
    3747  host  step.p2 3.0 ms
    3750  host  step.p1 3.5 ms
    3754  host  step.p2 3.0 ms
    3757  host  step.p1 3.5 ms
    3762  host  step.p2 3.0 ms
    3765  host  step.p1 0.1 ms
    3765  host  step.p2 3.0 ms
    3768  host  step.p1 3.6 ms
    3773  host  step.p2 3.0 ms
    3776  host  step.p1 3.8 ms
    3780  host  step.p2 3.1 ms
    3784  host  step.p1 0.1 ms
    3784  host  step.p2 3.0 ms
    3787  host  step.p1 3.0 ms
    3791  host  step.p2 3.0 ms
    3794  host  step.p1 3.2 ms
    3798  host  step.p2 3.0 ms
    3801  host  step.p1 2.0 ms
    3804  host  step.p2 3.0 ms
    3807  host  step.p1 0.0 ms
    3807  host  step.p2 3.0 ms
    3810  host  step.p1 3.9 ms
    3815  host  step.p2 3.0 ms
    3818  host  step.p1 3.0 ms
    3822  host  step.p2 3.0 ms
    3825  host  step.p1 1.1 ms
    3827  host  step.p2 3.0 ms
    3830  host  step.p1 0.0 ms
    3830  host  step.p2 3.0 ms
    3833  host  step.p1 3.0 ms
    3837  host  step.p2 3.0 ms
    3840  host  step.p1 3.9 ms
```

server-cold switch to Product Design, 50,000 issues, 4x CPU:

```text
       2  host  live.subscribe 0.2 ms
       2  host  remote.answer 11.0 ms 76 KB
       2  worker fetch query 9.9 ms 105 KB
       2  worker fetch query 13.4 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 13.5 ms 0 KB
       2  worker fetch query 22.0 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.2 ms
       2  host  slice.subscribe 22.1 ms n=1
       2  host  remote.answer 23.0 ms 77 KB
       2  worker fetch query 25.3 ms 2 KB
       2  host  remote.answer 25.4 ms 0 KB
       2  worker fetch query 33.4 ms 105 KB
       2  worker fetch query 38.1 ms 2 KB
       2  worker fetch query 65.0 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 34.4 ms 77 KB
       2  host  remote.answer 38.2 ms 0 KB
       2  host  remote.answer 66.0 ms 77 KB
       2  worker fetch query 41.7 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 41.9 ms 0 KB
       2  worker fetch query 51.3 ms 104 KB
       2  worker fetch query 55.4 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 52.4 ms 76 KB
       2  host  remote.answer 55.5 ms 0 KB
      13  host  live.update 0.4 ms 78 KB
      24  host  slice.awaitRemote 44.6 ms
      25  host  live.update 0.3 ms 79 KB
      37  host  live.update 0.5 ms 78 KB
      55  host  live.update 0.3 ms 77 KB
      68  host  live.update 0.3 ms 78 KB
      69  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 593.6 ms 26165 KB
      69  host  slice.fetch 761.2 ms n=16669
     102  page  first paint of the screen
     830  host  slice.encode 39.1 ms n=16669 21353 KB
     869  host  ingest 422.7 ms n=73 busy 244 ms
     869  host  slice.hydrate 422.7 ms n=16669
     872  host  step.p1 0.0 ms
     872  host  step.p1 3.5 ms
     876  host  step.p1 3.2 ms
     880  host  step.p1 0.0 ms
     880  host  step.p1 3.5 ms
     884  host  step.p1 3.4 ms
     888  host  step.p1 0.0 ms
     888  host  step.p1 3.5 ms
     892  host  step.p1 3.4 ms
     896  host  step.p1 0.0 ms
     896  host  step.p1 3.5 ms
     900  host  step.p1 3.8 ms
     904  host  step.p1 0.1 ms
     905  host  step.p1 3.8 ms
     909  host  step.p1 3.4 ms
     913  host  step.p1 0.0 ms
     913  host  step.p1 3.5 ms
     917  host  step.p1 3.7 ms
     921  host  step.p1 0.0 ms
     921  host  step.p1 3.7 ms
     926  host  step.p1 3.6 ms
     930  host  step.p1 0.0 ms
     930  host  step.p1 3.7 ms
     934  host  step.p1 3.6 ms
     939  host  step.p1 0.0 ms
     939  host  step.p1 3.8 ms
     943  host  step.p1 3.6 ms
     947  host  step.p1 0.0 ms
     947  host  step.p1 3.6 ms
     951  host  step.p1 3.6 ms
     956  host  step.p1 0.0 ms
     956  host  step.p1 3.7 ms
     960  host  step.p1 3.7 ms
     964  host  step.p1 0.0 ms
     964  host  step.p1 3.7 ms
     969  host  step.p1 3.7 ms
     973  host  step.p1 0.0 ms
     973  host  step.p1 3.6 ms
     978  host  step.p1 3.8 ms
     982  host  step.p1 0.1 ms
     982  host  step.p1 3.7 ms
     987  host  step.p1 3.7 ms
     991  host  step.p1 0.0 ms
     991  host  step.p1 3.2 ms
     995  host  step.p1 3.7 ms
     999  host  step.p1 0.9 ms
    1001  host  step.p1 0.0 ms
    1001  host  step.p1 3.7 ms
    1005  host  step.p1 3.7 ms
    1010  host  step.p1 0.0 ms
    1010  host  step.p1 3.9 ms
    1015  host  step.p1 3.8 ms
    1019  host  step.p1 0.0 ms
    1019  host  step.p1 3.7 ms
    1024  host  step.p1 3.1 ms
    1028  host  step.p1 1.0 ms
    1029  host  step.p1 0.1 ms
    1030  host  step.p1 3.6 ms
    1034  host  step.p1 3.6 ms
    1038  host  flush 320.3 ms n=9728
    1038  host  step.p1 0.0 ms
    1038  host  step.p2 3.0 ms
    1041  host  step.p1 3.3 ms
    1046  host  step.p2 3.0 ms
    1049  host  step.p1 3.4 ms
    1053  host  step.p2 3.1 ms
    1056  host  step.p1 0.0 ms
    1056  host  step.p2 3.1 ms
    1060  host  step.p1 3.6 ms
    1064  host  step.p2 3.0 ms
    1067  host  step.p1 3.8 ms
    1072  host  step.p2 3.1 ms
    1075  host  step.p1 0.0 ms
    1075  host  step.p2 3.0 ms
    1078  host  step.p1 3.7 ms
    1083  host  step.p2 3.0 ms
    1086  host  step.p1 3.7 ms
    1091  host  step.p2 3.1 ms
    1094  host  step.p1 0.0 ms
    1094  host  step.p2 3.0 ms
    1097  host  step.p1 3.8 ms
    1105  host  step.p2 3.1 ms
    1108  host  step.p1 3.6 ms
    1113  host  step.p2 3.0 ms
    1116  host  step.p1 0.0 ms
    1116  host  step.p2 3.0 ms
    1119  host  step.p1 3.9 ms
    1124  host  step.p2 3.0 ms
    1127  host  step.p1 3.5 ms
    1132  host  step.p2 3.0 ms
    1135  host  step.p1 0.1 ms
    1135  host  step.p2 3.0 ms
    1138  host  step.p1 3.1 ms
    1142  host  step.p2 3.0 ms
    1145  host  step.p1 3.0 ms
    1149  host  step.p2 3.0 ms
    1152  host  step.p1 2.0 ms
    1156  host  step.p2 3.1 ms
    1159  host  step.p1 0.0 ms
    1159  host  step.p2 3.1 ms
    1162  host  step.p1 3.6 ms
    1166  host  step.p2 3.0 ms
    1169  host  step.p1 3.1 ms
    1174  host  step.p2 3.0 ms
    1177  host  step.p1 1.1 ms
    1179  host  step.p2 3.0 ms
    1182  host  step.p1 0.1 ms
    1182  host  step.p2 3.0 ms
    1185  host  step.p1 3.2 ms
    1190  host  step.p2 3.0 ms
    1193  host  step.p1 3.1 ms
    1197  host  step.p2 3.0 ms
    1200  host  step.p1 2.2 ms
    1203  host  step.p2 3.1 ms
    1206  host  step.p1 0.1 ms
    1206  host  step.p2 3.0 ms
    1209  host  step.p1 3.1 ms
    1214  host  step.p2 3.0 ms
    1217  host  step.p1 3.2 ms
    1221  host  step.p2 3.0 ms
    1224  host  step.p1 2.1 ms
    1227  host  step.p2 2.6 ms
    1230  host  step.p1 0.0 ms
    1230  host  step.p2 1.6 ms
    1231  host  step.p1 3.7 ms
    1236  host  step.p2 0.0 ms
    1236  host  step.p1 3.8 ms
    1241  host  step.p2 0.1 ms
    1241  host  step.p1 0.0 ms
    1241  host  step.p2 0.1 ms
    1241  host  step.p1 3.8 ms
    1246  host  step.p2 0.1 ms
    1246  host  step.p1 3.7 ms
    1251  host  step.p2 3.0 ms
    1254  host  step.p1 0.0 ms
    1254  host  step.p2 3.0 ms
    1257  host  step.p1 3.9 ms
    1262  host  step.p2 0.1 ms
    1262  host  step.p1 3.0 ms
    1266  host  step.p2 0.1 ms
    1266  host  step.p1 1.1 ms
    1268  host  step.p2 0.1 ms
    1269  host  step.p1 0.0 ms
    1269  host  step.p2 3.0 ms
    1272  host  step.p1 3.7 ms
    1276  host  step.p2 3.0 ms
    1279  host  step.p1 3.9 ms
    1285  host  step.p2 0.4 ms
    1285  host  step.p1 0.1 ms
    1285  host  step.p2 0.0 ms
    1285  host  step.p1 3.0 ms
    1289  host  step.p2 0.2 ms
    1289  host  step.p1 1.4 ms
    1295  host  step.p2 3.0 ms
    1301  host  live.read 0.0 ms
    1301  host  step.p2 3.0 ms
    1304  host  step.p2 3.0 ms
```

server-cold switch to Cloud Platform, 50,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.3 ms
       1  host  remote.answer 12.3 ms 77 KB
       1  worker fetch query 11.1 ms 106 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 17.1 ms 0 KB
       2  worker fetch query 16.9 ms 2 KB
       2  worker fetch query 26.5 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  slice.subscribe 26.6 ms n=1
       2  host  remote.answer 27.6 ms 77 KB
       2  worker fetch query 30.9 ms 2 KB
       2  worker fetch query 41.9 ms 104 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 31.0 ms 0 KB
       2  host  remote.answer 42.9 ms 76 KB
       2  worker fetch query 47.2 ms 2 KB
       2  worker fetch query 82.2 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 47.4 ms 0 KB
       2  host  remote.answer 83.5 ms 77 KB
       2  worker fetch query 51.7 ms 2 KB
       2  worker fetch query 65.1 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 51.8 ms 0 KB
       2  host  remote.answer 66.2 ms 77 KB
       2  worker fetch query 69.8 ms 2 KB
       2  host  remote.answer 69.9 ms 0 KB
      14  host  live.update 0.3 ms 78 KB
      28  host  slice.awaitRemote 57.6 ms
      29  host  live.update 0.4 ms 78 KB
      45  host  live.update 0.2 ms 77 KB
      68  host  live.update 0.2 ms 78 KB
      85  host  live.update 0.3 ms 78 KB
      86  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 791.6 ms 26125 KB
      86  host  slice.fetch 954.7 ms n=16667
     119  page  first paint of the screen
    1041  host  slice.encode 36.0 ms n=16667 21313 KB
    1077  host  ingest 460.2 ms n=85 busy 256 ms
    1077  host  slice.hydrate 460.2 ms n=16667
    1081  host  step.p1 0.1 ms
    1081  host  step.p1 3.5 ms
    1085  host  step.p1 3.5 ms
    1090  host  step.p1 0.0 ms
    1090  host  step.p1 3.5 ms
    1094  host  step.p1 3.6 ms
    1098  host  step.p1 0.2 ms
    1098  host  step.p1 3.4 ms
    1102  host  step.p1 3.5 ms
    1106  host  step.p1 0.1 ms
    1106  host  step.p1 3.7 ms
    1110  host  step.p1 3.0 ms
    1114  host  step.p1 0.9 ms
    1116  host  step.p1 0.1 ms
    1116  host  step.p1 3.8 ms
    1120  host  step.p1 3.7 ms
    1125  host  step.p1 0.1 ms
    1125  host  step.p1 3.7 ms
    1129  host  step.p1 3.8 ms
    1133  host  step.p1 0.0 ms
    1133  host  step.p1 3.0 ms
    1137  host  step.p1 3.9 ms
    1142  host  step.p1 1.0 ms
    1143  host  step.p1 0.0 ms
    1143  host  step.p1 3.1 ms
    1147  host  step.p1 3.8 ms
    1152  host  step.p1 1.0 ms
    1153  host  step.p1 0.1 ms
    1153  host  step.p1 3.8 ms
    1158  host  step.p1 3.7 ms
    1162  host  step.p1 0.0 ms
    1162  host  step.p1 3.9 ms
    1167  host  step.p1 3.0 ms
    1171  host  step.p1 1.1 ms
    1173  host  step.p1 0.0 ms
    1173  host  step.p1 3.1 ms
    1177  host  step.p1 3.0 ms
    1180  host  step.p1 2.0 ms
    1183  host  step.p1 0.1 ms
    1183  host  step.p1 3.4 ms
    1188  host  step.p1 3.1 ms
    1192  host  step.p1 2.0 ms
    1194  host  step.p1 0.1 ms
    1195  host  step.p1 3.0 ms
    1198  host  step.p1 3.0 ms
    1202  host  step.p1 2.0 ms
    1205  host  step.p1 0.0 ms
    1205  host  step.p1 3.0 ms
    1209  host  step.p1 3.9 ms
    1213  host  step.p1 1.0 ms
    1215  host  step.p1 0.1 ms
    1215  host  step.p1 3.3 ms
    1219  host  step.p1 3.8 ms
    1224  host  step.p1 1.0 ms
    1226  host  step.p1 0.1 ms
    1226  host  step.p1 3.1 ms
    1230  host  flush 331.5 ms n=7872
    1230  host  step.p1 3.6 ms
    1234  host  step.p2 3.0 ms
    1237  host  step.p1 1.0 ms
    1239  host  step.p2 3.0 ms
    1242  host  step.p1 0.1 ms
    1242  host  step.p2 3.0 ms
    1245  host  step.p1 3.0 ms
    1250  host  step.p2 3.0 ms
    1253  host  step.p1 3.0 ms
    1257  host  step.p2 3.0 ms
    1260  host  step.p1 2.0 ms
    1263  host  step.p2 3.0 ms
    1266  host  step.p1 0.1 ms
    1266  host  step.p2 3.0 ms
    1269  host  step.p1 3.2 ms
    1273  host  step.p2 3.0 ms
    1276  host  step.p1 3.0 ms
    1280  host  step.p2 3.0 ms
    1283  host  step.p1 2.1 ms
    1286  host  step.p2 3.0 ms
    1289  host  step.p1 0.0 ms
    1289  host  step.p2 3.0 ms
    1292  host  step.p1 3.0 ms
    1296  host  step.p2 3.0 ms
    1299  host  step.p1 3.0 ms
    1303  host  step.p2 3.0 ms
    1306  host  step.p1 2.1 ms
    1309  host  step.p2 3.0 ms
    1312  host  step.p1 0.0 ms
    1312  host  step.p2 3.0 ms
    1315  host  step.p1 3.1 ms
    1320  host  step.p2 3.0 ms
    1323  host  step.p1 3.9 ms
    1328  host  step.p2 3.0 ms
    1331  host  step.p1 1.0 ms
    1333  host  step.p2 3.1 ms
    1336  host  step.p1 0.1 ms
    1336  host  step.p2 3.0 ms
    1339  host  step.p1 3.0 ms
    1343  host  step.p2 3.0 ms
    1346  host  step.p1 3.1 ms
    1350  host  step.p2 3.0 ms
    1353  host  step.p1 2.0 ms
    1356  host  step.p2 3.0 ms
    1359  host  step.p1 0.0 ms
    1359  host  step.p2 3.1 ms
    1362  host  step.p1 3.1 ms
    1367  host  step.p2 3.0 ms
    1370  host  step.p1 3.1 ms
    1374  host  step.p2 2.8 ms
    1377  host  step.p1 2.1 ms
    1380  host  step.p2 1.4 ms
    1381  host  step.p1 0.1 ms
    1381  host  step.p2 3.0 ms
    1384  host  step.p1 4.1 ms
    1389  host  step.p2 1.6 ms
    1391  host  step.p1 3.0 ms
    1395  host  step.p2 3.0 ms
    1398  host  step.p1 1.0 ms
    1400  host  step.p2 2.0 ms
    1402  host  step.p1 0.1 ms
    1402  host  step.p2 0.1 ms
    1402  host  step.p1 3.9 ms
    1407  host  step.p2 0.0 ms
    1407  host  step.p1 3.8 ms
    1412  host  step.p2 3.0 ms
    1415  host  step.p1 0.1 ms
    1415  host  step.p2 3.0 ms
    1418  host  step.p1 3.7 ms
    1423  host  step.p2 3.0 ms
    1426  host  step.p1 3.1 ms
    1430  host  step.p2 3.0 ms
    1433  host  step.p1 1.1 ms
    1436  host  step.p2 3.0 ms
    1439  host  step.p1 0.0 ms
    1439  host  step.p2 2.7 ms
    1441  host  step.p1 3.2 ms
    1446  host  step.p2 0.1 ms
    1446  host  step.p1 3.2 ms
    1450  host  step.p2 0.2 ms
    1450  host  step.p1 2.1 ms
    1454  host  step.p2 1.2 ms
    1455  host  step.p1 0.0 ms
    1455  host  step.p2 0.1 ms
    1455  host  step.p1 3.7 ms
    1460  host  step.p2 0.7 ms
    1461  host  step.p1 3.7 ms
    1466  host  step.p2 0.4 ms
    1466  host  step.p1 0.0 ms
    1466  host  step.p2 0.2 ms
    1467  host  step.p1 3.7 ms
    1471  host  step.p2 0.3 ms
    1472  host  step.p1 3.7 ms
    1477  host  step.p2 0.9 ms
    1478  host  step.p1 0.1 ms
    1478  host  step.p2 0.5 ms
    1478  host  step.p1 3.7 ms
    1483  host  step.p2 0.3 ms
    1483  host  step.p1 3.7 ms
    1488  host  step.p2 0.4 ms
```

second load (OPFS replica), 50,000 issues, 4x CPU:

```text
       1  page  html received
     124  page  DOMContentLoaded (main bundle ran)
     171  worker started
     177  worker fetch src-CKIcblgG.js 1.1 ms 50 KB
     179  worker fetch syncbase_wasm_bg-DIlDgjMw.wasm 15.8 ms 2800 KB
     195  host  open.dirs 0.7 ms
     195  host  open 20.6 ms n=0
     196  host  open.restore 18.2 ms n=8
     216  worker fetch delta?lastSeq=209587&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.5 ms 0 KB
     225  host  live.subscribe 1.0 ms
     226  host  live.update 8.1 ms 1 KB
     234  host  live.read 0.1 ms
     238  host  live.subscribe 0.0 ms
     239  host  live.subscribe 0.0 ms
     240  host  live.subscribe 0.0 ms
     282  host  live.subscribe 0.9 ms
     283  host  live.subscribe 0.0 ms
     283  host  live.subscribe 0.0 ms
     283  host  live.subscribe 0.1 ms
     283  host  live.subscribe 0.0 ms
     283  host  live.subscribe 0.0 ms
     283  host  live.subscribe 0.0 ms
     283  host  live.subscribe 0.1 ms
     283  host  live.subscribe 0.0 ms
     283  host  live.subscribe 0.0 ms
     283  host  live.update 6.0 ms 79 KB
     289  host  live.update 5.8 ms 155 KB
     295  host  live.update 3.9 ms 78 KB
     299  host  live.update 3.6 ms 78 KB
     517  host  flush 0.8 ms n=0
     603  page  first paint of the screen
```

first load (empty replica), 5,000 issues:

```text
      48  page  html received
     194  page  DOMContentLoaded (main bundle ran)
     203  worker started
     208  worker fetch src-CKIcblgG.js 1.6 ms 50 KB
     210  worker fetch syncbase_wasm_bg-DIlDgjMw.wasm 14.5 ms 2800 KB
     226  host  open.dirs 83.4 ms
     226  host  open 86.5 ms n=0
     309  host  open.restore 0.2 ms n=0
     313  host  bootstrap.fetch 7.6 ms n=10
     313  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 6.9 ms 3 KB
     320  host  bootstrap.ingest 3.4 ms n=10
     325  host  live.read 0.4 ms
     326  host  live.update 1.3 ms 0 KB
     329  host  live.subscribe 0.7 ms
     329  host  live.update 4.9 ms 1 KB
     335  host  live.subscribe 0.0 ms
     335  host  live.subscribe 0.0 ms
     336  host  live.subscribe 0.1 ms
     347  host  live.subscribe 0.9 ms
     348  host  remote.answer 4.3 ms 0 KB
     348  worker fetch query 3.9 ms 2 KB
     348  host  live.subscribe 0.3 ms
     348  worker fetch query 9.0 ms 106 KB
     348  host  remote.answer 11.1 ms 77 KB
     349  host  live.subscribe 0.1 ms
     349  worker fetch query 12.2 ms 2 KB
     349  host  live.subscribe 0.2 ms
     349  host  slice.subscribe 9.0 ms n=1
     349  host  remote.answer 12.6 ms 0 KB
     349  worker fetch query 18.6 ms 105 KB
     349  worker fetch query 22.1 ms 2 KB
     349  host  live.subscribe 0.0 ms
     349  host  live.subscribe 0.1 ms
     349  host  remote.answer 21.2 ms 76 KB
     349  host  remote.answer 22.5 ms 0 KB
     349  worker fetch query 27.9 ms 103 KB
     349  host  live.subscribe 0.1 ms
     349  host  remote.answer 12.1 ms 0 KB
     349  host  remote.answer 29.1 ms 75 KB
     349  worker fetch query 10.3 ms 2 KB
     349  worker fetch query 39.5 ms 104 KB
     349  host  live.subscribe 0.0 ms
     349  host  live.subscribe 0.1 ms
     349  host  remote.answer 40.7 ms 76 KB
     349  worker fetch query 29.5 ms 2 KB
     349  worker fetch query 34.2 ms 104 KB
     349  host  live.subscribe 0.1 ms
     349  host  remote.answer 29.7 ms 0 KB
     349  host  remote.answer 35.7 ms 75 KB
     358  host  slice.awaitRemote 32.8 ms
     360  host  live.update 0.8 ms 78 KB
     370  host  live.update 0.3 ms 78 KB
     378  host  live.update 0.3 ms 76 KB
     385  host  live.update 0.4 ms 77 KB
     390  host  live.update 0.4 ms 77 KB
     390  host  slice.fetch 91.6 ms n=1673
     391  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 74.9 ms 2608 KB
     482  host  slice.encode 4.7 ms n=1673 2125 KB
     487  host  ingest 40.3 ms n=10 busy 29 ms
     487  host  slice.hydrate 40.3 ms n=1673
     487  host  step.p1 0.2 ms
     487  host  step.p1 3.1 ms
     491  host  step.p1 3.6 ms
     496  host  step.p1 3.6 ms
     500  host  step.p1 1.3 ms
     503  host  step.p1 0.1 ms
     503  host  step.p1 3.0 ms
     507  host  step.p1 4.0 ms
     512  host  step.p1 1.0 ms
     514  host  step.p1 0.0 ms
     514  host  step.p1 3.5 ms
     519  host  step.p1 3.7 ms
     524  host  step.p1 0.1 ms
     524  host  step.p1 2.0 ms
     531  host  live.read 0.0 ms
     665  page  first paint of the screen
     838  host  flush 54.5 ms n=1683
     840  host  step.p2 6.1 ms
     847  host  step.p2 3.0 ms
     850  host  step.p2 3.0 ms
     853  host  step.p2 3.0 ms
     856  host  step.p2 3.0 ms
     859  host  step.p2 3.0 ms
     862  host  step.p2 3.1 ms
     865  host  step.p2 3.0 ms
     868  host  step.p2 3.5 ms
     872  host  step.p2 3.0 ms
     875  host  step.p2 3.0 ms
     878  host  step.p2 3.0 ms
     881  host  step.p2 1.9 ms
     883  host  step.p2 0.2 ms
     883  host  step.p2 1.2 ms
     884  host  step.p2 0.7 ms
     885  host  step.p2 0.7 ms
     885  host  step.p2 0.3 ms
     886  host  step.p2 0.7 ms
     886  host  step.p2 0.8 ms
     887  host  step.p2 1.0 ms
```

server-cold switch to Product Design, 5,000 issues:

```text
       3  host  live.update 0.3 ms 77 KB
       4  host  slice.fetch 86.3 ms n=1669
       4  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 71.0 ms 2608 KB
      31  page  first paint of the screen
      90  host  slice.encode 3.6 ms n=1669 2126 KB
      94  host  step.p1 0.1 ms
      94  host  ingest 30.1 ms n=7 busy 22 ms
      94  host  slice.hydrate 30.1 ms n=1669
      94  host  step.p1 3.5 ms
      99  host  step.p1 3.2 ms
     103  host  step.p1 0.1 ms
     103  host  step.p1 3.2 ms
     107  host  step.p1 3.4 ms
     112  host  step.p1 0.0 ms
     112  host  step.p1 3.3 ms
     116  host  step.p1 3.5 ms
     121  host  step.p1 0.0 ms
     121  host  step.p1 1.8 ms
     129  host  live.read 0.0 ms
     435  host  flush 50.3 ms n=1669
     435  host  step.p2 3.0 ms
     438  host  step.p2 3.1 ms
     441  host  step.p2 3.0 ms
     444  host  step.p2 3.1 ms
     448  host  step.p2 3.1 ms
     451  host  step.p2 3.1 ms
     454  host  step.p2 3.1 ms
     457  host  step.p2 3.0 ms
     460  host  step.p2 3.1 ms
     463  host  step.p2 3.0 ms
     466  host  step.p2 3.1 ms
     469  host  step.p2 3.0 ms
     473  host  step.p2 3.0 ms
     476  host  step.p2 2.2 ms
     478  host  step.p2 0.1 ms
     478  host  step.p2 0.8 ms
     479  host  step.p2 0.1 ms
     479  host  step.p2 0.3 ms
     479  host  step.p2 0.2 ms
     479  host  step.p2 0.5 ms
     480  host  step.p2 0.7 ms
     481  host  step.p2 1.0 ms
```

server-cold switch to Cloud Platform, 5,000 issues:

```text
       2  host  slice.awaitRemote 24.0 ms
       4  host  live.update 0.4 ms 78 KB
      12  host  live.update 0.4 ms 77 KB
      21  host  live.update 0.4 ms 78 KB
      26  host  live.update 0.3 ms 78 KB
      26  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 64.0 ms 2611 KB
      26  host  slice.fetch 81.1 ms n=1667
      34  page  first paint of the screen
     107  host  slice.encode 3.6 ms n=1667 2130 KB
     111  host  ingest 32.3 ms n=7 busy 22 ms
     111  host  slice.hydrate 32.3 ms n=1667
     113  host  step.p1 0.1 ms
     113  host  step.p1 3.4 ms
     118  host  step.p1 3.2 ms
     122  host  step.p1 0.0 ms
     122  host  step.p1 3.3 ms
     126  host  step.p1 3.4 ms
     131  host  step.p1 0.0 ms
     131  host  step.p1 3.5 ms
     135  host  step.p1 3.4 ms
     140  host  step.p1 0.0 ms
     140  host  step.p1 1.9 ms
     146  host  live.read 0.0 ms
     454  host  flush 50.7 ms n=1667
     454  host  step.p2 3.2 ms
     457  host  step.p2 3.1 ms
     460  host  step.p2 3.1 ms
     464  host  step.p2 3.0 ms
     467  host  step.p2 3.1 ms
     470  host  step.p2 3.1 ms
     473  host  step.p2 3.0 ms
     476  host  step.p2 3.1 ms
     479  host  step.p2 3.0 ms
     482  host  step.p2 3.1 ms
     485  host  step.p2 3.1 ms
     488  host  step.p2 3.0 ms
     491  host  step.p2 3.0 ms
     494  host  step.p2 2.8 ms
     497  host  step.p2 0.0 ms
     497  host  step.p2 0.9 ms
     498  host  step.p2 0.0 ms
     498  host  step.p2 0.2 ms
     498  host  step.p2 0.2 ms
     499  host  step.p2 0.4 ms
     499  host  step.p2 0.7 ms
     500  host  step.p2 1.0 ms
```

second load (OPFS replica), 5,000 issues:

```text
       1  page  html received
      57  page  DOMContentLoaded (main bundle ran)
      67  worker started
      72  worker fetch src-CKIcblgG.js 0.9 ms 50 KB
      74  worker fetch syncbase_wasm_bg-DIlDgjMw.wasm 14.3 ms 2800 KB
      89  host  open.dirs 0.7 ms
      89  host  open 8.0 ms n=0
      90  host  open.restore 6.5 ms n=8
      98  worker fetch delta?lastSeq=16084&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.6 ms 0 KB
     100  host  live.subscribe 0.9 ms
     101  host  live.update 7.2 ms 1 KB
     109  host  live.subscribe 0.0 ms
     109  host  live.read 0.0 ms
     109  host  live.subscribe 0.0 ms
     110  host  live.subscribe 0.1 ms
     120  host  live.subscribe 0.7 ms
     121  host  live.subscribe 0.1 ms
     121  host  live.subscribe 0.0 ms
     121  host  live.subscribe 0.0 ms
     121  host  live.subscribe 0.0 ms
     121  host  live.subscribe 0.0 ms
     121  host  live.subscribe 0.0 ms
     121  host  live.subscribe 0.1 ms
     121  host  live.subscribe 0.0 ms
     121  host  live.subscribe 0.0 ms
     121  host  live.update 4.1 ms 78 KB
     125  host  live.update 9.3 ms 231 KB
     135  host  live.update 1.3 ms 77 KB
     402  host  flush 2.3 ms n=0
     468  page  first paint of the screen
```

first load (empty replica), 5,000 issues, 4x CPU:

```text
      60  page  html received
     205  page  DOMContentLoaded (main bundle ran)
     248  worker started
     253  worker fetch src-CKIcblgG.js 0.3 ms 50 KB
     255  worker fetch syncbase_wasm_bg-DIlDgjMw.wasm 14.3 ms 2800 KB
     270  host  open.dirs 86.4 ms
     270  host  open 89.0 ms n=0
     356  host  open.restore 0.2 ms n=0
     359  host  bootstrap.fetch 3.0 ms n=10
     359  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2.5 ms 3 KB
     362  host  bootstrap.ingest 3.2 ms n=10
     367  host  live.read 0.4 ms
     368  host  live.update 1.2 ms 0 KB
     374  host  live.subscribe 0.8 ms
     375  host  live.update 4.7 ms 1 KB
     383  host  live.subscribe 0.0 ms
     384  host  live.subscribe 0.0 ms
     386  host  live.subscribe 0.1 ms
     427  host  live.subscribe 1.0 ms
     428  host  remote.answer 4.1 ms 0 KB
     428  worker fetch query 3.6 ms 2 KB
     428  host  live.subscribe 0.2 ms
     428  host  remote.answer 11.1 ms 77 KB
     428  worker fetch query 9.0 ms 106 KB
     428  host  live.subscribe 0.2 ms
     429  worker fetch query 15.9 ms 2 KB
     429  host  slice.subscribe 9.0 ms n=1
     429  host  remote.answer 16.2 ms 0 KB
     429  worker fetch query 21.2 ms 105 KB
     429  host  live.subscribe 0.0 ms
     429  host  live.subscribe 0.1 ms
     429  host  remote.answer 22.9 ms 76 KB
     429  worker fetch query 23.4 ms 2 KB
     429  host  live.subscribe 0.2 ms
     429  host  remote.answer 23.6 ms 0 KB
     429  host  remote.answer 30.3 ms 75 KB
     429  worker fetch query 29.2 ms 103 KB
     429  worker fetch query 12.8 ms 2 KB
     429  worker fetch query 31.0 ms 2 KB
     429  worker fetch query 53.4 ms 104 KB
     429  host  live.subscribe 0.0 ms
     429  host  live.subscribe 0.0 ms
     429  host  live.subscribe 0.1 ms
     429  host  remote.answer 13.1 ms 0 KB
     429  host  remote.answer 31.2 ms 0 KB
     429  host  remote.answer 54.7 ms 76 KB
     429  worker fetch query 36.2 ms 104 KB
     429  host  live.subscribe 0.1 ms
     429  host  remote.answer 37.4 ms 75 KB
     438  host  slice.awaitRemote 46.8 ms
     440  host  live.update 0.7 ms 78 KB
     452  host  live.update 0.4 ms 78 KB
     459  host  live.update 0.3 ms 76 KB
     467  host  live.update 0.4 ms 77 KB
     484  host  live.update 0.4 ms 77 KB
     484  host  slice.fetch 209.4 ms n=1673
     484  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 193.1 ms 2611 KB
     666  host  flush 8.1 ms n=10
     666  host  step.p2 2.3 ms
     669  host  step.p2 0.4 ms
     669  host  step.p2 0.3 ms
     669  host  step.p2 0.5 ms
     670  host  step.p2 0.2 ms
     670  host  step.p2 0.2 ms
     694  host  slice.encode 4.4 ms n=1673 2128 KB
     698  host  slice.hydrate 41.0 ms n=1673
     698  host  step.p1 0.2 ms
     698  host  ingest 40.9 ms n=10 busy 29 ms
     699  host  step.p1 3.2 ms
     703  host  step.p1 3.7 ms
     707  host  step.p1 3.3 ms
     712  host  step.p1 1.2 ms
     714  host  step.p1 0.0 ms
     714  host  step.p1 3.2 ms
     718  host  step.p1 3.2 ms
     722  host  step.p1 2.0 ms
     726  host  step.p1 0.0 ms
     726  host  step.p1 3.7 ms
     731  host  step.p1 3.7 ms
     736  host  step.p1 0.0 ms
     736  host  step.p1 2.0 ms
     748  host  live.read 0.1 ms
     765  page  first paint of the screen
    1049  host  flush 34.3 ms n=1673
    1050  host  step.p2 3.2 ms
    1053  host  step.p2 3.0 ms
    1056  host  step.p2 3.0 ms
    1059  host  step.p2 3.0 ms
    1062  host  step.p2 3.0 ms
    1065  host  step.p2 3.1 ms
    1068  host  step.p2 3.0 ms
    1071  host  step.p2 3.0 ms
    1074  host  step.p2 1.1 ms
    1075  host  step.p2 0.1 ms
    1075  host  step.p2 0.9 ms
    1076  host  step.p2 0.1 ms
    1076  host  step.p2 0.4 ms
    1077  host  step.p2 0.2 ms
    1077  host  step.p2 0.5 ms
    1077  host  step.p2 0.7 ms
    1078  host  step.p2 1.1 ms
```

server-cold switch to Product Design, 5,000 issues, 4x CPU:

```text
       2  host  live.subscribe 0.3 ms
       2  host  remote.answer 6.2 ms 76 KB
       2  worker fetch query 5.0 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 7.0 ms 0 KB
       2  worker fetch query 6.2 ms 2 KB
       2  worker fetch query 10.5 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  slice.subscribe 10.5 ms n=1
       2  host  remote.answer 11.5 ms 77 KB
       3  worker fetch query 11.9 ms 2 KB
       3  worker fetch query 15.8 ms 105 KB
       3  host  live.subscribe 0.1 ms
       3  host  remote.answer 12.0 ms 0 KB
       3  host  remote.answer 16.9 ms 76 KB
       3  worker fetch query 17.4 ms 2 KB
       3  worker fetch query 29.4 ms 105 KB
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.1 ms
       3  host  remote.answer 17.5 ms 0 KB
       3  host  remote.answer 30.4 ms 77 KB
       3  worker fetch query 18.8 ms 2 KB
       3  host  live.subscribe 0.1 ms
       3  host  remote.answer 18.9 ms 0 KB
       3  worker fetch query 22.8 ms 104 KB
       3  worker fetch query 24.5 ms 2 KB
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.0 ms
       3  host  remote.answer 23.7 ms 76 KB
       3  host  remote.answer 24.6 ms 0 KB
       9  host  live.update 0.3 ms 77 KB
      13  host  slice.awaitRemote 20.5 ms
      14  host  live.update 0.3 ms 78 KB
      20  host  live.update 0.3 ms 78 KB
      27  host  live.update 0.3 ms 77 KB
      33  host  live.update 0.2 ms 78 KB
      33  host  slice.fetch 88.9 ms n=1669
      34  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 72.8 ms 2608 KB
      92  page  first paint of the screen
     122  host  slice.encode 3.8 ms n=1669 2126 KB
     126  host  ingest 31.7 ms n=8 busy 23 ms
     126  host  slice.hydrate 31.7 ms n=1669
     126  host  step.p1 0.0 ms
     126  host  step.p1 3.0 ms
     130  host  step.p1 3.6 ms
     135  host  step.p1 0.9 ms
     136  host  step.p1 0.0 ms
     136  host  step.p1 3.5 ms
     141  host  step.p1 3.3 ms
     145  host  step.p1 0.0 ms
     145  host  step.p1 3.4 ms
     150  host  step.p1 3.5 ms
     155  host  step.p1 0.0 ms
     155  host  step.p1 1.8 ms
     161  host  live.read 0.0 ms
     466  host  flush 27.3 ms n=1669
     466  host  step.p2 3.0 ms
     469  host  step.p2 3.0 ms
     472  host  step.p2 3.0 ms
     475  host  step.p2 3.0 ms
     478  host  step.p2 3.0 ms
     481  host  step.p2 3.0 ms
     484  host  step.p2 3.0 ms
     487  host  step.p2 0.0 ms
     487  host  step.p2 0.7 ms
     488  host  step.p2 0.1 ms
     488  host  step.p2 0.2 ms
     488  host  step.p2 0.2 ms
     488  host  step.p2 0.3 ms
     488  host  step.p2 0.6 ms
     489  host  step.p2 0.8 ms
```

server-cold switch to Cloud Platform, 5,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.2 ms
       1  worker fetch query 5.2 ms 106 KB
       1  host  remote.answer 6.3 ms 77 KB
       1  worker fetch query 6.7 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 7.1 ms 0 KB
       2  worker fetch query 17.1 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  host  slice.subscribe 17.2 ms n=1
       2  host  remote.answer 18.1 ms 77 KB
       2  worker fetch query 18.8 ms 2 KB
       2  worker fetch query 23.1 ms 104 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 19.0 ms 0 KB
       2  host  remote.answer 24.2 ms 76 KB
       2  worker fetch query 24.5 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 24.7 ms 0 KB
       2  worker fetch query 11.0 ms 105 KB
       2  worker fetch query 29.7 ms 105 KB
       2  worker fetch query 32.9 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 12.0 ms 77 KB
       2  host  remote.answer 30.7 ms 76 KB
       2  host  remote.answer 33.0 ms 0 KB
       2  worker fetch query 31.2 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 31.3 ms 0 KB
       8  host  live.update 0.2 ms 78 KB
      14  host  live.update 0.3 ms 78 KB
      19  host  slice.awaitRemote 16.2 ms
      20  host  live.update 0.3 ms 78 KB
      26  host  live.update 0.3 ms 77 KB
      33  host  live.update 0.3 ms 78 KB
      35  host  slice.fetch 92.9 ms n=1667
      35  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 75.0 ms 2611 KB
      68  page  first paint of the screen
     128  host  slice.encode 3.7 ms n=1667 2130 KB
     132  host  slice.hydrate 33.6 ms n=1667
     132  host  ingest 33.4 ms n=7 busy 23 ms
     134  host  step.p1 0.0 ms
     134  host  step.p1 3.5 ms
     138  host  step.p1 3.5 ms
     143  host  step.p1 0.0 ms
     143  host  step.p1 3.4 ms
     147  host  step.p1 3.6 ms
     152  host  step.p1 0.0 ms
     152  host  step.p1 3.5 ms
     157  host  step.p1 3.4 ms
     162  host  step.p1 0.0 ms
     162  host  step.p1 2.0 ms
     169  host  live.read 0.0 ms
     466  host  flush 26.3 ms n=1667
     466  host  step.p2 3.0 ms
     469  host  step.p2 3.0 ms
     472  host  step.p2 3.0 ms
     475  host  step.p2 3.0 ms
     478  host  step.p2 3.0 ms
     481  host  step.p2 3.0 ms
     484  host  step.p2 2.2 ms
     487  host  step.p2 0.0 ms
     487  host  step.p2 0.6 ms
     487  host  step.p2 0.1 ms
     487  host  step.p2 0.1 ms
     487  host  step.p2 0.2 ms
     488  host  step.p2 0.2 ms
     488  host  step.p2 0.5 ms
     488  host  step.p2 0.7 ms
```

second load (OPFS replica), 5,000 issues, 4x CPU:

```text
       1  page  html received
     122  page  DOMContentLoaded (main bundle ran)
     162  worker started
     167  worker fetch src-CKIcblgG.js 0.4 ms 50 KB
     169  worker fetch syncbase_wasm_bg-DIlDgjMw.wasm 14.5 ms 2800 KB
     184  host  open.dirs 0.7 ms
     184  host  open 6.3 ms n=0
     185  host  open.restore 4.9 ms n=2
     191  worker fetch delta?lastSeq=34867&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.5 ms 0 KB
     200  host  live.subscribe 1.0 ms
     201  host  live.update 7.9 ms 1 KB
     209  host  live.read 0.1 ms
     212  host  live.subscribe 0.1 ms
     213  host  live.subscribe 0.0 ms
     215  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.6 ms
     255  host  live.subscribe 0.1 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.1 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.1 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.subscribe 0.0 ms
     255  host  live.update 3.7 ms 78 KB
     259  host  live.update 4.0 ms 231 KB
     263  host  live.update 1.1 ms 77 KB
     491  host  flush 0.7 ms n=0
     583  page  first paint of the screen
```
