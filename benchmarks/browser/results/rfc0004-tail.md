# Chrome benchmark: rfc0004-tail

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 37.2 (34.6 to 41.4) **fail** | 56.3 | 37.5 (35.0 to 39.8) **fail** | 56.4 |
| status change: optimistic paint (the new status in the click's frame) p95 | < 16 ms | 21.1 (20.1 to 22.5) **fail** | 43.4 | 25.3 (18.1 to 26.7) **fail** | 39.7 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 34.3 (20.3 to 35.4) **fail** | 30.1 | 30.3 (28.6 to 37.5) **fail** | 31.1 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 44.6 (32.5 to 45.2) **fail** | 50.0 | 42.0 (33.3 to 45.1) **fail** | 49.0 |
| search keystroke: key to paint p95 | < 33 ms | 50.1 (42.7 to 52.0) **fail** | 36.7 | 38.1 (36.7 to 42.5) **fail** | 35.2 |
| title edit: key to paint p95 | < 16 ms | 9.0 (8.6 to 9.0) pass | 8.3 | 9.0 (8.2 to 9.2) pass | 9.2 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 4.0) **fail** | 0.00 | 0.00 (0.00 to 4.0) **fail** | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 7.3 (5.6 to 8.6) | 7.8 | 6.2 (5.6 to 6.7) | 6.6 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.60 (0.60 to 1.0) pass | 1.8 | 0.60 (0.60 to 0.70) pass | 1.2 |
| host update, 50-row view: React render + commit p95 | reported | 3.8 (3.7 to 4.1) | 9.8 | 5.8 (5.8 to 6.4) | 5.8 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 3.4 (3.1 to 3.9) pass | 14.6 | 0.90 (0.80 to 1.3) pass | 4.1 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 4.2 (3.9 to 4.4) | 15.8 | 3.0 (3.0 to 3.3) | 12.6 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 1.0 | 0.00 (0.00 to 0.00) pass | 1.0 |
| first load: longest main-thread task (trace) | reported | 21.9 (21.9 to 22.5) | 92.1 | 21.9 (21.6 to 22.4) | 89.8 |
| first load: time to first screen | reported | 647 (548 to 650) | 804 | 611 (570 to 677) | 718 |
| first load: time until interactive | reported | 647 (548 to 650) | 804 | 611 (570 to 677) | 718 |
| second load (OPFS): time to first screen | reported | 467 (445 to 472) | 639 | 457 (457 to 460) | 573 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 28.5 (28.4 to 28.7) | 28.5 | 16.4 (16.4 to 16.4) | 16.5 |
| worker JS heap (MB) | reported | 2.3 (2.3 to 2.3) | 2.2 | 2.0 (2.0 to 2.0) | 2.0 |
| worker ArrayBuffer backing store (MB) | reported | 23.0 (23.0 to 26.7) | 23.0 | 3.7 (3.7 to 3.8) | 2.6 |
| worker WebAssembly memory, the engine (MB) | < 150 MB | 112 (111 to 115) pass | 111 | 22.7 (22.7 to 22.7) pass | 25.2 |
| screen changes during the hand-over to local results (first load and server-cold switches) | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| slice fetches during the cold switches | 0 | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| worker WebAssembly growth over the cold switches (MB) | 8 at most | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| server-cold view switch (the team's issues not local yet) | reported | 71.5 (68.0 to 83.9) | 117 | 51.5 (49.1 to 53.5) | 102 |
| sessions stopped before the last step (the reason is under the table; the run fails) | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |

Page heap, 50,000 minus 5,000 issues: 12.2 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 37.5 | 37.2 |
| view switch, preloaded p95 (ms) | 30.3 | 34.3 |
| search keystroke p95 (ms) | 38.1 | 50.1 |
| title edit p95 (ms) | 9.0 | 9.0 |
| host update, 50-row view, script p95 (ms) | 0.60 | 0.60 |
| host update, 2,500-row view, script p95 (ms) | 0.90 | 3.4 |
| page JS heap (MB) | 16.4 | 28.5 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2580 rows; 50000:4: 50-row view 58 rows, 2,500-row view 2580 rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view 2 rows, 2,500-row view 533 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues:

```text
       1  page  html received
      65  page  DOMContentLoaded (main bundle ran)
      75  worker started
      81  worker fetch src-Bh6c2Trn.js 0.7 ms 50 KB
      83  worker fetch syncbase_wasm_bg-CtV_olXG.wasm 10.4 ms 2817 KB
      94  host  open.dirs 84.7 ms
      94  host  open 88.4 ms n=0
     179  host  open.restore 0.1 ms n=0
     183  host  bootstrap.fetch 12.5 ms n=10
     183  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 12.0 ms 3 KB
     195  host  bootstrap.ingest 3.5 ms n=10
     200  host  live.read 0.3 ms
     201  host  live.update 1.1 ms 0 KB
     203  host  live.subscribe 0.7 ms
     204  host  live.update 4.3 ms 1 KB
     209  host  live.subscribe 0.1 ms
     209  host  live.subscribe 0.0 ms
     210  host  live.subscribe 0.1 ms
     221  host  live.subscribe 1.1 ms
     222  host  remote.answer 8.4 ms 0 KB
     222  worker fetch query 7.8 ms 2 KB
     222  host  live.subscribe 0.1 ms
     222  worker fetch query 19.8 ms 106 KB
     222  host  live.subscribe 0.2 ms
     222  host  remote.answer 22.1 ms 77 KB
     222  host  slice.subscribe 20.0 ms n=1
     222  worker fetch query 30.0 ms 2 KB
     222  host  live.subscribe 0.2 ms
     222  host  remote.answer 30.3 ms 0 KB
     222  worker fetch query 36.4 ms 105 KB
     222  host  remote.answer 38.1 ms 77 KB
     223  worker fetch query 42.9 ms 2 KB
     223  host  live.subscribe 0.1 ms
     223  host  remote.answer 43.1 ms 0 KB
     223  worker fetch query 26.3 ms 2 KB
     223  worker fetch query 50.0 ms 103 KB
     223  host  live.subscribe 0.0 ms
     223  host  live.subscribe 0.1 ms
     223  host  remote.answer 26.6 ms 0 KB
     223  host  remote.answer 51.1 ms 75 KB
     223  worker fetch query 71.7 ms 104 KB
     223  host  live.subscribe 0.1 ms
     223  host  remote.answer 72.8 ms 76 KB
     223  worker fetch query 54.2 ms 2 KB
     223  host  live.subscribe 0.0 ms
     223  host  live.subscribe 0.1 ms
     223  host  remote.answer 54.4 ms 0 KB
     223  worker fetch query 62.9 ms 104 KB
     223  host  remote.answer 64.4 ms 76 KB
     242  host  slice.awaitRemote 53.8 ms
     245  host  live.update 0.7 ms 78 KB
     261  host  live.update 0.3 ms 78 KB
     274  host  live.update 0.3 ms 76 KB
     288  host  live.update 0.3 ms 77 KB
     296  host  live.update 0.4 ms 77 KB
     296  host  slice.fetch 736.0 ms n=16673
     296  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 577.6 ms 26126 KB
     509  host  flush 9.6 ms n=10
     510  host  step.p2 2.3 ms
     512  host  step.p2 0.5 ms
     513  host  step.p2 1.9 ms
     515  host  step.p2 0.5 ms
     515  host  step.p2 0.2 ms
     516  host  step.p2 0.3 ms
     548  page  first paint of the screen
    1032  host  slice.encode 39.6 ms n=16673 21313 KB
    1072  host  slice.hydrate 411.8 ms n=16673
    1072  host  ingest 411.6 ms n=71 busy 241 ms
    1074  host  step.p1 0.2 ms
    1074  host  step.p1 4.1 ms
    1079  host  step.p1 3.5 ms
    1083  host  step.p1 3.3 ms
    1087  host  step.p1 0.1 ms
    1087  host  step.p1 3.1 ms
    1091  host  step.p1 3.0 ms
    1095  host  step.p1 1.9 ms
    1098  host  step.p1 0.1 ms
    1098  host  step.p1 3.6 ms
    1102  host  step.p1 3.4 ms
    1106  host  step.p1 0.1 ms
    1106  host  step.p1 3.6 ms
    1110  host  step.p1 3.5 ms
    1115  host  step.p1 0.1 ms
    1115  host  step.p1 3.4 ms
    1119  host  step.p1 3.4 ms
    1123  host  step.p1 0.0 ms
    1123  host  step.p1 3.5 ms
    1127  host  step.p1 3.4 ms
    1131  host  step.p1 0.0 ms
    1131  host  step.p1 3.4 ms
    1135  host  step.p1 3.5 ms
    1140  host  step.p1 0.0 ms
    1140  host  step.p1 3.6 ms
    1144  host  step.p1 3.5 ms
    1148  host  step.p1 0.0 ms
    1148  host  step.p1 3.5 ms
    1152  host  step.p1 3.4 ms
    1156  host  step.p1 0.1 ms
    1157  host  step.p1 3.5 ms
    1161  host  step.p1 3.5 ms
    1165  host  step.p1 0.0 ms
    1165  host  step.p1 3.5 ms
    1169  host  step.p1 3.5 ms
    1173  host  step.p1 0.1 ms
    1173  host  step.p1 3.5 ms
    1178  host  step.p1 3.6 ms
    1182  host  step.p1 0.0 ms
    1182  host  step.p1 3.5 ms
    1186  host  step.p1 3.5 ms
    1190  host  step.p1 0.1 ms
    1191  host  step.p1 3.4 ms
    1195  host  step.p1 3.7 ms
    1199  host  step.p1 0.0 ms
    1199  host  step.p1 3.0 ms
    1203  host  step.p1 3.0 ms
    1207  host  step.p1 1.9 ms
    1210  host  step.p1 0.1 ms
    1211  host  step.p1 3.7 ms
    1216  host  step.p1 3.7 ms
    1221  host  step.p1 0.0 ms
    1221  host  step.p1 3.6 ms
    1225  host  step.p1 3.6 ms
    1230  host  step.p1 0.0 ms
    1230  host  step.p1 3.6 ms
    1234  host  step.p1 3.8 ms
    1239  host  step.p1 0.0 ms
    1239  host  step.p1 3.6 ms
    1243  host  flush 306.9 ms n=9472
    1244  host  step.p1 3.2 ms
    1247  host  step.p2 3.0 ms
    1251  host  step.p1 0.0 ms
    1251  host  step.p2 3.0 ms
    1254  host  step.p1 3.5 ms
    1257  host  step.p2 3.0 ms
    1261  host  step.p1 3.6 ms
    1265  host  step.p2 3.0 ms
    1269  host  step.p1 0.0 ms
    1269  host  step.p2 3.0 ms
    1272  host  step.p1 3.6 ms
    1276  host  step.p2 3.0 ms
    1280  host  step.p1 3.7 ms
    1283  host  step.p2 3.0 ms
    1288  host  step.p1 0.0 ms
    1288  host  step.p2 3.0 ms
    1291  host  step.p1 3.8 ms
    1294  host  step.p2 3.0 ms
    1298  host  step.p1 3.7 ms
    1302  host  step.p2 3.0 ms
    1306  host  step.p1 0.0 ms
    1306  host  step.p2 3.0 ms
    1309  host  step.p1 3.7 ms
    1313  host  step.p2 3.0 ms
    1317  host  step.p1 3.6 ms
    1321  host  step.p2 3.0 ms
    1324  host  step.p1 0.1 ms
    1325  host  step.p2 3.0 ms
    1328  host  step.p1 3.7 ms
    1331  host  step.p2 3.0 ms
    1335  host  step.p1 3.7 ms
    1339  host  step.p2 3.0 ms
    1343  host  step.p1 0.1 ms
    1343  host  step.p2 3.0 ms
    1346  host  step.p1 3.7 ms
    1350  host  step.p2 3.0 ms
    1354  host  step.p1 3.7 ms
    1358  host  step.p2 3.0 ms
    1362  host  step.p1 0.0 ms
    1362  host  step.p2 3.0 ms
    1365  host  step.p1 3.5 ms
    1368  host  step.p2 3.0 ms
    1372  host  step.p1 3.0 ms
    1375  host  step.p2 3.0 ms
    1379  host  step.p1 1.0 ms
    1380  host  step.p2 3.0 ms
    1384  host  step.p1 0.0 ms
    1384  host  step.p2 3.0 ms
    1387  host  step.p1 3.0 ms
    1390  host  step.p2 3.0 ms
    1394  host  step.p1 3.8 ms
    1398  host  step.p2 3.0 ms
    1402  host  step.p1 1.0 ms
    1403  host  step.p2 3.0 ms
    1407  host  step.p1 0.1 ms
    1407  host  step.p2 3.0 ms
    1410  host  step.p1 3.8 ms
    1414  host  step.p2 3.0 ms
    1418  host  step.p1 3.7 ms
    1422  host  step.p2 2.4 ms
    1425  host  step.p1 0.1 ms
    1426  host  step.p2 2.1 ms
    1428  host  step.p1 3.5 ms
    1431  host  step.p2 0.0 ms
    1432  host  step.p1 3.6 ms
    1436  host  step.p2 0.0 ms
    1437  host  step.p1 0.0 ms
    1437  host  step.p2 0.1 ms
    1437  host  step.p1 3.6 ms
    1441  host  step.p2 0.1 ms
    1442  host  step.p1 3.7 ms
    1445  host  step.p2 3.0 ms
```

server-cold switch to Product Design, 50,000 issues:

```text
       6  host  live.update 0.4 ms 77 KB
      16  host  live.update 0.3 ms 78 KB
      20  host  slice.awaitRemote 27.5 ms
      21  host  live.update 0.4 ms 78 KB
      31  host  live.update 0.2 ms 78 KB
      42  host  live.update 0.3 ms 77 KB
      47  host  slice.fetch 711.8 ms n=16669
      47  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 552.1 ms 26088 KB
      55  page  first paint of the screen
     759  host  slice.encode 37.9 ms n=16669 21276 KB
     797  host  ingest 401.9 ms n=71 busy 235 ms
     797  host  slice.hydrate 401.9 ms n=16669
     799  host  step.p1 0.0 ms
     799  host  step.p1 3.3 ms
     804  host  step.p1 3.2 ms
     807  host  step.p1 0.0 ms
     807  host  step.p1 3.3 ms
     811  host  step.p1 3.4 ms
     815  host  step.p1 0.0 ms
     815  host  step.p1 3.3 ms
     819  host  step.p1 3.4 ms
     823  host  step.p1 0.0 ms
     823  host  step.p1 3.4 ms
     827  host  step.p1 3.6 ms
     831  host  step.p1 0.0 ms
     831  host  step.p1 3.6 ms
     835  host  step.p1 3.6 ms
     840  host  step.p1 0.0 ms
     840  host  step.p1 3.5 ms
     844  host  step.p1 3.4 ms
     848  host  step.p1 0.0 ms
     848  host  step.p1 3.4 ms
     852  host  step.p1 3.5 ms
     856  host  step.p1 0.1 ms
     856  host  step.p1 3.7 ms
     860  host  step.p1 3.4 ms
     864  host  step.p1 0.0 ms
     864  host  step.p1 3.5 ms
     869  host  step.p1 3.4 ms
     873  host  step.p1 0.0 ms
     873  host  step.p1 3.4 ms
     877  host  step.p1 3.5 ms
     881  host  step.p1 0.0 ms
     881  host  step.p1 3.4 ms
     885  host  step.p1 3.6 ms
     889  host  step.p1 0.0 ms
     889  host  step.p1 3.5 ms
     893  host  step.p1 3.5 ms
     898  host  step.p1 0.1 ms
     898  host  step.p1 3.4 ms
     902  host  step.p1 3.5 ms
     906  host  step.p1 0.0 ms
     906  host  step.p1 3.4 ms
     910  host  step.p1 3.5 ms
     915  host  step.p1 0.0 ms
     915  host  step.p1 3.0 ms
     918  host  step.p1 3.5 ms
     923  host  step.p1 0.9 ms
     924  host  step.p1 0.0 ms
     924  host  step.p1 3.4 ms
     928  host  step.p1 3.5 ms
     933  host  step.p1 0.1 ms
     933  host  step.p1 3.6 ms
     937  host  step.p1 3.6 ms
     942  host  step.p1 0.0 ms
     942  host  step.p1 3.6 ms
     946  host  step.p1 3.7 ms
     950  host  step.p1 0.0 ms
     950  host  step.p1 3.6 ms
     955  host  step.p1 3.6 ms
     959  host  step.p1 0.0 ms
     959  host  step.p1 3.5 ms
     963  host  flush 306.1 ms n=9984
     963  host  step.p1 3.2 ms
     967  host  step.p2 3.0 ms
     971  host  step.p1 0.0 ms
     971  host  step.p2 3.0 ms
     974  host  step.p1 3.5 ms
     977  host  step.p2 3.1 ms
     981  host  step.p1 3.5 ms
     985  host  step.p2 3.1 ms
     989  host  step.p1 0.1 ms
     989  host  step.p2 3.0 ms
     992  host  step.p1 3.6 ms
     995  host  step.p2 3.0 ms
     999  host  step.p1 3.6 ms
    1003  host  step.p2 3.0 ms
    1007  host  step.p1 0.1 ms
    1007  host  step.p2 3.0 ms
    1010  host  step.p1 3.6 ms
    1013  host  step.p2 3.0 ms
    1017  host  step.p1 3.7 ms
    1021  host  step.p2 3.0 ms
    1025  host  step.p1 0.0 ms
    1025  host  step.p2 3.0 ms
    1028  host  step.p1 3.8 ms
    1032  host  step.p2 3.0 ms
    1036  host  step.p1 3.6 ms
    1040  host  step.p2 3.0 ms
    1044  host  step.p1 0.0 ms
    1044  host  step.p2 3.0 ms
    1047  host  step.p1 3.7 ms
    1050  host  step.p2 3.1 ms
    1055  host  step.p1 3.8 ms
    1059  host  step.p2 3.0 ms
    1063  host  step.p1 0.1 ms
    1063  host  step.p2 3.0 ms
    1066  host  step.p1 3.8 ms
    1070  host  step.p2 3.0 ms
    1074  host  step.p1 3.0 ms
    1077  host  step.p2 3.0 ms
    1081  host  step.p1 1.0 ms
    1082  host  step.p2 3.0 ms
    1086  host  step.p1 0.0 ms
    1086  host  step.p2 3.0 ms
    1089  host  step.p1 3.0 ms
    1092  host  step.p2 3.0 ms
    1096  host  step.p1 3.2 ms
    1099  host  step.p2 3.1 ms
    1103  host  step.p1 2.0 ms
    1105  host  step.p2 3.0 ms
    1109  host  step.p1 0.1 ms
    1109  host  step.p2 3.0 ms
    1112  host  step.p1 3.0 ms
    1115  host  step.p2 3.0 ms
    1120  host  step.p1 3.0 ms
    1123  host  step.p2 3.1 ms
    1127  host  step.p1 2.0 ms
    1129  host  step.p2 3.0 ms
    1133  host  step.p1 0.0 ms
    1133  host  step.p2 3.0 ms
    1136  host  step.p1 3.0 ms
    1139  host  step.p2 3.0 ms
    1143  host  step.p1 3.0 ms
    1146  host  step.p2 0.8 ms
    1148  host  step.p1 2.1 ms
    1150  host  step.p2 1.5 ms
    1153  host  step.p1 0.0 ms
    1153  host  step.p2 0.1 ms
    1153  host  step.p1 3.6 ms
    1156  host  step.p2 0.1 ms
    1157  host  step.p1 3.8 ms
    1161  host  step.p2 0.0 ms
    1162  host  step.p1 0.0 ms
    1162  host  step.p2 0.0 ms
    1162  host  step.p1 3.8 ms
    1166  host  step.p2 3.0 ms
    1170  host  step.p1 3.5 ms
    1174  host  step.p2 2.9 ms
    1178  host  step.p1 0.1 ms
    1178  host  step.p2 0.0 ms
    1178  host  step.p1 3.7 ms
    1182  host  step.p2 0.0 ms
    1183  host  step.p1 3.7 ms
    1186  host  step.p2 3.0 ms
    1190  host  step.p1 0.1 ms
    1190  host  step.p2 3.0 ms
    1193  host  step.p1 3.5 ms
    1197  host  step.p2 0.3 ms
    1198  host  step.p1 0.5 ms
    1199  host  step.p2 0.1 ms
    1203  host  live.read 0.0 ms
    1203  host  step.p2 0.0 ms
    1203  host  live.update 2.1 ms 0 KB
    1205  host  step.p2 3.0 ms
    1208  host  step.p2 3.0 ms
    1211  host  step.p2 3.0 ms
    1214  host  step.p2 3.0 ms
    1217  host  step.p2 3.0 ms
    1220  host  step.p2 3.0 ms
    1223  host  step.p2 3.0 ms
    1226  host  step.p2 1.6 ms
    1227  host  step.p2 0.2 ms
    1228  host  step.p2 0.1 ms
    1228  host  step.p2 3.0 ms
    1231  host  step.p2 2.1 ms
    1233  host  step.p2 0.0 ms
    1233  host  step.p2 0.8 ms
    1234  host  step.p2 0.7 ms
    1235  host  step.p2 0.3 ms
    1235  host  step.p2 0.2 ms
    1235  host  step.p2 0.9 ms
    1236  host  step.p2 0.8 ms
    1237  host  step.p2 0.2 ms
    1237  host  step.p2 0.3 ms
    1237  host  step.p2 0.3 ms
    1238  host  step.p2 0.4 ms
    1238  host  step.p2 0.7 ms
    1239  host  step.p2 0.6 ms
    1240  host  step.p2 0.9 ms
    1240  host  step.p2 0.8 ms
    1241  host  step.p2 1.0 ms
    1242  host  step.p2 1.0 ms
    1243  host  step.p2 0.8 ms
    1244  host  step.p2 0.9 ms
    1245  host  step.p2 0.9 ms
    1246  host  step.p2 0.8 ms
    1247  host  step.p2 1.3 ms
    1248  host  step.p2 1.4 ms
    1510  host  flush 134.4 ms n=6685
```

server-cold switch to Cloud Platform, 50,000 issues:

```text
       9  host  slice.awaitRemote 40.4 ms
      11  host  live.update 0.4 ms 78 KB
      23  host  live.update 0.3 ms 77 KB
      39  host  live.update 0.4 ms 78 KB
      49  host  live.update 0.4 ms 78 KB
      50  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 550.1 ms 26048 KB
      50  host  slice.fetch 706.6 ms n=16667
      68  page  first paint of the screen
     756  host  slice.encode 33.7 ms n=16667 21236 KB
     790  host  ingest 414.1 ms n=73 busy 239 ms
     790  host  slice.hydrate 414.1 ms n=16667
     794  host  step.p1 0.1 ms
     794  host  step.p1 3.4 ms
     798  host  step.p1 3.3 ms
     802  host  step.p1 0.0 ms
     802  host  step.p1 3.4 ms
     806  host  step.p1 3.4 ms
     810  host  step.p1 0.0 ms
     810  host  step.p1 3.4 ms
     814  host  step.p1 3.3 ms
     818  host  step.p1 0.0 ms
     818  host  step.p1 3.4 ms
     822  host  step.p1 3.5 ms
     826  host  step.p1 0.1 ms
     826  host  step.p1 3.5 ms
     830  host  step.p1 3.4 ms
     834  host  step.p1 0.0 ms
     834  host  step.p1 3.5 ms
     838  host  step.p1 3.6 ms
     843  host  step.p1 0.1 ms
     843  host  step.p1 3.7 ms
     847  host  step.p1 3.6 ms
     851  host  step.p1 0.0 ms
     851  host  step.p1 3.0 ms
     855  host  step.p1 3.6 ms
     859  host  step.p1 1.0 ms
     861  host  step.p1 0.1 ms
     861  host  step.p1 3.5 ms
     865  host  step.p1 3.6 ms
     869  host  step.p1 0.0 ms
     869  host  step.p1 3.5 ms
     873  host  step.p1 3.5 ms
     878  host  step.p1 0.0 ms
     878  host  step.p1 3.5 ms
     882  host  step.p1 3.6 ms
     886  host  step.p1 0.0 ms
     886  host  step.p1 3.5 ms
     890  host  step.p1 3.5 ms
     894  host  step.p1 0.0 ms
     895  host  step.p1 3.5 ms
     899  host  step.p1 3.6 ms
     903  host  step.p1 0.0 ms
     903  host  step.p1 3.6 ms
     908  host  step.p1 3.5 ms
     912  host  step.p1 0.1 ms
     912  host  step.p1 3.8 ms
     917  host  step.p1 3.6 ms
     921  host  step.p1 0.1 ms
     921  host  step.p1 3.5 ms
     925  host  step.p1 3.5 ms
     930  host  step.p1 0.1 ms
     930  host  step.p1 3.6 ms
     934  host  step.p1 3.5 ms
     939  host  step.p1 0.0 ms
     939  host  step.p1 3.6 ms
     943  host  step.p1 3.6 ms
     947  host  step.p1 0.0 ms
     947  host  step.p1 3.6 ms
     952  host  step.p1 3.6 ms
     956  host  step.p1 0.0 ms
     956  host  step.p1 3.6 ms
     960  host  flush 314.1 ms n=9984
     961  host  step.p1 3.2 ms
     964  host  step.p2 3.0 ms
     968  host  step.p1 0.0 ms
     968  host  step.p2 3.0 ms
     971  host  step.p1 3.4 ms
     974  host  step.p2 3.0 ms
     978  host  step.p1 3.5 ms
     982  host  step.p2 3.0 ms
     986  host  step.p1 0.0 ms
     986  host  step.p2 3.0 ms
     989  host  step.p1 3.6 ms
     992  host  step.p2 3.1 ms
     996  host  step.p1 3.6 ms
    1000  host  step.p2 3.0 ms
    1004  host  step.p1 0.1 ms
    1004  host  step.p2 3.0 ms
    1007  host  step.p1 3.7 ms
    1011  host  step.p2 3.0 ms
    1015  host  step.p1 3.8 ms
    1019  host  step.p2 3.0 ms
    1023  host  step.p1 0.0 ms
    1023  host  step.p2 3.0 ms
    1026  host  step.p1 3.8 ms
    1029  host  step.p2 3.0 ms
    1033  host  step.p1 3.7 ms
    1037  host  step.p2 3.0 ms
    1041  host  step.p1 0.0 ms
    1041  host  step.p2 3.0 ms
    1044  host  step.p1 3.8 ms
    1048  host  step.p2 3.1 ms
    1052  host  step.p1 3.8 ms
    1056  host  step.p2 3.0 ms
    1060  host  step.p1 0.0 ms
    1060  host  step.p2 3.0 ms
    1063  host  step.p1 3.0 ms
    1066  host  step.p2 3.0 ms
    1070  host  step.p1 3.8 ms
    1074  host  step.p2 3.0 ms
    1078  host  step.p1 1.1 ms
    1079  host  step.p2 3.0 ms
    1083  host  step.p1 0.1 ms
    1084  host  step.p2 3.0 ms
    1087  host  step.p1 3.1 ms
    1090  host  step.p2 3.0 ms
    1094  host  step.p1 3.3 ms
    1097  host  step.p2 3.0 ms
    1101  host  step.p1 2.1 ms
    1104  host  step.p2 3.0 ms
    1108  host  step.p1 0.0 ms
    1108  host  step.p2 3.0 ms
    1111  host  step.p1 3.1 ms
    1114  host  step.p2 3.0 ms
    1118  host  step.p1 3.0 ms
    1121  host  step.p2 3.0 ms
    1125  host  step.p1 2.1 ms
    1127  host  step.p2 3.0 ms
    1131  host  step.p1 0.1 ms
    1131  host  step.p2 3.0 ms
    1134  host  step.p1 3.8 ms
    1138  host  step.p2 2.9 ms
    1142  host  step.p1 3.1 ms
    1145  host  step.p2 1.6 ms
    1148  host  step.p1 1.0 ms
    1149  host  step.p2 0.1 ms
    1150  host  step.p1 0.0 ms
    1150  host  step.p2 0.0 ms
    1150  host  step.p1 3.8 ms
    1154  host  step.p2 0.0 ms
    1155  host  step.p1 3.0 ms
    1158  host  step.p2 0.0 ms
    1160  host  step.p1 1.1 ms
    1161  host  step.p2 3.0 ms
    1165  host  step.p1 0.0 ms
    1165  host  step.p2 2.9 ms
    1168  host  step.p1 3.8 ms
    1171  host  step.p2 0.1 ms
    1173  host  step.p1 3.8 ms
    1177  host  step.p2 0.1 ms
    1178  host  step.p1 0.1 ms
    1178  host  step.p2 3.0 ms
    1181  host  step.p1 3.9 ms
    1185  host  step.p2 3.0 ms
    1189  host  step.p1 3.0 ms
    1192  host  step.p2 0.2 ms
    1193  host  step.p1 1.0 ms
    1194  host  step.p2 0.1 ms
    1195  host  step.p1 0.1 ms
    1196  host  step.p2 0.1 ms
    1196  host  step.p1 3.8 ms
    1199  host  step.p2 3.0 ms
    1204  host  step.p1 0.4 ms
    1205  host  step.p2 3.0 ms
    1211  host  live.read 0.0 ms
    1211  host  step.p2 3.0 ms
    1214  host  live.update 1.4 ms 0 KB
    1216  host  step.p2 3.0 ms
    1219  host  step.p2 3.0 ms
    1222  host  step.p2 3.0 ms
    1225  host  step.p2 3.0 ms
    1228  host  step.p2 1.2 ms
    1229  host  step.p2 0.0 ms
    1229  host  step.p2 0.1 ms
    1229  host  step.p2 3.0 ms
    1232  host  step.p2 2.8 ms
    1235  host  step.p2 0.0 ms
    1235  host  step.p2 0.8 ms
    1236  host  step.p2 0.8 ms
    1236  host  step.p2 0.1 ms
    1236  host  step.p2 0.2 ms
    1237  host  step.p2 0.9 ms
    1238  host  step.p2 0.8 ms
    1238  host  step.p2 0.2 ms
    1239  host  step.p2 0.2 ms
    1239  host  step.p2 0.4 ms
    1239  host  step.p2 0.3 ms
    1240  host  step.p2 0.5 ms
    1240  host  step.p2 0.7 ms
    1241  host  step.p2 0.7 ms
    1242  host  step.p2 0.7 ms
    1242  host  step.p2 0.7 ms
    1243  host  step.p2 0.8 ms
    1244  host  step.p2 0.8 ms
    1245  host  step.p2 0.9 ms
    1245  host  step.p2 0.8 ms
    1246  host  step.p2 0.9 ms
    1247  host  step.p2 1.2 ms
    1248  host  step.p2 1.4 ms
    1515  host  flush 134.1 ms n=6683
```

second load (OPFS replica), 50,000 issues:

```text
       1  page  html received
      55  page  DOMContentLoaded (main bundle ran)
      65  worker started
      70  worker fetch src-Bh6c2Trn.js 0.6 ms 50 KB
      72  worker fetch syncbase_wasm_bg-CtV_olXG.wasm 12.4 ms 2817 KB
      85  host  open.dirs 0.7 ms
      85  host  open 14.6 ms n=0
      86  host  open.restore 12.8 ms n=8
     100  worker fetch delta?lastSeq=127414&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.9 ms 0 KB
     102  host  live.subscribe 1.0 ms
     103  host  live.update 7.5 ms 1 KB
     112  host  live.subscribe 0.0 ms
     112  host  live.read 0.0 ms
     113  host  live.subscribe 0.0 ms
     113  host  live.subscribe 0.1 ms
     124  host  live.subscribe 0.6 ms
     124  host  live.subscribe 0.1 ms
     124  host  live.subscribe 0.0 ms
     124  host  live.subscribe 0.0 ms
     124  host  live.subscribe 0.0 ms
     124  host  live.subscribe 0.1 ms
     124  host  live.subscribe 0.0 ms
     124  host  live.subscribe 0.0 ms
     124  host  live.subscribe 0.0 ms
     124  host  live.subscribe 0.0 ms
     124  host  live.update 6.5 ms 79 KB
     131  host  live.update 5.7 ms 155 KB
     137  host  live.update 3.7 ms 77 KB
     140  host  live.update 3.7 ms 78 KB
     401  host  flush 2.3 ms n=0
     467  page  first paint of the screen
```

first load (empty replica), 50,000 issues, 4x CPU:

```text
      64  page  html received
     247  page  DOMContentLoaded (main bundle ran)
     289  worker started
     296  worker fetch src-Bh6c2Trn.js 0.5 ms 50 KB
     297  worker fetch syncbase_wasm_bg-CtV_olXG.wasm 13.9 ms 2817 KB
     312  host  open.dirs 84.0 ms
     312  host  open 86.5 ms n=0
     396  host  open.restore 0.1 ms n=0
     398  host  bootstrap.fetch 3.5 ms n=10
     398  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 3.1 ms 3 KB
     402  host  bootstrap.ingest 3.2 ms n=10
     408  host  live.read 0.2 ms
     408  host  live.update 1.1 ms 0 KB
     414  host  live.subscribe 0.8 ms
     415  host  live.update 4.6 ms 1 KB
     422  host  live.subscribe 0.0 ms
     424  host  live.subscribe 0.0 ms
     425  host  live.subscribe 0.1 ms
     466  host  live.subscribe 1.0 ms
     466  host  remote.answer 5.3 ms 0 KB
     467  worker fetch query 4.9 ms 2 KB
     467  host  live.subscribe 0.1 ms
     467  worker fetch query 20.1 ms 106 KB
     467  host  live.subscribe 0.3 ms
     467  host  remote.answer 22.2 ms 77 KB
     467  host  slice.subscribe 20.2 ms n=1
     467  worker fetch query 28.8 ms 2 KB
     467  host  remote.answer 29.1 ms 0 KB
     467  host  live.subscribe 0.1 ms
     467  host  remote.answer 39.6 ms 77 KB
     467  worker fetch query 37.8 ms 105 KB
     467  host  live.subscribe 0.1 ms
     467  worker fetch query 42.3 ms 2 KB
     467  worker fetch query 53.7 ms 103 KB
     467  host  live.subscribe 0.0 ms
     467  host  live.subscribe 0.1 ms
     467  host  remote.answer 42.4 ms 0 KB
     467  host  remote.answer 54.9 ms 75 KB
     467  worker fetch query 25.1 ms 2 KB
     467  worker fetch query 57.8 ms 2 KB
     467  worker fetch query 130.5 ms 105 KB
     467  host  live.subscribe 0.0 ms
     467  host  live.subscribe 0.1 ms
     467  host  remote.answer 25.3 ms 0 KB
     467  host  remote.answer 58.0 ms 0 KB
     467  host  remote.answer 131.6 ms 76 KB
     467  host  live.subscribe 0.1 ms
     467  host  remote.answer 70.1 ms 76 KB
     468  worker fetch query 68.7 ms 104 KB
     487  host  slice.awaitRemote 112.6 ms
     489  host  live.update 0.7 ms 79 KB
     507  host  live.update 0.4 ms 78 KB
     522  host  live.update 0.3 ms 76 KB
     538  host  live.update 0.5 ms 78 KB
     599  host  live.update 0.3 ms 78 KB
     600  host  slice.fetch 2854.0 ms n=16673
     600  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2692.6 ms 26131 KB
     706  host  flush 10.0 ms n=10
     707  host  step.p2 2.4 ms
     709  host  step.p2 0.6 ms
     710  host  step.p2 1.9 ms
     712  host  step.p2 0.6 ms
     713  host  step.p2 0.2 ms
     713  host  step.p2 0.2 ms
     804  page  first paint of the screen
    3454  host  slice.encode 40.5 ms n=16673 21318 KB
    3494  host  slice.hydrate 444.0 ms n=16673
    3494  host  ingest 443.9 ms n=77 busy 249 ms
    3496  host  step.p1 0.2 ms
    3497  host  step.p1 3.1 ms
    3501  host  step.p1 3.8 ms
    3505  host  step.p1 3.2 ms
    3509  host  step.p1 1.2 ms
    3511  host  step.p1 0.1 ms
    3511  host  step.p1 3.1 ms
    3515  host  step.p1 3.1 ms
    3518  host  step.p1 2.1 ms
    3521  host  step.p1 0.0 ms
    3521  host  step.p1 3.6 ms
    3526  host  step.p1 3.6 ms
    3530  host  step.p1 0.1 ms
    3530  host  step.p1 3.8 ms
    3535  host  step.p1 3.8 ms
    3539  host  step.p1 0.0 ms
    3539  host  step.p1 3.6 ms
    3543  host  step.p1 3.6 ms
    3548  host  step.p1 0.0 ms
    3548  host  step.p1 3.5 ms
    3552  host  step.p1 3.5 ms
    3556  host  step.p1 0.1 ms
    3556  host  step.p1 3.6 ms
    3561  host  step.p1 3.7 ms
    3565  host  step.p1 0.0 ms
    3565  host  step.p1 3.8 ms
    3570  host  step.p1 3.5 ms
    3574  host  step.p1 0.0 ms
    3574  host  step.p1 3.6 ms
    3578  host  step.p1 3.5 ms
    3582  host  step.p1 0.2 ms
    3583  host  step.p1 3.5 ms
    3587  host  step.p1 3.6 ms
    3591  host  step.p1 0.0 ms
    3591  host  step.p1 3.6 ms
    3595  host  step.p1 3.6 ms
    3600  host  step.p1 0.0 ms
    3600  host  step.p1 3.5 ms
    3604  host  step.p1 3.7 ms
    3609  host  step.p1 0.0 ms
    3609  host  step.p1 3.7 ms
    3613  host  step.p1 3.6 ms
    3618  host  step.p1 0.0 ms
    3618  host  step.p1 3.6 ms
    3622  host  step.p1 3.6 ms
    3627  host  step.p1 0.1 ms
    3627  host  step.p1 3.4 ms
    3631  host  step.p1 3.7 ms
    3636  host  step.p1 1.1 ms
    3639  host  step.p1 0.0 ms
    3640  host  step.p1 3.3 ms
    3644  host  step.p1 3.7 ms
    3648  host  step.p1 1.0 ms
    3650  host  step.p1 0.0 ms
    3650  host  step.p1 3.8 ms
    3655  host  step.p1 3.7 ms
    3659  host  step.p1 0.1 ms
    3659  host  step.p1 3.6 ms
    3663  host  flush 321.0 ms n=8960
    3664  host  step.p1 3.3 ms
    3667  host  step.p2 3.0 ms
    3671  host  step.p1 0.1 ms
    3671  host  step.p2 3.0 ms
    3674  host  step.p1 3.5 ms
    3678  host  step.p2 3.0 ms
    3682  host  step.p1 3.6 ms
    3686  host  step.p2 3.0 ms
    3690  host  step.p1 0.0 ms
    3690  host  step.p2 3.1 ms
    3693  host  step.p1 3.0 ms
    3696  host  step.p2 3.0 ms
    3700  host  step.p1 3.8 ms
    3703  host  step.p2 3.1 ms
    3707  host  step.p1 1.1 ms
    3709  host  step.p2 3.0 ms
    3713  host  step.p1 0.0 ms
    3713  host  step.p2 3.0 ms
    3716  host  step.p1 3.1 ms
    3719  host  step.p2 3.1 ms
    3723  host  step.p1 3.5 ms
    3726  host  step.p2 3.1 ms
    3730  host  step.p1 1.1 ms
    3731  host  step.p2 3.0 ms
    3735  host  step.p1 0.1 ms
    3735  host  step.p2 3.0 ms
    3738  host  step.p1 3.0 ms
    3741  host  step.p2 3.0 ms
    3745  host  step.p1 3.8 ms
    3749  host  step.p2 3.0 ms
    3753  host  step.p1 1.0 ms
    3754  host  step.p2 3.0 ms
    3758  host  step.p1 0.0 ms
    3758  host  step.p2 3.0 ms
    3761  host  step.p1 3.7 ms
    3765  host  step.p2 3.0 ms
    3769  host  step.p1 3.8 ms
    3772  host  step.p2 3.0 ms
    3776  host  step.p1 0.0 ms
    3776  host  step.p2 3.0 ms
    3779  host  step.p1 3.5 ms
    3783  host  step.p2 3.0 ms
    3787  host  step.p1 3.8 ms
    3791  host  step.p2 3.0 ms
    3795  host  step.p1 0.0 ms
    3795  host  step.p2 3.0 ms
    3798  host  step.p1 3.0 ms
    3801  host  step.p2 3.0 ms
```

server-cold switch to Product Design, 50,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.2 ms
       1  host  remote.answer 11.2 ms 76 KB
       2  worker fetch query 9.9 ms 104 KB
       2  worker fetch query 13.5 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 13.6 ms 0 KB
       2  worker fetch query 21.9 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.2 ms
       2  host  slice.subscribe 22.1 ms n=1
       2  host  remote.answer 23.2 ms 77 KB
       2  host  remote.answer 25.3 ms 0 KB
       2  worker fetch query 25.1 ms 2 KB
       2  worker fetch query 34.0 ms 105 KB
       2  worker fetch query 38.3 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 34.9 ms 76 KB
       2  host  remote.answer 38.5 ms 0 KB
       2  worker fetch query 42.2 ms 2 KB
       2  worker fetch query 64.4 ms 104 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 42.4 ms 0 KB
       2  host  remote.answer 65.4 ms 76 KB
       2  worker fetch query 51.5 ms 104 KB
       2  worker fetch query 55.3 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 52.5 ms 76 KB
       2  host  remote.answer 55.5 ms 0 KB
      13  host  live.update 0.4 ms 77 KB
      24  host  slice.awaitRemote 44.3 ms
      25  host  live.update 0.3 ms 78 KB
      37  host  live.update 0.5 ms 78 KB
      55  host  live.update 0.3 ms 77 KB
      68  host  live.update 0.2 ms 78 KB
      68  host  slice.fetch 756.8 ms n=16669
      68  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 589.2 ms 26088 KB
     105  page  first paint of the screen
     825  host  slice.encode 38.4 ms n=16669 21276 KB
     863  host  slice.hydrate 408.3 ms n=16669
     864  host  ingest 408.2 ms n=71 busy 238 ms
     866  host  step.p1 0.1 ms
     866  host  step.p1 3.6 ms
     871  host  step.p1 3.4 ms
     875  host  step.p1 0.0 ms
     875  host  step.p1 3.4 ms
     879  host  step.p1 3.5 ms
     883  host  step.p1 0.1 ms
     883  host  step.p1 3.5 ms
     887  host  step.p1 3.4 ms
     891  host  step.p1 0.0 ms
     891  host  step.p1 3.4 ms
     895  host  step.p1 3.5 ms
     899  host  step.p1 0.0 ms
     899  host  step.p1 3.5 ms
     903  host  step.p1 3.4 ms
     907  host  step.p1 0.1 ms
     907  host  step.p1 3.6 ms
     911  host  step.p1 3.6 ms
     915  host  step.p1 0.1 ms
     915  host  step.p1 3.7 ms
     919  host  step.p1 3.5 ms
     923  host  step.p1 0.0 ms
     924  host  step.p1 3.5 ms
     928  host  step.p1 3.6 ms
     932  host  step.p1 0.0 ms
     932  host  step.p1 3.6 ms
     936  host  step.p1 3.6 ms
     940  host  step.p1 0.0 ms
     940  host  step.p1 3.5 ms
     945  host  step.p1 3.4 ms
     949  host  step.p1 0.1 ms
     949  host  step.p1 3.9 ms
     953  host  step.p1 3.5 ms
     957  host  step.p1 0.2 ms
     958  host  step.p1 3.5 ms
     962  host  step.p1 3.7 ms
     966  host  step.p1 0.0 ms
     966  host  step.p1 3.4 ms
     971  host  step.p1 3.5 ms
     975  host  step.p1 0.1 ms
     975  host  step.p1 3.5 ms
     979  host  step.p1 3.4 ms
     983  host  step.p1 0.1 ms
     983  host  step.p1 3.1 ms
     987  host  step.p1 3.5 ms
     991  host  step.p1 1.0 ms
     993  host  step.p1 0.1 ms
     993  host  step.p1 3.5 ms
     997  host  step.p1 3.6 ms
    1002  host  step.p1 0.0 ms
    1002  host  step.p1 3.7 ms
    1006  host  step.p1 3.6 ms
    1011  host  step.p1 0.0 ms
    1011  host  step.p1 3.5 ms
    1015  host  step.p1 3.5 ms
    1019  host  step.p1 0.1 ms
    1019  host  step.p1 3.6 ms
    1024  host  step.p1 3.6 ms
    1028  host  step.p1 0.0 ms
    1028  host  step.p1 3.6 ms
    1032  host  flush 311.7 ms n=9984
    1033  host  step.p1 3.3 ms
    1036  host  step.p2 3.1 ms
    1040  host  step.p1 0.1 ms
    1040  host  step.p2 3.0 ms
    1043  host  step.p1 3.5 ms
    1046  host  step.p2 3.0 ms
    1050  host  step.p1 3.6 ms
    1054  host  step.p2 3.0 ms
    1058  host  step.p1 0.0 ms
    1058  host  step.p2 3.0 ms
    1061  host  step.p1 3.6 ms
    1064  host  step.p2 3.0 ms
    1068  host  step.p1 3.5 ms
    1072  host  step.p2 3.0 ms
    1076  host  step.p1 0.0 ms
    1076  host  step.p2 3.0 ms
    1079  host  step.p1 3.5 ms
    1082  host  step.p2 3.1 ms
    1086  host  step.p1 3.7 ms
    1090  host  step.p2 3.1 ms
    1094  host  step.p1 0.0 ms
    1094  host  step.p2 3.0 ms
    1097  host  step.p1 3.8 ms
    1101  host  step.p2 3.0 ms
    1105  host  step.p1 3.7 ms
    1108  host  step.p2 3.0 ms
    1112  host  step.p1 0.1 ms
    1113  host  step.p2 3.1 ms
    1116  host  step.p1 3.5 ms
    1119  host  step.p2 3.1 ms
    1123  host  step.p1 3.7 ms
    1127  host  step.p2 3.0 ms
    1131  host  step.p1 0.0 ms
    1131  host  step.p2 3.0 ms
    1134  host  step.p1 3.7 ms
    1138  host  step.p2 3.0 ms
    1145  host  step.p1 3.0 ms
    1148  host  step.p2 3.0 ms
    1152  host  step.p1 1.0 ms
    1153  host  step.p2 3.0 ms
    1157  host  step.p1 0.0 ms
    1157  host  step.p2 3.0 ms
    1160  host  step.p1 3.8 ms
    1164  host  step.p2 3.0 ms
    1168  host  step.p1 3.1 ms
    1171  host  step.p2 3.1 ms
    1175  host  step.p1 0.9 ms
    1176  host  step.p2 3.0 ms
    1180  host  step.p1 0.1 ms
    1180  host  step.p2 3.0 ms
    1183  host  step.p1 3.9 ms
    1187  host  step.p2 3.0 ms
    1191  host  step.p1 3.0 ms
    1194  host  step.p2 3.0 ms
    1198  host  step.p1 1.1 ms
    1199  host  step.p2 3.0 ms
    1203  host  step.p1 0.1 ms
    1203  host  step.p2 3.0 ms
    1206  host  step.p1 3.0 ms
    1209  host  step.p2 3.0 ms
    1213  host  step.p1 3.1 ms
    1217  host  step.p2 1.8 ms
    1220  host  step.p1 2.1 ms
    1222  host  step.p2 1.6 ms
    1224  host  step.p1 0.0 ms
    1224  host  step.p2 0.1 ms
    1225  host  step.p1 3.5 ms
    1228  host  step.p2 0.0 ms
    1229  host  step.p1 3.7 ms
    1233  host  step.p2 0.1 ms
    1234  host  step.p1 0.0 ms
    1234  host  step.p2 0.1 ms
    1234  host  step.p1 3.8 ms
    1238  host  step.p2 3.0 ms
    1242  host  step.p1 3.8 ms
    1246  host  step.p2 3.0 ms
    1250  host  step.p1 0.1 ms
    1250  host  step.p2 0.1 ms
    1250  host  step.p1 3.8 ms
    1254  host  step.p2 0.0 ms
    1255  host  step.p1 3.9 ms
    1259  host  step.p2 0.0 ms
    1260  host  step.p1 0.0 ms
    1260  host  step.p2 3.0 ms
    1263  host  step.p1 3.9 ms
    1267  host  step.p2 3.0 ms
    1271  host  step.p1 0.4 ms
    1272  host  step.p2 0.4 ms
    1276  host  live.read 0.0 ms
    1276  host  step.p2 0.1 ms
    1276  host  live.update 2.2 ms 0 KB
    1278  host  step.p2 0.1 ms
    1278  host  step.p2 3.0 ms
    1281  host  step.p2 3.0 ms
    1284  host  step.p2 3.0 ms
    1287  host  step.p2 3.0 ms
```

server-cold switch to Cloud Platform, 50,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 12.5 ms 77 KB
       1  worker fetch query 11.3 ms 105 KB
       1  host  live.subscribe 0.1 ms
       1  worker fetch query 14.8 ms 2 KB
       1  worker fetch query 34.5 ms 105 KB
       1  host  live.subscribe 0.2 ms
       1  host  remote.answer 14.9 ms 0 KB
       1  host  slice.subscribe 34.7 ms n=1
       1  host  remote.answer 35.6 ms 76 KB
       1  worker fetch query 37.8 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 38.0 ms 0 KB
       1  host  remote.answer 49.6 ms 76 KB
       2  worker fetch query 48.5 ms 104 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 52.9 ms 0 KB
       2  worker fetch query 52.6 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 25.8 ms 76 KB
       2  worker fetch query 24.6 ms 105 KB
       2  worker fetch query 74.2 ms 2 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 74.3 ms 0 KB
       2  worker fetch query 65.2 ms 105 KB
       2  worker fetch query 69.4 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 66.3 ms 76 KB
       2  host  remote.answer 69.6 ms 0 KB
      14  host  live.update 0.3 ms 78 KB
      28  host  live.update 0.4 ms 78 KB
      36  host  slice.awaitRemote 40.3 ms
      37  host  live.update 0.4 ms 78 KB
      51  host  live.update 0.3 ms 77 KB
      68  host  live.update 0.4 ms 78 KB
      76  host  slice.fetch 946.2 ms n=16667
      76  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 783.5 ms 26048 KB
     117  page  first paint of the screen
    1023  host  slice.encode 34.6 ms n=16667 21236 KB
    1057  host  ingest 418.7 ms n=72 busy 244 ms
    1057  host  slice.hydrate 418.7 ms n=16667
    1061  host  step.p1 0.1 ms
    1061  host  step.p1 3.5 ms
    1066  host  step.p1 3.5 ms
    1070  host  step.p1 0.0 ms
    1070  host  step.p1 3.4 ms
    1074  host  step.p1 3.5 ms
    1078  host  step.p1 0.1 ms
    1078  host  step.p1 3.4 ms
    1082  host  step.p1 3.5 ms
    1086  host  step.p1 0.0 ms
    1086  host  step.p1 3.6 ms
    1090  host  step.p1 3.6 ms
    1094  host  step.p1 0.0 ms
    1094  host  step.p1 3.6 ms
    1098  host  step.p1 3.5 ms
    1102  host  step.p1 0.0 ms
    1103  host  step.p1 3.6 ms
    1107  host  step.p1 3.6 ms
    1111  host  step.p1 0.0 ms
    1111  host  step.p1 3.8 ms
    1116  host  step.p1 3.7 ms
    1120  host  step.p1 0.0 ms
    1120  host  step.p1 3.0 ms
    1124  host  step.p1 3.8 ms
    1128  host  step.p1 1.0 ms
    1130  host  step.p1 0.0 ms
    1130  host  step.p1 3.7 ms
    1134  host  step.p1 3.7 ms
    1139  host  step.p1 0.0 ms
    1139  host  step.p1 3.6 ms
    1143  host  step.p1 3.6 ms
    1147  host  step.p1 0.0 ms
    1147  host  step.p1 3.6 ms
    1151  host  step.p1 3.6 ms
    1156  host  step.p1 0.0 ms
    1156  host  step.p1 3.7 ms
    1160  host  step.p1 3.6 ms
    1165  host  step.p1 0.0 ms
    1165  host  step.p1 3.7 ms
    1169  host  step.p1 3.7 ms
    1173  host  step.p1 0.0 ms
    1173  host  step.p1 3.6 ms
    1178  host  step.p1 3.6 ms
    1182  host  step.p1 0.0 ms
    1183  host  step.p1 3.0 ms
    1186  host  step.p1 3.6 ms
    1191  host  step.p1 1.0 ms
    1193  host  step.p1 0.0 ms
    1193  host  step.p1 3.6 ms
    1197  host  step.p1 3.6 ms
    1202  host  step.p1 0.0 ms
    1202  host  step.p1 3.8 ms
    1206  host  step.p1 3.7 ms
    1211  host  step.p1 0.0 ms
    1211  host  step.p1 3.6 ms
    1215  host  step.p1 3.7 ms
    1220  host  step.p1 0.0 ms
    1220  host  step.p1 3.7 ms
    1224  host  step.p1 3.6 ms
    1228  host  flush 317.8 ms n=9728
    1229  host  step.p1 0.0 ms
    1229  host  step.p2 3.0 ms
    1232  host  step.p1 3.5 ms
    1235  host  step.p2 3.0 ms
    1239  host  step.p1 3.5 ms
    1243  host  step.p2 3.0 ms
    1247  host  step.p1 0.1 ms
    1247  host  step.p2 3.0 ms
    1250  host  step.p1 3.6 ms
    1253  host  step.p2 3.0 ms
    1257  host  step.p1 3.7 ms
    1261  host  step.p2 3.0 ms
    1265  host  step.p1 0.1 ms
    1265  host  step.p2 3.0 ms
    1268  host  step.p1 3.7 ms
    1272  host  step.p2 3.0 ms
    1276  host  step.p1 3.8 ms
    1280  host  step.p2 3.0 ms
    1284  host  step.p1 0.1 ms
    1284  host  step.p2 3.0 ms
    1287  host  step.p1 3.8 ms
    1291  host  step.p2 3.0 ms
    1295  host  step.p1 3.8 ms
    1298  host  step.p2 3.0 ms
    1302  host  step.p1 0.1 ms
    1303  host  step.p2 3.0 ms
    1306  host  step.p1 3.8 ms
    1309  host  step.p2 3.0 ms
    1313  host  step.p1 3.9 ms
    1317  host  step.p2 3.0 ms
    1321  host  step.p1 0.0 ms
    1321  host  step.p2 3.0 ms
    1324  host  step.p1 3.0 ms
    1328  host  step.p2 3.0 ms
    1332  host  step.p1 3.0 ms
    1335  host  step.p2 3.0 ms
    1339  host  step.p1 2.0 ms
    1341  host  step.p2 3.0 ms
    1345  host  step.p1 0.1 ms
    1345  host  step.p2 3.0 ms
    1348  host  step.p1 3.0 ms
    1351  host  step.p2 3.0 ms
    1355  host  step.p1 3.8 ms
    1359  host  step.p2 3.0 ms
    1363  host  step.p1 1.0 ms
    1364  host  step.p2 3.0 ms
    1368  host  step.p1 0.1 ms
    1368  host  step.p2 3.1 ms
    1371  host  step.p1 3.3 ms
    1374  host  step.p2 3.0 ms
    1379  host  step.p1 3.0 ms
    1382  host  step.p2 3.0 ms
    1386  host  step.p1 2.1 ms
    1388  host  step.p2 3.0 ms
    1392  host  step.p1 0.0 ms
    1392  host  step.p2 3.1 ms
    1395  host  step.p1 3.1 ms
    1398  host  step.p2 3.0 ms
    1402  host  step.p1 3.2 ms
    1406  host  step.p2 2.8 ms
    1410  host  step.p1 2.1 ms
    1412  host  step.p2 1.5 ms
    1414  host  step.p1 0.2 ms
    1415  host  step.p2 0.0 ms
    1415  host  step.p1 3.7 ms
    1418  host  step.p2 0.1 ms
    1419  host  step.p1 3.8 ms
    1423  host  step.p2 0.1 ms
    1425  host  step.p1 0.1 ms
    1425  host  step.p2 0.0 ms
    1425  host  step.p1 3.8 ms
    1428  host  step.p2 3.0 ms
    1433  host  step.p1 3.8 ms
    1436  host  step.p2 2.9 ms
    1441  host  step.p1 0.0 ms
    1441  host  step.p2 0.1 ms
    1441  host  step.p1 3.8 ms
    1444  host  step.p2 0.0 ms
    1446  host  step.p1 3.8 ms
    1449  host  step.p2 3.1 ms
    1454  host  step.p1 0.2 ms
    1454  host  step.p2 3.0 ms
    1457  host  step.p1 3.9 ms
    1461  host  step.p2 0.0 ms
    1462  host  step.p1 3.8 ms
    1466  host  step.p2 0.0 ms
    1467  host  step.p1 0.0 ms
    1467  host  step.p2 0.1 ms
    1467  host  step.p1 3.0 ms
    1470  host  step.p2 3.0 ms
    1474  host  step.p1 1.4 ms
    1476  host  step.p2 3.0 ms
    1483  host  live.read 0.0 ms
    1483  host  step.p2 3.0 ms
    1486  host  live.update 1.6 ms 0 KB
    1487  host  step.p2 3.0 ms
    1490  host  step.p2 3.0 ms
```

second load (OPFS replica), 50,000 issues, 4x CPU:

```text
       1  page  html received
     141  page  DOMContentLoaded (main bundle ran)
     188  worker started
     194  worker fetch src-Bh6c2Trn.js 1.2 ms 50 KB
     196  worker fetch syncbase_wasm_bg-CtV_olXG.wasm 13.8 ms 2817 KB
     211  host  open.dirs 0.9 ms
     211  host  open 20.4 ms n=0
     212  host  open.restore 18.2 ms n=8
     232  worker fetch delta?lastSeq=208987&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.5 ms 0 KB
     241  host  live.subscribe 0.9 ms
     242  host  live.update 8.2 ms 1 KB
     250  host  live.read 0.0 ms
     254  host  live.subscribe 0.0 ms
     256  host  live.subscribe 0.0 ms
     258  host  live.subscribe 0.0 ms
     299  host  live.subscribe 0.7 ms
     300  host  live.subscribe 0.1 ms
     300  host  live.subscribe 0.0 ms
     300  host  live.subscribe 0.1 ms
     300  host  live.subscribe 0.0 ms
     300  host  live.subscribe 0.0 ms
     300  host  live.subscribe 0.0 ms
     300  host  live.subscribe 0.1 ms
     300  host  live.subscribe 0.0 ms
     300  host  live.subscribe 0.0 ms
     300  host  live.update 6.1 ms 79 KB
     306  host  live.update 5.5 ms 155 KB
     312  host  live.update 3.8 ms 78 KB
     316  host  live.update 3.6 ms 78 KB
     533  host  flush 0.8 ms n=0
     639  page  first paint of the screen
```

first load (empty replica), 5,000 issues:

```text
     118  page  html received
     189  page  DOMContentLoaded (main bundle ran)
     199  worker started
     204  worker fetch src-Bh6c2Trn.js 0.4 ms 50 KB
     205  worker fetch syncbase_wasm_bg-CtV_olXG.wasm 14.2 ms 2817 KB
     220  host  open.dirs 87.6 ms
     220  host  open 90.5 ms n=0
     308  host  open.restore 0.2 ms n=0
     311  host  bootstrap.fetch 6.9 ms n=10
     311  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 6.4 ms 3 KB
     318  host  bootstrap.ingest 3.1 ms n=10
     323  host  live.read 0.4 ms
     323  host  live.update 1.2 ms 0 KB
     326  host  live.subscribe 0.7 ms
     327  host  live.update 4.5 ms 1 KB
     332  host  live.subscribe 0.0 ms
     332  host  live.subscribe 0.0 ms
     332  host  live.subscribe 0.0 ms
     343  host  live.subscribe 1.2 ms
     344  host  remote.answer 4.5 ms 0 KB
     344  worker fetch query 4.2 ms 2 KB
     344  host  live.subscribe 0.1 ms
     345  worker fetch query 10.7 ms 106 KB
     345  host  live.subscribe 0.2 ms
     345  host  remote.answer 13.0 ms 77 KB
     345  worker fetch query 16.4 ms 2 KB
     345  host  slice.subscribe 11.0 ms n=1
     345  host  remote.answer 16.7 ms 0 KB
     345  host  live.subscribe 0.2 ms
     345  worker fetch query 21.0 ms 105 KB
     345  host  remote.answer 22.7 ms 76 KB
     345  worker fetch query 23.7 ms 2 KB
     345  host  live.subscribe 0.0 ms
     345  host  live.subscribe 0.2 ms
     345  host  remote.answer 24.1 ms 0 KB
     345  host  remote.answer 30.1 ms 75 KB
     345  worker fetch query 28.8 ms 103 KB
     345  worker fetch query 13.5 ms 2 KB
     345  worker fetch query 39.2 ms 104 KB
     345  host  live.subscribe 0.0 ms
     345  host  live.subscribe 0.0 ms
     345  host  live.subscribe 0.2 ms
     345  host  remote.answer 14.0 ms 0 KB
     345  host  remote.answer 40.2 ms 76 KB
     345  worker fetch query 30.2 ms 2 KB
     345  host  remote.answer 30.5 ms 0 KB
     345  worker fetch query 34.2 ms 103 KB
     345  host  live.subscribe 0.0 ms
     345  host  remote.answer 35.6 ms 75 KB
     356  host  slice.awaitRemote 30.4 ms
     358  host  live.update 0.8 ms 78 KB
     368  host  live.update 0.4 ms 78 KB
     375  host  live.update 0.3 ms 76 KB
     381  host  live.update 0.3 ms 77 KB
     386  host  live.update 0.3 ms 77 KB
     386  host  slice.fetch 92.0 ms n=1673
     386  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 75.2 ms 2608 KB
     478  host  slice.encode 4.5 ms n=1673 2125 KB
     483  host  slice.hydrate 38.7 ms n=1673
     483  host  ingest 38.6 ms n=10 busy 29 ms
     483  host  step.p1 0.0 ms
     483  host  step.p1 3.1 ms
     487  host  step.p1 3.7 ms
     492  host  step.p1 3.2 ms
     496  host  step.p1 1.2 ms
     498  host  step.p1 0.0 ms
     498  host  step.p1 3.1 ms
     502  host  step.p1 3.9 ms
     507  host  step.p1 1.1 ms
     509  host  step.p1 0.0 ms
     509  host  step.p1 3.7 ms
     514  host  step.p1 3.6 ms
     519  host  step.p1 0.0 ms
     519  host  step.p1 2.0 ms
     525  host  live.read 0.0 ms
     677  page  first paint of the screen
     832  host  flush 67.4 ms n=1683
     834  host  step.p2 5.2 ms
     839  host  step.p2 3.1 ms
     842  host  step.p2 3.1 ms
     845  host  step.p2 3.2 ms
     849  host  step.p2 3.0 ms
     852  host  step.p2 3.1 ms
     855  host  step.p2 3.1 ms
     858  host  step.p2 3.1 ms
     861  host  step.p2 3.1 ms
     864  host  step.p2 3.1 ms
     868  host  step.p2 3.0 ms
     871  host  step.p2 3.0 ms
     874  host  step.p2 3.1 ms
     877  host  step.p2 3.0 ms
     880  host  step.p2 3.0 ms
     883  host  step.p2 2.4 ms
     885  host  step.p2 0.5 ms
     886  host  step.p2 3.1 ms
     889  host  step.p2 1.9 ms
     891  host  step.p2 0.6 ms
     891  host  step.p2 0.7 ms
     892  host  step.p2 0.3 ms
     892  host  step.p2 0.8 ms
     893  host  step.p2 0.9 ms
     894  host  step.p2 1.0 ms
```

server-cold switch to Product Design, 5,000 issues:

```text
      -0  host  live.update 0.2 ms 78 KB
       6  host  live.update 0.3 ms 78 KB
      11  host  live.update 0.2 ms 77 KB
      15  host  live.update 0.1 ms 78 KB
      15  host  slice.fetch 85.9 ms n=1669
      15  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 70.8 ms 2616 KB
      35  page  first paint of the screen
     101  host  slice.encode 3.4 ms n=1669 2134 KB
     104  host  ingest 28.4 ms n=7 busy 22 ms
     104  host  slice.hydrate 28.4 ms n=1669
     105  host  step.p1 0.0 ms
     105  host  step.p1 3.5 ms
     109  host  step.p1 3.2 ms
     113  host  step.p1 0.0 ms
     113  host  step.p1 3.3 ms
     117  host  step.p1 3.3 ms
     122  host  step.p1 0.0 ms
     122  host  step.p1 3.3 ms
     126  host  step.p1 3.4 ms
     131  host  step.p1 0.0 ms
     131  host  step.p1 1.8 ms
     136  host  live.read 0.0 ms
     443  host  flush 67.1 ms n=1669
     444  host  step.p2 3.2 ms
     447  host  step.p2 3.3 ms
     451  host  step.p2 3.0 ms
     454  host  step.p2 3.0 ms
     457  host  step.p2 3.1 ms
     460  host  step.p2 3.0 ms
     463  host  step.p2 3.0 ms
     466  host  step.p2 3.0 ms
     469  host  step.p2 3.0 ms
     472  host  step.p2 3.0 ms
     475  host  step.p2 3.0 ms
     478  host  step.p2 3.0 ms
     481  host  step.p2 2.5 ms
     484  host  step.p2 0.0 ms
     484  host  step.p2 2.6 ms
     486  host  step.p2 0.0 ms
     486  host  step.p2 0.4 ms
     487  host  step.p2 0.2 ms
     487  host  step.p2 0.3 ms
     487  host  step.p2 0.7 ms
     488  host  step.p2 0.9 ms
```

server-cold switch to Cloud Platform, 5,000 issues:

```text
       5  host  live.update 0.7 ms 78 KB
      12  host  slice.awaitRemote 23.3 ms
      14  host  live.update 0.4 ms 78 KB
      22  host  live.update 0.3 ms 77 KB
      29  host  live.update 0.3 ms 78 KB
      35  host  live.update 0.4 ms 78 KB
      35  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 64.6 ms 2611 KB
      35  host  slice.fetch 81.2 ms n=1667
      49  page  first paint of the screen
     117  host  slice.encode 3.4 ms n=1667 2130 KB
     120  host  ingest 30.2 ms n=7 busy 22 ms
     120  host  slice.hydrate 30.2 ms n=1667
     122  host  step.p1 0.1 ms
     122  host  step.p1 3.2 ms
     126  host  step.p1 3.1 ms
     130  host  step.p1 0.1 ms
     130  host  step.p1 3.3 ms
     135  host  step.p1 3.3 ms
     139  host  step.p1 0.1 ms
     139  host  step.p1 3.3 ms
     144  host  step.p1 3.5 ms
     149  host  step.p1 0.0 ms
     149  host  step.p1 1.8 ms
     153  host  live.read 0.1 ms
     461  host  step.p2 3.1 ms
     461  host  flush 34.2 ms n=1667
     465  host  step.p2 3.0 ms
     468  host  step.p2 3.0 ms
     471  host  step.p2 3.0 ms
     474  host  step.p2 3.0 ms
     477  host  step.p2 3.0 ms
     480  host  step.p2 3.0 ms
     484  host  step.p2 2.1 ms
     487  host  step.p2 0.1 ms
     487  host  step.p2 2.8 ms
     489  host  step.p2 0.1 ms
     490  host  step.p2 0.3 ms
     490  host  step.p2 0.2 ms
     490  host  step.p2 0.3 ms
     490  host  step.p2 0.8 ms
     491  host  step.p2 0.9 ms
```

second load (OPFS replica), 5,000 issues:

```text
       1  page  html received
      54  page  DOMContentLoaded (main bundle ran)
      64  worker started
      69  worker fetch src-Bh6c2Trn.js 1.1 ms 50 KB
      71  worker fetch syncbase_wasm_bg-CtV_olXG.wasm 10.9 ms 2817 KB
      83  host  open.dirs 0.6 ms
      83  host  open 8.4 ms n=0
      83  host  open.restore 6.9 ms n=8
      92  worker fetch delta?lastSeq=16084&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
      94  host  live.subscribe 0.9 ms
      95  host  live.update 7.0 ms 1 KB
     103  host  live.subscribe 0.0 ms
     103  host  live.read 0.1 ms
     104  host  live.subscribe 0.0 ms
     104  host  live.subscribe 0.1 ms
     115  host  live.subscribe 0.5 ms
     115  host  live.subscribe 0.1 ms
     115  host  live.subscribe 0.0 ms
     115  host  live.subscribe 0.1 ms
     115  host  live.subscribe 0.0 ms
     115  host  live.subscribe 0.0 ms
     115  host  live.subscribe 0.0 ms
     115  host  live.subscribe 0.1 ms
     116  host  live.subscribe 0.0 ms
     116  host  live.subscribe 0.0 ms
     116  host  live.update 4.1 ms 78 KB
     120  host  live.update 9.3 ms 231 KB
     129  host  live.update 1.1 ms 77 KB
     392  host  flush 2.4 ms n=0
     457  page  first paint of the screen
```

first load (empty replica), 5,000 issues, 4x CPU:

```text
      26  page  html received
     164  page  DOMContentLoaded (main bundle ran)
     207  worker started
     214  worker fetch src-Bh6c2Trn.js 0.5 ms 50 KB
     215  worker fetch syncbase_wasm_bg-CtV_olXG.wasm 10.7 ms 2817 KB
     227  host  open.dirs 84.2 ms
     227  host  open 86.8 ms n=0
     311  host  open.restore 0.2 ms n=0
     314  host  bootstrap.fetch 2.7 ms n=10
     314  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2.2 ms 3 KB
     316  host  bootstrap.ingest 4.2 ms n=10
     323  host  live.read 0.3 ms
     324  host  live.update 1.1 ms 0 KB
     331  host  live.subscribe 0.7 ms
     332  host  live.update 4.7 ms 1 KB
     339  host  live.subscribe 0.1 ms
     341  host  live.subscribe 0.0 ms
     342  host  live.subscribe 0.0 ms
     384  host  live.subscribe 1.0 ms
     385  host  remote.answer 3.7 ms 0 KB
     385  worker fetch query 3.1 ms 2 KB
     385  host  live.subscribe 0.2 ms
     385  worker fetch query 9.2 ms 106 KB
     385  host  remote.answer 11.4 ms 77 KB
     386  host  live.subscribe 0.2 ms
     386  worker fetch query 15.7 ms 2 KB
     386  host  slice.subscribe 9.2 ms n=1
     386  host  remote.answer 16.0 ms 0 KB
     386  host  live.subscribe 0.1 ms
     386  worker fetch query 20.6 ms 105 KB
     386  worker fetch query 22.4 ms 2 KB
     386  host  live.subscribe 0.1 ms
     386  host  remote.answer 22.2 ms 77 KB
     386  host  remote.answer 22.9 ms 0 KB
     386  worker fetch query 27.9 ms 103 KB
     386  host  live.subscribe 0.0 ms
     386  host  live.subscribe 0.1 ms
     386  host  remote.answer 28.9 ms 75 KB
     386  worker fetch query 13.0 ms 2 KB
     386  worker fetch query 52.4 ms 104 KB
     386  host  live.subscribe 0.0 ms
     386  host  live.subscribe 0.1 ms
     386  host  remote.answer 13.1 ms 0 KB
     386  host  remote.answer 53.5 ms 76 KB
     386  worker fetch query 29.4 ms 2 KB
     386  host  live.subscribe 0.1 ms
     386  host  remote.answer 29.5 ms 0 KB
     386  host  remote.answer 36.4 ms 75 KB
     386  worker fetch query 35.0 ms 104 KB
     395  host  slice.awaitRemote 45.3 ms
     397  host  live.update 0.6 ms 78 KB
     408  host  live.update 0.4 ms 78 KB
     415  host  live.update 0.3 ms 76 KB
     423  host  live.update 0.3 ms 77 KB
     440  host  live.update 0.4 ms 77 KB
     440  host  slice.fetch 209.8 ms n=1673
     440  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 192.8 ms 2611 KB
     621  host  flush 10.2 ms n=10
     622  host  step.p2 2.5 ms
     624  host  step.p2 0.5 ms
     625  host  step.p2 2.0 ms
     627  host  step.p2 0.4 ms
     628  host  step.p2 0.3 ms
     628  host  step.p2 0.2 ms
     650  host  slice.encode 4.4 ms n=1673 2128 KB
     654  host  slice.hydrate 41.1 ms n=1673
     655  host  step.p1 0.2 ms
     655  host  ingest 41.0 ms n=10 busy 30 ms
     655  host  step.p1 3.1 ms
     659  host  step.p1 3.8 ms
     665  host  step.p1 3.4 ms
     669  host  step.p1 1.2 ms
     671  host  step.p1 0.0 ms
     671  host  step.p1 3.2 ms
     676  host  step.p1 3.1 ms
     680  host  step.p1 2.1 ms
     683  host  step.p1 0.1 ms
     683  host  step.p1 3.9 ms
     688  host  step.p1 3.7 ms
     693  host  step.p1 0.0 ms
     693  host  step.p1 2.1 ms
     700  host  live.read 0.1 ms
     718  page  first paint of the screen
     998  host  flush 36.1 ms n=1673
     998  host  step.p2 3.0 ms
    1001  host  step.p2 3.1 ms
    1004  host  step.p2 3.0 ms
    1007  host  step.p2 3.0 ms
    1010  host  step.p2 3.0 ms
    1013  host  step.p2 3.0 ms
    1016  host  step.p2 3.0 ms
    1019  host  step.p2 3.0 ms
    1022  host  step.p2 1.5 ms
    1024  host  step.p2 0.0 ms
    1024  host  step.p2 2.4 ms
    1026  host  step.p2 0.1 ms
    1026  host  step.p2 0.4 ms
    1027  host  step.p2 0.2 ms
    1027  host  step.p2 0.5 ms
    1028  host  step.p2 0.8 ms
    1028  host  step.p2 1.1 ms
```

server-cold switch to Product Design, 5,000 issues, 4x CPU:

```text
       2  host  live.subscribe 0.2 ms
       2  host  remote.answer 6.2 ms 76 KB
       2  worker fetch query 4.9 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 7.0 ms 0 KB
       3  worker fetch query 6.2 ms 2 KB
       3  worker fetch query 14.5 ms 105 KB
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.2 ms
       3  host  slice.subscribe 14.6 ms n=1
       3  host  remote.answer 15.6 ms 77 KB
       3  worker fetch query 15.8 ms 2 KB
       3  host  remote.answer 16.0 ms 0 KB
       3  worker fetch query 19.8 ms 105 KB
       3  worker fetch query 21.3 ms 2 KB
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.1 ms
       3  host  remote.answer 20.9 ms 77 KB
       3  host  remote.answer 21.4 ms 0 KB
       3  worker fetch query 10.4 ms 105 KB
       3  worker fetch query 25.5 ms 104 KB
       3  worker fetch query 27.4 ms 2 KB
       3  worker fetch query 29.4 ms 2 KB
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.0 ms
       3  host  live.subscribe 0.0 ms
       3  host  remote.answer 11.4 ms 77 KB
       3  host  remote.answer 26.5 ms 76 KB
       3  host  remote.answer 27.7 ms 0 KB
       3  host  remote.answer 29.5 ms 0 KB
       9  host  live.update 0.2 ms 78 KB
      14  host  live.update 0.3 ms 78 KB
      17  host  slice.awaitRemote 15.3 ms
      18  host  live.update 0.2 ms 78 KB
      24  host  live.update 0.3 ms 78 KB
      29  host  live.update 0.3 ms 77 KB
      32  host  slice.fetch 89.8 ms n=1669
      33  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 73.1 ms 2616 KB
     102  page  first paint of the screen
     122  host  slice.encode 3.7 ms n=1669 2134 KB
     126  host  ingest 30.0 ms n=7 busy 23 ms
     126  host  slice.hydrate 30.0 ms n=1669
     126  host  step.p1 0.0 ms
     126  host  step.p1 3.7 ms
     131  host  step.p1 3.5 ms
     136  host  step.p1 0.0 ms
     136  host  step.p1 3.4 ms
     140  host  step.p1 3.4 ms
     145  host  step.p1 0.0 ms
     145  host  step.p1 3.3 ms
     149  host  step.p1 3.4 ms
     154  host  step.p1 0.0 ms
     154  host  step.p1 2.0 ms
     159  host  live.read 0.0 ms
     457  host  flush 28.4 ms n=1669
     457  host  step.p2 3.0 ms
     460  host  step.p2 3.1 ms
     463  host  step.p2 3.0 ms
     466  host  step.p2 3.0 ms
     469  host  step.p2 3.0 ms
     473  host  step.p2 3.0 ms
     476  host  step.p2 2.6 ms
     478  host  step.p2 0.1 ms
     478  host  step.p2 2.0 ms
     480  host  step.p2 0.0 ms
     480  host  step.p2 0.2 ms
     481  host  step.p2 0.1 ms
     481  host  step.p2 0.4 ms
     481  host  step.p2 0.5 ms
     482  host  step.p2 0.7 ms
```

server-cold switch to Cloud Platform, 5,000 issues, 4x CPU:

```text
       0  host  live.subscribe 0.3 ms
       1  worker fetch query 5.3 ms 106 KB
       1  host  remote.answer 6.4 ms 77 KB
       1  worker fetch query 6.7 ms 2 KB
       1  worker fetch query 11.2 ms 105 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 7.1 ms 0 KB
       1  host  slice.subscribe 11.2 ms n=1
       1  host  remote.answer 12.2 ms 77 KB
       1  host  live.subscribe 0.1 ms
       1  worker fetch query 12.5 ms 2 KB
       1  worker fetch query 17.6 ms 104 KB
       1  worker fetch query 19.9 ms 2 KB
       1  worker fetch query 33.0 ms 105 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 12.6 ms 0 KB
       1  host  remote.answer 18.7 ms 76 KB
       1  host  remote.answer 20.0 ms 0 KB
       1  host  remote.answer 34.0 ms 77 KB
       1  worker fetch query 21.5 ms 2 KB
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 21.5 ms 0 KB
       1  worker fetch query 26.1 ms 105 KB
       1  worker fetch query 27.6 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.0 ms
       1  host  remote.answer 28.3 ms 76 KB
       1  host  remote.answer 28.9 ms 0 KB
       7  host  live.update 0.3 ms 78 KB
      12  host  slice.awaitRemote 23.5 ms
      13  host  live.update 0.3 ms 78 KB
      20  host  live.update 0.3 ms 77 KB
      30  host  live.update 0.2 ms 78 KB
      35  host  live.update 0.2 ms 78 KB
      35  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 75.1 ms 2611 KB
      35  host  slice.fetch 93.6 ms n=1667
      73  page  first paint of the screen
     129  host  slice.encode 3.6 ms n=1667 2130 KB
     133  host  ingest 32.3 ms n=7 busy 23 ms
     133  host  slice.hydrate 32.3 ms n=1667
     135  host  step.p1 0.0 ms
     135  host  step.p1 3.6 ms
     140  host  step.p1 3.4 ms
     144  host  step.p1 0.0 ms
     144  host  step.p1 3.6 ms
     149  host  step.p1 3.5 ms
     153  host  step.p1 0.0 ms
     153  host  step.p1 3.5 ms
     158  host  step.p1 3.6 ms
     163  host  step.p1 0.0 ms
     163  host  step.p1 1.9 ms
     167  host  live.read 0.1 ms
     466  host  step.p2 3.0 ms
     466  host  flush 28.1 ms n=1667
     469  host  step.p2 3.0 ms
     472  host  step.p2 3.0 ms
     475  host  step.p2 3.0 ms
     478  host  step.p2 3.0 ms
     481  host  step.p2 3.0 ms
     484  host  step.p2 2.5 ms
     487  host  step.p2 0.1 ms
     487  host  step.p2 2.3 ms
     489  host  step.p2 0.0 ms
     489  host  step.p2 0.1 ms
     490  host  step.p2 0.1 ms
     490  host  step.p2 0.3 ms
     490  host  step.p2 0.6 ms
     491  host  step.p2 0.8 ms
```

second load (OPFS replica), 5,000 issues, 4x CPU:

```text
       1  page  html received
     121  page  DOMContentLoaded (main bundle ran)
     159  worker started
     165  worker fetch src-Bh6c2Trn.js 1.1 ms 50 KB
     167  worker fetch syncbase_wasm_bg-CtV_olXG.wasm 14.4 ms 2817 KB
     182  host  open.dirs 1.0 ms
     182  host  open 6.7 ms n=0
     183  host  open.restore 4.9 ms n=2
     189  worker fetch delta?lastSeq=34867&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.4 ms 0 KB
     198  host  live.subscribe 0.9 ms
     199  host  live.update 7.9 ms 1 KB
     207  host  live.read 0.1 ms
     211  host  live.subscribe 0.0 ms
     212  host  live.subscribe 0.0 ms
     213  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.6 ms
     254  host  live.subscribe 0.1 ms
     254  host  live.subscribe 0.0 ms
     254  host  live.subscribe 0.1 ms
     254  host  live.subscribe 0.0 ms
     254  host  live.subscribe 0.0 ms
     254  host  live.subscribe 0.0 ms
     254  host  live.subscribe 0.0 ms
     254  host  live.subscribe 0.0 ms
     254  host  live.subscribe 0.0 ms
     254  host  live.update 4.0 ms 78 KB
     258  host  live.update 4.1 ms 231 KB
     262  host  live.update 0.9 ms 77 KB
     494  host  flush 0.8 ms n=0
     573  page  first paint of the screen
```
