# Chrome benchmark: rfc0004-mem

examples/linear, production build (vite build, React production mode) served by its Bun server; headless Chrome (installed), desktop 1440x900; the 4x CPU column is a phone (390x844, touch, mobile emulation). Tree: `/Users/jake/checkouts/syncbase`. 10 samples per interaction per run; a cell is the median over runs with the range (min to max) in parentheses. Targets apply to the unthrottled rows.

| measurement | target | 50,000 issues (3 runs) | 50,000 issues, 4x CPU ("phone") (1 run) | 5,000 issues (3 runs) | 5,000 issues, 4x CPU ("phone") (1 run) |
| --- | --- | --- | --- | --- | --- |
| status change, row leaves a filtered list: click to paint p95 | < 33 ms | 38.0 (35.5 to 39.6) **fail** | 55.2 | 37.0 (36.8 to 42.0) **fail** | 53.9 |
| status change: optimistic paint (the new status in the click's frame) p95 | < 16 ms | 21.6 (20.7 to 22.0) **fail** | 39.0 | 23.4 (20.5 to 26.0) **fail** | 38.9 |
| team view switch, preloaded on hover: click to paint p95 | < 33 ms | 31.0 (27.9 to 31.3) pass | 35.2 | 24.6 (19.4 to 30.3) pass | 35.5 |
| team view switch, cold (tab cache dropped, rows in the host): click to paint p95 | < 33 ms | 32.7 (32.7 to 42.4) **fail** | 55.0 | 41.7 (33.9 to 44.5) **fail** | 52.7 |
| search keystroke: key to paint p95 | < 33 ms | 46.8 (39.5 to 48.8) **fail** | 46.5 | 37.1 (34.5 to 37.7) **fail** | 35.2 |
| title edit: key to paint p95 | < 16 ms | 9.2 (9.1 to 10.2) pass | 8.5 | 8.8 (8.4 to 9.2) pass | 8.7 |
| title edit: Event Timing entries over 16 ms | 0 | 0.00 (0.00 to 4.0) **fail** | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch of 1,000 rows + flush while scrolling: frames over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| server batch + flush while scrolling: longest main-thread task (trace) | reported | 6.2 (5.9 to 6.9) | 6.1 | 5.4 (3.9 to 6.2) | 5.2 |
| server batch + flush while scrolling: longest frame (LoAF, frames over 50 ms only) | reported | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| host update, 50-row view: main-thread script p95 (excl. React) | < 2 ms | 0.90 (0.80 to 0.90) pass | 1.8 | 0.90 (0.60 to 0.90) pass | 0.50 |
| host update, 50-row view: React render + commit p95 | reported | 3.9 (3.8 to 4.1) | 10.2 | 6.1 (5.5 to 6.3) | 5.9 |
| host update, 2,500-row virtualized view: main-thread script p95 (excl. React) | < 4 ms | 6.1 (5.9 to 6.2) **fail** | 25.4 | 1.9 (1.4 to 2.0) pass | 7.6 |
| host update, 2,500-row virtualized view: React render + commit p95 | reported | 4.1 (3.6 to 4.2) | 16.9 | 3.2 (3.0 to 3.2) | 14.0 |
| first load, empty replica: main-thread long tasks over 50 ms | 0 | 0.00 (0.00 to 0.00) pass | 1.0 | 0.00 (0.00 to 0.00) pass | 1.0 |
| first load: longest main-thread task (trace) | reported | 23.2 (22.1 to 25.4) | 91.8 | 22.3 (21.9 to 22.9) | 88.2 |
| first load: time to first screen | reported | 671 (565 to 677) | 787 | 591 (591 to 710) | 741 |
| first load: time until interactive | reported | 671 (565 to 677) | 787 | 591 (591 to 710) | 741 |
| second load (OPFS): time to first screen | reported | 477 (471 to 478) | 600 | 460 (456 to 467) | 595 |
| Suspense fallbacks rendered after the first screen | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| flicker: screens with an empty state, fallback or header without rows before the result, or a view in parts | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| page JS heap, list mounted (MB) | 50k within 30 MB of 5k | 25.7 (25.3 to 25.8) | 25.6 | 15.5 (15.5 to 15.5) | 15.6 |
| worker JS heap (MB) | reported | 2.3 (2.2 to 2.3) | 2.1 | 2.0 (2.0 to 2.0) | 1.9 |
| worker ArrayBuffer backing store (MB) | reported | 0.31 (0.31 to 0.31) | 0.31 | 0.31 (0.31 to 0.31) | 0.31 |
| worker WebAssembly memory, the engine (MB) | < 150 MB | 261 (254 to 265) **fail** | 259 | 37.4 (37.4 to 37.4) pass | 45.1 |
| screen changes during the hand-over to local results (first load and server-cold switches) | 0 | 0.00 (0.00 to 0.00) pass | 0.00 | 0.00 (0.00 to 0.00) pass | 0.00 |
| slice fetches during the cold switches | 0 | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| worker WebAssembly growth over the cold switches (MB) | 8 at most | 0.00 (0.00 to 0.00) | 0.00 | 0.00 (0.00 to 0.00) | 0.00 |
| server-cold view switch (the team's issues not local yet) | reported | 73.8 (67.7 to 86.1) | 115 | 47.6 (45.1 to 49.2) | 110 |

Page heap, 50,000 minus 5,000 issues: 10.2 MB (target at most 30 MB): pass.

Main thread at 5,000 vs 50,000 issues (medians over runs; RFC 0004 section 13 asks for the same numbers):

| measurement | 5,000 | 50,000 |
| --- | --- | --- |
| status change p95 (ms) | 37.0 | 38.0 |
| view switch, preloaded p95 (ms) | 24.6 | 31.0 |
| search keystroke p95 (ms) | 37.1 | 46.8 |
| title edit p95 (ms) | 8.8 | 9.2 |
| host update, 50-row view, script p95 (ms) | 0.90 | 0.90 |
| host update, 2,500-row view, script p95 (ms) | 1.9 | 6.1 |
| page JS heap (MB) | 15.5 | 25.7 |

Rows per update view: 50000:1: 50-row view 58 rows, 2,500-row view 2580 rows; 50000:4: 50-row view 58 rows, 2,500-row view 2580 rows; 5000:1: 50-row view 2 rows, 2,500-row view 503 rows; 5000:4: 50-row view 2 rows, 2,500-row view 533 rows

## Load attribution (first run of each column: the page's and the engine host's phases, ms from the load's start; `n` rows or subscriptions, `busy` the worker's own time in a stepped phase)

first load (empty replica), 50,000 issues:

```text
       3  page  html received
      62  page  DOMContentLoaded (main bundle ran)
      79  worker started
      88  worker fetch src-CFEYdydN.js 1.1 ms 49 KB
      91  worker fetch syncbase_wasm_bg-CZ05iwiG.wasm 11.8 ms 2820 KB
     104  host  open.dirs 91.5 ms
     104  host  open 98.3 ms n=0
     195  host  open.restore 0.8 ms n=0
     202  host  bootstrap.fetch 14.4 ms n=10
     203  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 13.6 ms 3 KB
     217  host  bootstrap.ingest 3.5 ms n=10
     226  host  live.read 0.3 ms
     226  host  live.update 1.1 ms 0 KB
     231  host  live.subscribe 0.8 ms
     231  host  live.update 4.8 ms 1 KB
     237  host  live.subscribe 0.0 ms
     238  host  live.subscribe 0.0 ms
     238  host  live.subscribe 0.1 ms
     251  host  live.subscribe 1.1 ms
     252  host  remote.answer 9.1 ms 0 KB
     252  worker fetch query 8.5 ms 2 KB
     252  host  live.subscribe 0.2 ms
     252  worker fetch query 24.2 ms 105 KB
     252  host  live.subscribe 0.2 ms
     252  host  remote.answer 26.6 ms 77 KB
     253  worker fetch query 35.3 ms 2 KB
     253  host  live.subscribe 0.2 ms
     253  host  slice.subscribe 24.2 ms n=1
     253  host  remote.answer 35.6 ms 0 KB
     253  worker fetch query 44.2 ms 105 KB
     253  host  remote.answer 46.1 ms 76 KB
     253  worker fetch query 49.9 ms 2 KB
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.1 ms
     253  host  remote.answer 50.2 ms 0 KB
     253  worker fetch query 31.1 ms 2 KB
     253  worker fetch query 59.6 ms 103 KB
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.2 ms
     253  host  remote.answer 31.4 ms 0 KB
     253  host  remote.answer 61.0 ms 74 KB
     253  worker fetch query 85.7 ms 104 KB
     253  host  remote.answer 87.1 ms 75 KB
     253  worker fetch query 64.3 ms 2 KB
     253  host  live.subscribe 0.0 ms
     253  host  live.subscribe 0.1 ms
     253  host  remote.answer 64.6 ms 0 KB
     253  worker fetch query 74.1 ms 104 KB
     253  host  remote.answer 75.6 ms 75 KB
     277  host  slice.awaitRemote 63.9 ms
     280  host  live.update 0.7 ms 78 KB
     299  host  live.update 0.3 ms 78 KB
     314  host  live.update 0.3 ms 76 KB
     329  host  live.update 0.4 ms 77 KB
     340  host  live.update 0.4 ms 77 KB
     341  host  slice.fetch 780.9 ms n=16673
     341  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 608.3 ms 25972 KB
     531  host  flush 7.7 ms n=10
     532  host  step.p2 2.1 ms
     534  host  step.p2 0.4 ms
     534  host  step.p2 0.3 ms
     535  host  step.p2 0.6 ms
     535  host  step.p2 0.2 ms
     536  host  step.p2 0.2 ms
     565  page  first paint of the screen
    1122  host  slice.encode 41.8 ms n=16673 21159 KB
    1164  host  slice.hydrate 449.3 ms n=16673
    1164  host  ingest 449.2 ms n=82 busy 251 ms
    1166  host  step.p1 0.2 ms
    1166  host  step.p1 3.1 ms
    1170  host  step.p1 3.8 ms
    1174  host  step.p1 3.2 ms
    1178  host  step.p1 1.1 ms
    1180  host  step.p1 0.1 ms
    1180  host  step.p1 3.0 ms
    1184  host  step.p1 3.9 ms
    1189  host  step.p1 1.1 ms
    1190  host  step.p1 0.0 ms
    1190  host  step.p1 3.5 ms
    1195  host  step.p1 3.5 ms
    1199  host  step.p1 0.0 ms
    1199  host  step.p1 3.8 ms
    1203  host  step.p1 3.6 ms
    1207  host  step.p1 0.1 ms
    1208  host  step.p1 3.6 ms
    1212  host  step.p1 3.5 ms
    1216  host  step.p1 0.0 ms
    1216  host  step.p1 3.6 ms
    1220  host  step.p1 3.6 ms
    1225  host  step.p1 0.0 ms
    1225  host  step.p1 3.6 ms
    1229  host  step.p1 3.5 ms
    1233  host  step.p1 0.1 ms
    1233  host  step.p1 3.8 ms
    1238  host  step.p1 3.7 ms
    1242  host  step.p1 0.0 ms
    1242  host  step.p1 3.7 ms
    1247  host  step.p1 3.0 ms
    1251  host  step.p1 0.9 ms
    1253  host  step.p1 0.1 ms
    1254  host  step.p1 3.2 ms
    1258  host  step.p1 3.6 ms
    1263  host  step.p1 0.9 ms
    1264  host  step.p1 0.0 ms
    1264  host  step.p1 3.6 ms
    1269  host  step.p1 3.5 ms
    1273  host  step.p1 0.1 ms
    1273  host  step.p1 3.6 ms
    1277  host  step.p1 3.7 ms
    1282  host  step.p1 0.0 ms
    1282  host  step.p1 3.7 ms
    1286  host  step.p1 3.7 ms
    1291  host  step.p1 0.0 ms
    1291  host  step.p1 3.5 ms
    1295  host  step.p1 3.6 ms
    1299  host  step.p1 0.1 ms
    1299  host  step.p1 3.1 ms
    1303  host  step.p1 3.6 ms
    1308  host  step.p1 1.0 ms
    1309  host  step.p1 0.1 ms
    1309  host  step.p1 3.5 ms
    1314  host  step.p1 3.7 ms
    1318  host  step.p1 0.0 ms
    1318  host  step.p1 3.6 ms
    1323  host  step.p1 3.7 ms
    1327  host  flush 325.9 ms n=8704
    1327  host  step.p1 0.1 ms
    1327  host  step.p2 3.0 ms
    1330  host  step.p1 3.6 ms
    1335  host  step.p2 3.0 ms
    1338  host  step.p1 3.7 ms
    1343  host  step.p2 3.0 ms
    1346  host  step.p1 0.1 ms
    1346  host  step.p2 3.0 ms
    1349  host  step.p1 3.8 ms
    1353  host  step.p2 3.0 ms
    1356  host  step.p1 3.7 ms
    1361  host  step.p2 3.0 ms
    1364  host  step.p1 0.0 ms
    1364  host  step.p2 3.0 ms
    1367  host  step.p1 3.8 ms
    1372  host  step.p2 3.0 ms
    1375  host  step.p1 3.0 ms
    1379  host  step.p2 3.0 ms
    1382  host  step.p1 1.2 ms
    1384  host  step.p2 3.1 ms
    1387  host  step.p1 0.0 ms
    1387  host  step.p2 3.0 ms
    1390  host  step.p1 3.0 ms
    1394  host  step.p2 3.0 ms
    1397  host  step.p1 3.2 ms
    1401  host  step.p2 3.0 ms
    1404  host  step.p1 2.3 ms
    1407  host  step.p2 3.0 ms
    1410  host  step.p1 0.1 ms
    1411  host  step.p2 3.0 ms
    1414  host  step.p1 3.1 ms
    1417  host  step.p2 3.0 ms
    1421  host  step.p1 3.0 ms
    1425  host  step.p2 3.0 ms
    1428  host  step.p1 2.0 ms
    1430  host  step.p2 3.0 ms
    1433  host  step.p1 0.1 ms
    1434  host  step.p2 3.1 ms
    1437  host  step.p1 3.4 ms
    1441  host  step.p2 3.0 ms
    1444  host  step.p1 3.1 ms
    1448  host  step.p2 3.0 ms
    1451  host  step.p1 1.1 ms
    1453  host  step.p2 3.0 ms
    1456  host  step.p1 0.1 ms
    1456  host  step.p2 3.0 ms
    1459  host  step.p1 3.1 ms
    1463  host  step.p2 3.1 ms
    1466  host  step.p1 3.1 ms
    1470  host  step.p2 3.0 ms
    1473  host  step.p1 2.1 ms
    1476  host  step.p2 3.0 ms
    1479  host  step.p1 0.0 ms
    1479  host  step.p2 2.3 ms
    1482  host  step.p1 3.3 ms
    1486  host  step.p2 2.1 ms
    1488  host  step.p1 3.5 ms
    1492  host  step.p2 0.0 ms
    1492  host  step.p1 1.0 ms
    1494  host  step.p2 0.0 ms
    1494  host  step.p1 0.1 ms
    1494  host  step.p2 0.0 ms
    1494  host  step.p1 3.9 ms
    1499  host  step.p2 0.0 ms
    1499  host  step.p1 3.0 ms
    1503  host  step.p2 3.0 ms
    1506  host  step.p1 0.9 ms
    1508  host  step.p2 2.9 ms
    1511  host  step.p1 0.1 ms
    1511  host  step.p2 0.0 ms
    1511  host  step.p1 3.8 ms
    1516  host  step.p2 0.0 ms
    1516  host  step.p1 3.1 ms
    1520  host  step.p2 3.0 ms
```

server-cold switch to Product Design, 50,000 issues:

```text
      -1  host  live.update 0.3 ms 78 KB
      -1  host  slice.awaitRemote 39.6 ms
      11  host  live.update 0.4 ms 78 KB
      27  host  live.update 0.3 ms 76 KB
      39  host  live.update 0.1 ms 78 KB
      39  host  slice.fetch 742.2 ms n=16669
      39  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 574.0 ms 25934 KB
      53  page  first paint of the screen
     781  host  slice.encode 38.0 ms n=16669 21122 KB
     819  host  ingest 397.6 ms n=74 busy 227 ms
     819  host  slice.hydrate 397.6 ms n=16669
     822  host  step.p1 0.1 ms
     822  host  step.p1 3.4 ms
     826  host  step.p1 3.2 ms
     830  host  step.p1 0.1 ms
     830  host  step.p1 3.2 ms
     834  host  step.p1 3.2 ms
     838  host  step.p1 0.1 ms
     838  host  step.p1 3.1 ms
     841  host  step.p1 3.1 ms
     845  host  step.p1 0.0 ms
     845  host  step.p1 3.3 ms
     849  host  step.p1 3.5 ms
     853  host  step.p1 0.0 ms
     853  host  step.p1 3.5 ms
     857  host  step.p1 3.4 ms
     861  host  step.p1 0.1 ms
     861  host  step.p1 3.3 ms
     865  host  step.p1 3.4 ms
     869  host  step.p1 0.0 ms
     869  host  step.p1 3.4 ms
     873  host  step.p1 3.3 ms
     877  host  step.p1 0.0 ms
     877  host  step.p1 3.5 ms
     881  host  step.p1 3.4 ms
     885  host  step.p1 0.0 ms
     885  host  step.p1 3.4 ms
     889  host  step.p1 3.2 ms
     893  host  step.p1 0.0 ms
     893  host  step.p1 3.2 ms
     897  host  step.p1 3.3 ms
     901  host  step.p1 0.0 ms
     901  host  step.p1 3.3 ms
     904  host  step.p1 3.2 ms
     908  host  step.p1 0.0 ms
     908  host  step.p1 3.3 ms
     912  host  step.p1 3.5 ms
     917  host  step.p1 0.0 ms
     917  host  step.p1 3.6 ms
     921  host  step.p1 3.4 ms
     925  host  step.p1 0.1 ms
     925  host  step.p1 3.4 ms
     929  host  step.p1 3.4 ms
     933  host  step.p1 0.0 ms
     933  host  step.p1 3.6 ms
     938  host  step.p1 3.2 ms
     942  host  step.p1 0.0 ms
     942  host  step.p1 3.3 ms
     946  host  step.p1 3.4 ms
     950  host  step.p1 0.0 ms
     950  host  step.p1 3.3 ms
     954  host  step.p1 3.4 ms
     958  host  step.p1 0.0 ms
     958  host  step.p1 3.4 ms
     963  host  step.p1 3.4 ms
     967  host  step.p1 0.0 ms
     967  host  step.p1 3.4 ms
     971  host  step.p1 3.4 ms
     975  host  step.p1 0.1 ms
     975  host  step.p1 3.4 ms
     979  host  step.p1 3.3 ms
     983  host  step.p1 0.0 ms
     983  host  step.p2 3.0 ms
     983  host  flush 295.9 ms n=10240
     986  host  step.p1 3.6 ms
     991  host  step.p2 3.0 ms
     994  host  step.p1 2.3 ms
     997  host  step.p2 3.0 ms
    1000  host  step.p1 0.0 ms
    1000  host  step.p2 3.0 ms
    1003  host  step.p1 3.2 ms
    1007  host  step.p2 3.0 ms
    1010  host  step.p1 3.2 ms
    1014  host  step.p2 3.0 ms
    1017  host  step.p1 0.0 ms
    1017  host  step.p2 3.0 ms
    1020  host  step.p1 3.2 ms
    1024  host  step.p2 3.0 ms
    1027  host  step.p1 3.1 ms
    1031  host  step.p2 3.0 ms
    1034  host  step.p1 0.0 ms
    1034  host  step.p2 3.0 ms
    1037  host  step.p1 3.3 ms
    1042  host  step.p2 3.0 ms
    1045  host  step.p1 3.0 ms
    1049  host  step.p2 3.0 ms
    1052  host  step.p1 0.9 ms
    1054  host  step.p2 3.0 ms
    1057  host  step.p1 0.0 ms
    1057  host  step.p2 3.0 ms
    1060  host  step.p1 3.6 ms
    1065  host  step.p2 3.0 ms
    1068  host  step.p1 3.0 ms
    1072  host  step.p2 3.0 ms
    1075  host  step.p1 1.0 ms
    1077  host  step.p2 3.0 ms
    1080  host  step.p1 0.0 ms
    1080  host  step.p2 3.0 ms
    1083  host  step.p1 3.4 ms
    1087  host  step.p2 3.0 ms
    1090  host  step.p1 3.2 ms
    1094  host  step.p2 3.0 ms
    1097  host  step.p1 1.1 ms
    1099  host  step.p2 3.0 ms
    1102  host  step.p1 0.2 ms
    1103  host  step.p2 3.0 ms
    1106  host  step.p1 3.8 ms
    1110  host  step.p2 3.0 ms
    1113  host  step.p1 3.2 ms
    1118  host  step.p2 3.0 ms
    1121  host  step.p1 1.1 ms
    1123  host  step.p2 3.0 ms
    1126  host  step.p1 0.0 ms
    1126  host  step.p2 3.0 ms
    1129  host  step.p1 3.2 ms
    1133  host  step.p2 3.0 ms
    1136  host  step.p1 3.1 ms
    1140  host  step.p2 3.0 ms
    1143  host  step.p1 2.2 ms
    1146  host  step.p2 2.2 ms
    1149  host  step.p1 0.1 ms
    1149  host  step.p2 1.6 ms
    1150  host  step.p1 3.5 ms
    1155  host  step.p2 0.1 ms
    1155  host  step.p1 3.8 ms
    1160  host  step.p2 0.0 ms
    1160  host  step.p1 0.0 ms
    1160  host  step.p2 0.1 ms
    1160  host  step.p1 3.0 ms
    1164  host  step.p2 0.0 ms
    1164  host  step.p1 3.0 ms
    1168  host  step.p2 3.0 ms
    1171  host  step.p1 1.9 ms
    1173  host  step.p2 3.0 ms
    1176  host  step.p1 0.0 ms
    1176  host  step.p2 0.2 ms
    1177  host  step.p1 3.0 ms
    1181  host  step.p2 0.1 ms
    1181  host  step.p1 3.9 ms
    1186  host  step.p2 0.0 ms
    1186  host  step.p1 1.1 ms
    1188  host  step.p2 3.0 ms
    1191  host  step.p1 0.0 ms
    1191  host  step.p2 3.0 ms
    1194  host  step.p1 3.8 ms
    1198  host  step.p2 0.6 ms
    1199  host  step.p1 3.0 ms
    1203  host  step.p2 0.1 ms
    1203  host  step.p1 1.0 ms
    1205  host  step.p2 0.1 ms
    1205  host  step.p1 0.0 ms
    1205  host  step.p2 3.0 ms
    1208  host  step.p1 3.4 ms
    1213  host  step.p2 3.0 ms
    1216  host  step.p1 0.4 ms
    1220  host  step.p2 3.0 ms
    1226  host  live.read 0.0 ms
    1226  host  step.p2 3.0 ms
    1229  host  step.p2 3.0 ms
    1232  host  step.p2 3.0 ms
    1235  host  step.p2 3.0 ms
    1238  host  step.p2 1.7 ms
    1240  host  step.p2 0.2 ms
    1240  host  step.p2 0.1 ms
    1240  host  step.p2 2.2 ms
    1242  host  step.p2 0.0 ms
    1242  host  step.p2 0.7 ms
    1243  host  step.p2 0.8 ms
    1244  host  step.p2 0.1 ms
    1244  host  step.p2 0.2 ms
    1244  host  step.p2 0.2 ms
    1244  host  step.p2 3.7 ms
    1248  host  step.p2 3.1 ms
    1251  host  step.p2 0.4 ms
    1251  host  step.p2 0.3 ms
    1252  host  step.p2 0.3 ms
    1252  host  step.p2 0.4 ms
    1253  host  step.p2 0.7 ms
    1253  host  step.p2 0.8 ms
    1254  host  step.p2 0.8 ms
    1255  host  step.p2 0.9 ms
    1256  host  step.p2 0.9 ms
    1257  host  step.p2 1.0 ms
    1258  host  step.p2 0.9 ms
    1259  host  step.p2 0.9 ms
    1259  host  step.p2 1.0 ms
    1260  host  step.p2 0.8 ms
    1261  host  step.p2 1.1 ms
    1262  host  step.p2 1.4 ms
    1264  host  step.p2 0.6 ms
```

server-cold switch to Cloud Platform, 50,000 issues:

```text
      12  host  live.update 0.5 ms 78 KB
      23  host  slice.awaitRemote 43.3 ms
      25  host  live.update 0.4 ms 78 KB
      38  host  live.update 0.4 ms 77 KB
      55  host  live.update 0.4 ms 78 KB
      66  host  live.update 0.3 ms 78 KB
      67  host  slice.fetch 731.4 ms n=16667
      67  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 571.7 ms 26048 KB
      74  page  first paint of the screen
     798  host  slice.encode 33.2 ms n=16667 21236 KB
     831  host  ingest 398.4 ms n=70 busy 229 ms
     831  host  slice.hydrate 398.4 ms n=16667
     835  host  step.p1 0.0 ms
     835  host  step.p1 3.3 ms
     839  host  step.p1 3.2 ms
     843  host  step.p1 0.0 ms
     843  host  step.p1 3.3 ms
     846  host  step.p1 3.3 ms
     850  host  step.p1 0.0 ms
     850  host  step.p1 3.3 ms
     854  host  step.p1 3.3 ms
     858  host  step.p1 0.0 ms
     858  host  step.p1 3.3 ms
     862  host  step.p1 3.4 ms
     866  host  step.p1 0.0 ms
     866  host  step.p1 3.3 ms
     870  host  step.p1 3.4 ms
     874  host  step.p1 0.0 ms
     874  host  step.p1 3.3 ms
     878  host  step.p1 3.4 ms
     882  host  step.p1 0.0 ms
     882  host  step.p1 3.5 ms
     886  host  step.p1 3.5 ms
     890  host  step.p1 0.0 ms
     890  host  step.p1 3.7 ms
     895  host  step.p1 3.5 ms
     899  host  step.p1 0.0 ms
     899  host  step.p1 3.5 ms
     903  host  step.p1 3.4 ms
     907  host  step.p1 0.0 ms
     907  host  step.p1 3.2 ms
     912  host  step.p1 3.2 ms
     916  host  step.p1 0.0 ms
     916  host  step.p1 3.4 ms
     920  host  step.p1 3.3 ms
     924  host  step.p1 0.0 ms
     924  host  step.p1 3.4 ms
     928  host  step.p1 3.4 ms
     932  host  step.p1 0.0 ms
     932  host  step.p1 3.5 ms
     936  host  step.p1 3.5 ms
     940  host  step.p1 0.1 ms
     940  host  step.p1 3.4 ms
     944  host  step.p1 3.3 ms
     949  host  step.p1 0.0 ms
     949  host  step.p1 3.7 ms
     953  host  step.p1 3.3 ms
     957  host  step.p1 0.0 ms
     957  host  step.p1 3.4 ms
     961  host  step.p1 3.4 ms
     965  host  step.p1 0.0 ms
     965  host  step.p1 3.4 ms
     970  host  step.p1 3.4 ms
     974  host  step.p1 0.0 ms
     974  host  step.p1 3.5 ms
     978  host  step.p1 3.5 ms
     982  host  step.p1 0.0 ms
     982  host  step.p1 3.3 ms
     987  host  step.p1 3.3 ms
     991  host  step.p1 0.1 ms
     991  host  step.p1 3.4 ms
     995  host  step.p1 3.4 ms
     999  host  step.p1 0.0 ms
     999  host  flush 303.7 ms n=10240
     999  host  step.p2 3.0 ms
    1002  host  step.p1 3.2 ms
    1006  host  step.p2 3.0 ms
    1009  host  step.p1 3.2 ms
    1014  host  step.p2 3.0 ms
    1017  host  step.p1 0.0 ms
    1017  host  step.p2 3.0 ms
    1020  host  step.p1 3.3 ms
    1024  host  step.p2 3.0 ms
    1027  host  step.p1 3.3 ms
    1032  host  step.p2 3.0 ms
    1035  host  step.p1 0.1 ms
    1035  host  step.p2 3.0 ms
    1038  host  step.p1 3.4 ms
    1042  host  step.p2 3.0 ms
    1045  host  step.p1 3.4 ms
    1051  host  step.p2 3.0 ms
    1055  host  step.p1 0.0 ms
    1056  host  step.p2 3.0 ms
    1059  host  step.p1 3.6 ms
    1064  host  step.p2 3.0 ms
    1067  host  step.p1 3.5 ms
    1071  host  step.p2 3.0 ms
    1074  host  step.p1 0.0 ms
    1074  host  step.p2 3.0 ms
    1077  host  step.p1 3.5 ms
    1082  host  step.p2 3.0 ms
    1085  host  step.p1 3.5 ms
    1089  host  step.p2 3.0 ms
    1092  host  step.p1 0.0 ms
    1092  host  step.p2 3.0 ms
    1095  host  step.p1 3.6 ms
    1100  host  step.p2 3.0 ms
    1103  host  step.p1 3.6 ms
    1108  host  step.p2 3.0 ms
    1111  host  step.p1 0.0 ms
    1111  host  step.p2 3.0 ms
    1114  host  step.p1 3.6 ms
    1119  host  step.p2 3.0 ms
    1122  host  step.p1 3.5 ms
    1126  host  step.p2 3.0 ms
    1129  host  step.p1 0.0 ms
    1129  host  step.p2 3.0 ms
    1132  host  step.p1 3.8 ms
    1137  host  step.p2 3.0 ms
    1140  host  step.p1 3.6 ms
    1145  host  step.p2 3.0 ms
    1148  host  step.p1 0.1 ms
    1148  host  step.p2 3.0 ms
    1151  host  step.p1 3.8 ms
    1156  host  step.p2 3.0 ms
    1159  host  step.p1 3.3 ms
    1163  host  step.p2 3.0 ms
    1166  host  step.p1 1.0 ms
    1169  host  step.p2 3.0 ms
    1172  host  step.p1 0.0 ms
    1172  host  step.p2 2.5 ms
    1174  host  step.p1 3.5 ms
    1179  host  step.p2 1.7 ms
    1181  host  step.p1 3.6 ms
    1185  host  step.p2 0.1 ms
    1185  host  step.p1 0.9 ms
    1187  host  step.p2 0.0 ms
    1187  host  step.p1 0.2 ms
    1187  host  step.p2 0.0 ms
    1187  host  step.p1 3.8 ms
    1192  host  step.p2 0.0 ms
    1192  host  step.p1 3.3 ms
    1196  host  step.p2 3.0 ms
    1199  host  step.p1 1.0 ms
    1201  host  step.p2 3.0 ms
    1204  host  step.p1 0.0 ms
    1204  host  step.p2 0.4 ms
    1205  host  step.p1 3.2 ms
    1209  host  step.p2 0.1 ms
    1209  host  step.p1 3.1 ms
    1213  host  step.p2 0.0 ms
    1213  host  step.p1 2.2 ms
    1216  host  step.p2 3.0 ms
    1219  host  step.p1 0.0 ms
    1219  host  step.p2 3.0 ms
    1222  host  step.p1 3.9 ms
    1227  host  step.p2 0.8 ms
    1228  host  step.p1 0.5 ms
    1233  host  step.p2 0.1 ms
    1236  host  live.read 0.1 ms
    1236  host  step.p2 0.1 ms
    1237  host  step.p2 3.0 ms
    1240  host  step.p2 3.0 ms
    1243  host  step.p2 3.0 ms
    1246  host  step.p2 3.0 ms
    1249  host  step.p2 3.0 ms
    1252  host  step.p2 3.0 ms
    1255  host  step.p2 3.0 ms
    1258  host  step.p2 3.0 ms
    1261  host  step.p2 0.3 ms
    1261  host  step.p2 0.1 ms
    1261  host  step.p2 0.1 ms
    1261  host  step.p2 2.3 ms
    1263  host  step.p2 0.1 ms
    1263  host  step.p2 0.8 ms
    1264  host  step.p2 0.7 ms
    1265  host  step.p2 0.0 ms
    1265  host  step.p2 0.3 ms
    1265  host  step.p2 0.1 ms
    1265  host  step.p2 4.2 ms
    1270  host  step.p2 2.8 ms
    1273  host  step.p2 0.4 ms
    1273  host  step.p2 0.3 ms
    1273  host  step.p2 0.4 ms
    1274  host  step.p2 0.4 ms
    1274  host  step.p2 0.7 ms
    1275  host  step.p2 0.8 ms
    1276  host  step.p2 0.8 ms
    1276  host  step.p2 0.8 ms
    1277  host  step.p2 0.9 ms
    1278  host  step.p2 0.9 ms
    1279  host  step.p2 0.9 ms
    1280  host  step.p2 0.9 ms
    1281  host  step.p2 0.9 ms
    1282  host  step.p2 0.9 ms
    1283  host  step.p2 1.1 ms
    1284  host  step.p2 1.4 ms
    1285  host  step.p2 0.6 ms
    1540  host  flush 120.9 ms n=6427
    1540  host  step.p2 3.4 ms
```

second load (OPFS replica), 50,000 issues:

```text
       2  page  html received
      53  page  DOMContentLoaded (main bundle ran)
      63  worker started
      69  worker fetch src-CFEYdydN.js 0.3 ms 49 KB
      70  worker fetch syncbase_wasm_bg-CZ05iwiG.wasm 12.9 ms 2820 KB
      84  host  open.dirs 0.7 ms
      84  host  open 15.9 ms n=0
      84  host  open.restore 13.3 ms n=2
     100  worker fetch delta?lastSeq=127414&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.7 ms 0 KB
     102  host  live.subscribe 0.8 ms
     103  host  live.update 8.5 ms 1 KB
     113  host  live.subscribe 0.1 ms
     113  host  live.read 0.1 ms
     113  host  live.subscribe 0.0 ms
     113  host  live.subscribe 0.0 ms
     124  host  live.subscribe 0.6 ms
     125  host  live.subscribe 0.1 ms
     125  host  live.subscribe 0.1 ms
     125  host  live.subscribe 0.0 ms
     125  host  live.subscribe 0.0 ms
     125  host  live.subscribe 0.0 ms
     125  host  live.subscribe 0.0 ms
     125  host  live.subscribe 0.0 ms
     125  host  live.subscribe 0.0 ms
     125  host  live.subscribe 0.1 ms
     125  host  live.update 6.4 ms 78 KB
     131  host  live.update 6.4 ms 154 KB
     138  host  live.update 4.1 ms 77 KB
     142  host  live.update 4.0 ms 77 KB
     403  host  flush 2.5 ms n=0
     471  page  first paint of the screen
```

first load (empty replica), 50,000 issues, 4x CPU:

```text
      30  page  html received
     249  page  DOMContentLoaded (main bundle ran)
     288  worker started
     294  worker fetch src-CFEYdydN.js 1.0 ms 49 KB
     296  worker fetch syncbase_wasm_bg-CZ05iwiG.wasm 13.5 ms 2820 KB
     311  host  open.dirs 79.4 ms
     311  host  open 82.0 ms n=0
     390  host  open.restore 0.2 ms n=0
     393  host  bootstrap.fetch 3.8 ms n=10
     393  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 3.5 ms 3 KB
     397  host  bootstrap.ingest 3.2 ms n=10
     402  host  live.read 0.2 ms
     403  host  live.update 1.2 ms 0 KB
     410  host  live.subscribe 0.7 ms
     411  host  live.update 5.0 ms 1 KB
     418  host  live.subscribe 0.0 ms
     420  host  live.subscribe 0.1 ms
     421  host  live.subscribe 0.0 ms
     463  host  live.subscribe 1.0 ms
     464  host  remote.answer 5.2 ms 0 KB
     464  worker fetch query 4.8 ms 2 KB
     464  host  live.subscribe 0.1 ms
     464  worker fetch query 21.1 ms 105 KB
     464  host  live.subscribe 0.2 ms
     464  host  remote.answer 23.2 ms 76 KB
     465  host  slice.subscribe 21.3 ms n=1
     465  worker fetch query 30.0 ms 2 KB
     465  host  live.subscribe 0.1 ms
     465  host  remote.answer 30.2 ms 0 KB
     465  worker fetch query 39.8 ms 105 KB
     465  host  live.subscribe 0.1 ms
     465  host  remote.answer 41.4 ms 76 KB
     465  worker fetch query 44.4 ms 2 KB
     465  host  live.subscribe 0.2 ms
     465  host  remote.answer 44.5 ms 0 KB
     465  host  remote.answer 58.3 ms 74 KB
     465  worker fetch query 57.0 ms 103 KB
     465  worker fetch query 26.3 ms 2 KB
     465  worker fetch query 136.3 ms 104 KB
     465  host  live.subscribe 0.0 ms
     465  host  live.subscribe 0.0 ms
     465  host  live.subscribe 0.1 ms
     465  host  remote.answer 26.5 ms 0 KB
     465  host  remote.answer 61.1 ms 0 KB
     465  host  remote.answer 137.5 ms 76 KB
     465  worker fetch query 60.9 ms 2 KB
     465  worker fetch query 72.7 ms 104 KB
     465  host  live.subscribe 0.1 ms
     465  host  remote.answer 74.1 ms 75 KB
     486  host  slice.awaitRemote 117.4 ms
     488  host  live.update 0.7 ms 78 KB
     506  host  live.update 0.4 ms 78 KB
     523  host  live.update 0.4 ms 76 KB
     539  host  live.update 0.5 ms 77 KB
     603  host  live.update 0.4 ms 77 KB
     603  host  slice.fetch 2922.1 ms n=16673
     603  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 2762.6 ms 25977 KB
     701  host  flush 7.8 ms n=10
     702  host  step.p2 2.2 ms
     704  host  step.p2 0.4 ms
     704  host  step.p2 0.3 ms
     705  host  step.p2 0.5 ms
     705  host  step.p2 0.4 ms
     706  host  step.p2 0.3 ms
     787  page  first paint of the screen
    3526  host  slice.encode 40.0 ms n=16673 21164 KB
    3566  host  ingest 451.9 ms n=79 busy 253 ms
    3566  host  slice.hydrate 451.9 ms n=16673
    3568  host  step.p1 0.2 ms
    3568  host  step.p1 3.1 ms
    3572  host  step.p1 3.7 ms
    3576  host  step.p1 3.2 ms
    3580  host  step.p1 1.1 ms
    3582  host  step.p1 0.0 ms
    3582  host  step.p1 3.0 ms
    3585  host  step.p1 3.3 ms
    3589  host  step.p1 2.0 ms
    3592  host  step.p1 0.0 ms
    3592  host  step.p1 3.6 ms
    3596  host  step.p1 3.4 ms
    3600  host  step.p1 0.1 ms
    3600  host  step.p1 3.8 ms
    3605  host  step.p1 3.8 ms
    3609  host  step.p1 0.0 ms
    3609  host  step.p1 3.6 ms
    3614  host  step.p1 3.6 ms
    3618  host  step.p1 0.1 ms
    3618  host  step.p1 3.5 ms
    3622  host  step.p1 3.7 ms
    3626  host  step.p1 0.0 ms
    3626  host  step.p1 3.5 ms
    3630  host  step.p1 3.7 ms
    3635  host  step.p1 0.0 ms
    3635  host  step.p1 3.8 ms
    3639  host  step.p1 3.6 ms
    3644  host  step.p1 0.0 ms
    3644  host  step.p1 3.6 ms
    3648  host  step.p1 3.7 ms
    3660  host  step.p1 0.1 ms
    3661  host  step.p1 3.7 ms
    3665  host  step.p1 3.6 ms
    3669  host  step.p1 0.0 ms
    3669  host  step.p1 3.7 ms
    3674  host  step.p1 3.5 ms
    3678  host  step.p1 0.1 ms
    3678  host  step.p1 3.6 ms
    3683  host  step.p1 3.6 ms
    3687  host  step.p1 0.0 ms
    3687  host  step.p1 3.6 ms
    3691  host  step.p1 3.7 ms
    3696  host  step.p1 0.1 ms
    3696  host  step.p1 3.6 ms
    3700  host  step.p1 3.7 ms
    3704  host  step.p1 0.0 ms
    3705  host  step.p1 3.0 ms
    3708  host  step.p1 3.7 ms
    3713  host  step.p1 0.9 ms
    3714  host  step.p1 0.1 ms
    3715  host  step.p1 3.5 ms
    3719  host  step.p1 3.7 ms
    3723  host  step.p1 0.0 ms
    3723  host  step.p1 3.8 ms
    3728  host  step.p1 3.8 ms
    3732  host  step.p1 0.2 ms
    3733  host  step.p1 3.6 ms
    3737  host  step.p1 3.9 ms
    3742  host  flush 327.5 ms n=9216
    3742  host  step.p1 0.0 ms
    3742  host  step.p2 3.0 ms
    3745  host  step.p1 3.6 ms
    3750  host  step.p2 3.0 ms
    3753  host  step.p1 3.7 ms
    3757  host  step.p2 3.0 ms
    3760  host  step.p1 0.1 ms
    3760  host  step.p2 3.0 ms
    3763  host  step.p1 3.8 ms
    3768  host  step.p2 3.0 ms
    3771  host  step.p1 3.8 ms
    3776  host  step.p2 3.0 ms
    3779  host  step.p1 0.2 ms
    3779  host  step.p2 3.0 ms
    3782  host  step.p1 3.0 ms
    3786  host  step.p2 3.0 ms
```

server-cold switch to Product Design, 50,000 issues, 4x CPU:

```text
       2  host  live.subscribe 0.2 ms
       2  worker fetch query 11.2 ms 104 KB
       2  host  remote.answer 12.3 ms 76 KB
       2  worker fetch query 14.6 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.2 ms
       2  host  remote.answer 14.8 ms 0 KB
       2  worker fetch query 34.6 ms 105 KB
       2  host  slice.subscribe 34.6 ms n=1
       2  host  remote.answer 35.6 ms 76 KB
       2  worker fetch query 38.5 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 38.7 ms 0 KB
       2  worker fetch query 26.3 ms 104 KB
       2  worker fetch query 47.7 ms 104 KB
       2  worker fetch query 51.9 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 27.4 ms 76 KB
       2  host  remote.answer 49.4 ms 76 KB
       2  host  remote.answer 52.1 ms 0 KB
       2  worker fetch query 70.5 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 70.6 ms 0 KB
       2  worker fetch query 62.3 ms 103 KB
       2  worker fetch query 66.4 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 63.3 ms 75 KB
       2  host  remote.answer 66.5 ms 0 KB
      15  host  live.update 0.4 ms 77 KB
      30  host  live.update 0.3 ms 78 KB
      37  host  slice.awaitRemote 36.4 ms
      38  host  live.update 0.4 ms 78 KB
      52  host  live.update 0.3 ms 78 KB
      66  host  live.update 0.2 ms 76 KB
      73  host  slice.fetch 766.6 ms n=16669
      73  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 598.5 ms 25934 KB
     103  page  first paint of the screen
     840  host  slice.encode 34.4 ms n=16669 21122 KB
     874  host  ingest 397.2 ms n=71 busy 231 ms
     874  host  slice.hydrate 397.2 ms n=16669
     877  host  step.p1 0.1 ms
     877  host  step.p1 3.4 ms
     881  host  step.p1 3.2 ms
     885  host  step.p1 0.0 ms
     885  host  step.p1 3.4 ms
     889  host  step.p1 3.1 ms
     894  host  step.p1 0.0 ms
     895  host  step.p1 3.4 ms
     899  host  step.p1 3.3 ms
     903  host  step.p1 0.0 ms
     903  host  step.p1 3.2 ms
     907  host  step.p1 3.5 ms
     911  host  step.p1 0.0 ms
     911  host  step.p1 3.3 ms
     915  host  step.p1 3.2 ms
     918  host  step.p1 0.0 ms
     918  host  step.p1 3.4 ms
     922  host  step.p1 3.4 ms
     926  host  step.p1 0.1 ms
     926  host  step.p1 3.3 ms
     930  host  step.p1 3.2 ms
     934  host  step.p1 0.0 ms
     934  host  step.p1 3.6 ms
     938  host  step.p1 3.3 ms
     942  host  step.p1 0.0 ms
     942  host  step.p1 3.5 ms
     946  host  step.p1 3.4 ms
     950  host  step.p1 0.0 ms
     950  host  step.p1 3.3 ms
     954  host  step.p1 3.4 ms
     959  host  step.p1 0.0 ms
     959  host  step.p1 3.5 ms
     963  host  step.p1 3.3 ms
     967  host  step.p1 0.0 ms
     967  host  step.p1 3.3 ms
     971  host  step.p1 3.3 ms
     975  host  step.p1 0.0 ms
     975  host  step.p1 3.4 ms
     979  host  step.p1 3.3 ms
     983  host  step.p1 0.0 ms
     983  host  step.p1 3.4 ms
     987  host  step.p1 3.4 ms
     991  host  step.p1 0.0 ms
     991  host  step.p1 3.0 ms
     995  host  step.p1 3.4 ms
     999  host  step.p1 0.8 ms
    1000  host  step.p1 0.1 ms
    1001  host  step.p1 3.3 ms
    1005  host  step.p1 3.4 ms
    1009  host  step.p1 0.0 ms
    1009  host  step.p1 3.6 ms
    1013  host  step.p1 3.5 ms
    1017  host  step.p1 0.0 ms
    1017  host  step.p1 3.5 ms
    1022  host  step.p1 3.5 ms
    1026  host  step.p1 0.0 ms
    1026  host  step.p1 3.4 ms
    1030  host  step.p1 3.5 ms
    1034  host  step.p1 0.0 ms
    1034  host  step.p1 3.5 ms
    1039  host  flush 308.7 ms n=9984
    1039  host  step.p1 3.1 ms
    1043  host  step.p2 3.0 ms
    1046  host  step.p1 0.0 ms
    1046  host  step.p2 3.0 ms
    1049  host  step.p1 3.3 ms
    1053  host  step.p2 3.0 ms
    1056  host  step.p1 3.3 ms
    1060  host  step.p2 3.0 ms
    1063  host  step.p1 0.1 ms
    1063  host  step.p2 3.0 ms
    1066  host  step.p1 3.5 ms
    1071  host  step.p2 3.0 ms
    1074  host  step.p1 3.4 ms
    1078  host  step.p2 3.1 ms
    1081  host  step.p1 0.0 ms
    1081  host  step.p2 3.0 ms
    1084  host  step.p1 3.4 ms
    1089  host  step.p2 3.0 ms
    1092  host  step.p1 3.5 ms
    1096  host  step.p2 3.0 ms
    1099  host  step.p1 0.0 ms
    1099  host  step.p2 3.0 ms
    1102  host  step.p1 3.6 ms
    1107  host  step.p2 3.0 ms
    1110  host  step.p1 3.5 ms
    1114  host  step.p2 3.0 ms
    1117  host  step.p1 0.0 ms
    1117  host  step.p2 3.0 ms
    1120  host  step.p1 3.5 ms
    1125  host  step.p2 3.0 ms
    1128  host  step.p1 3.6 ms
    1133  host  step.p2 3.0 ms
    1136  host  step.p1 0.1 ms
    1136  host  step.p2 3.0 ms
    1139  host  step.p1 3.7 ms
    1143  host  step.p2 3.0 ms
    1146  host  step.p1 3.6 ms
    1151  host  step.p2 3.0 ms
    1154  host  step.p1 0.0 ms
    1154  host  step.p2 3.0 ms
    1157  host  step.p1 3.6 ms
    1162  host  step.p2 3.0 ms
    1165  host  step.p1 3.8 ms
    1169  host  step.p2 3.0 ms
    1172  host  step.p1 0.0 ms
    1172  host  step.p2 3.0 ms
    1175  host  step.p1 3.8 ms
    1180  host  step.p2 3.0 ms
    1183  host  step.p1 3.2 ms
    1188  host  step.p2 3.0 ms
    1191  host  step.p1 1.3 ms
    1193  host  step.p2 3.0 ms
    1196  host  step.p1 0.1 ms
    1196  host  step.p2 3.1 ms
    1199  host  step.p1 3.3 ms
    1204  host  step.p2 3.1 ms
    1207  host  step.p1 3.3 ms
    1211  host  step.p2 2.5 ms
    1214  host  step.p1 2.2 ms
    1217  host  step.p2 1.6 ms
    1219  host  step.p1 0.1 ms
    1219  host  step.p2 0.0 ms
    1219  host  step.p1 3.6 ms
    1223  host  step.p2 0.0 ms
    1223  host  step.p1 4.0 ms
    1228  host  step.p2 0.1 ms
    1228  host  step.p1 0.0 ms
    1228  host  step.p2 0.1 ms
    1229  host  step.p1 3.1 ms
    1233  host  step.p2 3.0 ms
    1236  host  step.p1 3.1 ms
    1240  host  step.p2 3.0 ms
    1243  host  step.p1 2.1 ms
    1246  host  step.p2 0.2 ms
    1246  host  step.p1 0.1 ms
    1246  host  step.p2 0.2 ms
    1246  host  step.p1 3.9 ms
    1251  host  step.p2 0.0 ms
    1251  host  step.p1 3.3 ms
    1256  host  step.p2 3.0 ms
    1259  host  step.p1 1.0 ms
    1261  host  step.p2 3.0 ms
    1264  host  step.p1 0.0 ms
    1264  host  step.p2 0.6 ms
    1264  host  step.p1 3.2 ms
    1269  host  step.p2 0.1 ms
    1269  host  step.p1 1.4 ms
    1275  host  step.p2 0.1 ms
    1277  host  live.read 0.0 ms
    1277  host  step.p2 3.0 ms
    1280  host  step.p2 3.0 ms
    1283  host  step.p2 3.0 ms
    1286  host  step.p2 3.0 ms
    1289  host  step.p2 3.0 ms
    1292  host  step.p2 3.0 ms
    1295  host  step.p2 3.0 ms
```

server-cold switch to Cloud Platform, 50,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.2 ms
       1  host  remote.answer 13.3 ms 77 KB
       2  worker fetch query 11.9 ms 105 KB
       2  worker fetch query 16.0 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 16.2 ms 0 KB
       2  host  slice.subscribe 25.9 ms n=1
       2  host  remote.answer 26.9 ms 76 KB
       2  worker fetch query 25.7 ms 105 KB
       2  host  live.subscribe 0.1 ms
       2  worker fetch query 29.5 ms 2 KB
       2  worker fetch query 40.7 ms 104 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 29.6 ms 0 KB
       2  host  remote.answer 41.8 ms 76 KB
       2  worker fetch query 44.6 ms 2 KB
       2  worker fetch query 48.6 ms 2 KB
       2  worker fetch query 76.5 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 44.7 ms 0 KB
       2  host  remote.answer 48.8 ms 0 KB
       2  host  remote.answer 77.6 ms 77 KB
       2  worker fetch query 60.6 ms 105 KB
       2  worker fetch query 64.5 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  remote.answer 61.6 ms 76 KB
       2  host  remote.answer 64.6 ms 0 KB
      15  host  live.update 0.3 ms 78 KB
      28  host  slice.awaitRemote 52.5 ms
      29  host  live.update 0.4 ms 78 KB
      44  host  live.update 0.4 ms 77 KB
      64  host  live.update 0.4 ms 78 KB
      80  host  live.update 0.4 ms 78 KB
      80  host  slice.fetch 993.2 ms n=16667
      80  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 833.1 ms 26048 KB
     115  page  first paint of the screen
    1073  host  slice.encode 34.6 ms n=16667 21236 KB
    1108  host  ingest 403.4 ms n=71 busy 234 ms
    1108  host  slice.hydrate 403.4 ms n=16667
    1112  host  step.p1 0.1 ms
    1112  host  step.p1 3.3 ms
    1116  host  step.p1 3.3 ms
    1120  host  step.p1 0.0 ms
    1120  host  step.p1 3.4 ms
    1124  host  step.p1 3.4 ms
    1128  host  step.p1 0.0 ms
    1128  host  step.p1 3.3 ms
    1132  host  step.p1 3.4 ms
    1136  host  step.p1 0.0 ms
    1136  host  step.p1 3.4 ms
    1140  host  step.p1 3.5 ms
    1144  host  step.p1 0.1 ms
    1144  host  step.p1 3.4 ms
    1148  host  step.p1 3.4 ms
    1152  host  step.p1 0.0 ms
    1152  host  step.p1 3.5 ms
    1156  host  step.p1 3.5 ms
    1160  host  step.p1 0.1 ms
    1160  host  step.p1 3.5 ms
    1164  host  step.p1 3.5 ms
    1168  host  step.p1 0.0 ms
    1168  host  step.p1 3.6 ms
    1173  host  step.p1 3.5 ms
    1177  host  step.p1 0.0 ms
    1177  host  step.p1 3.5 ms
    1181  host  step.p1 3.3 ms
    1185  host  step.p1 0.0 ms
    1185  host  step.p1 3.4 ms
    1189  host  step.p1 3.4 ms
    1193  host  step.p1 0.0 ms
    1193  host  step.p1 3.5 ms
    1197  host  step.p1 3.4 ms
    1202  host  step.p1 0.0 ms
    1202  host  step.p1 3.4 ms
    1206  host  step.p1 3.4 ms
    1210  host  step.p1 0.1 ms
    1210  host  step.p1 3.4 ms
    1214  host  step.p1 3.4 ms
    1218  host  step.p1 0.0 ms
    1218  host  step.p1 3.5 ms
    1223  host  step.p1 3.4 ms
    1227  host  step.p1 0.0 ms
    1227  host  step.p1 3.8 ms
    1232  host  step.p1 3.4 ms
    1236  host  step.p1 0.0 ms
    1236  host  step.p1 3.5 ms
    1240  host  step.p1 3.5 ms
    1244  host  step.p1 0.0 ms
    1244  host  step.p1 3.5 ms
    1249  host  step.p1 3.5 ms
    1253  host  step.p1 0.0 ms
    1253  host  step.p1 3.5 ms
    1257  host  step.p1 3.5 ms
    1262  host  step.p1 0.0 ms
    1262  host  step.p1 3.4 ms
    1266  host  step.p1 3.5 ms
    1270  host  step.p1 0.0 ms
    1270  host  step.p1 3.5 ms
    1275  host  step.p1 3.5 ms
    1279  host  step.p1 0.0 ms
    1279  host  step.p2 3.0 ms
    1279  host  flush 303.6 ms n=10240
    1282  host  step.p1 3.3 ms
    1286  host  step.p2 3.0 ms
    1289  host  step.p1 3.2 ms
    1293  host  step.p2 3.1 ms
    1296  host  step.p1 0.0 ms
    1296  host  step.p2 3.0 ms
    1299  host  step.p1 3.3 ms
    1304  host  step.p2 3.0 ms
    1307  host  step.p1 3.5 ms
    1311  host  step.p2 3.0 ms
    1314  host  step.p1 0.1 ms
    1314  host  step.p2 3.0 ms
    1317  host  step.p1 3.5 ms
    1322  host  step.p2 3.0 ms
    1325  host  step.p1 3.5 ms
    1329  host  step.p2 3.0 ms
    1332  host  step.p1 0.0 ms
    1332  host  step.p2 3.0 ms
    1335  host  step.p1 3.6 ms
    1340  host  step.p2 3.0 ms
    1343  host  step.p1 3.8 ms
    1348  host  step.p2 3.0 ms
    1351  host  step.p1 0.0 ms
    1351  host  step.p2 3.0 ms
    1354  host  step.p1 3.6 ms
    1359  host  step.p2 3.0 ms
    1362  host  step.p1 3.6 ms
    1366  host  step.p2 3.0 ms
    1369  host  step.p1 0.3 ms
    1370  host  step.p2 3.0 ms
    1373  host  step.p1 3.7 ms
    1378  host  step.p2 3.2 ms
    1381  host  step.p1 3.8 ms
    1386  host  step.p2 3.0 ms
    1389  host  step.p1 0.1 ms
    1389  host  step.p2 3.0 ms
    1392  host  step.p1 3.7 ms
    1397  host  step.p2 3.0 ms
    1400  host  step.p1 3.7 ms
    1405  host  step.p2 3.0 ms
    1408  host  step.p1 0.0 ms
    1408  host  step.p2 3.0 ms
    1411  host  step.p1 3.0 ms
    1415  host  step.p2 3.0 ms
    1418  host  step.p1 3.7 ms
    1422  host  step.p2 3.0 ms
    1425  host  step.p1 0.9 ms
    1427  host  step.p2 3.0 ms
    1430  host  step.p1 0.1 ms
    1431  host  step.p2 3.0 ms
    1434  host  step.p1 3.0 ms
    1438  host  step.p2 3.0 ms
    1441  host  step.p1 3.4 ms
    1445  host  step.p2 3.0 ms
    1448  host  step.p1 2.3 ms
    1452  host  step.p2 3.1 ms
    1455  host  step.p1 0.0 ms
    1455  host  step.p2 0.5 ms
    1455  host  step.p1 3.3 ms
    1460  host  step.p2 1.6 ms
    1461  host  step.p1 3.6 ms
    1466  host  step.p2 0.1 ms
    1466  host  step.p1 0.9 ms
    1468  host  step.p2 0.1 ms
    1468  host  step.p1 0.0 ms
    1468  host  step.p2 0.0 ms
    1468  host  step.p1 3.0 ms
    1472  host  step.p2 0.1 ms
    1472  host  step.p1 3.3 ms
    1477  host  step.p2 3.0 ms
    1480  host  step.p1 2.0 ms
    1483  host  step.p2 3.0 ms
    1486  host  step.p1 0.0 ms
    1486  host  step.p2 0.2 ms
    1486  host  step.p1 3.3 ms
    1490  host  step.p2 0.1 ms
    1490  host  step.p1 3.2 ms
    1495  host  step.p2 0.0 ms
    1495  host  step.p1 2.2 ms
    1498  host  step.p2 3.0 ms
    1501  host  step.p1 0.0 ms
    1501  host  step.p2 3.0 ms
    1504  host  step.p1 3.0 ms
    1508  host  step.p2 0.5 ms
    1509  host  step.p1 1.5 ms
    1515  host  step.p2 0.1 ms
    1518  host  live.read 0.0 ms
    1518  host  step.p2 0.1 ms
    1518  host  step.p2 3.0 ms
    1521  host  step.p2 3.0 ms
    1524  host  step.p2 3.0 ms
    1527  host  step.p2 3.0 ms
    1530  host  step.p2 3.0 ms
    1533  host  step.p2 3.0 ms
```

second load (OPFS replica), 50,000 issues, 4x CPU:

```text
       1  page  html received
     124  page  DOMContentLoaded (main bundle ran)
     164  worker started
     171  worker fetch src-CFEYdydN.js 0.9 ms 49 KB
     173  worker fetch syncbase_wasm_bg-CZ05iwiG.wasm 14.7 ms 2820 KB
     188  host  open.dirs 0.8 ms
     188  host  open 20.3 ms n=0
     189  host  open.restore 17.5 ms n=2
     209  worker fetch delta?lastSeq=208987&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.6 ms 0 KB
     218  host  live.subscribe 0.9 ms
     219  host  live.update 8.4 ms 1 KB
     227  host  live.read 0.1 ms
     231  host  live.subscribe 0.0 ms
     233  host  live.subscribe 0.0 ms
     234  host  live.subscribe 0.0 ms
     275  host  live.subscribe 0.7 ms
     276  host  live.subscribe 0.1 ms
     276  host  live.subscribe 0.0 ms
     276  host  live.subscribe 0.0 ms
     276  host  live.subscribe 0.1 ms
     276  host  live.subscribe 0.0 ms
     276  host  live.subscribe 0.0 ms
     276  host  live.subscribe 0.0 ms
     276  host  live.subscribe 0.1 ms
     276  host  live.subscribe 0.0 ms
     276  host  live.update 6.5 ms 78 KB
     283  host  live.update 3.3 ms 78 KB
     286  host  live.update 3.3 ms 76 KB
     289  host  live.update 4.3 ms 77 KB
     294  host  live.update 4.0 ms 77 KB
     509  host  flush 0.8 ms n=0
     600  page  first paint of the screen
```

first load (empty replica), 5,000 issues:

```text
      82  page  html received
     239  page  DOMContentLoaded (main bundle ran)
     249  worker started
     254  worker fetch src-CFEYdydN.js 0.8 ms 49 KB
     256  worker fetch syncbase_wasm_bg-CZ05iwiG.wasm 14.4 ms 2820 KB
     271  host  open.dirs 79.8 ms
     271  host  open 82.4 ms n=0
     351  host  open.restore 0.1 ms n=0
     354  host  bootstrap.fetch 6.9 ms n=10
     354  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 6.4 ms 3 KB
     361  host  bootstrap.ingest 3.2 ms n=10
     365  host  live.read 0.3 ms
     366  host  live.update 1.1 ms 0 KB
     368  host  live.subscribe 0.8 ms
     369  host  live.update 4.7 ms 1 KB
     374  host  live.subscribe 0.0 ms
     375  host  live.subscribe 0.0 ms
     375  host  live.subscribe 0.0 ms
     386  host  live.subscribe 0.9 ms
     386  host  remote.answer 4.3 ms 0 KB
     386  worker fetch query 3.9 ms 2 KB
     386  host  live.subscribe 0.2 ms
     387  worker fetch query 9.4 ms 106 KB
     387  host  live.subscribe 0.2 ms
     387  host  remote.answer 11.6 ms 77 KB
     387  host  slice.subscribe 9.5 ms n=1
     387  worker fetch query 15.6 ms 2 KB
     387  host  live.subscribe 0.2 ms
     387  host  remote.answer 15.7 ms 0 KB
     387  worker fetch query 22.0 ms 105 KB
     387  worker fetch query 25.0 ms 2 KB
     387  host  live.subscribe 0.1 ms
     387  host  remote.answer 23.7 ms 77 KB
     387  host  remote.answer 25.2 ms 0 KB
     387  worker fetch query 30.1 ms 103 KB
     387  host  live.subscribe 0.0 ms
     387  host  live.subscribe 0.1 ms
     387  host  remote.answer 31.3 ms 75 KB
     387  worker fetch query 12.7 ms 2 KB
     387  host  live.subscribe 0.1 ms
     387  host  remote.answer 13.0 ms 0 KB
     387  worker fetch query 31.9 ms 2 KB
     387  worker fetch query 42.5 ms 104 KB
     387  host  live.subscribe 0.1 ms
     387  host  remote.answer 32.2 ms 0 KB
     387  host  remote.answer 43.7 ms 76 KB
     387  host  live.subscribe 0.1 ms
     387  host  remote.answer 38.0 ms 76 KB
     388  worker fetch query 36.6 ms 104 KB
     396  host  slice.awaitRemote 35.4 ms
     399  host  live.update 0.7 ms 78 KB
     411  host  live.update 0.4 ms 78 KB
     419  host  live.update 0.4 ms 76 KB
     426  host  live.update 0.4 ms 77 KB
     431  host  live.update 0.3 ms 77 KB
     432  host  slice.fetch 93.2 ms n=1673
     432  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 76.6 ms 2616 KB
     525  host  slice.encode 4.4 ms n=1673 2133 KB
     529  host  slice.hydrate 37.0 ms n=1673
     529  host  step.p1 0.1 ms
     529  host  ingest 36.9 ms n=9 busy 27 ms
     530  host  step.p1 3.1 ms
     534  host  step.p1 3.6 ms
     538  host  step.p1 3.0 ms
     542  host  step.p1 1.1 ms
     544  host  step.p1 0.0 ms
     544  host  step.p1 3.8 ms
     549  host  step.p1 3.7 ms
     554  host  step.p1 0.0 ms
     554  host  step.p1 3.3 ms
     559  host  step.p1 3.4 ms
     563  host  step.p1 0.0 ms
     563  host  step.p1 1.8 ms
     570  host  live.read 0.0 ms
     710  page  first paint of the screen
     877  host  flush 66.5 ms n=1683
     879  host  step.p2 5.6 ms
     885  host  step.p2 3.3 ms
     889  host  step.p2 3.0 ms
     892  host  step.p2 3.0 ms
     895  host  step.p2 3.2 ms
     898  host  step.p2 3.0 ms
     901  host  step.p2 3.1 ms
     904  host  step.p2 3.0 ms
     907  host  step.p2 3.0 ms
     910  host  step.p2 3.1 ms
     913  host  step.p2 3.1 ms
     917  host  step.p2 3.2 ms
     920  host  step.p2 3.0 ms
     923  host  step.p2 3.0 ms
     926  host  step.p2 3.0 ms
     929  host  step.p2 2.1 ms
     931  host  step.p2 0.3 ms
     931  host  step.p2 2.1 ms
     933  host  step.p2 0.7 ms
     934  host  step.p2 0.8 ms
     935  host  step.p2 0.6 ms
     936  host  step.p2 1.1 ms
     937  host  step.p2 1.1 ms
     938  host  step.p2 1.1 ms
```

server-cold switch to Product Design, 5,000 issues:

```text
       4  host  live.update 0.3 ms 78 KB
       9  host  live.update 0.2 ms 77 KB
      10  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 67.6 ms 2600 KB
      10  host  slice.fetch 82.7 ms n=1669
      37  page  first paint of the screen
      92  host  slice.encode 3.4 ms n=1669 2119 KB
      96  host  slice.hydrate 27.6 ms n=1669
      96  host  step.p1 0.0 ms
      96  host  ingest 27.5 ms n=7 busy 21 ms
      96  host  step.p1 3.3 ms
     100  host  step.p1 3.0 ms
     104  host  step.p1 0.0 ms
     104  host  step.p1 3.1 ms
     108  host  step.p1 3.2 ms
     112  host  step.p1 0.0 ms
     112  host  step.p1 3.0 ms
     116  host  step.p1 3.2 ms
     120  host  step.p1 0.0 ms
     120  host  step.p1 1.9 ms
     128  host  live.read 0.1 ms
     434  host  flush 53.2 ms n=1669
     434  host  step.p2 3.1 ms
     438  host  step.p2 3.1 ms
     441  host  step.p2 3.0 ms
     444  host  step.p2 3.0 ms
     447  host  step.p2 3.1 ms
     450  host  step.p2 3.1 ms
     453  host  step.p2 3.1 ms
     456  host  step.p2 3.0 ms
     460  host  step.p2 3.0 ms
     463  host  step.p2 3.1 ms
     466  host  step.p2 3.0 ms
     469  host  step.p2 3.0 ms
     472  host  step.p2 2.7 ms
     474  host  step.p2 0.1 ms
     475  host  step.p2 1.8 ms
     477  host  step.p2 0.0 ms
     477  host  step.p2 0.3 ms
     477  host  step.p2 0.7 ms
     479  host  step.p2 1.0 ms
     482  host  step.p2 0.9 ms
     483  host  step.p2 1.0 ms
```

server-cold switch to Cloud Platform, 5,000 issues:

```text
       6  host  live.update 0.4 ms 78 KB
       6  host  slice.awaitRemote 22.2 ms
      14  host  live.update 0.3 ms 77 KB
      22  host  live.update 0.4 ms 78 KB
      28  host  live.update 0.4 ms 78 KB
      29  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 64.1 ms 2611 KB
      29  host  slice.fetch 78.8 ms n=1667
      45  page  first paint of the screen
     107  host  slice.encode 3.8 ms n=1667 2130 KB
     111  host  ingest 28.8 ms n=7 busy 20 ms
     111  host  slice.hydrate 28.8 ms n=1667
     112  host  step.p1 0.0 ms
     113  host  step.p1 3.0 ms
     117  host  step.p1 3.0 ms
     120  host  step.p1 0.0 ms
     120  host  step.p1 3.0 ms
     124  host  step.p1 3.0 ms
     128  host  step.p1 0.0 ms
     128  host  step.p1 3.3 ms
     133  host  step.p1 3.3 ms
     137  host  step.p1 0.0 ms
     137  host  step.p1 1.7 ms
     143  host  live.read 0.0 ms
     451  host  flush 53.8 ms n=1667
     452  host  step.p2 3.1 ms
     455  host  step.p2 3.1 ms
     458  host  step.p2 3.1 ms
     461  host  step.p2 3.1 ms
     464  host  step.p2 3.1 ms
     468  host  step.p2 3.0 ms
     471  host  step.p2 3.0 ms
     474  host  step.p2 3.0 ms
     477  host  step.p2 3.1 ms
     480  host  step.p2 3.0 ms
     483  host  step.p2 3.0 ms
     486  host  step.p2 3.0 ms
     489  host  step.p2 3.0 ms
     492  host  step.p2 3.0 ms
     495  host  step.p2 0.8 ms
     496  host  step.p2 0.0 ms
     496  host  step.p2 1.8 ms
     498  host  step.p2 0.0 ms
     498  host  step.p2 0.3 ms
     498  host  step.p2 0.7 ms
     499  host  step.p2 0.9 ms
     500  host  step.p2 0.8 ms
     500  host  step.p2 0.8 ms
```

second load (OPFS replica), 5,000 issues:

```text
       1  page  html received
      55  page  DOMContentLoaded (main bundle ran)
      66  worker started
      72  worker fetch src-CFEYdydN.js 0.9 ms 49 KB
      73  worker fetch syncbase_wasm_bg-CZ05iwiG.wasm 13.2 ms 2820 KB
      87  host  open.dirs 0.8 ms
      87  host  open 8.1 ms n=0
      88  host  open.restore 6.6 ms n=8
      96  worker fetch delta?lastSeq=16084&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 1.0 ms 0 KB
      98  host  live.subscribe 0.9 ms
      99  host  live.update 7.3 ms 1 KB
     107  host  live.subscribe 0.0 ms
     107  host  live.read 0.1 ms
     108  host  live.subscribe 0.0 ms
     108  host  live.subscribe 0.0 ms
     118  host  live.subscribe 0.7 ms
     119  host  live.subscribe 0.2 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.1 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.subscribe 0.0 ms
     119  host  live.update 4.8 ms 79 KB
     124  host  live.update 9.4 ms 232 KB
     134  host  live.update 1.3 ms 77 KB
     403  host  flush 3.4 ms n=0
     467  page  first paint of the screen
```

first load (empty replica), 5,000 issues, 4x CPU:

```text
       9  page  html received
     184  page  DOMContentLoaded (main bundle ran)
     226  worker started
     232  worker fetch src-CFEYdydN.js 0.9 ms 49 KB
     234  worker fetch syncbase_wasm_bg-CZ05iwiG.wasm 14.4 ms 2820 KB
     249  host  open.dirs 86.5 ms
     249  host  open 89.1 ms n=0
     336  host  open.restore 0.3 ms n=0
     339  host  bootstrap.fetch 3.4 ms n=10
     339  worker fetch bootstrap?syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 3.0 ms 3 KB
     342  host  bootstrap.ingest 3.3 ms n=10
     348  host  live.read 0.3 ms
     348  host  live.update 1.2 ms 0 KB
     355  host  live.subscribe 0.7 ms
     356  host  live.update 4.7 ms 1 KB
     362  host  live.subscribe 0.0 ms
     365  host  live.subscribe 0.0 ms
     366  host  live.subscribe 0.0 ms
     406  host  live.subscribe 0.9 ms
     407  host  remote.answer 3.8 ms 0 KB
     407  worker fetch query 3.3 ms 2 KB
     407  host  live.subscribe 0.2 ms
     407  worker fetch query 9.5 ms 106 KB
     407  host  live.subscribe 0.2 ms
     407  host  remote.answer 12.1 ms 77 KB
     407  host  slice.subscribe 9.7 ms n=1
     407  worker fetch query 15.9 ms 2 KB
     407  host  live.subscribe 0.2 ms
     407  host  remote.answer 16.1 ms 0 KB
     407  host  remote.answer 22.8 ms 77 KB
     408  worker fetch query 21.2 ms 105 KB
     408  worker fetch query 23.2 ms 2 KB
     408  host  live.subscribe 0.1 ms
     408  host  remote.answer 23.5 ms 0 KB
     408  worker fetch query 29.1 ms 103 KB
     408  host  live.subscribe 0.0 ms
     408  host  live.subscribe 0.1 ms
     408  host  remote.answer 30.2 ms 75 KB
     408  worker fetch query 13.0 ms 2 KB
     408  worker fetch query 31.0 ms 2 KB
     408  worker fetch query 53.8 ms 105 KB
     408  host  live.subscribe 0.0 ms
     408  host  live.subscribe 0.1 ms
     408  host  remote.answer 13.1 ms 0 KB
     408  host  remote.answer 31.2 ms 0 KB
     408  host  remote.answer 54.9 ms 76 KB
     408  host  live.subscribe 0.1 ms
     408  host  remote.answer 38.0 ms 76 KB
     408  worker fetch query 36.6 ms 104 KB
     417  host  slice.awaitRemote 46.3 ms
     420  host  live.update 0.8 ms 79 KB
     430  host  live.update 0.4 ms 78 KB
     438  host  live.update 0.4 ms 76 KB
     446  host  live.update 0.3 ms 77 KB
     463  host  live.update 0.4 ms 78 KB
     463  host  slice.fetch 211.4 ms n=1673
     463  worker fetch partial?model=Issue&index=teamId&value=eng&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 193.9 ms 2619 KB
     646  host  flush 8.1 ms n=10
     647  host  step.p2 2.3 ms
     649  host  step.p2 0.4 ms
     649  host  step.p2 0.3 ms
     650  host  step.p2 0.6 ms
     651  host  step.p2 0.3 ms
     651  host  step.p2 0.3 ms
     675  host  slice.encode 4.5 ms n=1673 2136 KB
     679  host  ingest 39.4 ms n=10 busy 29 ms
     679  host  slice.hydrate 39.4 ms n=1673
     679  host  step.p1 0.1 ms
     679  host  step.p1 3.3 ms
     683  host  step.p1 3.8 ms
     688  host  step.p1 3.2 ms
     693  host  step.p1 1.1 ms
     695  host  step.p1 0.0 ms
     695  host  step.p1 3.1 ms
     699  host  step.p1 3.0 ms
     703  host  step.p1 2.0 ms
     706  host  step.p1 0.0 ms
     706  host  step.p1 3.5 ms
     711  host  step.p1 3.5 ms
     715  host  step.p1 0.0 ms
     715  host  step.p1 1.9 ms
     724  host  live.read 0.0 ms
     741  page  first paint of the screen
    1020  host  flush 33.7 ms n=1673
    1020  host  step.p2 3.0 ms
    1023  host  step.p2 3.0 ms
    1026  host  step.p2 3.0 ms
    1029  host  step.p2 3.0 ms
    1032  host  step.p2 3.0 ms
    1035  host  step.p2 3.0 ms
    1038  host  step.p2 3.0 ms
    1041  host  step.p2 2.6 ms
    1044  host  step.p2 0.0 ms
    1044  host  step.p2 1.6 ms
    1045  host  step.p2 0.1 ms
    1045  host  step.p2 0.4 ms
    1046  host  step.p2 0.4 ms
    1046  host  step.p2 0.8 ms
    1047  host  step.p2 0.7 ms
    1048  host  step.p2 1.0 ms
```

server-cold switch to Product Design, 5,000 issues, 4x CPU:

```text
       2  host  live.subscribe 0.3 ms
       2  host  remote.answer 6.4 ms 76 KB
       2  worker fetch query 5.2 ms 104 KB
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 7.0 ms 0 KB
       2  worker fetch query 6.4 ms 2 KB
       2  worker fetch query 15.4 ms 105 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.2 ms
       2  host  slice.subscribe 15.5 ms n=1
       2  host  remote.answer 16.5 ms 77 KB
       2  worker fetch query 16.9 ms 2 KB
       2  host  remote.answer 17.0 ms 0 KB
       2  worker fetch query 10.9 ms 104 KB
       2  worker fetch query 20.9 ms 104 KB
       2  worker fetch query 22.4 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 12.0 ms 76 KB
       2  host  remote.answer 21.9 ms 76 KB
       2  host  remote.answer 22.5 ms 0 KB
       2  worker fetch query 27.7 ms 103 KB
       2  worker fetch query 31.1 ms 2 KB
       2  host  live.subscribe 0.0 ms
       2  host  live.subscribe 0.1 ms
       2  host  remote.answer 28.8 ms 75 KB
       2  host  remote.answer 31.2 ms 0 KB
       3  worker fetch query 29.6 ms 2 KB
       3  host  live.subscribe 0.0 ms
       3  host  remote.answer 29.6 ms 0 KB
       8  host  live.update 0.3 ms 77 KB
      14  host  live.update 0.2 ms 78 KB
      18  host  slice.awaitRemote 16.1 ms
      19  host  live.update 0.3 ms 78 KB
      24  host  live.update 0.2 ms 78 KB
      31  host  live.update 0.3 ms 77 KB
      34  worker fetch partial?model=Issue&index=teamId&value=des&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 71.7 ms 2600 KB
      34  host  slice.fetch 89.7 ms n=1669
     110  page  first paint of the screen
     124  host  slice.encode 3.8 ms n=1669 2119 KB
     127  host  ingest 28.0 ms n=7 busy 21 ms
     127  host  slice.hydrate 28.0 ms n=1669
     127  host  step.p1 0.1 ms
     128  host  step.p1 3.3 ms
     132  host  step.p1 3.1 ms
     136  host  step.p1 0.0 ms
     136  host  step.p1 3.2 ms
     140  host  step.p1 3.1 ms
     144  host  step.p1 0.1 ms
     144  host  step.p1 3.0 ms
     148  host  step.p1 3.1 ms
     152  host  step.p1 0.0 ms
     152  host  step.p1 1.9 ms
     159  host  live.read 0.0 ms
     463  host  flush 30.6 ms n=1669
     464  host  step.p2 3.0 ms
     467  host  step.p2 3.0 ms
     470  host  step.p2 3.0 ms
     473  host  step.p2 3.0 ms
     476  host  step.p2 3.0 ms
     479  host  step.p2 3.0 ms
     482  host  step.p2 1.3 ms
     483  host  step.p2 0.0 ms
     483  host  step.p2 1.4 ms
     485  host  step.p2 0.1 ms
     486  host  step.p2 0.3 ms
     488  host  step.p2 0.6 ms
     488  host  step.p2 0.7 ms
     489  host  step.p2 0.8 ms
     490  host  step.p2 0.7 ms
```

server-cold switch to Cloud Platform, 5,000 issues, 4x CPU:

```text
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 6.7 ms 77 KB
       1  worker fetch query 5.5 ms 106 KB
       1  worker fetch query 7.1 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.1 ms
       1  host  remote.answer 7.3 ms 0 KB
       1  worker fetch query 11.6 ms 105 KB
       1  host  live.subscribe 0.2 ms
       1  host  slice.subscribe 11.7 ms n=1
       1  host  remote.answer 12.6 ms 77 KB
       1  worker fetch query 12.9 ms 2 KB
       1  worker fetch query 17.5 ms 104 KB
       1  worker fetch query 19.0 ms 2 KB
       1  worker fetch query 32.8 ms 105 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.2 ms
       1  host  remote.answer 13.0 ms 0 KB
       1  host  remote.answer 18.5 ms 76 KB
       1  host  remote.answer 19.2 ms 0 KB
       1  host  remote.answer 33.7 ms 77 KB
       1  worker fetch query 20.2 ms 2 KB
       1  worker fetch query 25.1 ms 105 KB
       1  worker fetch query 27.2 ms 2 KB
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.0 ms
       1  host  live.subscribe 0.0 ms
       1  host  remote.answer 20.3 ms 0 KB
       1  host  remote.answer 26.1 ms 76 KB
       1  host  remote.answer 27.4 ms 0 KB
       8  host  live.update 0.4 ms 78 KB
      13  host  slice.awaitRemote 22.7 ms
      14  host  live.update 0.2 ms 78 KB
      20  host  live.update 0.2 ms 77 KB
      28  host  live.update 0.3 ms 78 KB
      35  host  live.update 0.3 ms 78 KB
      35  worker fetch partial?model=Issue&index=teamId&value=plt&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt 84.7 ms 2611 KB
      35  host  slice.fetch 101.3 ms n=1667
      78  page  first paint of the screen
     137  host  slice.encode 3.7 ms n=1667 2130 KB
     140  host  slice.hydrate 30.0 ms n=1667
     141  host  ingest 29.9 ms n=7 busy 21 ms
     141  host  step.p1 0.1 ms
     142  host  step.p1 3.2 ms
     146  host  step.p1 3.0 ms
     150  host  step.p1 0.0 ms
     150  host  step.p1 3.2 ms
     155  host  step.p1 3.2 ms
     159  host  step.p1 0.0 ms
     159  host  step.p1 3.2 ms
     163  host  step.p1 3.3 ms
     167  host  step.p1 0.0 ms
     167  host  step.p1 1.8 ms
     173  host  live.read 0.0 ms
     472  host  flush 26.9 ms n=1667
     472  host  step.p2 3.0 ms
     475  host  step.p2 3.0 ms
     478  host  step.p2 3.0 ms
     481  host  step.p2 3.1 ms
     484  host  step.p2 3.0 ms
     487  host  step.p2 3.0 ms
     490  host  step.p2 1.2 ms
     491  host  step.p2 0.0 ms
     491  host  step.p2 1.3 ms
     492  host  step.p2 0.0 ms
     493  host  step.p2 0.1 ms
     493  host  step.p2 0.5 ms
     493  host  step.p2 0.6 ms
     494  host  step.p2 0.7 ms
     494  host  step.p2 0.7 ms
```

second load (OPFS replica), 5,000 issues, 4x CPU:

```text
       1  page  html received
     121  page  DOMContentLoaded (main bundle ran)
     160  worker started
     167  worker fetch src-CFEYdydN.js 0.8 ms 49 KB
     169  worker fetch syncbase_wasm_bg-CZ05iwiG.wasm 14.7 ms 2820 KB
     185  host  open.dirs 0.7 ms
     185  host  open 6.6 ms n=0
     185  host  open.restore 5.1 ms n=2
     192  worker fetch delta?lastSeq=34867&syncGroups=team%3Ades%2Cteam%3Aeng%2Cteam%3Aplt&limit=250 0.5 ms 0 KB
     200  host  live.subscribe 0.8 ms
     201  host  live.update 8.1 ms 1 KB
     209  host  live.read 0.0 ms
     213  host  live.subscribe 0.0 ms
     215  host  live.subscribe 0.0 ms
     216  host  live.subscribe 0.0 ms
     257  host  live.subscribe 0.7 ms
     257  host  live.subscribe 0.1 ms
     258  host  live.subscribe 0.0 ms
     258  host  live.subscribe 0.0 ms
     258  host  live.subscribe 0.0 ms
     258  host  live.subscribe 0.0 ms
     258  host  live.subscribe 0.0 ms
     258  host  live.subscribe 0.1 ms
     258  host  live.subscribe 0.1 ms
     258  host  live.subscribe 0.0 ms
     258  host  live.update 4.4 ms 79 KB
     262  host  live.update 6.0 ms 232 KB
     268  host  live.update 2.0 ms 77 KB
     492  host  flush 0.8 ms n=0
     595  page  first paint of the screen
```
