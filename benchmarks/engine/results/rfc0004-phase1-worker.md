# Engine host worker latency: rfc0004-phase1

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 412 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.04 ms | 0.17 ms | 0.49 ms |
| memtable.listUnsorted50of2500 | 0.25 ms | 0.33 ms | 0.7 ms |
| memtable.listSorted50of2500 | 0.31 ms | 0.54 ms | 1.53 ms |
| memtable.fullTextTop20 | 0.32 ms | 0.47 ms | 0.51 ms |
| memtable.point | 0.03 ms | 0.07 ms | 0.12 ms |
| memtable.writeAndRerun10Subs | 0.38 ms | 0.74 ms | 0.95 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.39 ms | 0.77 ms | 0.99 ms |
| flushed.count2500 | 0.03 ms | 0.04 ms | 0.08 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.42 ms | 0.49 ms |
| flushed.listSorted50of2500 | 0.39 ms | 0.43 ms | 0.46 ms |
| flushed.fullTextTop20 | 0.4 ms | 0.59 ms | 0.65 ms |
| flushed.point | 0.05 ms | 0.05 ms | 0.06 ms |
| flushed.writeAndRerun10Subs | 0.31 ms | 1.04 ms | 1.41 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.32 ms | 1.06 ms | 1.44 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.17, flushed 0.14.

| job running | job | worst query delay | queries issued |
| --- | --- | --- | --- |
| flushL0 | 492.7 ms | 496.77 ms | 5 |
| checkpoint | 5.8 ms | 6.47 ms | 3 |
| evict5000Flushed | 274.1 ms | 287.54 ms | 4 |
| compaction | 219.9 ms | 220.2 ms | 5 |
| hydrate50k | 579.5 ms | 5.11 ms | 103 |

Longest single engine call per kind (ms): {"hydrate5000":54.3,"applyServerBatch":1.2,"liveTakeUpdate":4.3,"flushL0":492.7,"checkpointMemtable":5.8,"evictRows5000":273.7,"compactAll":219.9,"hydrate500":6.1}
