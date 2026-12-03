# Engine host worker latency: rfc0004-phase2b

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 415 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.27 ms | 0.52 ms |
| memtable.listUnsorted50of2500 | 0.25 ms | 0.35 ms | 0.72 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.42 ms | 0.91 ms |
| memtable.fullTextTop20 | 0.36 ms | 0.61 ms | 1.11 ms |
| memtable.point | 0.03 ms | 0.04 ms | 0.07 ms |
| memtable.writeAndRerun10Subs | 0.38 ms | 0.72 ms | 0.9 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.39 ms | 0.75 ms | 0.93 ms |
| flushed.count2500 | 0.05 ms | 0.07 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.38 ms | 0.44 ms | 0.46 ms |
| flushed.listSorted50of2500 | 0.41 ms | 0.46 ms | 0.69 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.61 ms | 0.67 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.writeAndRerun10Subs | 0.34 ms | 1.06 ms | 1.47 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.36 ms | 1.08 ms | 1.5 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.17, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 557.6 ms | 8.19 ms | 161 | 84 |
| checkpoint | 15 ms | 3.03 ms | 8 | 5 |
| evict5000Flushed | 274.8 ms | 8.58 ms | 79 | 42 |
| indexMerge | 41.3 ms | 2.07 ms | 15 | 8 |
| compaction | 246.6 ms | 2.94 ms | 74 | 38 |
| hydrate50k | 955 ms | 5.81 ms | 158 | 129 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.74 ms | 3.17 ms | 0.37 ms | 0.51 ms |
| after evict5000Flushed | 0.48 ms | 1.08 ms | 0.43 ms | 0.56 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":54.7,"applyServerBatch":1.2,"liveTakeUpdate":4.9,"step.flush":5.7,"reclaimStep":2.5,"step.checkpoint":4.3,"step.evict":5.1,"step.indexMerge":5,"step.compact":3.1}

Job steps taken: {"flush":430,"checkpoint":4,"evict":133,"indexMerge":29,"compact":59}
