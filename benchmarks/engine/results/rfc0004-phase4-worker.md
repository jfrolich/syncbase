# Engine host worker latency: rfc0004-phase4

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 607 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.24 ms | 0.33 ms |
| memtable.listUnsorted50of2500 | 0.25 ms | 0.45 ms | 0.8 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.37 ms | 0.47 ms |
| memtable.fullTextTop20 | 0.36 ms | 0.55 ms | 1.34 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.11 ms |
| memtable.linearGroupPage100of500 | 0.49 ms | 0.74 ms | 1.04 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.11 ms | 0.19 ms |
| memtable.linearSearchPrefix100 | 0.16 ms | 0.72 ms | 0.86 ms |
| memtable.writeAndRerun10Subs | 0.23 ms | 0.67 ms | 1.26 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.24 ms | 0.71 ms | 1.31 ms |
| memtable.linear.writeAndRerun10Subs | 0.75 ms | 1.14 ms | 1.38 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.76 ms | 1.16 ms | 1.4 ms |
| flushed.count2500 | 0.06 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.39 ms | 0.42 ms | 0.44 ms |
| flushed.listSorted50of2500 | 0.44 ms | 0.47 ms | 0.5 ms |
| flushed.fullTextTop20 | 0.45 ms | 0.61 ms | 0.71 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.linearGroupPage100of500 | 0.53 ms | 2.14 ms | 2.19 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.22 ms | 1.27 ms | 1.38 ms |
| flushed.writeAndRerun10Subs | 0.33 ms | 1.03 ms | 1.31 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.34 ms | 1.08 ms | 1.49 ms |
| flushed.linear.writeAndRerun10Subs | 0.92 ms | 1.29 ms | 1.54 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.93 ms | 1.31 ms | 1.56 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.139.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 1053.1 ms | 12.89 ms | 287 | 151 |
| checkpoint | 15.9 ms | 2.92 ms | 8 | 5 |
| evict5000Flushed | 320 ms | 9.93 ms | 84 | 48 |
| indexMerge | 245.6 ms | 2.34 ms | 71 | 36 |
| compaction | 531.3 ms | 3.9 ms | 145 | 75 |
| hydrate50k | 1367.5 ms | 6.15 ms | 206 | 178 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.73 ms | 1.9 ms | 0.4 ms | 0.54 ms |
| after evict5000Flushed | 0.54 ms | 7.99 ms | 0.46 ms | 3.94 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":71,"applyServerBatch":2,"liveTakeUpdate":6.3,"step.flush":8.2,"reclaimStep":2.5,"step.checkpoint":3,"step.evict":5.9,"step.indexMerge":5.5,"step.compact":3.1}

Job steps taken: {"flush":672,"checkpoint":5,"evict":132,"indexMerge":190,"compact":56}
