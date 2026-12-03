# Engine host worker latency: rfc0004-phase3b

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 603 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.28 ms | 0.45 ms |
| memtable.listUnsorted50of2500 | 0.25 ms | 0.4 ms | 0.66 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.46 ms | 2.39 ms |
| memtable.fullTextTop20 | 0.37 ms | 0.58 ms | 1.58 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.11 ms |
| memtable.linearGroupPage100of500 | 0.51 ms | 0.76 ms | 1.02 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.13 ms | 0.2 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.7 ms | 1.21 ms |
| memtable.writeAndRerun10Subs | 0.23 ms | 0.66 ms | 1.22 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.24 ms | 0.69 ms | 1.27 ms |
| memtable.linear.writeAndRerun10Subs | 0.77 ms | 1.06 ms | 1.36 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.78 ms | 1.08 ms | 1.39 ms |
| flushed.count2500 | 0.06 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.39 ms | 0.44 ms | 0.45 ms |
| flushed.listSorted50of2500 | 0.44 ms | 0.48 ms | 1.03 ms |
| flushed.fullTextTop20 | 0.44 ms | 0.61 ms | 0.69 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.linearGroupPage100of500 | 0.53 ms | 2.15 ms | 2.22 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.22 ms | 1.29 ms | 1.41 ms |
| flushed.writeAndRerun10Subs | 0.35 ms | 1.11 ms | 1.56 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.39 ms | 1.13 ms | 1.59 ms |
| flushed.linear.writeAndRerun10Subs | 0.92 ms | 1.26 ms | 1.53 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.94 ms | 1.28 ms | 1.55 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.139.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 1041.4 ms | 10.07 ms | 287 | 149 |
| checkpoint | 17.7 ms | 3.06 ms | 9 | 5 |
| evict5000Flushed | 343 ms | 8.87 ms | 90 | 52 |
| indexMerge | 247.1 ms | 2.42 ms | 71 | 36 |
| compaction | 547.1 ms | 3.33 ms | 152 | 78 |
| hydrate50k | 1357.2 ms | 6.55 ms | 205 | 177 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.7 ms | 3.75 ms | 0.38 ms | 0.6 ms |
| after evict5000Flushed | 0.47 ms | 7.47 ms | 0.41 ms | 3.76 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":70.7,"applyServerBatch":1.6,"liveTakeUpdate":6.7,"step.flush":6.1,"reclaimStep":2.4,"step.checkpoint":3,"step.evict":6,"step.indexMerge":5.3,"step.compact":3.1}

Job steps taken: {"flush":724,"checkpoint":5,"evict":140,"indexMerge":225,"compact":63}
