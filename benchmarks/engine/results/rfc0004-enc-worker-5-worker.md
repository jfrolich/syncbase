# Engine host worker latency: rfc0004-enc-worker-5

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 478 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.24 ms | 0.39 ms |
| memtable.listUnsorted50of2500 | 0.23 ms | 0.3 ms | 0.63 ms |
| memtable.listSorted50of2500 | 0.31 ms | 0.42 ms | 2.56 ms |
| memtable.fullTextTop20 | 0.35 ms | 0.47 ms | 1.46 ms |
| memtable.point | 0.04 ms | 0.06 ms | 0.1 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.76 ms | 0.94 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.07 ms | 0.21 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.78 ms | 0.79 ms |
| memtable.writeAndRerun10Subs | 0.18 ms | 0.77 ms | 1.43 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.2 ms | 0.83 ms | 1.47 ms |
| memtable.linear.writeAndRerun10Subs | 0.63 ms | 0.95 ms | 1.16 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.65 ms | 0.97 ms | 1.2 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.44 ms | 0.48 ms |
| flushed.listSorted50of2500 | 0.42 ms | 0.48 ms | 0.51 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.62 ms | 0.72 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.44 ms | 1.9 ms | 1.96 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.06 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1.04 ms | 1.21 ms |
| flushed.writeAndRerun10Subs | 0.29 ms | 1.4 ms | 2.06 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.31 ms | 1.42 ms | 2.1 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.06 ms | 1.36 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.76 ms | 1.14 ms | 1.39 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 611.6 ms | 5.61 ms | 175 | 92 |
| checkpoint | 10.5 ms | 2.94 ms | 7 | 4 |
| evict5000Flushed | 301.4 ms | 6.32 ms | 84 | 45 |
| indexMerge | 139.5 ms | 2.17 ms | 42 | 22 |
| compaction | 304.7 ms | 3.27 ms | 87 | 46 |
| hydrate50k | 1041.6 ms | 5.97 ms | 173 | 136 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.69 ms | 2.45 ms | 0.39 ms | 0.55 ms |
| after evict5000Flushed | 0.44 ms | 2.2 ms | 0.41 ms | 0.57 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":59.8,"applyServerBatch":1.4,"liveTakeUpdate":5.2,"step.flush":3.7,"phase.flush.rows":3.7,"phase.flush.file":3.4,"phase.flush.seal":3,"phase.flush.warm":0.6,"phase.flush.publish->done":0.7,"reclaimStep":2.9,"step.checkpoint":3.2,"phase.checkpoint":3,"phase.checkpoint->done":3.2,"step.evict":4.4,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.9,"phase.evict.publish->done":4.4,"step.indexMerge":5.3,"phase.index_merge":5.3,"phase.index_merge->done":1.6,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":0.4}

Job steps taken: {"flush":522,"checkpoint":3,"evict":140,"indexMerge":93,"compact":61}
