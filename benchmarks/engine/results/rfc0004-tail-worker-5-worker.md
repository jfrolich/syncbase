# Engine host worker latency: rfc0004-tail-worker-5

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 461 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.2 ms | 0.33 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.31 ms | 0.7 ms |
| memtable.listSorted50of2500 | 0.29 ms | 0.91 ms | 1.01 ms |
| memtable.fullTextTop20 | 0.33 ms | 0.47 ms | 1.33 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.1 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.77 ms | 0.96 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.08 ms | 0.19 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.71 ms | 0.79 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.86 ms | 1.59 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.88 ms | 1.64 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 0.99 ms | 1.34 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.65 ms | 1.01 ms | 1.38 ms |
| flushed.count2500 | 0.05 ms | 0.07 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.4 ms | 0.41 ms |
| flushed.listSorted50of2500 | 0.43 ms | 0.48 ms | 0.51 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.66 ms | 0.79 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.45 ms | 1.93 ms | 2.04 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.1 ms |
| flushed.linearSearchPrefix100 | 0.18 ms | 0.93 ms | 1.19 ms |
| flushed.writeAndRerun10Subs | 0.29 ms | 1.33 ms | 1.78 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.31 ms | 1.34 ms | 1.81 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.12 ms | 1.35 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.14 ms | 1.38 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 608.3 ms | 3.89 ms | 175 | 91 |
| checkpoint | 10.3 ms | 2.84 ms | 7 | 4 |
| evict5000Flushed | 298 ms | 2.91 ms | 84 | 43 |
| indexMerge | 137.2 ms | 3.79 ms | 41 | 21 |
| compaction | 422.1 ms | 3.57 ms | 114 | 59 |
| hydrate50k | 1020.9 ms | 6.81 ms | 179 | 136 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.68 ms | 2.19 ms | 0.38 ms | 0.53 ms |
| after evict5000Flushed | 0.44 ms | 2.13 ms | 0.41 ms | 0.56 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.2,"applyServerBatch":2,"liveTakeUpdate":6,"step.flush":3.4,"phase.flush.rows":3.4,"phase.flush.file":3.4,"phase.flush.seal":3.2,"phase.flush.warm":3.2,"phase.flush.lists":2.8,"phase.flush.publish->done":0.8,"reclaimStep":3.1,"step.checkpoint":3.2,"phase.checkpoint":3,"phase.checkpoint->done":3.2,"step.evict":3.5,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.9,"phase.evict.publish->done":3.5,"step.indexMerge":5,"phase.index_merge":5,"phase.index_merge->done":1.9,"phase.flush.lists->done":0.5,"step.compact":3.2,"phase.compact":3.2,"phase.compact->done":0.4}

Job steps taken: {"flush":518,"checkpoint":3,"evict":137,"indexMerge":118,"compact":61}
