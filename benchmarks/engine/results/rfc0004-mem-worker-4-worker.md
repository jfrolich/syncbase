# Engine host worker latency: rfc0004-mem-worker-4

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 451 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.29 ms | 0.62 ms |
| memtable.listUnsorted50of2500 | 0.22 ms | 0.35 ms | 0.62 ms |
| memtable.listSorted50of2500 | 0.26 ms | 0.3 ms | 0.32 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.5 ms | 1.39 ms |
| memtable.point | 0.04 ms | 0.09 ms | 0.12 ms |
| memtable.linearGroupPage100of500 | 0.48 ms | 0.89 ms | 1.16 ms |
| memtable.linearGroupCount500 | 0.04 ms | 0.1 ms | 0.18 ms |
| memtable.linearSearchPrefix100 | 0.13 ms | 0.76 ms | 1.22 ms |
| memtable.writeAndRerun10Subs | 0.2 ms | 0.63 ms | 1.23 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.69 ms | 1.34 ms |
| memtable.linear.writeAndRerun10Subs | 0.61 ms | 0.96 ms | 1.21 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.62 ms | 0.99 ms | 1.23 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.57 ms |
| flushed.listUnsorted50of2500 | 0.35 ms | 0.41 ms | 0.81 ms |
| flushed.listSorted50of2500 | 0.39 ms | 0.43 ms | 0.44 ms |
| flushed.fullTextTop20 | 0.42 ms | 0.61 ms | 0.71 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.46 ms | 2.15 ms | 2.25 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.99 ms | 1.33 ms |
| flushed.writeAndRerun10Subs | 0.3 ms | 1.06 ms | 1.55 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.32 ms | 1.08 ms | 1.59 ms |
| flushed.linear.writeAndRerun10Subs | 0.76 ms | 1.15 ms | 1.37 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.2 ms | 1.62 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 576.1 ms | 6.95 ms | 165 | 88 |
| checkpoint | 15.3 ms | 2.99 ms | 8 | 5 |
| evict5000Flushed | 306.6 ms | 7.07 ms | 81 | 46 |
| indexMerge | 136.5 ms | 1.94 ms | 42 | 21 |
| compaction | 432.7 ms | 3.23 ms | 121 | 62 |
| hydrate50k | 931.3 ms | 6.35 ms | 160 | 124 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.71 ms | 2.91 ms | 0.39 ms | 0.52 ms |
| after evict5000Flushed | 0.52 ms | 7.26 ms | 0.43 ms | 3.5 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":56.9,"applyServerBatch":1.9,"liveTakeUpdate":5.5,"step.flush":3.9,"phase.flush.rows":3.9,"phase.flush.file":3.3,"phase.flush.seal":1.1,"phase.flush.publish->done":0.7,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.4,"step.evict":3.8,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.3,"phase.evict.publish->done":3.8,"step.indexMerge":5.1,"phase.index_merge":5.1,"phase.index_merge->done":2.2,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":2.8}

Job steps taken: {"flush":510,"checkpoint":5,"evict":133,"indexMerge":139,"compact":56}
