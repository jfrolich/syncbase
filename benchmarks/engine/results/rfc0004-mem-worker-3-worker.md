# Engine host worker latency: rfc0004-mem-worker-3

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 448 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.28 ms | 0.33 ms |
| memtable.listUnsorted50of2500 | 0.22 ms | 0.33 ms | 0.59 ms |
| memtable.listSorted50of2500 | 0.26 ms | 0.29 ms | 0.33 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.47 ms | 1.53 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.11 ms |
| memtable.linearGroupPage100of500 | 0.49 ms | 0.77 ms | 0.94 ms |
| memtable.linearGroupCount500 | 0.06 ms | 0.26 ms | 1.1 ms |
| memtable.linearSearchPrefix100 | 0.16 ms | 0.71 ms | 0.74 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.72 ms | 1.28 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.79 ms | 1.34 ms |
| memtable.linear.writeAndRerun10Subs | 0.59 ms | 0.95 ms | 1.1 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.61 ms | 0.97 ms | 1.12 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.43 ms | 0.48 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.43 ms | 0.44 ms |
| flushed.fullTextTop20 | 0.44 ms | 0.6 ms | 0.72 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.linearGroupPage100of500 | 0.48 ms | 2.22 ms | 2.3 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.08 ms |
| flushed.linearSearchPrefix100 | 0.18 ms | 1.1 ms | 1.29 ms |
| flushed.writeAndRerun10Subs | 0.31 ms | 1.07 ms | 1.69 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.33 ms | 1.08 ms | 1.73 ms |
| flushed.linear.writeAndRerun10Subs | 0.77 ms | 1.12 ms | 1.27 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.78 ms | 1.14 ms | 1.47 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 573.8 ms | 9.12 ms | 165 | 87 |
| checkpoint | 14.9 ms | 2.75 ms | 8 | 5 |
| evict5000Flushed | 314.2 ms | 7.41 ms | 82 | 47 |
| indexMerge | 136.1 ms | 2.42 ms | 41 | 21 |
| compaction | 437.2 ms | 3.3 ms | 122 | 63 |
| hydrate50k | 928.5 ms | 6.07 ms | 160 | 124 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.63 ms | 2.09 ms | 0.35 ms | 0.5 ms |
| after evict5000Flushed | 0.43 ms | 7.1 ms | 0.37 ms | 4.26 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":56.4,"applyServerBatch":1.5,"liveTakeUpdate":5.5,"step.flush":3.5,"phase.flush.rows":3.5,"phase.flush.file":3.3,"phase.flush.seal":1.1,"phase.flush.publish->done":0.7,"reclaimStep":2.6,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.2,"step.evict":3.9,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.4,"phase.evict.publish->done":3.9,"step.indexMerge":5.2,"phase.index_merge":5.2,"phase.index_merge->done":2.9,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":1.9}

Job steps taken: {"flush":477,"checkpoint":5,"evict":134,"indexMerge":117,"compact":56}
