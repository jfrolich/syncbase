# Engine host worker latency: rfc0004-seeds-worker-5

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 442 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.24 ms | 0.36 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.33 ms | 0.61 ms |
| memtable.listSorted50of2500 | 0.28 ms | 0.45 ms | 0.51 ms |
| memtable.fullTextTop20 | 0.33 ms | 0.46 ms | 1.46 ms |
| memtable.point | 0.04 ms | 0.04 ms | 0.08 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.79 ms | 0.98 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.08 ms | 0.16 ms |
| memtable.linearSearchPrefix100 | 0.14 ms | 0.62 ms | 0.69 ms |
| memtable.writeAndRerun10Subs | 0.2 ms | 0.59 ms | 1.14 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.64 ms | 1.21 ms |
| memtable.linear.writeAndRerun10Subs | 0.6 ms | 1.09 ms | 1.29 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.61 ms | 1.12 ms | 1.33 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.42 ms | 0.95 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.43 ms | 0.44 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.58 ms | 0.72 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.45 ms | 2.14 ms | 2.22 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.08 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1 ms | 1.29 ms |
| flushed.writeAndRerun10Subs | 0.31 ms | 1.03 ms | 1.39 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.32 ms | 1.05 ms | 1.41 ms |
| flushed.linear.writeAndRerun10Subs | 0.73 ms | 0.95 ms | 1.12 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.74 ms | 0.97 ms | 1.13 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 557.6 ms | 7.73 ms | 161 | 84 |
| checkpoint | 14.8 ms | 2.89 ms | 8 | 5 |
| evict5000Flushed | 307.3 ms | 6.52 ms | 82 | 47 |
| indexMerge | 137.7 ms | 2.04 ms | 42 | 22 |
| compaction | 433.2 ms | 3.1 ms | 120 | 62 |
| hydrate50k | 938.2 ms | 5.93 ms | 161 | 125 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.72 ms | 3.03 ms | 0.37 ms | 0.55 ms |
| after evict5000Flushed | 0.44 ms | 7.05 ms | 0.37 ms | 4.37 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":55.9,"applyServerBatch":2,"liveTakeUpdate":5.2,"step.flush":3.5,"phase.flush.rows":3.5,"phase.flush.file":3.2,"phase.flush.seal":3,"phase.flush.publish->done":0.7,"reclaimStep":2.4,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.2,"phase.flush.warm":0.2,"step.evict":4.1,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":2.7,"phase.evict.publish->done":4.1,"step.indexMerge":5.1,"phase.index_merge":5.1,"phase.index_merge->done":2.3,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":2.8}

Job steps taken: {"flush":504,"checkpoint":5,"evict":133,"indexMerge":136,"compact":60}
