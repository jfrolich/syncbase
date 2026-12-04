# Engine host worker latency: rfc0004-tail-worker-4

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 464 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.25 ms | 0.32 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.3 ms | 0.69 ms |
| memtable.listSorted50of2500 | 0.29 ms | 0.91 ms | 0.99 ms |
| memtable.fullTextTop20 | 0.32 ms | 0.47 ms | 1.43 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.09 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.8 ms | 0.84 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.08 ms | 0.09 ms |
| memtable.linearSearchPrefix100 | 0.14 ms | 0.72 ms | 0.75 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.83 ms | 1.57 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.2 ms | 0.87 ms | 1.6 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 1.06 ms | 1.24 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 1.09 ms | 1.26 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.4 ms | 0.42 ms |
| flushed.listSorted50of2500 | 0.41 ms | 0.44 ms | 0.45 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.64 ms | 0.72 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.09 ms |
| flushed.linearGroupPage100of500 | 0.43 ms | 1.93 ms | 2.02 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.09 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.93 ms | 1.24 ms |
| flushed.writeAndRerun10Subs | 0.29 ms | 1.33 ms | 2.08 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.31 ms | 1.35 ms | 2.12 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.08 ms | 1.26 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.1 ms | 1.28 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 608.1 ms | 3.82 ms | 174 | 91 |
| checkpoint | 10.2 ms | 2.86 ms | 7 | 4 |
| evict5000Flushed | 297.7 ms | 3.19 ms | 84 | 44 |
| indexMerge | 139.6 ms | 3.75 ms | 42 | 21 |
| compaction | 419.7 ms | 3.57 ms | 113 | 59 |
| hydrate50k | 1021.1 ms | 5.35 ms | 180 | 135 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.67 ms | 2.84 ms | 0.36 ms | 0.54 ms |
| after evict5000Flushed | 0.45 ms | 2.21 ms | 0.41 ms | 0.67 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.3,"applyServerBatch":2,"liveTakeUpdate":5.8,"step.flush":3.5,"phase.flush.rows":3.5,"phase.flush.file":3.3,"phase.flush.seal":3.2,"phase.flush.warm":3.1,"phase.flush.lists":3.5,"phase.flush.publish->done":0.8,"reclaimStep":3.1,"step.checkpoint":3.1,"phase.checkpoint":3,"phase.checkpoint->done":3.1,"step.evict":3.5,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.9,"phase.evict.publish->done":3.5,"step.indexMerge":5.2,"phase.index_merge":5.2,"phase.index_merge->done":2.3,"phase.flush.lists->done":0.5,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":0.4}

Job steps taken: {"flush":523,"checkpoint":3,"evict":137,"indexMerge":118,"compact":61}
