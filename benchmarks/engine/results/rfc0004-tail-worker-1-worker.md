# Engine host worker latency: rfc0004-tail-worker-1

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 454 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.27 ms | 0.37 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.32 ms | 0.7 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.89 ms | 1.08 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.45 ms | 1.37 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.1 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.77 ms | 0.86 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.09 ms | 0.21 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.71 ms | 0.77 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.86 ms | 2.08 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.89 ms | 3.11 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 0.98 ms | 1.21 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 1 ms | 1.23 ms |
| flushed.count2500 | 0.05 ms | 0.07 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.39 ms | 0.4 ms |
| flushed.listSorted50of2500 | 0.42 ms | 0.54 ms | 0.88 ms |
| flushed.fullTextTop20 | 0.49 ms | 0.71 ms | 0.91 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.09 ms |
| flushed.linearGroupPage100of500 | 0.45 ms | 1.97 ms | 2.03 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.08 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.99 ms | 1.29 ms |
| flushed.writeAndRerun10Subs | 0.27 ms | 1.33 ms | 1.84 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.29 ms | 1.35 ms | 1.87 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.15 ms | 1.43 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.17 ms | 1.46 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 600.1 ms | 3.91 ms | 175 | 90 |
| checkpoint | 10.3 ms | 3.2 ms | 7 | 4 |
| evict5000Flushed | 295.9 ms | 3.55 ms | 83 | 45 |
| indexMerge | 141.1 ms | 4.31 ms | 42 | 21 |
| compaction | 420 ms | 3.89 ms | 115 | 59 |
| hydrate50k | 1019.9 ms | 6.94 ms | 178 | 137 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.54 ms | 1.47 ms | 0.39 ms | 0.57 ms |
| after evict5000Flushed | 0.44 ms | 2.17 ms | 0.42 ms | 0.57 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":56.4,"applyServerBatch":2,"liveTakeUpdate":6,"step.flush":3.7,"phase.flush.rows":3.7,"phase.flush.file":3.3,"phase.flush.seal":3.2,"phase.flush.warm":3.1,"phase.flush.lists":2.9,"phase.flush.publish->done":0.8,"reclaimStep":2.9,"step.checkpoint":3.1,"phase.checkpoint":3,"phase.checkpoint->done":3.1,"step.evict":3.5,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.9,"phase.evict.publish->done":3.5,"step.indexMerge":5.7,"phase.index_merge":5.7,"phase.index_merge->done":2.7,"phase.flush.lists->done":0.5,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":3.1}

Job steps taken: {"flush":512,"checkpoint":3,"evict":135,"indexMerge":118,"compact":60}
