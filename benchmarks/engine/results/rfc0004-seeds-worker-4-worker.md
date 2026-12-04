# Engine host worker latency: rfc0004-seeds-worker-4

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 440 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.28 ms | 0.48 ms |
| memtable.listUnsorted50of2500 | 0.23 ms | 0.31 ms | 0.74 ms |
| memtable.listSorted50of2500 | 0.28 ms | 0.32 ms | 0.33 ms |
| memtable.fullTextTop20 | 0.32 ms | 0.48 ms | 0.99 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.09 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.86 ms | 1.2 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.08 ms | 0.16 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.68 ms | 0.85 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.65 ms | 1.17 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.71 ms | 1.22 ms |
| memtable.linear.writeAndRerun10Subs | 0.59 ms | 0.99 ms | 1.23 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.6 ms | 1.01 ms | 1.26 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.42 ms | 1.09 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.43 ms | 0.44 ms |
| flushed.fullTextTop20 | 0.42 ms | 0.6 ms | 0.72 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.09 ms |
| flushed.linearGroupPage100of500 | 0.46 ms | 2.13 ms | 2.21 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.06 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1.09 ms | 1.31 ms |
| flushed.writeAndRerun10Subs | 0.32 ms | 1.08 ms | 1.65 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.34 ms | 1.1 ms | 1.68 ms |
| flushed.linear.writeAndRerun10Subs | 0.73 ms | 1.08 ms | 1.35 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.74 ms | 1.1 ms | 1.37 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 562.2 ms | 5.37 ms | 162 | 87 |
| checkpoint | 15 ms | 3.05 ms | 8 | 5 |
| evict5000Flushed | 311.4 ms | 6.23 ms | 82 | 48 |
| indexMerge | 137.4 ms | 2.01 ms | 42 | 21 |
| compaction | 428.1 ms | 3.34 ms | 119 | 61 |
| hydrate50k | 930.1 ms | 7.33 ms | 160 | 124 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.75 ms | 2.41 ms | 0.37 ms | 0.53 ms |
| after evict5000Flushed | 0.45 ms | 6.8 ms | 0.38 ms | 0.55 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":55.5,"applyServerBatch":2,"liveTakeUpdate":5.4,"step.flush":3.5,"phase.flush.rows":3.5,"phase.flush.file":3.2,"phase.flush.seal":3,"phase.flush.publish->done":0.7,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.1,"phase.flush.warm":0.3,"step.evict":4.1,"phase.evict.scan":3,"phase.evict.removals":3,"phase.evict.file":2.8,"phase.evict.publish->done":4.1,"step.indexMerge":5,"phase.index_merge":5,"phase.index_merge->done":3,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":2.2}

Job steps taken: {"flush":505,"checkpoint":5,"evict":134,"indexMerge":135,"compact":58}
