# Engine host worker latency: rfc0004-seeds-worker-3

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 447 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.32 ms | 0.39 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.33 ms | 0.47 ms |
| memtable.listSorted50of2500 | 0.28 ms | 0.31 ms | 0.34 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.48 ms | 1.54 ms |
| memtable.point | 0.07 ms | 0.11 ms | 0.13 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.8 ms | 0.97 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.09 ms | 0.17 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.69 ms | 0.84 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.56 ms | 1 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.2 ms | 0.73 ms | 1.04 ms |
| memtable.linear.writeAndRerun10Subs | 0.59 ms | 0.99 ms | 1.32 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.6 ms | 1.01 ms | 1.36 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.5 ms | 1.05 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.44 ms | 0.45 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.6 ms | 0.7 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.linearGroupPage100of500 | 0.46 ms | 2.17 ms | 2.23 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.08 ms |
| flushed.linearSearchPrefix100 | 0.18 ms | 0.99 ms | 1.35 ms |
| flushed.writeAndRerun10Subs | 0.3 ms | 1.09 ms | 1.48 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.33 ms | 1.1 ms | 1.51 ms |
| flushed.linear.writeAndRerun10Subs | 0.73 ms | 1.11 ms | 1.24 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.74 ms | 1.12 ms | 1.26 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 564.1 ms | 5.35 ms | 163 | 85 |
| checkpoint | 14.8 ms | 3.03 ms | 8 | 4 |
| evict5000Flushed | 317.1 ms | 7.53 ms | 83 | 49 |
| indexMerge | 135.7 ms | 2.04 ms | 42 | 21 |
| compaction | 433.2 ms | 3.65 ms | 119 | 62 |
| hydrate50k | 940.2 ms | 7.21 ms | 162 | 125 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.72 ms | 2.36 ms | 0.37 ms | 0.52 ms |
| after evict5000Flushed | 0.46 ms | 6.72 ms | 0.38 ms | 1.63 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":55.5,"applyServerBatch":1.7,"liveTakeUpdate":5.2,"step.flush":3.3,"phase.flush.rows":3.3,"phase.flush.file":3.3,"phase.flush.seal":3.1,"phase.flush.publish->done":0.7,"reclaimStep":2.4,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.3,"phase.flush.warm":0.1,"step.evict":4.2,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":2.7,"phase.evict.publish->done":4.2,"step.indexMerge":5.1,"phase.index_merge":5.1,"phase.index_merge->done":1.7,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":2.2}

Job steps taken: {"flush":508,"checkpoint":5,"evict":135,"indexMerge":137,"compact":58}
