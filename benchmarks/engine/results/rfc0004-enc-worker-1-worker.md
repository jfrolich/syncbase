# Engine host worker latency: rfc0004-enc-worker-1

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 475 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.23 ms | 0.39 ms |
| memtable.listUnsorted50of2500 | 0.23 ms | 0.28 ms | 0.68 ms |
| memtable.listSorted50of2500 | 0.29 ms | 0.34 ms | 0.43 ms |
| memtable.fullTextTop20 | 0.33 ms | 0.48 ms | 1.48 ms |
| memtable.point | 0.04 ms | 0.07 ms | 0.1 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.82 ms | 0.96 ms |
| memtable.linearGroupCount500 | 0.04 ms | 0.09 ms | 0.17 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.77 ms | 1.12 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.89 ms | 1.6 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.95 ms | 1.63 ms |
| memtable.linear.writeAndRerun10Subs | 0.65 ms | 1.08 ms | 1.38 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 1.1 ms | 1.42 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.41 ms | 0.44 ms |
| flushed.listSorted50of2500 | 0.42 ms | 0.46 ms | 0.49 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.62 ms | 0.7 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.07 ms |
| flushed.linearGroupPage100of500 | 0.44 ms | 1.9 ms | 1.94 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1.05 ms | 1.15 ms |
| flushed.writeAndRerun10Subs | 0.24 ms | 1.11 ms | 1.51 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.26 ms | 1.12 ms | 1.53 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.12 ms | 1.33 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.76 ms | 1.14 ms | 1.59 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 608.1 ms | 5.5 ms | 175 | 93 |
| checkpoint | 10.4 ms | 3.09 ms | 7 | 4 |
| evict5000Flushed | 302.6 ms | 6.15 ms | 84 | 46 |
| indexMerge | 140.1 ms | 2.2 ms | 42 | 22 |
| compaction | 419.7 ms | 3.42 ms | 112 | 59 |
| hydrate50k | 1021 ms | 6.15 ms | 171 | 135 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.68 ms | 2.98 ms | 0.4 ms | 0.61 ms |
| after evict5000Flushed | 0.44 ms | 2.37 ms | 0.4 ms | 0.6 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":60.4,"applyServerBatch":2,"liveTakeUpdate":5.7,"step.flush":3.8,"phase.flush.rows":3.8,"phase.flush.file":3.4,"phase.flush.seal":3,"phase.flush.warm":0.5,"phase.flush.publish->done":0.8,"reclaimStep":2.8,"step.checkpoint":3.1,"phase.checkpoint":3,"phase.checkpoint->done":3.1,"step.evict":4.3,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.8,"phase.evict.publish->done":4.3,"step.indexMerge":5.2,"phase.index_merge":5.2,"phase.index_merge->done":2.9,"step.compact":3.4,"phase.compact":3.1,"phase.compact->done":3.4}

Job steps taken: {"flush":516,"checkpoint":3,"evict":140,"indexMerge":117,"compact":60}
