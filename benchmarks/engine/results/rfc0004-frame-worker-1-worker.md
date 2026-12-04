# Engine host worker latency: rfc0004-frame-worker-1

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 460 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.28 ms | 0.31 ms |
| memtable.listUnsorted50of2500 | 0.22 ms | 0.42 ms | 0.8 ms |
| memtable.listSorted50of2500 | 0.26 ms | 0.31 ms | 0.34 ms |
| memtable.fullTextTop20 | 0.37 ms | 0.52 ms | 0.83 ms |
| memtable.point | 0.04 ms | 0.08 ms | 0.12 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.79 ms | 1.38 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.08 ms | 0.19 ms |
| memtable.linearSearchPrefix100 | 0.14 ms | 0.72 ms | 1.28 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.63 ms | 1.19 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.68 ms | 1.23 ms |
| memtable.linear.writeAndRerun10Subs | 0.63 ms | 0.99 ms | 1.25 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.64 ms | 1.01 ms | 1.27 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.35 ms | 0.41 ms | 0.5 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.43 ms | 0.44 ms |
| flushed.fullTextTop20 | 0.44 ms | 0.62 ms | 0.73 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.07 ms |
| flushed.linearGroupPage100of500 | 0.46 ms | 2.3 ms | 2.38 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1.13 ms | 1.34 ms |
| flushed.writeAndRerun10Subs | 0.33 ms | 1.08 ms | 1.69 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.35 ms | 1.1 ms | 1.73 ms |
| flushed.linear.writeAndRerun10Subs | 0.77 ms | 1.12 ms | 1.45 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.79 ms | 1.14 ms | 1.49 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 587.5 ms | 8.21 ms | 166 | 88 |
| checkpoint | 16.3 ms | 2.9 ms | 8 | 5 |
| evict5000Flushed | 325.2 ms | 8.7 ms | 85 | 51 |
| indexMerge | 140.6 ms | 2.08 ms | 43 | 22 |
| compaction | 441 ms | 3.39 ms | 124 | 63 |
| hydrate50k | 948.3 ms | 7.8 ms | 161 | 125 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.77 ms | 3.09 ms | 0.41 ms | 0.51 ms |
| after evict5000Flushed | 0.49 ms | 7.34 ms | 0.36 ms | 4.55 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.1,"applyServerBatch":2,"liveTakeUpdate":6.2,"step.flush":3.7,"phase.flush.rows":3.7,"phase.flush.file":3.2,"phase.flush.seal":1.1,"phase.flush.publish->done":0.7,"reclaimStep":2.6,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.6,"step.evict":4.4,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.8,"phase.evict.publish->done":4.4,"step.indexMerge":5.4,"phase.index_merge":5.4,"phase.index_merge->done":3,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":1.7}

Job steps taken: {"flush":485,"checkpoint":5,"evict":137,"indexMerge":121,"compact":57}
