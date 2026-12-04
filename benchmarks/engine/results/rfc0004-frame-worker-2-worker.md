# Engine host worker latency: rfc0004-frame-worker-2

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 462 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.27 ms | 0.34 ms |
| memtable.listUnsorted50of2500 | 0.22 ms | 0.35 ms | 0.55 ms |
| memtable.listSorted50of2500 | 0.26 ms | 0.3 ms | 0.32 ms |
| memtable.fullTextTop20 | 0.36 ms | 0.53 ms | 1.68 ms |
| memtable.point | 0.04 ms | 0.06 ms | 0.12 ms |
| memtable.linearGroupPage100of500 | 0.44 ms | 0.71 ms | 0.76 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.12 ms | 0.81 ms |
| memtable.linearSearchPrefix100 | 0.14 ms | 0.72 ms | 2.07 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.63 ms | 1.18 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.77 ms | 1.21 ms |
| memtable.linear.writeAndRerun10Subs | 0.62 ms | 1.01 ms | 1.18 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.63 ms | 1.03 ms | 1.21 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.35 ms | 0.39 ms | 0.39 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.43 ms | 0.46 ms |
| flushed.fullTextTop20 | 0.45 ms | 0.6 ms | 0.75 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.45 ms | 2.22 ms | 2.37 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1.06 ms | 1.32 ms |
| flushed.writeAndRerun10Subs | 0.32 ms | 1.11 ms | 1.64 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.34 ms | 1.14 ms | 1.67 ms |
| flushed.linear.writeAndRerun10Subs | 0.77 ms | 1.16 ms | 1.27 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.78 ms | 1.2 ms | 1.44 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 587.7 ms | 8.57 ms | 170 | 89 |
| checkpoint | 15.1 ms | 3.01 ms | 8 | 5 |
| evict5000Flushed | 317.9 ms | 8.09 ms | 84 | 48 |
| indexMerge | 140 ms | 2.16 ms | 43 | 22 |
| compaction | 313 ms | 3.21 ms | 93 | 47 |
| hydrate50k | 922.1 ms | 5.93 ms | 160 | 124 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.65 ms | 2.97 ms | 0.35 ms | 0.49 ms |
| after evict5000Flushed | 0.42 ms | 6.31 ms | 0.37 ms | 3.6 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.6,"applyServerBatch":2.5,"liveTakeUpdate":5.6,"step.flush":4.2,"phase.flush.rows":4.2,"phase.flush.file":3.3,"phase.flush.seal":1.1,"phase.flush.publish->done":0.8,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.3,"step.evict":3.9,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.5,"phase.evict.publish->done":3.9,"step.indexMerge":4,"phase.index_merge":4,"phase.index_merge->done":1.9,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":2.4}

Job steps taken: {"flush":452,"checkpoint":5,"evict":138,"indexMerge":61,"compact":57}
