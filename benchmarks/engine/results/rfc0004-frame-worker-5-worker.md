# Engine host worker latency: rfc0004-frame-worker-5

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 460 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.11 ms | 0.91 ms |
| memtable.listUnsorted50of2500 | 0.22 ms | 0.38 ms | 0.39 ms |
| memtable.listSorted50of2500 | 0.27 ms | 0.29 ms | 0.31 ms |
| memtable.fullTextTop20 | 0.37 ms | 0.54 ms | 0.79 ms |
| memtable.point | 0.04 ms | 0.06 ms | 0.12 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.77 ms | 1.12 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.09 ms | 0.19 ms |
| memtable.linearSearchPrefix100 | 0.14 ms | 0.74 ms | 0.93 ms |
| memtable.writeAndRerun10Subs | 0.2 ms | 0.65 ms | 1.16 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.7 ms | 1.52 ms |
| memtable.linear.writeAndRerun10Subs | 0.62 ms | 1 ms | 1.15 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.63 ms | 1.01 ms | 1.17 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.35 ms | 0.41 ms | 0.48 ms |
| flushed.listSorted50of2500 | 0.39 ms | 0.44 ms | 0.45 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.61 ms | 0.72 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.47 ms | 2.27 ms | 2.29 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.18 ms | 1 ms | 1.3 ms |
| flushed.writeAndRerun10Subs | 0.31 ms | 1.08 ms | 1.77 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.33 ms | 1.09 ms | 1.81 ms |
| flushed.linear.writeAndRerun10Subs | 0.77 ms | 1.16 ms | 1.44 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.78 ms | 1.18 ms | 1.46 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 582.7 ms | 8.48 ms | 166 | 88 |
| checkpoint | 16.4 ms | 2.93 ms | 8 | 5 |
| evict5000Flushed | 319.8 ms | 8.04 ms | 84 | 48 |
| indexMerge | 139.7 ms | 3.82 ms | 42 | 22 |
| compaction | 321.5 ms | 2.87 ms | 95 | 49 |
| hydrate50k | 937.7 ms | 6.58 ms | 161 | 126 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.68 ms | 3.82 ms | 0.36 ms | 0.56 ms |
| after evict5000Flushed | 0.43 ms | 6.45 ms | 0.36 ms | 3.67 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.2,"applyServerBatch":2,"liveTakeUpdate":6,"step.flush":3.4,"phase.flush.rows":3.4,"phase.flush.file":3.3,"phase.flush.seal":1.2,"phase.flush.publish->done":0.7,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.6,"step.evict":4,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.5,"phase.evict.publish->done":4,"step.indexMerge":5.1,"phase.index_merge":5.1,"phase.index_merge->done":2.2,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":2.3}

Job steps taken: {"flush":487,"checkpoint":5,"evict":137,"indexMerge":93,"compact":57}
