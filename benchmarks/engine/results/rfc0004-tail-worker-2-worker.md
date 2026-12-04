# Engine host worker latency: rfc0004-tail-worker-2

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 454 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.21 ms | 0.38 ms |
| memtable.listUnsorted50of2500 | 0.25 ms | 0.32 ms | 0.7 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.92 ms | 1 ms |
| memtable.fullTextTop20 | 0.33 ms | 0.49 ms | 1.12 ms |
| memtable.point | 0.04 ms | 0.06 ms | 0.13 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.8 ms | 0.87 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.09 ms | 0.18 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.75 ms | 0.78 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.87 ms | 1.71 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.95 ms | 1.75 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 1.08 ms | 1.22 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 1.1 ms | 1.26 ms |
| flushed.count2500 | 0.05 ms | 0.07 ms | 0.09 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.4 ms | 0.44 ms |
| flushed.listSorted50of2500 | 0.41 ms | 0.45 ms | 0.46 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.63 ms | 0.78 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.44 ms | 1.93 ms | 2.04 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.08 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.92 ms | 1.26 ms |
| flushed.writeAndRerun10Subs | 0.27 ms | 1.32 ms | 1.91 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.3 ms | 1.33 ms | 1.94 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.12 ms | 1.38 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.14 ms | 1.42 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 607 ms | 3.72 ms | 175 | 90 |
| checkpoint | 10.5 ms | 3.2 ms | 7 | 4 |
| evict5000Flushed | 299.1 ms | 4.65 ms | 83 | 45 |
| indexMerge | 140.7 ms | 4.33 ms | 42 | 22 |
| compaction | 300 ms | 3.63 ms | 86 | 44 |
| hydrate50k | 1015.1 ms | 5.75 ms | 176 | 134 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.66 ms | 1.63 ms | 0.4 ms | 0.54 ms |
| after evict5000Flushed | 0.45 ms | 2.16 ms | 0.42 ms | 0.55 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.2,"applyServerBatch":2,"liveTakeUpdate":6.5,"step.flush":3.3,"phase.flush.rows":3.1,"phase.flush.file":3.3,"phase.flush.seal":3.1,"phase.flush.warm":3.1,"phase.flush.lists":2.8,"phase.flush.publish->done":0.8,"reclaimStep":2.9,"step.checkpoint":3.2,"phase.checkpoint":3,"phase.checkpoint->done":3.2,"step.evict":3.6,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.9,"phase.evict.publish->done":3.6,"step.indexMerge":5.7,"phase.index_merge":5.7,"phase.index_merge->done":3,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":3.1,"phase.flush.lists->done":0.5}

Job steps taken: {"flush":516,"checkpoint":3,"evict":139,"indexMerge":91,"compact":60}
