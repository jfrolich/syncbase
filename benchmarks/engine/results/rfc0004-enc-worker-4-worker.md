# Engine host worker latency: rfc0004-enc-worker-4

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 478 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.27 ms | 0.38 ms |
| memtable.listUnsorted50of2500 | 0.23 ms | 0.33 ms | 0.64 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.85 ms | 1 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.47 ms | 1.51 ms |
| memtable.point | 0.04 ms | 0.07 ms | 0.1 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.87 ms | 0.97 ms |
| memtable.linearGroupCount500 | 0.04 ms | 0.09 ms | 0.17 ms |
| memtable.linearSearchPrefix100 | 0.16 ms | 0.79 ms | 1.13 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.83 ms | 1.61 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.88 ms | 1.64 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 1.07 ms | 1.37 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 1.09 ms | 1.42 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.41 ms | 0.44 ms |
| flushed.listSorted50of2500 | 0.42 ms | 0.44 ms | 0.48 ms |
| flushed.fullTextTop20 | 0.42 ms | 0.59 ms | 0.73 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.09 ms |
| flushed.linearGroupPage100of500 | 0.47 ms | 1.94 ms | 1.97 ms |
| flushed.linearGroupCount500 | 0.05 ms | 0.07 ms | 0.18 ms |
| flushed.linearSearchPrefix100 | 0.2 ms | 1.1 ms | 1.28 ms |
| flushed.writeAndRerun10Subs | 0.27 ms | 1.3 ms | 1.85 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.28 ms | 1.32 ms | 2.59 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.1 ms | 1.43 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.12 ms | 1.45 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 607.6 ms | 5.57 ms | 174 | 91 |
| checkpoint | 10 ms | 2.93 ms | 7 | 4 |
| evict5000Flushed | 301.9 ms | 8.68 ms | 83 | 45 |
| indexMerge | 139.8 ms | 2.32 ms | 42 | 21 |
| compaction | 424.6 ms | 3.19 ms | 115 | 60 |
| hydrate50k | 1025.7 ms | 5.92 ms | 170 | 135 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.68 ms | 2.31 ms | 0.41 ms | 0.59 ms |
| after evict5000Flushed | 0.46 ms | 2.14 ms | 0.44 ms | 0.77 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":59.8,"applyServerBatch":1.6,"liveTakeUpdate":5.4,"step.flush":3.5,"phase.flush.rows":3.5,"phase.flush.file":3.3,"phase.flush.seal":3,"phase.flush.warm":0.5,"phase.flush.publish->done":0.7,"reclaimStep":2.8,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":2.9,"step.evict":4.3,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.8,"phase.evict.publish->done":4.3,"step.indexMerge":5.2,"phase.index_merge":5.2,"phase.index_merge->done":1,"step.compact":3.3,"phase.compact":3.1,"phase.compact->done":3.3}

Job steps taken: {"flush":548,"checkpoint":3,"evict":140,"indexMerge":139,"compact":60}
