# Engine host worker latency: rfc0004-enc-worker-2

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 475 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.26 ms | 0.32 ms |
| memtable.listUnsorted50of2500 | 0.23 ms | 0.32 ms | 0.68 ms |
| memtable.listSorted50of2500 | 0.29 ms | 0.44 ms | 2.66 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.52 ms | 0.91 ms |
| memtable.point | 0.04 ms | 0.07 ms | 0.12 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.79 ms | 0.95 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.07 ms | 0.2 ms |
| memtable.linearSearchPrefix100 | 0.16 ms | 0.74 ms | 1.18 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.86 ms | 1.65 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.88 ms | 1.69 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 1.04 ms | 1.19 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.65 ms | 1.07 ms | 1.23 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.41 ms | 0.42 ms |
| flushed.listSorted50of2500 | 0.41 ms | 0.45 ms | 0.47 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.61 ms | 0.7 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.11 ms |
| flushed.linearGroupPage100of500 | 0.44 ms | 1.94 ms | 1.98 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.06 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.94 ms | 1.25 ms |
| flushed.writeAndRerun10Subs | 0.29 ms | 1.35 ms | 1.91 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.31 ms | 1.37 ms | 1.94 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.12 ms | 1.4 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.76 ms | 1.15 ms | 1.46 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 614.8 ms | 8.11 ms | 176 | 93 |
| checkpoint | 10.3 ms | 2.97 ms | 7 | 4 |
| evict5000Flushed | 298.9 ms | 6.18 ms | 83 | 45 |
| indexMerge | 140.7 ms | 2.49 ms | 42 | 22 |
| compaction | 297.7 ms | 3.6 ms | 86 | 45 |
| hydrate50k | 1006.2 ms | 5.96 ms | 168 | 131 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.68 ms | 2.38 ms | 0.37 ms | 0.53 ms |
| after evict5000Flushed | 0.49 ms | 2.18 ms | 0.39 ms | 0.53 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":59.3,"applyServerBatch":2.5,"liveTakeUpdate":5.9,"step.flush":4.1,"phase.flush.rows":4.1,"phase.flush.file":3.2,"phase.flush.seal":3,"phase.flush.warm":0.5,"phase.flush.publish->done":0.8,"reclaimStep":3,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":3,"step.evict":4.2,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.8,"phase.evict.publish->done":4.2,"step.indexMerge":4.6,"phase.index_merge":4.6,"phase.index_merge->done":2.5,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":0.4}

Job steps taken: {"flush":510,"checkpoint":3,"evict":138,"indexMerge":88,"compact":61}
