# Engine host worker latency: rfc0004-tail-worker-3

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 459 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.28 ms | 0.43 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.33 ms | 0.35 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.44 ms | 2.48 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.49 ms | 1.04 ms |
| memtable.point | 0.04 ms | 0.04 ms | 0.09 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.79 ms | 1.47 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.07 ms | 0.09 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.73 ms | 0.75 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.86 ms | 1.87 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.92 ms | 1.91 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 1.04 ms | 1.29 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 1.05 ms | 1.31 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.41 ms | 0.45 ms |
| flushed.listSorted50of2500 | 0.42 ms | 0.46 ms | 0.47 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.62 ms | 0.73 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.46 ms | 1.92 ms | 2.01 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.94 ms | 1.2 ms |
| flushed.writeAndRerun10Subs | 0.28 ms | 1.35 ms | 1.92 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.3 ms | 1.37 ms | 1.96 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.12 ms | 1.33 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.76 ms | 1.14 ms | 1.37 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 609.8 ms | 4.01 ms | 176 | 92 |
| checkpoint | 10.6 ms | 2.98 ms | 7 | 4 |
| evict5000Flushed | 298.2 ms | 3.35 ms | 84 | 43 |
| indexMerge | 141.4 ms | 3.73 ms | 42 | 21 |
| compaction | 423.1 ms | 3.06 ms | 115 | 59 |
| hydrate50k | 1022.1 ms | 5.92 ms | 178 | 136 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.67 ms | 2.23 ms | 0.36 ms | 0.54 ms |
| after evict5000Flushed | 0.45 ms | 2.15 ms | 0.41 ms | 0.57 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.6,"applyServerBatch":2,"liveTakeUpdate":6.1,"step.flush":3.9,"phase.flush.rows":3.9,"phase.flush.file":3.4,"phase.flush.seal":3.1,"phase.flush.warm":3.1,"phase.flush.lists":2.9,"phase.flush.publish->done":0.8,"reclaimStep":2.9,"step.checkpoint":3.2,"phase.checkpoint":3,"phase.checkpoint->done":3.2,"step.evict":3.5,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.9,"phase.evict.publish->done":3.5,"step.indexMerge":5.3,"phase.index_merge":5.3,"phase.index_merge->done":2.8,"phase.flush.lists->done":0.5,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":0.8}

Job steps taken: {"flush":518,"checkpoint":3,"evict":139,"indexMerge":119,"compact":61}
