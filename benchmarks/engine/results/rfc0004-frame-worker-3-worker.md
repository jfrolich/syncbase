# Engine host worker latency: rfc0004-frame-worker-3

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 462 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.25 ms | 0.68 ms |
| memtable.listUnsorted50of2500 | 0.22 ms | 0.29 ms | 0.41 ms |
| memtable.listSorted50of2500 | 0.26 ms | 0.31 ms | 0.34 ms |
| memtable.fullTextTop20 | 0.36 ms | 0.52 ms | 1.4 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.12 ms |
| memtable.linearGroupPage100of500 | 0.45 ms | 0.73 ms | 1.11 ms |
| memtable.linearGroupCount500 | 0.04 ms | 0.13 ms | 0.19 ms |
| memtable.linearSearchPrefix100 | 0.17 ms | 0.88 ms | 0.9 ms |
| memtable.writeAndRerun10Subs | 0.21 ms | 0.65 ms | 1.04 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.23 ms | 0.7 ms | 1.1 ms |
| memtable.linear.writeAndRerun10Subs | 0.78 ms | 1.65 ms | 2.42 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.82 ms | 1.9 ms | 3.25 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.listUnsorted50of2500 | 0.35 ms | 0.4 ms | 0.48 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.46 ms | 0.48 ms |
| flushed.fullTextTop20 | 0.45 ms | 0.62 ms | 0.7 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.linearGroupPage100of500 | 0.5 ms | 2.24 ms | 2.33 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.18 ms | 1.14 ms | 1.35 ms |
| flushed.writeAndRerun10Subs | 0.32 ms | 1.11 ms | 1.54 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.35 ms | 1.13 ms | 1.58 ms |
| flushed.linear.writeAndRerun10Subs | 0.78 ms | 1.13 ms | 1.44 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.8 ms | 1.14 ms | 1.46 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 609.7 ms | 9.41 ms | 170 | 91 |
| checkpoint | 16.5 ms | 2.86 ms | 8 | 5 |
| evict5000Flushed | 320.6 ms | 7.85 ms | 84 | 50 |
| indexMerge | 141.7 ms | 2.51 ms | 43 | 22 |
| compaction | 446 ms | 3.23 ms | 125 | 64 |
| hydrate50k | 976.4 ms | 9.41 ms | 165 | 128 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.85 ms | 3.79 ms | 0.41 ms | 0.56 ms |
| after evict5000Flushed | 0.43 ms | 7.44 ms | 0.4 ms | 4.61 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.2,"applyServerBatch":1.8,"liveTakeUpdate":5.6,"step.flush":4,"phase.flush.rows":4,"phase.flush.file":3.6,"phase.flush.seal":1.2,"phase.flush.publish->done":0.8,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":1.7,"step.evict":4.1,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.7,"phase.evict.publish->done":4.1,"step.indexMerge":5.4,"phase.index_merge":5.4,"phase.index_merge->done":1.9,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":1.8}

Job steps taken: {"flush":530,"checkpoint":5,"evict":137,"indexMerge":142,"compact":58}
