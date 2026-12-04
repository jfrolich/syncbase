# Engine host worker latency: rfc0004-mem-worker-5

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 452 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.25 ms | 0.47 ms |
| memtable.listUnsorted50of2500 | 0.22 ms | 0.28 ms | 0.48 ms |
| memtable.listSorted50of2500 | 0.26 ms | 0.3 ms | 0.32 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.48 ms | 1.41 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.14 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.81 ms | 0.9 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.07 ms | 0.23 ms |
| memtable.linearSearchPrefix100 | 0.14 ms | 0.73 ms | 1 ms |
| memtable.writeAndRerun10Subs | 0.2 ms | 0.65 ms | 1.23 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.69 ms | 1.28 ms |
| memtable.linear.writeAndRerun10Subs | 0.6 ms | 0.97 ms | 1.14 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.61 ms | 0.99 ms | 1.16 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.34 ms | 0.41 ms | 0.46 ms |
| flushed.listSorted50of2500 | 0.39 ms | 0.42 ms | 0.45 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.61 ms | 0.69 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.linearGroupPage100of500 | 0.45 ms | 2.16 ms | 2.23 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.09 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1.05 ms | 1.29 ms |
| flushed.writeAndRerun10Subs | 0.33 ms | 1.07 ms | 1.73 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.34 ms | 1.09 ms | 1.77 ms |
| flushed.linear.writeAndRerun10Subs | 0.76 ms | 1.09 ms | 1.24 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.11 ms | 1.26 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 576.8 ms | 6.61 ms | 165 | 88 |
| checkpoint | 14.8 ms | 2.86 ms | 8 | 4 |
| evict5000Flushed | 309.8 ms | 8.4 ms | 81 | 47 |
| indexMerge | 140.8 ms | 2.63 ms | 43 | 22 |
| compaction | 436 ms | 3.36 ms | 121 | 62 |
| hydrate50k | 931.8 ms | 7.99 ms | 160 | 124 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.68 ms | 3.01 ms | 0.38 ms | 0.56 ms |
| after evict5000Flushed | 0.46 ms | 7.22 ms | 0.38 ms | 4.22 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":55.7,"applyServerBatch":2,"liveTakeUpdate":5.9,"step.flush":3.4,"phase.flush.rows":3.4,"phase.flush.file":3.4,"phase.flush.seal":1.1,"phase.flush.publish->done":0.7,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.2,"step.evict":3.7,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.3,"phase.evict.publish->done":3.7,"step.indexMerge":5.3,"phase.index_merge":5.3,"phase.index_merge->done":2.8,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":1.1}

Job steps taken: {"flush":511,"checkpoint":5,"evict":135,"indexMerge":139,"compact":57}
