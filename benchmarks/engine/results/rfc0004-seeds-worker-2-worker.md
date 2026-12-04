# Engine host worker latency: rfc0004-seeds-worker-2

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 439 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.23 ms | 0.38 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.76 ms | 0.94 ms |
| memtable.listSorted50of2500 | 0.29 ms | 0.37 ms | 0.47 ms |
| memtable.fullTextTop20 | 0.32 ms | 0.47 ms | 1.69 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.13 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.96 ms | 0.97 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.1 ms | 0.17 ms |
| memtable.linearSearchPrefix100 | 0.14 ms | 0.64 ms | 1.38 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.64 ms | 1.19 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.7 ms | 1.23 ms |
| memtable.linear.writeAndRerun10Subs | 0.59 ms | 1.08 ms | 1.25 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.6 ms | 1.1 ms | 1.28 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.6 ms | 0.83 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.43 ms | 0.44 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.59 ms | 0.69 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.linearGroupPage100of500 | 0.45 ms | 2.07 ms | 2.11 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.06 ms | 0.11 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.98 ms | 1.3 ms |
| flushed.writeAndRerun10Subs | 0.32 ms | 1.06 ms | 1.58 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.33 ms | 1.09 ms | 1.61 ms |
| flushed.linear.writeAndRerun10Subs | 0.72 ms | 1.09 ms | 1.31 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.73 ms | 1.11 ms | 1.34 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 560 ms | 7.24 ms | 162 | 86 |
| checkpoint | 15.1 ms | 3.21 ms | 8 | 5 |
| evict5000Flushed | 310.3 ms | 6.15 ms | 82 | 47 |
| indexMerge | 134.8 ms | 1.86 ms | 42 | 21 |
| compaction | 423.8 ms | 3.78 ms | 116 | 61 |
| hydrate50k | 927 ms | 7.06 ms | 160 | 123 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.7 ms | 3.04 ms | 0.43 ms | 0.53 ms |
| after evict5000Flushed | 0.41 ms | 6.17 ms | 0.38 ms | 4.4 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":55.5,"applyServerBatch":2,"liveTakeUpdate":5.8,"step.flush":3.2,"phase.flush.rows":3.2,"phase.flush.file":3.2,"phase.flush.seal":3.1,"phase.flush.publish->done":0.5,"reclaimStep":2.4,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.5,"phase.flush.warm->done":0.8,"step.evict":3.9,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":2.7,"phase.evict.publish->done":3.9,"step.indexMerge":5.5,"phase.index_merge":5.5,"phase.index_merge->done":2.8,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":2.2}

Job steps taken: {"flush":502,"checkpoint":5,"evict":134,"indexMerge":133,"compact":56}
