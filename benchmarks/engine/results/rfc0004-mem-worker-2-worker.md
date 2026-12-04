# Engine host worker latency: rfc0004-mem-worker-2

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 452 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.25 ms | 0.3 ms |
| memtable.listUnsorted50of2500 | 0.22 ms | 0.32 ms | 0.7 ms |
| memtable.listSorted50of2500 | 0.25 ms | 0.31 ms | 0.31 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.5 ms | 1.13 ms |
| memtable.point | 0.04 ms | 0.06 ms | 0.07 ms |
| memtable.linearGroupPage100of500 | 0.48 ms | 0.83 ms | 0.97 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.1 ms | 0.18 ms |
| memtable.linearSearchPrefix100 | 0.14 ms | 0.75 ms | 1.09 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.7 ms | 1.47 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.76 ms | 1.52 ms |
| memtable.linear.writeAndRerun10Subs | 0.6 ms | 0.95 ms | 1.1 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.61 ms | 0.98 ms | 1.12 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.listUnsorted50of2500 | 0.34 ms | 0.44 ms | 0.89 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.42 ms | 0.43 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.62 ms | 0.75 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.12 ms |
| flushed.linearGroupPage100of500 | 0.47 ms | 2.18 ms | 2.23 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.09 ms |
| flushed.linearSearchPrefix100 | 0.18 ms | 1.08 ms | 1.27 ms |
| flushed.writeAndRerun10Subs | 0.32 ms | 1.07 ms | 1.59 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.34 ms | 1.09 ms | 1.62 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.12 ms | 1.28 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.76 ms | 1.14 ms | 1.3 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 567.5 ms | 6.75 ms | 163 | 86 |
| checkpoint | 15.4 ms | 3.09 ms | 8 | 5 |
| evict5000Flushed | 313 ms | 7.44 ms | 82 | 48 |
| indexMerge | 139.6 ms | 2 ms | 43 | 22 |
| compaction | 317.4 ms | 2.78 ms | 94 | 48 |
| hydrate50k | 931.9 ms | 5.82 ms | 161 | 126 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.71 ms | 2.99 ms | 0.35 ms | 0.49 ms |
| after evict5000Flushed | 0.47 ms | 7.15 ms | 0.37 ms | 4.32 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":56.3,"applyServerBatch":2,"liveTakeUpdate":5.3,"step.flush":3.3,"phase.flush.rows":3.3,"phase.flush.file":3.3,"phase.flush.seal":1.9,"phase.flush.publish->done":0.7,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.6,"step.evict":3.8,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.4,"phase.evict.publish->done":3.8,"step.indexMerge":4.9,"phase.index_merge":4.9,"phase.index_merge->done":2.3,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":2.7}

Job steps taken: {"flush":480,"checkpoint":5,"evict":135,"indexMerge":93,"compact":56}
