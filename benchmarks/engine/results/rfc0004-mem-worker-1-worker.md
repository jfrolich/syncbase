# Engine host worker latency: rfc0004-mem-worker-1

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 449 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.14 ms | 1.05 ms |
| memtable.listUnsorted50of2500 | 0.22 ms | 0.34 ms | 0.61 ms |
| memtable.listSorted50of2500 | 0.26 ms | 0.29 ms | 0.31 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.55 ms | 0.88 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.09 ms |
| memtable.linearGroupPage100of500 | 0.49 ms | 0.93 ms | 1.14 ms |
| memtable.linearGroupCount500 | 0.04 ms | 0.09 ms | 0.17 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.74 ms | 1.23 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.62 ms | 1.25 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.68 ms | 1.34 ms |
| memtable.linear.writeAndRerun10Subs | 0.61 ms | 0.97 ms | 1.09 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.62 ms | 0.99 ms | 1.12 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.35 ms | 0.43 ms | 0.47 ms |
| flushed.listSorted50of2500 | 0.39 ms | 0.43 ms | 0.44 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.61 ms | 0.72 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.09 ms |
| flushed.linearGroupPage100of500 | 0.47 ms | 2.19 ms | 2.23 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1.09 ms | 1.33 ms |
| flushed.writeAndRerun10Subs | 0.31 ms | 1.08 ms | 1.59 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.32 ms | 1.1 ms | 1.62 ms |
| flushed.linear.writeAndRerun10Subs | 0.76 ms | 1.14 ms | 1.25 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.15 ms | 1.27 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 577.1 ms | 7.75 ms | 166 | 88 |
| checkpoint | 14.8 ms | 2.92 ms | 8 | 4 |
| evict5000Flushed | 309.9 ms | 6.92 ms | 83 | 48 |
| indexMerge | 136.6 ms | 1.89 ms | 42 | 22 |
| compaction | 432 ms | 3.15 ms | 119 | 62 |
| hydrate50k | 914.3 ms | 5.9 ms | 160 | 122 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.7 ms | 3.73 ms | 0.33 ms | 0.57 ms |
| after evict5000Flushed | 0.41 ms | 7.3 ms | 0.36 ms | 4.55 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":56.7,"applyServerBatch":2.2,"liveTakeUpdate":5.6,"step.flush":3.4,"phase.flush.rows":3.4,"phase.flush.file":3.4,"phase.flush.seal":1.1,"phase.flush.publish->done":0.7,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.3,"step.evict":3.8,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.3,"phase.evict.publish->done":3.8,"step.indexMerge":5.3,"phase.index_merge":5.3,"phase.index_merge->done":2.9,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":1.1}

Job steps taken: {"flush":508,"checkpoint":5,"evict":134,"indexMerge":140,"compact":56}
