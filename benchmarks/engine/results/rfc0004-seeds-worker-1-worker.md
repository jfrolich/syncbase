# Engine host worker latency: rfc0004-seeds-worker-1

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 436 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.27 ms | 0.52 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.31 ms | 0.59 ms |
| memtable.listSorted50of2500 | 0.28 ms | 0.34 ms | 0.35 ms |
| memtable.fullTextTop20 | 0.35 ms | 0.48 ms | 1.82 ms |
| memtable.point | 0.04 ms | 0.06 ms | 0.1 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.87 ms | 1.12 ms |
| memtable.linearGroupCount500 | 0.04 ms | 0.08 ms | 0.18 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.64 ms | 0.7 ms |
| memtable.writeAndRerun10Subs | 0.2 ms | 0.61 ms | 1.27 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.22 ms | 0.76 ms | 1.4 ms |
| memtable.linear.writeAndRerun10Subs | 0.61 ms | 0.78 ms | 0.88 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.62 ms | 0.79 ms | 0.9 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.listUnsorted50of2500 | 0.35 ms | 0.4 ms | 0.43 ms |
| flushed.listSorted50of2500 | 0.39 ms | 0.41 ms | 0.43 ms |
| flushed.fullTextTop20 | 0.44 ms | 0.75 ms | 1.28 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.45 ms | 2.14 ms | 2.26 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.99 ms | 1.47 ms |
| flushed.writeAndRerun10Subs | 0.31 ms | 1.07 ms | 1.38 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.33 ms | 1.09 ms | 1.4 ms |
| flushed.linear.writeAndRerun10Subs | 0.76 ms | 1.11 ms | 1.4 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.13 ms | 1.42 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 557.9 ms | 7.67 ms | 161 | 85 |
| checkpoint | 14.6 ms | 3 ms | 8 | 4 |
| evict5000Flushed | 311 ms | 5.85 ms | 82 | 46 |
| indexMerge | 134.9 ms | 2.55 ms | 41 | 21 |
| compaction | 297.4 ms | 3.65 ms | 88 | 46 |
| hydrate50k | 906.6 ms | 6.9 ms | 158 | 120 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.77 ms | 2.36 ms | 0.37 ms | 0.56 ms |
| after evict5000Flushed | 0.45 ms | 6.83 ms | 0.37 ms | 3.3 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":55.6,"applyServerBatch":2,"liveTakeUpdate":4.8,"step.flush":3.3,"phase.flush.rows":3.3,"phase.flush.file":3.2,"phase.flush.seal":3.1,"phase.flush.publish->done":0.8,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":3,"phase.flush.warm":0.3,"step.evict":4.1,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":2.7,"phase.evict.publish->done":4.1,"step.indexMerge":5.5,"phase.index_merge":5.5,"phase.index_merge->done":3,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":2.2}

Job steps taken: {"flush":467,"checkpoint":4,"evict":133,"indexMerge":85,"compact":56}
