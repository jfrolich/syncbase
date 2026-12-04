# Engine host worker latency: rfc0004-evict-worker-5

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 459 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.3 ms | 0.38 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.31 ms | 0.68 ms |
| memtable.listSorted50of2500 | 0.29 ms | 0.4 ms | 1.03 ms |
| memtable.fullTextTop20 | 0.33 ms | 0.48 ms | 1.46 ms |
| memtable.point | 0.04 ms | 0.06 ms | 0.11 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.78 ms | 1.25 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.1 ms | 0.16 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.73 ms | 0.77 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.87 ms | 1.82 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.92 ms | 1.86 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 1.08 ms | 1.23 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 1.1 ms | 1.25 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.4 ms | 0.42 ms |
| flushed.listSorted50of2500 | 0.42 ms | 0.45 ms | 0.46 ms |
| flushed.fullTextTop20 | 0.42 ms | 0.61 ms | 0.71 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.09 ms |
| flushed.linearGroupPage100of500 | 0.43 ms | 1.89 ms | 1.91 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.96 ms | 1.17 ms |
| flushed.writeAndRerun10Subs | 0.3 ms | 1.35 ms | 1.92 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.31 ms | 1.36 ms | 1.95 ms |
| flushed.linear.writeAndRerun10Subs | 0.74 ms | 1.12 ms | 1.38 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.75 ms | 1.14 ms | 1.42 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 600.9 ms | 6.46 ms | 174 | 91 |
| checkpoint | 10.6 ms | 2.86 ms | 7 | 4 |
| evict5000Flushed | 295.5 ms | 5.39 ms | 83 | 44 |
| indexMerge | 137.9 ms | 3.9 ms | 41 | 21 |
| compaction | 426.1 ms | 3.27 ms | 115 | 61 |
| hydrate50k | 985.1 ms | 5.84 ms | 166 | 128 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.69 ms | 2.95 ms | 0.41 ms | 0.55 ms |
| after evict5000Flushed | 0.44 ms | 2.2 ms | 0.43 ms | 0.56 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.2,"applyServerBatch":1.9,"liveTakeUpdate":6.2,"step.flush":3.6,"phase.flush.rows":3.6,"phase.flush.file":3.4,"phase.flush.seal":3.1,"phase.flush.warm":0.6,"phase.flush.publish->done":0.8,"reclaimStep":2.8,"step.checkpoint":3.5,"phase.checkpoint":3,"phase.checkpoint->done":3.5,"step.evict":3.5,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.9,"phase.evict.publish->done":3.5,"step.indexMerge":5.2,"phase.index_merge":5.2,"phase.index_merge->done":3,"step.compact":3.2,"phase.compact":3.2,"phase.compact->done":0.4}

Job steps taken: {"flush":534,"checkpoint":3,"evict":136,"indexMerge":138,"compact":61}
