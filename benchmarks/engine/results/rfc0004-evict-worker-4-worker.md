# Engine host worker latency: rfc0004-evict-worker-4

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 463 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.27 ms | 0.29 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.29 ms | 0.78 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.88 ms | 1.16 ms |
| memtable.fullTextTop20 | 0.33 ms | 0.5 ms | 1.5 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.1 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.81 ms | 1.66 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.09 ms | 0.17 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.73 ms | 0.77 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.81 ms | 1.59 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.88 ms | 1.63 ms |
| memtable.linear.writeAndRerun10Subs | 0.65 ms | 1.07 ms | 1.34 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.67 ms | 1.09 ms | 1.36 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.41 ms | 0.43 ms |
| flushed.listSorted50of2500 | 0.41 ms | 0.44 ms | 0.46 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.58 ms | 0.74 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.44 ms | 1.94 ms | 1.95 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1.06 ms | 1.19 ms |
| flushed.writeAndRerun10Subs | 0.28 ms | 1.39 ms | 2.11 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.3 ms | 1.41 ms | 2.15 ms |
| flushed.linear.writeAndRerun10Subs | 0.74 ms | 1.11 ms | 1.41 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.75 ms | 1.14 ms | 1.44 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 602.7 ms | 5.85 ms | 172 | 91 |
| checkpoint | 10.3 ms | 2.94 ms | 7 | 4 |
| evict5000Flushed | 296.8 ms | 5.46 ms | 83 | 44 |
| indexMerge | 138.2 ms | 3.83 ms | 41 | 21 |
| compaction | 416.4 ms | 3.7 ms | 113 | 59 |
| hydrate50k | 979 ms | 6.08 ms | 165 | 129 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.67 ms | 2.24 ms | 0.37 ms | 0.55 ms |
| after evict5000Flushed | 0.43 ms | 2.13 ms | 0.38 ms | 0.59 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":58.8,"applyServerBatch":2,"liveTakeUpdate":7.5,"step.flush":3.7,"phase.flush.rows":3.7,"phase.flush.file":3.3,"phase.flush.seal":3.2,"phase.flush.warm":1.1,"phase.flush.publish->done":0.8,"reclaimStep":2.9,"step.checkpoint":3.2,"phase.checkpoint":3,"phase.checkpoint->done":3.2,"step.evict":3.5,"phase.evict.scan":3.2,"phase.evict.removals":3,"phase.evict.file":1.9,"phase.evict.publish->done":3.5,"step.indexMerge":5.2,"phase.index_merge":5.2,"phase.index_merge->done":2.4,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":3.1}

Job steps taken: {"flush":500,"checkpoint":3,"evict":137,"indexMerge":117,"compact":60}
