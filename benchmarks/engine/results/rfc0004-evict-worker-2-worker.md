# Engine host worker latency: rfc0004-evict-worker-2

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 453 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.21 ms | 0.3 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.32 ms | 0.69 ms |
| memtable.listSorted50of2500 | 0.31 ms | 0.96 ms | 1.04 ms |
| memtable.fullTextTop20 | 0.32 ms | 0.47 ms | 1.42 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.1 ms |
| memtable.linearGroupPage100of500 | 0.47 ms | 0.76 ms | 0.95 ms |
| memtable.linearGroupCount500 | 0.04 ms | 0.08 ms | 0.17 ms |
| memtable.linearSearchPrefix100 | 0.16 ms | 0.73 ms | 1.11 ms |
| memtable.writeAndRerun10Subs | 0.17 ms | 0.69 ms | 0.99 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.19 ms | 0.71 ms | 1.01 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 1.07 ms | 1.26 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 1.09 ms | 1.29 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.42 ms | 0.43 ms |
| flushed.listSorted50of2500 | 0.42 ms | 0.44 ms | 0.46 ms |
| flushed.fullTextTop20 | 0.42 ms | 0.57 ms | 0.69 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.09 ms |
| flushed.linearGroupPage100of500 | 0.43 ms | 1.93 ms | 1.95 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.08 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.95 ms | 1.27 ms |
| flushed.writeAndRerun10Subs | 0.29 ms | 1.36 ms | 2.34 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.31 ms | 1.38 ms | 2.79 ms |
| flushed.linear.writeAndRerun10Subs | 0.74 ms | 1.07 ms | 1.33 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.75 ms | 1.09 ms | 1.36 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 602.6 ms | 8.09 ms | 172 | 90 |
| checkpoint | 10.2 ms | 3.17 ms | 7 | 4 |
| evict5000Flushed | 293.4 ms | 5.15 ms | 83 | 44 |
| indexMerge | 135.6 ms | 4.24 ms | 40 | 21 |
| compaction | 415.1 ms | 3.62 ms | 113 | 58 |
| hydrate50k | 967.7 ms | 6.09 ms | 164 | 128 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.67 ms | 2.69 ms | 0.38 ms | 0.53 ms |
| after evict5000Flushed | 0.48 ms | 2.18 ms | 0.44 ms | 0.54 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57,"applyServerBatch":0.8,"liveTakeUpdate":6,"step.flush":3.5,"phase.flush.rows":3.5,"phase.flush.file":3.3,"phase.flush.seal":3.1,"phase.flush.warm":0.6,"phase.flush.publish->done":0.8,"reclaimStep":2.9,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":3,"step.evict":3.5,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":2,"phase.evict.publish->done":3.5,"step.indexMerge":5.6,"phase.index_merge":5.6,"phase.index_merge->done":1.5,"step.compact":3.2,"phase.compact":3.2,"phase.compact->done":3}

Job steps taken: {"flush":535,"checkpoint":3,"evict":136,"indexMerge":136,"compact":59}
