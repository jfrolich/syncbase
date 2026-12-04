# Engine host worker latency: rfc0004-frame-worker-4

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 464 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.19 ms | 0.34 ms |
| memtable.listUnsorted50of2500 | 0.23 ms | 0.33 ms | 0.72 ms |
| memtable.listSorted50of2500 | 0.26 ms | 0.3 ms | 0.34 ms |
| memtable.fullTextTop20 | 0.38 ms | 0.6 ms | 1.17 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.11 ms |
| memtable.linearGroupPage100of500 | 0.43 ms | 0.74 ms | 0.76 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.18 ms | 0.82 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.75 ms | 1.16 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.64 ms | 1.28 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.72 ms | 1.33 ms |
| memtable.linear.writeAndRerun10Subs | 0.61 ms | 0.97 ms | 1.07 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.63 ms | 0.99 ms | 1.1 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.41 ms | 0.75 ms |
| flushed.listSorted50of2500 | 0.4 ms | 0.44 ms | 0.46 ms |
| flushed.fullTextTop20 | 0.44 ms | 0.62 ms | 0.75 ms |
| flushed.point | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.linearGroupPage100of500 | 0.46 ms | 2.21 ms | 2.37 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 1.02 ms | 1.33 ms |
| flushed.writeAndRerun10Subs | 0.32 ms | 1.08 ms | 1.57 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.34 ms | 1.1 ms | 1.61 ms |
| flushed.linear.writeAndRerun10Subs | 0.77 ms | 1.11 ms | 1.36 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.78 ms | 1.13 ms | 1.38 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 583.5 ms | 8.98 ms | 166 | 88 |
| checkpoint | 14.9 ms | 2.95 ms | 8 | 5 |
| evict5000Flushed | 317.4 ms | 8.14 ms | 84 | 48 |
| indexMerge | 138.4 ms | 2.01 ms | 43 | 22 |
| compaction | 321.1 ms | 3 ms | 95 | 49 |
| hydrate50k | 947.2 ms | 5.99 ms | 162 | 128 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.66 ms | 3.82 ms | 0.35 ms | 0.57 ms |
| after evict5000Flushed | 0.41 ms | 7.4 ms | 0.38 ms | 4.36 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":57.6,"applyServerBatch":1.9,"liveTakeUpdate":6,"step.flush":3.6,"phase.flush.rows":3.6,"phase.flush.file":3.3,"phase.flush.seal":1.3,"phase.flush.publish->done":0.7,"reclaimStep":2.5,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":0.4,"step.evict":4,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.7,"phase.evict.publish->done":4,"step.indexMerge":5.2,"phase.index_merge":5.2,"phase.index_merge->done":2,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":1.7}

Job steps taken: {"flush":490,"checkpoint":5,"evict":136,"indexMerge":93,"compact":57}
