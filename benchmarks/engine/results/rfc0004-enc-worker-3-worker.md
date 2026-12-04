# Engine host worker latency: rfc0004-enc-worker-3

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 473 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.24 ms | 0.34 ms |
| memtable.listUnsorted50of2500 | 0.23 ms | 0.31 ms | 0.77 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.8 ms | 1.08 ms |
| memtable.fullTextTop20 | 0.34 ms | 0.47 ms | 1.37 ms |
| memtable.point | 0.04 ms | 0.08 ms | 0.21 ms |
| memtable.linearGroupPage100of500 | 0.45 ms | 0.77 ms | 0.92 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.09 ms | 0.17 ms |
| memtable.linearSearchPrefix100 | 0.16 ms | 0.73 ms | 1.02 ms |
| memtable.writeAndRerun10Subs | 0.17 ms | 0.67 ms | 1.04 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.19 ms | 0.68 ms | 1.07 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 1 ms | 1.2 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.65 ms | 1.02 ms | 1.22 ms |
| flushed.count2500 | 0.05 ms | 0.07 ms | 0.08 ms |
| flushed.listUnsorted50of2500 | 0.36 ms | 0.39 ms | 0.4 ms |
| flushed.listSorted50of2500 | 0.41 ms | 0.47 ms | 0.47 ms |
| flushed.fullTextTop20 | 0.44 ms | 0.62 ms | 0.79 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.11 ms |
| flushed.linearGroupPage100of500 | 0.43 ms | 1.92 ms | 1.93 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.06 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.97 ms | 1.25 ms |
| flushed.writeAndRerun10Subs | 0.28 ms | 1.33 ms | 1.84 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.29 ms | 1.35 ms | 1.87 ms |
| flushed.linear.writeAndRerun10Subs | 0.75 ms | 1.13 ms | 1.4 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.76 ms | 1.14 ms | 1.42 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 610.4 ms | 7.95 ms | 178 | 92 |
| checkpoint | 10.2 ms | 2.82 ms | 7 | 4 |
| evict5000Flushed | 301.8 ms | 5.9 ms | 84 | 45 |
| indexMerge | 143.3 ms | 2.64 ms | 43 | 22 |
| compaction | 308.4 ms | 3.37 ms | 90 | 46 |
| hydrate50k | 1009.1 ms | 5.7 ms | 168 | 133 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.74 ms | 2.54 ms | 0.41 ms | 0.56 ms |
| after evict5000Flushed | 0.46 ms | 2.14 ms | 0.43 ms | 0.56 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":59.2,"applyServerBatch":1,"liveTakeUpdate":5.5,"step.flush":3.6,"phase.flush.rows":3.6,"phase.flush.file":3.4,"phase.flush.seal":3.1,"phase.flush.warm":0.5,"phase.flush.publish->done":0.7,"reclaimStep":2.9,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":2.9,"step.evict":4.1,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":1.9,"phase.evict.publish->done":4.1,"step.indexMerge":5.3,"phase.index_merge":5.3,"phase.index_merge->done":2.9,"step.compact":3.2,"phase.compact":3.1,"phase.compact->done":3.2}

Job steps taken: {"flush":511,"checkpoint":3,"evict":140,"indexMerge":92,"compact":60}
