# Engine host worker latency: rfc0004-evict-worker-3

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 458 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.14 ms | 0.34 ms |
| memtable.listUnsorted50of2500 | 0.25 ms | 0.35 ms | 0.77 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.89 ms | 0.99 ms |
| memtable.fullTextTop20 | 0.33 ms | 0.46 ms | 1.24 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.11 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.76 ms | 0.86 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.08 ms | 0.17 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.73 ms | 0.79 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.86 ms | 1.66 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.21 ms | 0.88 ms | 1.68 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 1.04 ms | 1.32 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 1.06 ms | 1.34 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.4 ms | 0.42 ms |
| flushed.listSorted50of2500 | 0.42 ms | 0.45 ms | 0.46 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.58 ms | 0.71 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.09 ms |
| flushed.linearGroupPage100of500 | 0.42 ms | 1.89 ms | 1.92 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.92 ms | 1.25 ms |
| flushed.writeAndRerun10Subs | 0.28 ms | 1.31 ms | 1.74 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.3 ms | 1.32 ms | 1.77 ms |
| flushed.linear.writeAndRerun10Subs | 0.74 ms | 1.11 ms | 1.4 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.76 ms | 1.13 ms | 1.42 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 604.3 ms | 6.46 ms | 175 | 91 |
| checkpoint | 10.1 ms | 2.92 ms | 7 | 4 |
| evict5000Flushed | 291.4 ms | 7.9 ms | 81 | 44 |
| indexMerge | 136.5 ms | 3.76 ms | 41 | 21 |
| compaction | 414.1 ms | 3.36 ms | 112 | 59 |
| hydrate50k | 978.8 ms | 9.51 ms | 165 | 127 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.67 ms | 2.8 ms | 0.36 ms | 0.56 ms |
| after evict5000Flushed | 0.41 ms | 2.13 ms | 0.4 ms | 0.53 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":56.9,"applyServerBatch":2,"liveTakeUpdate":5.9,"step.flush":3.3,"phase.flush.rows":3.2,"phase.flush.file":3.3,"phase.flush.seal":3.3,"phase.flush.warm":0.6,"phase.flush.publish->done":1,"reclaimStep":2.8,"step.checkpoint":3,"phase.checkpoint":3,"phase.checkpoint->done":3,"step.evict":3.5,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":2.5,"phase.evict.publish->done":3.5,"step.indexMerge":5.1,"phase.index_merge":5.1,"phase.index_merge->done":1.9,"step.compact":3.3,"phase.compact":3.1,"phase.compact->done":3.3}

Job steps taken: {"flush":502,"checkpoint":3,"evict":136,"indexMerge":117,"compact":60}
