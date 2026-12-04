# Engine host worker latency: rfc0004-evict-worker-1

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 460 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.28 ms | 0.36 ms |
| memtable.listUnsorted50of2500 | 0.24 ms | 0.3 ms | 0.71 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.45 ms | 2.59 ms |
| memtable.fullTextTop20 | 0.33 ms | 0.47 ms | 1.67 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.12 ms |
| memtable.linearGroupPage100of500 | 0.46 ms | 0.81 ms | 1.64 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.07 ms | 0.23 ms |
| memtable.linearSearchPrefix100 | 0.15 ms | 0.74 ms | 0.76 ms |
| memtable.writeAndRerun10Subs | 0.19 ms | 0.85 ms | 1.55 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.2 ms | 0.88 ms | 1.58 ms |
| memtable.linear.writeAndRerun10Subs | 0.64 ms | 0.97 ms | 1.2 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.66 ms | 0.99 ms | 1.23 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.06 ms |
| flushed.listUnsorted50of2500 | 0.37 ms | 0.41 ms | 0.43 ms |
| flushed.listSorted50of2500 | 0.41 ms | 0.44 ms | 0.46 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.6 ms | 0.71 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.07 ms |
| flushed.linearGroupPage100of500 | 0.47 ms | 1.88 ms | 1.99 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.06 ms | 0.06 ms |
| flushed.linearSearchPrefix100 | 0.17 ms | 0.93 ms | 1.25 ms |
| flushed.writeAndRerun10Subs | 0.29 ms | 1.39 ms | 2.09 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.31 ms | 1.41 ms | 2.12 ms |
| flushed.linear.writeAndRerun10Subs | 0.74 ms | 1.09 ms | 1.52 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.76 ms | 1.13 ms | 1.56 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 605.3 ms | 4.57 ms | 172 | 91 |
| checkpoint | 10.2 ms | 2.97 ms | 7 | 4 |
| evict5000Flushed | 292.7 ms | 5.4 ms | 81 | 44 |
| indexMerge | 136.6 ms | 3.73 ms | 40 | 20 |
| compaction | 410.3 ms | 3.29 ms | 112 | 58 |
| hydrate50k | 966.9 ms | 10.67 ms | 163 | 127 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.68 ms | 2.32 ms | 0.4 ms | 0.53 ms |
| after evict5000Flushed | 0.49 ms | 2.09 ms | 0.43 ms | 0.63 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":56.6,"applyServerBatch":2,"liveTakeUpdate":5.6,"step.flush":4,"phase.flush.rows":3.7,"phase.flush.file":3.3,"phase.flush.seal":4,"phase.flush.warm":0.7,"phase.flush.publish->done":0.8,"reclaimStep":2.8,"step.checkpoint":3.1,"phase.checkpoint":3,"phase.checkpoint->done":3.1,"step.evict":3.5,"phase.evict.scan":3.1,"phase.evict.removals":3,"phase.evict.file":2.1,"phase.evict.publish->done":3.5,"step.indexMerge":5,"phase.index_merge":5,"phase.index_merge->done":2.2,"step.compact":3.1,"phase.compact":3.1,"phase.compact->done":3}

Job steps taken: {"flush":529,"checkpoint":3,"evict":134,"indexMerge":134,"compact":60}
