# Engine host worker latency: rfc0004-rest-worker

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 444 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.28 ms | 0.36 ms |
| memtable.listUnsorted50of2500 | 0.26 ms | 0.46 ms | 0.63 ms |
| memtable.listSorted50of2500 | 0.3 ms | 0.36 ms | 0.64 ms |
| memtable.fullTextTop20 | 0.37 ms | 0.61 ms | 0.85 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.07 ms |
| memtable.linearGroupPage100of500 | 0.55 ms | 0.85 ms | 1.25 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.11 ms | 0.18 ms |
| memtable.linearSearchPrefix100 | 0.17 ms | 0.72 ms | 0.98 ms |
| memtable.writeAndRerun10Subs | 0.23 ms | 0.62 ms | 1.13 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.24 ms | 0.64 ms | 1.18 ms |
| memtable.linear.writeAndRerun10Subs | 0.76 ms | 1.03 ms | 1.14 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.05 ms | 1.16 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.08 ms |
| flushed.listUnsorted50of2500 | 0.39 ms | 0.46 ms | 0.49 ms |
| flushed.listSorted50of2500 | 0.44 ms | 0.46 ms | 0.51 ms |
| flushed.fullTextTop20 | 0.44 ms | 0.61 ms | 0.72 ms |
| flushed.point | 0.06 ms | 0.07 ms | 0.08 ms |
| flushed.linearGroupPage100of500 | 0.52 ms | 2.2 ms | 2.27 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.07 ms |
| flushed.linearSearchPrefix100 | 0.19 ms | 1.08 ms | 1.5 ms |
| flushed.writeAndRerun10Subs | 0.34 ms | 1.06 ms | 1.4 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.35 ms | 1.07 ms | 1.44 ms |
| flushed.linear.writeAndRerun10Subs | 0.91 ms | 1.19 ms | 1.35 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.92 ms | 1.21 ms | 1.37 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 590.7 ms | 9.48 ms | 165 | 87 |
| checkpoint | 14.7 ms | 2.89 ms | 8 | 4 |
| evict5000Flushed | 304.1 ms | 10.4 ms | 80 | 46 |
| indexMerge | 134.1 ms | 4.44 ms | 40 | 21 |
| compaction | 319.7 ms | 3.22 ms | 92 | 48 |
| hydrate50k | 976.2 ms | 6.72 ms | 161 | 129 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.84 ms | 4.29 ms | 0.56 ms | 0.79 ms |
| after evict5000Flushed | 0.51 ms | 7.09 ms | 0.41 ms | 4.32 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":56.8,"applyServerBatch":1.5,"liveTakeUpdate":4.1,"step.flush":4.6,"reclaimStep":3.1,"step.checkpoint":3,"step.evict":5.6,"step.indexMerge":4.1,"step.compact":3.1}

Job steps taken: {"flush":396,"checkpoint":5,"evict":124,"indexMerge":91,"compact":54}
