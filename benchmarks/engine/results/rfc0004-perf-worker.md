# Engine host worker latency: rfc0004-perf

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 456 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.22 ms | 0.35 ms |
| memtable.listUnsorted50of2500 | 0.26 ms | 0.39 ms | 0.66 ms |
| memtable.listSorted50of2500 | 0.29 ms | 0.33 ms | 0.35 ms |
| memtable.fullTextTop20 | 0.36 ms | 0.55 ms | 1.33 ms |
| memtable.point | 0.04 ms | 0.05 ms | 0.12 ms |
| memtable.linearGroupPage100of500 | 0.49 ms | 0.81 ms | 1.14 ms |
| memtable.linearGroupCount500 | 0.05 ms | 0.08 ms | 0.19 ms |
| memtable.linearSearchPrefix100 | 0.16 ms | 0.81 ms | 0.83 ms |
| memtable.writeAndRerun10Subs | 0.22 ms | 0.71 ms | 1.2 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.24 ms | 0.75 ms | 1.27 ms |
| memtable.linear.writeAndRerun10Subs | 0.75 ms | 1.14 ms | 1.39 ms |
| memtable.linear.writeAndRerun10SubsEndToEnd | 0.77 ms | 1.16 ms | 1.42 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.39 ms | 0.44 ms | 0.45 ms |
| flushed.listSorted50of2500 | 0.43 ms | 0.48 ms | 0.51 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.6 ms | 0.76 ms |
| flushed.point | 0.05 ms | 0.07 ms | 0.07 ms |
| flushed.linearGroupPage100of500 | 0.51 ms | 2.15 ms | 2.18 ms |
| flushed.linearGroupCount500 | 0.06 ms | 0.07 ms | 0.09 ms |
| flushed.linearSearchPrefix100 | 0.19 ms | 1.08 ms | 1.42 ms |
| flushed.writeAndRerun10Subs | 0.37 ms | 1.18 ms | 1.59 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.39 ms | 1.2 ms | 1.61 ms |
| flushed.linear.writeAndRerun10Subs | 0.9 ms | 1.25 ms | 1.51 ms |
| flushed.linear.writeAndRerun10SubsEndToEnd | 0.91 ms | 1.28 ms | 1.64 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.09, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 578.3 ms | 9.48 ms | 161 | 85 |
| checkpoint | 16.2 ms | 3.07 ms | 8 | 5 |
| evict5000Flushed | 304.4 ms | 7.9 ms | 81 | 46 |
| indexMerge | 138.6 ms | 2.11 ms | 42 | 21 |
| compaction | 434.6 ms | 3.26 ms | 120 | 62 |
| hydrate50k | 953.3 ms | 8.31 ms | 160 | 128 |

| read right after a publish (listSorted50of2500, 8 teams) | cold p50 | cold max | warm p50 | warm max |
| --- | --- | --- | --- | --- |
| after flushL0 | 0.74 ms | 2.98 ms | 0.4 ms | 0.54 ms |
| after evict5000Flushed | 0.45 ms | 6.33 ms | 0.39 ms | 4.16 ms |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":56.5,"applyServerBatch":1.7,"liveTakeUpdate":6.1,"step.flush":4.8,"reclaimStep":2.8,"step.checkpoint":3,"step.evict":5.5,"step.indexMerge":5.3,"step.compact":3.1}

Job steps taken: {"flush":412,"checkpoint":5,"evict":125,"indexMerge":140,"compact":55}
