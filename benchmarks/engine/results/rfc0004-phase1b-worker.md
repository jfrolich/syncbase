# Engine host worker latency: rfc0004-phase1b

50000 issues of about 1 KB, `serveSyncbaseHost` in a Bun 1.4.0 Worker, `LiveHostClient` on the main thread; times are end to end (subscribe to result frame, both postMessage hops) unless noted. Load: 414 ms. Chrome is not measured (Phase 3).

| measurement | p50 | p95 | max |
| --- | --- | --- | --- |
| memtable.count2500 | 0.05 ms | 0.29 ms | 0.34 ms |
| memtable.listUnsorted50of2500 | 0.25 ms | 0.71 ms | 1.42 ms |
| memtable.listSorted50of2500 | 0.29 ms | 0.35 ms | 0.4 ms |
| memtable.fullTextTop20 | 0.32 ms | 0.48 ms | 0.49 ms |
| memtable.point | 0.03 ms | 0.05 ms | 0.1 ms |
| memtable.writeAndRerun10Subs | 0.38 ms | 0.72 ms | 0.96 ms |
| memtable.writeAndRerun10SubsEndToEnd | 0.39 ms | 0.75 ms | 1.04 ms |
| flushed.count2500 | 0.05 ms | 0.06 ms | 0.07 ms |
| flushed.listUnsorted50of2500 | 0.39 ms | 0.43 ms | 0.43 ms |
| flushed.listSorted50of2500 | 0.42 ms | 0.46 ms | 0.62 ms |
| flushed.fullTextTop20 | 0.43 ms | 0.59 ms | 0.71 ms |
| flushed.point | 0.05 ms | 0.05 ms | 0.06 ms |
| flushed.writeAndRerun10Subs | 0.33 ms | 1.13 ms | 1.51 ms |
| flushed.writeAndRerun10SubsEndToEnd | 0.35 ms | 1.17 ms | 1.55 ms |

Share of subscriptions re-run per change (screen of 10, one patch of status and priority per change): memtable 0.17, flushed 0.14.

| job running | job | worst query delay | queries issued | writes landed |
| --- | --- | --- | --- | --- |
| flushL0 | 558.7 ms | 6.12 ms | 162 | 84 |
| checkpoint | 14.9 ms | 2.99 ms | 8 | 5 |
| evict5000Flushed | 272.9 ms | 9.28 ms | 78 | 41 |
| indexMerge | 41.4 ms | 2.05 ms | 15 | 8 |
| compaction | 359.5 ms | 3.14 ms | 101 | 52 |
| hydrate50k | 925.2 ms | 5.67 ms | 156 | 128 |

Longest single engine call per kind (ms; `step.<job>` is the longest step of that job): {"hydrate5000":54.5,"applyServerBatch":1,"liveTakeUpdate":4.9,"step.flush":5,"reclaimStep":2.5,"step.checkpoint":3,"step.evict":5.1,"step.indexMerge":5.3,"step.compact":3.2}

Job steps taken: {"flush":384,"checkpoint":5,"evict":69,"indexMerge":56,"compact":58}
