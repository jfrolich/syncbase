# Main-thread cache: rfc0004-phase2

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.131 / 0.211 / 0.253 ms | 0.145 / 0.319 / 0.365 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.232 / 0.604 / 1.044 ms | 0.192 / 0.283 / 0.319 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.6 / 1.732 / 2.647 ms | 1.487 / 2.373 / 3.105 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.016 / 0.027 / 0.031 ms | 0.023 / 0.038 / 0.04 ms |
| field edit, acknowledgement update | 0.014 / 0.027 / 0.04 ms | 0.025 / 0.034 / 0.043 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 7.9 ms | 3.85 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.7 / 10.1 / 10.8 MB | 10.7 / 18.3 / 11.7 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |
