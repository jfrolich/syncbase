# Main-thread cache: rfc0004-seeds-cache

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.152 / 0.392 / 0.401 ms | 0.237 / 0.387 / 0.395 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.189 / 0.31 / 0.331 ms | 0.187 / 0.263 / 0.272 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.381 / 1.651 / 2.973 ms | 1.341 / 1.559 / 1.592 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.015 / 0.027 / 0.033 ms | 0.017 / 0.029 / 0.031 ms |
| field edit, acknowledgement update | 0.02 / 0.031 / 0.035 ms | 0.023 / 0.04 / 0.042 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 5.62 ms | 3.22 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.6 / 7.9 / 8.6 MB | 8.5 / 13.9 / 9.5 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.299 ms | 0.325 ms |
| main thread: total script (host messages + connect) | 1.93 ms (42 messages) | 4.86 ms (263 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 83.3 ms | 998.5 ms |
| time to bootstrap complete | 84.2 ms | 999.3 ms |
| host: worst live-query wait in its queue (p95) | 0.07 ms (0.01) | 0.46 ms (0) |
| host: longest engine call | 5 ms (ingestStep) | 66.33 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1 / 0.7 / 0.9 ms | 13.4 / 12.4 / 13.7 ms |
| count query round trip during the bootstrap | 2.114 / 4.327 / 4.327 ms (n=14) | 2.164 / 5.299 / 67.297 ms (n=147) |
