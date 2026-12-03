# Main-thread cache: rfc0004-phase4

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.151 / 0.19 / 0.414 ms | 0.193 / 0.424 / 0.486 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.202 / 0.292 / 0.446 ms | 0.175 / 0.222 / 0.223 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.642 / 2.398 / 2.555 ms | 1.562 / 1.836 / 1.898 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.022 / 0.037 / 0.04 ms | 0.029 / 0.041 / 0.041 ms |
| field edit, acknowledgement update | 0.018 / 0.026 / 0.031 ms | 0.024 / 0.04 / 0.049 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 6.71 ms | 4.21 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.6 / 7.8 / 8.5 MB | 8.4 / 13.8 / 9.4 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.31 ms | 0.338 ms |
| main thread: total script (host messages + connect) | 2.26 ms (46 messages) | 6.9 ms (340 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 105.3 ms | 1545.1 ms |
| time to bootstrap complete | 105.5 ms | 1545.1 ms |
| host: worst live-query wait in its queue (p95) | 0.08 ms (0) | 0.46 ms (0) |
| host: longest engine call | 4.81 ms (ingestStep) | 62.4 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1.1 / 0.6 / 0.9 ms | 14.1 / 15.7 / 16.7 ms |
| count query round trip during the bootstrap | 2.226 / 3.74 / 3.74 ms (n=18) | 2.282 / 4.611 / 63.817 ms (n=224) |
