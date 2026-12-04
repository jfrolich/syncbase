# Main-thread cache: rfc0004-rest-cache

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.151 / 0.251 / 0.339 ms | 0.16 / 0.349 / 0.454 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.213 / 0.462 / 0.537 ms | 0.195 / 0.226 / 0.263 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.587 / 2.477 / 3.08 ms | 1.473 / 2.036 / 2.223 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.019 / 0.029 / 0.035 ms | 0.026 / 0.043 / 0.055 ms |
| field edit, acknowledgement update | 0.014 / 0.029 / 0.034 ms | 0.026 / 0.041 / 0.041 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 6.71 ms | 3.7 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.6 / 7.9 / 8.6 MB | 8.5 / 13.8 / 9.4 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.285 ms | 0.334 ms |
| main thread: total script (host messages + connect) | 2.09 ms (42 messages) | 5.51 ms (268 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 81.8 ms | 994.3 ms |
| time to bootstrap complete | 82.6 ms | 994.8 ms |
| host: worst live-query wait in its queue (p95) | 0.32 ms (0.02) | 0.06 ms (0) |
| host: longest engine call | 4.27 ms (ingestStep) | 65.48 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1.1 / 0.7 / 0.9 ms | 12.7 / 11.9 / 12.7 ms |
| count query round trip during the bootstrap | 1.916 / 3.563 / 3.563 ms (n=14) | 2.069 / 5.277 / 67.751 ms (n=152) |
