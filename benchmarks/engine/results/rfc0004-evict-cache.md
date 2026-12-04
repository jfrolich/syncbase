# Main-thread cache: rfc0004-evict-cache

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.142 / 0.198 / 0.362 ms | 0.146 / 0.286 / 0.33 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.178 / 0.29 / 1.119 ms | 0.162 / 0.223 / 0.235 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.15 / 1.401 / 2.285 ms | 1.085 / 1.212 / 1.492 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.015 / 0.035 / 0.037 ms | 0.017 / 0.038 / 0.049 ms |
| field edit, acknowledgement update | 0.018 / 0.028 / 0.033 ms | 0.025 / 0.042 / 0.044 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 6.03 ms | 3.28 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.6 / 7.9 / 8.7 MB | 8.6 / 13.9 / 9.5 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.324 ms | 0.32 ms |
| main thread: total script (host messages + connect) | 2 ms (42 messages) | 4.63 ms (273 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 82 ms | 1067.8 ms |
| time to bootstrap complete | 83.3 ms | 1068 ms |
| host: worst live-query wait in its queue (p95) | 0.07 ms (0.01) | 0.44 ms (0) |
| host: longest engine call | 4.54 ms (ingestStep) | 89.24 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1.4 / 1.1 / 1.2 ms | 15.8 / 13.7 / 14.2 ms |
| count query round trip during the bootstrap | 1.877 / 3.828 / 3.828 ms (n=14) | 2.111 / 4.471 / 90.322 ms (n=157) |
