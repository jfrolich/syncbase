# Main-thread cache: rfc0004-phase2b

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.147 / 0.282 / 0.359 ms | 0.191 / 0.335 / 0.338 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.208 / 0.449 / 1.147 ms | 0.189 / 0.269 / 0.302 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.576 / 3.16 / 3.315 ms | 1.518 / 2.489 / 2.614 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.018 / 0.025 / 0.042 ms | 0.025 / 0.039 / 0.043 ms |
| field edit, acknowledgement update | 0.015 / 0.026 / 0.029 ms | 0.022 / 0.048 / 0.05 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 6.27 ms | 3.69 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.8 / 7.9 / 8.6 MB | 8.5 / 13.7 / 9.4 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.384 ms | 0.334 ms |
| main thread: total script (host messages + connect) | 2.3 ms (43 messages) | 5.15 ms (263 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 85.6 ms | 998.3 ms |
| time to bootstrap complete | 85.7 ms | 998.8 ms |
| host: worst live-query wait in its queue (p95) | 0.07 ms (0.01) | 0.08 ms (0) |
| host: longest engine call | 4.11 ms (ingestStep) | 65.69 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1.2 / 0.7 / 0.9 ms | 12.9 / 11.8 / 13.3 ms |
| count query round trip during the bootstrap | 1.832 / 3.901 / 3.901 ms (n=15) | 2.177 / 5.311 / 65.427 ms (n=147) |
