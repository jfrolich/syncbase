# Main-thread cache: rfc0004-frame-cache

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.156 / 0.347 / 0.406 ms | 0.175 / 0.326 / 0.373 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.202 / 0.411 / 0.486 ms | 0.193 / 0.297 / 0.297 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.505 / 1.683 / 2.953 ms | 1.528 / 3.189 / 3.216 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.014 / 0.033 / 0.037 ms | 0.021 / 0.045 / 0.057 ms |
| field edit, acknowledgement update | 0.019 / 0.026 / 0.028 ms | 0.028 / 0.055 / 0.059 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 5.8 ms | 3.93 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.6 / 7.9 / 8.6 MB | 8.5 / 9.3 / 9.5 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.299 ms | 0.339 ms |
| main thread: total script (host messages + connect) | 2.15 ms (44 messages) | 4.96 ms (294 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 103.9 ms | 1239.7 ms |
| time to bootstrap complete | 104.2 ms | 1239.8 ms |
| host: worst live-query wait in its queue (p95) | 0.08 ms (0.01) | 0.6 ms (0) |
| host: longest engine call | 4.13 ms (ingestStep) | 78.37 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 3.5 / 3.9 / 3.9 ms | 17.8 / 15.7 / 15.4 ms |
| count query round trip during the bootstrap | 2.751 / 3.775 / 3.775 ms (n=16) | 2.231 / 5.409 / 82.818 ms (n=178) |
