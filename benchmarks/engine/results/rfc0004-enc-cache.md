# Main-thread cache: rfc0004-enc-cache

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.154 / 0.358 / 0.416 ms | 0.171 / 0.334 / 0.405 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.186 / 0.294 / 0.312 ms | 0.166 / 0.202 / 0.205 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.438 / 2.137 / 2.511 ms | 1.311 / 1.491 / 2.418 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.014 / 0.025 / 0.027 ms | 0.016 / 0.027 / 0.028 ms |
| field edit, acknowledgement update | 0.016 / 0.023 / 0.03 ms | 0.026 / 0.043 / 0.056 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 5.97 ms | 3.49 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.6 / 7.9 / 8.6 MB | 8.5 / 13.9 / 9.5 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.312 ms | 0.325 ms |
| main thread: total script (host messages + connect) | 1.93 ms (42 messages) | 4.93 ms (278 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 85.4 ms | 1073.2 ms |
| time to bootstrap complete | 86.2 ms | 1073.8 ms |
| host: worst live-query wait in its queue (p95) | 0.06 ms (0.01) | 0.44 ms (0) |
| host: longest engine call | 4.57 ms (ingestStep) | 90.46 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1.4 / 1.1 / 1.2 ms | 16.8 / 18.4 / 17 ms |
| count query round trip during the bootstrap | 2.411 / 4.083 / 4.083 ms (n=14) | 1.892 / 4.818 / 91.551 ms (n=162) |
