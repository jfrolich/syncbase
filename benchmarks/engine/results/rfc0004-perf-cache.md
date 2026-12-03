# Main-thread cache: rfc0004-perf

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.155 / 0.21 / 0.407 ms | 0.166 / 0.357 / 0.373 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.203 / 0.288 / 0.448 ms | 0.187 / 0.222 / 0.225 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.602 / 2.229 / 2.853 ms | 1.473 / 2.082 / 2.293 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.019 / 0.028 / 0.032 ms | 0.025 / 0.045 / 0.05 ms |
| field edit, acknowledgement update | 0.015 / 0.028 / 0.035 ms | 0.025 / 0.042 / 0.043 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 6.6 ms | 3.72 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.6 / 7.8 / 8.6 MB | 8.4 / 13.8 / 9.4 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.294 ms | 0.305 ms |
| main thread: total script (host messages + connect) | 2.13 ms (43 messages) | 5.45 ms (266 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 82.7 ms | 1005.6 ms |
| time to bootstrap complete | 83.4 ms | 1005.6 ms |
| host: worst live-query wait in its queue (p95) | 0.07 ms (0.01) | 0.49 ms (0) |
| host: longest engine call | 4.01 ms (ingestStep) | 66.11 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1.1 / 0.7 / 0.9 ms | 13.5 / 11.3 / 13.4 ms |
| count query round trip during the bootstrap | 1.883 / 4.235 / 4.235 ms (n=15) | 2.166 / 5.388 / 66.12 ms (n=150) |
