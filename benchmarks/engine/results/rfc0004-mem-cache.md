# Main-thread cache: rfc0004-mem-cache

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.17 / 0.347 / 0.366 ms | 0.183 / 0.337 / 0.357 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.213 / 0.309 / 0.353 ms | 0.188 / 0.271 / 0.892 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.428 / 2.311 / 2.865 ms | 1.377 / 1.624 / 1.826 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.016 / 0.029 / 0.033 ms | 0.021 / 0.03 / 0.031 ms |
| field edit, acknowledgement update | 0.019 / 0.028 / 0.032 ms | 0.029 / 0.05 / 0.067 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 7.19 ms | 3.41 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.6 / 7.9 / 8.6 MB | 8.5 / 9.4 / 9.5 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.302 ms | 0.328 ms |
| main thread: total script (host messages + connect) | 1.85 ms (42 messages) | 5.07 ms (267 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 84.4 ms | 1015.5 ms |
| time to bootstrap complete | 85.9 ms | 1015.5 ms |
| host: worst live-query wait in its queue (p95) | 0.08 ms (0) | 0.07 ms (0) |
| host: longest engine call | 4.05 ms (ingestStep) | 66.37 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1.2 / 0.7 / 0.9 ms | 13.4 / 10.9 / 13.9 ms |
| count query round trip during the bootstrap | 2.43 / 4.337 / 4.337 ms (n=14) | 1.923 / 5.314 / 67.793 ms (n=151) |
