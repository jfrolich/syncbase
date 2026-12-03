# Main-thread cache: rfc0004-phase3b

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.153 / 0.201 / 0.347 ms | 0.172 / 0.316 / 0.329 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.204 / 0.359 / 0.45 ms | 0.172 / 0.217 / 0.231 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.641 / 2.509 / 3.104 ms | 1.548 / 1.862 / 1.939 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.021 / 0.036 / 0.051 ms | 0.026 / 0.044 / 0.049 ms |
| field edit, acknowledgement update | 0.017 / 0.023 / 0.025 ms | 0.027 / 0.037 / 0.037 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 6.59 ms | 3.61 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.8 / 8 / 8.8 MB | 8.7 / 14 / 9.6 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.393 ms | 0.341 ms |
| main thread: total script (host messages + connect) | 2.21 ms (46 messages) | 6.85 ms (340 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 104.3 ms | 1536.3 ms |
| time to bootstrap complete | 105.2 ms | 1537.1 ms |
| host: worst live-query wait in its queue (p95) | 0.08 ms (0.01) | 0.07 ms (0) |
| host: longest engine call | 4.99 ms (ingestStep) | 62.67 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1.2 / 0.8 / 0.9 ms | 15.1 / 17.7 / 16.3 ms |
| count query round trip during the bootstrap | 2.197 / 3.492 / 3.492 ms (n=18) | 2.217 / 5.037 / 63.557 ms (n=224) |
