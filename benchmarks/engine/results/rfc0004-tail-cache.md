# Main-thread cache: rfc0004-tail-cache

A host-backed `SyncedStore` on the main thread, `serveSyncbaseHost` in a Bun 1.4.0 Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over 30 runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| 50-row update, field not rendered (body) | 0.155 / 0.207 / 0.3 ms | 0.149 / 0.36 / 0.398 ms |
| 50-row update, counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 50-row update, rendered field (title) | 0.203 / 0.698 / 1.095 ms | 0.194 / 0.31 / 0.984 ms |
| 50-row update (title), counts | 50 / 0 / 50 | 50 / 0 / 50 |
| 2,500-row update (50 rendered) | 1.005 / 1.192 / 1.215 ms | 1.013 / 1.167 / 1.398 ms |
| 2,500-row update, counts | 77 / 0 / 77 | 59 / 0 / 59 |
| field edit, synchronous (patch layer) | 0.018 / 0.038 / 0.04 ms | 0.019 / 0.039 / 0.039 ms |
| field edit, acknowledgement update | 0.024 / 0.036 / 0.037 ms | 0.032 / 0.048 / 0.061 ms |
| field edit ack, counts | 1 / 0 / 2 | 1 / 0 / 2 |
| first load of both views (main thread) | 5.88 ms | 3.38 ms |
| main-thread heap after GC: before store / views mounted / after runs | 1.6 / 9 / 9.7 MB | 9.6 / 10.4 / 10.6 MB |
| rows held / model instances | 2550 / 2550 | 2550 / 2550 |

## Load: the host bootstraps while a 50-row view is mounted (Phase 2b)

The host fetches the bootstrap from its upstream transport and ingests it in slices (`cache-bootstrap-worker.ts`); the main thread mounts one 50-row view and connects. Count queries of another model (one the bootstrap does not hold) are sent every 4 ms during the bootstrap: their round trip is the wait any query has while the host ingests. Queries of the model being bootstrapped wait for its rows (RFC 0004 section 6.8): the view's first screen is the bootstrap's end.

| measurement | 5000 rows | 50000 rows |
| --- | --- | --- |
| main thread: longest task | 0.294 ms | 0.815 ms |
| main thread: total script (host messages + connect) | 1.94 ms (41 messages) | 5.66 ms (265 messages) |
| rows decoded on the main thread / held by the tab | 50 / 50 | 50 / 50 |
| time to first screen (50 rows) | 82.8 ms | 1023.6 ms |
| time to bootstrap complete | 80.7 ms | 951 ms |
| host: worst live-query wait in its queue (p95) | 0.07 ms (0.01) | 1.76 ms (0) |
| host: longest engine call | 4.78 ms (ingestStep) | 72.1 ms (liveTakeUpdate) |
| the view's query once loaded: round trips (same, same, other direction) | 1.4 / 1.1 / 1.2 ms | 15.1 / 14 / 14.1 ms |
| count query round trip during the bootstrap | 2.259 / 4.672 / 4.672 ms (n=13) | 2.094 / 5.939 / 72.069 ms (n=149) |
