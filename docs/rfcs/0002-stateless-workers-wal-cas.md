# RFC 0002: Running Syncbase on Stateless Workers with a WAL and CAS

- **Status:** Draft (plan)
- **Date:** 2026-12-01
- **Target Packages:** `syncbase-core`, `@syncbase/cf`, `@syncbase/node`, new `@syncbase/runtime` (extracted host-neutral core)
- **Client / Wire Impact:** None required. One optional additive parameter (`/sync/delta?wait=`) for long-polling.
- **Related:** [RFC 0001](./0001-pluggable-database-backends.md) decides *where rows live*. This RFC decides *how the segment engine is hosted*. They share their first step (section 8).

---

## 1. Summary

"Stateless worker" here means compute that holds **no durable state and no identity**: any instance can be killed, replaced or duplicated at any moment, and any request can land on any instance. Plain Cloudflare Workers, AWS Lambda, Cloud Run and autoscaled containers all fit.

Today the server needs Durable Objects for three things: a single writer per workspace, a fast durable log (DO SQLite), and a place to hold WebSockets. This plan replaces the first two with two compare-and-swap (CAS) points and turns the third into an optional layer:

1. **WAL slot CAS.** A commit is a create-if-absent write of the next WAL slot. Exactly one writer can create slot `headSeq + 1`, so the log is gap-free and linear with no leader, lease or lock service.
2. **Manifest CAS.** Flush and compaction replace `manifest.json` only if it is unchanged.
3. **Everything in worker memory becomes a cache.** A worker that commits from a stale cache loses the slot CAS, pulls what it missed, and retries. No instance has to be "the" sequencer.

Durable Objects stay as one deployment profile: a DO is a host where the CAS never conflicts and the WAL is DO SQLite.

---

## 2. Goals and non-goals

**Goals**

- Correctness depends only on (a) an object store with conditional writes and strong read-after-write consistency, and (b) a WAL with conditional append. The WAL may live in that same object store.
- No leader election, lease or synchronized clocks are needed for safety. Routing writes to one instance is a throughput optimization only.
- The same commit code runs in a DO, a Worker, a Lambda, and a Bun process.
- Client SDKs and the wire protocol do not change.

**Non-goals**

- Matching DO SQLite's commit latency with an object-store WAL. That is what the pluggable WAL is for (sections 4.2 and 5).
- Storing rows in Postgres or DynamoDB tables. That is RFC 0001.
- Multi-region active-active writes to one workspace.

---

## 3. What is stateful today

Everything below must become either durable-behind-CAS or a rebuildable cache.

| State | Where (on `main`) | Problem for stateless workers |
| --- | --- | --- |
| All workspace rows in RAM | `WorkspaceSequencer.restoreFromStorage()` reads **every** segment and calls `engine.hydrateRows` | Cold start is O(workspace). Also caps a workspace at the 128 MB isolate limit even on DOs. |
| Hot WAL, dedup table, manifest | DO SQLite `sb_wal`, `sb_dedup`, `sb_manifest` | Only reachable from the one DO. |
| Authoritative manifest | In DO SQLite; `publishManifestToR2()` writes `manifest.json` **unconditionally** | Two writers would silently overwrite each other. |
| Compaction swap | `commitCompaction()` compares `expectedGeneration` against the in-memory manifest | Only safe because the DO is single-threaded. |
| Head sequence | `_manifest.headSeq` in memory | No shared source of truth outside the DO. |
| Hot rows for reads | Edge Worker calls `seq.readHotRows()` / the Fan-out mirror | Reads depend on a live DO. |
| Delta catch-up window | `readDelta` returns `rebootstrapRequired` once `afterSeq < flushedSeq` | The window is tied to flush timing. |
| Sockets, write queue, hot-tail mirror, presence, CRDT coalescing | `WorkspaceFanout` | Needs a long-lived, addressable instance. |
| Rate-limit buckets | `_rateBuckets` | Per-instance only. |
| Storage interface | `R2BucketLike` has no etag, no conditional `put`, no `list` | Cannot express CAS at all. |

Two things already work in our favour: `EdgeSegmentReader` serves bootstrap, partial and query reads statelessly with byte-range reads, and segment v5 has a per-segment key Bloom filter with a point lookup (`SegmentReader::get`, `ReadView::get`).

---

## 4. Design

### 4.1 Object layout

Per workspace partition, under `workspaces/<ws>[/p/<partition>]/`:

| Key | Mutability | Write condition | Contents |
| --- | --- | --- | --- |
| `manifest.json` | Mutable | `If-Match: <etag>` | `generation`, `flushedSeq`, `segments[]`, `tombstoneWatermark`, `schemaVersion`, new: `walRetainedFromSeq`, `pendingDelete[]`, `formatVersion` |
| `wal/<firstSeq, 20 digits>.sbwal` | Immutable | `If-None-Match: *` | One group commit: `batchId`, `prevSeq`, `firstSeq`, `lastSeq`, `events[]`, `subHashesBySeq`, `evictionsBySeq` |
| `segments/<id>.sbseg` | Immutable | none (unique ids) | Unchanged |

Why one object per commit instead of one mutable "head" object that holds the tail:

- A head object rewrites the whole unflushed tail on every commit.
- Flush and compaction would contend with commits on the same key.
- GCS documents a limit of one write per second to the same object name. R2 documents the same number, but a test (section 10) showed it only throttles *overlapping unconditional* writes: sequential `If-Match` swaps on one key ran at 3–4 per second with no throttling.

A head-object `WalStore` therefore remains a valid alternative on R2 and S3. It is simpler (no slot-reuse hazard, one GET on cold start) and the `WalStore` contract fits it. Per-commit objects stay the default because they run on every store.

The true head is the last WAL slot. `headSeq` stops being a manifest field that commits update.

The WAL batch carries `subHashesBySeq` and `evictionsBySeq` so that any worker can filter and push it to subscribers without recomputing row state.

### 4.2 Storage contracts

```ts
// Replaces R2BucketLike. R2, S3, GCS, Azure, MinIO and local disk can all implement it.
interface ObjectStoreLike {
  get(key: string, opts?: { range?: Range; ifNoneMatch?: string }): Promise<ObjectBody | "not-modified" | null>;
  put(key: string, body: Bytes, opts?: { onlyIf?: { absent: true } | { etag: string } }): Promise<{ etag: string } | "conflict">;
  list(opts: { prefix: string; startAfter?: string; limit?: number }): Promise<{ keys: string[]; truncated: boolean }>;
  delete(keys: string | string[]): Promise<void>;
}

interface WalStore {
  /** Atomic. Succeeds only if the log's last seq equals `expectedPrevSeq`. */
  append(expectedPrevSeq: number, batch: WalBatch): Promise<"ok" | "conflict" | "unknown">;
  /** Batches with firstSeq > afterSeq, in order. */
  read(afterSeq: number, opts?: { limit?: number }): Promise<WalBatch[]>;
  /** Removes batches with lastSeq <= upToSeq. Only called after the manifest records it (4.5). */
  trim(upToSeq: number): Promise<void>;
}

interface ManifestStore {
  load(): Promise<{ manifest: WorkspaceManifest; version: string }>;
  swap(expectedVersion: string, next: WorkspaceManifest): Promise<{ version: string } | "conflict">;
}
```

`WalStore` implementations, all behind one conformance suite:

| WalStore | `append` mechanism | Typical commit latency | Extra infrastructure |
| --- | --- | --- | --- |
| Object store | `If-None-Match: *` on `wal/<expectedPrevSeq + 1>` | 200–400 ms on R2 (measured, section 10); tens of ms on S3 (documented, not measured) | none |
| DynamoDB | conditional `PutItem` on `(partition, seq)` | 5–15 ms | one table |
| Postgres | `INSERT` on primary key `(partition, seq)` | 2–10 ms | one table |
| DO SQLite | plain insert (the DO serializes) | 1–3 ms | Durable Objects |
| Local disk | `O_EXCL` create + fsync | under 1 ms | single node only |

The Rust traits in `crates/syncbase-core/src/storage.rs` get the same additions (`ObjectStore::put_if`, etag on `get`, `WalStore::append(expected_prev_seq, ..)` returning a conflict), so native embeddings and the Rust simulation tests use the same contract.

### 4.3 Commit protocol

```
commit(entries):
  view = cache[workspace] ?? load()            # manifest + WAL tail after flushedSeq
  loop (bounded, jittered):
    plan  = planCommit(view, entries)          # pure: validation, ACL, hooks, commands, LWW, evictions
    batch = { batchId: random, prevSeq: view.headSeq, firstSeq: view.headSeq + 1, events: plan.events, .. }
    switch walStore.append(view.headSeq, batch):
      "ok"       -> view.apply(batch); push(batch); return plan.result
      "conflict" -> view.apply(walStore.read(view.headSeq)); continue
      "unknown"  -> read slot firstSeq: same batchId => ok, otherwise => conflict
```

Why this is correct with no leader: a writer only wins slot `N + 1` if nobody else created it, which means its view of the log up to `N` was complete. Its plan was therefore computed against the true state at `N`. A stale writer cannot win; it can only lose and catch up.

`planCommit` is the shared commit pipeline RFC 0001 already calls for. Its read set is known before it runs: the op's `(model, id)` plus the keys inside a `batch` op. `CommandDefinition.apply` and `beforeWrite` only receive the target row, so there is no hidden read set.

**Row state without hydrating the workspace.** `view.getRow(key)` is:

```
base = point lookup in segments at view.manifest      # key Bloom + one range read, cached
row  = fold(base, tail events for key with seq > flushedSeq)
```

The fold must tolerate overlap (a tail event already included in a newer segment). Per-field `fieldSeqs`, `recreatedSeq` and `checkpointCoveredSeq` already make it idempotent; a property test pins that down.

**Dedup.** Committed client event ids are written as rows of a system model (`__sb_dedup`, id = `clientEventId`, value = `seq`) when the tail is flushed. A lookup checks the tail, then the segments, where the Bloom filter makes the common "never seen" case free. Compaction drops entries older than the dedup window. No wire change.

**Rate limiting.** Per-instance token buckets become approximate. Authoritative limits move to the gateway (Cloudflare rate limiting binding, API Gateway usage plans) or stay approximate.

### 4.4 Hazards and how each is closed

| Hazard | What goes wrong | Guard |
| --- | --- | --- |
| **Slot reuse after trim (ABA)** | Writer believes head is `N`. Others commit past `N`, flush, and delete `wal/N+1`. The stale writer's create-if-absent on `wal/N+1` now succeeds, and it acks a write nobody will read. | WAL objects are only deleted after a retention window `R` of hours (also the delta catch-up window). A writer refreshes its head if its view is older than `R / 2` on its local monotonic clock. `strictFencing: true` instead revalidates the manifest after every append (`flushedSeq < firstSeq`, one conditional GET, usually `304`) and uses no clock at all. |
| **Ambiguous append** | The PUT times out; it may or may not have landed. | Every batch has a `batchId`. Read the slot back and compare. |
| **Same-key throttling** | On R2, overlapping *unconditional* writes to one key fail with error 10058 (429); losers of a conditional write got a clean precondition failure in testing (section 10). GCS documents 429s above one write per second per object. S3 can return `409` when a delete races a conditional write. | Only ever write shared keys conditionally. Treat 429 and 409 as "refresh and retry with backoff". |
| **Reader holds a deleted segment** | Compaction deletes inputs while a stale reader is mid-read. Today blobs are deleted right after the swap. | Superseded segments move to `manifest.pendingDelete` and are removed after a grace period. A reader that gets a 404 reloads the manifest once. |
| **Orphan objects** | A flush or compaction loses its manifest CAS after uploading a segment. | A sweeper deletes `segments/` objects that are in no manifest and older than the grace period. |
| **Lost push** | A notification never reaches a socket-holding worker. | Already handled: `prevSeq` gap detection plus `/sync/delta`. The WAL is the only source of truth. |

### 4.5 Flush, compaction and GC as CAS jobs

Any instance may run these. They are idempotent, and the loser of a CAS simply drops its work.

- **Flush:** take tail batches up to a batch boundary `S`, build an L0 segment from the touched rows (read-through, as in 4.3), upload it, then `swap` the manifest to `flushedSeq = S` with the segment added. Rule: `flushedSeq` always lands on a batch boundary, and WAL objects above `flushedSeq` are never deleted.
- **Trim:** in a later `swap`, advance `walRetainedFromSeq`, then delete the WAL objects below it. Manifest first, deletes second.
- **Compaction:** `compactWorkspaceR2` stops calling `sequencer.commitCompaction`. It merges, uploads, then `swap`s. On conflict it reloads the manifest and retries the swap alone if its inputs are all still listed; otherwise it discards the output.
- **Triggers:** opportunistically after a commit (`waitUntil`), plus a schedule (Cron Triggers, EventBridge, a CronJob, or a timer in a long-lived process). On DOs, alarms as today.
- **Limits to design for:** a manifest swap takes 200–400 ms on R2, and GCS documents one write per second per object, so flushes are rate-capped (at most about one per second). Compaction on a 128 MB isolate needs a streaming k-way merge with range reads and multipart upload; today it materializes rows.

### 4.6 Reads

`/sync/bootstrap`, `/sync/partial` and `/sync/query` keep using `EdgeSegmentReader`, but take hot rows from the WAL tail instead of `seq.readHotRows()`. Every object involved except `manifest.json` is immutable and cacheable forever, including WAL batches.

`/sync/delta` is served from the `WalStore`. `rebootstrapRequired` now triggers at `afterSeq < walRetainedFromSeq` instead of `afterSeq < flushedSeq`, so a client that was offline for an hour catches up with a delta instead of a full bootstrap.

A read from a slightly stale cache is still a consistent snapshot at some `headSeq`, and the client catches up from that seq. That is the existing bootstrap-then-delta contract.

### 4.7 Push without Durable Objects

Push is an optimization on top of `/sync/delta`. Three tiers, chosen per deployment:

| Tier | How | Works on | Latency | Cost driver |
| --- | --- | --- | --- | --- |
| **0. Long-poll** | `/sync/delta?wait=25s`; the worker probes the next WAL slot until it exists | Everything, including plain Workers and Lambda | probe interval | GETs per waiting client |
| **1. Tail** | A process holding sockets runs one tail loop per active workspace and feeds `WorkspaceFanout.broadcastDelta` | Containers, Bun nodes | probe interval (250 ms–1 s) | about 1 GET/s per active workspace per process (roughly $1/month) |
| **2. Notify** | The committing worker publishes "workspace X is at seq N" (or the batch) on a best-effort bus; socket holders wake immediately | Containers + Redis/NATS/Postgres `NOTIFY`; Lambda + API Gateway WebSockets (`PostToConnection`) | a few ms | the bus |

Presence, awareness and CRDT coalescing are ephemeral state inside `WorkspaceFanout`. With several socket-holding workers they need tier 2 to cross instances; without a bus they are scoped to one instance. On Cloudflare without any DO there is nowhere to hold a hibernated socket, so that profile is long-poll only (or keeps a storage-free Fan-out DO purely as a socket holder).

---

## 5. Throughput, latency and cost

- **Throughput is set by batch size, not by WAL latency.** Commits are serialized per partition by the WAL round trip (about 3–4 per second on R2, section 10), but each commit is a group commit. A worker that holds sockets queues every write that arrives while its commit is in flight and sends them all in the next one, as `WorkspaceFanout`'s write queue already does, so mutations per second scale with load while commits per second stay flat. WAL latency then costs only delivery delay: a write waits for the in-flight commit plus its own, so collaborators see it after one to two round trips.
- **Contention costs latency, not correctness or throughput.** With `k` instances committing to the same partition at once, one wins each round and the others redo their plan with a larger batch, so each instance's writes wait about `k` round trips. Mitigations, cheapest first:
  1. Group commit inside each process.
  2. Partitions (`PartitionedWorkspaceSequencer` already gives independent logs per model or sync group).
  3. Affinity: hash workspace to instance at the load balancer when the platform allows it.
  4. An advisory lease object so other instances forward writes. It is a hint; the slot CAS still decides.
  5. A low-latency `WalStore` (DynamoDB, Postgres), which shrinks the conflict window about tenfold.
  6. For FaaS under sustained contention: an ordered queue per workspace (SQS FIFO group, Cloudflare Queues) with one consumer. Later, optional.
- **Latency:** the author never waits (optimistic overlay). Collaborators see a change one WAL round trip later: 200–400 ms on R2 (measured), tens of ms on S3 (documented), single-digit ms on DynamoDB/Postgres/DO SQLite. On Cloudflare that gap is the main reason to keep the WAL in DO SQLite when latency matters.
- **Price:** one PUT per group commit, about $4.50–5 per million on R2/S3. One commit per second, around the clock, is about $12–13 a month per active partition. A failed CAS is billed too. DynamoDB conditional writes cost several times less for small batches (they are billed per KB); Postgres and local disk are close to free per write.

---

## 6. Deployment profiles

| Profile | Compute | WalStore | ManifestStore | Push | Jobs |
| --- | --- | --- | --- | --- | --- |
| **Cloudflare + DOs** (today) | Worker + Sequencer/Fan-out DOs | DO SQLite | R2 CAS | Hibernated WebSockets | DO alarms |
| **Cloudflare, no DOs** | Workers | R2 CAS | R2 CAS | Long-poll | Cron Triggers, Queues |
| **AWS serverless** | Lambda | DynamoDB (or S3 CAS) | S3 CAS | API Gateway WebSockets | EventBridge |
| **Containers** (Fly, K8s, Cloud Run) | `@syncbase/node`, N replicas | S3/GCS/MinIO CAS or Postgres | Object CAS | In-process sockets + tail (+ bus) | Timers |
| **Single node** | `@syncbase/node` | Local disk | Local disk | In-process sockets | Timers |

In the DO profile the manifest moves to R2 CAS as well. It costs nothing extra (the DO already writes `manifest.json` on every flush) and edge readers stop seeing a manifest that lags the DO's copy.

---

## 7. Implementation plan

Each phase leaves `main` shippable and the DO profile working.

### Phase 0: Storage contracts and store conformance

- Add `ObjectStoreLike` (etag, conditional `put`, `list`) in `packages/cf/src/bindings.ts`; keep `R2BucketLike` as a deprecated alias.
- Implement it for the R2 binding, `S3ObjectStore` (`packages/node/src/s3-r2.ts`: `If-Match`, `If-None-Match`, `ListObjectsV2`, map 412/409/429), `FileSystemObjectStore` (exclusive create + rename), and an in-memory store with fault injection.
- Mirror the additions in `crates/syncbase-core/src/storage.rs`.
- `packages/cf/test/store-conformance.ts`: concurrent create-if-absent has exactly one winner; `If-Match` swap; read-after-write; list-after-write; create after delete. Runs against memory, disk and MinIO in CI, plus a manual smoke script for live R2 and S3. Create-if-absent through the R2 Workers binding is already confirmed: `onlyIf: new Headers({ "If-None-Match": "*" })` (section 10).

**Exit:** all stores pass; nothing else changed.

### Phase 1: Extract the commit core (shared with RFC 0001 Phase 1)

- `commit-pipeline.ts`: `planCommit(view, entries)` as a pure function over a `CommitView` (`getRow`, `hasClientEvent`, `headSeq`).
- Define `WalStore` and `ManifestStore`; wrap today's SQL code as `DoSqliteWalStore` and `DoSqliteManifestStore`.
- `WorkspaceSequencer` becomes a thin host over core + stores. Move the host-neutral parts into `@syncbase/runtime`; `@syncbase/cf` and `@syncbase/node` depend on it.

**Exit:** every existing test in `packages/cf/test` and `packages/node/test` passes unchanged.

### Phase 2: Row read-through (valuable on DOs by itself)

- `RowSource`: segment point lookups through `syncbase-wasm` (plan ranges, fetch, decode, as `wasm-codec.ts` does for queries) with a footer cache and a row LRU; tail fold on top.
- Remove the hydrate-everything loop from `restoreFromStorage`.
- Dedup as `__sb_dedup` system rows; window expiry in compaction.

**Exit:** waking a sequencer on a workspace with many segments does O(touched rows) range reads; a property test shows read-through and fully-hydrated sequencers produce identical batches; DO memory no longer grows with workspace size.

### Phase 3: Manifest CAS, object WAL, stateless commit loop

- `ObjectManifestStore`, `ObjectWalStore`, manifest fields `walRetainedFromSeq` / `pendingDelete` / `formatVersion`, with a migration from the current manifest.
- `StatelessCommitter` (4.3) with the per-instance view cache, the ABA guard and `batchId` read-back.
- `flushOnce`, `compactOnce`, `trimOnce`, `sweepOrphans` as CAS jobs (4.5). Streaming compaction.

**Exit:** N committers sharing only a fault-injecting store (delays, dropped responses, 429s) produce a gap-free log equal to the oracle; a kill at every await point recovers; the zombie-writer and slot-reuse tests pass.

### Phase 4: Stateless sync endpoints

- `createSyncbaseWorker`: `getSequencer` and `getFanout` become optional; new `runtime: statelessRuntime({ objectStore, walStore? })`.
- Hot rows from the WAL tail; `/sync/delta` from `WalStore` with the wider retention window and `wait=`; `/sync/mutate` through `StatelessCommitter`.
- First end-to-end target: `@syncbase/node` with several replicas over MinIO, because it runs locally and in CI. Then a Workers-only example on R2.

**Exit:** the example apps run on (a) three Bun replicas behind a round-robin proxy and (b) a Worker with no DO bindings, passing the existing client end-to-end suites.

### Phase 5: Push

- Tail loop and `NotifyBus` interface (in-memory, Redis or NATS, Postgres `NOTIFY`) in `@syncbase/node`.
- Awareness and CRDT relay over the bus.
- API Gateway WebSocket adapter.

### Phase 6: More WalStores

- `DynamoDbWalStore`, `PostgresWalStore` (the `sb_wal` shape from RFC 0001), `DiskWalStore`. All pass the WAL conformance suite.

### Phase 7: Verification, run alongside phases 3–6

- **Quint:** new `StatelessCommit` module in `specs/syncbase.qnt` with actions `refresh`, `appendCas`, `flushCas`, `trim`, `compactCas`, `crash`. Invariants: the log is gap-free; no acked write is lost; state rebuilt from manifest + tail equals the oracle. Include a run with the ABA guard removed to show the counterexample.
- **Simulation:** extend `crash-consistency.test.ts` and `network-sim.test.ts` with the fault-injecting store; add the Rust equivalent next to `tests/crash_consistency.rs`.
- **Real stores:** a soak test against MinIO with process kills, and a billed smoke run against R2 and S3.
- **Benchmarks:** commits/s and p50/p99 per `WalStore`, conflict rate against writer count, cold-start time against workspace size.

---

## 8. How this relates to RFC 0001

```
SyncBackend (RFC 0001):   SegmentBackend | PostgresBackend | DynamoDbBackend
SegmentBackend (this RFC): commit core + WalStore + ManifestStore + ObjectStore
Host:                      Durable Object | stateless Worker / Lambda | Bun process
```

- **Shared first step:** Phase 1 here is RFC 0001's Phase 1.
- **Same primitive:** RFC 0001's Postgres advisory lock + `sb_wal` and DynamoDB conditional `headSeq` update are conditional appends. `WalStore` is that contract, so `PostgresWalStore` and `DynamoDbWalStore` are reused by both RFCs.
- **A cheaper middle option:** Postgres or DynamoDB as only the WAL, with rows still in segments. That gives DO-free hosting and fast commits without mapping schemas to tables.

---

## 9. Open questions

1. **How stateless?** If the target includes request-scoped FaaS (plain Workers, Lambda), push tiers 0 and API Gateway matter most. If it is replaceable containers, tier 1 comes first. The plan assumes both, containers first.
2. **Dedup shape:** system rows (no wire change, proposed) or a per-client monotonic counter (one row per client, but an additive wire field and stricter client ordering).
3. **ABA guard default:** retention plus monotonic-age check (no extra request, proposed) or always revalidate (no clock assumption, one conditional GET per commit).
4. **Package split:** a new `@syncbase/runtime`, or keep the host-neutral core inside `@syncbase/cf` and rename later.
5. **WAL layout on R2:** per-commit objects (proposed, portable) or a single head object (simpler; section 10 shows R2 does not throttle sequential swaps). Both measured at about 3–4 commits per second.

---

## 10. Measurements: R2 conditional writes (2026-12-01)

A short test, not a benchmark: a temporary Worker (colo AMS/LHR) with an R2 binding to a scratch bucket in WEUR, about 600 writes of tiny objects over a few minutes. Both were deleted afterwards. It says nothing about sustained load over hours or about other regions.

| Test | Result |
| --- | --- |
| Sequential `If-Match` swaps on one key, back to back | 200 of 200 succeeded at 2.6–3.8 per second; none throttled |
| Sequential unconditional puts on one key | 40 of 40 succeeded at 4.0 per second |
| 5, 5 and 20 concurrent `If-Match` swaps with the same etag | Exactly one winner each time; the rest got a precondition failure, no 429 |
| 3 independent requests, each 30 sequential `If-Match` swaps on one key | 30 succeeded, 60 precondition failures, no 429; 4.3 swaps per second combined |
| 10 concurrent unconditional puts on one key | 6 succeeded, 4 failed with `Reduce your concurrent request rate for the same object. (10058)` |
| Sequential create-if-absent on fresh keys (this RFC's WAL layout) | 40 of 40 succeeded at 4.6 per second; re-creating an existing key failed the precondition |
| 8, 8 and 20 concurrent create-if-absent on one fresh key | Exactly one winner each time |

Median latency per write was 180–350 ms in this run (minimum about 75 ms, maximum about 650 ms).

A second run compared regions from the same Worker (colo AMS): one bucket in WEUR and one in ENAM, 90 operations each per row, 20-byte objects unless noted.

| Operation | WEUR p50 / p90 | ENAM p50 / p90 |
| --- | --- | --- |
| `get` | 60 / 85 ms | 134 / 170 ms |
| `head` | 50 / 75 ms | 129 / 150 ms |
| Unconditional `put`, fresh keys | 316 / 376 ms | 430 / 484 ms |
| Create-if-absent, fresh keys | 301 / 365 ms | 441 / 555 ms |
| `If-Match` swap, one key | 402 / 458 ms | 461 / 586 ms |
| Create-if-absent, 100 KB objects (20 ops) | 314 / 408 ms | 508 / 843 ms |
| `get`, 100 KB objects (20 ops) | 57 / 84 ms | 161 / 265 ms |

A third run placed the caller as close to the bucket as Cloudflare allows (it does not expose a bucket's data center): Durable Objects created with a location hint, 50 operations per cell.

| Caller (colo) | Bucket | `head` p50 | `get` p50 | Create-if-absent p50 | `If-Match` swap p50 |
| --- | --- | --- | --- | --- | --- |
| Worker (AMS) | WEUR | 44 ms | 52 ms | 231 ms | 257 ms |
| DO, hint `weur` (AMS) | WEUR | 34 ms | 54 ms | 220 ms | 244 ms |
| DO, hint `eeur` (MXP) | WEUR | 56 ms | 54 ms | 275 ms | 304 ms |
| DO, hint `enam` (MIA) | ENAM | 58 ms | 63 ms | 271 ms | 276 ms |
| DO, hint `wnam` (DEN) | ENAM | 77 ms | 81 ms | 316 ms | 322 ms |
| Worker (AMS) | ENAM | 122 ms | 129 ms | 440 ms | 493 ms |

No placement brought the median write under about 220 ms; the fastest single write was 124 ms.

The European bucket is the near one (reads are about 75 ms faster than ENAM, one transatlantic round trip), so distance does not explain the write latency. A write costs about 250 ms more than a read in the same region, and a 100 KB object is no slower than a 20-byte one. The cost is R2's write path.

Conclusions:

- R2's documented "1 per second" same-key limit applies to overlapping unconditional writes. Conditional writes, sequential or contended, were not throttled.
- R2 conditional writes are correct under contention through the Workers binding: one winner, clean failures for the rest.
- R2 write latency, not a rate limit, is what bounds an R2-hosted WAL: about 3–4 commits per second per partition, and collaborators see changes 200–400 ms later.
