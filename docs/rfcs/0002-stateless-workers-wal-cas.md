# RFC 0002: One Storage Mechanism for Stateless Workers and Durable Objects (Shared Head, WAL Files, CAS)

- **Status:** Draft (plan), rewritten 2026-12-01
- **Date:** 2026-12-01
- **Target Packages:** `syncbase-core`, `@syncbase/cf`, `@syncbase/node`, new `@syncbase/runtime` (extracted host-neutral core)
- **Client / Wire Impact:** None required. One optional additive parameter (`/sync/delta?wait=`) for long-polling.
- **Related:** [RFC 0001](./0001-pluggable-database-backends.md) decides *where rows live*. This RFC decides *how the segment engine stores and coordinates its data*. They share their first step (section 9).

---

## 1. Summary

Syncbase gets one storage mechanism, used by every host: Durable Objects, plain Workers, Lambda, containers and a single Bun process. It needs only an object store with conditional writes.

1. **A shared head.** One small mutable object per workspace partition, `head.json`, says what is live: the WAL files not yet consolidated, the newest segments, and a pointer to an immutable manifest listing all the other segments. It is only ever replaced with `If-Match`, and its size does not grow with the workspace.
2. **A WAL file per batch.** A commit uploads its group of events as one immutable file, then swaps the head to add a pointer to it. The swap is the commit point. A writer with a stale view fails the swap, catches up and retries, so there is no leader, lease or lock service.
3. **Consolidation once enough has accumulated.** When the unconsolidated WAL is large enough, it is folded into one segment (row state) and one pack (the deltas). Packs are kept forever, for client catch-up and as history, and are found by their key, not through the head.
4. **Reads verified against the head.** A worker keeps the head's ETag and does a conditional GET before serving. Everything else it holds is a cache of immutable objects.

Hosts differ only in how they batch, where they hold sockets, and whether they acknowledge before or after publishing (section 6). A Durable Object is the host that never loses the swap.

The design follows the same shape as Cursor's [Continuity](https://cursor.com/blog/git-at-any-scale) Git storage (WAL in object storage as the source of truth, a CAS-updated index, stateless nodes, batching to hide write latency), adapted to rows and deltas.

---

## 2. Goals and non-goals

**Goals**

- Correctness depends only on an object store with conditional writes and strong read-after-write consistency.
- No leader election, lease or synchronized clocks are needed for safety. Sending a workspace's writes to one instance is a latency optimization only.
- One on-disk layout and one commit core for Durable Objects and stateless workers. A workspace can move between hosts without converting data.
- Every delta is kept forever, so a client that was offline catches up without a full bootstrap, and the workspace has a complete history.
- Client SDKs and the wire protocol do not change.

**Non-goals**

- Storing rows in Postgres or DynamoDB tables. That is RFC 0001.
- Multi-region active-active writes to one workspace.
- Making an object-store commit as fast as DO SQLite. Batching hides the latency for throughput, and staged acknowledgement (section 6) hides it for delivery where a host can offer it.

---

## 3. What is stateful today

Everything below must become either an object behind the head or a rebuildable cache.

| State | Where (on `main`) | Problem |
| --- | --- | --- |
| All workspace rows in RAM | `WorkspaceSequencer.restoreFromStorage()` reads **every** segment and calls `engine.hydrateRows` | Cold start is O(workspace). Caps a workspace at the 128 MB isolate limit even on DOs. |
| Hot WAL, dedup table, manifest | DO SQLite `sb_wal`, `sb_dedup`, `sb_manifest` | Only reachable from the one DO. |
| Authoritative manifest | In DO SQLite; `publishManifestToR2()` writes `manifest.json` **unconditionally** | Two writers would silently overwrite each other. Edge readers see a copy that lags. |
| Deltas | Deleted from `sb_wal` at flush; segments keep only current row state | `readDelta` returns `rebootstrapRequired` once `afterSeq < flushedSeq`. |
| Compaction swap | `commitCompaction()` compares `expectedGeneration` in memory | Only safe because the DO is single-threaded. |
| Hot rows for reads | Edge Worker calls `seq.readHotRows()` / the Fan-out mirror | Reads depend on a live DO. |
| Sockets, write queue, hot-tail mirror, presence, CRDT coalescing | `WorkspaceFanout` | Needs a long-lived, addressable instance. |
| Rate-limit buckets | `_rateBuckets` | Per-instance only. |
| Storage interface | `R2BucketLike` has no etag, no conditional `put` or `get`, no `list` | Cannot express CAS at all. |

Two things already work in our favour: `EdgeSegmentReader` serves bootstrap, partial and query reads statelessly with byte-range reads, and segment v5 has a per-segment key Bloom filter with a point lookup (`SegmentReader::get`, `ReadView::get`).

---

## 4. Storage layout

Per workspace partition, under the existing prefix (`workspaces/<ws>` or `workspaces/<ws>/partitions/<partition>`):

| Key | Mutability | Written with | Contents |
| --- | --- | --- | --- |
| `head.json` | Mutable | `If-Match: <etag>` (first write: `If-None-Match: *`) | See below |
| `wal/<firstSeq, 20 digits>-<batchId>.sbwal` | Immutable | Plain put, unique key | One group commit: `batchId`, `prevSeq`, `firstSeq`, `lastSeq`, `events[]`, `subHashesBySeq`, `evictionsBySeq` |
| `segments/<id>.sbseg` | Immutable | Plain put, unique key | Row state. Unchanged format, capped at a maximum size (5.3). |
| `manifests/<id>.json` | Immutable | Plain put, unique key | The list of all compacted segments: id, level, key range, seq range, size, row count, schema version |
| `packs/<lastSeq, 20 digits>-<firstSeq, 20 digits>.sbpack` | Immutable | Create-if-absent | Consolidated deltas in seq order, with a footer index (seq to block offset, sync groups per block). Kept forever. |

`head.json` replaces `manifest.json`:

```ts
interface Head {
  formatVersion: 2;
  flushedSeq: number;         // segments cover everything <= this
  manifest: string | null;    // key of the immutable manifest listing every compacted segment
  l0: SegmentMeta[];          // segments written by consolidation since that manifest; emptied by compaction
  wal: WalFileRef[];          // unconsolidated WAL files, in seq order: { key, firstSeq, lastSeq, bytes, events }
  tombstoneWatermark: number; // as in today's manifest
  schemaVersion: number;      // as in today's manifest
  writer?: { id: string; epoch: number }; // present only while a staged host owns the workspace (section 6)
}
```

Compared with today's manifest, `wal` is new, and the segment list is split: the few newest segments stay in the head as `l0`, and the rest move to a manifest object the head points at. Everything else a worker needs is derived rather than stored, so it cannot disagree with the lists:

- `headSeq` is the `lastSeq` of the last WAL file, or `flushedSeq` when `wal` is empty.
- The ETag is the version. The head carries no generation counter.

Why these lists, and what bounds them:

- **`wal` is the commit point.** A batch is committed exactly when its pointer is in this list, so it has to be explicit. Consolidation empties it; the file cap (5.2) bounds it to a few dozen entries.
- **`l0` plus the manifest is the live set of segments.** It has to be explicit because compaction replaces segments, and a superseded segment can still hold rows whose tombstones have since been dropped; reading it would resurrect deleted rows.
- **Why the split.** Segments have a maximum size, so their number grows with the workspace: a 10 GB partition at 16 MB per segment is about 640 segments. A list that long cannot sit in an object that is rewritten on every commit and re-read by every worker. So the long, slowly changing list lives in an immutable manifest object, written only by compaction, and the head holds only what changes often: `wal` and `l0`, both bounded by thresholds that force consolidation and compaction.

**Packs are not in the head.** They are kept forever, so a list of them would grow without bound. It is also unnecessary: a committed event never changes, and a pack is only ever built from WAL files that were listed in a head, so every pack that exists is correct wherever it came from. Packs are found by listing keys. The key starts with the pack's last seq, so a listing with `startAfter = packs/<cursor>` returns exactly the packs that contain events after a cursor, in order. Overlapping packs (two workers consolidated the same files, or a merged pack and its inputs coexist for a moment) are harmless: the reader skips events it already has.

Properties of this layout:

- **The head holds pointers, not data.** It stays a few kilobytes however much is retained.
- **Everything except the head is immutable.** WAL files, segments and packs can be cached forever, by workers and by the CDN.
- **A worker catches up incrementally.** When the head's ETag changes it downloads only the WAL files it does not have yet.
- **Invariant:** state at `headSeq` = the segments in the manifest and `l0` (covering `<= flushedSeq`) folded with the events in `head.wal` (covering `flushedSeq + 1 .. headSeq`). The deltas after any cursor = the packs listed after that cursor (up to `flushedSeq`) followed by `wal`.
- WAL files and packs contain every sync group's events. They are never served to clients directly; workers filter by sync group as today.

### 4.1 Storage contract

```ts
// Replaces R2BucketLike. R2, S3, GCS, Azure, MinIO and local disk can all implement it.
interface ObjectStoreLike {
  get(key: string, opts?: { range?: Range; ifNoneMatch?: string }): Promise<ObjectBody | "not-modified" | null>;
  put(key: string, body: Bytes, opts?: { onlyIf?: { absent: true } | { etag: string } }): Promise<{ etag: string } | "conflict">;
  list(opts: { prefix: string; startAfter?: string; limit?: number }): Promise<{ objects: { key: string; size: number }[]; truncated: boolean }>;
  delete(keys: string | string[]): Promise<void>;
}

interface HeadStore {
  /** Returns "not-modified" when `knownEtag` is still current. */
  load(knownEtag?: string): Promise<{ head: Head; etag: string } | "not-modified">;
  swap(expectedEtag: string, next: Head): Promise<{ etag: string } | "conflict" | "unknown">;
}
```

`HeadStore` is the only coordination primitive. The Rust traits in `crates/syncbase-core/src/storage.rs` get the same additions (`ObjectStore::put_if`, etag on `get`; `WalStore` is reshaped into `HeadStore` plus plain object writes), so native embeddings and the Rust simulation tests use the same contract.

---

## 5. Protocols

### 5.1 Commit

```
commit(entries):
  view = cache[workspace] ?? load()             # head + its WAL files; rows are loaded lazily
  loop (bounded, jittered):
    plan = planCommit(view, entries)            # pure: validation, ACL, hooks, commands, LWW, evictions
    file = put("wal/<firstSeq>-<batchId>.sbwal", batch(plan, firstSeq = view.headSeq + 1))
    next = view.head with { wal: [...wal, ref(file)] }
    switch headStore.swap(view.etag, next):
      "ok"       -> view.apply(batch); push(batch); return plan.result
      "conflict" -> view.refresh(); continue    # the uploaded file is now an orphan; re-plan
      "unknown"  -> reload head: lists our batchId => ok, otherwise => conflict
```

Why this is correct with no leader: the swap succeeds only if the head is exactly the one the plan was computed against. A stale writer, a duplicate instance or a process that was paused cannot publish anything; it can only fail and catch up. There is no key reuse, so there is no slot-reuse hazard and no clock assumption.

`planCommit` is the shared commit pipeline RFC 0001 already calls for. Its read set is known before it runs: the op's `(model, id)` plus the keys inside a `batch` op. `CommandDefinition.apply` and `beforeWrite` only receive the target row.

**Batching is what sets throughput.** A worker that holds sockets queues every write that arrives while its commit is in flight and sends them all in the next one, as `WorkspaceFanout`'s write queue already does. Mutations per second scale with load while commits per second stay flat. A long-lived writer also pipelines: it uploads the next WAL file while the previous swap is still in flight, so its cadence is one swap, not two writes.

**Row state without hydrating the workspace.** `view.getRow(key)` is:

```
base = point lookup in the segments of view.head   # one segment per level by key range, plus l0; Bloom + range read, cached
row  = fold(base, events for key in view.head.wal)
```

The fold must tolerate overlap (an event already included in a newer segment). Per-field `fieldSeqs`, `recreatedSeq` and `checkpointCoveredSeq` already make it idempotent; a property test pins that down.

**Dedup.** Committed client event ids are written as rows of a system model (`__sb_dedup`, id = `clientEventId`, value = `seq`) at consolidation. A lookup checks the unconsolidated WAL in the view, then the segments, where the Bloom filter makes the common "never seen" case free. Compaction drops entries older than the dedup window. No wire change.

**Rate limiting.** Per-instance token buckets become approximate. Authoritative limits move to the gateway or stay approximate.

### 5.2 Consolidation

Consolidation turns a prefix of `head.wal` into a segment and a pack.

- **Trigger: only when there is enough.** Unconsolidated WAL bytes reach a target (to be tuned; start near 256 KB), or the file count or event count reaches a cap (they bound cold-start GETs and fold cost). There is no timer. An idle workspace simply leaves its few WAL files listed in the head, where they are already durable.
- **Work:** read the WAL files `W1..Wk`, build an L0 segment from the touched rows (read-through, as in 5.1), and write a pack with their events in seq order.
- **Edit:** `{ remove W1..Wk from wal, add the segment to l0, flushedSeq = lastSeq(Wk) }`, applied with a head swap. The pack is uploaded before the swap, so the deltas exist in a pack before any WAL file stops being listed. The WAL files are deleted after the swap.
- **The edit is rebasable.** It commutes with commits that were appended meanwhile. On a lost swap the worker reloads the head, checks `W1..Wk` are still listed, re-applies the same edit and retries. No work is redone.
- **Who runs it:** the worker that commits. A long-lived writer folds the edit into its own next commit swap, so it never competes with itself. Above a soft threshold it runs in the background; above a hard threshold (twice the soft one) a committer consolidates before committing, which is the backpressure that makes starvation impossible.
- **Packs are born large.** Because the trigger is size, most packs are full size. A consolidation forced by the file or event cap produces a smaller one; background pack merging (5.3) folds those together later.

### 5.3 Segment compaction and garbage collection

- **Compaction:** `compactWorkspaceR2` stops calling `sequencer.commitCompaction`. It merges segments, uploads the results and a new manifest object (the old list with the inputs removed and the outputs added), and applies the edit `{ manifest: old key -> new key, remove the consumed l0 ids }` through a head swap. Commits and consolidations that happened meanwhile do not conflict with it. If another compaction changed the manifest first, the edit is re-applied on the newer manifest when its inputs are all still listed, otherwise the output is discarded. The usual writer runs it, or delivers the result of an out-of-band compactor in its next swap; other replicas never recompact, they read the new head.
- **Compaction rule.** Today the library never compacts by itself: each host decides when to call `compactWorkspaceR2`, and every call merges *all* segments into one, rewriting the whole workspace in memory. The plan makes compaction automatic and leveled, with a maximum segment size (start near 16 MB, small enough to merge inside a 128 MB isolate):
  - `l0` segments come straight from consolidation and may overlap each other in key range. When `l0` holds `k` of them (start with 8), they are merged into level 1.
  - From level 1 down, the segments of a level have disjoint key ranges and each is at most the maximum size. A merge takes its inputs plus only the next-level segments whose key range overlaps them, and splits its output at the maximum size.
  - The work of one compaction is therefore bounded by a few segments, whatever the size of the workspace, and a row lookup opens one segment per level plus `l0`, not every segment.
  - The number of segments is unbounded (it is the data size divided by the maximum segment size), which is why the list is in the manifest object and not in the head. A manifest entry is about 200 bytes, so 10 GB is roughly a 130 KB manifest, rewritten per compaction, not per commit. At much larger sizes the manifest is split per level so a compaction rewrites only the levels it touched.
  - `SegmentMeta` gains the key range (`minKey`, `maxKey`), which the Rust type already has. Each entry's `syncGroups` list (used to skip segments at bootstrap) is capped; a segment touching more groups than the cap stores none and is simply never skipped.
  - Delete markers can only be dropped by a merge into the last level that covers the row's key range, because an older segment left out of the merge may still hold the live row; the Rust engine already forces the watermark to 0 for partial merges.
- **Packs:** kept forever. A background job merges runs of small adjacent packs into larger ones (geometric tiers), writing the merged pack before deleting its inputs. It needs no head swap, because packs are not in the head. This only keeps listings short; it is not needed for correctness. A workspace migrated from today's layout has deltas only from the migration onwards, so a cursor older than its first pack still re-bootstraps.
- **Deleting objects:** the worker whose swap removed an object from the head deletes it afterwards, as the compactor does today. A reader still holding the old head gets a 404, reloads the head and retries. If retries prove costly, a grace list can be added to the head later.
- **Orphans:** a sweeper deletes objects under `wal/`, `segments/` and `manifests/` that neither the head nor its manifest references and that are older than a safety margin (they are leftovers of lost swaps and of workers that died before deleting). It never touches `packs/`.
- **Limits to design for:** compaction on a 128 MB isolate needs a streaming k-way merge with range reads and multipart upload; today it materializes rows.

### 5.4 Reads

Every read starts with `headStore.load(knownEtag)`. `not-modified` means the worker's view is current. Otherwise it takes the new head and fetches only the WAL files it has not seen.

- `/sync/bootstrap`, `/sync/partial`, `/sync/query`: `EdgeSegmentReader` over the manifest's segments and `l0`, with hot rows folded from `head.wal` instead of `seq.readHotRows()`.
- `/sync/delta`: if the cursor is at or after `flushedSeq`, the events come from `wal` alone, which is the common case. An older cursor lists `packs/` after the cursor, reads those (range reads through the footer index), then `wal`. `rebootstrapRequired` is no longer triggered by age. It is returned when catching up would cost more than starting over: the listing gives the size of the packs after the cursor, and if those bytes plus the unconsolidated WAL exceed a factor of the segment bytes the client would bootstrap from, the worker answers with a re-bootstrap. It is also returned for a workspace whose packs start after the cursor (one migrated from today's layout).

Reads verified this way are consistent with the head as of the check, from any worker. A deployment may trade that for fewer requests with a bounded-staleness setting (skip the check if the view was verified within N ms); a stale read is still a consistent snapshot at some `headSeq`, and the client catches up from there.

### 5.5 Push

Push is a hint to check the head sooner. Losing one is harmless.

| Tier | How | Works on |
| --- | --- | --- |
| **0. Long-poll** | `/sync/delta?wait=25s`; the worker re-checks the head's ETag until it changes | Everything, including plain Workers and Lambda |
| **1. Poll** | A process holding sockets re-checks the head of each active workspace on an interval and feeds `WorkspaceFanout.broadcastDelta` | Containers, Bun nodes |
| **2. Notify** | The committing worker tells socket holders "workspace X changed" (or sends the batch); they verify against the head | DO RPC; containers + Redis/NATS/Postgres `NOTIFY`; Lambda + API Gateway WebSockets |

Presence, awareness and CRDT coalescing are ephemeral state inside `WorkspaceFanout`. With several socket-holding workers they need tier 2 to cross instances.

### 5.6 Hazards and how each is closed

| Hazard | What goes wrong | Guard |
| --- | --- | --- |
| **Stale or duplicate writer** | An instance commits from an old view. | Its swap fails `If-Match`. Nothing else is needed. |
| **Ambiguous swap** | The PUT times out; it may or may not have landed. | Reload the head and look for the `batchId`. |
| **Upload succeeded, swap lost** | A WAL file or segment exists but the head does not list it. | Invisible to readers by construction; the orphan sweeper removes it. A pack left by a lost consolidation is valid and stays. |
| **Ack lost after a successful swap** | The client retries a mutation that is already committed. | Dedup (5.1). |
| **Reader holds a deleted object** | Consolidation or compaction removed it. | On 404, reload the head and retry against the objects it lists now. |
| **Same-key throttling on the head** | The store limits writes to one key. | The head is only written conditionally. R2 did not throttle sequential or contended conditional swaps (section 11). GCS documents one write per second per object: there, commit at most once per second or use the alternative publish mode (section 8). S3 can return `409`; retry. |
| **Consolidation starved by commits** | A background swap keeps losing to back-to-back commits. | Rebasable edits, the committer folds them into its own swap, and the hard threshold forces it (5.2). |
| **Lost push** | A notification never arrives. | Reads are verified against the head; `prevSeq` gap detection and `/sync/delta` already repair it. |

---

## 6. Hosts

The layout and protocols above are the same everywhere. A host chooses how it acknowledges.

**Published mode (any host).** A write is acknowledged and pushed after the head swap. Any number of instances may write the same workspace. Delivery delay is one WAL upload plus one swap.

**Staged mode (a host with durable, uniquely owned local storage).** A write is made durable in a local staging log, acknowledged and pushed at once, and published to the object store in the background in larger batches. The host records itself in `head.writer` as the exclusive writer, so stateless workers forward writes to it instead of committing. Readers that verify against the head see everything published; the unpublished tail is served by the staging host, which is how the edge Worker and the sequencer already split bootstrap and hot rows today.

Staged mode is only safe when the staging storage is as durable and as uniquely owned as a Durable Object's: an acknowledged write that exists only in a staging log is lost if that log is. DO SQLite qualifies. A single node's disk qualifies for a single-node deployment. An autoscaled container's local disk does not.

| Profile | Compute | Mode | Push | Jobs |
| --- | --- | --- | --- | --- |
| **Cloudflare + DOs** | Worker + Sequencer/Fan-out DOs | Staged in DO SQLite (default), or published | Hibernated WebSockets | DO alarms |
| **Cloudflare, no DOs** | Workers | Published | Long-poll | Cron Triggers, Queues |
| **AWS serverless** | Lambda | Published | API Gateway WebSockets | EventBridge |
| **Containers** (Fly, K8s, Cloud Run) | `@syncbase/node`, N replicas | Published | In-process sockets + notify or poll | Timers |
| **Single node** | `@syncbase/node` | Staged on local disk, or published | In-process sockets | Timers |

What Durable Objects still add: a single instance per workspace that never loses a swap, millisecond acknowledgement through staging, hibernated WebSockets, and alarms. What they stop being: the place where the data lives. A workspace's objects are complete without the DO once its staging log is drained.

---

## 7. Throughput, latency and cost

- **Throughput is set by batch size, not by write latency.** Commits are serialized per partition by the head swap (about 3–4 per second on R2, section 11), and each one is a group commit (5.1).
- **Delivery delay in published mode** is one upload plus one swap, plus the wait for a swap already in flight: roughly 0.5–1 s on R2, and a few tens of milliseconds per write on S3 by AWS's documented figures (not measured here). In staged mode it is the local write, single-digit milliseconds.
- **Contention costs latency, not correctness or throughput.** With `k` instances committing to one partition, one wins each round and the others re-plan with a larger batch and upload again, so each instance's writes wait about `k` rounds. Mitigations, cheapest first:
  1. Group commit and pipelining inside each process.
  2. Partitions (`PartitionedWorkspaceSequencer` already gives independent heads per model or sync group).
  3. Affinity: rendezvous-hash a workspace to its usual writer, where the platform can route to an instance.
  4. Staged mode with an exclusive writer.
  5. For FaaS under sustained contention: an ordered queue per workspace (SQS FIFO group, Cloudflare Queues) with one consumer. Later, optional.
- **Price:** two writes per published commit, about $9–10 per million commits on R2/S3. One commit per second, around the clock, is about $24–26 a month per active partition; a lost swap is billed too. Staged hosts publish less often (for example once per second or per few hundred events), which lowers this. Verified reads add one conditional GET each, about $0.36–0.40 per million. Keeping every delta costs storage only: about $0.015 per GB a month on R2.

---

## 8. Alternative publish mode: the key is the claim

A commit can instead be a create-if-absent write of `wal/<headSeq + 1>.sbwal`, with the head changing only at consolidation. It is one write per commit instead of two (about 0.3 s on R2 including a check of the head), and it avoids rewriting one key on every commit.

It costs a hazard the shared head does not have: a stale writer can win a slot whose file was already consolidated and deleted. That needs either a re-check of the head after every append or a retention rule, and a cold worker has to list the WAL prefix to find the head.

It stays an option behind the same commit core, for stores that throttle same-key writes (GCS, if its documented limit is enforced) or where the second write's latency matters. It is not part of the first implementation.

---

## 9. How this relates to RFC 0001

```
SyncBackend (RFC 0001):    SegmentBackend | PostgresBackend | DynamoDbBackend
SegmentBackend (this RFC): commit core + HeadStore + ObjectStore (+ optional staging log)
Host:                      Durable Object | stateless Worker / Lambda | Bun process
```

- **Shared first step:** Phase 1 here is RFC 0001's Phase 1, the extraction of the commit pipeline.
- **Same primitive:** RFC 0001's Postgres advisory lock and DynamoDB conditional `headSeq` update are a compare-and-swap on a head. A Postgres or DynamoDB `HeadStore`, or staging log, is a possible later addition for object stores with slow writes.

---

## 10. Implementation plan

Each phase leaves `main` shippable and the deployed examples working.

### Phase 0: Storage contract and store conformance

- Add `ObjectStoreLike` (etag, conditional `put` and `get`, `list`) in `packages/cf/src/bindings.ts`; keep `R2BucketLike` as a deprecated alias.
- Implement it for the R2 binding (`onlyIf`, including `new Headers({ "If-None-Match": "*" })` for create-if-absent, confirmed in section 11), `S3ObjectStore` (`packages/node/src/s3-r2.ts`: `If-Match`, `If-None-Match`, `ListObjectsV2`, map 412/409/429), `FileSystemObjectStore` (exclusive create + rename), and an in-memory store with fault injection.
- Mirror the additions in `crates/syncbase-core/src/storage.rs`.
- `packages/cf/test/store-conformance.ts`: concurrent swaps have exactly one winner; create-if-absent; conditional GET; read-after-write; list-after-write. Runs against memory, disk and MinIO in CI, plus a manual smoke script for live R2 and S3.

**Exit:** all stores pass; nothing else changed.

### Phase 1: Extract the commit core (shared with RFC 0001 Phase 1)

- `commit-pipeline.ts`: `planCommit(view, entries)` as a pure function over a `CommitView` (`getRow`, `hasClientEvent`, `headSeq`).
- Define `Head`, `HeadStore`, the WAL file and pack codecs (`SBW1` framing), and the rebasable head edits.
- `WorkspaceSequencer` becomes a thin host over the core. Move the host-neutral parts into `@syncbase/runtime`; `@syncbase/cf` and `@syncbase/node` depend on it.

**Exit:** every existing test in `packages/cf/test` and `packages/node/test` passes unchanged.

### Phase 2: Row read-through (valuable on DOs by itself)

- `RowSource`: segment point lookups through `syncbase-wasm` (plan ranges, fetch, decode, as `wasm-codec.ts` does for queries) with a footer cache and a row LRU; WAL fold on top.
- Remove the hydrate-everything loop from `restoreFromStorage`.
- Dedup as `__sb_dedup` system rows; window expiry in compaction.

**Exit:** waking a sequencer on a workspace with many segments does O(touched rows) range reads; a property test shows read-through and fully-hydrated sequencers produce identical batches; DO memory no longer grows with workspace size.

### Phase 3: The new layout on Durable Objects (staged mode)

- `head.json` replaces `manifest.json`, with a one-time migration that writes a head from the current manifest.
- The sequencer publishes from its DO SQLite staging log: WAL files, head swaps, consolidation into segments and packs, pack merging, orphan sweep. `sb_manifest` goes away; `sb_wal` and `sb_dedup` hold only what is not yet published.
- Edge reads verify against the head and take hot rows from `head.wal` plus the DO's unpublished tail. `/sync/delta` lists and reads packs, so offline clients catch up without a bootstrap.
- Compaction through rebasable head edits; streaming merge.

**Exit:** the existing suites and the deployed examples (`examples.syncbase.org`) run on the new layout; a client offline across several consolidations catches up by delta; killing the DO at every await point loses no acknowledged write.

### Phase 4: Published mode and the stateless commit loop

- `StatelessCommitter` (5.1) with the per-instance view cache, pipelining, `batchId` read-back, and the soft and hard consolidation thresholds.
- `head.writer` handling: a stateless worker forwards to an exclusive writer or commits itself when there is none.

**Exit:** N committers sharing only a fault-injecting store (delays, dropped responses, 429s) produce a gap-free log equal to the oracle; a kill at every await point recovers; a workspace written by a DO can be drained and then written by stateless workers, and back.

### Phase 5: Stateless sync endpoints

- `createSyncbaseWorker`: `getSequencer` and `getFanout` become optional; new `runtime: statelessRuntime({ objectStore })`.
- `/sync/mutate` through `StatelessCommitter`; `/sync/delta?wait=`.
- First end-to-end target: `@syncbase/node` with several replicas over MinIO, because it runs locally and in CI. Then a Workers-only example on R2.

**Exit:** the example apps run on (a) three Bun replicas behind a round-robin proxy and (b) a Worker with no DO bindings, passing the existing client end-to-end suites.

### Phase 6: Push

- Head polling and a `NotifyBus` interface (in-memory, Redis or NATS, Postgres `NOTIFY`) in `@syncbase/node`.
- Awareness and CRDT relay over the bus.
- API Gateway WebSocket adapter.

### Phase 7: Options

- History features on top of the packs: point-in-time restore and an audit view.
- The key-as-claim publish mode (section 8), if GCS needs it.
- Local-disk staging for single-node deployments.

### Phase 8: Verification, run alongside phases 3–6

- **Quint:** new `SharedHead` module in `specs/syncbase.qnt` with actions `refresh`, `uploadWal`, `swapCommit`, `consolidate` (with rebase), `compact`, `mergePacks`, `stagedAck`, `publish`, `crash`. Invariants: the log is gap-free; no acknowledged write is lost (published: it is in the head; staged: it is in the head or the staging log); segments folded with `wal` equal the oracle; the packs listed after any cursor followed by `wal` reproduce the oracle from that cursor, including while packs overlap or are being merged.
- **Simulation:** extend `crash-consistency.test.ts` and `network-sim.test.ts` with the fault-injecting store; add the Rust equivalent next to `tests/crash_consistency.rs`.
- **Real stores:** a soak test against MinIO with process kills, and a billed smoke run against R2 and S3.
- **Benchmarks:** commits per second and delivery delay p50/p99 per host and store, conflict rate against writer count, cold-start time against workspace size, conditional-GET latency on R2 (not measured yet).

---

## 11. Measurements: R2 conditional writes (2026-12-01)

A short test, not a benchmark: a temporary Worker (colo AMS/LHR) with an R2 binding to a scratch bucket in WEUR, about 600 writes of tiny objects over a few minutes. Both were deleted afterwards. It says nothing about sustained load over hours or about other regions.

| Test | Result |
| --- | --- |
| Sequential `If-Match` swaps on one key, back to back | 200 of 200 succeeded at 2.6–3.8 per second; none throttled |
| Sequential unconditional puts on one key | 40 of 40 succeeded at 4.0 per second |
| 5, 5 and 20 concurrent `If-Match` swaps with the same etag | Exactly one winner each time; the rest got a precondition failure, no 429 |
| 3 independent requests, each 30 sequential `If-Match` swaps on one key | 30 succeeded, 60 precondition failures, no 429; 4.3 swaps per second combined |
| 10 concurrent unconditional puts on one key | 6 succeeded, 4 failed with `Reduce your concurrent request rate for the same object. (10058)` |
| Sequential create-if-absent on fresh keys (the alternative publish mode, section 8) | 40 of 40 succeeded at 4.6 per second; re-creating an existing key failed the precondition |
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
- R2 write latency, not a rate limit, bounds how often the head can be swapped: about 3–4 commits per second per partition. Each write takes 200–400 ms, so a published commit (upload plus swap) reaches collaborators after roughly half a second.
- Object size is free at this scale, so larger batches cost nothing extra per commit.

---

## 12. Open questions

1. **Default mode on Durable Objects:** staged (proposed; keeps today's millisecond acknowledgement) or published (one behaviour everywhere, about half a second of delivery delay on R2, and lets DOs and stateless workers write the same workspace at once).
2. **Thresholds:** the consolidation byte target and file and event caps, the maximum segment size, the compaction fan-in `k`, and the catch-up-versus-bootstrap factor all need measuring. The plan starts near 256 KB, 64 files, a few thousand events, 16 MB, `k = 8` and a factor of 1.
3. **Listing latency:** deep catch-up needs one `list` call on `packs/`. Its latency on R2 is not measured yet. If it is slow, the head can carry the keys of the last few packs as a shortcut for the common "slightly behind" case.
4. **Dedup shape:** system rows (no wire change, proposed) or a per-client monotonic counter (one row per client, but an additive wire field and stricter client ordering).
5. **Package split:** a new `@syncbase/runtime`, or keep the host-neutral core inside `@syncbase/cf` and rename later.
6. **Verified reads on R2:** a `head` took 34–56 ms in the tests below and a conditional GET was not measured. If it is too slow to do on every read, the bounded-staleness setting becomes the default there.
