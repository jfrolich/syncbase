# RFC 0006: Server Commands and Minimal Transactional Outbox

- **Status:** Implemented (v3.1 with the ephemeral streaming revision).
- **Date:** 2026-12-18
- **Packages:** `@syncbase/client`, `@syncbase/runtime`, `@syncbase/cf`, `@syncbase/node`, `@syncbase/cli`, `@syncbase/schema`, Swift (`syncbase-ffi` / `syncbase-core`), and the Rust sync server.
- **Wire & storage impact:** Acknowledged `hello`, atomic live evictions, contiguous mirror repair, page-prefix cursors, subscription-filtered HTTP delta, ephemeral scoped previews, durable command receipts, and `formatVersion: 4` two-clock WAL/manifest substrate.
- **Related:** [RFC 0002](./0002-stateless-workers-wal-cas.md), [RFC 0003](./0003-search-index-on-object-storage.md), [RFC 0004](./0004-main-thread-cache.md), [RFC 0005](./0005-scoped-sync-sources.md).

`defineServerCommand`, `defineOutboxHandler`, and `defineSyncbaseApp` let one application ship atomic server business rules, crash-safe background handoff, and authenticated HTTP routes on Cloudflare Workers (Durable Objects + R2) or self-hosted Bun with a single deployment.

The architecture enforces a strict two-layer boundary inside that single deployment:

- **Syncbase core owns state transitions and minimal durable handoff.** Server commands validate invariants, mutate domain rows, record durable receipts, and emit explicit outbox obligations in one isolated, atomic transaction. Private transaction state (`sb_receipts`, `sb_outbox`) advances on an independent durable transaction clock (`commitPosition`) and never enters the domain replication log (`domainSeq`).
- **Application handlers (or an optional executor library) own external I/O and workflow semantics.** By default, handlers execute in-process inside `ScopedRoomDO` / `ScopedSyncRoom` (keeping Cloudflare at **3 Durable Objects total**, with no `RunnerDO`) or `SequencerDO` / `WorkspaceSequencer`. Long waits (human approvals, Modal builds, webhooks) are modeled either as explicit Syncbase rows + server commands + delayed `deliverAt` timeout jobs, or via an optional in-process task library layered on top of this minimal outbox.

### Explicit non-goals

- No LLM SDK, prompt management, or agent framework in Syncbase core.
- No implicit row-predicate scheduler (`defineEffect`), no `__sb_effect` rows in the domain replication log, and no sparse domain sequence numbers.
- No `RunnerDO` Durable Object class on Cloudflare.
- No workflow-engine primitives (`park`, `signals`, `memo`, `onCancel`, or `outbox.offload`) in Syncbase's core storage format — those belong in an optional higher-level executor package or adapter.
- No global workspace rate limiter, no heuristic hop counters (`maxHops`), and no cross-tier atomic transactions.

---

## 1. Phase 1a: Sync, reconnect, and streaming correctness

Phase 1a ships independently of commands and the outbox.

### 1.1 Normative prefix invariant (HTTP pages and live WebSocket delivery)

Every cursor-advancing delivery — HTTP delta readers (`WorkspaceSequencer.readDelta`, `WorkspaceFanout.readDelta`, `PartitionedWorkspaceSequencer.readDelta`, `EdgeSegmentReader.readDeltaFromPacks`, Rust server) **and** live WebSocket broadcasts (`WorkspaceFanout.broadcastDelta`, Rust `ws.rs`) — must satisfy one rule:

> Applying any cursor-advancing batch or page must produce the exact state obtained by applying the authorized, subscription-filtered prefix through its returned cursor (`headSeq` / `partitionSeqs`), including all and only the evictions caused by events within that prefix, as one logical client transaction.

Concrete requirements:

- **Atomic live evictions:** Include `evictedKeys` inside the single cursor-bearing `delta` batch on WebSockets (both TS `WorkspaceFanout.broadcastDelta` and Rust `crates/syncbase-server/src/ws.rs`). Never emit a cursor-advancing `delta` frame followed by a separate `evict` frame for the same prefix.
- **Sliced page evictions:** Compute evictions strictly over the sliced prefix returned on that page — never fold the full tail and attach page-2 evictions to page 1. If a row leaves and re-enters within the same page, cancel the earlier eviction.
- **Exact covered cursors:** When `hasMore: true`, `headSeq` (and each `partitionSeqs[pid]`) is the exact last sequence covered by that page, never the future head. Untouched partitions retain their previous cursor.
- **Client paging:** `HostSync.catchUp` and Swift `SyncbaseClient.swift` continue paging while `hasMore` is true (including across empty filtered pages), advance explicitly to the covered cursor on every page, and reject any page claiming `hasMore` without cursor progress.

### 1.2 Contiguous mirror coverage and finite `hello_ack` handshake

1. **Contiguous hot mirror:** `WorkspaceFanout.recordHotTail` must verify contiguous sequence coverage per partition. Out-of-order arrivals or missing interior sequences must invalidate the affected mirror range instead of storing a hole and returning `hasMore: false` across it.
2. **Authoritative handshake:** On `hello`, install `subscriptions`, `lastSeq`, and `partitionSeqs`, then sample the durable authoritative head via `SequencerRpcClient.getHeadSeq(groups)`. In `@syncbase/node` cluster mode, `getHeadSeq` must throw `"owner unavailable"` (closing the socket with code `1012` so the client reconnects) whenever `attach()` fails to reach an authoritative owner; it must never synthesize `{ headSeq: 0 }`.
3. **Finite repair target:** Send `{ type: "hello_ack", headSeq, partitionSeqs?, dataIds?, ackId?, capabilities? }` and advance the socket's live send boundary to at least that durable vector without dropping concurrent broadcasts. Clients buffer live frames during handshake up to a bounded byte cap (restarting repair if exceeded), catch up over HTTP until every partition cursor reaches the **finite** **`hello_ack`** **target vector** (never chasing an unbounded moving head; falling back to authoritative sequencer repair if a mirror cannot prove contiguous coverage through that target), drain overlapping buffered live frames in order using normal dedup/gap handling, and only then flush pending writes. Never advance durable cursors through unconfirmed speculative events.
4. **Handshake timeout & servers without a head:** Define a client handshake timeout (default 10s from creating the socket, triggering reconnect) that pauses while a snapshot or slices load during repair, and ordinary HTTP catch-up for a server that cannot read its head and so omits `hello_ack`, as Syncbase Cloud does (detected by the missing capability).
5. **Changing authorization:** The TypeScript host increments its authorization epoch and cancels the old socket and reads before waiting for the publication queue. The queue discards stale frames and replies, retries partial and window loads under current groups, and purges rows outside the new union. Requested groups do not count as held until a snapshot covers them. The fresh hello retains authorized partition cursors and triggers replacement if a partition disappeared. A fan-out that loses authorization during the head read closes with `1012` instead of acknowledging that vector.
6. **Live repair:** Each socket owns its repair requests through close, error or replacement. Each delta and point read has a 10-second deadline. A snapshot or slice load fails only after 10 seconds without data, however long it takes in all. Failure retires the socket and queued successors. Retry with bounded backoff from the applied prefix, even if the next broadcasts are all filtered.
7. **Snapshot fallback:** Recheck the finite target after every workspace or room snapshot, including a cold room attach. Continue repair from the snapshot cursor if it falls short. Reconnect on a stalled cursor or repeated replacement within the same repair.
8. **Replica coverage:** Track requested groups separately from held groups. Keep one record of what the replica holds and follows: whole slices, parts of slices and rows by ID. Persist the narrowed coverage and purge together before completing a group shrink, even if only metadata changed. Read the kept slices and rows before a replacement clears anything. An eviction invalidates outstanding partial and window answers, including during their own catch-up. Refetch before hydration, publication or marking a slice complete. If a point read needed to complete an entering row fails or is cancelled, do not advance its source cursor.

### 1.3 Subscription-filtered HTTP catch-up and historical ACL metadata

- The TypeScript Worker and Node routers and the Rust server intersect authenticated groups with the requested `syncGroups` on bootstrap, delta, partial reads, each partial-batch item and WebSocket hello. Omission keeps all memberships; an empty list selects only public rows. Use the effective groups for partition selection, head sampling and live routing.
- Group names must be non-empty and cannot contain commas. An empty array selects public rows; `[""]` is invalid. Check the current room ACL against the effective groups for each scoped read, including every item in a batch. Reject the request if any item lacks access.
- Serialize group transitions. A repeated shrink must wait for the purge and retry a failed manifest write. Evictions invalidate pending reads even if they remove no local rows. Closing a list or a tab removes nothing from the replica. The one cleanup runs when the host opens the replica, before it answers a tab, and not when another tab shows rows of it (a leader change or a handover): it drops the lists and rows used longest ago, past 200 lists and 1,000 rows.
- Read required bases for entering rows before publishing any part of a page. Apply completions, events, evictions and cursor together. Skip the read for a row the same page evicts. A read that finds no row, at a cursor that covers the patch, means the row is already gone: keep the patch as a hidden incomplete row and advance, because a later page says how it left. A failed or cancelled read, or an answer older than the patch, leaves the previous prefix intact in memory and on disk.
- `GET /sync/delta` accepts optional subscription hashes (`subscriptions`) for Workspace Core catch-up (RFC 0005 scoped rooms remain the primary physical isolation mechanism for agent sessions).
- Persist per-row historical routing metadata for **every touched row** in multi-row batches across SQLite WAL records, fan-out mirrors, and delta packs: previous and new sync groups, previous and new subscription hashes, full-row materialization on access gain, and secondary-row removed groups inside delta pack block skip indexes so readers cannot skip blocks containing secondary evictions.
- When history lacks routing metadata, return `rebootstrapRequired: true`. The Rust server refuses to open a binary WAL of another version.
- Filter multi-row batches **per inner row**, never by a union of hashes across the batch.
- Adding a new subscription requires bootstrapping that slice: a cursor through seq 500 for subscription A does not certify coverage through seq 500 for newly added subscription B.
- Subscription hashes are routing hints only; sync-group and scope ACL checks always run independently.

### 1.4 Atomic native cursor persistence and partition vector rules (Swift / `syncbase-core`)

- `syncbase-core` and `syncbase-ffi` persist `partitionSeqs` atomically inside the native engine alongside applied rows and evictions, and filter partitioned `apply_server_batch` events by their partition's cursor rather than discarding them against the scalar `headSeq`.
- **No scalar inheritance for unknown partitions:** Once a client uses vector semantics (`partitionSeqs`), a newly authorized partition absent from `partitionSeqs` must start from cursor `0` (or explicit bootstrap) in `PartitionedWorkspaceSequencer.readDelta` — never inherit scalar `afterSeq` from another partition. Removing authorization for a partition purges its local rows and clears its retained cursor so later reauthorization bootstraps cleanly.

- Partial hydration preserves field clocks without advancing replication coverage. Use the original source sequence for every field, independent of the aggregate head. Partitioned pages and live batches carry `evictedKeys: [{ model, id, partitionId, seq }]` at the leaving event's position. Apply only evictions in the newly covered source interval and only to rows owned by that source with `updatedSeq <= seq`. A hydrated A:70 survives A:6 and B:1001 but leaves at A:71. Never split the page into extra requests.
- **Row IDs:** Every row ID is a UUID of any version, lowercase and with dashes, and no option turns this off. One spelling means one UUID cannot name two rows. Servers check each write as it arrives, after schema migration, and again on what `beforeWrite`, commands and trusted code produce. The check needs no stored row. Replaying committed events does not repeat it. The client engine makes the same checks on each new local write and on what a command expands to, so an invalid write is neither shown nor queued. A saved write that fails them later is dropped and reported. `generateId()` gives a random UUID and `stableId(...parts)` a version 5 one.
- **Partition routing:** IDs are unique across the workspace, so the partition routes a write and is not part of a row's identity. In a split by sync group, field or custom rule, every write carries `op.partition`. The client fills it in from the row it shows or a new row's data. The partition checks the write against its own rows, with no lookup and no extra storage write. It rejects a missing partition (`partition_required`), one the caller cannot access (`forbidden`), a new row whose data gives another partition (`cross-partition write`), an edit that would move the row (`immutable_partition_key`), and an edit to a row it does not have (`row_not_in_partition`). Hash and model splits, scoped rooms and unsplit workspaces name no partition. To transfer an entity, create a new ID in the destination and delete the original in its source. These are independent commits.
- **Clashing IDs:** Uniqueness is the app's responsibility. If two partitions hold a live row with one ID, replicas and merged queries keep the row of the partition whose name sorts first, whole. A replica compares only rows it receives, so a client that loaded slices can show the second row while the first is outside them. A deleted, incomplete or evicted row gives way to a live one. The rest of the batch applies, both cursors advance, an edit goes to the partition of the row on screen, and the client reports the model, ID and both partitions. Never compare field clocks across partitions or raise one partition's sequence to match another's.
- **Group routing:** `syncGroupPartitionResolver` routes a row to its first group unless a model override applies. A reader who belongs only to another group can miss that partition. Use a single-partition workspace or `ScopedSyncRoom` for multi-group or public rows.
- SharedWorker host protocol 3 prevents older tabs from rebinding to a host with the new preview format. The OPFS layout version is 4: a replica in another layout is discarded and loaded again, with its pending edits rebased on the new snapshots.

### 1.5 Ephemeral scoped previews (`StreamRelayFrame`)

Client patches always use the normal FIFO commit path. They never produce previews. Only a scoped outbox handler may call `ctx.stream(model, id, field, value, expectedBaseSeq?)`. The owner verifies the active lease under the commit lock, reads the live row, rechecks the lease and sends a full replacement string to authorized room subscribers that advertised `capabilities: ["stream_relay"]` in `hello`. Other clients receive durable changes only.

If supplied, `expectedBaseSeq` must match the row's `updatedSeq` under the same lock or the call fails with `stream_closed` before relay. Without it, each call binds to the current row, so a delayed or retried producer can preview on a cancelled version. Retain the original version across retries rather than rereading it after cancellation.

```ts
interface StreamRelayFrame {
  scopeKey: string;
  model: string;
  id: string;
  field: string;
  value: string;
  baseSeq: number;   // durable room row's updatedSeq
  attempt: number;   // job.leaseEpoch, incremented on every durable claim
  streamSeq: number; // starts at 1 in each handler invocation
}
```

Scoped rows preserve room sequences independently of the workspace clock. The client accepts a preview only for a live row with exactly that `baseSeq` and a strictly increasing `(attempt, streamSeq)` for that scope, row, field and version. A retry at `(2, 1)` supersedes `(1, 7)` even after an uncounted nack. Use one producing job per field and row version: lease epochs are job-local.

Any durable update or delete of the row, including inside a batch, supersedes all its previews. An older frame cannot override that commit even after restart or if it arrives first among the previews. A private ack or cancellation alone does not change the row. Finalize or cancel with a row write. Neither the row nor the job stores stream metadata; detaching discards the overlay and its in-memory ordering history.

### 1.6 Capability matrix

| Host / Surface | Phase 1a (Sync) | Phase 1b (Commands + v4 substrate) | Phase 2 (Minimal outbox) |
| --- | --- | --- | --- |
| `@syncbase/runtime` / `@syncbase/cf` / `@syncbase/node` | Full | Full | Full |
| `@syncbase/client` (TS) | Full | Full | Transparent (outbox off sync stream) |
| Swift (`syncbase-ffi` / `syncbase-core`) | Full (persisted `partitionSeqs` + atomic evictions) | Full (client submission + receipts) | Transparent |
| Rust `syncbase-server` | Full (wire parity, `hello_ack`, atomic live evictions, page-prefix) | Explicitly rejects `MutationOp::Command` with `unsupported_command_host` | Not applicable |

**Storage version (`formatVersion: 4`):** A source without receipts or an outbox stays on format 3. The first receipt or job moves it to format 4: the owner recovers and consolidates its v3 WAL history, initializes `commitPosition = flushedSeq`, and publishes the v4 manifest before it admits the first v4 WAL batch. V4 envelopes use a distinct outer tag. A source never returns to format 3.

---

## 2. Phase 1b: Isolated transactions, durable transaction substrate, and server commands

Phase 1b moves the two-clock durable transaction substrate and receipt storage forward so Phase 1b is a complete, independently verifiable transactional backend before Phase 2 adds the outbox.

### 2.1 Two-clock durable transaction substrate (`domainSeq` + `commitPosition`)

Every source maintains **two explicit, independent clocks**:

| Clock | Advances on | Used by |
| --- | --- | --- |
| `domainSeq` | Domain events only (`put`, `patch`, `delete`, `crdt*`, `batch`) | Client cursors, `hello_ack`, delta packs, L0 `.sbseg` segments, RFC 0005 search projections (`projectedSeq === durableSeq`) |
| `commitPosition` | **Every** durable source transaction (domain-only, receipt-only for an accepted command without domain events, domain + outbox, or outbox-only) | Contiguous WAL recovery & dedup, manifest cut, private receipt/outbox snapshots, takeover sealing, follower bundle trimming & GC |

### SQLite storage (Cloudflare DOs and Bun standalone)

- Every SQLite host must provide a real synchronous transaction (`sql.transactionSync`):
  - `@syncbase/node` `openDiskSqlite` implements `transactionSync` via `bun:sqlite`'s `db.transaction(fn).immediate()`.
  - `DoSqliteWalStore` rejects any custom SQLite adapter lacking `transactionSync` at startup (removing the non-transactional `fn()` fallback).
  - Default `PRAGMA synchronous = FULL` on standalone disk SQLite for crash + power-loss durability, with explicit opt-in `sqliteSynchronous: "NORMAL"`.
- Tables `sb_meta`, `sb_wal`, `sb_receipts`, and (in Phase 2) `sb_outbox` live in one SQLite database and commit atomically inside one `transactionSync`. `sb_meta` persists `{ workspaceId, scopeKey?, commitPosition, formatVersion }` inside each database so standalone cold discovery recovers real source identities regardless of SHA-256 filenames.

### External-WAL storage (Bun cluster — both `epoch` and `follower` WAL modes)

- `WalBatchV4` uses an incompatible v4 envelope tag and carries `{ formatVersion: 4, batchId, epoch, batchNum, commitPosition, firstSeq, lastSeq, events, receipts?, outboxOps? }` (`firstSeq = 0, lastSeq = 0` when a transaction has zero domain events).
- **Contiguous recovery:** Both `ObjectEpochWalStore` and `FollowerWalStore` recover all batches with `batch.commitPosition > manifest.flushedCommitPosition`, verify **strict contiguity** (`manifest.flushedCommitPosition + 1 .. maxCommitPosition` with zero gaps and zero conflicting payloads for the same `commitPosition`), and fail closed (refusing to serve or advance the manifest) if a gap or divergence is detected.
- **Takeover & consolidation:** Consolidation runs whenever `_dirtyKeys.size > 0 || _receiptsDirty || _outboxDirty` (including takeover tails with zero dirty domain rows). Track a monotonic `dirtyGen` per private store so writes landing while an earlier snapshot uploads never clear the dirty flag for newer state.
- **Immutable private snapshots:** Consolidation writes a brand-new immutable object at:

```text
<prefix>/txstate/<epoch>/<commitPosition>/<uniqueId>.json
```

  holding durable `receipts` (and in Phase 2, live `outbox` state), never overwriting an existing object key in place. Manifest CAS atomically publishes `{ epoch, flushedSeq, flushedCommitPosition, txStateSnapshotKey, formatVersion: 4 }`. Unreferenced old snapshots are reclaimed by GC after the normal grace period.

- **Follower bundle GC:** Follower log/bundle trimming tracks each source's `flushedCommitPosition`, never reclaiming a bundle containing un-consolidated receipt-only or outbox-only batches.
- **Fan-out separation:** Public fan-out bus messages carry only `events` (`domainSeq`), physically excluding `receipts` and `outboxOps`.

### 2.2 Isolated transaction view, publication barrier, and speculative relay

Replace eager mutation of authoritative state during `planCommit` with a four-stage pipeline under `lockCommits()`:

```text
1. Prepare against an isolated transaction view (with per-command savepoints inside coalesced batches)
        ↓
2. Validate every primitive op (post-migration and post-beforeWrite), policy, tombstone, boundary, and fence
        ↓
3. Commit durably in one atomic storage transaction (SQLite transactionSync or single WalBatchV4 append)
        ↓
4. Atomically swap/publish the committed in-memory view, cursors, receipts, and fan-out
```

Rules:

- Concurrent readers (`getHeadSeq`, `readDelta`, `readHotRows`, `readTail`, `performFlushL0ToR2`) observe **only Stage-4 published state**. `performFlushL0ToR2` acquires `lockCommits()` on both SQLite and external-WAL paths.
- **Per-command savepoints:** Within a coalesced multi-user batch, commands see read-your-own-writes from earlier accepted commands; a validation rejection rolls back only that command's savepoint and preserves accepted neighbors.
- **Speculative relay disabled on command/outbox sources:** Sources configured with `serverCommands`, durable receipts, or `outbox` disable `speculativeRelay` (incompatible configurations are rejected at startup). Document that `lockCommits()` serializes durability round-trips for these sources; keep group-commit coalescing in `WorkspaceFanout` to amortize throughput.
- **Four failure classes:**
  1. *Application rejection / validation error (Stages 1–2):* Roll back that command's savepoint, return rejection, keep sequencer healthy.
  2. *Provably rolled-back storage error (Stage 3, e.g. SQLite rollback):* Discard isolated view, fail call, keep sequencer healthy.
  3. *Ambiguous durable append (Stage 3, e.g. external WAL timeout) or fenced/corrupt storage:* Fence/stop owner (`walBroken = true`) for takeover recovery.
     Broken or replaced owners cannot publish SQLite maintenance state. The SQLite manifest head never decreases; opening a source repairs a stale head from the highest surviving WAL sequence.
  4. *Stage-4 in-memory publication failure (Stage 3 succeeded, adoption failed):* Immediately stop serving the partially adopted view (`walBroken = true`) so the owner recovers cleanly from durable storage and retries receive the durable receipt. Keep per-socket WebSocket send failures and notification hook errors isolated from authoritative view adoption.

### 2.3 Durable command receipts and caller-qualified routing

- Every accepted client or trusted command with a receipt key stores a durable `CommandReceipt` in `sb_receipts` (and `txstate` snapshots on external WAL) inside the same transaction as its domain/outbox writes:

```ts
interface CommandReceipt {
  /** Canonical tuple-encoded key: encodeTuple([namespace, idempotencyKey]) — never `:` string concatenation. */
  key: string;
  /** SHA-256 fingerprint of normalized logical request (command/op, target, payload — excluding ephemeral leaseToken). */
  fingerprint: string;
  /** Client schema version of the request. */
  clientSchemaVersion?: number;
  commitPosition: number;
  domainSeq: number;
  createdAt: number;
  jobId?: string; // set for job-bound commits, pruned with the job
}
```

- **Retry rules:** Re-submitting an existing `key` with the **same** **`fingerprint`** acknowledges the original commit idempotently. Re-submitting an existing `key` with a **different** **`fingerprint`** fails explicitly with `receipt_conflict`. The two are only compared when both requests carry the same client schema version: a client migration can rewrite a command that was saved before an app upgrade, and its key still proves that it committed.
- **The event carries the command's `clientEventId`**, as a plain write's event does. The sender then drops its preview in the same step that shows the result, live or through a catch-up. When the ID already belongs to another commit (another caller's request with the same ID, or a request whose receipt was pruned), the event gets a new random ID.
- **Rejections leave no receipt.** A rejected command, job-bound commit or projection changed nothing durable, so a retry validates again. Storing rejections would make rate limits, a full backlog and row state that later changes permanent.
- **Retention:** Receipts without a `jobId` are kept for `receiptRetentionMs` (default 7 days) and at most `maxRetainedReceipts` (default 10,000) per source. A transaction that adds a receipt prunes the expired ones in the same WAL record. A retry after that runs as a new command.
- **Commands from before receipts:** The source records its head as `receiptsFrom` (`sb_meta`, v4 manifest) when it first keeps receipts, and keeps them from then on. Without a receipt, an ID whose dedup entry is at or below `receiptsFrom` is acknowledged. Later dedup entries belong to plain writes and prove nothing about a command.
- **Originator routing (fixing multi-caller collisions):** `WorkspaceFanout.pumpWriteQueue` and `routeBatchResults` route replies using an **internal server-generated request correlation ID** per submission (never a bare `Map<clientEventId, WebSocket>`), and send the originator an explicit durable receipt (`ackedClientEventIds`, with `headSeq: 0`) whenever no event it can see confirms the write: its groups or subscriptions hide the event, or the command had no domain event.

### 2.4 Server commands (`defineCommand` / `defineServerCommand`) and write policies

- Shared `defineCommand({ name, model, serverOnly: true, preview? })` queues offline; authoritative server results replace previews.
- `defineServerCommand<T>({ name, model, internalOnly?, execute })`:
  - Server definitions take precedence over shared `apply` definitions.
  - Public entry points strip `trusted`, reject `internalOnly` commands, and reject client-supplied fences/acks.
  - `execute(ctx)` runs inside the isolated transaction view with `workspaceId`, `partitionId?`, `scopeKey?`, `scopeId?`, `nowMs`, `userId`, `userSyncGroups`, `trusted`, `model`, `id`, `current`, `payload`, `getRow(model, id)`, and `reject(reason)`. `ctx.getRow()` is a trusted source-local read; the server command author owns authorization of any data derived from rows outside `ctx.userSyncGroups`. No external network I/O is permitted inside `execute`.
  - Expansions must produce primitive ops only (reject nested `batch`/`command`), do not inherit untrusted caller `syncGroups` hints on related rows, stamp the scope ACL on every primitive inside a `ScopedSyncRoom`, and validate every primitive post-migration and post-`beforeWrite`.
  - Client commands must produce at least one mutation or outbox emit; trusted commands paired with an outbox ack may return `{ mutations: [] }`.
- `ModelWritePolicy` (`serverOnly`, `serverOnlyFields`, `allowPut`, `allowPatch`, `allowDelete`, `allowCrdt`, `allowCommand`, plus `beforeWrite`) governs direct client writes. Neither a hook nor a shared command may assign a sync group the caller lacks; server commands may. Authorized server expansions and trusted writes bypass client policies, never tombstone or scope/partition boundaries. No writer may give a declared CRDT field a plain value, because that would replace the document.

---

## 3. Phase 2: Minimal source-local transactional outbox (`sb_outbox`)

Phase 2 layers `sb_outbox` on top of Phase 1b's two-clock transaction substrate, immutable `txstate` snapshots, and durable receipts.

### 3.1 Minimal outbox record schema and scheduling rules

```ts
interface OutboxEmit {
  /** Immutable, never-reused obligation ID within this source. */
  id: string;
  topic: string;
  payload: unknown;
  version?: number;
  /** Optional durable serial lane (earliest-due serial execution). */
  lane?: string;
  /** Earliest execution time in epoch ms (default: now). */
  deliverAt?: number;
}

type OutboxStatus = "pending" | "running" | "done" | "dead";
type FailureDisposition = "retry" | "permanent" | "ambiguous";

interface OutboxJob<Payload = unknown> {
  readonly id: string;
  readonly topic: string;
  readonly version: number;
  readonly lane?: string;
  readonly payload: Payload;
  readonly commitPosition: number;
  /** Zero-based insertion ordinal within the emitting transaction (total order tie-breaker). */
  readonly emitOrdinal: number;
  readonly domainSeq: number;
  readonly status: OutboxStatus;
  readonly deliverAt: number;
  readonly replay: "safe" | "unsafe"; // persisted on claim; cannot be weakened by a later deploy
  readonly leaseToken: string;
  readonly leaseExpiresAt: number;
  readonly leaseEpoch: number; // claims, including reclaims
  readonly attempts: number;   // counted nacks
  readonly restarts: number;   // expired leases
  readonly interrupted: boolean;
  readonly lastError?: string;
  readonly createdAt: number;
  readonly updatedAt: number;
}
```

Invariants:

- **Strict idempotent emit:** Re-emitting an existing `id` with the **identical** `(topic, version, payload)` is an idempotent no-op; re-emitting an existing `id` with a **conflicting** `(topic, version, payload)` fails explicitly with `outbox_id_conflict` (never silently discarding a different job).
- **Aligned idempotency horizon:** Obligation IDs are intended to be immutable and never reused for the lifetime of a source. Bounded retention (`outboxDoneRetentionMs`, default 24h, and `maxRetainedDoneIds`, default 10,000) trims `"done"` IDs and their corresponding job receipts **together on the same** **`commitPosition`** **boundary** so a pruned done ID can never collide with a still-present receipt (and vice versa).
- **Earliest-due serial lanes:** Total scheduling order is `(deliverAt, commitPosition, emitOrdinal)`. Within a `lane`, at most one unexpired `"running"` job executes at a time; recovery reclaims expired running leases before admitting successors; delayed retries or missing-handler jobs yield to other due ready jobs rather than permanently wedging the lane. Jobs without `lane` run concurrently.
- **Size guardrails:** Enforce configurable caps on payload bytes (`maxOutboxPayloadBytes`, default 64 KiB), truncated `lastError` bytes (default 2 KiB), and active/dead-letter snapshot bytes (`maxOutboxSnapshotBytes`, default 4 MiB). A command whose outbox emits would exceed the backlog/snapshot cap fails atomically in Stage 2 rather than silently dropping obligations.
- The snapshot budget reserves the maximum serialized width of all three counters, including `leaseEpoch`. A lower cap on reopen allows existing jobs to drain without increasing their prior total reservation. New emits must fit the new cap. After a failed claim the runner waits at least one second before retrying.
- Each counter starts at zero. Every durable claim increments `leaseEpoch`, including reclaims after expiry, drain or nack.

### 3.2 Job-bound fenced handler API and settlement rules

```ts
type OutboxRunOutcome =
  | { kind: "ack" }
  | { kind: "nack"; deliverAt?: number; error?: string; countAttempt?: boolean }
  | { kind: "dead"; error: string };

interface OutboxHandler<Payload = unknown> {
  topic: string;
  version?: number;
  leaseMs?: number;       // default 60_000
  maxAttempts?: number;   // default 5
  restartLimit?: number;  // default 5 (expired running leases only)
  backoffBaseMs?: number; // default 1_000
  backoffMaxMs?: number;  // default 60_000
  replay?: "safe" | "unsafe"; // default "safe"
  classifyError?(error: unknown): FailureDisposition;
  run(job: OutboxJob<Payload>, ctx: OutboxContext): Promise<OutboxRunOutcome | void>;
  onInterrupted?(job: OutboxJob<Payload>, ctx: OutboxContext): Promise<OutboxRunOutcome | void>;
  onDead?(job: OutboxJob<Payload>, source: Pick<OutboxContext, "workspaceId" | "scopeKey" | "scopeId">):
    Pick<OutboxWrite, "mutations" | "command"> | void;
}
```

Handlers receive a **job-bound** **`OutboxContext`** — never an unfenced system commit API. Every write automatically attaches `{ jobId: job.id, leaseToken: job.leaseToken }` and re-verifies the lease under `lockCommits()` at Stage-3 commit time:

- `ctx.workspaceId`, `ctx.scopeKey?`, `ctx.scopeId?`, `ctx.signal: AbortSignal`, `ctx.now()`.
- `ctx.getRow(model, id)` and `ctx.query(spec)` — local source reads.
- `ctx.stream(model, id, field, value, expectedBaseSeq?)` sends a scoped preview as defined in section 1.5.
- `ctx.commit({ operationId, mutations?, command? })` — intermediate fenced domain commit (requires explicit stable `operationId` for repeatable commits; does not ack the job).
- `ctx.commitAndAck({ operationId?, mutations?, command? })` — atomic domain write + optional next-outbox emit + job ack. Defaults `operationId` to a deterministic terminal key bound to the immutable job ID; throws on `rejected.length > 0` or `LeaseLostError`.
  - **Receipt-before-lease replay rule:** Logical receipt lookup by `encodeTuple(["outbox", job.id, operationId])` (fingerprint excludes ephemeral `leaseToken`) runs under `lockCommits()` before failing an expired/completed lease. A lost-response retry with matching fingerprint returns the recorded commit idempotently; a conflicting fingerprint returns `receipt_conflict`; an uncommitted operation with a stale lease throws `LeaseLostError`.
- `ctx.heartbeat()` — fenced lease extension (`leaseExpiresAt = now + leaseMs`).
- `ctx.ack()`, `ctx.nack({ deliverAt?, error?, countAttempt? })`, `ctx.deadLetter(error)` are explicit fenced transitions. Only a counted nack increments `attempts`. The job becomes a dead letter when that count reaches `maxAttempts`. Backoff doubles with each prior counted failure up to `backoffMaxMs`. A nack with `countAttempt: false`, an ambiguous handoff to `onInterrupted`, graceful drain and lease expiry all leave the failure budget and backoff unchanged.
- `ctx.workspace.commitCommand({ idempotencyKey, name, id, payload, latest? })` — (on scoped rooms) submits to Workspace Core using canonical tuple-encoded receipt key `encodeTuple(["scope-proj", workspaceId, scopeKey, idempotencyKey])` and throws if `rejected.length > 0`.

### Explicit one-way settlement

The first durable settlement (`commitAndAck`, `ack`, `nack`, or `deadLetter`) wins. Any subsequent settlement call or returned `OutboxRunOutcome` (or throw after a durable `ack`) cannot reopen a completed job and is reported to `onReport` as handler misuse rather than job failure. Returning `undefined` without having settled the job is treated as a retryable error (`outbox_unsettled`), never a silent ack.

### Death of a job

However a job dies, the runner calls `onDead` with the dead record and commits the returned write in the transaction that stores that record. Application state that waits for the job, such as a running turn, therefore ends with it. `onDead` is synchronous and can run again when that transaction fails. If it throws or its write is rejected, the job still dies, without the write. `onReport` receives that reason and every death.

### Honest `replay: "safe" | "unsafe"` semantics

Syncbase fencing protects Syncbase state, never external providers. For external actions, applications must choose (1) provider-enforced idempotency keyed by a pre-dispatch correlation ID derived from `job.id`, (2) reconciliation by a pre-dispatch correlation ID (note: saving a provider-returned ID after dispatch still has a pre-save crash window unless the provider supports lookup by a client-supplied correlation ID), or (3) `replay: "unsafe"` with `onInterrupted`.

- The handler's `replay` policy is persisted on `OutboxJob` at claim time. On recovery, a job replays `run()` only if **both** the stored policy and the current registered handler say `"safe"` (a newer deploy may tighten `"safe"` → `"unsafe"`, never weaken `"unsafe"` → `"safe"`).
- **`replay: "safe"`****:** Expired running lease increments `restarts` and returns to `"pending"` (dead-lettering at `restartLimit`). Graceful `drain()` returns to `"pending"` without incrementing `restarts`. Unclassified thrown errors default to `"retry"`.
- **`replay: "unsafe"`****:** Expired running lease, graceful `drain()` while in flight, or any error classified as `"ambiguous"` (the **default** for unclassified errors on `"unsafe"` jobs!) sets `interrupted = true` (preserved across `nack`/reclaims until settled) and dispatches `onInterrupted(job, ctx)` instead of `run()`. If `onInterrupted` is missing, the job immediately transitions to `"dead"` (`interrupted_unhandled`); if `onInterrupted` crashes repeatedly, `restartLimit` transitions it to `"dead"`.

### `abortLanes` scoping

When a command returns `abortLanes: [lane]`, the runtime captures the set of preexisting in-isolate `(jobId, leaseToken)` invocations active on `lane` at the transaction boundary and aborts **only those preexisting attempts** after durability — never aborting a replacement job emitted by the same transaction. `AbortSignal` is best-effort interruption; application `generation` checks remain authoritative.

### 3.3 Cross-tier Workspace Core projections and parent-owned cleanup

- **Lifecycle authority on Workspace Core:** Closing/deleting a session updates the parent `Session` row on Workspace Core **first** and atomically emits a **parent-owned durable cleanup obligation** (carrying the external sandbox/execution handle needed to terminate remote compute, plus calling `destroyScope()` on `ScopedSyncRoom`).
  - *Honest guarantee:* Closing the parent immediately prevents future parent-side commits for that session; external cancellation and room teardown are attempted durably and eventually (in-flight external I/O may already have started before teardown).
- **Monotonic projections:** A scoped transaction emits at most one complete replacement projection per `(destination, projectionType)` (or stamps `(commitPosition, emitOrdinal)` per projection type). With `latest: true`, Workspace Core ignores a command whose `(commitPosition, emitOrdinal)` is behind the newest one it has a receipt for, per room, room data ID, command and row, and returns success so the scoped job acks cleanly. The parent's command ignores updates for closed or deleted parents. Last-write-wins projection positions must not be used for noncommutative increments.
- **Early webhook reconciliation:** For async external tools (such as Modal builds), store the client-generated correlation ID on `AgentStep` *before* dispatching (or allow `completeToolStep` to accept and reconcile a webhook arriving before the dispatching handler finishes its `commitAndAck`).

---

## 4. App packaging, hosts, single-DO alarms, and discovery

### 4.1 `defineSyncbaseApp`

```ts
export default defineSyncbaseApp({
  models, // or schema
  commands,
  serverCommands,
  policies,
  beforeWrite,
  authorizeScope,
  searchProjection,
  projectionTargets,
  resolveQueryOnlyPartitions,
  crdtCompactors,
  schemaVersion,
  minClientSchemaVersion,
  migrations,
  http,
  outbox: {
    handlers: [runModelStep, runToolStep, deliverSessionSummary],
    /** Per-source concurrent handler limit (default: 4 on Workspace Core, 16 on ScopedSyncRoom). */
    concurrency: 16,
  },
});
```

### 4.2 Cloudflare (`@syncbase/cf`) — 3 Durable Objects total

`createCloudflareSyncbase(app, options)` exports `{ fetch, scheduled, SequencerDO, FanoutDO, ScopedRoomDO }` (optional `SCOPED_ROOM` binding; **no** **`RunnerDO`**).

### Single alarm authority and non-blocking dispatch

Replace `ScopedSyncRoom`'s cached `alarmAt` with one serialized `#arm()` authority on both `ScopedRoomDO` and `SequencerDO` that computes its target deadline **at write-execution time** (never capturing a stale enqueued value):

1. **Boot fallback:** Inside `blockConcurrencyWhile`, before opening storage, set a 60s fallback alarm if no earlier alarm exists. Never run external outbox handlers inside `blockConcurrencyWhile`.
2. **Admission protection (****`inFlightAdmissions`****):** Every entry point that can admit or wake work increments `inFlightAdmissions`, awaits `#arm({ forceActive: true })` (preserving any earlier flush/projection/deletion/outbox deadline!) **before** running the commit or claiming work, and decrements in `finally` followed by `#arm()`.
3. **Computed deadline:**

```ts
const active = inFlightAdmissions > 0 || runner.hasActiveOrDueWork();
const heartbeat = active ? now + 60_000 : Infinity;
// nextWakeAt() covers every nonterminal job: pending deliverAt, running leaseExpiresAt, and missing-handler backoff.
const at = Math.min(heartbeat, runner.nextWakeAt() ?? Infinity, flushAt, projectionAt, deleteAt);
if (Number.isFinite(at)) await ctx.storage.setAlarm(at);
else await ctx.storage.deleteAlarm();
```

   Failed `setAlarm` or `deleteAlarm` logs the error and calls `ctx.abort("Alarm update failed")` (note: `ctx.abort()` resets the isolate cleanly; the previously armed fallback/heartbeat alarm ensures recovery).

1. **Non-blocking alarm dispatch:** `alarm()` must **not** sequentially `await` an unbounded external search sink or long-running model stream before waking the outbox. Dispatch L0 flush, `flushSearchProjection()` (with a bounded per-invocation deadline and independent retry timer), and `outboxRunner.wake()` concurrently via `ctx.waitUntil`, re-arming `#arm()` before `alarm()` returns.
2. **Missing-handler rediscovery:** Sources whose only pending jobs lack a registered handler keep a capped backoff wake (default 5 minutes, plus immediate wake on any client request or operator `reconcile` call) so deploying the missing handler resumes work automatically without hot-looping.

### 4.3 Bun standalone and cluster (`@syncbase/node`, `@syncbase/cli`)

- **Standalone startup recovery:** Enumerate local SQLite databases, read `(workspaceId, scopeKey)` from `sb_meta`, and schedule **every nonterminal job** (`pending` by `deliverAt`, `running` by `leaseExpiresAt` — including unexpired running leases left by a fast crash-restart! — and missing-handler backoff) without waiting for a client connection. A scope database that cannot be opened is reported through `onReport` and retried every 30 seconds; it does not stop the workspace or its other scopes.
- **Cluster idle eviction:** `evictIdle` never evicts a source with active running handlers or imminent work; evicting a source with future scheduled/unexpired-lease work is permitted only after confirming its durable `_sb_work/` marker covers `nextWakeAt()`.
- **Write-ahead conditional** **`_sb_work/`** **markers:**
  - *Write-ahead invariant:* Before any transaction commits work requiring an earlier wake than the source's currently durable `_sb_work/` marker, the owner must durably install/advance the marker with `{ epoch, rev, nextWakeAt }` (where `rev` is a monotonic nonce preventing identical-content ETags) via conditional `ObjectStoreLike` writes (`If-None-Match` / `If-Match`).
  - *Serialized transitions & fencing:* Marker writes serialize per owner and retain the last successful ETag; an ETag conflict treats the owner as fenced (never blindly refreshing and overwriting a replacement owner's marker).
  - *Safe idle transition:* An owner may write `{ epoch, rev, idle: true }` (or delete via GC after grace) only under `inFlightAdmissions === 0` after confirming zero nonterminal due/future work.
  - *Bounded scan cost:* Encode the coarse wake bucket or clean up idle markers after a short GC grace period (a conditional delete, so a reactivated marker is never deleted; on a store that ignores `If-Match` on DELETE, which the S3 client checks once, the marker stays) so `reconcileWork()` does not accumulate unbounded GETs per historical source. Isolate per-marker errors during sweep.

### 4.4 `destroyScope()` and operator APIs

- `ScopedSyncRoom.destroyScope()` saves the `deleting` state, then calls `outboxRunner.stop()` under the same commit lock (aborting all in-isolate `AbortController`s). If the save fails, the scope stays active and its jobs keep running. After the save it rejects any subsequent fenced write/ack with `LeaseLostError`, and deletes `sb_outbox` alongside the scope's storage prefix.
- **Operator APIs** (gated by an explicit server/admin authorization hook, never exposed to ordinary workspace clients):
  - `listOutbox({ status?, topic?, lane?, limit?, cursor? })` returns full job diagnostics (`commitPosition`, `emitOrdinal`, `deliverAt`, `replay`, `leaseEpoch`, `attempts`, `restarts`, `interrupted`, `leaseExpiresAt`, `lastError`, `missingHandler`).
  - `replayDeadLetter(id, { mode: "reconcile" | "fresh" })` preserves the ID and all counters in `"reconcile"` mode and re-queues unsafe jobs with `interrupted = true`. `"fresh"` creates a new ID and resets `leaseEpoch`, `attempts` and `restarts`.
  - `purgeDeadLetter(id)` — permanently deletes a dead-lettered job while retaining its tombstone ID inside the idempotency horizon so stale retries cannot silently recreate it.

---

## 5. Delivery plan and mandatory verification gate

Keep `bun run test`, `bun run test:rust`, `bun run typecheck`, and `cargo clippy --workspace --all-targets -- -D warnings` under 10 seconds on a warm build (put exhaustive crash-matrix and fault-injection sweeps in `*.fuzz.ts` / `#[ignore]`).

1. **Phase 1a — Sync correctness:** Section 1 (atomic live evictions, page-prefix invariant, contiguous mirror repair, finite `hello_ack`, subscription-filtered HTTP delta with historical ACL/hash metadata, native Swift `partitionSeqs` + unknown-partition rule, negotiated ephemeral previews).
2. **Phase 1b — Server commands & v4 transaction substrate:** Section 2 (two-clock `domainSeq` + `commitPosition` WAL in `epoch` & `follower` modes, mandatory real SQLite `transactionSync`, immutable `txstate` receipt snapshots, isolated transaction view with per-command savepoints, Stage-4 failure recovery, speculative-relay guard, caller-correlated receipt routing, `defineServerCommand`, `ModelWritePolicy`, `defineSyncbaseApp`).
3. **Phase 2 — Minimal in-room outbox:** Sections 3 and 4 (`sb_outbox`, contiguous `commitPosition` recovery, job-bound fenced `OutboxContext`, receipt-before-lease replay, `FailureDisposition` unsafe replay, earliest-due serial lanes, non-blocking admission-safe DO alarm, standalone startup recovery of all nonterminal jobs, write-ahead conditional `_sb_work/` markers, operator APIs, and an end-to-end agent + Modal reference test).

### Mandatory deterministic regression suite

| Phase | # | Regression test | Failure excluded |
| --- | --- | --- | --- |
| 1a | 1 | Disconnect between a live delta event and an eviction in the same prefix; reconnect and compare against fresh bootstrap (TS + Rust) | Split live eviction leaving stale/unauthorized rows |
| 1a | 2 | Out-of-order events (`250`, `252`, `251`) into `WorkspaceFanout` hot mirror + HTTP delta repair | Certified replication hole |
| 1a | 3 | Continuous writes during reconnect repair to a finite `hello_ack` vector + bounded live buffer overflow | Reconnect starvation or unbounded buffering |
| 1a | 4 | New partition B (head 12) added alongside partition A (head 1,000); Swift native restart with asymmetric partition clocks (A=1,000, B=5, offline event 6 on B) | Scalar cursor skipping new or behind partition |
| 1a | 5 | Subscription-filtered HTTP catch-up after row moves slices and multi-row secondary ACL eviction, across SQLite restart and delta pack consolidation | Lost historical routing metadata or skipped pack block |
| 1a | 6 | Final row commit arrives before first preview; retry `(2, 1)` supersedes `(1, 7)`; late frames after a terminal batch and restart | Stale previews overriding durable rows or newer attempts |
| 1b | 7 | Real Bun `openDiskSqlite` statement failure after `sb_wal` + `sb_receipts` insert | Non-transactional partial commit |
| 1b | 8 | Read head, delta, query, hot rows, and trigger `onAlarm()` while command preparation awaits cold R2 read; plus one rejected command between two accepted commands in a multi-user batch | Uncommitted observation or wrong rollback scope |
| 1b | 9 | Two simultaneous callers submit the same raw `clientEventId` with different outcomes; command on A expanding to single op on B for A-only subscriber; zero-domain-event command | Misrouted or missing caller receipt |
| 1b | 10 | Durable receipt survives consolidation, WAL trim, restart, and owner takeover; Stage-3 success + Stage-4 adoption failure stops serving partial view | Lost idempotency proof or partially adopted view |
| 2 | 11 | Outbox-only ops (claim, heartbeat, nack, ack) keep `domainSeq` constant while advancing `commitPosition` (and domain `ctx.commit()` advances both); failover takeover after each step in **both** `epoch` and `follower` WAL modes, plus gap/conflict detection | Lost outbox-only WAL transactions or silent gap recovery |
| 2 | 12 | Takeover with recovered outbox/receipt changes and zero dirty domain rows; follower bundle GC during outbox-only consolidation; multi-workspace follower bundle with v3 + v4 sources | Discarded outbox tail, premature bundle GC, or mixed formats |
| 2 | 13 | Interrupted snapshot upload + displaced-owner upload + job update arriving while an older snapshot is uploading | Mixed snapshots or prematurely cleared dirty state |
| 2 | 14 | Successful `commitAndAck` with lost response → identical retry after lease expiry (passes via receipt) vs. conflicting retry (fails `receipt_conflict`); intermediate `ctx.commit()` after lease loss (fails `LeaseLostError`); done-ID cap reached with aligned receipt trimming | False failure, unfenced write, or stale-receipt collision |
| 2 | 15 | Same source-local `job.id` emitted by two scoped rooms (including colons in `scopeKey`); parent closed on Workspace Core before delayed `"session.summary"` arrives; early Modal webhook arriving before dispatch commit | Cross-room receipt collision, post-delete overwrite, or lost early webhook |
| 2 | 16 | Graceful drain, crash lease expiry, and unclassified error on `replay: "unsafe"` job; missing `onInterrupted`; deploy attempting to weaken stored `"unsafe"` → `"safe"` | Unintended external replay |
| 2 | 17 | Two same-lane jobs emitted with identical `deliverAt` in one transaction; `abortLanes` superseding active attempt while emitting replacement job on same lane; one-way settlement after `commitAndAck` | Nondeterministic order, self-aborted successor, or reopened job |
| 2 | 18 | Idle DO alarm deletion racing `inFlightAdmissions > 0`; search sink returning a never-resolving promise during `alarm()` | Stranded admission or outbox starvation |
| 2 | 19 | Missing handler preserved across deploy → reinstalled → resumes | Stranded work or silent outbox destruction |
| 2 | 20 | Standalone restart before a running lease expires (SHA-256 DB filename, no client); cluster `_sb_work/` marker pointing to tomorrow + immediate work emitted + crash at every admission boundary + same-owner idle race; `evictIdle` spares active handler | Lost cold recovery, late discovery, or premature eviction |
