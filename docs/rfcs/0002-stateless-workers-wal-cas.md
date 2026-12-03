# RFC 0002: Single-Owner Workspace Engine over Shared Object Storage (Multi-Node Workers & Durable Objects)

- **Status:** Implemented on `main`, 2026-12-02 (plan written 2026-12-01). Section 10.1 lists what was added beyond the plan.
- **Date:** 2026-12-01
- **Implemented In:** `syncbase-core` (CAS `ObjectStore`, epoch WAL, fencing), `@syncbase/runtime` (host-neutral server core, WAL stores, `NodeLeaseCoordinator`, fan-out buses, GC sweeps; re-exported by `@syncbase/cf` for Workers and Durable Objects), `@syncbase/node` (`createClusterSyncbaseServer`, `S3ObjectStore`, `FileSystemObjectStore`, `DiskSegmentBlockCache`), `@syncbase/cli` (`syncbase serve`).
- **Client / Wire Impact:** None required. Optional additive `durableSeq` field on `ServerBatch` enables sub-10 ms speculative collaborator relay over slow object-store WALs (section 8.1).
- **Related:** [RFC 0001](./0001-pluggable-database-backends.md) decides *where rows live* (native Postgres/DynamoDB tables vs. segments). This RFC decides *how the segment engine is hosted and coordinated*. Both share Phase 1 (`commit-pipeline` extraction).

---

## 1. Summary

Syncbase uses **one architecture and one object-store layout** for both Cloudflare Durable Objects and multi-node worker APIs (containers, VMs, Fly, Kubernetes, Bun/Node processes).

Every active workspace (or partition) has **one active owner at a time**. Instead of running compare-and-swap (CAS) on every delta commit, CAS is used only where it scales:

1. **Ownership contention (multi-node only):** a static per-workspace ownership record (`own.json` = `{ nodeId, ownerUrl, epoch }`) swapped via `If-Match` **only once per activation or takeover**, paired with **one lease per node** (`nodes/<nodeId>.json`, renewed every ~5 s — O(nodes), never O(workspaces)) and epoch-fenced WAL sealing for clock-free safety. On Cloudflare, Durable Object identity (`idFromName`) already provides this.
2. **Manifest updates (every host):** `manifest.json` is swapped via `If-Match` only on consolidation, compaction, or ownership takeover — never per commit.

Between those rare swaps, the owner runs the same sequencer, cross-user batcher, and fan-out logic everywhere:

- **Hot WAL** per host: DO SQLite on Cloudflare (~1–3 ms), **follower-fsync replication + output gate** with cross-workspace bundled bucket uploads on multi-node (~15–25 ms durable, zero external DB, inspired by `denoland/celld`), or an epoch-scoped direct object-store WAL (`wal/e<epoch>/<n>.sbwal`) for diskless multi-node.
- **Cold state** is identical on every host: immutable **segments** (capped at ~16 MB, leveled compaction, indexed by an immutable `manifests/<id>.json`) and immutable **delta packs** (kept forever, found by key listing). Any stateless API worker can serve cold reads directly from object storage.

---

## 2. Goals and Non-Goals

**Goals**

- One object-store format (`manifest.json`, `manifests/`, `segments/`, `packs/`) and one commit core shared by Cloudflare Durable Objects and multi-node worker APIs. A workspace can move between hosts without converting data.
- Zero CAS contention on the commit hot path. Workers holding WebSockets batch mutations aggressively before committing.
- Correctness on multi-node requires only an object store with conditional writes (`If-Match` and `If-None-Match: *`) and strong read-after-write consistency — no ZooKeeper, etcd, or external database required, and no synchronized clocks needed for safety.
- Consolidated deltas are kept forever in packs; offline clients catch up from packs when cheaper than a fresh bootstrap, and re-bootstrap otherwise.
- Segments are capped in size so compaction stays within a 128 MB isolate, and `manifest.json` stays tiny regardless of workspace size.
- Zero client SDK or wire protocol changes.

**Non-Goals**

- **Unaddressable stateless FaaS as workspace owners** (plain Cloudflare Workers without DOs, or AWS Lambda). Routing writes to a single owner requires addressable worker instances. On Cloudflare, Durable Objects *are* the addressable, single-owner primitive; plain Workers still serve stateless cold reads.
- Storing rows in native Postgres or DynamoDB tables (that is RFC 0001).
- Multi-region active-active writes to the same workspace partition.

---

## 3. What Needs to Change Today

Everything currently tied to a single Durable Object in `main`:

| Current Coupling | Where (on `main`) | Change Needed |
| --- | --- | --- |
| Full workspace hydration into RAM on wake | `WorkspaceSequencer.restoreFromStorage()` reads **every** segment and calls `engine.hydrateRows` | Replace with lazy row read-through (segment key Bloom filter + range reads + LRU) and `__sb_dedup` system rows. Needed for both DOs (128 MB limit) and fast multi-node failover. |
| Unconditional manifest writes | `publishManifestToR2()` writes `manifest.json` unconditionally; `commitCompaction()` checks `expectedGeneration` only in memory | Swap `manifest.json` with `If-Match` and fence with `manifest.epoch`. |
| Unbounded single-segment compaction | `compactWorkspaceR2()` merges *all* segments into one L1 in memory; library never triggers compaction automatically | Automatic leveled compaction with a max segment size (~16 MB) and an immutable `manifests/<id>.json` for L1+ segments. |
| Deltas discarded at flush | `sb_wal` rows deleted on L0 flush; `readDelta` returns `rebootstrapRequired` once `afterSeq < flushedSeq` | Write an immutable delta pack at consolidation; keep packs forever and catch up when cheaper than bootstrap. |
| Storage binding lacks CAS & listing | `R2BucketLike` has no etag, no conditional `put`/`get`, no `list` | Extend to `ObjectStoreLike` across R2, S3, local disk, and Rust `syncbase-core`. |
| DO SQLite coupled directly to sequencer | `WorkspaceSequencer` interleaves validation/command expansion with `SqlStorageLike` | Extract pure `commit-pipeline.ts` and put persistence behind `WalStore` + `OwnerCoordinator`. |

Two existing pieces already fit cleanly: `EdgeSegmentReader` serves stateless range-read bootstraps/partials/queries, and segment v5 already ships per-segment key Bloom filters and point lookups (`SegmentReader::get`, `ReadView::get`).

---

## 4. Shared Object-Store Layout

Per workspace partition, under the existing prefix (`workspaces/<ws>` or `workspaces/<ws>/partitions/<partition>`):

| Key | Mutability | Write Condition | Hosts | Contents |
| --- | --- | --- | --- | --- |
| `manifest.json` | Mutable | `If-Match: <etag>` (first write: `If-None-Match: *`) | All | Tiny live root (below). Updated only on consolidation, compaction, or takeover. |
| `manifests/<id>.json` | Immutable | Plain put, unique key | All | List of compacted L1+ `SegmentMeta` (including `minKey`, `maxKey`). |
| `segments/<id>.sbseg` | Immutable | Plain put, unique key | All | Row state + indexes. Unchanged format, capped at max segment size (~16 MB). |
| `packs/<lastSeq, 20d>-<firstSeq, 20d>.sbpack` | Immutable | Create-if-absent | All | Consolidated deltas in seq order + footer index (seq→offset, sync groups per block). Kept forever. |
| `own.json` | Mutable | `If-Match: <etag>` (first write: `If-None-Match: *`) | Multi-node | `{ nodeId, ownerUrl, epoch }`. Written only on activation or takeover, never renewed per workspace. |
| `nodes/<nodeId>.json` | Mutable | `If-Match: <etag>` | Multi-node (bucket root) | `{ nodeId, ownerUrl, expiresAt }`. One lease per cluster node (renewed every ~5 s, O(nodes) PUTs). |
| `wal/e<epoch, 10d>/<batch, 10d>.sbwal` | Immutable | `If-None-Match: *` | Multi-node (direct object WAL) | One committed batch (`firstSeq`, `lastSeq`, `events[]`, `subHashesBySeq`, `evictionsBySeq`), or a 0-byte fence seal. |
| `nodes/<nodeId>/bundles/<seq, 10d>.sbwal` | Immutable | `If-None-Match: *` | Multi-node (follower + bundled WAL) | Cross-workspace WAL bundle packing frames from all active workspaces on `nodeId` into one PUT (or a 0-byte node-log seal on failover). |

### `manifest.json`

```ts
interface Manifest {
  formatVersion: 2;
  epoch: number;              // monotonic owner epoch (0 on DOs unless migrating)
  compactorEpoch: number;     // monotonic compactor epoch, independent of `epoch` (6.3); 0 until a compactor claimed
  flushedSeq: number;         // segments and packs cover everything <= this
  l0: SegmentMeta[];          // newest segments since `levels` was written (bounded, e.g. <= 8)
  levels: string | null;      // key of immutable manifests/<id>.json listing all L1+ segments
  tombstoneWatermark: number; // delete markers <= this may be dropped at bottom level
  schemaVersion: number;
  seqCheckpoints?: Array<{ seq: number; atMs: number }>; // <= 32 past `flushedSeq` values, for tombstone retention
  checkpoints?: Array<{ id: string; createdAtMs: number; expiresAtMs?: number; kind?: "snapshot"; name?: string }>; // objects kept past this manifest, see "Checkpoints"
}
```

Why this stays small and clean:

- **No `wal[]` array:** hot WAL lives in the host's `WalStore` (DO SQLite or `wal/e<epoch>/`). `manifest.json` is never touched on normal commits.
- **No `packs[]` array:** packs are kept forever, so a list in the manifest would grow without bound. Committed events are immutable and only ever packed from committed WAL batches, so packs are found safely by listing `packs/` with `startAfter`.
- **No unbounded `segments[]` array:** segments are capped in size (~16 MB), so their count grows with data size. Only the few recent `l0` segments stay inline; all compacted L1+ segments live in `manifests/<id>.json`, rewritten only on compaction.
- **No redundant fields:** `headSeq` lives in the owner + WAL (and equals `flushedSeq` at rest), the ETag is the manifest CAS version, and `partitionId` is in the key prefix.

---

## 5. Host Adapters & Storage Contracts

```ts
/** Replaces R2BucketLike. Implemented by R2, S3, GCS, Azure, MinIO, and local disk. */
export interface ObjectStoreLike {
  get(key: string, opts?: { range?: Range; ifNoneMatch?: string }): Promise<ObjectBody | "not-modified" | null>;
  put(key: string, body: Bytes, opts?: { onlyIf?: { absent: true } | { etag: string } }): Promise<{ etag: string } | "conflict">;
  list(opts: { prefix: string; startAfter?: string; limit?: number }): Promise<{ objects: { key: string; size: number }[]; truncated: boolean }>;
  delete(keys: string | string[]): Promise<void>;
}

/** Coordinates single-owner assignment and request routing for a workspace partition. */
export interface OwnerCoordinator {
  /** Ensure an owner exists and return either local ownership (with its epoch) or the owner's address to forward to. */
  resolve(workspaceKey: string): Promise<{ local: true; epoch: number } | { local: false; ownerUrl: string }>;
  /** Release ownership cleanly during graceful shutdown / deploy handoff. */
  release(workspaceKey: string, epoch: number): Promise<void>;
}

/** Durable hot WAL for committed batches above `manifest.flushedSeq`. */
export interface WalStore {
  /** Seal any prior epochs (if applicable) and load uncommitted batches after `flushedSeq`. */
  recover(epoch: number, manifestEpoch: number, flushedSeq: number): Promise<WalBatch[]>;
  /** Persist one committed batch under `epoch`. Returns "fenced" if a newer owner took over. */
  append(epoch: number, batchNum: number, batch: WalBatch): Promise<"ok" | "fenced">;
  /** Remove WAL data covered by `flushedSeq` after consolidation commits to `manifest.json`. */
  trim(upToSeq: number): Promise<void>;
}
```

The Rust traits in `crates/syncbase-core/src/storage.rs` get matching conditional-write / etag / list additions on `ObjectStore` and epoch-fenced `WalStore`, so native embeddings and Rust simulation tests share the exact same contracts.

### Host adapter matrix

| Host | `OwnerCoordinator` | `WalStore` |
| --- | --- | --- |
| **Cloudflare Durable Objects** | DO `idFromName(workspaceKey)` (built-in routing & single-threaded guarantee) | `DoSqliteWalStore` (`sb_wal`, ~1–3 ms commit) |
| **Multi-node workers (fast, zero external DB)** | `NodeLeaseCoordinator` (`nodes/<nodeId>.json` + `own.json` CAS + rendezvous hashing) | `FollowerWalStore` (1–2 peer fsync ~15–25 ms + output gate + async cross-workspace bundled bucket uploads) |
| **Multi-node workers (diskless, zero external DB)** | `NodeLeaseCoordinator` | `ObjectEpochWalStore` (`wal/e<epoch>/<batch>.sbwal` via `If-None-Match: *`, 1-RTT fenced) |
| **Single node (`@syncbase/node`)** | Local in-process owner | `DiskWalStore` (`bun:sqlite` or local WAL file, <1 ms) |

---

## 6. Protocols

### 6.1 Ownership, Routing & 3-Step Fencing Takeover (Multi-Node)

- **Normal routing (fast path):** each worker node hashes `workspaceKey` over the cluster's healthy node list (rendezvous hashing) so requests normally land on the owner on the first hop. If another node receives a request, it checks its cached `own.json` (or fetches it) and proxies/forwards to `own.ownerUrl`.
- **Per-node lease renewal (O(nodes), not O(workspaces)):** each cluster node maintains **one** lease object `nodes/<nodeId>.json` (`{ nodeId, ownerUrl, expiresAt }`), renewed every ~5 s with a ~15 s TTL (~0.2 PUT/s per node regardless of whether the node owns 1 or 10,000 workspaces). If a node fails to renew its lease, it immediately stops serving all its workspaces and exits (fail-stop). `own.json` is never renewed — it is written only on activation or takeover.
- **Graceful handoff:** during deploys or scaling, the owner stops accepting new writes, finishes in-flight WAL appends (and flushes any pending node bundle), releases `own.json` (or updates it to the target node), and the next owner takes over in <100 ms with no TTL wait.
- **Crash / partition takeover (3 steps, clock-free safety):**
  1. **Verify dead node & claim `own.json`:** when `nodes/<oldNodeId>.json` has expired (or `isNodeAlive(oldNodeId)` reports dead), a contender CAS-swaps `own.json` from `{ nodeId: old, epoch: E }` to `{ nodeId: self, ownerUrl, epoch: E + 1 }`. Exactly one contender wins; losers reload `own.json` and forward to the winner.
  2. **Seal prior epoch WAL(s):** for every epoch `e` in `manifest.epoch .. E` (normally just `E`):
     - List `wal/e<e>/`.
     - Find the **first gap** `g` after the contiguous prefix `1 .. g-1` (starting at `1` if empty).
     - Write a 0-byte seal at `wal/e<e>/<g>.sbwal` with `If-None-Match: *`. If that returns `"conflict"`, the old owner just filled slot `g` — re-list and advance `g` until the seal succeeds.
     - Read batches `1 .. g-1` (with `lastSeq > manifest.flushedSeq`). Ignore anything after the seal.
     - **Why this is airtight even with pipelined writes:** an owner only acknowledges batch `k` after batches `1 .. k` have **all** succeeded. Once the seal lands at `g`, the old owner's write to `g` gets `412 Precondition Failed`, so it can never acknowledge `g` or anything after `g` (even if `g+1` had already been uploaded as an orphan) and immediately steps down.
  3. **Fence manifest:** CAS-swap `manifest.json` to set `manifest.epoch = E + 1` (reloading if an in-flight consolidation from epoch `E` landed just before this step, and skipping any WAL batches now `<= manifest.flushedSeq`). Any still-in-flight consolidation or compaction from epoch `E` now fails `If-Match`.

After consolidating `wal/e<e>/1..g-1`, the data files are deleted; the single 0-byte seal file is kept (or expired by a multi-day bucket lifecycle rule), eliminating any slot-reuse (ABA) hazard.

Three rules found while implementing and simulating this protocol (TypeScript fault tests, the Rust seed soak and the Quint model) are part of it:

- **Floor marker before trim:** `trim` writes a `wal/e<e>/<batch, 10d>.floor` marker naming the last consolidated batch *before* it deletes any data file, and "first gap" always means the first gap **above the floor**. Without the marker a trimmed prefix looks exactly like "batch 1 never landed": the next takeover would seal slot 1 and drop the batches that are still unflushed.
- **A seal counts only when a fresh listing confirms it:** deleting data files reopens their slots, so a seal written from a stale listing can land in a slot the owner already used and trimmed, where it fences nothing. After writing a seal (whatever the PUT answered) the new owner lists again, and only a 0-byte object sitting at the first gap above the floor of that fresh listing is the seal; otherwise it repeats. The node bundle log follows the same rule (a seal counts only at the end of a fresh listing).
- **Carry-over before the epoch bump:** later recoveries only look at epochs `>= manifest.epoch`, so the batches a takeover recovered must be durable under the new epoch **before** `manifest.epoch` is raised: either consolidated into an L0 segment and a delta pack in the same manifest swap that sets the new epoch (what `WorkspaceSequencer` does), or re-appended first as slot 1 of the new epoch. A takeover that is retried within the same epoch therefore inspects its own slot 1 before appending: it may already hold that carry-over from the earlier attempt.

On **Cloudflare Durable Objects**, none of steps 1–3 run on normal wakes because Cloudflare guarantees a single instance per DO id; `manifest.json` still uses `If-Match` so a workspace can be cleanly handed off between a DO and multi-node if needed.

### 6.2 Commit & Batching

1. **Batching:** socket-holding workers (`WorkspaceFanout`) coalesce concurrent mutations across users while a commit is in flight, just as `@syncbase/cf` does today. The owner runs the pure `planCommit(view, entries)` pipeline (schema version checks, migrations, ACLs, `beforeWrite`, command/batch expansion, per-field LWW merge, `RowEviction` & `subscriptionHash` computation).
2. **Hot WAL append & output gate:** the owner assigns contiguous `seq` numbers, advances its in-memory state, and calls `walStore.append(epoch, nextBatchNum, batch)`. An **output gate** holds all externally visible side effects for that batch (HTTP response, WebSocket delta broadcast, outbound webhooks) until `append` resolves:
   - On DO SQLite: synchronous single-transaction write (~1–3 ms).
   - On `FollowerWalStore` (multi-node with local disks, inspired by `denoland/celld`): writes locally and streams the batch frame to 1–2 follower nodes; once a quorum/follower fsyncs (~15–25 ms), the output gate releases immediately, while a background **node bundler** packs WAL frames across *all* active workspaces on the node into one `nodes/<nodeId>/bundles/<seq>.sbwal` PUT (~100×–1,000× fewer PUTs). On failover, the new owner seals the dead node's bundle log (`If-None-Match: *`), pulls any un-uploaded tail from followers, uploads it, and recovers with zero lost acknowledged writes.
   - On `ObjectEpochWalStore` (diskless multi-node): one `If-None-Match: *` PUT to `wal/e<epoch>/<batchNum>.sbwal` (the conditional PUT itself is the 1-RTT fence — faster than plain PUT + re-reading `own.json`). Uploads may be **pipelined**; the output gate releases batch `k` only once `1..k` have all succeeded.
   - If `append` returns `"fenced"`, the owner drops its local ownership, rejects/retries callers toward the new owner, and stops.
3. **Lazy row read-through (no full workspace hydration):** `view.getRow(key)` checks the owner's hot WAL overlay + LRU cache first, and on a miss performs a point lookup in `manifest.l0` + one segment per level in `manifest.levels` (using segment key ranges, v5 key Bloom filters, and single range reads).
4. **Dedup:** committed `clientEventId`s are checked in the owner's uncommitted WAL map and, on miss, via read-through of `__sb_dedup` system rows written into segments at consolidation (Bloom filters make the common "unseen" case zero range reads). Compaction drops `__sb_dedup` rows past the dedup window.

### 6.3 Consolidation & Leveled Compaction

- **Consolidation (size-triggered, no timer):** when the owner's uncommitted WAL reaches a byte target (start near 256 KB) or an event/file cap (bounds recovery time), the owner:
  1. Builds one L0 segment from the touched rows (via lazy read-through + WAL fold, including `__sb_dedup` rows and CRDT compaction).
  2. Writes one immutable delta pack `packs/<lastSeq>-<firstSeq>.sbpack` containing all consolidated WAL events in `seq` order, with a footer index mapping block offsets to seq ranges and sync-group sets.
  3. Uploads the segment and pack first (so deltas exist in a pack before WAL is trimmed), then CAS-swaps `manifest.json` (`If-Match`) to append the segment to `l0` and advance `flushedSeq`.
  4. Calls `walStore.trim(flushedSeq)` to delete covered WAL rows/files.
  - An idle workspace with a small WAL simply leaves it durable in the WAL with zero background wakeups.
- **Automatic leveled compaction:**
  - Segments have a **maximum size** (start near 16 MB, small enough to merge comfortably inside a 128 MB isolate).
  - `l0` segments come from consolidation and may overlap in key range. When `l0.length >= k` (start with `k = 8`), compaction merges `l0` with only the L1 segments whose `[minKey, maxKey]` overlaps, splitting output into `<= 16 MB` segments with disjoint key ranges.
  - Similarly, when any level `L >= 1` exceeds its byte target, one segment from level `L` is merged with only the overlapping segments in level `L + 1`.
  - Compaction uploads the new segments and a new immutable `manifests/<id>.json` (replacing only the consumed segment entries), then CAS-swaps `manifest.json` (`levels` pointer + removing consumed `l0` ids).
  - `SegmentMeta` includes `minKey` and `maxKey` (already present in Rust `syncbase-core`). Each entry's `syncGroups` list is capped so a workspace with thousands of groups never bloats manifests (above the cap, the list is omitted and the segment is simply not skipped at bootstrap).
  - **Tombstones:** delete markers `<= tombstoneWatermark` are pruned only when a merge writes into the **bottom-most level** covering that key range (matching Rust `syncbase-core`'s existing guard against partial-merge resurrection).
  - **Tombstone retention:** each consolidation records `{ seq: flushedSeq, atMs }` in `manifest.seqCheckpoints` (at most one per `tombstoneRetentionMs / 24`, capped at 32 entries) and raises `tombstoneWatermark` to the newest checkpoint older than `tombstoneRetentionMs` (default 30 days; `0` follows `flushedSeq`, `null` never advances). A compaction derives the same watermark from the checkpoints and its own clock. Packs keep every delete event forever, so delta catch-up is unaffected by pruning.
  - **Memory:** a compaction step is a streaming k-way merge (min-heap over one cursor per overlapping upper segment and one per chain of disjoint lower segments). A cursor holds one read-ahead window of its segment (adjacent data blocks spanning at most `readAheadBytes`, 256 KB by default, fetched with one range read; a segment is never read whole) and one decoded block, and merged rows go straight into the output segment being built: `O(k * 256 KB + 1 output segment)`.
  - **Compactor fencing (`compactorEpoch`, after SlateDB RFC 0013):** compaction is the job of a `WorkspaceCompactor`, which needs only the object store and the schema. Before its first step it claims the workspace by CAS-swapping `manifest.compactorEpoch` to the current value plus one. A row or index step runs under the epoch its compactor claimed: it fails before it starts when the manifest names another epoch, and its swap, an `If-Match` over a manifest that was checked, cannot land over one that does. A fenced step deletes what it uploaded and throws `CompactorFencedError`; that compactor runs nothing more. The writer takes no part: consolidations and takeovers carry `compactorEpoch` over, and a step is rebased onto whatever they added (`flushedSeq`, `l0`, index runs, statistics, document ids), also when `manifest.epoch` changed under it. A step is aborted (its outputs deleted, the compactor still in charge) only when the levels or the inputs it read were rewritten under it, which takes a party outside the protocol (`commitCompaction`, or a step run without a claim), or after 8 lost swaps in a row. The sequencer's `autoCompaction` runs such a compactor in the owner's process; a host that wants compaction off the commit path (another process, a worker, a second Durable Object with its own 128 MB) leaves it off and runs its own `WorkspaceCompactor` on the same store. With both running, the one that claimed last compacts and the other stands down: a fenced sequencer compacts again only when it is recreated or `compactLeveled()` is called on it, which claims the workspace back.
  - **Schema migrations:** outdated segments are rewritten one at a time, block by block, into the level they are already in, and swapped in with one manifest CAS. Rows whose `(model, id)` the migration changes are set aside in sorted run segments (each at most one segment in memory) and k-way merged into the deepest level afterwards; no tombstone is pruned during a migration.
- **Pack merging & garbage collection:**
  - Packs are kept forever. If a cap-forced consolidation writes a small pack, a background job may merge runs of small adjacent packs into larger ones (writing the merged pack before deleting its inputs). Because packs are not in `manifest.json`, pack merging needs **no manifest swap** and overlapping packs during merging are harmless (readers skip already-seen `seq`s).
  - Superseded segments and old `manifests/` files are not deleted by the swap that replaces them: the swap adds a checkpoint that keeps them for `checkpointLifetimeMs` (default 15 minutes), so a reader of the previous manifest finds every object it names (see "Checkpoints" below). With `checkpointLifetimeMs: 0` they are deleted right after the swap, and readers that hit a `404` reload `manifest.json` and retry.
  - A periodic orphan sweeper removes expired checkpoints and deletes what they kept, and deletes unreferenced objects under `segments/` and `manifests/` (and consolidated `wal/` files, never seal files) older than a safety margin. It **never** touches `packs/`.
- **Checkpoints** (`checkpoints.ts`, after SlateDB RFC 0004, adapted to one mutable `manifest.json` instead of numbered manifest versions): a checkpoint is an entry in `manifest.checkpoints` plus an immutable `manifests/ckpt-<id>.json` listing object keys. While the entry is in `manifest.json`, those objects stay in the store, whether the manifest still names them or not.
  - **Compaction.** The swap of a row compaction, an index compaction, a reindex or `commitCompaction` adds a checkpoint for the objects it leaves without a reference, expiring `checkpointLifetimeMs` later. A swap that is rebased keeps its checkpoint; a step that aborts or is fenced deletes the checkpoint object with its outputs, unless the manifest it lost to lists the entry (a swap the store answered with a conflict after applying it has landed). The checkpoint object of a claimed compactor carries its `compactorEpoch` in its id, like its other outputs, so the sweeper leaves the one of a step in flight alone. Compactions within one eighth of the lifetime of each other share one entry (a new object with both key lists replaces the entry in the same swap), so `manifest.json` holds about ten entries of under 100 bytes however often compaction runs, and a key is kept for the lifetime plus at most one eighth.
  - **Removal.** An object a checkpoint lists is deleted only after its entry left `manifest.json` in a CAS swap (`reclaimExpiredCheckpoints`): then no manifest any reader can still load keeps it, unless the manifest itself or a remaining checkpoint names it. Every compaction step starts with it, `sweepOrphans` runs it before its listing, and a sequencer runs it after a consolidation once something expired (`WorkspaceSequencer.reclaimCheckpoints()` for a host that has neither a sweeper nor writes). The swap changes only `checkpoints`, so a consolidation or compaction it races rebases as over any other swap. A removal that crashes after its swap leaves plain orphans for the sweeper. Removing an expired checkpoint is a matter of time only, so any process may do it, with two exceptions: `sweepOrphans` run by a fenced owner removes nothing, and neither does a compactor whose `compactorEpoch` the manifest no longer names. The swap carries `epoch` and `compactorEpoch` over.
  - **Clocks.** `expiresAtMs` is the wall clock of the writer; the collector compares it with its own. The lifetime must exceed the longest read plus the skew between hosts.
  - **Snapshots.** `createCheckpoint(store, prefix, { name?, lifetimeMs? })` pins every object the current manifest names and stores that manifest in the checkpoint object (`kind: "snapshot"`, no expiry unless asked); `readCheckpoint` resolves that view, `releaseCheckpoint` removes it and deletes what only it kept. A compaction with lifetime 0 does not delete what a snapshot lists.
  - **Compatibility.** A build without this field drops it when it swaps `manifest.json`; the objects then become orphans and go after the sweeper's grace. Upgrade every writer of a bucket before relying on the lifetime.

### 6.4 Reads & Delta Catch-Up Cutoff

- **Bootstrap, partial loads, and declarative queries (`/sync/bootstrap`, `/sync/partial`, `/sync/query`, `/sync/aggregate`, `/sync/explain`):** any stateless API worker reads `manifest.json`, `manifests/<id>.json`, and immutable segments directly via `EdgeSegmentReader` (range reads + CDN/edge cache), and merges hot unflushed rows fetched from the owner (or a warm `WorkspaceFanout` hot-row mirror).
- **Delta catch-up (`/sync/delta?lastSeq=S`):**
  1. If `S >= manifest.flushedSeq` (the common case): served directly from the owner's hot WAL (or `WorkspaceFanout` hot-tail mirror) with zero object-store reads.
  2. If `S < manifest.flushedSeq`: the worker lists `packs/` with `startAfter = packs/<20-digit S>`. Because `list` returns object sizes, the worker compares **(total pack bytes after `S` + hot WAL bytes)** against **(size of segments visible to the client's sync groups)**:
     - **Cheaper to catch up:** range-read only the relevant blocks from each pack using its footer index (filtered by seq and sync group), then append the hot tail.
     - **Cheaper to bootstrap (or migrated workspace with no packs before `S`):** return `rebootstrapRequired: true` so the client bootstraps cleanly from segments.

### 6.5 WebSockets & Fan-Out

- **Small / medium workspaces (most workspaces):** clients connect via WebSocket to the workspace's owner (proxied transparently if they hit another API node). The owner runs both sequencer and `WorkspaceFanout` in-process — zero pub/sub bus required.
- **Large workspaces (thousands of concurrent WebSockets):** any API node terminates WebSockets with `WorkspaceFanout`, batches mutations across its local clients, forwards batches to the owner over internal HTTP/RPC, and receives pushed deltas back from the owner (via direct owner→fan-out HTTP/WS push, or an optional NATS/Redis bus). On Cloudflare, this is the exact Sequencer DO + Fan-out DO split already in production.

### 6.6 Hazards and Guards

| Hazard | Failure Mode | Guard |
| --- | --- | --- |
| **Zombie / GC-paused owner** | Old owner keeps accepting writes after lease expires. | New owner seals `wal/e<old>/` at first gap and bumps `manifest.epoch`. Old owner hits `412` on its next WAL write or manifest swap and stops. Clock-free safety. |
| **Pipelined write lands past seal** | Batch `k+1` uploads before seal lands at `k`. | Owner never acks `k+1` until `1..k` all succeed; new owner stops replay at the seal `k` and ignores `k+1`. |
| **Crash mid-takeover** | New owner wins lease, dies before bumping `manifest.epoch`. | Next owner checks every epoch in `manifest.epoch ..< myEpoch` and seals all of them before bumping `manifest.epoch`. |
| **Ambiguous WAL PUT (timeout)** | Network drops after PUT may have landed. | Owner reads back `wal/e<epoch>/<batchNum>.sbwal`; if it contains its own `batchId` it succeeded, if 0-byte seal it is fenced. |
| **Zombie compactor** | A compactor paused between upload and swap wakes up after another one took over and rewrote, or is about to rewrite, the same levels. | The new compactor raised `manifest.compactorEpoch` before its first step. The old one's swap fails `If-Match`, it reloads, sees another epoch, deletes its outputs and stops. |
| **Sweeper deletes a step in flight** | A compaction step outside the owner takes longer than the grace period between its first upload and its swap; the owner's sweeper deletes the outputs and the swap names objects that are gone. | A claimed compactor writes its epoch into every object id (`..._c<epoch>...`). The sweeper deletes unreferenced objects of the manifest's compactor epoch only for the compactor that holds it (no step of its own is in flight while it sweeps); objects of earlier epochs go after the grace period. |
| **Compaction swap applied, answer lost** | The store client retries the PUT, the retry fails `If-Match`, and the step takes its own swap for a lost race and deletes outputs the manifest now names. | After a conflict the step looks for its own levels object in the reloaded manifest and counts that as its swap; failed steps delete only what the latest manifest does not name. |
| **Reader hits deleted segment** | Compaction deletes superseded segment while a reader holds an old manifest. | The compaction's checkpoint keeps the segment for `checkpointLifetimeMs` after the swap. A read that outlives it (or a lifetime of 0) gets a `404`, reloads `manifest.json` and retries. |
| **R2 / GCS / S3 conditional quirks** | R2 returns `429` (10058) on overlapping *unconditional* puts; S3 returns `409` when delete races conditional put; GCS documents 1 write/s per key. | All shared mutable keys (`lease.json`, `manifest.json`) are written conditionally and at low frequency (<= 0.1/s for leases, per consolidation/compaction for manifests), well below every vendor's limits. Retry `409`/`429` with backoff. |
| **Trimmed prefix mistaken for a missing batch 1** | A takeover lists `wal/e<e>/`, finds no slot 1 (it was consolidated and deleted) and seals there, losing the unflushed batches after it. | `trim` writes `<batch>.floor` before deleting data files; the first gap is searched above the floor (6.1). |
| **Stale seal in a trimmed slot** | A seal written from an old listing lands in a slot the owner already used and trimmed; the owner is not fenced and keeps appending. | A seal only counts once a fresh listing shows it at the first gap above the floor; the new owner re-lists after every seal write (6.1). |
| **Epoch raised before carry-over** | The new owner bumps `manifest.epoch`, then dies before the recovered batches are durable; the next recovery skips the old epoch and loses them. | Recovered batches are consolidated in the swap that raises `manifest.epoch` (or re-appended as slot 1 of the new epoch first); a same-epoch retry inspects its own slot 1 (6.1). |
| **Consolidating a batch that is not durable yet** | A fenced owner writes relayed-but-unacknowledged events into a segment the new owner never recovered. | Consolidation holds commits and waits for every WAL append in flight, so a segment and its pack only ever cover durable events. |
| **Provisional events after an owner change** (speculative relay) | A client keeps events above `durableSeq` that the new owner never saw, while their seqs are reused. | Fan-out nodes close their sockets when the owner (node or epoch) changes; a reconnecting client with provisional state re-bootstraps and replays the mutations it held. |
| **Lost delta push** | Fan-out node misses a pushed batch. | Existing `prevSeq` gap detection + `/sync/delta` repairs it automatically; a fan-out node also reports the owner's head when it (re)registers, so sockets behind it catch up even on a quiet workspace. |

---

## 7. Deployment Profiles

| Profile | Compute | `OwnerCoordinator` | `WalStore` | Push / WebSockets | Jobs |
| --- | --- | --- | --- | --- | --- |
| **Cloudflare + DOs** | Edge Worker + Sequencer/Fan-out DOs | DO `idFromName` | DO SQLite (~1–3 ms) | Hibernated WS on Fan-out DOs | DO alarms |
| **Multi-node, fast + zero external DB** (Fly, K8s, VMs with local disk) | N × `@syncbase/node` replicas | `nodes/<id>.json` + `own.json` CAS + rendezvous hash | `FollowerWalStore` (peer fsync ~15–25 ms + output gate + cross-workspace bundled uploads) | In-process WS on owner (+ optional fan-out nodes) | In-process timers |
| **Multi-node, diskless** (Cloud Run, ephemeral containers) | N × `@syncbase/node` replicas | `nodes/<id>.json` + `own.json` CAS + rendezvous hash | `ObjectEpochWalStore` (`wal/e<epoch>/`, 1-RTT fenced) | In-process WS on owner (+ optional fan-out nodes) | In-process timers |
| **Single node** | 1 × `@syncbase/node` | Local in-process | Local disk (`bun:sqlite`) | In-process WS | In-process timers |

All four profiles write the exact same `manifest.json` + `manifests/` + `segments/` + `packs/` format.

---

## 8. Throughput, Latency, Cost & Scale Mitigations

- **Throughput is set by batch size, not WAL latency.** There is only one owner per workspace partition, so there is zero CAS contention on deltas. Socket-holding workers coalesce mutations while a WAL write is in flight, and multi-node object-store WAL writes can be pipelined (not serialized on a single mutable head key).
- **Horizontal scaling:**
  - Across workspaces: N worker nodes each own ~`1/N` of active workspaces. Idle workspaces consume zero RAM, zero CPU, and zero lease renewals.
  - Within one hot workspace: `PartitionedWorkspaceSequencer` (already in `@syncbase/cf`) splits by sync group, model, or hash — each partition gets its own owner, `lease.json`, and storage prefix. One owner per workspace remains the default; per-sync-group partitioning is opt-in.
- **Commit / delivery latency:**
  - Cloudflare DOs (DO SQLite WAL): ~1–3 ms durable.
  - Multi-node + `FollowerWalStore` (peer fsync + output gate): ~15–25 ms durable, zero external DB.
  - Multi-node + S3 direct object WAL: tens of ms durable (AWS documented figures, not measured here).
  - Multi-node + R2 direct object WAL: ~220–400 ms durable per WAL PUT (measured, section 11), or **~1–5 ms speculative delivery** via the dedicated owner's fast relay (8.1).
- **Cost:**
  - **Node lease renewals:** ~0.2 PUT/s **per node** (~$2.40/month per server regardless of workspace count, vs. O(workspaces) with per-workspace leases).
  - **Cross-workspace bundled WAL uploads (`FollowerWalStore`):** 1 PUT per node flush window across *all* workspaces on the node — cuts object-store PUT bills by 100×–1,000× when hosting thousands of busy workspaces.
  - **Direct object WAL (`ObjectEpochWalStore`):** 1 PUT per batched workspace commit (~$4.50–5 per million on R2/S3; zero wasted retries).
  - **Forever delta packs:** storage only (~$0.015/GB-month on R2, ~$0.023/GB-month on S3).

### 8.1 Scale Mitigations

1. **Fast collaborator delivery on a dedicated owner (~1–5 ms even over R2):**
   - **Durable fast path:** use DO SQLite (Cloudflare) or `FollowerWalStore` (multi-node) for fast durable commits and ~100× fewer object-store PUTs across thousands of continuously active workspaces.
   - **Speculative relay + `durableSeq` (for object-store WALs):** because a dedicated owner serializes the workspace in memory, it can broadcast a committed batch to connected collaborators *immediately* (~1–5 ms) while the epoch WAL PUT runs asynchronously, and emit a `durableSeq` watermark advance once `1..k` WAL PUTs finish. Authors keep pending mutations in their local queue until `durableSeq` covers them; if the owner crashes in that ~250 ms window, collaborators roll back provisional events above `durableSeq` on reconnect and sync from the new owner. (For CRDT fields, `relayPeersImmediately` already does this.)
2. **S3 prefix distribution:** support optional hash-prefixed keys (`<2-hex-hash>/workspaces/<ws>/...`) via `keyPrefixMode: "hashed" | "plain"` so sudden multi-tenant write bursts never hit S3's per-prefix warm-up ceiling.
3. **Cold-row write bursts & multi-100 GB workspaces:**
   - Multi-node owners can plug a local disk/NVMe cache (`SegmentBlockCache`) under `RowSource` (segments and footers are immutable, so caching is trivial and eliminates ~50 ms cold range-read misses).
   - Above ~100 GB, `manifest.levels` supports per-level manifest pointers (`Record<number, string>`) in addition to a single key so compaction rewrites only the touched level's list.
4. **High fan-out shard counts (>50 shards on one workspace):** expose a `FanoutBus` interface (defaulting to direct owner→shard HTTP/in-process push, with an optional NATS/Redis pub/sub implementation so owner egress stays O(1) per batch).
5. **Fast ungraceful failover on multi-node:** `ObjectLeaseCoordinator` accepts an optional `isNodeAlive(ownerUrl)` cluster health hook so detected dead nodes trigger immediate 3-step takeover instead of waiting for lease TTL expiry (TTL remains the fallback for silent partitions; safety still rests strictly on epoch WAL sealing).

---

## 9. Relationship to RFC 0001

```
SyncBackend (RFC 0001):    SegmentBackend | PostgresBackend | DynamoDbBackend
SegmentBackend (this RFC): commit core + OwnerCoordinator + WalStore + ObjectStore
Host:                      Cloudflare Durable Object | Multi-node @syncbase/node | Single node
```

- **Shared Phase 1:** both RFCs start by extracting `commit-pipeline.ts` from `WorkspaceSequencer`.

---

## 10. Implementation Plan

Each phase leaves `main` shippable and the hosted Cloudflare examples working.

### Phase 0: `ObjectStoreLike` & Store Conformance

- Add `ObjectStoreLike` (etag, conditional `put` / `get`, `list` returning `{ key, size }`) in `packages/runtime/src/bindings.ts`; keep `R2BucketLike` as a deprecated alias.
- Implement for R2 binding (including `onlyIf: new Headers({ "If-None-Match": "*" })`, verified in section 11), `S3ObjectStore` (`packages/node/src/s3-r2.ts`: `If-Match`, `If-None-Match`, `ListObjectsV2`, 412/409/429 handling), `FileSystemObjectStore`, and a fault-injecting in-memory store.
- Mirror conditional `put` / `etag` / `list` in `crates/syncbase-core/src/storage.rs`.
- `packages/runtime/test/store-conformance.ts`: concurrent `If-None-Match` (1 winner), `If-Match` swap, conditional GET `304`, read-after-write, list-after-write with sizes. Run against memory, disk, and RustFS (S3) in CI.

**Exit:** all stores pass conformance; existing tests unchanged.

### Phase 1: Extract Commit Core & Host Adapters (shared with RFC 0001)

- Extract `commit-pipeline.ts`: pure `planCommit(view, entries)` over `CommitView`.
- Define `OwnerCoordinator`, `WalStore`, and `ManifestStore`; wrap existing DO SQLite as `DoSqliteWalStore`.
- Move host-neutral server core into `@syncbase/runtime` (imported by `@syncbase/cf` and `@syncbase/node`).

**Exit:** all existing `packages/cf/test` and `packages/node/test` pass unchanged. (The package split itself landed after Phase 5: the tests now live in `packages/runtime/test`, and `packages/cf/test` keeps the Durable Object suite.)

### Phase 2: Row Read-Through & `__sb_dedup` (immediate win on DOs)

- Build `RowSource`: point lookups through `syncbase-wasm` (plan range reads via key ranges + Bloom filters, fetch, decode) with footer cache and row LRU, folded with hot WAL.
- Remove the full-workspace segment hydration loop from `WorkspaceSequencer.restoreFromStorage()`.
- Store dedup keys as `__sb_dedup` system rows flushed into segments and expired during compaction.

**Exit:** waking a sequencer on a multi-segment workspace does O(touched rows) range reads; property test proves read-through and fully-hydrated sequencers produce identical batches; DO RAM stops growing with workspace size.

### Phase 3: New Manifest, Leveled Compaction & Forever Packs (on DOs first)

- Migrate `manifest.json` to v2 (`epoch`, `flushedSeq`, `l0`, `levels`, `tombstoneWatermark`, `schemaVersion`) swapped with `If-Match`; add `minKey`/`maxKey` and capped `syncGroups` to TS `SegmentMeta`.
- Write `packs/<lastSeq>-<firstSeq>.sbpack` with footer index on consolidation; switch consolidation to size-triggered.
- Implement automatic leveled compaction (max ~16 MB segment cap, streaming k-way merge, immutable `manifests/<id>.json`, bottom-level-only tombstone pruning).
- Update `/sync/delta` to list `packs/` when `lastSeq < flushedSeq`, apply the catch-up-vs-bootstrap byte cutoff, and range-read pack blocks.

**Exit:** existing suites and `examples.syncbase.org` run on the v2 layout; offline clients catch up from packs when cheap and re-bootstrap when far behind; compaction stays bounded in RAM on large workspaces.

### Phase 4: Multi-Node Ownership, Follower/Bundled & Epoch WALs, and Scale Mitigations

- Implement `NodeLeaseCoordinator` (one `nodes/<nodeId>.json` lease per cluster node + static per-workspace `own.json` CAS on activation/takeover, fail-stop on lost node lease, graceful release, rendezvous hashing, HTTP/WS forwarding, `isNodeAlive` fast failover hook).
- Implement `OutputGate` + `FollowerWalStore` (local disk write + peer follower fsync replication + async cross-workspace bundled bucket uploads `nodes/<nodeId>/bundles/<seq>.sbwal` + dead-node bundle sealing and follower-tail recovery).
- Implement `ObjectEpochWalStore` (`wal/e<epoch>/<batch>.sbwal` with `If-None-Match: *`, pipelined uploads with in-order acks, 3-step takeover sealing + multi-epoch crash recovery, orphan sweeper) for diskless deployments.
- Wire scale mitigations: optional `speculativeRelay` + `durableSeq` watermark on `WorkspaceSequencer` / `ServerBatch`, optional `keyPrefixMode: "hashed"`, `SegmentBlockCache` (local disk/memory cache for immutable segment blocks & footers), per-level `levels` manifest map, and `FanoutBus`.

**Exit:** fault-injecting tests (paused zombie owners, simultaneous takeovers, crash at every await point, pipelined writes racing a seal, dropped responses) match the oracle with zero lost acks and zero duplicate sequences.

### Phase 5: Multi-Node `@syncbase/node` Cluster & Fan-Out

- Update `@syncbase/node` to host N workspaces dynamically across N replicas using `NodeLeaseCoordinator` + `FollowerWalStore` (bundled uploads + follower fsync) or `ObjectEpochWalStore` (with local eviction of idle workspaces).
- Support both direct-on-owner WebSockets and separate `WorkspaceFanout` nodes pushing batches to the owner and receiving deltas.

**Exit:** example apps run against 3 Bun replicas over MinIO behind a round-robin proxy, surviving random replica kills mid-write while passing the client e2e suites.

### Phase 6: Verification (alongside Phases 3–5)

- **Quint:** add `SingleOwnerFencing` module to `specs/syncbase.qnt` modeling lease CAS, pipelined epoch WAL writes, gap sealing, manifest epoch fencing, consolidation, leveled compaction, and arbitrary node pauses/crashes. Invariants: strictly contiguous log, zero lost acknowledged writes, zero split-brain commits, segments + WAL equal oracle, packs + WAL reproduce oracle from any cursor.
- **Simulation:** extend `crash-consistency.test.ts`, `network-sim.test.ts`, and Rust `tests/crash_consistency.rs` with zombie-owner and mid-takeover faults.
- **Real stores:** MinIO multi-replica kill soak test in CI, plus live R2/S3 smoke run measuring `list` latency on `packs/`.

### 10.1 Implementation Status (2026-12-02)

Phases 0 to 6 are on `main` (external Postgres/DynamoDB WAL adapters and `walMode: "custom"` were removed; multi-node runs solely on `FollowerWalStore` or `ObjectEpochWalStore` with no external DB). What follows was added while building the cluster server and is not described in the sections above.

**Routing without object-store reads.** In the steady state a replica routes a request without reading `own.json` or any node lease:

1. A workspace it owns is served locally.
2. A workspace with a cached remote owner is forwarded there. The cache entry lives `remoteCacheTtlMs` (default 10 s) and is renewed by every answer from the owner.
3. Otherwise the request goes to the replica that rendezvous hashing picks from an in-memory snapshot of the live nodes (reloaded every `peerRefreshMs`). All replicas pick the same one without talking.
4. A replica that is asked for a workspace another replica owns answers `409 { error: "not-owner", ownerUrl }`. The sender follows that hint once; only after that does it read `own.json`.

An owner marks its answers to forwarded requests with the `x-syncbase-owner: <nodeId>#<epoch>` header, and only that header (or a successful forwarded commit or shard registration) renews the sender's cache. The header is needed because a forwarded cold read of an unowned workspace is answered from segments by a replica that owns nothing, and that answer must not be taken for an owner.

**Background garbage collection.** Every replica runs `runGc` every `gcIntervalMs` (default 60 s; `0` turns it off) and deletes only objects older than `gcGraceMs` (default 10 minutes, so a slow takeover consolidation never loses a segment it has just uploaded). Both are the defaults of one policy per resource (`segments`, `manifests`, `index`, `wal`, `walSeals`, `deadNodeBundles`, `expiredLeases`), each with its own `enabled`, `minAgeMs`, `intervalMs` and `dryRun` (`gc: { ... }`, `packages/runtime/src/gc.ts`); a dry run deletes nothing and reports the keys in `wouldDelete`. The sweeps:

- `WorkspaceSequencer.sweepOrphans` removes the expired checkpoints of the workspaces the replica owns with the objects they kept (whatever their age: `gcGraceMs` is for objects no manifest names yet), then unreferenced `segments/`, `index/` and `manifests/` objects (three resources: an index levels object `manifests/idx-*.json` belongs to `index`, a checkpoint and its object `manifests/ckpt-*.json` to `manifests`). A dry run removes no checkpoint: it swaps no manifest. It is guarded by `ownerEpoch`: a replica that has been fenced deletes nothing and removes no checkpoint. It runs after `waitForBackgroundWork()`, so a flush or compaction of the owner in flight is never swept. Objects stamped with the manifest's `compactorEpoch` (checkpoint objects included) are left to the compactor that holds it (6.6): the owner's own, once it has compacted, or the one running elsewhere. What a dead compactor left goes with the first sweep after any compactor claimed a later epoch.
- `sweepEpochWalOrphans` (`walMode: "epoch"`) removes WAL files of epochs below the manifest epoch and files past a seal. Seals stay.
- `sweepDeadNodeBundles` (`walMode: "follower"`) removes the bundle log, recovered tail and lease of a node once its lease is gone or expired, its log is sealed, and every workspace in it has consolidated past its frames. Seals stay, so a node that wakes up after any pause is still fenced. A node that stops gracefully seals its own log in `NodeWalBundler.close()`, after uploading what was pending: node ids are never reused, and without that seal its bundles would never be pruned.
- `sweepExpiredNodeLeases` (`walMode: "epoch"`) removes `nodes/<nodeId>.json` records of crashed nodes once they are expired for `gcGraceMs`, or at once when the cluster health check reports the node dead. A paused node whose record was swept fails its next `If-Match` renewal and stops.
- Seals are the `walSeals` resource, a dry run with a `minAgeMs` of 7 days unless its own policy says otherwise (`gcGraceMs` never applies to it). A real sweep deletes the seals of WAL epochs below the manifest epoch (`sweepEpochWalOrphans` with `seals`) and the seals of a dead node of which nothing else is left (`sweepDeadNodeBundles` with `seals`), once they are that old. It trades the fencing of a process paused for longer than `minAgeMs` for a store that does not keep one object per takeover for good; in follower mode it also ends the work every recovery does for a pruned node, which it still finds under `nodes/` by its seal.

`runGc(store, options)` in `@syncbase/runtime` (`syncbase gc` in the CLI) runs the same sweeps over a whole store from outside a server. It has no `ownerEpoch` and cannot wait for a compaction in flight, so only `minAgeMs` protects an object that is about to be named in a manifest.

On S3 the grace period relies on `LastModified` from `ListObjectsV2`, which `S3ObjectStore.list` reports as `lastModifiedMs`.

**Compaction outside the owner.** `autoCompaction: false` turns the owner's compactor off. A `WorkspaceCompactor({ store, prefix, schema, ... })` per workspace then runs anywhere that reaches the bucket: `compact()` runs the row and index steps that are due, `sweepOrphans()` removes debris including its own. It must run the schema, schema version and migrations the owners run: a compactor behind the manifest's `schemaVersion` refuses to run (it would stamp newer rows with its own version), and one ahead of the owners would migrate rows and rebuild the index for a schema they do not write yet. A sequencer picks up the swapped-in layout at its next consolidation or on the first read of a deleted segment.

**Production defaults of `createClusterSyncbaseServer`.** `walMode: "follower"` (follower fsync with bundled uploads; with no reachable follower a commit waits for the bucket), `autoCompaction: true` (leveled compaction after flushes), and a `DiskSegmentBlockCache` in `<dataDir>/block-cache`. `models` or a ready `schema` descriptor may be given.

**`syncbase serve`.** The CLI runs a replica without host code:

```sh
syncbase serve --schema src/models.ts --jwt-secret "$SECRET" \
  --s3-bucket my-bucket --s3-endpoint https://<account>.r2.cloudflarestorage.com \
  --advertise http://10.0.0.5:8080 --cluster-secret "$CLUSTER_SECRET"
```

- `--mode cluster` (default) or `standalone`. The schema is a file of `@model` classes, a `defineSchema` module, or a lockfile; command handlers exported by a TypeScript schema module are registered.
- Object store: S3 / R2 / MinIO from `--s3-*` flags or `S3_BUCKET`, `S3_ENDPOINT`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `S3_PREFIX`; without a bucket, a directory (`--object-dir`, shared by replicas on one machine).
- Authentication is required: `--jwt-secret` / `SYNCBASE_JWT_SECRET` (tokens from `syncbase token`), or `--dev-auth` for local development only.
- `SIGTERM` and `SIGINT` drain the replica (`stop({ release: true })`: consolidate, hand every workspace back, seal the bundle log, delete the node lease) and exit `0`. A lost node lease exits `3`, so a supervisor (systemd, Docker, Kubernetes) restarts the process under a new node id.
- `syncbase serve --help` lists every flag and its environment variable.
- With `--hostname 0.0.0.0` or `::` and no `--advertise` / `SYNCBASE_ADVERTISE_URL`, a cluster replica warns on stderr: it would tell the other replicas to reach it at `http://0.0.0.0:<port>`, which only works when all of them run on one machine.

**Startup capability probe.** Some S3-compatible stores accept `If-None-Match: *`, `If-Match` or `Range` and ignore them. On such a store two replicas both win an ownership claim and a manifest swap overwrites another one, without any error. `probeObjectStoreCapabilities(store)` (`@syncbase/cf`) therefore writes one small object under `probe/capability-check-<uuid>` and checks, in order: a conditional create succeeds on the absent key, a second one is refused, an `If-Match` update with the current etag succeeds, one with a stale etag is refused, and a read of bytes 8-23 returns exactly those 16 bytes. The object is deleted afterwards. The first failed check throws `ObjectStoreCapabilityError` with `capability` set to `conditional-create`, `conditional-update` or `range-read`.

`syncbase serve` runs the probe whenever it is given an S3 bucket, before it writes a node lease or binds a port, and exits `1` with the failed capability if it does not pass (`--skip-store-probe` starts without it). `syncbase diagnose --s3-bucket ... --s3-endpoint ...` runs the same check alone and takes the same `--s3-*` flags and environment variables.

The probe checks that the conditions are honored, with sequential requests. That concurrent conditional writes have exactly one winner is checked by the store conformance suite, which is run against a real server (next paragraph).

**Verification.** `packages/node/test/cluster-s3.test.ts` runs three replicas on `S3ObjectStore` over HTTP with SigV4 against an in-process S3 endpoint, in both WAL modes: live sync across replicas, zero S3 `GET`s in the steady state, crash failover without a lost acknowledged write, and GC after a graceful stop and a crash.

`packages/node/test/live-s3.test.ts` runs the same four cluster scenarios in both WAL modes against a real S3 server, together with the capability probe, the whole `ObjectStoreLike` conformance suite (concurrent `If-None-Match: *` and `If-Match` with one winner, `304`, listing with `startAfter` and `LastModified`, range reads, delete and recreate) and a `packs/` listing measurement. It is skipped unless `SYNCBASE_LIVE_S3_ENDPOINT` is set. CI runs it in the `live-s3-rustfs` job against a `rustfs/rustfs:1.0.7` service container; `scripts/create-s3-bucket.ts` creates the bucket with one signed request, so the job needs no `aws` CLI. It was verified against RustFS 1.0.7 on macOS (20 tests, 10 runs in a row).

Two things the real server found that the in-process mock had not:

- `NodeLeaseCoordinator.stop({ release: true })` could leave the node lease behind when a renewal was in flight: the renewal replaced the stored etag, so the conditional delete was skipped and peers waited for the TTL. `stop` now waits for the renewal first.
- An S3 etag is the MD5 of the content. An `If-Match` write of bytes identical to the stored object leaves the etag unchanged, so a second writer holding the same etag also succeeds. This is harmless for Syncbase, because identical bytes are the same state (leases, ownership records and manifests of different writers differ in node id, epoch or expiry), but a store-level test must not assume that every successful swap changes the etag. The conformance suite was corrected.

**Recommended stores.** For local development and CI: RustFS (one binary or the `rustfs/rustfs` image, path-style addressing, passes the probe and the conformance suite). For production: a managed store that documents conditional writes, namely AWS S3, Cloudflare R2 or Tigris. Still open: running the live suite against R2 and AWS S3 themselves.

### 10.2 Local Cluster & Compaction Benchmarks (2026-12-02)

`bun run scripts/bench-cluster.ts` prints the tables below. Everything ran on one machine (Apple M4, 10 cores, Bun 1.4.0) with the three replicas in one process, once on the in-process `MemoryObjectStore` and once with `SYNCBASE_LIVE_S3_ENDPOINT` pointing at RustFS 1.0.7 on the same machine over HTTP. The numbers show the cost of the code paths and of a real S3 round trip on a local disk. They say nothing about a network between replicas or about a managed store, where one write takes 220-400 ms (§11).

**Commit path, 3 replicas, one mutation per HTTP request.** No consolidation, GC or lease reload runs while requests are counted (`flushThresholdEvents` high, `gcIntervalMs: 0`, `peerRefreshMs` 10 min).

| WAL mode | request sent to | clients | memory: commits/s | memory: p50 / p95 ms | RustFS: commits/s | RustFS: p50 / p95 ms | RustFS: store reads | RustFS: store PUTs per commit |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| follower | owner | 1 | 2,063 | 0.45 / 0.63 | 552 | 0.56 / 7.31 | 0 | 5 / 300 |
| follower | owner | 16 | 8,235 | 1.73 / 3.07 | 2,943 | 2.51 / 17.1 | 0 | 4 / 1,200 |
| follower | non-owner (forwarded) | 1 | 2,082 | 0.46 / 0.54 | 508 | 0.60 / 7.54 | 0 | 6 / 300 |
| follower | non-owner (forwarded) | 16 | 6,584 | 2.26 / 3.67 | 1,868 | 3.20 / 27.9 | 0 | 6 / 1,200 |
| epoch | owner | 1 | 8,624 | 0.09 / 0.13 | 51 | 17.9 / 38.5 | 0 | 303 / 300 |
| epoch | owner | 16 | 19,256 | 0.74 / 1.39 | 410 | 37.0 / 58.1 | 0 | 150 / 1,200 |
| epoch | non-owner (forwarded) | 1 | 7,636 | 0.12 / 0.16 | 50 | 18.1 / 28.3 | 0 | 306 / 300 |
| epoch | non-owner (forwarded) | 16 | 14,859 | 0.98 / 1.76 | 414 | 37.0 / 41.0 | 0 | 150 / 1,200 |

- Neither mode read the object store once in the steady state (0 `GET`, `HEAD` and `LIST` in every row, on both stores), on the owner and through a non-owner.
- Follower mode commits at the speed of a follower's fsync and does not wait for the bucket: the median stays under 1 ms on a real S3 server, and the bucket sees a handful of bundle uploads and lease renewals. The p95 of 7-28 ms appeared only against the real server; its cause was not isolated (the bundle uploads share the process with the commits here).
- Epoch mode pays one conditional PUT per batch: 18 ms against local RustFS, so 50 commits/s from one sequential client. Under 16 clients the owner batches about 8 commits per PUT and reaches 410 commits/s. On a managed store the same PUT takes 220-400 ms, so epoch mode is for deployments without local disks, and follower mode stays the default.
- Forwarding through a non-owner costs under 0.05 ms per sequential request on one machine.

**Leveled compaction.** Half of the rows sit in L1, the other half arrives as overlapping L0 segments (every second key updates an L1 row); rows of about 300 bytes, 4 KB blocks, inputs read in 256 KB read-ahead windows. "Peak live heap" is the heap in use after a forced collection at every 4th store call of a second, untimed run, over the heap before the compaction. It is a sampled figure: read it to within a few MB. "GETs" counts every object-store read of the compaction (manifests, trailers, footers, data windows).

| rows | L0 segments | segment cap | input MB (segments) | memory: ms | memory: rows/s | memory: peak live heap | GETs | RustFS: ms | RustFS: ms in GET / PUT / DELETE | RustFS: peak live heap | largest single GET |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2,000 | 4 | 16 MB | 0.2 (6) | 23 | 85,600 | +4.1 MB | 22 | 687 | 8 / 160 / 493 | +1.2 MB | 54 KB |
| 5,000 | 2 | 16 MB | 0.5 (4) | 55 | 90,200 | +7.3 MB | 16 | 584 | 5 / 99 / 422 | +3.0 MB | 134 KB |
| 5,000 | 4 | 16 MB | 0.5 (6) | 54 | 92,000 | +9.7 MB | 22 | 698 | 10 / 92 / 535 | +2.8 MB | 134 KB |
| 5,000 | 8 | 16 MB | 0.5 (10) | 56 | 89,800 | +9.8 MB | 34 | 952 | 13 / 96 / 778 | +2.9 MB | 134 KB |
| 5,000 | 16 | 16 MB | 0.6 (18) | 58 | 86,900 | +9.7 MB | 58 | 1,475 | 18 / 97 / 1,298 | +3.1 MB | 134 KB |
| 20,000 | 8 | 16 MB | 2.1 (10) | 224 | 89,500 | +39.2 MB | 36 | 1,452 | 14 / 116 / 1,085 | +11.9 MB | 256 KB |
| 20,000 | 8 | 256 KB | 2.1 (36) | 151 | 132,700 | +2.1 MB | 61 | 2,333 | 18 / 572 / 1,576 | +2.8 MB | 96 KB |
| 20,000 | 8 | 64 KB | 2.2 (115) | 151 | 132,300 | +2.0 MB | 161 | 6,954 | 65 / 2,595 / 4,112 | +2.3 MB | 96 KB |

The same cases with one data block per range read (`--read-ahead 1`, what the merge did before read-ahead windows), on the same machine in the same session:

| rows | L0 segments | segment cap | GETs: per block → windows | RustFS: ms in GET, per block → windows | RustFS: total ms, per block → windows |
| --- | --- | --- | --- | --- | --- |
| 2,000 | 4 | 16 MB | 229 → 22 | 51 → 8 | 617 → 687 |
| 5,000 | 2 | 16 MB | 540 → 16 | 123 → 5 | 704 → 584 |
| 5,000 | 4 | 16 MB | 544 → 22 | 116 → 10 | 760 → 698 |
| 5,000 | 8 | 16 MB | 552 → 34 | 115 → 13 | 1,015 → 952 |
| 5,000 | 16 | 16 MB | 576 → 58 | 123 → 18 | 1,610 → 1,475 |
| 20,000 | 8 | 16 MB | 2,136 → 36 | 709 → 14 | 2,132 → 1,452 |
| 20,000 | 8 | 256 KB | 1,560 → 61 | 374 → 18 | 2,736 → 2,333 |
| 20,000 | 8 | 64 KB | 1,571 → 161 | 438 → 65 | 7,136 → 6,954 |

- The merge itself runs at about 90,000 rows/s and does not slow down with the number of input segments (2 to 16 L0 segments: 55-58 ms each for 5,000 rows).
- No input segment is read whole: every segment read is a range read of the trailer, the footer or one read-ahead window, and no read is larger than 256 KB. `streamRowsRange` groups adjacent data blocks into windows spanning at most `readAheadBytes` (256 KB by default, `LeveledCompactionOptions.readAheadBytes`; a block larger than the cap is read alone) and issues one range GET per window. For 2.1 MB of input that is 36 GETs instead of 2,136 (59 times fewer), and the time spent reading drops from 709 ms to 14 ms against RustFS.
- Reading was a third of the time against local RustFS, not all of it, so the total only goes from 2.1 s to 1.5 s there. What remains is deleting the inputs after the swap (about 1.1 s for 10 segments, one `DELETE` per key at 60-100 ms on this server) and uploading the outputs. Deletes run after the manifest swap, so readers already see the result; batching or parallelizing them is the next thing to tune, and was not done here. Single runs differ by about 10% (the 2,000-row case is within that noise).
- On a managed store, where a read takes 35-60 ms (§11), reads dominate: 2,136 sequential GETs would take 75-130 s, 36 take 1.3-2.2 s. That figure is computed from §11, not measured.
- Memory follows the output segment, not the input: the merge buffers the decoded rows of one output segment until it reaches `maxSegmentBytes`. With the 16 MB default, 2.1 MB of input fits one buffer and peaks at +12 to +40 MB; the same data with a 256 KB cap peaks under +3 MB. The read-ahead windows add at most 256 KB per open cursor. A host with little memory (a Durable Object has 128 MB) should lower `maxSegmentBytes`. Why the in-process store shows a higher peak than RustFS for the same data was not isolated.
- `createClusterSyncbaseServer` and `createStandaloneSyncbaseServer` now build segments with 4 KB blocks (1 KB before), like this table.

**Delta pack catch-up.** 50 packs of 200 events (62 KB each, 3.0 MB together).

| operation | memory: p50 / p95 ms | RustFS: p50 / p95 ms | LIST calls | GET calls | KB read |
| --- | --- | --- | --- | --- | --- |
| list `packs/` after a cursor | 0.01 / 0.02 | 1.34 / 2.22 | 1 | 0 | 0 |
| range-read the tail of one pack (20 events) | 0.11 / 0.15 | 0.79 / 0.97 | 0 | 3 | 36 |
| catch-up, 1 pack behind (200 events) | 0.30 / 0.33 | 1.23 / 1.40 | 1 | 2 | 70 |
| catch-up, 5 packs behind (1,000 events) | 1.46 / 1.54 | 4.33 / 4.54 | 1 | 10 | 348 |
| catch-up, 50 packs behind (10,000 events) | 15.4 / 15.6 | 44.2 / 49.9 | 1 | 100 | 3,475 |

A catch-up is one `LIST` with `startAfter`, whatever the number of packs, plus two `GET`s per pack read (footer, then blocks). The listing took 1.3 ms against RustFS; the live suite measured 0.8-1.2 ms p50 over 20 packs. It is still not measured on R2 (open question 2).

---

## 11. Measurements: R2 Conditional Writes (2026-12-01)

A short test, not a benchmark: a temporary Worker (colo AMS/LHR) with an R2 binding to a scratch bucket in WEUR, about 600 writes of tiny objects over a few minutes. Both were deleted afterwards. It says nothing about sustained load over hours or about other regions.

| Test | Result |
| --- | --- |
| Sequential `If-Match` swaps on one key, back to back | 200 of 200 succeeded at 2.6–3.8 per second; none throttled |
| Sequential unconditional puts on one key | 40 of 40 succeeded at 4.0 per second |
| 5, 5 and 20 concurrent `If-Match` swaps with the same etag | Exactly one winner each time; the rest got a precondition failure, no 429 |
| 3 independent requests, each 30 sequential `If-Match` swaps on one key | 30 succeeded, 60 precondition failures, no 429; 4.3 swaps per second combined |
| 10 concurrent unconditional puts on one key | 6 succeeded, 4 failed with `Reduce your concurrent request rate for the same object. (10058)` |
| Sequential create-if-absent on fresh keys (`ObjectEpochWalStore` layout) | 40 of 40 succeeded at 4.6 per second; re-creating an existing key failed the precondition |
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

A fourth run (2026-12-02, temporary Worker in `CDG` with a scratch `WEUR` R2 bucket, both deleted afterwards) checked store capabilities, `packs/` `list` latency, range-read window sizing for streaming compaction, and native bulk delete:

| Operation (Worker `CDG` → `WEUR`) | Result |
| --- | --- |
| Capability probe (`If-None-Match: *`, `If-Match`, `Range`, `list` `uploaded`) | All 6 passed |
| `packs/` `list` with `startAfter` (recent 5–6 packs, 25 ops) | p50 **47 ms**, p90 **55 ms** (min 39, max 61) |
| `packs/` `list` with `startAfter` (50 packs, 25 ops) | p50 **57 ms**, p90 **71 ms** (min 46, max 78) |
| 2 MB segment `put` | **264 ms** |
| Range read, 4 KB block on 2 MB segment (20 ops) | p50 **49 ms**, p90 **78 ms** |
| Range read, 256 KB read-ahead window on 2 MB segment (16 ops) | p50 **62 ms**, p90 **121 ms** |
| Native bulk `delete` (10 keys) | **194 ms** |

Conclusions:

- R2's documented "1 per second" same-key limit applies to overlapping unconditional writes. Conditional writes, sequential or contended, were not throttled.
- R2 conditional writes are correct under contention through the Workers binding: one winner, clean failures for the rest.
- Each R2 write takes 220–400 ms median regardless of region placement (reads 35–60 ms in-region). Because the single-owner model uses only one `If-None-Match` PUT per batched commit (and allows pipelining without a per-commit head swap), commits avoid both CAS contention and the two-write penalty; collaborators see a batch after one WAL PUT (~220–400 ms on R2), and throughput scales with batch size.
- Object size is free at this scale, so larger batches cost nothing extra per commit.
- Reading 256 KB compaction read-ahead windows costs 62 ms median vs 49 ms for a single 4 KB block, so coalescing 64 blocks per HTTP GET yields a ~50× wall-clock compaction speedup on live R2 (~500 ms vs ~25 s per 2 MB segment).
- `packs/` `list` with `startAfter` is ~47–57 ms median (on par with a single R2 `get`), so no separate manifest pack-key cache is required for catch-up.

---

## 12. Open Questions

1. **Default thresholds:** consolidation size target (~256 KB), `l0` compaction trigger (`k = 8`), max segment size (~16 MB), lease TTL/renewal (30 s / 10 s), and catch-up-vs-bootstrap byte factor (1.0) all need tuning against real workloads.
2. ~~**Pack `list` latency on R2**~~ Resolved: measured on live R2 in §11 (p50 47 ms for 5–6 packs, 57 ms for 50 packs with `startAfter`), on par with a single `get`. No extra manifest pack-key fast path is needed.
3. ~~**Package boundary**~~ Resolved: the host-neutral server core is the workspace package `@syncbase/runtime` (`packages/runtime`, depends only on `@syncbase/client` and `@syncbase/wasm`). `@syncbase/node`, `@syncbase/cli` and the benchmark import it directly; `@syncbase/cf` re-exports all of it, so Worker and Durable Object code keeps importing `@syncbase/cf`.
4. ~~**Tombstone watermark policy**~~ Resolved: retention-based checkpoints in the manifest (`tombstoneRetentionMs`, default 30 days), see §"Automatic leveled compaction".
