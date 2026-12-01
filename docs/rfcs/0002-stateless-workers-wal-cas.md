# RFC 0002: Single-Owner Workspace Engine over Shared Object Storage (Multi-Node Workers & Durable Objects)

- **Status:** Draft (plan), rewritten 2026-12-01
- **Date:** 2026-12-01
- **Target Packages:** `syncbase-core`, `@syncbase/cf`, `@syncbase/node`, new `@syncbase/runtime` (extracted host-neutral core)
- **Client / Wire Impact:** None required. Optional additive `durableSeq` field on `ServerBatch` enables sub-10 ms speculative collaborator relay over slow object-store WALs (section 8.1).
- **Related:** [RFC 0001](./0001-pluggable-database-backends.md) decides *where rows live* (native Postgres/DynamoDB tables vs. segments). This RFC decides *how the segment engine is hosted and coordinated*. Both share Phase 1 (`commit-pipeline` extraction).

---

## 1. Summary

Syncbase uses **one architecture and one object-store layout** for both Cloudflare Durable Objects and multi-node worker APIs (containers, VMs, Fly, Kubernetes, Bun/Node processes).

Every active workspace (or partition) has **one active owner at a time**. Instead of running compare-and-swap (CAS) on every delta commit, CAS is used only where it scales:

1. **Ownership contention (multi-node only):** a tiny `lease.json` swapped via `If-Match` decides which worker API node owns a workspace, and epoch-fenced WAL sealing prevents split-brain with no clock assumptions. On Cloudflare, Durable Object identity (`idFromName`) already provides this.
2. **Manifest updates (every host):** `manifest.json` is swapped via `If-Match` only on consolidation, compaction, or ownership takeover — never per commit.

Between those rare swaps, the owner runs the same sequencer, cross-user batcher, and fan-out logic everywhere:

- **Hot WAL** is pluggable per host: DO SQLite on Cloudflare, an epoch-scoped object-store WAL (`wal/e<epoch>/<n>.sbwal`) for zero-dependency multi-node, or optionally Postgres/DynamoDB for sub-10 ms multi-node commits.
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
| `lease.json` | Mutable | `If-Match: <etag>` (first write: `If-None-Match: *`) | Multi-node | `{ epoch, owner, expiresAt }`. Separate from `manifest.json` so renewals never contend with compaction. |
| `wal/e<epoch, 10d>/<batch, 10d>.sbwal` | Immutable | `If-None-Match: *` | Multi-node (object WAL) | One committed batch (`firstSeq`, `lastSeq`, `events[]`, `subHashesBySeq`, `evictionsBySeq`), or a 0-byte fence seal. |

### `manifest.json`

```ts
interface Manifest {
  formatVersion: 2;
  epoch: number;              // monotonic owner epoch (0 on DOs unless migrating)
  flushedSeq: number;         // segments and packs cover everything <= this
  l0: SegmentMeta[];          // newest segments since `levels` was written (bounded, e.g. <= 8)
  levels: string | null;      // key of immutable manifests/<id>.json listing all L1+ segments
  tombstoneWatermark: number; // delete markers <= this may be dropped at bottom level
  schemaVersion: number;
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
| **Multi-node workers (zero extra infra)** | `ObjectLeaseCoordinator` (`lease.json` CAS + rendezvous hashing + HTTP/WS forward) | `ObjectEpochWalStore` (`wal/e<epoch>/<batch>.sbwal` via `If-None-Match: *`) |
| **Multi-node workers (low latency)** | `ObjectLeaseCoordinator` | `PostgresWalStore` or `DynamoDbWalStore` (epoch-checked insert/PutItem, ~2–10 ms) |
| **Single node (`@syncbase/node`)** | Local in-process owner | `DiskWalStore` (`bun:sqlite` or local WAL file, <1 ms) |

---

## 6. Protocols

### 6.1 Ownership, Routing & 3-Step Fencing Takeover (Multi-Node)

- **Normal routing (fast path):** each worker node hashes `workspaceKey` over the cluster's healthy node list (rendezvous hashing) so requests normally land on the owner on the first hop. If another node receives a request, it checks its cached `lease.json` (or fetches it) and proxies/forwards to `lease.owner`.
- **Lease renewal:** the owner renews `lease.json` (`If-Match`) every ~10 s with a ~30 s TTL (~0.1 PUT/s per active workspace). A failed `If-Match` means another node took over — the old owner stops serving immediately.
- **Graceful handoff:** during deploys or scaling, the owner stops accepting new writes, finishes in-flight WAL appends, clears/releases `lease.json`, and the next owner takes over in <100 ms with no TTL wait.
- **Crash / partition takeover (3 steps, clock-free safety):**
  1. **Claim lease:** contender CAS-swaps `lease.json` from `epoch: E` to `{ epoch: E + 1, owner: self, expiresAt }`. Exactly one contender wins; losers reload `lease.json` and forward to the winner.
  2. **Seal prior epoch WAL(s):** for every epoch `e` in `manifest.epoch .. E` (normally just `E`):
     - List `wal/e<e>/`.
     - Find the **first gap** `g` after the contiguous prefix `1 .. g-1` (starting at `1` if empty).
     - Write a 0-byte seal at `wal/e<e>/<g>.sbwal` with `If-None-Match: *`. If that returns `"conflict"`, the old owner just filled slot `g` — re-list and advance `g` until the seal succeeds.
     - Read batches `1 .. g-1` (with `lastSeq > manifest.flushedSeq`). Ignore anything after the seal.
     - **Why this is airtight even with pipelined writes:** an owner only acknowledges batch `k` after batches `1 .. k` have **all** succeeded. Once the seal lands at `g`, the old owner's write to `g` gets `412 Precondition Failed`, so it can never acknowledge `g` or anything after `g` (even if `g+1` had already been uploaded as an orphan) and immediately steps down.
  3. **Fence manifest:** CAS-swap `manifest.json` to set `manifest.epoch = E + 1` (reloading if an in-flight consolidation from epoch `E` landed just before this step, and skipping any WAL batches now `<= manifest.flushedSeq`). Any still-in-flight consolidation or compaction from epoch `E` now fails `If-Match`.

After consolidating `wal/e<e>/1..g-1`, the data files are deleted; the single 0-byte seal file is kept (or expired by a multi-day bucket lifecycle rule), eliminating any slot-reuse (ABA) hazard.

On **Cloudflare Durable Objects**, none of steps 1–3 run on normal wakes because Cloudflare guarantees a single instance per DO id; `manifest.json` still uses `If-Match` so a workspace can be cleanly handed off between a DO and multi-node if needed.

### 6.2 Commit & Batching

1. **Batching:** socket-holding workers (`WorkspaceFanout`) coalesce concurrent mutations across users while a commit is in flight, just as `@syncbase/cf` does today. The owner runs the pure `planCommit(view, entries)` pipeline (schema version checks, migrations, ACLs, `beforeWrite`, command/batch expansion, per-field LWW merge, `RowEviction` & `subscriptionHash` computation).
2. **Hot WAL append:** the owner assigns contiguous `seq` numbers and calls `walStore.append(epoch, nextBatchNum, batch)`.
   - On DO SQLite: synchronous single-transaction write (~1–3 ms).
   - On `ObjectEpochWalStore`: one `If-None-Match: *` PUT to `wal/e<epoch>/<batchNum>.sbwal`. Uploads may be **pipelined** (batch `k+1` uploading while `k` is in flight); batch `k` is acknowledged and broadcast to clients only once `1..k` have all succeeded.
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
- **Pack merging & garbage collection:**
  - Packs are kept forever. If a cap-forced consolidation writes a small pack, a background job may merge runs of small adjacent packs into larger ones (writing the merged pack before deleting its inputs). Because packs are not in `manifest.json`, pack merging needs **no manifest swap** and overlapping packs during merging are harmless (readers skip already-seen `seq`s).
  - Superseded segments and old `manifests/` files are deleted after the manifest swap succeeds; readers that hit a `404` reload `manifest.json` once and retry.
  - A periodic orphan sweeper deletes unreferenced objects under `segments/` and `manifests/` (and consolidated `wal/` files, never seal files) older than a safety margin. It **never** touches `packs/`.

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
| **Reader hits deleted segment** | Compaction deletes superseded segment while a reader holds an old manifest. | On `404`, reader reloads `manifest.json` once and retries. |
| **R2 / GCS / S3 conditional quirks** | R2 returns `429` (10058) on overlapping *unconditional* puts; S3 returns `409` when delete races conditional put; GCS documents 1 write/s per key. | All shared mutable keys (`lease.json`, `manifest.json`) are written conditionally and at low frequency (<= 0.1/s for leases, per consolidation/compaction for manifests), well below every vendor's limits. Retry `409`/`429` with backoff. |
| **Lost delta push** | Fan-out node misses a pushed batch. | Existing `prevSeq` gap detection + `/sync/delta` repairs it automatically. |

---

## 7. Deployment Profiles

| Profile | Compute | `OwnerCoordinator` | `WalStore` | Push / WebSockets | Jobs |
| --- | --- | --- | --- | --- | --- |
| **Cloudflare + DOs** | Edge Worker + Sequencer/Fan-out DOs | DO `idFromName` | DO SQLite (~1–3 ms) | Hibernated WS on Fan-out DOs | DO alarms |
| **Multi-node, zero extra infra** (Fly, K8s, VMs, Cloud Run) | N × `@syncbase/node` replicas | `lease.json` CAS + rendezvous hash | Object-store epoch WAL (`wal/e<epoch>/`) | In-process WS on owner (+ optional fan-out nodes) | In-process timers |
| **Multi-node, low latency** | N × `@syncbase/node` replicas | `lease.json` CAS + rendezvous hash | Postgres or DynamoDB WAL (~2–10 ms) | In-process WS on owner (+ optional fan-out nodes) | In-process timers |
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
  - Multi-node + Postgres/DynamoDB WAL: ~2–10 ms durable.
  - Multi-node + S3 object WAL: tens of ms durable (AWS documented figures, not measured here).
  - Multi-node + R2 object WAL: ~220–400 ms durable per WAL PUT (measured, section 11), or **~1–5 ms speculative delivery** via the dedicated owner's fast relay (8.1).
- **Cost (object-store WAL profile):**
  - 1 PUT per batched commit (~$4.50–5 per million on R2/S3; half the cost of two-write head-swap designs, and zero wasted retries).
  - Lease renewals: ~0.1 PUT/s per active workspace (~$1.20/month per continuously active workspace; $0 when idle).
  - Forever delta packs: storage only (~$0.015/GB-month on R2, ~$0.023/GB-month on S3).

### 8.1 Scale Mitigations

1. **Fast collaborator delivery on a dedicated owner (~1–5 ms even over R2):**
   - **Durable fast path:** use DO SQLite (Cloudflare) or Postgres/DynamoDB `WalStore` (multi-node) for 1–10 ms durable commits and ~100× fewer object-store PUTs across thousands of continuously active workspaces.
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
- **Shared Postgres / DynamoDB adapters:** RFC 0001's `sb_wal` table and DynamoDB WAL items double as low-latency `WalStore` implementations for multi-node deployments — giving sub-10 ms commits without mapping app schemas into native SQL/DynamoDB tables.

---

## 10. Implementation Plan

Each phase leaves `main` shippable and the hosted Cloudflare examples working.

### Phase 0: `ObjectStoreLike` & Store Conformance

- Add `ObjectStoreLike` (etag, conditional `put` / `get`, `list` returning `{ key, size }`) in `packages/cf/src/bindings.ts`; keep `R2BucketLike` as a deprecated alias.
- Implement for R2 binding (including `onlyIf: new Headers({ "If-None-Match": "*" })`, verified in section 11), `S3ObjectStore` (`packages/node/src/s3-r2.ts`: `If-Match`, `If-None-Match`, `ListObjectsV2`, 412/409/429 handling), `FileSystemObjectStore`, and a fault-injecting in-memory store.
- Mirror conditional `put` / `etag` / `list` in `crates/syncbase-core/src/storage.rs`.
- `packages/cf/test/store-conformance.ts`: concurrent `If-None-Match` (1 winner), `If-Match` swap, conditional GET `304`, read-after-write, list-after-write with sizes. Run against memory, disk, and MinIO in CI.

**Exit:** all stores pass conformance; existing tests unchanged.

### Phase 1: Extract Commit Core & Host Adapters (shared with RFC 0001)

- Extract `commit-pipeline.ts`: pure `planCommit(view, entries)` over `CommitView`.
- Define `OwnerCoordinator`, `WalStore`, and `ManifestStore`; wrap existing DO SQLite as `DoSqliteWalStore`.
- Move host-neutral server core into `@syncbase/runtime` (imported by `@syncbase/cf` and `@syncbase/node`).

**Exit:** all existing `packages/cf/test` and `packages/node/test` pass unchanged.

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

### Phase 4: Multi-Node Ownership, Epoch-Fenced Object WAL & Scale Mitigations

- Implement `ObjectLeaseCoordinator` (`lease.json` CAS, renewal, graceful release, rendezvous hashing, HTTP/WS forwarding).
- Implement `ObjectEpochWalStore` (`wal/e<epoch>/<batch>.sbwal` with `If-None-Match: *`, pipelined uploads with in-order acks, 3-step takeover sealing + multi-epoch crash recovery, orphan sweeper).
- Wire scale mitigations: optional `speculativeRelay` + `durableSeq` watermark on `WorkspaceSequencer` / `ServerBatch`, optional `keyPrefixMode: "hashed"`, `isNodeAlive` fast failover hook, `SegmentBlockCache` (local disk/memory cache for immutable segment blocks & footers), per-level `levels` manifest map, and `FanoutBus`.

**Exit:** fault-injecting tests (paused zombie owners, simultaneous takeovers, crash at every await point, pipelined writes racing a seal, dropped responses) match the oracle with zero lost acks and zero duplicate sequences.

### Phase 5: Multi-Node `@syncbase/node` Cluster & Fan-Out

- Update `@syncbase/node` to host N workspaces dynamically across N replicas using `ObjectLeaseCoordinator` + `ObjectEpochWalStore` (with local eviction of idle workspaces).
- Support both direct-on-owner WebSockets and separate `WorkspaceFanout` nodes pushing batches to the owner and receiving deltas.

**Exit:** example apps run against 3 Bun replicas over MinIO behind a round-robin proxy, surviving random replica kills mid-write while passing the client e2e suites.

### Phase 6: Optional Low-Latency `WalStore`s

- Implement `PostgresWalStore` and `DynamoDbWalStore` (epoch-fenced, sharing schema with RFC 0001) behind the `WalStore` conformance suite.

### Phase 7: Verification (alongside Phases 3–6)

- **Quint:** add `SingleOwnerFencing` module to `specs/syncbase.qnt` modeling lease CAS, pipelined epoch WAL writes, gap sealing, manifest epoch fencing, consolidation, leveled compaction, and arbitrary node pauses/crashes. Invariants: strictly contiguous log, zero lost acknowledged writes, zero split-brain commits, segments + WAL equal oracle, packs + WAL reproduce oracle from any cursor.
- **Simulation:** extend `crash-consistency.test.ts`, `network-sim.test.ts`, and Rust `tests/crash_consistency.rs` with zombie-owner and mid-takeover faults.
- **Real stores:** MinIO multi-replica kill soak test in CI, plus live R2/S3 smoke run measuring `list` latency on `packs/`.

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

Conclusions:

- R2's documented "1 per second" same-key limit applies to overlapping unconditional writes. Conditional writes, sequential or contended, were not throttled.
- R2 conditional writes are correct under contention through the Workers binding: one winner, clean failures for the rest.
- Each R2 write takes 220–400 ms median regardless of region placement (reads 35–60 ms in-region). Because the single-owner model uses only one `If-None-Match` PUT per batched commit (and allows pipelining without a per-commit head swap), commits avoid both CAS contention and the two-write penalty; collaborators see a batch after one WAL PUT (~220–400 ms on R2), and throughput scales with batch size.
- Object size is free at this scale, so larger batches cost nothing extra per commit.

---

## 12. Open Questions

1. **Default thresholds:** consolidation size target (~256 KB), `l0` compaction trigger (`k = 8`), max segment size (~16 MB), lease TTL/renewal (30 s / 10 s), and catch-up-vs-bootstrap byte factor (1.0) all need tuning against real workloads.
2. **Pack `list` latency on R2:** deep catch-up uses one `list` call on `packs/`. Not measured on R2 yet; if slow, the manifest can optionally carry the last 1–2 pack keys as a fast path for recently offline clients.
3. **Package boundary:** introduce `@syncbase/runtime` now, or extract inside `@syncbase/cf` first and split once Phase 4 lands.
4. **Tombstone watermark policy:** today nothing advances `tombstoneWatermark` (stays at 0). Define when it advances (e.g. `flushedSeq` older than 30 days) once bottom-level pruning is wired up.
