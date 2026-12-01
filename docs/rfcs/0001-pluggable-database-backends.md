# RFC 0001: Pluggable Database Backends (Postgres & DynamoDB)

- **Status:** Draft
- **Date:** 2026-11-29
- **Target Packages:** `@syncbase/cf`, `@syncbase/schema`, `@syncbase/postgres` (new), `@syncbase/dynamodb` (new)
- **Client / Wire Impact:** None (`@syncbase/client` and `syncbase-core` require zero protocol changes)
- **Related:** [RFC 0002](./0002-stateless-workers-wal-cas.md) covers how the segment backend itself is hosted across Cloudflare Durable Objects and multi-node worker APIs (single-owner CAS leasing, pluggable `WalStore`, shared object-store layout); its Phase 1 is this RFC's Phase 1

---

## 1. Summary

Syncbase currently stores authoritative server state in Cloudflare Durable Object SQLite (hot WAL + manifest) backed by immutable `SBSEG001` segments in R2 (or local disk/S3 via `@syncbase/node`).

This RFC defines a **`SyncBackend`** abstraction and backend router that allow a Syncbase workspace to store **all models** or **selected models (hybrid mode)** in external databases—specifically **PostgreSQL** and **Amazon DynamoDB**—while keeping:

- the exact same client SDK (`@syncbase/client`, `@syncbase/react`, `@syncbase/react-native`, Swift/Kotlin codegen),
- the exact same Fan-out DO layer (hibernated WebSockets, `SBW1` binary framing, subscription filtering, awareness, CRDT coalescing, and hot-tail read offload),
- all existing Syncbase correctness invariants (per-field LWW, put-only tombstone resurrection, associative `syncGroupsSeq`, `RowEviction`, `prevSeq` gap detection, semantic commands, multi-row `batch` ops, and cross-partition Lamport ordering).

---

## 2. Motivation

Teams adopting Syncbase often hit one of three needs where DO SQLite + R2 segments alone are not ideal:

1. **Relational / SQL ecosystem requirements:** Ad-hoc analytics, BI tools, foreign-key integrity, complex joins, or existing reporting pipelines over core business tables (`User`, `Organization`, `Invoice`, `Order`).
2. **Existing database gravity:** An existing backend already stores canonical data in Postgres or DynamoDB, and the team wants Syncbase’s local-first client reactivity, offline queue, and real-time sync on top of it—either for new Syncbase-owned tables or for tables shared with existing backend services.
3. **Hybrid workloads:** Structured transactional models belong in Postgres/DynamoDB while high-churn collaborative CRDT documents (`@crdtField`), agent message streams, or large binary canvases belong on Syncbase’s native DO + R2 segment engine (avoiding Postgres bloat and DynamoDB’s 400 KB item cap).

---

## 3. Non-Goals

- Exposing arbitrary SQL queries or DynamoDB PartiQL directly over the client sync protocol. Clients continue querying locally through `SyncedStore` / `SyncbaseQuery` against hydrated models and partial slices.
- Distributed two-phase commit (2PC) across heterogeneous databases (e.g. a single atomic `batch` spanning both Postgres and R2). Cross-backend `batch` operations are rejected explicitly; multi-backend workflows use application-level sagas or outbox patterns.
- Replacing the client-side Rust LSM (`syncbase-core` / OPFS). Clients remain storage-agnostic.

---

## 4. Current Architecture & The Missing Seam

As of `main` (`4aacc69`), almost all client and edge machinery is **already decoupled** from R2:

- **Client protocol (`@syncbase/client`):** Interacts with the server strictly through five operations:
  1. `GET /sync/bootstrap` → `{ rows, headSeq, partitionSeqs? }`
  2. `GET /sync/partial?model&index&value` → `{ rows, firstSeq, partitionSeqs? }`
  3. `GET /sync/delta?lastSeq&partitionSeqs` → `ServerBatch` (`events`, `headSeq`, `prevSeq`, `partitionSeqs`, `rebootstrapRequired`, `hasMore`)
  4. `WS mutate` / `POST /sync/mutate` → `ServerBatch`
  5. Live push via `FanoutTarget.broadcastDelta(batch, eventSubHashes, evictionsBySeq)` + `revokeSyncGroups`
- **Multi-partition client sync:** `MemoryLocalEngine`, `WasmLocalEngine`, `SyncedStore`, and `WebSocketSyncTransport` already track per-partition cursors (`PartitionCursorMap`) and apply independent per-partition `seq` streams without `seq` collisions.
- **Server-side routing (`PartitionedWorkspaceSequencer`):** Already routes writes, deltas, and hot reads by model (`modelPartitionResolver`) or sync group (`syncGroupPartitionResolver`) to pluggable `PartitionSequencerTarget`s.

### What is still coupled to DO SQLite + R2

1. **`createSyncbaseWorker` (`packages/cf/src/worker.ts`)** hardcodes `EdgeSegmentReader` and `PartitionedEdgeSegmentReader` over `R2BucketLike` for `/sync/bootstrap` and `/sync/partial`, bypassing `PartitionSequencerTarget`.
2. **`WorkspaceSequencer` (`packages/cf/src/sequencer.ts`)** interleaves generic commit semantics (ACL checks, `beforeWrite`, rate limiting, payload caps, `MigrationRegistry`, semantic command expansion, `batch` expansion, `RowEviction` calculation, `subscriptionHash` calculation) directly with DO SQLite WAL persistence, in-memory `WasmLocalEngine` hydration, and R2 L0 flushing.

```
Current on main:
  Edge Worker ──┬── /bootstrap, /partial ──▶ EdgeSegmentReader (hardcoded R2) + seq.readHotRows()
                ├── /delta               ──▶ Fanout mirror ──▶ PartitionSequencerTarget.readDelta()
                └── /mutate, /ws         ──▶ Fanout batcher ─▶ PartitionSequencerTarget.commitMultiUserBatch()

Proposed:
  Edge Worker ──▶ BackendRouter (by model / partitionId)
                    ├── backend "r2"  ──▶ R2SegmentBackend (WorkspaceSequencer + EdgeSegmentReader)
                    ├── backend "pg"  ──▶ PostgresBackend  (SQL tables + GIN + sb_wal + advisory lock)
                    └── backend "ddb" ──▶ DynamoDbBackend  (Base table + inverted GSI + TransactWriteItems)
                                              │
                                              └──▶ FanoutTarget.broadcastDelta(batch, subHashes, evictions)
```

---

## 5. Core Abstractions

### 5.1 `SyncBackend` interface

Elevate `PartitionSequencerTarget` into a complete read+write backend contract in `@syncbase/cf`:

```ts
export interface BackendBootstrapResult {
  rows: Array<{ key: RowKey; row: RowState }>;
  headSeq: number;
  partitionSeqs?: PartitionCursorMap;
}

export interface BackendPartialResult {
  rows: Array<{ key: RowKey; row: RowState }>;
  firstSeq: number;
  partitionSeqs?: PartitionCursorMap;
}

export interface SyncBackend {
  /** Stable identifier used as `partitionId` in `CommittedEvent` and `partitionSeqs`. */
  readonly backendId: string;

  commitBatch(params: CommitBatchEntry): Promise<ServerBatch>;
  commitMultiUserBatch(entries: CommitBatchEntry[]): Promise<ServerBatch>;

  readBootstrap(
    syncGroups: string[],
    options?: { models?: string[] },
  ): Promise<BackendBootstrapResult>;

  readPartial(params: {
    model: string;
    indexName: string;
    keyValue: string;
    syncGroups: string[];
  }): Promise<BackendPartialResult>;

  readDelta(
    afterSeq: number,
    syncGroups: string[],
    options?: { limit?: number; partitionSeqs?: PartitionCursorMap },
  ): Promise<ServerBatch>;

  /**
   * Optional Lamport clock floor bump (required for cross-backend `moveRowPartition`
   * so destination `Put.seq` strictly exceeds source `Delete.seq`, preserving the
   * `PartitionedRowMoves` invariant in `specs/syncbase.qnt`).
   */
  ensureSeqFloor?(minSeq: number): Promise<number>;

  getAuthoritativeRow?(model: string, id: string): Promise<RowState | null>;
  getMigrationStatus?(): Promise<WorkspaceMigrationStatus>;
}
```

### 5.2 `R2SegmentBackend` (default, backwards-compatible)

Wrap the existing `WorkspaceSequencer` + `EdgeSegmentReader` (+ optional warm Fan-out hot-row mirror) into `R2SegmentBackend implements SyncBackend`. Existing `createSyncbaseWorker` configurations (`getR2` + `getSequencer`) continue working with zero breaking changes by automatically constructing an `R2SegmentBackend` internally when `getBackend` is not supplied.

### 5.3 Shared commit-validation pipeline

Extract the storage-independent commit logic from `WorkspaceSequencer` into a reusable helper module (`packages/cf/src/commit-pipeline.ts`):

- Per-entry `minClientSchemaVersion` enforcement and `MigrationRegistry.migrateMutationOp()`
- Per-user rate limiting, `maxMutationsPerBatch`, `maxMutationBytes`
- Existing-row and target `syncGroups` authorization checks
- `beforeWrite` hook execution
- Semantic `command` expansion and multi-row `batch` flattening (matching `64547ab` / `4ba6729`)
- `computeRowSubHashes()` and `computeRowEvictions()` (`removedFromGroups` / `keptGroups`)

Every `SyncBackend` runs this exact pipeline inside its native concurrency boundary (DO isolate, Postgres transaction, or DynamoDB transaction) so authorization, command semantics, and eviction notices cannot drift across databases.

### 5.4 Hybrid `BackendRouter`

Extend `PartitionedWorkspaceSequencer` (or introduce `BackendRouter`) to manage a map of `SyncBackend`s routed by a `PartitionResolver`:

- **Bootstrap (`/sync/bootstrap`):** Queries every backend responsible for models visible to `auth.syncGroups` in parallel, merges rows (preserving per-partition merge semantics), and returns the combined `partitionSeqs` vector clock.
- **Partial load (`/sync/partial`):** Resolves the owning backend(s) for `model` (usually 1 backend when routing by model!) and queries only that backend.
- **Delta catchup (`/sync/delta`):** Fans out per-partition cursors from `partitionSeqs` across backends in parallel, aggregating `events`, `partitionSeqs`, and `rebootstrapPartitions`.
- **Mutations (`commitMultiUserBatch`):** Splits mutations by `resolver.resolveOp(op, syncGroups)` and commits to each touched backend in parallel.
  - **Cross-backend `batch` rule:** If a single `MutationOp` of kind `"batch"` contains sub-ops resolving to two different backends, the router rejects the batch with `"cross_backend_batch_unsupported"` before touching either database.
  - **Cross-backend row migration (`moveRowPartition`):** Calls `dest.ensureSeqFloor(sourceRow.updatedSeq + 1)` before writing to `dest` and tombstoning on `source`, matching the Quint-verified `PartitionedRowMoves` protocol (`specs/syncbase.qnt`).

---

## 6. Two Operating Modes: Syncbase-Managed vs. External Writers

Supporting Postgres or DynamoDB has two fundamentally different operating modes. This RFC targets **Mode A first** and defines **Mode B** as an explicit second phase.

| Property | Mode A: Syncbase-Managed (`mode: "managed"`) | Mode B: Shared / External Writers (`mode: "external"`) |
| --- | --- | --- |
| Who writes to the DB? | Only Syncbase `SyncBackend` | Syncbase **and** external services / SQL scripts / Lambdas |
| Sequence ordering | Assigned synchronously during Syncbase commit | Assigned asynchronously by a CDC consumer (PG WAL / DDB Streams) |
| Per-field LWW metadata | Full (`_sb_meta` updated on every write) | Requires DB triggers, or falls back to **row-level LWW** on CDC diffs |
| Tombstone resurrection (`recreatedSeq`) | Full (`Put` only) | Hard `DELETE` in external SQL mapped to Syncbase tombstone; `INSERT` mapped to `Put` |
| Loop suppression | Not needed | Required so Syncbase’s own writes are not re-ingested as new CDC events |
| Live Fan-out latency | Immediate post-commit push | Commit + CDC lag (typically 10–150 ms) |

---

## 7. PostgreSQL Backend Design (`@syncbase/postgres`)

### 7.1 Table schema

Each Syncbase model maps to a native Postgres table (generated by `@syncbase/schema`) with typed columns plus a compact metadata envelope:

```sql
CREATE TABLE sb_issue (
  workspace_id   TEXT        NOT NULL,
  id             TEXT        NOT NULL,
  -- Native typed columns from SchemaIR (queryable by external SQL/BI)
  title          TEXT,
  team_id        TEXT,
  votes          DOUBLE PRECISION,
  -- CRDT field stored as compacted checkpoint + optional uncompacted delta array
  body_crdt      BYTEA,
  -- Syncbase metadata
  _sync_groups   TEXT[]      NOT NULL DEFAULT '{}',
  _sb_meta       JSONB       NOT NULL, -- { fieldSeqs, deletedAt, recreatedSeq, syncGroupsSeq, updatedSeq, schemaVersion }
  _deleted       BOOLEAN     GENERATED ALWAYS AS (
                   (_sb_meta->>'deletedAt') IS NOT NULL
                   AND ((_sb_meta->>'deletedAt')::BIGINT >= COALESCE((_sb_meta->>'recreatedSeq')::BIGINT, 0))
                 ) STORED,
  PRIMARY KEY (workspace_id, id)
);

-- Fast sync-group authorization filtering for /sync/bootstrap and /sync/partial
CREATE INDEX sb_issue_sync_groups_gin ON sb_issue USING GIN (workspace_id, _sync_groups) WHERE NOT _deleted;

-- Generated from @field({ indexed: true }) and composite ModelSchema.indexes
CREATE INDEX sb_issue_team_id_idx ON sb_issue (workspace_id, team_id) WHERE NOT _deleted;
```

System tables (shared across all Postgres-backed models in the partition):

```sql
CREATE TABLE sb_partition_meta (
  workspace_id      TEXT    NOT NULL,
  partition_id      TEXT    NOT NULL,
  head_seq          BIGINT  NOT NULL DEFAULT 0,
  min_retained_seq  BIGINT  NOT NULL DEFAULT 0, -- WAL trimmed <= this seq; triggers rebootstrapRequired
  schema_version    INT     NOT NULL DEFAULT 1,
  PRIMARY KEY (workspace_id, partition_id)
);

CREATE TABLE sb_wal (
  workspace_id            TEXT    NOT NULL,
  partition_id            TEXT    NOT NULL,
  seq                     BIGINT  NOT NULL,
  prev_seq                BIGINT  NOT NULL,
  client_event_id         TEXT,
  coalesced_event_ids     TEXT[],
  sync_groups             TEXT[]  NOT NULL DEFAULT '{}',
  op_json                 JSONB   NOT NULL,
  crdt_bytes              BYTEA,
  created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_id, partition_id, seq)
);

CREATE TABLE sb_dedup (
  workspace_id     TEXT   NOT NULL,
  partition_id     TEXT   NOT NULL,
  client_event_id  TEXT   NOT NULL,
  seq              BIGINT NOT NULL,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_id, partition_id, client_event_id)
);
```

### 7.2 Why `BIGSERIAL` cannot be used for `seq`

In PostgreSQL, `BIGSERIAL` / `nextval()` allocates sequence numbers outside transaction isolation. Transaction A can receive `seq = 10` and commit **after** Transaction B (`seq = 11`). A `/sync/delta?lastSeq=9` reader arriving between B’s commit and A’s commit would observe `seq = 11`, advance its cursor to `11`, and permanently miss `seq = 10` (or trigger spurious `prevSeq` gap failures).

**Solution (Mode A):** Acquire a transaction-scoped advisory lock per `(workspace_id, partition_id)` at the start of `commitMultiUserBatch`:

```sql
SELECT pg_advisory_xact_lock(hashtextextended($1 || ':' || $2, 0));
```

Because `WorkspaceFanout` already coalesces concurrent users into multi-user batches of 50–500 mutations per RPC, serializing commits *per partition* inside a 1–3 ms Postgres transaction still sustains **tens of thousands of mutations/sec per partition**, while guaranteeing:

- Strictly contiguous, gap-free `seq` assignment (`prev_seq = head_seq`, `new_seq = head_seq + 1`),
- Atomic `ensureSeqFloor(minSeq)` (`UPDATE sb_partition_meta SET head_seq = GREATEST(head_seq, $minSeq)`),
- Snapshot-consistent `readDelta` and `readBootstrap` with zero phantom gaps.

### 7.3 Commit & read flows

- **`commitMultiUserBatch`:**
  1. `BEGIN` + `pg_advisory_xact_lock(workspace_id, partition_id)`.
  2. Check `sb_dedup` for all incoming `clientEventId`s + `coalescedClientEventIds` in one `ANY($1)` query.
  3. Lock and load target rows (`SELECT ... FOR UPDATE`) for all touched `(model, id)` keys.
  4. Run the shared `commit-pipeline` (validation, `beforeWrite`, command/batch expansion, per-field LWW merge, `RowEviction` calculation).
  5. Bulk `UPSERT` mutated rows (updating native columns + `_sb_meta` + `_sync_groups`), bulk `INSERT` into `sb_wal` and `sb_dedup`, update `sb_partition_meta.head_seq`.
  6. `COMMIT`.
  7. Dispatch `FanoutTarget.broadcastDelta(batch, subHashes, evictions)` (inline or via `waitUntil`).
- **`readBootstrap`:** `SELECT` per model `WHERE workspace_id = $1 AND NOT _deleted AND (_sync_groups = '{}' OR _sync_groups && $2)` inside a `REPEATABLE READ` transaction together with `SELECT head_seq FROM sb_partition_meta` so `rows` and `headSeq` come from one consistent MVCC snapshot!
- **`readPartial`:** Same `REPEATABLE READ` snapshot with the indexed column predicate (`WHERE workspace_id = $1 AND team_id = $2 AND NOT _deleted AND (_sync_groups = '{}' OR _sync_groups && $3)`).
- **`readDelta`:** Checks `afterSeq < min_retained_seq` → returns `rebootstrapRequired: true`; otherwise `SELECT ... FROM sb_wal WHERE workspace_id = $1 AND partition_id = $2 AND seq > $3 AND (sync_groups = '{}' OR sync_groups && $4) ORDER BY seq ASC LIMIT $5 + 1`.
- **WAL & dedup pruning:** Periodic background job deletes `sb_wal` rows older than the retention window (e.g. 24h or last 100k events), atomically advancing `sb_partition_meta.min_retained_seq`, and prunes old `sb_dedup` rows.

### 7.4 Cloudflare Workers connectivity

Cloudflare Workers cannot maintain persistent raw TCP pools across isolates. `@syncbase/postgres` should accept a minimal driver interface (`PgPoolLike` with `connect()` / `query()` / transactional client) that works with:

- **Cloudflare Hyperdrive** (`postgres.js` / `pg` over Hyperdrive binding),
- **HTTP/WebSocket serverless Postgres drivers** (`@neondatabase/serverless`, Supabase/PostgREST),
- **Direct TCP pools** (`pg`, `Bun.sql`) in `@syncbase/node` self-hosted deployments.

### 7.5 Mode B (External Postgres writers via logical replication)

When `mode: "external"` is enabled for a set of tables:

1. A long-running ingestor (deployed alongside `@syncbase/node`, Fly, or CF Containers) subscribes to a PostgreSQL logical replication publication (`pgoutput` protocol).
2. Syncbase’s own Mode A transactions emit a marker via `pg_logical_emit_message(true, 'syncbase', tx_tag)` (or set a replication origin) so the CDC ingestor skips Syncbase-originated changes with zero echo loops.
3. External `INSERT` / `UPDATE` / `DELETE` records are translated in WAL LSN commit order into `CommittedEvent`s (`put` / `patch` / `delete`), assigned the next `seq` in `sb_wal`, and pushed to `WorkspaceFanout` DOs via `/broadcast`.
4. External `UPDATE`s do not carry per-field `fieldSeqs`, so the CDC translator stamps every changed column with the commit’s `seq` (row-level / changed-column LWW).

---

## 8. DynamoDB Backend Design (`@syncbase/dynamodb`)

### 8.1 Table & GSI key design

DynamoDB has no arbitrary joins or GIN array-intersection indexes, so the key layout must directly serve Syncbase’s four access patterns (`get(model, id)`, `readBootstrap`, `readPartial`, `readDelta`):

| Item Type | `PK` | `SK` | Purpose |
| --- | --- | --- | --- |
| **Partition metadata** | `WS#<ws>#P#<part>` | `META` | `headSeq`, `minRetainedSeq`, `schemaVersion` |
| **Model row** | `WS#<ws>#P#<part>` | `ROW#<model>#<id>` | Native attributes + `_sb_meta` Map + `_sync_groups` String Set |
| **WAL event** | `WS#<ws>#P#<part>#WAL` | `SEQ#<20-digit-seq>` | Ordered delta tail; DynamoDB **TTL** handles automatic pruning |
| **Dedup entry** | `WS#<ws>#P#<part>#DEDUP` | `EV#<clientEventId>` | Idempotency guard; DynamoDB **TTL** handles cleanup |
| **Secondary index entry** (optional) | `WS#<ws>#P#<part>` | `IDX#<model>#<idx>#<val>#<id>` | Or projected via an overloaded GSI (`GSI1PK` / `GSI1SK`) |

#### Secondary indexes (`readPartial`)
- **Single indexed field per model:** Project `GSI1PK = WS#<ws>#M#<model>#IDX#<field>#<val>`, `GSI1SK = ID#<id>` directly on the row item (1 GSI handles all models with one indexed field).
- **Multiple indexed fields / composite indexes:** Write lightweight inverted-index pointer items (`PK = WS#<ws>#M#<model>#IDX#<idx>#<val>`, `SK = ID#<id>`, pointing to the row key) atomically in the same `TransactWriteItems` call, or allocate up to 20 GSIs via `@syncbase/schema` DDL output. Pointer items avoid DynamoDB’s 20-GSI ceiling and stay strongly consistent with the base write.

#### Sync-group authorization (`readBootstrap`)
DynamoDB cannot index `array && array` intersections natively. Two clean options depending on workspace size:

1. **Partition-aligned sync groups (recommended):** Pair `DynamoDbBackend` with `syncGroupPartitionResolver` so `part === primarySyncGroup` (e.g. `team:eng`). Then `readBootstrap(["team:eng", "team:design"])` simply runs `Query(PK = WS#<ws>#P#team:eng, SK begins_with "ROW#")` + `Query(PK = WS#<ws>#P#team:design, SK begins_with "ROW#")` in parallel—zero wasted reads and natural alignment with DynamoDB’s ~1,000 WCU/s per partition key limit.
2. **Multi-group rows:** For rows shared across multiple sync groups, either write lightweight sync-group membership pointer items (`PK = WS#<ws>#SG#<group>`, `SK = ROW#<model>#<id>`) or query the workspace partition and apply `FilterExpression` on `_sync_groups`.

### 8.2 Commit path & constraints

- **Atomic commit (`TransactWriteItems`):**
  1. `BatchGetItem` for `META`, target rows, and incoming `DEDUP#<id>` items (`ConsistentRead: true`).
  2. Run the shared `commit-pipeline` in memory.
  3. Execute `TransactWriteItems`:
     - Update `META` with `ConditionExpression: headSeq = :expectedHeadSeq` (optimistic concurrency lock guaranteeing gap-free `seq`!).
     - Put/Update mutated rows, `WAL#<seq>` items, and `DEDUP#<id>` items (`attribute_not_exists(PK)`).
  4. On `TransactionCanceledException` (concurrent writer bumped `META.headSeq`), retry with bounded jittered backoff (or front the partition with a single-writer Sequencer DO to eliminate contention completely!).
  5. Push `FanoutTarget.broadcastDelta(batch, subHashes, evictions)`.

- **Hard DynamoDB limits to handle explicitly:**
  - **100 items / 4 MB per `TransactWriteItems`:** Cap `DynamoDbBackend` sub-batch size (accounting for 1 `META` + 1 `ROW` + 1 `WAL` + 1 `DEDUP` + *k* index pointer items per mutation → chunk `commitMultiUserBatch` into transactions of ~15–25 mutations each).
  - **400 KB max item size:** Reject oversized mutations before write (already enforced by `maxMutationBytes`, default lowered to ~300 KB for DynamoDB) and run `crdtCompactors` eagerly on CRDT updates—or route heavy `@crdtField` models to `R2SegmentBackend` via hybrid routing.
  - **Eventual consistency on GSIs:** If using GSIs instead of base-table pointer items, `/sync/partial` merges Fan-out’s warm hot-row mirror on top of GSI query results so freshly committed writes are immediately visible.
  - **Native Cloudflare Workers compatibility:** DynamoDB uses plain HTTPS + SigV4 (`aws4fetch` or AWS SDK v3 fetch handler), requiring zero TCP proxies or connection pools from Workers or DOs.

### 8.3 Mode B (External DynamoDB writers via DynamoDB Streams)

When external services write directly to DynamoDB tables:

1. Enable **DynamoDB Streams (`NEW_AND_OLD_IMAGES`)** on the table.
2. Syncbase’s Mode A writes stamp `_sb_origin = "syncbase:<seq>"` on items; the Stream consumer ignores records whose `_sb_origin` matches an already-sequenced Syncbase commit.
3. External `INSERT` / `MODIFY` / `REMOVE` stream records are processed by an AWS Lambda (or worker) that assigns monotonic partition `seq`s, writes `WAL#<seq>`, and POSTs `/broadcast` to `WorkspaceFanout` DOs.
4. Note: DynamoDB Streams guarantee ordering *per partition/item key*, not globally across shards. The ingestor assigns partition `seq` on receipt, and clients reconcile concurrent changes via per-field LWW / CRDT rules.

---

## 9. Schema Authoring & Migrations (`@syncbase/schema`)

Extend `@syncbase/schema`’s `SchemaIR` model metadata with an optional `storage` block:

```ts
export interface ModelStorageConfig {
  /** Backend ID registered in `BackendRouter` (e.g. "r2", "pg", "ddb"). Defaults to workspace default. */
  backend?: string;
  /** Physical table / collection name override (defaults to `sb_<snake_case_model>`). */
  tableName?: string;
  /** "managed" (Mode A, default) or "external" (Mode B CDC). */
  mode?: "managed" | "external";
}
```

Add two new emitters to `@syncbase/schema`:

1. **`emitPostgresDdl(ir)` & `emitPostgresMigrationSql(fromIr, toIr)`:** Generates `CREATE TABLE`, GIN `_sync_groups` index, secondary B-tree indexes, and expand/contract `ALTER TABLE` statements (`ADD COLUMN`, `CREATE INDEX CONCURRENTLY`), keeping `sb_partition_meta.schema_version` aligned with `MigrationRegistry`.
2. **`emitDynamoDbSchema(ir)`:** Generates CloudFormation / Terraform / AWS SDK `CreateTableInput` JSON including required GSIs and TTL attributes for `sb_wal` and `sb_dedup`.

Existing `MigrationRegistry` on-read transforms continue working identically during rolling upgrades for rows whose `_sb_meta.schemaVersion < serverSchemaVersion`, and `syncbase migrate` in `@syncbase/cli` can run backfill passes across any `SyncBackend`.

---

## 10. Verification Strategy

Every `SyncBackend` must pass a shared **Backend Conformance Suite** (`packages/cf/test/backend-conformance.ts`) parameterized by backend factory, verifying:

1. **Row & tombstone semantics:** Per-field LWW merge, put-only resurrection (`recreatedSeq`), associative `syncGroupsSeq`, and CRDT update accumulation + compaction.
2. **Protocol correctness:** `prevSeq` gap detection, `rebootstrapRequired` after WAL trim, idempotent retry deduplication (including `coalescedClientEventIds`), and `RowEviction` notifications when a row’s `syncGroups` shrink.
3. **Authorization & commands:** Default sync-group auth, `beforeWrite` hooks, semantic command expansion, atomic multi-row `batch` ops, and rejection of cross-backend `batch` ops.
4. **Concurrency & crash recovery:** Concurrent multi-user commits produce strictly contiguous `seq` with zero lost updates or phantom gaps in `readDelta`.
5. **Hybrid & migration parity:** Mixed `R2SegmentBackend` + `PostgresBackend` (or `DynamoDbBackend`) workspace with `SyncedStore` + `WasmLocalEngine` tracking `partitionSeqs`, plus `moveRowPartition` from busy backend → quiet backend preserving `ensureSeqFloor` Lamport ordering.

For `PostgresBackend`, tests run against an embedded/local Postgres (or PGlite for fast unit CI + real Postgres integration tests). For `DynamoDbBackend`, tests run against an in-memory DynamoDB mock implementing `TransactWriteItems` / `ConditionExpression` semantics plus DynamoDB Local in integration CI.

---

## 11. Implementation Plan

| Phase | Scope | Deliverables |
| --- | --- | --- |
| **Phase 1** | Backend seam & shared pipeline | Extract `commit-pipeline.ts`; define `SyncBackend` + `R2SegmentBackend` + `BackendRouter` in `@syncbase/cf`; update `createSyncbaseWorker`; add reusable backend conformance test suite. |
| **Phase 2** | `@syncbase/postgres` (Mode A) | `PostgresBackend` (`PgPoolLike`, advisory-locked `commitMultiUserBatch`, GIN/B-tree reads, `sb_wal`/`sb_dedup` pruning), `emitPostgresDdl` in `@syncbase/schema`, conformance tests passing. |
| **Phase 3** | `@syncbase/dynamodb` (Mode A) | `DynamoDbBackend` (base table + inverted index / GSI + `TransactWriteItems` + TTL WAL/dedup), `emitDynamoDbSchema` in `@syncbase/schema`, conformance tests passing. |
| **Phase 4** | Hybrid docs & Mode B CDC | Reference hybrid worker example (`User`/`Org` on Postgres + `Doc` CRDT on R2), optional `pgoutput` logical replication ingestor and DynamoDB Streams ingestor with loop suppression. |

---

## 12. Open Questions

1. **Native columns vs. JSONB-only in Postgres Mode A:** Generating typed SQL columns gives first-class SQL/BI ergonomics, while storing fields inside a single JSONB document simplifies schema evolution (`ALTER TABLE` not needed for non-indexed fields). Should `@syncbase/postgres` default to typed columns for all fields, or typed columns for indexed fields + JSONB for unindexed fields?
2. **DynamoDB sequencing under heavy single-partition contention:** Should `DynamoDbBackend` default to optimistic `TransactWriteItems` retries directly from Workers/Fan-out, or route writes through a lightweight stateless-storage Sequencer DO per partition to avoid `TransactionCanceledException` retries under bursty loads?
3. **Cross-backend foreign-key / relation consistency:** In hybrid mode, a `@belongsTo` relation can point from an R2 model (e.g. `Document`) to a Postgres model (e.g. `User`). Clients hydrate both transparently via `SyncedStore`, but server-side `beforeWrite` hooks checking cross-backend existence will incur an extra lookup—worth documenting as an explicit contract.
