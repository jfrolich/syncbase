# RFC 0005 Implementation Specification: Scoped Sync Sources, `QuerySpec.distinctBy`, and Async Org-Wide Search

- **Status:** Revised after independent review ([T-01a28403-d396-7200-85c4-5a18e131ce2c](https://ampcode.com/threads/T-01a28403-d396-7200-85c4-5a18e131ce2c), against `origin/main` `51f35ef`)
- **Companion RFC:** [RFC 0005: On-Demand Scoped Sync Sources and Async Org-Wide Search](./0005-scoped-sync-sources.md)
- **Baseline (`origin/main` `51f35ef`):**
  - All local and server queries execute through **one** Rust engine (`crates/syncbase-core/src/query/index_exec/`, compiled to `syncbase-wasm`). No JS query engine (`MemoryLocalEngine`) exists.
  - Browser clients run through `SharedSyncbaseHost` + `HostSync` + `OpfsWorkerHost` (`HOST_PROTOCOL = 1`, string tab IDs) with `HostCache` on the main thread.
  - Server runtime (`@syncbase/runtime`, re-exported by `@syncbase/cf`) uses `RustEngine`, `planCommit`, `WorkspaceSequencer`, `WorkspaceFanout`, `EdgeSegmentReader`, `PartitionedEdgeSegmentReader`, and `runEdgeQuery`.
- **Hosting Scope:** Full host parity across **Cloudflare Durable Objects + R2** AND **multi-node `@syncbase/node` clusters** (`packages/node/src/cluster.ts` + S3/disk, RFC 0002), plus single-process/in-process dev and test hosts.

---

## 1. Source Identity, Namespaces, and Foundational Contracts

### 1.1 Disjoint Namespaces (Zero Collision With Workspace Partitions)

Static workspace partitions already use colon-delimited IDs such as `team:eng` and `project:alpha` (`syncGroupPartitionResolver`). Scopes must **never** share a storage prefix or cursor map with workspace partitions:

- **Public scope key:** `${kind}:${id}` (e.g. `session:sess_01JXYZ`), validated by `parseScopeKey(scopeKey)`:
  - `kind` matches `/^[a-z][a-z0-9_-]{0,31}$/`.
  - `id` is 1–256 chars with no control chars (`\x00`–`\x1f`), `/`, or `\`.
  - Scope IDs are **immutable, never-reused** unique identifiers (ULID/UUID). Reusing a deleted scope ID is forbidden.
- **Physical object-store prefix:** Add `scopeStoragePrefix(workspaceId, scopeKey, keyPrefixMode)` in `packages/runtime/src/object-store.ts`:
  ```
  plain:  workspaces/${workspaceId}/scopes/${encodeURIComponent(kind)}/${encodeURIComponent(id)}
  hashed: ${hex(fnv1a32(workspaceId) & 0xff)}/workspaces/${workspaceId}/scopes/${encodeURIComponent(kind)}/${encodeURIComponent(id)}
  ```
  `keyPrefixMode: "hashed"` keeps hashing `workspaceId` only (unchanged). `partitions/` remains exclusively for static workspace partitions and query-only search partitions (`_search`, `_search-0`, ...).
- **Durable deletion tombstone prefix (outside the swept scope prefix):**
  ```
  scopeTombstoneKey(workspaceId, scopeKey, keyPrefixMode):
    <wsPrefix>/scope-tombstones/${encodeURIComponent(scopeKey)}.json
  ```
  Survives `sweepDeletedScopePrefix` on both Cloudflare R2 and multi-node S3/disk so late requests to a deleted scope forever return `410` / `"scope_deleted"`.
- **Cursor separation:** `OpfsWorkerHost` persists **three disjoint cursor fields** in its OPFS manifest:
  - `workspaceCursor: number` — unpartitioned workspace upstream cursor (never inferred from `engine.headSeq()`!).
  - `partitionSeqs: PartitionCursorMap` — static workspace partitions only; **only** these are sent over the workspace transport.
  - `scopeSeqs: Record<string, number>` — cached scoped sync sources only; **never** sent to workspace `/sync/delta` or `/sync/ws`.
- **Event tagging:** `CommittedEvent` and `ServerBatch` from a `ScopedSyncRoom` carry `partitionId: "$scope:" + scopeKey` (internal wire discriminator), keeping them disjoint from static workspace `partitionId`s.

### 1.2 Globally Unique Row and Projection IDs (Plain ULID/UUIDs)

Because all workspace and scoped rows live in one local Rust engine keyed by `RowKey(model, id)`, scoped row IDs must be **globally unique** across scopes (e.g. standard ULID/UUID from `generateId()`, never hardcoded colliding values like `"1"` across two sessions).

- **Rule:** Keep plain ULID/UUID IDs (`SyncedStore.create()` continues using `generateId()` with no forced scope prefix). Projected search docs likewise use plain unique IDs (e.g. the message/turn ULID, or a fresh ULID per chunk).
- **One parent per scope kind:** Schema validation rejects defining two scoped models with the same `scope.kind` pointing at different `scope.parent` models.

### 1.3 Authoritative Scope ACL & Revision

Empty `syncGroups` in existing Syncbase code means **public** (visible to all users). To prevent silent public leaks, scoped rooms require an explicit ACL object:

```ts
export interface ScopeAcl {
  /** Monotonic revision (from parent Session row's updatedSeq or explicit counter). */
  aclSeq: number;
  /** Authorized syncGroups. Empty with `public !== true` means deny-all. */
  syncGroups: string[];
  /** Must be explicitly `true` for a workspace-public scope. */
  public?: boolean;
}
```

Authorization helper `scopeAclAllows(acl: ScopeAcl, userGroups: readonly string[]): boolean`:
- If `acl.public === true` → `true`.
- Else if `acl.syncGroups.length === 0` → `false` (deny-all).
- Else → `userGroups.some(g => acl.syncGroups.includes(g))`.

### 1.4 Cross-Cutting Constraints

- **Critical-path test budget (`AGENTS.md`):** `bun run test`, `bun run test:rust`, and `bun run typecheck` must each finish in `< 10s`. Put randomized differential/chaos/proptest suites in `*.fuzz.ts` and `#[ignore = "..."]`.
- **Docs sync (`AGENTS.md`):** Update `website/content/docs.md` and `website/content/architecture.md` alongside public API, route, and `QuerySpec` changes.

---

## 2. Phase 1: Source Identity, Schema, Commit Policy, `ScopedSyncRoom`, Worker Routes, Cold Reads, and `deleteScope`

### 2.1 Schema Metadata, Defaults, and Conversion Paths

**Files:**
- `packages/client/src/types.ts`
- `packages/client/src/decorators.ts`
- `packages/client/src/schema.ts`
- `packages/schema/src/schema.ts`
- `packages/schema/src/ts-parser.ts`
- `packages/schema/src/lockfile.ts`
- `packages/schema/src/codegen.ts`

**Types (`packages/client/src/types.ts`):**
```ts
export interface ModelScopeSchema {
  kind: string;       // /^[a-z][a-z0-9_-]{0,31}$/
  parent: string;     // workspace-tier parent model name
  foreignKey: string; // indexed string field holding parent row ID
}

export type ModelSyncMode = "sync" | "query-only";

export interface ModelSchema {
  name: string;
  loadStrategy: LoadStrategy;
  fields: FieldSchema[];
  indexes: IndexSchema[];
  allowedSyncGroupPrefixes: string[];
  scope?: ModelScopeSchema;
  syncMode?: ModelSyncMode;
}
```

**Normalization at construction time (NOT only inside `buildSchemaDescriptor`):**
- In `@model(options)` (`packages/client/src/decorators.ts`) AND `m.model(...)` (`packages/schema/src/schema.ts`):
  - If `options.scope` is set and `options.loadStrategy` is omitted, default `loadStrategy` to `"partial"`. If `options.loadStrategy === "instant"`, throw immediately.
  - If `options.syncMode === "query-only"` and `options.loadStrategy` is omitted, default `loadStrategy` to `"explicit"`. If `options.loadStrategy === "instant"`, throw immediately.
  - If both `options.scope` and `options.syncMode === "query-only"` are set, throw immediately.
- In `buildSchemaDescriptor` AND `compileSchemaToIR`:
  - Validate `scope.kind` regex.
  - Validate `scope.parent` exists and is workspace-tier (`!parent.scope && parent.syncMode !== "query-only"`).
  - Validate every model sharing `scope.kind` names the exact same `scope.parent`.
  - Validate `scope.foreignKey` exists on the model with `fieldType === "string"` and `indexed === true`.
- Preserve `scope` and `syncMode` through **all** conversion paths:
  - `extractSchemaIRFromModels` & `compileSchemaToIR` (`packages/schema/src/schema.ts`)
  - `schemaDescriptorOfIR` & schema hashing (`packages/client/src/schema.ts`)
  - `ts-parser.ts` and `codegen.ts`
  - `diffSchemaIR` (`packages/schema/src/schema.ts`): adding, removing, or modifying `scope` or `syncMode` on an existing model is classified as a **breaking change** (which `lockfile.ts` inherits automatically).

---

### 2.2 Scope-Aware Commit Policy (`packages/runtime/src/commit-pipeline.ts`)

Extend `CommitPipelineContext`:
```ts
export interface CommitPipelineContext {
  // ...existing fields...
  /** `"row"` (default workspace policy) or `"scope"` (`ScopedSyncRoom` policy). */
  authMode?: "row" | "scope";
  /** Present when `authMode === "scope"`: canonical `"<kind>:<id>"`. */
  scopeKey?: string;
  /** Present when `authMode === "scope"`: live authoritative ACL of the room. */
  scopeAcl?: ScopeAcl;
  /** Internal trusted write path (used only by `_search` projector ingestor). */
  allowQueryOnlyWrites?: boolean;
}
```

**Enforcement in `planCommit`:**
1. **Query-only guard:** Any op (or inner op of `batch` / expanded command) targeting a model with `syncMode === "query-only"` is rejected unless `ctx.allowQueryOnlyWrites === true`.
2. **Workspace sequencer (`authMode !== "scope"`):** Any op (or inner op) targeting a model with `scope !== undefined` is rejected with `"forbidden: scoped model must be written to its scope room"`.
3. **Scoped room (`authMode === "scope"`):**
   - **Caller authorization (once per op against current room ACL):** Check `scopeAclAllows(ctx.scopeAcl!, entry.syncGroups)`. If false, reject with `"forbidden: caller does not have access to scope"`. Do **not** run stale per-row historical `syncGroups` checks against `currentRow.syncGroups`, and do **not** require `entry.syncGroups` to be a superset of `ctx.scopeAcl.syncGroups`.
   - **Final primitive normalization (after migration, `beforeWrite`, command expansion, and `batch` expansion):** Validate EVERY final primitive op (`put`, `patch`, `delete`, `crdtUpdate`, `crdtCheckpoint`):
     - `modelSchema.scope?.kind === parsed.kind`; else reject.
     - For `put`: `op.fields[foreignKey] === parsed.id`; else reject.
     - For `patch`: if `foreignKey` is in `op.fields` and `!== parsed.id`, reject (`"scope foreign key is immutable"`).
     - **Strip caller-controlled `syncGroups` and stamp authoritative groups** onto EVERY final primitive op (all of `put`, `patch`, `delete`, `crdtUpdate`, `crdtCheckpoint`, and every inner op of `batch`): `ctx.scopeAcl.public ? [] : [...ctx.scopeAcl.syncGroups]`. This prevents caller-supplied or stale `SyncedStore` groups from leaking into `apply_primitive_op` (`crates/syncbase-core/src/mutation.rs`).

---

### 2.3 `ScopedSyncRoom` (`packages/runtime/src/scoped-room.ts`)

Single-owner controller composing one `WorkspaceSequencer` + one in-process `WorkspaceFanout` (running inside one Cloudflare Hibernatable WebSocket DO, OR activated on the owning replica of a `@syncbase/node` cluster via `NodeLeaseCoordinator`).

**Host-neutral durable room state (`ScopeStateStore`):**
Two thin adapters implement `ScopeStateStore` so both Cloudflare DOs and multi-node `@syncbase/node` clusters survive crashes and owner takeovers cleanly:
- **`DoSqliteScopeStateStore`** (Cloudflare DOs & single-node SQLite): persists `sb_scope_meta` and `sb_proj_dirty` in DO SQLite alongside `sb_wal` / `sb_dedup` / `sb_manifest`.
- **`ObjectScopeStateStore`** (multi-node `@syncbase/node`, RFC 0002): persists active metadata at `<scopePrefix>/scope-meta.json` (fenced by owner `epoch`, swapped via `If-Match`) and requires `deltaPacks: true` when `searchProjection` is enabled so crash/failover recovery replays contiguous committed events `(projectedSeq, durableSeq]` — including every delete event — directly from `packs/` + the recovered epoch/follower WAL without extra per-commit object-store writes.
- **On BOTH hosts:** `destroyScope()` writes an immutable deletion marker at `scopeTombstoneKey(workspaceId, scopeKey, keyPrefixMode)` (`<wsPrefix>/scope-tombstones/<encodedScopeKey>.json`, `onlyIf: { absent: true }`) **outside** `<scopePrefix>/`, so after `sweepDeletedScopePrefix` deletes `<scopePrefix>/*`, late requests on any node or restarted DO forever see `"scope_deleted"` (`410`).

`sb_scope_meta` / `scope-meta.json` fields:
- `state`: `"active" | "deleting" | "deleted"`
- `epoch`: owner epoch (multi-node fencing)
- `finalSeq`: integer (set when entering `"deleting"`)
- `acl`: `ScopeAcl` (`{ aclSeq, syncGroups, public? }`)
- `projectedSeq`: highest `durableSeq` durably acknowledged by `SearchProjectionSink`
- `searchDeleteAcked`: boolean
- `sweepAfterMs`: number | null
- `sweepComplete`: boolean

SQLite schema on DOs (`DoSqliteScopeStateStore`):
```sql
CREATE TABLE IF NOT EXISTS sb_scope_meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sb_proj_dirty (
  model TEXT NOT NULL,
  id TEXT NOT NULL,
  last_seq INTEGER NOT NULL,
  deleted INTEGER NOT NULL,
  PRIMARY KEY (model, id)
);
```

**Key fixes on `WorkspaceSequencer` & `WorkspaceFanout` needed by `ScopedSyncRoom`:**
1. **Capture covered sequence under the commit lock (`packages/runtime/src/sequencer.ts`):**
   - In `commitMultiUserBatch`, capture `const committedHeadSeq = this._manifest.headSeq` **before** releasing the commit lock (before awaiting inline `flushL0ToR2`), and build both the returned `ServerBatch` and the `broadcastDelta` batch using `committedHeadSeq` — never reading mutable `this._manifest.headSeq` after releasing the lock.
   - Serialize fan-out `broadcastDelta` dispatches in commit order so broadcasts never overtake one another.
   - Expose `hasDirtyOrFlushingRows(): boolean` (checks `this._dirtyKeys.size > 0 || this._flushingKeys !== null`).
   - Accept optional `storagePrefix?: string` (so `ScopedSyncRoom` passes `scopeStoragePrefix(...)` directly instead of `partitions/`), optional `onCommittedInSqlTx?: (sql, events) => void` (so `ScopedSyncRoom` upserts `sb_proj_dirty` atomically in the **same** SQLite transaction as `sb_wal`!), and optional `isFenced?: () => boolean` (checked inside `withManifestLock` before `swapRoot` so a deleting room never publishes a late segment!).
   - Disable speculative relay (`durableSeq`) on `ScopedSyncRoom`.
2. **Scoped `WorkspaceFanout` support (`packages/runtime/src/fanout.ts`):**
   - Add `readOnly?: boolean` and `scopeAuthorized?: boolean` on `SocketAttachment`.
   - When `att.readOnly === true`, `type: "mutate"` returns a **cursor-neutral** rejection frame (`headSeq: 0`, no `partitionSeqs`, `rejected: [...]`) — never advertising an uncovered `headSeq`.
   - When `att.scopeAuthorized === true`, `broadcastDelta` delivers all committed events of the room to that socket without per-row historical `syncGroups` filtering, stamping current `scopeAcl` groups onto `ev.syncGroups` and `ev.op` (and inner `batch` ops).
   - Add `kickAllSockets(closeCode: number, reason: string, frame?: unknown)` and `kickUnauthorizedSockets(acl: ScopeAcl)` sending `{ type: "scope_revoked", scopeKey, reason }` (JSON or `SBW1`) followed by `ws.close(closeCode, reason)`.
3. **Explicit `ScopeReadTarget` contract (`packages/runtime/src/scoped-room.ts`):**
   - Instead of adding ad-hoc `trusted` flags to `SequencerWorkerClient`, `ScopedRoomClient` exposes dedicated scope-boundary read methods:
     - `readScopeHotRows(model?: string): Promise<Array<{ key: RowKey; row: RowState }>>`
     - `readScopeDelta(afterSeq: number, options?: { limit?: number }): Promise<ScopeDeltaBatch>`
     - `readScopeTail(model: string): Promise<TailSnapshot>`
   - **Covered-cursor rule on limited deltas (`readScopeDelta` and `readDelta` / pack catch-up):** When `limit` truncates the returned events (`hasMore === true`), `headSeq` / `partitionSeqs` in the response MUST be the `seq` of the **last returned event** (or `afterSeq` if 0 events fit), **never** the source's full tip! Only when `hasMore === false` does the cursor advance to the full `visibleHead`. Same rule applies in `readDeltaFromPacksAt` (`packages/runtime/src/compactor.ts`).
4. **Authoritative ACL updates (`updateScopeAcl(nextAcl: ScopeAcl)`):**
   - Ignore if `nextAcl.aclSeq <= currentAcl.aclSeq` or `state !== "active"`.
   - Persist `nextAcl` into `sb_scope_meta` (`acl_json`).
   - Kick every connected socket failing `scopeAclAllows(nextAcl, att.syncGroups)` with `{ type: "scope_revoked", scopeKey, reason: "access_revoked" }` and WS close `4403`.
5. **Durable Teardown Barrier (`destroyScope()`):**
   - Gate **every** entry point (WS upgrade, WS message, `submitMutations`, `commitBatch`, `commitMultiUserBatch`, consolidation, compaction, projection drain) on `state === "active"`.
   - Step 1 (under `sequencer.lockCommits()`): if `state === "active"`, persist `state = "deleting"`, `final_seq = headSeq` in `sb_scope_meta`.
   - Step 2: Stop admission, kick all sockets with `{ type: "scope_revoked", scopeKey, reason: "scope_deleted" }` and WS close `4410`, dispose coalescers/timers.
   - Step 3: Drain & fence background publishers (`await sequencer.waitForBackgroundWork()`). Because `isFenced` returns `true` for `state !== "active"`, any racing `flushSnapshotToR2` or compaction aborts before `swapRoot`.
   - Step 4: Write immutable `scopeTombstoneKey(workspaceId, scopeKey, keyPrefixMode)` to `objectStore` (`onlyIf: { absent: true }`), then clear `sb_wal`, `sb_dedup`, `sb_proj_dirty` (retaining `sb_scope_meta` and the external tombstone so late requests on any DO or cluster node forever return `410` / `"scope_deleted"`).
   - Step 5: Persist `state = "deleted"`, return `{ closedSockets, finalSeq }`.
   - Note: `deleteScope()` orchestrates `destroyScope()` → durable `searchSink.emit(scopeDelete)` (persisting `searchDeleteAcked = true`) → deferred object-store prefix sweep via `sweepDeletedScopePrefix` after `gracePeriodMs` (default 15 min, or immediate when `0`), resuming unfinished steps on DO alarm/wake or node activation if interrupted by a crash!

6. **Scalar Token-Stream Coalescing (`StreamPatchCoalescer` — Phase 1 server, Phase 3 client):**
   Optional `streamCoalescing` on `ScopedSyncRoomOptions`:
   ```ts
   export interface StreamCoalescingOptions {
     /** Scalar string fields eligible for streaming patch coalescing, e.g. `["Message.content", "Message.reasoning"]`. */
     fields: string[];
     /** Coalesce window before committing one merged patch to WAL (default: 250 ms). */
     flushIntervalMs?: number;
     /** Flush immediately once this many raw patches accumulate for one bucket (default: 50). */
     maxBufferedPatches?: number;
   }

   export interface StreamRelayFrame {
     scopeKey: string;
     model: string;
     id: string;
     /** Full latest scalar string value per field (idempotent LWW snapshot, never an order-sensitive diff). */
     fields: Record<string, string>;
     /** Monotonic per-room relay counter so clients ignore stale frames. */
     relaySeq: number;
     /** Room's confirmed durable headSeq when emitted; clients clear overlay once confirmed seq > baseSeq touches the field. */
     baseSeq: number;
     userId: string;
     clientId: string;
     timestampMs: number;
   }
   ```
   **Strict ordering, barrier, and acknowledgement rules:**
   - **Eligibility:** A `PendingMutation` is eligible iff `op.op === "patch"`, every key in `op.fields` is configured in `streamCoalescing.fields` with a `string` value, and `op.syncGroups` is unset.
   - **Per-user bucket key:** Bucketed by `(model, id, userId)` so `beforeWrite` attribution and rejection ownership are always exact.
   - **FIFO Barrier on non-coalesced ops:** Whenever ANY non-coalesced op (`put`, `delete`, non-streaming `patch` such as `status: "done"`, `command`, `batch`) arrives for `(model, id)`, **synchronously flush every open stream bucket for `(model, id)` into `WorkspaceFanout`'s FIFO write queue BEFORE enqueueing the non-coalesced op**. This guarantees the final streamed text commits at a strictly lower `seq` than `status: "done"` or `delete`.
   - **0 ms ephemeral relay:** On enqueue, broadcast `{ type: "streamRelay", frame }` (JSON or `SBW1`) immediately to all authorized peer sockets in the room (and across `FanoutBus` on multi-node `@syncbase/node` clusters).
   - **Durable coalesced commit & ack:** On `flushIntervalMs`, `maxBufferedPatches`, barrier, explicit `room.flushStreamBuffers()`, or writer `onWebSocketClose`, commit ONE `patch` carrying the latest field values and `coalescedClientEventIds` containing every raw `clientEventId` in the bucket (reusing `planCommit`'s existing coalesced-ID acknowledgement and dedup path!). Rejections deliver a cursor-neutral rejection frame (`headSeq: 0`, no `partitionSeqs`) to each owner socket.
   - **Teardown:** `destroyScope()` disposes stream timers without committing.

### 2.4 Multi-Node `@syncbase/node` Cluster Support (`packages/node/src/cluster.ts`)

`NodeLeaseCoordinator` already keys ownership by storage prefix (`<prefix>/own.json`). Extending `createClusterSyncbaseServer` (`packages/node/src/cluster.ts`) for scoped sync sources and query-only search partitions requires four focused changes:

1. **Prefix-based owner routing (`routeOwnerKey`):**
   - Workspace routes (`/sync/{ws,bootstrap,delta,mutate,partial,...}`): `workspaceStoragePrefix(auth.workspaceId, undefined, keyPrefixMode)`.
   - Scope routes (`/sync/scopes/:scopeKey/{ws,bootstrap,delta,mutate,partial,query,...}`): `scopeStoragePrefix(auth.workspaceId, scopeKey, keyPrefixMode)`. Each active scope acquires its own `<scopePrefix>/own.json` lease, rendezvous-hashes independently across cluster replicas, and releases cleanly on idle timeout (`peekOwnership === "unowned"` enables zero-wakeup cold reads on multi-node just like `cold: true` on Cloudflare!).
   - Query-only search partition writes (projection ingestion) & tail reads: routed to `workspaceStoragePrefix(auth.workspaceId, searchPartitionId, keyPrefixMode)`.
2. **Scoped WebSockets (`ClusterWsData`):**
   - Upgrade `/sync/scopes/:scopeKey/ws` after `authorizeScope` with `ClusterWsData` carrying `scopeKey`, `ownerKey`, `scopeAcl`, and `readOnly`.
   - When the local node owns `ownerKey`, attach directly to the in-process `ScopedSyncRoom`; when a remote node owns `ownerKey`, forward mutations via existing cluster RPC and receive broadcasts + `streamRelay` frames over the existing `FanoutBus`.
3. **Host-neutral `ObjectScopeStateStore`:**
   - Activated `ScopedSyncRoom` instances on multi-node use `ObjectScopeStateStore` (`<scopePrefix>/scope-meta.json` fenced by owner `epoch` + `scopeTombstoneKey` outside `<scopePrefix>/`) with `deltaPacks: true` for crash-safe projection recovery.
4. **Cluster config additions:**
   - Expose `authorizeScope`, `searchProjection`, `streamCoalescing`, and `resolveQueryOnlyPartitions` on `ClusterSyncbaseServerOptions` (mirroring `SyncbaseWorkerConfig`).

---

### 2.5 Edge Worker Scope Routing & Cold Reads (`packages/runtime/src/worker.ts`)

**`ScopeAuthorization`:**
```ts
export interface ScopeAuthorization {
  allowed: boolean;
  /** Mandatory when `allowed === true`: current authoritative ACL & revision from parent row. */
  acl?: ScopeAcl;
  readOnly?: boolean;
  /**
   * Optional R2-only bypass for archived/idle scopes whose hot WAL is known flushed.
   * `/bootstrap`, `/partial`, and `/query` read strictly from R2 + Edge Cache without
   * waking the `ScopedSyncRoom` DO. `/ws` and `/mutate` still wake the DO.
   * Caller's `authorizeScope` MUST still check that the parent row is not deleted!
   */
  cold?: boolean;
}
```

**Routes matched:** `/^\/sync\/scopes\/([^/]+)\/(ws|bootstrap|delta|mutate|partial|partial-batch|query|aggregate|explain)$/`:
1. `scopeKey = decodeURIComponent(match[1])`; validate `parseScopeKey(scopeKey)` → else HTTP `400`.
2. Verify `config.authorizeScope` and `config.getScopeRoom` exist → else HTTP `404`.
3. Check `minClientSchemaVersion` → HTTP `426`.
4. `scopeAuth = await config.authorizeScope(auth, scopeKey, env)`:
   - If `!scopeAuth.allowed` → HTTP `403`.
   - If `!scopeAuth.acl` → HTTP `500` (misconfigured auth hook; never silently default to public `[]`).
   - Re-verify `scopeAclAllows(scopeAuth.acl, auth.syncGroups)` → if false, HTTP `403`.
5. Dispatch:
   - **`/ws`:** upgrade into `ScopedSyncRoom` passing `{ auth, scopeAuth.acl, readOnly: scopeAuth.readOnly }`. Room rejects with HTTP `410` if `state !== "active"`.
   - **`/bootstrap` (GET):**
     - If `scopeAuth.cold === true`: `hotRows = []` (zero DO calls!).
     - Else: check `room.isDeleted()` → HTTP `410`; fetch `hotRows = await room.readScopeHotRows()`.
     - Read R2 segments at `scopeStoragePrefix(auth.workspaceId, scopeKey, keyPrefixMode)` using a dedicated `readScopeBootstrap` helper on `EdgeSegmentReader` (no per-row sync-group skipping or filtering!), compute **`headSeq = Math.max(manifest?.headSeq ?? 0, ...hotRows.map(r => r.row.updatedSeq))`** (fixing the manifest-only head bug!), and stamp every returned row's `syncGroups` to `scopeAuth.acl.public ? [] : [...scopeAuth.acl.syncGroups]`.
     - Return `{ rows, headSeq, partitionSeqs: { ["$scope:" + scopeKey]: headSeq } }`.
   - **`/delta` (GET):**
     - Fetch via `room.readScopeDelta(afterSeq, { limit })`. If `rebootstrapRequired` and `packStore` & `packCatchUp !== false`, catch up via `readScopeDeltaFromPacks` (no per-row sync-group block/event filtering, respecting covered-cursor rule when `hasMore === true`).
     - Normalize every event's `ev.syncGroups` AND `ev.op` (including inner `batch` ops) to the current `scopeAuth.acl` groups, and set `ev.partitionId = "$scope:" + scopeKey`.
   - **`/mutate` (POST):**
     - If `scopeAuth.readOnly` → HTTP `403`.
     - Forward to `room.submitMutations(...)`. If room is deleted → HTTP `410`.
   - **`/partial`, `/partial-batch`, `/query`, `/aggregate`, `/explain`:**
     - Verify queried model has `schema.models[model]?.scope?.kind === parsed.kind`; else HTTP `400`.
     - Propagate `syncGroups: readonly string[] | undefined` cleanly through `DeclarativeReadOptions` and `PartialReadOptions` (`packages/runtime/src/compactor.ts`), passing `syncGroups: undefined` for scope-boundary authorized reads at `scopeStoragePrefix(...)`.
     - If `scopeAuth.cold === true`: `tail = () => ({})` (zero DO wakeup). Else: `tail` calls `room.readScopeTail(model)`.
     - Stamp returned row `syncGroups` on `/partial` with `scopeAuth.acl`.

---

## 3. Phase 2: Exact `QuerySpec.distinctBy`, Query-Only Search Partition, and Durable Async Search Projection

### 3.1 `QuerySpec.distinctBy` (Exact Full-Merge First)

**Files:**
- `crates/syncbase-core/src/query/ast.rs`
- `crates/syncbase-core/src/query/exec.rs`
- `crates/syncbase-core/src/query/index_exec/mod.rs`
- `crates/syncbase-core/src/query/index_exec/partitioned.rs`
- `crates/syncbase-core/src/live.rs`
- `packages/client/src/query-types.ts`
- `packages/client/src/query.ts`
- `packages/client/src/shared-syncbase-host.ts`

#### 3.1.1 AST, Validation, Serialization, and Live-Query Invalidation

- **Rust `QuerySpec` (`ast.rs`):** Add `#[serde(default, skip_serializing_if = "Option::is_none")] pub distinct_by: Option<String>` and `QueryLimits.max_distinct_groups: usize` (default `100_000`).
- **Validation:**
  - Reject empty string or `"_score"`.
  - Reject when `self.aggregate.is_some()`.
  - Against `ModelSchema`: if `field != "_id"`, require `field` exists in `model_schema.fields` and `field_type != FieldType::Crdt`. (`"_id"` is a valid no-op.)
- **Cursor binding hash (`query_binding_hash` in Rust `exec.rs` AND TS `packages/client/src/query-types.ts`):**
  - Unchanged when `distinct_by` is `None`.
  - When `Some(field)`, mix `|distinct:${field}` into the FNV-1a hash in **both** Rust and TS.
- **Client serialization (`query-types.ts`, `query.ts`):**
  - Propagate `distinctBy` through `toWireQuerySpec` and `SyncbaseQuery.distinctBy(field)`.
  - Propagate `distinctBy` into `SyncbaseQuery.countSpec()` so `.distinctBy("sessionId").count()` counts distinct groups, not raw rows.
  - Reject combining `.distinctBy(...)` with post-engine JS `.filter(fn)` (throw synchronously; JS post-filtering could drop a group winner without promoting its runner-up).
  - In `SharedSyncbaseHost.remoteAnswer` (`packages/client/src/shared-syncbase-host.ts`), **never** infer whole-slice completeness from a query result whose `spec.distinctBy` is set.
- **Live query invalidation (`crates/syncbase-core/src/live.rs` — `Sub::affected`):**
  - When `spec.distinct_by` is `Some(field)`, mark the subscription affected whenever a touched row's old or new value of `field` changed (even if its filter membership, score, and sort tuple did not change), ensuring both live grouped lists and live distinct counts invalidate accurately.
  - Reactive local `.distinctBy(...)` queries require a locally complete source (workspace `instant` model or an attached `"live"` scope).

#### 3.1.2 Grouping Key Equality & Ranking Contract

- **Key canonicalization:** Reuse `encode_canonical_value` (`crates/syncbase-core/src/query/canonical.rs`, identical to `AggregateFold::group`):
  - Missing fields and `Value::Null` map to one `"null"` group (matching SQL `DISTINCT ON` and `GROUP BY`).
  - `Value::I64(5)` and `Value::F64(5.0)` use distinct `"i:"` and `"f:"` canonical tags, matching existing aggregate grouping.
- **BM25 ranking & cursor semantics:**
  - Single-partition queries use exact partition statistics. Multi-partition queries use Syncbase's existing partition-local BM25 merge semantics (`partitioned.rs`), with `_score` cursors freezing per-partition statistics (`QueryCursor.partition_score_stats`) across pages on an unchanged corpus.

#### 3.1.3 Single-Partition Execution (`crates/syncbase-core/src/query/index_exec/mod.rs`)

Phase 2 implements the **exact full-candidate grouped path** first (covering `advance_direct`, indexed candidates, tail rows, residual filter checks, `include_total`, and `Mode::Count`):

- When `spec.distinct_by.is_some()`:
  1. Disable **all** row-count early cuts: `OrderFirst`, `select_scored` pre-cursor/row-count truncation, `row_docs` rank-window cutoff, and `Mode::Count` posting-cardinality shortcut.
  2. Fetch every matched candidate row (after index evaluation + residual filter check + sync filter).
  3. Sort all matched rows by `compare_sort_tuples` (including `_score` and `_id` tie-break) **before** applying `after`.
  4. Deduplicate in sorted order using `seen: HashSet<String>` of `encode_canonical_value(row.field(distinct_by))` (enforcing `limits.max_distinct_groups`):
     - Keep only the first (highest-ranked) row per distinct key.
     - `distinct_total = seen.len() as u64`.
  5. For `Mode::Count`: return `IndexOutput::Count(distinct_total)`.
  6. For `Mode::Query`: filter deduplicated winners strictly `> after`, compute `has_next = post_cursor.len().saturating_sub(offset) > limit`, take `.skip(offset).take(limit)`, and emit `QueryResult` with `matched_total = distinct_total`.

*(Phase 2b optimization — separate follow-up PR after differential tests prove exactness: resumable adaptive score-bucket fetching with bounded physical range reads and logical score-tie completion.)*

#### 3.1.4 Multi-Partition Execution (`crates/syncbase-core/src/query/index_exec/partitioned.rs`)

Because partition-local deduplication before cross-partition version resolution can permanently discard a group's live runner-up (when the local winner is superseded by a non-matching newer version in another partition), Phase 2 implements **full live-row merge before grouping** for `parts.len() > 1 && spec.distinct_by.is_some()`:

1. `Phase::Match`: Each partition runs `IndexExecution` returning **all** its matched live rows (with their partition-local BM25 scores when `has_text`) without applying `distinct_by`, `after`, `offset`, or `limit`.
2. `Phase::Versions`: Run existing `begin_versions` across all partitions on the matched row IDs and filter every partition's rows through `keep_current` (dropping superseded versions **before** grouping!).
3. Global rank & group:
   - Merge all surviving live `(ScoredRow)` entries across all partitions (deduplicating any identical `id` by keeping the live version).
   - Sort globally by `compare_sort_tuples`.
   - Deduplicate in global rank order by `encode_canonical_value(row.field(distinct_by))` (enforcing `limits.max_distinct_groups`).
   - `distinct_total = winners.len() as u64`.
   - For `PartitionedKind::Count`: return `distinct_total`.
   - For `PartitionedKind::Query`: filter `> after`, compute `has_next`, slice `.skip(offset).take(limit)`, attach `partition_score_stats` on `_score` cursors, and emit `QueryResult` (no `Merged::Continue`, no internal `limit + 1` revalidation error, exact `hasNext` and `total`).

*(Phase 2b optimization — opt-in fast path ONLY when the caller/partitioner explicitly declares disjoint `(distinct_by, row_id)` ownership, such as `hash(sessionId) % k` with no cross-partition row moves.)*

---

### 3.2 Query-Only Search Partition Routing (`packages/runtime/src/worker.ts`)

On `POST /sync/query`, `/sync/aggregate`, `/sync/explain`:
1. If `schema.models[spec.model].syncMode === "query-only"`:
   - If `!config.resolveQueryOnlyPartitions` → HTTP `400` `{ error: "query-only model requires resolveQueryOnlyPartitions" }`.
   - `qParts = await config.resolveQueryOnlyPartitions(auth, spec.model, env)`.
   - **Empty list vs. unconfigured:** If `qParts.length === 0`, return an empty valid `QueryResult` / `AggregateResult` (`hits: [], hasNext: false`, `total: spec.includeTotal ? 0 : undefined`) with HTTP `200` — never confuse empty with unconfigured.
   - Execute via `partReader` against `partitionIds: qParts` with `syncGroups: auth.syncGroups` (enforcing `__sg` authorization in Rust, fed by async ACL propagation).
2. Workspace `/sync/bootstrap` and `/sync/delta` never include query-only partitions.

---

### 3.3 Durable Search Projection Outbox and Serialized Owner-Side Ingestor

**Files:**
- `packages/runtime/src/search-projection.ts`
- `packages/runtime/src/scoped-room.ts`
- `packages/runtime/src/sequencer.ts`

#### 3.3.1 Producer Side: Host-Neutral Durable Outbox in `ScopedSyncRoom`

Instead of trying to reconstruct missed deletes from R2 bootstrap snapshots after a crash:

1. **Durable capture:**
   - **Cloudflare DO / SQLite (`DoSqliteScopeStateStore`):** Via `WorkspaceSequencerOptions.onCommittedInSqlTx`, every committed event upserts each touched `(model, id)` into `sb_proj_dirty(model, id, last_seq, deleted)` **inside the exact same SQLite transaction as `sb_wal`** (`deleted = 0` for live writes, `deleted = 1` for tombstones). 500 streaming edits update **1** row in `sb_proj_dirty`, and deletes survive WAL trim and compaction until projected.
   - **Multi-node `@syncbase/node` (`ObjectScopeStateStore`):** Keeps an in-memory dirty map during normal operation and requires `deltaPacks: true` on `ScopedSyncRoom`. On owner takeover / crash recovery where `durableSeq > scopeMeta.projectedSeq`, the new owner replays contiguous committed events in `(projectedSeq, durableSeq]` from `packs/` + the recovered epoch/follower WAL (which preserves every single delete event!) to rebuild the exact dirty set before draining.
2. **Serialized, crash-safe drain (`drainSearchProjection()`):**
   - Triggered by: (a) debounce timer/alarm (`projectionDebounceMs`, default `2_000 ms`), (b) `onConsolidate`, (c) explicit `room.flushSearchProjection()`, (d) DO wake / multi-node takeover if dirty rows exist or `durableSeq > projectedSeq`.
   - Single-flight lock: at most one drain runs at a time; concurrent triggers mark `drainRequested = true` and re-run after the current drain finishes.
   - Drain step:
     1. Abort immediately if `state !== "active"`.
     2. Read `snapshotSeq = sequencer.durableSeq` (never a speculative head) and collect dirty rows with `last_seq <= snapshotSeq`. If empty, return.
     3. Snapshot current `acl = this._scopeAcl` (`{ aclSeq, syncGroups, public }`).
     4. For each dirty row: if `deleted === 1`, pass `{ key, deleted: true, seq: last_seq }`; else read current confirmed row from `sequencer` (hot engine or object-store read-through) and pass `{ key, row, deleted: false, seq: last_seq }`.
     5. Run user `projector(...)` to produce `{ upserts, deletes }` (using plain unique ULID/UUID row IDs).
     6. `await searchSink.emit({ kind: "upsert", workspaceId, scopeKey, sourceSeq: snapshotSeq, aclSeq: acl.aclSeq, scopeSyncGroups: acl.public ? [] : [...acl.syncGroups], scopePublic: Boolean(acl.public), upserts, deletes, emittedAtMs: Date.now() })`.
     7. **Only after `emit()` resolves**, atomically clear dirty rows `<= snapshotSeq` and persist `projectedSeq = snapshotSeq` (in SQLite tx on DOs, or epoch-fenced `If-Match` swap of `scope-meta.json` on multi-node). Any row mutated *while* `emit()` was in flight has `last_seq > snapshotSeq` and stays pending for the next drain.
     8. On error: retain dirty state and schedule retry with capped exponential backoff (`1s → 2s → 4s → ... → 30s`).

#### 3.3.2 Event Contract (`SearchProjectionEvent`)

```ts
export type SearchProjectionEvent =
  | {
      kind: "upsert";
      workspaceId: string;
      scopeKey: string;
      sourceSeq: number;
      aclSeq: number;
      scopeSyncGroups: string[];
      scopePublic?: boolean;
      upserts: Array<{ model: string; id: string; fields: Record<string, ScalarValue> }>;
      deletes: Array<{ model: string; id: string }>;
      emittedAtMs: number;
    }
  | {
      kind: "aclUpdate";
      workspaceId: string;
      scopeKey: string;
      aclSeq: number;
      scopeSyncGroups: string[];
      scopePublic?: boolean;
      emittedAtMs: number;
    }
  | {
      kind: "scopeDelete";
      workspaceId: string;
      scopeKey: string;
      sourceSeq: number;
      emittedAtMs: number;
    };
```

Projection target models (`Map<scopeKind, Array<{ model: string; scopeIdField: string }>>`) are configured **durably on the `_search` ingestor** — never optional per-event fields.

#### 3.3.3 Consumer Side: Serialized Owner-Side Ingestor (`SearchProjectionIngestor`)

Runs inside the `_search` partition owner (Cloudflare DO OR owning `@syncbase/node` cluster replica, holding `searchSequencer.lockCommits()`, never via racy external read-then-commit!).

**Host-neutral `ProjectionStateStore` (two thin adapters):**
- **`DoSqliteProjectionStateStore`** (Cloudflare DO & single-node SQLite): persists `sb_proj_scopes` and `sb_proj_docs` directly in SQLite:
```sql
CREATE TABLE IF NOT EXISTS sb_proj_scopes (
  scope_key TEXT PRIMARY KEY,
  known_acl_seq INTEGER NOT NULL DEFAULT 0,
  applied_acl_seq INTEGER NOT NULL DEFAULT 0,
  acl_sync_groups TEXT NOT NULL DEFAULT '[]',
  acl_public INTEGER NOT NULL DEFAULT 0,
  deleted_at_seq INTEGER,
  delete_complete INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sb_proj_docs (
  model TEXT NOT NULL,
  id TEXT NOT NULL,
  scope_key TEXT NOT NULL,
  doc_seq INTEGER NOT NULL,
  deleted INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (model, id)
);
CREATE INDEX IF NOT EXISTS idx_sb_proj_docs_scope ON sb_proj_docs(scope_key);
```
- **`ObjectProjectionStateStore`** (multi-node `@syncbase/node`): stores an epoch-fenced checkpoint + append-only chunk journals under `<searchPrefix>/proj-state/` (`head.json` swapped via `If-Match` once per committed chunk/batch, compacted periodically into `checkpoint.json`). Because `_search` already coalesces hundreds of projection events into a few batched commits/sec and every committed op carries a deterministic `clientEventId`, a node takeover replays any un-acked queue batch idempotently against `_search`'s dedup table and resumes any unfinished `applied_acl_seq < known_acl_seq` or `delete_complete === 0` chunks automatically.

**Why dedicated internal SQLite tables instead of `__sb_*` client rows:**
- Avoids `planCommit`'s `__sb_*` rejection and `sequencer.ts` cold-row system-model exclusion.
- Persists per-document **tombstone fences** (`deleted = 1, doc_seq = delSeq`) so a delete arriving before an older upsert permanently prevents resurrection.
- Explicitly separates **`known_acl_seq`** (latest ACL observed from either `aclUpdate` or `upsert`) from **`applied_acl_seq`** (latest ACL completely written across *every* live doc of that scope!).
- Makes scope deletion **strictly terminal** for that scope incarnation: once `deleted_at_seq IS NOT NULL`, ALL subsequent `upsert` and `aclUpdate` events for that `scopeKey` are dropped unconditionally, regardless of `sourceSeq`.

**Serialized staged batch execution (`applyBatch(events)`):**
1. Acquire `_search` sequencer's commit lock (`runSerialized`). Maintain an in-memory staged map of `scopeState` and `docState` (so an `upsert` followed by `aclUpdate` or `scopeDelete` in the **same** queue batch sees the staged document!).
2. Process each event against the staged view:
   - **`scopeDelete`:** Mark `scope.deleted_at_seq = Math.max(scope.deleted_at_seq ?? 0, ev.sourceSeq)`, `scope.delete_complete = 0`. Queue deletes for all live docs of `scope_key` (both persisted in `sb_proj_docs` and staged in this batch), marking each `deleted = 1, doc_seq = max(doc_seq, ev.sourceSeq)`.
   - **`upsert`:**
     - If `scope.deleted_at_seq !== null` → drop unconditionally.
     - If `ev.aclSeq > scope.known_acl_seq` → update `scope.known_acl_seq = ev.aclSeq`, `scope.acl_sync_groups = ev.scopeSyncGroups`, `scope.acl_public = ev.scopePublic` (note: does NOT advance `applied_acl_seq` — existing older docs still need the ACL rewrite!).
     - Effective groups for newly upserted docs: `scope.acl_public ? [] : scope.acl_sync_groups` (always uses the highest known ACL, so a delayed upsert never leaks revoked groups!).
     - For each doc in `ev.upserts`: if `ev.sourceSeq <= existingDoc.doc_seq`, drop; else stage `put` with effective groups and `doc_seq = ev.sourceSeq, deleted = 0`.
     - For each doc in `ev.deletes`: if `ev.sourceSeq <= existingDoc.doc_seq`, drop; else stage `delete` and record tombstone fence `doc_seq = ev.sourceSeq, deleted = 1`.
   - **`aclUpdate`:**
     - If `scope.deleted_at_seq !== null` → drop.
     - If `ev.aclSeq > scope.known_acl_seq` → update `scope.known_acl_seq`, `scope.acl_sync_groups`, `scope.acl_public`.
3. **Chunked, resumable commit (internal `commitSystemMutations` bypassing client 500-op/rate limits):**
   - Commit staged `upserts` and `deletes` in chunks of ≤ 400 ops, updating `sb_proj_docs` and `sb_proj_scopes` atomically per committed chunk inside the sequencer's SQLite transaction.
   - For every scope with `deleted_at_seq IS NOT NULL && delete_complete === 0`: scan remaining `sb_proj_docs WHERE scope_key = ? AND deleted = 0` in chunks of 400, commit `delete` ops + mark `deleted = 1`, and set `delete_complete = 1` **only after the final chunk commits**.
   - For every active scope with `applied_acl_seq < known_acl_seq`: scan live `sb_proj_docs WHERE scope_key = ? AND deleted = 0` in chunks of 400, commit `patch` ops updating `syncGroups` to `acl_sync_groups` (`fields: {}`), and set `applied_acl_seq = known_acl_seq` **only after the final chunk commits**.
   - On DO wake / alarm, automatically resume any scope with `delete_complete = 0` or `applied_acl_seq < known_acl_seq`.

---

## 4. Phase 3: Client Dynamic Scope Attachment, Independent Source Clocks, Confirmed-Only Replacement, and Crash-Safe LRU

### 4.1 Independent Source Cursors & Local Engine Clock (`packages/client/src/opfs-worker.ts`, `host-sync.ts`)

**Fixes Finding #3 (scope hydration clobbering workspace cursor) and Finding #11 (limited deltas skipping events):**

1. **Persisted OPFS manifest (`opfs-worker.ts`):**
   ```ts
   interface OpfsManifest {
     // ...existing fields...
     /** Unpartitioned workspace upstream cursor (never inferred from engine.headSeq()). */
     workspaceCursor?: number;
     /** Static workspace partition cursors only. */
     partitionSeqs?: PartitionCursorMap;
     /** Scoped sync source cursors (disjoint from partitionSeqs). */
     scopeSeqs?: Record<string, number>;
     /** Last-detached timestamps for LRU scope eviction. */
     scopeMeta?: Record<string, { lastDetachedAtMs: number }>;
   }
   ```
   Backward-compatible restore: if an existing OPFS manifest lacks `workspaceCursor`, initialize `workspaceCursor = Number(engine.headSeq())` once on migration.
2. **All upstream sources map onto the local engine clock (`host-sync.ts`):**
   - `HostSync` compares incoming unpartitioned workspace events against `host.workspaceCursor` (NOT `engine.headSeq()`), static partitioned events against `host.partitionSeqs[pid]`, and scope events against `host.scopeSeqs[scopeKey]`.
   - Every accepted event from **any** source is assigned a monotonically increasing local engine sequence `localSeq = Number(engine.headSeq()) + 1` before calling `engine.beginServerBatch(...)` (so workspace event 11 arriving after a scope row with `updatedSeq = 900` gets `localSeq = 901` and is NEVER dropped!).
   - On hydration (`hydrateRows` / `replaceScopeConfirmed`), **never** raise `workspaceCursor` from a scope's rows; advance ONLY the hydrated source's own cursor (`workspaceCursor`, `partitionSeqs[pid]`, or `scopeSeqs[scopeKey]`) **strictly after** engine ingestion completes without error.
   - On limited delta pages (`hasMore === true`), advance the source cursor only through the last returned event's `seq` (covered cursor), never to the server's tip; ack-only / rejection-only frames (`headSeq: 0`) do not move any cursor.

### 4.2 Confirmed-State-Only Scope Replacement (`crates/syncbase-core`, `crates/syncbase-wasm`, `opfs-worker.ts`)

**Fixes Finding #4 (`evictRows` silently dropping pending writes & optimistic `scanIndex` hiding confirmed rows):**

Add a dedicated confirmed-only replacement method on `SyncbaseEngine` / `WasmEngine`:
```rust
/// Replace all confirmed rows belonging to `scope_id` across `models_and_fks`
/// (`Vec<(model, foreign_key)>`) with `rows_frame`, preserving `pending_mutations`
/// and all named overlays and rebasing them onto the new confirmed state.
pub fn replace_scope_confirmed(
    &mut self,
    models_and_fks: &[(String, String)],
    scope_id: &str,
    rows_frame: &[u8],
) -> Result<Vec<AffectedRow>>
```
- Scans **confirmed layers only** (memtable confirmed + flushed segments, NEVER reading the optimistic overlay!) to collect every confirmed `(model, id)` whose `foreign_key == scope_id`.
- Removes those confirmed rows and inserts `rows_frame` into confirmed state in one atomic operation, then rebuilds the optimistic overlay by replaying `pending_mutations` and named overlays on top!
- Used for **scope rebootstrap** (pending writes & overlays survive intact!).
- Destructive `evictRows` is used **only** for:
  - **Scope revocation / deletion** (where pending writes for that scope are intentionally rejected and dropped), and
  - **Clean LRU eviction** (where the victim scope is verified to have zero pending mutations and zero named-overlay mutations).

### 4.3 Host Protocol, Transport, and Routing Metadata

**Files:**
- `packages/client/src/transport.ts`
- `packages/client/src/shared-syncbase-host.ts`
- `packages/client/src/opfs-worker.ts`
- `packages/client/src/store.ts`

1. **Transport (`packages/client/src/transport.ts`):**
   - Extract `export interface WebSocketSyncTransportOptions` from the existing inline constructor options, adding `syncPathPrefix?: string` (default `"/sync"`).
   - Add `export class SyncHttpError extends Error { constructor(readonly status: number, message: string) ... }` thrown on non-2xx HTTP responses so `403`/`410` are reliably distinguished from transient `5xx`/network errors.
   - Handle `{ type: "scope_revoked", scopeKey, reason }` (both JSON and `SBW1`) and WS close codes `4403` (`scope_revoked`) / `4410` (`scope_deleted`): stop auto-reconnect immediately and invoke `onScopeRevoked(scopeKey, reason)` (deduplicated per connection so frame + close invoke the handler once).
   - Make `sendMutations(mutations)` return `boolean` (`true` iff sent on an open socket; `false` when socket is closed/unavailable so `HostSync` does not falsely mark them in-flight).
2. **Host Protocol (`packages/client/src/shared-syncbase-host.ts`):**
   - Bump `HOST_PROTOCOL` from `1` to `2`.
   - Add `HostSyncRequest` variants: `{ kind: "attachScope"; scopeKey: string }`, `{ kind: "detachScope"; scopeKey: string }`.
   - Add `HostSyncStatus.scopes: Record<string, ScopeSyncStatus>` (`state: "detached" | "bootstrapping" | "catchingUp" | "live" | "revoked" | "error" | "evicting"`).
   - Add `SharedSyncbaseHostOptions.createScopeTransport?(config, scopeKey): SyncTransport`.
3. **End-to-end `scopeKey` propagation on pending mutations (Fixes Finding #19):**
   - Carry optional `scopeKey?: string` through **every** mutation path:
     - `LiveTabMessage` (`mutate` message from tab to host),
     - `OpfsWorkerHost.trackLiveWrite` & `adoptLiveWrites`,
     - `pending.sbw1` encode/decode & crash-safe restore,
     - `migratePending` on schema upgrade,
     - `promoteOverlay` (named overlay promotion).
   - In `SyncedStore`: resolve `scopeKey` **before** applying an optimistic `delete` (while the row's `foreignKey` is still readable). Reject synchronously if a scoped model mutation cannot resolve a valid `scopeKey`, or if a multi-op command/`batch` mixes scopes (or workspace + scope) before applying any optimistic state.

### 4.4 Independent Per-Source Network State & Snapshot-to-WS Ordering (`packages/client/src/host-sync.ts`)

**Fixes Finding #10 (snapshot-to-WS gap) and Finding #20 (head-of-line blocking & reconnect races):**

```ts
interface ScopeSlot {
  scopeKey: string;
  generation: number; // incremented on every attach/detach/revoke/evict
  tabs: Map<string, number>; // string tabId -> lease count
  detachTimer: ReturnType<typeof setTimeout> | null;
  transport: SyncTransport | null;
  unsub: Array<() => void>;
  state: ScopeSyncStatus["state"];
  error: string | null;
  attachPromise: Promise<void> | null;
  evictPromise: Promise<void> | null;
  /** Buffered live WS batches received while bootstrapping / catching up. */
  bufferedBatches: ServerBatch[];
  /** Per-source in-flight sent clientEventIds (independent of workspace & other scopes). */
  sentIds: Set<string>;
  retryAttempt: number;
  retryTimer: ReturnType<typeof setTimeout> | null;
  transientFlush: boolean;
}
```

**Critical design rules:**
1. **Per-source network I/O, serialized engine publication only:**
   - Network fetches (`fetchBootstrap`, `fetchDelta`, `transport.connect`, `sendMutations`) run **concurrently per source** outside `HostSync._chain`.
   - Only engine state mutations (`hydrate`, `replaceScopeConfirmed`, `applyBatch`, `evict`) enqueue onto `HostSync._chain`.
   - After every network `await`, verify `slot.generation === gen`; if mismatched (detached, revoked, or evicted while in flight), discard the result and abort cleanly.
2. **Gap-free cold & warm attachment (buffer-then-snapshot-then-drain):**
   - If `slot.evictPromise` is running, await it first.
   - Bump `gen = ++slot.generation`, clear `slot.bufferedBatches = []`.
   - Create `slot.transport` (one direct WebSocket to `/sync/scopes/${encodeURIComponent(scopeKey)}/ws`) and wire `onServerBatch` to **push into `slot.bufferedBatches`** while `slot.state !== "live"`.
   - Open WebSocket connection first (so no live commit after the snapshot can be missed!).
   - **Cold (`(host.scopeSeqs[scopeKey] ?? 0) === 0`):**
     - `slot.state = "bootstrapping"`. Fetch `/bootstrap`.
     - Check `slot.generation === gen`.
     - Enqueue on `_chain`: `host.replaceScopeConfirmed(modelsAndFks, scopeId, boot.rows)` + advance `scopeSeqs[scopeKey] = boot.headSeq`.
   - **Warm (`cursor > 0`):**
     - `slot.state = "catchingUp"`. Fetch `/delta?lastSeq=cursor` in pages (advancing `scopeSeqs[scopeKey]` by covered cursor per page after ingestion; if `rebootstrapRequired`, run `replaceScopeConfirmed` with a fresh `/bootstrap`).
   - **Gap check & drain:**
     - If any buffered WS batch has `prevSeq > scopeSeqs[scopeKey]`, run one delta catch-up up to cover the gap.
     - Drain `slot.bufferedBatches` onto `_chain` (deduplicating `seq <= scopeSeqs[scopeKey]`), transition `slot.state = "live"`, and flush this scope's pending writes (`sendScopeWrites(slot)`).
3. **Detached cache invalidation when parent `Session` changes (Fixes Finding #17):**
   - Whenever the workspace stream deletes, evicts (`onEvict` / `removedSyncGroups`), or updates a parent model row (e.g. `Session(id)`) such that it is no longer visible to the user, `HostSync` checks if `"session:" + id` exists in `host.scopeSeqs` or `_scopes` and immediately runs `handleScopeRevoked("session:" + id, "parent_revoked")` — even when the scope is detached!
4. **Crash-safe LRU eviction (`maybeEvictLruScopes` — Fixes Finding #21):**
   - Eligible victims: `scopeKey` in `host.scopeSeqs` where `!isAttached(slot) && slot?.state !== "evicting"` AND 0 pending mutations in `host.liveWrites()` AND 0 named-overlay mutations referencing `scopeKey`.
   - For the oldest victim (smallest `scopeMeta[scopeKey].lastDetachedAtMs`):
     1. Mark `slot.state = "evicting"`, bump `slot.generation`, store `slot.evictPromise`.
     2. **Durably remove `scopeSeqs[victimKey]` and `scopeMeta[victimKey]` from OPFS `manifest.json` FIRST** (before deleting rows!). If the browser crashes mid-eviction, the cursor is already gone so the next attach does a clean cold bootstrap via `replaceScopeConfirmed` — never a broken delta catch-up!
     3. Re-verify 0 pending/overlay writes; scan confirmed rows for `victimKey` and run stepped `host.evictRows(keys)`.
     4. Clear `slot.evictPromise`, set `slot.state = "detached"`.
5. **Workspace rebootstrap interaction:**
   - Workspace `rebootstrap()` clears confirmed state (`clearOpfs(keepPending: true)`), resets `workspaceCursor`, `partitionSeqs`, and `scopeSeqs`, and then automatically re-runs cold attach for every currently attached scope (`slot.tabs.size > 0`), while detached scopes cold-bootstrap on next open.

### 4.5 Source-Aware Scoped Collections & Idempotent Leases (`packages/client/src/store.ts`, `collection.ts`, `@syncbase/react`)

**Fixes Finding #22 (partial-query leakage & refcount leak):**

- Add `isScopedModel(schema, model)` checks in `SyncedStore` (`_sliceOf`, `pointSlice`, `where`, `query`) and `SharedSyncbaseHost` (`askWindow`, `remoteAnswer`):
  - Scoped models **never** enter workspace `/sync/partial` or workspace `askWindow`.
  - A query on a scoped model constrained by `scope.foreignKey == id` is treated as **locally complete** once `scopes["kind:id"].state === "live"`.
  - Unbound queries on a scoped model (no `scope.foreignKey == id` filter) evaluate over locally hydrated scopes only (documented; org-wide search uses the `query-only` search model).
- **One idempotent lease per `ReactiveCollection`:**
  - Each scoped `ReactiveCollection` tracks `_leased: boolean` and holds at most **one** `attachScope` lease regardless of how many times `ensureHydrated()` and `onWatched()` are called.
  - A one-shot `.load()` without watchers acquires a lease, awaits `"live"`, and releases it if `!this._watched`; `onWatched()` promotes/keeps the single lease; `onUnwatched()` releases it once.
- Public APIs: `store.attachScope(scopeKey): () => void`, `store.scopeStatus(scopeKey): ScopeSyncStatus`, and `useScope(modelOrKind, id)` in `@syncbase/react`.

### 4.6 Client Ephemeral Stream Overlay (`HostCache`, `SharedSyncbaseHost`, `WebSocketSyncTransport`)

- `WebSocketSyncTransport` parses `{ type: "streamRelay", frame }` (JSON and `SBW1`) and dispatches to `onStreamRelay(cb)`.
- `SharedSyncbaseHost` forwards `streamRelay` frames to tabs as `SharedHostMessage { type: "streamRelay", frame }` (zero Rust engine or OPFS write per streamed token!).
- `HostCache` (`packages/client/src/cache.ts`) maintains an ephemeral main-thread map `_streamOverlay: Map<rowKey, Map<field, { scopeKey: string; value: string; baseSeq: number; relaySeq: number }>>`:
  - Incoming `streamRelay` is applied iff `frame.relaySeq > existing.relaySeq` and bumps only that model field's reactive signal (60 fps streaming with zero worker hops).
  - Reading a field on a live `Model` returns: (1) local unconfirmed optimistic write if this tab has one, else (2) active `_streamOverlay` value, else (3) confirmed `HostCache` value.
  - **Exact clearing:** `_streamOverlay` entries for `(model, id, field)` are cleared as soon as a confirmed update arrives for that row whose scope cursor advanced past `frame.baseSeq` (or when `scopeKey` disconnects, detaches, or revokes).

---

## 5. Verification and Deterministic Test Matrix

Critical-path tests must stay under `< 10s` (`bun run test`, `bun run test:rust`, `bun run typecheck`); randomized differential suites live in `*.fuzz.ts` / `#[ignore]`.

| Phase | Required Deterministic Critical-Path Tests | Fuzz / Proptest (`test:fuzz`) |
| --- | --- | --- |
| **1** | `packages/runtime/test/scoped-room.test.ts`: (1) namespace isolation (`team:eng` static partition untouched by `session:eng` scope bootstrap/delta/delete); (2) single-parent-per-kind schema validation & plain ULID IDs; (3) `authMode: "scope"` allows newly-authorized teammate to patch/delete historical rows, rejects unshared caller, stamps authoritative ACL onto `put`/`patch`/`delete`/`crdtUpdate`/`batch`, rejects empty non-public ACL; (4) `cold: true` reads `/bootstrap`/`/partial`/`/query` with 0 DO calls; (5) `commitHeadSeq` captured under lock + cursor-neutral read-only rejections + limited delta covered cursor (`hasMore: true` does not jump to tip); (6) `destroyScope()` teardown barrier fences racing `flushL0ToR2`, writes external `scopeTombstoneKey`, rejects late commits (`410`), `deleteScope` emits terminal delete & sweeps prefix; (7) `StreamPatchCoalescer` FIFO barrier (`put` → 50 streamed `patch`es → `status: "done"` commits in strict seq order with `coalescedClientEventIds` ack, writer disconnect flushes buffer, `streamRelay` delivered at 0 ms). `packages/node/test/cluster-scopes.test.ts`: multi-node `NodeLeaseCoordinator` per-scope `own.json` routing, cross-node WS + `streamRelay` over `FanoutBus`, unowned cold R2 reads, owner failover preserving `scope-meta.json` and external tombstone. `packages/schema/test/`: `scope` & `syncMode` defaults at construction, IR/descriptor/hash round-trip, `diffSchemaIR` breaking-change checks. | `packages/runtime/test/scoped-room.fuzz.ts`: 50 concurrent rooms with random ACL changes, streaming bursts, writes, deletes, cold reads. |
| **2** | `crates/syncbase-core/src/query/index_exec/tests.rs`: (1) **superseded-winner regression** (Part A has `x` score 100 seq 10 + `y` score 90 seq 11 in group S; Part B has non-matching `x` seq 20 → winner MUST be `y`!); (2) Page 1 winner has Page 2 runner-up (must NOT reappear on Page 2); (3) `Null` grouping, `I64` vs `F64` canonical equality, `includeTotal`, `count()`, `query_binding_hash` mismatch; (4) `live.rs` invalidation when row changes `distinctBy` field without changing filter/sort; (5) `limit: max_limit` with `distinctBy` across multiple partitions. `packages/runtime/test/search-projection.test.ts`: (1) crash after WAL trim + delete recovers via `sb_proj_dirty` (DO SQLite) AND via delta packs + WAL on multi-node takeover (`ObjectScopeStateStore`); (2) **same-batch upsert followed by `aclUpdate` or `scopeDelete`**; (3) **delete arriving before older upsert** (tombstone fence blocks resurrection); (4) `aclUpdate` landing before delayed `upsert` (zero ACL leak); (5) `upsert` observing newer `aclSeq` triggers chunked rewrite of older docs before advancing `applied_acl_seq`, resumable across `ObjectProjectionStateStore` failover; (6) `resolveQueryOnlyPartitions` returning `[]` vs `undefined`. | `crates/syncbase-core/src/query/index_exec/tests.rs` (`#[ignore]` proptest): random corpora + random `distinctBy` queries (1 & 4 partitions with moves) vs. brute-force oracle. `packages/runtime/test/search-projection.fuzz.ts`: 100 scopes with shuffled/duplicated queue deliveries, ACL changes, chunked rewrites, and deletes vs. oracle. |
| **3** | `packages/client/test/scoped-host-sync.test.ts`: (1) **workspace head 10 followed by scope hydrate 900 followed by workspace event 11** (event 11 MUST apply!); (2) **scope rebootstrap preserves pending writes & named overlays** and replaces confirmed rows hidden by optimistic delete (`replaceScopeConfirmed`); (3) **snapshot-to-WS intervening commit** captured by buffer-then-snapshot-then-drain; (4) **crash between cursor removal and row eviction** recovers cleanly via cold bootstrap on reopen; (5) `PendingMutation.scopeKey` survives reload, migration, overlay promotion, and optimistic delete; (6) head-of-line isolation (offline scope never stalls workspace or other open scopes); (7) detached scope purged when parent `Session` is revoked/deleted in workspace stream; (8) idempotent collection lease (`ensureHydrated` + `onWatched` + `onUnwatched` leaves refcount 0); (9) scoped models never hit workspace `/sync/partial` or `askWindow`, and `distinctBy` never marks a slice complete; (10) `HostCache` `_streamOverlay` renders 0 ms `streamRelay`, ignores stale `relaySeq`, yields to local optimistic edits, and clears cleanly when confirmed `seq > baseSeq` arrives or scope disconnects. | `packages/client/test/scoped-host-sync.fuzz.ts`: randomized multi-tab attach/detach/offline/rebootstrap/streaming/revoke/evict state machine. |

