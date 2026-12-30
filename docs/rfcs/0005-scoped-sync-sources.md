# RFC 0005: On-Demand Scoped Sync Sources and Async Org-Wide Search

- **Status:** Draft (Implementation Spec: [0005-implementation-spec.md](./0005-implementation-spec.md))
- **Date:** 2026-12-03
- **Target Packages:** `@syncbase/runtime` (`ScopedSyncRoom`, worker scope routing, `deleteScope`, `SearchProjectionSink`), `syncbase-core` & `syncbase-wasm` (`QuerySpec.distinctBy` top-1-per-group selection, `replace_scope_confirmed`), `@syncbase/client` (`@model` scope metadata, `HostSync` dynamic scope attachment, per-source cursors & pending queues, crash-safe LRU eviction), `@syncbase/react` (`useScope`), `@syncbase/schema` (`SchemaIR` scope metadata)
- **Client / Wire Impact:** Additive. No changes to `SBSEG001`, `SBIDX001`, `SBW1`, or `syncbase-core` merge semantics. Adds `/sync/scopes/:scopeKey/*` HTTP/WS routes, optional `scope` / `syncMode` metadata on `ModelSchema`, and optional `distinctBy` on `QuerySpec`. Bumps internal `HOST_PROTOCOL` from `1` to `2`.
- **Related:** [RFC 0002](./0002-stateless-workers-wal-cas.md) defines the single-owner storage layout, WAL, manifest CAS, and delta packs reused per scope. [RFC 0003](./0003-search-index-on-object-storage.md) defines the `SBIDX001` range-read search index and `runEdgeQuery` reused for org-wide search. [RFC 0004](./0004-main-thread-cache.md) defines `HostSync` and the single-worker `OpfsWorkerHost` that dynamically attaches scopes.

---

## 1. Summary

Today a Syncbase workspace runs as either one Sequencer Durable Object or a small, static set of partitions (`PartitionedWorkspaceSequencer`) where every connected client syncs every partition visible to its `syncGroups`. That fits org-wide collaborative data (issues, projects, docs, metadata), but breaks down for **high-frequency, narrow-audience collections** such as AI agent sessions, chat threads, or live workflow runs:

- A single workspace may have tens of thousands of historical sessions and hundreds of concurrently streaming ones.
- Each active session produces high write churn (streaming tokens, tool calls, step logs, status transitions) relevant to only a handful of viewers (1–20 users).
- Yet users still expect **one local-first client store** (relations across session and workspace models, Suspense, offline cache) and **fast full-text search across every session they have access to**.

This RFC introduces a **three-tier topology** built out of existing Syncbase primitives:

1. **Workspace Core (always synced, low-to-medium churn):** Owns org metadata and a lightweight directory row per scope (e.g. `Session` with `id`, `title`, `status`, `updatedAt`, `syncGroups`).
2. **On-Demand Scoped Sync Sources (one isolated Sequencer + Fan-out DO per scope instance):** Owns high-churn child models (`Message`, `ToolCall`, `Step`). Clients attach to a scope only while viewing it; idle scopes flush to object storage and hibernate to zero cost.
3. **Query-Only Workspace Search Partition (asynchronously projected, never synced to clients):** Receives debounced, finalized search documents from Scoped Sync Sources on turn completion or consolidation, indexed with RFC 0003's `SBIDX001` format and queried via `POST /sync/query` with full `__sg` sync-group enforcement and global BM25 scoring.

No new storage engine, segment format, or external search database is introduced.

---

## 2. Motivation

### 2.1 Why existing primitives do not stretch to per-session scaling

| Existing primitive | Where | Why it breaks at 10,000+ high-churn sessions |
| --- | --- | --- |
| Single workspace `WorkspaceSequencer` + `WorkspaceFanout` | `packages/runtime/src/sequencer.ts`, `fanout.ts` | All concurrent agent sessions contend on one DO SQLite WAL and one compaction loop. High-churn deltas traverse workspace Fan-out DOs even when 1 user is watching. |
| Static `PartitionedWorkspaceSequencer` | `packages/runtime/src/partitioned-sequencer.ts` | Assumes a small, fixed set of partitions returned by `resolvePartitions(auth)`. Every `/sync/bootstrap`, `/sync/delta`, and `/sync/query` fans out across **all** partitions visible to the user. At 10,000 accessible sessions, one bootstrap reads 10,000 manifests, one delta wakes 10,000 DOs, one search executes a 10,000-way `PartitionedExecution` (`readTail` on 10,000 DOs + skewed per-partition BM25 stats), and `partitionSeqs` balloons to 10,000 entries on every handshake. |
| `DocumentCrdtRoom` (removed since: it relayed updates before the sequencer authorized them) | `packages/runtime/src/crdt-coalescer.ts` | Offloads ephemeral relay and collapses commutative CRDT updates on a single `(model, id, field)`, but still commits every flushed update back into the central workspace Sequencer DO. Agent sessions produce multi-row structured collections (`Message`, `ToolCall`, `Artifact`), not one CRDT field, and must stay off the central Sequencer entirely. |

### 2.2 What we want instead

- **Horizontal write scaling per session:** 1,000 active agent sessions execute against 1,000 independent Durable Objects (or multi-node single-owner leases) with zero mutual contention.
- **Zero idle overhead:** Unopened sessions consume no WebSocket fan-out, no `/sync/delta` polling, no DO memory, and no client memory.
- **Unified client programming model:** Reading `session.messages` and `message.author` (a workspace `User`) works inside one `SyncedStore` with React Suspense and OPFS caching.
- **Org-wide search at constant cost:** Searching across 50,000 sessions reads a coarse RFC 0003 search index in ~3–5 R2 round trips, never touching unopened session DOs or manifests.

---

## 3. Goals and Non-Goals

**Goals**

- First-class **scoped models** whose rows live in an independent sync source per scope instance (`<scopeKind>:<scopeId>`).
- Single-DO server runtime (`ScopedSyncRoom`) combining `WorkspaceSequencer` and in-process `WorkspaceFanout` with WebSocket hibernation and R2 cold reads.
- Dynamic attach/detach of scope transports inside `HostSync` / `SyncedStore`, hydrating into the same local Rust engine via dedicated per-source cursors (`workspaceCursor`, `partitionSeqs`, `scopeSeqs`).
- Asynchronous, debounced search projection from scoped sync sources into a query-only workspace search partition served by RFC 0003's `runEdgeQuery`.
- Full authorization and revocation parity: a user can neither sync nor search rows of a scope whose `syncGroups` they no longer hold.
- Full host parity across Cloudflare Durable Objects + R2 and multi-node `@syncbase/node` clusters + S3/disk (RFC 0002), via host-neutral `ScopeStateStore` and `ProjectionStateStore` adapters and prefix-based `NodeLeaseCoordinator` routing.

**Non-Goals**

- **Cross-scope atomic `batch` transactions.** A scope is an explicit write-consistency boundary (just like a backend in RFC 0001). A `batch` mutation touching two scopes, or a scope and the workspace root, is rejected with a client error; cross-tier updates (such as updating `Session.updatedAt` or `Session.title`) use explicit asynchronous writes or hooks.
- **Moving rows between scopes.** Unlike `moveRowPartition` for team partitions, scoped child rows (`Message` belonging to `Session`) are immutable in their scope ownership; moving a message to another session is a copy + delete at the application layer.
- **Zero-millisecond remote search consistency for unopened sessions.** Remote full-text search across other sessions is eventually consistent on the order of seconds (bounded by turn completion or consolidation flush). Open and locally cached sessions remain searchable locally immediately.
- **New `syncbase-core` storage or wire formats.** Scopes reuse `SBSEG001`, `SBIDX001`, `SBW1`, delta packs, and `PartitionCursorMap` unchanged.

---

## 4. Data Model and Schema

### 4.1 Scope Declaration on Models

Models belong to one of three sync tiers:

| Tier | Declaration | Synced over workspace WS? | Storage root | Queried by |
| --- | --- | --- | --- | --- |
| **Workspace** (default) | *(none)* | Yes (or workspace partitions) | `workspaces/<ws>/` | Local engine + `/sync/query` |
| **Scoped** | `scope: { kind, parent, foreignKey }` | No — attached on demand per `<kind>:<id>` | `workspaces/<ws>/scopes/<kind>/<id>/` | Local engine (when attached/cached) + `/sync/scopes/:key/query` |
| **Query-Only** | `syncMode: "query-only"` | Never (excluded from bootstrap, delta, and WS fan-out) | `workspaces/<ws>/partitions/_search/` (or coarse shards) | Remote `POST /sync/query` only |

Example schema using Stage 3 decorators (`packages/client/src/decorators.ts`):

```ts
@model({
  loadStrategy: "instant",
  syncGroups: (s: Session) => s.accessGroups,
})
class Session extends Model {
  @field({ fullText: true }) accessor title = "";
  @field({ indexed: true }) accessor status = "idle";
  @field({ type: "number", indexed: true }) accessor updatedAt = 0;
  @field({ type: "json" }) accessor accessGroups: string[] = [];

  // Watching `session.messages` attaches scope `session:${session.id}` automatically.
  @hasMany(() => Message, { foreignKey: "sessionId", load: "partial" })
  accessor messages!: ReactiveCollection<Message>;
}

@model({
  scope: { kind: "session", parent: "Session", foreignKey: "sessionId" },
})
class Message extends Model {
  @field({ indexed: true }) accessor sessionId = "";
  @field({ indexed: true }) accessor authorId = "";
  @field({ type: "number", indexed: true }) accessor createdAt = 0;
  @field({ fullText: true }) accessor content = "";
  @belongsTo(() => User, { foreignKey: "authorId" }) accessor author?: User;
}

@model({
  syncMode: "query-only",
})
class SessionSearchEntry extends Model {
  @field({ indexed: true }) accessor sessionId = "";
  @field({ indexed: true }) accessor messageId = "";
  @field({ type: "number", indexed: true }) accessor updatedAt = 0;
  @field({ fullText: true }) accessor title = "";
  @field({ fullText: true }) accessor body = "";
}
```

### 4.2 `ModelSchema` & `SchemaIR` Additions

In `packages/client/src/types.ts` and `packages/schema/src/schema.ts`:

```ts
export interface ModelScopeSchema {
  /** Namespace prefix for the scope partition ID, e.g. `"session"`. */
  kind: string;
  /** Parent model living in the workspace tier (authoritative ACL owner). */
  parent: string;
  /** Foreign-key field on this model holding the parent row ID. */
  foreignKey: string;
}

export interface ModelSchema {
  name: string;
  loadStrategy: LoadStrategy;
  fields: FieldSchema[];
  indexes: IndexSchema[];
  allowedSyncGroupPrefixes: string[];
  /** Present when rows of this model live in per-instance on-demand sync sources. */
  scope?: ModelScopeSchema;
  /** `"sync"` (default) or `"query-only"` (excluded from bootstrap/delta/WS fan-out). */
  syncMode?: "sync" | "query-only";
}
```

### 4.3 Scope Key Derivation & Rules

- A scoped row's **scope key** is deterministically `${model.scope.kind}:${row[model.scope.foreignKey]}` (e.g. `session:sess_01J...`). Scoped rows use plain globally unique ULID/UUID IDs (`generateId()`, no forced scope prefix); callers must not pass colliding hardcoded IDs across scopes. All models sharing `scope.kind` must name the same `scope.parent`.
- The scope key **must** be present on `put` (via the foreign key field) and cannot change across subsequent `patch` mutations. `planCommit` rejects a `patch` that mutates a model's `scope.foreignKey`.
- Inside a `ScopedSyncRoom`, authorization is enforced **at the scope boundary** against the room's versioned `ScopeAcl` (`{ aclSeq, syncGroups, public? }`), and every row carries those authoritative `scopeSyncGroups` (no synthetic `scope:` group). Local scope eviction and confirmed-only scope replacement locate a scope's rows via its indexed `scope.foreignKey`.
- `@belongsTo` from a scoped model to a workspace model (e.g. `message.author -> User`) works directly because both reside in the same local `SyncedStore` engine.
- `@hasMany` from a workspace model to a scoped model (e.g. `session.messages`) becomes the natural trigger for on-demand scope attachment (section 7.2).

---

## 5. Server Architecture

### 5.1 `ScopedSyncRoom`: Single-DO Sequencer + Fan-Out

For org-wide workspaces, `WorkspaceFanout` and `WorkspaceSequencer` run in separate Durable Objects so hundreds or thousands of concurrent WebSockets can fan out across shards without loading the Sequencer DO.

A single agent session has the opposite profile: **high write rate, tiny viewer count (1–20 concurrent sockets)**. Separating Fan-out and Sequencer into two DOs per session would double DO count, double billing, and add a network RPC hop to every mutation and broadcast.

`ScopedSyncRoom` (`packages/runtime/src/scoped-room.ts`) composes both inside **one Hibernatable WebSocket Durable Object**:

```
Client(s) viewing session S (1–20 sockets)
   │
   │  WS /sync/scopes/session:S/ws   (hibernated when idle)
   ▼
┌──────────────────────────────────────────────────────────┐
│ ScopedSyncRoom DO  (id = "${workspaceId}:scope:session:S")│
│                                                          │
│  WorkspaceFanout (in-process)                            │
│   ├─ Hibernatable WebSockets + awareness + stream relay  │
│   ├─ Write coalescing -> direct in-process call ────┐    │
│   └─ Hot-tail delta mirror                          │    │
│                                                     ▼    │
│  WorkspaceSequencer (partitionId = "session:S")          │
│   ├─ DO SQLite WAL + manifest (v2/v3)                    │
│   ├─ L0 consolidation -> R2 segments + delta packs       │
│   ├─ onConsolidate hook -> emit SearchProjectionBatch    │
│   └─ Alarm-driven compaction & idle flush                │
└──────────────────────────────────────────────────────────┘
   │                                          │
   │ immutable segments / packs / index       │ debounced search docs
   ▼                                          ▼
R2: workspaces/<ws>/scopes/session/S/       Queue / SearchProjector
                                              │
                                              ▼
                                    Workspace Search Partition
                                    R2: workspaces/<ws>/partitions/_search/
```

Key operational properties:

- **Zero Sequencer↔Fanout RPC overhead:** `WorkspaceSequencer.fanoutTargets` holds the in-process `WorkspaceFanout` instance, and `WorkspaceFanout._sequencer` points directly at the in-process `WorkspaceSequencer`.
- **Hibernation and cold reads:** When the agent finishes and all viewers disconnect, `ScopedSyncRoom` flushes its remaining hot WAL to R2 via `alarm` and hibernates. Subsequent reads of an archived session (`/sync/scopes/session:S/bootstrap` or `/partial`) can be served **directly from R2 by the stateless Edge Worker** without waking the DO when `authorizeScope` returns `cold: true`.
- **Host-neutral (Cloudflare DOs + multi-node `@syncbase/node`):** `ScopedSyncRoom` runs inside one Cloudflare DO (with `DoSqliteScopeStateStore`) or on the owning replica of a `@syncbase/node` cluster via `NodeLeaseCoordinator` (`<scopePrefix>/own.json` + `ObjectScopeStateStore` + `deltaPacks: true` for crash-safe projection recovery). Both hosts write an immutable external deletion tombstone (`<wsPrefix>/scope-tombstones/<encodedScopeKey>.json`) outside the swept prefix.

### 5.2 Streaming Updates Without WAL Amplification

Agent turns often stream 50–100 token chunks per second. Writing every token chunk as a durable WAL event wastes SQLite writes, delta-pack bytes, and compaction CPU.

`ScopedSyncRoom` supports two complementary patterns already proven by `DocumentCrdtRoom`:

1. **Coalesced streaming fields (`crdtUpdate` or `patch` coalescing):**
   - For append-only text or CRDT fields, the in-process `WorkspaceFanout` relays raw chunks immediately to connected viewers in the room (0 ms added latency, same mechanism as `crdtRelay` / `awareness`), while coalescing commits to `WorkspaceSequencer` every `flushIntervalMs` (e.g. 250–500 ms) or on turn/block completion.
2. **Ephemeral stream channel (`awareness` / transient frame):**
   - An agent worker can push ephemeral streaming deltas to the room's active sockets while writing only finalized blocks/turns to the WAL. If a client reconnects mid-stream, it catches up from the latest WAL commit plus the room's in-memory ephemeral buffer.

Both approaches keep the UI at 60 fps while keeping DO SQLite writes at ~2–4 commits/sec per active session instead of 100+.

### 5.3 Storage Layout

Scopes use a **disjoint storage namespace** (`scopeStoragePrefix(workspaceId, scopeKey, keyPrefixMode)` in `packages/runtime/src/object-store.ts`) so scope keys never collide with static workspace partitions such as `team:eng` or `project:alpha` (`keyPrefixMode: "hashed"` continues hashing `workspaceId` only, keeping all objects of a workspace under one prefix for listing and administration):

```
workspaces/<ws>/
  manifest.json                       # Workspace Core (Session rows, Users, Teams, ...)
  segments/...
  packs/...
  index/...

  scopes/
    session/<id>/                     # One storage root per ScopedSyncRoom (disjoint from partitions/)
      manifest.json
      manifests/...
      segments/...
      packs/...
      index/...

  partitions/
    _search/                          # Query-only workspace search partition (or _search-0 .. _search-N)
      manifest.json
      manifests/...
      segments/...
      index/...                       # SBIDX001 full-text + __sg + __ord indexes
```

Note on per-scope index files: a scope with 500 messages is small enough that `/sync/scopes/:key/bootstrap` loads its rows whole (or `/partial` filters by `sessionId`). Turning off server-side `SBIDX001` index generation on small scopes (or keeping it optional) saves write amplification during high-churn agent runs while clients still index hydrated rows locally in WASM.

### 5.4 Edge Worker Routing and Authorization

Extend `SyncbaseWorkerConfig` in `packages/runtime/src/worker.ts` with scope support:

```ts
export interface ScopeAuthorization {
  /** Allowed access to this scope. */
  allowed: boolean;
  /**
   * Authoritative syncGroups currently attached to this scope (from the parent
   * `Session` row), used to stamp or filter rows and enforce revocation.
   */
  scopeSyncGroups?: string[];
  /** Optional read-only flag (e.g. shared public/archived session). */
  readOnly?: boolean;
  /**
   * Optional R2-only hint for archived or idle scopes whose hot WAL is known to be
   * flushed. When `true`, `/bootstrap` and `/partial` read directly from R2 + Edge
   * Cache without waking the `ScopedSyncRoom` DO; `/ws` and `/mutate` still wake it.
   */
  cold?: boolean;
}

export interface SyncbaseWorkerConfig<TEnv> {
  // ...existing fields...

  /**
   * Verify whether `auth` may access `scopeKey` (e.g. `"session:abc"`).
   * Typically checks the workspace `Session` row's `syncGroups` against
   * `auth.syncGroups`, or validates a short-lived signed scope token.
   */
  authorizeScope?(
    auth: AuthenticatedUser,
    scopeKey: string,
    env: TEnv,
  ): Promise<ScopeAuthorization>;

  /** Return the `ScopedSyncRoom` DO stub / sequencer client for `scopeKey`. */
  getScopeRoom?(env: TEnv, workspaceId: string, scopeKey: string): ScopedRoomClient;

  /**
   * Optional query-only partition IDs for `POST /sync/query` on `syncMode: "query-only"`
   * models (e.g. `["_search"]` or `["_search-0", ..., "_search-7"]`).
   * Excluded from `/sync/bootstrap` and `/sync/delta`.
   */
  resolveQueryOnlyPartitions?(auth: AuthenticatedUser, model: string): string[];
}
```

Added HTTP / WebSocket endpoints on `createSyncbaseWorker`:

| Route | Purpose |
| --- | --- |
| `GET /sync/scopes/:scopeKey/ws` | Upgrade WebSocket directly into `ScopedSyncRoom` after `authorizeScope`. |
| `GET /sync/scopes/:scopeKey/bootstrap` | Read scope rows from R2 + room hot rows (returns `{ rows, headSeq, partitionSeqs: { [scopeKey]: headSeq } }`). |
| `GET /sync/scopes/:scopeKey/delta?lastSeq=...` | Delta catch-up from room hot-tail / WAL / delta packs for `scopeKey`. |
| `POST /sync/scopes/:scopeKey/mutate` | HTTP mutation fallback routed to `ScopedSyncRoom`. |
| `GET /sync/scopes/:scopeKey/partial` | Optional paginated partial load within a large scope (e.g. last 50 messages). Clients page with `/sync/scopes/:scopeKey/query`; `/bootstrap?partial=1` leaves out the models whose `scope.load` is `"partial"`. |

**Authorization & revocation flow:**

1. Every request to `/sync/scopes/:scopeKey/*` runs `authenticate` followed by `authorizeScope(auth, scopeKey, env)`. Unauthorized callers receive `403 Forbidden`.
2. To avoid hitting the Workspace Sequencer DO on every scope request, `authorizeScope` can:
   - read the `Session` row from an edge-cached lookup / R2 point read, **or**
   - verify a short-lived HMAC/JWT **scope capability token** minted when the client reads/lists accessible sessions, combined with active revocation push.
3. **Active revocation:** When `Session.syncGroups` shrinks on the Workspace Sequencer (e.g. a user is removed from a team or a shared session is made private), a workspace hook calls `getScopeRoom(env, ws, scopeKey).revokeSyncGroups(userId, removedGroups)` (or `updateScopeSyncGroups(nextGroups)`). `ScopedSyncRoom` checks every connected socket's `syncGroups` against the new scope ACL, closes or evicts unauthorized sockets immediately (reusing `WorkspaceFanout.revokeSyncGroups`), and sends a revocation frame so the client purges `scope:<key>` locally.
4. **Cold-scope reads (`cold: true`):** When `authorizeScope` returns `cold: true` (for example, `Session.status === "archived"` or `lastFlushedAt >= lastActivityAt`), `/sync/scopes/:scopeKey/bootstrap` and `/partial` read strictly from R2 + Edge Cache without calling `readHotRows` / `readTail` on the DO, avoiding DO wake latency and billing on historical views. Opening `/ws` or sending `/mutate` still wakes the DO normally.

### 5.5 Scope Deletion and Garbage Collection (`deleteScope`)

Deleting a parent `Session` row leaves orphaned DO SQLite state, R2 objects under `partitions/<scopeKey>/`, and projected rows in `_search` unless cleaned up explicitly. `@syncbase/runtime` provides a first-class `deleteScope(params)` helper (intended to be called from a workspace post-commit hook or background job when the parent row is deleted):

```ts
export interface DeleteScopeParams {
  workspaceId: string;
  scopeKey: string;
  room: ScopedRoomClient;
  objectStore: ObjectStoreLike;
  keyPrefixMode?: KeyPrefixMode;
  /** Optional search projection sink or search sequencer to delete projected docs. */
  searchSink?: SearchProjectionSink;
  /** Delay before sweeping R2 objects (default: `checkpointLifetimeMs`, 15 minutes). */
  gracePeriodMs?: number;
}
```

`deleteScope` executes three idempotent steps behind a durable teardown barrier:
1. **Shut down and fence the room:** Calls `room.destroyScope()`, which atomically records `state = "deleting"` and `finalSeq` in `sb_scope_meta`, stops admission, closes all connected sockets (`4410` + `scope_revoked` so clients purge the scope locally), drains/fences any racing consolidation or compaction before `swapRoot`, and clears DO SQLite WAL/dedup/outbox rows while retaining `sb_scope_meta` outside the swept prefix.
2. **Purge search projections:** Emits a terminal `scopeDelete` event to `searchSink` so `_search` deletes all projected rows for `scopeKey` (in resumable chunks) and permanently drops any delayed older projections for that scope incarnation.
3. **Sweep object storage:** Deletes all objects under `scopeStoragePrefix(workspaceId, scopeKey, keyPrefixMode)` once `gracePeriodMs` (default `checkpointLifetimeMs`, 15 min) has elapsed so in-flight cold readers finish cleanly.

---

## 6. Org-Wide Search Across Accessible Scopes

### 6.1 Why Search Must Be Decoupled From Scope Sharding

RFC 0003's `runEdgeQuery` runs one lockstep `PartitionedExecution` across `N` partitions. Each partition requires at least:
- 1 `manifest.json` read,
- 1 `readTail` RPC to its owner DO,
- 1 index footer + 1+ posting block range read per index run.

That scales well up to ~16 coarse partitions, where parallel latency stays in the tens of milliseconds. Across 10,000 per-session partitions it is completely unworkable (10,000 DO wakeups per keystroke, O(N) R2 requests, and incomparable per-partition BM25 statistics).

Therefore, **write isolation is per-scope, while search indexing is coarse-grained at the workspace level**:

- **1 search partition (`_search`)** handles up to ~1M indexed docs cleanly (RFC 0003 §2.1 measured 1M rows at 55 ms rare term / 62 ms two-term AND / 1.3–10 MB cold, 1 read warm).
- For very large orgs (>1M indexed search docs), shard `_search` into **4–16 coarse hash partitions** (`_search-0` .. `_search-7` by `hash(sessionId) % k`), which `PartitionedEdgeSegmentReader` already merges in lockstep.
- The search partition is **query-only**: it has zero connected WebSocket clients, is never included in `/sync/bootstrap` or `/sync/delta`, and only accepts batched writes from the search projector and `POST /sync/query` reads from stateless Edge Workers.

### 6.2 Debounced Async Projection Pipeline

```
ScopedSyncRoom ("session:S")
  │  (high-frequency writes: 500 token chunks / tool calls)
  │
  │  trigger: turn complete / flushL0ToR2 / alarm debounce (1–3 s)
  ▼
SearchProjectionEmitter (reads merged rows in room memory)
  │  emits compact SearchProjectionEvent {
  │    workspaceId, scopeKey, sourceSeq,
  │    scopeSyncGroups, upserts: [...], deletes: [...]
  │  }
  ▼
Durable Queue (Cloudflare Queues / @syncbase/node persistent batch queue)
  │  batches across many sessions (e.g. 100–500 docs or 1 s window)
  ▼
Search Partition Sequencer ("_search")
  │  commits via standard WorkspaceSequencer.commitBatch
  │  consolidates into SBSEG001 + SBIDX001 (BM25 + __sg + __ord)
  ▼
Stateless Edge Worker: POST /sync/query (model: "SessionSearchEntry")
  └─ enforces user.syncGroups ∩ row.syncGroups in Rust
```

Why this eliminates write contention on the global search partition:

1. **Collapses streaming churn 50–500×:** A 10-second agent turn with 400 token updates produces **one** projected search document once the turn finishes (or once per consolidation flush / 2 s debounce timer).
2. **Cross-session write batching:** The Queue consumer groups projection events from hundreds of concurrent sessions into a single `commitBatch` call on the `_search` Sequencer DO (which already sustains thousands of mutations/sec per partition via single-tx chunked SQLite writes).
3. **Out-of-order & retry safety:** Each projected row carries a monotonic `sourceSeq` (the scope's `headSeq` at emission time) or deterministic `clientEventId` (`proj:${scopeKey}:${docId}:${sourceSeq}`). A `beforeWrite` hook on `_search` drops any stale projection whose `sourceSeq <= existing.sourceSeq`, making queue retries and out-of-order deliveries strictly idempotent.

### 6.3 Search Document Granularity: Session-Level vs. Turn/Message-Level

This is the main schema design tradeoff for apps using scoped search:

| Dimension | Option A: 1 doc per Session (`id = sessionId`) | Option B: 1 doc per Turn / Message (`id = "${sessionId}:${turnId}"`) |
| --- | --- | --- |
| **ACL change (`Session.syncGroups` updated)** | **O(1)** — 1 row patch in `_search`. | **O(turns)** — async projector updates `syncGroups` on all N turn docs for that session (typically 10–200 rows; one batched commit). |
| **Write amplification on new turn** | Re-tokenizes the entire session body on every turn (RFC 0003 §14 item 10: Lucene delete + re-add). Expensive for very long sessions (100+ KB transcripts). | **O(new turn)** — appends 1 small doc per completed turn; previous turns are untouched. |
| **Search results & UX** | Naturally 1 hit per session, exact session-level BM25 ranking. Cannot jump straight to the matching message without scanning the session after opening. | Returns exact `messageId` / `turnId` and snippet for jump-to-message. Multiple hits from the same session can appear unless deduplicated or grouped in the query/UI. |
| **Document size cap** | Long sessions may need truncation or chunking. | Naturally bounded per turn/chunk. |

**Recommendation:**
- Keep the **projector contract pluggable** (`projectScopeToSearch(ctx) => MutationOp[]`) so applications choose the granularity that fits their domain.
- For AI agent sessions specifically, **combine two layers**:
  1. Keep `Session` metadata (title, repo, summary, participants, status) synced in the **Workspace Core** so sidebar filtering and title search are 0 ms and offline-capable.
  2. Project **turn-level (or fixed-size chunk) `SessionSearchEntry` rows** into `_search` for deep transcript search, so long-running sessions pay O(1) incremental indexing cost per turn and search can jump directly to the matching turn. Keep each turn doc capped (e.g. user prompt + assistant response + concise tool-call summary, excluding raw 500 KB tool stdout dumps).

### 6.4 Top-Hit-Per-Session Grouping (`QuerySpec.distinctBy`)

With turn-level search documents, a common query term can match 50 messages inside one long session and crowd out every other session on page 1. Rather than forcing callers to over-fetch and approximate pagination, this RFC adds an optional **`distinctBy?: string`** field to `QuerySpec` (referencing a scalar field on the queried model, e.g. `distinctBy: "sessionId"`):

- **Semantics:** After applying `filter`, authorization, and `sort` (including `_score desc` with `_id` tie-break), the executor keeps **only the first (highest-ranked) matching row per distinct value of `distinctBy`**, canonicalized via `encode_canonical_value` (identical to `AggregateFold::group`: missing fields and `Null` form one group; `I64` and `F64` keep distinct canonical tags). Deduplication happens before applying `after`, `offset`, and `limit`, so a group's runner-up cannot reappear on Page 2.
- **Exact pagination & totals:** `limit`, `offset`, `after` cursor, `hasNext`, and `total` operate over the deduplicated groups, so a page of `limit: 20` returns 20 distinct sessions — each carrying its highest-scoring `messageId` and snippet — with exact continuation cursors.
- **Multi-partition merge:** When `_search` is coarsely sharded across 4–16 partitions, `PartitionedExecution` resolves live row versions across partitions (`begin_versions` / `keep_current`) **before** grouping by `distinctBy` (so a superseded winner in one partition never discards that group's live runner-up). An opt-in partition-local fast path is reserved for Phase 2b when the partitioner guarantees disjoint `(distinctBy, row_id)` ownership.

### 6.5 ACL Synchronization & Revocation Consistency

The workspace `Session` row is the **single source of truth** for a scope's versioned `ScopeAcl`:

1. When a session is created or its `syncGroups` change on the Workspace Sequencer, a post-commit hook (or Queue message) triggers two idempotent updates:
   - **To `ScopedSyncRoom`:** updates the room's stored `ScopeAcl` (`aclSeq`) and kicks any connected sockets that lost access.
   - **To `_search`:** updates `known_acl_seq` on `sb_proj_scopes` inside the serialized owner-side ingestor and rewrites `syncGroups` across all live projected docs for that session in resumable chunks (advancing `applied_acl_seq` only after all chunks commit).
2. **Async consistency window:** Revoking a session's `syncGroups` propagates asynchronously to `_search` (typically <1 s). Active `ScopedSyncRoom` sockets are kicked immediately.

### 6.6 Local vs. Remote Search Experience

- **Currently open / locally cached sessions:** Rows live in the client's local Rust engine (`OpfsWorkerHost`), so in-session search and search across recently opened sessions run locally in <1 ms with zero lag.
- **Org-wide search across all accessible sessions:** Calls `store.query(SessionSearchEntry).where(...).sort("_score", "desc").distinctBy("sessionId").remotePage({ limit: 20 })` → `POST /sync/query` against `_search`, returning ranked per-session hits with the winning `messageId`. Selecting a hit opens the session and attaches its `ScopedSyncRoom`.

---

## 7. Client Architecture

### 7.1 Single Local Engine, Dynamic Scope Attachment

All client queries run on the single Rust engine inside `OpfsWorkerHost`. To keep independent sync sources strictly isolated (so hydrating a scope at `seq = 900` never skips workspace `seq = 11`), `OpfsWorkerHost` persists **disjoint upstream cursors** (`workspaceCursor`, `partitionSeqs`, and `scopeSeqs`) and `HostSync` maps every source's accepted events onto the engine's monotonic local clock.

What changes in `packages/client/src/host-sync.ts` and `packages/client/src/shared-syncbase-host.ts` is moving from **one transport per host** to **one primary workspace transport plus a dynamic pool of attached scope transports** — each with independent network/send state and **one direct WebSocket per open scope** straight to its `ScopedSyncRoom` DO (zero multiplexer hop). List and sidebar views observe live session status via the Workspace Core `Session` row and never open per-session sockets:

```
Tab A (viewing session:1)        Tab B (viewing session:1 & session:2)
   │                                │
   └──────────────┬─────────────────┘
                  ▼
        SharedSyncbaseHost / HostSync
         ├─ Primary Transport ──▶ /sync/ws               (Workspace Core: Session, User, Team)
         ├─ Scope "session:1" ──▶ /sync/scopes/session:1/ws   (refcount = 2)
         └─ Scope "session:2" ──▶ /sync/scopes/session:2/ws   (refcount = 1)
                  │
                  ▼
        Single OpfsWorkerHost (WasmEngine)
         ├─ Confirmed segments + OPFS persistence
         ├─ workspaceCursor: 4120 | scopeSeqs: { "session:1": 884, "session:2": 192, "session:old": 510 }
         └─ Per-scope optimistic overlay / pending mutation queues
```

### 7.2 Attachment Lifecycle & React API

Scopes are reference-counted across tabs in `SharedSyncbaseHost` (with one idempotent lease per `ReactiveCollection`):

1. **Implicit attachment via scoped `@hasMany`:**
   - Reading `session.messages.items` in React creates a watched `ReactiveCollection` for `(Message, "sessionId", session.id)`.
   - Because `Message` declares `scope: { kind: "session", parent: "Session", foreignKey: "sessionId" }`, `onWatched` acquires one lease via `{ kind: "attachScope", scopeKey: "session:" + session.id }` on `HostSync` instead of issuing a workspace `/sync/partial`.
   - `HostSync` opens and buffers the scope WebSocket first (eliminating the snapshot-to-WS gap), then checks `scopeSeqs[scopeKey]` in OPFS:
     - **Cold (never loaded or evicted):** fetches `GET /sync/scopes/:key/bootstrap`, replaces confirmed scope rows via `replace_scope_confirmed` with `scopeSeqs[scopeKey] = boot.headSeq`, drains buffered WS batches, and enters `"live"`. While fetching, React suspends cleanly just like today's partial load.
     - **Warm (cached in OPFS from an earlier visit):** immediately serves cached rows (0 ms render!), runs `GET /sync/scopes/:key/delta?lastSeq=scopeSeqs[scopeKey]` (or `replace_scope_confirmed` on rebootstrap without losing pending writes), drains buffered WS batches, and enters `"live"`.
   - When the last component/tab stops watching `session.messages`, `onUnwatched` releases its lease, schedules a grace-period detach (e.g. 15 s to survive quick navigation back-and-forth), closes the scope WebSocket, and leaves the rows + `scopeSeqs[scopeKey]` cached in OPFS.

2. **Explicit attachment API:**
   - `store.attachScope(scopeKey): () => void` (returns a release handle) and `useScope(Session, sessionId)` in `@syncbase/react` for pre-fetching or observing scope connection state (`"detached" | "bootstrapping" | "live" | "error"`).

### 7.3 Mutation Routing & Per-Scope Offline Queues

- When a client mutates a scoped model (`msg.save()`, `store.execute(cmd, ...)`):
  - `SyncedStore` inspects `ModelSchema.scope` and derives `scopeKey = "${scope.kind}:${foreignKeyVal}"`.
  - The optimistic write applies immediately to the single local Rust engine (0 ms UI update).
  - The pending mutation is stamped with `scopeKey` and flushed through **that scope's transport** (`/sync/scopes/:key/ws` or `/mutate`), never the workspace transport.
- **Head-of-line isolation:** `HostSync` maintains independent send queues per `scopeKey` (plus `""` for workspace core). If one scope's DO is momentarily slow or offline, writes to the workspace core and other open scopes continue unaffected.
- **Reconnect with pending writes:** If a user edits a session offline and closes the tab before reconnecting, on next startup `HostSync` inspects pending mutations in the engine, temporarily attaches any `scopeKey` that has unsent mutations, flushes them, and detaches once confirmed.
- **Cross-scope batches:** Multi-op writes (expanded semantic commands / `MutationOp` `"batch"`) verify that all ops target the same `scopeKey` (all workspace, or all one scope) before applying any optimistic mutation, throwing synchronously if mixed.

### 7.4 Local Caching and Scope-Granular LRU Eviction

- Detached scopes remain in OPFS so revisiting recent sessions is instant and catches up via delta packs rather than re-bootstrapping.
- `OpfsWorkerHost` tracks `lastDetachedAtMs` per `scopeKey` in `scopeMeta` alongside `scopeSeqs`.
- When local cached scopes exceed `maxCachedScopes`, `HostSync` evicts the least-recently-used **detached** scope with crash-safe ordering:
  1. Verify zero pending mutations and zero named-overlay mutations for `scopeKey`, and mark the slot `"evicting"`.
  2. **Durably remove `scopeSeqs[scopeKey]` and `scopeMeta[scopeKey]` from OPFS `manifest.json` first** (so a crash mid-eviction causes a clean cold bootstrap on reopen rather than a broken delta catch-up).
  3. Scan confirmed rows for `scopeKey` via `scope.foreignKey` and run stepped `host.evictRows(keys)`.
- Attached scopes and scopes with pending or named-overlay mutations are pinned and never evicted.

### 7.5 Phase 0 Escape Hatch (Usable Today)

Before `HostSync` dynamic scope attachment lands, applications can already deploy `ScopedSyncRoom` and `/sync/scopes/:key/*` on the server and open a **second `SyncedStore` instance** per active session (`new SyncedStore({ ..., transport: new WebSocketSyncTransport({ baseUrl, syncPathPrefix: "/sync/scopes/" + encodeURIComponent("session:" + id) }) })`).

Limitations of the two-store workaround that Phase 3 resolves:
- Cross-store `@belongsTo` (e.g. `message.author -> User`) must be resolved manually in application code.
- Each open session runs its own engine/OPFS DB instead of sharing one worker and unified LRU cache.
- Still valuable as a zero-risk way to validate the server DO topology and search projector first.

---

## 8. Correctness Invariants

Every test suite for scoped sync sources must assert these invariants:

1. **Scope isolation:** A mutation to a scoped model with `foreignKey = id` commits exclusively to `ScopedSyncRoom("${kind}:${id}")` and never writes to the workspace Sequencer or any other scope.
2. **Cursor independence:** Advancing or rebootstrapping `scopeSeqs[scopeKey]` never alters `workspaceCursor`, `partitionSeqs`, or other scopes' cursors, and a scope rebootstrap (`replace_scope_confirmed`) never drops pending mutations or named overlays.
3. **Authorization & revocation:** A caller failing `authorizeScope` receives `403` on every `/sync/scopes/:key/*` route. When `updateScopeAcl` / `revokeSyncGroups` removes access (or the parent `Session` leaves the workspace stream), active sockets disconnect/evict and the local engine purges every row of that scope — including detached cached scopes.
4. **Search projector durability, monotonicity & idempotency:** Durable `sb_proj_dirty` outbox guarantees committed writes and deletes survive crashes and WAL trims; replaying or reordering `SearchProjectionEvent` batches converges to the latest per-doc `doc_seq`, latest `known_acl_seq` (completely written to `applied_acl_seq`), and terminal `scopeDelete`.
5. **Search ACL soundness & `distinctBy` exactness:** A `POST /sync/query` against a query-only search partition never returns a document whose `syncGroups` do not intersect `auth.syncGroups` (subject to the async ACL propagation window). With `distinctBy`, live row versions are resolved across partitions before grouping, and across all paginated pages on an unchanged corpus every distinct key value appears at most once with its highest-ranked live matching row.
6. **Clean eviction & deletion:** Evicting a detached scope removes `scopeSeqs[scopeKey]` durably before deleting confirmed rows; re-attaching later bootstraps cleanly to exact server state, and scopes with pending or overlay mutations are never evicted. `deleteScope` enforces a durable teardown barrier, writes an external `scopeTombstoneKey`, closes active sockets (`4410`), removes `_search` projections permanently, and sweeps the scope's object-store prefix after `gracePeriodMs`.

---

## 9. Implementation Plan

Detailed file-by-file contracts and test matrices live in [0005-implementation-spec.md](./0005-implementation-spec.md).

| Phase | Scope & Deliverables | Verification |
| --- | --- | --- |
| **1. Source Identity, Server Scoped Room, Multi-Node, Streaming Coalescing & Deletion** | Disjoint `scopeStoragePrefix` + external `scopeTombstoneKey`, plain ULID IDs, versioned `ScopeAcl`, `authMode: "scope"` in `planCommit`, `ScopedSyncRoom` (`DoSqliteScopeStateStore` + `ObjectScopeStateStore`, lock-captured `commitHeadSeq`, covered-cursor limited deltas, durable `destroyScope()` teardown barrier, `StreamPatchCoalescer` FIFO barrier + `streamRelay`), `deleteScope`, `/sync/scopes/:scopeKey/*` routes with `cold?: boolean` R2-only bypass, `@syncbase/node` cluster prefix-based per-scope `own.json` routing + `FanoutBus` `streamRelay`, and `@model` / `@syncbase/schema` IR & `diffSchemaIR` support. | Unit & integration tests: namespace isolation vs `team:eng`; newly-authorized teammate edits; `cold: true` 0-DO-call bootstrap; covered-cursor pagination; `destroyScope()` racing `flushL0ToR2`; `StreamPatchCoalescer` FIFO barrier (`put` → 50 streamed `patch`es → `status: "done"`); multi-node `@syncbase/node` per-scope failover; two-`SyncedStore` E2E. |
| **2. Exact `distinctBy`, Query-Only Search Partition & Durable Projector** | Full-candidate exact `QuerySpec.distinctBy` in `syncbase-core` (single & multi-partition live-row merge before grouping, `live.rs` invalidation), `syncbase-wasm`, and `@syncbase/client`; `resolveQueryOnlyPartitions` in `createSyncbaseWorker` and `@syncbase/node`; durable projection outbox (`sb_proj_dirty` on DO SQLite; `deltaPacks` + WAL recovery on multi-node) + serialized owner-side `SearchProjectionIngestor` (`DoSqliteProjectionStateStore` + `ObjectProjectionStateStore`, per-doc tombstone fences, chunked resumable ACL/delete rewrites). | Deterministic regressions (superseded winner, Page 2 runner-up, same-batch upsert+delete/ACL, delete-before-upsert, crash after WAL trim on DO & multi-node takeover) + randomized differential fuzz/proptest suites vs. brute-force oracle. |
| **3. Client Dynamic Scope Attachment & Ephemeral Stream Overlay** | Independent `workspaceCursor` / `partitionSeqs` / `scopeSeqs` & local-clock event mapping; confirmed-only `replace_scope_confirmed` in `syncbase-core` / WASM; `HOST_PROTOCOL = 2`; per-source network/generation/send state with buffer-then-snapshot-then-drain attachment; end-to-end `PendingMutation.scopeKey` routing; parent-revocation cache invalidation; idempotent scoped `@hasMany` leases & `useScope`; crash-safe LRU scope eviction; main-thread `HostCache` `_streamOverlay` for 0 ms `streamRelay` rendering. | Deterministic regressions (workspace head 10 + scope 900 + workspace 11; scope rebootstrap preserving pending/overlays; snapshot-to-WS intervening commit; crash between cursor removal & eviction; head-of-line isolation; idempotent leases; `_streamOverlay` clearing on confirmed `seq > baseSeq`) + multi-tab fuzz suite. |

---

## 10. Alternatives Considered

- **Scatter-gather queries across per-session partitions.** Reuses `PartitionedEdgeSegmentReader` without a search projector, but collapses once a user can access hundreds or thousands of sessions (O(sessions) manifests, tail RPCs, and broken BM25 statistics).
- **Keep all messages in one workspace (or team) partition and use `DocumentCrdtRoom` only for active streaming.** Still funnels every completed message and tool call into the workspace Sequencer DO and bloats workspace compaction/storage with cold agent transcripts.
- **External search service (Elasticsearch, Typesense, turbopuffer) alongside Syncbase.** Works at huge scale, but adds a second operational system, separate auth/ACL syncing, and breaks Syncbase's single-database story when RFC 0003's `SBIDX001` already handles 1M+ documents on R2 in tens of milliseconds. (Because `SearchProjectionSink` is a clean interface, an org that eventually outgrows coarse `SBIDX001` shards can still plug in an external search index behind the same sink without touching clients or `ScopedSyncRoom`.)
- **Completely separate Syncbase workspace per session (multiple `SyncedStore` instances forever).** Simplest server change (zero `HostSync` work), and explicitly kept as Phase 0, but sacrifices cross-tier relations (`message.author`), unified OPFS eviction, and single-store React Suspense ergonomics.

---

## 11. Resolved Decisions

1. **Top-hit-per-session grouping (`QuerySpec.distinctBy`):** Implement `distinctBy` natively in `syncbase-core` / RFC 0003's query executor (exact full live-row merge before grouping first; partition-local fast path only for proven disjoint shards) so turn-level search returns the highest-scoring message per session with exact cursor pagination and totals (§6.4).
2. **Object-store key hashing (`keyPrefixMode: "hashed"`):** Leave `workspaceStoragePrefix` / `scopeStoragePrefix` hashing `workspaceId` only, keeping all objects of a workspace under one prefix while separating scopes under `scopes/<kind>/<id>/` (§5.3).
3. **Cold-scope reads without waking the DO:** Support an optional `cold?: boolean` hint on `ScopeAuthorization` so `/bootstrap` and `/partial` for archived/idle scopes read straight from R2 + Edge Cache without waking the `ScopedSyncRoom` DO, while `/ws` and `/mutate` still wake it normally (§5.4).
4. **WebSocket topology:** Use one direct WebSocket per open scope straight to its `ScopedSyncRoom` DO; list and sidebar views observe Workspace Core `Session` rows rather than opening per-session sockets (§7.1).
5. **Scope deletion and GC:** Provide a first-class `deleteScope` helper in `@syncbase/runtime` behind a durable teardown barrier that shuts down the `ScopedSyncRoom` (closing sockets, writing an external `scopeTombstoneKey`, and clearing WAL/outbox state), deletes projected rows from `_search`, and sweeps the scope's object-store prefix after `gracePeriodMs` (§5.5).
6. **Row IDs:** Use plain globally unique ULID/UUID IDs (`generateId()`) without forcing a scope prefix on `message.id` (§4.3).
7. **Multi-node `@syncbase/node` parity:** Support both Cloudflare DOs + R2 and multi-node `@syncbase/node` clusters (`cluster.ts` prefix-based `own.json` routing + `ObjectScopeStateStore` + `ObjectProjectionStateStore`) in Phases 1–3 (§5.1).
8. **Scalar LLM token-stream coalescing:** Include `StreamPatchCoalescer` + FIFO barriers + `streamRelay` in Phase 1 (server) and `HostCache` `_streamOverlay` in Phase 3 (client) (§5.2).
9. **Search ACL consistency:** Async chunked ACL propagation is sufficient; no pre-execution `constrainQueryOnlyFilter` hook needed (§6.5).
