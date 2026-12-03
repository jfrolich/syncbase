# syncbase Design

`syncbase` is a local-first, real-time sync database library combining a custom Rust segment storage engine (inspired by Linear's Postindex and SlateDB) with a Linear-style TypeScript client API, custom React Suspense reactivity, and a Cloudflare Durable Objects + R2 server runtime.

## Architecture

```
Browser (Main Thread, per tab)        Browser (SharedWorker / leader's Worker): engine host
  TS Model Classes (@model/@field)  ◀─▶  syncbase-wasm (Rust), one for every tab
  Cache of rows & live query results      ├─ Confirmed state (OPFS segments + WAL)
  Patch layer of unacknowledged writes    ├─ Optimistic overlay (discard + replay)
  Custom Reactive Core + Suspense         ├─ Live queries, commands, migrations
  CrdtCodec + Awareness                   └─ Sync loop: one upstream for every tab
                                                │
                                                │ WebSocket (mutations, deltas, subscriptions, awareness)
                                                ▼
Cloudflare Edge
  Stateless Edge Worker ──▶ R2 + Edge Cache (immutable block segments: bootstrap & partial loads)
         │
         ▼
  Fan-out DOs (hibernated WebSockets)
    ├─ Sync-group & FNV-1a subscription filtering
    ├─ Ephemeral awareness & 0 ms CRDT peer relay (`crdtRelay`)
    ├─ Pre-Sequencer CRDT delta coalescing (`DocumentCrdtCoalescer` / `DocumentCrdtRoom`)
    ├─ Cross-user adaptive write batching (`commitMultiUserBatch` + HTTP `/sync/mutate` coalescing)
    └─ Hot-tail delta & hot-row mirror in a rows-only Rust engine (offloads `/sync/delta` & hot overlays from Sequencer DO)
         │
         ▼
  Sequencer DO (1 per workspace, or sharded via `PartitionedWorkspaceSequencer` with vector-clock `partitionSeqs`)
    ├─ Manifest + hot WAL in DO SQLite (single-tx multi-row chunked writes under 100-param limit)
    ├─ Double-buffered inline / background / alarm L0 R2 flushes & ordered background fan-out
    ├─ Per-field LWW, semantic command execution, CRDT update append, validation hooks
    └─ Atomic manifest swaps from out-of-band Compactor
```

## Core Primitives

### 1. Rust Storage Engine (`crates/syncbase-core`, `crates/syncbase-wasm`)
- **Immutable block-based segments (`SBSEG001`)**:
  - Data blocks sorted by `(model_id, row_id)` storing per-field `(seq, Value)` LWW entries, tombstones, sync groups, and CRDT states (`checkpoint` + appended `pending_updates`). Since segment v8 a row key is stored as the length it shares with the previous key of its block and the rest of its id; the model is written once per run of rows.
  - Posting-list index blocks for secondary/FK indexes `(model, index, key) -> [row_id]` and sync-group routing `sync_group -> [row_id]`.
  - Directory + Footer + fixed 32-byte trailer with CRC32 checksum so stateless Workers and OPFS can answer lookups via HTTP Range / file-offset reads in <1 MB RAM.
- **Manifest**: tracks `generation`, `head_seq`, and active `SegmentMeta` entries across levels (`L0..Ln`).
- **Compaction**: streaming k-way merge across sorted segments resolving per-field LWW timestamps, preserving/compacting CRDT updates via `CrdtMerger`, pruning superseded tombstones below a watermark, and rebuilding posting lists.
- **Optimistic Overlay**:
  - Local writes append to `pending_mutations` and materialize into an in-memory overlay on top of confirmed state.
  - On `apply_server_batch`: drop overlay → apply server events in `seq` order → remove pending items confirmed (or rejected) by `client_event_id` → replay remaining pending items into a fresh overlay (re-running semantic commands against updated authoritative state and commutatively merging CRDT updates) → return touched `(model, id, changed_fields)`.
- **Storage traits**: `ObjectStore` (immutable segment blobs + range reads) and `WalStore` (hot WAL + manifest), keeping the core engine independent of Cloudflare so standalone Tokio + S3/NVMe or `workers-rs` backends can plug in later.
- **Block transformer** (`BlockTransformer`, `SyncbaseEngine::open_with_block_transformer`): a Rust embedder can transform every stored block and footer of `SBSEG001` segments and `SBIDX001` index files (after LZ4 on write, before it on read), for encryption at rest. Each call names the block's kind, object key and offset, which an authenticated cipher binds as associated data. The default stores blocks unchanged. The manifest, the WAL and replay objects are not covered, and the WASM and FFI builds expose no transformer.

### 2. Data Model & Mutations
- **Per-field LWW CRUD**: `todo.title = "Ship"; await todo.save()` emits a field-level `Patch` diff; concurrent edits to disjoint fields merge automatically.
- **Semantic commands**: `defineCommand(name, handler)` runs the same deterministic handler optimistically on the client and authoritatively on the Sequencer, so replaying unconfirmed commands preserves intent (e.g. `increment` stays `increment`).
- **First-class CRDT fields**: `@crdtField(codec)` stores opaque binary CRDT state + commutative `CrdtUpdate` binary deltas (never LWW-overwritten). Any CRDT library (Yjs, Loro, Automerge, or custom) plugs in via `CrdtCodec<TDoc>`. Collaborative cursors/selection flow through Fan-out DO ephemeral awareness channels without hitting the Sequencer.

### 3. Client SDK & Reactivity (`packages/reactive`, `packages/client`, `packages/react`)
- **Engine host, cache on the main thread** ([RFC 0004](docs/rfcs/0004-main-thread-cache.md)): the Rust engine runs only in an engine host (`serveSyncbaseHost` in a SharedWorker or the Web-Locks leader tab's worker; `createInProcessHost` in Bun, Node, SSR and tests), which owns storage, the upstream transport, commands and migrations. A `SyncedStore` always takes a `host` and keeps a cache of the rows and live query results its tabs read plus a patch layer of writes the host has not processed; there is no engine, query executor or merge code on the main thread.
- **Stage 3 decorators**: `@model`, `@field`, `@belongsTo`, `@hasMany`, `@crdtField` supporting both native `accessor` fields and standard class fields, with runtime schema extraction (no codegen).
- **Custom reactive core** (zero external signal libraries): `Signal`, `Computed`, `Reaction`, `batch`, `untrack`, with `onWatched`/`onUnwatched` lifecycle hooks driving subscription refcounting and LRU collection dehydration.
- **React 19 bindings with Suspense & zero `observer()`**: hooks (`useModel`, `useCollection`, `useQuery`, `useReactive`, `useCrdt`, `useAwareness`) built on `useState` + `startTransition` + `useLayoutEffect` dependency commits and tracking snapshot `Proxy` instances with per-row `===` structural sharing for `React.memo`. Reading fields, `@belongsTo`, `@hasMany`, or `@crdtField` properties in plain JSX tracks automatically without `observer()`; direct mutations (`model.field = val; model.save()`) throw during render to keep render pure and forward cleanly to the live model inside event handlers/effects; `useModel(instance)` provides an isolation escape hatch for heavy subtrees. Unhydrated partial/lazy reads batch within a microtask tick (`POST /sync/partial-batch`) and suspend cleanly via React 19 `use(promise)`.

### 4. Sync Authorization & Partial Loading
- **Sync groups**: every row carries `syncGroups` (user, team, role, shared-entity IDs). Authorization is routing: bootstraps, partial loads, and deltas are filtered by `userSyncGroups ∩ row.syncGroups`.
- **Sync subscriptions** ([RFC 0004 section 8.9](docs/rfcs/0004-main-thread-cache.md)): a connection's subscription set is complete: the model hash (`subscriptionHash(model, "*", "")`, FNV-1a 30-bit) of every model the client holds whole (the instant models, which the bootstrap carries) plus the hash of every loaded `(model, indexName, keyValue)` slice. Every event carries its model's hash, its row id's, and each indexed value of the row after and before the event, so the Fan-out's rule is one line: a connection with a non-empty set gets an event iff one of its hashes is in the set (an empty set gets every event). The host re-sends the set whenever it changes (`subscribe`, answered `subscribed` when it carries an `ackId`) and subscribes to a slice before fetching its rows.
