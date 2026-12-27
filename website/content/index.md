# syncbase — shared state for people and their agents

> Markdown twin of {{origin}}/. Full API reference: {{origin}}/docs.md

syncbase is a local-first sync engine: a database that runs inside your app and at the edge. Reads come from local memory. Writes apply instantly. Every change reaches every collaborator — browser tab, phone or agent — in one hop.

- 0 ms reads and optimistic writes against the local replica
- 1 hop from a write to every subscriber (edge fan-out → sequencer → push)
- <1 MB of memory to answer a lookup from immutable segments with range reads
- 0 databases: Durable Objects and R2 are the whole backend, or self-hosted Bun replicas over one S3 bucket (`syncbase serve`)

Live examples (Linear-style board, agent orchestrator, multiplayer canvas, collaborative docs, budget planner): https://examples.syncbase.org

Native macOS SwiftUI example apps (Apple Silicon, signed and notarized, syncing with the same live rooms):
- Linear: https://github.com/jfrolich/syncbase/releases/latest/download/Linear-macOS-arm64.zip
- Multiplayer canvas: https://github.com/jfrolich/syncbase/releases/latest/download/Syncbase-Canvas-macOS-arm64.zip
- Collaborative docs: https://github.com/jfrolich/syncbase/releases/latest/download/Syncbase-Docs-macOS-arm64.zip
- Budget planner: https://github.com/jfrolich/syncbase/releases/latest/download/Budget-Planner-macOS-arm64.zip

## 01 — Why a sync engine

Apps no longer have one user per screen. A person opens a task, three agents start working on it, a teammate comments while the person rewrites the plan. Everyone is a writer, and agents write fast, in parallel, for minutes at a time. Request–response apps were built for one writer who waits, and break in four ways:

1. **Stale views** — the agent finished; the tab still says running.
2. **Lost writes** — two writers save the same row; the last request wins the whole row.
3. **Waiting** — every click is a round trip; every agent step a refetch.
4. **Glue** — cache keys, polling, sockets, retry queues and offline mode, each slightly wrong.

A sync engine replaces all of it with one primitive: a replicated database with a single order of events.

## 02 — Architecture

Every client — browser tab, phone or agent — keeps a local replica of the data it is allowed to see. Writes render immediately, flow through one ordered log per workspace, and settle as immutable, indexed segments in plain object storage — on Cloudflare Workers and R2, or self-hosted Bun replicas (`@syncbase/node`, `syncbase serve`) over any S3-compatible bucket.

| Layer | Role |
| --- | --- |
| Local replica | Runs in your app or agent, persisted on device, instant reads and optimistic writes |
| Fan-out | Holds live WebSockets near users, filters by sync group, relays presence and deltas |
| Sequencer | One owner per workspace: validates writes, runs commands, assigns global order |
| Object storage (S3 / R2) | Immutable, indexed segments with fast cold starts via range reads and no database server |

Full walkthrough (optimistic overlays, sync groups, CRDTs, segments, and failover): {{origin}}/architecture (Markdown: {{origin}}/architecture.md)

## 03 — Built for agents

- **Same SDK everywhere** — an agent is a `SyncedStore` in Bun, Node or a Worker.
- **Overlays** — draft into a named overlay; a person promotes or discards it in O(1).
- **Commands** — named, deterministic handlers run on client and server; intent survives concurrency.
- **CRDT fields** — stream tokens into text a person is editing; merges commutatively.
- **Presence** — ephemeral awareness frames through the edge, never stored.
- **Sync groups** — an agent's token lists the groups it may see; it receives nothing else.

## 05 — Why syncbase

- Linear's sync architecture (partial loading, sync groups, segment store, semantic commands) as an open library.
- One segment format from R2 to OPFS: a cold start is a cacheable range read.
- No database to run: Durable Objects + R2, or Bun replicas + an S3 bucket. No Postgres, no etcd.
- Three merge rules in one model: last write wins per field, commands, CRDT fields.
- Named overlays as a primitive for drafts and agent proposals.
- One core, written in Blood: WASM in browsers and Workers, native bindings for Swift and Kotlin; verified with property-based state machines, crash-consistency tests and Quint specs.

| | syncbase | Postgres sync (Zero, Electric) | Document CRDTs (Jazz, Automerge, Liveblocks) | Event-sourced SQLite (LiveStore) |
| --- | --- | --- | --- | --- |
| Source of truth | Own engine on DOs + R2, or Bun + S3 | Your Postgres | Documents merged on every peer | Event log per store |
| Writes | Optimistic, offline, rebased by seq | Server mutators or your API | Local, merged commutatively | Local events, rebased |
| Conflicts | Last write wins per field · commands · CRDT fields | Server decides | CRDT for every value | Event reducers |
| Partial sync | Sync groups + server query pages | Queries or shapes | Per document | Per store |
| Cold start | Range reads from edge cache | Replicate query results | Load documents | Replay or snapshot |

## 07 — Limits (v0.1)

- No SQL interface or joins: declarative queries read one model, locally or at the edge, with filtering, BM25 search, cursor paging, projection and grouped aggregates.
- No server-side incremental view maintenance: partial-query answers are re-fetched when relevant changes arrive. `filter(fn)` runs only on local rows and sees one page on partial models.
- No Postgres/CDC ingest.
- ~1,000 requests/s per sequencer DO (batched by fan-out; shard with partitioned sequencers).
- Write policies are TypeScript hooks, not a declarative language.
