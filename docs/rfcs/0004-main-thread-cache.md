# RFC 0004: Engine in the Worker, Cache on the Main Thread

- **Status:** Draft, approved for implementation after RFC 0003 Phase 4b. Decisions marked *decided here, owner may overrule* were made by the author without a review.
- **Date:** 2026-12-02
- **Target Packages:** `@syncbase/client` (store, query, model, collection, worker host and client, shared host and client, persistence), `@syncbase/react`, `@syncbase/react-native`, `@syncbase/runtime` (fanout, sequencer), `syncbase-wasm`, `syncbase-ffi`, `examples/linear`, `examples/issues`
- **Client / Wire Impact:** No sync protocol change. The protocol between the main thread and the engine host is new and private (section 6). Several public reads become cache reads that can suspend (section 8).
- **Related:** [RFC 0003](./0003-search-index-on-object-storage.md) (the executor every query runs on after Phase 4b). Measurements come from `bun run bench:engine` (`benchmarks/engine`) and `benchmarks/engine/src/boundary.ts`.

---

## 1. Summary

Today a browser tab runs two engines: the Rust engine (WASM) in a worker, which owns storage, and a full TypeScript engine (`MemoryLocalEngine` plus `query-engine.ts`) on the main thread, which mirrors every row so reads can be synchronous. The mirror doubles memory, keeps a second implementation of merge rules, postings and the query evaluator that must agree with Rust (parity suites), and costs the main thread about 36 ms per 2,500-match query at 50k rows: two frames dropped per query.

This RFC moves all engine work into the worker. The main thread keeps a **cache**: the models it has been sent, the results of the live queries it subscribes to, and a layer of its own unacknowledged optimistic writes. It holds no postings, no merge rules and no query evaluator. The worker runs every query, decides which subscribed queries a change affects, and pushes new results and the rows the main thread does not yet hold, in a binary frame that is transferred, not cloned.

Reads stay synchronous where a result is cached. A read of something not yet cached suspends (React) or returns a pending state. React rules in section 10 keep the previous screen visible during every transition, so the change does not add flicker.

## 2. Motivation

Measured at 50,000 issues (`bun run bench:engine`, medians of three runs, Apple M-series, Bun; "WASM" is the engine after the RFC 0003 engine-speed work):

| | TypeScript engine (main thread today) | Rust engine, WASM |
| --- | --- | --- |
| load 50k rows (hydrate) | 290 ms | 392 ms |
| RSS growth for 50k rows | 283 MB | 266 MB |
| count of 2,500 matches | 36 ms | 2.6 ms |
| list 50 of 2,500, unsorted | 36 ms | 2.9 ms |
| list 50 of 2,500, sorted | 37 ms | 13.1 ms |
| full-text top 20 | 77 ms | 0.7 ms |
| index scan of 2,500 rows | 5.4 ms | 4.8 ms |
| optimistic patch | 7.5 ms | 11 us |

A worker-backed tab pays for both columns: about 550 MB of resident rows, and every query on the main thread at TypeScript speed. The worker engine is already faster at every query; what keeps the mirror is only that React reads synchronously.

Worker to main thread hop, measured in Bun workers (`bun benchmarks/engine/src/boundary.ts`, 50k rows in the worker):

| result | binary frame, transferred: round trip / main-thread decode | objects, structured clone: round trip / main-thread clone |
| --- | --- | --- |
| 50 rows (70 KB) | 3.0 ms / 0.08 ms | 3.3 ms / 0.14 ms |
| 2,500 rows (3.5 MB) | 8.4 ms / 3.6 ms | 22.6 ms / 6.7 ms |

The round trip is dominated by the query itself (2.9 ms and 4.6 ms in the worker). Results: `benchmarks/engine/results/boundary.json`. Chrome is not measured yet; Phase 3 adds that benchmark.

## 3. Goals and Non-Goals

Goals:

1. One engine per device: Rust, in a worker (browser), on a native thread (React Native, through FFI) or in-process (Bun, Node, SSR, tests).
2. Main-thread work per frame bounded by the rows that changed in subscribed results and the rows rendered, never by the rows loaded.
3. A field edit paints in the same frame; a change that moves rows between results paints within two frames (33 ms) at 50k rows.
4. No new flicker: a mounted view never shows an empty or loading state for data it already showed.
5. Delete `MemoryLocalEngine`, `query-engine.ts`, the mirror and the parity suites.

Non-goals:

- A minimal engine, a second WASM bundle, or any engine logic on the main thread.
- Opening the worker's segment and index files from the main thread (section 14).
- Changing the sync protocol or the server.

## 4. Architecture

```mermaid
flowchart LR
  subgraph Main["Main thread (per tab)"]
    R["React / reactive views"] --> C["Cache: models, live results"]
    C --> P["Patch layer: unacked optimistic writes"]
  end
  subgraph Host["Engine host (worker, SharedWorker, native thread, or in-process)"]
    E["Rust engine: rows, postings, overlays, merge rules, executor"]
    S["Subscriptions: footprint per live query"]
    T["Transport + persistence"]
  end
  C <-->|"binary frames (transferred)"| S
  S --- E
  E --- T
```

**What the main thread holds**

- **Model pool**: `Model` instances by `(model, id)`, each backed by the `RowState` the host last sent (decoded on first field read, section 7.3), plus its version (`updatedSeq` and an optimistic generation).
- **Live query results**: per subscribed query key, the ordered ids, `total`, `hasNext`, `nextCursor`, scores, and the epoch the result was computed at.
- **Patch layer**: this tab's optimistic writes the host has not acknowledged yet, in order, each with its local sequence number.
- Point-read results (`store.get`) and relation results, which are live queries too.

**What it never holds**: postings or indexes, merge rules (LWW, CRDT folding, sync-group routing), overlay rebasing, a query evaluator, the WAL, segments.

**What the host holds**: everything today's worker holds, plus a subscription table per connected tab (section 6.3) and, per tab, the set of row versions it has sent (section 6.4).

## 5. Data Ownership and Consistency

The host is the only source of truth on the device. The cache is a view of the host at an epoch: a counter the host bumps on every engine change (server batch, hydration, local write, reject, overlay change, eviction). Every message from host to tab carries the epoch, and the cache applies messages in order, so a tab never shows a result older than one it has shown.

Within one message, results and rows are consistent: the host computes all affected results at the same epoch and sends the rows they reference in the same frame. A tab therefore never renders an id whose row it does not hold, except rows of a result it chose to receive without rows (`ids` mode, section 6.2).

## 6. Protocol

All messages are binary frames (`Uint8Array`, transferred). A frame is a u32-length JSON header followed by row sections in the engine's row codec (`RowKey::encode`, `RowState::encode`; `packages/client/src/row-codec.ts` is the TypeScript side and is already used at the WASM boundary).

### 6.1 Tab to host

| message | fields | meaning |
| --- | --- | --- |
| `subscribe` | `subId`, `spec` (`QuerySpec`), `overlay?`, `mode` (`rows` / `ids` / `count` / `aggregate`) | Start a live query. The host answers with a `result`. |
| `unsubscribe` | `subId` | Stop it. The host forgets the subscription. |
| `read` | `reqId`, `keys` | One-shot row fetch (point reads, relation targets not in cache). |
| `mutate` | `localSeq`, `clientEventId`, `op`, `overlay?` | Optimistic write. `op` includes `command` ops, executed in the host. |
| `release` | `keys` | The tab evicted these rows from its cache (batched, section 9). |
| `overlay` | `create` / `discard` / `promote`, `name` | Named overlay lifecycle. |
| `control` | `connect`, `setSyncGroups`, `evict`, `flush`, ... | Everything `SyncedStore` forwards today. |

### 6.2 Host to tab

One message type, `update`, sent at most once per host turn per tab:

```
update {
  epoch,
  appliedLocalSeq,                // highest localSeq of this tab the engine has applied
  rejects: [{ localSeq, clientEventId, error }],
  results: [{ subId, ids, total?, hasNext, nextCursor?, scores?, count?, aggregate? }],
  rows: section of (key, RowState) // rows referenced by results or reads that the tab does not hold at this version
  removed: [key]                  // rows deleted or evicted that the tab holds
  reads: [{ reqId, found: [key] }]
}
```

`results` lists only subscriptions whose output changed. A subscription whose ids, totals and cursor are unchanged but whose rows changed costs only its rows.

### 6.3 Which queries a change affects

Each subscription has a **footprint**, computed once from its spec by the Rust planner:

- the model;
- the equality keys of the filter's top-level conjunction on indexed fields, `(index, value)`, when there are any;
- for sorted queries, the sort fields; for text clauses, the text field;
- the overlay.

After an engine change the host has the affected rows (the engine already returns `AffectedRow`s with old and new index keys from the posting diff). A subscription is re-run when any affected row is of its model and either the subscription has no equality key or the row's old or new index keys contain it. Rows whose change touches no field the query filters or sorts on, and which are already in the result, do not re-run it: only their row is sent. This test is in Rust (`syncbase-core`, next to the planner), so it cannot disagree with the executor.

Re-runs are coalesced per host turn: a server batch of 250 events re-runs each affected subscription once.

### 6.4 Row fills

The host keeps per tab a map `key -> sent version` (`updatedSeq` plus the optimistic generation). A row goes into an `update` when a result references it and the tab's version differs, or when the tab holds it and it changed. `release` removes entries. The map is the only per-tab state besides subscriptions and is bounded by the tab's cache (section 9).

### 6.5 Optimistic writes

1. The tab assigns `localSeq` (monotone per tab) and `clientEventId`, appends the write to its patch layer, and re-renders models it holds with the patch applied (urgent priority, same frame).
2. It posts `mutate`.
3. The host applies the write to the engine (`applyLocal`), re-runs affected subscriptions of **every** tab, and sends `update` with `appliedLocalSeq` for the writing tab.
4. The tab drops patch entries with `localSeq <= appliedLocalSeq`: the rows in that update already include them.
5. A rejected write (validation in the host, or later by the server) arrives in `rejects`, together with rows and results recomputed without it. The tab drops its entry and shows the rows as sent. `onReject` callbacks fire on the main thread.

The patch layer applies only field overwrites (`put`, `patch`, `delete`) to rows the tab holds. That is not a merge rule: it shows the value the user typed until the host's row, which contains the same write, arrives. It never changes result membership or order; those come from the host one round trip later (section 10.1). CRDT updates and `command` ops are not previewed: they are sent and their effect arrives in the next `update`. *Decided here, owner may overrule:* a command could declare a field-level preview if a round trip of a few milliseconds proves visible.

### 6.6 Named overlays

`createOverlay`, `applyLocalToOverlay`, `promoteOverlay` and `discardOverlay` become `overlay` and `mutate { overlay }` messages. Subscriptions with `overlay` run in that overlay. The tab's patch layer keeps overlay writes separately so `query.inOverlay(name)` previews them like default writes.

### 6.7 Several tabs

With a SharedWorker (or the Web-Locks leader's worker) the host serves every tab. Subscriptions, sent-version maps and `appliedLocalSeq` are per port. A write from tab A re-runs tab B's subscriptions, so B sees A's optimistic rows with the same latency as A sees its own membership changes. When the leader changes, tabs resubscribe every live query and reset their sent-version map (the new host starts with an empty one), then drop their patch entries as the new host acknowledges the writes the old one forwarded; writes the old host never received are re-sent from the patch layer, which still holds them. A re-send is safe because the host drops a `mutate` whose `clientEventId` it has already applied or forwarded (the engine's pending list and the server's dedup table are keyed by it), and answers it with the current `appliedLocalSeq`.

### 6.8 Reconnect and rebootstrap

Unchanged in the host. A rebootstrap that replaces rows bumps the epoch and re-runs every subscription; the tab receives full results and the changed rows in one `update`, so the screen changes in one commit.

## 7. Boundary Format

### 7.1 Binary, transferred

Results and rows cross both boundaries (WASM to worker JS, worker to main) in the engine's row codec. The WASM side already returns these frames (`query`, `scanModel`, `get`, ...); the worker forwards the frame to the tab without decoding when no transformation is needed and transfers the buffer.

### 7.2 Costs

Main-thread decode is 1.4 us per issue row (3.6 ms for 2,500 rows with descriptions, 0.08 ms for 50). Structured clone of the same objects costs about twice that on the receiving side, and its round trip at 2,500 rows is 2.7 times as long (22.6 ms against 8.4 ms, section 2).

### 7.3 Lazy decode

The tab keeps the frame's buffer and decodes a row the first time a model field is read; a model that is never rendered is never decoded. A virtualized 2,500-row list then decodes about 50 rows per frame. Each row section carries an offset table so a row can be decoded alone. *Decided here, owner may overrule:* rows of results under 200 rows are decoded eagerly, since that costs under 0.3 ms and keeps the buffer small.

## 8. API Changes

Sync reads stay sync when the answer is cached. When it is not, they throw a Promise (Suspense) or return a pending value. `explain` becomes async. The store no longer exposes an engine.

### 8.1 `SyncedStore` construction

Before:

```ts
const store = new SyncedStore({ models, commands, transport, localEngine: new WasmLocalEngine(wasm, schema) });
```

After: the engine lives in a host, which owns the transport and persistence. The browser factory creates the worker; commands must be importable by the host because they run there.

```ts
// syncbase.worker.ts (bundled by the app; replaces syncbase-shared.worker.ts)
import { serveSyncbaseHost } from "@syncbase/client/host";
import { models, commands, migrations } from "./schema";
serveSyncbaseHost({ models, commands, migrations });

// main
const { store } = createBrowserSyncbase({
  models,
  worker: () => new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module" }),
});
```

In-process hosts (section 11):

```ts
const store = new SyncedStore({ models, host: createInProcessHost({ models, commands, transport, wasm }) });
```

`localEngine`, `store.engine`, `LocalEngineAdapter`, `MemoryLocalEngine`, `WasmLocalEngine` (public) and `OpfsWorkerClient` are removed. `maxCachedModels` stays and now caps the cache (section 9).

### 8.2 Queries

`query.all()`, `first()`, `count()`, `page()` and `aggregate()` keep their signatures. Each call subscribes (once per query key) and returns the cached result. When nothing is cached yet, with `{ suspend: true }` (the default under React hooks) it throws a Promise; without it, it returns an empty result and `store.queryStatus(query)` reports `"pending"`.

Before:

```ts
const open = store.query(Issue).where("teamId", id).where("status", "todo").all(); // runs the TS engine now
const n = store.query(Issue).where("teamId", id).count();
const report = store.query(Issue).where("teamId", id).explain();
```

After:

```ts
const open = store.query(Issue).where("teamId", id).where("status", "todo").all(); // cached result, or suspends
const n = store.query(Issue).where("teamId", id).count({ suspend: false }); // 0 while pending
const pending = store.queryStatus(store.query(Issue).where("teamId", id)) === "pending";
const report = await store.query(Issue).where("teamId", id).explain();
await store.preload(store.query(Issue).where("teamId", id).limit(50)); // route loaders, hover
```

`.filter(fn)` (JS predicates) keeps working by running over the full cached result of the declarative part, which therefore subscribes without `limit`. *Decided here, owner may overrule:* it stays, with a dev warning when the declarative part matches over 2,000 rows, because it is the one read that scales with matches.

### 8.3 Point reads and models

Before:

```ts
const issue = store.get(Issue, id); // TS engine
const all = store.all(Team);
const col = store.where(Issue, "teamId", id); // ReactiveCollection over the mirror
```

After: same calls. Inside a tracked render, `store.get` returns the cached model or suspends (`getSuspense` semantics, also for rows the server has, not only partial loads). Outside one (an event handler, a timer, a test) nothing can suspend: `store.get` returns the cached model or `undefined`, and `await store.load(Issue, id)` (and `await store.preload(query)` for queries) fetches first. A handler normally acts on a row that is on screen, which is pinned in the cache (section 9), so the synchronous call keeps working there. *Decided here, owner may overrule:* `undefined` for an uncached row outside render, not a throw. `store.all(M)` is `store.query(M).all()`; `store.where(M, index, value)` is a live query on that equality key, and its `ReactiveCollection` keeps `items` (suspending) and `current` (previous or empty).

### 8.4 Relations through snapshot proxies

`issue.team` (`@belongsTo`) is `store.get(Team, issue.teamId)`; `issue.comments` (`@hasMany`) is the live query `store.where(Comment, "issueId", issue.id)`. The snapshot proxies in `packages/react/src/snapshot.ts` keep tracking the same way; a relation read that is not cached suspends the reading component, as partial loads do today. No signature changes.

### 8.5 Commands that read

`defineCommand({ apply(ctx) })` keeps its signature; `ctx.current` is the engine's row in the host. Commands must be passed to `serveSyncbaseHost` (and to `createInProcessHost`), not only to the store. A command name the host does not know is rejected with an error at `mutate` time.

### 8.6 CRDT and Yjs fields

The `Y.Doc` (or other CRDT document) behind `@crdtField` and `useCrdt` lives on the main thread, because editors bind to it. Local updates go to the host as `crdtUpdate` ops; the host folds them (Rust `yrs`) and sends remote updates to tabs that hold the document as update bytes, not as a folded state, so the tab applies them to its live doc. The first open sends the folded state once. `useCrdt` and `CrdtFieldController` keep their signatures. `store._peekCrdtState` becomes a `read` of the field.

### 8.7 `@syncbase/react`

`useQuery`, `useModel`, `useCollection`, `useCrdt`, `useAwareness` keep their signatures. New:

```ts
const pending = useQueryPending(query);              // true while a re-run after a change is in flight
usePreload((store) => store.query(Issue).where("teamId", hoveredTeam).limit(50)); // fire and forget
```

### 8.8 Examples

- `examples/linear`: `IssueList` filters and sorts `useCollection(store.where(Issue, "teamId", ...))` in JS (`.filter(...)`, `.sort(...)` on the result). It becomes one declarative query: `store.query(Issue).where("teamId", id).whereExpr(activeFilter).search(q).orderBy("sortOrder").limit(...)`, so the main thread receives only what it renders. Route changes (`setRoute`) run in `startTransition` and call `store.preload` for the target view; team links preload on hover. `useQuery((s) => s.all(User))` stays (small model). The worker file moves to `serveSyncbaseHost` with the commands.
- `examples/issues`: `useCollection(team.issues)` stays; the warm-up `st.all(Team); st.all(Issue)` becomes `store.preload(...)` of the first screen. The worker entry moves to `serveSyncbaseHost`.

## 9. Cache Policy and Memory

Retention:

1. Rows referenced by a mounted live query or model are pinned.
2. Rows of unmounted queries stay in an LRU capped by `maxCachedModels` (default 5,000 rows, *decided here, owner may overrule*); the query results themselves stay for `dehydrateAfterMs` (default 30 s) so going back to a view is synchronous.
3. Evicted rows are reported to the host in one `release` per turn.

Memory at 50k loaded rows (issues with descriptions, measured RSS growth):

| | today, worker mode | after |
| --- | --- | --- |
| worker (Rust engine) | 266 MB | 266 MB |
| main thread (mirror) | 283 MB (TS engine) | cache: 5,000 rows at about 6 KB decoded = 30 MB; rows not rendered stay encoded at about 1.4 KB |
| total | about 550 MB | about 300 MB |

The worker's own resident layer costs 5.3 KB per row at 50k (memtable row, postings, full-text tokens); 32 MB of decoded blocks for flushed rows is the block cache budget (`setBlockCacheBytes`).

## 10. Frame Budget and Flicker

### 10.1 Main-thread cost per frame

| work | 50-row result | 2,500-row result |
| --- | --- | --- |
| receive frame (transfer) | under 0.05 ms | under 0.05 ms |
| decode rows | 0.08 ms | 3.6 ms eager; about 0.1 ms lazy (rendered rows only) |
| apply to cache, bump signals | proportional to changed ids | proportional to changed ids |
| today: run the query in the TS engine | 36 ms | 36 ms |

Nothing scales with loaded rows. Pass/fail target (Phase 3, Chrome, 50k rows): main-thread script time per update under 2 ms for a 50-row view and under 4 ms for a virtualized 2,500-row view, excluding React render.

### 10.2 Worker query latency

Target: p95 under 8 ms per query at 50k rows, re-run of all affected subscriptions of one change under 8 ms at p95 for a screen of 10 subscriptions.

| query (50k rows, WASM, memtable / flushed) | p50 | meets 8 ms? |
| --- | --- | --- |
| count of 2,500 | 2.6 / 3.2 ms | yes; counts from postings (RFC 0003 executor) would make it under 0.5 ms |
| list 50 of 2,500, unsorted | 2.9 / 3.3 ms | yes |
| list 50 of 2,500, sorted on `priority` | 13.1 / 15.7 ms | **no**: needs the ordered-index top-k of RFC 0003 Phase 4b |
| full-text top 20 | 0.7 / 0.8 ms | yes |
| index scan of 2,500 rows | 4.8 / 5.1 ms | yes; only `.filter(fn)` and unsized collections need it |
| point read | 1.9 / 2.4 us | yes |

Phase 1 cannot meet the target for sorted lists before Phase 4b lands; that is why this RFC starts after it.

### 10.3 Worker responsiveness

A query waits behind whatever engine call is running. Worst single calls today at 50k rows: `flushL0` 721 ms, eviction of 5,000 flushed rows 448 ms, a hydrate batch of 5,000 rows 34 ms. A memtable checkpoint (RFC 0003 section 8.4: the engine folds its replay log into one object once the log passes twice the memtable) encodes the whole memtable in one call and is not measured; it belongs in the same list. Rules:

- Hydration is fed in slices of 500 rows (about 3.5 ms each).
- `flushL0`, memtable checkpoints, compaction, index merges and evictions of flushed rows run as resumable jobs with a step budget of 4 ms, like `IndexMergeJob` (RFC 0003 section 6.3). The engine keeps serving reads between steps from the memtable and the old segments.
- The host's queue runs `subscribe` and `read` ahead of background job steps and server batches.

Target: worst queue delay for a query under 8 ms, so worst click-to-result under 16 ms plus the query.

### 10.4 React rules

1. Host updates are applied with `runInTransition` from `packages/reactive`, so they notify observers with `UpdatePriority` `"transition"` and `useTrackedRender` renders them in `startTransition`. Patch-layer writes notify with `"urgent"`.
2. A mounted query keeps showing its previous result until the new one arrives; a change never empties it. `ReactiveCollection.current` and the non-suspending reads return the previous result.
3. A query whose key changes (route, filter, search text) inside a transition suspends; React keeps the previous screen and `useTransition`'s `isPending` is the pending state.
4. Suspense fallbacks show only on a first mount outside a transition with nothing cached. Route links call `store.preload` on hover and in route loaders, so most first mounts find a cached result.
5. A field edit renders in the same frame from the patch layer (urgent).

Expected click-to-paint at 50k rows:

| interaction | path | expected |
| --- | --- | --- |
| edit a field | patch layer, urgent render | same frame (under 16 ms) |
| change status, row leaves the list | patch (same frame) + round trip 3 to 4 ms + transition render | 1 to 2 frames |
| open a team view (preloaded on hover) | cached | 1 frame |
| open a team view (cold) | round trip 3.0 ms (50 rows) + render | 1 to 2 frames, previous screen kept |
| search keystroke | transition, round trip under 4 ms | 1 to 2 frames |

Slow worker (during a long job before 10.3 lands, or on a slow phone): the previous screen stays; after 150 ms `isPending` / `useQueryPending` shows a pending indicator; nothing is cleared.

## 11. Hosts Without a Worker

| host | engine | transport of frames |
| --- | --- | --- |
| Browser, SharedWorker | WASM in the SharedWorker | `MessagePort`, transferred |
| Browser, no SharedWorker (mobile) | WASM in the Web-Locks leader tab's dedicated worker; other tabs reach it through `BroadcastChannel` relaying in the leader | `postMessage` |
| Browser, single tab, dedicated worker | WASM in the worker | `postMessage` |
| Bun / Node tests, SSR, server tools | WASM in-process (`createInProcessHost`) | direct calls; frames passed by reference, delivered in a microtask so ordering matches the worker |
| React Native | native engine (`syncbase-ffi`) on a background thread | JSI binding passing `ArrayBuffer`s |
| Store without persistence | any of the above with in-memory storage | same |

SSR renders from a store whose live queries were awaited with `store.preload` before `renderToString`; a read of something not preloaded suspends, which streaming SSR handles. Tests use the in-process host, so they run the same protocol as the browser.

## 12. What Is Deleted

- `packages/client/src/query-engine.ts` (2,763 lines) and `MemoryLocalEngine` with the TypeScript merge, posting and overlay code in `storage.ts`.
- The mirror in `worker-engine.ts` and the synchronous read half of `LocalEngineAdapter`.
- The TS/Rust parity suites (including the fast-check `WasmLocalEngine` / `MemoryLocalEngine` parity test) and the TypeScript BM25 scorer vectors check (`indexBm25Score`), kept only while `MemoryLocalEngine` existed.
- Server users of `MemoryLocalEngine`: `packages/runtime/src/fanout.ts` uses one as a hot row cache (`exportConfirmedRows`, `applyServerBatch`); it switches to the WASM engine the runtime already loads. `WorkspaceSequencer` without `wasm` falls back to `MemoryLocalEngine` and `JsonFallbackSegmentCodec`; the fallback is removed and WASM is required (it is auto-loaded today).

## 13. Implementation Plan

Starts after RFC 0003 Phase 4b. `main` stays green after every phase; until Phase 4 the mirror keeps serving reads so no phase changes what users see before it is verified.

| Phase | Work | Verification (pass/fail) |
| --- | --- | --- |
| 1 | Host side: subscription table, footprint test in Rust (section 6.3), `update` frames with row fills and the sent-version map, `appliedLocalSeq` and rejects, resumable `flushL0` / eviction / compaction jobs and the prioritized queue (10.3), `serveSyncbaseHost`, `createInProcessHost`. Runs next to today's mirror: the tab subscribes and compares, nothing reads the cache | Differential suite in Bun: random op streams (server batches, local writes, rejects, overlays, hydration, eviction, reconnect and rebootstrap, two and three tabs on one host, leader change) and random query specs; after every step each subscription's latest result equals a fresh query on the host engine at the same epoch, and every id in a result has its row in the tab. Rust property test: the footprint test never skips a subscription whose result changed. Worker latency benchmark at 50k rows: query p95 under 8 ms for the queries of 10.2 except index scans, worst queue delay under 8 ms during `flushL0` and hydration |
| 2 | Main-thread cache and patch layer behind the existing `SyncedStore` API: queries, `get`, `where`, relations and commands read the cache; `explain` async; `queryStatus`, `preload`. The mirror still exists and is checked against, not read | Differential suite of Phase 1 extended to cache contents: after every step and after the host's `update` is applied, every cached result and row equals the host engine's; with writes in flight, cached rows equal host rows with the unacknowledged patch entries applied; rejects leave no trace. Existing client, React and example tests pass unchanged except the listed API changes |
| 3 | React bindings (`runInTransition` for updates, `useQueryPending`, `usePreload`), examples switched (section 8.8), Chrome benchmark harness | Chrome, 50k issues, `examples/linear` scripted: click-to-paint p95 under 33 ms for status change, view switch and search keystroke; no dropped frames (no frame over 50 ms) while a server batch of 1,000 rows and a `flushL0` run; main-thread script per update under 2 ms (50 rows) and 4 ms (2,500 rows virtualized); no Suspense fallback rendered after first paint in the scripted session |
| 4 | Delete section 12. Fanout and sequencer on WASM | Full test suite, runtime suites, `bench:engine` and the Chrome benchmark rerun; bundle size of `@syncbase/client` main-thread code recorded (expected to fall by the size of `query-engine.ts` and `storage.ts`) |

## 14. Alternatives Considered

- **Keep the mirror, make it cheaper.** Any mirror holds every row twice and needs the TS engine to agree with Rust; the parity suites are the cost.
- **A minimal Rust engine on the main thread** (row store plus a small evaluator, second bundle). Rejected by the owner: two bundles, a second evaluator that must agree, and engine work back on the main thread.
- **The main thread opens the worker's segment and index files** (read-only, through OPFS sync handles or `SharedArrayBuffer`) and runs reads itself. Rejected for now: it needs the engine on the main thread anyway, cross-origin isolation for shared memory, and a protocol for the memtable and overlays that are not in files. Could return later as a read path for very large scans.
- **Structured clone of decoded objects.** About twice the main-thread cost and 2.7 times the round trip at 2,500 rows (section 2).
- **`SharedArrayBuffer` for frames.** Saves the copy into the transfer buffer (under 1 ms at 3.5 MB) but requires COOP/COEP headers on every app. Kept as an option.

## 15. Open Questions

1. **Server rows pre-encoded.** Bootstrap and partial loads could arrive from the server already in the row codec, so the host hydrates without JSON parsing and can forward rows to tabs unchanged. The host's own encode of 50k parsed rows into the codec costs 27 ms; the JSON parse of the response before it is not measured here.
2. **Patch layer reach.** Field-overwrite previews only. Do commands need declared previews, and do list reorders (fractional order fields) feel slow at one round trip?
3. **`.filter(fn)` predicates.** They force the whole declarative result to the main thread. Remove them in favour of `whereExpr`, or keep with a warning (decided here: keep with a warning)?
4. **Cache default.** 5,000 rows is a guess; measure against `examples/linear` sessions.
5. **Footprint precision.** The first version re-runs every subscription of a model without an equality key on any change to that model. If boards with many such queries re-run too often, the footprint can add range bounds and text tokens.
6. **Lazy decode threshold.** 200 rows is a guess; Phase 3 measures.
7. **React Native threading.** Whether JSI calls from a background engine thread need their own queue, and whether Hermes `ArrayBuffer` transfer is zero-copy.
8. **SSR without WASM.** Edge runtimes that cannot instantiate WASM would need the server to render from `remoteQuery` results; not designed here.
