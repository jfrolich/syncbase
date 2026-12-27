# RFC 0004: Engine in the Worker, Cache on the Main Thread

- **Status:** Phase 1 (host side) implemented; Phases 2 to 4 open. Decisions marked *decided here, owner may overrule* were made by the author without a review; *decided in Phase 1* marks what the implementation settled.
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

**Who runs sync** (*as built in Phase 2b*, `packages/client/src/host-sync.ts`). The host runs the whole sync loop, once for all its tabs: connect, the first bootstrap (in slices), catch-up and gap repair, rebootstrap, live server batches (partitioned or not, with `durableSeq` and the speculative relay's rollback), partial loads, sync groups, revokes and evictions, reconnect backoff and the retry of a failed catch-up, offline handling, and sending pending writes upstream. A tab sends small requests on its port and never receives rows except as row fills of its `liveUpdate` frames:

| tab to host | what the host does |
| --- | --- |
| `sync { connect, params: { clientId, userId, syncGroups, schemaVersion } }` | registers the tab's parameters; bootstraps or catches up, then opens the one upstream connection (shared by every tab) |
| `offline` | the tab no longer wants the connection; it closes when no tab does |
| `sync { setSyncGroups }` | recomputes the union of every tab's groups: purges rows of groups that left, and connects again when the replica lacks a group: the server may give it now. (A tab that connects and asks for a group the user lacks leaves an open connection as it is.) |
| `sync { loadPartial }` | fetches slices it has not loaded (one batched round trip) and keeps them |
| `sync { rebootstrap }`, `sync { status }` | a rebootstrap the app asks for; the current status |
| `remote { method }` | forwards `remoteQuery`, `remoteAggregate`, `remoteExplain` to the upstream transport |

The host answers each with a small result and pushes a `syncStatus` (connection, bootstrapped, syncing phase and rows, head and partition cursors, `durableSeq`, pending count, groups, error, upgrade block) to every tab when it changes. *Tabs that disagree* (*decided in Phase 2b*): the host syncs the union of its tabs' sync groups and slices; the first tab to connect after a reload only adds its groups to the replica's (it never purges what other tabs, not yet back, rely on); `setSyncGroups` and the server remove groups. The server says on every connect which of the groups asked for the user has (section 6.8). The connection's `clientId` and `userId` are the first connected tab's (one device, one user). A tab of another schema version is refused (section 8.1).

## 5. Data Ownership and Consistency

The host is the only source of truth on the device. The cache is a view of the host at an epoch: a counter the host bumps on every engine change (server batch, hydration, local write, reject, overlay change, eviction). Every message from host to tab carries the epoch, and the cache applies messages in order, so a tab never shows a result older than one it has shown.

Within one message, results and rows are consistent: the host computes all affected results at the same epoch and sends the rows they reference in the same frame. A tab therefore never renders an id whose row it does not hold, except rows of a result it chose to receive without rows (`ids` mode, section 6.2).

**Updates in parts** (*decided in Phase 2*). An update the host splits to stay in its budget (10.3) arrives as several `liveUpdate` messages; every part but the last says `more: true`. The cache holds rows, results, reads, removals, `appliedLocalSeq` and rejects until the last part and applies them together, so a screen never shows half of one change. The one exception is the first result of a new subscription, which applies at once with its rows when none of them replaces a version the tab has (nothing showed before it). (Rows used to apply as each part arrived, so a list showed one row of a commit next to the other's old version: `sync loop with access` seed 2318564686.) When the last part has nothing to send (its re-runs changed nothing), the host sends `liveUpdateEnd` so the tab applies what it held. While an update is mid-way the cache does not evict (section 9): rows a held result names are not pinned yet, and releasing one makes the host send it again. Each message also carries the host's `status` (`headSeq`, pending write count).

**Epochs per host** (*decided in Phase 2*). A tab that reaches a new host (failover, a restart) counts that host's epochs from 0. It keeps showing what it has until the new host answers its subscriptions again, then replaces it.

## 6. Protocol

All messages are binary frames (`Uint8Array`, transferred). A frame is a u32-length JSON header followed by row sections in the engine's row codec (`RowKey::encode`, `RowState::encode`; `packages/client/src/row-codec.ts` is the TypeScript side and is already used at the WASM boundary).

### 6.1 Tab to host

| message | fields | meaning |
| --- | --- | --- |
| `subscribe` | `subId`, `spec` (`QuerySpec`), `overlay?`, `confirmed?`, `mode` (`rows` / `ids` / `count` / `aggregate` / `get`), `ids?` (for `get`), `syncFilter?` | Start a live query. The host answers in its next `update`. Point reads that should stay live are `get` subscriptions (*decided in Phase 1*). |
| `unsubscribe` | `subId` | Stop it. The host forgets the subscription. |
| `read` | `reqId`, `keys` | One-shot row fetch (point reads, relation targets not in cache). |
| `mutate` | `localSeq`, `clientEventId`, `op`, `overlay?` | Optimistic write. `op` includes `command` ops, executed in the host. |
| `release` | `keys` | The tab evicted these rows from its cache (batched, section 9). |
| `overlay` | `create` / `discard` / `promote`, `name` | Named overlay lifecycle. |
| `control` | `connect`, `setSyncGroups`, `evict`, `flush`, ... | Everything `SyncedStore` forwards today. |

### 6.2 Host to tab

One message type, `update`, sent at most once per host turn per tab (`{ type: "liveUpdate", frame }`, the frame transferred):

```
update {
  epoch,
  appliedLocalSeq,                // highest localSeq of this tab the host has processed (applied, or rejected and listed in rejects)
  rejects: [{ localSeq, clientEventId, error }],
  confirmed: [localSeq],          // this tab's writes the server confirmed (decided in Phase 1, see 6.7)
  results: [{ subId, ids, total?, hasNext, nextCursor?, scores?, count?, aggregate?, error? }],
  rowViews: [{ view?, count }]    // the row section, grouped by view (default, an overlay name, "__confirmed")
  rows: section of (key, RowState) // rows referenced by results or reads that the tab does not hold at this version
  removed: [{ view?, model, id }] // rows deleted or evicted that the tab holds, or dropped by the held-row bound
  reads: [{ reqId, found: [key] }]
}
```

`results` lists only subscriptions whose output changed. A subscription whose ids, totals and cursor are unchanged but whose rows changed costs only its rows. A subscription that cannot run (an overlay that does not exist, an invalid spec) answers a result with `error` and no ids. Errors of other messages (an overlay action on a missing overlay, an unknown model) answer `{ type: "liveError", subId?, error }`.

**Implementation (Phase 1).** `syncbase_core::live` (`crates/syncbase-core/src/live.rs`): `LiveTable` holds the tabs, their subscriptions and held rows; `WasmEngine` routes every write through it (`applyLocal`, `applyServerBatch`, `hydrateRows`, `evictRows`, `purgeUnauthorizedRows`, `clear`, `finishLoad`, `importSegment`, overlay calls) and exposes `liveConnect`, `liveSubscribe`, `liveUnsubscribe`, `liveRead`, `liveRelease`, `liveMutate`, `liveTakeUpdate`, `liveRunFresh`, `liveStats`, `liveSetMaxHeldRows`, `liveHeldRows`. With no tab connected a write costs nothing extra (the engine is called directly). Writes only mark subscriptions; `liveTakeUpdate(tab)` re-runs the marked ones once per host turn and encodes the frame, so a server batch of 250 events re-runs each affected subscription once.

*Phase 3b, one paint per interaction* (*decided here*). The unit a screen needs whole is the set of queries one render reads (a list view's page and count per status group: ten subscriptions), not one subscription. Two rules give it:

- **A render asks for all its queries at once.** A read that is not cached no longer throws at the first miss: inside a render it registers its promise and returns as if empty, the render goes on and subscribes every other query it reads, and the render then suspends on the first registered promise (`suspendOn` / `deferringSuspensions` in `@syncbase/reactive`, used by the cache, partial slices and point reads; section 8.7). The host answers the ten subscriptions in one turn, so a cold view costs one round trip, not ten, and its results arrive together.
- **A change arrives whole.** An update in parts applies with its last part (section 5), so a status change that moves a row between two groups changes both pages and both counts in one commit. First results may apply as their part arrives; a render reading several of them suspends until the last it reads is in, so nothing renders a view's header with the rows of another update.

Pinned by `packages/react/test/flicker.test.tsx` ("RFC 0004 Phase 3b: one paint per interaction"), which delivers the host's messages one at a time and records every committed screen: a cold switch to a grouped view keeps the previous view and completes from the host's first answers (it failed before the deferred suspensions: the first answers held one query), a server batch moving two rows between groups, a status change (the new status in the click's commit, then the row moves in one commit), a group's next page keeping the rows shown, and a field edit that renders only the edited row. Every screen is checked whole: a group's count equals its rows and no row shows in two groups. The Chrome harness checks the same on the real app (section 10.5).

### 6.3 Which queries a change affects

*Decided in Phase 1 (deviates from the draft, which planned a posting-key diff):* the test compares each changed row's **old and new version in the subscription's view** and evaluates the subscription's own filter on both with `eval_filter_in`, the executor's row check, so it cannot disagree with the executor; posting keys and `AffectedRow` field lists are only a cheaper approximation of that and were not needed. Before a write the host reads the rows the write can change (its expansion: a command runs against the view's rows, a batch's inner ops count; plus the rows the pending writes of every overlay touch, which a rebase recomputes) in every view a subscription or held row needs: the *probe*. After the write it reads them again, adds every row the engine reported, and for each row whose version changed in a view, with `mo` / `mn` whether the old / new version matches (live, allowed by the subscription's sync filter, and the filter):

| subscription | re-run when |
| --- | --- |
| `get` (point reads) | the row's liveness changed (contents are row fills) |
| `count` | `mo != mn` |
| `aggregate` | `mo` or `mn` |
| hits (`rows`, `ids`) | `mo != mn`; or both match and the row's sort tuple changed (a row in the result with an unchanged sort tuple costs only its row fill; one outside a limited window stays outside); or the query scores full text and the row's liveness, sync groups or any full-text field changed (BM25 statistics of the view, and with them every score, changed) |

A row the probe did not predict (a command re-expanded on a rebase to other rows) counts as unknown and re-runs every subscription of its model in that view. A write predicting more than 4,096 rows, or rows it cannot name (a purge, a rebootstrap, a segment import, a migration), re-runs every subscription of the models involved (all of them for an unnamed write), and the footprints are recomputed for the new schema. Candidates come from an index, so a change never visits every subscription: a subscription with a top-level equality (`field = value`, also `_id`) is filed under that value and is only a candidate for rows whose old or new version holds it; the others (and full-text-scoring ones) are candidates for every row of their model. Measured share of subscriptions re-run per change on the benchmark screen (10 subscriptions over 50k issues, one patch of status and priority per change): 17% with the rows in memory, 14% flushed (`benchmarks/engine/results/rfc0004-phase1-worker.md`); 0% when a patch changes nothing a subscription filters or sorts on.

Verification: `crates/syncbase-core/tests/live_footprint.rs` drives random op streams (server batches with puts, patches, deletes, recreations and sync-group moves; confirmations and rejects; local writes and batches; overlay create, apply, promote, discard; hydration, eviction, purge, flush, compaction, checkpoints, a rebootstrap, a migration that changes the schema; subscribe, unsubscribe, release, reconnect) over random subscriptions of every mode and view and checks after every op that each latest result equals a fresh run, that every result row is in the tab at its current version, and that host and tab agree on held rows. Mutating the test (dropping the statistics rule, the sort rule, the aggregate rule, or the old value from the candidate index) makes it fail.

### 6.4 Row fills

The host keeps per tab a map `(view, key) -> sent version`. *Decided in Phase 1:* the version is a 64-bit hash of the row's encoding (an optimistic edit does not move `updatedSeq`, so `updatedSeq` alone cannot tell two optimistic versions apart). A row goes into an `update` when a result references it and the tab's version differs, or when the tab holds it and it changed; a held row that is deleted, evicted or leaves its view (an overlay discarded or promoted) is listed in `removed`. `release` removes entries; a released row that a live result still references is sent again with the next update, so every id of a result keeps its row in the tab.

**Bound** (*decided in Phase 1*). The map holds at most `max(maxHeldRows, rows referenced by the tab's live results)` entries; `maxHeldRows` defaults to 20,000 (four times the 5,000-row cache default, `liveSetMaxHeldRows`). Past it the host drops the oldest entries no live result references and lists them in `removed`, so the tab drops them too: the host never believes a tab holds a row it does not, and a row dropped this way is sent again when a result references it. A tab that drops cache entries on its own reports them with `release`.

### 6.5 Optimistic writes

1. The tab assigns `localSeq` (monotone per tab) and `clientEventId`, appends the write to its patch layer, and re-renders models it holds with the patch applied (urgent priority, same frame).
2. It posts `mutate`.
3. The host applies the write to the engine (`applyLocal`), re-runs affected subscriptions of **every** tab, and sends `update` with `appliedLocalSeq` for the writing tab.
4. The tab drops patch entries with `localSeq <= appliedLocalSeq`: the rows in that update already include them.
5. A rejected write (validation in the host, or later by the server) arrives in `rejects`, together with rows and results recomputed without it. The tab drops its entry and shows the rows as sent. `onReject` callbacks fire on the main thread.

*As built in Phase 2b:* `new SyncedStore({ onReject })` is public on a host-backed store: `onReject({ clientEventId, localSeq, error, op })` fires once per refused write of this tab, with the op as the tab wrote it (`StoreReject`, exported). It covers the host's and the server's rejects; the write's promise rejects as well. Pinned by `host-sync.test.ts` ("onReject carries the refused write").

**Idempotency** (*decided in Phase 1*). A `mutate` whose `clientEventId` is in the engine's pending list (default view, or the named overlay it targets), or among the last 16,384 ids the host applied, is not applied again; `appliedLocalSeq` covers it either way. A write the engine refuses (validation, an unknown command, a missing overlay) is a reject in the same update. Server rejects of a tab's write reach that tab through the host's map of unsettled `clientEventId`s to `(tab, localSeq)`.

**Durable pending queue** (*decided in Phase 1*). The host owns the writes it acknowledged. A write of the default view the engine applied goes into `pending.sbw1` (the existing file and format: `encodeWire({ schemaVersion, writes })`, the op as the tab wrote it), next to the mirror tabs' entries (`savePending`), marked `host`. The file holds a write before the tab is told it is acknowledged (since Phase 3b with `ackCap` and `liveAck`, below, so results do not wait for the save; without OPFS there is no file and no wait), so an acknowledged write survives the host's restart. The file drops a write once the engine settled it (a confirm, a reject, an eviction or purge that dropped it), and a flush writes it before the manifest, so a manifest that contains a write's effect never sits next to a file that still lists it. A new host restores its entries into its engine (commands registered first) in `localSeq` order, and the engine keeps those numbers: it numbers new writes after them and puts one restored later back in its old place; the mirror's entries stay in the file for the tabs that restore them (`exportSnapshot` returns only those). Upstream, the host sends each pending write once per connection: when it is written while connected, and on every (re)connect the ones that connection has not carried, restored ones included; the server drops a `clientEventId` it already committed. An overlay promote moves the draft's writes into the queue (the engine reports them; the host converts its ops back with `rustJsonToOp`). Cost: one OPFS write of the pending queue per update round that follows writes (coalesced), and `pendingClientEventIds` (the ids only) per update round while the host has pending writes. Window left: a confirm the host applied but did not yet write to the file when it dies is restored and sent again; the server answers it as already committed. Verified by `host-live.test.ts`: a `hostKill` action (no flush; the new host must restore exactly the pending writes, and the server re-delivers what its state lacks) in the random streams, the check that the default view has each pending write once and only writes a tab sent, and a kill-and-reopen with a different tab and a counting transport.

*Phase 3b: results do not wait for the disk.* Waiting for the `pending.sbw1` write before every update round put an OPFS write (17 to 30 ms measured in Chrome) between a status change and its result. Now an update goes out as soon as it is computed. While a save of the queue is in flight the update carries `ackCap` (the highest `localSeq` of that tab the file already holds), and the tab treats only writes up to `ackCap` as acknowledged: its patch entries, promises and re-send list wait for `{ type: "liveAck", appliedLocalSeq }`, which the host posts once the save lands. Rows and results apply at once; only the acknowledgement waits. So an acknowledged write still survives the host's restart, and the screen no longer waits for the disk. A `liveAck` that arrives while an update is mid-way applies with its last part. Rejected writes leave the re-send list even when their acknowledgement is capped. `sync()` waits until no unacknowledged write is at or below its target.

The patch layer applies only field overwrites (`put`, `patch`, `delete`) to rows the tab holds. That is not a merge rule: it shows the value the user typed until the host's row, which contains the same write, arrives. It never changes result membership or order; those come from the host one round trip later (section 10.1). CRDT updates are not previewed: they are sent and their effect arrives in the next `update`.

*Decided in Phase 3b (overrules "commands are not previewed"): command previews.* A command may declare `preview(ctx)` next to `apply` (`CommandDefinition.preview`, `command.ts`). `runCommand` runs it on the main thread against the cached rows (`ctx.get` reads the patch layer) and puts the field overwrites it returns into the patch layer with the command, so they show in the click's own frame and go with the command's acknowledgement or reject. The host still runs `apply`; the preview is never sent. **Membership rule:** a preview, like every patch, changes fields of rows the tab holds and never moves a row between results. A status change therefore paints the new status in the row where it is (same frame), and the row leaves its group, and the counts change, in one commit when the host's update arrives (one round trip, about one frame). Moving the row in the patch layer was rejected: the tab cannot know the row's place in the target group's page (its `sortOrder` neighbours may not be cached) or the group's count, so the row would jump twice. examples/linear's `moveIssueStatus` uses one function for both `apply` and `preview`.

**As built in Phase 2** (`packages/client/src/cache.ts`):

- The patch layer is a list of `{localSeq, view, op}` plus an index by row. `row(view, model, id)` is the host's row with that row's entries applied; nothing else reads it.
- Entries with `localSeq <= appliedLocalSeq`, and rejected ones, are dropped in the same synchronous step (one `batch`) that applies the update's rows. The rows a dropped entry touched are re-hydrated from the host's row, so a reject leaves no trace. A field the host's row lacks shows its initializer value again, observed or not.
- A server change to a row under a pending write shows at once, with the write still on top.
- *Decided in Phase 2, rules for membership:* the patch layer never moves a row between results. Two exceptions. A row this tab deleted leaves every result at once: results are filtered when their items are built, without a re-run. A row this tab created is visible to `get` at once, but enters query results only with the host's update. After a write to a row the tab does not hold, the cache asks the host to `read` it, so `get` keeps showing it once the patch is dropped.
- `save()`, `delete()`, `runCommand()` and the other write calls resolve once the host has processed the write (`appliedLocalSeq` covers it), and reject with the host's or the server's reason. They do not resolve on the server's confirm.
- A host-backed store never sends writes upstream; the host does (above).

### 6.6 Named overlays

`createOverlay`, `applyLocalToOverlay`, `promoteOverlay` and `discardOverlay` become `overlay` and `mutate { overlay }` messages. Subscriptions with `overlay` run in that overlay. The tab's patch layer keeps overlay writes separately so `query.inOverlay(name)` previews them like default writes.

### 6.7 Several tabs

With a SharedWorker (or the Web-Locks leader's worker) the host serves every tab. Subscriptions, sent-version maps and `appliedLocalSeq` are per port. A write from tab A re-runs tab B's subscriptions, so B sees A's optimistic rows with the same latency as A sees its own membership changes. When the leader changes, tabs resubscribe every live query and reset their sent-version map (the new host starts with an empty one), then drop their patch entries as the new host acknowledges the writes the old one forwarded; writes the old host never received are re-sent from the patch layer, which still holds them. *Decided in Phase 1:* a host's first message to a tab is `{ type: "liveHost", durable }`. A durable host (OPFS) acknowledges a write only once `pending.sbw1` holds it (section 6.5), and a new host restores the queue, so the tab forgets a write once `appliedLocalSeq` covers it: it re-sends only unacknowledged writes (`LiveHostClient.rebind`). A host without durable storage (in memory) loses its queue with it, so for such a host the tab keeps the `confirmed` re-send list: a write it acknowledged stays until `confirmed` (or a reject) names it and is re-sent, in `localSeq` order with the unacknowledged ones. Phase 2 keeps such writes out of the patch layer (they are in the host's rows). A re-send is safe because the host drops a `mutate` whose `clientEventId` it has pending or already applied (the engine's pending list and the server's dedup table are keyed by it), and answers it with the current `appliedLocalSeq`. The `confirmed` field stays in `update` for those hosts.

*Found and fixed in Phase 1:* promoting a named overlay created from the optimistic view appended the default view's pending writes it carried a second time (each applied twice, and sent twice), and a server batch left the copies of the writes it settled in such a draft (the confirmed state now holds them, so the draft applied them twice). A promote now appends only writes the default view does not have pending, and a server batch drops the writes it settles from every overlay, in the engine and in `WasmLocalEngine`'s bookkeeping (`overlay_state_machine.rs` model updated, pinned by `promoting_a_fork_of_the_optimistic_view_applies_each_write_once`).

### 6.8 Reconnect and rebootstrap

Unchanged in the host. A rebootstrap that replaces rows bumps the epoch and re-runs every subscription; the tab receives full results and the changed rows in one `update`, so the screen changes in one commit.

*As built in Phase 2b* (the host's sync loop, `host-sync.ts`; the store sends no engine requests for sync):

- **First bootstrap, in slices.** The host fetches the snapshot, then ingests it model by model, smallest first, in chunks of `bootstrapChunkRows` (default 512) rows, each a queue task the engine slices further (10.3), so live queries of other models are answered between chunks.
- **Queries subscribed during a first bootstrap** (*decided in Phase 2b*). From the moment a tab asks to connect an empty replica, live queries of every model the bootstrap loads (`instant` models) are held: their first answer comes once all rows of their model are in, so no result shows half a bootstrap; a query of a model already in (or one the bootstrap does not load) is answered at once. Views of a tab that never asks to connect (offline from the start) are answered from the replica as it fills. A failed bootstrap releases the held queries with what the replica has. Checked by `host-live.test.ts` (views mounted while the first bootstrap and a `freshBootstrap` run show nothing but pending, then the final value) and `host-sync.test.ts` (a 2,000-row bootstrap: the 50-row view's tab receives at most its 50 rows, and only `liveUpdate`, `syncStatus` and small results).
- **Rebootstrap** keeps the screen: the host fills a second engine beside the replica ([RFC 0007](./0007-one-owner-for-saved-data.md)) with the snapshot, the slices it holds and the rows it follows by id, catches that copy up, then swaps it in and sends one update. Until then the replica goes on, and an error, a clear or a lost group changes nothing. On disk the change is one write too: the replica saved before stays until the new one is flushed, and one manifest write switches over. The engine's manifest says what the replica covers, so a saved manifest always means a complete replica, and nothing guesses it from the cursors. A first load that was killed starts again; pending writes and drafts are in files of their own. `opfs-kill.fuzz.ts` kills the host after every storage write of a first load, a rebootstrap, a group change and a migration, and fills the storage at each. A server batch that adds rows and evicts others (`evictedKeys`), and a partial load that has to catch up first, are also one update.
- **Catch-up and gaps.** A batch whose `prevSeq` (or partition cursor) is ahead of the replica makes the host catch up first (`fetchDelta`, paged; a trimmed log answers `rebootstrapRequired`). A `hello_ack` with another data ID (`dataIds`) than the one saved with the rows means the server lost its data and started over: the host rebootstraps. One with the same ID and a head below the replica's cursor is of a server that lost its newest events: the host catches up without a target, and rebootstraps when the answer's head is lower too. A room does the same. A partial slice newer than the replica's cursor also catches up first, since hydration moves the engine's head; partial slices never move partition cursors.
- **Sync groups** are the union of the tabs' groups (section 4). The replica is saved with the groups it holds rows of. The host asks for those and the tabs', and the server answers with the ones the user has (`syncGroups` in `hello_ack`, `subscribed` and the bootstrap). The rows of any other group go, with the unsent writes on them reported in `droppedWrites`; a group whose rows the replica lacks makes it rebootstrap (`confirmGroups`). A tab may ask for `"all"`, and then the host does in every request, also after a restart: the groups it holds would leave out one that got its first row since. Another tab that names groups does not narrow it. So access that ended while the app was closed ends on screen with the next connect; offline the client cannot know. A rebootstrap that failed (server down) runs on the next connect, also after a restart. `setSyncGroups` with fewer groups and a server revoke purge at once. A purge keeps a row the user may read whose only change into a lost group was a pending write: that write is dropped and the row stays, because the server would not send it again (`sync loop with access` seed 3776248612). (A second group change while a rebootstrap was due used to save the grown groups, so a restart forgot the rebootstrap and the host applied the server's patches to rows it never had: `sync loop, regression seed 331756567`, fixed by keeping the held groups until the rebootstrap runs.)
- **Retries.** A failed connect retries with backoff (0.5 s doubling to 30 s) while a tab wants to be online; a catch-up that fails after a reconnect (the socket is up, the fetch is not) retries with the same backoff while connected.
- **Partitioned workspaces.** The host keeps the partition cursors (saved in the manifest) and maps partitioned batches onto the engine's single cursor; a delete from another partition than the row's last put is skipped while the row is live (a move whose destination put arrived first), its write answered as committed.

*Windows: a query of a partial model never downloads its slice (December 2026, decided here, owner may overrule).* The remote-first queries of the performance work answered a view from the server while the host downloaded the view's whole slice. At a million issues that download is the problem (a team of 100,000 issues with descriptions; the dev server ran out of memory building it), so the host no longer starts it. The replica holds a *window* of the slice: the rows the server's answers named.

- **What a view keeps** (one rule for every case below). A view keeps the result it shows until something at least as new comes: the server's answer, the end of the catch-up, or the tab's own write that changes it. So it shows no short or empty page while an answer is on its way.
  - *A server change that needs an answer.* When a row leaves a page that has more rows, or a row the replica lacked enters a list with a total, the engine does not send the shorter page or the old total (`Sub::is_short` in `live.rs`): the host has already asked the query again (`liveAsked`), and the answer brings both. A page asks for `SPARE_ROWS` (5) rows after its own, so the rows that move up are usually there and nothing waits.
  - *A new host.* A tab that rebinds sends the ids it shows (`LiveSubscribeRequest.shown`), and the engine keeps that result (`liveKeep`) until the host caught up once, and then has the list whole or an answer for it. Offline there is no catch-up, so the view keeps what it shows.
  - *The tab's own writes always show at once*, also in a view that keeps a result. A row the server takes away (a lost sync group) leaves at once too. A page's total, and the rows that follow the ones that left, come with the next answer: only the server knows them. So a page may show its old total, or be empty, until then.
  - *No answer:* when the request fails or is refused, the client is offline, or `ANSWER_WAIT_MS` (2 s) pass, the view shows what the replica holds (`liveUnanswered`), also when that is nothing: a short page is better than an old one. This includes a view kept over a rebootstrap or from the host before. A view that never had an answer is not released and stays pending.
  - *Whole commits:* when one row of a result kept from the host before goes out, for example through another view, the view's other rows go with it (`sync loop with access` seed 1043728364).
  - Not covered: a list of a model held whole (`instant`) has no answer to wait for. It keeps its result over a rebootstrap (one update), not over a killed host whose replica was behind.
- **Held until the first answer.** A tab subscribes with the slice its query binds (`LiveSubscribeRequest.slice`, from `.where(field, value)` on a partial model; it is not part of the cache key). If the host does not hold the slice whole, the engine holds the query (`liveHoldRemote`, `Remote::Waiting` in `live.rs`): no update carries a result for it, so the tab shows pending, never the replica's part of the slice. The tab starts no load: `trackSlice`, `_hostSlice` and the slice half of `preload` and `isCached` are gone.
- **The server answers, the engine runs.** The host subscribes to the slice's events first (`trackWindow`: the slice's subscription hash, saved with the replica as a window), then asks `POST /sync/query` (`askWindow`, `remoteAnswer` in `shared-syncbase-host.ts`): all fields, the replica's groups (`syncGroups` in the body, intersected with the caller's own on the server). The answer's rows are hydrated into the replica (`hydrateAnswer`), and the engine then runs the query itself over the rows it holds (`liveWindowAnswer`, `Remote::Window`). So a view is a local query like any other: the tab's own writes move rows in and out with the write's own update, also offline, and an answer is taken with writes pending.
- **Facts.** What a part of the slice cannot tell comes from the answer: the count (asked as `limit: 1, includeTotal`), `total`, `hasNext`, `nextCursor`, an aggregate's groups (`POST /sync/aggregate`). A count and a total are the server's number plus the matching rows the engine saw enter, less those it saw leave, since (`Sub.window_adj`; the pending writes at the time of the answer included, `pending_count_delta`). Hydrations and evictions do not move them (`Change::Held`), and neither does a server event for a row the replica lacked or held incomplete (`Change::Server`): a put of such a row may be of a row the server had already, in its number or not, so counting it moved a count the next answer took back (`sync loop` seed 102284662). The host asks again after such a batch, and that answer has the row. The engine can tell what a pending write changes only for a row whose confirmed version it holds, so before an answer with a count or a total is taken the host fetches, by id and once per write, the confirmed rows of its pending writes to the model that the replica lacks (`fetchPendingBases`; after a rebootstrap cleared them, a comment moved to another issue was counted in both: `sync loop` seeds 957976614, 664278031, 895753604). A command's writes to rows other than its own are not covered. An aggregate is the server's until the next answer.
- **No gaps.** The replica may hold rows that sort after the page the server sent (from another query's answer) with rows it lacks in between. A held row that sorts after the answer's `nextCursor` is not shown (`window_result`): when more rows leave the page than there are spare ones, the page waits for the next answer, and nothing moves up over missing rows. The host's own pending writes are the exception the server cannot see: a pending delete or move of the page's rows would leave the page short, or empty, until the server took the write. So a page is asked for with as many rows more as the host has rows of the model with pending writes, at most 100, besides the spare ones (`pendingRows`, `MAX_PENDING_ROWS` in `remoteAnswer`; not for a page ranked by score), and the engine then has the rows that move up (`sync loop` seeds 214053472, 195033490).
- **Asked again.** After a server batch that writes a field the query filters or sorts by, or puts, deletes or evicts a row of its model, the host asks the query again (`refreshWindows`, `touchedFields`, `touches`); a patch of any other field reaches the tab through the engine alone. One request per query at a time (a change that arrives meanwhile asks once more after it); at most 6 requests in flight, the newest query first (`askSlot`), so the view just opened does not wait behind the ones before. An answer older than a change already applied here does not replace a result that was answered before.
- **Catching up before an answer's rows.** Hydration moves the engine's head to the newest row, so the replica catches up first (`fetchDelta`) when a row of the answer is newer than its head, and, while this host has writes pending, when the answer's head is: the server may have counted a write the replica still holds as pending. A partitioned replica catches up before it takes any rows. An answer that is only ahead of the replica (no newer row, nothing pending) is taken as it is; a count is then off by an event still on its way until that event's batch asks again.
- **A new session.** The facts of the last 32 queries per window are saved with the replica (`WindowFacts`, by a hash of the query, in the engine's coverage note, `Coverage::note`); an aggregate's are not. A query answered before runs at once from the replica's rows and the saved facts, also offline, and is asked again only when a change may move it or when a request was due (`WaitingSub.due`: offline, or a failed request, asked on the next connect). A query never answered stays pending offline.
- **Collections are pages.** A `ReactiveCollection` (`store.where(M, index, value)`, a `@hasMany` relation) used to be the query of every row of its slice, so it downloaded the slice: one `team.issues` read fetched a team. It is now the query `index = value` with an order (`orderBy`, default by id), a limit (`pageSize`, default `DEFAULT_PAGE_SIZE` = 100) and the total (`hostCollection` in `store.ts`), answered as a window like any query with a limit. `loadMore()` subscribes the same query with a larger limit and shows the page before until the larger one is in; `hasMore` is the result's `hasNext`, `count` its total. `useCollection` returns the loaded rows with `count`, `hasMore` and `loadMore()` on the array. Collections of instant models are paged the same way (one rule; their pages are answered by the replica).
- **Every query is a page.** A query of a partial model without `.limit(n)` has the limit `DEFAULT_PAGE_SIZE` (`toSpec` in `query.ts`; by the model's declaration, with or without a server), so `query(Issue).where("teamId", t).all()` reads the first 100 rows, `page().hasNext` says more follow, and `all()` warns once per model in development when it was cut short. It used to be the one query that loaded its slice (`eq` on the slice's field, no other clause, no limit: 214,000 rows for the largest team). With a JS `.filter(fn)` the declarative part is that page too, and `hasNext` is true when rows follow that the predicate did not see. Models held whole (`instant`, `local`) are not paged.
- **A query that names no slice** (no `where` on an indexed field with a string: the command menu's `query(Issue).orderBy("sortOrder").limit(50)`, `where("priority", 2)`, a `where` on a field without an index) binds the model (`modelSlice`: index `*`, whose subscription hash is the model's, carried by every event of the model). It used to run on the rows the replica happened to hold and never ask the server. It is a window like any other, with one difference: its rows are not held for the first answer. The engine runs it on the rows the replica holds until then (`liveLocalFirst`, `Remote::LocalFirst`), so a list shows at once, also offline, and fills in with the answer; a first result without rows is not sent, so a replica that holds none shows pending and not an empty list. A count, a total, an aggregate and a page ranked by score wait for the server as for a slice (`localFirst` in the host): over a part of the rows the number or the ranking would be wrong. A rebootstrap that clears the replica holds such a query with the rows it shows, also one the server has not answered yet (mounted offline; `slicesDropped(cleared)`), so it never shows the cleared replica's empty list. A `where` on a field without an index used to name a slice no event carries (its window never heard of a change); `_indexed` in `store.ts` now decides. *Cost:* once such a query ran, the host follows every event of that model in its sync groups (the window is saved and never dropped, see "Not done"), and each one that writes a field the query filters or sorts by asks it again.
- **What still loads a slice.** Only a transport without `remoteQuery` (`loadsSlice`); a query of the model then runs on the rows the replica holds. A server must therefore answer `POST /sync/query` (and `/sync/aggregate`) for views of partial models to resolve: the Worker and the cluster did; the standalone server (`createStandaloneSyncbaseServer`) and the example dev servers do now (`answerDeclarativeRead` in `@syncbase/runtime`). A loaded slice is the engine's alone, as before (the host holds its queries, `liveGoLocal` once it is in; `beforeSliceFetch` waits up to 2 s for answers in flight). A server answer that turns out to be every row of the slice (no row follows) makes the window a loaded slice (`windowIsWhole`).
- **A search** (a query whose filter has a `text` clause: the Linear example's Filter box) is not held either, on a slice or not (`searches`, `localFirst` in the host). Every text typed is a query no answer was saved for, so a held search showed nothing new until the server answered each one, also for words the replica holds matches of. The engine runs it on the rows the replica holds until the server's first answer, under the same rule as a query of the model: the matches it finds show at once, also offline; when it finds none the query stays pending, so "no matches" is never said for a part of the rows. A count, a total and a page ranked by score still wait. The Linear example renders a search as soon as one status has matches, without counts, and adds each status's count and other rows when the server answered both (`useViewGroups`); until then it keeps the previous screen. Checked by `remote-first.test.ts` ("a search of a slice shows the matches the replica holds at once"), which fails when a search is held. A view that does not search is still held until its first answer: its first rows from a part of the slice would be other rows than the page's (10.4 counts that as flicker).

- **Pages ranked by score** (`_score`) stay the server's page as it is (`liveRemoteAnswer`, `Remote::Answered`): the replica's BM25 statistics cover a part of the rows, so its order would differ. Such a page shows fields of the tab's writes on its rows (the held-row re-check over the server's row as base) and follows membership when it is asked again; the engine refuses the answer while the view has a pending write on the model.
- **Not answered by the server:** queries of a named overlay or with a sync filter of their own run on the rows the replica holds (`windowEligible`).
- **Bounded at the start of the app only.** The subscription and rows of a window stay while the host runs. When the app starts, the lists used longest ago leave the replica (section 9, rule 4).
- *Tests:* `crates/syncbase-core/tests/live_remote.rs` (a proptest: after every answer the tab shows what the server's engine would answer, ids, order, rows, total, cursor or count, with puts, patches and deletes in between; named tests for a tab's write before the server took it, counts and totals, a window held again, rows past the server's page, and a query run on the replica's rows first: it takes the server's answer, and sends no empty result before it). `packages/client/test/remote-first.test.ts` (no `/sync/partial` for a view or a count, offline pending, another client's changes, the tab's own writes before the server processed them, a new session offline, a larger page, a `where()` collection as a page that `loadMore()` grows, a collection whose first page is the whole slice, an aggregate, a query without a limit as a page, a query that names no slice). The sync differential of `host-live.test.ts` compares window views with the server's answer whenever the host is online, quiet and caught up (`syncStats.windowChecks`).
- *Measured* on the Linear demo with 1,005,605 Jira issues (`examples/linear/server/jira`), fresh profile, one team's list view: 1 bootstrap, 10 `/sync/query` for the list (the sidebar's count per team adds 18), no `/sync/partial`; first rows after 1.2 to 2.1 s for teams of 37,000 to 214,000 issues, the dev server under 350 MB (before: the 100,000-issue teams ran it out of memory at 3 GB). A reload: rows after 0.8 s from the saved replica, one catch-up and the same 10 queries.

*Partial-slice views, decided in the round of 10.7 (owner may overrule):*

- **A mounted view never shows its slice go.** No slice is unloaded while the host runs (section 9, rule 4). A rebootstrap clears the replica: the host fetches the slices held whole and the rows followed by id first, and puts them back in the same update (`readKept`). Views of windows are held with the result and rows they show (`slicesDropped`: `Remote::Waiting` keeps the rows its members name, `recheck_members` in `live.rs`) until the server answered again. So a view goes from one full result to the next and never through an empty list.
- **Writes while a view is remotely answered** (since windows: only pages ranked by score, and views a rebind keeps as shown). A write shows its fields on the rows the view shows at once (the held-row re-check over the server's row as base). Membership (a row entering or leaving the list, the count) follows with the next answer. A tab's own optimistic write that changes membership is shown at once by the patch layer (section 6.5) and does not wait.
- **A remote answer misses no pending write.** The engine refuses such an answer (`liveRemoteAnswer`) when the optimistic view has a pending write on the query's model (`SyncbaseEngine::has_pending_on_model`): the view keeps what it shows until it is asked again, rather than showing a list the write would change twice. A window's answer is not refused: the engine runs the query with the pending writes.
- **A host change keeps what tabs show.** A tab rebinding to a new host (a leader change, a killed host, a fresh bootstrap) resubscribes with the ids it shows; the new host keeps that result (it does not ask the server, which would be a second change) until its slice is in (a window's view: then it is asked) and the host has caught up with the server once: its bootstrap or catch-up, which precedes every connect, answered with the server's head, and what the connection delivered after it is applied (`HostSyncDeps.caughtUp`). A reload before the first hello counts only when it was for every group the tabs ask for: saved data older than the screen may lack one, and the list may show its rows. A query whose slice leaves again before it goes local (a rebootstrap cleared it) keeps waiting. A restored replica is behind the server: going local on it showed the older state, then the newer one.
- **Release races.** A release carries a request id; the host answers it with a read after it processed the release, and the tab drops rows of a releasing key that arrive in updates taken before that answer, so a row sent before the release is never orphaned. An update with a result that names such a row applies together with the one that brings the answer: the release re-runs that result, which sends the row again, and a view never shows the result without it.

Per-key eviction marks are still not done: a row the host evicted that the server then patches becomes a partial row (`host-live.test.ts` still exempts locally evicted rows; the design is in 10.7).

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

*As built in Phase 2:* `host` is a `SyncbaseHostConnection` (`{ connect(): SharedPortLike; dbName; upstream? }`; `createInProcessHost` returns one). The store throws if `host` comes with `localEngine`, `transport` or `persistence`: the host owns all three. On a host-backed store, `store.engine` throws, and the TS mirror is never created. The old construction keeps working until Phase 4 deletes it (section 12). `store.cache` exposes the cache to tests and diagnostics.

*Phase 4:* the engine-backed construction is deleted. `SyncedStoreOptions` is `{ models, host, userId, clientId?, syncGroups?, maxCachedModels?, dehydrateAfterMs?, schemaVersion?, onUpgradeRequired?, onReject? }` with `host` required; `localEngine`, `transport`, `persistence`, `commands`, `store.engine`, `restoreFromPersistence` and `applyServerBatch` are gone (`restoreLocal`, `flushPersistence` and `clearPersistence` are requests to the host). A Node script or test that synced through a transport builds `createInProcessHost({ models, commands, wasm, transport, opfsOptions: { getOpfsRoot: async () => null } })` and a store on it. In React Native, `createKeyValuePersistence` (a snapshot of the old store) becomes `createKeyValueOpfsRoot(backend, name)`, an OPFS-shaped directory over MMKV or AsyncStorage for the host's `getOpfsRoot`; the host itself still needs WASM there (section 11).

*As built in Phase 2b:* `serveSyncbaseHost` and `createInProcessHost` take `transport` (the host's upstream; `upstream: true` on the tab's connection says the host has one) and `schemaVersion` and `migrations` (the same `SchemaMigration` / `DeclarativeMigration` list as the store's). The host saves its schema version with the replica (`manifest.json`) and with the unsent writes (`pending.sbw1`). Opening a replica saved at an older version with a migration path migrates its rows and its pending writes (`upOp`) into the new engine and saves them again; a replica from a newer version, or one with no path, is discarded with its pending writes, and the host bootstraps. `opfsHost.openedReplica` reports `{ savedVersion, outcome: "same" | "migrated" | "rebuilt" | "discarded" }`; `"rebuilt"` is a replica saved at this version under another schema (the manifest's `schemaHash`, or none recorded), whose rows are indexed again for this one. *Tabs of another version* (*decided in Phase 2b*): a tab whose `schemaVersion` differs from its host's is refused with `UpgradeRequiredError` at `init` and at `connect` (`store.upgradeRequired`, `onUpgradeRequired`): an older tab reloads; a newer tab waits until the old host goes (its other tabs reload), since one host serves one schema. Checked by `query-migration-revocation.test.ts` (host path: v1 to v2 with rows and pending writes, an old tab refused, a reopen without migrations, a downgrade discarded), `migrations-e2e.test.ts`, the `reopen` action of `host-live.test.ts`, and `host-sync.test.ts` (unsent writes without a replica).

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

*As built in Phase 2:* `suspend` defaults to "inside a captured render": a new flag in `@syncbase/reactive`'s tracking, set by `Reaction.capture`, which the React hooks use. A hook suspends; a plain `autorun` or event handler gets the pending value. `page()`, `count()` and `aggregate()` read the host's result as sent, and the cache does no sorting, filtering or merging of its own. `explain()` returns a Promise in both modes, and so do `setSyncGroups`, `revokeSyncGroups` and `evictRows`.

### 8.3 Point reads and models

Before:

```ts
const issue = store.get(Issue, id); // TS engine
const all = store.all(Team);
const col = store.where(Issue, "teamId", id); // ReactiveCollection over the mirror
```

After: same calls. Inside a tracked render, `store.get` returns the cached model or suspends (`getSuspense` semantics, also for rows the server has, not only partial loads). Outside one (an event handler, a timer, a test) nothing can suspend: `store.get` returns the cached model or `undefined`, and `await store.load(Issue, id)` (and `await store.preload(query)` for queries) fetches first. A handler normally acts on a row that is on screen, which is pinned in the cache (section 9), so the synchronous call keeps working there. *Decided here, owner may overrule:* `undefined` for an uncached row outside render, not a throw. `store.all(M)` is `store.query(M).all()`; `store.where(M, index, value)` is a live query on that equality key, and its `ReactiveCollection` keeps `items` (suspending) and `current` (previous or empty).

*As built in Phase 2:* a point read in a render suspends on a single Promise per id, covering the server fetch (partial models) and the host's answer, so a replayed render suspends on the same Promise. Sibling partial fetches in one tick still go out as one `fetchPartialBatch`; the host relays the batch upstream through a new `fetchPartialBatch` message. A partial model's slice loads through the host (`hydrateRows`) and is marked loaded in the store. When the cache drops the slice's entry, the store unmarks the slice and evicts its rows from the host.

### 8.4 Relations through snapshot proxies

`issue.team` (`@belongsTo`) is `store.get(Team, issue.teamId)`; `issue.comments` (`@hasMany`) is the live query `store.where(Comment, "issueId", issue.id)`. The snapshot proxies in `packages/react/src/snapshot.ts` keep tracking the same way; a relation read that is not cached suspends the reading component, as partial loads do today. No signature changes.

### 8.5 Commands that read

`defineCommand({ apply(ctx) })` keeps its signature; `ctx.current` is the engine's row in the host. Commands must be passed to `serveSyncbaseHost` (and to `createInProcessHost`), not only to the store. A command name the host does not know is rejected with an error at `mutate` time.

*Implemented in Phase 1:* the host registers every command on each engine it opens (`WasmEngine.registerCommand(name, apply)`, before restoring pending writes), as a `CommandHandler` that calls `apply` with the row's bytes (row codec) and the payload, and takes the primitive ops back as JSON (`commandApply`). The engine keeps the `command` op pending and re-expands it on every rebase against the row as it is then, the engine's semantics for commands (server events naming a command expand the same way). A command whose expansion reaches other rows after a rebase is the "row the probe did not predict" of section 6.3. Covered by the differential suite (`bump` on its own row, `spread` reaching the next row when the row it reads has an odd priority, in local writes and server events) and a protocol test of re-expansion after another user's write.

### 8.6 CRDT and Yjs fields

The `Y.Doc` (or other CRDT document) behind `@crdtField` and `useCrdt` lives on the main thread, because editors bind to it. Local updates go to the host as `crdtUpdate` ops; the host folds them (Rust `yrs`) and sends remote updates to tabs that hold the document as update bytes, not as a folded state, so the tab applies them to its live doc. The first open sends the folded state once. `useCrdt` and `CrdtFieldController` keep their signatures. `store._peekCrdtState` becomes a `read` of the field.

*Phase 2 status:* CRDT edits go to the host as `crdtUpdate` ops, which are not previewed. A remote change arrives as the folded state in the row, and the controller syncs from that state (`syncFromState`). `_peekCrdtState` reads the cached row.

*As built in Phase 2b:* the first time a tab receives a row, its CRDT fields come whole (checkpoint and updates as the host stores them). After that, for a row the tab holds, the live table (`crates/syncbase-core/src/live.rs`) keeps a fingerprint of each CRDT field as sent (hashes of the checkpoint and of every update) and sends the field as a delta: no checkpoint, only the updates the tab lacks, and `crdtDeltas: [{ view, model, id, fields: [{ field, drop }] }]` in the header, `drop` naming held updates the field no longer has (a local update the server confirmed under its own seq). The tab rebuilds the field from its held one (`applyCrdtDelta` in `host.ts`: the held checkpoint array, kept updates and new ones merged in the engine's `(seq, bytes)` order), so the cached row equals the host's exactly; a delta for a row the tab released meanwhile is dropped (the host forgets the row when the release arrives). `CrdtFieldController.syncFromState` applies only updates it has not applied, by content (an echo of the tab's own edit, or a relayed update the server confirms, is not applied again), and skips update arrays it has seen with one lookup, so its cost follows the update, not the document. A new checkpoint (the server compacted the field) still goes whole and rebuilds the doc as before. Measured (`benchmarks/engine/src/crdt-main-thread.ts`, `results/rfc0004-phase2b-crdt.md`; Yjs document folded into a checkpoint, a third client typing one character per server batch, the tab's handlers only): 

| document | first open (tab ms / bytes to the tab) | remote one-character edit, tab p50 / p95 / max | bytes to the tab per edit | updates the doc applied per edit |
| --- | --- | --- | --- | --- |
| 10 KB | 0.04 ms / 10,442 | 0.030 / 0.060 / 0.062 ms | 685 | 1 |
| 100 KB | 0.04 ms / 100,443 | 0.021 / 0.045 / 0.053 ms | 685 | 1 |
| 1 MB | 0.06 ms / 1,000,442 | 0.023 / 0.044 / 0.055 ms | 685 | 1 |

An edit costs the same at every document size and is under 0.5 ms; the first open sends the stored state once (before Phase 2b every edit sent the whole field again). Checked by `host-sync.test.ts` (two tabs and a third client's update in a server batch: each doc applies it once and receives under 2 KB; the tab's own edit is not applied again on echo or confirm; the rebuilt rows equal a new tab's whole row; it fails without either half of the change), `live_crdt.rs` (deltas rebuild the engine row through local, confirmed and checkpoint changes) and the CRDT edits from two tabs and the server in `host-live.test.ts`, whose cache-equals-host check covers the rebuilt rows (114 deltas in one run).

### 8.7 `@syncbase/react`

`useQuery`, `useModel`, `useCollection`, `useCrdt`, `useAwareness` keep their signatures. New:

```ts
const pending = useQueryPending(query);              // true while a re-run after a change is in flight
usePreload((store) => store.query(Issue).where("teamId", hoveredTeam).limit(50)); // fire and forget
```

*Phase 2 status:* the existing hooks run unchanged on a host-backed store; `useQueryPending` and `usePreload` are Phase 3. The React suite (`packages/react/test/react.test.tsx`) runs on `createInProcessHost` with preloads where a route loader would load. It includes StrictMode, transitions, Suspense batching and a re-render counter.

*Phase 3 (done):*

- `useQueryPending(query)` is `true` once `store.queryPending(query)` has held for `QUERY_PENDING_DELAY_MS` (150 ms). `store.queryPending` is reactive and holds while the query's first result has not arrived, or while this tab has writes to the query's model (in its view) that the host has not processed (the cache counts them per view and model, `writesInFlight`). It never suspends.
- `usePreload((store) => query | query[])` preloads once per query key (`JSON.stringify(spec)`; the overlay is not part of the key) in an effect; event handlers and route loaders call `store.preload` directly.
- A query of a partial model's slice is pending until the host answers it (section 6.8, windows): the tab loads no slice for it. `count()` and aggregates bind their slice too, so a count never shows the replica's part of the slice. (Until December 2026 the tab loaded the slice, `trackSlice` and `_hostSlice`.)
- `headSeq` is reactive on a host (bumped in a transition with the sync status).
- Tests: `packages/react/test/flicker.test.tsx` checks each rule of 10.4 on a gated host port and a scripted server, recording every committed screen with a `Profiler`: a field edit, a status change that removes a row, a route change to an uncached view and to a preloaded one, fast search typing, and a server batch during each; that a relation not cached yet keeps the previous screen in a transition; and an edit and a delete while a route is pending. Rendering host updates urgently (instead of in a transition) fails the first test. The patch path's priority is not observable there: the model setter already notifies urgently. No "uncached promise" warning is printed, and the re-render counters of `react.test.tsx` are unchanged.

*Phase 3b:*

- **One pass per render** (section 6.2): reads that are not cached defer their suspension to the end of the render (`suspendOn`), so a component reading ten queries subscribes all ten before it suspends. A component that suspends on its first mount throws the promise instead of passing it to `use` (it keeps no state between attempts, so React would otherwise warn that the next attempt did not call `use`).
- **Render isolation is pinned:** a field edit renders only the row component that reads the field (`useModel(row)` in a memoized row), not the list or the other rows; the host's echo of the edit renders nothing (`flicker.test.tsx`, render counts).
- **Lazy pickers** (`@syncbase/ui` `Select`): until the pointer reaches it (or it gets focus, or a touch), a picker is a plain button that looks the same; the Base UI select mounts synchronously on pointer enter or focus, so the press, touch or key that follows reaches the real trigger, and a press or key that reached the plain button opens it. A list of 100 rows with two pickers each renders 200 buttons instead of 200 Base UI selects.
- **Search as you type:** `{ type: "text", field, query, prefix: true }` (section 8.8; RFC 0003 section 9.6).

### 8.9 Behaviour changes found in Phase 2

Beyond 8.1 to 8.7, a host-backed store differs in these ways (*decided in Phase 2, owner may overrule*):

- **Writes** resolve on `appliedLocalSeq` (the host processed them) and reject on a host or server reject (section 6.5), not on the server's confirm. `pendingCount` is the host's count (`status.pending`).
- **Sync runs in the host** (*Phase 2b*; section 4). The store's sync calls (`connect`, `disconnect`, `setSyncGroups`, partial loads, `rebootstrap`, `remoteQuery` / `remoteAggregate` / `remoteExplain`) are requests to the host; `store.hostSyncStatus` (connection, `bootstrapped`, `syncing`, `headSeq`, `partitionSeqs`, `durableSeq`, `provisional`, `pending`, `syncGroups`, `error`, `upgradeRequired`) mirrors the host's, and `headSeq`, `partitionSeqs` and `pendingCount` read it. The host-mode branches of `store.ts` that carried rows (bootstrap and catch-up requests, `hydrateRows { reset }`, partial results forwarded by the store) are deleted, with the `reset` flag of `hydrateRows`.
- **`disconnect()`** sends `offline` to the host, which closes its upstream once no tab is online.
- **`listOverlays()`** lists the overlays this store created, not those of other tabs on the same host.
- **`onReject`** is public and carries the op (section 6.5).
- **A tab of another schema version** is refused (section 8.1).
- **Migrations** of a persisted replica run in the host when it opens one written for an older schema version (*Phase 2b*; section 8.1).
- **`store.load(M, id)`**, **`store.preload(query)`**, **`store.queryStatus(query)`** and **`store.settled()`** are new. `settled()` resolves once the host traffic a test or a loader started has been answered.
- **A field the host's row lacks** shows its initializer value, not `undefined`, including after a reject or a rebootstrap that dropped it.

*Not on the host* (what remained of the old path after Phase 2b, and what Phase 4 did with it):

- The generic engine requests of the shared host (`applyLocal`, `applyServerBatch`, `hydrateRows`, `get`, `scan*`, `exportSnapshot`, ..., answered as `engineResult`) and the tab messages that fed a mirror's sync (`connect`, `mutate`, `fetch*`, `peerLocal`, `delta`, `revoke`, `evict`, `reconnect`): *deleted in Phase 4*. A tab's engine requests are `init`, `syncState`, `evictRows`, `flushL0`, `clearOpfs` and `explain` (`HostEngineRequest`); `OpfsWorkerHost` is called directly by its host (`handle(req)` is gone).
- `shared-worker.test.ts` "Web-Locks leader election fallback": *rewritten in Phase 4* for host-backed tabs. The new leader opens the one host on the replica and `pending.sbw1`, every store rebinds, a write made while no host ran reaches the server once, and a tab attaching afterwards reads the rows from before and after the failover. It found a bug: a follower tab's live queries never got an answer (its leader relayed the host's messages as SBW1 bytes, which `LiveHostClient` does not read); `LeaderElectedPort` now hands followers the decoded message, as a port to the host does.
- `network-sim.test.ts`: `useWasm` is *removed in Phase 4*.
- The host's map of a row to the partition of its last put (the partitioned delete guard) is in memory: after a restart, a delete from another partition for a row moved before the restart is applied (the row's next put brings it back). Unchanged by Phase 4.

*Subscription sets* (*decided after Phase 4*; `packages/node/test/subscriptions.test.ts`). Before, the host sent its slice hashes only when it connected, and the fan-out drops, for a connection with a non-empty set, every event none of whose hashes is in it: after a reload with restored slices, live updates of instant models and of slices loaded after the connect never arrived. Now:

- **The set is complete.** It holds the model hash `subscriptionHash(model, "*", "")` (`modelSubscriptionHash`) of every model the host holds whole (the instant models: a bootstrap carries those and nothing else, on every server; the runtime worker's `/sync/bootstrap` sent every model's rows, unlike the standalone and dev servers, and now sends the instant ones), plus the hash of every slice loaded (any tab's, and restored ones), being fetched, or watched by a tab.
- **Every event carries its model's hash** (`computeRowSubHashes`), next to its row id's and the key of each index of the row (an indexed field, or a declared index over one or more fields) after the event *and before it*: a row leaving a slice (a patch of an indexed field) reaches the hosts holding that slice (before, only the new values counted, and such a host kept the row in the old slice). The fan-out's rule stays one line: a connection with a non-empty set gets an event iff one of its hashes is in the set; an empty set gets every event (a client that never subscribes).
- **The host re-sends the set whenever it changes**: a slice loaded, a row written, a tab joining or leaving or changing its watched collections, a rebootstrap dropping windows (`HostSync.syncSubscriptions`). The connect's `hello` carries the set (restored slices included).
- **A slice is subscribed before its rows are fetched.** `subscribe` carries an `ackId`, and the fan-out answers `{ type: "subscribed", ackId }` once the set is in force; `WebSocketSyncTransport.updateSubscriptions` resolves on that answer (or when the socket goes: the next `hello` carries the set, and a catch-up is not filtered by it). An event of the slice committed after the fetch read its rows arrives live; one committed before is in the rows. One that arrives before the rows (a live patch of a row the host does not hold yet) is applied to a partial row, and the slice's rows hydrate into it field by field, the newer version of each field winning (`hydrate_rows` merges with `RowState::merge_from`), so an older snapshot never undoes the live update.
- Other clients: Kotlin (`SyncbaseClient.kt`) and Swift (`SyncbaseClient.swift`) sent slice hashes only, so a slice cut their instant models off; both now add their instant models' hashes (Swift compiled; Kotlin unverified, no JDK on the build machine). React Native runs the TypeScript host. They send no `ackId` (they fetch no slices), and a client without one gets no answer.

*A committed write left pending* (*found after Phase 4*; `host-sync.test.ts` "a write whose row a rebootstrap brought in before its own event arrived ...", `cluster.test.ts` "a replica that loses its lease leaves own.json naming it ..."). After a failover the host could show a write as pending forever although the server committed it. Two faults met: a replica that lost its lease marked its workspaces cleanly released (`own.json` `nodeId: ""`) without flushing its WAL, so a survivor served the host's catch-up as a cold read from segments and answered `headSeq: 0` below the host's cursor, which sent the host into a rebootstrap; that snapshot already held the write's row (and the engine's head its seq), and the live event carrying the write's `clientEventId` then arrived at or below the head and was skipped before the engine saw the id. The fail-stop path now only forgets the workspace (`NodeLeaseCoordinator.abandon`: the next owner takes over from the dead node and recovers its WAL), and an event the replica already holds still settles this host's write it carries (as `ackedClientEventIds` do), on the one-log and the partitioned path; the engine-backed store did this too (its `applyServerBatch` collected every event's ids before skipping any). `pending.sbw1` follows the engine's pending list, so a reopened host neither keeps nor re-sends the write.

### 8.8 Examples

- `examples/linear`: `IssueList` filters and sorts `useCollection(store.where(Issue, "teamId", ...))` in JS (`.filter(...)`, `.sort(...)` on the result). It becomes one declarative query: `store.query(Issue).where("teamId", id).whereExpr(activeFilter).search(q).orderBy("sortOrder").limit(...)`, so the main thread receives only what it renders. Route changes (`setRoute`) run in `startTransition` and call `store.preload` for the target view; team links preload on hover. `useQuery((s) => s.all(User))` stays (small model). The worker file moves to `serveSyncbaseHost` with the commands.
- `examples/issues`: `useCollection(team.issues)` stays; the warm-up `st.all(Team); st.all(Issue)` becomes `store.preload(...)` of the first screen. The worker entry moves to `serveSyncbaseHost`.

*Phase 3 (done):* each example has a worker entry (`src/client/syncbase.worker.ts`: `serveSyncbaseHost({ models, commands })`) and one browser factory, `createBrowserSyncbase({ models, worker: (kind, name) => new SharedWorker(...) | new Worker(...), baseUrl, userId, syncGroups, dbName })`: a SharedWorker where there is one, else the Web-Locks leader's dedicated worker, which every tab reaches on its own `MessageChannel` (`ATTACH_PORT_MESSAGE`). The browser store takes no `commands` (they run in the worker). Their tests run on `createInProcessHost` (the issues test's server is a Rust engine, as the runtime's); no example constructs an engine-backed store or names `localEngine`, `MemoryLocalEngine`, `WasmLocalEngine`, `WorkerLocalEngine` or `syncbase-shared.worker` (the old worker entry and the `./shared-worker` export of `@syncbase/client` are deleted). *Phase 3b:* `examples/cloudflare/scripts/{e2e,hibernation}.ts` build their stores on in-process hosts (`scripts/host-store.ts`, as the browsers run them); reads that the scripts made synchronously on an engine-backed store now preload first. Both pass against a local `wrangler dev` (e2e 55 of 55).

- `examples/linear`: the issue list is one query per status group (`examples/linear/src/client/queries.ts`: `team_status`, `cycle_status`, `project_status` composite indexes, `status`, `sortOrder` and `identifier` indexed, `title` full text) with a count query per group; the list is virtualized (rows 40 px, sticky group headers sized from the counts, placeholder rows until a page arrives, the page limit grows in a transition as you scroll, scroll position anchored across updates) and board columns page with an intersection sentinel. Route changes call `preloadView` (the view's page and count queries) and change the address and the sidebar at once; the title and the list follow as a deferred value (`useDeferredValue`), so they stay the previous view's until the new view's rows are in, and a click in the sidebar meanwhile is on the entries of the team the address names. Team and view links preload on pointer enter, touchstart and focus. Search is `useDeferredValue` plus `useQueryPending`: each keystroke is a new query in a transition. Search matches title words (full-text tokens) or the start of the identifier, not substrings (*decided in Phase 3*; since Phase 3b the word being typed matches as a prefix). The status change stays a command (`moveIssueStatus`), so the row leaves after the host's round trip, not from the patch layer (since Phase 3b its new status shows at once, section 6.5). The issue detail suspends inside its panel; comments are a query ordered by `createdAt`; the command palette shows `query(Issue).orderBy("sortOrder").limit(50)`. `SEED_ISSUES=<n>` and `TEST_HOOKS=1` on its dev server seed generated issues and add the benchmark's batch endpoint.
- *Phase 3b, linear:* a view switch to a cached view (preloaded on hover or touchstart, or shown before) is an urgent update: it renders in the click's own task, with nothing to wait for (`LinearWorkspace` in `App.tsx`: the list of an uncached view is a deferred value, after a click and after Back or Forward; `viewCached` asks the store, `store.isCached(query)`). Group indexes are the three-field `team_status_order`, `cycle_status_order`, `project_status_order` (the engine walks them as one key range, section 10.2). `moveIssueStatus` has a preview (section 6.5). Rows read their issue through `useModel(row)`, so an edit renders one row. The list starts a new view at its top, in the commit that shows it (it kept the previous view's scroll offset, which painted that offset's placeholders under the new headers), and reads the scroll position from its scroll events, not from the element after a commit (a forced layout). Search matches the word being typed as a prefix (`segment c` finds "segment cache"). The identifier column fits a team key and five digits. The dev tools pill is only a status dot under 640 px.
- `examples/issues`: the warm-up is `store.preload` of the teams and of the first team's issues before the first screen.
- `examples/agent-orchestrator`: run lists, chat messages, steps and approval gates are indexed queries (`startedAt`, `createdAt` and the gate's `status` indexed) instead of `.filter`/`.sort` over `useCollection` results.
- JS filtering left in render paths over small collections: linear `users.find` (users), the palette's filter of its 50 rows, `peers.filter` (awareness peers) in the orchestrator, and issues' per-team list (one team's issues through `team.issues`).
- **A new build's worker.** A new build's worker is another worker (its script has another URL), and one host opens the replica at a time: the host holds the Web Lock `syncbase-db:<dbName>`. So a tab opened or reloaded after a deploy, while a tab of the build before it is open, starts a second host that finds the lock taken. It used to wait until every old tab was closed and the tab showed a message meanwhile: after a deploy the app did not load until the user found and closed the other tab, and reloading the tab that showed the message did nothing. Now:
  - *The new host takes the replica.* It asks for it on the `BroadcastChannel` named like the lock (every 250 ms while it waits), with the address of its worker (`HostAddress`: script URL, name, module or classic, `HOST_PROTOCOL`). The host that holds the lock answers that it hands over, flushes its memtable and its unsent writes to the replica, tells its tabs where the replica went (`hostSyncStatus.databaseHandedOver.to`), and closes its worker, which releases the lock (`SharedSyncbaseHost.handOver`). The newest page wins because it is the newest build.
  - *The old build's tabs follow, without a reload.* A tab whose build has the same schema (the worker's name carries the fingerprint) and the same `HOST_PROTOCOL` connects to the new worker (`new SharedWorker(to.url, ...)`) and rebinds as after a leader failover (`_rebindHost`): its views keep their screen and are subscribed again, and it configures the new host's upstream. The page keeps the old build's tab code and talks to the new build's host, which is what the protocol number vouches for: it is raised by hand with every change a tab or host of the build before could not take. A tab with another schema or protocol reloads (`onDatabaseHandedOver`, default `location.reload()`, not twice within ten seconds so two tabs that keep loading different builds cannot reload each other forever).
  - *A holder that does not hand over never blocks.* A host that gets no answer within a second (a build from before hand-overs, a host that hangs; ten seconds for one that answered and still holds the lock) runs without the replica, as where there is no OPFS: it loads from the server like a first visit and saves nothing (`hostSyncStatus.localDatabaseUnavailable`), until its page is reloaded after the old build's tabs are gone. The old build's tabs keep their host and their replica.
  - Checked by `shared-worker.test.ts` ("a tab on a new build takes the database from the old build's host, and the old build's tab goes on with the new host", "a host that cannot get the database ... loads from the server and saves nothing"). Not checked in Safari.

## 9. Cache Policy and Memory

Retention:

1. Rows referenced by a mounted live query or model are pinned.
2. Rows of unmounted queries stay in an LRU capped by `maxCachedModels` (default 5,000 rows, *decided here, owner may overrule*); the query results themselves stay for `dehydrateAfterMs` (default 30 s) so going back to a view is synchronous.
3. Evicted rows are reported to the host in one `release` per turn.
4. **A tab's cache never unloads the host's replica** (*decided in the second round of 10.7*). A cache entry going away (retention, the row bound, a dropped tab) releases the tab's copies of rows, never rows or slices of the host's replica. The same holds for a window (the rows the server's answers named, section 6.8). The replica gives up a slice or a window in one place: `HostSync.trim`, when the host opens it and no tab shows rows of it yet. It keeps the 200 lists and the 1,000 rows by id used last, and of the rows only queries that name no list brought in, the 1,000 changed last. Every other row of a partial model that no kept list covers goes too (`uncoveredRows` in the engine). 200 lists are more than a user opens in a day and resend a subscription set of a few KB; it bounds the replica across sessions, not within one. While the host runs, rows go only when the server deletes them, takes access away, or the app calls `evictRows`. The native clients clean up by the same rule when they open a replica (`trim_replica`). (The first round of 10.7 unloaded a slice with the last cache entry binding it: leaving a team's view for 30 s threw its rows out of the replica, gone offline and fetched again on return, and every cold switch at 50k re-ingested a team. `remote-first.test.ts` "a tab's cache entries of a loaded slice going away leave the slice in the replica ..."; `bench:browser` fails a run whose cold switches fetch a slice or grow the worker's WebAssembly memory by more than 8 MB.)

Memory at 50k loaded rows (issues with descriptions, measured RSS growth):

| | today, worker mode | after |
| --- | --- | --- |
| worker (Rust engine) | 266 MB | 266 MB |
| main thread (mirror) | 283 MB (TS engine) | cache: 5,000 rows at about 6 KB decoded = 30 MB; rows not rendered stay encoded at about 1.4 KB |
| total | about 550 MB | about 300 MB |

The worker's own resident layer costs 5.3 KB per row at 50k (memtable row, postings, full-text tokens); 32 MB of decoded blocks for flushed rows is the block cache budget (`setBlockCacheBytes`).

**As built in Phase 2** (`HostCache`, *decided in Phase 2, owner may overrule*):

- **Entries.** A live entry (a query key, a point read, a `where` collection) has watchers: the subscribers of its version signal, counted through `onWatched`/`onUnwatched`. It also has holds: preloads and loads in flight. An entry with neither stays for `dehydrateAfterMs` (30 s) after its last use, then unsubscribes. A sweep timer checks for that and is unref'd. React StrictMode's mount, unmount and mount in one turn never reaches zero watchers for long enough to drop anything. A remount within the window shows the cached value at once, with no round trip.
- **Bound.** `maxCachedModels` (5,000) bounds pinned and unpinned rows together. Pins are the rows that `rows` and `get` results name. When over the bound, the cache first evicts LRU rows, oldest first, skipping rows a mounted view observes and rows with patches. If still over, it drops idle entries (no watchers, no holds), least recently used first, and their rows become evictable. Rows of watched entries stay, however many there are. Nothing is evicted while an update is mid-way (section 5).
- **Release.** Evicted rows go to the host in one `release` per microtask turn, skipping any row a later result referenced again in the same turn.
- **Rows.** Rows arrive encoded and are decoded lazily: an update of more than 200 rows (`EAGER_DECODE_ROWS`) keeps them as bytes until read. Model instances are created on first read and hydrate from a row when first read (`_setLazyRow`).
- *Phase 3b:* an update no longer decodes rows nobody shows. A cached instance whose row changed is decoded again only if a mounted view observes it, it has local edits, or it holds a CRDT field's controller (whose document applies updates as they arrive); otherwise it is marked stale and decodes its new row on its next read (`rehydrate`, `_setLazyRow(row, exact)`, counted in `stats.modelsMarkedStale`). Rows a write of this tab touches are still decoded at once, so the edit paints in its frame. Arrays a render returns are wrapped lazily (`lazyArray`: a proxy over a copy that wraps an element when it is read), so a 2,500-row result costs the rows the screen reads, not one snapshot proxy per row.
- *Not done in Phase 3b: worker memory.* The worker's WebAssembly memory after a 50,000-issue first load is still above the 150 MB target (section 13 gives the measured value); the compound ordered postings of Phase 3b add to the flushed index. Where it goes was not broken down; WebAssembly memory never shrinks, so the peak of the first load (bootstrap chunks plus the first flush) stays allocated.

*RFC 0004 performance work:* the 50k first load leaves 258 MB of WebAssembly memory in Chrome (three runs; 274 MB for the HEAD before it on the same machine, 353 MB in Phase 3b), `bench:engine`'s 50k hydrate 192 MB (222 MB in Phase 4). The target of 150 MB is **not met**. Where it goes (native profile of the engine with a counting allocator, 50,000 issues of about 1 KB): the decoded memtable rows hold 158 MB (about 3.2 KB per row against 1 KB of row bytes: a `BTreeMap` of field names as `String`s and `Value`s per row), postings and lists 79 MB; a flush peaks at 427 MB native (510 MB before) while the segment and index are written next to the memtable it frees. What was cut: the hydrate's replay frame (37.5 MB at 50k, not kept in the unlogged mode of the browser host, section 10.6) and the equality lists of indexed fields (section 10.6). Reaching 150 MB needs a memtable that keeps rows encoded (decoding on read, as flushed rows already are) or flushes in smaller memtables during a bootstrap; neither is done. *Later (10.11):* the memtable and the block cache keep rows encoded and the engine's objects live in the JS heap: 128 MB at 50k, the target met.

Measured main-thread heap (Bun, after a full GC; `benchmarks/engine/results/rfc0004-phase2.md`): with a 50-row view and a 2,500-row view mounted (2,550 rows held, 2,550 model instances of 1 KB issues), the store adds 8.4 MB at 5,000 loaded rows and 7.6 MB at 50,000. It is the same at both sizes: the main thread holds what the views show, not what is loaded. A 5,000-row cache of these rows therefore costs about 16 MB, not the 30 MB estimated above.

## 10. Frame Budget and Flicker

### 10.1 Main-thread cost per frame

| work | 50-row result | 2,500-row result |
| --- | --- | --- |
| receive frame (transfer) | under 0.05 ms | under 0.05 ms |
| decode rows | 0.08 ms | 3.6 ms eager; about 0.1 ms lazy (rendered rows only) |
| apply to cache, bump signals | proportional to changed ids | proportional to changed ids |
| today: run the query in the TS engine | 36 ms | 36 ms |

Nothing scales with loaded rows. Pass/fail target (Phase 3, Chrome, 50k rows): main-thread script time per update under 2 ms for a 50-row view and under 4 ms for a virtualized 2,500-row view, excluding React render.

**Measured in Phase 2** (Bun, host in a real Worker, `benchmarks/engine/src/cache-main-thread.ts`, results in `results/rfc0004-phase2.{md,json}`). Each number is the main thread's synchronous handling of the host's update messages (decode, cache, patch layer and the reactions of the mounted views), p50 / p95 / max over 30 runs:

| update | 5,000 rows loaded | 50,000 rows loaded | rows decoded / objects created / hydrated |
| --- | --- | --- | --- |
| 50 rendered rows, a field they render | 0.23 / 0.60 / 1.04 ms | 0.19 / 0.28 / 0.32 ms | 50 / 0 / 50 at both sizes |
| 50 rendered rows, a field they do not render | 0.13 / 0.21 / 0.25 ms | 0.15 / 0.32 / 0.37 ms | 50 / 0 / 50 at both sizes |
| every row of a 2,500-row result, 50 rendered | 1.60 / 1.73 / 2.65 ms | 1.49 / 2.37 / 3.11 ms | 77 and 59 / 0 / 77 and 59 |
| field edit, synchronous (`issue.title = x; save()`) | 0.016 / 0.027 / 0.031 ms | 0.023 / 0.038 / 0.040 ms | - |
| field edit, the host's acknowledgement | 0.014 / 0.027 / 0.040 ms | 0.025 / 0.034 / 0.043 ms | 1 / 0 / 1 |

All three targets are met: under 2 ms for 50 rows, under 4 ms for 2,500, and under 1 ms for a field edit. The numbers are the same at 5k and 50k loaded rows, and the counts show why: rows decoded and objects hydrated follow the rows rendered and changed, never the rows loaded. In the 2,500-row update the counts are 59 and 77: the 50 rendered rows plus the rows a view read again. The 2,450 rows not rendered stay encoded.

*Identity* (*decided in Phase 2*):

- An unchanged result keeps its array.
- A result whose ids did not change keeps its array even when its rows changed: the instances update in place.
- A changed result gets a new array that reuses the same instances.
- A row keeps its model instance for as long as it is cached.

**Measured in Phase 2b** (same benchmark, `results/rfc0004-phase2b.{md,json}`; the host now runs the sync loop). Updates, p50 / p95 / max over 30 runs, against HEAD of Phase 2 run on the same machine the same day:

| update | 5,000 rows loaded | 50,000 rows loaded | HEAD, same machine (5k / 50k p95) |
| --- | --- | --- | --- |
| 50 rendered rows, a field they render | 0.21 / 0.45 / 1.15 ms | 0.19 / 0.27 / 0.30 ms | 0.67 / 0.29 ms |
| 50 rendered rows, a field they do not render | 0.15 / 0.28 / 0.36 ms | 0.19 / 0.34 / 0.34 ms | 0.18 / 0.32 ms |
| every row of a 2,500-row result, 50 rendered | 1.58 / 3.16 / 3.32 ms | 1.52 / 2.49 / 2.61 ms | 1.90 / 1.73 ms |
| field edit, synchronous | 0.018 / 0.025 / 0.042 ms | 0.025 / 0.039 / 0.043 ms | - |
| field edit, the host's acknowledgement | 0.015 / 0.026 / 0.029 ms | 0.022 / 0.048 / 0.050 ms | - |

Counts are unchanged (50 / 0 / 50; 77 and 59 for the 2,500-row update; 1 for an acknowledgement). Medians are unchanged. The 2,500-row p95 at 5k rows is above Phase 2's band in every run (2.65 to 3.16 ms over three runs, 60 runs in one; HEAD gives 1.71 to 1.90 on the same machine): in 2 or 3 runs of 30, one of the update's two messages takes about 1.5 ms longer with the same work (same message count, same 77 rows decoded), which looks like a collection landing in the window (the main-thread heap is smaller than HEAD's, 7.9 against 10.2 MB with the views mounted). Not root-caused. At 50k rows p95 is 1.6 to 2.5 ms against HEAD's 1.7 to 1.9.

*Load* (*Phase 2b*): the host fetches a bootstrap from its upstream and ingests it in slices while the main thread mounts one 50-row view and connects (`cache-bootstrap-worker.ts`, a real Worker):

| measurement | 5,000 rows | 50,000 rows | target |
| --- | --- | --- | --- |
| main thread: longest task | 0.38 ms | 0.33 ms | under 4 ms |
| main thread: total script (host messages and connect) | 2.3 ms (43 messages) | 5.2 ms (263 messages) | under 10 ms |
| rows decoded on the main thread / held | 50 / 50 | 50 / 50 | the view's |
| time to first screen / to bootstrap complete | 86 / 86 ms | 998 / 999 ms | reported |
| host: worst live-query wait in its queue | 0.07 ms | 0.08 ms | under 8 ms |
| count query of another model during the bootstrap, round trip p50 / p95 / max | 1.8 / 3.9 / 3.9 ms | 2.2 / 5.3 / 65 ms | - |

The view's first screen is the bootstrap's end (its model is held, section 6.8). The 65 ms outlier at 50k is not a wait in the queue: it is the view's own first run after the bootstrap (`liveTakeUpdate` 66 ms: a sort by `priority`, `title` over 50k rows without an index on that pair) that the count query, on the same tab, waits for in the same update; the same query warm takes about 13 ms. Both are query engine costs (section 10.2), not sync. `host-sync.test.ts` counts the same thing in a test: a 2,000-row bootstrap sends a tab with a 50-row view at most its 50 rows, and only live updates, status and small results.

`cache.test.ts` (identity) and the re-render counter in `react.test.tsx` check this: a field edit re-renders only the row that shows the field, and a row entering a list re-renders the list once and none of the rows it had.

**Measured in Phase 3** (Chrome 156 headless on an M-series Mac, `examples/linear` production build, `bun run bench:browser`, results in `benchmarks/browser/results/rfc0004-phase3*.{md,json}`; method in `benchmarks/browser/README.md`). Per run the p95 over 10 samples per interaction; cells are the median of 3 runs (range in the results file). Before is `95cc166` (Phase 2: the engine and the views' queries in the tab) with the same seed and session:

| measurement (target) | before, 5,000 issues | before, 50,000 | after, 5,000 | after, 50,000 | after, 50,000, 4x CPU |
| --- | --- | --- | --- | --- | --- |
| status change, click to paint (< 33 ms) | 384 ms | not reached | 60.5 ms | 98.6 ms | 643 ms (one run) |
| team view switch, preloaded (< 33 ms) | 1,385 ms | not reached | 79.6 ms | 61.7 ms | 80.9 ms |
| team view switch, cold (< 33 ms) | 1,659 ms | not reached | 71.1 ms | 129 ms | 129 ms |
| search keystroke (< 33 ms) | 497 ms | not reached | 58.4 ms | 61.7 ms | 89.8 ms |
| title edit, key to paint (< 16 ms) | 801 ms | not reached | 16.5 ms | 12.5 ms (worst run 20.4) | 22.9 ms |
| 1,000-row server batch and flush while scrolling: frames / long tasks over 50 ms (0) | 128 / 361 | not reached | 0 / 0 | 0 / 0 | 0 / 0 |
| host update, 50-row view: main-thread script, React separately (< 2 ms) | - | - | 0.6 ms, React 8.0 ms | 0.7 ms, React 7.1 ms | 2.0 ms, React 23.7 ms |
| host update, 2,500-row virtualized view (< 4 ms) | - | - | 4.2 ms (503 rows), React 6.3 ms | 12.9 ms, React 39.5 ms | 51.7 ms, React 162 ms |
| first load: main-thread tasks over 50 ms (0), longest | 3, 357 ms | 7, 55.5 s | 0, 24 ms | 0, 23 ms | 2, 100 ms |
| first load: first screen (= interactive) | 2.0 s | 124 s, then unresponsive | 0.9 s | 6.1 s | 9.3 s |
| second load from OPFS: first screen | 1.5 s | - | 0.63 s | 1.6 s | 1.8 s |
| Suspense fallbacks after the first screen (0) | 0 | - | 0 | 0 | 0 |
| page JS heap, list mounted (50k within 30 MB of 5k) | 325 MB | - | 27.4 MB | 20.4 MB | 26.1 MB |
| host worker: WebAssembly memory | - | - | 41 MB | 358 MB | 365 MB |

Passing at 50,000: no frame or long task over 50 ms during a 1,000-row server batch and a flush while scrolling (longest main-thread task 4.6 ms); main-thread script per update for a 50-row view (0.7 ms); a first load with no task over 50 ms; no fallback after the first screen; the heap at 50,000 within 30 MB of 5,000 (it is smaller); 5,000 and 50,000 equal for the 50-row update, the preloaded switch and search. The old path does not get past its first load at 50,000 issues: a 55 s task, then the page answers nothing for minutes (about 6 GB in the renderer).

Failing, with the cause measured:

- *Status change, cold switch, search, preloaded switch* (60 to 130 ms): each re-runs or first-runs the view's group queries in the host. At 50,000 issues a group page (`teamId` + `status`, ordered by `sortOrder`, limit 100) costs 12 to 19 ms once flushed, and a view has three to five groups plus counts. A status change traced: a 16 ms main-thread task (menu close and list render), then 7.7 and 16.6 ms of query re-runs in the worker before the row leaves. The preloaded switch has no host round trip; it is about 13 ms of React render plus up to one frame to paint and the quiet period. These are engine costs (10.2), not worked around in the app; see section 13, Phase 3.
- *2,500-row update at 50,000*: 12.9 ms of script and 39.5 ms of React. The session scrolls through the 2,500 rows first, so the tab holds a model instance for each (the cache keeps up to `maxCachedModels`), and a change to every row decodes and updates every held instance. The Phase 2 benchmark held only the 50 rendered rows. Instances of rows scrolled out of view should be dropped or updated lazily.
- *Title edit*: 12.5 ms median but one run of three at 20.4 ms, and 5 to 9 Event Timing entries over 16 ms per session (none in earlier runs of the same build).

### 10.2 Worker query latency

Target: p95 under 8 ms per query at 50k rows, re-run of all affected subscriptions of one change under 8 ms at p95 for a screen of 10 subscriptions.

Engine calls (`bun run bench:engine`, after RFC 0003 Phase 4b, `benchmarks/engine/results/phase4b-step3.md`) and end to end through the host in a Bun Worker (`bun benchmarks/engine/src/worker-latency.ts`, subscribe to result frame on the main thread, both hops; `results/rfc0004-phase1-worker.md`):

| query (50k rows, WASM, memtable / flushed) | engine call p50 | through the worker, p95 | meets 8 ms? |
| --- | --- | --- | --- |
| count of 2,500 | 6.6 us / 45 us | 0.17 / 0.04 ms | yes |
| list 50 of 2,500, unsorted | 258 / 390 us | 0.33 / 0.42 ms | yes |
| list 50 of 2,500, sorted on `priority` | 305 / 451 us | 0.54 / 0.43 ms | yes |
| full-text top 20 | 247 / 362 us | 0.47 / 0.59 ms | yes |
| index scan of 2,500 rows | 4.1 / 3.8 ms | not measured | not a target |
| point read | 1.9 / 2.4 us | 0.07 / 0.05 ms | yes |
| one server write, re-run of the affected subscriptions of a screen of 10 | - | 0.77 / 1.06 ms (in the worker: 0.74 / 1.04 ms) | yes |

Load: 422 ms hydrate, 750 ms batch (engine); the host in the worker loads 50k rows in about 400 ms.

*Phase 3b: examples/linear's queries.* A list group is a team's issues in one status ordered by `sortOrder` (page of 100, and its count); search adds a title prefix. They were 12 to 19 ms at 50,000 issues once flushed: the planner walked `__ord:sortOrder` (all 50,000 keys, cloned per query) and intersected. Now every compound index of two or more fields also writes an ordered posting list `__ordx:<index>` keyed by the fields' ordered keys joined by `"\0\x01"` (a NUL inside a value escaped as `"\0\x02"`, `encode_compound_ordered_key`). A query with top-level equalities on an index's leading fields, ordered (nulls last, with a limit, no total) by its last field, walks one key range of that list (`compound_walk`; the longest such index wins; a lossy or truncated value prefix falls back). The equality postings of the index stay (`encodeCompositeIndexKey` and scans use them); making compound indexes ordered-only is a Phase 4 candidate. Range reads keep each file's lists as cached (`Postings.ranges` per file) and bound them by `partition_point` instead of merging copies. The differential suite adds compound-index specs to its random queries (213 of 200 cases' pages took the compound walk) and `compound_index_answers_filter_and_order_with_a_range_read`. Native (`crates/syncbase-core/examples/linear_profile.rs`, 50,000 issues): a group page 0.30 ms p50 / 1.4 ms p95 flushed (was 13 ms), 0.24 ms in the memtable; a count 18 to 36 us; a 10-subscription view's first answer 2.5 ms; a status change re-running the writer's view 0.8 ms. Costs: `flushL0` of 50,000 rows 763 to 861 ms (was 447 to 502). In the worker (`results/rfc0004-phase3b-worker.md`, end to end, p50 / p95, memtable and flushed):

| query (50k rows) | memtable | flushed | target |
| --- | --- | --- | --- |
| group page, 100 of 500 by `sortOrder` | 0.51 / 0.76 ms | 0.53 / 2.15 ms | under 1 ms: met warm; the flushed p95 is the first read of a group (data blocks of 100 rows scattered by `sortOrder`, about 2.5 ms; 0.5 ms once cached) |
| group count, 500 | 0.05 / 0.13 ms | 0.06 / 0.07 ms | met |
| team and title prefix, 100 by `sortOrder` | 0.15 / 0.70 ms | 0.22 / 1.29 ms | flushed p95 not met (a three-letter prefix unions every word list of its range) |
| status change: write and re-run of the linear screen (5 pages, 5 counts) | 0.77 / 1.06 ms | 0.92 / 1.26 ms | under 2 ms: met |

Engine calls (`results/rfc0004-phase3b-engine.md`, WASM in Bun, p50): group page 518 us loaded / 538 us flushed, count 17 / 39 us, prefix search 91 / 112 us. The benchmark's data now gives every team every status (it used to tie the status to the team) and a `sortOrder` with the three-field index.

### 10.3 Worker responsiveness

A query waits behind whatever engine call is running. Before the jobs below, worst single calls at 50k rows after RFC 0003 Phase 4b: `flushL0` 459 ms (native profile: index build at consolidation, `DocEntries::of` about 24% and posting sort and lists about 30%, segment LZ4 15%, the rest allocation), eviction of 5,000 flushed rows 233 ms (string copies rebuilding the kept rows 49%, LZ4 27%, rebasing 2,000 optimistic patches 19%, block decode 13%), a hydrate batch of 5,000 rows 53 ms. A memtable checkpoint (RFC 0003 section 8.4) of 20,000 memtable rows takes 5.8 ms in one call; the longest re-run of a host turn (`liveTakeUpdate`) observed was 4.3 ms. Worst queue delay of a query issued every 2 ms through the worker while each runs (`results/rfc0004-phase1-worker.md`):

| running | job | worst query delay | meets 8 ms? |
| --- | --- | --- | --- |
| `flushL0` of 50k rows | 493 ms | 497 ms | **no** |
| memtable checkpoint (20k rows) | 5.8 ms | 6.5 ms | yes |
| eviction of 5,000 flushed rows | 274 ms | 288 ms | **no** |
| compaction (`compactAll`) | 220 ms | 220 ms | **no** |
| hydration of 50k rows in slices of 500 | 580 ms | 5.1 ms | yes |

*Done in Phase 1* (RFC 0003 section 8.5 has the engine side). Every engine call longer than a few milliseconds is a resumable job or is cut into slices, and the host runs one step at a time through its queue:

- **Jobs.** `flushL0`, memtable checkpoints, compaction, index merges and evictions of flushed rows (and purges) run as jobs stepped with a 3 ms budget (`stepBudgetMs`; the engine checks the clock between units of work, so a step runs about 4 ms). The engine serves reads and takes writes between steps; each job publishes with one manifest save, and a crash at any step reopens to the last published state (orphans swept on open). The synchronous WASM calls (`flushL0`, `checkpointMemtable`, `compactAll`, `evictRows`) run the same jobs to completion, and finish a running job first.
- **Large writes.** A server batch or rows frame over 64 KB (`ingestDirectBytes`) is applied in slices of 64 events or rows (`beginServerBatch` / `beginHydrate`, `ingestStep`), a step of the same budget each; decoding the request is a step of its own. A slice of a batch is a prefix of the server's history (its head is its last event; rejects and the batch's head come with the last slice), so reads between slices see a state the server had; events at or below the head are skipped, so a batch re-sent after a failed slice is not applied twice. Batches and hydrations apply in order through one chain; a sliced request answers with the number of rows it changed (no caller reads the rows of a host request).
- **Live updates.** `liveTakeUpdate(tab, budgetMs)` re-runs dirty subscriptions until the budget is spent (at least one), then re-checks held rows a write touched, 64 at a time; what is left goes in the next part (`liveHasUpdate`). A part with fresh results sends them before a backlog of held rows (an eviction touches every row the tab holds), alternating so the backlog drains. Acknowledgements and rejects go with the last part, and a held row is removed only once every subscription re-ran, so a tab never sees a write acknowledged before its results show it, and every result keeps its rows (checked between parts by `live_footprint.rs`).
- **Queue.** `HostQueue` runs live messages at priority 0, engine requests and slices of large writes at 1, job steps at 2. It drains in microtasks, so nothing longer than a step is one task, and nothing queues its next part without a macrotask yield: a query that arrives waits for the task running and at most about one more. A job awaited inside a queued task would hold the queue, so flush, compaction, eviction, checkpoint and index-merge requests and server batches and hydrations queue their steps themselves. One job runs at a time; flushes, compactions and due index merges and checkpoints follow one another on the host's job chain.
- **Back-pressure and memory.** While a flush runs, writes go to a new memtable over the frozen one. When that memtable passes 50,000 rows (`maxMemtableRows`), flush steps queue at priority 1 with the slices of large writes (one each, in turn); past twice that, slices wait for the flush to publish. Memory is therefore bounded by the frozen memtable plus at most 100,000 rows written during its flush, plus what finished jobs hand back, which is released 5,000 items (or one replaced segment) per reclaim step, also through the queue.
- **Persistence follows the job.** A flush captures the head and the partial-slice markers when it freezes the memtable, writes the new segment files, then `pending.sbw1` when it changed (section 6.5), then the manifest; compaction and eviction write their outputs, then the manifest, then delete the replaced files. No manifest is saved without a flush before it: an atomic page or a scope snapshot takes the rows it changes out of the segments, and the browser engine keeps no log of them. A hydrated row that replaces one of another partition while a flush runs does the same, so that flush saves nothing and runs again. A crash at any await leaves a manifest that names complete files. The mirror path (tabs' engine requests) is kept until Phase 4.

Worst delay of a query issued every 2 ms through the worker, with a server write landing every 5 ms, while each job runs (50k issues of about 1 KB, Bun worker, `results/rfc0004-phase1b-worker.md`; the run starts warm, and reads after a job publishes inside its window count):

| running | job (wall time) | worst query delay | meets 8 ms? | longest step |
| --- | --- | --- | --- | --- |
| `flushL0` of 50k rows | 559 ms | 6.1 ms | yes | 5.0 ms |
| memtable checkpoint (20k rows) | 14.9 ms | 3.0 ms | yes | 3.0 ms |
| eviction of 5,000 flushed rows | 273 ms | 9.3 ms (7.6 to 9.3 over three runs) | **no** | 5.1 ms |
| index merge of every run | 41 ms | 2.1 ms | yes | 5.3 ms |
| compaction (`compactAll`) | 360 ms | 3.1 ms | yes | 3.2 ms |
| hydration of 50k rows (one request, sliced by the host) | 925 ms | 5.7 ms | yes | 5.1 ms (ingest step) |

The eviction misses 8 ms by about a millisecond in two runs of three: its publishing step (delete sets, the affected rows, marking every subscription and held row of the model in the live table, 5.1 ms) has to stay one step, since the live table's probe and its observation bracket it, and a query arriving during it then waits for one live update part. Splitting the observation from the publish is left open. The first query after a flush publishes reads the new segment's blocks cold (about 7 ms for 50 rows in WASM against 1 ms warm); it is inside the flush's window above. Longest single engine call while jobs run: 5.3 ms (an index merge round); over 4 ms: flush and eviction publish steps, index merge rounds, a hydration slice step and a cold live re-run (4.9 ms). Query latency without jobs is unchanged (`memtable.*` and `flushed.*` rows; a rerun of the Phase 1 commit on the same machine gives the same p95s), and `bench:engine` is not slower (`results/rfc0004-phase1b.md`: `flushL0` 450 / 471 ms against 465 / 493, flushed `evictRows` 198 / 206 ms against 233 / 238).

*Phase 2b, five runs* (`worker-latency.ts --label rfc0004-phase2b`, last run in `results/rfc0004-phase2b-worker.md`), worst query delay per run, against two runs of the Phase 2 HEAD on the same machine the same day:

| running | runs 1 to 5 | HEAD (2 runs) | under 8 ms in all five? |
| --- | --- | --- | --- |
| `flushL0` of 50k rows | 6.98, 7.39, 6.98, 7.46, 8.19 ms | 7.46, 8.50 ms | no: 4 of 5 under |
| memtable checkpoint | 3.04, 3.00, 2.97, 3.16, 3.03 ms | 3.00, 3.01 ms | yes |
| eviction of 5,000 flushed rows | 8.46, 8.64, 7.73, 9.13, 8.58 ms | 9.11, 9.20 ms | **no**: 1 of 5 under |
| index merge | 2.08, 2.06, 2.16, 2.29, 2.07 ms | 1.99, 2.12 ms | yes |
| compaction | 3.21, 3.44, 3.32, 3.11, 2.94 ms | 3.30, 3.23 ms | yes |
| hydration of 50k rows | 6.81, 8.91, 9.38, 6.05, 5.81 ms | 6.16, 6.80 ms | no: 3 of 5 under |

Phase 2b does not change these paths and the numbers are HEAD's; the target is not met for eviction, and `flushL0` and hydration miss it in some runs. With `DIAG=1` no engine call in the windows is over 6.6 ms (a live re-run); the slow queries are a job step (up to 5.8 ms for a flush step, 5.2 for an eviction step, 5.1 for an ingest step) followed by one live update part of the probe's own tab (3 to 4 ms), so the two add up to 8 to 9.4 ms. Getting under 8 ms needs one of: steps of about 3 ms instead of 4 to 6 (the engine checks the clock between units of work, and a flush's consolidation and an eviction's publish are single units today: the publish has to stay one step, as said above, so its observation would have to be split from it), or running a live part right after a step without waiting for a second task. Not done in Phase 2b.

*Reads right after a publish* (new in `worker-latency.ts`: the first `listSorted50of2500` query of each of 8 teams right after a job publishes, then the same query again):

| after | cold p50 / max | warm p50 / max |
| --- | --- | --- |
| `flushL0` of 20,000 memtable rows | 0.68 to 0.74 / 2.8 to 3.6 ms | 0.37 / 0.39 to 0.45 ms |
| eviction of 5,000 flushed rows | 0.45 to 0.51 / 1.1 to 1.35 ms | 0.36 to 0.43 / 0.43 to 0.51 ms |

(ranges over the five runs). The cold read is now 3.6 ms at worst for 50 rows, not the 7 ms of Phase 1 (the end-to-end query got cheaper with Phase 2's lazy decode, and this measures a fresh team per query rather than the first query after a 50k flush). It is not kept warm: a new segment's blocks are keyed by the new segment's id, so the old segment's cached blocks do not carry over. Keeping them warm means decoding, in the job's own steps before it publishes, the blocks of the new segment whose keys were in cached blocks of the segments it replaces (the writer has each block's raw rows before compression) and inserting them under the new id; that moves the cost into job steps, inside the 8 ms budget above, and adds the memory of those blocks for the job's duration. Not done in Phase 2b: at 3.6 ms the cold read fits the budget on its own; it matters when it follows a 5 ms step.

*RFC 0004 performance work, five runs* (`worker-latency.ts --label rfc0004-perf`, the last in `results/rfc0004-perf-worker.md`), worst query delay per run, against one run of the HEAD before it on the same machine:

| running | job (wall, run 1) | runs 1 to 5 | HEAD | under 8 ms in all five? |
| --- | --- | --- | --- | --- |
| `flushL0` of 50k rows | 579 ms (HEAD 1,035) | 12.53, 10.00, 10.37, 10.97, 9.48 ms | 12.57 ms | **no** |
| memtable checkpoint | 16.5 ms | 3.10, 2.88, 2.89, 3.35, 3.07 ms | 3.20 ms | yes |
| eviction of 5,000 flushed rows | 303 ms | 9.96, 9.89, 9.15, 8.74, 7.90 ms | 8.83 ms | **no**: 1 of 5 |
| index merge | 139 ms (HEAD 242) | 2.19, 2.02, 4.42, 2.10, 2.11 ms | 2.62 ms | yes |
| compaction | 431 ms (HEAD 509) | 3.80, 3.23, 2.91, 3.36, 3.26 ms | 3.25 ms | yes |
| hydration of 50k rows | 952 ms (HEAD 1,346) | 6.97, 6.83, 5.98, 5.93, 8.31 ms | 6.15 ms | no: 4 of 5 |

Jobs got 30 to 45% shorter (section 10.6); their worst delays did not move, since they are set by the longest step plus one live part, not by the job's length. On this machine the longest flush step is 4.8 to 7.2 ms and an eviction step 5.4 to 5.7 ms against the 3 ms budget: the clock is read every 8 units of work and some single units (a sorted run of 2,048 postings is charged as 8) can take more than a millisecond in WASM. Checking the clock every 2 units made no difference, so the overshoot is not between checks but inside single units; it was not found. Not met.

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

*Measured in Phase 3:* section 13, Phase 3 row. The expected round trips above assumed the 50-row page queries of 10.2; at 50,000 issues a group's page (`team` + `status`, ordered by `sortOrder`, limit 100) costs 12 to 19 ms in the engine once flushed (an ordered walk on `__ord:sortOrder` reads 2 rows per result but costs about 1.6 ms at 20,000 rows and 12 to 14 ms at 50,000; the composite `team_status` index is not used by the planner, which intersects `__ord` lists). A status change or a cold view switch re-runs three to five of them, so those interactions take 1 to 3 frames more than expected. This is an engine cost, reported and not worked around in the app. *Phase 3b:* fixed in the engine (compound ordered walk, section 10.2); measured interactions in section 10.5.

### 10.5 Phase 3b: measured, attributed, no flicker

`bun run bench:browser --label rfc0004-phase3b` (`benchmarks/browser/results/rfc0004-phase3b.md`; desktop 3 runs, phone at 4x CPU 1 run; click or key to the first paint of the final screen, p95, median over runs):

| interaction | target | Phase 3 (50k / 5k) | Phase 3b desktop (50k / 5k) | Phase 3b phone (50k / 5k) |
| --- | --- | --- | --- | --- |
| status change, row leaves the list | under 33 ms | 98.6 / 60.5 | 36.8 / 38.8 | 61.4 / 56.7 |
| view switch, preloaded | under 33 ms | 61.7 / 79.6 | 31.7 / 33.4 | 39.7 / 38.5 |
| view switch, cold (rows in the host) | under 33 ms | 129 / 71.1 | 62.2 / 43.8 | 60.1 / 57.4 |
| search keystroke | under 33 ms | 61.7 / 58.4 | 50.3 / 34.1 | 42.2 / 40.4 |
| title edit | under 16 ms | | 8.6 / 8.6 | 8.1 / 8.4 |
| title edit, Event Timing entries over 16 ms | 0 | | 0 / 0 (one 50k run had 4) | 0 / 0 |
| 2,500-row host update, script | under 4 ms | | 13.1 / 3.5 | |
| 50-row host update, script | under 2 ms | | 0.6 / 0.7 | |
| first load / OPFS second load (50k) | 1.5 s / 0.5 s | 6.06 s / | 6.6 s / 2.2 s | |
| server-cold switch (50k / 5k) | 300 ms | 2.8 s / | 2.76 s / 169 ms | |
| worker WASM memory (50k) | 150 MB | 358 MB | 353 MB | |
| flicker (screens with an empty list, fallback, header without rows, or part of a view before the result) | 0 | | 0 in every session | 0 |

The harness records the screen signature (`sb.screen()`: headers, row ids, empty states, fallbacks) at every paint between input and settle, and fails the run (`checkScreens`, exit 1) when one is not the previous or the final screen. The flicker suite (`packages/react/test/flicker.test.tsx`, "one paint per interaction") steps the host one message at a time through a cold switch, a server batch that moves rows, a status change and a page growth, and asserts each committed screen is whole. The cold switch failed it before suspensions were deferred to the end of the render (one host round trip per render: `suspendOn` in `@syncbase/reactive`).

`--trace-breakdown` traces the first sample of each interaction and prints a timeline of main-thread and worker tasks from input to paint, with screencast filmstrips. 50k desktop, one traced sample: preloaded switch 23 ms, all main thread (input handler 17.6 ms: React render and commit of the new view, 7 ms style/layout/paint); cold switch 45 ms (worker 37 ms: decoding the team's rows from flushed blocks, a 10-subscription screen); status change 27 ms (input 12.8 ms, worker 13.2 ms, the transition render 5 ms); search keystroke 46 ms (worker 38 ms over about 12 requests; main 30.6 ms, of which React 13.8). So what is left is engine work in the worker on first reads of flushed data, and React's render of a new 50 to 100 row view (12 to 17 ms) on the main thread. Server-cold at 50k: the worker is busy 960 ms of 2.3 s (190 ms ingesting the batch, then about 100 slices of 6 ms); the rest is waiting for the server.

Not met, carried forward: the 33 ms targets other than title edit (the closest: status change and preloaded switch, 1 to 6 ms over); the 2,500-row update script at 50k (13 ms, `takeUpdate` decode of rows that moved into the window); first load and OPFS load at 50k; server-cold switch (needs remote-first queries, section 6.8); worker memory (section 9).

### 10.6 Load at 50k and the cost of the index (RFC 0004 performance work)

`bun run bench:browser --label rfc0004-perf` (`benchmarks/browser/results/rfc0004-perf.md`, desktop 3 runs; phone 1 run each in `rfc0004-perf-phone50k.md` and `rfc0004-perf-phone5k.md`), against the HEAD before it on the same machine (1 run, desktop):

| measurement | target | before (50k / 5k) | after, desktop (50k / 5k) | after, phone (50k / 5k) |
| --- | --- | --- | --- | --- |
| first load: first screen | 1.5 s | 5,238 / 946 ms | 692 / 581 ms | 787 / 758 ms |
| second load (OPFS): first screen | 0.5 s | 2,099 / 600 ms | 472 / 451 ms | 587 / 589 ms |
| server-cold switch | 300 ms | 2,454 / 190 ms | 99 / 56 ms | 119 / 99 ms |
| first load: long tasks over 50 ms | 0 | 0 / 0 | 0 / 0 | 2 / 2 (89 ms) |
| flicker | 0 | 0 | 0 | 0 |
| worker WebAssembly memory | 150 MB | 274 MB | 258 MB | 255 MB |
| status change / preloaded / cold switch / search, p95 | 33 ms | 32.7 / 23.4 / 50.8 / 52.1 | 38.4 / 24.9 / 55.5 / 52.4 | 56.5 / 39.7 / 52.9 / 41.2 |

The click-to-paint interactions are unchanged within run-to-run spread (a status change's p95 is 32 to 40 ms over runs before and after). The phone's two long tasks on first load are 88 to 89 ms at both sizes, so they do not grow with the data; they were not attributed or worked on.

Where the first load went (`--trace-breakdown`, the load attribution in `results/rfc0004-perf.md`; filmstrips and recordings of the first load and the server-cold switch are kept with the run):

- **Bootstrap of everything before the first screen.** The host fetched the partial model's rows for every group before answering any query (`/sync/partial` about 2 s at 50k, then ingesting 50,000 rows). Now the bootstrap reads instant models only (`readInstantBootstrap` in `@syncbase/runtime`), and the view's slice is answered remote-first (section 6.8) while the replica loads it: the first screen at 50k is the bundle (about 110 ms), opening OPFS (`open.dirs` up to 90 ms on a first load, waiting for the Web Lock), the instant bootstrap (20 ms), the server's answer to the view, and the main thread's decode and render of the first screen (220 to 300 ms in the traced runs).
- **OPFS reopen.** A reopen imported every segment (decoding all rows to rebuild the memtable's index) and replayed the log. The host now saves the engine's stored state as files (`OPFS_FORMAT` 3: an `objects` directory with each segment and index file under its key, and `manifest.json` naming them with the engine's own manifest, `storedManifestJson`/`storedObjectKeys`/`exportObject`), and reopens with `openStored`, which reads nothing but the manifest until a query needs a block: 16.7 ms to restore 50k in the worker. Only flushed state is saved; what was in the memtable comes back by catch-up from the flushed sequence. So the browser host runs the engine **unlogged** (`setUnlogged`): no write-ahead log, no replay records for hydrations and evictions, no replay frame encoded per hydrate. Files a crash leaves behind are still not swept.
- **Server-cold switch.** 2.5 s was the slice's fetch and ingest; remote-first (section 6.8) answers in one server round trip. Remote answers carry the slice's sync groups, so a row outside the replica's groups never shows and then disappears.

**One list per index.** An index on a field had two posting lists per value: an equality list (`field\0value`, used for `=` and `in`) and the ordered list (`__ord:field`) that range filters and sorts walk; compound indexes had an equality list of the joined values next to their ordered list (`__ordx:`). Now an index keeps only its ordered list, and the equality lists exist only for single-field equality indexes on fields with no ordered index (`ModelSchema::stores_equality_list`). `=` and `in` on an indexed field read the ordered list's run for the value (`derived_equality`, a typed candidate filter, then an exact check of the old key); a compound hint reads the `__ordx:` run of its prefix; `scanIndex` and `scanCount` over a derived name answer exactly what the stored list did (same keys, same order, ranges by the old string order). The index file format is version 2 (`INDEX_VERSION`; version 1 files still read), and the server's schema fingerprint names it, so servers reindex once. Full-text tokens are no longer computed for plain index keys (`extract_plain_index_keys`).

Cost at 50k issues of about 1 KB (native, `--release`, three runs; `bench:engine` columns are WASM, `results/rfc0004-perf-engine.md` against `rfc0004-phase4-engine.md`):

| | before | after |
| --- | --- | --- |
| index bytes after flushing 50k rows (native) | 2,272,883 | 1,722,077 (-24%) |
| hydrate 50k rows (native / WASM `bench:engine` load) | 502 ms / 610 ms | 370 ms / 459 ms |
| `flushL0` of 50k (native / WASM `bench:engine`) | 744 ms / 758 ms | 421 ms / 429 ms |
| `flushL0` of 50k as a stepped job in the worker, with queries and writes | 1,035 ms | 579 ms |
| hydration of 50k as sliced requests in the worker | 1,346 ms | 952 ms |
| peak memory of hydrate + flush (native) | 510 MB | 427 MB |
| WASM memory after the 50k hydrate (`bench:engine`) | 222 MB | 192 MB |
| server index bytes written for 30,000 rows (`write-cost.ts`: consolidation / compaction) | 14.22 / 20.95 MB | 14.20 / 20.88 MB |
| queries (`bench:engine`, warm and flushed) | | within 10% (a flushed `scanIndex` of 2,500 rows 5.3 to 6.7 ms) |

The flush got faster also because building a flush no longer sorts postings in one step: postings collect in a hash map while rows apply, and the doc file writer sorts runs of 2,048 and merges them (`DocFileWriter`, each run a bounded unit of the step budget), so no step of a flush sorts the whole memtable. *Targets:* `flushL0` under 500 ms is met in `bench:engine` (429 ms) but not as a stepped job sharing the worker (579 ms); hydrate under 450 ms is met natively (370 ms), not in WASM (459 ms) nor sliced in the worker (952 ms, whose wall time is mostly queries, writes and yields between 160 slices); worst query wait under 8 ms is not met (section 10.3).

*Tests:* the index differential (`index_exec/tests.rs`, its key oracle computing the derived names), `live_remote.rs`, `remote-first.test.ts`, the sync differential of `host-live.test.ts` (its new regression seed: section 6.8), the OPFS suites of `@syncbase/runtime`.

### 10.7 Partial slices under the differential (RFC 0004 "the rest", first round)

The sync differential (`host-live.test.ts`, `SyncWorld`) now mounts views of partial slices: a comments page, a count and a `where` collection per issue over four issues, with their own random stream (`rng(seed ^ 0x2545f491)`, so the sequences of the earlier regression seeds are unchanged; `slices: false` runs them as before, `SYNC_SLICES=0` turns slices off for a randomized run). Eleven actions: mount and unmount a slice view, load, unload and expire a slice, a server and a local comment write, a handover (the server answers, then the slice lands, checked between the two), a handover whose fetch fails, one that goes offline, and a mount while offline; with them still `reopen`, host kill, leader change and fresh bootstrap. The oracle accepts, for a view whose slice is not loaded, pending, any answer the server gave since the view's host started and the view subscribed, or the kept result; held rows must be the answer's row merged with the host's confirmed row (rows with a pending write are not compared). Every view is checked for going back to pending after showing a value and for an empty value between two equal ones within a step; once quiet and online, every slice a view binds must be loaded.

Bugs it found, each fixed (regression seeds in `host-live.test.ts` unless named otherwise):

| Found | Fix |
|---|---|
| A `where()` collection of a partial model subscribed without its slice, so it showed the replica's half of it | `hostCollection` passes the slice |
| Rows sent before a release, arriving after it, stayed in the tab | releases carry a request id (6.8) |
| Stale rows of a held view were never dropped after it was unsubscribed | dropped once nothing unanswered is left (`host.ts`) |
| `dehydrateSlice` dropped another query's entry, and evicted a slice a mounted view used | `LiveEntry.slice`; since then `dehydrateSlice` frees only the tab's copies |
| A view held again (rebootstrap) lost its rows when its slice left | Rust: a waiting subscription keeps the rows its members name (`live_remote.rs` "a query held again keeps its result and rows until its slice is back") |
| A server answer missed this tab's pending write on the model | the answer is refused (`live_remote.rs` "an answer that misses a pending write on the model is not taken") |
| A rebind's resubscribe asked the server again: a second change | `shown` keeps the result (6.8) |
| A row the host did not change but that sits over a remote base was not re-checked | `observe` skips the `same_row` shortcut for it (`live.rs`) |
| `cache.items` built pooled instances for answer ids whose rows the tab no longer had, and kept item arrays across a removal | skipped without a patch; a removal invalidates item arrays (seed 673306703) |
| A write was acknowledged (`liveAck`) with the first part of a split update, so the tab dropped its patch before the part with its effect: `[c0], [], [c0]` | only a last part carries the acknowledgement (seed 1708435346) |
| A view kept across a host change went local on the restored replica before its catch-up | held until the host caught up once (seed 2065216702) |
| A slice loaded before the first bootstrap moved the head, and a reopen then took the replica for a synced one and only caught up: instant rows never came | `manifest.json` records `synced` (seed 2002653464) |
| `liveWrites()` forgot writes the engine had settled without rewriting `pending.sbw1`, so a reopen brought a rejected write back | the file is saved when it forgets one (seed 1286499365) |
| `schema.json` kept an older version after an empty replica was opened by a newer build, so pending writes were migrated twice | `pending.sbw1` holds the version of its writes, so both are saved at once, and `schema.json` is gone (seed 173854067) |
| A partitioned batch's eviction compared the partition seq with the engine's cursor | partitioned batches evict without `atSeq`, a single partition only rows it owns (seed 637379022) |
| An expanded command's `batch` event patched instant-model rows outside the host's groups (partial rows) | such parts are dropped (seed 1300514237; the runtime's fanout should not send them: open) |

The last three failed at the parent commit too (about 4 of 30 randomized runs failed there).

Also new: files in `objects/` no saved manifest names (a session that crashed between an object and its manifest, or before deleting what a compaction replaced) are removed in the background when the replica opens; this session's own files carry its prefix and are never candidates (`host-sync.test.ts` "object files no saved manifest names ... are removed on open").

*Second round (coordinator review).* Two regressions this round made in Chrome, and the two open families, fixed:

- **A dropped cache entry unloaded its slice from the replica.** The first round moved slice eviction from "the collection's entry went" to "the last cache entry binding the slice went", so every query of a team's view dropping out of the tab's cache (30 s unwatched, or the harness's cold switch) threw the team's 16,667 issues out of the host's replica at 50k; the next visit fetched and ingested them again (remote-first hid the wait). The coordinator's Chrome run (`--runs 1 --no-throttle`): cold switch p95 440 ms at 50k (samples 18.7 to 440), 80 ms at 5k; worker WebAssembly memory 691 MB at 50k, 98.5 MB at 5k. Now (section 9, rule 4) no cache entry unloads anything; `dehydrateSlice` and the other explicit requests do, and the host evicts the slice's rows from an index scan. `bench:browser --label rfc0004-rest` (3 runs): cold switch p95 47.1 ms at 50k (45.0 to 50.3; rfc0004-perf 55.5) and 42.5 ms at 5k (40.4 to 45.0; 38.2, 34.9 to 45.8), worker WebAssembly memory 259 MB / 35.7 MB (258 / 35.3), 0 slice fetches and at most 4.1 MB growth over the ten cold switches (the harness now fails a run otherwise).
- **Slices loaded before the first bootstrap** (the family recorded as "a comment missing after catch-up"; seeds 1981513777, 1910074082, 2073225796, 1330316791, 615036230). The catch-up is not filtered by subscriptions on any server kind (the scripted server's `delta` filters by sync groups only, the runtime's fan-out only filters its live stream), so that guess was wrong. The cause: a host that never bootstrapped loaded slices (offline, or while the bootstrap failed), which moved its head; its first bootstrap then brought the instant models and set the cursor to the snapshot's head, skipping every event of those slices in between. Now a first bootstrap of a replica that already holds slices runs as a rebootstrap (cleared, the snapshot, the slices tabs keep fetched again).
- **The "view goes local early" family** (seeds 2131283072, 639910363, 72278942) had three causes, none the missing server head: a batch ingested in steps (`ingestDirectBytes`, or behind another ingest) reached tabs between its steps, so it now holds live updates like a batch with evictions (`ingestsInSteps`); a row the tab kept from its previous host and then deleted came back once the delete's patch settled, because the new host never had it to remove (`LiveHostClient` drops it when the delete is applied); and in 2131283072 another tab's offline write showed and was then rejected by the server, two real changes the oracle now allows when the server rejected a write of the model in the window. With these fixed, a server head in the connection's first frame is not needed: the bootstrap or catch-up that precedes every connect already answers with the head, so "caught up" is that, plus the connection's backlog applied (decided against the protocol change: it is what the host knows anyway, at no cost). One more race showed up once caught-up came earlier: a queued go-local ran after a rebootstrap cleared its slice (2065216702).

Randomized sync runs with slices after the second round: 40 in a row, 0 failed (`SYNC_SLICES=0`: 0 of 20 after the first round).

Benchmarks of the second round, against `rfc0004-perf` (3 desktop runs and the phone column; HEAD d433dd5 rerun on the same machine where it matters):

| row | rfc0004-perf 50k / 5k | rfc0004-rest 50k / 5k | HEAD today 50k / 5k (1 run) |
|---|---|---|---|
| cold switch p95 (ms) | 55.5 / 38.2 | 47.1 / 42.5 | 45.4 / 46.9 |
| preloaded switch p95 (ms) | 24.9 / 26.6 | 33.6 / 27.3 | 33.9 / 37.1 |
| status change p95 (ms) | 38.4 / 34.1 | 39.3 / 38.6 | 35.3 / 37.8 |
| search keystroke p95 (ms) | 52.4 / 34.7 | 48.5 / 32.7 | 52.4 / 38.0 |
| 2,500-row update, main-thread script p95 (ms) | 12.9 / 3.7 | 16.5 / 3.7 | 14.0 / 3.7 |
| title edit: Event Timing entries over 16 ms | 0 / 0 | 0 / 4 (2 of 3 runs) | 0 / 0 |
| first screen (ms) | 692 / 581 | 714 / 588 | 637 / 672 |
| server-cold switch (ms) | 98.8 / 55.9 | 90.8 / 56.6 | 80.8 / 49.0 |
| OPFS reopen (ms) | 472 / 451 | 476 / 466 | 466 / 462 |
| worker WebAssembly memory (MB) | 258 / 35.3 | 259 / 35.7 | 257 / 34.8 |
| flicker | 0 | 0 | 0 |

The 5k title-edit entries are one keystroke a run whose four events took 24 ms with handlers under 6 ms (one frame missed, not script); six isolated 5k runs after it had none, and HEAD's single run had none, so whether this tree makes it likelier is not settled (open). The 2,500-row update at 50k is 1 to 3 ms over HEAD's rerun; `cache-main-thread` (Bun, the same update without Chrome) is 2.0 ms against HEAD's 2.6 ms, so the difference is not in the cache. `bench:engine` and `worker-latency` are within noise of `rfc0004-perf` (worst query delay 9.48 ms during a flush, 10.4 ms during an eviction).

*Open after the second round:*

- The 5k title-edit frame above.
- Per-key eviction marks (the `locallyEvicted` exemption) are still not done. Dropping a server patch on a row this host evicted is wrong on its own: a slice fetch answered before the patch would bring the row back without it. The fix is an incomplete-row flag in the engine (a row a patch made without a put is hidden from reads until a put or a hydration completes it).
- The partitioned delete guard is still the in-memory map of a row to the partition of its last put: a row does not record its partition, and the server's resolver (`resolveOp(op, syncGroups)`) may use the op. Deriving it needs the partition stored with the row's put state in the engine.
- `bench:browser` does not film the go-local handover yet; click-to-paint, query wait, worker memory, the `scanIndex` regression and declarative migrations in Rust are the next round.
- A tab's patch of a row it kept from its previous host (not a delete) shows the kept row without the patch once the patch settles, until the new host sends the row; not seen by the differential.

WASM bundle: 2,812,639 bytes (2,802,614 before, +10,025: the held-row and pending-write checks in `live.rs` and `engine.rs`).

### 10.8 The frame budget, measured to the frame (RFC 0004 "remaining performance targets")

**What bounds click to paint: Chrome holds a worker's reply until the input's frame is out.** An experiment in a scratch harness: a page posts to a worker on `pointerdown`, and the worker answers at once. With no input, the answer is handled 0.1 ms after it was posted; after a click, 4 to 18 ms later, always after the frame that contains the click's own work. So any interaction whose result comes from the worker takes at least two frames: the click's frame (handlers, the urgent render) and the next one, which shows the result. On a 16.7 ms grid that is 33.4 ms when the click lands at the start of a frame, and a p95 of 33 to 36 ms with no work at all. The status change, the cold view switch and the search keystroke all need the worker (the host's answer). The preloaded switch does not (its result is in the tab's cache), and it fits: 19.4 to 29.4 ms p95. The targets stay as written. These are the frame arithmetic and the numbers:

| interaction (50k, desktop) | frames it needs | floor on the grid | measured p95, this round (1 run each) |
|---|---|---|---|
| preloaded view switch | 1 (+ the click's own frame) | 16.7 to 33.4 ms | 20.3 to 37.7 |
| status change | 2: the click's frame (7.7 ms of Base UI `Select` closing: pointer events, focus, layout), then the host's update | 33.4 ms | 36.3 to 39.9 |
| cold view switch | 2: the click, then the host's answer (four `live.update`s in 15 ms) | 33.4 ms | 33.4 to 51.8 |
| search keystroke | 2 to 3: the keystroke, the deferred list render, the host's answer (four parts of 40 to 77 KB) | 33.4 to 50 ms | 40.4 to 48.6 |

What this round changed on the way there:

- **One message per host turn.** A tab's live requests (subscribe, release, read) go out as one message per microtask (`LiveHostClient` outbox, flushed before any other port message so order holds), and the host runs a turn's urgent requests in one priority-0 task, in order, then its releases. Before this, ten subscribes of a cold switch were ten tasks and ten updates. Subscriptions never answered run first in an update (`take_update_within`): a view a tab opens does not wait behind re-runs of the ones it shows. A host-side flush on a macrotask was tried and removed: it added a task between the request and the answer.
- **The view's first commit renders the viewport only** (overscan 0; the 24 overscan rows follow in a transition after the first paint), the first page of a group is 60 rows (it was 100; a list shows about 21), and `IssuesView` is memoized so a filter keystroke does not render the list urgently.
- **Optimistic paint is measured** (`statusOptimisticMs`: a `MutationObserver` and the first frame where the row shows its new status or has left). It is 11 to 25 ms p95 at 50k against a 16 ms target: the click's handlers (7.7 ms) and the urgent render share the click's frame, and when the click lands late in a frame the paint is the next one.
- **The 2,500-row update** was 15.3 ms of main-thread script at 50k. Three causes, each with a test in `cache.test.ts`. (1) Every row of a result list counted as observed, because the React snapshot proxy watches each item's lifecycle, so an update decoded and re-hydrated all 2,580 rows. Now a row only its lifecycle is watched on is marked stale, unless the update deletes it or brings it back (the frame's `deletedAt`, read without decoding the row): "an update decodes the rows views read, not every row a result list watches". (2) The eager decode was per frame, and the host sends a large update in parts of fewer than 200 rows, so every part was decoded. It is now per update: "an update in parts of a few rows each decodes no row nothing reads". (3) A row with a CRDT field comes as a delta, and the delta was applied, decoding the row, as it arrived. Now it is applied on first read; chains of two or more are decoded in idle time, and a chain longer than 8 is decoded by the next delta: "rows that come as CRDT deltas are decoded when read, with the delta applied". At 50k: 15.3 to 6.8 ms p95 (median 4.2). What is left is per row (key, map entry, result arrays), across the 5 to 10 parts the host splits such an update into.
- **The 5k title-edit row** (10 runs of 7 keystrokes in one session, with every Event Timing entry over 16 ms and the host's trace): key to paint p50 7.1, p95 8.6 ms. Entries over 16 ms came in 2 to 5 of 10 runs, all with handlers under 5.3 ms and input delay under 1.5 ms; the rest of the 24 ms is time from the end of processing to the next presentation. In all but one run the worker was idle (the exception was a 9.3 ms flush in the worker, not on the main thread). These are missed presentations of headless Chrome, not script. The harness's single-run row stays a flaky signal, and the targets are unchanged.

**Query wait during jobs (10.3).** `stepJob` now reports its phase, and `worker-latency` records the longest step per phase (`job_steps` gives the same natively). The units that overshot, and their bounds:

| unit | was (WASM) | cause | now |
|---|---|---|---|
| flush, file phase | 20 ms natively in one unit | a 50k flush's 250,000 posting lists were in one `HashMap`, which rehashed them all in one unit | 64 shards (`ShardedPostings`, "posting_shards_split_a_flush_evenly"); sort runs of 512 lists |
| flush, the index file's end, the seal, the publish | 6 ms | each ran after a full step's work | each starts a step of its own (`StepBudget::alone`; "a_flush_finishes_its_file_seals_and_publishes_in_steps_of_their_own") |
| flush, a large posting list | 6.1 ms | a 16,000-posting list was one unit wherever it fell | a list of 2,048 postings or more starts a step and spends by its size (`ListPace`; "a_large_list_waits_for_the_start_of_a_step") |
| flush and eviction, the publish | 4 ms / 5.5 ms | dropping the job's per-row state (50,000 document ids; 5,000 evicted rows) | freed in budgeted units before the publish |
| eviction, sealing a rewritten segment | 4.6 ms | after a step's rows | a step of its own ("an_eviction_seals_a_rewritten_segment_in_a_step_of_its_own") |
| the first read after a publish | 5 to 7 ms | the new segment's blocks were cold | a flush puts the blocks of the rows tabs show into the block cache (built from the frozen memtable, no decode), and an eviction reads those of its rewritten segments back before it publishes ("a_flush_keeps_the_blocks_of_the_rows_tabs_show_warm", "an_eviction_keeps_...") |

The longest step is now 3.4 to 4.4 ms for every job. Five `worker-latency` runs (`rfc0004-frame-worker-1..5`) give these worst query waits. Checkpoint: 2.86 to 3.01 ms. Index merge: 2.01 to 3.82 ms. Compaction: 2.87 to 3.39 ms. Hydration: 5.93 to 9.41 ms (under 8 ms in four of five runs). Flush: 8.21 to 9.41 ms. Eviction: 7.85 to 8.70 ms (under 8 ms in one of five). The target is not met for flush, eviction and hydration. These three jobs move between runs on this machine: an earlier series of five on a build with the same step lengths gave a flush of 7.4 to 8.0 ms. What remains is a step (up to 4.4 ms), plus the queued writes and live updates, plus a query that runs right after a publish. That query reads the new segment cold, and after an eviction it also skips the 5,000 dead documents that stay in the index's lists until a merge (up to 4.4 ms even warm). The probe benchmark's queries are not live subscriptions, so the warm-up does not reach them. The eviction's publish step is 3.9 ms in WASM (1.35 ms natively: the probe, the publish, and the affected rows of 5,000 keys). A 2 ms step budget was tried and did not move the worst wait. A flush's 50,000 document ids are freed by the engine's garbage steps after the publish (`Garbage::Ids`). Freeing them during the warm phase, before the publish, lost the id of a row deleted after that point. The state-machine suite found it (`regression_a_row_deleted_late_in_a_flush_keeps_its_document_id`).

**Worker memory (9).** Natively the engine holds 18 MB after loading 50k linear rows team by team (`examples/memory_profile.rs`, a counting allocator; segments and index files 7 MB). What the browser measured (250 to 270 MB) is the WebAssembly memory's high-water mark, which never shrinks. Its parts:

- A slice of 16,700 rows reached the engine as one 20 MB frame, copied twice. It now goes in parts of 512 rows in one ingest, and `beginHydrate` takes the bytes by value ("a large slice reaches the engine in parts of a bootstrap chunk, and the view does not change"). Each team switch added 43 MB before, 20 MB now.
- The memtable takes about 5.5 KB of WebAssembly memory per row. Ingest steps (priority 1) starve the flush (priority 2), so a whole slice sits in the memtable before its flush. Bounding the memtable to 4,096 rows during an ingest (a flush takes it first) brought the first screen's peak from 115 to 78 MB. It did not lower the session's peak (still 260 MB in a 3-run harness), and it put hydration's worst query wait at 8.6 to 10.5 ms: many small flushes, each followed by cold reads. It was reverted.
- A compaction at 50k adds about 21 MB. The block cache (32 MB) and the index caches fill as the session reads.

At 50k the 3-run harness measures 254 MB p95 (251 to 267; HEAD 259 in a run the same hour). The parts above are not the session's peak: that comes later, from a compaction at 50k (about 21 MB), the block cache (32 MB) and the index caches as the session reads. An 8 MB block cache brought it to 220 MB, but it put the cold switch's tail at 42 to 52 ms, so it was reverted: click to paint comes first. Getting under 150 MB needs two larger changes to the engine's layer and its compaction job (open): keeping the memtable's rows encoded (about 1.2 KB a row instead of 5.5 KB), and a compaction that does not decode every row it moves.

**Numbers of this round.** `bench:browser --label rfc0004-frame` ran 3 desktop runs and the phone column; exit 0, flicker 0, hand-over changes 0. HEAD 15fbf9c was run on the same machine in the same hour (`benchmarks/browser/results/rfc0004-frame-head.md`, 1 desktop run):

| row (p95 unless said) | rfc0004-frame 50k / 5k | phone 50k / 5k | HEAD today 50k / 5k |
|---|---|---|---|
| status change (ms) | 35.3 / 35.5 | 58.4 / 54.6 | 32.7 / 39.6 |
| status change, optimistic paint (ms; new row) | 20.4 / 19.1 | 42.8 / 41.0 | not measured |
| preloaded switch (ms) | 31.5 / 35.2 | 35.3 / 33.9 | 22.9 / 33.6 |
| cold switch (ms) | 39.9 / 41.5 | 65.5 / 53.5 | 53.4 / 36.3 |
| search keystroke (ms) | 48.5 / 32.1 | 35.6 / 34.8 | 46.0 / 37.3 |
| 2,500-row update, main-thread script (ms) | 6.4 / 1.6 | 29.2 / 7.7 | 17.8 / 4.7 |
| title edit, Event Timing entries over 16 ms | 0 to 4 / 0 | 0 / 0 | 0 / 0 |
| first screen (ms) | 623 / 615 | 766 / 738 | 589 / 617 |
| server-cold switch (ms) | 83.2 / 51.1 | 134 / 93.5 | 82.6 / 56.0 |
| OPFS reopen (ms) | 469 / 459 | 630 / 591 | 468 / 461 |
| worker WebAssembly memory (MB) | 254 / 37.3 | 268 / 44.7 | 259 / 35.7 |

Single runs of the interaction rows move by 5 to 15 ms (HEAD's status change at 50k passed in its one run). The changes that are clearly outside that spread: the 2,500-row update (17.8 to 6.4 ms at 50k), the cold switch at 50k (53.4 to 39.9), and the hand-over and optimistic-paint measurements, which are new. Filmstrips of a `--trace-breakdown` run at desktop and on the phone (first load and server-cold switch filmed through the 2.5 s hand-over) show no empty, partial or changed screen. WASM bundle: 2,842,013 bytes (2,812,639 before, +29,374: the warm phases, the paced lists, the live table's order of runs, the frame's lazy parts).

**Not done this round:** the incomplete-row flag and the `locallyEvicted` exemption, the partition stored in the row's put state, the patch of a tab-kept row, the runtime's fan-out of command sub-ops (10.7), the `scanIndex` regression, and declarative migrations in Rust (`compileDeclarativeMigrations` still runs the IR in TypeScript for the server's sequencer, compactor and commit pipeline: `packages/runtime`, the other session's area).

### 10.9 The narrowed checks of 10.7, and the open targets (RFC 0004 "remaining work")

**Incomplete rows (10.7 a).** A replica lacks rows the server has: rows it evicted, and rows of slices it has not loaded. A confirmed op other than a put used to make such a row out of nothing: a patch of `priority` produced a row with only `priority`, and every read showed it. Now the engine marks that row incomplete and no read shows it until a put or a hydration completes it. Only a replica engine does this (`SyncbaseEngine::set_replica`, WASM `setReplica`, set by the host's `prepareEngine`). A pending write follows the same rule: an edit of a row the replica lacks shows nothing until the row arrives. So an eviction by the server keeps the pending writes of the row, which is gone from the screen, until the server accepts or refuses them. Only a purge (the client gave up a group) and `evictRows` drop them, and the host lists those in `droppedWrites` (`takeDroppedWrites`). The flag is saved in `Manifest.replica`, because `open` replays the WAL before any setter could run. A server engine still shows a row a patch made: making the rule engine-wide broke the runtime's differentials, whose server accepts patches of missing rows. The row format is version 5 (`ROW_ENCODING_VERSION`). The tombstone byte is now a flags byte: bit 0 means a deleted seq follows, bit 1 marks the row incomplete, and bit 2 means the partition of the row's last put follows (b). Version 4 rows decode unchanged, and `SEGMENT_VERSION` stays 8. `is_deleted()` is true for an incomplete row, and `is_tombstone()` is the old test. In `merge_from` a row stays incomplete only if both sides are, and a put clears the flag. The sync differential (`host-live.test.ts`) no longer exempts rows a host evicted (`locallyEvicted`): such a row must now be absent or exactly the server's, and the `onEvicted` relaxation of `runSyncSeed` is gone. Named tests: `a_replicas_patch_of_an_evicted_row_is_hidden_until_a_put` and `an_incomplete_row_stays_hidden_through_a_flush_until_a_hydration_completes_it` (engine). The state machine runs in replica mode and server mode, with an oracle of incomplete rows. Seed 1651359326 failed on the HEAD bundle and passes now.

A patch that moves a row into a loaded slice (a comment moved to a loaded issue) reaches the host as a patch of a row it lacks, which is now hidden. The host fetches the row whole, with a point load by `id`, and hydrates it. That completes the row, and the batch and the fetched row reach the tabs as one change (`completeEnteredRows`, held under `beginReplace`; seeds 920221327 and 1292755544). Only a patch that sets a loaded slice's field can place a row in that slice. So only such patches are checked against the replica. Before, every patched row of every batch was read: a 2,520-row batch made 2,520 point reads, which filled the block cache with 44 MB of decoded rows (found by the memory measurements below).

**The partition stored with the row (10.7 b).** A cross-partition move is a delete in the source partition and a put in the destination, and they arrive on independent streams. The guard against the source's delete lived in `host-sync.ts`, in a map of row to partition that a restart lost. Now a put records its partition in the row (`RowState.partition`), and the engine skips a delete from another partition while the row is live under a different one. `evictRows(keys, atSeq, partition)` keeps rows another partition put. The map, the TypeScript guard and the batch's sub-op filter are deleted. Named tests: `a_moved_rows_source_delete_leaves_it_after_a_flush_and_a_reopen` (state machine, `Action::PartOp`; it fails with the guard disabled) and "a moved row's source delete that arrives after a restart leaves the row (the row records its partition)" (`host-sync.test.ts`; it fails on HEAD).

**A kept row patched after a host change (10.7 c).** After a rebind, a tab keeps the rows of its previous host until the new host sends them again. A write the new host processed over such a row was settled at once, so the tab showed the kept row without the edit. Now a processed patch over a kept row stays until the host sends the row or drops it (`PatchEntry.processed`, `LiveHostClient.kept`). The differential's check on the patch layer after settling counts `pendingPatches - keptPatches`. Named test: "a tab's edit of a row it kept from its previous host shows until the new host sends the row" (`host-sync.test.ts`). Seed 784562236 covers a second rebind, where the applied seq resets.

**A command's sub-ops outside a host's groups (10.7 d).** A command expands to ops on several rows, and those rows can belong to other sync groups than the command's row. The runtime sent each connection the whole event. Now the commit pipeline stamps each sub-op with its row's groups, and `DeltaFold` (`pack.ts`) gives each connection only the sub-ops it may see: in the live fan-out and in both hot-tail catch-ups, and the pack's block index includes sub-op groups. Named test: "a command's ops on rows of other sync groups" (`packages/node/test/subscriptions.test.ts`; it failed before). `scripted-server.ts` mirrors the rule. A CRDT checkpoint sub-op cannot carry groups yet; that is open. The other session's files touched: `packages/runtime/src/commit-pipeline.ts`, `pack.ts`, `fanout.ts`, plus one `Manifest` field each in `crates/syncbase-core/src/manifest.rs` and `index/server.rs`.

With all four, 40 randomized sync-differential runs in a row pass, and `host-live.test.ts` passed 20 times in a row. Two seeds that fail on HEAD still fail and are open: 269268543 (instant rows lost across a host kill and reopen) and 1745688979 (a page flicker).

**Worker memory: where the high-water mark comes from (9).** `benchmarks/engine/src/memory-phases.ts` replays the linear app's first load against its dev server on an in-process host, the way the SharedWorker runs it, then the browser benchmark's step 8 (a 2,500-row view and ten server batches that patch every row of it). It prints the WebAssembly memory after each phase. A temporary counting allocator in the WASM bundle gave the live bytes per engine call (about 160 KB of code; measurement builds only). `bench:browser` now logs the worker's memory at every step boundary. In Chrome at 50k (first run of `rfc0004-mem`):

| after | WASM memory | what is live at the peak |
|---|---|---|
| step 1, first load (team eng's slice) | 116 MB | about 80 MB: the active memtable and the frozen one being flushed (about 6,500 rows each, about 9 KB a row with postings, against 1.3 KB encoded), plus segments |
| step 2, the other teams' slices | 176 MB | the same per team, plus a compaction of the L0 segments |
| step 4, status changes | 230 MB | a compaction and the index merge after it |
| step 8, ten batches of 2,520 rows | 261 MB | the block cache: each flushed batch warms the blocks of the rows tabs show, and the cache keeps them until a compaction (about 9 MB a batch) |

The block cache's 32 MiB budget counts decompressed bytes. Decoded rows take 1.5 to 2.5 times that in WebAssembly, so the cache alone holds 50 to 86 MB. The allocator (dlmalloc) never returns memory, and how badly it fragments depends on how jobs interleave with ingest. The same build on the same server state ends anywhere from 168 to 239 MB in the Bun replay. What changed: `exportObject` lends the stored bytes instead of copying a 19 MB segment first (`MemoryObjectStore::with_bytes`), and the completion check no longer reads every patched row (above). Dropped: reserving a compaction's or an eviction's output buffer at the size of its inputs, so it would not double its way to 20 MB. With one large contiguous request at the job's start the high-water mark got worse (256 MB against 210 to 239 MB on the same server state), and it was reverted. The 150 MB target is not met. Reaching it needs both a smaller live peak and less fragmentation. The live peak needs the memtable's rows kept encoded (the plan of 10.8) and a block cache whose budget counts decoded bytes. At 32 MB of real memory the cache would hold about 40% of what it holds now. The 8 MB attempt of 10.8 showed what that costs the cold switch, so it is a decision about the switch's tail, not a bug fix.

**Query wait during jobs (10.3).** The engine calls ahead of each query over 7 ms were traced (`DIAG=1`, a timeline of every engine call in the worker). Two patterns. During a flush, the first query after the publish runs in one call of 7.5 to 8.2 ms: it reads the new segment and the new index run cold. The flush's warm phase covers the rows tabs show, not a new query's index lists. During an eviction, a job step (3.8 ms) and a live update already queued (3.4 ms) run back to back before the query's message is even dispatched. Two attempts made no difference and were dropped. A 2 ms step budget gave a worst wait of 6.9 to 9.2 ms. Ending a budgeted update part right after it answers a new subscription did not touch either pattern. Five runs (`rfc0004-mem-worker-1..5`): flush 6.61 to 9.12 ms (under 8 in four of five), eviction 6.92 to 8.40 (four of five), hydration 5.82 to 7.99 (five of five), checkpoint 2.75 to 3.09, index merge 1.89 to 2.63, compaction 2.78 to 3.36. HEAD in the same hour (three runs): flush 8.30 to 9.40, eviction 7.28 to 8.62, hydration 6.16 to 11.42. The target is met for hydration and not for flush and eviction. What is left is the cold read after a publish. Warming the new index run's lists for the subscriptions tabs hold, in the flush's warm phase, is the next step.

**The 2,500-row update (10.1).** A CPU profile of step 8 in Chrome shows where the handler goes. `repin` walked all 2,500 ids of a result twice, building a view key for each, every time the result changed. A batch that changes the field a view sorts by reorders the view without changing who is in it. Now `repin` only touches the ids that joined or left. The rows of an update carry their view key (`LiveUpdateEvent.rows[].vk`), so the cache does not build it a second time. The rest is per row: decoding the key, the held-row map, and marking the instance stale. Numbers are in the table below.

**Optimistic paint of a status change (10.1): the target, argued.** Per-sample values at 50k are 6 to 22 ms, and they split by where in the 16.7 ms frame the click lands. The paint can only come at the end of the frame the click's work lands in. A click right after a frame starts therefore measures at least 16.7 ms plus the paint, even when the handler takes no time. With 10 samples, p95 is the slowest or second-slowest sample, so a p95 under 16 ms needs every click to land at least about 1.5 ms into its frame. The click's own JavaScript is 2.3 to 3 ms in a CPU profile (`runCommand` 0.16 ms of it). The 7.2 ms task of the trace is mostly Base UI's `Select` closing: pointer and focus events, `focus()` and `getBoundingClientRect` layouts. The proposal is a target the frame grid allows: the paint in the click's frame or the next one, which is under 33.4 ms. The measured values meet that. The target itself is unchanged.

**scanIndex (10.6).** Since the index lost its equality lists (index format 2), a key scan of an `indexed` field ran a full query over the ordered list, cloned every row into a hit, built equality-key strings and sorted. Then `scan_frame` encoded the cloned rows again. A point scan of one field now reads the ordered list at the key of each value that prints as the key (string, JSON, bool, number, bytes), lends the rows where they are, keeps exactly the rows whose equality key is the key, and encodes them in row-id order (`derived_point_frame`). Compound indexes, ranges, limits and lossy ordered keys keep the old path. The state machine checks the frame against the old path on every step (`teamId` there holds strings, `I64(1)` and `Bool(true)`, so several candidates merge), and dropping the merge's sort fails it. 2,500 rows in memory: 4.4 / 4.7 ms (HEAD the same hour 5.6 / 7.5); flushed: 4.2 / 4.3 ms (HEAD 6.7 / 6.8).

**Declarative migrations in Rust only: the smallest cut, proposed.** The Rust engine already runs `MigrationIR` (`migrate_rows`, `migrate_mutation_op`, WASM `migrateRowsJson` and `migratePendingOpJson`), and the host hands it the IR (`MigrationRegistry.declarativeIR`). The server side still runs `applyDeclarativeStepsToRow` and `applyDeclarativeStepsToOp` in TypeScript, through `compileDeclarativeMigrations`. The smallest cut has three parts. (1) In `packages/client/src/migration.ts`, `MigrationRegistry` runs a step whose migrations are all declarative through one WASM call per batch: the rows as a rows frame, not JSON, so a new export takes frames. `compileDeclarativeMigrations` keeps only `declarative`, and the two TypeScript interpreters are deleted. A hand-written `SchemaMigration` (user code) keeps its `up`. (2) The registry gets the WASM module once (`setMigrationWasm`). (3) In `packages/runtime`, the only change is registering the module where it is first loaded: one line where `wasm-codec.ts` resolves `defaultWasmPromise`. `toMigrationRegistry` and its callers do not change: the sequencer, the compactors, the commit pipeline and `row-source.ts`. They already await that module before they touch rows, because they need it for segments. The parity tests (`parity-proptest.test.ts`, `migrations-e2e.test.ts`) then compare the registry with itself and become tests of the Rust path against fixtures. Not done this round: the runtime is the other session's area.

**Numbers of this round.** `bench:browser --label rfc0004-mem` ran 3 desktop runs and the phone column; exit 0, flicker 0, hand-over changes 0, 0 slice fetches and 0 MB growth over the cold switches. HEAD 7a9055f ran on the same machine right after it (3 desktop runs; its results stay in scratch). Medians of three, 50k / 5k:

| row (p95 unless said) | rfc0004-mem | HEAD the same hour | rfc0004-frame (10.8) |
|---|---|---|---|
| status change (ms) | 38.0 / 37.0 | 40.2 / 39.3 | 35.3 / 35.5 |
| status change, optimistic paint (ms) | 21.6 / 23.4 | 18.7 / 24.5 | 20.4 / 19.1 |
| preloaded switch (ms) | 31.0 / 24.6 | 34.3 / 30.4 | 31.5 / 35.2 |
| cold switch (ms) | 32.7 / 41.7 | 39.5 / 41.1 | 39.9 / 41.5 |
| search keystroke (ms) | 46.8 / 37.1 | 51.9 / 34.3 | 48.5 / 32.1 |
| title edit (ms) | 9.2 / 8.8 | 11.3 / 8.4 | 9.2 / 8.8 |
| 2,500-row update, main-thread script (ms) | 6.1 / 1.9 | 6.4 / 2.3 | 6.4 / 1.6 |
| first screen (ms) | 671 / 591 | 641 / 621 | 623 / 615 |
| OPFS reopen (ms) | 477 / 460 | 472 / 459 | 469 / 459 |
| server-cold switch (ms) | 73.8 / 47.6 | 77.2 / 49.9 | 83.2 / 51.1 |
| worker WebAssembly memory (MB) | 261 / 37.4 | 259 / 37.2 | 254 / 37.3 |

Phone column (one run each, 50k / 5k; 10.8's in parentheses): status change 55.2 / 53.9 (58.4 / 54.6), cold switch 55.0 / 52.7 (65.5 / 53.5), 2,500-row update 25.4 / 7.6 ms (29.2 / 7.7), worker memory 259 / 45.1 MB (268 / 44.7). No row moved outside the spread of single runs (5 to 15 ms for the interactions) against HEAD: load and latency are unchanged, as item 2 required. The 2,500-row update is 6.1 against 6.4 ms: the `repin` change is a small gain at 50k, not the target. `bench:engine --label rfc0004-mem-engine` (3 runs) against HEAD the same hour: `scanIndex` 4.4 / 4.7 ms (HEAD 5.6 / 7.5), flushed 4.2 / 4.3 (6.7 / 6.8); every other row within 5%. `cache-main-thread --label rfc0004-mem-cache` is level with HEAD. WASM bundle: 2,819,586 bytes (2,842,013 at HEAD).

**Not done:** worker memory under 150 MB, query wait under 8 ms in five runs for flush and eviction, the 2,500-row update under 4 ms at 50k, optimistic paint under 16 ms (argued above), declarative migrations in Rust (proposed above), groups on a CRDT checkpoint's sub-ops, seeds 269268543 and 1745688979.

### 10.10 The failing sync seeds, sub-op groups, memory, query wait, migrations (RFC 0004 "failing seeds, then memory and query wait")

**Seed 269268543: instant rows lost across a host kill and reopen.** Root cause: a host restarted while every tab was offline knows no tab's sync groups (a tab sends them only when it connects), so `HostSync` asked the server for `this._groups ?? this.unionGroups()`, which was `[]`. A slice load still ran (the view that triggered it was mounted before the stores went offline), its catch-up found a trimmed partition and turned into a rebootstrap, and that rebootstrap fetched the snapshot for no groups: 0 rows. It cleared the replica, ingested nothing and kept the server's cursor, so every later catch-up started at the head and the Issue rows never came back (data loss on the replica until a manual rebootstrap; pending writes were kept). Fix (`host-sync.ts` `groups()`): until a tab connects, a restored replica fetches, catches up and rebootstraps for the groups it was saved with plus the tabs' union; a fresh replica still uses the tabs' union. Regression seed 269268543 (failed on `f9c8fff`).

**Seed 1745688979: a page flicker.** Root cause, in the product: a server batch behind a sequence gap made the host catch up (`catchUp` applied the missed events) and then apply the batch, each as its own live update, so a view went `[a, c, e]` to `[a, c]` (the gap's patch of `e`) to `[c]` (the batch's move of `a`). Fix: the catch-up and the batch run under one `beginReplace` (`onServerBatch`), as a slice load that catches up first already did. Regression seed 1745688979 (failed with the first fix in, so each seed pins its own fix).

**Seed 835431251 (found by the gate run; fails on `f9c8fff` too): rows of a host's new groups evicted as the server committed them.** A tab added group `g:2` while the server was down; the rebootstrap for it failed, and the transport later reconnected on its own with the groups of its last connect (`[]`). The host then caught up for `g:2`, but the server's connection still held no groups, so it evicted every row of `g:2` it committed afterwards (`Issue/c`, put at seq 32, never reached the host). Fix (`host-sync.ts` `resync`): after the catch-up the host reopens the connection when its groups differ from those it last connected with (`_connectedGroups`). Regression seed 835431251 (fails without the line).

After the three: 60 fresh random sync seeds in a row passed, `host-live.test.ts` passed 20 times in a row (60 more randomized seeds, three per run) and `bun run test` twice. Before the third fix, one `bun run test` run had failed on 835431251; no other failure showed up.

**Groups on a CRDT checkpoint's sub-ops.** `crdtCheckpoint` gets `syncGroups?` like the other ops (TypeScript `MutationOp`, Rust `MutationOp::CrdtCheckpoint { sync_groups }` with `#[serde(default)]`, both directions of `engine-binding.ts`), and the commit pipeline stamps it like any sub-op (`withOpSyncGroups` lost its checkpoint exception; `scripted-server.ts` too). Before, a checkpoint a command wrote on a row of another group carried no groups, which `eventForGroups` reads as a public op: every connection got the folded document. Named test: "a CRDT checkpoint a command writes on a row of another group goes only to that row's groups" (`packages/node/test/subscriptions.test.ts`; fails without the fix).

**What a connection that does not see the command's own row still gets.** The first test of that file now checks the event field by field: no `syncGroups`, no `routes`, no `syncGroups` on the batch op, no field value of the own row (the patch `x (own)` is absent). What it still names: the batch's `model` and `id` (the command's own row, `Team/t-g1`), the event's `seq`, and the writer's `clientEventId` (and `partitionId` when set). Dropping the id would need a sub-op-only event shape; not done.

**Two more bugs found on the way, both in the runtime.**
- A command that moves its own row to other groups lost its ops on other rows: the pipeline replaced the event's op by the row's full state (`buildFullRowSyncOp`), so the batch's patch of `t-g2` reached no connection and was missing from the log (catch-ups and delta folds read the stored event). Now the full state and the other rows' ops stay in one batch. And that full state was a `patch` when the command's own op was not a put; a replica that never held the row keeps a patch of it incomplete and hidden (10.9), so the moved row never showed on hosts of its new group. It is a `put` now. Named tests: "a command that moves its own row to other groups keeps its ops on other rows" and "a row a command moves into a host's groups shows on that host (a patch of a row it lacks stays hidden)".
- The standalone server (`packages/node/src/index.ts`) and `FanoutShardRegistry` (`sharding.ts`) dropped the sequencer's row evictions, so a connection that lost access to a row was never told live (only a later catch-up or rebootstrap removed it). Both pass them on. Named tests: the move test above (alice's eviction) and "FanoutShardRegistry passes a batch's row evictions to every shard" (`production.test.ts`). Each of the four tests fails with its fix taken out.

**Worker memory (9): measured per phase with live bytes, not met.** `memory-phases.ts` with a temporary counting allocator in the WASM bundle (live bytes, peak live bytes and the largest single allocation per phase; measurement builds only, removed) separates what is live from what the allocator wastes. Three findings, and what each led to:

- *Posting lists of one row cost a B-tree node.* `DocSet` kept its containers in a `BTreeMap<u16, Container>`; a set of one document (every key of a unique index: `identifier`, `sortOrder`, the three compound orders) allocated a whole leaf node, about 400 bytes natively. The containers are now a vector sorted by key (`query/docset.rs`; same encoding, same operations). One team's slice of 16,700 linear rows in a memtable, natively: postings 2,970 to 1,810 B a row, rows plus postings 5,471 to 4,311 B a row (rows alone 2,501, encoded 1,153).
- *A compaction asked for one 20 MB block.* Its output segment buffer doubled from 9.95 to 19.9 MB while the 9.95 MB one was still live: the largest single allocation of the session, and at batch 1 the WebAssembly memory grew by 35 MB with live bytes barely higher. A compaction now writes its output in segments of at most 8,192 rows (`COMPACT_SEGMENT_ROWS`, disjoint key ranges, one manifest save; named test `a_compaction_writes_its_rows_in_segments_of_bounded_size`), and the host's compaction trigger counts the last compaction's outputs as one segment (`segmentRuns` in `opfs-worker.ts`). Largest allocation after: 5 MB.
- *The block cache holds 1.5 to 2.5 times its budget.* Counting its 32 MiB budget in decoded bytes (an estimate per row) cut the live peak of the batches from about 147 to 125 MB. It also cut what the cache holds to about half, and the worst query wait during an index merge went from 1.9 to 3.5 ms (HEAD, five runs) to 8.7 to 10.2 ms (five runs); with the old accounting it was 3.5 to 3.9 again. Reverted: a trade-off for the owner, not taken silently (`block_cache.rs`, `segment.rs` and `index_exec/mod.rs` are unchanged).

In the Bun replay (three runs each, same hour): end of the batches 199 / 204 / 208 MB against HEAD's 234 / 235 / 235; after the three teams' load 164 to 199 against 214. With the counting allocator the peak live bytes are 139 MB while the third team's slice ingests (base 51 MB live, plus about 5.2 KB a row while 16,700 rows ingest and flush), and fragmentation adds up to 60 MB on top (one run's memory went from 154 to 198 MB while live bytes never exceeded 109). 150 MB is not reachable by these changes: it needs the ingest's live peak down (memtable rows kept encoded, about 1.3 KB a row instead of 2.5 natively; the flush's `DocChanges` build a second copy of every posting of the frozen memtable) and fewer large short-lived buffers. Not started this round: encoded memtable rows (the `MemLayer` API lends `&RowState` to about 20 call sites; the plan of a decoded copy cached per read row is sketched in the notes of this round).

**Query wait during jobs (10.3).** The eviction's slow query was a read of rows tabs had just released (the probe of `worker-latency` subscribes, gets its answer and releases, like a view a tab leaves and opens again): the warm phases kept only rows of held subscriptions warm. The live table now remembers the rows of the last 1,024 released row subscriptions (`LiveTable::recent`) and warms those blocks too. The flush's worst wait was under 8 ms in all five gate runs (table below), but 7.3 to 8.1 ms in three runs earlier the same day on a tree without the third seed's fix, so its margin is small and partly noise. What remains of it is the first query after the publish, which decodes the new index run's lists cold in one call (a `liveTakeUpdate` of 7.2 ms in a `DIAG` trace); warming those lists in a job step would need the index executor's list loading outside a query, not done.

**Declarative migrations in Rust only (the smallest cut of 10.9).** `MigrationRegistry` runs a declarative migration over a whole batch in one WASM call with a rows frame (`migrateRowsFrame`, which replaces `migrateRowsJson`), and a mutation op through `migratePendingOpJson`; a hand-written migration keeps `up` / `upOp`. `compileDeclarativeMigrations` keeps only `declarative`, and the two TypeScript interpreters (`applyDeclarativeStepsToRow`, `applyDeclarativeStepsToOp`, with `castScalarValue` and `evalSyncGroupTemplates`) are deleted. The module is registered with `setMigrationWasm`: by the browser host when it opens (`OpfsWorkerHost`), and in `packages/runtime` by one line in `createWasmSegmentCodec` (`wasm-codec.ts`), which every server path calls before it touches rows, the Cloudflare Worker's explicit module included (the RFC proposed the default loader; the codec covers both). Internal models (`__sb_*`) never migrate, now a rule of Rust's `migrate_rows` (it was only in the TypeScript registry). The parity tests compare the registry with the WASM export on their fixtures.

**The 2,500-row update (10.1):** not worked on this round.

**Formats and protocol.** `MutationOp::CrdtCheckpoint` gains `sync_groups` (serde default, so older JSON reads). WASM: `migrateRowsJson` replaced by `migrateRowsFrame`. A compaction may write several level-1 segments (the manifest already held a list). No segment, row or index format change.

**Edits in the other session's files:** `packages/runtime/src/commit-pipeline.ts` (checkpoint stamping; the moved row's other ops kept; its full state as a put), `packages/runtime/src/sharding.ts` (evictions passed on), `packages/runtime/src/wasm-codec.ts` (`setMigrationWasm`, one line and an import), `packages/node/src/index.ts` (one line, evictions passed on). `block_cache.rs`, `segment.rs` and `block_transform.rs` are unchanged.

**Numbers** (same hour, against a copy of `f9c8fff`; worker-latency five runs here and three at HEAD, Chrome three runs each, `bench:engine` and `cache-main-thread` one each).

Worst query wait while a job runs (`worker-latency --label rfc0004-seeds-worker-1..5`, ms, range of runs):

| job | this round (5 runs) | HEAD (3 runs) |
| --- | --- | --- |
| flushL0 | 5.4 to 7.7 (median 7.2) | 9.2 to 9.7 (9.2) |
| evict5000Flushed | 5.9 to 7.5 (6.2) | 6.9 to 7.3 (7.2) |
| indexMerge | 1.9 to 2.6 (2.0) | 2.1 to 2.3 (2.3) |
| compaction | 3.1 to 3.8 (3.7) | 3.1 to 3.5 (3.1) |
| hydrate50k | 5.9 to 7.3 (7.1) | 5.6 to 7.9 (7.6) |
| checkpoint | 2.9 to 3.2 | 3.0 to 3.2 |

Under 8 ms for flush and eviction in all five runs (and for every job). Compaction's 0.5 ms more is the extra outputs' footers; still under half the budget.

Chrome (`bench:browser --rows 50000,5000 --runs 3 --label rfc0004-seeds`, medians 50k / 5k; `rfc0004-mem` of 10.9 for reference):

| measurement | this round | HEAD, same hour | rfc0004-mem |
| --- | --- | --- | --- |
| status change (ms) | 37.4 / 33.7 | 41.0 / 35.3 | 38.0 / 37.0 |
| status change, optimistic paint (ms) | 20.6 / 19.3 | 21.5 / 20.7 | 21.6 / 23.4 |
| preloaded switch (ms) | 32.5 / 35.8 | 32.5 / 33.7 | 31.0 / 24.6 |
| cold switch (ms) | 34.7 / 34.8 | 42.8 / 34.4 | 32.7 / 41.7 |
| search keystroke (ms) | 41.1 / 32.5 | 42.4 / 31.5 | 46.8 / 37.1 |
| title edit (ms) | 8.1 / 8.7 | 8.5 / 8.6 | 9.2 / 8.8 |
| 2,500-row update, main-thread script (ms) | 6.0 / 2.0 | 6.0 / 1.7 | 6.1 / 1.9 |
| first screen (ms) | 640 / 584 | 606 / 587 | 671 / 591 |
| OPFS reopen (ms) | 470 / 460 | 460 / 443 | 477 / 460 |
| server-cold switch (ms) | 85.9 / 50.9 | 85.1 / 50.8 | 73.8 / 47.6 |
| worker WebAssembly memory (MB) | 248 / 36.5 | 267 / 37.5 | 261 / 37.4 |

Worker memory at 50k: 19 MB below HEAD the same hour, 102 MB above the target. No other row moved outside the spread of single runs. The phone column at 50k is missing in both trees this hour: the session stops on `no nav item <team>` in the phone's navigation (HEAD's copy too), so it is the harness or this machine, not this round; the 5k phone column ran.

`bench:engine --label rfc0004-seeds-engine` against HEAD the same hour: WASM memory after load 182 / 195 MB, every timing row within 5%. `cache-main-thread --label rfc0004-seeds-cache`: level with HEAD (2,500-row update p95 1.7 / 1.6 ms against 2.6 / 2.3, both well under 4 in Bun). Bundles: WASM 2,805,891 bytes (2,819,586 at HEAD); main chunk of `examples/linear` 1,255.70 kB on both (`migration.ts` importing the binding added nothing).

**Not done:** worker memory under 150 MB (248 MB), the 2,500-row update under 4 ms at 50k (6.0 ms, not worked on), the flush's cold first query after publish (now under 8 ms but the largest remaining wait).

### 10.11 Worker memory under 150 MB, the harness, the update and the flush's first query (RFC 0004 "worker memory, then the harness")

**Worker memory (9): met at 50k, 128 MB (124 to 128 over three runs; HEAD 248 the same hour).** Three changes, measured one at a time in the Bun replay (`memory-phases.ts`, WebAssembly memory at the end, three runs each) and in Chrome (one run each at 50k):

| change | Bun replay, end | peak live bytes | Chrome 50k, WebAssembly | ArrayBuffers |
| --- | --- | --- | --- | --- |
| HEAD | 204 to 207 MB | 166 MB | 245 MB | 0.3 MB |
| memtable rows in the row codec | 196 to 199 | about 121 | not run alone | |
| and the block cache holds row-codec bytes | 159 to 163 | | 198 | |
| and the engine's objects in the JS heap | 90 to 95 | 73 | 127 | 27 |

- *Memtable rows in the row codec (the plan of 10.10).* `MemLayer` keeps each row as `RowBytes` (a `Box<[u8]>` in the row codec, `value.rs`): about 1.2 KB a linear issue against about 2.5 KB decoded. `get` lends the bytes; `row()` decodes. Liveness (`is_deleted`), a scalar field (`scalar_field`, which skips the fields before it) and the sync-group filter (`allows_sync_groups`) read the bytes without decoding. The index executor reads rows through `RowRef` (decoded or encoded) and decodes a row only when it reaches a page. The first team's slice costs 70 to 74 MB live against 94 to 96. `RowBytes::read` validates bytes from a segment as `RowState::decode` does. When the fields or sync groups are out of order or repeated, it re-encodes them, so a `RowBytes` always equals `encode(decode(..))`. Two named property tests in `tests/codec_fuzz.rs` cover this: `row_bytes_read_like_the_decoded_row` and `row_bytes_read_accepts_what_row_state_decode_accepts` (mutated, reordered and repeated fields). The second fails with the canonicalization taken out.
- *The block cache holds row-codec bytes.* `CachedBlock` is `Arc<Vec<BlockRow>>` with `BlockRow = (RowKey, RowBytes, Option<u64>)` instead of decoded rows, so the 32 MiB budget is nearly what it holds (10.9 measured 1.5 to 2.5 times). Unlike the decoded-bytes accounting of 10.10, the cache holds as many rows as before, so no query waits longer for it. Point reads and scans decode the one row they return. The flush's warm phase copies bytes without decoding. One bug was found on the way and fixed before the tree was gated: `block_rows_owned` looked the block up twice. The named test `whole_segment_scans_leave_the_block_cache_to_foreground_reads` caught it (4 hits instead of 2).
- *The engine's objects in the JS heap (a design choice, not one of the planned steps).* The browser host's store of segments, index runs and replay objects (`JsObjectStore`, `crates/syncbase-wasm/src/objects.rs`) is a `js_sys::Map` of `Uint8Array`s. Before, it was a map in the WebAssembly memory, which never shrinks. A deleted segment now goes back to the JS heap; before, it left a hole in the dlmalloc heap. `openStored` keeps the blobs it is given without copying them. `exportObject` and `exportSegment` return copies, and a block read copies the block's range. The cost moves to the worker's ArrayBuffers: 23.1 MB at 50k (3.7 at 5k), against 0.3. The worker total is about 153 MB at 50k against about 251 at HEAD (WebAssembly plus ArrayBuffers plus JS heap). The 150 MB target counts WebAssembly memory only, so this moves about 27 MB from the counted pool to an uncounted one.

**Not done:** (b), the flush's second copy of the postings (`DocChanges` built from the frozen memtable). It raises the ingest's live peak, not the high-water mark that stays after the bootstrap. Changing it touches the index merge's differential paths, which I estimated at a day of work, so it was not started. (c) holding the active and the frozen memtable at once was not changed. (d) fragmentation: dlmalloc on wasm32 keeps one contiguous heap and never returns memory. Growth comes in 5 MB steps from `stepJob` (a flush's and a compaction's segment buffers) and from `liveTakeUpdate` (the block cache filling). Moving the objects out of linear memory is the only change against it here.

**The trade-offs, both sides measured.** Same hour, against a copy of `00e89b1`:
- `bench:engine`, 3 runs: WASM memory after the 50k hydrate is 107.3 MB against 182, and after the batch load 182.5 against 220.9. Load total is 474 / 803 ms against 454 / 801, so the hydrate is 4% slower (428 against 408 ms inside WASM, encoding each row once more). Queries on memtable rows are within 5%, `scanIndex` is 3.7 against 4.5 ms, and the linear search prefix is 99.7 against 91.0 us (+10%; flushed, +9%).
- In Chrome the slice hydration runs after the first screen. It is 8% busier: 260 against 241 ms busy for 16,673 rows, 460 against 407 ms wall, and 241 to 251 against 215 to 219 ms busy at a server-cold switch. The switch itself does not wait for it (68.0 against 71.1 ms).
- Tried and dropped: taking each row's bytes from the hydrate's frame instead of encoding it again. With full validation (`RowBytes::read`) the hydrate was slower (449 against 428 ms). With a canonical-order check during the decode it was no faster (445 ms against 417 at HEAD that hour). Both were reverted.
- Server path (`write-cost.ts` 30k, 3 runs each): load 5.81 to 5.92 s against 5.79 to 5.86, WASM 99 to 100 MB against 116, RSS 768 to 845 MB against 837 to 849, consolidation p50 13 ms in both. `bench:search` at 100k: build peak RSS 1.15 against 1.34 GiB, every query within 4% cold and warm (common_term warm 27.2 against 26.3 ms).

**Query wait during jobs (10.3).** `worker-latency`, worst query delay over 13 runs here (the five gate runs `rfc0004-enc-worker-1..5` and eight more) and 11 at HEAD, same hour:

| job | this round, median (range), runs over 8 ms | HEAD |
| --- | --- | --- |
| flushL0 | 7.5 (5.5 to 8.3), 3 of 13 | 7.55 (5.4 to 7.9), 0 of 11 |
| evict5000Flushed | 6.2 (5.9 to 8.7), 4 of 13 | 6.4 (6.1 to 6.7), 0 of 11 |
| hydrate50k | 6.0 (5.6 to 9.6), 3 of 13 | 7.8 (5.8 to 9.5), 5 of 11 |
| indexMerge, compaction, checkpoint (gate runs) | 2.2 to 2.6, 3.2 to 3.6, 2.8 to 3.1 | 2.3 to 4.1, 3.0 to 3.6, 2.9 to 3.0 |

The medians do not move, but the eviction's tail does. A `DIAG` trace of each slow eviction query shows it waiting behind the eviction's publish step (4.2 ms in WebAssembly, the same at HEAD) and then a `liveTakeUpdate` of 3.4 ms (0.9 or 3.1 at HEAD). Natively the publish step is 3.0 against 1.5 ms. 2.0 of those ms are collecting each evicted row's touched-field set into the affected rows (0.35 at HEAD with the same 55,000 field names), which looks like allocator state after a scan that decodes every row. The point reads are 0.3 ms in both. Tried and dropped: reading the evicted rows' deletion from the header instead of decoding them, which gave no gain (0.32 against 0.30 ms for 5,000 keys). The eviction's query wait in five runs is therefore not met here (8.68 ms in gate run 4), though it was under 8 ms in 10.10.

**The harness (bench:browser): done.**
- A session that stops before its last step now fails the run: exit 1, a row "sessions stopped before the last step" in the table and the reason under it (`run.ts`, `report.ts`). A forced stop, a temporary edit that was reverted, gave exit 1 and the failing row. HEAD's copy, run the same hour, stopped its 5k phone session on `no nav item Issues` and still exited 0.
- The phone's "no nav item": at almost every team switch on the phone, the navigation sheet is still closing (26 to 57 ms at 5k). At 50k slow frames widen that window, so the harness found the closing sheet's items, did not open the sheet again and clicked items that were gone. `navClick` on the phone now waits for a closing sheet to leave, waits for the toggle and uses an open, settled sheet only. The 50k phone column ran in this tree's three-run gate, where it had been missing in 10.10.

**The 2,500-row update under 4 ms (10.1):** not worked on. It is 6.0 ms at 50k (HEAD 6.1), 2.1 at 5k.

**The flush's first query after publish:** not worked on. The flush's worst wait is 7.5 ms median here, with 3 of 13 runs over 8 ms, so whether warming it gives 1 ms of margin is still unmeasured.

**A sync seed found by the gate, also on HEAD: open.** `host-live.test.ts` failed once in 20 runs, on randomized seed 1373118761: "quiesced mount comments-page:d shows the cached value". The mount's last value is `{"rows":[]}` while a fresh read gives `c0`. Its values went `error: [object Promise]` then `{"rows":[]}`: a paged comment query suspended once and never received the slice's row. The seed fails the same way on HEAD with HEAD's bundle, so it is not caused by this round. Not fixed.

**Formats and protocol.** No segment, row, index or manifest format change: segment bytes are the same, and `RowBytes` is the row codec rows already had (`ROW_ENCODING_VERSION` 5). The in-memory form of a memtable row and of a cached block changed (`MemLayer.rows`, `CachedBlock`). The WASM API is unchanged (`.d.ts` identical); the glue imports `Map` and `Uint8Array` helpers (about 36 lines). WASM is 2,817,376 bytes (2,805,891 at HEAD).

**Edits in the other session's files:** `crates/syncbase-core/src/segment.rs`: `BlockRow`, `read_block_bytes`, `decode_data_block_bytes`, `read_and_cache`, a single cache lookup in `block_rows_owned`, decoding in `get_with_doc_id` and `scan_range`. `block_cache.rs`: the `CachedBlock` type and its doc comment. `engine_jobs.rs`: the checkpoint capture writes the row's bytes, the flush and evict warm paths copy bytes, and flush and evict decode where they need rows. `block_transform.rs`, compaction and GC logic, and `packages/node` are unchanged.

**Numbers** (same hour against a copy of `00e89b1`; Chrome three runs each and one phone run, `bench:browser --rows 50000,5000 --runs 3 --label rfc0004-enc`, medians 50k / 5k):

| measurement | this round | HEAD, same hour | rfc0004-seeds |
| --- | --- | --- | --- |
| status change (ms) | 39.1 / 35.4 | 44.5 / 33.4 | 37.4 / 33.7 |
| status change, optimistic paint (ms) | 21.0 / 19.1 | 20.9 / 18.2 | 20.6 / 19.3 |
| preloaded switch (ms) | 23.7 / 33.9 | 33.3 / 24.8 | 32.5 / 35.8 |
| cold switch (ms) | 45.1 / 33.8 | 42.8 / 37.7 | 34.7 / 34.8 |
| search keystroke (ms) | 41.0 / 32.7 | 41.6 / 34.0 | 41.1 / 32.5 |
| title edit (ms) | 8.8 / 8.8 | 9.1 / 8.1 | 8.1 / 8.7 |
| 2,500-row update, main-thread script (ms) | 6.0 / 2.1 | 6.1 / 1.7 | 6.0 / 2.0 |
| server batch while scrolling, longest task (ms) | 5.8 / 6.4 | 6.5 / 5.9 | 6.6 / 6.7 |
| first screen (ms) | 713 / 623 | 614 / 596 | 640 / 584 |
| OPFS reopen (ms) | 448 / 462 | 467 / 454 | 470 / 460 |
| server-cold switch (ms) | 68.0 / 50.6 | 71.1 / 49.6 | 85.9 / 50.9 |
| worker WebAssembly memory (MB) | 128 / 23.7 | 248 / 36.3 | 248 / 36.5 |
| worker ArrayBuffers (MB) | 23.1 / 3.7 | 0.3 / 0.3 | 0.3 / 0.3 |
| sessions stopped | 0 / 0, phone 0 / 0 | phone 5k stopped (exit 0) | phone 50k missing |

- First screen at 50k: the runs are 562, 713 and 714 ms against 558, 614 and 677. The difference is on the page, before the worker starts. In the two slow runs DOMContentLoaded fires at 239 and 241 ms against 73. From DOMContentLoaded to the paint takes 489 / 474 / 473 ms against 486 / 456 / 471 (the median is 3 ms more); at 5k it takes 482 against 465 ms.
- Cold switch at 50k: 31.7 to 45.2 against 34.0 to 44.9, overlapping ranges.
- Every other row is within the spread of HEAD's runs. Phone 50k: 2,500-row update 25.0 against 24.6, WebAssembly 123 against 248.
- `cache-main-thread` is level with HEAD (2,500-row update p95 2.1 / 1.5 against 2.5 / 1.5 ms).

**Not done:** (b), (c) and (d) beyond the objects; the eviction's query wait in five runs (8.68 ms once); the 2,500-row update under 4 ms; warming the flush's first post-publish query; seed 1373118761.

### 10.12 The comments-page seed, the eviction's query wait, encoded rows on writes, the 2,500-row update (RFC 0004 "stale comments page seed, eviction query wait, 2,500-row update")

**Seed 1373118761 (`host-live`): fixed, a product bug.** A paged comment query showed `{"rows":[]}` for good while its result named `c0` and the tab held the row. The tab's cache had released `c0` (the LRU bound), and the host took an update naming `c0` with its row before it processed that release. `LiveHostClient` drops a row of a key it is releasing (the host is about to forget it), so the result arrived without its row, and `HostCache.items` left `c0` out (a server answer's row deleted since is left out the same way). When the host processed the release it re-ran the subscription and sent the row again, as designed. The result did not change, though, so no result came with it, and nothing told the entry that its items were incomplete. The view kept the list without `c0`. Fix (`cache.ts`): `items` records each id it leaves out for lack of a row (`LiveEntry.awaiting`, `HostCache._awaitingRows`); a row arriving for such an id drops the entry's item array and bumps its version. Tests: `cache.test.ts` "a row dropped while its release was in flight shows once the host sends it again" (holds the release message back until the update is taken; fails without the fix), and the seed in `sliceRegressions`. The view still shows the list without the row for the one update between the result and the re-sent row. That gap is the release protocol of 10.7, not changed here.

**Fresh seeds.** 80 fresh randomized sync seeds after the fix: 78 passed, and two failed, both also on HEAD:
- *680234232: the harness, fixed.* The `handover` action holds partial fetches to stage a slow `/sync/partial`. A rebootstrap that was due re-fetched the slices tabs hold through the same gate, on the host's sync chain, and the step then waited for `host.settled()`, which waits for that chain. The test hung (100% CPU in Bun with no timer pending). `SyncWorld.hostSettled` now waits a bounded number of turns while fetches are held, and the action's two intermediate checks are skipped while a rebootstrap holds the tabs' updates (`replacing`). It is pinned as "(harness) ..." in `sliceRegressions`.
- *1050463646: fixed later.* An offline store's comment count went 1, 0, 1 across `hostKill`. The new host reopened the replica from OPFS without the unflushed `c3` (the browser engine runs unlogged). Two stores resubscribed with `shown: true` before the third one, the online one, asked to connect. So `wantsOnline()` was false, the views were not held for a catch-up (6.8: "while online"), and they ran on the restored replica. The catch-up that followed brought `c3` back. Holding shown views until a catch-up whenever the replica was synced before would fix this case. It would also leave an all-offline host's views on the old host's results until some tab connects. *Decided later:* shown views wait for the catch-up, also offline (6.8, "What a view keeps").
- *292777113: open, found by the last 20-run gate, also on HEAD.* A comment page (limit 2) of a loaded slice, which the oracle still expects to show `[c4, c0]` (held), names `c0` after a local pending delete made the host drop the row. The fresh query gives `[c4]`. The oracle's `mayLackRow` answers false for a loaded slice. Whether the oracle should allow a deleted row there, or the host should keep it while the view is held, was not worked out.

The whole file ran 20 times three times: 20 of 20 right after the fix, 20 of 20 on an intermediate tree, and 19 of 20 in the final gate (292777113 above).

**The eviction's worst query wait (10.3): under 8 ms in five consecutive runs.** The publish step spent its time on field names that nothing reads. Every `AffectedRow` carried `changed_fields`, built as a `BTreeSet<String>` per row (an eviction touches every field of 5,000 rows, plus `__deleted`). No reader exists: the live table re-checks rows by key (`LiveTable::observe`), the WASM callers read keys and `deleted`, and no TypeScript code reads `changedFields`. The engine now tracks touched rows as a `BTreeSet<RowKey>` (`apply_server_batch`, hydration, local writes, overlay rebases, `purge`, the eviction job), and `AffectedRow` is `{ key, deleted }`. The tried-but-not-taken ideas of 10.11 (collect the sets in the budgeted phases, skip them with `touch_all`) became unnecessary. Natively (`examples/job_steps`, 50k rows, 3 runs) the publish step went from 3.7 ms (3.68 to 3.84) to 1.0 ms (0.94 to 1.13): the affected rows from 3.0 to about 0.4 ms, the probe 0.4 ms, the observe 0.15 ms. In WASM, `bench:engine`'s `evictRows 5,000` of loaded rows went from 76 to 64.7 ms (three runs each, same hour). Worker-latency is in the numbers below.

**Encoded rows on writes (item 3): partly won back.**
- The touched-field sets were also built for every hydrated and batched row: one `String` clone per field per row. Without them (`bench:engine`, three runs each, HEAD the same hour), the hydrate load is 463 against 485 ms, the batch load 764 against 819 ms, and the 50k hydrate job in `worker-latency` 967 to 985 against 1,010 to 1,026 ms. Before `75102ff` (10.11) they were 461 and 954 ms, so the hydrate load is about back.
- The flush wrote each frozen row into the segment by encoding the row it had just decoded from the memtable's `RowBytes`. `SegmentWriter::push_bytes` now takes the row's bytes as they are; the row is still decoded for the index's `DocChanges`. A debug assertion checks the bytes equal `RowBytes::encode(row)`. The segment bytes are unchanged. Natively the 50k flush is 453 to 460 ms against 474 to 491. In WASM `flushL0` is unchanged: 459 / 476 against 460 / 479 (430 before `75102ff`). The gain did not show there, and the flush's encoded-row cost is not won back.
- Not retried: taking a hydrated row's bytes from the rows frame. 10.11 measured it with full validation (slower) and with a canonical-order check during the decode (no faster). Nothing differs in this round's approach that would change that result, so it was left alone.
- Tried and reverted: a point read of a memtable row that skips the segments (`get_confirmed_row`), on the reasoning that a memtable row contains its flushed state (`flushed_bases`). `PROPTEST_CASES=1500` found a counterexample in `state_machine.rs` (`engine_matches_oracle_and_differential_engine`): two puts of row `c` from partitions 2 then 1, then a reload. Merging the flushed state into the memtable row changes its `partition` (`p1` against `p2`), so the invariant does not hold for the partition. Reads still merge the segments.

**The 2,500-row update under 4 ms (10.1): not met.** What the samples show (`rfc0004-enc.json`, 50k desktop, 10 samples per run): the p95, the largest of 10, is always the first update after the harness scrolled through the 2,500 rows (6.1, 5.9 and 6.0 ms). The other nine are 3.4 to 4.7 ms. The number of parts does not explain it. The first sample came in the fewest parts (6), and the per-sample time does not follow the part count (6 parts: 3.7 to 6.1 ms; 10 parts: 4.0 to 4.4 ms). Parts grow from 6 to 16 within a run as the memtable grows between flushes. The first update is the only one that marks the rows the scroll decoded as stale. A Bun replay of the same session (the 2,500 rows read once, a lifecycle watcher on each, then 8 updates) shows it: 5 to 6 ms for the first, 1.3 to 1.9 for the rest. Within the first update, the first part runs that stale-marking path at about 1.9 µs a row and the second part at about 0.55: cold code on its first run, not work that repeats. Changes made (`row-codec.ts`, `host.ts`, `cache.ts`):
- One `Reader` and `DataView` per update frame instead of one per `keyAt` / `deletedAt` / `rowAt` call.
- An update's rows are walked directly, not through a second `Map` of 2,500 entries, unless writes settled or rows were removed.
- The held-row bookkeeping maps are only touched when they are not empty.
- `rowDeleted` takes the view key the update already built.

`cache-main-thread` 2,500-row update at 50k: p50 / p95 1.09 / 1.21 ms against HEAD's 1.29 / 1.41 the same hour. At 5k: 1.15 / 1.40 against 1.40 / 2.24. In Chrome, the 50k p95 is 5.5 ms (4.9 to 5.9 over three runs) against 6.5 (6.4 to 7.9) for HEAD the same hour. Most of the gain is on the first sample: the other nine have a median of 3.8 against 3.9. The phone at 50k is 22.9 against 24.8, and 5k is 1.4 against 1.7. The parts are unchanged: 6 to 12 per update in both trees. Getting the first update under 4 ms needs the stale marking gone from the update, for example an instance that checks its held row's identity when read. That puts a lookup on every field read, so it is a design change, not tried here.

**The flush's first query after publish (10.10): not done.** Warming the new index run's lists means decoding, after the publish, the lists that the old runs had in the list cache (`ListCache`, keyed by file and `ListReq`) from the new file. That needs the executor's block and list loading (`IndexExec::read_postings`, `blocks_of`) outside a query. It was not started in this round. The flush's worst wait in the five gate runs is 4.6 to 8.1 ms: one run over 8, and no 1 ms margin. HEAD the same hour: 4.75 to 8.07.

**Formats and protocol.** `AffectedRow` loses `changed_fields`, the only format change: the JSON of affected rows from `applyLocal`, `applyServerBatch`, `hydrateRows`, `evictRows`, `takeJobAffected` and the FFI is `{ key, deleted }`, and the TypeScript `AffectedRow` type loses `changedFields`. No segment, row, index or manifest format changes: `push_bytes` writes the same bytes. The WASM API (`.d.ts`) is unchanged. WASM is 2,799,507 bytes (2,817,376 at HEAD).

**Edits in the other session's files:** `crates/syncbase-core/src/segment.rs`: `SegmentWriter::push` split into `push` and `push_bytes` over a private `push_row`, and nothing else. `engine_jobs.rs`: the flush's rows phase calls `push_bytes`, and the eviction job's touched set is a key set (`touch_all` deleted). `block_cache.rs`, `block_transform.rs`, compaction and GC logic, `packages/runtime` and `packages/node` are unchanged.

**Numbers** (same hour, against a copy of `75102ff`).

Worst query wait while a job runs (`worker-latency`, ms). The five quiet gate runs are `rfc0004-evict-worker-1..5`. Five more runs of the final tree overlapped a short seed trace of mine. HEAD had three quiet runs and five others.

| job | this round, 5 gate runs | this round, 10 runs: over 8 ms (range) | HEAD, 3 quiet runs | HEAD, 8 runs: over 8 ms (range) |
| --- | --- | --- | --- | --- |
| evict5000Flushed | 5.40, 5.15, 7.90, 5.46, 5.39 | 0 of 10 (5.15 to 7.90) | 5.99, 6.25, 6.59 | 2 of 8 (5.99 to 8.42) |
| flushL0 | 4.57, 8.09, 6.46, 5.85, 6.46 | 2 of 10 (4.57 to 8.13) | 7.97, 4.75, 7.83 | 2 of 8 (4.75 to 8.07) |
| hydrate50k | 10.67, 6.09, 9.51, 6.08, 5.84 | 4 of 10 (5.84 to 10.67) | 9.32, 9.67, 6.15 | 2 of 8 (5.61 to 9.67) |
| indexMerge, compaction, checkpoint | 3.7 to 4.2, 3.3 to 3.7, 2.9 to 3.2 | | 2.1 to 3.3, 3.2 to 3.4, 2.9 to 3.3 | |

The eviction is under 8 ms in five consecutive runs (all 10). Flush and hydration still cross 8 ms in both trees. In both trees, the slow hydration queries (`DIAG`) come 400 to 500 ms into the job: 397 to 496 ms here, 401 to 459 at HEAD. So this round's change did not cause them; what they wait behind was not traced. Job wall times: hydrate50k 967 to 985 ms against 1,010 to 1,026 for HEAD (954 before `75102ff`); flushL0 601 to 605 against 602 to 607. Index merge reads 3.7 to 4.2 here against 2.1 to 3.3 at HEAD, but an earlier HEAD run gave 4.45, so it is within the spread.

`bench:engine --runs 3 --label rfc0004-evict-engine` against HEAD the same hour (`--runs 3`): load 463 / 764 ms against 485 / 819 (inside WASM 422 / 718 against 439 / 769); `evictRows 5,000` of loaded rows 64.7 / 69.4 against 76 / 82; flushed `evictRows` 171.8 / 176.2 against 178.5 / 181.9; `flushL0` 459 / 476 against 460 / 479, unchanged in WASM; every query row within 5%; WASM memory after load 105.9 / 180 MB against 107.3 / 182.5.

`cache-main-thread --label rfc0004-evict-cache`, 2,500-row update p50 / p95: 1.09 / 1.21 ms at 50k against 1.29 / 1.41; 1.15 / 1.40 at 5k against 1.40 / 2.24. Every other row is level.

Chrome (`bench:browser --rows 50000,5000 --runs 3 --label rfc0004-evict`, exit 0; HEAD the same hour with `--root`), medians 50k / 5k, phone 50k / 5k in brackets:

| measurement | this round | HEAD, same hour | rfc0004-enc |
| --- | --- | --- | --- |
| status change (ms) | 37.5 / 37.3 [58.6 / 57.5] | 38.9 / 31.5 [56.3 / 57.5] | 39.1 / 35.4 |
| status change, optimistic paint (ms) | 15.1 / 22.9 [39.1 / 39.8] | 21.7 / 15.6 [40.8 / 39.9] | 21.0 / 19.1 |
| preloaded switch (ms) | 28.3 / 29.2 [32.4 / 32.5] | 28.7 / 27.5 [37.0 / 32.0] | 23.7 / 33.9 |
| cold switch (ms) | 41.6 / 41.3 [48.9 / 36.8] | 42.9 / 34.9 [46.4 / 37.9] | 45.1 / 33.8 |
| search keystroke (ms) | 47.7 / 39.0 [33.8 / 34.3] | 45.2 / 33.3 [38.0 / 41.1] | 41.0 / 32.7 |
| title edit (ms) | 8.8 / 8.3 | 9.0 / 8.5 | 8.8 / 8.8 |
| title edit, Event Timing entries over 16 ms | 0 (0 to 4) / 0 (0 to 4) | 0 / 0 | 0 / 0 (0 to 4) |
| 2,500-row update, main-thread script (ms) | 5.5 / 1.4 [22.9 / 4.6] | 6.5 / 1.7 [24.8 / 7.9] | 6.0 / 2.1 |
| 50-row update, script (ms) | 0.6 / 0.6 | 0.9 / 0.6 | 0.7 / 0.6 |
| server batch while scrolling, longest task (ms) | 6.2 / 6.4 | 5.7 / 6.6 | 5.8 / 6.4 |
| first screen (ms) | 701 / 618 [841 / 765] | 695 / 609 [760 / 731] | 713 / 623 |
| OPFS reopen (ms) | 471 / 453 | 458 / 455 | 448 / 462 |
| server-cold switch (ms) | 67.6 / 52.6 | 67.6 / 50.6 | 68.0 / 50.6 |
| worker WebAssembly memory (MB) | 122 / 23.9 | 123 / 23.9 | 128 / 23.7 |
| slice hydration at first load, worker busy (ms, run 1) | 252 | 256 | 260 |

Against `rfc0004-enc`, the rows that moved beyond the 5 to 15 ms spread of single runs are the 2,500-row update (6.0 to 5.5 ms at 50k, 2.1 to 1.4 at 5k, phone 7.4 to 4.6 at 5k) and the optimistic paint at 50k (21.0 to 15.1). This round does not touch the click path, and HEAD the same hour shows the same row at 15.6 at 5k, so the optimistic-paint move is run spread. The title edit's Event Timing row had 4 entries in one of three runs at each size; HEAD had none this hour, and `rfc0004-enc` had 4 at 5k. This is the flaky signal of 10.8 (missed presentations of headless Chrome); the key-to-paint p95 is 8.8 / 8.3 ms. Everything else is within the spread: flicker 0, hand-over changes 0, no slice fetches or memory growth over the cold switches, no stopped session, the phone columns present at both sizes, and worker WebAssembly memory 122 MB at 50k.

**Not done:** the 2,500-row update under 4 ms at 50k (the first update after a scroll; design change above); warming the flush's first query after publish; the flush's encoded-row cost (459 against 430 ms in WASM); seeds 1050463646 (decision above) and 292777113 (open).

### 10.13 The held comment page, query-wait tails, the 2,500-row update, the flush's encoded rows (RFC 0004 "tails and the 2,500-row update")

**Seed 292777113 (`host-live`): fixed in the oracle.** After a host kill or a leader change while offline (`caughtUp` false), the new host keeps the view as answered (6.8) and shows its rows through the held-row re-check. A pending local delete of `c0` removes that row, so the page goes from `[c4, c0]` to `[c4]`. The fresh query is also `[c4]`, so nothing changes at go-local. The screen follows the rule of 6.8: a row a pending write removes leaves the screen as it would on a server answer. The oracle was wrong. For a loaded slice, `mayLackRow` answered false. It now answers `!caughtUp && expectedHeldRow(...) === undefined` (the held row is gone), with a doc comment. The seed is pinned as "(oracle) ..." in `sliceRegressions`. It fails on HEAD and passes now. Then 80 fresh randomized sync seeds passed, and the file passed 20 runs in a row. One earlier file run found **1473188542** (`comments-count:c` 1, 0, 1 at a `hostKill`). It fails on HEAD too and is the same class as 1050463646 (10.12): `subscribeLive` decides `catchUp = shown && !caughtUp && wantsOnline()` before the online tab rebinds, and an unflushed comment is lost at the kill. Both seeds are left for the owner's decision and not pinned.

**Query wait under 8 ms (10.3): flush and eviction met in five of five runs; hydration not.** Every job-run query is traced under `DIAG=1` in `worker-latency`, with a ring buffer of engine calls, job phases and message arrivals in the worker. The slow queries print their trace after the job window.
- *Index merge, 2.1 to 3.3 ms rising to 3.7 to 4.2 (10.12): phase alignment, not a cost.* Step lengths are the same in both trees: the first merge step is 3.9 to 4.0 ms and the later ones are 3.0 to 3.2. The worst wait is a query that lands at the start of the first step, plus its own 0.4 ms update. Delaying the job start by 1, 2 or 3 ms moves either tree anywhere between about 2.1 and 4.4 ms.
- *Hydration tails: bounded at about 6 ms, the rare 8 to 12 ms not explained.* The repeatable worst wait is three parts. First, the rest of an ingest step (1.1 to 1.4 ms). Then a priority-1 flush step (3.0 ms, from the memtable over its limit). Then the query's own update (0.75 to 1.7 ms). That totals 5.5 to 6.2 ms. The rare 8 to 12 ms cases contain 4.6 to 6.7 ms windows in which the worker receives no message and makes no engine call. Garbage collection pauses are at most 1.45 ms (`BUN_JSC_logGC`). A microbenchmark showed Bun delivers parent messages between `MessageChannel` yields (p95 3 ms), so the queue does not hold them. The cause is unproven, possibly the OS. One change was tried and reverted: a macrotask yield in `HostQueue.drain`. With the yield after each step, hydration took 12% longer (1,084 to 1,128 against 955 to 970 ms) with no tail gain. With the yield before each step, the timing was restored, but there was still no gain.
- *Eviction: the query goes before the step's update.* The slow query waited for the publish step (3.45 ms), then the live update of the eviction's held-row backlog (`liveTakeUpdate`, 3.3 ms), then its own update. The job's `scheduleStep` callback now calls `scheduleLiveFlush(true)`. That update starts after a macrotask, so a query that arrived during the step is read and answered first (`shared-syncbase-host.ts`).
- *Flush: the lists of the queries tabs run are decoded before the publish.* The first query after a 50k flush published spent 6.3 to 7.4 ms in `liveTakeUpdate`, all of it list decoding. The bench's teams all have priority 0, so the ordered walk on `__ord:priority` decodes about 40,000 postings from the new file. At the first flush, no older cached lists exist to copy forward. The flush job has a new phase, `flush.lists`, between `flush.warm` and `flush.publish`. The file phase keeps the new index file's footer (`ReadCaches::keep_index_footer`). The lists phase plans each query against the new file alone (`ListWarm::plan`: `IndexExecution::query` with an empty tail, its list requests plus the ordered or compound walk's range, cached lists skipped). It then decodes one block per budget unit into the list cache (`ListWarm::step`, `keep_list`). The queries are the held subscriptions plus up to 16 released lately (`LiveTable::recent_specs`), excluding `Get` and `Aggregate`. The live table passes them in at `flush.seal` (`warm_job_specs`). The list cache budget (8 MB) is unchanged. Test: `tests/flush_list_warm.rs`. After a stepped flush with held (or recently released) sorted and compound queries, each query's first run reads fewer index blocks than on an engine flushed with no tab, and returns the same rows. Both tests fail with the warm switched off (6 blocks read against 6 cold). The `__doc` blocks that resolve the 20 result documents are still read on the first query. Seeding the job's document ids into the doc-row cache did not remove them, and the attempt was reverted. The longest `flush.lists` step is 2.9 to 3.1 ms. The flush job's wall time is unchanged (600 to 610 ms).

Worst query wait (`worker-latency`, ms), five gate runs `rfc0004-tail-worker-1..5`, with HEAD alternating in the same hour:

| job | this round | HEAD, same hour | over 8 ms (this / HEAD) |
| --- | --- | --- | --- |
| flushL0 | 3.91, 3.72, 4.01, 3.82, 3.89 | 7.72, 7.89, 6.60, 7.74, 7.94 | 0 / 0 of 5 (0 / 0 of 6 in an earlier A/B) |
| evict5000Flushed | 3.55, 4.65, 3.35, 3.19, 2.91 | 5.21, 5.22, 5.50, 5.72, 7.63 | 0 / 0 |
| hydrate50k | 6.94, 5.75, 5.92, 5.35, 6.81 | 6.19, 5.53, 5.88, 5.89, 5.91 | 0 / 0 (HEAD 9.69 in an earlier A/B) |
| indexMerge | 4.31, 4.33, 3.73, 3.75, 3.79 | 4.11, 4.16, 3.90, 4.06, 3.74 | |
| compaction | 3.89, 3.63, 3.06, 3.57, 3.57 | 3.24, 3.84, 3.16, 3.57, 3.56 | |
| checkpoint | 3.20, 3.20, 2.98, 2.86, 2.84 | 3.06, 2.99, 2.95, 2.94, 2.93 | |

The cold read right after the flush's publish has a median max of 2.19 ms (HEAD 2.88). Hydration's job wall time is 1,021 ms against 993 at HEAD (median of five). That is the cost of the macrotask before each step's update. Every query row of the table is within 5% of HEAD. The single exception is the max of `memtable.linearGroupPage100of500`, 0.87 against 1.71 ms, which is run spread.

**The 2,500-row update (10.1): under 4 ms at 50k in Chrome, 3.5 ms (3.1 to 3.7).** The per-row stale marking is gone from the update. An instance now checks, when read, whether the row it decoded is still the one the tab holds.
- `HostCache` implements `RowSource` (`model.ts`). It bumps a generation for every update that carries rows. `_ensureHydrated` runs `check` when the instance's generation differs, and compares the held reference recorded at decode (`RowSlot.held`, `host.ts` `heldRef`) with the current one.
- The update visits only instances that are read right now. Each field and version signal counts its watchers (`_sig` with shared `onWatched` / `onUnwatched` hooks), and CRDT controllers count as readers. Writes, deletes and a deleted row's hydration also call `watch`, so those instances are visited too. Rows that arrive deleted are in `LiveUpdateEvent.deleted`, and `markDeleted` runs per row only when marks exist.
- `store.ts` `_saveNewModel` adopts the instance the store created (`HostCache.adopt`).
- **What the watched set is bounded by.** It holds an instance of the tab's pools only while one of these holds: an observer reads one of its fields or its version; it has a CRDT controller; it has an unsaved edit or create; or it shows deleted while a list observes its lifecycle (so the update that brings the row back shows it at once). The model keeps the set in step at every change of these (`_syncWatch`, from shared observer hooks on the field, version and lifecycle signals). It reads the observer counts directly, so a disposed CRDT controller or a stopped view leaves no count behind. An instance that leaves its pool is detached (`HostCache.release`): a removal, the LRU bound, an overlay's view going away, the store's dehydration, or disposal. So the set is never larger than the instances mounted views read, plus edited ones, and an update visits only those. A deleted-looking instance that nothing observes is not kept or visited; when it is read, it checks its held row (`check`) and shows the row if it came back. The first version of this change watched every deleted-looking instance and never let one go. A coordinator probe found it: the set grew by the rows that left a mounted list each round, 60 after six rounds, and stayed at 60 after the view stopped. Test: `cache.test.ts` "the cache watches only instances something reads now: none after rows leave a list and its view unmounts; a row back after a deleted look shows again". It counts through `HostCache.watchedCount` and fails with the first version's rule (3 watched after the unmount).
- After the fix, `rfc0004-tail` (bench:browser) and `rfc0004-tail-cache` were run again; they are the files in `results`. In Chrome:
  - 2,500-row update: 3.4 ms (3.1 to 3.9) at 50k, 0.9 at 5k, phone 14.6 / 4.1.
  - 50-row update script: 0.6 / 0.6 ms, phone 1.8 / 1.2 (target 2).
  - Page JS heap: 28.5 / 16.4 MB against 28.3 / 16.4 before the fix.
  - Worker WebAssembly memory: 112 MB.
  - Flicker and hand-over changes: 0.
  - Moved within the spread of the table below: search keystroke at 50k 50.1 ms (42.2 before the fix, 45.0 at HEAD), preloaded switch 34.3 / 30.3. Neither path changed in the fix.
  - `cache-main-thread`: 2,500-row update p95 1.13 to 1.19 / 1.16 to 1.32 ms, main-thread heap after the runs 9.7 / 10.6 MB (the same as before the fix).

Test: `cache.test.ts` "an update visits only instances read now: one watched by its lifecycle decodes its change when read, one the store created too". It fails on HEAD at the not-visited assertion, and it fails without `adopt`.

Field-read cost, Bun replay of the bench session (2,500 rows read once, a lifecycle watcher on each, 8 updates):

| | HEAD | now |
| --- | --- | --- |
| first update | 3.0 to 4.3 ms | 1.3 to 1.7 ms |
| first update after a scroll | about 2.2 ms | 1.0 to 1.45 ms |
| hot field read | 18.6 to 20 ns | 18.2 to 19.8 ns |
| first read of 2,500 rows after an update | 7.0 to 8.6 ms | 6.6 to 7.9 ms |

`cache-main-thread` (`rfc0004-tail-cache`, medians of 3 runs, HEAD the same hour), p50 / p95:
- 2,500-row update at 50k: 0.96 / 1.16 ms against 1.09 / 1.23.
- 2,500-row update at 5k: 1.01 / 1.22 ms against 1.16 / 1.80.
- 50-row update of a rendered field (title): 0.19 / 0.48 ms at 5k against 0.17 / 0.29, and 0.18 / 0.27 at 50k against 0.16 / 0.23. About 20 µs per 50 rows is the read-time check.
- Bootstrap complete at 50k: 961 ms against 1,053.
- Every other row is level.

**The flush's encoded-row cost (10.11): measured, not won back.** A WASM phase split of the 50k `flushL0` (`startJob` / `stepJob` per phase, same hour) shows where the gap is. The commit before `75102ff` takes 376 to 388 ms in total and 280 to 292 ms in the rows phase. HEAD takes 409 to 414 ms in total and 313 to 316 ms in the rows phase. The file phase is the same, 90 to 96 ms. A second full decode per row adds 31 ms to the rows phase (343 to 351 ms). So the whole gap is decoding the memtable's `RowBytes` into a `RowState` for `DocChanges`. Two ways to avoid it were tried, and both were reverted:
- Decoding only the index's fields (`decode_fields`). The bench's rows have 8 fields, 7 of them indexed, so this saved nothing: 316 ms.
- Building the index entries from the bytes. Per-field `scalar_field` took 345 ms, because each lookup rescans the row. One pass to find the field offsets, then decoding only the requested values, took 329 to 337 ms, because each value is still allocated and the compound index decodes its fields again.

What costs is allocating the indexed values, which a `RowBytes` memtable implies. Keeping decoded rows for the flush would cost the memory 10.11 saved. `bench:engine` `flushL0` is 450 / 472 ms against HEAD's 454 / 473, unchanged.

**Chrome** (`bench:browser --rows 50000,5000 --runs 3 --label rfc0004-tail`, exit 0; HEAD the same hour with `--root`). Medians are 50k / 5k, with phone 50k / 5k in brackets.

| measurement | this round | HEAD, same hour | rfc0004-evict |
| --- | --- | --- | --- |
| status change (ms) | 37.3 / 38.3 [56.9 / 53.0] | 34.0 / 38.2 [56.0 / 52.9] | 37.5 / 37.3 |
| status change, optimistic paint (ms) | 19.0 / 19.9 [38.8 / 42.8] | 21.0 / 20.9 [40.1 / 37.1] | 15.1 / 22.9 |
| preloaded switch (ms) | 22.2 / 36.1 [32.9 / 30.0] | 30.7 / 29.3 [36.4 / 30.2] | 28.3 / 29.2 |
| cold switch (ms) | 40.9 / 42.1 [50.3 / 39.6] | 36.0 / 41.9 [47.6 / 39.6] | 41.6 / 41.3 |
| search keystroke (ms) | 42.2 / 35.8 [35.8 / 34.2] | 45.0 / 32.2 [42.4 / 34.8] | 47.7 / 39.0 |
| title edit (ms) | 9.4 / 8.4 | 9.9 / 8.6 | 8.8 / 8.3 |
| title edit, Event Timing entries over 16 ms | 4 (0 to 4) / 0 | 0 (0 to 4) / 0 | 0 (0 to 4) / 0 (0 to 4) |
| 2,500-row update, main-thread script (ms) | **3.5 / 0.9 [13.2 / 4.6]** | 5.2 / 1.4 [20.9 / 4.8] | 5.5 / 1.4 [22.9 / 4.6] |
| 50-row update, script (ms) | 0.6 / 0.6 | 0.6 / 0.7 | 0.6 / 0.6 |
| server batch while scrolling, longest task (ms) | 5.9 / 6.2 | 6.6 / 6.6 | 6.2 / 6.4 |
| first screen (ms) | 687 / 607 [797 / 746] | 686 / 593 [772 / 738] | 701 / 618 |
| OPFS reopen (ms) | 470 / 455 | 466 / 452 | 471 / 453 |
| server-cold switch (ms) | 64.3 / 53.0 | 82.9 / 50.4 | 67.6 / 52.6 |
| page JS heap, list mounted (MB) | 28.3 / 16.4 | 25.9 / 15.6 | |
| worker WebAssembly memory (MB) | 115 / 22.6 | 123 / 23.7 | 122 / 23.9 |

These rows moved beyond the spread of single runs:
- The 2,500-row update: 5.2 to 3.5 ms at 50k, 1.4 to 0.9 at 5k, and phone 50k 20.9 to 13.2.
- The page heap: 2.4 MB more at 50k (0.8 at 5k), from the per-instance row-source fields and the signal hooks.
- The 50k title edit's Event Timing row: 4 entries in two of three runs (HEAD in one of three). This is the flaky signal of 10.8 (headless Chrome's missed presentations). Key to paint is 9.4 ms against 9.9.

The preloaded switch (22.2 against 30.7 at 50k, 36.1 against 29.3 at 5k) and the server-cold switch move in both directions across sizes, so they are run spread: this round does not touch their paths. Worker WebAssembly memory is 115 MB at 50k (111 to 116), under 150. Flicker, hand-over changes, fallbacks, slice fetches and cold-switch growth are 0.

**Formats.** No format or protocol change. The flush job has a new phase name, `flush.lists`. The WASM API is unchanged, and the bundle is 2,817,049 bytes (2,799,507 at HEAD).

**Edits in the other session's files:** none. `engine_jobs.rs` (the flush job's lists phase and footer) and `query/index_exec/mod.rs` (`ListWarm`, `file_blocks`, `add_range_block`, `keep_index_footer`) are outside its compaction, GC and checkpoint code. `segment.rs`, `block_cache.rs`, `block_transform.rs`, `packages/runtime` and `packages/node` are unchanged.

**Not done:** query wait under 8 ms for hydration in every run (the rare 8 to 12 ms waits with an idle worker are unexplained); the flush's `__doc` reads on the first query; the flush's encoded-row cost (argued above); seeds 1050463646 and 1473188542 (the owner's decision).

## 11. Hosts Without a Worker

| host | engine | transport of frames |
| --- | --- | --- |
| Browser, SharedWorker | WASM in the SharedWorker | `MessagePort`, transferred |
| Browser, no SharedWorker (mobile) | WASM in the Web-Locks leader tab's dedicated worker; other tabs reach it through `BroadcastChannel` relaying in the leader | `postMessage` |
| Browser, single tab, dedicated worker | WASM in the worker | `postMessage` |
| Bun / Node tests, SSR, server tools | WASM in-process (`createInProcessHost`) | direct calls; frames passed by reference, delivered in a microtask so ordering matches the worker |
| React Native | native engine (`syncbase-ffi`) on a background thread | JSI binding passing `ArrayBuffer`s |
| Store without persistence | any of the above with in-memory storage | same |

*Implemented in Phase 1* (`packages/client/src/host.ts`): `serveSyncbaseHost({ models | schema, commands?, migrations?, dbName? })` attaches every SharedWorker port (or the dedicated worker itself) to one `SharedSyncbaseHost`, which opens the engine with the app's schema when a live tab arrives before any `init`; `createInProcessHost({ ..., wasm })` returns the host, `connect()` (a port whose messages arrive in a microtask, by reference) and `settled()`; `LiveHostClient` is a tab's end of one port. The existing SharedWorker, dedicated-worker and Web-Locks plumbing is extended, not duplicated: live messages share the ports of today's engine and transport requests. Commands passed to the host run in its engine (section 8.5).

*Phase 2b:* both take `transport` (the upstream; the host runs the sync loop, section 4), `schemaVersion` and `migrations` (section 8.1), and `bootstrapChunkRows`. `createInProcessHost` is what the runtime suites use: `network-sim`, `speculative-relay`, `protocol-fixes`, `wasm-e2e`, `write-scaling`, `migrations-e2e`, `query-engine-e2e` and the `shared-worker` tests (since Phase 4 all six) run their clients as stores on in-process hosts (shared helpers in `packages/runtime/test/host-helpers.ts`), partitioned workspaces included.

SSR renders from a store whose live queries were awaited with `store.preload` before `renderToString`; a read of something not preloaded suspends, which streaming SSR handles. Tests use the in-process host, so they run the same protocol as the browser.

## 12. What Was Deleted

*Planned:* the TypeScript engine (`query-engine.ts`, `MemoryLocalEngine` and the merge, posting and overlay code of `storage.ts`), the mirror of `worker-engine.ts` with the synchronous read half of `LocalEngineAdapter`, the TS/Rust parity suites and the TypeScript BM25 vectors check, the server's use of `MemoryLocalEngine` in `fanout.ts`, and the test oracles built on it (a replacement oracle first). *Done in Phase 4* (line counts at `f74867c`):

| deleted | lines | what it was | what replaces it |
| --- | --- | --- | --- |
| `packages/client/src/query-engine.ts` | 2,869 | TS planner and executor (filters, sorts, cursors, aggregates, explain), the BM25 twin (`indexBm25Score`, `detLn`, `quantizeFieldLength`), value order and tokenizers | the Rust executor in the host (RFC 0003) |
| `packages/client/src/storage.ts` | 1,679 | `MemoryLocalEngine`, `LocalEngineAdapter`, `mergeRowStates`, in-memory postings and overlays, `tokenizeFullText` | `encodeCompositeIndexKey` moved to `query-types.ts`; the server's row merge is the WASM export `mergeRowStates` (`RowState::merge_from`, `packages/runtime/src/row-merge.ts`) |
| `packages/client/src/wasm-engine.ts` | 988 | `WasmLocalEngine` (the WASM engine behind `LocalEngineAdapter`) | the server's wrapper `RustEngine` in `@syncbase/runtime` (`rust-engine.ts`, 448 lines: rows-only use, overlays and queries for tests and benchmarks); the Rust JSON conversions the host needs are `engine-binding.ts` (384 lines). The browser's main-thread bundle never imports either |
| `packages/client/src/worker-engine.ts` | 680 | `WorkerLocalEngine`, `OpfsWorkerClient` (the tab's mirror and its engine RPCs), `runWorkerQuery`, `attachOpfsWorker` | live queries (section 6) |
| `packages/client/src/persistence.ts` | 282 | `BrowserPersistenceAdapter`, `MemoryPersistence`, `SyncPersistence` snapshots | the host's OPFS replica and `pending.sbw1` |
| `store.ts` engine-backed mode | 2,740 to 1,395 | `localEngine` / `transport` / `persistence` construction, `store.engine`, every `if (!this._cache)` branch, `applyServerBatch`, `restoreFromPersistence`, the store's own sync loop | the host (`SyncbaseHostConnection`) |
| tab-facing engine RPCs | `shared-syncbase-client.ts` 309 removed / 96 added, `shared-syncbase-host.ts` 222 / 84, `opfs-worker.ts` 277 / 164 | the transport facade and mirror engine of `SharedPortClient`, `InProcessPortPair`, the generic engine requests and `engineResult`, `OpfsWorkerHost.handle`, the host's `_upstream` state machine for mirror tabs, the Web-Locks leader's mirror re-seed (`reseedHost`), the mirror marker in `pending.sbw1` | `HostEngineRequest` (section 8.9) and direct `OpfsWorkerHost` methods |
| TS planner report types | `query-types.ts` 139 removed | `PlannerExplainReport`, `PlannerStats`, `ExecutionStats`, `formatPlannerExplainText`, `formatExplainText`, `emptyExplainIo` | `ExplainReport` from Rust |

In all, `packages/client/src` lost 9,263 lines and gained 742, plus the new `engine-binding.ts` (384). On the server, `fanout.ts`'s hot-row mirror is a rows-only `RustEngine` (`setRowsOnly(true)`, opened on the first non-empty batch); `compactor.ts`, `leveled-compaction.ts`, `row-source.ts` and `partitioned-sequencer.ts` merge rows through the WASM export; the sequencer's BM25 field lengths come from the WASM export `fullTextLength` (`tokenize_full_text_counts`). No TS merge code is left on the server. The hot-row mirror at 10k / 20k / 40k rows of about 330 bytes: `MemoryLocalEngine` grew the JS heap 17 / 43 / 70 MB and RSS 64 / 111 / 185 MB; the rows-only engine grows WASM memory 27 / 52 / 103 MB, the JS heap by nothing, and RSS 67 to 71 / 100 / 155 MB (per 10k rows about 26 MB of WASM memory against 18 MB of JS heap, and 29 MB of RSS against 40 MB). WASM memory does not shrink when rows leave the mirror.

Public API removed from `@syncbase/client`: `localEngine`, `store.engine`, `LocalEngineAdapter`, `MemoryLocalEngine`, `WasmLocalEngine`, `WorkerLocalEngine`, `OpfsWorkerClient`, `OpfsWorkerRequest` / `OpfsWorkerResponse`, `BrowserPersistenceAdapter`, `MemoryPersistence`, `SyncPersistence`, `PersistedStoreSnapshot`, `mergeRowStates`, `tokenizeFullText`, and the `query-engine` exports (`QueryError`, `executeQuery`, `executeCount`, `executeAggregate`, `explainPlan`, `explainQuery`, `compareWireValues`, `orderFirstIsCheaper`, `orderFirstStopAt`, `tokenizeText`, `validateQuerySpec`, the plan types). Kept: `query-types.ts` (`toWireQuerySpec`, `fromWire*`, cursors, `queryBindingHash`, `encodeCompositeIndexKey`), `builtin-crdts.ts` and `migration.ts`. `@syncbase/react-native` replaces `createKeyValuePersistence` with `createKeyValueOpfsRoot` (section 8.1).

Bundles (`vite build`, main-thread chunk raw / gzip, before and after): `examples/linear` 1,444,209 / 449,554 to 1,251,553 / 397,926 bytes; `examples/issues` 896,115 / 277,558 to 703,953 / 225,564; `examples/agent-orchestrator` 922,770 / 284,387 to 730,608 / 232,363 (each about 192 KB raw, 52 KB gzip smaller). Worker chunks fell about 6 KB (linear 215,487 to 209,736). The WASM glue chunk is imported only by the worker.

Tests deleted, and what covers their subject now:

| deleted | covered by |
| --- | --- |
| `index-bm25.test.ts` (3 tests: `detLn`, field length quantization, scores against `bm25-vectors.json`) | Rust `bm25_vectors_fixture_is_current` (the fixture moved to `crates/syncbase-core/tests/fixtures/`; any change to a score's bits fails it), `det_ln_is_within_one_ulp_of_ln`, `idf_is_positive_even_when_df_exceeds_docs`, `field_len_quantization_is_monotone_and_lower_bound`; scores through the edge reader are compared bit for bit with the oracle of `edge-read-concurrency.test.ts` |
| `query-engine.test.ts` value and wire cases (3: Rust Value JSON, ryu formatting, binding hash and cursors) | ported to `query-api.test.ts` "query wire contract" (the code is kept) |
| `query-engine.test.ts` filter cases (51: `all`, `eq` with null, numbers, `_id`, `ne`, `in`, `notIn`, `range` bounds, `exists`, `prefix`, `text` full-text, prefix and substring, `and` / `or` / `not`, nested) | Rust `executor_matches_the_oracle` and `multi_block_store_matches_the_oracle` (random filters of every kind, nested to depth 3, against brute force, flushed and in memory), `rows_the_old_executor_missed`, `end_to_end_query_across_segments_memtable_optimistic_and_fork_overlays`, `ordered_keys_are_a_monotone_image_of_compare_values`, `prefix_ranges_cover_exactly_the_matching_strings`; through the host, the random specs of `host-live.test.ts` |
| BM25 ordering, selection strategies and nulls, keyset pagination (3) | `keyset_cursor_pagination_and_bm25_text_search`, `score_cursor_keeps_first_page_statistics`, the ranked and sorted specs (nulls first and last) of `executor_matches_the_oracle`, `ranked_query_reads_only_its_lists_and_the_page`; foreign cursors: `query-engine-e2e.test.ts` "invalid specs ... mismatched cursors ... HTTP 400" |
| validation messages identical on both engines | one engine now: `query-engine-e2e.test.ts` HTTP 400 cases and `query-api.test.ts` "an invalid query fails its reads with the engine's message" |
| aggregates, overlays, explain (3) | `aggregates_group_by_unnest_date_trunc_having_and_explain_analyze`, the aggregates of `executor_matches_the_oracle`, `end_to_end_query_across_segments_memtable_optimistic_and_fork_overlays`, `overlay_state_machine.rs`, `explain_reports_plan_and_io`; through a store, `query-api.test.ts` |
| store API on `[memory]` and `[wasm]` stores (8) and the partial-load slice | ported to host-backed stores in `query-api.test.ts` (builder and paging, JS `.filter()`, aggregate and explain, autorun on optimistic, server and overlay changes, the slice) |
| "adapters without query pushdown fall back to the TS executor", "mirror queries match the worker's Rust engine" | nothing: no fallback and no mirror exist. Overlays promoted from a tab: the overlay actions of `host-live.test.ts` |
| TS planner cost rules and facts (5) | nothing: they checked the TS planner's cost model (a copy of the Rust planner RFC 0003 Phase 4b removed); the index executor's choices are covered by `ranked_query_reads_only_its_lists_and_the_page`, `selective_query_on_50k_rows_reads_little`, `compound_index_answers_filter_and_order_with_a_range_read` |
| `parity-proptest.test.ts` "WasmLocalEngine and MemoryLocalEngine match across random op streams, flushes, overlays and evictions" | `state_machine.rs` (random ops, flush, compaction, eviction, purge against a `BTreeMap` oracle and a never-flushed engine), `overlay_state_machine.rs` (local writes, overlays, promote, discard, rejects); its CRDT and migration differentials stay (they test kept TypeScript) |

Tests that used `MemoryLocalEngine` as a tool now use the Rust engine with their assertions: test servers fold their log in a WASM engine (`packages/client/test/server-engine.ts`, which expands commands as the runtime does), Node clients are stores on in-process hosts (`transport-store.ts`), and `write-scaling`, `protocol-fixes`, `host-adapters` and `wasm-e2e` use `RustEngine`. `edge-read-concurrency.test.ts` has a new oracle, `packages/runtime/test/query-oracle.ts`: a brute-force evaluator (every row through the filter, then sort, page, cursor, BM25 with the read rows' statistics or the cursor's, value-group aggregates) over the rows a rows-only Rust engine folds from the committed events. It shares nothing with the planner, `index_exec`, the index or segment files and the edge reader; the alternative, a test-only Rust evaluator behind a WASM export, would share the value order, tokenizer and row decoding with the code under test and add an export to every build. Re-introducing two fixed bugs shows it still catches them: tail rows without their tombstones (hot deletes no longer shadow flushed rows) fails three randomized runs and "hot rows shadow flushed rows"; a partition's superseded version kept in pages (`partitioned.rs`) fails the partitioned randomized run and the four superseded-version regressions.

## 13. Implementation Plan

Starts after RFC 0003 Phase 4b. `main` stays green after every phase; until Phase 4 the mirror keeps serving reads so no phase changes what users see before it is verified.

| Phase | Work | Verification (pass/fail) |
| --- | --- | --- |
| 1 | Host side: subscription table, footprint test in Rust (section 6.3), `update` frames with row fills and the sent-version map, `appliedLocalSeq` and rejects, resumable `flushL0` / eviction / compaction jobs and the prioritized queue (10.3), `serveSyncbaseHost`, `createInProcessHost`. Runs next to today's mirror: the tab subscribes and compares, nothing reads the cache. **Status:** done. Resumable jobs, sliced large writes and live updates, the host's durable pending queue (6.5, 6.7) and commands in the host (8.5) landed in a second part; differential suite `packages/client/test/host-live.test.ts` (with job steps, sliced ingest, commands and host kills), property tests `crates/syncbase-core/tests/live_footprint.rs` and `state_machine.rs` (job start, step, abandon, reclaim, a crash after every step), benchmark `benchmarks/engine/src/worker-latency.ts`. Open: the eviction's worst queue delay is 7.6 to 9.3 ms (10.3) | Differential suite in Bun: random op streams (server batches, local writes, rejects, overlays, hydration, eviction, reconnect and rebootstrap, two and three tabs on one host, leader change) and random query specs; after every step each subscription's latest result equals a fresh query on the host engine at the same epoch, and every id in a result has its row in the tab. Rust property test: the footprint test never skips a subscription whose result changed. Worker latency benchmark at 50k rows: query p95 under 8 ms for the queries of 10.2 except index scans, worst queue delay under 8 ms during `flushL0` and hydration |
| 2 | Main-thread cache and patch layer behind the existing `SyncedStore` API: queries, `get`, `where`, relations and commands read the cache; `explain` async; `queryStatus`, `preload`. The mirror still exists and is checked against, not read. **Status:** done, with one change: a host-backed store never creates or reads the mirror (*decided by the owner: no backward compatibility, no flags*), so the check is against the host engine. New in `packages/client/src/cache.ts`, with host-mode branches in `store.ts` and `query.ts`, plus a few new host protocol messages: `liveUpdateEnd`, `offline`, `fetchPartialBatch`, and the engine requests `purge`, `syncState`, `evictRows` with `atSeq`, and `hydrateRows` with `reset`. Ported to the host, with no copies left on the old path: `client.test.ts`, `lru-dehydration.test.ts`, `state-machines.test.ts`, `query-migration-revocation.test.ts` (except its migration test, section 8.9) and `react.test.tsx`. API changes are in section 8.9; numbers are in sections 9 and 10.1. **Phase 2b (second part), done:** the host runs the sync loop for all its tabs (sections 4 and 6.8; `host-sync.ts`), tabs send small requests and receive rows only as row fills; the row-carrying host branches of the store are deleted; partitioned workspaces, `durableSeq` and the speculative relay on the host; host migrations of a persisted replica with the schema-version rule for tabs (8.1); CRDT fields as update deltas (8.6); public `onReject` with the op (6.5); the React "uncached promise" warning fixed (pinned in `react.test.tsx`); the runtime suites on `createInProcessHost` (section 11). Open: `useQueryPending` and `usePreload` (Phase 3), the Phase 1 latency leftovers (10.3), and what section 8.9 lists as not on the host | Differential suite of Phase 1 extended to cache contents: after every step and after the host's `update` is applied, every cached result and row equals the host engine's; with writes in flight, cached rows equal host rows with the unacknowledged patch entries applied; rejects leave no trace. Existing client, React and example tests pass unchanged except the listed API changes. *Run:* `host-live.test.ts` "main-thread cache: differential" runs stores on the host through the `SyncedStore` API with mounted views that record every value. It has 8 fixed seeds and a randomized one, and a coverage test that requires all 31 actions, updates in parts, cache releases and remounts with no round trip. After every step it checks that the cache equals the host at the same epoch and that the patch layer is empty. It also checks that no result names a row the cache cannot produce and that no mounted view showed a value other than its old one and its new one. With the host's update held at the tab's port, it checks that every held row shows the host's row with the tab's writes. *Phase 2b run:* the same suite adds a sync world on a scripted server (`packages/client/test/scripted-server.ts`, following the runtime's fanout and commit pipeline: effective groups on events, connect replay from the client's cursor, commands expanded on the server, rejects of writes into groups the sender cannot see): actions for connection drops and restores, sequence gaps, log trims, group changes and revokes, partial loads and unloads, moves across partitions, CRDT updates from a third client next to CRDT edits from the tabs, stores going offline and online, a fresh bootstrap, a server outage, and a reopen at the next schema version with a migration (new tabs at that version). After every step: the cache checks above, then while quiet the host equals the server for its groups and slices; at the end every write the host had pending that nobody rejected or dropped was applied by the server exactly once. Ten fixed seeds (a third partitioned), eight regression seeds, a randomized seed, and a coverage test requiring every action, a reopen that migrated rows, views mounted during a first bootstrap, a destination-first move and the exactly-once check. Focused cases: `host-sync.test.ts`. Load benchmark: section 10.1. |
| 3 | React bindings (`runInTransition` for updates, `useQueryPending`, `usePreload`), examples switched (section 8.8), Chrome benchmark harness. **Status:** done (sections 8.7, 8.8; harness `benchmarks/browser`, `bun run bench:browser`); targets partly met, numbers in 10.1. Met at 50k: no frame or long task over 50 ms during a 1,000-row server batch and flush while scrolling, script per update for a 50-row view, first load without long tasks, no fallback after first paint, heap. Not met: click-to-paint for status change, view switches and search (60 to 130 ms; bounded by the engine's group queries at 50k, below), the 2,500-row update after scrolling through all of it (12.9 ms), and the title edit's worst run. Found and fixed on the way: the engine's decoded-list cache was keyed without the model (after a flush every model's unfiltered count or query returned the first-counted model's documents; on reopen from OPFS, "corrupt segment: document N has no `__doc` entry"; `crates/syncbase-core/tests/list_cache_per_model.rs`); a Yjs checkpoint replaced the field's `Y.Doc`, detaching a bound editor (codecs declare `mergesState`; pinned in `examples/linear/test/rich-text.test.ts`). Open: the engine's ordered walk on `__ord:sortOrder` at 50k (12 to 14 ms for a 50-row page once flushed; the planner does not use the composite `team_status` index), prefix tokens for search-as-you-type, held instances of rows scrolled away, a host-evicted row that a server patch turns into a partial row (`host-live.test.ts` still skips such rows), and the row-to-partition map (8.9) is still not saved | Chrome, 50k issues, `examples/linear` scripted: click-to-paint p95 under 33 ms for status change, view switch and search keystroke; no dropped frames (no frame over 50 ms) while a server batch of 1,000 rows and a `flushL0` run; main-thread script per update under 2 ms (50 rows) and 4 ms (2,500 rows virtualized); no Suspense fallback rendered after first paint in the scripted session |
| 3b | Attribution (`--trace-breakdown`, filmstrips) and flicker checks in the harness; atomic view results (deferred suspensions, flicker suite); same-frame status feedback (command `preview`, membership on the host's update, section 6.5); lazy decode, urgent navigation to cached views, lazy `Select`; compound ordered index walk (10.2); prefix search (RFC 0003 section 9.6); small fixes (identifier width, dev badge under 640 px, cloudflare scripts on host-backed stores). **Status:** partly met; numbers in 10.5. Met: no flicker in any session (harness and suite), title edit under 16 ms, 50-row update script, the engine's linear queries in the worker (re-run under 2 ms; a warm group page under 1 ms), interactions 1.6 to 2.7x faster than Phase 3. Not met: the 33 ms interaction targets (36.8 / 31.7 / 62.2 / 50.3 ms at 50k), 2,500-row update script at 50k, first and OPFS load, server-cold switch, worker memory; not done: remote-first queries and per-key eviction marks (6.8), the partition map derived from rows | `bench:browser --label rfc0004-phase3b` (flicker 0 required), `--trace-breakdown`, `bench:engine` / `worker-latency` / `cache-main-thread` labelled `rfc0004-phase3b`, cargo tests with `PROPTEST_CASES=1500`, clippy, `build-wasm.sh --check` |
| 4 | Delete section 12. Fanout and sequencer on WASM. **Status:** done (section 12). `SyncedStore` is host-only; the TypeScript engine, the tab's mirror and its engine RPCs, and the engine-backed public API are deleted; the fan-out's hot-row mirror is a rows-only Rust engine and the server merges rows through WASM. Main-thread chunk of `examples/linear` 1,444,209 to 1,251,553 bytes (449,554 to 397,926 gzip); WASM bundle 2,701,707 to 2,703,120 bytes (two exports, `mergeRowStates` and `fullTextLength`). Tests: 712 in 62 files to 640 in 61 (section 12 lists each deleted test and what covers it); the Web-Locks failover test found and fixed a follower tab whose live queries never got an answer (8.9). `bench:engine` (`rfc0004-phase4-engine`, no TS columns), `worker-latency` and `cache-main-thread` (`rfc0004-phase4`) and `bench:browser --label rfc0004-phase4` equal Phase 3b within run-to-run spread (preloaded 50k view switch 22.8 ms p95, the rest as in 10.5). Since then: complete subscription sets (instant models' model hashes, re-sent on every change, a slice subscribed before its fetch) and a committed write that stayed pending after a failover (section 8.9). Open: `@syncbase/react-native` needs an engine host without WASM (`syncbase-ffi` over JSI, section 11); the rows-only engine's WASM memory is about 2.6 KB per hot row | Full test suite, runtime suites, `bench:engine` and the Chrome benchmark rerun; bundle size of `@syncbase/client` main-thread code recorded (expected to fall by the size of `query-engine.ts` and `storage.ts`) |
| Perf | RFC 0004 performance work after Phase 4: load at 50k (instant bootstrap, remote-first queries, stored-state OPFS reopen, unlogged browser engine), one list per index (index format 2), bounded flush sort, phone harness. **Status:** partly met; numbers in 10.6, 10.3 and 9. Met: first screen 692 ms at 50k (was 5.2 s), server-cold switch 99 ms (2.5 s), OPFS reopen 472 ms (2.1 s), no long task over 50 ms on desktop, no flicker, `flushL0` 429 ms in `bench:engine`, the phone runs complete at 50k and 5k. Not met: worker memory (258 MB), worst query wait under 8 ms (flush 9.5 to 12.5 ms, eviction 7.9 to 10 ms), hydrate 459 ms in WASM, the 33 ms interactions other than the preloaded switch, the phone's first-load long tasks. Found and fixed: a group change while a rebootstrap was due saved the grown groups, so after a restart the host never rebootstrapped them (`sync loop, regression seed 331756567`). Not done: per-key eviction marks (the `locallyEvicted` exemption in `host-live.test.ts`), the row-to-partition map derived from rows, declarative migrations in Rust, an optimistic-paint measurement, views of partial slices in the sync differential (they fail 38 of 44 cases, mostly in the oracle, one flicker after `partialUnload`), sweeping OPFS files a crash leaves | `bench:browser --label rfc0004-perf` (exit 0, flicker 0), `--trace-breakdown`, `bench:engine` and `worker-latency` (five runs) labelled `rfc0004-perf`, `cache-main-thread`, `write-cost.ts 30000`, cargo tests with `PROPTEST_CASES=1500` three times, clippy, `build-wasm.sh --check`, `bun run test` twice |
| Rest 1 | RFC 0004 "the rest", first round and its review: partial-slice views, remote answers and handovers in the sync differential (10.7), the decisions on slices that leave and writes while remotely answered (6.8), a tab's cache never unloading the host's replica (9), 20 bugs fixed with seeds or named tests (and the first round's own cold-switch regression), the OPFS orphan sweep. **Status:** partly met. Met: the differential covers held, remotely answered and local subscriptions with slice views, load and unload, offline, reopen and a server write between answer and go-local, 40 randomized runs in a row without a failure; the cold-switch regression of the first round is gone (47.1 / 42.5 ms, worker 259 / 35.7 MB) and pinned by a test and a harness check. Not met: the `locallyEvicted` exemption and the partition map from rows (designs in 10.7), `bench:browser` filming of go-local, the 5k title-edit frame (open), click-to-paint, query wait, worker memory, `scanIndex`, declarative migrations in Rust | `host-live.test.ts` fixed and regression seeds, 40 randomized sync runs; `live_remote.rs`; `remote-first.test.ts` and `host-sync.test.ts` new tests; `bench:browser --label rfc0004-rest` (exit 0, flicker 0, 0 cold-switch fetches), `bench:engine --label rfc0004-rest-engine`, `worker-latency --label rfc0004-rest-worker`, `cache-main-thread --label rfc0004-rest-cache`; cargo test, `PROPTEST_CASES=1500` three times, clippy, `build-wasm.sh --check`, `bun run test` twice, three example builds |
| Frame | RFC 0004 "remaining performance targets" (10.8): frame arithmetic of click to paint, optimistic-paint and hand-over measurements, one live message per host turn, the 2,500-row update, bounded job steps, warm blocks after a flush or an eviction, slices in parts. **Status:** partly met. Met: hand-over filmed with 0 changes (desktop and phone), the preloaded switch's single-frame path, the 2,500-row update at 5k (1.6 ms) and down from 17.8 to 6.4 ms at 50k, every job step under 4.4 ms, query wait under 8 ms for checkpoint, merge and compaction, the 5k title-edit row explained (missed presentations, not script). Not met: the worker-bound interactions under 33 ms (at least two frames because Chrome holds a worker's reply until the input's frame, 10.8), optimistic paint under 16 ms, the 2,500-row update at 50k, query wait for flush, eviction and hydration in five runs, worker memory under 150 MB. Not done: the incomplete-row flag, the partition in the row's put state, the patch of a tab-kept row, the command fan-out, `scanIndex`, declarative migrations in Rust | named tests in `cache.test.ts`, `remote-first.test.ts`, `tests/job_steps.rs`, `index/maintain.rs`, `state_machine.rs`; `bench:browser --label rfc0004-frame` (3 runs and phone, exit 0) and `--trace-breakdown` at desktop and phone, `bench:engine --label rfc0004-frame-engine`, `worker-latency --label rfc0004-frame-worker` (five runs), `cache-main-thread --label rfc0004-frame-cache`, `write-cost.ts 30000`; cargo tests, `PROPTEST_CASES=1500` three times, clippy, `build-wasm.sh --check`, `bun run test` three times, `host-live.test.ts` 20 times, three example builds |
| Remaining | RFC 0004 remaining work (10.9): the narrowed checks of 10.7 (incomplete rows, the partition stored with the row, a kept row patched after a host change, a command's sub-ops outside a host's groups), then worker memory, query wait, the 2,500-row update, optimistic paint, `scanIndex`, declarative migrations. **Status:** partly met. Met: all four checks of 10.7 (row encoding v5, `Manifest.replica`, the `locallyEvicted` exemption removed, the TypeScript partition map deleted, sub-ops filtered per connection), 40 randomized sync runs and `host-live.test.ts` 20 times in a row; `scanIndex` of 2,500 rows 4.4 / 4.7 ms (flushed 4.2 / 4.3); hydration's worst query wait under 8 ms in five of five runs; memory attributed per step and per engine call. Not met: worker memory (261 MB; needs encoded memtable rows and a block cache budgeted in decoded bytes), flush and eviction query wait (under 8 ms in four of five runs each), the 2,500-row update at 50k (6.1 ms), optimistic paint under 16 ms (argued in 10.9 as a two-frame target, not changed). Not done: declarative migrations in Rust (smallest cut proposed in 10.9; `packages/runtime` is the other session's), groups on CRDT checkpoint sub-ops, seeds 269268543 and 1745688979 (fail on HEAD too) | named tests in `engine.rs`, `tests/state_machine.rs` (replica mode, `Action::PartOp`, `scan_index_frame` against `scan_index`), `host-sync.test.ts`, `packages/node/test/subscriptions.test.ts`; seeds 1651359326, 784562236, 920221327, 1292755544, 1246944939; `bench:browser --label rfc0004-mem` (3 runs and phone, exit 0) with HEAD the same hour, `bench:engine --label rfc0004-mem-engine`, `worker-latency --label rfc0004-mem-worker-1..5`, `cache-main-thread --label rfc0004-mem-cache`, `memory-phases.ts`; cargo test, `PROPTEST_CASES=1500` three times, clippy, `cargo test -p syncbase-ffi`, `build-wasm.sh --check`, typecheck, `bun run test` twice, `host-live.test.ts` 20 times, three example builds |
| Seeds | RFC 0004 "failing seeds, then memory and query wait" (10.10): seeds 269268543, 1745688979 and 835431251 (found by the gate run, also on HEAD), groups on CRDT checkpoint sub-ops and three runtime bugs found with them (a moved row's other ops lost, its full state sent as a patch, row evictions dropped by the standalone server and the shard registry), worker memory, query wait, declarative migrations in Rust. **Status:** partly met. Met: the three seeds (60 fresh seeds and 20 file runs after), checkpoint groups with the own-row leak check, query wait under 8 ms for flush (5.4 to 7.7 ms) and eviction (5.9 to 7.5) in five runs, declarative migrations through Rust only (`migrateRowsFrame`, TypeScript interpreters deleted). Not met: worker memory 248 MB at 50k (HEAD 267; one-row posting lists as vectors, compaction in 8,192-row segments; a decoded-bytes block cache tried and reverted for its query wait), the 2,500-row update 6.0 ms (not worked on). | Named tests and seeds of 10.10; `bench:browser --label rfc0004-seeds`, `rfc0004-seeds-worker-1..5`, `rfc0004-seeds-engine`, `rfc0004-seeds-cache`. |
| Memory | RFC 0004 "worker memory, then the harness" (10.11): worker memory under 150 MB at 50k (memtable rows in the row codec, the flush's postings copy, both memtables at once, fragmentation), a stopped bench session failing the run and the phone's "no nav item", the 2,500-row update under 4 ms, the flush's first query after publish. **Status:** partly met. Met: worker WebAssembly memory 128 MB at 50k (124 to 128; HEAD 248), from rows in the row codec in the memtable and in the block cache, and the engine's objects in the JS heap (23 MB of ArrayBuffers instead); the harness fails a stopped session (exit 1 and a row) and waits out the phone's closing sheet (the 50k phone column runs). Costs: the slice hydration 8% busier (260 against 241 ms for 16,673 rows), the eviction's worst query wait over 8 ms in 4 of 13 runs (0 of 11 at HEAD). Not done: the flush's postings copy, both memtables, the 2,500-row update (6.0 ms), the flush's first query; seed 1373118761 (`host-live`, also on HEAD) open. | `codec_fuzz.rs` `row_bytes_read_like_the_decoded_row`, `row_bytes_read_accepts_what_row_state_decode_accepts`; `bench:browser --label rfc0004-enc` (exit 0, phone at 50k), `rfc0004-enc-worker-1..5`, `rfc0004-enc-engine`, `rfc0004-enc-cache`, `bench:search` 100k; cargo tests, `PROPTEST_CASES=1500` three times, clippy, ffi, `build-wasm.sh --check`, typecheck, `bun run test` twice, `host-live.test.ts` 20 times (19 passed; seed 1373118761, also on HEAD), three example builds |
| Evict | RFC 0004 "stale comments page seed, eviction query wait, 2,500-row update" (10.12): sync seed 1373118761, the eviction's worst query wait, the write cost of encoded rows, the 2,500-row update, the flush's first query after publish. **Status:** partly met. Met: seed 1373118761 fixed (a row re-sent after a release race with no result change never reached the view whose items left it out); 80 fresh seeds and 20 file runs, with the harness deadlock of seed 680234232 fixed; the eviction's worst query wait under 8 ms in five consecutive runs (5.15 to 7.90; HEAD over 8 in 2 of 8), from `AffectedRow` without `changed_fields` (publish step 3.7 to 1.0 ms natively). Partly met: encoded rows on writes (hydrate load 463 against 485 ms, batch 764 against 819, hydrate job 967 to 985 against 1,010 to 1,026; flushL0 unchanged in WASM at 459 against 460, `push_bytes` 4% natively). Not met: the 2,500-row update at 50k, 5.5 ms against 6.5 at HEAD (the first update after a scroll marks every row the scroll decoded as stale, on cold code); flush and hydration under 8 ms in every run (both trees); the flush's first query not warmed. Open: seeds 1050463646 (an offline tab beside an online one at a host restart, a decision) and 292777113 (oracle or host, not worked out), both also on HEAD. Tried and reverted: a point read of a memtable row that skips the segments (the partition breaks the invariant; proptest counterexample). | `cache.test.ts` "a row dropped while its release was in flight shows once the host sends it again"; seeds 1373118761 and 680234232 in `sliceRegressions`; `bench:browser --label rfc0004-evict` (3 runs and phone, exit 0) with HEAD the same hour, `rfc0004-evict-worker-1..5`, `rfc0004-evict-engine` (3 runs), `rfc0004-evict-cache`; cargo test, `PROPTEST_CASES=1500` three times, clippy, ffi, `build-wasm.sh --check`, typecheck, `bun run test` twice, `host-live.test.ts` 20 times (19 passed: seed 292777113, also on HEAD), three example builds |
| Tail | RFC 0004 "tails and the 2,500-row update" (10.13): seed 292777113, query-wait tails (index merge, hydration, flush, eviction), the 2,500-row update without per-row stale marking, the flush's encoded-row cost. **Status:** mostly met. Met: seed 292777113 (the oracle's `mayLackRow` for a held page whose row a pending delete removed; 80 fresh seeds and 20 file runs after); the 2,500-row update at 50k in Chrome, 3.5 ms (HEAD 5.2), from instances that check their held row when read (`RowSource`) and updates that visit only instances read now; flush query wait 3.7 to 4.0 ms (HEAD 6.6 to 7.9), from the flush decoding the lists of held and recent queries before it publishes (`flush.lists`); eviction 2.9 to 4.7 ms (HEAD 5.2 to 7.6), from a macrotask before a step's update; the index merge's rise explained as phase alignment. Not met: hydration's rare 8 to 12 ms waits (idle-worker windows, cause unproven); the flush's encoded-row cost (the decode's value allocations; two cuts tried and reverted). Costs: hydration job 3% longer, page heap 2.4 MB more at 50k, a 50-row rendered-field update 20 µs slower. Open: seeds 1050463646 and 1473188542 (owner). | `cache.test.ts` "an update visits only instances read now: ..."; `tests/flush_list_warm.rs` (both fail with the warm off); seed 292777113 in `sliceRegressions`; `bench:browser --label rfc0004-tail` (3 runs and phone, exit 0) with HEAD the same hour, `rfc0004-tail-worker-1..5` with HEAD alternating, `rfc0004-tail-engine` (3 runs), `rfc0004-tail-cache` (3 runs against HEAD); cargo test, `PROPTEST_CASES=1500` three times, clippy, ffi, `build-wasm.sh --check`, typecheck, `bun run test` twice, `host-live.test.ts` 20 times (20 passed), three example builds |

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
