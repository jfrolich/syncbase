# RFC 0007: One Owner for Saved Data

- **Status:** In progress.
- **Date:** 2026-12-24
- **Packages:** `syncbase-core`, `@syncbase/wasm`, `syncbase-ffi`, `@syncbase/client`, `@syncbase/runtime`, `@syncbase/node`, `@syncbase/cloud`, the Rust sync server, Swift, Kotlin.
- **Related:** [RFC 0004](./0004-main-thread-cache.md), [RFC 0006](./0006-server-commands-and-outbox.md).

The Rust engine becomes the only owner of what a client has saved: the rows, what they cover, and the unsent edits. The browser stops keeping its own version of those facts, and every server answer says which sync groups it covers. This fixes the nine client bugs left open by the last review of RFC 0006.

Those bugs share a cause. In the browser, the engine holds the rows, `opfs-worker.ts` holds the groups and cursors, and `host-sync.ts` holds the loaded lists. A clear, an app update, a crash or an access change that lands between two updates makes them disagree. Swift and Kotlin already replace their copy in one engine call, but they lose unsent edits when the app is killed.

## The engine records what the copy covers

`Coverage` in the engine's manifest already holds `groups` and `slices`. It gains two fields, and the browser starts using it:

```rust
struct Coverage {
    groups: Option<BTreeSet<String>>, // as the server confirmed them
    instant: BTreeSet<String>,        // instant models loaded whole (new)
    slices: Vec<SliceKey>,            // lists of partial models loaded whole
    scopes: BTreeMap<String, u64>,    // cursors of scoped rooms (new)
}
```

An app update that adds an instant model leaves that model out of `instant`. The client sees it on the next connect and loads again. Until then the saved rows stay usable, also offline.

## A load finishes only if nothing interrupted it

```rust
let load = engine.begin_load();
engine.load_rows(load, rows)?;       // many small steps
engine.finish_load(load, snapshot)?; // cursors and coverage, in one manifest
```

`clear` cancels the running load, so a later `load_rows` or `finish_load` returns `Cancelled` and the client starts over. Only `finish_load` can mark a copy complete.

A first load fills the empty copy directly, so small models still show while large ones load. A reload fills a second copy, catches it up to the newest list it fetched, and then swaps. Views go from one consistent state to the next and never show half a commit.

The swap must be a separate copy, because one replacing call is too slow. With 50,000 rows of about 330 bytes, `replace_replica` blocked for 0.9 to 1.0 seconds in a native build. Loading the same rows in chunks of 500 took at most 11 ms per chunk. **The cost is memory: a reload holds both copies until the swap.**

## A late answer cannot bring rows back

A client takes a token before it fetches a list and passes it back with the rows. The engine refuses the rows as `Stale` when a purge, an eviction or a clear happened in between, and the client fetches again. This replaces the epoch checks in `host-sync.ts` and gives Swift the check it lacks.

## The engine holds the only list of unsent edits

The engine writes its pending edits through its storage, on every platform. The browser's `livePending` map goes, and `pending.sbw1` becomes a copy of the engine's list. The file is still saved before the manifest, so a restart does not send an edit again that the saved rows already contain.

`clear` drops the edits in the engine and removes the file in the same save queue, so a save that is already running cannot bring the file back. Swift and Kotlin edits then survive a killed app.

## Every answer says which groups it covers

One server function decides a caller's groups. The hello, bootstrap, delta, partial, query and aggregate answers all return its result as `syncGroups`. **Only the hello changes what the client holds.** On each connect the client removes every row outside the groups the hello names, drops and reports the edits on those rows, and loads again when it lacks a group.

Every other answer is only compared with that hello:

| The answer covers | The client does |
| --- | --- |
| all groups of the hello, or more | uses the rows |
| fewer groups | throws the answer away and reconnects, with the usual backoff |

So one wrong answer costs a reconnect and removes nothing, and access that really ended is handled by the next hello. The reconnect also stops the open socket from sending rows of a lost group. `setSyncGroups` reconnects when the copy lacks a requested group, so a group granted later loads at once.

This changes the TypeScript, Bun cluster, Cloud and Rust servers together. Nothing is live, so old clients and saved copies get no upgrade path.

## The random tests come first

The simulations before this missed these bugs because they never made the combinations that cause them. They gained four actions (`host-live.fuzz.ts`, "saved data"), and each failed before the redesign:

1. Clear the saved data at any point of a load, a reload or a save.
2. Update the app with a new instant model, or make a partial model instant.
3. Change access between any two answers, including for a single answer.
4. Commit an instant row and a partial row together, and check that no view shows only one.

The kill test (`opfs-kill.fuzz.ts`) also stops the client at every storage write during a clear and an app update.
