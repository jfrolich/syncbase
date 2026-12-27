# RFC 0007: One Owner for Saved Data

- **Status:** Implemented.
- **Date:** 2026-12-24
- **Packages:** `syncbase-core`, `@syncbase/wasm`, `syncbase-ffi`, `@syncbase/client`, `@syncbase/runtime`, `@syncbase/node`, `@syncbase/cloud`, the Rust sync server, Swift, Kotlin, and the same parts in Blood (`blood/`).
- **Related:** [RFC 0004](./0004-main-thread-cache.md), [RFC 0006](./0006-server-commands-and-outbox.md).

The Rust engine becomes the only owner of what a client has saved: the rows, what they cover, and the unsent edits. The browser stops keeping its own version of those facts, and every server answer says which sync groups it covers. This fixes the nine client bugs left open by the last review of RFC 0006.

Those bugs share a cause. In the browser, the engine holds the rows, `opfs-worker.ts` holds the groups and cursors, and `host-sync.ts` holds the loaded lists. A clear, an app update, a crash or an access change that lands between two updates makes them disagree. Swift and Kotlin already replace their copy in one engine call, but they lose unsent edits when the app is killed.

## The engine records what the copy covers

`Coverage` in the engine's manifest already held `groups` and `slices`. It gains three fields, and the browser starts using it:

```rust
struct Coverage {
    groups: Option<BTreeSet<String>>, // as the server confirmed them
    instant: BTreeSet<String>,        // instant models loaded whole (new)
    slices: Vec<SliceKey>,            // lists of partial models loaded whole
    cursors: Cursors,                 // of the workspace, partitions and rooms (new)
    note: String,                     // what the client keeps beside its rows (new)
}
```

A saved manifest says only what the saved segments cover. The engine records it when a flush freezes the rows, so a list that finishes loading during the flush is not claimed yet. The browser keeps in `note` what only it uses: the rows and lists it follows without holding them whole, and when each room was last open.

An app update that adds an instant model leaves that model out of `instant`. The client sees it on the next connect and loads again. Until then the saved rows stay usable, also offline.

## A load finishes only if nothing interrupted it

```rust
let mut copy = engine.begin_load(wal);
copy.hydrate_rows(&rows, None)?;             // many small steps, with the calls of any engine
copy.complete(groups, head, partitions)?;    // the only call that marks a copy complete
engine.finish_load(copy)?;                   // one step, one manifest
```

The copy is an engine of its own, so loading needs no second set of calls. When a clear, a lost group or another load came in between, `finish_load` returns `Stale`, and the client starts over. A clear also takes the client offline, in the browser every tab. Nothing loads until the app connects, so rows of the old session cannot come back.

A first load fills the empty copy directly, so small models still show while large ones load. A reload fills a second copy, catches it up to the newest list it fetched, and then swaps. Views go from one consistent state to the next and never show half a commit.

The lists of a reload go into the copy first, and then the changes up to the newest of them. Nobody sees the copy yet, so a row that left meanwhile can go in and come out again. A list is fetched once, however many rows leave.

The swap must be a separate copy, because one replacing call is too slow. With 50,000 rows of about 330 bytes, `replace_replica` blocked for 0.9 to 1.0 seconds in a native build. Loading the same rows in chunks of 500 took at most 11 ms per chunk. **The swap takes at most 1.3 ms in the browser build.** The browser used to clear its rows in one step first, which blocked for 229 to 314 ms. Measured through the whole browser host in Bun, with 50,000 rows, the longest block of a reload went from 254 to 301 ms down to 43 to 47 ms, and the reload itself from about 2.0 to 1.5 seconds.

A reload holds both copies until the swap. It did not cost more memory in the measured case, because the old clear grew the WebAssembly memory too: 65 MB for the copy, against 95 to 103 MB.

A server that started over, with an empty log after it lost its data, is one more reason for a reload. The client knows it by the random ID that a server gives its data (`dataIds` in the bootstrap and in `hello_ack`), which it saves with the rows; the head alone does not tell once the new data has as many events. The new rows take the place of the old ones in the same way, though their events have lower numbers, and the unsent edits stay. A crash leaves the old copy or the new one. A room does the same with its own rows, and a split workspace has an ID for each partition.

## A late answer cannot bring rows back

A client takes a token before it fetches a list and passes it back with the rows. The engine refuses the rows as `Stale` when a purge, a reload, a clear or an eviction by the app (`evictRows`) happened in between, and the client fetches again. The same rule decides whether a load may finish. This replaces the epoch checks in `host-sync.ts` and gives Swift the check it lacks.

One row that leaves is not a reason to fetch again, because on a busy server the list would then never load. The server says for each row at which event it left (`seq` in `evictedKeys`). The engine remembers that per partition, because two partitions may use one ID, and leaves an older version of the row out of any answer that arrives later. It remembers 10,000 of them. When more leave, it forgets them all and the running fetches start over.

A catch-up can miss the changes of a list too. The server leaves out events of lists the client had not subscribed to when it asked, and the page still moves the cursor past them. A list that loads meanwhile would then lack a change made after its rows were read. So the client never catches up further than it must. For a query it stops at the position of the query's answer, and after a hello at the position the hello names. When the server names no position, the client asks again for a page whose subscriptions changed on the way.

Rooms have their own cursors. A purge can take rows of a room whose events are long past, so it sets the cursor of every room to 0, and each open room loads a new snapshot.

## The engine holds the only list of unsent edits

The engine writes its pending edits through its storage, on every platform. The browser's `livePending` map goes, and `pending.sbw1` becomes a copy of the engine's list. The file is still saved before the manifest, so a restart does not send an edit again that the saved rows already contain. The file stays because the browser's storage is asynchronous and the engine's calls are not.

`clear` drops the edits and the drafts in the engine and removes the file in the same save queue, so a save that is already running cannot bring the file back. Swift and Kotlin edits survive a killed app, so both clients have `clear()` too.

In the browser another tab may still show the user who signed out. Every clear has an ID. It is saved beside the replica, so a new host knows it too, and each tab sends the one its screen is as of with every write. The host refuses a write with another ID, and reports it as rejected, until that tab connects again. A host that found nothing on disk has no ID and refuses nothing, so a new host without a clear still gets the writes a tab made before it.

Swift asks its `tokenProvider` again after `clear()`, and clears the open rooms too.

An edit belongs to the schema version it was made under. The browser migrates saved edits, or drops them when it cannot. The native clients have no migrations, so the engine drops them when the version changes. It gives a reason with every edit it drops, which all clients report.

## Saved data belongs to one user

An app that forgot to clear at sign-out showed the last user's rows to the next one, and sent the last user's unsent edits with the next user's token. The clients could not notice, because `userId` was optional and nothing recorded it. **It is now required, and saved with the data.**

The first user to open an empty replica owns it. In the browser the host saves the owner and the ID of the last clear in `owner.json`, before any row or edit. The manifest and `pending.sbw1` name that clear, and files of another clear, or without an owner, count as deleted. So a kill in the middle of a clear cannot give rows to the wrong user.

Every tab names its user to the host. The host refuses a tab for one of two reasons: its user is not the owner, or the data was cleared since the app last connected it. **One check decides this for every message of a tab.** A refused tab can say who it is, connect, clear and leave. Everything else it asks fails with `SavedDataError`, and it gets no rows, results, presence or status. The host never asks it for a token. The same check runs again before an answer goes out, because a clear can come while the server answers, and the answer may then be the next user's.

After a clear the next user to connect is the owner. At the clear every tab goes empty, and the host forgets its rooms. A tab that connects again sends the rooms and lists it has open, so none of them waits in the host under the name of the last user.

The server checks the same thing once more. Each request names the user, and all servers refuse a token of someone else, also after a custom `authenticate`. The tabs share one connection, so the server never sees the token of a tab that joins it. That tab is checked by the host alone, on the ID the app gives. An app that passes the wrong ID with the right token is refused on its first request.

Swift and Kotlin save the user in the file `owner` in the storage folder. A client of another user does not open: it throws, and the app calls the static `SyncbaseClient.clear` for the folder. `clear()` on a client deletes the file first, and a folder without it is emptied before use. After it the client loads and writes nothing until `connect()`, which fails once another user has the folder.

Only a missing owner file means that the data is nobody's. **A client that cannot read the file does not open**, and leaves everything as it is, because unsent edits are nowhere else. All clients do this. The browser also refuses when it cannot open the folder, cannot read `pending.sbw1`, or finds two owner files that are both damaged. `connect()` rejects with the code `"unreadable"`, a second call tries again, and a clear deletes the data.

The browser first ran such a session without the saved data. That lost edits in another way: the user changed a row again, the server took that, and the next session sent the older edit from the file, which overwrote it. It also gave tabs a host that did not know of the last clear.

Data that version 0.0.3 saved names no owner. The clients delete it and load again, and edits it had not sent are lost.

## Every answer says which groups it covers

One server function decides a caller's groups. The hello, bootstrap, delta, partial, query and aggregate answers all return its result as `syncGroups`. **Only the hello changes what the client holds.** On each connect the client removes every row outside the groups the hello names, drops and reports the edits on those rows, and loads again when it lacks a group.

Every other answer is only compared with that hello:

| The answer covers | The client does |
| --- | --- |
| all groups of the hello, or more | uses the rows |
| fewer groups | throws the answer away and reconnects, with the usual backoff |

So one wrong answer costs a reconnect and removes nothing, and access that really ended is handled by the next hello. The app does not see it: a load that got such an answer waits for the connection being made and asks again. Only after the app disconnected does the load fail, with an error that says to connect. The reconnect also stops the open socket from sending rows of a lost group. `setSyncGroups` reconnects when the copy lacks a requested group, so a group granted later loads at once. A tab that connects does not: one that asks for a group the user lacks would drop the connection of every tab.

A client asks for groups by name, or for `"all"` the user may read, which leaves the field out of the request. An empty list means public rows only, for every caller. A client of `"all"` keeps asking that way, and does not fill in the groups it holds, so an admin also gets the first row of a new group. It loads again when the hello names a group its copy lacks.

A user of `"all"` who gets a group while connected gets its rows with the next hello. Until then an answer may already bring some of them, and these do not follow changes. `setSyncGroups("all")` connects again at once.

An answer must name the same groups whatever it reads. Syncbase Cloud asked only the partition of a query for its groups, so an admin's client took that shorter list for a loss of access. It now asks every partition, except when the request names groups.

The engine decides whether an answer covers enough, whether the copy lacks a group, and which models a bootstrap holds whole. The clients ask it. The browser keeps one list of groups itself: the ones its tabs asked for.

This changes the TypeScript, Bun cluster, Cloud and Rust servers together. Nothing is live, so old clients and saved copies get no upgrade path.

## Every connection repairs in the same way

A connection first says which groups the user has, then brings the copy up to date, and only then delivers live changes. `SyncTransport.connect` gets one function for this, `repair(syncGroups, target?, signal?)`, which a transport calls on every connection, also one it reopens itself. The host used to have a second way for transports that did not call it (`onReconnect`, `repairsOnConnect`, `resync`), which only the tests used. A transport must now name the groups, so one that knows fewer than the client asked for no longer reconnects forever.

`clear` counts as done only when the files are gone. When the browser refuses to delete one, `clearPersistence()` rejects and the app can call it again. It also rejects while the host of another build keeps the copy. Afterwards a load fails until a tab connects.

## The random tests came first

The simulations before this missed these bugs because they never made the combinations that cause them. They gained five actions (`host-live.fuzz.ts`, "saved data"), and each failed before the redesign:

1. Clear the saved data at any point of a load, a reload or a save.
2. Update the app with a new instant model, or make a partial model instant.
3. Change access between any two answers, including for a single answer.
4. Give the user a group later that the app asked for before.
5. Commit an instant row and a partial row together, and check that no view shows only one.

A later review found that the test server ignored subscriptions, which hid the missed changes of a list. It now sends only what a client subscribed to, through the filter of the real server. A sixth action hands the device to its next user: a clear with drafts and unsent writes around it, a tab that never connected, a new host, and tabs of the last user that stay open.

The kill test (`opfs-kill.fuzz.ts`) also stops the client at every storage write during a clear, an app update and the reload from a server that started over.
