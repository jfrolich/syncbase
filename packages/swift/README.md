# Syncbase Swift SDK (`packages/swift`)

A native iOS 17+ / macOS 14+ Syncbase client. The engine (`blood/ffi`, through UniFFI bindings) holds the local replica; the client syncs it with a Syncbase server over HTTP and a WebSocket the way `@syncbase/client` syncs a browser, so a Swift app and the web app share the same rooms, writes and cursors. Reads are observable (`@Observable`), so SwiftUI views redraw when synced data changes.

## SwiftUI in one screen

```swift
import Syncbase
import SwiftUI

let boardId = "b65d8920-62e3-598e-8222-23179f08ca57" // the board's row ID, a UUID

/// A model is a `Decodable` struct of the fields you read (plus `id`).
struct CanvasNode: SyncbaseModel {
    static let modelName = "CanvasNode"
    let id: String
    var x: Double
    var y: Double
    var text: String
}

@main
struct CanvasApp: App {
    @State private var client = try! SyncbaseClient(config: SyncbaseClientConfig(
        baseURL: URL(string: "https://examples.syncbase.org/canvas/r/my-room/")!,
        lockfile: try! Data(contentsOf: Bundle.main.url(forResource: "syncbase.lock", withExtension: "json")!),
        userId: "ada",
        syncGroups: ["board:\(boardId)"]
    ))

    var body: some Scene {
        WindowGroup {
            BoardView(client: client).task { try? await client.connect() }
        }
    }
}

struct BoardView: View {
    let client: SyncbaseClient
    @State private var nodes: SyncbaseLiveQuery<CanvasNode>

    init(client: SyncbaseClient) {
        self.client = client
        _nodes = State(initialValue: client.liveQuery(
            CanvasNode.self,
            SyncbaseQuery(CanvasNode.self).where("boardId", .string(boardId)).orderBy("y")
        ))
    }

    var body: some View {
        List(nodes.items) { node in
            HStack {
                Text(node.text)
                Spacer()
                let votes = (try? client.row("CanvasNode", node.id)?.pnCounter("votes").value) ?? 0
                Button("+1 (\(votes))") {
                    _ = try? client.addToCounter("CanvasNode", id: node.id, field: "votes")
                }
            }
        }
        .overlay { if nodes.isLoading { ProgressView() } }
        .toolbar { Text(client.pendingCount == 0 ? "Saved" : "Saving…") }
    }
}
```

Bundle the example's `syncbase.lock.json` with the app: the config reads the schema, its version and each model's sync group templates from it, as `resolveSchema({ lockfile })` does on the web.

## API

`SyncbaseClient` is `@MainActor @Observable`. Every read below is observable.

**Connect.** `connect()` bootstraps (or catches up a saved replica, with `storageDirectory`), then stays connected and reconnects on its own. When the server lost its data and started over, the client loads everything again and keeps the unsent writes. `connectionState`, `headSeq`, `pendingCount` (writes the server has not confirmed), `rejections` (writes it refused, which the replica rolled back) and `lastError` report sync. `baseURL` is the root the server serves `sync/*` under; a hosted example's room is `https://examples.syncbase.org/<app>/r/<room>/`.

**Tokens.** Pass `token`, or `tokenProvider`, a function that gets one from your backend. The client calls it for the first connection, and again when the server refuses the token or ends the connection because it expired. An answer may take 10 seconds. With a fixed `token` the client cannot connect again after it expires.

**Scopes.** The rows of a model with a `scope` are synced by scope, one for each parent row (see [On-demand scopes](https://syncbase.org/docs#on-demand-scopes)). Open the scope of a chat session when its screen appears and close it when it goes:

```swift
let scope = try client.openScope("session:\(session.id)")
let messages = scope.liveQuery(Message.self, SyncbaseQuery(Message.self).orderBy("createdAt"))
// When the screen closes:
client.closeScope("session:\(session.id)")
```

A scope is a `SyncbaseClient` of its own: read, write, run commands and show presence through it, not through the workspace's client. It shares the token, and connects, disconnects and clears with the workspace's client. Rows of a scope show the text a job streams (`ctx.stream`) until the job commits it. After the last `closeScope` the scope disconnects once the server answered its writes, and its memory is free when the app lets go of it.

With a `storageDirectory` per workspace, `openScope` returns with the saved rows ready to read, even before `connect()`. Each scope catches up from its own cursor. The 500 scopes opened last stay on disk, and any with unsent writes; an older one loads from the server when it is opened. On restart the workspace also opens scopes with unsent writes until those writes settle. Without a directory, scopes live only in memory. A server revocation sets `isRevoked` and forgets the scope. If the workspace tells you a closed scope was deleted or access ended, call `try client.forgetScope(key)` to discard its rows and pending writes.

**Scopes in parts.** A scope opens with all its rows, except those of a model whose scope has `load: "partial"`. The server answers the queries of such a model page by page, as for a partial model of the workspace: raise the `limit` of a live query for older rows, or call `loadQuery`. Every change in the scope arrives, also of rows that are not loaded, which stay hidden until they are.

**Closed scopes.** `try await client.syncScope(key)` brings a scope that is not open up to date on disk with one HTTP catch-up, without a connection, so it opens with what the server has now. Call it for the scopes people are likely to open next, for example when a parent row says that its scope changed.

**Rows in memory.** Pass `keepsRowsInMemory: true` to never make the main thread wait for the disk or the engine. The client and its scopes then hold every row in memory:

- `init` and `openScope` return at once. `isLoaded` turns true when the saved rows are there. A replica that cannot open, or is another user's, fails `connect()` and sets `lastError`.
- `row`, `readRow`, `get` and `rows(of: "Message")` answer from memory. Filter and sort them in Swift, or ask `try await client.query(...)`. Live queries refresh in the background.
- A write returns at once and shows a moment later, in order. `try await client.applied()` waits for it. One the engine refuses, such as a malformed ID, is in `rejections` instead of thrown.
- Overlays, `rows(_ query)` and the raw reads still work, but make the caller wait for the engine.

Leave it off for a replica too large to hold in memory.

**Sign out.** `try await client.clear()` forgets everything saved: the rows, the named overlays, the unsent writes, which `rejections` reports, those of its scopes, and the token from `tokenProvider`. The client is offline after it, and nothing loads until `connect()`, which asks for a new token and loads the scopes still open again. Until then it also refuses writes. A `connect()` made while `clear()` runs waits for it. A client is of one user (`userId`): make a new one for the next user, after `clear()`.

**One running app per folder.** On macOS a second running copy of the app cannot open a `storageDirectory` that the first one has: making the client throws `SyncbaseError.inUse` and changes nothing. Show that, or open a client without a `storageDirectory`, which keeps nothing on disk. The lock ends with the process, also after a crash.

**One user per folder.** What a client saves belongs to its `userId`. Opening the same `storageDirectory` for another user throws `SyncbaseError.otherUser`, and shows and sends nothing of the first one. `try SyncbaseClient.clear(storageDirectory: folder)` deletes what is there, unsent writes included, when no client uses the folder. Opening also throws, and changes nothing, while the system does not let the app read the folder, as before the first unlock after a restart: try again later. The server refuses a token of another user than `userId`. An app without sign-in passes one fixed ID.

**Sync groups.** `syncGroups: nil`, the default, asks for every group the user has; `[]` for rows without a group only. The server answers every connect with those of `syncGroups` the user has. The client removes the rows of every other group it holds, and loads the rows of a group it lacks. Offline it cannot know that access ended, so the saved rows stay until it connects. A new snapshot replaces the saved replica in one write. When the server started over (it lost its data, or was reset) the client takes the new rows in place of its replica; unsent writes stay.

**Read.** `liveQuery(Model.self, query)` returns a `SyncbaseLiveQuery`: its `items` (typed), `rows` (`SyncbaseRow`), `total`, `hasMore`, `isLoading` and `error` stay current as writes, server batches and loads change its model. It is `useQuery`: keep it in `@State` while it is shown, and set its `query` to change what it shows (a search, a longer page). `row(model, id)`, `get(Model.self, id:)` and `rows(query)` read once and redraw the view that called them on any change.

**Update by ID.** For a collection you already hold, keep one `let changes = scope.trackChanges()` per reader. Call `changes.take()` once and whenever `scope.revision` changes. Apply the result on the main actor without suspending. If a read fails, rebuild from a snapshot before applying further changes. Dropping the tracker stops tracking.

```swift
let update = changes.take()
if update.reset { // First read, replacement snapshot or clear
    messages = Dictionary(uniqueKeysWithValues: try scope.rows(SyncbaseQuery("Message")).map { ($0.id, $0) })
} else {
    for (id, change) in update.rows["Message"] ?? [:] {
        switch change {
        case .refresh: messages[id] = try scope.readRow("Message", id) // nil removes it
        case .preview(let fields):
            guard let row = messages[id] else { continue }
            messages[id] = SyncbaseRow(model: row.model, id: id,
                fields: row.fields.merging(fields.mapValues(SyncbaseValue.string)) { $1 }, crdtUpdates: row.crdtUpdates)
        }
    }
}
```

This tracks local rows, including optimistic writes, rollbacks, evictions and preview removal. It does not fetch missing rows or maintain filters, sort order or limits. A refresh covers all pending changes to a row, including its latest preview. A preview alone needs no read. The tracker holds pending IDs and preview values, not a second collection of rows.

**Query.** `SyncbaseQuery(Model.self)` builds the web client's `QuerySpec`: `.where(field, value)`, `.filter(.range/.isIn/.prefix/.text/.or/.not ...)`, `.orderBy(field, descending:)`, `.limit(n)` (`.limit(0).withTotal()` is a count), `.withTotal()`, and `.select(fields)`, which reads only those fields of each row locally (a list skips decoding CRDT documents; the replica still loads whole rows).

**Partial models load on demand.** A live query of a partial model (Linear's `Issue`) asks the server for its page (`/sync/query`), loads those rows into the replica, subscribes to the slice its filter names (`teamId = …`, else the model) so they stay current, and reports the server's `total`, which writes that move rows into or out of the query then adjust. Growing `limit` asks only for the next rows, from the server's cursor after the last page. `loadSlice(SyncbaseSlice(model:field:value:))` loads every row of a slice (`/sync/partial-batch`), after which its queries run locally. Nothing else of the model is fetched. A reopened client keeps the slices it had loaded, at most the 200 used last.

**Write.** Every row ID is a UUID in lowercase: `UUID().uuidString.lowercased()`. `create(model, id:, fields:)` (sync groups from the lockfile's templates), `update(model, id:, fields:)`, `delete(model, id:)` and `write(op)` (a web-client `MutationOp` dictionary) apply at once and return the write's `clientEventId`. With `storageDirectory`, an unsent write survives a killed app and is sent when the client runs again. A client with another `schemaVersion` drops it instead and reports it in `rejections`. Values are `SyncbaseValue` literals: `["x": 12.5, "text": "hi", "labels": ["a"]]`.

**Split workspaces.** When the server splits the workspace by sync group, field or its own rule, every write must name its partition. Set `partitionOf` in the config to return a new row's partition from its model, fields and sync groups. An edit takes the partition of the row the replica holds. For a row it does not hold, pass `partition:` to `update`, `delete` or `runCommand`; otherwise the call throws `partition_required`. `idClashes` lists IDs that two partitions share, with the partition shown and the one hidden.

**CRDT fields.** `row.pnCounter("votes")` merges a `pn_counter` field; `addToCounter(model, id:, field:, by:)` adds to this user's slot, as the web's `PnCounterDoc.increment` does, so concurrent votes add up. `row.fractionalOrder("layerOrder")` merges a `fractional_order` field; `moving(id, after:, before:)` returns the state after a move, which a `crdtUpdate` op writes as `encoded()` (`FractionalOrderDoc.moveBetween`). For a list of rows, store a fractional index in an indexed string field instead: `try FractionalOrder.keyBetween(prevKey, nextKey)` is the web's `fractionalKeyBetween`, and `keysBetween(_:_:count:)` its `fractionalKeysBetween`. `row.lwwSet("tags")` merges an `lww_set` field (`adding`/`removing` + `encoded()`, matching `LwwSetDoc`). Other codecs' updates are in `row.crdtUpdates[field]` (`YrsTextDocument` merges plain `Y.Text` updates, and `YrsXmlFragmentDocument` merges Tiptap/ProseMirror `Y.XmlFragment` updates and relative cursor positions).

**Awareness.** `setAwareness(payload, channel:)` publishes this client's presence (the canvas sends `{"n","c","x","y","sel"}` JSON); `peers(channel:)` lists the others', and `awarenessPeers` holds every channel's.

**Commands.** `runCommand(name, model:, id:, payload:)` sends one of the app's commands (the lockfile's `commands`), as the web's `mutate.command` does. The server runs the app's JS and its result is the one that commits. To show the result before the server confirms, port the command to Swift and pass it at open: `SyncbaseClient(config:, commands: [SyncbaseCommand("adjustQuarter") { ctx in [["op": "patch", "model": ctx.model, "id": ctx.id, "fields": [...]]] }])`. The handler gets the row as this replica holds it (`ctx.current`, nil when absent) and the payload, returns client `MutationOp`s, and throws to reject the write. It runs again over each server batch until the write commits, so it must be deterministic and must not call the client. A command the lockfile declares with ops runs those; a `serverOnly` command without a handler is queued with no local effect (the client logs a warning), and shows when the server's result arrives. Keep a port in step with the JS with shared test vectors, as `examples/spreadsheet` does.

**Overlays.** `createOverlay(name:fromOptimistic:)`, then `write(op, inOverlay:)` (a client `MutationOp`, as `write` takes) or `runCommand(..., inOverlay:)` and `rows(query, inOverlay:)` draft changes no one else sees; `promoteOverlay` sends them, `discardOverlay` drops them.

**Engine JSON.** `queryJson`, `aggregateJson`, `explainJson`, the overlay methods (`createOverlay`, `mutateInOverlay`, `promoteOverlay`, ...) and `mutate(opJSON:)` take and return the engine's own serde shapes (`{"t": "I64", "v": 3}` values), as before.

The conversions between the server's JSON (`{seq, kind: "scalar", value}` fields, `{"__u8": [...]}` bytes, client ops) and the engine's live in the engine, in `blood/ffi/client_json.blood` (`engine_rows_from_server`, `engine_batch_from_server`, `client_mutations_from_engine`, `schema_json_from_lockfile`, ...), following `engine-binding.ts` and `host-sync.ts`.

Not supported yet: the speculative relay's rollbacks (`durableSeq`), relayed CRDT updates before they commit (`crdtRelay`), running app commands' JS (port them to Swift; see Commands), changing sync groups on a connected client, and aggregates or explicit cursors in `SyncbaseQuery` (use the engine JSON methods; a live query pages with the server's cursors itself). `syncbase codegen --targets swift` emits models for an older API that this package does not have; write models as `SyncbaseModel` structs.

## Build, test, probe

```bash
./scripts/test-swift.sh          # builds the engine, runs the SwiftPM tests, some against real servers (needs Blood, Bun, `bun install`, and Xcode 16.4 or Swift 6 on Linux; CI: native-swift)
bun run test:blood ffi           # the library against its Rust reference

cd packages/swift
FLAGS="-Xlinker -L../../target/ffi/dev -Xlinker -lsyncbase_ffi -Xlinker -rpath -Xlinker $PWD/../../target/ffi/dev"
swift run $FLAGS SyncbaseProbe canvas --listen 60     # a fresh canvas room; prints web writes and cursors
swift run $FLAGS SyncbaseProbe spreadsheet <room-url>
swift run $FLAGS SyncbaseProbe linear                 # the shared Jira room
```

`SyncbaseProbe` drives the hosted examples through the public API: bootstrap, reads, acked writes, votes, partial loads, and, with `--listen`, other clients' writes and cursors as they arrive.

The bindings are generated from `crates/syncbase-ffi`, which declares the same functions. After changing those, regenerate them, then follow [`blood/ffi/README.md`](../../blood/ffi/README.md):

```bash
cargo build -p syncbase-ffi
cargo run -p syncbase-ffi --bin uniffi-bindgen -- generate --no-format \
  --library target/debug/libsyncbase_ffi.dylib --language swift --out-dir /tmp/gen
cp /tmp/gen/syncbase_ffi.swift Sources/SyncbaseFFI/ && cp /tmp/gen/syncbase_ffiFFI.h Sources/CSyncbaseFFI/
```

For an app, run `scripts/build-ffi.sh macos` for `target/ffi/macos/libsyncbase_ffi.a`, and `scripts/build-ffi.sh ios` for `target/ffi/ios/SyncbaseFFI.xcframework` (devices, the simulator and Mac Catalyst). There are no libraries for Intel Macs or the iOS simulator on them.
