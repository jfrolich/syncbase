# Syncbase Native Kotlin / Android SDK (`packages/kotlin`)

Native Kotlin/Android runtime wrapping the native engine in `blood/ffi` (`SBSEG001` storage + `SBW1` wire codec + Yjs rich-text CRDT) via UniFFI bindings + JNA, paired with OkHttp WebSockets and Kotlin `StateFlow`.

## Building Android JNI libraries

```bash
ANDROID_NDK_HOME=/path/to/ndk scripts/build-ffi.sh android   # target/ffi/android/jniLibs/arm64-v8a
```

There are no libraries for 32-bit or x86-64 Android.

The bindings are generated from `crates/syncbase-ffi`, which declares the same functions. After changing those, regenerate them, then follow [`blood/ffi/README.md`](../../blood/ffi/README.md):
```bash
cargo build -p syncbase-ffi --release
cargo run -p syncbase-ffi --bin uniffi-bindgen -- generate \
  --library target/release/libsyncbase_ffi.so \
  --language kotlin \
  --out-dir packages/kotlin/src/main/kotlin
```

Pair with Kotlin `StateFlow` models emitted by `syncbase codegen schema.ts --targets kotlin`.

## Use

```kotlin
val client = SyncbaseClient(SyncbaseClientConfig.fromLockfile(
    baseUrl = "https://api.example.com",       // the server's root, under which it serves sync/
    lockfileJson = lockfile,                   // the app's syncbase.lock.json
    userId = "alice", token = token,
    syncGroups = listOf("team:eng"),
    storageDir = context.filesDir.resolve("syncbase").path, // omit for a replica in memory
))
client.connect()                               // suspends until the replica is up to date

client.create("Task", UUID.randomUUID().toString(), mapOf("title" to "Ship it"))
client.update("Task", id, mapOf("title" to "Shipped"))
client.runCommand("archive", "Task", id, null)

client.revision.collect {
    show(client.query(JSONObject("""{"model":"Task","sort":[{"field":"title","direction":"asc"}]}""")))
}
```

**Connect.** `connect()` loads the server's state, or only the changes since the saved replica, and throws when that fails. After that the client stays connected and reconnects by itself until `disconnect()` or `close()`. When the server lost its data and started over, the client loads everything again and keeps the unsent writes. `connectionState`, `headSeq`, `partitionSeqs`, `pendingCount`, `rejections`, `idClashes` and `lastError` are `StateFlow`s.

**Sign out.** `clear()` forgets everything saved: the rows, the named overlays, and the unsent writes, which `rejections` reports. The client is offline after it, and nothing loads until `connect()`. Until then it also refuses writes. A `connect()` made while `clear()` runs waits for it. A client is of one user (`userId`): make a new one for the next user, after `clear()`.

**One user per folder.** What a client saves belongs to its `userId`. Opening the same `storageDir` for another user throws `SyncbaseOtherUserException`, and shows and sends nothing of the first one. `SyncbaseClient.clear(storageDir)` deletes what is there, unsent writes included, when no client uses the folder. The server refuses a token of another user than `userId`. An app without sign-in passes one fixed ID.

**Sync groups.** `syncGroups = null`, the default, asks for every group the user has; an empty list for rows without a group only. The server answers every connect with those of `syncGroups` the user has. The client removes the rows of every other group it holds, and loads the rows of a group it lacks. Offline it cannot know that access ended, so the saved rows stay until it connects. A new snapshot replaces the saved replica in one write. When the server started over (it lost its data, or was reset) the client takes the new rows in place of its replica; unsent writes stay.

**Read.** `row(model, id)` and `query(spec)` read the local replica and return plain JSON. `query` takes the web client's `QuerySpec`. `revision` changes whenever the replica does, so read again when it emits.

**Partial models.** `loadSlice(model, index, value)` loads every row whose index has that value and keeps them current. Nothing else of a partial model is loaded, except the rows this client writes, which it follows by ID. A reopened client keeps the slices it had loaded, at most the 200 used last.

**Write.** `create`, `update`, `delete`, `runCommand` and `write(op)` apply at once, also offline, and return the write's `clientEventId`. With `storageDir`, an unsent write survives a killed app and is sent when the client runs again. A client with another `schemaVersion` drops it instead and reports it in `rejections`. The server confirms the write (`pendingCount` drops) or refuses it (`rejections`, and the replica shows the server's value again). Every row ID is a UUID in lowercase, as `UUID.randomUUID().toString()` gives.

**Commands.** The server runs the app's command and its result is the one that commits. A command the lockfile declares with ops shows at once. A `serverOnly` one shows when the server's result arrives.

**Split workspaces.** When the server splits the workspace by sync group, field or its own rule, set `partitionOf` in the config to return a new row's partition from its model, fields and sync groups. An edit takes the partition of the row the replica holds. For a row it does not hold, pass `partition` to `update`, `delete` or `runCommand`; otherwise the call throws `partition_required`.

Not supported yet: on-demand scopes, awareness, live queries and pages the server answers (`/sync/query`), commands ported to Kotlin, changing sync groups on a connected client, and events relayed before they are durable (the client waits until they are).

## Test

```bash
bun install
./scripts/test-kotlin.sh   # builds the engine and the native server, runs the JVM tests, some against real servers (CI: native-kotlin)
```

With `SYNCBASE_FFI=rust` it tests the Rust builds of both, the reference for the Blood ones. `syncbase-server` gives a client the groups its token names; only with `--dev-auth` does it take `syncGroups` from the client.
