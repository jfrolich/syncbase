# Syncbase Native Kotlin / Android SDK (`packages/kotlin`)

Native Kotlin/Android runtime wrapping the precompiled Rust `syncbase-ffi` core (`SBSEG001` storage + `SBW1` wire codec + `yrs` rich-text CRDT) via UniFFI + JNA, paired with OkHttp WebSockets and Kotlin `StateFlow`.

## Building Android JNI libraries

```bash
cargo build -p syncbase-ffi --release --target aarch64-linux-android
cargo build -p syncbase-ffi --release --target x86_64-linux-android
```

Regenerate Kotlin UniFFI bindings from any built library:
```bash
cargo run -p syncbase-ffi --bin uniffi-bindgen -- generate \
  --library target/release/libsyncbase_ffi.so \
  --language kotlin \
  --out-dir packages/kotlin/src/main/kotlin
```

## Syncing

```kotlin
val client = SyncbaseClient(
    SyncbaseClientConfig(
        baseUrl = "https://sync.example.com",
        schemaJson = schemaJson,
        userId = "ada",
        token = syncToken,
        storageDir = "${context.filesDir}/syncbase",
    ),
)
client.connect() // loads the server's state, then stays connected
client.mutate("""{"op":"put","model":"Issue","id":"1","fields":{"title":{"t":"String","v":"Hello"}},"sync_groups":["team"]}""")
client.revision.collect { render(client.scanModelRaw("Issue")) }
```

- `connect()` throws if the first connection fails. A connection that is lost later is made again,
  with a growing wait (`reconnectBaseDelayMs`), until `close()`. If the server asks for a newer
  schema (status 426), the client stops and sets `lastError`.
- `mutate` changes the replica at once. Writes made without a connection are sent with the next one;
  they are kept in memory only. `pendingCount` counts those the server has not confirmed.
- `rejections` lists the writes that the server refused. The replica then shows the server's value.
- Rows that leave the user's sync groups are removed from the replica.
- `syncGroups` matters only for a server with `--dev-auth`; otherwise the token names the groups.
- Rows of models with `loadStrategy: "partial"` arrive by subscription (`subscribe`) as they change.
  Unlike the Swift client, this one has no calls to load a slice, and none for typed queries,
  commands or awareness.

## Tests

`scripts/test-kotlin.sh` builds the library and `syncbase-server`, and runs the tests against both.
With `SYNCBASE_FFI=blood` it uses the Blood ports.

## Generated models

Pair with Kotlin `StateFlow` models emitted by `syncbase codegen schema.ts --targets kotlin`.
