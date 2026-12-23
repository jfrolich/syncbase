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

Pair with Kotlin `StateFlow` models emitted by `syncbase codegen schema.ts --targets kotlin`.

Every row ID is a UUID in lowercase, as `UUID.randomUUID().toString()` gives.

Not supported yet: partitioned workspaces. The client keeps one cursor and names no partition on its writes.
