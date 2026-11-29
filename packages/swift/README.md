# Syncbase Native Swift SDK (`packages/swift`)

Native iOS 17+ / macOS 14+ Syncbase runtime wrapping the precompiled Rust `syncbase-ffi` core (`SBSEG001` storage + `SBW1` wire codec + `yrs` rich-text CRDT) via UniFFI, paired with `URLSessionWebSocketTask` and Swift 6 `@Observable`.

## Building the native XCFramework

```bash
cargo build -p syncbase-ffi --release --target aarch64-apple-ios
cargo build -p syncbase-ffi --release --target aarch64-apple-ios-sim
cargo build -p syncbase-ffi --release --target aarch64-apple-darwin
```

Regenerate Swift UniFFI bindings from any built library:
```bash
cargo run -p syncbase-ffi --bin uniffi-bindgen -- generate \
  --library target/release/libsyncbase_ffi.dylib \
  --language swift \
  --out-dir packages/swift/Sources/SyncbaseFFI
```

Pair with Swift `@Observable` models emitted by `syncbase codegen schema.ts --targets swift`.
