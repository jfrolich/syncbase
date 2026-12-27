#!/usr/bin/env bash
# Build the native library (`blood/ffi`) as a shared library and run the Kotlin JVM test suite
# linked against it via JNA, with real servers for its end-to-end tests: that of
# `native-test-server.ts` and `syncbase-server`.
# With SYNCBASE_FFI=rust it builds the Rust versions of the library and the server (`crates/`) instead.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PATH="$HOME/.cargo/bin:$PATH"

if [[ "${SYNCBASE_FFI:-blood}" != rust ]]; then
  LIB_DIR="$ROOT/target/ffi/dev"
  "$ROOT/scripts/build-ffi.sh" --dev "$([[ "$(uname -s)" == Darwin ]] && echo macos || echo linux)" "$LIB_DIR"
  SERVER="$LIB_DIR/syncbase-server"
  (cd "$ROOT/blood" && "${BLOOD:-$HOME/.blood/bin/blood}" build server --dev -o "$SERVER")
else
  TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
  cargo build --manifest-path "$ROOT/Cargo.toml" -p syncbase-ffi -p syncbase-server -j 2
  LIB_DIR="$TARGET_DIR/debug"
  SERVER="$LIB_DIR/syncbase-server"
fi

if [[ ! -f "$LIB_DIR/libsyncbase_ffi.so" && ! -f "$LIB_DIR/libsyncbase_ffi.dylib" ]]; then
  echo "Expected libsyncbase_ffi shared library in $LIB_DIR" >&2
  exit 1
fi

export SYNCBASE_FFI_LIB_DIR="$LIB_DIR" SYNCBASE_SERVER="$SERVER"
# Gradle does not see that the library or the server changed: run the tests every time.
bun "$ROOT/scripts/native-test-server.ts" gradle -p "$ROOT/packages/kotlin" test --rerun --info
