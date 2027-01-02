#!/usr/bin/env bash
# Build the native library (`blood/ffi`) as a shared library and run the Kotlin JVM test suite
# linked against it via JNA, with real servers for its end-to-end tests: that of
# `native-test-server.ts` and `syncbase-server`.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"

LIB_DIR="$ROOT/target/ffi/dev"
"$ROOT/scripts/build-ffi.sh" --dev "$([[ "$(uname -s)" == Darwin ]] && echo macos || echo linux)" "$LIB_DIR"
SERVER="$LIB_DIR/syncbase-server"
(cd "$ROOT/blood" && "${BLOOD:-$HOME/.blood/bin/blood}" build server-main --dev -o "$SERVER")

if [[ ! -f "$LIB_DIR/libsyncbase_ffi.so" && ! -f "$LIB_DIR/libsyncbase_ffi.dylib" ]]; then
  echo "Expected libsyncbase_ffi shared library in $LIB_DIR" >&2
  exit 1
fi

export SYNCBASE_FFI_LIB_DIR="$LIB_DIR" SYNCBASE_SERVER="$SERVER"
# Gradle does not see that the library or the server changed: run the tests every time.
bun "$ROOT/scripts/native-test-server.ts" gradle -p "$ROOT/packages/kotlin" test --rerun --info
