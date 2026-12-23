#!/usr/bin/env bash
# Build `syncbase-ffi` as a shared library and run the Kotlin JVM test suite
# linked against it via JNA. With SYNCBASE_FFI=blood it builds the Blood port instead.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PATH="$HOME/.cargo/bin:$PATH"

if [[ "${SYNCBASE_FFI:-rust}" == blood ]]; then
  LIB_DIR="$ROOT/target/blood-ffi/dev"
  "$ROOT/scripts/build-ffi-blood.sh" --dev "$([[ "$(uname -s)" == Darwin ]] && echo macos || echo linux)" "$LIB_DIR"
else
  TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
  cargo build --manifest-path "$ROOT/Cargo.toml" -p syncbase-ffi -j 2
  LIB_DIR="$TARGET_DIR/debug"
fi

if [[ ! -f "$LIB_DIR/libsyncbase_ffi.so" && ! -f "$LIB_DIR/libsyncbase_ffi.dylib" ]]; then
  echo "Expected libsyncbase_ffi shared library in $LIB_DIR" >&2
  exit 1
fi

export SYNCBASE_FFI_LIB_DIR="$LIB_DIR"
gradle -p "$ROOT/packages/kotlin" test --info
