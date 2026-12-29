#!/usr/bin/env bash
# Build the native library (`blood/ffi`) for this machine, a Mac or Linux, and run the SwiftPM `SyncbaseTests`
# suite (with real servers for its end-to-end tests: `bun install` first) and
# the Budget Planner's command tests linked against it. Pass `--ephemeral` to use temporary library & SwiftPM
# build directories and remove them on exit. With SYNCBASE_FFI=rust it builds the Rust library
# (`crates/syncbase-ffi`) instead.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
EPHEMERAL=0
for arg in "$@"; do
  case "$arg" in
    --ephemeral) EPHEMERAL=1 ;;
    *) echo "Usage: $0 [--ephemeral]" >&2; exit 2 ;;
  esac
done

export PATH="$HOME/.cargo/bin:$PATH"

CLEANUP_DIRS=()
cleanup() {
  for d in "${CLEANUP_DIRS[@]:-}"; do
    if [[ -n "$d" && "$d" == /tmp/* ]]; then
      rm -rf "$d"
    fi
  done
}
trap cleanup EXIT

if [[ "$EPHEMERAL" -eq 1 ]]; then
  TARGET_DIR="$(mktemp -d /tmp/syncbase-swift-cargo.XXXXXX)"
  SWIFT_SCRATCH="$(mktemp -d /tmp/syncbase-swift-spm.XXXXXX)"
  CLEANUP_DIRS+=("$TARGET_DIR" "$SWIFT_SCRATCH")
  export CARGO_TARGET_DIR="$TARGET_DIR"
else
  TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
  SWIFT_SCRATCH=""
fi

if [[ "${SYNCBASE_FFI:-blood}" == rust ]]; then
  cargo build --manifest-path "$ROOT/Cargo.toml" -p syncbase-ffi -j 2
  LIB_DIR="$TARGET_DIR/debug"
else
  LIB_DIR="$TARGET_DIR/ffi/dev"
  "$ROOT/scripts/build-ffi.sh" --dev "$([[ "$(uname -s)" == Darwin ]] && echo macos || echo linux)" "$LIB_DIR"
fi

if [[ ! -f "$LIB_DIR/libsyncbase_ffi.dylib" && ! -f "$LIB_DIR/libsyncbase_ffi.so" ]]; then
  echo "Expected libsyncbase_ffi shared library in $LIB_DIR" >&2
  exit 1
fi

run_swift_tests() {
  local args=(
    test
    --package-path "$1"
    -j 1
    -Xlinker "-L$LIB_DIR"
    -Xlinker -lsyncbase_ffi
    -Xlinker -rpath
    -Xlinker "$LIB_DIR"
  )
  if [[ -n "$SWIFT_SCRATCH" ]]; then
    args+=(--scratch-path "$SWIFT_SCRATCH/$(basename "$1")")
  fi
  bun "$ROOT/scripts/native-test-server.ts" swift "${args[@]}"
}

run_swift_tests "$ROOT/packages/swift"
run_swift_tests "$ROOT/examples/spreadsheet/macos"
run_swift_tests "$ROOT/examples/docs/macos"
