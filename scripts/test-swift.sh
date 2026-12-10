#!/usr/bin/env bash
# Build `syncbase-ffi` as a macOS dylib and run the SwiftPM `SyncbaseTests`
# suite linked against it. Pass `--ephemeral` to use temporary Cargo & SwiftPM
# build directories and remove them on exit.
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

cargo build --manifest-path "$ROOT/Cargo.toml" -p syncbase-ffi -j 2
LIB_DIR="$TARGET_DIR/debug"

if [[ ! -f "$LIB_DIR/libsyncbase_ffi.dylib" ]]; then
  echo "Expected $LIB_DIR/libsyncbase_ffi.dylib" >&2
  exit 1
fi

SWIFT_ARGS=(
  test
  --package-path "$ROOT/packages/swift"
  -j 1
  -Xlinker "-L$LIB_DIR"
  -Xlinker -lsyncbase_ffi
  -Xlinker -rpath
  -Xlinker "$LIB_DIR"
)
if [[ -n "$SWIFT_SCRATCH" ]]; then
  SWIFT_ARGS+=(--scratch-path "$SWIFT_SCRATCH")
fi

swift "${SWIFT_ARGS[@]}"
