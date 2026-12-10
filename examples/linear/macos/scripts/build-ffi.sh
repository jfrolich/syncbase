#!/usr/bin/env bash
# Xcode pre-build step: build the Syncbase Rust engine (`crates/syncbase-ffi`) as a static
# library for each architecture being built, and combine them where the target links it.
set -euo pipefail
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

ROOT="$(cd "$(dirname "$0")/../../../.." && pwd)"
OUT="${DERIVED_FILE_DIR:?run from Xcode}/syncbase-ffi"
mkdir -p "$OUT"

# Xcode's environment targets the Mac SDK; cargo builds for the host toolchain instead.
unset SDKROOT MACOSX_DEPLOYMENT_TARGET
export MACOSX_DEPLOYMENT_TARGET=15.0

libs=()
for arch in ${ARCHS:-arm64}; do
  case "$arch" in
    arm64) triple=aarch64-apple-darwin ;;
    x86_64) triple=x86_64-apple-darwin ;;
    *) echo "unsupported arch $arch" >&2; exit 1 ;;
  esac
  rustup target add "$triple" >/dev/null 2>&1 || true
  cargo build --manifest-path "$ROOT/Cargo.toml" -p syncbase-ffi --release --target "$triple"
  libs+=("$ROOT/target/$triple/release/libsyncbase_ffi.a")
done
lipo -create "${libs[@]}" -output "$OUT/libsyncbase_ffi.a"
