#!/usr/bin/env bash
# Build the Blood port of the native library (`blood/ffi`), which the generated Swift and Kotlin
# use in place of `crates/syncbase-ffi`:
#
#   scripts/build-ffi-blood.sh [--dev] [target] [directory]
#
#   linux         libsyncbase_ffi.so and .a for this machine
#   macos         libsyncbase_ffi.dylib and .a for Apple silicon
#   ios           ios/ and ios-sim/libsyncbase_ffi.a, and SyncbaseFFI.xcframework if xcodebuild
#                 is there; needs Xcode, or BLOOD_IOS_SDK and BLOOD_IOS_SIMULATOR_SDK
#   android       jniLibs/arm64-v8a/libsyncbase_ffi.so; needs ANDROID_NDK_HOME
#
# Without a target it builds for this machine. Blood has no libraries for Intel Macs, for the
# iOS simulator on them, or for 32-bit and x86-64 Android: those need the Rust library.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BLOOD="${BLOOD:-$HOME/.blood/bin/blood}"
MODE=--release
if [[ "${1:-}" == --dev ]]; then MODE=--dev; shift; fi
case "$(uname -s)" in Darwin) HOST=macos ;; *) HOST=linux ;; esac
TARGET="${1:-$HOST}"
OUT="${2:-$ROOT/target/blood-ffi/$TARGET}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"

# Any 64-bit x86, as Rust builds for, and not only those with AVX2.
export BLOOD_CPU="${BLOOD_CPU:-generic}"
# The oldest macOS of `packages/swift/Package.swift`; the default is that of the build machine.
export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-14.0}"

# build <kind> <file> [flags]: the runtime's own symbols get a prefix of ours, so that they do
# not meet those of another Blood library in the same app.
build() {
  local kind="$1" file="$2"
  shift 2
  mkdir -p "$(dirname "$file")"
  (cd "$ROOT/blood" && "$BLOOD" build syncbase.ffi "$MODE" --rt-prefix syncbase_rt --emit "$kind" "$@" -o "$file")
}

case "$TARGET" in
  linux)
    build cdylib "$OUT/libsyncbase_ffi.so"
    build staticlib "$OUT/libsyncbase_ffi.a"
    ;;
  macos)
    build cdylib "$OUT/libsyncbase_ffi.dylib" --target macos-arm64
    build staticlib "$OUT/libsyncbase_ffi.a" --target macos-arm64
    ;;
  ios)
    build staticlib "$OUT/ios/libsyncbase_ffi.a" --target ios-arm64
    build staticlib "$OUT/ios-sim/libsyncbase_ffi.a" --target ios-sim-arm64
    if command -v xcodebuild >/dev/null; then
      HEADERS="$ROOT/packages/swift/Sources/CSyncbaseFFI"
      rm -rf "$OUT/SyncbaseFFI.xcframework"
      xcodebuild -create-xcframework \
        -library "$OUT/ios/libsyncbase_ffi.a" -headers "$HEADERS" \
        -library "$OUT/ios-sim/libsyncbase_ffi.a" -headers "$HEADERS" \
        -output "$OUT/SyncbaseFFI.xcframework"
    fi
    ;;
  android)
    build cdylib "$OUT/jniLibs/arm64-v8a/libsyncbase_ffi.so" --target android-arm64
    ;;
  *)
    echo "Usage: $0 [--dev] [linux|macos|ios|android] [directory]" >&2
    exit 2
    ;;
esac
echo "$OUT"
