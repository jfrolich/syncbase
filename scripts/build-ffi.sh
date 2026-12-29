#!/usr/bin/env bash
# Build the native library (`blood/ffi`) that the generated Swift and Kotlin use:
#
#   scripts/build-ffi.sh [--dev] [target] [directory]
#
#   linux         libsyncbase_ffi.so and .a for this machine
#   macos         libsyncbase_ffi.dylib and .a for Apple silicon
#   ios           ios/, ios-sim/ and catalyst/libsyncbase_ffi.a, and SyncbaseFFI.xcframework if
#                 xcodebuild is there; needs Xcode, or BLOOD_IOS_SDK, BLOOD_IOS_SIMULATOR_SDK and
#                 BLOOD_MACCATALYST_SDK
#   android       jniLibs/arm64-v8a/libsyncbase_ffi.so; needs ANDROID_NDK_HOME
#
# Without a target it builds for this machine. Blood has no libraries for Intel Macs, for the
# iOS simulator on them, or for 32-bit and x86-64 Android.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BLOOD="${BLOOD:-$HOME/.blood/bin/blood}"
MODE=--release
if [[ "${1:-}" == --dev ]]; then MODE=--dev; shift; fi
case "$(uname -s)" in Darwin) HOST=macos ;; *) HOST=linux ;; esac
TARGET="${1:-$HOST}"
OUT="${2:-$ROOT/target/ffi/$TARGET}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"

# Any 64-bit x86, as Rust builds for, and not only those with AVX2.
export BLOOD_CPU="${BLOOD_CPU:-generic}"
# The oldest macOS and iOS of `packages/swift/Package.swift`; the default is that of the build machine.
export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-14.0}"
IOS_TARGET=17.0

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
NM=nm

# The functions of `boundary.c` and `exports.c`. Blood exports only its own functions and makes the
# others of a library local, so both kinds of build below add these names.
sed -nE 's/^EXPORT [A-Za-z0-9_]+ ?\*? ?((uni)?ffi_syncbase_ffi_[a-z0-9_]+)\(.*/\1/p' "$ROOT"/blood/ffi/{boundary,exports}.c >"$TMP/names"
HOOKS=(thread_enter thread_leave last_trap_code last_trap_msg cdylib_last_trap)

# check <file> [nm flags]: every name must be there for the host.
check() {
  local file="$1"
  shift
  "$NM" "$@" "$file" 2>/dev/null | sed -nE 's/^.* T _?//p' | sort -u >"$TMP/found"
  if [[ -n "$(sort "$TMP/names" | comm -23 - "$TMP/found")" ]]; then
    echo "$file lacks functions of the interface:" >&2
    sort "$TMP/names" | comm -23 - "$TMP/found" | head -3 >&2
    exit 1
  fi
}

# shared <file> <C compiler> [flags]: the runtime's own symbols get a prefix of ours, so that they
# do not meet those of another Blood library in the same app.
shared() {
  local file="$1" cc="$2"
  shift 2
  mkdir -p "$(dirname "$file")"
  # Blood hands the linker its list of names in a file; `cc.sh` adds ours to it.
  (cd "$ROOT/blood" && FFI_CC="$cc" FFI_NAMES="$TMP/names" BLOOD_CC="$ROOT/blood/ffi/cc.sh" BLOOD_DIRECT_LD=0 \
    "$BLOOD" build syncbase.ffi "$MODE" --rt-prefix syncbase_rt --emit cdylib "$@" -o "$file")
}

# static <file> [flags]: one object with only the interface global, as `--rt-prefix` would make it.
static() {
  local file="$1" flags=() platform h
  shift
  mkdir -p "$(dirname "$file")"
  (cd "$ROOT/blood" && "$BLOOD" build syncbase.ffi "$MODE" --emit staticlib "$@" -o "$TMP/all.a")
  rm -f "$file"
  if [[ "$HOST" == macos ]]; then
    { sed 's/^/_/' "$TMP/names"; printf '_syncbase_rt_%s\n' "${HOOKS[@]}"; } >"$TMP/list"
    for h in "${HOOKS[@]}"; do flags+=(-alias "_blood_$h" "_syncbase_rt_$h"); done
    case "$*" in
      *ios-sim*) platform=(ios-simulator "$IOS_TARGET" "$(xcrun --sdk iphonesimulator --show-sdk-version)") ;;
      *ios*) platform=(ios "$IOS_TARGET" "$(xcrun --sdk iphoneos --show-sdk-version)") ;;
      # Catalyst counts in versions of iOS, which the macOS SDK names apart from its own.
      *maccatalyst*) platform=(mac-catalyst "$IOS_TARGET" "$(plutil -extract SupportedTargets.iosmac.DefaultDeploymentTarget raw "$(xcrun --sdk macosx --show-sdk-path)/SDKSettings.json")") ;;
      *) platform=(macos "$MACOSX_DEPLOYMENT_TARGET" "$(xcrun --sdk macosx --show-sdk-version)") ;;
    esac
    xcrun ld -r -arch arm64 -platform_version "${platform[@]}" -exported_symbols_list "$TMP/list" "${flags[@]}" -all_load "$TMP/all.a" -o "$TMP/syncbase_ffi.o"
    xcrun libtool -static -D -o "$file" "$TMP/syncbase_ffi.o"
    check "$file" -gU
  else
    { cat "$TMP/names"; printf 'blood_%s\n' "${HOOKS[@]}"; } >"$TMP/list"
    for h in "${HOOKS[@]}"; do flags+=(--redefine-sym "blood_$h=syncbase_rt_$h"); done
    ld.bfd -r --force-group-allocation --whole-archive "$TMP/all.a" -o "$TMP/all.o"
    objcopy --keep-global-symbols="$TMP/list" "$TMP/all.o"
    objcopy "${flags[@]}" "$TMP/all.o" "$TMP/syncbase_ffi.o"
    ar rcsD "$file" "$TMP/syncbase_ffi.o"
    check "$file" -g
  fi
}

case "$TARGET" in
  linux)
    shared "$OUT/libsyncbase_ffi.so" "${BLOOD_CC:-clang}"
    check "$OUT/libsyncbase_ffi.so" -D
    [[ "$MODE" == --dev ]] || static "$OUT/libsyncbase_ffi.a"
    ;;
  macos)
    static "$OUT/libsyncbase_ffi.a" --target macos-arm64
    # Blood links a macOS library itself, without `cc.sh`, and would export only its own names.
    xcrun clang -dynamiclib -arch arm64 -Wl,-dead_strip -Wl,-exported_symbols_list,"$TMP/list" \
      -install_name @rpath/libsyncbase_ffi.dylib "$TMP/syncbase_ffi.o" -o "$OUT/libsyncbase_ffi.dylib"
    check "$OUT/libsyncbase_ffi.dylib" -gU
    ;;
  ios)
    static "$OUT/ios/libsyncbase_ffi.a" --target ios-arm64
    static "$OUT/ios-sim/libsyncbase_ffi.a" --target ios-sim-arm64
    static "$OUT/catalyst/libsyncbase_ffi.a" --target maccatalyst-arm64
    if command -v xcodebuild >/dev/null; then
      HEADERS="$ROOT/packages/swift/Sources/CSyncbaseFFI"
      rm -rf "$OUT/SyncbaseFFI.xcframework"
      xcodebuild -create-xcframework \
        -library "$OUT/ios/libsyncbase_ffi.a" -headers "$HEADERS" \
        -library "$OUT/ios-sim/libsyncbase_ffi.a" -headers "$HEADERS" \
        -library "$OUT/catalyst/libsyncbase_ffi.a" -headers "$HEADERS" \
        -output "$OUT/SyncbaseFFI.xcframework"
    fi
    ;;
  android)
    TOOLS="$(echo "${ANDROID_NDK_HOME:?}"/toolchains/llvm/prebuilt/*/bin)"
    NM="$TOOLS/llvm-nm"
    shared "$OUT/jniLibs/arm64-v8a/libsyncbase_ffi.so" "$TOOLS/clang" --target android-arm64
    check "$OUT/jniLibs/arm64-v8a/libsyncbase_ffi.so" -D
    ;;
  *)
    echo "Usage: $0 [--dev] [linux|macos|ios|android] [directory]" >&2
    exit 2
    ;;
esac
echo "$OUT"
