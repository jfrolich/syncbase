#!/usr/bin/env bash
# Reproducible pinned build of packages/wasm/pkg: the engine in Blood (`blood/wasm`) as a
# WebAssembly module. Its JavaScript, `binding.js`, is written by hand.
#
# Usage:
#   ./scripts/build-wasm.sh           # rebuild packages/wasm/pkg in place
#   ./scripts/build-wasm.sh --check   # rebuild to a temp dir and compare with packages/wasm/pkg
#   ./scripts/build-wasm.sh --check --strict-hash   # also require the same .wasm bytes (or STRICT_WASM_HASH=1)
#
# The bytes depend on the versions of Clang and LLD too, so --strict-hash is for one machine.
#
# --check requires the binding to have the names, arity and types of packages/wasm-rust, and the
# rebuilt .wasm to have the same imports and exports and a size within 5% of the one in pkg,
# if there is one.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BLOOD_VERSION="0.0.19"
BINARYEN_VERSION="123"
# The features of build-wasm-rust.sh, and SIMD, which Blood's library uses. Two passes for size leave room
# under the size of Rust's module for one that inlines: a JavaScript engine interprets each function
# before it compiles it, and then a call costs as much as hundreds of instructions. `-aimfs` and
# `-fimfs` inline functions of up to that size. `-ocimfs` keeps large functions that have one caller
# apart: engines compile a function as a whole, and with all of them in one of 440 KB the first
# queries waited for it.
WASM_FEATURES=(--enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext --enable-mutable-globals --enable-simd)
# At the end functions go in the order of their names: the copies of one generic function then lie
# side by side, where gzip finds them, and it takes an eighth less. `--low-memory-unused` puts an added
# number below 1024 into the load or store: it is right where nothing uses the first 1024 bytes, which
# are here the far end of the stack.
WASM_OPT_FLAGS=(--low-memory-unused -Oz -Oz -O3 -ocimfs 400 -aimfs 20 -fimfs 60 --reorder-functions-by-name "${WASM_FEATURES[@]}")
# Before that, the parts of the allocator (`__blood_wasm_*`) go into the functions that allocate and
# free: each of those called five others. The functions named here stay as they are.
ALLOCATOR_FLAGS=(--no-inline='blood$*' --no-inline='__blood_b*' --no-inline='__blood_d*' --no-inline='__blood_r*' --no-inline='__blood_s*'
  --no-inline='__blood_t*' --no-inline='qfn*' --no-inline='mem*' --inlining -aimfs 3000 "${WASM_FEATURES[@]}")
PKG_DIR="$ROOT_DIR/packages/wasm/pkg"
NAME="syncbase_wasm_bg.wasm"

CHECK_ONLY=0
STRICT_HASH="${STRICT_WASM_HASH:-0}"
for arg in "$@"; do
  case "$arg" in
    --check) CHECK_ONLY=1 ;;
    --strict-hash) STRICT_HASH=1 ;;
    *)
      echo "Unknown argument: $arg" >&2
      exit 1
      ;;
  esac
done

# A multi-threaded wasm-opt is a source of run-to-run differences.
export BINARYEN_CORES=1

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

BLOOD_BIN="${BLOOD_BIN:-$(command -v blood || echo "$HOME/.blood/bin/blood")}"
if [[ ! -x "$BLOOD_BIN" ]]; then
  echo "Blood ${BLOOD_VERSION} is not installed: put it on PATH or name it in BLOOD_BIN" >&2
  exit 1
fi
FOUND="$("$BLOOD_BIN" --version | awk '{print $2}')"
if [[ "$FOUND" != "$BLOOD_VERSION" ]]; then
  echo "Blood ${BLOOD_VERSION} is needed, but $BLOOD_BIN is ${FOUND}" >&2
  exit 1
fi

TOOLS_DIR="${SYNCBASE_WASM_TOOLS_DIR:-/tmp/syncbase-wasm-tools}"
mkdir -p "$TOOLS_DIR"
case "$(uname -s):$(uname -m)" in
  Linux:x86_64) BIN_TARGET="x86_64-linux" ;;
  Darwin:arm64) BIN_TARGET="arm64-macos" ;;
  *)
    echo "Unsupported platform $(uname -s):$(uname -m)" >&2
    exit 1
    ;;
esac
WASM_OPT_BIN="$TOOLS_DIR/binaryen-version_${BINARYEN_VERSION}/bin/wasm-opt"
if [[ ! -x "$WASM_OPT_BIN" ]]; then
  echo "Downloading binaryen version_${BINARYEN_VERSION} (${BIN_TARGET})..."
  curl -fsSL "https://github.com/WebAssembly/binaryen/releases/download/version_${BINARYEN_VERSION}/binaryen-version_${BINARYEN_VERSION}-${BIN_TARGET}.tar.gz" \
    | tar -xz -C "$TOOLS_DIR"
fi

OUT_DIR="$(mktemp -d)"
trap 'rm -rf "$OUT_DIR"' EXIT

echo "Building blood/wasm (wasm32-unknown-unknown --opt z)..."
cd "$ROOT_DIR/blood"
# For size: at `--opt s` the module is larger than Rust's. With an empty store, because one with earlier
# builds in it changes the code that comes out.
"$BLOOD_BIN" --db "$OUT_DIR/db" build syncbase.wasm --target wasm32-unknown-unknown --emit cdylib --opt z --symbols -o "$OUT_DIR/engine.wasm"
"$WASM_OPT_BIN" -g "${ALLOCATOR_FLAGS[@]}" -o "$OUT_DIR/allocator.wasm" "$OUT_DIR/engine.wasm"
"$WASM_OPT_BIN" "${WASM_OPT_FLAGS[@]}" -o "$OUT_DIR/$NAME" "$OUT_DIR/allocator.wasm"

SHA256="$(sha256_of "$OUT_DIR/$NAME")"
SIZE_BYTES="$(wc -c < "$OUT_DIR/$NAME" | tr -d ' ')"

if [[ "$CHECK_ONLY" -eq 0 ]]; then
  mkdir -p "$PKG_DIR"
  cp "$OUT_DIR/$NAME" "$PKG_DIR/$NAME"
  echo "Built packages/wasm/pkg/$NAME (${SIZE_BYTES} bytes, sha256=${SHA256})."
  exit 0
fi

cd "$ROOT_DIR"
bun scripts/check-wasm.ts "$OUT_DIR/$NAME" "$PKG_DIR/$NAME"
if [[ -f "$PKG_DIR/$NAME" ]]; then
  BUILT_SHA="$(sha256_of "$PKG_DIR/$NAME")"
  echo "sha256 in pkg =$BUILT_SHA"
  echo "sha256 rebuilt=$SHA256"
  if [[ "$SHA256" != "$BUILT_SHA" && "$STRICT_HASH" == "1" ]]; then
    echo "WASM drift detected (--strict-hash)!" >&2
    exit 1
  fi
fi
echo "WASM check passed (${SIZE_BYTES} bytes, sha256=${SHA256})."
