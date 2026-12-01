#!/usr/bin/env bash
# Reproducible pinned build script for packages/wasm/pkg (syncbase-wasm).
#
# Usage:
#   ./scripts/build-wasm.sh           # rebuild packages/wasm/pkg in place
#   ./scripts/build-wasm.sh --check   # rebuild to temp dir and verify byte-identical output (CI)
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WASM_BINDGEN_VERSION="0.2.130"
BINARYEN_VERSION="123"
WASM_OPT_FLAGS=(-O3 --enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext --enable-mutable-globals)

CHECK_ONLY=0
if [[ "${1:-}" == "--check" ]]; then
  CHECK_ONLY=1
fi

TOOLS_DIR="${SYNCBASE_WASM_TOOLS_DIR:-/tmp/syncbase-wasm-tools}"
mkdir -p "$TOOLS_DIR"

OS="$(uname -s)"
ARCH="$(uname -m)"

case "${OS}:${ARCH}" in
  Linux:x86_64)
    WB_TARGET="x86_64-unknown-linux-musl"
    BIN_TARGET="x86_64-linux"
    ;;
  Darwin:arm64)
    WB_TARGET="aarch64-apple-darwin"
    BIN_TARGET="arm64-macos"
    ;;
  Darwin:x86_64)
    WB_TARGET="x86_64-apple-darwin"
    BIN_TARGET="x86_64-macos"
    ;;
  *)
    echo "Unsupported platform ${OS}:${ARCH}" >&2
    exit 1
    ;;
esac

WB_BIN="$TOOLS_DIR/wasm-bindgen-${WASM_BINDGEN_VERSION}/wasm-bindgen"
if [[ ! -x "$WB_BIN" ]]; then
  echo "Downloading wasm-bindgen v${WASM_BINDGEN_VERSION} (${WB_TARGET})..."
  mkdir -p "$TOOLS_DIR/wasm-bindgen-${WASM_BINDGEN_VERSION}"
  curl -fsSL "https://github.com/rustwasm/wasm-bindgen/releases/download/${WASM_BINDGEN_VERSION}/wasm-bindgen-${WASM_BINDGEN_VERSION}-${WB_TARGET}.tar.gz" \
    | tar -xz -C "$TOOLS_DIR/wasm-bindgen-${WASM_BINDGEN_VERSION}" --strip-components=1
fi

WASM_OPT_BIN="$TOOLS_DIR/binaryen-version_${BINARYEN_VERSION}/bin/wasm-opt"
if [[ ! -x "$WASM_OPT_BIN" ]]; then
  echo "Downloading binaryen version_${BINARYEN_VERSION} (${BIN_TARGET})..."
  curl -fsSL "https://github.com/WebAssembly/binaryen/releases/download/version_${BINARYEN_VERSION}/binaryen-version_${BINARYEN_VERSION}-${BIN_TARGET}.tar.gz" \
    | tar -xz -C "$TOOLS_DIR"
fi

echo "Building syncbase-wasm (wasm32-unknown-unknown --release)..."
cd "$ROOT_DIR"
CARGO_HOME_DIR="${CARGO_HOME:-$HOME/.cargo}"
RUSTUP_HOME_DIR="${RUSTUP_HOME:-$HOME/.rustup}"
REMAP_FLAGS="--remap-path-prefix=${ROOT_DIR}=/syncbase --remap-path-prefix=${CARGO_HOME_DIR}=/cargo --remap-path-prefix=${RUSTUP_HOME_DIR}=/rustup"
RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }${REMAP_FLAGS}" \
  cargo build -p syncbase-wasm --target wasm32-unknown-unknown --release

OUT_DIR="$ROOT_DIR/packages/wasm/pkg"
if [[ "$CHECK_ONLY" -eq 1 ]]; then
  OUT_DIR="$(mktemp -d)"
  trap 'rm -rf "$OUT_DIR"' EXIT
fi

"$WB_BIN" \
  --target web \
  --out-dir "$OUT_DIR" \
  "$ROOT_DIR/target/wasm32-unknown-unknown/release/syncbase_wasm.wasm"

"$WASM_OPT_BIN" "${WASM_OPT_FLAGS[@]}" \
  -o "$OUT_DIR/syncbase_wasm_bg.wasm" \
  "$OUT_DIR/syncbase_wasm_bg.wasm"

SHA256="$(sha256sum "$OUT_DIR/syncbase_wasm_bg.wasm" 2>/dev/null || shasum -a 256 "$OUT_DIR/syncbase_wasm_bg.wasm" | awk '{print $1}')"
SHA256="${SHA256%% *}"
SIZE_BYTES="$(wc -c < "$OUT_DIR/syncbase_wasm_bg.wasm" | tr -d ' ')"

if [[ "$CHECK_ONLY" -eq 1 ]]; then
  COMMITTED_SHA="$(sha256sum "$ROOT_DIR/packages/wasm/pkg/syncbase_wasm_bg.wasm" 2>/dev/null || shasum -a 256 "$ROOT_DIR/packages/wasm/pkg/syncbase_wasm_bg.wasm" | awk '{print $1}')"
  COMMITTED_SHA="${COMMITTED_SHA%% *}"
  if [[ "$SHA256" != "$COMMITTED_SHA" ]]; then
    echo "WASM drift detected! Committed=$COMMITTED_SHA Rebuilt=$SHA256" >&2
    exit 1
  fi
  echo "WASM reproducible check passed (${SIZE_BYTES} bytes, sha256=${SHA256})."
else
  echo "Built packages/wasm/pkg/syncbase_wasm_bg.wasm (${SIZE_BYTES} bytes, sha256=${SHA256})."
fi
