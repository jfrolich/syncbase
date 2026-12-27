#!/usr/bin/env bash
# Reproducible pinned build script for packages/wasm-rust/pkg (syncbase-wasm).
#
# Usage:
#   ./scripts/build-wasm-rust.sh           # rebuild packages/wasm-rust/pkg in place
#   ./scripts/build-wasm-rust.sh --check   # rebuild to a temp dir and compare with packages/wasm-rust/pkg (CI)
#   ./scripts/build-wasm-rust.sh --check --strict-hash   # also require the same .wasm bytes (or STRICT_WASM_HASH=1)
#
# --check requires the generated bindings (syncbase_wasm.js, syncbase_wasm.d.ts,
# syncbase_wasm_bg.wasm.d.ts) to be byte-identical to the committed ones, and the
# rebuilt .wasm to have the same imports and exports and a size within 5% of the
# committed one. The .wasm bytes themselves differ between a macOS arm64 and a
# Linux x86_64 host even with rustc, wasm-bindgen and binaryen pinned, so their
# sha256 is compared only with --strict-hash (same host as the committed build).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WASM_BINDGEN_VERSION="0.2.130"
BINARYEN_VERSION="123"
WASM_OPT_FLAGS=(-O3 --enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext --enable-mutable-globals)

CHECK_ONLY=0
STRICT_HASH=0
if [[ "${STRICT_WASM_HASH:-0}" == "1" ]]; then
  STRICT_HASH=1
fi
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

# Incremental artifacts and a multi-threaded wasm-opt are two sources of run-to-run differences.
export CARGO_INCREMENTAL=0
export BINARYEN_CORES=1

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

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

OUT_DIR="$ROOT_DIR/packages/wasm-rust/pkg"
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

SHA256="$(sha256_of "$OUT_DIR/syncbase_wasm_bg.wasm")"
SIZE_BYTES="$(wc -c < "$OUT_DIR/syncbase_wasm_bg.wasm" | tr -d ' ')"

if [[ "$CHECK_ONLY" -eq 1 ]]; then
  PKG_DIR="$ROOT_DIR/packages/wasm-rust/pkg"
  FAILED=0

  for f in syncbase_wasm.js syncbase_wasm.d.ts syncbase_wasm_bg.wasm.d.ts; do
    if ! cmp -s "$OUT_DIR/$f" "$PKG_DIR/$f"; then
      echo "WASM bindings drift: packages/wasm-rust/pkg/$f differs from a fresh build. Run ./scripts/build-wasm-rust.sh and commit packages/wasm-rust/pkg." >&2
      diff -u "$PKG_DIR/$f" "$OUT_DIR/$f" | head -40 >&2 || true
      FAILED=1
    fi
  done

  # Node is preinstalled on GitHub runners; Bun works as well.
  if command -v node >/dev/null 2>&1; then
    JS_RUNTIME=node
  elif command -v bun >/dev/null 2>&1; then
    JS_RUNTIME=bun
  else
    echo "build-wasm-rust.sh --check needs node or bun to compare WASM imports and exports" >&2
    exit 1
  fi
  if ! "$JS_RUNTIME" -e '
    const fs = require("fs");
    const [committedPath, rebuiltPath] = process.argv.slice(-2);
    const read = (p) => {
      const bytes = fs.readFileSync(p);
      const mod = new WebAssembly.Module(bytes);
      const line = (e) => (e.module === undefined ? "" : e.module + ".") + e.name + ":" + e.kind;
      return {
        size: bytes.length,
        exports: WebAssembly.Module.exports(mod).map(line).sort(),
        imports: WebAssembly.Module.imports(mod).map(line).sort(),
      };
    };
    const committed = read(committedPath);
    const rebuilt = read(rebuiltPath);
    let failed = false;
    for (const kind of ["exports", "imports"]) {
      const missing = committed[kind].filter((e) => !rebuilt[kind].includes(e));
      const added = rebuilt[kind].filter((e) => !committed[kind].includes(e));
      if (missing.length || added.length || committed[kind].length !== rebuilt[kind].length) {
        failed = true;
        console.error("WASM " + kind + " drift: only in committed " + JSON.stringify(missing) + ", only in rebuilt " + JSON.stringify(added));
      }
    }
    const ratio = Math.abs(rebuilt.size - committed.size) / committed.size;
    if (ratio > 0.05) {
      failed = true;
      console.error("WASM size drift: committed " + committed.size + " bytes, rebuilt " + rebuilt.size + " bytes (more than 5%)");
    }
    if (failed) process.exit(1);
    console.log("WASM imports (" + rebuilt.imports.length + ") and exports (" + rebuilt.exports.length + ") match; size " + committed.size + " -> " + rebuilt.size + " bytes");
  ' "$PKG_DIR/syncbase_wasm_bg.wasm" "$OUT_DIR/syncbase_wasm_bg.wasm"; then
    FAILED=1
  fi

  COMMITTED_SHA="$(sha256_of "$PKG_DIR/syncbase_wasm_bg.wasm")"
  echo "sha256 committed=$COMMITTED_SHA"
  echo "sha256 rebuilt  =$SHA256 (${OS}:${ARCH})"
  if [[ "$SHA256" != "$COMMITTED_SHA" ]]; then
    if [[ "$STRICT_HASH" -eq 1 ]]; then
      echo "WASM drift detected (--strict-hash)! Committed=$COMMITTED_SHA Rebuilt=$SHA256" >&2
      FAILED=1
    else
      echo "The .wasm bytes differ, which is expected when the committed build came from another host OS or architecture."
    fi
  fi

  if [[ "$FAILED" -ne 0 ]]; then
    echo "WASM check failed." >&2
    exit 1
  fi
  echo "WASM check passed (${SIZE_BYTES} bytes, sha256=${SHA256})."
else
  echo "Built packages/wasm-rust/pkg/syncbase_wasm_bg.wasm (${SIZE_BYTES} bytes, sha256=${SHA256})."
fi
