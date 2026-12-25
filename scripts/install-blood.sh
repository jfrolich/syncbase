#!/usr/bin/env bash
# Installs the Blood compiler that builds `blood/`, at the version and checksum pinned here, as
# `~/.blood/bin/blood`. Does nothing if that version is there. CI and `.agents/setup` run it.
# Blood itself also needs Clang 16 or newer and, for WebAssembly, `wasm-ld` (the package `lld`).
set -euo pipefail

BLOOD_VERSION="0.0.19"
case "$(uname -s):$(uname -m)" in
  Linux:x86_64) TARGET="linux-x86_64" SHA256="1ed9c1a22f26a5de04901a0cd2ac4e5dc86fc74dc1151231d30cc01f88a1b9c8" ;;
  Linux:aarch64) TARGET="linux-arm64" SHA256="248d179c4d42c238a05ab8508b5de2c9ee32782290532274e8056393e46d1e90" ;;
  Darwin:arm64) TARGET="macos-arm64" SHA256="7cbb55dae59d7224e2d1fb1c6a204a4d360105c258f7a8a0e463637ced922128" ;;
  *)
    echo "Blood has no compiler for $(uname -s):$(uname -m)" >&2
    exit 1
    ;;
esac

ROOT="$HOME/.blood"
BIN="$ROOT/bin/blood"
if [[ -x "$BIN" && "$("$BIN" --version | awk '{print $2}')" == "$BLOOD_VERSION" ]]; then
  echo "Blood ${BLOOD_VERSION} is installed: $BIN"
  exit 0
fi
if [[ -e "$BIN" && ! -L "$BIN" ]]; then
  echo "$BIN is another version, which this script did not install: move it away first" >&2
  exit 1
fi

# The layout of Blood's own installer, which can then switch versions.
DIR="$ROOT/toolchains/v${BLOOD_VERSION}"
mkdir -p "$ROOT/toolchains" "$ROOT/bin"
STAGE="$(mktemp -d "$ROOT/toolchains/.stage.XXXXXX")"
trap 'rm -rf "$STAGE"' EXIT
curl --proto '=https' --retry 3 -fsSL -o "$STAGE/blood.tar.gz" \
  "https://github.com/anomalyco/blood/releases/download/v${BLOOD_VERSION}/blood-${BLOOD_VERSION}-${TARGET}.tar.gz"
if command -v sha256sum >/dev/null 2>&1; then
  FOUND="$(sha256sum "$STAGE/blood.tar.gz" | awk '{print $1}')"
else
  FOUND="$(shasum -a 256 "$STAGE/blood.tar.gz" | awk '{print $1}')"
fi
if [[ "$FOUND" != "$SHA256" ]]; then
  echo "The download of Blood ${BLOOD_VERSION} has SHA-256 ${FOUND}, not ${SHA256}" >&2
  exit 1
fi
mkdir "$STAGE/blood"
tar -xzf "$STAGE/blood.tar.gz" -C "$STAGE/blood"
rm -rf "$DIR"
mv "$STAGE/blood" "$DIR"
ln -sfn "toolchains/v${BLOOD_VERSION}" "$ROOT/default"
ln -sfn "../default/blood" "$BIN"
"$BIN" --version
