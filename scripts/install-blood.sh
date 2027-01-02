#!/usr/bin/env bash
# Installs the Blood compiler that builds `blood/`, at the version and checksum pinned here, as
# `~/.blood/bin/blood`. Does nothing if that version is there. CI and `.agents/setup` run it.
# Blood itself also needs Clang 16 or newer (18 or newer, or Xcode 16.4, for 64-bit ARM) and, for WebAssembly,
# `wasm-ld` (the package `lld`).
set -euo pipefail

BLOOD_VERSION="0.0.30"
case "$(uname -s):$(uname -m)" in
  Linux:x86_64) TARGET="linux-x86_64" SHA256="634709a5df3dcea0b6922ad6d48c426cfe92987f1457c4a13e678ab4915cf1ab" ;;
  Linux:aarch64) TARGET="linux-arm64" SHA256="db755c912a1de54152ba1cb7bebcc0cf7266356416df4f29e650df3bae96a387" ;;
  Darwin:arm64) TARGET="macos-arm64" SHA256="302e8fa1c7cdf15822870f8c4577eb7fd1f4796f06beedba6f545f2ac55007ed" ;;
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
