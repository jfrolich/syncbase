#!/usr/bin/env bash
# Xcode pre-build step: build the Syncbase engine (`blood/ffi`) as a static library where the
# target links it.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../../../.." && pwd)"
OUT="${DERIVED_FILE_DIR:?run from Xcode}/syncbase-ffi"

# Xcode's environment names the SDK and the target of the app; the script finds its own.
unset SDKROOT
export MACOSX_DEPLOYMENT_TARGET=15.0
"$ROOT/scripts/build-ffi.sh" macos "$OUT"
