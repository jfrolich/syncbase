#!/usr/bin/env bash
# Build "Budget Planner.app": the Syncbase engine (Rust, linked statically) and
# the SwiftUI app, bundled with the example's lockfile.
#
#   ./build.sh            # build/Budget Planner.app
#   ./build.sh --run      # build, then open it
#   ./build.sh --run --room <url> --user elena   # open a room as someone
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
export PATH="$HOME/.cargo/bin:$PATH"

RUN=0
if [[ "${1:-}" == "--run" ]]; then RUN=1; shift; fi

cargo build --manifest-path "$ROOT/Cargo.toml" -p syncbase-ffi --release
TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
swift build --package-path "$HERE" -c release -Xlinker "$TARGET_DIR/release/libsyncbase_ffi.a"

APP="$HERE/build/Budget Planner.app"
rm -rf "$APP"
mkdir -p "$APP/Contents/MacOS" "$APP/Contents/Resources"
cp "$(swift build --package-path "$HERE" -c release --show-bin-path)/BudgetPlanner" "$APP/Contents/MacOS/BudgetPlanner"
cp "$HERE/../syncbase.lock.json" "$APP/Contents/Resources/syncbase.lock.json"
cat > "$APP/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleName</key><string>Budget Planner</string>
  <key>CFBundleDisplayName</key><string>Budget Planner</string>
  <key>CFBundleIdentifier</key><string>org.syncbase.examples.budget-planner</string>
  <key>CFBundleExecutable</key><string>BudgetPlanner</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>1.0</string>
  <key>CFBundleVersion</key><string>1</string>
  <key>LSMinimumSystemVersion</key><string>15.0</string>
  <key>LSApplicationCategoryType</key><string>public.app-category.finance</string>
  <key>NSHighResolutionCapable</key><true/>
</dict>
</plist>
PLIST
codesign --force --sign - "$APP" >/dev/null
echo "Built $APP"

if [[ "$RUN" -eq 1 ]]; then
  open -n "$APP" --args "$@"
fi
