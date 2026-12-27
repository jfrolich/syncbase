#!/usr/bin/env bash
# Build "Budget Planner.app": the Syncbase engine (linked statically) and
# the SwiftUI app, bundled with the example's lockfile.
#
#   ./build.sh            # build/Budget Planner.app
#   ./build.sh --run      # build, then open it
#   ./build.sh --run --room <url> --user elena   # open a room as someone
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

RUN=0
if [[ "${1:-}" == "--run" ]]; then RUN=1; shift; fi

MACOSX_DEPLOYMENT_TARGET=15.0 "$ROOT/scripts/build-ffi.sh" macos
swift build --package-path "$HERE" -c release -Xlinker "$ROOT/target/ffi/macos/libsyncbase_ffi.a"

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
