#!/usr/bin/env bash
# Build "Syncbase Docs.app": the Syncbase engine (Rust, linked statically) and
# the SwiftUI app, bundled with the example's lockfile and macOS app icon.
#
#   ./build.sh            # build/Syncbase Docs.app
#   ./build.sh --run      # build, then open it
#   ./build.sh --run --room <url> --user bob   # open a room as someone
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
export PATH="$HOME/.cargo/bin:$HOME/.bun/bin:$PATH"

EDITOR_DIR="$HERE/build/Editor"
mkdir -p "$EDITOR_DIR"
bun build "$HERE/../src/client/macos-editor.ts" \
  --target=browser --format=iife --minify --outfile "$EDITOR_DIR/editor.js"
cp "$HERE/Resources/editor.html" "$HERE/../src/client/rich-text.css" "$EDITOR_DIR/"
if [[ "${1:-}" == "--editor-only" ]]; then exit 0; fi

RUN=0
if [[ "${1:-}" == "--run" || "${1:-}" == "--open" ]]; then RUN=1; shift; fi

cargo build --manifest-path "$ROOT/Cargo.toml" -p syncbase-ffi --release
TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
swift build --package-path "$HERE" -c release -Xlinker "$TARGET_DIR/release/libsyncbase_ffi.a"

APP="$HERE/build/Syncbase Docs.app"
rm -rf "$APP"
mkdir -p "$APP/Contents/MacOS" "$APP/Contents/Resources"
cp "$(swift build --package-path "$HERE" -c release --show-bin-path)/SyncbaseDocs" "$APP/Contents/MacOS/SyncbaseDocs"
cp "$HERE/../syncbase.lock.json" "$APP/Contents/Resources/syncbase.lock.json"
cp -R "$EDITOR_DIR" "$APP/Contents/Resources/Editor"

ICONSET="$(mktemp -d)/AppIcon.iconset"
mkdir -p "$ICONSET"
for s in 16 32 128 256 512; do
  sips -z $s $s "$HERE/Resources/AppIcon-1024.png" --out "$ICONSET/icon_${s}x${s}.png" >/dev/null
  sips -z $((s * 2)) $((s * 2)) "$HERE/Resources/AppIcon-1024.png" --out "$ICONSET/icon_${s}x${s}@2x.png" >/dev/null
done
iconutil -c icns "$ICONSET" -o "$APP/Contents/Resources/AppIcon.icns"
rm -rf "$(dirname "$ICONSET")"

cat > "$APP/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleName</key><string>Syncbase Docs</string>
  <key>CFBundleDisplayName</key><string>Syncbase Docs</string>
  <key>CFBundleIdentifier</key><string>org.syncbase.examples.docs</string>
  <key>CFBundleExecutable</key><string>SyncbaseDocs</string>
  <key>CFBundleIconFile</key><string>AppIcon</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>1.0</string>
  <key>CFBundleVersion</key><string>1</string>
  <key>LSMinimumSystemVersion</key><string>15.0</string>
  <key>LSApplicationCategoryType</key><string>public.app-category.productivity</string>
  <key>NSHighResolutionCapable</key><true/>
  <key>NSPrincipalClass</key><string>NSApplication</string>
</dict>
</plist>
PLIST

codesign --force --options runtime --entitlements "$HERE/Resources/Docs.entitlements" --sign - "$APP" >/dev/null
echo "Built $APP"

if [[ "$RUN" -eq 1 ]]; then
  open -n "$APP" --args "$@"
fi
