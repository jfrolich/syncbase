#!/usr/bin/env bash
# Build "Syncbase Canvas.app": the Rust engine (static library), the SwiftUI app, and the bundle.
#   ./build.sh            # release build into ./build/Syncbase Canvas.app
#   ./build.sh --open     # ...and launch it
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
APP="$HERE/build/Syncbase Canvas.app"
export PATH="$HOME/.cargo/bin:$PATH"

cargo build --manifest-path "$ROOT/Cargo.toml" -p syncbase-ffi --release
swift build --package-path "$HERE" -c release
BIN="$(swift build --package-path "$HERE" -c release --show-bin-path)/SyncbaseCanvas"

rm -rf "$APP"
mkdir -p "$APP/Contents/MacOS" "$APP/Contents/Resources"
cp "$BIN" "$APP/Contents/MacOS/SyncbaseCanvas"
cp "$ROOT/examples/canvas/syncbase.lock.json" "$APP/Contents/Resources/syncbase.lock.json"
ICONSET="$(mktemp -d)/AppIcon.iconset"
mkdir -p "$ICONSET"
for s in 16 32 128 256 512; do
  sips -z $s $s "$HERE/Resources/AppIcon-1024.png" --out "$ICONSET/icon_${s}x${s}.png" >/dev/null
  sips -z $((s * 2)) $((s * 2)) "$HERE/Resources/AppIcon-1024.png" --out "$ICONSET/icon_${s}x${s}@2x.png" >/dev/null
done
iconutil -c icns "$ICONSET" -o "$APP/Contents/Resources/AppIcon.icns"
cat > "$APP/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>CFBundleName</key><string>Syncbase Canvas</string>
    <key>CFBundleDisplayName</key><string>Syncbase Canvas</string>
    <key>CFBundleIdentifier</key><string>org.syncbase.examples.canvas</string>
    <key>CFBundleExecutable</key><string>SyncbaseCanvas</string>
    <key>CFBundleIconFile</key><string>AppIcon</string>
    <key>CFBundlePackageType</key><string>APPL</string>
    <key>CFBundleShortVersionString</key><string>1.0</string>
    <key>CFBundleVersion</key><string>1</string>
    <key>LSMinimumSystemVersion</key><string>14.0</string>
    <key>LSApplicationCategoryType</key><string>public.app-category.productivity</string>
    <key>NSHighResolutionCapable</key><true/>
    <key>NSPrincipalClass</key><string>NSApplication</string>
</dict>
</plist>
PLIST
codesign --force --sign - "$APP" >/dev/null
echo "Built $APP"

if [[ "${1:-}" == "--open" ]]; then open "$APP"; fi
