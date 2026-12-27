# Syncbase Docs for macOS

A native SwiftUI + AppKit macOS client for the Syncbase collaborative Docs example ([live web app](https://examples.syncbase.org/docs/)), sharing rooms, rich-text edits, peer carets, comments, commands, and sync-group isolation in real time with the browser.

## What it demonstrates

- **Live collaborative rich text:** Only the page body runs in a local `WKWebView`. It shares Tiptap extensions, the `body` Yjs fragment and prose styles with web Docs. The native toolbar and Format menu follow the selection. While the body has focus, ⌘Z and ⇧⌘Z undo and redo your own edits.
- **Sync-group space isolation:** Switch between **Alice** (all 3 spaces), **Bob** (Handbook + Engineering), and **Carol** (Guest — Company Handbook only; private spaces never sync to the device and guests can comment without editing pages).
- **Local full-text search (`⌘K`):** Queries Syncbase's local full-text postings across `title`, `summary`, and `bodyText` with prefix matching, `_score` ranking, highlighted snippets, and sub-millisecond device timing.
- **Native Swift commands (`publishPage`, `toggleCommentResolved`):** Registered via `SyncbaseClient(config:commands:)` so publishing a page (incrementing `revision`) and resolving/reopening comments apply optimistically and settle against the server's JS handlers. Tested against `examples/docs/command-vectors.json`.
- **CRDT tags (`LwwSet`):** Concurrent tag adds and removes merge via `LwwSet` (`lww_set`).
- **Private AI writing proposals (named overlays):** Stage summary tightening, publication prep, or a follow-up subpage inside a private Syncbase named overlay, preview the diff inline, and promote or discard cleanly.

## Build & run

Requires macOS 15+ on Apple silicon, Xcode 16.4+ (Swift 6), Bun and the Blood compiler at build time: run `scripts/install-blood.sh`, then `~/.blood/bin/blood pkg fetch` in `blood/`.

```bash
bun install --frozen-lockfile                   # from the repository root
cd examples/docs/macos
./build.sh                                      # builds ./build/Syncbase Docs.app
./build.sh --run                                # builds and launches the Welcome screen
./build.sh --run --room <room-url> --user bob   # open a hosted room directly as Bob
```

`./build.sh` links `libsyncbase_ffi.a` statically and packages the lockfile, icon and offline editor (`Contents/Resources/Editor`). It ad-hoc signs the app with the hardened runtime and the network client entitlement. For distribution, sign with Developer ID using the same entitlements and notarize the app. WebKit needs no JIT entitlement in the host process.

For SwiftPM development, run `./build.sh --editor-only` after changing the editor sources. The unbundled executable and WebKit test load `build/Editor/editor.html` directly. Neither mode needs a dev server or CDN.

`DocsStore` owns the only sync connection. It sends the selected row's Yjs updates to WebKit and writes local updates as `crdtUpdate` mutations. It reads the merged live body through the engine for search and Writing Assistant. `createYjsAwareness` passes selections through the native client on `docs-page:<pageId>`. Private previews load a separate read-only document and publish no cursors.

Launch flags:
- `--room <url>`: open a room URL (or room ID) on launch
- `--user <alice|bob|carol>`: choose persona
- `--page <pageId>`: open a specific page on launch
- `--appearance <light|dark>`: override system appearance

## Tests

```bash
# From the repository root. The WebKit round-trip test skips without a built editor.
./examples/docs/macos/build.sh --editor-only
./scripts/test-swift.sh

# Regenerate or verify JS command vectors
bun run --cwd examples/docs vectors -- --check

# Live end-to-end Swift test against examples.syncbase.org/docs/
SYNCBASE_LIVE=1 swift test --package-path examples/docs/macos \
  -Xlinker "-L$PWD/target/ffi/dev" -Xlinker -lsyncbase_ffi -Xlinker -rpath -Xlinker "$PWD/target/ffi/dev"
```
