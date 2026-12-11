# Syncbase Docs for macOS

A native SwiftUI + AppKit macOS client for the Syncbase collaborative Docs example ([live web app](https://examples.syncbase.org/docs/)), sharing rooms, rich-text edits, peer carets, comments, commands, and sync-group isolation in real time with the browser.

## What it demonstrates

- **Live collaborative rich-text (`Y.XmlFragment`):** Native `NSTextView` synced character-by-character with Tiptap/ProseMirror via `YrsXmlFragmentDocument` (headings, paragraphs, bullet & numbered lists, blockquotes, code blocks, and bold/italic/code inline marks), plus bidirectional live peer carets via Yjs relative cursor positions on `docs-page:<pageId>`.
- **Sync-group space isolation:** Switch between **Alice** (all 3 spaces), **Bob** (Handbook + Engineering), and **Carol** (Guest — Company Handbook only; private spaces never sync to the device and guests can comment without editing pages).
- **Local full-text search (`⌘K`):** Queries Syncbase's local full-text postings across `title`, `summary`, and `bodyText` with prefix matching, `_score` ranking, highlighted snippets, and sub-millisecond device timing.
- **Native Swift commands (`publishPage`, `toggleCommentResolved`):** Registered via `SyncbaseClient(config:commands:)` so publishing a page (incrementing `revision`) and resolving/reopening comments apply optimistically and settle against the server's JS handlers. Tested against `examples/docs/command-vectors.json`.
- **CRDT tags (`LwwSet`):** Concurrent tag adds and removes merge via `LwwSet` (`lww_set`).
- **Private AI writing proposals (named overlays):** Stage summary tightening, publication prep, or a follow-up subpage inside a private Syncbase named overlay, preview the diff inline, and promote or discard cleanly.

## Build & run

Requires macOS 15+, Xcode 16+ (Swift 6), and Rust (`cargo`).

```bash
cd examples/docs/macos
./build.sh                                      # builds ./build/Syncbase Docs.app
./build.sh --run                                # builds and launches the Welcome screen
./build.sh --run --room <room-url> --user bob   # open a hosted room directly as Bob
```

`./build.sh` compiles `syncbase-ffi` in release mode, links `libsyncbase_ffi.a` statically (no external dylibs), bundles `examples/docs/syncbase.lock.json` and `AppIcon.icns`, and ad-hoc signs `build/Syncbase Docs.app`.

Launch flags:
- `--room <url>`: open a room URL (or room ID) on launch
- `--user <alice|bob|carol>`: choose persona
- `--page <pageId>`: open a specific page on launch
- `--appearance <light|dark>`: override system appearance

## Tests

```bash
# Command vector tests (Swift vs JS apply) + Swift SDK suite
./scripts/test-swift.sh

# Regenerate or verify JS command vectors
bun run --cwd examples/docs vectors -- --check

# Live end-to-end Swift test against examples.syncbase.org/docs/
SYNCBASE_LIVE=1 swift test --package-path examples/docs/macos \
  -Xlinker "-L$PWD/target/debug" -Xlinker -lsyncbase_ffi -Xlinker -rpath -Xlinker "$PWD/target/debug"
```
