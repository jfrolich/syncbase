# Syncbase Canvas for macOS

A native SwiftUI Mac app for the [canvas example](../), built on the Syncbase Swift SDK (`packages/swift`) and the native engine (`blood/ffi`). It opens the same hosted rooms as the web app at <https://examples.syncbase.org/canvas/>, so a board edited in the browser and on the Mac is one board: stickies, cards, frames, connectors, text, colors, +1 votes, layer order, cursors and selections sync both ways.

## Build and run

You need macOS 14.4 or later, Xcode 16.4 or later on Apple silicon, and the Blood compiler: run `scripts/install-blood.sh`, then `~/.blood/bin/blood pkg fetch` in `blood/`.

```bash
cd examples/canvas/macos
./build.sh --open
```

`build.sh` builds the engine as a static library (`scripts/build-ffi.sh macos`), builds the app with SwiftPM and assembles `build/Syncbase Canvas.app`. To work on it in Xcode, build the engine once, then open the package:

```bash
../../../scripts/build-ffi.sh macos
open Package.swift          # Xcode: Product ▸ Run
```

The first window offers **New Board** (a fresh seeded room) or a pasted room link such as `https://examples.syncbase.org/canvas/r/20261210-abcdefgh/`. Open the same link in a browser to watch both edit the board. The app can also open a room at launch:

```bash
"build/Syncbase Canvas.app/Contents/MacOS/SyncbaseCanvas" --room <room-url> --user ada
```

**Appear as** (in the first window and in Settings) picks the demo person others see, as `?user=` does on the web; it defaults to Ben.

## Using it

| Action | How |
| --- | --- |
| Pan, zoom | Two-finger scroll; pinch or ⌘-scroll; two-finger double-tap; ⌘= ⌘- ⌘0; ⌘1 or ⇧1 zooms to fit |
| Tools | Toolbar, or V select, H hand, S sticky, C card, F frame, L connector; hold Space to pan |
| Add | Double-click the board, click with a tool, or right-click ▸ Add |
| Edit text | Double-click a node or press Return; others see it as you type; Esc, ⌘Return or clicking away saves |
| Move, resize, select | Drag nodes (a frame carries what is inside it), drag corner handles, drag a marquee, ⇧-click |
| Arrange | ] and [, Arrange ▸ Bring to Front ⌥⇧⌘F, Send to Back ⌥⇧⌘B, Align, arrow keys nudge (⇧ for 10) |
| Vote | Click a sticky's +1 pill (again to take it back) |
| AI layout | Toolbar ✨, Arrange ▸ Ask AI to Lay Out, or the inspector with 2+ items selected; P compares with the live board, Return accepts, Esc discards |

The sidebar lists who is on the board and outlines the frames and notes; the inspector edits the selection, a connector, or the board's title and background, and shows the sync state.

The board is drawn with Core Animation (`CanvasView.swift`, `CanvasLayers.swift`): nodes sit in one layer whose transform is the camera, so panning and zooming move a single matrix, and a display link glides the camera, remote cursors, other people's moves and AI proposals with springs. A node's selection ring is one of its own sublayers, so it moves, tilts and resizes with the node.

## How it uses Syncbase

`BoardModel.swift` holds a `SyncbaseClient` for the room (`syncGroups: ["board:main"]`, the example's `syncbase.lock.json` bundled in the app):

- `liveQuery` of `CanvasNode` and `Connector` rows where `boardId = main`; the views redraw when a write, a server batch or a peer's change lands.
- `update` / `create` / `delete` for fields. A drag shows its geometry at display rate and writes it at most every 32 ms, as the web app does.
- `addToCounter` for votes (the `pn_counter` CRDT) and the SDK's `FractionalOrder` for the board's `layerOrder`, so concurrent votes and restacks merge.
- `setAwareness` / `peers` on the `board:main` channel with the web app's payload (`{"n","c","x","y","sel"}`), for cursors, selection halos and the facepile.
- The AI layout (`Layouts.swift`, a port of `layouts.ts`) writes its proposal into a named overlay (`createOverlay`, `write(_:inOverlay:)`), reads it back with `rows(_:inOverlay:)`, and `promoteOverlay` applies it or `discardOverlay` drops it.

Arrow-key nudges and Align run the native `nudgeNodes` and `alignNodes` commands through `SyncbaseClient(commands:)`, so concurrent nudges and resizes compose with browser edits. The replica is kept in memory, so the app needs a connection to open a board.
