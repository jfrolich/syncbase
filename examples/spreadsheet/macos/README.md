# Budget Planner for macOS

The spreadsheet example (the FY2026 Budget Planner) as a native SwiftUI Mac app. It runs the Syncbase engine on the device through the Swift SDK (`packages/swift`, on the native engine in `blood/ffi`) and syncs with the same hosted rooms as the web app at https://examples.syncbase.org/spreadsheet/, so a cell edited on the Mac shows up in the browser and the reverse.

## Build and run

On macOS 15 or later on Apple silicon, with Xcode 16.4 or later and the Blood compiler (run `scripts/install-blood.sh`, then `~/.blood/bin/blood pkg fetch` in `blood/`):

```bash
cd examples/spreadsheet/macos
./build.sh --run
```

`build.sh` builds the engine in release mode, links it statically into the app, and writes `build/Budget Planner.app` with the example's `syncbase.lock.json` inside. Without `--run` it only builds.

The app opens on a welcome screen: **New Budget Room** gets a freshly seeded room from `/spreadsheet/`, or paste a room link from the web app (File > Open Room…, ⌘O). To open a room directly:

```bash
./build.sh --run --room https://examples.syncbase.org/spreadsheet/r/<room>/ --user marcus --appearance dark
```

`--user` picks who you plan as (`jaap`, `elena`, `marcus`, `priya`), as `?user=` does on the web. To see the sync, open the same room in a browser as someone else (the sidebar's "Open as …" button does that).

## What it does

- The grid of line items by quarter, with line and column totals, the KPI strip, and departments and status in the sidebar (each a query on the replica).
- Spreadsheet keys: arrows move, Return or typing edits, Tab and Return commit and move, Escape cancels, Space opens a pop-up cell, `[` `]` add ±1,000, Delete clears a quarter, ⇧Return shows the line's notes and comments, `/` or ⌘F searches.
- Each cell is its own field write, so two people editing different cells of one line both keep their edit.
- Comments and notes in the inspector (⌥⌘I). Comments are a partial model: the app loads the workbook's slice of them from the server and follows it live.
- Others' selected cells, in their color with their name, and yours in the web app (the same awareness frames as the web).
- What-if scenarios staged in a named overlay, previewed over the live numbers, then committed (⌘↩) or discarded.
- Work Offline (⇧⌘O): edits keep applying and replay on reconnect.

## Differences from the web app

`+5k`, `10%`, `[`/`]` and status changes run the app's commands (`adjustQuarter`, `scaleRow`, `setRowStatus`), as on the web, so two people nudging the same cell at once both keep their nudge. The app registers Swift ports of them (`Sources/BudgetCommands`) to show the result at once; the server runs the JS and its result settles each write. The what-if scenarios stage the same commands in the overlay. Totals are summed in Swift; the SDK's queries have no aggregates.

`swift test` checks the ports against `../command-vectors.json`, which `bun run vectors` writes from the JS commands (`bun run vectors --check` fails when it is stale). Link the engine as `scripts/test-swift.sh` does: `L=$PWD/../../../target/ffi/dev; swift test -Xlinker -L$L -Xlinker -lsyncbase_ffi -Xlinker -rpath -Xlinker $L` after `../../../scripts/build-ffi.sh --dev macos ../../../target/ffi/dev`. `SYNCBASE_LIVE=1` adds a two-client test against a fresh hosted room.
