# Linear for Mac

A native SwiftUI Mac app of the [Linear example](../), on the [Swift SDK](../../../packages/swift) and the native engine. It opens the same shared room as the web app, https://examples.syncbase.org/linear/ (the Jira workspace: about a million real Jira issues in 18 projects plus three small teams), so edits and presence flow between the Mac and browsers.

- A sidebar of teams with their issue counts (largest first), each team's Active and Backlog views, cycles and projects.
- Issues grouped by status, as a list or a board (⌘1 / ⌘2). Each group asks the server for its first 60 issues, then pages in 200 more at a time as you scroll, from the server's cursor.
- The issue inspector: edit the title, status, priority, assignee (search among 5,000 people) and estimate; read and add comments. Who else has the issue open in the web app shows at the top, and the web app shows this app's user editing it.
- The command menu (⌘K): switch layout, go to a team, project or cycle, move the open issue, and find issues by title or identifier (`SPARK-377` searches Spark).
- Filter (⌘F) by title words or identifier, on the server's full-text index.
- The Issue menu: status ⌥⌘1–5, priority ⌃0–4, assign to me ⇧⌘A, estimate ⌥= / ⌥-, copy identifier ⇧⌘C. Rows and cards also have context menus. Drag a card to another column to change its status, or to another place in its column to reorder it: the card lifts under the pointer, the columns open a gap where it will land, and the board scrolls when you drag to its edge. Esc closes the issue.
- Light and dark mode, following the system, with the web app's indigo as the accent. Status, priority and estimate changes animate in place, rows and cards slide between groups, and groups show placeholders while their first page loads.

## Build and run

You need a Mac with Apple silicon, Xcode 16.4 or later and the Blood compiler: run `scripts/install-blood.sh`, then `~/.blood/bin/blood pkg fetch` in `blood/`.

```bash
cd examples/linear/macos
open LinearMac.xcodeproj    # then Run (⌘R)
```

or from the command line:

```bash
xcodebuild -project LinearMac.xcodeproj -scheme LinearMac -configuration Release -derivedDataPath build build
open build/Build/Products/Release/Linear.app
```

The build's first step compiles the engine (`blood/ffi`) as a static library (`scripts/build-ffi.sh`); the first build takes a minute or two. The app links the Swift package `packages/swift` and bundles the web example's `syncbase.lock.json`, so its schema always matches the web app's.

The app signs in as `marcus` (Marcus Chen). Another user: `open Linear.app --args -user elena`. To regenerate the Xcode project after changing `project.yml`: `brew install xcodegen && xcodegen`.

## What it shows

Teams, users, cycles and projects sync whole at launch (about 2 seconds). Issues are a partial model: a team's first page appears 0.2 to 0.8 seconds after you click it, and nothing else of the million is downloaded. Every group's count is the server's, kept current as you and others move issues between statuses.

Status moves and estimate changes run the native `moveIssueStatus` and `bumpEstimate` commands through `SyncbaseClient(commands:)`, so concurrent updates compose with browser edits. The description is a collaborative rich-text document that the app does not show or edit yet.
