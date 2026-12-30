# How syncbase works

> Markdown twin of {{origin}}/architecture. API reference: {{origin}}/docs.md

Every device keeps a copy of the data. One sequencer per workspace keeps the copies in step.

syncbase puts a real database inside your app, so screens open and edits apply without waiting for a server. Behind it, one small process per workspace, the sequencer, puts everyone's changes into a single numbered order, and plain files in a storage bucket keep them. This page explains each part in plain words by following one issue in a team's issue tracker.

The example: workspace `acme`, issue ISS-42 "Fix checkout on Safari" (team eng, project 42, last change #18,231).

| Who | Device | May see |
| --- | --- | --- |
| Alice | a browser tab | team eng and her own private rows |
| Bob | his phone | team eng |
| Builder | an AI agent in a server process | project 42 only |

## 01 — The big picture: four parts, and each has one job

```
devices (one copy each)  ── their changes ──────────────▶  fan-out  ── changes to check ──▶  sequencer  ── saves as files ──▶  storage
Alice, Bob, Builder      ◀── everyone's changes, in order ──        ◀── numbered changes ──
```

| Part | Job | In plain words |
| --- | --- | --- |
| The local copy | Lives in your app | The same database engine, written in Blood, runs inside the browser tab, the phone app and the agent's process. Screens read from it and edits land in it first, so nothing on screen waits for the network. |
| Fan-out | Delivers | Holds one live connection per device and forwards each change, but only to the devices allowed to see it. It decides nothing about the data. |
| The sequencer | Decides the order | One per workspace. It checks every change and gives it the next number: #1, #2, #3. Devices apply changes in number order, which is why they all end up with the same data. |
| Storage | Keeps the data | Ordinary files in a storage bucket: Cloudflare R2, or any service that speaks the S3 protocol. There is no database server to install, back up or tune. |

The one rule: **every change gets a number, and every device applies changes in number order.** The rest of this page is that rule applied to edits, conflicts, working offline and storage.

## 02 — One change, start to finish

Alice renames an issue. Her screen changes at once, and Bob's follows one round trip later.

| Step | What happens | When |
| --- | --- | --- |
| 1. Alice types the new title | The edit lands in her local copy and the screen repaints. It is marked *pending*: shown, but not yet confirmed. | At once, no network |
| 2. The change goes up | Her app sends the edit over its open connection. Fan-out bundles it with edits from other people and hands the bundle to the sequencer. | One trip up |
| 3. The sequencer checks and numbers it | Is Alice allowed to change this issue? If so, the change becomes #18,232 and goes into the sequencer's own log, so it cannot be lost. | On the server |
| 4. Everyone receives #18,232 | Fan-out sends it to every device that may see this issue. Bob's title updates. Alice's app sees its own change come back and marks it confirmed. | One trip down |
| 5. Later, it is written to files | When enough changes have piled up, the sequencer saves them to the bucket as a new file. No screen waits for this. | In the background |

Steps 2 to 4 together are one round trip to the server. In your code it is two lines:

```tsx
function IssueTitle({ issue }: { issue: Issue }) {
  return (
    <input
      value={issue.title}
      onChange={(e) => {
        issue.title = e.target.value; // 1. the local copy changes, the screen repaints
        void issue.save();            // 2. queued for the server; nothing to wait for
      }}
    />
  );
}
```

`save()` finishes as soon as the edit is in the local copy and queued for sending. Your code never waits for the server and never needs fetch, retry or cache logic.

## 03 — Two edits at the same moment: three rules

Because every change has a number, "who came last" always has one answer, and every device reaches it. That settles most fields. Counters and shared text need more, so each has its own rule. You pick the rule when you declare the field.

### Rule 1 (the default). Plain fields: each field is settled on its own

A save sends only the fields you changed, so edits to different fields are all kept. When two people change the same field, the change with the higher number wins. Engineers call this *last write wins*.

- Alice sets the title (#18,232) while Bob sets the status (#18,233): both are kept.
- Alice sets priority to high (#18,234) while Bob sets it to urgent (#18,235): every copy shows urgent.

Use for titles, statuses, assignees, dates: nearly everything.

```ts
// Alice
issue.title = "Fix checkout on Safari 18";
await issue.save(); // sends { title }

// Bob
issue.status = "doing";
await issue.save(); // sends { status }

// Every copy ends up with the new title and the new status.
```

### Rule 2. Commands: send the action, not the result

A *command* is a small named function such as "add one vote". The sequencer runs it again on the latest confirmed value, so two votes cast at the same moment both count.

- As a plain field: the issue has 7 votes, Alice and Bob both write 8, and one vote is lost.
- As a command: both send "add 1", and every copy ends at 9.

Use for counters, totals, moving an item in a list: anything that reads a value and then writes it.

```ts
import { defineCommand } from "@syncbase/client";

// A command sends the action ("add 1"), never the result ("votes = 8").
export const addVotes = defineCommand<{ by: number }>({
  name: "addVotes",
  model: "Issue",
  apply: ({ model, id, current, payload }) => {
    const votes = current?.fields.votes?.kind === "scalar"
      ? Number(current.fields.votes.value ?? 0) : 0;
    return [{ op: "patch", model, id, fields: { votes: votes + payload.by } }];
  },
});

// Alice and Bob both run this at the same moment. The count ends at 9.
await store.runCommand(addVotes, issue, { by: 1 });
```

The server registers the same command. `apply` must be a pure calculation: no clock, no random numbers, no network.

For a rule only the server can decide, queue a `serverOnly` command offline. The owner runs `defineServerCommand` in isolation, then commits the changes and a private receipt together. A retry of an accepted command returns the same outcome for 7 days by default; a rejected one runs again. The sync cursor counts row events, while `commitPosition` counts every transaction, including a command that changes no row. See [durable receipts]({{origin}}/docs#durable-receipts).

A command can queue a [transactional outbox]({{origin}}/docs#transactional-outbox) job in the same commit. The workspace or scope runs it after storage succeeds. A lease fences stale writes. External calls can repeat, so use a stable provider request ID or reconcile before retrying. A job can also wait for a signed-in client to run it, under the same lease. A job that sends the workspace a summary of its scope, such as a status, can pass `latest: true`. A late job then does not overwrite a newer summary.

### Rule 3. Shared text: every keystroke is kept

A shared text field merges typing from several writers, wherever each one typed. The technical name is a *CRDT* (conflict-free replicated data type): data built so that edits merge the same way on every device, in any order.

Builder appends a sentence while Bob inserts "(iOS too)" in the middle. Every copy reads: "Safari blocks storage access in the payment iframe (iOS too). Fix: request access before the form mounts."

Use for descriptions, comments, and text an agent writes while someone edits it.

```ts
import * as Y from "yjs";
import { crdtField, createYjsCodec, type CrdtFieldController } from "@syncbase/client";

@model({ name: "Issue", loadStrategy: "partial" })
export class Issue extends Model {
  @field({ fullText: true }) accessor title = "";

  // Shared text: every writer's typing is merged, none is overwritten.
  @crdtField(createYjsCodec(Y)) accessor notes!: CrdtFieldController<Y.Doc>;
}

// Builder streams its findings while Bob edits the same text.
const text = issue.notes.doc.getText("notes");
for await (const token of llm.stream(prompt)) {
  text.insert(text.length, token);
}
```

## 04 — Offline and catching up

Offline is not a special mode. Your edits wait, then go back on top of the newest data.

A screen always shows two things added together: the data the sequencer has confirmed, and your own edits that are still pending. When newer confirmed changes arrive, the device takes your pending edits off, applies the new changes in number order, and puts your edits back on top. Engineers call this a *rebase*.

| | title | status | assignee | Confirmed up to |
| --- | --- | --- | --- | --- |
| 1. Bob edits in a tunnel (offline) | Fix checkout on Safari 18 | **done** (Bob's edit, pending) | nobody | #18,237 |
| 2. Missed changes go in, in number order | **Fix checkout on Safari 18 and iOS** (#18,238, Alice) | doing (Bob's edit is set aside for a moment) | **Bob** (#18,239, Builder) | #18,239 |
| 3. Bob's edit goes back on top and is sent | Fix checkout on Safari 18 and iOS | **done** (will become #18,240) | Bob | #18,239 |

Steps 2 and 3 are one operation inside the engine, so Bob's screen goes from 1 straight to 3 and his edit never flickers away. All three edits survive because each touched a different field.

- **Pending edits are saved on the device.** The local copy and the list of pending edits are written to the device's own storage. Close the tab in the tunnel and reopen it later: the edits are still there and are sent when the connection returns. They belong to the signed-in user: another user on the same device never sees or sends them.
- **If the server says no, the screen goes back.** When the sequencer refuses an edit, for example because Bob may not change that issue, the edit is dropped at the next rebase and his screen shows the confirmed value again.
- **Commands are run again, not copied.** A pending "add one vote" is run again on top of the new data. If the count moved from 7 to 12 while Bob was away, his vote makes it 13, not 8.

## 05 — Who sees what

A device receives a row only if it is allowed to see it, and loads it only when a screen needs it.

A row can carry labels called *sync groups*, such as `team:eng` or `proj:42`. Your server issues each person or agent a signed *token* (a JWT) that lists their groups. A device receives rows that share at least one of its groups. Rows without groups are public within the workspace.

| Row and its groups | Alice (`team:eng`, `user:alice`) | Bob (`team:eng`) | Builder (`proj:42`) |
| --- | --- | --- | --- |
| Issue "Fix checkout on Safari" (`team:eng`, `proj:42`) | sent | sent | sent |
| Issue "Dark mode for settings" (`team:eng`) | sent | sent | never sent |
| Alice's private note (`user:alice`) | sent | never sent | never sent |
| Issue "New pricing page" (`team:design`) | never sent | never sent | never sent |

The same check runs on first load, on paging and on live changes. If a public row becomes private, devices that lose access remove it on the live connection or when they catch up. For writing, the sequencer also refuses edits to rows outside the writer's groups, and you can add your own rules in code, such as "only the creator may delete" or "agents cannot approve".

Some data belongs with your rows but not on a device, such as a key or a job's bookkeeping. Mark its model `syncMode: "server-only"` and no device ever receives a row of it, whatever its groups say. Server commands and jobs read and write it. See [Server-only models]({{origin}}/docs#server-only-models).

Syncbase Cloud keeps project metadata in a separate, reserved `__control` workspace. The dashboard subscribes to it with `@syncbase/client`. Only the server writes to it: after an HTTP change or webhook delivery, it compares the project revision and publishes changed or removed rows. The first read also catches up existing projects. Application tokens cannot open this workspace.

```ts
// Loaded whole when the app starts. That is the default, so there is nothing to set.
@model({ name: "Team" })
export class Team extends Model {
  @field() accessor name = "";
}

// A big table: "partial" loads it one page at a time, as screens ask for it.
// A device receives an issue only if its token holds one of these groups.
@model({
  name: "Issue",
  loadStrategy: "partial",
  syncGroups: (i: Issue) => [`team:${i.teamId}`, `proj:${i.projectId}`],
})
export class Issue extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field({ indexed: true }) accessor projectId = "";
  @field({ fullText: true }) accessor title = "";
  @field({ enumValues: ["todo", "doing", "done"] }) accessor status = "todo";
}
```

```ts
// On your own server, after you have checked who is signing in.
import { signSyncbaseToken } from "@syncbase/cf";

const token = await signSyncbaseToken(
  {
    sub: "agent:builder",    // who this is
    workspaceId: "acme",     // which workspace
    syncGroups: ["proj:42"], // what it may read and write
  },
  env.JWT_SECRET,
  { expiresInSeconds: 3600 },
);
```

Being allowed to see a row does not mean downloading it. Each kind of row has a loading rule. Rows load whole unless you set `loadStrategy` on the model:

| `loadStrategy` | What is loaded | Use for |
| --- | --- | --- |
| `"instant"` (the default) | All of it, when the app starts. Every row the device may see is loaded up front, so every query is answered on the device. | Most things: teams, people, labels, projects |
| `"partial"` | A page at a time. The server queries the model's rows in your sync groups and returns one page (100 rows unless you ask for more). The device keeps those rows and runs ordinary row queries locally, including your offline edits. It asks again when server changes can affect the answer. A single row is fetched by id when something opens it. | Lists too long to download whole: issues, messages |
| `"local"` | Nothing is sent anywhere; the row stays in the local copy | Unsent drafts, view settings |

Partial queries send a declarative `QuerySpec` to `/sync/query`, or `/sync/aggregate` for grouped totals. The edge runs the same query engine as the client over indexed segments in object storage and unflushed rows. It can filter, search with BM25 ranking, sort, project fields, page with cursors and group aggregates without downloading the model to the device. Each query reads one model; there are no joins or SQL interface.

Ordinary row queries react locally while the server fills missing rows. Counts and totals start from the server's answer and adjust for changes the client sees. Grouped aggregates and pages ranked by `_score` keep the server's result until refreshed. The host re-fetches an answer when a server batch can change its membership or order; aggregate answers refresh for any change to their model. These are not incrementally maintained server views. Named drafts and queries with their own sync filter read only local rows; `filter(fn)` also runs only on the client and sees one page on partial models. See [Queries]({{origin}}/docs#queries) for the API and loading details.

### Open a session without syncing every message

The workspace syncs session headers. Opening a session attaches its own ordered stream. The host buffers live changes while loading the snapshot and tracks each source's cursor separately. A busy session cannot advance the workspace cursor. All tabs share the same local rows and pending edits.

On reconnect, the owner reports a durable cursor for each partition in `hello_ack`. It also reports the ID of its data, so a client loads everything again from a server that lost its data and started over. The client has 10 seconds from opening the socket to receive that reply, catch up and drain buffered changes. Loading a snapshot or slices does not count against that limit. If repair fails, it retries before sending pending edits. Each page and live batch carries its own evictions. Historical groups and subscription hashes let the server decide which rows a reader gained or lost at that point, even after compaction.

The Worker and Node servers check the scope ACL against each read's requested groups intersected with membership. The TypeScript host serializes group changes and saves a purge with its narrower coverage. The server confirms the reader's groups on every connect, so rows whose access ended while the app was closed leave then, with a report of the unsent edits on them. A new snapshot replaces the saved copy in one write, so a client that closes halfway keeps a complete copy. While the app runs it removes rows only when the server or the app says so; the lists and rows used longest ago leave the replica when the app next starts. It fetches loaded slices again before it replaces a snapshot, and leaves out of a late answer the rows the server took away meanwhile. It fetches missing bases before publishing any part of a page. Even a fresh snapshot must reach the handshake target or the client continues repair.

Every row ID is a UUID, so rows created offline or in different partitions do not clash. Partition keys are immutable. A split by sync group, field or custom rule needs each write to name its partition. The client takes it from the row it holds or from a new row's data, and the partition checks it without a lookup. A write that would move a row fails with `immutable_partition_key`. To transfer an entity, create a new ID in the destination and delete the original. IDs are unique across the workspace. If two partitions share one by mistake, sync continues, readers show the row of the partition whose name sorts first, and the client reports the clash. Each eviction carries its source partition and sequence, so it cannot remove a newer row or another partition's row. A delta fetch ends when its socket closes or after 10 seconds. A snapshot load ends when its socket closes or no data arrives for 10 seconds. Failed repairs trigger a reconnect with backoff. SQLite rejects maintenance writes from retired owners and repairs a stale head from the surviving log on open.

Each scope has a separate storage prefix and owner, a Durable Object or a leased Node replica. On Cloudflare, an app can keep [an object of its own]({{origin}}/docs#your-own-object-in-a-scope) in each scope's Durable Object, for what belongs to the scope but must not sync, such as the sandbox its agent works in. It has private storage, shares the scope's only alarm and ends when the scope is deleted. Client patches use the normal commit queue. Only a leased scope handler can preview text to authorized subscribers. Passing the original `expectedBaseSeq` prevents a retry from previewing on a changed row. The TypeScript and Swift clients match `baseSeq` to the durable row and order previews by `attempt`, then `streamSeq`. Any durable change to the row clears its previews. No preview enters storage.

The Swift client can save scopes on the device, each with its own cursor and unsent writes. A saved session opens from disk before the network replies. The 500 scopes opened last stay there, and any with unsent writes; an older one loads from the server when it is opened. `syncScope` brings a closed scope up to date on disk with one HTTP request and no socket.

A separate search partition indexes changes asynchronously. SQLite records dirty rows with the log; Node owners recover them from delta packs and the log. Search can lag access changes, so opening a result checks access again. `distinctBy` selects one winning hit per session before paging.

## 06 — AI agents

An AI agent is one more device. It can also propose changes instead of making them.

Builder runs the same engine in a server process, connects with its own token, sees only its groups and writes through the same three rules. One extra tool matters when agents and people share data: a *draft* (in the API, an *overlay*), a private layer of edits that sits on top of the confirmed data until a person approves it.

1. Builder writes three proposed edits into a draft, not into the live data. Nothing is sent.
2. Your app lists what the draft would change. Other devices see nothing yet.
3. A person decides. **Approve:** the edits are sent like any others, checked and numbered by the sequencer, and delivered to everyone who may see the issues. **Discard:** they are dropped. Nothing was sent, so there is nothing to undo.

```ts
// A named draft. It sits on top of the confirmed data without copying it.
store.createOverlay("agent:triage");

for (const issue of untriaged) {
  await store.applyLocalToOverlay("agent:triage", {
    op: "patch",
    model: "Issue",
    id: issue.id,
    fields: { priority: rate(issue) }, // "low", "high" or "urgent"
  });
}

// A person looks at the difference, then picks one:
await store.promoteOverlay("agent:triage"); // send the edits like any others
store.discardOverlay("agent:triage");       // or drop them; nothing was sent
```

- **Live activity is shown, never stored.** Cursors, selections and status lines such as "Builder is running tests" are called *presence*. Fan-out passes them to the people who share a group with the sender. They are never saved and they vanish when the sender disconnects.
- **Text appears while the agent writes it.** An agent types into a shared text field (rule 3). Fan-out passes each piece to the other devices straight away, without waiting for the sequencer, which numbers and saves it afterwards.
- **An agent sees only what its token allows.** Give each agent a token with only the groups its task needs. It cannot read or change anything outside them, and your own write rules apply to it like to anyone else.

## 07 — Where the data lives

All the data is plain files in a storage bucket. No database server runs anywhere.

The sequencer keeps the newest changes in a small log of its own. From time to time it saves them to the bucket as a file called a *segment*: a sorted batch of rows that is written once and never edited afterwards.

1. **Log of recent changes** (in the sequencer). Every accepted change, in number order, is written here first.
2. **Small segments** (in your bucket). About every 256 KB, the log is saved as one new file.
3. **Large segments.** When 8 small segments have piled up, they are merged into larger ones of up to about 16 MB each.
4. **Manifest.** A small file that lists which segments are current. Each save and each merge finishes by replacing it in a single step.

- **Why a log first: nothing accepted is lost.** A change is written to the log before anyone is told it was accepted. If the sequencer restarts, it reads the log and carries on. This kind of log is called a *write-ahead log*.
- **Why files never change: safe to cache anywhere.** A file that never changes can be cached close to the user, read by many devices at once, and can never be seen half-written.
- **Why merge: old versions are cleaned up.** Merging keeps the newest value of each field and drops the rest. A marker for a deleted row is kept for 30 days, then removed. Engineers call the merge *compaction*.
- **Why one small list: readers never see a mix.** The manifest is replaced with a conditional write: "replace it only if it is still the version I read". This is called *compare-and-swap*. A reader sees the old list or the new one.

### Opening the app downloads little, then keeps it

A device never downloads the bucket. It asks the server for what its first screen needs, keeps that in its own storage, and from then on asks only for what changed.

| Visit | The server sends | The first screen comes from | Time to first screen |
| --- | --- | --- | --- |
| First visit | The small lists and the pages on screen | The server; the engine then saves it to the device's storage | 647 ms |
| Later visits | Only what changed since | The copy saved on the device | 467 ms |

Times measured in Chrome on a desktop against a workspace of 50,000 issues. In a browser, the device's storage is the browser's private file area (called OPFS).

- **Parts of files, not whole files.** To answer a first load, the server asks the bucket for just the pieces it needs: "bytes 4,000 to 9,000 of this file". That is called a *range request*. One lookup takes a few of them and under 1 MB of memory.
- **One engine for all your tabs.** Open the app in five tabs and they share one engine and one connection, running in a background worker. The tabs stay in step with each other, and each page stays free to draw.
- **The same engine on every platform.** The engine is compiled to WebAssembly for browsers and runs natively behind Swift and Kotlin on phones, under Bun or Node for agents, and under Bun for self-hosted servers. Every copy reads the same file format.

### Attachments go to the bucket without passing the sequencer

Alice attaches a screen recording to ISS-42. Her app uploads the bytes over HTTP to the same bucket, and saves only the file's ID on the issue. That ID is an ordinary field, so it is numbered and delivered like any other edit. Other devices download the bytes only when they need them. A server accepts [files]({{origin}}/docs#files) once you set a size limit.

- **A file is never held whole.** The server passes the bytes on as they arrive, in both directions. An upload that does not say its length is stored in pieces of 8 MB, with one piece in memory at a time.
- **Over 16 MB, a file goes in parts.** Cloudflare refuses a request that is too large, 100 MB on its smaller plans. The client sends a large file in parts, and the server makes them one file without copying them.
- **A reader can ask for a part.** A download answers a range request, so a video player can start before the whole file is there and can jump ahead.
- **Private until you share it.** Only the uploader can read a file, unless it was uploaded with sync groups. A signed link lets anyone who has it read that one file, for an hour at most.

## 08 — Running it

Run it on Cloudflare, or on your own machines over any S3-style bucket. The four parts and the files in the bucket are the same in both setups; only the host differs. On Cloudflare, fan-out and the sequencer are *Durable Objects*: Cloudflare's name for a tiny server with its own storage that exists exactly once and wakes up when it is needed.

| | On Cloudflare (Workers, Durable Objects, R2) | On your own machines (`syncbase serve`, Bun, one bucket) |
| --- | --- | --- |
| Front door | A Worker. Checks the token, answers first loads from the files and routes live connections. | Any replica. Run the same program on as many machines as you like behind an ordinary load balancer. Any of them accepts any request. |
| Fan-out | A Durable Object. Holds the open connections and sleeps between messages. | Every replica. Each one holds connections and can answer first loads from the files. |
| Sequencer | One Durable Object per workspace. Cloudflare makes sure there is only one, and wakes it when a change arrives. | One replica owns each workspace. The others forward changes to it. An owner lets go of a workspace nobody has used for 60 seconds. |
| If a machine fails | Cloudflare restarts it. The Durable Object comes back with its log and carries on. | Another replica takes over. Each replica renews a small lease file in the bucket every 5 seconds. If it stops for 15 seconds, another replica claims its workspaces and recovers every change that was accepted. |
| Storage | R2, Cloudflare's file storage. | One bucket: AWS S3, Cloudflare R2 or Tigris; RustFS for development and tests. The bucket is the only thing the replicas share: no extra database and no coordination service. |

- **About 1,000 requests a second per workspace.** That is one sequencer. Fan-out packs many edits into one request, and a very busy workspace can be split across several sequencers.
- **The same files either way.** Both setups write the same kinds of files in the same layout. Only the place where the log of recent changes is kept differs.
- **Self-hosting is newer.** The self-hosted cluster is tested against RustFS on every change. Its live test suite has not yet been run against AWS S3 or Cloudflare R2 themselves.

## 09 — What we measured (4 December 2026)

Typing is on screen in 9 ms. The other actions we time are still 1 to 17 ms over our own targets.

The example issue tracker, production build, in Chrome on a desktop with 50,000 issues in the workspace. Each figure is the time from a click or key press until the screen has changed; 95 of 100 tries were at least this fast (p95). The targets are our own: one frame for edits you see under your cursor, two frames for a list that changes.

| Action | Measured | Target | Result |
| --- | --- | --- | --- |
| Typing in a title | 9.0 ms | 16 ms | inside the target |
| Changing a status, until the new status shows | 21.1 ms | 16 ms | 5.1 ms over |
| Switching to another team's list, loaded ahead while the pointer hovers it | 34.3 ms | 33 ms | 1.3 ms over |
| Changing a status, until the row has left a filtered list | 37.2 ms | 33 ms | 4.2 ms over |
| Switching to another team's list, not loaded ahead | 44.6 ms | 33 ms | 11.6 ms over |
| Searching, per key press | 50.1 ms | 33 ms | 17.1 ms over |

A screen that redraws 60 times a second shows a new frame about every 16 ms. Five of the six actions are 1 to 17 ms over target; closing that gap is the open work in this release.

| Also measured in Chrome, 50,000 issues | |
| --- | --- |
| First visit, nothing on the device yet, until the first screen is up | 647 ms |
| Later visit, opened from the copy on the device | 467 ms |
| Frames over 50 ms while 1,000 rows arrive from the server during scrolling | 0 |
| Engine memory in its background worker (the page itself uses 28.5 MB) | 112 MB |

| Inside the engine, 50,000 rows of about 1 KB, typical (median) time | |
| --- | --- |
| Text search, the best 20 results | 0.25 ms |
| A sorted list: the first 50 of 2,500 matching rows | 0.32 ms |
| A count of 2,500 matching rows | 0.007 ms |
| Applying an edit to the local copy | 0.012 ms |

| A text search limited to one sync group, run straight against the files of 100,000 rows | Read | Time |
| --- | --- | --- |
| Everything stored | 429.8 MB | |
| Read by a first search | 2.1 MB (0.5%) | 9.5 ms |
| Read by the same search again | 7.4 KB (0.002%) | 3.5 ms |

The bucket in the search test was a folder on the test machine, so its times contain no network delay. Full reports: [browser](https://github.com/jfrolich/syncbase/blob/main/benchmarks/browser/results/rfc0004-tail.md), [engine](https://github.com/jfrolich/syncbase/blob/main/benchmarks/engine/results/rfc0004-tail-engine.md), [search over a bucket](https://github.com/jfrolich/syncbase/blob/main/benchmarks/search/results/2026-12-04-rfc0004-enc.md).

## 10 — Cheat sheet

| You are building | Use | What you get |
| --- | --- | --- |
| Most of your data (teams, people, labels) | [`@model()`]({{origin}}/docs#model-options), nothing to set | Loaded whole when the app starts, then always there. |
| A list too long to download whole (issues, messages, runs) | [`loadStrategy: "partial"`]({{origin}}/docs#queries) and a query | One page at a time. Your own edits show at once, also offline. |
| Ordinary fields (title, status, assignee) | [`@field()` and `save()`]({{origin}}/docs#field-edits) | Only the changed fields are sent. Edits to different fields are all kept. |
| A counter or a total (votes, usage, stock) | [`defineCommand()`]({{origin}}/docs#commands) | The action runs again on the newest value, so nothing is lost. |
| Text several people type in (descriptions, agent output) | [`@crdtField()`]({{origin}}/docs#crdt-fields) | Everyone's typing is merged, and streams to others as it is written. |
| Attachments (screenshots, recordings, documents) | [`store.files.upload()`]({{origin}}/docs#files) | The bytes go to the bucket. The row keeps only the file's ID. |
| Cursors and "is typing" (also "agent is running tests") | [`useAwareness()`]({{origin}}/docs#presence) | Shown live to people in the same groups. Never stored. |
| Agent changes a person approves (bulk triage, suggested edits) | [`createOverlay()`]({{origin}}/docs#overlays) | A private draft that is promoted or discarded as a whole. |
| Who may see which rows (teams, projects, private rows) | [`syncGroups` and a token]({{origin}}/docs#authorization) | Rows outside a device's groups are never sent to it. |
| Extra rules for writing ("only the creator may delete") | [a write policy]({{origin}}/docs#write-policies) | The sequencer refuses the edit and the writer's screen goes back. |

## 11 — Glossary

| Word on this page | Technical name | Meaning |
| --- | --- | --- |
| Local copy | replica | The database inside your app. Screens read from it and edits land in it first. |
| Workspace | | One team's whole set of data. Each workspace has its own sequencer and its own files. |
| Sequencer | | The one process per workspace that checks each change and gives it the next number. |
| Change number | seq | The position of a change in the workspace's single order. Devices apply changes in this order. |
| Fan-out | | The part that holds the live connections and passes changes to the devices allowed to see them. |
| Pending edit | optimistic write | An edit already on your screen that the sequencer has not confirmed yet. |
| Rebase | | Taking pending edits off, applying newer confirmed changes, and putting the pending edits back on top. |
| Last write wins | LWW | When two edits change the same field, the one with the higher number stays. |
| Command | | A named action such as "add one vote" that is run again on the newest value instead of sending a result. |
| CRDT | conflict-free replicated data type | Data, such as shared text, built so simultaneous edits merge the same way everywhere. |
| Sync group | | A label on a row, such as `team:eng`. A device receives the rows whose groups it holds. |
| Token | JWT | A signed pass from your server that says who is connecting and which groups they hold. |
| Draft | overlay | A private layer of edits on top of the confirmed data, sent only when someone promotes it. |
| Presence | awareness | Live signals such as cursors and "is typing". Passed along, never stored. |
| Segment | | A file of sorted rows in the bucket. Written once and never edited. |
| Write-ahead log | WAL | The sequencer's log of recent changes. A change is written there before it is confirmed. |
| Manifest | | A small file that lists which segments are current. |
| Compare-and-swap | CAS | Replacing a file only if it is still the version you read, so two writers cannot overwrite each other. |
| Compaction | | Merging small segments into larger ones and dropping values that were overwritten. |
| Range request | | Asking for part of a file, such as bytes 4,000 to 9,000, instead of all of it. |
| Durable Object | | On Cloudflare, a tiny server with its own storage that exists exactly once and wakes when needed. |
| WebAssembly | WASM | A way to run compiled code, here the engine, inside a browser. |
| OPFS | origin private file system | A browser's private file area for one website. The local copy is saved there. |
| p95 | 95th percentile | 95 of 100 measurements were this fast or faster. |

## Next

```bash
bun add @syncbase/client @syncbase/react
```

- Quickstart: {{origin}}/docs#quickstart
- API reference: {{origin}}/docs.md
- Live examples: https://examples.syncbase.org
