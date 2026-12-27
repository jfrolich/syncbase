# Hosted examples

One Cloudflare Worker that serves the five example apps at <https://examples.syncbase.org>:
`/linear/`, `/orchestrator/`, `/canvas/`, `/docs/`, and `/spreadsheet/`.

## Layout

- `/<app>/` redirects to a room, `/<app>/r/<room>/`. A room is one workspace: one
  `RoomSequencerDO`, one `RoomFanoutDO` and a prefix in the R2 bucket. Add `?user=bob` to act as
  someone else.
- Linear has one shared workspace (`sharedRoom` in `src/apps.ts`): everyone lands in the same
  room. Where the bucket holds the Jira workspace (below) that is `/linear/r/jira-2/`; without it
  (local development, a deployment of your own) it is the room `<Monday of this week>-2-shared`,
  which starts over every Monday. The other apps give each visitor a room of their own and
  return them to it by cookie. `?new` always opens a fresh private room.
- A room is seeded on first use and deleted after 7 days. The room id carries its creation day,
  so the Worker rejects expired ids without waking a Durable Object.
- A room id also carries a generation (`ROOM_GENERATION` in `src/rooms.ts`). Raise it when an
  example's schema, ids or sync groups change: visitors with a room of the last deploy then get a
  fresh one. The Jira workspace has to be built and uploaded again, under a new name: its index is
  for one schema, and the room answers 502 with any other. `test/rooms.test.ts` fails until both
  are done, and `bun run e2e` checks that the shared workspace answers.
- `/linear/r/jira-2/` is a pinned room (`PINNED_ROOMS` in `src/rooms.ts`): a workspace of a million
  real Jira issues, built with `examples/linear/server/jira` and uploaded to the bucket (below),
  with the Linear seed's own three teams committed on top on first use. It is not reset,
  compacted or deleted here, and takes 20,000 events of visitors' edits on top of the upload.
  Its bootstrap reads the instant models through the index, one query each, and all its reads
  are answered by one `RoomReaderDO` that keeps the index on its disk ("Its reads" below).
- The orchestrator's agent is scripted (`src/agent.ts`). The real drivers spawn local CLIs, which a
  Worker cannot do.

## Durable Object rules

- Calls go one way: client → fan-out → sequencer → fan-out broadcast. A broadcast never calls back.
- No timers and no polling. An idle room with open sockets hibernates.
- One alarm per room, owned by the sequencer, never self-rescheduling: compaction 10 s after a
  commit once a flush has added a second segment, otherwise the room's expiry.

## Commands

```sh
bun run build                 # builds the Vite apps into ./site
bunx wrangler@4 dev --var TEST_HOOKS:1
bun run e2e                   # against http://127.0.0.1:8799
bun run e2e https://examples.syncbase.org --slow
bun run scripts/hibernation.ts https://examples.syncbase.org 60
bun run deploy                # needs wrangler credentials
```

`--slow` adds the idle-silence and compaction checks, `--test-hooks` the room-expiry and
older-format checks (local only), and `--verify-room=/linear/r/<room>` re-reads a room written by
an earlier run.

## The pinned Jira workspace

`load.ts` writes `<out>/store/workspaces/linear-jira-2/` (8 GB in 1,469 objects with the defaults)
and `<out>/workspace.json`. Upload the store's objects under their own keys, the root
`manifest.json` last, and `workspace.json` as `pinned/linear-jira-2/workspace.json` (the room's
sync groups). `wrangler r2 object put syncbase-examples-segments/<key> --file <file> --remote`
does one object; the Cloudflare API's `PUT /accounts/<id>/r2/buckets/<bucket>/objects/<key>`
takes four at a time without trouble.

### Its reads

Every bootstrap, query and partial load of the pinned room is answered by one Durable Object,
`RoomReaderDO` (`src/reader.ts`), created next to the bucket. Demo rooms are small and are read
by the Worker itself.

- **What every query reads is on the reader's disk.** A read from R2 is a round trip of 100 ms
  or more, and a search nobody asked before made four in a row (index keys, posting lists,
  segment footers, rows): 0.3 to 0.7 s. The reader keeps the index files and the segments'
  footers in its SQLite storage, in 64 KB pages (`SqlPageCache` in `@syncbase/runtime`), read in
  the background: 180 MB of the 1.5 GB workspace, on disk a minute after a deploy. A new search
  then makes one round trip, for its rows: 0.1 to 0.23 s.
- **The disk holds no rows.** A Durable Object's storage is billed by the gigabyte and holds
  10 GB, so it is not a second copy of the bucket: a query reads its rows from R2, and the
  reader's memory holds the last 16 MB of them. The index and footers may take up to 7 GB
  (`READER_DISK_BYTES`), about 40 times what this workspace needs; past that the rest is read
  from R2. Pages of objects the manifest no longer names are deleted.
- **Reads of the bucket are spread over `RangeLoaderDO`s.** A Durable Object reads six ranges
  from R2 at a time; the reader hands the ranges asked for in one turn of the event loop to
  loader objects, six each.
- **`server-timing`** on every sync response says what the request waited for: reads from the
  bucket, pages from disk, the sequencer, and how much the disk holds.

To try it locally, put the workspace's live objects and `pinned/linear-jira-2/workspace.json` into
wrangler's local bucket (a Worker with the same `r2_buckets` binding and `--persist-to
.wrangler/state` that stores what is PUT to it does 370 objects in a minute), then open
`/linear/r/jira-2/`.

### Its limits

There is no reset yet: once the room has taken its 20,000 events it is read-only. The limit is
there because a Durable Object cannot compact this workspace's rows: the first compaction step
after 1,500 edits read 660 MB and wrote 330 MB with a heap of 500 MB, and a Durable Object has
128 MB. Without compaction every 500 events add a segment that later edits have to look at.
