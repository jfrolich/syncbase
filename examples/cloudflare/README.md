# Hosted examples

One Cloudflare Worker that serves the five example apps at <https://examples.syncbase.org>:
`/linear/`, `/orchestrator/`, `/canvas/`, `/docs/`, and `/spreadsheet/`.

## Layout

- `/<app>/` redirects to a room, `/<app>/r/<room>/`. A room is one workspace: one
  `RoomSequencerDO`, one `RoomFanoutDO` and a prefix in the R2 bucket. Add `?user=bob` to act as
  someone else.
- Linear has one shared workspace (`sharedRoom` in `src/apps.ts`): everyone lands in the room
  `<Monday of this week>-shared`, so it starts over every Monday. The other apps give each
  visitor a room of their own and return them to it by cookie. `?new` always opens a fresh
  private room.
- A room is seeded on first use and deleted after 7 days. The room id carries its creation day,
  so the Worker rejects expired ids without waking a Durable Object.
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

`--slow` adds the idle-silence and compaction checks, `--test-hooks` the room-expiry check (local
only), and `--verify-room=/linear/r/<room>` re-reads a room written by an earlier run.
