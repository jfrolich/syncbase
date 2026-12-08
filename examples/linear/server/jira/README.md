# A million real issues: the Linear demo on the Public Jira Dataset

Builds a Linear demo workspace from real issue-tracker data, to show the sync engine with a large
workspace: the largest projects of [The Public Jira Dataset][dataset] (Apache, Mojang, Red Hat,
MongoDB, Qt, Atlassian and others; 2.7 million issues, 9 million comments), CC BY 4.0, with user
names replaced by UUIDs. Cite it as: Montgomery L, Lüders C, Maalej W. *An Alternative Issue
Tracking Dataset of Public Jira Repositories.* MSR 2022.

[dataset]: https://zenodo.org/records/15719919

```sh
# 1. Download (5.8 GB; Zenodo serves range requests, so a parallel downloader is much faster)
curl -L -o jira.zip "https://zenodo.org/records/15719919/files/2025-06-23%20ThePublicJiraDataset.zip?download=1"
unzip -p jira.zip "ThePublicJiraDataset/3. DataDump/mongodump-JiraReposAnon.archive" > jira.archive.gz

# 2. Extract the fields the demo uses: one JSON line per issue (about 10 minutes, 7 GB)
bun examples/linear/server/jira/extract.ts jira.archive.gz issues.ndjson

# 3. Build the workspace on disk, through the sequencer as a server writes it
bun examples/linear/server/jira/load.ts issues.ndjson /data/linear-jira --issues 1000000 --comments 20

# 4. Serve it with the demo (build the web app once with `bun run build:web` in examples/linear)
LINEAR_WORKSPACE=/data/linear-jira bun examples/linear/server/dev-server.ts
```

`extract.ts` reads the `mongodump --gzip --archive` file directly (`archive.ts`), so no MongoDB
server is needed. `load.ts` maps Jira onto the demo's models:

| Linear | Jira |
| --- | --- |
| Team | a Jira project (`HADOOP`, `MC`, …), largest first until `--issues` issues |
| Issue | an issue: key as identifier, summary, description (wiki markup to rich text), labels and components |
| status | status category and resolution: done, canceled (won't fix, duplicate, …), in progress, in review, todo, backlog |
| priority | Blocker → Urgent, Critical → High, Major → Medium, Minor/Trivial → Low |
| estimate | story points |
| Cycle | the 8 most used sprints |
| Project | the 12 most used fix versions (at most 2 per team) |
| User | the 5,000 most active assignees and commenters, with made-up names |
| Comment | the first `--comments` comments of each issue |

Issues are sorted by last update, newest first. The output directory holds `store/` (the
segments, as `FileSystemObjectStore` writes them) and `workspace.json` (teams, sync groups,
counts), which the dev server reads.

`load.ts` writes the issues in processes of 150,000 issues each, because one process's memory
grows with what it has loaded. With the defaults (1,005,605 issues in 18 teams, 3,049,073
comments, 5,000 users) it took 92 minutes on 2 cores and wrote 8.1 GB, replaced segments included.

## What a cold load costs (December 2026)

A team's list never downloads the team. A fresh browser profile opening a team's issue list sends
one bootstrap (teams, users, projects, cycles) and 28 `/sync/query` requests, no `/sync/partial`:
10 for the list (one per status group: its first page and its count) and 18 for the sidebar, which
shows each team's issue count, largest team first, and their sum (the server counts a team of
214,000 issues in about 0.1 s). The client keeps the rows of those
answers and runs the queries locally from then on, so a status change moves the row and both
group counts in one step about 0.1 s after the click, without waiting for the server, also offline.

| Team | Issues | First rows |
| --- | --- | --- |
| Spark | 37,443 | 1.4 s |
| Qt | 97,172 | 1.2 to 1.5 s |
| Minecraft: Java Edition | 213,845 | 2.1 s |

(Headless Chrome and the dev server on the same 2-core machine, one run each except Qt; the
Minecraft load was the first request after a server start. Measured before the sidebar counted the
teams; with its 18 count queries one run each gave 2.2 s for Qt and 2.8 s for Minecraft.) The dev server's memory stayed under
350 MB over these loads; start it with `SYNC_LOG=1` to see a line per `/sync/*` request. Before,
the client downloaded the team's slice behind the first answers (75 MB for Spark), and a team of
100,000 issues ran the dev server out of memory at 3 GB.

A reload of Qt shows its rows after 0.8 s from the saved replica and sends a catch-up and the same
queries. Typing "memory leak" into Spark's filter shows the matches 1.3 to 1.5 s after the last
key.

Collections are paged as well: an issue's comments (`issue.comments`) load ten at a time, with
"Show more comments". A query without a limit reads a page of 100 rows, so nothing downloads a
team. The command menu's issue list names no team: the server answers it over the whole workspace,
and from then on the client follows every issue change in its teams. Known limits: the filter box
sends about 10 queries per keystroke. Rows a client has seen stay in its replica.
