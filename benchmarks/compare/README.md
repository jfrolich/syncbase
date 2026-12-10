# Database comparison

Syncbase next to Postgres, MySQL and SQLite on one machine: the same 100k
issues, the same reads and writes, one client and then 16. Not part of
`bun run test`.

```sh
# Postgres and MySQL in containers (host network; data dirs are throwaway)
sudo docker run -d --name bench-pg --network host -e POSTGRES_PASSWORD=bench \
  -v /tmp/pgdata:/var/lib/postgresql/data postgres:17 -c shared_buffers=512MB
sudo docker run -d --name bench-mysql --network host -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_DATABASE=bench \
  -v /tmp/mysqldata:/var/lib/mysql mysql:8.4 --innodb-buffer-pool-size=512M \
  --innodb-ft-min-token-size=1 --innodb-ft-enable-stopword=OFF --ft-min-word-len=1 --skip-log-bin

bun run bench:compare                                   # 100k rows, Syncbase + Postgres + MySQL + SQLite
bun benchmarks/compare/run.ts --rows 100000 --label try \
  --systems syncbase-server,syncbase-engine,postgres,postgres-async,mysql,mysql-relaxed,sqlite
bun benchmarks/compare/run.ts --systems postgres --label try   # adds a column to results/try.*
bunx tsc --noEmit -p benchmarks/compare/tsconfig.json   # typecheck
```

`PG_URL` and `MYSQL_URL` override the defaults
(`postgres://postgres:bench@127.0.0.1:5432/postgres`, `mysql://root@127.0.0.1:3306/bench`).
Other flags: `--iterations` (300), `--concurrency` (16), `--concurrent-ms`
(3000), `--skip <read,...>`. Results go to `results/<label>.{md,json}` after
every system; a later run with the same label and size adds its systems, so
systems can run one at a time on a machine short of memory.

## What runs

Rows are the search benchmark's generated issues (`../search`) plus
`priority`, `assigneeId` and a shuffled `createdAt`, with a secondary index
on every filtered field and a compound `(teamId, status, createdAt)` index in
every system. Full text is over `description`: `tsvector('simple')` + GIN with
`ts_rank` in Postgres, `FULLTEXT` in boolean mode in MySQL, FTS5 with `bm25`
in SQLite, the Syncbase index with BM25. The tokenizers differ, so the
full-text rows returned can differ by a row or two between engines; the
report lists any read where the systems returned different row counts.

- `syncbase-server`: `createClusterSyncbaseServer` defaults (what
  `syncbase serve` runs) in a child process, over HTTP with JSON. The client
  is in every team's sync group, so every Syncbase read also filters by
  group; the SQL systems check no permissions.
- `syncbase-engine`: the Rust engine (WASM) in the benchmark process, rows in
  memory: what a client queries locally. No network, no disk.
- `postgres`, `mysql`: default durability (commit waits for fsync).
  `postgres-async` (`synchronous_commit=off`) and `mysql-relaxed`
  (`innodb_flush_log_at_trx_commit=2`) relax it, which is closer to the
  Syncbase server's follower WAL.
- `sqlite`: in process, WAL, `synchronous=FULL`.

Reads run after the bulk load settled; "reads next to writes" run right
after 100 updates (the Syncbase server holds them unflushed) and while
another client keeps updating. Writes run last.

turbopuffer is not here: it is a hosted service only, so it needs an API key
and its numbers would include the network round trip to its region.

## Reading the numbers

Client and databases share the machine's CPUs, and the Syncbase server is a
Bun process serving JSON over HTTP, where Postgres and MySQL speak their wire
protocols through Bun's `SQL` driver. A point read is therefore about 0.8 ms
on the Syncbase server against 0.05 to 0.1 ms for the SQL servers: most of
that is the HTTP request and JSON, not the lookup (the in-process engine
answers it in 0.02 ms).
