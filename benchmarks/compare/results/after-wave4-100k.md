# Database comparison: after-wave4-100k

100,000 issues (57.3 MB of text), 8 CPUs (Intel(R) Xeon(R) Processor @ 2.60GHz), 15.6 GiB RAM, linux x64, Bun 1.4.4. Client and databases share the machine.

## Systems

- **syncbase server**: `createClusterSyncbaseServer` defaults (what `syncbase serve` runs): one replica, follower WAL, objects in a local directory, WASM engine on Bun 1.4.4; 0 unflushed events and row segments L1: 26 when the reads began
- **syncbase rust**: native `syncbase-server` (Tokio + Hyper, 8 worker threads sharing one engine and its caches), group-committed local WAL (fdatasync per group), segments and index files in a local directory, JSON bodies; 0 unflushed rows (head 100000, flushed 100000) and row segments L0: 3 when the reads began
- **syncbase rust (SBW1)**: native `syncbase-server` (Tokio + Hyper, 8 worker threads sharing one engine and its caches), group-committed local WAL (fdatasync per group), segments and index files in a local directory, SBW1 bodies; 0 unflushed rows (head 100000, flushed 100000) and row segments L0: 3 when the reads began
- **postgres**: PostgreSQL 17.12 (Debian 17.12-1.pgdg13+1), shared_buffers 512MB, synchronous_commit on, tsvector('simple') + GIN, ts_rank
- **mysql**: MySQL 8.4.13, InnoDB buffer pool 512 MB, innodb_flush_log_at_trx_commit 1, binlog off, FULLTEXT (boolean mode)
- **sqlite (in process)**: SQLite 3.53.4 via bun:sqlite, WAL, synchronous=FULL, FTS5 (bm25)

## Reads, one client: p50 ms (p99)

| query | syncbase server | syncbase rust | syncbase rust (SBW1) | postgres | mysql | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- |
| row by primary key | 0.699 (3.15) | 0.229 (0.460) | 0.264 (0.404) | 0.107 (0.182) | 0.101 (0.279) | 0.007 (0.046) |
| team's first 50 rows by id (secondary index) | 1.65 (4.96) | 0.959 (2.91) | 1.66 (8.70) | 0.550 (1.52) | 0.367 (0.875) | 2.90 (13.9) |
| team + status, newest 50 (compound index, sorted) | 1.92 (17.6) | 1.06 (3.84) | 2.09 (12.6) | 0.259 (1.02) | 0.437 (0.616) | 0.125 (0.312) |
| createdAt range, first 50 (range scan) | 3.71 (14.7) | 1.13 (1.95) | 1.82 (7.88) | 0.249 (0.413) | 0.398 (1.00) | 0.136 (0.197) |
| count of a team's rows | 0.548 (3.18) | 0.232 (1.79) | 0.261 (0.405) | 0.264 (1.14) | 0.625 (2.46) | 0.107 (0.637) |
| count per status, whole table | 0.602 (1.30) | 0.205 (0.416) | 0.316 (0.553) | 7.92 (12.9) | 12.4 (15.2) | 5.18 (7.08) |
| full text, rarest word, top 10 | 0.484 (1.02) | 0.176 (0.335) | 0.229 (0.546) | 0.171 (0.321) | 0.195 (0.301) | 0.038 (0.100) |
| full text, word in about 2% of rows, top 10 | 0.811 (2.77) | 0.302 (0.481) | 0.547 (1.10) | 6.32 (10.4) | 9.81 (13.7) | 2.03 (2.56) |
| full text, word in almost every row, top 10 | 8.34 (13.1) | 4.41 (7.79) | 4.17 (10.7) | 210 (246) | 755 (829) | 103 (116) |
| full text, two words, top 10 | 0.831 (1.96) | 0.415 (0.673) | 0.621 (1.28) | 1.57 (2.63) | 24.0 (46.4) | 1.85 (2.12) |
| full text within one team, top 10 | 0.857 (1.20) | 0.511 (2.62) | 0.591 (1.05) | 0.936 (2.93) | 11.2 (17.5) | 1.10 (1.52) |

## Reads, 16 clients: queries per second

| query | syncbase server | syncbase rust | syncbase rust (SBW1) | postgres | mysql | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- |
| row by primary key | 2,227 | 39,049 | 17,928 | 26,321 | 28,488 | 154,002 |
| team's first 50 rows by id (secondary index) | 844 | 5,200 | 881 | 8,358 | 9,459 | 230 |
| team + status, newest 50 (compound index, sorted) | 686 | 4,787 | 934 | 8,766 | 10,007 | 7,652 |
| createdAt range, first 50 (range scan) | 496 | 4,471 | 953 | 8,166 | 9,252 | 7,373 |
| count of a team's rows | 2,635 | 40,583 | 15,405 | 25,074 | 10,996 | 6,654 |
| count per status, whole table | 3,092 | 42,127 | 25,637 | 976 | 644 | 188 |
| full text, rarest word, top 10 | 2,854 | 40,047 | 10,305 | 25,422 | 23,698 | 24,278 |
| full text, word in about 2% of rows, top 10 | 1,725 | 23,702 | 4,181 | 1,314 | 467 | 485 |
| full text, word in almost every row, top 10 | 130 | 1,751 | 1,642 | 25 | 6 | 10 |
| full text, two words, top 10 | 1,385 | 17,801 | 4,281 | 4,406 | 301 | 528 |
| full text within one team, top 10 | 1,583 | 17,461 | 4,134 | 6,871 | 392 | 884 |

## Reads next to writes, one client: p50 ms (p99)

| query | syncbase server | syncbase rust | syncbase rust (SBW1) | postgres | mysql | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- |
| row by primary key, 100 rows updated just before | 0.372 (0.696) | 0.152 (0.302) | 0.175 (0.303) | 0.153 (0.259) | 0.099 (0.243) | 0.006 (0.031) |
| team + status, newest 50, 100 rows updated just before | 4.81 (24.5) | 2.87 (10.9) | 3.51 (10.9) | 0.350 (0.565) | 0.540 (0.758) | 0.151 (0.211) |
| full text, word in about 2% of rows, 100 rows updated just before | 0.953 (8.31) | 0.421 (0.561) | 0.644 (1.07) | 11.4 (17.0) | 15.5 (22.7) | 2.26 (3.18) |
| row by primary key while another client updates rows | 1.26 (2.75) | 0.214 (0.505) | 0.275 (0.720) | 0.098 (0.157) | 0.111 (0.301) | 0.198 (1.29) |
| full text, word in about 2% of rows, while another client updates rows | 1.92 (6.10) | 0.566 (1.12) | 0.800 (1.64) | 12.7 (18.0) | 14.6 (21.0) | 2.85 (4.70) |

## Writes

| write | syncbase server | syncbase rust | syncbase rust (SBW1) | postgres | mysql | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- |
| insert, 1 row per commit: p50 ms (p99) | 1.35 (2.01) | 0.657 (2.83) | 0.617 (0.990) | 0.533 (0.901) | 0.928 (4.09) | 0.778 (5.56) |
| insert, 100 rows per commit: p50 ms (p99) | 61.8 (82.7) | 12.7 (19.6) | 14.9 (20.4) | 17.2 (214) | 24.1 (872) | 18.7 (53.1) |
| update one field of one row: p50 ms (p99) | 1.71 (7.92) | 0.923 (4.65) | 0.985 (1.89) | 0.349 (0.563) | 0.545 (1.65) | 0.166 (1.54) |
| insert, 1 row per commit: commits/s, 16 clients | 1,776 | 7,147 | 7,049 | 10,943 | 4,804 | 1,242 |
| update one field of one row: commits/s, 16 clients | 936 | 5,679 | 5,447 | 14,425 | 13,134 | 4,313 |
| bulk load, 500 rows per commit: rows/s | 2,879 | 9,301 | 9,716 | 4,681 | 4,615 | 6,418 |
| settle after the load (s) | 0.4 | 9.0 | 7.6 | 1.2 | 0.0 | 0.0 |
| size after the load | 600 MB | 103 MB | 102 MB | 497 MB | 492 MB | 150 MB |

## Query terms

Rarest word `stofepex` (3 rows), mid word `pekon` (1795), most common word `do` (99899), pair `ro pekon` (18747 and 1795).

Every system returned the same number of rows (or the same count) for the first 20 calls of every read.
