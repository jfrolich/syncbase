# Database comparison: after-wave3-100k

100,000 issues (57.3 MB of text), 8 CPUs (Intel(R) Xeon(R) Processor @ 2.60GHz), 15.6 GiB RAM, linux x64, Bun 1.4.4. Client and databases share the machine.

## Systems

- **syncbase server**: `createClusterSyncbaseServer` defaults (what `syncbase serve` runs): one replica, follower WAL, objects in a local directory, WASM engine on Bun 1.4.4; 0 unflushed events and row segments L1: 26 when the reads began
- **syncbase rust**: native `syncbase-server` (Tokio + Hyper, 8 worker threads sharing one engine and its caches), group-committed local WAL (fdatasync per group), segments and index files in a local directory, JSON bodies; 0 unflushed rows (head 100000, flushed 100000) and row segments L0: 3 when the reads began
- **syncbase rust (SBW1)**: native `syncbase-server` (Tokio + Hyper, 8 worker threads sharing one engine and its caches), group-committed local WAL (fdatasync per group), segments and index files in a local directory, SBW1 bodies; 0 unflushed rows (head 100000, flushed 100000) and row segments L0: 3 when the reads began
- **syncbase engine (in process)**: Rust engine as WASM on Bun 1.4.4, rows in memory (no disk), the store a client queries locally
- **postgres**: PostgreSQL 17.12 (Debian 17.12-1.pgdg13+1), shared_buffers 512MB, synchronous_commit on, tsvector('simple') + GIN, ts_rank
- **postgres (synchronous_commit=off)**: PostgreSQL 17.12 (Debian 17.12-1.pgdg13+1), shared_buffers 512MB, synchronous_commit off, tsvector('simple') + GIN, ts_rank
- **mysql**: MySQL 8.4.13, InnoDB buffer pool 512 MB, innodb_flush_log_at_trx_commit 1, binlog off, FULLTEXT (boolean mode)
- **mysql (flush_log_at_trx_commit=2)**: MySQL 8.4.13, InnoDB buffer pool 512 MB, innodb_flush_log_at_trx_commit 2, binlog off, FULLTEXT (boolean mode)
- **sqlite (in process)**: SQLite 3.53.4 via bun:sqlite, WAL, synchronous=FULL, FTS5 (bm25)

## Reads, one client: p50 ms (p99)

| query | syncbase server | syncbase rust | syncbase rust (SBW1) | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| row by primary key | 0.643 (1.23) | 0.194 (0.375) | 0.250 (0.542) | 0.018 (0.070) | 0.093 (0.209) | 0.089 (0.157) | 0.095 (0.205) | 0.094 (0.254) | 0.007 (0.055) |
| team's first 50 rows by id (secondary index) | 1.73 (6.73) | 0.887 (2.41) | 1.65 (8.26) | 1.52 (4.04) | 0.517 (1.65) | 0.469 (1.04) | 0.388 (0.679) | 0.291 (0.547) | 2.96 (13.4) |
| team + status, newest 50 (compound index, sorted) | 1.91 (17.5) | 1.04 (6.79) | 1.79 (7.30) | 1.08 (1.47) | 0.286 (0.620) | 0.245 (0.353) | 0.471 (1.04) | 0.427 (0.663) | 0.110 (0.593) |
| createdAt range, first 50 (range scan) | 3.71 (14.9) | 1.08 (2.50) | 1.82 (7.86) | 1.17 (2.22) | 0.245 (0.333) | 0.251 (0.595) | 0.385 (1.15) | 0.379 (0.682) | 0.117 (0.589) |
| count of a team's rows | 0.685 (1.50) | 0.272 (0.726) | 0.467 (1.17) | 0.011 (0.058) | 0.270 (1.11) | 0.348 (1.48) | 0.579 (2.99) | 0.591 (11.9) | 0.111 (0.668) |
| count per status, whole table | 0.477 (0.945) | 0.270 (0.554) | 0.205 (0.351) | 0.091 (0.162) | 7.96 (17.0) | 10.2 (14.6) | 13.4 (23.5) | 12.0 (14.9) | 5.01 (7.63) |
| full text, rarest word, top 10 | 0.479 (0.793) | 0.176 (0.278) | 0.232 (0.451) | 0.069 (0.156) | 0.175 (0.320) | 0.167 (0.265) | 0.247 (0.625) | 0.189 (0.264) | 0.064 (0.154) |
| full text, word in about 2% of rows, top 10 | 0.819 (4.30) | 0.331 (0.656) | 0.626 (1.24) | 1.19 (1.54) | 5.19 (7.79) | 6.61 (10.4) | 10.9 (12.9) | 8.79 (12.4) | 2.00 (2.21) |
| full text, word in almost every row, top 10 | 8.23 (11.1) | 3.73 (6.16) | 4.12 (8.84) | 164 (169) | 216 (299) | 213 (226) | 658 (729) | 669 (769) | 100 (107) |
| full text, two words, top 10 | 0.878 (1.06) | 0.368 (0.484) | 0.657 (3.19) | 1.44 (1.69) | 1.58 (1.70) | 1.55 (1.72) | 20.2 (23.5) | 19.9 (31.4) | 1.84 (2.26) |
| full text within one team, top 10 | 0.810 (2.61) | 0.348 (0.560) | 0.621 (1.31) | 0.487 (0.948) | 1.14 (4.41) | 0.892 (2.85) | 8.59 (11.2) | 8.23 (9.91) | 1.10 (1.58) |

## Reads, 16 clients: queries per second

| query | syncbase server | syncbase rust | syncbase rust (SBW1) | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| row by primary key | 2,328 | 56,792 | 19,331 | 75,046 | 26,550 | 28,106 | 29,267 | 30,519 | 162,308 |
| team's first 50 rows by id (secondary index) | 743 | 6,076 | 975 | 576 | 8,785 | 8,825 | 9,953 | 9,976 | 241 |
| team + status, newest 50 (compound index, sorted) | 683 | 5,756 | 987 | 894 | 8,364 | 8,939 | 9,756 | 9,796 | 8,301 |
| createdAt range, first 50 (range scan) | 494 | 5,115 | 965 | 868 | 8,247 | 8,466 | 9,997 | 10,516 | 7,750 |
| count of a team's rows | 1,589 | 23,153 | 16,423 | 93,988 | 23,074 | 18,224 | 10,359 | 10,407 | 6,672 |
| count per status, whole table | 3,001 | 38,687 | 28,591 | 12,824 | 1,001 | 825 | 632 | 637 | 192 |
| full text, rarest word, top 10 | 2,900 | 41,645 | 9,718 | 13,636 | 25,923 | 24,146 | 23,069 | 23,200 | 22,534 |
| full text, word in about 2% of rows, top 10 | 1,587 | 22,582 | 4,301 | 794 | 1,377 | 1,366 | 485 | 519 | 457 |
| full text, word in almost every row, top 10 | 128 | 1,834 | 1,649 | 6 | 24 | 24 | 5 | 7 | 10 |
| full text, two words, top 10 | 1,395 | 19,795 | 4,179 | 683 | 4,403 | 4,503 | 353 | 352 | 536 |
| full text within one team, top 10 | 1,570 | 20,166 | 4,183 | 1,836 | 6,103 | 6,868 | 492 | 440 | 896 |

## Reads next to writes, one client: p50 ms (p99)

| query | syncbase server | syncbase rust | syncbase rust (SBW1) | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| row by primary key, 100 rows updated just before | 0.353 (0.677) | 0.148 (0.229) | 0.207 (0.552) | 0.013 (0.057) | 0.081 (0.149) | 0.107 (0.205) | 0.100 (0.276) | 0.086 (0.147) | 0.006 (0.041) |
| team + status, newest 50, 100 rows updated just before | 4.63 (18.9) | 2.81 (7.88) | 3.26 (9.86) | 1.11 (2.10) | 0.249 (0.346) | 0.416 (0.569) | 0.420 (0.946) | 0.408 (0.475) | 0.128 (0.184) |
| full text, word in about 2% of rows, 100 rows updated just before | 0.896 (5.11) | 0.476 (0.716) | 0.768 (5.77) | 1.36 (1.78) | 10.7 (16.0) | 10.5 (14.8) | 11.4 (19.4) | 10.4 (19.5) | 2.16 (2.54) |
| row by primary key while another client updates rows | 1.37 (8.81) | 0.209 (0.778) | 0.252 (0.592) | 0.039 (0.099) | 0.094 (0.164) | 0.091 (0.154) | 0.084 (0.126) | 0.095 (0.357) | 0.161 (1.27) |
| full text, word in about 2% of rows, while another client updates rows | 1.98 (13.0) | 0.599 (1.16) | 0.931 (1.61) | 1.50 (4.41) | 11.5 (17.1) | 12.7 (15.9) | 10.7 (24.3) | 10.8 (17.1) | 2.69 (3.50) |

## Writes

| write | syncbase server | syncbase rust | syncbase rust (SBW1) | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| insert, 1 row per commit: p50 ms (p99) | 1.29 (5.61) | 0.520 (2.29) | 0.604 (1.13) | 0.258 (0.466) | 0.511 (0.960) | 0.276 (0.484) | 0.812 (5.58) | 0.432 (0.863) | 0.746 (6.57) |
| insert, 100 rows per commit: p50 ms (p99) | 58.0 (73.1) | 15.7 (21.0) | 14.3 (21.4) | 21.8 (44.0) | 17.2 (242) | 15.5 (203) | 18.2 (22.3) | 17.4 (21.9) | 17.9 (46.4) |
| update one field of one row: p50 ms (p99) | 1.78 (5.67) | 1.01 (1.67) | 1.20 (2.29) | 0.057 (0.172) | 0.415 (0.831) | 0.158 (0.286) | 0.562 (2.76) | 0.140 (0.543) | 0.146 (1.14) |
| insert, 1 row per commit: commits/s, 16 clients | 1,874 | 5,400 | 5,348 | 2,548 | 10,593 | 12,625 | 6,079 | 6,019 | 1,298 |
| update one field of one row: commits/s, 16 clients | 1,019 | 4,100 | 3,902 | 20,307 | 13,752 | 24,234 | 12,837 | 25,851 | 4,284 |
| bulk load, 500 rows per commit: rows/s | 3,027 | 8,661 | 7,173 | 6,065 | 3,964 | 4,845 | 4,856 | 4,996 | 7,448 |
| settle after the load (s) | 0.4 | 8.0 | 7.0 | 0.0 | 1.1 | 1.2 | 0.0 | 0.0 | 0.0 |
| size after the load | 620 MB | 101 MB | 102 MB | - | 475 MB | 672 MB | 500 MB | 512 MB | 150 MB |

## Query terms

Rarest word `stofepex` (3 rows), mid word `pekon` (1795), most common word `do` (99899), pair `ro pekon` (18747 and 1795).

Every system returned the same number of rows (or the same count) for the first 20 calls of every read.
