# Database comparison: after-100k

100,000 issues (57.3 MB of text), 4 CPUs (Intel(R) Xeon(R) Processor @ 2.60GHz), 7.8 GiB RAM, linux x64, Bun 1.4.4. Client and databases share the machine.

## Systems

- **syncbase server**: `createClusterSyncbaseServer` defaults (what `syncbase serve` runs): one replica, follower WAL, objects in a local directory, WASM engine on Bun 1.4.4; 0 unflushed events and row segments L0: 13, L1: 22 when the reads began
- **syncbase engine (in process)**: Rust engine as WASM on Bun 1.4.4, rows in memory (no disk), the store a client queries locally
- **postgres**: PostgreSQL 17.12 (Debian 17.12-1.pgdg13+1), shared_buffers 512MB, synchronous_commit on, tsvector('simple') + GIN, ts_rank
- **postgres (synchronous_commit=off)**: PostgreSQL 17.12 (Debian 17.12-1.pgdg13+1), shared_buffers 512MB, synchronous_commit off, tsvector('simple') + GIN, ts_rank
- **mysql**: MySQL 8.4.13, InnoDB buffer pool 512 MB, innodb_flush_log_at_trx_commit 1, binlog off, FULLTEXT (boolean mode)
- **mysql (flush_log_at_trx_commit=2)**: MySQL 8.4.13, InnoDB buffer pool 512 MB, innodb_flush_log_at_trx_commit 2, binlog off, FULLTEXT (boolean mode)
- **sqlite (in process)**: SQLite 3.53.4 via bun:sqlite, WAL, synchronous=FULL, FTS5 (bm25)

## Reads, one client: p50 ms (p99)

| query | syncbase server | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| row by primary key | 1.05 (2.87) | 0.012 (0.076) | 0.070 (0.165) | 0.073 (0.216) | 0.071 (0.571) | 0.064 (0.171) | 0.005 (0.039) |
| team's first 50 rows by id (secondary index) | 2.61 (5.14) | 1.15 (3.27) | 0.431 (1.25) | 0.441 (1.11) | 0.299 (1.26) | 0.269 (0.832) | 2.00 (8.39) |
| team + status, newest 50 (compound index, sorted) | 2.54 (15.6) | 0.913 (1.17) | 0.180 (0.337) | 0.211 (0.386) | 0.316 (0.662) | 0.383 (0.782) | 0.094 (0.208) |
| createdAt range, first 50 (range scan) | 4.54 (18.5) | 1.63 (2.46) | 0.208 (0.469) | 0.173 (0.363) | 0.284 (0.499) | 0.374 (2.37) | 0.108 (0.293) |
| count of a team's rows | 1.26 (6.32) | 0.007 (0.033) | 0.198 (0.824) | 0.197 (0.802) | 0.397 (2.08) | 0.430 (2.81) | 0.096 (0.608) |
| count per status, whole table | 0.820 (2.35) | 206 (215) | 5.91 (7.32) | 5.75 (10.2) | 8.48 (11.1) | 7.18 (9.79) | 2.73 (3.72) |
| full text, rarest word, top 10 | 0.962 (2.81) | 0.043 (0.166) | 0.125 (0.258) | 0.089 (0.269) | 0.093 (2.19) | 0.148 (0.250) | 0.026 (0.122) |
| full text, word in about 2% of rows, top 10 | 1.57 (2.23) | 2.10 (2.42) | 4.01 (6.24) | 3.85 (5.85) | 8.00 (11.1) | 8.46 (12.8) | 2.13 (3.28) |
| full text, word in almost every row, top 10 | 41.5 (65.0) | 161 (178) | 188 (221) | 186 (221) | 447 (649) | 547 (621) | 58.2 (76.8) |
| full text, two words, top 10 | 1.50 (2.26) | 0.843 (1.55) | 1.54 (1.85) | 1.52 (2.37) | 18.0 (33.3) | 20.0 (29.6) | 1.23 (1.52) |
| full text within one team, top 10 | 1.15 (2.09) | 0.272 (0.516) | 0.853 (2.61) | 0.690 (2.21) | 7.22 (9.37) | 7.46 (10.5) | 1.02 (1.31) |

## Reads, 16 clients: queries per second

| query | syncbase server | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| row by primary key | 2,588 | 101,063 | 42,009 | 57,961 | 55,400 | 52,429 | 205,619 |
| team's first 50 rows by id (secondary index) | 469 | 841 | 7,780 | 5,340 | 11,590 | 12,698 | 376 |
| team + status, newest 50 (compound index, sorted) | 550 | 1,044 | 13,220 | 12,638 | 11,484 | 10,478 | 9,834 |
| createdAt range, first 50 (range scan) | 297 | 653 | 12,097 | 12,795 | 12,096 | 4,939 | 10,146 |
| count of a team's rows | 898 | 123,784 | 17,551 | 12,202 | 8,245 | 2,911 | 9,240 |
| count per status, whole table | 2,661 | 5 | 700 | 746 | 491 | 238 | 370 |
| full text, rarest word, top 10 | 2,459 | 18,369 | 30,922 | 29,364 | 18,432 | 11,801 | 31,944 |
| full text, word in about 2% of rows, top 10 | 939 | 494 | 825 | 781 | 332 | 258 | 461 |
| full text, word in almost every row, top 10 | 23 | 6 | 16 | 17 | 5 | 5 | 17 |
| full text, two words, top 10 | 990 | 1,487 | 2,453 | 2,512 | 197 | 200 | 786 |
| full text within one team, top 10 | 1,176 | 2,693 | 3,899 | 3,910 | 360 | 350 | 916 |

## Reads next to writes, one client: p50 ms (p99)

| query | syncbase server | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| row by primary key, 100 rows updated just before | 0.708 (1.38) | 0.008 (0.047) | 0.064 (0.104) | 0.061 (0.099) | 0.066 (0.170) | 0.082 (0.609) | 0.004 (0.021) |
| team + status, newest 50, 100 rows updated just before | 4.22 (5.77) | 0.950 (1.38) | 0.219 (0.313) | 0.227 (0.658) | 0.458 (4.05) | 0.387 (0.528) | 0.116 (0.211) |
| full text, word in about 2% of rows, 100 rows updated just before | 1.47 (4.05) | 2.40 (2.96) | 6.43 (7.37) | 7.18 (9.70) | 7.27 (9.94) | 9.43 (17.7) | 2.32 (2.54) |
| row by primary key while another client updates rows | 5.09 (51.3) | 0.067 (0.285) | 0.069 (0.175) | 0.066 (0.405) | 0.090 (0.223) | 0.086 (0.239) | 0.141 (0.909) |
| full text, word in about 2% of rows, while another client updates rows | 7.05 (68.5) | 2.64 (3.50) | 7.27 (10.8) | 8.28 (10.7) | 9.79 (18.9) | 9.51 (26.8) | 3.14 (4.24) |

## Writes

| write | syncbase server | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| insert, 1 row per commit: p50 ms (p99) | 0.903 (21.2) | 0.233 (0.427) | 0.488 (0.814) | 0.229 (0.708) | 0.678 (2.65) | 0.341 (1.40) | 0.772 (6.61) |
| insert, 100 rows per commit: p50 ms (p99) | 44.6 (118) | 17.1 (25.8) | 14.0 (172) | 13.0 (175) | 15.5 (173) | 17.8 (28.9) | 19.1 (51.1) |
| update one field of one row: p50 ms (p99) | 1.19 (3.63) | 0.128 (0.225) | 0.334 (0.622) | 0.120 (0.795) | 0.480 (3.65) | 0.129 (0.531) | 0.143 (1.04) |
| insert, 1 row per commit: commits/s, 16 clients | 1,146 | 3,121 | 9,721 | 12,425 | 3,095 | 4,528 | 1,336 |
| update one field of one row: commits/s, 16 clients | 630 | 7,227 | 9,489 | 12,479 | 8,964 | 14,849 | 4,917 |
| bulk load, 500 rows per commit: rows/s | 3,035 | 7,162 | 5,736 | 6,230 | 5,477 | 5,431 | 8,297 |
| settle after the load (s) | 0.4 | 0.0 | 0.9 | 0.9 | 0.0 | 0.0 | 0.0 |
| size after the load | 569 MB | - | 397 MB | 487 MB | 491 MB | 489 MB | 150 MB |

## Query terms

Rarest word `stofepex` (3 rows), mid word `pekon` (1795), most common word `do` (99899), pair `ro pekon` (18747 and 1795).

Every system returned the same number of rows (or the same count) for the first 20 calls of every read.
