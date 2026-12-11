# Database comparison: after-wave2-100k

100,000 issues (57.3 MB of text), 4 CPUs (Intel(R) Xeon(R) Processor @ 2.60GHz), 7.8 GiB RAM, linux x64, Bun 1.4.4. Client and databases share the machine.

## Systems

- **syncbase server**: `createClusterSyncbaseServer` defaults (what `syncbase serve` runs): one replica, follower WAL, objects in a local directory, WASM engine on Bun 1.4.4; 0 unflushed events and row segments L0: 5, L1: 25 when the reads began
- **syncbase rust**: native `syncbase-server` (Tokio + Hyper, 4 worker threads sharing one engine and its caches), group-committed local WAL (fdatasync per group), segments and index files in a local directory, JSON bodies; 0 unflushed rows (head 100000, flushed 100000) and row segments L0: 3 when the reads began
- **syncbase rust (SBW1)**: native `syncbase-server` (Tokio + Hyper, 4 worker threads sharing one engine and its caches), group-committed local WAL (fdatasync per group), segments and index files in a local directory, SBW1 bodies; 0 unflushed rows (head 100000, flushed 100000) and row segments L1: 13 when the reads began
- **syncbase engine (in process)**: Rust engine as WASM on Bun 1.4.4, rows in memory (no disk), the store a client queries locally
- **postgres**: PostgreSQL 17.12 (Debian 17.12-1.pgdg13+1), shared_buffers 512MB, synchronous_commit on, tsvector('simple') + GIN, ts_rank
- **postgres (synchronous_commit=off)**: PostgreSQL 17.12 (Debian 17.12-1.pgdg13+1), shared_buffers 512MB, synchronous_commit off, tsvector('simple') + GIN, ts_rank
- **mysql**: MySQL 8.4.13, InnoDB buffer pool 512 MB, innodb_flush_log_at_trx_commit 1, binlog off, FULLTEXT (boolean mode)
- **mysql (flush_log_at_trx_commit=2)**: MySQL 8.4.13, InnoDB buffer pool 512 MB, innodb_flush_log_at_trx_commit 2, binlog off, FULLTEXT (boolean mode)
- **sqlite (in process)**: SQLite 3.53.4 via bun:sqlite, WAL, synchronous=FULL, FTS5 (bm25)

## Reads, one client: p50 ms (p99)

| query | syncbase server | syncbase rust | syncbase rust (SBW1) | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| row by primary key | 0.898 (2.55) | 0.206 (0.600) | 0.210 (0.463) | 0.017 (0.086) | 0.071 (0.155) | 0.067 (0.208) | 0.074 (0.240) | 0.068 (0.182) | 0.006 (0.042) |
| team's first 50 rows by id (secondary index) | 2.25 (6.88) | 1.44 (4.10) | 2.09 (4.93) | 1.12 (3.32) | 0.449 (1.49) | 0.478 (1.28) | 0.258 (0.632) | 0.314 (1.08) | 2.32 (10.3) |
| team + status, newest 50 (compound index, sorted) | 4.04 (17.9) | 1.73 (12.7) | 2.14 (10.1) | 0.894 (1.58) | 0.221 (0.368) | 0.216 (0.282) | 0.480 (0.925) | 0.489 (0.865) | 0.098 (0.208) |
| createdAt range, first 50 (range scan) | 3.88 (15.4) | 1.53 (5.36) | 2.03 (6.39) | 1.10 (1.92) | 0.221 (0.580) | 0.225 (0.734) | 0.379 (0.791) | 0.416 (8.21) | 0.132 (0.337) |
| count of a team's rows | 1.20 (3.94) | 0.816 (2.73) | 0.914 (3.34) | 0.011 (0.067) | 0.211 (0.862) | 0.480 (2.94) | 0.467 (1.81) | 0.548 (2.89) | 0.087 (7.89) |
| count per status, whole table | 0.677 (1.11) | 0.184 (0.438) | 0.182 (0.658) | 0.050 (0.107) | 6.17 (7.79) | 9.71 (15.2) | 9.18 (9.77) | 9.34 (13.6) | 3.30 (6.24) |
| full text, rarest word, top 10 | 0.714 (1.36) | 0.170 (0.474) | 0.219 (0.573) | 0.045 (0.195) | 0.126 (0.338) | 0.133 (0.255) | 0.159 (0.523) | 0.158 (0.261) | 0.032 (1.29) |
| full text, word in about 2% of rows, top 10 | 1.19 (1.58) | 0.980 (1.59) | 1.22 (4.87) | 2.25 (4.61) | 4.82 (6.33) | 4.30 (5.02) | 8.39 (11.6) | 7.90 (11.9) | 2.00 (5.38) |
| full text, word in almost every row, top 10 | 43.0 (47.0) | 45.6 (49.9) | 44.8 (52.8) | 180 (208) | 188 (219) | 184 (220) | 583 (650) | 586 (628) | 77.8 (96.3) |
| full text, two words, top 10 | 1.34 (1.91) | 0.926 (1.33) | 1.09 (1.60) | 0.715 (1.37) | 1.54 (2.74) | 1.49 (2.21) | 20.3 (22.8) | 19.9 (25.3) | 1.32 (2.10) |
| full text within one team, top 10 | 1.18 (1.81) | 0.656 (1.51) | 0.759 (1.53) | 0.346 (0.676) | 0.896 (2.63) | 0.846 (2.52) | 7.78 (10.3) | 8.65 (11.6) | 1.22 (1.54) |

## Reads, 16 clients: queries per second

| query | syncbase server | syncbase rust | syncbase rust (SBW1) | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| row by primary key | 2,740 | 32,852 | 20,470 | 83,180 | 41,837 | 41,494 | 49,913 | 48,808 | 174,063 |
| team's first 50 rows by id (secondary index) | 568 | 2,895 | 1,355 | 809 | 6,975 | 7,652 | 12,552 | 11,415 | 341 |
| team + status, newest 50 (compound index, sorted) | 598 | 1,149 | 1,160 | 983 | 10,770 | 10,663 | 10,432 | 10,644 | 9,049 |
| createdAt range, first 50 (range scan) | 293 | 2,087 | 1,315 | 1,040 | 11,206 | 10,223 | 10,954 | 10,416 | 7,850 |
| count of a team's rows | 911 | 4,269 | 4,191 | 119,798 | 15,586 | 6,988 | 7,101 | 7,262 | 9,184 |
| count per status, whole table | 3,270 | 20,472 | 17,370 | 20,708 | 653 | 391 | 472 | 434 | 286 |
| full text, rarest word, top 10 | 2,568 | 20,137 | 12,882 | 18,647 | 28,128 | 27,696 | 18,327 | 17,807 | 11,436 |
| full text, word in about 2% of rows, top 10 | 1,049 | 4,189 | 4,002 | 449 | 749 | 772 | 345 | 309 | 514 |
| full text, word in almost every row, top 10 | 24 | 80 | 87 | 6 | 15 | 14 | 4 | 4 | 12 |
| full text, two words, top 10 | 999 | 6,120 | 4,941 | 1,179 | 2,303 | 2,208 | 205 | 182 | 615 |
| full text within one team, top 10 | 1,426 | 7,791 | 5,373 | 2,549 | 3,655 | 3,613 | 346 | 338 | 750 |

## Reads next to writes, one client: p50 ms (p99)

| query | syncbase server | syncbase rust | syncbase rust (SBW1) | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| row by primary key, 100 rows updated just before | 0.501 (0.911) | 0.169 (0.794) | 0.180 (0.307) | 0.013 (0.062) | 0.055 (0.094) | 0.067 (0.179) | 0.027 (0.148) | 0.042 (0.599) | 0.006 (0.066) |
| team + status, newest 50, 100 rows updated just before | 3.98 (21.8) | 2.47 (6.09) | 2.77 (8.83) | 0.953 (2.24) | 0.191 (0.507) | 0.234 (0.293) | 0.460 (0.791) | 0.472 (1.19) | 0.124 (0.240) |
| full text, word in about 2% of rows, 100 rows updated just before | 1.44 (5.25) | 1.59 (2.73) | 1.47 (3.53) | 2.36 (3.69) | 5.48 (7.13) | 7.27 (10.3) | 9.52 (12.6) | 8.82 (11.4) | 2.28 (2.76) |
| row by primary key while another client updates rows | 1.48 (3.28) | 0.433 (1.57) | 0.521 (1.33) | 0.076 (0.273) | 0.070 (0.298) | 0.072 (0.243) | 0.087 (0.261) | 0.081 (0.284) | 0.326 (2.36) |
| full text, word in about 2% of rows, while another client updates rows | 2.63 (11.1) | 1.54 (8.16) | 1.60 (2.46) | 2.56 (3.00) | 7.51 (12.1) | 7.45 (10.3) | 10.5 (20.6) | 10.1 (17.0) | 3.37 (5.45) |

## Writes

| write | syncbase server | syncbase rust | syncbase rust (SBW1) | syncbase engine (in process) | postgres | postgres (synchronous_commit=off) | mysql | mysql (flush_log_at_trx_commit=2) | sqlite (in process) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| insert, 1 row per commit: p50 ms (p99) | 1.66 (4.09) | 1.56 (2.46) | 1.66 (2.85) | 0.230 (0.365) | 0.631 (1.16) | 0.226 (0.666) | 0.741 (3.32) | 0.410 (3.15) | 0.751 (7.17) |
| insert, 100 rows per commit: p50 ms (p99) | 46.4 (56.1) | 25.6 (30.5) | 25.8 (29.3) | 20.6 (38.8) | 14.4 (171) | 12.4 (151) | 18.0 (23.6) | 19.1 (548) | 29.7 (90.5) |
| update one field of one row: p50 ms (p99) | 2.09 (5.39) | 7.56 (30.4) | 1.60 (6.91) | 0.165 (0.409) | 0.465 (0.937) | 0.109 (0.197) | 0.751 (4.07) | 0.230 (7.42) | 0.373 (3.35) |
| insert, 1 row per commit: commits/s, 16 clients | 2,025 | 2,712 | 2,713 | 2,620 | 9,068 | 11,321 | 3,862 | 4,677 | 1,019 |
| update one field of one row: commits/s, 16 clients | 920 | 1,595 | 1,892 | 5,681 | 9,613 | 11,022 | 10,878 | 19,226 | 3,641 |
| bulk load, 500 rows per commit: rows/s | 3,690 | 5,605 | 5,229 | 6,435 | 4,992 | 5,863 | 4,888 | 5,556 | 7,822 |
| settle after the load (s) | 0.2 | 8.1 | 9.1 | 0.0 | 1.3 | 1.1 | 0.0 | 0.0 | 0.0 |
| size after the load | 605 MB | 93 MB | 95 MB | - | 388 MB | 487 MB | 473 MB | 492 MB | 149 MB |

## Query terms

Rarest word `stofepex` (3 rows), mid word `pekon` (1795), most common word `do` (99899), pair `ro pekon` (18747 and 1795).

Every system returned the same number of rows (or the same count) for the first 20 calls of every read.
