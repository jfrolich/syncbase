# Database comparison: after-plan-100k

100,000 issues (57.3 MB of text), 4 CPUs (Intel(R) Xeon(R) Processor @ 2.60GHz), 7.8 GiB RAM, linux x64, Bun 1.4.4. Client and databases share the machine.

## Systems

- **syncbase server**: `createClusterSyncbaseServer` defaults (what `syncbase serve` runs): one replica, follower WAL, objects in a local directory, WASM engine on Bun 1.4.4; 0 unflushed events and row segments L0: 10, L1: 22 when the reads began
- **syncbase engine (in process)**: Rust engine as WASM on Bun 1.4.4, rows in memory (no disk), the store a client queries locally

## Reads, one client: p50 ms (p99)

| query | syncbase server | syncbase engine (in process) |
| --- | --- | --- |
| row by primary key | 1.01 (1.67) | 0.014 (0.104) |
| team's first 50 rows by id (secondary index) | 2.23 (7.23) | 1.22 (3.85) |
| team + status, newest 50 (compound index, sorted) | 2.68 (20.3) | 0.893 (1.19) |
| createdAt range, first 50 (range scan) | 7.12 (22.9) | 1.79 (2.38) |
| count of a team's rows | 1.33 (4.53) | 0.009 (0.050) |
| count per status, whole table | 0.683 (1.16) | 0.049 (0.115) |
| full text, rarest word, top 10 | 0.747 (1.27) | 0.052 (0.149) |
| full text, word in about 2% of rows, top 10 | 1.30 (2.22) | 2.04 (2.49) |
| full text, word in almost every row, top 10 | 43.6 (62.0) | 186 (197) |
| full text, two words, top 10 | 1.38 (1.85) | 0.769 (0.944) |
| full text within one team, top 10 | 1.27 (1.88) | 0.349 (0.722) |

## Reads, 16 clients: queries per second

| query | syncbase server | syncbase engine (in process) |
| --- | --- | --- |
| row by primary key | 3,149 | 79,596 |
| team's first 50 rows by id (secondary index) | 582 | 654 |
| team + status, newest 50 (compound index, sorted) | 613 | 918 |
| createdAt range, first 50 (range scan) | 242 | 604 |
| count of a team's rows | 914 | 125,660 |
| count per status, whole table | 3,405 | 21,821 |
| full text, rarest word, top 10 | 2,600 | 17,745 |
| full text, word in about 2% of rows, top 10 | 1,130 | 472 |
| full text, word in almost every row, top 10 | 24 | 5 |
| full text, two words, top 10 | 1,061 | 1,329 |
| full text within one team, top 10 | 1,298 | 2,756 |

## Reads next to writes, one client: p50 ms (p99)

| query | syncbase server | syncbase engine (in process) |
| --- | --- | --- |
| row by primary key, 100 rows updated just before | 0.612 (1.36) | 0.013 (0.062) |
| team + status, newest 50, 100 rows updated just before | 4.19 (7.53) | 0.990 (1.67) |
| full text, word in about 2% of rows, 100 rows updated just before | 1.54 (2.68) | 2.31 (2.67) |
| row by primary key while another client updates rows | 6.94 (56.9) | 0.087 (0.282) |
| full text, word in about 2% of rows, while another client updates rows | 6.28 (57.9) | 2.42 (2.90) |

## Writes

| write | syncbase server | syncbase engine (in process) |
| --- | --- | --- |
| insert, 1 row per commit: p50 ms (p99) | 1.13 (18.6) | 0.225 (0.436) |
| insert, 100 rows per commit: p50 ms (p99) | 48.9 (122) | 19.2 (25.5) |
| update one field of one row: p50 ms (p99) | 1.47 (11.1) | 0.169 (0.298) |
| insert, 1 row per commit: commits/s, 16 clients | 748 | 2,597 |
| update one field of one row: commits/s, 16 clients | 532 | 5,699 |
| bulk load, 500 rows per commit: rows/s | 2,891 | 6,162 |
| settle after the load (s) | 0.6 | 0.0 |
| size after the load | 565 MB | - |

## Query terms

Rarest word `stofepex` (3 rows), mid word `pekon` (1795), most common word `do` (99899), pair `ro pekon` (18747 and 1795).

Every system returned the same number of rows (or the same count) for the first 20 calls of every read.
