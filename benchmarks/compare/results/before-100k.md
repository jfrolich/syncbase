# Database comparison: before-100k

100,000 issues (57.3 MB of text), 4 CPUs (Intel(R) Xeon(R) Processor @ 2.60GHz), 7.8 GiB RAM, linux x64, Bun 1.4.4. Client and databases share the machine.

## Systems

- **syncbase server**: `createClusterSyncbaseServer` defaults (what `syncbase serve` runs): one replica, follower WAL, objects in a local directory, WASM engine on Bun 1.4.4; 0 unflushed events and row segments L0: 13, L1: 22 when the reads began
- **syncbase engine (in process)**: Rust engine as WASM on Bun 1.4.4, rows in memory (no disk), the store a client queries locally

## Reads, one client: p50 ms (p99)

| query | syncbase server | syncbase engine (in process) |
| --- | --- | --- |
| row by primary key | 7.98 (14.8) | 0.016 (0.098) |
| team's first 50 rows by id (secondary index) | 15.7 (20.3) | 1.10 (3.11) |
| team + status, newest 50 (compound index, sorted) | 15.7 (30.4) | 0.934 (1.32) |
| createdAt range, first 50 (range scan) | 18.1 (30.6) | 1.56 (2.07) |
| count of a team's rows | 14.6 (22.1) | 0.009 (0.045) |
| count per status, whole table | - | - |
| full text, rarest word, top 10 | 8.29 (11.0) | 0.050 (0.134) |
| full text, word in about 2% of rows, top 10 | 9.33 (13.3) | 2.21 (2.79) |
| full text, word in almost every row, top 10 | 60.7 (78.2) | 185 (214) |
| full text, two words, top 10 | 11.0 (14.7) | 0.815 (1.72) |
| full text within one team, top 10 | 9.73 (14.0) | 0.432 (1.19) |

## Reads, 16 clients: queries per second

| query | syncbase server | syncbase engine (in process) |
| --- | --- | --- |
| row by primary key | 137 | 96,225 |
| team's first 50 rows by id (secondary index) | 57 | 760 |
| team + status, newest 50 (compound index, sorted) | 69 | 1,058 |
| createdAt range, first 50 (range scan) | 55 | 600 |
| count of a team's rows | 78 | 122,734 |
| count per status, whole table | - | - |
| full text, rarest word, top 10 | 123 | 19,211 |
| full text, word in about 2% of rows, top 10 | 109 | 500 |
| full text, word in almost every row, top 10 | 17 | 5 |
| full text, two words, top 10 | 95 | 1,187 |
| full text within one team, top 10 | 103 | 2,725 |

## Reads next to writes, one client: p50 ms (p99)

| query | syncbase server | syncbase engine (in process) |
| --- | --- | --- |
| row by primary key, 100 rows updated just before | 23.8 (41.7) | 0.009 (0.041) |
| team + status, newest 50, 100 rows updated just before | 33.6 (59.9) | 0.871 (1.34) |
| full text, word in about 2% of rows, 100 rows updated just before | 27.3 (34.0) | 2.01 (2.42) |
| row by primary key while another client updates rows | 23.3 (67.0) | 0.060 (0.229) |
| full text, word in about 2% of rows, while another client updates rows | 31.9 (68.8) | 2.19 (3.10) |

## Writes

| write | syncbase server | syncbase engine (in process) |
| --- | --- | --- |
| insert, 1 row per commit: p50 ms (p99) | 0.889 (18.6) | 0.203 (0.377) |
| insert, 100 rows per commit: p50 ms (p99) | 50.5 (147) | 20.3 (28.5) |
| update one field of one row: p50 ms (p99) | 1.30 (3.25) | 0.171 (0.353) |
| insert, 1 row per commit: commits/s, 16 clients | 1,055 | 2,837 |
| update one field of one row: commits/s, 16 clients | 553 | 6,097 |
| bulk load, 500 rows per commit: rows/s | 2,879 | 7,020 |
| settle after the load (s) | 0.4 | 0.0 |
| size after the load | 568 MB | - |

## Query terms

Rarest word `stofepex` (3 rows), mid word `pekon` (1795), most common word `do` (99899), pair `ro pekon` (18747 and 1795).

Every system returned the same number of rows (or the same count) for the first 20 calls of every read.
