# Engine benchmark: rfc0004-perf

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 459 ms | 796 ms |
| load, JS side | 44 ms | 51 ms |
| load, inside WASM | 415 ms | 746 ms |
| RSS growth after load | 299.4 MB | 359.6 MB |
| WASM memory after load | 192.2 MB | 231.2 MB |
| get, first read (p50) | 2.6 us | 2.9 us |
| get, repeated (p50) | 2.0 us | 2.3 us |
| count, 2,500 matches | 7.7 us | 6.6 us |
| list top 50 of 2,500, unsorted | 277.1 us | 282.3 us |
| list top 50 of 2,500, sorted by priority | 309.2 us | 316.2 us |
| full text top 20 | 250.4 us | 261.0 us |
| scanIndex, 2,500 rows | 5.5 ms | 7.5 ms |
| linear list group: page of 100 of 500, by sortOrder | 493.2 us | 530.5 us |
| linear list group: count of 500 | 17.1 us | 16.4 us |
| linear search: team + title prefix, 100 by sortOrder | 92.9 us | 95.0 us |
| optimistic patch (applyLocal) | 11.2 us | 11.7 us |
| evictRows 5,000 (loaded rows) | 73.8 ms | 83.8 ms |
| flushL0 (WASM) | 429 ms | 474 ms |
| flushed: get, first read | 3.8 us | 3.9 us |
| flushed: get, repeated | 2.6 us | 2.5 us |
| flushed: count, 2,500 | 48.0 us | 48.2 us |
| flushed: list unsorted | 406.3 us | 407.3 us |
| flushed: list sorted | 448.5 us | 457.6 us |
| flushed: full text top 20 | 352.3 us | 353.9 us |
| flushed: scanIndex 2,500 | 6.7 ms | 6.8 ms |
| flushed: linear group page | 498.5 us | 505.0 us |
| flushed: linear group count | 36.6 us | 36.1 us |
| flushed: linear search prefix | 103.4 us | 104.6 us |
| flushed: evictRows 5,000 | 176.9 ms | 187.7 ms |

