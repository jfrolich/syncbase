# Engine benchmark: rfc0004-mem-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 458 ms | 804 ms |
| load, JS side | 44 ms | 51 ms |
| load, inside WASM | 414 ms | 752 ms |
| RSS growth after load | 303.6 MB | 359.7 MB |
| WASM memory after load | 195.4 MB | 234.3 MB |
| get, first read (p50) | 2.7 us | 2.9 us |
| get, repeated (p50) | 2.0 us | 2.3 us |
| count, 2,500 matches | 8.2 us | 6.9 us |
| list top 50 of 2,500, unsorted | 270.6 us | 281.9 us |
| list top 50 of 2,500, sorted by priority | 310.9 us | 319.4 us |
| full text top 20 | 253.6 us | 262.9 us |
| scanIndex, 2,500 rows | 4.4 ms | 4.7 ms |
| linear list group: page of 100 of 500, by sortOrder | 496.7 us | 538.9 us |
| linear list group: count of 500 | 16.5 us | 16.0 us |
| linear search: team + title prefix, 100 by sortOrder | 90.0 us | 96.0 us |
| optimistic patch (applyLocal) | 11.3 us | 11.9 us |
| evictRows 5,000 (loaded rows) | 75 ms | 84.5 ms |
| flushL0 (WASM) | 435 ms | 474 ms |
| flushed: get, first read | 3.8 us | 3.8 us |
| flushed: get, repeated | 2.5 us | 2.5 us |
| flushed: count, 2,500 | 48.3 us | 47.8 us |
| flushed: list unsorted | 403.3 us | 410.7 us |
| flushed: list sorted | 452.4 us | 461.2 us |
| flushed: full text top 20 | 349.8 us | 361.2 us |
| flushed: scanIndex 2,500 | 4.2 ms | 4.3 ms |
| flushed: linear group page | 494.6 us | 512.8 us |
| flushed: linear group count | 35.8 us | 35.8 us |
| flushed: linear search prefix | 104.3 us | 103.5 us |
| flushed: evictRows 5,000 | 177.1 ms | 189.4 ms |
