# Engine benchmark: rfc0004-rest-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 1 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 458 ms | 802 ms |
| load, JS side | 43 ms | 52 ms |
| load, inside WASM | 414 ms | 750 ms |
| RSS growth after load | 304.4 MB | 363.1 MB |
| WASM memory after load | 192.2 MB | 231.2 MB |
| get, first read (p50) | 2.7 us | 3.0 us |
| get, repeated (p50) | 2.0 us | 2.4 us |
| count, 2,500 matches | 8.2 us | 7.3 us |
| list top 50 of 2,500, unsorted | 272.5 us | 287.8 us |
| list top 50 of 2,500, sorted by priority | 308.3 us | 320.5 us |
| full text top 20 | 257.3 us | 261.7 us |
| scanIndex, 2,500 rows | 5.7 ms | 7.9 ms |
| linear list group: page of 100 of 500, by sortOrder | 516.0 us | 534.8 us |
| linear list group: count of 500 | 17.4 us | 15.5 us |
| linear search: team + title prefix, 100 by sortOrder | 92.4 us | 97.5 us |
| optimistic patch (applyLocal) | 11.3 us | 12.1 us |
| evictRows 5,000 (loaded rows) | 75.3 ms | 85 ms |
| flushL0 (WASM) | 423 ms | 472 ms |
| flushed: get, first read | 3.9 us | 3.9 us |
| flushed: get, repeated | 2.7 us | 2.7 us |
| flushed: count, 2,500 | 47.2 us | 48.3 us |
| flushed: list unsorted | 396.6 us | 410.1 us |
| flushed: list sorted | 443.4 us | 454.7 us |
| flushed: full text top 20 | 344.7 us | 354.6 us |
| flushed: scanIndex 2,500 | 6.7 ms | 7.0 ms |
| flushed: linear group page | 504.6 us | 484.8 us |
| flushed: linear group count | 37.1 us | 35.9 us |
| flushed: linear search prefix | 98.4 us | 101.1 us |
| flushed: evictRows 5,000 | 175.8 ms | 187.7 ms |
