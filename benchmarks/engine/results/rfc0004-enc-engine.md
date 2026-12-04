# Engine benchmark: rfc0004-enc-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 474 ms | 803 ms |
| load, JS side | 45 ms | 49 ms |
| load, inside WASM | 428 ms | 754 ms |
| RSS growth after load | 261.5 MB | 308.8 MB |
| WASM memory after load | 107.3 MB | 182.5 MB |
| get, first read (p50) | 2.6 us | 2.9 us |
| get, repeated (p50) | 2.1 us | 2.3 us |
| count, 2,500 matches | 7.0 us | 6.8 us |
| list top 50 of 2,500, unsorted | 285.8 us | 284.6 us |
| list top 50 of 2,500, sorted by priority | 326.4 us | 329.1 us |
| full text top 20 | 245.3 us | 265.2 us |
| scanIndex, 2,500 rows | 3.7 ms | 4.1 ms |
| linear list group: page of 100 of 500, by sortOrder | 511.3 us | 521.3 us |
| linear list group: count of 500 | 16.3 us | 16.6 us |
| linear search: team + title prefix, 100 by sortOrder | 99.7 us | 104.0 us |
| optimistic patch (applyLocal) | 12.7 us | 12.0 us |
| evictRows 5,000 (loaded rows) | 75.2 ms | 80.8 ms |
| flushL0 (WASM) | 451 ms | 467 ms |
| flushed: get, first read | 3.9 us | 3.9 us |
| flushed: get, repeated | 2.7 us | 2.8 us |
| flushed: count, 2,500 | 48.0 us | 47.8 us |
| flushed: list unsorted | 422.1 us | 428.2 us |
| flushed: list sorted | 458.6 us | 473.4 us |
| flushed: full text top 20 | 346.5 us | 348.5 us |
| flushed: scanIndex 2,500 | 4.2 ms | 4.0 ms |
| flushed: linear group page | 515.8 us | 512.8 us |
| flushed: linear group count | 35.8 us | 35.8 us |
| flushed: linear search prefix | 111.7 us | 110.0 us |
| flushed: evictRows 5,000 | 174.9 ms | 179.1 ms |
