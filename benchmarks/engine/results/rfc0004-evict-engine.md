# Engine benchmark: rfc0004-evict-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 463 ms | 764 ms |
| load, JS side | 41 ms | 46 ms |
| load, inside WASM | 422 ms | 718 ms |
| RSS growth after load | 254.1 MB | 308.3 MB |
| WASM memory after load | 105.9 MB | 180 MB |
| get, first read (p50) | 2.7 us | 2.8 us |
| get, repeated (p50) | 2.2 us | 2.4 us |
| count, 2,500 matches | 6.9 us | 6.6 us |
| list top 50 of 2,500, unsorted | 283.9 us | 280.4 us |
| list top 50 of 2,500, sorted by priority | 333.8 us | 340.3 us |
| full text top 20 | 249.0 us | 268.0 us |
| scanIndex, 2,500 rows | 4.0 ms | 4.1 ms |
| linear list group: page of 100 of 500, by sortOrder | 514.5 us | 524.8 us |
| linear list group: count of 500 | 16.3 us | 16.2 us |
| linear search: team + title prefix, 100 by sortOrder | 103.9 us | 101.8 us |
| optimistic patch (applyLocal) | 12.4 us | 11.6 us |
| evictRows 5,000 (loaded rows) | 64.7 ms | 69.4 ms |
| flushL0 (WASM) | 459 ms | 476 ms |
| flushed: get, first read | 3.8 us | 4.0 us |
| flushed: get, repeated | 2.7 us | 2.9 us |
| flushed: count, 2,500 | 47.3 us | 47.5 us |
| flushed: list unsorted | 425.0 us | 442.2 us |
| flushed: list sorted | 480.2 us | 471.3 us |
| flushed: full text top 20 | 352.5 us | 348.5 us |
| flushed: scanIndex 2,500 | 4.4 ms | 4.3 ms |
| flushed: linear group page | 535.6 us | 512.5 us |
| flushed: linear group count | 35.9 us | 35.8 us |
| flushed: linear search prefix | 112.1 us | 109.7 us |
| flushed: evictRows 5,000 | 171.8 ms | 176.2 ms |
