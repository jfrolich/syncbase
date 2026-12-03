# Engine benchmark: rfc0004-phase4-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 1 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 610 ms | 963 ms |
| load, JS side | 45 ms | 51 ms |
| load, inside WASM | 564 ms | 911 ms |
| RSS growth after load | 337.1 MB | 393.1 MB |
| WASM memory after load | 221.9 MB | 260.9 MB |
| get, first read (p50) | 2.7 us | 3.0 us |
| get, repeated (p50) | 2.0 us | 2.3 us |
| count, 2,500 matches | 8.0 us | 7.5 us |
| list top 50 of 2,500, unsorted | 272.4 us | 278.6 us |
| list top 50 of 2,500, sorted by priority | 317.2 us | 317.8 us |
| full text top 20 | 260.3 us | 265.7 us |
| scanIndex, 2,500 rows | 4.4 ms | 4.5 ms |
| linear list group: page of 100 of 500, by sortOrder | 513.6 us | 552.0 us |
| linear list group: count of 500 | 16.6 us | 15.7 us |
| linear search: team + title prefix, 100 by sortOrder | 89.0 us | 96.2 us |
| optimistic patch (applyLocal) | 13.6 us | 14.3 us |
| evictRows 5,000 (loaded rows) | 93.7 ms | 101.9 ms |
| flushL0 (WASM) | 758 ms | 830 ms |
| flushed: get, first read | 3.9 us | 4.0 us |
| flushed: get, repeated | 2.6 us | 2.7 us |
| flushed: count, 2,500 | 51.1 us | 49.9 us |
| flushed: list unsorted | 402.1 us | 432.7 us |
| flushed: list sorted | 472.1 us | 477.6 us |
| flushed: full text top 20 | 363.9 us | 387.6 us |
| flushed: scanIndex 2,500 | 5.3 ms | 5.1 ms |
| flushed: linear group page | 515.1 us | 501.5 us |
| flushed: linear group count | 37.6 us | 38.3 us |
| flushed: linear search prefix | 112.3 us | 111.4 us |
| flushed: evictRows 5,000 | 194.4 ms | 203.3 ms |
