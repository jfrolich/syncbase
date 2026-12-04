# Engine benchmark: rfc0004-tail-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 458 ms | 760 ms |
| load, JS side | 41 ms | 43 ms |
| load, inside WASM | 416 ms | 716 ms |
| RSS growth after load | 256.8 MB | 300.9 MB |
| WASM memory after load | 105.9 MB | 180 MB |
| get, first read (p50) | 2.7 us | 2.8 us |
| get, repeated (p50) | 2.1 us | 2.4 us |
| count, 2,500 matches | 6.8 us | 6.5 us |
| list top 50 of 2,500, unsorted | 286.0 us | 276.7 us |
| list top 50 of 2,500, sorted by priority | 323.4 us | 332.2 us |
| full text top 20 | 245.5 us | 265.1 us |
| scanIndex, 2,500 rows | 3.7 ms | 4.1 ms |
| linear list group: page of 100 of 500, by sortOrder | 515.1 us | 508.2 us |
| linear list group: count of 500 | 16.3 us | 16.5 us |
| linear search: team + title prefix, 100 by sortOrder | 102.7 us | 102.0 us |
| optimistic patch (applyLocal) | 12.3 us | 11.5 us |
| evictRows 5,000 (loaded rows) | 64.1 ms | 69 ms |
| flushL0 (WASM) | 450 ms | 472 ms |
| flushed: get, first read | 3.8 us | 3.8 us |
| flushed: get, repeated | 2.8 us | 2.8 us |
| flushed: count, 2,500 | 47.4 us | 48.4 us |
| flushed: list unsorted | 419.9 us | 421.2 us |
| flushed: list sorted | 472.9 us | 476.0 us |
| flushed: full text top 20 | 352.8 us | 350.3 us |
| flushed: scanIndex 2,500 | 4.1 ms | 4.1 ms |
| flushed: linear group page | 522.3 us | 508.8 us |
| flushed: linear group count | 36.5 us | 36.2 us |
| flushed: linear search prefix | 111.0 us | 108.3 us |
| flushed: evictRows 5,000 | 171.5 ms | 175.3 ms |
