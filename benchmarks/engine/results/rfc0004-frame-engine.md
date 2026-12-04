# Engine benchmark: rfc0004-frame-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 461 ms | 813 ms |
| load, JS side | 44 ms | 54 ms |
| load, inside WASM | 418 ms | 760 ms |
| RSS growth after load | 302.7 MB | 359.1 MB |
| WASM memory after load | 192.2 MB | 231.2 MB |
| get, first read (p50) | 2.7 us | 3.0 us |
| get, repeated (p50) | 2.0 us | 2.4 us |
| count, 2,500 matches | 6.8 us | 6.5 us |
| list top 50 of 2,500, unsorted | 274.8 us | 279.9 us |
| list top 50 of 2,500, sorted by priority | 318.2 us | 329.5 us |
| full text top 20 | 255.4 us | 270.3 us |
| scanIndex, 2,500 rows | 5.7 ms | 7.6 ms |
| linear list group: page of 100 of 500, by sortOrder | 509.4 us | 561.2 us |
| linear list group: count of 500 | 16.3 us | 16.2 us |
| linear search: team + title prefix, 100 by sortOrder | 92.0 us | 96.5 us |
| optimistic patch (applyLocal) | 11.2 us | 12.3 us |
| evictRows 5,000 (loaded rows) | 74.1 ms | 84.5 ms |
| flushL0 (WASM) | 434 ms | 482 ms |
| flushed: get, first read | 3.8 us | 3.9 us |
| flushed: get, repeated | 2.7 us | 2.6 us |
| flushed: count, 2,500 | 47.2 us | 48.4 us |
| flushed: list unsorted | 418.3 us | 425.9 us |
| flushed: list sorted | 465.4 us | 472.7 us |
| flushed: full text top 20 | 357.9 us | 362.6 us |
| flushed: scanIndex 2,500 | 6.9 ms | 7.1 ms |
| flushed: linear group page | 515.2 us | 508.9 us |
| flushed: linear group count | 36.3 us | 36.4 us |
| flushed: linear search prefix | 107.4 us | 106.2 us |
| flushed: evictRows 5,000 | 179.4 ms | 191.9 ms |
