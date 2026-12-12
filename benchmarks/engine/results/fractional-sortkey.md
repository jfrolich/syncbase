# Engine benchmark: fractional-sortkey

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.4, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 1656 ms | 2763 ms |
| load, JS side | 167 ms | 203 ms |
| load, inside WASM | 1483 ms | 2561 ms |
| RSS growth after load | 177 MB | 214.2 MB |
| WASM memory after load | 106.6 MB | 182.8 MB |
| get, first read (p50) | 9.0 us | 10.5 us |
| get, repeated (p50) | 7.8 us | 8.8 us |
| count, 2,500 matches | 89.7 us | 82.1 us |
| list top 50 of 2,500, unsorted | 815.6 us | 952.8 us |
| list top 50 of 2,500, sorted by priority | 960.2 us | 1.1 ms |
| full text top 20 | 641.5 us | 753.4 us |
| scanIndex, 2,500 rows | 12.1 ms | 14.3 ms |
| linear list group: page of 100 of 500, by sortKey | 1.5 ms | 1.7 ms |
| linear list group: count of 500 | 44.3 us | 45.0 us |
| linear search: team + title prefix, 100 by sortKey | 349.2 us | 404.5 us |
| optimistic patch (applyLocal) | 29.4 us | 35.7 us |
| evictRows 5,000 (loaded rows) | 187.7 ms | 222.7 ms |
| flushL0 (WASM) | 1447 ms | 1553 ms |
| flushed: get, first read | 12.6 us | 13.3 us |
| flushed: get, repeated | 9.5 us | 10.2 us |
| flushed: count, 2,500 | 139.3 us | 141.1 us |
| flushed: list unsorted | 719.3 us | 749.8 us |
| flushed: list sorted | 977.8 us | 1.1 ms |
| flushed: full text top 20 | 571.7 us | 620.4 us |
| flushed: scanIndex 2,500 | 13.9 ms | 16.3 ms |
| flushed: linear group page | 1.4 ms | 1.6 ms |
| flushed: linear group count | 92.8 us | 97.4 us |
| flushed: linear search prefix | 372.3 us | 398.0 us |
| flushed: evictRows 5,000 | 448.1 ms | 461.9 ms |
