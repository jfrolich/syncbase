# Engine benchmark: fractional-baseline

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.4, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 1347 ms | 2212 ms |
| load, JS side | 156 ms | 196 ms |
| load, inside WASM | 1191 ms | 2016 ms |
| RSS growth after load | 181.3 MB | 219.7 MB |
| WASM memory after load | 108.1 MB | 183.4 MB |
| get, first read (p50) | 8.6 us | 9.8 us |
| get, repeated (p50) | 7.6 us | 8.3 us |
| count, 2,500 matches | 89.2 us | 84.4 us |
| list top 50 of 2,500, unsorted | 832.9 us | 905.3 us |
| list top 50 of 2,500, sorted by priority | 966.7 us | 1.0 ms |
| full text top 20 | 709.2 us | 730.1 us |
| scanIndex, 2,500 rows | 13.4 ms | 14.0 ms |
| linear list group: page of 100 of 500, by sortOrder | 1.6 ms | 1.7 ms |
| linear list group: count of 500 | 44.7 us | 45.1 us |
| linear search: team + title prefix, 100 by sortOrder | 360.4 us | 367.1 us |
| optimistic patch (applyLocal) | 30.8 us | 37.4 us |
| evictRows 5,000 (loaded rows) | 171.5 ms | 188.5 ms |
| flushL0 (WASM) | 1388 ms | 1453 ms |
| flushed: get, first read | 13.0 us | 13.1 us |
| flushed: get, repeated | 10.0 us | 9.6 us |
| flushed: count, 2,500 | 139.3 us | 142.3 us |
| flushed: list unsorted | 703.2 us | 725.4 us |
| flushed: list sorted | 1.1 ms | 987.0 us |
| flushed: full text top 20 | 581.6 us | 589.5 us |
| flushed: scanIndex 2,500 | 14.6 ms | 15.3 ms |
| flushed: linear group page | 1.4 ms | 1.5 ms |
| flushed: linear group count | 95.1 us | 97.9 us |
| flushed: linear search prefix | 381.6 us | 375.0 us |
| flushed: evictRows 5,000 | 451.5 ms | 467.6 ms |
