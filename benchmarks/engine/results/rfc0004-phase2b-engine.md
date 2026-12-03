# Engine benchmark: rfc0004-phase2b-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.

| operation | ts/hydrate | wasm/hydrate | ts/batch | wasm/batch |
| --- | --- | --- | --- | --- |
| load (total) | 341 ms | 468 ms | 364 ms | 758 ms |
| load, JS side | - | 48 ms | - | 45 ms |
| load, inside WASM | - | 421 ms | - | 713 ms |
| RSS growth after load | 280.5 MB | 279.9 MB | 260.6 MB | 318.7 MB |
| WASM memory after load | - | 158.7 MB | - | 198.3 MB |
| get, first read (p50) | 1.2 us | 2.9 us | 1.3 us | 2.9 us |
| get, repeated (p50) | 0.7 us | 2.3 us | 0.8 us | 2.3 us |
| count, 2,500 matches | 38.7 ms | 8.0 us | 41.5 ms | 7.2 us |
| list top 50 of 2,500, unsorted | 39.8 ms | 282.2 us | 42.1 ms | 268.7 us |
| list top 50 of 2,500, sorted by priority | 42.4 ms | 321.0 us | 43.0 ms | 323.8 us |
| full text top 20 | 156.4 ms | 288.4 us | 153.3 ms | 265.9 us |
| scanIndex, 2,500 rows | 6.6 ms | 4.7 ms | 5.6 ms | 4.1 ms |
| optimistic patch (applyLocal) | 8.9 ms | 12.5 us | 7.5 ms | 11.9 us |
| evictRows 5,000 (loaded rows) | 57.1 ms | 79.4 ms | 51.4 ms | 76.6 ms |
| flushL0 (WASM) | - | 485 ms | - | 480 ms |
| flushed: get, first read | - | 4.1 us | - | 3.8 us |
| flushed: get, repeated | - | 2.9 us | - | 2.8 us |
| flushed: count, 2,500 | - | 45.8 us | - | 46.8 us |
| flushed: list unsorted | - | 434.4 us | - | 421.1 us |
| flushed: list sorted | - | 493.8 us | - | 491.8 us |
| flushed: full text top 20 | - | 374.7 us | - | 363.2 us |
| flushed: scanIndex 2,500 | - | 4.8 ms | - | 4.1 ms |
| flushed: evictRows 5,000 | - | 213 ms | - | 210.8 ms |
