# Engine benchmark: rfc0004-phase1

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.

| operation | ts/hydrate | wasm/hydrate | ts/batch | wasm/batch |
| --- | --- | --- | --- | --- |
| load (total) | 282 ms | 424 ms | 308 ms | 746 ms |
| load, JS side | - | 38 ms | - | 45 ms |
| load, inside WASM | - | 387 ms | - | 701 ms |
| RSS growth after load | 280.7 MB | 269.8 MB | 255.7 MB | 307.4 MB |
| WASM memory after load | - | 158.7 MB | - | 198.3 MB |
| get, first read (p50) | 1.0 us | 2.5 us | 1.2 us | 2.8 us |
| get, repeated (p50) | 0.5 us | 1.9 us | 0.5 us | 2.3 us |
| count, 2,500 matches | 36.2 ms | 7.8 us | 37.4 ms | 7.5 us |
| list top 50 of 2,500, unsorted | 36.1 ms | 258.1 us | 37.4 ms | 268.0 us |
| list top 50 of 2,500, sorted by priority | 36.8 ms | 304.2 us | 38.0 ms | 306.2 us |
| full text top 20 | 148.3 ms | 244.8 us | 151.2 ms | 258.2 us |
| scanIndex, 2,500 rows | 5.4 ms | 4.1 ms | 5.5 ms | 4.1 ms |
| optimistic patch (applyLocal) | 7.4 ms | 11.3 us | 7.5 ms | 11.5 us |
| evictRows 5,000 (loaded rows) | 53.2 ms | 68.6 ms | 49 ms | 71.1 ms |
| flushL0 (WASM) | - | 465 ms | - | 493 ms |
| flushed: get, first read | - | 3.5 us | - | 3.6 us |
| flushed: get, repeated | - | 2.5 us | - | 2.5 us |
| flushed: count, 2,500 | - | 45.1 us | - | 46.7 us |
| flushed: list unsorted | - | 380.0 us | - | 396.3 us |
| flushed: list sorted | - | 465.0 us | - | 473.9 us |
| flushed: full text top 20 | - | 359.5 us | - | 365.7 us |
| flushed: scanIndex 2,500 | - | 3.9 ms | - | 4.0 ms |
| flushed: evictRows 5,000 | - | 232.7 ms | - | 237.9 ms |
