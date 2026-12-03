# Engine benchmark: rfc0004-phase1b

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.

| operation | ts/hydrate | wasm/hydrate | ts/batch | wasm/batch |
| --- | --- | --- | --- | --- |
| load (total) | 282 ms | 425 ms | 311 ms | 743 ms |
| load, JS side | - | 44 ms | - | 44 ms |
| load, inside WASM | - | 381 ms | - | 700 ms |
| RSS growth after load | 283 MB | 272 MB | 260.1 MB | 314.7 MB |
| WASM memory after load | - | 158.7 MB | - | 198.3 MB |
| get, first read (p50) | 1.0 us | 2.6 us | 1.2 us | 2.8 us |
| get, repeated (p50) | 0.5 us | 2.0 us | 0.5 us | 2.3 us |
| count, 2,500 matches | 35.1 ms | 7.9 us | 37.6 ms | 7.5 us |
| list top 50 of 2,500, unsorted | 34.8 ms | 255.3 us | 37.6 ms | 267.6 us |
| list top 50 of 2,500, sorted by priority | 36.5 ms | 304.2 us | 38.6 ms | 314.4 us |
| full text top 20 | 145.1 ms | 240.4 us | 151.4 ms | 264.8 us |
| scanIndex, 2,500 rows | 5.2 ms | 4.0 ms | 5.6 ms | 4.0 ms |
| optimistic patch (applyLocal) | 7.4 ms | 11.4 us | 7.5 ms | 11.5 us |
| evictRows 5,000 (loaded rows) | 49.6 ms | 70.2 ms | 50 ms | 75.6 ms |
| flushL0 (WASM) | - | 450 ms | - | 471 ms |
| flushed: get, first read | - | 3.6 us | - | 3.8 us |
| flushed: get, repeated | - | 2.4 us | - | 2.5 us |
| flushed: count, 2,500 | - | 45.7 us | - | 45.3 us |
| flushed: list unsorted | - | 398.2 us | - | 406.3 us |
| flushed: list sorted | - | 469.2 us | - | 464.2 us |
| flushed: full text top 20 | - | 355.5 us | - | 369.5 us |
| flushed: scanIndex 2,500 | - | 3.9 ms | - | 4.1 ms |
| flushed: evictRows 5,000 | - | 198.2 ms | - | 205.5 ms |
