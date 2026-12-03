# Engine benchmark: phase4b-step3

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.

| operation | ts/hydrate | wasm/hydrate | ts/batch | wasm/batch |
| --- | --- | --- | --- | --- |
| load (total) | 283 ms | 426 ms | 310 ms | 750 ms |
| load, JS side | - | 39 ms | - | 45 ms |
| load, inside WASM | - | 387 ms | - | 705 ms |
| RSS growth after load | 286.5 MB | 265.9 MB | 257 MB | 306.1 MB |
| WASM memory after load | - | 158.7 MB | - | 198.3 MB |
| get, first read (p50) | 1.0 us | 2.5 us | 1.2 us | 2.8 us |
| get, repeated (p50) | 0.5 us | 1.9 us | 0.5 us | 2.3 us |
| count, 2,500 matches | 35.6 ms | 6.8 us | 37.3 ms | 7.4 us |
| list top 50 of 2,500, unsorted | 36.0 ms | 254.5 us | 37.3 ms | 266.7 us |
| list top 50 of 2,500, sorted by priority | 36.4 ms | 301.5 us | 38.2 ms | 310.5 us |
| full text top 20 | 145.8 ms | 250.2 us | 151.8 ms | 260.1 us |
| scanIndex, 2,500 rows | 5.5 ms | 4.1 ms | 5.7 ms | 4.1 ms |
| optimistic patch (applyLocal) | 7.5 ms | 11.3 us | 7.5 ms | 11.6 us |
| evictRows 5,000 (loaded rows) | 48.6 ms | 68.5 ms | 49.3 ms | 71.1 ms |
| flushL0 (WASM) | - | 465 ms | - | 495 ms |
| flushed: get, first read | - | 3.6 us | - | 3.6 us |
| flushed: get, repeated | - | 2.4 us | - | 2.5 us |
| flushed: count, 2,500 | - | 45.5 us | - | 46.0 us |
| flushed: list unsorted | - | 399.4 us | - | 406.3 us |
| flushed: list sorted | - | 470.7 us | - | 475.2 us |
| flushed: full text top 20 | - | 361.5 us | - | 366.0 us |
| flushed: scanIndex 2,500 | - | 3.9 ms | - | 3.9 ms |
| flushed: evictRows 5,000 | - | 234.4 ms | - | 239.3 ms |
