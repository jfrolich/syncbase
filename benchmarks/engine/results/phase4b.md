# Engine benchmark: phase4b

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.

| operation | ts/hydrate | wasm/hydrate | ts/batch | wasm/batch |
| --- | --- | --- | --- | --- |
| load (total) | 280 ms | 417 ms | 302 ms | 744 ms |
| load, JS side | - | 38 ms | - | 45 ms |
| load, inside WASM | - | 379 ms | - | 699 ms |
| RSS growth after load | 286 MB | 270.3 MB | 249.5 MB | 309.9 MB |
| WASM memory after load | - | 158.7 MB | - | 198.3 MB |
| get, first read (p50) | 1.0 us | 2.5 us | 1.2 us | 2.8 us |
| get, repeated (p50) | 0.5 us | 1.9 us | 0.5 us | 2.3 us |
| count, 2,500 matches | 35.1 ms | 7.7 us | 37.6 ms | 7.0 us |
| list top 50 of 2,500, unsorted | 35.0 ms | 1.8 ms | 37.2 ms | 1.6 ms |
| list top 50 of 2,500, sorted by priority | 35.4 ms | 1.3 ms | 38.2 ms | 1.4 ms |
| full text top 20 | 143.6 ms | 459.2 us | 150.7 ms | 431.9 us |
| scanIndex, 2,500 rows | 5.5 ms | 5.4 ms | 5.4 ms | 6.3 ms |
| optimistic patch (applyLocal) | 7.4 ms | 11.0 us | 7.5 ms | 11.5 us |
| evictRows 5,000 (loaded rows) | 51.3 ms | 67.1 ms | 48 ms | 71.2 ms |
| flushL0 (WASM) | - | 715 ms | - | 764 ms |
| flushed: get, first read | - | 3.5 us | - | 3.5 us |
| flushed: get, repeated | - | 2.5 us | - | 2.4 us |
| flushed: count, 2,500 | - | 2.3 ms | - | 2.4 ms |
| flushed: list unsorted | - | 4.3 ms | - | 4.3 ms |
| flushed: list sorted | - | 8.3 ms | - | 8.5 ms |
| flushed: full text top 20 | - | 3.0 ms | - | 3.0 ms |
| flushed: scanIndex 2,500 | - | 10.6 ms | - | 10.9 ms |
| flushed: evictRows 5,000 | - | 448.3 ms | - | 456.1 ms |
