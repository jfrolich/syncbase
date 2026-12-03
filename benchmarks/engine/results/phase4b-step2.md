# Engine benchmark: phase4b-step2

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.

| operation | ts/hydrate | wasm/hydrate | ts/batch | wasm/batch |
| --- | --- | --- | --- | --- |
| load (total) | 285 ms | 427 ms | 305 ms | 749 ms |
| load, JS side | - | 38 ms | - | 45 ms |
| load, inside WASM | - | 389 ms | - | 705 ms |
| RSS growth after load | 281.5 MB | 263.2 MB | 253.3 MB | 310.1 MB |
| WASM memory after load | - | 158.7 MB | - | 198.3 MB |
| get, first read (p50) | 1.0 us | 2.5 us | 1.2 us | 2.8 us |
| get, repeated (p50) | 0.5 us | 2.0 us | 0.5 us | 2.3 us |
| count, 2,500 matches | 35.2 ms | 6.8 us | 38.1 ms | 6.4 us |
| list top 50 of 2,500, unsorted | 35.4 ms | 1.9 ms | 37.6 ms | 1.6 ms |
| list top 50 of 2,500, sorted by priority | 36.0 ms | 1.3 ms | 38.4 ms | 1.4 ms |
| full text top 20 | 144.9 ms | 468.0 us | 152.0 ms | 428.0 us |
| scanIndex, 2,500 rows | 5.4 ms | 5.5 ms | 5.4 ms | 6.3 ms |
| optimistic patch (applyLocal) | 7.4 ms | 11.1 us | 7.5 ms | 11.5 us |
| evictRows 5,000 (loaded rows) | 50 ms | 68.3 ms | 49.6 ms | 71.4 ms |
| flushL0 (WASM) | - | 463 ms | - | 495 ms |
| flushed: get, first read | - | 3.5 us | - | 3.6 us |
| flushed: get, repeated | - | 2.4 us | - | 2.5 us |
| flushed: count, 2,500 | - | 2.6 ms | - | 2.6 ms |
| flushed: list unsorted | - | 4.2 ms | - | 4.3 ms |
| flushed: list sorted | - | 8.2 ms | - | 8.4 ms |
| flushed: full text top 20 | - | 3.1 ms | - | 3.2 ms |
| flushed: scanIndex 2,500 | - | 10.6 ms | - | 11.3 ms |
| flushed: evictRows 5,000 | - | 230.4 ms | - | 236.8 ms |
