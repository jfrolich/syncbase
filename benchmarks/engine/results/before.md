# Engine benchmark: before

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.

| operation | ts/hydrate | wasm/hydrate | ts/batch | wasm/batch |
| --- | --- | --- | --- | --- |
| load (total) | 295 ms | 4318 ms | 303 ms | 1374 ms |
| load, JS side | - | 51 ms | - | 46 ms |
| load, inside WASM | - | 4266 ms | - | 1328 ms |
| RSS growth after load | 285.8 MB | 213 MB | 252.8 MB | 346.3 MB |
| WASM memory after load | - | 81.7 MB | - | 244.3 MB |
| get, first read (p50) | 1.1 us | 62.5 us | 1.2 us | 5.9 us |
| get, repeated (p50) | 0.5 us | 61.9 us | 0.5 us | 5.4 us |
| count, 2,500 matches | 34.9 ms | 145.3 ms | 37.8 ms | 5.0 ms |
| list top 50 of 2,500, unsorted | 35.4 ms | 146.6 ms | 37.6 ms | 5.6 ms |
| list top 50 of 2,500, sorted by priority | 36.4 ms | 166.3 ms | 38.4 ms | 24.5 ms |
| full text top 20 | 77.6 ms | 21.1 ms | 80.9 ms | 1.2 ms |
| scanIndex, 2,500 rows | 5.4 ms | 159.4 ms | 5.8 ms | 18.4 ms |
| optimistic patch (applyLocal) | 7.3 ms | 131.8 us | 7.5 ms | 22.3 us |
| evictRows 5,000 (loaded rows) | 48.9 ms | 1003 ms | 51.6 ms | 2554.3 ms |
| flushL0 (WASM) | - | 0 ms | - | 0 ms |
| flushed: get, first read | - | 60.5 us | - | 62.6 us |
| flushed: get, repeated | - | 60.4 us | - | 62.5 us |
| flushed: count, 2,500 | - | 140.3 ms | - | 142.6 ms |
| flushed: list unsorted | - | 140.9 ms | - | 142.4 ms |
| flushed: list sorted | - | 160.6 ms | - | 159.9 ms |
| flushed: full text top 20 | - | 17.8 ms | - | 17.9 ms |
| flushed: scanIndex 2,500 | - | 154.3 ms | - | 155.4 ms |
| flushed: evictRows 5,000 | - | 900 ms | - | 966.2 ms |
