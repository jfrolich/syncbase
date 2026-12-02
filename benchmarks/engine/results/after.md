# Engine benchmark: after

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 3 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.

| operation | ts/hydrate | wasm/hydrate | ts/batch | wasm/batch |
| --- | --- | --- | --- | --- |
| load (total) | 290 ms | 392 ms | 313 ms | 725 ms |
| load, JS side | - | 38 ms | - | 45 ms |
| load, inside WASM | - | 354 ms | - | 681 ms |
| RSS growth after load | 282.7 MB | 265.6 MB | 256.7 MB | 301.8 MB |
| WASM memory after load | - | 154.6 MB | - | 193.3 MB |
| get, first read (p50) | 1.0 us | 2.6 us | 1.2 us | 2.8 us |
| get, repeated (p50) | 0.5 us | 1.9 us | 0.5 us | 2.3 us |
| count, 2,500 matches | 35.6 ms | 2.6 ms | 39.0 ms | 3.5 ms |
| list top 50 of 2,500, unsorted | 35.6 ms | 2.9 ms | 37.6 ms | 3.7 ms |
| list top 50 of 2,500, sorted by priority | 37.3 ms | 13.1 ms | 38.5 ms | 14.0 ms |
| full text top 20 | 77.3 ms | 702.4 us | 83.8 ms | 769.7 us |
| scanIndex, 2,500 rows | 5.4 ms | 4.8 ms | 5.3 ms | 5.7 ms |
| optimistic patch (applyLocal) | 7.5 ms | 10.8 us | 7.5 ms | 10.9 us |
| evictRows 5,000 (loaded rows) | 50 ms | 66.2 ms | 47.4 ms | 70.3 ms |
| flushL0 (WASM) | - | 721 ms | - | 768 ms |
| flushed: get, first read | - | 3.5 us | - | 3.5 us |
| flushed: get, repeated | - | 2.4 us | - | 2.5 us |
| flushed: count, 2,500 | - | 3.2 ms | - | 3.5 ms |
| flushed: list unsorted | - | 3.3 ms | - | 3.5 ms |
| flushed: list sorted | - | 15.7 ms | - | 15.2 ms |
| flushed: full text top 20 | - | 810.2 us | - | 897.1 us |
| flushed: scanIndex 2,500 | - | 5.1 ms | - | 5.1 ms |
| flushed: evictRows 5,000 | - | 448.1 ms | - | 458.3 ms |
