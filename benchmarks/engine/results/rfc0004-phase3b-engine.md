# Engine benchmark: rfc0004-phase3b-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 1 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.

| operation | ts/hydrate | wasm/hydrate | ts/batch | wasm/batch |
| --- | --- | --- | --- | --- |
| load (total) | 375 ms | 621 ms | 389 ms | 980 ms |
| load, JS side | - | 45 ms | - | 53 ms |
| load, inside WASM | - | 576 ms | - | 927 ms |
| RSS growth after load | 335.3 MB | 333.5 MB | 354.4 MB | 391.2 MB |
| WASM memory after load | - | 221.9 MB | - | 260.9 MB |
| get, first read (p50) | 1.1 us | 2.7 us | 1.5 us | 3.0 us |
| get, repeated (p50) | 0.6 us | 2.0 us | 0.6 us | 2.4 us |
| count, 2,500 matches | 39.2 ms | 8.3 us | 46.7 ms | 6.8 us |
| list top 50 of 2,500, unsorted | 40.0 ms | 276.1 us | 47.7 ms | 286.8 us |
| list top 50 of 2,500, sorted by priority | 40.2 ms | 313.9 us | 48.2 ms | 326.2 us |
| full text top 20 | 151.4 ms | 250.3 us | 168.8 ms | 272.2 us |
| scanIndex, 2,500 rows | 5.7 ms | 4.2 ms | 6.7 ms | 4.5 ms |
| linear list group: page of 100 of 500, by sortOrder | 37.1 ms | 517.8 us | 49.4 ms | 550.4 us |
| linear list group: count of 500 | 38.3 ms | 17.2 us | 48.2 ms | 15.0 us |
| linear search: team + title prefix, 100 by sortOrder | 42.1 ms | 91.2 us | 51.3 ms | 104.0 us |
| optimistic patch (applyLocal) | 9.3 ms | 14.0 us | 9.4 ms | 14.3 us |
| evictRows 5,000 (loaded rows) | 64 ms | 94.7 ms | 63.8 ms | 102.7 ms |
| flushL0 (WASM) | - | 779 ms | - | 834 ms |
| flushed: get, first read | - | 3.9 us | - | 4.1 us |
| flushed: get, repeated | - | 2.6 us | - | 2.7 us |
| flushed: count, 2,500 | - | 51.8 us | - | 50.1 us |
| flushed: list unsorted | - | 428.0 us | - | 442.0 us |
| flushed: list sorted | - | 463.5 us | - | 470.5 us |
| flushed: full text top 20 | - | 369.2 us | - | 367.2 us |
| flushed: scanIndex 2,500 | - | 4.9 ms | - | 5.0 ms |
| flushed: linear group page | - | 538.1 us | - | 515.6 us |
| flushed: linear group count | - | 39.2 us | - | 38.3 us |
| flushed: linear search prefix | - | 111.7 us | - | 117.1 us |
| flushed: evictRows 5,000 | - | 219.1 ms | - | 227 ms |
