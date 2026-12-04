# Engine benchmark: rfc0004-seeds-engine

50000 rows of about 1 KB, p50 of each operation, Bun 1.4.0, 1 run(s) per column (median).
Columns: engine / how the rows were loaded. "flushed" rows are read from row segments after `flushL0`.
The TypeScript engine (`ts/*` columns until RFC 0004 Phase 4) is gone; its last numbers are in `rfc0004-phase3b-engine.md`.

| operation | wasm/hydrate | wasm/batch |
| --- | --- | --- |
| load (total) | 444 ms | 785 ms |
| load, JS side | 46 ms | 50 ms |
| load, inside WASM | 398 ms | 735 ms |
| RSS growth after load | 297.6 MB | 351.5 MB |
| WASM memory after load | 182 MB | 220.9 MB |
| get, first read (p50) | 2.7 us | 3.0 us |
| get, repeated (p50) | 2.0 us | 2.4 us |
| count, 2,500 matches | 7.6 us | 7.0 us |
| list top 50 of 2,500, unsorted | 271.7 us | 282.4 us |
| list top 50 of 2,500, sorted by priority | 306.3 us | 310.1 us |
| full text top 20 | 241.9 us | 244.7 us |
| scanIndex, 2,500 rows | 4.5 ms | 4.7 ms |
| linear list group: page of 100 of 500, by sortOrder | 502.2 us | 530.9 us |
| linear list group: count of 500 | 17.1 us | 14.9 us |
| linear search: team + title prefix, 100 by sortOrder | 84.7 us | 96.3 us |
| optimistic patch (applyLocal) | 11.3 us | 11.7 us |
| evictRows 5,000 (loaded rows) | 73 ms | 82.8 ms |
| flushL0 (WASM) | 414 ms | 464 ms |
| flushed: get, first read | 3.8 us | 3.8 us |
| flushed: get, repeated | 2.5 us | 2.5 us |
| flushed: count, 2,500 | 47.4 us | 48.9 us |
| flushed: list unsorted | 405.6 us | 413.1 us |
| flushed: list sorted | 441.5 us | 445.4 us |
| flushed: full text top 20 | 334.9 us | 338.5 us |
| flushed: scanIndex 2,500 | 4.1 ms | 4.2 ms |
| flushed: linear group page | 489.4 us | 501.6 us |
| flushed: linear group count | 36.6 us | 36.0 us |
| flushed: linear search prefix | 100.8 us | 104.5 us |
| flushed: evictRows 5,000 | 174.8 ms | 186.3 ms |
