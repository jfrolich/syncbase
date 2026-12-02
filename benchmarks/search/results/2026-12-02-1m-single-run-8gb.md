# Search benchmark baseline, 2026-12-02

Implementation: `today-worker-sync-query`. Host: darwin arm64, Bun 1.4.0, 10 cores.

Columns: *reads* = object `get`s (whole) + range `get`s; *objects* = distinct keys; *bytes* = body bytes read; *ms* = median wall time and *cpu ms* = median user+system CPU time, both in the runner process (store on local disk in the OS page cache, so no network latency); *peak RSS* = `getrusage` max RSS of the runner process, which ran only this class. Cold = fresh reader (empty in-process caches); warm = the same reader again. Bytes are decimal (1 MB = 10^6 B).

## 300,000 rows

Load: 1194 s, peak RSS 1.65 GB, 1500 consolidations, 412 compactions (cached store reused). Text: 172.0 MB.

Store: 274 segments (L0: 4, L1: 89, L2: 181; 83 dedup-only), segment bytes 563.7 MB (largest 3.3 MB), total stored 797.5 MB (manifest 2.7 KB, manifests 132.1 KB, packs 233.6 MB, segments 563.7 MB). Posting blocks 267.2 MB = 47.4% of segment bytes (full-text 45.7%); data blocks 206.9 MB; footers 89.6 MB.

| query | terms (df) | matches | hits | cold reads | cold objects | cold bytes | cold ms | cold cpu ms | warm reads | warm bytes | warm ms | peak RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| rare_term | jahahex (19) | 19 | 10 | 193 | 193 | 549.4 MB | 797 | 511 | - |  |  | 1.52 GB |
| common_term | do (299,727) | 299727 | 10 | 193 | 193 | 549.4 MB | 6447 | 6863 | - |  |  | 3.36 GB |
| common_term_total | do (299,727) | 299727 (total) | 10 | 193 | 193 | 549.4 MB | 6364 | 6755 | - |  |  | 3.35 GB |
| and2 | ro (56,103), nejun (5,365) |  | 10 | 193 | 193 | 549.4 MB | 391 | 766 | - |  |  | 1.74 GB |
| and5 | co (246,258), sto (147,578), to (68,963), jivun (28,410), hagan (11,194) |  | 10 | 193 | 193 | 549.4 MB | 537 | 913 | - |  |  | 1.74 GB |
| or5 | co (246,258), sto (147,578), to (68,963), jivun (28,410), hagan (11,194) |  | 10 | 193 | 193 | 549.4 MB | 12113 | 12511 | - |  |  | 3.25 GB |
| text_team_filter | nejun (5,365) | 404 | 10 | 193 | 193 | 549.4 MB | 358 | 728 | - |  |  | 1.73 GB |
| text_one_group | nejun (5,365) | 404 | 10 | 193 | 193 | 549.4 MB | 372 | 750 | - |  |  | 1.70 GB |
| eq_team | - | 22670 | 50 | 193 | 193 | 549.4 MB | 464 | 820 | - |  |  | 1.73 GB |

## 1,000,000 rows

Load: 569 s, peak RSS 3.33 GB, 5000 consolidations, 1960 compactions, **sequencer `maxLoadedRows` 150000 and a sequencer restart every 100000 rows** (load knobs: change load time and memory, not the stored layout) (cached store reused). Text: 573.1 MB.

Earlier aborted load of this size:

```json
{
  "rows": 1000000,
  "stoppedAtRow": 450400,
  "reason": "load time over 30 min",
  "elapsedMs": 1800134,
  "rssBytes": 1574961152,
  "peakRssBytes": 1575043072,
  "flushes": 2252,
  "compactions": 694,
  "generatorVersion": 1,
  "wasmBundleHash": "02d80e6633d7f98c",
  "limits": {
    "maxRssBytes": 6442450944,
    "maxMs": 1800000
  },
  "maxLoadedRows": "default",
  "note": "Default sequencer settings. The 300k load ran concurrently from about minute 9 to minute 29 (separate process, single-threaded each, 10-core host). Progress was linear at about 4 s per 1,000 rows from 100k rows on, so the full 1M load would take about 70 min; profile at 40k rows: 83% of CPU in WorkspaceSequencer eviction (Rust evict_rows)."
}
```

Earlier aborted load of this size:

```json
{
  "rows": 1000000,
  "generatorVersion": 1,
  "wasmBundleHash": "02d80e6633d7f98c",
  "maxLoadedRows": 2000000,
  "restartEveryRows": null,
  "stoppedAtRow": "between 400000 and 450000 (last progress line: 400000 rows, 228 s, rss 5.00 GB)",
  "reason": "WASM out of memory: RuntimeError: Unreachable code should not be executed (evaluating 'wasm.buildSegmentFromRowsWithVersion(...)') in WorkspaceSequencer.flushL0ToR2, because the sequencer engine kept every loaded row and wasm32 linear memory is capped at 4 GB",
  "note": "Second attempt, with eviction effectively off (SB_BENCH_MAX_LOADED_ROWS=2000000) to avoid the eviction cost of the default load. Recorded by hand: the process crashed with an uncaught error rather than the loader's RSS/time abort."
}
```

Store: 821 segments (L1: 46, L2: 540, L3: 235; 196 dedup-only), segment bytes 1.88 GB (largest 3.3 MB), total stored 2.66 GB (manifest 175 B, manifests 413.0 KB, packs 778.8 MB, segments 1.88 GB). Posting blocks 890.1 MB = 47.4% of segment bytes (full-text 45.7%); data blocks 689.1 MB; footers 298.3 MB.

| query | terms (df) | matches | hits | cold reads | cold objects | cold bytes | cold ms | cold cpu ms | warm reads | warm bytes | warm ms | peak RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| rare_term | lotifox (97) | 97 | 10 | 627 | 627 | 1.83 GB | 1112 | 2302 | - |  |  | 5.60 GB |
| common_term | do (999,058) | 999058 | FAILED: exit 2 | | | | | | | | | 7.12 GB (sampled) |
| common_term_total | do (999,058) | 999058 | FAILED: exit 2 | | | | | | | | | 6.96 GB (sampled) |
| and2 | ro (186,533), zubrin (17,959) |  | 10 | 627 | 627 | 1.83 GB | 1313 | 2529 | - |  |  | 5.56 GB |
| and5 | co (820,227), sto (492,842), to (227,828), doban (95,138), rovon (37,328) |  | 10 | 627 | 627 | 1.83 GB | 1840 | 3069 | - |  |  | 5.56 GB |
| or5 | co (820,227), sto (492,842), to (227,828), doban (95,138), rovon (37,328) |  | FAILED: exit 2 | | | | | | | | | 7.02 GB (sampled) |
| text_team_filter | zubrin (17,959) | 1302 | 10 | 627 | 627 | 1.83 GB | 1198 | 2412 | - |  |  | 5.46 GB |
| text_one_group | zubrin (17,959) | 1302 | 10 | 627 | 627 | 1.83 GB | 1312 | 2549 | - |  |  | 5.59 GB |
| eq_team | - | 75230 | 50 | 627 | 627 | 1.83 GB | 1864 | 3079 | - |  |  | 5.67 GB |

Failures:

- `common_term`: exit 2 after 19.9 s, max sampled RSS 7.12 GB; error: `[error] query failed after 19786 ms, 627 reads, 1830173531 bytes read, rss 7381925888 bytes: Error: /sync/query 400: {"error":"Unreachable code should not be executed (evaluating 'wasm.executeDeclarativeQueryOnSegments(ptr0, len0, segment_blobs, ptr1, len1, ptr2, len2, ptr3, len3)')"}`
- `common_term_total`: exit 2 after 19.9 s, max sampled RSS 6.96 GB; error: `[error] query failed after 19754 ms, 627 reads, 1830173531 bytes read, rss 7193100288 bytes: Error: /sync/query 400: {"error":"Unreachable code should not be executed (evaluating 'wasm.executeDeclarativeQueryOnSegments(ptr0, len0, segment_blobs, ptr1, len1, ptr2, len2, ptr3, len3)')"}`
- `or5`: exit 2 after 20.1 s, max sampled RSS 7.02 GB; error: `[error] query failed after 20030 ms, 627 reads, 1830173531 bytes read, rss 7428177920 bytes: Error: /sync/query 400: {"error":"Unreachable code should not be executed (evaluating 'wasm.executeDeclarativeQueryOnSegments(ptr0, len0, segment_blobs, ptr1, len1, ptr2, len2, ptr3, len3)')"}`

## Notes

- Runs per query class: 1 cold, each followed by 0 warm, all in one process. Limits: RSS 8.0 GiB (sampled every 500 ms with `ps`), load 30 min, query class 15 min.
- 1000000 rows did not complete within the limits; added 300000 rows.
