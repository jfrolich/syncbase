# Search benchmark (RFC 0003 Phase 0)

Measures what a ranked full-text query costs on the server query path, so the
search index of [RFC 0003](../../docs/rfcs/0003-search-index-on-object-storage.md)
has a baseline to beat. Not part of `bun run test`.

```sh
bun run bench:search                                  # 100k and 1M rows (adds 300k if 1M cannot run)
bun run bench:search --sizes 100000,300000,1000000    # what results/2026-12-02-baseline.* ran
bun benchmarks/search/run.ts --sizes 100000           # one size
bun benchmarks/search/run.ts --sizes 100000 --classes rare_term,common_term --label try
bun benchmarks/search/run.ts --rebuild                # rebuild cached workspaces
bunx tsc --noEmit -p benchmarks/search/tsconfig.json  # typecheck (the root typecheck does not include benchmarks/)
```

Output: `results/<date>-<label>.json` (everything, including every run) and
`results/<date>-<label>.md` (the tables). The default label is `baseline`.

Environment: `SB_BENCH_MAX_RSS_GB` (default 6), `SB_BENCH_MAX_LOAD_MIN` (30),
`SB_BENCH_MAX_QUERY_MIN` (15), `SB_BENCH_COLD_RUNS` (3),
`SB_BENCH_WARM_RUNS` (3 warm runs after each cold run), `SB_BENCH_CACHE_DIR`
(default `.cache`; a load replaces the cached store of its size when the WASM
bundle changed, so build a new bundle's stores elsewhere to keep a baseline),
and two loader knobs,
`SB_BENCH_MAX_LOADED_ROWS` (unset: the sequencer default of 20,000) and
`SB_BENCH_RESTART_EVERY_ROWS` (unset: never).

The loader knobs exist because the default load is slow: most of its time is
the sequencer evicting rows from its in-memory engine after each
consolidation once more than `maxLoadedRows` are loaded
(`WorkspaceSequencer.evictColdRows` -> the engine's `evict_rows`, which rewrites the
engine's in-memory segments): 83% of CPU in a 40k-row profile, about 4 s per
1,000 rows, so a 1M-row load does not finish in 30 minutes. Turning eviction
off instead runs the engine out of wasm32 memory near 400k rows. Raising
`maxLoadedRows` and restarting the sequencer every N rows (a new engine and
`WorkspaceSequencer` over the same SQLite WAL and store, as a Durable Object
restart does) avoids both. They change load time and loader memory only:
a 30k-row workspace built with and without them has the same segments,
levels and posting bytes (data blocks differ by about 1 KB of 57 MB, from
timestamps). Both are recorded in `meta.json` and the results, and an
earlier aborted load of the same size is kept in
`.cache/<rows>/load-failures/` and reported next to it:

```sh
SB_BENCH_MAX_LOADED_ROWS=150000 SB_BENCH_RESTART_EVERY_ROWS=100000 bun benchmarks/search/src/load.ts 1000000
```

## What it does

1. **Generate** (`src/generator.ts`). `Issue` rows, each a pure function of
   `(seed, index)`: `title` (5-12 words) and `description` (30-200 words),
   both `fullText`, drawn from a Zipfian vocabulary of 50,000 pseudo-words
   (exponent 1.07); indexed `teamId` (20 teams, the largest about 5x the
   smallest) and `status` (6 values); sync group `team:<teamId>`. While
   generating it counts, exactly, how many descriptions contain each word,
   overall and per team.
2. **Load** (`src/load.ts`, one Bun process per size). Commits of 100 puts
   through `WorkspaceSequencer` over a `FileSystemObjectStore` in
   `.cache/<rows>/store`, the way a server does: in-memory SQLite hot WAL,
   default consolidation thresholds (200 events or 256 KB), delta packs, and
   automatic leveled compaction with default options (16 MB segment cap,
   fan-in 8), as `createClusterSyncbaseServer` sets it. At the end the WAL is
   consolidated and compaction drained, so every row is in object storage.
   The store and `meta.json` (frequencies, timings) are cached; a rerun
   reuses them unless the generator version or the WASM bundle changed. The
   loader aborts once its RSS passes the limit or the load passes the time
   limit, and writes `.cache/<rows>/failure.json` (the row it stopped at,
   RSS, elapsed time); the driver reports that failure instead of retrying it
   until `--rebuild`.
3. **Layout** (`src/store-stats.ts`). Segment count per level, bytes, and the
   share of segment bytes in posting blocks, data blocks and footers, read
   from every segment's `SBSEG001` trailer and footer.
4. **Query** (`src/query-runner.ts`, one Bun process per size and query
   class, so its peak RSS belongs to that class). Each class runs cold (a new
   reader: empty in-process caches) and then warm (the same reader again),
   through a `CountingObjectStore`.

## Query classes (`src/query-classes.ts`)

Terms are chosen from the exact frequencies, by their rank in descending
document frequency (df), and the df of every term is in the output. All
ranked classes use `limit: 10`, `sort: [{ field: "_score", direction: "desc" }]`
on the `description` field; the caller sees all 20 teams unless noted.

| id | query |
| --- | --- |
| `rare_term` | the term with the smallest non-zero df |
| `common_term` | the term with the largest df |
| `common_term_total` | `common_term` with `includeTotal: true` |
| `and2` | one text clause with the terms of df rank 50 and 500 (today's text clauses are AND) |
| `and5` | one text clause with the terms of df rank 5, 15, 40, 100, 250 |
| `or5` | the same five terms as an `or` of five text clauses |
| `text_team_filter` | term of df rank 500 AND `teamId = team-03` |
| `text_one_group` | the same term, caller only in sync group `team:team-03` |
| `eq_team` | `teamId = team-03`, `limit: 50`, no text (comparison) |

*matches* in the table is the exact number of matching rows where the
generator knows it (single-term classes, per team for the filtered ones) or
the engine's `total` for `common_term_total`.

## Columns

| column | meaning |
| --- | --- |
| reads | object reads: whole-object `get`s plus range `get`s (each is one request to R2/S3) |
| objects | distinct object keys touched |
| bytes | body bytes returned by those reads (decimal units) |
| ms | median wall time of the query call in the runner process. The store is a local directory, usually in the OS page cache, so this is CPU and copying, not network latency |
| cpu ms | median user + system CPU time of the runner process during the query |
| peak RSS | `getrusage` max RSS of the runner process, which ran only this class (all its cold and warm runs, with a forced GC between runs). It is the high-water mark of that process, so it includes the Bun + WASM baseline (about 80 MB, `baselineRssBytes` in the JSON). For one query alone, run with `SB_BENCH_COLD_RUNS=1 SB_BENCH_WARM_RUNS=0` |
| cold / warm | cold: first query on a fresh reader; warm: the same reader again. Reads and bytes are identical across runs of one mode (`countsStable` in the JSON) |

The JSON also has bytes and objects per object class (`manifest`,
`manifests`, `segments`, `packs`, `index`), min/max times, the top ids of
each query, response size and the load and layout details.

To estimate R2 latency from the counts: today's path does one `manifest.json`
read, one levels-manifest read (cold only), then all segment `get`s in
parallel, so it is about three round trips whose duration is dominated by
transferring `bytes`.

## Plugging in another implementation

The generator, the cached workspace, the query classes and the counting store
know nothing about the implementation under test. An implementation is a
`SearchImplementation` (`src/implementation.ts`):

```ts
export const myImplementation: SearchImplementation = {
  name: "rfc0003-index",
  async open(store, ctx) {
    // Build a reader over `store` (a CountingObjectStore). Everything it reads must go through `store`.
    return { query: async (spec, syncGroups) => ({ hits, total, ids }) };
  },
};
```

1. Add it to `IMPLEMENTATIONS` in `src/query-runner.ts`.
2. If it needs a different storage layout (index files, segment v6), it
   builds its own workspace: bump `GENERATOR_VERSION` only if the rows change;
   otherwise the WASM bundle hash already invalidates the cache when the
   format changes, and the loader rebuilds through the new write path.
3. Run `bun benchmarks/search/run.ts --impl rfc0003-index --label rfc0003`
   and compare its `results/<date>-rfc0003.md` with the baseline. The top ids
   in the JSON let a run check that both implementations return the same
   matches (scores differ by design: RFC 0003 changes BM25 statistics).
