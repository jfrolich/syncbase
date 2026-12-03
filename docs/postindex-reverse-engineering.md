# Reverse Engineering Linear's `@linear/postindex` (v20.0.0) & Syncbase Query Engine Design

This document captures architectural findings from inspecting Linear's production client bundle (`@linear/postindex` v20.0.0 — *"A browser-first embedded inverted-index database"*), compares it against `syncbase`'s existing storage/sync stack, and lays out the phased architecture for the `syncbase` query engine.

---

## 1. How Linear Built Postindex

### 1.1 Multi-Worker & Multi-Tab Runtime Topology

Postindex splits browser execution across **three dedicated Web Workers** (all served from one bundle, differentiated by a `role` bootstrap message) plus a tiny **SharedWorker matchmaker** (`postindex-broker.js`):

```
Main Thread (Tab A: Owner)  <── MessageChannel ──>  Engine Worker (WASM + HOT index + Query Planner + VFS cache)
                                                      ├── MessageChannel ──> WAL Worker (OPFS SyncAccessHandle, append/rotate/replay)
                                                      └── MessageChannel ──> Segment Worker (WASM: freeze HOT -> PXQ2, compaction, snapshot import)

Main Thread (Tab B: Follower) <── Web Locks + BroadcastChannel election; SharedWorker broker pairs direct MessageChannel to Owner
```

Key design choices:
- **Zero-copy WASM ABI**: No `wasm-bindgen` overhead. Uses a fixed 16-byte binary RPC header (`MAGIC`, `VERSION = 63`, `TAG`, `REQUEST_ID`, `PAYLOAD_LENGTH`), a shared linear-memory I/O arena (`postindex_io_arena_ptr/len`), and 8 host imports:
  - `postindex_vfs.{size, read, write, flush, truncate}` backed by synchronous OPFS `FileSystemSyncAccessHandle` (with `{ mode: "read-only" }` so `engine` and `segment` workers concurrently read immutable `.pxq2` files).
  - `postindex_scheduler.{cancelled, now_ms, foreground_epoch}` backed by `SharedArrayBuffer` `Atomics.load`, enabling cooperative cancellation and letting background compaction yield to foreground queries.
  - Explicit allocator telemetry (`postindex_allocator_live_bytes`, `postindex_allocator_peak_bytes`) enforced against a 512 MiB managed memory envelope inside a 1 GiB WASM heap.
- **SharedWorker as matchmaker only**: The SharedWorker does **not** run the database. Tabs elect an owner via Web Locks + BroadcastChannel; the SharedWorker merely pairs `(owner, follower)` registrations and transfers a direct `MessageChannel` port pair so bulk `ArrayBuffer` payloads transfer directly between tabs.
- **Background work never blocks queries**: Freezing HOT layers into immutable `.pxq2` segments, streaming compaction, and streaming snapshot imports all run in the separate `segment` worker and are installed into `engine` via atomic manifest transitions.
- **Client-side micro-batching**: Concurrent `get()`/`getMany()` calls coalesce into batched `read` RPCs; concurrent `write()` calls coalesce into WAL frames (up to 64 MiB); `read([...])` / `readSnapshot([...])` execute multiple queries/counts/gets at one exact `commitSeq`.

---

### 1.2 Storage & Indexing: HOT Index + PXQ2 v13 Columnar/Inverted Segments

Postindex is an LSM-like embedded inverted+columnar index:

1. **In-Memory HOT Index (`hot_index`)**:
   - Mutable active generation + frozen immutable resident layers (`MAX_RESIDENT_LAYERS = 8`).
   - Reads visit resident layers and subtract the shadow (tombstones/updates) of newer layers. Keeping layers ≤ 8 avoids the 4–10× slowdown Linear measured at 64 layers.
   - Flushing freezes a generation (`<= 100 MiB` active WAL / `64 MiB` HOT) into a transient frozen-segment transfer buffer (`<= 128 MiB`) sent to the `segment` worker.

2. **Immutable Segment Format (`PXQ2` v13)**:
   - Fixed 32-byte header and 32-byte footer (directory offset, length, checksums) so readers open from the end of the file.
   - Fixed 60-byte directory entries with a shared string table.
   - Rich section kinds inside every segment:
     - `identity` (9 B/record: `u32 doc_id`, `u32 key_ordinal`, `u8 deleted`)
     - `keyLookup` & `keyLookupUuid` (16-byte binary UUIDs instead of 36-byte strings!)
     - `keyBloom` — **256-bit 8-lane split-block Bloom filter** at 40 bits/key (~2^-16 false-positive rate, one contiguous block probe)
     - `posting` — inverted posting lists (stored as exact postings up to `MAX_RANGE_EXACT_POSTING_VALUES = 1024` distinct values per field; higher-cardinality fields fall back to range value blocks)
     - `rangeValue` & `columnValue` & `fieldPresence` & `valueFilter` — columnar sort/range/presence blocks
     - `encodedGroup` — **compressed columnar cascades** (max 64 vectors/group) supporting **Frame-of-Reference (FoR)**, **Dictionary**, **Run-End**, **Delta**, and binary **UUID** codecs, plus per-vector min/max statistics (up to 256 B scalars) for block pruning!
     - `document` (`8 KiB` decoded target blocks for fast scattered point reads) & `chunkedDocument` (`256 KiB` independent chunks for large sources up to 256 MiB)
     - `allDocuments` & `touched` docsets
   - **VFS Cache & Span Coalescing**:
     - Two-tier cache: `64 MiB` **pinned index tier** (query index blocks are never evicted; Linear's 118K-record corpus uses only 8.3 MB of index blocks!) + `32 MiB` LRU tier for key/document blocks.
     - **Read span coalescing**: `VFS_READ_GAP_BYTES = 64 KiB`, `VFS_READ_SPAN_BYTES = 128 KiB` (measured OPFS latency in Chromium: ~87 µs fixed + ~1 µs/KiB, so reading across a 64 KiB gap is cheaper than a second read).
   - **Cross-Segment Term Router**: In-memory exact-term -> segment-bitmask map (capped at `65,536` term refs / `4 MiB`), skipping segments that cannot contain a queried term.
   - **Size-Tiered + Prefix Compaction**: `DEFAULT_FAN_IN = 4`, `DEFAULT_MAX_SEGMENTS = 12`, `DEFAULT_MAX_OUTPUT_BYTES = 64 MiB`, `DEFAULT_RECLAIM_THRESHOLD_BPS = 2000` (20% dead bytes), `DEFAULT_MIN_GROWTH_BPS = 25000` (2.5× growth threshold to avoid repeatedly rewriting a huge base segment for minor count reduction).

3. **Roaring-Style Hybrid `DocSet` (`crates/postindex-core/src/docset/`)**:
   - 32-bit doc IDs split into high 16-bit container keys and low 16-bit positions (`CONTAINER_BITS = 16`):
     - `Array`: sorted `u16` list up to `ARRAY_CONTAINER_LIMIT = 4096` entries (at 4096 × 2 B = 8 KiB, matches bitmap size).
     - `Bitmap`: fixed `1024 × u64` bitset (8 KiB) for dense sets.
     - `Run`: run-length encoded `(start, len)` intervals for contiguous runs.

4. **Order-Preserving Canonical Value Encoding**:
   Every indexed scalar is encoded to a canonical byte-comparable string (`MAX_INDEXED_VALUE_BYTES = 4096`):
   - Keyword/Text: `s:<utf8>`
   - Boolean: `b:0` / `b:1`
   - Signed `i64`: `i:<hex((v + 2^63))>` (16 hex chars, sign bit flipped)
   - Unsigned `u64`: `u:<hex(v)>` (16 hex chars)
   - Finite `f64`: `f:<hex(order_preserving_ieee754(v))>` (`-0.0 -> +0.0`; positive flips sign bit, negative flips all 64 bits)
   - Datetime (`iso8601`, `unix-seconds`, `unix-milliseconds`): normalized to UTC `i64` ms -> `i:<hex>`

---

### 1.3 Query DSL, Optimizer, Execution & `EXPLAIN`

1. **Unified Query Surface**:
   - Supports both fluent builder (`db.query().from("issue").where(...).sort(...).limit(50)`) and plain object literal (`db.query({ from, where, sort, select, limit, after, total })`).
   - Filter AST kinds: `all`, `eq`, `in`, `exists`, `range` (`gt`/`gte`/`lt`/`lte`), `text` (standard analyzer + BM25), `and`, `or`, `not`.
   - Cursor pagination (`page.cursor`, `page.hasNext`): base64url JSON `{ version, index, binding: hash(index, indexId, filter, sort), generation: commitSeq }`. Stale cursors fail explicitly when the read generation changes unless pinned in a `scan()`.
   - Analytics/Aggregates: `select` map mixing group keys (`"field"`, `unnest("labels")`, `dateTrunc("day", "createdAt")`) and measures (`count("*")`, `count`, `sum`, `avg`, `min`, `max` — with `unnest` element support), plus `groupBy`, `having`, `orderBy`, `limit`.

2. **E-Graph Equality Saturation + Cascades Memo Optimizer (`crates/postindex-core/src/query/optimizer/`)**:
   - **Logical -> Set-Algebra IR**: `all-documents`, `empty`, `exact`, `in`, `exists`, `range`, `opaque-text`, `intersect`, `union`, `difference`.
   - **13 Set-Algebra Rewrite Rules**:
     `intersect-empty`, `intersect-all-left`, `intersect-all-right`, `intersect-self`, `union-all`, `union-empty-left`, `union-empty-right`, `union-self`, `difference-empty-right`, `difference-empty-left`, `difference-all`, `difference-self`, `difference-subset`.
   - **Deterministic Work Budget (not wall-clock)**: `MAX_ITERATIONS = 8`, `MAX_NODES = 4096`, `MAX_MEMO_KEYS = 4096`, `MAX_WORK = 65536`. Counting work units instead of microseconds ensures WASM JIT warm-up never changes plan selection!
   - **Multi-Objective Pareto Frontier**: Keeps up to `FRONTIER_WIDTH = 4` non-dominated candidate plans per memo key priced on `(foregroundBytes, peakTempBytes, cpuUnits, operators)`.
   - **Physical Operators (20 named operators)**:
     - Candidate phase: `SegmentRouting`, `EagerSourceAccess`, `StagedConjunction` (prune via selective stages first before reading heavier clauses, auto-selected at `>= 3` stages)
     - Scoring: `NoScoring`, `Bm25`
     - Result Selection:
       - `KeyOrder` (natural primary key order)
       - `OrderFirst` (walk sort column / ordered index in output order, probe candidate docset membership, stop as soon as `limit` hits are found — massive win for `ORDER BY updatedAt DESC LIMIT 50`!)
       - `CandidateFirstTopK` (materialize sort columns in `1024`-doc batches so each column block decodes once per batch, maintain Top-K heap)
       - `OrderedUnion`, `OrderedWindow`, `OrderedScan`, `MembershipFilter`, `CountSink`
     - Materialization & Aggregates: `Materialization`, `Expand` (`unnest`), `HashAggregate` (with `postings` shortcut when grouping by an indexed field + `count(*)`!), `GroupFilter` (`having`), `GroupSort` (`orderBy`).

3. **16-Stage `EXPLAIN` & `EXPLAIN ANALYZE`**:
   - Stages: `compile` (main) -> `bind`, `cursor`, `normalize`, `route`, `optimize`, `lower`, `prepare-result`, `revision`, `admit` (engine) -> `candidates` (worker) -> `score`, `select-operator`, `collect` (engine) -> `materialize` (worker) -> `encode` (engine).
   - Every operator records `planned`, `estimated`, and `actual` `{ rows, segments, reads, bytes, workUnits }`, plus rejected `alternatives` with structured rejection reasons (`materialized-cheaper`, `incompatible-ordering`, `ordered-access-unavailable`, etc.), and the full e-graph rewrite trace.

4. **Strict Safety Guardrails**:
   - Query structure: `MAX_QUERY_DEPTH = 32`, `MAX_QUERY_CLAUSES = 1024`, `MAX_MEMBERSHIP_VALUES = 1024`, `MAX_SORT_FIELDS = 16`, `MAX_QUERY_LIMIT = 100_000`.
   - Query ledger: `MAX_QUERY_READS = 100_000`, `MAX_QUERY_IO_BYTES = 256 MiB`, `MAX_QUERY_TIME_MS = 30_000`.
   - Aggregates: `MAX_AGGREGATE_STATE_BYTES = 96 MiB`, `MAX_AGGREGATE_TUPLES = 10_000_000`, `MAX_AGGREGATE_KEYS = 8`, `MAX_AGGREGATE_MEASURES = 16`, `MAX_AGGREGATE_PAGE_GROUPS = 10_000` (default `1_000`).

5. **How Linear Uses Postindex in Production**:
   - `PostindexDatabase` replaces IndexedDB as the local durable store for synced models (`{ data: row, ...indexedValues }`), partial-index load markers (with `syncGroupEpoch` invalidation), and the sync debug log.
   - Because Postindex doesn't natively have an unconfirmed optimistic overlay inside the engine, Linear wraps reads in a JS read-your-writes adapter (`AC`) that merges pending transaction writes over Postindex reads. **Syncbase already solves this structurally inside Rust** via our uniform `MemLayer` + `ReadView` LSM stack (`segments -> confirmed MemLayer -> optimistic/named fork MemLayer(s)`).

---

## 2. Syncbase Query Engine Architecture (Inspired by Postindex)

### What Syncbase Already Has vs. What We're Adding

| Capability | Syncbase Today | Postindex Inspiration to Adopt |
|---|---|---|
| Storage & LSM Read Path | `SBSEG001` immutable segments + `MemLayer` + `ReadView` with live optimistic & named fork overlays | Keep our unified `ReadView` (huge advantage: queries automatically see optimistic edits & forks with zero JS merge layer!) |
| Client Querying (`packages/client/src/query.ts`) | Single equality `.where()` slice + JS array `.filter()` / `.sort()` / substring `.search()` | Replace with declarative JSON Query AST compiled & executed in `syncbase-core` (Rust/WASM + native + CF Edge!) |
| Indexes | Single-field & compound equality posting lists (`PostingKey::index` + `sync_group`) | Add canonical order-preserving value encoding, range/sort columns, Roaring `DocSet` containers, per-segment Bloom/min-max stats & term routing |
| Optimizer & Explain | None (manual index choice on first `.where()`) | Bounded set-algebra rewrite engine + compound index fusion + cardinality-ordered staged conjunction + `KeyOrder` / `OrderFirst` / `CandidateFirstTopK` + structured `EXPLAIN` / `EXPLAIN ANALYZE` |
| Aggregates & Cursors | None (`count()` scans all items in JS) | First-class `groupBy` (`value`, `unnest`, `dateTrunc`), `count`/`sum`/`avg`/`min`/`max`, `having`, `orderBy`, posting-list count shortcuts, keyset cursors |
| Guardrails | None | Hard structural & execution limits (`QueryLimits`) |

### Phased Rollout Plan

- **Phase 1 (Implemented in `crates/syncbase-core/src/query/`)**:
  1. `query::ast` — Declarative `QuerySpec`, `FilterExpr`, `SortField`, `QueryCursor`, `AggregateSpec`, `QueryLimits` + validation.
  2. `query::canonical` — Postindex-style order-preserving canonical encoding (`s:`, `b:`, `i:`, `f:`, ISO-8601 UTC + `dateTrunc`) and total `Value` ordering.
  3. `query::docset` — Roaring-style 16-bit hybrid `DocSet` (`Array` ≤ 4096 / `Bitmap` 1024×u64 / `Run`) with fast set algebra.
  4. `query::planner` — Set-algebra IR, bounded fixed-point rewrite rules (including **compound index fusion** and contradictory-range pruning), cardinality-ordered staged conjunction, `KeyOrder` / `CandidateFirstTopK` / `FullSort` selection, and `ExplainReport`.
  5. `query::exec` — Full execution over `ReadView<'_, O>` (segments + memtable + optimistic & named fork overlays) covering hits, BM25 text scoring, keyset cursor pagination, `count`, `aggregate` (`groupBy` / `unnest` / `dateTrunc` / `having` / `orderBy` + posting-count shortcut), and `explain` / `explain_analyze`.
- **Phase 2 (WASM + TypeScript Reactive Integration)**:
  - Export `queryJson`, `countJson`, `aggregateJson`, `explainJson` on `WasmEngine` (`crates/syncbase-wasm`) and wire `SyncbaseQuery` in `@syncbase/client` to push declarative predicates, sorts, limits, cursors, and aggregates down to Rust/WASM (and OPFS Worker) while keeping MobX-like reactive invalidation.
- **Phase 2 status (implemented)**:
  - `crates/syncbase-wasm/src/lib.rs`: `WasmEngine.queryJson` / `countQueryJson` / `aggregateJson` / `explainJson` (plus `*InOverlayJson` variants) and the stateless `executeDeclarativeQueryOnSegments` / `executeDeclarativeAggregateOnSegments` / `explainDeclarativeQueryOnSegments` over `syncbase-core::snapshot::SegmentSnapshot`.
  - `packages/client/src/query-types.ts` (JS-valued `QuerySpec` / results plus the exact serde wire shapes and the `queryBindingHash` cursor binding), `packages/client/src/query-engine.ts` (operator-for-operator TS port used by `MemoryLocalEngine` and the fallback path), `packages/client/src/wasm-engine.ts` (`WasmLocalEngine` pushdown), `packages/client/src/{opfs-worker,worker-engine}.ts` (worker adapters; RFC 0004 Phase 4 deleted the TS port, `MemoryLocalEngine`, `WasmLocalEngine` and `worker-engine.ts`: queries run only in the Rust engine of an engine host, `opfs-worker.ts`), and `packages/client/src/query.ts` (`SyncbaseQuery` builder).
- **Phase 3 (Segment v4 Columnar & Index Upgrades)**:
  - Upgrade `SBSEG001` segments with:
    - Roaring `DocSet` posting blocks + 256-bit split-block key Bloom filters
    - Order-preserving canonical range/sort value columns (FoR / Dictionary / Run-End / Delta encoded) with per-block min/max statistics for `OrderFirst` scans and block pruning
    - Inverted text posting blocks for sub-millisecond BM25 search without scanning row bodies
    - Cross-segment exact-term router + pinned index cache + 64 KiB OPFS span coalescing.
- **Phase 3 status (implemented as segment v5, `SEGMENT_VERSION = 5`)**:
  - `query::bloom::KeyBloomFilter`: 256-bit, 8-lane split-block filter over every segment `RowKey` (40 bits/key, seeded SplitMix64 hash pinned by tests) stored in the v5 footer; `SegmentReader::get` and the `ReadView` point-lookup path skip segments it rules out (`ExecutionStats.bloomSkips`).
  - `__ord:<field>` ordered postings for every `indexed` field (`encode_ordered_index_key`): type tags in `compare_values` rank order (`b:` < `n:` < `s:` < `x:` < `z:`), one exact numeric encoding shared by `I64` and `F64` (largest-`f64`-floor + integer residual, so `I64(5)` and `F64(5.0)` share a key and values beyond 2^53 order exactly), uniform 1023-char truncation of long strings (monotone, verified on the row). Pre-v5 segments derive these keys from their rows, so mixed v1..v5 stacks stay exact.
  - Planner: `Range`, `Prefix`, and inexact numeric `Eq`/`In` lower to `SetExpr::IndexRange`; `Text` on a `fullText` field lowers to `SetExpr::IndexFullText` (token-intersection, same analyzer semantics in the row evaluator); `OrderFirst` walks `__ord:<sortField>` lazily across segments, memtable, and overlays (nulls-last, no total, no BM25), finishing tie groups before stopping and falling back to a full sort when the index runs out. When `OrderFirst` is eligible over an index-driven candidate set, `PlanFacts` (footer data-block row counts + memtable/overlay rows for `m`, posting-list sizes for the candidate estimate `c`, never data blocks) cost it against `CandidateFirstTopK` with `k = offset + limit + 1`: the heap wins when `c <= 2k` or `c * c < k * m` (i.e. `c` is below the expected uniform walk length `k * m / c`), recorded as `OrderFirst not-selected(selective-candidates-cheaper)`; otherwise `OrderFirst` stays with `CandidateFirstTopK not-selected(order-first-cheaper)`. Candidate estimates (`ReadView::estimate_candidate_count_bounded`): `AnyKey`/`AllKeys` probes count the union/intersection of exact posting lists; `Range` probes (`__ord:` ranges, prefixes and exact-numeric points such as `-0.0` or floats `>= 2^53`) count distinct `RowKey`s with a posting in the range across segment posting blocks, memtable and overlays; `StagedConjunction` takes the smallest stage estimate; `IndexUnion` sums its branch estimates. An `__ord:` probe has no estimate (and neither has a union containing one) as soon as any segment is pre-v5 or has an unreadable footer, because those segments carry no `__ord:` postings and deriving them would read data blocks; without an estimate `OrderFirst` stays with `order-first-early-termination`. Estimation is bounded: exec first computes `m` (skipping estimation when `m == 0`), then the rule's exact threshold `stop_at = max(2k + 1, ceil(sqrt(k * m)))` (`order_first_stop_at`, `u128`), and range counting stops reading posting blocks once it reaches `stop_at` (a union stops adding branches). Since the rule is monotone in `c`, the bounded plan and `ExplainReport` are identical to an unbounded count, while a huge range reads only about `max(2k, sqrt(k * m))` postings.
  - `DocSet::encode`/`decode` (Array/Bitmap/Run, strict canonical validation).
  - Differential proptests in `query/tests.rs` compare every strategy (`OrderFirst`, `CandidateFirstTopK`, `FullSort`, `KeyOrder`), cursor pagination, counts, and aggregates against a brute-force oracle over `ReadView::scan_model`.
  - Not yet: columnar FoR/Dictionary/Run-End value columns, cross-segment term router, pinned cache / span coalescing.
- **Phase 4 (Edge & Server Query Pushdown)**:
  - Reuse the exact same `crates/syncbase-core/src/query` planner & executor inside Cloudflare Workers / `EdgeSegmentReader` so remote `/sync/query` and partial hydration queries share identical semantics and explain plans with the local client.
- **Phase 4 status (implemented)**:
  - `packages/cf/src/wasm-codec.ts`: `querySegmentsDeclarative` / `aggregateSegmentsDeclarative` / `explainSegmentsDeclarative` wrap the stateless Rust exports; hot rows go over as `[RowKey, RowState][]` (tombstones and partial rows included, merged over their segment state by `SegmentSnapshot`), and an authenticated caller's groups always go over as `SyncFilter` JSON (`{ syncGroups, subscriptions: [] }`, so an empty list only sees public rows). `DeclarativeQueryError.clientError` separates bad specs from storage faults.
  - `packages/cf/src/compactor.ts`: `EdgeSegmentReader.readDeclarativeQuery` / `readDeclarativeAggregate` / `readDeclarativeExplain` load the R2 manifest, skip only a leading (oldest-first) run of segments whose `syncGroups` are disjoint from the caller's (a newer segment may move a visible row away), fetch the rest in parallel, and migrate outdated (`schemaVersion < target`) segments on read by rebuilding them at the target version.
  - `packages/cf/src/worker.ts`: `POST /sync/query`, `POST /sync/aggregate`, `POST /sync/explain` (body `{ spec, analyze? }` or a bare `QuerySpec`, JSON or `SBW1`), with HTTP 426 for outdated clients and HTTP 400 `{ error }` for invalid specs, limits, unknown models, mismatched cursors, and bad JSON. `GET /sync/query` is unchanged.
  - `packages/client/src/{transport,store,query}.ts`: `SyncTransport.remoteQuery` / `remoteAggregate` / `remoteExplain` (on `WebSocketSyncTransport`, `RemoteQueryError` on HTTP 400), `SyncedStore.remoteQuery` / `remoteAggregate` / `remoteExplain`, and `SyncbaseQuery.remotePage` / `remoteAggregate` / `remoteExplain`. Cursors move between the server and the local engine.
  - Tests: `packages/cf/test/query-engine-e2e.test.ts` (R2 + hot-row shadowing, aggregates, explain, `SyncFilter` security, remote/local parity with cross-boundary cursors, on-read migration, 426, 400).
