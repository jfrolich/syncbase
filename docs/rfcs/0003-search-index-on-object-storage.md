# RFC 0003: Search Index on Object Storage (Block-Level Reads, Built from the WAL at Consolidation)

- **Status:** Draft; Phases 0 to 2 landed (baseline benchmark in `benchmarks/search`, index file format in `crates/syncbase-core/src/index`, write path in the Rust engine)
- **Date:** 2026-12-02
- **Target Packages:** `syncbase-core` (new `index` module, segment v6, resumable query executor), `syncbase-wasm`, `@syncbase/cf` (consolidation, leveled compaction, edge reader), `@syncbase/client` (scoring in the TypeScript engine, two additive `text` options)
- **Client / Wire Impact:** No sync protocol change. `QuerySpec` gains two optional fields on `text` clauses, and `_score` cursors carry the statistics they were scored with.
- **Related:** [RFC 0002](./0002-stateless-workers-wal-cas.md) defines the WAL, the `manifest.json` CAS, leveled compaction and fencing that this RFC reuses unchanged. Background on Linear's engine is in [`postindex-reverse-engineering.md`](../postindex-reverse-engineering.md).

---

## 1. Summary

Today a server-side query downloads every segment of the workspace in full, builds an in-memory snapshot, and then answers. Cost grows with the size of the workspace, not with the query.

This RFC moves all posting lists out of the row segments into a **separate index** on object storage, in the style of turbopuffer, Lucene and Tantivy:

- **Read on demand.** A query fetches only the index blocks it needs with range reads: a few footers, the posting blocks for its terms, and the data blocks of the rows it returns. "On demand" in this document always means *loaded* on demand. The index is not built lazily.
- **Built from the WAL.** The hot WAL is the unindexed tail and is scanned exhaustively. Consolidation, which already folds the WAL into an L0 row segment, also writes one small index file for the same rows.
- **Published by CAS.** The row segment and the index file are added to `manifest.json` in the same `If-Match` swap, so the index is never ahead of or behind the rows.
- **Integer postings.** Rows get a dense integer document id. Postings are bitpacked `(docId, term frequency, field length)` in frames of 128, with a score bound per frame and per block.
- **Ranked top-k without reading everything.** BM25 uses stored frequencies and real collection statistics, and block-max MAXSCORE skips blocks that cannot reach the top k.

No new service, process, lock or cursor is introduced. Every moving part already exists in RFC 0002.

---

## 2. Motivation

What the code does on `main` (`89fb6bc`):

| Problem | Where | Effect |
| --- | --- | --- |
| Whole segments are downloaded per query | `loadDeclarativeSegmentBlobs` (`packages/cf/src/compactor.ts`) calls `r2.get` on every selected segment and hands the blobs to `SegmentSnapshot` | `/sync/query`, `/sync/aggregate` and `/sync/explain` read the entire workspace into the isolate for each request |
| Postings are partitioned by row key | Posting blocks live inside row segments, which are capped at 16 MB and split by row key range | A term's postings are spread over every segment. Compaction in practice cuts segments at about 3.3 MB, so a 1.9 GB workspace of 1M rows already has 821 segments (section 2.1), and even the range-reading path used by partial loads (`queryIndexRange`) does one lookup per segment |
| Postings are string keys | A posting is a full `RowKey` (model and id strings), about 50 bytes before LZ4 for a UUID id | Lists are large, are never split, and are intersected as `BTreeSet<RowKey>` |
| Scoring re-reads the rows | `compute_bm25_scores` tokenizes the text of every matched row | Every candidate row is fetched and tokenized |
| Statistics come from the matched set | Document frequency and average length are computed over the matches, and matching is AND | Every term gets the same near-zero IDF, so a rare word counts no more than a common one |
| No pruning | `bm25-requires-full-candidate-set` | A broad term scores every hit before taking the top k |

The browser hides these costs today because queries are answered from a full in-memory mirror. That stops working once a workspace is too large to mirror, so the same index is needed on the client.

### 2.1 Measured baseline (2026-12-02)

`benchmarks/search` (Phase 0) loads generated issues through `WorkspaceSequencer` with default consolidation and compaction, then runs fixed query classes through `POST /sync/query`, each with `limit: 10` sorted by `_score`. The store is on local disk in the page cache, so times are CPU and copying only; R2 latency would come on top. Full tables are in `benchmarks/search/results/2026-12-02-*.md`.

| | 100k rows | 300k rows | 1M rows (one query per process, 8 GiB cap) |
| --- | --- | --- | --- |
| Objects and bytes read by **every** query | 68 / 183 MB | 193 / 549 MB | 627 / 1.83 GB |
| Rare term (3 / 19 / 97 matching rows) | 89 ms | 254 ms | 1,112 ms |
| Two-term AND | 100 ms | 306 ms | 1,313 ms |
| Term plus `teamId` filter | 95 ms | 280 ms | 1,198 ms |
| Most common term (99.9% of rows) | 1,987 ms | 6,173 ms | fails: WASM out of memory |
| `or` of five terms | 3,861 ms | 11,964 ms | fails: WASM out of memory |
| `teamId` equality, `limit: 50`, no text | 123 ms | 392 ms | 1,864 ms |
| Peak RSS of one query process | 1.0 to 1.5 GB | 2.6 to 4.3 GB | 5.5 to 5.7 GB |

- **Reads do not depend on the query.** A rare term, an equality filter and a caller restricted to one sync group read the same bytes: every segment that is not dedup-only. Sync-group pruning never applies, because after compaction each segment holds rows of every group. A second run on the same reader reads the same bytes again.
- **Time follows the number of matching rows, not `limit`.** Every match is fetched and re-tokenized for scoring. `includeTotal` costs nothing extra because the path is already exhaustive.
- **1M rows do not fit.** One query needs about 5.6 GB of process memory, and the broad queries exceed the 4 GiB wasm32 address space. A Workers isolate has 128 MB, so the real ceiling on Cloudflare is far below 100k rows of this shape.
- **Postings are 47% of segment bytes** (full-text 46%), data blocks 37%, footers 16%. Moving postings out roughly halves what bootstrap and row lookups carry.

---

## 3. Goals and Non-Goals

**Goals**

- Bytes read and round trips per query depend on the query (terms, `limit`), not on workspace size.
- One index format and one executor in `syncbase-core`, used on Cloudflare, on multi-node servers, natively and in the browser.
- Indexing adds no step to the commit path and no new coordination. A write is acknowledged when the WAL append returns, exactly as today.
- A write is searchable as soon as it is committed.
- Correct BM25: stored term frequency and field length, collection statistics over the whole model.
- Filters, sync-group authorization, ordered range scans and partial loads use the same postings as full-text search.

**Non-Goals**

- Vector search.
- Phrase and proximity queries. The format reserves a per-field flag for positions; nothing writes them yet.
- Stemming, stop words and typo tolerance. The analyzer is versioned so they can be added later (section 9).
- A column store for sort keys. Sorting by a field other than `_score` still fetches the candidate rows, now by range read.
- Compatibility with segment v5. Per project rule there is one path: v6 replaces v5, and existing development workspaces are rebuilt.

---

## 4. How the RFC 0002 Architecture Is Reused

| RFC 0002 piece | Role in search |
| --- | --- |
| Hot WAL (DO SQLite, follower WAL or `wal/e<epoch>/`) | The unindexed tail. Bounded by the consolidation thresholds (256 KB or 200 events by default) and scanned exhaustively per query |
| Consolidation (`flushSnapshotToR2`) | The indexer. It already holds the full merged state of every touched row, so it tokenizes those rows and writes one L0 index file |
| `manifest.json` `If-Match` swap | Publishes row segment, delta pack and index file atomically for one `flushedSeq` |
| Epoch fencing and single owner | Guarantees one index writer and one document id allocator per partition |
| Leveled compaction | Merges index files, drops postings of superseded documents |
| `SegmentBlockCache` (memory LRU, NVMe on nodes) | Caches immutable index footers and blocks |
| Orphan sweeper | Deletes unreferenced `index/` objects |

turbopuffer indexes asynchronously: a separate indexer follows the WAL behind an index cursor, and queries scan the unindexed part of the log. Syncbase gets the same shape with less machinery, because consolidation is already an asynchronous step behind the WAL and already has the rows in memory. The index cursor is `flushedSeq`.

---

## 5. Document Ids

A document id (`docId`) is a `u64` allocated per partition and per model from a counter in `manifest.json`. It identifies **one version of one row as of one consolidation**, not the row. Because ids are per model, every list that holds ids, `__del` included, is keyed by model, and so is the delete set.

- When consolidation writes a new version of a row whose index entries changed, it allocates a new `docId` for the new version and adds the old one to the **delete set**. This is Lucene's rule: an update is a delete plus an add.
- When the index entries did not change (an edit to an unindexed field), the row keeps its `docId` and nothing is written to the index.
- A row updated fifty times inside one consolidation window gets one new id.
- The current `docId` is stored next to the row in its data block (segment v6), outside `RowState`. A row's current id is the **largest** id stored with any of its segment versions, and row compaction keeps that larger id when it merges versions (also on a tombstone, where it names no live document). This is not always the id of the version reads treat as newest: hydration and import add segments whose place in read order (level, then sequence) has nothing to do with when their ids were allocated, so "newest version" and "larger id" differ there, and the larger id is the rule everywhere.
- The owner already loads the flushed state of every row it touches, so the old id is known without an extra read. The Rust engine keeps that flushed version and its id for every memtable row when the row enters the memtable, and refreshes it when hydration, import or a migration changes the flushed state under a dirty row.
- Ids are local to one storage root. A browser replica allocates its own; ids never travel over the sync protocol. Importing a segment built elsewhere therefore rebuilds it with local ids.

Two properties follow, and the rest of the design relies on both:

1. **Postings are never stale in part.** All postings of a `docId` describe the same row version. Liveness is one membership test against the delete set, on integers.
2. **Newer postings have larger ids.** For any posting key, every id in a newer index file is larger than every id in an older one. Merging a list across files is concatenation, not interleaving, and score bounds per frame survive a merge.

---

## 6. Index Files

### 6.1 Keyspace

Index files are sorted by `(model, index, key, docId)`. One format serves every index kind:

| `index` | `key` | Payload per posting | Used for |
| --- | --- | --- | --- |
| `__ft:<field>` | token | term frequency, field length | Full-text match and BM25 |
| `<field>` | equality key | none | `eq`, `in`, partial loads |
| `<compound index>` | joined equality keys | none | Compound lookups |
| `__ord:<field>` | ordered key | none | Ranges, prefixes, ordered walks |
| `__sg` | sync group (empty string for public rows) | none | Authorization |
| `__del` | empty | none | The delete set (ids of the same model) |
| `__doc` | empty | row id | `docId` to `RowKey` |

`model` is part of every key, `__sg`, `__del` and `__doc` included.

There is no "all rows" list: ids are dense, so the universe of a model is `[0, nextDocId)` minus the delete set.

### 6.2 Layout (`SBIDX001`)

- **Frame:** up to 128 postings. Header: count, first and last `docId`, largest term frequency, smallest field length, byte length. Body: bitpacked `docId` deltas, then (full-text only) bitpacked term frequencies and one length byte per posting, quantized as Lucene does (`SmallFloat.intToByte4`: exact below 24, then 4 significant bits). A one-posting frame has an empty body: its header already holds the `docId`, the frequency and the length. The body is self-contained given its header, so a merge can copy it unchanged.
- **Block:** about 32 KB before compression, the unit of a range read. It starts with a key table (keys prefix-compressed against the previous key, and the list's posting count where a list starts), then the table of its frame headers, so a reader can skip frames without decoding them, then the frame bodies. A long list spans several blocks; many short lists share one block. A block is LZ4-compressed, with a size prefix as in `SBSEG001`, only when that saves at least an eighth of it.
- **Footer:** one entry per block with first and last `(key, docId)`, offset, length, CRC32, LZ4 flag, posting count and, when the block holds a single full-text key, the score bound of the block.
- **Trailer:** 32 bytes: footer offset, footer length, footer CRC32, version, a reserved zero word and the magic `SBIDX001`, as in `SBSEG001`. The file also starts with the magic.

The byte layout is fixed in the module docs of `crates/syncbase-core/src/index/mod.rs`.

The first entry of each list stores the list's posting count in the file. Summed over files this is the document frequency. Because the count precedes the postings, a writer buffers the encoded frames of one list (about 1 to 4 bytes per posting) before laying it out into blocks.

The Roaring-style `DocSet` already in `crates/syncbase-core/src/query/docset.rs`, unused by the executor today, becomes the in-memory set type for filters, authorization and the delete set. It is widened to 64-bit ids by keying containers on the high bits.

Bitpacking is implemented in the crate as scalar code. The bundle runs as WASM, where the AVX paths turbopuffer relies on are not available.

Measured sizes (`cargo run --release -p syncbase-core --example index_bytes_per_posting`, whole files including keys, frame tables and footer), against about 50 bytes before compression today:

| Corpus | Postings | Bytes per posting |
| --- | --- | --- |
| Full text, 20k documents of 20 to 200 tokens, Zipf `s = 1.07` over 100k words | 1.54M | 3.43 (2.05 in the 1.2k lists of 128+ postings, 5.65 in the 87k shorter lists, where the key dominates) |
| Equality, 50 values, 1M documents | 1M | 1.12 |
| Equality, 10k log-skewed values | 1M | 1.75 |
| `__sg`, 1,000 groups | 1M | 1.69 |
| `__sg` public list holding every document | 1M | 0.001 |
| `__del`, 5% of 1M ids, half in runs | 16k | 0.55 |
| `__ord:<field>` with a unique value per document | 1M | 10.9 (one key per posting) |
| `__doc` with 36-byte UUID row ids | 200k | 37.2 |

The footer costs 80 to 125 bytes per block in these corpora (it stores two full keys), so about 60 KB for a 16 MB file of 500 blocks rather than the 30 KB first estimated.

### 6.3 Levels

Index files form their own leveled tree, using the row-segment rules of RFC 0002 with the posting key in place of the row key:

- **L0:** one file per consolidation. Each covers the contiguous id range that consolidation allocated.
- **L1 and below:** files of at most 16 MB with disjoint posting-key ranges. A lookup for one key reads every L0 file (at most the fan-in, 8 by default) and one file per level.

This is why the index cannot stay inside the row segments: those are partitioned by row key, and a term occurs in all of them.

The Rust engine (Phase 2) has no background compactor and uses a simpler size-tiered tree: when a level holds 8 files they are merged, oldest first, into one file of the next level. Files of one level may overlap in keys but not in ids, and every file of a deeper level holds smaller ids, so invariant 3 holds and each posting is rewritten about once per level. The leveled policy above is the server's (Phase 4).

---

## 7. Manifest

`manifest.json` moves to `formatVersion: 3` and gains one field. It stays small: nothing in it grows with data size. (The Rust engine's own manifest, saved through `WalStore::save_manifest`, carries the same data in one list: `index: { files, nextDocId, stats }`, with `files` ordered oldest first, deepest level first.)

```ts
interface ManifestV3 extends Omit<ManifestV2, "formatVersion"> {
  formatVersion: 3;
  index: {
    /** Index files written by consolidation since `levels` was last rewritten. */
    l0: IndexFileMeta[];
    /** Key of the immutable `manifests/<id>.json` listing every L1+ index file. */
    levels: string | null;
    /** Next unallocated document id, per model. A JSON number, exact below 2^53; the index format itself holds 64-bit ids. */
    nextDocId: Record<string, number>;
    /** Exact counts over live documents, per model and full-text field. */
    stats: Record<string, Record<string, { docs: number; tokens: number }>>;
  };
}

interface IndexFileMeta {
  id: string;                 // object key is index/<id>.sbidx
  level: number;
  minKey: PostingKey;
  maxKey: PostingKey;
  /** Smallest and largest docId per model, over all lists except `__del` (ids are per model). A model with only delete lists is absent. */
  docRanges: Record<string, [number, number]>;
  byteSize: number;
  /** Analyzer id per full-text field (`<model>.<field>`) this file was built with. */
  analyzers: Record<string, string>;
}
```

`stats` is exact because consolidation sees both the old and the new version of every row it replaces: it subtracts one and adds the other. `docs` counts live documents with at least one token in the field and `tokens` sums their field lengths; zero entries are omitted.

---

## 8. Write Path

### 8.1 Consolidation

Added to the existing steps of RFC 0002 section 6.3. For each dirty row, with `old` the flushed state and `new` the merged state:

1. Compute the index entries of both: tokens with frequencies, equality, compound and ordered keys, sync groups (`""` for a row without groups), field lengths.
2. If they are equal, carry the `docId` over and stop. An edit to unindexed fields only writes nothing to the index.
3. Otherwise, if `old` had a `docId`, add it to this file's `__del` list and subtract `old` from `stats`. If `new` is live, allocate a `docId`, emit its postings and its `__doc` entry, and add it to `stats`. A tombstone has no `docId`.

The owner then uploads the L0 row segment, the delta pack and the L0 index file (none when no row's entries changed), and swaps `manifest.json` once. That swap adds the segment and the index file and advances `flushedSeq`, `nextDocId` and `stats`. The WAL is trimmed afterwards, as today.

**Invariant:** the manifest names a row state and an index state for exactly the same `flushedSeq`. A crash before the swap leaves orphan objects for the sweeper. A fenced owner fails the swap and publishes nothing.

### 8.2 Compaction

Index compaction is triggered and fenced like row compaction and runs independently of it. It streams: inputs are read block by block, and output is cut at 16 MB.

- Lists for the same key are concatenated, oldest input first (deepest level, then older L0 files). The merge checks that this order is ascending in `docId` and fails otherwise.
- Postings whose `docId` is in the delete set of their model are dropped, with their `__doc` entries.
- `__del` lists are the exception: they name ids of older files, so they are not ascending across files. They are merged as a sorted union and kept whole, since a merge of some files cannot prove that no other file still holds a posting for a deleted id.
- A merge whose inputs are every file of the index can prove it: it drops the `__del` lists and the delete set starts empty. The engine does this in `compact_all` and whenever a tier merge happens to cover every file.
- A frame with no deleted id is copied without decoding. A partial frame that fits next to postings already pending is re-encoded together with them, so short frames from many small files coalesce.
- Output files are cut after the list that brings them to 16 MB. A list is never split, so a single list larger than that makes a larger file.

### 8.3 Reindex

Declaring a new `fullText` or `indexed` field, or changing an analyzer, needs postings for existing rows. This rides the existing whole-workspace migration rewrite (`needsReindex`), which then also rebuilds the index and compacts the id space (live rows are renumbered from 0 per model, in key order). In the engine, a migration that rewrites no segment still rebuilds the index from the flushed rows, keeping their ids. Until it finishes, a query that needs a missing index fails with a retryable `index-building` error instead of scanning the workspace.

### 8.4 Other engine write paths

Every path that changes flushed rows keeps the index, delete set, counters and statistics exact, with one manifest save that names rows and index together:

- **Hydration and import** apply the rule of 8.1 to each incoming row, with `old` the row's flushed state and `new` that state merged with the incoming row; each writes one L0 index file. An imported segment is decoded and rebuilt with local ids, because its own ids belong to another storage root. Dirty memtable rows over these rows absorb the new flushed state, so a flush still sees `new` as its memtable row.
- **Eviction and purge** rewrite segments without the evicted rows: their live ids go to the delete set in a `__del`-only L0 file and their statistics are subtracted; kept rows keep their ids.
- **Reset** drops the index with the rows.
- **Open** loads the delete set from the `__del` lists of the files the manifest names; index objects it does not name are orphans from an interrupted write and are ignored.

---

## 9. Read Path

### 9.1 A resumable executor

The Rust `ObjectStore` trait is synchronous, and WASM cannot block on a network read. The executor is therefore written without I/O:

```rust
pub enum Step {
    /// Byte ranges the executor needs before it can continue.
    Need(Vec<BlockRequest>),
    Done(QueryResult),
}

impl QueryExecution {
    pub fn step(&mut self, supplied: Vec<(BlockRequest, Vec<u8>)>) -> Result<Step>;
}
```

The host loops: fetch every requested range in parallel through the block cache, then call `step` again. Each loop is one round trip, so the executor asks for everything it can use at once. On Cloudflare the loop is TypeScript over R2. Natively and on OPFS it is a few lines over `ObjectStore::get_range`.

### 9.2 Round trips for a ranked query

| Step | Reads | Cached after first use |
| --- | --- | --- |
| 1 | `manifest.json` (conditional), and the hot tail from the owner, in parallel | Manifest by ETag |
| 2 | Index levels manifest; footers of the files that cover the query's keys | Yes, both immutable |
| 3 | Posting blocks for the terms and filters; `__del` lists | Yes |
| 4 | More posting blocks, only if some can still beat the current threshold | Yes |
| 5 | `__doc` blocks for the top k | Yes |
| 6 | Row data blocks for the top k, through the existing `RowSource` lookup | Yes |

A cold query is about six round trips and a warm one two or three. With the 35 to 60 ms in-region R2 reads measured in RFC 0002 section 11, that suggests 200 to 350 ms cold. This is arithmetic, not a measurement.

### 9.3 Evaluation

- **Filters and authorization** become one `DocSet`: the union of the caller's `__sg` lists (plus public), intersected with the filter lists, minus the delete set.
- **AND across terms** is driven by the rarest term. Footers give the id range of every block, so blocks of a common term that cannot overlap the rare term's ids are never fetched.
- **Ranked top-k** uses block-max MAXSCORE over the frame and block bounds. The first request, with no threshold yet, asks for the highest-bound blocks until they hold a small multiple of `k` postings; later requests ask only for blocks whose bound exceeds the threshold.
- **Exact totals** (`includeTotal`) disable pruning, as in Lucene: every posting of the involved lists is read. Rows are still fetched only for the page.
- **Fetched rows are re-checked against the caller's sync groups.** Authorization must not rest on index integrity alone.

### 9.4 The tail

The owner returns the full state of every row changed since `flushedSeq`, including tombstones and the metadata-only shadows it already produces for rows that left the caller's sync groups. Each carries the `docId` of its flushed version, if any.

- Those ids are added to the delete set for this query, so no indexed version of a changed row can match.
- The tail rows are filtered and scored exhaustively with the same analyzer and statistics, and merged into the top k.

On a client, the memtable and every overlay are the tail. Optimistic and draft edits are searchable immediately and need no index of their own.

### 9.5 Scoring and analysis

- BM25 with `k1 = 1.2`, `b = 0.75`. Document count and average length come from `manifest.index.stats` and are exact. Document frequency is the summed list length, which counts superseded documents until compaction drops them, as in Lucene.
- A `_score` cursor stores the statistics of the first page, so later pages score identically even if the collection changed.
- With `resolvePartitions`, statistics are summed over partitions before scoring, so scores are comparable when per-partition results are merged.
- Analyzer `word_v1`: split on non-alphanumeric characters, lowercase, one token per ideographic character, drop tokens over 64 bytes. Until Phase 5 the index uses `word_v0`, which is today's `tokenize_full_text` (the first two rules only), so that the index and the old postings can be compared token for token; index files record `word_v0` so that Phase 5 can tell which files need the reindex. Each full-text field names its analyzer in the schema, and each index file records it.

### 9.6 Query surface

Two optional fields on a `text` clause; defaults keep today's meaning.

- `match: "all" | "any"` (default `"all"`). `"any"` ranks rows that contain some of the terms.
- `prefix: boolean` (default `false`). The last token matches as a prefix, by a range scan over the sorted tokens, capped at 64 expansions.

---

## 10. Clients

- **Rust engine (OPFS and native):** identical. `flush_l0` writes an index file, `compact_all` merges them, and `ReadView` reads postings from the index plus the in-memory layers.
- **TypeScript `MemoryLocalEngine`:** it holds every row in memory and keeps exhaustive evaluation, with the same formula and exact statistics. Its scores equal the index's whenever the index holds no superseded documents. The parity suite compares match sets always, and order and scores on a freshly compacted index. `_score` cursors stop being portable between the two engines.

---

## 11. What Is Removed

- Posting blocks in row segments, and `PostingBlockEntry` in the segment footer.
- `SegmentSnapshot` as a query path, with `querySegmentsDeclarative`, `aggregateSegmentsDeclarative` and `explainSegmentsDeclarative` over whole blobs.
- The per-segment range helpers `queryIndexRange`, `queryIndexBoundsRange` and `queryFullTextRange`, and `searchFullText` on every engine.
- BM25 over re-tokenized rows, and the `bm25-requires-full-candidate-set` rule.

Bootstrap keeps reading row segments whole. It wants every visible row, so there is nothing to skip.

---

## 12. Implementation Plan

Work lands on `main` phase by phase, so `main` must keep working in between. The new index is therefore built next to today's postings, checked against them, and only then switched to: Phases 2 and 3 add the write path and the new read path while every existing query still runs on segment postings, which serve as the oracle. Phase 4 switches all readers and deletes the old path in one step, so the two paths never both serve queries.

| Phase | Work | Verification |
| --- | --- | --- |
| 0 | Benchmark: 100k and 1M issues with titles and descriptions; rare term, common term, two-term AND, five-term OR, filtered search. Record round trips, bytes read, CPU and latency for today's path, locally and on R2 | Baseline numbers checked in |
| 1 | `index` module: frame codec, block and footer, builder, reader, 64-bit `DocSet`, delete set, `__doc` table | Codec fuzzing and round-trip properties |
| 2 | Write path in the Rust engine. Segment v6 stores a `docId` next to each row (posting blocks stay until Phase 4). `flush_l0`, `compact_all`, segment import, eviction and migrations maintain index files, the delete set, `nextDocId` and `stats` in the engine manifest. Queries are unchanged | `state_machine` and `overlay_state_machine` assert invariants 2, 3 and 5 after every step; `crash_consistency` crashes between the uploads and the manifest save |
| 3 | Resumable executor over index files plus the tail, with exhaustive scoring from stored frequencies and manifest statistics. Not yet used by any caller. The TypeScript scoring function is added next to today's and checked against vectors generated by Rust; `MemoryLocalEngine` switches to it in Phase 4, together with the Rust engines, so the two never disagree on `main` | Differential suite: same matches as today's executor and as a brute-force oracle on random workloads; no whole-object reads; shared Rust and TypeScript scoring vectors |
| 4 | Switch and delete. Server: consolidation writes the index file in the same swap, index compaction, sweeper, edge reader over range reads, partial loads through the index. Every engine reads through the new executor. Remove posting blocks from segments, the blob path and the old executor paths of section 11 | `query-engine-e2e`, partitioned suites, randomized takeover simulation; Phase 0 benchmark rerun |
| 5 | Block-max MAXSCORE, id-range skipping for AND, `match: "any"`, `prefix`, the ideographic and token-length rules of `word_v1`. Linear example searches through the engine | Pruned results equal exhaustive results on random corpora; Phase 0 benchmark rerun |
| 6 | Quint model of the publish invariant under crashes and takeovers; nightly soak | Model checked |

Invariants every suite asserts:

1. Rows and index in a manifest describe the same `flushedSeq`.
2. Every live row has exactly one live `docId`, and that id's postings equal the row's index entries.
3. For every posting key, ids at a deeper level are smaller than ids at a shallower one.
4. A query over index plus tail returns the same matches as a brute-force scan of the merged rows.
5. `stats` equals a recount over the live flushed rows, and the index and segment postings name the same rows for every key (until Phase 4 removes the latter).

---

## 13. Alternatives Considered

- **Keep postings in row segments and add range reads.** This was the earlier plan. Row segments are partitioned by row key, so every query still touches every segment, and per-segment ordinals need a shadowing check against every newer segment.
- **A separate asynchronous indexer behind its own cursor (turbopuffer).** It adds a second writer and an unindexed tail that grows when the indexer lags. The format allows it later: a cursor below `flushedSeq` would add the unindexed L0 row segments to the tail.
- **One stable id per row.** An updated row would leave stale postings for terms it no longer contains, each posting would need a version check, and lists would interleave across levels.
- **A key-to-id dictionary inside the index instead of an id stored with the row.** It costs a point lookup per touched row during consolidation. The owner reads the row anyway.
- **An external search service.** Rejected by the standing decision that Syncbase is the database, and it could not run in the browser.
- **Tantivy compiled to WASM over an object-store directory.** Not prototyped. It would bring its own commit and merge model next to the manifest, and the tail, sync-group authorization and row versions would still have to be mapped onto it.

---

## 14. Open Questions

1. **Size of the delete set.** An id can leave it only once no file holds a posting for it, which a partial merge cannot prove. Worst case is one bit per superseded version (10 million versions, 1.25 MB), usually far less because old ids form long runs. A reindex resets it, and so does any merge of every file (section 8.2; the engine's `compact_all`). Is that enough for the server, whose leveled merges rarely cover every file, or does it need a purge rule?
2. **Statistics and authorization.** Document frequency over a whole partition tells a caller whether rows they cannot see contain a term. Options: accept it, as turbopuffer does within a namespace, or quantize frequencies. Exact per-caller statistics would defeat pruning.
3. **Prefix expansion.** Which 64 terms when more match: the most frequent, or the first in order? A one-character prefix also scans a long token range.
4. **Sizes.** Frame (128), block (32 KB), L1 target and fan-in are starting points taken from turbopuffer and RFC 0002. Phase 0 and Phase 5 measurements decide them.
5. **Large partial loads.** A partial load now resolves ids through `__doc` before reading rows, adding block reads that grow with the result. Data-block reads should still dominate; to be measured.
6. **Bootstrap of client indexes.** A client rebuilds its index from the rows it receives. Should a client that may see a whole partition import the server's index files instead?
7. **Very long lists.** A list is never split across files and its posting count precedes its postings, so a merge buffers one list's encoded frames (1 to 2 MB per million postings) and a list larger than 16 MB makes an oversized file. Acceptable up to tens of millions of postings per key; beyond that the count would have to move to the footer so lists can be cut.
8. **Frame fill after many merges.** Frames are copied without decoding, so partial frames from small L0 files survive unless they fit next to pending postings. Long-term fill, and so bytes per posting and bound tightness at L1+, is unmeasured.
9. **Ordered and document tables are the expensive lists.** A unique-valued `__ord:` index costs about 11 bytes per posting and `__doc` about 37 bytes per document with UUID ids (section 6.2). Both are candidates for a denser encoding (front-coded keys with one implicit posting, fixed-width ids) once Phase 2 shows how they are read.
10. **Write amplification of indexed edits.** An update is a delete plus an add, so changing one indexed field re-emits every posting of the row. Measured with `cargo run --release -p syncbase-core --example index_write_cost` (20k issues of about 77 tokens): 922 index bytes written per loaded row including merges (290 bytes stay live, against 1,286 segment bytes per row), 776 bytes per status-only edit, 0 for an edit to an unindexed field. Lucene pays the same. If hot fields on rows with long text make this matter, the option is a separate id space per field group, so a `status` flip does not re-emit `description`.
11. **Bundle size.** The engine now reaches the index writer and merge, which grew the WASM bundle from 1,010,137 to 1,166,959 bytes (+15.5%), before the executor of Phase 3. Phase 4 removes segment postings and the old executor paths; measure the net then.
12. **Cost on the server's hot engine until Phase 4.** `WorkspaceSequencer` runs this engine in WASM and does not read its index yet. A 30k-row load went from a median of 63.0 s to 66.6 s (three runs each, about 7 s of run-to-run spread on a shared host), with index maintenance at about 1.6% of load CPU in a profile. Accepted as temporary.
