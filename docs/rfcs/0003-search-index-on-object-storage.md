# RFC 0003: Search Index on Object Storage (Block-Level Reads, Built from the WAL at Consolidation)

- **Status:** Draft; Phases 0 to 4a landed (baseline benchmark in `benchmarks/search`, index file format in `crates/syncbase-core/src/index`, write path in the Rust engine and on the server, resumable read path in `crates/syncbase-core/src/query/index_exec`). Phase 4b switched every reader: every engine query (Rust natively, in WASM and through FFI) and every server query (`/sync/query`, `/sync/aggregate`, `/sync/explain`, `/sync/partial`, single and partitioned) runs through the index executor, the server over range reads with the owner's unflushed rows as its tail (section 9.7). Segments have no posting blocks since v7 (v8, the current format, also prefix-compresses the row keys of a data block), and the server requires WASM. Phase 4b step 3 made flushed engine reads fast (section 14, item 22), bounded what a query opens (manifest footer locations, segments only for fetched rows; section 9.2, item 23), made partitioned merges exact for rows live in two partitions and read retries a `503` (section 9.7), took postings out of the server's hot engine (item 12) and dropped segment decoders older than v7. Left from 4b: short lists costing a block per run (item 13), scores across partitions (item 25) and queries during a reindex (item 26)
- **Date:** 2026-12-02
- **Target Packages:** `syncbase-core` (new `index` module, segment v6 and v7, resumable query executor), `syncbase-wasm`, `@syncbase/cf` (consolidation, index compaction, edge reader), `@syncbase/client` (scoring in the TypeScript engine, two additive `text` options)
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

**After Phase 4b step 2 (2026-12-03).** The same benchmark through the edge reader (section 9.7), stores rebuilt with segment v7 (`benchmarks/search/results/2026-12-03-phase4b-step2.md`; cold = a new worker, median of 3):

| | 100k rows | 300k rows | 1M rows |
| --- | --- | --- | --- |
| Cold reads / bytes per query | 159-258 / 1.3-3.0 MB | 309-459 / 3.0-4.8 MB | 751-1,235 / 5.5-10.0 MB |
| Rare term | 9.5 ms | 24.2 ms | 55.5 ms |
| Two-term AND | 15.3 ms | 27.7 ms | 62.6 ms |
| Term plus `teamId` filter | 14.5 ms | 25.5 ms | 59.3 ms |
| Most common term | 35.0 ms | 102 ms | 452 ms |
| `or` of five terms | 40.7 ms | 113 ms | 394 ms |
| `teamId` equality, `limit: 50` | 24.0 ms | 46.8 ms | 137 ms |
| Peak RSS of one query process | 150 to 204 MB | 169 to 240 MB | 210 to 336 MB |
| Warm (same worker) | 1 read, `manifest.json` | 1 read | 1 read |

Bytes read fall 60 to 330 times and now depend on the query; every class finishes at 1M rows. Cold reads still grow with the number of objects (1M rows: 650 segments and the index files, nearly all opened by every cold query for their trailers and footers), which is item 23. Segments without posting blocks are 59% smaller (188 MB to 78 MB at 100k), and the 1M load, with the same loader knobs in both, took 423 s instead of 569 s (100k and 300k were loaded with the knobs here and without them in the baseline, so their 311 s to 32 s and 1,194 s to 105 s mostly measure the knobs).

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
| Leveled compaction | Its trigger and fencing also run index compaction (tiered runs, section 6.3), which merges index files and drops postings of superseded documents |
| `SegmentBlockCache` (memory LRU, NVMe on nodes) | Caches immutable index footers and blocks |
| Orphan sweeper | Deletes unreferenced `index/` objects |

turbopuffer indexes asynchronously: a separate indexer follows the WAL behind an index cursor, and queries scan the unindexed part of the log. Syncbase gets the same shape with less machinery, because consolidation is already an asynchronous step behind the WAL and already has the rows in memory. The index cursor is `flushedSeq`.

---

## 5. Document Ids

A document id (`docId`) is a `u64` allocated per partition and per model from a counter in `manifest.json`. It identifies **one version of one row as of one consolidation**, not the row. Because ids are per model, every list that holds ids, `__del` included, is keyed by model, and so is the delete set.

- When consolidation writes a new version of a row whose index entries changed, it allocates a new `docId` for the new version and adds the old one to the **delete set**. This is Lucene's rule: an update is a delete plus an add.
- When the index entries did not change (an edit to an unindexed field), the row keeps its `docId` and nothing is written to the index.
- A row updated fifty times inside one consolidation window gets one new id.
- The current `docId` is stored next to the row in its data block (segment v6; v7 drops the posting blocks and keeps this layout), outside `RowState`. A row's current id is the **largest** id stored with any of its segment versions, and row compaction keeps that larger id when it merges versions (also on a tombstone, where it names no live document). This is not always the id of the version reads treat as newest: hydration and import add segments whose place in read order (level, then sequence) has nothing to do with when their ids were allocated, so "newest version" and "larger id" differ there, and the larger id is the rule everywhere.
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

There is no "all rows" list. The universe of a model is the union of its `__sg` lists (every live document has at least one); `[0, nextDocId)` minus the delete set is not, because a merge of every file drops the `__del` lists (section 9.3).

### 6.2 Layout (`SBIDX001`)

- **Frame:** up to 128 postings. Header: count, first and last `docId`, largest term frequency, smallest field length, byte length. Body: bitpacked `docId` deltas, then (full-text only) bitpacked term frequencies and one length byte per posting, quantized as Lucene does (`SmallFloat.intToByte4`: exact below 24, then 4 significant bits). A one-posting frame has an empty body: its header already holds the `docId`, the frequency and the length. The body is self-contained given its header, so a merge can copy it unchanged.
- **Block:** about 32 KB before compression, the unit of a range read. It starts with a key table (keys prefix-compressed against the previous key, and the list's posting count where a list starts), then the table of its frame headers, so a reader can skip frames without decoding them, then the frame bodies. A long list spans several blocks; many short lists share one block. A block is LZ4-compressed, with a size prefix as in `SBSEG001`, only when that saves at least an eighth of it.
- **Footer:** one entry per block with first and last `(key, docId)`, offset, length, CRC32, LZ4 flag, posting count and, when the block holds a single full-text key, the score bound of the block.
- **Trailer:** 32 bytes: footer offset, footer length, footer CRC32, version, a reserved zero word and the magic `SBIDX001`, as in `SBSEG001`. The file also starts with the magic. Since Phase 4b step 3 the manifest entry of every index file and row segment also records where its footer lies (`footer: { offset, len, crc32 }`, section 7), so a reader fetches footers without reading trailers first; the reader checks the location as it checks a trailer (the footer ends where the trailer starts, the CRC32 matches).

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

### 6.3 Runs and tiers

Index files form **tiered sorted runs**, the shape of Lucene's tiered merge policy and RocksDB's universal compaction. One policy, `syncbase-core` `index::runs` (`pick_run_job`), serves the engine and the server (through WASM):

- **Run.** A chain of key-disjoint index files of at most 16 MB each, sorted by `(model, index, key, docId)` across the chain, written by one consolidation (a one-file run) or one merge. A lookup for one key reads at most one file per run.
- **Order.** Runs are listed oldest first. Their document id ranges ascend per model and never overlap (an id belongs to exactly one run), so a key's lists concatenate in run order (invariant 3).
- **Tiers.** Consolidation adds a run of tier 0. When a tier holds the fan-in (8) runs, they are merged, oldest ids first, into one run of the next tier. Tier `t` holds runs of about `8^t` consolidations, tiers never increase from older to newer runs, and nothing is rewritten because something newer arrived: a posting is rewritten about `log_8(index size / consolidation size)` times. Force (and a reindex, and the engine's full rebuild) writes one run of the deepest tier, at least 1.
- **Reclaim.** Every run counts the documents it was written with (`docs`, its `__doc` entries) and how many of them were superseded since (`dead`): every write that supersedes a document adds one to the run whose id range holds it, and the swap of a rewrite starts the output at what landed while it ran. When no tier merge is due, a run of tier 1 or more whose `dead` exceeds 30% of `docs` is rewritten on its own. Tier 0 is left to the next tier merge, which comes after at most 7 more consolidations. Picking a job reads only these counters, never index data.

Why not the leveled tree of RFC 0002: a consolidation's index file spans the whole posting keyspace (every term of every touched row), so every L0-to-L1 step overlapped all of L1 and rewrote it, which made index compaction write more than row compaction (section 14, item 19). Row segments are partitioned by row key and stay leveled. This is also why the index cannot stay inside the row segments: a term occurs in all of them.

**Delete entries.** A merge applies the whole delete set (the union of every file's `__del` lists) to its inputs' postings, and keeps a `__del` entry it rewrites only when the id lies in the document range of a run that is not one of its inputs. An entry it drops names a document whose postings were in an input (ids belong to one run, and the merge drops those postings now) or in no file at all (an earlier rewrite dropped them). So a `__del` entry exists for every superseded id whose postings are still in some file, which is all a reader needs. It holds under concurrency because the only change a compaction swap accepts underneath it is new runs from consolidation (section 8.2): their ids are above every id the merge read, and the merge never rewrites their lists, so an entry a concurrent consolidation writes for an input's document survives, and the output's `dead` counts that document. A fenced or crashed merge publishes nothing. Consequences: a run's `__del` lists name only ids below its own range, a merge of every run drops every list, and the delete set starts empty after force.

The engine keeps one file per run (its merges write one output file); the server cuts run files at 16 MB.

---

## 7. Manifest

`manifest.json` moves to `formatVersion: 3` and gains one field. It stays small: the file lists of large runs live in an immutable object, and what stays inline grows with the number of runs, which is logarithmic in the data (at most 7 per tier plus one merging; 5 tiers cover a billion consolidated rows at 100 rows per consolidation). (The Rust engine's own manifest, saved through `WalStore::save_manifest`, carries the same data with every run's files inline: `index: { runs, nextDocId, stats }`.)

```ts
interface ManifestV3 extends Omit<ManifestV2, "formatVersion"> {
  formatVersion: 3;
  index: {
    /** Every run, oldest first: its summary, and the files of runs written by consolidation. */
    runs: IndexRun[];
    /** Key of the immutable `manifests/idx-<id>.json` listing the files of every other run. */
    levels: string | null;
    /** Next unallocated document id, per model. A JSON number, exact below 2^53; the index format itself holds 64-bit ids. */
    nextDocId: Record<string, number>;
    /** Exact counts over live documents, per model and full-text field. */
    stats: Record<string, Record<string, { docs: number; tokens: number }>>;
    /** Per model and fingerprint of its index definitions, analyzers and the schema version: writes by servers with that fingerprint since the model's index was last built. */
    schemas: Record<string, Record<string, number>>;
  };
}

interface IndexRun {
  id: string;                 // the id of its first file when written; unique
  tier: number;
  /** Union of its files' docRanges. */
  docRanges: Record<string, [number, number]>;
  docs: number;               // documents (`__doc` entries) it was written with
  dead: number;               // of them superseded since (section 6.3, reclaim)
  deletes: number;            // entries of its `__del` lists
  byteSize: number;
  /** Files in key order; omitted for runs whose files the levels object lists. */
  files?: IndexFileMeta[];
}

interface IndexFileMeta {
  id: string;                 // object key is index/<id>.sbidx
  minKey: PostingKey;
  maxKey: PostingKey;
  /** Smallest and largest docId per model, over all lists except `__del` (ids are per model). A model with only delete lists is absent. */
  docRanges: Record<string, [number, number]>;
  docs: number;               // entries of its `__doc` lists
  deletes: number;            // entries of its `__del` lists
  byteSize: number;
  /** Analyzer id per full-text field (`<model>.<field>`) this file was built with. */
  analyzers: Record<string, string>;
  /** Where the footer lies (Phase 4b step 3; what the trailer says). Required. */
  footer: FooterLoc;
}

/** Also on every row segment's `SegmentMeta` (Phase 4b step 3). */
interface FooterLoc {
  offset: number;
  len: number;
  crc32: number;
}
```

`footer` is required (since RFC 0004 Phase 1; it was optional in Phase 4b step 3) and `formatVersion` stays 3: every writer records it (the Rust `SegmentBuilder` and `IndexWriter`, and `segmentFooterLoc` over a segment's bytes where the server builds a `SegmentMeta`), readers never read a trailer to find a footer (the executor, and `IndexMergeJob`, whose `MergeFile` carries the location too), and a manifest entry without one fails to parse: stores written before are rebuilt (no backward compatibility before a first release).

Every run summary is inline because consolidation updates `dead` of the run holding each document it supersedes, and the swap must not read or rewrite the immutable object. Runs written by consolidation (one file each) carry their file inline; every compaction step writes a new levels object, `{ formatVersion: 2, kind: "index", runs: { [runId]: IndexFileMeta[] } }`, with the files of every other run.

`stats` is exact because consolidation sees both the old and the new version of every row it replaces: it subtracts one and adds the other. `docs` counts live documents with at least one token in the field and `tokens` sums their field lengths; zero entries are omitted.

**Server (Phase 4a).** `packages/runtime` writes this as `ManifestV2` with `formatVersion: 3` (the type name is kept); there is no reader for version 2 and no migration path, by decision. `index.levels` names an immutable `manifests/idx-<id>.json`, written create-if-absent before the swap that names it; the writer puts the parsed object into the sequencer's `IndexLevelsCache`, so the next step does not read it back. `index.schema` (Rust `schema_fingerprint`, FNV-1a over the full-text and indexed fields, compound indexes, analyzers and the schema version) is not in the engine's manifest: the server needs it to decide on a reindex (section 8.3). Every `manifest.json` swap carries `index`: consolidation changes it, index compaction and reindex replace it, row compaction, `commitCompaction` and the takeover epoch swap copy it unchanged. Every partition of a partitioned workspace has its own storage root, manifest and index, so document frequency is per partition.

---

## 8. Write Path

### 8.1 Consolidation

Added to the existing steps of RFC 0002 section 6.3. For each dirty row, with `old` the flushed state and `new` the merged state:

1. Compute the index entries of both: tokens with frequencies, equality, compound and ordered keys, sync groups (`""` for a row without groups), field lengths.
2. If they are equal, carry the `docId` over and stop. An edit to unindexed fields only writes nothing to the index.
3. Otherwise, if `old` had a `docId`, add it to this file's `__del` list and subtract `old` from `stats`. If `new` is live, allocate a `docId`, emit its postings and its `__doc` entry, and add it to `stats`. A tombstone has no `docId`.

The owner then uploads the L0 row segment, the delta pack and the L0 index file (none when no row's entries changed), and swaps `manifest.json` once. That swap adds the segment and the index file and advances `flushedSeq`, `nextDocId` and `stats`. The WAL is trimmed afterwards, as today.

**Invariant:** the manifest names a row state and an index state for exactly the same `flushedSeq`. A crash before the swap leaves orphan objects for the sweeper. A fenced owner fails the swap and publishes nothing.

**Server (Phase 4a).** `WorkspaceSequencer.flushSnapshotToR2` with the WASM codec calls `indexConsolidate` (Rust `index::server::consolidate`) once per consolidation. It returns the v6 segment (with a `docId` per row), the consolidation's index file and an `IndexUpdate` (`baseNextDocId`, `nextDocId`, `statsDelta`, the superseded ids per model); the swap applies the update to whatever `index` the current manifest holds (`indexApplyUpdate`: a new run of tier 0, and one `dead` per superseded id on the run holding it), which fails if `nextDocId` moved under it, since only the owner allocates ids. The old version of each dirty row comes from `RowSource`: the row LRU entry a commit moves aside when it first touches a flushed row (`flushedBases`), otherwise one batched point lookup over range reads per overlapping segment (`getSegmentRowsWithDocIds`, the read-through path of RFC 0002). No whole segment is read. A row's id is the largest id stored with any of its segment versions. After the swap, the written state and its new id become the row's base (if it is dirty again) or its LRU entry. Segment ids get a random suffix, so a fenced owner's upload can never overwrite an object the new owner named. Index file ids are `idx-c-<unique>`.

`sweepOrphans` lists `index/` next to `segments/` and `manifests/` and keeps what the current manifest names (the inline runs' files, the files of `index.levels` and that object) and what its checkpoints list (RFC 0002, "Checkpoints"), with the same grace period and epoch rule as segments, so the files of a crashed or fenced consolidation or of an aborted index step go after the grace period.

Peak memory of a consolidation, beyond the snapshot rows the sequencer already holds: one old version per dirty row (from the LRU or the lookup blocks), the encoded segment and the encoded L0 index file (both proportional to the dirty rows), and the JSON passed to WASM. Nothing is proportional to the workspace.

### 8.2 Compaction

Index compaction follows the policy of section 6.3, is triggered and fenced like row compaction and runs independently of it. It streams: inputs are read block by block, and output is cut at 16 MB.

- Lists for the same key are concatenated, oldest input run first. The merge checks that this order is ascending in `docId` and fails otherwise.
- Postings whose `docId` is in the delete set of their model are dropped, with their `__doc` entries.
- `__del` lists are the exception: they name ids of older runs, so they are not ascending across runs. They are merged as a sorted union, and an entry is kept only when its id lies in the document range of a run outside the merge (section 6.3). A merge of every run keeps none.
- A frame with no deleted id is copied without decoding. A partial frame that fits next to postings already pending is re-encoded together with them, so short frames from many small files coalesce.
- Output files are cut after the list that brings them to 16 MB. A list is never split, so a single list larger than that makes a larger file.

**Server (Phase 4a).** `compactIndexOnce` (`index-compaction.ts`) runs one step; Rust decides everything:

- `indexPickJob` (Rust `pick_run_job` over the runs with their files): with `force`, every run into one (none when the index is already one run with nothing to drop); else the oldest 8 runs of the lowest tier that holds 8; else the reclaim of section 6.3. The job carries the ranges whose `__del` entries survive. `indexJobDue` answers the same question from `manifest.json` alone, for the automatic trigger.
- `WasmIndexMerge` (Rust `IndexMergeJob`) is a resumable merge with no I/O of its own: each `step` names byte ranges (footers, located by the manifest, then the `__del` blocks of every file that has delete entries, then data windows of `readAheadBytes`, 256 KB by default, prefetched for chains that will need them), the host fetches exactly those in parallel and passes them back, and finished output files come out one at a time to be uploaded. Each input run is read as a chain of disjoint files. Memory: one read-ahead window per input, the frames of the list being merged, the delete set (a 64-bit bitmap per model) and one output file up to `maxFileBytes`. Footers go into a shared `WasmFooterCache` (immutable objects).
- `indexAfterJob` lays out the base's runs with the inputs replaced by the output run (none when the merge wrote no file) and the new levels object, written as a new `manifests/idx-*.json`; `indexRebase` makes the swap. It applies to a manifest whose runs are the base's (with `dead` counts at least as high) followed by new runs of tier 0 from consolidation, and returns null for anything else (another compaction, a reindex, a schema change), in which case the outputs are deleted and the step is aborted. A takeover is no reason: the new owner's consolidation adds a run of tier 0 like any other, and the step is fenced by `manifest.compactorEpoch`, not by the owner's `epoch` (RFC 0002, section 6.3). The output's `dead` is what the current manifest counts beyond the base in the input runs: documents a consolidation superseded while the merge copied them. The swap adds a checkpoint that keeps the inputs and the old levels object for `checkpointLifetimeMs` (RFC 0002, "Checkpoints"); with a lifetime of 0 they are deleted after the swap.

The sequencer's `WorkspaceCompactor` runs index steps after row compaction, from the same automatic trigger (a consolidation that leaves `l0FanIn` row segments, or an index step due, or a pending reindex) and from `compactLeveled()`; `force` makes the first step a merge of every run. `compactIndex()` runs them alone. Row compaction itself only moves ids along: the k-way merge keeps the largest id of a row's versions, CRDT compaction and migrations keep it with the row (also when a migration changes the key), and dropping a pruned tombstone changes nothing in the index: a tombstone is not live, and the id stored with it is already in `__del`. `compactWorkspaceR2` (the whole-workspace path) keeps ids the same way.

### 8.3 Reindex

Declaring a new `fullText` or `indexed` field, or changing an analyzer, needs postings for existing rows. This rides the existing whole-workspace migration rewrite (`needsReindex`), which then also rebuilds the index and compacts the id space (live rows are renumbered from 0 per model, in key order). In the engine, a migration that rewrites no segment still rebuilds the index from the flushed rows, keeping their ids. Until it finishes, a query that needs a missing index fails with a retryable `index-building` error instead of scanning the workspace.

**Server (Phase 4a), deviation:** the server keeps ids instead of renumbering. A reindex runs as an index compaction step when a model with documents was indexed for another fingerprint than the running schema's (`index.schemas`) and no segment still needs a row migration. It streams every flushed row with its stored id (the same k-way merge over range-read data blocks as row compaction) into `WasmIndexRunBuilder`, which validates that ids are unique, recounts `stats` and emits sorted runs of up to 8 MB; an interleaving merge (k-way by id, at most 16 sorted batches at a time) joins them into one run of the deepest tier. Because ids are kept, consolidations that land meanwhile stay valid: the swap rebases onto them (replacing the base's runs, keeping the newer tier-0 runs and adding their statistics delta and superseded counts). It rebuilds the index of every model, also when one changed. Writes by a server of another version that land meanwhile stay counted in `index.schemas`, so another reindex is due. Renumbering would need every consolidation to stop during the rebuild; ids are never reused, only their postings and delete entries go.

### 8.4 Other engine write paths

Every path that changes flushed rows keeps the index, delete set, counters and statistics exact, with one manifest save that names rows and index together:

- **Import** applies the rule of 8.1 to each incoming row, with `old` the row's flushed state and `new` that state merged with the incoming row, and writes one index file (a run of tier 0). An imported segment is decoded and rebuilt with local ids, because its own ids belong to another storage root. Dirty memtable rows over these rows absorb the new flushed state, so a flush still sees `new` as its memtable row.
- **Hydration** writes no segment and no index file (since the engine speed work of 2026-12-03). Hydrated rows are merged, decoded, into the confirmed memtable against the memtable row or the flushed row, like rows of applied server events, and are part of the index tail until the next flush indexes them by the rule of 8.1. For reopen, the batch is stored once as a replay object of encoded rows (`rep-<num>-g<gen>`, no compression) and named by a `ReplayRecord { seq, kind: Rows }` in `manifest.replay`, in the manifest save that records the new head and before memory changes.
- **Eviction and purge** of rows that live only in the memtable are a removal plus a `ReplayRecord { kind: Evict }`. For rows held by segments they still rewrite those segments without the evicted rows (only segments whose key range and Bloom filter can hold a key): their live ids go to the delete set in a `__del`-only run of tier 0 and their statistics are subtracted; kept rows keep their ids.
- **Replay log.** `manifest.replay` lists hydrations, evictions and at most one leading checkpoint, oldest first. Open applies each record after every WAL event with `seq <= record.seq` and before the next one. When the log holds more than twice the memtable plus 1,024 entries it is folded into one `Checkpoint` record (the whole memtable at the head; the WAL is trimmed to the head), so a host that never flushes pays memory in proportion to the rows it holds. A flush and a reset empty the log.
- **Reset** drops the index with the rows.
- **Open** loads the delete set from the `__del` lists of the files the manifest names; index objects it does not name are orphans from an interrupted write and are ignored. It then replays the WAL onto the flushed state, which hydration and import may have advanced to the same seq as a replayed event. An event's own ops apply in order, but its result joins any state at or after its seq by the tie rule of `RowState::merge_from`, as reads do, so the replayed memtable row is again the flushed state merged with the events (the `new` of 8.1).
- **Object ids** of segments and index files the engine writes carry the generation of the manifest that first names them, which grows with every save that adds an object, so a counter that restarts on open can never reuse a live object's id.

### 8.5 Resumable engine jobs

*Implemented in RFC 0004 Phase 1* (`crates/syncbase-core/src/engine_jobs.rs`). The engine's write paths of 8.1 to 8.4 that are not proportional to one write run as jobs a host steps with a time budget (`start_job`, `step_job`, `abandon_job`; `StepBudget::timed`, checked every 8 units and at every phase boundary before fixed work), so it answers reads and takes writes between steps (RFC 0004 section 10.3). The synchronous entry points (`flush_l0`, `checkpoint_memtable`, `compact_all`, `evict_rows`, `purge_unauthorized_rows`) start the same job and run it to completion; an engine host turns that off for due work (`set_defer_jobs`) and steps index merges and checkpoints itself.

| job | steps | publish |
| --- | --- | --- |
| Flush (8.1) | Freezes the memtable and its flushed bases at start (a fresh memtable takes writes); then rows in key order (rule of 8.1 per row, pushed to an incremental `SegmentWriter`), posting lists of the index file (`DocFileWriter::add_lists_while`), sealing | The manifest adds the segment and the run, drops the replay records the frozen memtable covered and trims the WAL; flushed bases of keys rewritten meanwhile become the frozen rows; the frozen layer is handed back as garbage |
| Checkpoint (8.4) | Walks the live memtable by key; a row written ahead of the cursor is captured as it was before the write | One `Checkpoint` record replaces the records it covers; later records stay |
| Compaction (8.2, rows) | k-way merge over `SegmentCursor`s with CRDT folding and the tombstone watermark | Replaces the inputs with the output; a forced index merge of every run follows as its own job; overlays are rebased (O(pending writes)) |
| Index merge (8.2) | `IndexMergeJob` with a 32 KB read-ahead and a pause after 16 KB of output (`with_step_limit`; an empty `Need`), then the delete set of the remaining files | The runs of the merge are replaced |
| Eviction, purge (8.4) | Scans the segments that can hold a key (rewriting them without the evicted rows), then removals and the `__del`-only index file | A step of its own (a live table reads the rows it changes first): segments, run, replay `Evict` record for memtable rows, pending writes on evicted rows dropped, overlays rebased only when needed |

Invariants:

- **One manifest save per job**, at its last step: before it, reads see the state before the job, after it the state after (writes taken meanwhile stay in the memtable, over the frozen one for a flush; no write is lost or applied twice). One job at a time; only a flush may start while a frozen memtable waits (a frozen memtable is flushed before any other job starts).
- **Crash at any step:** the store reopens to the last published state; objects a job wrote that no manifest names are deleted on open (`sweep_orphans`, prefixes `seg-l0-`, `seg-l1-`, `seg-ev-`, `seg-hyd-`, `rep-`, `index/idx-`). `abandon_job` deletes them at once and keeps a frozen memtable for the next flush.
- **Memory a job frees** (a frozen layer, flushed bases, replaced segments with their footers and cached blocks) is released a chunk per `reclaim_step` (one replaced segment per step), not in the publishing step. Rows removed from the memtable by an eviction leave rows, live set and statistics at once; their postings are cleaned up later (queries hide their slots meanwhile).
- **Reads during a flush** see the active memtable over the frozen one over the segments (`MemStack`); the masks of both layers' flushed bases are disjoint.

Verified by `tests/state_machine.rs` (start, step with unit budgets, abandon and reclaim actions in the random streams, index invariants and an orphan check after every step, reopen after every step; `crash_after_every_step_of_every_job_kind`) and `tests/live_footprint.rs` (jobs stepped between ops with live subscriptions). Native at 50k rows of 1 KB with a 1.5 ms budget, the longest step of any job is 2.2 ms (a flush's publish); in WASM with the host's 3 ms budget, 5.3 ms (an index merge round).

---

## 9. Read Path

The read path is built (Phase 3) in `crates/syncbase-core/src/query/index_exec/`. Since Phase 4b it serves every engine query: `query`, `count`, `aggregate`, `explain`, `scan_index`, `scan_index_range`, `count_index` and `scan_sync_group`, over the confirmed, optimistic and named overlay views, natively, in WASM and through FFI. The old executor and planner are deleted; a brute-force oracle checks it (section 12). On the server it serves `/sync/query`, `/sync/aggregate`, `/sync/explain` and `/sync/partial` through the edge reader (section 9.7).

### 9.1 A resumable executor

The Rust `ObjectStore` trait is synchronous, and WASM cannot block on a network read. The executor is therefore written without I/O:

```rust
pub struct BlockRequest { pub key: String, pub offset: u64, pub len: u64 }

pub enum Step<T> {
    /// Byte ranges the executor needs before it can continue.
    Need(Vec<BlockRequest>),
    Done(T),
}

impl IndexExecution {
    pub fn query(schema, manifest, spec, sync_filter, tail: Tail, limits, cache: &FooterCache) -> Result<Self>;
    pub fn aggregate(/* same */) -> Result<Self>;
    pub fn count(/* same */) -> Result<Self>;
    pub fn scan(schema, manifest, spec: ScanSpec, count_only, sync_filter, tail, cache) -> Result<Self>;
    pub fn step(&mut self, supplied: Vec<(BlockRequest, Vec<u8>)>) -> Result<Step<IndexOutput>>;
    pub fn explain(&self) -> IndexExplain;          // dry before the first step, actual after Done
    pub fn footer_cache(&self) -> &FooterCache;     // to keep for the next query
    pub fn run(&mut self, store: &impl ObjectStore) -> Result<IndexOutput>; // the loop below
}
```

A `BlockRequest` is an object key and a byte range, nothing else. The host loops: fetch every requested range in parallel through its block cache, then call `step` again with exactly those ranges. Each loop is one round trip, so the executor asks for everything it can use at once. A supplied range that was not requested, or of the wrong length, is an error, and so is any corrupt byte: the execution fails, it never panics (fuzzed). Every request lies inside its object and never covers a whole object: footer ranges come from the manifest (`IndexFileMeta.footer`, `SegmentMeta.footer`, checked against `byte_size` as a trailer would be), blocks from footers. On Cloudflare the loop is TypeScript over R2; natively and on OPFS it is `run` over `ObjectStore::get_range`. `FooterCache` holds decoded footers of immutable objects, so it is never stale; a host keeps one per storage root.

### 9.2 Round trips

| Round | Reads | Skipped warm |
| --- | --- | --- |
| 1 | Footers of the index files whose key range holds the model, located by the manifest (section 7); footers of the segments that can hold the keys of `_id` lookups | Yes (`FooterCache`) |
| 2 | Posting blocks of every list the filter reads, the `__del` lists, the caller's `__sg` lists; data blocks of `_id` lookups | |
| (3) | An ordered walk (section 14, item 17): the blocks of the sort field's `__ord:` lists it reaches | |
| 3 | `__doc` blocks of the documents whose row ids decide the page | |
| 4 | Footers of the row segments whose key range holds a row that is fetched | Yes |
| 5 | Data blocks of the rows that are fetched | |

**The bound (Phase 4b step 3).** For one storage root a cold query takes at most 5 rounds, 6 with an ordered walk, and a warm one at most 3 (fewer when a later round finds its blocks already decoded); every manifest entry carries its footer location, so no trailer is read. Partitions step in lockstep, so the rounds are per query; more than one partition adds the version lookup of section 9.7 (segment footers and data blocks of the other partitions' matches: at most 2 rounds). `manifest.json` and the tail come before round 1 and are not counted. Objects: every index file whose key range holds the model (one per run per list key, section 6.3), and per fetched row at most one segment per level plus the L0 segments whose key range holds it (levels are key-disjoint, also under compaction); no other segment is opened (checked after every query and page of the executor's differential suite, `check_segments_opened`; the endpoint tests of section 9.7 check rounds against this bound). Before step 3 round 1 read the trailer of every segment that could hold the model, so a cold query opened every segment of the workspace (650 at 1M rows). Index posting blocks are not narrowed by docId range, because no list is read before another (Phase 5 adds id-range skipping and MAXSCORE, which add a round per refinement).

Measured with `cargo run --release -p syncbase-core --example index_query_cost`: **the Rust engine over an in-memory store, not the server path of section 2.1.** 100k issues shaped like `benchmarks/search` (title 5-12 words, description 30-200 words, Zipf 1.07 over 50k words, 20 teams with sync groups, status), loaded through `commit_authoritative` with a flush every 200 rows (500 L0 segments, 17 index files after size-tiered merges, 178 MB). Every query is the Phase 0 class with `limit: 10` by `_score` (`eq_team`: `limit: 50`, no sort), the caller holds every team group (`text_one_group`: one). Cold has an empty `FooterCache`; warm reuses the cold run's footer cache and serves every range from a block cache (nothing reaches the store); CPU is time inside `step`, median of 5 warm runs, on the shared 10-core Mac.

| Class | Matches | Cold rounds | Cold objects / requests | Cold bytes (footers) | Warm rounds / requests | Warm bytes from cache | Warm CPU |
| --- | --- | --- | --- | --- | --- | --- | --- |
| rare term | 1 | 6 | 517 / 583 | 859 KB (269 KB) | 3 / 48 | 574 KB | 7.3 ms |
| most common term | 87,456 | 6 | 517 / 623 | 1.33 MB (330 KB) | 3 / 79 | 1.02 MB | 37 ms |
| most common, `includeTotal` | 87,456 | 6 | 517 / 623 | 1.33 MB (330 KB) | 3 / 79 | 1.02 MB | 37 ms |
| two-term AND | | 6 | 517 / 633 | 1.41 MB (330 KB) | 3 / 89 | 1.07 MB | 12 ms |
| five-term AND | | 6 | 517 / 690 | 2.26 MB (330 KB) | 3 / 146 | 1.92 MB | 19 ms |
| `or` of five | | 6 | 517 / 690 | 2.26 MB (330 KB) | 3 / 146 | 1.92 MB | 42 ms |
| term + `teamId` | 466 | 6 | 517 / 619 | 1.20 MB (329 KB) | 3 / 75 | 881 KB | 10 ms |
| term, one sync group | 466 | 6 | 517 / 605 | 1.02 MB (329 KB) | 3 / 61 | 677 KB | 5.4 ms |
| `teamId` equality, `limit: 50` | 7,494 | 6 | 517 / 646 | 1.41 MB (283 KB) | 3 / 109 | 1.12 MB | 21 ms |

Phase 0 read 68 objects and 183 MB for every one of these queries at 100k rows (section 2.1). After `compact_all` (one 134 MB segment, one 33 MB index file) cold queries read 1.9 to 2.6 MB, of which 1.73 MB is the single segment's footer (it still carries the posting-block directory and the key Bloom filter for 100k rows), and warm queries 169 KB (rare term) to 867 KB (`teamId` equality). The objects column counts the 500 segment trailers of round 1. The engine's 17 files are 17 one-file runs of the policy of section 6.3. What the bytes are, and what to change, is in section 14 (items 13 to 16).

**Server path, tiered runs (Phase 4a).** `bun benchmarks/search/src/index-read-cost.ts <dir>` runs the same classes through the test host loop (`IndexQueryExecution` over range reads, no tail) on a store written by `SB_WRITE_COST_KEEP=<dir> bun benchmarks/search/src/write-cost.ts 30000` (the 30k `load.ts` workload; a default 100k load spends most of its time in hot-engine eviction, section 14 item 19). After the load the index is 10 runs of one file each, 11.1 MB: two of tier 2 (4.5 MB each), two of tier 1 (0.7 MB), six of tier 0 (0.1 MB); 25 row segments. Cold: an empty footer cache, every range from the store. Warm: the cold run's footer cache, every range served from a block cache; requests and bytes are what the executor asks for.

| Class | Cold rounds / requests | Cold bytes | Warm rounds / requests | Warm bytes | Warm CPU |
| --- | --- | --- | --- | --- | --- |
| rare term | 6 / 70 | 758 KB | 3 / 25 | 179 KB | 4.7 ms |
| most common term | 6 / 98 | 4.55 MB | 3 / 45 | 346 KB | 14 ms |
| most common, `includeTotal` | 6 / 98 | 4.55 MB | 3 / 45 | 346 KB | 14 ms |
| two-term AND | 6 / 100 | 3.63 MB | 3 / 49 | 325 KB | 5.0 ms |
| five-term AND | 6 / 127 | 4.36 MB | 3 / 75 | 614 KB | 9.2 ms |
| `or` of five | 6 / 126 | 3.90 MB | 3 / 75 | 611 KB | 18 ms |
| term + `teamId` | 6 / 105 | 4.13 MB | 3 / 53 | 364 KB | 5.0 ms |
| term, one sync group | 6 / 99 | 4.05 MB | 3 / 47 | 292 KB | 2.7 ms |
| `teamId` equality, `limit: 50` | 6 / 129 | 918 KB | 3 / 84 | 334 KB | 7.8 ms |

Cold bytes are mostly segment footers (the difference between cold and warm): a page of 10 rows spread over the workspace needs the footer of every segment that can hold one, about 170 KB each while they still carry the posting directory and the Bloom filter (item 16); the rare term needs one row. A term costs one posting read per run that holds it (a run's files are key-disjoint, pinned by `a_term_lookup_reads_one_file_per_run`), so per-query requests grow with the number of runs: at most 7 per tier plus the 8 being merged, and `ceil(log_8(consolidations))` tiers. At 1M rows (5,000 consolidations of 200 rows) that is 5 tiers, at most about 35 runs and 17 on average, against 10 here: the warm rare-term query would ask for about 3.5 times the 25 ranges and, since each short list costs a block per run (item 13), up to about 0.6 MB instead of 179 KB. The footer cache keeps warm queries at 3 rounds and makes repeats flat (footers of immutable files never go stale); it misses only the files written since the last query: one per consolidation, and the outputs of each merge.

**Server path, edge reader (Phase 4b step 2).** The same classes and the same 30k workload, now through `runEdgeQuery` (`index-read-cost.ts` runs the server path; cold: new `EdgeIndexCaches`; warm: the same caches, every range from the block cache, nothing but `manifest.json` reaching the store). The store is written with segment v7, so the load writes the same index (10 runs, 11.1 MB) and 25 row segments without posting blocks.

| Class | Cold rounds / requests | Cold bytes | Warm rounds / requests | Warm bytes | Warm wall time |
| --- | --- | --- | --- | --- | --- |
| rare term | 6 / 70 | 420 KB | 3 / 25 | 179 KB | 3.4 ms |
| most common term | 6 / 98 | 1.49 MB | 3 / 45 | 346 KB | 11.3 ms |
| most common, `includeTotal` | 6 / 98 | 1.49 MB | 3 / 45 | 346 KB | 9.7 ms |
| two-term AND | 6 / 100 | 1.24 MB | 3 / 49 | 325 KB | 3.0 ms |
| five-term AND | 6 / 127 | 1.64 MB | 3 / 75 | 614 KB | 5.3 ms |
| `or` of five | 6 / 126 | 1.53 MB | 3 / 75 | 611 KB | 11.8 ms |
| term + `teamId` | 6 / 105 | 1.39 MB | 3 / 53 | 364 KB | 3.0 ms |
| term, one sync group | 6 / 99 | 1.32 MB | 3 / 47 | 292 KB | 1.7 ms |
| `teamId` equality, `limit: 50` | 6 / 129 | 575 KB | 3 / 84 | 334 KB | 4.7 ms |

Cold bytes fell by 37% to 67% against Phase 4a, all of it segment footers (v7 has no posting directory); rounds, requests and warm bytes are unchanged, since the executor asks for the same ranges. Warm wall time is the whole request (manifest read, caches, JSON), not only `step`.

**Bounded objects (Phase 4b step 3).** `bun run bench:search --sizes 100000,300000,1000000` with stores rebuilt by the step 3 bundle in a scratch `SB_BENCH_CACHE_DIR` (`benchmarks/search/results/2026-12-03-phase4b-step3.md` against `2026-12-03-phase4b-step2.md`; same rows and layout: 68, 297 and 650 segments). Cold reads and objects per query class, step 2 to step 3; cold bytes are within 2% of step 2 everywhere and warm queries still read only `manifest.json`:

| Class | 100k reads | 100k objects | 300k reads | 300k objects | 1M reads | 1M objects | 1M cold bytes | 1M cold ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| rare term | 159 to 72 | 86 to 23 | 331 to 120 | 212 to 31 | 824 to 174 | 653 to 38 | 6.4 MB | 55.5 to 49.7 |
| most common term | 194 to 105 | 86 to 30 | 345 to 133 | 212 to 31 | 885 to 234 | 653 to 38 | 8.2 MB | 452 to 336 |
| most common, `includeTotal` | 194 to 105 | 86 to 30 | 345 to 133 | 212 to 31 | 885 to 234 | 653 to 38 | 8.2 MB | 458 to 340 |
| two-term AND | 200 to 111 | 86 to 29 | 347 to 137 | 212 to 31 | 854 to 203 | 653 to 38 | 7.0 MB | 62.6 to 55.3 |
| five-term AND | 258 to 169 | 86 to 29 | 426 to 214 | 212 to 31 | 970 to 318 | 653 to 38 | 10.0 MB | 111 to 93.8 |
| `or` of five | 256 to 169 | 86 to 29 | 424 to 214 | 212 to 30 | 970 to 318 | 653 to 38 | 10.0 MB | 394 to 328 |
| term + `teamId` | 190 to 107 | 86 to 30 | 342 to 130 | 212 to 31 | 851 to 196 | 653 to 38 | 6.8 MB | 59.3 to 53.2 |
| term, one sync group | 176 to 93 | 86 to 30 | 309 to 97 | 212 to 31 | 751 to 96 | 653 to 38 | 5.5 MB | 30.1 to 22.5 |
| `teamId` equality, `limit: 50` | 232 to 149 | 86 to 21 | 459 to 250 | 212 to 22 | 1,235 to 585 | 653 to 29 | 9.6 MB | 137 to 73.8 |

Objects no longer grow with the workspace: the index files plus the segments holding the page (a page of 10 over two levels, 38 at 1M). The 650 trailers of 32 bytes were 21 KB, so bytes barely move: cold bytes are index blocks (short lists cost a whole block per run, item 13; the common term's long lists) and the page's footers and data blocks. The step 3 loads ran without the step 2 loader knobs (`maxLoadedRows` 150000, a restart every 100k rows; same stored layout) and still took 364 s at 1M with a peak RSS of 2.78 GB, against 423 s and 4.42 GB with them, helped by the hot engine's rows-only memtable (item 12).

### 9.3 Evaluation

**Lowering.** The filter becomes a tree of set operations whose leaves are index lists. Every node evaluates to `(sure, maybe)`: documents that match, documents that might, and nothing outside both matches. `and` intersects both (`maybe = ∩ possible \ sure`), `or` unions them, `not` maps `(s, m)` to `(U \ (s ∪ m), m)`. A predicate the index answers exactly has an empty `maybe`; one it cannot answer is `(∅, U)`. Rows are fetched only for the final `maybe` and checked against the **whole** filter with `eval_filter_in`, the function today's executor uses, so match sets are identical by construction (and checked by the differential suite). Postings are exact for the document they name, so `sure` is never re-verified.

| Predicate on field `f` | `indexed` `f` | Other `f` |
| --- | --- | --- |
| `eq`, `in` (non-null values) | `__ord:f` point keys, exact unless the key is lossy | single-field index: its equality key, a superset (keys do not encode the type: `"1"`, `1` and `true` share one); else residual |
| `eq null`, `exists` | every `__ord:f` key (the complement for `eq null`), exact | residual |
| `ne`, `notIn` | `not` of `eq` / `in` | as `eq` / `in` |
| `range` | `__ord:f` key range; exclusive bounds exact; only lossy keys equal to a bound are `maybe` | residual |
| `prefix` | `__ord:f` key range, exact unless the prefix is longer than the key (then every posting is `maybe`) | residual |
| `text` on a `fullText` field | `and` of the `__ft:f` token lists, exact; an empty token list is `all` | |
| `text` substring (other field, or no field) | residual | residual |
| `_id` `eq` / `in` | row lookup by key in the segments (key Bloom filters, one data block per segment), exact | |
| `_id` `range` / `prefix` | residual | |

An `__ord:` key is lossy when its string or JSON payload has exactly 1023 characters (bytes: 2047), the truncation length: it may stand for several values. A compound index whose fields are all bound by `eq` clauses of one `and` adds its list as a superset leaf when some field is not `indexed` (today's compound fusion), which only narrows `maybe`.

**Universe, delete set, authorization.** `U` is the union of the model's `__sg` lists (every live document has at least one, `""` for public rows), read only when the tree needs it (`all`, `not`, residuals). It is not `[0, nextDocId)` minus the delete set: a merge of every file drops the `__del` lists, after which ids of deleted documents are in neither. With a `SyncFilter`, `U` is the caller's lists plus `""` instead, which is also the authorization set. The delete set is the union of every file's `__del` list plus the flushed document ids of the tail. Then `sure := (sure \ deleted) ∩ authorized` and `maybe := (maybe \ deleted) ∩ authorized \ sure`.

**Predicates that make every candidate's row a fetch:** substring `text` (no field, or a field that is not `fullText`), every predicate on a field that is neither `indexed` nor in a single-field index (and `eq null`, `exists`, `range`, `prefix` on any non-`indexed` field), `eq`/`in` through a single-field (non-`indexed`) index, `range`/`prefix` on `_id`, lossy `__ord:` keys at a bound, and prefixes longer than 1023 characters. "Every candidate" is `maybe` after the rest of the tree: `text "foo" and notes = "x"` fetches the rows of the `foo` documents only. `maybe` rows outside the page window are fetched only when `includeTotal` needs their count.

**Selection.** Let `p` be the number of leading `_score` sort fields (known from postings) and `k = offset + limit + 1`. The window is every candidate whose score prefix is not before the cursor and not after the k-th best prefix among documents that surely match and surely follow the cursor (all candidates when `p = 0` or there is no limit). Row ids (`__doc`) are resolved for the window. If a later sort field needs row values, rows are fetched for the whole window; otherwise (`_score`, `_id` only) for the ranks that can still land on the page: `[offset - m, offset + limit)` of the window ranked by `(prefix, _id)`, where `m` is the number of window documents that need a row check. A query that needs no row check fetches exactly the rows of its page. Exact totals (`includeTotal`) are counts of document sets and cost no rows. Aggregates fetch the rows of every match and fold them with today's aggregation code, in row key order (so float sums agree).

**Fetched rows are re-checked against the caller's sync groups** and must be live with the document id that named them (the largest id over their segment versions, section 5); a mismatch is reported as corruption rather than answered.

Not in this phase (Phase 5): AND driven by the rarest term with id-range block skipping, block-max MAXSCORE. Every posting block of the involved lists is read.

### 9.4 The tail

The tail is every row the index does not hold. Since Phase 4b it is served through **in-memory postings**, not an exhaustive scan:

- **Layers.** A `Tail` is a stack of `MemLayer`s, lowest first: on a client the memtable, then the overlays of the view (default overlay, or a named overlay); on a host the rows it collected (`Tail::from_rows(schema, model, Vec<TailRow>)`, one layer). Each `MemLayer` keeps, per model, a slot per row and `ModelPostings`: a `live` set of slots, `index -> key -> DocSet` lists computed with the same `DocEntries` the index writer uses (so a tail row has exactly the posting keys its flushed version will have), the full-text forward map (`tf` and length per field) and per-field statistics. Layers keep these up to date on every upsert and remove, and a schema change reindexes them.
- **One document id space.** A tail row in layer `l`, slot `s` is document `(0x8000_0000 | l) << 32 | s`. Index files use ids below `2^53`, so tail and flushed documents live in one `DocSet64` and every set operation of section 9.3 runs over both at once; `split_at_part` separates them where they need different handling.
- **Masking.** The flushed ids of superseded rows join the delete set for the query, so no indexed version of a changed row can match through its flushed postings: the engine keeps the flushed id of every memtable row (`FlushedBases`, which also holds their masks and full-text lengths), and the flushed ids of overlay-only rows are looked up when the query starts (one point read per such row, cached by the block cache). A host passes `flushed_doc_id` with each `TailRow`.
- **Shadowing.** A row in a higher layer hides the same key in lower layers: those slots form a `hidden` set subtracted like the delete set.
- **Row checks.** Tail candidates that need a row check (`maybe`) are checked against their in-memory rows during evaluation, so only flushed documents are ever fetched; tail rows of the page are returned without a read.
- **Aggregates and scans** use the same documents: aggregates fold the rows of every match in key order, `scan_index`/`scan_index_range`/`scan_sync_group`/`count_index` (`ScanSpec`: index, bounds, limit, direction) walk the merged lists in `(key, row id)` order, a row listed once at its first key.

Optimistic and draft edits are searchable immediately and need no index files of their own. The server's tail is the owner's unflushed rows (section 9.7).

### 9.5 Scoring and analysis

- **Formula.** BM25 with `k1 = 1.2`, `b = 0.75`, per term of a document: `idf * ((tf * (k1 + 1)) / (tf + k1 * ((1 - b) + b * (dl / avgdl))))`, `idf = ln(1 + (N - df + 0.5) / (df + 0.5))`.
- **Statistics (exact, Phase 4b).** Statistics are exact over the documents the view holds. `N` and `avgdl = tokens / N` are `manifest.index.stats` of the term's field minus the statistics of the flushed versions the tail masks, plus those of the visible tail rows (`avgdl = 1` when `N = 0`). `df` is the number of live documents in the term's lists (the lists of a `text` term are always read whole, so this costs nothing) plus the visible tail rows holding the term; it is clamped to `N`. This deviates from the earlier plan (summed list counts, which count superseded documents until a merge drops them, as in Lucene): exact counts make scores independent of when merges run, and let the TypeScript engine, which keeps every row in memory, score bit for bit like the Rust engines. Statistics are the view's: the server scores with every row of the workspace (or partition), a client with the rows it holds, so the same query may score differently remotely and locally; a `_score` cursor carries its statistics, so pages continue consistently on either side.
- **Term frequency and length.** Index documents use the stored `tf` and the quantized length (`decode_field_len`). Tail rows use `tf` and length from their layer's forward map (the same tokenizer), the length quantized the same way, so a row scores the same before and after its flush.
- **Which terms score.** The scoring terms are the distinct `(field, token)` pairs of `text` clauses on `fullText` fields that are not under any `not`. A document's score is the sum over the scoring terms it contains, wherever those clauses sit: several `text` clauses add up (a pair repeated across clauses counts once), a document matched through another `or` branch still scores the terms it contains, and a clause under `not` filters only. A substring `text` clause (no field, or a field that is not `fullText`) filters and scores nothing.
- **Presence.** As today, hits carry a score exactly when the filter has a `text` clause of any kind; it is `0` for a document with no scoring term. Sorting by `_score` without a `text` clause sorts on `null` (the rest of the sort and `_id` decide).
- **Determinism.** Terms are summed in ascending `(field, token)` byte order, from `0`, with only IEEE-754 basic operations, and `ln` is `det_ln`, a port of fdlibm's `__ieee754_log`: platform logarithms differ in the last bit (system libm natively, Rust's `libm` port in WASM, the engine's own in JavaScript). The TypeScript twin (`indexBm25Score` in `packages/client/src/query-engine.ts`) is checked bit for bit against vectors Rust generates (`packages/client/test/fixtures/bm25-vectors.json`).
- **Cursors.** A `_score` cursor stores the statistics of its first page (`QueryCursor.scoreStats`: `N` and tokens per field, `df` per term), so later pages score identically even if the collection changed. Other cursors carry none.
- **Partitions (Phase 4b).** A partitioned query scores each partition with that partition's statistics (section 9.7); the cursor of a later page carries the statistics of every partition (`QueryCursor.partitionScoreStats`). Scores of different partitions are therefore not on one scale: a rare term in a small partition scores higher there than the same document would in a large one. Summing statistics over partitions first, as planned, needs a round per partition before any posting is scored; it is item 25.
- Analyzer `word_v1`: split on non-alphanumeric characters, lowercase, one token per ideographic character, drop tokens over 64 bytes. Until Phase 5 the index uses `word_v0`, which is today's `tokenize_full_text` (the first two rules only), so that the index and the old postings can be compared token for token; index files record `word_v0` so that Phase 5 can tell which files need the reindex. Each full-text field names its analyzer in the schema, and each index file records it.

### 9.6 Query surface

Two optional fields on a `text` clause; defaults keep today's meaning.

- `match: "all" | "any"` (default `"all"`). `"any"` ranks rows that contain some of the terms.
- `prefix: boolean` (default `false`). The last token matches as a prefix, by a range scan over the sorted tokens, capped at 64 expansions.

*Landed early (RFC 0004 Phase 3b, for examples/linear's search box), without the cap:* `prefix` is a field of the `text` clause in Rust (`FilterExpr::Text`) and TypeScript. The word the query ends in, when no separator follows it, is one `__ft:<field>` key range (`[word, successor(word))`) in the lowered tree, exact like the other token lists, in the index and in the tail; the other words stay whole (`full_text_query_terms`, `full_text_matches` in `schema.rs`, also the row check). A range is not capped: every matching word's list is unioned. The prefix word adds no BM25 score (only the whole words score), so a query ordered by `_score` ranks by the words typed so far. A word given twice is also matched whole. `MemoryLocalEngine` answers it as a residual (row check), and the parity suite covers it. `match: "any"` is not done.

### 9.7 The edge reader (Phase 4b)

`runEdgeQuery` (`packages/runtime/src/edge-query.ts`) serves `POST /sync/query`, `/sync/aggregate`, `/sync/explain` and `/sync/partial` for one workspace or a set of partitions. It only moves bytes; Rust decides what to read.

- **One execution over all partitions.** `WasmIndexExecution` wraps a Rust `PartitionedExecution` (`query/index_exec/partitioned.rs`): one `IndexExecution` per partition, stepped in lockstep, so a round fetches every partition's ranges at once (request keys carry the partition: `"<i>:<key>"`). The rounds of section 9.2 are therefore per query, not per partition.
- **Merge.** Each partition runs the spec with `offset: 0`, `limit: offset + limit` and every field, then the pages are merged in Rust: rows are sorted by the spec's sort with the `_id` tie-break (`compare_sort_tuples`, the engine's comparator), the offset is skipped and the page cut. `hasNext` is set when the merged list runs past the page or any partition had more. Aggregates fold the matched rows of every partition with the engine's `fold_aggregate`. Scores are per partition (section 9.5). `explain` sums requests, bytes and counts over partitions and reports the rounds of the query.
- **Rows live in two partitions** (a row moving between them: the destination's put lands before the source's tombstone, or a row written under groups of two partitions). A version is superseded when another partition holds a live version with a larger `updatedSeq` (an equal one in an earlier partition), *whether that version matches or not*. With more than one partition every partition therefore looks up its current versions of the rows the others matched (`IndexExecution::begin_versions`, one more lockstep phase: segment footers and data blocks of those keys, or the tail row), and superseded versions leave pages, counts, totals and aggregates. Counts and totals over more than one partition count the merged matched rows (each partition reads them, `IndexExecution::matched_rows`, in lockstep with its page). When hits of a partition that had more than it returned are dropped, the page ends at the last hit every such partition reached: it can be shorter than the limit (even empty), with `hasNext` and a cursor that continues exactly; and `hasNext` can be set although every remaining hit of such a partition is superseded (the next page is then empty and last). With `offset`, when superseded hits empty the page before its offset, the execution continues after the bound with the rest of the offset (fresh partition executions over the same inputs, the first round's statistics in the cursor and its totals kept) instead of failing, as it did before RFC 0004 Phase 1 (pinned: `regression: superseded rows that empty a page before its offset continue past them`). Before Phase 4b step 3 only versions that both matched were compared, so a stale version answered for its row when the newer one did not match (pinned: `regression: a superseded version in one partition never answers for its row`).
- **The tail.** The owner returns its unflushed rows of the model through a new RPC, `WorkspaceSequencer.readTail(model)` (`PartitionedWorkspaceSequencer.readTail(model, partitionIds)`, `/tail` on the Cloudflare Durable Object, `readTail` on `SequencerWorkerClient`): every dirty or flushing row in raw form (tombstones included), with the document id and full-text lengths of its flushed version (`flushedDocId`, `flushedLens`), plus `flushedSeq` and `headSeq`. A worker asks once per request. The Fanout mirror is not a tail source: it does not know flushed document ids.
- **Consistency.** Document ids change only at consolidation, which also advances `flushedSeq`, so a tail and a manifest agree exactly when their `flushedSeq`s are equal. The sequencer marks itself publishing before its manifest swap and answers `readTail` only after the swap's bookkeeping finished, and retries when a consolidation started while it collected rows; the reader reloads the older side (the manifest when the tail is ahead, the tail when a consolidation landed after it was read), at most `MAX_SETTLE_ATTEMPTS` (8) times: at most 9 tail reads and 9 manifest reads per query. When they still disagree the request answers `503` with `retryable: true` and `Retry-After: 1` (`IndexReadRetryError`, `index-changing: manifest and tail did not settle`); before Phase 4b step 3 it was a 500.
- **Caches.** `EdgeIndexCaches`, one per isolate: decoded footers per storage root (`WasmFooterCache`, immutable objects, trimmed to the objects of the current manifest when it holds more than twice as many), parsed index levels objects, levels manifests, and a 32 MB byte-range cache (`createEdgeCachedR2` also caches `.sbidx` ranges). They outlive the request.
- **The index on the reader's disk.** The caches above help a query that was asked before. One that was not reads the bucket once per round of section 9.2, and a round trip from a Worker to R2 is 100 ms or more: on the hosted Linear example (a million Jira issues, 1.5 GB in 357 segments and 7 index files) a search never asked before took the reader 320 to 710 ms in 10 to 29 reads, four waves in a row. `SqlPageCache` (`packages/runtime/src/object-store.ts`) is a small cache for a reader that all of a workspace's reads are routed to and that has a disk (a Durable Object's SQLite storage; the example's `RoomReaderDO`). It holds the ranges a host names, in pages of 64 KB: `fill` reads them in the host's order and within a byte budget per call, so a host runs it in steps between queries, and stops at `maxBytes` (7 GB in the example, of the 10 GB a Durable Object's storage holds). `EdgeIndexCaches`' `onRoot` hands the host a root's live objects with their sizes and footer locations each time the root is read; the example keeps the index files and the segments' footers, 180 MB, on disk a minute after a deploy, and pages of objects named no longer are deleted. A range whose pages are all in the table is answered from it; any other is read from the bucket as it was asked for and not stored, so rows are never on the disk: storage there is billed by the gigabyte, and it is not a second copy of the bucket. With the index and footers there a search never asked before makes one round to the bucket, for its rows: 100 to 230 ms in the reader. With the whole workspace on disk (measured, not kept: 1.5 GB) it made none and took 10 to 40 ms. Whole-object reads (`manifest.json`, levels manifests) go to the bucket.
- **Missing objects.** An execution reads the objects of one manifest over several rounds. Row compactions, index compactions and a reindex keep what they replaced behind a checkpoint for `checkpointLifetimeMs` (default 15 minutes; RFC 0002, "Checkpoints"), so an execution that started on a manifest finishes on it, whatever lands in between: a query running while a reindex swaps answers from the old index files. Only an execution that outlives the lifetime, or a workspace compacted with a lifetime of 0, can miss an object (`IndexObjectMissingError`). It then restarts on reloaded manifests and tail, up to `MAX_MISSING_RESTARTS` (3) times; then the request answers a retryable `503` (`index-changing: ... was gone after 4 manifests`). Before Phase 4b step 3 it restarted once and a second deletion answered 500; before checkpoints every compaction deleted its inputs right after its swap.
- **The owner's hot engine keeps no postings.** The sequencer's engine (`WasmLocalEngine` until RFC 0004 Phase 4, now the runtime's `RustEngine`) serves point reads and key scans only (its queries run here, over its tail rows), so it keeps its memtable rows without in-memory postings (`SyncbaseEngine::set_rows_only`, `setRowsOnly(true)`, set by `WorkspaceSequencer` for the engines it uses, and since RFC 0004 Phase 4 by the fan-out's hot-row mirror); a query on such an engine fails with `this engine keeps rows without postings`. On the 30k write-cost load this took the load from 8.6 s to 6.5 s and the WASM memory at its end from 212 MB to 117 MB (section 14, item 12).
- **Tests.** `packages/runtime/test/edge-read-concurrency.test.ts` drives the real endpoints (`createSyncbaseWorker`) against brute force (the TypeScript engine over the rows the committed events produce; since RFC 0004 Phase 4, which deleted that engine, a test-only evaluator, `packages/runtime/test/query-oracle.ts`, over the rows a rows-only Rust engine folds from the events): a randomized differential with commits, consolidations, forced and automatic row and index compactions, a schema change with its reindex, a migration, restarts and a fenced takeover, single and partitioned (with moves), with sync-group users, sorts, text and cursors paged to the end while writes land between pages, each answer equal to brute force at the `headSeq` it reports; forced interleavings (a consolidation between the tail and the manifest read, and between the manifest and the first range read; the settle bound; with checkpoints, compactions and sweeps between the rounds of a query and a reindex mid-query, with no missing object and no restart, also at random points of the randomized run; without them, a compaction deleting an object mid-query, again during the restart, and under every restart, and a reindex mid-query; a query that outlives the lifetime); hot rows shadowing flushed ones; and I/O through a counting bucket (range reads only, rounds within the bound of section 9.2, warm repeats flat).
- **Schema changes.** The index of a model answers only for the fingerprint its documents were indexed for (`manifest.index.schemas`, section 8.3), so a changed model does not stop queries of the others, on servers of either version. Until a reindex finished, queries of a changed model answer `503 index-building` with `retryable: true` and `Retry-After`; a workspace that never consolidated user rows has no index and answers from its tail. The on-read migration of whole segments for queries is gone.
- **Partial loads.** `/sync/partial` is a query: an `id` partial is `_id eq`, a single-field index an `eq` on that field, a compound index an `and` of typed `eq`s, sorted by `_id`, paged by cursor (`limit` and `cursor`, optional; without a limit every match). It returns live rows with their full `RowState`, which a client merges like bootstrap rows. `/sync/bootstrap` keeps reading row segments whole.
- **Removed:** `GET /sync/query` (now 404; `POST` with a `QuerySpec` replaces it), `loadDeclarativeSegmentBlobs` and the whole-blob query exports.

---

## 10. Clients

- **Rust engine (OPFS and native):** identical. `flush_l0` writes an index file (a run), the policy of section 6.3 merges them, `compact_all` merges every run, and `ReadView` reads postings from the index plus the in-memory layers.
- **Rust engine reads (Phase 4b):** every `ReadView` query goes through `view_exec`, which builds the view's `Tail` and runs `IndexExecution` with the engine's caches (`ReadCaches`: shared decoded footers, a 16 MiB index-block LRU and the engine's data-block cache). `explain` returns `IndexExplain` (also through WASM and FFI); the TypeScript `ExplainReport` is that shape, which the TypeScript engine fills from its own planner (its operator-level report stays available as `explainPlan`).
- **TypeScript `MemoryLocalEngine`** (deleted in RFC 0004 Phase 4, with the parity suites): it held every row in memory and kept exhaustive evaluation, with the same formula and the same exact statistics as the Rust engines (`indexBm25Score`), so scores, orders and `_score` cursors (`scoreStats` included) were equal across the two engines; the parity suites compared them exactly. `searchFullText` is gone from every engine (`text` filters replace it; FFI keeps `search_full_text` as a thin `text` query until the Swift and Kotlin bindings are regenerated).

---

## 11. What Is Removed

All removed in Phase 4b:

- Posting blocks in row segments, and `PostingBlockEntry` and the posting directory in the segment footer (segment v7; readers skip the directory of older footers and never read their posting blocks). With them the Rust `scan_posting`, `scan_posting_range`, `search_full_text`, `read_posting_block` and `decode_posting_block_checked`, and the WASM `decodePostingBlockBytes`, `querySegmentIndex`, `querySegmentIndexRange` and `querySegmentFullText`.
- `SegmentSnapshot`, then `MemSnapshot`, as a query path, with `querySegmentsDeclarative`, `aggregateSegmentsDeclarative` and `explainSegmentsDeclarative` (WASM `execute*OnSegments`) over whole blobs, and `loadDeclarativeSegmentBlobs`.
- The per-segment range helpers `queryIndexRange`, `queryIndexBoundsRange` and `queryFullTextRange` and the whole-segment `SegmentCodec.queryIndex`, and `searchFullText` on every engine.
- BM25 over re-tokenized rows, and the `bm25-requires-full-candidate-set` rule.
- `JsonFallbackSegmentCodec`, and the `MemoryLocalEngine` fallback of a `WorkspaceSequencer` without WASM: the server needs WASM (in Bun and Node it is loaded on first use; on Workers it is passed in). The TypeScript `MemoryLocalEngine` stays for clients and fanout.
- `GET /sync/query` and the on-read migration of whole segments for queries (section 9.7).

Bootstrap keeps reading row segments whole. It wants every visible row, so there is nothing to skip.

---

## 12. Implementation Plan

Work lands on `main` phase by phase, so `main` must keep working in between. Phase 4 is split: 4a builds the server write path next to today's reads, 4b switches the readers and deletes. The new index is therefore built next to today's postings, checked against them, and only then switched to: Phases 2 and 3 add the write path and the new read path while every existing query still runs on segment postings, which serve as the oracle. Phase 4 switches all readers and deletes the old path in one step, so the two paths never both serve queries.

| Phase | Work | Verification |
| --- | --- | --- |
| 0 | Benchmark: 100k and 1M issues with titles and descriptions; rare term, common term, two-term AND, five-term OR, filtered search. Record round trips, bytes read, CPU and latency for today's path, locally and on R2 | Baseline numbers checked in |
| 1 | `index` module: frame codec, block and footer, builder, reader, 64-bit `DocSet`, delete set, `__doc` table | Codec fuzzing and round-trip properties |
| 2 | Write path in the Rust engine. Segment v6 stores a `docId` next to each row (posting blocks stay until Phase 4). `flush_l0`, `compact_all`, segment import, eviction and migrations maintain index files, the delete set, `nextDocId` and `stats` in the engine manifest. Queries are unchanged | `state_machine` and `overlay_state_machine` assert invariants 2, 3 and 5 after every step; `crash_consistency` crashes between the uploads and the manifest save |
| 3 | Resumable executor over index files plus the tail, with exhaustive scoring from stored frequencies and manifest statistics. Not yet used by any caller. The TypeScript scoring function is added next to today's and checked against vectors generated by Rust; `MemoryLocalEngine` switches to it in Phase 4, together with the Rust engines, so the two never disagree on `main`. Landed as `query::index_exec` (`IndexExecution` for hits, aggregates and explain; `SyncbaseEngine::index_tail`, `index_query`, `index_aggregate`); `indexBm25Score` in `query-engine.ts`. No WASM or FFI export yet | Differential suite (`query/index_exec/tests.rs`): random engine workloads (flushes, hydration, import, eviction, purge, `compact_all`, migrations, reopen, deletes and recreations, sync-group changes, memtable, default and named overlays) and random queries over all three views with and without a `SyncFilter`, driven only through `step`, give the same match sets, totals, page-by-page order (sorts without `_score`) and aggregates as today's executor, and the same order and score bits as a brute-force oracle (also against exact statistics after a full merge); a multi-block store; at most 6 rounds; no request reaches a whole object or the header; a plan without row checks fetches only the page's rows and data blocks; a selective query on 50k rows reads under 3% of the store; corrupt, truncated and unrequested ranges are errors; `bm25-vectors.json` is current (Rust) and matched bit for bit (Bun) |
| 4a | Server write path, next to today's read path. Manifest v3 with `index` in every swap; consolidation writes a v6 segment and one L0 index file before the swap, old versions from the row LRU or range lookups; row compaction, `compactWorkspaceR2`, CRDT compaction and migrations keep ids; index compaction over tiered sorted runs with the engine's policy (section 6.3: run summaries in `manifest.json`, run files of compaction outputs in an immutable levels object, delete entries dropped by the delete rule, reclaim of runs over 30% superseded), resumable merges over range reads, on the row compaction trigger; reindex on a schema fingerprint change; sweeper covers `index/`. `IndexExecution`, `IndexMergeJob`, `IndexRunBuilder` and the footer cache exported through WASM with typed bindings (`search-index.ts`); a test-only host loop. Queries are unchanged | Rust: merge job equals the synchronous merge (also for the kept delete entries), a random server model (consolidate, compact index with consolidations landing before the swap, compact rows with pruning, reindex) runs `check_index` after every step and checks every job's kept delete entries against its inputs; `check_index` and the engine suites' checker verify the run structure, the `dead` counters and the delete rule; a term lookup reads one file per run. TypeScript: a randomized checker over `WorkspaceSequencer` (commits, consolidations, compactions, schema change, migration, restarts, takeover fencing an owner between upload and swap, a crash between upload and swap, sweeps) and the partitioned sequencer runs `checkIndexInvariants` through WASM after every step; the host loop equals brute force and today's `/sync/query` match sets, never reads a whole object, and reads under 5% of the store for a selective query; write cost per consolidation and compaction before and after (section 14, item 19) |
| 4b | Switch and delete. Edge reader and partial loads through the host loop over range reads; every engine reads through the new executor. Remove posting blocks from segments, the blob path, the old executor paths of section 11, and the JSON segment codec on the server. **Step 1:** every engine query on the index executor with tail postings (section 9.4), counts from posting arithmetic, ordered walks over `__ord:` lists with the ported `OrderFirst` cost rule, exact BM25 statistics in Rust and TypeScript, `explain` as `IndexExplain` everywhere; `planner.rs`, `snapshot.rs` (`SegmentSnapshot`) and the old `execute_*` deleted; the server's whole-blob `/sync/query|aggregate|explain` ran on the same executor over `MemSnapshot`. **Step 2:** the edge reader over range reads for `/sync/query|aggregate|explain`, single and partitioned, with the `readTail` RPC (`flushedDocId`, `flushedLens`), a publishing barrier for tail/manifest consistency, isolate-level footer and block caches and one restart on a missing object (section 9.7); `/sync/partial` as an `eq` query through the same reader, paged by cursor; `MemSnapshot` and `loadDeclarativeSegmentBlobs` deleted; segment v7 without posting blocks and the per-segment range helpers deleted; the server requires WASM (`JsonFallbackSegmentCodec` deleted). **Left:** fast flushed reads in the engine (item 22) and the per-file read bound (item 23); the hot engine's unused memtable postings (item 12) | Differential suite against brute force (large in-memory tails without flushes, hydration without flush, overlay shadowing, eviction, reopen, migrations; queries, counts, aggregates, index scans, range scans, sync-group scans, forced ordered walk against every candidate, the engine's cached path against an uncached run; an invariant after every step that every superseded flushed version is masked); `query-engine-e2e`, partitioned suites (pages, counts and aggregates against an oracle worker; `_score` order, match set and no duplicates per partitioned page; a cross-partition move leaves one live version); the edge reader against brute force over flushed and hot rows, never a whole object, a selective query under 10% of the (v7, 30% smaller) store; migrations answer `503 index-building` until the reindex; `bench:engine`; Phase 0 benchmark rerun |
| 5 | Block-max MAXSCORE, id-range skipping for AND, `match: "any"`, `prefix`, the ideographic and token-length rules of `word_v1`. Linear example searches through the engine | Pruned results equal exhaustive results on random corpora; Phase 0 benchmark rerun |
| 6 | Quint model of the publish invariant under crashes and takeovers; nightly soak | Model checked |

Invariants every suite asserts:

1. Rows and index in a manifest describe the same `flushedSeq`.
2. Every live row has exactly one live `docId`, and that id's postings equal the row's index entries.
3. For every posting key, ids in an older run are smaller than ids in a newer one, and a key is in at most one file per run.
4. A query over index plus tail returns the same matches as a brute-force scan of the merged rows.
5. `stats` equals a recount over the live flushed rows (until Phase 4b also: the index and segment postings name the same rows for every key; segment postings are gone).
6. Every memtable row whose flushed version is live has that version's document id in the tail masks (asserted after every step of the Phase 4b differential suite).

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

1. **Size of the delete set.** Answered by the delete rule of section 6.3 (Phase 4a): any merge, not only a merge of every file, drops the entries whose ids lie in no range of a run outside it. An entry therefore lives until the run that wrote it is merged together with the run that held the document, or until that run's range no longer covers the id (its rewrites trim superseded ids at the edges, and a run whose documents are all superseded disappears). What bounds the delete set now is the id span of the live runs, not the history: at most one entry per superseded id inside the range of a live run, one bit each in the 64-bit bitmap (10 million ids, 1.25 MB; old ids form long runs, so usually far less), and it never holds an id older than the oldest live run. The slow case is the deepest run: its superseded documents keep their entries in newer runs until the deepest tier fills or `force` runs. Reclaim (section 6.3) bounds the *postings* of superseded documents at 30% of every run of tier 1 or more (tier 0 waits for its merge, at most 7 consolidations), and a reclaim of the deepest run drops its own `__del` lists, which name ids of no run. What reclaim does not do is remove entries for its ids from newer runs, since it does not rewrite them; if that matters, a run could record the delete set it was rewritten against, so later merges of newer runs may drop entries for its range written before. A reindex and `force` still empty the set.
2. **Statistics and authorization.** Document frequency over a whole partition tells a caller whether rows they cannot see contain a term. Options: accept it, as turbopuffer does within a namespace, or quantize frequencies. Exact per-caller statistics would defeat pruning.
3. **Prefix expansion.** Which 64 terms when more match: the most frequent, or the first in order? A one-character prefix also scans a long token range. (*RFC 0004 Phase 3b* landed `prefix` without a cap and without scoring the prefix term: a one-character prefix unions every list of its range. Measured on 50,000 issues in the worker, a team's issues matching a three-character prefix, ordered by `sortOrder`, limit 100: 0.24 ms p50, 1.3 ms p95 flushed. The cap and the term's score are still open.)
4. **Sizes.** Frame (128), block (32 KB), L1 target and fan-in are starting points taken from turbopuffer and RFC 0002. Phase 0 and Phase 5 measurements decide them.
5. **Large partial loads.** A partial load now resolves ids through `__doc` before reading rows, adding block reads that grow with the result. Data-block reads should still dominate; to be measured.
6. **Bootstrap of client indexes.** A client rebuilds its index from the rows it receives. Should a client that may see a whole partition import the server's index files instead?
7. **Very long lists.** A list is never split across files and its posting count precedes its postings, so a merge buffers one list's encoded frames (1 to 2 MB per million postings) and a list larger than 16 MB makes an oversized file. Acceptable up to tens of millions of postings per key; beyond that the count would have to move to the footer so lists can be cut.
8. **Frame fill after many merges.** Frames are copied without decoding, so partial frames from small L0 files survive unless they fit next to pending postings. Long-term fill, and so bytes per posting and bound tightness at L1+, is unmeasured.
9. **Ordered and document tables are the expensive lists.** A unique-valued `__ord:` index costs about 11 bytes per posting and `__doc` about 37 bytes per document with UUID ids (section 6.2). Both are candidates for a denser encoding (front-coded keys with one implicit posting, fixed-width ids) once Phase 2 shows how they are read.
10. **Write amplification of indexed edits.** An update is a delete plus an add, so changing one indexed field re-emits every posting of the row. Measured with `cargo run --release -p syncbase-core --example index_write_cost` (20k issues of about 77 tokens): 922 index bytes written per loaded row including merges (290 bytes stay live, against 1,286 segment bytes per row), 776 bytes per status-only edit, 0 for an edit to an unindexed field. Lucene pays the same. If hot fields on rows with long text make this matter, the option is a separate id space per field group, so a `status` flip does not re-emit `description`.
11. **Bundle size.** The engine now reaches the index writer and merge, which grew the WASM bundle from 1,010,137 to 1,166,959 bytes (+15.5%), before the executor of Phase 3. Phase 4 removes segment postings and the old executor paths; measure the net then. Phase 4a exports the executor, merge job, run builder and consolidation to WASM, which makes the executor reachable: 1,175,153 to 1,596,053 bytes (+35.8%). 4b removes the old executor paths. The tiered runs of section 6.3 (one policy for engine and server, run summaries and the exports that lay out and rebase runs) take it to 1,637,730 bytes (+41,677, +2.6%). Phase 4b step 1 (engine reads on the executor, planner and old executor deleted, posting blocks still written) takes the bundle from 2,434,182 to 2,403,732 bytes (-30,450, -1.3%); the numbers in between come from engine work outside this RFC (binary rows, block cache). Phase 4b step 2 (the partitioned execution added; `MemSnapshot`, the whole-blob exports, segment posting blocks and their range helpers deleted) takes it to 2,383,554 bytes (-20,178, -0.8%). Phase 4b step 3 (the read caches of section 14 item 22, the version lookup and matched rows of partitioned merges, footer locations, rows-only layers; segment decoders older than v7 deleted) takes it to 2,449,158 bytes (+65,604, +2.8%); gzip -9 859,464 to 885,623 bytes (+3.0%), brotli -q 11 609,279 to 627,296 bytes (+3.0%).
12. **Cost on the server's hot engine until Phase 4.** `WorkspaceSequencer` runs this engine in WASM and does not read its index. A 30k-row load went from a median of 63.0 s to 66.6 s (three runs each, about 7 s of run-to-run spread on a shared host), with index maintenance at about 1.6% of load CPU in a profile. Accepted as temporary. *Phase 4b:* the hot engine keeps no index runs any more: the sequencer never flushes it, and hydration and memtable eviction write no segment and no index file since the engine speed work (section 8.4). What it still maintains is the memtable's in-memory postings (`ModelPostings`: index keys, the full-text forward map and statistics of every loaded row), updated on every applied batch, hydration and eviction and read by nothing on the server (the sequencer only uses point reads and `scanModel`; the edge reader's tail is built from raw rows). *Answered in Phase 4b step 3:* measured by a build whose layers keep no postings, they were 24% of the 30k write-cost load (8.6 s to 6.5 s, two runs each) and 44% of the WASM memory at its end (212 MB to 117 MB; `wasmMemoryBytes`, now in the write-cost output). The engine gained rows-only layers (`SyncbaseEngine::set_rows_only`, `WasmLocalEngine.setRowsOnly`): the memtable keeps rows without postings, point reads and key scans work, queries fail with a clear error, and turning postings back on rebuilds them from the rows. `WorkspaceSequencer` sets it on its engine (section 9.7). Measured with it: load 6.5 s, WASM memory 117 MB.
13. **Short lists cost whole blocks.** Every short list a query reads (`__del`, one `__sg` list per caller group, a rare term) costs one block of up to 32 KB in each index file that holds it. At 100k rows with 17 size-tiered files, the warm rare-term query reads 574 KB of blocks for one match; after a full merge into one file it reads 169 KB. Smaller blocks where short lists cluster, or fewer runs per key, are the levers; tiered runs (section 6.3) trade more runs per key than a leveled tree for far less rewriting (item 19). Phase 5 measures.
14. **Authorization reads a posting per authorized row.** A caller in every sync group reads the `__sg` list of each group, one posting per row of the model and query (about 1.7 bytes each plus block overhead, so about 2 MB at 1M rows), because the lists are fetched in the same round as the filter's postings. Reading only the `__sg` blocks overlapping the candidate ids would cost a round; a per-file list of the groups it holds would let a caller that holds all of them skip authorization lists.
15. **`_id` order resolves every match.** The default order (`_id`) needs the row id of every match before the page can be cut, so `teamId = x, limit: 50` at 100k resolves 7,494 ids through `__doc`, most of its blocks. A denser `__doc` (item 9) or a list in row-id order would bound this by the page.
16. **Segment footers dominate cold row fetches.** A row fetch needs the footer of every segment that may hold the key. Before v7 that footer carried the posting-block directory and the key Bloom filter: 1.73 MB for the single 134 MB segment the engine's `compact_all` writes at 100k rows, more than all other bytes of a cold query together. Segment v7 (Phase 4b) removes the directory. Measured on `bench:search` rows built by the old and the new bundle (same rows, default block size): a 200-row consolidation segment 274 KB to 105 KB with its footer 6.5 KB to 2.1 KB, 2,500 rows 2.98 MB to 1.24 MB (footer 61 KB to 21 KB), 50,000 rows 54.2 MB to 24.6 MB (footer 825 KB to 414 KB). What is left in a large footer is the key Bloom filter and two keys per data block, so the engine's compaction should still cut segments by size, as the server's does. Since Phase 4b step 3 a query opens only the segments whose key range holds a fetched row (section 9.2), so what a cold query pays in segment footers grows with its page, not with the workspace.
17. **Sorting by a row field.** Built in Phase 4b for the primary sort field when it is `indexed`, sorted nulls last, with a limit and no total: an ordered walk merges the field's `__ord:` lists across files with the tail's ranges, lazily, and stops once `offset + limit + 1` sure documents lie past the cursor (rows that need a check are checked as they come; the null group follows when the walk runs out). The old planner's cost rule decides between the walk and every candidate (`c <= 2k` or `c * c < k * m` keeps the candidates). At 50k in-memory rows the sorted top 50 of 2,500 went from 13.1 ms to 1.3 ms in WASM, and counts became posting arithmetic (2.6 ms to 7.7 us). Other sorts still fetch every candidate.

18. **Today's executor is not a perfect oracle.** The Phase 3 suite compares against a brute-force scan as well, because today's executor misses rows that match by its own predicate in three cases the index executor gets right: a compound-index key whose fields come from different segment versions (no segment's postings hold it), memtable postings of the old schema after a migration that makes a field full text, and limited sorts whose sort value comes from an older segment version (`sort: done desc, limit: 1`). About 30 of 45,000 random queries hit one. Phase 4b deleted that path; the three cases are kept as plain regressions (`rows_the_old_executor_missed`). Two Phase 2 write-path bugs were found on the way and are fixed (section 8.4): WAL replay after a hydration at the same seq as a WAL event lost the hydrated value of the memtable row, so the next flush indexed the replayed one, and after reopen a hydration or flush could reuse the id of an existing segment and overwrite it, which lost rows as well as their index state. Phase 4a found two more, pinned in tests: today's `/sync/query` full-text path merges only the segments whose postings match, so a row deleted (or changed) in a newer segment comes back with its old version (`search-index-host.test.ts`, `test.failing` until `/sync/partial` reads the index in 4b step 2; the pinned call is the edge reader's `readQuery`); and a takeover that recovers WAL batches consolidates them while waking, then awaited auto-compaction, which waited for the wake to finish (a deadlock in inline flush mode once `l0` reached the fan-in; now auto-compaction starts only after the wake). Phase 4b found one in its own tail bookkeeping, fixed and pinned: a migration renumbers flushed documents, and refreshing the flushed bases one row at a time removed a row's old id from the masks after another row had just taken it as its new id, so that row's superseded flushed version matched next to its memtable version (`migration_renumbering_keeps_superseded_rows_masked`; the differential suite now asserts invariant 6 after every step). A Phase 1 merge bug is fixed and pinned too: after a list whose postings were all deleted, a merge with a small target size cut an index file without postings (`merge_never_cuts_an_empty_file`). Phase 4b step 3's endpoint tests (section 9.7) found three in the edge reader, fixed and pinned in `edge-read-concurrency.test.ts`: a partitioned merge compared only versions that both matched, so a row's stale version in one partition answered when its newer version in another did not match (wrong hits, counts, totals and aggregates while a row moves; `regression: a superseded version in one partition never answers for its row`); a manifest and tail that did not settle within 8 reloads answered 500 instead of a retryable 503; and a second object deletion during the one restart after `IndexObjectMissingError` answered 500 (now up to 3 restarts, then a retryable 503).
19. **Server write cost (Phase 4a).** `bun benchmarks/search/src/write-cost.ts 30000` (the `load.ts` workload, default thresholds, a shared host). With the first, leveled index tree: load 62.6 s before the index existed and 78.5 s after (one run each); per consolidation 596 KB in 2 objects before, 691 KB in 3 after (the consolidation's index file averages 95 KB); manifest swaps 2.7 KB to 4.2 KB; compaction steps doubled (18 row + 18 index), and index compaction wrote 95 MB against 14 MB of consolidation index files, more than row compaction (66 MB), because every consolidation's file spans the whole posting keyspace and every L0-to-L1 step rewrote all of L1. With tiered runs (section 6.3), median of three runs each, same commit otherwise: index compaction writes 20.9 MB against the same 14.2 MB (1.47 times, was 6.70), total bytes written 265 MB to 191 MB, compaction steps 36 to 38 (18 row, 20 index), the index ends as 10 runs of 11.1 MB, manifest swaps 4.2 KB to 5.3 KB (run summaries), consolidation wall time unchanged (p50 36 ms, p95 1.43 s, mean 440 ms), load 80.4 s to 77.4 s (runs 79.9 / 80.6 / 80.4 s and 78.5 / 77.1 / 77.4 s). The ratio stays near `log_8(index / consolidation size)` merges per posting: about 1.5 here, about 4 at 1M rows. The load time is not index work: in a CPU profile of the 30k load (75 s), the hot `WasmLocalEngine` evicting cold rows (`evict_keys`, rebuilding its in-memory segments with their posting blocks) takes 76.5% of the CPU, the hot engine's own index (item 12) 3.1%, consolidation's index build (`indexConsolidate`) 6.2% and index merges 2.9%. The Phase 0 benchmark saw the same (`evictColdRows` at 83% of the CPU of its loads past 20k rows); dropping the hot engine's index in 4b saves about 2 s of the 30k load, and the eviction path is the lever for load time.
20. **Server reindex keeps ids** (section 8.3) instead of renumbering, so concurrent consolidations stay valid; the id space only shrinks by deletes. Is a renumbering rewrite ever needed (ids are exact below 2^53 in JSON)?
21. **Hosts without WASM.** Answered in Phase 4b: the server requires WASM. `JsonFallbackSegmentCodec` is deleted, a `WorkspaceSequencer` without `wasm` loads the default module on first use (Bun and Node) and fails where it cannot (Workers pass the module), and a `segmentCodec` must be the WASM codec. Tests, examples, the CLI, the Node cluster and the benchmarks run on WASM; the parity suite keeps `MemoryLocalEngine` as the client engine it compares against.
22. **Flushed reads through `__doc` (Phase 4b). Answered in step 3: the targets are met.** Targets after a flush at 50k rows: full text top 20 under 1 ms, unsorted and sorted top 50 of 2,500 under 3 ms, `scanIndex` of 2,500 under 5 ms, count under 0.5 ms, nothing in memory slower than step 2, `flushL0` and flushed `evictRows` no slower. `bun run bench:engine --label phase4b-step3 --runs 3` (50k rows of 1 KB, WASM after hydrate, median p50; `benchmarks/engine/results/phase4b-step3.md` against `phase4b-step2.md`):

    | Flushed rows | Step 2 | Step 3 |
    | --- | --- | --- |
    | count, 2,500 | 2.6 ms | 45.5 us |
    | list top 50, unsorted | 4.2 ms | 399 us |
    | list top 50, sorted by priority | 8.2 ms | 471 us |
    | full text top 20 | 3.1 ms | 362 us |
    | `scanIndex`, 2,500 rows (1.4 ms inside WASM) | 10.6 ms | 3.9 ms |
    | `flushL0` | 463 ms | 465 ms |
    | `evictRows` 5,000 | 230 ms | 234 ms |

    In memory: count 6.8 us (unchanged), unsorted 1.9 ms to 255 us, sorted 1.3 ms to 302 us, full text 468 to 250 us, `scanIndex` 5.5 to 4.1 ms; with batch loading count 6.4 to 7.4 us (1 us, within run-to-run spread), everything else flat or faster. What it took (native profile, `engine_profile` with `SCAN_LOOP`): the flushed count's 2.6 ms was overlay masking, not `__doc`: the benchmark's 2,000 optimistic patches over flushed rows cost a point read per overlay row on every query; `ReadCaches` now keeps each overlay row's flushed version per flushed state (segments and index files of the manifest, immutable) and the masks per (model, layer versions) for the last 8 views (`MemLayer::version` changes on every write), asserted equal to a fresh computation after every step of the differential suite. Then: resolved row ids cached per index file and model (`DOC_ROW_CACHE_ENTRIES`, 2^17), `__doc` frames read by `doc_table_rows`, which borrows the row ids and validates only the asked-for ones; decoded posting lists cached per file and list (8 MB LRU), so the 50k-posting `__ord:priority` list is not decoded per query; fetched rows borrowed from the block cache instead of cloned; an ordered walk that ranks by group and fetches rows only for the page; a hasher for `u64` document maps; and `scanIndex` encodes its rows frame straight from where the rows are held. `flushL0` (about 390 ms native) is the consolidation's index build (index keys and tokens of every row, `DocEntries::of`, about 24%; sorting postings and building lists, about 30%) and the segment's LZ4 compression (15%), the rest allocation. Flushed `evictRows` of 5,000 (about 186 ms native) is rebuilding the rows that stay (string copies, 49%), LZ4 compression of the rewritten blocks (27%), rebasing the 2,000 optimistic patches (19%) and decoding flushed blocks (13%). Neither changed in step 3. A pinned bug of the cache: row ids were first keyed by index file only, but ids are per model, so a file holding documents of two models answered one model's id with the other's row (`regression_resolved_row_ids_are_cached_per_model`; the engine state-machine test found it).
23. **Requests for empty results, and per-file read overhead.** *Answered in Phase 4b step 3.* The manifest records every footer's location (section 7), so no trailer is read; segments are opened only for the rows a query fetches (section 9.2: at most one per level plus the L0 segments holding each fetched key), so a query that matches nothing reads no segment at all; footers are kept per isolate. The bound: cold at most 5 rounds (6 with an ordered walk), warm at most 3, per query whatever the number of partitions, plus at most 2 for the version lookup of a multi-partition merge (section 9.7); objects are the index files holding the model plus `fetched rows x (levels + L0 segments)` segments. At 1M rows that took cold objects from 653 to 38 (section 9.2). What still grows with the files is index reads: one footer per index file holding the model and one posting block per run per list (item 13); index files are not pruned by key range or `docRanges` beyond the model's range, because every run's file spans the model's whole keyspace (a consolidation's file holds every list it touched), so a key range prunes nothing in practice and `docRanges` help only `__doc` lookups, which already read one block per run.
24. **Remote and local scores differ.** With exact statistics per view (section 9.5), `/sync/query` scores with the workspace's statistics and a client with its own rows, so `_score` values differ between `remotePage` and `page` (orders usually agree). Options: accept it (a cursor keeps a walk consistent), or send the server's `scoreStats` with bootstrap so clients score with them.
25. **Scores across partitions (Phase 4b).** The edge reader scores each partition with its own statistics and merges by score (section 9.7), so a document's score depends on which partition holds it, and `_score` orders across partitions are only as comparable as the partitions' statistics. Summing statistics first (the plan of section 9.5) costs a round over every partition's `__sg`/term lists before scoring; an alternative is to keep per-field token counts and `N` per partition in its manifest and read only `df` in round 3. Until then partitioned `_score` pages are consistent page to page (the cursor carries each partition's statistics) but not equal to a single-partition answer.
26. **Queries during a reindex (Phase 4b).** A schema change answers `503 index-building` for queries of a changed model until the owner's reindex finished (section 9.7), where the whole-blob path migrated segments on read. A large workspace's reindex is a full rewrite of its index, so the window can be long; partial loads have the same window. The other models keep answering, each by its own fingerprint. Options for the changed one: keep its old index readable for queries of unchanged fields and for servers of the version before, or fall back to the tail plus a whole-segment read for small workspaces.
