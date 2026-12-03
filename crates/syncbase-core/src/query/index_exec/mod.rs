//! The query executor (RFC 0003 section 9): every query of every engine.
//!
//! [`IndexExecution`] answers a [`QuerySpec`] (hits, a count or a grouped
//! aggregate) or a raw list scan ([`ScanSpec`]) from the engine
//! [`Manifest`]: `SBIDX001` index files for postings, `SBSEG001` row
//! segments for rows, and a [`Tail`] of in-memory rows the index does not
//! hold yet (memtable, overlays, the server's hot WAL). It performs no I/O:
//! [`IndexExecution::step`] returns [`Step::Need`] with byte ranges
//! ([`BlockRequest`]), the host fetches all of them (one round trip) and
//! calls `step` again with the bytes, until [`Step::Done`].
//! [`IndexExecution::run`] is that loop over [`ObjectStore::get_range`].
//!
//! Rounds of a cold query (a warm [`FooterCache`] skips 1, 2 and 6):
//!
//! 1. trailers of the index files that can hold the model's keys, and of the
//!    row segments that can hold its rows (32 bytes each)
//! 2. index footers
//! 3. posting blocks of the filter's lists, the `__del` lists, the caller's
//!    `__sg` lists, and the data blocks of `_id` lookups
//! 4. only for an ordered walk (below): the `__ord:` list of the sort field
//! 5. `__doc` blocks of the documents whose row ids decide the page
//! 6. footers of the row segments holding those rows
//! 7. data blocks of those rows
//!
//! # Tail
//!
//! Rows in memory are documents too. A [`MemLayer`] keeps postings of its
//! rows over slot numbers in the keyspace of index files; a query maps slot
//! `s` of layer `l` to the document id `(TAIL_HI | l) << 32 | s`, above
//! every id of an index file (those stay below 2^53). Filters, deletes,
//! authorization, scores and ordered walks then work on one id space:
//!
//! - a tail row supersedes its flushed version: the document id of that
//!   version (`TailRow::flushed_doc_id`, the engine's masks) joins the
//!   delete set of the query, so it can never match through its postings;
//! - a row in an upper layer hides the same key's row in lower layers;
//! - tail postings are exact for the row's current state, and a tail
//!   candidate that needs a row check is checked against its in-memory row
//!   at once, so only flushed documents ever need a fetch;
//! - statistics are exact: the manifest's, minus the flushed versions the
//!   tail supersedes, plus the visible tail rows; document frequency adds
//!   the tail's lists to the index's list counts.
//!
//! Matching follows the predicate [`crate::query::eval_filter_in`] exactly
//! (see [`lower`]); scoring is defined in [`score`].

pub mod lower;
pub mod partitioned;
pub mod score;
pub mod view_exec;

#[cfg(test)]
mod tests;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::block_cache::BlockCache;
use crate::error::{Error, Result};
use crate::index::{
    index_object_key, DocSet64, IndexBlock, IndexFileMeta, IndexFooter, IndexReader, ListCursor,
    Payload, DELETE_INDEX, DOC_INDEX, INDEX_TRAILER_LEN, SYNC_GROUP_INDEX,
};
use crate::layer::MemLayer;
use crate::manifest::{FieldStats, Manifest, SegmentMeta};
use crate::protocol::SyncFilter;
use crate::query::ast::{NullsOrder, QueryCursor, QueryLimits, QuerySpec, SortDirection};
use crate::query::canonical::encode_ordered_index_key;
use crate::query::exec::{
    allows_sync_filter, compare_sort_tuples, eval_filter_in, extract_sort_values, fold_aggregate,
    materialize_hit, query_binding_hash, AggregateResult, QueryResult, ScoredRow,
};
use crate::schema::{full_text_index_name, ordered_index_name, ModelSchema, SchemaDescriptor};
use crate::segment::{
    DocRow, PostingKey, PostingRange, SegmentFooter, SegmentReader, SegmentTrailer, TRAILER_LEN,
};
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState, Value};

use lower::{ordered_key_is_lossy, Leaf, Lowered, Node, OrdBound};
pub use score::ScoreStats;
use score::quantized_len;

/// High 32 bits of tail document ids (`TAIL_HI | layer`).
pub const TAIL_HI: u32 = 0x8000_0000;

fn tail_doc(layer: usize, slot: u32) -> u64 {
    (u64::from(TAIL_HI | layer as u32) << 32) | u64::from(slot)
}

fn is_tail(doc: u64) -> bool {
    doc >> 63 == 1
}

/// One byte range of one object. Nothing else: the host needs no knowledge
/// of what it holds.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BlockRequest {
    pub key: String,
    pub offset: u64,
    pub len: u64,
}

pub enum Step<T> {
    /// Fetch every range (in any order, in parallel) and call `step` again.
    Need(Vec<BlockRequest>),
    Done(T),
}

/// A row the index does not hold: its full current state (tombstones
/// included), the document id of its flushed version, if it has one, and
/// that version's full-text field lengths (field name to tokens; fields
/// without tokens omitted), which keep statistics exact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TailRow {
    pub key: RowKey,
    pub row: RowState,
    pub flushed_doc_id: Option<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub flushed_lens: BTreeMap<String, u32>,
}

/// Decoded footers of immutable objects, keyed by object key. Never stale:
/// index files and segments are immutable. Hosts keep one per storage root.
#[derive(Debug, Clone, Default)]
pub struct FooterCache {
    pub index: BTreeMap<String, Arc<IndexFooter>>,
    pub segments: BTreeMap<String, Arc<SegmentFooter>>,
    pub index_trailers: BTreeMap<String, crate::index::IndexTrailer>,
    pub segment_trailers: BTreeMap<String, SegmentTrailer>,
}

impl FooterCache {
    /// Add every entry of `other`.
    pub fn absorb(&mut self, other: &FooterCache) {
        for (k, v) in &other.index {
            self.index.entry(k.clone()).or_insert_with(|| v.clone());
        }
        for (k, v) in &other.segments {
            self.segments.entry(k.clone()).or_insert_with(|| v.clone());
        }
        for (k, v) in &other.index_trailers {
            self.index_trailers.entry(k.clone()).or_insert(*v);
        }
        for (k, v) in &other.segment_trailers {
            self.segment_trailers.entry(k.clone()).or_insert(*v);
        }
    }

    /// Keep only entries of objects `live` names.
    pub fn retain(&mut self, live: &BTreeSet<String>) {
        self.index.retain(|k, _| live.contains(k));
        self.segments.retain(|k, _| live.contains(k));
        self.index_trailers.retain(|k, _| live.contains(k));
        self.segment_trailers.retain(|k, _| live.contains(k));
    }

    pub fn len(&self) -> usize {
        self.index.len() + self.segments.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Caches an engine shares across its queries: footers, decoded index
/// blocks and decoded data blocks (the engine's [`BlockCache`]). Every entry
/// is of an immutable object.
#[derive(Debug)]
pub struct ReadCaches {
    footers: Mutex<FooterCache>,
    index_blocks: Mutex<IndexBlockCache>,
    data: Arc<BlockCache>,
}

/// Decoded index blocks, least recently used out first.
#[derive(Debug, Default)]
struct IndexBlockCache {
    entries: HashMap<(String, u64), (Arc<IndexBlock>, usize, u64)>,
    order: BTreeMap<u64, (String, u64)>,
    tick: u64,
    bytes: usize,
}

/// Budget of decoded index blocks per engine, in stored block bytes.
pub const INDEX_BLOCK_CACHE_BYTES: usize = 16 << 20;

impl ReadCaches {
    pub fn new(data: Arc<BlockCache>) -> Self {
        Self {
            footers: Mutex::new(FooterCache::default()),
            index_blocks: Mutex::new(IndexBlockCache::default()),
            data,
        }
    }

    pub fn data(&self) -> &Arc<BlockCache> {
        &self.data
    }

    fn footers(&self) -> FooterCache {
        self.footers.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn keep_footers(&self, from: &FooterCache, manifest: &Manifest) {
        let mut f = self.footers.lock().unwrap_or_else(|e| e.into_inner());
        f.absorb(from);
        let live = manifest.segments.len() + manifest.index.files().count();
        if f.len() > 2 * live + 16 {
            let names: BTreeSet<String> = manifest
                .segments
                .iter()
                .map(|s| s.id.clone())
                .chain(manifest.index.files().map(|m| index_object_key(&m.id)))
                .collect();
            f.retain(&names);
        }
    }

    fn index_block(&self, key: &str, offset: u64) -> Option<Arc<IndexBlock>> {
        let mut c = self.index_blocks.lock().unwrap_or_else(|e| e.into_inner());
        c.tick += 1;
        let tick = c.tick;
        let k = (key.to_string(), offset);
        let (blk, old) = {
            let e = c.entries.get_mut(&k)?;
            let old = e.2;
            e.2 = tick;
            (e.0.clone(), old)
        };
        c.order.remove(&old);
        c.order.insert(tick, k);
        Some(blk)
    }

    fn keep_index_block(&self, key: &str, offset: u64, blk: Arc<IndexBlock>, size: usize) {
        let mut c = self.index_blocks.lock().unwrap_or_else(|e| e.into_inner());
        if size > INDEX_BLOCK_CACHE_BYTES {
            return;
        }
        c.tick += 1;
        let tick = c.tick;
        let k = (key.to_string(), offset);
        if let Some((_, s, t)) = c.entries.insert(k.clone(), (blk, size, tick)) {
            c.bytes -= s;
            c.order.remove(&t);
        }
        c.order.insert(tick, k);
        c.bytes += size;
        while c.bytes > INDEX_BLOCK_CACHE_BYTES {
            let Some((_, old)) = c.order.pop_first() else {
                break;
            };
            if let Some((_, s, _)) = c.entries.remove(&old) {
                c.bytes -= s;
            }
        }
    }
}

/// I/O requested by an execution.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IoStats {
    /// `Step::Need` results.
    pub rounds: u32,
    pub requests: u64,
    pub bytes: u64,
    /// Distinct objects touched.
    pub objects: u64,
    pub index_trailers: u64,
    pub index_footers: u64,
    pub index_footer_bytes: u64,
    pub index_blocks: u64,
    pub index_block_bytes: u64,
    pub segment_trailers: u64,
    pub segment_footers: u64,
    pub segment_footer_bytes: u64,
    pub data_blocks: u64,
    pub data_block_bytes: u64,
    /// Footers found in the [`FooterCache`].
    pub footer_cache_hits: u64,
    /// Blocks found in the engine's block caches (no request).
    #[serde(default)]
    pub block_cache_hits: u64,
}

/// What the executor did with documents and rows.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecCounts {
    /// Documents the index (or a tail list) proved to match (after delete
    /// set and authorization), tail rows included.
    pub sure_docs: u64,
    /// Flushed documents that needed a row check.
    pub maybe_docs: u64,
    /// Documents whose row id was looked up in `__doc`.
    pub docs_resolved: u64,
    /// Rows fetched from segments (documents plus `_id` lookups).
    pub rows_fetched: u64,
    /// In-memory rows of the queried model visible to the query.
    pub tail_rows: u64,
    pub rows_matched: u64,
    pub rows_returned: u64,
}

/// Plan and actual cost of an execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexExplain {
    pub model: String,
    /// The lowered filter: exact lists, superset lists, ranges, residuals.
    pub filter: String,
    /// Predicates the index cannot answer; their candidates are row-checked.
    pub residuals: Vec<String>,
    pub needs_universe: bool,
    /// `field:token` of every scoring term, in scoring order.
    pub score_terms: Vec<String>,
    pub selection: String,
    pub done: bool,
    pub io: IoStats,
    pub counts: ExecCounts,
}

impl IndexExplain {
    pub fn format_text(&self) -> String {
        let io = &self.io;
        let c = &self.counts;
        [
            format!("explain {} ({})", self.model, if self.done { "analyzed" } else { "dry" }),
            format!("  filter:     {}", self.filter),
            format!("  residuals:  {}", if self.residuals.is_empty() { "none".to_string() } else { self.residuals.join("; ") }),
            format!("  universe:   {}", self.needs_universe),
            format!("  scoring:    {}", if self.score_terms.is_empty() { "none".to_string() } else { self.score_terms.join(" ") }),
            format!("  selection:  {}", self.selection),
            format!(
                "  io:         rounds={} requests={} objects={} bytes={} index[trailers={} footers={}/{}B blocks={}/{}B] segments[trailers={} footers={}/{}B data={}/{}B] cache_hits={} block_cache_hits={}",
                io.rounds, io.requests, io.objects, io.bytes, io.index_trailers, io.index_footers,
                io.index_footer_bytes, io.index_blocks, io.index_block_bytes, io.segment_trailers,
                io.segment_footers, io.segment_footer_bytes, io.data_blocks, io.data_block_bytes,
                io.footer_cache_hits, io.block_cache_hits
            ),
            format!(
                "  docs:       sure={} maybe={} resolved={} rows_fetched={} tail={} matched={} returned={}",
                c.sure_docs, c.maybe_docs, c.docs_resolved, c.rows_fetched, c.tail_rows, c.rows_matched, c.rows_returned
            ),
        ]
        .join("\n")
    }
}

/// A matched document while the page is selected: sort values, id, row
/// (when fetched) and score.
type PageEntry<'r> = (Vec<Value>, String, Option<&'r RowState>, Option<f64>);

#[derive(Debug, Clone, PartialEq)]
pub enum IndexOutput {
    Query(QueryResult),
    Aggregate(AggregateResult),
    Count(u64),
    Rows(Vec<(RowKey, RowState)>),
}

impl IndexOutput {
    pub fn into_query(self) -> Result<QueryResult> {
        match self {
            IndexOutput::Query(q) => Ok(q),
            _ => Err(Error::InvalidQuery("not a hit query".into())),
        }
    }

    pub fn into_aggregate(self) -> Result<AggregateResult> {
        match self {
            IndexOutput::Aggregate(a) => Ok(a),
            _ => Err(Error::InvalidQuery("not an aggregate query".into())),
        }
    }

    pub fn into_count(self) -> Result<u64> {
        match self {
            IndexOutput::Count(n) => Ok(n),
            _ => Err(Error::InvalidQuery("not a count".into())),
        }
    }

    pub fn into_rows(self) -> Result<Vec<(RowKey, RowState)>> {
        match self {
            IndexOutput::Rows(r) => Ok(r),
            _ => Err(Error::InvalidQuery("not a scan".into())),
        }
    }
}

/// A raw list scan: the live rows holding `index` keys in `[lo, hi]` (one
/// key when `lo == hi`, both inclusive), ordered by `(key, row id)`,
/// reversed when `descending`. A row with several keys in the range is
/// listed once, at the first of them in that order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScanSpec {
    pub model: String,
    pub index: String,
    /// Lower bound and whether it is inclusive; `None` is unbounded.
    pub lo: Option<(String, bool)>,
    pub hi: Option<(String, bool)>,
    pub limit: Option<usize>,
    pub descending: bool,
}

impl ScanSpec {
    pub fn key(model: &str, index: &str, key: &str) -> Self {
        Self {
            model: model.to_string(),
            index: index.to_string(),
            lo: Some((key.to_string(), true)),
            hi: Some((key.to_string(), true)),
            limit: None,
            descending: false,
        }
    }

    pub(crate) fn is_point(&self) -> bool {
        matches!((&self.lo, &self.hi), (Some((a, true)), Some((b, true))) if a == b)
    }

    fn bounds(&self) -> (Bound<&str>, Bound<&str>) {
        fn b(x: &Option<(String, bool)>) -> Bound<&str> {
            match x {
                None => Bound::Unbounded,
                Some((k, true)) => Bound::Included(k.as_str()),
                Some((k, false)) => Bound::Excluded(k.as_str()),
            }
        }
        (b(&self.lo), b(&self.hi))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReqKind {
    IndexTrailer,
    IndexFooter,
    IndexBlock,
    SegmentTrailer,
    SegmentFooter,
    DataBlock,
}

/// A list the executor reads from every index file that can hold it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum ListReq {
    Key(PostingKey),
    /// Every key of `(model, index)` with `lo <= key <= hi` (bounds inclusive;
    /// exclusivity is decided per key).
    Range {
        index: String,
        lo: Option<String>,
        hi: Option<String>,
    },
}

impl ListReq {
    fn range<'a>(
        model: &'a str,
        index: &'a str,
        lo: &'a Option<String>,
        hi: &'a Option<String>,
    ) -> PostingRange<'a> {
        PostingRange {
            model,
            index_name: index,
            min_key: lo.as_deref(),
            max_key: hi.as_deref(),
            inclusive_min: true,
            inclusive_max: true,
        }
    }

    fn whole(index: &str) -> Self {
        ListReq::Range {
            index: index.to_string(),
            lo: None,
            hi: None,
        }
    }
}

/// Postings of one key across every file.
#[derive(Debug, Default)]
struct KeyPostings {
    ids: DocSet64,
    /// `(doc, tf, len_code)` of full-text lists, ascending by doc.
    full_text: Vec<(u64, u32, u8)>,
}

#[derive(Debug, Default)]
struct Postings {
    keys: BTreeMap<PostingKey, KeyPostings>,
    /// Per range request: `(key, ids)` in key order.
    ranges: BTreeMap<ListReq, Vec<(String, DocSet64)>>,
}

impl Postings {
    fn ids(&self, key: &PostingKey) -> DocSet64 {
        self.keys
            .get(key)
            .map(|k| k.ids.clone())
            .unwrap_or_default()
    }

    fn range(&self, req: &ListReq) -> &[(String, DocSet64)] {
        self.ranges.get(req).map(Vec::as_slice).unwrap_or(&[])
    }
}

/// Result of filter evaluation.
struct Evaluated {
    /// Documents that match (delete set and authorization applied), flushed
    /// and tail.
    sure: DocSet64,
    /// Flushed documents that need a row check.
    maybe: DocSet64,
    /// Score per candidate (when the filter has text).
    scores: HashMap<u64, f64>,
    stats: ScoreStats,
}

/// How a query picks the documents that can reach its page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Selector {
    /// Leading `_score` sort fields known from postings.
    ScoreWindow,
    /// Walk the primary sort field's `__ord:` lists in sort order until
    /// `offset + limit + 1` surely matching documents are found.
    Ordered,
    /// Every candidate.
    All,
}

/// Candidates that may reach the page, and what must be fetched for them.
struct Selection {
    /// Candidates in the window.
    window: DocSet64,
    /// Flushed documents whose row ids are needed.
    ids: DocSet64,
    /// A scan's window per key, in walk order.
    order: Vec<DocSet64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Mode {
    Query,
    Count,
    Aggregate,
    Scan(ScanSpec),
    ScanCount(ScanSpec),
}

type FetchedRow = Option<(RowState, Option<u64>)>;

/// A layer of a [`Tail`], borrowed from an engine or owned by the query.
enum LayerRef<'t> {
    Borrowed(&'t MemLayer),
    Owned(Box<MemLayer>),
}

impl LayerRef<'_> {
    fn get(&self) -> &MemLayer {
        match self {
            LayerRef::Borrowed(l) => l,
            LayerRef::Owned(l) => l,
        }
    }
}

/// The in-memory rows of a query: layers bottom to top (a row in an upper
/// layer hides the same key below), the flushed documents they supersede,
/// and the statistics of those documents.
pub struct Tail<'t> {
    layers: Vec<LayerRef<'t>>,
    masked: DocSet64,
    masked_stats: BTreeMap<String, FieldStats>,
}

impl<'t> Tail<'t> {
    /// No in-memory rows.
    pub fn empty() -> Tail<'static> {
        Tail {
            layers: Vec::new(),
            masked: DocSet64::new(),
            masked_stats: BTreeMap::new(),
        }
    }

    /// Layers of an engine (memtable, then overlays bottom to top), with the
    /// document ids and field statistics of the flushed versions they
    /// supersede for the queried model.
    pub fn layers(
        layers: Vec<&'t MemLayer>,
        masked: DocSet64,
        masked_stats: BTreeMap<String, FieldStats>,
    ) -> Self {
        Self {
            layers: layers.into_iter().map(LayerRef::Borrowed).collect(),
            masked,
            masked_stats,
        }
    }

    /// Rows a host collected (the server's hot rows), indexed for the query.
    pub fn from_rows(schema: &SchemaDescriptor, model: &str, rows: Vec<TailRow>) -> Tail<'static> {
        let mut layer = MemLayer::new();
        let mut masked = DocSet64::new();
        let mut masked_stats: BTreeMap<String, FieldStats> = BTreeMap::new();
        for t in rows {
            if t.key.model != model {
                continue;
            }
            if let Some(id) = t.flushed_doc_id {
                masked.insert(id);
                for (field, len) in &t.flushed_lens {
                    let s = masked_stats.entry(field.clone()).or_default();
                    s.docs += 1;
                    s.tokens += u64::from(*len);
                }
            }
            layer.upsert(t.key, t.row, schema);
        }
        Tail {
            layers: vec![LayerRef::Owned(Box::new(layer))],
            masked,
            masked_stats,
        }
    }

    fn layer(&self, i: usize) -> &MemLayer {
        self.layers[i].get()
    }
}

/// A resumable, I/O-free execution of one query, count, aggregate or scan.
pub struct IndexExecution<'t> {
    mode: Mode,
    model: ModelSchema,
    spec: QuerySpec,
    sync_filter: Option<SyncFilter>,
    limits: QueryLimits,
    /// Index files that can hold keys of the model, oldest first.
    files: Vec<IndexFileMeta>,
    /// Row segments that can hold rows of the model, in read order (deepest
    /// level first, then by `max_seq`).
    segments: Vec<SegmentMeta>,
    model_stats: BTreeMap<String, FieldStats>,
    /// Upper bound of the model's indexed documents (planner fact).
    flushed_docs: u64,
    tail: Tail<'t>,
    /// Tail documents hidden by an upper layer.
    hidden: DocSet64,
    /// Visible tail rows' statistics per full-text field.
    tail_stats: BTreeMap<String, FieldStats>,
    lowered: Lowered,
    cache: FooterCache,
    shared: Option<&'t ReadCaches>,

    supplied: HashMap<BlockRequest, Vec<u8>>,
    outstanding: BTreeSet<BlockRequest>,
    missing: BTreeMap<BlockRequest, ReqKind>,
    blocks: HashMap<(String, u64), Arc<IndexBlock>>,
    /// Decoded data blocks by `(segment index, offset)`.
    data: HashMap<(usize, u64), Arc<Vec<DocRow>>>,
    objects_seen: BTreeSet<String>,
    cache_hits: BTreeSet<String>,
    io: IoStats,
    counts: ExecCounts,

    postings: Option<Postings>,
    evaluated: Option<Evaluated>,
    strategy: Option<Selector>,
    /// Tests force the ordered walk or every candidate.
    forced: Option<bool>,
    /// Flushed documents per key of the list an ordered walk or a scan
    /// walks, ascending by key.
    flushed_groups: Option<Vec<(String, DocSet64)>>,
    selection: Option<Selection>,
    doc_ids: BTreeMap<u64, String>,
    rows: BTreeMap<RowKey, FetchedRow>,
    finished: bool,
    failed: bool,
    /// Partition merges ([`partitioned`]) take the page before projection
    /// and an aggregate's matched rows before the fold.
    raw: bool,
    raw_page: Option<RawPage>,
}

/// A query page before projection, for merging across partitions.
pub(crate) struct RawPage {
    pub(crate) rows: Vec<ScoredRow>,
    pub(crate) matched: u64,
    pub(crate) has_next: bool,
    /// Statistics the page was scored with (`_score` sorts only).
    pub(crate) stats: Option<ScoreStats>,
}

impl<'t> IndexExecution<'t> {
    /// A hit query over `tail` plus the index of `manifest`.
    pub fn query(
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        spec: QuerySpec,
        sync_filter: Option<SyncFilter>,
        tail: Tail<'t>,
        limits: &QueryLimits,
        cache: &FooterCache,
    ) -> Result<Self> {
        spec.validate(limits)?;
        if spec.aggregate.is_some() {
            return Err(Error::InvalidQuery(
                "use execute_aggregate for queries with an aggregate specification".into(),
            ));
        }
        check_cursor(&spec)?;
        Self::new(Mode::Query, schema, manifest, spec, sync_filter, tail, limits, cache)
    }

    /// The number of rows matching `spec.filter` (sort, limit and cursor
    /// ignored).
    pub fn count(
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        spec: QuerySpec,
        sync_filter: Option<SyncFilter>,
        tail: Tail<'t>,
        limits: &QueryLimits,
        cache: &FooterCache,
    ) -> Result<Self> {
        spec.validate(limits)?;
        Self::new(Mode::Count, schema, manifest, spec, sync_filter, tail, limits, cache)
    }

    /// A grouped aggregate (`spec.aggregate` must be set).
    pub fn aggregate(
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        spec: QuerySpec,
        sync_filter: Option<SyncFilter>,
        tail: Tail<'t>,
        limits: &QueryLimits,
        cache: &FooterCache,
    ) -> Result<Self> {
        spec.validate(limits)?;
        if spec.aggregate.is_none() {
            return Err(Error::InvalidQuery(
                "aggregate specification is required".into(),
            ));
        }
        Self::new(Mode::Aggregate, schema, manifest, spec, sync_filter, tail, limits, cache)
    }

    /// The rows of a list scan ([`ScanSpec`]); `count_only` returns their
    /// number instead.
    pub fn scan(
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        scan: ScanSpec,
        count_only: bool,
        sync_filter: Option<SyncFilter>,
        tail: Tail<'t>,
        cache: &FooterCache,
    ) -> Result<Self> {
        let spec = QuerySpec::new(scan.model.clone());
        let mode = if count_only {
            Mode::ScanCount(scan)
        } else {
            Mode::Scan(scan)
        };
        Self::new(mode, schema, manifest, spec, sync_filter, tail, &QueryLimits::default(), cache)
    }

    /// Force the ordered walk (`true`) or every candidate when the query is
    /// eligible for both (tests).
    #[cfg(test)]
    pub(crate) fn force_ordered(mut self, ordered: bool) -> Self {
        self.forced = Some(ordered);
        self
    }

    /// Keep the page before projection (and an aggregate's matched rows)
    /// for a merge across partitions.
    pub(crate) fn raw(mut self) -> Self {
        self.raw = true;
        self
    }

    pub(crate) fn take_raw_page(&mut self) -> Option<RawPage> {
        self.raw_page.take()
    }

    /// Use the engine's caches for blocks (decoded index and data blocks
    /// are then served without a request) and footers.
    pub fn with_caches(mut self, caches: &'t ReadCaches) -> Self {
        self.cache.absorb(&caches.footers());
        self.shared = Some(caches);
        self
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        mode: Mode,
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        spec: QuerySpec,
        sync_filter: Option<SyncFilter>,
        tail: Tail<'t>,
        limits: &QueryLimits,
        cache: &FooterCache,
    ) -> Result<Self> {
        let model = schema
            .get_model(&spec.model)
            .ok_or_else(|| Error::UnknownModel(spec.model.clone()))?
            .clone();
        let name = spec.model.as_str();
        let files = manifest
            .index
            .files()
            .filter(|f| f.min_key.model.as_str() <= name && name <= f.max_key.model.as_str())
            .cloned()
            .collect();
        let mut segments: Vec<SegmentMeta> = manifest
            .segments
            .iter()
            .filter(|s| match (&s.min_key, &s.max_key) {
                (Some(lo), Some(hi)) => lo.model.as_str() <= name && name <= hi.model.as_str(),
                _ => true,
            })
            .cloned()
            .collect();
        segments.sort_by(|a, b| {
            b.level
                .cmp(&a.level)
                .then_with(|| a.max_seq.cmp(&b.max_seq))
        });
        let lowered = match &mode {
            Mode::Scan(s) | Mode::ScanCount(s) => lower::lower_scan(name, s),
            _ => lower::lower(name, &model, spec.filter.as_ref()),
        };
        let flushed_docs = manifest
            .index
            .runs
            .iter()
            .filter_map(|r| r.doc_ranges.get(name))
            .map(|[lo, hi]| hi.saturating_sub(*lo) + 1)
            .sum();

        // Rows hidden by an upper layer, and the statistics of visible rows.
        let mut hidden = DocSet64::new();
        let mut tail_stats: BTreeMap<String, FieldStats> = BTreeMap::new();
        for i in 0..tail.layers.len() {
            if let Some(m) = tail.layer(i).model(name) {
                for (f, s) in m.field_stats() {
                    let t = tail_stats.entry(f.clone()).or_default();
                    t.docs += s.docs;
                    t.tokens += s.tokens;
                }
            }
        }
        for j in 1..tail.layers.len() {
            for (key, _) in tail.layer(j).scan_model(name) {
                for i in 0..j {
                    let Some(m) = tail.layer(i).model(name) else {
                        continue;
                    };
                    let Some(slot) = m.slot(&key.id) else {
                        continue;
                    };
                    if hidden.insert(tail_doc(i, slot)) && m.live().contains(slot) {
                        for f in model.fields.iter().filter(|f| f.full_text) {
                            if let Some(doc) = m.text(&f.name, slot) {
                                let t = tail_stats.entry(f.name.clone()).or_default();
                                t.docs = t.docs.saturating_sub(1);
                                t.tokens = t.tokens.saturating_sub(u64::from(doc.len));
                            }
                        }
                    }
                }
            }
        }
        let mut exec = Self {
            mode,
            model_stats: manifest.index.stats.get(name).cloned().unwrap_or_default(),
            flushed_docs,
            model,
            spec,
            sync_filter,
            limits: limits.clone(),
            files,
            segments,
            counts: ExecCounts::default(),
            tail,
            hidden,
            tail_stats,
            lowered,
            cache: cache.clone(),
            shared: None,
            supplied: HashMap::new(),
            outstanding: BTreeSet::new(),
            missing: BTreeMap::new(),
            blocks: HashMap::new(),
            data: HashMap::new(),
            objects_seen: BTreeSet::new(),
            cache_hits: BTreeSet::new(),
            io: IoStats::default(),
            postings: None,
            evaluated: None,
            strategy: None,
            forced: None,
            flushed_groups: None,
            selection: None,
            doc_ids: BTreeMap::new(),
            rows: BTreeMap::new(),
            finished: false,
            failed: false,
            raw: false,
            raw_page: None,
        };
        exec.counts.tail_rows = exec.tail_universe().len();
        Ok(exec)
    }

    /// Supply the bytes of earlier requests and continue. The first call
    /// passes nothing. Every supplied range must be one the last `Need`
    /// asked for, with exactly its length.
    pub fn step(&mut self, supplied: Vec<(BlockRequest, Vec<u8>)>) -> Result<Step<IndexOutput>> {
        if self.failed {
            return Err(Error::Validation("index execution already failed".into()));
        }
        if self.finished {
            return Err(Error::Validation("index execution already finished".into()));
        }
        let res = self.step_inner(supplied);
        if res.is_err() {
            self.failed = true;
        }
        res
    }

    fn step_inner(&mut self, supplied: Vec<(BlockRequest, Vec<u8>)>) -> Result<Step<IndexOutput>> {
        for (req, bytes) in supplied {
            if !self.outstanding.remove(&req) {
                return Err(Error::Validation(format!(
                    "supplied range {}@{}+{} was not requested",
                    req.key, req.offset, req.len
                )));
            }
            if bytes.len() as u64 != req.len {
                return Err(Error::CorruptSegment(format!(
                    "range {}@{}+{} supplied with {} bytes",
                    req.key,
                    req.offset,
                    req.len,
                    bytes.len()
                )));
            }
            self.supplied.insert(req, bytes);
        }
        self.missing.clear();
        if let Some(out) = self.advance()? {
            self.finished = true;
            self.supplied.clear();
            return Ok(Step::Done(out));
        }
        if self.missing.is_empty() {
            return Err(Error::Validation("index execution made no progress".into()));
        }
        let missing = std::mem::take(&mut self.missing);
        self.io.rounds += 1;
        let mut out = Vec::with_capacity(missing.len());
        for (req, kind) in missing {
            self.io.requests += 1;
            self.io.bytes += req.len;
            match kind {
                ReqKind::IndexTrailer => self.io.index_trailers += 1,
                ReqKind::IndexFooter => {
                    self.io.index_footers += 1;
                    self.io.index_footer_bytes += req.len;
                }
                ReqKind::IndexBlock => {
                    self.io.index_blocks += 1;
                    self.io.index_block_bytes += req.len;
                }
                ReqKind::SegmentTrailer => self.io.segment_trailers += 1,
                ReqKind::SegmentFooter => {
                    self.io.segment_footers += 1;
                    self.io.segment_footer_bytes += req.len;
                }
                ReqKind::DataBlock => {
                    self.io.data_blocks += 1;
                    self.io.data_block_bytes += req.len;
                }
            }
            if self.objects_seen.insert(req.key.clone()) {
                self.io.objects += 1;
            }
            self.outstanding.insert(req.clone());
            out.push(req);
        }
        Ok(Step::Need(out))
    }

    /// Drive the execution to the end over `store`.
    pub fn run<O: ObjectStore + ?Sized>(&mut self, store: &O) -> Result<IndexOutput> {
        let mut supplied = Vec::new();
        loop {
            match self.step(std::mem::take(&mut supplied))? {
                Step::Done(out) => return Ok(out),
                Step::Need(reqs) => {
                    for r in reqs {
                        let len = usize::try_from(r.len)
                            .map_err(|_| Error::Storage("range too large".into()))?;
                        let bytes = store.get_range(&r.key, r.offset, len)?;
                        supplied.push((r, bytes));
                    }
                }
            }
        }
    }

    /// [`Self::run`], then keep the footers this execution decoded in the
    /// engine's caches.
    pub fn run_cached<O: ObjectStore + ?Sized>(
        &mut self,
        store: &O,
        manifest: &Manifest,
    ) -> Result<IndexOutput> {
        let out = self.run(store)?;
        if let Some(c) = self.shared {
            if self.io.index_footers + self.io.segment_footers + self.io.index_trailers > 0 {
                c.keep_footers(&self.cache, manifest);
            }
        }
        Ok(out)
    }

    pub fn io(&self) -> &IoStats {
        &self.io
    }

    pub fn counts(&self) -> &ExecCounts {
        &self.counts
    }

    /// The footer cache, with every footer this execution decoded.
    pub fn footer_cache(&self) -> &FooterCache {
        &self.cache
    }

    /// Plan, and actual cost so far.
    pub fn explain(&self) -> IndexExplain {
        IndexExplain {
            model: self.spec.model.clone(),
            filter: self.lowered.describe(),
            residuals: self.lowered.residuals(),
            needs_universe: self.lowered.needs_universe(),
            score_terms: self
                .lowered
                .score_terms
                .iter()
                .map(|(f, t)| format!("{f}:{t}"))
                .collect(),
            selection: self.describe_selection(),
            done: self.finished,
            io: self.io.clone(),
            counts: self.counts.clone(),
        }
    }

    fn describe_selection(&self) -> String {
        match &self.mode {
            Mode::Aggregate => return "Aggregate(rows of every match)".into(),
            Mode::Count => return "Count(sure documents; rows only for row checks)".into(),
            Mode::ScanCount(_) => return "Count(list)".into(),
            Mode::Scan(s) => {
                return format!(
                    "Scan({} {}, limit={:?}) -> ids, rows for the page",
                    s.index,
                    if s.descending { "desc" } else { "asc" },
                    s.limit
                )
            }
            Mode::Query => {}
        }
        let window = match self.spec.limit {
            Some(l) => format!("k={}", self.spec.offset.unwrap_or(0) + l + 1),
            None => "all".into(),
        };
        let rest = if self.rest_needs_rows() {
            "rows for window"
        } else {
            "ids for window, rows for page"
        };
        match self.strategy {
            Some(Selector::Ordered) => format!(
                "OrderedWalk({}, {window}) -> rows for window",
                ordered_index_name(&self.spec.sort[0].field)
            ),
            Some(Selector::ScoreWindow) => {
                format!("ScoreWindow(prefix={}, {window}) -> {rest}", self.score_prefix_len())
            }
            Some(Selector::All) => format!("Candidates({window}) -> {rest}"),
            None if self.score_prefix_len() > 0 => {
                format!("ScoreWindow(prefix={}, {window}) -> {rest}", self.score_prefix_len())
            }
            None if self.ordered_eligible() => {
                format!("OrderedWalk or Candidates by cost ({window})")
            }
            None => format!("Candidates({window}) -> {rest}"),
        }
    }

    // ---------------------------------------------------------------------
    // Tail
    // ---------------------------------------------------------------------

    /// Visible live tail documents of the model.
    fn tail_universe(&self) -> DocSet64 {
        let name = self.spec.model.as_str();
        let mut u = DocSet64::new();
        for i in 0..self.tail.layers.len() {
            if let Some(m) = self.tail.layer(i).model(name) {
                u = u.union(&DocSet64::from_part(TAIL_HI | i as u32, m.live().clone()));
            }
        }
        u.difference(&self.hidden)
    }

    /// Visible tail documents holding `(index, key)`.
    fn tail_list(&self, index: &str, key: &str) -> DocSet64 {
        let name = self.spec.model.as_str();
        let mut u = DocSet64::new();
        for i in 0..self.tail.layers.len() {
            if let Some(s) = self.tail.layer(i).model(name).and_then(|m| m.list(index, key)) {
                u = u.union(&DocSet64::from_part(TAIL_HI | i as u32, s.clone()));
            }
        }
        if self.hidden.is_empty() {
            u
        } else {
            u.difference(&self.hidden)
        }
    }

    /// Visible tail documents per key of `index` within bounds, ascending.
    fn tail_range(&self, index: &str, lo: Bound<&str>, hi: Bound<&str>) -> Vec<(String, DocSet64)> {
        let name = self.spec.model.as_str();
        let mut keys: BTreeMap<&str, DocSet64> = BTreeMap::new();
        for i in 0..self.tail.layers.len() {
            let Some(m) = self.tail.layer(i).model(name) else {
                continue;
            };
            for (k, s) in m.range(index, lo, hi) {
                let set = DocSet64::from_part(TAIL_HI | i as u32, s.clone());
                match keys.get_mut(k) {
                    Some(e) => *e = e.union(&set),
                    None => {
                        keys.insert(k, set);
                    }
                }
            }
        }
        keys.into_iter()
            .map(|(k, s)| {
                let s = if self.hidden.is_empty() {
                    s
                } else {
                    s.difference(&self.hidden)
                };
                (k.to_string(), s)
            })
            .filter(|(_, s)| !s.is_empty())
            .collect()
    }

    fn tail_entry(&self, doc: u64) -> Option<(&RowKey, &RowState)> {
        let layer = ((doc >> 32) as u32 & !TAIL_HI) as usize;
        let l = self.tail.layers.get(layer)?.get();
        let key = l.model(&self.spec.model)?.key(doc as u32)?;
        Some((key, l.get(key)?))
    }

    /// Visible tail row of `_id` `id`, if live.
    fn tail_lookup(&self, id: &str) -> Option<u64> {
        let name = self.spec.model.as_str();
        for i in (0..self.tail.layers.len()).rev() {
            let Some(m) = self.tail.layer(i).model(name) else {
                continue;
            };
            if let Some(slot) = m.slot(id) {
                return m.live().contains(slot).then(|| tail_doc(i, slot));
            }
        }
        None
    }

    /// Row id of a document (tail rows, or flushed ids resolved by `__doc`).
    fn id_of(&self, doc: u64) -> Option<&str> {
        if is_tail(doc) {
            self.tail_entry(doc).map(|(k, _)| k.id.as_str())
        } else {
            self.doc_ids.get(&doc).map(String::as_str)
        }
    }

    // ---------------------------------------------------------------------
    // Requests
    // ---------------------------------------------------------------------

    fn want(&mut self, req: BlockRequest, kind: ReqKind) {
        if !self.supplied.contains_key(&req) {
            self.missing.insert(req, kind);
        }
    }

    // ---------------------------------------------------------------------
    // Pipeline
    // ---------------------------------------------------------------------

    fn advance(&mut self) -> Result<Option<IndexOutput>> {
        // Round 1 also asks for the trailers of the row segments, so their
        // footers can be read as soon as row keys are known.
        self.prefetch_segment_trailers()?;
        // `_id` lookups need no index footer: start them at once.
        let id_keys = self.id_lookup_keys();
        let ids_ready = self.lookup_rows(&id_keys)?;
        let Some(footers) = self.index_footers()? else {
            return Ok(None);
        };
        if self.postings.is_none() {
            let reqs = self.list_requests();
            let postings = self.read_postings(&footers, &reqs)?;
            let (Some(postings), true) = (postings, ids_ready) else {
                return Ok(None);
            };
            self.postings = Some(postings);
        }
        if self.evaluated.is_none() {
            let ev = self.evaluate()?;
            self.counts.sure_docs = ev.sure.len();
            self.counts.maybe_docs = ev.maybe.len();
            self.evaluated = Some(ev);
        }
        match &self.mode {
            Mode::Count | Mode::ScanCount(_) => {
                let ev = self.evaluated.as_ref().expect("evaluated");
                if ev.maybe.is_empty() {
                    self.counts.rows_matched = ev.sure.len();
                    return Ok(Some(IndexOutput::Count(ev.sure.len())));
                }
            }
            Mode::Query if self.strategy.is_none() => {
                let s = self.choose_strategy();
                self.strategy = Some(s);
            }
            _ => {}
        }
        if self.flushed_groups.is_none() && self.needs_groups() {
            let Some(groups) = self.read_groups(&footers)? else {
                return Ok(None);
            };
            self.flushed_groups = Some(groups);
        }
        if self.selection.is_none() {
            self.selection = Some(self.select_window());
        }
        let need_ids = self.selection.as_ref().expect("set above").ids.clone();
        if !self.resolve_doc_ids(&footers, &need_ids)? {
            return Ok(None);
        }
        let row_docs = self.row_docs();
        let keys: Vec<RowKey> = row_docs
            .iter()
            .map(|d| RowKey::new(self.spec.model.as_str(), self.doc_ids[d].as_str()))
            .collect();
        if !self.lookup_rows(&keys)? {
            return Ok(None);
        }
        self.finish(&row_docs).map(Some)
    }

    fn prefetch_segment_trailers(&mut self) -> Result<()> {
        for i in 0..self.segments.len() {
            let seg = self.segments[i].clone();
            if self.cache.segments.contains_key(&seg.id)
                || self.cache.segment_trailers.contains_key(&seg.id)
            {
                continue;
            }
            let req = trailer_request(&seg.id, seg.byte_size, TRAILER_LEN)?;
            match self.supplied.remove(&req) {
                Some(bytes) => {
                    let t = SegmentReader::decode_trailer(&bytes)?;
                    self.cache.segment_trailers.insert(seg.id, t);
                }
                None => self.want(req, ReqKind::SegmentTrailer),
            }
        }
        Ok(())
    }

    fn index_footers(&mut self) -> Result<Option<Vec<Arc<IndexFooter>>>> {
        let mut out = Vec::with_capacity(self.files.len());
        let mut complete = true;
        for i in 0..self.files.len() {
            let key = index_object_key(&self.files[i].id);
            let size = self.files[i].byte_size;
            if let Some(f) = self.cache.index.get(&key) {
                if self.cache_hits.insert(key.clone()) {
                    self.io.footer_cache_hits += 1;
                }
                out.push(f.clone());
                continue;
            }
            let treq = trailer_request(&key, size, INDEX_TRAILER_LEN)?;
            if !self.cache.index_trailers.contains_key(&key) {
                match self.supplied.remove(&treq) {
                    Some(bytes) => {
                        let t = IndexReader::decode_trailer(&bytes)?;
                        self.cache.index_trailers.insert(key.clone(), t);
                    }
                    None => {
                        self.want(treq, ReqKind::IndexTrailer);
                        complete = false;
                        continue;
                    }
                }
            }
            let trailer = self.cache.index_trailers[&key];
            let (offset, len) = IndexReader::footer_range(&trailer, size)?;
            let freq = BlockRequest {
                key: key.clone(),
                offset,
                len: len as u64,
            };
            match self.supplied.remove(&freq) {
                Some(bytes) => {
                    let footer = Arc::new(IndexReader::decode_footer_checked(&bytes, &trailer)?);
                    self.cache.index.insert(key, footer.clone());
                    out.push(footer);
                }
                None => {
                    self.want(freq, ReqKind::IndexFooter);
                    complete = false;
                }
            }
        }
        Ok(complete.then_some(out))
    }

    fn segment_footer(&mut self, i: usize) -> Result<Option<Arc<SegmentFooter>>> {
        let seg = &self.segments[i];
        if let Some(f) = self.cache.segments.get(&seg.id) {
            let f = f.clone();
            if self.cache_hits.insert(seg.id.clone()) {
                self.io.footer_cache_hits += 1;
            }
            return Ok(Some(f));
        }
        let id = seg.id.clone();
        let size = seg.byte_size;
        if !self.cache.segment_trailers.contains_key(&id) {
            let treq = trailer_request(&id, size, TRAILER_LEN)?;
            match self.supplied.remove(&treq) {
                Some(bytes) => {
                    let t = SegmentReader::decode_trailer(&bytes)?;
                    self.cache.segment_trailers.insert(id.clone(), t);
                }
                None => {
                    self.want(treq, ReqKind::SegmentTrailer);
                    return Ok(None);
                }
            }
        }
        let t = self.cache.segment_trailers[&id];
        let end = t.footer_offset.checked_add(u64::from(t.footer_len));
        if end.is_none_or(|e| e > size - TRAILER_LEN as u64) || t.footer_offset < 8 {
            return Err(Error::CorruptSegment(format!(
                "segment '{id}' footer range {}+{} exceeds its data",
                t.footer_offset, t.footer_len
            )));
        }
        let freq = BlockRequest {
            key: id.clone(),
            offset: t.footer_offset,
            len: u64::from(t.footer_len),
        };
        match self.supplied.remove(&freq) {
            Some(bytes) => {
                let footer = Arc::new(SegmentReader::decode_footer_checked(
                    &bytes,
                    t.footer_crc32,
                )?);
                self.cache.segments.insert(id, footer.clone());
                Ok(Some(footer))
            }
            None => {
                self.want(freq, ReqKind::SegmentFooter);
                Ok(None)
            }
        }
    }

    /// Row keys of `_id` lookups in the filter.
    fn id_lookup_keys(&self) -> Vec<RowKey> {
        let mut keys = BTreeSet::new();
        for leaf in &self.lowered.leaves {
            if let Leaf::Ids(ids) = leaf {
                for id in ids {
                    keys.insert(RowKey::new(self.spec.model.as_str(), id.as_str()));
                }
            }
        }
        keys.into_iter().collect()
    }

    /// Fetch and merge the flushed state of every key (all segment
    /// versions, largest document id). Returns whether all are present.
    fn lookup_rows(&mut self, keys: &[RowKey]) -> Result<bool> {
        let mut complete = true;
        for key in keys {
            if self.rows.contains_key(key) {
                continue;
            }
            let mut acc: FetchedRow = None;
            let mut ready = true;
            for i in 0..self.segments.len() {
                if let (Some(lo), Some(hi)) = (&self.segments[i].min_key, &self.segments[i].max_key)
                {
                    if key < lo || key > hi {
                        continue;
                    }
                }
                let Some(footer) = self.segment_footer(i)? else {
                    ready = false;
                    continue;
                };
                if !footer.may_contain_key(key) {
                    continue;
                }
                let idx = footer.data_blocks.partition_point(|b| &b.max_key < key);
                let Some(entry) = footer.data_blocks.get(idx) else {
                    continue;
                };
                if key < &entry.min_key {
                    continue;
                }
                let dkey = (i, entry.offset);
                let rows = match self.data.get(&dkey) {
                    Some(r) => r.clone(),
                    None => {
                        let seg_id = self.segments[i].id.clone();
                        let shared_id: Option<Arc<str>> =
                            self.shared.map(|_| Arc::from(seg_id.as_str()));
                        if let (Some(c), Some(sid)) = (self.shared, &shared_id) {
                            if let Some(rows) = c.data.get(sid, entry.offset) {
                                self.io.block_cache_hits += 1;
                                self.data.insert(dkey, rows.clone());
                                if let Ok(pos) = rows.binary_search_by(|(k, _, _)| k.cmp(key)) {
                                    let (_, row, id) = &rows[pos];
                                    merge_fetched(&mut acc, row, *id);
                                }
                                continue;
                            }
                        }
                        let req = BlockRequest {
                            key: seg_id,
                            offset: entry.offset,
                            len: u64::from(entry.len),
                        };
                        match self.supplied.remove(&req) {
                            Some(bytes) => {
                                let mut raw_len = 0;
                                let mut out = Vec::with_capacity(entry.row_count as usize);
                                SegmentReader::decode_data_block_sized(
                                    &bytes,
                                    entry.crc32,
                                    entry.compressed,
                                    footer.version,
                                    &mut raw_len,
                                    |k, v, id| out.push((k, v, id)),
                                )?;
                                let rows = Arc::new(out);
                                if let (Some(c), Some(sid)) = (self.shared, &shared_id) {
                                    c.data.insert(sid, entry.offset, rows.clone(), raw_len);
                                }
                                self.data.insert(dkey, rows.clone());
                                rows
                            }
                            None => {
                                self.want(req, ReqKind::DataBlock);
                                ready = false;
                                continue;
                            }
                        }
                    }
                };
                if let Ok(pos) = rows.binary_search_by(|(k, _, _)| k.cmp(key)) {
                    let (_, row, id) = &rows[pos];
                    merge_fetched(&mut acc, row, *id);
                }
            }
            if ready {
                self.counts.rows_fetched += 1;
                self.rows.insert(key.clone(), acc);
            } else {
                complete = false;
            }
        }
        Ok(complete)
    }

    /// Every list the filter, the delete set and authorization read.
    fn list_requests(&self) -> Vec<ListReq> {
        let model = self.spec.model.as_str();
        let mut reqs = BTreeSet::new();
        if self.files.is_empty() {
            return Vec::new();
        }
        reqs.insert(ListReq::Key(PostingKey::index(model, DELETE_INDEX, "")));
        match &self.sync_filter {
            Some(sf) => {
                reqs.insert(ListReq::Key(PostingKey::index(model, SYNC_GROUP_INDEX, "")));
                for g in &sf.sync_groups {
                    reqs.insert(ListReq::Key(PostingKey::index(
                        model,
                        SYNC_GROUP_INDEX,
                        g.as_str(),
                    )));
                }
            }
            None if self.lowered.needs_universe() => {
                reqs.insert(ListReq::whole(SYNC_GROUP_INDEX));
            }
            None => {}
        }
        for leaf in &self.lowered.leaves {
            match leaf {
                Leaf::Key { key, .. } => {
                    reqs.insert(ListReq::Key(key.clone()));
                }
                Leaf::OrdRange { index, lo, hi, .. } => {
                    reqs.insert(ListReq::Range {
                        index: index.clone(),
                        lo: lo.as_ref().map(|b| b.key.clone()),
                        hi: hi.as_ref().map(|b| b.key.clone()),
                    });
                }
                Leaf::Ids(_) => {}
            }
        }
        reqs.into_iter().collect()
    }

    /// Blocks of `req` in file `f` (footer positions).
    fn blocks_of(&self, f: usize, footer: &IndexFooter, req: &ListReq) -> Vec<usize> {
        let meta = &self.files[f];
        match req {
            ListReq::Key(k) => {
                if *k < meta.min_key || *k > meta.max_key {
                    return Vec::new();
                }
                footer
                    .blocks_for_key(k)
                    .into_iter()
                    .map(|b| b.block)
                    .collect()
            }
            ListReq::Range { index, lo, hi } => {
                let r = ListReq::range(&self.spec.model, index, lo, hi);
                if !r.overlaps_block(&meta.min_key, &meta.max_key) {
                    return Vec::new();
                }
                footer
                    .blocks_for_range(&r)
                    .into_iter()
                    .map(|b| b.block)
                    .collect()
            }
        }
    }

    /// Decoded block `b` of file `f`, or `None` after requesting it.
    fn block(
        &mut self,
        f: usize,
        footer: &IndexFooter,
        b: usize,
    ) -> Result<Option<Arc<IndexBlock>>> {
        let key = index_object_key(&self.files[f].id);
        let entry = &footer.blocks[b];
        if let Some(blk) = self.blocks.get(&(key.clone(), entry.offset)) {
            return Ok(Some(blk.clone()));
        }
        if let Some(blk) = self.shared.and_then(|c| c.index_block(&key, entry.offset)) {
            self.io.block_cache_hits += 1;
            self.blocks.insert((key, entry.offset), blk.clone());
            return Ok(Some(blk));
        }
        let req = BlockRequest {
            key: key.clone(),
            offset: entry.offset,
            len: u64::from(entry.len),
        };
        match self.supplied.remove(&req) {
            Some(bytes) => {
                let blk = Arc::new(IndexReader::decode_block(&bytes, entry)?);
                if let Some(c) = self.shared {
                    c.keep_index_block(&key, entry.offset, blk.clone(), bytes.len());
                }
                self.blocks.insert((key, entry.offset), blk.clone());
                Ok(Some(blk))
            }
            None => {
                self.want(req, ReqKind::IndexBlock);
                Ok(None)
            }
        }
    }

    fn read_postings(
        &mut self,
        footers: &[Arc<IndexFooter>],
        reqs: &[ListReq],
    ) -> Result<Option<Postings>> {
        // Ask for every block of every list first, so one round covers all.
        let mut per_file: Vec<Vec<(usize, Vec<Arc<IndexBlock>>)>> = Vec::new();
        let mut complete = true;
        for (f, footer) in footers.iter().enumerate() {
            let mut lists = Vec::new();
            for (r, req) in reqs.iter().enumerate() {
                let mut got = Vec::new();
                for b in self.blocks_of(f, footer, req) {
                    match self.block(f, footer, b)? {
                        Some(blk) => got.push(blk),
                        None => complete = false,
                    }
                }
                lists.push((r, got));
            }
            per_file.push(lists);
        }
        if !complete {
            return Ok(None);
        }
        let mut out = Postings::default();
        for lists in per_file {
            for (r, blocks) in lists {
                if blocks.is_empty() {
                    continue;
                }
                match &reqs[r] {
                    ListReq::Key(key) => {
                        let kp = out.keys.entry(key.clone()).or_default();
                        add_list(kp, key, &blocks)?;
                    }
                    req @ ListReq::Range { index, lo, hi } => {
                        let range = ListReq::range(&self.spec.model, index, lo, hi);
                        let mut per_key: BTreeMap<String, DocSet64> = BTreeMap::new();
                        for blk in &blocks {
                            for list in blk.lists() {
                                if !range.contains(&list.key) {
                                    continue;
                                }
                                let set = per_key.entry(list.key.key_value.clone()).or_default();
                                for fr in blk.frames(list) {
                                    for p in fr.decode(list.kind)? {
                                        set.insert(p.doc_id);
                                    }
                                }
                            }
                        }
                        let slot = out.ranges.entry(req.clone()).or_default();
                        slot.extend(per_key);
                    }
                }
            }
        }
        // Lists of one key from several files arrive file by file.
        for kp in out.keys.values_mut() {
            kp.full_text.sort_unstable_by_key(|p| p.0);
        }
        // A range's keys arrive file by file: merge equal keys.
        for v in out.ranges.values_mut() {
            v.sort_by(|a, b| a.0.cmp(&b.0));
            let mut merged: Vec<(String, DocSet64)> = Vec::with_capacity(v.len());
            for (k, s) in v.drain(..) {
                match merged.last_mut() {
                    Some((lk, ls)) if *lk == k => *ls = ls.union(&s),
                    _ => merged.push((k, s)),
                }
            }
            *v = merged;
        }
        Ok(Some(out))
    }

    fn evaluate(&self) -> Result<Evaluated> {
        let model = self.spec.model.as_str();
        let postings = self.postings.as_ref().expect("postings read");
        let key_ids = |k: &PostingKey| postings.ids(k);

        let deleted = key_ids(&PostingKey::index(model, DELETE_INDEX, ""))
            .union(&self.tail.masked)
            .union(&self.hidden);
        let authorized: Option<DocSet64> = self.sync_filter.as_ref().map(|sf| {
            let mut a = key_ids(&PostingKey::index(model, SYNC_GROUP_INDEX, ""))
                .union(&self.tail_list(SYNC_GROUP_INDEX, ""));
            for g in &sf.sync_groups {
                a = a
                    .union(&key_ids(&PostingKey::index(model, SYNC_GROUP_INDEX, g.as_str())))
                    .union(&self.tail_list(SYNC_GROUP_INDEX, g));
            }
            a
        });
        let universe = match &authorized {
            Some(a) => a.clone(),
            None if self.lowered.needs_universe() => {
                let mut u = self.tail_universe();
                for (_, ids) in postings.range(&ListReq::whole(SYNC_GROUP_INDEX)) {
                    u = u.union(ids);
                }
                u
            }
            None => DocSet64::new(),
        };
        let leaf_sets: Vec<(DocSet64, DocSet64)> = self
            .lowered
            .leaves
            .iter()
            .map(|l| self.leaf_sets(l, postings))
            .collect::<Result<_>>()?;
        let (sure, maybe) = eval_node(&self.lowered.root, &leaf_sets, &universe);
        let mut sure = sure.difference(&deleted);
        let mut maybe = maybe.difference(&deleted);
        if let Some(a) = &authorized {
            sure = sure.intersect(a);
            maybe = maybe.intersect(a);
        }
        let maybe = maybe.difference(&sure);
        // Tail candidates are checked against their in-memory rows now.
        let (maybe, tail_maybe) = maybe.split_at_part(TAIL_HI);
        if !tail_maybe.is_empty() {
            let mut add = DocSet64::new();
            for d in tail_maybe.iter() {
                let Some((key, row)) = self.tail_entry(d) else {
                    continue;
                };
                let ok = self
                    .spec
                    .filter
                    .as_ref()
                    .is_none_or(|f| eval_filter_in(f, &key.id, row, Some(&self.model)));
                if ok {
                    add.insert(d);
                }
            }
            sure = sure.union(&add);
        }

        let stats = self.score_stats(postings, &deleted);
        let mut scores: HashMap<u64, f64> = HashMap::new();
        if self.lowered.has_text {
            for d in sure.iter().chain(maybe.iter()) {
                scores.insert(d, 0.0);
            }
            // Term by term in scoring order, so each document sums its terms
            // in that order (score.rs).
            for (field, token) in &self.lowered.score_terms {
                let index = full_text_index_name(field);
                let fs = stats.field(field);
                let idf = score::idf(stats.df(field, token), fs.docs);
                let avgdl = score::avg_len(fs);
                // Flushed documents and tail documents each in ascending id
                // order; a document gets one term score per term either way.
                if let Some(kp) = postings.keys.get(&PostingKey::index(model, &index, token)) {
                    for &(doc, tf, len_code) in &kp.full_text {
                        if let Some(s) = scores.get_mut(&doc) {
                            *s += score::term_score(
                                tf,
                                crate::index::decode_field_len(len_code),
                                idf,
                                avgdl,
                            );
                        }
                    }
                }
                for d in self.tail_list(&index, token).iter() {
                    let Some(s) = scores.get_mut(&d) else {
                        continue;
                    };
                    let layer = ((d >> 32) as u32 & !TAIL_HI) as usize;
                    let Some(doc) = self
                        .tail
                        .layer(layer)
                        .model(model)
                        .and_then(|m| m.text(field, d as u32))
                    else {
                        continue;
                    };
                    let tf = doc.tf(token);
                    if tf > 0 {
                        *s += score::term_score(tf, quantized_len(doc.len), idf, avgdl);
                    }
                }
            }
        }
        Ok(Evaluated {
            sure,
            maybe,
            scores,
            stats,
        })
    }

    /// BM25 statistics of the score terms, exact over the visible live
    /// documents: field statistics from the manifest with the masked flushed
    /// versions swapped for the tail's, document frequency from the term
    /// lists' live ids (a text term's list is always read whole) plus the
    /// visible tail documents. A later `_score` page reuses its cursor's.
    fn score_stats(&self, postings: &Postings, deleted: &DocSet64) -> ScoreStats {
        if let Some(s) = self
            .spec
            .after
            .as_ref()
            .and_then(|c| c.score_stats.clone())
            .filter(|_| self.sorts_by_score())
        {
            return s;
        }
        let mut stats = ScoreStats::default();
        for (field, token) in &self.lowered.score_terms {
            let base = self.model_stats.get(field).copied().unwrap_or_default();
            let masked = self.tail.masked_stats.get(field).copied().unwrap_or_default();
            let tail = self.tail_stats.get(field).copied().unwrap_or_default();
            stats.fields.insert(
                field.clone(),
                FieldStats {
                    docs: base.docs.saturating_sub(masked.docs) + tail.docs,
                    tokens: base.tokens.saturating_sub(masked.tokens) + tail.tokens,
                },
            );
            let index = full_text_index_name(field);
            let key = PostingKey::index(self.spec.model.as_str(), &index, token.as_str());
            let df = postings
                .keys
                .get(&key)
                .map_or(0, |kp| kp.ids.difference(deleted).len())
                + self.tail_list(&index, token).len();
            stats
                .df
                .entry(field.clone())
                .or_default()
                .insert(token.clone(), df);
        }
        stats
    }

    fn leaf_sets(&self, leaf: &Leaf, postings: &Postings) -> Result<(DocSet64, DocSet64)> {
        Ok(match leaf {
            Leaf::Key { key, exact } => {
                let ids = postings
                    .keys
                    .get(key)
                    .map(|k| k.ids.clone())
                    .unwrap_or_default()
                    .union(&self.tail_list(&key.index_name, &key.key_value));
                if *exact {
                    (ids, DocSet64::new())
                } else {
                    (DocSet64::new(), ids)
                }
            }
            Leaf::OrdRange {
                index,
                lo,
                hi,
                all_maybe,
            } => {
                let req = ListReq::Range {
                    index: index.clone(),
                    lo: lo.as_ref().map(|b| b.key.clone()),
                    hi: hi.as_ref().map(|b| b.key.clone()),
                };
                fn bound(b: &Option<OrdBound>) -> Bound<&str> {
                    match b {
                        None => Bound::Unbounded,
                        Some(b) => Bound::Included(b.key.as_str()),
                    }
                }
                let tail = self.tail_range(index, bound(lo), bound(hi));
                let mut sure = DocSet64::new();
                let mut maybe = DocSet64::new();
                for (key, ids) in postings.range(&req).iter().chain(tail.iter()) {
                    match classify(key, lo.as_ref(), hi.as_ref()) {
                        Cls::No => {}
                        Cls::Maybe => maybe = maybe.union(ids),
                        Cls::Yes if *all_maybe => maybe = maybe.union(ids),
                        Cls::Yes => sure = sure.union(ids),
                    }
                }
                (sure, maybe)
            }
            Leaf::Ids(ids) => {
                let mut sure = DocSet64::new();
                for id in ids {
                    if let Some(d) = self.tail_lookup(id) {
                        sure.insert(d);
                    }
                    let key = RowKey::new(self.spec.model.as_str(), id.as_str());
                    if let Some(Some((row, doc))) = self.rows.get(&key) {
                        if row.is_deleted() {
                            continue;
                        }
                        match doc {
                            Some(d) => {
                                sure.insert(*d);
                            }
                            None => {
                                return Err(Error::CorruptSegment(format!(
                                    "live row {key:?} has no document id"
                                )))
                            }
                        }
                    }
                }
                (sure, DocSet64::new())
            }
        })
    }

    // ---------------------------------------------------------------------
    // Selection
    // ---------------------------------------------------------------------

    fn sorts_by_score(&self) -> bool {
        self.lowered.has_text && self.spec.sort.iter().any(|s| s.field == "_score")
    }

    /// Leading `_score` sort fields: their values are known from postings.
    fn score_prefix_len(&self) -> usize {
        self.spec
            .sort
            .iter()
            .take_while(|s| s.field == "_score")
            .count()
    }

    /// Whether sort fields after the score prefix need row values.
    fn rest_needs_rows(&self) -> bool {
        self.spec.sort[self.score_prefix_len()..]
            .iter()
            .any(|s| s.field != "_id" && s.field != "_score")
    }

    fn window_k(&self) -> usize {
        match self.spec.limit {
            Some(l) => self
                .spec
                .offset
                .unwrap_or(0)
                .saturating_add(l)
                .saturating_add(1),
            None => usize::MAX,
        }
    }

    /// Whether the primary sort field allows an ordered walk: an `indexed`
    /// field sorted with nulls last, a limit and no total.
    fn ordered_eligible(&self) -> bool {
        let Some(primary) = self.spec.sort.first() else {
            return false;
        };
        primary.field != "_score"
            && primary.field != "_id"
            && primary.nulls == NullsOrder::Last
            && self.spec.limit.is_some()
            && !self.spec.include_total
            && self
                .model
                .fields
                .iter()
                .any(|f| f.name == primary.field && f.indexed)
    }

    /// The selection of a hit query. With an eligible primary sort field the
    /// cost rule of [`order_first_is_cheaper`] decides between the ordered
    /// walk and every candidate, with `c` the exact candidate count and `m`
    /// the model's documents.
    fn choose_strategy(&self) -> Selector {
        if self.score_prefix_len() > 0 {
            return Selector::ScoreWindow;
        }
        if !self.ordered_eligible() {
            return Selector::All;
        }
        if let Some(ordered) = self.forced {
            return if ordered { Selector::Ordered } else { Selector::All };
        }
        let ev = self.evaluated.as_ref().expect("evaluated");
        let c = ev.sure.len() + ev.maybe.len();
        let m = self.flushed_docs + self.counts.tail_rows;
        if order_first_is_cheaper(c, m, self.window_k() as u64) {
            Selector::Ordered
        } else {
            Selector::All
        }
    }

    fn needs_groups(&self) -> bool {
        matches!(self.mode, Mode::Scan(_)) || self.strategy == Some(Selector::Ordered)
    }

    /// The list an ordered walk or a scan walks: index, bounds, direction.
    fn walk_list(&self) -> (String, Bound<String>, Bound<String>, bool) {
        match &self.mode {
            Mode::Scan(s) => {
                let (a, b) = s.bounds();
                (
                    s.index.clone(),
                    a.map(str::to_string),
                    b.map(str::to_string),
                    s.descending,
                )
            }
            _ => {
                let p = &self.spec.sort[0];
                (
                    ordered_index_name(&p.field),
                    Bound::Unbounded,
                    Bound::Unbounded,
                    p.direction == SortDirection::Desc,
                )
            }
        }
    }

    /// Flushed documents per key of the walked list, ascending.
    fn read_groups(&mut self, footers: &[Arc<IndexFooter>]) -> Result<Option<Vec<(String, DocSet64)>>> {
        if let Mode::Scan(s) = &self.mode {
            if s.is_point() {
                // The scan's one key was read as its filter.
                let key = PostingKey::index(&s.model, &s.index, &s.lo.as_ref().expect("point").0);
                let ids = self.postings.as_ref().map(|p| p.ids(&key)).unwrap_or_default();
                return Ok(Some(vec![(key.key_value, ids)]));
            }
        }
        let (index, lo, hi, _) = self.walk_list();
        let key_of = |b: &Bound<String>| match b {
            Bound::Unbounded => None,
            Bound::Included(k) | Bound::Excluded(k) => Some(k.clone()),
        };
        let req = ListReq::Range {
            index,
            lo: key_of(&lo),
            hi: key_of(&hi),
        };
        let mut groups = match self.postings.as_ref().and_then(|p| p.ranges.get(&req)) {
            Some(v) => v.clone(),
            None => match self.read_postings(footers, std::slice::from_ref(&req))? {
                Some(mut p) => p.ranges.remove(&req).unwrap_or_default(),
                None => return Ok(None),
            },
        };
        let (lo, hi) = (as_str_bound(&lo), as_str_bound(&hi));
        groups.retain(|(k, _)| in_bounds(k, lo, hi));
        Ok(Some(groups))
    }

    /// Visit the walked list's keys in walk order, each with its visible
    /// documents (flushed and tail), until `visit` returns `false`.
    fn walk(&self, mut visit: impl FnMut(&str, DocSet64) -> bool) {
        let (index, lo, hi, desc) = self.walk_list();
        let (lo, hi) = (as_str_bound(&lo), as_str_bound(&hi));
        let name = self.spec.model.as_str();
        type Src<'s> = Box<dyn Iterator<Item = (&'s str, DocSet64)> + 's>;
        let flushed = self.flushed_groups.as_deref().unwrap_or(&[]);
        let mut sources: Vec<std::iter::Peekable<Src<'_>>> = Vec::new();
        let f: Src<'_> = if desc {
            Box::new(flushed.iter().rev().map(|(k, s)| (k.as_str(), s.clone())))
        } else {
            Box::new(flushed.iter().map(|(k, s)| (k.as_str(), s.clone())))
        };
        sources.push(f.peekable());
        for i in 0..self.tail.layers.len() {
            let Some(m) = self.tail.layer(i).model(name) else {
                continue;
            };
            let hi_part = TAIL_HI | i as u32;
            let it = m.range(&index, lo, hi);
            let t: Src<'_> = if desc {
                Box::new(it.rev().map(move |(k, s)| (k, DocSet64::from_part(hi_part, s.clone()))))
            } else {
                Box::new(it.map(move |(k, s)| (k, DocSet64::from_part(hi_part, s.clone()))))
            };
            sources.push(t.peekable());
        }
        loop {
            let mut best: Option<&str> = None;
            for src in sources.iter_mut() {
                if let Some((k, _)) = src.peek() {
                    let better = match best {
                        None => true,
                        Some(b) if desc => *k > b,
                        Some(b) => *k < b,
                    };
                    if better {
                        best = Some(k);
                    }
                }
            }
            let Some(key) = best else {
                return;
            };
            let key = key.to_string();
            let mut docs = DocSet64::new();
            for src in sources.iter_mut() {
                if src.peek().is_some_and(|(k, _)| *k == key) {
                    let (_, s) = src.next().expect("peeked");
                    docs = if docs.is_empty() { s } else { docs.union(&s) };
                }
            }
            if !self.hidden.is_empty() {
                docs = docs.difference(&self.hidden);
            }
            if docs.is_empty() {
                continue;
            }
            if !visit(&key, docs) {
                return;
            }
        }
    }

    fn doc_score_value(&self, doc: u64) -> Option<f64> {
        let ev = self.evaluated.as_ref().expect("evaluated");
        self.lowered
            .has_text
            .then(|| ev.scores.get(&doc).copied().unwrap_or(0.0))
    }

    fn prefix_values(&self, score: Option<f64>) -> Vec<Value> {
        let p = self.score_prefix_len();
        vec![score.map(Value::F64).unwrap_or(Value::Null); p]
    }

    fn cmp_prefix(&self, a: &[Value], b: &[Value]) -> Ordering {
        let p = self.score_prefix_len();
        compare_sort_tuples(a, "", b, "", &self.spec.sort[..p])
    }

    fn select_window(&self) -> Selection {
        let ev = self.evaluated.as_ref().expect("evaluated");
        let all = ev.sure.union(&ev.maybe);
        let flushed = |s: &DocSet64| s.split_at_part(TAIL_HI).0;
        match &self.mode {
            Mode::Count | Mode::ScanCount(_) => Selection {
                ids: ev.maybe.clone(),
                window: ev.maybe.clone(),
                order: Vec::new(),
            },
            Mode::Aggregate => Selection {
                ids: flushed(&all),
                window: all,
                order: Vec::new(),
            },
            Mode::Scan(s) => {
                let mut window = DocSet64::new();
                let mut order = Vec::new();
                let mut n = 0u64;
                let limit = s.limit.map_or(u64::MAX, |l| l as u64);
                if limit > 0 {
                    self.walk(|_, docs| {
                        let d = docs.intersect(&ev.sure).difference(&window);
                        if !d.is_empty() {
                            n += d.len();
                            window = window.union(&d);
                            order.push(d);
                        }
                        n < limit
                    });
                }
                Selection {
                    ids: flushed(&window),
                    window,
                    order,
                }
            }
            Mode::Query => match self.strategy.expect("chosen") {
                Selector::Ordered => self.select_ordered(ev, &all),
                Selector::ScoreWindow | Selector::All => self.select_scored(ev, &all),
            },
        }
    }

    /// The window of an ordered walk: groups of the primary sort field from
    /// the cursor on, until `k` surely matching documents strictly after the
    /// cursor's group are in; when the walk runs out, the documents without
    /// a key (null values, which sort last) too.
    fn select_ordered(&self, ev: &Evaluated, all: &DocSet64) -> Selection {
        let primary = &self.spec.sort[0];
        let desc = primary.direction == SortDirection::Desc;
        // Cursor's group: `None` key = the null group (after every key).
        let cursor_key: Option<Option<String>> = self
            .spec
            .after
            .as_ref()
            .map(|c| c.sort_values.first().and_then(encode_ordered_index_key));
        let k = self.window_k() as u64;
        let mut window = DocSet64::new();
        let mut keyed = DocSet64::new();
        let mut definite = 0u64;
        let mut reached = false;
        self.walk(|key, docs| {
            let d = docs.intersect(all);
            keyed = keyed.union(&d);
            let rel = match &cursor_key {
                None => Ordering::Greater,
                Some(None) => Ordering::Less,
                Some(Some(c)) => {
                    let o = key.cmp(c.as_str());
                    if desc {
                        o.reverse()
                    } else {
                        o
                    }
                }
            };
            if rel == Ordering::Less {
                return true;
            }
            if rel == Ordering::Greater {
                definite += d.intersect(&ev.sure).len();
            }
            window = window.union(&d);
            reached = definite >= k;
            !reached
        });
        if !reached {
            window = window.union(&all.difference(&keyed));
        }
        Selection {
            ids: window.split_at_part(TAIL_HI).0,
            window,
            order: Vec::new(),
        }
    }

    /// The candidate window by score prefix: documents whose prefix is not
    /// before the cursor and not after the k-th smallest prefix among
    /// documents that surely match and surely follow the cursor (every
    /// candidate without a score prefix).
    fn select_scored(&self, ev: &Evaluated, all: &DocSet64) -> Selection {
        let p = self.score_prefix_len();
        let k = self.window_k();
        let cursor_prefix: Option<Vec<Value>> = self.spec.after.as_ref().map(|c| {
            let mut v: Vec<Value> = c.sort_values.iter().take(p).cloned().collect();
            v.resize(p, Value::Null);
            v
        });
        // Relation to the cursor from the prefix alone.
        let rel = |prefix: &[Value]| match &cursor_prefix {
            None => Ordering::Greater,
            Some(c) => self.cmp_prefix(prefix, c),
        };
        let mut definite: Vec<Vec<Value>> = Vec::new();
        if p > 0 && k != usize::MAX {
            for d in ev.sure.iter() {
                let pv = self.prefix_values(self.doc_score_value(d));
                if rel(&pv) == Ordering::Greater {
                    definite.push(pv);
                }
            }
        }
        let theta: Option<Vec<Value>> = if definite.len() >= k {
            definite.sort_by(|a, b| self.cmp_prefix(a, b));
            Some(definite.swap_remove(k - 1))
        } else {
            None
        };
        let window = if p == 0 {
            all.clone()
        } else {
            let mut window = DocSet64::new();
            for d in all.iter() {
                let pv = self.prefix_values(self.doc_score_value(d));
                if rel(&pv) != Ordering::Less
                    && theta
                        .as_ref()
                        .is_none_or(|t| self.cmp_prefix(&pv, t) != Ordering::Greater)
                {
                    window.insert(d);
                }
            }
            window
        };
        let mut ids = window.clone();
        if self.spec.include_total {
            ids = ids.union(&ev.maybe);
        }
        Selection {
            ids: ids.split_at_part(TAIL_HI).0,
            window,
            order: Vec::new(),
        }
    }

    fn resolve_doc_ids(&mut self, footers: &[Arc<IndexFooter>], need: &DocSet64) -> Result<bool> {
        let missing: DocSet64 = need
            .iter()
            .filter(|d| !self.doc_ids.contains_key(d))
            .collect();
        if missing.is_empty() {
            return Ok(true);
        }
        let key = PostingKey::index(self.spec.model.as_str(), DOC_INDEX, "");
        let mut complete = true;
        let mut per_file = Vec::new();
        for (f, footer) in footers.iter().enumerate() {
            if key < self.files[f].min_key || key > self.files[f].max_key {
                continue;
            }
            let mut got = Vec::new();
            for b in footer.blocks_for_key(&key) {
                let e = &footer.blocks[b.block];
                let lo = if e.first_key == key { e.first_doc } else { 0 };
                let hi = if e.last_key == key {
                    e.last_doc
                } else {
                    u64::MAX
                };
                if !missing.intersects_range(lo, hi) {
                    continue;
                }
                match self.block(f, footer, b.block)? {
                    Some(blk) => got.push(blk),
                    None => complete = false,
                }
            }
            per_file.push(got);
        }
        if !complete {
            return Ok(false);
        }
        for blocks in per_file {
            let mut cursor = ListCursor::from_blocks(blocks.iter().map(|b| &**b), &key);
            for d in missing.iter() {
                if self.doc_ids.contains_key(&d) {
                    continue;
                }
                match cursor.seek(d)? {
                    Some(p) if p.doc_id == d => {
                        let Payload::Row(id) = p.payload else {
                            return Err(Error::CorruptSegment(
                                "__doc posting without row id".into(),
                            ));
                        };
                        self.doc_ids.insert(d, id);
                    }
                    Some(_) => {}
                    None => break,
                }
            }
        }
        if let Some(d) = missing.iter().find(|d| !self.doc_ids.contains_key(d)) {
            return Err(Error::CorruptSegment(format!(
                "document {d} of {} has no __doc entry",
                self.spec.model
            )));
        }
        self.counts.docs_resolved = self.doc_ids.len() as u64;
        Ok(true)
    }

    /// Flushed documents whose rows are fetched: every `maybe` document that
    /// can matter, the window when its order needs row values, else the
    /// documents that can reach the page by known sort values.
    fn row_docs(&self) -> Vec<u64> {
        let ev = self.evaluated.as_ref().expect("evaluated");
        let sel = self.selection.as_ref().expect("selected");
        let flushed_window = sel.window.split_at_part(TAIL_HI).0;
        let mut out: BTreeSet<u64> = sel.ids.intersect(&ev.maybe).iter().collect();
        match &self.mode {
            Mode::Count | Mode::ScanCount(_) => return out.into_iter().collect(),
            Mode::Aggregate => {
                out.extend(flushed_window.iter());
                return out.into_iter().collect();
            }
            Mode::Scan(_) => {
                out.extend(self.scan_page().into_iter().filter(|d| !is_tail(*d)));
                return out.into_iter().collect();
            }
            Mode::Query => {}
        }
        if self.strategy == Some(Selector::Ordered) || self.rest_needs_rows() {
            out.extend(flushed_window.iter());
            return out.into_iter().collect();
        }
        // Rank sure window documents by the full sort tuple (score and id are
        // known). Each of the `m` maybe documents of the window that matches
        // moves later documents down by one, so the page `[offset, offset +
        // limit)` lies within ranks `[offset - m, offset + limit)` of this
        // ranking.
        let m = usize::try_from(sel.window.intersect(&ev.maybe).len()).unwrap_or(usize::MAX);
        let offset = self.spec.offset.unwrap_or(0);
        let start = offset.saturating_sub(m);
        let end = self
            .spec
            .limit
            .map_or(usize::MAX, |l| offset.saturating_add(l));
        let mut ranked: Vec<(Vec<Value>, &str, u64)> = Vec::new();
        for d in sel.window.intersect(&ev.sure).iter() {
            let Some(id) = self.id_of(d) else {
                continue;
            };
            let score = self.doc_score_value(d);
            ranked.push((self.known_sort_values(id, score), id, d));
        }
        if let Some(c) = &self.spec.after {
            ranked.retain(|(v, id, _)| {
                compare_sort_tuples(v, id, &c.sort_values, &c.last_id, &self.spec.sort)
                    == Ordering::Greater
            });
        }
        let cmp = |a: &(Vec<Value>, &str, u64), b: &(Vec<Value>, &str, u64)| {
            compare_sort_tuples(&a.0, a.1, &b.0, b.1, &self.spec.sort)
        };
        if end < ranked.len() {
            ranked.select_nth_unstable_by(end, cmp);
            ranked.truncate(end);
        }
        ranked.sort_by(cmp);
        out.extend(
            ranked
                .into_iter()
                .take(end)
                .skip(start)
                .map(|(_, _, d)| d)
                .filter(|d| !is_tail(*d)),
        );
        out.into_iter().collect()
    }

    /// Documents of a scan's page, in order.
    fn scan_page(&self) -> Vec<u64> {
        let Mode::Scan(s) = &self.mode else {
            return Vec::new();
        };
        let sel = self.selection.as_ref().expect("selected");
        let limit = s.limit.unwrap_or(usize::MAX);
        let mut out = Vec::new();
        for docs in &sel.order {
            if out.len() >= limit {
                break;
            }
            let mut ids: Vec<(&str, u64)> = docs
                .iter()
                .filter_map(|doc| self.id_of(doc).map(|id| (id, doc)))
                .collect();
            ids.sort();
            if s.descending {
                ids.reverse();
            }
            out.extend(ids.into_iter().map(|(_, d)| d));
        }
        out.truncate(limit);
        out
    }

    /// Sort values when every sort field is `_score` or `_id`.
    fn known_sort_values(&self, id: &str, score: Option<f64>) -> Vec<Value> {
        self.spec
            .sort
            .iter()
            .map(|s| match s.field.as_str() {
                "_score" => score.map(Value::F64).unwrap_or(Value::Null),
                _ => Value::String(id.to_string()),
            })
            .collect()
    }

    /// The row of a document if it is available and matches: tail rows are
    /// in memory, flushed rows must have been fetched (and are checked:
    /// live, with the document id that named them, authorized, and against
    /// the whole filter when not surely matching). `Ok(None)`: not
    /// available; `Err` on corruption.
    fn checked_row(&self, d: u64, is_sure: bool) -> Result<Option<Option<&RowState>>> {
        if is_tail(d) {
            return Ok(Some(self.tail_entry(d).map(|(_, r)| r)));
        }
        let Some(id) = self.doc_ids.get(&d) else {
            return Ok(None);
        };
        let key = RowKey::new(self.spec.model.as_str(), id.as_str());
        let Some(fetched) = self.rows.get(&key) else {
            return Ok(None);
        };
        match fetched {
            Some((row, doc)) => {
                if *doc != Some(d) && !row.is_deleted() {
                    return Err(Error::CorruptSegment(format!(
                        "index document {d} names row {key:?}, whose document is {doc:?}"
                    )));
                }
                let ok = !row.is_deleted()
                    && allows_sync_filter(row, self.sync_filter.as_ref())
                    && (is_sure
                        || self
                            .spec
                            .filter
                            .as_ref()
                            .is_none_or(|f| eval_filter_in(f, id, row, Some(&self.model))));
                Ok(Some(ok.then_some(row)))
            }
            None if is_sure => Err(Error::CorruptSegment(format!(
                "index document {d} names row {key:?}, which is not stored"
            ))),
            None => Ok(Some(None)),
        }
    }

    fn finish(&mut self, row_docs: &[u64]) -> Result<IndexOutput> {
        let out = self.finish_inner(row_docs)?;
        Ok(out)
    }

    fn finish_inner(&mut self, row_docs: &[u64]) -> Result<IndexOutput> {
        let ev = self.evaluated.as_ref().expect("evaluated");
        let sel = self.selection.as_ref().expect("selected");
        let model = self.spec.model.as_str();
        let fetched: BTreeSet<u64> = row_docs.iter().copied().collect();

        match &self.mode {
            Mode::Count | Mode::ScanCount(_) => {
                let mut n = ev.sure.len();
                for d in ev.maybe.iter() {
                    if let Some(Some(_)) = self.checked_row(d, false)? {
                        n += 1;
                    }
                }
                self.counts.rows_matched = n;
                return Ok(IndexOutput::Count(n));
            }
            Mode::Scan(_) => {
                let mut out = Vec::new();
                for d in self.scan_page() {
                    if let Some(Some(row)) = self.checked_row(d, true)? {
                        let id = self.id_of(d).expect("resolved").to_string();
                        out.push((RowKey::new(model, id), row.clone()));
                    }
                }
                self.counts.rows_returned = out.len() as u64;
                return Ok(IndexOutput::Rows(out));
            }
            Mode::Aggregate => {
                let mut rows: Vec<(RowKey, RowState)> = Vec::new();
                for d in sel.window.iter() {
                    let is_sure = ev.sure.contains(d);
                    if let Some(Some(row)) = self.checked_row(d, is_sure)? {
                        let id = self.id_of(d).expect("resolved").to_string();
                        rows.push((RowKey::new(model, id), row.clone()));
                    } else if is_sure && !is_tail(d) {
                        return Err(Error::CorruptSegment(format!(
                            "index document {d} has no matching row"
                        )));
                    }
                }
                rows.sort_by(|a, b| a.0.cmp(&b.0));
                if self.raw {
                    self.counts.rows_matched = rows.len() as u64;
                    return Ok(IndexOutput::Rows(rows));
                }
                let agg = self.spec.aggregate.as_ref().expect("aggregate mode");
                let res = fold_aggregate(&rows, agg, &self.limits)?;
                self.counts.rows_matched = rows.len() as u64;
                self.counts.rows_returned = res.groups.len() as u64;
                return Ok(IndexOutput::Aggregate(res));
            }
            Mode::Query => {}
        }

        // Documents that match, with their rows when available.
        let mut matched_total: u64 = ev.sure.len();
        let ordered = self.strategy == Some(Selector::Ordered);
        let needs_rows = ordered || self.rest_needs_rows();
        let mut entries: Vec<PageEntry<'_>> = Vec::new();
        for d in sel.window.union(&sel.ids).iter() {
            let is_sure = ev.sure.contains(d);
            let row = match self.checked_row(d, is_sure)? {
                Some(Some(r)) => Some(r),
                Some(None) => {
                    if is_sure {
                        matched_total -= 1;
                    }
                    continue;
                }
                None if is_sure => None,
                // A maybe document outside the fetched set cannot reach the page.
                None => continue,
            };
            if !is_sure {
                matched_total += 1;
            }
            if !sel.window.contains(d) {
                continue;
            }
            // Outside the ranked part of the window (no id needed).
            let Some(id) = self.id_of(d) else {
                continue;
            };
            let score = self.doc_score_value(d);
            let vals = match row {
                Some(r) if needs_rows || fetched.contains(&d) || is_tail(d) => {
                    extract_sort_values(&self.spec.sort, id, r, score)
                }
                None if needs_rows => {
                    return Err(Error::Validation(format!(
                        "index executor: window row {id} was not fetched"
                    )))
                }
                _ => self.known_sort_values(id, score),
            };
            entries.push((vals, id.to_string(), row, score));
        }
        if let Some(c) = &self.spec.after {
            entries.retain(|(v, id, _, _)| {
                compare_sort_tuples(v, id, &c.sort_values, &c.last_id, &self.spec.sort)
                    == Ordering::Greater
            });
        }
        let offset = self.spec.offset.unwrap_or(0);
        let end = self.spec.limit.map_or(usize::MAX, |l| offset.saturating_add(l).saturating_add(1));
        let cmp = |a: &(Vec<Value>, String, Option<&RowState>, Option<f64>),
                   b: &(Vec<Value>, String, Option<&RowState>, Option<f64>)| {
            compare_sort_tuples(&a.0, &a.1, &b.0, &b.1, &self.spec.sort)
        };
        if end < entries.len() {
            entries.select_nth_unstable_by(end, cmp);
            entries.truncate(end);
        }
        entries.sort_by(cmp);
        let mut page: Vec<ScoredRow> = Vec::new();
        let mut has_next = false;
        for (vals, id, row, score) in entries.into_iter().skip(offset) {
            if self.spec.limit.is_some_and(|l| page.len() >= l) {
                has_next = true;
                break;
            }
            let row = row.ok_or_else(|| {
                Error::Validation(format!("index executor: page row {id} was not fetched"))
            })?;
            page.push(ScoredRow {
                id,
                row: row.clone(),
                score,
                sort_values: vals,
            });
        }
        let next_cursor = if has_next {
            page.last().map(|last| QueryCursor {
                version: 1,
                model: self.spec.model.clone(),
                binding_hash: query_binding_hash(&self.spec),
                sort_values: last.sort_values.clone(),
                last_id: last.id.clone(),
                score_stats: self.sorts_by_score().then(|| ev.stats.clone()),
                partition_score_stats: BTreeMap::new(),
            })
        } else {
            None
        };
        self.counts.rows_matched = matched_total;
        self.counts.rows_returned = page.len() as u64;
        if self.raw {
            let stats = self.sorts_by_score().then(|| ev.stats.clone());
            self.raw_page = Some(RawPage {
                rows: page,
                matched: matched_total,
                has_next,
                stats,
            });
            return Ok(IndexOutput::Count(matched_total));
        }
        let total = self.spec.include_total.then_some(matched_total as usize);
        let hits = page
            .into_iter()
            .map(|r| materialize_hit(r, self.spec.select.as_deref()))
            .collect();
        Ok(IndexOutput::Query(QueryResult {
            hits,
            total,
            has_next,
            next_cursor,
        }))
    }
}

fn check_cursor(spec: &QuerySpec) -> Result<()> {
    if let Some(cursor) = &spec.after {
        if cursor.model != spec.model || cursor.binding_hash != query_binding_hash(spec) {
            return Err(Error::InvalidQuery(
                "query cursor does not match query model/filter/sort binding".into(),
            ));
        }
    }
    Ok(())
}

fn in_bounds(k: &str, lo: Bound<&str>, hi: Bound<&str>) -> bool {
    let above = match lo {
        Bound::Unbounded => true,
        Bound::Included(l) => k >= l,
        Bound::Excluded(l) => k > l,
    };
    let below = match hi {
        Bound::Unbounded => true,
        Bound::Included(h) => k <= h,
        Bound::Excluded(h) => k < h,
    };
    above && below
}

fn as_str_bound(b: &Bound<String>) -> Bound<&str> {
    match b {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(s) => Bound::Included(s.as_str()),
        Bound::Excluded(s) => Bound::Excluded(s.as_str()),
    }
}

fn merge_fetched(acc: &mut FetchedRow, row: &RowState, id: Option<u64>) {
    match acc {
        None => *acc = Some((row.clone(), id)),
        Some((existing, eid)) => {
            existing.merge_from(row);
            *eid = (*eid).max(id);
        }
    }
}

/// Cost rule between an ordered walk and every candidate for a limited
/// sorted query, ported from the old planner (`OrderFirst` against
/// `CandidateFirstTopK`): with `c` candidates, `m` documents of the model
/// and `k = offset + limit + 1`, the walk expects to pass `k * m / c`
/// documents before it has `k` matches, against `c` for every candidate.
/// Candidates win when `c <= 2k` or `c * c < k * m` (exact, in `u128`).
pub fn order_first_is_cheaper(c: u64, m: u64, k: u64) -> bool {
    if m == 0 {
        return false;
    }
    let (c, k, m) = (u128::from(c), u128::from(k), u128::from(m));
    !(c <= k * 2 || c * c < k * m)
}

fn trailer_request(key: &str, size: u64, trailer_len: usize) -> Result<BlockRequest> {
    let len = trailer_len as u64;
    if size < len + 8 {
        return Err(Error::CorruptSegment(format!(
            "object '{key}' is {size} bytes, too small for a trailer"
        )));
    }
    Ok(BlockRequest {
        key: key.to_string(),
        offset: size - len,
        len,
    })
}

fn add_list(kp: &mut KeyPostings, key: &PostingKey, blocks: &[Arc<IndexBlock>]) -> Result<()> {
    let mut cursor = ListCursor::from_blocks(blocks.iter().map(|b| &**b), key);
    while let Some(p) = cursor.next_posting()? {
        kp.ids.insert(p.doc_id);
        if let Payload::FullText { tf, len_code } = p.payload {
            kp.full_text.push((p.doc_id, tf, len_code));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cls {
    Yes,
    Maybe,
    No,
}

fn side(key: &str, b: &OrdBound, lower: bool) -> Cls {
    match key.cmp(b.key.as_str()) {
        Ordering::Equal if b.check_lossy && ordered_key_is_lossy(key) => Cls::Maybe,
        Ordering::Equal if b.inclusive => Cls::Yes,
        Ordering::Equal => Cls::No,
        Ordering::Greater if lower => Cls::Yes,
        Ordering::Less if !lower => Cls::Yes,
        _ => Cls::No,
    }
}

fn classify(key: &str, lo: Option<&OrdBound>, hi: Option<&OrdBound>) -> Cls {
    let a = lo.map_or(Cls::Yes, |b| side(key, b, true));
    let b = hi.map_or(Cls::Yes, |b| side(key, b, false));
    match (a, b) {
        (Cls::No, _) | (_, Cls::No) => Cls::No,
        (Cls::Maybe, _) | (_, Cls::Maybe) => Cls::Maybe,
        _ => Cls::Yes,
    }
}

/// `(sure, maybe)` of a node (see [`lower`]).
fn eval_node(
    node: &Node,
    leaves: &[(DocSet64, DocSet64)],
    universe: &DocSet64,
) -> (DocSet64, DocSet64) {
    match node {
        Node::All => (universe.clone(), DocSet64::new()),
        Node::Empty => (DocSet64::new(), DocSet64::new()),
        Node::Residual(_) => (DocSet64::new(), universe.clone()),
        Node::Leaf(i) => leaves[*i].clone(),
        Node::And(children) => {
            let mut it = children.iter().map(|c| eval_node(c, leaves, universe));
            let Some((mut sure, m)) = it.next() else {
                return (universe.clone(), DocSet64::new());
            };
            let mut possible = sure.union(&m);
            for (s, m) in it {
                possible = possible.intersect(&s.union(&m));
                sure = sure.intersect(&s);
            }
            let maybe = possible.difference(&sure);
            (sure, maybe)
        }
        Node::Or(children) => {
            let mut sure = DocSet64::new();
            let mut possible = DocSet64::new();
            for c in children {
                let (s, m) = eval_node(c, leaves, universe);
                possible = possible.union(&s).union(&m);
                sure = sure.union(&s);
            }
            let maybe = possible.difference(&sure);
            (sure, maybe)
        }
        Node::Not(c) => {
            let (s, m) = eval_node(c, leaves, universe);
            let sure = universe.difference(&s.union(&m));
            let maybe = m.intersect(universe);
            (sure, maybe)
        }
    }
}

/// Run a hit query over the index of `manifest` in `store`, with in-memory
/// rows `tail` (a thin synchronous driver for native hosts and tests).
pub fn execute_index_query<O: ObjectStore + ?Sized>(
    store: &O,
    schema: &SchemaDescriptor,
    manifest: &Manifest,
    spec: &QuerySpec,
    sync_filter: Option<&SyncFilter>,
    tail: Vec<TailRow>,
    limits: &QueryLimits,
) -> Result<QueryResult> {
    let tail = Tail::from_rows(schema, &spec.model, tail);
    let mut exec = IndexExecution::query(
        schema,
        manifest,
        spec.clone(),
        sync_filter.cloned(),
        tail,
        limits,
        &FooterCache::default(),
    )?;
    exec.run(store)?.into_query()
}

/// Run a grouped aggregate over the index of `manifest` in `store`.
pub fn execute_index_aggregate<O: ObjectStore + ?Sized>(
    store: &O,
    schema: &SchemaDescriptor,
    manifest: &Manifest,
    spec: &QuerySpec,
    sync_filter: Option<&SyncFilter>,
    tail: Vec<TailRow>,
    limits: &QueryLimits,
) -> Result<AggregateResult> {
    let tail = Tail::from_rows(schema, &spec.model, tail);
    let mut exec = IndexExecution::aggregate(
        schema,
        manifest,
        spec.clone(),
        sync_filter.cloned(),
        tail,
        limits,
        &FooterCache::default(),
    )?;
    exec.run(store)?.into_aggregate()
}
