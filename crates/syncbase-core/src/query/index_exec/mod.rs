//! The resumable query executor over the search index (RFC 0003 section 9).
//!
//! [`IndexExecution`] answers a [`QuerySpec`] (hits or a grouped aggregate)
//! from the engine [`Manifest`]: `SBIDX001` index files for postings,
//! `SBSEG001` row segments for rows, and a [`TailRow`] list for every row the
//! index does not hold yet (memtable, overlays, the server's hot WAL). It
//! performs no I/O: [`IndexExecution::step`] returns [`Step::Need`] with byte
//! ranges ([`BlockRequest`]), the host fetches all of them (one round trip)
//! and calls `step` again with the bytes, until [`Step::Done`].
//! [`IndexExecution::run`] is that loop over [`ObjectStore::get_range`].
//!
//! Rounds of a cold query (a warm [`FooterCache`] skips 1, 2 and 5):
//!
//! 1. trailers of the index files that can hold the model's keys, and of the
//!    row segments that can hold its rows (32 bytes each)
//! 2. index footers
//! 3. posting blocks of the filter's lists, the `__del` lists, the caller's
//!    `__sg` lists, and the data blocks of `_id` lookups
//! 4. `__doc` blocks of the documents whose row ids decide the page
//! 5. footers of the row segments holding those rows
//! 6. data blocks of those rows
//!
//! Matching follows today's executor exactly (see [`lower`]); scoring is
//! defined in [`score`] and RFC 0003 section 9.5.

pub mod lower;
pub mod score;

#[cfg(test)]
mod tests;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::index::{
    index_object_key, DocSet64, IndexBlock, IndexFileMeta, IndexFooter, IndexReader, ListCursor,
    Payload, DELETE_INDEX, DOC_INDEX, INDEX_TRAILER_LEN, SYNC_GROUP_INDEX,
};
use crate::manifest::{FieldStats, Manifest, SegmentMeta};
use crate::protocol::SyncFilter;
use crate::query::ast::{QueryCursor, QueryLimits, QuerySpec};
use crate::query::exec::{
    allows_sync_filter, compare_sort_tuples, eval_filter_in, extract_sort_values, fold_aggregate,
    is_after_cursor, materialize_hit, query_binding_hash, AggregateResult, QueryResult, ScoredRow,
};
use crate::schema::{tokenize_full_text_counts, ModelSchema, SchemaDescriptor};
use crate::segment::{
    DocRow, PostingKey, PostingRange, SegmentFooter, SegmentReader, SegmentTrailer, TRAILER_LEN,
};
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState, Value};

use lower::{ordered_key_is_lossy, Leaf, Lowered, Node, OrdBound};
pub use score::ScoreStats;
use score::{doc_score, quantized_len, DocTerm};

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
/// included) and the document id of its flushed version, if it has one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TailRow {
    pub key: RowKey,
    pub row: RowState,
    pub flushed_doc_id: Option<u64>,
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
}

/// What the executor did with documents and rows.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecCounts {
    /// Documents the index proved to match (after delete set and authorization).
    pub sure_docs: u64,
    /// Documents that needed a row check.
    pub maybe_docs: u64,
    /// Documents whose row id was looked up in `__doc`.
    pub docs_resolved: u64,
    /// Rows fetched from segments (documents plus `_id` lookups).
    pub rows_fetched: u64,
    pub tail_rows: u64,
    pub rows_matched: u64,
    pub rows_returned: u64,
}

/// Plan and actual cost of an index execution.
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
            format!("index explain {} ({})", self.model, if self.done { "analyzed" } else { "dry" }),
            format!("  filter:     {}", self.filter),
            format!("  residuals:  {}", if self.residuals.is_empty() { "none".to_string() } else { self.residuals.join("; ") }),
            format!("  universe:   {}", self.needs_universe),
            format!("  scoring:    {}", if self.score_terms.is_empty() { "none".to_string() } else { self.score_terms.join(" ") }),
            format!("  selection:  {}", self.selection),
            format!(
                "  io:         rounds={} requests={} objects={} bytes={} index[trailers={} footers={}/{}B blocks={}/{}B] segments[trailers={} footers={}/{}B data={}/{}B] cache_hits={}",
                io.rounds, io.requests, io.objects, io.bytes, io.index_trailers, io.index_footers,
                io.index_footer_bytes, io.index_blocks, io.index_block_bytes, io.segment_trailers,
                io.segment_footers, io.segment_footer_bytes, io.data_blocks, io.data_block_bytes,
                io.footer_cache_hits
            ),
            format!(
                "  docs:       sure={} maybe={} resolved={} rows_fetched={} tail={} matched={} returned={}",
                c.sure_docs, c.maybe_docs, c.docs_resolved, c.rows_fetched, c.tail_rows, c.rows_matched, c.rows_returned
            ),
        ]
        .join("\n")
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum IndexOutput {
    Query(QueryResult),
    Aggregate(AggregateResult),
}

impl IndexOutput {
    pub fn into_query(self) -> Result<QueryResult> {
        match self {
            IndexOutput::Query(q) => Ok(q),
            IndexOutput::Aggregate(_) => Err(Error::InvalidQuery("not a hit query".into())),
        }
    }

    pub fn into_aggregate(self) -> Result<AggregateResult> {
        match self {
            IndexOutput::Aggregate(a) => Ok(a),
            IndexOutput::Query(_) => Err(Error::InvalidQuery("not an aggregate query".into())),
        }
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
}

/// Postings of one key across every file.
#[derive(Debug, Default)]
struct KeyPostings {
    ids: DocSet64,
    /// `(doc, tf, len_code)` of full-text lists, ascending by doc.
    full_text: Vec<(u64, u32, u8)>,
    /// Summed list counts over the files (document frequency).
    count: u64,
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
}

/// Result of filter evaluation over the index.
struct Evaluated {
    /// Documents that match (delete set and authorization applied).
    sure: DocSet64,
    /// Documents that need a row check.
    maybe: DocSet64,
    /// Score per document of `sure ∪ maybe` (when the filter has text).
    scores: HashMap<u64, f64>,
    stats: ScoreStats,
    /// Tail rows that match, with their scores.
    tail: Vec<(usize, Option<f64>)>,
}

/// Candidates that may reach the page, and what must be fetched for them.
struct Selection {
    /// Index documents in the candidate window.
    window: DocSet64,
    /// Documents whose row ids are needed.
    ids: DocSet64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Query,
    Aggregate,
}

type FetchedRow = Option<(RowState, Option<u64>)>;
/// Distinct tokens of a field with their frequencies, and the field length.
type TokenCounts = (Vec<(String, u32)>, u32);
/// Sort values, row id, row (when fetched) and score of a page candidate.
type RankedEntry = (Vec<Value>, String, Option<RowState>, Option<f64>);

/// A resumable, I/O-free execution of one query or aggregate.
pub struct IndexExecution {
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
    tail: Vec<TailRow>,
    lowered: Lowered,
    cache: FooterCache,

    supplied: HashMap<BlockRequest, Vec<u8>>,
    outstanding: BTreeSet<BlockRequest>,
    missing: BTreeMap<BlockRequest, ReqKind>,
    blocks: HashMap<(String, u64), Arc<IndexBlock>>,
    data: HashMap<(String, u64), Arc<Vec<DocRow>>>,
    objects_seen: BTreeSet<String>,
    cache_hits: BTreeSet<String>,
    io: IoStats,
    counts: ExecCounts,

    postings: Option<Postings>,
    evaluated: Option<Evaluated>,
    selection: Option<Selection>,
    doc_ids: BTreeMap<u64, String>,
    rows: BTreeMap<RowKey, FetchedRow>,
    finished: bool,
    failed: bool,
}

impl IndexExecution {
    /// A hit query. `tail` holds every row of the read view that the index
    /// does not (rows of other models are ignored).
    pub fn query(
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        spec: QuerySpec,
        sync_filter: Option<SyncFilter>,
        tail: Vec<TailRow>,
        limits: &QueryLimits,
        cache: &FooterCache,
    ) -> Result<Self> {
        spec.validate(limits)?;
        if spec.aggregate.is_some() {
            return Err(Error::InvalidQuery(
                "use execute_aggregate for queries with an aggregate specification".into(),
            ));
        }
        if let Some(cursor) = &spec.after {
            if cursor.model != spec.model || cursor.binding_hash != query_binding_hash(&spec) {
                return Err(Error::InvalidQuery(
                    "query cursor does not match query model/filter/sort binding".into(),
                ));
            }
        }
        Self::new(
            Mode::Query,
            schema,
            manifest,
            spec,
            sync_filter,
            tail,
            limits,
            cache,
        )
    }

    /// A grouped aggregate (`spec.aggregate` must be set).
    pub fn aggregate(
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        spec: QuerySpec,
        sync_filter: Option<SyncFilter>,
        tail: Vec<TailRow>,
        limits: &QueryLimits,
        cache: &FooterCache,
    ) -> Result<Self> {
        spec.validate(limits)?;
        if spec.aggregate.is_none() {
            return Err(Error::InvalidQuery(
                "aggregate specification is required".into(),
            ));
        }
        Self::new(
            Mode::Aggregate,
            schema,
            manifest,
            spec,
            sync_filter,
            tail,
            limits,
            cache,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        mode: Mode,
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        spec: QuerySpec,
        sync_filter: Option<SyncFilter>,
        tail: Vec<TailRow>,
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
            .files
            .iter()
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
        let lowered = lower::lower(name, &model, spec.filter.as_ref());
        let tail: Vec<TailRow> = tail
            .into_iter()
            .filter(|t| t.key.model == spec.model)
            .collect();
        Ok(Self {
            mode,
            model_stats: manifest.index.stats.get(name).cloned().unwrap_or_default(),
            model,
            spec,
            sync_filter,
            limits: limits.clone(),
            files,
            segments,
            counts: ExecCounts {
                tail_rows: tail.len() as u64,
                ..ExecCounts::default()
            },
            tail,
            lowered,
            cache: cache.clone(),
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
            selection: None,
            doc_ids: BTreeMap::new(),
            rows: BTreeMap::new(),
            finished: false,
            failed: false,
        })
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
        if self.mode == Mode::Aggregate {
            return "Aggregate(rows of every match)".into();
        }
        let p = self.score_prefix_len();
        let rest: Vec<&str> = self.spec.sort[p..]
            .iter()
            .map(|s| s.field.as_str())
            .collect();
        let window = match self.spec.limit {
            Some(l) => format!("k={}", self.spec.offset.unwrap_or(0) + l + 1),
            None => "all".into(),
        };
        if self.rest_needs_rows() {
            format!("ScoreWindow(prefix={p}, {window}) -> rows for window (sort by {rest:?})")
        } else {
            format!("ScoreWindow(prefix={p}, {window}) -> ids for window, rows for page")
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
            let postings = self.read_postings(&footers)?;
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
                let seg_id = self.segments[i].id.clone();
                let dkey = (seg_id.clone(), entry.offset);
                let rows = match self.data.get(&dkey) {
                    Some(r) => r.clone(),
                    None => {
                        let req = BlockRequest {
                            key: seg_id,
                            offset: entry.offset,
                            len: u64::from(entry.len),
                        };
                        match self.supplied.remove(&req) {
                            Some(bytes) => {
                                let rows = Arc::new(SegmentReader::decode_data_block_with_doc_ids(
                                    &bytes,
                                    entry.crc32,
                                    entry.compressed,
                                    footer.version,
                                )?);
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
                    match &mut acc {
                        None => acc = Some((row.clone(), *id)),
                        Some((existing, eid)) => {
                            existing.merge_from(row);
                            *eid = (*eid).max(*id);
                        }
                    }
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
                reqs.insert(ListReq::Range {
                    index: SYNC_GROUP_INDEX.to_string(),
                    lo: None,
                    hi: None,
                });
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
        let req = BlockRequest {
            key: key.clone(),
            offset: entry.offset,
            len: u64::from(entry.len),
        };
        match self.supplied.remove(&req) {
            Some(bytes) => {
                let blk = Arc::new(IndexReader::decode_block(&bytes, entry)?);
                self.blocks.insert((key, entry.offset), blk.clone());
                Ok(Some(blk))
            }
            None => {
                self.want(req, ReqKind::IndexBlock);
                Ok(None)
            }
        }
    }

    fn read_postings(&mut self, footers: &[Arc<IndexFooter>]) -> Result<Option<Postings>> {
        let reqs = self.list_requests();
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
        Ok(Some(out))
    }

    fn evaluate(&self) -> Result<Evaluated> {
        let model = self.spec.model.as_str();
        let postings = self.postings.as_ref().expect("postings read");
        let key_ids = |k: &PostingKey| postings.ids(k);

        let mut deleted = key_ids(&PostingKey::index(model, DELETE_INDEX, ""));
        for t in &self.tail {
            if let Some(id) = t.flushed_doc_id {
                deleted.insert(id);
            }
        }
        let authorized: Option<DocSet64> = self.sync_filter.as_ref().map(|sf| {
            let mut a = key_ids(&PostingKey::index(model, SYNC_GROUP_INDEX, ""));
            for g in &sf.sync_groups {
                a = a.union(&key_ids(&PostingKey::index(
                    model,
                    SYNC_GROUP_INDEX,
                    g.as_str(),
                )));
            }
            a
        });
        let universe = match &authorized {
            Some(a) => a.clone(),
            None if self.lowered.needs_universe() => {
                let req = ListReq::Range {
                    index: SYNC_GROUP_INDEX.to_string(),
                    lo: None,
                    hi: None,
                };
                let mut u = DocSet64::new();
                for (_, ids) in postings.ranges.get(&req).map(Vec::as_slice).unwrap_or(&[]) {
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

        let stats = self.score_stats(postings);
        let mut scores: HashMap<u64, f64> = HashMap::new();
        if self.lowered.has_text {
            for d in sure.iter().chain(maybe.iter()) {
                scores.insert(d, 0.0);
            }
            // Term by term in scoring order, so each document sums its terms
            // in that order (score.rs).
            for (field, token) in &self.lowered.score_terms {
                let key = PostingKey::index(
                    model,
                    crate::schema::full_text_index_name(field),
                    token.as_str(),
                );
                let Some(kp) = postings.keys.get(&key) else {
                    continue;
                };
                // The same operations as `doc_score`, hoisted per term.
                let fs = stats.field(field);
                let idf = score::idf(stats.df(field, token), fs.docs);
                let avgdl = score::avg_len(fs);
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
        }

        let mut tail = Vec::new();
        for (i, t) in self.tail.iter().enumerate() {
            if t.row.is_deleted() || !allows_sync_filter(&t.row, self.sync_filter.as_ref()) {
                continue;
            }
            if let Some(f) = &self.spec.filter {
                if !eval_filter_in(f, &t.key.id, &t.row, Some(&self.model)) {
                    continue;
                }
            }
            let score = self
                .lowered
                .has_text
                .then(|| self.tail_score(&t.row, &stats));
            tail.push((i, score));
        }
        Ok(Evaluated {
            sure,
            maybe,
            scores,
            stats,
            tail,
        })
    }

    fn score_stats(&self, postings: &Postings) -> ScoreStats {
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
            stats.fields.insert(
                field.clone(),
                self.model_stats.get(field).copied().unwrap_or_default(),
            );
            let key = PostingKey::index(
                self.spec.model.as_str(),
                crate::schema::full_text_index_name(field),
                token.as_str(),
            );
            let df = postings.keys.get(&key).map_or(0, |kp| kp.count);
            stats
                .df
                .entry(field.clone())
                .or_default()
                .insert(token.clone(), df);
        }
        stats
    }

    fn tail_score(&self, row: &RowState, stats: &ScoreStats) -> f64 {
        let mut terms = Vec::new();
        let mut cache: BTreeMap<&str, TokenCounts> = BTreeMap::new();
        for (field, token) in &self.lowered.score_terms {
            let (tokens, len) =
                cache
                    .entry(field.as_str())
                    .or_insert_with(|| match row.scalar_field(field) {
                        Some(Value::String(s)) => tokenize_full_text_counts(s),
                        _ => (Vec::new(), 0),
                    });
            if let Ok(i) = tokens.binary_search_by(|(t, _)| t.as_str().cmp(token)) {
                terms.push((
                    field.as_str(),
                    token.as_str(),
                    tokens[i].1,
                    quantized_len(*len),
                ));
            }
        }
        doc_score(
            terms.into_iter().map(|(field, token, tf, dl)| DocTerm {
                field,
                token,
                tf,
                dl,
            }),
            stats,
        )
    }

    fn leaf_sets(&self, leaf: &Leaf, postings: &Postings) -> Result<(DocSet64, DocSet64)> {
        Ok(match leaf {
            Leaf::Key { key, exact } => {
                let ids = postings
                    .keys
                    .get(key)
                    .map(|k| k.ids.clone())
                    .unwrap_or_default();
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
                let mut sure = DocSet64::new();
                let mut maybe = DocSet64::new();
                for (key, ids) in postings.ranges.get(&req).map(Vec::as_slice).unwrap_or(&[]) {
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

    /// The candidate window: documents whose score prefix is not before the
    /// cursor and not after the k-th smallest prefix among documents that
    /// surely match and surely follow the cursor.
    fn select_window(&self) -> Selection {
        let ev = self.evaluated.as_ref().expect("evaluated");
        let all = ev.sure.union(&ev.maybe);
        if self.mode == Mode::Aggregate {
            return Selection {
                ids: all.clone(),
                window: all,
            };
        }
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
            for &(i, score) in &ev.tail {
                let sr = self.tail_scored(i, score);
                let after = self
                    .spec
                    .after
                    .as_ref()
                    .is_none_or(|c| is_after_cursor(&sr, c, &self.spec.sort));
                if after {
                    definite.push(self.prefix_values(score));
                }
            }
        }
        let theta: Option<Vec<Value>> = if definite.len() >= k {
            definite.sort_by(|a, b| self.cmp_prefix(a, b));
            Some(definite.swap_remove(k - 1))
        } else {
            None
        };
        let in_window = |pv: &[Value]| {
            rel(pv) != Ordering::Less
                && theta
                    .as_ref()
                    .is_none_or(|t| self.cmp_prefix(pv, t) != Ordering::Greater)
        };
        let mut window = DocSet64::new();
        for d in all.iter() {
            if p == 0 || in_window(&self.prefix_values(self.doc_score_value(d))) {
                window.insert(d);
            }
        }
        let mut ids = window.clone();
        if self.spec.include_total {
            ids = ids.union(&ev.maybe);
        }
        Selection { window, ids }
    }

    fn tail_scored(&self, i: usize, score: Option<f64>) -> ScoredRow {
        let t = &self.tail[i];
        ScoredRow {
            id: t.key.id.clone(),
            row: t.row.clone(),
            score,
            sort_values: extract_sort_values(&self.spec.sort, &t.key.id, &t.row, score),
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

    /// Documents whose rows are fetched: every `maybe` document that can
    /// matter, plus the window when the sort needs row values, else the
    /// documents that can reach the page by `(prefix, _id)`.
    fn row_docs(&self) -> Vec<u64> {
        let ev = self.evaluated.as_ref().expect("evaluated");
        let sel = self.selection.as_ref().expect("selected");
        let mut out: BTreeSet<u64> = sel.ids.intersect(&ev.maybe).iter().collect();
        if self.mode == Mode::Aggregate || self.rest_needs_rows() {
            out.extend(sel.window.iter());
            return out.into_iter().collect();
        }
        // Rank sure window documents and matching tail rows by the full sort
        // tuple (score and id are known). Each of the `m` maybe documents of
        // the window that matches moves later rows down by one, so the page
        // `[offset, offset + limit)` lies within ranks `[offset - m, offset +
        // limit)` of this ranking.
        let m = usize::try_from(sel.window.intersect(&ev.maybe).len()).unwrap_or(usize::MAX);
        let offset = self.spec.offset.unwrap_or(0);
        let start = offset.saturating_sub(m);
        let end = self
            .spec
            .limit
            .map_or(usize::MAX, |l| offset.saturating_add(l));
        let mut ranked: Vec<(Vec<Value>, String, Option<u64>)> = Vec::new();
        for d in sel.window.intersect(&ev.sure).iter() {
            let id = self.doc_ids[&d].clone();
            let score = self.doc_score_value(d);
            ranked.push((self.known_sort_values(&id, score), id, Some(d)));
        }
        for &(i, score) in &ev.tail {
            let t = &self.tail[i];
            ranked.push((
                self.known_sort_values(&t.key.id, score),
                t.key.id.clone(),
                None,
            ));
        }
        if let Some(c) = &self.spec.after {
            ranked.retain(|(v, id, _)| {
                compare_sort_tuples(v, id, &c.sort_values, &c.last_id, &self.spec.sort)
                    == Ordering::Greater
            });
        }
        ranked.sort_by(|a, b| compare_sort_tuples(&a.0, &a.1, &b.0, &b.1, &self.spec.sort));
        out.extend(
            ranked
                .into_iter()
                .take(end)
                .skip(start)
                .filter_map(|(_, _, d)| d),
        );
        out.into_iter().collect()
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

    fn finish(&mut self, row_docs: &[u64]) -> Result<IndexOutput> {
        let ev = self.evaluated.as_ref().expect("evaluated");
        let sel = self.selection.as_ref().expect("selected");
        let model = self.spec.model.as_str();
        let fetched: BTreeSet<u64> = row_docs.iter().copied().collect();

        // Documents that match, with their rows when fetched.
        let mut matched_total: u64 = ev.sure.len();
        let mut entries: Vec<(String, Option<RowState>, Option<f64>)> = Vec::new();
        let mut rows_for_agg: Vec<(RowKey, RowState)> = Vec::new();
        for d in sel.window.union(&sel.ids).iter() {
            let is_sure = ev.sure.contains(d);
            let row = if fetched.contains(&d) {
                let id = &self.doc_ids[&d];
                let key = RowKey::new(model, id.as_str());
                match self.rows.get(&key).cloned().flatten() {
                    Some((row, doc)) => {
                        if doc != Some(d) && !row.is_deleted() {
                            return Err(Error::CorruptSegment(format!(
                                "index document {d} names row {key:?}, whose document is {doc:?}"
                            )));
                        }
                        let ok = !row.is_deleted()
                            && allows_sync_filter(&row, self.sync_filter.as_ref())
                            && (is_sure
                                || self.spec.filter.as_ref().is_none_or(|f| {
                                    eval_filter_in(f, id, &row, Some(&self.model))
                                }));
                        if !ok {
                            if is_sure {
                                matched_total -= 1;
                            }
                            continue;
                        }
                        Some(row)
                    }
                    None => {
                        if is_sure {
                            return Err(Error::CorruptSegment(format!(
                                "index document {d} names row {key:?}, which is not stored"
                            )));
                        }
                        continue;
                    }
                }
            } else if is_sure {
                None
            } else {
                // A maybe document outside the fetched set cannot reach the page.
                continue;
            };
            if !is_sure {
                matched_total += 1;
            }
            if !sel.window.contains(d) {
                continue;
            }
            let score = self.doc_score_value(d);
            match self.mode {
                Mode::Aggregate => {
                    let id = self.doc_ids[&d].clone();
                    rows_for_agg
                        .push((RowKey::new(model, id), row.expect("aggregate rows fetched")));
                }
                Mode::Query => {
                    let id = match self.doc_ids.get(&d) {
                        Some(id) => id.clone(),
                        // Outside the ranked part of the window (no id needed).
                        None => continue,
                    };
                    entries.push((id, row, score));
                }
            }
        }
        for &(i, score) in &ev.tail {
            matched_total += 1;
            let t = &self.tail[i];
            match self.mode {
                Mode::Aggregate => rows_for_agg.push((t.key.clone(), t.row.clone())),
                Mode::Query => entries.push((t.key.id.clone(), Some(t.row.clone()), score)),
            }
        }
        if self.mode == Mode::Aggregate {
            rows_for_agg.sort_by(|a, b| a.0.cmp(&b.0));
            let agg = self.spec.aggregate.as_ref().expect("aggregate mode");
            let res = fold_aggregate(&rows_for_agg, agg, &self.limits)?;
            self.counts.rows_matched = matched_total;
            self.counts.rows_returned = res.groups.len() as u64;
            return Ok(IndexOutput::Aggregate(res));
        }

        let needs_rows = self.rest_needs_rows();
        let mut ranked: Vec<RankedEntry> = entries
            .into_iter()
            .map(|(id, row, score)| {
                let vals = match (&row, needs_rows) {
                    (Some(r), _) => extract_sort_values(&self.spec.sort, &id, r, score),
                    (None, false) => self.known_sort_values(&id, score),
                    (None, true) => {
                        unreachable!("window rows are fetched when the sort needs them")
                    }
                };
                (vals, id, row, score)
            })
            .collect();
        if let Some(c) = &self.spec.after {
            ranked.retain(|(v, id, _, _)| {
                compare_sort_tuples(v, id, &c.sort_values, &c.last_id, &self.spec.sort)
                    == Ordering::Greater
            });
        }
        ranked.sort_by(|a, b| compare_sort_tuples(&a.0, &a.1, &b.0, &b.1, &self.spec.sort));
        let offset = self.spec.offset.unwrap_or(0);
        let mut page: Vec<ScoredRow> = Vec::new();
        let mut has_next = false;
        for (vals, id, row, score) in ranked.into_iter().skip(offset) {
            if self.spec.limit.is_some_and(|l| page.len() >= l) {
                has_next = true;
                break;
            }
            let row = row.ok_or_else(|| {
                Error::Validation(format!("index executor: page row {id} was not fetched"))
            })?;
            page.push(ScoredRow {
                id,
                row,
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
            })
        } else {
            None
        };
        self.counts.rows_matched = matched_total;
        self.counts.rows_returned = page.len() as u64;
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
    for b in blocks {
        if let Some(l) = b.list(key) {
            if let Some(c) = l.list_count {
                kp.count += c;
            }
        }
    }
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

/// Run a hit query over the index of `manifest` in `store` (a thin
/// synchronous driver for native callers and tests).
pub fn execute_index_query<O: ObjectStore + ?Sized>(
    store: &O,
    schema: &SchemaDescriptor,
    manifest: &Manifest,
    spec: &QuerySpec,
    sync_filter: Option<&SyncFilter>,
    tail: Vec<TailRow>,
    limits: &QueryLimits,
) -> Result<QueryResult> {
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
