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
//! Rounds of a cold query (a warm [`FooterCache`] skips 1 and 5; footer
//! locations come from the manifest, so no trailer is read):
//!
//! 1. footers of the index files that can hold the model's keys, and of the
//!    row segments that `_id` lookups need
//! 2. posting blocks of the filter's lists, the `__del` lists, the caller's
//!    `__sg` lists, and the data blocks of `_id` lookups
//! 3. only for an ordered walk (below): the `__ord:` list of the sort field
//! 4. `__doc` blocks of the documents whose row ids decide the page
//! 5. footers of the row segments holding those rows
//! 6. data blocks of those rows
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
use std::fmt::Write as _;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, RwLock};

use serde::{Deserialize, Serialize};

use crate::block_cache::{BlockCache, CacheRole, FxBuild};
use crate::block_transform::BlockTransformerRef;
use crate::error::{Error, Result};
use crate::index::{
    index_object_key, DocSet64, IndexBlock, IndexFileMeta, IndexFooter, IndexReader, ListCursor,
    IndexTrailer, Payload, DELETE_INDEX, DOC_INDEX, INDEX_VERSION,
    SYNC_GROUP_INDEX,
};
use crate::layer::MemLayer;
use crate::manifest::{FieldStats, Manifest, SegmentMeta};
use crate::protocol::SyncFilter;
use crate::query::ast::{NullsOrder, QueryCursor, QueryLimits, QuerySpec, SortDirection};
use crate::query::ast::FilterExpr;
use crate::query::canonical::{compound_ordered_prefix, encode_ordered_index_key};
use crate::query::ast::{GroupForm, MeasureKind};
use crate::query::exec::{
    allows_sync_filter, compare_sort_tuples, eval_filter_in, extract_sort_values, fold_aggregate,
    materialize_hit, query_binding_hash, AggregateFold, AggregateResult, QueryResult, ScoredRow,
};
use crate::schema::{
    compound_ordered_index_name, full_text_index_name, ordered_index_name, ModelSchema,
    SchemaDescriptor,
};
use crate::segment::{
    BlockRow, PostingKey, PostingRange, SegmentFooter, SegmentReader, TRAILER_LEN,
};
use crate::storage::ObjectStore;
use crate::value::{RowBytes, RowKey, RowState, Value};

use lower::{ordered_key_is_lossy, Leaf, Lowered, Node, OrdBound};
pub use score::ScoreStats;
use score::quantized_len;

/// Hasher for document ids (internal integers, not attacker-chosen):
/// one multiply, mixing high bits into low ones.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct DocHasher(u64);

impl std::hash::Hasher for DocHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.write_u64(u64::from(b) ^ self.0.rotate_left(8));
        }
    }

    fn write_u64(&mut self, n: u64) {
        let h = (n ^ self.0).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        self.0 = h ^ (h >> 29);
    }
}

/// A map keyed by document id.
pub(crate) type DocMap<V> = HashMap<u64, V, std::hash::BuildHasherDefault<DocHasher>>;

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
    }

    /// Keep only entries of objects `live` names.
    pub fn retain(&mut self, live: &BTreeSet<String>) {
        self.index.retain(|k, _| live.contains(k));
        self.segments.retain(|k, _| live.contains(k));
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
    /// Shared with executions as they start (a snapshot, replaced when a
    /// query decodes a new footer), so a query copies no footer map.
    footers: Mutex<Arc<FooterCache>>,
    index_blocks: StampedCache<u64, Arc<IndexBlock>>,
    doc_rows: RwLock<DocRowCache>,
    flushed_versions: Mutex<FlushedVersions>,
    lists: StampedCache<ListReq, Arc<FileList>>,
    auth: StampedCache<(), Arc<FlushedAuth>>,
    data: Arc<BlockCache>,
    /// Budget of decoded index blocks, in stored block bytes.
    index_block_bytes: usize,
    /// Budget of decoded lists (approximate bytes).
    list_bytes: usize,
    /// [`Self::pooled`]: the budget of all three, of which data blocks get
    /// what index blocks and lists do not use.
    pool_bytes: Option<usize>,
}

/// The caches an execution reads through: an engine's (borrowed for the
/// query), or a host's that outlive it (the server query path keeps one
/// [`ReadCaches`] for every storage root it reads, across requests).
#[derive(Debug, Clone)]
enum SharedCaches<'t> {
    Borrowed(&'t ReadCaches),
    Owned(Arc<ReadCaches>),
}

impl std::ops::Deref for SharedCaches<'_> {
    type Target = ReadCaches;

    fn deref(&self) -> &ReadCaches {
        match self {
            SharedCaches::Borrowed(c) => c,
            SharedCaches::Owned(c) => c,
        }
    }
}

/// Entries of immutable objects by object key and a key within it (lists
/// per file and request, blocks per file and offset), within a weight
/// budget, least recently used out first. A hit takes the read lock and
/// stamps its entry with the cache's clock, so concurrent queries neither
/// wait on each other nor reorder anything; an insert over the budget drops
/// the entries with the oldest stamps, down to 7/8 of the budget so the
/// next inserts do not each pay for a pass.
#[derive(Debug)]
struct StampedCache<Q, V> {
    inner: RwLock<Stamped<Q, V>>,
    clock: AtomicU64,
}

impl<Q, V> Default for StampedCache<Q, V> {
    fn default() -> Self {
        Self {
            inner: RwLock::new(Stamped::default()),
            clock: AtomicU64::new(0),
        }
    }
}

type StampedEntry<V> = (V, usize, AtomicU64);

#[derive(Debug)]
struct Stamped<Q, V> {
    entries: HashMap<String, HashMap<Q, StampedEntry<V>, FxBuild>, FxBuild>,
    weight: usize,
}

impl<Q, V> Default for Stamped<Q, V> {
    fn default() -> Self {
        Self {
            entries: HashMap::default(),
            weight: 0,
        }
    }
}

impl<Q: std::hash::Hash + Eq + Clone, V: Clone> StampedCache<Q, V> {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, Stamped<Q, V>> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    fn get(&self, object: &str, q: &Q) -> Option<V> {
        let c = self.read();
        let (v, _, used) = c.entries.get(object)?.get(q)?;
        used.store(self.clock.fetch_add(1, AtomicOrdering::Relaxed), AtomicOrdering::Relaxed);
        Some(v.clone())
    }

    fn weight(&self) -> usize {
        self.read().weight
    }

    /// Keep `v` (weighing `w`) within `budget`.
    fn insert(&self, object: &str, q: &Q, v: V, w: usize, budget: usize) {
        let mut c = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let tick = self.clock.fetch_add(1, AtomicOrdering::Relaxed);
        let per_object = match c.entries.get_mut(object) {
            Some(m) => m,
            None => c.entries.entry(object.to_string()).or_default(),
        };
        let old = per_object.insert(q.clone(), (v, w, AtomicU64::new(tick))).map_or(0, |e| e.1);
        c.weight = c.weight - old + w;
        if c.weight <= budget {
            return;
        }
        // The stamp below which entries go: the oldest first, until 7/8 of
        // the budget is left.
        let mut stamps: Vec<(u64, usize)> = c
            .entries
            .values()
            .flat_map(|m| m.values().map(|(_, w, used)| (used.load(AtomicOrdering::Relaxed), *w)))
            .collect();
        stamps.sort_unstable();
        let target = budget - budget / 8;
        let mut left = c.weight;
        let mut cutoff = None;
        for (stamp, w) in stamps {
            if left <= target {
                break;
            }
            left -= w;
            cutoff = Some(stamp);
        }
        let Some(cutoff) = cutoff else {
            return;
        };
        let mut freed = 0;
        c.entries.retain(|_, m| {
            m.retain(|_, (_, w, used)| {
                let keep = used.load(AtomicOrdering::Relaxed) > cutoff;
                if !keep {
                    freed += *w;
                }
                keep
            });
            !m.is_empty()
        });
        c.weight -= freed;
    }
}

/// Budget of decoded lists per engine (approximate bytes).
pub const LIST_CACHE_BYTES: usize = 8 << 20;

/// What the index files of a manifest say about deletes and authorization
/// for one caller: the union over the files of the `__del` list, and of the
/// `__sg` lists of the caller's groups. Every query needs both, and merging
/// them (one list per group and file) costs more than most queries do.
#[derive(Debug)]
struct FlushedAuth {
    deleted: DocSet64,
    /// `None` without a sync filter (trusted callers).
    authorized: Option<DocSet64>,
}

impl FlushedAuth {
    fn weight(&self) -> usize {
        64 + 2 * (self.deleted.len() + self.authorized.as_ref().map_or(0, DocSet64::len)) as usize
    }
}

/// The flushed document id and full-text lengths of rows an overlay holds
/// over flushed rows the memtable does not hold (RFC 0003 section 9.4), so
/// a query masks them without a point read per overlay row. Valid for one
/// flushed state: the manifest's segments and index files (both immutable
/// objects, so their ids name the state, the schema of the index included);
/// any other state empties it.
#[derive(Debug, Default)]
pub(crate) struct FlushedVersions {
    state: Vec<String>,
    pub(crate) rows: FlushedVersionMap,
    /// What a view's overlays add to its masks, per model and layer versions
    /// (memtable first): the last few views queried.
    pub(crate) views: Vec<(String, Vec<u64>, OverlayMasks)>,
}

/// Per row, its live flushed version: document id and full-text lengths
/// (`None`: no live flushed version).
pub(crate) type FlushedVersionMap = HashMap<RowKey, Option<(u64, BTreeMap<String, u32>)>>;

/// A file's list: decoded (from the engine's cache) or its blocks.
type ListSource = std::result::Result<Arc<FileList>, Vec<Arc<IndexBlock>>>;

/// A page entry: row id, row (when fetched), score and sort values.
type PageRow<'a> = (&'a str, Option<RowRef<'a>>, Option<f64>, Option<Vec<Value>>);

/// A row where a query finds it: borrowed from a decoded data block, or a
/// tail layer's encoded row ([`RowBytes`]), decoded only when read (RFC 0004
/// section 10.11: a query decodes the in-memory rows of its page, not every
/// row it ranks).
#[derive(Clone, Copy, Debug)]
pub(crate) enum RowRef<'a> {
    Decoded(&'a RowState),
    Encoded(&'a RowBytes),
}

impl<'a> RowRef<'a> {
    /// The row, borrowed when it is decoded already.
    pub(crate) fn row(self) -> std::borrow::Cow<'a, RowState> {
        match self {
            RowRef::Decoded(r) => std::borrow::Cow::Borrowed(r),
            RowRef::Encoded(b) => std::borrow::Cow::Owned(b.decode()),
        }
    }

    pub(crate) fn to_row(self) -> RowState {
        self.row().into_owned()
    }

    pub(crate) fn is_deleted(self) -> bool {
        match self {
            RowRef::Decoded(r) => r.is_deleted(),
            RowRef::Encoded(b) => b.is_deleted(),
        }
    }

    /// [`allows_sync_filter`] without decoding the row.
    fn allows(self, filter: Option<&SyncFilter>) -> bool {
        match (self, filter) {
            (_, None) => true,
            (RowRef::Decoded(r), f) => allows_sync_filter(r, f),
            (RowRef::Encoded(b), Some(f)) => b.allows_sync_groups(f),
        }
    }

    /// The row in the row codec ([`RowState::encode`]).
    pub(crate) fn encode(self, w: &mut crate::codec::BinWriter) {
        match self {
            RowRef::Decoded(r) => r.encode(w),
            RowRef::Encoded(b) => w.write_raw(b.as_bytes()),
        }
    }
}

/// Flushed documents (and their full-text statistics) a view's overlays
/// supersede beyond the memtable's.
#[derive(Debug, Clone, Default)]
pub(crate) struct OverlayMasks {
    pub(crate) ids: DocSet64,
    pub(crate) stats: BTreeMap<String, FieldStats>,
}

/// Views whose [`OverlayMasks`] an engine keeps.
pub(crate) const OVERLAY_MASK_VIEWS: usize = 8;

/// Most overlay rows whose flushed versions an engine keeps.
const FLUSHED_VERSIONS_ENTRIES: usize = 1 << 16;

/// Row ids resolved through `__doc`, per index file (immutable, so never
/// stale). Bounded by [`DOC_ROW_CACHE_ENTRIES`]: past it the files not
/// touched most recently are dropped whole.
#[derive(Debug, Default)]
struct DocRowCache {
    /// Each file's table and when it was last used.
    files: HashMap<String, (Arc<DocIdTable>, AtomicU64), FxBuild>,
    entries: usize,
    tick: AtomicU64,
}

/// Row ids of documents of one model in one index file, ascending by
/// document: shared by every query (an execution holds the table, not a
/// copy of the ids it needs), replaced whole when a query resolves more.
#[derive(Debug, Default)]
pub(crate) struct DocIdTable {
    docs: Vec<u64>,
    /// End of each document's row id in `bytes`.
    ends: Vec<u32>,
    bytes: String,
    /// Positions where a run of ascending row ids starts (a flush numbers
    /// its rows in key order, so a file's table is a few such runs).
    runs: Vec<usize>,
}

impl DocIdTable {
    fn len(&self) -> usize {
        self.docs.len()
    }

    /// Row id at position `i`.
    fn id(&self, i: usize) -> &str {
        let start = if i == 0 { 0 } else { self.ends[i - 1] as usize };
        &self.bytes[start..self.ends[i] as usize]
    }

    /// Whether the table holds `doc`, searching from position `from` on
    /// (for ascending lookups); the position reached is written back.
    fn seek(&self, from: &mut usize, doc: u64) -> bool {
        let (Some(&first), Some(&last)) = (self.docs.first(), self.docs.last()) else {
            return false;
        };
        if last - first + 1 == self.docs.len() as u64 {
            // Every document of its span (the usual table): no search.
            if doc < first || doc > last {
                return false;
            }
            *from = (doc - first) as usize;
            return true;
        }
        *from = gallop(&self.docs, *from, doc);
        self.docs.get(*from) == Some(&doc)
    }

    fn find(&self, doc: u64) -> Option<&str> {
        let mut at = 0;
        self.seek(&mut at, doc).then(|| self.id(at))
    }

    /// This table with `rows` (ascending by document) added; ids it holds
    /// already are kept.
    fn merged(&self, rows: &[(u64, &str)]) -> Self {
        let mut out = Self {
            docs: Vec::with_capacity(self.len() + rows.len()),
            ends: Vec::with_capacity(self.len() + rows.len()),
            bytes: String::with_capacity(self.bytes.len() + rows.iter().map(|r| r.1.len()).sum::<usize>()),
            runs: Vec::new(),
        };
        let push = |out: &mut Self, doc: u64, id: &str| {
            if out.docs.last() == Some(&doc) {
                return;
            }
            out.docs.push(doc);
            out.bytes.push_str(id);
            out.ends.push(out.bytes.len() as u32);
        };
        let (mut i, mut j) = (0, 0);
        while i < self.len() || j < rows.len() {
            let take_old = j == rows.len() || (i < self.len() && self.docs[i] <= rows[j].0);
            if take_old {
                if j < rows.len() && self.docs[i] == rows[j].0 {
                    j += 1;
                }
                push(&mut out, self.docs[i], self.id(i));
                i += 1;
            } else {
                push(&mut out, rows[j].0, rows[j].1);
                j += 1;
            }
        }
        out.runs = (0..out.len()).filter(|&i| i == 0 || out.id(i - 1) >= out.id(i)).collect();
        out
    }

    /// Index in `runs` of the run holding position `i`.
    fn run_of(&self, i: usize) -> usize {
        self.runs.partition_point(|&r| r <= i) - 1
    }
}

/// Where a flushed document's row id is: in a shared table (index in
/// `doc_tables`, position), found another way (a tail row, or resolved by
/// this execution), or not resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DocLoc {
    Table(usize, usize),
    Elsewhere,
    Missing,
}

/// Key of the resolved row ids of `model` in index file `id`: document ids
/// are allocated per model, so one file maps each id once per model.
fn doc_rows_key(id: &str, model: &str) -> String {
    format!("{}\x1f{model}", index_object_key(id))
}

/// Most resolved row ids an engine keeps (about 14 MB of 16-byte ids).
pub const DOC_ROW_CACHE_ENTRIES: usize = 1 << 19;

/// Budget of decoded index blocks per engine, in stored block bytes.
pub const INDEX_BLOCK_CACHE_BYTES: usize = 16 << 20;

impl ReadCaches {
    pub fn new(data: Arc<BlockCache>) -> Self {
        Self::with_budgets(data, INDEX_BLOCK_CACHE_BYTES, LIST_CACHE_BYTES)
    }

    /// Caches with their own budgets for decoded index blocks (stored block
    /// bytes) and decoded lists (approximate bytes); `data` has its own.
    pub fn with_budgets(data: Arc<BlockCache>, index_block_bytes: usize, list_bytes: usize) -> Self {
        Self {
            footers: Mutex::new(Arc::new(FooterCache::default())),
            index_blocks: StampedCache::default(),
            doc_rows: RwLock::new(DocRowCache::default()),
            flushed_versions: Mutex::new(FlushedVersions::default()),
            lists: StampedCache::default(),
            auth: StampedCache::default(),
            data,
            index_block_bytes,
            list_bytes,
            pool_bytes: None,
        }
    }

    /// Caches within one budget of `bytes`: decoded index blocks and decoded
    /// lists take up to a quarter each, and decoded data blocks whatever they
    /// leave (at least a quarter, all of it while they are empty). Scattered
    /// row reads of a large store need every data block they can keep, while
    /// the lists of its queries often take far less than their share.
    pub fn pooled(bytes: usize) -> Self {
        Self {
            pool_bytes: Some(bytes),
            ..Self::with_budgets(Arc::new(BlockCache::new(bytes)), bytes / 4, bytes / 4)
        }
    }

    /// Give data blocks what the other caches leave of the pool.
    fn rebalance(&self) {
        let Some(pool) = self.pool_bytes else {
            return;
        };
        let used = self.index_blocks.weight() + self.lists.weight() + self.auth.weight();
        self.data.set_budget(pool.saturating_sub(used));
    }

    pub fn data(&self) -> &Arc<BlockCache> {
        &self.data
    }

    fn footers(&self) -> Arc<FooterCache> {
        self.footers.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn keep_footers(&self, from: &FooterCache, manifest: &Manifest) {
        let mut shared = self.footers.lock().unwrap_or_else(|e| e.into_inner());
        let f = Arc::make_mut(&mut shared);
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

    /// The footer of an index file a job just wrote (RFC 0004 section 10.13), so the first
    /// query after it publishes does not read it.
    pub(crate) fn keep_index_footer(&self, key: &str, footer: Arc<IndexFooter>) {
        let mut f = self.footers.lock().unwrap_or_else(|e| e.into_inner());
        Arc::make_mut(&mut f).index.insert(key.to_string(), footer);
    }

    /// The flushed versions of overlay rows for the flushed state of
    /// `manifest` (emptied when it changed or grew past its bound).
    pub(crate) fn flushed_versions(&self, manifest: &Manifest) -> std::sync::MutexGuard<'_, FlushedVersions> {
        let mut c = self.flushed_versions.lock().unwrap_or_else(|e| e.into_inner());
        let state = || {
            manifest
                .segments
                .iter()
                .map(|s| s.id.as_str())
                .chain(manifest.index.files().map(|f| f.id.as_str()))
        };
        if !state().eq(c.state.iter().map(String::as_str))
            || c.rows.len() > FLUSHED_VERSIONS_ENTRIES
        {
            c.state = state().map(str::to_string).collect();
            c.rows.clear();
            c.views.clear();
        }
        c
    }

    /// The resolved row ids of each of `files` that has any.
    fn doc_id_tables(&self, files: &[String]) -> Vec<Option<Arc<DocIdTable>>> {
        let c = self.doc_rows.read().unwrap_or_else(|e| e.into_inner());
        let tick = c.tick.fetch_add(1, AtomicOrdering::Relaxed);
        files
            .iter()
            .map(|name| {
                c.files.get(name.as_str()).map(|(t, used)| {
                    used.store(tick, AtomicOrdering::Relaxed);
                    t.clone()
                })
            })
            .collect()
    }

    /// Add `rows` (ascending by document) to the resolved row ids of `file`.
    fn keep_doc_rows(&self, file: &str, rows: &[(u64, &str)]) {
        if rows.is_empty() {
            return;
        }
        let mut c = self.doc_rows.write().unwrap_or_else(|e| e.into_inner());
        let tick = c.tick.fetch_add(1, AtomicOrdering::Relaxed);
        let entry = c.files.entry(file.to_string()).or_default();
        entry.1 = AtomicU64::new(tick);
        let before = entry.0.len();
        entry.0 = Arc::new(entry.0.merged(rows));
        let added = entry.0.len() - before;
        c.entries += added;
        while c.entries > DOC_ROW_CACHE_ENTRIES && c.files.len() > 1 {
            let Some(oldest) = c
                .files
                .iter()
                .filter(|(k, _)| k.as_str() != file)
                .min_by_key(|(_, (_, used))| used.load(AtomicOrdering::Relaxed))
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some((ids, _)) = c.files.remove(&oldest) {
                c.entries -= ids.len();
            }
        }
        if c.entries > DOC_ROW_CACHE_ENTRIES {
            c.files.clear();
            c.entries = 0;
        }
    }

    fn list(&self, file: &str, req: &ListReq) -> Option<Arc<FileList>> {
        self.lists.get(file, req)
    }

    fn keep_list(&self, file: &str, req: &ListReq, list: Arc<FileList>) {
        let w = list.weight();
        if w > self.list_bytes / 4 {
            return;
        }
        self.lists.insert(file, req, list, w, self.list_bytes);
        self.rebalance();
    }

    fn auth(&self, key: &str) -> Option<Arc<FlushedAuth>> {
        self.auth.get(key, &())
    }

    /// Kept within the budget of decoded lists (on top of the lists).
    fn keep_auth(&self, key: String, auth: Arc<FlushedAuth>) {
        let w = auth.weight() + key.len();
        if w > self.list_bytes / 4 {
            return;
        }
        self.auth.insert(&key, &(), auth, w, self.list_bytes);
        self.rebalance();
    }

    fn index_block(&self, key: &str, offset: u64) -> Option<Arc<IndexBlock>> {
        self.index_blocks.get(key, &offset)
    }

    fn keep_index_block(&self, key: &str, offset: u64, blk: Arc<IndexBlock>, size: usize) {
        if size > self.index_block_bytes {
            return;
        }
        self.index_blocks.insert(key, &offset, blk, size, self.index_block_bytes);
        self.rebalance();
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
    pub index_footers: u64,
    pub index_footer_bytes: u64,
    pub index_blocks: u64,
    pub index_block_bytes: u64,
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
                "  io:         rounds={} requests={} objects={} bytes={} index[footers={}/{}B blocks={}/{}B] segments[footers={}/{}B data={}/{}B] cache_hits={} block_cache_hits={}",
                io.rounds, io.requests, io.objects, io.bytes, io.index_footers,
                io.index_footer_bytes, io.index_blocks, io.index_block_bytes,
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
type PageEntry<'r> = (Vec<Value>, String, Option<RowRef<'r>>, Option<f64>);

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
    IndexFooter,
    IndexBlock,
    SegmentFooter,
    DataBlock,
}

/// A list the executor reads from every index file that can hold it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum ListReq {
    Key(PostingKey),
    /// Every key of `(model, index)` with `lo <= key <= hi` (bounds inclusive;
    /// exclusivity is decided per key). The model is part of the request
    /// because the engine's list cache is keyed by (file, request), and one
    /// index file holds the lists of every model.
    Range {
        model: String,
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

    fn whole(model: &str, index: &str) -> Self {
        ListReq::Range {
            model: model.to_string(),
            index: index.to_string(),
            lo: None,
            hi: None,
        }
    }
}

/// One list request decoded from one index file (cached per file).
#[derive(Debug)]
enum FileList {
    Key(KeyPostings),
    /// `(key, ids)` in key order.
    Range(RangeList),
}

impl FileList {
    /// Approximate decoded size, for the cache budget.
    fn weight(&self) -> usize {
        match self {
            FileList::Key(k) => 64 + 2 * k.ids.len() as usize + 16 * k.full_text.len(),
            FileList::Range(r) => r.weight(),
        }
    }
}

/// Most documents a key of a [`RangeList`] keeps inline.
const RANGE_INLINE_DOCS: usize = 16;

/// The `(key, ids)` lists of a range request in one file, in key order,
/// without an allocation per key: keys share one buffer, and the few ids of
/// a key (an ordered list's key usually names one document) share one
/// vector. Keys with more ids keep them as a set.
#[derive(Debug, Default)]
struct RangeList {
    keys: String,
    /// Per key: end of the key in `keys`, end of its inline ids in `docs`,
    /// and its set in `sets` (`u32::MAX`: inline).
    entries: Vec<(u32, u32, u32)>,
    docs: Vec<u64>,
    sets: Vec<DocSet64>,
}

/// The ids of one key of a [`RangeList`].
#[derive(Debug, Clone, Copy)]
enum KeyIds<'a> {
    /// Ascending.
    Few(&'a [u64]),
    Set(&'a DocSet64),
}

impl<'a> KeyIds<'a> {
    fn is_empty(&self) -> bool {
        match self {
            KeyIds::Few(d) => d.is_empty(),
            KeyIds::Set(s) => s.is_empty(),
        }
    }

    fn add_to(&self, out: &mut DocSet64) {
        match self {
            KeyIds::Few(d) => {
                for &id in *d {
                    out.insert(id);
                }
            }
            KeyIds::Set(s) => out.union_with(s),
        }
    }

    fn intersect_len(&self, other: &DocSet64) -> u64 {
        match self {
            KeyIds::Few(d) => d.iter().filter(|&&id| other.contains(id)).count() as u64,
            KeyIds::Set(s) => s.intersect_len(other),
        }
    }

    fn to_set(self) -> std::borrow::Cow<'a, DocSet64> {
        match self {
            KeyIds::Few(d) => std::borrow::Cow::Owned(d.iter().copied().collect()),
            KeyIds::Set(s) => std::borrow::Cow::Borrowed(s),
        }
    }
}

impl RangeList {
    /// One key and its ids.
    fn single(key: &str, ids: DocSet64) -> Self {
        let mut r = Self::default();
        r.keys.push_str(key);
        r.sets.push(ids);
        r.entries.push((r.keys.len() as u32, 0, 0));
        r
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn key(&self, i: usize) -> &str {
        let start = if i == 0 { 0 } else { self.entries[i - 1].0 as usize };
        &self.keys[start..self.entries[i].0 as usize]
    }

    fn ids(&self, i: usize) -> KeyIds<'_> {
        let (_, end, set) = self.entries[i];
        if set != u32::MAX {
            return KeyIds::Set(&self.sets[set as usize]);
        }
        let start = if i == 0 { 0 } else { self.entries[i - 1].1 as usize };
        KeyIds::Few(&self.docs[start..end as usize])
    }

    fn iter(&self) -> impl DoubleEndedIterator<Item = (&str, KeyIds<'_>)> + '_ {
        (0..self.len()).map(|i| (self.key(i), self.ids(i)))
    }

    /// Add `ids` (ascending) under `key`: the last key when equal (a list
    /// continued in the next block), else a new key after it.
    fn push(&mut self, key: &str, ids: &[u64]) {
        let continued = self.len() > 0 && self.key(self.len() - 1) == key;
        if !continued {
            self.keys.push_str(key);
            self.entries.push((self.keys.len() as u32, self.docs.len() as u32, u32::MAX));
        }
        let last = self.entries.last_mut().expect("pushed");
        if last.2 != u32::MAX {
            let set = &mut self.sets[last.2 as usize];
            for &id in ids {
                set.insert(id);
            }
            return;
        }
        let start = if self.entries.len() == 1 { 0 } else { self.entries[self.entries.len() - 2].1 as usize };
        self.docs.extend_from_slice(ids);
        if continued {
            // A continued list's ids join its earlier ones.
            let mut all = self.docs.split_off(start);
            all.sort_unstable();
            all.dedup();
            self.docs.extend(all);
        }
        let last = self.entries.last_mut().expect("pushed");
        if self.docs.len() - start > RANGE_INLINE_DOCS {
            let set: DocSet64 = self.docs.drain(start..).collect();
            last.2 = self.sets.len() as u32;
            self.sets.push(set);
        }
        last.1 = self.docs.len() as u32;
    }

    /// Approximate decoded size, for the cache budget.
    fn weight(&self) -> usize {
        64 + self.keys.len()
            + 12 * self.entries.len()
            + 8 * self.docs.len()
            + self.sets.iter().map(|s| 64 + 2 * s.len() as usize).sum::<usize>()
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
    /// Per range request: the list of each index file, `(key, ids)` in key
    /// order (shared with the engine's list cache, never copied; a key may
    /// appear in several files).
    ranges: BTreeMap<ListReq, Vec<Arc<FileList>>>,
}

impl Postings {
    fn ids(&self, key: &PostingKey) -> DocSet64 {
        self.keys
            .get(key)
            .map(|k| k.ids.clone())
            .unwrap_or_default()
    }

    /// Every `(key, ids)` of a range request, file by file (unmerged).
    fn range<'a>(&'a self, req: &ListReq) -> impl Iterator<Item = (&'a str, KeyIds<'a>)> + 'a {
        self.ranges
            .get(req)
            .into_iter()
            .flatten()
            .filter_map(|l| match &**l {
                FileList::Range(v) => Some(v.iter()),
                FileList::Key(_) => None,
            })
            .flatten()
    }
}

/// An ordered walk over a compound index's ordered list
/// (`__ordx:<index>`): equality on its leading fields picks the key range
/// `[lo, hi)`, in which keys sort by the index's last field, the query's
/// primary sort field. The walk sees each key without the prefix.
#[derive(Debug, Clone)]
struct CompoundWalk {
    index: String,
    lo: String,
    hi: String,
}

/// The compound walk of a sorted query, if a compound index of `model` has
/// the primary sort field last and the rest bound by top-level equalities.
fn compound_walk(model: &ModelSchema, spec: &QuerySpec) -> Option<CompoundWalk> {
    let primary = spec.sort.first()?;
    if primary.field == "_score" || primary.field == "_id" {
        return None;
    }
    let clauses: Vec<&FilterExpr> = match spec.filter.as_ref()? {
        FilterExpr::And { clauses } => clauses.iter().collect(),
        f => vec![f],
    };
    let eq = |field: &str| {
        clauses.iter().find_map(|c| match c {
            FilterExpr::Eq { field: f, value } if f == field && !matches!(value, Value::Null) => Some(value),
            _ => None,
        })
    };
    let mut best: Option<CompoundWalk> = None;
    let mut best_len = 0;
    for idx in &model.indexes {
        let n = idx.fields.len();
        if n < 2 || idx.fields[n - 1] != primary.field || n - 1 <= best_len {
            continue;
        }
        let Some(values) = idx.fields[..n - 1].iter().map(|f| eq(f)).collect::<Option<Vec<&Value>>>() else {
            continue;
        };
        let Some((lo, hi)) = compound_ordered_prefix(&values) else {
            continue;
        };
        best_len = n - 1;
        best = Some(CompoundWalk {
            index: compound_ordered_index_name(&idx.name),
            lo,
            hi,
        });
    }
    best
}

/// Result of filter evaluation.
struct Evaluated {
    /// Documents that match (delete set and authorization applied), flushed
    /// and tail.
    sure: DocSet64,
    /// Flushed documents that need a row check.
    maybe: DocSet64,
    /// Score per candidate (when the filter has text).
    scores: DocScores,
    stats: ScoreStats,
}

/// The score of every candidate (`sure` and `maybe`), ascending by document.
#[derive(Debug, Default)]
struct DocScores {
    docs: Vec<u64>,
    scores: Vec<f64>,
}

impl DocScores {
    fn get(&self, doc: u64) -> Option<f64> {
        self.docs.binary_search(&doc).ok().map(|i| self.scores[i])
    }

    fn get_mut(&mut self, doc: u64) -> Option<&mut f64> {
        self.docs.binary_search(&doc).ok().map(|i| &mut self.scores[i])
    }

    fn iter(&self) -> impl Iterator<Item = (u64, f64)> + '_ {
        self.docs.iter().copied().zip(self.scores.iter().copied())
    }
}

/// The `keep` smallest of `items` by `cmp`, sorted: a bounded selection
/// (candidates past the `keep`-th smallest so far are dropped at once)
/// instead of a sort of every item.
fn smallest<T>(items: impl IntoIterator<Item = T>, keep: usize, cmp: impl Fn(&T, &T) -> Ordering) -> Vec<T> {
    let mut out = Vec::new();
    if keep == 0 {
        return out;
    }
    let cap = keep.saturating_mul(2).max(keep.saturating_add(64));
    // Whether `out[keep - 1]` is the `keep`-th smallest so far.
    let mut bounded = false;
    for x in items {
        if bounded && cmp(&x, &out[keep - 1]) != Ordering::Less {
            continue;
        }
        out.push(x);
        if out.len() >= cap {
            out.select_nth_unstable_by(keep - 1, &cmp);
            out.truncate(keep);
            bounded = true;
        }
    }
    if out.len() > keep {
        out.select_nth_unstable_by(keep - 1, &cmp);
        out.truncate(keep);
    }
    out.sort_by(&cmp);
    out
}

/// The first position at or after `from` of ascending `docs` whose document
/// is not below `doc` (an exponential search, for merging ascending lists).
fn gallop(docs: &[u64], from: usize, doc: u64) -> usize {
    // Nearby first (a merge of lists of similar density steps a few places).
    let near = docs.len().min(from + 16);
    let mut lo = from;
    while lo < near && docs[lo] < doc {
        lo += 1;
    }
    if lo < near || lo == docs.len() {
        return lo;
    }
    let mut hi = lo;
    let mut step = 1;
    while hi < docs.len() && docs[hi] < doc {
        lo = hi + 1;
        hi += step;
        step *= 2;
    }
    let hi = hi.min(docs.len());
    lo + docs[lo..hi].partition_point(|&d| d < doc)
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
    /// An ordered walk whose page needs no row values to be ordered: the
    /// rank of each window document's group in walk order, and the rank of
    /// the cursor's group if the window holds it (see `select_ordered`).
    ranks: Option<(DocMap<u32>, Option<u32>)>,
}

/// A document ordered by what is known without its row.
struct Known<'s> {
    doc: u64,
    id: &'s str,
    /// Group rank of a ranked ordered walk, else 0.
    rank: u32,
    score: Option<f64>,
}

/// Rows to fetch, and the documents that can reach a hit query's page.
struct RowPlan {
    /// Flushed documents whose rows are fetched.
    rows: Vec<u64>,
    /// Surely matching window documents ranked within the first
    /// `offset + limit + 1` (by values known without rows); `None` when every
    /// window document is ranked with its row.
    candidates: Option<DocSet64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Mode {
    Query,
    Count,
    Aggregate,
    Scan(ScanSpec),
    ScanCount(ScanSpec),
}

/// The flushed state of a row: nothing stored, one version borrowed from
/// its cached data block (the common case: no copy, decoded when read), or
/// several versions merged (the largest document id wins).
#[derive(Debug, Clone, Default)]
enum Fetched {
    #[default]
    Missing,
    Block(Arc<Vec<BlockRow>>, usize),
    Merged(Box<RowState>, Option<u64>),
}

impl Fetched {
    fn get(&self) -> Option<(RowRef<'_>, Option<u64>)> {
        match self {
            Fetched::Missing => None,
            Fetched::Block(rows, i) => rows.get(*i).map(|(_, r, d)| (RowRef::Encoded(r), *d)),
            Fetched::Merged(r, d) => Some((RowRef::Decoded(r), *d)),
        }
    }

    /// Add version `i` of `rows`.
    fn add(&mut self, rows: &Arc<Vec<BlockRow>>, i: usize) {
        let (_, row, id) = &rows[i];
        match self {
            Fetched::Missing => *self = Fetched::Block(rows.clone(), i),
            Fetched::Block(prev, j) => {
                let (_, first, first_id) = &prev[*j];
                let mut merged = first.decode();
                merged.merge_from(&row.decode());
                *self = Fetched::Merged(Box::new(merged), (*first_id).max(*id));
            }
            Fetched::Merged(existing, eid) => {
                existing.merge_from(&row.decode());
                *eid = (*eid).max(*id);
            }
        }
    }
}

/// A layer of a [`Tail`], borrowed from an engine or shared with the
/// [`HostTail`] it is a snapshot of.
enum LayerRef<'t> {
    Borrowed(&'t MemLayer),
    Shared(Arc<MemLayer>),
}

impl LayerRef<'_> {
    fn get(&self) -> &MemLayer {
        match self {
            LayerRef::Borrowed(l) => l,
            LayerRef::Shared(l) => l,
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
        HostTail::new(schema, model, rows).tail()
    }

    fn layer(&self, i: usize) -> &MemLayer {
        self.layers[i].get()
    }
}

/// The rows of one model a host collected (the server's unflushed rows),
/// indexed for queries. A host that keeps it between queries pays for a
/// row's postings once: [`Self::update`] indexes only the rows that changed,
/// and [`Self::apply`] takes only the rows that changed. A query reads a
/// snapshot ([`Self::tail`]) that later updates leave alone. It is bound to
/// the schema it was first given.
#[derive(Debug, Clone)]
pub struct HostTail {
    model: String,
    layer: Arc<MemLayer>,
    masked: DocSet64,
    masked_stats: BTreeMap<String, FieldStats>,
    /// The flushed version each row supersedes (document id, full-text
    /// lengths), and how many rows name each document id.
    flushed: HashMap<RowKey, (u64, BTreeMap<String, u32>)>,
    masked_refs: HashMap<u64, u32>,
}

impl HostTail {
    pub fn new(schema: &SchemaDescriptor, model: &str, rows: Vec<TailRow>) -> Self {
        let mut tail = Self {
            model: model.to_string(),
            layer: Arc::default(),
            masked: DocSet64::new(),
            masked_stats: BTreeMap::new(),
            flushed: HashMap::new(),
            masked_refs: HashMap::new(),
        };
        tail.update(schema, rows);
        tail
    }

    pub fn model(&self) -> &str {
        &self.model
    }

    /// Hold exactly `rows` (those of another model are skipped; of a key
    /// given twice the last row counts).
    pub fn update(&mut self, schema: &SchemaDescriptor, rows: Vec<TailRow>) {
        let rows: Vec<TailRow> = rows.into_iter().filter(|t| t.key.model == self.model).collect();
        self.masked = DocSet64::new();
        self.masked_stats.clear();
        self.flushed.clear();
        self.masked_refs.clear();
        // Rows only ever leave together (a flush), so a row that left, or
        // a key given twice, starts the layer over.
        let keys: BTreeSet<&RowKey> = rows.iter().map(|t| &t.key).collect();
        let twice = keys.len() < rows.len();
        for t in &rows {
            if twice {
                // The last copy of a key counts, for its flushed version too.
                self.unmask(&t.key);
            }
            self.mask(&t.key, t.flushed_doc_id, &t.flushed_lens);
        }
        let kept = !twice && self.layer.rows().keys().all(|k| keys.contains(k));
        if !kept {
            self.layer = Arc::default();
        }
        for t in rows {
            if kept && self.layer.get(&t.key) == Some(&RowBytes::encode(&t.row)) {
                continue;
            }
            // A query still reading the layer keeps its copy.
            Arc::make_mut(&mut self.layer).upsert(t.key, t.row, schema);
        }
    }

    /// Change the rows held: `removed` leave, then each of `upserts` is
    /// added or replaces the row of its key (in order; those of another
    /// model are skipped). What [`Self::update`] with every row held
    /// afterwards would hold, for the cost of the rows named.
    pub fn apply(&mut self, schema: &SchemaDescriptor, upserts: Vec<TailRow>, removed: &[RowKey]) {
        for key in removed {
            if key.model != self.model {
                continue;
            }
            self.unmask(key);
            if self.layer.contains_key(key) {
                Arc::make_mut(&mut self.layer).remove(key, schema);
            }
        }
        for t in upserts {
            if t.key.model != self.model {
                continue;
            }
            self.unmask(&t.key);
            self.mask(&t.key, t.flushed_doc_id, &t.flushed_lens);
            if self.layer.get(&t.key) == Some(&RowBytes::encode(&t.row)) {
                continue;
            }
            Arc::make_mut(&mut self.layer).upsert(t.key, t.row, schema);
        }
    }

    fn mask(&mut self, key: &RowKey, doc: Option<u64>, lens: &BTreeMap<String, u32>) {
        let Some(id) = doc else {
            return;
        };
        self.masked.insert(id);
        *self.masked_refs.entry(id).or_default() += 1;
        for (field, len) in lens {
            let s = self.masked_stats.entry(field.clone()).or_default();
            s.docs += 1;
            s.tokens += u64::from(*len);
        }
        self.flushed.insert(key.clone(), (id, lens.clone()));
    }

    fn unmask(&mut self, key: &RowKey) {
        let Some((id, lens)) = self.flushed.remove(key) else {
            return;
        };
        if let Some(n) = self.masked_refs.get_mut(&id) {
            *n -= 1;
            if *n == 0 {
                self.masked_refs.remove(&id);
                self.masked.remove(id);
            }
        }
        for (field, len) in &lens {
            if let Some(s) = self.masked_stats.get_mut(field) {
                s.docs -= 1;
                s.tokens -= u64::from(*len);
                if s.docs == 0 {
                    self.masked_stats.remove(field);
                }
            }
        }
    }

    /// The rows as they are now, for one query.
    pub fn tail(&self) -> Tail<'static> {
        Tail {
            layers: vec![LayerRef::Shared(self.layer.clone())],
            masked: self.masked.clone(),
            masked_stats: self.masked_stats.clone(),
        }
    }
}

/// How an aggregate that only counts rows (every measure is `countAll`) is
/// answered without reading them: with no group key it is the number of
/// matches; with one `value` group key on an indexed field, the field's
/// `__ord:` lists name every group and its documents, and the matches in
/// none of them are the group of rows without a value.
#[derive(Debug, Clone)]
struct CountPlan {
    /// `__ord:<field>` of the group key.
    group_index: Option<String>,
}

impl CountPlan {
    fn of(model: &ModelSchema, spec: &QuerySpec) -> Option<Self> {
        let agg = spec.aggregate.as_ref()?;
        if !agg.measures.iter().all(|m| m.kind == MeasureKind::CountAll) {
            return None;
        }
        match agg.groups.as_slice() {
            [] => Some(Self { group_index: None }),
            [g] if g.form == GroupForm::Value
                && model.fields.iter().any(|f| f.name == g.field && f.indexed) =>
            {
                Some(Self {
                    group_index: Some(ordered_index_name(&g.field)),
                })
            }
            _ => None,
        }
    }
}

/// The value every row under ordered-index key `key` holds, when the key
/// names exactly one value of one type: a string that was not truncated, or
/// a boolean. Numbers share keys between `I64` and `F64`, which a row-based
/// aggregate keeps apart.
fn ordered_key_value(key: &str) -> Option<Value> {
    match key {
        "b:0" => Some(Value::Bool(false)),
        "b:1" => Some(Value::Bool(true)),
        _ => key
            .strip_prefix("s:")
            .filter(|_| !ordered_key_is_lossy(key))
            .map(|s| Value::String(s.to_string())),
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
    /// Footers the execution was made with or decoded.
    cache: FooterCache,
    /// The engine's footers ([`Self::with_caches`]), looked up after `cache`.
    shared_footers: Option<Arc<FooterCache>>,
    shared: Option<SharedCaches<'t>>,
    /// Prefix of this storage root's keys in `shared` (empty: an engine's
    /// own caches).
    cache_ns: String,
    /// Deletes and authorization of the index files (from `shared`, or
    /// merged from the lists once they are read).
    flushed_auth: Option<Arc<FlushedAuth>>,
    /// An aggregate answered from the index's lists instead of from every
    /// matched row (`None` once a list turned out not to allow it).
    count_plan: Option<CountPlan>,
    /// What the store's segments and index files were written with.
    transformer: BlockTransformerRef,

    supplied: HashMap<BlockRequest, Vec<u8>>,
    outstanding: BTreeSet<BlockRequest>,
    missing: BTreeMap<BlockRequest, ReqKind>,
    blocks: HashMap<(String, u64), Arc<IndexBlock>>,
    /// Decoded data blocks by `(segment index, offset)`.
    data: HashMap<(usize, u64), Arc<Vec<BlockRow>>, FxBuild>,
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
    /// walks: each index file's list, ascending by key.
    flushed_groups: Option<Vec<Arc<FileList>>>,
    /// The compound index an ordered walk uses instead of `__ord:<field>`.
    compound: Option<CompoundWalk>,
    selection: Option<Selection>,
    row_plan: Option<RowPlan>,
    doc_ids: DocMap<Arc<str>>,
    /// The engine's shared resolved row ids of the index files, with each
    /// file's document range (looked up after `doc_ids`).
    doc_tables: Vec<([u64; 2], Arc<DocIdTable>)>,
    /// Flushed rows of the model by row id.
    rows: HashMap<Arc<str>, Fetched, FxBuild>,
    /// Shared ids of `segments` for the engine's block cache.
    segment_ids: Vec<Arc<str>>,
    /// Footers of `segments` by position, once found (row lookups probe every segment per row).
    segment_footers: Vec<Option<Arc<SegmentFooter>>>,
    finished: bool,
    failed: bool,
    /// Partition merges ([`partitioned`]) take the page before projection
    /// and an aggregate's matched rows before the fold.
    raw: bool,
    raw_page: Option<RawPage>,
    /// A scan keeps its page as documents ([`Self::scan_rows`] borrows
    /// them) instead of copying rows out.
    borrow_rows: bool,
    scan_docs: Vec<u64>,
    /// Set by [`Self::begin_versions`]: the row ids whose versions to read.
    versions: Option<Vec<Arc<str>>>,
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

    /// Every row matching `spec.filter` (sort, page and cursor ignored),
    /// as [`IndexOutput::Rows`] in key order: a partition merge
    /// ([`partitioned`]) counts matches exactly with them.
    pub(crate) fn matched_rows(
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        spec: &QuerySpec,
        sync_filter: Option<SyncFilter>,
        tail: Tail<'t>,
        limits: &QueryLimits,
        cache: &FooterCache,
    ) -> Result<Self> {
        let mut spec_only = QuerySpec::new(spec.model.clone());
        spec_only.filter = spec.filter.clone();
        Ok(Self::new(Mode::Aggregate, schema, manifest, spec_only, sync_filter, tail, limits, cache)?.raw())
    }

    /// Row ids whose flushed versions were looked up in segments.
    #[cfg(test)]
    pub(crate) fn looked_up_ids(&self) -> Vec<String> {
        self.rows.keys().map(|k| k.to_string()).collect()
    }

    /// Whether the last `Need` asked for `req`.
    pub(crate) fn wants(&self, req: &BlockRequest) -> bool {
        self.outstanding.contains(req)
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

    /// Continue a finished execution as a version lookup: the current
    /// version (the tail row, else the merged flushed versions) of each of
    /// `ids`, tombstones included, as [`IndexOutput::Rows`]. Nothing is
    /// authorized or filtered (a partition merge only compares versions);
    /// footers, blocks and fetched rows of the first execution are reused.
    pub(crate) fn begin_versions(&mut self, ids: Vec<String>) {
        self.versions = Some(ids.iter().map(|i| Arc::<str>::from(i.as_str())).collect());
        self.finished = false;
        self.failed = false;
        self.supplied.clear();
        self.outstanding.clear();
        self.missing.clear();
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

    /// Undo [`Self::raw`] before the first step: the execution turned out
    /// to be the only partition's, so nothing is merged after it.
    pub(crate) fn finish_itself(&mut self) {
        self.raw = false;
    }

    /// The plan of an aggregate that folds its own result from the lists (a
    /// raw execution hands rows to a merge instead).
    fn count_plan(&self) -> Option<&CountPlan> {
        if self.raw {
            None
        } else {
            self.count_plan.as_ref()
        }
    }

    pub(crate) fn take_raw_page(&mut self) -> Option<RawPage> {
        self.raw_page.take()
    }

    /// For a scan: keep the page's rows where they are (decoded data blocks,
    /// tail layers) and return their number; [`Self::scan_rows`] lends them.
    pub(crate) fn borrow_rows(mut self) -> Self {
        self.borrow_rows = true;
        self
    }

    /// The rows of a finished scan run with [`Self::borrow_rows`], in order.
    pub(crate) fn scan_rows(&self) -> Vec<(&str, RowRef<'_>)> {
        self.scan_docs
            .iter()
            .filter_map(|&d| {
                let row = match self.checked_row(d, true) {
                    Ok(Some(Some(row))) => row,
                    _ => return None,
                };
                Some((self.id_of(d)?, row))
            })
            .collect()
    }

    /// Use the engine's caches for blocks (decoded index and data blocks
    /// are then served without a request) and footers.
    pub fn with_caches(mut self, caches: &'t ReadCaches) -> Self {
        self.shared_footers = Some(caches.footers());
        self.shared = Some(SharedCaches::Borrowed(caches));
        self
    }

    /// Read decoded blocks, lists and row ids through caches a host keeps
    /// across executions (the server query path, which steps executions
    /// itself). `namespace` names the storage root the manifest belongs to:
    /// object keys are unique within a root only, so every entry is kept
    /// under it and one [`ReadCaches`] (one budget) serves every root.
    /// Footers stay in the [`FooterCache`] the execution was created with.
    pub fn with_shared_caches(mut self, caches: Arc<ReadCaches>, namespace: &str) -> Self {
        self.shared = Some(SharedCaches::Owned(caches));
        self.cache_ns = namespace.to_string();
        self
    }

    /// Key of object `key` (an index object key or a segment id) in the
    /// shared caches.
    fn cache_key(&self, key: &str) -> String {
        if self.cache_ns.is_empty() {
            key.to_string()
        } else {
            format!("{}\x1e{key}", self.cache_ns)
        }
    }

    /// Read the supplied footers and blocks through `transformer`, the one
    /// the store's segments and index files were written with (default:
    /// [`crate::IdentityBlockTransformer`]). Set before the first
    /// [`Self::step`]. Footers and decoded blocks in the caches are used as
    /// they are, so caches must not be shared between stores written with
    /// different transformers.
    pub fn with_block_transformer(mut self, transformer: BlockTransformerRef) -> Self {
        self.transformer = transformer;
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
        if let Some(field) = &spec.distinct_by {
            if field != "_id" && !model.fields.iter().any(|f| {
                f.name == *field && f.field_type != crate::schema::FieldType::Crdt
            }) {
                return Err(Error::InvalidQuery(format!("invalid distinctBy field: {field}")));
            }
        }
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
        // Rows removed with their postings still in place.
        for i in 0..tail.layers.len() {
            if let Some(m) = tail.layer(i).model(name) {
                for slot in m.dead().to_vec() {
                    hidden.insert(tail_doc(i, slot));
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
        let count_plan = match mode {
            Mode::Aggregate => CountPlan::of(&model, &spec),
            _ => None,
        };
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
            shared_footers: None,
            shared: None,
            cache_ns: String::new(),
            flushed_auth: None,
            count_plan,
            transformer: BlockTransformerRef::default(),
            supplied: HashMap::new(),
            outstanding: BTreeSet::new(),
            missing: BTreeMap::new(),
            blocks: HashMap::new(),
            data: HashMap::default(),
            objects_seen: BTreeSet::new(),
            cache_hits: BTreeSet::new(),
            io: IoStats::default(),
            postings: None,
            evaluated: None,
            strategy: None,
            forced: None,
            flushed_groups: None,
            compound: None,
            selection: None,
            row_plan: None,
            doc_ids: DocMap::default(),
            doc_tables: Vec::new(),
            rows: HashMap::default(),
            segment_ids: Vec::new(),
            segment_footers: Vec::new(),
            finished: false,
            failed: false,
            raw: false,
            raw_page: None,
            borrow_rows: false,
            scan_docs: Vec::new(),
            versions: None,
        };
        exec.counts.tail_rows = exec.tail_universe().len();
        if matches!(exec.mode, Mode::Query) && exec.spec.limit.is_some() {
            exec.compound = compound_walk(&exec.model, &exec.spec);
        }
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
                ReqKind::IndexFooter => {
                    self.io.index_footers += 1;
                    self.io.index_footer_bytes += req.len;
                }
                ReqKind::IndexBlock => {
                    self.io.index_blocks += 1;
                    self.io.index_block_bytes += req.len;
                }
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
        if let Some(c) = self.shared.clone() {
            if self.io.index_footers + self.io.segment_footers > 0 {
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

    /// Keys of the objects whose footers this execution used: the ones it
    /// found in its cache and the ones it read. [`Self::footer_cache`] also
    /// holds the footers it was made with and did not need.
    pub fn footers_used(&self) -> impl Iterator<Item = &str> {
        self.cache_hits.iter().chain(&self.objects_seen).map(String::as_str)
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
        if let Some(ids) = self.direct_ids() {
            return format!("IdLookup(ids={}) -> rows, no index", ids.len());
        }
        match &self.mode {
            Mode::Aggregate if self.count_plan().is_some() => {
                return "Aggregate(counts from lists; rows of every match if a list or a match needs them)".into()
            }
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
            Some(l) => format!("k={}", self.spec.offset.unwrap_or(0).saturating_add(l).saturating_add(1)),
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
                self.walk_list().0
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
                u.union_with(&DocSet64::from_part(TAIL_HI | i as u32, m.live().clone()));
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
                u.union_with(&DocSet64::from_part(TAIL_HI | i as u32, s.clone()));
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
                    Some(e) => e.union_with(&set),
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

    fn tail_entry(&self, doc: u64) -> Option<(&RowKey, &RowBytes)> {
        let layer = ((doc >> 32) as u32 & !TAIL_HI) as usize;
        let l = self.tail.layers.get(layer)?.get();
        let key = l.model(&self.spec.model)?.key(doc as u32)?;
        Some((key, l.get(key)?))
    }

    /// Key of a tail document, without looking its row up.
    fn tail_key(&self, doc: u64) -> Option<&RowKey> {
        let layer = ((doc >> 32) as u32 & !TAIL_HI) as usize;
        self.tail.layers.get(layer)?.get().model(&self.spec.model)?.key(doc as u32)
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
            self.tail_key(doc).map(|k| k.id.as_str())
        } else {
            self.doc_ids.get(&doc).map(|s| &**s).or_else(|| {
                self.doc_tables
                    .iter()
                    .filter(|([lo, hi], _)| *lo <= doc && doc <= *hi)
                    .find_map(|(_, t)| t.find(doc))
            })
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
        if let Some(ids) = self.versions.clone() {
            return self.advance_versions(&ids);
        }
        if let Some(ids) = self.direct_ids() {
            return self.advance_direct(&ids);
        }
        // Row segments are opened only for the keys fetched: their footers
        // (located by the manifest) are read once row keys are known.
        // `_id` lookups need no index footer: start them at once.
        let id_keys = self.id_lookup_keys();
        let ids_ready = self.lookup_rows(&id_keys)?;
        let Some(footers) = self.index_footers()? else {
            return Ok(None);
        };
        if self.postings.is_none() {
            if self.flushed_auth.is_none() {
                let key = self.auth_key();
                self.flushed_auth = self.shared.as_deref().and_then(|c| c.auth(&key));
            }
            let reqs = self.list_requests();
            let postings = self.read_postings(&footers, &reqs)?;
            let (Some(postings), true) = (postings, ids_ready) else {
                return Ok(None);
            };
            if self.flushed_auth.is_none() {
                let auth = Arc::new(self.merge_auth(&postings));
                if let Some(c) = self.shared.clone() {
                    c.keep_auth(self.auth_key(), auth.clone());
                }
                self.flushed_auth = Some(auth);
            }
            self.postings = Some(postings);
        }
        if self.evaluated.is_none() {
            let ev = self.evaluate()?;
            self.counts.sure_docs = ev.sure.len();
            self.counts.maybe_docs = ev.maybe.len();
            self.evaluated = Some(ev);
        }
        if self.count_plan().is_some() {
            if let Some(res) = self.count_from_lists()? {
                return Ok(Some(IndexOutput::Aggregate(res)));
            }
            // Not exact from the lists: fold the matched rows instead.
            self.count_plan = None;
        }
        match &self.mode {
            Mode::Count | Mode::ScanCount(_) if self.spec.distinct_by.is_none() => {
                let ev = self.evaluated.as_ref().expect("evaluated");
                if ev.maybe.is_empty() {
                    self.counts.rows_matched = ev.sure.len();
                    return Ok(Some(IndexOutput::Count(ev.sure.len())));
                }
            }
            Mode::Query if self.strategy.is_none() && self.spec.distinct_by.is_none() => {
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
        if self.row_plan.is_none() {
            self.row_plan = Some(self.row_docs());
        }
        let keys: Vec<Arc<str>> = self.row_plan.as_ref().expect("set above").rows
            .iter()
            .map(|d| Arc::from(self.id_of(*d).expect("resolved")))
            .collect();
        if !self.lookup_rows(&keys)? {
            return Ok(None);
        }
        self.finish().map(Some)
    }

    /// The aggregate of a [`CountPlan`] from the evaluated documents: flushed
    /// matches are counted per group through the lists of the group key,
    /// tail matches through their in-memory rows. `None` when that is not
    /// exact: a match still needs its row checked, or a list's key does not
    /// name one value ([`ordered_key_value`]).
    fn count_from_lists(&mut self) -> Result<Option<AggregateResult>> {
        let ev = self.evaluated.as_ref().expect("evaluated");
        if !ev.maybe.is_empty() {
            return Ok(None);
        }
        let plan = self.count_plan.as_ref().expect("checked by the caller");
        let agg = self.spec.aggregate.as_ref().expect("a count plan has an aggregate");
        let matched = ev.sure.len();
        let (flushed, tail) = ev.sure.split_at_part(TAIL_HI);
        let mut fold = AggregateFold::new(agg, &self.limits);
        match &plan.group_index {
            // Every match is one row of the one group.
            None => fold.push_count(Vec::new(), matched)?,
            Some(index) => {
                let postings = self.postings.as_ref().expect("postings read");
                // A key's list comes file by file.
                let mut per_key: BTreeMap<&str, u64> = BTreeMap::new();
                let mut counted = 0u64;
                for (key, ids) in postings.range(&ListReq::whole(&self.spec.model, index)) {
                    let n = ids.intersect_len(&flushed);
                    if n > 0 {
                        *per_key.entry(key).or_default() += n;
                        counted += n;
                    }
                }
                // A row is under the key of its one value, or under none.
                if counted > flushed.len() {
                    return Ok(None);
                }
                for (key, n) in per_key {
                    let Some(value) = ordered_key_value(key) else {
                        return Ok(None);
                    };
                    fold.push_count(vec![value], n)?;
                }
                fold.push_count(vec![Value::Null], flushed.len() - counted)?;
                if !tail.is_empty() {
                    match self.tail_group_counts(index, &tail) {
                        Some((per_key, nulls)) => {
                            for (value, n) in per_key {
                                fold.push_count(vec![value], n)?;
                            }
                            fold.push_count(vec![Value::Null], nulls)?;
                        }
                        // A key that does not name one value: group the rows.
                        None => {
                            for d in tail.iter() {
                                if let Some((key, row)) = self.tail_entry(d) {
                                    fold.push_row(key, &row.decode())?;
                                }
                            }
                        }
                    }
                }
            }
        }
        let res = fold.finish();
        self.counts.rows_matched = matched;
        self.counts.rows_returned = res.groups.len() as u64;
        Ok(Some(res))
    }

    /// The `_id`s a hit query, count or aggregate is confined to when its
    /// rows are found by id alone, without the index: no `text` clause, and
    /// an `_id` lookup that is the filter or one clause of its top `and`.
    fn direct_ids(&self) -> Option<Vec<Arc<str>>> {
        if self.lowered.has_text || !matches!(self.mode, Mode::Query | Mode::Count | Mode::Aggregate) {
            return None;
        }
        let ids_of = |n: &Node| match n {
            Node::Leaf(i) => match &self.lowered.leaves[*i] {
                Leaf::Ids(ids) => Some(ids),
                _ => None,
            },
            _ => None,
        };
        let ids = match &self.lowered.root {
            Node::And(clauses) => clauses.iter().filter_map(ids_of).min_by_key(|ids| ids.len()),
            root => ids_of(root),
        }?;
        Some(ids.iter().map(|id| Arc::<str>::from(id.as_str())).collect())
    }

    /// [`Self::direct_ids`]: each id's current row (its tail version, else
    /// its merged flushed versions), kept when live, authorized and matching
    /// the whole filter.
    fn advance_direct(&mut self, ids: &[Arc<str>]) -> Result<Option<IndexOutput>> {
        let flushed: Vec<Arc<str>> = ids.iter().filter(|id| self.tail_version(id).is_none()).cloned().collect();
        if !self.lookup_rows(&flushed)? {
            return Ok(None);
        }
        let model = self.spec.model.clone();
        // Matching rows in id order (`ids` ascends).
        let mut rows: Vec<(&str, RowRef<'_>)> = Vec::new();
        for id in ids {
            let row = match self.tail_version(id) {
                Some(bytes) => RowRef::Encoded(bytes),
                None => match self.rows.get(id).and_then(Fetched::get) {
                    Some((row, _)) => row,
                    None => continue,
                },
            };
            let matches = !row.is_deleted()
                && row.allows(self.sync_filter.as_ref())
                && self
                    .spec
                    .filter
                    .as_ref()
                    .is_none_or(|f| eval_filter_in(f, id, &row.row(), Some(&self.model)));
            if matches {
                rows.push((&**id, row));
            }
        }
        let matched = rows.len() as u64;
        if self.spec.distinct_by.is_some() {
            let rows = rows.into_iter().map(|(id, row)| ScoredRow {
                sort_values: extract_sort_values(&self.spec.sort, id, &row.row(), None),
                id: id.to_owned(), row: row.to_row(), score: None,
            }).collect();
            return self.finish_distinct(rows, None).map(Some);
        }
        match &self.mode {
            Mode::Count => {
                self.counts.rows_matched = matched;
                Ok(Some(IndexOutput::Count(matched)))
            }
            Mode::Aggregate => {
                let rows: Vec<(RowKey, RowState)> = rows
                    .into_iter()
                    .map(|(id, row)| (RowKey::new(model.as_str(), id), row.to_row()))
                    .collect();
                self.counts.rows_matched = matched;
                if self.raw {
                    return Ok(Some(IndexOutput::Rows(rows)));
                }
                let agg = self.spec.aggregate.as_ref().expect("aggregate mode");
                let res = fold_aggregate(&rows, agg, &self.limits)?;
                self.counts.rows_returned = res.groups.len() as u64;
                Ok(Some(IndexOutput::Aggregate(res)))
            }
            _ => {
                let sort = &self.spec.sort;
                let mut ranked: Vec<(Vec<Value>, &str, RowRef<'_>)> = rows
                    .into_iter()
                    .map(|(id, row)| (extract_sort_values(sort, id, &row.row(), None), id, row))
                    .filter(|(v, id, _)| {
                        self.spec.after.as_ref().is_none_or(|c| {
                            compare_sort_tuples(v, id, &c.sort_values, &c.last_id, sort) == Ordering::Greater
                        })
                    })
                    .collect();
                ranked.sort_by(|a, b| compare_sort_tuples(&a.0, a.1, &b.0, b.1, sort));
                let offset = self.spec.offset.unwrap_or(0);
                let limit = self.spec.limit.unwrap_or(usize::MAX);
                let has_next = ranked.len().saturating_sub(offset) > limit;
                let page: Vec<ScoredRow> = ranked
                    .into_iter()
                    .skip(offset)
                    .take(limit)
                    .map(|(sort_values, id, row)| ScoredRow {
                        id: id.to_string(),
                        row: row.to_row(),
                        score: None,
                        sort_values,
                    })
                    .collect();
                Ok(Some(self.emit_page(page, has_next, matched, None)))
            }
        }
    }

    /// Matching tail documents `tail` per value of group index `index`,
    /// from the layers' postings (no row is decoded), and the number in no
    /// list (rows without a value). `None` when a key that holds a match
    /// does not name one value, or a row is under several keys.
    fn tail_group_counts(&self, index: &str, tail: &DocSet64) -> Option<(Vec<(Value, u64)>, u64)> {
        let name = self.spec.model.as_str();
        let mut per_key: BTreeMap<&str, u64> = BTreeMap::new();
        let mut counted = 0u64;
        for i in 0..self.tail.layers.len() {
            let Some(slots) = tail.part(TAIL_HI | i as u32) else {
                continue;
            };
            let Some(lists) = self.tail.layer(i).model(name).and_then(|m| m.index(index)) else {
                continue;
            };
            for (key, set) in lists {
                let n = set.intersect_len(slots) as u64;
                if n > 0 {
                    *per_key.entry(key).or_default() += n;
                    counted += n;
                }
            }
        }
        if counted > tail.len() {
            return None;
        }
        let per_key = per_key
            .into_iter()
            .map(|(key, n)| Some((ordered_key_value(key)?, n)))
            .collect::<Option<Vec<_>>>()?;
        Some((per_key, tail.len() - counted))
    }

    /// [`Self::begin_versions`]: tail rows as they are, other rows from segments.
    fn advance_versions(&mut self, ids: &[Arc<str>]) -> Result<Option<IndexOutput>> {
        let tail: Vec<Option<RowState>> = ids.iter().map(|id| self.tail_version(id).map(RowBytes::decode)).collect();
        let flushed: Vec<Arc<str>> = ids
            .iter()
            .zip(&tail)
            .filter(|(_, t)| t.is_none())
            .map(|(id, _)| id.clone())
            .collect();
        if !self.lookup_rows(&flushed)? {
            return Ok(None);
        }
        let mut out = Vec::new();
        for (id, t) in ids.iter().zip(tail) {
            let row = t.or_else(|| self.rows.get(id).and_then(Fetched::get).map(|(r, _)| r.to_row()));
            if let Some(row) = row {
                out.push((RowKey::new(self.spec.model.as_str(), &**id), row));
            }
        }
        Ok(Some(IndexOutput::Rows(out)))
    }

    /// The topmost tail row of `id`, tombstones included.
    fn tail_version(&self, id: &str) -> Option<&RowBytes> {
        let key = RowKey::new(self.spec.model.as_str(), id);
        (0..self.tail.layers.len()).rev().find_map(|i| self.tail.layer(i).get(&key))
    }

    fn index_footers(&mut self) -> Result<Option<Vec<Arc<IndexFooter>>>> {
        let mut out = Vec::with_capacity(self.files.len());
        let mut complete = true;
        for i in 0..self.files.len() {
            let key = index_object_key(&self.files[i].id);
            let shared = self.shared_footers.as_ref().and_then(|c| c.index.get(&key));
            if let Some(f) = self.cache.index.get(&key).or(shared) {
                // One this execution read itself is found here too.
                if !self.objects_seen.contains(&key) && self.cache_hits.insert(key.clone()) {
                    self.io.footer_cache_hits += 1;
                }
                out.push(f.clone());
                continue;
            }
            // The manifest names the footer's location (what the trailer
            // says), so the trailer is never read.
            let loc = self.files[i].footer;
            let trailer = IndexTrailer {
                footer_offset: loc.offset,
                footer_len: loc.len,
                footer_crc32: loc.crc32,
                version: INDEX_VERSION,
            };
            let (offset, len) = IndexReader::footer_range(&trailer, self.files[i].byte_size)?;
            let freq = BlockRequest {
                key: key.clone(),
                offset,
                len: len as u64,
            };
            match self.supplied.remove(&freq) {
                Some(bytes) => {
                    let footer = Arc::new(IndexReader::decode_footer_with(
                        &bytes,
                        &trailer,
                        &key,
                        &self.transformer,
                    )?);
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
        if let Some(Some(f)) = self.segment_footers.get(i) {
            return Ok(Some(f.clone()));
        }
        let found = self.find_segment_footer(i)?;
        if self.segment_footers.len() != self.segments.len() {
            self.segment_footers = vec![None; self.segments.len()];
        }
        self.segment_footers[i] = found.clone();
        Ok(found)
    }

    fn find_segment_footer(&mut self, i: usize) -> Result<Option<Arc<SegmentFooter>>> {
        let seg = &self.segments[i];
        let shared = self.shared_footers.as_ref().and_then(|c| c.segments.get(&seg.id));
        if let Some(f) = self.cache.segments.get(&seg.id).or(shared) {
            let f = f.clone();
            if !self.objects_seen.contains(&seg.id) && !self.cache_hits.contains(&seg.id) {
                self.cache_hits.insert(seg.id.clone());
                self.io.footer_cache_hits += 1;
            }
            return Ok(Some(f));
        }
        let id = seg.id.clone();
        let loc = seg.footer;
        let end = loc.offset.checked_add(u64::from(loc.len));
        let data_end = seg.byte_size.checked_sub(TRAILER_LEN as u64);
        if data_end.is_none() || end.is_none_or(|e| Some(e) > data_end) || loc.offset < 8 {
            return Err(Error::CorruptSegment(format!(
                "segment '{id}' footer range {}+{} exceeds its data",
                loc.offset, loc.len
            )));
        }
        let freq = BlockRequest {
            key: id.clone(),
            offset: loc.offset,
            len: u64::from(loc.len),
        };
        match self.supplied.remove(&freq) {
            Some(bytes) => {
                let footer = Arc::new(SegmentReader::decode_footer_with(
                    &bytes,
                    loc,
                    &id,
                    &self.transformer,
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

    /// Row ids of `_id` lookups in the filter.
    fn id_lookup_keys(&self) -> Vec<Arc<str>> {
        let mut keys = BTreeSet::new();
        for leaf in &self.lowered.leaves {
            if let Leaf::Ids(ids) = leaf {
                for id in ids {
                    keys.insert(Arc::<str>::from(id.as_str()));
                }
            }
        }
        keys.into_iter().collect()
    }

    /// Fetch and merge the flushed state of every row id of the model (all
    /// segment versions, largest document id). Returns whether all are
    /// present.
    fn lookup_rows(&mut self, ids: &[Arc<str>]) -> Result<bool> {
        if self.segment_ids.len() != self.segments.len() {
            self.segment_ids = self.segments.iter().map(|s| Arc::from(self.cache_key(&s.id).as_str())).collect();
        }
        let mut complete = true;
        let model = self.spec.model.clone();
        for id in ids {
            if self.rows.contains_key(id) {
                continue;
            }
            // The key as `(model, id)`: compared and hashed in place.
            let (model, id_str) = (model.as_str(), &**id);
            let mut acc = Fetched::Missing;
            let mut ready = true;
            for i in 0..self.segments.len() {
                if let (Some(lo), Some(hi)) = (&self.segments[i].min_key, &self.segments[i].max_key)
                {
                    if lo.cmp_parts(model, id_str).is_gt() || hi.cmp_parts(model, id_str).is_lt() {
                        continue;
                    }
                }
                let Some(footer) = self.segment_footer(i)? else {
                    ready = false;
                    continue;
                };
                if !footer.may_contain(model, id_str) {
                    continue;
                }
                // A segment (or block) of this model alone orders by id.
                let one_model = |lo: &RowKey, hi: &RowKey| lo.model == model && hi.model == model;
                let blocks = &footer.data_blocks;
                let idx = match (blocks.first(), blocks.last()) {
                    (Some(f), Some(l)) if one_model(&f.min_key, &l.max_key) => {
                        blocks.partition_point(|b| b.max_key.id.as_str() < id_str)
                    }
                    _ => blocks.partition_point(|b| b.max_key.cmp_parts(model, id_str).is_lt()),
                };
                let Some(entry) = footer.data_blocks.get(idx) else {
                    continue;
                };
                if entry.min_key.cmp_parts(model, id_str).is_gt() {
                    continue;
                }
                let dkey = (i, entry.offset);
                let rows = match self.data.get(&dkey) {
                    Some(r) => r.clone(),
                    None => {
                        let sid = &self.segment_ids[i];
                        if let Some(rows) = self.shared.as_deref().and_then(|c| c.data.get(CacheRole::Main, sid, entry.offset)) {
                            self.io.block_cache_hits += 1;
                            self.data.insert(dkey, rows.clone());
                            rows
                        } else {
                            let req = BlockRequest {
                                key: self.segments[i].id.clone(),
                                offset: entry.offset,
                                len: u64::from(entry.len),
                            };
                            match self.supplied.remove(&req) {
                                Some(bytes) => {
                                    let mut raw_len = 0;
                                    let rows = Arc::new(SegmentReader::decode_data_block_bytes(
                                        &bytes,
                                        &self.segments[i].id,
                                        &footer,
                                        entry,
                                        &mut raw_len,
                                    )?);
                                    if let Some(c) = self.shared.clone() {
                                        c.data.insert(CacheRole::Main, sid, entry.offset, rows.clone(), raw_len);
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
                    }
                };
                let pos = if one_model(&entry.min_key, &entry.max_key) {
                    rows.binary_search_by(|(k, _, _)| k.id.as_str().cmp(id_str))
                } else {
                    rows.binary_search_by(|(k, _, _)| k.cmp_parts(model, id_str))
                };
                if let Ok(pos) = pos {
                    acc.add(&rows, pos);
                }
            }
            if ready {
                self.counts.rows_fetched += 1;
                self.rows.insert(id.clone(), acc);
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
        // The `__del` list and the caller's `__sg` lists, unless what they
        // merge to is known already ([`FlushedAuth`]).
        if self.flushed_auth.is_none() {
            reqs.insert(ListReq::Key(PostingKey::index(model, DELETE_INDEX, "")));
            if let Some(sf) = &self.sync_filter {
                reqs.insert(ListReq::Key(PostingKey::index(model, SYNC_GROUP_INDEX, "")));
                for g in &sf.sync_groups {
                    reqs.insert(ListReq::Key(PostingKey::index(
                        model,
                        SYNC_GROUP_INDEX,
                        g.as_str(),
                    )));
                }
            }
        }
        if self.sync_filter.is_none() && self.lowered.needs_universe() {
            reqs.insert(ListReq::whole(&self.spec.model, SYNC_GROUP_INDEX));
        }
        // An aggregate counted from the lists: every list of its group key.
        if let Some(index) = self.count_plan().and_then(|p| p.group_index.as_ref()) {
            reqs.insert(ListReq::whole(&self.spec.model, index));
        }
        for leaf in &self.lowered.leaves {
            match leaf {
                Leaf::Key { key, .. } => {
                    reqs.insert(ListReq::Key(key.clone()));
                }
                Leaf::OrdRange { index, lo, hi, .. } => {
                    reqs.insert(ListReq::Range {
                        model: self.spec.model.clone(),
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

    /// Key of this execution's [`FlushedAuth`] in the shared caches: the
    /// storage root, the model, its index files and the caller's groups. The
    /// length of each part precedes it: a group may hold any character, so no
    /// separator tells the groups `["a", "b"]` from one that contains it.
    fn auth_key(&self) -> String {
        fn part(key: &mut String, s: &str) {
            let _ = write!(key, "{}:{s}", s.len());
        }
        let mut key = String::new();
        part(&mut key, &self.cache_key(&self.spec.model));
        let _ = write!(key, "{}/", self.files.len());
        for f in &self.files {
            part(&mut key, &f.id);
        }
        match &self.sync_filter {
            None => key.push('*'),
            Some(sf) => {
                for g in &sf.sync_groups {
                    part(&mut key, g);
                }
            }
        }
        key
    }

    /// [`FlushedAuth`] from the lists [`Self::list_requests`] asked for.
    fn merge_auth(&self, postings: &Postings) -> FlushedAuth {
        let model = self.spec.model.as_str();
        let deleted = postings.ids(&PostingKey::index(model, DELETE_INDEX, ""));
        let authorized = self.sync_filter.as_ref().map(|sf| {
            let mut a = postings.ids(&PostingKey::index(model, SYNC_GROUP_INDEX, ""));
            for g in &sf.sync_groups {
                a.union_with(&postings.ids(&PostingKey::index(model, SYNC_GROUP_INDEX, g.as_str())));
            }
            a
        });
        FlushedAuth { deleted, authorized }
    }

    /// Blocks of `req` in file `f` (footer positions).
    fn blocks_of(&self, f: usize, footer: &IndexFooter, req: &ListReq) -> Vec<usize> {
        file_blocks(&self.files[f], footer, &self.spec.model, req)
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
        let shared_key = self.cache_key(&key);
        if let Some(blk) = self.shared.as_deref().and_then(|c| c.index_block(&shared_key, entry.offset)) {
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
                let blk = Arc::new(IndexReader::decode_block_with(
                    &bytes,
                    entry,
                    &key,
                    &self.transformer,
                )?);
                if let Some(c) = self.shared.clone() {
                    c.keep_index_block(&shared_key, entry.offset, blk.clone(), bytes.len());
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
        // Decoded lists of immutable files come from the engine's cache; ask
        // for every block of every other list first, so one round covers all.
        let mut per_file: Vec<Vec<(usize, ListSource)>> = Vec::new();
        let mut complete = true;
        for (f, footer) in footers.iter().enumerate() {
            let name = index_object_key(&self.files[f].id);
            let mut lists = Vec::new();
            for (r, req) in reqs.iter().enumerate() {
                let blocks = self.blocks_of(f, footer, req);
                if blocks.is_empty() {
                    continue;
                }
                if let Some(l) = self.shared.as_deref().and_then(|c| c.list(&self.cache_key(&name), req)) {
                    self.io.block_cache_hits += 1;
                    lists.push((r, Ok(l)));
                    continue;
                }
                let mut got = Vec::new();
                for b in blocks {
                    match self.block(f, footer, b)? {
                        Some(blk) => got.push(blk),
                        None => complete = false,
                    }
                }
                lists.push((r, Err(got)));
            }
            per_file.push(lists);
        }
        if !complete {
            return Ok(None);
        }
        let mut out = Postings::default();
        for (f, lists) in per_file.into_iter().enumerate() {
            for (r, list) in lists {
                let list = match list {
                    Ok(l) => l,
                    Err(blocks) => {
                        let l = Arc::new(match &reqs[r] {
                            ListReq::Key(key) => {
                                let mut kp = KeyPostings::default();
                                add_list(&mut kp, key, &blocks)?;
                                FileList::Key(kp)
                            }
                            ListReq::Range { index, lo, hi, .. } => {
                                let range = ListReq::range(&self.spec.model, index, lo, hi);
                                let mut per_key = RangeList::default();
                                for blk in &blocks {
                                    add_range_block(&mut per_key, &range, blk)?;
                                }
                                FileList::Range(per_key)
                            }
                        });
                        if let Some(c) = self.shared.clone() {
                            c.keep_list(&self.cache_key(&index_object_key(&self.files[f].id)), &reqs[r], l.clone());
                        }
                        l
                    }
                };
                match (&reqs[r], &*list) {
                    (ListReq::Key(key), FileList::Key(file)) => {
                        let kp = out.keys.entry(key.clone()).or_default();
                        if kp.ids.is_empty() {
                            kp.ids = file.ids.clone();
                        } else {
                            kp.ids.union_with(&file.ids);
                        }
                        kp.full_text.extend_from_slice(&file.full_text);
                    }
                    (req, FileList::Range(_)) => {
                        out.ranges.entry(req.clone()).or_default().push(list.clone());
                    }
                    _ => return Err(Error::Validation("index list cache kind mismatch".into())),
                }
            }
        }
        // Lists of one key from several files arrive file by file (older
        // runs first, so this is usually sorted already).
        for kp in out.keys.values_mut() {
            if !kp.full_text.is_sorted_by_key(|p| p.0) {
                kp.full_text.sort_unstable_by_key(|p| p.0);
            }
        }
        Ok(Some(out))
    }

    fn evaluate(&self) -> Result<Evaluated> {
        let model = self.spec.model.as_str();
        let postings = self.postings.as_ref().expect("postings read");

        let flushed = self.flushed_auth.as_ref().expect("merged with the postings");
        let deleted = flushed.deleted.union(&self.tail.masked).union(&self.hidden);
        let authorized: Option<DocSet64> = self.sync_filter.as_ref().map(|sf| {
            let mut a = flushed
                .authorized
                .clone()
                .unwrap_or_default()
                .union(&self.tail_list(SYNC_GROUP_INDEX, ""));
            for g in &sf.sync_groups {
                a.union_with(&self.tail_list(SYNC_GROUP_INDEX, g));
            }
            a
        });
        let universe = match &authorized {
            Some(a) => a.clone(),
            None if self.lowered.needs_universe() => {
                let mut u = self.tail_universe();
                for (_, ids) in postings.range(&ListReq::whole(&self.spec.model, SYNC_GROUP_INDEX)) {
                    ids.add_to(&mut u);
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
                    .is_none_or(|f| eval_filter_in(f, &key.id, &row.decode(), Some(&self.model)));
                if ok {
                    add.insert(d);
                }
            }
            sure.union_with(&add);
        }

        let stats = self.score_stats(postings, &deleted);
        let mut scores = DocScores::default();
        if self.lowered.has_text {
            scores.docs = sure.union(&maybe).to_vec();
            scores.scores = vec![0.0; scores.docs.len()];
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
                    // Both ascending: one merge of the postings into the candidates.
                    let mut i = 0;
                    for &(doc, tf, len_code) in &kp.full_text {
                        i = gallop(&scores.docs, i, doc);
                        if scores.docs.get(i) == Some(&doc) {
                            scores.scores[i] += score::term_score(
                                tf,
                                crate::index::decode_field_len(len_code),
                                idf,
                                avgdl,
                            );
                        }
                    }
                }
                for d in self.tail_list(&index, token).iter() {
                    let Some(s) = scores.get_mut(d) else {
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
                    model: self.spec.model.clone(),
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
                let flushed = postings.range(&req);
                for (key, ids) in flushed.chain(tail.iter().map(|(k, s)| (k.as_str(), KeyIds::Set(s)))) {
                    match classify(key, lo.as_ref(), hi.as_ref()) {
                        Cls::No => {}
                        Cls::Maybe => ids.add_to(&mut maybe),
                        Cls::Yes if *all_maybe => ids.add_to(&mut maybe),
                        Cls::Yes => ids.add_to(&mut sure),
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
                    if let Some((row, doc)) = self.rows.get(id.as_str()).and_then(Fetched::get) {
                        if row.is_deleted() {
                            continue;
                        }
                        match doc {
                            Some(d) => {
                                sure.insert(d);
                            }
                            None => {
                                return Err(Error::CorruptSegment(format!(
                                    "live row {}/{id} has no document id",
                                    self.spec.model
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
        if self.compound_eligible() {
            // The walk reads the matching keys in order: about `k` documents.
            return match self.forced {
                Some(false) => Selector::All,
                _ => Selector::Ordered,
            };
        }
        if !self.ordered_eligible() {
            return Selector::All;
        }
        if let Some(ordered) = self.forced {
            return if ordered { Selector::Ordered } else { Selector::All };
        }
        let ev = self.evaluated.as_ref().expect("evaluated");
        // The filter is a range of the sort field: the walk passes its matches in order, `k`
        // of them, where the candidates are all of them.
        let p = &self.spec.sort[0];
        if matches!(self.lowered.root, Node::Leaf(_)) && self.filter_range(&ordered_index_name(&p.field)).is_some() {
            return Selector::Ordered;
        }
        let c = ev.sure.len() + ev.maybe.len();
        let m = self.flushed_docs + self.counts.tail_rows;
        if order_first_is_cheaper(c, m, self.window_k() as u64) {
            Selector::Ordered
        } else {
            Selector::All
        }
    }

    /// Whether a compound index answers the order: a limit, no total, nulls
    /// last (rows without the field have no compound key).
    fn compound_eligible(&self) -> bool {
        self.compound.is_some()
            && self.spec.sort.first().is_some_and(|p| p.nulls == NullsOrder::Last)
            && self.spec.limit.is_some()
            && !self.spec.include_total
    }

    /// The compound walk in use (an ordered walk chose it).
    fn active_compound(&self) -> Option<&CompoundWalk> {
        (matches!(self.mode, Mode::Query) && self.strategy == Some(Selector::Ordered) && self.compound_eligible())
            .then_some(self.compound.as_ref())
            .flatten()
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
                if let Some(c) = self.active_compound() {
                    return (
                        c.index.clone(),
                        Bound::Included(c.lo.clone()),
                        Bound::Excluded(c.hi.clone()),
                        p.direction == SortDirection::Desc,
                    );
                }
                let index = ordered_index_name(&p.field);
                // Every match lies within the filter's range of the sort field: the walk
                // reads the list the filter read, and only that.
                let bound = |b: &Option<OrdBound>| match b {
                    Some(b) => Bound::Included(b.key.clone()),
                    None => Bound::Unbounded,
                };
                let (lo, hi) = match self.filter_range(&index) {
                    Some((lo, hi)) => (bound(lo), bound(hi)),
                    None => (Bound::Unbounded, Bound::Unbounded),
                };
                (index, lo, hi, p.direction == SortDirection::Desc)
            }
        }
    }

    /// The bounds of the filter's `__ord:` range on `index` when every match
    /// lies within it: the filter is that range, or an `and` of it.
    fn filter_range(&self, index: &str) -> Option<(&Option<OrdBound>, &Option<OrdBound>)> {
        let range = |n: &Node| match n {
            Node::Leaf(i) => match &self.lowered.leaves[*i] {
                Leaf::OrdRange { index: ix, lo, hi, .. } if ix == index => Some((lo, hi)),
                _ => None,
            },
            _ => None,
        };
        match &self.lowered.root {
            Node::And(c) => c.iter().find_map(range),
            n => range(n),
        }
    }

    /// Flushed documents per key of the walked list, ascending.
    fn read_groups(&mut self, footers: &[Arc<IndexFooter>]) -> Result<Option<Vec<Arc<FileList>>>> {
        if let Mode::Scan(s) = &self.mode {
            if s.is_point() {
                // The scan's one key was read as its filter.
                let key = PostingKey::index(&s.model, &s.index, &s.lo.as_ref().expect("point").0);
                let ids = self.postings.as_ref().map(|p| p.ids(&key)).unwrap_or_default();
                return Ok(Some(vec![Arc::new(FileList::Range(RangeList::single(&key.key_value, ids)))]));
            }
        }
        let (index, lo, hi, _) = self.walk_list();
        let key_of = |b: &Bound<String>| match b {
            Bound::Unbounded => None,
            Bound::Included(k) | Bound::Excluded(k) => Some(k.clone()),
        };
        let req = ListReq::Range {
            model: self.spec.model.clone(),
            index,
            lo: key_of(&lo),
            hi: key_of(&hi),
        };
        // The files' lists as cached: `walk` bounds them and merges equal keys.
        let groups = match self.postings.as_ref().and_then(|p| p.ranges.get(&req)) {
            Some(v) => v.clone(),
            None => match self.read_postings(footers, std::slice::from_ref(&req))? {
                Some(mut p) => p.ranges.remove(&req).unwrap_or_default(),
                None => return Ok(None),
            },
        };
        Ok(Some(groups))
    }

    /// Visit the walked list's keys in walk order, each with its visible
    /// documents (flushed and tail), until `visit` returns `false`. A key
    /// only one index file holds is visited with that file's set, uncopied.
    fn walk(&self, mut visit: impl FnMut(&str, KeyIds<'_>) -> bool) {
        /// One source's documents of a key: a file's set, or a tail layer's slots.
        enum Docs<'s> {
            Flushed(KeyIds<'s>),
            Tail(u32, &'s crate::query::DocSet),
        }
        let (index, lo, hi, desc) = self.walk_list();
        let (lo, hi) = (as_str_bound(&lo), as_str_bound(&hi));
        let name = self.spec.model.as_str();
        // A compound walk's keys all start with its prefix: visits see the rest.
        let strip = self.active_compound().map_or(0, |c| c.lo.len());
        type Src<'s> = Box<dyn Iterator<Item = (&'s str, Docs<'s>)> + 's>;
        let mut sources: Vec<std::iter::Peekable<Src<'_>>> = Vec::new();
        for list in self.flushed_groups.as_deref().unwrap_or(&[]) {
            let FileList::Range(v) = &**list else {
                continue;
            };
            // Only the bounded part of each file's list is visited, never copied.
            let first = |pred: &dyn Fn(&str) -> bool| {
                let (mut a, mut b) = (0, v.len());
                while a < b {
                    let m = (a + b) / 2;
                    if pred(v.key(m)) {
                        a = m + 1;
                    } else {
                        b = m;
                    }
                }
                a
            };
            let start = first(&|k| match lo {
                Bound::Unbounded => false,
                Bound::Included(l) => k < l,
                Bound::Excluded(l) => k <= l,
            });
            let end = first(&|k| match hi {
                Bound::Unbounded => true,
                Bound::Included(h) => k <= h,
                Bound::Excluded(h) => k < h,
            });
            let part = start..end.max(start);
            let f: Src<'_> = if desc {
                Box::new(part.rev().map(|i| (v.key(i), Docs::Flushed(v.ids(i)))))
            } else {
                Box::new(part.map(|i| (v.key(i), Docs::Flushed(v.ids(i)))))
            };
            sources.push(f.peekable());
        }
        for i in 0..self.tail.layers.len() {
            let Some(m) = self.tail.layer(i).model(name) else {
                continue;
            };
            let hi_part = TAIL_HI | i as u32;
            let it = m.range(&index, lo, hi);
            let t: Src<'_> = if desc {
                Box::new(it.rev().map(move |(k, s)| (k, Docs::Tail(hi_part, s))))
            } else {
                Box::new(it.map(move |(k, s)| (k, Docs::Tail(hi_part, s))))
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
            let mut parts: Vec<Docs<'_>> = Vec::new();
            for src in sources.iter_mut() {
                if src.peek().is_some_and(|(k, _)| *k == key) {
                    parts.push(src.next().expect("peeked").1);
                }
            }
            let visible = &key[strip.min(key.len())..];
            if let [Docs::Flushed(s)] = parts.as_slice() {
                // `hidden` holds tail documents only.
                if !s.is_empty() && !visit(visible, *s) {
                    return;
                }
                continue;
            }
            let mut docs = DocSet64::new();
            let mut tail = false;
            for p in parts {
                match p {
                    Docs::Flushed(s) => s.add_to(&mut docs),
                    Docs::Tail(hi, s) => {
                        tail = true;
                        docs.union_with(&DocSet64::from_part(hi, s.clone()));
                    }
                }
            }
            if tail && !self.hidden.is_empty() {
                docs = docs.difference(&self.hidden);
            }
            if docs.is_empty() {
                continue;
            }
            if !visit(visible, KeyIds::Set(&docs)) {
                return;
            }
        }
    }

    fn doc_score_value(&self, doc: u64) -> Option<f64> {
        let ev = self.evaluated.as_ref().expect("evaluated");
        self.lowered
            .has_text
            .then(|| ev.scores.get(doc).unwrap_or(0.0))
    }

    /// A document's score prefix (every leading `_score` sort field holds
    /// its score) against `other` (a cursor's prefix values), as
    /// `compare_sort_tuples` compares them, without building the prefix.
    fn cmp_score_prefix(&self, score: Option<f64>, other: &[Value]) -> Ordering {
        let v = score.map(Value::F64).unwrap_or(Value::Null);
        for (i, field) in self.spec.sort[..self.score_prefix_len()].iter().enumerate() {
            let o = other.get(i).unwrap_or(&Value::Null);
            let c = compare_sort_tuples(
                std::slice::from_ref(&v),
                "",
                std::slice::from_ref(o),
                "",
                std::slice::from_ref(field),
            );
            if c != Ordering::Equal {
                return c;
            }
        }
        Ordering::Equal
    }

    /// Two documents' score prefixes. Each prefix repeats one score, so the
    /// first field decides: scores equal under it are equal under every
    /// other field too.
    fn cmp_scores(&self, a: Option<f64>, b: Option<f64>) -> Ordering {
        let v = |s: Option<f64>| s.map(Value::F64).unwrap_or(Value::Null);
        compare_sort_tuples(&[v(a)], "", &[v(b)], "", &self.spec.sort[..1])
    }

    fn select_window(&self) -> Selection {
        let ev = self.evaluated.as_ref().expect("evaluated");
        let all = ev.sure.union(&ev.maybe);
        let flushed = |s: &DocSet64| s.split_at_part(TAIL_HI).0;
        if self.spec.distinct_by.is_some() {
            return Selection { ids: flushed(&all), window: all, order: Vec::new(), ranks: None };
        }
        match &self.mode {
            Mode::Count | Mode::ScanCount(_) => Selection {
                ids: ev.maybe.clone(),
                window: ev.maybe.clone(),
                order: Vec::new(),
                ranks: None,
            },
            Mode::Aggregate => Selection {
                ids: flushed(&all),
                window: all,
                order: Vec::new(),
                ranks: None,
            },
            Mode::Scan(s) => {
                let mut window = DocSet64::new();
                let mut order = Vec::new();
                let mut n = 0u64;
                let limit = s.limit.map_or(u64::MAX, |l| l as u64);
                if limit > 0 {
                    self.walk(|_, docs| {
                        let d = docs.to_set().intersect(&ev.sure).difference(&window);
                        if !d.is_empty() {
                            n += d.len();
                            window.union_with(&d);
                            order.push(d);
                        }
                        n < limit
                    });
                }
                Selection {
                    ids: flushed(&window),
                    window,
                    order,
                    ranks: None,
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
    ///
    /// Within a group the primary sort value is one value (unless its key
    /// is lossy), so when the rest of the sort is only `_id` the group's
    /// rank and the row id order the window without rows: rows are then
    /// fetched for the page only. Lossy keys, a lossy cursor and the null
    /// group keep row values for the whole window.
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
        // Documents of every key walked: only a cursor's skipped groups make
        // them more than the window, so without one the window stands in.
        let mut keyed = DocSet64::new();
        let skips = cursor_key.is_some();
        let mut definite = 0u64;
        let mut reached = false;
        let mut ranks: DocMap<u32> = DocMap::default();
        let mut rank = 0u32;
        let mut cursor_rank = None;
        let mut lossy = matches!(&cursor_key, Some(Some(c)) if ordered_key_is_lossy(c));
        self.walk(|key, docs| {
            // A key's few documents (the usual ordered key) without a set per key.
            let few: Vec<u64>;
            let set: DocSet64;
            let d = match docs {
                KeyIds::Few(ids) => {
                    few = ids.iter().copied().filter(|&x| all.contains(x)).collect();
                    KeyIds::Few(&few)
                }
                KeyIds::Set(s) => {
                    set = s.intersect(all);
                    KeyIds::Set(&set)
                }
            };
            if skips {
                d.add_to(&mut keyed);
            }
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
                definite += d.intersect_len(&ev.sure);
            }
            if !d.is_empty() {
                lossy |= ordered_key_is_lossy(key);
                if rel == Ordering::Equal {
                    cursor_rank = Some(rank);
                }
                match d {
                    KeyIds::Few(ids) => ranks.extend(ids.iter().map(|&doc| (doc, rank))),
                    KeyIds::Set(s) => ranks.extend(s.iter().map(|doc| (doc, rank))),
                }
                rank += 1;
            }
            d.add_to(&mut window);
            reached = definite >= k;
            !reached
        });
        if !reached {
            let rest = all.difference(if skips { &keyed } else { &window });
            window.union_with(&rest);
        }
        let by_rank = reached && !lossy && self.spec.sort[1..].iter().all(|s| s.field == "_id");
        Selection {
            ids: window.split_at_part(TAIL_HI).0,
            window,
            order: Vec::new(),
            ranks: by_rank.then_some((ranks, cursor_rank)),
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
        let rel = |score: Option<f64>| match &cursor_prefix {
            None => Ordering::Greater,
            Some(c) => self.cmp_score_prefix(score, c),
        };
        // Every candidate (`all`: the sure ones and the maybe ones) with its
        // score, in document order.
        let scored = || -> Box<dyn Iterator<Item = (u64, Option<f64>)> + '_> {
            if self.lowered.has_text {
                Box::new(ev.scores.iter().map(|(d, s)| (d, Some(s))))
            } else {
                Box::new(all.iter().map(|d| (d, None)))
            }
        };
        let mut definite: Vec<Option<f64>> = Vec::new();
        if p > 0 && k != usize::MAX {
            for (d, s) in scored() {
                if !ev.maybe.contains(d) && rel(s) == Ordering::Greater {
                    definite.push(s);
                }
            }
        }
        // The k-th smallest prefix (a selection, not a sort of every candidate).
        let theta: Option<Option<f64>> = if definite.len() >= k {
            let (_, t, _) = definite.select_nth_unstable_by(k - 1, |a, b| self.cmp_scores(*a, *b));
            Some(*t)
        } else {
            None
        };
        let window = if p == 0 {
            all.clone()
        } else {
            let mut kept = Vec::new();
            for (d, s) in scored() {
                if rel(s) != Ordering::Less
                    && theta.is_none_or(|t| self.cmp_scores(s, t) != Ordering::Greater)
                {
                    kept.push(d);
                }
            }
            kept.into_iter().collect()
        };
        let mut ids = window.clone();
        if self.spec.include_total {
            ids = ids.union(&ev.maybe);
        }
        Selection {
            ids: ids.split_at_part(TAIL_HI).0,
            window,
            order: Vec::new(),
            ranks: None,
        }
    }

    /// Row ids of the flushed documents `need` through the `__doc` lists:
    /// from the engine's shared tables of resolved ids, else from the frames
    /// of the lists that hold them. Every id of a frame read joins the
    /// shared table of its file; without shared caches only the asked-for
    /// ids are copied out.
    fn resolve_doc_ids(&mut self, footers: &[Arc<IndexFooter>], need: &DocSet64) -> Result<bool> {
        let model = self.spec.model.clone();
        let model = model.as_str();
        let key = PostingKey::index(model, DOC_INDEX, "");
        // Files holding the model's `__doc` list (one per run), with their
        // document range.
        let files: Vec<(usize, [u64; 2])> = (0..footers.len())
            .filter(|&f| key >= self.files[f].min_key && key <= self.files[f].max_key)
            .filter_map(|f| self.files[f].doc_ranges.get(model).map(|r| (f, *r)))
            .collect();
        let shared = self.shared.clone();
        if let Some(c) = &shared {
            let names: Vec<String> = files
                .iter()
                .map(|&(f, _)| self.cache_key(&doc_rows_key(&self.files[f].id, model)))
                .collect();
            self.doc_tables = files
                .iter()
                .zip(c.doc_id_tables(&names))
                .filter_map(|(&(_, r), t)| t.map(|t| (r, t)))
                .collect();
        }
        let missing: DocSet64 = match self.disjoint_tables() {
            Some(ranges) => self.missing_ids(need, &ranges),
            None => self
                .locate_ascending(need.iter())
                .filter_map(|(d, loc)| (loc == DocLoc::Missing).then_some(d))
                .collect(),
        };
        if missing.is_empty() {
            self.counts.docs_resolved = need.len();
            return Ok(true);
        }
        let mut complete = true;
        let mut per_file = Vec::new();
        for &(f, [lo, hi]) in &files {
            if !missing.intersects_range(lo, hi) {
                continue;
            }
            let footer = &footers[f];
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
            per_file.push((f, got));
        }
        if !complete {
            return Ok(false);
        }
        let mut found = 0u64;
        for (f, blocks) in &per_file {
            // With shared caches every id of a frame read, else the missing ones.
            let mut rows: Vec<(u64, &str)> = Vec::new();
            for blk in blocks {
                let Some(list) = blk.list(&key) else {
                    continue;
                };
                for fr in blk.frames(list) {
                    if !missing.intersects_range(fr.header.first_doc, fr.header.last_doc) {
                        continue;
                    }
                    crate::index::doc_table_rows(
                        &fr.header,
                        fr.body,
                        |d| shared.is_some() || missing.contains(d),
                        |d, id| rows.push((d, id)),
                    )?;
                }
            }
            if let Some(c) = &shared {
                rows.sort_unstable_by_key(|r| r.0);
                c.keep_doc_rows(&self.cache_key(&doc_rows_key(&self.files[*f].id, model)), &rows);
            }
            for (d, id) in rows {
                if missing.contains(d) && !self.doc_ids.contains_key(&d) {
                    self.doc_ids.insert(d, Arc::from(id));
                    found += 1;
                }
            }
        }
        if found < missing.len() {
            let d = missing.iter().find(|d| !self.doc_ids.contains_key(d)).expect("one is missing");
            return Err(Error::CorruptSegment(format!(
                "document {d} of {} has no __doc entry",
                self.spec.model
            )));
        }
        self.counts.docs_resolved = need.len();
        Ok(true)
    }

    /// Where the row ids of ascending documents are: tail rows and ids this
    /// execution resolved itself, else the shared tables (one merge over
    /// them).
    fn locate_ascending<'s>(
        &'s self,
        docs: impl Iterator<Item = u64> + 's,
    ) -> impl Iterator<Item = (u64, DocLoc)> + 's {
        let mut at = vec![0usize; self.doc_tables.len()];
        docs.map(move |d| {
            if is_tail(d) || (!self.doc_ids.is_empty() && self.doc_ids.contains_key(&d)) {
                return (d, DocLoc::Elsewhere);
            }
            for (i, ([lo, hi], t)) in self.doc_tables.iter().enumerate() {
                if *lo <= d && d <= *hi && t.seek(&mut at[i], d) {
                    return (d, DocLoc::Table(i, at[i]));
                }
            }
            (d, DocLoc::Missing)
        })
    }

    /// The shared tables in document order when [`Self::locate_ascending`]
    /// finds each flushed document in the one table whose range holds it:
    /// no id resolved by this execution, and ranges that do not overlap.
    fn disjoint_tables(&self) -> Option<Vec<usize>> {
        if !self.doc_ids.is_empty() {
            return None;
        }
        let mut order: Vec<usize> = (0..self.doc_tables.len()).collect();
        order.sort_by_key(|&t| self.doc_tables[t].0);
        let disjoint = order
            .windows(2)
            .all(|w| self.doc_tables[w[0]].0[1] < self.doc_tables[w[1]].0[0]);
        disjoint.then_some(order)
    }

    /// The flushed documents of `need` no shared table holds, visiting only
    /// the documents a table may not hold: those outside every table's
    /// range, outside the span of a table without gaps, or anywhere in a
    /// table with gaps. `tables`: [`Self::disjoint_tables`].
    fn missing_ids(&self, need: &DocSet64, tables: &[usize]) -> DocSet64 {
        let flushed_end = u64::from(TAIL_HI) << 32;
        let mut missing = DocSet64::new();
        let add = |missing: &mut DocSet64, from: u64, to: u64| {
            for d in need.iter_from(from).take_while(|&d| d <= to) {
                missing.insert(d);
            }
        };
        let mut next = 0u64;
        for &t in tables {
            let ([lo, hi], table) = &self.doc_tables[t];
            if *lo > next {
                add(&mut missing, next, lo - 1);
            }
            match (table.docs.first(), table.docs.last()) {
                (Some(&first), Some(&last)) if last - first + 1 == table.len() as u64 => {
                    if first > *lo {
                        add(&mut missing, *lo, first - 1);
                    }
                    if last < *hi {
                        add(&mut missing, last + 1, *hi);
                    }
                }
                _ => {
                    let mut at = 0;
                    for d in need.iter_from(*lo).take_while(|d| d <= hi) {
                        if !table.seek(&mut at, d) {
                            missing.insert(d);
                        }
                    }
                }
            }
            next = hi.saturating_add(1);
        }
        if next < flushed_end {
            add(&mut missing, next, flushed_end - 1);
        }
        missing
    }

    fn loc_id(&self, doc: u64, loc: DocLoc) -> Option<&str> {
        match loc {
            DocLoc::Table(t, i) => Some(self.doc_tables[t].1.id(i)),
            DocLoc::Elsewhere => self.id_of(doc),
            DocLoc::Missing => None,
        }
    }

    /// The `keep` first surely matching window documents (after the
    /// cursor) by values known without rows, in order.
    fn rank_known(&self, docs: &DocSet64, keep: usize) -> Vec<Known<'_>> {
        let after = |k: &Known<'_>| self.spec.after.is_none() || self.after_cursor(k);
        let cmp = |a: &Known<'_>, b: &Known<'_>| self.cmp_known(a, b);
        let sel = self.selection.as_ref().expect("selected");
        let by_id = sel.ranks.is_none() && self.known_sort().iter().all(|f| f.field == "_id");
        if !by_id {
            let known = self
                .locate_ascending(docs.iter())
                .filter_map(|(d, loc)| self.loc_id(d, loc).map(|id| self.known(d, id)))
                .filter(after);
            return smallest(known, keep, cmp);
        }
        // Ordered by row id alone. Within an ascending run of a table the ids
        // ascend with the documents, so only the first `keep` documents of
        // each run that follow the cursor (the last, descending) can reach
        // the page: no other row id is read.
        let desc = self.known_sort().first().is_some_and(|f| f.direction == SortDirection::Desc);
        if let Some(tables) = self.disjoint_tables().filter(|_| !desc) {
            // The same, walking each run's documents in order and stopping
            // after its first `keep`: a page reads about `keep` ids per run
            // instead of locating every window document.
            let mut picked = Vec::new();
            for t in tables {
                let ([lo, hi], table) = &self.doc_tables[t];
                for (r, &start) in table.runs.iter().enumerate() {
                    let end = table.runs.get(r + 1).copied().unwrap_or(table.len());
                    let last = table.docs[end - 1].min(*hi);
                    let mut at = start;
                    let mut found = 0;
                    for d in docs.iter_from(table.docs[start].max(*lo)).take_while(|&d| d <= last) {
                        if !table.seek(&mut at, d) {
                            continue;
                        }
                        let k = self.known(d, table.id(at));
                        if after(&k) {
                            picked.push(k);
                            found += 1;
                            if found == keep {
                                break;
                            }
                        }
                    }
                }
            }
            // Tail documents (their ids are in memory).
            for d in docs.iter_from(u64::from(TAIL_HI) << 32) {
                picked.extend(self.id_of(d).map(|id| self.known(d, id)).filter(after));
            }
            return smallest(picked, keep, cmp);
        }
        let mut picked = Vec::new();
        let mut per_table: Vec<Vec<(u64, usize)>> = vec![Vec::new(); self.doc_tables.len()];
        for (d, loc) in self.locate_ascending(docs.iter()) {
            match loc {
                DocLoc::Table(t, i) => per_table[t].push((d, i)),
                _ => picked.extend(self.loc_id(d, loc).map(|id| self.known(d, id)).filter(after)),
            }
        }
        for (t, found) in per_table.iter().enumerate() {
            let table = &self.doc_tables[t].1;
            let mut rest = found.as_slice();
            while let Some(&(_, first)) = rest.first() {
                let run = table.run_of(first);
                let end = table.runs.get(run + 1).copied().unwrap_or(usize::MAX);
                let n = rest.partition_point(|&(_, i)| i < end);
                let (this, next) = rest.split_at(n);
                let known = |&(d, i): &(u64, usize)| self.known(d, table.id(i));
                if desc {
                    picked.extend(this.iter().rev().map(known).filter(after).take(keep));
                } else {
                    picked.extend(this.iter().map(known).filter(after).take(keep));
                }
                rest = next;
            }
        }
        smallest(picked, keep, cmp)
    }

    /// Flushed documents whose rows are fetched: every `maybe` document that
    /// can matter, the window when its order needs row values, else the
    /// documents that can reach the page by known sort values.
    fn row_docs(&self) -> RowPlan {
        let ev = self.evaluated.as_ref().expect("evaluated");
        let sel = self.selection.as_ref().expect("selected");
        let flushed_window = sel.window.split_at_part(TAIL_HI).0;
        let mut out: BTreeSet<u64> = sel.ids.intersect(&ev.maybe).iter().collect();
        let plan = |out: BTreeSet<u64>, candidates| RowPlan {
            rows: out.into_iter().collect(),
            candidates,
        };
        if self.spec.distinct_by.is_some() {
            return plan(flushed_window.iter().collect(), None);
        }
        match &self.mode {
            Mode::Count | Mode::ScanCount(_) => return plan(out, None),
            Mode::Aggregate => {
                out.extend(flushed_window.iter());
                return plan(out, None);
            }
            Mode::Scan(_) => {
                out.extend(self.scan_page().into_iter().filter(|d| !is_tail(*d)));
                return plan(out, None);
            }
            Mode::Query => {}
        }
        if self.needs_window_rows() {
            out.extend(flushed_window.iter());
            return plan(out, None);
        }
        // Rank sure window documents by the values known without rows
        // (score, id, the ordered walk's group). Each of the `m` maybe
        // documents of the window that matches moves later documents down
        // by one, so the page `[offset, offset + limit)` lies within ranks
        // `[offset - m, offset + limit)` of this ranking, and no document
        // ranked past `offset + limit` can come before the page's end.
        let m = usize::try_from(sel.window.intersect(&ev.maybe).len()).unwrap_or(usize::MAX);
        let offset = self.spec.offset.unwrap_or(0);
        let start = offset.saturating_sub(m);
        let end = self
            .spec
            .limit
            .map_or(usize::MAX, |l| offset.saturating_add(l));
        // One document past the page tells whether there is a next page.
        let ranked = self.rank_known(&sel.window.intersect(&ev.sure), end.saturating_add(1));
        let candidates: DocSet64 = ranked.iter().map(|k| k.doc).collect();
        out.extend(
            ranked
                .into_iter()
                .take(end)
                .skip(start)
                .map(|k| k.doc)
                .filter(|d| !is_tail(*d)),
        );
        plan(out, Some(candidates))
    }

    /// Whether a hit query orders its window by row values (so every window
    /// row is fetched).
    fn needs_window_rows(&self) -> bool {
        let sel = self.selection.as_ref().expect("selected");
        if self.strategy == Some(Selector::Ordered) {
            sel.ranks.is_none()
        } else {
            self.rest_needs_rows()
        }
    }

    /// What orders a document without its row.
    fn known<'s>(&'s self, doc: u64, id: &'s str) -> Known<'s> {
        let rank = self
            .selection
            .as_ref()
            .and_then(|s| s.ranks.as_ref())
            .and_then(|(r, _)| r.get(&doc).copied())
            .unwrap_or(0);
        Known {
            doc,
            id,
            rank,
            score: self.doc_score_value(doc),
        }
    }

    /// The sort fields a [`Known`] orders by: all, or those after the
    /// primary field of a ranked ordered walk.
    fn known_sort(&self) -> &[crate::query::ast::SortField] {
        let ranked = self.selection.as_ref().is_some_and(|s| s.ranks.is_some());
        &self.spec.sort[usize::from(ranked)..]
    }

    /// One sort field of a known document (`_score` or `_id`) against a
    /// value, as `compare_sort_tuples` compares them.
    fn cmp_known_field(k: &Known<'_>, field: &crate::query::ast::SortField, other: &Value) -> Ordering {
        if field.field == "_score" {
            let v = k.score.map(Value::F64).unwrap_or(Value::Null);
            return compare_sort_tuples(
                std::slice::from_ref(&v),
                "",
                std::slice::from_ref(other),
                "",
                std::slice::from_ref(field),
            );
        }
        match other {
            Value::String(o) => {
                let raw = k.id.cmp(o.as_str());
                match field.direction {
                    SortDirection::Asc => raw,
                    SortDirection::Desc => raw.reverse(),
                }
            }
            _ => compare_sort_tuples(
                &[Value::String(k.id.to_string())],
                "",
                std::slice::from_ref(other),
                "",
                std::slice::from_ref(field),
            ),
        }
    }

    /// Order of two documents by known values (`compare_sort_tuples` over
    /// `_score` and `_id`, after the group rank of a ranked walk).
    fn cmp_known(&self, a: &Known<'_>, b: &Known<'_>) -> Ordering {
        let o = a.rank.cmp(&b.rank);
        if o != Ordering::Equal {
            return o;
        }
        for field in self.known_sort() {
            let o = if field.field == "_score" {
                let bv = b.score.map(Value::F64).unwrap_or(Value::Null);
                Self::cmp_known_field(a, field, &bv)
            } else {
                let raw = a.id.cmp(b.id);
                match field.direction {
                    SortDirection::Asc => raw,
                    SortDirection::Desc => raw.reverse(),
                }
            };
            if o != Ordering::Equal {
                return o;
            }
        }
        a.id.cmp(b.id)
    }

    /// Whether a known document sorts after the cursor.
    fn after_cursor(&self, k: &Known<'_>) -> bool {
        let Some(c) = &self.spec.after else {
            return true;
        };
        let sel = self.selection.as_ref().expect("selected");
        let skip = match &sel.ranks {
            Some((_, cursor_rank)) => {
                if *cursor_rank != Some(k.rank) {
                    // The walk skipped groups before the cursor's.
                    return true;
                }
                1
            }
            None => 0,
        };
        for (i, field) in self.known_sort().iter().enumerate() {
            let cv = c.sort_values.get(skip + i).unwrap_or(&Value::Null);
            let o = Self::cmp_known_field(k, field, cv);
            if o != Ordering::Equal {
                return o == Ordering::Greater;
            }
        }
        k.id > c.last_id.as_str()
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

    /// The row of a document if it is available and matches: tail rows are
    /// in memory, flushed rows must have been fetched (and are checked:
    /// live, with the document id that named them, authorized, and against
    /// the whole filter when not surely matching). `Ok(None)`: not
    /// available; `Err` on corruption.
    fn checked_row(&self, d: u64, is_sure: bool) -> Result<Option<Option<RowRef<'_>>>> {
        if is_tail(d) {
            return Ok(Some(self.tail_entry(d).map(|(_, r)| RowRef::Encoded(r))));
        }
        let Some(id) = self.id_of(d) else {
            return Ok(None);
        };
        let Some(fetched) = self.rows.get(id) else {
            return Ok(None);
        };
        match fetched.get() {
            Some((row, doc)) => {
                if doc != Some(d) && !row.is_deleted() {
                    return Err(Error::CorruptSegment(format!(
                        "index document {d} names row {}/{id}, whose document is {doc:?}",
                        self.spec.model
                    )));
                }
                let ok = !row.is_deleted()
                    && row.allows(self.sync_filter.as_ref())
                    && (is_sure
                        || self
                            .spec
                            .filter
                            .as_ref()
                            .is_none_or(|f| eval_filter_in(f, id, &row.row(), Some(&self.model))));
                Ok(Some(ok.then_some(row)))
            }
            None if is_sure => Err(Error::CorruptSegment(format!(
                "index document {d} names row {}/{id}, which is not stored",
                self.spec.model
            ))),
            None => Ok(Some(None)),
        }
    }

    fn finish_distinct(&mut self, mut rows: Vec<ScoredRow>, stats: Option<ScoreStats>) -> Result<IndexOutput> {
        // The partition merger must resolve newer, nonmatching versions before
        // discarding any candidate, including a local winner's runner-up.
        if self.raw {
            let n = rows.len() as u64;
            return Ok(self.emit_page(rows, false, n, stats));
        }
        rows.sort_by(|a,b| compare_sort_tuples(&a.sort_values, &a.id, &b.sort_values, &b.id, &self.spec.sort));
        let n = crate::query::exec::distinct_winners(&mut rows, &self.spec, &self.limits)?;
        if matches!(self.mode, Mode::Count) {
            self.counts.rows_matched = n;
            return Ok(IndexOutput::Count(n));
        }
        let offset = self.spec.offset.unwrap_or_default();
        let limit = self.spec.limit.unwrap_or(usize::MAX);
        let more = rows.len().saturating_sub(offset) > limit;
        Ok(self.emit_page(rows.into_iter().skip(offset).take(limit).collect(), more, n, stats))
    }

    fn finish(&mut self) -> Result<IndexOutput> {
        let ev = self.evaluated.as_ref().expect("evaluated");
        let sel = self.selection.as_ref().expect("selected");
        let model = self.spec.model.as_str();

        if self.spec.distinct_by.is_some() {
            let mut rows = Vec::new();
            for d in sel.window.iter() {
                if let Some(Some(row)) = self.checked_row(d, ev.sure.contains(d))? {
                    let id = self.id_of(d).expect("resolved");
                    let score = self.doc_score_value(d);
                    let row = row.to_row();
                    let sort_values = extract_sort_values(&self.spec.sort, id, &row, score);
                    rows.push(ScoredRow { id: id.to_owned(), row, score, sort_values });
                }
            }
            return self.finish_distinct(rows, self.sorts_by_score().then(|| ev.stats.clone()));
        }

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
            Mode::Scan(_) if self.borrow_rows => {
                let mut docs = Vec::new();
                for d in self.scan_page() {
                    if let Some(Some(_)) = self.checked_row(d, true)? {
                        docs.push(d);
                    }
                }
                let n = docs.len() as u64;
                self.counts.rows_returned = n;
                self.scan_docs = docs;
                return Ok(IndexOutput::Count(n));
            }
            Mode::Scan(_) => {
                let mut out = Vec::new();
                for d in self.scan_page() {
                    if let Some(Some(row)) = self.checked_row(d, true)? {
                        let id = self.id_of(d).expect("resolved").to_string();
                        out.push((RowKey::new(model, id), row.to_row()));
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
                        rows.push((RowKey::new(model, id), row.to_row()));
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

        // Documents that match, with their rows when available: every
        // document whose row decides whether it matches, and those that can
        // reach the page (ranked by known values unless the window's order
        // needs rows).
        let mut matched_total: u64 = ev.sure.len();
        let needs_rows = self.needs_window_rows();
        let candidates = self.row_plan.as_ref().and_then(|p| p.candidates.as_ref());
        let docs = match candidates {
            Some(c) => c.union(&sel.window.union(&sel.ids).intersect(&ev.maybe)),
            None => sel.window.union(&sel.ids),
        };
        let mut by_rows: Vec<PageEntry<'_>> = Vec::new();
        let mut by_known: Vec<(Known<'_>, Option<RowRef<'_>>)> = Vec::new();
        for d in docs.iter() {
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
            if !needs_rows {
                by_known.push((self.known(d, id), row));
                continue;
            }
            let score = self.doc_score_value(d);
            let Some(r) = row else {
                return Err(Error::Validation(format!(
                    "index executor: window row {id} was not fetched"
                )));
            };
            by_rows.push((extract_sort_values(&self.spec.sort, id, &r.row(), score), id.to_string(), row, score));
        }
        let offset = self.spec.offset.unwrap_or(0);
        let end = self.spec.limit.map_or(usize::MAX, |l| offset.saturating_add(l).saturating_add(1));
        // The page in order, each document with its row if fetched.
        let ordered: Vec<PageRow<'_>> = if needs_rows {
            if let Some(c) = &self.spec.after {
                by_rows.retain(|(v, id, _, _)| {
                    compare_sort_tuples(v, id, &c.sort_values, &c.last_id, &self.spec.sort)
                        == Ordering::Greater
                });
            }
            let cmp = |a: &PageEntry<'_>, b: &PageEntry<'_>| {
                compare_sort_tuples(&a.0, &a.1, &b.0, &b.1, &self.spec.sort)
            };
            if end < by_rows.len() {
                by_rows.select_nth_unstable_by(end, cmp);
                by_rows.truncate(end);
            }
            by_rows.sort_by(cmp);
            by_rows
                .iter()
                .map(|(v, id, row, score)| (id.as_str(), *row, *score, Some(v.clone())))
                .collect()
        } else {
            if self.spec.after.is_some() {
                by_known.retain(|(k, _)| self.after_cursor(k));
            }
            if end < by_known.len() {
                by_known.select_nth_unstable_by(end, |a, b| self.cmp_known(&a.0, &b.0));
                by_known.truncate(end);
            }
            by_known.sort_by(|a, b| self.cmp_known(&a.0, &b.0));
            by_known
                .iter()
                .map(|(k, row)| (k.id, *row, k.score, None))
                .collect()
        };
        let mut page: Vec<ScoredRow> = Vec::new();
        let mut has_next = false;
        for (id, row, score, vals) in ordered.into_iter().skip(offset) {
            if self.spec.limit.is_some_and(|l| page.len() >= l) {
                has_next = true;
                break;
            }
            let row = row.ok_or_else(|| {
                Error::Validation(format!("index executor: page row {id} was not fetched"))
            })?;
            let row = row.to_row();
            let sort_values =
                vals.unwrap_or_else(|| extract_sort_values(&self.spec.sort, id, &row, score));
            page.push(ScoredRow {
                id: id.to_string(),
                row,
                score,
                sort_values,
            });
        }
        let stats = self.sorts_by_score().then(|| ev.stats.clone());
        Ok(self.emit_page(page, has_next, matched_total, stats))
    }

    /// The output of a hit query's page: the result with its cursor, or
    /// the raw page for a partition merge. `stats`: what a `_score` page was
    /// scored with.
    fn emit_page(
        &mut self,
        page: Vec<ScoredRow>,
        has_next: bool,
        matched_total: u64,
        stats: Option<ScoreStats>,
    ) -> IndexOutput {
        let next_cursor = if has_next {
            page.last().map(|last| QueryCursor {
                version: 1,
                model: self.spec.model.clone(),
                binding_hash: query_binding_hash(&self.spec),
                sort_values: last.sort_values.clone(),
                last_id: last.id.clone(),
                score_stats: stats.clone(),
                partition_score_stats: BTreeMap::new(),
            })
        } else {
            None
        };
        self.counts.rows_matched = matched_total;
        self.counts.rows_returned = page.len() as u64;
        if self.raw {
            self.raw_page = Some(RawPage {
                rows: page,
                matched: matched_total,
                has_next,
                stats,
            });
            return IndexOutput::Count(matched_total);
        }
        let total = self.spec.include_total.then_some(matched_total as usize);
        let hits = page
            .into_iter()
            .map(|r| materialize_hit(r, self.spec.select.as_deref()))
            .collect();
        IndexOutput::Query(QueryResult {
            hits,
            total,
            has_next,
            next_cursor,
        })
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


fn as_str_bound(b: &Bound<String>) -> Bound<&str> {
    match b {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(s) => Bound::Included(s.as_str()),
        Bound::Excluded(s) => Bound::Excluded(s.as_str()),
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


/// Blocks of `req` in the index file `meta` (footer positions).
fn file_blocks(meta: &IndexFileMeta, footer: &IndexFooter, model: &str, req: &ListReq) -> Vec<usize> {
    match req {
        ListReq::Key(k) => {
            if *k < meta.min_key || *k > meta.max_key {
                return Vec::new();
            }
            footer.blocks_for_key(k).into_iter().map(|b| b.block).collect()
        }
        ListReq::Range { index, lo, hi, .. } => {
            let r = ListReq::range(model, index, lo, hi);
            if !r.overlaps_block(&meta.min_key, &meta.max_key) {
                return Vec::new();
            }
            footer.blocks_for_range(&r).into_iter().map(|b| b.block).collect()
        }
    }
}

/// The keys of `range` in one block of a range list, appended to `per_key` in key order (a key
/// continued from the previous block is merged).
fn add_range_block(per_key: &mut RangeList, range: &PostingRange<'_>, blk: &IndexBlock) -> Result<()> {
    let mut ids = Vec::new();
    // Lists ascend by key: the range is one run of them.
    let lists = blk.lists();
    let start = lists.partition_point(|l| range.is_below(&l.key));
    for list in lists[start..].iter().take_while(|l| !range.is_above(&l.key)) {
        if !range.contains(&list.key) {
            continue;
        }
        ids.clear();
        for fr in blk.frames(list) {
            ids.extend(fr.decode(list.kind)?.into_iter().map(|p| p.doc_id));
        }
        if !ids.is_sorted() {
            ids.sort_unstable();
        }
        ids.dedup();
        per_key.push(&list.key.key_value, &ids);
    }
    Ok(())
}

impl IndexExecution<'_> {
    /// The lists a run of this query reads from index files, the walk of an ordered or compound
    /// sort included whenever the query may choose it (the choice needs the lists' sizes).
    fn warm_requests(mut self) -> Vec<ListReq> {
        let mut reqs = self.list_requests();
        let walks = matches!(self.mode, Mode::Query)
            && self.score_prefix_len() == 0
            && (self.compound_eligible() || self.ordered_eligible());
        if walks {
            self.strategy = Some(Selector::Ordered);
            let (index, lo, hi, _) = self.walk_list();
            let key_of = |b: Bound<String>| match b {
                Bound::Unbounded => None,
                Bound::Included(k) | Bound::Excluded(k) => Some(k),
            };
            reqs.push(ListReq::Range {
                model: self.spec.model.clone(),
                index,
                lo: key_of(lo),
                hi: key_of(hi),
            });
        }
        reqs
    }
}

/// One list of a new index file, decoded block by block into the engine's list cache before the
/// first query that reads it (RFC 0004 section 10.13: the first query after a flush published
/// decoded the new file's lists in one call, up to 7.5 ms in WebAssembly).
#[derive(Debug)]
pub(crate) struct ListWarm {
    req: ListReq,
    /// Footer positions of the list's blocks, and how many are decoded.
    blocks: Vec<usize>,
    at: usize,
    keys: Vec<Arc<IndexBlock>>,
    ranges: RangeList,
}

impl ListWarm {
    /// The lists queries of `specs` read from the index file `meta` (with its `footer`), as
    /// the executor plans them over `manifest` (which holds the file). Lists `caches` holds and
    /// specs the executor refuses are skipped.
    pub(crate) fn plan(
        schema: &SchemaDescriptor,
        manifest: &Manifest,
        meta: &IndexFileMeta,
        footer: &IndexFooter,
        specs: &[(QuerySpec, Option<SyncFilter>)],
        caches: &ReadCaches,
    ) -> Vec<ListWarm> {
        let object = index_object_key(&meta.id);
        let limits = QueryLimits::default();
        let footers = FooterCache::default();
        let mut seen: BTreeSet<ListReq> = BTreeSet::new();
        let mut out = Vec::new();
        for (spec, sync_filter) in specs {
            let model = spec.model.clone();
            let exec = if spec.aggregate.is_some() {
                continue;
            } else {
                IndexExecution::query(schema, manifest, spec.clone(), sync_filter.clone(), Tail::empty(), &limits, &footers)
            };
            let Ok(exec) = exec else {
                continue;
            };
            for req in exec.warm_requests() {
                if !seen.insert(req.clone()) || caches.list(&object, &req).is_some() {
                    continue;
                }
                let blocks = file_blocks(meta, footer, &model, &req);
                if blocks.is_empty() {
                    continue;
                }
                out.push(ListWarm { req, blocks, at: 0, keys: Vec::new(), ranges: RangeList::default() });
            }
        }
        out
    }

    /// Decode the next block of the list (read from `objects`), and keep the list in `caches`
    /// once its last block is in. Returns whether blocks are left.
    pub(crate) fn step<O: ObjectStore + ?Sized>(
        &mut self,
        objects: &O,
        meta: &IndexFileMeta,
        footer: &IndexFooter,
        transformer: &BlockTransformerRef,
        caches: &ReadCaches,
    ) -> Result<bool> {
        let object = index_object_key(&meta.id);
        let Some(&b) = self.blocks.get(self.at) else {
            return Ok(false);
        };
        let entry = &footer.blocks[b];
        let blk = match caches.index_block(&object, entry.offset) {
            Some(blk) => blk,
            None => {
                let bytes = objects.get_range(&object, entry.offset, entry.len as usize)?;
                Arc::new(IndexReader::decode_block_with(&bytes, entry, &object, transformer)?)
            }
        };
        match &self.req {
            ListReq::Key(_) => self.keys.push(blk),
            ListReq::Range { model, index, lo, hi } => {
                add_range_block(&mut self.ranges, &ListReq::range(model, index, lo, hi), &blk)?;
            }
        }
        self.at += 1;
        if self.at < self.blocks.len() {
            return Ok(true);
        }
        let list = match &self.req {
            ListReq::Key(key) => {
                let mut kp = KeyPostings::default();
                add_list(&mut kp, key, &std::mem::take(&mut self.keys))?;
                FileList::Key(kp)
            }
            ListReq::Range { .. } => FileList::Range(std::mem::take(&mut self.ranges)),
        };
        caches.keep_list(&object, &self.req, Arc::new(list));
        Ok(false)
    }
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
                possible.union_with(&s);
                possible.union_with(&m);
                sure.union_with(&s);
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
