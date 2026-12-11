//! Index maintenance for the engine write path (RFC 0003 sections 5 and 8).
//!
//! [`DocEntries`] are the index entries of one live row version. A
//! [`DocChanges`] applies the document id rule to every row a write path
//! touches and collects one tier-0 file, the delete-set additions, the id
//! counters and the statistics. [`publish_index_file`] uploads that file as
//! a new tier-0 run, returning the next index manifest without saving it:
//! the caller saves the manifest once, together with its rows. The run
//! policy of [`super::runs`] (shared with the server) runs as the engine's
//! index merge jobs.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::file::{index_object_key, IndexFileBuilder, IndexFileMeta, IndexSource, StoreIndex};
use super::frame::{Posting, DELETE_INDEX, DOC_INDEX, SYNC_GROUP_INDEX};
use super::merge::DeleteSets;
use super::runs::{add_dead, run_files, IndexRun};
use crate::block_transform::BlockTransformerRef;
use crate::error::Result;
use crate::manifest::{FieldStats, IndexManifest};
use crate::schema::{
    full_text_index_name, tokenize_full_text_counts, SchemaDescriptor, FULL_TEXT_INDEX_PREFIX,
};
use crate::segment::PostingKey;
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState, Value};

/// Analyzer id recorded for every full-text field: today's
/// [`crate::schema::tokenize_full_text`] (split on non-alphanumeric
/// characters, lowercase). RFC 0003 section 9.5 names its Phase 5 successor
/// `word_v1`.
pub const ANALYZER_ID: &str = "word_v0";

/// Index entries of one live row version (RFC 0003 section 8.1, step 1).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DocEntries {
    /// Lists without payload: `(index name, key)` for equality, compound,
    /// `__ord:` and `__sg` entries.
    pub plain: BTreeSet<(String, String)>,
    /// `(__ft:<field>, token)` with the token's frequency in the field.
    pub full_text: BTreeMap<(String, String), u32>,
    /// Field length in tokens of every full-text field holding at least one.
    pub field_lens: BTreeMap<String, u32>,
}

impl DocEntries {
    /// Entries of `row`, or `None` for a tombstone (which has no document).
    ///
    /// Equality, compound and `__ord:` keys come from
    /// [`SchemaDescriptor::extract_plain_index_keys`]; full-text tokens use the same
    /// tokenizer with frequencies ([`tokenize_full_text_counts`]); `__sg`
    /// holds one key per sync group, or `""` for a row without groups.
    pub fn of(schema: &SchemaDescriptor, model: &str, row: &RowState) -> Option<Self> {
        Self::of_parts(schema, model, row, true)
    }

    /// [`Self::of`], without the full-text entries unless `text`.
    pub fn of_parts(schema: &SchemaDescriptor, model: &str, row: &RowState, text: bool) -> Option<Self> {
        if row.is_deleted() {
            return None;
        }
        let mut e = DocEntries::default();
        e.plain.extend(schema.extract_plain_index_keys(model, row));
        if row.sync_groups.is_empty() {
            e.plain
                .insert((SYNC_GROUP_INDEX.to_string(), String::new()));
        }
        for g in &row.sync_groups {
            e.plain.insert((SYNC_GROUP_INDEX.to_string(), g.clone()));
        }
        if let Some(m) = schema.get_model(model).filter(|_| text) {
            for f in m.fields.iter().filter(|f| f.full_text) {
                let Some(Value::String(s)) = row.scalar_field(&f.name) else {
                    continue;
                };
                let (tokens, len) = tokenize_full_text_counts(s);
                if tokens.is_empty() {
                    continue;
                }
                let index = full_text_index_name(&f.name);
                e.field_lens.insert(f.name.clone(), len);
                for (t, tf) in tokens {
                    e.full_text.insert((index.clone(), t), tf);
                }
            }
        }
        Some(e)
    }

    /// Every posting of document `doc_id` (row id `row_id` of `model`),
    /// `__doc` included, in no particular order.
    pub fn postings(&self, model: &str, doc_id: u64, row_id: &str) -> Vec<(PostingKey, Posting)> {
        let mut out = Vec::with_capacity(self.plain.len() + self.full_text.len() + 1);
        out.push((
            PostingKey::index(model, DOC_INDEX, ""),
            Posting::row(doc_id, row_id),
        ));
        for (index, key) in &self.plain {
            out.push((PostingKey::index(model, index, key), Posting::plain(doc_id)));
        }
        for ((index, token), tf) in &self.full_text {
            let field = &index[FULL_TEXT_INDEX_PREFIX.len()..];
            let len = self.field_lens.get(field).copied().unwrap_or(0);
            out.push((
                PostingKey::index(model, index, token),
                Posting::full_text(doc_id, *tf, len),
            ));
        }
        out
    }
}

fn add_stats(
    stats: &mut BTreeMap<String, BTreeMap<String, FieldStats>>,
    model: &str,
    e: &DocEntries,
    sign: i64,
) {
    if e.field_lens.is_empty() {
        return;
    }
    let per_model = stats.entry(model.to_string()).or_default();
    for (field, len) in &e.field_lens {
        let s = per_model.entry(field.clone()).or_default();
        if sign > 0 {
            s.docs += 1;
            s.tokens += u64::from(*len);
        } else {
            s.docs = s.docs.saturating_sub(1);
            s.tokens = s.tokens.saturating_sub(u64::from(*len));
        }
        if *s == FieldStats::default() {
            per_model.remove(field);
        }
    }
    if per_model.is_empty() {
        stats.remove(model);
    }
}

/// Exact statistics recomputed from live rows (used by reindex and tests).
pub fn recount_stats<'a>(
    schema: &SchemaDescriptor,
    rows: impl IntoIterator<Item = (&'a RowKey, &'a RowState)>,
) -> BTreeMap<String, BTreeMap<String, FieldStats>> {
    let mut stats = BTreeMap::new();
    for (k, r) in rows {
        if let Some(e) = DocEntries::of(schema, &k.model, r) {
            add_stats(&mut stats, &k.model, &e, 1);
        }
    }
    stats
}

/// Analyzer id per `<model>.<field>` for every full-text field of `schema`.
pub fn schema_analyzers(schema: &SchemaDescriptor) -> BTreeMap<String, String> {
    schema
        .models
        .values()
        .flat_map(|m| {
            m.fields
                .iter()
                .filter(|f| f.full_text)
                .map(move |f| (format!("{}.{}", m.name, f.name), ANALYZER_ID.to_string()))
        })
        .collect()
}

/// The changes one write makes to the index: postings of new documents,
/// deleted ids, id counters and statistics. Rows must be applied at most once
/// each; ids are allocated in application order.
pub struct DocChanges<'s> {
    schema: std::borrow::Cow<'s, SchemaDescriptor>,
    transformer: BlockTransformerRef,
    /// Hashed while rows are applied (one probe per posting, no ordered
    /// search over long shared key prefixes); sorted once when the file is
    /// written.
    postings: ShardedPostings,
    deleted: BTreeMap<String, BTreeSet<u64>>,
    pub next_doc_id: BTreeMap<String, u64>,
    pub stats: BTreeMap<String, BTreeMap<String, FieldStats>>,
}

impl DocChanges<'static> {
    /// A [`DocChanges`] owning a copy of `schema`, for a job that keeps it
    /// between steps.
    pub fn owned(schema: &SchemaDescriptor, index: &IndexManifest) -> Self {
        Self {
            schema: std::borrow::Cow::Owned(schema.clone()),
            transformer: BlockTransformerRef::default(),
            postings: ShardedPostings::new(),
            deleted: BTreeMap::new(),
            next_doc_id: index.next_doc_id.clone(),
            stats: index.stats.clone(),
        }
    }
}

impl<'s> DocChanges<'s> {
    pub fn new(schema: &'s SchemaDescriptor, index: &IndexManifest) -> Self {
        Self {
            schema: std::borrow::Cow::Borrowed(schema),
            transformer: BlockTransformerRef::default(),
            postings: ShardedPostings::new(),
            deleted: BTreeMap::new(),
            next_doc_id: index.next_doc_id.clone(),
            stats: index.stats.clone(),
        }
    }

    /// Make room for the lists of about `rows` rows at once: a map that
    /// grows while a stepped job applies rows rehashes everything in one
    /// step.
    pub fn reserve_rows(&mut self, rows: usize) {
        self.postings.reserve(rows.saturating_mul(2));
    }

    /// Store this write's file ([`Self::build_file`], [`Self::file_writer`])
    /// through `transformer` (default: [`crate::IdentityBlockTransformer`]).
    pub fn with_block_transformer(mut self, transformer: BlockTransformerRef) -> Self {
        self.transformer = transformer;
        self
    }

    /// The document id rule (RFC 0003 section 8.1) for one row: `old` is the
    /// flushed version (row and its document id) when it is live and indexed,
    /// `new` the state being written. Returns the document id `new` carries:
    /// `old`'s id when the entries are equal (nothing is written), a newly
    /// allocated one when they differ and `new` is live, `None` for a
    /// tombstone.
    pub fn apply(
        &mut self,
        key: &RowKey,
        old: Option<(&RowState, u64)>,
        new: &RowState,
    ) -> Option<u64> {
        let new_e = DocEntries::of(&self.schema, &key.model, new);
        if let Some((old_row, old_id)) = old {
            let old_e = DocEntries::of(&self.schema, &key.model, old_row);
            if old_e.is_some() && old_e == new_e {
                return Some(old_id);
            }
            self.delete(key, old_e.as_ref(), old_id);
        }
        let e = new_e?;
        let next = self.next_doc_id.entry(key.model.clone()).or_insert(0);
        let id = *next;
        *next += 1;
        for (pk, p) in e.postings(&key.model, id, &key.id) {
            self.postings.push(pk, p);
        }
        add_stats(&mut self.stats, &key.model, &e, 1);
        Some(id)
    }

    /// Remove an indexed live row from the index (eviction).
    pub fn remove(&mut self, key: &RowKey, old_row: &RowState, old_id: u64) {
        let old_e = DocEntries::of(&self.schema, &key.model, old_row);
        self.delete(key, old_e.as_ref(), old_id);
    }

    fn delete(&mut self, key: &RowKey, old_e: Option<&DocEntries>, old_id: u64) {
        self.deleted
            .entry(key.model.clone())
            .or_default()
            .insert(old_id);
        if let Some(e) = old_e {
            add_stats(&mut self.stats, &key.model, e, -1);
        }
    }

    /// Ids this write adds to the delete set, per model.
    pub fn deleted(&self) -> &BTreeMap<String, BTreeSet<u64>> {
        &self.deleted
    }

    /// Whether the write changes nothing in the index files.
    pub fn is_empty(&self) -> bool {
        self.postings.is_empty() && self.deleted.is_empty()
    }

    /// Encode this write's file (a new run of tier 0), or `None` when it
    /// writes no posting. Takes the postings out (`deleted`, the counters
    /// and statistics stay).
    pub fn build_file(&mut self, id: &str) -> Result<Option<(Vec<u8>, IndexFileMeta)>> {
        let Some(mut w) = self.file_writer(id) else {
            return Ok(None);
        };
        w.add_lists_while(|_| true)?;
        w.finish().map(Some)
    }

    /// An incremental writer of this write's file ([`Self::build_file`]),
    /// or `None` when it writes no posting. Takes the postings out.
    pub fn file_writer(&mut self, id: &str) -> Option<DocFileWriter> {
        if self.is_empty() {
            return None;
        }
        let mut deletes: BTreeMap<PostingKey, Vec<Posting>> = BTreeMap::new();
        for (model, ids) in &self.deleted {
            deletes.insert(
                PostingKey::index(model.as_str(), DELETE_INDEX, ""),
                ids.iter().map(|&d| Posting::plain(d)).collect(),
            );
        }
        Some(DocFileWriter {
            builder: IndexFileBuilder::new(id)
                .with_analyzers(schema_analyzers(&self.schema))
                .with_block_transformer(self.transformer.clone()),
            unsorted: std::mem::take(&mut self.postings).into_lists(),
            runs: Vec::new(),
            heap: None,
            deletes: deletes.into_iter().peekable(),
        })
    }

    /// Postings collected so far (a measure of the work left in the file).
    pub fn posting_lists(&self) -> usize {
        self.postings.len()
    }
}

/// Shards of [`ShardedPostings`]: a shard that grows rehashes only its own
/// lists, so no single posting of a stepped flush pays for rehashing them
/// all (a 50k-row flush has about 250,000 lists: one map rehashed them in
/// one unit of 18 ms natively, RFC 0004 section 10.8).
const POSTING_SHARDS: usize = 64;

/// The lists of a write by key, in [`POSTING_SHARDS`] hash maps.
struct ShardedPostings {
    shards: Vec<HashMap<PostingKey, Vec<Posting>>>,
    len: usize,
}

impl Default for ShardedPostings {
    fn default() -> Self {
        Self::new()
    }
}

type PostingLists = std::iter::Flatten<std::vec::IntoIter<HashMap<PostingKey, Vec<Posting>>>>;

impl ShardedPostings {
    fn new() -> Self {
        Self {
            shards: (0..POSTING_SHARDS).map(|_| HashMap::new()).collect(),
            len: 0,
        }
    }

    /// The shard of `key`: a cheap mix of its bytes (the shard's map hashes
    /// the key again for its own buckets).
    fn shard(key: &PostingKey) -> usize {
        let mut h = (key.index_name.len() as u64) << 32 ^ key.key_value.len() as u64;
        for bytes in [key.index_name.as_bytes(), key.key_value.as_bytes()] {
            let mut words = bytes.chunks_exact(8);
            for w in &mut words {
                let x = u64::from_le_bytes(w.try_into().expect("eight bytes"));
                h = (h ^ x).wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(29);
            }
            for b in words.remainder() {
                h = (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
        ((h ^ (h >> 33)) % POSTING_SHARDS as u64) as usize
    }

    fn reserve(&mut self, lists: usize) {
        let each = lists / POSTING_SHARDS + 1;
        for m in &mut self.shards {
            m.reserve(each);
        }
    }

    fn push(&mut self, key: PostingKey, p: Posting) {
        let shard = &mut self.shards[Self::shard(&key)];
        match shard.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut e) => e.get_mut().push(p),
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(vec![p]);
                self.len += 1;
            }
        }
    }

    fn len(&self) -> usize {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn into_lists(self) -> PostingLists {
        self.shards.into_iter().flatten()
    }
}

/// Lists sorted per step: a step sorts at most this many (a bounded step,
/// RFC 0004 section 10.3), and the file merges the sorted runs.
const SORT_RUN: usize = 512;
/// Budget units of sorting one run: enough that a timed budget looks at the
/// clock after each ([`crate::StepBudget::spend`] does every few units).
pub const SORT_RUN_UNITS: u64 = 8;

/// Lists in descending key order: the least is popped off the end.
type SortedRun = Vec<(PostingKey, Vec<Posting>)>;

/// The file of a [`DocChanges`] being encoded list by list.
pub struct DocFileWriter {
    builder: IndexFileBuilder,
    /// Lists not sorted yet, taken [`SORT_RUN`] at a time into `runs`.
    unsorted: PostingLists,
    runs: Vec<SortedRun>,
    /// Min-heap of the indexes of `runs` with lists left, by their least
    /// list's key; built once every run is sorted.
    heap: Option<Vec<usize>>,
    deletes: std::iter::Peekable<std::collections::btree_map::IntoIter<PostingKey, Vec<Posting>>>,
}

/// What [`DocFileWriter::add_lists_while`] asks its pacing closure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListPace {
    /// Work done: this many units (a list is one per [`LIST_UNIT_POSTINGS`]
    /// postings, at least one; a sorted run is [`SORT_RUN_UNITS`]).
    Spent(u64),
    /// A list of [`LARGE_LIST`] postings or more is next: go on only when it
    /// can be the first work of a step (one of 16,000 postings took 3 ms in
    /// WASM, past a step's budget when it came last: RFC 0004 section 10.8).
    Large,
}

/// Postings of a list that make it [`ListPace::Large`].
pub const LARGE_LIST: usize = 2048;
/// Postings per unit a list spends.
pub const LIST_UNIT_POSTINGS: usize = 256;

impl DocFileWriter {
    /// Add up to `max` lists in key order; `true` once every list is in.
    pub fn add_lists(&mut self, max: usize) -> Result<bool> {
        let mut left = max;
        self.add_lists_while(|p| match p {
            ListPace::Spent(n) => {
                left = left.saturating_sub(n as usize);
                left > 0
            }
            ListPace::Large => true,
        })
    }

    /// Add lists in key order while `more` says so ([`ListPace`]: asked after
    /// each list and each sorted run, and before a large list); `true` once
    /// every list is in.
    pub fn add_lists_while(&mut self, mut more: impl FnMut(ListPace) -> bool) -> Result<bool> {
        // Sort the lists a run at a time.
        loop {
            let mut run: SortedRun = self.unsorted.by_ref().take(SORT_RUN).collect();
            if run.is_empty() {
                break;
            }
            run.sort_unstable_by(|a, b| b.0.cmp(&a.0));
            self.runs.push(run);
            if !more(ListPace::Spent(SORT_RUN_UNITS)) {
                return Ok(false);
            }
        }
        // The runs and `deletes` are disjoint (no row list is named `__del`)
        // and each sorted: merge them in key order (`heap`: the runs with
        // lists left, least head first).
        if self.heap.is_none() {
            let mut heap: Vec<usize> = (0..self.runs.len()).filter(|&i| !self.runs[i].is_empty()).collect();
            for i in (0..heap.len() / 2).rev() {
                sift_down(&mut heap, i, &self.runs);
            }
            self.heap = Some(heap);
        }
        loop {
            let heap = self.heap.as_mut().expect("heap");
            let least = heap.first().map(|&i| (i, &self.runs[i].last().expect("a list").0));
            let take_delete = match (least, self.deletes.peek()) {
                (None, None) => return Ok(true),
                (Some(_), None) => false,
                (None, Some(_)) => true,
                (Some((_, k)), Some((kd, _))) => kd < k,
            };
            let next_len = match least {
                Some((i, _)) if !take_delete => self.runs[i].last().map_or(0, |l| l.1.len()),
                _ => self.deletes.peek().map_or(0, |l| l.1.len()),
            };
            if next_len >= LARGE_LIST && !more(ListPace::Large) {
                return Ok(false);
            }
            let (k, ps) = match least {
                Some((i, _)) if !take_delete => {
                    let list = self.runs[i].pop().expect("a list");
                    if self.runs[i].is_empty() {
                        let last = heap.pop().expect("a run");
                        if !heap.is_empty() {
                            heap[0] = last;
                        }
                    }
                    if !heap.is_empty() {
                        sift_down(heap, 0, &self.runs);
                    }
                    list
                }
                _ => self.deletes.next().expect("a list"),
            };
            self.builder.add_list(&k, ps)?;
            if !more(ListPace::Spent(1 + (next_len / LIST_UNIT_POSTINGS) as u64)) {
                let heap = self.heap.as_ref().expect("heap");
                return Ok(self.deletes.peek().is_none() && heap.is_empty());
            }
        }
    }

    pub fn finish(self) -> Result<(Vec<u8>, IndexFileMeta)> {
        self.builder.finish()
    }
}

/// Restore the heap order of `heap` (run indexes by their least key) below
/// position `i`.
fn sift_down(heap: &mut [usize], mut i: usize, runs: &[SortedRun]) {
    let key = |r: usize| &runs[r].last().expect("a list").0;
    loop {
        let (l, r) = (2 * i + 1, 2 * i + 2);
        let mut least = i;
        if l < heap.len() && key(heap[l]) < key(heap[least]) {
            least = l;
        }
        if r < heap.len() && key(heap[r]) < key(heap[least]) {
            least = r;
        }
        if least == i {
            return;
        }
        heap.swap(i, least);
        i = least;
    }
}

/// Union of the `__del` lists of every file in `runs`, files written with
/// `transformer`.
pub fn load_delete_sets<O: ObjectStore + ?Sized>(
    objects: &O,
    runs: &[IndexRun],
    models: impl IntoIterator<Item = String> + Clone,
    transformer: &BlockTransformerRef,
) -> Result<DeleteSets> {
    let mut out = DeleteSets::new();
    for f in run_files(runs).filter(|f| f.deletes > 0) {
        let src = StoreIndex::open_with(objects, index_object_key(&f.id), transformer)?;
        for model in models.clone() {
            let key = PostingKey::index(model.as_str(), DELETE_INDEX, "");
            if key < f.min_key || key > f.max_key {
                continue;
            }
            for p in src.read_list(&key)? {
                out.entry(model.clone()).or_default().insert(p.doc_id);
            }
        }
    }
    out.retain(|_, s| !s.is_empty());
    Ok(out)
}

/// Add `ids` to `sets`.
pub fn extend_delete_sets(sets: &mut DeleteSets, ids: &BTreeMap<String, BTreeSet<u64>>) {
    for (model, ids) in ids {
        let set = sets.entry(model.clone()).or_default();
        for &d in ids {
            set.insert(d);
        }
    }
}

/// Result of [`publish_index_file`]: what the caller's manifest save makes
/// live.
pub struct IndexPublish {
    /// Runs of the next manifest, oldest first.
    pub runs: Vec<IndexRun>,
    /// Delete set after the save.
    pub deleted: DeleteSets,
    /// Object keys of files that stop being referenced; delete after the save.
    pub obsolete: Vec<String>,
}

/// Upload `new_file` (a write's file, may be `None`) as a new run of tier
/// 0, count the documents `new_deleted` supersedes against their runs and
/// add them to the delete set. Merges the run policy makes due are the
/// engine's index merge jobs (`crate::engine::JobRequest::IndexMerge`).
///
/// Nothing is saved: the caller writes the manifest with `runs` and
/// installs `deleted` only after the save succeeds.
pub fn publish_index_file<O: ObjectStore + ?Sized>(
    objects: &O,
    runs: &[IndexRun],
    deleted: &DeleteSets,
    new_file: Option<(Vec<u8>, IndexFileMeta)>,
    new_deleted: &BTreeMap<String, BTreeSet<u64>>,
) -> Result<IndexPublish> {
    let mut runs = runs.to_vec();
    add_dead(&mut runs, new_deleted);
    let mut deleted = deleted.clone();
    extend_delete_sets(&mut deleted, new_deleted);
    if let Some((bytes, meta)) = new_file {
        objects.put(&index_object_key(&meta.id), bytes)?;
        runs.extend(IndexRun::new(0, vec![meta]));
    }
    Ok(IndexPublish {
        runs,
        deleted,
        obsolete: Vec::new(),
    })
}

/// Build one index file over `docs` (rows with their document ids, any
/// order), for a reindex, stored through `transformer`. Returns `None` when
/// there is no live document.
pub fn build_full_index(
    schema: &SchemaDescriptor,
    docs: impl IntoIterator<Item = (RowKey, u64, DocEntries)>,
    id: &str,
    transformer: &BlockTransformerRef,
) -> Result<Option<(Vec<u8>, IndexFileMeta)>> {
    let mut lists: BTreeMap<PostingKey, Vec<Posting>> = BTreeMap::new();
    for (key, doc, e) in docs {
        for (pk, p) in e.postings(&key.model, doc, &key.id) {
            lists.entry(pk).or_default().push(p);
        }
    }
    if lists.is_empty() {
        return Ok(None);
    }
    let mut b = IndexFileBuilder::new(id)
        .with_analyzers(schema_analyzers(schema))
        .with_block_transformer(transformer.clone());
    for (k, mut ps) in lists {
        ps.sort_by_key(|p| p.doc_id);
        b.add_list(&k, ps)?;
    }
    b.finish().map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A 50k-row flush wrote about 250,000 lists into one map, which rehashed them
    /// all in one unit of a stepped flush (18 ms natively, RFC 0004 section 10.8).
    /// Spread over the shards, the largest shard holds about its share, so the
    /// largest rehash is about 1/64 of that.
    #[test]
    fn posting_shards_split_a_flush_evenly() {
        let mut m = ShardedPostings::new();
        for i in 0..50_000u64 {
            let team = ["eng", "des", "plt"][(i % 3) as usize];
            let sort = (i * 7919) % 1_000_003;
            for (index, value) in [
                ("identifier", format!("s:{}-{}", team.to_uppercase(), 1000 + i / 3)),
                ("__ord:sortOrder", format!("n:{sort:020}")),
                ("__ordx:team_status_order", format!("s:{team}\u{0}s:todo\u{0}n:{sort:020}")),
                ("__ordx:cycle_status_order", format!("s:c{}\u{0}s:todo\u{0}n:{sort:020}", i % 5)),
                ("title", format!("token{}", i % 97)),
            ] {
                m.push(PostingKey::index("Issue", index, value), Posting::plain(i));
            }
        }
        let largest = m.shards.iter().map(HashMap::len).max().unwrap();
        let share = m.len() / POSTING_SHARDS;
        assert!(m.len() > 200_000, "{}", m.len());
        assert!(largest < share * 3 / 2, "largest shard {largest}, share {share}");
        assert_eq!(m.into_lists().count(), 200_097);
    }

    /// A list of 16,000 postings went in as one unit wherever it fell in a
    /// step, and a step that met it last ran 3 ms past its budget in WASM.
    #[test]
    fn a_large_list_waits_for_the_start_of_a_step() {
        let mut m = ShardedPostings::new();
        for i in 0..100u64 {
            m.push(PostingKey::index("Issue", "identifier", format!("s:a{i:03}")), Posting::plain(i));
        }
        for i in 0..(LARGE_LIST as u64 * 4) {
            m.push(PostingKey::index("Issue", "teamId", "s:eng"), Posting::plain(i));
        }
        let mut w = DocFileWriter {
            builder: IndexFileBuilder::new("idx-test"),
            unsorted: m.into_lists(),
            runs: Vec::new(),
            heap: None,
            deletes: BTreeMap::new().into_iter().peekable(),
        };
        // A step that already did work: the large list is left for the next one.
        let mut spent = 0;
        let done = w
            .add_lists_while(|p| match p {
                ListPace::Spent(n) => {
                    spent += n;
                    true
                }
                ListPace::Large => false,
            })
            .unwrap();
        assert!(!done);
        assert_eq!(spent, SORT_RUN_UNITS + 100, "the small lists went in, the large one did not");
        // The next step starts with it, and it spends by its size.
        let mut paces = Vec::new();
        assert!(w
            .add_lists_while(|p| {
                paces.push(p);
                true
            })
            .unwrap());
        assert_eq!(paces, vec![ListPace::Large, ListPace::Spent(1 + 4 * LARGE_LIST as u64 / LIST_UNIT_POSTINGS as u64)]);
    }
}
