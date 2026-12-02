//! Index maintenance for the engine write path (RFC 0003 sections 5 and 8).
//!
//! [`DocEntries`] are the index entries of one live row version. A
//! [`DocChanges`] applies the document id rule to every row a write path
//! touches and collects one tier-0 file, the delete-set additions, the id
//! counters and the statistics. [`publish_index_file`] uploads that file and
//! runs the compaction policy of [`super::runs`] (shared with the server), returning the next index manifest without
//! saving it: the caller saves the manifest once, together with its rows.

use std::collections::{BTreeMap, BTreeSet};

use super::file::{index_object_key, IndexFileBuilder, IndexFileMeta, IndexSource, StoreIndex};
use super::frame::{Posting, DELETE_INDEX, DOC_INDEX, SYNC_GROUP_INDEX};
use super::merge::{merge_index_files, DeleteSets, MergeOptions};
use super::runs::{
    add_dead, pick_run_job, run_files, runs_after_job, IndexRun, RunJob, INDEX_FAN_IN,
};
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
    /// [`SchemaDescriptor::extract_index_keys`]; full-text tokens use the same
    /// tokenizer with frequencies ([`tokenize_full_text_counts`]); `__sg`
    /// holds one key per sync group, or `""` for a row without groups.
    pub fn of(schema: &SchemaDescriptor, model: &str, row: &RowState) -> Option<Self> {
        if row.is_deleted() {
            return None;
        }
        let mut e = DocEntries::default();
        for (index, key) in schema.extract_index_keys(model, row) {
            if !index.starts_with(FULL_TEXT_INDEX_PREFIX) {
                e.plain.insert((index, key));
            }
        }
        if row.sync_groups.is_empty() {
            e.plain
                .insert((SYNC_GROUP_INDEX.to_string(), String::new()));
        }
        for g in &row.sync_groups {
            e.plain.insert((SYNC_GROUP_INDEX.to_string(), g.clone()));
        }
        if let Some(m) = schema.get_model(model) {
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
    schema: &'s SchemaDescriptor,
    postings: BTreeMap<PostingKey, Vec<Posting>>,
    deleted: BTreeMap<String, BTreeSet<u64>>,
    pub next_doc_id: BTreeMap<String, u64>,
    pub stats: BTreeMap<String, BTreeMap<String, FieldStats>>,
}

impl<'s> DocChanges<'s> {
    pub fn new(schema: &'s SchemaDescriptor, index: &IndexManifest) -> Self {
        Self {
            schema,
            postings: BTreeMap::new(),
            deleted: BTreeMap::new(),
            next_doc_id: index.next_doc_id.clone(),
            stats: index.stats.clone(),
        }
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
        let new_e = DocEntries::of(self.schema, &key.model, new);
        if let Some((old_row, old_id)) = old {
            let old_e = DocEntries::of(self.schema, &key.model, old_row);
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
            self.postings.entry(pk).or_default().push(p);
        }
        add_stats(&mut self.stats, &key.model, &e, 1);
        Some(id)
    }

    /// Remove an indexed live row from the index (eviction).
    pub fn remove(&mut self, key: &RowKey, old_row: &RowState, old_id: u64) {
        let old_e = DocEntries::of(self.schema, &key.model, old_row);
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
    /// writes no posting.
    pub fn build_file(&self, id: &str) -> Result<Option<(Vec<u8>, IndexFileMeta)>> {
        if self.is_empty() {
            return Ok(None);
        }
        let mut lists: BTreeMap<PostingKey, Vec<Posting>> = BTreeMap::new();
        for (model, ids) in &self.deleted {
            lists.insert(
                PostingKey::index(model.as_str(), DELETE_INDEX, ""),
                ids.iter().map(|&d| Posting::plain(d)).collect(),
            );
        }
        let mut b = IndexFileBuilder::new(id).with_analyzers(schema_analyzers(self.schema));
        // `postings` and `lists` are disjoint (no row list is named `__del`)
        // and both sorted: interleave them in key order.
        let mut a = self.postings.iter().peekable();
        let mut d = lists.iter().peekable();
        loop {
            let take_a = match (a.peek(), d.peek()) {
                (None, None) => break,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (Some((ka, _)), Some((kd, _))) => ka < kd,
            };
            let (k, ps) = if take_a { a.next() } else { d.next() }.expect("peeked");
            b.add_list(k, ps.iter().cloned())?;
        }
        b.finish().map(Some)
    }
}

/// Union of the `__del` lists of every file in `runs`.
pub fn load_delete_sets<O: ObjectStore + ?Sized>(
    objects: &O,
    runs: &[IndexRun],
    models: impl IntoIterator<Item = String> + Clone,
) -> Result<DeleteSets> {
    let mut out = DeleteSets::new();
    for f in run_files(runs).filter(|f| f.deletes > 0) {
        let src = StoreIndex::open(objects, index_object_key(&f.id))?;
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

/// Result of [`publish_index_file`] or [`merge_all_index_files`]: what the
/// caller's manifest save makes live.
pub struct IndexPublish {
    /// Runs of the next manifest, oldest first.
    pub runs: Vec<IndexRun>,
    /// Delete set after the save.
    pub deleted: DeleteSets,
    /// Object keys of files that stop being referenced; delete after the save.
    pub obsolete: Vec<String>,
}

/// Upload `new_file` (a consolidation's file, may be `None`) as a new run of
/// tier 0, count the documents `new_deleted` supersedes against their runs,
/// and run the compaction policy of [`super::runs`] until no job is due
/// (tier merges into one file per run, and reclaims). The delete set after
/// a merge is re-read from the remaining files, since merges drop the
/// entries the delete rule allows.
///
/// Nothing is saved: the caller writes the manifest with `runs` and
/// installs `deleted` only after the save succeeds.
pub fn publish_index_file<O: ObjectStore + ?Sized>(
    objects: &O,
    runs: &[IndexRun],
    deleted: &DeleteSets,
    new_file: Option<(Vec<u8>, IndexFileMeta)>,
    new_deleted: &BTreeMap<String, BTreeSet<u64>>,
    next_id: impl FnMut() -> String,
) -> Result<IndexPublish> {
    let mut runs = runs.to_vec();
    add_dead(&mut runs, new_deleted);
    let mut deleted = deleted.clone();
    extend_delete_sets(&mut deleted, new_deleted);
    if let Some((bytes, meta)) = new_file {
        objects.put(&index_object_key(&meta.id), bytes)?;
        runs.extend(IndexRun::new(0, vec![meta]));
    }
    compact_runs(objects, runs, deleted, false, next_id)
}

/// Merge every run into one (`compact_all`), dropping deleted postings and
/// every delete list. A no-op when the index is one run with nothing to drop.
pub fn merge_all_index_files<O: ObjectStore + ?Sized>(
    objects: &O,
    runs: &[IndexRun],
    deleted: &DeleteSets,
    next_id: impl FnMut() -> String,
) -> Result<IndexPublish> {
    compact_runs(objects, runs.to_vec(), deleted.clone(), true, next_id)
}

fn compact_runs<O: ObjectStore + ?Sized>(
    objects: &O,
    mut runs: Vec<IndexRun>,
    mut deleted: DeleteSets,
    force: bool,
    mut next_id: impl FnMut() -> String,
) -> Result<IndexPublish> {
    let mut obsolete = Vec::new();
    let mut force = force;
    let models: BTreeSet<String> = runs
        .iter()
        .flat_map(|r| r.doc_ranges.keys().cloned())
        .chain(deleted.keys().cloned())
        .collect();
    while let Some(job) = pick_run_job(&runs, INDEX_FAN_IN, force) {
        force = false;
        let outputs = merge_job_files(objects, &job, &deleted, &mut next_id)?;
        obsolete.extend(job.input_file_ids().iter().map(|id| index_object_key(id)));
        runs = runs_after_job(&runs, &job, outputs);
        deleted = load_delete_sets(objects, &runs, models.iter().cloned())?;
    }
    Ok(IndexPublish {
        runs,
        deleted,
        obsolete,
    })
}

/// Run `job` synchronously into one output file (the engine keeps one file
/// per run).
fn merge_job_files<O: ObjectStore + ?Sized>(
    objects: &O,
    job: &RunJob,
    deleted: &DeleteSets,
    next_id: &mut dyn FnMut() -> String,
) -> Result<Vec<IndexFileMeta>> {
    let sources: Vec<StoreIndex<'_, O>> = job
        .inputs
        .iter()
        .flat_map(|r| &r.files)
        .map(|f| StoreIndex::open(objects, index_object_key(&f.id)))
        .collect::<Result<_>>()?;
    let refs: Vec<&dyn IndexSource> = sources.iter().map(|s| s as &dyn IndexSource).collect();
    let opts = MergeOptions {
        // One output file: the engine keeps one file per run.
        target_file_bytes: usize::MAX,
        analyzers: job.analyzers(),
        keep_deletes: Some(job.keep_deletes.clone()),
        ..MergeOptions::default()
    };
    let mut outputs = Vec::new();
    merge_index_files(&refs, deleted, &opts, next_id, |bytes, meta| {
        objects.put(&index_object_key(&meta.id), bytes)?;
        outputs.push(meta);
        Ok(())
    })?;
    Ok(outputs)
}

/// Build one index file over `docs` (rows with their document ids, any
/// order), for a reindex. Returns `None` when there is no live document.
pub fn build_full_index(
    schema: &SchemaDescriptor,
    docs: impl IntoIterator<Item = (RowKey, u64, DocEntries)>,
    id: &str,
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
    let mut b = IndexFileBuilder::new(id).with_analyzers(schema_analyzers(schema));
    for (k, mut ps) in lists {
        ps.sort_by_key(|p| p.doc_id);
        b.add_list(&k, ps)?;
    }
    b.finish().map(Some)
}
