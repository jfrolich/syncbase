//! Index maintenance for the engine write path (RFC 0003 sections 5 and 8).
//!
//! [`DocEntries`] are the index entries of one live row version. A
//! [`DocChanges`] applies the document id rule to every row a write path
//! touches and collects one L0 file, the delete-set additions, the id
//! counters and the statistics. [`publish_index_file`] uploads that file and
//! runs the engine's merge policy, returning the next index manifest without
//! saving it: the caller saves the manifest once, together with its rows.

use std::collections::{BTreeMap, BTreeSet};

use super::docset64::DocSet64;
use super::file::{index_object_key, IndexFileBuilder, IndexFileMeta, IndexSource, StoreIndex};
use super::frame::{Posting, DELETE_INDEX, DOC_INDEX, SYNC_GROUP_INDEX};
use super::merge::{merge_index_files, DeleteSets, MergeOptions};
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

/// Number of files at one level that triggers a merge into the next level.
pub const INDEX_FAN_IN: usize = 8;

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

    /// Encode this write's L0 file, or `None` when it writes no posting.
    pub fn build_file(&self, id: &str, level: u8) -> Result<Option<(Vec<u8>, IndexFileMeta)>> {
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
        let mut b = IndexFileBuilder::new(id, level).with_analyzers(schema_analyzers(self.schema));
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

/// Union of the `__del` lists of every file in `index`.
pub fn load_delete_sets<O: ObjectStore + ?Sized>(
    objects: &O,
    index: &IndexManifest,
) -> Result<DeleteSets> {
    let mut out = DeleteSets::new();
    for f in &index.files {
        let src = StoreIndex::open(objects, index_object_key(&f.id))?;
        for model in index.next_doc_id.keys() {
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
    /// Index files of the next manifest, oldest first.
    pub files: Vec<IndexFileMeta>,
    /// Delete set after the save.
    pub deleted: DeleteSets,
    /// Object keys of files that stop being referenced; delete after the save.
    pub obsolete: Vec<String>,
}

/// Upload `new_file` (an L0 file, may be `None`) and apply the merge policy:
/// whenever a level holds [`INDEX_FAN_IN`] files they are merged, oldest
/// first, into one file of the next level (size-tiered, so files of one level
/// may overlap in keys but never in ids: every file of a deeper level holds
/// older ids). A merge that covers every file of the index also drops the
/// deleted postings' delete lists and empties the delete set.
///
/// Nothing is saved: the caller writes the manifest with `files` and
/// installs `deleted` only after the save succeeds.
pub fn publish_index_file<O: ObjectStore + ?Sized>(
    objects: &O,
    files: &[IndexFileMeta],
    deleted: &DeleteSets,
    new_file: Option<(Vec<u8>, IndexFileMeta)>,
    new_deleted: &BTreeMap<String, BTreeSet<u64>>,
    mut next_id: impl FnMut() -> String,
) -> Result<IndexPublish> {
    let mut files = files.to_vec();
    let mut deleted = deleted.clone();
    extend_delete_sets(&mut deleted, new_deleted);
    let mut obsolete = Vec::new();
    if let Some((bytes, meta)) = new_file {
        objects.put(&index_object_key(&meta.id), bytes)?;
        files.push(meta);
    }
    let mut level = 0u8;
    loop {
        let at: Vec<usize> = (0..files.len())
            .filter(|&i| files[i].level == level)
            .collect();
        if at.len() < INDEX_FAN_IN {
            if files.iter().any(|f| f.level > level) {
                level += 1;
                continue;
            }
            break;
        }
        let whole = at.len() == files.len();
        let inputs: Vec<IndexFileMeta> = at.iter().map(|&i| files[i].clone()).collect();
        let outputs = merge_files(objects, &inputs, &deleted, level + 1, whole, &mut next_id)?;
        if whole {
            deleted.clear();
        }
        let pos = at[0];
        files.retain(|f| f.level != level);
        for (j, meta) in outputs.into_iter().enumerate() {
            files.insert(pos + j, meta);
        }
        obsolete.extend(inputs.iter().map(|f| index_object_key(&f.id)));
        level += 1;
    }
    Ok(IndexPublish {
        files,
        deleted,
        obsolete,
    })
}

/// Merge every file of the index into at most one file (`compact_all`),
/// dropping deleted postings and the delete lists. A no-op when the index is
/// one file with nothing deleted.
pub fn merge_all_index_files<O: ObjectStore + ?Sized>(
    objects: &O,
    files: &[IndexFileMeta],
    deleted: &DeleteSets,
    mut next_id: impl FnMut() -> String,
) -> Result<IndexPublish> {
    let nothing_deleted = deleted.values().all(DocSet64::is_empty);
    if files.is_empty() || (files.len() == 1 && nothing_deleted) {
        return Ok(IndexPublish {
            files: files.to_vec(),
            deleted: deleted.clone(),
            obsolete: Vec::new(),
        });
    }
    let level = files.iter().map(|f| f.level).max().unwrap_or(0).max(1);
    let outputs = merge_files(objects, files, deleted, level, true, &mut next_id)?;
    Ok(IndexPublish {
        files: outputs,
        deleted: DeleteSets::new(),
        obsolete: files.iter().map(|f| index_object_key(&f.id)).collect(),
    })
}

fn merge_files<O: ObjectStore + ?Sized>(
    objects: &O,
    inputs: &[IndexFileMeta],
    deleted: &DeleteSets,
    level: u8,
    whole: bool,
    next_id: &mut dyn FnMut() -> String,
) -> Result<Vec<IndexFileMeta>> {
    let sources: Vec<StoreIndex<'_, O>> = inputs
        .iter()
        .map(|f| StoreIndex::open(objects, index_object_key(&f.id)))
        .collect::<Result<_>>()?;
    let refs: Vec<&dyn IndexSource> = sources.iter().map(|s| s as &dyn IndexSource).collect();
    let mut analyzers = BTreeMap::new();
    for f in inputs {
        analyzers.extend(f.analyzers.clone());
    }
    let opts = MergeOptions {
        level,
        // One output file: the engine keeps files whole and counts them per level.
        target_file_bytes: usize::MAX,
        analyzers,
        drop_delete_lists: whole,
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
    level: u8,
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
    let mut b = IndexFileBuilder::new(id, level).with_analyzers(schema_analyzers(schema));
    for (k, mut ps) in lists {
        ps.sort_by_key(|p| p.doc_id);
        b.add_list(&k, ps)?;
    }
    b.finish().map(Some)
}
