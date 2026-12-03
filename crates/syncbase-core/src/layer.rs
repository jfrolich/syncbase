use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;

use crate::error::Result;
use crate::index::maintain::DocEntries;
use crate::manifest::{FieldStats, Manifest, SegmentMeta};
use crate::protocol::SyncFilter;
use crate::query::index_exec::view_exec::{self, TailMasks};
use crate::query::index_exec::{IndexExplain, ReadCaches, ScanSpec};
use crate::query::{AggregateResult, QueryLimits, QueryResult, QuerySpec};
use crate::query::DocSet;
use crate::schema::{SchemaDescriptor, FULL_TEXT_INDEX_PREFIX};
use crate::segment::{SegmentFooter, SegmentReader};
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState};

/// A full-text field of one in-memory row: its length in tokens and its
/// distinct tokens (ascending) with their frequencies, as an index file
/// stores them for a document (RFC 0003 section 9.5).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TextDoc {
    pub len: u32,
    pub tokens: Vec<(String, u32)>,
}

impl TextDoc {
    /// Frequency of `token` in the field (0 when absent).
    pub fn tf(&self, token: &str) -> u32 {
        self.tokens
            .binary_search_by(|(t, _)| t.as_str().cmp(token))
            .map_or(0, |i| self.tokens[i].1)
    }
}

/// Postings of the rows of one model in one [`MemLayer`], in the keyspace
/// of index files (equality, compound, `__ord:`, `__ft:` and `__sg` lists,
/// [`DocEntries`]) over slot numbers instead of document ids.
///
/// Every row of the layer (tombstones included) holds a slot while it is in
/// the layer; slots of removed rows are reused. A query maps slots into its
/// own document id space (`crate::query::index_exec`), so in-memory rows
/// take part in the same set algebra as indexed documents.
#[derive(Debug, Default, Clone)]
pub struct ModelPostings {
    /// Slot to row key.
    keys: Vec<Option<RowKey>>,
    /// Row id to slot.
    slot_of: HashMap<String, u32>,
    free: Vec<u32>,
    /// Slots of live (not deleted) rows.
    live: DocSet,
    /// Index name, then key, then the slots holding it.
    lists: BTreeMap<String, BTreeMap<String, DocSet>>,
    /// Full-text field, then slot, then the field's tokens.
    text: BTreeMap<String, HashMap<u32, TextDoc>>,
    /// Per full-text field: live rows with a token in it and their summed
    /// lengths (the layer's share of `manifest.index.stats`).
    field_stats: BTreeMap<String, FieldStats>,
}

impl ModelPostings {
    /// Slots of live rows.
    pub fn live(&self) -> &DocSet {
        &self.live
    }

    /// Row key of `slot`.
    pub fn key(&self, slot: u32) -> Option<&RowKey> {
        self.keys.get(slot as usize).and_then(Option::as_ref)
    }

    /// Slot of row `id`.
    pub fn slot(&self, id: &str) -> Option<u32> {
        self.slot_of.get(id).copied()
    }

    /// Slots of live rows holding `(index, key)`.
    pub fn list(&self, index: &str, key: &str) -> Option<&DocSet> {
        self.lists.get(index)?.get(key)
    }

    /// Every key of `index` with its slots, ascending by key.
    pub fn index(&self, index: &str) -> Option<&BTreeMap<String, DocSet>> {
        self.lists.get(index)
    }

    /// Keys of `index` within `(lo, hi)`, ascending.
    pub fn range<'s>(
        &'s self,
        index: &str,
        lo: Bound<&str>,
        hi: Bound<&str>,
    ) -> Box<dyn DoubleEndedIterator<Item = (&'s str, &'s DocSet)> + 's> {
        let Some(keys) = self.lists.get(index) else {
            return Box::new(std::iter::empty());
        };
        if bounds_empty(lo, hi) {
            return Box::new(std::iter::empty());
        }
        Box::new(
            keys.range::<str, _>((lo, hi))
                .map(|(k, s)| (k.as_str(), s)),
        )
    }

    /// Statistics of the layer's live rows per full-text field.
    pub fn field_stats(&self) -> &BTreeMap<String, FieldStats> {
        &self.field_stats
    }

    /// The full-text field `field` of the row in `slot`.
    pub fn text(&self, field: &str, slot: u32) -> Option<&TextDoc> {
        self.text.get(field)?.get(&slot)
    }

    fn slot_for(&mut self, key: &RowKey) -> u32 {
        if let Some(&s) = self.slot_of.get(key.id.as_str()) {
            return s;
        }
        let s = match self.free.pop() {
            Some(s) => {
                self.keys[s as usize] = Some(key.clone());
                s
            }
            None => {
                self.keys.push(Some(key.clone()));
                u32::try_from(self.keys.len() - 1).expect("fewer than 2^32 rows in a layer")
            }
        };
        self.slot_of.insert(key.id.clone(), s);
        s
    }

    fn release(&mut self, id: &str) {
        if let Some(s) = self.slot_of.remove(id) {
            self.keys[s as usize] = None;
            self.free.push(s);
        }
    }

    fn is_empty(&self) -> bool {
        self.slot_of.is_empty()
    }

    fn apply(&mut self, slot: u32, old: Option<&DocEntries>, new: Option<&DocEntries>) {
        let empty = DocEntries::default();
        let (old, new) = (old.unwrap_or(&empty), new.unwrap_or(&empty));
        for (field, len) in &old.field_lens {
            if let Some(s) = self.field_stats.get_mut(field) {
                s.docs = s.docs.saturating_sub(1);
                s.tokens = s.tokens.saturating_sub(u64::from(*len));
                if *s == FieldStats::default() {
                    self.field_stats.remove(field);
                }
            }
        }
        for (field, len) in &new.field_lens {
            let s = self.field_stats.entry(field.clone()).or_default();
            s.docs += 1;
            s.tokens += u64::from(*len);
        }
        for (index, key) in old.plain.difference(&new.plain) {
            self.remove_posting(index, key, slot);
        }
        for (index, key) in old.full_text.keys() {
            if !new.full_text.contains_key(&(index.clone(), key.clone())) {
                self.remove_posting(index, key, slot);
            }
        }
        for (index, key) in new.plain.difference(&old.plain) {
            self.add_posting(index, key, slot);
        }
        for (index, key) in new.full_text.keys() {
            if !old.full_text.contains_key(&(index.clone(), key.clone())) {
                self.add_posting(index, key, slot);
            }
        }
        for field in old.field_lens.keys() {
            if !new.field_lens.contains_key(field) {
                if let Some(docs) = self.text.get_mut(field) {
                    docs.remove(&slot);
                    if docs.is_empty() {
                        self.text.remove(field);
                    }
                }
            }
        }
        if new.field_lens.is_empty() {
            return;
        }
        let mut docs: BTreeMap<&str, TextDoc> = BTreeMap::new();
        for ((index, token), tf) in &new.full_text {
            let field = &index[FULL_TEXT_INDEX_PREFIX.len()..];
            docs.entry(field)
                .or_default()
                .tokens
                .push((token.clone(), *tf));
        }
        for (field, mut doc) in docs {
            doc.len = new.field_lens.get(field).copied().unwrap_or(0);
            self.text
                .entry(field.to_string())
                .or_default()
                .insert(slot, doc);
        }
    }

    fn add_posting(&mut self, index: &str, key: &str, slot: u32) {
        let keys = match self.lists.get_mut(index) {
            Some(k) => k,
            None => self.lists.entry(index.to_string()).or_default(),
        };
        match keys.get_mut(key) {
            Some(s) => {
                s.insert(slot);
            }
            None => {
                let mut s = DocSet::new();
                s.insert(slot);
                keys.insert(key.to_string(), s);
            }
        }
    }

    fn remove_posting(&mut self, index: &str, key: &str, slot: u32) {
        let Some(keys) = self.lists.get_mut(index) else {
            return;
        };
        let Some(s) = keys.get_mut(key) else {
            return;
        };
        s.remove(slot);
        if s.is_empty() {
            keys.remove(key);
            if keys.is_empty() {
                self.lists.remove(index);
            }
        }
    }
}

fn bounds_empty(lo: Bound<&str>, hi: Bound<&str>) -> bool {
    let (l, linc) = match lo {
        Bound::Unbounded => return false,
        Bound::Included(l) => (l, true),
        Bound::Excluded(l) => (l, false),
    };
    let (h, hinc) = match hi {
        Bound::Unbounded => return false,
        Bound::Included(h) => (h, true),
        Bound::Excluded(h) => (h, false),
    };
    match l.cmp(h) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Equal => !(linc && hinc),
        std::cmp::Ordering::Less => false,
    }
}

/// An indexed, mutable layer of rows: primary rows by key and, per model,
/// postings in the keyspace of index files ([`ModelPostings`]), kept exact
/// for every row's current state on each write.
///
/// Used for the confirmed memtable, the default optimistic overlay and named
/// overlays. A query reads these postings instead of scanning the rows
/// (RFC 0003 section 9.4).
#[derive(Debug, Default, Clone)]
pub struct MemLayer {
    rows: BTreeMap<RowKey, RowState>,
    models: BTreeMap<String, ModelPostings>,
}

impl MemLayer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn clear(&mut self) {
        self.rows.clear();
        self.models.clear();
    }

    pub fn contains_key(&self, key: &RowKey) -> bool {
        self.rows.contains_key(key)
    }

    pub fn get(&self, key: &RowKey) -> Option<&RowState> {
        self.rows.get(key)
    }

    /// Primary rows in key order (for flushing to `SegmentBuilder::build`).
    pub fn rows(&self) -> &BTreeMap<RowKey, RowState> {
        &self.rows
    }

    /// Postings of the rows of `model`.
    pub fn model(&self, model: &str) -> Option<&ModelPostings> {
        self.models.get(model)
    }

    /// Models with at least one row in this layer.
    pub fn models(&self) -> impl Iterator<Item = &str> {
        self.models.keys().map(String::as_str)
    }

    /// O(log N + K) range scan for all rows belonging to `model` in this layer.
    pub fn scan_model(&self, model: &str) -> Vec<(&RowKey, &RowState)> {
        self.scan_range(model, None, None)
    }

    /// O(log N + K) bounded range scan for rows of `model` within `[start_id, end_id)`.
    pub fn scan_range(
        &self,
        model: &str,
        start_id: Option<&str>,
        end_id: Option<&str>,
    ) -> Vec<(&RowKey, &RowState)> {
        let lower = Bound::Included(RowKey::new(model, start_id.unwrap_or("")));
        let upper = match end_id {
            Some(e) => Bound::Excluded(RowKey::new(model, e)),
            None => Bound::Unbounded,
        };
        self.rows
            .range((lower, upper))
            .take_while(|(k, _)| k.model == model)
            .collect()
    }

    /// Insert or replace a row and update its postings.
    pub fn upsert(&mut self, key: RowKey, row: RowState, schema: &SchemaDescriptor) {
        let old = self
            .rows
            .get(&key)
            .and_then(|prev| DocEntries::of(schema, &key.model, prev));
        let new = DocEntries::of(schema, &key.model, &row);
        self.index_row(&key, !row.is_deleted(), old.as_ref(), new.as_ref());
        self.rows.insert(key, row);
    }

    /// Mutate an existing row or initialize it via `init()`, updating its
    /// postings even when fields change or the row becomes a tombstone.
    pub fn mutate_or_insert_with<Init, F, R>(
        &mut self,
        key: RowKey,
        schema: &SchemaDescriptor,
        init: Init,
        mutate: F,
    ) -> Result<R>
    where
        Init: FnOnce() -> Result<RowState>,
        F: FnOnce(&mut RowState) -> Result<R>,
    {
        let old = match self.rows.get(&key) {
            Some(prev) => DocEntries::of(schema, &key.model, prev),
            None => {
                let base = init()?;
                self.rows.insert(key.clone(), base);
                None
            }
        };
        let row = self.rows.get_mut(&key).expect("present");
        let res = mutate(row);
        // Always synchronize postings with the post-mutation state so even partial
        // mutations before an error cannot leave stale entries.
        let row = &self.rows[&key];
        let live = !row.is_deleted();
        let new = DocEntries::of(schema, &key.model, row);
        self.index_row(&key, live, old.as_ref(), new.as_ref());
        res
    }

    /// Rebuild every posting from the rows with `schema` (after a schema
    /// change: postings computed with the old schema would be stale).
    pub fn reindex(&mut self, schema: &SchemaDescriptor) {
        let rows = std::mem::take(&mut self.rows);
        self.models.clear();
        for (k, r) in rows {
            self.upsert(k, r, schema);
        }
    }

    /// Remove a row and all of its postings.
    pub fn remove(&mut self, key: &RowKey, schema: &SchemaDescriptor) -> Option<RowState> {
        let prev = self.rows.remove(key)?;
        let old = DocEntries::of(schema, &key.model, &prev);
        if let Some(m) = self.models.get_mut(&key.model) {
            if let Some(slot) = m.slot(&key.id) {
                m.apply(slot, old.as_ref(), None);
                m.live.remove(slot);
                m.release(&key.id);
            }
            if m.is_empty() {
                self.models.remove(&key.model);
            }
        }
        Some(prev)
    }

    fn index_row(
        &mut self,
        key: &RowKey,
        live: bool,
        old: Option<&DocEntries>,
        new: Option<&DocEntries>,
    ) {
        let m = match self.models.get_mut(&key.model) {
            Some(m) => m,
            None => self.models.entry(key.model.clone()).or_default(),
        };
        let slot = m.slot_for(key);
        m.apply(slot, old, new);
        if live {
            m.live.insert(slot);
        } else {
            m.live.remove(slot);
        }
    }
}

/// Read view over the engine's LSM stack:
/// `[immutable SBSEG001 segments] -> [confirmed memtable] -> [0..N overlay layers]`,
/// with the search index of the manifest.
///
/// Point reads and key scans merge the row layers. Every query (filters,
/// counts, aggregates, index and sync-group scans) runs on the index
/// executor ([`crate::query::index_exec`]): flushed rows through the index
/// files, in-memory rows through their layer postings.
pub struct ReadView<'a, O: ObjectStore> {
    pub(crate) schema: &'a SchemaDescriptor,
    pub(crate) objects: &'a O,
    pub(crate) manifest: &'a Manifest,
    pub(crate) footer_cache: &'a BTreeMap<String, SegmentFooter>,
    pub(crate) memtable: &'a MemLayer,
    /// Stacked overlay layers ordered bottom-to-top (last layer has highest precedence).
    pub(crate) overlays: Vec<&'a MemLayer>,
    /// Document ids of the flushed versions of memtable rows, per model:
    /// those versions are superseded by the memtable (RFC 0003 section 9.4).
    pub(crate) masked: &'a TailMasks,
    pub(crate) caches: &'a ReadCaches,
}

impl<'a, O: ObjectStore> ReadView<'a, O> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        schema: &'a SchemaDescriptor,
        objects: &'a O,
        manifest: &'a Manifest,
        footer_cache: &'a BTreeMap<String, SegmentFooter>,
        memtable: &'a MemLayer,
        overlays: Vec<&'a MemLayer>,
        masked: &'a TailMasks,
        caches: &'a ReadCaches,
    ) -> Self {
        Self {
            schema,
            objects,
            manifest,
            footer_cache,
            memtable,
            overlays,
            masked,
            caches,
        }
    }

    /// Return a new `ReadView` with an additional overlay layer stacked on top.
    pub fn with_overlay(&self, overlay: &'a MemLayer) -> Self {
        let mut overlays = self.overlays.clone();
        overlays.push(overlay);
        Self {
            overlays,
            ..*self
        }
    }

    /// Raw point lookup returning the resolved `RowState` (including tombstones).
    /// Highest overlay containing `key` wins immediately without touching lower layers.
    pub fn get_raw(&self, key: &RowKey) -> Result<Option<RowState>> {
        for layer in self.overlays.iter().rev() {
            if let Some(row) = layer.get(key) {
                return Ok(Some(row.clone()));
            }
        }
        get_confirmed_row(
            self.memtable,
            self.objects,
            self.manifest,
            self.footer_cache,
            key,
        )
    }

    /// Live point lookup returning `None` if absent or tombstoned.
    pub fn get(&self, model: &str, id: &str) -> Result<Option<RowState>> {
        let key = RowKey::new(model, id);
        let row = self.get_raw(&key)?;
        Ok(row.filter(|r| !r.is_deleted()))
    }

    /// Batch point lookup for multiple ids of a model.
    pub fn get_many(&self, model: &str, ids: &[String]) -> Result<Vec<(String, RowState)>> {
        let mut out = Vec::new();
        for id in ids {
            if let Some(row) = self.get(model, id)? {
                out.push((id.clone(), row));
            }
        }
        Ok(out)
    }

    /// Scan all live rows for a model across segments, memtable, and stacked overlays.
    pub fn scan_model(
        &self,
        model: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        self.scan_range(model, None, None, None, filter)
    }

    /// Bounded key-range scan for live rows of `model` in `[start_id, end_id)` with
    /// optional `limit` and `SyncFilter`, merging all LSM layers bottom-to-top.
    pub fn scan_range(
        &self,
        model: &str,
        start_id: Option<&str>,
        end_id: Option<&str>,
        limit: Option<usize>,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let mut merged: BTreeMap<RowKey, RowState> = BTreeMap::new();

        // 1. Immutable segments oldest-to-newest.
        for seg in ordered_segments(self.manifest) {
            let footer = self.load_footer(&seg.id)?;
            for (k, v) in SegmentReader::scan_range(
                self.objects,
                &seg.id,
                &footer,
                model,
                start_id,
                end_id,
            )? {
                merged
                    .entry(k)
                    .and_modify(|existing| existing.merge_from(&v))
                    .or_insert(v);
            }
        }

        // 2. Confirmed memtable (O(log N + K) BTree range).
        for (k, v) in self.memtable.scan_range(model, start_id, end_id) {
            merged
                .entry(k.clone())
                .and_modify(|existing| existing.merge_from(v))
                .or_insert_with(|| v.clone());
        }

        // 3. Stacked overlays bottom-to-top (each overlay materializes full rows on top of base).
        for layer in &self.overlays {
            for (k, v) in layer.scan_range(model, start_id, end_id) {
                merged.insert(k.clone(), v.clone());
            }
        }

        let iter = merged.into_iter().filter(|(_, r)| {
            !r.is_deleted()
                && filter
                    .map(|f| f.allows_sync_groups(&r.sync_groups))
                    .unwrap_or(true)
        });

        Ok(match limit {
            Some(n) => iter.take(n).collect(),
            None => iter.collect(),
        })
    }

    /// Live rows whose `index_name` list holds `key_value` (an `indexed`
    /// field's equality key, a compound key joined by `\x1f`, a `__ord:` key
    /// or a `__ft:` token), in row key order.
    pub fn scan_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        view_exec::scan(self, &ScanSpec::key(model, index_name, key_value), filter)
    }

    /// Live rows whose `index_name` key lies between `min_key` and `max_key`,
    /// sorted by `(key, row id)` (reversed when `descending`). A row with
    /// several keys in the range is listed once, at its smallest key (its
    /// largest when descending).
    #[allow(clippy::too_many_arguments)]
    pub fn scan_index_range(
        &self,
        model: &str,
        index_name: &str,
        min_key: Option<&str>,
        max_key: Option<&str>,
        inclusive_min: bool,
        inclusive_max: bool,
        limit: Option<usize>,
        descending: bool,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let spec = ScanSpec {
            model: model.to_string(),
            index: index_name.to_string(),
            lo: min_key.map(|k| (k.to_string(), inclusive_min)),
            hi: max_key.map(|k| (k.to_string(), inclusive_max)),
            limit,
            descending,
        };
        view_exec::scan(self, &spec, filter)
    }

    /// Live rows of `sync_group` (of `model`, or of every model), in row key
    /// order.
    pub fn scan_sync_group(
        &self,
        sync_group: &str,
        model: Option<&str>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let models: Vec<String> = match model {
            Some(m) => vec![m.to_string()],
            None => self.schema.models.keys().cloned().collect(),
        };
        let mut out = Vec::new();
        for m in models {
            out.extend(view_exec::scan(
                self,
                &ScanSpec::key(&m, crate::index::SYNC_GROUP_INDEX, sync_group),
                None,
            )?);
        }
        Ok(out)
    }

    /// Number of live rows holding `key_value` in `index_name` (no row reads).
    pub fn count_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<usize> {
        view_exec::scan_count(self, &ScanSpec::key(model, index_name, key_value), filter)
    }

    pub fn schema(&self) -> &'a SchemaDescriptor {
        self.schema
    }

    pub fn manifest(&self) -> &'a Manifest {
        self.manifest
    }

    pub fn segment_count(&self) -> usize {
        self.manifest.segments.len()
    }

    pub fn overlay_count(&self) -> usize {
        self.overlays.len()
    }

    /// Execute a declarative [`QuerySpec`] across this view.
    pub fn query(&self, spec: &QuerySpec, filter: Option<&SyncFilter>) -> Result<QueryResult> {
        view_exec::query(self, spec, filter, &QueryLimits::default())
    }

    /// Number of rows matching `spec.filter` across this view.
    pub fn count_query(&self, spec: &QuerySpec, filter: Option<&SyncFilter>) -> Result<usize> {
        view_exec::count(self, spec, filter, &QueryLimits::default())
    }

    /// Execute a grouped aggregate [`QuerySpec`] across this view.
    pub fn aggregate(
        &self,
        spec: &QuerySpec,
        filter: Option<&SyncFilter>,
    ) -> Result<AggregateResult> {
        view_exec::aggregate(self, spec, filter, &QueryLimits::default())
    }

    /// The plan of `spec` and, when `analyze`, the cost of running it.
    pub fn explain(
        &self,
        spec: &QuerySpec,
        filter: Option<&SyncFilter>,
        analyze: bool,
    ) -> Result<IndexExplain> {
        view_exec::explain(self, spec, filter, &QueryLimits::default(), analyze)
    }

    pub(crate) fn load_footer(&self, seg_id: &str) -> Result<Cow<'a, SegmentFooter>> {
        load_footer(self.footer_cache, self.objects, seg_id)
    }
}

impl<O: ObjectStore> Clone for ReadView<'_, O> {
    fn clone(&self) -> Self {
        Self {
            overlays: self.overlays.clone(),
            ..*self
        }
    }
}

/// Segments in read order: deepest level first, then by `max_seq`.
pub(crate) fn ordered_segments(manifest: &Manifest) -> Vec<&SegmentMeta> {
    let mut segs: Vec<&SegmentMeta> = manifest.segments.iter().collect();
    segs.sort_by(|a, b| b.level.cmp(&a.level).then_with(|| a.max_seq.cmp(&b.max_seq)));
    segs
}

/// Borrow a cached footer, or read it from the object store.
fn load_footer<'f, O: ObjectStore>(
    footer_cache: &'f BTreeMap<String, SegmentFooter>,
    objects: &O,
    seg_id: &str,
) -> Result<Cow<'f, SegmentFooter>> {
    match footer_cache.get(seg_id) {
        Some(f) => Ok(Cow::Borrowed(f)),
        None => SegmentReader::read_footer(objects, seg_id).map(Cow::Owned),
    }
}

/// Flushed state of `key` (every segment version merged, memtable ignored)
/// and the largest document id stored with any of its versions. While the
/// row is live that id is its current document id (RFC 0003 section 5).
pub fn get_flushed_row_with_doc_id<O: ObjectStore>(
    objects: &O,
    manifest: &Manifest,
    footer_cache: &BTreeMap<String, SegmentFooter>,
    key: &RowKey,
) -> Result<Option<(RowState, Option<u64>)>> {
    let mut acc: Option<(RowState, Option<u64>)> = None;
    for seg in &manifest.segments {
        if let (Some(min_k), Some(max_k)) = (&seg.min_key, &seg.max_key) {
            if key < min_k || key > max_k {
                continue;
            }
        }
        let footer = load_footer(footer_cache, objects, &seg.id)?;
        if let Some((row, id)) = SegmentReader::get_with_doc_id(objects, &seg.id, &footer, key)? {
            match &mut acc {
                None => acc = Some((row, id)),
                Some((existing, eid)) => {
                    existing.merge_from(&row);
                    *eid = (*eid).max(id);
                }
            }
        }
    }
    Ok(acc)
}

/// Resolve a confirmed row across immutable segments (oldest-to-newest) and the
/// confirmed `memtable`.
pub(crate) fn get_confirmed_row<O: ObjectStore>(
    memtable: &MemLayer,
    objects: &O,
    manifest: &Manifest,
    footer_cache: &BTreeMap<String, SegmentFooter>,
    key: &RowKey,
) -> Result<Option<RowState>> {
    let mut acc: Option<RowState> = None;
    for seg in ordered_segments(manifest) {
        if let (Some(min_k), Some(max_k)) = (&seg.min_key, &seg.max_key) {
            if key < min_k || key > max_k {
                continue;
            }
        }
        let footer = load_footer(footer_cache, objects, &seg.id)?;
        if footer
            .key_bloom
            .as_ref()
            .is_some_and(|b| !b.may_contain(key))
        {
            continue;
        }
        if let Some(row) = SegmentReader::get(objects, &seg.id, &footer, key)? {
            match &mut acc {
                None => acc = Some(row),
                Some(existing) => existing.merge_from(&row),
            }
        }
    }
    if let Some(mem) = memtable.get(key) {
        match &mut acc {
            None => acc = Some(mem.clone()),
            Some(existing) => existing.merge_from(mem),
        }
    }
    Ok(acc)
}

/// Rows of segment blobs (any version, any order) with hot rows merged on
/// top, held in one in-memory layer and queried through its postings: the
/// stateless path for hosts that hold whole segments (RFC 0003 Phase 4b
/// replaces it on the server with range reads of the index).
pub struct MemSnapshot {
    schema: SchemaDescriptor,
    objects: crate::storage::MemoryObjectStore,
    manifest: Manifest,
    footers: BTreeMap<String, SegmentFooter>,
    layer: MemLayer,
    masks: TailMasks,
    caches: ReadCaches,
}

impl MemSnapshot {
    /// Segments merge oldest to newest by `(min_seq, max_seq)`; each hot row
    /// is merged over its segment state, like the engine's memtable.
    pub fn new(
        schema: SchemaDescriptor,
        segments: Vec<Vec<u8>>,
        hot_rows: Vec<(RowKey, RowState)>,
    ) -> Result<Self> {
        let objects = crate::storage::MemoryObjectStore::new();
        let mut loaded = Vec::with_capacity(segments.len());
        for (idx, bytes) in segments.into_iter().enumerate() {
            let id = format!("seg-{idx:06}");
            let byte_size = bytes.len() as u64;
            objects.put(&id, bytes)?;
            let footer = SegmentReader::read_footer(&objects, &id)?;
            loaded.push((id, byte_size, footer));
        }
        loaded.sort_by_key(|(id, _, f)| (f.min_seq, f.max_seq, id.clone()));
        let mut flushed = Manifest::new();
        let mut footers = BTreeMap::new();
        for (id, byte_size, footer) in loaded {
            flushed.segments.push(SegmentMeta {
                id: id.clone(),
                level: 0,
                min_seq: footer.min_seq,
                max_seq: footer.max_seq,
                min_key: footer.data_blocks.first().map(|b| b.min_key.clone()),
                max_key: footer.data_blocks.last().map(|b| b.max_key.clone()),
                byte_size,
                row_count: footer.row_count,
                sync_groups: footer.sync_groups.clone(),
                schema_version: footer.schema_version,
            });
            flushed.head_seq = flushed.head_seq.max(footer.max_seq);
            footers.insert(id, footer);
        }
        let caches = ReadCaches::new(std::sync::Arc::default());
        let masks = TailMasks::default();
        let empty = MemLayer::new();
        let mut layer = MemLayer::new();
        {
            let view = ReadView::new(&schema, &objects, &flushed, &footers, &empty, Vec::new(), &masks, &caches);
            for model in schema.models.keys() {
                for (key, row) in view.scan_model(model, None)? {
                    layer.upsert(key, row, &schema);
                }
            }
        }
        for (key, hot) in hot_rows {
            let row = match get_confirmed_row(&empty, &objects, &flushed, &footers, &key)? {
                Some(mut base) => {
                    base.merge_from(&hot);
                    base
                }
                None => hot,
            };
            layer.upsert(key, row, &schema);
        }
        let mut manifest = Manifest::new();
        manifest.head_seq = flushed.head_seq;
        Ok(Self {
            schema,
            // Every row is in `layer`: the segments are not read again.
            objects: crate::storage::MemoryObjectStore::new(),
            manifest,
            footers: BTreeMap::new(),
            layer,
            masks,
            caches,
        })
    }

    pub fn view(&self) -> ReadView<'_, crate::storage::MemoryObjectStore> {
        ReadView::new(
            &self.schema,
            &self.objects,
            &self.manifest,
            &self.footers,
            &self.layer,
            Vec::new(),
            &self.masks,
            &self.caches,
        )
    }
}
