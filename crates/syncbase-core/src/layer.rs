use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::ops::Bound;
use std::sync::Arc;

use crate::error::Result;
use crate::manifest::{Manifest, SegmentMeta};
use crate::protocol::SyncFilter;
use crate::query::planner::{CandidateStrategy, IndexProbe, ProbeKind};
use crate::schema::{full_text_index_name, SchemaDescriptor, ORDERED_INDEX_PREFIX};
use crate::segment::{PostingBlockEntry, PostingKey, PostingRange, SegmentFooter, SegmentReader};
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState};

/// Extract all secondary posting keys (`PostingKey::index` + `PostingKey::sync_group`)
/// for a single row using the exact same rules as `SegmentBuilder::build`.
/// Tombstoned rows produce an empty set so they do not appear in live postings.
pub fn extract_posting_keys(
    key: &RowKey,
    row: &RowState,
    schema: &SchemaDescriptor,
) -> Vec<PostingKey> {
    if row.is_deleted() {
        return Vec::new();
    }
    let mut keys = Vec::new();
    for (index_name, index_val) in schema.extract_index_keys(&key.model, row) {
        keys.push(PostingKey::index(&key.model, index_name, index_val));
    }
    for sg in &row.sync_groups {
        keys.push(PostingKey::sync_group(sg));
    }
    keys
}

/// An indexed, mutable LSM layer holding sorted primary rows alongside live
/// secondary posting-list indexes (`PostingKey::index` and `PostingKey::sync_group`).
///
/// Used uniformly for:
/// - The confirmed hot `memtable` (before flushing to an immutable L0 `SBSEG001` segment)
/// - The default `OptimisticOverlay` sitting at the top of the engine's read path
/// - Named fork / draft / sandbox overlays sharing the same confirmed base
#[derive(Debug, Default, Clone)]
pub struct MemLayer {
    rows: BTreeMap<RowKey, RowState>,
    /// Posting lists by model, index name and key value, each a set of row
    /// ids: nested so that every tree step compares one string (hydration
    /// does about 18 posting updates per row), and one shared `Arc<str>` id
    /// per row instead of a `RowKey` per posting.
    postings: BTreeMap<String, BTreeMap<String, ValuePostings>>,
    /// Sync-group postings, which span models (`PostingKey::sync_group`).
    sync_groups: BTreeMap<String, BTreeSet<RowKey>>,
    posting_count: usize,
}

/// `PostingKey::model` of sync-group postings.
const SYNC_GROUP_MODEL: &str = "__sync_group";

/// Ids of the rows of one model holding one posting key.
pub type PostingIds = BTreeSet<Arc<str>>;

/// Key value -> rows of one index of one model.
type ValuePostings = BTreeMap<String, PostingIds>;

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

    /// Distinct posting keys (model, index, key value) in this layer.
    pub fn posting_count(&self) -> usize {
        self.posting_count
    }

    pub fn clear(&mut self) {
        self.rows.clear();
        self.postings.clear();
        self.sync_groups.clear();
        self.posting_count = 0;
    }

    fn index_postings(&self, model: &str, index_name: &str) -> Option<&ValuePostings> {
        self.postings.get(model)?.get(index_name)
    }

    pub fn contains_key(&self, key: &RowKey) -> bool {
        self.rows.contains_key(key)
    }

    pub fn get(&self, key: &RowKey) -> Option<&RowState> {
        self.rows.get(key)
    }

    /// Read-only view of primary rows (e.g. for flushing to `SegmentBuilder::build`).
    pub fn rows(&self) -> &BTreeMap<RowKey, RowState> {
        &self.rows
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

    /// O(log P) posting-list lookup for an index or sync-group key in this
    /// layer: the keys of the rows holding it, in key order.
    pub fn scan_posting<'s>(
        &'s self,
        pk: &'s PostingKey,
    ) -> Option<Box<dyn Iterator<Item = RowKey> + 's>> {
        if pk.model == SYNC_GROUP_MODEL {
            let keys = self.sync_groups.get(pk.key_value.as_str())?;
            return Some(Box::new(keys.iter().cloned()));
        }
        let ids = self.index_postings(&pk.model, &pk.index_name)?.get(pk.key_value.as_str())?;
        Some(Box::new(ids.iter().map(|id| RowKey::new(pk.model.as_str(), &**id))))
    }

    /// O(log P + K) ordered scan of posting lists whose key lies in `range`.
    pub fn scan_posting_range(&self, range: &PostingRange<'_>) -> Vec<(&str, &PostingIds)> {
        let Some(values) = self.index_postings(range.model, range.index_name) else {
            return Vec::new();
        };
        let start = range.min_key.unwrap_or("");
        values
            .range::<str, _>((Bound::Included(start), Bound::Unbounded))
            .filter(|(v, _)| range.contains_value(v))
            .map(|(v, keys)| (v.as_str(), keys))
            .collect()
    }

    /// Lazy ordered iteration over `(key_value, row id)` postings of one
    /// index within `range`, ascending (or descending) by `(key_value, id)`;
    /// ids are of rows of `range.model`.
    pub fn iter_posting_range<'s>(
        &'s self,
        range: &PostingRange<'_>,
        descending: bool,
    ) -> Box<dyn Iterator<Item = (&'s str, &'s str)> + 's> {
        if range_is_empty(range) {
            return Box::new(std::iter::empty());
        }
        let Some(values) = self.index_postings(range.model, range.index_name) else {
            return Box::new(std::iter::empty());
        };
        let lower = match range.min_key {
            None => Bound::Unbounded,
            Some(m) if range.inclusive_min => Bound::Included(m),
            Some(m) => Bound::Excluded(m),
        };
        let upper = match range.max_key {
            None => Bound::Unbounded,
            Some(m) if range.inclusive_max => Bound::Included(m),
            Some(m) => Bound::Excluded(m),
        };
        let entries = values.range::<str, _>((lower, upper));
        if descending {
            Box::new(
                entries
                    .rev()
                    .flat_map(|(v, ids)| ids.iter().rev().map(move |id| (v.as_str(), &**id))),
            )
        } else {
            Box::new(entries.flat_map(|(v, ids)| ids.iter().map(move |id| (v.as_str(), &**id))))
        }
    }

    /// Insert or replace a row and incrementally update its posting-list entries.
    pub fn upsert(&mut self, key: RowKey, row: RowState, schema: &SchemaDescriptor) {
        let old_pks = self
            .rows
            .get(&key)
            .map(|prev| extract_posting_keys(&key, prev, schema))
            .unwrap_or_default();
        let new_pks = extract_posting_keys(&key, &row, schema);
        self.apply_posting_diff(&key, old_pks, new_pks);
        self.rows.insert(key, row);
    }

    /// Mutate an existing row or initialize it via `init()`, updating the posting
    /// index incrementally even when fields change or the row becomes a tombstone.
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
        let existed = self.rows.contains_key(&key);
        let old_pks = if existed {
            extract_posting_keys(&key, self.rows.get(&key).unwrap(), schema)
        } else {
            let base = init()?;
            self.rows.insert(key.clone(), base);
            Vec::new()
        };

        let row = self.rows.get_mut(&key).unwrap();
        let res = mutate(row);
        // Always synchronize postings with the post-mutation state so even partial
        // mutations before an error cannot leave stale index entries.
        let new_pks = extract_posting_keys(&key, self.rows.get(&key).unwrap(), schema);
        self.apply_posting_diff(&key, old_pks, new_pks);
        res
    }

    /// Remove a row and clean up all of its posting-list entries.
    pub fn remove(&mut self, key: &RowKey, schema: &SchemaDescriptor) -> Option<RowState> {
        let prev = self.rows.remove(key)?;
        let old_pks = extract_posting_keys(key, &prev, schema);
        self.apply_posting_diff(key, old_pks, Vec::new());
        Some(prev)
    }

    fn apply_posting_diff(&mut self, key: &RowKey, old_pks: Vec<PostingKey>, new_pks: Vec<PostingKey>) {
        for pk in &old_pks {
            if new_pks.contains(pk) {
                continue;
            }
            if pk.model == SYNC_GROUP_MODEL {
                if let Some(keys) = self.sync_groups.get_mut(pk.key_value.as_str()) {
                    keys.remove(key);
                    if keys.is_empty() {
                        self.sync_groups.remove(pk.key_value.as_str());
                        self.posting_count -= 1;
                    }
                }
                continue;
            }
            let Some(indexes) = self.postings.get_mut(pk.model.as_str()) else {
                continue;
            };
            let Some(values) = indexes.get_mut(pk.index_name.as_str()) else {
                continue;
            };
            let Some(ids) = values.get_mut(pk.key_value.as_str()) else {
                continue;
            };
            ids.remove(key.id.as_str());
            if ids.is_empty() {
                values.remove(pk.key_value.as_str());
                self.posting_count -= 1;
                if values.is_empty() {
                    indexes.remove(pk.index_name.as_str());
                    if indexes.is_empty() {
                        self.postings.remove(pk.model.as_str());
                    }
                }
            }
        }
        let mut id: Option<Arc<str>> = None;
        for pk in new_pks {
            if old_pks.contains(&pk) {
                continue;
            }
            if pk.model == SYNC_GROUP_MODEL {
                let keys = self.sync_groups.entry(pk.key_value).or_default();
                if keys.is_empty() {
                    self.posting_count += 1;
                }
                keys.insert(key.clone());
                continue;
            }
            let id = id.get_or_insert_with(|| Arc::from(key.id.as_str())).clone();
            let indexes = match self.postings.get_mut(pk.model.as_str()) {
                Some(i) => i,
                None => self.postings.entry(pk.model).or_default(),
            };
            let values = match indexes.get_mut(pk.index_name.as_str()) {
                Some(v) => v,
                None => indexes.entry(pk.index_name).or_default(),
            };
            match values.get_mut(pk.key_value.as_str()) {
                Some(ids) => {
                    ids.insert(id);
                }
                None => {
                    values.insert(pk.key_value, BTreeSet::from([id]));
                    self.posting_count += 1;
                }
            }
        }
    }
}

/// Unified LSM read view spanning:
/// `[immutable SBSEG001 segments (oldest -> newest)] -> [confirmed memtable] -> [0..N overlay layers]`.
///
/// Every read path — point lookup, model scan, key-range scan, secondary posting-list
/// index scan, sync-group scan, and count — executes through this single merged stack.
///
/// Overlay layers sit at the top of the stack (highest index wins) and maintain their
/// own posting-list indexes (`MemLayer`), so unconfirmed edits and named forks are
/// automatically visible to every index and scan with zero snapshot overhead.
pub struct ReadView<'a, O: ObjectStore> {
    schema: &'a SchemaDescriptor,
    objects: &'a O,
    manifest: &'a Manifest,
    footer_cache: &'a BTreeMap<String, SegmentFooter>,
    memtable: &'a MemLayer,
    /// Stacked overlay layers ordered bottom-to-top (last layer has highest precedence).
    overlays: Vec<&'a MemLayer>,
    counters: ReadCounters,
}

/// Cumulative read-path counters of one `ReadView` (used by `EXPLAIN ANALYZE`).
#[derive(Debug, Default)]
pub struct ReadCounters {
    bloom_skips: Cell<usize>,
    posting_blocks_read: Cell<usize>,
    posting_blocks_pruned: Cell<usize>,
}

/// Point-in-time copy of [`ReadCounters`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadCounterSnapshot {
    /// Segment point lookups answered "absent" by the key Bloom filter.
    pub bloom_skips: usize,
    /// Posting blocks range-read by ordered/range posting walks.
    pub posting_blocks_read: usize,
    /// Posting blocks skipped by footer `[min_key, max_key]` bounds.
    pub posting_blocks_pruned: usize,
}

impl ReadCounterSnapshot {
    /// Counter increments from `earlier` to `self`.
    pub fn since(&self, earlier: &Self) -> Self {
        Self {
            bloom_skips: self.bloom_skips - earlier.bloom_skips,
            posting_blocks_read: self.posting_blocks_read - earlier.posting_blocks_read,
            posting_blocks_pruned: self.posting_blocks_pruned - earlier.posting_blocks_pruned,
        }
    }
}

impl ReadCounters {
    fn add(cell: &Cell<usize>, n: usize) {
        cell.set(cell.get() + n);
    }

    pub fn snapshot(&self) -> ReadCounterSnapshot {
        ReadCounterSnapshot {
            bloom_skips: self.bloom_skips.get(),
            posting_blocks_read: self.posting_blocks_read.get(),
            posting_blocks_pruned: self.posting_blocks_pruned.get(),
        }
    }
}

impl<'a, O: ObjectStore> ReadView<'a, O> {
    pub fn new(
        schema: &'a SchemaDescriptor,
        objects: &'a O,
        manifest: &'a Manifest,
        footer_cache: &'a BTreeMap<String, SegmentFooter>,
        memtable: &'a MemLayer,
        overlays: Vec<&'a MemLayer>,
    ) -> Self {
        Self {
            schema,
            objects,
            manifest,
            footer_cache,
            memtable,
            overlays,
            counters: ReadCounters::default(),
        }
    }

    /// Return a new `ReadView` with an additional overlay layer stacked on top.
    pub fn with_overlay(&self, overlay: &'a MemLayer) -> Self {
        let mut overlays = self.overlays.clone();
        overlays.push(overlay);
        Self {
            schema: self.schema,
            objects: self.objects,
            manifest: self.manifest,
            footer_cache: self.footer_cache,
            memtable: self.memtable,
            overlays,
            counters: ReadCounters::default(),
        }
    }

    /// Read-path counters accumulated by this view.
    pub fn counters(&self) -> ReadCounterSnapshot {
        self.counters.snapshot()
    }

    /// Raw point lookup returning the resolved `RowState` (including tombstones).
    /// Highest overlay containing `key` wins immediately without touching lower layers.
    pub fn get_raw(&self, key: &RowKey) -> Result<Option<RowState>> {
        for layer in self.overlays.iter().rev() {
            if let Some(row) = layer.get(key) {
                return Ok(Some(row.clone()));
            }
        }
        get_confirmed_row_counted(
            self.memtable,
            self.objects,
            self.manifest,
            self.footer_cache,
            key,
            Some(&self.counters),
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
        for seg in self.ordered_segments() {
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

    /// Gather candidate `RowKey`s for a `PostingKey` by querying posting lists across
    /// every layer in the LSM stack (segments + memtable + overlays) — no full scans.
    pub fn scan_posting_keys(&self, pk: &PostingKey) -> Result<BTreeSet<RowKey>> {
        let mut candidates: BTreeSet<RowKey> = BTreeSet::new();

        for seg in &self.manifest.segments {
            let footer = self.load_footer(&seg.id)?;
            for rk in SegmentReader::scan_posting(self.objects, &seg.id, &footer, pk)? {
                candidates.insert(rk);
            }
        }
        for layer in std::iter::once(self.memtable).chain(self.overlays.iter().copied()) {
            if let Some(keys) = layer.scan_posting(pk) {
                candidates.extend(keys);
            }
        }

        Ok(candidates)
    }

    /// Secondary equality index scan using posting lists across every LSM layer
    /// (segments, confirmed memtable, and top overlays), then verifying each
    /// candidate against the highest visible row state to drop shadowed/deleted rows.
    pub fn scan_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let pk = PostingKey::index(model, index_name, key_value);
        let candidate_keys = self.scan_posting_keys(&pk)?;

        let mut results = Vec::new();
        for key in candidate_keys {
            let Some(row) = self.get(&key.model, &key.id)? else {
                continue;
            };
            // Re-verify against latest visible row (a newer segment, memtable, or
            // overlay may have changed the indexed field away from `key_value`).
            let matches = self
                .schema
                .extract_index_keys_for(&key.model, &row, index_name)
                .iter()
                .any(|v| v == key_value);
            if !matches {
                continue;
            }
            if let Some(f) = filter {
                if !f.allows_sync_groups(&row.sync_groups) {
                    continue;
                }
            }
            results.push((key, row));
        }
        Ok(results)
    }

    /// Ordered range scan over a single-field or composite posting-list index:
    /// live rows whose current `index_name` key lies between `min_key` and
    /// `max_key`, sorted by `(key, RowKey)` (reversed when `descending`).
    ///
    /// Candidates are gathered from every LSM layer's posting lists, then each
    /// is re-verified against its highest visible row state, so stale keys in
    /// lower layers (rows edited or deleted above) are never returned.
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
        let range = PostingRange {
            model,
            index_name,
            min_key,
            max_key,
            inclusive_min,
            inclusive_max,
        };
        let mut candidates: BTreeSet<RowKey> = BTreeSet::new();
        for seg in &self.manifest.segments {
            let footer = self.load_footer(&seg.id)?;
            for (_, rk) in SegmentReader::scan_posting_range(
                self.objects,
                &seg.id,
                &footer,
                model,
                index_name,
                min_key,
                max_key,
                inclusive_min,
                inclusive_max,
                None,
                false,
            )? {
                candidates.insert(rk);
            }
        }
        for layer in std::iter::once(self.memtable).chain(self.overlays.iter().copied()) {
            for (_, ids) in layer.scan_posting_range(&range) {
                candidates.extend(ids.iter().map(|id| RowKey::new(model, &**id)));
            }
        }

        let mut hits: Vec<(String, RowKey, RowState)> = Vec::new();
        for key in candidates {
            let Some(row) = self.get(&key.model, &key.id)? else {
                continue;
            };
            if filter.is_some_and(|f| !f.allows_sync_groups(&row.sync_groups)) {
                continue;
            }
            let matching = self
                .schema
                .extract_index_keys_for(&key.model, &row, index_name)
                .into_iter()
                .filter(|v| range.contains_value(v));
            let sort_key = if descending {
                matching.max()
            } else {
                matching.min()
            };
            if let Some(v) = sort_key {
                hits.push((v, key, row));
            }
        }
        hits.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        if descending {
            hits.reverse();
        }
        Ok(hits
            .into_iter()
            .take(limit.unwrap_or(usize::MAX))
            .map(|(_, k, r)| (k, r))
            .collect())
    }

    /// AND full-text search over `field_name` (declared `full_text`): live rows
    /// whose current text contains every token of `query`, sorted by `RowKey`.
    ///
    /// Each token's posting lists are unioned across all LSM layers before
    /// intersecting, and every hit is re-verified against its current visible
    /// text, so edited or deleted rows never match stale tokens.
    pub fn search_full_text(
        &self,
        model: &str,
        field_name: &str,
        query: &str,
        limit: Option<usize>,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let tokens = crate::schema::tokenize_full_text(query);
        if tokens.is_empty() {
            return Ok(Vec::new());
        }
        let index_name = full_text_index_name(field_name);
        let mut candidates: Option<BTreeSet<RowKey>> = None;
        for token in &tokens {
            let pk = PostingKey::index(model, index_name.as_str(), token.as_str());
            let keys = self.scan_posting_keys(&pk)?;
            let next: BTreeSet<RowKey> = match candidates {
                None => keys,
                Some(prev) => prev.intersection(&keys).cloned().collect(),
            };
            if next.is_empty() {
                return Ok(Vec::new());
            }
            candidates = Some(next);
        }

        let n = limit.unwrap_or(usize::MAX);
        let mut results = Vec::new();
        for key in candidates.unwrap_or_default() {
            if results.len() >= n {
                break;
            }
            let Some(row) = self.get(&key.model, &key.id)? else {
                continue;
            };
            if filter.is_some_and(|f| !f.allows_sync_groups(&row.sync_groups)) {
                continue;
            }
            let current: BTreeSet<String> = self
                .schema
                .extract_index_keys_for(&key.model, &row, &index_name)
                .into_iter()
                .collect();
            if tokens.iter().all(|t| current.contains(t)) {
                results.push((key, row));
            }
        }
        Ok(results)
    }

    /// Scan all live rows belonging to `sync_group` (optionally restricted to `model`)
    /// using the `PostingKey::sync_group` posting lists across all LSM layers.
    pub fn scan_sync_group(
        &self,
        sync_group: &str,
        model: Option<&str>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let pk = PostingKey::sync_group(sync_group);
        let candidate_keys = self.scan_posting_keys(&pk)?;

        let mut results = Vec::new();
        for key in candidate_keys {
            if let Some(m) = model {
                if key.model != m {
                    continue;
                }
            }
            let Some(row) = self.get(&key.model, &key.id)? else {
                continue;
            };
            if !row.sync_groups.contains(sync_group) {
                continue;
            }
            results.push((key, row));
        }
        Ok(results)
    }

    pub fn count_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<usize> {
        Ok(self.scan_index(model, index_name, key_value, filter)?.len())
    }

    /// Lazy k-way merge of one index's postings within `range` across every
    /// LSM layer (segments, memtable, overlays), ordered by `(key_value,
    /// RowKey)` ascending or descending.
    ///
    /// Entries are raw postings: a `RowKey` may repeat (several layers) or be
    /// stale (shadowed by a newer layer), so callers verify each candidate
    /// against its visible row. Segment posting blocks are read lazily, one at a
    /// time, and blocks outside `range` are never read. Segments older than
    /// v5 have no `__ord:` postings, so for those the keys are derived from the
    /// segment's own rows instead.
    pub fn walk_posting_range<'v>(
        &'v self,
        range: &PostingRange<'_>,
        descending: bool,
    ) -> Result<OrderedPostingWalk<'v>> {
        let mut sources: Vec<PostingSource<'v>> = Vec::new();
        if !range_is_empty(range) {
            for seg in &self.manifest.segments {
                let footer = self.load_footer(&seg.id)?;
                if range.index_name.starts_with(ORDERED_INDEX_PREFIX)
                    && !footer.has_ordered_postings()
                {
                    sources.push(self.legacy_ordered_source(&seg.id, &footer, range, descending)?);
                    continue;
                }
                let (mut blocks, pruned): (Vec<_>, Vec<_>) = footer
                    .posting_blocks
                    .iter()
                    .partition(|b| range.overlaps_block(&b.min_key, &b.max_key));
                ReadCounters::add(&self.counters.posting_blocks_pruned, pruned.len());
                if blocks.is_empty() {
                    continue;
                }
                if descending {
                    blocks.reverse();
                }
                sources.push(Box::new(SegmentPostingSource {
                    objects: self.objects,
                    counters: &self.counters,
                    segment_id: seg.id.clone(),
                    blocks: blocks.into_iter().cloned().collect(),
                    next_block: 0,
                    range: OwnedRange::from(range),
                    descending,
                    buffered: Vec::new().into_iter(),
                }));
            }
        }
        for layer in std::iter::once(self.memtable).chain(self.overlays.iter().copied()) {
            let model = range.model.to_string();
            sources.push(Box::new(
                layer
                    .iter_posting_range(range, descending)
                    .map(move |(k, id)| Ok((k.to_string(), RowKey::new(model.as_str(), id)))),
            ));
        }
        OrderedPostingWalk::new(sources, descending)
    }

    /// Derive `(key, RowKey)` postings for a pre-v5 segment from its rows.
    fn legacy_ordered_source<'v>(
        &'v self,
        segment_id: &str,
        footer: &SegmentFooter,
        range: &PostingRange<'_>,
        descending: bool,
    ) -> Result<PostingSource<'v>> {
        let mut entries = Vec::new();
        for (key, row) in SegmentReader::scan_model(self.objects, segment_id, footer, range.model)?
        {
            for (name, value) in self.schema.extract_index_keys(&key.model, &row) {
                if name == range.index_name && range.contains_value(&value) {
                    entries.push((value, key.clone()));
                }
            }
        }
        entries.sort();
        if descending {
            entries.reverse();
        }
        Ok(Box::new(entries.into_iter().map(Ok)))
    }

    /// Planner estimate of live rows of `model`, read only from segment
    /// footers and in-memory layers (never a data block): the `row_count` of
    /// every segment data block whose `[min_key, max_key]` spans `model`, plus
    /// the memtable and overlay rows of `model`. Shadowed versions, tombstones,
    /// and blocks shared with neighbouring models are counted, so this is an
    /// upper bound.
    pub fn estimate_model_rows(&self, model: &str) -> usize {
        let mut rows = 0usize;
        for seg in &self.manifest.segments {
            // An unreadable footer contributes nothing here; execution
            // surfaces the storage error itself.
            let Ok(footer) = self.load_footer(&seg.id) else {
                continue;
            };
            rows += footer
                .data_blocks
                .iter()
                .filter(|b| {
                    b.min_key.model.as_str() <= model && model <= b.max_key.model.as_str()
                })
                .map(|b| b.row_count as usize)
                .sum::<usize>();
        }
        for layer in std::iter::once(self.memtable).chain(self.overlays.iter().copied()) {
            rows += layer.scan_range(model, None, None).len();
        }
        rows
    }

    /// Planner estimate of how many candidate rows an index-driven
    /// `candidates` strategy yields, from footers and posting lists only
    /// (never a data block), or `None` when there is no cheap estimate. Same
    /// as [`Self::estimate_candidate_count_bounded`] with no bound.
    pub fn estimate_candidate_count(
        &self,
        model: &str,
        candidates: &CandidateStrategy,
    ) -> Result<Option<usize>> {
        self.estimate_candidate_count_bounded(model, candidates, None)
    }

    /// Planner estimate of how many candidate rows an index-driven
    /// `candidates` strategy yields, from segment footers and posting lists
    /// only (never a data block), or `None` when there is no cheap estimate:
    ///
    /// - `Empty` -> `Some(0)`; `PrimaryKeyLookup` -> `Some(ids.len())`.
    /// - `IndexAccess` -> the probe's estimate.
    /// - `StagedConjunction` -> the smallest stage estimate (an upper bound on
    ///   the intersection), `None` when no stage has one.
    /// - `IndexUnion` -> the sum of its branch estimates (an upper bound on
    ///   the union), `None` when any branch has none.
    /// - `ModelScan` -> `None`.
    ///
    /// Probe estimates count distinct `RowKey`s across every layer (segments,
    /// memtable, overlays):
    ///
    /// - `AnyKey` / `AllKeys` -> union / intersection of the exact posting
    ///   lists (`None` on an `__ord:` index, which only takes range probes).
    /// - `Range` -> postings whose key lies in the range (this covers `__ord:`
    ///   ranges, prefixes and exact-numeric points). On an `__ord:` index the
    ///   estimate is `None` as soon as any segment is older than v5 (or its
    ///   footer is unreadable): those segments have no `__ord:` postings, and
    ///   deriving them would read data blocks.
    ///
    /// Stale postings of shadowed rows are counted, so estimates are upper
    /// bounds.
    ///
    /// `stop_at` bounds the work: once a count reaches `stop_at` the result
    /// is some value `>= stop_at` (range probes stop reading posting blocks
    /// there, a union stops adding branches), while every count below
    /// `stop_at` is exact. Whether an estimate is `None` never depends on
    /// `stop_at`. The planner passes the smallest candidate count at which
    /// `OrderFirst` wins (see `order_first_stop_at`); since that rule is
    /// monotone in the count, a bounded estimate plans exactly like the full
    /// one.
    pub fn estimate_candidate_count_bounded(
        &self,
        model: &str,
        candidates: &CandidateStrategy,
        stop_at: Option<usize>,
    ) -> Result<Option<usize>> {
        Ok(match candidates {
            CandidateStrategy::Empty => Some(0),
            CandidateStrategy::PrimaryKeyLookup { ids, .. } => Some(ids.len()),
            CandidateStrategy::IndexAccess { probe, .. } => {
                self.estimate_probe(model, probe, stop_at)?
            }
            CandidateStrategy::StagedConjunction { stages, .. } => {
                let mut best: Option<usize> = None;
                for stage in stages {
                    if let Some(n) = self.estimate_probe(model, stage, stop_at)? {
                        best = Some(best.map_or(n, |b| b.min(n)));
                    }
                }
                best
            }
            CandidateStrategy::IndexUnion { branches, .. } => {
                // Decide estimability up front so an early stop can never
                // hide a later branch without an estimate.
                for branch in branches {
                    if !self.probe_is_estimable(branch) {
                        return Ok(None);
                    }
                }
                let mut sum = 0usize;
                for branch in branches {
                    if stop_at.is_some_and(|s| sum >= s) {
                        break;
                    }
                    let remaining = stop_at.map(|s| s - sum);
                    let Some(n) = self.estimate_probe(model, branch, remaining)? else {
                        return Ok(None);
                    };
                    sum = sum.saturating_add(n);
                }
                Some(sum)
            }
            CandidateStrategy::ModelScan { .. } => None,
        })
    }

    /// Whether [`Self::estimate_probe`] returns `Some` for `probe`, decided
    /// from segment footers alone.
    fn probe_is_estimable(&self, probe: &IndexProbe) -> bool {
        if !probe.index_name.starts_with(ORDERED_INDEX_PREFIX) {
            return true;
        }
        matches!(probe.kind, ProbeKind::Range(_))
            && self.manifest.segments.iter().all(|seg| {
                self.load_footer(&seg.id)
                    .is_ok_and(|footer| footer.has_ordered_postings())
            })
    }

    fn estimate_probe(
        &self,
        model: &str,
        probe: &IndexProbe,
        stop_at: Option<usize>,
    ) -> Result<Option<usize>> {
        if !self.probe_is_estimable(probe) {
            return Ok(None);
        }
        let posting =
            |key: &str| self.scan_posting_keys(&PostingKey::index(model, &probe.index_name, key));
        Ok(match &probe.kind {
            ProbeKind::AnyKey(keys) => {
                let mut union = BTreeSet::new();
                for key in keys {
                    union.extend(posting(key)?);
                }
                Some(union.len())
            }
            ProbeKind::AllKeys(keys) => {
                let mut acc: Option<BTreeSet<RowKey>> = None;
                for key in keys {
                    let next = posting(key)?;
                    let next = match acc {
                        None => next,
                        Some(prev) => prev.intersection(&next).cloned().collect(),
                    };
                    if next.is_empty() {
                        return Ok(Some(0));
                    }
                    acc = Some(next);
                }
                Some(acc.map_or(0, |s| s.len()))
            }
            ProbeKind::Range(range) => Some(self.count_posting_range(
                &range.as_posting_range(model, &probe.index_name),
                stop_at,
            )?),
        })
    }

    /// Distinct `RowKey`s with a posting in `range` across every layer,
    /// stopping (without reading further posting blocks) once the count
    /// reaches `stop_at`. Callers ensure every segment holds postings for
    /// `range.index_name` (see [`Self::probe_is_estimable`]).
    fn count_posting_range(&self, range: &PostingRange<'_>, stop_at: Option<usize>) -> Result<usize> {
        let mut union: BTreeSet<RowKey> = BTreeSet::new();
        let reached = |union: &BTreeSet<RowKey>| stop_at.is_some_and(|s| union.len() >= s);
        // In-memory layers first: they cost no IO.
        'layers: for layer in std::iter::once(self.memtable).chain(self.overlays.iter().copied()) {
            for (_, id) in layer.iter_posting_range(range, false) {
                if reached(&union) {
                    break 'layers;
                }
                union.insert(RowKey::new(range.model, id));
            }
        }
        for seg in &self.manifest.segments {
            if reached(&union) {
                break;
            }
            let footer = self.load_footer(&seg.id)?;
            let read = SegmentReader::collect_posting_range_keys(
                self.objects,
                &seg.id,
                &footer,
                range,
                &mut union,
                stop_at,
            )?;
            ReadCounters::add(&self.counters.posting_blocks_read, read);
        }
        Ok(union.len())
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

    /// Execute a declarative [`QuerySpec`](crate::query::QuerySpec) across this view's
    /// full LSM stack (segments + confirmed memtable + optimistic/fork overlays).
    pub fn query(
        &self,
        spec: &crate::query::QuerySpec,
        filter: Option<&SyncFilter>,
    ) -> Result<crate::query::QueryResult> {
        crate::query::execute_query(self, spec, filter, &crate::query::QueryLimits::default())
    }

    /// Execute a count-only [`QuerySpec`](crate::query::QuerySpec) across this view.
    pub fn count_query(
        &self,
        spec: &crate::query::QuerySpec,
        filter: Option<&SyncFilter>,
    ) -> Result<usize> {
        crate::query::execute_count(self, spec, filter, &crate::query::QueryLimits::default())
    }

    /// Execute a grouped aggregate [`QuerySpec`](crate::query::QuerySpec) across this view.
    pub fn aggregate(
        &self,
        spec: &crate::query::QuerySpec,
        filter: Option<&SyncFilter>,
    ) -> Result<crate::query::AggregateResult> {
        crate::query::execute_aggregate(self, spec, filter, &crate::query::QueryLimits::default())
    }

    /// Generate a dry or analyzed [`ExplainReport`](crate::query::ExplainReport) for `spec`.
    pub fn explain(
        &self,
        spec: &crate::query::QuerySpec,
        filter: Option<&SyncFilter>,
        analyze: bool,
    ) -> Result<crate::query::ExplainReport> {
        crate::query::explain_query(
            self,
            spec,
            filter,
            &crate::query::QueryLimits::default(),
            analyze,
            false,
        )
    }

    fn ordered_segments(&self) -> Vec<&SegmentMeta> {
        let mut segs: Vec<&SegmentMeta> = self.manifest.segments.iter().collect();
        segs.sort_by(|a, b| b.level.cmp(&a.level).then_with(|| a.max_seq.cmp(&b.max_seq)));
        segs
    }

    fn load_footer(&self, seg_id: &str) -> Result<Cow<'a, SegmentFooter>> {
        load_footer(self.footer_cache, self.objects, seg_id)
    }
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

/// Whether `range` provably holds no key (`BTreeMap::range` would panic).
fn range_is_empty(range: &PostingRange<'_>) -> bool {
    match (range.min_key, range.max_key) {
        (Some(lo), Some(hi)) => match lo.cmp(hi) {
            Ordering::Greater => true,
            Ordering::Equal => !(range.inclusive_min && range.inclusive_max),
            Ordering::Less => false,
        },
        _ => false,
    }
}

type PostingSource<'v> = Box<dyn Iterator<Item = Result<(String, RowKey)>> + 'v>;

#[derive(Debug, Clone)]
struct OwnedRange {
    model: String,
    index_name: String,
    min_key: Option<String>,
    max_key: Option<String>,
    inclusive_min: bool,
    inclusive_max: bool,
}

impl From<&PostingRange<'_>> for OwnedRange {
    fn from(r: &PostingRange<'_>) -> Self {
        Self {
            model: r.model.to_string(),
            index_name: r.index_name.to_string(),
            min_key: r.min_key.map(str::to_string),
            max_key: r.max_key.map(str::to_string),
            inclusive_min: r.inclusive_min,
            inclusive_max: r.inclusive_max,
        }
    }
}

impl OwnedRange {
    fn as_range(&self) -> PostingRange<'_> {
        PostingRange {
            model: &self.model,
            index_name: &self.index_name,
            min_key: self.min_key.as_deref(),
            max_key: self.max_key.as_deref(),
            inclusive_min: self.inclusive_min,
            inclusive_max: self.inclusive_max,
        }
    }
}

/// Lazily range-reads one overlapping posting block at a time.
struct SegmentPostingSource<'v, O: ObjectStore> {
    objects: &'v O,
    counters: &'v ReadCounters,
    segment_id: String,
    /// Overlapping blocks in walk order.
    blocks: Vec<PostingBlockEntry>,
    next_block: usize,
    range: OwnedRange,
    descending: bool,
    buffered: std::vec::IntoIter<(String, RowKey)>,
}

impl<O: ObjectStore> Iterator for SegmentPostingSource<'_, O> {
    type Item = Result<(String, RowKey)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(item) = self.buffered.next() {
                return Some(Ok(item));
            }
            let entry = self.blocks.get(self.next_block)?;
            self.next_block += 1;
            ReadCounters::add(&self.counters.posting_blocks_read, 1);
            let decoded =
                match SegmentReader::read_posting_block(self.objects, &self.segment_id, entry) {
                    Ok(d) => d,
                    Err(e) => {
                        self.next_block = self.blocks.len();
                        return Some(Err(e));
                    }
                };
            let range = self.range.as_range();
            let mut items: Vec<(String, RowKey)> = decoded
                .into_iter()
                .filter(|(pk, _)| range.contains(pk))
                .flat_map(|(pk, keys)| {
                    let value = pk.key_value;
                    keys.into_iter().map(move |k| (value.clone(), k))
                })
                .collect();
            if self.descending {
                items.reverse();
            }
            self.buffered = items.into_iter();
        }
    }
}

struct WalkHead {
    key: String,
    row: RowKey,
    source: usize,
    descending: bool,
}

impl PartialEq for WalkHead {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for WalkHead {}
impl PartialOrd for WalkHead {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for WalkHead {
    /// Max-heap order: the entry to emit next compares greatest.
    fn cmp(&self, other: &Self) -> Ordering {
        let natural =
            (&self.key, &self.row, self.source).cmp(&(&other.key, &other.row, other.source));
        if self.descending {
            natural
        } else {
            natural.reverse()
        }
    }
}

/// Ordered k-way merge over per-layer posting sources (see
/// [`ReadView::walk_posting_range`]).
pub struct OrderedPostingWalk<'v> {
    sources: Vec<PostingSource<'v>>,
    heap: BinaryHeap<WalkHead>,
    descending: bool,
}

impl<'v> OrderedPostingWalk<'v> {
    fn new(sources: Vec<PostingSource<'v>>, descending: bool) -> Result<Self> {
        let mut walk = Self {
            heap: BinaryHeap::with_capacity(sources.len()),
            sources,
            descending,
        };
        for source in 0..walk.sources.len() {
            walk.refill(source)?;
        }
        Ok(walk)
    }

    fn refill(&mut self, source: usize) -> Result<()> {
        if let Some(item) = self.sources[source].next() {
            let (key, row) = item?;
            self.heap.push(WalkHead {
                key,
                row,
                source,
                descending: self.descending,
            });
        }
        Ok(())
    }

    /// Number of layers feeding this walk.
    pub fn source_count(&self) -> usize {
        self.sources.len()
    }
}

impl Iterator for OrderedPostingWalk<'_> {
    type Item = Result<(String, RowKey)>;

    fn next(&mut self) -> Option<Self::Item> {
        let head = self.heap.pop()?;
        if let Err(e) = self.refill(head.source) {
            return Some(Err(e));
        }
        Some(Ok((head.key, head.row)))
    }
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
    get_confirmed_row_counted(memtable, objects, manifest, footer_cache, key, None)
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

fn get_confirmed_row_counted<O: ObjectStore>(
    memtable: &MemLayer,
    objects: &O,
    manifest: &Manifest,
    footer_cache: &BTreeMap<String, SegmentFooter>,
    key: &RowKey,
    counters: Option<&ReadCounters>,
) -> Result<Option<RowState>> {
    let mut acc: Option<RowState> = None;

    // Merge segments oldest-to-newest so per-field LWW and CRDT updates combine properly.
    let mut segs: Vec<&SegmentMeta> = manifest.segments.iter().collect();
    segs.sort_by(|a, b| b.level.cmp(&a.level).then_with(|| a.max_seq.cmp(&b.max_seq)));

    for seg in segs {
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
            if let Some(c) = counters {
                ReadCounters::add(&c.bloom_skips, 1);
            }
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
