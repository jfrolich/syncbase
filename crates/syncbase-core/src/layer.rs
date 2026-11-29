use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use crate::error::Result;
use crate::manifest::{Manifest, SegmentMeta};
use crate::protocol::SyncFilter;
use crate::schema::SchemaDescriptor;
use crate::schema::full_text_index_name;
use crate::segment::{PostingKey, PostingRange, SegmentFooter, SegmentReader};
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
    postings: BTreeMap<PostingKey, BTreeSet<RowKey>>,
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

    pub fn posting_count(&self) -> usize {
        self.postings.len()
    }

    pub fn clear(&mut self) {
        self.rows.clear();
        self.postings.clear();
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

    /// Read-only view of maintained posting-list entries.
    pub fn postings(&self) -> &BTreeMap<PostingKey, BTreeSet<RowKey>> {
        &self.postings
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

    /// O(log P) posting-list lookup for an index or sync-group key in this layer.
    pub fn scan_posting(&self, pk: &PostingKey) -> Option<&BTreeSet<RowKey>> {
        self.postings.get(pk)
    }

    /// O(log P + K) ordered scan of posting lists whose key lies in `range`.
    pub fn scan_posting_range(
        &self,
        range: &PostingRange<'_>,
    ) -> Vec<(&PostingKey, &BTreeSet<RowKey>)> {
        let start = PostingKey::index(range.model, range.index_name, range.min_key.unwrap_or(""));
        self.postings
            .range((Bound::Included(start), Bound::Unbounded))
            .take_while(|(pk, _)| pk.model == range.model && pk.index_name == range.index_name)
            .filter(|(pk, _)| range.contains_value(&pk.key_value))
            .collect()
    }

    /// Insert or replace a row and incrementally update its posting-list entries.
    pub fn upsert(&mut self, key: RowKey, row: RowState, schema: &SchemaDescriptor) {
        let old_pks = self
            .rows
            .get(&key)
            .map(|prev| extract_posting_keys(&key, prev, schema))
            .unwrap_or_default();
        let new_pks = extract_posting_keys(&key, &row, schema);
        self.rows.insert(key.clone(), row);
        self.apply_posting_diff(&key, &old_pks, &new_pks);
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
        self.apply_posting_diff(&key, &old_pks, &new_pks);
        res
    }

    /// Remove a row and clean up all of its posting-list entries.
    pub fn remove(&mut self, key: &RowKey, schema: &SchemaDescriptor) -> Option<RowState> {
        let prev = self.rows.remove(key)?;
        let old_pks = extract_posting_keys(key, &prev, schema);
        self.apply_posting_diff(key, &old_pks, &[]);
        Some(prev)
    }

    fn apply_posting_diff(&mut self, key: &RowKey, old_pks: &[PostingKey], new_pks: &[PostingKey]) {
        for pk in old_pks {
            if !new_pks.contains(pk) {
                let remove_entry = if let Some(set) = self.postings.get_mut(pk) {
                    set.remove(key);
                    set.is_empty()
                } else {
                    false
                };
                if remove_entry {
                    self.postings.remove(pk);
                }
            }
        }
        for pk in new_pks {
            if !old_pks.contains(pk) {
                self.postings
                    .entry(pk.clone())
                    .or_default()
                    .insert(key.clone());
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
        if let Some(keys) = self.memtable.scan_posting(pk) {
            candidates.extend(keys.iter().cloned());
        }
        for layer in &self.overlays {
            if let Some(keys) = layer.scan_posting(pk) {
                candidates.extend(keys.iter().cloned());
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
                .extract_index_keys(&key.model, &row)
                .iter()
                .any(|(n, v)| n == index_name && v == key_value);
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
            for (_, keys) in layer.scan_posting_range(&range) {
                candidates.extend(keys.iter().cloned());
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
                .extract_index_keys(&key.model, &row)
                .into_iter()
                .filter(|(n, v)| n == index_name && range.contains_value(v))
                .map(|(_, v)| v);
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
                .extract_index_keys(&key.model, &row)
                .into_iter()
                .filter(|(name, _)| *name == index_name)
                .map(|(_, v)| v)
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

    fn load_footer(&self, seg_id: &str) -> Result<SegmentFooter> {
        if let Some(f) = self.footer_cache.get(seg_id) {
            return Ok(f.clone());
        }
        SegmentReader::read_footer(self.objects, seg_id)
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
        let footer = match footer_cache.get(&seg.id) {
            Some(f) => f.clone(),
            None => SegmentReader::read_footer(objects, &seg.id)?,
        };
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
