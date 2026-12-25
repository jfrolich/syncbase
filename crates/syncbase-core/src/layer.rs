use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::Arc;

use crate::block_cache::{BlockCache, BlockCacheRef, FxBuild};
use crate::block_transform::BlockTransformerRef;
use crate::error::Result;
use crate::index::maintain::DocEntries;
use crate::manifest::{FieldStats, Manifest, SegmentMeta};
use crate::protocol::SyncFilter;
use crate::query::index_exec::view_exec::{self, TailMasks};
use crate::query::index_exec::{IndexExplain, ReadCaches, ScanSpec};
use crate::query::{AggregateResult, QueryLimits, QueryResult, QuerySpec};
use crate::query::DocSet;
use crate::schema::{full_text_index_name, tokenize_full_text_counts, SchemaDescriptor};
use crate::segment::{SegmentFooter, SegmentReader};
use crate::storage::ObjectStore;
use crate::value::{RowBytes, RowKey, RowState, Value};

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
    lists: BTreeMap<String, KeyLists>,
    /// Full-text field, then slot, then the field's tokens.
    text: BTreeMap<String, HashMap<u32, TextDoc>>,
    /// Per full-text field: live rows with a token in it and their summed
    /// lengths (the layer's share of `manifest.index.stats`).
    field_stats: BTreeMap<String, FieldStats>,
    /// Slots of rows removed by [`MemLayer::remove_deferred`] whose
    /// postings are still in `lists` and `text`: queries hide them until
    /// [`MemLayer::reclaim_removed`] cleans them up.
    dead: DocSet,
}

impl ModelPostings {
    /// Slots of live rows.
    pub fn live(&self) -> &DocSet {
        &self.live
    }

    /// Slots of removed rows whose postings are not cleaned up yet
    /// ([`MemLayer::remove_deferred`]); a query hides them.
    pub fn dead(&self) -> &DocSet {
        &self.dead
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
    pub fn index<'s>(&'s self, index: &str) -> Option<impl Iterator<Item = (&'s str, &'s DocSet)> + 's> {
        Some(self.lists.get(index)?.range(Bound::Unbounded, Bound::Unbounded))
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
        Box::new(keys.range(lo, hi))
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
        self.slot_of.is_empty() && self.dead.is_empty()
    }

    /// Hide `slot` (its row is gone) without touching its postings: the
    /// row leaves `live`, its key's slot mapping and the statistics now.
    fn kill(&mut self, id: &str, slot: u32) {
        self.slot_of.remove(id);
        self.live.remove(slot);
        self.dead.insert(slot);
        for (field, docs) in &self.text {
            if let Some(doc) = docs.get(&slot) {
                if let Some(s) = self.field_stats.get_mut(field) {
                    s.docs = s.docs.saturating_sub(1);
                    s.tokens = s.tokens.saturating_sub(u64::from(doc.len));
                    if *s == FieldStats::default() {
                        self.field_stats.remove(field);
                    }
                }
            }
        }
    }

    /// Remove the postings of dead `slot` (entries `old`) and free it.
    fn bury(&mut self, slot: u32, old: Option<&DocEntries>) {
        if let Some(old) = old {
            for (index, key) in &old.plain {
                remove_posting(&mut self.lists, index, key, slot);
            }
        }
        let lists = &mut self.lists;
        self.text.retain(|field, docs| {
            if let Some(doc) = docs.remove(&slot) {
                let index = full_text_index_name(field);
                for (token, _) in &doc.tokens {
                    remove_posting(lists, &index, token, slot);
                }
            }
            !docs.is_empty()
        });
        self.dead.remove(slot);
        self.keys[slot as usize] = None;
        self.free.push(slot);
    }

    /// Replace the plain postings of `slot` (entries `old`) with those of
    /// `new` (full-text entries are [`Self::set_text`]'s).
    fn apply_plain(&mut self, slot: u32, old: Option<&DocEntries>, new: Option<&DocEntries>) {
        let empty = BTreeSet::new();
        let old = old.map_or(&empty, |e| &e.plain);
        let new = new.map_or(&empty, |e| &e.plain);
        for (index, key) in old.difference(new) {
            remove_posting(&mut self.lists, index, key, slot);
        }
        for (index, key) in new.difference(old) {
            add_posting(&mut self.lists, index, key, slot);
        }
    }

    /// Replace the full-text fields of `slot` with `new` (each field with at
    /// least one token, by name): its postings, statistics and tokens. The
    /// old ones are the tokens the slot holds, so a row's text is never
    /// tokenized again to remove it.
    fn set_text(&mut self, slot: u32, new: Vec<(String, TextDoc)>) {
        let mut old: Vec<(String, TextDoc)> = Vec::new();
        self.text.retain(|field, docs| {
            if let Some(doc) = docs.remove(&slot) {
                old.push((field.clone(), doc));
            }
            !docs.is_empty()
        });
        for (field, doc) in &old {
            if let Some(s) = self.field_stats.get_mut(field) {
                s.docs = s.docs.saturating_sub(1);
                s.tokens = s.tokens.saturating_sub(u64::from(doc.len));
                if *s == FieldStats::default() {
                    self.field_stats.remove(field);
                }
            }
        }
        for (field, doc) in &new {
            let s = match self.field_stats.get_mut(field) {
                Some(s) => s,
                None => self.field_stats.entry(field.clone()).or_default(),
            };
            s.docs += 1;
            s.tokens += u64::from(doc.len);
        }
        fn tokens<'d>(docs: &'d [(String, TextDoc)], field: &str) -> impl Iterator<Item = &'d str> {
            docs.iter()
                .find(|(f, _)| f == field)
                .map_or(&[][..], |(_, d)| d.tokens.as_slice())
                .iter()
                .map(|(t, _)| t.as_str())
        }
        let mut fields: Vec<&str> = old.iter().chain(&new).map(|(f, _)| f.as_str()).collect();
        fields.sort_unstable();
        fields.dedup();
        for field in fields {
            // Both token lists ascend: one merge finds what left and what came.
            let index = full_text_index_name(field);
            let (mut gone, mut came) = (tokens(&old, field).peekable(), tokens(&new, field).peekable());
            let mut added: Vec<&str> = Vec::new();
            loop {
                match (gone.peek(), came.peek()) {
                    (Some(a), Some(b)) if a == b => {
                        gone.next();
                        came.next();
                    }
                    (Some(a), b) if b.is_none_or(|b| a < b) => {
                        remove_posting(&mut self.lists, &index, a, slot);
                        gone.next();
                    }
                    (_, Some(b)) => {
                        added.push(b);
                        came.next();
                    }
                    (None, None) => break,
                    (Some(_), None) => unreachable!("handled above"),
                }
            }
            if added.is_empty() {
                continue;
            }
            let keys = match self.lists.get_mut(index.as_str()) {
                Some(k) => k,
                None => self.lists.entry(index).or_default(),
            };
            for token in added {
                keys.insert(token, slot);
            }
        }
        for (field, doc) in new {
            match self.text.get_mut(&field) {
                Some(docs) => docs.insert(slot, doc),
                None => self.text.entry(field).or_default().insert(slot, doc),
            };
        }
    }
}

/// The keys of one index of a [`ModelPostings`] with their slots: found by
/// hash on writes and point reads (a write touches a key per token, and a
/// memtable holds tens of thousands of keys), walked in key order by range
/// reads.
#[derive(Debug, Default, Clone)]
struct KeyLists {
    at: HashMap<Arc<str>, u32, FxBuild>,
    order: BTreeMap<Arc<str>, u32>,
    sets: Vec<DocSet>,
    free: Vec<u32>,
}

impl KeyLists {
    fn get(&self, key: &str) -> Option<&DocSet> {
        self.at.get(key).map(|&i| &self.sets[i as usize])
    }

    fn insert(&mut self, key: &str, slot: u32) {
        if let Some(&i) = self.at.get(key) {
            self.sets[i as usize].insert(slot);
            return;
        }
        let mut set = DocSet::new();
        set.insert(slot);
        let i = match self.free.pop() {
            Some(i) => {
                self.sets[i as usize] = set;
                i
            }
            None => {
                self.sets.push(set);
                u32::try_from(self.sets.len() - 1).expect("fewer than 2^32 keys in a layer")
            }
        };
        let key: Arc<str> = Arc::from(key);
        self.at.insert(key.clone(), i);
        self.order.insert(key, i);
    }

    fn remove(&mut self, key: &str, slot: u32) {
        let Some(&i) = self.at.get(key) else {
            return;
        };
        let set = &mut self.sets[i as usize];
        set.remove(slot);
        if set.is_empty() {
            self.at.remove(key);
            self.order.remove(key);
            self.free.push(i);
        }
    }

    fn is_empty(&self) -> bool {
        self.at.is_empty()
    }

    fn range<'s>(&'s self, lo: Bound<&str>, hi: Bound<&str>) -> impl DoubleEndedIterator<Item = (&'s str, &'s DocSet)> + 's {
        self.order
            .range::<str, _>((lo, hi))
            .map(|(k, &i)| (&**k, &self.sets[i as usize]))
    }

    /// Drop up to `*left` items ([`LayerGarbage::release`]).
    fn release(&mut self, left: &mut usize) {
        while *left > 0 && self.order.pop_first().is_some() {
            *left -= 1;
        }
        release_hash(&mut self.at, left);
        let k = (*left).min(self.sets.len());
        self.sets.truncate(self.sets.len() - k);
        *left -= k;
        if self.order.is_empty() && self.at.is_empty() && self.sets.is_empty() {
            self.free.clear();
        }
    }

    fn released(&self) -> bool {
        self.order.is_empty() && self.at.is_empty() && self.sets.is_empty()
    }
}

type Lists = BTreeMap<String, KeyLists>;

fn add_posting(lists: &mut Lists, index: &str, key: &str, slot: u32) {
    match lists.get_mut(index) {
        Some(k) => k,
        None => lists.entry(index.to_string()).or_default(),
    }
    .insert(key, slot);
}

fn remove_posting(lists: &mut Lists, index: &str, key: &str, slot: u32) {
    let Some(keys) = lists.get_mut(index) else {
        return;
    };
    keys.remove(key, slot);
    if keys.is_empty() {
        lists.remove(index);
    }
}

/// The full-text fields of `row` (a tombstone has none) with at least one
/// token, as [`ModelPostings::set_text`] takes them.
fn text_docs(schema: &SchemaDescriptor, model: &str, row: &RowState) -> Vec<(String, TextDoc)> {
    let mut out = Vec::new();
    if row.is_deleted() {
        return out;
    }
    let Some(m) = schema.get_model(model) else {
        return out;
    };
    for f in m.fields.iter().filter(|f| f.full_text) {
        let Some(Value::String(s)) = row.scalar_field(&f.name) else {
            continue;
        };
        let (tokens, len) = tokenize_full_text_counts(s);
        if !tokens.is_empty() {
            out.push((f.name.clone(), TextDoc { len, tokens }));
        }
    }
    out
}

/// Whether `a` and `b` (rows of `model`) hold the same full-text fields.
fn same_full_text(schema: &SchemaDescriptor, model: &str, a: &RowState, b: &RowState) -> bool {
    schema.get_model(model).is_some_and(|m| {
        m.fields
            .iter()
            .filter(|f| f.full_text)
            .all(|f| a.scalar_field(&f.name) == b.scalar_field(&f.name))
    })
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

/// The parts of a [`MemLayer`] being released a chunk at a time. Taking a
/// layer apart is O(models): the maps are moved whole and emptied by
/// [`Self::release`].
#[derive(Debug, Default)]
pub struct LayerGarbage {
    rows: BTreeMap<RowKey, RowBytes>,
    removed: Vec<(RowKey, u32, RowBytes)>,
    models: Vec<ModelPostings>,
}

/// Remove up to `*left` entries of `map` (each removal is O(1); the scan
/// for occupied buckets is cheap next to the frees).
fn release_hash<K: Clone + Eq + std::hash::Hash, V, S: std::hash::BuildHasher>(
    map: &mut HashMap<K, V, S>,
    left: &mut usize,
) {
    let take = (*left).min(map.len());
    let keys: Vec<K> = map.keys().take(take).cloned().collect();
    for k in keys {
        map.remove(&k);
    }
    *left -= take;
}

impl LayerGarbage {
    /// Release up to about `max` items; `true` when nothing is left.
    pub fn release(&mut self, max: usize) -> bool {
        let mut left = max;
        while left > 0 && self.rows.pop_first().is_some() {
            left -= 1;
        }
        let k = left.min(self.removed.len());
        self.removed.truncate(self.removed.len() - k);
        left -= k;
        while left > 0 {
            let Some(m) = self.models.last_mut() else {
                break;
            };
            let k = left.min(m.keys.len());
            m.keys.truncate(m.keys.len() - k);
            left -= k;
            release_hash(&mut m.slot_of, &mut left);
            while left > 0 {
                let Some(mut entry) = m.lists.first_entry() else {
                    break;
                };
                entry.get_mut().release(&mut left);
                if entry.get().released() {
                    entry.remove();
                }
            }
            while left > 0 {
                let Some(mut entry) = m.text.first_entry() else {
                    break;
                };
                release_hash(entry.get_mut(), &mut left);
                if entry.get().is_empty() {
                    entry.remove();
                }
            }
            if left > 0 {
                self.models.pop();
                left -= 1;
            }
        }
        self.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.removed.is_empty() && self.models.is_empty()
    }
}

/// An indexed, mutable layer of rows: primary rows by key and, per model,
/// postings in the keyspace of index files ([`ModelPostings`]), kept exact
/// for every row's current state on each write.
///
/// Used for the confirmed memtable, the default optimistic overlay and named
/// overlays. A query reads these postings instead of scanning the rows
/// (RFC 0003 section 9.4).
///
/// Rows are kept encoded ([`RowBytes`], RFC 0004 section 10.11) and decoded
/// on read: [`Self::get`] lends the bytes, [`Self::row`] decodes.
#[derive(Debug, Default, Clone)]
pub struct MemLayer {
    rows: BTreeMap<RowKey, RowBytes>,
    models: BTreeMap<String, ModelPostings>,
    /// Changes with every write; equal versions mean equal contents (a
    /// clone keeps it), so caches can key derived data on it.
    version: u64,
    /// Keep rows only, without postings ([`Self::set_rows_only`]).
    rows_only: bool,
    /// Rows removed by [`Self::remove_deferred`] whose postings are still
    /// to clean up: key, slot and the row as it was.
    removed: Vec<(RowKey, u32, RowBytes)>,
}

/// Source of [`MemLayer::version`]s, unique across layers.
static LAYER_VERSIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

impl MemLayer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Identifies the layer's contents: it changes on every write.
    pub fn version(&self) -> u64 {
        self.version
    }

    fn touch(&mut self) {
        self.version = LAYER_VERSIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Keep rows only (`true`: postings are dropped and no longer kept) or
    /// rows with their postings (`false`: rebuilt from the rows). A layer
    /// without postings serves point reads and key scans; queries over it
    /// fail ([`Self::rows_only`]). The server's hot engine needs none: its
    /// queries run on the edge reader over the tail rows (RFC 0003 9.7).
    pub fn set_rows_only(&mut self, rows_only: bool, schema: &SchemaDescriptor) {
        if self.rows_only == rows_only {
            return;
        }
        self.rows_only = rows_only;
        if rows_only {
            self.touch();
            self.models.clear();
            self.removed.clear();
        } else {
            self.reindex(schema);
        }
    }

    /// Whether the layer keeps rows without postings.
    pub fn rows_only(&self) -> bool {
        self.rows_only
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn clear(&mut self) {
        self.touch();
        self.rows.clear();
        self.models.clear();
        self.removed.clear();
    }

    /// Remove a row in time independent of its size: it leaves the rows,
    /// the live set and the statistics at once, while its postings stay
    /// behind a mask (queries hide the slot) until [`Self::reclaim_removed`]
    /// cleans them up. Reads are as after [`Self::remove`].
    pub fn remove_deferred(&mut self, key: &RowKey) -> Option<RowBytes> {
        let prev = self.rows.remove(key)?;
        self.touch();
        if self.rows_only {
            return Some(prev);
        }
        if let Some(m) = self.models.get_mut(&key.model) {
            if let Some(slot) = m.slot(&key.id) {
                m.kill(&key.id, slot);
                self.removed.push((key.clone(), slot, prev.clone()));
            }
        }
        Some(prev)
    }

    /// Rows removed with [`Self::remove_deferred`] whose postings are not
    /// cleaned up yet.
    pub fn removed_pending(&self) -> usize {
        self.removed.len()
    }

    /// Clean up the postings of up to `max` removed rows; `true` when none
    /// is left. Queries do not change (the slots were hidden).
    pub fn reclaim_removed(&mut self, schema: &SchemaDescriptor, max: usize) -> bool {
        for _ in 0..max {
            let Some((key, slot, row)) = self.removed.pop() else {
                return true;
            };
            let old = DocEntries::of_parts(schema, &key.model, &row.decode(), false);
            if let Some(m) = self.models.get_mut(&key.model) {
                if m.dead.contains(slot) {
                    m.bury(slot, old.as_ref());
                }
                if m.is_empty() {
                    self.models.remove(&key.model);
                }
            }
        }
        self.removed.is_empty()
    }

    /// Take the layer apart for a release spread over steps
    /// ([`LayerGarbage`]); dropping a large layer at once costs one free per
    /// string it holds.
    pub fn into_garbage(self) -> LayerGarbage {
        LayerGarbage {
            rows: self.rows,
            removed: self.removed,
            models: self.models.into_values().collect(),
        }
    }

    pub fn contains_key(&self, key: &RowKey) -> bool {
        self.rows.contains_key(key)
    }

    /// The encoded row of `key` ([`Self::row`] decodes it).
    pub fn get(&self, key: &RowKey) -> Option<&RowBytes> {
        self.rows.get(key)
    }

    /// The row of `key`, decoded.
    pub fn row(&self, key: &RowKey) -> Option<RowState> {
        self.rows.get(key).map(RowBytes::decode)
    }

    /// Primary rows in key order, encoded.
    pub fn rows(&self) -> &BTreeMap<RowKey, RowBytes> {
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
    pub fn scan_model(&self, model: &str) -> Vec<(&RowKey, &RowBytes)> {
        self.scan_range(model, None, None)
    }

    /// O(log N + K) bounded range scan for rows of `model` within
    /// `[start_id, end_id)` (empty when the start is not before the end).
    pub fn scan_range(
        &self,
        model: &str,
        start_id: Option<&str>,
        end_id: Option<&str>,
    ) -> Vec<(&RowKey, &RowBytes)> {
        let start = start_id.unwrap_or("");
        // `BTreeMap::range` panics on bounds in the wrong order.
        if end_id.is_some_and(|end| end <= start) {
            return Vec::new();
        }
        let lower = Bound::Included(RowKey::new(model, start));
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
        self.touch();
        let bytes = RowBytes::encode(&row);
        if self.rows_only {
            self.rows.insert(key, bytes);
            return;
        }
        let prev = self.rows.get(&key).map(RowBytes::decode);
        // A write that leaves every full-text field of a live row as it was
        // (a patch of other fields) keeps the row's text postings, length
        // statistics and tokens: they are not computed again.
        let text = !prev
            .as_ref()
            .is_some_and(|p| !p.is_deleted() && !row.is_deleted() && same_full_text(schema, &key.model, p, &row));
        let old = prev.and_then(|p| DocEntries::of_parts(schema, &key.model, &p, false));
        let new = DocEntries::of_parts(schema, &key.model, &row, false);
        let text = text.then(|| text_docs(schema, &key.model, &row));
        self.index_row(&key, !row.is_deleted(), old.as_ref(), new.as_ref(), text);
        self.rows.insert(key, bytes);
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
        self.touch();
        let (mut row, held) = match self.rows.get(&key) {
            Some(prev) => (prev.decode(), true),
            None => (init()?, false),
        };
        let old = match held && !self.rows_only {
            true => DocEntries::of_parts(schema, &key.model, &row, false),
            false => None,
        };
        // The row is stored and indexed after the mutation even when it
        // fails part way, so a partial mutation leaves no stale entries.
        let res = mutate(&mut row);
        if !self.rows_only {
            let new = DocEntries::of_parts(schema, &key.model, &row, false);
            let text = text_docs(schema, &key.model, &row);
            self.index_row(&key, !row.is_deleted(), old.as_ref(), new.as_ref(), Some(text));
        }
        self.rows.insert(key, RowBytes::encode(&row));
        res
    }

    /// Rebuild every posting from the rows with `schema` (after a schema
    /// change: postings computed with the old schema would be stale).
    pub fn reindex(&mut self, schema: &SchemaDescriptor) {
        self.touch();
        let rows = std::mem::take(&mut self.rows);
        self.models.clear();
        self.removed.clear();
        for (k, r) in rows {
            self.upsert(k, r.decode(), schema);
        }
    }

    /// Remove a row and all of its postings.
    pub fn remove(&mut self, key: &RowKey, schema: &SchemaDescriptor) -> Option<RowState> {
        let prev = self.rows.remove(key)?;
        self.touch();
        let prev = prev.decode();
        if self.rows_only {
            return Some(prev);
        }
        let old = DocEntries::of_parts(schema, &key.model, &prev, false);
        if let Some(m) = self.models.get_mut(&key.model) {
            if let Some(slot) = m.slot(&key.id) {
                m.apply_plain(slot, old.as_ref(), None);
                m.set_text(slot, Vec::new());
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
        text: Option<Vec<(String, TextDoc)>>,
    ) {
        let m = match self.models.get_mut(&key.model) {
            Some(m) => m,
            None => self.models.entry(key.model.clone()).or_default(),
        };
        let slot = m.slot_for(key);
        m.apply_plain(slot, old, new);
        if let Some(text) = text {
            m.set_text(slot, text);
        }
        if live {
            m.live.insert(slot);
        } else {
            m.live.remove(slot);
        }
    }
}

/// The confirmed memtable: the active layer that takes writes and, while a
/// flush job writes it, the frozen layer below it (RFC 0004 section 10.3).
/// A key in both has its full confirmed state in the active layer (a write
/// over a frozen row starts from it), so a read takes the topmost.
#[derive(Clone, Copy)]
pub struct MemStack<'a> {
    pub frozen: Option<&'a MemLayer>,
    pub active: &'a MemLayer,
}

impl<'a> MemStack<'a> {
    pub fn new(frozen: Option<&'a MemLayer>, active: &'a MemLayer) -> Self {
        Self { frozen, active }
    }

    /// The memtable row of `key` (active, else frozen), encoded.
    pub fn get(&self, key: &RowKey) -> Option<&'a RowBytes> {
        self.active
            .get(key)
            .or_else(|| self.frozen.and_then(|f| f.get(key)))
    }

    /// The memtable row of `key`, decoded.
    pub fn row(&self, key: &RowKey) -> Option<RowState> {
        self.get(key).map(RowBytes::decode)
    }

    pub fn contains_key(&self, key: &RowKey) -> bool {
        self.active.contains_key(key) || self.frozen.is_some_and(|f| f.contains_key(key))
    }

    /// Layers bottom to top (frozen, then active).
    pub fn layers(&self) -> impl Iterator<Item = &'a MemLayer> + 'a {
        self.frozen.into_iter().chain(std::iter::once(self.active))
    }

    pub fn len(&self) -> usize {
        self.active.len() + self.frozen.map_or(0, MemLayer::len)
    }

    pub fn is_empty(&self) -> bool {
        self.active.is_empty() && self.frozen.is_none_or(MemLayer::is_empty)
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
    pub(crate) footer_cache: &'a SegmentFooters,
    pub(crate) memtable: MemStack<'a>,
    /// Stacked overlay layers ordered bottom-to-top (last layer has highest precedence).
    pub(crate) overlays: Vec<&'a MemLayer>,
    /// Document ids of the flushed versions of memtable rows, per model:
    /// those versions are superseded by the memtable (RFC 0003 section 9.4).
    /// One set per memtable layer (frozen, then active); disjoint.
    pub(crate) masked: [Option<&'a TailMasks>; 2],
    pub(crate) caches: &'a ReadCaches,
}

impl<'a, O: ObjectStore> ReadView<'a, O> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        schema: &'a SchemaDescriptor,
        objects: &'a O,
        manifest: &'a Manifest,
        footer_cache: &'a SegmentFooters,
        memtable: MemStack<'a>,
        overlays: Vec<&'a MemLayer>,
        masked: [Option<&'a TailMasks>; 2],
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
            if let Some(row) = layer.row(key) {
                return Ok(Some(row));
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

        // 2. Confirmed memtable (O(log N + K) BTree range), frozen layer
        // first.
        for layer in self.memtable.layers() {
            for (k, v) in layer.scan_range(model, start_id, end_id) {
                let v = v.decode();
                match merged.get_mut(k) {
                    Some(existing) => existing.merge_from(&v),
                    None => {
                        merged.insert(k.clone(), v);
                    }
                }
            }
        }

        // 3. Stacked overlays bottom-to-top (each overlay materializes full rows on top of base).
        for layer in &self.overlays {
            for (k, v) in layer.scan_range(model, start_id, end_id) {
                merged.insert(k.clone(), v.decode());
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

    /// [`Self::scan_index`] as an encoded rows frame
    /// ([`crate::value::encode_rows`]), without copying the rows first.
    pub fn scan_index_frame(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<u8>> {
        view_exec::scan_frame(self, &ScanSpec::key(model, index_name, key_value), filter)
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
        self.footer_cache.load(self.objects, seg_id)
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

/// The footers an engine keeps of its segments, keyed by segment id, and
/// the [`crate::BlockTransformer`] its store is written with. Every kept
/// footer reads its blocks through that transformer, and a footer that is
/// not kept is read through it.
#[derive(Debug, Default)]
pub struct SegmentFooters {
    footers: BTreeMap<String, SegmentFooter>,
    transformer: BlockTransformerRef,
}

impl SegmentFooters {
    pub fn new(transformer: BlockTransformerRef) -> Self {
        Self {
            footers: BTreeMap::new(),
            transformer,
        }
    }

    pub fn transformer(&self) -> &BlockTransformerRef {
        &self.transformer
    }

    pub fn get(&self, seg_id: &str) -> Option<&SegmentFooter> {
        self.footers.get(seg_id)
    }

    /// Keep `footer`, linked to `cache` for its decoded blocks.
    pub fn insert(&mut self, seg_id: String, mut footer: SegmentFooter, cache: &Arc<BlockCache>) {
        footer.cache = BlockCacheRef::new(cache.clone(), &seg_id);
        footer.transformer = self.transformer.clone();
        self.footers.insert(seg_id, footer);
    }

    pub fn remove(&mut self, seg_id: &str) -> Option<SegmentFooter> {
        self.footers.remove(seg_id)
    }

    /// Take over the footers `other` keeps, which are of the same store.
    pub fn absorb(&mut self, other: SegmentFooters) {
        self.footers.extend(other.footers);
    }

    pub fn clear(&mut self) {
        self.footers.clear();
    }

    /// The footer of segment `seg_id`, read from the object store.
    pub fn read<O: ObjectStore + ?Sized>(&self, objects: &O, seg_id: &str) -> Result<SegmentFooter> {
        SegmentReader::read_footer_with(objects, seg_id, &self.transformer)
    }

    /// Borrow a kept footer, or read it from the object store.
    pub(crate) fn load<'f, O: ObjectStore + ?Sized>(
        &'f self,
        objects: &O,
        seg_id: &str,
    ) -> Result<Cow<'f, SegmentFooter>> {
        match self.footers.get(seg_id) {
            Some(f) => Ok(Cow::Borrowed(f)),
            None => self.read(objects, seg_id).map(Cow::Owned),
        }
    }
}

/// Flushed state of `key` (every segment version merged, memtable ignored)
/// and the largest document id stored with any of its versions. While the
/// row is live that id is its current document id (RFC 0003 section 5).
pub fn get_flushed_row_with_doc_id<O: ObjectStore>(
    objects: &O,
    manifest: &Manifest,
    footer_cache: &SegmentFooters,
    key: &RowKey,
) -> Result<Option<(RowState, Option<u64>)>> {
    let mut acc: Option<(RowState, Option<u64>)> = None;
    for seg in &manifest.segments {
        if let (Some(min_k), Some(max_k)) = (&seg.min_key, &seg.max_key) {
            if key < min_k || key > max_k {
                continue;
            }
        }
        let footer = footer_cache.load(objects, &seg.id)?;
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
    memtable: MemStack<'_>,
    objects: &O,
    manifest: &Manifest,
    footer_cache: &SegmentFooters,
    key: &RowKey,
) -> Result<Option<RowState>> {
    let mut acc: Option<RowState> = None;
    for seg in ordered_segments(manifest) {
        if let (Some(min_k), Some(max_k)) = (&seg.min_key, &seg.max_key) {
            if key < min_k || key > max_k {
                continue;
            }
        }
        let footer = footer_cache.load(objects, &seg.id)?;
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
    if let Some(mem) = memtable.row(key) {
        match &mut acc {
            None => acc = Some(mem),
            Some(existing) => existing.merge_from(&mem),
        }
    }
    Ok(acc)
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::{FieldEntry, FieldValue};

    fn schema() -> SchemaDescriptor {
        serde_json::from_str(
            r#"{"models":{"M":{"name":"M","fields":[
            {"name":"title","fieldType":"string","fullText":true},
            {"name":"body","fieldType":"string","fullText":true},
            {"name":"team","fieldType":"string","indexed":true}]}}}"#,
        )
        .unwrap()
    }

    fn row(fields: &[(&str, &str)]) -> RowState {
        let mut r = RowState::default();
        for (name, v) in fields {
            r.fields.insert(
                name.to_string(),
                FieldEntry {
                    seq: 1,
                    value: FieldValue::Scalar(Value::String(v.to_string())),
                },
            );
        }
        r
    }

    fn key(id: &str) -> RowKey {
        RowKey::new("M", id)
    }

    /// Every list (as row ids), the statistics and the tokens per row of the
    /// layer's model, independent of slot numbers.
    type Lists = Vec<(String, String, Vec<String>)>;
    type Texts = Vec<(String, String, TextDoc)>;
    fn postings(l: &MemLayer) -> (Lists, BTreeMap<String, FieldStats>, Texts) {
        let Some(m) = l.model("M") else {
            return Default::default();
        };
        let id = |slot: u32| m.key(slot).expect("a slot in a list has a key").id.clone();
        let mut lists = Vec::new();
        for (index, keys) in &m.lists {
            for (k, set) in keys.range(Bound::Unbounded, Bound::Unbounded) {
                let mut ids: Vec<String> = set.to_vec().into_iter().map(id).collect();
                ids.sort();
                assert!(!ids.is_empty(), "{index}/{k} is empty");
                lists.push((index.clone(), k.to_string(), ids));
            }
        }
        let mut texts: Texts = Vec::new();
        for (field, docs) in &m.text {
            for (slot, doc) in docs {
                texts.push((field.clone(), id(*slot), doc.clone()));
            }
        }
        texts.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        (lists, m.field_stats().clone(), texts)
    }

    /// The same rows upserted once into an empty layer.
    fn rebuilt(l: &MemLayer, schema: &SchemaDescriptor) -> MemLayer {
        let mut fresh = MemLayer::new();
        for (k, r) in l.rows() {
            fresh.upsert(k.clone(), r.decode(), schema);
        }
        fresh
    }

    /// Updates, patches of other fields, deletes, deferred removals and
    /// rows coming back leave the postings, statistics and tokens a layer
    /// built from the final rows has: no token of an old text stays, and
    /// shared tokens keep the other rows.
    #[test]
    fn full_text_postings_follow_every_write() {
        let schema = schema();
        let mut l = MemLayer::new();
        let ids = |l: &MemLayer, index: &str, k: &str| -> Vec<String> {
            let m = l.model("M").unwrap();
            let mut v: Vec<String> = m
                .list(index, k)
                .map(|s| s.to_vec().into_iter().map(|slot| m.key(slot).unwrap().id.clone()).collect())
                .unwrap_or_default();
            v.sort();
            v
        };
        let check = |l: &MemLayer, step: &str| {
            assert_eq!(postings(l), postings(&rebuilt(l, &schema)), "after {step}");
        };

        l.upsert(key("a"), row(&[("title", "Fix cache Cache"), ("body", "alpha beta"), ("team", "eng")]), &schema);
        l.upsert(key("b"), row(&[("title", "Cache misses"), ("team", "ops")]), &schema);
        check(&l, "inserts");
        assert_eq!(ids(&l, "__ft:title", "cache"), ["a", "b"]);
        assert_eq!(l.model("M").unwrap().text("title", 0).unwrap().tf("cache"), 2);
        assert_eq!(l.model("M").unwrap().field_stats()["title"], FieldStats { docs: 2, tokens: 5 });

        // A new title: "cache" leaves a, "eviction" comes; the body stays.
        l.upsert(key("a"), row(&[("title", "Fix eviction"), ("body", "alpha beta"), ("team", "eng")]), &schema);
        check(&l, "a text update");
        assert_eq!(ids(&l, "__ft:title", "cache"), ["b"]);
        assert_eq!(ids(&l, "__ft:title", "eviction"), ["a"]);
        assert_eq!(ids(&l, "__ft:body", "beta"), ["a"]);

        // Another field only: the text is kept as it was.
        l.upsert(key("b"), row(&[("title", "Cache misses"), ("team", "eng")]), &schema);
        check(&l, "a patch of another field");

        l.upsert(key("c"), row(&[("title", "misses everywhere"), ("body", "beta")]), &schema);
        assert_eq!(l.remove(&key("c"), &schema).map(|r| r.fields.len()), Some(2));
        check(&l, "a removal");
        assert_eq!(ids(&l, "__ft:title", "everywhere"), Vec::<String>::new());

        l.upsert(key("d"), row(&[("title", "deferred misses")]), &schema);
        l.remove_deferred(&key("d"));
        assert!(l.reclaim_removed(&schema, usize::MAX));
        check(&l, "a deferred removal");
        assert_eq!(ids(&l, "__ft:title", "misses"), ["b"]);
        // Back again after its slot was reused.
        l.upsert(key("d"), row(&[("title", "deferred again")]), &schema);
        check(&l, "a row coming back");

        let mut gone = row(&[("title", "Cache misses")]);
        gone.deleted_at = Some(2);
        l.upsert(key("b"), gone, &schema);
        check(&l, "a tombstone");
        assert_eq!(ids(&l, "__ft:title", "cache"), Vec::<String>::new());
        assert!(l.model("M").unwrap().live().len() == 2);

        l.mutate_or_insert_with(key("a"), &schema, || unreachable!("held"), |r| {
            r.fields.remove("title");
            Ok(())
        })
        .unwrap();
        check(&l, "a mutation removing a field");
        assert_eq!(ids(&l, "__ft:title", "eviction"), Vec::<String>::new());
        assert_eq!(l.model("M").unwrap().field_stats()["title"], FieldStats { docs: 1, tokens: 2 });
    }

    /// Bounds in the wrong order stopped the process.
    #[test]
    fn a_range_scan_that_ends_before_it_starts_is_empty() {
        let mut l = MemLayer::new();
        for id in ["a", "b", "c"] {
            l.upsert(key(id), row(&[]), &schema());
        }
        let scan = |start, end| l.scan_range("M", start, end).into_iter().map(|(k, _)| k.id.as_str()).collect::<Vec<_>>();
        assert_eq!(scan(Some("a"), Some("c")), ["a", "b"]);
        for (start, end) in [(Some("c"), Some("a")), (Some("b"), Some("b")), (None, Some(""))] {
            assert!(scan(start, end).is_empty(), "{start:?} {end:?}");
        }
    }
}
