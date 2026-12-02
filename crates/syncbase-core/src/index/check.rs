//! Invariant checker of a store's search index (RFC 0003 section 12),
//! recomputed from the flushed rows with an independent tokenizer. A
//! diagnostics entry point: it reads every named object whole, so it is for
//! tests and offline checks, never for a request path.
//!
//! Always checked:
//! - every object the manifest names exists and matches its metadata (size,
//!   key range, id ranges);
//! - for every posting key, ids ascend from deeper to shallower files, and
//!   `l0` files ascend in id range per model (invariant 3);
//! - every live flushed row has a document id, no id is live for two rows,
//!   and `nextDocId` is above every id stored with a row or in a file.
//!
//! With `exact` (the index was built for the rows' schema, see
//! [`super::schema_fingerprint`]) also:
//! - the index minus the delete set equals a recomputation from the flushed
//!   rows for every posting key and payload, `__doc` included (invariants 2
//!   and 5a), and holds every row the segment posting blocks name;
//! - `stats` equals a recount (5b).

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use super::codec::encode_field_len;
use super::file::{index_object_key, IndexBytes};
use super::frame::{Payload, Posting, DELETE_INDEX, DOC_INDEX, SYNC_GROUP_INDEX};
use super::server::SYSTEM_MODEL_PREFIX;
use crate::manifest::{FieldStats, Manifest};
use crate::schema::{SchemaDescriptor, FULL_TEXT_INDEX_PREFIX};
use crate::segment::{PostingKey, SegmentReader};
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState, Value};

/// What a passing check saw.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckReport {
    pub segments: u64,
    pub index_files: u64,
    pub rows: u64,
    pub live_docs: u64,
    pub deleted_ids: u64,
    pub postings: u64,
    pub exact: bool,
}

type Flushed = BTreeMap<RowKey, (RowState, Option<u64>)>;
/// An index file's level and its decoded lists.
type DecodedFile = (u8, Vec<(PostingKey, Vec<Posting>)>);

fn tokens(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for c in text.chars() {
        if c.is_alphanumeric() {
            cur.push(c);
        } else if !cur.is_empty() {
            out.push(cur.to_lowercase());
            cur.clear();
        }
    }
    if !cur.is_empty() {
        out.push(cur.to_lowercase());
    }
    out
}

type Entries = BTreeMap<(String, String), Payload>;

fn entries(schema: &SchemaDescriptor, key: &RowKey, row: &RowState) -> Option<Entries> {
    if row.is_deleted() || key.model.starts_with(SYSTEM_MODEL_PREFIX) {
        return None;
    }
    let mut e = Entries::new();
    for (index, k) in schema.extract_index_keys(&key.model, row) {
        if !index.starts_with(FULL_TEXT_INDEX_PREFIX) {
            e.insert((index, k), Payload::None);
        }
    }
    if row.sync_groups.is_empty() {
        e.insert((SYNC_GROUP_INDEX.to_string(), String::new()), Payload::None);
    }
    for g in &row.sync_groups {
        e.insert((SYNC_GROUP_INDEX.to_string(), g.clone()), Payload::None);
    }
    if let Some(m) = schema.get_model(&key.model) {
        for f in m.fields.iter().filter(|f| f.full_text) {
            if let Some(Value::String(s)) = row.scalar_field(&f.name) {
                let toks = tokens(s);
                let len = toks.len() as u32;
                for t in &toks {
                    let tf = toks.iter().filter(|x| *x == t).count() as u32;
                    e.insert(
                        (format!("{FULL_TEXT_INDEX_PREFIX}{}", f.name), t.clone()),
                        Payload::FullText {
                            tf,
                            len_code: encode_field_len(len),
                        },
                    );
                }
            }
        }
    }
    Some(e)
}

fn recount(
    schema: &SchemaDescriptor,
    flushed: &Flushed,
) -> BTreeMap<String, BTreeMap<String, FieldStats>> {
    let mut out: BTreeMap<String, BTreeMap<String, FieldStats>> = BTreeMap::new();
    for (k, (row, _)) in flushed {
        if row.is_deleted() || k.model.starts_with(SYSTEM_MODEL_PREFIX) {
            continue;
        }
        let Some(m) = schema.get_model(&k.model) else {
            continue;
        };
        for f in m.fields.iter().filter(|f| f.full_text) {
            if let Some(Value::String(s)) = row.scalar_field(&f.name) {
                let n = tokens(s).len() as u64;
                if n > 0 {
                    let st = out
                        .entry(k.model.clone())
                        .or_default()
                        .entry(f.name.clone())
                        .or_default();
                    st.docs += 1;
                    st.tokens += n;
                }
            }
        }
    }
    out
}

/// Check the index of `manifest` (as [`super::executor_manifest`] builds
/// it: segment ids and index file ids are object keys in `objects`, index
/// files deepest level first, then `l0`). See the module docs.
pub fn check_index<O: ObjectStore + ?Sized>(
    objects: &O,
    manifest: &Manifest,
    schema: &SchemaDescriptor,
    exact: bool,
) -> Result<CheckReport, String> {
    let mut report = CheckReport {
        segments: manifest.segments.len() as u64,
        index_files: manifest.index.files.len() as u64,
        exact,
        ..CheckReport::default()
    };

    // Flushed rows: every segment version merged, largest stored id.
    let mut flushed: Flushed = BTreeMap::new();
    for seg in &manifest.segments {
        let len = objects
            .len(&seg.id)
            .map_err(|e| format!("segment {} missing: {e}", seg.id))?;
        if len != seg.byte_size {
            return Err(format!(
                "segment {} size {len} != meta {}",
                seg.id, seg.byte_size
            ));
        }
        let footer = SegmentReader::read_footer(objects, &seg.id)
            .map_err(|e| format!("segment {} footer: {e}", seg.id))?;
        for res in SegmentReader::iter_rows_with_doc_ids(objects, seg.id.clone(), footer) {
            let (k, v, id) = res.map_err(|e| format!("segment {}: {e}", seg.id))?;
            match flushed.get_mut(&k) {
                Some((row, rid)) => {
                    row.merge_from(&v);
                    *rid = (*rid).max(id);
                }
                None => {
                    flushed.insert(k, (v, id));
                }
            }
        }
    }
    report.rows = flushed.len() as u64;

    // Index files, read whole.
    let mut files: Vec<DecodedFile> = Vec::new();
    for f in &manifest.index.files {
        let bytes = objects
            .get(&index_object_key(&f.id))
            .map_err(|e| format!("index file {} missing: {e}", f.id))?;
        if bytes.len() as u64 != f.byte_size {
            return Err(format!(
                "index file {} size {} != meta {}",
                f.id,
                bytes.len(),
                f.byte_size
            ));
        }
        let lists = IndexBytes::open(&bytes)
            .and_then(|b| b.read_all())
            .map_err(|e| format!("index file {} corrupt: {e}", f.id))?;
        if lists.first().map(|(k, _)| k) != Some(&f.min_key)
            || lists.last().map(|(k, _)| k) != Some(&f.max_key)
        {
            return Err(format!("index file {} key range differs from meta", f.id));
        }
        let mut ranges: BTreeMap<String, [u64; 2]> = BTreeMap::new();
        for (k, ps) in lists.iter().filter(|(k, _)| k.index_name != DELETE_INDEX) {
            for p in ps {
                let r = ranges
                    .entry(k.model.clone())
                    .or_insert([p.doc_id, p.doc_id]);
                r[0] = r[0].min(p.doc_id);
                r[1] = r[1].max(p.doc_id);
            }
        }
        if ranges != f.doc_ranges {
            return Err(format!(
                "index file {} doc ranges {:?} != meta {:?}",
                f.id, ranges, f.doc_ranges
            ));
        }
        files.push((f.level, lists));
    }

    // Invariant 3.
    for w in manifest.index.files.windows(2) {
        if w[0].level < w[1].level {
            return Err(format!(
                "index files not ordered deepest first: {} before {}",
                w[0].id, w[1].id
            ));
        }
    }
    let mut by_level: BTreeMap<u8, Vec<&crate::index::IndexFileMeta>> = BTreeMap::new();
    for f in &manifest.index.files {
        by_level.entry(f.level).or_default().push(f);
    }
    for (level, fs) in &by_level {
        if *level == 0 {
            for (i, a) in fs.iter().enumerate() {
                for b in &fs[i + 1..] {
                    for (m, ra) in &a.doc_ranges {
                        if let Some(rb) = b.doc_ranges.get(m) {
                            if ra[1] >= rb[0] {
                                return Err(format!(
                                    "L0 files {} and {} not ordered by {m} id range",
                                    a.id, b.id
                                ));
                            }
                        }
                    }
                }
            }
        } else {
            let mut sorted = fs.clone();
            sorted.sort_by(|a, b| a.min_key.cmp(&b.min_key));
            for w in sorted.windows(2) {
                if w[0].max_key >= w[1].min_key {
                    return Err(format!(
                        "L{level} files {} and {} overlap in key range",
                        w[0].id, w[1].id
                    ));
                }
            }
        }
    }
    let mut per_key: BTreeMap<&PostingKey, Vec<(u8, u64, u64)>> = BTreeMap::new();
    for (level, lists) in &files {
        for (k, ps) in lists {
            if k.index_name == DELETE_INDEX || ps.is_empty() {
                continue;
            }
            per_key
                .entry(k)
                .or_default()
                .push((*level, ps[0].doc_id, ps[ps.len() - 1].doc_id));
        }
    }
    for (k, spans) in &per_key {
        for w in spans.windows(2) {
            if w[0].2 >= w[1].1 || w[0].0 < w[1].0 {
                return Err(format!(
                    "ids of {k:?} not ascending from deeper to shallower files: {spans:?}"
                ));
            }
        }
    }

    // Delete set and live postings.
    let mut deleted: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for (_, lists) in &files {
        for (k, ps) in lists {
            if k.index_name == DELETE_INDEX {
                deleted
                    .entry(k.model.clone())
                    .or_default()
                    .extend(ps.iter().map(|p| p.doc_id));
            }
        }
    }
    report.deleted_ids = deleted.values().map(|s| s.len() as u64).sum();
    let is_deleted = |m: &str, id: u64| deleted.get(m).is_some_and(|s| s.contains(&id));
    let mut max_id: BTreeMap<String, u64> = BTreeMap::new();
    let mut live: BTreeMap<PostingKey, BTreeMap<u64, Payload>> = BTreeMap::new();
    for (_, lists) in &files {
        for (k, ps) in lists {
            for p in ps {
                let m = max_id.entry(k.model.clone()).or_insert(0);
                *m = (*m).max(p.doc_id);
                if k.index_name == DELETE_INDEX || is_deleted(&k.model, p.doc_id) {
                    continue;
                }
                report.postings += 1;
                if live
                    .entry(k.clone())
                    .or_default()
                    .insert(p.doc_id, p.payload.clone())
                    .is_some()
                {
                    return Err(format!("doc {} listed twice under {k:?}", p.doc_id));
                }
            }
        }
    }

    // Rows: ids present, unique, not deleted.
    let mut expected: BTreeMap<PostingKey, BTreeMap<u64, Payload>> = BTreeMap::new();
    let mut doc_of: BTreeMap<(String, u64), RowKey> = BTreeMap::new();
    for (key, (row, id)) in &flushed {
        if let Some(id) = id {
            let m = max_id.entry(key.model.clone()).or_insert(0);
            *m = (*m).max(*id);
        }
        let Some(e) = entries(schema, key, row) else {
            continue;
        };
        let Some(id) = *id else {
            return Err(format!("live flushed row {key:?} has no document id"));
        };
        if is_deleted(&key.model, id) {
            return Err(format!("live row {key:?} has deleted document id {id}"));
        }
        if let Some(other) = doc_of.insert((key.model.clone(), id), key.clone()) {
            return Err(format!(
                "document id {id} is live for two rows: {other:?} and {key:?}"
            ));
        }
        report.live_docs += 1;
        expected
            .entry(PostingKey::index(key.model.as_str(), DOC_INDEX, ""))
            .or_default()
            .insert(id, Payload::Row(key.id.clone()));
        for ((index, k), p) in e {
            expected
                .entry(PostingKey::index(key.model.as_str(), index, k))
                .or_default()
                .insert(id, p);
        }
    }
    for (m, max) in &max_id {
        let next = manifest.index.next_doc_id.get(m).copied().unwrap_or(0);
        if next <= *max {
            return Err(format!("nextDocId[{m}] = {next} not above id {max} in use"));
        }
    }
    if !exact {
        return Ok(report);
    }

    if live != expected {
        let keys: BTreeSet<&PostingKey> = live.keys().chain(expected.keys()).collect();
        for k in keys {
            if live.get(k) != expected.get(k) {
                return Err(format!(
                    "index minus deletes != recomputation for {k:?}: index {:?}, expected {:?}",
                    live.get(k),
                    expected.get(k)
                ));
            }
        }
    }

    // Against segment posting blocks, re-verified against the current row;
    // only when every segment was built at the manifest's schema version
    // (older segments keep the postings of their schema until migrated).
    if manifest
        .segments
        .iter()
        .any(|s| s.schema_version != manifest.schema_version)
    {
        return finish_stats(manifest, schema, &flushed, report);
    }
    let mut from_segments: BTreeMap<PostingKey, BTreeSet<RowKey>> = BTreeMap::new();
    for seg in &manifest.segments {
        let footer = SegmentReader::read_footer(objects, &seg.id).map_err(|e| e.to_string())?;
        for pb in &footer.posting_blocks {
            let block = SegmentReader::read_posting_block(objects, &seg.id, pb)
                .map_err(|e| e.to_string())?;
            for (pk, keys) in block {
                if pk.model == "__sync_group" {
                    continue;
                }
                for rk in keys {
                    let Some((row, _)) = flushed.get(&rk) else {
                        continue;
                    };
                    if rk.model.starts_with(SYSTEM_MODEL_PREFIX) {
                        continue;
                    }
                    let still = !row.is_deleted()
                        && schema
                            .extract_index_keys(&rk.model, row)
                            .iter()
                            .any(|(i, k)| *i == pk.index_name && *k == pk.key_value);
                    if still {
                        from_segments.entry(pk.clone()).or_default().insert(rk);
                    }
                }
            }
        }
    }
    let mut from_index: BTreeMap<PostingKey, BTreeSet<RowKey>> = BTreeMap::new();
    for (k, docs) in &live {
        if [DOC_INDEX, SYNC_GROUP_INDEX].contains(&k.index_name.as_str()) {
            continue;
        }
        for id in docs.keys() {
            let rk = doc_of
                .get(&(k.model.clone(), *id))
                .ok_or_else(|| format!("live doc {id} of {k:?} names no live row"))?;
            from_index.entry(k.clone()).or_default().insert(rk.clone());
        }
    }
    // One way only: a segment written before an index definition was added
    // (same schema version, so no migration) has no list for it, while the
    // index got one from the reindex. The recomputation above already pins
    // the index exactly; this cross-checks it against the segment builder.
    let empty = BTreeSet::new();
    for (k, rows) in &from_segments {
        let indexed = from_index.get(k).unwrap_or(&empty);
        if !rows.is_subset(indexed) {
            return Err(format!(
                "segment postings missing from the index for {k:?}: index {indexed:?}, segments {rows:?}"
            ));
        }
    }

    finish_stats(manifest, schema, &flushed, report)
}

fn finish_stats(
    manifest: &Manifest,
    schema: &SchemaDescriptor,
    flushed: &Flushed,
    report: CheckReport,
) -> Result<CheckReport, String> {
    let stats = recount(schema, flushed);
    if manifest.index.stats != stats {
        return Err(format!(
            "stats {:?} != recount {:?}",
            manifest.index.stats, stats
        ));
    }
    Ok(report)
}
