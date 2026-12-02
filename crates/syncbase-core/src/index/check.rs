//! Invariant checker of a store's search index (RFC 0003 section 12),
//! recomputed from the flushed rows with an independent tokenizer. A
//! diagnostics entry point: it reads every named object whole, so it is for
//! tests and offline checks, never for a request path.
//!
//! Always checked:
//! - every object the manifest names exists and matches its metadata (size,
//!   key range, id ranges, `__doc` and `__del` entry counts);
//! - the run structure of RFC 0003 section 6.3 ([`check_runs`]): files of a
//!   run are key-disjoint and in key order, run summaries equal their files,
//!   id ranges ascend per model without overlap along the runs, tiers never
//!   increase from older to newer runs; `dead` counts exactly the deleted
//!   documents whose postings each run holds;
//! - for every posting key, ids ascend along the runs and a key is in at
//!   most one file per run (invariant 3); no document has postings in two
//!   runs;
//! - the delete rule: a run's `__del` lists name only ids below its own
//!   range (the merge that wrote it dropped the others), and every document
//!   with postings that is not some live row's id is in the delete set (no
//!   needed entry was dropped);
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
use super::file::{index_object_key, IndexBytes, IndexFileMeta};
use super::runs::IndexRun;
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
    pub index_runs: u64,
    pub index_files: u64,
    pub rows: u64,
    pub live_docs: u64,
    pub deleted_ids: u64,
    pub postings: u64,
    pub exact: bool,
}

type Flushed = BTreeMap<RowKey, (RowState, Option<u64>)>;
/// An index file's position in the run list and its decoded lists.
type DecodedFile = (usize, Vec<(PostingKey, Vec<Posting>)>);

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

/// Check the index of `manifest` (as [`super::server::executor_manifest`]
/// builds it: segment ids and index file ids are object keys in `objects`,
/// runs oldest first, each with its files). See the module docs.
pub fn check_index<O: ObjectStore + ?Sized>(
    objects: &O,
    manifest: &Manifest,
    schema: &SchemaDescriptor,
    exact: bool,
) -> Result<CheckReport, String> {
    let mut report = CheckReport {
        segments: manifest.segments.len() as u64,
        index_runs: manifest.index.runs.len() as u64,
        index_files: manifest.index.files().count() as u64,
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

    // Index files, read whole, run by run.
    let mut files: Vec<DecodedFile> = Vec::new();
    for (run_pos, run) in manifest.index.runs.iter().enumerate() {
        for f in &run.files {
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
            check_file_meta(f, &lists)?;
            files.push((run_pos, lists));
        }
    }
    check_runs(&manifest.index.runs)?;

    // Invariant 3: per key, ids ascend along the runs (oldest first), and a
    // key is in at most one file per run.
    let mut per_key: BTreeMap<&PostingKey, Vec<(usize, u64, u64)>> = BTreeMap::new();
    for (run, lists) in &files {
        for (k, ps) in lists {
            if k.index_name == DELETE_INDEX || ps.is_empty() {
                continue;
            }
            per_key
                .entry(k)
                .or_default()
                .push((*run, ps[0].doc_id, ps[ps.len() - 1].doc_id));
        }
    }
    for (k, spans) in &per_key {
        for w in spans.windows(2) {
            if w[0].2 >= w[1].1 || w[0].0 >= w[1].0 {
                return Err(format!(
                    "ids of {k:?} not ascending from older to newer runs (run, first, last): {spans:?}"
                ));
            }
        }
    }

    // Delete set and live postings.
    let mut deleted: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for (run, lists) in &files {
        for (k, ps) in lists {
            if k.index_name == DELETE_INDEX {
                // The delete rule: a run's `__del` lists name only ids of
                // older runs. Entries inside (or above) its own range were in
                // an input range of the merge that wrote it, which drops them.
                let r = &manifest.index.runs[*run];
                if let Some(range) = r.doc_ranges.get(&k.model) {
                    if let Some(p) = ps.iter().find(|p| p.doc_id >= range[0]) {
                        return Err(format!(
                            "run {} keeps __del entry {} of {} inside its own range {range:?}",
                            r.id, p.doc_id, k.model
                        ));
                    }
                }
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
    // Every (model, id) with postings, and the run holding them.
    let mut posted: BTreeMap<(String, u64), usize> = BTreeMap::new();
    for (run, lists) in &files {
        for (k, ps) in lists {
            for p in ps {
                let m = max_id.entry(k.model.clone()).or_insert(0);
                *m = (*m).max(p.doc_id);
                if k.index_name == DELETE_INDEX {
                    continue;
                }
                if let Some(other) = posted.insert((k.model.clone(), p.doc_id), *run) {
                    if other != *run {
                        return Err(format!(
                            "document {} of {} has postings in two runs ({} and {})",
                            p.doc_id,
                            k.model,
                            manifest.index.runs[other].id,
                            manifest.index.runs[*run].id
                        ));
                    }
                }
                if is_deleted(&k.model, p.doc_id) {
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
    // `dead` counts exactly the deleted documents whose postings the run holds.
    let mut dead = vec![0u64; manifest.index.runs.len()];
    for ((m, id), run) in &posted {
        if is_deleted(m, *id) {
            dead[*run] += 1;
        }
    }
    for (r, n) in manifest.index.runs.iter().zip(&dead) {
        if r.dead != *n {
            return Err(format!(
                "run {} counts {} superseded documents, its files hold {n}",
                r.id, r.dead
            ));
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
    // The delete rule never drops a needed entry: every document with
    // postings that is not some live row's id is in the delete set.
    for (m, id) in posted.keys() {
        if !is_deleted(m, *id) && !doc_of.contains_key(&(m.clone(), *id)) {
            return Err(format!(
                "document {id} of {m} has postings, names no live row and is not in the delete set"
            ));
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

/// A file's metadata against its decoded lists: key range, document ranges
/// (`__del` excluded), `__doc` and `__del` entry counts.
pub fn check_file_meta(
    f: &IndexFileMeta,
    lists: &[(PostingKey, Vec<Posting>)],
) -> Result<(), String> {
    if lists.first().map(|(k, _)| k) != Some(&f.min_key)
        || lists.last().map(|(k, _)| k) != Some(&f.max_key)
    {
        return Err(format!("index file {} key range differs from meta", f.id));
    }
    let mut ranges: BTreeMap<String, [u64; 2]> = BTreeMap::new();
    let (mut docs, mut deletes) = (0u64, 0u64);
    for (k, ps) in lists {
        if k.index_name == DELETE_INDEX {
            deletes += ps.len() as u64;
            continue;
        }
        if k.index_name == DOC_INDEX {
            docs += ps.len() as u64;
        }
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
    if (docs, deletes) != (f.docs, f.deletes) {
        return Err(format!(
            "index file {} holds {docs} documents and {deletes} delete entries, meta says {} and {}",
            f.id, f.docs, f.deletes
        ));
    }
    Ok(())
}

/// The run structure of RFC 0003 section 6.3: every run has files, its
/// files are key-disjoint and in key order, its summary equals its files',
/// run ids are unique, document ranges ascend per model without overlap
/// along the runs (runs do not share ids, older runs hold smaller ids), and
/// tiers never increase from older to newer runs.
pub fn check_runs(runs: &[IndexRun]) -> Result<(), String> {
    let mut ids = BTreeSet::new();
    let mut last: BTreeMap<&str, (u64, &str)> = BTreeMap::new();
    for (i, r) in runs.iter().enumerate() {
        if !ids.insert(&r.id) {
            return Err(format!("run id {} listed twice", r.id));
        }
        let Some(rebuilt) = IndexRun::new(r.tier, r.files.clone()) else {
            return Err(format!("run {} has no files", r.id));
        };
        if rebuilt.files != r.files {
            return Err(format!("files of run {} not in key order", r.id));
        }
        for w in r.files.windows(2) {
            if w[0].max_key >= w[1].min_key {
                return Err(format!(
                    "files {} and {} of run {} overlap in keys",
                    w[0].id, w[1].id, r.id
                ));
            }
        }
        if (&rebuilt.doc_ranges, rebuilt.docs, rebuilt.deletes, rebuilt.byte_size)
            != (&r.doc_ranges, r.docs, r.deletes, r.byte_size)
        {
            return Err(format!("summary of run {} differs from its files", r.id));
        }
        if r.dead > r.docs {
            return Err(format!("run {} has more dead than documents", r.id));
        }
        if i > 0 && runs[i - 1].tier < r.tier {
            return Err(format!(
                "tier {} of run {} above tier {} of the older run {}",
                r.tier,
                r.id,
                runs[i - 1].tier,
                runs[i - 1].id
            ));
        }
        for (m, range) in &r.doc_ranges {
            if let Some((hi, older)) = last.get(m.as_str()) {
                if range[0] <= *hi {
                    return Err(format!(
                        "ids of {m} in run {} ({range:?}) not above those of the older run {older} (up to {hi})",
                        r.id
                    ));
                }
            }
            last.insert(m, (range[1], &r.id));
        }
    }
    Ok(())
}
