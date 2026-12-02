//! RFC 0003 Phase 2 invariants of the engine's search index, recomputed from
//! the flushed rows (every segment version merged) with an independent
//! tokenizer, and compared with the segment posting blocks.
//!
//! - inv 2: every live flushed row has exactly one live document id (the
//!   largest id stored with its segment versions, not deleted), `__doc` maps
//!   it back to the row, and no other live id maps to the row.
//! - inv 3: for every posting key, ids ascend along the runs (oldest first)
//!   and a key is in at most one file per run; file metadata matches the
//!   file.
//! - runs (RFC 0003 section 6.3): every run has files, key-disjoint and in
//!   key order; its summary (document ranges, documents, delete entries,
//!   bytes) equals its files'; document ranges ascend per model without
//!   overlap along the runs; tiers never increase from older to newer runs;
//!   `dead` counts exactly the deleted documents whose postings the run
//!   holds.
//! - delete rule: a run's `__del` lists name only ids below its own range
//!   (entries inside it were dropped by the merge that wrote it), and every
//!   document with postings that is not a live row's id is in the delete set
//!   (no needed entry was dropped).
//! - inv 5a: the index minus the delete set equals a recomputation from the
//!   flushed rows for every key and payload, and names the same rows as the
//!   segment posting blocks (re-verified against the current row).
//! - inv 5b: stats equal a recount; `next_doc_id` is above every id in use.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use syncbase_core::index::{
    encode_field_len, index_object_key, IndexBytes, Payload, Posting, DELETE_INDEX, DOC_INDEX,
    SYNC_GROUP_INDEX,
};
use syncbase_core::{
    FieldStats, Manifest, ObjectStore, PostingKey, RowKey, RowState, SchemaDescriptor,
    SegmentReader, Value, FULL_TEXT_INDEX_PREFIX,
};

/// Flushed state of every row: merged versions and the largest stored id.
pub type Flushed = BTreeMap<RowKey, (RowState, Option<u64>)>;

pub fn flushed_rows<O: ObjectStore>(objects: &O, manifest: &Manifest) -> Flushed {
    let mut out: Flushed = BTreeMap::new();
    for seg in &manifest.segments {
        let footer = SegmentReader::read_footer(objects, &seg.id).unwrap();
        for res in SegmentReader::iter_rows_with_doc_ids(objects, seg.id.clone(), footer) {
            let (k, v, id) = res.unwrap();
            match out.get_mut(&k) {
                Some((row, rid)) => {
                    row.merge_from(&v);
                    *rid = (*rid).max(id);
                }
                None => {
                    out.insert(k, (v, id));
                }
            }
        }
    }
    out
}

/// Independent tokenizer: split on non-alphanumeric characters, lowercase.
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

/// Index entries of a live row as `(index, key) -> payload`, without `__doc`.
/// Full-text payload is `(tf, field length)`; other kinds have none.
pub type Entries = BTreeMap<(String, String), Option<(u32, u32)>>;

pub fn entries(schema: &SchemaDescriptor, key: &RowKey, row: &RowState) -> Option<Entries> {
    if row.is_deleted() {
        return None;
    }
    let mut e = Entries::new();
    for (index, k) in schema.extract_index_keys(&key.model, row) {
        if !index.starts_with(FULL_TEXT_INDEX_PREFIX) {
            e.insert((index, k), None);
        }
    }
    if row.sync_groups.is_empty() {
        e.insert((SYNC_GROUP_INDEX.to_string(), String::new()), None);
    }
    for g in &row.sync_groups {
        e.insert((SYNC_GROUP_INDEX.to_string(), g.clone()), None);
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
                        Some((tf, len)),
                    );
                }
            }
        }
    }
    Some(e)
}

/// Stats recount: per model and full-text field, live rows with at least one
/// token and the sum of their lengths.
pub fn recount(
    schema: &SchemaDescriptor,
    flushed: &Flushed,
) -> BTreeMap<String, BTreeMap<String, FieldStats>> {
    let mut out: BTreeMap<String, BTreeMap<String, FieldStats>> = BTreeMap::new();
    for (k, (row, _)) in flushed {
        if row.is_deleted() {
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

/// One index file's lists, read whole, and the position of its run.
pub struct FileLists {
    pub run: usize,
    pub lists: Vec<(PostingKey, Vec<Posting>)>,
}

pub fn read_index<O: ObjectStore>(
    objects: &O,
    manifest: &Manifest,
) -> Result<Vec<FileLists>, String> {
    let mut out = Vec::new();
    for (run, f) in manifest
        .index
        .runs
        .iter()
        .enumerate()
        .flat_map(|(i, r)| r.files.iter().map(move |f| (i, f)))
    {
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
        let first = lists.first().map(|(k, _)| k.clone());
        let last = lists.last().map(|(k, _)| k.clone());
        if first.as_ref() != Some(&f.min_key) || last.as_ref() != Some(&f.max_key) {
            return Err(format!("index file {} key range differs from meta", f.id));
        }
        let mut ranges: BTreeMap<String, [u64; 2]> = BTreeMap::new();
        let docs: u64 = lists
            .iter()
            .filter(|(k, _)| k.index_name == DOC_INDEX)
            .map(|(_, ps)| ps.len() as u64)
            .sum();
        let deletes: u64 = lists
            .iter()
            .filter(|(k, _)| k.index_name == DELETE_INDEX)
            .map(|(_, ps)| ps.len() as u64)
            .sum();
        if (docs, deletes) != (f.docs, f.deletes) {
            return Err(format!(
                "index file {} holds {docs} docs and {deletes} delete entries, meta {} and {}",
                f.id, f.docs, f.deletes
            ));
        }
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
        out.push(FileLists { run, lists });
    }
    Ok(out)
}

/// Check every invariant; `deleted_in_memory` is the engine's delete set.
pub fn check<O: ObjectStore>(
    objects: &O,
    manifest: &Manifest,
    schema: &SchemaDescriptor,
    deleted_in_memory: &BTreeMap<String, syncbase_core::index::DocSet64>,
) -> Result<(), String> {
    let flushed = flushed_rows(objects, manifest);
    let files = read_index(objects, manifest)?;

    // Delete set persisted in `__del` lists equals the engine's.
    let mut deleted: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for f in &files {
        for (k, ps) in &f.lists {
            if k.index_name == DELETE_INDEX {
                deleted
                    .entry(k.model.clone())
                    .or_default()
                    .extend(ps.iter().map(|p| p.doc_id));
            }
        }
    }
    let in_memory: BTreeMap<String, BTreeSet<u64>> = deleted_in_memory
        .iter()
        .map(|(m, s)| (m.clone(), s.iter().collect::<BTreeSet<u64>>()))
        .filter(|(_, s)| !s.is_empty())
        .collect();
    if deleted != in_memory {
        return Err(format!(
            "delete set in memory {in_memory:?} != __del lists {deleted:?}"
        ));
    }
    let is_deleted = |m: &str, id: u64| deleted.get(m).is_some_and(|s| s.contains(&id));

    // Run structure.
    let runs = &manifest.index.runs;
    let mut seen_ids = BTreeSet::new();
    let mut last_hi: BTreeMap<&str, u64> = BTreeMap::new();
    for (i, r) in runs.iter().enumerate() {
        if !seen_ids.insert(&r.id) || r.files.is_empty() {
            return Err(format!("run {} duplicated or without files", r.id));
        }
        for w in r.files.windows(2) {
            if w[0].max_key >= w[1].min_key {
                return Err(format!("files of run {} not key-disjoint in key order", r.id));
            }
        }
        let mut ranges: BTreeMap<String, [u64; 2]> = BTreeMap::new();
        for f in &r.files {
            for (m, x) in &f.doc_ranges {
                let e = ranges.entry(m.clone()).or_insert(*x);
                e[0] = e[0].min(x[0]);
                e[1] = e[1].max(x[1]);
            }
        }
        let docs: u64 = r.files.iter().map(|f| f.docs).sum();
        let deletes: u64 = r.files.iter().map(|f| f.deletes).sum();
        let bytes: u64 = r.files.iter().map(|f| f.byte_size).sum();
        if (&ranges, docs, deletes, bytes) != (&r.doc_ranges, r.docs, r.deletes, r.byte_size) {
            return Err(format!("summary of run {} differs from its files: {r:?}", r.id));
        }
        if i > 0 && runs[i - 1].tier < r.tier {
            return Err(format!("tiers increase from run {} to run {}", runs[i - 1].id, r.id));
        }
        for (m, x) in &r.doc_ranges {
            if last_hi.get(m.as_str()).is_some_and(|hi| x[0] <= *hi) {
                return Err(format!("ids of {m} in run {} not above older runs", r.id));
            }
            last_hi.insert(m, x[1]);
        }
    }
    // Delete rule, part 1: a run never keeps entries for its own ids.
    for f in &files {
        for (k, ps) in f.lists.iter().filter(|(k, _)| k.index_name == DELETE_INDEX) {
            if let Some(x) = runs[f.run].doc_ranges.get(&k.model) {
                if let Some(p) = ps.iter().find(|p| p.doc_id >= x[0]) {
                    return Err(format!(
                        "run {} keeps __del entry {} inside its own range {x:?}",
                        runs[f.run].id, p.doc_id
                    ));
                }
            }
        }
    }
    // inv 3: per key, ids ascend along the runs, one file per run.
    let mut per_key: BTreeMap<&PostingKey, Vec<(usize, u64, u64)>> = BTreeMap::new();
    for f in &files {
        for (k, ps) in &f.lists {
            if k.index_name == DELETE_INDEX || ps.is_empty() {
                continue;
            }
            per_key
                .entry(k)
                .or_default()
                .push((f.run, ps[0].doc_id, ps[ps.len() - 1].doc_id));
        }
    }
    for (k, spans) in &per_key {
        for w in spans.windows(2) {
            if w[0].2 >= w[1].1 || w[0].0 >= w[1].0 {
                return Err(format!(
                    "ids of {k:?} not ascending along the runs (run, first, last): {spans:?}"
                ));
            }
        }
    }
    // `dead` counts the deleted documents with postings in the run.
    let mut posted: BTreeMap<(String, u64), usize> = BTreeMap::new();
    for f in &files {
        for (k, ps) in f.lists.iter().filter(|(k, _)| k.index_name != DELETE_INDEX) {
            for p in ps {
                if let Some(other) = posted.insert((k.model.clone(), p.doc_id), f.run) {
                    if other != f.run {
                        return Err(format!("document {} of {} in two runs", p.doc_id, k.model));
                    }
                }
            }
        }
    }
    for (i, r) in runs.iter().enumerate() {
        let dead = posted
            .iter()
            .filter(|((m, id), run)| **run == i && is_deleted(m, *id))
            .count() as u64;
        if dead != r.dead {
            return Err(format!("run {} counts {} dead, its files hold {dead}", r.id, r.dead));
        }
    }

    // Live postings of the index, by key: docId -> payload.
    let mut live: BTreeMap<PostingKey, BTreeMap<u64, Payload>> = BTreeMap::new();
    let mut max_id: BTreeMap<String, u64> = BTreeMap::new();
    for f in &files {
        for (k, ps) in &f.lists {
            for p in ps {
                let m = max_id.entry(k.model.clone()).or_insert(0);
                *m = (*m).max(p.doc_id);
                if k.index_name == DELETE_INDEX || is_deleted(&k.model, p.doc_id) {
                    continue;
                }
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

    // inv 2 and the expected index (inv 5a).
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
        doc_of.insert((key.model.clone(), id), key.clone());
        expected
            .entry(PostingKey::index(key.model.as_str(), DOC_INDEX, ""))
            .or_default()
            .insert(id, Payload::Row(key.id.clone()));
        for ((index, k), payload) in e {
            let p = match payload {
                None => Payload::None,
                Some((tf, len)) => Payload::FullText {
                    tf,
                    len_code: encode_field_len(len),
                },
            };
            expected
                .entry(PostingKey::index(key.model.as_str(), index, k))
                .or_default()
                .insert(id, p);
        }
    }
    // Delete rule, part 2: no needed entry was dropped.
    for (m, id) in posted.keys() {
        if !is_deleted(m, *id) && !doc_of.contains_key(&(m.clone(), *id)) {
            return Err(format!(
                "document {id} of {m} has postings, is no live row's id and is not deleted"
            ));
        }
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

    // inv 5a against segment postings (re-verified against the current row).
    let mut from_segments: BTreeMap<PostingKey, BTreeSet<RowKey>> = BTreeMap::new();
    for seg in &manifest.segments {
        let footer = SegmentReader::read_footer(objects, &seg.id).unwrap();
        for pb in &footer.posting_blocks {
            for (pk, keys) in SegmentReader::read_posting_block(objects, &seg.id, pb).unwrap() {
                if pk.model == "__sync_group" {
                    continue;
                }
                for rk in keys {
                    let Some((row, _)) = flushed.get(&rk) else {
                        continue;
                    };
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
    if from_index != from_segments {
        let keys: BTreeSet<&PostingKey> = from_index.keys().chain(from_segments.keys()).collect();
        for k in keys {
            if from_index.get(k) != from_segments.get(k) {
                return Err(format!(
                    "index and segment postings differ for {k:?}: index {:?}, segments {:?}",
                    from_index.get(k),
                    from_segments.get(k)
                ));
            }
        }
    }

    // inv 5b.
    let stats = recount(schema, &flushed);
    if manifest.index.stats != stats {
        return Err(format!(
            "stats {:?} != recount {:?}",
            manifest.index.stats, stats
        ));
    }
    for (m, max) in &max_id {
        let next = manifest.index.next_doc_id.get(m).copied().unwrap_or(0);
        if next <= *max {
            return Err(format!(
                "next_doc_id[{m}] = {next} not above id {max} in use"
            ));
        }
    }
    Ok(())
}

/// Document id of every live flushed row whose recomputed entries are equal
/// in `before` and `after`: these rows must keep their id.
pub fn unchanged_docs(
    schema: &SchemaDescriptor,
    before: &Flushed,
    after: &Flushed,
) -> Vec<(RowKey, u64, Option<u64>)> {
    let mut out = Vec::new();
    for (k, (row, id)) in before {
        let (Some(id), Some(e)) = (id, entries(schema, k, row)) else {
            continue;
        };
        if let Some((arow, aid)) = after.get(k) {
            if entries(schema, k, arow).as_ref() == Some(&e) {
                out.push((k.clone(), *id, *aid));
            }
        }
    }
    out
}

/// Whether any row's recomputed entries differ between `before` and `after`
/// (a row appearing live, disappearing, or changing).
pub fn any_entries_changed(schema: &SchemaDescriptor, before: &Flushed, after: &Flushed) -> bool {
    let keys: BTreeSet<&RowKey> = before.keys().chain(after.keys()).collect();
    keys.into_iter().any(|k| {
        let b = before.get(k).and_then(|(r, _)| entries(schema, k, r));
        let a = after.get(k).and_then(|(r, _)| entries(schema, k, r));
        a != b
    })
}
