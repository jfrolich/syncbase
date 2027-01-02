//! Steps in the life of a whole store, for `../store.ts`: the files are objects of the host, and
//! the runner holds the manifest as JSON text. Mirrored by `blood/trial/history.blood`.

use std::collections::{btree_map::Entry, BTreeMap};

use serde::Serialize;
use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::index::check::check_index_with;
use syncbase_core::index::maintain::{load_delete_sets, publish_index_file, recount_stats, DocChanges, ListPace};
use syncbase_core::index::server::*;
use syncbase_core::index::{index_object_key, pick_run_job, DeleteSets, IndexFileMeta, IndexMergeJob, IndexMergeSpec, IndexBytes, IndexFileBuilder, MergeStep};
use syncbase_core::manifest::{IndexManifest, SegmentMeta};
use syncbase_core::mutation::BuiltInCrdtMerger;
use syncbase_core::{
    compact_segment_rows, compact_segments_with_migrations, BlockTransformerRef, Error, FieldSchema, FieldType,
    FooterCache, FooterLoc, IndexSchema, KeyRange, LoadStrategy, MemoryObjectStore, ModelSchema, ObjectStore, Result, RowKey, RowMergeFile, RowMergeJob, RowMergeSpec,
    RowMergeStep, RowState, SchemaDescriptor, SchemaIR, SegmentBuilder, SegmentReader,
};

use crate::index::{put_doc, put_key, put_postings, transformer};
use crate::store::{json, JsObjects as S};

pub fn texts(r: &mut BinReader<'_>) -> Result<Vec<String>> {
    (0..r.read_u32()?).map(|_| r.read_str()).collect()
}

pub fn opt<T>(r: &mut BinReader<'_>, f: impl FnOnce(&mut BinReader<'_>) -> Result<T>) -> Result<Option<T>> {
    if r.read_bool()? { f(r).map(Some) } else { Ok(None) }
}

fn put_json<T: Serialize>(w: &mut BinWriter, x: &T) {
    w.write_bytes(&serde_json::to_vec(x).unwrap());
}

/// A field with a codec is a CRDT field. The model `p` is loaded in parts.
pub fn read_schema(r: &mut BinReader<'_>) -> Result<SchemaDescriptor> {
    let mut s = SchemaDescriptor::new();
    for _ in 0..r.read_u32()? {
        let name = r.read_str()?;
        let field = |r: &mut BinReader<'_>| {
            let mut f = FieldSchema {
                name: r.read_str()?,
                field_type: FieldType::String,
                indexed: r.read_bool()?,
                full_text: r.read_bool()?,
                lazy: false,
                crdt_codec: opt(r, |r| r.read_str())?,
            };
            if f.crdt_codec.is_some() {
                f.field_type = FieldType::Crdt;
            }
            Ok(f)
        };
        let fields = (0..r.read_u32()?).map(|_| field(r)).collect::<Result<_>>()?;
        let indexes = (0..r.read_u32()?).map(|_| Ok(IndexSchema { name: r.read_str()?, fields: texts(r)? })).collect::<Result<_>>()?;
        s.add_model(ModelSchema { load_strategy: if name == "p" { LoadStrategy::Partial } else { LoadStrategy::Instant }, name, fields, indexes, allowed_sync_group_prefixes: vec![] });
    }
    Ok(s)
}

struct Store {
    t: BlockTransformerRef,
    schema: SchemaDescriptor,
    version: u32,
    segments: Vec<SegmentMeta>,
    index: ServerIndex,
    levels: Option<IndexLevels>,
}

impl Store {
    fn read(r: &mut BinReader<'_>) -> Result<Self> {
        Ok(Self {
            t: transformer(r.read_u32()?),
            schema: read_schema(r)?,
            version: r.read_u32()?,
            segments: json(r)?,
            index: json(r)?,
            levels: opt(r, json)?,
        })
    }
    fn ids(&self) -> Vec<String> {
        self.segments.iter().map(|s| s.id.clone()).collect()
    }
    fn runs(&self) -> Result<Vec<syncbase_core::index::IndexRun>> {
        resolve_runs(&self.index, self.levels.as_ref())
    }
    /// Every row, merged, with its largest document id; nothing is dropped, folded or migrated.
    fn rows(&self) -> Result<Vec<(RowKey, RowState, Option<u64>)>> {
        let mut out: BTreeMap<RowKey, (RowState, Option<u64>)> = BTreeMap::new();
        for id in self.ids() {
            let footer = SegmentReader::read_footer_with(&S, &id, &self.t)?;
            for x in SegmentReader::iter_rows_with_doc_ids(&S, id, footer) {
                let (k, row, doc) = x?;
                match out.entry(k) {
                    Entry::Vacant(e) => { e.insert((row, doc)); }
                    Entry::Occupied(mut e) => {
                        let old = e.get_mut();
                        old.0.merge_from(&row);
                        old.1 = old.1.max(doc);
                    }
                }
            }
        }
        Ok(out.into_iter().map(|(k, (row, doc))| (k, row, doc)).collect())
    }
}

pub fn run(op: u32, r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    match op {
        8 => flush(r, w),
        9 => compact(r, w),
        10 => merge_rows(r, w),
        11 => index_job(r, w),
        12 => rebase(r, w),
        13 => reindex(r, w),
        14 => check(r, w),
        15 => dump_store(r, w),
        16 => evict(r, w),
        17 => read_segment(r, w),
        19 => write_in_steps(r, w),
        18 => {
            match r.read_u8()? {
                0 => put_json(w, &json::<ServerIndex>(r)?),
                1 => put_json(w, &json::<IndexLevels>(r)?),
                3 => put_json(w, &json::<SchemaDescriptor>(r)?),
                4 => put_json(w, &json::<IndexMergeSpec>(r)?),
                5 => {
                    // Blood finds the inputs of a job in the runs it was picked from.
                    let runs = json::<ServerIndex>(r)?.runs;
                    let job: syncbase_core::index::RunJob = json(r)?;
                    let known = |at: usize| runs.get(at..at + job.inputs.len()).is_some_and(|x| x.iter().zip(&job.inputs).all(|(a, b)| a.id == b.id));
                    if job.inputs.is_empty() || !runs.iter().position(|x| x.id == job.inputs[0].id).is_some_and(known) {
                        return Err(Error::Serialization("inputs".into()));
                    }
                    put_json(w, &syncbase_core::index::RunJob { inputs: job.inputs.iter().map(|x| runs.iter().find(|r| r.id == x.id).unwrap().clone()).collect(), ..job });
                }
                _ => put_json(w, &json::<IndexUpdate>(r)?),
            }
            Ok(())
        }
        _ => Err(Error::Validation("op".into())),
    }
}

/// The index file `m` through `t`: consolidations and rebuilds take no transformer in Rust.
fn store_again(bytes: &[u8], m: &IndexFileMeta, t: &BlockTransformerRef) -> Result<(Vec<u8>, IndexFileMeta)> {
    let mut b = IndexFileBuilder::new(&*m.id).with_analyzers(m.analyzers.clone()).with_block_transformer(t.clone());
    for (k, ps) in IndexBytes::open(bytes)?.read_all()? { b.add_list(&k, ps)? }
    b.finish()
}

fn flush(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let s = Store::read(r)?;
    let (segment_id, file_id) = (r.read_str()?, r.read_str()?);
    let block = r.read_u32()? as usize;
    let mut footers = Vec::new();
    for id in s.ids() {
        footers.push((SegmentReader::read_footer_with(&S, &id, &s.t)?, id));
    }
    let mut rows = Vec::new();
    for _ in 0..r.read_u32()? {
        let (key, mut row) = (RowKey::decode(r)?, RowState::decode(r)?);
        let mut old: Option<(RowState, Option<u64>)> = None;
        for (f, id) in &footers {
            let Some((x, doc)) = SegmentReader::get_with_doc_id(&S, id, f, &key)? else { continue };
            old = Some(match old {
                Some((mut a, d)) => { a.merge_from(&x); (a, d.max(doc)) }
                None => (x, doc),
            });
        }
        if let Some((o, _)) = &old {
            let mut full = o.clone();
            full.merge_from(&row);
            row = full;
        }
        rows.push(ConsolidationRow { key, row, old });
    }
    let mut c = consolidate(&s.schema, &s.index, rows, &segment_id, &file_id, s.version, Some(block))?;
    if !s.t.is_identity() {
        let plain = MemoryObjectStore::new();
        plain.put(&segment_id, c.segment)?;
        let footer = SegmentReader::read_footer(&plain, &segment_id)?;
        let mut sw = SegmentBuilder::new(block).with_schema_version(s.version).with_block_transformer(s.t.clone()).writer(&*segment_id, 0);
        for x in SegmentReader::iter_rows_with_doc_ids(&plain, segment_id.clone(), footer) {
            let (k, row, doc) = x?;
            sw.push(&k, &row, doc)?;
        }
        (c.segment, c.segment_meta) = sw.finish()?;
        if let (Some(bytes), Some(meta)) = (&mut c.index_file, &mut c.update.file) {
            (*bytes, *meta) = store_again(bytes, meta, &s.t)?;
        }
    }
    S.put(&segment_id, c.segment)?;
    if let Some(bytes) = c.index_file {
        S.put(&index_object_key(&file_id), bytes)?;
    }
    put_json(w, &c.segment_meta);
    put_json(w, &c.update);
    put_json(w, &apply_update(&s.index, &c.update)?);
    c.doc_ids.iter().for_each(|d| put_doc(w, *d));
    Ok(())
}

fn compact(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let s = Store::read(r)?;
    let watermark = r.read_u64()?;
    let version = opt(r, |r| r.read_u32())?;
    let migrations = opt(r, |r| SchemaIR::from_json(&r.read_str()?).map_err(|e| Error::Serialization(e.to_string())))?.map(|ir| ir.migrations).unwrap_or_default();
    let (id, level, stream) = (r.read_str()?, r.read_u8()?, r.read_bool()?);
    let crdts = BuiltInCrdtMerger::new(&s.schema);
    let (bytes, meta) = if stream && s.t.is_identity() {
        compact_segments_with_migrations(&S, &s.ids(), &s.schema, watermark, &crdts, &*id, level, version, &migrations)?
    } else {
        let c = compact_segment_rows(&S, &s.ids(), watermark, &crdts, version, &migrations, &s.t)?;
        SegmentBuilder::default().with_schema_version(c.schema_version).with_block_transformer(s.t.clone()).try_build_with_doc_ids(&*id, level, &c.rows, &c.doc_ids, &s.schema)?
    };
    S.put(&id, bytes)?;
    put_json(w, &meta);
    Ok(())
}

fn first_limit(interrupt: bool) -> u64 {
    if interrupt { 1 } else { u64::MAX }
}

fn merge_rows(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = transformer(r.read_u32()?);
    if r.read_bool()? {
        let spec = json(r)?;
        return run_row_merge(spec, &t, r.read_bool()?, w);
    }
    let schema = read_schema(r)?;
    let (target_level, block, schema_version, id_prefix) = (r.read_u8()?, r.read_u32()?, r.read_u32()?, r.read_str()?);
    let (max_segment_bytes, read_ahead_bytes, max_sync_groups) = (r.read_u64()?, r.read_u64()?, r.read_u32()? as usize);
    let file = |r: &mut BinReader<'_>| {
        let (key, located) = (r.read_str()?, r.read_bool()?);
        let max_key = opt(r, |r| RowKey::decode(r))?;
        let byte_size = S.len(&key)?;
        let footer = if located {
            let t = SegmentReader::decode_trailer(&S.get_range(&key, byte_size - 32, 32)?)?;
            Some(FooterLoc { offset: t.footer_offset, len: t.footer_len, crc32: t.footer_crc32 })
        } else { None };
        Ok(RowMergeFile { key, byte_size, footer, min_key: None, max_key, dedup_min_key: None, dedup_max_key: None })
    };
    let inputs = (0..r.read_u32()?).map(|_| (0..r.read_u32()?).map(|_| file(r)).collect::<Result<_>>()).collect::<Result<_>>()?;
    let watermark = opt(r, |r| r.read_u64())?;
    let deeper_ranges = (0..r.read_u32()?).map(|_| Ok(KeyRange { min_key: RowKey::decode(r)?, max_key: RowKey::decode(r)? })).collect::<Result<_>>()?;
    let (dedup_before_seq, dedup_before_created_at_ms) = (opt(r, |r| r.read_u64())?, opt(r, |r| r.read_u64())?);
    let compact_builtin_crdts = r.read_bool()?;
    let interrupt = r.read_bool()?;
    let spec = RowMergeSpec {
        inputs, target_level, schema_version, block_size: Some(block as usize), max_segment_bytes, read_ahead_bytes, max_sync_groups, id_prefix,
        start_output_num: 0, tombstone_watermark: watermark.unwrap_or(0), prune_tombstones: watermark.is_some(), deeper_ranges, dedup_before_seq,
        dedup_before_created_at_ms, compact_builtin_crdts, schema: Some(schema), host_folds: false, resume_after_key: None,
    };
    run_row_merge(spec, &t, interrupt, w)
}

fn run_row_merge(mut spec: RowMergeSpec, t: &BlockTransformerRef, interrupt: bool, w: &mut BinWriter) -> Result<()> {
    let mut limit = first_limit(interrupt);
    let mut log = BinWriter::new();
    loop {
        let mut job = RowMergeJob::new(spec.clone())?.with_block_transformer(t.clone());
        let (mut supplied, mut steps, mut done) = (Vec::new(), 0, false);
        while !done && steps < limit {
            steps += 1;
            match job.step(std::mem::take(&mut supplied))? {
                RowMergeStep::Need(requests) => {
                    put_json(&mut log, &requests);
                    for q in requests {
                        let bytes = S.get_range(&q.key, q.offset, q.len as usize)?;
                        supplied.push((q, bytes));
                    }
                }
                RowMergeStep::Fold(..) => unreachable!("no merge asks for it"),
                RowMergeStep::Output(bytes, meta) => {
                    S.put(&meta.id, bytes)?;
                    put_json(w, &meta);
                    spec.resume_after_key = meta.max_key;
                    spec.start_output_num = job.next_output_num();
                }
                RowMergeStep::Done(_) => done = true,
            }
        }
        put_json(&mut log, &job.stats());
        put_json(&mut log, &job.io());
        log.write_u64(job.next_output_num() as u64);
        if done { break }
        limit = limit.saturating_add(1);
    }
    w.write_u32(0);
    w.write_raw(log.as_slice());
    Ok(())
}

fn run_index_merge(mut spec: IndexMergeSpec, t: &BlockTransformerRef, interrupt: bool) -> Result<Vec<IndexFileMeta>> {
    let mut out = Vec::new();
    let mut limit = first_limit(interrupt);
    loop {
        let mut job = IndexMergeJob::new(spec.clone(), &FooterCache::default())?.with_block_transformer(t.clone());
        let (mut supplied, mut steps) = (Vec::new(), 0);
        while steps < limit {
            steps += 1;
            match job.step(std::mem::take(&mut supplied))? {
                MergeStep::Need(requests) => for q in requests {
                    let bytes = S.get_range(&q.key, q.offset, q.len as usize)?;
                    supplied.push((q, bytes));
                },
                MergeStep::Output(bytes, meta) => {
                    S.put(&index_object_key(&meta.id), bytes)?;
                    spec.resume_after_key = Some(meta.max_key.clone());
                    spec.start_output_num = job.cut_count();
                    out.push(*meta);
                }
                MergeStep::Done(_) => return Ok(out),
            }
        }
        limit += 1;
    }
}

fn put_layout(w: &mut BinWriter, x: &IndexLayout) {
    put_json(w, &x.runs);
    w.write_bool(x.levels.is_some());
    if let Some(l) = &x.levels { put_json(w, l) }
}

fn index_job(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let s = Store::read(r)?;
    let opts = IndexCompactionOptions { fan_in: r.read_u32()? as usize, force: r.read_bool()?, max_file_bytes: r.read_u64()? };
    let (ahead, prefix, interrupt) = (r.read_u64()?, r.read_str()?, r.read_bool()?);
    w.write_bool(index_job_due(&s.index, &opts));
    let Some(job) = pick_index_job(&s.index, s.levels.as_ref(), &opts)? else { return Ok(()) };
    assert_eq!(Some(&job), pick_run_job(&s.runs()?, opts.fan_in, opts.force).as_ref());
    let spec = job_merge_spec(&job, &s.runs()?, &s.schema, &prefix, opts.max_file_bytes, Some(ahead));
    put_json(w, &job);
    put_json(w, &spec);
    let outputs = run_index_merge(spec, &s.t, interrupt)?;
    w.write_u8(job.kind as u8);
    w.write_u32(job.inputs.len() as u32);
    job.inputs.iter().for_each(|x| w.write_str(&x.id));
    put_layout(w, &index_after_job(&s.index, s.levels.as_ref(), &job, outputs)?);
    Ok(())
}

fn rebase(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let (base, current, layout): (ServerIndex, ServerIndex, ServerIndex) = (json(r)?, json(r)?, json(r)?);
    let replaced = texts(r)?.into_iter().collect();
    let levels = opt(r, |r| r.read_str())?;
    let built: Option<ServerIndex> = opt(r, json)?;
    let fingerprints = built.iter().flat_map(|x| &x.schemas).filter_map(|(m, w)| Some((m.clone(), w.keys().last()?.clone()))).collect();
    let built = built.as_ref().map(|x| (&x.stats, &x.next_doc_id, &fingerprints));
    if let Some(x) = rebase_index(&base, &current, &layout.runs, &replaced, levels, built)? { put_json(w, &x) }
    Ok(())
}

fn reindex(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let s = Store::read(r)?;
    let (budget, target, prefix, interrupt) = (r.read_u64()?, r.read_u64()?, r.read_str()?, r.read_bool()?);
    let mut b = IndexRunBuilder::new(s.schema.clone(), Some(budget as usize));
    let mut files: Vec<Vec<IndexFileMeta>> = Vec::new();
    let mut take = |b: &mut IndexRunBuilder| -> Result<()> {
        if let Some((bytes, meta)) = b.take_run(&format!("{prefix}-r{}", files.len()))? {
            let (bytes, meta) = if s.t.is_identity() { (bytes, meta) } else { store_again(&bytes, &meta, &s.t)? };
            S.put(&index_object_key(&meta.id), bytes)?;
            files.push(vec![meta]);
        }
        Ok(())
    };
    let mut add = |k: RowKey, row: RowState, doc| -> Result<()> {
        b.add(&k, &row, doc)?;
        if b.is_full() { take(&mut b)? }
        Ok(())
    };
    if let [id] = &s.ids()[..] {
        // As a host does it after a compaction: block by block.
        let footer = SegmentReader::read_footer_with(&S, id, &s.t)?;
        for x in SegmentReader::iter_rows_with_doc_ids(&S, id.clone(), footer) {
            let (k, row, doc) = x?;
            add(k, row, doc)?;
        }
    } else {
        for (k, row, doc) in s.rows()? { add(k, row, doc)? }
    }
    take(&mut b)?;
    let merge = |files: &[Vec<IndexFileMeta>], name: &str| {
        run_index_merge(runs_merge_spec(files, &s.schema, &format!("{prefix}-{name}"), target, None), &s.t, interrupt)
    };
    if files.len() > 3 {
        let some = files.split_off(files.len() / 2);
        files.push(merge(&some, "a")?);
    }
    let outputs = merge(&files, "b")?;
    w.write_u64(b.docs);
    put_layout(w, &index_after_reindex(&s.index, outputs));
    put_json(w, &ServerIndex {
        next_doc_id: b.next_doc_id().clone(), stats: b.stats().clone(), schemas: schema_fingerprints(&s.schema, s.version).into_iter().map(|(m, f)| (m, [(f, 1)].into())).collect(), ..ServerIndex::default()
    });
    Ok(())
}

/// The rule that a message of `check_index` names, as `CheckRule` numbers them.
pub(crate) fn rule(m: &str) -> u8 {
    let has = |s: &str| m.contains(s);
    let segment = m.starts_with("segment ");
    if segment && has(" missing: ") { 0 }
    else if segment && has(" size ") { 1 }
    else if segment { 2 }
    else if has(" missing: ") { 3 }
    else if m.starts_with("index file ") && has(" size ") { 4 }
    else if has(" corrupt: ") { 5 }
    else if m.starts_with("index file ") { 6 }
    else if has("not ascending from older") { 8 }
    else if has("inside its own range") { 9 }
    else if has("postings in two runs") { 10 }
    else if has(" superseded documents, its files") { 11 }
    else if has("has no document id") { 12 }
    else if has("has deleted document id") { 13 }
    else if has("is live for two rows") { 14 }
    else if m.starts_with("nextDocId") { 15 }
    else if has("names no live row") { 16 }
    else if has("!= recomputation") { 17 }
    else if m.starts_with("stats ") { 18 }
    else { 7 }
}

fn check(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let s = Store::read(r)?;
    let exact = r.read_bool()?;
    let m = executor_manifest(s.segments, &s.index, s.levels.as_ref(), 0, s.version)?;
    match check_index_with(&S, &m, &s.schema, exact, &s.t) {
        Ok(report) => w.write_raw(&serde_json::to_vec(&report).unwrap()),
        Err(m) => w.write_u8(rule(&m)),
    }
    Ok(())
}

fn dump_store(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let s = Store::read(r)?;
    for (k, row, doc) in s.rows()? {
        k.encode(w);
        row.encode(w);
        put_doc(w, doc);
    }
    for run in s.runs()? {
        w.write_u32(u32::MAX);
        for f in &run.files {
            let bytes = S.get(&index_object_key(&f.id))?;
            for (key, postings) in IndexBytes::open_with(&bytes, index_object_key(&f.id), &s.t)?.read_all()? {
                put_key(w, &key);
                put_postings(w, &postings);
            }
        }
    }
    Ok(())
}

fn put_sets(w: &mut BinWriter, sets: &DeleteSets) {
    let sets: BTreeMap<_, Vec<u64>> = sets.iter().map(|(m, s)| (m, s.iter().collect())).collect();
    put_json(w, &sets);
}

fn evict(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let s = Store::read(r)?;
    let (partition, segment_id, file_id) = (r.read_str()?, r.read_str()?, r.read_str()?);
    let runs = s.runs()?;
    let deleted = load_delete_sets(&S, &runs, s.schema.models.keys().cloned(), &s.t)?;
    put_sets(w, &deleted);
    let base = IndexManifest { runs: vec![], next_doc_id: s.index.next_doc_id.clone(), stats: s.index.stats.clone() };
    let mut changes = DocChanges::new(&s.schema, &base).with_block_transformer(s.t.clone());
    let mut sw = SegmentBuilder::default().with_schema_version(s.version).with_block_transformer(s.t.clone()).writer(segment_id.as_str(), 1);
    let mut kept = Vec::new();
    for (k, row, doc) in s.rows()? {
        if row.partition.as_ref() == Some(&partition) {
            if let (false, Some(doc)) = (row.is_deleted(), doc) { changes.remove(&k, &row, doc) }
            continue;
        }
        sw.push(&k, &row, doc)?;
        kept.push((k, row));
    }
    let (bytes, meta) = sw.finish()?;
    S.put(&segment_id, bytes)?;
    put_json(w, &meta);
    let file = changes.build_file(&file_id)?;
    let p = publish_index_file(&S, &runs, &deleted, file, changes.deleted())?;
    put_sets(w, &p.deleted);
    put_json(w, &ServerIndex { runs: p.runs, levels: None, next_doc_id: changes.next_doc_id.clone(), stats: changes.stats.clone(), schemas: s.index.schemas.clone() });
    put_json(w, &recount_stats(&s.schema, kept.iter().map(|(k, r)| (k, r))));
    Ok(())
}

fn read_segment(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = transformer(r.read_u32()?);
    let id = r.read_str()?;
    r.read_u64()?;
    let f = SegmentReader::read_footer_with(&S, &id, &t)?;
    for _ in 0..r.read_u32()? {
        if r.read_bool()? {
            let key = RowKey::decode(r)?;
            r.read_bool()?;
            let x = SegmentReader::get_with_doc_id(&S, &id, &f, &key)?;
            w.write_bool(x.is_some());
            if let Some((row, doc)) = x { row.encode(w); put_doc(w, doc) }
            continue;
        }
        let model = r.read_str()?;
        let (start, end) = (opt(r, |r| r.read_str())?, opt(r, |r| r.read_str())?);
        for (k, row) in SegmentReader::scan_range(&S, &id, &f, &model, start.as_deref(), end.as_deref())? { k.encode(w); row.encode(w) }
        w.write_u32(u32::MAX);
    }
    Ok(())
}

fn write_in_steps(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let s = Store::read(r)?;
    let (times, budget) = (r.read_u32()?, r.read_u64()?);
    let base = IndexManifest { next_doc_id: s.index.next_doc_id.clone(), ..IndexManifest::default() };
    let mut changes = DocChanges::new(&s.schema, &base).with_block_transformer(s.t.clone());
    for _ in 0..times {
        for (k, row, _) in s.rows()? { put_doc(w, changes.apply(&k, None, &row)) }
    }
    let lists = changes.posting_lists();
    w.write_u64(lists as u64);
    let Some(mut out) = changes.file_writer("steps") else { return Ok(()) };
    // Rust first sorts its lists, 512 in a step. Blood keeps them sorted.
    for _ in 0..lists.div_ceil(512) { out.add_lists_while(|_| false)?; }
    loop {
        let mut spent = 0;
        let done = out.add_lists_while(|pace| match pace {
            ListPace::Spent(n) => {
                w.write_u64(n);
                spent += n;
                spent < budget
            }
            ListPace::Large => {
                w.write_u64(0);
                spent == 0
            }
        })?;
        if done { break }
        w.write_u64(u64::MAX);
    }
    let (bytes, _) = out.finish()?;
    for (key, postings) in IndexBytes::open_with(&bytes, index_object_key("steps"), &s.t)?.read_all()? {
        put_key(w, &key);
        put_postings(w, &postings);
    }
    Ok(())
}
