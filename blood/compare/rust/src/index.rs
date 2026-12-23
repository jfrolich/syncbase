//! The storage formats of `syncbase-core` behind one call, for `../index.ts`: input
//! and output are little-endian records, mirrored by `blood/trial/index.blood`.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::{
    BlockCache, BlockContext, BlockTransformer, BlockTransformerRef, CacheRole, Error, FooterCache, FooterLoc, MemoryObjectStore, ObjectStore,
    Result, RowKey, RowState, SegmentBuilder, SegmentFooter, SegmentReader,
};
use syncbase_core::index::{
    add_dead, decode_field_len, doc_table_rows, merge_index_files_to_vec, pick_run_job,
    runs_after_job, DeleteKeep, DeleteSets, DocSet64, IndexBytes, IndexFileBuilder, IndexFileMeta,
    IndexFooter, IndexMergeJob, IndexMergeSpec, IndexReader, IndexRun, IndexSource, ListCursor,
    MergeFile, MergeOptions, MergeStats, MergeStep, Payload, Posting, ScoreBound, DOC_INDEX,
};
use syncbase_core::query::DocSet;
use syncbase_core::segment::{DataBlockEntry, DocRow, PostingKey, PostingRange};

use crate::{slice, write};

#[link(wasm_import_module = "env")]
extern "C" {
    fn host_transform(
        id: u32, write: u32, kind: u32, offset: u64, object: *const u8, object_len: usize,
        data: *const u8, len: usize, out: *mut u8, cap: usize,
    ) -> i64;
}

struct Js(u32);

impl Js {
    fn call(&self, write: u32, ctx: &BlockContext<'_>, data: &[u8]) -> Result<Vec<u8>> {
        let mut out = vec![0; data.len() + 64];
        let n = unsafe {
            host_transform(
                self.0, write, ctx.kind.tag().into(), ctx.offset, ctx.object.as_ptr(), ctx.object.len(),
                data.as_ptr(), data.len(), out.as_mut_ptr(), out.len(),
            )
        };
        out.truncate(usize::try_from(n).map_err(|_| Error::BlockTransform("host".into()))?);
        Ok(out)
    }
}

impl BlockTransformer for Js {
    fn transform_write(&self, ctx: &BlockContext<'_>, block: Vec<u8>) -> Result<Vec<u8>> {
        self.call(1, ctx, &block)
    }
    fn transform_read<'a>(&self, ctx: &BlockContext<'_>, stored: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        self.call(0, ctx, stored).map(Cow::Owned)
    }
}

pub fn transformer(id: u32) -> BlockTransformerRef {
    if id == 0 { BlockTransformerRef::default() } else { Js(id).into() }
}

/// An input Rust reads and Blood refuses on purpose. The runner then requires that
/// Blood reports damage.
fn refused_by_blood() -> Error {
    Error::Storage(String::new())
}

/// # Safety
/// The ranges are valid.
#[no_mangle]
pub unsafe extern "C" fn sb_index(op: u32, p: *const u8, n: usize, out: *mut u8, cap: usize) -> i64 {
    let mut w = BinWriter::new();
    match run(op, &mut BinReader::new(slice(p, n)), &mut w) {
        Ok(()) => write(w.as_slice(), out, cap),
        Err(Error::Validation(_)) => -3,
        Err(Error::BlockTransform(_)) => -4,
        Err(Error::Storage(_)) => -5,
        Err(_) => -1,
    }
}

fn run(op: u32, r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    match op {
        0 => write_segment(r, w),
        1 => dump_segment(r, w),
        2 => docset_program(r, w),
        3 => write_index(r, w),
        4 => dump_index(r, w),
        5 => index_queries(r, w),
        6 => run_policy(r, w),
        7 => merge_files(r, w),
        8 => dump_lists(r, w),
        9 => merge_in_steps(r, w),
        10 => cache_program(r, w),
        _ => Err(Error::Validation("op".into())),
    }
}

pub fn put_doc(w: &mut BinWriter, doc: Option<u64>) {
    w.write_bool(doc.is_some());
    w.write_u64(doc.unwrap_or(0));
}

fn write_segment(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = r.read_u32()?;
    let block_size = r.read_u32()? as usize;
    let schema_version = r.read_u32()?;
    let id = r.read_str()?;
    let mut sw = SegmentBuilder::new(block_size)
        .with_schema_version(schema_version)
        .with_block_transformer(transformer(t))
        .writer(id.as_str(), 3);
    let n = r.read_u32()?;
    let mut bound = 0;
    for _ in 0..n {
        let key = RowKey::decode(r)?;
        let row = RowState::decode(r)?;
        let doc = if r.read_bool()? { Some(r.read_u64()?) } else { None };
        let mut bytes = BinWriter::new();
        row.encode(&mut bytes);
        bound = sw.encoded_size_upper_bound(&key, bytes.len(), &row.sync_groups);
        sw.push_bytes(&key, &row, bytes.as_slice(), doc)?;
    }
    let first_model = sw.first_model().map(str::to_owned);
    let (bytes, m, footer) = sw.finish_with_footer()?;
    let trailer = SegmentReader::decode_trailer(&bytes[bytes.len() - 32..])?;
    w.write_bool(
        (m.footer.offset, m.footer.len, m.footer.crc32)
            == (trailer.footer_offset, trailer.footer_len, trailer.footer_crc32)
            && m.byte_size == bytes.len() as u64
            && (n == 0 || t != 0 || bound >= bytes.len()),
    );
    w.write_bytes(&bytes);
    w.write_str(&m.id);
    w.write_u8(m.level);
    w.write_u64(m.min_seq);
    w.write_u64(m.max_seq);
    w.write_u64(m.row_count);
    w.write_u32(m.schema_version);
    m.min_key.iter().chain(&m.max_key).for_each(|k| k.encode(w));
    first_model.iter().chain(&m.sync_groups).for_each(|s| w.write_str(s));
    let store = MemoryObjectStore::new();
    store.put(&id, bytes)?;
    let back = SegmentReader::read_footer_with(&store, &id, &transformer(t))?;
    w.write_bool(back.encode() == footer.encode());
    Ok(())
}

fn read_block(s: &MemoryObjectStore, id: &str, f: &SegmentFooter, e: &DataBlockEntry) -> Result<Vec<DocRow>> {
    SegmentReader::decode_data_block_of(&s.get_range(id, e.offset, e.len as usize)?, id, f, e)
}

fn dump_segment(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = transformer(r.read_u32()?);
    let id = r.read_str()?;
    let probe = RowKey::decode(r)?;
    let store = MemoryObjectStore::new();
    store.put(&id, r.read_bytes()?)?;
    let f = SegmentReader::read_footer_with(&store, &id, &t)?;
    let b = &f.data_blocks;
    // No writer makes these: key ranges out of order, or (`get_range` casts to a
    // 32-bit `usize`) an offset that wraps.
    let refused = b.iter().any(|b| b.max_key < b.min_key || b.offset >> 32 != 0)
        || b.windows(2).any(|w| w[1].min_key <= w[0].max_key);
    if refused {
        return Err(refused_by_blood());
    }
    w.write_u64(f.min_seq);
    w.write_u64(f.max_seq);
    w.write_u64(f.row_count);
    w.write_u32(f.schema_version);
    f.sync_groups.iter().for_each(|g| w.write_str(g));
    for b in b {
        b.min_key.encode(w);
        b.max_key.encode(w);
        w.write_u32(b.row_count);
    }
    if let Some(b) = &f.key_bloom {
        b.encode(w);
    }
    let at = b.partition_point(|b| b.max_key < probe);
    w.write_bool(b.get(at).is_some_and(|b| b.min_key <= probe) && f.may_contain_key(&probe));
    let mut rows = Vec::new();
    let mut outside = false;
    for e in b {
        for (k, row, doc) in read_block(&store, &id, &f, e)? {
            outside |= k < e.min_key || k > e.max_key;
            rows.push((k, row, doc));
        }
    }
    if outside {
        return Err(refused_by_blood());
    }
    for start in [None, Some(&probe)] {
        for (k, row, doc) in rows.iter().filter(|x| start.is_none_or(|s| x.0 >= *s)) {
            k.encode(w);
            row.encode(w);
            put_doc(w, *doc);
        }
        w.write_u32(u32::MAX);
    }
    Ok(())
}

fn docset_program(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let mut regs: [DocSet64; 4] = Default::default();
    for _ in 0..r.read_u32()? {
        let code = r.read_u8()?;
        let (d, a, b) = (r.read_u8()? as usize, r.read_u8()? as usize, r.read_u8()? as usize);
        match code {
            0 | 1 => {
                let (first, n, step) = (r.read_u64()?, r.read_u32()?, r.read_u32()?);
                let ids = (0..u64::from(n)).map(|i| first + i * u64::from(step));
                let changed = ids.filter(|&id| if code == 0 { regs[d].insert(id) } else { regs[d].remove(id) }).count();
                w.write_u32(changed as u32);
            }
            2 => {
                let high = r.read_u32()?;
                let (mut set, rest) = regs[d].split_at_part(high);
                let (mid, above) = match high.checked_add(1) {
                    Some(next) => rest.split_at_part(next),
                    None => (rest, DocSet64::new()),
                };
                if let Some(p) = mid.part(high) {
                    let mut p = p.clone();
                    p.optimize_runs();
                    set.union_with(&DocSet64::from_part(high, p));
                }
                set.union_with(&above);
                regs[d] = set;
            }
            3 => regs[d] = regs[a].union(&regs[b]),
            4 => {
                let other = regs[a].clone();
                regs[d].union_with(&other);
            }
            10 => {
                let sets = [a, b, d, (a + 1) % 4, (b + 1) % 4].map(|i| regs[i].clone());
                for s in &sets {
                    regs[d].union_with(s);
                }
            }
            5 => regs[d] = regs[a].intersect(&regs[b]),
            6 => regs[d] = regs[a].difference(&regs[b]),
            7 => {
                w.write_u64(regs[a].len());
                w.write_u64(regs[a].intersect_len(&regs[b]));
                w.write_bool(regs[a].is_empty());
                put_doc(w, regs[a].first());
                for _ in 0..4 {
                    let (lo, hi) = (r.read_u64()?, r.read_u64()?);
                    w.write_bool(regs[a].intersects_range(lo, hi));
                    w.write_bool(regs[a].contains(lo));
                }
            }
            8 => {
                let from = r.read_u64()?;
                let max = r.read_u32()? as usize;
                regs[a].iter_from(from).take(max).for_each(|id| w.write_u64(id));
                w.write_u32(u32::MAX);
            }
            9 => {
                let high = r.read_u32()?;
                let whole = b == 0;
                let part = |high| regs[a].part(high).map(DocSet::encode_to_vec).unwrap_or_default();
                let mut e = if whole { regs[a].encode_to_vec() } else { part(high) };
                let (how, at, v) = (r.read_u8()?, r.read_u32()? as usize, r.read_u8()?);
                if !e.is_empty() {
                    let at = at % e.len();
                    match how {
                        0 => e[at] = v,
                        1 => e[at] = e[at].wrapping_add(v),
                        2 => e.truncate(at),
                        3 => e.push(v),
                        _ => {}
                    }
                }
                let r = &mut BinReader::new(&e);
                let set = if whole { DocSet64::decode(r) } else { DocSet::decode(r).map(|p| DocSet64::from_part(high, p)) };
                w.write_bool(set.is_ok());
                if let Ok(s) = set {
                    regs[d] = s;
                }
            }
            _ => return Err(Error::Validation("instruction".into())),
        }
    }
    let at = w.len();
    for s in &regs {
        s.encode(w);
        [0, 1, 0x8000_0000, u32::MAX].iter().filter_map(|&high| s.part(high)).for_each(|p| p.encode(w));
    }
    w.write_u32(at as u32);
    Ok(())
}

fn read_key(r: &mut BinReader<'_>) -> Result<PostingKey> {
    Ok(PostingKey { model: r.read_str()?, index_name: r.read_str()?, key_value: r.read_str()? })
}

pub fn put_key(w: &mut BinWriter, k: &PostingKey) {
    [&k.model, &k.index_name, &k.key_value].iter().for_each(|s| w.write_str(s));
}

fn read_posting(r: &mut BinReader<'_>) -> Result<Posting> {
    let doc = r.read_u64()?;
    Ok(match r.read_u8()? {
        0 => Posting::plain(doc),
        1 => Posting::full_text(doc, r.read_u32()?, r.read_u32()?),
        _ => Posting::row(doc, r.read_str()?),
    })
}

fn put_posting(w: &mut BinWriter, p: &Posting) {
    w.write_u64(p.doc_id);
    match &p.payload {
        Payload::None => {}
        Payload::FullText { tf, len_code } => {
            w.write_u32(*tf);
            w.write_u32(decode_field_len(*len_code));
        }
        Payload::Row(id) => w.write_str(id),
    }
}

pub fn put_postings(w: &mut BinWriter, ps: &[Posting]) {
    w.write_u32(ps.len() as u32);
    ps.iter().for_each(|p| put_posting(w, p));
}

fn put_bound(w: &mut BinWriter, b: Option<ScoreBound>) {
    w.write_bool(b.is_some());
    if let Some(b) = b {
        w.write_u32(b.max_tf);
        w.write_u8(b.min_len_code);
    }
}

fn put_index_meta(w: &mut BinWriter, m: &IndexFileMeta) {
    w.write_str(&m.id);
    put_key(w, &m.min_key);
    put_key(w, &m.max_key);
    for (model, [first, last]) in &m.doc_ranges {
        w.write_str(model);
        w.write_u64(*first);
        w.write_u64(*last);
    }
    w.write_u64(m.docs);
    w.write_u64(m.deletes);
    m.analyzers.iter().flat_map(|(k, v)| [k, v]).for_each(|s| w.write_str(s));
}

fn footer_matches(bytes: &[u8], m: &IndexFileMeta) -> Result<bool> {
    let t = IndexReader::decode_trailer(&bytes[bytes.len() - 32..])?;
    let said = (m.footer.offset, m.footer.len, m.footer.crc32);
    Ok(said == (t.footer_offset, t.footer_len, t.footer_crc32) && m.byte_size == bytes.len() as u64)
}

fn read_analyzers(r: &mut BinReader<'_>) -> Result<BTreeMap<String, String>> {
    (0..r.read_u32()?).map(|_| Ok((r.read_str()?, r.read_str()?))).collect()
}

fn write_index(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = transformer(r.read_u32()?);
    let block_size = r.read_u32()? as usize;
    let id = r.read_str()?;
    let analyzers = read_analyzers(r)?;
    let mut b = IndexFileBuilder::new(id)
        .with_block_size(block_size)
        .with_block_transformer(t)
        .with_analyzers(analyzers);
    for _ in 0..r.read_u32()? {
        let key = read_key(r)?;
        for _ in 0..r.read_u32()? {
            b.add(&key, read_posting(r)?)?;
        }
    }
    let (bytes, meta) = b.finish()?;
    w.write_bool(footer_matches(&bytes, &meta)?);
    w.write_bytes(&bytes);
    put_index_meta(w, &meta);
    Ok(())
}

fn dump_index(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = transformer(r.read_u32()?);
    let object = r.read_str()?;
    let bytes = r.read_bytes()?;
    let f = IndexBytes::open_with(&bytes, object, &t)?;
    for b in &f.footer().blocks {
        put_key(w, &b.first_key);
        w.write_u64(b.first_doc);
        put_key(w, &b.last_key);
        w.write_u64(b.last_doc);
        w.write_u32(b.posting_count);
        put_bound(w, b.bound);
    }
    for (key, postings) in f.read_all()? {
        put_key(w, &key);
        put_postings(w, &postings);
    }
    Ok(())
}

fn index_queries(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = transformer(r.read_u32()?);
    let object = r.read_str()?;
    let bytes = r.read_bytes()?;
    let f = IndexBytes::open_with(&bytes, object, &t)?;
    let key = read_key(r)?;
    put_doc(w, f.list_count(&key)?);
    let bound = |r: &mut BinReader<'_>| -> Result<(u8, String)> {
        let tag = r.read_u8()?;
        Ok((tag, if tag == 0 { String::new() } else { r.read_str()? }))
    };
    let (min, max) = (bound(r)?, bound(r)?);
    let range = PostingRange {
        model: &key.model,
        index_name: &key.index_name,
        min_key: (min.0 != 0).then_some(&*min.1),
        max_key: (max.0 != 0).then_some(&*max.1),
        inclusive_min: min.0 == 1,
        inclusive_max: max.0 == 1,
    };
    w.write_bool(range.contains(&key));
    let blocks = f.footer().blocks_for_range(&range);
    w.write_u32(blocks.len() as u32);
    blocks.first().iter().for_each(|b| w.write_u32(b.block as u32));
    let (lo, hi) = (r.read_u64()?, r.read_u64()?);
    put_postings(w, &f.read_doc_range(&key, lo, hi)?);
    let blocks = f.footer().blocks_for_doc_range(&key, lo, hi);
    let blocks = blocks.iter().map(|b| f.read_block(b.block)).collect::<Result<Vec<_>>>()?;
    let mut c = ListCursor::from_blocks(&blocks, &key);
    if key.index_name == DOC_INDEX {
        let m = u64::from(r.read_u32()?);
        for f in c.frames() {
            doc_table_rows(&f.header, f.body, |doc| doc % m == 0, |doc, id| {
                w.write_u64(doc);
                w.write_str(id);
            })?;
        }
    }
    for _ in 0..r.read_u32()? {
        match r.read_u8()? {
            0 => {
                for _ in 0..r.read_u32()? {
                    let Some(p) = c.next_posting()? else { break };
                    put_posting(w, &p);
                }
            }
            1 => c.seek(r.read_u64()?)?.iter().for_each(|p| put_posting(w, p)),
            _ => {
                let (last, tf, len) = (r.read_u64()?, r.read_u32()?, r.read_u8()?);
                let keep = |h: &syncbase_core::index::FrameHeader| h.last_doc >= last && h.max_tf >= tf && h.min_len_code <= len;
                if let Some((h, postings)) = c.next_frame_where(keep)? {
                    w.write_u8(h.count);
                    w.write_u64(h.first_doc);
                    w.write_u64(h.last_doc);
                    put_bound(w, Some(h.bound()));
                    put_postings(w, &postings);
                }
            }
        }
        w.write_u32(c.frames_decoded() as u32);
    }
    Ok(())
}

fn read_ranges(r: &mut BinReader<'_>) -> Result<Vec<(String, [u64; 2])>> {
    (0..r.read_u32()?).map(|_| Ok((r.read_str()?, [r.read_u64()?, r.read_u64()?]))).collect()
}

fn keep_of(ranges: Vec<(String, [u64; 2])>) -> DeleteKeep {
    let mut out = DeleteKeep::new();
    ranges.into_iter().for_each(|(m, r)| out.entry(m).or_default().push(r));
    out
}

fn put_ranges<'a>(w: &mut BinWriter, ranges: impl Iterator<Item = (&'a String, &'a [u64; 2])>) {
    let ranges: Vec<_> = ranges.collect();
    w.write_u32(ranges.len() as u32);
    for (m, [first, last]) in ranges {
        w.write_str(m);
        w.write_u64(*first);
        w.write_u64(*last);
    }
}

fn read_index_metas(r: &mut BinReader<'_>) -> Result<Vec<IndexFileMeta>> {
    let meta = |r: &mut BinReader<'_>| {
        Ok(IndexFileMeta {
            id: r.read_str()?,
            min_key: read_key(r)?,
            max_key: read_key(r)?,
            doc_ranges: read_ranges(r)?.into_iter().collect(),
            docs: r.read_u64()?,
            deletes: r.read_u64()?,
            byte_size: r.read_u64()?,
            analyzers: read_analyzers(r)?,
            footer: FooterLoc { offset: 8, len: 1, crc32: 0 },
        })
    };
    (0..r.read_u32()?).map(|_| meta(r)).collect()
}

fn put_runs(w: &mut BinWriter, runs: &[IndexRun]) {
    for r in runs {
        w.write_str(&r.id);
        w.write_u8(r.tier);
        put_ranges(w, r.doc_ranges.iter());
        [r.docs, r.dead, r.deletes, r.byte_size].iter().for_each(|n| w.write_u64(*n));
        w.write_bool(r.needs_reclaim());
        r.files.iter().for_each(|f| put_index_meta(w, f));
    }
}

fn run_policy(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let mut runs = Vec::new();
    for _ in 0..r.read_u32()? {
        let tier = r.read_u8()?;
        let run = IndexRun::new(tier, read_index_metas(r)?);
        w.write_bool(run.is_some());
        let dead = r.read_u64()?;
        runs.extend(run.map(|x| x.with_dead(dead)));
    }
    for (model, [id, probe]) in read_ranges(r)? {
        add_dead(&mut runs, [(&model, &BTreeSet::from([id]))]);
        runs.iter().for_each(|x| w.write_bool(x.holds(&model, probe)));
    }
    for _ in 0..r.read_u32()? {
        let (fan_in, force) = (r.read_u32()? as usize, r.read_bool()?);
        let outputs = read_index_metas(r)?;
        put_runs(w, &runs);
        let Some(job) = pick_run_job(&runs, fan_in, force) else {
            w.write_u8(9);
            continue;
        };
        w.write_u8(job.kind as u8);
        w.write_u8(job.tier);
        w.write_bool(job.whole);
        job.inputs.iter().for_each(|r| w.write_str(&r.id));
        put_ranges(w, job.keep_deletes.iter().flat_map(|(m, rs)| rs.iter().map(move |r| (m, r))));
        job.analyzers().iter().flat_map(|(k, v)| [k, v]).for_each(|s| w.write_str(s));
        runs = runs_after_job(&runs, &job, outputs);
    }
    put_runs(w, &runs);
    Ok(())
}

struct Stored {
    object: String,
    bytes: Vec<u8>,
    max_key: Option<PostingKey>,
}

fn read_stored(r: &mut BinReader<'_>) -> Result<Vec<Stored>> {
    let file = |r: &mut BinReader<'_>| {
        let (object, bytes) = (r.read_str()?, r.read_bytes()?);
        Ok(Stored { object, bytes, max_key: if r.read_bool()? { Some(read_key(r)?) } else { None } })
    };
    (0..r.read_u32()?).map(|_| file(r)).collect()
}

fn read_merge_options(r: &mut BinReader<'_>) -> Result<MergeOptions> {
    Ok(MergeOptions {
        block_transformer: transformer(r.read_u32()?),
        target_file_bytes: usize::try_from(r.read_u64()?).unwrap_or(usize::MAX),
        block_size: r.read_u32()? as usize,
        interleave: r.read_bool()?,
        analyzers: read_analyzers(r)?,
        keep_deletes: if r.read_bool()? { Some(keep_of(read_ranges(r)?)) } else { None },
    })
}

fn put_outputs(w: &mut BinWriter, files: &[(Vec<u8>, IndexFileMeta)]) -> Result<()> {
    w.write_u32(files.len() as u32);
    for (bytes, m) in files {
        w.write_bool(footer_matches(bytes, m)?);
        w.write_bytes(bytes);
        let mut meta = BinWriter::new();
        put_index_meta(&mut meta, m);
        w.write_bytes(meta.as_slice());
    }
    Ok(())
}

fn put_stats(w: &mut BinWriter, s: &MergeStats, files: u64) {
    let counts = [s.frames_copied, s.frames_decoded, s.postings_dropped, s.deletes_dropped];
    counts.iter().for_each(|n| w.write_u64(*n));
    w.write_bool(s.files_written == files);
}

fn merge_files(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let opts = read_merge_options(r)?;
    let stored = read_stored(r)?;
    let inputs = stored
        .iter()
        .map(|f| IndexBytes::open_with(&f.bytes, &*f.object, &opts.block_transformer))
        .collect::<Result<Vec<_>>>()?;
    let mut deleted = DeleteSets::new();
    for _ in 0..r.read_u32()? {
        let model = r.read_str()?;
        let ids = (0..r.read_u32()?).map(|_| r.read_u64()).collect::<Result<_>>()?;
        deleted.insert(model, ids);
    }
    let inputs: Vec<&dyn IndexSource> = inputs.iter().map(|f| f as _).collect();
    let (files, stats) = merge_index_files_to_vec(&inputs, &deleted, &opts, "m")?;
    put_outputs(w, &files)?;
    put_stats(w, &stats, files.len() as u64);
    Ok(())
}

fn dump_lists(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = transformer(r.read_u32()?);
    for f in read_stored(r)? {
        for (key, postings) in IndexBytes::open_with(&f.bytes, f.object, &t)?.read_all()? {
            put_key(w, &key);
            put_postings(w, &postings);
        }
    }
    Ok(())
}

fn merge_in_steps(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let opts = read_merge_options(r)?;
    let stored = read_stored(r)?;
    let mut cache = FooterCache::default();
    let cached = r.read_u32()? as usize;
    let mut files = Vec::new();
    for (i, f) in stored.iter().enumerate() {
        let n = f.bytes.len();
        let t = IndexReader::decode_trailer(&f.bytes[n - 32..])?;
        IndexReader::footer_range(&t, n as u64)?;
        files.push(MergeFile {
            key: f.object.clone(),
            byte_size: n as u64,
            footer: FooterLoc { offset: t.footer_offset, len: t.footer_len, crc32: t.footer_crc32 },
            max_key: f.max_key.clone(),
        });
        if cached != 0 && i % cached == 0 {
            let footer: IndexFooter = IndexBytes::open_with(&f.bytes, &*f.object, &opts.block_transformer)?.footer().clone();
            cache.index.insert(f.object.clone(), Arc::new(footer));
        }
    }
    let pick = |r: &mut BinReader<'_>| -> Result<Vec<MergeFile>> {
        (0..r.read_u32()?).map(|_| Ok(files[r.read_u32()? as usize].clone())).collect()
    };
    let mut spec = IndexMergeSpec {
        inputs: (0..r.read_u32()?).map(|_| pick(r)).collect::<Result<_>>()?,
        delete_sources: pick(r)?,
        models: (0..r.read_u32()?).map(|_| r.read_str()).collect::<Result<_>>()?,
        target_file_bytes: opts.target_file_bytes as u64,
        analyzers: opts.analyzers.clone(),
        keep_deletes: opts.keep_deletes.clone(),
        interleave: opts.interleave,
        read_ahead_bytes: r.read_u64()?,
        id_prefix: "m".into(),
        resume_after_key: None,
        start_output_num: 0,
    };
    let step_limit = r.read_u64()?;
    let (stops, stop_every) = (r.read_u32()?, r.read_u32()?);
    let mut out = Vec::new();
    let mut log = BinWriter::new();
    for i in 0..=stops {
        let mut job = IndexMergeJob::new(spec.clone(), &cache)?
            .with_block_transformer(opts.block_transformer.clone())
            .with_step_limit(usize::try_from(step_limit).unwrap_or(usize::MAX));
        let mut supplied = Vec::new();
        let (mut done, mut outputs) = (false, 0);
        while !done && (i == stops || outputs < stop_every) {
            match job.step(std::mem::take(&mut supplied))? {
                MergeStep::Need(requests) => {
                    for q in requests {
                        log.write_str(&q.key);
                        log.write_u64(q.offset);
                        log.write_u64(q.len);
                        let f = stored.iter().find(|f| f.object == q.key).expect("a file of the job");
                        let bytes = f.bytes[q.offset as usize..(q.offset + q.len) as usize].to_vec();
                        supplied.push((q, bytes));
                    }
                }
                MergeStep::Output(bytes, meta) => {
                    out.push((bytes, *meta));
                    outputs += 1;
                }
                MergeStep::Done(_) => done = true,
            }
        }
        put_stats(&mut log, &job.stats(), outputs.into());
        log.write_u64(job.deleted_count());
        // As `WasmIndexMerge::step` writes them.
        let stats = job.stats();
        let stats = serde_json::json!({
            "framesCopied": stats.frames_copied,
            "framesDecoded": stats.frames_decoded,
            "postingsDropped": stats.postings_dropped,
            "filesWritten": stats.files_written,
        });
        log.write_bytes(stats.to_string().as_bytes());
        log.write_bytes(&serde_json::to_vec(&job.io()).unwrap());
        log.write_u64(job.cut_count() as u64);
        if done {
            break;
        }
        spec.resume_after_key = out.last().map(|(_, m)| m.max_key.clone());
        spec.start_output_num = job.cut_count();
    }
    put_outputs(w, &out)?;
    w.write_raw(log.as_slice());
    Ok(())
}

fn cache_program(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let c = BlockCache::new(r.read_u64()? as usize);
    // Names of the four segments; one that was forgotten gets no blocks again.
    let names: Vec<Arc<str>> = (0..4).map(|i| Arc::from(format!("seg-{i}"))).collect();
    let mut forgotten = [false; 4];
    for _ in 0..r.read_u32()? {
        let code = r.read_u8()?;
        let (s, index) = (r.read_u8()? as usize, r.read_u8()?.into());
        let role = CacheRole::ALL[r.read_u8()? as usize];
        let size = r.read_u64()? as usize;
        let segment = &names[s];
        match code {
            0 | 1 => {
                let hit = c.get(role, segment, index).is_some();
                w.write_bool(hit);
                if !hit && code == 1 && !forgotten[s] {
                    c.insert(role, segment, index, Arc::default(), size);
                }
            }
            2 if !forgotten[s] => c.insert(role, segment, index, Arc::default(), size),
            3 => {
                let mut calls = 1;
                while !c.forget_segment_some(segment, size + 1) {
                    calls += 1;
                }
                w.write_u32(calls);
                forgotten[s] = true;
            }
            4 => c.set_budget(size),
            5 => c.clear(),
            _ => {}
        }
        w.write_u64(c.bytes() as u64);
        w.write_u64(c.len() as u64);
    }
    let stats = c.stats();
    for s in CacheRole::ALL.map(|role| stats.role(role)) {
        [s.hits, s.misses, s.inserts].iter().for_each(|n| w.write_u64(*n));
    }
    w.write_u64(stats.evictions);
    Ok(())
}

/// Decoded inputs, so that a timed run does only the work it names.
enum Bench {
    Rows(Vec<(RowKey, RowState, Vec<u8>)>),
    Lists(Vec<(PostingKey, Vec<Posting>)>),
    Walk { file: Vec<u8>, step: u64 },
    Merge(Vec<Vec<u8>>),
}

/// # Safety
/// The range is valid.
#[no_mangle]
pub unsafe extern "C" fn sb_bench_open(op: u32, p: *const u8, n: usize) -> u64 {
    Box::into_raw(Box::new(Bench::load(op, &mut BinReader::new(slice(p, n))).unwrap())) as u64
}

/// # Safety
/// `h` came from `sb_bench_open`.
#[no_mangle]
pub unsafe extern "C" fn sb_bench_run(h: u64) -> i64 {
    (*(h as *const Bench)).run().unwrap() as i64
}

/// # Safety
/// `h` came from `sb_bench_open` and is not used again.
#[no_mangle]
pub unsafe extern "C" fn sb_bench_close(h: u64) {
    drop(Box::from_raw(h as *mut Bench));
}

impl Bench {
    fn load(op: u32, r: &mut BinReader<'_>) -> Result<Self> {
        let n = r.read_u32()?;
        Ok(match op {
            1 => {
                let list = |r: &mut BinReader<'_>| {
                    let (key, count) = (read_key(r)?, r.read_u32()?);
                    Ok((key, (0..count).map(|_| read_posting(r)).collect::<Result<_>>()?))
                };
                Self::Lists((0..n).map(|_| list(r)).collect::<Result<_>>()?)
            }
            2 | 3 => Self::Walk { file: r.read_bytes()?, step: if op == 2 { 1 } else { 500 } },
            4 => Self::Merge((0..n).map(|_| r.read_bytes()).collect::<Result<_>>()?),
            _ => {
                let row = |r: &mut BinReader<'_>| {
                    let (key, row) = (RowKey::decode(r)?, RowState::decode(r)?);
                    let mut w = BinWriter::new();
                    row.encode(&mut w);
                    Ok((key, row, w.into_bytes()))
                };
                Self::Rows((0..n).map(|_| row(r)).collect::<Result<_>>()?)
            }
        })
    }

    fn run(&self) -> Result<u64> {
        match self {
            Self::Rows(rows) => {
                let mut w = SegmentBuilder::default().writer("s", 0);
                for (i, (key, row, bytes)) in rows.iter().enumerate() {
                    w.push_bytes(key, row, bytes, Some(i as u64))?;
                }
                Ok(w.finish()?.1.row_count)
            }
            Self::Lists(lists) => {
                let mut w = IndexFileBuilder::new("i");
                for (key, postings) in lists {
                    w.add_list(key, postings.iter().cloned())?;
                }
                Ok(w.finish()?.1.docs)
            }
            Self::Merge(files) => {
                let mut inputs = Vec::new();
                for (i, f) in files.iter().enumerate() {
                    let t = IndexReader::decode_trailer(&f[f.len() - 32..])?;
                    inputs.push(MergeFile {
                        key: format!("index/{i}.sbidx"),
                        byte_size: f.len() as u64,
                        footer: FooterLoc { offset: t.footer_offset, len: t.footer_len, crc32: t.footer_crc32 },
                        max_key: None,
                    });
                }
                let spec = IndexMergeSpec {
                    delete_sources: inputs.clone(),
                    inputs: inputs.into_iter().map(|f| vec![f]).collect(),
                    models: vec!["Issue".into()],
                    target_file_bytes: 16 << 20,
                    analyzers: BTreeMap::new(),
                    keep_deletes: Some(DeleteKeep::new()),
                    interleave: false,
                    read_ahead_bytes: 256 << 10,
                    id_prefix: "m".into(),
                    resume_after_key: None,
                    start_output_num: 0,
                };
                let mut job = IndexMergeJob::new(spec, &FooterCache::default())?;
                let mut supplied = Vec::new();
                loop {
                    match job.step(std::mem::take(&mut supplied))? {
                        MergeStep::Need(requests) => supplied.extend(requests.into_iter().map(|q| {
                            let i = usize::from(q.key.as_bytes()[6] - b'0');
                            let bytes = files[i][q.offset as usize..(q.offset + q.len) as usize].to_vec();
                            (q, bytes)
                        })),
                        MergeStep::Output(..) => {}
                        MergeStep::Done(stats) => return Ok(stats.postings_dropped),
                    }
                }
            }
            Self::Walk { file, step } => {
                let f = IndexBytes::open(file)?;
                let key = &f.footer().blocks[0].first_key;
                let blocks = (0..f.footer().blocks.len()).map(|i| f.read_block(i)).collect::<Result<Vec<_>>>()?;
                let mut c = ListCursor::from_blocks(&blocks, key);
                let mut sum = 0;
                let mut next = c.next_posting()?;
                while let Some(Posting { doc_id, payload }) = next {
                    let Payload::FullText { tf, .. } = payload else { break };
                    sum += doc_id ^ u64::from(tf);
                    next = if *step == 1 { c.next_posting()? } else { c.seek(doc_id + step)? };
                }
                Ok(sum)
            }
        }
    }
}
