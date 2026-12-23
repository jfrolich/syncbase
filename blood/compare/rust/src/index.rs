//! The storage formats of `syncbase-core` behind one call, for `../index.ts`: input
//! and output are little-endian records, mirrored by `blood/trial/index.blood`.

use std::borrow::Cow;

use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::{
    BlockContext, BlockTransformer, BlockTransformerRef, Error, MemoryObjectStore, ObjectStore,
    Result, RowKey, RowState, SegmentBuilder, SegmentFooter, SegmentReader,
};
use syncbase_core::index::DocSet64;
use syncbase_core::query::DocSet;
use syncbase_core::segment::{DataBlockEntry, DocRow};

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

fn transformer(id: u32) -> BlockTransformerRef {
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
        _ => Err(Error::Validation("op".into())),
    }
}

fn put_doc(w: &mut BinWriter, doc: Option<u64>) {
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

/// Decoded inputs, so that a timed run does only the work it names.
enum Bench {
    Rows(Vec<(RowKey, RowState, Vec<u8>)>),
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
        Ok(match op {
            _ => {
                let n = r.read_u32()?;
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
        }
    }
}
