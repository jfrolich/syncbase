//! The exports of `blood/trial` over `syncbase-core`: segments added as they
//! are, a confirmed memtable, point reads and model scans through `ReadView`.

mod engine;
mod epoch;
mod extra;
mod history;
mod index;
mod load;
mod query;
mod session;
mod store;
mod values;

use std::collections::BTreeMap;
use std::sync::Arc;

use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::layer::{MemStack, SegmentFooters};
use syncbase_core::{
    decode_rows, encode_rows, BlockCache, FooterLoc, Manifest, MemLayer, MemoryObjectStore, ObjectStore,
    ReadCaches, ReadView, RowKey, RowState, SchemaDescriptor, SegmentBuilder, SegmentMeta,
    SegmentReader,
};

struct Trial {
    schema: SchemaDescriptor,
    objects: MemoryObjectStore,
    manifest: Manifest,
    footers: SegmentFooters,
    blocks: Arc<BlockCache>,
    memtable: MemLayer,
    caches: ReadCaches,
}

impl Trial {
    fn view(&self) -> ReadView<'_, MemoryObjectStore> {
        ReadView::new(
            &self.schema,
            &self.objects,
            &self.manifest,
            &self.footers,
            MemStack::new(None, &self.memtable),
            Vec::new(),
            [None, None],
            &self.caches,
        )
    }
}

unsafe fn slice<'a>(p: *const u8, n: usize) -> &'a [u8] {
    if n == 0 { &[] } else { std::slice::from_raw_parts(p, n) }
}

unsafe fn write(bytes: &[u8], out: *mut u8, cap: usize) -> i64 {
    if bytes.len() <= cap {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), out, bytes.len());
    }
    bytes.len() as i64
}

#[no_mangle]
pub extern "C" fn trial_alloc(n: usize) -> *mut u8 {
    Box::leak(vec![0u8; n.max(1)].into_boxed_slice()).as_mut_ptr()
}

/// # Safety
/// `p` came from `trial_alloc(n)`.
#[no_mangle]
pub unsafe extern "C" fn trial_free(p: *mut u8, n: usize) {
    drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(p, n.max(1))));
}

#[no_mangle]
pub extern "C" fn sb_open() -> u64 {
    let blocks = Arc::new(BlockCache::default());
    Box::into_raw(Box::new(Trial {
        schema: SchemaDescriptor::default(),
        objects: MemoryObjectStore::new(),
        manifest: Manifest::default(),
        footers: SegmentFooters::default(),
        caches: ReadCaches::new(blocks.clone()),
        blocks,
        memtable: MemLayer::new(),
    })) as u64
}

/// # Safety
/// `h` came from `sb_open` and is not used again.
#[no_mangle]
pub unsafe extern "C" fn sb_close(h: u64) {
    drop(Box::from_raw(h as *mut Trial));
}

/// # Safety
/// `h` came from `sb_open`; the ranges are valid (all exports below).
#[no_mangle]
pub unsafe extern "C" fn sb_add_segment(h: u64, p: *const u8, n: usize) -> i64 {
    let t = &mut *(h as *mut Trial);
    let id = format!("s{:06}", t.manifest.segments.len());
    if t.objects.put(&id, slice(p, n).to_vec()).is_err() {
        return -1;
    }
    let Ok(footer) = SegmentReader::read_footer(&t.objects, &id) else { return -1 };
    let seq = t.manifest.segments.len() as u64 + 1;
    t.manifest.segments.push(SegmentMeta {
        id: id.clone(),
        level: 0,
        min_seq: seq,
        max_seq: seq,
        min_key: footer.data_blocks.first().map(|b| b.min_key.clone()),
        max_key: footer.data_blocks.last().map(|b| b.max_key.clone()),
        byte_size: n as u64,
        row_count: 0,
        sync_groups: Vec::new(),
        schema_version: footer.schema_version,
        footer: FooterLoc { offset: 0, len: 0, crc32: 0 },
    });
    t.footers.insert(id, footer, &t.blocks);
    0
}

#[no_mangle]
pub unsafe extern "C" fn sb_put_row(h: u64, p: *const u8, n: usize) -> i64 {
    let t = &mut *(h as *mut Trial);
    let mut r = BinReader::new(slice(p, n));
    let (Ok(key), Ok(row)) = (RowKey::decode(&mut r), RowState::decode(&mut r)) else { return -1 };
    let merged = match t.memtable.row(&key) {
        Some(mut old) => {
            old.merge_from(&row);
            old
        }
        None => row,
    };
    t.memtable.upsert(key, merged, &t.schema);
    0
}

#[no_mangle]
pub unsafe extern "C" fn sb_get(
    h: u64, m: *const u8, mn: usize, i: *const u8, idn: usize, out: *mut u8, cap: usize,
) -> i64 {
    let t = &*(h as *const Trial);
    let (Ok(model), Ok(id)) = (std::str::from_utf8(slice(m, mn)), std::str::from_utf8(slice(i, idn)))
    else { return -1 };
    match t.view().get(model, id) {
        Ok(Some(row)) => {
            let mut w = BinWriter::new();
            row.encode(&mut w);
            write(w.as_slice(), out, cap)
        }
        Ok(None) => -1,
        Err(_) => -2,
    }
}

#[no_mangle]
pub unsafe extern "C" fn sb_scan(
    h: u64, m: *const u8, mn: usize, a: *const u8, an: usize, limit: u32, out: *mut u8, cap: usize,
) -> i64 {
    let t = &*(h as *const Trial);
    let (Ok(model), Ok(after)) = (std::str::from_utf8(slice(m, mn)), std::str::from_utf8(slice(a, an)))
    else { return -1 };
    // The least id above `after` is `after` followed by a NUL.
    let start = (!after.is_empty()).then(|| format!("{after}\0"));
    match t.view().scan_range(model, start.as_deref(), None, Some(limit as usize), None) {
        Ok(rows) => write(&encode_rows(rows.iter().map(|(k, r)| (k, r))), out, cap),
        Err(_) => -2,
    }
}

/// Segment bytes of a rows frame (keys in any order), for the harness.
#[no_mangle]
pub unsafe extern "C" fn trial_build_segment(
    p: *const u8, n: usize, block: usize, out: *mut u8, cap: usize,
) -> i64 {
    let Ok(rows) = decode_rows(slice(p, n)) else { return -1 };
    let rows: BTreeMap<RowKey, RowState> = rows.into_iter().collect();
    let ids = rows.keys().enumerate().filter(|(i, _)| i % 3 != 0).map(|(i, k)| (k.clone(), i as u64 * 131)).collect();
    let (bytes, _) =
        SegmentBuilder::new(block).build_with_doc_ids("s", 0, &rows, &ids, &SchemaDescriptor::default());
    write(&bytes, out, cap)
}

/// 1 when a segment contradicts itself: footer key ranges out of order, or a
/// row outside its block's range. No writer makes one. `syncbase-core` reads
/// it anyway; the Blood engine refuses the file or the block.
#[no_mangle]
pub unsafe extern "C" fn trial_contradicts(p: *const u8, n: usize) -> i64 {
    let objects = MemoryObjectStore::new();
    if objects.put("s", slice(p, n).to_vec()).is_err() {
        return 0;
    }
    let Ok(footer) = SegmentReader::read_footer(&objects, "s") else { return 0 };
    let blocks = &footer.data_blocks;
    let unordered = blocks.iter().any(|b| b.max_key < b.min_key)
        || blocks.windows(2).any(|w| w[1].min_key <= w[0].max_key);
    let outside = blocks.iter().any(|b| {
        SegmentReader::block_rows(&objects, "s", &footer, b)
            .is_ok_and(|rows| rows.iter().any(|(k, ..)| *k < b.min_key || *k > b.max_key))
    });
    i64::from(unordered || outside)
}
