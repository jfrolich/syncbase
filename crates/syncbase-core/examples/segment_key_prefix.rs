//! Measure what prefix-compressed row keys in `SBSEG001` data blocks
//! (segment v8) save and cost against whole keys (the v7 layout).
//!
//! ```text
//! cargo run --release -p syncbase-core --example segment_key_prefix
//! ```
//!
//! Each corpus is generated from a fixed seed and written twice with the
//! default 16 KB blocks: by `SegmentBuilder` (v8), and by a writer in this
//! file that fills blocks by the same rule and encodes every key whole, as
//! v7 did (`u32 len, model, u32 len, id`). Rows, document ids and LZ4 are
//! the same, so the difference is the key encoding alone.
//!
//! - **raw**: data block bytes before LZ4.
//! - **stored**: data block bytes as stored (after LZ4, which already
//!   removes much of what repeated keys cost).
//! - **file**: the whole segment; for v7, the v8 file with the data blocks
//!   and their footer entries replaced (same Bloom filter and trailer).
//! - **decode**: CRC32, LZ4 and decoding every block into owned rows, the
//!   best of several passes, per row. The v8 decoder also checks that keys
//!   strictly ascend; the v7 decoder here checks nothing.
//!
//! Sizes are exact and reproducible; times depend on the machine.

use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::Instant;

use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::mutation::apply_primitive_op;
use syncbase_core::segment::DEFAULT_BLOCK_SIZE;
use syncbase_core::{
    MemoryObjectStore, MutationOp, ObjectStore, RowKey, RowState, SchemaDescriptor,
    SegmentBuilder, SegmentReader, Value, SEGMENT_VERSION,
};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn uuid(hi: u64, lo: u64) -> String {
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        hi >> 32,
        (hi >> 16) & 0xffff,
        hi & 0xffff,
        lo >> 48,
        lo & 0xffff_ffff_ffff
    )
}

/// A random (version 4) UUID.
fn uuid_v4(rng: &mut Rng) -> String {
    let hi = (rng.next() & !0xf000) | 0x4000;
    let lo = (rng.next() & !(0b11 << 62)) | (0b10 << 62);
    uuid(hi, lo)
}

/// A time-ordered (version 7) UUID: 48 bits of milliseconds, then random.
fn uuid_v7(rng: &mut Rng, millis: u64) -> String {
    let hi = (millis << 16) | 0x7000 | (rng.next() & 0x0fff);
    let lo = (rng.next() & !(0b11 << 62)) | (0b10 << 62);
    uuid(hi, lo)
}

fn words(rng: &mut Rng, vocab: &[String], n: usize) -> String {
    (0..n)
        .map(|_| vocab[rng.below(vocab.len() as u64) as usize].as_str())
        .collect::<Vec<_>>()
        .join(" ")
}

/// How much every row carries besides its key.
#[derive(Clone, Copy)]
enum Body {
    /// No fields (what a key costs by itself).
    Empty,
    /// Four short fields: about 220 bytes encoded without the key.
    Small,
    /// The same with a description: about 1.2 KB.
    Large,
}

fn row(rng: &mut Rng, vocab: &[String], model: &str, id: &str, seq: u64, body: Body) -> RowState {
    let mut row = RowState::default();
    let mut fields: BTreeMap<String, Value> = BTreeMap::new();
    if !matches!(body, Body::Empty) {
        fields.insert("title".into(), Value::String(words(rng, vocab, 6)));
        fields.insert("status".into(), Value::String(["todo", "doing", "done"][rng.below(3) as usize].into()));
        fields.insert("priority".into(), Value::I64(rng.below(5) as i64));
        fields.insert("assigneeId".into(), Value::String(uuid_v4(rng)));
    }
    if matches!(body, Body::Large) {
        fields.insert("description".into(), Value::String(words(rng, vocab, 130)));
    }
    let op = MutationOp::Put {
        model: model.into(),
        id: id.into(),
        fields,
        sync_groups: vec![format!("team:{}", rng.below(8))],
    };
    apply_primitive_op(&mut row, seq, &op).expect("a put applies");
    row
}

type Rows = BTreeMap<RowKey, RowState>;

fn corpus(
    rng: &mut Rng,
    vocab: &[String],
    n: usize,
    models: &[&str],
    body: Body,
    mut id: impl FnMut(&mut Rng, usize) -> String,
) -> Rows {
    (0..n)
        .map(|i| {
            let model = models[i % models.len()];
            let id = id(rng, i);
            let row = row(rng, vocab, model, &id, i as u64 + 1, body);
            (RowKey::new(model, id), row)
        })
        .collect()
}

/// One data block as stored: bytes, CRC32, LZ4 flag.
type Block = (Vec<u8>, u32, bool);

fn store_block(raw: Vec<u8>) -> Block {
    let packed = lz4_flex::block::compress_prepend_size(&raw);
    let (bytes, compressed) = if packed.len() < raw.len() { (packed, true) } else { (raw, false) };
    let crc = crc32fast::hash(&bytes);
    (bytes, crc, compressed)
}

fn raw_len((bytes, _, compressed): &Block) -> usize {
    if *compressed {
        u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize
    } else {
        bytes.len()
    }
}

fn write_doc_id(w: &mut BinWriter, id: u64) {
    w.write_u8(1);
    w.write_varint(id);
}

/// The data blocks of `rows` with whole keys (v7), filled by the rule of
/// `SegmentWriter`: a block closes before the row that takes it past
/// `block_size`. Returns the blocks and the bytes their footer entries
/// take (two whole keys and 21 fixed bytes each, as in v8).
fn whole_key_blocks(rows: &Rows, ids: &BTreeMap<RowKey, u64>, block_size: usize) -> (Vec<Block>, usize) {
    let mut blocks = Vec::new();
    let mut footer = 0usize;
    let mut cur = BinWriter::with_capacity(block_size);
    let mut cur_rows = 0u32;
    let mut first: Option<&RowKey> = None;
    let mut last: Option<&RowKey> = None;
    let mut close = |rows_bytes: &[u8], count: u32, first: &RowKey, last: &RowKey| {
        let mut w = BinWriter::with_capacity(rows_bytes.len() + 4);
        w.write_u32(count);
        w.write_raw(rows_bytes);
        blocks.push(store_block(w.into_bytes()));
        footer += 21 + 16 + first.model.len() + first.id.len() + last.model.len() + last.id.len();
    };
    for (key, row) in rows {
        let before = cur.len();
        key.encode(&mut cur);
        row.encode(&mut cur);
        write_doc_id(&mut cur, ids[key]);
        if cur_rows > 0 && cur.len() > block_size {
            let bytes = std::mem::replace(&mut cur, BinWriter::with_capacity(block_size)).into_bytes();
            close(&bytes[..before], cur_rows, first.unwrap(), last.unwrap());
            cur.write_raw(&bytes[before..]);
            cur_rows = 0;
        }
        if cur_rows == 0 {
            first = Some(key);
        }
        cur_rows += 1;
        last = Some(key);
    }
    if cur_rows > 0 {
        close(&cur.into_bytes(), cur_rows, first.unwrap(), last.unwrap());
    }
    (blocks, footer)
}

/// Decode a block of [`whole_key_blocks`] as v7 readers did.
fn decode_whole_keys((bytes, crc, compressed): &Block) -> Vec<(RowKey, RowState, Option<u64>)> {
    assert_eq!(crc32fast::hash(bytes), *crc);
    let raw;
    let raw: &[u8] = if *compressed {
        raw = lz4_flex::block::decompress_size_prepended(bytes).expect("lz4");
        &raw
    } else {
        bytes
    };
    let mut r = BinReader::new(raw);
    let count = r.read_u32().expect("count");
    let mut out = Vec::new();
    for _ in 0..count {
        let key = RowKey::decode(&mut r).expect("key");
        let row = RowState::decode(&mut r).expect("row");
        let id = match r.read_u8().expect("tag") {
            0 => None,
            _ => Some(r.read_varint().expect("doc id")),
        };
        out.push((key, row, id));
    }
    out
}

/// Nanoseconds per row of the fastest of `passes` runs of `f`, which
/// decodes every block and returns the rows it decoded.
fn best_ns_per_row(passes: usize, mut f: impl FnMut() -> usize) -> f64 {
    let mut best = f64::INFINITY;
    for _ in 0..passes {
        let start = Instant::now();
        let rows = f();
        best = best.min(start.elapsed().as_nanos() as f64 / rows as f64);
    }
    best
}

fn pct(new: f64, old: f64) -> String {
    format!("{:+.1}%", (new - old) / old * 100.0)
}

fn measure(name: &str, rows: &Rows) {
    let n = rows.len();
    // Document ids as a flush assigns them: ascending per model in key order.
    let mut next: BTreeMap<&str, u64> = BTreeMap::new();
    let ids: BTreeMap<RowKey, u64> = rows
        .keys()
        .map(|k| {
            let id = next.entry(k.model.as_str()).or_default();
            *id += 1;
            (k.clone(), *id - 1)
        })
        .collect();

    // v8, as the engine writes it.
    let schema = SchemaDescriptor::new();
    let (file, _) = SegmentBuilder::default().build_with_doc_ids("s", 0, rows, &ids, &schema);
    let store = MemoryObjectStore::new();
    store.put("s", file.clone()).expect("put");
    let footer = SegmentReader::read_footer(&store, "s").expect("footer");
    let new: Vec<Block> = footer
        .data_blocks
        .iter()
        .map(|b| (file[b.offset as usize..b.offset as usize + b.len as usize].to_vec(), b.crc32, b.compressed))
        .collect();
    let new_footer: usize = footer
        .data_blocks
        .iter()
        .map(|b| 21 + 16 + b.min_key.model.len() + b.min_key.id.len() + b.max_key.model.len() + b.max_key.id.len())
        .sum();
    let (old, old_footer) = whole_key_blocks(rows, &ids, DEFAULT_BLOCK_SIZE);

    // Both layouts hold the same rows.
    let decode_new = |b: &Block| {
        SegmentReader::decode_data_block_with_doc_ids(&b.0, b.1, b.2, SEGMENT_VERSION).expect("v8 block")
    };
    let all_new: Vec<_> = new.iter().flat_map(decode_new).collect();
    let all_old: Vec<_> = old.iter().flat_map(decode_whole_keys).collect();
    assert!(all_new == all_old && all_new.len() == n);
    assert!(all_new.iter().map(|(k, r, _)| (k, r)).eq(rows.iter()));

    let sum = |blocks: &[Block], f: fn(&Block) -> usize| blocks.iter().map(f).sum::<usize>() as f64;
    let (raw_old, raw_new) = (sum(&old, raw_len), sum(&new, raw_len));
    let (stored_old, stored_new) = (sum(&old, |b| b.0.len()), sum(&new, |b| b.0.len()));
    let file_new = file.len() as f64;
    let file_old = file_new - stored_new - new_footer as f64 + stored_old + old_footer as f64;

    let passes = (2_000_000 / n).clamp(5, 40);
    // Alternate the two decoders so drift of the machine hits both.
    let (mut ns_old, mut ns_new) = (f64::INFINITY, f64::INFINITY);
    for _ in 0..3 {
        ns_old = ns_old.min(best_ns_per_row(passes, || old.iter().map(|b| black_box(decode_whole_keys(b)).len()).sum()));
        ns_new = ns_new.min(best_ns_per_row(passes, || new.iter().map(|b| black_box(decode_new(b)).len()).sum()));
    }

    let per_row = |v: f64| v / n as f64;
    println!(
        "| {name} | {n} | {} / {} | {:.1} / {:.1} ({}) | {:.1} / {:.1} ({}) | {} | {:.0} / {:.0} ({}) |",
        old.len(),
        new.len(),
        per_row(raw_old),
        per_row(raw_new),
        pct(raw_new, raw_old),
        per_row(stored_old),
        per_row(stored_new),
        pct(stored_new, stored_old),
        pct(file_new, file_old),
        ns_old,
        ns_new,
        pct(ns_new, ns_old),
    );
}

fn main() {
    let mut rng = Rng(0x5b5e_6008);
    let vocab: Vec<String> = (0..4000)
        .map(|_| {
            let len = 3 + rng.below(7);
            (0..len).map(|_| (b'a' + rng.below(26) as u8) as char).collect()
        })
        .collect();
    let n = 50_000;

    println!("SBSEG001 data blocks, whole keys (v7) / prefix-compressed keys (v8), {DEFAULT_BLOCK_SIZE} byte blocks");
    println!();
    println!("| corpus | rows | blocks | raw B/row | stored B/row | file | decode ns/row |");
    println!("| --- | --- | --- | --- | --- | --- | --- |");

    let v4 = |rng: &mut Rng, _: usize| uuid_v4(rng);
    // One row per 40 ms on average since 2026-01-01.
    let v7 = |rng: &mut Rng, i: usize| {
        let ms = 1_767_225_600_000 + i as u64 * 40 + rng.below(40);
        uuid_v7(rng, ms)
    };
    let seq = |_: &mut Rng, i: usize| format!("issue-{i:08}");

    measure("UUIDv4 ids, `Issue`, short fields", &corpus(&mut rng, &vocab, n, &["Issue"], Body::Small, v4));
    measure("UUIDv4 ids, `Issue`, with a description", &corpus(&mut rng, &vocab, n, &["Issue"], Body::Large, v4));
    measure("UUIDv7 ids, `Issue`, short fields", &corpus(&mut rng, &vocab, n, &["Issue"], Body::Small, v7));
    measure("UUIDv7 ids, `Issue`, with a description", &corpus(&mut rng, &vocab, n, &["Issue"], Body::Large, v7));
    measure("sequential ids, `Issue`, short fields", &corpus(&mut rng, &vocab, n, &["Issue"], Body::Small, seq));
    measure(
        "UUIDv4 ids, 4 models, short fields",
        &corpus(&mut rng, &vocab, n, &["Attachment", "Comment", "Issue", "WorkflowState"], Body::Small, v4),
    );
    measure("UUIDv4 ids, `Issue`, no fields", &corpus(&mut rng, &vocab, n, &["Issue"], Body::Empty, v4));
    measure("UUIDv7 ids, `Issue`, no fields", &corpus(&mut rng, &vocab, n, &["Issue"], Body::Empty, v7));
    measure("UUIDv4 ids, `Issue`, short fields, 1,000 rows", &corpus(&mut rng, &vocab, 1000, &["Issue"], Body::Small, v4));
}
