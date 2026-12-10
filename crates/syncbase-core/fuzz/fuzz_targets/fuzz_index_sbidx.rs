#![no_main]

use libfuzzer_sys::fuzz_target;
use syncbase_core::index::{
    decode_frame, DocSet64, FrameHeader, IndexBlock, IndexBytes, IndexFileBuilder, IndexFooter,
    IndexReader, IndexSource, ListKind, Posting, StoreIndex, INDEX_TRAILER_LEN,
};
use syncbase_core::{MemoryObjectStore, ObjectStore, PostingKey};

fn seed_index() -> Vec<u8> {
    let mut b = IndexFileBuilder::new("fuzz-idx").with_block_size(256);
    b.add_list(&PostingKey::index("Issue", "__del", ""), [Posting::plain(2)])
        .unwrap();
    b.add_list(
        &PostingKey::index("Issue", "__doc", ""),
        (10..30).map(|d| Posting::row(d, format!("r{d}"))),
    )
    .unwrap();
    b.add_list(
        &PostingKey::index("Issue", "__ft:title", "alpha"),
        (10..30).map(|d| Posting::full_text(d, 2, 10)),
    )
    .unwrap();
    b.add_list(
        &PostingKey::index("Issue", "teamId", "eng"),
        (10..30).step_by(2).map(Posting::plain),
    )
    .unwrap();
    b.finish().unwrap().0
}

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    let mode = data[0] % 5;
    let payload = &data[1..];
    match mode {
        0 => {
            // Raw index file through both IndexBytes and range-read StoreIndex.
            if let Ok(file) = IndexBytes::open(payload) {
                let _ = file.read_all();
            }
            let store = MemoryObjectStore::new();
            let _ = store.put("idx", payload.to_vec());
            if let Ok(idx) = StoreIndex::open(&store, "idx") {
                for i in 0..idx.footer().blocks.len() {
                    let _ = idx.read_block(i);
                }
            }
        }
        1 => {
            // Directly fuzz inner block parser (bypasses outer CRC32 and LZ4).
            if let Ok(block) = IndexBlock::parse(payload.to_vec()) {
                for l in block.lists() {
                    for f in block.frames(l) {
                        let _ = f.decode(l.kind);
                    }
                }
            }
        }
        2 => {
            // Directly fuzz frame decoder across all ListKinds with crafted headers.
            if payload.len() >= 14 {
                let count = payload[0];
                let first_doc = u64::from_le_bytes(payload[1..9].try_into().unwrap());
                let span = u64::from(u16::from_le_bytes(payload[9..11].try_into().unwrap()));
                let max_tf = u32::from(payload[11]);
                let min_len_code = payload[12];
                let body = &payload[13..];
                let header = FrameHeader {
                    count,
                    first_doc,
                    last_doc: first_doc.saturating_add(span),
                    max_tf,
                    min_len_code,
                    body_len: body.len() as u32,
                };
                for kind in [ListKind::Plain, ListKind::FullText, ListKind::DocTable] {
                    let _ = decode_frame(kind, &header, body);
                }
            }
        }
        3 => {
            // Directly fuzz DocSet64 and IndexFooter.
            let _ = DocSet64::decode_from_slice(payload);
            let _ = IndexFooter::decode(payload, 8 + payload.len() as u64);
            if payload.len() >= INDEX_TRAILER_LEN {
                let _ = IndexReader::decode_trailer(&payload[..INDEX_TRAILER_LEN]);
            }
        }
        _ => {
            // Structure-aware mutation of a valid SBIDX001 file with recomputed footer CRC.
            let mut file = seed_index();
            if file.len() > INDEX_TRAILER_LEN && payload.len() >= 2 {
                let body_len = file.len() - INDEX_TRAILER_LEN;
                let mut i = 0;
                while i + 1 < payload.len() && i < 32 {
                    let pos = (payload[i] as usize) % body_len;
                    file[pos] ^= payload[i + 1];
                    i += 2;
                }
                let t = file.len() - INDEX_TRAILER_LEN;
                let off = u64::from_le_bytes(file[t..t + 8].try_into().unwrap()) as usize;
                let len = u32::from_le_bytes(file[t + 8..t + 12].try_into().unwrap()) as usize;
                if off.saturating_add(len) <= t {
                    let crc = crc32fast::hash(&file[off..off + len]);
                    file[t + 12..t + 16].copy_from_slice(&crc.to_le_bytes());
                }
                if let Ok(opened) = IndexBytes::open(&file) {
                    let _ = opened.read_all();
                }
            }
        }
    }
});
