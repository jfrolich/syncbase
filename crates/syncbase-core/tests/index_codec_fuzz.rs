//! Hostile-input tests for the `SBIDX001` index format and `DocSet64`, in the
//! manner of `codec_fuzz.rs`: arbitrary, truncated and bit-flipped bytes must
//! never panic, and corruption of a stored file must always be rejected.

use proptest::prelude::*;
use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::index::{
    decode_frame, BlockEntry, DocSet64, FrameHeader, IndexBlock, IndexBytes, IndexFileBuilder,
    IndexFooter, IndexReader, IndexSource, ListKind, Posting, StoreIndex, INDEX_TRAILER_LEN,
};
use syncbase_core::{MemoryObjectStore, ObjectStore, PostingKey};

fn cfg(default_cases: u32) -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default_cases);
    ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

fn key(index: &str, value: &str) -> PostingKey {
    PostingKey::index("Issue", index, value)
}

/// A small file with every list kind, several blocks and a long list.
fn sample_file(block_size: usize) -> Vec<u8> {
    let mut b = IndexFileBuilder::new("s", 0).with_block_size(block_size);
    b.add_list(&key("__del", ""), [Posting::plain(2), Posting::plain(9)])
        .unwrap();
    b.add_list(
        &key("__doc", ""),
        (20..60).map(|d| Posting::row(d, format!("r{d}"))),
    )
    .unwrap();
    b.add_list(
        &key("__ft:title", "alpha"),
        (20..400)
            .step_by(2)
            .map(|d| Posting::full_text(d, (d % 3 + 1) as u32, (d % 30) as u32)),
    )
    .unwrap();
    b.add_list(&key("__ft:title", "alps"), [Posting::full_text(21, 1, 2)])
        .unwrap();
    b.add_list(&key("__sg", ""), (20..60).map(Posting::plain))
        .unwrap();
    b.add_list(
        &key("teamId", "t1"),
        [Posting::plain(20), Posting::plain(u64::MAX)],
    )
    .unwrap();
    b.finish().unwrap().0
}

/// Open and fully decode a file held in memory.
fn read_everything(bytes: &[u8]) -> syncbase_core::Result<usize> {
    let file = IndexBytes::open(bytes)?;
    Ok(file.read_all()?.len())
}

/// Read every block through the range-read path, as a query would.
fn read_by_range(bytes: Vec<u8>) -> syncbase_core::Result<()> {
    let store = MemoryObjectStore::new();
    store.put("i", bytes)?;
    let file = StoreIndex::open(&store, "i")?;
    for i in 0..file.footer().blocks.len() {
        let block = file.read_block(i)?;
        for list in block.lists() {
            for f in block.frames(list) {
                f.decode(list.kind)?;
            }
        }
    }
    Ok(())
}

#[test]
fn every_single_bit_flip_is_rejected() {
    for block_size in [64, 32 * 1024] {
        let bytes = sample_file(block_size);
        assert!(read_everything(&bytes).is_ok());
        for i in 0..bytes.len() {
            for bit in 0..8 {
                let mut b = bytes.clone();
                b[i] ^= 1 << bit;
                assert!(
                    read_everything(&b).is_err(),
                    "flip at byte {i} bit {bit} accepted"
                );
                // The range-read path skips the leading magic but checks
                // everything it reads.
                if i >= 8 {
                    assert!(
                        read_by_range(b).is_err(),
                        "range read accepted flip at {i}:{bit}"
                    );
                }
            }
        }
    }
}

#[test]
fn every_truncation_and_extension_is_rejected() {
    let bytes = sample_file(128);
    for n in 0..bytes.len() {
        assert!(
            read_everything(&bytes[..n]).is_err(),
            "prefix of {n} bytes accepted"
        );
        assert!(
            read_everything(&bytes[bytes.len() - n..]).is_err(),
            "suffix of {n} bytes accepted"
        );
    }
    let mut longer = bytes.clone();
    longer.insert(8, 0);
    assert!(read_everything(&longer).is_err());
}

#[test]
fn blocks_must_match_their_footer_entry() {
    let bytes = sample_file(64);
    let file = IndexBytes::open(&bytes).unwrap();
    let blocks = &file.footer().blocks;
    // Block 1's bytes under block 0's entry (CRC fixed up) are rejected.
    let b1 = file.block_bytes(1).unwrap();
    let mut entry: BlockEntry = blocks[0].clone();
    entry.len = b1.len() as u32;
    entry.crc32 = crc32fast::hash(&b1);
    entry.compressed = blocks[1].compressed;
    assert!(IndexReader::decode_block(&b1, &entry).is_err());
    let mut entry = blocks[1].clone();
    entry.posting_count += 1;
    assert!(IndexReader::decode_block(&b1, &entry).is_err());
}

fn arb_header() -> impl Strategy<Value = FrameHeader> {
    (
        any::<u8>(),
        any::<u64>(),
        any::<u64>(),
        any::<u32>(),
        any::<u8>(),
        0u32..64,
    )
        .prop_map(
            |(count, first_doc, span, max_tf, min_len_code, body_len)| FrameHeader {
                count,
                first_doc,
                last_doc: first_doc.saturating_add(span % 1000),
                max_tf,
                min_len_code,
                body_len,
            },
        )
}

proptest! {
    #![proptest_config(cfg(256))]

    #[test]
    fn arbitrary_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        let _ = read_everything(&bytes);
        let _ = read_by_range(bytes.clone());
        if bytes.len() >= INDEX_TRAILER_LEN {
            let _ = IndexReader::decode_trailer(&bytes[..INDEX_TRAILER_LEN]);
        }
        let _ = IndexFooter::decode(&bytes, 8 + bytes.len() as u64);
        if let Ok(block) = IndexBlock::parse(bytes.clone()) {
            for list in block.lists() {
                for f in block.frames(list) {
                    let _ = f.decode(list.kind);
                }
            }
        }
        let _ = DocSet64::decode_from_slice(&bytes);
    }

    #[test]
    fn arbitrary_frames_never_panic(header in arb_header(), body in prop::collection::vec(any::<u8>(), 0..64)) {
        for kind in [ListKind::Plain, ListKind::FullText, ListKind::DocTable] {
            let mut h = header;
            h.body_len = body.len() as u32;
            let _ = decode_frame(kind, &h, &body);
            let _ = decode_frame(kind, &header, &body);
        }
    }

    /// Corrupt the raw (decompressed) block, bypassing the CRC as a hostile
    /// writer would: parsing and decoding must fail cleanly, never panic.
    #[test]
    fn mutated_raw_blocks_never_panic(
        flips in prop::collection::vec((any::<prop::sample::Index>(), 0u8..8), 1..6),
        cut in any::<prop::sample::Index>(),
        block_size in prop::sample::select(vec![64usize, 1024, 32 * 1024]),
    ) {
        let bytes = sample_file(block_size);
        let file = IndexBytes::open(&bytes).unwrap();
        for (i, entry) in file.footer().blocks.iter().enumerate() {
            let stored = file.block_bytes(i).unwrap();
            let raw = if entry.compressed {
                lz4_flex::block::decompress_size_prepended(&stored).unwrap()
            } else {
                stored
            };
            let mut mutated = raw.clone();
            for (pos, bit) in &flips {
                let p = pos.index(mutated.len());
                mutated[p] ^= 1 << bit;
            }
            for candidate in [mutated.clone(), mutated[..cut.index(mutated.len())].to_vec()] {
                if let Ok(block) = IndexBlock::parse(candidate) {
                    for list in block.lists() {
                        for f in block.frames(list) {
                            let _ = f.decode(list.kind);
                        }
                    }
                }
            }
        }
    }

    /// Bit flips anywhere in a stored file are rejected, by any read path.
    #[test]
    fn random_flips_in_large_files_are_rejected(
        flips in prop::collection::vec((any::<prop::sample::Index>(), 0u8..8), 1..4),
    ) {
        let bytes = sample_file(256);
        let mut b = bytes.clone();
        let len = b.len();
        for (pos, bit) in &flips {
            b[pos.index(len)] ^= 1 << bit;
        }
        prop_assume!(b != bytes);
        prop_assert!(read_everything(&b).is_err());
    }

    #[test]
    fn docset64_hostile_bytes(ids in prop::collection::vec(any::<u64>(), 0..50), flip in any::<prop::sample::Index>(), bit in 0u8..8) {
        let set: DocSet64 = ids.into_iter().collect();
        let bytes = set.encode_to_vec();
        prop_assert_eq!(DocSet64::decode_from_slice(&bytes).unwrap(), set.clone());
        for n in 0..bytes.len() {
            prop_assert!(DocSet64::decode_from_slice(&bytes[..n]).is_err());
        }
        let mut b = bytes.clone();
        let p = flip.index(b.len());
        b[p] ^= 1 << bit;
        // A flip may land on another canonical encoding; it must then decode
        // to a different set, never panic, and re-encode to the same bytes.
        if let Ok(other) = DocSet64::decode_from_slice(&b) {
            prop_assert_ne!(&other, &set);
            prop_assert_eq!(other.encode_to_vec(), b);
        }
        let mut w = BinWriter::new();
        set.encode(&mut w);
        let raw = w.into_bytes();
        prop_assert!(DocSet64::decode(&mut BinReader::new(&raw)).is_ok());
    }
}

#[test]
fn docset64_rejects_non_canonical_encodings() {
    // An array container holding a full run must be stored as a run.
    let mut w = BinWriter::new();
    w.write_u32(1);
    w.write_u32(0);
    w.write_u32(1);
    w.write_u16(0);
    w.write_u8(0);
    w.write_u32(3);
    for v in 0..3u16 {
        w.write_u16(v);
    }
    assert!(DocSet64::decode_from_slice(&w.into_bytes()).is_err());
    // Duplicate high keys.
    let one: DocSet64 = [5u64].into_iter().collect();
    let mut bytes = one.encode_to_vec();
    let part = bytes[4..].to_vec();
    bytes[..4].copy_from_slice(&2u32.to_le_bytes());
    bytes.extend(part);
    assert!(DocSet64::decode_from_slice(&bytes).is_err());
}
