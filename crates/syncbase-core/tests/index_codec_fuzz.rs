//! Hostile-input tests for the `SBIDX001` index format and `DocSet64`, in the
//! manner of `codec_fuzz.rs`: arbitrary, truncated and bit-flipped bytes must
//! never panic, and corruption of a stored file must always be rejected,
//! also when its blocks are stored through a `BlockTransformer`.

use proptest::prelude::*;
use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::index::{
    decode_frame, BlockEntry, DocSet64, FrameHeader, IndexBlock, IndexBytes, IndexFileBuilder,
    IndexFooter, IndexReader, IndexSource, ListKind, Posting, StoreIndex, INDEX_TRAILER_LEN,
};
use syncbase_core::index::index_object_key;
use syncbase_core::{BlockTransformerRef, MemoryObjectStore, ObjectStore, PostingKey};

#[path = "common/aead.rs"]
mod aead;
use aead::{aead, is_transform_error, AeadBlockTransformer, OVERHEAD};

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
    sample_file_with(block_size, "s", &BlockTransformerRef::default())
}

/// [`sample_file`] with id `id`, stored through `transformer`.
fn sample_file_with(block_size: usize, id: &str, transformer: &BlockTransformerRef) -> Vec<u8> {
    let mut b = IndexFileBuilder::new(id)
        .with_block_size(block_size)
        .with_block_transformer(transformer.clone());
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
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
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
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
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
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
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
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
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
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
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

// ---------------------------------------------------------------------------
// Blocks stored through a transformer
// ---------------------------------------------------------------------------

/// Every list of a file written with `transformer` under the id `id`.
fn read_transformed(
    bytes: &[u8],
    id: &str,
    transformer: &BlockTransformerRef,
) -> syncbase_core::Result<Vec<(PostingKey, Vec<Posting>)>> {
    IndexBytes::open_with(bytes, index_object_key(id), transformer)?.read_all()
}

proptest! {
    #![proptest_config(cfg(64))]

    /// A file written through a keyed transformer holds the same lists,
    /// with every block and the footer stored once (after compression:
    /// `OVERHEAD` bytes longer each, the same blocks compressed), and reads
    /// only through the same key under the same object key.
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn transformed_files_round_trip(
        block_size in prop::sample::select(vec![1usize, 64, 256, 2048, 32 * 1024]),
        key in 1u8..=255,
    ) {
        let t = aead(key);
        let plain = sample_file(block_size);
        let bytes = sample_file_with(block_size, "s", &t);
        let want = IndexBytes::open(&plain).unwrap().read_all().unwrap();
        prop_assert_eq!(&read_transformed(&bytes, "s", &t).unwrap(), &want);

        let plain_file = IndexBytes::open(&plain).unwrap();
        let file = IndexBytes::open_with(&bytes, index_object_key("s"), &t).unwrap();
        let (blocks, plain_blocks) = (&file.footer().blocks, &plain_file.footer().blocks);
        prop_assert_eq!(blocks.len(), plain_blocks.len());
        for (b, p) in blocks.iter().zip(plain_blocks) {
            prop_assert_eq!(b.len as usize, p.len as usize + OVERHEAD);
            prop_assert_eq!((b.compressed, b.posting_count, &b.first_key, &b.last_key), (p.compressed, p.posting_count, &p.first_key, &p.last_key));
        }
        prop_assert_eq!(bytes.len(), plain.len() + OVERHEAD * (blocks.len() + 1));

        // The range-read path, list by list.
        let store = MemoryObjectStore::new();
        store.put(&index_object_key("s"), bytes.clone()).unwrap();
        let ranged = StoreIndex::open_with(&store, index_object_key("s"), &t).unwrap();
        for (k, ps) in &want {
            prop_assert_eq!(&ranged.read_list(k).unwrap(), ps);
            prop_assert_eq!(ranged.list_count(k).unwrap(), Some(ps.len() as u64));
        }

        // Not without the key, not with another key, not under another key.
        prop_assert!(read_everything(&bytes).is_err());
        prop_assert!(is_transform_error(&read_transformed(&bytes, "s", &aead(key.wrapping_add(1).max(1)))));
        prop_assert!(is_transform_error(&read_transformed(&bytes, "other", &t)));
        store.put("elsewhere", bytes.clone()).unwrap();
        prop_assert!(is_transform_error(&StoreIndex::open_with(&store, "elsewhere", &t).map(|_| ())));
    }

    /// Any change to the stored bytes of a transformed file is rejected by
    /// the transformer even when the CRC32 guarding those bytes is
    /// recomputed.
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn transformed_files_reject_every_mutation_with_fixed_checksums(
        at in any::<prop::sample::Index>(),
        flip in 1u8..=255,
        block_size in prop::sample::select(vec![64usize, 2048]),
    ) {
        let t = aead(9);
        let object = index_object_key("s");
        let bytes = sample_file_with(block_size, "s", &t);
        let file = IndexBytes::open_with(&bytes, object.clone(), &t).unwrap();
        let i = 8 + at.index(bytes.len() - 8 - INDEX_TRAILER_LEN);
        let mut bad = bytes.clone();
        bad[i] ^= flip;
        let range = |offset: u64, len: u32| offset as usize..offset as usize + len as usize;
        match file.footer().blocks.iter().find(|b| range(b.offset, b.len).contains(&i)) {
            Some(b) => {
                let stored = &bad[range(b.offset, b.len)];
                let mut entry = b.clone();
                entry.crc32 = crc32fast::hash(stored);
                prop_assert!(is_transform_error(&IndexReader::decode_block_with(stored, &entry, &object, &t)));
                prop_assert!(IndexReader::decode_block_with(&bytes[range(b.offset, b.len)], b, &object, &t).is_ok());
            }
            None => {
                let mut trailer = IndexReader::decode_trailer(&bytes[bytes.len() - INDEX_TRAILER_LEN..]).unwrap();
                let at = range(trailer.footer_offset, trailer.footer_len);
                prop_assert!(at.contains(&i));
                trailer.footer_crc32 = crc32fast::hash(&bad[at.clone()]);
                prop_assert!(is_transform_error(&IndexReader::decode_footer_with(&bad[at], &trailer, &object, &t)));
            }
        }
    }
}

/// Stored blocks are bound to their offset, their object and their kind: a
/// block presented at another place fails authentication although its
/// bytes are intact and the checksum the reader is given matches them.
#[test]
fn transformed_blocks_are_bound_to_their_place() {
    let t = aead(3);
    let object = index_object_key("s");
    let bytes = sample_file_with(64, "s", &t);
    let file = IndexBytes::open_with(&bytes, object.clone(), &t).unwrap();
    let blocks = &file.footer().blocks;
    assert!(blocks.len() > 3);
    let stored = |i: usize| file.block_bytes(i).unwrap();
    // The entry of block `at`, describing the bytes of block `from`.
    let entry_for = |at: usize, from: usize| BlockEntry {
        len: blocks[from].len,
        crc32: blocks[from].crc32,
        compressed: blocks[from].compressed,
        ..blocks[at].clone()
    };

    // Another block of the same file at this block's offset.
    for (at, from) in [(0, 1), (1, 0), (2, 3)] {
        let r = IndexReader::decode_block_with(&stored(from), &entry_for(at, from), &object, &t);
        assert!(is_transform_error(&r), "block {from} accepted at the offset of block {at}");
    }
    // The same block of another file (same lists, so the same offsets).
    let other = sample_file_with(64, "t", &t);
    let other_file = IndexBytes::open_with(&other, index_object_key("t"), &t).unwrap();
    assert_eq!(other_file.footer().blocks[1].offset, blocks[1].offset);
    let foreign = other_file.block_bytes(1).unwrap();
    let entry = BlockEntry { crc32: crc32fast::hash(&foreign), ..blocks[1].clone() };
    assert!(is_transform_error(&IndexReader::decode_block_with(&foreign, &entry, &object, &t)));
    assert!(IndexReader::decode_block_with(&foreign, &other_file.footer().blocks[1], &index_object_key("t"), &t).is_ok());
    // A whole file under another file's key.
    assert!(is_transform_error(&read_transformed(&other, "s", &t)));

    // Without the binding the cipher itself accepts a moved block (only the
    // check against the footer entry is left to notice): the associated
    // data is what detects the move.
    let unbound: BlockTransformerRef = AeadBlockTransformer::without_context([3; 32]).into();
    let loose = sample_file_with(64, "s", &unbound);
    let loose_file = IndexBytes::open_with(&loose, object.clone(), &unbound).unwrap();
    let lb = &loose_file.footer().blocks;
    let moved = BlockEntry { len: lb[1].len, crc32: lb[1].crc32, compressed: lb[1].compressed, ..lb[0].clone() };
    let r = IndexReader::decode_block_with(&loose_file.block_bytes(1).unwrap(), &moved, &object, &unbound);
    assert!(r.is_err() && !is_transform_error(&r));
    assert_eq!(read_transformed(&loose, "anywhere", &unbound).unwrap().len(), 6);
}
