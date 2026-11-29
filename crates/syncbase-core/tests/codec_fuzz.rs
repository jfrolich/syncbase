//! Round-trip and hostile-input tests for every binary codec: `SBSEG001`
//! segments (multi-block, LZ4, posting lists, v4 row fields), `SBW1` wire
//! frames, `RowState`, `CrdtFieldState`, and `Value`.
//!
//! Hostile inputs must never panic or allocate from untrusted length prefixes,
//! and CRC32 must reject every single-bit flip in footer, data, and posting
//! blocks.

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::segment::TRAILER_LEN;
use syncbase_core::wire::{decode_wire, encode_wire, WireValue};
use syncbase_core::{
    extract_posting_keys, CrdtFieldState, FieldEntry, FieldSchema, FieldType, FieldValue,
    IndexSchema, LoadStrategy, MemoryObjectStore, ModelSchema, ObjectStore, PostingKey, Result,
    RowKey, RowState, SchemaDescriptor, SegmentBuilder, SegmentFooter, SegmentReader, Value,
};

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

fn schema() -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    for model in ["Issue", "Team"] {
        s.add_model(ModelSchema {
            name: model.into(),
            load_strategy: LoadStrategy::Partial,
            fields: vec![
                FieldSchema {
                    name: "teamId".into(),
                    field_type: FieldType::String,
                    indexed: true,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
                FieldSchema {
                    name: "status".into(),
                    field_type: FieldType::String,
                    indexed: true,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
            ],
            indexes: vec![IndexSchema {
                name: "team_status".into(),
                fields: vec!["teamId".into(), "status".into()],
            }],
            allowed_sync_group_prefixes: vec![],
        });
    }
    s
}

// ---------------------------------------------------------------------------
// Generators
// ---------------------------------------------------------------------------

fn arb_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(Value::I64),
        any::<f64>()
            .prop_filter("NaN != NaN", |f| !f.is_nan())
            .prop_map(Value::F64),
        ".{0,12}".prop_map(Value::String),
        prop::collection::vec(any::<u8>(), 0..24).prop_map(Value::Bytes),
        "[{}\\[\\]0-9,\":a-z]{0,12}".prop_map(Value::Json),
    ]
}

fn arb_crdt() -> impl Strategy<Value = CrdtFieldState> {
    (
        prop::collection::vec(any::<u8>(), 0..16),
        any::<u64>(),
        prop::collection::vec((any::<u64>(), prop::collection::vec(any::<u8>(), 0..8)), 0..4),
    )
        .prop_map(|(checkpoint, checkpoint_covered_seq, updates)| CrdtFieldState {
            checkpoint,
            checkpoint_covered_seq,
            updates,
        })
}

fn arb_row() -> impl Strategy<Value = RowState> {
    (
        any::<u64>(),
        any::<u64>(),
        prop::option::of(any::<u64>()),
        any::<u64>(),
        prop::collection::btree_set("team:[a-c]", 0..3),
        prop::collection::btree_map(
            prop_oneof![
                Just("teamId".to_string()),
                Just("status".to_string()),
                "[a-z]{1,6}"
            ],
            (
                any::<u64>(),
                prop_oneof![
                    3 => arb_value().prop_map(FieldValue::Scalar),
                    1 => arb_crdt().prop_map(FieldValue::Crdt),
                ],
            ),
            0..5,
        ),
    )
        .prop_map(|(updated_seq, recreated_seq, deleted_at, sync_groups_seq, sync_groups, fields)| {
            RowState {
                fields: fields
                    .into_iter()
                    .map(|(k, (seq, value))| (k, FieldEntry { seq, value }))
                    .collect(),
                deleted_at,
                sync_groups,
                updated_seq,
                recreated_seq,
                sync_groups_seq,
            }
        })
}

fn arb_rows() -> impl Strategy<Value = BTreeMap<RowKey, RowState>> {
    prop::collection::btree_map(
        (prop_oneof![Just("Issue"), Just("Team")], "[a-z0-9]{1,10}")
            .prop_map(|(m, id)| RowKey::new(m, id)),
        arb_row(),
        0..60,
    )
}

fn arb_wire() -> impl Strategy<Value = WireValue> {
    let leaf = prop_oneof![
        Just(WireValue::Null),
        Just(WireValue::Undefined),
        any::<bool>().prop_map(WireValue::Bool),
        any::<i32>().prop_map(WireValue::Int),
        any::<f64>()
            .prop_filter("NaN != NaN", |f| !f.is_nan())
            .prop_map(WireValue::Float),
        ".{0,10}".prop_map(WireValue::String),
        prop::collection::vec(any::<u8>(), 0..16).prop_map(WireValue::Bytes),
    ];
    leaf.prop_recursive(4, 48, 6, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..6).prop_map(WireValue::Array),
            // The encoder drops `undefined` object entries (like JSON / TS).
            prop::collection::vec(
                (
                    ".{0,6}",
                    inner.prop_filter("undefined entries are dropped", |v| {
                        !matches!(v, WireValue::Undefined)
                    })
                ),
                0..6
            )
            .prop_map(WireValue::Object),
        ]
    })
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn enc<T>(v: &T, f: impl Fn(&T, &mut BinWriter)) -> Vec<u8> {
    let mut w = BinWriter::new();
    f(v, &mut w);
    w.into_bytes()
}

fn store_with(bytes: &[u8]) -> MemoryObjectStore {
    let store = MemoryObjectStore::new();
    store.put("s", bytes.to_vec()).unwrap();
    store
}

/// Read and verify everything in a segment: footer, every data block, and
/// every posting block. Any corruption surfaces as `Err`.
type WholeSegment = (SegmentFooter, Vec<(RowKey, RowState)>, Vec<(PostingKey, Vec<RowKey>)>);

fn read_whole_segment(bytes: &[u8]) -> Result<WholeSegment> {
    let store = store_with(bytes);
    let footer = SegmentReader::read_footer(&store, "s")?;
    let mut rows = Vec::new();
    for b in &footer.data_blocks {
        rows.extend(SegmentReader::read_data_block(&store, "s", b, footer.version)?);
    }
    let mut postings = Vec::new();
    for p in &footer.posting_blocks {
        let raw = store.get_range("s", p.offset, p.len as usize)?;
        postings.extend(SegmentReader::decode_posting_block_checked(
            &raw,
            p.crc32,
            p.compressed,
        )?);
    }
    Ok((footer, rows, postings))
}

/// Expected posting lists for live rows, computed independently of the builder.
fn expected_postings(
    rows: &BTreeMap<RowKey, RowState>,
    schema: &SchemaDescriptor,
) -> BTreeMap<PostingKey, Vec<RowKey>> {
    let mut out: BTreeMap<PostingKey, Vec<RowKey>> = BTreeMap::new();
    for (k, r) in rows {
        for pk in extract_posting_keys(k, r, schema) {
            out.entry(pk).or_default().push(k.clone());
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Round trips
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(cfg(128))]

    #[test]
    fn value_round_trips(v in arb_value()) {
        let bytes = enc(&v, Value::encode);
        let mut r = BinReader::new(&bytes);
        prop_assert_eq!(Value::decode(&mut r).unwrap(), v);
        prop_assert_eq!(r.remaining(), 0);
    }

    #[test]
    fn crdt_state_round_trips(c in arb_crdt()) {
        let bytes = enc(&c, CrdtFieldState::encode);
        let mut r = BinReader::new(&bytes);
        prop_assert_eq!(CrdtFieldState::decode(&mut r).unwrap(), c);
        prop_assert_eq!(r.remaining(), 0);
    }

    #[test]
    fn row_state_round_trips(row in arb_row()) {
        let bytes = enc(&row, RowState::encode);
        let mut r = BinReader::new(&bytes);
        let back = RowState::decode(&mut r).unwrap();
        prop_assert_eq!(r.remaining(), 0);
        prop_assert_eq!(enc(&back, RowState::encode), bytes);
    }

    #[test]
    fn wire_round_trips(v in arb_wire()) {
        let bytes = encode_wire(&v);
        prop_assert_eq!(encode_wire(&decode_wire(&bytes).unwrap()), bytes);
    }

    #[test]
    fn segment_round_trips_with_postings(rows in arb_rows(), block in 512usize..4096) {
        let schema = schema();
        let (bytes, meta) = SegmentBuilder::new(block).build("s", 0, &rows, &schema);
        prop_assert_eq!(meta.row_count, rows.len() as u64);
        let (footer, decoded, postings) = read_whole_segment(&bytes).unwrap();
        prop_assert_eq!(footer.version, syncbase_core::SEGMENT_VERSION);
        let decoded_bytes: Vec<Vec<u8>> = decoded
            .iter()
            .map(|(k, r)| [enc(k, RowKey::encode), enc(r, RowState::encode)].concat())
            .collect();
        let expected_bytes: Vec<Vec<u8>> = rows
            .iter()
            .map(|(k, r)| [enc(k, RowKey::encode), enc(r, RowState::encode)].concat())
            .collect();
        prop_assert_eq!(decoded_bytes, expected_bytes);

        let expected = expected_postings(&rows, &schema);
        let got: BTreeMap<PostingKey, Vec<RowKey>> = postings.into_iter().collect();
        prop_assert_eq!(&got, &expected);
        let store = store_with(&bytes);
        for (pk, keys) in &expected {
            prop_assert_eq!(&SegmentReader::scan_posting(&store, "s", &footer, pk).unwrap(), keys);
        }
        for (k, r) in rows.iter().take(8) {
            let got = SegmentReader::get(&store, "s", &footer, k).unwrap().unwrap();
            prop_assert_eq!(enc(&got, RowState::encode), enc(r, RowState::encode));
        }
        let groups: BTreeSet<String> =
            rows.values().filter(|r| !r.is_deleted()).flat_map(|r| r.sync_groups.clone()).collect();
        prop_assert_eq!(footer.sync_groups, groups.into_iter().collect::<Vec<_>>());
    }
}

// ---------------------------------------------------------------------------
// Hostile inputs
// ---------------------------------------------------------------------------

/// Feed bytes to every decoder; any result is fine as long as nothing panics.
fn decode_everything(bytes: &[u8]) {
    let _ = Value::decode(&mut BinReader::new(bytes));
    let _ = CrdtFieldState::decode(&mut BinReader::new(bytes));
    let _ = RowState::decode(&mut BinReader::new(bytes));
    for v in 1..=4 {
        let _ = RowState::decode_versioned(&mut BinReader::new(bytes), v);
    }
    let _ = RowKey::decode(&mut BinReader::new(bytes));
    let _ = SegmentFooter::decode(bytes);
    let crc = crc32fast::hash(bytes);
    let _ = SegmentReader::decode_footer_checked(bytes, crc);
    for compressed in [false, true] {
        let _ = SegmentReader::decode_data_block_checked(bytes, crc, compressed);
        let _ = SegmentReader::decode_posting_block_checked(bytes, crc, compressed);
        for v in 0..=5 {
            let _ = SegmentReader::decode_data_block_checked_versioned(bytes, crc, compressed, v);
        }
    }
    if bytes.len() >= TRAILER_LEN {
        let _ = SegmentReader::decode_trailer(&bytes[bytes.len() - TRAILER_LEN..]);
    }
    let _ = SegmentReader::decode_trailer(bytes);
    let _ = read_whole_segment(bytes);
    let _ = decode_wire(bytes);
    let mut framed = syncbase_core::SBW1_MAGIC.to_vec();
    framed.extend_from_slice(bytes);
    let _ = decode_wire(&framed);
}

proptest! {
    #![proptest_config(cfg(128))]

    #[test]
    fn arbitrary_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        decode_everything(&bytes);
    }

    #[test]
    fn mutated_valid_encodings_never_panic(
        row in arb_row(),
        wire in arb_wire(),
        edits in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..6),
    ) {
        for mut bytes in [enc(&row, RowState::encode), encode_wire(&wire)] {
            for (idx, b) in &edits {
                let i = idx.index(bytes.len().max(1));
                if i < bytes.len() {
                    bytes[i] = *b;
                }
            }
            decode_everything(&bytes);
        }
    }

    #[test]
    fn truncated_segments_never_panic(rows in arb_rows().prop_map(|r| r.into_iter().take(12).collect::<BTreeMap<_, _>>())) {
        let (bytes, _) = SegmentBuilder::new(512).build("s", 0, &rows, &schema());
        for len in 0..bytes.len() {
            let truncated = &bytes[..len];
            if len % 64 == 0 {
                decode_everything(truncated);
            }
            // A strict prefix loses the trailer, so it must never read cleanly
            // into the same rows.
            if let Ok((_, decoded, _)) = read_whole_segment(truncated) {
                prop_assert_ne!(decoded.len(), rows.len());
            }
        }
    }
}

#[test]
fn crc_catches_every_single_bit_flip_in_footer_data_and_posting_blocks() {
    let mut rows = BTreeMap::new();
    for i in 0..40u64 {
        let mut row = RowState {
            updated_seq: i + 1,
            recreated_seq: i,
            sync_groups_seq: i,
            ..Default::default()
        };
        row.fields.insert(
            "teamId".into(),
            FieldEntry {
                seq: i,
                value: FieldValue::Scalar(Value::String(format!("team-{}", i % 3))),
            },
        );
        row.fields.insert(
            "body".into(),
            FieldEntry {
                seq: i,
                value: FieldValue::Crdt(CrdtFieldState {
                    checkpoint: vec![i as u8; 4],
                    checkpoint_covered_seq: i,
                    updates: vec![(i + 1, vec![1, 2, 3])],
                }),
            },
        );
        row.sync_groups.insert(format!("team:{}", i % 2));
        rows.insert(RowKey::new("Issue", format!("issue-{i:03}")), row);
    }
    let (bytes, _) = SegmentBuilder::new(512).build("s", 0, &rows, &schema());
    let (footer, _, _) = read_whole_segment(&bytes).unwrap();
    assert!(footer.data_blocks.len() > 1);
    assert!(footer.data_blocks.iter().any(|b| b.compressed));
    assert!(!footer.posting_blocks.is_empty());

    // Everything between the leading magic and the trailer is CRC-protected.
    let protected = 8..bytes.len() - TRAILER_LEN;
    let mut flips = 0;
    for byte in protected {
        for bit in 0..8 {
            let mut corrupted = bytes.clone();
            corrupted[byte] ^= 1 << bit;
            assert!(
                read_whole_segment(&corrupted).is_err(),
                "undetected bit flip at byte {byte} bit {bit}"
            );
            flips += 1;
        }
    }
    assert!(flips > 1000);
}

#[test]
fn crafted_huge_length_headers_fail_fast() {
    let max = u32::MAX.to_le_bytes();

    // Value::String / Bytes with a u32::MAX length.
    for tag in [4u8, 5, 6] {
        let bytes = [&[tag][..], &max].concat();
        assert!(Value::decode(&mut BinReader::new(&bytes)).is_err());
    }
    // CrdtFieldState: huge checkpoint, then huge update count.
    let bytes = [&0u64.to_le_bytes()[..], &max].concat();
    assert!(CrdtFieldState::decode(&mut BinReader::new(&bytes)).is_err());
    let bytes = [&0u64.to_le_bytes()[..], &0u32.to_le_bytes(), &max].concat();
    assert!(CrdtFieldState::decode(&mut BinReader::new(&bytes)).is_err());
    // RowState: huge sync-group count, huge field count (v4 and v3 layouts).
    let head_v4 = [&1u64.to_le_bytes()[..], &[0u8], &0u64.to_le_bytes(), &0u64.to_le_bytes()].concat();
    assert!(RowState::decode(&mut BinReader::new(&[&head_v4[..], &max].concat())).is_err());
    assert!(RowState::decode(&mut BinReader::new(&[&head_v4[..], &0u32.to_le_bytes(), &max].concat())).is_err());
    let head_v3 = [&1u64.to_le_bytes()[..], &[0u8]].concat();
    assert!(RowState::decode_versioned(&mut BinReader::new(&[&head_v3[..], &max].concat()), 3).is_err());

    // Footer with u32::MAX data blocks / posting blocks / sync groups.
    let fhead = [&4u32.to_le_bytes()[..], &[0u8; 24]].concat();
    for prefix in [
        fhead.clone(),
        [&fhead[..], &0u32.to_le_bytes()].concat(),
        [&fhead[..], &0u32.to_le_bytes(), &0u32.to_le_bytes()].concat(),
    ] {
        let bytes = [&prefix[..], &max].concat();
        assert!(SegmentFooter::decode(&bytes).is_err());
        assert!(SegmentReader::decode_footer_checked(&bytes, crc32fast::hash(&bytes)).is_err());
    }

    // Data / posting blocks claiming u32::MAX entries, and a posting entry
    // claiming u32::MAX row keys.
    for bytes in [max.to_vec(), [&1u32.to_le_bytes()[..], &[0u8; 12], &max].concat()] {
        let crc = crc32fast::hash(&bytes);
        assert!(SegmentReader::decode_data_block_checked(&bytes, crc, false).is_err());
        assert!(SegmentReader::decode_posting_block_checked(&bytes, crc, false).is_err());
    }
    // LZ4 block claiming a 4 GiB decompressed size.
    let bytes = [&max[..], &[0u8; 8]].concat();
    let crc = crc32fast::hash(&bytes);
    assert!(SegmentReader::decode_data_block_checked(&bytes, crc, true).is_err());

    // Trailer pointing at a u32::MAX-long footer / u64::MAX offset.
    let (valid, _) = SegmentBuilder::default().build("s", 0, &BTreeMap::new(), &schema());
    for (offset, len) in [(8u64, u32::MAX), (u64::MAX, 16), (u64::MAX - 4, u32::MAX)] {
        let mut bad = valid.clone();
        let t = bad.len() - TRAILER_LEN;
        bad[t..t + 8].copy_from_slice(&offset.to_le_bytes());
        bad[t + 8..t + 12].copy_from_slice(&len.to_le_bytes());
        assert!(SegmentReader::decode_trailer(&bad[t..]).is_ok());
        assert!(SegmentReader::read_footer(&store_with(&bad), "s").is_err());
    }

    // SBW1 varint lengths of u32::MAX for strings, bytes, arrays, objects.
    for tag in [0x06u8, 0x07, 0x08, 0x09] {
        let bytes = [&syncbase_core::SBW1_MAGIC[..], &[tag, 0xff, 0xff, 0xff, 0xff, 0x0f]].concat();
        assert!(decode_wire(&bytes).is_err());
    }
    // Deeply nested SBW1 arrays are rejected instead of overflowing the stack.
    let mut deep = syncbase_core::SBW1_MAGIC.to_vec();
    deep.extend(std::iter::repeat_n([0x08u8, 0x01], 100_000).flatten());
    assert!(decode_wire(&deep).is_err());
}
