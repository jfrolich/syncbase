//! Round-trip and hostile-input tests for every binary codec: `SBSEG001`
//! segments (multi-block, LZ4, v8 prefix-compressed row keys, row fields and
//! document ids, blocks stored through a `BlockTransformer`; older versions
//! rejected), `SBW1` wire frames, `RowState`, `CrdtFieldState`, and `Value`.
//!
//! Hostile inputs must never panic or allocate from untrusted length prefixes,
//! and CRC32 must reject every single-bit flip in footer, data, and posting
//! blocks.

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::segment::TRAILER_LEN;
use syncbase_core::SEGMENT_VERSION;
use syncbase_core::wire::{decode_wire, encode_wire, WireValue};
use syncbase_core::{
    CrdtFieldState, FieldEntry, FieldSchema, FieldType, FieldValue,
    IndexSchema, LoadStrategy, MemoryObjectStore, ModelSchema, ObjectStore, Result,
    RowBytes, RowKey, RowState, SchemaDescriptor, SegmentBuilder, SegmentFooter, SegmentReader, Value,
};

#[path = "common/aead.rs"]
mod aead;
use aead::{aead, is_transform_error, OVERHEAD};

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
        any::<bool>(),
        prop::option::of(prop_oneof![Just("p1".to_string()), "[a-z]{0,4}"]),
    )
        .prop_map(|(updated_seq, recreated_seq, deleted_at, sync_groups_seq, sync_groups, fields, incomplete, partition)| {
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
                incomplete,
                partition,
                field_stream_fence: Default::default(),
            }
        })
}

/// Keys that exercise prefix compression: models that are prefixes of each
/// other, ids that are empty, prefixes of each other, cluster under a few
/// stems or share part of a multi-byte character, and uniform ids.
fn arb_key() -> impl Strategy<Value = RowKey> {
    (
        prop_oneof![Just("Issue"), Just("IssueComment"), Just("Team"), Just("Équipe")],
        prop_oneof![
            "[a-z0-9]{1,10}",
            "(|a|ab|abc|issue-|é|éa|日本|日本語)[a-cé本0-9]{0,5}",
            "[0-9a-f]{8}-[0-9a-f]{4}",
        ],
    )
        .prop_map(|(m, id)| RowKey::new(m, id))
}

fn arb_rows() -> impl Strategy<Value = BTreeMap<RowKey, RowState>> {
    prop::collection::btree_map(arb_key(), arb_row(), 0..60)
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

/// Read and verify everything in a segment: footer and every data block.
/// Any corruption surfaces as `Err`.
type WholeSegment = (SegmentFooter, Vec<(RowKey, RowState)>);

fn read_whole_segment(bytes: &[u8]) -> Result<WholeSegment> {
    let store = store_with(bytes);
    let footer = SegmentReader::read_footer(&store, "s")?;
    let mut rows = Vec::new();
    for b in &footer.data_blocks {
        rows.extend(SegmentReader::read_data_block(&store, "s", b, footer.version)?);
    }
    Ok((footer, rows))
}

/// Sync groups of live rows, computed independently of the builder.
fn expected_sync_groups(rows: &BTreeMap<RowKey, RowState>) -> Vec<String> {
    let groups: std::collections::BTreeSet<String> = rows
        .values()
        .filter(|r| !r.is_deleted())
        .flat_map(|r| r.sync_groups.iter().cloned())
        .collect();
    groups.into_iter().collect()
}

// ---------------------------------------------------------------------------
// Round trips
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(cfg(128))]

    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn value_round_trips(v in arb_value()) {
        let bytes = enc(&v, Value::encode);
        let mut r = BinReader::new(&bytes);
        prop_assert_eq!(Value::decode(&mut r).unwrap(), v);
        prop_assert_eq!(r.remaining(), 0);
    }

    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn crdt_state_round_trips(c in arb_crdt()) {
        let bytes = enc(&c, CrdtFieldState::encode);
        let mut r = BinReader::new(&bytes);
        prop_assert_eq!(CrdtFieldState::decode(&mut r).unwrap(), c);
        prop_assert_eq!(r.remaining(), 0);
    }

    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn row_state_round_trips(row in arb_row()) {
        let bytes = enc(&row, RowState::encode);
        let mut r = BinReader::new(&bytes);
        let back = RowState::decode(&mut r).unwrap();
        prop_assert_eq!(r.remaining(), 0);
        prop_assert_eq!(enc(&back, RowState::encode), bytes);
    }

    /// A memtable row kept encoded (RFC 0004 section 10.11) answers
    /// liveness and scalar field reads from its bytes exactly as the
    /// decoded row does.
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn row_bytes_read_like_the_decoded_row(row in arb_row(), probe in prop_oneof![Just("teamId".to_string()), Just("status".to_string()), "[a-z]{1,6}"], pick in any::<u8>()) {
        let bytes = RowBytes::encode(&row);
        prop_assert_eq!(&bytes.decode(), &row);
        prop_assert_eq!(bytes.is_deleted(), row.is_deleted());
        // A reader's sync filter (which rows a query may show): some of the row's groups, or none.
        let filter = syncbase_core::protocol::SyncFilter {
            sync_groups: row.sync_groups.iter().enumerate().filter(|(i, _)| pick >> (i % 8) & 1 == 1).map(|(_, g)| g.clone()).collect(),
            subscriptions: Default::default(),
        };
        prop_assert_eq!(bytes.allows_sync_groups(&filter), filter.allows_sync_groups(&row.sync_groups));
        prop_assert_eq!(bytes.scalar_field(&probe), row.scalar_field(&probe).cloned());
        for name in row.fields.keys() {
            prop_assert_eq!(bytes.scalar_field(name), row.scalar_field(name).cloned());
        }
    }

    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn wire_round_trips(v in arb_wire()) {
        let bytes = encode_wire(&v);
        prop_assert_eq!(encode_wire(&decode_wire(&bytes).unwrap()), bytes);
    }

    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn segment_round_trips(rows in arb_rows(), block in 512usize..4096) {
        let schema = schema();
        let (bytes, meta) = SegmentBuilder::new(block).build("s", 0, &rows, &schema);
        prop_assert_eq!(meta.row_count, rows.len() as u64);
        let (footer, decoded) = read_whole_segment(&bytes).unwrap();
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

        prop_assert_eq!(&footer.sync_groups, &expected_sync_groups(&rows));
        let store = store_with(&bytes);
        for (k, r) in rows.iter().take(8) {
            let got = SegmentReader::get(&store, "s", &footer, k).unwrap().unwrap();
            prop_assert_eq!(enc(&got, RowState::encode), enc(r, RowState::encode));
        }
        let groups: BTreeSet<String> =
            rows.values().filter(|r| !r.is_deleted()).flat_map(|r| r.sync_groups.clone()).collect();
        prop_assert_eq!(footer.sync_groups, groups.into_iter().collect::<Vec<_>>());
    }
}

/// A row key as a v8 data block stores it after `prev`, the previous row of
/// the block: `varint 0, model, id` when the model starts, else
/// `varint shared + 1, rest of the id`, strings as `varint len, bytes`.
/// Written from the format description, independently of the builder.
fn write_block_key(w: &mut BinWriter, prev: Option<&RowKey>, key: &RowKey) {
    let var_bytes = |w: &mut BinWriter, b: &[u8]| {
        w.write_varint(b.len() as u64);
        w.write_raw(b);
    };
    match prev.filter(|p| p.model == key.model) {
        None => {
            w.write_varint(0);
            var_bytes(w, key.model.as_bytes());
            var_bytes(w, key.id.as_bytes());
        }
        Some(p) => {
            let (a, b) = (p.id.as_bytes(), key.id.as_bytes());
            let mut shared = 0;
            while shared < a.len() && shared < b.len() && a[shared] == b[shared] {
                shared += 1;
            }
            w.write_varint(shared as u64 + 1);
            var_bytes(w, &b[shared..]);
        }
    }
}

fn write_doc_id(w: &mut BinWriter, id: Option<u64>) {
    match id {
        None => w.write_u8(0),
        Some(id) => {
            w.write_u8(1);
            w.write_varint(id);
        }
    }
}

/// Raw (uncompressed) data block bytes in the v8 layout, with the
/// document ids.
fn raw_data_block(rows: &[(RowKey, RowState, Option<u64>)]) -> Vec<u8> {
    let mut w = BinWriter::new();
    w.write_u32(rows.len() as u32);
    let mut prev = None;
    for (k, r, id) in rows {
        write_block_key(&mut w, prev, k);
        r.encode(&mut w);
        write_doc_id(&mut w, *id);
        prev = Some(k);
    }
    w.into_bytes()
}

/// The data blocks of a segment written without a transformer, as encoded
/// (LZ4 undone).
fn raw_blocks(bytes: &[u8]) -> Vec<Vec<u8>> {
    let footer = SegmentReader::read_footer(&store_with(bytes), "s").unwrap();
    footer
        .data_blocks
        .iter()
        .map(|b| {
            let stored = &bytes[b.offset as usize..(b.offset + u64::from(b.len)) as usize];
            assert_eq!(crc32fast::hash(stored), b.crc32);
            if b.compressed {
                lz4_flex::block::decompress_size_prepended(stored).unwrap()
            } else {
                stored.to_vec()
            }
        })
        .collect()
}

fn decode_raw(raw: &[u8]) -> Result<Vec<(RowKey, RowState, Option<u64>)>> {
    SegmentReader::decode_data_block_with_doc_ids(raw, crc32fast::hash(raw), false, SEGMENT_VERSION)
}

fn arb_doc_ids(rows: &BTreeMap<RowKey, RowState>) -> impl Strategy<Value = BTreeMap<RowKey, u64>> {
    let keys: Vec<RowKey> = rows.keys().cloned().collect();
    let n = keys.len();
    prop::collection::vec(
        prop::option::of(prop_oneof![0u64..300, Just(u64::MAX), any::<u64>()]),
        n..=n,
    )
    .prop_map(move |ids| {
        keys.iter()
            .zip(ids)
            .filter_map(|(k, id)| id.map(|id| (k.clone(), id)))
            .collect()
    })
}

proptest! {
    #![proptest_config(cfg(128))]

    /// v6+ stores the optional document id next to each row; every read path
    /// returns it, and the row itself is unchanged.
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn v6_document_ids_round_trip(
        (rows, ids) in arb_rows().prop_flat_map(|rows| { let ids = arb_doc_ids(&rows); (Just(rows), ids) }),
        block in 512usize..4096,
    ) {
        let (bytes, _) = SegmentBuilder::new(block).build_with_doc_ids("s", 0, &rows, &ids, &schema());
        let store = store_with(&bytes);
        let footer = SegmentReader::read_footer(&store, "s").unwrap();
        prop_assert_eq!(footer.version, syncbase_core::SEGMENT_VERSION);
        let got: Vec<(RowKey, RowState, Option<u64>)> =
            SegmentReader::iter_rows_with_doc_ids(&store, "s".into(), footer.clone()).map(|r| r.unwrap()).collect();
        prop_assert_eq!(got.len(), rows.len());
        for ((k, r, id), (ek, er)) in got.iter().zip(&rows) {
            prop_assert_eq!(k, ek);
            prop_assert_eq!(enc(r, RowState::encode), enc(er, RowState::encode));
            prop_assert_eq!(*id, ids.get(k).copied());
        }
        for (k, _) in rows.iter().take(8) {
            let (_, id) = SegmentReader::get_with_doc_id(&store, "s", &footer, k).unwrap().unwrap();
            prop_assert_eq!(id, ids.get(k).copied());
        }
        // The id never leaks into the row-only paths.
        let (_, plain) = read_whole_segment(&bytes).unwrap();
        prop_assert_eq!(plain.len(), rows.len());
    }

    /// The raw v8 data block layout decodes with its keys and document ids;
    /// read as an older version it is rejected.
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn raw_v8_data_blocks_decode_with_ids_and_older_versions_are_rejected(
        (rows, ids) in arb_rows().prop_flat_map(|rows| { let ids = arb_doc_ids(&rows); (Just(rows), ids) }),
    ) {
        let triples: Vec<(RowKey, RowState, Option<u64>)> =
            rows.iter().map(|(k, r)| (k.clone(), r.clone(), ids.get(k).copied())).collect();
        let v8 = raw_data_block(&triples);
        let crc = crc32fast::hash(&v8);
        let got = SegmentReader::decode_data_block_with_doc_ids(&v8, crc, false, SEGMENT_VERSION).unwrap();
        let got_keys: Vec<&RowKey> = got.iter().map(|(k, _, _)| k).collect();
        prop_assert_eq!(got_keys, rows.keys().collect::<Vec<_>>());
        let got_ids: Vec<Option<u64>> = got.iter().map(|(_, _, id)| *id).collect();
        let want_ids: Vec<Option<u64>> = triples.iter().map(|(_, _, id)| *id).collect();
        prop_assert_eq!(got_ids, want_ids);
        for v in 0..SEGMENT_VERSION {
            prop_assert!(SegmentReader::decode_data_block_with_doc_ids(&v8, crc, false, v).is_err());
        }
    }

    /// The builder writes exactly the v8 layout: every block equals the
    /// independent encoding of its rows, its first key whole (so each block
    /// decodes by itself) and every other key as the longest shared prefix
    /// allows.
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn data_blocks_are_the_prefix_compressed_layout_byte_for_byte(
        (rows, ids) in arb_rows().prop_flat_map(|rows| { let ids = arb_doc_ids(&rows); (Just(rows), ids) }),
        block in prop_oneof![512usize..4096, Just(1usize << 20)],
    ) {
        let (bytes, _) = SegmentBuilder::new(block).build_with_doc_ids("s", 0, &rows, &ids, &schema());
        let mut left: Vec<(RowKey, RowState, Option<u64>)> =
            rows.iter().map(|(k, r)| (k.clone(), r.clone(), ids.get(k).copied())).collect();
        let blocks = raw_blocks(&bytes);
        if block == 1 << 20 {
            prop_assert!(blocks.len() <= 1);
        }
        for raw in blocks {
            let n = u32::from_le_bytes(raw[..4].try_into().unwrap()) as usize;
            prop_assert!(n >= 1 && n <= left.len());
            let rest = left.split_off(n);
            prop_assert_eq!(&raw, &raw_data_block(&left));
            left = rest;
        }
        prop_assert!(left.is_empty());
    }

    /// Mutated v8 data blocks never panic, read with or without ids, and a
    /// block that still decodes holds strictly ascending keys.
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn mutated_v8_data_blocks_never_panic(
        (rows, ids) in arb_rows().prop_flat_map(|rows| { let ids = arb_doc_ids(&rows); (Just(rows), ids) }),
        edits in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..6),
        cut in any::<prop::sample::Index>(),
    ) {
        let triples: Vec<(RowKey, RowState, Option<u64>)> =
            rows.iter().map(|(k, r)| (k.clone(), r.clone(), ids.get(k).copied())).collect();
        let mut bytes = raw_data_block(&triples);
        for (idx, b) in &edits {
            let i = idx.index(bytes.len().max(1));
            if i < bytes.len() {
                bytes[i] = *b;
            }
        }
        decode_everything(&bytes);
        if let Ok(rows) = decode_raw(&bytes) {
            prop_assert!(rows.windows(2).all(|w| w[0].0 < w[1].0));
        }
        let truncated = &bytes[..cut.index(bytes.len() + 1)];
        let crc = crc32fast::hash(truncated);
        let _ = SegmentReader::decode_data_block_with_doc_ids(truncated, crc, false, SEGMENT_VERSION);
    }

    /// A segment written through a keyed transformer reads back through the
    /// same key under the same id, by every read path, and no other way.
    /// Each data block and the footer are stored once, after compression:
    /// exactly `OVERHEAD` bytes longer than without the transformer, with
    /// the same blocks compressed.
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn transformed_segments_round_trip(
        (rows, ids) in arb_rows().prop_flat_map(|rows| { let ids = arb_doc_ids(&rows); (Just(rows), ids) }),
        block in 512usize..4096,
        key in 1u8..=255,
    ) {
        let t = aead(key);
        let build = |b: SegmentBuilder| b.build_with_doc_ids("s", 0, &rows, &ids, &schema());
        let (plain, _) = build(SegmentBuilder::new(block));
        let (bytes, meta) = build(SegmentBuilder::new(block).with_block_transformer(t.clone()));
        let store = store_with(&bytes);
        let footer = SegmentReader::read_footer_with(&store, "s", &t).unwrap();

        let plain_footer = SegmentReader::read_footer(&store_with(&plain), "s").unwrap();
        prop_assert_eq!(footer.data_blocks.len(), plain_footer.data_blocks.len());
        for (b, p) in footer.data_blocks.iter().zip(&plain_footer.data_blocks) {
            prop_assert_eq!(b.len as usize, p.len as usize + OVERHEAD);
            prop_assert_eq!((b.compressed, b.row_count, &b.min_key, &b.max_key), (p.compressed, p.row_count, &p.min_key, &p.max_key));
        }
        prop_assert_eq!(bytes.len(), plain.len() + OVERHEAD * (footer.data_blocks.len() + 1));
        prop_assert_eq!(meta.byte_size, bytes.len() as u64);

        let want: Vec<(RowKey, RowState, Option<u64>)> =
            rows.iter().map(|(k, r)| (k.clone(), r.clone(), ids.get(k).copied())).collect();
        let got: Vec<(RowKey, RowState, Option<u64>)> =
            SegmentReader::iter_rows_with_doc_ids(&store, "s".into(), footer.clone()).map(|r| r.unwrap()).collect();
        prop_assert_eq!(&got, &want);
        for (k, r) in rows.iter().take(8) {
            let (row, id) = SegmentReader::get_with_doc_id(&store, "s", &footer, k).unwrap().unwrap();
            prop_assert_eq!((&row, id), (r, ids.get(k).copied()));
        }
        for model in ["Issue", "Team"] {
            let scanned = SegmentReader::scan_model(&store, "s", &footer, model).unwrap();
            let expect: Vec<(RowKey, RowState)> =
                rows.iter().filter(|(k, _)| k.model == model).map(|(k, r)| (k.clone(), r.clone())).collect();
            prop_assert_eq!(scanned, expect);
        }

        // Not without the key, not with another key, not under another id.
        prop_assert!(read_whole_segment(&bytes).is_err());
        prop_assert!(is_transform_error(&SegmentReader::read_footer_with(&store, "s", &aead(key.wrapping_add(1).max(1)))));
        store.put("other", bytes.clone()).unwrap();
        prop_assert!(is_transform_error(&SegmentReader::read_footer_with(&store, "other", &t)));
    }

    /// Any change to the stored bytes of a transformed segment is rejected
    /// by the transformer even when the CRC32 that guards those bytes is
    /// recomputed (what CRC32 alone cannot do).
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn transformed_segments_reject_every_mutation_with_fixed_checksums(
        rows in arb_rows().prop_filter("rows", |r| !r.is_empty()),
        at in any::<prop::sample::Index>(),
        flip in 1u8..=255,
    ) {
        let t = aead(7);
        let (bytes, meta) = SegmentBuilder::new(512).with_block_transformer(t.clone()).build("s", 0, &rows, &schema());
        let footer = SegmentReader::read_footer_with(&store_with(&bytes), "s", &t).unwrap();
        // Any byte between the leading magic and the trailer.
        let i = 8 + at.index(bytes.len() - 8 - TRAILER_LEN);
        let mut bad = bytes.clone();
        bad[i] ^= flip;
        let range = |offset: u64, len: u32| offset as usize..offset as usize + len as usize;
        match footer.data_blocks.iter().find(|b| range(b.offset, b.len).contains(&i)) {
            Some(b) => {
                let stored = &bad[range(b.offset, b.len)];
                let mut entry = b.clone();
                entry.crc32 = crc32fast::hash(stored);
                prop_assert!(is_transform_error(&SegmentReader::decode_data_block_of(stored, "s", &footer, &entry)));
                // The untouched block still reads.
                prop_assert!(SegmentReader::decode_data_block_of(&bytes[range(b.offset, b.len)], "s", &footer, b).is_ok());
            }
            None => {
                let mut loc = meta.footer;
                prop_assert!(range(loc.offset, loc.len).contains(&i));
                let stored = &bad[range(loc.offset, loc.len)];
                loc.crc32 = crc32fast::hash(stored);
                prop_assert!(is_transform_error(&SegmentReader::decode_footer_with(stored, loc, "s", &t)));
            }
        }
    }
}

/// The exact bytes of a small block, written out by hand.
#[test]
fn a_data_block_is_laid_out_as_documented() {
    let row = RowState::default();
    let row_bytes = enc(&row, RowState::encode);
    let rows: BTreeMap<RowKey, RowState> = [("A", "ab"), ("A", "abc"), ("A", "b"), ("B", "")]
        .into_iter()
        .map(|(m, id)| (RowKey::new(m, id), row.clone()))
        .collect();
    let ids = BTreeMap::from([(RowKey::new("A", "abc"), 300u64)]);
    let (bytes, _) = SegmentBuilder::default().build_with_doc_ids("s", 0, &rows, &ids, &schema());
    let expected = [
        &4u32.to_le_bytes()[..],
        // ("A", "ab"): the model starts, then the whole id.
        &[0, 1, b'A', 2, b'a', b'b'],
        &row_bytes,
        &[0],
        // ("A", "abc"): shares "ab", adds "c"; document id 300 as a varint.
        &[2 + 1, 1, b'c'],
        &row_bytes,
        &[1, 0xac, 0x02],
        // ("A", "b"): shares nothing with "abc".
        &[1, 1, b'b'],
        &row_bytes,
        &[0],
        // ("B", ""): a model starts; the empty id.
        &[0, 1, b'B', 0],
        &row_bytes,
        &[0],
    ]
    .concat();
    assert_eq!(raw_blocks(&bytes), vec![expected]);
}

#[test]
fn prefix_compression_edge_cases_round_trip() {
    let long = "k".repeat(70_000);
    let keys: Vec<RowKey> = [
        // The empty id, ids that are prefixes of the next, a NUL byte.
        ("A", ""),
        ("A", "a"),
        ("A", "ab"),
        ("A", "ab\0"),
        ("A", "abc"),
        // "é" (C3 A9) and "ê" (C3 AA) share one byte of a two-byte character;
        // "日本" is a prefix of "日本語"; "日" and "旦" share two of three bytes.
        ("A", "é"),
        ("A", "éa"),
        ("A", "ê"),
        ("A", "旦"),
        ("A", "日"),
        ("A", "日本"),
        ("A", "日本語"),
        // Models that are prefixes of each other; the same id under each.
        ("AB", ""),
        ("AB", "é"),
        ("ABC", "é"),
        ("B", "é"),
        ("É", "é"),
    ]
    .into_iter()
    .map(|(m, id)| RowKey::new(m, id))
    // Ids longer than any block and than a two-byte varint, differing in
    // their last byte, in the middle, and by length.
    .chain([
        RowKey::new("Long", format!("{long}a")),
        RowKey::new("Long", format!("{long}b")),
        RowKey::new("Long", format!("{long}b{long}")),
        RowKey::new("Long", format!("{}x{}", &long[..300], &long[..300])),
    ])
    .collect();
    let rows: BTreeMap<RowKey, RowState> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| (k.clone(), RowState { updated_seq: i as u64 + 1, ..Default::default() }))
        .collect();
    assert_eq!(rows.len(), keys.len());
    for block in [512, 600, 4096, 1 << 20] {
        let (bytes, meta) = SegmentBuilder::new(block).build("s", 0, &rows, &schema());
        let (footer, decoded) = read_whole_segment(&bytes).unwrap();
        assert_eq!(decoded, rows.clone().into_iter().collect::<Vec<_>>(), "block size {block}");
        assert_eq!((meta.min_key.as_ref(), meta.max_key.as_ref()), (rows.keys().next(), rows.keys().next_back()));
        let store = store_with(&bytes);
        for (k, r) in &rows {
            assert_eq!(SegmentReader::get(&store, "s", &footer, k).unwrap().as_ref(), Some(r), "{k:?}");
        }
        // Keys between the stored ones are absent, not confused with a neighbour.
        for (m, id) in [("A", "ab\u{1}"), ("A", "日本語 "), ("AB", "a"), ("Long", long.as_str())] {
            assert!(SegmentReader::get(&store, "s", &footer, &RowKey::new(m, id)).unwrap().is_none());
        }
    }

    // Two 70,001-byte ids that differ in their last byte cost one of them.
    let pair: BTreeMap<RowKey, RowState> = rows.iter().filter(|(k, _)| k.id.len() == 70_001).map(|(k, r)| (k.clone(), r.clone())).collect();
    assert_eq!(pair.len(), 2);
    let (bytes, _) = SegmentBuilder::new(1 << 20).build("s", 0, &pair, &schema());
    let raw = raw_blocks(&bytes);
    assert_eq!(raw.len(), 1);
    assert!(raw[0].len() < 70_001 + 100, "{} bytes", raw[0].len());
    assert_eq!(raw[0], raw_data_block(&pair.iter().map(|(k, r)| (k.clone(), r.clone(), None)).collect::<Vec<_>>()));
}

/// A block of rows `(key bytes as written, default row, no document id)`.
fn crafted_block(keys: &[&[u8]]) -> Vec<u8> {
    let mut w = BinWriter::new();
    w.write_u32(keys.len() as u32);
    for k in keys {
        w.write_raw(k);
        RowState::default().encode(&mut w);
        w.write_u8(0);
    }
    w.into_bytes()
}

#[test]
fn malformed_data_block_keys_are_rejected() {
    let keys = |raw: &[u8]| decode_raw(raw).map(|rows| rows.into_iter().map(|(k, _, _)| (k.model, k.id)).collect::<Vec<_>>());
    let ok = |blocks: &[&[u8]], want: &[(&str, &str)]| {
        let got = keys(&crafted_block(blocks)).unwrap();
        let want: Vec<(String, String)> = want.iter().map(|(m, i)| (m.to_string(), i.to_string())).collect();
        assert_eq!(got, want);
    };
    let bad = |blocks: &[&[u8]], why: &str| {
        let err = keys(&crafted_block(blocks)).expect_err(why).to_string();
        assert!(err.contains(why), "{err} (wanted {why})");
    };
    let first: &[u8] = &[0, 1, b'A', 2, b'a', b'b'];
    ok(&[first, &[3, 1, b'c'], &[0, 1, b'B', 0]], &[("A", "ab"), ("A", "abc"), ("B", "")]);

    // The first row of a block must name its model.
    bad(&[&[1, 1, b'a']], "names no model");
    // A prefix longer than the previous id.
    bad(&[first, &[4, 1, b'c']], "prefix longer");
    bad(&[first, &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0]], "prefix longer");
    // The same key again (whole id shared, nothing added), a smaller id, and
    // an id equal up to where the previous one continues.
    bad(&[first, &[3, 0]], "not strictly ascending");
    bad(&[first, &[1, 1, b'a']], "not strictly ascending");
    bad(&[first, &[2, 0]], "not strictly ascending");
    bad(&[first, &[2, 1, b'a']], "not strictly ascending");
    // A model must be greater than the one before it: not repeated, not smaller.
    bad(&[first, &[0, 1, b'A', 1, b'z']], "models not ascending");
    bad(&[&[0, 1, b'B', 0], &[0, 1, b'A', 0]], "models not ascending");
    // "é" is C3 A9: keeping C3 and adding FF sorts after it but is no UTF-8.
    let e_acute: &[u8] = &[0, 1, b'A', 2, 0xc3, 0xa9];
    ok(&[e_acute, &[2, 1, 0xaa]], &[("A", "é"), ("A", "ê")]);
    bad(&[e_acute, &[2, 1, 0xff]], "invalid utf-8");
    bad(&[&[0, 1, 0xff, 0]], "invalid utf-8");
    bad(&[&[0, 1, b'A', 1, 0xc3]], "invalid utf-8");

    // Lengths beyond the block fail without allocating them.
    let huge = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
    assert!(keys(&crafted_block(&[&[&[0][..], &huge].concat()])).is_err());
    assert!(keys(&crafted_block(&[&[&[0, 1, b'A'][..], &huge].concat()])).is_err());
    assert!(keys(&crafted_block(&[first, &[&[1][..], &huge].concat()])).is_err());
    // Every strict prefix of a valid block is rejected.
    let valid = crafted_block(&[first, &[3, 1, b'c'], &[0, 1, b'B', 0]]);
    for n in 0..valid.len() {
        assert!(decode_raw(&valid[..n]).is_err(), "prefix of {n} bytes accepted");
    }
}

#[test]
fn segment_writer_rejects_keys_out_of_order() {
    let row = RowState::default();
    let mut w = SegmentBuilder::default().writer("s", 0);
    w.push(&RowKey::new("A", "b"), &row, None).unwrap();
    assert!(w.push(&RowKey::new("A", "b"), &row, None).is_err());
    assert!(w.push(&RowKey::new("A", "a"), &row, None).is_err());
    w.push(&RowKey::new("A", "c"), &row, None).unwrap();
    let (bytes, meta) = w.finish().unwrap();
    assert_eq!(meta.row_count, 2);
    assert_eq!(read_whole_segment(&bytes).unwrap().1.len(), 2);
}

#[test]
fn varint_doc_ids_reject_overlong_and_overflowing_encodings() {
    for v in [0u64, 1, 127, 128, 300, 1 << 35, u64::MAX] {
        let mut w = BinWriter::new();
        w.write_varint(v);
        let bytes = w.into_bytes();
        assert_eq!(BinReader::new(&bytes).read_varint().unwrap(), v);
    }
    // 11 continuation bytes, and a 10th byte carrying more than one bit.
    assert!(BinReader::new(&[0x80; 11]).read_varint().is_err());
    let mut over = vec![0xff; 9];
    over.push(0x02);
    assert!(BinReader::new(&over).read_varint().is_err());
    // An unknown document id tag is rejected (tag 0 in its place is not).
    for (tag, ok) in [(0u8, true), (2, false)] {
        let mut w = BinWriter::new();
        w.write_u32(1);
        write_block_key(&mut w, None, &RowKey::new("Issue", "a"));
        RowState::default().encode(&mut w);
        w.write_u8(tag);
        assert_eq!(decode_raw(&w.into_bytes()).is_ok(), ok, "tag {tag}");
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
    let _ = RowKey::decode(&mut BinReader::new(bytes));
    let _ = BinReader::new(bytes).read_varint();
    let _ = SegmentFooter::decode(bytes);
    let crc = crc32fast::hash(bytes);
    let _ = SegmentReader::decode_footer_checked(bytes, crc);
    for compressed in [false, true] {
        let _ = SegmentReader::decode_data_block_checked(bytes, crc, compressed);
        for v in 0..=SEGMENT_VERSION + 1 {
            let _ = SegmentReader::decode_data_block_checked_versioned(bytes, crc, compressed, v);
            let _ = SegmentReader::decode_data_block_with_doc_ids(bytes, crc, compressed, v);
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
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn arbitrary_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        decode_everything(&bytes);
    }

    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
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

    /// The block cache keeps rows in the row codec (RFC 0004 section
    /// 10.11): `RowBytes::read` must accept exactly the bytes
    /// `RowState::decode` accepts, consume as many, and hold the canonical
    /// encoding of the decoded row (a reordered or repeated field is
    /// re-encoded), on valid rows, mutated ones and rows with fields or
    /// sync groups out of order.
    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn row_bytes_read_accepts_what_row_state_decode_accepts(
        row in arb_row(),
        edits in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 0..6),
        swap in any::<bool>(),
    ) {
        let mut bytes = enc(&row, RowState::encode);
        if swap && row.fields.len() >= 2 {
            // The same fields in reverse order: decodes to the same row.
            let mut w = BinWriter::new();
            let head = enc(&RowState { fields: Default::default(), ..row.clone() }, RowState::encode);
            w.write_raw(&head[..head.len() - 4]);
            w.write_u32(row.fields.len() as u32);
            for (k, v) in row.fields.iter().rev() {
                w.write_str(k);
                v.encode(&mut w);
            }
            bytes = w.into_bytes();
        }
        for (idx, b) in &edits {
            let i = idx.index(bytes.len().max(1));
            if i < bytes.len() {
                bytes[i] = *b;
            }
        }
        bytes.extend_from_slice(b"tail");
        let mut a = BinReader::new(&bytes);
        let mut b = BinReader::new(&bytes);
        match (RowState::decode(&mut a), RowBytes::read(&mut b)) {
            (Ok(decoded), Ok(read)) => {
                prop_assert_eq!(a.remaining(), b.remaining());
                let canonical = enc(&decoded, RowState::encode);
                prop_assert_eq!(read.as_bytes(), canonical.as_slice());
                prop_assert_eq!(read.decode(), decoded);
            }
            (Err(_), Err(_)) => {}
            (x, y) => prop_assert!(false, "decode {:?} but read {:?}", x.is_ok(), y.is_ok()),
        }
    }

    #[test]
    #[ignore = "fuzz/proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn truncated_segments_never_panic(rows in arb_rows().prop_map(|r| r.into_iter().take(12).collect::<BTreeMap<_, _>>())) {
        let (bytes, _) = SegmentBuilder::new(512).build("s", 0, &rows, &schema());
        for len in 0..bytes.len() {
            let truncated = &bytes[..len];
            if len % 64 == 0 {
                decode_everything(truncated);
            }
            // A strict prefix loses the trailer, so it must never read cleanly
            // into the same rows.
            if let Ok((_, decoded)) = read_whole_segment(truncated) {
                prop_assert_ne!(decoded.len(), rows.len());
            }
        }
    }
}

#[test]
#[ignore = "exhaustive bit-flip fuzzing: run explicitly with cargo test --workspace --release -- --ignored"]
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
    let (footer, _) = read_whole_segment(&bytes).unwrap();
    assert!(footer.data_blocks.len() > 1);
    assert!(footer.data_blocks.iter().any(|b| b.compressed));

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
    // RowState: huge sync-group count, huge field count.
    let head_v4 = [&1u64.to_le_bytes()[..], &[0u8], &0u64.to_le_bytes(), &0u64.to_le_bytes()].concat();
    assert!(RowState::decode(&mut BinReader::new(&[&head_v4[..], &max].concat())).is_err());
    assert!(RowState::decode(&mut BinReader::new(&[&head_v4[..], &0u32.to_le_bytes(), &max].concat())).is_err());

    // Footer with u32::MAX data blocks / sync groups.
    let fhead = [&SEGMENT_VERSION.to_le_bytes()[..], &[0u8; 24]].concat();
    for prefix in [
        fhead.clone(),
        [&fhead[..], &0u32.to_le_bytes()].concat(),
        [&fhead[..], &0u32.to_le_bytes(), &0u32.to_le_bytes()].concat(),
    ] {
        let bytes = [&prefix[..], &max].concat();
        assert!(SegmentFooter::decode(&bytes).is_err());
        assert!(SegmentReader::decode_footer_checked(&bytes, crc32fast::hash(&bytes)).is_err());
    }

    // Data blocks claiming u32::MAX entries.
    for bytes in [max.to_vec(), [&1u32.to_le_bytes()[..], &[0u8; 12], &max].concat()] {
        let crc = crc32fast::hash(&bytes);
        assert!(SegmentReader::decode_data_block_checked(&bytes, crc, false).is_err());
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
