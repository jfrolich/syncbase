//! Targeted tests for behaviours that `cargo mutants` showed were not pinned
//! down by the broader property suites (each test names what it guards).

use std::collections::BTreeMap;

use syncbase_core::{
    FieldEntry, FieldSchema, FieldType, FieldValue, LoadStrategy, MemoryObjectStore,
    MemoryWalStore, ModelSchema, MutationOp, RowKey, RowState, SchemaDescriptor, SyncbaseEngine,
    Value,
};

fn scalar(seq: u64, v: Value) -> FieldEntry {
    FieldEntry {
        seq,
        value: FieldValue::Scalar(v),
    }
}

fn row_with(name: &str, entry: FieldEntry) -> RowState {
    let mut r = RowState::default();
    r.fields.insert(name.into(), entry);
    r
}

// ---------------------------------------------------------------------------
// value.rs
// ---------------------------------------------------------------------------

/// Equal-seq scalar conflicts resolve by canonical bytes in both merge orders;
/// a newer seq always wins regardless of bytes.
#[test]
fn equal_seq_scalar_tie_break_is_order_independent() {
    let lo = row_with("t", scalar(5, Value::String("a".into())));
    let hi = row_with("t", scalar(5, Value::String("b".into())));
    for (first, second) in [(&lo, &hi), (&hi, &lo)] {
        let mut m = first.clone();
        m.merge_from(second);
        assert_eq!(m.scalar_field("t"), Some(&Value::String("b".into())));
    }
    // A strictly newer seq wins even with smaller bytes.
    let newer_small = row_with("t", scalar(6, Value::String("a".into())));
    let mut m = hi.clone();
    m.merge_from(&newer_small);
    assert_eq!(m.scalar_field("t"), Some(&Value::String("a".into())));
    let mut m = newer_small.clone();
    m.merge_from(&hi);
    assert_eq!(m.scalar_field("t"), Some(&Value::String("a".into())));
}

#[test]
fn max_field_seq_is_the_highest_field_seq() {
    assert_eq!(RowState::default().max_field_seq(), 0);
    let mut r = row_with("a", scalar(3, Value::Null));
    r.fields.insert("b".into(), scalar(9, Value::Null));
    r.fields.insert("c".into(), scalar(4, Value::Null));
    assert_eq!(r.max_field_seq(), 9);
}

#[test]
fn bytes_index_keys_are_lowercase_hex() {
    assert_eq!(
        Value::Bytes(vec![0x00, 0x0f, 0xa5, 0xff]).to_index_key().as_deref(),
        Some("000fa5ff")
    );
    assert_eq!(Value::Bytes(vec![]).to_index_key().as_deref(), Some(""));

    // And the engine indexes byte fields by that key.
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Blob".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![FieldSchema {
            name: "hash".into(),
            field_type: FieldType::Bytes,
            indexed: true,
            lazy: false,
            crdt_codec: None,
            full_text: false,
        }],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    let mut e = SyncbaseEngine::open(s, MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    for (id, hash) in [("x", vec![0xab, 0x01]), ("y", vec![0xcd])] {
        e.commit_authoritative(
            None,
            MutationOp::Put {
                model: "Blob".into(),
                id: id.into(),
                fields: BTreeMap::from([("hash".to_string(), Value::Bytes(hash))]),
                sync_groups: vec![],
            },
        )
        .unwrap();
    }
    let hits: Vec<RowKey> = e
        .scan_index("Blob", "hash", "ab01", None)
        .unwrap()
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    assert_eq!(hits, vec![RowKey::new("Blob", "x")]);
    e.flush_l0().unwrap();
    assert_eq!(e.count_index("Blob", "hash", "cd", None).unwrap(), 1);
    assert_eq!(e.count_index("Blob", "hash", "xyzzy", None).unwrap(), 0);
}

// ---------------------------------------------------------------------------
// compaction.rs: CRDT folding during compaction
// ---------------------------------------------------------------------------

type MemEngine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

fn crdt_engine() -> MemEngine {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Doc".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![FieldSchema {
            name: "body".into(),
            field_type: FieldType::Crdt,
            indexed: false,
            lazy: false,
            crdt_codec: None,
            full_text: false,
        }],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    SyncbaseEngine::open(s, MemoryObjectStore::new(), MemoryWalStore::new()).unwrap()
}

fn crdt_update(bytes: &[u8]) -> MutationOp {
    MutationOp::CrdtUpdate {
        model: "Doc".into(),
        id: "d".into(),
        field: "body".into(),
        update: bytes.to_vec(),
        sync_groups: None,
    }
}

fn body(e: &MemEngine) -> syncbase_core::CrdtFieldState {
    match &e.get("Doc", "d").unwrap().unwrap().fields["body"].value {
        FieldValue::Crdt(c) => c.clone(),
        other => panic!("expected CRDT, got {other:?}"),
    }
}

/// Folds every update except the newest into the checkpoint.
struct FoldAllButLast;
impl syncbase_core::CrdtMerger for FoldAllButLast {
    fn compact(
        &self,
        _model: &str,
        _field: &str,
        state: &mut syncbase_core::CrdtFieldState,
    ) -> syncbase_core::Result<()> {
        let keep = state.updates.pop();
        for (_, b) in state.updates.drain(..) {
            state.checkpoint.extend_from_slice(&b);
        }
        state.updates.extend(keep);
        Ok(())
    }
}

/// Drops empty (no-op) updates without producing a checkpoint.
struct DropNoops;
impl syncbase_core::CrdtMerger for DropNoops {
    fn compact(
        &self,
        _model: &str,
        _field: &str,
        state: &mut syncbase_core::CrdtFieldState,
    ) -> syncbase_core::Result<()> {
        state.updates.retain(|(_, b)| !b.is_empty());
        Ok(())
    }
}

#[test]
fn compaction_records_folded_seq_and_keeps_newer_updates() {
    let mut e = crdt_engine();
    for b in [b"a", b"b", b"c"] {
        e.commit_authoritative(None, crdt_update(b)).unwrap();
    }
    e.flush_l0().unwrap();
    e.commit_authoritative(None, crdt_update(b"d")).unwrap();
    e.flush_l0().unwrap();
    e.compact_all(0, Some(&FoldAllButLast)).unwrap().unwrap();
    let c = body(&e);
    assert_eq!(c.checkpoint, b"abc");
    assert_eq!(c.checkpoint_covered_seq, 3);
    assert_eq!(c.updates, vec![(4, b"d".to_vec())]);

    // A replica re-sending an already folded update must not duplicate it.
    let mut stale = c.clone();
    stale.merge_from(&syncbase_core::CrdtFieldState {
        checkpoint: Vec::new(),
        checkpoint_covered_seq: 0,
        updates: vec![(2, b"b".to_vec())],
    });
    assert_eq!(stale, c);
}

#[test]
fn compaction_without_a_checkpoint_does_not_claim_coverage() {
    let mut e = crdt_engine();
    e.commit_authoritative(None, crdt_update(b"")).unwrap();
    e.commit_authoritative(None, crdt_update(b"x")).unwrap();
    e.flush_l0().unwrap();
    e.commit_authoritative(None, crdt_update(b"y")).unwrap();
    e.flush_l0().unwrap();
    e.compact_all(0, Some(&DropNoops)).unwrap().unwrap();
    let c = body(&e);
    assert!(c.checkpoint.is_empty());
    assert_eq!(c.checkpoint_covered_seq, 0);
    assert_eq!(c.updates, vec![(2, b"x".to_vec()), (3, b"y".to_vec())]);
}

// ---------------------------------------------------------------------------
// overlay.rs: public OptimisticOverlay accessors
// ---------------------------------------------------------------------------

#[test]
fn optimistic_overlay_accessors() {
    use syncbase_core::{CommandRegistry, OptimisticOverlay};
    let schema = SchemaDescriptor::new();
    let commands = CommandRegistry::new();
    let mut ov = OptimisticOverlay::new();
    assert_eq!(ov.pending_len(), 0);
    let key = RowKey::new("M", "1");
    assert!(ov.get(&key).is_none());
    for (i, title) in ["a", "b", "c"].iter().enumerate() {
        ov.push_local(
            format!("p{i}"),
            MutationOp::Patch {
                model: "M".into(),
                id: "1".into(),
                fields: BTreeMap::from([("t".to_string(), Value::String(title.to_string()))]),
                sync_groups: None,
            },
            0,
            &schema,
            &commands,
            |_| Ok(None),
        )
        .unwrap();
    }
    assert_eq!(ov.pending_len(), 3);
    assert_eq!(
        ov.get(&key).unwrap().scalar_field("t"),
        Some(&Value::String("c".into()))
    );
    assert!(ov.get(&RowKey::new("M", "2")).is_none());

    assert_eq!(ov.drop_pending_where(|p| p.client_event_id == "p1"), 1);
    assert_eq!(ov.drop_pending_where(|_| false), 0);
    assert_eq!(ov.pending_len(), 2);

    ov.clear_materialized();
    assert!(ov.get(&key).is_none());
    assert!(ov.layer().is_empty());
    assert_eq!(ov.pending_len(), 2, "clearing the layer keeps pending mutations");
}

// ---------------------------------------------------------------------------
// segment.rs
// ---------------------------------------------------------------------------

mod segment {
    use super::*;
    use syncbase_core::segment::TRAILER_LEN;
    use syncbase_core::{
        Error, IndexSchema, ObjectStore, PostingKey, SegmentBuilder, SegmentFooter, SegmentReader,
        SegmentTrailer,
    };

    fn store_with(bytes: &[u8]) -> MemoryObjectStore {
        let s = MemoryObjectStore::new();
        s.put("s", bytes.to_vec()).unwrap();
        s
    }

    fn schema(model: &str, field: &str) -> SchemaDescriptor {
        let mut s = SchemaDescriptor::new();
        s.add_model(ModelSchema {
            name: model.into(),
            load_strategy: LoadStrategy::Partial,
            fields: vec![FieldSchema {
                name: field.into(),
                field_type: FieldType::String,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            }],
            indexes: Vec::<IndexSchema>::new(),
            allowed_sync_group_prefixes: vec![],
        });
        s
    }

    fn row(seq: u64, field: &str, v: Value) -> RowState {
        let mut r = row_with(field, scalar(seq, v));
        r.updated_seq = seq;
        r
    }

    /// Blocks far above any small cap must still decompress (the guard is
    /// only against corrupt size prefixes).
    #[test]
    fn large_compressible_blocks_round_trip() {
        let mut rows = BTreeMap::new();
        rows.insert(RowKey::new("M", "big"), row(1, "f", Value::Bytes(vec![0u8; 4 << 20])));
        let (bytes, _) = SegmentBuilder::default().build("s", 0, &rows, &SchemaDescriptor::new());
        assert!(bytes.len() < 1 << 20, "4 MiB of zeros should compress");
        let store = store_with(&bytes);
        let footer = SegmentReader::read_footer(&store, "s").unwrap();
        assert!(footer.data_blocks[0].compressed);
        let got = SegmentReader::get(&store, "s", &footer, &RowKey::new("M", "big")).unwrap().unwrap();
        assert_eq!(got.scalar_field("f"), Some(&Value::Bytes(vec![0u8; 4 << 20])));
    }

    #[test]
    fn decompressed_size_cap_is_enforced_exactly() {
        const CAP: u32 = 256 * 1024 * 1024;
        let claims = |size: u32| {
            let bytes = [&size.to_le_bytes()[..], &[0u8; 8]].concat();
            match SegmentReader::decode_data_block_checked(&bytes, crc32fast::hash(&bytes), true) {
                Err(Error::CorruptSegment(msg)) => msg.contains("claims"),
                Err(_) => false,
                Ok(_) => panic!("garbage block decoded"),
            }
        };
        assert!(claims(CAP + 1));
        assert!(claims(u32::MAX));
        assert!(!claims(CAP), "exactly the cap is allowed past the guard");
        assert!(!claims(16));
    }

    /// Posting entries can be much smaller than generous estimates; tiny names
    /// (one short key per posting) must not be rejected by the untrusted-count
    /// guard.
    #[test]
    fn tiny_posting_entries_decode() {
        let schema = schema("M", "f");
        let unique: BTreeMap<RowKey, RowState> = (0..200)
            .map(|i| (RowKey::new("M", format!("{i}")), row(1, "f", Value::String(format!("{i}")))))
            .collect();
        let (bytes, _) = SegmentBuilder::new(512).build("s", 0, &unique, &schema);
        let store = store_with(&bytes);
        let footer = SegmentReader::read_footer(&store, "s").unwrap();
        for p in &footer.posting_blocks {
            let raw = store.get_range("s", p.offset, p.len as usize).unwrap();
            SegmentReader::decode_posting_block_checked(&raw, p.crc32, p.compressed).unwrap();
        }
        for i in [0, 57, 199] {
            let hits = SegmentReader::scan_posting(&store, "s", &footer, &PostingKey::index("M", "f", format!("{i}"))).unwrap();
            assert_eq!(hits, vec![RowKey::new("M", format!("{i}"))]);
        }

        let rows: BTreeMap<RowKey, RowState> = (0..200)
            .map(|i| (RowKey::new("M", format!("{i}")), row(1, "f", Value::String(format!("{}", i % 7)))))
            .collect();
        let (bytes, _) = SegmentBuilder::new(512).build("s", 0, &rows, &schema);
        let store = store_with(&bytes);
        let footer = SegmentReader::read_footer(&store, "s").unwrap();
        let mut total = 0;
        for p in &footer.posting_blocks {
            let raw = store.get_range("s", p.offset, p.len as usize).unwrap();
            total += SegmentReader::decode_posting_block_checked(&raw, p.crc32, p.compressed)
                .unwrap()
                .iter()
                // v5 segments also carry `__ord:f` ordered postings.
                .filter(|(pk, _)| pk.index_name == "f")
                .map(|(_, keys)| keys.len())
                .sum::<usize>();
        }
        assert_eq!(total, 200);
        let hits = SegmentReader::scan_posting(&store, "s", &footer, &PostingKey::index("M", "f", "3")).unwrap();
        assert_eq!(hits.len(), (0..200).filter(|i| i % 7 == 3).count());
    }

    /// `block_size` bounds data and posting blocks (one oversized entry may
    /// exceed it), and a huge budget yields a single block of each kind.
    #[test]
    fn builder_honours_block_size() {
        let schema = schema("M", "f");
        let rows: BTreeMap<RowKey, RowState> = (0..300)
            .map(|i| (RowKey::new("M", format!("id-{i:04}")), row(i + 1, "f", Value::String(format!("v{}", i % 40)))))
            .collect();
        let (bytes, meta) = SegmentBuilder::new(1024).build("s", 0, &rows, &schema);
        let store = store_with(&bytes);
        let footer = SegmentReader::read_footer(&store, "s").unwrap();
        assert!(footer.data_blocks.len() > 4, "{} data blocks", footer.data_blocks.len());
        assert!(footer.posting_blocks.len() > 1, "{} posting blocks", footer.posting_blocks.len());
        for b in &footer.data_blocks {
            let raw = store.get_range("s", b.offset, b.len as usize).unwrap();
            let decoded = SegmentReader::decode_data_block_checked(&raw, b.crc32, b.compressed).unwrap();
            assert!(decoded.len() < 60, "block with {} rows ignores block_size", decoded.len());
            assert_eq!(decoded.len(), b.row_count as usize);
        }
        let blocks_rows: usize = footer.data_blocks.iter().map(|b| b.row_count as usize).sum();
        assert_eq!(blocks_rows, 300);
        assert_eq!((meta.min_seq, meta.max_seq), (1, 300));
        assert_eq!((footer.min_seq, footer.max_seq), (1, 300));

        let (bytes, _) = SegmentBuilder::new(1 << 24).build("s", 0, &rows, &schema);
        let footer = SegmentReader::read_footer(&store_with(&bytes), "s").unwrap();
        assert_eq!(footer.data_blocks.len(), 1);
        assert_eq!(footer.posting_blocks.len(), 1);
    }

    #[test]
    fn min_seq_is_zero_only_for_empty_segments() {
        let (_, meta) = SegmentBuilder::default().build("s", 0, &BTreeMap::new(), &SchemaDescriptor::new());
        assert_eq!((meta.min_seq, meta.max_seq), (0, 0));
        let rows = BTreeMap::from([
            (RowKey::new("M", "a"), row(7, "f", Value::Null)),
            (RowKey::new("M", "b"), row(5, "f", Value::Null)),
        ]);
        let (bytes, meta) = SegmentBuilder::default().build("s", 0, &rows, &SchemaDescriptor::new());
        assert_eq!((meta.min_seq, meta.max_seq), (5, 7));
        let footer = SegmentReader::read_footer(&store_with(&bytes), "s").unwrap();
        assert_eq!(footer.min_seq, 5);
    }

    fn trailer(version: u32, schema_version: u32) -> Vec<u8> {
        let mut t = Vec::new();
        t.extend_from_slice(&8u64.to_le_bytes());
        t.extend_from_slice(&10u32.to_le_bytes());
        t.extend_from_slice(&0u32.to_le_bytes());
        t.extend_from_slice(&version.to_le_bytes());
        t.extend_from_slice(&schema_version.to_le_bytes());
        t.extend_from_slice(syncbase_core::segment::SEGMENT_MAGIC);
        t
    }

    #[test]
    fn trailer_schema_version_rules() {
        let sv = |v, s| SegmentReader::decode_trailer(&trailer(v, s)).unwrap().schema_version;
        assert_eq!(sv(4, 7), 7);
        assert_eq!(sv(3, 2), 2);
        assert_eq!(sv(3, 0), 1, "v3+ with a zero schema version means 1");
        assert_eq!(sv(2, 7), 1, "pre-v3 trailers carry no schema version");
        assert_eq!(sv(1, 0), 1);
        let (bytes, _) = SegmentBuilder::default()
            .with_schema_version(5)
            .build("s", 0, &BTreeMap::new(), &SchemaDescriptor::new());
        let t = SegmentReader::decode_trailer(&bytes[bytes.len() - TRAILER_LEN..]).unwrap();
        assert_eq!(t.schema_version, 5);
    }

    #[test]
    fn serde_defaults_for_legacy_json() {
        let t: SegmentTrailer =
            serde_json::from_str(r#"{"footerOffset":8,"footerLen":10,"footerCrc32":0}"#).unwrap();
        assert_eq!(t.schema_version, 1);
        let f: SegmentFooter = serde_json::from_str(
            r#"{"version":2,"min_seq":0,"max_seq":0,"row_count":0,"data_blocks":[],"posting_blocks":[],"sync_groups":[]}"#,
        )
        .unwrap();
        assert_eq!(f.schema_version, 1);
    }

    /// A trailer whose footer range overlaps the trailer or runs past the end
    /// is rejected up front as a corrupt footer range (not a CRC or store error).
    #[test]
    fn footer_range_must_end_before_the_trailer() {
        let rows = BTreeMap::from([(RowKey::new("M", "a"), row(1, "f", Value::Null))]);
        let (valid, _) = SegmentBuilder::default().build("s", 0, &rows, &SchemaDescriptor::new());
        let t = valid.len() - TRAILER_LEN;
        let offset = u64::from_le_bytes(valid[t..t + 8].try_into().unwrap());
        let len = u32::from_le_bytes(valid[t + 8..t + 12].try_into().unwrap());
        assert_eq!(offset + len as u64, t as u64, "footer sits right before the trailer");
        for (off, l) in [(offset, len + 1), (offset + 1, len), (offset, len + TRAILER_LEN as u32), (offset + 100, len)] {
            let mut bad = valid.clone();
            bad[t..t + 8].copy_from_slice(&off.to_le_bytes());
            bad[t + 8..t + 12].copy_from_slice(&l.to_le_bytes());
            match SegmentReader::read_footer(&store_with(&bad), "s") {
                Err(Error::CorruptSegment(msg)) => assert!(msg.contains("footer range"), "{msg}"),
                other => panic!("expected footer range error for {off}+{l}, got {other:?}"),
            }
        }
        assert!(SegmentReader::read_footer(&store_with(&valid), "s").is_ok());
    }

    #[test]
    fn scan_model_returns_only_that_model() {
        let rows = BTreeMap::from([
            (RowKey::new("A", "1"), row(1, "f", Value::Null)),
            (RowKey::new("B", "1"), row(1, "f", Value::Null)),
            (RowKey::new("B", "2"), row(2, "f", Value::Null)),
            (RowKey::new("C", "1"), row(1, "f", Value::Null)),
        ]);
        let (bytes, _) = SegmentBuilder::default().build("s", 0, &rows, &SchemaDescriptor::new());
        let store = store_with(&bytes);
        let footer = SegmentReader::read_footer(&store, "s").unwrap();
        let keys: Vec<RowKey> = SegmentReader::scan_model(&store, "s", &footer, "B")
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(keys, vec![RowKey::new("B", "1"), RowKey::new("B", "2")]);
    }
}

// ---------------------------------------------------------------------------
// engine.rs
// ---------------------------------------------------------------------------

mod engine {
    use super::*;
    use std::collections::BTreeSet;
    use syncbase_core::{
        subscription_hash, MigrationIR, MigrationStepIR, SegmentBuilder, WalStore,
    };

    fn todo_schema(field: &str) -> SchemaDescriptor {
        let mut s = SchemaDescriptor::new();
        s.add_model(ModelSchema {
            name: "Todo".into(),
            load_strategy: LoadStrategy::Partial,
            fields: vec![FieldSchema {
                name: field.into(),
                field_type: FieldType::String,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            }],
            indexes: vec![],
            allowed_sync_group_prefixes: vec![],
        });
        s
    }

    fn engine() -> MemEngine {
        SyncbaseEngine::open(todo_schema("title"), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap()
    }

    fn reopen(e: MemEngine, schema: SchemaDescriptor) -> MemEngine {
        let (o, w) = e.into_stores();
        SyncbaseEngine::open(schema, o, w).unwrap()
    }

    fn put(id: &str, fields: &[(&str, &str)], groups: &[&str]) -> MutationOp {
        MutationOp::Put {
            model: "Todo".into(),
            id: id.into(),
            fields: fields.iter().map(|(k, v)| (k.to_string(), Value::String(v.to_string()))).collect(),
            sync_groups: groups.iter().map(|g| g.to_string()).collect(),
        }
    }

    fn patch(id: &str, field: &str, v: &str, groups: Option<&[&str]>) -> MutationOp {
        MutationOp::Patch {
            model: "Todo".into(),
            id: id.into(),
            fields: BTreeMap::from([(field.to_string(), Value::String(v.into()))]),
            sync_groups: groups.map(|g| g.iter().map(|s| s.to_string()).collect()),
        }
    }

    fn seed(seq: u64, fields: &[(&str, &str)]) -> RowState {
        let mut r = RowState::default();
        syncbase_core::mutation::apply_primitive_op(&mut r, seq, &put("", fields, &[])).unwrap();
        r
    }

    fn field(e: &MemEngine, id: &str, f: &str) -> Option<Value> {
        e.get("Todo", id).unwrap().and_then(|r| r.scalar_field(f).cloned())
    }

    fn s(v: &str) -> Option<Value> {
        Some(Value::String(v.into()))
    }

    #[test]
    fn accessors_and_partial_load_tracking() {
        let mut e = engine();
        assert!(e.schema().get_model("Todo").is_some());
        assert!(e.loaded_subscription_hashes().is_empty());
        assert!(!e.is_partial_loaded("Todo", "teamId", "t1"));
        let h = e.mark_partial_loaded("Todo", "teamId", "t1");
        assert_eq!(h, subscription_hash("Todo", "teamId", "t1"));
        let h2 = e.mark_partial_loaded("Todo", "teamId", "t2");
        assert!(e.is_partial_loaded("Todo", "teamId", "t1"));
        assert!(!e.is_partial_loaded("Todo", "teamId", "t3"));
        let mut want = vec![h, h2];
        want.sort_unstable();
        assert_eq!(e.loaded_subscription_hashes(), want);

        e.set_schema_version(4).unwrap();
        assert_eq!(e.schema_version(), 4);
        assert_eq!(e.wal().load_manifest().unwrap().schema_version, 4);
        let e = reopen(e, todo_schema("title"));
        assert_eq!(e.schema_version(), 4);
    }

    /// Every durable manifest change bumps the generation (external compactors
    /// CAS on it), and two hydrations at the same head never share a replay
    /// object id.
    #[test]
    fn generation_increases_and_hydration_segments_never_collide() {
        let mut e = engine();
        let mut gen = e.manifest().generation;
        let mut bumped = |e: &MemEngine, what: &str| {
            let g = e.manifest().generation;
            assert!(g > gen, "{what} did not bump generation ({gen} -> {g})");
            assert_eq!(e.wal().load_manifest().unwrap().generation, g, "{what} not durable");
            gen = g;
        };
        e.hydrate_rows(&[(RowKey::new("Todo", "h1"), seed(1, &[("title", "one")]))], Some(1)).unwrap();
        bumped(&e, "hydrate");
        e.hydrate_rows(&[(RowKey::new("Todo", "h2"), seed(1, &[("title", "two")]))], Some(1)).unwrap();
        bumped(&e, "second hydrate at same head");
        assert_eq!(field(&e, "h1", "title"), s("one"), "second hydration overwrote the first");
        let ids: BTreeSet<&str> = e.manifest().replay.iter().map(|r| r.object.as_str()).collect();
        assert_eq!(ids.len(), 2);

        e.commit_authoritative(None, put("t1", &[("title", "a")], &[])).unwrap();
        e.flush_l0().unwrap();
        bumped(&e, "flush");
        e.hydrate_rows(&[(RowKey::new("Todo", "h2"), seed(1, &[("title", "two")]))], Some(1)).unwrap();
        bumped(&e, "hydrate after flush");
        e.flush_l0().unwrap();
        bumped(&e, "second flush");
        let rows = BTreeMap::from([(RowKey::new("Todo", "i1"), seed(1, &[("title", "imp")]))]);
        let (bytes, _) = SegmentBuilder::default().build("imp", 0, &rows, &todo_schema("title"));
        e.import_segment(bytes, "imp", 0).unwrap();
        bumped(&e, "import");
        e.compact_all(0, None).unwrap().unwrap();
        bumped(&e, "compact");
        e.evict_rows(&[RowKey::new("Todo", "h2")]).unwrap();
        bumped(&e, "evict");
        e.reset_confirmed_state().unwrap();
        bumped(&e, "reset");
        let e = reopen(e, todo_schema("title"));
        assert!(e.export_confirmed_rows(true).unwrap().is_empty());
    }

    #[test]
    fn compact_all_merges_any_number_of_segments() {
        let mut e = engine();
        for i in 0..3 {
            e.commit_authoritative(None, put(&format!("t{i}"), &[("title", "x")], &[])).unwrap();
            e.flush_l0().unwrap();
        }
        assert_eq!(e.manifest().segments.len(), 3);
        assert!(e.compact_all(0, None).unwrap().is_some());
        assert_eq!(e.manifest().segments.len(), 1);
        // A single segment is left alone.
        assert!(e.compact_all(0, None).unwrap().is_none());
        assert_eq!(e.export_confirmed_rows(false).unwrap().len(), 3);
    }

    fn reindex(from: u32) -> Vec<MigrationIR> {
        (1..=from)
            .map(|v| MigrationIR {
                from_version: v,
                to_version: v + 1,
                steps: vec![MigrationStepIR::Reindex { model: "Todo".into() }],
            })
            .collect()
    }

    #[test]
    fn migration_compaction_skips_when_nothing_to_rewrite() {
        let mut e = engine();
        // No segments: only the schema version moves.
        assert!(e.compact_all_with_migrations(todo_schema("title"), 2, &reindex(1), 0, None).unwrap().is_none());
        assert!(e.manifest().segments.is_empty());
        assert_eq!(e.schema_version(), 2);
        // One segment already at the target version: nothing to rewrite.
        e.commit_authoritative(None, put("t1", &[("title", "x")], &[])).unwrap();
        e.flush_l0().unwrap();
        assert_eq!(e.manifest().segments[0].schema_version, 2);
        let id = e.manifest().segments[0].id.clone();
        assert!(e.compact_all_with_migrations(todo_schema("title"), 2, &reindex(1), 0, None).unwrap().is_none());
        assert_eq!(e.manifest().segments[0].id, id);
        // One outdated segment is rewritten.
        assert!(e.compact_all_with_migrations(todo_schema("title"), 3, &reindex(2), 0, None).unwrap().is_some());
        assert_eq!(e.manifest().segments[0].schema_version, 3);
        // Two current segments are merged.
        e.commit_authoritative(None, put("t2", &[("title", "y")], &[])).unwrap();
        e.flush_l0().unwrap();
        assert!(e.compact_all_with_migrations(todo_schema("title"), 3, &reindex(2), 0, None).unwrap().is_some());
        assert_eq!(e.manifest().segments.len(), 1);
    }

    /// When confirmed rows change under pending edits (import, migration), the
    /// optimistic view is rebuilt on the new base.
    #[test]
    fn pending_edits_are_rebased_after_import_and_migration() {
        let mut e = engine();
        e.commit_authoritative(None, put("t1", &[("label", "old")], &[])).unwrap();
        e.flush_l0().unwrap();
        e.apply_local("p1", patch("t1", "status", "mine", None)).unwrap();

        // Import a segment that adds a field to the same row.
        let rows = BTreeMap::from([(RowKey::new("Todo", "t1"), seed(1, &[("note", "imported")]))]);
        let (bytes, _) = SegmentBuilder::default().build("imp", 0, &rows, &todo_schema("title"));
        e.import_segment(bytes, "imp", 0).unwrap();
        assert_eq!(field(&e, "t1", "note"), s("imported"));
        assert_eq!(field(&e, "t1", "status"), s("mine"));

        // Migration renames a confirmed field under the pending edit.
        let migrations = vec![MigrationIR {
            from_version: 1,
            to_version: 2,
            steps: vec![MigrationStepIR::RenameField {
                model: "Todo".into(),
                from: "label".into(),
                to: "title".into(),
            }],
        }];
        e.compact_all_with_migrations(todo_schema("title"), 2, &migrations, 0, None).unwrap().unwrap();
        assert_eq!(field(&e, "t1", "title"), s("old"));
        assert_eq!(field(&e, "t1", "label"), None);
        assert_eq!(field(&e, "t1", "status"), s("mine"));
    }

    #[test]
    fn purge_keeps_pending_ops_with_allowed_or_empty_groups() {
        let mut e = engine();
        e.commit_authoritative(None, put("t1", &[("title", "a")], &["g:eng"])).unwrap();
        e.apply_local("keep-allowed", patch("t1", "title", "b", Some(&["g:eng"]))).unwrap();
        e.apply_local("keep-mixed", patch("t1", "title", "c", Some(&["g:hr", "g:eng"]))).unwrap();
        e.apply_local("keep-plain", patch("t1", "title", "d", None)).unwrap();
        e.apply_local("drop-hr", patch("t2", "title", "e", Some(&["g:hr"]))).unwrap();
        e.apply_local("keep-public", patch("t3", "title", "f", Some(&[]))).unwrap();
        let allowed: BTreeSet<String> = ["g:eng".to_string()].into();
        e.purge_unauthorized_rows(&allowed).unwrap();
        let ids: Vec<&str> = e.pending_mutations().iter().map(|p| p.client_event_id.as_str()).collect();
        assert_eq!(ids, vec!["keep-allowed", "keep-mixed", "keep-plain", "keep-public"]);
        assert_eq!(field(&e, "t1", "title"), s("d"));
        assert_eq!(field(&e, "t3", "title"), s("f"));
        assert!(e.get("Todo", "t2").unwrap().is_none());
    }

    /// Reset keeps the schema version, and new writes after it survive reopen.
    #[test]
    fn reset_preserves_schema_version_and_accepts_new_writes() {
        let mut e = engine();
        e.set_schema_version(3).unwrap();
        e.commit_authoritative(None, put("t1", &[("title", "a")], &[])).unwrap();
        e.flush_l0().unwrap();
        e.commit_authoritative(None, put("t2", &[("title", "b")], &[])).unwrap();
        e.reset_confirmed_state().unwrap();
        assert_eq!(e.schema_version(), 3);
        assert_eq!(e.head_seq(), 0);
        e.commit_authoritative(None, put("n1", &[("title", "new")], &[])).unwrap();
        let e = reopen(e, todo_schema("title"));
        assert_eq!(e.schema_version(), 3);
        assert_eq!(field(&e, "n1", "title"), s("new"));
        assert!(e.get("Todo", "t1").unwrap().is_none());
        assert!(e.get("Todo", "t2").unwrap().is_none());
    }
}
