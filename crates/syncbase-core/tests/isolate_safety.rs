//! Isolate-safety & metamorphic-query invariants for Cloudflare 128 MB isolates.
//!
//! Guards every untrusted parser against memory amplification (LZ4 size-header
//! bombs, corrupt `DataBlockEntry.row_count = u32::MAX`, quadratic `IndexBlock`
//! `total_frames` blowup, huge length prefixes), deep recursion (`FilterExpr`
//! and `SBW1`), and metamorphic query law violations.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use proptest::prelude::*;
use syncbase_core::codec::BinWriter;
use syncbase_core::index::{IndexBlock, IndexReader};
use syncbase_core::query::FilterExpr;
use syncbase_core::segment::DataBlockEntry;
use syncbase_core::wire::{decode_wire, SBW1_MAGIC};
use syncbase_core::{
    FieldSchema, FieldType, IndexSchema, LoadStrategy, MemoryObjectStore,
    MemoryWalStore, ModelSchema, MutationOp, NullsOrder, QueryLimits, QuerySpec, RowKey,
    SchemaDescriptor, SegmentFooter, SegmentReader, SortDirection, SortField, SyncFilter,
    SyncbaseEngine, Value, SEGMENT_VERSION,
};

/// Counting global allocator tracking peak/cumulative bytes allocated during
/// hostile-input parsing tests so allocation bombs fail deterministically
/// instead of OOM-killing a 128 MB Durable Object isolate.
struct CountingAlloc;

static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);
static MAX_SINGLE_ALLOC: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let size = layout.size();
        ALLOC_BYTES.fetch_add(size, Ordering::Relaxed);
        MAX_SINGLE_ALLOC.fetch_max(size, Ordering::Relaxed);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

fn reset_alloc_stats() {
    ALLOC_BYTES.store(0, Ordering::SeqCst);
    MAX_SINGLE_ALLOC.store(0, Ordering::SeqCst);
}

#[test]
fn lz4_decompression_bomb_is_rejected_without_large_allocation() {
    // A 12-byte compressed segment block claiming 64 MiB uncompressed.
    let mut bomb = Vec::new();
    bomb.extend_from_slice(&(64u32 * 1024 * 1024).to_le_bytes());
    bomb.extend_from_slice(&[0u8; 8]);
    let crc = crc32fast::hash(&bomb);

    reset_alloc_stats();
    let res = SegmentReader::decode_data_block_with_doc_ids(&bomb, crc, true, SEGMENT_VERSION);
    let max_alloc = MAX_SINGLE_ALLOC.load(Ordering::SeqCst);
    assert!(res.is_err(), "LZ4 bomb must fail cleanly");
    assert!(
        max_alloc < 1024 * 1024,
        "LZ4 bomb allocated {max_alloc} bytes in a single allocation"
    );
}

#[test]
fn corrupt_footer_row_count_does_not_oom_on_data_block_decode() {
    let footer = SegmentFooter {
        min_seq: 1,
        max_seq: 1,
        row_count: u64::MAX,
        version: SEGMENT_VERSION,
        schema_version: 1,
        data_blocks: vec![],
        sync_groups: vec![],
        key_bloom: None,
        cache: Default::default(),
        transformer: Default::default(),
    };
    let entry = DataBlockEntry {
        min_key: RowKey::new("A", "a"),
        max_key: RowKey::new("A", "z"),
        offset: 0,
        len: 4,
        crc32: crc32fast::hash(&[0, 0, 0, 0]),
        row_count: u32::MAX, // Hostile footer claiming 4 billion rows!
        compressed: false,
    };

    reset_alloc_stats();
    let res = SegmentReader::decode_data_block_of(&[0, 0, 0, 0], "hostile", &footer, &entry);
    let max_alloc = MAX_SINGLE_ALLOC.load(Ordering::SeqCst);
    // Must not allocate 4B entries!
    assert!(
        max_alloc < 1024 * 1024,
        "hostile row_count triggered {max_alloc}-byte allocation"
    );
    let _ = res;
}

#[test]
fn quadratic_index_block_frame_counts_do_not_oom() {
    // Construct an IndexBlock claiming many lists where each list individually claims
    // `remaining / 4` frames, which used to sum quadratically before `Vec::with_capacity`.
    let mut w = BinWriter::new();
    let list_n = 200u64;
    w.write_varint(list_n);
    for i in 0..list_n {
        if i == 0 {
            w.write_u8(0); // fresh model + index
            w.write_varint(1);
            w.write_raw(b"M");
            w.write_varint(1);
            w.write_raw(b"I");
        } else {
            w.write_u8(0x01 | 0x02); // FLAG_SAME_MODEL | FLAG_SAME_INDEX
        }
        w.write_varint(0); // shared prefix
        let key = format!("{i:04}");
        w.write_varint(key.len() as u64);
        w.write_raw(key.as_bytes());
        w.write_varint(500); // claims 500 frames per list -> 100,000 frames total!
    }
    // Pad tail so each individual list sees enough bytes, while total_frames * 4 far exceeds tail.
    w.write_raw(&vec![0u8; 4096]);
    let raw = w.into_bytes();

    reset_alloc_stats();
    let res = IndexBlock::parse(raw);
    let max_alloc = MAX_SINGLE_ALLOC.load(Ordering::SeqCst);
    assert!(res.is_err(), "quadratic total_frames block must be rejected");
    assert!(
        max_alloc < 1024 * 1024,
        "quadratic index block allocated {max_alloc} bytes"
    );
}

#[test]
fn hostile_index_lz4_bomb_and_trailer_rejected_without_allocation() {
    let mut bomb = Vec::new();
    bomb.extend_from_slice(&(64u32 * 1024 * 1024).to_le_bytes());
    bomb.extend_from_slice(&[0u8; 8]);
    let entry = syncbase_core::index::BlockEntry {
        first_key: syncbase_core::PostingKey::index("M", "I", "a"),
        first_doc: 1,
        last_key: syncbase_core::PostingKey::index("M", "I", "z"),
        last_doc: 10,
        offset: 0,
        len: bomb.len() as u32,
        crc32: crc32fast::hash(&bomb),
        compressed: true,
        posting_count: 10,
        bound: None,
    };

    reset_alloc_stats();
    let res = IndexReader::decode_block(&bomb, &entry);
    let max_alloc = MAX_SINGLE_ALLOC.load(Ordering::SeqCst);
    assert!(res.is_err(), "index LZ4 bomb must fail cleanly");
    assert!(
        max_alloc < 1024 * 1024,
        "index LZ4 bomb allocated {max_alloc} bytes"
    );
}

#[test]
fn deep_sbw1_and_filter_nesting_are_rejected() {
    // 600 nested SBW1 arrays exceed the 512 depth cap.
    let mut frame = Vec::from(SBW1_MAGIC);
    for _ in 0..600 {
        frame.push(0x08); // TAG_ARRAY
        frame.push(0x01); // len = 1
    }
    frame.push(0x00); // TAG_NULL
    assert!(decode_wire(&frame).is_err());

    // 40 nested FilterExpr::Not exceed the default QueryLimits::max_depth (32).
    let mut expr = FilterExpr::All;
    for _ in 0..40 {
        expr = FilterExpr::Not {
            clause: Box::new(expr),
        };
    }
    let spec = QuerySpec {
        model: "Task".into(),
        distinct_by: None,
        filter: Some(expr),
        sort: vec![],
        limit: Some(10),
        offset: Some(0),
        after: None,
        select: None,
        include_total: false,
        aggregate: None,
    };
    assert!(spec.validate(&QueryLimits::default()).is_err());
}

fn task_schema() -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Task".into(),
        load_strategy: LoadStrategy::Instant,
        fields: vec![
            FieldSchema {
                name: "title".into(),
                field_type: FieldType::String,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: true,
            },
            FieldSchema {
                name: "team".into(),
                field_type: FieldType::String,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
            FieldSchema {
                name: "votes".into(),
                field_type: FieldType::Number,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
        ],
        indexes: vec![IndexSchema {
            name: "team_votes".into(),
            fields: vec!["team".into(), "votes".into()],
        }],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

fn arb_filter(depth: u32) -> BoxedStrategy<FilterExpr> {
    let leaf = prop_oneof![
        Just(FilterExpr::All),
        prop_oneof![Just("eng"), Just("ops"), Just("design")].prop_map(|t| FilterExpr::Eq {
            field: "team".into(),
            value: Value::String(t.into()),
        }),
        (-2i64..4).prop_map(|v| FilterExpr::Eq {
            field: "votes".into(),
            value: Value::I64(v),
        }),
        (-2i64..4, -2i64..4).prop_map(|(a, b)| FilterExpr::Range {
            field: "votes".into(),
            gt: None,
            gte: Some(Value::I64(a.min(b))),
            lt: None,
            lte: Some(Value::I64(a.max(b))),
        }),
        prop_oneof![Just("alpha"), Just("beta"), Just("gamma")].prop_map(|w| FilterExpr::Text {
            field: Some("title".into()),
            query: w.into(),
            prefix: false,
        }),
    ];
    if depth == 0 {
        leaf.boxed()
    } else {
        prop_oneof![
            leaf,
            (arb_filter(depth - 1), arb_filter(depth - 1)).prop_map(|(a, b)| FilterExpr::And {
                clauses: vec![a, b]
            }),
            (arb_filter(depth - 1), arb_filter(depth - 1)).prop_map(|(a, b)| FilterExpr::Or {
                clauses: vec![a, b]
            }),
            arb_filter(depth - 1).prop_map(|c| FilterExpr::Not { clause: Box::new(c) }),
        ]
        .boxed()
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, failure_persistence: None, ..ProptestConfig::default() })]

    /// Metamorphic laws on random flushed/compacted workloads + arbitrary filters:
    /// 1. `count(All) == count(P) + count(!P)`
    /// 2. `ids(P && Q) == ids(P) ∩ ids(Q)`
    /// 3. `ids(P || Q) == ids(P) ∪ ids(Q)`
    /// 4. Keyset-cursor pagination with page size 3 unions to the exact full sorted scan.
    #[test]
    fn metamorphic_query_laws_hold_over_flushed_and_hot_rows(
        rows in prop::collection::vec((0u8..12, 0u8..3, -2i64..4, 0u8..3, 0u8..2), 1..20),
        p in arb_filter(2),
        q in arb_filter(2),
        use_sync_filter in any::<bool>(),
    ) {
        let mut engine = SyncbaseEngine::open(task_schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
        let teams = ["eng", "ops", "design"];
        let words = ["alpha", "beta", "gamma"];
        for (idx, (id, team, votes, word, grp)) in rows.into_iter().enumerate() {
            let mut fields = BTreeMap::new();
            fields.insert("title".into(), Value::String(words[word as usize].into()));
            fields.insert("team".into(), Value::String(teams[team as usize].into()));
            fields.insert("votes".into(), Value::I64(votes));
            let op = MutationOp::Put {
                model: "Task".into(),
                id: format!("r{id:02}"),
                fields,
                sync_groups: vec![format!("g:{grp}")],
            };
            engine.commit_authoritative(None, op).unwrap();
            if idx == 5 {
                engine.flush_l0().unwrap();
            } else if idx == 12 {
                engine.flush_l0().unwrap();
                engine.compact_all(0, None).unwrap();
            }
        }

        let sf = if use_sync_filter {
            Some(SyncFilter {
                sync_groups: BTreeSet::from(["g:0".to_string()]),
                subscriptions: BTreeSet::new(),
            })
        } else {
            None
        };
        let run = |f: FilterExpr| -> (BTreeSet<String>, u64) {
            let spec = QuerySpec {
                model: "Task".into(),
                distinct_by: None,
                filter: Some(f),
                sort: vec![SortField {
                    field: "votes".into(),
                    direction: SortDirection::Asc,
                    nulls: NullsOrder::Last,
                }],
                limit: Some(100),
                offset: Some(0),
                after: None,
                select: None,
                include_total: true,
                aggregate: None,
            };
            let res = engine.view().query(&spec, sf.as_ref()).unwrap();
            let ids = res.hits.into_iter().map(|h| h.id).collect();
            (ids, res.total.unwrap() as u64)
        };

        let (all_ids, all_n) = run(FilterExpr::All);
        let (p_ids, p_n) = run(p.clone());
        let (not_p_ids, not_p_n) = run(FilterExpr::Not { clause: Box::new(p.clone()) });
        let (q_ids, _) = run(q.clone());
        let (and_ids, _) = run(FilterExpr::And { clauses: vec![p.clone(), q.clone()] });
        let (or_ids, _) = run(FilterExpr::Or { clauses: vec![p.clone(), q.clone()] });

        prop_assert_eq!(p_n + not_p_n, all_n);
        prop_assert!(p_ids.is_disjoint(&not_p_ids));
        prop_assert_eq!(p_ids.union(&not_p_ids).cloned().collect::<BTreeSet<_>>(), all_ids);
        prop_assert_eq!(and_ids, p_ids.intersection(&q_ids).cloned().collect());
        prop_assert_eq!(or_ids, p_ids.union(&q_ids).cloned().collect());

        // Cursor pagination equivalence: page size 3 must reproduce full sorted order without duplicates or gaps.
        let full_spec = QuerySpec {
            model: "Task".into(),
            distinct_by: None,
            filter: Some(p.clone()),
            sort: vec![SortField {
                field: "votes".into(),
                direction: SortDirection::Desc,
                nulls: NullsOrder::Last,
            }],
            limit: Some(100),
            offset: Some(0),
            after: None,
            select: None,
            include_total: true,
            aggregate: None,
        };
        let full = engine.view().query(&full_spec, sf.as_ref()).unwrap();
        let full_order: Vec<String> = full.hits.into_iter().map(|h| h.id).collect();

        let mut paged_order = Vec::new();
        let mut cursor = None;
        for _ in 0..20 {
            let page = engine
                .view()
                .query(
                    &QuerySpec {
                        limit: Some(3),
                        after: cursor.clone(),
                        ..full_spec.clone()
                    },
                    sf.as_ref(),
                )
                .unwrap();
            paged_order.extend(page.hits.into_iter().map(|h| h.id));
            if page.next_cursor.is_none() {
                break;
            }
            cursor = page.next_cursor;
        }
        prop_assert_eq!(paged_order, full_order);
    }
}
