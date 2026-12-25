//! Built-in CRDT compaction (`BuiltInCrdtMerger`), range/composite index
//! scans, and full-text search across segments, memtable, and overlay.

use std::collections::BTreeMap;

use syncbase_core::{
    compact_segments, decode_wire, encode_wire, tokenize_full_text, BuiltInCrdtMerger, FieldSchema,
    FieldType, FieldValue, FractionalOrder, IndexSchema, LoadStrategy, LwwSet, MemoryObjectStore,
    MemoryWalStore, ModelSchema, MutationOp, ObjectStore, PnCounter, RowKey, SchemaDescriptor,
    FilterExpr, QuerySpec, SegmentReader, SyncFilter, SyncbaseEngine, Value, WireValue,
};

#[path = "common/ids.rs"]
mod ids;
use ids::{name_of, rid};

type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

fn field(name: &str, field_type: FieldType) -> FieldSchema {
    FieldSchema {
        name: name.into(),
        field_type,
        indexed: false,
        lazy: false,
        crdt_codec: None,
        full_text: false,
    }
}

fn schema() -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Doc".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![
            FieldSchema {
                full_text: true,
                ..field("title", FieldType::String)
            },
            FieldSchema {
                indexed: true,
                ..field("priority", FieldType::Number)
            },
            FieldSchema {
                indexed: true,
                ..field("due", FieldType::String)
            },
            field("team", FieldType::String),
            FieldSchema {
                crdt_codec: Some("pn-counter".into()),
                ..field("votes", FieldType::Crdt)
            },
            FieldSchema {
                crdt_codec: Some("lww_set".into()),
                ..field("labels", FieldType::Crdt)
            },
            FieldSchema {
                crdt_codec: Some("fractional-order".into()),
                ..field("order", FieldType::Crdt)
            },
            FieldSchema {
                crdt_codec: Some("loro".into()),
                ..field("body", FieldType::Crdt)
            },
            field("notes", FieldType::Crdt),
        ],
        indexes: vec![IndexSchema {
            name: "team_due".into(),
            fields: vec!["team".into(), "due".into()],
        }],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

fn engine() -> Engine {
    SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap()
}

fn fields(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

fn put(id: &str, title: &str, priority: i64, team: &str, due: &str) -> MutationOp {
    put_in(id, title, priority, team, due, &[])
}

fn put_in(
    id: &str,
    title: &str,
    priority: i64,
    team: &str,
    due: &str,
    groups: &[&str],
) -> MutationOp {
    MutationOp::Put {
        model: "Doc".into(),
        id: rid(id),
        fields: fields(&[
            ("title", Value::String(title.into())),
            ("priority", Value::I64(priority)),
            ("team", Value::String(team.into())),
            ("due", Value::String(due.into())),
        ]),
        sync_groups: groups.iter().map(|g| g.to_string()).collect(),
    }
}

fn patch(id: &str, pairs: &[(&str, Value)]) -> MutationOp {
    MutationOp::Patch {
        model: "Doc".into(),
        id: rid(id),
        fields: fields(pairs),
        sync_groups: None,
    }
}

fn del(id: &str) -> MutationOp {
    MutationOp::Delete {
        model: "Doc".into(),
        id: rid(id),
        sync_groups: None,
    }
}

fn crdt(id: &str, field: &str, update: Vec<u8>) -> MutationOp {
    MutationOp::CrdtUpdate {
        model: "Doc".into(),
        id: rid(id),
        field: field.into(),
        update,
        sync_groups: None,
    }
}

fn commit(e: &mut Engine, op: MutationOp) {
    e.commit_authoritative(None, op).unwrap();
}

fn ids(rows: &[(RowKey, syncbase_core::RowState)]) -> Vec<String> {
    rows.iter().map(|(k, _)| name_of(&k.id)).collect()
}

/// Ids of the optimistic view's rows whose title holds every token of `q`,
/// in id order.
fn search(e: &Engine, q: &str, limit: Option<usize>, sf: Option<&SyncFilter>) -> Vec<String> {
    let mut spec = QuerySpec::new("Doc").with_filter(FilterExpr::text(Some("title".into()), q));
    spec.limit = limit;
    let res = e.view().query(&spec, sf).unwrap();
    res.hits.into_iter().map(|h| name_of(&h.id)).collect()
}

fn crdt_state(e: &Engine, id: &str, field: &str) -> syncbase_core::CrdtFieldState {
    let row = e.get_raw_confirmed("Doc", &rid(id)).unwrap().unwrap();
    match &row.fields[field].value {
        FieldValue::Crdt(s) => s.clone(),
        other => panic!("expected CRDT field, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// 1. BuiltInCrdtMerger
// ---------------------------------------------------------------------------

#[test]
fn compaction_folds_builtin_crdt_updates_into_one_checkpoint() {
    let mut e = engine();
    commit(&mut e, put("d1", "x", 1, "eng", "2026-01-01"));

    // Three replicas bump the counter, in three separate L0 segments.
    let mut expected_counter = PnCounter::default();
    let mut expected_set = LwwSet::default();
    let mut expected_order = FractionalOrder::default();
    for (i, replica) in ["a", "b", "c"].iter().enumerate() {
        let mut c = PnCounter::default();
        c.increment(replica, (i + 1) as f64);
        expected_counter.increment(replica, (i + 1) as f64);
        commit(&mut e, crdt("d1", "votes", encode_wire(&c.to_state())));

        let mut s = LwwSet::default();
        s.add(&format!("label-{i}"), i as f64 + 1.0);
        expected_set.add(&format!("label-{i}"), i as f64 + 1.0);
        commit(&mut e, crdt("d1", "labels", encode_wire(&s.to_state())));

        let mut o = FractionalOrder::default();
        let prev = expected_order.ordered_ids().last().cloned();
        let key = expected_order
            .move_between(&format!("item-{i}"), prev.as_deref(), None, 1.0)
            .unwrap();
        o.positions.insert(
            &format!("item-{i}"),
            expected_order
                .positions
                .get(&format!("item-{i}"))
                .unwrap()
                .clone(),
        );
        assert!(!key.is_empty());
        commit(&mut e, crdt("d1", "order", encode_wire(&o.to_state())));

        commit(&mut e, crdt("d1", "body", vec![b'b', i as u8]));
        commit(&mut e, crdt("d1", "notes", vec![b'n', i as u8]));
        e.flush_l0().unwrap().unwrap();
    }
    let head = e.head_seq();
    assert_eq!(e.manifest().segments.len(), 3);
    assert_eq!(crdt_state(&e, "d1", "votes").updates.len(), 3);

    // L0 -> L1 with the default (schema-driven) merger.
    let meta = e.compact_all(0, None).unwrap().unwrap();
    assert_eq!(meta.level, 1);
    assert_eq!(e.manifest().segments.len(), 1);

    let votes = crdt_state(&e, "d1", "votes");
    assert!(votes.updates.is_empty());
    assert!(votes.checkpoint_covered_seq > 1 && votes.checkpoint_covered_seq <= head);
    let mut got = PnCounter::default();
    got.merge_state(&decode_wire(&votes.checkpoint).unwrap())
        .unwrap();
    assert_eq!(got.value(), 6.0);
    assert_eq!(votes.checkpoint, encode_wire(&expected_counter.to_state()));

    let labels = crdt_state(&e, "d1", "labels");
    assert!(labels.updates.is_empty());
    assert!(labels.checkpoint_covered_seq > 1);
    let mut got = LwwSet::default();
    got.merge_state(&decode_wire(&labels.checkpoint).unwrap())
        .unwrap();
    assert_eq!(got.values(), expected_set.values());

    let order = crdt_state(&e, "d1", "order");
    assert!(order.updates.is_empty());
    assert!(order.checkpoint_covered_seq > 1);
    let mut got = FractionalOrder::default();
    got.merge_state(&decode_wire(&order.checkpoint).unwrap())
        .unwrap();
    assert_eq!(got.ordered_ids(), vec!["item-0", "item-1", "item-2"]);

    // Unknown (`loro`) and unset codecs stay append-only.
    for f in ["body", "notes"] {
        let s = crdt_state(&e, "d1", f);
        assert!(s.checkpoint.is_empty(), "{f}");
        assert_eq!(s.checkpoint_covered_seq, 0, "{f}");
        assert_eq!(s.updates.len(), 3, "{f}");
    }

    // A later update folds onto the checkpoint on the next compaction.
    let mut c = PnCounter::default();
    c.increment("a", 10.0);
    commit(&mut e, crdt("d1", "votes", encode_wire(&c.to_state())));
    e.flush_l0().unwrap().unwrap();
    assert_eq!(crdt_state(&e, "d1", "votes").updates.len(), 1);
    e.compact_all(0, None).unwrap().unwrap();
    let votes = crdt_state(&e, "d1", "votes");
    assert!(votes.updates.is_empty());
    assert_eq!(votes.checkpoint_covered_seq, e.head_seq());
    let mut got = PnCounter::default();
    got.merge_state(&decode_wire(&votes.checkpoint).unwrap())
        .unwrap();
    assert_eq!(got.value(), 15.0); // a: max(1, 10) + b: 2 + c: 3
}

/// States that decode but lack what the codec needs, and bytes that are no state.
fn damaged() -> Vec<(&'static str, &'static str, Vec<u8>)> {
    let state = |json: &[(&str, WireValue)]| encode_wire(&WireValue::Object(json.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()));
    let one = |k: &str, v| WireValue::Object(vec![(k.to_string(), v)]);
    let none = || WireValue::Object(vec![]);
    vec![
        ("votes", "pn_counter", vec![1, 2, 3]),
        ("votes", "pn_counter", state(&[("p", none())])),
        ("votes", "pn_counter", state(&[("p", none()), ("n", one("a", WireValue::Null))])),
        ("labels", "lww_set", state(&[("adds", none()), ("removes", WireValue::Int(1))])),
        ("order", "fractional_order", state(&[("positions", one("a", one("key", WireValue::String("a0".into()))))])),
    ]
}

#[test]
fn a_local_write_with_bytes_that_are_not_of_the_codec_is_refused() {
    let mut e = engine();
    for (field, codec, bytes) in damaged() {
        let why = format!("the bytes for 'Doc.{field}' are not of codec '{codec}'");
        let checkpoint = MutationOp::CrdtCheckpoint { model: "Doc".into(), id: rid("d1"), field: field.into(), checkpoint: bytes.clone(), covered_seq: 0, sync_groups: None };
        let batch = MutationOp::Batch { model: "Doc".into(), id: rid("d1"), ops: vec![crdt("d1", field, bytes.clone())], sync_groups: None };
        for (op, what) in [(crdt("d1", field, bytes), "update"), (checkpoint, "checkpoint"), (batch, "update")] {
            assert_eq!(e.apply_local("x", op).unwrap_err().to_string(), format!("validation error: invalid CRDT {what}: {why}"));
        }
    }
    assert!(e.pending_mutations().is_empty());
    // Empty updates say nothing, and nobody here knows the other codecs.
    for (field, bytes) in [("votes", vec![]), ("body", vec![1, 2, 3]), ("notes", vec![255])] {
        e.apply_local(field, crdt("d1", field, bytes)).unwrap();
    }
}

/// Objects that can stop to be readable.
struct Unread(MemoryObjectStore, std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Unread {
    fn check(&self) -> syncbase_core::Result<()> {
        let fails = self.1.load(std::sync::atomic::Ordering::SeqCst);
        if fails { Err(syncbase_core::Error::Storage("unread".into())) } else { Ok(()) }
    }
}

impl ObjectStore for Unread {
    fn put(&self, key: &str, data: Vec<u8>) -> syncbase_core::Result<()> { self.0.put(key, data) }
    fn get(&self, key: &str) -> syncbase_core::Result<Vec<u8>> { self.check()?; self.0.get(key) }
    fn get_range(&self, key: &str, at: u64, len: usize) -> syncbase_core::Result<Vec<u8>> { self.check()?; self.0.get_range(key, at, len) }
    fn len(&self, key: &str) -> syncbase_core::Result<u64> { self.0.len(key) }
    fn delete(&self, key: &str) -> syncbase_core::Result<()> { self.0.delete(key) }
    fn list_prefix(&self, prefix: &str) -> syncbase_core::Result<Vec<String>> { self.0.list_prefix(prefix) }
}

/// Every flush of such a store failed once the row was due for compaction.
#[test]
fn a_store_with_bytes_that_are_not_of_the_codec_compacts_and_keeps_them() {
    let good = encode_wire(&PnCounter::default().to_state());
    let unread = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut e = SyncbaseEngine::open(schema(), Unread(MemoryObjectStore::new(), unread.clone()), MemoryWalStore::new()).unwrap();
    let mut held: BTreeMap<&str, Vec<(u64, Vec<u8>)>> = BTreeMap::new();
    for (field, _, bytes) in damaged() {
        for (id, bytes) in [("d1", bytes), ("d2", good.clone())] {
            let field = if id == "d2" { "votes" } else { field };
            let seq = e.commit_authoritative(None, crdt(id, field, bytes.clone())).unwrap().seq;
            if id == "d1" { held.entry(field).or_default().push((seq, bytes)); }
            e.flush_l0().unwrap();
        }
    }
    let states = |e: &SyncbaseEngine<Unread, MemoryWalStore>, id: &str| -> BTreeMap<String, syncbase_core::CrdtFieldState> {
        let row = e.get_raw_confirmed("Doc", &rid(id)).unwrap().unwrap();
        row.fields.into_iter().filter_map(|(f, x)| match x.value { FieldValue::Crdt(s) => Some((f, s)), _ => None }).collect()
    };
    for _ in 0..2 {
        // A read that fails is no damaged update: the job fails, and can be tried again.
        e.commit_authoritative(None, put("d3", "x", 1, "eng", "")).unwrap();
        e.flush_l0().unwrap();
        unread.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(e.compact_all(0, None), Err(syncbase_core::Error::Storage(_))));
        unread.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(e.compact_all(0, None).unwrap().is_some());
        for (field, state) in states(&e, "d1") {
            assert_eq!((state.checkpoint, &state.updates), (vec![], &held[field.as_str()]), "{field}");
        }
        let fine = &states(&e, "d2")["votes"];
        assert_eq!((&fine.checkpoint, fine.updates.len()), (&good, 0));
        let (o, w) = e.into_stores();
        e = SyncbaseEngine::open(schema(), o, w).unwrap();
    }
}

#[test]
fn stateless_compact_segments_with_builtin_merger() {
    let s = schema();
    let mut e = engine();
    let mut c1 = PnCounter::default();
    c1.increment("a", 2.0);
    commit(&mut e, crdt("d1", "votes", encode_wire(&c1.to_state())));
    e.flush_l0().unwrap();
    let mut c2 = PnCounter::default();
    c2.decrement("b", 5.0);
    commit(&mut e, crdt("d1", "votes", encode_wire(&c2.to_state())));
    e.flush_l0().unwrap();
    let ids: Vec<String> = e.manifest().segments.iter().map(|m| m.id.clone()).collect();
    let (bytes, _) = compact_segments(
        e.objects(),
        &ids,
        &s,
        0,
        &BuiltInCrdtMerger::new(&s),
        "out",
        1,
    )
    .unwrap();
    let store = MemoryObjectStore::new();
    store.put("out", bytes).unwrap();
    let footer = SegmentReader::read_footer(&store, "out").unwrap();
    let row = SegmentReader::get(&store, "out", &footer, &RowKey::new("Doc", rid("d1")))
        .unwrap()
        .unwrap();
    let FieldValue::Crdt(state) = &row.fields["votes"].value else {
        panic!("crdt");
    };
    assert!(state.updates.is_empty());
    assert_eq!(state.checkpoint_covered_seq, 2);
    let mut got = PnCounter::default();
    got.merge_state(&decode_wire(&state.checkpoint).unwrap())
        .unwrap();
    assert_eq!(got.value(), -3.0);
}

// ---------------------------------------------------------------------------
// 2. Range / composite / full-text queries
// ---------------------------------------------------------------------------

/// Rows spread across an L1 segment, an L0 segment, the memtable, and the
/// optimistic overlay.
fn populated() -> Engine {
    let mut e = engine();
    commit(&mut e, put("a", "Fix login bug", 1, "eng", "2026-01-05"));
    commit(
        &mut e,
        put("b", "Login page redesign", 3, "design", "2026-02-01"),
    );
    commit(
        &mut e,
        put("c", "Bug bash: login + signup", 5, "eng", "2026-01-20"),
    );
    e.flush_l0().unwrap();
    commit(&mut e, put("d", "Signup flow copy", 2, "eng", "2026-03-01"));
    commit(
        &mut e,
        put("e", "Database migration", 4, "infra", "2026-01-10"),
    );
    e.flush_l0().unwrap();
    e.compact_all(0, None).unwrap().unwrap();
    commit(
        &mut e,
        put("f", "Login rate limiting", 6, "eng", "2026-02-15"),
    );
    e.flush_l0().unwrap();
    commit(
        &mut e,
        put("g", "Login audit log", 7, "infra", "2026-04-01"),
    );
    e
}

#[test]
fn single_field_range_scans_ascending_descending_exclusive_and_limit() {
    let e = populated();
    let all = e
        .scan_index_range("Doc", "priority", None, None, true, true, None, false, None)
        .unwrap();
    assert_eq!(ids(&all), ["a", "d", "b", "e", "c", "f", "g"]);

    let mid = e
        .scan_index_range(
            "Doc",
            "priority",
            Some("2"),
            Some("5"),
            true,
            true,
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(ids(&mid), ["d", "b", "e", "c"]);

    let excl = e
        .scan_index_range(
            "Doc",
            "priority",
            Some("2"),
            Some("5"),
            false,
            false,
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(ids(&excl), ["b", "e"]);

    let desc = e
        .scan_index_range(
            "Doc",
            "priority",
            Some("2"),
            None,
            true,
            true,
            Some(3),
            true,
            None,
        )
        .unwrap();
    assert_eq!(ids(&desc), ["g", "f", "c"]);

    let first_two = e
        .scan_index_range(
            "Doc",
            "due",
            None,
            Some("2026-02-01"),
            true,
            false,
            Some(2),
            false,
            None,
        )
        .unwrap();
    assert_eq!(ids(&first_two), ["a", "e"]);
}

#[test]
fn composite_prefix_and_range_scans() {
    let e = populated();
    let eng = e
        .scan_index_range(
            "Doc",
            "team_due",
            Some("eng\x1f"),
            Some("eng\x1f\u{10ffff}"),
            true,
            true,
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(ids(&eng), ["a", "c", "f", "d"]);

    let eng_q1 = e
        .scan_index_range(
            "Doc",
            "team_due",
            Some("eng\x1f2026-01-10"),
            Some("eng\x1f2026-02-28"),
            true,
            true,
            None,
            true,
            None,
        )
        .unwrap();
    assert_eq!(ids(&eng_q1), ["f", "c"]);
}

#[test]
fn range_scans_never_return_stale_lower_layer_keys() {
    let mut e = populated();
    // Confirmed edit in the memtable moves `a` out of the [1, 2] range;
    // confirmed delete hides `d` (still indexed in the L1 segment).
    commit(&mut e, patch("a", &[("priority", Value::I64(9))]));
    commit(&mut e, del("d"));
    let low = e
        .scan_index_range(
            "Doc",
            "priority",
            Some("1"),
            Some("2"),
            true,
            true,
            None,
            false,
            None,
        )
        .unwrap();
    assert!(low.is_empty(), "{:?}", ids(&low));

    // Optimistic overlay edits: `b` moves into range, `c` is deleted.
    e.apply_local("l1", patch("b", &[("priority", Value::I64(1))]))
        .unwrap();
    e.apply_local("l2", del("c")).unwrap();
    let low = e
        .scan_index_range(
            "Doc",
            "priority",
            Some("1"),
            Some("5"),
            true,
            true,
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(ids(&low), ["b", "e"]);
    let high = e
        .scan_index_range(
            "Doc",
            "priority",
            Some("6"),
            None,
            true,
            true,
            None,
            true,
            None,
        )
        .unwrap();
    assert_eq!(ids(&high), ["a", "g", "f"]);

    // Confirmed view (no overlay) still sees `c` and `b`'s old priority.
    let confirmed = e
        .confirmed_view()
        .scan_index_range(
            "Doc",
            "priority",
            Some("3"),
            Some("5"),
            true,
            true,
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(ids(&confirmed), ["b", "e", "c"]);
}

#[test]
fn range_scan_respects_sync_filter() {
    let mut e = engine();
    commit(&mut e, put_in("p", "public", 1, "eng", "d", &[]));
    commit(&mut e, put_in("s", "secret", 2, "eng", "d", &["team:sec"]));
    commit(&mut e, put_in("o", "open", 3, "eng", "d", &["team:open"]));
    e.flush_l0().unwrap();
    let filter = SyncFilter {
        sync_groups: ["team:open".to_string()].into_iter().collect(),
        ..Default::default()
    };
    let rows = e
        .scan_index_range(
            "Doc",
            "priority",
            None,
            None,
            true,
            true,
            None,
            false,
            Some(&filter),
        )
        .unwrap();
    assert_eq!(ids(&rows), ["p", "o"]);
    let hits = search(&e, "secret", None, Some(&filter));
    assert!(hits.is_empty());
}

#[test]
fn tokenizer_splits_lowercases_dedups_and_sorts() {
    assert_eq!(
        tokenize_full_text("Bug bash: LOGIN + login/Signup — Ünïcode café 42"),
        ["42", "bash", "bug", "café", "login", "signup", "ünïcode"]
    );
    assert!(tokenize_full_text("  -- ++ ").is_empty());
}

#[test]
fn full_text_multi_token_search_across_layers_with_updates_and_deletes() {
    let mut e = populated();
    let hits = search(&e, "login", None, None);
    assert_eq!(hits, ["a", "b", "c", "f", "g"]);
    let hits = search(&e, "LOGIN bug", None, None);
    assert_eq!(hits, ["a", "c"]);
    let hits = search(&e, "login", Some(2), None);
    assert_eq!(hits, ["a", "b"]);
    assert!(search(&e, "login nothing", None, None).is_empty());
    // A token-less text filter is no constraint (the removed
    // `search_full_text` returned nothing instead).
    assert_eq!(search(&e, " !! ", None, None).len(), 7);

    // Confirmed memtable edit: `a` no longer mentions login; delete `c`.
    commit(
        &mut e,
        patch("a", &[("title", Value::String("Fix logout bug".into()))]),
    );
    commit(&mut e, del("c"));
    // Optimistic overlay: `d` gains both tokens, `f` is deleted.
    e.apply_local(
        "l1",
        patch(
            "d",
            &[("title", Value::String("Signup bug after login".into()))],
        ),
    )
    .unwrap();
    e.apply_local("l2", del("f")).unwrap();

    let hits = search(&e, "login", None, None);
    assert_eq!(hits, ["b", "d", "g"]);
    let hits = search(&e, "bug login", None, None);
    assert_eq!(hits, ["d"]);
    let hits = search(&e, "logout", None, None);
    assert_eq!(hits, ["a"]);

    // Tokens are also queryable as an ordinary `__ft:` range index.
    let pref = e
        .scan_index_range(
            "Doc",
            "__ft:title",
            Some("log"),
            Some("log\u{10ffff}"),
            true,
            true,
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(ids(&pref), ["g", "b", "d", "a"]); // "log" < "login" < "logout"

    // Everything survives flush + compaction.
    e.flush_l0().unwrap();
    e.compact_all(0, None).unwrap();
    let hits = search(&e, "bug login", None, None);
    assert_eq!(hits, ["d"]);
}
