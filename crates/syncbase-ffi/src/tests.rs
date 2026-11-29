use serde_json::{json, Value as Json};

use super::*;

fn schema_json() -> String {
    json!({
        "models": {
            "Issue": {
                "name": "Issue",
                "fields": [
                    { "name": "title", "fieldType": "string", "fullText": true },
                    { "name": "priority", "fieldType": "number", "indexed": true },
                    { "name": "teamId", "fieldType": "string", "indexed": true },
                    { "name": "votes", "fieldType": "crdt", "crdtCodec": "pn-counter" },
                    { "name": "body", "fieldType": "crdt", "crdtCodec": "yrs" }
                ],
                "indexes": [{ "name": "team_priority", "fields": ["teamId", "priority"] }]
            }
        }
    })
    .to_string()
}

fn put(id: &str, title: &str, priority: i64, team: &str) -> String {
    json!({
        "op": "put", "model": "Issue", "id": id,
        "fields": {
            "title": { "t": "String", "v": title },
            "priority": { "t": "I64", "v": priority },
            "teamId": { "t": "String", "v": team }
        }
    })
    .to_string()
}

fn event(seq: u64, op: &str) -> Json {
    json!({ "seq": seq, "clientEventId": null, "op": serde_json::from_str::<Json>(op).unwrap() })
}

fn batch(head: u64, events: Vec<Json>) -> String {
    json!({ "events": events, "headSeq": head }).to_string()
}

fn ids(rows_json: &str) -> Vec<String> {
    let rows: Vec<(RowKey, RowState)> = serde_json::from_str(rows_json).unwrap();
    rows.into_iter().map(|(k, _)| k.id).collect()
}

fn title(row_json: &str) -> String {
    let row: RowState = serde_json::from_str(row_json).unwrap();
    match row.scalar_field("title") {
        Some(syncbase_core::Value::String(s)) => s.clone(),
        other => panic!("title: {other:?}"),
    }
}

#[test]
fn native_engine_persists_to_disk_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();

    {
        let e = SyncbaseNativeEngine::open(schema_json(), Some(path.clone())).unwrap();
        assert_eq!(e.head_seq(), 0);
        e.set_schema_version(3).unwrap();
        e.apply_server_batch(batch(
            2,
            vec![
                event(1, &put("i1", "Login crash on iOS", 2, "eng")),
                event(2, &put("i2", "Dark mode polish", 1, "design")),
            ],
        ))
        .unwrap();
        // Flushed to an on-disk segment ...
        let meta: Json = serde_json::from_str(&e.flush_l0().unwrap().unwrap()).unwrap();
        assert_eq!(meta["level"], 0);
        // ... then one more confirmed event left only in the on-disk WAL.
        e.apply_server_batch(batch(
            3,
            vec![event(3, &put("i3", "Login timeout", 3, "eng"))],
        ))
        .unwrap();
        // And a pending local mutation (in-memory only, by design).
        let res: Json = serde_json::from_str(
            &e.apply_local("c1".into(), put("i4", "Local draft", 0, "eng"))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(res["pending"]["clientEventId"], "c1");
        let pending: Json = serde_json::from_str(&e.pending_mutations_json().unwrap()).unwrap();
        assert_eq!(pending.as_array().unwrap().len(), 1);
        assert!(e.get("Issue".into(), "i4".into()).unwrap().is_some());
    }
    assert!(dir.path().join("objects").read_dir().unwrap().count() >= 1);
    assert!(dir.path().join("wal").join("manifest.json").exists());

    let e = SyncbaseNativeEngine::open(schema_json(), Some(path.clone())).unwrap();
    assert_eq!(e.head_seq(), 3);
    assert_eq!(e.schema_version(), 3);
    assert_eq!(
        ids(&e.scan_model("Issue".into()).unwrap()),
        ["i1", "i2", "i3"]
    );
    assert_eq!(
        title(&e.get("Issue".into(), "i3".into()).unwrap().unwrap()),
        "Login timeout"
    );
    assert!(e.get("Issue".into(), "i4".into()).unwrap().is_none());

    // Index queries over segment + WAL-replayed memtable.
    assert_eq!(
        ids(&e
            .scan_index("Issue".into(), "teamId".into(), "eng".into())
            .unwrap()),
        ["i1", "i3"]
    );
    let range = e
        .scan_index_range(
            "Issue".into(),
            "priority".into(),
            Some("2".into()),
            None,
            true,
            true,
            None,
            true,
        )
        .unwrap();
    assert_eq!(ids(&range), ["i3", "i1"]);
    let composite = e
        .scan_index_range(
            "Issue".into(),
            "team_priority".into(),
            Some("eng\u{1f}".into()),
            Some("eng\u{1f}\u{10ffff}".into()),
            true,
            true,
            Some(1),
            false,
        )
        .unwrap();
    assert_eq!(ids(&composite), ["i1"]);
    assert_eq!(
        ids(&e
            .search_full_text("Issue".into(), "title".into(), "login".into(), None)
            .unwrap()),
        ["i1", "i3"]
    );
    assert_eq!(
        ids(&e
            .search_full_text("Issue".into(), "title".into(), "LOGIN ios".into(), Some(5))
            .unwrap()),
        ["i1"]
    );

    // Hydrate, evict, purge, and compaction are durable too.
    let row: RowState =
        serde_json::from_str(&e.get("Issue".into(), "i2".into()).unwrap().unwrap()).unwrap();
    let mut hydrated = row.clone();
    hydrated.sync_groups = ["team:secret".to_string()].into_iter().collect();
    e.hydrate_rows(
        serde_json::to_string(&vec![(RowKey::new("Issue", "i5"), hydrated)]).unwrap(),
        Some(4),
    )
    .unwrap();
    assert_eq!(e.head_seq(), 4);
    let affected: Json = serde_json::from_str(
        &e.evict_rows(serde_json::to_string(&vec![RowKey::new("Issue", "i2")]).unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(affected[0]["deleted"], true);
    let purged: Json = serde_json::from_str(
        &e.purge_unauthorized_rows(vec!["team:public".into()])
            .unwrap(),
    )
    .unwrap();
    assert_eq!(purged.as_array().unwrap().len(), 1);
    e.flush_l0().unwrap();
    assert!(e.compact_all(0).unwrap().is_some());
    drop(e);

    let e = SyncbaseNativeEngine::open(schema_json(), Some(path)).unwrap();
    assert_eq!(ids(&e.scan_model("Issue".into()).unwrap()), ["i1", "i3"]);
    assert_eq!(e.head_seq(), 4);
}

#[test]
fn in_memory_engine_and_errors() {
    let e = SyncbaseNativeEngine::open(schema_json(), None).unwrap();
    e.apply_local("c1".into(), put("a", "Hello world", 1, "eng"))
        .unwrap();
    assert_eq!(
        title(&e.get("Issue".into(), "a".into()).unwrap().unwrap()),
        "Hello world"
    );
    assert!(e.flush_l0().unwrap().is_none(), "only optimistic rows");
    assert!(matches!(
        e.apply_local("c2".into(), "{not json".into()),
        Err(FfiError::InvalidJson { .. })
    ));
    assert!(matches!(
        SyncbaseNativeEngine::open("[]".into(), None),
        Err(FfiError::InvalidJson { .. })
    ));
}

#[test]
fn native_compaction_folds_pn_counter_and_yrs_fields() {
    let e = SyncbaseNativeEngine::open(schema_json(), None).unwrap();
    let a = YrsDocument::new();
    let b = YrsDocument::new();
    let ua = a.set_text("text".into(), "Hello".into());
    b.apply_update(ua.clone()).unwrap();
    let ub = b.insert_text("text".into(), 5, " world".into());

    let mut counter_a = syncbase_core::PnCounter::default();
    counter_a.increment("a", 2.0);
    let mut counter_b = syncbase_core::PnCounter::default();
    counter_b.increment("b", 3.0);

    let crdt = |seq: u64, field: &str, update: Vec<u8>| {
        event(
            seq,
            &json!({ "op": "crdtUpdate", "model": "Issue", "id": "i1", "field": field, "update": update })
                .to_string(),
        )
    };
    e.apply_server_batch(batch(
        3,
        vec![
            event(1, &put("i1", "x", 1, "eng")),
            crdt(
                2,
                "votes",
                syncbase_core::encode_wire(&counter_a.to_state()),
            ),
            crdt(3, "body", ua),
        ],
    ))
    .unwrap();
    e.flush_l0().unwrap();
    e.apply_server_batch(batch(
        5,
        vec![
            crdt(
                4,
                "votes",
                syncbase_core::encode_wire(&counter_b.to_state()),
            ),
            crdt(5, "body", ub),
        ],
    ))
    .unwrap();
    e.flush_l0().unwrap();
    e.compact_all(0).unwrap().unwrap();

    let row: RowState =
        serde_json::from_str(&e.get("Issue".into(), "i1".into()).unwrap().unwrap()).unwrap();
    let crdt_state = |f: &str| match &row.fields[f].value {
        syncbase_core::FieldValue::Crdt(s) => s.clone(),
        other => panic!("{other:?}"),
    };
    let votes = crdt_state("votes");
    assert!(votes.updates.is_empty());
    assert_eq!(votes.checkpoint_covered_seq, 4);
    let mut merged = syncbase_core::PnCounter::default();
    merged
        .merge_state(&syncbase_core::decode_wire(&votes.checkpoint).unwrap())
        .unwrap();
    assert_eq!(merged.value(), 5.0);

    let body = crdt_state("body");
    assert!(body.updates.is_empty());
    assert_eq!(body.checkpoint_covered_seq, 5);
    let doc = YrsDocument::from_update(body.checkpoint).unwrap();
    assert_eq!(doc.get_text("text".into()), "Hello world");
}

#[test]
fn yrs_replicas_edit_concurrently_and_converge() {
    let a = YrsDocument::new();
    let base = a.set_text("body".into(), "Hello".into());
    let b = YrsDocument::from_update(base.clone()).unwrap();
    assert_eq!(b.get_text("body".into()), "Hello");

    // Concurrent edits on both replicas.
    let ua1 = a.insert_text("body".into(), 5, " world".into());
    let ua2 = a.insert_text("title".into(), 0, "Greeting".into());
    let ub1 = b.insert_text("body".into(), 0, "Oh, ".into());
    let ub2 = b.delete_text("body".into(), 4, 1); // "Oh, ello"
    assert_eq!(b.get_text("body".into()), "Oh, ello");

    // Exchange diffs via state vectors.
    let diff_for_b = a.encode_diff(b.encode_state_vector()).unwrap();
    let diff_for_a = b.encode_diff(a.encode_state_vector()).unwrap();
    a.apply_update(diff_for_a).unwrap();
    b.apply_update(diff_for_b).unwrap();
    assert_eq!(a.get_text("body".into()), b.get_text("body".into()));
    assert_eq!(a.get_text("body".into()), "Oh, ello world");
    assert_eq!(b.get_text("title".into()), "Greeting");
    assert_eq!(a.encode_state_vector(), b.encode_state_vector());

    // Merging the raw update log yields the same document.
    let merged = merge_yrs_updates(vec![base, ua1, ua2, ub1, ub2]).unwrap();
    let c = YrsDocument::from_update(merged).unwrap();
    assert_eq!(c.get_text("body".into()), "Oh, ello world");
    assert_eq!(c.get_text("title".into()), "Greeting");
    let full = YrsDocument::from_update(a.encode_state_as_update()).unwrap();
    assert_eq!(full.get_text("body".into()), "Oh, ello world");

    // UTF-16 indexes, clamping, and full replacement.
    let d = YrsDocument::new();
    d.set_text("t".into(), "a😀b".into());
    d.insert_text("t".into(), 3, "!".into()); // after the surrogate pair
    assert_eq!(d.get_text("t".into()), "a😀!b");
    d.delete_text("t".into(), 1, 2);
    assert_eq!(d.get_text("t".into()), "a!b");
    d.insert_text("t".into(), 999, "?".into());
    d.delete_text("t".into(), 2, 999);
    assert_eq!(d.get_text("t".into()), "a!");
    d.set_text("t".into(), "replaced".into());
    assert_eq!(d.get_text("t".into()), "replaced");
    assert_eq!(d.get_text("missing".into()), "");

    assert!(matches!(
        merge_yrs_updates(vec![vec![0xff, 0xff]]),
        Err(FfiError::Yrs { .. })
    ));
    assert!(YrsDocument::from_update(vec![0xff, 0xff, 0xff]).is_err());
}

#[test]
fn sbw1_wire_json_round_trips_in_key_order() {
    let src = r#"{"z":1,"a":[true,false,null,-2147483648,2147483648,1.5,"héllo"],"b":{"$bytes":[0,1,255]},"m":{"y":{},"x":[]}}"#;
    let bytes = encode_wire_json(src.into()).unwrap();
    assert_eq!(&bytes[..4], &syncbase_core::SBW1_MAGIC);
    assert!(syncbase_core::is_syncbase_binary(&bytes));
    let back = decode_wire_json(bytes.clone()).unwrap();
    assert_eq!(
        back,
        r#"{"z":1,"a":[true,false,null,-2147483648,2147483648.0,1.5,"héllo"],"b":{"$bytes":[0,1,255]},"m":{"y":{},"x":[]}}"#
    );
    // Re-encoding is byte-identical.
    assert_eq!(encode_wire_json(back).unwrap(), bytes);
    // Int vs float tags follow the TS encoder.
    let v = syncbase_core::decode_wire(&encode_wire_json("[1, 1.0, 2.5]".into()).unwrap()).unwrap();
    assert_eq!(
        v,
        syncbase_core::WireValue::Array(vec![
            syncbase_core::WireValue::Int(1),
            syncbase_core::WireValue::Int(1),
            syncbase_core::WireValue::Float(2.5),
        ])
    );
    assert!(decode_wire_json(vec![1, 2, 3]).is_err());
    assert!(encode_wire_json(r#"{"$bytes":[256]}"#.into()).is_err());
}

#[test]
fn stateless_helpers_match_core() {
    assert_eq!(
        subscription_hash("Issue".into(), "teamId".into(), "eng".into()),
        syncbase_core::subscription_hash("Issue", "teamId", "eng")
    );

    let mut a = syncbase_core::LwwSet::default();
    a.add("x", 1.0);
    let mut b = syncbase_core::LwwSet::default();
    b.add("y", 2.0);
    let updates = vec![
        syncbase_core::encode_wire(&a.to_state()),
        syncbase_core::encode_wire(&b.to_state()),
    ];
    let merged = merge_builtin_crdt("lww-set".into(), updates.clone()).unwrap();
    assert_eq!(
        merged,
        syncbase_core::merge_builtin_crdt("lww_set", &updates).unwrap()
    );
    assert!(merge_builtin_crdt("nope".into(), updates).is_err());

    let groups =
        eval_sync_groups(r#"["team:{teamId}"]"#.into(), r#"{"teamId":"eng"}"#.into()).unwrap();
    assert_eq!(groups, r#"["team:eng"]"#);

    let ir = json!({ "name": "upvote", "op": { "kind": "increment", "field": "votes", "byPayloadField": "by" } });
    let out = eval_declarative_command(
        ir.to_string(),
        Some(r#"{"votes":2}"#.into()),
        r#"{"by":3}"#.into(),
    )
    .unwrap();
    assert_eq!(out, r#"{"votes":5}"#);
    let bare = eval_declarative_command(ir["op"].to_string(), None, r#"{"by":3}"#.into()).unwrap();
    assert_eq!(bare, r#"{"votes":3}"#);
}
