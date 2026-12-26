use serde_json::{json, Value as Json};

use super::*;

/// A row ID from a short name (up to 16 bytes): the name in hex, so IDs sort as names do.
fn rid(name: &str) -> String {
    let mut hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    assert!(hex.len() <= 32, "{name}");
    hex.extend(std::iter::repeat_n('0', 32 - hex.len()));
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..])
}

/// The name a `rid` was made from.
fn name_of(id: &str) -> String {
    let hex = id.replace('-', "");
    let bytes = (0..16).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap());
    String::from_utf8(bytes.filter(|b| *b != 0).collect()).unwrap()
}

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
        "op": "put", "model": "Issue", "id": rid(id),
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
    rows.into_iter().map(|(k, _)| name_of(&k.id)).collect()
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
        assert!(e.get("Issue".into(), rid("i4")).unwrap().is_some());
    }
    assert!(dir.path().join("objects").read_dir().unwrap().count() >= 1);
    assert!(dir.path().join("wal").join("manifest.json").exists());

    let e = SyncbaseNativeEngine::open(schema_json(), Some(path.clone())).unwrap();
    assert_eq!(e.head_seq(), 3);
    assert_eq!(e.schema_version(), 3);
    assert_eq!(
        ids(&e.scan_model("Issue".into()).unwrap()),
        ["i1", "i2", "i3", "i4"]
    );
    e.lock().unwrap().apply_server_batch(&ServerBatch {
        rejected: vec![syncbase_core::RejectedEvent { client_event_id: "c1".into(), reason: "no".into() }],
        head_seq: 3,
        ..Default::default()
    }).unwrap();
    assert_eq!(
        title(&e.get("Issue".into(), rid("i3")).unwrap().unwrap()),
        "Login timeout"
    );
    assert!(e.get("Issue".into(), rid("i4")).unwrap().is_none());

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
        serde_json::from_str(&e.get("Issue".into(), rid("i2")).unwrap().unwrap()).unwrap();
    let mut hydrated = row.clone();
    hydrated.sync_groups = ["team:secret".to_string()].into_iter().collect();
    e.hydrate_rows(
        serde_json::to_string(&vec![(RowKey::new("Issue", rid("i5")), hydrated)]).unwrap(),
        Some(4),
    )
    .unwrap();
    assert_eq!(e.head_seq(), 4);
    let affected: Json = serde_json::from_str(
        &e.evict_rows(serde_json::to_string(&vec![RowKey::new("Issue", rid("i2"))]).unwrap())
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
        title(&e.get("Issue".into(), rid("a")).unwrap().unwrap()),
        "Hello world"
    );
    assert!(e.flush_l0().unwrap().is_none(), "only optimistic rows");
    // The server would reject it, so nothing shows it either.
    let erase = json!({ "op": "patch", "model": "Issue", "id": rid("a"), "fields": { "votes": { "t": "I64", "v": 1 } } }).to_string();
    e.create_overlay("draft".into(), false).unwrap();
    for refused in [
        e.apply_local("c3".into(), erase.clone()),
        e.apply_local_to_overlay("draft".into(), "c4".into(), erase),
    ] {
        assert!(refused.unwrap_err().to_string().contains("'Issue.votes' is a CRDT field"));
    }
    assert_eq!(serde_json::from_str::<Vec<Json>>(&e.pending_mutations_json().unwrap()).unwrap().len(), 1);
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
            &json!({ "op": "crdtUpdate", "model": "Issue", "id": rid("i1"), "field": field, "update": update })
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
        serde_json::from_str(&e.get("Issue".into(), rid("i1")).unwrap().unwrap()).unwrap();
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

// ---------------------------------------------------------------------------
// Declarative queries
// ---------------------------------------------------------------------------

/// Team of issue `i`: a rare `qa` team (3 issues), then `eng` / `design`.
fn query_team(i: usize) -> &'static str {
    match i {
        0..=2 => "qa",
        _ if i.is_multiple_of(3) => "eng",
        _ => "design",
    }
}

fn query_put(i: usize) -> String {
    let id = format!("q{i:03}");
    let groups = if i.is_multiple_of(5) {
        vec!["private".to_string()]
    } else {
        vec![format!("team:{}", query_team(i))]
    };
    json!({
        "op": "put", "model": "Issue", "id": rid(&id),
        "fields": {
            "title": { "t": "String", "v": format!("issue {i} login flow") },
            "priority": { "t": "I64", "v": ((i * 7) % 20) as i64 },
            "teamId": { "t": "String", "v": query_team(i) }
        },
        "sync_groups": groups
    })
    .to_string()
}

/// File-backed engine with issues `q000..q079` spread over two flushed v5
/// segments and the hot memtable, an optimistic edit, and a named `fork`
/// overlay (cloned from the optimistic one) holding one extra issue.
fn query_engine(path: &str) -> Arc<SyncbaseNativeEngine> {
    let e = SyncbaseNativeEngine::open(schema_json(), Some(path.to_string())).unwrap();
    let mut seq = 0;
    for (n, chunk) in [0..30usize, 30..60, 60..80].into_iter().enumerate() {
        let events = chunk
            .map(|i| {
                seq += 1;
                event(seq, &query_put(i))
            })
            .collect();
        e.apply_server_batch(batch(seq, events)).unwrap();
        if n < 2 {
            assert!(e.flush_l0().unwrap().is_some());
        }
    }
    // Optimistic: move q004 (design) onto eng with top priority.
    e.apply_local(
        "local-1".into(),
        json!({
            "op": "patch", "model": "Issue", "id": rid("q004"),
            "fields": {
                "teamId": { "t": "String", "v": "eng" },
                "priority": { "t": "I64", "v": -1 }
            }
        })
        .to_string(),
    )
    .unwrap();
    e.create_overlay("fork".into(), true).unwrap();
    e.apply_local_to_overlay(
        "fork".into(),
        "fork-local-1".into(),
        json!({
            "op": "put", "model": "Issue", "id": rid("fork-1"),
            "fields": {
                "title": { "t": "String", "v": "forked login draft" },
                "priority": { "t": "I64", "v": -5 },
                "teamId": { "t": "String", "v": "eng" }
            },
            "sync_groups": ["team:eng"]
        })
        .to_string(),
    )
    .unwrap();
    e
}

fn spec_json(team: &str, limit: usize) -> String {
    json!({
        "model": "Issue",
        "filter": { "type": "eq", "field": "teamId", "value": { "t": "String", "v": team } },
        "sort": [{ "field": "priority", "direction": "asc" }],
        "limit": limit
    })
    .to_string()
}

fn eng_filter() -> String {
    json!({ "syncGroups": ["team:eng"], "subscriptions": [] }).to_string()
}

/// Brute-force oracle: ids of `rows` on `team` visible under `groups`
/// (`None` = trusted), by `(priority, _id)` ascending.
fn oracle(rows: &[(RowKey, RowState)], team: &str, groups: Option<&[&str]>) -> Vec<String> {
    let mut hits: Vec<(i64, String)> = rows
        .iter()
        .filter(|(_, r)| {
            r.scalar_field("teamId") == Some(&syncbase_core::Value::String(team.into()))
        })
        .filter(|(_, r)| {
            groups.is_none_or(|g| {
                r.sync_groups.is_empty() || r.sync_groups.iter().any(|s| g.contains(&s.as_str()))
            })
        })
        .map(|(k, r)| match r.scalar_field("priority") {
            Some(syncbase_core::Value::I64(p)) => (*p, name_of(&k.id)),
            other => panic!("priority: {other:?}"),
        })
        .collect();
    hits.sort();
    hits.into_iter().map(|(_, id)| id).collect()
}

fn hit_ids(result_json: &str) -> (Vec<String>, Json) {
    let v: Json = serde_json::from_str(result_json).unwrap();
    let ids = v["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| name_of(h["id"].as_str().unwrap()))
        .collect();
    (ids, v)
}

/// Every page of `spec` (following `nextCursor`) concatenated.
fn all_pages(run: impl Fn(String) -> String, spec: &str) -> Vec<String> {
    let base: Json = serde_json::from_str(spec).unwrap();
    let mut page_spec = base.clone();
    let mut seen = Vec::new();
    for _ in 0..100 {
        let (ids, v) = hit_ids(&run(page_spec.to_string()));
        seen.extend(ids);
        match v.get("nextCursor") {
            Some(c) if !c.is_null() => {
                page_spec = base.clone();
                page_spec["after"] = c.clone();
            }
            _ => return seen,
        }
    }
    panic!("pagination did not terminate");
}

#[test]
fn query_json_matches_oracle_across_segments_memtable_and_overlays() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let e = query_engine(&path);
    let rows: Vec<(RowKey, RowState)> =
        serde_json::from_str(&e.scan_model("Issue".into()).unwrap()).unwrap();
    let fork_rows = e
        .lock()
        .unwrap()
        .overlay_view("fork")
        .unwrap()
        .scan_model("Issue", None)
        .unwrap();
    assert_eq!(rows.len(), 80);
    assert_eq!(fork_rows.len(), 81);

    for team in ["eng", "design", "qa"] {
        for limit in [1, 4, 10] {
            let spec = spec_json(team, limit);
            // Optimistic view, trusted.
            let want = oracle(&rows, team, None);
            let (ids, v) = hit_ids(&e.query_json(spec.clone(), None).unwrap());
            assert_eq!(ids, want.iter().take(limit).cloned().collect::<Vec<_>>());
            assert_eq!(v["hasNext"], want.len() > limit);
            assert_eq!(all_pages(|s| e.query_json(s, None).unwrap(), &spec), want);
            // `""` is the same as no filter.
            assert_eq!(
                e.query_json(spec.clone(), Some(String::new())).unwrap(),
                e.query_json(spec.clone(), None).unwrap()
            );
            // SyncFilter hides `private` and other teams' groups.
            let want = oracle(&rows, team, Some(&["team:eng"]));
            assert_eq!(
                all_pages(|s| e.query_json(s, Some(eng_filter())).unwrap(), &spec),
                want
            );
            // Named fork overlay.
            let want = oracle(&fork_rows, team, None);
            assert_eq!(
                all_pages(
                    |s| e.query_in_overlay_json("fork".into(), s, None).unwrap(),
                    &spec
                ),
                want
            );
            let want = oracle(&fork_rows, team, Some(&["team:eng"]));
            assert_eq!(
                all_pages(
                    |s| e
                        .query_in_overlay_json("fork".into(), s, Some(eng_filter()))
                        .unwrap(),
                    &spec
                ),
                want
            );
        }
    }
    // The optimistic edit and the fork row lead their pages.
    let (ids, _) = hit_ids(&e.query_json(spec_json("eng", 2), None).unwrap());
    assert_eq!(ids[0], "q004");
    let (ids, _) = hit_ids(
        &e.query_in_overlay_json("fork".into(), spec_json("eng", 2), None)
            .unwrap(),
    );
    assert_eq!(ids[..2], ["fork-1", "q004"]);

    // Projection, offset and total.
    let spec = json!({
        "model": "Issue",
        "filter": { "type": "text", "field": "title", "query": "LOGIN flow" },
        "sort": [{ "field": "priority", "direction": "desc" }, { "field": "_id" }],
        "limit": 3, "offset": 2, "includeTotal": true, "select": ["teamId"]
    })
    .to_string();
    let v: Json = serde_json::from_str(&e.query_json(spec, None).unwrap()).unwrap();
    assert_eq!(v["total"], 80);
    assert_eq!(v["hits"].as_array().unwrap().len(), 3);
    let fields = v["hits"][0]["fields"].as_object().unwrap();
    assert_eq!(fields.keys().collect::<Vec<_>>(), ["teamId"]);
}

#[test]
fn count_and_aggregate_json_match_oracle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let e = query_engine(&path);
    let rows: Vec<(RowKey, RowState)> =
        serde_json::from_str(&e.scan_model("Issue".into()).unwrap()).unwrap();

    for team in ["eng", "design", "qa", "nobody"] {
        let spec = spec_json(team, 1);
        assert_eq!(
            e.count_query_json(spec.clone(), None).unwrap(),
            oracle(&rows, team, None).len() as u64
        );
        assert_eq!(
            e.count_query_json(spec.clone(), Some(eng_filter()))
                .unwrap(),
            oracle(&rows, team, Some(&["team:eng"])).len() as u64
        );
    }
    let eng = spec_json("eng", 1);
    assert_eq!(
        e.count_query_in_overlay_json("fork".into(), eng.clone(), None)
            .unwrap(),
        e.count_query_json(eng.clone(), None).unwrap() + 1
    );
    assert_eq!(
        e.count_query_in_overlay_json("fork".into(), eng, Some(eng_filter()))
            .unwrap(),
        oracle(&rows, "eng", Some(&["team:eng"])).len() as u64 + 1
    );

    let agg = json!({
        "model": "Issue",
        "aggregate": {
            "groups": [{ "name": "team", "field": "teamId", "form": "value" }],
            "measures": [
                { "name": "n", "kind": "countAll" },
                { "name": "maxPriority", "kind": "max", "field": "priority" }
            ],
            "orderBy": [{ "field": "team" }]
        }
    })
    .to_string();
    let check = |result: String, rows: &[(RowKey, RowState)], groups: Option<&[&str]>| {
        let v: Json = serde_json::from_str(&result).unwrap();
        let got: Vec<(String, u64)> = v["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| {
                let c = &g["columns"];
                (
                    c["team"]["v"].as_str().unwrap().to_string(),
                    c["n"]["v"].as_u64().unwrap(),
                )
            })
            .collect();
        let want: Vec<(String, u64)> = ["design", "eng", "qa"]
            .iter()
            .map(|t| (t.to_string(), oracle(rows, t, groups).len() as u64))
            .filter(|(_, n)| *n > 0)
            .collect();
        assert_eq!(got, want, "{v}");
        assert_eq!(v["totalGroups"], want.len());
        v
    };
    let v = check(e.aggregate_json(agg.clone(), None).unwrap(), &rows, None);
    assert_eq!(v["groups"][1]["columns"]["maxPriority"]["v"], 19);
    check(
        e.aggregate_json(agg.clone(), Some(eng_filter())).unwrap(),
        &rows,
        Some(&["team:eng"]),
    );
    let fork_rows = e
        .lock()
        .unwrap()
        .overlay_view("fork")
        .unwrap()
        .scan_model("Issue", None)
        .unwrap();
    check(
        e.aggregate_in_overlay_json("fork".into(), agg.clone(), None)
            .unwrap(),
        &fork_rows,
        None,
    );
    check(
        e.aggregate_in_overlay_json("fork".into(), agg, Some(eng_filter()))
            .unwrap(),
        &fork_rows,
        Some(&["team:eng"]),
    );
}

#[test]
fn explain_json_renders_text_and_costs_selection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let e = query_engine(&path);

    // Dry: the plan, nothing read yet.
    let v: Json =
        serde_json::from_str(&e.explain_json(spec_json("qa", 2), None, false).unwrap()).unwrap();
    assert_eq!(v["done"], false);
    let text = v["text"].as_str().unwrap();
    assert!(text.starts_with("explain Issue (dry)"), "{text}");
    assert!(text.contains("OrderedWalk or Candidates by cost"), "{text}");

    // The `team_priority` index (team, then the sort field) answers the filter and the
    // order with one key range of its ordered list (`__ordx:`), whatever the number of
    // candidates: 3 `qa` ones here (RFC 0004 Phase 3b).
    let v: Json =
        serde_json::from_str(&e.explain_json(spec_json("qa", 2), None, true).unwrap()).unwrap();
    assert_eq!(v["done"], true);
    assert!(
        v["selection"].as_str().unwrap().starts_with("OrderedWalk(__ordx:team_priority, k=3)"),
        "{v}"
    );

    // ~50 `design` candidates, k = 2: the same range walk.
    let v: Json = serde_json::from_str(
        &e.explain_json(spec_json("design", 1), None, true).unwrap(),
    )
    .unwrap();
    assert!(
        v["selection"].as_str().unwrap().starts_with("OrderedWalk(__ordx:team_priority"),
        "{v}"
    );
    let text = v["text"].as_str().unwrap();
    assert!(text.starts_with("explain Issue (analyzed)"), "{text}");
    // The rendered text is exactly the core `format_text` of the same report.
    let mut report = v.clone();
    report.as_object_mut().unwrap().remove("text");
    let report: syncbase_core::IndexExplain = serde_json::from_value(report).unwrap();
    assert_eq!(report.format_text(), text);

    let v: Json = serde_json::from_str(
        &e.explain_in_overlay_json("fork".into(), spec_json("eng", 3), None, true)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(v["counts"]["rowsReturned"], 3);
    assert!(v["text"].as_str().unwrap().contains("returned=3"));
}

#[test]
fn query_methods_report_errors_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let shown_eng = {
        let e = query_engine(&path);
        let missing = e.query_in_overlay_json("nope".into(), spec_json("eng", 1), None);
        assert!(
            matches!(missing, Err(FfiError::Engine { .. })),
            "{missing:?}"
        );
        assert!(matches!(
            e.count_query_in_overlay_json("nope".into(), spec_json("eng", 1), None),
            Err(FfiError::Engine { .. })
        ));
        assert!(matches!(
            e.query_json("{".into(), None),
            Err(FfiError::InvalidJson { .. })
        ));
        assert!(matches!(
            e.explain_json(spec_json("eng", 1), Some("[]".into()), false),
            Err(FfiError::InvalidJson { .. })
        ));
        let unknown = json!({ "model": "Nope", "limit": 1 }).to_string();
        assert!(matches!(
            e.aggregate_json(unknown.clone(), None),
            Err(FfiError::Engine { .. })
        ));
        assert!(matches!(
            e.count_query_json(unknown, None),
            Err(FfiError::Engine { .. })
        ));
        // Query limits are engine errors (`query limit exceeded`).
        let zero_limit = json!({ "model": "Issue", "limit": 0 }).to_string();
        assert!(matches!(
            e.query_json(zero_limit, None),
            Err(FfiError::Engine { .. })
        ));
        // The eng issues with the unsent writes, in query order.
        let rows: Vec<(RowKey, RowState)> = e
            .lock()
            .unwrap()
            .view()
            .scan_model("Issue", None)
            .unwrap();
        oracle(&rows, "eng", None)
    };
    // Fork state is in memory only; segments, WAL replay and unsent writes remain.
    let e = SyncbaseNativeEngine::open(schema_json(), Some(path)).unwrap();
    assert_eq!(
        all_pages(|s| e.query_json(s, None).unwrap(), &spec_json("eng", 4)),
        shown_eng
    );
    assert!(shown_eng.contains(&"q004".to_string()));
    assert!(matches!(
        e.explain_in_overlay_json("fork".into(), spec_json("eng", 1), None, false),
        Err(FfiError::Engine { .. })
    ));
}

fn overlay_ids(e: &SyncbaseNativeEngine, overlay: Option<&str>, team: &str) -> Vec<String> {
    let spec = spec_json(team, 100);
    let result = match overlay {
        Some(name) => e.query_in_overlay_json(name.into(), spec, None).unwrap(),
        None => e.query_json(spec, None).unwrap(),
    };
    hit_ids(&result).0
}

#[test]
fn named_overlay_lifecycle_through_native_engine() {
    let e = SyncbaseNativeEngine::open(schema_json(), None).unwrap();
    let events = (0..40)
        .map(|i| event(i as u64 + 1, &query_put(i)))
        .collect();
    e.apply_server_batch(batch(40, events)).unwrap();
    assert!(e.flush_l0().unwrap().is_some());
    // Optimistic: move q004 (design) onto eng with top priority.
    e.apply_local(
        "local-1".into(),
        json!({
            "op": "patch", "model": "Issue", "id": rid("q004"),
            "fields": { "teamId": { "t": "String", "v": "eng" }, "priority": { "t": "I64", "v": -1 } }
        })
        .to_string(),
    )
    .unwrap();
    let base_eng = overlay_ids(&e, None, "eng");
    assert_eq!(base_eng[0], "q004");
    assert!(e.list_overlays().unwrap().is_empty());

    // Create: a clean draft and a fork of the optimistic overlay.
    e.create_overlay("fork".into(), true).unwrap();
    e.create_overlay("draft".into(), false).unwrap();
    assert_eq!(e.list_overlays().unwrap(), ["draft", "fork"]);
    for (name, from_optimistic) in [("", false), ("fork", false), ("draft", true)] {
        let err = e.create_overlay(name.into(), from_optimistic);
        assert!(matches!(err, Err(FfiError::Engine { .. })), "{name:?}: {err:?}");
    }
    assert_eq!(e.list_overlays().unwrap(), ["draft", "fork"]);

    // The fork starts with the optimistic edit, the draft without it.
    assert_eq!(overlay_ids(&e, Some("fork"), "eng"), base_eng);
    let confirmed_eng: Vec<String> = base_eng[1..].to_vec();
    assert_eq!(overlay_ids(&e, Some("draft"), "eng"), confirmed_eng);

    // Writes land in one overlay only.
    let out: Json = serde_json::from_str(
        &e.apply_local_to_overlay("draft".into(), "draft-1".into(), put("d1", "draft login", -9, "eng"))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(out["pending"]["clientEventId"], "draft-1");
    assert_eq!(out["pending"]["op"]["id"], rid("d1"));
    let affected = out["affected"].as_array().unwrap();
    assert_eq!(affected.len(), 1, "{out}");
    assert_eq!(affected[0]["key"]["id"], rid("d1"));
    assert_eq!(affected[0]["deleted"], false);
    let out: Json = serde_json::from_str(
        &e.apply_local_to_overlay("fork".into(), "fork-1".into(), put("f1", "fork login", -7, "eng"))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(out["pending"]["clientEventId"], "fork-1");

    let mut want_draft = vec!["d1".to_string()];
    want_draft.extend(confirmed_eng.iter().cloned());
    assert_eq!(overlay_ids(&e, Some("draft"), "eng"), want_draft);
    let mut want_fork = vec!["f1".to_string()];
    want_fork.extend(base_eng.iter().cloned());
    assert_eq!(overlay_ids(&e, Some("fork"), "eng"), want_fork);
    assert_eq!(overlay_ids(&e, None, "eng"), base_eng);
    assert_eq!(
        serde_json::from_str::<Vec<Json>>(&e.pending_mutations_json().unwrap())
            .unwrap()
            .len(),
        1
    );

    // Count / aggregate / explain see each overlay's own rows.
    let eng = spec_json("eng", 1);
    let base_count = e.count_query_json(eng.clone(), None).unwrap();
    assert_eq!(base_count, base_eng.len() as u64);
    assert_eq!(
        e.count_query_in_overlay_json("draft".into(), eng.clone(), None).unwrap(),
        base_count
    );
    assert_eq!(
        e.count_query_in_overlay_json("fork".into(), eng.clone(), None).unwrap(),
        base_count + 1
    );
    let agg = json!({
        "model": "Issue",
        "filter": { "type": "eq", "field": "teamId", "value": { "t": "String", "v": "eng" } },
        "aggregate": {
            "groups": [],
            "measures": [
                { "name": "n", "kind": "countAll" },
                { "name": "minPriority", "kind": "min", "field": "priority" }
            ]
        }
    })
    .to_string();
    let agg_row = |result: String| -> (u64, i64) {
        let v: Json = serde_json::from_str(&result).unwrap();
        let c = &v["groups"][0]["columns"];
        (c["n"]["v"].as_u64().unwrap(), c["minPriority"]["v"].as_i64().unwrap())
    };
    assert_eq!(
        agg_row(e.aggregate_in_overlay_json("draft".into(), agg.clone(), None).unwrap()),
        (base_count, -9)
    );
    assert_eq!(
        agg_row(e.aggregate_in_overlay_json("fork".into(), agg.clone(), None).unwrap()),
        (base_count + 1, -7)
    );
    let v: Json = serde_json::from_str(
        &e.explain_in_overlay_json("draft".into(), spec_json("eng", 2), None, true)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(v["counts"]["rowsReturned"], 2);

    // Missing overlays and malformed ops are errors.
    assert!(matches!(
        e.apply_local_to_overlay("nope".into(), "x".into(), put("x", "x", 1, "eng")),
        Err(FfiError::Engine { .. })
    ));
    assert!(matches!(
        e.apply_local_to_overlay("draft".into(), "x".into(), "{".into()),
        Err(FfiError::InvalidJson { .. })
    ));
    assert!(matches!(e.promote_overlay("nope".into()), Err(FfiError::Engine { .. })));
    assert!(matches!(
        e.count_query_in_overlay_json("nope".into(), eng.clone(), None),
        Err(FfiError::Engine { .. })
    ));

    // Discard drops the fork (and its write) without touching anything else.
    assert!(e.discard_overlay("fork".into()).unwrap());
    assert!(!e.discard_overlay("fork".into()).unwrap());
    assert_eq!(e.list_overlays().unwrap(), ["draft"]);
    assert!(matches!(
        e.query_in_overlay_json("fork".into(), eng.clone(), None),
        Err(FfiError::Engine { .. })
    ));
    assert!(e.get("Issue".into(), rid("f1")).unwrap().is_none());

    // Promote moves the draft's mutations into the default optimistic overlay.
    let out: Json = serde_json::from_str(&e.promote_overlay("draft".into()).unwrap()).unwrap();
    let pending = out["pending"].as_array().unwrap();
    assert_eq!(pending.len(), 1, "{out}");
    assert_eq!(pending[0]["clientEventId"], "draft-1");
    assert_eq!(out["affected"][0]["key"]["id"], rid("d1"));
    assert!(e.list_overlays().unwrap().is_empty());
    assert!(!e.discard_overlay("draft".into()).unwrap());
    assert!(matches!(e.promote_overlay("draft".into()), Err(FfiError::Engine { .. })));
    let pending: Vec<Json> = serde_json::from_str(&e.pending_mutations_json().unwrap()).unwrap();
    let events: Vec<&str> = pending
        .iter()
        .map(|p| p["clientEventId"].as_str().unwrap())
        .collect();
    assert_eq!(events, ["local-1", "draft-1"]);
    assert_eq!(title(&e.get("Issue".into(), rid("d1")).unwrap().unwrap()), "draft login");
    let mut want = vec!["d1".to_string()];
    want.extend(base_eng.iter().cloned());
    assert_eq!(overlay_ids(&e, None, "eng"), want);
    assert_eq!(e.count_query_json(eng, None).unwrap(), base_count + 1);
}

// ---------------------------------------------------------------------------
// Server (web client) JSON shapes through the engine
// ---------------------------------------------------------------------------

fn canvas_engine() -> Arc<SyncbaseNativeEngine> {
    let lock = include_str!("../../../examples/canvas/syncbase.lock.json");
    let schema = schema_json_from_lockfile(lock.into()).unwrap();
    SyncbaseNativeEngine::open(schema, None).unwrap()
}

/// A `CanvasNode` as `/sync/bootstrap` sends it.
fn server_node(id: &str, y: Json, seq: u64) -> Json {
    let f = |v: Json| json!({ "seq": seq, "kind": "scalar", "value": v });
    json!({
        "key": { "model": "CanvasNode", "id": rid(id) },
        "row": {
            "fields": {
                "boardId": f(json!("main")), "x": f(json!(12.5)), "y": f(y),
                "text": f(json!("North star")), "locked": f(json!(false)),
                "votes": { "seq": seq, "kind": "crdt", "value": {
                    "checkpoint": { "__u8": [] }, "checkpointCoveredSeq": 0,
                    "updates": [{ "seq": seq, "bytes": { "__u8": [83, 66, 87, 1, 7] } }]
                } }
            },
            "deletedAt": null, "recreatedSeq": seq, "syncGroupsSeq": seq,
            "syncGroups": ["board:main"], "updatedSeq": seq
        }
    })
}

fn hydrate_server(e: &SyncbaseNativeEngine, rows: Vec<Json>, head: u64) {
    let rows = engine_rows_from_server(Json::Array(rows).to_string()).unwrap();
    e.hydrate_rows(rows, Some(head)).unwrap();
}

fn app_node(e: &SyncbaseNativeEngine, id: &str) -> Json {
    let rows: Json = serde_json::from_str(
        &client_rows_from_engine(e.scan_model("CanvasNode".into()).unwrap()).unwrap(),
    )
    .unwrap();
    rows.as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == rid(id))
        .cloned()
        .unwrap_or(Json::Null)
}

fn pending_ids(e: &SyncbaseNativeEngine) -> Vec<String> {
    let pending: Vec<Json> = serde_json::from_str(&e.pending_mutations_json().unwrap()).unwrap();
    pending
        .iter()
        .map(|p| p["clientEventId"].as_str().unwrap().to_string())
        .collect()
}

fn local(e: &SyncbaseNativeEngine, cid: &str, op: Json) {
    e.apply_local(cid.into(), engine_op_from_client(op.to_string()).unwrap())
        .unwrap();
}

fn apply_server(e: &SyncbaseNativeEngine, batch: Json) {
    if let Some(b) = engine_batch_from_server(batch.to_string(), e.head_seq()).unwrap() {
        e.apply_server_batch(b).unwrap();
    }
}

#[test]
fn server_rows_hydrate_and_read_back_as_plain_values() {
    let e = canvas_engine();
    hydrate_server(&e, vec![server_node("c-goal", json!(620), 23)], 34);
    assert_eq!(e.head_seq(), 34);
    let node = app_node(&e, "c-goal");
    assert_eq!(node["model"], "CanvasNode");
    assert_eq!(node["fields"]["x"], json!(12.5));
    assert_eq!(node["fields"]["y"], json!(620));
    assert_eq!(node["fields"]["locked"], json!(false));
    assert_eq!(node["fields"]["text"], "North star");
    assert_eq!(
        node["crdt"]["votes"],
        json!([{ "$bytes": [83, 66, 87, 1, 7] }])
    );
    // Arrays and objects are `Json` values; integral floats are `I64`, as `scalarToRustValue` stores them.
    let op: Json = serde_json::from_str(
        &engine_op_from_client(
            json!({ "op": "patch", "model": "Issue", "id": rid("i"), "fields": { "labels": ["SQL"], "n": 3.0, "f": 0.5 } })
                .to_string(),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        op["fields"]["labels"],
        json!({ "t": "Json", "v": "[\"SQL\"]" })
    );
    assert_eq!(op["fields"]["n"], json!({ "t": "I64", "v": 3 }));
    assert_eq!(op["fields"]["f"], json!({ "t": "F64", "v": 0.5 }));
    assert_eq!(op["sync_groups"], Json::Null);
}

#[test]
fn server_batches_settle_acked_held_and_rejected_writes() {
    let e = canvas_engine();
    hydrate_server(&e, vec![server_node("c1", json!(10), 5)], 10);
    let patch = |field: &str, v: Json| json!({ "op": "patch", "model": "CanvasNode", "id": rid("c1"), "fields": { field: v } });
    local(&e, "me:1", patch("text", json!("mine")));
    local(&e, "me:2", patch("y", json!(99)));
    local(&e, "me:3", patch("x", json!(1.5)));
    local(&e, "me:4", patch("locked", json!(true)));
    local(
        &e,
        "me:5",
        json!({ "op": "crdtUpdate", "model": "CanvasNode", "id": rid("c1"), "field": "votes", "update": { "$bytes": [83, 66, 87, 1, 9, 2, 1, 110, 9, 0, 1, 112, 9, 0] } }),
    );

    // What the server is sent: plain values, bytes as `$bytes` (a byte string once SBW1-encoded).
    let sent: Json = serde_json::from_str(
        &client_mutations_from_engine(e.pending_mutations_json().unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(
        sent[1]["op"],
        json!({ "op": "patch", "model": "CanvasNode", "id": rid("c1"), "fields": { "y": 99 } })
    );
    assert_eq!(
        sent[4]["op"]["update"],
        json!({ "$bytes": [83, 66, 87, 1, 9, 2, 1, 110, 9, 0, 1, 112, 9, 0] })
    );
    let frame =
        encode_wire_json(json!({ "type": "mutate", "mutations": sent }).to_string()).unwrap();
    let back: Json = serde_json::from_str(&decode_wire_json(frame).unwrap()).unwrap();
    assert_eq!(back["mutations"], sent);

    // me:1 and me:2 commit as themselves; me:3 already committed
    // (the server's ack); me:4 rejected, so its optimistic value goes.
    apply_server(
        &e,
        json!({
            "events": [
                { "seq": 11, "clientEventId": "me:1", "op": { "op": "patch", "model": "CanvasNode", "id": rid("c1"), "fields": { "text": "mine" }, "syncGroups": ["board:main"] }, "syncGroups": ["board:main"] },
                { "seq": 12, "clientEventId": "me:2", "op": { "op": "patch", "model": "CanvasNode", "id": rid("c1"), "fields": { "y": 99 } } }
            ],
            "rejected": [{ "clientEventId": "me:4", "reason": "forbidden" }],
            "ackedClientEventIds": ["me:3"],
            "headSeq": 12, "prevSeq": 10
        }),
    );
    assert_eq!(e.head_seq(), 12);
    assert_eq!(pending_ids(&e), ["me:5"]);
    let node = app_node(&e, "c1");
    assert_eq!(node["fields"]["text"], "mine");
    assert_eq!(node["fields"]["y"], json!(99));
    assert_eq!(
        node["fields"]["x"],
        json!(12.5),
        "an acked write without its event leaves the confirmed value"
    );
    assert_eq!(
        node["fields"]["locked"],
        json!(false),
        "a rejected write rolls back"
    );

    // An event the replica already holds still settles the write it carries, and is not applied again.
    apply_server(
        &e,
        json!({ "events": [{ "seq": 12, "clientEventId": "me:5", "op": { "op": "crdtUpdate", "model": "CanvasNode", "id": rid("c1"), "field": "votes", "update": [83, 66, 87, 1, 9, 2, 1, 110, 9, 0, 1, 112, 9, 0] } }], "rejected": [], "headSeq": 12 }),
    );
    assert!(pending_ids(&e).is_empty());
    assert_eq!(
        app_node(&e, "c1")["crdt"]["votes"],
        json!([{ "$bytes": [83, 66, 87, 1, 7] }])
    );
    assert_eq!(
        engine_batch_from_server(
            json!({ "events": [], "rejected": [], "headSeq": 0, "durableSeq": 12 }).to_string(),
            12
        )
        .unwrap(),
        None
    );

    // An eviction that is no object is refused: a panic would end the app.
    let odd = json!({ "partitionId": "p", "events": [], "headSeq": 1, "evictedKeys": [3] });
    assert!(matches!(engine_batch_from_server(odd.to_string(), 0), Err(FfiError::InvalidJson { .. })));
    // So is one that does not say when the row left.
    for odd in [json!(null), json!({ "model": "CanvasNode", "id": rid("c1") }), json!({ "model": "CanvasNode", "id": rid("c1"), "seq": "13" })] {
        let odd = json!({ "partitionId": "p", "events": [], "headSeq": 13, "evictedKeys": [odd] });
        let odd = engine_batch_from_server(odd.to_string(), 0).unwrap().unwrap();
        assert!(matches!(e.apply_server_batch(odd), Err(FfiError::InvalidJson { .. })));
    }

    // A put without groups takes the event's groups (a replica without the row would make an ungrouped one).
    apply_server(
        &e,
        json!({ "events": [{ "seq": 13, "clientEventId": null, "op": { "op": "put", "model": "CanvasNode", "id": rid("c2"), "fields": { "boardId": "main", "y": 5 } }, "syncGroups": ["board:main"] }], "rejected": [], "headSeq": 13 }),
    );
    let row: RowState =
        serde_json::from_str(&e.get("CanvasNode".into(), rid("c2")).unwrap().unwrap()).unwrap();
    assert_eq!(
        row.sync_groups.into_iter().collect::<Vec<_>>(),
        ["board:main"]
    );
}

#[test]
fn client_query_specs_run_on_the_engine() {
    let e = canvas_engine();
    hydrate_server(
        &e,
        vec![
            server_node("low", json!(50), 1),
            server_node("top", json!(620), 2),
            server_node("mid", json!(300), 3),
        ],
        3,
    );
    let spec = json!({
        "model": "CanvasNode",
        "filter": { "type": "and", "clauses": [
            { "type": "eq", "field": "boardId", "value": "main" },
            { "type": "range", "field": "y", "gte": 100 }
        ] },
        "sort": [{ "field": "y", "direction": "desc" }],
        "limit": 5,
        "includeTotal": true
    });
    let result = e
        .query_json(
            engine_query_spec_from_client(spec.to_string()).unwrap(),
            None,
        )
        .unwrap();
    let out: Json = serde_json::from_str(
        &client_query_result_from_engine(result, "CanvasNode".into()).unwrap(),
    )
    .unwrap();
    let ids: Vec<String> = out["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| name_of(r["id"].as_str().unwrap()))
        .collect();
    assert_eq!(ids, ["top", "mid"]);
    assert_eq!(out["total"], json!(2));
    assert_eq!(out["rows"][0]["fields"]["y"], json!(620));
}

// ---------------------------------------------------------------------------
// App commands
// ---------------------------------------------------------------------------

/// `adjustQuarter` as an app would write it natively: `{"error"}` for a payload it refuses.
struct AdjustQuarter;

impl NativeCommandHandler for AdjustQuarter {
    fn apply(&self, name: String, model: String, id: String, current_json: Option<String>, payload_json: String) -> String {
        assert_eq!(name, "adjustQuarter");
        let payload: Json = serde_json::from_str(&payload_json).unwrap();
        let Some(delta) = payload["delta"].as_f64() else {
            return json!({ "error": "delta must be a number" }).to_string();
        };
        let q = payload["quarter"].as_str().unwrap();
        let current: Json = current_json.map(|c| serde_json::from_str(&c).unwrap()).unwrap_or(Json::Null);
        let now = current["fields"][q].as_f64().unwrap_or(0.0);
        let id = payload["row"].as_str().unwrap_or(&id);
        json!({ "ops": [{ "op": "patch", "model": model, "id": id, "fields": { q: (now + delta).round() } }] }).to_string()
    }
}

/// Clients open a model's rooms by the `scope` of the lockfile.
#[test]
fn the_schema_of_a_lockfile_says_which_models_live_in_rooms() {
    let scope = json!({ "kind": "session", "parent": "Session", "foreignKey": "sessionId" });
    let model = |name: &str| json!({ "name": name, "loadStrategy": "partial", "fields": [{ "name": "sessionId", "kind": "string", "indexed": true }] });
    let mut message = model("Message");
    message["scope"] = scope.clone();
    let lock = json!({ "lockfileVersion": 1, "ir": { "models": [message, model("Session")] } });
    let schema = schema_json_from_lockfile(lock.to_string()).unwrap();
    let models = &serde_json::from_str::<Json>(&schema).unwrap()["models"];
    assert_eq!(models["Message"]["scope"], scope);
    assert_eq!(models["Session"].get("scope"), None);
    SyncbaseNativeEngine::open(schema, None).unwrap();
}

fn sheet_engine(handler: Option<Arc<dyn NativeCommandHandler>>) -> Arc<SyncbaseNativeEngine> {
    let lock = include_str!("../../../examples/spreadsheet/syncbase.lock.json");
    let commands: Json = serde_json::from_str::<Json>(lock).unwrap()["ir"]["commands"].clone();
    let mut schema: Json = serde_json::from_str(&schema_json_from_lockfile(lock.into()).unwrap()).unwrap();
    schema["models"]["BudgetRow"]["fields"].as_array_mut().unwrap().push(json!({ "name": "log", "fieldType": "crdt" }));
    SyncbaseNativeEngine::open_with_commands(schema.to_string(), None, Some(commands.to_string()), vec!["adjustQuarter".into()], handler)
        .unwrap()
}

/// A log an earlier version wrote holds the command itself: it replays with the
/// handlers given to `open_with_commands`, and opening without them says so.
#[test]
fn a_store_with_a_command_in_its_log_opens_with_the_apps_commands() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("wal")).unwrap();
    let event = json!({
        "seq": 1, "clientEventId": "me:1",
        "op": { "op": "command", "name": "adjustQuarter", "model": "BudgetRow", "id": rid("r1"),
                "payload": { "t": "Json", "v": r#"{"quarter":"q1","delta":50}"# } }
    });
    std::fs::write(dir.path().join("wal/wal.jsonl"), format!("{event}\n")).unwrap();
    let schema = schema_json_from_lockfile(include_str!("../../../examples/spreadsheet/syncbase.lock.json").into()).unwrap();
    let open = |handled: Vec<String>, handler: Option<Arc<dyn NativeCommandHandler>>| {
        SyncbaseNativeEngine::open_with_commands(schema.clone(), Some(dir.path().to_str().unwrap().into()), None, handled, handler)
    };
    let e = open(vec!["adjustQuarter".into()], Some(Arc::new(AdjustQuarter))).unwrap();
    assert_eq!(e.head_seq(), 1);
    assert_eq!(sheet_row(&e, "r1")["fields"]["q1"], json!(50));
    drop(e);
    let err = format!("{:?}", open(Vec::new(), None).err().expect("no handler"));
    assert!(err.contains("unknown command: adjustQuarter"), "{err}");
}

fn sheet_row(e: &SyncbaseNativeEngine, id: &str) -> Json {
    let rows: Json = serde_json::from_str(&client_rows_from_engine(e.scan_model("BudgetRow".into()).unwrap()).unwrap()).unwrap();
    rows.as_array().unwrap().iter().find(|r| r["id"] == rid(id)).cloned().unwrap_or(Json::Null)
}

fn hydrate_line(e: &SyncbaseNativeEngine, q1: f64, status: &str) {
    let f = |v: Json| json!({ "seq": 1, "kind": "scalar", "value": v });
    let row = json!({
        "key": { "model": "BudgetRow", "id": rid("r1") },
        "row": {
            "fields": { "workbookId": f(json!("fy2026")), "q1": f(json!(q1)), "status": f(json!(status)) },
            "deletedAt": null, "recreatedSeq": 1, "syncGroupsSeq": 1, "syncGroups": ["sheet:fy2026"], "updatedSeq": 1
        }
    });
    let rows = engine_rows_from_server(json!([row]).to_string()).unwrap();
    e.hydrate_rows(rows, Some(1)).unwrap();
}

fn command(name: &str, payload: Json) -> Json {
    json!({ "op": "command", "name": name, "model": "BudgetRow", "id": rid("r1"), "payload": payload })
}

#[test]
fn app_commands_predict_locally_and_re_expand_on_rebase() {
    let e = sheet_engine(Some(Arc::new(AdjustQuarter)));
    hydrate_line(&e, 100.0, "flagged");

    local(&e, "me:1", command("adjustQuarter", json!({ "quarter": "q1", "delta": 50 })));
    assert_eq!(sheet_row(&e, "r1")["fields"]["q1"], json!(150));
    // What goes to the server is the command, for its JS to expand.
    let sent: Json = serde_json::from_str(&client_mutations_from_engine(e.pending_mutations_json().unwrap()).unwrap()).unwrap();
    assert_eq!(sent[0]["op"]["op"], json!("command"));

    // Someone else's nudge commits first (as the server's expanded patch): ours applies on top.
    apply_server(&e, json!({
        "events": [{ "seq": 2, "clientEventId": "other:1", "op": { "op": "patch", "model": "BudgetRow", "id": rid("r1"), "fields": { "q1": 1000 } } }],
        "headSeq": 2
    }));
    assert_eq!(sheet_row(&e, "r1")["fields"]["q1"], json!(1050));
    assert_eq!(pending_ids(&e), ["me:1"]);

    // The commit of ours carries the server's expansion and settles it.
    apply_server(&e, json!({
        "events": [{ "seq": 3, "clientEventId": "me:1", "op": { "op": "patch", "model": "BudgetRow", "id": rid("r1"), "fields": { "q1": 1050 } } }],
        "headSeq": 3
    }));
    assert!(pending_ids(&e).is_empty());
    assert_eq!(sheet_row(&e, "r1")["fields"]["q1"], json!(1050));
}

#[test]
fn commands_without_a_handler_queue_and_handler_errors_reject() {
    let e = sheet_engine(Some(Arc::new(AdjustQuarter)));
    hydrate_line(&e, 100.0, "flagged");

    // `setRowStatus` is serverOnly and unhandled: queued, no local effect, sent as is.
    local(&e, "me:1", command("setRowStatus", json!({ "status": "approved" })));
    assert_eq!(pending_ids(&e), ["me:1"]);
    assert_eq!(sheet_row(&e, "r1")["fields"]["status"], json!("flagged"));

    // A handler's `{"error"}` rejects the write; a name no one knows fails too.
    let bad = |op: Json| e.apply_local("me:x".into(), engine_op_from_client(op.to_string()).unwrap());
    assert!(bad(command("adjustQuarter", json!({ "quarter": "q1", "delta": "lots" }))).is_err());
    assert!(bad(command("noSuchCommand", json!({}))).is_err());
    for (payload, reason) in [
        (json!({ "quarter": "q1", "delta": 1, "row": "r2" }), "invalid row ID 'r2'"),
        (json!({ "quarter": "log", "delta": 1 }), "'BudgetRow.log' is a CRDT field"),
    ] {
        let err = bad(command("adjustQuarter", payload)).unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
    }
    assert_eq!(pending_ids(&e), ["me:1"]);

    // Without a handler, the lockfile's serverOnly `adjustQuarter` queues too.
    let plain = sheet_engine(None);
    hydrate_line(&plain, 100.0, "flagged");
    local(&plain, "me:1", command("adjustQuarter", json!({ "quarter": "q1", "delta": 50 })));
    assert_eq!(sheet_row(&plain, "r1")["fields"]["q1"], json!(100));
}

#[test]
fn next_writes_names_the_rows_to_follow_and_takes_500_writes_at_a_time() {
    let lock = include_str!("../../../examples/spreadsheet/syncbase.lock.json");
    let mut schema: Json = serde_json::from_str(&schema_json_from_lockfile(lock.into()).unwrap()).unwrap();
    schema["models"]["BudgetRow"]["loadStrategy"] = json!("partial");
    schema["models"]["Workbook"]["loadStrategy"] = json!("instant");
    let e = SyncbaseNativeEngine::open_with_commands(schema.to_string(), None, None, vec!["adjustQuarter".into()], Some(Arc::new(AdjustQuarter))).unwrap();
    hydrate_line(&e, 100.0, "flagged");
    let next = |after: u64| -> Json { serde_json::from_str(&e.next_writes(after).unwrap()).unwrap() };
    assert_eq!(next(0), json!({ "mutations": [], "rows": [], "through": 0 }));

    let row = |id: &str| json!({ "model": "BudgetRow", "id": rid(id) });
    let patch = |model: &str, id: &str| json!({ "op": "patch", "model": model, "id": rid(id), "fields": {} });
    let op = json!({ "op": "batch", "model": "BudgetRow", "id": rid("r1"), "ops": [
        command("adjustQuarter", json!({ "quarter": "q1", "delta": 1, "row": rid("r2") })),
        patch("BudgetRow", "r3"),
        patch("Workbook", "w1"),
    ] });
    local(&e, "me:0", op);
    let first = next(0);
    assert_eq!(first["mutations"].as_array().unwrap().len(), 1);
    assert_eq!(first["mutations"][0]["op"]["ops"][0]["op"], json!("command"));
    let mut want = [row("r1"), row("r2"), row("r3")];
    want.sort_by_key(|r| r["id"].to_string());
    assert_eq!(first["rows"], json!(want));

    for i in 1..=600 {
        local(&e, &format!("me:{i}"), patch("BudgetRow", "r1"));
    }
    assert_eq!(e.pending_count().unwrap(), 601);
    let ids = |page: &Json| -> Vec<String> { page["mutations"].as_array().unwrap().iter().map(|m| m["clientEventId"].as_str().unwrap().into()).collect() };
    let (a, b) = (next(0), next(next(0)["through"].as_u64().unwrap()));
    let all: Vec<String> = (0..=600).map(|i| format!("me:{i}")).collect();
    assert_eq!((ids(&a), ids(&b)), (all[..500].to_vec(), all[500..].to_vec()));
    assert_eq!(b["rows"], json!([row("r1")]));
    assert_eq!(next(b["through"].as_u64().unwrap())["mutations"], json!([]));
}

/// A handler that (wrongly) calls the engine gets an error instead of deadlocking on its lock.
struct Reentrant(std::sync::OnceLock<Arc<SyncbaseNativeEngine>>, std::sync::Mutex<Option<bool>>);

impl NativeCommandHandler for Reentrant {
    fn apply(&self, _: String, model: String, id: String, _: Option<String>, _: String) -> String {
        let failed = self.0.get().unwrap().pending_mutations_json().is_err();
        *self.1.lock().unwrap() = Some(failed);
        json!({ "ops": [{ "op": "patch", "model": model, "id": id, "fields": { "q1": 1 } }] }).to_string()
    }
}

#[test]
fn a_handler_calling_the_engine_errors_instead_of_deadlocking() {
    let h = Arc::new(Reentrant(std::sync::OnceLock::new(), std::sync::Mutex::new(None)));
    let e = sheet_engine(Some(h.clone()));
    h.0.set(e.clone()).ok();
    hydrate_line(&e, 100.0, "flagged");
    local(&e, "me:1", command("adjustQuarter", json!({ "quarter": "q1", "delta": 1 })));
    assert_eq!(*h.1.lock().unwrap(), Some(true));
    assert!(e.pending_mutations_json().is_ok());
}

#[test]
fn yrs_xml_fragment_rich_text_edits_marks_and_relative_positions() {
    let a = YrsDocument::new();
    let b = YrsDocument::new();
    assert_ne!(a.client_id(), 0);

    // Seed a Tiptap-style XmlFragment with heading (numeric level!), paragraph with marks,
    // bulletList, and blockquote.
    let initial_nodes = json!([
        {
            "kind": "element",
            "tag": "heading",
            "attrs": { "level": 2 },
            "children": [{ "kind": "text", "deltas": [{ "insert": "Why we exist" }] }]
        },
        {
            "kind": "element",
            "tag": "paragraph",
            "attrs": {},
            "children": [{
                "kind": "text",
                "deltas": [
                    { "insert": "Ship " },
                    { "insert": "fast", "attrs": { "bold": {} } },
                    { "insert": " with " },
                    { "insert": "syncbase", "attrs": { "code": {} } }
                ]
            }]
        },
        {
            "kind": "element",
            "tag": "bulletList",
            "attrs": {},
            "children": [{
                "kind": "element",
                "tag": "listItem",
                "attrs": {},
                "children": [{
                    "kind": "element",
                    "tag": "paragraph",
                    "attrs": {},
                    "children": [{ "kind": "text", "deltas": [{ "insert": "Clarity first" }] }]
                }]
            }]
        }
    ]);

    let init_update = a
        .xml_insert_nodes_json("body".into(), vec![], 0, initial_nodes.to_string())
        .unwrap();
    b.apply_update(init_update).unwrap();

    let parsed: Json = serde_json::from_str(&b.get_xml_fragment_json("body".into()).unwrap()).unwrap();
    assert_eq!(parsed[0]["tag"], json!("heading"));
    assert_eq!(parsed[0]["attrs"]["level"], json!(2));
    assert_eq!(parsed[1]["children"][0]["deltas"][1]["insert"], json!("fast"));
    assert_eq!(parsed[1]["children"][0]["deltas"][1]["attrs"]["bold"], json!({}));
    assert_eq!(
        b.get_xml_fragment_plain_text("body".into()),
        "Why we exist\nShip fast with syncbase\nClarity first"
    );

    // Track a relative cursor right before "fast" (UTF-16 index 5 in paragraph text [1, 0]).
    let rel_pos = b
        .xml_relative_position_json("body".into(), vec![1, 0], 5, 0)
        .unwrap()
        .expect("sticky index for paragraph text");

    // Concurrent edits: A inserts before the cursor, B formats "fast" as italic and inserts at end.
    let u_a = a
        .xml_text_insert("body".into(), vec![1, 0], 0, "🚀 ".into(), Some("{}".into()))
        .unwrap();
    let u_b1 = b
        .xml_text_format("body".into(), vec![1, 0], 5, 4, json!({ "italic": {} }).to_string())
        .unwrap();
    let u_b2 = b
        .xml_text_insert("body".into(), vec![1, 0], 23, "!".into(), Some("{}".into()))
        .unwrap();

    a.apply_update(u_b1).unwrap();
    a.apply_update(u_b2).unwrap();
    b.apply_update(u_a).unwrap();

    assert_eq!(
        a.get_xml_fragment_json("body".into()).unwrap(),
        b.get_xml_fragment_json("body".into()).unwrap()
    );
    assert_eq!(
        a.get_xml_fragment_plain_text("body".into()),
        "Why we exist\n🚀 Ship fast with syncbase!\nClarity first"
    );

    // "🚀 " is 3 UTF-16 code units (surrogate pair + space), so the relative position moved 5 -> 8.
    let resolved: Json = serde_json::from_str(
        &a.xml_resolve_relative_position_json("body".into(), rel_pos)
            .unwrap()
            .expect("resolved cursor"),
    )
    .unwrap();
    assert_eq!(resolved["path"], json!([1, 0]));
    assert_eq!(resolved["index"], json!(8));
    assert_eq!(resolved["isText"], json!(true));

    // End-of-line relative position (index == len) must also produce and resolve cleanly.
    let end_rel = a
        .xml_relative_position_json("body".into(), vec![0, 0], 12, 0)
        .unwrap()
        .expect("end-of-line sticky index");
    let end_resolved: Json = serde_json::from_str(
        &b.xml_resolve_relative_position_json("body".into(), end_rel)
            .unwrap()
            .expect("resolved end-of-line cursor"),
    )
    .unwrap();
    assert_eq!(end_resolved["path"], json!([0, 0]));
    assert_eq!(end_resolved["index"], json!(12));
    assert_eq!(end_resolved["isText"], json!(true));

    // Change heading level attribute and delete the bullet list.
    let u_attr = a
        .xml_set_element_attr("body".into(), vec![0], "level".into(), "3".into())
        .unwrap();
    let u_del = a
        .xml_delete_children("body".into(), vec![], 2, 1)
        .unwrap();
    b.apply_update(u_attr).unwrap();
    b.apply_update(u_del).unwrap();

    let after: Json = serde_json::from_str(&b.get_xml_fragment_json("body".into()).unwrap()).unwrap();
    assert_eq!(after.as_array().unwrap().len(), 2);
    assert_eq!(after[0]["attrs"]["level"], json!(3));
}

const LISTS: &str = r#"{"models":{"Task":{"name":"Task","loadStrategy":"partial","indexes":[],"fields":[{"name":"title","fieldType":"string","indexed":false,"lazy":false},{"name":"team","fieldType":"string","indexed":true,"lazy":false}]}}}"#;

fn task_rows(ids: std::ops::Range<usize>, group: &str) -> String {
    let rows = ids.map(|i| {
        let mut row = RowState::default();
        let fields = [("title".to_string(), syncbase_core::Value::String("theirs".into()))].into();
        let put = MutationOp::Put { model: "Task".into(), id: rid(&format!("t{i}")), fields, sync_groups: vec![group.into()] };
        syncbase_core::mutation::apply_primitive_op(&mut row, i as u64 + 1, &put).unwrap();
        (put.row_key(), row)
    });
    serde_json::to_string(&rows.collect::<Vec<_>>()).unwrap()
}

/// An app is killed between any two of these steps, so nothing here ends by closing the engine.
#[test]
fn unsent_edits_survive_a_killed_app() {
    let dir = tempfile::tempdir().unwrap();
    let open = || SyncbaseNativeEngine::open(LISTS.into(), Some(dir.path().to_str().unwrap().into())).unwrap();
    let e = open();
    let load = e.begin_load().unwrap();
    load.load_snapshot(task_rows(0..ROWS_KEPT + 5, "a"), 9_000, "{}".into(), vec!["a".into()]).unwrap();
    e.finish_load(load).unwrap();
    // The oldest rows, which the cleanup at the next start takes, but for those with an edit.
    let patch = json!({ "op": "patch", "model": "Task", "id": rid("t0"), "fields": { "title": { "t": "String", "v": "mine" } } });
    e.apply_local("c1".into(), patch.to_string()).unwrap();
    for _ in 0..2 {
        let e = open();
        assert!(e.is_complete().unwrap());
        assert_eq!(e.pending_count().unwrap(), 1);
        assert_eq!(title(&e.get("Task".into(), rid("t0")).unwrap().unwrap()), "mine");
        assert!(e.get("Task".into(), rid("t1")).unwrap().is_none());
        assert!(e.next_writes(0).unwrap().contains("c1"));
    }
    open().lock().unwrap().clear().unwrap();
    let e = open();
    assert!(e.pending_count().unwrap() == 0 && !e.is_complete().unwrap());
}

#[test]
fn a_list_fetched_before_a_row_left_is_refused() {
    let e = SyncbaseNativeEngine::open(LISTS.into(), None).unwrap();
    let list = || Some(ReplicaSlice { model: "Task".into(), index: "team".into(), key: "eng".into() });
    let token = e.read_token().unwrap();
    e.purge_unauthorized_rows(vec!["a".into()]).unwrap();
    assert!(matches!(e.hydrate_slice(list(), task_rows(0..1, "b"), token), Err(FfiError::Stale)));
    assert!(e.get("Task".into(), rid("t0")).unwrap().is_none());
    let load = e.begin_load().unwrap();
    load.load_snapshot(task_rows(0..1, "b"), 1, "{}".into(), vec!["b".into()]).unwrap();
    e.lock().unwrap().clear().unwrap();
    assert!(matches!(e.finish_load(load), Err(FfiError::Stale)));
    assert!(e.get("Task".into(), rid("t0")).unwrap().is_none() && !e.is_complete().unwrap());
}

/// An update of client `client` from clock `clock` on: `blocks` are the bytes after that.
fn yjs(count: u8, client: u8, clock: u8, blocks: &[u8]) -> Vec<u8> {
    [&[1, count, client, clock], blocks, &[0]].concat()
}

/// The text of `body` after these updates, in a document that got them and in one that loads its state.
fn yjs_text(updates: &[&[u8]]) -> String {
    let doc = YrsDocument::new();
    for u in updates {
        doc.apply_update(u.to_vec()).unwrap();
    }
    let again = YrsDocument::from_update(doc.encode_state_as_update()).unwrap();
    let text = doc.get_text("body".into());
    assert_eq!(again.get_text("body".into()), text);
    // Small numbers, so each client is two bytes. They come in any order.
    let clocks = |d: &YrsDocument| d.encode_state_vector()[1..].chunks(2).map(<[u8]>::to_vec).collect::<std::collections::BTreeSet<_>>();
    assert_eq!(clocks(&again), clocks(&doc));
    let merged = merge_yrs_updates(updates.iter().map(|u| u.to_vec()).collect()).unwrap();
    assert_eq!(YrsDocument::from_update(merged).unwrap().get_text("body".into()), text);
    text
}

const BODY: [u8; 6] = [1, 4, b'b', b'o', b'd', b'y'];

#[test]
fn yjs_deletions_wait_for_their_text() {
    let first = yjs(1, 1, 0, &[&[4], &BODY[..], b"\x03abc"].concat());
    let second = yjs(1, 1, 3, b"\x84\x01\x02\x03def");
    let gone = [0, 1, 1, 1, 1, 4];
    assert_eq!(yjs_text(&[&gone, &first, &second]), "af");
    assert_eq!(yjs_text(&[&first, &gone, &second]), "af");
    assert_eq!(yjs_text(&[&second, &gone, &first]), "af");
}

#[test]
fn yjs_edits_inside_an_emoji_keep_all_other_text() {
    let base = yjs(1, 1, 0, &[&[4], &BODY[..], "\u{6}a😀b".as_bytes()].concat());
    let inside = yjs(1, 2, 0, b"\xc4\x01\x01\x01\x02\x01X");
    assert_eq!(yjs_text(&[&base, &inside]), "a\u{fffd}X\u{fffd}b");
    assert_eq!(yjs_text(&[&base, &[0, 1, 1, 1, 2, 1]]), "a\u{fffd}b");

    // An edit made here takes the whole character.
    let edited = |f: &dyn Fn(&YrsDocument)| {
        let d = YrsDocument::from_update(base.clone()).unwrap();
        f(&d);
        d.get_text("body".into())
    };
    let body = || "body".to_string();
    assert_eq!(edited(&|d| drop(d.insert_text(body(), 2, "x".into()))), "a😀xb");
    assert_eq!(edited(&|d| drop(d.delete_text(body(), 1, 1))), "ab");
    assert_eq!(edited(&|d| drop(d.delete_text(body(), 2, 1))), "a😀");
    let d = YrsDocument::new();
    let f = || "f".to_string();
    d.xml_insert_nodes_json(f(), vec![], 0, r#"[{"kind":"text","deltas":[{"insert":"a\ud83d\ude00b"}]}]"#.into()).unwrap();
    d.xml_text_insert(f(), vec![0], 2, "x".into(), None).unwrap();
    d.xml_text_delete(f(), vec![0], 1, 1).unwrap();
    assert_eq!(d.get_xml_fragment_json(f()).unwrap(), r#"[{"kind":"text","deltas":[{"insert":"axb"}]}]"#);
}

#[test]
fn yjs_blocks_without_a_place_do_not_stop_the_others() {
    let hello = yjs(1, 5, 0, &[&[4], &BODY[..], b"\x05hello"].concat());
    let world = yjs(1, 5, 5, b"\x84\x05\x04\x06 world");
    for bad in [
        &[1, 1, 7, 0, 4, 0, 5, 1, 1, b'!', 0][..],                     // the parent is a letter
        &[2, 1, 8, 0, 132, 7, 0, 1, b'!', 1, 7, 0, 132, 8, 0, 1, b'!', 0], // each waits for the other
        &[1, 1, 7, 0, 132, 5, 99, 1, b'!', 0],                          // waits forever
    ] {
        for order in [[bad, &hello, &world], [&hello, bad, &world], [&world, &hello, bad]] {
            assert_eq!(yjs_text(&order), "hello world");
        }
        let doc = YrsDocument::new();
        for _ in 0..3 {
            doc.apply_update(bad.to_vec()).unwrap();
        }
        assert!(doc.encode_state_as_update().len() <= bad.len() + 2, "what waits piles up");
    }
}

#[test]
fn yjs_hooks_and_subdocuments_pass_through() {
    // map.h = new Y.XmlHook("hook"), map.d = a subdocument, then text.
    let update = yjs(3, 1, 0, &[&b"\x27\x01\x03map\x01h\x05\x04hook\x29\x01\x03map\x01d\x04guid\x76\x00\x04"[..], &BODY, b"\x02hi"].concat());
    assert_eq!(yjs_text(&[&update]), "hi");
    let doc = YrsDocument::from_update(update.clone()).unwrap();
    assert_eq!(doc.encode_state_as_update(), update);
    assert_eq!(doc.encode_diff(vec![0]).unwrap(), update);

    let hook = yjs(1, 1, 0, b"\x07\x01\x01f\x05\x04hook");
    let doc = YrsDocument::from_update(hook).unwrap();
    assert_eq!(doc.get_xml_fragment_json("f".into()).unwrap(), "[]");
    assert!(doc.xml_set_element_attr("f".into(), vec![0], "a".into(), "1".into()).is_err());
}

#[test]
fn yjs_nodes_after_a_value_that_is_no_node_are_read() {
    // Elements with a "!" between them, of which the text is only a value.
    let update = yjs(3, 1, 0, b"\x07\x01\x01f\x03\x01p\x84\x01\x00\x01!\x87\x01\x01\x03\x01q");
    let doc = YrsDocument::from_update(update).unwrap();
    let nodes = doc.get_xml_fragment_json("f".into()).unwrap();
    assert_eq!(nodes, r#"[{"kind":"element","tag":"p","attrs":{},"children":[]},{"kind":"element","tag":"q","attrs":{},"children":[]}]"#);
    let place = doc.xml_relative_position_json("f".into(), vec![2], 0, -1).unwrap().unwrap();
    assert_eq!(doc.xml_resolve_relative_position_json("f".into(), place).unwrap().unwrap(), r#"{"path":[2],"index":0,"isText":false}"#);
}

#[test]
fn yjs_updates_that_would_crash_are_refused() {
    let large = [1, 1, 128, 128, 128, 128, 16, 0, 4, 1, 1, b't', 1, b'a', 0];
    let deep = [&[1, 1, 1, 0, 8, 1, 1, b'a', 1][..], &[117, 1].repeat(100_000), &[126, 0]].concat();
    let counts = [1, 1, 1, 0, 8, 1, 1, b'a', 255, 255, 255, 255, 15, 126, 0];
    let doc = YrsDocument::new();
    doc.set_text("body".into(), "kept".into());
    let before = doc.encode_state_as_update();
    for bad in [&large[..], &counts] {
        assert!(doc.apply_update(bad.to_vec()).is_err());
    }
    assert_eq!(doc.encode_state_as_update(), before);
    // The engine in Blood can take this one.
    let _ = doc.apply_update(deep);
    assert_eq!(doc.get_text("body".into()), "kept");
    let Err(FfiError::Yrs { msg }) = merge_yrs_updates(vec![large.to_vec()]) else { panic!("merged") };
    assert_eq!(msg, "a client id has more than 32 bits");
    // A value where a text has its characters.
    let doc = YrsDocument::from_update(yjs(2, 1, 0, &[&[4], &BODY[..], b"\x01a\x88\x01\x00\x01\x7e"].concat())).unwrap();
    doc.set_text("body".into(), "new".into());
    assert_eq!(doc.get_text("body".into()), "new");
}

#[test]
fn a_new_yjs_node_at_the_start_goes_first() {
    // A fragment that holds <old/> of client 1, below any id made here.
    let doc = YrsDocument::from_update(yjs(1, 1, 0, b"\x07\x01\x01f\x03\x03old")).unwrap();
    doc.xml_insert_nodes_json("f".into(), vec![], 0, r#"{"kind":"element","tag":"new"}"#.into()).unwrap();
    let nodes: serde_json::Value = serde_json::from_str(&doc.get_xml_fragment_json("f".into()).unwrap()).unwrap();
    assert_eq!((nodes[0]["tag"].as_str(), nodes[1]["tag"].as_str()), (Some("new"), Some("old")));
}
