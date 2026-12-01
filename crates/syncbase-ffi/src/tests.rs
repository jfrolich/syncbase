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
        "op": "put", "model": "Issue", "id": id,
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
            "op": "patch", "model": "Issue", "id": "q004",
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
            "op": "put", "model": "Issue", "id": "fork-1",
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
            Some(syncbase_core::Value::I64(p)) => (*p, k.id.clone()),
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
        .map(|h| h["id"].as_str().unwrap().to_string())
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

    // 3 `qa` candidates out of ~80 rows: candidate-first heap wins.
    let v: Json =
        serde_json::from_str(&e.explain_json(spec_json("qa", 2), None, false).unwrap()).unwrap();
    assert_eq!(v["analyzed"], false);
    assert!(v.get("actual").is_none());
    assert_eq!(
        v["selectedPlan"],
        "IndexAccess(teamId keys=1) -> CandidateFirstTopK(k=3)"
    );
    let text = v["text"].as_str().unwrap();
    assert!(text.starts_with("explain Issue (dry)"), "{text}");
    assert!(
        text.contains("OrderFirst not-selected(selective-candidates-cheaper)"),
        "{text}"
    );

    // ~50 `design` candidates, k = 2: walking `__ord:priority` wins.
    let v: Json = serde_json::from_str(
        &e.explain_json(spec_json("design", 1), Some(eng_filter()), true)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(v["analyzed"], true);
    assert_eq!(
        v["selectedPlan"],
        "IndexAccess(teamId keys=1) -> OrderFirst(priority Asc)"
    );
    let text = v["text"].as_str().unwrap();
    assert!(text.starts_with("explain Issue (analyzed)"), "{text}");
    assert!(
        text.contains("CandidateFirstTopK not-selected(order-first-cheaper)"),
        "{text}"
    );
    assert!(text.contains("  actual:"), "{text}");
    assert_eq!(v["actual"]["segmentsConsulted"], 2);
    assert_eq!(v["actual"]["overlaysConsulted"], 1);
    // The rendered text is exactly the core `format_text` of the same report.
    let mut report = v.clone();
    report.as_object_mut().unwrap().remove("text");
    let report: syncbase_core::ExplainReport = serde_json::from_value(report).unwrap();
    assert_eq!(report.format_text(), text);

    let v: Json = serde_json::from_str(
        &e.explain_in_overlay_json("fork".into(), spec_json("eng", 3), None, true)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(v["actual"]["rowsReturned"], 3);
    assert_eq!(v["actual"]["overlaysConsulted"], 1);
    assert!(v["text"].as_str().unwrap().contains("returned=3"));
    let dry = e
        .explain_in_overlay_json("fork".into(), spec_json("qa", 2), Some(eng_filter()), false)
        .unwrap();
    assert!(dry.contains("CandidateFirstTopK(k=3)"));
}

#[test]
fn query_methods_report_errors_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let confirmed_eng = {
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
        // Confirmed (non-optimistic) eng issues, in query order.
        let rows: Vec<(RowKey, RowState)> = e
            .lock()
            .unwrap()
            .confirmed_view()
            .scan_model("Issue", None)
            .unwrap();
        oracle(&rows, "eng", None)
    };
    // Optimistic and fork state are in-memory only; segments + WAL replay remain.
    let e = SyncbaseNativeEngine::open(schema_json(), Some(path)).unwrap();
    assert_eq!(
        all_pages(|s| e.query_json(s, None).unwrap(), &spec_json("eng", 4)),
        confirmed_eng
    );
    assert!(!confirmed_eng.contains(&"q004".to_string()));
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
            "op": "patch", "model": "Issue", "id": "q004",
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
    assert_eq!(out["pending"]["op"]["id"], "d1");
    let affected = out["affected"].as_array().unwrap();
    assert_eq!(affected.len(), 1, "{out}");
    assert_eq!(affected[0]["key"]["id"], "d1");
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
    assert_eq!(v["actual"]["rowsReturned"], 2);
    assert_eq!(v["actual"]["overlaysConsulted"], 1);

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
    assert!(e.get("Issue".into(), "f1".into()).unwrap().is_none());

    // Promote moves the draft's mutations into the default optimistic overlay.
    let out: Json = serde_json::from_str(&e.promote_overlay("draft".into()).unwrap()).unwrap();
    let pending = out["pending"].as_array().unwrap();
    assert_eq!(pending.len(), 1, "{out}");
    assert_eq!(pending[0]["clientEventId"], "draft-1");
    assert_eq!(out["affected"][0]["key"]["id"], "d1");
    assert!(e.list_overlays().unwrap().is_empty());
    assert!(!e.discard_overlay("draft".into()).unwrap());
    assert!(matches!(e.promote_overlay("draft".into()), Err(FfiError::Engine { .. })));
    let pending: Vec<Json> = serde_json::from_str(&e.pending_mutations_json().unwrap()).unwrap();
    let events: Vec<&str> = pending
        .iter()
        .map(|p| p["clientEventId"].as_str().unwrap())
        .collect();
    assert_eq!(events, ["local-1", "draft-1"]);
    assert_eq!(title(&e.get("Issue".into(), "d1".into()).unwrap().unwrap()), "draft login");
    let mut want = vec!["d1".to_string()];
    want.extend(base_eng.iter().cloned());
    assert_eq!(overlay_ids(&e, None, "eng"), want);
    assert_eq!(e.count_query_json(eng, None).unwrap(), base_count + 1);
}
