//! Time common calls on both libraries, turn by turn:
//!
//!     cargo run --release --example bench -- <the Rust library> <the Blood library> [part of a name]

use serde_json::{json, Value as Json};
use std::sync::Arc;
use std::time::Instant;
use syncbase_ffi_compare::*;

const ROWS: usize = 10_000;

fn schema() -> String {
    json!({ "models": { "Issue": { "name": "Issue", "fields": [
        { "name": "title", "fieldType": "string", "fullText": true }, { "name": "priority", "fieldType": "number", "indexed": true },
        { "name": "teamId", "fieldType": "string", "indexed": true }, { "name": "votes", "fieldType": "crdt", "crdtCodec": "pn-counter" }],
        "indexes": [{ "name": "team_priority", "fields": ["teamId", "priority"] }] } } }).to_string()
}

fn put(id: &str, i: usize) -> Json {
    json!({ "op": "put", "model": "Issue", "id": rid(id), "sync_groups": [format!("team:{}", i % 20)], "fields": {
        "title": { "t": "String", "v": format!("Fix the login flow number {i} of word{}", i % 97) }, "priority": { "t": "I64", "v": i % 5 }, "teamId": { "t": "String", "v": format!("team{}", i % 100) } } })
}

fn batch(from: usize, n: usize) -> String {
    let events: Vec<Json> = (from..from + n).map(|i| json!({ "seq": i + 1, "clientEventId": null, "op": put(&format!("i{i:06}"), i) })).collect();
    json!({ "events": events, "headSeq": from + n }).to_string()
}

fn filled(dir: Option<String>) -> Arc<SyncbaseNativeEngine> {
    let e = SyncbaseNativeEngine::open(schema(), dir).unwrap();
    for from in (0..ROWS).step_by(1000) { e.apply_server_batch(batch(from, 1000)).unwrap(); }
    e.flush_l0().unwrap();
    e
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let libs = [Lib::load(&args[1]), Lib::load(&args[2])];
    let only = args.get(3).cloned().unwrap_or_default();
    println!("| Call | Rust µs | Blood µs | Blood / Rust | Of most rounds |\n| --- | ---: | ---: | ---: | --- |");
    // The middle time of a call over rounds that change from one library to the other.
    let rounds = std::env::var("ROUNDS").map_or(15, |n| n.parse().unwrap());
    let bench = |name: &str, calls: usize, setup: &dyn Fn() -> Box<dyn FnMut(usize)>| {
        if !name.contains(&only) { return }
        let mut fs = libs.map(|l| with_lib(l, setup));
        let mut times = [vec![], vec![]];
        for round in 0..rounds {
            for k in 0..2 {
                with_lib(libs[k], || {
                    let start = Instant::now();
                    for i in 0..calls { fs[k](round * calls + i) }
                    if round > 0 { times[k].push(start.elapsed().as_secs_f64() * 1e6 / calls as f64) }
                });
            }
        }
        // The ratios of the rounds without the outer eighths.
        let mut each: Vec<f64> = times[0].iter().zip(&times[1]).map(|(a, b)| b / a).collect();
        for t in times.iter_mut().chain([&mut each]) { t.sort_by(f64::total_cmp) }
        let (low, high) = (each[each.len() / 8], each[each.len() - 1 - each.len() / 8]);
        let [a, b] = times.map(|t| t[t.len() / 2]);
        println!("| {name} | {a:.2} | {b:.2} | {:.2} | {low:.2} to {high:.2} |", b / a);
    };
    let engines = libs.map(|_| std::cell::OnceCell::new());
    let engine = || engines[(!std::ptr::eq(lib(), libs[0])) as usize].get_or_init(|| filled(None)).clone();
    let on = |name: &str, calls: usize, f: &'static dyn Fn(&SyncbaseNativeEngine, usize)| bench(name, calls, &|| { let e = engine(); Box::new(move |i| f(&e, i)) });

    on("headSeq", 20_000, &|e, _| { e.head_seq(); });
    // Made beforehand: to make an id takes longer than to find that there is no such row.
    static IDS: std::sync::LazyLock<Vec<String>> = std::sync::LazyLock::new(|| (0..ROWS).map(|i| rid(&format!("i{:06}", i * 7919 % ROWS))).chain([rid("none"), rid("i000100x")]).chain((0..1000).map(|i| rid(&format!("i{i:06}")))).collect());
    on("get, a row", 2000, &|e, i| { e.get("Issue".into(), IDS[i % ROWS].clone()).unwrap().unwrap(); });
    on("get, no row", 2000, &|e, _| assert!(e.get("Issue".into(), IDS[ROWS].clone()).unwrap().is_none()));
    on("get, no row among others", 2000, &|e, _| assert!(e.get("Issue".into(), IDS[ROWS + 1].clone()).unwrap().is_none()));
    // The same where the rows are not flushed.
    let fresh = |name: &str, f: &'static dyn Fn(&SyncbaseNativeEngine, usize)| bench(name, 2000, &|| {
        let e = SyncbaseNativeEngine::open(schema(), None).unwrap();
        e.apply_server_batch(batch(0, 1000)).unwrap();
        Box::new(move |i| f(&e, i))
    });
    fresh("get, a row in memory", &|e, i| { e.get("Issue".into(), IDS[ROWS + 2 + i % 1000].clone()).unwrap().unwrap(); });
    fresh("get, no row in memory", &|e, _| assert!(e.get("Issue".into(), IDS[ROWS + 1].clone()).unwrap().is_none()));
    let eq = |field: &str, v: Json| json!({ "type": "eq", "field": field, "value": v });
    let team = eq("teamId", json!({ "t": "String", "v": "team7" }));
    let page = json!({ "model": "Issue", "filter": team, "sort": [{ "field": "priority", "direction": "desc" }], "limit": 20 }).to_string();
    let all = json!({ "model": "Issue", "filter": team }).to_string();
    let text = json!({ "model": "Issue", "filter": { "type": "text", "query": "login word13" }, "limit": 20 }).to_string();
    let groups = json!({ "model": "Issue", "aggregate": { "groups": [{ "name": "team", "field": "teamId", "form": "value" }], "measures": [{ "name": "n", "kind": "countAll" }] } }).to_string();
    let filter = json!({ "syncGroups": ["team:7"], "subscriptions": [] }).to_string();
    let query = |name: &str, calls: usize, spec: &str, filter: Option<String>| bench(name, calls, &|| { let (e, s, f) = (engine(), spec.to_string(), filter.clone()); Box::new(move |_| { e.query_json(s.clone(), f.clone()).unwrap(); }) });
    query("query, first 20 of 100", 100, &page, None);
    query("query, 100 rows", 100, &all, None);
    query("query, 100 rows, sync groups", 100, &all, Some(filter));
    query("query, words", 20, &text, None);
    bench("count, 100 rows", 200, &|| { let (e, s) = (engine(), all.clone()); Box::new(move |_| assert_eq!(e.count_query_json(s.clone(), None).unwrap(), 100)) });
    bench("aggregate, 10,000 rows", 5, &|| { let (e, s) = (engine(), groups.clone()); Box::new(move |_| { e.aggregate_json(s.clone(), None).unwrap(); }) });
    on("scanIndex, 100 rows", 50, &|e, _| assert!(e.scan_index("Issue".into(), "teamId".into(), "team7".into()).unwrap().len() > 9000));
    on("scanModel, 10,000 rows", 1, &|e, _| assert!(e.scan_model("Issue".into()).unwrap().len() > 900_000));
    on("searchFullText, 20", 20, &|e, _| assert!(e.search_full_text("Issue".into(), "title".into(), "login word13".into(), Some(20)).unwrap().len() > 1000));

    bench("applyLocal, a put", 50, &|| {
        let e = SyncbaseNativeEngine::open(schema(), None).unwrap();
        Box::new(move |i| { e.apply_local(format!("me:{i}"), put(&format!("n{}", i % 50), i).to_string()).unwrap(); })
    });
    let batches = |dir: bool, n: usize| move || -> Box<dyn FnMut(usize)> {
        let d = tempfile::tempdir().unwrap();
        let e = SyncbaseNativeEngine::open(schema(), dir.then(|| d.path().to_str().unwrap().into())).unwrap();
        let all: Vec<String> = (0..rounds * if n == 1 { 20 } else { 5 }).map(|i| batch(i * n, n)).collect();
        Box::new(move |i| { let _ = &d; e.apply_server_batch(all[i].clone()).unwrap(); })
    };
    bench("applyServerBatch, 1 event in memory", 20, &batches(false, 1));
    bench("applyServerBatch, 100 events", 5, &batches(false, 100));
    bench("applyServerBatch, 1 event, files", 10, &batches(true, 1));
    bench("hydrateRows, 1,000 rows", 1, &|| {
        let rows = serde_json::from_str::<Vec<Json>>(&engine().scan_model("Issue".into()).unwrap()).unwrap();
        let rows = json!(rows[..1000]).to_string();
        Box::new(move |_| { SyncbaseNativeEngine::open(schema(), None).unwrap().hydrate_rows(rows.clone(), Some(20_000)).unwrap(); })
    });
    bench("flushL0, 1,000 rows", 1, &|| Box::new(|_| {
        let e = SyncbaseNativeEngine::open(schema(), None).unwrap();
        e.apply_server_batch(batch(0, 1000)).unwrap();
        e.flush_l0().unwrap();
    }));
    bench("open, 10,000 rows in files", 2, &|| {
        let d = tempfile::tempdir().unwrap();
        let at = d.path().to_str().unwrap().to_string();
        drop(filled(Some(at.clone())));
        Box::new(move |_| { let _ = &d; assert_eq!(SyncbaseNativeEngine::open(schema(), Some(at.clone())).unwrap().head_seq(), ROWS as u64); })
    });

    // A replica of a model that apps load by lists: 50 lists of 20 rows, and 200 rows in none.
    let list = |i: usize| ReplicaSlice { model: "Issue".into(), index: "teamId".into(), key: format!("team{i}") };
    let rows_of = move |from: usize, n: usize, team: String| json!((from..from + n).map(|i| json!([{ "model": "Issue", "id": rid(&format!("i{i:06}")) }, { "updated_seq": i + 1, "sync_groups": ["g1"], "deleted_at": null, "fields": {
        "title": { "seq": 1, "value": { "kind": "Scalar", "data": { "t": "String", "v": format!("Fix the login flow number {i}") } } }, "teamId": { "seq": 1, "value": { "kind": "Scalar", "data": { "t": "String", "v": team } } } } }])).collect::<Vec<_>>()).to_string();
    let partial = || schema().replace("\"name\":\"Issue\"", "\"loadStrategy\":\"partial\",\"name\":\"Issue\"");
    let replica = move |dir: Option<String>| {
        let e = SyncbaseNativeEngine::open(partial(), dir).unwrap();
        e.try_replace("[]".into(), 5000, "{\"p1\":5000,\"p2\":17}".into(), vec!["g1".into(), "g2".into()], vec![]).unwrap();
        for i in 0..50 { e.hydrate_slice(Some(list(i)), rows_of(i * 20, 20, format!("team{i}")), e.read_token().unwrap()).unwrap(); }
        e.hydrate_rows(rows_of(1000, 200, "none".into()), None).unwrap();
        e
    };
    let held = |name: &str, calls: usize, f: &'static dyn Fn(&SyncbaseNativeEngine, usize)| bench(name, calls, &|| {
        let e = replica(None);
        for i in 0..20 { let mut w = put("", i); w["id"] = json!(rid(&format!("w{i}"))); w["partition"] = json!("p1"); e.apply_local(format!("me:{i}"), w.to_string()).unwrap(); }
        Box::new(move |i| f(&e, i))
    });
    held("pendingCount", 5000, &|e, _| assert_eq!(e.pending_count().unwrap(), 20));
    held("isComplete", 5000, &|e, _| assert!(e.is_complete().unwrap()));
    on("partitionSeqs, none", 5000, &|e, _| { e.partition_seqs().unwrap(); });
    held("partitionSeqs", 2000, &|e, _| { e.partition_seqs().unwrap(); });
    held("heldSlices, 50 lists and 200 rows", 20, &|e, _| assert_eq!(e.held_slices().unwrap().len(), 250));
    held("nextWrites, 20", 100, &|e, _| assert!(e.next_writes(0).unwrap().len() > 3000));
    held("nextWrites, none", 2000, &|e, _| assert!(e.next_writes(20).unwrap().len() < 60));
    held("takeIdClashes, none", 2000, &|e, _| { e.take_id_clashes().unwrap(); });
    held("takeDroppedWrites, none", 2000, &|e, _| { e.take_dropped_writes().unwrap(); });
    held("confirmGroups, the same", 1000, &|e, _| { e.confirm_groups(vec!["g1".into(), "g2".into()]).unwrap(); });
    bench("confirmGroups, one gone", 1, &|| Box::new(move |_| { let e = replica(None); e.confirm_groups(vec!["g2".into()]).unwrap(); }));
    bench("hydrateSlice, 20 rows", 5, &|| {
        let e = replica(None);
        let all: Vec<String> = (0..50).map(|i| rows_of(i * 20, 20, format!("team{i}"))).collect();
        Box::new(move |i| { e.hydrate_slice(Some(list(i % 50)), all[i % 50].clone(), e.read_token().unwrap()).unwrap(); })
    });
    bench("hydrateSlice, 20 rows, files", 5, &|| {
        let d = tempfile::tempdir().unwrap();
        let e = replica(Some(d.path().to_str().unwrap().into()));
        let all: Vec<String> = (0..50).map(|i| rows_of(i * 20, 20, format!("team{i}"))).collect();
        Box::new(move |i| { let _ = &d; e.hydrate_slice(Some(list(i % 50)), all[i % 50].clone(), e.read_token().unwrap()).unwrap(); })
    });
    bench("hydrateRows without a head, 20 rows", 5, &|| { let (e, rows) = (replica(None), rows_of(1000, 20, "none".into())); Box::new(move |_| { e.hydrate_rows(rows.clone(), None).unwrap(); }) });
    bench("replaceReplica, 1,000 rows", 1, &|| {
        let (e, rows) = (replica(None), rows_of(0, 1000, "team1".into()));
        Box::new(move |i| { e.try_replace(rows.clone(), 5000 + i as u64, "{\"p1\":9}".into(), vec!["g1".into()], vec![list(1)]).unwrap(); })
    });
    bench("applyServerBatch, 1 event of a partition", 5, &|| {
        let e = replica(None);
        Box::new(move |i| {
            let seq = 5001 + i;
            e.apply_server_batch(json!({ "events": [{ "seq": seq, "clientEventId": null, "partitionId": "p1", "op": put("a", i) }], "headSeq": seq, "partitionSeqs": { "p1": seq } }).to_string()).unwrap();
        })
    });
    bench("applyLocal, a put that finds its partition", 50, &|| {
        let e = replica(None);
        Box::new(move |i| { let mut w = put(&format!("n{}", i % 50), i); w["route"] = json!({ "partition": null, "dataPartition": "p1" }); e.apply_local(format!("me:{i}"), w.to_string()).unwrap(); })
    });
    bench("open, a replica of 50 lists in files", 2, &|| {
        let d = tempfile::tempdir().unwrap();
        let at = d.path().to_str().unwrap().to_string();
        drop(replica(Some(at.clone())));
        Box::new(move |_| { let _ = &d; assert!(SyncbaseNativeEngine::open(partial(), Some(at.clone())).unwrap().is_complete().unwrap()); })
    });

    bench("new document", 2000, &|| Box::new(|_| { YrsDocument::new(); }));
    bench("new document and its first letter", 1000, &|| Box::new(|_| { YrsDocument::new().insert_text("t".into(), 0, "x".into()); }));
    bench("encodeStateVector, one client", 2000, &|| { let d = YrsDocument::new(); d.insert_text("t".into(), 0, "x".into()); Box::new(move |_| { d.encode_state_vector(); }) });
    bench("encodeStateVector, empty", 2000, &|| { let d = YrsDocument::new(); Box::new(move |_| { d.encode_state_vector(); }) });
    bench("encodeDiff, all known", 2000, &|| { let d = YrsDocument::new(); d.insert_text("t".into(), 0, "word ".repeat(2000)); let v = d.encode_state_vector(); Box::new(move |_| { d.encode_diff(v.clone()).unwrap(); }) });
    bench("insertText, 1 letter", 500, &|| { let d = YrsDocument::new(); Box::new(move |i| { d.insert_text("t".into(), i as u32, "x".into()); }) });
    bench("deleteText, 1 letter", 500, &|| { let d = YrsDocument::new(); d.insert_text("t".into(), 0, "word ".repeat(20_000)); Box::new(move |i| { d.delete_text("t".into(), i as u32 * 2 % 9000, 1); }) });
    bench("setText", 500, &|| { let d = YrsDocument::new(); Box::new(move |i| { d.set_text("t".into(), format!("text {i}")); }) });
    bench("getText, 10,000 letters", 200, &|| { let d = YrsDocument::new(); d.insert_text("t".into(), 0, "word ".repeat(2000)); Box::new(move |_| { d.get_text("t".into()); }) });
    bench("applyUpdate, 1 letter", 200, &|| {
        let (a, b) = (YrsDocument::new(), YrsDocument::new());
        let us: Vec<_> = (0..200 * rounds as u32).map(|i| a.insert_text("t".into(), i, "x".into())).collect();
        Box::new(move |i| b.apply_update(us[i].clone()).unwrap())
    });
    let nodes = json!((0..50).map(|i| json!({ "kind": "element", "tag": "p", "attrs": { "level": i }, "children": [{ "kind": "text", "deltas": [{ "insert": "Hello " }, { "insert": "world", "attrs": { "bold": {} } }] }] })).collect::<Vec<_>>()).to_string();
    let rich = |f: fn(&YrsDocument, usize)| { let nodes = nodes.clone(); move || -> Box<dyn FnMut(usize)> { let d = YrsDocument::new(); d.xml_insert_nodes_json("x".into(), vec![], 0, nodes.clone()).unwrap(); Box::new(move |i| f(&d, i)) } };
    bench("getXmlFragmentJson, 50 blocks", 100, &rich(|d, _| { d.get_xml_fragment_json("x".into()).unwrap(); }));
    bench("xmlTextInsert, 1 letter", 100, &rich(|d, i| { d.xml_text_insert("x".into(), vec![(i % 50) as u32, 0], 3, "x".into(), None).unwrap(); }));
    bench("xmlTextFormat", 50, &rich(|d, i| { d.xml_text_format("x".into(), vec![(i % 50) as u32, 0], 1, 4, if i / 50 % 2 == 0 { "{\"i\":true}" } else { "{\"i\":null}" }.into()).unwrap(); }));
    bench("getXmlFragmentPlainText, 50 blocks", 100, &rich(|d, _| { d.get_xml_fragment_plain_text("x".into()); }));
    bench("xmlSetElementAttr", 200, &rich(|d, i| { d.xml_set_element_attr("x".into(), vec![(i % 50) as u32], "level".into(), i.to_string()).unwrap(); }));
    bench("xmlRelativePositionJson", 500, &rich(|d, i| { d.xml_relative_position_json("x".into(), vec![(i % 50) as u32, 0], 3, 0).unwrap(); }));
    bench("xmlInsertNodesJson, 50 blocks", 10, &|| { let nodes = nodes.clone(); Box::new(move |_| { YrsDocument::new().xml_insert_nodes_json("x".into(), vec![], 0, nodes.clone()).unwrap(); }) });
    bench("encodeStateAsUpdate, 50 blocks", 100, &rich(|d, _| { d.encode_state_as_update(); }));

    let event = json!({ "events": [{ "seq": 1, "mutation": { "op": "put", "model": "Issue", "id": rid("a"), "fields": { "title": "a title", "priority": 3, "tags": ["a", "b"] } } }], "headSeq": 1 }).to_string();
    bench("encodeWireJson", 1000, &|| { let j = event.clone(); Box::new(move |_| { encode_wire_json(j.clone()).unwrap(); }) });
    bench("decodeWireJson", 1000, &|| { let b = encode_wire_json(event.clone()).unwrap(); Box::new(move |_| { decode_wire_json(b.clone()).unwrap(); }) });
    let op = json!({ "op": "put", "model": "Issue", "id": rid("a"), "fields": { "title": "a title", "priority": 3, "tags": ["a", "b"] }, "syncGroups": ["g"] }).to_string();
    bench("engineOpFromClient", 1000, &|| { let j = op.clone(); Box::new(move |_| { engine_op_from_client(j.clone()).unwrap(); }) });
    let page = json!({ "partitionId": "p1", "events": [{ "seq": 7, "clientEventId": "a:1", "op": serde_json::from_str::<Json>(&op).unwrap() }], "headSeq": 7, "evictedKeys": [{ "model": "Issue", "id": rid("b") }] }).to_string();
    bench("engineBatchFromServer, 1 event of a partition", 1000, &|| { let j = page.clone(); Box::new(move |_| { engine_batch_from_server(j.clone(), 5).unwrap(); }) });
    bench("clientMutationsFromEngine, 1", 1000, &|| { let j = json!([{ "localSeq": 1, "clientEventId": "a:1", "op": put("a", 1), "partition": "p1" }]).to_string(); Box::new(move |_| { client_mutations_from_engine(j.clone()).unwrap(); }) });
    bench("clientRowsFromEngine, 100 rows", 20, &|| { let j = engine().scan_index("Issue".into(), "teamId".into(), "team7".into()).unwrap(); Box::new(move |_| { client_rows_from_engine(j.clone()).unwrap(); }) });
    bench("evalSyncGroups", 1000, &|| Box::new(|_| { eval_sync_groups("[\"team:{teamId}\"]".into(), "{\"teamId\":\"a\",\"title\":\"b\"}".into()).unwrap(); }));
}
