//! The same calls to both libraries, whose answers must be the same text: `SYNCBASE_FFI_RUST`
//! names the Rust library and `SYNCBASE_FFI_LIB` the other.

use serde_json::{json, Value as Json};
use std::cell::RefCell;
use std::sync::{Arc, OnceLock};
use syncbase_ffi_compare::*;

#[path = "compare/replica.rs"]
mod replica;

fn libs() -> Option<[&'static Lib; 2]> {
    static BOTH: OnceLock<Option<[&'static Lib; 2]>> = OnceLock::new();
    *BOTH.get_or_init(|| {
        let rust = std::env::var("SYNCBASE_FFI_RUST").ok()?;
        Some([Lib::load(&rust), Lib::load(&std::env::var("SYNCBASE_FFI_LIB").unwrap())])
    })
}

thread_local! { static WRONG: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) }; }

/// serde's words for JSON that is sound but of another shape, which only Rust has.
const TYPED: [&str; 8] = ["invalid type", "invalid value", "invalid length", "missing field", "unknown variant", "duplicate field", "must be an array of 0..=255", "expected a"];

const YRS_READING: [&str; 2] = ["an unexpected end of buffer was reached", "failed to decode variable length integer"];

/// LZ4 blocks are packed otherwise, so segments differ in size and checksum.
fn plain(s: &str) -> String {
    let mut s = s.replace("\\\"", "\"");
    for name in ["byteSize", "offset", "len", "crc32", "objectBytes"] {
        let key = format!("\"{name}\":");
        s = s.split(&key).enumerate().map(|(i, t)| if i == 0 { t.to_string() } else { t.trim_start_matches(|c: char| c.is_ascii_digit()).to_string() }).collect::<Vec<_>>().join(&key);
    }
    s
}

fn same(what: &str, rust: String, other: String) {
    let typed = TYPED.iter().any(|t| rust.contains(t));
    if typed && ((rust.starts_with("error InvalidJson") && other.starts_with("error InvalidJson")) || other.contains("JSON of the wrong shape")) { return }
    // yrs says how the bytes of an update ended; Blood only that they are wrong.
    if YRS_READING.iter().any(|t| rust.contains(t)) && other.contains("while reading, an unexpected value was found") { return }
    if plain(&rust) == plain(&other) { return }
    let (a, b): (Vec<char>, Vec<char>) = (rust.chars().collect(), other.chars().collect());
    let from = a.iter().zip(&b).take_while(|(x, y)| x == y).count().saturating_sub(60);
    let cut = |s: &[char]| s[from.min(s.len())..].iter().take(300).collect::<String>();
    WRONG.with_borrow_mut(|w| w.push(format!("{what}
   rust  {}
   other {}", cut(&a), cut(&b))));
}

/// At the end of each test: fail for every difference at once.
fn finish() {
    let wrong = WRONG.take();
    assert!(wrong.is_empty(), "{} differences
{}", wrong.len(), wrong.iter().take(40).cloned().collect::<Vec<_>>().join("
"));
}

fn both(what: &str, f: impl Fn() -> String) {
    let Some([rust, other]) = libs() else { return eprintln!("SYNCBASE_FFI_RUST is not set: nothing is compared") };
    let (a, b) = (with_lib(rust, &f), with_lib(other, &f));
    same(what, a, b);
}

/// The generated Swift and Kotlin refuse a library whose checksums are not those they were made
/// with. Every function that Swift's header has a checksum for must have a check in Kotlin.
#[test]
fn the_checksums_are_those_of_the_packages() {
    let Some(libs) = libs() else { return };
    let kotlin = include_str!("../../../../packages/kotlin/src/main/kotlin/uniffi/syncbase_ffi/syncbase_ffi.kt");
    let checks = include_str!("../../../../packages/swift/Sources/CSyncbaseFFI/syncbase_ffiFFI.h").split(|c: char| !c.is_alphanumeric() && c != '_');
    let mut left: std::collections::BTreeSet<&str> = checks.filter(|w| w.starts_with("uniffi_syncbase_ffi_checksum_")).collect();
    // Whatever else changes, there is a way to open an engine.
    assert!(left.contains("uniffi_syncbase_ffi_checksum_constructor_syncbasenativeengine_open"));
    for line in kotlin.lines() {
        let Some((name, want)) = line.trim().strip_prefix("if (lib.").and_then(|l| l.split_once("() != ")) else { continue };
        let want: u16 = want.split('.').next().unwrap().parse().unwrap();
        for (which, lib) in ["rust", "other"].iter().zip(libs) {
            let f: unsafe extern "C" fn() -> u16 = unsafe { std::mem::transmute(lib.symbol(name.to_string().leak())) };
            assert_eq!(unsafe { f() }, want, "{which}: {name}");
        }
        assert!(left.remove(name), "Kotlin checks {name}, which Swift's header lacks");
    }
    assert!(left.is_empty(), "Kotlin does not check {left:?}");
}

fn result<T: std::fmt::Debug>(r: Result<T, FfiError>) -> String { shown(&r.map_err(Broken::Error)) }

const BAD_JSON: [&str; 40] = [
    "", " ", "{", "[", "[1", "[1,", "[1,]", "{\"a\"", "{\"a\":", "{\"a\":1", "{\"a\":1,", "{\"a\":1,}", "{a:1}", "nul", "nulL", "tru", "truth", "\"abc", "\"a\\x\"",
    "\"\\u12\"", "\"\\ud800\"", "\"\\ud800\\u0041\"", "\"a\nb\"", "01", "-", "1.", "1e", "1e999", "+1", "1 2", "{} x", "[1 2]", "{\"a\" 1}", "\n\n  ?", "[1,\n2,\n x]", "\u{feff}1",
    "{\"a\":[{\"b\":}]}", "'a'", "NaN", "\"\\udc00\"",
];

fn schema() -> String {
    json!({ "models": { "Issue": { "name": "Issue",
        "fields": [
            { "name": "title", "fieldType": "string", "fullText": true }, { "name": "priority", "fieldType": "number", "indexed": true },
            { "name": "teamId", "fieldType": "string", "indexed": true }, { "name": "tags", "fieldType": "json" },
            { "name": "votes", "fieldType": "crdt", "crdtCodec": "pn-counter" }, { "name": "body", "fieldType": "crdt", "crdtCodec": "yrs" }],
        "indexes": [{ "name": "team_priority", "fields": ["teamId", "priority"] }] } } }).to_string()
}

fn put(id: &str, title: &str, priority: i64, team: &str) -> Json {
    json!({ "op": "put", "model": "Issue", "id": rid(id), "sync_groups": [format!("team:{team}")], "fields": {
        "title": { "t": "String", "v": title }, "priority": { "t": "I64", "v": priority }, "teamId": { "t": "String", "v": team },
        "tags": { "t": "Json", "v": "{\"b\":1,\"a\":[2.5,\"é\"]}" } } })
}

fn filled(e: &SyncbaseNativeEngine) {
    let events: Vec<Json> = (0..40).map(|i| json!({ "seq": i + 1, "clientEventId": null, "op": put(&format!("i{i:02}"), &format!("Fix \"login\" flow {i}"), i % 7, ["eng", "ops", "qa"][i as usize % 3]) })).collect();
    e.apply_server_batch(json!({ "events": events[..25], "headSeq": 25 }).to_string()).unwrap();
    e.flush_l0().unwrap();
    e.apply_server_batch(json!({ "events": events[25..], "headSeq": 40 }).to_string()).unwrap();
    e.apply_local("me:1".into(), put("local", "Local \u{1f98a} edit", 3, "eng").to_string()).unwrap();
    e.create_overlay("draft".into(), true).unwrap();
}

fn engine() -> Arc<SyncbaseNativeEngine> {
    let e = SyncbaseNativeEngine::open(schema(), None).unwrap();
    filled(&e);
    e
}

#[test]
fn malformed_json_is_refused_with_the_same_text() {
    for bad in BAD_JSON {
        let s = || bad.to_string();
        both(&format!("eval_sync_groups {bad:?}"), || result(eval_sync_groups(s(), "{}".into())));
        both(&format!("encode_wire_json {bad:?}"), || result(encode_wire_json(s())));
        both(&format!("engine_op_from_client {bad:?}"), || result(engine_op_from_client(s())));
        both(&format!("engine_rows_from_server {bad:?}"), || result(engine_rows_from_server(s())));
        both(&format!("schema_json_from_lockfile {bad:?}"), || result(schema_json_from_lockfile(s())));
        both(&format!("open {bad:?}"), || SyncbaseNativeEngine::open(s(), None).map(|_| ()).map_err(Broken::Error).map_or_else(|e| shown::<()>(&Err(e)), |_| "ok".into()));
        both(&format!("xml_insert {bad:?}"), || shown(&YrsDocument::new().try_xml_insert_nodes_json("f".into(), vec![], 0, s()).map(|_| ())));
        both(&format!("open_with_commands {bad:?}"), || result(SyncbaseNativeEngine::open_with_commands(schema(), None, Some(s()), vec![], None).map(|_| ())));
    }
    let e = libs().map(|l| l.map(|l| with_lib(l, engine)));
    let Some([a, b]) = e else { return };
    for bad in BAD_JSON {
        let s = || bad.to_string();
        let on = |what: &str, f: &dyn Fn(&SyncbaseNativeEngine) -> String| same(&format!("{what} {bad:?}"), f(&a), f(&b));
        on("query", &|e| shown(&e.try_query_json(s(), None)));
        on("filter", &|e| shown(&e.try_query_json(json!({ "model": "Issue" }).to_string(), Some(s()))));
        on("apply_local", &|e| shown(&e.try_apply_local("x".into(), s())));
        on("batch", &|e| shown(&e.try_apply_server_batch(s())));
        on("hydrate", &|e| shown(&e.try_hydrate_rows(s(), None)));
        on("evict", &|e| shown(&e.try_evict_rows(s())));
    }
    finish();
}

#[test]
fn engine_calls_answer_the_same_text() {
    let Some(l) = libs() else { return };
    let [a, b] = l.map(|l| with_lib(l, engine));
    let on = |what: &str, f: &dyn Fn(&SyncbaseNativeEngine) -> String| same(what, f(&a), f(&b));
    let q = |v: Json| v.to_string();
    let value = |v: &str| json!({ "t": "String", "v": v });
    on("scan_model", &|e| shown(&e.try_scan_model("Issue".into())));
    on("scan_model Nope", &|e| shown(&e.try_scan_model("Nope".into())));
    on("get", &|e| shown(&e.try_get("Issue".into(), rid("i03"))));
    on("get none", &|e| shown(&e.try_get("Issue".into(), rid("zz"))));
    on("get Nope", &|e| shown(&e.try_get("Nope".into(), rid("zz"))));
    for (index, key) in [("teamId", "eng"), ("teamId", "none"), ("title", "x"), ("nope", "x"), ("team_priority", "eng\u{1f}3"), ("priority", "3")] {
        on(&format!("scan_index {index} {key}"), &|e| shown(&e.try_scan_index("Issue".into(), index.into(), key.into())));
        for (lo, hi, limit, down) in [(None, None, None, false), (Some(key), None, Some(4), true), (None, Some(key), Some(3), false), (Some(key), Some(key), None, false), (Some("a"), Some("b"), Some(0), false)] {
            on(&format!("range {index} {lo:?} {hi:?} {limit:?} {down}"), &|e| shown(&e.try_scan_index_range("Issue".into(), index.into(), lo.map(String::from), hi.map(String::from), down, !down, limit, down)));
        }
    }
    on("scan_index Nope", &|e| shown(&e.try_scan_index("Nope".into(), "a".into(), "b".into())));
    on("scan_index_range Nope", &|e| shown(&e.try_scan_index_range("Nope".into(), "a".into(), None, None, true, true, None, false)));
    for (field, words, limit) in [("title", "login", None), ("title", "LOGIN flow 1", Some(2)), ("title", "", None), ("title", "x", Some(0)), ("teamId", "eng", None), ("nope", "x", None), ("", "x", None)] {
        on(&format!("search {field} {words} {limit:?}"), &|e| shown(&e.try_search_full_text("Issue".into(), field.into(), words.into(), limit)));
    }
    on("search Nope", &|e| shown(&e.try_search_full_text("Nope".into(), "a".into(), "b".into(), None)));

    let deep = (0..40).fold(json!({ "type": "all" }), |f, _| json!({ "type": "not", "clause": f }));
    let eq = |f: &str| json!({ "type": "eq", "field": f, "value": value("eng") });
    let measure = |n: usize| (0..n).map(|i| json!({ "name": format!("m{i}"), "kind": "countAll" })).collect::<Vec<_>>();
    let mut specs = vec![
        json!({ "model": "Issue" }),
        json!({ "model": "" }),
        json!({ "model": "Nope" }),
        json!({ "model": "Issue", "filter": eq("teamId"), "sort": [{ "field": "priority", "direction": "desc" }, { "field": "title" }], "limit": 3, "includeTotal": true }),
        json!({ "model": "Issue", "filter": { "type": "text", "query": "login 1" }, "sort": [{ "field": "_score", "direction": "desc" }], "limit": 4 }),
        json!({ "model": "Issue", "filter": eq("") }),
        json!({ "model": "Issue", "filter": eq("a\u{0}b") }),
        json!({ "model": "Issue", "filter": deep }),
        json!({ "model": "Issue", "filter": { "type": "or", "clauses": vec![json!({ "type": "all" }); 1100] } }),
        json!({ "model": "Issue", "filter": { "type": "in", "field": "teamId", "values": vec![value("x"); 1025] } }),
        json!({ "model": "Issue", "filter": { "type": "range", "field": "priority" } }),
        json!({ "model": "Issue", "filter": { "type": "range", "field": "priority", "gt": value("a"), "gte": value("a") } }),
        json!({ "model": "Issue", "filter": { "type": "range", "field": "priority", "lt": value("a"), "lte": value("a") } }),
        json!({ "model": "Issue", "filter": { "type": "range", "field": "priority", "lt": { "t": "Null" } } }),
        json!({ "model": "Issue", "filter": { "type": "wat" } }),
        json!({ "model": "Issue", "limit": 0 }),
        json!({ "model": "Issue", "limit": 100001 }),
        json!({ "model": "Issue", "sort": vec![json!({ "field": "title" }); 16] }),
        json!({ "model": "Issue", "distinctBy": "teamId", "sort": [{ "field": "priority" }] }),
        json!({ "model": "Issue", "distinctBy": "" }),
        json!({ "model": "Issue", "distinctBy": "nope" }),
        json!({ "model": "Issue", "distinctBy": "votes" }),
        json!({ "model": "Issue", "after": { "version": 1, "model": "Issue", "bindingHash": "x", "sortValues": [], "lastId": "a" } }),
        json!({ "model": "Issue", "aggregate": { "measures": [] } }),
        json!({ "model": "Issue", "aggregate": { "measures": measure(17) } }),
        json!({ "model": "Issue", "aggregate": { "measures": [{ "name": "s", "kind": "sum" }] } }),
        json!({ "model": "Issue", "aggregate": { "measures": [{ "name": "s", "kind": "min", "field": "priority", "elements": true }] } }),
        json!({ "model": "Issue", "aggregate": { "measures": measure(1), "limit": 0 } }),
        json!({ "model": "Issue", "aggregate": { "measures": measure(1), "orderBy": vec![json!({ "field": "a" }); 17] } }),
        json!({ "model": "Issue", "aggregate": { "measures": measure(1), "groups": vec![json!({ "name": "g", "field": "teamId", "form": "value" }); 9] } }),
        json!({ "model": "Issue", "sort": [{ "field": "a" }], "aggregate": { "measures": measure(1) } }),
        json!({ "model": "Issue", "aggregate": { "groups": [{ "name": "team", "field": "teamId", "form": "value" }], "orderBy": [{ "field": "team" }],
            "measures": [{ "name": "n", "kind": "countAll" }, { "name": "avg", "kind": "avg", "field": "priority" }, { "name": "max", "kind": "max", "field": "title" }] } }),
    ];
    specs.push(json!([]));
    let nobody = json!({ "syncGroups": ["team:eng"], "subscriptions": [] }).to_string();
    for spec in &specs {
        for filter in [None, Some(String::new()), Some(nobody.clone())] {
            let (s, f) = (|| q(spec.clone()), || filter.clone());
            let short: String = spec.to_string().chars().take(200).collect();
            on(&format!("query {short}"), &|e| shown(&e.try_query_json(s(), f())));
            on(&format!("count {short}"), &|e| shown(&e.try_count_query_json(s(), f())));
            on(&format!("aggregate {short}"), &|e| shown(&e.try_aggregate_json(s(), f())));
            on(&format!("explain {short}"), &|e| shown(&e.try_explain_json(s(), f(), false)));
            on(&format!("overlay query {short}"), &|e| shown(&e.try_query_in_overlay_json("draft".into(), s(), f())));
            on(&format!("overlay count {short}"), &|e| shown(&e.try_count_query_in_overlay_json("draft".into(), s(), f())));
            on(&format!("overlay aggregate {short}"), &|e| shown(&e.try_aggregate_in_overlay_json("draft".into(), s(), f())));
            on(&format!("overlay explain {short}"), &|e| shown(&e.try_explain_in_overlay_json("draft".into(), s(), f(), true)));
        }
    }
    on("query nope", &|e| shown(&e.try_query_in_overlay_json("nope".into(), "{".into(), None)));
    on("filter shape", &|e| shown(&e.try_query_json(q(json!({ "model": "Issue" })), Some("[]".into()))));

    let nested = (0..40).fold(put("n", "n", 1, "eng"), |op, _| json!({ "op": "batch", "model": "Issue", "id": rid("n"), "ops": [op] }));
    for op in [
        put("w1", "one", 1, "eng"),
        json!({ "op": "patch", "model": "Issue", "id": rid("i01"), "fields": { "priority": { "t": "F64", "v": 2.5 } }, "sync_groups": null }),
        json!({ "op": "delete", "model": "Issue", "id": rid("i02") }),
        json!({ "op": "batch", "model": "Issue", "id": rid("i03"), "ops": [put("i03", "b", 9, "qa"), { "op": "delete", "model": "Issue", "id": rid("i04") }], "sync_groups": ["z", "a"] }),
        json!({ "op": "crdtUpdate", "model": "Issue", "id": rid("i05"), "field": "votes", "update": [1, 2, 3] }),
        json!({ "op": "crdtCheckpoint", "model": "Issue", "id": rid("i05"), "field": "votes", "checkpoint": [1], "covered_seq": 3 }),
        json!({ "op": "command", "name": "nope", "model": "Issue", "id": rid("i05"), "payload": { "t": "Null" } }),
        json!({ "op": "batch", "model": "Issue", "id": rid("i03"), "ops": [{ "op": "command", "name": "deep", "model": "Issue", "id": rid("i05"), "payload": { "t": "Null" } }] }),
        nested,
        json!({ "op": "put", "model": "Issue", "id": rid("i03"), "fields": {}, "sync_groups": null }),
        json!({ "op": "wat" }),
        json!({}),
    ] {
        let short: String = op.to_string().chars().take(200).collect();
        on(&format!("apply_local {short}"), &|e| shown(&e.try_apply_local("me:9".into(), op.to_string())));
        on(&format!("to draft {short}"), &|e| shown(&e.try_apply_local_to_overlay("draft".into(), "me:10".into(), op.to_string())));
        on(&format!("as event {short}"), &|e| shown(&e.try_apply_server_batch(json!({ "events": [{ "seq": e.head_seq() + 1, "clientEventId": null, "op": op }], "headSeq": e.head_seq() + 1 }).to_string())));
        on(&format!("after {short}"), &|e| format!("{} {} {}", e.head_seq(), e.pending_mutations_json().unwrap(), e.scan_model("Issue".into()).unwrap()));
    }
    on("overlay ''", &|e| shown(&e.try_create_overlay("".into(), false)));
    on("overlay taken", &|e| shown(&e.try_create_overlay("draft".into(), false)));
    on("overlay b", &|e| shown(&e.try_create_overlay("b \u{e9}".into(), false)));
    on("to nope", &|e| shown(&e.try_apply_local_to_overlay("nope".into(), "x".into(), put("a", "a", 1, "a").to_string())));
    on("list", &|e| shown(&e.try_list_overlays()));
    on("promote nope", &|e| shown(&e.try_promote_overlay("nope".into())));
    on("promote", &|e| shown(&e.try_promote_overlay("draft".into())));
    on("discard", &|e| shown(&e.try_discard_overlay("draft".into())));
    on("evict", &|e| shown(&e.try_evict_rows(json!([{ "model": "Issue", "id": rid("i10") }, { "model": "Issue", "id": rid("none") }]).to_string())));
    on("evict shape", &|e| shown(&e.try_evict_rows("[1]".into())));
    on("purge", &|e| shown(&e.try_purge_unauthorized_rows(vec!["team:eng".into(), "team:qa".into()])));
    on("version", &|e| shown(&e.try_set_schema_version(7)));
    on("flush", &|e| shown(&e.try_flush_l0()));
    on("compact", &|e| shown(&e.try_compact_all(5)));
    on("flush none", &|e| shown(&e.try_flush_l0()));
    let rows = a.scan_model("Issue".into()).unwrap();
    on("hydrate", &|e| shown(&e.try_hydrate_rows(rows.clone(), Some(90))));
    on("hydrate shape", &|e| shown(&e.try_hydrate_rows("[[1,2]]".into(), None)));
    on("state", &|e| format!("{} {} {}", e.head_seq(), e.schema_version(), e.scan_model("Issue".into()).unwrap()));
    finish();
}

#[test]
fn documents_answer_the_same_text() {
    // The client ids differ, so what is compared is what the documents show.
    let seen = |d: &YrsDocument| format!("{} {} {:?}", d.get_xml_fragment_json("f".into()).unwrap(), d.get_xml_fragment_plain_text("f".into()), d.get_text("t".into()));
    let nodes = json!([
        { "kind": "element", "tag": "p", "attrs": { "level": 2, "on": true, "s": "x", "n": null, "o": { "b": 1, "a": 2 } }, "children": [{ "kind": "text", "deltas": [{ "insert": "Hello " }, { "insert": "w\u{1f98a}rld", "attrs": { "bold": {}, "link": { "href": "x" } } }] }] },
        { "kind": "text", "deltas": [{ "insert": "loose" }] }]).to_string();
    let bad_nodes = ["{}", "[1]", "[{\"kind\":\"x\"}]", "[{\"kind\":\"element\"}]", "[{\"kind\":\"text\",\"deltas\":[{}]}]", "{\"kind\":\"element\",\"tag\":\"p\"}", "null", "3"];
    let script = || {
        let d = YrsDocument::new();
        let f = || "f".to_string();
        let mut log = vec![shown(&d.try_xml_insert_nodes_json(f(), vec![], 0, nodes.clone()).map(|_| ())), seen(&d)];
        let paths: [Vec<u32>; 7] = [vec![], vec![0], vec![0, 0], vec![1], vec![9], vec![0, 9], vec![1, 0]];
        for p in &paths {
            log.push(format!("{p:?}"));
            log.push(shown(&d.try_xml_text_insert(f(), p.clone(), 3, "+\u{e9}".into(), Some("{\"i\":true}".into())).map(|_| ())));
            log.push(shown(&d.try_xml_text_insert(f(), p.clone(), 4, "end".into(), None).map(|_| ())));
            log.push(shown(&d.try_xml_text_insert(f(), p.clone(), 0, "x".into(), Some("[]".into())).map(|_| ())));
            log.push(shown(&d.try_xml_text_insert(f(), p.clone(), 0, "x".into(), Some("{".into())).map(|_| ())));
            log.push(shown(&d.try_xml_text_format(f(), p.clone(), 1, 4, "{\"bold\":{},\"i\":null}".into()).map(|_| ())));
            log.push(shown(&d.try_xml_text_format(f(), p.clone(), 1, 4, "7".into()).map(|_| ())));
            log.push(shown(&d.try_xml_text_delete(f(), p.clone(), 1, 2).map(|_| ())));
            log.push(shown(&d.try_xml_text_delete(f(), p.clone(), 500, 2).map(|_| ())));
            log.push(shown(&d.try_xml_set_element_attr(f(), p.clone(), "k".into(), "{\"z\":1,\"a\":[1.5]}".into()).map(|_| ())));
            log.push(shown(&d.try_xml_set_element_attr(f(), p.clone(), "k".into(), "{".into()).map(|_| ())));
            log.push(shown(&d.try_xml_insert_nodes_json(f(), p.clone(), 77, "[{\"kind\":\"element\",\"tag\":\"q\"}]".into()).map(|_| ())));
            log.push(shown(&d.try_xml_delete_children(f(), p.clone(), 5, 9).map(|_| ())));
            log.push(shown(&d.try_xml_relative_position_json(f(), p.clone(), 1, -1).map(|r| r.is_some())));
            log.push(shown(&d.try_xml_relative_position_json(f(), p.clone(), 5000, 0).map(|r| r.is_some())));
            log.push(seen(&d));
        }
        for b in bad_nodes {
            log.push(shown(&d.try_xml_insert_nodes_json(f(), vec![], 0, b.into()).map(|_| ())));
            log.push(shown(&d.try_xml_replace_fragment_json(f(), b.into()).map(|_| ())));
            log.push(shown(&d.try_xml_resolve_relative_position_json(f(), b.into())));
        }
        log.push(shown(&d.try_xml_replace_fragment_json(f(), nodes.clone()).map(|_| ())));
        d.set_text("t".into(), "a\u{1f98a}b\0c".into());
        d.insert_text("t".into(), 900, "\r\n".into());
        d.delete_text("t".into(), 1, 2);
        log.push(seen(&d));
        log.join("\n")
    };
    if let Some(l) = libs() {
        let [a, b] = l.map(|l| with_lib(l, script));
        for (i, (x, y)) in a.lines().zip(b.lines()).enumerate() { same(&format!("document, line {i}"), x.into(), y.into()) }
    }
    for data in [vec![], vec![0], vec![0, 0], vec![1], vec![255; 3], vec![255; 12], vec![1, 1, 1, 0, 4], vec![0, 5], vec![2, 0],
        vec![0, 1, 128, 128, 128, 128, 16, 1, 0, 1], vec![1, 1, 128, 128, 128, 128, 16, 0, 4, 1, 1, 97, 1, 33, 0]] {
        both(&format!("apply {data:?}"), || shown(&YrsDocument::new().try_apply_update(data.clone())));
        both(&format!("from {data:?}"), || result(YrsDocument::from_update(data.clone()).map(|_| ())));
        both(&format!("diff {data:?}"), || shown(&YrsDocument::new().try_encode_diff(data.clone())));
        both(&format!("merge {data:?}"), || result(merge_yrs_updates(vec![data.clone()])));
        both(&format!("merge twice {data:?}"), || result(merge_yrs_updates(vec![data.clone(), data.clone()])));
    }
    both("merge none", || result(merge_yrs_updates(vec![])));
    finish();
}

#[test]
fn state_vectors_may_have_more_behind_them() {
    for data in [[0, 0].as_slice(), &[0, 5], &[1, 1, 1, 0, 4]] { both(&format!("diff {data:?}"), || shown(&YrsDocument::new().try_encode_diff(data.to_vec()))) }
    finish();
}

/// What peers lack of a document of few and of many clients, for good vectors and damaged ones.
#[test]
fn diffs_of_documents_are_the_same() {
    let Some(l) = libs() else { return };
    let whole = with_lib(l[0], YrsDocument::new);
    for clients in 1..40 {
        // The same bytes for both, as each new document takes a client id of its own.
        let (known, vector) = with_lib(l[0], || {
            let vector = whole.encode_state_vector();
            let more = YrsDocument::new();
            more.insert_text("t".into(), 0, format!("client {clients}"));
            if clients % 3 == 0 { more.delete_text("t".into(), 1, 2); }
            whole.apply_update(more.encode_state_as_update()).unwrap();
            (whole.encode_state_as_update(), vector)
        });
        let e = l.map(|l| with_lib(l, || YrsDocument::from_update(known.clone()).unwrap()));
        let ask = |v: Vec<u8>| same(&format!("{clients} clients: {v:?}"), shown(&e[0].try_encode_diff(v.clone())), shown(&e[1].try_encode_diff(v.clone())));
        let all = with_lib(l[0], || whole.encode_state_vector());
        for v in [vec![], vec![0], vec![0, 7], vec![1, 5, 3], vec![1, 128, 128, 128, 128, 16, 1], vec![200], vector, all.clone(), [&all[..], b"more"].concat()] { ask(v) }
        for n in (0..all.len()).step_by(1 + all.len() / 12) {
            ask(all[..n].to_vec());
            let mut other = all.clone();
            other[n] ^= 1;
            ask(other);
        }
    }
    finish();
}

fn after_bold(index: u32) -> String {
    let d = YrsDocument::new();
    d.xml_insert_nodes_json("f".into(), vec![], 0, "[{\"kind\":\"text\",\"deltas\":[{\"insert\":\"bold\",\"attrs\":{\"b\":{}}}]}]".into()).unwrap();
    d.xml_text_insert("f".into(), vec![0], index, "end".into(), None).unwrap();
    d.get_xml_fragment_json("f".into()).unwrap()
}

#[test]
fn text_at_the_end_of_bold_text_is_bold() {
    both("insert at 4", || after_bold(4));
    finish();
}

#[test]
fn text_past_the_end_of_bold_text_is_bold() {
    both("insert at 99", || after_bold(99));
    finish();
}

/// Where the short way to a frame ends: long lists and objects, numbers of more digits, `$bytes`.
#[test]
fn frames_of_long_lists_and_numbers_are_the_same() {
    let list = |n: usize| format!("[{}]", vec!["7"; n].join(","));
    let object = |n: usize| format!("{{{}}}", (0..n).map(|i| format!("\"k{i}\":{i}")).collect::<Vec<_>>().join(","));
    let numbers = "[0,-0,7,-7,999999999,1000000000,2147483647,2147483648,4294967296,0.5,1e3,10E-1]";
    let texts = [list(127), list(128), list(300), object(127), object(128), numbers.into(), format!("[{},{}]", list(3), object(200)),
        "{\"a\":[{\"$bytes\":[1,2]},{\"$bytes\":[]}],\"$bytes\":3}".into(), "{\"\\u0024bytes\":[9]}".into(), " [ 1 , {} , [] ] ".into(),
        "[01]".into(), "[1,]".into(), "[1] 2".into(), "[\"\\ud800\"]".into(), "[1".into()];
    for j in texts { both(&format!("encode {j}"), || result(encode_wire_json(j.clone()))); }
    finish();
}

/// Where the short way to the groups of a row ends: escapes, long numbers, lists, equal names.
#[test]
fn groups_of_odd_rows_are_the_same() {
    let values = ["1", "0", "-0", "-7", "999999999", "1000000000", "12345678901234567890", "1.50", "1e3", "1e999", "01", "true", "false", "null", "tru",
        "\"\"", "\"x y\"", "\"é{b}\"", "\"a\\n\\\"\"", "\"\\ud800\"", "\"\u{7f}\"", "\"\n\"", "[]", "[1,null,\"q\"]", "[1e999]", "{\"b\":2}"];
    let templates = ["[\"a:{a}\"]", "[ \"{a}{b}\" , \"{b\",\"{}\",\"{{a}}\",\"{a b}\",\"\"]", "[\"\\u007ba}\",\"{a}\\n\"]", "[\"é{aé}{A_1}\"]", "[]", "[\"{a}\",]", "[\"{a}\"] 1", "[\"{a}\",1]", "[\"{b}\""];
    for v in values { for t in templates {
        for row in [format!("{{\"a\":{v}}}"), format!(" {{ \"a\" : 5 , \"b\" : {v} , \"a\" : \"last\" }} "), format!("{{\"\\u0061\":{v},\"A_1\":2}}"), format!("{{\"a\":{v}}}}}"), format!("{{\"a\":{v},}}"), format!("{{\"a\":{v}")] {
            both(&format!("groups {t} of {row}"), || result(eval_sync_groups(t.into(), row.clone())));
        }
    } }
    for n in [126, 127, 128] {
        let row = format!("{{\"b\":1,\"a\":{}{}}}", "[".repeat(n), "]".repeat(n));
        both(&format!("groups {n} deep"), || result(eval_sync_groups("[\"{b}\"]".into(), row.clone())));
    }
    finish();
}

#[test]
fn functions_answer_the_same_text() {
    for j in ["1", "1.0", "-0.0", "1e300", "123456789012345678901", "18446744073709551615", "-9223372036854775808", "[]", "{}", "{\"b\":1,\"a\":{\"$bytes\":[1,2]}}", "{\"$bytes\":[256]}", "{\"$bytes\":1}", "{\"$bytes\":[1],\"x\":1}", "{\"$bytes\":[-1]}", "{\"a\":1,\"a\":2}", "\"\\u0000\\ud83e\\udd8a\"", "null"] {
        both(&format!("encode {j}"), || result(encode_wire_json(j.into())));
        both(&format!("round {j}"), || result(encode_wire_json(j.into()).and_then(decode_wire_json)));
        both(&format!("op {j}"), || result(engine_op_from_client(j.into())));
        both(&format!("rows {j}"), || result(engine_rows_from_server(j.into())));
        both(&format!("batch {j}"), || result(engine_batch_from_server(j.into(), 3)));
        both(&format!("spec {j}"), || result(engine_query_spec_from_client(j.into())));
        both(&format!("mutations {j}"), || result(client_mutations_from_engine(j.into())));
        both(&format!("client rows {j}"), || result(client_rows_from_engine(j.into())));
        both(&format!("result {j}"), || result(client_query_result_from_engine(j.into(), "M".into())));
        both(&format!("lock {j}"), || result(schema_json_from_lockfile(j.into())));
        both(&format!("groups of {j}"), || result(eval_sync_groups(j.into(), "{\"a\":1.5,\"a\":[1,null,{}]}".into())));
        both(&format!("groups of [{j},..]"), || result(eval_sync_groups(format!("[\"é{{a}}\\n{{}}\",{j}]"), "{\"a\":1.5,\"a\":[1,null,{}]}".into())));
        both(&format!("groups {j}"), || result(eval_sync_groups("[\"a:{b}\",\"{x}\",\"{\"]".into(), j.into())));
        for op in ["increment", "set", "setAdd", "setRemove", "append", "serverOnly", "wat"] {
            both(&format!("command {op} {j}"), || result(eval_declarative_command(json!({ "kind": op, "field": "a", "byPayloadField": "b", "fromPayloadField": "b", "payloadField": "b" }).to_string(), Some(j.into()), "{\"b\":2}".into())));
        }
    }
    let frame = with_lib(libs().map_or_else(lib, |l| l[0]), || encode_wire_json("{\"a\":[1,2.5,\"xyz\",null,true]}".into()).unwrap());
    for n in 0..frame.len() { both(&format!("decode {n}"), || result(decode_wire_json(frame[..n].to_vec()))); }
    for i in 0..frame.len() { for x in [0, 9, 10, 255] {
        let mut f = frame.clone();
        f[i] = x;
        both(&format!("decode {i}={x}"), || result(decode_wire_json(f.clone())));
    } }
    for codec in ["pn_counter", "pn-counter", "lww_set", "fractional-order", "yrs", ""] {
        for u in ["{}", "{\"p\":{\"a\":1},\"n\":{}}", "{\"p\":{\"a\":\"x\"},\"n\":{}}", "{\"adds\":{\"a\":1},\"removes\":{}}", "{\"positions\":{\"a\":{\"key\":\"a0\",\"ts\":1}}}", "{\"positions\":{\"a\":{}}}", "[1]"] {
            both(&format!("merge {codec} {u}"), || result(encode_wire_json(u.into()).and_then(|b| merge_builtin_crdt(codec.into(), vec![b, vec![]]))));
        }
        both(&format!("merge {codec} junk"), || result(merge_builtin_crdt(codec.into(), vec![vec![1, 2, 3]])));
    }
    both("lock with rooms", || result(schema_json_from_lockfile(r#"{"lockfileVersion":1,"ir":{"models":[{"name":"M","scope":{"kind":"s","parent":"P","foreignKey":"f"}},{"name":"P","scope":null}]}}"#.into())));
    for lock in ["canvas", "spreadsheet", "docs"] {
        let text = std::fs::read_to_string(format!("{}/../../../examples/{lock}/syncbase.lock.json", env!("CARGO_MANIFEST_DIR"))).unwrap_or_default();
        both(lock, || result(schema_json_from_lockfile(text.clone())));
    }
    finish();
}

struct Script;
impl NativeCommandHandler for Script {
    fn apply(&self, _: String, _: String, _: String, current: Option<String>, payload: String) -> String {
        let p: Json = serde_json::from_str(&payload).unwrap();
        match p["do"].as_str() {
            Some("say") => p["text"].as_str().unwrap().into(),
            Some("show") => json!({ "ops": [{ "op": "patch", "model": "Issue", "id": rid("seen"), "fields": { "title": current.unwrap_or("none".into()) + &payload } }] }).to_string(),
            _ => panic!("the app's \"handler\" broke\n"),
        }
    }
}

fn command(p: Json) -> String { with_lib(libs().unwrap()[0], || engine_op_from_client(json!({ "op": "command", "name": "run", "model": "Issue", "id": rid("i01"), "payload": p }).to_string()).unwrap()) }

#[test]
fn handlers_fail_with_the_same_text() {
    let Some(l) = libs() else { return };
    let lock = json!([
        { "name": "run", "op": { "kind": "serverOnly" } }, { "name": "later", "op": { "kind": "serverOnly" } },
        { "name": "up", "op": { "kind": "increment", "field": "priority", "byPayloadField": "by" } }]).to_string();
    let [a, b] = l.map(|l| with_lib(l, || {
        let e = SyncbaseNativeEngine::open_with_commands(schema(), None, Some(lock.clone()), vec!["run".into()], Some(Arc::new(Script))).unwrap();
        filled(&e);
        e
    }));
    let on = |what: &str, f: &dyn Fn(&SyncbaseNativeEngine) -> String| same(what, f(&a), f(&b));
    let say = |s: &str| command(json!({ "do": "say", "text": s }));
    for s in ["", "{", "3", "{}", "{\"error\":\"no\"}", "{\"error\":{\"b\":1,\"a\":2}}", "{\"error\":null}", "{\"ops\":3}", "{\"ops\":[]}", "{\"ops\":[3]}", "{\"ops\":[{\"op\":\"wat\"}]}",
        "{\"ops\":[{\"op\":\"put\",\"model\":\"Issue\",\"id\":\"n\",\"fields\":{\"title\":\"x\"}}]}", "{\"ops\":[{\"op\":\"command\",\"name\":\"up\",\"model\":\"Issue\",\"id\":\"n\",\"payload\":1}]}",
        "{\"ops\":[{\"op\":\"batch\",\"model\":\"Issue\",\"id\":\"n\",\"ops\":[{\"op\":\"command\",\"name\":\"nope\",\"model\":\"Issue\",\"id\":\"n\",\"payload\":1}]}]}",
        // Ops that no new write may be, though commands made them.
        "{\"ops\":[{\"op\":\"delete\",\"model\":\"Issue\",\"id\":\"n\"},{\"op\":\"patch\",\"model\":\"Issue\",\"id\":\"short\",\"fields\":{}}]}",
        "{\"ops\":[{\"op\":\"delete\",\"model\":\"Issue\",\"id\":\"n\"},{\"op\":\"patch\",\"model\":\"Issue\",\"id\":\"n\",\"fields\":{\"votes\":1}}]}",
        "{\"ops\":[{\"op\":\"crdtUpdate\",\"model\":\"Issue\",\"id\":\"n\",\"field\":\"title\",\"update\":[1]}]}",
        "{\"ops\":[{\"op\":\"crdtUpdate\",\"model\":\"Issue\",\"id\":\"n\",\"field\":\"body\",\"update\":[1,2,3]}]}",
        "{\"ops\":[{\"op\":\"crdtUpdate\",\"model\":\"Issue\",\"id\":\"n\",\"field\":\"votes\",\"update\":[1,2,3]}]}",
        "{\"ops\":[{\"op\":\"crdtUpdate\",\"model\":\"Issue\",\"id\":\"n\",\"field\":\"body\",\"update\":[1,1,128,128,128,128,16,0,4,1,1,97,1,33,0]}]}"] {
        let s = &s.replace("\"id\":\"n\"", &format!("\"id\":\"{}\"", rid("n")));
        on(&format!("say {s}"), &|e| shown(&e.try_apply_local("me:2".into(), say(s))));
        on(&format!("say to a draft {s}"), &|e| shown(&e.try_apply_local_to_overlay("draft".into(), "me:2".into(), say(s))));
    }
    on("show", &|e| shown(&e.try_apply_local("me:3".into(), command(json!({ "do": "show", "z": [1, { "b": 2, "a": 1.5 }] })))));
    on("payload", &|e| shown(&e.try_apply_local("me:3".into(), command(json!({ "do": "show" })).replace(&rid("i01"), &rid("gone")))));
    let up = |by: Json| with_lib(l[0], || engine_op_from_client(json!({ "op": "command", "name": "up", "model": "Issue", "id": rid("i01"), "payload": { "by": by } }).to_string()).unwrap());
    on("up", &|e| shown(&e.try_apply_local("me:4".into(), up(json!(3)))));
    on("up by text", &|e| shown(&e.try_apply_local("me:4".into(), up(json!("x")))));
    on("later", &|e| shown(&e.try_apply_local("me:5".into(), up(json!(3)).replace("\"up\"", "\"later\""))));
    on("batch", &|e| shown(&e.try_apply_server_batch(json!({ "events": [{ "seq": 41, "clientEventId": null, "op": serde_json::from_str::<Json>(&say("{}")).unwrap() }], "headSeq": 41 }).to_string())));
    on("before", &|e| e.scan_model("Issue".into()).unwrap());
    on("throw", &|e| shown(&e.try_apply_local("me:6".into(), command(json!({ "do": "throw" })))));
    on("after a throw", &|e| shown(&e.try_apply_local("me:7".into(), put("p", "p", 1, "eng").to_string())));
    on("get after a throw", &|e| shown(&e.try_get("Issue".into(), rid("i01"))));
    on("numbers after a throw", &|e| format!("{} {}", e.head_seq(), e.schema_version()));
    finish();
}

#[test]
fn file_stores_fail_with_the_same_text() {
    if libs().is_none() { return }
    let run = |f: &dyn Fn(&std::path::Path) -> String| both("files", || {
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path().to_str().unwrap().to_string();
        let out = f(dir.path()).replace(&at, "DIR");
        // Blood's log locks its directory first and so names that.
        out.replace("DIR/wal/wal.jsonl", "DIR/wal")
    });
    let open = |p: &std::path::Path| SyncbaseNativeEngine::open(schema(), Some(p.to_str().unwrap().into()));
    run(&|d| { std::fs::write(d.join("x"), "").unwrap(); result(open(&d.join("x")).map(|_| ())) });
    run(&|d| { std::fs::write(d.join("x"), "").unwrap(); result(open(&d.join("x/y")).map(|_| ())) });
    run(&|d| { let e = open(&d.join("a/b")).unwrap(); filled(&e); std::fs::remove_dir_all(d.join("a")).unwrap(); shown(&e.try_flush_l0()) });
    run(&|d| { let e = open(d).unwrap(); filled(&e); std::fs::remove_dir_all(d.join("objects")).unwrap(); shown(&e.try_compact_all(0)) });
    run(&|d| {
        let e = open(d).unwrap();
        filled(&e);
        drop(e);
        for f in std::fs::read_dir(d.join("objects")).unwrap() { let p = f.unwrap().path(); if p.file_name().unwrap().to_str().unwrap().starts_with("seg") { std::fs::remove_file(p).unwrap() } }
        result(open(d).map(|_| ()))
    });
    run(&|d| { let e = open(d).unwrap(); filled(&e); std::fs::remove_dir_all(d.join("wal")).unwrap(); shown(&e.try_apply_server_batch(json!({ "events": [{ "seq": 41, "clientEventId": null, "op": put("z", "z", 1, "eng") }], "headSeq": 41 }).to_string())) });
    run(&|d| { let e = open(d).unwrap(); filled(&e); std::fs::remove_dir_all(d.join("wal")).unwrap(); std::fs::write(d.join("wal"), "").unwrap(); shown(&e.try_set_schema_version(4)) });
    // A write that fails knows only the descriptor, but the error names the file.
    #[cfg(target_os = "linux")]
    run(&|d| {
        let e = open(d).unwrap();
        filled(&e);
        let log = d.join("wal/wal.jsonl");
        std::fs::remove_file(&log).unwrap();
        // It takes nothing but a number, and unlike `/dev/full` it can be read afterwards.
        std::os::unix::fs::symlink("/proc/self/oom_score_adj", &log).unwrap();
        let said = shown(&e.try_apply_server_batch(json!({ "events": [{ "seq": 41, "clientEventId": null, "op": put("z", "z", 1, "eng") }], "headSeq": 41 }).to_string()));
        assert!(said.contains("wal.jsonl: "), "{said}");
        said
    });
    // The log takes the event, the save of the manifest fails, and so do later writes until a reopen.
    run(&|d| {
        let e = open(d).unwrap();
        filled(&e);
        std::fs::remove_file(d.join("wal/manifest.json")).unwrap();
        std::fs::create_dir_all(d.join("wal/manifest.json/x")).unwrap();
        let write = || shown(&e.try_apply_server_batch(json!({ "events": [{ "seq": 41, "clientEventId": null, "op": put("z", "z", 1, "eng") }], "headSeq": 41 }).to_string()));
        assert!(write().starts_with("error"));
        write()
    });
    finish();
}

/// On a stack of 512 KB, as Apple's threads other than the first have. Development builds of
/// either library need more: `SYNCBASE_FFI_STACK_KB=8192`.
#[test]
fn deep_nesting_is_refused_with_the_same_text() {
    let Some(l) = libs() else { return };
    let small = move || {
        let [a, b] = l.map(|l| with_lib(l, engine));
        for n in [100, 126, 127, 128, 129, 200, 1000, 200_000] {
            for (open, core, close) in [("[", "1", "]"), ("{\"a\":", "1", "}"), ("[{\"a\":", "[]", "}]")] {
                let s = || open.repeat(n) + core + &close.repeat(n);
                let name = |what: &str| format!("{what} {n} {open}");
                both(&name("encode"), || result(encode_wire_json(s()).map(|_| ())));
                both(&name("round"), || result(encode_wire_json(s()).and_then(decode_wire_json).map(|s| s.len())));
                both(&name("groups"), || result(eval_sync_groups("[\"a\"]".into(), s())));
                both(&name("op"), || result(engine_op_from_client(format!("{{\"op\":\"put\",\"model\":\"Issue\",\"id\":\"a\",\"fields\":{{\"tags\":{}}}}}", s())).map(|s| s.len())));
                both(&name("lock"), || result(schema_json_from_lockfile(s())));
                both(&name("xml"), || shown(&YrsDocument::new().try_xml_insert_nodes_json("f".into(), vec![], 0, s()).map(|_| ())));
                for (what, f) in [("query", &(|e: &SyncbaseNativeEngine| shown(&e.try_query_json(s(), None))) as &dyn Fn(&SyncbaseNativeEngine) -> String), ("apply", &|e| shown(&e.try_apply_local("a".into(), s()))), ("batch", &|e| shown(&e.try_apply_server_batch(s())))] {
                    same(&name(what), f(&a), f(&b));
                }
            }
            let filter = |kind: &str| (0..n.min(1000)).fold("{\"type\":\"all\"}".to_string(), |f, _| if kind == "not" { format!("{{\"type\":\"not\",\"clause\":{f}}}") } else { format!("{{\"type\":\"and\",\"clauses\":[{f}]}}") });
            let op = (0..n.min(1000)).fold(put("n", "n", 1, "eng").to_string(), |op, _| format!("{{\"op\":\"batch\",\"model\":\"Issue\",\"id\":\"{}\",\"ops\":[{op}]}}", rid("n")));
            let nodes = "[{\"kind\":\"element\",\"tag\":\"p\",\"children\":".repeat(n) + "[]" + &"}]".repeat(n);
            for kind in ["not", "and"] {
                let spec = format!("{{\"model\":\"Issue\",\"filter\":{}}}", filter(kind));
                same(&format!("filter {kind} {n}"), shown(&a.try_count_query_json(spec.clone(), None)), shown(&b.try_count_query_json(spec.clone(), None)));
                both(&format!("client filter {kind} {n}"), || result(engine_query_spec_from_client(spec.clone()).map(|s| s.len())));
            }
            same(&format!("batches {n}"), shown(&a.try_apply_local("b".into(), op.clone())), shown(&b.try_apply_local("b".into(), op.clone())));
            both(&format!("nodes {n}"), || {
                let d = YrsDocument::new();
                format!("{} {}", shown(&d.try_xml_insert_nodes_json("f".into(), vec![], 0, nodes.clone()).map(|_| ())), d.get_xml_fragment_json("f".into()).unwrap())
            });
        }
        for n in [60, 63, 64, 65, 127, 128, 129, 1000, 100_000] {
            both(&format!("frame {n}"), || result(decode_wire_json([&b"SBW\x01"[..], &[8, 1].repeat(n), &[4, 1, 0, 0, 0]].concat()).map(|s| s.len())));
        }
        both("tall document", || {
            let d = YrsDocument::new();
            for n in 0..400 { d.xml_insert_nodes_json("f".into(), vec![0; n], 0, "[{\"kind\":\"element\",\"tag\":\"p\"}]".into()).unwrap(); }
            let again = YrsDocument::from_update(d.encode_state_as_update()).unwrap();
            assert_eq!(d.get_xml_fragment_json("f".into()).unwrap(), again.get_xml_fragment_json("f".into()).unwrap());
            again.xml_delete_children("f".into(), vec![], 0, 1).unwrap();
            format!("{} {}", d.get_xml_fragment_json("f".into()).unwrap(), again.get_xml_fragment_json("f".into()).unwrap())
        });
        finish();
    };
    std::thread::Builder::new().stack_size(std::env::var("SYNCBASE_FFI_STACK_KB").map_or(512, |s| s.parse().unwrap()) << 10).spawn(small).unwrap().join().unwrap();
}
