//! Threads, handlers that misbehave, and objects let go of while in use. `SYNCBASE_FFI_LIB`
//! names the library; `SYNCBASE_FFI_ROUNDS` multiplies the work (1 for the usual run).

use serde_json::{json, Value as Json};
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use syncbase_ffi_compare::*;

const THREADS: usize = 8;

fn rounds(n: usize) -> usize { n * std::env::var("SYNCBASE_FFI_ROUNDS").map_or(1, |s| s.parse().unwrap()) }

fn schema() -> String {
    json!({ "models": { "Issue": { "name": "Issue", "fields": [
        { "name": "title", "fieldType": "string", "fullText": true }, { "name": "teamId", "fieldType": "string", "indexed": true }] } } }).to_string()
}

fn put(id: &str, title: &str, team: &str) -> Json {
    json!({ "op": "put", "model": "Issue", "id": rid(id), "sync_groups": ["g"], "fields": { "title": { "t": "String", "v": title }, "teamId": { "t": "String", "v": team } } })
}

fn run(what: Json) -> String {
    json!({ "op": "command", "name": "run", "model": "Issue", "id": rid("x"), "payload": { "t": "Json", "v": what.to_string() } }).to_string()
}

fn with_handler(h: Arc<dyn NativeCommandHandler>) -> Arc<SyncbaseNativeEngine> {
    let commands = json!([{ "name": "run", "op": { "kind": "serverOnly" } }]).to_string();
    SyncbaseNativeEngine::open_with_commands(schema(), None, Some(commands), vec!["run".into()], Some(h)).unwrap()
}

fn titles(rows: &str) -> BTreeMap<String, String> {
    serde_json::from_str::<Vec<Json>>(rows).unwrap().iter().map(|r| (name_of(r[0]["id"].as_str().unwrap()), r[1]["fields"]["title"]["value"]["data"]["v"].as_str().unwrap_or_else(|| panic!("{r}")).into())).collect()
}

#[test]
fn threads_share_an_engine() {
    let dir = tempfile::tempdir().unwrap();
    for at in [None, Some(dir.path().to_str().unwrap().to_string())] {
        let e = SyncbaseNativeEngine::open(schema(), at.clone()).unwrap();
        e.create_overlay("draft".into(), false).unwrap();
        let (seq, n) = (Mutex::new(0u64), rounds(30));
        thread::scope(|s| for t in 0..THREADS {
            let (e, seq) = (&e, &seq);
            s.spawn(move || for i in 0..n {
                let id = format!("t{t}-{i:04}");
                {
                    let mut seq = seq.lock().unwrap();
                    *seq += 1;
                    e.apply_server_batch(json!({ "events": [{ "seq": *seq, "clientEventId": null, "op": put(&id, &format!("title {id}"), &format!("team{t}")) }], "headSeq": *seq }).to_string()).unwrap();
                }
                e.apply_local(format!("c{t}:{i}"), put(&format!("local-{id}"), &id, "mine").to_string()).unwrap();
                e.apply_local_to_overlay("draft".into(), format!("d{t}:{i}"), put(&format!("draft-{id}"), &id, "draft").to_string()).unwrap();
                assert!(e.get("Issue".into(), rid(&id)).unwrap().unwrap().contains(&format!("title {id}")));
                let mine = json!({ "model": "Issue", "filter": { "type": "eq", "field": "teamId", "value": { "t": "String", "v": format!("team{t}") } } }).to_string();
                assert_eq!(e.count_query_json(mine.clone(), None).unwrap(), i as u64 + 1);
                match i % 10 {
                    3 => { e.flush_l0().unwrap(); }
                    6 if t == 0 => { e.compact_all(0).unwrap(); }
                    7 => assert!(e.query_json(mine, None).unwrap().contains(&rid(&id))),
                    8 => { SyncbaseNativeEngine::open(schema(), None).unwrap().head_seq(); }
                    9 => assert!(matches!(e.query_json("{".into(), None), Err(FfiError::InvalidJson { .. }))),
                    _ => {}
                }
            });
        });
        let all = titles(&e.scan_model("Issue".into()).unwrap());
        assert_eq!(all.len(), 2 * THREADS * n);
        for (id, title) in &all { assert!(*title == format!("title {id}") || format!("local-{title}") == *id, "{id}: {title}") }
        assert_eq!(e.head_seq(), (THREADS * n) as u64);
        e.promote_overlay("draft".into()).unwrap();
        assert_eq!(titles(&e.scan_model("Issue".into()).unwrap()).len(), 3 * THREADS * n);
        drop(e);
        if let Some(at) = at {
            let again = SyncbaseNativeEngine::open(schema(), Some(at)).unwrap();
            assert_eq!(again.head_seq(), (THREADS * n) as u64);
            // The writes that no server answered are saved too.
            assert_eq!(titles(&again.scan_model("Issue".into()).unwrap()).len(), 3 * THREADS * n);
        }
    }
}

/// Bootstraps, lists and pages from some threads while others ask what there is. Each answer is of one
/// moment: a page moves the head and the position of its partition at once.
#[test]
fn threads_share_a_replica() {
    let dir = tempfile::tempdir().unwrap();
    let schema = schema().replace("\"name\":\"Issue\"", "\"loadStrategy\":\"partial\",\"name\":\"Issue\"");
    let e = SyncbaseNativeEngine::open(schema.clone(), Some(dir.path().to_str().unwrap().into())).unwrap();
    let list = |t: usize| ReplicaSlice { model: "Issue".into(), index: "teamId".into(), key: format!("team{t}") };
    let row = |t: usize, i: usize| json!([[{ "model": "Issue", "id": rid(&format!("t{t}-{i}")) }, { "updated_seq": 1, "sync_groups": ["g"], "deleted_at": null,
        "fields": { "teamId": { "seq": 1, "value": { "kind": "Scalar", "data": { "t": "String", "v": format!("team{t}") } } } } }]]).to_string();
    e.try_replace("[]".into(), 0, "{}".into(), vec!["g".into()], vec![]).unwrap();
    let (seq, n) = (Mutex::new(0u64), rounds(20));
    thread::scope(|s| for t in 0..THREADS {
        let (e, seq, list, row) = (&e, &seq, &list, &row);
        s.spawn(move || {
            let mut last = 0;
            for i in 0..n {
                assert!(e.hydrate_slice(Some(list(t)), row(t, i), e.read_token().unwrap()).unwrap().contains("deleted"));
                if t % 2 == 0 {
                    let mut seq = seq.lock().unwrap();
                    *seq += 1;
                    let ev = json!({ "seq": *seq, "clientEventId": format!("c{t}:{i}"), "partitionId": "p", "op": put(&format!("page{t}"), "x", "none") });
                    e.apply_server_batch(json!({ "events": [ev], "headSeq": *seq, "partitionSeqs": { "p": *seq } }).to_string()).unwrap();
                    drop(seq);
                } else {
                    e.apply_local(format!("w{t}:{i}"), put(&format!("local{t}"), "x", "mine").to_string()).unwrap();
                    let page: Json = serde_json::from_str(&e.next_writes(0).unwrap()).unwrap();
                    assert!(page["mutations"].as_array().unwrap().len() as u64 <= e.pending_count().unwrap());
                }
                let seqs: Json = serde_json::from_str(&e.partition_seqs().unwrap()).unwrap();
                let now = seqs["p"].as_u64().unwrap_or(0);
                assert!(now >= last, "a position went back from {last} to {now}");
                last = now;
                assert!(e.is_complete().unwrap());
                assert_eq!(e.confirm_groups(vec!["g".into()]).unwrap(), "{\"affected\":[],\"lacks\":false}");
                assert_eq!((e.take_id_clashes().unwrap(), e.take_dropped_writes().unwrap()), ("[]".into(), "[]".into()));
                assert!(e.held_slices().unwrap().contains(&list(t)));
            }
        });
    });
    assert_eq!(e.pending_count().unwrap(), (THREADS / 2 * n) as u64);
    drop(e);
    let again = SyncbaseNativeEngine::open(schema, Some(dir.path().to_str().unwrap().into())).unwrap();
    assert_eq!(again.partition_seqs().unwrap(), format!("{{\"p\":{}}}", THREADS / 2 * n));
    assert_eq!(untitled(&again), THREADS * n);
}

/// How many rows of the lists there are, which have no title.
fn untitled(e: &SyncbaseNativeEngine) -> usize { serde_json::from_str::<Vec<Json>>(&e.scan_model("Issue".into()).unwrap()).unwrap().iter().filter(|r| r[1]["fields"]["title"].is_null()).count() }

#[test]
fn threads_share_a_document() {
    let (d, n) = (YrsDocument::new(), rounds(60));
    let updates = Mutex::new(vec![]);
    thread::scope(|s| for t in 0..THREADS {
        let (d, updates) = (&d, &updates);
        s.spawn(move || for i in 0..n {
            let u = d.insert_text("t".into(), (i * 7) as u32, format!("<{t}:{i}>"));
            updates.lock().unwrap().push(u);
            match i % 6 {
                1 => { d.encode_state_vector(); }
                2 => { let r = YrsDocument::from_update(d.encode_state_as_update()).unwrap(); assert!(!r.get_text("t".into()).is_empty()) }
                3 => assert!(d.apply_update(vec![255; 3]).is_err()),
                4 => { let u = d.xml_insert_nodes_json("x".into(), vec![], 0, "[{\"kind\":\"element\",\"tag\":\"p\"}]".into()).unwrap(); updates.lock().unwrap().push(u) }
                _ => {}
            }
        });
    });
    let text = d.get_text("t".into());
    let each: usize = (0..n).map(|i| format!("<0:{i}>").len()).sum();
    assert_eq!(text.len(), THREADS * each);
    // The updates in any order make the same document.
    let replica = YrsDocument::new();
    let mut updates = updates.into_inner().unwrap();
    updates.reverse();
    for u in updates { replica.apply_update(u).unwrap() }
    assert_eq!(replica.get_text("t".into()), text);
    assert_eq!(replica.get_xml_fragment_json("x".into()).unwrap(), d.get_xml_fragment_json("x".into()).unwrap());
}

#[test]
fn threads_come_and_go() {
    let e = SyncbaseNativeEngine::open(schema(), None).unwrap();
    let ids = Mutex::new(HashSet::new());
    for round in 0..rounds(25) {
        thread::scope(|s| for t in 0..THREADS {
            let (e, ids) = (e.clone(), &ids);
            s.spawn(move || {
                e.apply_local(format!("{t}:{round}"), put(&format!("{t}"), &format!("{round}"), "a").to_string()).unwrap();
                let docs: Vec<_> = (0..8).map(|_| YrsDocument::new()).collect();
                for d in &docs {
                    d.insert_text("t".into(), 0, "x".into());
                    assert!(d.client_id() <= u32::MAX as u64);
                    assert!(ids.lock().unwrap().insert(d.client_id()), "a client id came twice");
                }
            });
        });
    }
    assert_eq!(titles(&e.scan_model("Issue".into()).unwrap()).len(), THREADS);
    // 1,600 random ids of 32 bits are not all in one half or quarter.
    assert!((0..8u64).all(|part| ids.lock().unwrap().iter().any(|id| id >> 29 == part)));
}

/// Tells when a call is inside the handler and waits for leave to go on.
struct Waits { inside: Mutex<Sender<()>>, go: Mutex<Receiver<()>>, freed: Arc<AtomicU64> }
impl NativeCommandHandler for Waits {
    fn apply(&self, _: String, _: String, _: String, _: Option<String>, _: String) -> String {
        self.inside.lock().unwrap().send(()).unwrap();
        self.go.lock().unwrap().recv().unwrap();
        json!({ "ops": [{ "op": "put", "model": "Issue", "id": rid("y"), "fields": { "title": "late", "teamId": "a" } }] }).to_string()
    }
}
impl Drop for Waits { fn drop(&mut self) { self.freed.fetch_add(1, Ordering::SeqCst); } }

#[test]
fn an_engine_let_go_of_in_use_lives_until_the_call_ends() {
    let (inside, entered) = channel();
    let (go, wait) = channel();
    let freed = Arc::new(AtomicU64::new(0));
    let e = with_handler(Arc::new(Waits { inside: Mutex::new(inside), go: Mutex::new(wait), freed: freed.clone() }));
    let (writes, reads) = thread::scope(|s| {
        // As in the hosts, each call has a reference of its own.
        let writes = s.spawn(|| e.try_apply_local("a:1".into(), run(json!({}))));
        entered.recv().unwrap();
        let before = e.calls();
        let reads = s.spawn(|| e.try_get("Issue".into(), rid("y")));
        // A host never frees an object that a call has yet to refer to, however slow its thread is.
        while e.calls() == before { thread::yield_now() }
        thread::sleep(std::time::Duration::from_millis(20));
        assert!(!reads.is_finished(), "a call went past the lock");
        e.let_go();
        assert_eq!(freed.load(Ordering::SeqCst), 0);
        go.send(()).unwrap();
        (writes.join().unwrap(), reads.join().unwrap())
    });
    assert!(shown(&writes).contains(&rid("y")), "{}", shown(&writes));
    assert!(shown(&reads).contains("late"), "{}", shown(&reads));
    assert_eq!(freed.load(Ordering::SeqCst), 1);
}

#[test]
fn objects_are_let_go_of_under_calls() {
    for _ in 0..rounds(40) {
        let (e, d) = (SyncbaseNativeEngine::open(schema(), None).unwrap(), YrsDocument::new());
        let threads: Vec<_> = (0..4).map(|t| {
            let (e, d) = (e.clone(), d.clone());
            thread::spawn(move || {
                for i in 0..5 {
                    e.apply_local(format!("{t}:{i}"), put(&format!("{t}{i}"), "x", "a").to_string()).unwrap();
                    d.insert_text("t".into(), 0, "x".into());
                }
            })
        }).collect();
        drop((e, d));
        for t in threads { t.join().unwrap() }
    }
}

struct Throws(Arc<AtomicU64>);
impl NativeCommandHandler for Throws {
    fn apply(&self, _: String, _: String, _: String, _: Option<String>, payload: String) -> String {
        if payload.contains("throw") { panic!("the app broke") }
        "{\"ops\":[]}".into()
    }
}
impl Drop for Throws { fn drop(&mut self) { self.0.fetch_add(1, Ordering::SeqCst); } }

/// A panic there; the release build of the Rust library ends the process instead.
#[test]
fn a_handler_that_throws_breaks_its_engine_only() {
    let freed = Arc::new(AtomicU64::new(0));
    let shared = SyncbaseNativeEngine::open(schema(), None).unwrap();
    let n = rounds(10);
    thread::scope(|s| for t in 0..THREADS {
        let (freed, shared) = (freed.clone(), &shared);
        s.spawn(move || for i in 0..n {
            let e = with_handler(Arc::new(Throws(freed.clone())));
            e.apply_local("a:1".into(), run(json!({ "do": "fine" }))).unwrap();
            let Err(Broken::Panic(why)) = e.try_apply_local("a:2".into(), run(json!({ "do": "throw" }))) else { panic!("no panic") };
            assert!(why.contains("the app broke"), "{why}");
            assert_eq!(e.get("Issue".into(), rid("x")), Err(FfiError::Poisoned));
            assert_eq!((e.head_seq(), e.schema_version()), (0, 1));
            assert_eq!((e.pending_count(), e.is_complete(), e.held_slices()), (Err(FfiError::Poisoned), Err(FfiError::Poisoned), Err(FfiError::Poisoned)));
            for r in [e.next_writes(9), e.partition_seqs(), e.take_id_clashes(), e.take_dropped_writes(), e.confirm_groups(vec![])] { assert_eq!(r, Err(FfiError::Poisoned)) }
            shared.apply_local(format!("{t}:{i}"), put(&format!("{t}-{i}"), "x", "a").to_string()).unwrap();
        });
    });
    assert_eq!(titles(&shared.scan_model("Issue".into()).unwrap()).len(), THREADS * n);
    assert_eq!(freed.load(Ordering::SeqCst), (THREADS * n) as u64);
}

const REFUSED: &str = "Err(Engine { msg: \"a command handler called the engine; handlers must only read their arguments\" })";

/// Calls everything it can reach.
struct CallsBack { engine: Mutex<Option<Arc<SyncbaseNativeEngine>>>, other: Arc<SyncbaseNativeEngine>, doc: Arc<YrsDocument>, seen: Mutex<Vec<String>> }
impl NativeCommandHandler for CallsBack {
    fn apply(&self, _: String, _: String, _: String, _: Option<String>, _: String) -> String {
        let me = self.engine.lock().unwrap().clone().unwrap();
        let mut seen = self.seen.lock().unwrap();
        for e in [&me, &self.other] {
            seen.push(format!("{:?} {} {}", e.get("Issue".into(), rid("x")), e.head_seq(), e.schema_version()));
            seen.push(format!("{:?}", e.apply_local("z:1".into(), put("z", "z", "z").to_string())));
            let more = [e.pending_count().map(|_| String::new()), e.is_complete().map(|_| String::new()), e.next_writes(9), e.partition_seqs(), e.take_id_clashes(), e.take_dropped_writes(), e.confirm_groups(vec![])];
            for r in more { assert_eq!(format!("{r:?}"), REFUSED) }
        }
        self.doc.insert_text("t".into(), 0, "in".into());
        seen.push(self.doc.get_text("t".into()));
        seen.push(format!("{}", YrsDocument::new().get_text("t".into())));
        seen.push(format!("{:?}", eval_sync_groups("[\"a:{b}\"]".into(), "{\"b\":\"c\"}".into())));
        let opened = with_lib(lib(), || SyncbaseNativeEngine::open(schema(), None)).unwrap();
        seen.push(format!("{:?}", opened.list_overlays()));
        "{\"ops\":[]}".into()
    }
}

#[test]
fn a_handler_may_call_back_but_not_an_engine() {
    let other = SyncbaseNativeEngine::open(schema(), None).unwrap();
    other.apply_server_batch(json!({ "events": [{ "seq": 1, "clientEventId": null, "op": put("x", "x", "x") }], "headSeq": 1 }).to_string()).unwrap();
    let h = Arc::new(CallsBack { engine: Mutex::new(None), other: other.clone(), doc: YrsDocument::new(), seen: Mutex::default() });
    let e = with_handler(h.clone());
    *h.engine.lock().unwrap() = Some(e.clone());
    e.apply_local("a:1".into(), run(json!({}))).unwrap();
    let refused = REFUSED;
    let calls = [format!("{refused} 0 1"), refused.to_string(), format!("{refused} 0 1"), refused.to_string()];
    let seen = h.seen.lock().unwrap().clone();
    assert_eq!(seen, [&calls[..], &["in".into(), "".into(), "Ok(\"[\\\"a:c\\\"]\")".into(), refused.into()]].concat());
    assert_eq!((e.head_seq(), other.head_seq()), (0, 1));
    *h.engine.lock().unwrap() = None;
}

/// The library itself breaks off: a trap in Blood, a panic in Rust. The process goes on, and so
/// does every other object. Blood gives up the object; Rust had not locked it yet.
#[test]
fn a_call_that_breaks_off_is_reported() {
    let shared = SyncbaseNativeEngine::open(schema(), None).unwrap();
    let n = rounds(20);
    thread::scope(|s| for t in 0..THREADS {
        let shared = &shared;
        s.spawn(move || for i in 0..n {
            let (e, d) = (SyncbaseNativeEngine::open(schema(), None).unwrap(), YrsDocument::new());
            e.apply_local("a:1".into(), put("x", "x", "x").to_string()).unwrap();
            d.xml_insert_nodes_json("f".into(), vec![], 0, "[{\"kind\":\"text\",\"deltas\":[]}]".into()).unwrap();
            let Err(Broken::Panic(why)) = e.try_query_with_broken_filter(json!({ "model": "Issue" }).to_string()) else { panic!("no panic") };
            assert!(!why.is_empty());
            if t + i == 0 { eprintln!("the engine: {why}") }
            let after = e.get("Issue".into(), rid("x"));
            assert!(matches!(after, Ok(Some(_)) | Err(FfiError::Poisoned)), "{after:?}");
            let Err(Broken::Panic(why)) = d.try_insert_with_broken_marks() else { panic!("no panic") };
            assert!(!why.is_empty());
            let after = d.try_encode_diff(vec![0]);
            if t + i == 0 { eprintln!("the document: {why}, then {}", shown(&after)) }
            // Rust's document goes on, that of Blood says that it cannot.
            assert!(match &after { Ok(_) => true, Err(Broken::Panic(why)) => why.contains("lost when an earlier call broke off"), _ => false }, "{}", shown(&after));
            shared.apply_local(format!("{t}:{i}"), put(&format!("{t}-{i}"), "x", "a").to_string()).unwrap();
        });
    });
    assert_eq!(titles(&shared.scan_model("Issue".into()).unwrap()).len(), THREADS * n);
}
