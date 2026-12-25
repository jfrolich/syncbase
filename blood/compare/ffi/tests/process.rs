//! What a whole process sees, so apart from the other tests: its memory, and all of Blood's places.
#![cfg(target_os = "linux")]

use serde_json::{json, Value as Json};
use std::sync::Arc;
use syncbase_ffi_compare::*;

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

struct Echoes;
impl NativeCommandHandler for Echoes {
    fn apply(&self, _: String, _: String, _: String, _: Option<String>, payload: String) -> String { json!({ "error": payload }).to_string() }
}

/// A child process has a copy of all that its parent's threads kept for later.
#[cfg(target_os = "linux")]
#[test]
fn a_forked_process_has_client_ids_of_its_own() {
    use std::io::{Read, Write};
    use std::os::fd::{AsRawFd, FromRawFd};
    unsafe extern "C" {
        fn fork() -> i32;
        fn _exit(code: i32) -> !;
        fn waitpid(pid: i32, status: *mut i32, flags: i32) -> i32;
    }
    let ids = || (0..100).flat_map(|_| (YrsDocument::new().client_id() as u32).to_le_bytes()).collect::<Vec<u8>>();
    let mut seen = std::collections::HashSet::new();
    let mut all = ids();
    for _ in 0..3 {
        let (mut from, to) = std::io::pipe().unwrap();
        let child = unsafe { fork() };
        assert!(child >= 0);
        if child == 0 {
            let done = unsafe { std::fs::File::from_raw_fd(to.as_raw_fd()) }.write_all(&ids()).is_ok();
            unsafe { _exit(!done as i32) }
        }
        drop(to);
        from.read_to_end(&mut all).unwrap();
        let mut status = 1;
        assert!(unsafe { waitpid(child, &mut status, 0) } == child && status == 0);
        all.extend(ids());
    }
    assert_eq!(all.len(), 700 * 4);
    for id in all.chunks(4) { assert!(seen.insert(id.to_vec()), "a client id came twice") }
}

/// Each way through the interface with a megabyte, whose buffer is freed once by whoever got it.
#[test]
fn buffers_are_freed() {
    let used = || std::fs::read_to_string("/proc/self/statm").unwrap().split(' ').nth(1).unwrap().parse::<usize>().unwrap() * 4 / 1024;
    let big = "x".repeat(1 << 20);
    let list = format!("[\"{big}\"]");
    let (e, d) = (with_handler(Arc::new(Echoes)), YrsDocument::new());
    d.set_text("t".into(), big.clone());
    let whole = SyncbaseNativeEngine::open(schema(), None).unwrap();
    whole.try_replace("[]".into(), 1, format!("{{\"{big}\":1}}"), vec![big.clone()], vec![]).unwrap();
    let slice = |key: &str| ReplicaSlice { model: "Issue".into(), index: "id".into(), key: key.into() };
    let steps: [(&str, &dyn Fn()); 14] = [
        ("an argument and an error", &|| assert!(e.query_json(list.clone(), None).is_err())),
        // It has a way of its own through the C part.
        ("the arguments of `get`", &|| assert!(e.get("Issue".into(), big.clone()).unwrap().is_none())),
        ("an answer", &|| assert_eq!(d.get_text("t".into()).len(), big.len())),
        ("a state vector", &|| assert!(d.encode_diff(vec![0; 1 << 20]).unwrap().len() > big.len())),
        ("a bad state vector", &|| assert!(d.try_encode_diff(vec![255; 1 << 20]).is_err())),
        ("a list and bytes", &|| { let _ = merge_yrs_updates(vec![vec![255; 1 << 20]]).is_err(); }),
        ("an optional argument", &|| assert!(e.query_json("{}".into(), Some(list.clone())).is_err())),
        ("a function's answer", &|| assert_eq!(eval_sync_groups(list.clone(), "{}".into()).unwrap().len(), list.len())),
        ("groups that are held", &|| assert!(whole.confirm_groups(vec![big.clone()]).unwrap().ends_with("false}"))),
        ("groups of no replica", &|| assert!(e.confirm_groups(vec![big.clone()]).unwrap().ends_with("true}"))),
        ("positions", &|| assert_eq!(whole.partition_seqs().unwrap().len(), big.len() + 6)),
        ("a record", &|| assert_eq!(whole.hydrate_slice(Some(slice(&big)), "[]".into(), whole.read_token().unwrap()).unwrap(), "[]")),
        ("a list of records", &|| assert!(whole.try_replace(list.clone(), 1, "{}".into(), vec![], vec![slice(&big)]).is_err())),
        ("a handler", &|| assert!(shown(&e.try_apply_local("a:1".into(), run(json!(big)))).len() > big.len())),
    ];
    for (what, f) in steps {
        for _ in 0..5 { f() }
        let before = used();
        for _ in 0..300 { f() }
        let more = used().saturating_sub(before);
        assert!(more < 150, "{what}: {more} MB more after 300 calls");
    }
}

/// Blood keeps every object in a table of 65,536 places. What does not fit is refused, and
/// room comes back.
#[test]
#[ignore = "takes all the places, so run it alone"]
fn more_objects_than_blood_has_places() {
    let mut docs = vec![];
    // A document takes its place with its first call.
    let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (0..70_000).for_each(|_| { let d = YrsDocument::new(); d.insert_text("t".into(), 0, "y".into()); docs.push(d) })));
    eprintln!("{} documents: {:?}", docs.len(), refused.err().map(|e| e.downcast_ref::<String>().cloned()));
    assert!(docs.len() > 60_000);
    docs.truncate(docs.len() - 10);
    let e = SyncbaseNativeEngine::open(schema(), None).unwrap();
    e.apply_local("a:1".into(), put("x", "x", "x").to_string()).unwrap();
    docs.iter().for_each(|d| { d.insert_text("t".into(), 0, "x".into()); });
}
