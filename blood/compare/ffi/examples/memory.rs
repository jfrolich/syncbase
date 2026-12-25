//! The memory of both libraries after each step of the same work, each library and each kind of
//! work in a process of its own:
//!
//!     cargo run --release --example memory -- <the Rust library> <the Blood library> [part of a name]
//!
//! Rest is the resident memory that the process has more than after its start, heap what malloc
//! has given to the library, and peak the most resident memory while the step ran.

use serde_json::{json, Value as Json};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::Arc;
use syncbase_ffi_compare::*;

/// What this program itself holds of malloc's memory.
static OURS: AtomicI64 = AtomicI64::new(0);
struct Counted;
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = System.alloc(l);
        OURS.fetch_add(malloc_usable_size(p) as i64 + 8, Relaxed);
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        OURS.fetch_sub(malloc_usable_size(p) as i64 + 8, Relaxed);
        System.dealloc(p, l)
    }
}
#[global_allocator]
static COUNTED: Counted = Counted;

/// glibc's `struct mallinfo2`: `parts[7]` is what is in use and `parts[4]` what is mapped by itself.
#[repr(C)]
struct Info { parts: [usize; 10] }
extern "C" {
    fn mallinfo2() -> Info;
    fn malloc_usable_size(p: *mut u8) -> usize;
}

fn heap() -> i64 {
    let i = unsafe { mallinfo2() }.parts;
    (i[7] + i[4]) as i64 - OURS.load(Relaxed)
}

fn status(name: &str) -> i64 {
    let all = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = all.lines().find(|l| l.starts_with(name)).unwrap();
    line.split_whitespace().nth(1).unwrap().parse::<i64>().unwrap() * 1024
}

/// The steps of one kind of work, told on standard output.
struct Steps { rest: i64, heap: i64, resident: i64 }
impl Steps {
    fn start() -> Steps {
        let s = Steps { rest: status("RssAnon"), heap: heap(), resident: status("VmRSS") };
        std::fs::write("/proc/self/clear_refs", "5").unwrap();
        s
    }
    fn after(&self, step: &str) {
        println!("{step}\t{}\t{}\t{}", status("RssAnon") - self.rest, heap() - self.heap, status("VmHWM") - self.resident);
        std::fs::write("/proc/self/clear_refs", "5").unwrap();
    }
}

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

fn fill(e: &SyncbaseNativeEngine, from: usize, n: usize, step: usize) {
    for at in (from..from + n).step_by(step) { e.apply_server_batch(batch(at, step)).unwrap(); }
}

fn page(team: usize) -> String {
    json!({ "model": "Issue", "filter": { "type": "eq", "field": "teamId", "value": { "t": "String", "v": format!("team{}", team % 100) } }, "sort": [{ "field": "priority", "direction": "desc" }], "limit": 20 }).to_string()
}

fn words(i: usize) -> String {
    json!({ "model": "Issue", "filter": { "type": "text", "query": format!("login word{}", i % 97) }, "limit": 20 }).to_string()
}

const ROWS: usize = 20_000;

fn idle_engines(s: &Steps, dir: Option<&str>) {
    let mut all: Vec<_> = (0..100).map(|i| SyncbaseNativeEngine::open(schema(), dir.map(|d| format!("{d}/{i}"))).unwrap()).collect();
    s.after("100 engines opened");
    for e in &all { fill(e, 0, 20, 20) }
    s.after("20 rows in each");
    for e in &all { e.query_json(page(7), None).unwrap(); }
    s.after("a query in each");
    for e in &all { e.flush_l0().unwrap(); }
    s.after("flushed");
    all.clear();
    s.after("closed");
}

fn one_engine(s: &Steps, dir: Option<&str>) {
    let open = || SyncbaseNativeEngine::open(schema(), dir.map(String::from)).unwrap();
    let mut e = open();
    fill(&e, 0, ROWS / 2, 1000);
    s.after("10,000 rows in pages of 1,000");
    fill(&e, ROWS / 2, 1000, 1);
    s.after("1,000 rows one by one");
    e.flush_l0().unwrap();
    s.after("flushed");
    fill(&e, ROWS / 2 + 1000, ROWS / 2 - 1000, 1000);
    e.flush_l0().unwrap();
    s.after("9,000 more rows, flushed");
    e.compact_all(0).unwrap();
    s.after("compacted");
    if dir.is_some() {
        drop(e);
        s.after("closed");
        e = open();
        s.after("opened again");
    }
    for i in 0..5000 { e.get("Issue".into(), rid(&format!("i{:06}", i * 7919 % ROWS))).unwrap().unwrap(); }
    s.after("5,000 rows read by id");
    for i in 0..500 { e.query_json(page(i), None).unwrap(); }
    s.after("500 pages of 20 rows");
    for i in 0..200 { e.query_json(words(i), None).unwrap(); }
    s.after("200 searches");
    assert!(e.scan_model("Issue".into()).unwrap().len() > 1_000_000);
    s.after("all rows in one answer");
    // What an app with open lists does: each change asks them again.
    for i in 0..300 {
        e.apply_server_batch(json!({ "events": [{ "seq": ROWS + i + 1, "clientEventId": null, "op": put(&format!("i{:06}", i * 31), i) }], "headSeq": ROWS + i + 1 }).to_string()).unwrap();
        for k in 0..5 { e.query_json(page(k), None).unwrap(); }
    }
    s.after("300 changes under 5 lists");
    for i in 0..500 { e.apply_local(format!("me:{i}"), put(&format!("n{i}"), i).to_string()).unwrap(); }
    s.after("500 local writes");
    e.next_writes(0).unwrap();
    e.pending_mutations_json().unwrap();
    s.after("these writes read");
    drop(e);
    s.after("closed");
    if dir.is_some() {
        for _ in 0..20 { open().query_json(page(3), None).unwrap(); }
        s.after("opened and closed 20 times");
    }
}

fn replica(s: &Steps, dir: Option<&str>) {
    let e = SyncbaseNativeEngine::open(schema().replace("\"name\":\"Issue\"", "\"loadStrategy\":\"partial\",\"name\":\"Issue\""), dir.map(String::from)).unwrap();
    e.try_replace("[]".into(), 5000, "{\"p1\":5000}".into(), vec!["g1".into()], vec![]).unwrap();
    let list = |team: usize| {
        let rows: Vec<Json> = (0..50).map(|i| json!([{ "model": "Issue", "id": rid(&format!("i{:06}", team * 50 + i)) }, { "updated_seq": i + 1, "sync_groups": ["g1"], "deleted_at": null, "fields": {
            "title": { "seq": 1, "value": { "kind": "Scalar", "data": { "t": "String", "v": format!("Fix the login flow number {i}") } } }, "teamId": { "seq": 1, "value": { "kind": "Scalar", "data": { "t": "String", "v": format!("team{team}") } } } } }])).collect();
        e.hydrate_slice(Some(ReplicaSlice { model: "Issue".into(), index: "teamId".into(), key: format!("team{team}") }), json!(rows).to_string(), e.read_token().unwrap()).unwrap();
    };
    for team in 0..200 { list(team) }
    s.after("200 lists of 50 rows");
    for team in 0..200 { list(team) }
    s.after("the same lists again");
    for team in 0..200 { e.scan_index("Issue".into(), "teamId".into(), format!("team{team}")).unwrap(); }
    s.after("the lists read");
    drop(e);
    s.after("closed");
}

fn small_documents(s: &Steps) {
    let mut all: Vec<_> = (0..5000).map(|_| YrsDocument::new()).collect();
    s.after("5,000 empty documents");
    for (i, d) in all.iter().enumerate() { d.insert_text("t".into(), 0, format!("A short note with number {i}")); }
    s.after("a short text in each");
    let updates: Vec<_> = all.iter().map(|d| d.encode_state_as_update()).collect();
    all.clear();
    s.after("closed");
    let all: Vec<_> = updates.iter().map(|u| YrsDocument::from_update(u.clone()).unwrap()).collect();
    s.after("opened from their updates");
    for d in &all { for i in 0..20 { d.insert_text("t".into(), i, "x".into()); } }
    s.after("20 letters typed in each");
    drop(all);
    s.after("closed again");
}

/// Edits as a person makes them: runs of letters in many places, some of them taken away.
fn edit(d: &YrsDocument, n: usize, mut each: impl FnMut(Vec<u8>)) {
    let (mut at, mut len, mut x) = (0u32, 0u32, 12345u32);
    for i in 0..n {
        if i % 40 == 0 {
            x = x.wrapping_mul(1103515245).wrapping_add(12345);
            at = if len == 0 { 0 } else { (x >> 8) % len };
        }
        if i % 40 > 34 && at > 0 { at -= 1; len -= 1; each(d.delete_text("t".into(), at, 1)) }
        else { each(d.insert_text("t".into(), at, "e".into())); at += 1; len += 1 }
    }
}

fn long_document(s: &Steps) {
    let d = YrsDocument::new();
    for i in 0..50_000 { d.insert_text("t".into(), i, "e".into()); }
    s.after("50,000 letters typed in a row");
    drop(d);
    s.after("closed");
    let d = YrsDocument::new();
    edit(&d, 100_000, |_| {});
    s.after("100,000 edits in 2,500 places");
    for _ in 0..200 { d.encode_state_vector(); d.get_text("t".into()); }
    s.after("vector and text, 200 times");
    let v = d.encode_state_vector();
    for _ in 0..200 { d.encode_state_as_update(); d.encode_diff(v.clone()).unwrap(); }
    s.after("update and diff, 200 times");
    // An app undoes a step by an edit that takes it back, and redoes it by one more.
    for _ in 0..500 { d.insert_text("t".into(), 300, "a step of twenty let".into()); }
    for _ in 0..500 { d.delete_text("t".into(), 300, 20); }
    for _ in 0..500 { d.insert_text("t".into(), 300, "a step of twenty let".into()); }
    s.after("500 steps done, undone and redone");
    let all = d.encode_state_as_update();
    drop(d);
    s.after("closed again");
    let d = YrsDocument::from_update(all).unwrap();
    s.after("opened from its update");
    drop(d);
    s.after("closed at last");
}

fn merged_document(s: &Steps) {
    let mut parts = vec![];
    for i in 0..100 {
        let d = YrsDocument::new();
        edit(&d, 2000, |_| {});
        d.insert_text(format!("f{i}"), 0, "own ".repeat(50));
        parts.push(d.encode_state_as_update());
    }
    let d = YrsDocument::new();
    edit(&d, 20_000, |u| parts.push(u));
    drop(d);
    s.after("parts made");
    let whole = merge_yrs_updates(parts.clone()).unwrap();
    s.after("20,100 updates merged");
    let d = YrsDocument::new();
    for p in &parts { d.apply_update(p.clone()).unwrap() }
    drop(parts);
    s.after("applied one by one");
    let v = d.encode_state_vector();
    for _ in 0..50 { d.encode_diff(v.clone()).unwrap(); }
    s.after("50 diffs");
    drop(d);
    s.after("closed");
    let d = YrsDocument::from_update(whole).unwrap();
    s.after("opened from the merged update");
    drop(d);
    s.after("closed again");
}

fn rich_documents(s: &Steps) {
    let nodes = json!((0..50).map(|i| json!({ "kind": "element", "tag": "p", "attrs": { "level": i }, "children": [{ "kind": "text", "deltas": [{ "insert": "Hello " }, { "insert": "world", "attrs": { "bold": {} } }] }] })).collect::<Vec<_>>()).to_string();
    let all: Vec<Arc<YrsDocument>> = (0..200).map(|_| { let d = YrsDocument::new(); d.xml_insert_nodes_json("x".into(), vec![], 0, nodes.clone()).unwrap(); d }).collect();
    s.after("200 documents of 50 blocks");
    for d in &all {
        for i in 0..100u32 { d.xml_text_insert("x".into(), vec![i % 50, 0], 3, "x".into(), None).unwrap(); }
        for i in 0..50u32 { d.xml_text_format("x".into(), vec![i, 0], 1, 4, "{\"i\":true}".into()).unwrap(); d.xml_set_element_attr("x".into(), vec![i], "level".into(), "7".into()).unwrap(); }
    }
    s.after("200 edits in each");
    for d in &all { d.get_xml_fragment_json("x".into()).unwrap(); d.get_xml_fragment_plain_text("x".into()); }
    s.after("read");
    for d in &all { d.xml_replace_fragment_json("x".into(), nodes.clone()).unwrap(); }
    s.after("their blocks replaced");
    drop(all);
    s.after("closed");
}

type Work = (&'static str, fn(&Steps, &str));
const WORKS: [Work; 9] = [
    ("engines in memory", |s, _| idle_engines(s, None)),
    ("engines on files", |s, d| idle_engines(s, Some(d))),
    ("one engine in memory", |s, _| one_engine(s, None)),
    ("one engine on files", |s, d| one_engine(s, Some(d))),
    ("a replica of lists", |s, d| replica(s, Some(d))),
    ("small documents", |s, _| small_documents(s)),
    ("a long document", |s, _| long_document(s)),
    ("a merged document", |s, _| merged_document(s)),
    ("rich documents", |s, _| rich_documents(s)),
];

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args[1] == "--one" {
        let d = tempfile::tempdir().unwrap();
        with_lib(Lib::load(&args[2]), || {
            // The first call of each kind loads what stays for good.
            drop(SyncbaseNativeEngine::open(schema(), None).unwrap());
            YrsDocument::new().insert_text("t".into(), 0, "x".into());
            WORKS[args[3].parse::<usize>().unwrap()].1(&Steps::start(), d.path().to_str().unwrap());
        });
        return;
    }
    let only = args.get(3).cloned().unwrap_or_default();
    println!("| Step | Rest: Rust MB | Blood | ratio | Heap: Rust MB | Blood | ratio | Peak: Rust MB | Blood | ratio |\n| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (i, (name, _)) in WORKS.iter().enumerate().filter(|(_, w)| w.0.contains(&only)) {
        let [a, b] = [1, 2].map(|k| {
            let out = std::process::Command::new(&args[0]).args(["--one", &args[k], &i.to_string()]).output().unwrap();
            assert!(out.status.success(), "{name}: {}", String::from_utf8_lossy(&out.stderr));
            String::from_utf8(out.stdout).unwrap()
        });
        println!("| **{name}** | | | | | | | | | |");
        for (a, b) in a.lines().zip(b.lines()) {
            let (a, b): (Vec<&str>, Vec<&str>) = (a.split('\t').collect(), b.split('\t').collect());
            let mut line = format!("| {} |", a[0]);
            for k in 1..4 {
                let [x, y] = [a[k], b[k]].map(|n| n.parse::<f64>().unwrap() / 1048576.0);
                line += &format!(" {x:.2} | {y:.2} | {:.2} |", y / x);
            }
            println!("{line}");
        }
    }
}
