//! What a client keeps of the server's rows, and the writes it has yet to send: the same random
//! histories on both libraries, on files that change hands, break, or are left behind by a kill.
//! `SYNCBASE_FFI_SEEDS` sets how many histories (200 for the usual run).

use super::*;
use std::path::Path;

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Rng { Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1) }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 32
    }
    fn below(&mut self, n: usize) -> usize { self.next() as usize % n }
    fn one_in(&mut self, n: usize) -> bool { self.below(n) == 0 }
    fn pick<T: Clone>(&mut self, items: &[T]) -> T { items[self.below(items.len())].clone() }
    /// Some of `items`, in their order.
    fn some<T: Clone>(&mut self, items: &[T]) -> Vec<T> { items.iter().filter(|_| self.one_in(2)).cloned().collect() }
}

const PARTITIONS: [&str; 3] = ["p1", "p2", "p3"];
const GROUPS: [&str; 4] = ["g1", "g2", "g3", "é"];
const LISTS: [&str; 5] = ["l1", "l2", "l3", "", "ü\u{1f}x"];

fn schema() -> String {
    let fields = json!([{ "name": "listId", "fieldType": "string", "indexed": true }, { "name": "title", "fieldType": "string", "fullText": true },
        { "name": "rank", "fieldType": "number" }, { "name": "votes", "fieldType": "crdt", "crdtCodec": "pn-counter" }, { "name": "body", "fieldType": "crdt", "crdtCodec": "yrs" }]);
    let model = |name: &str, load: &str| json!({ "name": name, "loadStrategy": load, "fields": fields, "indexes": [{ "name": "list_rank", "fields": ["listId", "rank"] }] });
    json!({ "models": { "Card": model("Card", "partial"), "Note": model("Note", "partial"), "Board": model("Board", "instant") } }).to_string()
}

fn commands() -> String { json!([{ "name": "later", "op": { "kind": "serverOnly" } }, { "name": "up", "op": { "kind": "increment", "field": "rank", "byPayloadField": "by" } }]).to_string() }

/// `make` puts another row beside the one it is run on.
struct Makes;
impl NativeCommandHandler for Makes {
    fn apply(&self, _: String, model: String, id: String, _: Option<String>, payload: String) -> String {
        let p: Json = serde_json::from_str(&payload).unwrap();
        if let Some(why) = p["fail"].as_str() { return json!({ "error": why }).to_string() }
        json!({ "ops": [{ "op": "patch", "model": model, "id": id, "fields": { "title": "made" } }, { "op": "put", "model": "Note", "id": p["other"], "fields": { "listId": "l1", "rank": 1 } }] }).to_string()
    }
}

/// An engine with a load that fills beside it, and a token of some time ago.
struct Client { load: RefCell<Option<Arc<SyncbaseNativeEngine>>>, token: std::cell::Cell<u64>, e: Arc<SyncbaseNativeEngine> }
impl std::ops::Deref for Client {
    type Target = SyncbaseNativeEngine;
    fn deref(&self) -> &SyncbaseNativeEngine { &self.e }
}

fn open(dir: &Path) -> Result<Client, FfiError> {
    let e = SyncbaseNativeEngine::open_with_commands(schema(), Some(dir.to_str().unwrap().into()), Some(commands()), vec!["make".into()], Some(Arc::new(Makes)))?;
    Ok(Client { load: RefCell::default(), token: Default::default(), e })
}

/// Files that go away with their test, in memory where the system has such a place.
fn room() -> tempfile::TempDir { tempfile::tempdir_in("/dev/shm").or_else(|_| tempfile::tempdir()).unwrap() }

fn key(r: &mut Rng) -> Json {
    let model = r.pick(&["Card", "Card", "Card", "Note", "Board"]);
    json!({ "model": model, "id": rid(&format!("r{}", r.below(12))) })
}

fn text(s: &str) -> Json { json!({ "t": "String", "v": s }) }

fn values(r: &mut Rng) -> serde_json::Map<String, Json> {
    let mut out = serde_json::Map::new();
    if !r.one_in(3) { out.insert("listId".into(), text(r.pick(&LISTS))); }
    if r.one_in(2) { out.insert("title".into(), text(&format!("word{} \"x\"", r.below(9)))); }
    if r.one_in(2) { out.insert("rank".into(), json!({ "t": "I64", "v": r.below(5) })); }
    out
}

/// A row as a bootstrap or a list has it, `[key, row]`.
fn row(r: &mut Rng, about: u64) -> Json {
    let seq = 1 + r.below(about as usize + 4) as u64;
    let mut fields: serde_json::Map<String, Json> = values(r).into_iter().map(|(name, v)| (name, json!({ "seq": 1 + r.below(seq as usize) as u64, "value": { "kind": "Scalar", "data": v } }))).collect();
    if r.one_in(8) { fields.insert("body".into(), json!({ "seq": seq, "value": { "kind": "Crdt", "data": { "checkpoint": [], "updates": [[seq, [0, 0]]] } } })); }
    let mut out = json!({ "fields": fields, "updated_seq": seq, "sync_groups": r.some(&GROUPS), "deleted_at": if r.one_in(8) { json!(seq) } else { Json::Null } });
    if r.one_in(2) { out["partition"] = json!(r.pick(&PARTITIONS)) }
    json!([key(r), out])
}

fn rows(r: &mut Rng, most: usize, about: u64) -> String {
    let n = r.below(most + 1);
    json!((0..n).map(|_| row(r, about)).collect::<Vec<_>>()).to_string()
}

fn slice(r: &mut Rng) -> ReplicaSlice {
    let (index, key) = match r.below(8) {
        0 => ("id", rid(&format!("r{}", r.below(12)))),
        1 => ("list_rank", "l1\u{1f}2".into()),
        2 => ("gone", "x".into()),
        _ => ("listId", r.pick(&LISTS).into()),
    };
    ReplicaSlice { model: r.pick(&["Card", "Card", "Note", "Board", "Nope"]).into(), index: index.into(), key }
}

/// Positions of some partitions.
fn vector(r: &mut Rng, about: u64) -> Json {
    let mut out = json!({});
    for p in r.some(&PARTITIONS) { out[p] = json!(r.below(about as usize + 4)) }
    out
}

fn op(r: &mut Rng, depth: usize) -> Json {
    let mut out = key(r);
    let more = match r.below(if depth < 2 { 10 } else { 7 }) {
        0..=2 => json!({ "op": "put", "fields": values(r), "sync_groups": r.some(&GROUPS) }),
        3 | 4 => json!({ "op": "patch", "fields": values(r) }),
        5 => json!({ "op": "delete" }),
        6 => json!({ "op": "crdtUpdate", "field": r.pick(&["body", "body", "title"]), "update": r.pick(&[vec![0u8, 0], vec![1, 2, 3], vec![1, 1, 128, 128, 128, 128, 16, 0, 4, 1, 1, 97, 1, 33, 0]]) }),
        7 => json!({ "op": "batch", "ops": (0..r.below(4)).map(|_| op(r, depth + 1)).collect::<Vec<_>>(), "sync_groups": if r.one_in(3) { json!(r.some(&GROUPS)) } else { Json::Null } }),
        _ => json!({ "op": "command", "name": r.pick(&["later", "up", "make", "make", "none"]),
            "payload": { "t": "Json", "v": json!({ "by": 2, "other": if r.one_in(8) { "short".into() } else { rid(&format!("m{}", r.below(4))) }, "fail": if r.one_in(9) { json!("no") } else { Json::Null } }).to_string() } }),
    };
    for (name, v) in more.as_object().unwrap() { out[name] = v.clone() }
    out
}

/// A local write; now and then one that is refused.
fn write(r: &mut Rng) -> String {
    let mut w = op(r, 0);
    match r.below(8) {
        0 | 1 => w["partition"] = json!(r.pick(&PARTITIONS)),
        2 => w["route"] = json!({ "partition": r.pick(&[None, Some("p1"), Some("p2")]), "dataPartition": r.pick(&[None, Some("p1"), Some("p3")]) }),
        3 => w["localSeq"] = json!(r.below(20)),
        4 if r.one_in(3) => w["id"] = json!(r.pick(&["short", "", "ÉÉ-long-é-long-é-long-é-long-é-long-é-long-é-long-é-long-é-long-é-long-é"])),
        5 if r.one_in(3) => w["fields"]["votes"] = json!({ "t": "I64", "v": 1 }),
        _ => {}
    }
    w.to_string()
}

fn batch(r: &mut Rng, head: u64) -> String {
    let by_partition = r.one_in(2);
    let mut seq = head.saturating_sub(2);
    let events: Vec<Json> = (0..r.below(4)).map(|_| {
        seq += r.below(3) as u64;
        let mut ev = json!({ "seq": seq, "clientEventId": if r.one_in(2) { json!(format!("w{}", r.below(40))) } else { Json::Null }, "op": op(r, 1) });
        if by_partition && !r.one_in(12) { ev["partitionId"] = json!(r.pick(&PARTITIONS)) }
        ev
    }).collect();
    let mut out = json!({ "events": events, "headSeq": seq + r.below(3) as u64, "rejected": (0..r.below(3) / 2).map(|_| json!({ "clientEventId": format!("w{}", r.below(40)), "reason": "no" })).collect::<Vec<_>>() });
    if by_partition {
        out["partitionSeqs"] = json!({});
        for p in PARTITIONS { if !r.one_in(12) { out["partitionSeqs"][p] = json!(seq + r.below(2) as u64) } }
    }
    if r.one_in(3) {
        out["evictedKeys"] = json!((0..1 + r.below(2)).map(|_| {
            let mut k = key(r);
            if !r.one_in(4) { k["partitionId"] = json!(r.pick(&PARTITIONS)) }
            if !r.one_in(15) { k["seq"] = json!(seq.saturating_sub(1) + r.below(3) as u64) }
            k
        }).collect::<Vec<_>>());
    }
    out.to_string()
}

fn state(e: &SyncbaseNativeEngine) -> String {
    let scans: Vec<_> = ["Card", "Note", "Board"].iter().map(|m| shown(&e.try_scan_model(m.to_string()))).collect();
    format!("note {} instant {} covers {} head {} version {} seqs {} complete {} slices {} pending {} of {} next {} rows {scans:?} l1 {}", shown(&e.try_note()), shown(&e.try_instant_models()), shown(&e.try_covers_groups(vec!["g1".into(), "é".into()])), e.head_seq(), e.schema_version(), shown(&e.try_partition_seqs()), shown(&e.try_is_complete()),
        shown(&e.try_held_slices()), shown(&e.try_pending_mutations_json()), shown(&e.try_pending_count()), shown(&e.try_next_writes(0)), shown(&e.try_scan_index("Card".into(), "listId".into(), "l1".into())))
}

type Step = Box<dyn Fn(&Client) -> String>;

fn on_load(f: impl Fn(&SyncbaseNativeEngine) -> String + 'static) -> Step {
    Box::new(move |e| e.load.borrow().as_ref().map_or("no load".into(), |load| format!("{}, then {}", f(load), state(load))))
}

/// The next call, with its name. `head` is where the replica stands.
fn step(r: &mut Rng, i: usize, head: u64) -> (&'static str, Step) {
    let id = format!("w{i}");
    match r.below(45) {
        0 | 1 => {
            let (data, seqs, groups) = (rows(r, 10, head), vector(r, head), r.some(&GROUPS));
            let slices: Vec<_> = (0..r.below(4)).map(|_| slice(r)).collect();
            let to = r.below(head as usize + 6) as u64;
            ("replace", Box::new(move |e| shown(&e.try_replace(data.clone(), to, seqs.to_string(), groups.iter().map(|g| g.to_string()).collect(), slices.clone()))))
        }
        2..=5 => {
            let (s, data, late) = (if r.one_in(5) { None } else { Some(slice(r)) }, rows(r, 5, head), r.one_in(4));
            ("hydrate_slice", Box::new(move |e| shown(&e.try_hydrate_slice(s.clone(), data.clone(), if late { e.token.get() } else { e.read_token().unwrap() }))))
        }
        34 => ("read_token", Box::new(|e| { let t = e.try_read_token(); if let Ok(t) = t { e.token.set(t) } shown(&t) })),
        35 if r.one_in(2) => ("clear", Box::new(|e| shown(&e.try_clear()))),
        35 | 36 => ("begin_load", Box::new(|e| shown(&e.try_begin_load().map(|load| { e.load.replace(Some(load)); })))),
        37 | 38 => {
            let (data, seqs, groups, to) = (rows(r, 10, head), vector(r, head), r.some(&GROUPS), r.below(head as usize + 6) as u64);
            ("load_snapshot", on_load(move |load| shown(&load.try_load_snapshot(data.clone(), to, seqs.to_string(), groups.iter().map(|g| g.to_string()).collect()))))
        }
        39 => { let (s, data) = (slice(r), rows(r, 5, head)); ("hydrate_slice of a load", on_load(move |load| shown(&load.try_hydrate_slice(Some(s.clone()), data.clone(), load.read_token().unwrap())))) }
        40 => { let b = batch(r, head); ("apply_server_batch of a load", on_load(move |load| shown(&load.try_apply_server_batch(b.clone())))) }
        43 => { let note = format!("note {i} é"); ("set_note", Box::new(move |e| shown(&e.try_set_note(note.clone())))) }
        44 => { let note = format!("note {i} of a load"); ("set_note of a load", on_load(move |load| shown(&load.try_set_note(note.clone())))) }
        41 | 42 => ("finish_load", Box::new(|e| { let load = e.load.take(); load.map_or("no load".into(), |load| shown(&e.try_finish_load(load))) })),
        6 | 7 => { let (data, to) = (rows(r, 5, head), if r.one_in(3) { Some(head + r.below(3) as u64) } else { None }); ("hydrate_rows", Box::new(move |e| shown(&e.try_hydrate_rows(data.clone(), to)))) }
        8 | 9 => { let groups: Vec<String> = r.some(&GROUPS).iter().map(|g| g.to_string()).collect(); ("confirm_groups", Box::new(move |e| shown(&e.try_confirm_groups(groups.clone())))) }
        10..=15 => { let b = batch(r, head); ("apply_server_batch", Box::new(move |e| shown(&e.try_apply_server_batch(b.clone())))) }
        16..=21 => { let w = write(r); ("apply_local", Box::new(move |e| shown(&e.try_apply_local(id.clone(), w.clone())))) }
        22 => { let w = write(r); ("apply_local_to_overlay", Box::new(move |e| { let _ = e.try_create_overlay("draft".into(), i % 2 == 0); shown(&e.try_apply_local_to_overlay("draft".into(), id.clone(), w.clone())) })) }
        23 => ("promote_overlay", Box::new(|e| shown(&e.try_promote_overlay("draft".into())))),
        24 | 25 => ("take_id_clashes", Box::new(|e| shown(&e.try_take_id_clashes()))),
        26 | 27 => ("take_dropped_writes", Box::new(|e| shown(&e.try_take_dropped_writes()))),
        28 => { let after = r.below(30) as u64; ("next_writes", Box::new(move |e| shown(&e.try_next_writes(after)))) }
        29 => ("flush_l0", Box::new(|e| shown(&e.try_flush_l0()))),
        30 => { let to = r.below(head as usize + 1) as u64; ("compact_all", Box::new(move |e| { let _ = e.try_flush_l0(); shown(&e.try_compact_all(to)) })) }
        31 | 32 => { let keys = json!((0..1 + r.below(3)).map(|_| key(r)).collect::<Vec<_>>()).to_string(); ("evict_rows", Box::new(move |e| shown(&e.try_evict_rows(keys.clone())))) }
        _ => { let v = 1 + r.below(2) as u32; ("set_schema_version", Box::new(move |e| shown(&e.try_set_schema_version(v)))) }
    }
}

fn seeds() -> u64 { std::env::var("SYNCBASE_FFI_SEEDS").map_or(200, |s| s.parse().unwrap()) }

#[test]
fn random_replicas_are_the_same() {
    let Some(l) = libs() else { return };
    let mut done = std::collections::BTreeMap::<&str, [u32; 3]>::new();
    for seed in 0..seeds() {
        let r = &mut Rng::new(seed + 1);
        let mut dirs = [room(), room()];
        let open = |dirs: &[tempfile::TempDir; 2]| [0, 1].map(|k| with_lib(l[k], || open(dirs[k].path())).unwrap_or_else(|e| panic!("seed {seed}, library {k}: {e:?}")));
        let mut both = open(&dirs);
        for i in 0..40 {
            if r.one_in(12) {
                drop(both);
                // Each opens what the other wrote.
                if r.one_in(2) { dirs.swap(0, 1) }
                both = open(&dirs);
                same(&format!("seed {seed}, step {i}, opened again"), state(&both[0]), state(&both[1]));
            }
            let (name, f) = step(r, i, both[0].head_seq());
            let (a, b) = (f(&both[0]), f(&both[1]));
            let kind = if a.starts_with("error") { 2 } else if ["ok \"[]\"", "ok None", "no load"].contains(&&a[..]) { 1 } else { 0 };
            done.entry(name).or_default()[kind] += 1;
            same(&format!("seed {seed}, step {i}, {name}"), a, b);
            same(&format!("seed {seed}, step {i}, after {name}"), state(&both[0]), state(&both[1]));
            if WRONG.with_borrow(|w| !w.is_empty()) { break }
        }
        if WRONG.with_borrow(|w| w.len() > 20) { break }
    }
    finish();
    // The histories are worth nothing if every call is refused or has nothing to say.
    eprintln!("calls that said something, nothing, and were refused: {done:?}");
    if seeds() >= 200 {
        for (name, [some, ..]) in &done { assert!(*some > 10, "{name} said something only {some} times") }
        for name in ["apply_local", "apply_server_batch", "hydrate_slice", "finish_load"] { assert!(done[name][2] > 10, "{name} was refused only {} times", done[name][2]) }
    }
}

fn many(model: &str, n: usize, list: impl Fn(usize) -> String) -> String {
    json!((0..n).map(|i| json!([{ "model": model, "id": rid(&format!("{model}{i:05}")) }, { "fields": { "listId": { "seq": 1, "value": { "kind": "Scalar", "data": text(&list(i)) } } },
        "updated_seq": 1 + i * 7919 % n, "sync_groups": ["g1"], "deleted_at": null }])).collect::<Vec<_>>()).to_string()
}

/// An app keeps the 200 lists loaded last and the 1,000 other rows changed last when it starts.
#[test]
fn an_opened_replica_is_trimmed() {
    let Some(l) = libs() else { return };
    let mut dirs = [room(), room()];
    for k in 0..2 {
        with_lib(l[k], || {
            let e = open(dirs[k].path()).unwrap();
            assert!(!e.is_complete().unwrap());
            e.try_replace(many("Board", 30, |_| "b".into()), 9, "{\"p1\":4}".into(), vec!["g1".into()], vec![]).unwrap();
            let list = |key: &str, rows: String| e.hydrate_slice(Some(ReplicaSlice { model: "Card".into(), index: "listId".into(), key: key.into() }), rows, e.read_token().unwrap()).unwrap();
            e.hydrate_rows(many("Card", 700, |_| "none".into()), None).unwrap();
            e.hydrate_rows(many("Note", 600, |_| "none".into()), None).unwrap();
            for i in 0..230 {
                let row = many("Card", 1, |_| format!("list{i}")).replace(&rid("Card00000"), &rid(&format!("in{i}")));
                list(&format!("list{i}"), row);
            }
            assert_eq!(e.held_slices().unwrap().len(), 1530);
            // It names the list loaded first, which is the last now.
            list("list0", "[]".into());
        });
    }
    for _ in 0..2 {
        dirs.swap(0, 1);
        let seen: Vec<String> = (0..2).map(|k| with_lib(l[k], || {
            let e = open(dirs[k].path()).unwrap();
            let held = e.held_slices().unwrap();
            let lists: Vec<_> = held.iter().filter(|s| s.index != "id").map(|s| &s.key[..]).collect();
            assert_eq!((lists.len(), held.len(), lists[0], lists[199]), (200, 1200, "list31", "list0"));
            assert!(e.is_complete().unwrap());
            // The cards of the lists that went were loose rows, and the oldest of those.
            state(&e)
        })).collect();
        same("trimmed", seen[0].clone(), seen[1].clone());
    }
    finish();
}

#[test]
fn malformed_calls_of_a_replica_are_refused_with_the_same_text() {
    let Some(l) = libs() else { return };
    let dirs = [room(), room()];
    let e = [0, 1].map(|k| with_lib(l[k], || open(dirs[k].path()).unwrap()));
    let on = |what: String, f: &dyn Fn(&SyncbaseNativeEngine) -> String| same(&what, f(&e[0]), f(&e[1]));
    let list = || ReplicaSlice { model: "Card".into(), index: "listId".into(), key: "l1".into() };
    let shapes = ["null", "3", "{}", "[]", "[1]", "[[1,2]]", "{\"p\":-1}", "{\"p\":1.5}", "{\"p\":\"x\"}", "{\"p\":1,\"p\":2}", "{\"p\":null}"];
    for bad in BAD_JSON.iter().chain(&shapes) {
        let s = || bad.to_string();
        on(format!("rows {bad:?}"), &|e| shown(&e.try_replace(s(), 1, "{".into(), vec![], vec![])));
        on(format!("partitions {bad:?}"), &|e| shown(&e.try_replace("[]".into(), 1, s(), vec![], vec![])));
        on(format!("slice {bad:?}"), &|e| shown(&e.try_hydrate_slice(Some(list()), s(), 0)));
        for name in ["route", "partition", "localSeq"] {
            // serde takes a list for a record too.
            if (name, *bad) == ("route", "[]") { continue }
            let mut w = put("a", "a", 1, "a").to_string();
            w.insert_str(1, &format!("\"{name}\":{bad},"));
            let w = w.replace("Issue", "Board").replace("tags", "title");
            on(format!("{name} {bad:?}"), &|e| shown(&e.try_apply_local("w".into(), w.clone())));
        }
        for name in ["partitionSeqs", "evictedKeys", "rejected", "sourceFiltered"] {
            on(format!("{name} {bad:?}"), &|e| shown(&e.try_apply_server_batch(format!("{{\"events\":[],\"headSeq\":3,\"{name}\":{bad}}}"))));
        }
    }
    on("after".into(), &state);
    finish();
}

#[test]
fn odd_evictions_of_a_partition_do_not_end_the_app() {
    let page = |odd: &str| format!("{{\"partitionId\":\"p1\",\"events\":[],\"headSeq\":3,\"evictedKeys\":[{odd}]}}");
    let key = json!({ "model": "Card", "id": rid("a") }).to_string();
    for one in ["3", "\"x\"", "[]", "true", "null", "{}", &key] { both(one, || result(engine_batch_from_server(page(one), 1))) }
    finish();
}

/// Blood says that there is no row before it makes the key, from the layers and the filters of files.
#[test]
fn rows_that_are_not_there_are_missed_everywhere() {
    let Some(l) = libs() else { return };
    let dirs = [room(), room()];
    // The hash of a key takes another way from 120 bytes on.
    let ids: Vec<String> = (0..40).map(|i| rid(&format!("r{i:02}"))).chain((90..150).map(|n| "é".repeat(n % 3) + &"y".repeat(n))).chain([String::new()]).collect();
    let mut e = [0, 1].map(|k| with_lib(l[k], || open(dirs[k].path()).unwrap()));
    let look = |what: &str, e: &[Client; 2]| for model in ["Card", "Note", "Nope", ""] {
        for id in &ids { same(&format!("{what}: {model} {id}"), shown(&e[0].try_get(model.into(), id.clone())), shown(&e[1].try_get(model.into(), id.clone()))) }
    };
    let page = |from: usize, head: u64| {
        let ops = ids.iter().skip(from).step_by(4).filter(|id| !id.is_empty()).enumerate().map(|(i, id)| if i % 5 == 4 { json!({ "op": "delete", "model": "Card", "id": id }) }
            else { json!({ "op": "put", "model": "Card", "id": id, "fields": { "title": text("t") }, "sync_groups": [] }) });
        json!({ "events": ops.enumerate().map(|(i, op)| json!({ "seq": head + i as u64 + 1, "clientEventId": null, "op": op })).collect::<Vec<_>>(), "headSeq": head + 100 }).to_string()
    };
    look("empty", &e);
    for part in 0..3 {
        let b = page(part, part as u64 * 100);
        for e in &e { e.apply_server_batch(b.clone()).unwrap(); }
        look("in memory", &e);
        if part < 2 { for e in &e { e.flush_l0().unwrap(); } }
        look("in files", &e);
    }
    let w = json!({ "op": "put", "model": "Note", "id": ids[3], "fields": {}, "sync_groups": [] }).to_string();
    for e in &e { e.apply_local("w".into(), w.clone()).unwrap(); }
    look("written here", &e);
    drop(e);
    e = [0, 1].map(|k| with_lib(l[k], || open(dirs[k].path()).unwrap()));
    look("reopened", &e);
    finish();
}

/// Why a write to a draft is refused depends on the row there, not on the row in the main view.
#[test]
fn refusals_in_a_draft_speak_of_its_rows() {
    let Some(l) = libs() else { return };
    let e = l.map(|l| with_lib(l, || SyncbaseNativeEngine::open(schema(), None).unwrap()));
    let on = |what: &str, f: &dyn Fn(&SyncbaseNativeEngine) -> String| same(what, f(&e[0]), f(&e[1]));
    let put = |id: &str, partition: Option<&str>| json!({ "op": "put", "model": "Card", "id": rid(id), "fields": {}, "sync_groups": [], "route": { "partition": partition, "dataPartition": null } }).to_string();
    let main = |id: &str, w: String| on(&format!("main {id} {w}"), &|e| shown(&e.try_apply_local(format!("m{id}{}", w.len()), w.clone())));
    let draft = |id: &str, w: String| on(&format!("draft {id} {w}"), &|e| shown(&e.try_apply_local_to_overlay("draft".into(), format!("d{id}{}", w.len()), w.clone())));
    on("draft", &|e| shown(&e.try_create_overlay("draft".into(), false)));
    draft("a", put("a", Some("p1")));
    main("b", put("b", Some("p1")));
    for id in ["a", "b", "c"] {
        for partition in [Some("p2"), None] {
            draft(id, put(id, partition));
            main(id, put(id, partition));
        }
    }
    finish();
    let refused = e[1].try_apply_local_to_overlay("draft".into(), "again".into(), put("a", Some("p3")));
    assert!(shown(&refused).contains("already exists in partition 'p1'"), "{}", shown(&refused));
}

/// Of several faults in a write, the first is told, also with commands before and after it.
#[test]
fn the_first_fault_of_a_write_is_told() {
    let Some(l) = libs() else { return };
    let dirs = [room(), room()];
    let e = [0, 1].map(|k| with_lib(l[k], || open(dirs[k].path()).unwrap()));
    let crdt = |update: Vec<u8>| json!({ "op": "crdtUpdate", "model": "Board", "id": rid("b"), "field": "body", "update": update });
    let make = |other: &str| json!({ "op": "command", "name": "make", "model": "Card", "id": rid("a"), "payload": { "t": "Json", "v": json!({ "by": 2, "other": other, "fail": null }).to_string() } });
    let good = rid("m1");
    let parts = [crdt(vec![1, 2, 3]), crdt(vec![1, 1, 128, 128, 128, 128, 16, 0, 4, 1, 1, 97, 1, 33, 0]), make("short"), make(&good), crdt(vec![0, 0])];
    let mut told = std::collections::BTreeSet::new();
    let mut n = 0;
    for a in 0..parts.len() { for b in 0..parts.len() { for c in 0..parts.len() {
        let inner = json!({ "op": "batch", "model": "Card", "id": rid("a"), "ops": [parts[b], parts[c]] });
        // With an old number, the commands of the writes before it run again.
        for number in [None, Some(1)] {
            let mut w = json!({ "op": "batch", "model": "Card", "id": rid("a"), "ops": [parts[a], inner] });
            if let Some(number) = number { w["localSeq"] = json!(number) }
            n += 1;
            let [x, y] = [0, 1].map(|k| shown(&e[k].try_apply_local(format!("w{n}"), w.to_string())));
            if x.starts_with("error") { told.insert(x.clone()); }
            same(&format!("{a} {b} {c} {number:?}"), x, y);
        }
    } } }
    finish();
    assert_eq!(told.len(), 3, "{told:?}");
}

/// A draft does not look into a write to a row that it shows in another partition. The main view does
/// when the draft is promoted, if it lacks that row.
#[test]
fn a_draft_that_cannot_be_promoted_says_why() {
    let Some(l) = libs() else { return };
    for update in [vec![1, 2, 3], vec![1, 1, 128, 128, 128, 128, 16, 0, 4, 1, 1, 97, 1, 33, 0]] { for command in [false, true] {
        let dirs = [room(), room()];
        let e = [0, 1].map(|k| with_lib(l[k], || open(dirs[k].path()).unwrap()));
        let on = |what: &str, f: &dyn Fn(&SyncbaseNativeEngine) -> String| { let (a, b) = (f(&e[0]), f(&e[1])); same(what, a, b.clone()); b };
        let put = json!({ "op": "put", "model": "Board", "id": rid("b"), "fields": {}, "sync_groups": [], "partition": "p1" }).to_string();
        let make = json!({ "op": "command", "name": "make", "model": "Card", "id": rid("a"), "payload": { "t": "Json", "v": json!({ "by": 2, "other": rid("m1"), "fail": null }).to_string() } });
        let edit = json!({ "op": "crdtUpdate", "model": "Board", "id": rid("b"), "field": "body", "update": update });
        let ops = if command { vec![make.clone(), edit] } else { vec![edit] };
        let bad = json!({ "op": "batch", "model": "Board", "id": rid("b"), "ops": ops, "partition": "p2" }).to_string();
        on("put", &|e| shown(&e.try_apply_local("w1".into(), put.clone())));
        on("fork", &|e| shown(&e.try_create_overlay("draft".into(), true)));
        on("command", &|e| shown(&e.try_apply_local_to_overlay("draft".into(), "w2".into(), make.to_string())));
        let taken = on("edit", &|e| shown(&e.try_apply_local_to_overlay("draft".into(), "w3".into(), bad.clone())));
        assert!(taken.starts_with("ok"), "{taken}");
        let reject = json!({ "events": [], "rejected": [{ "clientEventId": "w1", "reason": "no" }], "headSeq": 0 }).to_string();
        let gone = on("reject", &|e| shown(&e.try_apply_server_batch(reject.clone())));
        assert!(gone.starts_with("ok"), "{gone}");
        let why = on("promote", &|e| shown(&e.try_promote_overlay("draft".into())));
        assert!(why.starts_with("error"), "{why}");
    } }
    finish();
}

/// Blood keeps the answer of `partitionSeqs` ready where it is short and simple.
#[test]
fn positions_of_odd_partitions_are_the_same() {
    let Some(l) = libs() else { return };
    let e = l.map(|l| with_lib(l, || SyncbaseNativeEngine::open(schema(), None).unwrap()));
    let numbered = |n: usize, name: &str| json!((0..n).map(|i| (format!("{name}{i}"), json!(i))).collect::<serde_json::Map<_, _>>());
    let last = |n: usize| json!({ ("x".repeat(n)): 7 });
    for seqs in [json!({}), json!({ "": 0 }), json!({ "a\"b": 1 }), json!({ "a\\b": 1, "é\u{1f98a}": 2 }), json!({ "a\nb": u64::MAX, "z": 10 }), json!({ "p": u64::MAX, "q": 9, "r": 100 }),
        numbered(16, "p"), numbered(17, "p"), numbered(300, "p"), numbered(16, "a rather long name of a partition"), last(249), last(250), last(251), last(252), last(253), last(1000), json!({ "p": 1 })] {
        let answers = [0, 1].map(|k| {
            let made = shown(&e[k].try_replace("[]".into(), 1, seqs.to_string(), vec![], vec![]));
            assert_eq!(serde_json::from_str::<Json>(&e[k].partition_seqs().unwrap()).unwrap(), seqs);
            format!("{made} {}", e[k].partition_seqs().unwrap())
        });
        same(&format!("{seqs}"), answers[0].clone(), answers[1].clone());
    }
    // A purge forgets the positions.
    let [a, b] = [0, 1].map(|k| format!("{} {}", e[k].purge_unauthorized_rows(vec![]).unwrap(), e[k].partition_seqs().unwrap()));
    assert!(a.ends_with("{}"), "{a}");
    same("after a purge", a, b);
    finish();
}

/// What the client's JSON may hold of partitions, lists and lost rows.
#[test]
fn random_batches_of_a_server_are_the_same() {
    if libs().is_none() { return }
    let odd = [Json::Null, json!(3), json!("p1"), json!("p2"), json!({}), json!([]), json!({ "p1": 4, "a": 1 })];
    let ids = |r: &mut Rng| r.pick(&[json!("a:1"), json!("b:2"), Json::Null, json!(4)]);
    let plain = |r: &mut Rng, depth: usize| {
        fn op(r: &mut Rng, odd: &[Json], depth: usize) -> Json {
            let mut out = json!({ "model": "Card", "id": "x" });
            let more = match r.below(if depth < 2 { 7 } else { 5 }) {
                0 | 1 => json!({ "op": r.pick(&["put", "patch"]), "fields": { "z": 1, "a": [2.0, "é"] } }),
                2 => json!({ "op": "delete" }),
                3 => json!({ "op": "crdtUpdate", "field": "body", "update": { "__u8": [1, 2] } }),
                4 => json!({ "op": "crdtCheckpoint", "field": "body", "checkpoint": [1], "coveredSeq": 2 }),
                5 => json!({ "op": "batch", "ops": (0..r.below(3)).map(|_| op(r, odd, depth + 1)).collect::<Vec<_>>() }),
                _ => json!({ "op": "command", "name": "n", "payload": { "b": 1 } }),
            };
            for (name, v) in more.as_object().unwrap() { out[name] = v.clone() }
            for name in ["route", "partition", "syncGroups", "zz"] { if r.one_in(3) { out[name] = r.pick(odd) } }
            out
        }
        op(r, &[Json::Null, json!("p1"), json!(["g"]), json!({ "partition": "p", "dataPartition": null })], depth)
    };
    for seed in 0..seeds() * 5 {
        let r = &mut Rng::new(seed + 7);
        let mut b = json!({});
        if !r.one_in(9) { b["headSeq"] = json!(r.below(9)) }
        if !r.one_in(4) {
            b["events"] = json!((0..r.below(4)).map(|_| {
                let mut ev = json!({ "seq": r.below(9), "op": plain(r, 0) });
                for name in ["clientEventId", "syncGroups", "partitionId", "coalescedClientEventIds"] {
                    if r.one_in(3) { ev[name] = match name { "clientEventId" => ids(r), "syncGroups" => json!(r.some(&GROUPS)), "partitionId" => r.pick(&odd), _ => json!(["c:1", "a:1"]) } }
                }
                ev
            }).collect::<Vec<_>>());
        }
        if r.one_in(3) { b["rejected"] = json!([{ "clientEventId": ids(r), "reason": "no" }]) }
        if r.one_in(3) { b["ackedClientEventIds"] = json!([ids(r), ids(r)]) }
        if r.one_in(2) { b["partitionId"] = r.pick(&odd) }
        if r.one_in(3) { b["partitionSeqs"] = r.pick(&odd) }
        if r.one_in(2) {
            let entries = [json!({ "model": "Card", "id": "x" }), json!({ "model": "Card", "id": "y", "seq": 3, "a": [1] }), json!({ "id": "y", "partitionId": "p9" }), json!({ "partitionId": null }), Json::Null, json!({})];
            b["evictedKeys"] = if r.one_in(5) { r.pick(&odd) } else { json!(r.some(&entries)) };
        }
        let head = r.below(9) as u64;
        both(&format!("batch {seed} at {head}: {b}"), || result(engine_batch_from_server(b.to_string(), head)));
        let op = plain(r, 0);
        both(&format!("op {seed}: {op}"), || result(engine_op_from_client(op.to_string())));
        both(&format!("mutations {seed}: {op}"), || {
            let Ok(engine) = engine_op_from_client(op.to_string()) else { return "no op".into() };
            let mut m = json!({ "localSeq": 1, "clientEventId": "a", "op": serde_json::from_str::<Json>(&engine).unwrap(), "rows": [] });
            if seed % 2 == 0 { m["partition"] = op["partition"].clone() }
            result(client_mutations_from_engine(json!([m]).to_string()))
        });
    }
    finish();
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for f in std::fs::read_dir(from).unwrap() {
        let f = f.unwrap();
        if f.file_type().unwrap().is_dir() { copy_dir(&f.path(), &to.join(f.file_name())) } else { std::fs::copy(f.path(), to.join(f.file_name())).unwrap(); }
    }
}

/// Both libraries open copies of `dir`, must see the same, and go on alike.
fn both_open(what: &str, dir: &Path, seed: u64) -> bool {
    let copies = [room(), room()];
    copies.iter().for_each(|c| copy_dir(dir, c.path()));
    let l = libs().unwrap();
    // Which checksum is wrong, and which bytes a file lacks, only Rust says.
    let same = |what: &str, rust: String, other: String| {
        let rust: String = rust.split("corrupt segment: range ").enumerate().map(|(i, t)| if i == 0 { t.to_string() } else {
            let (file, rest) = t.split_once(" out of bounds for ").unwrap().1.split_once(" (len ").unwrap();
            format!("corrupt segment: range out of bounds for {file}{}", rest.split_once(')').unwrap().1)
        }).collect();
        let rust: String = rust.split("checksum mismatch: expected ").enumerate().map(|(i, t)| if i == 0 { t.to_string() } else { format!("corrupt segment: stored data cannot be read{}", t.split_once(", got 0x").unwrap().1.trim_start_matches(|c: char| c.is_ascii_hexdigit())) }).collect();
        // Each finds the damage when it reads there: a call that both refuse may have another fault too.
        if rust.starts_with("error") && other.starts_with("error") && [&rust, &other].iter().any(|t| t.contains("corrupt segment")) { return }
        same(what, rust, other)
    };
    let e = [0, 1].map(|k| with_lib(l[k], || open(copies[k].path())));
    if std::env::var("SYNCBASE_FFI_SHOW").is_ok() { eprintln!("{what}: {:?}", e.iter().map(|e| e.as_ref().err().map(|e| e.to_string())).collect::<Vec<_>>()) }
    if let (Ok(a), Ok(b)) = (&e[0], &e[1]) {
        same(what, state(a), state(b));
        let r = &mut Rng::new(seed);
        for i in 0..6 {
            let (name, f) = step(r, i, a.head_seq());
            same(&format!("{what}, then {name}"), f(a), f(b));
        }
        same(&format!("{what}, later"), state(a), state(b));
        return true;
    }
    // Blood looks for the rows of no list without decoding all of each (`blood/README.md`), so it
    // may meet damaged data only when that is read. A footer it reads as its segment tells, and Rust
    // as the manifest does, whose place or checksum of it can be the damaged one.
    if let (Err(why), Ok(b)) = (&e[0], &e[1]) {
        if ["checksum mismatch", "footer range"].iter().any(|t| why.to_string().contains(t)) && (what.contains("damaged manifest") || state(b).contains("corrupt segment")) { return false }
    }
    // Why data is damaged Rust tells in more words.
    let [a, b] = e.map(|e| if e.is_ok() { "opened" } else { "refused" }.to_string());
    same(what, a, b);
    false
}

/// The keys between which the manifest says that each segment lies.
fn key_ranges(manifest: &[u8]) -> Option<Vec<[Json; 2]>> {
    let m: Json = serde_json::from_slice(manifest).ok()?;
    Some(m["segments"].as_array()?.iter().map(|s| [s["minKey"].clone(), s["maxKey"].clone()]).collect())
}

/// A byte of a file changed, or its end gone.
#[test]
fn damaged_replicas_are_met_alike() {
    let Some(l) = libs() else { return };
    let (mut opened, mut refused) = (0, 0);
    for seed in 0..seeds() {
        let r = &mut Rng::new(seed + 99);
        let dir = room();
        with_lib(l[seed as usize % 2], || {
            let e = open(dir.path()).unwrap();
            for i in 0..12 { step(r, i, e.head_seq()).1(&e); }
        });
        let mut files: Vec<_> = ["objects", "wal", "wal/pending"].iter().flat_map(|d| std::fs::read_dir(dir.path().join(d)).unwrap().map(|f| f.unwrap().path())).filter(|p| p.is_file()).collect();
        files.sort();
        let at = r.pick(&files);
        let mut data = std::fs::read(&at).unwrap();
        if data.is_empty() { continue }
        let (place, was) = (r.below(data.len()), key_ranges(&data));
        if r.one_in(2) { data.truncate(place) } else { data[place] ^= 1 << r.below(8) }
        // A scan in Blood skips a segment by the range of keys that the manifest tells, Rust by its blocks.
        if key_ranges(&data).is_some_and(|now| Some(now) != was) { continue }
        std::fs::write(&at, data).unwrap();
        if both_open(&format!("seed {seed}, damaged {}", at.file_name().unwrap().to_str().unwrap()), dir.path(), seed) { opened += 1 } else { refused += 1 }
    }
    finish();
    eprintln!("{opened} opened, {refused} refused");
    if seeds() >= 200 { assert!(opened > 5 && refused > 5) }
}

/// This test again in a process of its own, with `what` in `SYNCBASE_FFI_CHILD`.
#[cfg(target_os = "linux")]
fn child(test: &str, what: Json) -> std::process::Command {
    let mut c = std::process::Command::new(std::env::current_exe().unwrap());
    c.args(["--exact", test, "--nocapture"]).env("SYNCBASE_FFI_CHILD", what.to_string());
    c
}

#[cfg(target_os = "linux")]
fn as_child() -> Option<Json> { std::env::var("SYNCBASE_FFI_CHILD").ok().map(|s| serde_json::from_str(&s).unwrap()) }

/// A process that writes is killed at any moment: what it was told is saved is there.
#[cfg(target_os = "linux")]
#[test]
fn killed_replicas_are_met_alike() {
    use std::io::{BufRead, BufReader};
    let Some(l) = libs() else { return };
    if let Some(what) = as_child() {
        let r = &mut Rng::new(what["seed"].as_u64().unwrap());
        with_lib(l[what["lib"].as_u64().unwrap() as usize], || {
            let e = open(Path::new(what["dir"].as_str().unwrap())).unwrap();
            for i in 0.. {
                let done = step(r, i, e.head_seq()).1(&e);
                println!("kept {}", json!([e.head_seq(), e.is_complete().unwrap(), e.partition_seqs().unwrap(), done.starts_with("ok")]));
            }
        });
        return;
    }
    let mut seen = 0;
    for seed in 0..seeds().div_ceil(10) {
        let dir = room();
        let mut c = child("replica::killed_replicas_are_met_alike", json!({ "seed": seed + 5, "lib": seed % 2, "dir": dir.path() })).stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::null()).spawn().unwrap();
        let mut lines = BufReader::new(c.stdout.take().unwrap()).lines();
        let kept = |line: String| line.split_once("kept ").map(|(_, s)| serde_json::from_str::<Json>(s).unwrap());
        // Among its first few hundred calls.
        let mut last = Json::Null;
        while let Some(Ok(line)) = lines.next() { if let Some(k) = kept(line) { last = k; seen += 1; if seen % (7 + 13 * seed) == 0 { break } } }
        std::thread::sleep(std::time::Duration::from_micros(seed * 137 % 900));
        c.kill().unwrap();
        for line in lines.map_while(Result::ok) { if let Some(k) = kept(line) { last = k } }
        c.wait().unwrap();
        both_open(&format!("seed {seed}, killed after {last}"), dir.path(), seed);
        // The call it was in may have ended too; the head moves back only with a new bootstrap.
        let copy = room();
        copy_dir(dir.path(), copy.path());
        with_lib(l[1], || assert!(open(copy.path()).is_ok(), "seed {seed}: refused after {last}"));
    }
    finish();
    assert!(seen > 50, "{seen} calls");
}

/// No room on the disk after some bytes of a file: the calls say so alike, and what a later start
/// finds is the same.
#[cfg(target_os = "linux")]
#[test]
fn full_disks_are_met_alike() {
    let Some(l) = libs() else { return };
    #[repr(C)]
    struct Limit(u64, u64);
    unsafe extern "C" {
        fn signal(n: i32, f: usize) -> usize;
        fn getrlimit(what: i32, l: *mut Limit) -> i32;
        fn setrlimit(what: i32, l: *const Limit) -> i32;
    }
    if as_child().is_none() {
        // The limit is of a whole process.
        let out = child("replica::full_disks_are_met_alike", json!({})).output().unwrap();
        assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        return;
    }
    let mut most = Limit(0, 0);
    unsafe { assert!(getrlimit(1, &mut most) == 0); signal(25, 1); }
    let limit = |n: u64| unsafe { assert!(setrlimit(1, &Limit(n.min(most.1), most.1)) == 0) };
    let mut failed = std::collections::BTreeMap::<&str, u32>::new();
    let mut packed = 0;
    for seed in 0..seeds() {
        let r = &mut Rng::new(seed + 33);
        let dirs = [room(), room()];
        let e = [0, 1].map(|k| with_lib(l[k], || open(dirs[k].path()).unwrap()));
        for i in 0..8 { let (_, f) = step(r, i, e[0].head_seq()); f(&e[0]); f(&e[1]); }
        // Manifests are of some hundred bytes.
        let room = r.below(900) as u64;
        for i in 8..14 {
            let (name, f) = step(r, i, e[0].head_seq());
            limit(room);
            let [a, b] = [0, 1].map(|k| f(&e[k]).replace(dirs[k].path().to_str().unwrap(), "DIR"));
            limit(most.0);
            if a.contains("File too large") { *failed.entry(name).or_default() += 1 }
            // LZ4 packs otherwise in Blood: a segment or index may fit in one library alone.
            if a != b && [&a, &b].iter().any(|s| s.contains("File too large") && s.contains("DIR/objects/") && !s.contains("/rep-")) { packed += 1; break }
            same(&format!("seed {seed}, room for {room}, {name}"), a, b);
            same(&format!("seed {seed}, room for {room}, after {name}"), state(&e[0]), state(&e[1]));
        }
        drop(e);
        for k in 0..2 { both_open(&format!("seed {seed}, room for {room}, files of {k}"), dirs[k].path(), seed); }
    }
    finish();
    eprintln!("calls without room: {failed:?}; {packed} for one library alone");
    assert!(packed * 10 <= seeds());
    if seeds() >= 200 { for name in ["replace", "hydrate_slice", "hydrate_rows", "apply_server_batch"] { assert!(failed.contains_key(name), "{name} never ran out of room") } }
}
