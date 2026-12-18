//! Native twin of `benchmarks/engine` (same synthetic issues, same LCG), for
//! profiling the engine without the WASM boundary:
//!
//! ```text
//! cargo run --release -p syncbase-core --example engine_profile -- [rows] [loops] [hydrate|batch]
//! sample <pid> 8 1 -file out.txt   # macOS call tree while a loop runs
//! ```
//!
//! Each loop loads `rows` rows into a fresh in-memory engine (5,000 per
//! `hydrate_rows` or `apply_server_batch` call), then times point reads,
//! a 2,500-match count and list, `evict_rows` of 5,000 loaded rows,
//! `flush_l0`, reads of flushed rows, and `evict_rows` of 5,000 flushed rows. With `LOAD_ONLY=1` each loop only loads; `EVICT_ONLY=1` loads, then
//! evicts and reloads 5,000 rows 20 times. `EXPLAIN=1` prints the analyzed
//! plans of the full-text, list and sorted queries; `SCAN_LOOP=<n>` repeats
//! the flushed queries `n` times (`QUERY=count|list|sorted|text|scan` picks
//! one) to attach `sample`, after the flush or, with `SCAN_AT=loaded`, before it; `PATCHES=<n>` sets the number of optimistic
//! patches applied before the flush (2,000, as `benchmarks/engine`).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use syncbase_core::{
    CommittedEvent, FieldEntry, FieldValue, MemoryObjectStore, MemoryWalStore, MutationOp,
    QuerySpec, RowKey, RowState, SchemaDescriptor, ServerBatch, SyncbaseEngine, Value,
};

const BATCH: usize = 5000;
const STATUSES: [&str; 5] = ["todo", "doing", "done", "canceled", "backlog"];

fn schema() -> SchemaDescriptor {
    serde_json::from_str(
        r#"{"models":{"Issue":{"name":"Issue","loadStrategy":"instant","fields":[
        {"name":"title","fieldType":"string","indexed":false,"lazy":false,"fullText":true},
        {"name":"body","fieldType":"string","indexed":false,"lazy":false},
        {"name":"teamId","fieldType":"string","indexed":true,"lazy":false},
        {"name":"status","fieldType":"string","indexed":true,"lazy":false},
        {"name":"priority","fieldType":"number","indexed":true,"lazy":false},
        {"name":"assigneeId","fieldType":"string","indexed":true,"lazy":false}],
        "indexes":[{"name":"team_status","fields":["teamId","status"]}],
        "allowedSyncGroupPrefixes":["team:"]}}}"#,
    )
    .expect("schema")
}

/// Field values of row `i` in the order the TypeScript generator draws them.
fn values(rows: usize) -> Vec<Vec<(&'static str, Value)>> {
    let words: Vec<String> = (0..4000u32)
        .map(|i| format!("w{}{}", radix36(i), "x".repeat((i % 7) as usize)))
        .collect();
    let mut s: u32 = 42;
    let mut rnd = move || {
        s = s.wrapping_mul(1664525).wrapping_add(1013904223);
        s as f64 / 4294967296.0
    };
    let mut pick = |n: usize| {
        let mut o = String::new();
        for i in 0..n {
            if i > 0 {
                o.push(' ');
            }
            let (a, b) = (rnd(), rnd());
            o.push_str(&words[(a * b * words.len() as f64) as usize]);
        }
        o
    };
    (0..rows)
        .map(|i| {
            let title = pick(8);
            let body = pick(60);
            vec![
                ("title", Value::String(title)),
                ("body", Value::String(body)),
                ("teamId", Value::String(format!("t{}", i % 20))),
                ("status", Value::String(STATUSES[i % 5].to_string())),
                ("priority", Value::I64((i % 5) as i64)),
                ("assigneeId", Value::String(format!("u{}", i % 200))),
            ]
        })
        .collect()
}

fn radix36(mut n: u32) -> String {
    if n == 0 {
        return "0".into();
    }
    let mut d = Vec::new();
    while n > 0 {
        d.push(std::char::from_digit(n % 36, 36).unwrap());
        n /= 36;
    }
    d.iter().rev().collect()
}

fn id_of(i: usize) -> String {
    format!("i{i:07}")
}

fn snapshot_row(i: usize, v: &[(&'static str, Value)]) -> (RowKey, RowState) {
    let fields: BTreeMap<String, FieldEntry> = v
        .iter()
        .map(|(k, val)| {
            (
                k.to_string(),
                FieldEntry {
                    seq: 1,
                    value: FieldValue::Scalar(val.clone()),
                },
            )
        })
        .collect();
    let team = format!("team:t{}", i % 20);
    let row = RowState {
        fields,
        deleted_at: None,
        sync_groups: BTreeSet::from([team]),
        updated_seq: 1,
        recreated_seq: 1,
        sync_groups_seq: 1,
        incomplete: false,
        partition: None,
        field_stream_fence: Default::default(),
    };
    (RowKey::new("Issue", id_of(i)), row)
}

fn put_event(i: usize, v: &[(&'static str, Value)]) -> CommittedEvent {
    let op = MutationOp::Put {
        model: "Issue".into(),
        id: id_of(i),
        fields: v
            .iter()
            .map(|(k, val)| (k.to_string(), val.clone()))
            .collect(),
        sync_groups: vec![format!("team:t{}", i % 20)],
    };
    CommittedEvent::new(i as u64 + 1, None, op)
}

fn per_call_us(n: usize, mut f: impl FnMut(usize)) -> f64 {
    let t = Instant::now();
    for i in 0..n {
        f(i);
    }
    t.elapsed().as_secs_f64() * 1e6 / n as f64
}

/// Median of `n` timed calls after `n.min(20)` warm-up calls, in microseconds.
fn median_us(n: usize, mut f: impl FnMut(usize)) -> f64 {
    for i in 0..n.min(20) {
        f(i);
    }
    let mut v: Vec<f64> = (0..n)
        .map(|i| {
            let t = Instant::now();
            f(i);
            t.elapsed().as_secs_f64() * 1e6
        })
        .collect();
    v.sort_by(f64::total_cmp);
    v[n / 2]
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let rows: usize = args.get(1).map(|s| s.parse().unwrap()).unwrap_or(50_000);
    let loops: usize = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(1);
    let mode = args.get(3).map(String::as_str).unwrap_or("hydrate");
    let vals = values(rows);
    // `benchmarks/engine`'s team queries: `t0`, `t5`, `t10`, `t15` in turn.
    let team_spec = |i: usize, sorted: bool, limit: Option<usize>| -> QuerySpec {
        let mut v = serde_json::json!({
            "model": "Issue",
            "filter": {"type": "eq", "field": "teamId", "value": {"t": "String", "v": format!("t{}", (i % 4) * 5)}},
        });
        if sorted {
            v["sort"] = serde_json::json!([{"field": "priority", "direction": "desc"}]);
        }
        if let Some(l) = limit {
            v["limit"] = serde_json::json!(l);
        }
        serde_json::from_value(v).unwrap()
    };
    let ids: Vec<String> = (0..5000).map(|i| id_of((i * 7919 + 13) % rows)).collect();
    // `benchmarks/engine`'s `fullTextTop20`: `WORDS[(i * 13) % 300]`.
    let text_spec = |i: usize| -> QuerySpec {
        let w = (i * 13) % 300;
        let word = format!("w{}{}", radix36(w as u32), "x".repeat(w % 7));
        serde_json::from_value(serde_json::json!({
            "model": "Issue",
            "filter": {"type": "text", "field": "title", "query": word},
            "sort": [{"field": "_score", "direction": "desc"}],
            "limit": 20
        }))
        .unwrap()
    };

    for l in 0..loops {
        let mut engine =
            SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();
        let t = Instant::now();
        for b in (0..rows).step_by(BATCH) {
            let end = (b + BATCH).min(rows);
            if mode == "batch" {
                let events: Vec<CommittedEvent> =
                    (b..end).map(|i| put_event(i, &vals[i])).collect();
                let batch = ServerBatch {
                    events,
                    rejected: Vec::new(),
                    head_seq: end as u64,
                    ..Default::default()
                };
                engine.apply_server_batch(&batch).unwrap();
            } else {
                let batch: Vec<(RowKey, RowState)> =
                    (b..end).map(|i| snapshot_row(i, &vals[i])).collect();
                engine.hydrate_rows(&batch, Some(rows as u64)).unwrap();
            }
        }
        let load_ms = t.elapsed().as_secs_f64() * 1e3;
        if std::env::var_os("EVICT_ONLY").is_some() {
            // Evict and reload 5,000 memtable rows over and over (for `sample`).
            let keys: Vec<RowKey> = (0..5000)
                .map(|i| RowKey::new("Issue", id_of((i * 10 + 3) % rows)))
                .collect();
            let back: Vec<(RowKey, RowState)> = (0..5000)
                .map(|i| snapshot_row((i * 10 + 3) % rows, &vals[(i * 10 + 3) % rows]))
                .collect();
            for _ in 0..20 {
                let t = Instant::now();
                engine.evict_rows(&keys).unwrap();
                let ms = t.elapsed().as_secs_f64() * 1e3;
                engine.hydrate_rows(&back, None).unwrap();
                println!("evict 5000 loaded rows {ms:.1} ms");
            }
            continue;
        }
        if std::env::var_os("LOAD_ONLY").is_some() {
            println!("loop {l} ({mode}, {rows} rows): load {load_ms:.0} ms");
            continue;
        }
        let reads = |engine: &SyncbaseEngine<MemoryObjectStore, MemoryWalStore>| {
            let cold = per_call_us(ids.len(), |i| {
                engine.get("Issue", &ids[i]).unwrap();
            });
            let warm = per_call_us(20_000, |i| {
                engine.get("Issue", &ids[i % ids.len()]).unwrap();
            });
            let mut n = 0;
            let count_us = median_us(40, |i| {
                n = engine.view().count_query(&team_spec(i, false, None), None).unwrap();
            });
            let list_us = median_us(40, |i| {
                engine.view().query(&team_spec(i, false, Some(50)), None).unwrap();
            });
            let sorted_us = median_us(40, |i| {
                engine.view().query(&team_spec(i, true, Some(50)), None).unwrap();
            });
            let text_us = median_us(100, |i| {
                engine.view().query(&text_spec(i), None).unwrap();
            });
            let scan_us = median_us(20, |i| {
                let team = format!("t{}", (i % 4) * 5);
                engine.view().scan_index("Issue", "teamId", &team, None).unwrap();
            });
            if std::env::var("EXPLAIN").is_ok() {
                println!("{}", engine.view().explain(&text_spec(1), None, true).unwrap().format_text());
                println!("{}", engine.view().explain(&team_spec(1, false, Some(50)), None, true).unwrap().format_text());
                println!("{}", engine.view().explain(&team_spec(1, true, Some(50)), None, true).unwrap().format_text());
            }
            format!("get first {cold:.1} us, repeated {warm:.1} us, count {n} {count_us:.0} us, list 50 {list_us:.0} us, sorted 50 {sorted_us:.0} us, full text top 20 {text_us:.0} us, scanIndex {scan_us:.0} us")
        };
        let loaded = reads(&engine);
        let profile_loop = |engine: &SyncbaseEngine<MemoryObjectStore, MemoryWalStore>| {
            if let Ok(n) = std::env::var("SCAN_LOOP") {
                // Profiling aid: repeat one flushed query (`QUERY`: count, list,
                // sorted, text or scan; all of them by default).
                let which = std::env::var("QUERY").unwrap_or_default();
                let on = |q: &str| which.is_empty() || which == q;
                for i in 0..n.parse::<usize>().unwrap() {
                    if on("scan") {
                        let team = format!("t{}", (i % 4) * 5);
                        engine.view().scan_index("Issue", "teamId", &team, None).unwrap();
                    }
                    if on("text") {
                        engine.view().query(&text_spec(i), None).unwrap();
                    }
                    if on("count") {
                        engine.view().count_query(&team_spec(i, false, None), None).unwrap();
                    }
                    if on("list") {
                        engine.view().query(&team_spec(i, false, Some(50)), None).unwrap();
                    }
                    if on("sorted") {
                        engine.view().query(&team_spec(i, true, Some(50)), None).unwrap();
                    }
                }
            }
        };
        if std::env::var("SCAN_AT").as_deref() == Ok("loaded") {
            profile_loop(&engine);
        }
        // `benchmarks/engine`'s optimistic patches: 2,000 rows in the
        // default overlay, still there when the flushed rows are read.
        let patches = std::env::var("PATCHES").map_or(2000, |v| v.parse().unwrap());
        for i in 0..patches {
            let op = MutationOp::Patch {
                model: "Issue".into(),
                id: id_of((i * 31) % rows),
                fields: BTreeMap::from([(
                    "status".to_string(),
                    Value::String(STATUSES[(i + 1) % 5].to_string()),
                )]),
                sync_groups: None,
            };
            engine.apply_local(format!("c{i}"), op).unwrap();
        }
        let evict: Vec<RowKey> = (0..5000)
            .map(|i| RowKey::new("Issue", id_of((i * 10 + 3) % rows)))
            .collect();
        let t = Instant::now();
        engine.evict_rows(&evict).unwrap();
        let evict_mem_ms = t.elapsed().as_secs_f64() * 1e3;
        let t = Instant::now();
        profile_flush(&mut engine);
        let flush_ms = t.elapsed().as_secs_f64() * 1e3;
        let flushed = reads(&engine);
        if std::env::var("SCAN_AT").as_deref() != Ok("loaded") {
            profile_loop(&engine);
        }
        let evict: Vec<RowKey> = (0..5000)
            .map(|i| RowKey::new("Issue", id_of(i * 10 % rows)))
            .collect();
        let t = Instant::now();
        profile_evict_flushed(&mut engine, &evict);
        let evict_ms = t.elapsed().as_secs_f64() * 1e3;
        println!(
            "loop {l} ({mode}, {rows} rows): load {load_ms:.0} ms\n  loaded: {loaded}\n  evict 5000 loaded rows {evict_mem_ms:.1} ms\n  flush_l0 {flush_ms:.0} ms\n  flushed: {flushed}\n  evict 5000 flushed rows {evict_ms:.1} ms"
        );
    }
}

/// `flush_l0`, a frame of its own for `sample`.
#[inline(never)]
fn profile_flush(engine: &mut SyncbaseEngine<MemoryObjectStore, MemoryWalStore>) {
    engine.flush_l0().unwrap();
}

/// `evict_rows` of flushed rows, a frame of its own for `sample`.
#[inline(never)]
fn profile_evict_flushed(engine: &mut SyncbaseEngine<MemoryObjectStore, MemoryWalStore>, keys: &[RowKey]) {
    engine.evict_rows(keys).unwrap();
}
