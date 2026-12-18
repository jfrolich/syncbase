//! The `examples/linear` view's queries on the engine, natively (RFC 0004 Phase 3b):
//! issues of three teams shaped like `examples/linear/server/seed.ts` (status mix,
//! random fractional `sortKey`, about 1 KB per row), then per team and status the group page
//! (`teamId = T and status = S order by sortKey limit 100`) and its count, in
//! memory and flushed.
//!
//! ```text
//! cargo run --release -p syncbase-core --example linear_profile -- [rows] [reps]
//! LOOP=page|count sample <pid> 8 1 -file out.txt   # repeat one query for `sample`
//! EXPLAIN=1                                        # analyzed plans
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use syncbase_core::live::{LiveTable, SubMode, SubscribeRequest};
use syncbase_core::{
    FieldEntry, FieldValue, MemoryObjectStore, MemoryWalStore, MutationOp, QuerySpec, RowKey,
    RowState, SchemaDescriptor, SyncbaseEngine, Value,
};

const TEAMS: [&str; 3] = ["eng", "des", "plt"];
const STATUSES: [(&str, f64); 6] = [
    ("backlog", 0.3),
    ("todo", 0.18),
    ("in_progress", 0.1),
    ("in_review", 0.05),
    ("done", 0.32),
    ("canceled", 0.05),
];
const VIEW: [&str; 5] = ["in_progress", "in_review", "todo", "backlog", "done"];

/// A random fractional index, as examples/linear's seed writes them (`rankKey`): the integer
/// part `f` and six base-62 digits.
fn rank_key(r: f64) -> String {
    const DIGITS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut n = (r * 62f64.powi(6)) as u64;
    let mut key = *b"f000000";
    for d in key[1..].iter_mut().rev() {
        *d = DIGITS[(n % 62) as usize];
        n /= 62;
    }
    String::from_utf8(key.to_vec()).unwrap()
}

fn schema() -> SchemaDescriptor {
    serde_json::from_str(
        r#"{"models":{"Issue":{"name":"Issue","loadStrategy":"partial","fields":[
        {"name":"identifier","fieldType":"string","indexed":true,"lazy":false},
        {"name":"title","fieldType":"string","indexed":false,"lazy":false,"fullText":true},
        {"name":"body","fieldType":"string","indexed":false,"lazy":false},
        {"name":"status","fieldType":"string","indexed":true,"lazy":false},
        {"name":"priority","fieldType":"number","indexed":false,"lazy":false},
        {"name":"sortKey","fieldType":"string","indexed":true,"lazy":false},
        {"name":"teamId","fieldType":"string","indexed":true,"lazy":false},
        {"name":"assigneeId","fieldType":"string","indexed":true,"lazy":false},
        {"name":"cycleId","fieldType":"string","indexed":true,"lazy":false},
        {"name":"projectId","fieldType":"string","indexed":true,"lazy":false}],
        "indexes":[{"name":"team_status_order","fields":["teamId","status","sortKey"]},
                   {"name":"cycle_status_order","fields":["cycleId","status","sortKey"]},
                   {"name":"project_status_order","fields":["projectId","status","sortKey"]}],
        "allowedSyncGroupPrefixes":["team:"]}}}"#,
    )
    .expect("schema")
}

fn rows(n: usize) -> Vec<(RowKey, RowState)> {
    let mut s: u32 = 20261203;
    let mut rnd = move || {
        s = s.wrapping_mul(1664525).wrapping_add(1013904223);
        s as f64 / 4294967296.0
    };
    (0..n)
        .map(|i| {
            let team = TEAMS[i % 3];
            let mut r = rnd();
            let mut status = "done";
            for (st, w) in STATUSES {
                if r < w {
                    status = st;
                    break;
                }
                r -= w;
            }
            let vals: Vec<(&str, Value)> = vec![
                (
                    "identifier",
                    Value::String(format!("{}-{}", team.to_uppercase(), 1000 + i / 3)),
                ),
                (
                    "title",
                    Value::String(format!("Fix segment compaction {}", i % 97)),
                ),
                ("body", Value::String("x".repeat(800))),
                ("status", Value::String(status.into())),
                ("priority", Value::I64((rnd() * 5.0) as i64)),
                ("sortKey", Value::String(rank_key(rnd()))),
                ("teamId", Value::String(team.into())),
                ("assigneeId", Value::String(format!("u{}", i % 4))),
                (
                    "cycleId",
                    Value::String(if team == "eng" {
                        format!("c{}", i % 5)
                    } else {
                        String::new()
                    }),
                ),
                ("projectId", Value::String(format!("p{}", i % 4))),
            ];
            let fields: BTreeMap<String, FieldEntry> = vals
                .into_iter()
                .map(|(k, v)| {
                    (
                        k.to_string(),
                        FieldEntry {
                            seq: 1,
                            value: FieldValue::Scalar(v),
                        },
                    )
                })
                .collect();
            let row = RowState {
                fields,
                deleted_at: None,
                sync_groups: BTreeSet::from([format!("team:{team}")]),
                updated_seq: 1,
                recreated_seq: 1,
                sync_groups_seq: 1,
                incomplete: false,
                partition: None,
                field_stream_fence: Default::default(),
            };
            (RowKey::new("Issue", format!("bulk-{team}-{i}")), row)
        })
        .collect()
}

fn spec(team: &str, status: &str, limit: Option<usize>) -> QuerySpec {
    let mut v = serde_json::json!({
        "model": "Issue",
        "filter": {"type": "and", "clauses": [
            {"type": "eq", "field": "teamId", "value": {"t": "String", "v": team}},
            {"type": "eq", "field": "status", "value": {"t": "String", "v": status}}
        ]},
    });
    if let Some(l) = limit {
        v["sort"] = serde_json::json!([{"field": "sortKey", "direction": "asc"}]);
        v["limit"] = serde_json::json!(l);
    }
    serde_json::from_value(v).unwrap()
}

fn time_us(reps: usize, mut f: impl FnMut(usize)) -> (f64, f64) {
    for i in 0..reps.min(10) {
        f(i);
    }
    let mut v: Vec<f64> = (0..reps)
        .map(|i| {
            let t = Instant::now();
            f(i);
            t.elapsed().as_secs_f64() * 1e6
        })
        .collect();
    v.sort_by(f64::total_cmp);
    (v[reps / 2], v[(reps * 95 / 100).min(reps - 1)])
}

fn report(
    label: &str,
    engine: &mut SyncbaseEngine<MemoryObjectStore, MemoryWalStore>,
    reps: usize,
) {
    let combos: Vec<(&str, &str)> = TEAMS
        .iter()
        .flat_map(|t| VIEW.iter().map(move |s| (*t, *s)))
        .collect();
    let (p50, p95) = time_us(reps, |i| {
        let (t, s) = combos[i % combos.len()];
        engine.view().query(&spec(t, s, Some(100)), None).unwrap();
    });
    println!(
        "{label}: group page (team+status, sortKey, limit 100) p50 {p50:.0} us p95 {p95:.0} us"
    );
    let (p50, p95) = time_us(reps, |i| {
        let (t, s) = combos[i % combos.len()];
        engine.view().count_query(&spec(t, s, None), None).unwrap();
    });
    println!("{label}: group count p50 {p50:.0} us p95 {p95:.0} us");
    for st in VIEW {
        let (p50, p95) = time_us(reps / 4 + 1, |i| {
            engine
                .view()
                .query(&spec(TEAMS[i % 3], st, Some(100)), None)
                .unwrap();
        });
        println!("{label}:   page {st}: p50 {p50:.0} us p95 {p95:.0} us");
    }
    if std::env::var_os("EXPLAIN").is_some() {
        println!(
            "{}",
            engine
                .view()
                .explain(&spec("eng", "in_progress", Some(100)), None, true)
                .unwrap()
                .format_text()
        );
        println!(
            "{}",
            engine
                .view()
                .explain(&spec("eng", "done", Some(100)), None, true)
                .unwrap()
                .format_text()
        );
    }
    if let Ok(which) = std::env::var("LOOP") {
        eprintln!("looping {which} (pid {})", std::process::id());
        let t = Instant::now();
        let mut i = 0;
        while t.elapsed().as_secs() < 12 {
            let (tm, s) = combos[i % combos.len()];
            if which == "count" {
                engine.view().count_query(&spec(tm, s, None), None).unwrap();
            } else {
                engine.view().query(&spec(tm, s, Some(100)), None).unwrap();
            }
            i += 1;
        }
    }
}

/// A tab showing a team's list view (page and count per status), and another tab showing
/// another team's: a status change of one issue (a patch, as `moveIssueStatus` expands),
/// then each tab's update, timed.
fn live_report(
    label: &str,
    engine: &mut SyncbaseEngine<MemoryObjectStore, MemoryWalStore>,
    reps: usize,
) {
    let schema = schema();
    let mut live = LiveTable::new();
    let mut sub = 1;
    for (tab, team) in [(1u32, "eng"), (2u32, "des")] {
        live.connect(tab);
        for st in VIEW {
            for (mode, limit) in [(SubMode::Rows, Some(100)), (SubMode::Count, None)] {
                let req = SubscribeRequest {
                    sub_id: sub,
                    spec: spec(team, st, limit),
                    mode,
                    overlay: None,
                    confirmed: false,
                    ids: Vec::new(),
                    sync_filter: None,
                };
                live.subscribe(tab, req, &schema).unwrap();
                sub += 1;
            }
        }
        let t = Instant::now();
        live.take_update(engine, tab).unwrap();
        println!(
            "{label}: live: first answer of a 10-subscription view {:.2} ms",
            t.elapsed().as_secs_f64() * 1e3
        );
    }
    // In-progress issues of team eng, from the first page.
    let page = engine
        .view()
        .query(&spec("eng", "in_progress", Some(100)), None)
        .unwrap();
    let ids: Vec<String> = page.hits.iter().map(|h| h.id.clone()).collect();
    let mut mutate = Vec::new();
    let mut take1 = Vec::new();
    let mut take2 = Vec::new();
    let mut seq = 0u64;
    for i in 0..reps {
        let id = &ids[i % ids.len()];
        for status in ["backlog", "in_progress"] {
            seq += 1;
            let op = MutationOp::Patch {
                model: "Issue".into(),
                id: id.clone(),
                fields: [("status".to_string(), Value::String(status.into()))]
                    .into_iter()
                    .collect(),
                sync_groups: None,
            };
            let t = Instant::now();
            let r = live.mutate(engine, 1, seq, &format!("{label}-w{seq}"), op, None);
            assert!(r.is_some(), "write not applied");
            mutate.push(t.elapsed().as_secs_f64() * 1e3);
            let t = Instant::now();
            live.take_update(engine, 1).unwrap();
            take1.push(t.elapsed().as_secs_f64() * 1e3);
            let t = Instant::now();
            live.take_update(engine, 2).unwrap();
            take2.push(t.elapsed().as_secs_f64() * 1e3);
        }
    }
    let q = |v: &mut Vec<f64>| {
        v.sort_by(f64::total_cmp);
        (v[v.len() / 2], v[(v.len() * 95 / 100).min(v.len() - 1)])
    };
    let (a, b) = q(&mut mutate);
    let (c, d) = q(&mut take1);
    let (e2, f) = q(&mut take2);
    println!("{label}: live: status change mutate p50 {a:.2} p95 {b:.2} ms; writer's update p50 {c:.2} p95 {d:.2} ms; other team's tab p50 {e2:.2} p95 {f:.2} ms");
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let n: usize = args.get(1).map(|s| s.parse().unwrap()).unwrap_or(50_000);
    let reps: usize = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(200);
    let data = rows(n);
    let mut engine =
        SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let t = Instant::now();
    // FILES=n: flush every n-th of the rows into its own L0 file (as a host's bootstrap in pages).
    let files: usize = std::env::var("FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    for (i, chunk) in data.chunks(5000).enumerate() {
        engine.hydrate_rows(chunk, None).unwrap();
        if files > 1 && (i + 1) % (n / 5000 / files).max(1) == 0 {
            engine.flush_l0().unwrap();
        }
    }
    println!(
        "loaded {n} rows in {:.0} ms",
        t.elapsed().as_secs_f64() * 1e3
    );
    if std::env::var("AT").as_deref() != Ok("flushed") {
        report("memtable", &mut engine, reps);
        live_report("memtable", &mut engine, reps);
    }
    let t = Instant::now();
    engine.flush_l0().unwrap();
    println!("flushL0 {:.0} ms", t.elapsed().as_secs_f64() * 1e3);
    // BLOCK_CACHE=bytes: the decoded-block cache's budget for the flushed reads (0: every read cold).
    if let Some(b) = std::env::var("BLOCK_CACHE").ok().and_then(|v| v.parse().ok()) {
        engine.set_block_cache_bytes(b);
    }
    report("flushed", &mut engine, reps);
    live_report("flushed", &mut engine, reps);
}
