//! Step lengths of the engine's jobs (RFC 0004 section 10.3 and 10.8): a 50k-row flush and an
//! eviction of 5,000 flushed rows stepped with a timed budget (3 ms by default), each step
//! timed with the job's phase before and after it, so a unit that overshoots the budget shows
//! by phase.
//!
//! ```text
//! cargo run --release -p syncbase-core --example job_steps -- [rows] [budget_ms]
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use syncbase_core::live::{LiveTable, SubMode, SubscribeRequest};
use syncbase_core::{
    FieldEntry, FieldValue, JobRequest, JobStep, MemoryObjectStore, MemoryWalStore, RowKey,
    RowState, SchemaDescriptor, StepBudget, SyncbaseEngine, Value,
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

fn steps(
    label: &str,
    engine: &mut SyncbaseEngine<MemoryObjectStore, MemoryWalStore>,
    live: &mut LiveTable,
    budget_ms: f64,
) {
    let mut by_phase: BTreeMap<String, (usize, f64, f64)> = BTreeMap::new();
    let mut worst: Vec<(f64, String)> = Vec::new();
    let t_job = Instant::now();
    loop {
        let before = engine.job_phase().unwrap_or("-");
        let start = Instant::now();
        let expired = move || start.elapsed().as_secs_f64() * 1e3 >= budget_ms;
        let mut budget = StepBudget::timed(&expired);
        let step = live.step_job(engine, &mut budget).unwrap();
        let ms = start.elapsed().as_secs_f64() * 1e3;
        let after = engine.job_phase().unwrap_or("done");
        let name = if before == after {
            before.to_string()
        } else {
            format!("{before} -> {after}")
        };
        let e = by_phase.entry(name.clone()).or_default();
        e.0 += 1;
        e.1 += ms;
        e.2 = e.2.max(ms);
        worst.push((ms, name));
        if !matches!(step, JobStep::Running(_)) {
            break;
        }
    }
    println!(
        "{label}: {:.0} ms in {} steps",
        t_job.elapsed().as_secs_f64() * 1e3,
        worst.len()
    );
    for (name, (n, sum, max)) in &by_phase {
        println!("  {name:<32} steps {n:>5}  total {sum:>8.1} ms  longest {max:>6.2} ms");
    }
    worst.sort_by(|a, b| b.0.total_cmp(&a.0));
    for (ms, name) in worst.iter().take(8) {
        println!("  long step {ms:>6.2} ms  {name}");
    }
}

fn row(i: usize, rnd: &mut impl FnMut() -> f64) -> (RowKey, RowState) {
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
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let n: usize = args.get(1).map(|s| s.parse().unwrap()).unwrap_or(50_000);
    let budget_ms: f64 = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(3.0);
    let mut s: u32 = 20261203;
    let mut rnd = move || {
        s = s.wrapping_mul(1664525).wrapping_add(1013904223);
        s as f64 / 4294967296.0
    };
    let data: Vec<_> = (0..n).map(|i| row(i, &mut rnd)).collect();
    let mut engine =
        SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    for chunk in data.chunks(5000) {
        engine.hydrate_rows(chunk, None).unwrap();
    }
    // A tab showing one team's list: a 100-row page of each status (the linear example's view).
    let mut live = LiveTable::new();
    live.connect(1);
    let schema = schema();
    for (i, status) in VIEW.iter().enumerate() {
        let spec = serde_json::from_value(serde_json::json!({
            "model": "Issue",
            "filter": {"type": "and", "clauses": [
                {"type": "eq", "field": "teamId", "value": {"t": "String", "v": "eng"}},
                {"type": "eq", "field": "status", "value": {"t": "String", "v": status}}
            ]},
            "sort": [{"field": "sortKey", "direction": "asc"}],
            "limit": 100,
        }))
        .unwrap();
        let req = SubscribeRequest {
            sub_id: i as u32 + 1,
            spec,
            mode: SubMode::Rows,
            overlay: None,
            confirmed: false,
            ids: Vec::new(),
            sync_filter: None,
        };
        live.subscribe(1, req, &schema).unwrap();
    }
    live.take_update(&engine, 1).unwrap();
    assert!(engine.start_job(JobRequest::Flush).unwrap());
    steps(
        &format!("flushL0 of {n} rows"),
        &mut engine,
        &mut live,
        budget_ms,
    );
    live.take_update(&engine, 1).unwrap();
    let keys: BTreeSet<RowKey> = data
        .iter()
        .step_by((n / 5000).max(1))
        .take(5000)
        .map(|(k, _)| k.clone())
        .collect();
    assert!(engine
        .start_job(JobRequest::Evict {
            keys,
            allowed_groups: None
        })
        .unwrap());
    steps(
        "eviction of 5,000 flushed rows",
        &mut engine,
        &mut live,
        budget_ms,
    );
}
