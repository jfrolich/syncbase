//! Where the engine's memory goes at 50k rows (RFC 0004 section 10.8): the rows of
//! `linear_profile` (three teams, about 1 KB per row) loaded team by team as an engine host
//! loads slices (64-row slices, a flush every 2,560 rows, the jobs the engine says are due),
//! with a counting allocator: bytes live and the peak after each team, and the object
//! store's bytes (segments and index files the browser engine keeps in memory).
//!
//! ```text
//! cargo run --release -p syncbase-core --example memory_profile -- [rows]
//! ```

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use std::collections::{BTreeMap, BTreeSet};

use syncbase_core::{
    FieldEntry, FieldValue, JobRequest, MemoryObjectStore, MemoryWalStore, ObjectStore, RowKey,
    RowState, SchemaDescriptor, SyncbaseEngine, Value,
};

// The rows of `linear_profile` (copied: examples cannot share a module).
const TEAMS: [&str; 3] = ["eng", "des", "plt"];
const STATUSES: [(&str, f64); 6] = [
    ("backlog", 0.3),
    ("todo", 0.18),
    ("in_progress", 0.1),
    ("in_review", 0.05),
    ("done", 0.32),
    ("canceled", 0.05),
];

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

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            let now = LIVE.fetch_add(l.size(), Ordering::Relaxed) + l.size();
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        LIVE.fetch_sub(l.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static A: Counting = Counting;

fn mb(b: usize) -> f64 {
    b as f64 / 1e6
}

fn objects_bytes(e: &SyncbaseEngine<MemoryObjectStore, MemoryWalStore>) -> (usize, usize) {
    let keys = e.objects().list_prefix("").unwrap();
    let mut seg = 0;
    let mut idx = 0;
    for k in &keys {
        let n = e.objects().len(k).unwrap() as usize;
        if k.contains("idx") {
            idx += n;
        } else {
            seg += n;
        }
    }
    (seg, idx)
}

fn main() {
    let n: usize = std::env::args()
        .nth(1)
        .map(|s| s.parse().unwrap())
        .unwrap_or(50_000);
    let data = rows(n);
    let base = LIVE.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    let mut e =
        SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    // FLUSH_EVERY=n: rows between flushes (the host flushes every 40 writes: 2,560 rows).
    let flush_every: usize = std::env::var("FLUSH_EVERY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2560);
    for team in ["eng", "des", "plt"] {
        let rows: Vec<_> = data.iter().filter(|(_, r)| matches!(r.fields.get("teamId").map(|f| &f.value), Some(syncbase_core::FieldValue::Scalar(syncbase_core::Value::String(t))) if t == team)).cloned().collect();
        let base_team = LIVE.load(Ordering::Relaxed);
        let mut peak_mem = 0;
        let mut since = 0;
        for chunk in rows.chunks(64) {
            e.hydrate_rows(chunk, None).unwrap();
            since += chunk.len();
            if since >= flush_every {
                since = 0;
                peak_mem = peak_mem.max(LIVE.load(Ordering::Relaxed));
                e.run_job(JobRequest::Flush, None).unwrap();
                while let Some(job) = e.due_job() {
                    e.run_job(job, None).unwrap();
                }
            }
        }
        // The rows vector of this team is not the engine's.
        let rows_bytes = LIVE.load(Ordering::Relaxed).saturating_sub(base_team);
        drop(rows);
        let _ = rows_bytes;
        e.run_job(JobRequest::Flush, None).unwrap();
        while let Some(job) = e.due_job() {
            e.run_job(job, None).unwrap();
        }
        let (seg, idx) = objects_bytes(&e);
        println!(
            "after {team}: live {:.1} MB, peak {:.1} MB, before a flush {:.1} MB; objects: segments {:.1} MB, index files {:.1} MB; {} segments",
            mb(LIVE.load(Ordering::Relaxed) - base),
            mb(PEAK.load(Ordering::Relaxed) - base),
            mb(peak_mem.saturating_sub(base)),
            mb(seg),
            mb(idx),
            e.manifest().segments.len(),
        );
    }
    let s = e.block_cache_stats();
    println!("block cache: {s:?}");
}
