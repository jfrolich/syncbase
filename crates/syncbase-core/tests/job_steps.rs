//! Steps of the engine's jobs under a timed budget (RFC 0004 sections 10.3
//! and 10.8): the fixed units at the end of a flush run in steps of their
//! own, and a flush keeps the blocks of the rows tabs show warm.

use std::collections::{BTreeMap, BTreeSet};

use syncbase_core::live::{LiveTable, SubMode, SubscribeRequest};
use syncbase_core::{
    CacheRole, FieldEntry, FieldValue, JobRequest, JobStep, MemoryObjectStore, MemoryWalStore,
    QuerySpec, RowKey, RowState, SchemaDescriptor, StepBudget, SyncbaseEngine, Value,
};

type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

fn schema() -> SchemaDescriptor {
    serde_json::from_str(
        r#"{"models":{"Issue":{"name":"Issue","loadStrategy":"partial","fields":[
        {"name":"identifier","fieldType":"string","indexed":true,"lazy":false},
        {"name":"title","fieldType":"string","indexed":false,"lazy":false,"fullText":true},
        {"name":"status","fieldType":"string","indexed":true,"lazy":false},
        {"name":"sortOrder","fieldType":"number","indexed":true,"lazy":false},
        {"name":"teamId","fieldType":"string","indexed":true,"lazy":false}],
        "indexes":[{"name":"team_status_order","fields":["teamId","status","sortOrder"]}],
        "allowedSyncGroupPrefixes":["team:"]}}}"#,
    )
    .expect("schema")
}

fn rows(n: usize) -> Vec<(RowKey, RowState)> {
    (0..n)
        .map(|i| {
            let team = ["eng", "des", "plt"][i % 3];
            let fields: BTreeMap<String, FieldEntry> = [
                ("identifier", Value::String(format!("{team}-{i}"))),
                (
                    "title",
                    Value::String(format!("Fix segment compaction {}", i % 97)),
                ),
                (
                    "status",
                    Value::String(["todo", "backlog", "done"][i % 7 % 3].into()),
                ),
                ("sortOrder", Value::I64(((i * 7919) % 100_003) as i64)),
                ("teamId", Value::String(team.into())),
            ]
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
            (RowKey::new("Issue", format!("i{i:06}")), row)
        })
        .collect()
}

fn engine_with(n: usize) -> Engine {
    let mut e =
        SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    for chunk in rows(n).chunks(2000) {
        e.hydrate_rows(chunk, None).unwrap();
    }
    e
}

fn page_spec(team: &str) -> QuerySpec {
    serde_json::from_value(serde_json::json!({
        "model": "Issue",
        "filter": {"type": "and", "clauses": [
            {"type": "eq", "field": "teamId", "value": {"t": "String", "v": team}},
            {"type": "eq", "field": "status", "value": {"t": "String", "v": "todo"}}
        ]},
        "sort": [{"field": "sortOrder", "direction": "asc"}],
        "limit": 50,
    }))
    .unwrap()
}

/// Phases each step of a flush started and ended in, with a timed budget
/// whose clock never runs out (so only the job's own rules end a step).
fn flush_steps(e: &mut Engine) -> Vec<(String, String)> {
    assert!(e.start_job(JobRequest::Flush).unwrap());
    job_steps(e)
}

fn job_steps(e: &mut Engine) -> Vec<(String, String)> {
    let never = || false;
    let mut out = Vec::new();
    loop {
        let from = e.job_phase().unwrap_or("-").to_string();
        let mut budget = StepBudget::timed(&never);
        let step = e.step_job(&mut budget).unwrap();
        out.push((from, e.job_phase().unwrap_or("done").to_string()));
        if !matches!(step, JobStep::Running(_)) {
            return out;
        }
    }
}

/// The index file's end, the segment's seal and the publish each took a whole
/// step after a step's worth of other work: a flush's last step in WASM was 6
/// ms against a 3 ms budget (worst query wait 9.5 to 12.5 ms during a flush).
#[test]
fn a_flush_finishes_its_file_seals_and_publishes_in_steps_of_their_own() {
    let mut e = engine_with(1200);
    let steps = flush_steps(&mut e);
    // The rows and the file's lists run until the (never expiring) clock or the
    // phase ends; each fixed unit then starts a step of its own.
    let ends: Vec<String> = steps.iter().map(|(a, b)| format!("{a}->{b}")).collect();
    assert!(
        ends.contains(&"flush.file->flush.file".to_string())
            || ends.contains(&"flush.rows->flush.file".to_string()),
        "{ends:?}"
    );
    assert_eq!(
        ends.last().map(String::as_str),
        Some("flush.publish->done"),
        "{ends:?}"
    );
    for (from, to) in &steps {
        assert!(
            !(from.as_str() == "flush.file" && to.as_str() == "done"),
            "a step ran the file's end, the seal and the publish together: {ends:?}"
        );
    }
}

/// The first re-run of a view after a flush published read its page from
/// cold blocks of the new segment (5 to 6 ms in WASM for 100 rows); the rows
/// the view shows are warm now.
#[test]
fn a_flush_keeps_the_blocks_of_the_rows_tabs_show_warm() {
    let mut e = engine_with(3000);
    let schema = schema();
    let mut live = LiveTable::new();
    live.connect(1);
    live.subscribe(
        1,
        SubscribeRequest {
            sub_id: 1,
            spec: page_spec("eng"),
            mode: SubMode::Rows,
            overlay: None,
            confirmed: false,
            ids: Vec::new(),
            sync_filter: None,
        },
        &schema,
    )
    .unwrap();
    live.take_update(&e, 1).unwrap();
    assert!(e.start_job(JobRequest::Flush).unwrap());
    let never = || false;
    loop {
        let mut budget = StepBudget::timed(&never);
        if !matches!(
            live.step_job(&mut e, &mut budget).unwrap(),
            JobStep::Running(_)
        ) {
            break;
        }
    }
    let before = e.block_cache_stats().role(CacheRole::Main);
    let page = e.view().query(&page_spec("eng"), None).unwrap();
    assert_eq!(page.hits.len(), 50);
    let after = e.block_cache_stats().role(CacheRole::Main);
    assert_eq!(
        after.misses, before.misses,
        "the page's rows read a cold block"
    );
    assert!(after.hits > before.hits);
    // Another team's page was not on screen: its blocks are cold.
    e.view().query(&page_spec("des"), None).unwrap();
    assert!(e.block_cache_stats().role(CacheRole::Main).misses > after.misses);
}

/// An eviction sealed the rewrite of a segment after a step's worth of rows
/// in the same step (4.6 ms against a 3 ms budget in WASM): the seal starts a
/// step of its own.
#[test]
fn an_eviction_seals_a_rewritten_segment_in_a_step_of_its_own() {
    let mut e = engine_with(1200);
    flush_steps(&mut e);
    let keys = rows(1200).into_iter().step_by(10).map(|(k, _)| k).collect();
    assert!(e
        .start_job(JobRequest::Evict {
            keys,
            allowed_groups: None
        })
        .unwrap());
    let steps = job_steps(&mut e);
    let ends: Vec<String> = steps.iter().map(|(a, b)| format!("{a}->{b}")).collect();
    assert_eq!(
        ends.first().map(String::as_str),
        Some("evict.scan->evict.scan"),
        "{ends:?}"
    );
    assert_eq!(
        ends.last().map(String::as_str),
        Some("evict.publish->done"),
        "{ends:?}"
    );
}

/// The first read of a view after an eviction published read its page from
/// cold blocks of the rewritten segment (up to 6 ms in WASM); the rows the view
/// shows and the eviction keeps are warm now.
#[test]
fn an_eviction_keeps_the_blocks_of_the_rows_tabs_show_warm() {
    let mut e = engine_with(3000);
    flush_steps(&mut e);
    let schema = schema();
    let mut live = LiveTable::new();
    live.connect(1);
    live.subscribe(
        1,
        SubscribeRequest {
            sub_id: 1,
            spec: page_spec("eng"),
            mode: SubMode::Rows,
            overlay: None,
            confirmed: false,
            ids: Vec::new(),
            sync_filter: None,
        },
        &schema,
    )
    .unwrap();
    live.take_update(&e, 1).unwrap();
    // Rows of the other teams: the page keeps its rows (rows new to it would be cold).
    let keys = rows(3000)
        .into_iter()
        .enumerate()
        .filter(|(i, _)| i % 3 != 0 && i % 10 == 1)
        .map(|(_, (k, _))| k)
        .collect();
    assert!(e
        .start_job(JobRequest::Evict {
            keys,
            allowed_groups: None
        })
        .unwrap());
    let never = || false;
    loop {
        let mut budget = StepBudget::timed(&never);
        if !matches!(
            live.step_job(&mut e, &mut budget).unwrap(),
            JobStep::Running(_)
        ) {
            break;
        }
    }
    let before = e.block_cache_stats().role(CacheRole::Main);
    let page = e.view().query(&page_spec("eng"), None).unwrap();
    assert_eq!(page.hits.len(), 50);
    let after = e.block_cache_stats().role(CacheRole::Main);
    assert_eq!(
        after.misses, before.misses,
        "the page's rows read a cold block"
    );
    e.view().query(&page_spec("des"), None).unwrap();
    assert!(e.block_cache_stats().role(CacheRole::Main).misses > after.misses);
}
