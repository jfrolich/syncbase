//! A flush decodes the lists that queries tabs run read from its new index file before it
//! publishes (RFC 0004 section 10.13), so the first query after the publish reads only the
//! blocks that resolve its documents: the first query after a 50k-row flush used to decode
//! its lists in one call too (up to 7.5 ms in WebAssembly). Held subscriptions and recently
//! released ones both count.

use std::collections::{BTreeMap, BTreeSet};

use syncbase_core::live::{LiveTable, SubMode, SubscribeRequest};
use syncbase_core::{
    FieldEntry, FieldValue, JobRequest, JobStep, MemoryObjectStore, MemoryWalStore, QuerySpec,
    RowKey, RowState, SchemaDescriptor, StepBudget, SyncbaseEngine, Value,
};

type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

const ROWS: usize = 2_000;

fn schema() -> SchemaDescriptor {
    serde_json::from_str(
        r#"{"models":{"Issue":{"name":"Issue","loadStrategy":"instant","fields":[
        {"name":"title","fieldType":"string","indexed":false,"lazy":false},
        {"name":"teamId","fieldType":"string","indexed":true,"lazy":false},
        {"name":"status","fieldType":"string","indexed":true,"lazy":false},
        {"name":"priority","fieldType":"number","indexed":true,"lazy":false},
        {"name":"sortOrder","fieldType":"number","indexed":true,"lazy":false}],
        "indexes":[{"name":"team_status_order","fields":["teamId","status","sortOrder"]}]}}}"#,
    )
    .expect("schema")
}

fn row(i: usize) -> (RowKey, RowState) {
    let vals: Vec<(&str, Value)> = vec![
        ("title", Value::String(format!("issue {i}"))),
        ("teamId", Value::String(format!("t{}", i % 4))),
        (
            "status",
            Value::String(["todo", "doing", "done"][i % 3].into()),
        ),
        ("priority", Value::I64((i % 5) as i64)),
        ("sortOrder", Value::I64(((i * 7919) % ROWS) as i64)),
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
    let state = RowState {
        fields,
        deleted_at: None,
        sync_groups: BTreeSet::new(),
        updated_seq: 1,
        recreated_seq: 1,
        sync_groups_seq: 1,
        incomplete: false,
        partition: None,
        field_stream_fence: Default::default(),
    };
    (RowKey::new("Issue", format!("i{i:05}")), state)
}

fn spec(v: serde_json::Value) -> QuerySpec {
    serde_json::from_value(v).expect("spec")
}

/// A team's issues by priority (an ordered walk), and one status of a team in manual order
/// (a compound walk), as examples/linear's lists read them.
fn specs() -> Vec<QuerySpec> {
    vec![
        spec(serde_json::json!({
            "model": "Issue",
            "filter": {"type": "eq", "field": "teamId", "value": {"t": "String", "v": "t1"}},
            "sort": [{"field": "priority", "direction": "desc"}],
            "limit": 20,
        })),
        spec(serde_json::json!({
            "model": "Issue",
            "filter": {"type": "and", "clauses": [
                {"type": "eq", "field": "teamId", "value": {"t": "String", "v": "t2"}},
                {"type": "eq", "field": "status", "value": {"t": "String", "v": "done"}}
            ]},
            "sort": [{"field": "sortOrder", "direction": "asc"}],
            "limit": 20,
        })),
    ]
}

fn sub(sub_id: u32, spec: QuerySpec) -> SubscribeRequest {
    SubscribeRequest {
        sub_id,
        spec,
        mode: SubMode::Rows,
        overlay: None,
        confirmed: false,
        ids: Vec::new(),
        sync_filter: None,
    }
}

/// An engine of `ROWS` rows in its memtable, and a tab with `held` subscriptions of `specs()`
/// (the others subscribed and released).
fn setup(held: bool) -> (Engine, LiveTable) {
    let mut e = Engine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let rows: Vec<_> = (0..ROWS).map(row).collect();
    e.hydrate_rows(&rows, None).unwrap();
    let mut live = LiveTable::new();
    live.connect(1);
    for (i, s) in specs().into_iter().enumerate() {
        live.subscribe(1, sub(i as u32 + 1, s), &schema()).unwrap();
    }
    live.take_update(&e, 1).unwrap();
    if !held {
        live.unsubscribe(1, 1);
        live.unsubscribe(1, 2);
    }
    (e, live)
}

/// Run a flush in steps of one unit each through the live table.
fn flush(e: &mut Engine, live: &mut LiveTable) {
    assert!(e.start_job(JobRequest::Flush).unwrap());
    loop {
        let mut budget = StepBudget::units(1);
        if !matches!(live.step_job(e, &mut budget).unwrap(), JobStep::Running(_)) {
            break;
        }
    }
}

fn index_blocks_read(e: &Engine, spec: &QuerySpec) -> u64 {
    e.view().explain(spec, None, true).unwrap().io.index_blocks
}

/// The same rows flushed with no tab: nothing is warmed.
fn cold() -> Engine {
    let mut e = Engine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    e.hydrate_rows(&(0..ROWS).map(row).collect::<Vec<_>>(), None)
        .unwrap();
    assert!(e.start_job(JobRequest::Flush).unwrap());
    while matches!(
        e.step_job(&mut StepBudget::units(1)).unwrap(),
        JobStep::Running(_)
    ) {}
    e
}

fn ids(e: &Engine, s: &QuerySpec) -> Vec<String> {
    e.view()
        .query(s, None)
        .unwrap()
        .hits
        .into_iter()
        .map(|h| h.id)
        .collect()
}

/// After the flush, each query's first run reads fewer index blocks than on the cold engine (its
/// lists are in the list cache) and returns the same rows.
fn check_warm(held: bool) {
    let (mut warm, mut live) = setup(held);
    flush(&mut warm, &mut live);
    let cold = cold();
    for s in specs() {
        let (w, c) = (index_blocks_read(&warm, &s), index_blocks_read(&cold, &s));
        assert!(
            w < c,
            "{s:?}: {w} index blocks read after the flush, {c} cold"
        );
        assert_eq!(ids(&warm, &s), ids(&cold, &s));
    }
}

#[test]
fn a_flush_decodes_the_lists_of_held_queries_before_it_publishes() {
    check_warm(true);
}

#[test]
fn a_flush_decodes_the_lists_of_queries_released_lately() {
    check_warm(false);
}
