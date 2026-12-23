//! The footprint test of live queries never skips a subscription whose
//! result changed (RFC 0004 section 6.3).
//!
//! Random op streams drive one engine through a [`LiveTable`] with up to
//! three tabs and random subscriptions (hits, ids, counts, aggregates and
//! point reads; filters, sorts, full text, limits, offsets, totals, sync
//! filters; the optimistic, confirmed and a named overlay view). Ops cover
//! server batches (puts, patches, deletes, recreations, sync-group moves),
//! confirmations and rejects of pending writes, local writes and batches,
//! overlay create / apply / promote / discard, hydration, eviction, purge,
//! flush, compaction, memtable checkpoints, a rebootstrap (reset), a
//! migration that changes the schema, subscribe / unsubscribe / release, and
//! tab reconnects, and resumable jobs (flush, compaction, index merge,
//! checkpoint, eviction) started, stepped one random budget at a time with
//! every other op between steps, and abandoned (RFC 0004 section 10.3). After every op each tab takes its update, which re-runs
//! only the subscriptions the footprint test marked, and a simulated tab
//! applies the frame. Then:
//!
//! - every subscription's latest result equals a fresh run of its query on
//!   the engine (the differential against re-running every subscription);
//! - every id of a hit or point-read result has its row in the tab, at the
//!   view's current version;
//! - every row the tab holds is live and current in its view (held rows a
//!   write changed are refreshed or removed), and the host tracks exactly
//!   the rows the tab holds (also under a small bound on held rows).
//!
//! The share of subscriptions re-run per change is printed by
//! `footprint_rerun_share` (not asserted here; the worker benchmark reports
//! it for the benchmark workload).

#[path = "common/ids.rs"]
mod ids;
use ids::{rid};

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use syncbase_core::codec::BinWriter;
use syncbase_core::live::{
    decode_update, run_subscription, LiveTable, SubMode, SubResult, SubscribeRequest,
};
use syncbase_core::mutation::apply_primitive_op;
use syncbase_core::{
    CommittedEvent, FieldSchema, FieldType, LoadStrategy, MemoryObjectStore, MemoryWalStore,
    MigrationIR, MigrationStepIR, ModelSchema, MutationOp, QuerySpec, RejectedEvent, RowKey,
    JobRequest, RowState, SchemaDescriptor, ServerBatch, StepBudget, SyncFilter, SyncbaseEngine,
    TailView, Value,
};

type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

fn cfg(default_cases: u32) -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default_cases);
    ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

const IDS: [&str; 5] = ["a", "b", "c", "d", "e"];
const WORDS: [&str; 4] = ["rust", "merge", "sync", "fast"];
const STATUSES: [&str; 2] = ["todo", "done"];
const GROUPS: [&str; 3] = ["", "g:1", "g:2"];
const OVERLAY: &str = "draft";

fn schema(migrated: bool) -> SchemaDescriptor {
    let f = |name: &str, field_type, indexed, full_text| FieldSchema {
        name: name.into(),
        field_type,
        indexed,
        lazy: false,
        crdt_codec: None,
        full_text,
    };
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Issue".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![
            f("title", FieldType::String, false, true),
            f("status", FieldType::String, !migrated, migrated),
            f("prio", FieldType::Number, migrated, false),
            f("note", FieldType::String, false, false),
        ],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

// ---------------------------------------------------------------------------
// Generators
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Fields {
    title: String,
    status: &'static str,
    prio: i64,
    note: &'static str,
}

fn fields() -> impl Strategy<Value = Fields> {
    (
        prop::sample::subsequence(WORDS.to_vec(), 1..3),
        prop::sample::select(STATUSES.to_vec()),
        0i64..4,
        prop::sample::select(vec!["x", "y"]),
    )
        .prop_map(|(t, status, prio, note)| Fields {
            title: t.join(" "),
            status,
            prio,
            note,
        })
}

fn put(id: &str, f: &Fields, group: &str) -> MutationOp {
    MutationOp::Put {
        model: "Issue".into(),
        id: rid(id),
        fields: [
            ("title".to_string(), Value::String(f.title.clone())),
            ("status".to_string(), Value::String(f.status.into())),
            ("prio".to_string(), Value::I64(f.prio)),
            ("note".to_string(), Value::String(f.note.into())),
        ]
        .into(),
        sync_groups: if group.is_empty() {
            vec![]
        } else {
            vec![group.to_string()]
        },
    }
}

fn patch(id: &str, field: usize, f: &Fields) -> MutationOp {
    let (name, v) = match field % 4 {
        0 => ("title", Value::String(f.title.clone())),
        1 => ("status", Value::String(f.status.into())),
        2 => ("prio", Value::I64(f.prio)),
        _ => ("note", Value::String(f.note.into())),
    };
    MutationOp::Patch {
        model: "Issue".into(),
        id: rid(id),
        fields: [(name.to_string(), v)].into(),
        sync_groups: None,
    }
}

fn del(id: &str) -> MutationOp {
    MutationOp::Delete {
        model: "Issue".into(),
        id: rid(id),
        sync_groups: None,
    }
}

#[derive(Debug, Clone)]
enum W {
    Put(usize, Fields, usize),
    Patch(usize, usize, Fields),
    Del(usize),
}

fn write() -> impl Strategy<Value = W> {
    prop_oneof![
        (0..IDS.len(), fields(), 0..GROUPS.len()).prop_map(|(i, f, g)| W::Put(i, f, g)),
        (0..IDS.len(), 0usize..4, fields()).prop_map(|(i, k, f)| W::Patch(i, k, f)),
        (0..IDS.len()).prop_map(W::Del),
    ]
}

impl W {
    fn op(&self) -> MutationOp {
        match self {
            W::Put(i, f, g) => put(IDS[*i], f, GROUPS[*g]),
            W::Patch(i, k, f) => patch(IDS[*i], *k, f),
            W::Del(i) => del(IDS[*i]),
        }
    }
}

#[derive(Debug, Clone)]
struct SubGen {
    filter: usize,
    value: usize,
    sort: usize,
    limit: Option<usize>,
    offset: bool,
    total: bool,
    mode: usize,
    view: usize,
    filtered: bool,
    ids: Vec<usize>,
}

fn sub_gen() -> impl Strategy<Value = SubGen> {
    (
        (
            0usize..12,
            0usize..4,
            0usize..6,
            prop::option::of(1usize..4),
            any::<bool>(),
            any::<bool>(),
        ),
        (
            0usize..6,
            0usize..4,
            prop::bool::weighted(0.2),
            prop::collection::vec(0..IDS.len(), 1..3),
        ),
    )
        .prop_map(
            |((filter, value, sort, limit, offset, total), (mode, view, filtered, ids))| SubGen {
                filter,
                value,
                sort,
                limit,
                offset,
                total,
                mode,
                view,
                filtered,
                ids,
            },
        )
}

fn sv(x: &str) -> serde_json::Value {
    serde_json::json!({"t": "String", "v": x})
}

fn spec_json(g: &SubGen) -> serde_json::Value {
    let s = sv(STATUSES[g.value % 2]);
    let w = WORDS[g.value];
    let p = (g.value % 4) as i64;
    let pv = |x: i64| serde_json::json!({"t": "I64", "v": x});
    let filter = match g.filter {
        0 => serde_json::Value::Null,
        1 => serde_json::json!({"type": "eq", "field": "status", "value": s}),
        2 => serde_json::json!({"type": "eq", "field": "prio", "value": pv(p)}),
        3 => serde_json::json!({"type": "range", "field": "prio", "gte": pv(p)}),
        4 => serde_json::json!({"type": "text", "field": "title", "query": w}),
        5 => serde_json::json!({"type": "and", "clauses": [
            {"type": "eq", "field": "status", "value": s}, {"type": "range", "field": "prio", "lt": pv(p + 1)}]}),
        6 => serde_json::json!({"type": "or", "clauses": [
            {"type": "eq", "field": "status", "value": s}, {"type": "text", "field": "title", "query": w}]}),
        7 => {
            serde_json::json!({"type": "not", "clause": {"type": "eq", "field": "status", "value": s}})
        }
        8 => serde_json::json!({"type": "in", "field": "prio", "values": [pv(p), pv((p + 2) % 4)]}),
        9 => serde_json::json!({"type": "prefix", "field": "title", "prefix": &w[..2]}),
        10 => serde_json::json!({"type": "eq", "field": "_id", "value": sv(&rid(IDS[g.value]))}),
        _ => serde_json::json!({"type": "and", "clauses": [
            {"type": "eq", "field": "note", "value": sv("x")}, {"type": "text", "field": "title", "query": w}]}),
    };
    let sort = match g.sort {
        0 => serde_json::json!([]),
        1 => serde_json::json!([{"field": "prio"}]),
        2 => serde_json::json!([{"field": "prio", "direction": "desc"}, {"field": "title"}]),
        3 => serde_json::json!([{"field": "_score", "direction": "desc"}]),
        4 => serde_json::json!([{"field": "title"}]),
        _ => serde_json::json!([{"field": "note"}, {"field": "_id", "direction": "desc"}]),
    };
    let mut spec = serde_json::json!({"model": "Issue", "sort": sort, "includeTotal": g.total});
    if !filter.is_null() {
        spec["filter"] = filter;
    }
    if let Some(l) = g.limit {
        spec["limit"] = l.into();
        if g.offset {
            spec["offset"] = 1.into();
        }
    }
    if g.mode == 3 {
        spec = serde_json::json!({"model": "Issue", "filter": spec.get("filter").cloned().unwrap_or(serde_json::Value::Null),
            "aggregate": {"groups": [{"name": "s", "field": "status", "form": "value"}],
                          "measures": [{"name": "n", "kind": "countAll"}, {"name": "p", "kind": "sum", "field": "prio"}]}});
        if spec["filter"].is_null() {
            spec.as_object_mut().unwrap().remove("filter");
        }
    }
    spec
}

fn request(sub_id: u32, g: &SubGen) -> SubscribeRequest {
    let spec: QuerySpec = serde_json::from_value(spec_json(g)).unwrap();
    let mode = match g.mode {
        0 => SubMode::Rows,
        1 => SubMode::Ids,
        2 => SubMode::Count,
        3 => SubMode::Aggregate,
        _ => SubMode::Get,
    };
    SubscribeRequest {
        sub_id,
        spec,
        mode,
        overlay: (g.view == 3).then(|| OVERLAY.to_string()),
        confirmed: g.view == 2,
        ids: g.ids.iter().map(|i| rid(IDS[*i])).collect(),
        sync_filter: g.filtered.then(|| SyncFilter {
            sync_groups: BTreeSet::from(["g:1".to_string()]),
            subscriptions: BTreeSet::new(),
        }),
        shown: vec![],
    }
}

#[derive(Debug, Clone)]
enum Op {
    Server(Vec<W>),
    Confirm,
    Reject,
    Local(W),
    LocalBatch(usize, usize, Fields),
    OverlayCreate(bool),
    OverlayApply(W),
    OverlayPromote,
    OverlayDiscard,
    Hydrate(Vec<(usize, Fields, usize, bool)>),
    Evict(Vec<usize>),
    Purge,
    Flush,
    Compact,
    Checkpoint,
    Reset,
    Migrate,
    Subscribe(usize, SubGen),
    Unsubscribe(usize, usize),
    Release(usize, usize),
    Reconnect(usize),
    StartJob(u8, Vec<usize>),
    StepJob(u64),
    AbandonJob,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        8 => prop::collection::vec(write(), 1..4).prop_map(Op::Server),
        3 => Just(Op::Confirm),
        2 => Just(Op::Reject),
        6 => write().prop_map(Op::Local),
        1 => (0..IDS.len(), 0..IDS.len(), fields()).prop_map(|(a, b, f)| Op::LocalBatch(a, b, f)),
        1 => any::<bool>().prop_map(Op::OverlayCreate),
        3 => write().prop_map(Op::OverlayApply),
        1 => Just(Op::OverlayPromote),
        1 => Just(Op::OverlayDiscard),
        2 => prop::collection::vec((0..IDS.len(), fields(), 0..GROUPS.len(), prop::bool::weighted(0.2)), 1..4).prop_map(Op::Hydrate),
        2 => prop::collection::vec(0..IDS.len(), 1..3).prop_map(Op::Evict),
        1 => Just(Op::Purge),
        2 => Just(Op::Flush),
        1 => Just(Op::Compact),
        1 => Just(Op::Checkpoint),
        1 => Just(Op::Reset),
        1 => Just(Op::Migrate),
        3 => (0usize..3, sub_gen()).prop_map(|(t, g)| Op::Subscribe(t, g)),
        1 => (0usize..3, 0usize..8).prop_map(|(t, i)| Op::Unsubscribe(t, i)),
        1 => (0usize..3, 0usize..8).prop_map(|(t, i)| Op::Release(t, i)),
        1 => (0usize..3).prop_map(Op::Reconnect),
        3 => (0u8..6, prop::collection::vec(0..IDS.len(), 1..3)).prop_map(|(k, ids)| Op::StartJob(k, ids)),
        6 => (1u64..6).prop_map(Op::StepJob),
        1 => Just(Op::AbandonJob),
    ]
}

// ---------------------------------------------------------------------------
// World
// ---------------------------------------------------------------------------

fn enc(r: &RowState) -> Vec<u8> {
    let mut w = BinWriter::new();
    r.encode(&mut w);
    w.into_bytes()
}

#[derive(Default)]
struct SimTab {
    results: BTreeMap<u32, SubResult>,
    rows: BTreeMap<(Option<String>, RowKey), RowState>,
    applied_local_seq: u64,
}

struct World {
    e: Engine,
    live: LiveTable,
    tabs: Vec<SimTab>,
    subs: Vec<BTreeMap<u32, SubscribeRequest>>,
    next_sub: u32,
    seq: u64,
    cid: u64,
    local_seq: u64,
    migrated: bool,
    migrations: Vec<MigrationIR>,
    /// Take updates in parts of one re-run each (`take_update_within`).
    parts: bool,
}

impl World {
    fn new(max_held: usize) -> Self {
        let e = SyncbaseEngine::open(
            schema(false),
            MemoryObjectStore::new(),
            MemoryWalStore::new(),
        )
        .unwrap();
        let mut live = LiveTable::new();
        live.set_max_held_rows(max_held);
        for t in 0..3 {
            live.connect(t);
        }
        World {
            e,
            live,
            tabs: (0..3).map(|_| SimTab::default()).collect(),
            subs: (0..3).map(|_| BTreeMap::new()).collect(),
            next_sub: 1,
            seq: 0,
            cid: 0,
            local_seq: 0,
            parts: false,
            migrated: false,
            migrations: Vec::new(),
        }
    }

    fn subscribe(&mut self, tab: usize, g: &SubGen) {
        let req = request(self.next_sub, g);
        self.next_sub += 1;
        self.live
            .subscribe(tab as u32, req.clone(), self.e.schema())
            .unwrap();
        self.subs[tab].insert(req.sub_id, req);
    }

    fn server(&mut self, events: Vec<CommittedEvent>, rejected: Vec<RejectedEvent>) {
        let batch = ServerBatch {
            events,
            rejected,
            head_seq: self.seq,
            ..Default::default()
        };
        self.live.apply_server_batch(&mut self.e, &batch).unwrap();
    }

    fn event(&mut self, op: MutationOp, cid: Option<String>) -> CommittedEvent {
        self.seq += 1;
        CommittedEvent::new(self.seq, cid, op)
    }

    fn step(&mut self, op: &Op) {
        match op {
            Op::Server(ws) => {
                let events: Vec<_> = ws.iter().map(|w| self.event(w.op(), None)).collect();
                self.server(events, vec![]);
            }
            Op::Confirm | Op::Reject => {
                let Some(p) = self.e.pending_mutations().first().cloned() else {
                    return;
                };
                if matches!(op, Op::Confirm) {
                    let ev = self.event(p.op.clone(), Some(p.client_event_id.clone()));
                    self.server(vec![ev], vec![]);
                } else {
                    let rej = RejectedEvent {
                        client_event_id: p.client_event_id.clone(),
                        reason: "no".into(),
                    };
                    self.server(vec![], vec![rej]);
                }
            }
            Op::Local(w) => self.local(0, w.op(), None),
            Op::LocalBatch(a, b, f) => {
                let ops = vec![patch(IDS[*a], 2, f), patch(IDS[*b], 1, f)];
                let op = MutationOp::Batch {
                    model: "Issue".into(),
                    id: rid(IDS[*a]),
                    ops,
                    sync_groups: None,
                };
                self.local(1, op, None);
            }
            Op::OverlayCreate(from) => {
                if self.e.create_overlay(OVERLAY, *from).is_ok() {
                    self.live.overlay_created(OVERLAY);
                }
            }
            Op::OverlayApply(w) => self.local(2, w.op(), Some(OVERLAY)),
            Op::OverlayPromote => {
                let _ = self.live.promote_overlay(&mut self.e, OVERLAY);
            }
            Op::OverlayDiscard => {
                if self.e.discard_overlay(OVERLAY) {
                    self.live.overlay_discarded(OVERLAY);
                }
            }
            Op::Hydrate(rows) => {
                let mut out = Vec::new();
                for (i, f, g, deleted) in rows {
                    let mut r = RowState::default();
                    let s = self.seq.max(1);
                    apply_primitive_op(&mut r, s, &put(IDS[*i], f, GROUPS[*g])).unwrap();
                    if *deleted {
                        apply_primitive_op(&mut r, s, &del(IDS[*i])).unwrap();
                    }
                    out.push((RowKey::new("Issue", rid(IDS[*i])), r));
                }
                out.sort_by(|a, b| a.0.cmp(&b.0));
                out.dedup_by(|a, b| a.0 == b.0);
                self.live
                    .hydrate_rows(&mut self.e, &out, Some(self.seq))
                    .unwrap();
            }
            Op::Evict(ids) => {
                let keys: Vec<RowKey> = ids.iter().map(|i| RowKey::new("Issue", rid(IDS[*i]))).collect();
                self.live.evict_rows(&mut self.e, &keys).unwrap();
            }
            Op::Purge => {
                let allowed = BTreeSet::from(["g:1".to_string()]);
                self.live
                    .apply_unpredicted(&mut self.e, |e| e.purge_unauthorized_rows(&allowed))
                    .unwrap();
            }
            Op::Flush => {
                self.live.finish_job(&mut self.e).unwrap();
                self.e.flush_l0().unwrap();
            }
            Op::Compact => {
                self.live.finish_job(&mut self.e).unwrap();
                self.e.compact_all(0, None).unwrap();
            }
            Op::Checkpoint => {
                self.live.finish_job(&mut self.e).unwrap();
                self.e.checkpoint_memtable().unwrap()
            }
            Op::StartJob(kind, ids) => {
                let req = match kind {
                    0 => JobRequest::Flush,
                    1 => JobRequest::Compact { tombstone_watermark: 0 },
                    2 => JobRequest::IndexMerge { force: true },
                    3 => JobRequest::Checkpoint,
                    4 => JobRequest::Evict {
                        keys: ids.iter().map(|i| RowKey::new("Issue", rid(IDS[*i]))).collect(),
                        allowed_groups: None,
                    },
                    _ => match self.e.due_job() {
                        Some(r) => r,
                        None => return,
                    },
                };
                let _ = self.e.start_job(req);
            }
            Op::StepJob(units) => {
                self.live
                    .step_job(&mut self.e, &mut StepBudget::units(*units))
                    .unwrap();
            }
            Op::AbandonJob => self.e.abandon_job(),
            Op::Reset => {
                self.live
                    .apply_unpredicted(&mut self.e, |e| e.reset_confirmed_state())
                    .unwrap();
            }
            Op::Migrate => {
                self.migrated = !self.migrated;
                let next = schema(self.migrated);
                let from = self.e.schema_version();
                self.migrations.push(MigrationIR {
                    from_version: from,
                    to_version: from + 1,
                    steps: vec![MigrationStepIR::Reindex {
                        model: "Issue".into(),
                    }],
                });
                let migrations = self.migrations.clone();
                self.live
                    .apply_unpredicted(&mut self.e, |e| {
                        e.compact_all_with_migrations(next, from + 1, &migrations, 0, None)
                    })
                    .unwrap();
            }
            Op::Subscribe(t, g) => self.subscribe(*t, g),
            Op::Unsubscribe(t, i) => {
                if let Some(&id) = self.subs[*t].keys().nth(*i) {
                    self.subs[*t].remove(&id);
                    self.tabs[*t].results.remove(&id);
                    self.live.unsubscribe(*t as u32, id);
                }
            }
            Op::Release(t, i) => {
                if let Some(k) = self.tabs[*t].rows.keys().nth(*i).cloned() {
                    self.tabs[*t].rows.remove(&k);
                    self.live.release(*t as u32, k.0.as_deref(), &[k.1]);
                }
            }
            Op::Reconnect(t) => {
                // A new port: the tab starts with an empty cache and subscribes again.
                self.live.disconnect(*t as u32);
                self.live.connect(*t as u32);
                self.tabs[*t] = SimTab::default();
                let reqs: Vec<_> = self.subs[*t].values().cloned().collect();
                for r in reqs {
                    self.live.subscribe(*t as u32, r, self.e.schema()).unwrap();
                }
            }
        }
    }

    fn local(&mut self, tab: u32, op: MutationOp, overlay: Option<&str>) {
        self.cid += 1;
        self.local_seq += 1;
        let cid = format!("c{}", self.cid);
        self.live
            .mutate(&mut self.e, tab, self.local_seq, &cid, op, overlay);
    }

    /// Every tab takes its update; the simulated tab applies it.
    fn deliver(&mut self) {
        for t in 0..3u32 {
            if self.parts {
                // Parts of one re-run each, until nothing is left; between
                // parts every result the tab has still has its rows.
                let mut n = 0;
                while self.live.has_update(t) {
                    let before = self.tabs[t as usize].applied_local_seq;
                    self.deliver_frame(t, Some(&|| true));
                    if self.live.has_update(t) {
                        assert_eq!(self.tabs[t as usize].applied_local_seq, before, "a partial update acknowledged writes");
                        self.check_results_held(t as usize);
                    }
                    n += 1;
                    assert!(n < 1000, "updates never end");
                }
            } else {
                self.deliver_frame(t, None);
                assert!(!self.live.has_update(t), "a whole update left work");
            }
        }
    }

    /// Every id of every result tab `t` has names a row it holds (maybe an
    /// older version: its subscription is still to re-run).
    fn check_results_held(&self, t: usize) {
        let sim = &self.tabs[t];
        for (id, req) in &self.subs[t] {
            let Some(res) = sim.results.get(id) else { continue };
            if !matches!(req.mode, SubMode::Rows | SubMode::Get) || res.error.is_some() {
                continue;
            }
            let vname = req.overlay.clone().or(req.confirmed.then(|| "__confirmed".to_string()));
            for rid in &res.ids {
                assert!(
                    sim.rows.contains_key(&(vname.clone(), RowKey::new("Issue", rid.as_str()))),
                    "tab {t} sub {id}: row {rid} of its result was removed before the result changed"
                );
            }
        }
    }

    fn deliver_frame(&mut self, t: u32, expired: Option<&dyn Fn() -> bool>) {
        {
            let Some(frame) = self.live.take_update_within(&self.e, t, expired).unwrap() else {
                return;
            };
            let (h, rows) = decode_update(&frame).unwrap();
            let sim = &mut self.tabs[t as usize];
            assert!(h.applied_local_seq >= sim.applied_local_seq);
            sim.applied_local_seq = h.applied_local_seq;
            let mut it = rows.into_iter();
            for rv in &h.row_views {
                for _ in 0..rv.count {
                    let (k, r) = it.next().expect("row count");
                    sim.rows.insert((rv.view.clone(), k), r);
                }
            }
            assert!(it.next().is_none(), "rows beyond row_views");
            for r in h.removed {
                sim.rows.remove(&(r.view, RowKey::new(r.model, r.id)));
            }
            for r in h.results {
                sim.results.insert(r.sub_id, r);
            }
        }
    }

    fn check(&self) -> std::result::Result<(), TestCaseError> {
        for (t, sim) in self.tabs.iter().enumerate() {
            for (id, req) in &self.subs[t] {
                let (fresh, _) = run_subscription(&self.e, req);
                let (again, _) = run_subscription(&self.e, req);
                prop_assert_eq!(&fresh, &again, "nondeterministic query");
                // As the tab decodes it (serde_json's float parsing is not
                // exact without `float_roundtrip`; JSON.parse is).
                let fresh: SubResult =
                    serde_json::from_slice(&serde_json::to_vec(&fresh).unwrap()).unwrap();
                let got = sim.results.get(id);
                prop_assert_eq!(got, Some(&fresh), "tab {} sub {} {:?}", t, id, req.spec);
                if matches!(req.mode, SubMode::Rows | SubMode::Get) && fresh.error.is_none() {
                    let vname = req
                        .overlay
                        .clone()
                        .or(req.confirmed.then(|| "__confirmed".to_string()));
                    let rv = self
                        .e
                        .tail_view(match &req.overlay {
                            Some(n) => TailView::Overlay(n),
                            None if req.confirmed => TailView::Confirmed,
                            None => TailView::Optimistic,
                        })
                        .unwrap();
                    for rid in &fresh.ids {
                        let key = RowKey::new("Issue", rid.as_str());
                        let now = rv.get_raw(&key).unwrap().unwrap();
                        let held = sim.rows.get(&(vname.clone(), key.clone()));
                        prop_assert!(
                            held.is_some_and(|h| enc(h) == enc(&now)),
                            "tab {} sub {} row {} missing or stale",
                            t,
                            id,
                            rid
                        );
                    }
                }
            }
            // Every held row is current and live; the host tracks exactly these.
            for ((view, key), row) in &sim.rows {
                let tv = match view.as_deref() {
                    None => TailView::Optimistic,
                    Some("__confirmed") => TailView::Confirmed,
                    Some(n) => TailView::Overlay(n),
                };
                let now = self
                    .e
                    .tail_view(tv)
                    .ok()
                    .and_then(|rv| rv.get_raw(key).unwrap())
                    .filter(|r| !r.is_deleted());
                prop_assert!(
                    now.is_some_and(|n| enc(&n) == enc(row)),
                    "tab {} holds a stale row {:?} {:?}",
                    t,
                    view,
                    key
                );
            }
            let host: BTreeSet<_> = self
                .live
                .held_rows(t as u32)
                .into_iter()
                .map(|(v, k, _)| (v, k))
                .collect();
            let tab: BTreeSet<_> = sim.rows.keys().cloned().collect();
            prop_assert_eq!(host, tab, "tab {} held rows", t);
        }
        Ok(())
    }
}

fn run(
    subs: Vec<(usize, SubGen)>,
    ops: Vec<Op>,
    max_held: usize,
    parts: bool,
) -> std::result::Result<(), TestCaseError> {
    let mut w = World::new(max_held);
    w.parts = parts;
    if parts {
        w.live.set_touched_chunk(1);
    }
    for (t, g) in &subs {
        w.subscribe(*t, g);
    }
    w.deliver();
    w.check()?;
    for op in &ops {
        w.step(op);
        w.deliver();
        w.check()
            .map_err(|e| TestCaseError::fail(format!("after {op:?}: {e}")))?;
    }
    Ok(())
}

proptest! {
    #![proptest_config(cfg(96))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn footprint_never_skips_a_changed_result(
        subs in prop::collection::vec((0usize..3, sub_gen()), 1..10),
        ops in prop::collection::vec(op(), 1..40),
        small in prop::bool::weighted(0.25),
        parts in prop::bool::weighted(0.4),
    ) {
        run(subs, ops, if small { 3 } else { 1000 }, parts)?;
    }
}

/// The share of subscriptions a single ordinary edit re-runs, on a fixed
/// screen of ten subscriptions over 200 rows (printed; sanity bound only).
#[test]
fn footprint_rerun_share() {
    let mut w = World::new(10_000);
    let mut e_rows = Vec::new();
    for i in 0..200 {
        let f = Fields {
            title: format!("{} {}", WORDS[i % 4], WORDS[(i / 4) % 4]),
            status: STATUSES[i % 2],
            prio: (i % 4) as i64,
            note: "x",
        };
        e_rows.push((RowKey::new("Issue", format!("r{i:03}")), {
            let mut r = RowState::default();
            apply_primitive_op(&mut r, 1, &put("x", &f, "")).unwrap();
            r
        }));
    }
    w.seq = 1;
    w.live.hydrate_rows(&mut w.e, &e_rows, Some(1)).unwrap();
    let screen = [
        (1, 0, 1, Some(3)),
        (2, 1, 2, Some(3)),
        (3, 2, 1, None),
        (5, 0, 2, Some(3)),
        (8, 1, 1, None),
        (1, 1, 0, Some(3)),
        (4, 0, 3, Some(3)),
        (2, 2, 1, Some(3)),
        (3, 3, 0, None),
        (7, 0, 1, Some(3)),
    ];
    for (filter, value, sort, limit) in screen {
        let g = SubGen {
            filter,
            value,
            sort,
            limit,
            offset: false,
            total: false,
            mode: 0,
            view: 0,
            filtered: false,
            ids: vec![0],
        };
        w.subscribe(0, &g);
    }
    w.deliver();
    w.live.reset_stats();
    for i in 0..50usize {
        let id = format!("r{:03}", (i * 37) % 200);
        let f = Fields {
            title: String::new(),
            status: STATUSES[i % 2],
            prio: (i % 4) as i64,
            note: if i % 3 == 0 { "y" } else { "x" },
        };
        let ev = w.event(patch(&id, [1, 2, 3][i % 3], &f), None);
        w.server(vec![ev], vec![]);
        w.deliver();
        if i % 10 == 9 {
            w.check().unwrap();
        }
    }
    let s = w.live.stats();
    let share = s.marked as f64 / s.subs_at_changes.max(1) as f64;
    eprintln!(
        "footprint: {} changes, {:.1}% of subscriptions re-run per change ({:?})",
        s.changes,
        share * 100.0,
        s
    );
    assert!(share < 0.6, "{s:?}");
}
