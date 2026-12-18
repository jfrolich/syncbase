//! Model-based state-machine test of the confirmed storage engine.
//!
//! Random action sequences (primitive ops, multi-row batches, flush, compact,
//! migration compaction, segment import, hydration, re-hydration and
//! re-import of existing rows, eviction, purge, reset, reopen)
//! drive a real `SyncbaseEngine`. After every step each read API must agree
//! with (a) a brute-force `BTreeMap` + linear-scan oracle defined below and
//! (b) a differential engine that receives the same logical writes but never
//! flushes, compacts, migrates, or reopens. Compaction must not change any
//! read, and posting lists must match a fresh rebuild of the confirmed rows.
//! After every step both engines' search indexes satisfy the RFC 0003
//! invariants (`common/index_invariants.rs`), and a flush whose rows keep
//! their index entries keeps their document ids and writes no index file.
//!
//! Resumable jobs (RFC 0004 section 10.3): actions start a flush, a
//! compaction, an index merge, a checkpoint, an eviction or whatever job is
//! due, step it a random number of times with random budgets, and abandon
//! it, while every other action runs between steps. Reads between steps
//! must equal the oracle (a job changes nothing before it publishes; an
//! eviction is applied to the oracle when it publishes). A reopen in the
//! middle of a job is a crash after that step: the reopened engine equals
//! the oracle and the store holds no object its manifest does not name.

#[path = "common/index_invariants.rs"]
mod inv;

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use syncbase_core::mutation::{apply_primitive_op, CommittedEvent};
use syncbase_core::protocol::ServerBatch;
use syncbase_core::{
    FieldSchema, FieldType, FieldValue, IndexSchema, LoadStrategy,
    MemoryObjectStore, MemoryWalStore, MigrationIR, MigrationStepIR, ModelSchema, MutationOp,
    RowKey, RowState, SchemaDescriptor, SegmentBuilder, SegmentReader, SyncFilter,
    JobKind, JobRequest, JobStep, ObjectStore, StepBudget, SyncbaseEngine, Value,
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

const MODELS: [&str; 2] = ["Note", "Todo"];
const IDS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
const GROUPS: [&str; 3] = ["g:1", "g:2", "g:3"];

fn field(name: &str, field_type: FieldType, indexed: bool) -> FieldSchema {
    FieldSchema {
        name: name.into(),
        field_type,
        indexed,
        lazy: false,
        crdt_codec: None,
        full_text: false,
    }
}

fn full_text(name: &str) -> FieldSchema {
    FieldSchema {
        full_text: true,
        ..field(name, FieldType::String, false)
    }
}

fn schema() -> SchemaDescriptor {
    schema_variant(false)
}

/// `variant` changes only index definitions that no read below queries
/// (Note.title full text, Todo.votes indexed), so a migration to it changes
/// index entries but not reads.
fn schema_variant(variant: bool) -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Todo".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![
            full_text("title"),
            field("teamId", FieldType::String, true),
            field("status", FieldType::String, true),
            field("votes", FieldType::Number, variant),
            field("body", FieldType::Crdt, false),
        ],
        indexes: vec![IndexSchema {
            name: "team_status".into(),
            fields: vec!["teamId".into(), "status".into()],
        }],
        allowed_sync_group_prefixes: vec![],
    });
    s.add_model(ModelSchema {
        name: "Note".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![
            if variant { full_text("title") } else { field("title", FieldType::String, false) },
            field("body", FieldType::Crdt, false),
        ],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

fn new_engine() -> Engine {
    SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap()
}

// ===========================================================================
// Brute-force oracle: a BTreeMap of dumb rows, linear scans for every query.
// ===========================================================================

#[derive(Debug, Clone, PartialEq)]
enum OVal {
    Scalar(Value),
    Crdt {
        checkpoint: Vec<u8>,
        covered: u64,
        updates: BTreeSet<(u64, Vec<u8>)>,
    },
}

#[derive(Debug, Clone, Default, PartialEq)]
struct ORow {
    fields: BTreeMap<String, OVal>,
    deleted_at: Option<u64>,
    groups: BTreeSet<String>,
    /// A `Put` reached the row: one only other ops made is incomplete and
    /// hidden from reads (RFC 0004 section 10.9).
    complete: bool,
    /// The partition of the last put (partitioned server events).
    partition: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct Oracle {
    rows: BTreeMap<RowKey, ORow>,
    /// Replica mode: rows no put reached are hidden.
    replica: bool,
}

impl Oracle {
    fn apply(&mut self, seq: u64, op: &OpSpec) {
        self.apply_in(seq, op, None);
    }

    /// `op` committed by partition `part` (a partitioned workspace's event):
    /// a put records the partition, and a delete from another partition than
    /// the live row's last put is a move's source half and changes nothing.
    fn apply_in(&mut self, seq: u64, op: &OpSpec, part: Option<&str>) {
        if let (OpSpec::Delete { key, .. }, Some(p)) = (op, part) {
            if self.rows.get(key).is_some_and(|r| self.shows(r) && r.partition.as_deref().is_some_and(|own| own != p)) {
                return;
            }
        }
        if let (OpSpec::Put { key, .. }, Some(p)) = (op, part) {
            self.rows.entry(key.clone()).or_default().partition = Some(p.to_string());
        }
        match op {
            OpSpec::Batch {
                primary,
                ops,
                groups,
            } => {
                let mut touched: BTreeMap<RowKey, bool> = BTreeMap::new();
                for inner in ops {
                    self.apply(seq, inner);
                    *touched.entry(inner.key()).or_default() |= inner.explicit_groups();
                }
                if let Some(g) = groups {
                    let targets: Vec<RowKey> = if touched.contains_key(primary) {
                        vec![primary.clone()]
                    } else {
                        touched.into_iter().filter(|(_, e)| !e).map(|(k, _)| k).collect()
                    };
                    for k in targets {
                        self.rows.entry(k).or_default().groups = g.iter().cloned().collect();
                    }
                }
            }
            _ => {
                let row = self.rows.entry(op.key()).or_default();
                match op {
                    OpSpec::Put { fields, groups, .. } => {
                        row.complete = true;
                        if row.deleted_at.is_some_and(|d| seq > d) {
                            row.deleted_at = None;
                        }
                        if !groups.is_empty() {
                            row.groups = groups.iter().cloned().collect();
                        }
                        for (k, v) in fields {
                            row.fields.insert(k.clone(), OVal::Scalar(v.clone()));
                        }
                    }
                    OpSpec::Patch { fields, groups, .. } => {
                        if let Some(g) = groups {
                            row.groups = g.iter().cloned().collect();
                        }
                        for (k, v) in fields {
                            row.fields.insert(k.clone(), OVal::Scalar(v.clone()));
                        }
                    }
                    OpSpec::Delete { groups, .. } => {
                        if let Some(g) = groups {
                            row.groups = g.iter().cloned().collect();
                        }
                        row.deleted_at = Some(seq);
                    }
                    OpSpec::Crdt { update, groups, .. } => {
                        if let Some(g) = groups {
                            row.groups = g.iter().cloned().collect();
                        }
                        let entry = row.fields.entry("body".into()).or_insert(OVal::Crdt {
                            checkpoint: Vec::new(),
                            covered: 0,
                            updates: BTreeSet::new(),
                        });
                        if let OVal::Crdt {
                            covered, updates, ..
                        } = entry
                        {
                            if seq > *covered {
                                updates.insert((seq, update.clone()));
                            }
                        }
                    }
                    OpSpec::Checkpoint {
                        checkpoint, back, ..
                    } => {
                        let cov = seq.saturating_sub(*back);
                        let entry = row.fields.entry("body".into()).or_insert(OVal::Crdt {
                            checkpoint: Vec::new(),
                            covered: 0,
                            updates: BTreeSet::new(),
                        });
                        if let OVal::Crdt {
                            checkpoint: cp,
                            covered,
                            updates,
                        } = entry
                        {
                            if (cov, !checkpoint.is_empty(), checkpoint)
                                > (*covered, !cp.is_empty(), &*cp)
                            {
                                *cp = checkpoint.clone();
                                *covered = cov;
                            }
                            let c = *covered;
                            updates.retain(|(s, _)| *s > c);
                        }
                    }
                    OpSpec::Batch { .. } => unreachable!(),
                }
            }
        }
    }

    fn shows(&self, r: &ORow) -> bool {
        r.deleted_at.is_none() && (r.complete || !self.replica)
    }

    fn live(&self) -> impl Iterator<Item = (&RowKey, &ORow)> {
        self.rows.iter().filter(|(_, r)| self.shows(r))
    }

    fn get(&self, key: &RowKey) -> Option<Proj> {
        self.rows.get(key).filter(|r| self.shows(r)).map(oracle_proj)
    }

    fn scan(&self, model: &str, lo: Option<&str>, hi: Option<&str>, filter: Option<&BTreeSet<String>>) -> Vec<(RowKey, Proj)> {
        self.live()
            .filter(|(k, _)| k.model == model)
            .filter(|(k, _)| lo.is_none_or(|l| k.id.as_str() >= l))
            .filter(|(k, _)| hi.is_none_or(|h| k.id.as_str() < h))
            .filter(|(_, r)| allows(filter, &r.groups))
            .map(|(k, r)| (k.clone(), oracle_proj(r)))
            .collect()
    }

    fn index_keys(key: &RowKey, row: &ORow) -> Vec<(String, String)> {
        // (Called on rows the oracle shows.)
        if key.model != "Todo" || row.deleted_at.is_some() {
            return Vec::new();
        }
        let idx = |name: &str| match row.fields.get(name) {
            Some(OVal::Scalar(v)) => index_str(v),
            _ => None,
        };
        let mut out = Vec::new();
        let (team, status) = (idx("teamId"), idx("status"));
        if let Some(t) = &team {
            out.push(("teamId".to_string(), t.clone()));
        }
        if let Some(s) = &status {
            out.push(("status".to_string(), s.clone()));
        }
        if let (Some(t), Some(s)) = (team, status) {
            out.push(("team_status".to_string(), format!("{t}\x1f{s}")));
        }
        out
    }

    fn scan_index(&self, index: &str, value: &str, filter: Option<&BTreeSet<String>>) -> Vec<(RowKey, Proj)> {
        self.live()
            .filter(|(k, r)| {
                Self::index_keys(k, r)
                    .iter()
                    .any(|(n, v)| n == index && v == value)
            })
            .filter(|(_, r)| allows(filter, &r.groups))
            .map(|(k, r)| (k.clone(), oracle_proj(r)))
            .collect()
    }

    fn scan_group(&self, group: &str, model: Option<&str>) -> Vec<(RowKey, Proj)> {
        self.live()
            .filter(|(k, r)| r.groups.contains(group) && model.is_none_or(|m| k.model == m))
            .map(|(k, r)| (k.clone(), oracle_proj(r)))
            .collect()
    }
}

fn index_str(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::Bool(b) => Some(if *b { "1" } else { "0" }.to_string()),
        Value::I64(i) => Some(i.to_string()),
        Value::String(s) => Some(s.clone()),
        other => panic!("index fields only hold simple values, got {other:?}"),
    }
}

fn allows(filter: Option<&BTreeSet<String>>, groups: &BTreeSet<String>) -> bool {
    filter.is_none_or(|f| groups.is_empty() || groups.iter().any(|g| f.contains(g)))
}

/// Comparable projection of a live row: field values (no per-field seqs) and groups.
type Proj = (BTreeMap<String, OVal>, BTreeSet<String>);

fn oracle_proj(r: &ORow) -> Proj {
    (r.fields.clone(), r.groups.clone())
}

fn engine_proj(r: &RowState) -> Proj {
    let fields = r
        .fields
        .iter()
        .map(|(k, e)| {
            let v = match &e.value {
                FieldValue::Scalar(v) => OVal::Scalar(v.clone()),
                FieldValue::Crdt(c) => OVal::Crdt {
                    checkpoint: c.checkpoint.clone(),
                    covered: c.checkpoint_covered_seq,
                    updates: c.updates.iter().cloned().collect(),
                },
            };
            (k.clone(), v)
        })
        .collect();
    (fields, r.sync_groups.clone())
}

// ===========================================================================
// Actions
// ===========================================================================

#[derive(Debug, Clone)]
enum OpSpec {
    Put {
        key: RowKey,
        fields: Vec<(String, Value)>,
        groups: Vec<String>,
    },
    Patch {
        key: RowKey,
        fields: Vec<(String, Value)>,
        groups: Option<Vec<String>>,
    },
    Delete {
        key: RowKey,
        groups: Option<Vec<String>>,
    },
    Crdt {
        key: RowKey,
        update: Vec<u8>,
        groups: Option<Vec<String>>,
    },
    Checkpoint {
        key: RowKey,
        checkpoint: Vec<u8>,
        back: u64,
    },
    Batch {
        primary: RowKey,
        ops: Vec<OpSpec>,
        groups: Option<Vec<String>>,
    },
}

impl OpSpec {
    fn key(&self) -> RowKey {
        match self {
            OpSpec::Put { key, .. }
            | OpSpec::Patch { key, .. }
            | OpSpec::Delete { key, .. }
            | OpSpec::Crdt { key, .. }
            | OpSpec::Checkpoint { key, .. } => key.clone(),
            OpSpec::Batch { primary, .. } => primary.clone(),
        }
    }

    fn explicit_groups(&self) -> bool {
        match self {
            OpSpec::Put { groups, .. } => !groups.is_empty(),
            OpSpec::Patch { groups, .. } | OpSpec::Delete { groups, .. } | OpSpec::Crdt { groups, .. } => {
                groups.as_ref().is_some_and(|g| !g.is_empty())
            }
            _ => false,
        }
    }

    fn to_op(&self) -> MutationOp {
        let mk = |k: &RowKey| (k.model.clone(), k.id.clone());
        match self {
            OpSpec::Put { key, fields, groups } => {
                let (model, id) = mk(key);
                MutationOp::Put {
                    model,
                    id,
                    fields: fields.iter().cloned().collect(),
                    sync_groups: groups.clone(),
                }
            }
            OpSpec::Patch { key, fields, groups } => {
                let (model, id) = mk(key);
                MutationOp::Patch {
                    model,
                    id,
                    fields: fields.iter().cloned().collect(),
                    sync_groups: groups.clone(),
                }
            }
            OpSpec::Delete { key, groups } => {
                let (model, id) = mk(key);
                MutationOp::Delete {
                    model,
                    id,
                    sync_groups: groups.clone(),
                }
            }
            OpSpec::Crdt { key, update, groups } => {
                let (model, id) = mk(key);
                MutationOp::CrdtUpdate {
                    model,
                    id,
                    field: "body".into(),
                    update: update.clone(),
                    sync_groups: groups.clone(),
                }
            }
            OpSpec::Checkpoint { .. } => unreachable!("checkpoints need the commit seq"),
            OpSpec::Batch { primary, ops, groups } => {
                let (model, id) = mk(primary);
                MutationOp::Batch {
                    model,
                    id,
                    ops: ops.iter().map(|o| o.to_op_at(0)).collect(),
                    sync_groups: groups.clone(),
                }
            }
        }
    }

    /// Checkpoint ops embed `covered_seq = seq - back`, so they need the seq.
    fn to_op_at(&self, seq: u64) -> MutationOp {
        match self {
            OpSpec::Checkpoint {
                key,
                checkpoint,
                back,
            } => MutationOp::CrdtCheckpoint {
                model: key.model.clone(),
                id: key.id.clone(),
                field: "body".into(),
                checkpoint: checkpoint.clone(),
                covered_seq: seq.saturating_sub(*back),
                sync_groups: None,
            },
            OpSpec::Batch { primary, ops, groups } => MutationOp::Batch {
                model: primary.model.clone(),
                id: primary.id.clone(),
                ops: ops.iter().map(|o| o.to_op_at(seq)).collect(),
                sync_groups: groups.clone(),
            },
            other => other.to_op(),
        }
    }
}

type Fields = Vec<(String, Value)>;
/// A row to import or hydrate: key, scalar fields, sync groups.
type SeedRow = (RowKey, Fields, Vec<String>);

#[derive(Debug, Clone)]
enum Action {
    Op(OpSpec),
    /// A server event of partition `p{n}` (`apply_server_batch` with a
    /// `partition_id`): puts record their partition, deletes from another
    /// partition than the live row's are a move's and skipped.
    PartOp(OpSpec, u8),
    Flush,
    Compact,
    CompactMigrate,
    Import(Vec<SeedRow>),
    Hydrate(Vec<SeedRow>, u64),
    Evict(Vec<RowKey>),
    Purge(Vec<String>),
    Reopen,
    /// Hydrate (`false`) or import (`true`) the current confirmed state of
    /// existing rows: a logical no-op that merges memtable state into the
    /// flushed rows under dirty memtable rows.
    Reload(Vec<RowKey>, bool),
    /// `reset_confirmed_state` on both engines: every confirmed row and the
    /// index are dropped, `head_seq` returns to 0.
    Reset,
    /// `checkpoint_memtable` on the engine: the replay log (hydrations,
    /// evictions, WAL) becomes one memtable checkpoint; reads do not change.
    Checkpoint,
    /// Start a resumable job on the engine (ignored when one runs, or when
    /// a frozen memtable waits for its flush and this is not a flush).
    StartJob(JobSpec),
    /// Step the running job `times` times with budgets of `units` units.
    StepJob(u64, u8),
    /// Abandon the running job.
    AbandonJob,
    /// Leave due jobs to the caller (the engine host's mode) or not.
    SetDefer(bool),
    /// Release about this many items of finished jobs' memory (layers,
    /// postings of removed rows, replaced segments).
    Reclaim(usize),
}

#[derive(Debug, Clone)]
enum JobSpec {
    Flush,
    Compact,
    Merge,
    Checkpoint,
    Evict(Vec<RowKey>),
    /// Whatever [`SyncbaseEngine::due_job`] names.
    Due,
}

fn arb_key() -> impl Strategy<Value = RowKey> {
    (prop::sample::select(&MODELS[..]), prop::sample::select(&IDS[..])).prop_map(|(m, i)| RowKey::new(m, i))
}

fn arb_groups() -> impl Strategy<Value = Vec<String>> {
    prop::sample::subsequence(&GROUPS[..], 0..=2).prop_map(|g| g.into_iter().map(String::from).collect())
}

fn arb_fields() -> impl Strategy<Value = Vec<(String, Value)>> {
    let team = prop::sample::select(vec![
        Value::String("eng".into()),
        Value::String("design".into()),
        Value::I64(1),
        Value::Bool(true),
        Value::Null,
    ]);
    let status = prop::sample::select(vec![Value::String("todo".into()), Value::String("done".into())]);
    let title = prop_oneof![
        "[a-z]{0,4}".prop_map(Value::String),
        "[ab]{1,2}( [ab]{1,2}){0,4}".prop_map(Value::String),
        (-5i64..5).prop_map(Value::I64),
        Just(Value::F64(1.5)),
        Just(Value::Bytes(vec![1, 2])),
        Just(Value::Json("{}".into())),
    ];
    (
        prop::option::of(title),
        prop::option::of(team),
        prop::option::of(status),
        prop::option::of((0i64..5).prop_map(Value::I64)),
    )
        .prop_map(|(t, tm, st, v)| {
            [("title", t), ("teamId", tm), ("status", st), ("votes", v)]
                .into_iter()
                .filter_map(|(n, v)| v.map(|v| (n.to_string(), v)))
                .collect()
        })
}

fn arb_simple_op() -> impl Strategy<Value = OpSpec> {
    prop_oneof![
        3 => (arb_key(), arb_fields(), arb_groups()).prop_map(|(key, fields, groups)| OpSpec::Put { key, fields, groups }),
        3 => (arb_key(), arb_fields(), prop::option::of(arb_groups())).prop_map(|(key, fields, groups)| OpSpec::Patch { key, fields, groups }),
        2 => (arb_key(), prop::option::of(arb_groups())).prop_map(|(key, groups)| OpSpec::Delete { key, groups }),
        2 => (arb_key(), prop::collection::vec(0u8..4, 0..3), prop::option::of(arb_groups())).prop_map(|(key, update, groups)| OpSpec::Crdt { key, update, groups }),
        1 => (arb_key(), prop::collection::vec(0u8..4, 0..3), 0u64..4).prop_map(|(key, checkpoint, back)| OpSpec::Checkpoint { key, checkpoint, back }),
    ]
}

fn arb_op() -> impl Strategy<Value = OpSpec> {
    prop_oneof![
        5 => arb_simple_op(),
        1 => (arb_key(), prop::collection::vec(arb_simple_op(), 0..4), prop::option::of(arb_groups()))
            .prop_map(|(primary, ops, groups)| OpSpec::Batch { primary, ops, groups }),
    ]
}

fn arb_seed_rows() -> impl Strategy<Value = Vec<SeedRow>> {
    prop::collection::vec((arb_key(), arb_fields(), arb_groups()), 1..4)
}

fn arb_action() -> impl Strategy<Value = Action> {
    prop_oneof![
        12 => arb_op().prop_map(Action::Op),
        3 => (arb_simple_op(), 1u8..3).prop_map(|(op, p)| Action::PartOp(op, p)),
        2 => Just(Action::Flush),
        1 => Just(Action::Compact),
        1 => Just(Action::CompactMigrate),
        1 => arb_seed_rows().prop_map(Action::Import),
        1 => (arb_seed_rows(), 0u64..3).prop_map(|(r, b)| Action::Hydrate(r, b)),
        1 => prop::collection::vec(arb_key(), 1..3).prop_map(Action::Evict),
        1 => arb_groups().prop_map(Action::Purge),
        1 => Just(Action::Reopen),
        1 => (prop::collection::vec(arb_key(), 1..4), any::<bool>()).prop_map(|(k, i)| Action::Reload(k, i)),
        1 => Just(Action::Reset),
        1 => Just(Action::Checkpoint),
        4 => prop_oneof![
            3 => Just(JobSpec::Flush),
            1 => Just(JobSpec::Compact),
            1 => Just(JobSpec::Merge),
            1 => Just(JobSpec::Checkpoint),
            2 => prop::collection::vec(arb_key(), 1..4).prop_map(JobSpec::Evict),
            1 => Just(JobSpec::Due),
        ]
        .prop_map(Action::StartJob),
        6 => (1u64..6, 1u8..4).prop_map(|(u, t)| Action::StepJob(u, t)),
        1 => Just(Action::AbandonJob),
        1 => any::<bool>().prop_map(Action::SetDefer),
        2 => prop_oneof![Just(1usize), Just(3), Just(70_000)].prop_map(Action::Reclaim),
    ]
}

// ===========================================================================
// Harness
// ===========================================================================

struct Harness {
    engine: Engine,
    diff: Engine,
    oracle: Oracle,
    migrations: Vec<MigrationIR>,
    imports: u32,
    /// Schema variant of `engine` (migrations toggle it; `diff` keeps `schema()`).
    variant: bool,
    /// Keys of the engine's running eviction job: applied to the oracle and
    /// the differential engine when it publishes.
    pending_evict: Option<Vec<RowKey>>,
}

/// Every read the engine exposes, rendered as comparable values.
#[derive(Debug, PartialEq)]
struct Reads {
    gets: Vec<Option<Proj>>,
    many: Vec<Vec<(String, Proj)>>,
    scans: Vec<Vec<(RowKey, Proj)>>,
    indexes: Vec<Vec<(RowKey, Proj)>>,
    counts: Vec<usize>,
    groups: Vec<Vec<(RowKey, Proj)>>,
}

fn filters() -> Vec<Option<BTreeSet<String>>> {
    vec![
        None,
        Some(["g:1".to_string()].into()),
        Some(["g:2".to_string(), "g:3".to_string()].into()),
    ]
}

fn ranges() -> Vec<(Option<&'static str>, Option<&'static str>, Option<usize>)> {
    vec![
        (None, None, None),
        (Some("b"), Some("e"), None),
        (Some("c"), None, Some(2)),
        (None, Some("c"), Some(1)),
    ]
}

fn index_queries() -> Vec<(&'static str, String)> {
    let mut q = Vec::new();
    for t in ["eng", "design", "1"] {
        q.push(("teamId", t.to_string()));
        for s in ["todo", "done"] {
            q.push(("team_status", format!("{t}\x1f{s}")));
        }
    }
    for s in ["todo", "done"] {
        q.push(("status", s.to_string()));
    }
    q
}

fn sync_filter(f: &Option<BTreeSet<String>>) -> Option<SyncFilter> {
    f.as_ref().map(|g| SyncFilter {
        sync_groups: g.clone(),
        subscriptions: BTreeSet::new(),
    })
}

fn engine_reads(e: &Engine) -> Reads {
    let proj_all = |rows: Vec<(RowKey, RowState)>| -> Vec<(RowKey, Proj)> {
        rows.into_iter().map(|(k, r)| (k, engine_proj(&r))).collect()
    };
    let ids: Vec<String> = IDS.iter().map(|s| s.to_string()).collect();
    let mut r = Reads {
        gets: Vec::new(),
        many: Vec::new(),
        scans: Vec::new(),
        indexes: Vec::new(),
        counts: Vec::new(),
        groups: Vec::new(),
    };
    for m in MODELS {
        for id in IDS {
            r.gets.push(e.get(m, id).unwrap().map(|row| engine_proj(&row)));
        }
        r.many.push(
            e.get_many(m, &ids)
                .unwrap()
                .into_iter()
                .map(|(id, row)| (id, engine_proj(&row)))
                .collect(),
        );
        for f in filters() {
            let sf = sync_filter(&f);
            r.scans.push(proj_all(e.scan_model(m, sf.as_ref()).unwrap()));
            for (lo, hi, limit) in ranges() {
                r.scans.push(proj_all(e.scan_range(m, lo, hi, limit, sf.as_ref()).unwrap()));
            }
        }
    }
    for f in filters() {
        let sf = sync_filter(&f);
        for (idx, val) in index_queries() {
            let rows = e.scan_index("Todo", idx, &val, sf.as_ref()).unwrap();
            // The encoded scan (`scanIndex` of a host) reads a point of an
            // `indexed` field from its ordered list: the same rows.
            let frame = e.view().scan_index_frame("Todo", idx, &val, sf.as_ref()).unwrap();
            assert_eq!(syncbase_core::decode_rows(&frame).unwrap(), rows, "scan_index_frame {idx} = {val:?}");
            r.indexes.push(proj_all(rows));
            r.counts.push(e.count_index("Todo", idx, &val, sf.as_ref()).unwrap());
        }
    }
    for g in GROUPS {
        r.groups.push(proj_all(e.scan_sync_group(g, None).unwrap()));
        for m in MODELS {
            r.groups.push(proj_all(e.scan_sync_group(g, Some(m)).unwrap()));
        }
    }
    r
}

fn oracle_reads(o: &Oracle) -> Reads {
    let mut r = Reads {
        gets: Vec::new(),
        many: Vec::new(),
        scans: Vec::new(),
        indexes: Vec::new(),
        counts: Vec::new(),
        groups: Vec::new(),
    };
    for m in MODELS {
        for id in IDS {
            r.gets.push(o.get(&RowKey::new(m, id)));
        }
        r.many.push(
            IDS.iter()
                .filter_map(|id| o.get(&RowKey::new(m, *id)).map(|p| (id.to_string(), p)))
                .collect(),
        );
        for f in filters() {
            r.scans.push(o.scan(m, None, None, f.as_ref()));
            for (lo, hi, limit) in ranges() {
                let mut rows = o.scan(m, lo, hi, f.as_ref());
                if let Some(n) = limit {
                    rows.truncate(n);
                }
                r.scans.push(rows);
            }
        }
    }
    for f in filters() {
        for (idx, val) in index_queries() {
            let rows = o.scan_index(idx, &val, f.as_ref());
            r.counts.push(rows.len());
            r.indexes.push(rows);
        }
    }
    for g in GROUPS {
        r.groups.push(o.scan_group(g, None));
        for m in MODELS {
            r.groups.push(o.scan_group(g, Some(m)));
        }
    }
    r
}

fn seed_row(seq: u64, fields: &[(String, Value)], groups: &[String]) -> RowState {
    let mut row = RowState::default();
    let put = MutationOp::Put {
        model: String::new(),
        id: String::new(),
        fields: fields.iter().cloned().collect(),
        sync_groups: groups.to_vec(),
    };
    apply_primitive_op(&mut row, seq, &put).unwrap();
    row
}

impl Harness {
    fn new() -> Self {
        Self::with_mode(false)
    }

    fn with_mode(replica: bool) -> Self {
        let mut h = Self {
            engine: new_engine(),
            diff: new_engine(),
            oracle: Oracle { replica, ..Oracle::default() },
            migrations: Vec::new(),
            imports: 0,
            variant: false,
            pending_evict: None,
        };
        // Both engines replicas (`set_replica`) or not: in a replica a row only
        // non-put ops made is incomplete and hidden (RFC 0004 section 10.9).
        h.engine.set_replica(replica).unwrap();
        h.diff.set_replica(replica).unwrap();
        h
    }

    /// The running eviction published (a step, or a synchronous call that
    /// finished it): apply it to the oracle and the differential engine.
    fn settle_evict(&mut self) {
        if self.engine.job_kind() == Some(JobKind::Evict) {
            return;
        }
        if let Some(keys) = self.pending_evict.take() {
            self.diff.evict_rows(&keys).unwrap();
            for k in &keys {
                self.oracle.rows.remove(k);
            }
        }
    }

    /// Run the engine's running job (and a frozen memtable's flush) to
    /// completion, for actions that compare reads before and after.
    fn finish_jobs(&mut self) {
        self.engine.finish_jobs().unwrap();
        self.settle_evict();
    }

    /// Seed rows only for keys the oracle has never seen, so the oracle can
    /// model them as a plain `Put` (merging into existing rows is covered by
    /// the merge-law suite).
    fn fresh_seed(&self, rows: &[SeedRow]) -> BTreeMap<RowKey, (Fields, Vec<String>)> {
        rows.iter()
            .filter(|(k, _, _)| !self.oracle.rows.contains_key(k))
            .map(|(k, f, g)| (k.clone(), (f.clone(), g.clone())))
            .collect()
    }

    fn step(&mut self, action: &Action) -> Result<(), TestCaseError> {
        // Synchronous calls that change confirmed rows finish the running job
        // first; a running eviction then publishes before them.
        if self.pending_evict.is_some()
            && matches!(action, Action::Import(_) | Action::Evict(_) | Action::Purge(_) | Action::Reload(_, true))
        {
            self.finish_jobs();
        }
        match action {
            Action::Op(op) => {
                let seq = self.engine.head_seq() + 1;
                let mop = op.to_op_at(seq);
                let ev = self.engine.commit_authoritative(None, mop.clone()).unwrap();
                prop_assert_eq!(ev.seq, seq);
                let dev = self.diff.commit_authoritative(None, mop).unwrap();
                prop_assert_eq!(dev.seq, seq);
                self.oracle.apply(seq, op);
            }
            Action::PartOp(op, p) => {
                let seq = self.engine.head_seq() + 1;
                let part = format!("p{p}");
                let mut ev = CommittedEvent::new(seq, None, op.to_op_at(seq));
                ev.partition_id = Some(part.clone());
                let batch = ServerBatch { events: vec![ev], rejected: vec![], head_seq: seq, ..Default::default() };
                self.engine.apply_server_batch(&batch).unwrap();
                self.diff.apply_server_batch(&batch).unwrap();
                prop_assert_eq!(self.engine.head_seq(), seq);
                self.oracle.apply_in(seq, op, Some(&part));
            }
            Action::Flush => {
                self.finish_jobs();
                // Merges a deferring engine left due would run inside the
                // flush below (when it no longer defers): run them first, so
                // the comparison is about the flush alone.
                while let Some(req) = self.engine.due_job() {
                    self.engine.run_job(req, None).unwrap();
                }
                let s = schema_variant(self.variant);
                let before = inv::flushed_rows(self.engine.objects(), self.engine.manifest());
                let files_before = self.engine.manifest().index.runs.clone();
                self.engine.flush_l0().unwrap();
                let after = inv::flushed_rows(self.engine.objects(), self.engine.manifest());
                for (k, id, now) in inv::unchanged_docs(&s, &before, &after) {
                    prop_assert_eq!(now, Some(id), "{:?} kept its index entries but not its id", k);
                }
                if !inv::any_entries_changed(&s, &before, &after) {
                    prop_assert_eq!(&self.engine.manifest().index.runs, &files_before, "flush without index changes wrote postings");
                }
            }
            Action::Compact => {
                self.finish_jobs();
                let before = engine_reads(&self.engine);
                self.engine.compact_all(0, None).unwrap();
                prop_assert_eq!(engine_reads(&self.engine), before, "compact_all changed reads");
            }
            Action::CompactMigrate => {
                self.finish_jobs();
                let before = engine_reads(&self.engine);
                let from = self.engine.schema_version();
                self.migrations.push(MigrationIR {
                    from_version: from,
                    to_version: from + 1,
                    steps: vec![MigrationStepIR::Reindex { model: "Todo".into() }],
                });
                self.variant = !self.variant;
                self.engine
                    .compact_all_with_migrations(schema_variant(self.variant), from + 1, &self.migrations, 0, None)
                    .unwrap();
                prop_assert_eq!(self.engine.schema_version(), from + 1);
                prop_assert_eq!(engine_reads(&self.engine), before, "migration compaction changed reads");
            }
            Action::Import(rows) => {
                let fresh = self.fresh_seed(rows);
                if fresh.is_empty() {
                    return Ok(());
                }
                let seq = self.engine.head_seq().max(1);
                let built: BTreeMap<RowKey, RowState> =
                    fresh.iter().map(|(k, (f, g))| (k.clone(), seed_row(seq, f, g))).collect();
                self.imports += 1;
                let id = format!("imp-{}", self.imports);
                let (bytes, _) = SegmentBuilder::default().build(&id, 0, &built, &schema());
                self.engine.import_segment(bytes.clone(), id.clone(), 0).unwrap();
                self.diff.import_segment(bytes, id, 0).unwrap();
                for (k, (f, g)) in &fresh {
                    self.oracle.apply(seq, &OpSpec::Put { key: k.clone(), fields: f.clone(), groups: g.clone() });
                }
            }
            Action::Hydrate(rows, bump) => {
                let fresh = self.fresh_seed(rows);
                let seq = self.engine.head_seq().max(1);
                let built: Vec<(RowKey, RowState)> =
                    fresh.iter().map(|(k, (f, g))| (k.clone(), seed_row(seq, f, g))).collect();
                let head = Some(seq + bump);
                self.engine.hydrate_rows(&built, head).unwrap();
                self.diff.hydrate_rows(&built, head).unwrap();
                for (k, (f, g)) in &fresh {
                    self.oracle.apply(seq, &OpSpec::Put { key: k.clone(), fields: f.clone(), groups: g.clone() });
                }
            }
            Action::Evict(keys) => {
                self.engine.evict_rows(keys).unwrap();
                self.diff.evict_rows(keys).unwrap();
                for k in keys {
                    self.oracle.rows.remove(k);
                }
            }
            Action::Purge(allowed) => {
                let allowed: BTreeSet<String> = allowed.iter().cloned().collect();
                self.engine.purge_unauthorized_rows(&allowed).unwrap();
                self.diff.purge_unauthorized_rows(&allowed).unwrap();
                self.oracle
                    .rows
                    .retain(|_, r| r.groups.is_empty() || r.groups.iter().any(|g| allowed.contains(g)));
            }
            Action::Reload(keys, import) => {
                let rows: BTreeMap<RowKey, RowState> = keys
                    .iter()
                    .filter_map(|k| self.engine.get_raw_confirmed(&k.model, &k.id).unwrap().map(|r| (k.clone(), r)))
                    .collect();
                if rows.is_empty() {
                    return Ok(());
                }
                if *import {
                    self.imports += 1;
                    let id = format!("imp-{}", self.imports);
                    let (bytes, _) = SegmentBuilder::default().build(&id, 0, &rows, &schema());
                    self.engine.import_segment(bytes.clone(), id.clone(), 0).unwrap();
                    self.diff.import_segment(bytes, id, 0).unwrap();
                } else {
                    let rows: Vec<(RowKey, RowState)> = rows.into_iter().collect();
                    self.engine.hydrate_rows(&rows, None).unwrap();
                    self.diff.hydrate_rows(&rows, None).unwrap();
                }
            }
            Action::Checkpoint => {
                self.finish_jobs();
                let before = engine_reads(&self.engine);
                self.engine.checkpoint_memtable().unwrap();
                prop_assert_eq!(engine_reads(&self.engine), before, "checkpoint changed reads");
                prop_assert!(syncbase_core::WalStore::read_from(self.engine.wal(), 0).unwrap().iter().all(|e| e.seq > self.engine.head_seq()));
            }
            Action::Reset => {
                // The reset abandons a running eviction.
                self.pending_evict = None;
                self.engine.reset_confirmed_state().unwrap();
                self.diff.reset_confirmed_state().unwrap();
                self.oracle.rows.clear();
                prop_assert_eq!(self.engine.head_seq(), 0);
                prop_assert!(self.engine.manifest().index.runs.is_empty());
            }
            Action::Reopen => {
                // A crash: whatever job runs is lost after its last step.
                self.pending_evict = None;
                let defer = self.engine.job_kind().is_some();
                let engine = std::mem::replace(&mut self.engine, new_engine());
                let (objects, wal) = engine.into_stores();
                self.engine = SyncbaseEngine::open(schema_variant(self.variant), objects, wal).unwrap();
                self.engine.set_defer_jobs(defer);
                prop_assert_eq!(orphans(&self.engine), Vec::<String>::new(), "objects left after reopen");
            }
            Action::StartJob(spec) => {
                let req = match spec {
                    JobSpec::Flush => JobRequest::Flush,
                    JobSpec::Compact => JobRequest::Compact { tombstone_watermark: 0 },
                    JobSpec::Merge => JobRequest::IndexMerge { force: true },
                    JobSpec::Checkpoint => JobRequest::Checkpoint,
                    JobSpec::Evict(keys) => JobRequest::Evict {
                        keys: keys.iter().cloned().collect(),
                        allowed_groups: None,
                    },
                    JobSpec::Due => match self.engine.due_job() {
                        Some(r) => r,
                        None => return self.check(),
                    },
                };
                let evict = match &req {
                    JobRequest::Evict { keys, .. } => Some(keys.iter().cloned().collect()),
                    _ => None,
                };
                let busy = self.engine.job_kind().is_some()
                    || (self.engine.has_frozen_memtable() && req != JobRequest::Flush);
                let started = self.engine.start_job(req);
                prop_assert_eq!(started.is_err(), busy, "start_job refused or accepted wrongly");
                if let (Ok(true), Some(keys)) = (started, evict) {
                    self.pending_evict = Some(keys);
                }
            }
            Action::StepJob(units, times) => {
                for _ in 0..*times {
                    let step = self.engine.step_job(&mut StepBudget::units(*units)).unwrap();
                    if let JobStep::Done(d) = &step {
                        if d.kind == JobKind::Evict {
                            self.settle_evict();
                        }
                    }
                    if matches!(step, JobStep::Idle) {
                        break;
                    }
                    // Reads between steps equal the oracle.
                    self.check()?;
                }
            }
            Action::AbandonJob => {
                if self.engine.job_kind() == Some(JobKind::Evict) {
                    self.pending_evict = None;
                }
                self.engine.abandon_job();
                prop_assert_eq!(orphans(&self.engine), Vec::<String>::new(), "abandoned job left objects");
            }
            Action::SetDefer(d) => self.engine.set_defer_jobs(*d),
            Action::Reclaim(max) => {
                self.engine.reclaim_step(*max);
            }
        }
        // A synchronous action may have finished a running eviction.
        self.settle_evict();
        self.check()
    }

    fn check(&self) -> Result<(), TestCaseError> {
        let expected = oracle_reads(&self.oracle);
        prop_assert_eq!(&engine_reads(&self.engine), &expected, "engine vs oracle");
        prop_assert_eq!(&engine_reads(&self.diff), &expected, "differential engine vs oracle");
        prop_assert_eq!(self.engine.head_seq(), self.diff.head_seq());

        // Raw confirmed state (tombstones included) matches the oracle.
        let exported = self.engine.export_confirmed_rows(true).unwrap();
        // With the partition of each row's last put (RFC 0004 section 10.9).
        type Raw = Vec<(RowKey, bool, Option<String>)>;
        let raw: Raw = exported.iter().map(|(k, r)| (k.clone(), r.is_deleted(), r.partition.clone())).collect();
        let oracle_raw: Raw =
            self.oracle.rows.iter().map(|(k, r)| (k.clone(), !self.oracle.shows(r), r.partition.clone())).collect();
        prop_assert_eq!(&raw, &oracle_raw);
        for (k, r) in &exported {
            let got = self.engine.get_raw_confirmed(&k.model, &k.id).unwrap().unwrap();
            prop_assert_eq!(engine_proj(&got), engine_proj(r));
        }

        // RFC 0003 index invariants over both engines' flushed rows.
        inv::check(self.engine.objects(), self.engine.manifest(), &schema_variant(self.variant), self.engine.index_deleted())
            .map_err(|e| TestCaseError::fail(format!("engine index: {e}")))?;
        inv::check(self.diff.objects(), self.diff.manifest(), &schema(), self.diff.index_deleted())
            .map_err(|e| TestCaseError::fail(format!("differential engine index: {e}")))?;

        // With no job running, the store holds only what the manifest names.
        if self.engine.job_kind().is_none() {
            prop_assert_eq!(orphans(&self.engine), Vec::<String>::new(), "orphan objects");
        }

        // Every manifest segment exists and decodes.
        for seg in &self.engine.manifest().segments {
            let footer = SegmentReader::read_footer(self.engine.objects(), &seg.id).unwrap();
            for row in SegmentReader::iter_rows(self.engine.objects(), seg.id.clone(), footer) {
                row.unwrap();
            }
        }
        Ok(())
    }
}

/// Engine-made objects the manifest does not name.
fn orphans(e: &Engine) -> Vec<String> {
    let m = e.manifest();
    let mut named: BTreeSet<String> = m.segments.iter().map(|s| s.id.clone()).collect();
    named.extend(m.replay.iter().map(|r| r.object.clone()));
    named.extend(m.index.files().map(|f| syncbase_core::index::index_object_key(&f.id)));
    // Replaced segments are deleted a step at a time after the manifest that
    // dropped them; none of them may be named.
    let releasing: BTreeSet<String> = e.objects_pending_release().into_iter().collect();
    assert!(releasing.iter().all(|k| !named.contains(k)), "a named segment is queued for release");
    e.objects()
        .list_prefix("")
        .unwrap()
        .into_iter()
        .filter(|k| !k.starts_with("imp-") && !named.contains(k) && !releasing.contains(k))
        .collect()
}

proptest! {
    #![proptest_config(cfg(64))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn engine_matches_oracle_and_differential_engine(actions in prop::collection::vec(arb_action(), 1..40), replica in any::<bool>()) {
        let mut h = Harness::with_mode(replica);
        for action in &actions {
            h.step(action)?;
        }
        // A final reopen + flush + compact must not change anything either.
        h.step(&Action::SetDefer(false))?;
        h.step(&Action::Reopen)?;
        h.step(&Action::Flush)?;
        h.step(&Action::Compact)?;
    }
}

/// Found by this suite (RFC 0004 section 10.8): a flush that freed the document ids of its
/// rows before publishing lost the id of a row deleted after that, so the row's postings
/// stayed with no live row and no delete.
#[test]
fn regression_a_row_deleted_late_in_a_flush_keeps_its_document_id() {
    let mut h = Harness::new();
    let key = RowKey::new("Todo", "d");
    for step in [
        Action::Op(OpSpec::Patch {
            key: key.clone(),
            fields: vec![("teamId".into(), Value::String("eng".into())), ("status".into(), Value::String("todo".into()))],
            groups: None,
        }),
        Action::StartJob(JobSpec::Flush),
        Action::StepJob(4, 3),
        Action::Op(OpSpec::Delete { key, groups: None }),
        Action::Flush,
    ] {
        h.step(&step).unwrap();
    }
}

/// RFC 0004 section 10.9: a row records the partition of its last put, so a
/// cross-partition move's source delete arriving after the destination's put
/// leaves the row, also once the row was flushed and the engine reopened
/// (the host's in-memory map forgot it on a restart). A delete from the
/// row's own partition still removes it.
#[test]
fn a_moved_rows_source_delete_leaves_it_after_a_flush_and_a_reopen() {
    let mut h = Harness::new();
    let key = RowKey::new("Todo", "a");
    let put = |p: u8, t: &str| {
        Action::PartOp(OpSpec::Put { key: key.clone(), fields: vec![("title".into(), Value::String(t.into()))], groups: vec![] }, p)
    };
    for step in [put(1, "in p1"), put(2, "moved to p2"), Action::Flush, Action::Compact, Action::Reopen] {
        h.step(&step).unwrap();
    }
    h.step(&Action::PartOp(OpSpec::Delete { key: key.clone(), groups: None }, 1)).unwrap();
    let row = h.engine.get("Todo", "a").unwrap().expect("the move's source delete left the row");
    assert_eq!(row.partition.as_deref(), Some("p2"));
    h.step(&Action::PartOp(OpSpec::Delete { key: key.clone(), groups: None }, 2)).unwrap();
    assert!(h.engine.get("Todo", "a").unwrap().is_none());
}

/// Found by this suite: `import_segment` advanced `flushed_seq`, so reopen
/// skipped the unflushed WAL event that created `Note/a`.
#[test]
fn regression_import_does_not_skip_unflushed_wal_on_reopen() {
    let mut h = Harness::new();
    for step in [
        Action::Op(OpSpec::Put { key: RowKey::new("Note", "a"), fields: vec![], groups: vec![] }),
        Action::Import(vec![(RowKey::new("Note", "b"), vec![], vec![])]),
        Action::Reopen,
    ] {
        h.step(&step).unwrap();
    }
}

/// Found by this suite: after a schema migration, importing an older-version
/// segment made every later `compact_all` fail with "no migration path".
#[test]
fn regression_compact_all_with_mixed_schema_versions() {
    let mut h = Harness::new();
    for step in [
        Action::CompactMigrate,
        Action::Import(vec![(RowKey::new("Note", "a"), vec![], vec![])]),
        Action::Op(OpSpec::Put { key: RowKey::new("Note", "b"), fields: vec![], groups: vec![] }),
        Action::Flush,
        Action::Op(OpSpec::Delete { key: RowKey::new("Note", "a"), groups: None }),
        Action::Flush,
        Action::Compact,
        Action::CompactMigrate,
    ] {
        h.step(&step).unwrap();
    }
}

/// Edits to unindexed fields only (votes, CRDT body) keep every document id
/// and write no index file; an indexed edit writes one.
#[test]
fn unindexed_edits_write_no_postings() {
    let mut h = Harness::new();
    let todo = RowKey::new("Todo", "a");
    let put = OpSpec::Put {
        key: todo.clone(),
        fields: vec![("title".into(), Value::String("ab ab b".into())), ("teamId".into(), Value::String("eng".into()))],
        groups: vec!["g:1".into()],
    };
    h.step(&Action::Op(put)).unwrap();
    h.step(&Action::Flush).unwrap();
    assert_eq!(h.engine.manifest().index.runs.len(), 1);
    let files = h.engine.manifest().index.runs.clone();
    for step in [
        Action::Op(OpSpec::Patch { key: todo.clone(), fields: vec![("votes".into(), Value::I64(3))], groups: None }),
        Action::Op(OpSpec::Crdt { key: todo.clone(), update: vec![1], groups: None }),
        Action::Flush,
        Action::Compact,
    ] {
        h.step(&step).unwrap();
    }
    assert_eq!(h.engine.manifest().index.runs, files, "unindexed edits wrote postings");
    // A sync-group change is an index change.
    h.step(&Action::Op(OpSpec::Patch { key: todo.clone(), fields: vec![], groups: Some(vec!["g:2".into()]) })).unwrap();
    h.step(&Action::Flush).unwrap();
    assert_eq!(h.engine.manifest().index.runs.len(), 2);
    assert_eq!(h.engine.index_deleted().get("Todo").map(|s| s.to_vec()), Some(vec![0]));
    assert_eq!(h.engine.manifest().index.next_doc_id.get("Todo"), Some(&2));
    let stats = &h.engine.manifest().index.stats["Todo"]["title"];
    assert_eq!((stats.docs, stats.tokens), (1, 3));
}

/// Nine flushes of indexed edits trigger the tier-0 merge (8 runs) into one
/// run of tier 1. Its inputs are every run, so every delete entry lies in an
/// input's range and is dropped; invariants hold throughout (checked by
/// `step`).
#[test]
fn l0_fan_in_merges_and_resets_the_delete_set() {
    let mut h = Harness::new();
    for i in 0..9 {
        let put = OpSpec::Put {
            key: RowKey::new("Todo", IDS[i % 2]),
            fields: vec![("title".into(), Value::String(format!("a{i}")))],
            groups: vec![],
        };
        h.step(&Action::Op(put)).unwrap();
        h.step(&Action::Flush).unwrap();
    }
    let runs = &h.engine.manifest().index.runs;
    assert_eq!(runs.iter().map(|r| r.tier).collect::<Vec<_>>(), vec![1, 0], "{runs:?}");
    // The merge consumed files 1..=8 (ids 0..=7); the ninth (id 8 for Todo/a)
    // deletes id 6.
    assert_eq!(h.engine.index_deleted().get("Todo").map(|s| s.to_vec()), Some(vec![6]));
    h.step(&Action::Reopen).unwrap();
    h.step(&Action::Compact).unwrap();
}

/// Found by this suite (PROPTEST_CASES=1500, about one run in three): segment
/// ids `seg-hyd-<num>` and `seg-l0-<num>` were unique only while the counter
/// stayed at most `generation + 1`, which reopen assumes. Index file ids
/// consume the same counter, so after a migration compaction and a hydration
/// the reopened engine named its next hydration segment like an existing
/// one and overwrote it: `Note/d`'s hydrated version vanished while its
/// index file still held a live `__doc` entry for it.
#[test]
fn regression_reopen_never_reuses_a_hydration_segment_id() {
    let mut h = Harness::new();
    let (a, b, d) = (RowKey::new("Note", "a"), RowKey::new("Note", "b"), RowKey::new("Note", "d"));
    for step in [
        Action::Op(OpSpec::Batch {
            primary: a.clone(),
            ops: vec![OpSpec::Crdt { key: d.clone(), update: vec![], groups: None }],
            groups: None,
        }),
        Action::Import(vec![(a, vec![], vec![])]),
        Action::CompactMigrate,
        Action::Reload(vec![d], false),
        Action::Reopen,
        Action::Hydrate(vec![(b, vec![], vec![])], 0),
    ] {
        h.step(&step).unwrap();
    }
}

/// Same cause, losing a hydrated row outright: the hydration of `Todo/a`
/// after reopen overwrote the segment holding `Note/a`.
#[test]
fn regression_reopen_after_hydration_keeps_hydrated_rows() {
    let mut h = Harness::new();
    let c = RowKey::new("Note", "c");
    for step in [
        Action::Op(OpSpec::Put { key: c.clone(), fields: vec![], groups: vec![] }),
        Action::Reload(vec![c], true),
        Action::CompactMigrate,
        Action::Hydrate(vec![(RowKey::new("Note", "a"), vec![], vec![])], 0),
        Action::Reopen,
        Action::Hydrate(vec![(RowKey::new("Todo", "a"), vec![], vec![])], 0),
    ] {
        h.step(&step).unwrap();
    }
}

/// Hydrated rows live in the memtable until a flush: a reopen between the
/// hydration and the flush, with WAL events and an eviction in between and a
/// checkpoint, must rebuild the same memtable and index the same rows.
#[test]
fn reopen_between_hydration_and_flush_keeps_rows_and_index() {
    let mut h = Harness::new();
    let (a, b, c) = (RowKey::new("Todo", "a"), RowKey::new("Todo", "b"), RowKey::new("Note", "c"));
    let title = |s: &str| vec![("title".to_string(), Value::String(s.into()))];
    for step in [
        Action::Op(OpSpec::Put { key: c.clone(), fields: title("x"), groups: vec![] }),
        Action::Flush,
        Action::Hydrate(vec![(a.clone(), title("hydrated a"), vec![]), (b.clone(), title("hydrated b"), vec![])], 1),
        Action::Op(OpSpec::Put { key: a.clone(), fields: title("wal a"), groups: vec![] }),
        Action::Evict(vec![b.clone()]),
        Action::Reopen,
        Action::Reload(vec![a.clone(), c.clone()], false),
        Action::Checkpoint,
        Action::Hydrate(vec![(b, title("again"), vec![])], 0),
        Action::Reopen,
        Action::Flush,
        Action::Reopen,
    ] {
        h.step(&step).unwrap();
    }
}

/// A crash after every step of every job kind (RFC 0004 section 10.3): the
/// job is started on a store with flushed rows, index runs, memtable rows,
/// hydrations and evictions, stepped `k` times by one unit (with writes
/// between steps), and the engine is dropped and reopened. The reopened
/// engine equals the oracle and the store holds only named objects
/// (checked by `step`); `k` grows until the job publishes within `k` steps.
#[test]
#[ignore = "exhaustive crash verification: run explicitly with cargo test --workspace --release -- --ignored"]
fn crash_after_every_step_of_every_job_kind() {
    let title = |s: &str| vec![("title".to_string(), Value::String(s.into())), ("teamId".to_string(), Value::String("eng".into()))];
    let put = |m: &str, id: &str, t: &str| Action::Op(OpSpec::Put { key: RowKey::new(m, id), fields: title(t), groups: vec!["g:1".into()] });
    let mut setup = vec![Action::SetDefer(true)];
    for (i, id) in IDS.iter().enumerate() {
        setup.push(put("Todo", id, &format!("a{i} b")));
        setup.push(put("Note", id, "x"));
        if i % 2 == 1 {
            setup.push(Action::Flush);
        }
    }
    for id in IDS {
        setup.push(put("Note", id, "unflushed"));
    }
    setup.push(put("Todo", "a", "changed a"));
    setup.push(Action::Hydrate(vec![(RowKey::new("Todo", "z"), title("z"), vec![])], 1));
    setup.push(Action::Evict(vec![RowKey::new("Note", "f")]));
    let between = |i: u32| put("Todo", IDS[i as usize % IDS.len()], &format!("w{i}"));
    let specs = [
        JobSpec::Flush,
        JobSpec::Compact,
        JobSpec::Merge,
        JobSpec::Checkpoint,
        JobSpec::Evict(vec![RowKey::new("Todo", "b"), RowKey::new("Todo", "a"), RowKey::new("Note", "c")]),
    ];
    for spec in specs {
        let mut published_at = None;
        for k in 0..400u32 {
            let mut h = Harness::new();
            for a in &setup {
                h.step(a).unwrap();
            }
            h.step(&Action::StartJob(spec.clone())).unwrap();
            assert!(h.engine.job_kind().is_some(), "{spec:?} did not start");
            let mut done = false;
            for i in 0..k {
                h.step(&Action::StepJob(1, 1)).unwrap();
                if h.engine.job_kind().is_none() {
                    done = true;
                    break;
                }
                if i % 3 == 0 {
                    h.step(&between(i)).unwrap();
                }
            }
            h.step(&Action::Reopen).unwrap();
            h.step(&Action::Flush).unwrap();
            h.step(&Action::Reopen).unwrap();
            if done {
                published_at = Some(k);
                break;
            }
        }
        let steps = published_at.unwrap_or_else(|| panic!("{spec:?} never published"));
        assert!(steps > 3, "{spec:?} published after {steps} steps: not resumable");
    }
}
