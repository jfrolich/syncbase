//! Tests of the executor: a differential suite against a brute-force oracle
//! over random engine workloads (flushed rows through index files, in-memory
//! rows through their layer postings), I/O properties, fuzzing of supplied
//! bytes, and the shared scoring vectors.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;

use super::score::{det_ln, quantized_len, ScoreStats, B, K1};
use super::*;
use crate::engine::{SyncbaseEngine, TailView};
use crate::ids::rid;
use crate::index::IndexBytes;
use crate::layer::ReadView;
use crate::mutation::{apply_primitive_op, CommittedEvent, MutationOp};
use crate::protocol::{ServerBatch, SyncFilter};
use crate::query::ast::{
    AggregateSpec, FilterExpr, GroupForm, GroupKey, MeasureKind, MeasureSpec, NullsOrder,
    QueryLimits, QuerySpec, SortDirection, SortField,
};
use crate::query::canonical::{compare_values, ORDERED_KEY_MAX_CHARS};
use crate::query::exec::eval_filter_in;
use super::partitioned::{PartitionedExecution, PartitionedKind, PartitionedOutput};
use super::view_exec::{self, ViewJob};
use crate::schema::{
    tokenize_full_text_counts, FieldSchema, FieldType, IndexSchema,
    ModelSchema, SchemaDescriptor,
};
use crate::schema_ir::{MigrationIR, MigrationStepIR};
use crate::segment::SegmentBuilder;
use crate::storage::{MemoryObjectStore, MemoryWalStore, ObjectStore};
use crate::value::{RowKey, RowState, Value};

const MODEL: &str = "Task";

/// `default_cases`, or `PROPTEST_CASES` when set (the soak).
fn cfg(default_cases: u32) -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default_cases);
    ProptestConfig {
        cases,
        ..ProptestConfig::default()
    }
}
const OTHER: &str = "Note";

fn field(name: &str, field_type: FieldType, indexed: bool, full_text: bool) -> FieldSchema {
    FieldSchema {
        name: name.into(),
        field_type,
        indexed,
        lazy: false,
        crdt_codec: None,
        full_text,
    }
}

/// Indexed, compound-indexed, full-text and unindexed fields. `variant`
/// (toggled by migrations) indexes `weight` and makes `notes` full text.
fn schema_variant(variant: bool) -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: MODEL.into(),
        load_strategy: Default::default(),
        fields: vec![
            field("team", FieldType::String, true, false),
            field("status", FieldType::String, true, false),
            field("rank", FieldType::Number, true, false),
            field("done", FieldType::Boolean, true, false),
            field("title", FieldType::String, false, true),
            field("body", FieldType::String, false, true),
            field("notes", FieldType::String, false, variant),
            field("weight", FieldType::Number, variant, false),
            field("kind", FieldType::String, false, false),
            field("createdAt", FieldType::String, false, false),
        ],
        indexes: vec![
            IndexSchema {
                name: "by_kind".into(),
                fields: vec!["kind".into()],
            },
            IndexSchema {
                name: "by_team_kind".into(),
                fields: vec!["team".into(), "kind".into()],
            },
            // Ordered compound lists: equality on the leading fields, order
            // by the last (an indexed field and an unindexed one).
            IndexSchema {
                name: "by_team_status_rank".into(),
                fields: vec!["team".into(), "status".into(), "rank".into()],
            },
            IndexSchema {
                name: "by_kind_created".into(),
                fields: vec!["kind".into(), "createdAt".into()],
            },
        ],
        allowed_sync_group_prefixes: vec![],
    });
    s.add_model(ModelSchema {
        name: OTHER.into(),
        load_strategy: Default::default(),
        fields: vec![
            field("title", FieldType::String, false, true),
            field("team", FieldType::String, true, false),
        ],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

fn long_status(tail: char) -> String {
    let mut s = "s".repeat(ORDERED_KEY_MAX_CHARS + 40);
    s.push(tail);
    s
}

const WORDS: [&str; 8] = [
    "alpha", "beta", "query", "planner", "Query", "delta", "gamma", "beta",
];

// ---------------------------------------------------------------------------
// Workloads
// ---------------------------------------------------------------------------

fn arb_text() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(WORDS.to_vec()), 0..6).prop_map(|w| w.join(" "))
}

fn arb_rank() -> impl Strategy<Value = Value> {
    prop_oneof![
        4 => prop::sample::select(vec![-3i64, 0, 1, 2, 5, 9_007_199_254_740_993, i64::MIN])
            .prop_map(Value::I64),
        3 => prop::sample::select(vec![-0.0f64, 0.5, 2.0, 5.0, 1e300, f64::NAN, f64::INFINITY])
            .prop_map(Value::F64),
        1 => Just(Value::String("5".into())),
        1 => any::<bool>().prop_map(Value::Bool),
        1 => Just(Value::Null),
    ]
}

fn arb_status() -> impl Strategy<Value = Value> {
    prop_oneof![
        6 => prop::sample::select(vec!["todo", "doing", "done", "do", "sx"])
            .prop_map(|s| Value::String(s.into())),
        2 => prop::sample::select(vec!['a', 'b']).prop_map(|c| Value::String(long_status(c))),
        1 => Just(Value::I64(7)),
        1 => Just(Value::Null),
    ]
}

type Fields = BTreeMap<String, Value>;

fn arb_fields() -> impl Strategy<Value = Fields> {
    (
        (
            prop::option::of(prop::sample::select(vec!["eng", "design", "ops"])),
            prop::option::of(arb_status()),
            prop::option::of(arb_rank()),
            prop::option::of(any::<bool>()),
            prop::option::of(arb_text()),
        ),
        (
            prop::option::of(arb_text()),
            prop::option::of(arb_text()),
            prop::option::of(prop::sample::select(vec![1.0f64, 2.5, -4.0, 8.0])),
            prop::option::of(prop::sample::select(vec!["bug", "chore", "1"])),
            prop::option::of(prop::sample::select(vec!["2026-08-20", "2026-08-21", "x"])),
        ),
    )
        .prop_map(
            |((team, status, rank, done, title), (body, notes, weight, kind, created))| {
                let mut f = Fields::new();
                let mut put = |k: &str, v: Option<Value>| {
                    if let Some(v) = v {
                        f.insert(k.into(), v);
                    }
                };
                put("team", team.map(|v| Value::String(v.into())));
                put("status", status);
                put("rank", rank);
                put("done", done.map(Value::Bool));
                put("title", title.map(Value::String));
                put("body", body.map(Value::String));
                put("notes", notes.map(Value::String));
                put("weight", weight.map(Value::F64));
                put(
                    "kind",
                    kind.map(|k| {
                        if k == "1" {
                            Value::I64(1)
                        } else {
                            Value::String(k.into())
                        }
                    }),
                );
                put("createdAt", created.map(|v| Value::String(v.into())));
                f
            },
        )
}

fn arb_groups() -> impl Strategy<Value = Vec<String>> {
    prop::sample::select(vec![
        vec![],
        vec!["g:a".to_string()],
        vec!["g:b".to_string()],
        vec!["g:a".to_string(), "g:b".to_string()],
    ])
}

fn arb_id() -> impl Strategy<Value = String> {
    (0..14u8).prop_map(|i| rid(&format!("t{i:02}")))
}

fn arb_mutation() -> impl Strategy<Value = MutationOp> {
    prop_oneof![
        5 => (arb_id(), arb_fields(), arb_groups()).prop_map(|(id, fields, sync_groups)| MutationOp::Put {
            model: MODEL.into(),
            id,
            fields,
            sync_groups,
        }),
        4 => (arb_id(), arb_fields(), prop::option::of(arb_groups())).prop_map(
            |(id, fields, sync_groups)| MutationOp::Patch {
                model: MODEL.into(),
                id,
                fields,
                sync_groups,
            }
        ),
        2 => arb_id().prop_map(|id| MutationOp::Delete {
            model: MODEL.into(),
            id,
            sync_groups: None,
        }),
        1 => (arb_id(), arb_text()).prop_map(|(id, t)| MutationOp::Put {
            model: OTHER.into(),
            id,
            fields: [("title".to_string(), Value::String(t))].into(),
            sync_groups: vec![],
        }),
    ]
}

#[derive(Debug, Clone)]
enum WStep {
    Commit(Vec<MutationOp>),
    Flush,
    Compact,
    Migrate,
    Local(MutationOp),
    Fork(MutationOp),
    Hydrate(Vec<(String, Fields, Vec<String>)>),
    Import(Vec<(String, Fields, Vec<String>)>),
    Evict(Vec<String>),
    Purge(Vec<String>),
    Reopen,
    Checkpoint,
    /// Many rows at once, never flushed here: a large in-memory tail.
    Bulk(Vec<(String, Fields, Vec<String>)>),
}

fn arb_seed() -> impl Strategy<Value = Vec<(String, Fields, Vec<String>)>> {
    prop::collection::vec((arb_id(), arb_fields(), arb_groups()), 1..4)
}

fn arb_wstep() -> impl Strategy<Value = WStep> {
    prop_oneof![
        8 => prop::collection::vec(arb_mutation(), 1..5).prop_map(WStep::Commit),
        3 => Just(WStep::Flush),
        1 => Just(WStep::Compact),
        1 => Just(WStep::Migrate),
        2 => arb_mutation().prop_map(WStep::Local),
        2 => arb_mutation().prop_map(WStep::Fork),
        1 => arb_seed().prop_map(WStep::Hydrate),
        1 => arb_seed().prop_map(WStep::Import),
        1 => prop::collection::vec(arb_id(), 1..3).prop_map(WStep::Evict),
        1 => arb_groups().prop_map(WStep::Purge),
        1 => Just(WStep::Reopen),
        1 => Just(WStep::Checkpoint),
        1 => prop::collection::vec(
            ((0..200u16).prop_map(|i| format!("b{i:03}")), arb_fields(), arb_groups()),
            20..80,
        )
        .prop_map(WStep::Bulk),
    ]
}

type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

struct World {
    engine: Option<Engine>,
    seq: u64,
    variant: bool,
    migrations: Vec<MigrationIR>,
    imports: u32,
}

fn seed_row(seq: u64, fields: &Fields, groups: &[String]) -> RowState {
    let mut row = RowState::default();
    let put = MutationOp::Put {
        model: String::new(),
        id: String::new(),
        fields: fields.clone(),
        sync_groups: groups.to_vec(),
    };
    apply_primitive_op(&mut row, seq, &put).unwrap();
    row
}

fn distinct_row(id: &str, seq: u64, rank: i64, group: Value, done: bool) -> TailRow {
    let fields = [("rank".into(), Value::I64(rank)), ("weight".into(), group), ("done".into(), Value::Bool(done))].into();
    TailRow {
        key: RowKey { model: MODEL.into(), id: id.into() },
        row: seed_row(seq, &fields, &[]),
        flushed_doc_id: None,
        flushed_lens: BTreeMap::new(),
    }
}

fn distinct_query(parts: &[Vec<TailRow>], spec: QuerySpec) -> QueryResult {
    let e = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let execute = |kind| {
        let mut job = PartitionedExecution::new(kind, e.schema(), spec.clone(), None, &QueryLimits::default()).unwrap();
        for (i, rows) in parts.iter().enumerate() {
            job.add_partition(&i.to_string(), e.manifest(), rows.clone(), &FooterCache::default()).unwrap();
        }
        let Step::Done(out) = job.step(Vec::new()).unwrap() else { panic!("tail-only query requested a segment") };
        out
    };
    let PartitionedOutput::Query(page) = execute(PartitionedKind::Query) else { unreachable!() };
    let PartitionedOutput::Count(n) = execute(PartitionedKind::Count) else { unreachable!() };
    assert_eq!(page.total, Some(n as usize));
    page
}

fn grouped_spec() -> QuerySpec {
    QuerySpec {
        distinct_by: Some("weight".into()),
        include_total: true,
        ..QuerySpec::new(MODEL).with_filter(FilterExpr::eq("done", Value::Bool(true)))
            .with_sort(vec![SortField::desc("rank")]).with_limit(QueryLimits::default().max_limit)
    }
}

#[test]
fn distinct_by_drops_hidden_rows_before_grouping_and_pages_after_grouping() {
    // The first partition's `x` takes the ID, although it does not match and is older.
    let parts = [vec![
        distinct_row("x", 10, 100, Value::I64(1), false),
        distinct_row("y", 11, 90, Value::I64(1), true),
        distinct_row("z", 12, 60, Value::Null, true),
    ], vec![
        distinct_row("x", 20, 100, Value::I64(1), true),
        distinct_row("runner", 19, 85, Value::I64(1), true),
        distinct_row("r", 21, 80, Value::F64(1.0), true),
        distinct_row("q", 22, 50, Value::Null, true),
    ]];
    let spec = grouped_spec();
    // The aggregate codec keeps integer and float tags distinct.
    assert_eq!(ids_of(&distinct_query(&parts, spec.clone())), ["y", "r", "z"]);
    let first = distinct_query(&parts, spec.clone().with_limit(1));
    assert_eq!(first.total, Some(3));
    let cursor = first.next_cursor.unwrap();
    assert_ne!(cursor.binding_hash, query_binding_hash(&QuerySpec { distinct_by: None, ..spec.clone() }));
    let second = distinct_query(&parts, spec.with_after(cursor));
    assert_eq!(ids_of(&second), ["r", "z"]);
    assert!(!second.has_next);
}

proptest! {
    #![proptest_config(cfg(64))]
    #[test]
    #[ignore = "distinctBy partition differential"]
    fn distinct_by_matches_first_partition_per_id_oracle(
        data in prop::collection::vec((0u8..20, 0u8..7, 0i64..100, any::<bool>()), 1..80),
        ascending in any::<bool>(), wanted in any::<bool>(), limit in 1usize..6, offset in 0usize..3,
    ) {
        for count in [1, 4] {
            let mut parts = vec![BTreeMap::new(); count];
            let mut shown = BTreeMap::new();
            for (n, &(id, group, rank, done)) in data.iter().enumerate() {
                let id = id.to_string();
                parts[n % count].insert(id.clone(), distinct_row(&id, n as u64 + 1, rank, Value::I64(group.into()), done));
                let of = shown.entry(id).or_insert((n % count, rank, group, done));
                if n % count <= of.0 {
                    *of = (n % count, rank, group, done);
                }
            }
            let mut sorted: Vec<_> = shown.into_iter().map(|(id, (_, rank, group, done))| (id, (rank, group, done)))
                .filter(|(_, (_, _, done))| *done == wanted).collect();
            sorted.sort_by_key(|(_, (rank, _, _))| if ascending { *rank } else { -rank });
            let mut groups = BTreeSet::new();
            let expected: Vec<_> = sorted.into_iter().filter(|(_, (_, g, _))| groups.insert(*g))
                .skip(offset).map(|(id, _)| id).collect();
            let tails: Vec<_> = parts.into_iter().map(|p| p.into_values().collect()).collect();
            let sort = if ascending { SortField::asc("rank") } else { SortField::desc("rank") };
            let spec = grouped_spec().with_filter(FilterExpr::eq("done", Value::Bool(wanted)))
                .with_sort(vec![sort]).with_limit(limit);
            let mut page = distinct_query(&tails, spec.clone().with_offset(offset));
            let mut hits = ids_of(&page);
            prop_assert_eq!(page.total, Some(groups.len()));
            while page.has_next {
                prop_assert!(hits.len() < expected.len());
                page = distinct_query(&tails, spec.clone().with_after(page.next_cursor.unwrap()));
                prop_assert_eq!(page.total, Some(groups.len()));
                prop_assert!(!page.hits.is_empty());
                hits.extend(ids_of(&page));
            }
            prop_assert_eq!(hits, expected);
        }
    }
}

impl World {
    fn new() -> Self {
        let mut engine = SyncbaseEngine::open(
            schema_variant(false),
            MemoryObjectStore::new(),
            MemoryWalStore::new(),
        )
        .unwrap();
        engine.create_overlay("fork", false).unwrap();
        Self {
            engine: Some(engine),
            seq: 0,
            variant: false,
            migrations: Vec::new(),
            imports: 0,
        }
    }

    fn engine(&self) -> &Engine {
        self.engine.as_ref().unwrap()
    }

    fn e(&mut self) -> &mut Engine {
        self.engine.as_mut().unwrap()
    }

    fn apply(&mut self, n: usize, step: &WStep) {
        self.apply_inner(n, step);
        // Superseded flushed versions stay masked (a migration once lost
        // masks when renumbered ids collided).
        self.engine().assert_tail_masks();
        // The engine's cached overlay masks equal a fresh computation (they
        // are keyed on layer versions and the flushed state).
        for tv in [TailView::Optimistic, TailView::Overlay("fork")] {
            let v = self.engine().tail_view(tv).unwrap();
            let tail = view_exec::tail(&v, MODEL).unwrap();
            let mut masked = crate::index::DocSet64::new();
            let mut stats: BTreeMap<String, crate::manifest::FieldStats> = BTreeMap::new();
            for m in v.masked.iter().flatten() {
                if let Some(ids) = m.ids.get(MODEL) {
                    masked = masked.union(ids);
                }
                for (f, s) in m.stats.get(MODEL).into_iter().flatten() {
                    let t = stats.entry(f.clone()).or_default();
                    t.docs += s.docs;
                    t.tokens += s.tokens;
                }
            }
            let fresh = view_exec::overlay_masks(&v, MODEL, &mut Default::default()).unwrap();
            masked = masked.union(&fresh.ids);
            for (f, s) in fresh.stats {
                let t = stats.entry(f).or_default();
                t.docs += s.docs;
                t.tokens += s.tokens;
            }
            assert_eq!(tail.masked.to_vec(), masked.to_vec(), "{tv:?} masks");
            assert_eq!(tail.masked_stats, stats, "{tv:?} mask statistics");
        }
    }

    fn apply_inner(&mut self, n: usize, step: &WStep) {
        match step {
            WStep::Commit(ops) => {
                self.seq = self.seq.max(self.engine().head_seq());
                let mut events = Vec::new();
                for op in ops {
                    self.seq += 1;
                    events.push(CommittedEvent::new(self.seq, None, op.clone()));
                }
                let head = self.seq;
                self.e()
                    .apply_server_batch(&ServerBatch {
                        events,
                        rejected: vec![],
                        head_seq: head,
                        ..Default::default()
                    })
                    .unwrap();
            }
            WStep::Flush => {
                self.e().flush_l0().unwrap();
            }
            WStep::Compact => {
                self.e().compact_all(0, None).unwrap();
            }
            WStep::Migrate => {
                let from = self.engine().schema_version();
                self.migrations.push(MigrationIR {
                    from_version: from,
                    to_version: from + 1,
                    steps: vec![MigrationStepIR::Reindex {
                        model: MODEL.into(),
                    }],
                });
                self.variant = !self.variant;
                let schema = schema_variant(self.variant);
                let migrations = self.migrations.clone();
                self.e()
                    .compact_all_with_migrations(schema, from + 1, &migrations, 0, None)
                    .unwrap();
            }
            WStep::Local(op) => {
                let _ = self.e().apply_local(format!("local-{n}"), op.clone());
            }
            WStep::Fork(op) => {
                let _ = self
                    .e()
                    .apply_local_to_overlay("fork", format!("fork-{n}"), op.clone());
            }
            WStep::Hydrate(rows) => {
                // At the head seq, which a WAL event may share: equal-seq
                // ties between hydrated rows and replayed events must resolve
                // like `RowState::merge_from`.
                self.seq = self.seq.max(self.engine().head_seq());
                let seq = self.seq.max(1);
                let built: Vec<(RowKey, RowState)> = rows
                    .iter()
                    .map(|(id, f, g)| (RowKey::new(MODEL, id.as_str()), seed_row(seq, f, g)))
                    .collect();
                self.e().hydrate_rows(&built, None).unwrap();
            }
            WStep::Import(rows) => {
                self.seq = self.seq.max(self.engine().head_seq());
                let seq = self.seq.max(1);
                let built: BTreeMap<RowKey, RowState> = rows
                    .iter()
                    .map(|(id, f, g)| (RowKey::new(MODEL, id.as_str()), seed_row(seq, f, g)))
                    .collect();
                self.imports += 1;
                let id = format!("imp-{}", self.imports);
                let schema = schema_variant(self.variant);
                let (bytes, _) = SegmentBuilder::default()
                    .with_schema_version(self.engine().schema_version())
                    .build(&id, 0, &built, &schema);
                self.e().import_segment(bytes, id, 0).unwrap();
            }
            WStep::Evict(ids) => {
                let keys: Vec<RowKey> =
                    ids.iter().map(|i| RowKey::new(MODEL, i.as_str())).collect();
                self.e().evict_rows(&keys).unwrap();
            }
            WStep::Purge(groups) => {
                let allowed: BTreeSet<String> = groups.iter().cloned().collect();
                self.e().purge_unauthorized_rows(&allowed).unwrap();
            }
            WStep::Checkpoint => self.e().checkpoint_memtable().unwrap(),
            WStep::Bulk(rows) => {
                self.seq = self.seq.max(self.engine().head_seq());
                let mut events = Vec::new();
                for (id, f, g) in rows {
                    self.seq += 1;
                    events.push(CommittedEvent::new(
                        self.seq,
                        None,
                        MutationOp::Put {
                            model: MODEL.into(),
                            id: id.clone(),
                            fields: f.clone(),
                            sync_groups: g.clone(),
                        },
                    ));
                }
                let head = self.seq;
                self.e()
                    .apply_server_batch(&ServerBatch {
                        events,
                        rejected: vec![],
                        head_seq: head,
                        ..Default::default()
                    })
                    .unwrap();
            }
            WStep::Reopen => {
                let (objects, wal) = self.engine.take().unwrap().into_stores();
                let mut engine =
                    SyncbaseEngine::open(schema_variant(self.variant), objects, wal).unwrap();
                engine.create_overlay("fork", false).unwrap();
                self.engine = Some(engine);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

fn arb_scalar() -> impl Strategy<Value = Value> {
    prop_oneof![
        prop::sample::select(vec![-3i64, 0, 2, 5, 9_007_199_254_740_993, i64::MIN])
            .prop_map(Value::I64),
        prop::sample::select(vec![-0.0f64, 0.5, 2.0, 5.0, 1e300, 2.5]).prop_map(Value::F64),
        prop::sample::select(vec![
            "eng", "todo", "do", "done", "sx", "5", "alpha", "bug", "1"
        ])
        .prop_map(|s| Value::String(s.into())),
        prop::sample::select(vec!['a', 'b']).prop_map(|c| Value::String(long_status(c))),
        any::<bool>().prop_map(Value::Bool),
        Just(Value::Null),
    ]
}

fn arb_qfield() -> impl Strategy<Value = String> {
    prop::sample::select(vec![
        "team", "status", "rank", "done", "weight", "title", "notes", "kind", "missing", "_id",
    ])
    .prop_map(str::to_string)
}

fn arb_leaf() -> impl Strategy<Value = FilterExpr> {
    prop_oneof![
        1 => (arb_qfield(), arb_scalar()).prop_map(|(f, v)| FilterExpr::eq(f, v)),
        1 => (arb_qfield(), arb_scalar()).prop_map(|(f, v)| FilterExpr::ne(f, v)),
        1 => (arb_qfield(), prop::collection::vec(arb_scalar(), 0..4)).prop_map(|(f, v)| FilterExpr::is_in(f, v)),
        1 => (arb_qfield(), prop::collection::vec(arb_scalar(), 0..3)).prop_map(|(f, v)| FilterExpr::not_in(f, v)),
        1 => (
            arb_qfield(),
            prop::option::of(arb_scalar().prop_filter("non-null", |v| *v != Value::Null)),
            any::<bool>(),
            prop::option::of(arb_scalar().prop_filter("non-null", |v| *v != Value::Null)),
            any::<bool>(),
        )
            .prop_filter_map("range needs a bound", |(f, lo, lo_inc, hi, hi_inc)| {
                if lo.is_none() && hi.is_none() {
                    return None;
                }
                let (gt, gte) = if lo_inc { (None, lo) } else { (lo, None) };
                let (lt, lte) = if hi_inc { (None, hi) } else { (hi, None) };
                Some(FilterExpr::Range { field: f, gt, gte, lt, lte })
            }),
        1 => (
            prop::sample::select(vec!["status", "team", "title", "rank", "_id", "kind"]),
            prop_oneof![
                prop::sample::select(vec!["", "d", "do", "don", "s", "e", "sss", "7430"]).prop_map(str::to_string),
                Just("s".repeat(ORDERED_KEY_MAX_CHARS + 5)),
            ]
        )
            .prop_map(|(f, p)| FilterExpr::prefix(f, p)),
        4 => (
            prop::option::of(prop::sample::select(vec!["title", "body", "notes", "team"])),
            prop::sample::select(vec![
                "query", "QUERY planner", "alpha beta", "que", "", "zzz", "beta", "gamma delta", "--",
            ])
        )
            .prop_map(|(f, q)| FilterExpr::text(f.map(str::to_string), q)),
        1 => arb_qfield().prop_map(FilterExpr::exists),
        1 => prop::collection::vec(arb_id(), 1..3)
            .prop_map(|ids| FilterExpr::is_in("_id", ids.into_iter().map(Value::String).collect())),
        1 => (prop::sample::select(vec!["eng", "ops"]), prop::sample::select(vec!["bug", "chore"])).prop_map(
            |(t, k)| FilterExpr::and(vec![
                FilterExpr::eq("team", Value::String(t.into())),
                FilterExpr::eq("kind", Value::String(k.into())),
            ])
        ),
        1 => Just(FilterExpr::All),
    ]
}

/// Sorted pages a compound index answers: equality on its leading fields
/// (lossy and non-string values included), maybe another clause, ordered by
/// its last field.
fn arb_compound_spec() -> impl Strategy<Value = QuerySpec> {
    let team_status = (prop::sample::select(vec!["eng", "design", "ops"]), arb_status()).prop_map(|(t, s)| {
        vec![FilterExpr::eq("team", Value::String(t.into())), FilterExpr::eq("status", s)]
    });
    let kind = arb_scalar().prop_map(|k| vec![FilterExpr::eq("kind", k)]);
    let pick = prop_oneof![
        2 => team_status.prop_map(|c| (c, "rank")),
        1 => kind.prop_map(|c| (c, "createdAt")),
    ];
    (
        pick,
        prop::option::of(arb_leaf()),
        any::<bool>(),
        prop::sample::select(vec![NullsOrder::Last, NullsOrder::Last, NullsOrder::First]),
        prop::option::of(prop::sample::select(vec!["_id", "title", "rank"])),
        prop::option::of(1..5usize),
        prop::option::of(0..3usize),
        prop::sample::select(vec![false, false, true]),
    )
        .prop_map(|((mut clauses, field), extra, desc, nulls, then, limit, offset, total)| {
            clauses.extend(extra);
            let dir = |d: bool| if d { SortDirection::Desc } else { SortDirection::Asc };
            let mut sort = vec![SortField { field: field.into(), direction: dir(desc), nulls }];
            if let Some(t) = then {
                sort.push(SortField { field: t.into(), direction: dir(!desc), nulls: NullsOrder::Last });
            }
            QuerySpec {
                model: MODEL.into(),
                distinct_by: None,
                filter: Some(FilterExpr::and(clauses)),
                sort,
                limit,
                offset,
                after: None,
                include_total: total,
                select: None,
                aggregate: None,
            }
        })
}

fn arb_filter() -> impl Strategy<Value = FilterExpr> {
    arb_leaf().prop_recursive(3, 12, 3, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(FilterExpr::and),
            prop::collection::vec(inner.clone(), 0..3).prop_map(FilterExpr::or),
            inner.prop_map(FilterExpr::negate),
        ]
    })
}

fn arb_sort() -> impl Strategy<Value = Vec<SortField>> {
    let one = (
        prop::sample::select(vec![
            "_score",
            "_score",
            "rank",
            "status",
            "team",
            "done",
            "weight",
            "createdAt",
            "_id",
        ]),
        any::<bool>(),
        prop::sample::select(vec![NullsOrder::Last, NullsOrder::Last, NullsOrder::First]),
    )
        .prop_map(|(f, desc, nulls)| SortField {
            field: f.into(),
            direction: if desc {
                SortDirection::Desc
            } else {
                SortDirection::Asc
            },
            nulls,
        });
    prop::collection::vec(one, 0..3)
}

fn arb_spec() -> impl Strategy<Value = QuerySpec> {
    (
        prop::option::of(arb_filter()),
        arb_sort(),
        prop::option::of(1..5usize),
        prop::option::of(0..3usize),
        prop::sample::select(vec![false, false, true]),
    )
        .prop_map(|(filter, sort, limit, offset, total)| QuerySpec {
            model: MODEL.into(),
            distinct_by: None,
            filter,
            sort,
            limit,
            offset,
            after: None,
            include_total: total,
            select: None,
            aggregate: None,
        })
}

/// Ranked queries: text clauses (several, under `or` and `not`, substring
/// ones included) sorted by `_score` first.
fn arb_ranked_spec() -> impl Strategy<Value = QuerySpec> {
    let text = (
        prop::sample::select(vec![
            Some("title"),
            Some("body"),
            Some("title"),
            Some("notes"),
            None,
        ]),
        prop::sample::select(vec![
            "query",
            "alpha beta",
            "beta",
            "gamma",
            "delta query",
            "planner",
            "zzz",
            // Search as you type: the last word is a prefix with `prefix`.
            "alp",
            "delta q",
            "pl",
            "be ",
        ]),
        prop::bool::weighted(0.3),
    )
        .prop_map(|(f, q, prefix)| FilterExpr::Text { field: f.map(str::to_string), query: q.to_string(), prefix });
    let clause = prop_oneof![
        4 => text.clone(),
        1 => text.clone().prop_map(FilterExpr::negate),
        1 => arb_leaf(),
    ];
    (
        prop::collection::vec(clause, 1..4),
        any::<bool>(),
        prop::collection::vec(arb_sort().prop_map(|s| s.into_iter().next()), 0..2),
        any::<bool>(),
        prop::option::of(1..4usize),
        prop::option::of(0..2usize),
        any::<bool>(),
    )
        .prop_map(|(clauses, or, rest, asc, limit, offset, total)| {
            let filter = if or {
                FilterExpr::or(clauses)
            } else {
                FilterExpr::and(clauses)
            };
            let mut sort = vec![if asc {
                SortField::asc("_score")
            } else {
                SortField::desc("_score")
            }];
            sort.extend(rest.into_iter().flatten());
            QuerySpec {
                model: MODEL.into(),
                distinct_by: None,
                filter: Some(filter),
                sort,
                limit,
                offset,
                after: None,
                include_total: total,
                select: None,
                aggregate: None,
            }
        })
}

fn arb_aggregate() -> impl Strategy<Value = QuerySpec> {
    (
        prop::option::of(arb_filter()),
        // One indexed group key with only `countAll` measures is counted from the lists: string
        // keys (`team`), truncated strings and a number among them (`status`), booleans
        // (`done`), numbers of both types (`rank`).
        prop::sample::select(vec![
            vec![],
            vec!["team"],
            vec!["status"],
            vec!["done"],
            vec!["rank"],
            vec!["status", "done"],
        ]),
        prop::sample::select(vec![
            (MeasureKind::CountAll, None),
            (MeasureKind::Sum, Some("weight")),
            (MeasureKind::Avg, Some("rank")),
            (MeasureKind::Min, Some("rank")),
            (MeasureKind::Max, Some("status")),
            (MeasureKind::Count, Some("title")),
        ]),
    )
        .prop_map(|(filter, groups, (kind, mfield))| QuerySpec {
            model: MODEL.into(),
            filter,
            aggregate: Some(AggregateSpec {
                groups: groups
                    .iter()
                    .map(|g| GroupKey {
                        name: g.to_string(),
                        field: g.to_string(),
                        form: GroupForm::Value,
                    })
                    .collect(),
                measures: vec![
                    MeasureSpec {
                        name: "m".into(),
                        kind,
                        field: mfield.map(str::to_string),
                        elements: false,
                    },
                    MeasureSpec {
                        name: "n".into(),
                        kind: MeasureKind::CountAll,
                        field: None,
                        elements: false,
                    },
                ],
                having: None,
                order_by: vec![],
                limit: None,
            }),
            ..QuerySpec::new(MODEL)
        })
}

// ---------------------------------------------------------------------------
// Driving the executor through `step()` only
// ---------------------------------------------------------------------------

/// What one execution requested.
#[derive(Debug, Default)]
struct Trace {
    rounds: Vec<Vec<BlockRequest>>,
}

fn drive<'t>(
    mut exec: IndexExecution<'t>,
    store: &MemoryObjectStore,
) -> (IndexOutput, Trace, IndexExecution<'t>) {
    let mut trace = Trace::default();
    let mut supplied = Vec::new();
    loop {
        match exec
            .step(std::mem::take(&mut supplied))
            .expect("index execution")
        {
            Step::Done(out) => return (out, trace, exec),
            Step::Need(reqs) => {
                assert!(!reqs.is_empty());
                for r in &reqs {
                    let size = store.len(&r.key).unwrap();
                    assert!(r.offset >= 8, "request {r:?} reads the header");
                    assert!(r.offset + r.len <= size, "request {r:?} beyond {size}");
                    assert!(r.len < size, "request {r:?} covers the whole object");
                    supplied.push((
                        r.clone(),
                        store.get_range(&r.key, r.offset, r.len as usize).unwrap(),
                    ));
                }
                trace.rounds.push(reqs);
            }
        }
    }
}

fn views(engine: &Engine) -> Vec<(TailView<'static>, ReadView<'_, MemoryObjectStore>)> {
    vec![
        (TailView::Confirmed, engine.confirmed_view()),
        (TailView::Optimistic, engine.view()),
        (
            TailView::Overlay("fork"),
            engine.overlay_view("fork").unwrap(),
        ),
    ]
}

fn sync_filters() -> Vec<Option<SyncFilter>> {
    vec![
        None,
        Some(SyncFilter {
            sync_groups: ["g:a".to_string()].into(),
            subscriptions: Default::default(),
        }),
        Some(SyncFilter::default()),
    ]
}

fn run_new<'e>(
    engine: &'e Engine,
    view: TailView<'_>,
    spec: &QuerySpec,
    sf: Option<&SyncFilter>,
) -> (IndexOutput, Trace, IndexExecution<'e>) {
    let job = if spec.aggregate.is_some() {
        ViewJob::Aggregate(spec)
    } else {
        ViewJob::Query(spec)
    };
    run_job(engine, view, job, sf)
}

fn run_job<'e>(
    engine: &'e Engine,
    view: TailView<'_>,
    job: ViewJob<'_>,
    sf: Option<&SyncFilter>,
) -> (IndexOutput, Trace, IndexExecution<'e>) {
    drive(cold_exec(engine, view, job, sf).unwrap(), engine.objects())
}

/// An execution of `job` over `view` with nothing cached (every range is
/// requested through `step`).
fn cold_exec<'e>(
    engine: &'e Engine,
    view: TailView<'_>,
    job: ViewJob<'_>,
    sf: Option<&SyncFilter>,
) -> crate::error::Result<IndexExecution<'e>> {
    let v = engine.tail_view(view)?;
    let limits = QueryLimits::default();
    let empty = FooterCache::default();
    let (schema, manifest) = (engine.schema(), engine.manifest());
    let sf = sf.cloned();
    match job {
        ViewJob::Query(s) => {
            let tail = view_exec::tail(&v, &s.model)?;
            IndexExecution::query(schema, manifest, s.clone(), sf, tail, &limits, &empty)
        }
        ViewJob::Count(s) => {
            let tail = view_exec::tail(&v, &s.model)?;
            IndexExecution::count(schema, manifest, s.clone(), sf, tail, &limits, &empty)
        }
        ViewJob::Aggregate(s) => {
            let tail = view_exec::tail(&v, &s.model)?;
            IndexExecution::aggregate(schema, manifest, s.clone(), sf, tail, &limits, &empty)
        }
        ViewJob::Scan(s, c) => {
            let tail = view_exec::tail(&v, &s.model)?;
            IndexExecution::scan(schema, manifest, s.clone(), c, sf, tail, &empty)
        }
    }
}

/// Most rounds a query may take: 7 (section 9.2 plus the ordered walk's
/// `__ord:` list).
const MAX_ROUNDS: usize = 7;

// ---------------------------------------------------------------------------
// Brute-force scoring oracle (independent of the executor)
// ---------------------------------------------------------------------------

fn oracle_terms(
    f: &FilterExpr,
    model: &ModelSchema,
    negated: bool,
    out: &mut BTreeSet<(String, String)>,
) {
    match f {
        FilterExpr::Text {
            field: Some(fl),
            query,
            prefix,
        } if !negated && model.fields.iter().any(|x| x.name == *fl && x.full_text) => {
            // The word being typed adds no score.
            for t in crate::schema::full_text_query_terms(query, *prefix).0 {
                out.insert((fl.clone(), t));
            }
        }
        FilterExpr::And { clauses } | FilterExpr::Or { clauses } => {
            for c in clauses {
                oracle_terms(c, model, negated, out);
            }
        }
        FilterExpr::Not { clause } => oracle_terms(clause, model, true, out),
        _ => {}
    }
}

fn has_text(f: Option<&FilterExpr>) -> bool {
    match f {
        Some(FilterExpr::Text { .. }) => true,
        Some(FilterExpr::And { clauses }) | Some(FilterExpr::Or { clauses }) => {
            clauses.iter().any(|c| has_text(Some(c)))
        }
        Some(FilterExpr::Not { clause }) => has_text(Some(clause)),
        _ => false,
    }
}

/// Document frequencies by reading every index file whole.
fn index_df(engine: &Engine) -> BTreeMap<(String, String), u64> {
    let mut df = BTreeMap::new();
    for f in engine.manifest().index.files() {
        let bytes = engine
            .objects()
            .get(&crate::index::index_object_key(&f.id))
            .unwrap();
        for (key, postings) in IndexBytes::open(&bytes).unwrap().read_all().unwrap() {
            if key.model == MODEL {
                if let Some(field) = key.index_name.strip_prefix("__ft:") {
                    *df.entry((field.to_string(), key.key_value.clone()))
                        .or_insert(0) += postings.len() as u64;
                }
            }
        }
    }
    df
}

struct OracleStats {
    fields: BTreeMap<String, (u64, u64)>,
    df: BTreeMap<(String, String), u64>,
}

fn oracle_score(row: &RowState, terms: &BTreeSet<(String, String)>, st: &OracleStats) -> f64 {
    let mut score = 0.0f64;
    for (field, token) in terms {
        let Some(Value::String(s)) = row.scalar_field(field) else {
            continue;
        };
        let (tokens, len) = tokenize_full_text_counts(s);
        let Some(&(_, tf)) = tokens.iter().find(|(t, _)| t == token) else {
            continue;
        };
        let (docs, total) = st.fields.get(field).copied().unwrap_or((0, 0));
        let n = docs as f64;
        let df = (*st.df.get(&(field.clone(), token.clone())).unwrap_or(&0)).min(docs) as f64;
        let idf = det_ln(1.0 + (n - df + 0.5) / (df + 0.5));
        let avgdl = if docs == 0 { 1.0 } else { total as f64 / n };
        let dl = f64::from(quantized_len(len));
        let tf = f64::from(tf);
        score += idf * ((tf * (K1 + 1.0)) / (tf + K1 * ((1.0 - B) + B * (dl / avgdl))));
    }
    score
}

fn sort_value(row: &RowState, id: &str, field: &str, score: Option<f64>) -> Value {
    match field {
        "_id" => Value::String(id.into()),
        "_score" => score.map(Value::F64).unwrap_or(Value::Null),
        f => row.scalar_field(f).cloned().unwrap_or(Value::Null),
    }
}

fn oracle_cmp(
    sort: &[SortField],
    a: &(String, RowState, Option<f64>),
    b: &(String, RowState, Option<f64>),
) -> Ordering {
    for s in sort {
        let av = sort_value(&a.1, &a.0, &s.field, a.2);
        let bv = sort_value(&b.1, &b.0, &s.field, b.2);
        let ord = match (av == Value::Null, bv == Value::Null) {
            (true, true) => Ordering::Equal,
            (true, false) if s.nulls == NullsOrder::First => Ordering::Less,
            (true, false) => Ordering::Greater,
            (false, true) if s.nulls == NullsOrder::First => Ordering::Greater,
            (false, true) => Ordering::Less,
            (false, false) if s.direction == SortDirection::Desc => compare_values(&bv, &av),
            (false, false) => compare_values(&av, &bv),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.0.cmp(&b.0)
}

/// Every visible match of `spec` in `view`, scored with `st` and sorted.
fn oracle(
    view: &ReadView<'_, MemoryObjectStore>,
    spec: &QuerySpec,
    sf: Option<&SyncFilter>,
    st: &OracleStats,
) -> Vec<(String, RowState, Option<f64>)> {
    let model = view.schema().get_model(MODEL).unwrap();
    let mut terms = BTreeSet::new();
    if let Some(f) = &spec.filter {
        oracle_terms(f, model, false, &mut terms);
    }
    let text = has_text(spec.filter.as_ref());
    let mut rows: Vec<(String, RowState, Option<f64>)> = view
        .scan_model(MODEL, sf)
        .unwrap()
        .into_iter()
        .filter(|(k, r)| {
            spec.filter
                .as_ref()
                .is_none_or(|f| eval_filter_in(f, &k.id, r, Some(model)))
        })
        .map(|(k, r)| {
            let score = text.then(|| oracle_score(&r, &terms, st));
            (k.id, r, score)
        })
        .collect();
    rows.sort_by(|a, b| oracle_cmp(&spec.sort, a, b));
    rows
}

fn index_stats(engine: &Engine) -> OracleStats {
    OracleStats {
        fields: engine
            .manifest()
            .index
            .stats
            .get(MODEL)
            .map(|m| {
                m.iter()
                    .map(|(f, s)| (f.clone(), (s.docs, s.tokens)))
                    .collect()
            })
            .unwrap_or_default(),
        df: index_df(engine),
    }
}

/// Statistics a query of `tv` scores with, recounted over every live row of
/// the view: per full-text field the documents with a token and their summed
/// length, per token the documents holding it.
fn view_stats(engine: &Engine, tv: TailView<'_>) -> OracleStats {
    let view = engine.tail_view(tv).unwrap();
    let model = engine.schema().get_model(MODEL).unwrap();
    let mut fields: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut df: BTreeMap<(String, String), u64> = BTreeMap::new();
    for (_, r) in view.scan_model(MODEL, None).unwrap() {
        for f in model.fields.iter().filter(|f| f.full_text) {
            let Some(Value::String(s)) = r.scalar_field(&f.name) else {
                continue;
            };
            let (tokens, len) = tokenize_full_text_counts(s);
            if tokens.is_empty() {
                continue;
            }
            let e = fields.entry(f.name.clone()).or_default();
            e.0 += 1;
            e.1 += u64::from(len);
            for (t, _) in tokens {
                *df.entry((f.name.clone(), t)).or_default() += 1;
            }
        }
    }
    OracleStats { fields, df }
}

/// Exact statistics recounted over the live flushed rows.
fn exact_stats(engine: &Engine) -> OracleStats {
    let schema = engine.schema();
    let model = schema.get_model(MODEL).unwrap();
    let mut fields: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut df: BTreeMap<(String, String), u64> = BTreeMap::new();
    // Flushed rows only: the memtable is empty when this is called.
    for (k, r) in engine.export_confirmed_rows(false).unwrap() {
        if k.model != MODEL {
            continue;
        }
        for f in model.fields.iter().filter(|f| f.full_text) {
            let Some(Value::String(s)) = r.scalar_field(&f.name) else {
                continue;
            };
            let (tokens, len) = tokenize_full_text_counts(s);
            if tokens.is_empty() {
                continue;
            }
            let e = fields.entry(f.name.clone()).or_default();
            e.0 += 1;
            e.1 += u64::from(len);
            for (t, _) in tokens {
                *df.entry((f.name.clone(), t)).or_default() += 1;
            }
        }
    }
    OracleStats { fields, df }
}

fn ids_of(r: &QueryResult) -> Vec<String> {
    r.hits.iter().map(|h| h.id.clone()).collect()
}

fn sorts_by_score(spec: &QuerySpec) -> bool {
    has_text(spec.filter.as_ref()) && spec.sort.iter().any(|s| s.field == "_score")
}

fn all_rows(spec: &QuerySpec) -> QuerySpec {
    QuerySpec {
        limit: None,
        offset: None,
        include_total: true,
        ..spec.clone()
    }
}

/// Totals over every query the suite runs, printed by the property tests.
#[derive(Default)]
struct Tally {
    queries: usize,
    max_rounds: usize,
    nonempty: usize,
    scored: usize,
    with_maybe: usize,
    with_tail: usize,
    pages: usize,
    deleted_docs: u64,
    /// Pages served by an ordered walk.
    ordered: usize,
    /// Pages served by an ordered walk of a compound index.
    compound: usize,
}

fn check_query(
    engine: &Engine,
    tv: TailView<'_>,
    view: &ReadView<'_, MemoryObjectStore>,
    spec: &QuerySpec,
    sf: Option<&SyncFilter>,
    stats: &OracleStats,
    tally: &mut Tally,
) -> std::result::Result<(), TestCaseError> {
    let limits = QueryLimits::default();
    let ctx = format!(
        "view={tv:?} sf={sf:?} spec={}",
        serde_json::to_string(spec).unwrap()
    );
    // (a) every match.
    let all = all_rows(spec);
    if all.validate(&limits).is_err() {
        prop_assert!(cold_exec(engine, tv, ViewJob::Query(&all), sf).is_err());
        return Ok(());
    }
    let (new, trace, exec) = run_new(engine, tv, &all, sf);
    let new = new.into_query().unwrap();
    let expect = oracle(view, &all, sf, stats);
    let oracle_set: BTreeSet<String> = expect.iter().map(|e| e.0.clone()).collect();
    tally.queries += 1;
    tally.max_rounds = tally.max_rounds.max(trace.rounds.len());
    tally.nonempty += usize::from(!new.hits.is_empty());
    tally.scored += usize::from(!new.hits.is_empty() && sorts_by_score(spec));
    tally.with_maybe += usize::from(exec.counts().maybe_docs > 0);
    tally.with_tail += usize::from(exec.counts().tail_rows > 0);
    prop_assert!(
        trace.rounds.len() <= MAX_ROUNDS,
        "{ctx}: {} rounds",
        trace.rounds.len()
    );
    check_segments_opened(engine, &trace, &exec, &ctx)?;
    let new_set: BTreeSet<String> = ids_of(&new).into_iter().collect();
    prop_assert_eq!(&new_set, &oracle_set, "{} match set (oracle)", ctx);
    prop_assert_eq!(new.total, Some(expect.len()), "{} total", ctx);
    for h in &new.hits {
        prop_assert_eq!(
            h.score.is_some(),
            has_text(spec.filter.as_ref()),
            "{} score presence",
            ctx
        );
    }
    // (b) ordered ids, scores and rows against the oracle.
    prop_assert_eq!(
        ids_of(&new),
        expect.iter().map(|e| e.0.clone()).collect::<Vec<_>>(),
        "{} oracle order",
        ctx
    );
    for (h, e) in new.hits.iter().zip(&expect) {
        prop_assert_eq!(
            h.score.map(f64::to_bits),
            e.2.map(f64::to_bits),
            "{} score of {}",
            ctx,
            h.id
        );
        prop_assert_eq!(
            format!("{:?}", h.row),
            format!("{:?}", Some(&e.1)),
            "{} row of {}",
            ctx,
            h.id
        );
    }
    // A plan that needs no row checks fetches no row beyond the page.
    let c = exec.counts();
    if c.maybe_docs == 0 && !exec.rest_needs_rows() && exec.id_lookup_keys().is_empty() {
        prop_assert!(
            c.rows_fetched as usize <= new.hits.len(),
            "{ctx}: fetched {} rows for {} hits",
            c.rows_fetched,
            new.hits.len()
        );
    }
    // The engine's own path (shared caches) answers the same.
    let mut first = spec.clone();
    first.include_total = true;
    if first.validate(&limits).is_ok() {
        let (cold, _, _) = run_new(engine, tv, &first, sf);
        prop_assert_eq!(
            format!("{:?}", view.query(&first, sf).unwrap()),
            format!("{:?}", cold.into_query().unwrap()),
            "{} cached",
            ctx
        );
    }
    // (c) the count.
    let (count, _, _) = run_job(engine, tv, ViewJob::Count(spec), sf);
    prop_assert_eq!(count.into_count().unwrap(), expect.len() as u64, "{} count", ctx);

    // Pages: walk the cursor to the end.
    let Some(limit) = spec.limit else {
        return Ok(());
    };
    let mut page_spec = QuerySpec {
        include_total: spec.include_total,
        ..spec.clone()
    };
    let mut seen_new: Vec<String> = Vec::new();
    let mut pages = 0;
    loop {
        pages += 1;
        tally.pages += 1;
        if pages > 12 {
            // Long results: compare the first pages only.
            break;
        }
        let (out, trace, exec) = run_new(engine, tv, &page_spec, sf);
        let page = out.into_query().unwrap();
        // Both selections give the same page.
        for ordered in [true, false] {
            let forced = cold_exec(engine, tv, ViewJob::Query(&page_spec), sf)
                .unwrap()
                .force_ordered(ordered);
            let (o, t, e) = drive(forced, engine.objects());
            prop_assert!(t.rounds.len() <= MAX_ROUNDS);
            tally.ordered += usize::from(e.strategy == Some(Selector::Ordered));
            tally.compound += usize::from(e.active_compound().is_some());
            // Debug text: rows may hold NaN.
            prop_assert_eq!(
                format!("{:?}", o.into_query().unwrap()),
                format!("{:?}", page),
                "{} page {} forced ordered={}",
                ctx,
                pages,
                ordered
            );
        }
        tally.max_rounds = tally.max_rounds.max(trace.rounds.len());
        prop_assert!(
            trace.rounds.len() <= MAX_ROUNDS,
            "{ctx}: {} rounds on a page",
            trace.rounds.len()
        );
        prop_assert!(page.hits.len() <= limit);
        prop_assert_eq!(
            page.total,
            spec.include_total.then_some(expect.len()),
            "{} page total",
            ctx
        );
        let c = exec.counts();
        if c.maybe_docs == 0
            && !exec.rest_needs_rows()
            && exec.strategy != Some(Selector::Ordered)
            && exec.id_lookup_keys().is_empty()
        {
            prop_assert!(
                c.rows_fetched as usize <= page.hits.len(),
                "{ctx}: page fetched {} rows for {} hits",
                c.rows_fetched,
                page.hits.len()
            );
            check_data_blocks_hold_page(engine, &trace, &page)?;
        }
        check_segments_opened(engine, &trace, &exec, &ctx)?;
        seen_new.extend(ids_of(&page));
        match page.next_cursor {
            Some(c) => {
                prop_assert_eq!(c.score_stats.is_some(), sorts_by_score(spec), "{} cursor stats", ctx);
                page_spec.after = Some(c);
                page_spec.offset = None;
            }
            None => break,
        }
    }
    let skip = spec.offset.unwrap_or(0);
    let mut expect_ids: Vec<String> = expect.iter().skip(skip).map(|e| e.0.clone()).collect();
    if pages > 12 {
        expect_ids.truncate(seen_new.len());
    }
    prop_assert_eq!(seen_new, expect_ids, "{} paged to the end", ctx);
    Ok(())
}

/// Index scans, counts and sync-group scans of `tv` against brute force.
fn check_scans(
    engine: &Engine,
    tv: TailView<'_>,
    view: &ReadView<'_, MemoryObjectStore>,
    sf: Option<&SyncFilter>,
) -> std::result::Result<(), TestCaseError> {
    let schema = engine.schema();
    let rows = view.scan_model(MODEL, sf).unwrap();
    let model = schema.get_model(MODEL).unwrap();
    let keys_of = |r: &RowState, index: &str| -> Vec<String> {
        // The equality keys of an index the store keeps no equality list of
        // (an `indexed` field, a compound index): a scan still answers them.
        let sources = model.equality_sources(index);
        if !sources.is_empty() && !model.stores_equality_list(index) {
            if r.is_deleted() {
                return Vec::new();
            }
            return sources
                .iter()
                .filter_map(|fields| {
                    let parts: Option<Vec<String>> =
                        fields.iter().map(|f| r.scalar_field(f).and_then(|v| v.to_index_key())).collect();
                    parts.map(|p| p.join("\x1f"))
                })
                .collect();
        }
        crate::index::maintain::DocEntries::of(schema, MODEL, r)
            .map(|e| {
                e.plain
                    .iter()
                    .filter(|(i, _)| i == index)
                    .map(|(_, k)| k.clone())
                    .chain(e.full_text.keys().filter(|(i, _)| i == index).map(|(_, k)| k.clone()))
                    .collect()
            })
            .unwrap_or_default()
    };
    for (index, key) in [
        ("team", "eng"),
        ("__ord:status", "s:todo"),
        ("by_team_kind", "eng\x1fbug"),
        ("__ft:title", "beta"),
        ("__sg", "g:a"),
        ("__sg", ""),
    ] {
        let want: Vec<String> = rows
            .iter()
            .filter(|(_, r)| keys_of(r, index).iter().any(|k| k == key))
            .map(|(k, _)| k.id.clone())
            .collect();
        let got = view.scan_index(MODEL, index, key, sf).unwrap();
        let ids: Vec<String> = got.iter().map(|(k, _)| k.id.clone()).collect();
        prop_assert_eq!(&ids, &want, "{:?} scan_index {} {:?}", tv, index, key);
        for (k, r) in &got {
            let expect = rows.iter().find(|(kk, _)| kk == k).map(|(_, r)| r);
            prop_assert_eq!(format!("{:?}", Some(r)), format!("{expect:?}"), "row of {:?}", k);
        }
        prop_assert_eq!(view.count_index(MODEL, index, key, sf).unwrap(), want.len());
    }
    // Ordered range scans, both directions, with limits.
    for (lo, hi, desc, limit) in [
        (Some(("s:d", true)), Some(("s:t", false)), false, None),
        (None, Some(("s:doing", true)), true, Some(3)),
        (Some(("s:do", false)), None, false, Some(2)),
        (None, None, true, None),
    ] {
        let mut want: Vec<(String, String)> = Vec::new();
        for (k, r) in &rows {
            let mut ks: Vec<String> = keys_of(r, "__ord:status")
                .into_iter()
                .filter(|v| {
                    lo.is_none_or(|(l, inc): (&str, bool)| if inc { v.as_str() >= l } else { v.as_str() > l })
                        && hi.is_none_or(|(h, inc): (&str, bool)| if inc { v.as_str() <= h } else { v.as_str() < h })
                })
                .collect();
            ks.sort();
            let pick = if desc { ks.pop() } else { ks.into_iter().next() };
            if let Some(v) = pick {
                want.push((v, k.id.clone()));
            }
        }
        want.sort();
        if desc {
            want.reverse();
        }
        let want: Vec<String> = want
            .into_iter()
            .take(limit.unwrap_or(usize::MAX))
            .map(|(_, id)| id)
            .collect();
        let got: Vec<String> = view
            .scan_index_range(
                MODEL,
                "__ord:status",
                lo.map(|b| b.0),
                hi.map(|b| b.0),
                lo.is_none_or(|b| b.1),
                hi.is_none_or(|b| b.1),
                limit,
                desc,
                sf,
            )
            .unwrap()
            .into_iter()
            .map(|(k, _)| k.id)
            .collect();
        prop_assert_eq!(got, want, "{:?} range {:?}..{:?} desc={}", tv, lo, hi, desc);
    }
    if sf.is_none() {
        let want: Vec<String> = rows
            .iter()
            .filter(|(_, r)| r.sync_groups.contains("g:b"))
            .map(|(k, _)| k.id.clone())
            .collect();
        let got: Vec<String> = view
            .scan_sync_group("g:b", Some(MODEL))
            .unwrap()
            .into_iter()
            .map(|(k, _)| k.id)
            .collect();
        prop_assert_eq!(got, want, "{:?} sync group", tv);
    }
    Ok(())
}

/// Row segments are opened only for the rows looked up (RFC 0003 section
/// 9.2): every segment object read covers a looked-up key in its key range,
/// and a key lies in the range of at most one segment per level besides L0
/// (levels are key-disjoint, also after compactions), so a query opens at
/// most `looked-up keys x (levels + L0 segments)` segments.
fn check_segments_opened(
    engine: &Engine,
    trace: &Trace,
    exec: &IndexExecution<'_>,
    ctx: &str,
) -> std::result::Result<(), TestCaseError> {
    let segments = &engine.manifest().segments;
    let keys: Vec<RowKey> = exec
        .looked_up_ids()
        .into_iter()
        .map(|id| RowKey::new(MODEL, id))
        .collect();
    let covers = |s: &crate::manifest::SegmentMeta, k: &RowKey| match (&s.min_key, &s.max_key) {
        (Some(lo), Some(hi)) => k >= lo && k <= hi,
        _ => true,
    };
    let opened: BTreeSet<&str> = trace
        .rounds
        .iter()
        .flatten()
        .filter(|r| segments.iter().any(|s| s.id == r.key))
        .map(|r| r.key.as_str())
        .collect();
    for id in &opened {
        let seg = segments.iter().find(|s| s.id == *id).unwrap();
        prop_assert!(
            keys.iter().any(|k| covers(seg, k)),
            "{ctx}: segment {id} opened for none of the looked-up keys {keys:?}"
        );
    }
    let l0 = segments.iter().filter(|s| s.level == 0).count();
    let levels: BTreeSet<u8> = segments.iter().filter(|s| s.level > 0).map(|s| s.level).collect();
    for k in &keys {
        for &level in &levels {
            let n = segments.iter().filter(|s| s.level == level && covers(s, k)).count();
            prop_assert!(n <= 1, "{ctx}: {n} segments of level {level} cover {k:?}");
        }
    }
    prop_assert!(
        opened.len() <= keys.len() * (levels.len() + l0),
        "{ctx}: {} segments opened for {} keys",
        opened.len(),
        keys.len()
    );
    Ok(())
}

fn segment_holds(engine: &Engine, footer: &crate::segment::SegmentFooter, segment: &str, id: &str) -> bool {
    footer.data_blocks.iter().any(|b| {
        crate::segment::SegmentReader::read_data_block(engine.objects(), segment, b, footer.version)
            .unwrap()
            .iter()
            .any(|(k, _)| k.model == MODEL && k.id == id)
    })
}

/// Every data block requested holds a row of the page, unless the segment's key filter
/// says that it may hold one that it does not (one key in some hundred).
fn check_data_blocks_hold_page(
    engine: &Engine,
    trace: &Trace,
    page: &QueryResult,
) -> std::result::Result<(), TestCaseError> {
    let ids: BTreeSet<&str> = page.hits.iter().map(|h| h.id.as_str()).collect();
    for r in trace.rounds.iter().flatten() {
        let Some(seg) = engine.manifest().segments.iter().find(|s| s.id == r.key) else {
            continue;
        };
        let footer = crate::segment::SegmentReader::read_footer(engine.objects(), &seg.id).unwrap();
        let Some(entry) = footer.data_blocks.iter().find(|b| b.offset == r.offset) else {
            continue;
        };
        let rows = crate::segment::SegmentReader::read_data_block(
            engine.objects(),
            &seg.id,
            entry,
            footer.version,
        )
        .unwrap();
        let holds = rows.iter().any(|(k, _)| k.model == MODEL && ids.contains(k.id.as_str()));
        // Only the rows of a segment tell that its key filter named one it does not hold.
        let misled = || ids.iter().any(|id| footer.may_contain(MODEL, id) && !segment_holds(engine, &footer, &seg.id, id));
        prop_assert!(
            holds || misled(),
            "data block {:?} holds no row of the page {:?}",
            r,
            ids
        );
    }
    Ok(())
}

fn check_aggregate(
    engine: &Engine,
    tv: TailView<'_>,
    view: &ReadView<'_, MemoryObjectStore>,
    spec: &QuerySpec,
    sf: Option<&SyncFilter>,
) -> std::result::Result<(), TestCaseError> {
    let limits = QueryLimits::default();
    let ctx = format!(
        "view={tv:?} sf={sf:?} spec={}",
        serde_json::to_string(spec).unwrap()
    );
    if spec.validate(&limits).is_err() {
        return Ok(());
    }
    // The same fold over the oracle's matches, in key order.
    let model = view.schema().get_model(MODEL).unwrap();
    let rows: Vec<(RowKey, RowState)> = view
        .scan_model(MODEL, sf)
        .unwrap()
        .into_iter()
        .filter(|(k, r)| {
            spec.filter
                .as_ref()
                .is_none_or(|f| eval_filter_in(f, &k.id, r, Some(model)))
        })
        .collect();
    let expect =
        crate::query::exec::fold_aggregate(&rows, spec.aggregate.as_ref().unwrap(), &limits);
    let Ok(exec) = cold_exec(engine, tv, ViewJob::Aggregate(spec), sf) else {
        prop_assert!(expect.is_err(), "{ctx}: rejected");
        return Ok(());
    };
    let mut exec = exec;
    let new = exec.run(engine.objects());
    match (new, expect) {
        (Ok(new), Ok(expect)) => {
            prop_assert!(
                exec.io().rounds as usize <= MAX_ROUNDS,
                "{ctx}: {} rounds",
                exec.io().rounds
            );
            let new = new.into_aggregate().unwrap();
            // Compare through JSON so that NaN group keys compare equal.
            let json = |a: &crate::query::exec::AggregateResult| serde_json::to_string(a).unwrap();
            prop_assert_eq!(json(&new), json(&expect), "{} (oracle)", ctx);
        }
        (Err(_), Err(_)) => {}
        (n, e) => prop_assert!(false, "{ctx}: executor {:?}, oracle {:?}", n.is_ok(), e.is_ok()),
    }
    Ok(())
}

fn run_case(
    steps: &[WStep],
    specs: &[QuerySpec],
    aggs: &[QuerySpec],
) -> std::result::Result<Tally, TestCaseError> {
    let mut world = World::new();
    for (n, s) in steps.iter().enumerate() {
        world.apply(n, s);
    }
    let mut tally = Tally::default();
    {
        let engine = world.engine();
        tally.deleted_docs = engine.index_deleted().values().map(|s| s.len()).sum();
        for (tv, view) in views(engine) {
            let stats = view_stats(engine, tv);
            for sf in sync_filters() {
                for spec in specs {
                    check_query(engine, tv, &view, spec, sf.as_ref(), &stats, &mut tally)?;
                }
                for spec in aggs {
                    check_aggregate(engine, tv, &view, spec, sf.as_ref())?;
                }
                check_scans(engine, tv, &view, sf.as_ref())?;
            }
        }
    }
    // A fully merged index: document frequencies equal exact counts.
    world.e().flush_l0().unwrap();
    world.e().compact_all(0, None).unwrap();
    let engine = world.engine();
    if engine.index_deleted().values().all(|s| s.is_empty()) {
        let exact = exact_stats(engine);
        let stats = index_stats(engine);
        prop_assert_eq!(&stats.fields, &exact.fields, "manifest stats are exact");
        for (k, v) in &exact.df {
            prop_assert_eq!(stats.df.get(k), Some(v), "df of {:?}", k);
        }
        let view = engine.confirmed_view();
        for spec in specs {
            check_query(
                engine,
                TailView::Confirmed,
                &view,
                spec,
                None,
                &exact,
                &mut tally,
            )?;
        }
    }
    Ok(tally)
}

proptest! {
    #![proptest_config(cfg(48))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn executor_matches_the_oracle(
        steps in prop::collection::vec(arb_wstep(), 1..40),
        specs in prop::collection::vec(prop_oneof![2 => arb_spec(), 1 => arb_ranked_spec(), 1 => arb_compound_spec()], 1..6),
        aggs in prop::collection::vec(arb_aggregate(), 0..2),
    ) {
        let t = run_case(&steps, &specs, &aggs)?;
        if std::env::var_os("SB_TALLY").is_some() {
            eprintln!(
                "tally: queries={} nonempty={} scored={} maybe={} tail={} pages={} ordered={} compound={} max_rounds={} deleted={}",
                t.queries, t.nonempty, t.scored, t.with_maybe, t.with_tail, t.pages, t.ordered, t.compound, t.max_rounds, t.deleted_docs
            );
        }
    }
}

/// An `_id` lookup that is the whole filter or a clause of its top `and`
/// (answered by id, without the index), maybe next to another clause.
fn arb_id_filter() -> impl Strategy<Value = FilterExpr> {
    let lookup = prop_oneof![
        arb_id().prop_map(|id| FilterExpr::eq("_id", Value::String(id))),
        prop::collection::vec(arb_id(), 0..5)
            .prop_map(|ids| FilterExpr::is_in("_id", ids.into_iter().map(Value::String).collect())),
    ];
    (lookup, prop::option::of(arb_filter()), any::<bool>()).prop_map(|(lookup, rest, first)| match rest {
        None => lookup,
        Some(r) if first => FilterExpr::and(vec![lookup, r]),
        Some(r) => FilterExpr::and(vec![r, lookup]),
    })
}

proptest! {
    #![proptest_config(cfg(48))]

    /// Queries and aggregates confined to `_id`s, and counting aggregates
    /// over unflushed rows (counted from the layers' postings), agree with
    /// the oracle across tails, overlays, deletes and sync groups.
    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn id_lookups_and_tail_counts_match_the_oracle(
        steps in prop::collection::vec(arb_wstep(), 1..40),
        specs in prop::collection::vec((arb_id_filter(), arb_spec()).prop_map(|(f, mut s)| {
            s.filter = Some(f);
            s
        }), 1..5),
        aggs in prop::collection::vec((prop::option::of(arb_id_filter()), arb_aggregate()).prop_map(|(f, mut a)| {
            if f.is_some() {
                a.filter = f;
            }
            // Only `countAll`: counted from the lists when the group key allows.
            a.aggregate.as_mut().unwrap().measures.retain(|m| m.kind == MeasureKind::CountAll);
            a
        }), 1..4),
    ) {
        run_case(&steps, &specs, &aggs)?;
    }
}

// ---------------------------------------------------------------------------
// Targeted cases
// ---------------------------------------------------------------------------

/// An `_id` lookup reads no index file, only the row segments that can hold
/// its ids, and answers like the same lookup the index evaluates (under an
/// `or`): in one partition, with unflushed versions, deletes and the
/// caller's groups, and merged across partitions from raw pages.
#[test]
fn id_lookups_read_rows_without_the_index() {
    let open = || SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let (mut a, mut b) = (open(), open());
    let mut seq = 0;
    for i in 0..60 {
        let team = ["eng", "ops"][i % 2];
        let op = put(&format!("t{i:02}"), &[("team", Value::String(team.into())), ("rank", Value::I64(i as i64))], &[&format!("g:{team}")]);
        commit(if i % 3 == 0 { &mut b } else { &mut a }, &mut seq, op);
    }
    a.flush_l0().unwrap();
    b.flush_l0().unwrap();
    // A new row nobody flushed yet.
    commit(&mut b, &mut seq, put("t99", &[("team", Value::String("ops".into())), ("rank", Value::I64(7))], &["g:ops"]));

    let ids = ["t01", "t02", "t03", "t04", "t05", "t07", "t99", "zz"];
    let lookup = FilterExpr::is_in("_id", ids.iter().map(|s| Value::String(s.to_string())).collect());
    let specs = [
        QuerySpec::new(MODEL).with_filter(lookup.clone()).with_sort(vec![SortField::desc("rank")]).with_limit(2),
        QuerySpec::new(MODEL)
            .with_filter(FilterExpr::and(vec![FilterExpr::eq("team", Value::String("ops".into())), lookup.clone()]))
            .with_limit(10),
        QuerySpec { include_total: true, offset: Some(1), ..QuerySpec::new(MODEL).with_filter(lookup.clone()).with_limit(3) },
    ];
    let via_index = |spec: &QuerySpec| QuerySpec { filter: Some(FilterExpr::or(vec![spec.filter.clone().unwrap()])), ..spec.clone() };
    let ops = SyncFilter { sync_groups: ["g:ops".to_string()].into(), subscriptions: Default::default() };
    let filters = [None, Some(ops)];

    let merged = |spec: &QuerySpec, sf: &Option<SyncFilter>| -> QueryResult {
        let mut exec = PartitionedExecution::new(PartitionedKind::Query, a.schema(), spec.clone(), sf.clone(), &QueryLimits::default()).unwrap();
        for (id, e) in [("a", &a), ("b", &b)] {
            // Unflushed rows without a flushed version: no document to mask.
            let tail = e
                .tail_rows(TailView::Confirmed)
                .unwrap()
                .into_iter()
                .map(|(key, row)| TailRow { key, row, flushed_doc_id: None, flushed_lens: BTreeMap::new() })
                .collect();
            exec.add_partition(id, e.manifest(), tail, &FooterCache::default()).unwrap();
        }
        let stores = [a.objects(), b.objects()];
        let mut supplied = Vec::new();
        loop {
            match exec.step(std::mem::take(&mut supplied)).unwrap() {
                Step::Need(reqs) => {
                    for r in reqs {
                        let (i, key) = r.key.split_once(':').unwrap();
                        let bytes = stores[i.parse::<usize>().unwrap()].get_range(key, r.offset, r.len as usize).unwrap();
                        supplied.push((r, bytes));
                    }
                }
                Step::Done(PartitionedOutput::Query(q)) => return q,
                Step::Done(other) => panic!("{other:?}"),
            }
        }
    };
    for sf in &filters {
        for spec in &specs {
            let (got, want) = (merged(spec, sf), merged(&via_index(spec), sf));
            assert!(!got.hits.is_empty());
            assert_eq!(ids_of(&got), ids_of(&want), "merged {spec:?} {sf:?}");
            assert_eq!((got.total, got.has_next), (want.total, want.has_next), "merged {spec:?} {sf:?}");
        }
    }

    // Unflushed: a newer version of a flushed row, a delete.
    commit(&mut a, &mut seq, put("t01", &[("team", Value::String("ops".into())), ("rank", Value::I64(100))], &["g:ops"]));
    commit(&mut a, &mut seq, MutationOp::Delete { model: MODEL.into(), id: "t02".into(), sync_groups: None });
    for sf in &filters {
        for spec in &specs {
            let (out, _, exec) = run_new(&a, TailView::Confirmed, spec, sf.as_ref());
            let io = exec.io();
            assert_eq!(io.index_footers + io.index_blocks, 0, "{io:?}");
            assert!(exec.explain().selection.starts_with("IdLookup"), "{}", exec.explain().selection);
            let (want, _, _) = run_new(&a, TailView::Confirmed, &via_index(spec), sf.as_ref());
            // The same hits (a cursor's binding differs with the filter).
            let (got, want) = (out.into_query().unwrap(), want.into_query().unwrap());
            assert!(!got.hits.is_empty());
            assert_eq!(ids_of(&got), ids_of(&want), "{spec:?} {sf:?}");
            assert_eq!((got.total, got.has_next), (want.total, want.has_next), "{spec:?} {sf:?}");
        }
    }
    let (out, _, _) = run_new(&a, TailView::Confirmed, &QuerySpec::new(MODEL).with_filter(lookup.clone()), None);
    // t01's unflushed version, t02 deleted; t03 and t99 live in the other partition.
    assert_eq!(ids_of(&out.into_query().unwrap()), ["t01", "t04", "t05", "t07"]);
}

fn put(id: &str, fields: &[(&str, Value)], groups: &[&str]) -> MutationOp {
    MutationOp::Put {
        model: MODEL.into(),
        id: id.into(),
        fields: fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
        sync_groups: groups.iter().map(|g| g.to_string()).collect(),
    }
}

fn commit(engine: &mut Engine, seq: &mut u64, op: MutationOp) {
    *seq += 1;
    engine.commit_authoritative(None, op).unwrap();
}

/// A range on the sort field is walked in order within the range: the
/// rows of the page are fetched, not those of every match (50 here, few
/// enough next to 400 rows that the cost rule alone picks every candidate).
#[test]
fn range_on_the_sort_field_fetches_only_the_page() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut seq = 0;
    for i in 0..400i64 {
        // `rank` follows neither the id nor the order of writes.
        let rank = (i * 7919) % 400;
        commit(&mut engine, &mut seq, put(&format!("r{i:04}"), &[("rank", Value::I64(rank))], &["g:a"]));
        if i % 50 == 49 {
            engine.flush_l0().unwrap();
        }
    }
    for desc in [false, true] {
        let spec = QuerySpec::new(MODEL)
            .with_filter(FilterExpr::Range {
                field: "rank".into(),
                gt: None,
                gte: Some(Value::I64(100)),
                lt: None,
                lte: Some(Value::I64(149)),
            })
            .with_sort(vec![if desc { SortField::desc("rank") } else { SortField::asc("rank") }])
            .with_limit(10);
        let (out, _, exec) = run_new(&engine, TailView::Confirmed, &spec, None);
        let res = out.into_query().unwrap();
        let ranks: Vec<i64> = if desc { (140..150).rev().collect() } else { (100..110).collect() };
        let got: Vec<Value> = res.hits.iter().map(|h| h.fields["rank"].clone()).collect();
        assert_eq!(got, ranks.iter().map(|r| Value::I64(*r)).collect::<Vec<_>>());
        assert!(res.has_next);
        assert!(exec.explain().format_text().contains("OrderedWalk(__ord:rank"), "{}", exec.explain().format_text());
        assert_eq!(exec.counts().rows_fetched, 10, "{:?}", exec.counts());
    }
}

#[test]
fn ranked_query_reads_only_its_lists_and_the_page() {
    let mut engine = SyncbaseEngine::open(
        schema_variant(false),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();
    let mut seq = 0;
    for i in 0..400 {
        let title = if i % 97 == 0 {
            "rare beta"
        } else {
            "common alpha words here"
        };
        let team = ["eng", "ops", "design"][i % 3];
        commit(
            &mut engine,
            &mut seq,
            put(
                &format!("r{i:04}"),
                &[
                    ("title", Value::String(title.into())),
                    ("team", Value::String(team.into())),
                ],
                &[&format!("g:{team}")],
            ),
        );
        if i % 50 == 49 {
            engine.flush_l0().unwrap();
        }
    }
    let spec = QuerySpec::new(MODEL)
        .with_filter(FilterExpr::text(Some("title".into()), "rare"))
        .with_sort(vec![SortField::desc("_score")])
        .with_limit(2);
    let (out, trace, exec) = run_new(&engine, TailView::Confirmed, &spec, None);
    let res = out.into_query().unwrap();
    assert_eq!(res.hits.len(), 2);
    assert!(res.has_next);
    let c = exec.counts();
    assert_eq!(c.maybe_docs, 0);
    assert_eq!(c.rows_fetched, 2, "{:?}", c);
    assert!(trace.rounds.len() <= 6, "{} rounds", trace.rounds.len());
    // Warm: footers cached, so postings, __doc and data blocks only.
    let warm = IndexExecution::query(
        engine.schema(),
        engine.manifest(),
        spec.clone(),
        None,
        Tail::empty(),
        &QueryLimits::default(),
        exec.footer_cache(),
    )
    .unwrap();
    let (out2, trace2, exec2) = drive(warm, engine.objects());
    assert_eq!(out2.into_query().unwrap(), res);
    assert!(trace2.rounds.len() <= 3, "{:?}", exec2.io());
    let io = exec2.io();
    assert_eq!(
        io.index_footers + io.segment_footers,
        0,
        "{io:?}"
    );
    let text = exec2.explain().format_text();
    assert!(
        text.contains(&format!("rounds={}", trace2.rounds.len())),
        "{text}"
    );
}

/// A count, and a count per value of an indexed field, come from the index's
/// lists: no row is fetched, whatever the filter, the caller's groups, the
/// deletes and the unflushed rows. A group key whose lists do not name one
/// value each (numbers: `I64` and `F64` share keys) reads the rows instead.
#[test]
fn counting_aggregates_read_no_rows() {
    let mut engine = SyncbaseEngine::open(
        schema_variant(false),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();
    let mut seq = 0;
    for i in 0..430 {
        let team = ["eng", "ops", "design"][i % 3];
        let mut fields = vec![
            ("title", Value::String("words".into())),
            ("rank", if i % 2 == 0 { Value::I64(1) } else { Value::F64(1.0) }),
            ("done", Value::Bool(i % 5 == 0)),
        ];
        // Every 40th row has no team: the group of rows without a value.
        if i % 40 != 7 {
            fields.push(("team", Value::String(team.into())));
        }
        commit(&mut engine, &mut seq, put(&format!("r{i:04}"), &fields, &[&format!("g:{team}")]));
        // The last 30 rows stay in memory.
        if i % 50 == 49 && i < 400 {
            engine.flush_l0().unwrap();
        }
    }
    // Over flushed rows, unflushed: a delete, and a row that changes group.
    commit(
        &mut engine,
        &mut seq,
        MutationOp::Delete {
            model: MODEL.into(),
            id: "r0003".into(),
            sync_groups: None,
        },
    );
    commit(
        &mut engine,
        &mut seq,
        MutationOp::Patch {
            model: MODEL.into(),
            id: "r0004".into(),
            fields: [("team".to_string(), Value::String("eng".into()))].into(),
            sync_groups: None,
        },
    );

    let counting = |groups: &[&str], filter: Option<FilterExpr>| QuerySpec {
        filter,
        aggregate: Some(AggregateSpec {
            groups: groups
                .iter()
                .map(|g| GroupKey {
                    name: g.to_string(),
                    field: g.to_string(),
                    form: GroupForm::Value,
                })
                .collect(),
            measures: vec![MeasureSpec {
                name: "n".into(),
                kind: MeasureKind::CountAll,
                field: None,
                elements: false,
            }],
            having: None,
            order_by: vec![],
            limit: None,
        }),
        ..QuerySpec::new(MODEL)
    };
    let eng_only = SyncFilter {
        sync_groups: ["g:eng".to_string()].into(),
        subscriptions: Default::default(),
    };
    let done = FilterExpr::Eq {
        field: "done".into(),
        value: Value::Bool(true),
    };
    let view = engine.confirmed_view();
    let cases = [
        (counting(&[], None), None),
        (counting(&["team"], None), None),
        (counting(&["team"], Some(done.clone())), None),
        (counting(&["team"], None), Some(&eng_only)),
        (counting(&["done"], Some(done)), Some(&eng_only)),
    ];
    for (spec, sf) in &cases {
        let ctx = format!("{} sf={sf:?}", serde_json::to_string(spec).unwrap());
        let (out, _, exec) = run_new(&engine, TailView::Confirmed, spec, *sf);
        let res = out.into_aggregate().unwrap();
        assert!(!res.groups.is_empty(), "{ctx}");
        assert_eq!(exec.io().data_blocks, 0, "{ctx}: {:?}", exec.io());
        assert_eq!(exec.counts().rows_fetched, 0, "{ctx}");
        assert_eq!(exec.counts().docs_resolved, 0, "{ctx}");
        assert!(exec.explain().format_text().contains("counts from lists"), "{ctx}");
        // The fold over the rows gives the same groups.
        check_aggregate(&engine, TailView::Confirmed, &view, spec, *sf).unwrap();
    }
    // 430 rows, one deleted; the rows without a team are a group of their own.
    let (out, _, _) = run_new(&engine, TailView::Confirmed, &cases[0].0, None);
    let total = out.into_aggregate().unwrap();
    assert_eq!(total.groups[0].columns["n"], Value::I64(429));
    let (out, _, _) = run_new(&engine, TailView::Confirmed, &cases[1].0, None);
    let by_team = out.into_aggregate().unwrap();
    assert_eq!(by_team.groups.len(), 4, "{by_team:?}");
    assert!(by_team.groups.iter().any(|g| g.columns["team"] == Value::Null));

    // Numbers: one key for `1` and `1.0`, two groups in the result.
    let by_rank = counting(&["rank"], None);
    let (out, _, exec) = run_new(&engine, TailView::Confirmed, &by_rank, None);
    assert_eq!(out.into_aggregate().unwrap().groups.len(), 2);
    assert!(exec.io().data_blocks > 0, "{:?}", exec.io());
    check_aggregate(&engine, TailView::Confirmed, &view, &by_rank, None).unwrap();
}

/// Regression: the engine's cache of resolved row ids was keyed by index
/// file only, but document ids are allocated per model, so a file holding
/// documents of two models answered one model's id with the other's row
/// ("index document 0 names row ..., which is not stored").
#[test]
fn regression_resolved_row_ids_are_cached_per_model() {
    let mut engine = SyncbaseEngine::open(
        schema_variant(false),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();
    let mut seq = 0;
    for i in 0..4 {
        commit(
            &mut engine,
            &mut seq,
            put(&format!("m{i}"), &[("team", Value::String("eng".into()))], &["g:eng"]),
        );
        let mut other = put(&format!("o{i}"), &[("team", Value::String("eng".into()))], &["g:eng"]);
        if let MutationOp::Put { model, .. } = &mut other {
            *model = OTHER.into();
        }
        commit(&mut engine, &mut seq, other);
    }
    engine.flush_l0().unwrap();
    // One flush: one index file with documents 0..4 of both models.
    for _ in 0..2 {
        for (model, prefix) in [(MODEL, "m"), (OTHER, "o")] {
            let rows = engine.scan_sync_group("g:eng", Some(model)).unwrap();
            let ids: Vec<&str> = rows.iter().map(|(k, _)| k.id.as_str()).collect();
            assert_eq!(ids.len(), 4, "{model}: {ids:?}");
            assert!(ids.iter().all(|id| id.starts_with(prefix)), "{model}: {ids:?}");
            let spec = QuerySpec::new(model)
                .with_filter(FilterExpr::eq("team", Value::String("eng".into())));
            let (out, _, _) = run_new(&engine, TailView::Confirmed, &spec, None);
            let res = out.into_query().unwrap();
            assert!(res.hits.iter().all(|h| h.id.starts_with(prefix)), "{model}");
            assert_eq!(res.hits.len(), 4);
        }
    }
}

/// A rows-only engine (the server's hot engine) keeps rows for point reads
/// and key scans, rejects queries, and answers them again once its
/// postings are rebuilt.
#[test]
fn rows_only_engine_serves_reads_and_rejects_queries() {
    let mut engine = SyncbaseEngine::open(
        schema_variant(false),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();
    engine.set_rows_only(true);
    let mut seq = 0;
    for i in 0..6 {
        let team = if i % 2 == 0 { "eng" } else { "ops" };
        commit(
            &mut engine,
            &mut seq,
            put(&format!("r{i}"), &[("team", Value::String(team.into()))], &[&format!("g:{team}")]),
        );
        if i == 2 {
            engine.flush_l0().unwrap();
        }
    }
    assert!(engine.get(MODEL, "r4").unwrap().is_some());
    assert_eq!(engine.scan_model(MODEL, None).unwrap().len(), 6);
    let err = engine.scan_sync_group("g:eng", Some(MODEL)).unwrap_err().to_string();
    assert!(err.contains("without postings"), "{err}");
    engine.set_rows_only(false);
    let rows = engine.scan_sync_group("g:eng", Some(MODEL)).unwrap();
    let ids: Vec<&str> = rows.iter().map(|(k, _)| k.id.as_str()).collect();
    assert_eq!(ids, ["r0", "r2", "r4"]);
}

#[test]
fn unrequested_and_short_ranges_are_errors() {
    let mut engine = SyncbaseEngine::open(
        schema_variant(false),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();
    let mut seq = 0;
    for i in 0..20 {
        commit(
            &mut engine,
            &mut seq,
            put(
                &format!("r{i}"),
                &[("title", Value::String("a b".into()))],
                &[],
            ),
        );
    }
    engine.flush_l0().unwrap();
    let spec = QuerySpec::new(MODEL).with_filter(FilterExpr::text(Some("title".into()), "a"));
    let mk = || {
        IndexExecution::query(
            engine.schema(),
            engine.manifest(),
            spec.clone(),
            None,
            Tail::empty(),
            &QueryLimits::default(),
            &FooterCache::default(),
        )
        .unwrap()
    };
    let mut e = mk();
    let Step::Need(reqs) = e.step(vec![]).unwrap() else {
        panic!()
    };
    let bogus = BlockRequest {
        key: "nope".into(),
        offset: 8,
        len: 4,
    };
    assert!(e.step(vec![(bogus, vec![0; 4])]).is_err());
    assert!(e.step(vec![]).is_err(), "a failed execution stays failed");
    let mut e = mk();
    let Step::Need(_) = e.step(vec![]).unwrap() else {
        panic!()
    };
    let r = reqs[0].clone();
    assert!(e.step(vec![(r, vec![1, 2, 3])]).is_err());
}

proptest! {
    #![proptest_config(cfg(64))]

    /// Corrupt or truncated bytes and ranges nobody asked for are errors,
    /// never panics, and every request stays inside its object.
    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn corrupt_supplied_bytes_are_errors(
        steps in prop::collection::vec(arb_wstep(), 1..25),
        spec in arb_spec(),
        round in 0..6usize,
        which in any::<prop::sample::Index>(),
        flips in prop::collection::vec((any::<prop::sample::Index>(), 1..=255u8), 1..4),
        mode in 0..4u8,
    ) {
        let mut world = World::new();
        for (n, s) in steps.iter().enumerate() {
            world.apply(n, s);
        }
        let engine = world.engine();
        let v = engine.view();
        let tail = view_exec::tail(&v, &spec.model).unwrap();
        let Ok(mut exec) = IndexExecution::query(
            engine.schema(),
            engine.manifest(),
            spec,
            None,
            tail,
            &QueryLimits::default(),
            &FooterCache::default(),
        ) else {
            return Ok(());
        };
        let store = engine.objects();
        let mut supplied = Vec::new();
        for r in 0.. {
            match exec.step(std::mem::take(&mut supplied)) {
                Err(_) | Ok(Step::Done(_)) => break,
                Ok(Step::Need(reqs)) => {
                    for q in &reqs {
                        let size = store.len(&q.key).unwrap();
                        prop_assert!(q.offset + q.len <= size && q.len < size);
                        supplied.push((q.clone(), store.get_range(&q.key, q.offset, q.len as usize).unwrap()));
                    }
                    if r == round {
                        let i = which.index(supplied.len());
                        match mode {
                            0 => {
                                let bytes = &mut supplied[i].1;
                                if !bytes.is_empty() {
                                    for (at, x) in &flips {
                                        let j = at.index(bytes.len());
                                        bytes[j] ^= x;
                                    }
                                }
                            }
                            1 => {
                                let bytes = &mut supplied[i].1;
                                let n = bytes.len() / 2;
                                bytes.truncate(n);
                            }
                            2 => {
                                let mut q = supplied[i].0.clone();
                                q.offset += 1;
                                let len = q.len as usize;
                                supplied.push((q, vec![0; len]));
                            }
                            _ => {
                                // Garbage of the right length everywhere.
                                for (_, b) in supplied.iter_mut() {
                                    for (k, x) in b.iter_mut().enumerate() {
                                        *x = (k as u8).wrapping_mul(31) ^ 0x5a;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// A selective query on a 50k-row store reads a small fraction of it.
#[test]
#[ignore = "50k-row scale test: run explicitly with cargo test --workspace --release -- --ignored"]
fn selective_query_on_50k_rows_reads_little() {
    let mut engine = SyncbaseEngine::open(
        schema_variant(false),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();
    let mut seq = 0;
    let words = [
        "alpha", "beta", "gamma", "delta", "query", "planner", "index", "block",
    ];
    for i in 0..50_000usize {
        let mut t = String::new();
        for k in 0..6 {
            t.push_str(words[(i * 7 + k * 13 + i / 3) % words.len()]);
            t.push(' ');
        }
        if i % 5000 == 17 {
            t.push_str("needle");
        }
        let team = ["eng", "ops", "design", "sales"][i % 4];
        let mut body = String::new();
        let mut x = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        for _ in 0..40 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            body.push_str(&format!("w{} ", (x % 400) * (x % 7)));
        }
        commit(
            &mut engine,
            &mut seq,
            put(
                &format!("r{i:06}"),
                &[
                    ("title", Value::String(t)),
                    ("body", Value::String(body)),
                    ("team", Value::String(team.into())),
                ],
                &[&format!("g:{team}")],
            ),
        );
        if i % 1000 == 999 {
            engine.flush_l0().unwrap();
        }
    }
    let store_bytes: u64 = engine
        .objects()
        .list_prefix("")
        .unwrap()
        .iter()
        .map(|k| engine.objects().len(k).unwrap())
        .sum();
    let sf = SyncFilter {
        sync_groups: [
            "g:eng".to_string(),
            "g:ops".to_string(),
            "g:design".to_string(),
            "g:sales".to_string(),
        ]
        .into(),
        subscriptions: Default::default(),
    };
    for spec in [
        QuerySpec::new(MODEL)
            .with_filter(FilterExpr::text(Some("title".into()), "needle"))
            .with_sort(vec![SortField::desc("_score")])
            .with_limit(10),
        QuerySpec::new(MODEL)
            .with_filter(FilterExpr::and(vec![
                FilterExpr::text(Some("title".into()), "needle"),
                FilterExpr::eq("team", Value::String("ops".into())),
            ]))
            .with_sort(vec![SortField::desc("_score")])
            .with_limit(10),
    ] {
        let (out, trace, exec) = run_new(&engine, TailView::Confirmed, &spec, Some(&sf));
        let res = out.into_query().unwrap();
        let view = engine.confirmed_view();
        let expect = oracle(&view, &all_rows(&spec), Some(&sf), &view_stats(&engine, TailView::Confirmed));
        let set = |r: &QueryResult| ids_of(r).into_iter().collect::<BTreeSet<_>>();
        assert_eq!(set(&res), expect.iter().map(|e| e.0.clone()).collect::<BTreeSet<_>>());
        let io = exec.io();
        eprintln!(
            "50k selective: {} of {} store bytes, {:?}",
            io.bytes, store_bytes, io
        );
        assert!(trace.rounds.len() <= MAX_ROUNDS);
        // Absolute bounds, whatever the store's size (430 KB of 12.7 MB
        // here): no trailer reads (the manifest locates every footer), the
        // footers of the 8 index files, the index blocks of the short lists
        // (`__sg`, `__del`, the term; whole 32 KB blocks) in each, and one
        // segment footer and data block per hit of the page (the segments
        // holding it, nothing else).
        assert_eq!(
            io.requests,
            io.index_footers + io.index_blocks + io.segment_footers + io.data_blocks,
            "{io:?}"
        );
        assert!(io.index_footers <= 8, "{io:?}");
        assert!(io.index_blocks <= 32, "{io:?}");
        assert!(io.segment_footers <= res.hits.len() as u64, "{io:?}");
        assert!(io.data_blocks <= res.hits.len() as u64, "{io:?}");
        assert!(io.bytes < 512 * 1024, "{} of {store_bytes} bytes", io.bytes);
    }
}

// ---------------------------------------------------------------------------
// Shared Rust / TypeScript scoring vectors
// ---------------------------------------------------------------------------

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/bm25-vectors.json");

#[derive(Serialize, Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct VectorTerm {
    tf: u32,
    len: u32,
    df: u64,
    docs: u64,
    tokens: u64,
}

#[derive(Serialize, Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct VectorCase {
    terms: Vec<VectorTerm>,
    /// `f64::to_bits` of the score, as 16 hex digits.
    score_bits: String,
    score: f64,
}

#[derive(Serialize, Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct LnCase {
    x_bits: String,
    ln_bits: String,
}

#[derive(Serialize, Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct Vectors {
    note: String,
    ln: Vec<LnCase>,
    quantized: Vec<[u32; 2]>,
    cases: Vec<VectorCase>,
}

fn generate_vectors() -> Vectors {
    let mut state = 0x1234_5678_9abc_def0u64;
    let mut next = || {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };
    let mut ln = Vec::new();
    for x in [
        1.0f64,
        2.0,
        1.5,
        1.000_000_1,
        3.7e5,
        1e300,
        5e-324,
        0.1,
        0.999_999,
    ] {
        ln.push(LnCase {
            x_bits: format!("{:016x}", x.to_bits()),
            ln_bits: format!("{:016x}", det_ln(x).to_bits()),
        });
    }
    for _ in 0..200 {
        let x = 1.0 + (next() % 1_000_000_000) as f64 / (1 + next() % 1000) as f64;
        ln.push(LnCase {
            x_bits: format!("{:016x}", x.to_bits()),
            ln_bits: format!("{:016x}", det_ln(x).to_bits()),
        });
    }
    let quantized = [
        0u32,
        1,
        5,
        23,
        24,
        25,
        31,
        40,
        100,
        1000,
        65_535,
        1_000_000,
        u32::MAX,
    ]
    .into_iter()
    .map(|l| [l, quantized_len(l)])
    .collect();
    let mut cases = Vec::new();
    for c in 0..300 {
        let n_terms = 1 + (next() % 5) as usize;
        let mut terms = Vec::new();
        let mut stats = ScoreStats::default();
        let mut doc_terms = Vec::new();
        for t in 0..n_terms {
            let docs = if c % 17 == 0 { 0 } else { next() % 2_000_000 };
            let len = 1 + (next() % 3000) as u32;
            let tokens = if docs == 0 {
                0
            } else {
                docs * (1 + next() % 300)
            };
            let df = next() % (docs + 10);
            let tf = 1 + (next() % 40) as u32;
            let field = format!("f{}", t % 2);
            let token = format!("t{t}");
            stats
                .fields
                .insert(field.clone(), crate::manifest::FieldStats { docs, tokens });
            stats
                .df
                .entry(field.clone())
                .or_default()
                .insert(token.clone(), df);
            terms.push(VectorTerm {
                tf,
                len,
                df,
                docs,
                tokens,
            });
            doc_terms.push((field, token, tf, quantized_len(len)));
        }
        // Each term carries its own field statistics: use one field per term.
        let mut score = 0.0f64;
        for (i, t) in terms.iter().enumerate() {
            let one = ScoreStats {
                fields: [(
                    "f".to_string(),
                    crate::manifest::FieldStats {
                        docs: t.docs,
                        tokens: t.tokens,
                    },
                )]
                .into(),
                df: [("f".to_string(), [("t".to_string(), t.df)].into())].into(),
            };
            let s = score::doc_score(
                [score::DocTerm {
                    field: "f",
                    token: "t",
                    tf: t.tf,
                    dl: doc_terms[i].3,
                }],
                &one,
            );
            score += s;
        }
        cases.push(VectorCase {
            score_bits: format!("{:016x}", score.to_bits()),
            score,
            terms,
        });
    }
    Vectors {
        note: "Generated by syncbase-core `bm25_vectors_fixture_is_current` (UPDATE_BM25_FIXTURE=1 cargo test -p syncbase-core bm25_vectors): any change to a score's bits fails this test. Each case: score = sum over its terms, in order, of idf * ((tf * (K1 + 1)) / (tf + K1 * ((1 - B) + B * (quantize(len) / avgdl)))), K1 = 1.2, B = 0.75, idf = detLn(1 + (docs - min(df, docs) + 0.5) / (min(df, docs) + 0.5)), avgdl = tokens / docs, or 1 when docs = 0.".into(),
        ln,
        quantized,
        cases,
    }
}

#[test]
fn bm25_vectors_fixture_is_current() {
    let fresh = generate_vectors();
    let json = serde_json::to_string_pretty(&fresh).unwrap() + "\n";
    if std::env::var_os("UPDATE_BM25_FIXTURE").is_some() {
        std::fs::write(FIXTURE, &json).unwrap();
    }
    let committed = std::fs::read_to_string(FIXTURE).expect(
        "missing fixture: run UPDATE_BM25_FIXTURE=1 cargo test -p syncbase-core bm25_vectors",
    );
    assert!(
        committed == json,
        "{FIXTURE} is stale: run UPDATE_BM25_FIXTURE=1 cargo test -p syncbase-core bm25_vectors"
    );
}

/// Random queries over one larger store whose lists, `__doc` tables and
/// `__ord:` ranges span many frames and blocks (the random workloads above
/// fit in one block per file).
#[test]
#[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
fn multi_block_store_matches_the_oracle() {
    let mut engine = SyncbaseEngine::open(
        schema_variant(false),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();
    engine.create_overlay("fork", false).unwrap();
    let mut seq = 0;
    let mut x = 0x2545_f491_4f6c_dd1du64;
    let mut rnd = |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % n
    };
    let n = 4000;
    for i in 0..n {
        let id = rid(&format!("t{i:05}"));
        let mut title = String::new();
        for _ in 0..(2 + rnd(6)) {
            let w = rnd(40);
            if w < 8 {
                title.push_str(WORDS[w as usize]);
            } else {
                title.push_str(&format!("w{}", w * rnd(30)));
            }
            title.push(' ');
        }
        let groups: Vec<&str> = match rnd(4) {
            0 => vec![],
            1 => vec!["g:a"],
            2 => vec!["g:b"],
            _ => vec!["g:a", "g:b"],
        };
        let mut fields = vec![
            ("title", Value::String(title)),
            (
                "team",
                Value::String(["eng", "ops", "design"][rnd(3) as usize].into()),
            ),
            ("rank", Value::I64(rnd(500) as i64 - 50)),
            ("status", Value::String(format!("s{}", rnd(20)))),
            (
                "kind",
                Value::String(["bug", "chore"][rnd(2) as usize].into()),
            ),
        ];
        if rnd(5) == 0 {
            fields.push(("notes", Value::String("alpha query notes".into())));
        }
        commit(&mut engine, &mut seq, put(&id, &fields, &groups));
        if i % 250 == 249 {
            engine.flush_l0().unwrap();
        }
        if i == n / 2 {
            engine.compact_all(0, None).unwrap();
        }
    }
    // Updates and deletes after the last merge leave superseded documents.
    for i in (0..n).step_by(7) {
        let op = if i % 3 == 0 {
            MutationOp::Delete {
                model: MODEL.into(),
                id: rid(&format!("t{i:05}")),
                sync_groups: None,
            }
        } else {
            MutationOp::Patch {
                model: MODEL.into(),
                id: rid(&format!("t{i:05}")),
                fields: [(
                    "title".to_string(),
                    Value::String("beta beta planner".into()),
                )]
                .into(),
                sync_groups: Some(vec!["g:b".into()]),
            }
        };
        commit(&mut engine, &mut seq, op);
        if i % 1400 == 0 {
            engine.flush_l0().unwrap();
        }
    }
    for i in 0..30 {
        engine.apply_local(
            format!("l{i}"),
            put(
                &rid(&format!("t{:05}", i * 11)),
                &[("title", Value::String("query delta".into()))],
                &["g:a"],
            ),
        ).unwrap();
    }
    let blocks: usize = engine
        .manifest()
        .index
        .files()
        .map(|f| {
            let bytes = engine
                .objects()
                .get(&crate::index::index_object_key(&f.id))
                .unwrap();
            crate::index::IndexReader::decode_footer_from_file(&bytes)
                .unwrap()
                .blocks
                .len()
        })
        .sum();
    assert!(blocks > 12, "only {blocks} index blocks");
    let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
        cases: std::env::var("PROPTEST_CASES")
            .ok()
            .and_then(|c| c.parse().ok())
            .map_or(24, |c: u32| (c / 4).max(24)),
        ..ProptestConfig::default()
    });
    let tally = std::cell::RefCell::new(Tally::default());
    let views = views(&engine);
    let stats: Vec<OracleStats> = views.iter().map(|(tv, _)| view_stats(&engine, *tv)).collect();
    let filters = sync_filters();
    runner
        .run(
            &(
                prop_oneof![arb_spec(), arb_ranked_spec()],
                0..views.len(),
                0..filters.len(),
            ),
            |(spec, v, f)| {
                let (tv, view) = &views[v];
                check_query(
                    &engine,
                    *tv,
                    view,
                    &spec,
                    filters[f].as_ref(),
                    &stats[v],
                    &mut tally.borrow_mut(),
                )
            },
        )
        .unwrap();
    let tally = tally.into_inner();
    eprintln!(
        "multi-block: queries={} nonempty={} scored={} maybe={} pages={} max_rounds={} index_blocks={blocks}",
        tally.queries, tally.nonempty, tally.scored, tally.with_maybe, tally.pages, tally.max_rounds
    );
}

/// Later pages of a `_score` query score with the statistics of the first
/// page, even after the collection changed.
#[test]
fn score_cursor_keeps_first_page_statistics() {
    let mut engine = SyncbaseEngine::open(
        schema_variant(false),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();
    let mut seq = 0;
    for i in 0..12 {
        let t = if i % 2 == 0 {
            "alpha beta"
        } else {
            "alpha alpha gamma delta"
        };
        commit(
            &mut engine,
            &mut seq,
            put(
                &format!("r{i:02}"),
                &[("title", Value::String(t.into()))],
                &[],
            ),
        );
    }
    engine.flush_l0().unwrap();
    let spec = QuerySpec::new(MODEL)
        .with_filter(FilterExpr::text(Some("title".into()), "alpha"))
        .with_sort(vec![SortField::desc("_score")])
        .with_limit(3);
    let first = engine.confirmed_view().query(&spec, None).unwrap();
    let cursor = first.next_cursor.clone().unwrap();
    let stats = cursor.score_stats.clone().unwrap();
    assert_eq!(stats.field("title").docs, 12);
    assert_eq!(stats.df("title", "alpha"), 12);
    // The collection changes: more documents, other lengths.
    for i in 12..40 {
        commit(
            &mut engine,
            &mut seq,
            put(
                &format!("r{i:02}"),
                &[("title", Value::String("alpha".into()))],
                &[],
            ),
        );
    }
    engine.flush_l0().unwrap();
    let second = engine
        .confirmed_view()
        .query(&spec.clone().with_after(cursor), None)
        .unwrap();
    let st = OracleStats {
        fields: stats
            .fields
            .iter()
            .map(|(f, s)| (f.clone(), (s.docs, s.tokens)))
            .collect(),
        df: [(("title".to_string(), "alpha".to_string()), 12)].into(),
    };
    let terms: BTreeSet<(String, String)> = [("title".to_string(), "alpha".to_string())].into();
    for h in &second.hits {
        assert_eq!(
            h.score,
            Some(oracle_score(h.row.as_ref().unwrap(), &terms, &st)),
            "{}",
            h.id
        );
    }
    // A fresh first page uses the new statistics.
    let fresh = engine.confirmed_view().query(&spec, None).unwrap();
    assert_eq!(
        fresh
            .next_cursor
            .unwrap()
            .score_stats
            .unwrap()
            .field("title")
            .docs,
        40
    );
}

#[test]
fn explain_reports_plan_and_io() {
    let mut engine = SyncbaseEngine::open(
        schema_variant(false),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();
    let mut seq = 0;
    for i in 0..30 {
        commit(
            &mut engine,
            &mut seq,
            put(
                &format!("r{i:02}"),
                &[
                    ("title", Value::String("query planner".into())),
                    ("notes", Value::String("x y".into())),
                ],
                &[],
            ),
        );
    }
    engine.flush_l0().unwrap();
    let spec = QuerySpec::new(MODEL)
        .with_filter(FilterExpr::and(vec![
            FilterExpr::text(Some("title".into()), "query"),
            FilterExpr::text(Some("notes".into()), "x"),
            FilterExpr::negate(FilterExpr::eq("team", Value::String("eng".into()))),
        ]))
        .with_sort(vec![SortField::desc("_score")])
        .with_limit(5);
    let mut exec = IndexExecution::query(
        engine.schema(),
        engine.manifest(),
        spec,
        None,
        Tail::empty(),
        &QueryLimits::default(),
        &FooterCache::default(),
    )
    .unwrap();
    let dry = exec.explain();
    assert!(!dry.done);
    assert_eq!(dry.residuals, vec!["substring text on notes".to_string()]);
    assert!(dry.needs_universe);
    assert_eq!(dry.score_terms, vec!["title:query".to_string()]);
    assert!(
        dry.filter.contains("List(__ft:title=\"query\")"),
        "{}",
        dry.filter
    );
    exec.run(engine.objects()).unwrap();
    let done = exec.explain();
    assert!(done.done && done.io.rounds >= 3 && done.io.bytes > 0);
    assert_eq!(done.counts.maybe_docs, 30);
    assert_eq!(done.counts.rows_returned, 5);
    let text = done.format_text();
    assert!(
        text.contains("analyzed") && text.contains("residuals:  substring text on notes"),
        "{text}"
    );
}

/// Found by this suite: a memtable row hydrated with a different value of
/// the same field at the same seq stayed consistent until reopen; WAL replay
/// then rebuilt the memtable row without the hydrated value (the replayed
/// `put` won the equal-seq tie that `RowState::merge_from` breaks the other
/// way), so the next flush indexed `body: ""` while every row read returned
/// `"alpha"`.
#[test]
fn reopen_after_equal_seq_hydration_keeps_index_and_rows_in_sync() {
    let mut w = World::new();
    w.apply(
        0,
        &WStep::Commit(vec![put("t13", &[("body", Value::String("".into()))], &[])]),
    );
    let row = seed_row(
        1,
        &[("body".to_string(), Value::String("alpha".into()))].into(),
        &[],
    );
    w.e()
        .hydrate_rows(&[(RowKey::new(MODEL, "t13"), row)], None)
        .unwrap();
    w.apply(1, &WStep::Reopen);
    w.apply(2, &WStep::Flush);
    let e = w.engine();
    let spec = QuerySpec::new(MODEL).with_filter(FilterExpr::text(Some("body".into()), "alpha"));
    let new = e.confirmed_view().query(&spec, None).unwrap();
    assert_eq!(ids_of(&new), vec!["t13".to_string()]);
}

/// The same replay bug through an import and sync groups: the imported
/// `g:b` and the committed `g:a` share seq 1, `RowState::merge_from` keeps
/// `g:b`, and replay rebuilt the memtable row with `g:a`, so the flush
/// indexed the row under the group no read returns.
#[test]
fn reopen_after_equal_seq_import_keeps_sync_groups_in_sync() {
    let steps = [
        WStep::Commit(vec![put("t09", &[], &["g:a"])]),
        WStep::Import(vec![("t09".into(), Fields::new(), vec!["g:b".into()])]),
        WStep::Reopen,
        WStep::Flush,
    ];
    run_case(&steps, &[QuerySpec::new(MODEL)], &[]).unwrap();
}

/// Rows the old executor (segment postings, deleted in RFC 0003 Phase 4b)
/// missed although they match by its own predicate; pinned against the
/// rows, as plain regressions.
#[test]
fn rows_the_old_executor_missed() {
    // 1. A compound key whose fields come from different segment versions:
    //    segment postings were computed per version, so no segment held it.
    let mut w = World::new();
    w.apply(
        0,
        &WStep::Commit(vec![put(
            "t13",
            &[("kind", Value::String("chore".into()))],
            &[],
        )]),
    );
    w.apply(1, &WStep::Flush);
    w.apply(
        2,
        &WStep::Hydrate(vec![(
            "t13".into(),
            [("team".to_string(), Value::String("ops".into()))].into(),
            vec![],
        )]),
    );
    let spec = QuerySpec::new(MODEL).with_filter(FilterExpr::and(vec![
        FilterExpr::eq("team", Value::String("ops".into())),
        FilterExpr::eq("kind", Value::String("chore".into())),
    ]));
    let e = w.engine();
    assert_eq!(ids_of(&e.confirmed_view().query(&spec, None).unwrap()), vec!["t13".to_string()]);
    w.apply(3, &WStep::Flush);
    let e = w.engine();
    assert_eq!(ids_of(&e.confirmed_view().query(&spec, None).unwrap()), vec!["t13".to_string()]);

    // 2. A migration that makes a field full text: in-memory postings must
    //    follow the new schema (the old executor kept the old schema's).
    let mut w = World::new();
    w.apply(
        0,
        &WStep::Commit(vec![put(
            "t00",
            &[("notes", Value::String("planner".into()))],
            &[],
        )]),
    );
    w.apply(1, &WStep::Migrate);
    let spec = QuerySpec::new(MODEL).with_filter(FilterExpr::text(Some("notes".into()), "planner"));
    let e = w.engine();
    assert_eq!(ids_of(&e.confirmed_view().query(&spec, None).unwrap()), vec!["t00".to_string()]);

    // 3. A limited sort whose sort value comes from an older segment version
    //    (`sort: done desc, limit: 1`).
    let mut w = World::new();
    w.apply(0, &WStep::Commit(vec![put("t01", &[("done", Value::Bool(true))], &[])]));
    w.apply(1, &WStep::Commit(vec![put("t02", &[("done", Value::Bool(false))], &[])]));
    w.apply(2, &WStep::Flush);
    w.apply(
        3,
        &WStep::Commit(vec![MutationOp::Patch {
            model: MODEL.into(),
            id: "t01".into(),
            fields: [("title".to_string(), Value::String("x".into()))].into(),
            sync_groups: None,
        }]),
    );
    w.apply(4, &WStep::Flush);
    let spec = QuerySpec::new(MODEL)
        .with_sort(vec![SortField::desc("done")])
        .with_limit(1);
    let e = w.engine();
    assert_eq!(ids_of(&e.confirmed_view().query(&spec, None).unwrap()), vec!["t01".to_string()]);
}

/// A migration renumbers flushed rows; a memtable row's old id may then be
/// another row's new id, and refreshing bases one by one un-masked it, so
/// the superseded flushed version matched next to its memtable version.
#[test]
fn migration_renumbering_keeps_superseded_rows_masked() {
    let mut w = World::new();
    let team = |t: &str| [("team", Value::String(t.into()))];
    // `z0` gets id 0, `a1..a3` ids 1..3; renumbering in key order swaps
    // `z0`'s old id 0 to `a1`.
    w.apply(0, &WStep::Commit(vec![put("z0", &team("eng"), &[])]));
    w.apply(1, &WStep::Flush);
    w.apply(
        2,
        &WStep::Commit(["a1", "a2", "a3"].iter().map(|id| put(id, &team("eng"), &[])).collect()),
    );
    w.apply(3, &WStep::Flush);
    w.apply(
        4,
        &WStep::Commit(["z0", "a1", "a2", "a3"].iter().map(|id| put(id, &team("ops"), &[])).collect()),
    );
    // `apply` asserts every superseded flushed version is masked.
    w.apply(5, &WStep::Migrate);
    let spec = QuerySpec::new(MODEL).with_total();
    let res = w.engine().confirmed_view().query(&spec, None).unwrap();
    assert_eq!(ids_of(&res), vec!["a1", "a2", "a3", "z0"]);
    assert_eq!(res.total, Some(4));
}

/// A page filtered by equality on a compound index's leading fields and
/// ordered by its last field is a range read of the index's ordered list:
/// flushed or in memory, it reads about one page of rows, not every match.
#[test]
fn compound_index_answers_filter_and_order_with_a_range_read() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut seq = 0;
    for i in 0..600i64 {
        let team = ["eng", "design", "ops"][(i % 3) as usize];
        let status = ["todo", "doing", "done"][((i / 3) % 3) as usize];
        commit(
            &mut engine,
            &mut seq,
            put(
                &format!("r{i:04}"),
                &[
                    ("team", Value::String(team.into())),
                    ("status", Value::String(status.into())),
                    ("rank", Value::I64((i * 7919) % 1000)),
                ],
                &[],
            ),
        );
    }
    let spec = QuerySpec {
        model: MODEL.into(),
        distinct_by: None,
        filter: Some(FilterExpr::and(vec![
            FilterExpr::eq("team", Value::String("eng".into())),
            FilterExpr::eq("status", Value::String("doing".into())),
        ])),
        sort: vec![SortField::asc("rank")],
        limit: Some(5),
        offset: None,
        after: None,
        include_total: false,
        select: None,
        aggregate: None,
    };
    let expected = |engine: &Engine| {
        let mut rows: Vec<(i64, String)> = engine
            .view()
            .scan_model(MODEL, None)
            .unwrap()
            .into_iter()
            .filter(|(_, r)| {
                r.scalar_field("team") == Some(&Value::String("eng".into()))
                    && r.scalar_field("status") == Some(&Value::String("doing".into()))
            })
            .map(|(k, r)| match r.scalar_field("rank") {
                Some(Value::I64(n)) => (*n, k.id.clone()),
                _ => unreachable!(),
            })
            .collect();
        rows.sort();
        rows.into_iter().take(5).map(|(_, id)| id).collect::<Vec<_>>()
    };
    for flushed in [false, true] {
        if flushed {
            engine.flush_l0().unwrap();
        }
        let explain = engine.view().explain(&spec, None, true).unwrap().format_text();
        assert!(explain.contains("OrderedWalk(__ordx:by_team_status_rank"), "{explain}");
        let page = engine.view().query(&spec, None).unwrap();
        assert_eq!(page.hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>(), expected(&engine));
        let rows_fetched: u64 = explain
            .split("rows_fetched=")
            .nth(1)
            .and_then(|t| t.split_whitespace().next())
            .and_then(|n| n.parse().ok())
            .unwrap();
        assert!(rows_fetched <= 6, "flushed={flushed}: {explain}");
    }
}

// ---------------------------------------------------------------------------
// A host's tail, kept between queries
// ---------------------------------------------------------------------------

/// A row as a write leaves it in the tail: its state, whether the write
/// deleted it, and the document of its flushed version.
#[derive(Debug, Clone)]
struct TailWrite {
    id: String,
    fields: Fields,
    groups: Vec<String>,
    deleted: bool,
    doc: Option<u64>,
}

#[derive(Debug, Clone)]
enum TailStep {
    /// Rows written (or written again, or deleted) since the last query.
    Write(Vec<TailWrite>),
    /// Rows that left the tail: a flush put them in the index.
    Leave(Vec<String>),
}

fn arb_tail_step() -> impl Strategy<Value = TailStep> {
    prop_oneof![
        5 => prop::collection::vec(
            (arb_id(), arb_fields(), arb_groups(), prop::bool::weighted(0.15), prop::option::of(0..40u64))
                .prop_map(|(id, fields, groups, deleted, doc)| TailWrite { id, fields, groups, deleted, doc }),
            0..5,
        )
        .prop_map(TailStep::Write),
        1 => prop::collection::vec(arb_id(), 1..6).prop_map(TailStep::Leave),
    ]
}

/// What a query over the rows of `layer` alone answers, as JSON (where a
/// `NaN` group key is the `null` of the rows it is grouped with).
fn answer_of(schema: &SchemaDescriptor, manifest: &Manifest, layer: &Arc<MemLayer>, spec: &QuerySpec) -> String {
    let tail = Tail {
        layers: vec![LayerRef::Shared(layer.clone())],
        masked: DocSet64::new(),
        masked_stats: BTreeMap::new(),
    };
    let limits = QueryLimits::default();
    let cache = FooterCache::default();
    let exec = match spec.aggregate {
        Some(_) => IndexExecution::aggregate(schema, manifest, spec.clone(), None, tail, &limits, &cache),
        None => IndexExecution::query(schema, manifest, spec.clone(), None, tail, &limits, &cache),
    };
    match exec.and_then(|mut e| e.run(&MemoryObjectStore::new())) {
        Ok(IndexOutput::Query(q)) => serde_json::to_string(&q).unwrap(),
        Ok(IndexOutput::Aggregate(a)) => serde_json::to_string(&a).unwrap(),
        Ok(other) => format!("{other:?}"),
        Err(_) => "rejected".into(),
    }
}

proptest! {
    #![proptest_config(cfg(96))]

    /// A tail a host keeps and updates answers every query like one built
    /// from the same rows afresh, and a query that began before an update
    /// keeps reading the rows it began with.
    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn host_tail_updates_match_a_fresh_build(
        steps in prop::collection::vec(arb_tail_step(), 1..12),
        specs in prop::collection::vec(prop_oneof![arb_spec(), arb_ranked_spec(), arb_aggregate()], 1..4),
    ) {
        let schema = schema_variant(false);
        let manifest = SyncbaseEngine::open(schema.clone(), MemoryObjectStore::new(), MemoryWalStore::new())
            .unwrap()
            .manifest()
            .clone();
        let mut rows: BTreeMap<String, TailRow> = BTreeMap::new();
        let mut kept = HostTail::new(&schema, MODEL, Vec::new());
        // Given only the rows each step wrote or removed.
        let mut applied = HostTail::new(&schema, MODEL, Vec::new());
        for (n, step) in steps.iter().enumerate() {
            let mut upserts = Vec::new();
            let mut removed = Vec::new();
            match step {
                TailStep::Write(writes) => {
                    for TailWrite { id, fields, groups, deleted, doc } in writes {
                        let seq = n as u64 + 1;
                        let mut row = seed_row(seq, fields, groups);
                        if *deleted {
                            let delete = MutationOp::Delete { model: MODEL.into(), id: id.clone(), sync_groups: None };
                            apply_primitive_op(&mut row, seq, &delete).unwrap();
                        }
                        let t = TailRow {
                            key: RowKey::new(MODEL, id.as_str()),
                            row,
                            flushed_doc_id: *doc,
                            flushed_lens: doc.map(|d| [("title".to_string(), d as u32 % 7)].into()).unwrap_or_default(),
                        };
                        upserts.push(t.clone());
                        rows.insert(id.clone(), t);
                    }
                }
                TailStep::Leave(ids) => ids.iter().for_each(|id| {
                    if rows.remove(id).is_some() {
                        removed.push(RowKey::new(MODEL, id.as_str()));
                    }
                }),
            }
            let before = kept.layer.clone();
            let applied_before = applied.layer.clone();
            applied.apply(&schema, upserts, &removed);
            let answers_before: Vec<_> = specs.iter().map(|s| answer_of(&schema, &manifest, &before, s)).collect();

            let now: Vec<TailRow> = rows.values().cloned().collect();
            kept.update(&schema, now.clone());
            let fresh = HostTail::new(&schema, MODEL, now);

            prop_assert_eq!(kept.layer.rows(), fresh.layer.rows());
            prop_assert_eq!(&kept.masked, &fresh.masked);
            prop_assert_eq!(&kept.masked_stats, &fresh.masked_stats);
            prop_assert_eq!(applied.layer.rows(), fresh.layer.rows());
            prop_assert_eq!(&applied.masked, &fresh.masked);
            prop_assert_eq!(&applied.masked_stats, &fresh.masked_stats);
            for (spec, was) in specs.iter().zip(&answers_before) {
                let ctx = serde_json::to_string(spec).unwrap();
                prop_assert_eq!(answer_of(&schema, &manifest, &kept.layer, spec), answer_of(&schema, &manifest, &fresh.layer, spec), "{}", ctx);
                prop_assert_eq!(&answer_of(&schema, &manifest, &before, spec), was, "snapshot: {}", ctx);
                prop_assert_eq!(answer_of(&schema, &manifest, &applied.layer, spec), answer_of(&schema, &manifest, &fresh.layer, spec), "applied: {}", ctx);
                prop_assert_eq!(&answer_of(&schema, &manifest, &applied_before, spec), was, "applied snapshot: {}", ctx);
            }
        }
    }
}

/// Pooled caches give data blocks what decoded lists leave: all of the pool
/// while lists are empty, less once lists fill some of their share.
#[test]
fn pooled_caches_lend_list_budget_to_data_blocks() {
    let caches = ReadCaches::pooled(40_000);
    let seg: Arc<str> = Arc::from("seg");
    // Far more than half the pool: a fixed split would refuse it.
    caches.data().insert(CacheRole::Main, &seg, 0, Arc::new(Vec::new()), 37_000);
    assert_eq!(caches.data().bytes(), 37_000);
    let ids: DocSet64 = (0..950u64).collect();
    let list = Arc::new(FileList::Range(RangeList::single("k", ids)));
    let w = list.weight();
    for key in ["a", "b"] {
        let req = ListReq::Key(PostingKey::index(MODEL, "__ord:title", key));
        caches.keep_list("file", &req, list.clone());
        assert!(caches.list("file", &req).is_some());
    }
    // 40_000 - 2w is below what the data block takes.
    assert!(40_000 - 2 * w < 37_000 && 40_000 - w >= 37_000);
    assert_eq!(caches.data().bytes(), 0, "the data block no longer fits beside the lists");
    caches.data().insert(CacheRole::Main, &seg, 0, Arc::new(Vec::new()), 40_000 - 2 * w);
    assert_eq!(caches.data().bytes(), 40_000 - 2 * w);
}

/// Pages ordered by row id over several flushes whose files interleave ids
/// (with updates and deletes moving rows between files) match a sort of
/// every matching row, cold and with the engine's caches warm, in both
/// directions and across cursors; a one-row page counts every match.
#[test]
fn id_ordered_pages_over_interleaved_files_match_a_full_sort() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut seq = 0;
    let team = |i: usize| Value::String(if i.is_multiple_of(3) { "ops" } else { "eng" }.into());
    let mut rows: BTreeMap<String, usize> = BTreeMap::new();
    for i in 0..240usize {
        let id = format!("k{:03}", (i * 37) % 240);
        commit(&mut engine, &mut seq, put(&id, &[("team", team(i)), ("rank", Value::I64(i as i64))], &["g:a"]));
        rows.insert(id, i);
        if i % 60 == 59 {
            engine.flush_l0().unwrap();
        }
    }
    for i in (0..240usize).step_by(7) {
        let id = format!("k{i:03}");
        if i % 2 == 0 {
            commit(&mut engine, &mut seq, MutationOp::Delete { model: MODEL.into(), id: id.clone(), sync_groups: None });
            rows.remove(&id);
        } else {
            commit(&mut engine, &mut seq, put(&id, &[("team", team(1)), ("rank", Value::I64(-1))], &["g:a"]));
            rows.insert(id, 1);
        }
    }
    engine.flush_l0().unwrap();
    // A few rows only in memory.
    for id in ["k001", "k500", "a000"] {
        commit(&mut engine, &mut seq, put(id, &[("team", team(1))], &["g:a"]));
        rows.insert(id.into(), 1);
    }
    let eng: Vec<String> = rows.iter().filter(|(_, i)| !i.is_multiple_of(3)).map(|(id, _)| id.clone()).collect();
    let filter = FilterExpr::eq("team", Value::String("eng".into()));
    for round in 0..2 {
        for desc in [false, true] {
            let mut want = eng.clone();
            if desc {
                want.reverse();
            }
            let sort = vec![if desc { SortField::desc("_id") } else { SortField::asc("_id") }];
            let spec = QuerySpec::new(MODEL).with_filter(filter.clone()).with_sort(sort).with_limit(7);
            let mut got = Vec::new();
            let mut page = engine.confirmed_view().query(&spec, None).unwrap();
            loop {
                got.extend(page.hits.iter().map(|h| h.id.clone()));
                let Some(cursor) = page.next_cursor.clone() else { break };
                page = engine.confirmed_view().query(&spec.clone().with_after(cursor), None).unwrap();
            }
            assert_eq!(got, want, "round {round} desc {desc}");
            let one = spec.clone().with_limit(1).with_total();
            let res = engine.confirmed_view().query(&one, None).unwrap();
            assert_eq!(res.total, Some(want.len()), "round {round} desc {desc}");
            assert_eq!(res.hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(), vec![want[0].as_str()]);
        }
    }
}

/// Threads querying one engine at once, through its shared caches (decoded
/// lists, index and data blocks, row ids, footers) and with a data block
/// cache too small for the store, get the answers one cold thread gets.
#[test]
fn concurrent_queries_through_shared_caches_agree_with_a_cold_run() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut seq = 0;
    for i in 0..300usize {
        let id = format!("c{:03}", (i * 37) % 300);
        let fields = [
            ("team", Value::String(["eng", "ops", "des"][i % 3].into())),
            ("status", Value::String(["open", "done"][i % 2].into())),
            ("rank", Value::I64((i * 7 % 50) as i64)),
        ];
        commit(&mut engine, &mut seq, put(&id, &fields, &["g:a"]));
        if i % 75 == 74 {
            engine.flush_l0().unwrap();
        }
    }
    for i in (0..300usize).step_by(11) {
        commit(&mut engine, &mut seq, MutationOp::Delete { model: MODEL.into(), id: format!("c{i:03}"), sync_groups: None });
    }
    engine.set_block_cache_bytes(3 * crate::segment::DEFAULT_BLOCK_SIZE);
    let eq = |f: &str, v: &str| FilterExpr::eq(f, Value::String(v.into()));
    let specs: Vec<QuerySpec> = vec![
        QuerySpec::new(MODEL).with_filter(eq("team", "eng")).with_sort(vec![SortField::asc("_id")]).with_limit(9),
        QuerySpec::new(MODEL).with_filter(eq("team", "ops")).with_sort(vec![SortField::desc("_id")]).with_limit(9),
        QuerySpec::new(MODEL)
            .with_filter(FilterExpr::And { clauses: vec![eq("team", "des"), eq("status", "done")] })
            .with_sort(vec![SortField::desc("rank")])
            .with_limit(7)
            .with_total(),
        QuerySpec::new(MODEL).with_filter(eq("status", "open")).with_limit(1).with_total(),
    ];
    let answer = |e: &Engine, spec: &QuerySpec| {
        let r = e.confirmed_view().query(spec, None).unwrap();
        (r.hits.into_iter().map(|h| (h.id, h.fields)).collect::<Vec<_>>(), r.total)
    };
    // The first query of each spec runs with cold caches.
    let cold: Vec<_> = specs.iter().map(|s| answer(&engine, s)).collect();
    assert!(cold.iter().all(|(hits, _)| !hits.is_empty()));
    std::thread::scope(|scope| {
        for t in 0..4 {
            let (engine, specs, cold) = (&engine, &specs, &cold);
            scope.spawn(move || {
                for round in 0..40 {
                    let i = (round + t) % specs.len();
                    assert_eq!(answer(engine, &specs[i]), cold[i], "thread {t} round {round} spec {i}");
                }
            });
        }
    });
}

/// An ordered compound walk over keys with many documents each (stored as
/// sets) and keys with few (stored inline) returns the rows a full sort
/// would, through cursors.
#[test]
fn ordered_walk_over_large_and_small_keys_matches_a_full_sort() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut seq = 0;
    let mut want: Vec<(i64, String)> = Vec::new();
    for i in 0..600i64 {
        // Ranks 0..10 hold ~40 rows each; the rest hold one or two.
        let rank = if i % 3 == 0 { i % 10 } else { 10 + i % 200 };
        let id = format!("w{i:04}");
        let status = if i % 2 == 0 { "open" } else { "done" };
        let fields = [
            ("team", Value::String("eng".into())),
            ("status", Value::String(status.into())),
            ("rank", Value::I64(rank)),
        ];
        commit(&mut engine, &mut seq, put(&id, &fields, &["g:a"]));
        if status == "open" {
            want.push((rank, id));
        }
        if i % 150 == 149 {
            engine.flush_l0().unwrap();
        }
    }
    want.sort_by(|a, b| b.cmp(a));
    let want: Vec<String> = want.into_iter().map(|(_, id)| id).collect();
    let spec = QuerySpec::new(MODEL)
        .with_filter(FilterExpr::And {
            clauses: vec![
                FilterExpr::eq("team", Value::String("eng".into())),
                FilterExpr::eq("status", Value::String("open".into())),
            ],
        })
        .with_sort(vec![SortField::desc("rank"), SortField::desc("_id")])
        .with_limit(23);
    for _ in 0..2 {
        let mut got = Vec::new();
        let mut page = engine.confirmed_view().query(&spec, None).unwrap();
        loop {
            got.extend(page.hits.iter().map(|h| h.id.clone()));
            let Some(cursor) = page.next_cursor.clone() else { break };
            page = engine.confirmed_view().query(&spec.clone().with_after(cursor), None).unwrap();
        }
        assert_eq!(got, want);
    }
}

/// Patching a scalar field of an in-memory row keeps its text searchable
/// and its score; patching the text replaces the old terms.
#[test]
fn scalar_patches_keep_text_postings_and_text_patches_replace_them() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut seq = 0;
    for i in 0..6 {
        let title = if i == 0 { "alpha alpha beta" } else { "alpha gamma gamma gamma" };
        commit(&mut engine, &mut seq, put(&format!("p{i}"), &[("title", Value::String(title.into()))], &[]));
    }
    let search = |engine: &Engine, word: &str| {
        let spec = QuerySpec::new(MODEL)
            .with_filter(FilterExpr::text(Some("title".into()), word))
            .with_sort(vec![SortField::desc("_score")]);
        let res = engine.confirmed_view().query(&spec, None).unwrap();
        res.hits.iter().map(|h| (h.id.clone(), h.score)).collect::<Vec<_>>()
    };
    let before = search(&engine, "alpha");
    assert_eq!(before.len(), 6);
    let patch = |fields: &[(&str, Value)]| MutationOp::Patch {
        model: MODEL.into(),
        id: "p0".into(),
        fields: fields.iter().map(|(k, v)| (k.to_string(), v.clone())).collect(),
        sync_groups: None,
    };
    for status in ["open", "done"] {
        commit(&mut engine, &mut seq, patch(&[("status", Value::String(status.into()))]));
        assert_eq!(search(&engine, "alpha"), before);
        assert_eq!(search(&engine, "beta").len(), 1);
    }
    commit(&mut engine, &mut seq, patch(&[("title", Value::String("delta".into()))]));
    assert!(search(&engine, "beta").is_empty());
    assert_eq!(search(&engine, "delta").iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), vec!["p0"]);
    assert_eq!(search(&engine, "alpha").len(), 5);
}

/// What the index files say about authorization is cached per set of groups:
/// a group that contains the old separator shared the entry of two groups,
/// and its caller read their rows.
#[test]
fn cached_authorization_is_kept_apart_per_set_of_groups() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut seq = 0;
    for (id, group) in [("1", "a"), ("2", "b"), ("3", "a\x1fb")] {
        commit(&mut engine, &mut seq, put(id, &[("rank", Value::I64(1))], &[group]));
    }
    engine.flush_l0().unwrap();
    let query = |groups: &[&str]| {
        let sf = SyncFilter { sync_groups: groups.iter().map(|g| g.to_string()).collect(), subscriptions: Default::default() };
        let spec = QuerySpec::new(MODEL).with_filter(FilterExpr::eq("rank", Value::I64(1)));
        ids_of(&engine.confirmed_view().query(&spec, Some(&sf)).unwrap())
    };
    assert_eq!(query(&["a", "b"]), ["1", "2"]);
    assert_eq!(query(&["a\x1fb"]), ["3"]);
}

/// The window size of a plan was added up without a check.
#[test]
fn a_plan_of_the_largest_limit_and_offset_is_described() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    commit(&mut engine, &mut 0, put("a", &[("rank", Value::I64(1))], &[]));
    let limits = QueryLimits { max_limit: usize::MAX, ..QueryLimits::default() };
    for (limit, offset) in [(u64::MAX, 0), (1, u64::MAX), (u64::MAX, u64::MAX)] {
        let spec: QuerySpec =
            serde_json::from_value(serde_json::json!({ "model": MODEL, "limit": limit, "offset": offset })).unwrap();
        let plan = view_exec::explain(&engine.view(), &spec, None, &limits, true).unwrap();
        assert!(plan.selection.contains(&format!("k={}", usize::MAX)), "{}", plan.selection);
    }
}

/// A key given twice counted its flushed version twice in the statistics, and
/// kept the version of its first copy hidden.
#[test]
fn a_host_tail_counts_a_key_given_twice_once() {
    let schema = schema_variant(false);
    let row = |id: &str, doc: Option<u64>| TailRow {
        key: RowKey::new(MODEL, id),
        row: seed_row(1, &Fields::new(), &[]),
        flushed_doc_id: doc,
        flushed_lens: doc.map(|d| [("title".to_string(), d as u32)].into()).unwrap_or_default(),
    };
    for (rows, last) in [
        (vec![row("a", Some(5)), row("b", Some(7)), row("a", Some(5))], vec![row("a", Some(5)), row("b", Some(7))]),
        (vec![row("a", Some(5)), row("a", Some(6))], vec![row("a", Some(6))]),
        (vec![row("a", Some(5)), row("a", None)], vec![row("a", None)]),
    ] {
        let mut twice = HostTail::new(&schema, MODEL, rows);
        let once = HostTail::new(&schema, MODEL, last);
        assert_eq!(twice.masked, once.masked);
        assert_eq!(twice.masked_stats, once.masked_stats);
        twice.apply(&schema, Vec::new(), &[RowKey::new(MODEL, "a"), RowKey::new(MODEL, "b")]);
        assert!(twice.masked.is_empty() && twice.masked_stats.is_empty());
    }
}

/// Point scans of an `indexed` field: `scan`, the count and the frame agree
/// on keys no filter can name, and on the order.
#[test]
fn scans_of_a_field_agree_on_odd_keys_and_on_the_order() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut seq = 0;
    let values = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.0];
    for (i, v) in values.iter().chain(&values).enumerate() {
        commit(&mut engine, &mut seq, put(&format!("n{i}"), &[("rank", Value::F64(*v)), ("kind", Value::String("k".into()))], &[]));
        if i == 3 {
            engine.flush_l0().unwrap();
        }
    }
    for (i, team) in ["NaN", "nan", "inf", "infinity"].iter().enumerate() {
        commit(&mut engine, &mut seq, put(&format!("s{i}"), &[("team", Value::String(team.to_string())), ("kind", Value::String("k".into()))], &[]));
    }
    let view = engine.view();
    let cases: [(&str, &str, &[&str]); 9] = [
        ("rank", "NaN", &["n0", "n4"]),
        ("rank", "inf", &["n1", "n5"]),
        ("rank", "-inf", &["n2", "n6"]),
        ("rank", "infinity", &[]),
        ("rank", "1", &["n3", "n7"]),
        ("team", "NaN", &["s0"]),
        ("team", "nan", &["s1"]),
        ("team", "infinity", &["s3"]),
        ("by_team_kind", "inf\x1fk", &["s2"]),
    ];
    for (index, key, want) in cases {
        for descending in [false, true] {
            let spec = ScanSpec { descending, ..ScanSpec::key(MODEL, index, key) };
            let mut want = want.to_vec();
            if descending {
                want.reverse();
            }
            let ids = |rows: Vec<(RowKey, RowState)>| rows.into_iter().map(|(k, _)| k.id).collect::<Vec<_>>();
            assert_eq!(ids(view_exec::scan(&view, &spec, None).unwrap()), want, "{index} {key} {descending}");
            let frame = view_exec::scan_frame(&view, &spec, None).unwrap();
            assert_eq!(ids(crate::value::decode_rows(&frame).unwrap()), want, "frame: {index} {key} {descending}");
            assert_eq!(view_exec::scan_count(&view, &spec, None).unwrap(), want.len(), "count: {index} {key}");
        }
    }
}

/// An execution finds the footers it read itself in its cache on its next
/// step: those are no cache hits.
#[test]
fn explain_counts_only_footers_that_were_cached_before() {
    let mut engine = SyncbaseEngine::open(schema_variant(false), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut seq = 0;
    for i in 0..3 {
        commit(&mut engine, &mut seq, put(&format!("r{i}"), &[("rank", Value::I64(i))], &[]));
        engine.flush_l0().unwrap();
    }
    let files = engine.manifest().index.files().count() as u64;
    let segments = engine.manifest().segments.len() as u64;
    let spec = QuerySpec::new(MODEL).with_filter(FilterExpr::eq("rank", Value::I64(1)));
    let (_, _, exec) = run_new(&engine, TailView::Confirmed, &spec, None);
    let io = exec.io();
    assert_eq!((io.index_footers, io.footer_cache_hits), (files, 0));
    assert!(io.segment_footers > 0);
    let mut used: Vec<&str> = exec.footers_used().collect();
    used.sort();
    used.dedup();
    assert_eq!(used.len() as u64, files + io.segment_footers);
    let v = engine.confirmed_view();
    let tail = view_exec::tail(&v, MODEL).unwrap();
    let limits = QueryLimits::default();
    let warm = IndexExecution::query(engine.schema(), engine.manifest(), spec, None, tail, &limits, exec.footer_cache()).unwrap();
    let (_, _, warm) = drive(warm, engine.objects());
    assert_eq!((warm.io().index_footers, warm.io().segment_footers), (0, 0));
    assert_eq!(warm.io().footer_cache_hits, files + io.segment_footers);
    assert!(segments >= io.segment_footers);
}
