//! Model-based state-machine test of optimistic overlays and named forks.
//!
//! Random sequences of `apply_local`, `apply_local_to_overlay`,
//! `create_overlay`, `promote_overlay`, `discard_overlay`, `evict_rows`, and
//! `apply_server_batch` (confirmations, coalesced confirmations, rejections,
//! other users' writes, and commands that go stale) drive one engine. After
//! every step:
//! - `view()` equals the confirmed state plus the remaining pending mutations
//!   replayed in order (stale commands skipped), rebuilt from scratch;
//! - `confirmed_view()` equals a reference engine that only saw server batches;
//! - every named overlay equals the confirmed state plus its own pending ops
//!   (a server batch drops the writes it settles from them too: a fork of the
//!   optimistic view carries copies of the default view's writes);
//! - promoting a fork appends only writes the default view does not have
//!   pending, so no write is pending twice;
//! - failed calls leave the engine completely unchanged;
//! - the engine's search index satisfies the RFC 0003 invariants
//!   (`common/index_invariants.rs`) over its flushed rows, including after
//!   `flush_l0` and `compact_all` steps interleaved with the above.

#[path = "common/index_invariants.rs"]
mod inv;

#[path = "common/ids.rs"]
mod ids;
use ids::{rid};

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use syncbase_core::{
    CommandHandler, CommittedEvent, Error, FieldSchema, FieldType, FieldValue, LoadStrategy,
    MemoryObjectStore, MemoryWalStore, ModelSchema, MutationOp, PendingMutation, ReadView,
    RejectedEvent, Result, RowKey, RowState, SchemaDescriptor, ServerBatch, SyncbaseEngine, Value,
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

const IDS: [&str; 3] = ["a", "b", "c"];
const GROUPS: [&str; 2] = ["g:1", "g:2"];
const NAMES: [&str; 2] = ["draft", "sandbox"];
const VOTE_CAP: i64 = 3;

fn schema() -> SchemaDescriptor {
    let f = |name: &str, field_type, indexed| FieldSchema {
        name: name.into(),
        field_type,
        indexed,
        lazy: false,
        crdt_codec: None,
        full_text: false,
    };
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Todo".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![
            FieldSchema { full_text: true, ..f("title", FieldType::String, false) },
            f("status", FieldType::String, true),
            f("votes", FieldType::Number, false),
            f("body", FieldType::Crdt, false),
        ],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

/// `votes += 1`, failing once the cap is reached so pending commands can go
/// stale when the confirmed state moves underneath them.
struct CappedIncrement;

impl CommandHandler for CappedIncrement {
    fn execute(
        &self,
        model: &str,
        id: &str,
        current: Option<&RowState>,
        _payload: &Value,
    ) -> Result<Vec<MutationOp>> {
        let prev = match current.and_then(|r| r.scalar_field("votes")) {
            Some(Value::I64(n)) => *n,
            _ => 0,
        };
        if prev >= VOTE_CAP {
            return Err(Error::Validation("vote cap reached".into()));
        }
        Ok(vec![MutationOp::Patch {
            model: model.into(),
            id: id.into(),
            fields: [("votes".to_string(), Value::I64(prev + 1))].into(),
            sync_groups: None,
        }])
    }
}

fn new_engine() -> Engine {
    let mut e =
        SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    e.register_command("inc", CappedIncrement);
    e
}

// ---------------------------------------------------------------------------
// Projections
// ---------------------------------------------------------------------------

/// Row values without per-field seqs (pending seqs depend on local numbering);
/// CRDT updates keep their order but drop seqs.
type Proj = (BTreeMap<String, String>, BTreeSet<String>);

fn proj(r: &RowState) -> Proj {
    let fields = r
        .fields
        .iter()
        .map(|(k, e)| {
            let v = match &e.value {
                FieldValue::Scalar(v) => format!("{v:?}"),
                FieldValue::Crdt(c) => format!(
                    "{:?}/{:?}",
                    c.checkpoint,
                    c.updates.iter().map(|(_, b)| b).collect::<Vec<_>>()
                ),
            };
            (k.clone(), v)
        })
        .collect();
    (fields, r.sync_groups.clone())
}

#[derive(Debug, PartialEq)]
struct ViewReads {
    rows: Vec<(RowKey, Proj)>,
    status: Vec<Vec<RowKey>>,
    groups: Vec<Vec<RowKey>>,
}

fn reads(v: &ReadView<'_, MemoryObjectStore>) -> ViewReads {
    let keys = |rows: Vec<(RowKey, RowState)>| rows.into_iter().map(|(k, _)| k).collect();
    ViewReads {
        rows: v
            .scan_model("Todo", None)
            .unwrap()
            .into_iter()
            .map(|(k, r)| (k, proj(&r)))
            .collect(),
        status: ["todo", "done"]
            .iter()
            .map(|s| keys(v.scan_index("Todo", "status", s, None).unwrap()))
            .collect(),
        groups: GROUPS
            .iter()
            .map(|g| keys(v.scan_sync_group(g, None).unwrap()))
            .collect(),
    }
}

/// Everything observable about the engine, for "an `Err` changed nothing".
#[derive(Debug, PartialEq)]
struct Snapshot {
    view: ViewReads,
    confirmed: ViewReads,
    named: Vec<(String, ViewReads, Vec<PendingMutation>)>,
    pending: Vec<PendingMutation>,
    head: u64,
    manifest: String,
}

fn snapshot(e: &Engine) -> Snapshot {
    Snapshot {
        view: reads(&e.view()),
        confirmed: reads(&e.confirmed_view()),
        named: e
            .list_overlays()
            .into_iter()
            .map(|n| {
                let r = reads(&e.overlay_view(&n).unwrap());
                let p = e.overlay_pending_mutations(&n).unwrap().to_vec();
                (n, r, p)
            })
            .collect(),
        pending: e.pending_mutations().to_vec(),
        head: e.head_seq(),
        manifest: format!("{:?}", e.manifest()),
    }
}

/// Snapshots equal in everything but the manifest.
fn same_views(a: &Snapshot, b: &Snapshot) -> bool {
    a.view == b.view && a.confirmed == b.confirmed && a.named == b.named && a.pending == b.pending && a.head == b.head
}

/// Confirmed state of `e` plus `pending` replayed in order on a fresh engine;
/// mutations that fail against that state are skipped.
fn replayed(e: &Engine, pending: &[PendingMutation]) -> ViewReads {
    let mut fresh = new_engine();
    fresh
        .hydrate_rows(&e.export_confirmed_rows(true).unwrap(), Some(e.head_seq()))
        .unwrap();
    for p in pending {
        let _ = fresh.apply_local(p.client_event_id.clone(), p.op.clone());
    }
    reads(&fresh.view())
}

// ---------------------------------------------------------------------------
// Actions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Action {
    Local(MutationOp),
    LocalTo(usize, MutationOp),
    Create(usize, bool),
    Promote(usize),
    Discard(usize),
    Evict(Vec<RowKey>),
    Flush,
    Compact,
    Server {
        /// Pending entries (by index) the server confirms, optionally two at a
        /// time as one coalesced event.
        confirm: Vec<(prop::sample::Index, bool)>,
        reject: Vec<prop::sample::Index>,
        others: Vec<MutationOp>,
    },
}

fn key() -> impl Strategy<Value = String> {
    prop::sample::select(&IDS[..]).prop_map(rid)
}

fn groups() -> impl Strategy<Value = Vec<String>> {
    prop::sample::subsequence(&GROUPS[..], 0..=2).prop_map(|g| g.into_iter().map(String::from).collect())
}

fn fields() -> impl Strategy<Value = BTreeMap<String, Value>> {
    (
        prop::option::of("[a-c]{1,2}( [a-c]{1,2}){0,2}"),
        prop::option::of(prop::sample::select(vec!["todo", "done"])),
        prop::option::of(0i64..5),
    )
        .prop_map(|(t, s, v)| {
            let mut m = BTreeMap::new();
            if let Some(t) = t {
                m.insert("title".into(), Value::String(t));
            }
            if let Some(s) = s {
                m.insert("status".into(), Value::String(s.into()));
            }
            if let Some(v) = v {
                m.insert("votes".into(), Value::I64(v));
            }
            m
        })
}

fn primitive() -> impl Strategy<Value = MutationOp> {
    let model = || "Todo".to_string();
    prop_oneof![
        (key(), fields(), groups()).prop_map(move |(id, fields, sync_groups)| MutationOp::Put { model: model(), id, fields, sync_groups }),
        (key(), fields(), prop::option::of(groups())).prop_map(move |(id, fields, sync_groups)| MutationOp::Patch { model: model(), id, fields, sync_groups }),
        key().prop_map(move |id| MutationOp::Delete { model: model(), id, sync_groups: None }),
        (key(), prop::collection::vec(0u8..3, 1..3)).prop_map(move |(id, update)| MutationOp::CrdtUpdate {
            model: model(), id, field: "body".into(), update, sync_groups: None
        }),
    ]
}

fn command(name: &'static str) -> impl Strategy<Value = MutationOp> {
    key().prop_map(move |id| MutationOp::Command {
        name: name.into(),
        model: "Todo".into(),
        id,
        payload: Value::Null,
        sync_groups: None,
    })
}

fn local_op() -> impl Strategy<Value = MutationOp> {
    let simple = prop_oneof![4 => primitive(), 3 => command("inc")];
    prop_oneof![
        8 => simple.clone(),
        1 => command("boom"),
        2 => (key(), prop::collection::vec(simple, 1..4), prop::option::of(groups())).prop_map(|(id, ops, sync_groups)| MutationOp::Batch {
            model: "Todo".into(), id, ops, sync_groups
        }),
    ]
}

fn action() -> impl Strategy<Value = Action> {
    prop_oneof![
        6 => local_op().prop_map(Action::Local),
        3 => (0..NAMES.len(), local_op()).prop_map(|(n, op)| Action::LocalTo(n, op)),
        2 => (0..NAMES.len(), any::<bool>()).prop_map(|(n, f)| Action::Create(n, f)),
        1 => (0..NAMES.len()).prop_map(Action::Promote),
        1 => (0..NAMES.len()).prop_map(Action::Discard),
        1 => prop::collection::vec(key().prop_map(|id| RowKey::new("Todo", id)), 1..3).prop_map(Action::Evict),
        2 => Just(Action::Flush),
        1 => Just(Action::Compact),
        4 => (
            prop::collection::vec((any::<prop::sample::Index>(), any::<bool>()), 0..3),
            prop::collection::vec(any::<prop::sample::Index>(), 0..2),
            prop::collection::vec(prop_oneof![3 => primitive(), 1 => command("inc")], 0..3),
        )
            .prop_map(|(confirm, reject, others)| Action::Server { confirm, reject, others }),
    ]
}

fn touches(op: &MutationOp, keys: &BTreeSet<RowKey>) -> bool {
    keys.contains(&op.row_key())
        || matches!(op, MutationOp::Batch { ops, .. } if ops.iter().any(|o| touches(o, keys)))
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

struct Harness {
    engine: Engine,
    /// Receives only the server batches the engine accepted.
    confirmed: Engine,
    next_id: u32,
}

impl Harness {
    fn id(&mut self) -> String {
        self.next_id += 1;
        format!("c{}", self.next_id)
    }

    fn step(&mut self, action: &Action) -> std::result::Result<(), TestCaseError> {
        let before = snapshot(&self.engine);
        match action {
            Action::Local(op) => {
                let id = self.id();
                let res = self.engine.apply_local(id.clone(), op.clone());
                if res.is_err() {
                    prop_assert_eq!(&snapshot(&self.engine), &before, "failed apply_local mutated engine");
                } else {
                    prop_assert_eq!(&self.engine.pending_mutations().last().unwrap().client_event_id, &id);
                }
            }
            Action::LocalTo(n, op) => {
                let id = self.id();
                if self.engine.apply_local_to_overlay(NAMES[*n], id, op.clone()).is_err() {
                    prop_assert_eq!(&snapshot(&self.engine), &before, "failed apply_local_to_overlay mutated engine");
                }
                // Default view and confirmed view never see fork edits.
                let after = snapshot(&self.engine);
                prop_assert_eq!(&after.view, &before.view);
                prop_assert_eq!(&after.pending, &before.pending);
            }
            Action::Create(n, from_optimistic) => {
                let existed = self.engine.list_overlays().contains(&NAMES[*n].to_string());
                let res = self.engine.create_overlay(NAMES[*n], *from_optimistic);
                prop_assert_eq!(res.is_err(), existed);
                if existed {
                    prop_assert_eq!(&snapshot(&self.engine), &before);
                } else if *from_optimistic {
                    let ids = |p: &[PendingMutation]| p.iter().map(|m| m.client_event_id.clone()).collect::<Vec<_>>();
                    prop_assert_eq!(ids(self.engine.overlay_pending_mutations(NAMES[*n]).unwrap()), ids(self.engine.pending_mutations()));
                }
            }
            Action::Promote(n) => {
                let name = NAMES[*n];
                // A fork of the optimistic view carries the default view's
                // pending writes: those stay where they are, once.
                let named: Vec<PendingMutation> = match self.engine.overlay_pending_mutations(name) {
                    Ok(p) => p
                        .iter()
                        .filter(|m| !before.pending.iter().any(|d| d.client_event_id == m.client_event_id))
                        .cloned()
                        .collect(),
                    Err(_) => Vec::new(),
                };
                match self.engine.promote_overlay(name) {
                    Ok((promoted, _)) => {
                        let ids = |p: &[PendingMutation]| p.iter().map(|m| m.client_event_id.clone()).collect::<Vec<_>>();
                        let mut expected = ids(&before.pending);
                        expected.extend(ids(&named));
                        prop_assert_eq!(ids(self.engine.pending_mutations()), expected);
                        let unique: BTreeSet<String> = ids(self.engine.pending_mutations()).into_iter().collect();
                        prop_assert_eq!(unique.len(), self.engine.pending_mutations().len(), "a pending write twice");
                        prop_assert_eq!(ids(&promoted), ids(&named));
                        prop_assert!(!self.engine.list_overlays().contains(&name.to_string()));
                        // Promoting equals applying the fork's ops to the default overlay.
                        let mut all = before.pending.clone();
                        all.extend(named);
                        prop_assert_eq!(reads(&self.engine.view()), replayed(&self.engine, &all));
                    }
                    Err(_) => prop_assert_eq!(&snapshot(&self.engine), &before, "failed promote mutated engine"),
                }
            }
            Action::Discard(n) => {
                let existed = self.engine.discard_overlay(NAMES[*n]);
                prop_assert!(self.engine.overlay_view(NAMES[*n]).is_err());
                prop_assert!(self.engine.overlay_pending_mutations(NAMES[*n]).is_err());
                let after = snapshot(&self.engine);
                prop_assert_eq!(&after.view, &before.view);
                prop_assert_eq!(&after.confirmed, &before.confirmed);
                prop_assert_eq!(after.named.len() + usize::from(existed), before.named.len());
            }
            Action::Flush => {
                self.engine.flush_l0().unwrap();
                let after = snapshot(&self.engine);
                prop_assert!(same_views(&after, &before), "flush changed a view");
            }
            Action::Compact => {
                self.engine.compact_all(0, None).unwrap();
                let after = snapshot(&self.engine);
                prop_assert!(same_views(&after, &before), "compaction changed a view");
            }
            Action::Evict(keys) => {
                let set: BTreeSet<RowKey> = keys.iter().cloned().collect();
                let named_before: Vec<(String, Vec<PendingMutation>)> =
                    before.named.iter().map(|(n, _, p)| (n.clone(), p.clone())).collect();
                self.engine.evict_rows(keys).unwrap();
                self.confirmed.evict_rows(keys).unwrap();
                let keep = |p: &[PendingMutation]| -> Vec<PendingMutation> {
                    p.iter().filter(|m| !touches(&m.op, &set)).cloned().collect()
                };
                prop_assert_eq!(self.engine.pending_mutations(), &keep(&before.pending)[..]);
                for (n, p) in named_before {
                    prop_assert_eq!(self.engine.overlay_pending_mutations(&n).unwrap(), &keep(&p)[..]);
                }
                for k in &set {
                    prop_assert!(self.engine.get_raw_confirmed(&k.model, &k.id).unwrap().is_none());
                    prop_assert!(self.engine.view().get_raw(k).unwrap().is_none());
                }
            }
            Action::Server { confirm, reject, others } => {
                let pending = before.pending.clone();
                let mut seq = self.engine.head_seq();
                let mut events = Vec::new();
                let mut done: BTreeSet<String> = BTreeSet::new();
                if !pending.is_empty() {
                    for (idx, coalesce) in confirm {
                        let i = idx.index(pending.len());
                        let p = &pending[i];
                        seq += 1;
                        let mut ev = CommittedEvent::new(seq, Some(p.client_event_id.clone()), p.op.clone());
                        done.insert(p.client_event_id.clone());
                        if *coalesce && i + 1 < pending.len() {
                            let q = &pending[i + 1];
                            ev.op = MutationOp::Batch {
                                model: "Todo".into(),
                                id: p.op.row_key().id,
                                ops: vec![p.op.clone(), q.op.clone()],
                                sync_groups: None,
                            };
                            ev.coalesced_client_event_ids = Some(vec![q.client_event_id.clone()]);
                            done.insert(q.client_event_id.clone());
                        }
                        events.push(ev);
                    }
                }
                for op in others {
                    seq += 1;
                    events.push(CommittedEvent::new(seq, Some("other-user".into()), op.clone()));
                }
                let mut rejected = Vec::new();
                if !pending.is_empty() {
                    for idx in reject {
                        let id = pending[idx.index(pending.len())].client_event_id.clone();
                        done.insert(id.clone());
                        rejected.push(RejectedEvent { client_event_id: id, reason: "no".into() });
                    }
                }
                let batch = ServerBatch { events, rejected, head_seq: seq, ..Default::default() };
                let res = self.engine.apply_server_batch(&batch);
                let reference = self.confirmed.apply_server_batch(&batch);
                prop_assert_eq!(res.is_ok(), reference.is_ok(), "engine and reference disagree on {:?}", batch);
                if res.is_err() {
                    prop_assert_eq!(&snapshot(&self.engine), &before, "failed server batch mutated engine");
                } else {
                    let expected: Vec<PendingMutation> =
                        pending.into_iter().filter(|p| !done.contains(&p.client_event_id)).collect();
                    prop_assert_eq!(self.engine.pending_mutations(), &expected[..]);
                    prop_assert_eq!(self.engine.head_seq(), seq.max(before.head));
                    // Drafts keep their own writes; copies of settled default
                    // writes (a fork of the optimistic view) leave them.
                    for (n, _, p) in &before.named {
                        let kept: Vec<PendingMutation> =
                            p.iter().filter(|m| !done.contains(&m.client_event_id)).cloned().collect();
                        prop_assert_eq!(self.engine.overlay_pending_mutations(n).unwrap(), &kept[..]);
                    }
                }
            }
        }
        self.check()
    }

    fn check(&self) -> std::result::Result<(), TestCaseError> {
        let e = &self.engine;
        inv::check(e.objects(), e.manifest(), &schema(), e.index_deleted())
            .map_err(|err| TestCaseError::fail(format!("engine index: {err}")))?;
        inv::check(self.confirmed.objects(), self.confirmed.manifest(), &schema(), self.confirmed.index_deleted())
            .map_err(|err| TestCaseError::fail(format!("reference engine index: {err}")))?;
        prop_assert_eq!(reads(&e.confirmed_view()), reads(&self.confirmed.view()), "confirmed_view leaked edits");
        prop_assert_eq!(reads(&e.view()), replayed(e, e.pending_mutations()), "view != confirmed + pending");
        for name in e.list_overlays() {
            prop_assert_eq!(
                reads(&e.overlay_view(&name).unwrap()),
                replayed(e, e.overlay_pending_mutations(&name).unwrap()),
                "named overlay {} != confirmed + its pending", name
            );
        }
        Ok(())
    }
}

proptest! {
    #![proptest_config(cfg(128))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn overlays_match_confirmed_plus_pending(actions in prop::collection::vec(action(), 1..30)) {
        let mut h = Harness { engine: new_engine(), confirmed: new_engine(), next_id: 0 };
        for a in &actions {
            h.step(a)?;
        }
    }
}

/// A pending command that goes stale during a server batch is skipped from the
/// view, stays pending, and does not disturb the batch or other pending ops.
#[test]
fn stale_pending_command_is_skipped_not_fatal() {
    let mut e = new_engine();
    let inc = MutationOp::Command {
        name: "inc".into(),
        model: "Todo".into(),
        id: rid("a"),
        payload: Value::Null,
        sync_groups: None,
    };
    e.apply_local("p1", inc).unwrap();
    e.apply_local(
        "p2",
        MutationOp::Patch {
            model: "Todo".into(),
            id: rid("a"),
            fields: [("title".to_string(), Value::String("mine".into()))].into(),
            sync_groups: None,
        },
    )
    .unwrap();
    let batch = ServerBatch {
        events: vec![CommittedEvent::new(
            1,
            None,
            MutationOp::Put {
                model: "Todo".into(),
                id: rid("a"),
                fields: [("votes".to_string(), Value::I64(VOTE_CAP))].into(),
                sync_groups: vec![],
            },
        )],
        rejected: vec![],
        head_seq: 1,
        ..Default::default()
    };
    e.apply_server_batch(&batch).unwrap();
    assert_eq!(e.head_seq(), 1);
    assert_eq!(e.pending_mutations().len(), 2);
    let row = e.get("Todo", &rid("a")).unwrap().unwrap();
    assert_eq!(row.scalar_field("votes"), Some(&Value::I64(VOTE_CAP)));
    assert_eq!(row.scalar_field("title"), Some(&Value::String("mine".into())));
}

/// Puts its payload into the document field, or a title when there is none.
struct Fill;

impl CommandHandler for Fill {
    fn execute(&self, model: &str, id: &str, _: Option<&RowState>, payload: &Value) -> Result<Vec<MutationOp>> {
        let field = if matches!(payload, Value::Null) { "body" } else { "title" };
        Ok(vec![MutationOp::Patch {
            model: model.into(),
            id: id.into(),
            fields: [(field.to_string(), payload.clone())].into(),
            sync_groups: None,
        }])
    }
}

/// A write the server would refuse, or a command that expands to one, is neither shown nor kept
/// in any view. An event of the log is not checked again.
#[test]
fn a_write_the_server_would_refuse_is_neither_shown_nor_pending() {
    let mut e = new_engine();
    e.register_command("fill", Fill);
    e.create_overlay("draft", false).unwrap();
    let document = |id: String| MutationOp::Patch {
        model: "Todo".into(),
        id,
        fields: [("body".to_string(), Value::Null)].into(),
        sync_groups: None,
    };
    let fill = |payload| MutationOp::Command { name: "fill".into(), model: "Todo".into(), id: rid("a"), payload, sync_groups: None };
    let batch = |ops| MutationOp::Batch { model: "Todo".into(), id: rid("a"), ops, sync_groups: None };
    let title = |id: String| MutationOp::Delete { model: "Todo".into(), id, sync_groups: None };
    for (op, reason) in [
        (title("a".into()), "invalid row ID 'a'"),
        (batch(vec![title(rid("a")), title("b".into())]), "invalid row ID 'b'"),
        (document(rid("a")), "'Todo.body' is a CRDT field"),
        (fill(Value::Null), "'Todo.body' is a CRDT field"),
        (batch(vec![fill(Value::String("t".into())), fill(Value::Null)]), "'Todo.body' is a CRDT field"),
    ] {
        let before = snapshot(&e);
        for err in [e.apply_local("p", op.clone()).unwrap_err(), e.apply_local_to_overlay("draft", "p", op).unwrap_err()] {
            assert!(err.to_string().contains(reason), "{err}");
        }
        assert_eq!(snapshot(&e), before);
    }
    e.apply_local("p", fill(Value::String("t".into()))).unwrap();
    let logged = CommittedEvent::new(1, None, document("a".into()));
    e.apply_server_batch(&ServerBatch { events: vec![logged], rejected: vec![], head_seq: 1, ..Default::default() }).unwrap();
    assert_eq!(e.head_seq(), 1);
}

/// A draft forked from the optimistic view, promoted: the default view's
/// pending writes it carried stay pending once (not applied twice), and a
/// write the server confirmed after the fork leaves the draft (the
/// confirmed state holds it; keeping the copy would apply it twice).
#[test]
fn promoting_a_fork_of_the_optimistic_view_applies_each_write_once() {
    let mut e = new_engine();
    let put = |id: &str, votes: i64| MutationOp::Put {
        model: "Todo".into(),
        id: rid(id),
        fields: BTreeMap::from([("title".into(), Value::String(id.into())), ("votes".into(), Value::I64(votes))]),
        sync_groups: vec!["g:1".into()],
    };
    let vote = |id: &str| MutationOp::Command {
        name: "inc".into(),
        model: "Todo".into(),
        id: rid(id),
        payload: Value::Null,
        sync_groups: None,
    };
    let votes = |e: &Engine| match e.view().get("Todo", &rid("a")).unwrap().unwrap().scalar_field("votes") {
        Some(Value::I64(v)) => *v,
        other => panic!("votes {other:?}"),
    };
    e.apply_server_batch(&ServerBatch { events: vec![CommittedEvent::new(1, None, put("a", 0))], rejected: vec![], head_seq: 1, ..Default::default() })
        .unwrap();
    e.apply_local("v1", vote("a")).unwrap();
    e.apply_local("v2", vote("a")).unwrap();
    assert_eq!(votes(&e), 2);
    e.create_overlay("draft", true).unwrap();
    // The server commits v1 after the fork.
    e.apply_server_batch(&ServerBatch { events: vec![CommittedEvent::new(2, Some("v1".into()), vote("a"))], rejected: vec![], head_seq: 2, ..Default::default() })
        .unwrap();
    assert_eq!(e.overlay_pending_mutations("draft").unwrap().iter().map(|p| p.client_event_id.as_str()).collect::<Vec<_>>(), ["v2"]);
    e.apply_local_to_overlay("draft", "d1", vote("a")).unwrap();
    let (promoted, _) = e.promote_overlay("draft").unwrap();
    assert_eq!(promoted.iter().map(|p| p.client_event_id.as_str()).collect::<Vec<_>>(), ["d1"]);
    assert_eq!(e.pending_mutations().iter().map(|p| p.client_event_id.as_str()).collect::<Vec<_>>(), ["v2", "d1"]);
    assert_eq!(votes(&e), 3, "v1 confirmed, v2 and d1 pending: one vote each");
}
