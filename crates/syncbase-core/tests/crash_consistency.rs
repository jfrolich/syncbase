//! Crash-consistency: deterministic fault injection at every single write.
//!
//! `FaultyObjectStore` and `FaultyWalStore` share a write counter; the write
//! with index `k` fails and the process is considered crashed, so every later
//! write fails too. Whatever was written before survives (the stores share
//! their persistent state with the reopened engine).
//!
//! A scripted workload covers `commit_authoritative`, `apply_server_batch`,
//! `hydrate_rows`, `checkpoint_memtable`, `flush_l0`, `import_segment`,
//! `compact_all`, `compact_all_with_migrations`, `evict_rows`, and
//! `purge_unauthorized_rows`.
//! For every crash point `k`, the reopened engine must hold exactly the state
//! before or after the interrupted step (no acknowledged step lost, no torn
//! state, `head_seq` never ahead of what is on disk), every manifest segment
//! must exist and decode, the search index must satisfy the RFC 0003
//! invariants (`common/index_invariants.rs`: every write of a flush, a
//! hydration, an import, an eviction, an L0 index merge and a compaction is
//! failed in turn, including the segment upload, the index uploads and the
//! manifest save), and the engine must accept further writes.

#[path = "common/index_invariants.rs"]
mod inv;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use syncbase_core::codec::BinWriter;
use syncbase_core::mutation::apply_primitive_op;
use syncbase_core::{
    CommittedEvent, Error, FieldSchema, FieldType, LoadStrategy, Manifest, MemoryObjectStore,
    MemoryWalStore, MigrationIR, MigrationStepIR, ModelSchema, MutationOp, ObjectStore, PendingMutation, Result,
    RowKey, RowState, SchemaDescriptor, SegmentBuilder, SegmentReader, ServerBatch,
    SyncbaseEngine, Value, WalStore,
};

// ---------------------------------------------------------------------------
// Fault-injecting stores
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct Faults {
    writes: AtomicUsize,
    fail_at: Option<usize>,
    crashed: AtomicBool,
}

impl Faults {
    fn new(fail_at: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            fail_at,
            ..Self::default()
        })
    }

    fn write(&self) -> Result<()> {
        let n = self.writes.fetch_add(1, Ordering::SeqCst);
        if self.crashed.load(Ordering::SeqCst) || self.fail_at == Some(n) {
            self.crashed.store(true, Ordering::SeqCst);
            return Err(Error::Storage(format!("injected crash at write {n}")));
        }
        Ok(())
    }
}

#[derive(Clone)]
struct FaultyObjectStore {
    inner: Arc<MemoryObjectStore>,
    faults: Arc<Faults>,
}

impl ObjectStore for FaultyObjectStore {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.faults.write()?;
        self.inner.put(key, data)
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len)
    }
    fn len(&self, key: &str) -> Result<u64> {
        self.inner.len(key)
    }
    fn delete(&self, key: &str) -> Result<()> {
        self.faults.write()?;
        self.inner.delete(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list_prefix(prefix)
    }
}

struct FaultyWalStore {
    inner: Arc<MemoryWalStore>,
    pending: Pending,
    faults: Arc<Faults>,
}

impl WalStore for FaultyWalStore {
    fn append(&self, events: &[CommittedEvent]) -> Result<()> {
        self.faults.write()?;
        self.inner.append(events)
    }
    fn read_from(&self, after_seq: u64) -> Result<Vec<CommittedEvent>> {
        self.inner.read_from(after_seq)
    }
    fn trim_up_to(&self, seq: u64) -> Result<()> {
        self.faults.write()?;
        self.inner.trim_up_to(seq)
    }
    fn load_manifest(&self) -> Result<Manifest> {
        self.inner.load_manifest()
    }
    fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        self.faults.write()?;
        self.inner.save_manifest(manifest)
    }
    fn load_pending(&self) -> Result<Vec<PendingMutation>> {
        Ok(self.pending.lock().unwrap().values().cloned().collect())
    }
    fn save_pending(&self, write: &PendingMutation) -> Result<()> {
        self.faults.write()?;
        self.pending.lock().unwrap().insert(write.local_seq, write.clone());
        Ok(())
    }
    fn remove_pending(&self, local_seq: u64) -> Result<()> {
        self.faults.write()?;
        self.pending.lock().unwrap().remove(&local_seq);
        Ok(())
    }
}

type Engine = SyncbaseEngine<FaultyObjectStore, FaultyWalStore>;
type Pending = Arc<Mutex<BTreeMap<u64, PendingMutation>>>;

#[derive(Clone, Default)]
struct Disk {
    objects: Arc<MemoryObjectStore>,
    wal: Arc<MemoryWalStore>,
    pending: Pending,
}

impl Disk {
    fn open(&self, fail_at: Option<usize>) -> (Engine, Arc<Faults>) {
        let faults = Faults::new(fail_at);
        let engine = SyncbaseEngine::open(
            schema(),
            FaultyObjectStore {
                inner: self.objects.clone(),
                faults: faults.clone(),
            },
            FaultyWalStore {
                inner: self.wal.clone(),
                pending: self.pending.clone(),
                faults: faults.clone(),
            },
        )
        .expect("open never writes and must succeed on any surviving state");
        (engine, faults)
    }
}

// ---------------------------------------------------------------------------
// Workload
// ---------------------------------------------------------------------------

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
            f("teamId", FieldType::String, true),
            f("body", FieldType::Crdt, false),
        ],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

fn put(id: &str, title: &str, group: &str) -> MutationOp {
    MutationOp::Put {
        model: "Todo".into(),
        id: id.into(),
        fields: [
            ("title".to_string(), Value::String(title.into())),
            ("teamId".to_string(), Value::String(group.into())),
        ]
        .into(),
        sync_groups: vec![group.into()],
    }
}

fn patch(id: &str, title: &str) -> MutationOp {
    MutationOp::Patch {
        model: "Todo".into(),
        id: id.into(),
        fields: [("title".to_string(), Value::String(title.into()))].into(),
        sync_groups: None,
    }
}

fn seed(id: &str, seq: u64, group: &str) -> (RowKey, RowState) {
    let mut row = RowState::default();
    apply_primitive_op(&mut row, seq, &put(id, "seeded", group)).unwrap();
    (RowKey::new("Todo", id), row)
}

#[derive(Debug, Clone, Copy)]
enum Step {
    Commit1,
    Commit2,
    ServerBatch,
    Flush,
    Hydrate,
    CommitDelete,
    Import,
    Compact,
    CommitHr,
    Migrate,
    CommitPatch,
    Evict,
    Purge,
    CommitLast,
    /// A put that changes indexed fields of `t<n % 3>` (a new document id).
    CommitText(u8),
    Checkpoint,
}

const SCRIPT: &[Step] = &[
    Step::Commit1,
    Step::Commit2,
    Step::ServerBatch,
    Step::Flush,
    Step::Hydrate,
    Step::CommitDelete,
    Step::Checkpoint,
    Step::Import,
    Step::Flush,
    Step::Compact,
    Step::CommitHr,
    Step::Migrate,
    Step::CommitPatch,
    Step::Flush,
    // Hydrated again: the eviction removes h1 from the memtable and a segment.
    Step::Hydrate,
    Step::Evict,
    Step::CommitHr,
    Step::Purge,
    Step::CommitLast,
    Step::Flush,
    // Eight more L0 index files: the eighth triggers the fan-in merge.
    Step::CommitText(0),
    Step::Flush,
    Step::CommitText(1),
    Step::Flush,
    Step::CommitText(2),
    Step::Flush,
    Step::CommitText(3),
    Step::Flush,
    Step::CommitText(4),
    Step::Flush,
    Step::CommitText(5),
    Step::Flush,
    Step::CommitText(6),
    Step::Flush,
    Step::CommitText(7),
    Step::Flush,
    Step::Compact,
];

fn run(e: &mut Engine, step: Step) -> Result<()> {
    match step {
        Step::Commit1 => e.commit_authoritative(Some("c1".into()), put("t1", "one", "g:eng")).map(drop),
        Step::Commit2 => e.commit_authoritative(None, put("t2", "two", "g:eng")).map(drop),
        Step::ServerBatch => {
            let head = e.head_seq();
            let batch = ServerBatch {
                events: vec![
                    CommittedEvent::new(head + 1, Some("s1".into()), patch("t1", "server")),
                    CommittedEvent::new(
                        head + 2,
                        None,
                        MutationOp::CrdtUpdate {
                            model: "Todo".into(),
                            id: "t2".into(),
                            field: "body".into(),
                            update: vec![7],
                            sync_groups: None,
                        },
                    ),
                ],
                rejected: vec![],
                head_seq: head + 2,
                ..Default::default()
            };
            e.apply_server_batch(&batch).map(drop)
        }
        Step::Flush => e.flush_l0().map(drop),
        Step::Hydrate => {
            let head = e.head_seq();
            e.hydrate_rows(&[seed("h1", head, "g:eng"), seed("h2", head, "g:hr")], Some(head + 1))
                .map(drop)
        }
        Step::CommitDelete => e
            .commit_authoritative(
                None,
                MutationOp::Delete {
                    model: "Todo".into(),
                    id: "t2".into(),
                    sync_groups: None,
                },
            )
            .map(drop),
        Step::Import => {
            let rows: BTreeMap<RowKey, RowState> = [seed("i1", e.head_seq(), "g:eng")].into();
            let (bytes, _) = SegmentBuilder::default().build("imp-1", 0, &rows, &schema());
            e.import_segment(bytes, "imp-1", 0).map(drop)
        }
        Step::Compact => e.compact_all(0, None).map(drop),
        Step::CommitHr => e.commit_authoritative(None, put("t3", "secret", "g:hr")).map(drop),
        Step::Migrate => {
            let migrations = vec![MigrationIR {
                from_version: 1,
                to_version: 2,
                steps: vec![MigrationStepIR::Reindex {
                    model: "Todo".into(),
                }],
            }];
            e.compact_all_with_migrations(schema(), 2, &migrations, 0, None).map(drop)
        }
        Step::CommitPatch => e.commit_authoritative(None, patch("t1", "patched")).map(drop),
        Step::Evict => e.evict_rows(&[RowKey::new("Todo", "h1")]).map(drop),
        Step::Purge => {
            let allowed: BTreeSet<String> = ["g:eng".to_string()].into();
            e.purge_unauthorized_rows(&allowed).map(drop)
        }
        Step::Checkpoint => e.checkpoint_memtable(),
        Step::CommitLast => e.commit_authoritative(None, put("t4", "last", "g:eng")).map(drop),
        Step::CommitText(n) => e
            .commit_authoritative(None, put(&format!("t{}", n % 3), &format!("text {n} text"), "g:eng"))
            .map(drop),
    }
}

/// Logical confirmed state: every row (tombstones included) byte-encoded, plus
/// the head sequence.
#[derive(Debug, Clone, PartialEq)]
struct State {
    rows: Vec<(RowKey, Vec<u8>)>,
    head: u64,
}

fn state(e: &Engine) -> State {
    let rows = e
        .export_confirmed_rows(true)
        .unwrap()
        .into_iter()
        .map(|(k, r)| {
            let mut w = BinWriter::new();
            r.encode(&mut w);
            (k, w.into_bytes())
        })
        .collect();
    State {
        rows,
        head: e.head_seq(),
    }
}

fn assert_index_invariants(e: &Engine, ctx: &str) {
    if let Err(err) = inv::check(e.objects(), e.manifest(), &schema(), e.index_deleted()) {
        panic!("{ctx}: index invariant violated: {err}");
    }
}

fn assert_segments_decode(e: &Engine, ctx: &str) {
    for seg in &e.manifest().segments {
        let footer = SegmentReader::read_footer(e.objects(), &seg.id)
            .unwrap_or_else(|err| panic!("{ctx}: segment {} unreadable: {err}", seg.id));
        for row in SegmentReader::iter_rows(e.objects(), seg.id.clone(), footer) {
            row.unwrap_or_else(|err| panic!("{ctx}: segment {} corrupt: {err}", seg.id));
        }
    }
}

#[test]
#[ignore = "exhaustive crash matrix: run explicitly with cargo test --workspace --release -- --ignored"]
fn every_crash_point_recovers_to_a_step_boundary() {
    // Reference run without faults: the state after every step.
    let disk = Disk::default();
    let (mut reference, faults) = disk.open(None);
    let mut states = vec![state(&reference)];
    let mut fan_in_merged = false;
    for &step in SCRIPT {
        run(&mut reference, step).unwrap_or_else(|e| panic!("reference {step:?} failed: {e}"));
        states.push(state(&reference));
        let runs = &reference.manifest().index.runs;
        assert!(runs.iter().filter(|r| r.tier == 0).count() < 8, "{runs:?}");
        // The migration leaves one tier-1 run; a second one comes from the tier-0 merge.
        fan_in_merged |= runs.iter().filter(|r| r.tier == 1).count() >= 2;
    }
    assert!(fan_in_merged, "the script never merged eight tier-0 index runs");
    let total_writes = faults.writes.load(Ordering::SeqCst);
    assert_index_invariants(&reference, "reference");
    // The reference run exercised the L0 fan-in merge before the final compaction.
    let tiers: Vec<u8> = reference.manifest().index.runs.iter().map(|r| r.tier).collect();
    assert_eq!(tiers.len(), 1, "final compaction merges the index whole: {tiers:?}");
    assert!(total_writes > 40, "workload should exercise many writes, got {total_writes}");
    // Sanity: the workload really evicted and purged rows.
    let last = states.last().unwrap();
    assert!(!last.rows.iter().any(|(k, _)| k.id == "h1" || k.id == "h2" || k.id == "t3"));

    for k in 0..total_writes {
        let disk = Disk::default();
        let (mut engine, _) = disk.open(Some(k));
        let mut failed_at = None;
        for (i, &step) in SCRIPT.iter().enumerate() {
            if run(&mut engine, step).is_err() {
                failed_at = Some(i);
                break;
            }
        }
        drop(engine);

        let (mut reopened, _) = disk.open(None);
        let ctx = format!("crash at write {k} (step {failed_at:?})");
        let got = state(&reopened);
        let allowed: Vec<&State> = match failed_at {
            // The step at index i was interrupted: before (= after step i-1) or after.
            Some(i) => vec![&states[i], &states[i + 1]],
            // Only best-effort writes (old segment deletes) failed.
            None => vec![states.last().unwrap()],
        };
        assert!(
            allowed.contains(&&got),
            "{ctx}: recovered state is not a step boundary\n got: {got:?}\n allowed: {allowed:?}"
        );
        assert_segments_decode(&reopened, &ctx);
        assert_index_invariants(&reopened, &ctx);
        let wal_head = reopened.wal().read_from(0).unwrap().iter().map(|e| e.seq).max().unwrap_or(0);
        assert!(reopened.head_seq() >= wal_head, "{ctx}: WAL events beyond head_seq");

        // The recovered engine keeps working: write, flush, compact, reopen.
        let ev = reopened
            .commit_authoritative(None, put("after", "crash", "g:eng"))
            .unwrap_or_else(|e| panic!("{ctx}: write after recovery failed: {e}"));
        assert_eq!(ev.seq, got.head + 1, "{ctx}");
        reopened.flush_l0().unwrap();
        assert_index_invariants(&reopened, &ctx);
        reopened.compact_all(0, None).unwrap();
        assert_segments_decode(&reopened, &ctx);
        assert_index_invariants(&reopened, &ctx);
        let expected = state(&reopened);
        drop(reopened);
        let (again, _) = disk.open(None);
        assert_eq!(state(&again), expected, "{ctx}: second reopen lost data");
        assert_index_invariants(&again, &ctx);
        assert!(again.get("Todo", "after").unwrap().is_some(), "{ctx}");
    }
}

/// Acknowledged events are never lost, even when the crash happens in the very
/// next write after the acknowledgement.
#[test]
fn acknowledged_commits_survive_any_following_crash() {
    for k in 0..12 {
        let disk = Disk::default();
        let (mut e, _) = disk.open(Some(k));
        let mut acked = Vec::new();
        for i in 0..6 {
            match e.commit_authoritative(None, put(&format!("r{i}"), "x", "g:eng")) {
                Ok(ev) => acked.push(ev.seq),
                Err(_) => break,
            }
            if i == 2 && e.flush_l0().is_err() {
                break;
            }
        }
        drop(e);
        let (e, _) = disk.open(None);
        for (i, seq) in acked.iter().enumerate() {
            assert!(e.get("Todo", &format!("r{i}")).unwrap().is_some(), "crash {k}: lost ack'd seq {seq}");
        }
        assert!(e.head_seq() >= acked.last().copied().unwrap_or(0));
    }
}

/// A bootstrap interrupted at any write leaves the old replica or the new one, each with what it
/// covers: never a mix, or rows without the groups and lists that say what they are.
#[test]
fn a_replaced_replica_is_the_old_one_or_the_new_one_after_a_crash() {
    let load = |e: &mut Engine, rows, head, groups: &[&str], list: &str| {
        let wal = FaultyWalStore { inner: Default::default(), pending: Default::default(), faults: Default::default() };
        let mut copy = e.begin_load(wal);
        let slice = ("Todo".to_string(), "teamId".to_string(), list.to_string());
        let filled = copy.complete(groups.iter().map(|g| g.to_string()).collect(), head, BTreeMap::new());
        if let Err(err) = filled.and_then(|()| copy.hydrate_partial_rows(rows)).and_then(|_| copy.cover_slice(slice)) {
            copy.discard_load();
            return Err(err);
        }
        e.finish_load(copy)
    };
    let prepare = |disk: &Disk| {
        let (mut e, _) = disk.open(None);
        e.set_replica(true).unwrap();
        load(&mut e, vec![seed("h1", 3, "g:hr"), seed("t1", 4, "g:eng")], 5, &["g:hr", "g:eng"], "g:hr").unwrap();
        e.flush_l0().unwrap();
        e.apply_server_batch(&ServerBatch { events: vec![CommittedEvent::new(10, None, put("t2", "wal", "g:eng"))], head_seq: 10, ..Default::default() }).unwrap();
    };
    // `s1` is of the list, read after the bootstrap: the head must stay 9, or event 10 is skipped.
    // The WAL is ahead of the snapshot: event 10 must not come back over it.
    let replace = |e: &mut Engine| {
        load(e, vec![seed("t1", 8, "g:eng"), seed("s1", 12, "g:ops")], 9, &["g:eng", "g:ops"], "g:ops")
    };
    let seen = |e: &Engine| (state(e), e.manifest().coverage.clone());
    let probe = Disk::default();
    prepare(&probe);
    let (mut e, faults) = probe.open(None);
    let before = seen(&e);
    replace(&mut e).unwrap();
    let after = seen(&e);
    assert_eq!(after.0.head, 9);
    assert_eq!(after.0.rows.iter().map(|(k, _)| k.id.as_str()).collect::<Vec<_>>(), ["s1", "t1"]);
    for k in 0..=faults.writes.load(Ordering::SeqCst) {
        let disk = Disk::default();
        prepare(&disk);
        let (mut e, _) = disk.open(Some(k));
        let done = replace(&mut e).is_ok();
        drop(e);
        let (e, _) = disk.open(None);
        let got = seen(&e);
        assert!(got == after || (!done && got == before), "crash at write {k} (done: {done}): {got:?}");
        assert_segments_decode(&e, "replace");
        assert_index_invariants(&e, "replace");
    }
}

/// An edit is saved with the call that makes it, and forgotten before the rows that contain it are
/// saved: killed at any write, a client sends each edit until the server's answer is in, and one the
/// replica already has never again. A clear that did not finish drops some of them, and no row comes
/// back without its replica being incomplete.
#[test]
fn an_unsent_edit_survives_a_crash_until_the_server_answers_it() {
    const T1: &str = "00000000-0000-4000-8000-000000000001";
    const N1: &str = "00000000-0000-4000-8000-000000000002";
    let ids = |e: &Engine| e.pending_mutations().iter().map(|p| (p.local_seq, p.client_event_id.clone())).collect::<Vec<_>>();
    let edits = [(1, "a".to_string()), (2, "b".to_string()), (3, "c".to_string())];
    let prepare = |disk: &Disk| {
        let (mut e, _) = disk.open(None);
        e.set_replica(true).unwrap();
        e.apply_server_batch(&ServerBatch { events: vec![CommittedEvent::new(1, None, put(T1, "one", "g:eng"))], head_seq: 1, ..Default::default() }).unwrap();
        e.complete(["g:eng".to_string()].into(), 1, BTreeMap::new()).unwrap();
        e.apply_local("a", patch(T1, "a")).unwrap();
        e.apply_local("b", patch(T1, "b")).unwrap();
        e.create_overlay("draft", false).unwrap();
        e.apply_local_to_overlay("draft", "c", put(N1, "c", "g:eng")).unwrap();
        e.promote_overlay("draft").unwrap();
    };
    let answer = |e: &mut Engine| {
        let events = vec![CommittedEvent::new(2, Some("a".into()), patch(T1, "a"))];
        let rejected = vec![syncbase_core::RejectedEvent { client_event_id: "c".into(), reason: "no".into() }];
        e.apply_server_batch(&ServerBatch { events, rejected, head_seq: 2, ..Default::default() }).map(drop)
    };
    type Step<'a> = &'a dyn Fn(&mut Engine) -> Result<()>;
    let steps: [Step; 3] =
        [&answer, &|e| e.clear().map(drop), &|e| e.apply_local("d", patch(T1, "d")).map(drop)];
    for (i, step) in steps.into_iter().enumerate() {
        for k in 0..40 {
            let disk = Disk::default();
            prepare(&disk);
            let (mut e, faults) = disk.open(Some(k));
            assert_eq!(ids(&e), edits);
            let done = step(&mut e).is_ok();
            let writes = faults.writes.load(Ordering::SeqCst);
            if i == 2 && !done {
                assert_eq!(ids(&e), edits, "an edit that was not saved is not made");
            }
            drop(e);
            let (e, _) = disk.open(None);
            let (left, title) = (ids(&e), e.get("Todo", T1).unwrap().map(|r| r.scalar_field("title").cloned()));
            let ctx = format!("step {i}, crash at write {k} (done: {done}): {left:?}");
            match (i, done) {
                (0, true) => assert_eq!(left, edits[1..2], "{ctx}"),
                (0, false) => assert!(left.contains(&edits[1]) && (e.head_seq() < 2 || left == edits[1..2]), "{ctx}"),
                (1, true) => assert!(left.is_empty() && title.is_none() && !e.is_complete(), "{ctx}"),
                (1, false) => assert!(left.iter().all(|w| edits.contains(w)) && (title.is_some() || !e.is_complete()), "{ctx}"),
                (_, true) => assert_eq!(left.last(), Some(&(4, "d".to_string())), "{ctx}"),
                _ => assert_eq!(left, edits, "{ctx}"),
            }
            if i != 1 {
                let shown = left.iter().rev().find(|(_, id)| id != "c").unwrap();
                assert_eq!(title, Some(Some(Value::String(shown.1.clone()))), "{ctx}");
            }
            if done && k > writes {
                break;
            }
        }
    }
}

/// The storage refuses one write of a clear, and the app goes on without a retry: an edit that the
/// clear dropped is not shown over the rows of a later migration.
#[test]
fn an_edit_that_a_failed_clear_dropped_does_not_stay_on_the_screen() {
    const T1: &str = "00000000-0000-4000-8000-000000000001";
    let mut dropped = 0;
    for k in 0.. {
        let disk = Disk::default();
        let (mut e, _) = disk.open(None);
        for title in ["one", "two"] {
            e.commit_authoritative(None, put(T1, title, "g:eng")).unwrap();
            e.flush_l0().unwrap();
        }
        e.apply_local("a", patch(T1, "mine")).unwrap();
        drop(e);
        let (mut e, faults) = disk.open(Some(k));
        if e.clear().is_ok() {
            break;
        }
        faults.crashed.store(false, Ordering::SeqCst);
        e.compact_all_with_migrations(schema(), 1, &[], 0, None).unwrap();
        if let Some(row) = e.get("Todo", T1).unwrap().filter(|_| e.pending_mutations().is_empty()) {
            assert_eq!(row.scalar_field("title"), Some(&Value::String("two".into())), "write {k} failed");
            dropped += 1;
        }
    }
    assert!(dropped > 0);
}

/// A server that started over has a lower head: the replica takes it, and the events after it. A
/// crash leaves the old replica or the new one, and what the old one remembers (its log, evictions,
/// tokens) keeps no new row out. Unsent edits stay.
#[test]
fn a_replica_follows_a_server_that_started_over() {
    const NEW: &str = "00000000-0000-4000-8000-000000000001";
    const NEXT: &str = "00000000-0000-4000-8000-000000000002";
    const OLD: &str = "00000000-0000-4000-8000-000000000003";
    const LATE: &str = "00000000-0000-4000-8000-000000000004";
    const MINE: &str = "00000000-0000-4000-8000-000000000005";
    let load = |e: &mut Engine, rows, head| {
        let wal = FaultyWalStore { inner: Default::default(), pending: Default::default(), faults: Default::default() };
        let mut copy = e.begin_load(wal);
        if let Err(err) = copy.complete(["g:eng".to_string()].into(), head, BTreeMap::new()).and_then(|()| copy.hydrate_partial_rows(rows)) {
            copy.discard_load();
            return Err(err);
        }
        e.finish_load(copy)
    };
    let prepare = |disk: &Disk| {
        let (mut e, _) = disk.open(None);
        e.set_replica(true).unwrap();
        load(&mut e, vec![seed(OLD, 4, "g:eng"), seed(NEW, 4, "g:eng")], 5).unwrap();
        e.flush_l0().unwrap();
        e.apply_server_batch(&ServerBatch { events: vec![CommittedEvent::new(6, None, put(LATE, "wal", "g:eng"))], head_seq: 6, ..Default::default() }).unwrap();
        e.apply_local("mine", put(MINE, "mine", "g:eng")).unwrap();
    };
    let replace = |e: &mut Engine| load(e, vec![seed(NEW, 1, "g:eng")], 1);
    let ids = |e: &Engine| state(e).rows.into_iter().map(|(k, _)| k.id).collect::<Vec<_>>();
    let probe = Disk::default();
    prepare(&probe);
    let (mut e, faults) = probe.open(None);
    replace(&mut e).unwrap();
    for k in 0..=faults.writes.load(Ordering::SeqCst) {
        let disk = Disk::default();
        prepare(&disk);
        let (mut e, _) = disk.open(Some(k));
        let done = replace(&mut e).is_ok();
        drop(e);
        let (mut e, _) = disk.open(None);
        assert!(e.is_complete());
        match e.head_seq() {
            1 => assert_eq!(ids(&e), [NEW], "crash at write {k}"),
            head => assert!(!done && head == 6 && ids(&e) == [NEW, OLD, LATE], "crash at write {k}: head {head}"),
        }
        // The old server took the new row away, late in its life.
        let gone = syncbase_core::protocol::Eviction { key: RowKey::new("Todo", NEW), partition_id: None, seq: 90 };
        e.apply_server_batch(&ServerBatch { evicted_keys: vec![gone], head_seq: 100, ..Default::default() }).unwrap();
        let token = e.read_token();
        replace(&mut e).unwrap();
        assert!(e.check_read(token).is_err(), "rows of the old server are on their way");
        e.hydrate_partial_rows(vec![seed(NEW, 1, "g:eng")]).unwrap();
        e.apply_server_batch(&ServerBatch { events: vec![CommittedEvent::new(2, None, put(NEXT, "wal", "g:eng"))], head_seq: 2, ..Default::default() }).unwrap();
        for again in [false, true] {
            if again {
                drop(e);
                e = disk.open(None).0;
            }
            assert_eq!((e.head_seq(), ids(&e)), (2, vec![NEW.to_string(), NEXT.to_string()]), "crash at write {k}");
            assert_eq!(e.pending_mutations().iter().map(|p| p.client_event_id.as_str()).collect::<Vec<_>>(), ["mine"]);
            assert!(e.get("Todo", MINE).unwrap().is_some());
        }
    }
}

/// `reset_confirmed_state` interrupted at any write leaves either the full
/// previous rows or no rows at all, never a torn mix (e.g. segments without
/// the WAL tail, or the WAL tail resurrected on top of an empty manifest).
#[test]
fn reset_confirmed_state_is_crash_atomic() {
    let prepare = |disk: &Disk| -> State {
        let (mut e, _) = disk.open(None);
        e.set_schema_version(2).unwrap();
        e.commit_authoritative(None, put("s1", "seg", "g:eng")).unwrap();
        e.flush_l0().unwrap();
        e.commit_authoritative(None, put("w1", "wal", "g:eng")).unwrap();
        state(&e)
    };
    let probe = Disk::default();
    let before = prepare(&probe);
    let (mut e, faults) = probe.open(None);
    e.reset_confirmed_state().unwrap();
    let writes = faults.writes.load(Ordering::SeqCst);
    assert_eq!(state(&e).rows, vec![]);
    assert_eq!(e.head_seq(), 0);

    for k in 0..writes {
        let disk = Disk::default();
        prepare(&disk);
        let (mut e, _) = disk.open(Some(k));
        let res = e.reset_confirmed_state();
        drop(e);
        let (mut reopened, _) = disk.open(None);
        let got = state(&reopened);
        let ctx = format!("reset crash at write {k} (result ok: {})", res.is_ok());
        assert!(got == before || got.rows.is_empty(), "{ctx}: torn reset {got:?}");
        if res.is_ok() {
            assert_eq!(got.head, 0, "{ctx}");
            assert!(got.rows.is_empty(), "{ctx}");
        }
        assert_segments_decode(&reopened, &ctx);
        assert_index_invariants(&reopened, &ctx);
        assert_eq!(reopened.schema_version(), 2, "{ctx}: reset lost the schema version");
        // Writes accepted right after recovery (before any retry) are durable.
        let probe = reopened.commit_authoritative(None, put("p1", "probe", "g:eng")).unwrap();
        assert_eq!(probe.seq, got.head + 1, "{ctx}");
        drop(reopened);
        let (mut reopened, _) = disk.open(None);
        assert!(reopened.get("Todo", "p1").unwrap().is_some(), "{ctx}: post-recovery write lost");
        assert_eq!(reopened.head_seq(), probe.seq, "{ctx}");
        // A retried reset always completes and the engine keeps working.
        reopened.reset_confirmed_state().unwrap();
        assert_eq!(reopened.head_seq(), 0);
        let ev = reopened.commit_authoritative(None, put("n1", "new", "g:eng")).unwrap();
        assert_eq!(ev.seq, 1);
        drop(reopened);
        let (again, _) = disk.open(None);
        let rows = state(&again).rows;
        assert_eq!(rows.len(), 1, "{ctx}: {rows:?}");
        assert_eq!(rows[0].0.id, "n1");
    }
}
