//! Writes whose outcome the engine does not know: a store call that landed
//! but reported a failure (a lost response), and one that failed after the
//! write before it landed. The engine must keep what the stored state names
//! and never use a sequence number or an object id twice.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use syncbase_core::{
    CommittedEvent, Error, JobRequest, Manifest, MemoryObjectStore, MemoryWalStore, MutationOp,
    ObjectStore, Result, RowKey, SchemaDescriptor, ServerBatch, SyncbaseEngine, Value, WalStore,
};

/// A WAL whose next append or manifest save fails, before or after the write.
#[derive(Default)]
struct Wal {
    inner: MemoryWalStore,
    save_lands_then_fails: AtomicBool,
    save_fails: AtomicBool,
    append_fails: AtomicBool,
    append_lands_then_fails: AtomicBool,
}

fn failure() -> Error {
    Error::Storage("injected failure".into())
}

#[derive(Clone, Default)]
struct SharedWal(Arc<Wal>);

impl WalStore for SharedWal {
    fn append(&self, events: &[CommittedEvent]) -> Result<()> {
        if self.0.append_fails.swap(false, Ordering::SeqCst) {
            return Err(failure());
        }
        self.0.inner.append(events)?;
        if self.0.append_lands_then_fails.swap(false, Ordering::SeqCst) {
            return Err(failure());
        }
        Ok(())
    }
    fn read_from(&self, after_seq: u64) -> Result<Vec<CommittedEvent>> {
        self.0.inner.read_from(after_seq)
    }
    fn trim_up_to(&self, seq: u64) -> Result<()> {
        self.0.inner.trim_up_to(seq)
    }
    fn load_manifest(&self) -> Result<Manifest> {
        self.0.inner.load_manifest()
    }
    fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        if self.0.save_fails.swap(false, Ordering::SeqCst) {
            return Err(failure());
        }
        self.0.inner.save_manifest(manifest)?;
        if self.0.save_lands_then_fails.swap(false, Ordering::SeqCst) {
            return Err(failure());
        }
        Ok(())
    }
}

type Engine = SyncbaseEngine<Arc<MemoryObjectStore>, SharedWal>;

#[derive(Clone, Default)]
struct Disk {
    objects: Arc<MemoryObjectStore>,
    wal: SharedWal,
}

impl Disk {
    fn open(&self) -> Engine {
        self.try_open().expect("open")
    }
    fn try_open(&self) -> Result<Engine> {
        SyncbaseEngine::open(schema(), self.objects.clone(), self.wal.clone())
    }
}

fn schema() -> SchemaDescriptor {
    serde_json::from_str(
        r#"{"models":{"Issue":{"name":"Issue","loadStrategy":"instant","fields":[
        {"name":"title","fieldType":"string","indexed":true,"lazy":false}],"indexes":[]}}}"#,
    )
    .expect("schema")
}

fn put(id: &str, title: &str) -> MutationOp {
    MutationOp::Put {
        model: "Issue".into(),
        id: id.into(),
        fields: [("title".to_string(), Value::String(title.into()))].into(),
        sync_groups: Vec::new(),
    }
}

fn title(e: &Engine, id: &str) -> Option<Value> {
    e.view()
        .get("Issue", id)
        .expect("read")
        .and_then(|r| r.scalar_field("title").cloned())
}

/// Every job deleted the objects of a save that reported a failure, though
/// the stored manifest named them: the store could not be opened again.
#[test]
fn a_job_whose_save_landed_but_reported_a_failure_keeps_its_objects() {
    let jobs: [JobRequest; 5] = [
        JobRequest::Flush,
        JobRequest::Checkpoint,
        JobRequest::Compact { tombstone_watermark: 0 },
        JobRequest::IndexMerge { force: true },
        JobRequest::Evict { keys: [RowKey::new("Issue", "a")].into(), allowed_groups: None },
    ];
    for job in jobs {
        let disk = Disk::default();
        let mut e = disk.open();
        e.set_defer_jobs(true);
        for (id, t) in [("a", "one"), ("b", "two")] {
            e.commit_authoritative(None, put(id, t)).unwrap();
            e.flush_l0().unwrap();
        }
        e.commit_authoritative(None, put("c", "three")).unwrap();
        if !matches!(job, JobRequest::Flush | JobRequest::Checkpoint) {
            e.flush_l0().unwrap();
        }
        disk.wal.0.save_lands_then_fails.store(true, Ordering::SeqCst);
        e.run_job(job.clone(), None).expect_err("the save reports a failure");
        drop(e);
        let e = disk.try_open().unwrap_or_else(|err| panic!("{job:?}: {err}"));
        assert_eq!(title(&e, "b"), Some(Value::String("two".into())), "{job:?}");
        assert_eq!(title(&e, "c"), Some(Value::String("three".into())), "{job:?}");
    }
}

/// The bytes of a segment that holds one row, as a host downloads it.
fn segment_with(id: &str, name: &str) -> Vec<u8> {
    let objects = Arc::new(MemoryObjectStore::new());
    let mut e = SyncbaseEngine::open(schema(), objects.clone(), MemoryWalStore::new()).unwrap();
    e.commit_authoritative(None, put(id, name)).unwrap();
    let seg = e.flush_l0().unwrap().expect("a segment");
    objects.get(&seg.id).unwrap()
}

/// A second import under a live id replaced the object of the first, and the
/// manifest then named it twice.
#[test]
fn an_import_under_the_id_of_a_live_segment_is_refused() {
    let disk = Disk::default();
    let mut e = disk.open();
    e.import_segment(segment_with("a", "one"), "imp", 0).unwrap();
    let err = e.import_segment(segment_with("b", "two"), "imp", 0).expect_err("the id is taken");
    assert!(matches!(err, Error::Validation(_)), "{err}");
    drop(e);
    let e = disk.open();
    assert_eq!((title(&e, "a"), title(&e, "b")), (Some(Value::String("one".into())), None));
}

/// A replaced segment waits for its deletion. An import under its id lost its
/// object to that deletion, and before it reads found the old blocks.
#[test]
fn an_import_can_take_the_id_of_a_segment_that_waits_for_deletion() {
    let disk = Disk::default();
    let mut e = disk.open();
    e.import_segment(segment_with("a", "one"), "imp", 0).unwrap();
    e.import_segment(segment_with("b", "two"), "imp-2", 0).unwrap();
    // Read every row, so the block of the old segment is cached.
    assert_eq!(title(&e, "a"), Some(Value::String("one".into())));
    e.set_defer_jobs(true);
    e.run_job(JobRequest::Compact { tombstone_watermark: 0 }, None).unwrap().expect("compacted");
    assert!(e.objects_pending_release().contains(&"imp".to_string()));
    e.import_segment(segment_with("c", "three"), "imp", 0).unwrap();
    assert_eq!(title(&e, "c"), Some(Value::String("three".into())));
    while !e.reclaim_step(usize::MAX) {}
    drop(e);
    let e = disk.open();
    for (id, t) in [("a", "one"), ("b", "two"), ("c", "three")] {
        assert_eq!(title(&e, id), Some(Value::String(t.into())), "{id}");
    }
}

/// The next commit took the sequence number of an event the log had kept, and
/// a reopen replayed both.
#[test]
fn a_write_that_failed_but_is_in_the_log_blocks_writes_until_the_store_is_opened_again() {
    for append_fails in [false, true] {
        let disk = Disk::default();
        let mut e = disk.open();
        e.commit_authoritative(None, put("a", "one")).unwrap();
        let fault = if append_fails { &disk.wal.0.append_lands_then_fails } else { &disk.wal.0.save_fails };
        fault.store(true, Ordering::SeqCst);
        e.commit_authoritative(None, put("b", "two")).expect_err("the store failed");
        assert_eq!((e.head_seq(), title(&e, "b")), (1, None));
        let err = e.commit_authoritative(None, put("c", "three")).expect_err("its number is taken");
        assert!(matches!(err, Error::Storage(_)), "{err}");
        let batch = ServerBatch {
            events: vec![CommittedEvent::new(2, None, put("c", "three"))],
            rejected: Vec::new(),
            head_seq: 2,
        };
        e.apply_server_batch(&batch).expect_err("its number is taken");
        // Local writes, reads and jobs go on.
        e.apply_local("l1", put("d", "four")).unwrap();
        e.flush_l0().unwrap();

        let mut e = disk.open();
        assert_eq!((e.head_seq(), title(&e, "b")), (2, Some(Value::String("two".into()))));
        assert_eq!(e.commit_authoritative(None, put("c", "three")).unwrap().seq, 3);
        let seqs: Vec<u64> = disk.wal.read_from(0).unwrap().iter().map(|ev| ev.seq).collect();
        assert_eq!(seqs, [2, 3]);
    }
}

/// Nothing of the write is in the log: it can simply be tried again.
#[test]
fn a_write_the_log_did_not_take_can_be_retried() {
    let disk = Disk::default();
    let mut e = disk.open();
    disk.wal.0.append_fails.store(true, Ordering::SeqCst);
    e.commit_authoritative(None, put("a", "one")).expect_err("the store failed");
    assert_eq!(e.commit_authoritative(None, put("a", "one")).unwrap().seq, 1);
}

/// A reset trims the log, so writes go on without a reopen.
#[test]
fn a_reset_accepts_writes_again() {
    let disk = Disk::default();
    let mut e = disk.open();
    disk.wal.0.save_fails.store(true, Ordering::SeqCst);
    e.commit_authoritative(None, put("a", "one")).expect_err("the store failed");
    e.reset_confirmed_state().unwrap();
    assert_eq!(e.commit_authoritative(None, put("b", "two")).unwrap().seq, 1);
    assert_eq!(title(&disk.open(), "a"), None);
}
