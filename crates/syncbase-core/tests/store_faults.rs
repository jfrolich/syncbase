//! Writes whose outcome the engine does not know: a store call that landed
//! but reported a failure (a lost response), and one that failed after the
//! write before it landed. The engine must keep what the stored state names
//! and never use a sequence number or an object id twice.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use syncbase_core::{
    CommittedEvent, Error, JobRequest, Manifest, MemoryObjectStore, MemoryWalStore, MutationOp,
    Result, RowKey, SchemaDescriptor, SyncbaseEngine, Value, WalStore,
};

/// A WAL whose next append or manifest save fails, before or after the write.
#[derive(Default)]
struct Wal {
    inner: MemoryWalStore,
    save_lands_then_fails: AtomicBool,
    save_fails: AtomicBool,
    append_lands_then_fails: AtomicBool,
}

fn failure() -> Error {
    Error::Storage("injected failure".into())
}

#[derive(Clone, Default)]
struct SharedWal(Arc<Wal>);

impl WalStore for SharedWal {
    fn append(&self, events: &[CommittedEvent]) -> Result<()> {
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
