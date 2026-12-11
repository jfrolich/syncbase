//! One workspace: a [`SyncbaseEngine`] over local files, shared by every
//! request thread.
//!
//! - **Reads** take the engine's read lock and run on the calling thread:
//!   any number run at once, on every core, through the engine's one
//!   `ReadCaches` (footers, decoded index and data blocks).
//! - **Writes** go to one writer thread over a channel. It takes every
//!   request waiting, checks them (idempotency, sync groups) under the read
//!   lock, applies them to the engine as one batch under a short write lock
//!   (the memtable is updated in place, the WAL record written), releases
//!   the lock, makes the WAL durable with one `fdatasync` for the whole group
//!   and only then answers every request of it.
//! - **Flushes and compactions** run on a job thread as the engine's
//!   resumable jobs, a few milliseconds of work per write lock, so neither
//!   readers nor the writer wait for a whole flush.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::path::Path;
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, RwLock};
use syncbase_core::{
    AggregateResult, CommittedEvent, FsObjectStore, JobRequest, JobStep, MutationOp, QueryResult,
    QuerySpec, RejectedEvent, Result, RowKey, SchemaDescriptor, ServerBatch, StepBudget,
    SyncFilter, SyncbaseEngine, WalStore,
};
use tokio::sync::oneshot;

use crate::wal::ServerWal;

pub type Engine = SyncbaseEngine<FsObjectStore, ServerWal>;

/// Client event ids remembered for idempotent retries.
const DEDUP_CAPACITY: usize = 1 << 20;

#[derive(Debug, Clone)]
pub struct Options {
    /// Budget of the decoded-block cache every reader shares.
    pub cache_bytes: usize,
    /// Flush the memtable to a segment once it holds this many rows.
    pub flush_rows: usize,
    /// Compact once this many level-0 segments wait.
    pub compact_l0: usize,
    /// Work of a job per write lock.
    pub job_step: Duration,
    /// Mutations one commit group takes at most.
    pub max_group_mutations: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            cache_bytes: 256 << 20,
            flush_rows: 8192,
            compact_l0: 4,
            job_step: Duration::from_millis(2),
            max_group_mutations: 20_000,
        }
    }
}

/// One mutation of a request (`PendingMutation`).
#[derive(Debug, Clone)]
pub struct Mutation {
    pub client_event_id: String,
    pub coalesced_client_event_ids: Vec<String>,
    /// The op, or why it could not be read.
    pub op: std::result::Result<MutationOp, String>,
}

/// A `/sync/mutate` request: the caller and its mutations.
#[derive(Debug, Clone)]
pub struct CommitRequest {
    pub user_id: String,
    pub sync_groups: Vec<String>,
    pub mutations: Vec<Mutation>,
}

/// What a commit returns (`ServerBatch` plus acknowledgements).
#[derive(Debug, Clone, Default)]
pub struct CommitOutcome {
    /// Committed events with the row's sync groups after each.
    pub events: Vec<(CommittedEvent, Vec<String>)>,
    pub rejected: Vec<RejectedEvent>,
    pub acked_client_event_ids: Vec<String>,
    pub head_seq: u64,
}

type Reply = oneshot::Sender<std::result::Result<CommitOutcome, String>>;

/// State of the job thread, under [`Workspace::jobs`].
#[derive(Default)]
struct JobState {
    /// Something may be due (the writer or a command says so).
    wake: bool,
    /// Flush the memtable even below `flush_rows` (`flush`).
    force_flush: bool,
    /// The job thread looked and found nothing to do.
    idle: bool,
    shutdown: bool,
    /// The last job error (reported by `settle`).
    error: Option<String>,
}

pub struct Workspace {
    engine: RwLock<Engine>,
    wal: ServerWal,
    schema: SchemaDescriptor,
    opts: Options,
    commits: Mutex<Option<mpsc::Sender<(CommitRequest, Reply)>>>,
    jobs: Mutex<JobState>,
    jobs_cv: Condvar,
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl Workspace {
    /// Open (or create) the workspace stored in `dir` and start its writer
    /// and job threads.
    pub fn open(dir: &Path, schema: SchemaDescriptor, opts: Options) -> Result<Arc<Self>> {
        std::fs::create_dir_all(dir)
            .map_err(|e| syncbase_core::Error::Storage(format!("{}: {e}", dir.display())))?;
        let wal = ServerWal::open(dir)?;
        let objects = FsObjectStore::open(dir.join("objects"))?;
        let mut engine = SyncbaseEngine::open(schema.clone(), objects, wal.clone())?;
        engine.set_defer_jobs(true);
        engine.set_block_cache_bytes(opts.cache_bytes);
        // Client retries of events still in the WAL stay idempotent across a restart.
        let mut dedup = Dedup::default();
        for ev in wal.read_from(0)? {
            for id in ev.confirmed_client_ids() {
                dedup.insert(id.clone());
            }
        }
        let (tx, rx) = mpsc::channel();
        let ws = Arc::new(Self {
            engine: RwLock::new(engine),
            wal,
            schema,
            opts,
            commits: Mutex::new(Some(tx)),
            jobs: Mutex::new(JobState {
                wake: true,
                ..JobState::default()
            }),
            jobs_cv: Condvar::new(),
            threads: Mutex::new(Vec::new()),
        });
        let writer = {
            let ws = ws.clone();
            std::thread::Builder::new()
                .name("sb-writer".into())
                .spawn(move || ws.writer_loop(rx, dedup))
                .expect("spawn writer")
        };
        let jobs = {
            let ws = ws.clone();
            std::thread::Builder::new()
                .name("sb-jobs".into())
                .spawn(move || ws.job_loop())
                .expect("spawn jobs")
        };
        ws.threads.lock().extend([writer, jobs]);
        Ok(ws)
    }

    pub fn schema(&self) -> &SchemaDescriptor {
        &self.schema
    }

    // -----------------------------------------------------------------------
    // Reads
    // -----------------------------------------------------------------------

    /// A declarative query over segments and the memtable, as `groups` may see it.
    pub fn query(&self, spec: &QuerySpec, groups: &SyncFilter) -> Result<(QueryResult, u64)> {
        let engine = self.engine.read();
        let result = engine.confirmed_view().query(spec, Some(groups))?;
        Ok((result, engine.head_seq()))
    }

    /// A grouped aggregate over segments and the memtable.
    pub fn aggregate(
        &self,
        spec: &QuerySpec,
        groups: &SyncFilter,
    ) -> Result<(AggregateResult, u64)> {
        let engine = self.engine.read();
        let result = engine.confirmed_view().aggregate(spec, Some(groups))?;
        Ok((result, engine.head_seq()))
    }

    pub fn head_seq(&self) -> u64 {
        self.engine.read().head_seq()
    }

    // -----------------------------------------------------------------------
    // Writes
    // -----------------------------------------------------------------------

    /// Commit `req` with the writes of every other request waiting now;
    /// resolves once its group is durable.
    pub async fn commit(&self, req: CommitRequest) -> std::result::Result<CommitOutcome, String> {
        let (tx, rx) = oneshot::channel();
        {
            let commits = self.commits.lock();
            let sender = commits.as_ref().ok_or("workspace is closed")?;
            sender.send((req, tx)).map_err(|_| "writer stopped")?;
        }
        rx.await.map_err(|_| "writer stopped".to_string())?
    }

    fn writer_loop(&self, rx: mpsc::Receiver<(CommitRequest, Reply)>, mut dedup: Dedup) {
        while let Ok(first) = rx.recv() {
            let mut n = first.0.mutations.len();
            let mut group = vec![first];
            while n < self.opts.max_group_mutations {
                match rx.try_recv() {
                    Ok(next) => {
                        n += next.0.mutations.len();
                        group.push(next);
                    }
                    Err(_) => break,
                }
            }
            let (requests, replies): (Vec<_>, Vec<_>) = group.into_iter().unzip();
            let outcome = self.commit_group(&requests, &mut dedup);
            match outcome {
                Ok(outcomes) => {
                    for (reply, out) in replies.into_iter().zip(outcomes) {
                        let _ = reply.send(Ok(out));
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    for reply in replies {
                        let _ = reply.send(Err(msg.clone()));
                    }
                }
            }
        }
    }

    /// Plan, apply and make durable one commit group; one outcome per request.
    fn commit_group(
        &self,
        requests: &[CommitRequest],
        dedup: &mut Dedup,
    ) -> Result<Vec<CommitOutcome>> {
        let mut outcomes: Vec<CommitOutcome> = vec![CommitOutcome::default(); requests.len()];
        // (request index, event, client ids, groups after) of every planned event.
        let mut planned: Vec<(usize, CommittedEvent, Vec<String>, Vec<String>)> = Vec::new();
        {
            let engine = self.engine.read();
            let view = engine.confirmed_view();
            let mut head = engine.head_seq();
            // Rows this group wrote already: (sync groups, deleted).
            let mut staged: HashMap<RowKey, (BTreeSet<String>, bool)> = HashMap::new();
            let mut group_ids: BTreeSet<String> = BTreeSet::new();
            for (ri, req) in requests.iter().enumerate() {
                let allowed: BTreeSet<&str> = req.sync_groups.iter().map(String::as_str).collect();
                let out = &mut outcomes[ri];
                for m in &req.mutations {
                    let mut ids = vec![m.client_event_id.clone()];
                    ids.extend(
                        m.coalesced_client_event_ids
                            .iter()
                            .filter(|c| **c != m.client_event_id)
                            .cloned(),
                    );
                    let reject = |out: &mut CommitOutcome, reason: String| {
                        out.rejected.extend(ids.iter().map(|c| RejectedEvent {
                            client_event_id: c.clone(),
                            reason: reason.clone(),
                        }));
                    };
                    let op = match &m.op {
                        Ok(op) => op,
                        Err(reason) => {
                            reject(out, format!("invalid mutation: {reason}"));
                            continue;
                        }
                    };
                    let keys = op_keys(op);
                    if keys.iter().any(|k| k.model.starts_with("__sb_")) {
                        reject(out, "forbidden: reserved system model".into());
                        continue;
                    }
                    if ids
                        .iter()
                        .all(|c| dedup.contains(c) || group_ids.contains(c))
                    {
                        out.acked_client_event_ids.extend(ids.iter().cloned());
                        continue;
                    }
                    if let Some(k) = keys
                        .iter()
                        .find(|k| self.schema.get_model(&k.model).is_none())
                    {
                        reject(out, format!("unknown model: {}", k.model));
                        continue;
                    }
                    if let MutationOp::Command { name, .. } = op {
                        reject(out, format!("unknown command '{name}'"));
                        continue;
                    }
                    let key = op.row_key();
                    let (prev_groups, prev_deleted, exists) = match staged.get(&key) {
                        Some((g, d)) => (g.clone(), *d, true),
                        None => match view.get_raw(&key)? {
                            Some(row) => (row.sync_groups.clone(), row.is_deleted(), true),
                            None => (BTreeSet::new(), false, false),
                        },
                    };
                    let live = exists && !prev_deleted;
                    if live
                        && !prev_groups.is_empty()
                        && !prev_groups.iter().any(|g| allowed.contains(g.as_str()))
                    {
                        reject(
                            out,
                            "forbidden: user lacks sync group access to target row".into(),
                        );
                        continue;
                    }
                    let target: &[String] = op.sync_groups().unwrap_or_default();
                    if !target.iter().all(|g| allowed.contains(g.as_str())) {
                        reject(
                            out,
                            "forbidden: user lacks sync group access to target sync groups".into(),
                        );
                        continue;
                    }
                    let prefixes = self
                        .schema
                        .get_model(&key.model)
                        .map_or(&[][..], |m| &m.allowed_sync_group_prefixes);
                    if !prefixes.is_empty()
                        && !target
                            .iter()
                            .all(|g| prefixes.iter().any(|p| g.starts_with(p.as_str())))
                    {
                        reject(
                            out,
                            format!(
                                "forbidden: target sync groups must match allowed prefixes ({})",
                                prefixes.join(", ")
                            ),
                        );
                        continue;
                    }
                    if exists
                        && prev_deleted
                        && matches!(op, MutationOp::Patch { .. } | MutationOp::CrdtUpdate { .. })
                    {
                        reject(out, "conflict: cannot patch or update a deleted row".into());
                        continue;
                    }
                    head += 1;
                    let mut ev =
                        CommittedEvent::new(head, Some(m.client_event_id.clone()), op.clone());
                    if ids.len() > 1 {
                        ev.coalesced_client_event_ids = Some(ids.clone());
                    }
                    let after = match op {
                        MutationOp::Delete { .. } => (prev_groups.clone(), true),
                        MutationOp::Put { .. } => (
                            if target.is_empty() {
                                prev_groups.clone()
                            } else {
                                target.iter().cloned().collect()
                            },
                            false,
                        ),
                        _ => (
                            if target.is_empty() {
                                prev_groups.clone()
                            } else {
                                target.iter().cloned().collect()
                            },
                            prev_deleted,
                        ),
                    };
                    let effective = if after.0.is_empty() {
                        prev_groups.iter().cloned().collect()
                    } else {
                        after.0.iter().cloned().collect()
                    };
                    staged.insert(key, after);
                    group_ids.extend(ids.iter().cloned());
                    planned.push((ri, ev, ids, effective));
                }
            }
        }

        if !planned.is_empty() {
            let mut engine = self.engine.write();
            let events: Vec<CommittedEvent> = planned.iter().map(|p| p.1.clone()).collect();
            let head_seq = events.last().map_or(0, |e| e.seq);
            if engine
                .apply_server_batch(&ServerBatch {
                    events,
                    rejected: Vec::new(),
                    head_seq,
                })
                .is_err()
            {
                // Nothing of the batch applied: apply its events one at a time, renumbered,
                // and reject the ones the engine refuses.
                let mut kept = Vec::with_capacity(planned.len());
                for (ri, mut ev, ids, groups) in planned.drain(..) {
                    ev.seq = engine.head_seq() + 1;
                    let batch = ServerBatch {
                        events: vec![ev.clone()],
                        rejected: Vec::new(),
                        head_seq: ev.seq,
                    };
                    match engine.apply_server_batch(&batch) {
                        Ok(_) => kept.push((ri, ev, ids, groups)),
                        Err(err) => {
                            outcomes[ri]
                                .rejected
                                .extend(ids.iter().map(|c| RejectedEvent {
                                    client_event_id: c.clone(),
                                    reason: format!("invalid mutation: {err}"),
                                }))
                        }
                    }
                }
                planned = kept;
            }
            let memtable = engine.memtable_len();
            drop(engine);
            // One fsync for every request of the group, outside the lock.
            self.wal.sync()?;
            if memtable >= self.opts.flush_rows {
                self.wake_jobs(false);
            }
        }
        let head = self.head_seq();
        for (ri, ev, ids, groups) in planned {
            for id in ids {
                dedup.insert(id);
            }
            outcomes[ri].events.push((ev, groups));
        }
        for out in &mut outcomes {
            out.head_seq = head;
        }
        Ok(outcomes)
    }

    // -----------------------------------------------------------------------
    // Background jobs
    // -----------------------------------------------------------------------

    fn wake_jobs(&self, force_flush: bool) {
        let mut s = self.jobs.lock();
        s.wake = true;
        s.idle = false;
        s.force_flush |= force_flush;
        self.jobs_cv.notify_all();
    }

    /// The job to start now, if any: what the engine has due (a frozen
    /// memtable, an index merge, a checkpoint), else a flush of a full
    /// memtable, else a compaction once enough level-0 segments wait.
    fn next_job(&self, engine: &Engine, force_flush: bool) -> Option<JobRequest> {
        if let Some(req) = engine.due_job() {
            return Some(req);
        }
        let rows = engine.memtable_len();
        if rows > 0 && (force_flush || rows >= self.opts.flush_rows) {
            return Some(JobRequest::Flush);
        }
        let l0 = engine
            .manifest()
            .segments
            .iter()
            .filter(|s| s.level == 0)
            .count();
        if l0 >= self.opts.compact_l0.max(1) {
            return Some(JobRequest::Compact {
                tombstone_watermark: 0,
            });
        }
        None
    }

    fn job_loop(&self) {
        loop {
            let force_flush = {
                let mut s = self.jobs.lock();
                while !s.wake && !s.shutdown {
                    self.jobs_cv.wait_for(&mut s, Duration::from_millis(200));
                    // A due index merge or checkpoint needs no wake-up.
                    if !s.wake {
                        s.wake = self.engine.read().due_job().is_some();
                    }
                }
                if s.shutdown {
                    return;
                }
                s.wake = false;
                std::mem::take(&mut s.force_flush)
            };
            let mut force = force_flush;
            loop {
                let mut engine = self.engine.write();
                if engine.job_kind().is_none() {
                    let Some(req) = self.next_job(&engine, force) else {
                        engine.reclaim_step(usize::MAX);
                        break;
                    };
                    if req == JobRequest::Flush {
                        force = false;
                    }
                    if let Err(e) = engine.start_job(req) {
                        self.jobs.lock().error = Some(e.to_string());
                        break;
                    }
                }
                let deadline = Instant::now() + self.opts.job_step;
                let expired = || Instant::now() >= deadline;
                let step = engine.step_job(&mut StepBudget::timed(&expired));
                engine.reclaim_step(256);
                drop(engine);
                match step {
                    Ok(JobStep::Done(_)) | Ok(JobStep::Running(_)) | Ok(JobStep::Idle) => {}
                    Err(e) => {
                        self.jobs.lock().error = Some(e.to_string());
                        break;
                    }
                }
                // Let readers and the writer in between steps.
                std::thread::yield_now();
            }
            let mut s = self.jobs.lock();
            if !s.wake {
                s.idle = true;
            }
            self.jobs_cv.notify_all();
        }
    }

    /// Wait until the job thread has nothing left to do (`settle`).
    pub fn settle(&self) -> std::result::Result<(), String> {
        self.wake_jobs(false);
        self.wait_idle()
    }

    /// Flush the memtable now, then let the jobs it makes due finish (`flush`).
    pub fn flush(&self) -> std::result::Result<(), String> {
        self.wake_jobs(true);
        self.wait_idle()
    }

    fn wait_idle(&self) -> std::result::Result<(), String> {
        let mut s = self.jobs.lock();
        while !s.idle {
            self.jobs_cv.wait_for(&mut s, Duration::from_millis(50));
        }
        match s.error.take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// One line on the state of storage (`describe`).
    pub fn describe(&self) -> String {
        let engine = self.engine.read();
        let mut levels: std::collections::BTreeMap<u8, usize> = Default::default();
        for s in &engine.manifest().segments {
            *levels.entry(s.level).or_default() += 1;
        }
        let per_level: Vec<String> = levels.iter().map(|(l, n)| format!("L{l}: {n}")).collect();
        format!(
            "{} unflushed rows (head {}, flushed {}) and row segments {} when the reads began",
            engine.memtable_len(),
            engine.head_seq(),
            engine.manifest().flushed_seq,
            if per_level.is_empty() {
                "none".to_string()
            } else {
                per_level.join(", ")
            },
        )
    }

    /// Stop the threads: commits already queued finish first.
    pub fn close(&self) {
        self.commits.lock().take();
        {
            let mut s = self.jobs.lock();
            s.shutdown = true;
            self.jobs_cv.notify_all();
        }
        for t in self.threads.lock().drain(..) {
            let _ = t.join();
        }
    }
}

/// Row keys an op writes (its row and the rows of a batch's ops).
fn op_keys(op: &MutationOp) -> Vec<RowKey> {
    let mut keys = vec![op.row_key()];
    if let MutationOp::Batch { ops, .. } = op {
        keys.extend(ops.iter().map(MutationOp::row_key));
    }
    keys
}

/// Recently committed client event ids, oldest dropped first.
#[derive(Default)]
struct Dedup {
    ids: std::collections::HashSet<String>,
    order: VecDeque<String>,
}

impl Dedup {
    fn contains(&self, id: &str) -> bool {
        self.ids.contains(id)
    }

    fn insert(&mut self, id: String) {
        if self.ids.insert(id.clone()) {
            self.order.push_back(id);
            if self.order.len() > DEDUP_CAPACITY {
                if let Some(old) = self.order.pop_front() {
                    self.ids.remove(&old);
                }
            }
        }
    }
}
