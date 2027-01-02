//! One workspace: a [`SyncbaseEngine`] over local files, shared by every
//! request thread.
//!
//! - **Reads** take the engine's read lock and run on the calling thread:
//!   any number run at once, on every core, through the engine's one
//!   `ReadCaches` (footers, decoded index and data blocks). They may see a
//!   commit that the disk does not have yet, so whoever sends their result to
//!   a client first waits in [`Workspace::durable`].
//! - **Writes** go to one writer thread over a channel. It takes every
//!   request waiting, checks them (idempotency, sync groups) under the read
//!   lock, applies them to the engine as one batch under a short write lock
//!   (the memtable is updated in place, the WAL record written), releases
//!   the lock and hands the group to the syncer thread, then goes on with the
//!   next group (with no other request waiting and no group at the syncer,
//!   it makes the group durable itself: one thread switch less). Before a
//!   request goes to the writer, the request's thread reads the rows it
//!   writes, so the writer finds them in the shared block cache rather than
//!   reading and decoding them itself, one at a time.
//! - **The syncer** makes the WAL durable with one `fdatasync` for every
//!   group the writer applied meanwhile (the next group is applied while the
//!   disk syncs the last), and only then answers every request of them,
//!   keeps their events in the recent-event history (`/sync/delta`) and
//!   publishes them to live connections (`/sync/ws`).
//! - **Flushes and compactions** run on a job thread as the engine's
//!   resumable jobs, a short slice of work per write lock. The job thread
//!   hands the lock over fairly and waits while the writer wants it, and a
//!   commit that arrives mid-slice ends the slice early (after half of it),
//!   so a compaction holds a commit up for part of one slice at most.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use syncbase_core::{
    subscription_hash, AggregateResult, CommittedEvent, Error, FieldValue,
    IndexExplain, JobRequest, JobStep, ModelSchema, MutationOp, QueryResult,
    QuerySpec, RejectedEvent, Result, RowKey, RowState, SchemaDescriptor, ServerBatch, StepBudget,
    SyncFilter, SyncbaseEngine, Value,
};
use tokio::sync::{broadcast, oneshot, watch};

use crate::auth::Auth;
use crate::ids::MOST_IDS;
use crate::objects::ServerObjects;
use crate::wal::{data_id, sync_path, Audience, EventGroups, Route, ServerWal};

pub type Engine = SyncbaseEngine<ServerObjects, ServerWal>;

/// Commit groups a live connection may fall behind before it is told to catch up.
const LIVE_BACKLOG: usize = 1024;
/// Requests of at most this many mutations read their rows before they queue
/// for the writer (a bulk load's are new rows: the writer's look-up is cheap).
const WARM_MUTATIONS: usize = 64;
/// Why a commit fails that comes while the server stops: no fault of the storage.
pub(crate) const CLOSED: &str = "workspace is closed";
const CLEARED_GROUPS: &str =
    "forbidden: cannot clear the sync groups of a row: that makes it public";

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
    /// `fdatasync` the WAL before answering a commit (`false`: relaxed
    /// durability, a crash may lose the last commits it answered).
    pub wal_fsync: bool,
    /// Committed events kept in memory for `/sync/delta`.
    pub delta_retain: usize,
    /// Mutations a user may commit per second in a workspace, and at once after a pause (0: no limit).
    pub rate_limit_per_sec: u32,
    /// Who a request is (`--dev-auth` or `--jwt-secret`).
    pub auth: Auth,
    /// The schema version the server serves (a lockfile's `schemaVersion`).
    pub schema_version: u32,
    /// Older clients get HTTP 426 (a lockfile's `minClientVersion`).
    pub min_client_version: u32,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            cache_bytes: 256 << 20,
            flush_rows: 8192,
            compact_l0: 4,
            job_step: Duration::from_micros(500),
            max_group_mutations: 20_000,
            wal_fsync: true,
            delta_retain: 50_000,
            rate_limit_per_sec: 0,
            auth: Auth::Dev,
            schema_version: 1,
            min_client_version: 1,
        }
    }
}

/// Run what may take long on this thread without holding up the requests that
/// the runtime gave it to serve next.
pub(crate) fn apart<R>(f: impl FnOnce() -> R) -> R {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(f),
        _ => f(),
    }
}

/// One mutation of a request (`PendingMutation`).
#[derive(Debug, Clone)]
pub struct Mutation {
    pub client_event_id: String,
    /// The op, or why it could not be read.
    pub op: std::result::Result<MutationOp, String>,
}

/// A `/sync/mutate` request: the caller and its mutations.
#[derive(Debug, Clone)]
pub struct CommitRequest {
    pub user_id: String,
    pub sync_groups: Vec<String>,
    pub mutations: Vec<Mutation>,
    /// Of the connection it came on, set when a commit of one that is not `answered` failed.
    /// The client connects again and sends every unconfirmed write in its order, so no later
    /// write of the old connection may commit before that.
    pub failed: Option<Arc<AtomicBool>>,
    /// The client waits for the answer, so a failure does not end the connection.
    pub answered: bool,
}

/// A committed event as clients get it: the event (a row that moved into
/// new groups or came back carries its whole state as a put), the row's
/// groups after it and the ones it lost, and the subscription hashes of the
/// slices it touches (`computeRowSubHashes`).
#[derive(Debug, Clone)]
pub struct Record {
    pub event: CommittedEvent,
    pub groups: EventGroups,
}

impl Record {
    pub fn new(event: CommittedEvent, groups: EventGroups) -> Self {
        Self { event, groups }
    }
}

// A trim can run after first_seq(). Check the actual read against the
// captured head before any subscription or page filtering.
fn read_prefix(
    records: &[Arc<Record>],
    after: u64,
    head: u64,
    groups: &[String],
    subscriptions: &HashSet<u32>,
    limit: usize,
) -> Delta {
    if records.iter().map(|r| r.event.seq).ne(after + 1..=head) {
        return Delta {
            head_seq: head,
            rebootstrap_required: true,
            ..Delta::default()
        };
    }
    filter_prefix(records, head, groups, subscriptions, limit)
}

#[test]
fn trim_after_history_probe_cannot_certify_a_missing_prefix() {
    // The earlier probe saw sequence 6; the read after trim sees nothing.
    let delta = read_prefix(&[], 5, 6, &[], &HashSet::new(), 1);
    assert!(delta.rebootstrap_required);
    assert!(delta.events.is_empty());
}

/// Whether a reader of `groups` that follows `subscriptions` (none: all) sees a row of `a`.
fn sees_row(groups: &[String], subscriptions: &HashSet<u32>, a: &Audience) -> bool {
    sees(groups, &a.groups)
        && (subscriptions.is_empty() || a.hashes.iter().any(|h| subscriptions.contains(h)))
}

/// Whether a reader saw each row that `records` write, before and after. That is all that
/// [`filter_prefix`] asks of the reader: those with the same view get the same delta.
pub(crate) fn view_of(
    records: &[Arc<Record>],
    groups: &[String],
    subscriptions: &HashSet<u32>,
) -> Vec<(bool, bool)> {
    let sees_row = |a: &Audience| sees_row(groups, subscriptions, a);
    let routes = records.iter().flat_map(|r| &r.groups.routes);
    routes.map(|r| (r.before.as_ref().is_some_and(sees_row), sees_row(&r.after))).collect()
}

/// The same prefix fold supplies both live frames and HTTP pages.
pub(crate) fn filter_prefix(
    records: &[Arc<Record>],
    head: u64,
    groups: &[String],
    subscriptions: &HashSet<u32>,
    limit: usize,
) -> Delta {
    let sees_row = |a: &Audience| sees_row(groups, subscriptions, a);
    let mut delta = Delta {
        head_seq: head,
        ..Delta::default()
    };
    let mut evicted = HashMap::new();
    for r in records {
        if r.groups.routes.is_empty() {
            return Delta {
                rebootstrap_required: true,
                head_seq: head,
                ..Delta::default()
            };
        }
        let mut ops = Vec::new();
        let mut own = false;
        for route in &r.groups.routes {
            let had = route.before.as_ref().is_some_and(sees_row);
            if !sees_row(&route.after) {
                if had {
                    evicted.insert(route.key.clone(), r.event.seq);
                }
                continue;
            }
            evicted.remove(&route.key);
            own |= route.key == r.event.op.row_key();
            // Preserve ordinary patches for readers already in the slice. In
            // particular, a put with no groups would preserve a private ACL.
            let op = route
                .full
                .as_ref()
                .filter(|_| {
                    !had || route.before.as_ref().is_some_and(|old| {
                        !route.after.groups.is_empty() && old.groups != route.after.groups
                    })
                })
                .unwrap_or(&r.event.op);
            match op {
                MutationOp::Batch { ops: inner, .. } => {
                    ops.extend(inner.iter().filter(|o| o.row_key() == route.key).cloned())
                }
                _ => ops.push(op.clone()),
            }
        }
        if ops.is_empty() {
            continue;
        }
        let mut event = r.event.clone();
        let mut meta = EventGroups::default();
        if own {
            meta.after.clone_from(&r.groups.after);
        }
        if matches!(event.op, MutationOp::Batch { .. }) || ops.len() > 1 {
            let RowKey { model, id } = event.op.row_key();
            event.op = MutationOp::Batch {
                model,
                id,
                ops,
                sync_groups: None,
            };
        } else {
            event.op = ops.pop().unwrap();
        }
        delta.events.push(Arc::new(Record::new(event, meta)));
        if limit > 0 && delta.events.len() >= limit {
            delta.head_seq = r.event.seq;
            delta.has_more = delta.head_seq < head;
            break;
        }
    }
    let mut lost: Vec<_> = evicted.into_iter().collect();
    lost.sort_by_key(|(k, n)| (*n, k.clone()));
    delta.evicted = lost;
    delta
}

/// One commit group as live connections get it.
#[derive(Debug)]
pub struct Published {
    pub records: Vec<Arc<Record>>,
    pub head_seq: u64,
    /// The frames that connections got of it.
    pub(crate) sent: Mutex<Vec<crate::ws::Sent>>,
}

/// What a commit returns (`ServerBatch` plus acknowledgements).
#[derive(Debug, Clone, Default)]
pub struct CommitOutcome {
    pub events: Vec<Arc<Record>>,
    pub rejected: Vec<RejectedEvent>,
    pub acked_client_event_ids: Vec<String>,
    pub head_seq: u64,
}

/// `/sync/delta`: the caller's events after its cursor.
#[derive(Debug, Clone, Default)]
pub struct Delta {
    pub events: Vec<Arc<Record>>,
    pub head_seq: u64,
    /// The cursor is older than the history kept: the client must bootstrap.
    pub rebootstrap_required: bool,
    pub has_more: bool,
    /// Rows that left what the caller follows, each with the `seq` of the event that took it.
    pub evicted: Vec<(RowKey, u64)>,
}

type Reply = oneshot::Sender<std::result::Result<CommitOutcome, String>>;

/// A commit group the writer applied (and wrote to the WAL), for the
/// syncer to make durable and answer.
struct Applied {
    replies: Vec<Reply>,
    /// What the group committed, or why it failed.
    result: std::result::Result<Committed, String>,
}

impl Applied {
    /// Whether the group reached the engine (and the WAL): it needs an fsync.
    fn wrote(&self) -> bool {
        matches!(&self.result, Ok(c) if c.records.is_some())
    }
}

/// What a commit group committed.
struct Committed {
    /// One per request.
    outcomes: Vec<CommitOutcome>,
    /// The group's committed events, for the history and live connections
    /// (`None`: nothing reached the engine).
    records: Option<Vec<Arc<Record>>>,
    head: u64,
}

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

/// Recently committed events, oldest first: every event after `covered_from`.
struct History {
    records: VecDeque<Arc<Record>>,
    covered_from: u64,
    head: u64,
}

pub struct Workspace {
    engine: RwLock<Engine>,
    /// Of the data in the directory ([`data_id`]).
    pub data_id: String,
    wal: ServerWal,
    objects: ServerObjects,
    schema: SchemaDescriptor,
    opts: Options,
    commits: Mutex<Option<mpsc::Sender<(CommitRequest, Reply)>>>,
    /// The log may lack an event that the engine has, or have one that nobody
    /// was told of: the workspace answers nothing until it is opened again.
    failed: AtomicBool,
    /// The writer is about to take, or holds, an engine lock.
    writer_wants_engine: AtomicBool,
    /// Groups handed to the syncer and not yet answered.
    syncing: AtomicUsize,
    history: RwLock<History>,
    /// The head up to which the log is on the disk.
    durable: watch::Sender<u64>,
    live: broadcast::Sender<Arc<Published>>,
    jobs: Mutex<JobState>,
    jobs_cv: Condvar,
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl Workspace {
    /// Open (or create) the workspace stored in `dir` and start its writer
    /// and job threads.
    pub fn open(dir: &Path, schema: SchemaDescriptor, opts: Options) -> Result<Arc<Self>> {
        let wal = ServerWal::open(dir, opts.wal_fsync)?;
        let objects = ServerObjects::open(dir, wal.clone())?;
        // Whoever made these may have died before it synced them.
        sync_path(dir)?;
        if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_path(parent)?;
        }
        let mut engine = SyncbaseEngine::open(schema.clone(), objects.clone(), wal.clone())?;
        engine.set_defer_jobs(true);
        engine.set_block_cache_bytes(opts.cache_bytes);
        // Client retries stay idempotent across a restart, and `/sync/delta`
        // serves the events still in the WAL from memory.
        let mut dedup = Dedup::default();
        let replayed = wal.read_history(0)?;
        let head = engine.head_seq();
        for (seq, id) in wal.saved_ids() {
            // Unless the store was put back to a state before that commit.
            if seq <= head {
                dedup.insert(id);
            }
        }
        let mut history = History {
            records: VecDeque::new(),
            covered_from: replayed.first().map_or(head, |(e, _)| e.seq - 1),
            head,
        };
        for (ev, groups) in replayed {
            wal.keep_ids(&ev);
            if let Some(id) = &ev.client_event_id {
                dedup.insert(id.clone());
            }
            history.push(
                Arc::new(Record::new(ev, groups.unwrap_or_default())),
                opts.delta_retain,
            );
        }
        let (tx, rx) = mpsc::channel();
        let ws = Arc::new(Self {
            engine: RwLock::new(engine),
            data_id: data_id(dir)?,
            wal,
            objects,
            schema,
            opts,
            commits: Mutex::new(Some(tx)),
            failed: AtomicBool::new(false),
            writer_wants_engine: AtomicBool::new(false),
            syncing: AtomicUsize::new(0),
            history: RwLock::new(history),
            durable: watch::channel(head).0,
            live: broadcast::channel(LIVE_BACKLOG).0,
            jobs: Mutex::new(JobState {
                wake: true,
                ..JobState::default()
            }),
            jobs_cv: Condvar::new(),
            threads: Mutex::new(Vec::new()),
        });
        let (applied_tx, applied_rx) = mpsc::channel();
        let writer = {
            let ws = ws.clone();
            std::thread::Builder::new()
                .name("sb-writer".into())
                .spawn(move || ws.writer_loop(rx, dedup, applied_tx))
                .expect("spawn writer")
        };
        let syncer = {
            let ws = ws.clone();
            std::thread::Builder::new()
                .name("sb-syncer".into())
                .spawn(move || ws.sync_loop(applied_rx))
                .expect("spawn syncer")
        };
        let jobs = {
            let ws = ws.clone();
            std::thread::Builder::new()
                .name("sb-jobs".into())
                .spawn(move || ws.job_loop())
                .expect("spawn jobs")
        };
        ws.threads.lock().extend([writer, syncer, jobs]);
        Ok(ws)
    }

    pub fn schema(&self) -> &SchemaDescriptor {
        &self.schema
    }

    pub fn options(&self) -> &Options {
        &self.opts
    }

    /// The engine to read. A writer that waits for a long scan holds up every
    /// later read of this workspace, but not the thread that others need.
    fn reader(&self) -> RwLockReadGuard<'_, Engine> {
        self.engine
            .try_read_for(Duration::from_millis(1))
            .unwrap_or_else(|| apart(|| self.engine.read()))
    }

    fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        // Wake those who wait for a sync that will not be.
        self.durable.send_modify(|_| ());
    }

    /// Wait until the log has on the disk everything up to `head`, which a read
    /// saw: a client that keeps rows and a head that a power loss takes back
    /// would take other commits with those numbers for known.
    pub async fn durable(&self, head: u64) -> Result<()> {
        self.check()?;
        if self.durable_head() < head {
            let failed = || self.failed.load(Ordering::Acquire);
            let mut rx = self.durable.subscribe();
            let _ = rx.wait_for(|h| *h >= head || failed()).await;
        }
        self.check()
    }

    pub fn durable_head(&self) -> u64 {
        *self.durable.borrow()
    }

    /// An error once the workspace has failed.
    fn check(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(Error::Storage(
                "the workspace stopped after a failed write; restart the server".into(),
            ));
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Reads
    // -----------------------------------------------------------------------

    /// A declarative query over segments and the memtable, as `groups` may see it.
    pub fn query(&self, spec: &QuerySpec, groups: &SyncFilter) -> Result<(QueryResult, u64)> {
        self.check()?;
        let engine = self.reader();
        let result = engine.confirmed_view().query(spec, Some(groups))?;
        Ok((result, engine.head_seq()))
    }

    /// A grouped aggregate over segments and the memtable.
    pub fn aggregate(
        &self,
        spec: &QuerySpec,
        groups: &SyncFilter,
    ) -> Result<(AggregateResult, u64)> {
        self.check()?;
        let engine = self.reader();
        let result = engine.confirmed_view().aggregate(spec, Some(groups))?;
        Ok((result, engine.head_seq()))
    }

    /// The plan of `spec` and, with `analyze`, what running it cost.
    pub fn explain(
        &self,
        spec: &QuerySpec,
        groups: &SyncFilter,
        analyze: bool,
    ) -> Result<(IndexExplain, u64)> {
        self.check()?;
        let engine = self.reader();
        let result = engine
            .confirmed_view()
            .explain(spec, Some(groups), analyze)?;
        Ok((result, engine.head_seq()))
    }

    /// Every live row of `models` that `groups` may see, and the head they are at.
    pub fn bootstrap(
        &self,
        models: &[String],
        groups: &SyncFilter,
    ) -> Result<(Vec<(RowKey, RowState)>, u64)> {
        self.check()?;
        let engine = self.reader();
        let view = engine.confirmed_view();
        let mut rows = Vec::new();
        for m in models {
            rows.extend(view.scan_model(m, Some(groups))?);
        }
        Ok((rows, engine.head_seq()))
    }

    pub fn head_seq(&self) -> u64 {
        self.engine.read().head_seq()
    }

    /// Committed events after `after_seq` the caller (`groups`) may see, at
    /// most `limit` (0: all), from memory or else read back from the WAL.
    pub fn delta(&self, after_seq: u64, groups: &[String], limit: usize) -> Result<Delta> {
        self.delta_for(after_seq, groups, limit, &HashSet::new(), u64::MAX)
    }

    pub fn delta_for(
        &self,
        after_seq: u64,
        groups: &[String],
        limit: usize,
        subscriptions: &HashSet<u32>,
        through: u64,
    ) -> Result<Delta> {
        self.check()?;
        let (records, head) = {
            let h = self.history.read();
            let head = h.head.min(through);
            if after_seq >= head {
                return Ok(Delta {
                    head_seq: head,
                    ..Delta::default()
                });
            }
            let from = h.records.partition_point(|r| r.event.seq <= after_seq);
            if after_seq >= h.covered_from {
                (
                    Some(
                        h.records
                            .range(from..)
                            .take_while(|r| r.event.seq <= head)
                            .cloned()
                            .collect::<Vec<_>>(),
                    ),
                    head,
                )
            } else {
                (None, head)
            }
        };
        // Older than memory: the WAL, when it reaches back to the cursor.
        let logged = match records {
            Some(_) => None,
            None => apart(|| self.wal.read_since(after_seq))?,
        };
        let records: Vec<Arc<Record>> = match (records, logged) {
            (Some(r), _) => r,
            (None, Some(events)) => {
                let events = events.into_iter().filter(|(e, _)| e.seq <= head);
                events
                    .map(|(event, groups)| Arc::new(Record::new(event, groups.unwrap_or_default())))
                    .collect()
            }
            (None, None) => {
                return Ok(Delta {
                    head_seq: head,
                    rebootstrap_required: true,
                    ..Delta::default()
                })
            }
        };
        Ok(read_prefix(&records, after_seq, head, groups, subscriptions, limit))
    }

    /// Commit groups as they become durable, for live connections.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<Published>> {
        self.live.subscribe()
    }

    // -----------------------------------------------------------------------
    // Writes
    // -----------------------------------------------------------------------

    /// Commit `req` with the writes of every other request waiting now;
    /// resolves once its group is durable. Requests commit in the order of
    /// the calls, not of the awaits.
    pub fn commit(
        &self,
        req: CommitRequest,
    ) -> impl std::future::Future<Output = std::result::Result<CommitOutcome, String>> + Send + use<> {
        self.warm(&req);
        let (tx, rx) = oneshot::channel();
        let sent = match self.commits.lock().as_ref() {
            Some(sender) => sender.send((req, tx)).map_err(|_| "writer stopped"),
            None => Err(CLOSED),
        };
        async move {
            sent?;
            rx.await.map_err(|_| "writer stopped".to_string())?
        }
    }

    /// Read the rows `req` writes (and forget them): the writer, which reads
    /// them again to plan the group, then finds them decoded in the block
    /// cache. The reads run here, on the request's thread, many at once;
    /// the writer's are one at a time.
    fn warm(&self, req: &CommitRequest) {
        if req.mutations.len() > WARM_MUTATIONS {
            return;
        }
        // Only when the engine is free now: waiting out a job's slice here
        // would come on top of the writer's own wait.
        let Some(engine) = self.engine.try_read() else {
            return;
        };
        let view = engine.confirmed_view();
        for m in &req.mutations {
            if let Ok(op) = &m.op {
                let _ = view.get_raw(&op.row_key());
            }
        }
    }

    fn writer_loop(
        &self,
        rx: mpsc::Receiver<(CommitRequest, Reply)>,
        mut dedup: Dedup,
        applied: mpsc::Sender<Applied>,
    ) {
        let mut rates = Rates::default();
        // A request taken to see whether any waits, the first of the next group.
        let mut next = None;
        while let Some(first) = next.take().or_else(|| rx.recv().ok()) {
            let mut n = first.0.mutations.len();
            let mut group = vec![first];
            while n < self.opts.max_group_mutations {
                match rx.try_recv() {
                    Ok(more) => {
                        n += more.0.mutations.len();
                        group.push(more);
                    }
                    Err(_) => break,
                }
            }
            let (late, group): (Vec<_>, Vec<_>) = group.into_iter().partition(|(req, _)| {
                req.failed.as_ref().is_some_and(|f| f.load(Ordering::Acquire))
            });
            for (_, reply) in late {
                let _ = reply.send(Err("an earlier write of the connection failed".into()));
            }
            if group.is_empty() {
                continue;
            }
            let (requests, replies): (Vec<_>, Vec<_>) = group.into_iter().unzip();
            let connections: Vec<_> = requests.iter().filter(|r| !r.answered).filter_map(|r| r.failed.clone()).collect();
            self.writer_wants_engine.store(true, Ordering::Release);
            let before = self.wal.last_seq();
            let result = self.commit_group(requests, &mut dedup, &mut rates);
            if result.is_err() && (self.wal.last_seq() != before || self.wal.is_broken()) {
                // The log has events of a commit that its client takes for failed,
                // and whose numbers no other may get.
                self.fail();
            }
            if result.is_err() {
                connections.iter().for_each(|f| f.store(true, Ordering::Release));
            }
            self.writer_wants_engine.store(false, Ordering::Release);
            let group = Applied {
                replies,
                result: result.map_err(|e| e.to_string()),
            };
            if !self.opts.wal_fsync {
                self.finish(group, &Ok(()));
                continue;
            }
            next = rx.try_recv().ok();
            if next.is_none() && self.syncing.load(Ordering::Acquire) == 0 {
                // Nothing waits and the syncer answered every group before
                // this one: sync here rather than hand over (one thread
                // switch less for a lone client).
                let synced = if group.wrote() {
                    self.wal.sync().map_err(|e| e.to_string())
                } else {
                    Ok(())
                };
                self.finish(group, &synced);
            } else {
                // The syncer answers it once durable; meanwhile the next group applies.
                self.syncing.fetch_add(1, Ordering::AcqRel);
                let _ = applied.send(group);
            }
        }
    }

    /// Make every group the writer applied durable with one `fdatasync`,
    /// then answer them, in order.
    fn sync_loop(&self, rx: mpsc::Receiver<Applied>) {
        while let Ok(first) = rx.recv() {
            let mut groups = vec![first];
            groups.extend(rx.try_iter());
            let synced = if groups.iter().any(Applied::wrote) {
                self.wal.sync().map_err(|e| e.to_string())
            } else {
                // Only refusals and retries: nothing new to make durable.
                Ok(())
            };
            for g in groups {
                self.finish(g, &synced);
                self.syncing.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    /// Answer a group made durable (or not: `synced`), after keeping its
    /// events in the history and publishing them to live connections.
    fn finish(&self, g: Applied, synced: &std::result::Result<(), String>) {
        if synced.is_err() {
            self.fail();
        }
        let synced = synced
            .clone()
            .and_then(|()| self.check().map_err(|e| e.to_string()));
        let committed = match (g.result, synced) {
            (Ok(committed), Ok(())) => committed,
            (Err(e), _) | (Ok(_), Err(e)) => {
                for reply in g.replies {
                    let _ = reply.send(Err(e.clone()));
                }
                return;
            }
        };
        if let Some(records) = committed.records {
            {
                let mut h = self.history.write();
                for r in &records {
                    h.push(r.clone(), self.opts.delta_retain);
                }
                h.head = h.head.max(committed.head);
            }
            // After the history: a client that catches up from the head of a read finds it there.
            self.durable.send_replace(committed.head);
            // Nobody listening is not an error.
            let _ = self.live.send(Arc::new(Published {
                records,
                head_seq: committed.head,
                sent: Mutex::default(),
            }));
        }
        for (reply, out) in g.replies.into_iter().zip(committed.outcomes) {
            let _ = reply.send(Ok(out));
        }
    }

    /// Plan and apply one commit group. The WAL holds the group but is not
    /// yet durable.
    fn commit_group(&self, requests: Vec<CommitRequest>, dedup: &mut Dedup, rates: &mut Rates) -> Result<Committed> {
        self.check()?;
        let mut outcomes: Vec<CommitOutcome> = vec![CommitOutcome::default(); requests.len()];
        let (mut planned, mut events) = self.plan(requests, dedup, rates, &mut outcomes)?;
        if planned.is_empty() {
            let head = self.head_seq();
            for out in &mut outcomes {
                out.head_seq = head;
            }
            return Ok(Committed {
                outcomes,
                records: None,
                head,
            });
        }

        let mut engine = self.engine.write();
        self.wal.stage_groups(
            planned
                .iter()
                .zip(&events)
                .map(|(p, e)| (e.seq, p.groups.clone())),
        );
        let mut batch = ServerBatch {
            head_seq: events.last().map_or(0, |e| e.seq),
            events: std::mem::take(&mut events),
            rejected: Vec::new(),
            ..Default::default()
        };
        if let Err(err) = engine.apply_server_batch(&batch) {
            self.wal.clear_staged();
            refused(err)?;
            // Nothing of the batch applied: apply its events one at a time, renumbered,
            // and reject the ones the engine refuses.
            let mut kept = Vec::with_capacity(planned.len());
            for (p, mut ev) in planned.drain(..).zip(batch.events.drain(..)) {
                ev.seq = engine.head_seq() + 1;
                self.wal.stage_groups([(ev.seq, p.groups.clone())]);
                let one = ServerBatch {
                    head_seq: ev.seq,
                    events: vec![ev],
                    rejected: Vec::new(),
                    ..Default::default()
                };
                match engine.apply_server_batch(&one) {
                    Ok(_) => {
                        kept.push(p);
                        events.extend(one.events);
                    }
                    Err(err) => {
                        self.wal.clear_staged();
                        let err = refused(err)?;
                        outcomes[p.request]
                            .rejected
                            .push(RejectedEvent {
                                client_event_id: p.id,
                                reason: format!("invalid mutation: {err}"),
                            })
                    }
                }
            }
            planned = kept;
        } else {
            events = batch.events;
        }
        let head = engine.head_seq();
        let memtable = engine.memtable_len();
        drop(engine);

        if memtable >= self.opts.flush_rows {
            self.wake_jobs(false);
        }

        // Its ids are taken now: a retry in the next group (applied before
        // this one is durable) is acknowledged, not applied again.
        let mut records = Vec::with_capacity(planned.len());
        for (p, event) in planned.into_iter().zip(events) {
            dedup.insert(p.id);
            let record = Arc::new(Record::new(event, p.groups));
            outcomes[p.request].events.push(record.clone());
            records.push(record);
        }
        for out in &mut outcomes {
            out.head_seq = head;
        }
        Ok(Committed {
            outcomes,
            records: Some(records),
            head,
        })
    }

    /// Check every mutation of `requests` under the read lock: what is
    /// refused or a retry goes to `outcomes`; what commits comes back as
    /// planned events, numbered from the head on.
    fn plan(
        &self,
        requests: Vec<CommitRequest>,
        dedup: &Dedup,
        rates: &mut Rates,
        outcomes: &mut [CommitOutcome],
    ) -> Result<(Vec<Planned>, Vec<CommittedEvent>)> {
        let mut planned = Vec::new();
        let mut events = Vec::new();
        let engine = self.engine.read();
        let view = engine.confirmed_view();
        let mut head = engine.head_seq();
        // Rows this group wrote already.
        let registry = syncbase_core::mutation::CommandRegistry::new();
        let mut staged: HashMap<RowKey, RowState> = HashMap::new();
        let mut group_ids: HashSet<String> = HashSet::new();
        let limit = self.opts.rate_limit_per_sec;
        let limited_at = (limit > 0).then(Instant::now);
        for (ri, req) in requests.into_iter().enumerate() {
            let allowed = &req.sync_groups;
            let out = &mut outcomes[ri];
            'mutation: for m in req.mutations {
                let id = m.client_event_id;
                let reject = |out: &mut CommitOutcome, reason: String| {
                    out.rejected.push(RejectedEvent {
                        client_event_id: id.clone(),
                        reason,
                    });
                };
                let op = match m.op {
                    Ok(op) => op,
                    Err(reason) => {
                        reject(out, format!("invalid mutation: {reason}"));
                        continue;
                    }
                };
                if op_models(&op).any(|model| model.starts_with("__sb_")) {
                    reject(out, "forbidden: reserved system model".into());
                    continue;
                }
                if dedup.contains(&id) || group_ids.contains(&id) {
                    out.acked_client_event_ids.push(id);
                    continue;
                }
                if limited_at.is_some_and(|now| !rates.take(&req.user_id, limit, now)) {
                    reject(out, "rate limit exceeded".into());
                    continue;
                }
                if let Some(model) = op_models(&op).find(|m| self.schema.get_model(m).is_none()) {
                    reject(out, format!("unknown model: {model}"));
                    continue;
                }
                if matches!(op, MutationOp::Command { .. })
                    || matches!(&op, MutationOp::Batch { ops, .. } if ops.iter().any(|o| matches!(o, MutationOp::Command { .. })))
                {
                    reject(out, "unsupported_command_host".into());
                    continue;
                }
                if matches!(&op, MutationOp::Batch { ops, .. } if ops.is_empty() || ops.iter().any(|o| matches!(o, MutationOp::Batch { .. })))
                {
                    reject(out, "expected primitive batch operations".into());
                    continue;
                }
                if let Some(reason) = syncbase_core::write_error(&self.schema, &op) {
                    reject(out, reason);
                    continue;
                }
                match syncbase_core::check_crdt_op(&self.schema, &op, true) {
                    Ok(()) => {}
                    Err(syncbase_core::Error::Validation(reason)) => {
                        reject(out, reason);
                        continue;
                    }
                    Err(_) => {
                        reject(out, "invalid mutation: a client id in the Yjs update has more than 32 bits".into());
                        continue;
                    }
                }
                let lookup = |key: &RowKey| match staged.get(key) {
                    Some(row) => Ok(Some(row.clone())),
                    // The row cannot be read, which says nothing about the mutation.
                    None => view.get_raw(key).map_err(|e| Error::Storage(e.to_string())),
                };
                let primitives = match registry.expand(&op, head + 1, &lookup) {
                    Ok(ops) => ops,
                    Err(e) => {
                        let e = refused(e)?;
                        reject(out, format!("invalid mutation: {e}"));
                        continue;
                    }
                };
                // Freeze both audiences and any materialization at this event, before the
                // next mutation in the group can change the same row again.
                let mut rows = std::collections::BTreeMap::new();
                for prim in &primitives {
                    let key = prim.row_key();
                    let model = self.schema.get_model(&key.model).expect("known model");
                    if !rows.contains_key(&key) {
                        let prev = lookup(&key)?;
                        rows.insert(key.clone(), (prev.clone(), prev.unwrap_or_default()));
                    }
                    let (prev, row) = rows.get_mut(&key).unwrap();
                    if let Some(reason) = self.refusal(model, prim, prev.as_ref(), allowed) {
                        reject(out, reason);
                        continue 'mutation;
                    }
                    if let Err(e) = syncbase_core::mutation::apply_primitive_op(row, head + 1, prim)
                    {
                        reject(out, format!("invalid mutation: {e}"));
                        continue 'mutation;
                    }
                }
                let mut groups = EventGroups::default();
                for (key, (prev, row)) in rows {
                    let model = self.schema.get_model(&key.model).unwrap();
                    let audience = |r: &RowState| Audience {
                        groups: r.sync_groups.iter().cloned().collect(),
                        hashes: row_hashes(model, &key, r),
                    };
                    let before = prev.as_ref().filter(|r| !r.is_deleted()).map(audience);
                    let after = if row.is_deleted() {
                        before.clone().unwrap_or_else(|| audience(&row))
                    } else {
                        audience(&row)
                    };
                    let gain = prev.is_some()
                        && !row.is_deleted()
                        && before.as_ref().is_none_or(|old| {
                            (!old.groups.is_empty()
                                && (after.groups.is_empty()
                                    || after.groups.iter().any(|g| !has(&old.groups, g))))
                                || after.hashes.iter().any(|h| !old.hashes.contains(h))
                        });
                    let full = gain.then(|| full_row_op(&key, &row, &after.groups));
                    if key == op.row_key() {
                        groups.after.clone_from(&after.groups);
                    }
                    staged.insert(key.clone(), row);
                    groups.routes.push(Route {
                        key,
                        before,
                        after,
                        full,
                    });
                }
                head += 1;
                events.push(CommittedEvent::new(head, Some(id.clone()), op));
                group_ids.insert(id.clone());
                planned.push(Planned {
                    request: ri,
                    id,
                    groups,
                });
            }
        }
        Ok((planned, events))
    }

    /// Why the caller (`allowed`) may not write `op` over `prev`, if it may not.
    fn refusal(
        &self,
        model: &ModelSchema,
        op: &MutationOp,
        prev: Option<&RowState>,
        allowed: &[String],
    ) -> Option<String> {
        // A deleted row counts too: a put brings its fields back.
        let private = prev.filter(|r| !r.sync_groups.is_empty());
        if private.is_some_and(|r| !r.sync_groups.iter().any(|g| has(allowed, g))) {
            return Some("forbidden: user lacks sync group access to target row".into());
        }
        let target: &[String] = op.sync_groups().unwrap_or_default();
        if !target.iter().all(|g| has(allowed, g)) {
            return Some("forbidden: user lacks sync group access to target sync groups".into());
        }
        // A put without groups keeps the row's, and a checkpoint's are not read.
        if private.is_some()
            && !matches!(op, MutationOp::Put { .. } | MutationOp::CrdtCheckpoint { .. })
            && op.sync_groups().is_some_and(<[String]>::is_empty)
        {
            return Some(CLEARED_GROUPS.into());
        }
        let prefixes = &model.allowed_sync_group_prefixes;
        if !prefixes.is_empty()
            && !target
                .iter()
                .all(|g| prefixes.iter().any(|p| g.starts_with(p.as_str())))
        {
            return Some(format!(
                "forbidden: target sync groups must match allowed prefixes ({})",
                prefixes.join(", ")
            ));
        }
        if prev.is_some_and(RowState::is_deleted)
            && matches!(op, MutationOp::Patch { .. } | MutationOp::CrdtUpdate { .. })
        {
            return Some("conflict: cannot patch or update a deleted row".into());
        }
        None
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

    /// Let a commit group that wants the engine have it first, for a few job
    /// slices at most (the jobs must keep up with the writes); `true` when
    /// the writer still wants it after the longest wait.
    fn yield_to_writer(&self) -> bool {
        let until = Instant::now() + self.opts.job_step * 4;
        while self.writer_wants_engine.load(Ordering::Acquire) {
            if Instant::now() >= until {
                return true;
            }
            std::thread::sleep(Duration::from_micros(20));
        }
        false
    }

    /// Do what the last step of a job left to do on the disk, while commits and
    /// reads go on. A job whose objects cannot be synced is given up.
    fn finish_step(&self) -> Result<()> {
        let synced = self.wal.sync_objects();
        if synced.is_err() {
            let mut engine = self.engine.write();
            self.wal.set_step(true);
            engine.abandon_job();
            self.wal.set_step(false);
        }
        let done = synced.and(self.objects.finish_step());
        if self.wal.is_broken() {
            self.fail();
        }
        done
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
                // A flush would make commits durable that their clients take for
                // failed, and empty the log that knows them.
                if let Err(e) = self.check() {
                    self.jobs.lock().error = Some(e.to_string());
                    break;
                }
                if let Err(e) = self.finish_step() {
                    self.jobs.lock().error = Some(e.to_string());
                    break;
                }
                let waited_out = self.yield_to_writer();
                let mut engine = self.engine.write();
                if engine.job_kind().is_none() {
                    let started = self.next_job(&engine, force).map_or(Ok(false), |req| {
                        if req == JobRequest::Flush {
                            force = false;
                        }
                        // The last thing `next_job` looks at: when it finds nothing to
                        // merge, nothing is due.
                        let last = matches!(req, JobRequest::Compact { .. });
                        engine.start_job(req).map(|started| started || !last)
                    });
                    if let Err(e) = started {
                        self.jobs.lock().error = Some(e.to_string());
                        break;
                    }
                    if matches!(started, Ok(false)) {
                        self.wal.set_step(true);
                        engine.reclaim_step(usize::MAX);
                        self.wal.set_step(false);
                        drop(engine);
                        if let Err(e) = self.finish_step() {
                            self.jobs.lock().error = Some(e.to_string());
                        }
                        break;
                    }
                }
                let start = Instant::now();
                let deadline = start + self.opts.job_step;
                // A commit that arrives mid-slice ends it early, once half of it
                // ran (the jobs keep up), unless the job already waited its
                // longest for the writer (a full slice is its due).
                let preempt_from = if waited_out {
                    deadline
                } else {
                    start + self.opts.job_step / 2
                };
                let expired = || {
                    let now = Instant::now();
                    now >= deadline
                        || (now >= preempt_from && self.writer_wants_engine.load(Ordering::Acquire))
                };
                self.wal.set_step(true);
                let step = engine.step_job(&mut StepBudget::timed(&expired));
                engine.reclaim_step(256);
                self.wal.set_step(false);
                // Hand the lock to whoever waits (readers, the writer) rather than take it again.
                RwLockWriteGuard::unlock_fair(engine);
                if let Err(e) = step {
                    self.jobs.lock().error = Some(e.to_string());
                    break;
                }
                if matches!(step, Ok(JobStep::Idle)) {
                    std::thread::yield_now();
                }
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

impl History {
    fn push(&mut self, r: Arc<Record>, retain: usize) {
        self.head = self.head.max(r.event.seq);
        self.records.push_back(r);
        while self.records.len() > retain {
            if let Some(old) = self.records.pop_front() {
                self.covered_from = old.event.seq;
            }
        }
    }
}

/// The error of an engine that refuses an event. One of the store says nothing
/// about the event: the commit fails, and its client tries again.
fn refused(e: Error) -> Result<Error> {
    match e {
        Error::Storage(_)
        | Error::NotFound(_)
        | Error::BlockTransform(_)
        | Error::ManifestConflict { .. }
        | Error::Conflict(_)
        | Error::Fenced { .. } => Err(e),
        e => Ok(e),
    }
}

/// A planned event of a commit group (the event itself goes alongside).
struct Planned {
    request: usize,
    id: String,
    groups: EventGroups,
}

/// Whether `groups` (a short list: a slice scan beats hashing) holds `g`.
pub fn has(groups: &[String], g: &str) -> bool {
    groups.iter().any(|x| x == g)
}

/// Whether a reader of `allowed` sees a row of `groups` (none: public).
pub fn sees(allowed: &[String], groups: &[String]) -> bool {
    groups.is_empty() || groups.iter().any(|g| has(allowed, g))
}

/// Models an op writes (its row's and those of a batch's ops).
fn op_models(op: &MutationOp) -> impl Iterator<Item = &str> {
    let ops: &[MutationOp] = match op {
        MutationOp::Batch { ops, .. } => ops,
        _ => &[],
    };
    std::iter::once(op).chain(ops).map(|o| match o {
        MutationOp::Put { model, .. }
        | MutationOp::Patch { model, .. }
        | MutationOp::Delete { model, .. }
        | MutationOp::CrdtUpdate { model, .. }
        | MutationOp::CrdtCheckpoint { model, .. }
        | MutationOp::Command { model, .. }
        | MutationOp::Batch { model, .. } => model.as_str(),
    })
}

/// `String(value)` of a JS scalar, as `computeRowSubHashes` keys a slice.
fn js_key(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::Bool(b) => Some(b.to_string()),
        Value::I64(i) => Some(js_number(*i as f64)),
        Value::F64(f) => Some(js_number(*f)),
        Value::String(s) | Value::Json(s) => Some(s.clone()),
        Value::Bytes(b) => Some(
            b.iter()
                .map(|x| x.to_string())
                .collect::<Vec<_>>()
                .join(","),
        ),
    }
}

fn js_number(x: f64) -> String {
    let mut out = String::new();
    syncbase_core::value::write_number(&mut out, x);
    out
}

fn push_hash(hashes: &mut Vec<u32>, h: u32) {
    if !hashes.contains(&h) {
        hashes.push(h);
    }
}

/// The subscription hashes of a stored row: its model, its id and the key of every index (an
/// indexed field, or a declared index over one or more fields, joined as `encodeCompositeIndexKey`).
fn row_hashes(model: &ModelSchema, key: &RowKey, row: &RowState) -> Vec<u32> {
    let mut out = vec![
        subscription_hash(&key.model, "*", ""),
        subscription_hash(&key.model, "id", &key.id),
    ];
    if row.is_deleted() {
        return out;
    }
    let fields = model.fields.iter().filter(|f| f.indexed);
    let single = fields.map(|f| (&f.name, std::slice::from_ref(&f.name)));
    let declared = model.indexes.iter().filter(|i| !i.fields.is_empty());
    for (name, fields) in single.chain(declared.map(|i| (&i.name, i.fields.as_slice()))) {
        let parts: Option<Vec<String>> = fields
            .iter()
            .map(|f| match row.fields.get(f).map(|e| &e.value) {
                Some(FieldValue::Scalar(v)) => js_key(v),
                _ => None,
            })
            .collect();
        if let Some(parts) = parts {
            push_hash(
                &mut out,
                subscription_hash(&key.model, name, &parts.join("\u{1f}")),
            );
        }
    }
    out
}

/// `buildFullRowSyncOp`: a row's whole state as a put (CRDT fields as updates in a batch).
fn full_row_op(key: &RowKey, row: &RowState, groups: &[String]) -> MutationOp {
    let mut fields = std::collections::BTreeMap::new();
    let mut crdt = Vec::new();
    let opt_groups = (!groups.is_empty()).then(|| groups.to_vec());
    for (name, entry) in &row.fields {
        match &entry.value {
            FieldValue::Scalar(v) => {
                fields.insert(name.clone(), v.clone());
            }
            FieldValue::Crdt(c) => {
                let updates = (!c.checkpoint.is_empty())
                    .then(|| c.checkpoint.clone())
                    .into_iter()
                    .chain(c.updates.iter().map(|(_, b)| b.clone()));
                for update in updates {
                    crdt.push(MutationOp::CrdtUpdate {
                        model: key.model.clone(),
                        id: key.id.clone(),
                        field: name.clone(),
                        update,
                        sync_groups: opt_groups.clone(),
                    });
                }
            }
        }
    }
    let put = MutationOp::Put {
        model: key.model.clone(),
        id: key.id.clone(),
        fields,
        sync_groups: groups.to_vec(),
    };
    if crdt.is_empty() {
        return put;
    }
    let mut ops = vec![put];
    ops.extend(crdt);
    MutationOp::Batch {
        model: key.model.clone(),
        id: key.id.clone(),
        ops,
        sync_groups: opt_groups,
    }
}

/// Recently committed client event ids, oldest dropped first.
#[derive(Default)]
struct Dedup {
    ids: HashSet<String>,
    order: VecDeque<String>,
}

impl Dedup {
    fn contains(&self, id: &str) -> bool {
        self.ids.contains(id)
    }

    fn insert(&mut self, id: String) {
        if self.ids.insert(id.clone()) {
            self.order.push_back(id);
            if self.order.len() > MOST_IDS {
                if let Some(old) = self.order.pop_front() {
                    self.ids.remove(&old);
                }
            }
        }
    }
}

/// What each user may still write (`consumeRateToken`): a bucket holds the
/// tokens of one second, and a mutation takes one.
#[derive(Default)]
struct Rates {
    /// The tokens a user had left, and when.
    buckets: HashMap<String, (f64, Instant)>,
    swept: Option<Instant>,
}

impl Rates {
    /// Whether `user` has a token, which is then taken.
    fn take(&mut self, user: &str, per_sec: u32, now: Instant) -> bool {
        let since = |at: Instant| now.saturating_duration_since(at).as_secs_f64();
        // After a second a bucket is full again, like that of a new user.
        if self.swept.is_none_or(|at| since(at) >= 1.0) {
            self.buckets.retain(|_, (_, at)| since(*at) < 1.0);
            self.swept = Some(now);
        }
        let most = f64::from(per_sec);
        let (left, at) = match self.buckets.get_mut(user) {
            Some(bucket) => bucket,
            None => self.buckets.entry(user.into()).or_insert((most, now)),
        };
        *left = (*left + since(*at) * most).min(most);
        *at = now;
        let has = *left >= 1.0;
        if has {
            *left -= 1.0;
        }
        has
    }
}

#[cfg(test)]
// A test that stalls the disk holds a lock that only the thread of the log takes.
#[allow(clippy::await_holding_lock)]
mod tests {
    use super::*;
    use crate::wal::tests::{temp, SYNCED};

    fn schema() -> SchemaDescriptor {
        serde_json::from_str(r#"{"models":{"M":{"name":"M","fields":[{"name":"x","fieldType":"number"},{"name":"y","fieldType":"number"}]}}}"#).unwrap()
    }

    #[test]
    fn opening_a_workspace_syncs_its_directory_and_log_even_if_another_process_made_them() {
        let root = temp("dirs");
        let dir = root.join("ws-w");
        std::fs::create_dir_all(dir.join("wal")).unwrap();
        std::fs::create_dir_all(dir.join("objects")).unwrap();
        let log = dir.join("wal/00000000000000000001.wal");
        std::fs::write(&log, []).unwrap();
        let ws = Workspace::open(&dir, schema(), Options::default()).unwrap();
        ws.close();
        let synced = SYNCED.with(|s| s.take());
        assert!(
            [&dir, &root, &log].iter().all(|p| synced.contains(p)),
            "{synced:?}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    fn rid(id: &str) -> String {
        format!("{id:0>8}-0000-0000-0000-000000000000")
    }

    fn put(id: &str) -> CommitRequest {
        let op = MutationOp::Put {
            model: "M".into(),
            id: rid(id),
            fields: [("x".to_string(), Value::F64(1.0))].into(),
            sync_groups: Vec::new(),
        };
        CommitRequest {
            user_id: "u".into(),
            sync_groups: Vec::new(),
            mutations: vec![Mutation {
                client_event_id: format!("c{id}"),
                op: Ok(op),
            }],
            failed: None,
            answered: true,
        }
    }

    #[test]
    fn a_bucket_holds_the_tokens_of_a_second_and_is_dropped_once_full() {
        let mut rates = Rates::default();
        let start = Instant::now();
        let mut take = |user: &str, ms: u64| (rates.take(user, 4, start + Duration::from_millis(ms)), rates.buckets.len());
        for _ in 0..4 {
            assert_eq!(take("a", 0), (true, 1));
        }
        assert_eq!(take("a", 0), (false, 1));
        assert_eq!(take("b", 0), (true, 2));
        // One token comes back in 250 ms.
        assert_eq!(take("a", 249), (false, 2));
        assert_eq!(take("a", 250), (true, 2));
        assert_eq!(take("a", 250), (false, 2));
        // "b" is full again and forgotten, "a" is not yet.
        assert_eq!(take("c", 1000), (true, 2));
        // No more than four, however long it waited.
        for i in 0..5 {
            assert_eq!(take("a", 9000), (i < 4, 1));
        }
    }

    /// No client can send a checkpoint, so this is not in `tests/server.rs`.
    #[test]
    fn a_checkpoint_says_nothing_of_the_groups_of_a_private_row() {
        let root = temp("checkpoint");
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        let (model, id, sync_groups) = ("M".to_string(), rid("1"), Some(Vec::new()));
        let row = RowState { sync_groups: ["a".into()].into(), ..RowState::default() };
        let why = |op| ws.refusal(ws.schema.get_model("M").unwrap(), &op, Some(&row), &["a".into()]);
        let delete = MutationOp::Delete { model: model.clone(), id: id.clone(), sync_groups: sync_groups.clone() };
        assert_eq!(why(delete).as_deref(), Some(CLEARED_GROUPS));
        let checkpoint = MutationOp::CrdtCheckpoint { model, id, field: "y".into(), checkpoint: vec![0, 0], covered_seq: 0, sync_groups };
        assert_eq!(why(checkpoint), None);
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    fn rows(ws: &Workspace) -> Result<usize> {
        ws.bootstrap(&["M".into()], &SyncFilter::default())
            .map(|r| r.0.len())
    }

    #[tokio::test]
    async fn a_full_disk_fails_a_commit_and_does_not_reject_it() {
        let root = temp("full");
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        ws.commit(put("1")).await.unwrap();
        *ws.wal.faults().room.lock() = Some(20);
        // A rejected mutation is one that its client drops.
        ws.commit(put("2")).await.unwrap_err();
        *ws.wal.faults().room.lock() = None;
        let again = ws.commit(put("2")).await.unwrap();
        assert_eq!((again.events.len(), again.head_seq), (1, 2));
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_batch_over_a_row_that_cannot_be_read_fails_and_is_not_rejected() {
        let root = temp("unread");
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        ws.commit(put("1")).await.unwrap();
        ws.flush().unwrap();
        ws.close();
        let (objects, away) = (root.join("objects"), root.join("away"));
        let batch = || {
            let mut req = put("1");
            let one = req.mutations[0].op.clone().unwrap();
            req.mutations[0].client_event_id = "batch".into();
            req.mutations[0].op = Ok(MutationOp::Batch {
                model: "M".into(),
                id: rid("1"),
                ops: vec![one],
                sync_groups: None,
            });
            req
        };
        for damaged in [false, true] {
            // Opened first: the row is not in memory yet.
            let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
            std::fs::rename(&objects, &away).unwrap();
            std::fs::create_dir(&objects).unwrap();
            for entry in std::fs::read_dir(&away).unwrap().filter(|_| damaged) {
                let path = entry.unwrap().path();
                let mut bytes = std::fs::read(&path).unwrap();
                bytes[20] ^= 1;
                std::fs::write(objects.join(path.file_name().unwrap()), bytes).unwrap();
            }
            // A rejected mutation is one that its client drops.
            ws.commit(batch()).await.unwrap_err();
            std::fs::remove_dir_all(&objects).unwrap();
            std::fs::rename(&away, &objects).unwrap();
            ws.close();
        }
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        assert_eq!(ws.commit(batch()).await.unwrap().events.len(), 1);
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn after_a_failed_sync_a_workspace_answers_nothing_until_it_is_opened_again() {
        let root = temp("sync");
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        ws.commit(put("1")).await.unwrap();
        ws.wal.faults().sync.store(true, Ordering::SeqCst);
        ws.commit(put("2")).await.unwrap_err();
        rows(&ws).unwrap_err();
        // The next sync would succeed, and prove nothing about the second commit.
        ws.commit(put("3")).await.unwrap_err();
        rows(&ws).unwrap_err();
        ws.delta(0, &[], 0).unwrap_err();
        ws.flush().unwrap_err();
        ws.close();
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        assert!(rows(&ws).unwrap() >= 1);
        ws.commit(put("3")).await.unwrap();
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Its rows would be there after a power loss, and not the ids that make a retry known.
    #[tokio::test]
    async fn a_flush_does_not_save_what_the_log_could_not_sync() {
        let root = temp("flush-sync");
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        ws.commit(put("1")).await.unwrap();
        ws.wal.faults().sync.store(true, Ordering::SeqCst);
        ws.flush().unwrap_err();
        assert!(!root.join("manifest.json").exists());
        // The next sync would succeed, and prove nothing.
        rows(&ws).unwrap_err();
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The client sends both again: the later one must not be there first.
    #[tokio::test]
    async fn after_a_failed_write_no_later_one_of_its_connection_commits() {
        let root = temp("failed-write");
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        let failed = Some(Arc::new(AtomicBool::new(false)));
        let of = |id, answered| CommitRequest { failed: failed.clone(), answered, ..put(id) };
        // One that is answered tells the client itself: the next ones go on.
        *ws.wal.faults().room.lock() = Some(20);
        ws.commit(of("1", true)).await.unwrap_err();
        *ws.wal.faults().room.lock() = None;
        ws.commit(of("1", false)).await.unwrap();
        *ws.wal.faults().room.lock() = Some(20);
        ws.commit(of("2", false)).await.unwrap_err();
        *ws.wal.faults().room.lock() = None;
        ws.commit(of("3", false)).await.unwrap_err();
        ws.commit(of("4", true)).await.unwrap_err();
        ws.commit(put("5")).await.unwrap();
        assert_eq!(rows(&ws).unwrap(), 2);
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_failed_write_closes_the_connection_that_waits_for_no_answer() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;
        let root = temp("failed-socket");
        let server = crate::Server::new(root.clone(), schema(), Options::default());
        let (addr, _task) = crate::start(server.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let ws = server.workspace("default").unwrap();
        let url = format!("ws://{addr}/sync/ws?user=u&groups=a");
        let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let write = |id: &str, ask: &str| {
            let text = format!(
                r#"{{"type":"mutate"{ask},"mutations":[{{"clientEventId":"c{id}","op":{{"op":"put","model":"M","id":"{}","fields":{{}}}}}}]}}"#,
                rid(id)
            );
            Message::Text(text.into())
        };
        *ws.wal.faults().room.lock() = Some(20);
        socket.send(write("1", "")).await.unwrap();
        while *ws.wal.faults().room.lock() != Some(0) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        *ws.wal.faults().room.lock() = None;
        // On its way before the client reads of the close. One with an `id` does not commit either.
        socket.send(write("2", r#","id":2"#)).await.unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(5), socket.next()).await;
        let Message::Close(Some(close)) = frame.unwrap().unwrap().unwrap() else {
            panic!("not closed")
        };
        assert_eq!(u16::from(close.code), 1012);
        while let Some(Ok(_)) = socket.next().await {}
        ws.commit(put("3")).await.unwrap();
        assert_eq!(rows(&ws).unwrap(), 1);
        server.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_workspace_that_compacts_from_the_first_segment_on_comes_to_rest() {
        let root = temp("l0-one");
        let opts = Options { compact_l0: 1, ..Options::default() };
        let ws = Workspace::open(&root, schema(), opts).unwrap();
        for id in ["1", "2"] {
            ws.commit(put(id)).await.unwrap();
            ws.wake_jobs(true);
            let until = Instant::now() + Duration::from_secs(5);
            while !ws.jobs.lock().idle {
                assert!(Instant::now() < until, "the jobs never end");
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        assert_eq!(ws.engine.read().manifest().segments.len(), 1);
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The disk takes as long as it wants over a flush: that is no wait for others.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commits_and_reads_go_on_while_a_job_syncs() {
        let root = temp("slow-job");
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        ws.commit(put("1")).await.unwrap();
        let held = ws.wal.faults().hold_jobs.lock();
        let flush = {
            let ws = ws.clone();
            std::thread::spawn(move || ws.flush())
        };
        while ws.engine.read().job_kind().is_none() {
            std::thread::yield_now();
        }
        for id in ["2", "3", "4"] {
            let commit = ws.commit(put(id));
            let done = tokio::time::timeout(Duration::from_secs(5), commit).await;
            done.expect("not held up").unwrap();
            assert_eq!(rows(&ws).unwrap().to_string(), id);
        }
        assert!(!flush.is_finished());
        drop(held);
        flush.join().unwrap().unwrap();
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_flush_loses_nothing_whichever_of_its_syncs_fails() {
        let root = temp("job-sync");
        let mut failed = 0;
        for at in 1..8 {
            let _ = std::fs::remove_dir_all(&root);
            let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
            ws.commit(put("1")).await.unwrap();
            ws.flush().unwrap();
            ws.commit(put("2")).await.unwrap();
            ws.wal.faults().job_sync.store(at, Ordering::SeqCst);
            failed += usize::from(ws.flush().is_err());
            ws.wal.faults().job_sync.store(0, Ordering::SeqCst);
            // Its objects may not be on the disk: no later step may publish it.
            assert!(ws.engine.read().job_kind().is_none(), "{at}");
            ws.settle().unwrap();
            // As a crash finds it: what the log lost, a manifest has.
            let copy = temp("job-sync-copy");
            let run = std::process::Command::new("cp").arg("-r").args([&root, &copy]).status();
            assert!(run.unwrap().success());
            let after = Workspace::open(&copy, schema(), Options::default()).unwrap();
            assert_eq!(rows(&after).unwrap(), 2, "{at}");
            after.close();
            ws.commit(put("3")).await.unwrap();
            ws.flush().unwrap();
            ws.close();
            let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
            assert_eq!(rows(&ws).unwrap(), 3, "{at}");
            ws.close();
            let _ = std::fs::remove_dir_all(&copy);
        }
        assert!(failed >= 3, "{failed}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn reads_wait_for_the_sync_of_what_they_saw() {
        use crate::http;
        let root = temp("reads");
        let ws = Workspace::open(&root, schema(), Options::default()).unwrap();
        ws.commit(put("1")).await.unwrap();
        let held = ws.wal.faults().hold.lock();
        let commit = {
            let ws = ws.clone();
            tokio::spawn(async move { ws.commit(put("2")).await })
        };
        while ws.head_seq() < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let spec = |text: &str| crate::value::parse_json(text.as_bytes()).unwrap();
        let query = spec(r#"{"model":"M"}"#);
        let count = spec(
            r#"{"spec":{"model":"M","aggregate":{"measures":[{"name":"n","kind":"countAll"}]}}}"#,
        );
        let read = |kind: &'static str| {
            let body = if kind == "aggregate" { &count } else { &query };
            let ws = &ws;
            async move { http::read(ws, kind, body, &[]).await.map(|_| ()) }
        };
        let point = |id: &'static str| {
            let ws = &ws;
            async move { http::partial(ws, "M", "id", &rid(id), None, None, &[]).await }
        };
        let soon = Duration::from_millis(20);
        // A row that has not changed since is the same at the durable head.
        let (_, head) = tokio::time::timeout(soon, point("1"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head, 1);
        let all = http::bootstrap(&ws, Some(vec!["M".into()]), &[], false, 1);
        tokio::time::timeout(soon, all).await.unwrap_err();
        for id in ["2", "3"] {
            assert!(tokio::time::timeout(soon, point(id)).await.is_err(), "{id}");
        }
        for kind in ["query", "aggregate", "explain"] {
            assert!(
                tokio::time::timeout(soon, read(kind)).await.is_err(),
                "{kind}"
            );
        }
        assert_eq!(ws.delta(0, &[], 0).unwrap().head_seq, 1);
        drop(held);
        for kind in ["query", "aggregate", "explain"] {
            read(kind).await.unwrap();
        }
        assert_eq!(point("2").await.unwrap().1, 2);
        commit.await.unwrap().unwrap();

        // One that will not be synced is told so.
        let held = ws.wal.faults().hold.lock();
        ws.wal.faults().sync.store(true, Ordering::SeqCst);
        let commit = {
            let ws = ws.clone();
            tokio::spawn(async move { ws.commit(put("4")).await })
        };
        while ws.head_seq() < 3 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let waiting = read("query");
        tokio::pin!(waiting);
        tokio::time::timeout(soon, &mut waiting).await.unwrap_err();
        drop(held);
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap_err();
        commit.await.unwrap().unwrap_err();
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// With one thread for requests, a read of another workspace is served
    /// while one waits, or scans.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_workspace_that_waits_does_not_hold_up_another() {
        use crate::http;
        let root = temp("apart");
        let open =
            |id: &str| Workspace::open(&root.join(id), schema(), Options::default()).unwrap();
        let (a, b) = (open("a"), open("b"));
        for scan in [false, true] {
            let held = a.engine.write();
            let waiting = {
                let a = a.clone();
                tokio::spawn(async move {
                    if scan {
                        let all = http::bootstrap(&a, Some(vec!["M".into()]), &[], false, 1);
                        all.await.unwrap();
                    } else {
                        http::partial(&a, "M", "id", "1", None, None, &[])
                            .await
                            .unwrap();
                    }
                })
            };
            std::thread::sleep(Duration::from_millis(20));
            // Waited for outside the runtime, whose timer may be stuck as well.
            let (tx, rx) = mpsc::channel();
            let b = b.clone();
            tokio::spawn(async move {
                let read = http::partial(&b, "M", "id", "1", None, None, &[]).await;
                tx.send(read.is_ok()).unwrap();
            });
            let served = rx.recv_timeout(Duration::from_secs(2));
            let waits = !waiting.is_finished();
            drop(held);
            assert_eq!((served, waits), (Ok(true), true), "{scan}");
            waiting.await.unwrap();
        }
        a.close();
        b.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A client that does not wait for answers is read no further while many
    /// of its mutations are without one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_socket_with_many_unanswered_mutations_is_not_read() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;
        let root = temp("asked");
        let server = crate::Server::new(root.clone(), schema(), Options::default());
        let (addr, _task) = crate::start(server.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let ws = server.workspace("default").unwrap();
        let held = ws.wal.faults().hold.lock();
        let url = format!("ws://{addr}/sync/ws?user=u&groups=a");
        let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        // Each mutation under way holds the workspace.
        let idle = Arc::strong_count(&ws);
        let under_way = || Arc::strong_count(&ws) - idle;
        for i in 0..200 {
            let text = format!(
                r#"{{"type":"mutate","id":{i},"mutations":[{{"clientEventId":"c{i}","op":{{"op":"put","model":"M","id":"{}","fields":{{}}}}}}]}}"#,
                rid(&i.to_string())
            );
            socket.send(Message::Text(text.into())).await.unwrap();
        }
        let read = async {
            while under_way() < crate::ws::MOST_ASKED {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let all = tokio::time::timeout(Duration::from_secs(10), read).await;
        assert!(all.is_ok(), "{}", under_way());
        // It would read on now, if it did.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(under_way(), crate::ws::MOST_ASKED);
        drop(held);
        let mut answers = 0;
        while answers < 200 {
            let frame = tokio::time::timeout(Duration::from_secs(5), socket.next()).await;
            let text = frame.unwrap().unwrap().unwrap().into_text().unwrap();
            answers += usize::from(text.contains(r#""type":"result""#));
        }
        assert_eq!(ws.head_seq(), 200);
        server.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Writes of one socket commit in the order they came, though each waits for its own answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn the_writes_of_a_socket_commit_in_their_order() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;
        let root = temp("order");
        let server = crate::Server::new(root.clone(), schema(), Options::default());
        let (addr, _task) = crate::start(server.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let ws = server.workspace("default").unwrap();
        let url = format!("ws://{addr}/sync/ws?user=u&groups=a");
        let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let sent: Vec<String> = (0..50).map(|i| format!("c{i}")).collect();
        for id in &sent {
            let text = format!(
                r#"{{"type":"mutate","id":"{id}","mutations":[{{"clientEventId":"{id}","op":{{"op":"put","model":"M","id":"{}","fields":{{}}}}}}]}}"#,
                rid("1")
            );
            socket.feed(Message::Text(text.into())).await.unwrap();
        }
        socket.flush().await.unwrap();
        let mut answers = 0;
        while answers < sent.len() {
            let frame = tokio::time::timeout(Duration::from_secs(5), socket.next()).await;
            let text = frame.unwrap().unwrap().unwrap().into_text().unwrap();
            answers += usize::from(text.contains(r#""type":"result""#));
        }
        let events = ws.delta(0, &[], 100).unwrap().events;
        let committed: Vec<String> = events
            .iter()
            .filter_map(|e| e.event.client_event_id.clone())
            .collect();
        assert_eq!(committed, sent);
        server.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A commit that comes while the server stops is refused, and is no storage error to report.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_commit_during_shutdown_is_refused_without_a_report() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let root = temp("closed");
        let server = crate::Server::new(root.clone(), schema(), Options::default());
        let (addr, _task) = crate::start(server.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        server.workspace("default").unwrap().close();
        let body = format!(
            r#"{{"mutations":[{{"clientEventId":"c","op":{{"op":"put","model":"M","id":"{}","fields":{{}}}}}}]}}"#,
            rid("1")
        );
        let head = "POST /sync/mutate?user=u HTTP/1.1\r\nhost: x\r\nconnection: close";
        let request = format!("{head}\r\ncontent-length: {}\r\n\r\n{body}", body.len());
        let mut conn = tokio::net::TcpStream::connect(addr).await.unwrap();
        conn.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        conn.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 500"), "{answer}");
        let last = crate::http::REPORTED.lock();
        assert!(last.as_ref().is_none_or(|(text, _)| text != CLOSED));
        drop(last);
        server.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A workspace that takes long to open, here because its manifest is a pipe
    /// that nobody writes to, does not hold up those that are open.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn opening_a_workspace_does_not_hold_up_others() {
        let root = temp("opening");
        let server = crate::Server::new(root.clone(), schema(), Options::default());
        server.workspace("open").unwrap();
        std::fs::create_dir_all(root.join("ws-slow")).unwrap();
        let pipe = root.join("ws-slow/manifest.json");
        let made = std::process::Command::new("mkfifo").arg(&pipe).status();
        assert!(made.unwrap().success());
        let opening = {
            let server = server.clone();
            tokio::spawn(async move { server.workspace("slow").is_ok() })
        };
        std::thread::sleep(Duration::from_millis(50));
        let (tx, rx) = mpsc::channel();
        {
            let server = server.clone();
            tokio::spawn(async move { tx.send(server.workspace("open").is_ok()).unwrap() });
        }
        let served = rx.recv_timeout(Duration::from_secs(2));
        let manifest = serde_json::to_vec(&syncbase_core::Manifest::default()).unwrap();
        std::fs::write(&pipe, manifest).unwrap();
        assert_eq!(served, Ok(true));
        assert!(opening.await.unwrap());
        server.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The ids of commits outlive the WAL, also if a crash comes between the
    /// flush and the ids, or between those and the end of the WAL files.
    #[tokio::test]
    async fn a_commit_repeated_after_a_flush_and_a_restart_is_acknowledged() {
        let root = temp("repeat");
        let open = || Workspace::open(&root, schema(), Options::default()).unwrap();
        let logs = || std::fs::read_dir(root.join("wal")).unwrap().count();
        async fn known(ws: &Workspace, ids: &[&str]) {
            for id in ids {
                let out = ws.commit(put(id)).await.unwrap();
                assert_eq!(out.acked_client_event_ids, [format!("c{id}")]);
                assert!(out.events.is_empty());
            }
        }
        let ws = open();
        ws.commit(put("1")).await.unwrap();
        ws.commit(put("2")).await.unwrap();
        // The ids cannot be saved: the flush is there, and the WAL stays.
        std::fs::write(root.join("ids"), "").unwrap();
        ws.flush().unwrap_err();
        assert_eq!((ws.engine.read().manifest().flushed_seq, logs()), (2, 1));
        ws.close();
        std::fs::remove_file(root.join("ids")).unwrap();

        let ws = open();
        known(&ws, &["1", "2"]).await;
        ws.commit(put("3")).await.unwrap();
        let old_logs: Vec<_> = std::fs::read_dir(root.join("wal"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .map(|p| (p.clone(), std::fs::read(p).unwrap()))
            .collect();
        ws.flush().unwrap();
        assert_eq!(logs(), 0);
        ws.close();
        let ws = open();
        known(&ws, &["1", "2", "3"]).await;
        ws.close();

        // As after a crash before the WAL files were deleted.
        for (path, bytes) in old_logs {
            std::fs::write(path, bytes).unwrap();
        }
        let ws = open();
        known(&ws, &["1", "2", "3"]).await;
        ws.commit(put("4")).await.unwrap();
        ws.flush().unwrap();
        ws.close();
        let ws = open();
        known(&ws, &["1", "2", "3", "4"]).await;
        assert_eq!(ws.head_seq(), 4);

        // The ids that could not be saved go with those of the next flush.
        let (ids, away) = (root.join("ids"), root.join("away"));
        std::fs::rename(&ids, &away).unwrap();
        std::fs::write(&ids, "").unwrap();
        ws.commit(put("5")).await.unwrap();
        ws.flush().unwrap_err();
        std::fs::remove_file(&ids).unwrap();
        std::fs::rename(&away, &ids).unwrap();
        ws.commit(put("6")).await.unwrap();
        ws.flush().unwrap();
        ws.close();
        let ws = open();
        known(&ws, &["1", "2", "3", "4", "5", "6"]).await;
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }
}
