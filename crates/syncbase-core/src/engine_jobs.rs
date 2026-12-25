//! Resumable background jobs of the engine (RFC 0004 section 10.3).
//!
//! A flush of the memtable, a memtable checkpoint, a row compaction, an
//! index run merge and an eviction each run as a [`Job`] that advances in
//! steps of a bounded amount of work ([`StepBudget`]). Between steps the
//! engine serves every read and accepts every write. The rules:
//!
//! - **One job at a time.** A job's inputs are immutable while it runs: a
//!   flush reads the *frozen* memtable (writes go to a fresh active one), a
//!   compaction and an eviction read row segments, an index merge reads
//!   index files, and only jobs replace segments or index files. A
//!   checkpoint reads the live memtable and keeps the version of every row
//!   it has not written yet when that row changes ([`CheckpointJob::capture`]).
//!   So no job has to rebase over writes that land meanwhile: those go to
//!   the active memtable and the log (WAL, replay records), which the job's
//!   publication keeps.
//! - **Nothing is visible before the publication.** Steps write new objects
//!   only; one manifest save publishes the job, after which the in-memory
//!   swap cannot fail. Reads between steps see the state as if the job had
//!   not started; after the publishing step, as if it had run at that
//!   point. An eviction is linearized at its publication: a row of its keys
//!   written meanwhile is evicted too.
//! - **Crashes.** A job interrupted at any step leaves objects no manifest
//!   names; [`SyncbaseEngine::open`] deletes them ([`SyncbaseEngine::sweep_orphans`]).
//!   An abandoned flush keeps its frozen memtable, and the next job is a
//!   flush of it.
//! - **One implementation.** The synchronous entry points
//!   (`flush_l0`, `compact_all`, `evict_rows`, `checkpoint_memtable`) run the
//!   same job to completion.

use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};
use std::ops::Bound;

use super::*;
use crate::compaction::compact_crdt_fields;
use crate::index::maintain::{extend_delete_sets, DocFileWriter, ListPace};
use crate::index::{IndexMergeJob, MergeStep};
use crate::index::runs::{add_dead, pick_run_job, runs_after_job, RunJob, INDEX_FAN_IN};
use crate::index::server::job_merge_spec;
use crate::index::{IndexFileMeta, IndexFooter};
use crate::query::ast::QuerySpec;
use crate::layer::LayerGarbage;
use crate::value::RowBytes;
use crate::query::index_exec::{BlockRequest, FooterCache, ListWarm};
use crate::segment::{SegmentCursor, SegmentWriter};

/// Read-ahead window of the engine's index merges: small enough that one
/// merge step stays within a step budget (the server's default is 256 KB).
const ENGINE_MERGE_READ_AHEAD: u64 = 32 * 1024;
/// What [`SyncbaseEngine::reclaim_step`] counts for dropping one replaced
/// segment: more than a host's step asks for, so a step drops at most one.
const SEGMENT_RELEASE_UNITS: usize = 1 << 16;
/// Output bytes after which one index merge round pauses.
const ENGINE_MERGE_STEP_BYTES: usize = 16 * 1024;
/// Rows per output segment of a compaction (about 3 MB of linear issues): the
/// outputs cover disjoint key ranges, and no output buffer grows past a few
/// megabytes (RFC 0004 section 10.10).
pub(crate) const COMPACT_SEGMENT_ROWS: usize = 8_192;

/// How much a job step may do: a number of work units (about one row, one
/// posting list or one merge round each) and, for a host, a clock that says
/// when the step's time is up. A step always makes progress (at least one
/// unit) before it checks.
pub struct StepBudget<'c> {
    units: u64,
    expired: Option<&'c dyn Fn() -> bool>,
    since_check: u32,
    /// Whether the step did anything yet ([`Self::check`]).
    used: bool,
}

impl StepBudget<'static> {
    /// At most `n` units.
    pub fn units(n: u64) -> Self {
        Self {
            units: n.max(1),
            expired: None,
            since_check: 0,
            used: false,
        }
    }

    /// Run to completion.
    pub fn unlimited() -> Self {
        Self::units(u64::MAX)
    }
}

impl<'c> StepBudget<'c> {
    /// Until `expired()` returns true (checked every few units).
    pub fn timed(expired: &'c dyn Fn() -> bool) -> Self {
        Self {
            units: u64::MAX,
            expired: Some(expired),
            since_check: 0,
            used: false,
        }
    }

    /// Spend `n` units; `false` when the step should stop.
    pub fn spend(&mut self, n: u64) -> bool {
        self.used = true;
        self.units = self.units.saturating_sub(n);
        if self.units == 0 {
            return false;
        }
        if let Some(expired) = self.expired {
            self.since_check += n.min(u64::from(u32::MAX)) as u32;
            if self.since_check >= 8 {
                self.since_check = 0;
                return !expired();
            }
        }
        true
    }

    /// Spend one unit and, for a timed budget, look at the clock now: at a
    /// phase boundary before fixed work (sealing a file, publishing). The
    /// first call of a step that did nothing yet passes, so the work after
    /// it always runs in some step.
    pub fn check(&mut self) -> bool {
        if !std::mem::replace(&mut self.used, true) {
            return true;
        }
        self.units = self.units.saturating_sub(1);
        if self.units == 0 {
            return false;
        }
        self.since_check = 0;
        self.expired.is_none_or(|expired| !expired())
    }

    /// Before a fixed unit that may take about a whole budget (finishing an
    /// index file, sealing a segment, publishing): with a timed budget it
    /// runs only at the start of a step, never after other work of the same
    /// step, so a step is one such unit or a budget of small ones, not both
    /// (RFC 0004 section 10.8: a flush's last step sealed and published after
    /// a budget of lists, 6 ms in WASM). Without a clock it is
    /// [`Self::check`].
    pub fn alone(&mut self) -> bool {
        if self.expired.is_none() {
            return self.check();
        }
        if std::mem::replace(&mut self.used, true) {
            return false;
        }
        self.units = self.units.saturating_sub(1);
        self.since_check = 0;
        true
    }

    /// Whether the budget is used up (without spending).
    pub fn exhausted(&self) -> bool {
        self.units == 0 || self.expired.is_some_and(|e| e())
    }
}

/// A job to start ([`SyncbaseEngine::start_job`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobRequest {
    /// Write the memtable to an L0 segment and a tier-0 index run.
    Flush,
    /// Fold the replay log into one checkpoint of the memtable.
    Checkpoint,
    /// Merge the row segments of the newest schema version into one.
    Compact { tombstone_watermark: u64 },
    /// One step of the index run policy (`force`: every run into one).
    IndexMerge { force: bool },
    /// Remove rows from confirmed state and every overlay; with
    /// `allowed_groups`, also drop pending writes that assign a group
    /// outside them (a purge).
    Evict {
        keys: BTreeSet<RowKey>,
        allowed_groups: Option<BTreeSet<String>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum JobKind {
    Flush,
    Checkpoint,
    Compact,
    IndexMerge,
    Evict,
}

impl JobKind {
    pub fn name(self) -> &'static str {
        match self {
            JobKind::Flush => "flush",
            JobKind::Checkpoint => "checkpoint",
            JobKind::Compact => "compact",
            JobKind::IndexMerge => "indexMerge",
            JobKind::Evict => "evict",
        }
    }
}

/// What a finished job published.
#[derive(Debug, Clone)]
pub struct JobDone {
    pub kind: JobKind,
    /// Rows whose state changed in some view (evictions only).
    pub affected: Vec<AffectedRow>,
    /// The segment a flush or compaction wrote.
    pub segment: Option<SegmentMeta>,
}

/// Outcome of [`SyncbaseEngine::step_job`].
#[derive(Debug, Clone)]
pub enum JobStep {
    /// No job is running.
    Idle,
    /// The job needs more steps.
    Running(JobKind),
    /// The job published (this step) and is gone.
    Done(Box<JobDone>),
}

/// The memtable a flush is writing.
pub(super) struct Frozen {
    pub(super) layer: MemLayer,
    /// Flushed bases of its rows (moved out of the engine's).
    pub(super) bases: FlushedBases,
    /// Head when it froze: the flush covers the log up to here.
    pub(super) head: u64,
    /// Replay records it covers (a prefix of `manifest.replay`).
    pub(super) replay_records: usize,
    /// `replay_logged` when it froze.
    pub(super) logged: usize,
    /// Keys written in the active memtable over one of its rows: their
    /// flushed base becomes the frozen row when the flush publishes.
    pub(super) rewritten: BTreeSet<RowKey>,
}

pub(super) enum Job {
    Flush(FlushJob),
    Checkpoint(CheckpointJob),
    Compact(CompactJob),
    IndexMerge(MergeJob),
    Evict(EvictJob),
}

impl Job {
    fn kind(&self) -> JobKind {
        match self {
            Job::Flush(_) => JobKind::Flush,
            Job::Checkpoint(_) => JobKind::Checkpoint,
            Job::Compact(_) => JobKind::Compact,
            Job::IndexMerge(_) => JobKind::IndexMerge,
            Job::Evict(_) => JobKind::Evict,
        }
    }

    /// Objects the job wrote that no manifest names yet.
    fn written(&self) -> &[String] {
        match self {
            Job::Flush(j) => &j.written,
            Job::Checkpoint(j) => &j.written,
            Job::Compact(j) => &j.written,
            Job::IndexMerge(j) => &j.written,
            Job::Evict(j) => &j.written,
        }
    }
}

/// Memory a finished job hands back, released a chunk per step.
pub(super) enum Garbage {
    Layer(LayerGarbage),
    Bases(BTreeMap<RowKey, (FlushedBase, BTreeMap<String, u32>)>),
    /// Segments a published job replaced, to delete one per step (an
    /// object of a 50k-row segment is tens of MB); their footers and cached
    /// blocks follow as `Footer` and `CachedBlocks`. The manifest no longer
    /// names them, so a crash first leaves orphans that `sweep_orphans`
    /// deletes.
    Segments(Vec<String>),
    /// Block entries of a dropped segment's footer.
    Footer(Vec<crate::segment::DataBlockEntry>),
    /// Decoded blocks of a dropped segment in the block cache.
    CachedBlocks(String),
    /// Document ids of a published flush's rows (50,000 of them, freed with
    /// the job, made the publishing step 4 ms in WASM: RFC 0004 section 10.8).
    Ids(std::collections::hash_map::IntoIter<RowKey, u64>),
}

impl Garbage {
    fn release(&mut self, max: usize) -> bool {
        match self {
            Garbage::Layer(g) => g.release(max),
            Garbage::Footer(blocks) => {
                blocks.truncate(blocks.len().saturating_sub(max / 4 + 1));
                blocks.is_empty()
            }
            Garbage::Segments(_) | Garbage::CachedBlocks(_) => unreachable!("released by the engine"),
            Garbage::Ids(it) => it.by_ref().take(max.max(1)).count() == 0 || it.len() == 0,
            Garbage::Bases(m) => {
                for _ in 0..max {
                    if m.pop_first().is_none() {
                        return true;
                    }
                }
                m.is_empty()
            }
        }
    }
}

pub(super) enum FlushPhase {
    Rows,
    File,
    Seal,
    /// Decoded blocks of the new segment for the rows tabs show
    /// ([`SyncbaseEngine::warm_job_keys`]) go into the block cache.
    Warm,
    /// Lists of the new index file that queries tabs run read
    /// ([`SyncbaseEngine::warm_job_specs`]) go into the list cache.
    Lists,
    Publish,
}

pub(super) struct FlushJob {
    seg_id: String,
    index_id: String,
    phase: FlushPhase,
    /// Last frozen row written.
    cursor: Option<RowKey>,
    changes: DocChanges<'static>,
    /// Document id of every written live row.
    ids: HashMap<RowKey, u64>,
    writer: Option<SegmentWriter>,
    file: Option<DocFileWriter>,
    written: Vec<String>,
    segment: Option<(SegmentMeta, SegmentFooter)>,
    index_file: Option<IndexFileMeta>,
    /// Rows to keep warm (sorted), and how far the warm phase got.
    warm: Vec<RowKey>,
    warm_at: usize,
    /// Queries whose lists of the new index file to decode before the publish, the file's
    /// footer, and the lists left (planned when the lists phase starts).
    warm_specs: Vec<(QuerySpec, Option<SyncFilter>)>,
    index_footer: Option<Arc<IndexFooter>>,
    lists: Option<Vec<ListWarm>>,
}

pub(super) struct CheckpointJob {
    head: u64,
    records: usize,
    logged: usize,
    object: String,
    /// Last row written; rows after it are still to write.
    cursor: Option<RowKey>,
    walked: bool,
    body: BinWriter,
    count: u32,
    /// Rows changed before the walk reached them: their encoded version
    /// as of the start (`None`: not in the memtable then).
    captured: BTreeMap<RowKey, Option<Vec<u8>>>,
    written: Vec<String>,
}

impl CheckpointJob {
    /// Keep `key`'s version as of the start before it changes, unless the
    /// walk already wrote it.
    pub(super) fn capture(&mut self, key: &RowKey, memtable: &MemLayer) {
        if self.walked
            || self.cursor.as_ref().is_some_and(|c| key <= c)
            || self.captured.contains_key(key)
        {
            return;
        }
        let pre = memtable.get(key).map(|row| {
            let mut w = BinWriter::new();
            key.encode(&mut w);
            w.write_raw(row.as_bytes());
            w.into_bytes()
        });
        self.captured.insert(key.clone(), pre);
    }
}

/// One input row of a compaction's k-way merge.
struct HeapItem {
    key: RowKey,
    row: RowState,
    doc_id: Option<u64>,
    input: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.input == other.input
    }
}
impl Eq for HeapItem {}
impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Min-heap by key, then input.
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.input.cmp(&self.input))
    }
}

pub(super) struct CompactJob {
    out_id: String,
    /// Schema version of the outputs.
    schema_version: u32,
    /// Finished outputs, in key order (disjoint ranges).
    outputs: Vec<(SegmentMeta, SegmentFooter)>,
    remove_ids: Vec<String>,
    watermark: u64,
    cursors: Vec<SegmentCursor>,
    heap: BinaryHeap<HeapItem>,
    primed: bool,
    writer: Option<SegmentWriter>,
    segment: Option<(SegmentMeta, SegmentFooter)>,
    written: Vec<String>,
}

pub(super) struct MergeJob {
    run_job: RunJob,
    merge: IndexMergeJob,
    supplied: Vec<(BlockRequest, Vec<u8>)>,
    outputs: Vec<IndexFileMeta>,
    merged: bool,
    deleted: Option<DeleteSets>,
    written: Vec<String>,
}

/// A segment an eviction is rewriting.
struct EvictSeg {
    id: String,
    level: u8,
    cursor: SegmentCursor,
    writer: SegmentWriter,
    hit: bool,
}

pub(super) enum EvictPhase {
    Scan,
    Removals,
    /// Writing the delete-only index file.
    File,
    /// Blocks of the rewritten segments that hold rows tabs show
    /// ([`SyncbaseEngine::warm_job_keys`]) go into the block cache.
    Warm,
    Publish,
}

pub(super) struct EvictJob {
    keys: BTreeSet<RowKey>,
    replacement: Option<Vec<(RowKey, RowState)>>,
    cursors: Option<(u64, BTreeMap<String, u64>)>,
    /// `replacement` is a bootstrap, which covers this.
    coverage: Option<Coverage>,
    allowed_groups: Option<BTreeSet<String>>,
    phase: EvictPhase,
    /// Segments still to scan (key range and Bloom filter admit a key).
    todo: Vec<String>,
    cur: Option<EvictSeg>,
    /// Segments with an evicted row and their rewrite (`None`: nothing kept).
    rewritten: Vec<(String, Option<(SegmentMeta, SegmentFooter)>)>,
    /// Flushed state and document id of every evicted row.
    evicted: BTreeMap<RowKey, (RowState, Option<u64>)>,
    removal_cursor: Option<RowKey>,
    changes: DocChanges<'static>,
    file: Option<DocFileWriter>,
    index_file: Option<IndexFileMeta>,
    touched: BTreeSet<RowKey>,
    gen: u64,
    written: Vec<String>,
    /// Rows to keep warm (sorted), then the blocks that hold them: (index in
    /// `rewritten`, block index), loaded one per unit.
    warm: Vec<RowKey>,
    warm_blocks: Option<Vec<(usize, usize)>>,
}

/// Evicted rows from the removal cursor on.
type EvictedRows<'a> = Box<dyn Iterator<Item = (&'a RowKey, &'a (RowState, Option<u64>))> + 'a>;

/// Keys of every object `manifest` names: segments, replay records and index
/// files.
pub(super) fn named_objects(manifest: &Manifest) -> BTreeSet<String> {
    let mut named: BTreeSet<String> = manifest.segments.iter().map(|s| s.id.clone()).collect();
    named.extend(manifest.replay.iter().map(|r| r.object.clone()));
    named.extend(manifest.index.files().map(|f| index_object_key(&f.id)));
    named
}

impl<O: ObjectStore, W: WalStore> SyncbaseEngine<O, W> {
    /// Leave due jobs to the caller (`true`, an engine host that steps them
    /// between other work) instead of running them to completion inside the
    /// write that made them due (`false`, the default: native callers, the
    /// server's sequencer, FFI). Either way the same jobs run.
    pub fn set_defer_jobs(&mut self, defer: bool) {
        self.defer_jobs = defer;
    }

    /// The running job's phase (`flush.rows`, `evict.publish`, ...): diagnostics of step
    /// lengths (`examples/job_steps.rs`, the host's trace).
    pub fn job_phase(&self) -> Option<&'static str> {
        Some(match self.job.as_ref()? {
            Job::Flush(j) => match j.phase {
                FlushPhase::Rows => "flush.rows",
                FlushPhase::File => "flush.file",
                FlushPhase::Seal => "flush.seal",
                FlushPhase::Warm => "flush.warm",
                FlushPhase::Lists => "flush.lists",
                FlushPhase::Publish => "flush.publish",
            },
            Job::Checkpoint(_) => "checkpoint",
            Job::Compact(_) => "compact",
            Job::IndexMerge(_) => "index_merge",
            Job::Evict(j) => match j.phase {
                EvictPhase::Scan => "evict.scan",
                EvictPhase::Removals => "evict.removals",
                EvictPhase::File => "evict.file",
                EvictPhase::Warm => "evict.warm",
                EvictPhase::Publish => "evict.publish",
            },
        })
    }

    /// The running job.
    pub fn job_kind(&self) -> Option<JobKind> {
        self.job.as_ref().map(Job::kind)
    }

    /// Rows of the active memtable (a host's back-pressure measure).
    pub fn memtable_len(&self) -> usize {
        self.memtable.len()
    }

    /// Whether a flush job froze a memtable that is not published yet.
    pub fn has_frozen_memtable(&self) -> bool {
        self.frozen.is_some()
    }

    /// The job the engine wants next, when none runs: a flush of a frozen
    /// memtable, a follow-up (the forced index merge after a compaction), an
    /// index run merge the policy finds due, or a checkpoint of a replay log
    /// that outgrew the memtable. Flushes on a schedule, compactions and
    /// evictions are the host's decision.
    pub fn due_job(&self) -> Option<JobRequest> {
        if self.job.is_some() {
            return None;
        }
        if self.frozen.is_some() {
            return Some(JobRequest::Flush);
        }
        if let Some(f) = &self.followup {
            return Some(f.clone());
        }
        if pick_run_job(&self.manifest.index.runs, INDEX_FAN_IN, false).is_some() {
            return Some(JobRequest::IndexMerge { force: false });
        }
        if self.replay_logged > 2 * self.memtable.len() + CHECKPOINT_SLACK {
            return Some(JobRequest::Checkpoint);
        }
        None
    }

    /// Start a job. `Ok(false)` when there is nothing to do; an error when a
    /// job runs already, or (anything but a flush) while a frozen memtable
    /// waits for its flush.
    pub fn start_job(&mut self, req: JobRequest) -> Result<bool> {
        self.finish_replay()?;
        if let Some(j) = &self.job {
            return Err(Error::Validation(format!(
                "a {} job is running: one job at a time",
                j.kind().name()
            )));
        }
        if self.frozen.is_some() && req != JobRequest::Flush {
            return Err(Error::Validation(
                "a frozen memtable waits for its flush: run the flush job first".into(),
            ));
        }
        if self.followup.as_ref() == Some(&req) {
            self.followup = None;
        }
        let job = match req {
            JobRequest::Flush => self.start_flush(),
            JobRequest::Checkpoint => self.start_checkpoint(),
            JobRequest::Compact {
                tombstone_watermark,
            } => self.start_compact(tombstone_watermark)?,
            JobRequest::IndexMerge { force } => self.start_merge(force)?,
            JobRequest::Evict {
                keys,
                allowed_groups,
            } => self.start_evict(keys, allowed_groups)?,
        };
        let started = job.is_some();
        self.job = job;
        Ok(started)
    }

    /// Advance the running job by one step of at most `budget`.
    pub fn step_job(&mut self, budget: &mut StepBudget<'_>) -> Result<JobStep> {
        self.step_job_with(budget, None)
    }

    /// [`Self::step_job`] with the CRDT merger a compaction uses (default:
    /// [`BuiltInCrdtMerger`]).
    pub fn step_job_with(
        &mut self,
        budget: &mut StepBudget<'_>,
        merger: Option<&dyn CrdtMerger>,
    ) -> Result<JobStep> {
        let Some(mut job) = self.job.take() else {
            return Ok(JobStep::Idle);
        };
        let kind = job.kind();
        let res = match &mut job {
            Job::Flush(j) => self.step_flush(j, budget),
            Job::Checkpoint(j) => self.step_checkpoint(j, budget),
            Job::Compact(j) => self.step_compact(j, budget, merger),
            Job::IndexMerge(j) => self.step_merge(j, budget),
            Job::Evict(j) => self.step_evict(j, budget),
        };
        match res {
            Ok(Some(done)) => {
                self.discard(job);
                Ok(JobStep::Done(Box::new(done)))
            }
            Ok(None) => {
                self.job = Some(job);
                Ok(JobStep::Running(kind))
            }
            Err(e) => {
                self.discard(job);
                Err(e)
            }
        }
    }

    /// Drop the running job and delete what it wrote. A flush keeps its
    /// frozen memtable (the next flush writes it).
    pub fn abandon_job(&mut self) {
        if let Some(job) = self.job.take() {
            self.discard(job);
        }
    }

    /// Save the manifest that publishes a job, which names the objects in
    /// `written`. A save can report a failure and still have landed (a lost
    /// response): the objects the stored manifest names then stay, since a
    /// reopen needs them, and [`Self::discard`] deletes the others. A store
    /// that does not answer leaves them all to the sweep of the next open.
    fn save_job_manifest(&self, next: &Manifest, written: &mut Vec<String>) -> Result<()> {
        if let Err(e) = self.wal.save_manifest(next) {
            match self.wal.load_manifest() {
                Ok(stored) => {
                    let named = named_objects(&stored);
                    written.retain(|key| !named.contains(key));
                }
                Err(_) => written.clear(),
            }
            return Err(e);
        }
        written.clear();
        Ok(())
    }

    fn discard(&mut self, job: Job) {
        delete_objects(&self.objects, job.written());
    }

    /// Start `req` and step it to completion; `None` when it had nothing to
    /// do.
    pub fn run_job(
        &mut self,
        req: JobRequest,
        merger: Option<&dyn CrdtMerger>,
    ) -> Result<Option<JobDone>> {
        if !self.start_job(req)? {
            return Ok(None);
        }
        loop {
            if let JobStep::Done(d) = self.step_job_with(&mut StepBudget::unlimited(), merger)? {
                return Ok(Some(*d));
            }
        }
    }

    /// Run the running job, and the flush of a frozen memtable, to
    /// completion (before an operation that changes what jobs read).
    pub fn finish_jobs(&mut self) -> Result<()> {
        self.finish_replay()?;
        while self.job.is_some() {
            self.step_job(&mut StepBudget::unlimited())?;
        }
        if self.frozen.is_some() {
            self.run_job(JobRequest::Flush, None)?;
        }
        Ok(())
    }

    /// Without deferral, run every due job to completion.
    pub(super) fn run_due_jobs(&mut self) -> Result<()> {
        if self.defer_jobs {
            return Ok(());
        }
        while let Some(req) = self.due_job() {
            self.run_job(req, None)?;
        }
        self.reclaim_step(usize::MAX);
        Ok(())
    }

    /// Release memory finished jobs handed back and clean up postings of
    /// removed memtable rows, about `max` items; `true` when nothing is
    /// left.
    pub fn reclaim_step(&mut self, max: usize) -> bool {
        let mut left = max;
        while left > 0 {
            let Some(g) = self.garbage.last_mut() else {
                break;
            };
            match g {
                Garbage::Segments(ids) => {
                    let id = ids.pop();
                    if ids.is_empty() {
                        self.garbage.pop();
                    }
                    if let Some(id) = id {
                        let _ = self.objects.delete(&id);
                        if let Some(footer) = self.footer_cache.remove(&id) {
                            self.garbage.push(Garbage::Footer(footer.data_blocks));
                        }
                        self.garbage.push(Garbage::CachedBlocks(id));
                    }
                    // Deleting an object of a segment is a step's worth.
                    left = left.saturating_sub(SEGMENT_RELEASE_UNITS);
                    continue;
                }
                Garbage::CachedBlocks(id) => {
                    // A decoded block holds its rows: count each as 64 units.
                    let n = (left / 64).max(1);
                    if self.block_cache.forget_segment_some(id, n) {
                        self.garbage.pop();
                    }
                    left = left.saturating_sub(n * 64);
                    continue;
                }
                _ => {}
            }
            let chunk = left.min(4096);
            left -= chunk;
            if g.release(chunk) {
                self.garbage.pop();
            }
        }
        if left > 0 {
            let n = left.min(self.memtable.removed_pending());
            self.memtable.reclaim_removed(&self.schema, n);
        }
        self.garbage.is_empty() && self.memtable.removed_pending() == 0
    }

    /// Release a replaced segment that waits for it now, because a new one
    /// takes its id: a later [`Self::reclaim_step`] would delete the new
    /// object, and reads would find the old footer and blocks.
    pub(super) fn release_segment_id(&mut self, id: &str) {
        let mut waits = false;
        for g in &mut self.garbage {
            if let Garbage::Segments(ids) = g {
                let before = ids.len();
                ids.retain(|x| x != id);
                waits |= ids.len() < before;
            }
        }
        self.garbage.retain(|g| match g {
            Garbage::Segments(ids) => !ids.is_empty(),
            Garbage::CachedBlocks(x) => x != id,
            _ => true,
        });
        if waits {
            let _ = self.objects.delete(id);
        }
        self.forget_footer(id);
    }

    /// Objects of replaced segments still to delete
    /// ([`Self::reclaim_step`]); no manifest names them.
    pub fn objects_pending_release(&self) -> Vec<String> {
        self.garbage
            .iter()
            .flat_map(|g| match g {
                Garbage::Segments(ids) => ids.clone(),
                _ => Vec::new(),
            })
            .collect()
    }

    /// Delete engine-made objects no manifest names: what a job (or a
    /// write) interrupted before its manifest save left behind.
    pub(super) fn sweep_orphans(&mut self) {
        let named = named_objects(&self.manifest);
        let Ok(all) = self.objects.list_prefix("") else {
            return;
        };
        for key in all {
            let engine_made = ["seg-l0-", "seg-l1-", "seg-ev-", "seg-hyd-", "rep-", "index/idx-"]
                .iter()
                .any(|p| key.starts_with(p));
            if engine_made && !named.contains(&key) {
                let _ = self.objects.delete(&key);
            }
        }
    }

    /// The keys a running eviction removes when its next step publishes
    /// (a live table probes them first); `None` otherwise.
    pub fn job_publish_keys(&self) -> Option<&BTreeSet<RowKey>> {
        match &self.job {
            Some(Job::Evict(j)) if matches!(j.phase, EvictPhase::Publish) => Some(&j.keys),
            _ => None,
        }
    }

    fn reserve_numbers(&mut self, n: u64) -> u64 {
        let num = self.next_segment_num;
        self.next_segment_num += n;
        num
    }

    // -- flush ----------------------------------------------------------------

    fn start_flush(&mut self) -> Option<Job> {
        if self.frozen.is_none() {
            if self.memtable.is_empty() {
                return None;
            }
            let rows_only = self.memtable.rows_only();
            let layer = std::mem::take(&mut self.memtable);
            self.memtable.set_rows_only(rows_only, &self.schema);
            self.frozen = Some(Frozen {
                layer,
                bases: std::mem::take(&mut self.flushed_bases),
                head: self.manifest.head_seq,
                replay_records: self.manifest.replay.len(),
                logged: self.replay_logged,
                rewritten: BTreeSet::new(),
            });
        }
        let frozen = self.frozen.as_ref().expect("frozen");
        let head = frozen.head;
        let gen = self.manifest.generation + 1;
        let num = self.reserve_numbers(2);
        let seg_id = format!("seg-l0-{num:06}-g{gen}-s{head}");
        let writer = self.segment_builder(self.manifest.schema_version).writer(&seg_id, 0);
        let rows = self.frozen.as_ref().expect("frozen").layer.len();
        let mut changes = DocChanges::owned(&self.schema, &self.manifest.index)
            .with_block_transformer(self.block_transformer().clone());
        changes.reserve_rows(rows);
        Some(Job::Flush(FlushJob {
            seg_id,
            index_id: format!("idx-{:06}-g{gen}", num + 1),
            phase: FlushPhase::Rows,
            cursor: None,
            changes,
            ids: HashMap::with_capacity(rows),
            writer: Some(writer),
            file: None,
            written: Vec::new(),
            segment: None,
            index_file: None,
            warm: Vec::new(),
            warm_at: 0,
            warm_specs: Vec::new(),
            index_footer: None,
            lists: None,
        }))
    }

    /// Queries a running flush keeps warm when it publishes: the lists they read from the
    /// flush's new index file are decoded, a block per unit of its steps, into the list cache
    /// (RFC 0004 section 10.13: the first query after a 50k-row flush published decoded them
    /// in one call, 7 ms in WebAssembly). Takes effect when given before the lists phase.
    pub fn warm_job_specs(&mut self, specs: Vec<(QuerySpec, Option<SyncFilter>)>) {
        if let Some(Job::Flush(j)) = &mut self.job {
            if j.lists.is_none() {
                j.warm_specs = specs;
            }
        }
    }

    /// Rows a running flush keeps warm when it publishes: the decoded
    /// blocks of its segment that hold them go into the block cache, built
    /// from the frozen memtable (no decode), so the first reads of the rows
    /// tabs show after the publish are not cold (RFC 0004 sections 10.3 and
    /// 10.8: a re-run right after a flush published read its page from cold
    /// blocks, 5 to 6 ms in WASM). Keys the flush does not write are skipped.
    /// Takes effect when given before the flush seals its segment.
    ///
    /// An eviction does the same for the segments it rewrites (the rows it
    /// keeps), reading their blocks back before it publishes (a read right
    /// after an eviction published took up to 6 ms in WASM); given before its
    /// warm phase.
    pub fn warm_job_keys(&mut self, keys: impl IntoIterator<Item = RowKey>) {
        if let Some(Job::Evict(j)) = &mut self.job {
            if matches!(j.phase, EvictPhase::Warm | EvictPhase::Publish) {
                return;
            }
            let mut warm: Vec<RowKey> = keys.into_iter().filter(|k| !j.keys.contains(k)).collect();
            warm.sort();
            warm.dedup();
            j.warm = warm;
            return;
        }
        let Some(Job::Flush(j)) = &mut self.job else {
            return;
        };
        if !matches!(j.phase, FlushPhase::Rows | FlushPhase::File | FlushPhase::Seal) {
            return;
        }
        let Some(frozen) = self.frozen.as_ref() else {
            return;
        };
        let mut warm: Vec<RowKey> = keys.into_iter().filter(|k| frozen.layer.rows().contains_key(k)).collect();
        warm.sort();
        warm.dedup();
        j.warm = warm;
        j.warm_at = 0;
    }

    /// One block per call of the warm phase; `false` once every block is in.
    fn warm_flush_block(&mut self, j: &mut FlushJob) -> bool {
        let Some((_, footer)) = &j.segment else {
            return false;
        };
        let Some(frozen) = self.frozen.as_ref() else {
            return false;
        };
        let Some(key) = j.warm.get(j.warm_at) else {
            return false;
        };
        let idx = footer.data_blocks.partition_point(|b| &b.max_key < key);
        let Some(entry) = footer.data_blocks.get(idx) else {
            j.warm_at = j.warm.len();
            return false;
        };
        // Every key of this block is done with it.
        while j.warm.get(j.warm_at).is_some_and(|k| k <= &entry.max_key) {
            j.warm_at += 1;
        }
        if key < &entry.min_key {
            return j.warm_at < j.warm.len();
        }
        // The block's rows as the writer wrote them: every frozen row in its key range.
        let rows: Vec<crate::segment::BlockRow> = frozen
            .layer
            .rows()
            .range(entry.min_key.clone()..=entry.max_key.clone())
            .map(|(k, r)| (k.clone(), r.clone(), j.ids.get(k).copied()))
            .collect();
        if rows.len() == entry.row_count as usize {
            let seg: std::sync::Arc<str> = std::sync::Arc::from(j.seg_id.as_str());
            self.block_cache.insert(
                crate::block_cache::CacheRole::Main,
                &seg,
                entry.offset,
                std::sync::Arc::new(rows),
                crate::segment::DEFAULT_BLOCK_SIZE,
            );
        }
        j.warm_at < j.warm.len()
    }

    fn step_flush(&mut self, j: &mut FlushJob, budget: &mut StepBudget<'_>) -> Result<Option<JobDone>> {
        if let FlushPhase::Rows = j.phase {
            let frozen = self.frozen.as_ref().expect("a flush job has a frozen memtable");
            let rows = frozen.layer.rows();
            let start = j.cursor.clone();
            let iter: Box<dyn Iterator<Item = (&RowKey, &RowBytes)>> = match &start {
                None => Box::new(rows.iter()),
                Some(c) => Box::new(rows.range::<RowKey, _>((Bound::Excluded(c), Bound::Unbounded))),
            };
            let writer = j.writer.as_mut().expect("segment writer");
            let mut stopped = false;
            for (key, bytes) in iter {
                let row = &bytes.decode();
                // Document id rule (RFC 0003 section 8.1). The frozen row
                // contains its flushed state, so it is the `new` state.
                let looked_up;
                let base = match frozen.bases.get(key) {
                    Some(b) => b,
                    None => {
                        looked_up = indexed_base(get_flushed_row_with_doc_id(
                            &self.objects,
                            &self.manifest,
                            &self.footer_cache,
                            key,
                        )?);
                        &looked_up
                    }
                };
                debug_assert!(
                    base.as_ref().is_none_or(|(flushed, _)| contains_state(row, flushed)),
                    "memtable row {key:?} does not contain its flushed state"
                );
                let id = j.changes.apply(key, base.as_ref().map(|(r, id)| (r, *id)), row);
                // A memtable row's bytes are its encoding (`RowBytes`): the segment takes them.
                debug_assert_eq!(bytes.as_bytes(), RowBytes::encode(row).as_bytes());
                writer.push_bytes(key, row, bytes.as_bytes(), id)?;
                if let Some(id) = id {
                    j.ids.insert(key.clone(), id);
                }
                j.cursor = Some(key.clone());
                if !budget.spend(1) {
                    stopped = true;
                    break;
                }
            }
            if stopped {
                return Ok(None);
            }
            j.file = j.changes.file_writer(&j.index_id);
            j.phase = FlushPhase::File;
        }
        if let FlushPhase::File = j.phase {
            if let Some(f) = &mut j.file {
                if !f.add_lists_while(|p| match p {
                    ListPace::Spent(n) => budget.spend(n),
                    ListPace::Large => budget.alone(),
                })? || !budget.alone() {
                    return Ok(None);
                }
                let (bytes, meta) = j.file.take().expect("file").finish()?;
                let key = index_object_key(&meta.id);
                // The footer, for the lists phase and the first query after the publish.
                let footer = Arc::new(crate::index::IndexSource::footer(&crate::index::IndexBytes::open_with(
                    &bytes,
                    key.clone(),
                    self.block_transformer(),
                )?)
                .clone());
                self.read_caches.keep_index_footer(&key, footer.clone());
                j.index_footer = Some(footer);
                j.written.push(key.clone());
                self.objects.put(&key, bytes)?;
                j.index_file = Some(meta);
            }
            j.phase = FlushPhase::Seal;
        }
        if let FlushPhase::Seal = j.phase {
            if !budget.alone() {
                return Ok(None);
            }
            let (bytes, meta, footer) = j.writer.take().expect("segment writer").finish_with_footer()?;
            debug_assert_eq!(
                Ok(&footer),
                self.footer_cache.read(&{
                    let o = MemoryObjectStore::new();
                    o.put(&j.seg_id, bytes.clone())?;
                    o
                }, &j.seg_id)
                .as_ref()
                .map_err(|_| ())
            );
            j.written.push(j.seg_id.clone());
            self.objects.put(&j.seg_id, bytes)?;
            j.segment = Some((meta, footer));
            j.phase = FlushPhase::Warm;
        }
        if let FlushPhase::Warm = j.phase {
            while self.warm_flush_block(j) {
                if !budget.spend(1) {
                    return Ok(None);
                }
            }
            j.phase = FlushPhase::Lists;
        }
        if let FlushPhase::Lists = j.phase {
            if let (Some(meta), Some(footer)) = (&j.index_file, &j.index_footer) {
                if j.lists.is_none() {
                    let lists = if j.warm_specs.is_empty() {
                        Vec::new()
                    } else {
                        let mut planned = self.manifest.clone();
                        planned.index.runs.extend(IndexRun::new(0, vec![meta.clone()]));
                        ListWarm::plan(&self.schema, &planned, meta, footer, &j.warm_specs, &self.read_caches)
                    };
                    j.lists = Some(lists);
                    if !budget.check() {
                        return Ok(None);
                    }
                }
                let lists = j.lists.as_mut().expect("planned above");
                while let Some(w) = lists.last_mut() {
                    if !w.step(&self.objects, meta, footer, self.block_transformer(), &self.read_caches)? {
                        lists.pop();
                    }
                    if !budget.check() {
                        return Ok(None);
                    }
                }
            }
            j.phase = FlushPhase::Publish;
        }
        if !budget.alone() {
            return Ok(None);
        }
        self.publish_flush(j).map(Some)
    }

    fn publish_flush(&mut self, j: &mut FlushJob) -> Result<JobDone> {
        let frozen = self.frozen.as_ref().expect("frozen");
        let head = frozen.head;
        let (meta, footer) = j.segment.take().expect("sealed segment");
        let mut next = self.manifest.clone();
        next.generation += 1;
        next.flushed_seq = next.flushed_seq.max(head);
        next.head_seq = next.head_seq.max(head);
        next.segments.push(meta.clone());
        let dropped: Vec<String> = next
            .replay
            .drain(..frozen.replay_records)
            .map(|r| r.object)
            .collect();
        add_dead(&mut next.index.runs, j.changes.deleted());
        if let Some(f) = j.index_file.take() {
            next.index.runs.extend(IndexRun::new(0, vec![f]));
        }
        next.index.next_doc_id = j.changes.next_doc_id.clone();
        next.index.stats = j.changes.stats.clone();
        let mut deleted = self.deleted.clone();
        extend_delete_sets(&mut deleted, j.changes.deleted());
        self.save_job_manifest(&next, &mut j.written)?;
        // Published: from here nothing may fail before memory is swapped.
        self.manifest = next;
        self.deleted = deleted;
        self.cache_footer(j.seg_id.clone(), footer);
        let frozen = self.frozen.take().expect("frozen");
        for key in &frozen.rewritten {
            if !self.memtable.contains_key(key) {
                continue;
            }
            let base = match (frozen.layer.get(key), j.ids.get(key)) {
                (Some(row), Some(id)) if !row.is_deleted() => Some((row.decode(), *id)),
                _ => None,
            };
            self.flushed_bases.insert(&self.schema, key.clone(), base);
        }
        self.replay_logged = self.replay_logged.saturating_sub(frozen.logged);
        self.garbage.push(Garbage::Layer(frozen.layer.into_garbage()));
        self.garbage.push(Garbage::Ids(std::mem::take(&mut j.ids).into_iter()));
        self.garbage.push(Garbage::Bases(frozen.bases.map));
        delete_objects(&self.objects, &dropped);
        self.wal.trim_up_to(head)?;
        Ok(JobDone {
            kind: JobKind::Flush,
            affected: Vec::new(),
            segment: Some(meta),
        })
    }

    // -- checkpoint -------------------------------------------------------------

    fn start_checkpoint(&mut self) -> Option<Job> {
        let gen = self.manifest.generation + 1;
        let num = self.reserve_numbers(1);
        Some(Job::Checkpoint(CheckpointJob {
            head: self.manifest.head_seq,
            records: self.manifest.replay.len(),
            logged: self.replay_logged,
            object: format!("rep-{num:06}-g{gen}"),
            cursor: None,
            walked: false,
            // The record count goes first; patched in when the walk ends.
            body: {
                let mut w = BinWriter::new();
                w.write_u32(0);
                w
            },
            count: 0,
            captured: BTreeMap::new(),
            written: Vec::new(),
        }))
    }

    fn step_checkpoint(
        &mut self,
        j: &mut CheckpointJob,
        budget: &mut StepBudget<'_>,
    ) -> Result<Option<JobDone>> {
        while !j.walked {
            let rows = self.memtable.rows();
            let next_mem = match &j.cursor {
                None => rows.keys().next(),
                Some(c) => rows
                    .range::<RowKey, _>((Bound::Excluded(c), Bound::Unbounded))
                    .next()
                    .map(|(k, _)| k),
            };
            let next_cap = j.captured.keys().next();
            let key = match (next_mem, next_cap) {
                (None, None) => {
                    j.walked = true;
                    break;
                }
                (Some(a), None) => a.clone(),
                (None, Some(b)) => b.clone(),
                (Some(a), Some(b)) => a.min(b).clone(),
            };
            match j.captured.remove(&key) {
                Some(pre) => {
                    if let Some(bytes) = pre {
                        j.body.write_raw(&bytes);
                        j.count += 1;
                    }
                }
                None => {
                    let row = rows.get(&key).expect("memtable row");
                    key.encode(&mut j.body);
                    j.body.write_raw(row.as_bytes());
                    j.count += 1;
                }
            }
            j.cursor = Some(key);
            if !budget.spend(1) {
                return Ok(None);
            }
        }
        let mut frame = std::mem::take(&mut j.body).into_bytes();
        frame[..4].copy_from_slice(&j.count.to_le_bytes());
        j.written.push(j.object.clone());
        self.objects.put(&j.object, frame)?;
        let mut next = self.manifest.clone();
        next.generation += 1;
        let old: Vec<String> = next.replay.drain(..j.records).map(|r| r.object).collect();
        next.replay.insert(
            0,
            ReplayRecord {
                seq: j.head,
                kind: ReplayKind::Checkpoint,
                object: j.object.clone(),
                count: u64::from(j.count),
            },
        );
        self.save_job_manifest(&next, &mut j.written)?;
        self.manifest = next;
        self.replay_logged = self.replay_logged.saturating_sub(j.logged) + j.count as usize;
        delete_objects(&self.objects, &old);
        self.wal.trim_up_to(j.head)?;
        Ok(Some(JobDone {
            kind: JobKind::Checkpoint,
            affected: Vec::new(),
            segment: None,
        }))
    }

    // -- compaction -----------------------------------------------------------

    fn start_compact(&mut self, tombstone_watermark: u64) -> Result<Option<Job>> {
        let newest = self
            .manifest
            .segments
            .iter()
            .map(|s| s.schema_version.max(1))
            .max()
            .unwrap_or(1);
        let remove_ids: Vec<String> = self
            .manifest
            .segments
            .iter()
            .filter(|s| s.schema_version.max(1) == newest)
            .map(|s| s.id.clone())
            .collect();
        if remove_ids.len() < 2 {
            return Ok(None);
        }
        // Tombstones are dropped only when every segment is merged: an
        // excluded older segment may hold the row they shadow.
        let watermark = if remove_ids.len() == self.manifest.segments.len() {
            tombstone_watermark
        } else {
            0
        };
        let mut cursors = Vec::with_capacity(remove_ids.len());
        for id in &remove_ids {
            cursors.push(SegmentCursor::new(id.clone(), self.segment_footer(id)?));
        }
        let out_id = self.compact_output_id();
        let writer = self.segment_builder(newest).writer(&out_id, 1);
        Ok(Some(Job::Compact(CompactJob {
            out_id,
            schema_version: newest,
            outputs: Vec::new(),
            remove_ids,
            watermark,
            cursors,
            heap: BinaryHeap::new(),
            primed: false,
            writer: Some(writer),
            segment: None,
            written: Vec::new(),
        })))
    }

    /// A new id for a compaction output segment.
    fn compact_output_id(&mut self) -> String {
        let gen = self.manifest.generation + 1;
        let num = self.reserve_numbers(1);
        format!("seg-l1-{num:06}-g{gen}")
    }

    /// Finish one output of a compaction and store it.
    fn seal_compact_output(&mut self, j: &mut CompactJob, writer: SegmentWriter) -> Result<()> {
        let (bytes, meta, footer) = writer.finish_with_footer()?;
        j.written.push(meta.id.clone());
        self.objects.put(&meta.id, bytes)?;
        j.outputs.push((meta, footer));
        Ok(())
    }

    fn step_compact(
        &mut self,
        j: &mut CompactJob,
        budget: &mut StepBudget<'_>,
        merger: Option<&dyn CrdtMerger>,
    ) -> Result<Option<JobDone>> {
        if j.segment.is_none() {
            let default_merger = BuiltInCrdtMerger::new(&self.schema);
            let merger: &dyn CrdtMerger = merger.unwrap_or(&default_merger);
            if !j.primed {
                for (i, c) in j.cursors.iter_mut().enumerate() {
                    if let Some((key, row, doc_id)) = c.next(&self.objects)? {
                        j.heap.push(HeapItem {
                            key,
                            row,
                            doc_id,
                            input: i,
                        });
                    }
                }
                j.primed = true;
            }
            let mut full = false;
            while let Some(first) = j.heap.pop() {
                let key = first.key;
                let mut acc = first.row;
                let mut acc_id = first.doc_id;
                if let Some((k, r, id)) = j.cursors[first.input].next(&self.objects)? {
                    j.heap.push(HeapItem {
                        key: k,
                        row: r,
                        doc_id: id,
                        input: first.input,
                    });
                }
                while j.heap.peek().is_some_and(|t| t.key == key) {
                    let item = j.heap.pop().expect("peeked");
                    acc.merge_from(&item.row);
                    acc_id = acc_id.max(item.doc_id);
                    if let Some((k, r, id)) = j.cursors[item.input].next(&self.objects)? {
                        j.heap.push(HeapItem {
                            key: k,
                            row: r,
                            doc_id: id,
                            input: item.input,
                        });
                    }
                }
                compact_crdt_fields(&key, &mut acc, merger)?;
                let pruned = acc.is_deleted() && acc.deleted_at.is_some_and(|d| d <= j.watermark);
                if !pruned {
                    j.writer.as_mut().expect("compaction writer").push(&key, &acc, acc_id)?;
                }
                // The output goes in segments of at most `COMPACT_SEGMENT_ROWS` rows: one
                // segment of every row grew its buffer by doubling to about 20 MB at 50k rows,
                // a contiguous request that raised the browser's WebAssembly memory by as much
                // (RFC 0004 section 10.10).
                if j.writer.as_ref().is_some_and(|w| w.row_count() >= COMPACT_SEGMENT_ROWS) {
                    full = true;
                    break;
                }
                if !budget.spend(1) {
                    return Ok(None);
                }
            }
            if full {
                let w = j.writer.take().expect("writer");
                self.seal_compact_output(j, w)?;
                let out_id = self.compact_output_id();
                j.writer = Some(self.segment_builder(j.schema_version).writer(&out_id, 1));
                j.out_id = out_id;
                return Ok(None);
            }
            if !budget.check() {
                return Ok(None);
            }
            let last = j.writer.take().expect("writer");
            if last.row_count() > 0 || j.outputs.is_empty() {
                self.seal_compact_output(j, last)?;
            }
            j.segment = j.outputs.last().cloned();
            if !budget.check() {
                return Ok(None);
            }
        }
        j.segment.take().expect("compacted segment");
        let outputs = std::mem::take(&mut j.outputs);
        let mut next = self.manifest.clone();
        next.apply_compaction(
            next.generation,
            &j.remove_ids,
            outputs.iter().map(|(m, _)| m.clone()).collect(),
            Some(j.watermark),
        )?;
        self.save_job_manifest(&next, &mut j.written)?;
        self.manifest = next;
        let meta = outputs.last().map(|(m, _)| m.clone()).expect("an output");
        for (m, footer) in outputs {
            self.cache_footer(m.id.clone(), footer);
        }
        self.garbage.push(Garbage::Segments(j.remove_ids.clone()));
        // Row compaction keeps document ids; the index is merged whole by
        // the follow-up job (deleted postings and `__del` lists dropped).
        self.followup = Some(JobRequest::IndexMerge { force: true });
        // CRDT folding and dropped tombstones change base rows of pending
        // writes: rebuild the overlays (O(pending writes)).
        self.rebase_all_overlays(&mut BTreeSet::new())?;
        Ok(Some(JobDone {
            kind: JobKind::Compact,
            affected: Vec::new(),
            segment: Some(meta),
        }))
    }

    // -- index run merge ------------------------------------------------------

    fn start_merge(&mut self, force: bool) -> Result<Option<Job>> {
        let Some(run_job) = pick_run_job(&self.manifest.index.runs, INDEX_FAN_IN, force) else {
            return Ok(None);
        };
        let gen = self.manifest.generation + 1;
        let num = self.reserve_numbers(1);
        let spec = job_merge_spec(
            &run_job,
            &self.manifest.index.runs,
            &self.schema,
            &format!("idx-{num:06}-g{gen}"),
            u64::MAX,
            Some(ENGINE_MERGE_READ_AHEAD),
        );
        let merge = IndexMergeJob::new(spec, &FooterCache::default())?
            .with_step_limit(ENGINE_MERGE_STEP_BYTES)
            .with_block_transformer(self.block_transformer().clone());
        Ok(Some(Job::IndexMerge(MergeJob {
            run_job,
            merge,
            supplied: Vec::new(),
            outputs: Vec::new(),
            merged: false,
            deleted: None,
            written: Vec::new(),
        })))
    }

    fn step_merge(&mut self, j: &mut MergeJob, budget: &mut StepBudget<'_>) -> Result<Option<JobDone>> {
        while !j.merged {
            match j.merge.step(std::mem::take(&mut j.supplied))? {
                MergeStep::Need(reqs) => {
                    for r in reqs {
                        let bytes = self.objects.get_range(&r.key, r.offset, r.len as usize)?;
                        j.supplied.push((r, bytes));
                    }
                }
                MergeStep::Output(bytes, meta) => {
                    let key = index_object_key(&meta.id);
                    j.written.push(key.clone());
                    self.objects.put(&key, bytes)?;
                    j.outputs.push(*meta);
                }
                MergeStep::Done(_) => j.merged = true,
            }
            // A round (a read-ahead window or `ENGINE_MERGE_STEP_BYTES` of
            // output) is worth a clock check by itself.
            if !budget.check() {
                return Ok(None);
            }
        }
        let runs = runs_after_job(&self.manifest.index.runs, &j.run_job, j.outputs.clone());
        if j.deleted.is_none() {
            // The delete set after the merge, from the remaining files.
            let models: BTreeSet<String> = self
                .manifest
                .index
                .runs
                .iter()
                .flat_map(|r| r.doc_ranges.keys().cloned())
                .chain(self.deleted.keys().cloned())
                .collect();
            j.deleted = Some(crate::index::maintain::load_delete_sets(
                &self.objects,
                &runs,
                models.iter().cloned(),
                self.block_transformer(),
            )?);
            if !budget.check() {
                return Ok(None);
            }
        }
        let mut next = self.manifest.clone();
        next.generation += 1;
        next.index.runs = runs;
        self.save_job_manifest(&next, &mut j.written)?;
        self.manifest = next;
        self.deleted = j.deleted.take().expect("delete set");
        let obsolete: Vec<String> = j
            .run_job
            .input_file_ids()
            .iter()
            .map(|id| index_object_key(id))
            .collect();
        delete_objects(&self.objects, &obsolete);
        Ok(Some(JobDone {
            kind: JobKind::IndexMerge,
            affected: Vec::new(),
            segment: None,
        }))
    }

    // -- eviction -------------------------------------------------------------

    /// Publish removals and snapshot rows with one manifest swap. The keys
    /// come from confirmed layers, even when an overlay hides a deleted row.
    pub fn replace_scope_confirmed(
        &mut self,
        models_and_fks: &[(String, String)],
        scope_id: &str,
        rows_frame: &[u8],
    ) -> Result<Vec<AffectedRow>> {
        let rows = decode_rows(rows_frame)?;
        let parent = crate::value::Value::String(scope_id.to_owned());
        let belongs = |(k, row): &(RowKey, RowState)| {
            models_and_fks.iter().any(|(m, fk)| m == &k.model && row.scalar_field(fk) == Some(&parent))
        };
        if !rows.iter().all(belongs) {
            return Err(Error::Validation("snapshot row outside scope".into()));
        }
        self.finish_jobs()?;
        let keys = self.export_confirmed_rows(true)?.into_iter().filter(belongs)
            .map(|(k, _)| k).chain(rows.iter().map(|(k, _)| k.clone())).collect();
        let cursors = self.cursors_with(&rows);
        self.publish_rows(keys, rows, Some(cursors), None)
    }

    /// The cursors once `rows` are all there is up to the newest of them.
    pub(super) fn cursors_with(&self, rows: &[(RowKey, RowState)]) -> (u64, BTreeMap<String, u64>) {
        let newest = rows.iter().map(|(_, row)| row.updated_seq).max().unwrap_or(0);
        (newest, self.manifest.partition_seqs.clone())
    }

    /// Replace every confirmed row and the cursors with a bootstrap's. Pending writes stay, also on
    /// rows it lacks (they may be of a slice hydrated next): the server answers them.
    /// `rows` holds the lists of `coverage` too; one of a list may be newer than `head`.
    /// A `head` below the replica's is of a server that started over: the old state is cleared
    /// first, and a crash after that leaves an empty replica that covers nothing.
    pub fn replace_replica(&mut self, rows: Vec<(RowKey, RowState)>, head: u64, partitions: BTreeMap<String, u64>, mut coverage: Coverage) -> Result<Vec<AffectedRow>> {
        coverage.slices.retain(|(_, index, _)| index != "id");
        self.finish_jobs()?;
        // An event only the log has would replay over the new rows at the next open.
        self.check_log()?;
        #[cfg(feature = "yrs")]
        for (key, row) in &rows {
            crate::mutation::check_yjs_row(&self.schema, &key.model, row)?;
        }
        let mut clashes = Clashes::default();
        let rows = clashes.one_per_id(rows);
        let cleared = if head < self.head_seq() { self.reset_confirmed_state()? } else { Vec::new() };
        let keys = self.export_confirmed_rows(true)?.into_iter().map(|(key, _)| key).collect();
        let mut affected = self.publish_rows(keys, rows, Some((head, partitions)), Some(coverage))?;
        if !cleared.is_empty() {
            affected = self.affected_rows(affected.into_iter().chain(cleared).map(|row| row.key).collect())?;
        }
        self.clashes.report(clashes);
        Ok(affected)
    }

    /// Take `keys` out and put `rows` in, in one publication: what the server says. Pending writes
    /// stay, also on a row that goes, until the server answers them. The head moves only to that of
    /// `cursors`: a newer row does not say that the events before it are here.
    pub(super) fn publish_rows(&mut self, mut keys: BTreeSet<RowKey>, rows: Vec<(RowKey, RowState)>, cursors: Option<(u64, BTreeMap<String, u64>)>, coverage: Option<Coverage>) -> Result<Vec<AffectedRow>> {
        keys.extend(rows.iter().map(|(k, _)| k.clone()));
        let Some(Job::Evict(mut job)) = self.start_evict(keys, None)? else {
            return Ok(Vec::new());
        };
        job.cursors = cursors;
        job.coverage = coverage;
        job.replacement = Some(rows);
        self.job = Some(Job::Evict(job));
        loop {
            if let JobStep::Done(done) = self.step_job(&mut StepBudget::unlimited())? {
                return Ok(done.affected);
            }
        }
    }

    fn start_evict(
        &mut self,
        keys: BTreeSet<RowKey>,
        allowed_groups: Option<BTreeSet<String>>,
    ) -> Result<Option<Job>> {
        let mut todo = Vec::new();
        for seg in &self.manifest.segments {
            let in_range = |k: &RowKey| match (&seg.min_key, &seg.max_key) {
                (Some(lo), Some(hi)) => k >= lo && k <= hi,
                _ => true,
            };
            let footer = self.segment_footer(&seg.id)?;
            if keys
                .iter()
                .any(|k| in_range(k) && footer.key_bloom.as_ref().is_none_or(|b| b.may_contain(k)))
            {
                todo.push(seg.id.clone());
            }
        }
        todo.reverse();
        Ok(Some(Job::Evict(EvictJob {
            keys,
            replacement: None,
            cursors: None,
            coverage: None,
            allowed_groups,
            phase: EvictPhase::Scan,
            todo,
            cur: None,
            rewritten: Vec::new(),
            evicted: BTreeMap::new(),
            removal_cursor: None,
            changes: DocChanges::owned(&self.schema, &self.manifest.index)
                .with_block_transformer(self.block_transformer().clone()),
            file: None,
            index_file: None,
            touched: BTreeSet::new(),
            gen: self.manifest.generation + 1,
            written: Vec::new(),
            warm: Vec::new(),
            warm_blocks: None,
        })))
    }

    fn step_evict(&mut self, j: &mut EvictJob, budget: &mut StepBudget<'_>) -> Result<Option<JobDone>> {
        if let EvictPhase::Scan = j.phase {
            loop {
                if j.cur.is_none() {
                    let Some(id) = j.todo.pop() else {
                        break;
                    };
                    let footer = self.segment_footer(&id)?;
                    let level = self
                        .manifest
                        .segments
                        .iter()
                        .find(|s| s.id == id)
                        .map_or(0, |s| s.level);
                    let num = self.reserve_numbers(1);
                    let out_id = format!("seg-ev-{num:06}-g{}", j.gen);
                    let writer = self.segment_builder(footer.schema_version).writer(&out_id, level);
                    j.cur = Some(EvictSeg {
                        id: id.clone(),
                        level,
                        cursor: SegmentCursor::new(id, footer),
                        writer,
                        hit: false,
                    });
                }
                let cur = j.cur.as_mut().expect("segment");
                let mut stopped = false;
                while let Some((k, v, id)) = cur.cursor.next(&self.objects)? {
                    if j.keys.contains(&k) {
                        cur.hit = true;
                        j.touched.insert(k.clone());
                        match j.evicted.get_mut(&k) {
                            Some((row, rid)) => {
                                row.merge_from(&v);
                                *rid = (*rid).max(id);
                            }
                            None => {
                                j.evicted.insert(k, (v, id));
                            }
                        }
                    } else {
                        cur.writer.push(&k, &v, id)?;
                    }
                    if !budget.spend(1) {
                        stopped = true;
                        break;
                    }
                }
                if stopped {
                    return Ok(None);
                }
                if cur.hit && cur.writer.row_count() > 0 && !budget.alone() {
                    // Seal the rewrite in a step of its own (the cursor stays at its end): after
                    // a step's worth of rows it ran past the budget (RFC 0004 section 10.8).
                    return Ok(None);
                }
                let cur = j.cur.take().expect("segment");
                let _ = cur.level;
                if cur.hit {
                    if cur.writer.row_count() > 0 {
                        let (bytes, meta, footer) = cur.writer.finish_with_footer()?;
                        j.written.push(meta.id.clone());
                        self.objects.put(&meta.id, bytes)?;
                        j.rewritten.push((cur.id, Some((meta, footer))));
                    } else {
                        j.rewritten.push((cur.id, None));
                    }
                }
                if !budget.spend(1) {
                    return Ok(None);
                }
            }
            j.phase = EvictPhase::Removals;
        }
        if let EvictPhase::Removals = j.phase {
            // Evicted documents leave the index through the delete set;
            // kept rows were rewritten with their ids.
            let start = j.removal_cursor.clone();
            let iter: EvictedRows<'_> = match &start {
                None => Box::new(j.evicted.iter()),
                Some(c) => Box::new(
                    j.evicted
                        .range::<RowKey, _>((Bound::Excluded(c), Bound::Unbounded)),
                ),
            };
            let mut last = None;
            let mut stopped = false;
            for (key, (row, id)) in iter {
                if let (false, Some(id)) = (row.is_deleted(), *id) {
                    j.changes.remove(key, row, id);
                }
                last = Some(key.clone());
                if !budget.spend(1) {
                    stopped = true;
                    break;
                }
            }
            if last.is_some() {
                j.removal_cursor = last;
            }
            if stopped {
                return Ok(None);
            }
            let num = self.reserve_numbers(1);
            j.file = j.changes.file_writer(&format!("idx-{num:06}-g{}", j.gen));
            j.phase = EvictPhase::File;
            if !budget.check() {
                return Ok(None);
            }
        }
        if let EvictPhase::File = j.phase {
            // The evicted rows' states are done with: freed here in budgeted units, not with
            // the job at the publish (5,000 rows took 1.4 ms natively, RFC 0004 section 10.8).
            while j.evicted.pop_first().is_some() {
                if !budget.spend(1) {
                    return Ok(None);
                }
            }
            if let Some(f) = &mut j.file {
                if !f.add_lists_while(|p| match p {
                    ListPace::Spent(n) => budget.spend(n),
                    ListPace::Large => budget.alone(),
                })? || !budget.alone() {
                    return Ok(None);
                }
                let (bytes, meta) = j.file.take().expect("file").finish()?;
                let key = index_object_key(&meta.id);
                j.written.push(key.clone());
                self.objects.put(&key, bytes)?;
                j.index_file = Some(meta);
            }
            j.phase = EvictPhase::Warm;
        }
        if let EvictPhase::Warm = j.phase {
            while self.warm_evict_block(j)? {
                if !budget.spend(1) {
                    return Ok(None);
                }
            }
            j.phase = EvictPhase::Publish;
            // The publishing step is a step of its own, so a live table can
            // read the rows it changes first (`job_publish_keys`).
            return Ok(None);
        }
        self.publish_evict(j).map(Some)
    }

    /// One block of the warm phase of an eviction; `false` once every block is in.
    fn warm_evict_block(&mut self, j: &mut EvictJob) -> Result<bool> {
        let blocks = j.warm_blocks.get_or_insert_with(|| {
            let mut out = Vec::new();
            for (si, (_, seg)) in j.rewritten.iter().enumerate() {
                let Some((_, footer)) = seg else {
                    continue;
                };
                for k in &j.warm {
                    let bi = footer.data_blocks.partition_point(|b| &b.max_key < k);
                    if footer.data_blocks.get(bi).is_some_and(|b| &b.min_key <= k) {
                        out.push((si, bi));
                    }
                }
            }
            out.sort_unstable();
            out.dedup();
            out.reverse();
            out
        });
        let Some((si, bi)) = blocks.pop() else {
            return Ok(false);
        };
        if let (_, Some((meta, footer))) = &j.rewritten[si] {
            let entry = &footer.data_blocks[bi];
            let rows = crate::segment::SegmentReader::read_block_bytes(&self.objects, &meta.id, footer, entry)?;
            let seg: std::sync::Arc<str> = std::sync::Arc::from(meta.id.as_str());
            self.block_cache.insert(
                crate::block_cache::CacheRole::Main,
                &seg,
                entry.offset,
                std::sync::Arc::new(rows),
                crate::segment::DEFAULT_BLOCK_SIZE,
            );
        }
        Ok(true)
    }

    fn publish_evict(&mut self, j: &mut EvictJob) -> Result<JobDone> {
        debug_assert!(self.frozen.is_none(), "evictions never run beside a flush");
        let in_memtable: Vec<RowKey> = j
            .keys
            .iter()
            .filter(|k| self.memtable.contains_key(k))
            .cloned()
            .collect();
        let mut touched = std::mem::take(&mut j.touched);
        touched.extend(in_memtable.iter().cloned());
        let remove_ids: Vec<String> = j.rewritten.iter().map(|(id, _)| id.clone()).collect();
        let mut new_footers = Vec::new();
        let mut publish_deleted = None;
        // A group revocation doesn't name its partitions. Invalidate the vector (and the groups
        // the replica holds) in the same publication, even when the revoked slice held no rows.
        let revoke = j.allowed_groups.is_some() && (!self.manifest.partition_seqs.is_empty() || self.manifest.coverage.groups.is_some());
        if !remove_ids.is_empty() || !in_memtable.is_empty() || j.replacement.is_some() || revoke {
            let mut next = self.manifest.clone();
            if revoke {
                next.partition_seqs.clear();
                if let (Some(groups), Some(allowed)) = (&mut next.coverage.groups, &j.allowed_groups) {
                    groups.retain(|g| allowed.contains(g));
                }
            }
            if remove_ids.is_empty() {
                next.generation += 1;
            } else {
                let mut adds = Vec::new();
                for (_, out) in &mut j.rewritten {
                    if let Some((meta, footer)) = out.take() {
                        new_footers.push((meta.id.clone(), footer));
                        adds.push(meta);
                    }
                }
                next.apply_compaction(next.generation, &remove_ids, adds, None)?;
                add_dead(&mut next.index.runs, j.changes.deleted());
                if let Some(f) = j.index_file.take() {
                    next.index.runs.extend(IndexRun::new(0, vec![f]));
                }
                next.index.next_doc_id = j.changes.next_doc_id.clone();
                next.index.stats = j.changes.stats.clone();
                let mut deleted = self.deleted.clone();
                extend_delete_sets(&mut deleted, j.changes.deleted());
                publish_deleted = Some(deleted);
            }
            if !in_memtable.is_empty() && !self.unlogged {
                let num = self.reserve_numbers(1);
                let object = format!("rep-{num:06}-g{}", next.generation);
                let mut w = BinWriter::new();
                w.write_u32(in_memtable.len() as u32);
                for k in &in_memtable {
                    k.encode(&mut w);
                }
                j.written.push(object.clone());
                self.objects.put(&object, w.into_bytes())?;
                next.replay.push(ReplayRecord {
                    seq: next.head_seq,
                    kind: ReplayKind::Evict,
                    object,
                    count: in_memtable.len() as u64,
                });
            }
            if let Some(rows) = &j.replacement {
                if !self.unlogged && !rows.is_empty() {
                    let object = self.replay_object_id(next.generation);
                    j.written.push(object.clone());
                    self.objects.put(&object, encode_rows(rows.iter().map(|(k, r)| (k, r))))?;
                    next.replay.push(ReplayRecord {
                        seq: next.head_seq, kind: ReplayKind::Rows, object, count: rows.len() as u64,
                    });
                }
            }
            if let Some((head, partitions)) = &j.cursors {
                next.head_seq = next.head_seq.max(*head);
                next.partition_seqs = partitions.clone();
            }
            if let Some(coverage) = j.coverage.take() {
                next.coverage = coverage;
            }
            self.save_job_manifest(&next, &mut j.written)?;
            self.manifest = next;
            for (id, footer) in new_footers {
                self.cache_footer(id, footer);
            }
            if !remove_ids.is_empty() {
                self.garbage.push(Garbage::Segments(remove_ids.clone()));
            }
            if let Some(d) = publish_deleted {
                self.deleted = d;
            }
        }
        if !self.unlogged {
            self.replay_logged += in_memtable.len();
        }
        self.remove_from_memtable(&in_memtable);
        let replacing = j.replacement.is_some();
        if let Some(rows) = j.replacement.take() {
            if !self.unlogged {
                self.replay_logged += rows.len();
            }
            for (key, row) in rows {
                touched.insert(key.clone());
                self.flushed_bases.insert(&self.schema, key.clone(), None);
                self.mem_upsert(key, row);
            }
        }

        // Overlays: drop pending writes on evicted rows (and, for a purge,
        // those assigning groups outside the allowed ones).
        let evict = &j.keys;
        let allowed = j.allowed_groups.as_ref();
        let assigns_unauthorized = |op: &MutationOp| {
            allowed.is_some_and(|allowed| {
                op_any(op, &mut |o| {
                    o.sync_groups()
                        .is_some_and(|g| !g.is_empty() && !g.iter().any(|x| allowed.contains(x)))
                })
            })
        };
        let drop_pending = |p: &PendingMutation| {
            op_any(&p.op, &mut |o| evict.contains(&o.row_key())) || assigns_unauthorized(&p.op)
        };
        let mut rebase = replacing;
        for ov in std::iter::once(&mut self.overlay).chain(self.named_overlays.values_mut()) {
            for k in evict {
                if ov.layer().contains_key(k) {
                    touched.insert(k.clone());
                    rebase = true;
                }
            }
            if !replacing {
                for p in ov.drop_pending_where(drop_pending) {
                    rebase = true;
                    // A draft forked from the default view holds copies of its writes.
                    if self.dropped.iter().all(|d| d.client_event_id != p.client_event_id) {
                        self.dropped.push(p);
                    }
                }
            }
            rebase |= ov.pending().iter().any(|p| {
                op_any(&p.op, &mut |o| matches!(o, MutationOp::Command { .. }))
            });
        }
        // An overlay whose pending writes neither touch an evicted row nor
        // read rows (commands) materializes the same rows after the eviction:
        // rebuilding it would cost O(pending writes) for nothing.
        if rebase {
            self.rebase_all_overlays(&mut touched)?;
        }
        let affected = self.affected_rows(touched)?;
        Ok(JobDone {
            kind: JobKind::Evict,
            affected,
            segment: None,
        })
    }
}
