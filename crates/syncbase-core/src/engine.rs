use std::collections::{BTreeMap, BTreeSet, VecDeque};

use std::borrow::Cow;
use std::sync::Arc;

use crate::block_cache::BlockCache;
use crate::block_transform::BlockTransformerRef;
use crate::codec::{BinReader, BinWriter};
use crate::compaction::compact_segment_rows;
use crate::error::{Error, Result};
use crate::index::runs::{rebuild_tier, IndexRun};
use crate::index::maintain::{
    build_full_index, load_delete_sets, publish_index_file, recount_stats,
    DocChanges, DocEntries, IndexPublish,
};
use crate::index::{index_object_key, DeleteSets};
use crate::layer::{
    get_confirmed_row, get_flushed_row_with_doc_id, MemLayer, MemStack, ReadView, SegmentFooters,
};
use crate::manifest::{Coverage, IndexManifest, Manifest, ReplayKind, ReplayRecord, SegmentMeta, SliceKey};
use crate::mutation::{
    apply_primitive_op, assign_sync_groups, BuiltInCrdtMerger, CommandHandler,
    CommandRegistry, CommittedEvent, CrdtMerger, DroppedWrite, LocalWrite, MutationOp, PendingMutation,
};
use crate::overlay::OptimisticOverlay;
use crate::protocol::{AffectedRow, IdClash, RejectedEvent, ServerBatch, SyncFilter};
use crate::query::index_exec::view_exec::{full_text_lens, TailMasks};
use crate::query::ast::QuerySpec;
use crate::query::index_exec::ReadCaches;
use crate::schema::{LoadStrategy, SchemaDescriptor};
use crate::schema_ir::MigrationIR;
use crate::segment::{SegmentBuilder, SegmentFooter, SegmentReader, DEFAULT_BLOCK_SIZE};
use crate::storage::{MemoryObjectStore, ObjectStore, WalStore};
use crate::value::{decode_rows, encode_rows, RowKey, RowState};

#[path = "engine_jobs.rs"]
mod jobs;
pub use jobs::{JobDone, JobKind, JobRequest, JobStep, StepBudget};

/// Flushed version of a memtable row as the document id rule sees it: the
/// row and its document id when that version is live and indexed.
type FlushedBase = Option<(RowState, u64)>;

/// A read view of the engine ([`SyncbaseEngine::tail_view`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TailView<'a> {
    /// Segments and the confirmed memtable.
    Confirmed,
    /// The default optimistic view (`SyncbaseEngine::view`).
    Optimistic,
    /// A named overlay (`SyncbaseEngine::overlay_view`).
    Overlay(&'a str),
}

fn indexed_base(found: Option<(RowState, Option<u64>)>) -> FlushedBase {
    match found {
        Some((row, Some(id))) if !row.is_deleted() => Some((row, id)),
        _ => None,
    }
}

/// `found` as the `old` argument of [`DocChanges::apply`].
fn indexed_old(found: &Option<(RowState, Option<u64>)>) -> Option<(&RowState, u64)> {
    match found {
        Some((row, Some(id))) if !row.is_deleted() => Some((row, *id)),
        _ => None,
    }
}

/// Unified storage + sync engine used on clients (WASM over OPFS) and servers
/// (DO SQLite hot WAL + R2 immutable segments, or standalone Tokio + S3).
///
/// The read stack is a uniform LSM hierarchy (`ReadView`):
/// `[immutable SBSEG001 segments (oldest -> newest)] -> [confirmed MemLayer] -> [overlay MemLayer(s)]`.
///
/// Both the confirmed memtable and every overlay (the default optimistic overlay
/// plus any named fork/draft overlays) maintain live secondary posting-list indexes,
/// so every query, range scan, and index lookup sees unconfirmed edits automatically.
pub struct SyncbaseEngine<O: ObjectStore, W: WalStore> {
    schema: SchemaDescriptor,
    objects: O,
    wal: W,
    manifest: Manifest,
    /// Unflushed confirmed rows + live posting indexes since `manifest.flushed_seq`.
    memtable: MemLayer,
    /// Footer of every manifest segment keyed by segment id (each linked to
    /// `block_cache`), so reads never re-read trailers, and the block
    /// transformer of the store ([`Self::open_with_block_transformer`]).
    footer_cache: SegmentFooters,
    /// Decoded data blocks of the segments in `footer_cache`.
    block_cache: Arc<BlockCache>,
    /// Default optimistic overlay sitting at the top of `self.view()`.
    overlay: OptimisticOverlay,
    /// Named fork/draft/sandbox overlays sharing the same confirmed base.
    named_overlays: BTreeMap<String, OptimisticOverlay>,
    /// Registered semantic command handlers.
    commands: CommandRegistry,
    /// Counter for deterministic segment and index file ids.
    next_segment_num: u64,
    /// Search index delete set per model: the union of the `__del` lists of
    /// the files of `manifest.index.runs` (RFC 0003 section 5).
    deleted: DeleteSets,
    /// For every memtable row, its flushed version as it was when the row
    /// entered the memtable (kept up to date by hydration, import and
    /// migration), so `flush_l0` applies the document id rule without a
    /// second segment lookup. Invariant: merging the flushed state into the
    /// memtable row leaves it unchanged, so the memtable row is the state
    /// being flushed.
    flushed_bases: FlushedBases,
    /// Caches every query of this engine shares (footers, decoded index
    /// and data blocks).
    read_caches: ReadCaches,
    /// Rows, keys and WAL events the replay log (`manifest.replay` plus
    /// the hot WAL) holds since the last flush or checkpoint; see
    /// [`Self::maybe_checkpoint`].
    replay_logged: usize,
    /// Stored writes not in the memtable yet ([`Self::finish_replay`]).
    unreplayed: Unreplayed,
    /// Keep no WAL and no replay log ([`Self::set_unlogged`]).
    unlogged: bool,
    /// The WAL holds an event past the head, of a write that failed after
    /// (or in) its append: see [`Self::check_log`].
    log_ahead: bool,
    /// The memtable a flush job is writing (RFC 0004 section 10.3): reads
    /// see it below `memtable`, writes go to `memtable`.
    frozen: Option<jobs::Frozen>,
    /// The running background job, if any (one at a time).
    job: Option<jobs::Job>,
    /// A job the last one asks for next (a forced index merge after
    /// compaction).
    followup: Option<JobRequest>,
    /// Leave due jobs to the caller ([`Self::set_defer_jobs`]) instead of
    /// running them to completion inside the write that made them due.
    defer_jobs: bool,
    /// Memory released a chunk per step ([`Self::reclaim_step`]).
    garbage: Vec<jobs::Garbage>,
    /// Clashing rows met since [`Self::take_id_clashes`].
    clashes: Clashes,
    /// Pending writes that went with their row since [`Self::take_dropped_writes`].
    dropped: Vec<DroppedWrite>,
    /// Grows when what was fetched before may no longer go in ([`Self::read_token`]).
    token: u64,
    /// `token` at the last clear, purge or reload: what a load started before it fetched may be
    /// of other groups ([`Self::check_load`]).
    cancelled_at: u64,
    /// Rows the server took away since `token` changed, each with the partition and position that
    /// says so: an answer from before may still bring one ([`Self::taken`]).
    evicted: BTreeMap<RowKey, (Option<String>, u64)>,
    /// What the segments cover, without the memtable. `None`: a page moved rows from them to the
    /// memtable, so only the next flush makes them a whole replica again.
    stored: Option<jobs::Stored>,
    /// This engine is the copy a reload fills ([`Self::begin_load`]).
    load: Option<Load>,
}

struct Load {
    /// The other engine's [`SyncbaseEngine::read_token`] when it began.
    token: u64,
    settled: Settled,
}

/// Local writes that the pages of a reload settled.
#[derive(Debug, Clone, Default)]
pub struct Settled {
    pub confirmed: BTreeSet<String>,
    pub rejected: Vec<RejectedEvent>,
}

/// The row a pending write starts from. As for confirmed ops ([`SyncbaseEngine::set_replica`]), what
/// a write other than a put makes of a row a replica lacks is incomplete, so hidden.
fn overlay_base<O: ObjectStore>(
    memtable: MemStack<'_>,
    objects: &O,
    manifest: &Manifest,
    footers: &SegmentFooters,
    key: &RowKey,
) -> Result<Option<RowState>> {
    let row = get_confirmed_row(memtable, objects, manifest, footers, key)?;
    Ok(row.or_else(|| manifest.replica.then(RowState::absent)))
}

/// What a reopened store still has to replay, in order: the WAL events, and
/// the replay records, each after the events up to its `seq`.
#[derive(Debug, Default)]
struct Unreplayed {
    events: VecDeque<CommittedEvent>,
    records: VecDeque<ReplayRecord>,
}

/// The read layers of the memtable from the engine's fields (a free
/// function so callers can borrow other fields mutably meanwhile).
fn mem_stack<'a>(frozen: &'a Option<jobs::Frozen>, memtable: &'a MemLayer) -> MemStack<'a> {
    MemStack::new(frozen.as_ref().map(|f| &f.layer), memtable)
}

fn mem_masks<'a>(
    frozen: &'a Option<jobs::Frozen>,
    bases: &'a FlushedBases,
) -> [Option<&'a TailMasks>; 2] {
    [frozen.as_ref().map(|f| &f.bases.masks), Some(&bases.masks)]
}

/// A memtable checkpoint replaces the replay log once it holds more than
/// twice the memtable plus this many entries, so a host that never flushes
/// (the server's hot engine) keeps the log in proportion to the memtable.
const CHECKPOINT_SLACK: usize = 1024;

/// Object numbers a load has to itself ([`SyncbaseEngine::begin_load`]).
const LOAD_NUMBERS: u64 = 1 << 20;
/// Rows the server took away that an engine remembers for the answers on their way.
const EVICTED_KEPT: usize = 10_000;
/// Rows of one step of [`SyncbaseEngine::load_snapshot`].
const LOAD_ROWS: usize = 500;

/// Whether a user with the sync groups `allowed` may not read a row of `groups`.
fn unauthorized(groups: &BTreeSet<String>, allowed: &BTreeSet<String>) -> bool {
    !groups.is_empty() && groups.is_disjoint(allowed)
}

/// A hydrated row's flushed state and the flushed base the document id rule
/// needs at flush time.
type HydrationBase = (Option<RowState>, FlushedBase);

impl<O: ObjectStore, W: WalStore> SyncbaseEngine<O, W> {
    /// Open or initialize an engine, loading the manifest and replaying any
    /// unflushed hot WAL entries into the confirmed memtable.
    ///
    /// A log written by an earlier version can hold a command: the replay
    /// then waits for [`Self::register_command`] ([`Self::finish_replay`]).
    pub fn open(schema: SchemaDescriptor, objects: O, wal: W) -> Result<Self> {
        Self::open_with_block_transformer(schema, objects, wal, BlockTransformerRef::default())
    }

    /// [`Self::open`] over a store whose segments and index files are
    /// written and read through `transformer` (encryption at rest; see
    /// [`crate::block_transform`]). A store must always be opened with the
    /// transformer it was written with: nothing in it names one.
    ///
    /// The transformer covers the blocks and footers of segments and index
    /// files. The manifest, the WAL and the row objects of replay records
    /// (hydration, memtable checkpoints, evictions) are stored as they are,
    /// and [`Self::import_segment`] takes a segment written without a
    /// transformer.
    pub fn open_with_block_transformer(
        schema: SchemaDescriptor,
        objects: O,
        wal: W,
        transformer: BlockTransformerRef,
    ) -> Result<Self> {
        let manifest = wal.load_manifest()?;
        // Every object id the engine makes (`seg-l0`, `seg-hyd`, `seg-l1`,
        // `seg-ev`, `idx`) carries the generation of the manifest that first
        // names it, which strictly increases with every save that adds one, so
        // ids never collide with survivors across reopen. The counter only
        // tells apart the objects of one save and need not survive reopen
        // (one save can consume many numbers: several index files, several
        // eviction rewrites).
        let next_segment_num = manifest.generation.max(manifest.segments.len() as u64) + 1;
        let deleted = load_delete_sets(
            &objects,
            &manifest.index.runs,
            manifest.index.next_doc_id.keys().cloned(),
            &transformer,
        )?;
        let block_cache = Arc::new(BlockCache::default());
        let mut engine = Self {
            schema,
            objects,
            wal,
            manifest,
            memtable: MemLayer::new(),
            footer_cache: SegmentFooters::new(transformer),
            block_cache: block_cache.clone(),
            overlay: OptimisticOverlay::new(),
            named_overlays: BTreeMap::new(),
            commands: CommandRegistry::new(),
            next_segment_num,
            deleted,
            flushed_bases: FlushedBases::default(),
            read_caches: ReadCaches::new(block_cache),
            replay_logged: 0,
            unreplayed: Unreplayed::default(),
            unlogged: false,
            log_ahead: false,
            frozen: None,
            job: None,
            followup: None,
            defer_jobs: false,
            garbage: Vec::new(),
            clashes: Clashes::default(),
            dropped: Vec::new(),
            token: 0,
            cancelled_at: 0,
            evicted: BTreeMap::new(),
            stored: None,
            load: None,
        };
        engine.fit_coverage();
        engine.stored = Some(engine.current_cover());
        // Objects of a job interrupted before it published (RFC 0004
        // section 10.3): nothing names them.
        engine.sweep_orphans();
        for seg in engine.manifest.segments.clone() {
            let footer = engine.footer_cache.read(&engine.objects, &seg.id)?;
            engine.cache_footer(seg.id, footer);
        }
        // Replay the WAL events newer than `flushed_seq` (or the
        // checkpoint), with every replay record after the events it follows.
        let events = engine.wal.read_from(engine.manifest.replay_from())?;
        engine.replay_logged = events.len();
        engine.unreplayed = Unreplayed {
            events: events.into(),
            records: engine.manifest.replay.iter().cloned().collect(),
        };
        match engine.finish_replay() {
            // The caller registers its commands on the opened engine.
            Ok(()) | Err(Error::UnknownCommand(_)) => {}
            Err(e) => return Err(e),
        }
        let saved = engine.wal.load_pending()?;
        if !saved.is_empty() {
            engine.overlay.restore(saved);
            engine.rebase_default_overlay(&BTreeSet::new())?;
        }
        Ok(engine)
    }

    /// Replay what [`Self::open`] had to leave: logs written before events
    /// were logged with their commands expanded can hold a command, and its
    /// handler is registered after the store is opened. Reads miss the rows
    /// of that event and the ones after it until then.
    /// [`Self::register_command`] goes on with the replay, and every write
    /// finishes it first, so a caller that registers its commands before it
    /// reads needs no call of this. It fails with [`Error::UnknownCommand`]
    /// when a handler is still missing.
    pub fn finish_replay(&mut self) -> Result<()> {
        // What is replayed leaves the queues only then, so that a failure (a
        // store that does not answer) can be tried again.
        loop {
            let next_seq = self.unreplayed.events.front().map(|ev| ev.seq);
            if let Some(r) = self.unreplayed.records.front() {
                if next_seq.is_none_or(|seq| r.seq < seq) {
                    let record = r.clone();
                    self.replay_record(&record)?;
                    self.unreplayed.records.pop_front();
                    continue;
                }
            }
            let Some(ev) = self.unreplayed.events.front() else {
                self.unreplayed = Unreplayed::default();
                return Ok(());
            };
            let mut missing = None;
            op_any(&ev.op, &mut |op| match op {
                MutationOp::Command { name, .. } if !self.commands.contains(name) => {
                    missing = Some(name.clone());
                    true
                }
                _ => false,
            });
            if let Some(name) = missing {
                return Err(Error::UnknownCommand(name));
            }
            let ev = ev.clone();
            self.apply_confirmed_event(&ev)?;
            self.unreplayed.events.pop_front();
        }
    }

    /// Apply one [`ReplayRecord`] to the memtable.
    fn replay_record(&mut self, record: &ReplayRecord) -> Result<()> {
        let bytes = self.objects.get(&record.object)?;
        match record.kind {
            ReplayKind::Rows | ReplayKind::Checkpoint => {
                let rows = decode_rows(&bytes)?;
                let bases = self.read_hydration_bases(&rows)?;
                self.merge_hydrated(rows, bases);
            }
            ReplayKind::Evict => {
                let keys = decode_replay_keys(&bytes)?;
                self.remove_from_memtable(&keys);
            }
        }
        self.replay_logged += record.count as usize;
        Ok(())
    }

    pub fn schema(&self) -> &SchemaDescriptor {
        &self.schema
    }

    /// The transformer the store's segments and index files are written and
    /// read through ([`Self::open_with_block_transformer`]).
    pub fn block_transformer(&self) -> &BlockTransformerRef {
        self.footer_cache.transformer()
    }

    /// A builder of this store's segments.
    fn segment_builder(&self, schema_version: u32) -> SegmentBuilder {
        SegmentBuilder::new(DEFAULT_BLOCK_SIZE)
            .with_schema_version(schema_version)
            .with_block_transformer(self.block_transformer().clone())
    }

    /// Keep in-memory rows without postings (`true`), or with them again
    /// (`false`), in the confirmed memtable. An engine that answers no
    /// queries over confirmed rows (the server's hot engine: its reads are
    /// point reads and key scans, its queries run on the index reader)
    /// saves the postings' upkeep and memory; its queries fail.
    pub fn set_rows_only(&mut self, rows_only: bool) {
        self.memtable.set_rows_only(rows_only, &self.schema);
        if let Some(f) = &mut self.frozen {
            f.layer.set_rows_only(rows_only, &self.schema);
        }
    }

    /// Keep no WAL and no replay log (`true`): server events, hydrated rows
    /// and evictions change the memtable without a WAL entry or replay
    /// object, and no memtable checkpoint runs. For a store that is only
    /// ever reopened from its flushed state ([`Self::stored_manifest`]; the
    /// browser host, RFC 0004 section 10.6): it saves keeping every
    /// unflushed row twice. Takes effect for later writes; a reopen of this
    /// store's own objects replays nothing written while it was set.
    pub fn set_unlogged(&mut self, unlogged: bool) {
        self.unlogged = unlogged;
    }

    /// This engine holds a partial copy of the server's rows (a client host's
    /// replica, RFC 0004 section 10.9): a confirmed op other than a `Put` on a
    /// row it does not hold (one it evicted, one of a slice not loaded) makes
    /// an incomplete row, hidden from reads until a `Put` or a complete row's
    /// merge (a hydration) completes it. A server engine (`false`) holds every
    /// row, so a patch there makes a row as it always did.
    /// Saved in the manifest, so a reopen replays by the same rule.
    pub fn set_replica(&mut self, replica: bool) -> Result<()> {
        if self.manifest.replica == replica {
            return Ok(());
        }
        self.manifest.replica = replica;
        self.save_manifest(&self.manifest)
    }

    pub fn is_replica(&self) -> bool {
        self.manifest.replica
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub fn head_seq(&self) -> u64 {
        self.manifest.head_seq
    }

    pub fn schema_version(&self) -> u32 {
        self.manifest.schema_version
    }

    /// Save the version of the app's schema. A new one asks for a bootstrap, and drops the pending
    /// writes of the old one ([`Self::take_dropped_writes`]).
    pub fn set_schema_version(&mut self, version: u32) -> Result<()> {
        if self.manifest.schema_version != version.max(1) {
            // The rows are of the old schema: the server sends them again.
            self.manifest.coverage.groups = None;
            // So are the pending writes, which nothing here can migrate.
            let old = self.manifest.schema_version;
            self.drop_pending(&format!("it was saved by version {old} of the app's schema, which version {version} cannot read"))?;
            self.rebase_default_overlay(&BTreeSet::new())?;
        }
        self.manifest.schema_version = version.max(1);
        self.save_manifest(&self.manifest)
    }

    /// An unlogged engine is never reopened from its WAL: it keeps no second copy of the manifest.
    fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        if self.unlogged { Ok(()) } else { self.wal.save_manifest(manifest) }
    }

    /// Whether the optimistic view has a pending write on a row of `model`
    /// (a remote answer for one of its queries would miss it, RFC 0004
    /// section 6.8).
    pub fn has_pending_on_model(&self, model: &str) -> bool {
        self.overlay
            .layer()
            .rows()
            .range(RowKey::new(model, "")..)
            .next()
            .is_some_and(|(k, _)| k.model == model)
    }

    pub fn pending_mutations(&self) -> &[PendingMutation] {
        self.overlay.pending()
    }

    /// Changes with [`Self::pending_mutations`].
    pub fn pending_version(&self) -> u64 {
        self.overlay.version()
    }

    pub fn objects(&self) -> &O {
        &self.objects
    }

    /// Search index delete set per model (union of the index files' `__del`
    /// lists). Only [`Self::index_query`] reads the index (RFC 0003 Phase 3).
    pub fn index_deleted(&self) -> &DeleteSets {
        &self.deleted
    }

    pub fn wal(&self) -> &W {
        &self.wal
    }

    /// Consume the engine and return its stores (e.g. to reopen over the same data).
    pub fn into_stores(self) -> (O, W) {
        (self.objects, self.wal)
    }

    /// Unified read view including the default optimistic overlay as the top LSM layer.
    pub fn view(&self) -> ReadView<'_, O> {
        ReadView::new(
            &self.schema,
            &self.objects,
            &self.manifest,
            &self.footer_cache,
            mem_stack(&self.frozen, &self.memtable),
            vec![self.overlay.layer()],
            mem_masks(&self.frozen, &self.flushed_bases),
            &self.read_caches,
        )
    }

    /// Read view over confirmed state only (immutable segments + confirmed memtable,
    /// with no optimistic or fork overlays).
    pub fn confirmed_view(&self) -> ReadView<'_, O> {
        ReadView::new(
            &self.schema,
            &self.objects,
            &self.manifest,
            &self.footer_cache,
            mem_stack(&self.frozen, &self.memtable),
            Vec::new(),
            mem_masks(&self.frozen, &self.flushed_bases),
            &self.read_caches,
        )
    }

    /// Read view with a named fork/draft overlay mounted as the top LSM layer over
    /// the shared confirmed base.
    pub fn overlay_view(&self, name: &str) -> Result<ReadView<'_, O>> {
        let ov = self
            .named_overlays
            .get(name)
            .ok_or_else(|| Error::OverlayNotFound(name.to_string()))?;
        Ok(ReadView::new(
            &self.schema,
            &self.objects,
            &self.manifest,
            &self.footer_cache,
            mem_stack(&self.frozen, &self.memtable),
            vec![ov.layer()],
            mem_masks(&self.frozen, &self.flushed_bases),
            &self.read_caches,
        ))
    }

    /// Register the handler of a command. A store whose log waits for it
    /// ([`Self::finish_replay`]) goes on with its replay.
    pub fn register_command(
        &mut self,
        name: impl Into<String>,
        handler: impl CommandHandler + 'static,
    ) {
        self.commands.register(name, handler);
        // The next write reports what is still missing.
        let _ = self.finish_replay();
        // Saved writes are put back before the app registers its commands.
        if self.overlay.pending_len() > 0 {
            let _ = self.rebase_default_overlay(&BTreeSet::new());
        }
    }

    // -------------------------------------------------------------------------
    // Named overlays (lightweight forks / drafts / agent sandboxes)
    // -------------------------------------------------------------------------

    /// Create a named overlay sharing the confirmed base (segments + memtable).
    /// When `from_optimistic` is `true`, the new overlay clones the current
    /// default optimistic overlay's pending edits; otherwise it starts clean.
    pub fn create_overlay(&mut self, name: impl Into<String>, from_optimistic: bool) -> Result<()> {
        let name = name.into();
        if name.is_empty() {
            return Err(Error::Validation("overlay name cannot be empty".into()));
        }
        if self.named_overlays.contains_key(&name) {
            return Err(Error::OverlayAlreadyExists(name));
        }
        let ov = if from_optimistic {
            self.overlay.clone()
        } else {
            OptimisticOverlay::new()
        };
        self.named_overlays.insert(name, ov);
        Ok(())
    }

    pub fn list_overlays(&self) -> Vec<String> {
        self.named_overlays.keys().cloned().collect()
    }

    pub fn overlay_pending_mutations(&self, name: &str) -> Result<&[PendingMutation]> {
        self.named_overlays
            .get(name)
            .map(OptimisticOverlay::pending)
            .ok_or_else(|| Error::OverlayNotFound(name.to_string()))
    }

    /// Apply a local mutation into a named fork/draft overlay without affecting
    /// confirmed state, the default optimistic overlay, or any other named overlay.
    pub fn apply_local_to_overlay(
        &mut self,
        name: &str,
        client_event_id: impl Into<String>,
        write: impl Into<LocalWrite>,
    ) -> Result<(PendingMutation, Vec<AffectedRow>)> {
        self.finish_replay()?;
        let confirmed_head = self.manifest.head_seq;
        let schema = &self.schema;
        let memtable = mem_stack(&self.frozen, &self.memtable);
        let objects = &self.objects;
        let manifest = &self.manifest;
        let footer_cache = &self.footer_cache;
        let commands = &self.commands;

        let ov = self
            .named_overlays
            .get_mut(name)
            .ok_or_else(|| Error::OverlayNotFound(name.to_string()))?;

        let (pending, touched) = ov.push_local(
            client_event_id.into(),
            write,
            confirmed_head,
            schema,
            commands,
            |key| overlay_base(memtable, objects, manifest, footer_cache, key),
        )?;

        let view = self.overlay_view(name)?;
        let mut affected = Vec::with_capacity(touched.len());
        for key in touched {
            let deleted = view.get_raw(&key)?.is_none_or(|r| r.is_deleted());
            affected.push(AffectedRow { key, deleted });
        }
        Ok((pending, affected))
    }

    /// Discard a named overlay in O(1), leaving confirmed data and other overlays untouched.
    pub fn discard_overlay(&mut self, name: &str) -> bool {
        self.named_overlays.remove(name).is_some()
    }

    /// Atomically promote a named overlay's pending mutations into the default
    /// optimistic overlay (removing the named overlay on success) and return the
    /// newly enqueued pending mutations plus affected rows for the reactive UI.
    pub fn promote_overlay(&mut self, name: &str) -> Result<(Vec<PendingMutation>, Vec<AffectedRow>)> {
        self.finish_replay()?;
        // A draft forked from the optimistic view carries the default
        // view's pending writes: they stay where they are, once.
        let source_pending: Vec<PendingMutation> = self
            .named_overlays
            .get(name)
            .ok_or_else(|| Error::OverlayNotFound(name.to_string()))?
            .pending()
            .iter()
            .filter(|p| {
                !self
                    .overlay
                    .pending()
                    .iter()
                    .any(|q| q.client_event_id == p.client_event_id)
            })
            .cloned()
            .collect();

        let confirmed_head = self.manifest.head_seq;
        let schema = &self.schema;
        let memtable = mem_stack(&self.frozen, &self.memtable);
        let objects = &self.objects;
        let manifest = &self.manifest;
        let footer_cache = &self.footer_cache;
        let commands = &self.commands;

        // Stage onto a clone so a failing command leaves engine state untouched.
        let mut next_overlay = self.overlay.clone();
        let mut promoted = Vec::with_capacity(source_pending.len());
        let mut touched: BTreeSet<RowKey> = BTreeSet::new();

        for p in source_pending {
            let (new_pending, sub) = next_overlay.push_local(
                p.client_event_id.clone(),
                p,
                confirmed_head,
                schema,
                commands,
                |key| overlay_base(memtable, objects, manifest, footer_cache, key),
            )?;
            promoted.push(new_pending);
            touched.extend(sub);
        }
        for (at, p) in promoted.iter().enumerate() {
            if let Err(e) = self.wal.save_pending(p) {
                for saved in &promoted[..at] {
                    let _ = self.wal.remove_pending(saved.local_seq);
                }
                return Err(e);
            }
        }

        self.overlay = next_overlay;
        self.named_overlays.remove(name);

        let affected = self.affected_rows(touched)?;
        Ok((promoted, affected))
    }

    // -------------------------------------------------------------------------
    // Optimistic writes, server reconciliation, hydration, and compaction
    // -------------------------------------------------------------------------

    /// Apply a local optimistic mutation immediately into the top overlay layer, and save it. A
    /// write that cannot be saved is not applied.
    pub fn apply_local(
        &mut self,
        client_event_id: impl Into<String>,
        write: impl Into<LocalWrite>,
    ) -> Result<(PendingMutation, Vec<AffectedRow>)> {
        self.finish_replay()?;
        let confirmed_head = self.manifest.head_seq;
        let schema = &self.schema;
        let memtable = mem_stack(&self.frozen, &self.memtable);
        let objects = &self.objects;
        let manifest = &self.manifest;
        let footer_cache = &self.footer_cache;

        let (pending, touched) = self.overlay.push_local(
            client_event_id.into(),
            write,
            confirmed_head,
            schema,
            &self.commands,
            |key| overlay_base(memtable, objects, manifest, footer_cache, key),
        )?;
        if let Err(e) = self.wal.save_pending(&pending) {
            self.overlay.drop_pending_where(|p| p.local_seq == pending.local_seq);
            self.rebase_default_overlay(&BTreeSet::new())?;
            return Err(e);
        }

        let affected = self.affected_rows(touched)?;
        Ok((pending, affected))
    }

    /// Apply an authoritative server batch atomically:
    /// 1. Stage server events on a copy of the confirmed memtable (nothing is
    ///    mutated if any event fails to expand or validate).
    /// 2. Persist new events to the hot WAL and the manifest, then swap state.
    /// 3. Drop confirmed and rejected pending mutations.
    /// 4. Rebuild the default overlay and named overlays on the new confirmed state.
    /// 5. Return exact list of affected rows and fields for the reactive UI layer.
    ///
    /// Fails with [`Error::Storage`] until the store is opened again when an
    /// earlier write failed but its events are in the log
    /// ([`Self::commit_authoritative`] too): a reopen replays them, and
    /// another event with their sequence number would be replayed as well.
    pub fn apply_server_batch(&mut self, batch: &ServerBatch) -> Result<Vec<AffectedRow>> {
        self.apply_server_page(batch, Vec::new())
    }

    /// Whether a page's rows, evictions and cursors publish in one manifest swap.
    pub(crate) fn is_atomic_page(batch: &ServerBatch, completions: &[(RowKey, RowState)]) -> bool {
        batch.partition_seqs.is_some() || !batch.evicted_keys.is_empty() || !completions.is_empty()
    }

    pub(crate) fn apply_server_page(&mut self, batch: &ServerBatch, completions: Vec<(RowKey, RowState)>) -> Result<Vec<AffectedRow>> {
        let atomic = Self::is_atomic_page(batch, &completions);
        self.apply_page(batch, completions, atomic)
    }

    /// The rows of partitions other than the one the store holds, reported once each.
    pub fn take_id_clashes(&mut self) -> Vec<IdClash> {
        std::mem::take(&mut self.clashes.found)
            .into_iter()
            .map(|(key, (shown, hidden))| IdClash { key, shown, hidden })
            .collect()
    }

    /// Unconfirmed writes that `evict_rows` or a purge dropped with their row (of any view), or that
    /// a clear or a new schema version dropped, each reported once. No server will see one that was not sent before. A row the server takes away
    /// (`ServerBatch::evicted_keys`) keeps its pending writes: the server answers them.
    pub fn take_dropped_writes(&mut self) -> Vec<DroppedWrite> {
        std::mem::take(&mut self.dropped)
    }

    /// Whether a row of `keys` is held for another partition than the one given with it.
    pub(crate) fn held_elsewhere<'k>(&self, keys: impl Iterator<Item = (BTreeSet<RowKey>, &'k String)>) -> Result<bool> {
        for (keys, pid) in keys {
            for key in keys {
                if self.confirmed_view().get_raw(&key)?.is_some_and(|row| foreign(&row, Some(pid))) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// `atomic` publishes the page's rows, evictions and cursors in one manifest swap. Rows that
    /// replace another partition's need it too: their old version leaves the segments with them.
    fn apply_page(&mut self, batch: &ServerBatch, completions: Vec<(RowKey, RowState)>, atomic: bool) -> Result<Vec<AffectedRow>> {
        self.finish_replay()?;
        self.check_log()?;
        #[cfg(feature = "yrs")]
        for (key, row) in &completions {
            crate::mutation::check_yjs_row(&self.schema, &key.model, row)?;
        }
        let mut touched: BTreeSet<RowKey> = BTreeSet::new();
        let mut done_client_ids: BTreeSet<String> = BTreeSet::new();

        for rej in &batch.rejected {
            done_client_ids.insert(rej.client_event_id.clone());
        }

        let filtered = self.unlogged && batch.source_filtered;
        if atomic { self.finish_jobs()?; }
        let mut clashes = Clashes::default();
        let mut partitions = self.manifest.partition_seqs.clone();
        // Staged rows act as a copy-on-write layer over the memtable: nothing in
        // memtable, WAL, manifest, or overlays changes until every event applied.
        let mut staged = StagedRows::new();
        let mut bases = StagedBases::new();
        let mut head = self.manifest.head_seq;
        let mut new_events = Vec::new();
        for ev in &batch.events {
            done_client_ids.extend(ev.client_event_id.clone());
            if let Some(vector) = &batch.partition_seqs {
                let pid = ev.partition_id.as_ref().ok_or_else(|| Error::Validation("missing event partition".into()))?;
                if vector.get(pid).is_none_or(|seq| *seq < ev.seq) {
                    return Err(Error::Validation("event outside covered prefix".into()));
                }
                let cursor = partitions.entry(pid.clone()).or_default();
                if ev.seq <= *cursor { continue; }
                *cursor = ev.seq;
            } else if ev.seq <= head && !filtered {
                // The unlogged host already filters by source cursor. The
                // aggregate head never participates in a source's field clocks.
                continue;
            }
            let expanded = stage_event(
                &mut staged,
                &mut bases,
                mem_stack(&self.frozen, &self.memtable),
                &self.objects,
                &self.manifest,
                &self.footer_cache,
                &self.commands,
                Some(&self.schema),
                ev,
                &mut clashes,
            )?;
            if clashes.replaced && !atomic {
                return self.apply_page(batch, completions, true);
            }
            head = head.max(ev.seq);
            if !self.unlogged && !atomic { new_events.push(logged_event(ev, expanded).into_owned()); }
        }

        // Before the rows: a write the replica contains must not be sent again after a restart.
        self.forget_saved(&done_client_ids)?;
        if atomic {
            // A point read may be ahead of the page. Join its field clocks
            // without advancing the cursor beyond the events we received.
            for (key, base) in completions {
                match staged.get_mut(&key) {
                    Some(row) if foreign(row, base.partition.as_ref()) => {
                        if clashes.prefers(&key, row, &base) { *row = base; }
                    }
                    Some(row) => row.merge_from(&base),
                    // The page's own version of the row lost to another partition's.
                    None if clashes.skipped.contains(&key) => {
                        let mut row = self.get_raw_confirmed(&key.model, &key.id)?.unwrap_or_else(RowState::absent);
                        if !foreign(&row, base.partition.as_ref()) {
                            row.merge_from(&base);
                        } else if clashes.prefers(&key, &row, &base) {
                            row = base;
                        }
                        staged.insert(key, row);
                    }
                    None => return Err(Error::Validation("unexpected completion".into())),
                }
            }
            let mut keys = BTreeSet::new();
            let mut evicted = Vec::new();
            let mut advanced = Vec::new();
            if let Some(vector) = &batch.partition_seqs {
                for (pid, seq) in vector {
                    let old = self.manifest.partition_seqs.get(pid).copied().unwrap_or(0);
                    if *seq > old { advanced.push(pid); }
                    partitions.insert(pid.clone(), old.max(*seq));
                }
            }
            for eviction in &batch.evicted_keys {
                let key = &eviction.key;
                let (owner, after, through) = if filtered {
                    // OPFS keeps source cursors outside the engine and already
                    // checked this interval against the corresponding cursor.
                    (eviction.partition_id.as_ref(), 0, eviction.seq)
                } else if let Some(vector) = &batch.partition_seqs {
                    let pid = match (&eviction.partition_id, advanced.as_slice()) {
                        (Some(pid), _) => pid,
                        (None, []) => continue,
                        (None, [pid]) => *pid,
                        _ => return Err(Error::Validation("ambiguous eviction partition".into())),
                    };
                    let through = vector.get(pid).ok_or_else(|| Error::Validation("missing eviction partition".into()))?;
                    (Some(pid), self.manifest.partition_seqs.get(pid).copied().unwrap_or(0), *through)
                } else {
                    (None, self.manifest.head_seq, batch.head_seq)
                };
                let seq = eviction.seq;
                if seq > through { return Err(Error::Validation("eviction outside covered prefix".into())); }
                if seq <= after { continue; }
                let existing;
                let row = match staged.get(key) {
                    Some(row) => Some(row),
                    None => {
                        existing = self.get_raw_confirmed(&key.model, &key.id)?;
                        existing.as_ref()
                    }
                };
                if row.is_some_and(|row| row.updated_seq > seq || owner.zip(row.partition.as_ref()).is_some_and(|(p, q)| p != q)) {
                    continue;
                }
                keys.insert(key.clone());
                staged.remove(key);
                evicted.push((key.clone(), (owner.cloned(), seq)));
            }
            let affected = self.publish_rows(keys, staged.into_iter().collect(), Some((head.max(batch.head_seq), partitions)))?;
            self.evicted.extend(evicted);
            if self.evicted.len() > EVICTED_KEPT {
                self.expire_reads();
            }
            self.clashes.report(clashes);
            touched.extend(affected.into_iter().map(|r| r.key));
        } else {
            if !new_events.is_empty() {
                self.append_to_log(&new_events)?;
            }
            self.save_head(head.max(batch.head_seq))?;
            touched.extend(self.commit_staged(staged));
            self.flushed_bases.commit(&self.schema, bases);
            self.clashes.report(clashes);
        }

        if self.overlay.pending_len() > 0 || !self.overlay.layer().is_empty() {
            touched.extend(self.rebase_default_overlay(&done_client_ids)?);
        }
        // A draft forked from the optimistic view holds copies of the default
        // view's writes: settled ones leave it too (the confirmed state now
        // contains them, or the server refused them).
        self.rebase_named_overlays_settling(&done_client_ids)?;
        if let Some(Load { settled, .. }) = &mut self.load {
            settled.confirmed.extend(batch.events.iter().filter_map(|ev| ev.client_event_id.clone()));
            settled.rejected.extend(batch.rejected.iter().cloned());
        }

        self.affected_rows(touched)
    }

    /// Remove the pending writes `done` from the store.
    fn forget_saved(&self, done: &BTreeSet<String>) -> Result<()> {
        for p in self.overlay.pending().iter().filter(|p| done.contains(&p.client_event_id)) {
            self.wal.remove_pending(p.local_seq)?;
        }
        Ok(())
    }

    /// Merge snapshot rows from a bootstrap or partial load into confirmed state
    /// (even when their `updated_seq <= head_seq`), then rebase any pending overlays.
    ///
    /// Rows join the confirmed memtable decoded, with their posting keys,
    /// like rows of applied server events: no segment and no index file. The
    /// next [`Self::flush_l0`] writes them to the L0 segment and indexes them
    /// (RFC 0003 section 8.4); until then they are part of the index tail.
    /// For reopen they are written as one replay object of encoded rows (no
    /// compression, no index) named by a [`ReplayRecord`] in the same
    /// manifest save that records the new head.
    pub fn hydrate_rows(
        &mut self,
        rows: &[(RowKey, RowState)],
        head_seq: Option<u64>,
    ) -> Result<Vec<AffectedRow>> {
        if self.unlogged {
            // No replay object to keep: the rows need no encoding.
            return self.hydrate_decoded(rows.to_vec(), None, head_seq, true);
        }
        self.hydrate_rows_frame(encode_rows(rows.iter().map(|(k, r)| (k, r))), head_seq)
    }

    /// [`Self::hydrate_rows`] for rows that arrive encoded as a rows frame
    /// ([`crate::encode_rows`], e.g. across the WASM boundary): the frame
    /// itself becomes the replay object, so rows are decoded once and never
    /// re-encoded.
    pub fn hydrate_rows_frame(
        &mut self,
        frame: Vec<u8>,
        head_seq: Option<u64>,
    ) -> Result<Vec<AffectedRow>> {
        let rows = decode_rows(&frame)?;
        self.hydrate_decoded(rows, Some(frame), head_seq, true)
    }

    /// A slice can contain rows newer than the last replicated prefix. Keep
    /// their field clocks without certifying coverage of unrelated events.
    pub fn hydrate_partial_rows(&mut self, rows: Vec<(RowKey, RowState)>) -> Result<Vec<AffectedRow>> {
        self.hydrate_decoded(rows, None, None, false)
    }

    /// Hydrate decoded `rows`; `frame` is their encoding, kept as the replay
    /// object unless the engine is unlogged.
    fn hydrate_decoded(
        &mut self,
        rows: Vec<(RowKey, RowState)>,
        mut frame: Option<Vec<u8>>,
        head_seq: Option<u64>,
        advance_from_rows: bool,
    ) -> Result<Vec<AffectedRow>> {
        self.finish_replay()?;
        #[cfg(feature = "yrs")]
        for (key, row) in &rows {
            crate::mutation::check_yjs_row(&self.schema, &key.model, row)?;
        }
        let mut touched: BTreeSet<RowKey> = BTreeSet::new();
        let mut max_seq = 0u64;
        let given = rows.len();
        let rows = if self.evicted.is_empty() { rows } else { rows.into_iter().filter(|(k, row)| !self.taken(k, row)).collect() };
        let mut clashes = Clashes::default();
        let (rows, replacing) = self.settle_clashes(rows, &mut clashes)?;
        if rows.len() < given {
            frame = None;
        }
        for (key, row) in &rows {
            if advance_from_rows {
                max_seq = max_seq.max(row.updated_seq);
            }
            touched.insert(key.clone());
        }
        // Every fallible read and write happens before memory changes.
        if !replacing.is_empty() {
            self.finish_jobs()?;
            let keys = replacing.iter().map(|(k, _)| k.clone()).collect();
            let cursors = advance_from_rows.then(|| self.cursors_with(&replacing));
            touched.extend(self.publish_rows(keys, replacing, cursors)?.into_iter().map(|r| r.key));
        }
        self.clashes.report(clashes);
        let bases = self.read_hydration_bases(&rows)?;
        let target = self.manifest.head_seq.max(max_seq).max(head_seq.unwrap_or(0));
        if !rows.is_empty() || target > self.manifest.head_seq {
            let mut next_manifest = self.manifest.clone();
            next_manifest.head_seq = target;
            if !rows.is_empty() && !self.unlogged {
                next_manifest.generation += 1;
                let object = self.replay_object_id(next_manifest.generation);
                let frame = frame.unwrap_or_else(|| encode_rows(rows.iter().map(|(k, r)| (k, r))));
                self.objects.put(&object, frame)?;
                next_manifest.replay.push(ReplayRecord {
                    seq: self.manifest.head_seq,
                    kind: ReplayKind::Rows,
                    object,
                    count: rows.len() as u64,
                });
            }
            self.save_manifest(&next_manifest)?;
            self.manifest = next_manifest;
        }
        if !self.unlogged {
            self.replay_logged += rows.len();
        }
        self.merge_hydrated(rows, bases);
        self.run_due_jobs()?;

        self.rebase_all_overlays(&mut touched)?;
        self.affected_rows(touched)
    }

    /// Affected rows for the reactive layer: each touched key and whether it
    /// is now absent or deleted in [`Self::view`]. A memtable row contains
    /// its flushed state, so it decides without reading segments or cloning
    /// the row.
    fn affected_rows(&self, touched: BTreeSet<RowKey>) -> Result<Vec<AffectedRow>> {
        let mut out = Vec::with_capacity(touched.len());
        for key in touched {
            let deleted = match self
                .overlay
                .layer()
                .get(&key)
                .or_else(|| mem_stack(&self.frozen, &self.memtable).get(&key))
            {
                Some(row) => row.is_deleted(),
                None => self.view().get_raw(&key)?.is_none_or(|r| r.is_deleted()),
            };
            out.push(AffectedRow { key, deleted });
        }
        Ok(out)
    }

    /// One row per ID out of `rows` and the rows held, for IDs that several partitions use:
    /// the rows to merge as usual, and those that replace a held row of another partition.
    #[allow(clippy::type_complexity)]
    fn settle_clashes(
        &self,
        rows: Vec<(RowKey, RowState)>,
        clashes: &mut Clashes,
    ) -> Result<(Vec<(RowKey, RowState)>, Vec<(RowKey, RowState)>)> {
        if rows.iter().all(|(_, row)| row.partition.is_none()) {
            return Ok((rows, Vec::new()));
        }
        let rows = clashes.one_per_id(rows);
        let mut merging = Vec::with_capacity(rows.len());
        let mut replacing = Vec::new();
        let view = self.confirmed_view();
        for (key, row) in rows {
            let held = if row.partition.is_some() { view.get_raw(&key)? } else { None };
            match held {
                Some(held) if foreign(&held, row.partition.as_ref()) => {
                    if clashes.prefers(&key, &held, &row) {
                        replacing.push((key, row));
                    }
                }
                _ => merging.push((key, row)),
            }
        }
        Ok((merging, replacing))
    }

    /// For each hydrated row not in the memtable: its flushed state and the
    /// flushed base the document id rule needs at flush time.
    fn read_hydration_bases(
        &self,
        rows: &[(RowKey, RowState)],
    ) -> Result<Vec<Option<HydrationBase>>> {
        let mem = mem_stack(&self.frozen, &self.memtable);
        rows.iter()
            .map(|(key, _)| {
                if mem.contains_key(key) {
                    return Ok(None);
                }
                let found = get_flushed_row_with_doc_id(
                    &self.objects,
                    &self.manifest,
                    &self.footer_cache,
                    key,
                )?;
                Ok(Some((found.as_ref().map(|(r, _)| r.clone()), indexed_base(found))))
            })
            .collect()
    }

    /// Merge hydrated rows into the memtable (infallible): a row joins its
    /// memtable version, or else its flushed state, so every memtable row
    /// keeps containing its flushed state.
    fn merge_hydrated(
        &mut self,
        rows: Vec<(RowKey, RowState)>,
        bases: Vec<Option<(Option<RowState>, FlushedBase)>>,
    ) {
        for ((key, row), base) in rows.into_iter().zip(bases) {
            let merged = match (mem_stack(&self.frozen, &self.memtable).row(&key), base) {
                (Some(mut m), _) => {
                    m.merge_from(&row);
                    m
                }
                (None, Some((flushed, base))) => {
                    self.flushed_bases.insert_if_absent(&self.schema, key.clone(), base);
                    match flushed {
                        Some(mut f) => {
                            f.merge_from(&row);
                            f
                        }
                        None => row,
                    }
                }
                // A duplicate key of the same call: its first copy is in the
                // memtable by now.
                (None, None) => row,
            };
            self.mem_upsert(key, merged);
        }
    }

    /// Object id of a replay record first named by the manifest of
    /// `generation` (unique across reopen, like segment ids).
    fn replay_object_id(&mut self, generation: u64) -> String {
        let id = format!("rep-{:06}-g{generation}", self.next_segment_num);
        self.next_segment_num += 1;
        id
    }

    /// Write the memtable as one [`ReplayKind::Checkpoint`] record at the
    /// current head, drop the other records and trim the WAL up to the head
    /// (the checkpoint job run to completion). The engine also checkpoints
    /// on its own once the replay log holds more than twice the memtable
    /// plus [`CHECKPOINT_SLACK`] entries ([`Self::due_job`]): hydrations,
    /// evictions and WAL events of a host that never flushes then cost
    /// memory in proportion to the rows it holds.
    pub fn checkpoint_memtable(&mut self) -> Result<()> {
        self.finish_jobs()?;
        self.run_job(JobRequest::Checkpoint, None)?;
        Ok(())
    }

    /// Commit a server-side mutation directly (used by the Sequencer), assigning
    /// the next global `seq`, expanding any semantic command, appending to WAL,
    /// and returning the `CommittedEvent`.
    pub fn commit_authoritative(
        &mut self,
        client_event_id: Option<String>,
        op: MutationOp,
    ) -> Result<CommittedEvent> {
        self.finish_replay()?;
        self.check_log()?;
        let seq = self.manifest.head_seq + 1;
        let ev = CommittedEvent::new(seq, client_event_id, op);
        let mut staged = StagedRows::new();
        let mut bases = StagedBases::new();
        let expanded = stage_event(
            &mut staged,
            &mut bases,
            mem_stack(&self.frozen, &self.memtable),
            &self.objects,
            &self.manifest,
            &self.footer_cache,
            &self.commands,
            Some(&self.schema),
            &ev,
            &mut Clashes::default(),
        )?;
        if !self.unlogged {
            self.append_to_log(std::slice::from_ref(logged_event(&ev, expanded).as_ref()))?;
        }
        self.save_head(seq)?;
        self.commit_staged(staged);
        self.flushed_bases.commit(&self.schema, bases);
        Ok(ev)
    }

    /// Append events past the head to the WAL.
    fn append_to_log(&mut self, events: &[CommittedEvent]) -> Result<()> {
        if let Err(e) = self.wal.append(events) {
            self.note_log_ahead();
            return Err(e);
        }
        self.replay_logged += events.len();
        Ok(())
    }

    /// Save the manifest with another head: it differs in its head only, so
    /// it is saved in place (no copy of the manifest per commit), and put
    /// back if the save fails.
    fn save_head(&mut self, head: u64) -> Result<()> {
        let prev = std::mem::replace(&mut self.manifest.head_seq, head);
        if let Err(e) = self.save_manifest(&self.manifest) {
            self.manifest.head_seq = prev;
            self.note_log_ahead();
            return Err(e);
        }
        Ok(())
    }

    /// After a write failed: whether the WAL kept an event of it, or cannot
    /// tell.
    fn note_log_ahead(&mut self) {
        if !self.unlogged {
            let head = self.manifest.head_seq;
            self.log_ahead = self.wal.read_from(head).map_or(true, |events| !events.is_empty());
        }
    }

    /// Refuse a write that takes sequence numbers while the WAL holds events
    /// the engine does not. Taking them out again could fail like the write
    /// did (and a store of immutable objects cannot), and applying them here
    /// would move the head under a caller that already numbered its events.
    fn check_log(&self) -> Result<()> {
        if self.log_ahead {
            return Err(Error::Storage(
                "an earlier write failed, but the log kept it: open the store again".into(),
            ));
        }
        Ok(())
    }

    /// Flush the confirmed memtable to an immutable L0 segment in `ObjectStore`,
    /// write one L0 search-index file for the rows whose index entries changed
    /// (none when nothing changed), save the manifest once, and trim the hot
    /// WAL: the flush job ([`JobRequest::Flush`]) run to completion, then
    /// the index run merges it makes due. A crash before the save leaves
    /// only orphan objects. Returns the last segment written (a frozen
    /// memtable left by an abandoned flush is written first).
    pub fn flush_l0(&mut self) -> Result<Option<SegmentMeta>> {
        self.finish_replay()?;
        while self.job.is_some() {
            self.step_job(&mut StepBudget::unlimited())?;
        }
        let mut last = None;
        while self.frozen.is_some() || !self.memtable.is_empty() {
            match self.run_job(JobRequest::Flush, None)? {
                Some(done) => last = done.segment,
                None => break,
            }
        }
        self.stored = Some(self.current_cover());
        self.run_due_jobs()?;
        Ok(last)
    }

    /// Import a pre-built segment (e.g. a server-built bootstrap slice downloaded
    /// from R2/edge cache) directly into local storage and manifest.
    ///
    /// Document ids are local to one storage root, so ids inside `bytes` are
    /// ignored: the rows are decoded and the segment is rebuilt under
    /// `segment_id` (refused when the store has an object of that name) with local ids, applying the document id rule against the
    /// rows they merge into (a shadowed row's id goes to the delete set when
    /// its index entries change).
    ///
    /// `bytes` come from outside the store, so they are a segment written
    /// without a block transformer whatever this engine's is (a transformed
    /// segment is bound to its store's key and to its id there); the
    /// segment the engine writes from them goes through its transformer.
    pub fn import_segment(
        &mut self,
        bytes: Vec<u8>,
        segment_id: impl Into<String>,
        level: u8,
    ) -> Result<SegmentMeta> {
        let seg_id = segment_id.into();
        self.finish_jobs()?;
        if jobs::named_objects(&self.manifest).contains(&seg_id) {
            return Err(Error::Validation(format!("the store already has an object '{seg_id}'")));
        }
        let scratch = MemoryObjectStore::new();
        scratch.put("import", bytes)?;
        let footer = SegmentReader::read_footer(&scratch, "import")?;
        let schema_version = footer.schema_version;
        let rows: BTreeMap<RowKey, RowState> =
            SegmentReader::iter_rows(&scratch, "import".to_string(), footer).collect::<Result<_>>()?;

        self.release_segment_id(&seg_id);

        let mut num = self.next_segment_num;
        let mut next_manifest = self.manifest.clone();
        next_manifest.generation += 1;
        let staged = self.stage_incoming_segment(
            &seg_id,
            level,
            schema_version,
            &rows,
            &mut next_manifest,
            &mut num,
        )?;
        let meta = staged.meta.clone();
        // Imported segments are not WAL flushes: advancing `flushed_seq` here
        // would make reopen skip unflushed WAL events at or below `max_seq`.
        next_manifest.head_seq = next_manifest.head_seq.max(meta.max_seq);
        next_manifest.segments.push(meta.clone());
        self.save_manifest(&next_manifest)?;
        self.manifest = next_manifest;
        self.next_segment_num = num;
        self.commit_incoming(seg_id, staged);

        if self.overlay.pending_len() > 0 {
            self.rebase_default_overlay(&BTreeSet::new())?;
        }
        self.rebase_named_overlays()?;
        self.run_due_jobs()?;
        Ok(meta)
    }

    /// Write a segment of rows that arrive outside the WAL (hydration,
    /// import) under `seg_id`, applying the document id rule to each row
    /// against its flushed state, and stage the index file in
    /// `next_manifest` (whose generation the caller already bumped). Nothing
    /// is saved and no in-memory state changes.
    fn stage_incoming_segment(
        &self,
        seg_id: &str,
        level: u8,
        schema_version: u32,
        rows: &BTreeMap<RowKey, RowState>,
        next_manifest: &mut Manifest,
        num: &mut u64,
    ) -> Result<StagedIncoming> {
        let mut changes = DocChanges::new(&self.schema, &self.manifest.index)
            .with_block_transformer(self.block_transformer().clone());
        let mut doc_ids = BTreeMap::new();
        let mut refresh = Vec::new();
        for (key, row) in rows {
            let found =
                get_flushed_row_with_doc_id(&self.objects, &self.manifest, &self.footer_cache, key)?;
            let new_state: Cow<'_, RowState> = match &found {
                Some((flushed, _)) => {
                    let mut n = flushed.clone();
                    n.merge_from(row);
                    Cow::Owned(n)
                }
                None => Cow::Borrowed(row),
            };
            let id = changes.apply(key, indexed_old(&found), &new_state);
            if let Some(id) = id {
                doc_ids.insert(key.clone(), id);
            }
            if mem_stack(&self.frozen, &self.memtable).contains_key(key) {
                let flushed = new_state.into_owned();
                let base = id.map(|id| (flushed.clone(), id));
                refresh.push((key.clone(), flushed, base));
            }
        }
        let (bytes, meta) = self
            .segment_builder(schema_version)
            .try_build_with_doc_ids(seg_id, level, rows, &doc_ids, &self.schema)?;
        self.objects.put(seg_id, bytes)?;
        let footer = self.footer_cache.read(&self.objects, seg_id)?;
        let publish = publish_changes(&self.objects, &self.deleted, next_manifest, &mut changes, num)?;
        Ok(StagedIncoming {
            meta,
            footer,
            publish,
            refresh,
        })
    }

    /// Install a [`StagedIncoming`] after its manifest was saved: memtable
    /// rows over the new segment absorb their new flushed state (reads do not
    /// change: they already merged it) and their flushed base is replaced.
    fn commit_incoming(&mut self, seg_id: String, staged: StagedIncoming) {
        self.deleted = staged.publish.deleted;
        self.cache_footer(seg_id, staged.footer);
        self.refresh_memtable(staged.refresh);
        delete_objects(&self.objects, &staged.publish.obsolete);
    }

    fn refresh_memtable(&mut self, refresh: Vec<(RowKey, RowState, FlushedBase)>) {
        for (key, flushed, base) in refresh {
            if let Some(mem) = self.memtable.row(&key) {
                let mut row = flushed;
                row.merge_from(&mem);
                self.mem_upsert(key.clone(), row);
            }
            self.flushed_bases.insert(&self.schema, key, base);
        }
    }

    /// Run streaming k-way compaction across all active segments into a single
    /// level-1 segment and atomically swap the manifest.
    ///
    /// Plain compaction never migrates: when segments carry mixed schema
    /// versions (e.g. an older imported snapshot), only segments at the newest
    /// version are merged, and tombstones are kept because an excluded older
    /// segment may still hold the row they shadow. Use
    /// `compact_all_with_migrations` to fold older segments in.
    ///
    /// Rows keep their document ids (the larger id of their merged versions).
    /// The search index is merged whole in the same manifest save: deleted
    /// postings and the `__del` lists are dropped and the delete set empties.
    pub fn compact_all(
        &mut self,
        tombstone_watermark: u64,
        crdt_merger: Option<&dyn CrdtMerger>,
    ) -> Result<Option<SegmentMeta>> {
        self.finish_jobs()?;
        let done = self.run_job(
            JobRequest::Compact {
                tombstone_watermark,
            },
            crdt_merger,
        )?;
        let Some(done) = done else {
            return Ok(None);
        };
        // The index merged whole, as in one save before jobs.
        if let Some(req) = self.followup.take() {
            self.run_job(req, None)?;
        }
        self.run_due_jobs()?;
        Ok(done.segment)
    }

    /// Compact and forward-migrate all segments (even a single outdated segment)
    /// to `target_schema_version`, rebuilding posting lists and sync-group indexes
    /// under `new_schema`.
    ///
    /// Index entries can change under the new schema, so the search index is
    /// rebuilt from the flushed rows (RFC 0003 section 8.3). When segments are
    /// rewritten the id space is compacted: live rows are renumbered from 0
    /// per model in key order. When nothing is rewritten, rows keep their ids.
    pub fn compact_all_with_migrations(
        &mut self,
        new_schema: SchemaDescriptor,
        target_schema_version: u32,
        migrations: &[MigrationIR],
        tombstone_watermark: u64,
        crdt_merger: Option<&dyn CrdtMerger>,
    ) -> Result<Option<SegmentMeta>> {
        let target_ver = target_schema_version.max(1);
        self.finish_jobs()?;
        self.followup = None;
        self.schema = new_schema;
        // In-memory postings follow the schema (the old executor missed rows
        // here: memtable postings kept the old schema's keys).
        self.memtable.reindex(&self.schema);
        self.overlay.reindex(&self.schema);
        for ov in self.named_overlays.values_mut() {
            ov.reindex(&self.schema);
        }
        self.flushed_bases.relens(&self.schema);
        self.fit_coverage();
        self.stored = None;
        let has_outdated = self
            .manifest
            .segments
            .iter()
            .any(|s| s.schema_version < target_ver);
        if self.manifest.segments.is_empty()
            || (self.manifest.segments.len() < 2 && !has_outdated)
        {
            let mut num = self.next_segment_num;
            let mut next_manifest = self.manifest.clone();
            next_manifest.schema_version = target_ver;
            next_manifest.generation += 1;
            let obsolete = self.reindex_keeping_ids(&mut next_manifest, &mut num)?;
            self.save_manifest(&next_manifest)?;
            self.manifest = next_manifest;
            self.next_segment_num = num;
            self.deleted = DeleteSets::new();
            delete_objects(&self.objects, &obsolete);
            return Ok(None);
        }

        let expected_gen = self.manifest.generation;
        let remove_ids: Vec<String> = self.manifest.segments.iter().map(|s| s.id.clone()).collect();
        let out_id = format!(
            "seg-l1-{:06}-g{}-v{}",
            self.next_segment_num,
            expected_gen + 1,
            target_ver
        );
        let mut num = self.next_segment_num + 1;

        let default_merger = BuiltInCrdtMerger::new(&self.schema);
        let merger: &dyn CrdtMerger = crdt_merger.unwrap_or(&default_merger);

        let merged = compact_segment_rows(
            &self.objects,
            &remove_ids,
            tombstone_watermark,
            merger,
            Some(target_ver),
            migrations,
            self.block_transformer(),
        )?;
        // Renumber: live rows get ids 0.. per model in key order.
        let mut next_doc_id: BTreeMap<String, u64> = BTreeMap::new();
        let mut doc_ids = BTreeMap::new();
        let mut docs = Vec::new();
        for (key, row) in &merged.rows {
            if let Some(e) = DocEntries::of(&self.schema, &key.model, row) {
                let next = next_doc_id.entry(key.model.clone()).or_insert(0);
                doc_ids.insert(key.clone(), *next);
                docs.push((key.clone(), *next, e));
                *next += 1;
            }
        }
        let (bytes, meta) = self
            .segment_builder(merged.schema_version)
            .try_build_with_doc_ids(&out_id, 1, &merged.rows, &doc_ids, &self.schema)?;
        self.objects.put(&out_id, bytes)?;
        let footer = self.footer_cache.read(&self.objects, &out_id)?;

        let mut next_manifest = self.manifest.clone();
        next_manifest.apply_compaction(
            expected_gen,
            &remove_ids,
            vec![meta.clone()],
            Some(tombstone_watermark),
        )?;
        next_manifest.schema_version = target_ver;
        let generation = next_manifest.generation;
        let file_id = index_file_ids(&mut num, generation)();
        let file = build_full_index(&self.schema, docs, &file_id, self.block_transformer())?;
        let obsolete: Vec<String> =
            self.manifest.index.files().map(|f| index_object_key(&f.id)).collect();
        let tier = rebuild_tier(&self.manifest.index.runs);
        next_manifest.index = IndexManifest {
            runs: Vec::new(),
            stats: recount_stats(&self.schema, merged.rows.iter()),
            next_doc_id,
        };
        if let Some((bytes, file_meta)) = file {
            self.objects.put(&index_object_key(&file_meta.id), bytes)?;
            next_manifest.index.runs.extend(IndexRun::new(tier, vec![file_meta]));
        }
        self.save_manifest(&next_manifest)?;
        self.manifest = next_manifest;
        self.next_segment_num = num;
        self.deleted = DeleteSets::new();
        self.cache_footer(out_id.clone(), footer);

        for old_id in &remove_ids {
            let _ = self.objects.delete(old_id);
            self.forget_footer(old_id);
        }
        delete_objects(&self.objects, &obsolete);
        self.refresh_all_flushed_bases()?;

        if self.overlay.pending_len() > 0 {
            self.rebase_default_overlay(&BTreeSet::new())?;
        }
        self.rebase_named_overlays()?;

        Ok(Some(meta))
    }

    /// Rebuild the index from the flushed rows under the current schema,
    /// keeping every row's document id, into `next_manifest`. Returns the
    /// object keys of the replaced files.
    fn reindex_keeping_ids(
        &self,
        next_manifest: &mut Manifest,
        num: &mut u64,
    ) -> Result<Vec<String>> {
        let mut rows: BTreeMap<RowKey, (RowState, Option<u64>)> = BTreeMap::new();
        for seg in &self.manifest.segments {
            let footer = self.segment_footer(&seg.id)?;
            for res in SegmentReader::iter_rows_with_doc_ids(&self.objects, seg.id.clone(), footer) {
                let (k, v, id) = res?;
                match rows.get_mut(&k) {
                    Some((row, rid)) => {
                        row.merge_from(&v);
                        *rid = (*rid).max(id);
                    }
                    None => {
                        rows.insert(k, (v, id));
                    }
                }
            }
        }
        let mut next_doc_id = self.manifest.index.next_doc_id.clone();
        let mut docs = Vec::new();
        let mut live = Vec::new();
        for (key, (row, id)) in &rows {
            let Some(id) = *id else { continue };
            if let Some(e) = DocEntries::of(&self.schema, &key.model, row) {
                let next = next_doc_id.entry(key.model.clone()).or_insert(0);
                *next = (*next).max(id + 1);
                docs.push((key.clone(), id, e));
                live.push((key, row));
            }
        }
        let generation = next_manifest.generation;
        let file_id = index_file_ids(num, generation)();
        let file = build_full_index(&self.schema, docs, &file_id, self.block_transformer())?;
        let tier = rebuild_tier(&self.manifest.index.runs);
        next_manifest.index = IndexManifest {
            runs: Vec::new(),
            stats: recount_stats(&self.schema, live),
            next_doc_id,
        };
        if let Some((bytes, meta)) = file {
            self.objects.put(&index_object_key(&meta.id), bytes)?;
            next_manifest.index.runs.extend(IndexRun::new(tier, vec![meta]));
        }
        Ok(self
            .manifest
            .index
            .files()
            .map(|f| index_object_key(&f.id))
            .collect())
    }

    /// Re-read the flushed base of every memtable row (after segments were
    /// rewritten under a migration) and merge it into the memtable row.
    fn refresh_all_flushed_bases(&mut self) -> Result<()> {
        // Renumbered ids: a row's old id may be another row's new one, so
        // start from no bases (every memtable row gets its base again).
        self.flushed_bases.clear();
        let mut refresh = Vec::new();
        for key in self.memtable.rows().keys() {
            if let Some((row, id)) =
                get_flushed_row_with_doc_id(&self.objects, &self.manifest, &self.footer_cache, key)?
            {
                let base = indexed_base(Some((row.clone(), id)));
                refresh.push((key.clone(), row, base));
            } else {
                self.flushed_bases.insert(&self.schema, key.clone(), None);
            }
        }
        self.refresh_memtable(refresh);
        Ok(())
    }
    /// The rows `op` writes if it were applied on top of `view` now: the
    /// keys of its expansion (commands run against the view's rows, inner
    /// ops of a batch in order). `None` when it cannot be expanded (an
    /// unknown command); a caller predicting changed rows then assumes any.
    pub fn op_row_keys(&self, op: &MutationOp, view: TailView<'_>) -> Option<BTreeSet<RowKey>> {
        if !matches!(op, MutationOp::Command { .. } | MutationOp::Batch { .. }) {
            return Some(BTreeSet::from([op.row_key()]));
        }
        let read = self.tail_view(view).ok()?;
        let lookup = |k: &RowKey| read.get_raw(k);
        let ops = self.commands.expand(op, self.manifest.head_seq + 1, &lookup).ok()?;
        let mut keys: BTreeSet<RowKey> = ops.iter().map(MutationOp::row_key).collect();
        keys.insert(op.row_key());
        Some(keys)
    }

    /// The read view a [`TailView`] names.
    pub fn tail_view(&self, view: TailView<'_>) -> Result<ReadView<'_, O>> {
        match view {
            TailView::Confirmed => Ok(self.confirmed_view()),
            TailView::Optimistic => Ok(self.view()),
            TailView::Overlay(name) => self.overlay_view(name),
        }
    }

    /// The rows of `view` the index does not hold: every memtable row and,
    /// for an overlay view, every row of that overlay, with its state in the
    /// view (tombstones included).
    pub fn tail_rows(&self, view: TailView<'_>) -> Result<Vec<(RowKey, RowState)>> {
        let read = self.tail_view(view)?;
        let mut keys: BTreeSet<&RowKey> = mem_stack(&self.frozen, &self.memtable)
            .layers()
            .flat_map(|l| l.rows().keys())
            .collect();
        match view {
            TailView::Confirmed => {}
            TailView::Optimistic => keys.extend(self.overlay.overlay_rows().keys()),
            TailView::Overlay(name) => {
                if let Some(ov) = self.named_overlays.get(name) {
                    keys.extend(ov.overlay_rows().keys());
                }
            }
        }
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(row) = read.get_raw(key)? {
                out.push((key.clone(), row));
            }
        }
        Ok(out)
    }

    /// Document ids and statistics of the flushed versions the memtable
    /// supersedes (what a query of this engine masks).
    pub fn tail_masks(&self) -> &TailMasks {
        &self.flushed_bases.masks
    }

    /// Every memtable row with a live flushed version masks its document
    /// id (tests).
    #[cfg(test)]
    pub(crate) fn assert_tail_masks(&self) {
        let mem = mem_stack(&self.frozen, &self.memtable);
        for key in mem.layers().flat_map(|l| l.rows().keys()) {
            let found =
                get_flushed_row_with_doc_id(&self.objects, &self.manifest, &self.footer_cache, key)
                    .unwrap();
            if let Some((row, Some(id))) = found {
                if !row.is_deleted() {
                    let masked = mem_masks(&self.frozen, &self.flushed_bases)
                        .iter()
                        .flatten()
                        .any(|m| m.ids.get(&key.model).is_some_and(|m| m.contains(id)));
                    assert!(masked, "{key:?} flushed doc {id} is not masked");
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Confirmed-state export, eviction, and reset (Sequencer / Compactor APIs)
    // -------------------------------------------------------------------------

    /// Confirmed row (segments + memtable, no overlays) including tombstones.
    pub fn get_raw_confirmed(&self, model: &str, id: &str) -> Result<Option<RowState>> {
        self.confirmed_view().get_raw(&RowKey::new(model, id))
    }

    /// The flushed state as a reopened store restores it (RFC 0004 section
    /// 10.6): the manifest with its replay log dropped and its head at the
    /// last flush, so a store opened from it and [`Self::stored_object_keys`]
    /// holds exactly what segments and index files hold, and says what those
    /// cover. The memtable and the WAL after the flush are not in it: their
    /// events come again from the server (a catch-up from the cursors in it).
    /// `None` when the segments are not a whole replica: flush first.
    pub fn stored_manifest(&self) -> Option<Manifest> {
        let jobs::Stored { coverage, partition_seqs } = self.stored.clone()?;
        if coverage.groups.is_none() && self.manifest.coverage.groups.is_some() {
            return None;
        }
        let mut m = Manifest { coverage, partition_seqs, ..self.manifest.clone() };
        m.replay.clear();
        m.head_seq = m.flushed_seq;
        Some(m)
    }

    fn current_cover(&self) -> jobs::Stored {
        jobs::Stored { coverage: self.manifest.coverage.clone(), partition_seqs: self.manifest.partition_seqs.clone() }
    }

    /// The objects [`Self::stored_manifest`] names: segments and index files.
    pub fn stored_object_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.manifest.segments.iter().map(|s| s.id.clone()).collect();
        keys.extend(self.manifest.index.files().map(|f| index_object_key(&f.id)));
        keys
    }

    /// Row `key` in `view` when its confirmed state is `base` (a server
    /// answer for a row this engine does not hold whole, RFC 0004 section
    /// 6.8) merged with the confirmed version held here, the newer version
    /// of each field winning as hydration merges; the optimistic view adds
    /// its pending writes. A named overlay reads its own view. `None` when
    /// the row is deleted.
    pub fn row_over_base(
        &self,
        key: &RowKey,
        base: &RowState,
        view: TailView<'_>,
    ) -> Result<Option<RowState>> {
        if let TailView::Overlay(name) = view {
            return Ok(self.overlay_view(name)?.get_raw(key)?.filter(|r| !r.is_deleted()));
        }
        let memtable = mem_stack(&self.frozen, &self.memtable);
        let (objects, manifest, footers) = (&self.objects, &self.manifest, &self.footer_cache);
        let mut merged = base.clone();
        if let Some(held) = get_confirmed_row(memtable, objects, manifest, footers, key)? {
            merged.merge_from(&held);
        }
        let row = match view {
            TailView::Optimistic if self.overlay.layer().get(key).is_some() => {
                self.overlay.replay_key(
                    key,
                    manifest.head_seq,
                    &self.schema,
                    &self.commands,
                    |k| {
                        if k == key {
                            Ok(Some(merged.clone()))
                        } else {
                            overlay_base(memtable, objects, manifest, footers, k)
                        }
                    },
                )?
            }
            _ => Some(merged),
        };
        Ok(row.filter(|r| !r.is_deleted()))
    }

    /// Every confirmed row merged across segments and memtable, sorted by key.
    /// Tombstoned rows are included only when `include_tombstones` is set.
    pub fn export_confirmed_rows(&self, include_tombstones: bool) -> Result<Vec<(RowKey, RowState)>> {
        let mut merged: BTreeMap<RowKey, RowState> = BTreeMap::new();
        for seg in &self.manifest.segments {
            let footer = self.segment_footer(&seg.id)?;
            for res in SegmentReader::iter_rows(&self.objects, seg.id.clone(), footer) {
                let (k, v) = res?;
                merge_row_into(&mut merged, k, &v);
            }
        }
        for layer in mem_stack(&self.frozen, &self.memtable).layers() {
            for (k, v) in layer.rows() {
                merge_row_into(&mut merged, k.clone(), &v.decode());
            }
        }
        Ok(merged
            .into_iter()
            .filter(|(_, r)| include_tombstones || !r.is_deleted())
            .collect())
    }

    /// The confirmed rows of `models` that none of `slices` (`(model, index, key)`; index `id`: one
    /// row) holds, the ones that changed last first. A host cleans them up, or follows them by ID,
    /// when it opens a replica.
    pub fn uncovered_rows(&self, models: &[String], slices: &[(String, String, String)]) -> Result<Vec<RowKey>> {
        let view = self.confirmed_view();
        let mut out = Vec::new();
        for model in models {
            let of = || slices.iter().filter(|(m, _, _)| m == model);
            let ids: BTreeSet<&str> = of().filter(|(_, index, _)| index == "id").map(|(_, _, id)| id.as_str()).collect();
            let lists: Vec<(&str, &str)> = of().filter(|(_, index, _)| index != "id").map(|(_, index, key)| (index.as_str(), key.as_str())).collect();
            out.extend(crate::query::index_exec::view_exec::outside(&view, model, &lists)?.into_iter().filter(|(k, _)| !ids.contains(k.id.as_str())));
        }
        out.sort_by_key(|(_, row)| std::cmp::Reverse(row.updated_seq));
        Ok(out.into_iter().map(|(k, _)| k).collect())
    }

    /// The lists the replica holds whole and, by `id`, its other rows of partial models: what a
    /// client asks the server to follow, and to send again with a new bootstrap.
    pub fn held_slices(&self) -> Result<Vec<SliceKey>> {
        let mut slices = self.manifest.coverage.slices.clone();
        let partial: Vec<String> = self.schema.models.values()
            .filter(|m| m.load_strategy == LoadStrategy::Partial).map(|m| m.name.clone()).collect();
        let rows = self.uncovered_rows(&partial, &slices)?;
        slices.extend(rows.into_iter().map(|k| (k.model, "id".into(), k.id)));
        Ok(slices)
    }

    /// Forget that the replica holds these lists whole; their rows stay. Saved with the next
    /// manifest: until then a restart just forgets them again.
    pub fn drop_slices(&mut self, gone: &[SliceKey]) {
        self.manifest.coverage.slices.retain(|s| !gone.contains(s));
        if let Some(stored) = &mut self.stored {
            stored.coverage.slices.retain(|s| !gone.contains(s));
        }
    }

    /// The only cleanup of a native client's replica, as the app starts: the `lists` used last stay, and of
    /// the rows in none of them the `rows` changed last and those with a pending write.
    pub fn trim_replica(&mut self, lists: usize, rows: usize) -> Result<()> {
        let held = &self.manifest.coverage.slices;
        let old = held[..held.len().saturating_sub(lists)].to_vec();
        self.drop_slices(&old);
        let mut edited: BTreeSet<RowKey> = BTreeSet::new();
        for p in self.overlay.pending() {
            edited.extend(p.rows.iter().cloned());
            op_any(&p.op, &mut |op| {
                edited.insert(op.row_key());
                false
            });
        }
        let gone: Vec<RowKey> = self.held_slices()?.into_iter().filter(|(_, index, _)| index == "id")
            .skip(rows).map(|(model, _, id)| RowKey { model, id }).filter(|key| !edited.contains(key)).collect();
        if !gone.is_empty() {
            self.evict_rows(&gone)?;
        }
        Ok(())
    }

    /// Merge the rows of the list `slice`, which the replica holds whole from here on.
    pub fn hydrate_slice(&mut self, slice: SliceKey, rows: Vec<(RowKey, RowState)>) -> Result<Vec<AffectedRow>> {
        let affected = self.hydrate_partial_rows(rows)?;
        // `id` names a row, no list.
        if slice.1 != "id" {
            self.cover_slice(slice)?;
        }
        Ok(affected)
    }

    /// The replica holds the list `slice` whole; it is the one used last.
    pub fn cover_slice(&mut self, slice: SliceKey) -> Result<()> {
        self.update_coverage(|c| {
            c.slices.retain(|s| s != &slice);
            c.slices.push(slice);
        })
    }

    /// Change what the replica covers. `Coverage::groups` changes with [`Self::complete`] and
    /// [`Self::confirm_groups`] only.
    pub fn update_coverage(&mut self, change: impl FnOnce(&mut Coverage)) -> Result<()> {
        if self.unlogged {
            change(&mut self.manifest.coverage);
            return Ok(());
        }
        let mut next = self.manifest.clone();
        change(&mut next.coverage);
        self.save_manifest(&next)?;
        self.manifest = next;
        Ok(())
    }

    /// What the replica `saved` was filled from covers, for this schema (a host copied its rows).
    pub fn restore_coverage(&mut self, saved: Coverage) {
        self.manifest.coverage = saved;
        self.fit_coverage();
    }

    /// Drop what this schema no longer loads the way it was saved: a client stops following it, so
    /// it does not count when a later schema loads it that way again.
    fn fit_coverage(&mut self) {
        let models = &self.schema.models;
        let Coverage { instant, slices, .. } = &mut self.manifest.coverage;
        instant.retain(|m| models.get(m).is_some_and(|m| m.load_strategy == LoadStrategy::Instant));
        slices.retain(|(model, index, _)| models.get(model).is_some_and(|m| {
            m.load_strategy == LoadStrategy::Partial
                && (index == "id" || m.fields.iter().any(|f| &f.name == index) || m.indexes.iter().any(|i| &i.name == index))
        }));
    }

    /// The models a bootstrap brings whole.
    pub fn instant_models(&self) -> impl Iterator<Item = &String> {
        self.schema.models.values().filter(|m| m.load_strategy == LoadStrategy::Instant).map(|m| &m.name)
    }

    /// Whether the replica is a whole bootstrap, with every instant model of this schema. Until then
    /// the client fetches one, whatever the cursors say.
    pub fn is_complete(&self) -> bool {
        self.manifest.coverage.groups.is_some() && self.missing_models().is_empty()
    }

    /// The instant models of this schema that the replica does not hold whole.
    pub fn missing_models(&self) -> Vec<&String> {
        self.instant_models().filter(|m| !self.manifest.coverage.instant.contains(*m)).collect()
    }

    /// Every row of a bootstrap of `groups` is in: the only way a replica becomes complete.
    pub fn complete(&mut self, groups: BTreeSet<String>) -> Result<()> {
        let instant = self.instant_models().cloned().collect();
        self.update_coverage(|c| {
            c.groups = Some(groups);
            c.instant = instant;
        })
    }

    /// The server's hello said which sync groups the user has (`given`) of those the client asked
    /// for: the rows of all others go. Returns [`Self::lacks_groups`].
    pub fn confirm_groups(&mut self, asked: &BTreeSet<String>, given: &BTreeSet<String>) -> Result<(Vec<AffectedRow>, bool)> {
        let lacks = self.lacks_groups(asked, given);
        Ok((if self.outlives(given)? { self.purge_unauthorized_rows(given)? } else { Vec::new() }, lacks))
    }

    /// Whether the client must bootstrap: the replica is not complete, or lacks a group it asked for
    /// and may read. One that asks for none asks for all it may read.
    pub fn lacks_groups(&self, asked: &BTreeSet<String>, given: &BTreeSet<String>) -> bool {
        let held = &self.manifest.coverage.groups;
        !self.is_complete() || given.iter().any(|g| (asked.is_empty() || asked.contains(g)) && !held.iter().any(|h| h.contains(g)))
    }

    /// Whether the replica holds what a user with the groups `given` may not read. Also with no
    /// group lost: a server may have sent rows of one it never named.
    pub(crate) fn outlives(&self, given: &BTreeSet<String>) -> Result<bool> {
        Ok(!self.covers_groups(given) || self.has_unauthorized(given)?)
    }

    /// Whether an answer of the server for the groups `given` covers every group the replica holds.
    /// One that covers fewer lacks rows without saying which, so it must not go in: the next hello
    /// tells whether the user lost a group.
    pub fn covers_groups(&self, given: &BTreeSet<String>) -> bool {
        self.manifest.coverage.groups.as_ref().is_none_or(|held| held.is_subset(given))
    }

    /// Whether the replica holds a row of none of the groups `allowed`. The index tells: reading the
    /// rows would take a large replica's connect too long. A pending write into such a group is the
    /// server's to refuse.
    fn has_unauthorized(&self, allowed: &BTreeSet<String>) -> Result<bool> {
        let filter = SyncFilter { sync_groups: allowed.clone(), ..Default::default() };
        let view = self.confirmed_view();
        for model in self.schema.models.keys() {
            let all = QuerySpec::new(model.as_str());
            if view.count_query(&all, None)? != view.count_query(&all, Some(&filter))? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Durably evict every row whose sync groups are non-empty and share no
    /// group with `allowed_sync_groups` (rows without sync groups are public and
    /// kept), from confirmed state and from every overlay: a row only pending
    /// writes hold is evicted too, and pending mutations that target an evicted
    /// row or assign unauthorized sync groups are dropped. A confirmed row the
    /// user may read stays when only a pending write moved it into such a group:
    /// the server would not send it again.
    /// See `evict_rows` for durability guarantees.
    pub fn purge_unauthorized_rows(
        &mut self,
        allowed_sync_groups: &BTreeSet<String>,
    ) -> Result<Vec<AffectedRow>> {
        self.finish_jobs()?;
        self.cancel_loads();
        let mut keys = BTreeSet::new();
        // Rows the user may still read, whatever group a pending write shows them in.
        let mut kept = BTreeSet::new();
        for (k, r) in self.export_confirmed_rows(true)? {
            if unauthorized(&r.sync_groups, allowed_sync_groups) {
                keys.insert(k);
            } else if !r.is_deleted() {
                kept.insert(k);
            }
        }
        for ov in std::iter::once(&self.overlay).chain(self.named_overlays.values()) {
            for (k, r) in ov.overlay_rows() {
                if !kept.contains(k) && unauthorized(&r.decode().sync_groups, allowed_sync_groups) {
                    keys.insert(k.clone());
                }
            }
        }
        self.evict_keys(keys, Some(allowed_sync_groups.clone()))
    }

    /// Durably remove exactly `keys` from confirmed state and every overlay.
    /// Memtable rows are removed in memory (a map removal per row) and
    /// recorded as one [`ReplayKind::Evict`] record, so reopen removes them
    /// at the same point of the replay. Every segment holding one of the keys is rewritten
    /// without it, and the manifest is saved (once, only when segments
    /// changed or such a record was added) before old segment objects are
    /// deleted. Pending mutations in the default and named overlays that
    /// target an evicted key (directly or inside a batch) are dropped, and
    /// overlays are rebuilt.
    pub fn evict_rows(&mut self, keys: &[RowKey]) -> Result<Vec<AffectedRow>> {
        let evict: BTreeSet<RowKey> = keys.iter().cloned().collect();
        self.evict_keys(evict, None)
    }

    /// Remove `keys` from the memtable (rows and posting keys) and forget
    /// their flushed bases. Not persisted.
    fn remove_from_memtable(&mut self, keys: &[RowKey]) {
        for k in keys {
            self.before_mem_write(k);
            self.memtable.remove_deferred(k);
            self.flushed_bases.remove(k);
        }
        if !self.defer_jobs {
            self.memtable.reclaim_removed(&self.schema, usize::MAX);
        }
    }

    /// Write staged rows into the memtable and return their keys.
    fn commit_staged(&mut self, staged: StagedRows) -> BTreeSet<RowKey> {
        let mut touched = BTreeSet::new();
        for (key, row) in staged {
            self.mem_upsert(key.clone(), row);
            touched.insert(key);
        }
        touched
    }

    /// Every write of a memtable row goes through here.
    fn mem_upsert(&mut self, key: RowKey, row: RowState) {
        self.before_mem_write(&key);
        self.memtable.upsert(key, row, &self.schema);
    }

    /// Bookkeeping of the running job before `key` changes in the active
    /// memtable: a row written over a frozen one is remembered (its flushed
    /// base moves with the flush), and a checkpoint keeps the version it
    /// started from.
    fn before_mem_write(&mut self, key: &RowKey) {
        if let Some(f) = &mut self.frozen {
            if !self.memtable.contains_key(key) && f.layer.contains_key(key) {
                f.rewritten.insert(key.clone());
            }
        }
        if let Some(jobs::Job::Checkpoint(c)) = &mut self.job {
            c.capture(key, &self.memtable);
        }
    }

    /// The eviction job run to completion (after any running job).
    fn evict_keys(
        &mut self,
        keys: BTreeSet<RowKey>,
        allowed_groups: Option<BTreeSet<String>>,
    ) -> Result<Vec<AffectedRow>> {
        self.finish_jobs()?;
        let done = self.run_job(
            JobRequest::Evict {
                keys,
                allowed_groups,
            },
            None,
        )?;
        self.run_due_jobs()?;
        Ok(done.map(|d| d.affected).unwrap_or_default())
    }

    /// A token for rows about to be fetched, given back with them ([`Self::check_read`]).
    pub fn read_token(&self) -> u64 {
        self.token
    }

    /// Whether rows fetched since `token` may go in: `Stale` after a clear, a purge or a reload, or
    /// when the server took away more rows than the engine remembers. Those it remembers stay out
    /// by themselves ([`Self::taken`]).
    pub fn check_read(&self, token: u64) -> Result<()> {
        if token == self.token { Ok(()) } else { Err(Error::Stale) }
    }

    /// Whether `row` is an answer's version of a row from before the server took it away. The event
    /// that did changed the row, so a version from after it, of another list or back again, is as new.
    pub(crate) fn taken(&self, key: &RowKey, row: &RowState) -> bool {
        self.evicted.get(key).is_some_and(|(owner, seq)| row.updated_seq < *seq && !foreign(row, owner.as_ref()))
    }

    /// [`Self::check_read`] for a load, which follows the server's evictions itself: only a clear, a
    /// purge or another load stops it.
    pub fn check_load(&self, token: u64) -> Result<()> {
        if token >= self.cancelled_at { Ok(()) } else { Err(Error::Stale) }
    }

    fn cancel_loads(&mut self) {
        self.expire_reads();
        self.cancelled_at = self.token;
    }

    fn expire_reads(&mut self) {
        self.token += 1;
        self.evicted.clear();
    }

    /// Forget everything saved: the rows, what they cover and the pending writes, which
    /// [`Self::take_dropped_writes`] reports. Drafts keep theirs.
    pub fn clear(&mut self) -> Result<Vec<AffectedRow>> {
        self.drop_pending("the app cleared its saved data before the server confirmed the write")?;
        self.reset_confirmed_state()
    }

    /// Forget the pending writes; the caller rebuilds the overlay.
    fn drop_pending(&mut self, error: &str) -> Result<()> {
        for p in self.overlay.pending() {
            self.wal.remove_pending(p.local_seq)?;
        }
        let gone = self.overlay.drop_pending_where(|_| true).into_iter();
        self.dropped.extend(gone.map(|write| DroppedWrite { write, error: error.into() }));
        Ok(())
    }

    /// Start a load beside the rows this engine shows: an empty engine over the same objects, which
    /// takes the server's rows in as many steps as the caller likes and is then swapped in with
    /// [`Self::finish_load`], or dropped with [`Self::discard_load`]. Nothing is saved to `wal`.
    pub fn begin_load(&mut self, wal: W) -> Self
    where
        O: Clone,
    {
        let mut memtable = MemLayer::new();
        memtable.set_rows_only(self.memtable.rows_only(), &self.schema);
        Self {
            schema: self.schema.clone(),
            objects: self.objects.clone(),
            wal,
            manifest: Manifest {
                generation: self.manifest.generation,
                schema_version: self.manifest.schema_version,
                replica: self.manifest.replica,
                ..Manifest::default()
            },
            memtable,
            footer_cache: SegmentFooters::new(self.block_transformer().clone()),
            block_cache: self.block_cache.clone(),
            overlay: OptimisticOverlay::new(),
            named_overlays: BTreeMap::new(),
            commands: self.commands.clone(),
            // Its objects lie beside this engine's: it numbers them from a block of its own.
            next_segment_num: self.reserve_numbers(LOAD_NUMBERS),
            deleted: DeleteSets::new(),
            flushed_bases: FlushedBases::default(),
            read_caches: ReadCaches::new(self.block_cache.clone()),
            replay_logged: 0,
            unreplayed: Unreplayed::default(),
            unlogged: true,
            log_ahead: false,
            frozen: None,
            job: None,
            followup: None,
            defer_jobs: self.defer_jobs,
            garbage: Vec::new(),
            clashes: Clashes::default(),
            dropped: Vec::new(),
            token: 0,
            cancelled_at: 0,
            evicted: BTreeMap::new(),
            stored: None,
            load: Some(Load { token: self.read_token(), settled: Settled::default() }),
        }
    }

    /// Show the rows of `copy` instead of this engine's, in one step and one manifest save. Pending
    /// writes and drafts stay, without those the copy's pages settled, which are returned.
    /// `Stale` when a clear, a purge or another load came in between.
    pub fn finish_load(&mut self, mut copy: Self) -> Result<Settled> {
        let Load { token, settled } = copy.load.take().ok_or(Error::Stale)?;
        let done = settled.confirmed.iter().chain(settled.rejected.iter().map(|r| &r.client_event_id)).cloned().collect();
        if let Err(e) = self.check_load(token).and_then(|()| self.publish_load(&mut copy, &done)) {
            copy.discard_load();
            return Err(e);
        }
        self.abandon_job();
        let old = std::mem::replace(&mut self.manifest, copy.manifest);
        self.garbage.push(jobs::Garbage::Layer(std::mem::replace(&mut self.memtable, copy.memtable).into_garbage()));
        self.garbage.push(jobs::Garbage::Bases(std::mem::replace(&mut self.flushed_bases, copy.flushed_bases).map));
        if let Some(f) = std::mem::replace(&mut self.frozen, copy.frozen) {
            self.garbage.push(jobs::Garbage::Layer(f.layer.into_garbage()));
            self.garbage.push(jobs::Garbage::Bases(f.bases.map));
        }
        self.garbage.push(jobs::Garbage::Segments(old.segments.into_iter().map(|s| s.id).collect()));
        self.garbage.append(&mut copy.garbage);
        let objects: Vec<String> = old.replay.into_iter().map(|r| r.object)
            .chain(old.index.runs.iter().flat_map(|r| r.files.iter()).map(|f| index_object_key(&f.id))).collect();
        delete_objects(&self.objects, &objects);
        // The reclaim of an old segment looks its footer up here.
        self.footer_cache.absorb(copy.footer_cache);
        self.read_caches = copy.read_caches;
        self.deleted = copy.deleted;
        self.job = copy.job;
        self.followup = copy.followup;
        self.replay_logged = 0;
        self.unreplayed = Unreplayed::default();
        self.stored = copy.stored;
        self.next_segment_num = self.next_segment_num.max(copy.next_segment_num);
        self.clashes.report(copy.clashes);
        self.cancel_loads();
        self.rebase_default_overlay(&done)?;
        self.rebase_named_overlays_settling(&done)?;
        self.run_due_jobs()?;
        Ok(settled)
    }

    /// Save `copy` as this engine's state. On `Err` nothing in memory changed.
    fn publish_load(&mut self, copy: &mut Self, done: &BTreeSet<String>) -> Result<()> {
        if copy.manifest.coverage.note.is_empty() {
            copy.manifest.coverage.note.clone_from(&self.manifest.coverage.note);
        }
        if self.unlogged {
            copy.manifest.generation = copy.manifest.generation.max(self.manifest.generation) + 1;
            return Ok(());
        }
        // An event only the log has would replay over the new rows at the next open.
        self.check_log()?;
        copy.flush_l0()?;
        copy.manifest.generation = copy.manifest.generation.max(self.manifest.generation) + 1;
        self.forget_saved(done)?;
        if self.manifest.head_seq > copy.manifest.flushed_seq {
            // The WAL holds events after the snapshot, some perhaps of rows the user lost: a reopen
            // must not put them over it, so they go to an object that leaves with the old rows.
            self.checkpoint_memtable()?;
            copy.manifest.generation = copy.manifest.generation.max(self.manifest.generation + 1);
        }
        let mut written = copy.stored_object_keys();
        if let Err(e) = self.save_job_manifest(&copy.manifest, &mut written) {
            if written.is_empty() {
                // It may have landed: what it names stays.
                copy.manifest = Manifest::default();
            }
            return Err(e);
        }
        // What a crash leaves of it is older than the snapshot, and trimmed by the next flush.
        let _ = self.wal.trim_up_to(copy.manifest.flushed_seq);
        Ok(())
    }

    /// Delete what the copy of a load that does not finish wrote.
    pub fn discard_load(mut self) {
        self.abandon_job();
        delete_objects(&self.objects, &self.stored_object_keys());
        delete_objects(&self.objects, &self.objects_pending_release());
    }

    /// Put a bootstrap in the copy of a load, a step at a time.
    pub fn load_snapshot(&mut self, rows: Vec<(RowKey, RowState)>, head: u64, partitions: BTreeMap<String, u64>, groups: BTreeSet<String>) -> Result<()> {
        let mut rows = rows.into_iter();
        loop {
            let step: Vec<_> = rows.by_ref().take(LOAD_ROWS).collect();
            if step.is_empty() {
                break;
            }
            self.hydrate_decoded(step, None, Some(head), false)?;
        }
        self.manifest.head_seq = self.manifest.head_seq.max(head);
        self.manifest.partition_seqs = partitions;
        self.complete(groups)
    }

    /// Drop all confirmed state (segments, memtable, hot WAL) and reset
    /// `head_seq`/`flushed_seq` to 0, keeping the schema version. Pending
    /// optimistic mutations are kept and replayed onto the empty base.
    pub fn reset_confirmed_state(&mut self) -> Result<Vec<AffectedRow>> {
        // What a running job wrote goes with the rest; a frozen memtable
        // is dropped with the memtable.
        self.abandon_job();
        self.followup = None;
        self.cancel_loads();
        let mut touched: BTreeSet<RowKey> = BTreeSet::new();
        for (k, _) in self.export_confirmed_rows(true)? {
            touched.insert(k);
        }

        // Crash-atomic in three durable steps:
        // 1. A manifest with no segments and `flushed_seq = head_seq` hides all
        //    confirmed rows at once (reopen replays no WAL event <= head).
        // 2. Trim the hot WAL.
        // 3. Reset `head_seq`/`flushed_seq` to 0.
        // A crash after (1) recovers to an empty state still at the old head;
        // retrying the reset completes it.
        let old_head = self.manifest.head_seq.max(self.manifest.flushed_seq);
        let hidden = Manifest {
            generation: self.manifest.generation + 1,
            head_seq: old_head,
            flushed_seq: old_head,
            schema_version: self.manifest.schema_version,
            replica: self.manifest.replica,
            ..Manifest::default()
        };
        self.save_manifest(&hidden)?;
        self.wal.trim_up_to(u64::MAX)?;
        let next_manifest = Manifest {
            generation: hidden.generation + 1,
            schema_version: self.manifest.schema_version,
            replica: self.manifest.replica,
            ..Manifest::default()
        };
        self.save_manifest(&next_manifest)?;

        let mut old_ids: Vec<String> = self.manifest.segments.iter().map(|s| s.id.clone()).collect();
        old_ids.extend(self.manifest.replay.iter().map(|r| r.object.clone()));
        let old_index: Vec<String> =
            self.manifest.index.files().map(|f| index_object_key(&f.id)).collect();
        self.manifest = next_manifest;
        self.memtable.clear();
        self.frozen = None;
        self.flushed_bases.clear();
        self.replay_logged = 0;
        self.stored = Some(self.current_cover());
        self.unreplayed = Unreplayed::default();
        self.log_ahead = false;
        self.deleted = DeleteSets::new();
        self.footer_cache.clear();
        self.block_cache.clear();
        for id in &old_ids {
            let _ = self.objects.delete(id);
        }
        delete_objects(&self.objects, &old_index);

        self.rebase_all_overlays(&mut touched)?;
        self.affected_rows(touched)
    }

    /// Keep `footer` for reads, linked to the engine's block cache.
    fn cache_footer(&mut self, seg_id: String, footer: SegmentFooter) {
        self.footer_cache.insert(seg_id, footer, &self.block_cache);
    }

    fn forget_footer(&mut self, seg_id: &str) {
        self.footer_cache.remove(seg_id);
        self.block_cache.forget_segment(seg_id);
    }

    /// Budget of the decoded-block cache in decompressed bytes (default
    /// [`crate::DEFAULT_BLOCK_CACHE_BYTES`]); 0 turns caching off.
    pub fn set_block_cache_bytes(&self, bytes: usize) {
        self.block_cache.set_budget(bytes);
    }

    /// Counters of the decoded-block cache, per [`crate::CacheRole`]:
    /// foreground reads are [`crate::CacheRole::Main`], the scans of
    /// compaction, eviction and export [`crate::CacheRole::Compactor`].
    pub fn block_cache_stats(&self) -> crate::BlockCacheStats {
        self.block_cache.stats()
    }

    fn segment_footer(&self, seg_id: &str) -> Result<SegmentFooter> {
        self.footer_cache.load(&self.objects, seg_id).map(std::borrow::Cow::into_owned)
    }

    // -------------------------------------------------------------------------
    // Unified read delegates (all routed through `self.view()`)
    // -------------------------------------------------------------------------

    /// Read a row by `(model, id)`, traversing the merged LSM stack (overlay ->
    /// confirmed memtable -> segments). Returns `None` if absent or tombstoned.
    pub fn get(&self, model: &str, id: &str) -> Result<Option<RowState>> {
        self.view().get(model, id)
    }

    /// Batch point lookup for multiple ids of a model.
    pub fn get_many(&self, model: &str, ids: &[String]) -> Result<Vec<(String, RowState)>> {
        self.view().get_many(model, ids)
    }

    /// Scan all live rows for a model (optionally filtered by a `SyncFilter`).
    pub fn scan_model(
        &self,
        model: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        self.view().scan_model(model, filter)
    }

    /// Bounded key-range scan for live rows of `model` in `[start_id, end_id)`.
    pub fn scan_range(
        &self,
        model: &str,
        start_id: Option<&str>,
        end_id: Option<&str>,
        limit: Option<usize>,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        self.view()
            .scan_range(model, start_id, end_id, limit, filter)
    }

    /// Equality scan using posting-list indexes across every LSM layer (segments,
    /// confirmed memtable, and optimistic overlay).
    pub fn scan_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        self.view()
            .scan_index(model, index_name, key_value, filter)
    }

    /// Ordered range scan over a single-field or composite index across every
    /// LSM layer (see `ReadView::scan_index_range`).
    #[allow(clippy::too_many_arguments)]
    pub fn scan_index_range(
        &self,
        model: &str,
        index_name: &str,
        min_key: Option<&str>,
        max_key: Option<&str>,
        inclusive_min: bool,
        inclusive_max: bool,
        limit: Option<usize>,
        descending: bool,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        self.view().scan_index_range(
            model,
            index_name,
            min_key,
            max_key,
            inclusive_min,
            inclusive_max,
            limit,
            descending,
            filter,
        )
    }

    /// Scan all live rows belonging to `sync_group` using posting-list indexes
    /// across segments, confirmed memtable, and optimistic overlay.
    pub fn scan_sync_group(
        &self,
        sync_group: &str,
        model: Option<&str>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        self.view().scan_sync_group(sync_group, model)
    }

    pub fn count_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<usize> {
        self.view()
            .count_index(model, index_name, key_value, filter)
    }

    // -------------------------------------------------------------------------
    // Internal helpers
    // -------------------------------------------------------------------------

    fn rebase_default_overlay(&mut self, done_ids: &BTreeSet<String>) -> Result<BTreeSet<RowKey>> {
        let confirmed_head = self.manifest.head_seq;
        let schema = &self.schema;
        let memtable = mem_stack(&self.frozen, &self.memtable);
        let objects = &self.objects;
        let manifest = &self.manifest;
        let footer_cache = &self.footer_cache;

        self.overlay.rebase(
            done_ids,
            confirmed_head,
            schema,
            &self.commands,
            |key| overlay_base(memtable, objects, manifest, footer_cache, key),
        )
    }

    fn rebase_named_overlays(&mut self) -> Result<()> {
        self.rebase_named_overlays_settling(&BTreeSet::new())
    }

    /// Rebase every named overlay, dropping its pending writes in `done_ids`.
    fn rebase_named_overlays_settling(&mut self, done_ids: &BTreeSet<String>) -> Result<()> {
        if self.named_overlays.is_empty() {
            return Ok(());
        }
        let confirmed_head = self.manifest.head_seq;
        let schema = &self.schema;
        let memtable = mem_stack(&self.frozen, &self.memtable);
        let objects = &self.objects;
        let manifest = &self.manifest;
        let footer_cache = &self.footer_cache;
        let commands = &self.commands;

        for ov in self.named_overlays.values_mut() {
            if ov.pending_len() > 0 || !ov.layer().is_empty() {
                ov.rebase(done_ids, confirmed_head, schema, commands, |key| {
                    overlay_base(memtable, objects, manifest, footer_cache, key)
                })?;
            }
        }
        Ok(())
    }

    /// Apply a confirmed event directly to the memtable (WAL replay on open).
    fn apply_confirmed_event(&mut self, ev: &CommittedEvent) -> Result<BTreeSet<RowKey>> {
        let mut staged = StagedRows::new();
        let mut bases = StagedBases::new();
        stage_event(
            &mut staged,
            &mut bases,
            mem_stack(&self.frozen, &self.memtable),
            &self.objects,
            &self.manifest,
            &self.footer_cache,
            &self.commands,
            None,
            ev,
            &mut Clashes::default(),
        )?;
        let touched = self.commit_staged(staged);
        self.flushed_bases.commit(&self.schema, bases);
        if ev.seq > self.manifest.head_seq {
            self.manifest.head_seq = ev.seq;
        }
        Ok(touched)
    }

    /// Rebase the default overlay (when it has pending work) and all named
    /// overlays, accumulating rows they touched into `touched`.
    fn rebase_all_overlays(&mut self, touched: &mut BTreeSet<RowKey>) -> Result<()> {
        if self.overlay.pending_len() > 0 || !self.overlay.layer().is_empty() {
            touched.extend(self.rebase_default_overlay(&BTreeSet::new())?);
        }
        self.rebase_named_overlays()
    }
}

/// A segment from outside the WAL, written and indexed but not yet live.
struct StagedIncoming {
    meta: SegmentMeta,
    footer: SegmentFooter,
    publish: IndexPublish,
    /// Memtable rows over the segment: key, new flushed state, flushed base.
    refresh: Vec<(RowKey, RowState, FlushedBase)>,
}

/// Index file ids `idx-<num>-g<generation>`, unique like segment ids: the
/// generation is the one of the manifest that first names the file.
fn index_file_ids(num: &mut u64, generation: u64) -> impl FnMut() -> String + '_ {
    move || {
        let id = format!("idx-{:06}-g{generation}", *num);
        *num += 1;
        id
    }
}

/// Upload the L0 index file of `changes` (if it writes anything) and apply
/// the merge policy into `next` (index files, id counters, statistics).
/// Nothing is saved.
fn publish_changes<O: ObjectStore>(
    objects: &O,
    deleted: &DeleteSets,
    next: &mut Manifest,
    changes: &mut DocChanges<'_>,
    num: &mut u64,
) -> Result<IndexPublish> {
    let mut new_id = index_file_ids(num, next.generation);
    let file = if changes.is_empty() {
        None
    } else {
        changes.build_file(&new_id())?
    };
    let mut publish = publish_index_file(objects, &next.index.runs, deleted, file, changes.deleted())?;
    next.index.runs = std::mem::take(&mut publish.runs);
    next.index.next_doc_id = changes.next_doc_id.clone();
    next.index.stats = changes.stats.clone();
    Ok(publish)
}

/// Best-effort deletion of objects no manifest names any more.
fn delete_objects<O: ObjectStore>(objects: &O, keys: &[String]) {
    for k in keys {
        let _ = objects.delete(k);
    }
}

/// True if `pred` holds for `op` or, for a batch, any nested op.
fn op_any(op: &MutationOp, pred: &mut dyn FnMut(&MutationOp) -> bool) -> bool {
    if pred(op) {
        return true;
    }
    match op {
        MutationOp::Batch { ops, .. } => ops.iter().any(|o| op_any(o, pred)),
        _ => false,
    }
}

/// `ev` as the log keeps it: with its commands replaced by the ops they came
/// down to (`expanded`), so that a replay needs no handler and does not depend
/// on what the handler does by then.
fn logged_event(ev: &CommittedEvent, expanded: Vec<MutationOp>) -> Cow<'_, CommittedEvent> {
    if !op_any(&ev.op, &mut |op| matches!(op, MutationOp::Command { .. })) {
        return Cow::Borrowed(ev);
    }
    let RowKey { model, id } = ev.op.row_key();
    Cow::Owned(CommittedEvent {
        seq: ev.seq,
        client_event_id: ev.client_event_id.clone(),
        // Groups a batch assigned are ops of the expansion.
        op: MutationOp::Batch { model, id, ops: expanded, sync_groups: None },
        sync_groups: ev.sync_groups.clone(),
        partition_id: ev.partition_id.clone(),
    })
}

fn merge_row_into(rows: &mut BTreeMap<RowKey, RowState>, key: RowKey, row: &RowState) {
    match rows.get_mut(&key) {
        Some(existing) => existing.merge_from(row),
        None => {
            rows.insert(key, row.clone());
        }
    }
}

/// Rows produced by staged confirmed events.
type StagedRows = BTreeMap<RowKey, RowState>;

/// Flushed versions read while staging rows that enter the memtable.
type StagedBases = BTreeMap<RowKey, FlushedBase>;

/// The flushed base of every memtable row ([`SyncbaseEngine`] field docs)
/// and the [`TailMasks`] they imply: queries treat the flushed version of a
/// memtable row as superseded.
#[derive(Debug, Default)]
struct FlushedBases {
    /// Base, and the full-text field lengths of its row when indexed.
    map: BTreeMap<RowKey, (FlushedBase, BTreeMap<String, u32>)>,
    masks: TailMasks,
}

impl FlushedBases {
    fn get(&self, key: &RowKey) -> Option<&FlushedBase> {
        self.map.get(key).map(|(b, _)| b)
    }

    fn insert(&mut self, schema: &SchemaDescriptor, key: RowKey, base: FlushedBase) {
        self.remove(&key);
        let lens = match &base {
            Some((row, id)) => {
                let lens = full_text_lens(schema, &key.model, row);
                self.masks.apply(&key.model, *id, &lens, true);
                lens
            }
            None => BTreeMap::new(),
        };
        self.map.insert(key, (base, lens));
    }

    fn insert_if_absent(&mut self, schema: &SchemaDescriptor, key: RowKey, base: FlushedBase) {
        if !self.map.contains_key(&key) {
            self.insert(schema, key, base);
        }
    }

    fn commit(&mut self, schema: &SchemaDescriptor, bases: StagedBases) {
        for (k, b) in bases {
            self.insert_if_absent(schema, k, b);
        }
    }

    /// Recompute field lengths after a schema change.
    fn relens(&mut self, schema: &SchemaDescriptor) {
        let map = std::mem::take(&mut self.map);
        self.masks.clear();
        for (k, (b, _)) in map {
            self.insert(schema, k, b);
        }
    }

    fn remove(&mut self, key: &RowKey) {
        if let Some((Some((_, id)), lens)) = self.map.remove(key) {
            self.masks.apply(&key.model, id, &lens, false);
        }
    }

    fn clear(&mut self) {
        self.map.clear();
        self.masks.clear();
    }
}

/// `row` belongs to another partition than `partition`.
fn foreign(row: &RowState, partition: Option<&String>) -> bool {
    row.partition.as_ref().zip(partition).is_some_and(|(a, b)| a != b)
}

/// How rows of different partitions with one ID were settled. Their fields are never merged:
/// of two live rows the one whose partition sorts first is kept, and a deleted one gives way.
#[derive(Debug, Default)]
struct Clashes {
    /// Per row: the partition shown and the one hidden.
    found: BTreeMap<RowKey, (String, String)>,
    /// Rows an event was skipped for.
    skipped: BTreeSet<RowKey>,
    /// An event replaced a held row of another partition.
    replaced: bool,
}

/// Clashes kept for a host that never takes them.
const MAX_CLASHES: usize = 100;

impl Clashes {
    fn note(&mut self, key: &RowKey, a: &str, b: &str) {
        self.found.insert(key.clone(), (a.min(b).into(), a.max(b).into()));
    }

    fn report(&mut self, other: Clashes) {
        let room = MAX_CLASHES.saturating_sub(self.found.len());
        self.found.extend(other.found.into_iter().take(room));
    }

    /// Whether `row` takes the place of `held`, a row of another partition.
    fn prefers(&mut self, key: &RowKey, held: &RowState, row: &RowState) -> bool {
        match (held.is_deleted(), row.is_deleted(), &held.partition, &row.partition) {
            (false, false, Some(a), Some(b)) => {
                self.note(key, a, b);
                b < a
            }
            (held_deleted, deleted, ..) => held_deleted && !deleted,
        }
    }

    fn one_per_id(&mut self, rows: Vec<(RowKey, RowState)>) -> Vec<(RowKey, RowState)> {
        let mut at: BTreeMap<RowKey, usize> = BTreeMap::new();
        let mut out: Vec<(RowKey, RowState)> = Vec::with_capacity(rows.len());
        for (key, row) in rows {
            match at.get(&key) {
                Some(&i) if foreign(&out[i].1, row.partition.as_ref()) => {
                    if self.prefers(&key, &out[i].1, &row) {
                        out[i].1 = row;
                    }
                }
                Some(&i) => out[i].1.merge_from(&row),
                None => {
                    at.insert(key.clone(), out.len());
                    out.push((key, row));
                }
            }
        }
        out
    }
}

/// Expand and apply one confirmed event without mutating `layer`; `incoming`
/// is the schema unless the event is in the log already. Base rows
/// resolve from `staged` (earlier events of the same batch) first, then from
/// `layer` plus immutable segments. On error `staged` is left unchanged.
/// Returns the primitive ops the event came down to.
#[allow(clippy::too_many_arguments)]
fn stage_event<O: ObjectStore>(
    staged: &mut StagedRows,
    bases: &mut StagedBases,
    layer: MemStack<'_>,
    objects: &O,
    manifest: &Manifest,
    footer_cache: &SegmentFooters,
    commands: &CommandRegistry,
    incoming: Option<&SchemaDescriptor>,
    ev: &CommittedEvent,
    clashes: &mut Clashes,
) -> Result<Vec<MutationOp>> {
    let resolve = |staged: &StagedRows, key: &RowKey| -> Result<Option<RowState>> {
        match staged.get(key) {
            Some(row) => Ok(Some(row.clone())),
            // A memtable row holds its flushed state (the `flushed_bases`
            // invariant): no segment read.
            None => match layer.row(key) {
                Some(row) => Ok(Some(row)),
                None => get_confirmed_row(layer, objects, manifest, footer_cache, key),
            },
        }
    };
    let primary = ev.op.row_key();
    let expanded = commands.expand(&ev.op, ev.seq, &|key: &RowKey| resolve(staged, key))?;

    let mut local: StagedRows = BTreeMap::new();
    let mut local_bases = StagedBases::new();
    // Bases holding state at or after `ev.seq`, which only out-of-WAL rows
    // (hydration, import) can carry: WAL replay applies an event to a flushed
    // state that already holds them. See the join below.
    let mut tied: BTreeMap<RowKey, RowState> = BTreeMap::new();
    for prim in &expanded {
        if let Some(schema) = incoming.filter(|_| cfg!(feature = "yrs")) {
            crate::mutation::check_yjs_op(schema, prim)?;
        }
        let key = prim.row_key();
        if !local.contains_key(&key) {
            let base = if staged.contains_key(&key) || layer.contains_key(&key) {
                resolve(staged, &key)?
            } else {
                // First write to this row since the last flush: its flushed
                // state is the base, and the document id rule needs it again
                // at flush time, so keep it (and its id) instead of reading
                // the segments twice.
                match get_flushed_row_with_doc_id(objects, manifest, footer_cache, &key)? {
                    Some((row, Some(id))) if !row.is_deleted() => {
                        local_bases.insert(key.clone(), Some((row.clone(), id)));
                        Some(row)
                    }
                    found => {
                        local_bases.insert(key.clone(), None);
                        found.map(|(row, _)| row)
                    }
                }
            }
            // A replica lacks rows the server has (evicted, a slice not loaded):
            // what an op other than a put makes of one is incomplete (RFC 0004 10.9).
            .unwrap_or_else(|| if manifest.replica { RowState::absent() } else { RowState::default() });
            if reaches_seq(&base, ev.seq) {
                tied.insert(key.clone(), base.clone());
            }
            local.insert(key.clone(), base);
        }
        let row = local.get_mut(&key).expect("staged row");
        if let Some(pid) = &ev.partition_id {
            if foreign(row, Some(pid)) {
                let held = row.partition.clone().unwrap_or_default();
                let live = !row.is_deleted();
                let delete = matches!(prim, MutationOp::Delete { .. });
                if live && !delete {
                    clashes.note(&key, &held, pid);
                }
                // Only a put carries the whole row to show instead of a live one.
                if delete || live && (*pid > held || !matches!(prim, MutationOp::Put { .. })) {
                    clashes.skipped.insert(key);
                    continue;
                }
                *row = if manifest.replica { RowState::absent() } else { RowState::default() };
                tied.remove(&key);
                clashes.replaced = true;
            }
            row.partition = Some(pid.clone());
        }
        apply_primitive_op(row, ev.seq, prim)?;
    }
    if ev.partition_id.is_some() {
        local.retain(|key, row| {
            let kept = !foreign(row, ev.partition_id.as_ref());
            if !kept {
                local_bases.remove(key);
                tied.remove(key);
            }
            kept
        });
    }
    if let Some(groups) = &ev.sync_groups {
        if let Some(row) = local.get_mut(&primary) {
            assign_sync_groups(row, ev.seq, groups);
        }
    }
    // An event's ops apply in order, so a later write at `ev.seq` replaces an
    // earlier one; against state from outside the event that already holds
    // `ev.seq`, the event's result must instead join it by the deterministic
    // tie rule of `RowState::merge_from`, as reads and hydration do.
    // Otherwise WAL replay over an equal-seq hydrated row rebuilds a memtable
    // row that differs from flushed state merged with the memtable, and the
    // flush indexes the wrong `new` state (RFC 0003 section 8.4). A base with
    // nothing at or after `ev.seq` is dominated by the event's result, so the
    // join is skipped.
    for (key, base) in tied {
        if let Some(row) = local.get_mut(&key) {
            row.merge_from(&base);
        }
    }
    staged.extend(local);
    bases.extend(local_bases);
    Ok(expanded)
}

/// Whether merging `other` into `row` leaves it unchanged (compared encoded,
/// so `NaN` values compare equal). Checked by a debug assertion in `flush_l0`.
fn contains_state(row: &RowState, other: &RowState) -> bool {
    let encode = |r: &RowState| {
        let mut w = crate::codec::BinWriter::new();
        r.encode(&mut w);
        w.into_bytes()
    };
    let mut joined = row.clone();
    joined.merge_from(other);
    encode(&joined) == encode(row)
}

/// Whether `row` holds any state written at or after `seq`.
fn reaches_seq(row: &RowState, seq: u64) -> bool {
    row.updated_seq >= seq
        || row.recreated_seq >= seq
        || row.sync_groups_seq >= seq
        || row.deleted_at.is_some_and(|d| d >= seq)
        || row.fields.values().any(|f| f.seq >= seq)
}

fn decode_replay_keys(bytes: &[u8]) -> Result<Vec<RowKey>> {
    let mut r = BinReader::new(bytes);
    let (n, cap) = r.read_count(2, "replay keys")?;
    let mut out = Vec::with_capacity(cap);
    for _ in 0..n {
        out.push(RowKey::decode(&mut r)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{name_of, rid};
    use crate::mutation::{CommandHandler, Route};
    use crate::protocol::RejectedEvent;
    use crate::schema::{FieldSchema, FieldType, IndexSchema, LoadStrategy, ModelSchema};
    use crate::storage::{MemoryObjectStore, MemoryWalStore};
    use crate::value::{CrdtFieldState, FieldEntry, FieldValue, Value};

    fn test_schema() -> SchemaDescriptor {
        let mut s = SchemaDescriptor::new();
        s.add_model(ModelSchema {
            name: "Todo".into(),
            load_strategy: LoadStrategy::Partial,
            fields: vec![
                FieldSchema {
                    name: "title".into(),
                    field_type: FieldType::String,
                    indexed: false,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
                FieldSchema {
                    name: "teamId".into(),
                    field_type: FieldType::String,
                    indexed: true,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
                FieldSchema {
                    name: "status".into(),
                    field_type: FieldType::String,
                    indexed: true,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
                FieldSchema {
                    name: "votes".into(),
                    field_type: FieldType::Number,
                    indexed: false,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
                FieldSchema {
                    name: "body".into(),
                    field_type: FieldType::Crdt,
                    indexed: false,
                    lazy: true,
                    crdt_codec: None,
                    full_text: false,
                },
            ],
            indexes: vec![IndexSchema {
                name: "team_status".into(),
                fields: vec!["teamId".into(), "status".into()],
            }],
            allowed_sync_group_prefixes: vec!["team:".into()],
        });
        s
    }

    struct IncrementVotes;

    impl CommandHandler for IncrementVotes {
        fn execute(
            &self,
            model: &str,
            id: &str,
            current: Option<&RowState>,
            payload: &Value,
        ) -> Result<Vec<MutationOp>> {
            let delta = match payload {
                Value::I64(n) => *n,
                _ => 1,
            };
            let prev = current
                .and_then(|r| r.scalar_field("votes"))
                .and_then(|v| match v {
                    Value::I64(n) => Some(*n),
                    _ => None,
                })
                .unwrap_or(0);
            let mut fields = BTreeMap::new();
            fields.insert("votes".into(), Value::I64(prev + delta));
            Ok(vec![MutationOp::Patch {
                model: model.to_string(),
                id: id.to_string(),
                fields,
                sync_groups: None,
            }])
        }
    }

    struct ConcatCrdtMerger;
    impl CrdtMerger for ConcatCrdtMerger {
        fn compact(&self, _model: &str, _field: &str, state: &mut CrdtFieldState) -> Result<()> {
            for (_, bytes) in state.updates.drain(..) {
                state.checkpoint.extend_from_slice(&bytes);
            }
            Ok(())
        }
    }

    #[test]
    fn segment_flush_range_read_posting_index_and_compaction() {
        let mut engine =
            SyncbaseEngine::open(test_schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();

        let mut f1 = BTreeMap::new();
        f1.insert("title".into(), Value::String("Ship segments".into()));
        f1.insert("teamId".into(), Value::String("eng".into()));
        f1.insert("votes".into(), Value::I64(1));
        engine
            .commit_authoritative(
                Some("c1".into()),
                MutationOp::Put {
                    model: "Todo".into(),
                    id: rid("t1"),
                    fields: f1,
                    sync_groups: vec!["team:eng".into()],
                },
            )
            .unwrap();

        let mut f2 = BTreeMap::new();
        f2.insert("title".into(), Value::String("Design icons".into()));
        f2.insert("teamId".into(), Value::String("design".into()));
        engine
            .commit_authoritative(
                Some("c2".into()),
                MutationOp::Put {
                    model: "Todo".into(),
                    id: rid("t2"),
                    fields: f2,
                    sync_groups: vec!["team:design".into()],
                },
            )
            .unwrap();

        // Flush L0 segment #1.
        let seg1 = engine.flush_l0().unwrap().expect("seg1 flushed");
        assert_eq!(seg1.row_count, 2);

        // Patch t1 title and delete t2, then flush L0 segment #2.
        let mut patch = BTreeMap::new();
        patch.insert("title".into(), Value::String("Ship segments v2".into()));
        engine
            .commit_authoritative(
                None,
                MutationOp::Patch {
                    model: "Todo".into(),
                    id: rid("t1"),
                    fields: patch,
                    sync_groups: None,
                },
            )
            .unwrap();
        engine
            .commit_authoritative(
                None,
                MutationOp::Delete {
                    model: "Todo".into(),
                    id: rid("t2"),
                    sync_groups: None,
                },
            )
            .unwrap();
        let seg2 = engine.flush_l0().unwrap().expect("seg2 flushed");
        assert_eq!(seg2.row_count, 2);

        // Verify range-read lookup across both segments.
        let t1 = engine.get("Todo", &rid("t1")).unwrap().unwrap();
        assert_eq!(
            t1.scalar_field("title"),
            Some(&Value::String("Ship segments v2".into()))
        );
        assert_eq!(t1.scalar_field("votes"), Some(&Value::I64(1)));
        assert!(engine.get("Todo", &rid("t2")).unwrap().is_none());

        // Verify posting-list FK scan + sync group filter.
        let mut filter = SyncFilter::default();
        filter.sync_groups.insert("team:eng".into());
        let eng_todos = engine
            .scan_index("Todo", "teamId", "eng", Some(&filter))
            .unwrap();
        assert_eq!(eng_todos.len(), 1);
        assert_eq!(eng_todos[0].0.id, rid("t1"));

        // Compact all segments with watermark high enough to prune t2 tombstone.
        let compacted = engine
            .compact_all(engine.head_seq(), None)
            .unwrap()
            .expect("compacted");
        assert_eq!(compacted.level, 1);
        assert_eq!(compacted.row_count, 1);
        assert_eq!(engine.manifest().segments.len(), 1);
        assert_eq!(
            engine.get("Todo", &rid("t1")).unwrap().unwrap().scalar_field("title"),
            Some(&Value::String("Ship segments v2".into()))
        );
    }

    #[test]
    fn optimistic_rebase_semantic_commands_and_crdt_merge() {
        let mut engine =
            SyncbaseEngine::open(test_schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();
        engine.register_command("incrementVotes", IncrementVotes);

        // Initial authoritative row at seq 1.
        let mut f = BTreeMap::new();
        f.insert("title".into(), Value::String("Initial".into()));
        f.insert("votes".into(), Value::I64(10));
        engine
            .apply_server_batch(&ServerBatch {
                head_seq: 1,
                rejected: vec![],
                events: vec![CommittedEvent {
                    seq: 1,
                    client_event_id: None,
                    sync_groups: None,
                    partition_id: None,
                    op: MutationOp::Put {
                        model: "Todo".into(),
                        id: rid("t1"),
                        fields: f,
                        sync_groups: vec!["team:eng".into()],
                    },
                }],
                ..Default::default()
            })
            .unwrap();

        // Client runs three optimistic ops:
        // 1) semantic command incrementVotes(+3) -> sees 13 locally
        // 2) CRDT delta b"local-"
        // 3) a write that the server will reject
        engine
            .apply_local(
                "local-1",
                MutationOp::Command {
                    name: "incrementVotes".into(),
                    model: "Todo".into(),
                    id: rid("t1"),
                    payload: Value::I64(3),
                    sync_groups: None,
                },
            )
            .unwrap();
        engine
            .apply_local(
                "local-2",
                MutationOp::CrdtUpdate {
                    model: "Todo".into(),
                    id: rid("t1"),
                    field: "body".into(),
                    update: b"local-".to_vec(),
                    sync_groups: None,
                },
            )
            .unwrap();
        let mut bad_patch = BTreeMap::new();
        bad_patch.insert("title".into(), Value::String("Unauthorized".into()));
        engine
            .apply_local(
                "local-bad",
                MutationOp::Patch {
                    model: "Todo".into(),
                    id: rid("t1"),
                    fields: bad_patch,
                    sync_groups: None,
                },
            )
            .unwrap();

        let optimistic = engine.get("Todo", &rid("t1")).unwrap().unwrap();
        assert_eq!(optimistic.scalar_field("votes"), Some(&Value::I64(13)));
        assert_eq!(
            optimistic.scalar_field("title"),
            Some(&Value::String("Unauthorized".into()))
        );

        // Server pushes another user's incrementVotes(+5), a remote CRDT update b"remote-",
        // and rejects "local-bad", while "local-1" and "local-2" are still in flight.
        engine
            .apply_server_batch(&ServerBatch {
                head_seq: 3,
                rejected: vec![RejectedEvent {
                    client_event_id: "local-bad".into(),
                    reason: "forbidden".into(),
                }],
                events: vec![
                    CommittedEvent {
                        seq: 2,
                        client_event_id: Some("other-user-1".into()),
                        sync_groups: None,
                        partition_id: None,
                        op: MutationOp::Command {
                            name: "incrementVotes".into(),
                            model: "Todo".into(),
                            id: rid("t1"),
                            payload: Value::I64(5),
                            sync_groups: None,
                        },
                    },
                    CommittedEvent {
                        seq: 3,
                        client_event_id: Some("other-user-2".into()),
                        sync_groups: None,
                        partition_id: None,
                        op: MutationOp::CrdtUpdate {
                            model: "Todo".into(),
                            id: rid("t1"),
                            field: "body".into(),
                            update: b"remote-".to_vec(),
                            sync_groups: None,
                        },
                    },
                ],
                ..Default::default()
            })
            .unwrap();

        // After rebase:
        // - votes = 10 + 5 (server) + 3 (replayed semantic command!) = 18
        // - title reverted cleanly back to "Initial" because local-bad was rejected
        // - CRDT body contains BOTH remote- and local- deltas!
        let rebased = engine.get("Todo", &rid("t1")).unwrap().unwrap();
        assert_eq!(rebased.scalar_field("votes"), Some(&Value::I64(18)));
        assert_eq!(
            rebased.scalar_field("title"),
            Some(&Value::String("Initial".into()))
        );
        match &rebased.fields.get("body").unwrap().value {
            FieldValue::Crdt(crdt) => {
                assert_eq!(crdt.updates.len(), 2);
                assert_eq!(crdt.updates[0].1, b"remote-");
                assert_eq!(crdt.updates[1].1, b"local-");
            }
            other => panic!("expected CRDT field, got {other:?}"),
        }

        // Flush + second flush + compact with ConcatCrdtMerger collapses CRDT updates into checkpoint.
        engine.flush_l0().unwrap();
        engine
            .apply_server_batch(&ServerBatch {
                head_seq: 4,
                rejected: vec![],
                events: vec![CommittedEvent {
                    seq: 4,
                    client_event_id: Some("local-2".into()),
                    sync_groups: None,
                    partition_id: None,
                    op: MutationOp::CrdtUpdate {
                        model: "Todo".into(),
                        id: rid("t1"),
                        field: "body".into(),
                        update: b"local-".to_vec(),
                        sync_groups: None,
                    },
                }],
                ..Default::default()
            })
            .unwrap();
        engine.flush_l0().unwrap();
        engine.compact_all(0, Some(&ConcatCrdtMerger)).unwrap();

        let after_compact = engine.get("Todo", &rid("t1")).unwrap().unwrap();
        match &after_compact.fields.get("body").unwrap().value {
            FieldValue::Crdt(crdt) => {
                assert_eq!(crdt.checkpoint, b"remote-local-");
                assert!(crdt.updates.is_empty());
            }
            other => panic!("expected CRDT field, got {other:?}"),
        }
    }

    #[test]
    fn overlay_layer_updates_posting_indexes_compound_indexes_sync_groups_and_ranges() {
        let mut engine =
            SyncbaseEngine::open(test_schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();

        // Seed two confirmed rows and flush one to an immutable L0 segment while keeping one in memtable.
        let mut f1 = BTreeMap::new();
        f1.insert("title".into(), Value::String("Alpha".into()));
        f1.insert("teamId".into(), Value::String("eng".into()));
        f1.insert("status".into(), Value::String("todo".into()));
        engine
            .commit_authoritative(
                None,
                MutationOp::Put {
                    model: "Todo".into(),
                    id: rid("t1"),
                    fields: f1,
                    sync_groups: vec!["team:eng".into()],
                },
            )
            .unwrap();
        engine.flush_l0().unwrap();

        let mut f2 = BTreeMap::new();
        f2.insert("title".into(), Value::String("Beta".into()));
        f2.insert("teamId".into(), Value::String("eng".into()));
        f2.insert("status".into(), Value::String("todo".into()));
        engine
            .commit_authoritative(
                None,
                MutationOp::Put {
                    model: "Todo".into(),
                    id: rid("t2"),
                    fields: f2,
                    sync_groups: vec!["team:eng".into()],
                },
            )
            .unwrap();

        // Optimistically:
        // - Move t1 from status=todo -> status=done (and team:eng -> team:design)
        // - Delete t2
        // - Insert brand-new t3 in team:eng, status=todo
        let mut move_t1 = BTreeMap::new();
        move_t1.insert("teamId".into(), Value::String("design".into()));
        move_t1.insert("status".into(), Value::String("done".into()));
        engine
            .apply_local(
                "op-move-t1",
                MutationOp::Patch {
                    model: "Todo".into(),
                    id: rid("t1"),
                    fields: move_t1,
                    sync_groups: Some(vec!["team:design".into()]),
                },
            )
            .unwrap();
        engine
            .apply_local(
                "op-del-t2",
                MutationOp::Delete {
                    model: "Todo".into(),
                    id: rid("t2"),
                    sync_groups: None,
                },
            )
            .unwrap();
        let mut f3 = BTreeMap::new();
        f3.insert("title".into(), Value::String("Gamma".into()));
        f3.insert("teamId".into(), Value::String("eng".into()));
        f3.insert("status".into(), Value::String("todo".into()));
        engine
            .apply_local(
                "op-new-t3",
                MutationOp::Put {
                    model: "Todo".into(),
                    id: rid("t3"),
                    fields: f3,
                    sync_groups: vec!["team:eng".into()],
                },
            )
            .unwrap();

        // Verify the overlay MemLayer itself maintains live posting lists!
        let overlay_list = |e: &SyncbaseEngine<MemoryObjectStore, MemoryWalStore>| {
            e.overlay
                .layer()
                .model("Todo")
                .and_then(|m| {
                    let key = crate::query::canonical::encode_compound_ordered_key(&[
                        &Value::String("design".into()),
                        &Value::String("done".into()),
                    ])?;
                    m.list("__ordx:team_status", &key)
                })
                .is_some()
        };
        assert!(overlay_list(&engine));

        // Single-field index scan sees the overlay automatically.
        let eng_ids: Vec<String> = engine
            .scan_index("Todo", "teamId", "eng", None)
            .unwrap()
            .into_iter()
            .map(|(k, _)| name_of(&k.id))
            .collect();
        assert_eq!(eng_ids, vec!["t3"]);

        let design_ids: Vec<String> = engine
            .scan_index("Todo", "teamId", "design", None)
            .unwrap()
            .into_iter()
            .map(|(k, _)| name_of(&k.id))
            .collect();
        assert_eq!(design_ids, vec!["t1"]);

        // Compound index scan sees the overlay automatically.
        assert_eq!(
            engine
                .count_index("Todo", "team_status", "design\x1fdone", None)
                .unwrap(),
            1
        );
        assert_eq!(
            engine
                .count_index("Todo", "team_status", "eng\x1ftodo", None)
                .unwrap(),
            1
        );

        // Sync-group posting scan sees the overlay automatically (t1 moved, t2 deleted, t3 added).
        let sg_eng: Vec<String> = engine
            .scan_sync_group("team:eng", Some("Todo"))
            .unwrap()
            .into_iter()
            .map(|(k, _)| name_of(&k.id))
            .collect();
        assert_eq!(sg_eng, vec!["t3"]);
        let sg_design: Vec<String> = engine
            .scan_sync_group("team:design", Some("Todo"))
            .unwrap()
            .into_iter()
            .map(|(k, _)| name_of(&k.id))
            .collect();
        assert_eq!(sg_design, vec!["t1"]);

        // Bounded range scan sees merged layers with tombstones removed.
        let ranged: Vec<String> = engine
            .scan_range("Todo", Some(&rid("t1")), Some(&rid("t4")), Some(10), None)
            .unwrap()
            .into_iter()
            .map(|(k, _)| name_of(&k.id))
            .collect();
        assert_eq!(ranged, vec!["t1", "t3"]);

        // Confirmed view is completely untouched by the overlay.
        let confirmed_eng: Vec<String> = engine
            .confirmed_view()
            .scan_index("Todo", "teamId", "eng", None)
            .unwrap()
            .into_iter()
            .map(|(k, _)| name_of(&k.id))
            .collect();
        assert_eq!(confirmed_eng, vec!["t1", "t2"]);

        // Reject op-move-t1 & op-del-t2 -> overlay postings rebuild cleanly on rebase.
        engine
            .apply_server_batch(&ServerBatch {
                head_seq: 3,
                rejected: vec![
                    RejectedEvent {
                        client_event_id: "op-move-t1".into(),
                        reason: "denied".into(),
                    },
                    RejectedEvent {
                        client_event_id: "op-del-t2".into(),
                        reason: "denied".into(),
                    },
                ],
                events: vec![],
                ..Default::default()
            })
            .unwrap();

        assert!(!overlay_list(&engine));
        let after_eng: Vec<String> = engine
            .scan_index("Todo", "teamId", "eng", None)
            .unwrap()
            .into_iter()
            .map(|(k, _)| name_of(&k.id))
            .collect();
        assert_eq!(after_eng, vec!["t1", "t2", "t3"]);
        assert!(engine
            .scan_index("Todo", "teamId", "design", None)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn named_overlays_isolate_drafts_rebase_on_server_batches_and_promote() {
        let mut engine =
            SyncbaseEngine::open(test_schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();
        engine.register_command("incrementVotes", IncrementVotes);

        // Confirmed base row in an immutable segment.
        let mut f1 = BTreeMap::new();
        f1.insert("title".into(), Value::String("Base".into()));
        f1.insert("teamId".into(), Value::String("eng".into()));
        f1.insert("status".into(), Value::String("todo".into()));
        f1.insert("votes".into(), Value::I64(10));
        engine
            .commit_authoritative(
                None,
                MutationOp::Put {
                    model: "Todo".into(),
                    id: rid("t1"),
                    fields: f1,
                    sync_groups: vec!["team:eng".into()],
                },
            )
            .unwrap();
        engine.flush_l0().unwrap();

        // Create two independent named forks over the same confirmed base.
        engine.create_overlay("draft-a", false).unwrap();
        engine.create_overlay("sandbox-b", false).unwrap();
        assert_eq!(engine.list_overlays(), vec!["draft-a", "sandbox-b"]);

        // draft-a runs semantic command + moves status to "review".
        engine
            .apply_local_to_overlay(
                "draft-a",
                "da-1",
                MutationOp::Command {
                    name: "incrementVotes".into(),
                    model: "Todo".into(),
                    id: rid("t1"),
                    payload: Value::I64(4),
                    sync_groups: None,
                },
            )
            .unwrap();
        let mut p_review = BTreeMap::new();
        p_review.insert("status".into(), Value::String("review".into()));
        engine
            .apply_local_to_overlay(
                "draft-a",
                "da-2",
                MutationOp::Patch {
                    model: "Todo".into(),
                    id: rid("t1"),
                    fields: p_review,
                    sync_groups: None,
                },
            )
            .unwrap();

        // sandbox-b deletes t1 entirely.
        engine
            .apply_local_to_overlay(
                "sandbox-b",
                "sb-1",
                MutationOp::Delete {
                    model: "Todo".into(),
                    id: rid("t1"),
                    sync_groups: None,
                },
            )
            .unwrap();

        // Verify strict isolation across views (including posting-list index scans).
        assert_eq!(engine.count_index("Todo", "status", "todo", None).unwrap(), 1);
        assert_eq!(engine.count_index("Todo", "status", "review", None).unwrap(), 0);

        let draft_view = engine.overlay_view("draft-a").unwrap();
        assert_eq!(draft_view.count_index("Todo", "status", "review", None).unwrap(), 1);
        assert_eq!(draft_view.count_index("Todo", "status", "todo", None).unwrap(), 0);
        assert_eq!(
            draft_view.get("Todo", &rid("t1")).unwrap().unwrap().scalar_field("votes"),
            Some(&Value::I64(14))
        );

        let sandbox_view = engine.overlay_view("sandbox-b").unwrap();
        assert!(sandbox_view.get("Todo", &rid("t1")).unwrap().is_none());
        assert_eq!(sandbox_view.count_index("Todo", "teamId", "eng", None).unwrap(), 0);

        // Server commits another user's incrementVotes(+5) -> named overlays automatically rebase!
        engine
            .apply_server_batch(&ServerBatch {
                head_seq: 2,
                rejected: vec![],
                events: vec![CommittedEvent {
                    seq: 2,
                    client_event_id: Some("remote-1".into()),
                    sync_groups: None,
                    partition_id: None,
                    op: MutationOp::Command {
                        name: "incrementVotes".into(),
                        model: "Todo".into(),
                        id: rid("t1"),
                        payload: Value::I64(5),
                        sync_groups: None,
                    },
                }],
                ..Default::default()
            })
            .unwrap();

        // draft-a rebased cleanly: 10 + 5 (server) + 4 (draft-a) = 19, still in "review".
        let draft_after = engine.overlay_view("draft-a").unwrap().get("Todo", &rid("t1")).unwrap().unwrap();
        assert_eq!(draft_after.scalar_field("votes"), Some(&Value::I64(19)));
        assert_eq!(
            draft_after.scalar_field("status"),
            Some(&Value::String("review".into()))
        );

        // Discard sandbox-b; promote draft-a into the default optimistic overlay.
        assert!(engine.discard_overlay("sandbox-b"));
        assert!(!engine.discard_overlay("sandbox-b"));

        let (promoted, affected) = engine.promote_overlay("draft-a").unwrap();
        assert_eq!(promoted.len(), 2);
        assert_eq!(affected.len(), 1);
        assert!(engine.list_overlays().is_empty());

        // Default engine view now sees draft-a's edits & indexes!
        assert_eq!(engine.count_index("Todo", "status", "review", None).unwrap(), 1);
        assert_eq!(
            engine.get("Todo", &rid("t1")).unwrap().unwrap().scalar_field("votes"),
            Some(&Value::I64(19))
        );
        assert_eq!(engine.pending_mutations().len(), 2);
    }

    #[test]
    fn compact_with_migrations_upgrades_old_segments_and_backfills_new_indexes() {
        use crate::schema_ir::{MigrationCastKind, MigrationIR, MigrationStepIR};

        // v1 schema: Todo has `label` (unindexed) and `priority` (string, unindexed).
        let mut s1 = SchemaDescriptor::new();
        s1.add_model(ModelSchema {
            name: "Todo".into(),
            load_strategy: LoadStrategy::Partial,
            fields: vec![
                FieldSchema {
                    name: "label".into(),
                    field_type: FieldType::String,
                    indexed: false,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
                FieldSchema {
                    name: "priority".into(),
                    field_type: FieldType::String,
                    indexed: false,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
                FieldSchema {
                    name: "teamId".into(),
                    field_type: FieldType::String,
                    indexed: true,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
            ],
            indexes: vec![],
            allowed_sync_group_prefixes: vec![],
        });

        let mut engine =
            SyncbaseEngine::open(s1, MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
        let mut f1 = BTreeMap::new();
        f1.insert("label".into(), Value::String("Migrate segments".into()));
        f1.insert("priority".into(), Value::String("1".into()));
        f1.insert("teamId".into(), Value::String("eng".into()));
        engine
            .commit_authoritative(
                None,
                MutationOp::Put {
                    model: "Todo".into(),
                    id: rid("t1"),
                    fields: f1,
                    sync_groups: vec![],
                },
            )
            .unwrap();
        let seg1 = engine.flush_l0().unwrap().unwrap();
        assert_eq!(seg1.schema_version, 1);

        // v2 schema: `label` -> `title`, `priority` cast to Number and newly indexed, sync group `team:{teamId}` backfilled!
        let mut s2 = SchemaDescriptor::new();
        s2.add_model(ModelSchema {
            name: "Todo".into(),
            load_strategy: LoadStrategy::Partial,
            fields: vec![
                FieldSchema {
                    name: "title".into(),
                    field_type: FieldType::String,
                    indexed: false,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
                FieldSchema {
                    name: "priority".into(),
                    field_type: FieldType::Number,
                    indexed: true,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
                FieldSchema {
                    name: "teamId".into(),
                    field_type: FieldType::String,
                    indexed: true,
                    lazy: false,
                    crdt_codec: None,
                    full_text: false,
                },
            ],
            indexes: vec![],
            allowed_sync_group_prefixes: vec!["team:".into()],
        });

        let migrations = vec![MigrationIR {
            from_version: 1,
            to_version: 2,
            steps: vec![
                MigrationStepIR::RenameField {
                    model: "Todo".into(),
                    from: "label".into(),
                    to: "title".into(),
                },
                MigrationStepIR::CastField {
                    model: "Todo".into(),
                    field: "priority".into(),
                    to_kind: MigrationCastKind::Int,
                },
                MigrationStepIR::RecomputeSyncGroups {
                    model: "Todo".into(),
                    templates: vec!["team:{teamId}".into()],
                },
                MigrationStepIR::Reindex {
                    model: "Todo".into(),
                },
            ],
        }];

        // Single-segment migration compaction rewrites & re-indexes to v2!
        let compacted = engine
            .compact_all_with_migrations(s2, 2, &migrations, 0, None)
            .unwrap()
            .expect("single outdated segment should compact to v2");
        assert_eq!(compacted.schema_version, 2);
        assert_eq!(engine.schema_version(), 2);

        let row = engine.get("Todo", &rid("t1")).unwrap().unwrap();
        assert_eq!(
            row.scalar_field("title"),
            Some(&Value::String("Migrate segments".into()))
        );
        assert_eq!(row.scalar_field("priority"), Some(&Value::I64(1)));
        assert!(row.sync_groups.contains("team:eng"));

        // Newly added posting index on `priority` AND backfilled sync-group posting work immediately!
        let by_prio = engine.scan_index("Todo", "priority", "1", None).unwrap();
        assert_eq!(by_prio.len(), 1);
        assert_eq!(by_prio[0].0.id, rid("t1"));
        let by_sg = engine.scan_sync_group("team:eng", Some("Todo")).unwrap();
        assert_eq!(by_sg.len(), 1);
        assert_eq!(by_sg[0].0.id, rid("t1"));
    }

    #[test]
    fn subscription_hash_is_30_bits_and_deterministic() {
        use crate::protocol::subscription_hash;
        let h1 = subscription_hash("Todo", "teamId", "team-1");
        let h2 = subscription_hash("Todo", "teamId", "team-1");
        let h3 = subscription_hash("Todo", "teamId", "team-2");
        assert_eq!(h1, h2);
        assert_ne!(h1, h3);
        assert!(h1 <= 0x3fff_ffff);
        assert!(h3 <= 0x3fff_ffff);
    }

    // ---------------------------------------------------------------------
    // Regression tests for storage/overlay fixes
    // ---------------------------------------------------------------------

    type MemEngine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

    fn new_engine() -> MemEngine {
        SyncbaseEngine::open(test_schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap()
    }

    /// From what its WAL store has, or for an unlogged one (a browser's) from its flushed state.
    fn reopen(engine: MemEngine) -> MemEngine {
        let stored = engine.unlogged.then(|| engine.stored_manifest().unwrap());
        let (o, w) = engine.into_stores();
        if let Some(manifest) = stored {
            w.save_manifest(&manifest).unwrap();
        }
        SyncbaseEngine::open(test_schema(), o, w).unwrap()
    }

    /// A client host's engine (RFC 0004 section 10.9).
    fn replica_engine() -> MemEngine {
        let mut e = new_engine();
        e.set_replica(true).unwrap();
        e
    }

    fn put(id: &str, title: &str, groups: &[&str]) -> MutationOp {
        let mut f = BTreeMap::new();
        f.insert("title".into(), Value::String(title.into()));
        MutationOp::Put {
            model: "Todo".into(),
            id: rid(id),
            fields: f,
            sync_groups: groups.iter().map(|g| g.to_string()).collect(),
        }
    }

    fn patch(id: &str, title: &str) -> MutationOp {
        let mut f = BTreeMap::new();
        f.insert("title".into(), Value::String(title.into()));
        MutationOp::Patch {
            model: "Todo".into(),
            id: rid(id),
            fields: f,
            sync_groups: None,
        }
    }

    fn del(id: &str) -> MutationOp {
        MutationOp::Delete {
            model: "Todo".into(),
            id: rid(id),
            sync_groups: None,
        }
    }

    fn batch_of(head_seq: u64, events: Vec<CommittedEvent>) -> ServerBatch {
        ServerBatch {
            events,
            rejected: vec![],
            head_seq,
            ..Default::default()
        }
    }

    /// Fails once `votes >= 10`, to model a command that goes stale on rebase.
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
            if prev >= 10 {
                return Err(Error::Validation("cap reached".into()));
            }
            let mut fields = BTreeMap::new();
            fields.insert("votes".into(), Value::I64(prev + 1));
            Ok(vec![MutationOp::Patch {
                model: model.into(),
                id: id.into(),
                fields,
                sync_groups: None,
            }])
        }
    }

    #[test]
    fn patch_after_delete_does_not_resurrect_but_put_does() {
        let mut e = new_engine();
        e.commit_authoritative(None, put("t1", "a", &[])).unwrap();
        e.commit_authoritative(None, del("t1")).unwrap();
        e.commit_authoritative(None, patch("t1", "late")).unwrap();
        assert!(e.get("Todo", &rid("t1")).unwrap().is_none());
        e.flush_l0().unwrap();
        assert!(e.get("Todo", &rid("t1")).unwrap().is_none());
        e.commit_authoritative(None, put("t1", "again", &[])).unwrap();
        let row = e.get("Todo", &rid("t1")).unwrap().unwrap();
        assert_eq!(row.scalar_field("title"), Some(&Value::String("again".into())));
        assert_eq!(row.recreated_seq, 4);
    }

    #[test]
    fn server_batch_is_atomic_when_an_event_fails() {
        let mut e = new_engine();
        e.commit_authoritative(None, put("t1", "a", &["team:eng"])).unwrap();
        e.apply_local("p1", patch("t1", "local")).unwrap();
        let before_manifest = e.manifest().clone();
        let before_wal = e.wal().read_from(0).unwrap();

        let bad = batch_of(
            3,
            vec![
                CommittedEvent::new(2, Some("p1".into()), patch("t1", "server")),
                CommittedEvent::new(
                    3,
                    None,
                    MutationOp::Command {
                        name: "missing".into(),
                        model: "Todo".into(),
                        id: rid("t1"),
                        payload: Value::Null,
                        sync_groups: None,
                    },
                ),
            ],
        );
        assert!(e.apply_server_batch(&bad).is_err());
        assert_eq!(e.manifest(), &before_manifest);
        assert_eq!(e.wal().read_from(0).unwrap(), before_wal);
        assert_eq!(e.wal().load_manifest().unwrap(), before_manifest);
        assert_eq!(e.pending_mutations().len(), 1);
        assert_eq!(
            e.confirmed_view().get("Todo", &rid("t1")).unwrap().unwrap().scalar_field("title"),
            Some(&Value::String("a".into()))
        );
        assert_eq!(
            e.get("Todo", &rid("t1")).unwrap().unwrap().scalar_field("title"),
            Some(&Value::String("local".into()))
        );
    }

    #[test]
    fn a_batch_event_applies_its_ops() {
        let mut e = new_engine();
        e.apply_local("c1", MutationOp::CrdtUpdate {
            model: "Todo".into(),
            id: rid("t1"),
            field: "body".into(),
            update: b"a".to_vec(),
            sync_groups: None,
        })
        .unwrap();
        assert_eq!(e.pending_mutations().len(), 1);

        let ev = CommittedEvent::new(
            1,
            Some("c1".into()),
            MutationOp::Batch {
                model: "Todo".into(),
                id: rid("t1"),
                ops: vec![
                    put("t1", "x", &[]),
                    MutationOp::CrdtUpdate {
                        model: "Todo".into(),
                        id: rid("t1"),
                        field: "body".into(),
                        update: b"a".to_vec(),
                        sync_groups: None,
                    },
                ],
                sync_groups: Some(vec!["team:eng".into()]),
            },
        );
        // JSON round-trip with TS field names.
        let json = serde_json::to_string(&ev).unwrap();
        assert!(json.contains("\"op\":\"batch\""));
        assert!(!json.contains("partitionId"));
        let ev: CommittedEvent = serde_json::from_str(&json).unwrap();

        e.apply_server_batch(&batch_of(1, vec![ev])).unwrap();
        assert!(e.pending_mutations().is_empty());
        let row = e.get("Todo", &rid("t1")).unwrap().unwrap();
        assert_eq!(row.scalar_field("title"), Some(&Value::String("x".into())));
        assert!(row.sync_groups.contains("team:eng"));
        assert_eq!(e.scan_sync_group("team:eng", None).unwrap().len(), 1);

        // Multi-row batch: primary untouched, so groups go to rows without
        // explicit groups (t3), not to rows that set their own (t2).
        let multi = MutationOp::Batch {
            model: "Todo".into(),
            id: rid("t1-log"),
            ops: vec![put("t2", "y", &["team:design"]), patch("t3", "z")],
            sync_groups: Some(vec!["team:ops".into()]),
        };
        e.commit_authoritative(None, multi).unwrap();
        assert_eq!(e.head_seq(), 2);
        let t2 = e.get("Todo", &rid("t2")).unwrap().unwrap();
        assert_eq!(t2.sync_groups, ["team:design".to_string()].into());
        let t3 = e.get("Todo", &rid("t3")).unwrap().unwrap();
        assert_eq!(t3.sync_groups, ["team:ops".to_string()].into());
        assert!(e.get_raw_confirmed("Todo", &rid("t1-log")).unwrap().is_none());
    }

    #[test]
    fn committed_event_json_without_optional_fields_parses() {
        let json = r#"{"seq":5,"clientEventId":null,"op":{"op":"delete","model":"Todo","id":"t1"}}"#;
        let ev: CommittedEvent = serde_json::from_str(json).unwrap();
        assert_eq!(ev.sync_groups, None);
        let out = serde_json::to_string(&ev).unwrap();
        assert!(!out.contains("\"syncGroups\""));
    }

    #[test]
    fn failed_push_local_leaves_overlay_unchanged() {
        let mut e = new_engine();
        e.apply_local("ok", patch("t1", "a")).unwrap();
        let err = e.apply_local(
            "bad",
            MutationOp::Batch {
                model: "Todo".into(),
                id: rid("t1"),
                ops: vec![
                    patch("t1", "b"),
                    put("other", "c", &[]),
                    MutationOp::Command {
                        name: "missing".into(),
                        model: "Todo".into(),
                        id: rid("t1"),
                        payload: Value::Null,
                        sync_groups: None,
                    },
                ],
                sync_groups: None,
            },
        );
        assert!(err.is_err());
        assert!(e.get("Todo", &rid("other")).unwrap().is_none());
        assert_eq!(e.pending_mutations().len(), 1);
        assert_eq!(
            e.get("Todo", &rid("t1")).unwrap().unwrap().scalar_field("title"),
            Some(&Value::String("a".into()))
        );
        let (p, _) = e.apply_local("next", patch("t1", "d")).unwrap();
        assert_eq!(p.local_seq, 2);
    }

    #[test]
    fn a_write_put_back_keeps_its_place_among_the_pending_ones() {
        let mut e = new_engine();
        let title = |e: &SyncbaseEngine<_, _>| e.get("Todo", &rid("t1")).unwrap().unwrap().scalar_field("title").cloned();
        let saved = |op, seq| LocalWrite { local_seq: Some(seq), ..LocalWrite::from(op) };
        // Reopened with one saved write: the next one is numbered after it.
        e.apply_local("four", saved(put("t1", "four", &[]), 4)).unwrap();
        assert_eq!(e.apply_local("five", patch("t1", "five")).unwrap().0.local_seq, 5);
        // One from before them goes below both, and later writes still come last.
        let mut votes = BTreeMap::from([("title".into(), Value::String("two".into()))]);
        votes.insert("votes".into(), Value::I64(2));
        let two = MutationOp::Put { model: "Todo".into(), id: rid("t1"), fields: votes, sync_groups: vec![] };
        let (_, affected) = e.apply_local("two", saved(two, 2)).unwrap();
        assert_eq!(affected.len(), 1);
        let order = |e: &SyncbaseEngine<_, _>| e.pending_mutations().iter().map(|p| (p.local_seq, p.client_event_id.clone())).collect::<Vec<_>>();
        assert_eq!(order(&e), [(2, "two".into()), (4, "four".into()), (5, "five".into())]);
        assert_eq!(title(&e), Some(Value::String("five".into())));
        // One that does not apply changes nothing.
        let unknown = MutationOp::Command { name: "missing".into(), model: "Todo".into(), id: rid("t1"), payload: Value::Null, sync_groups: None };
        assert!(e.apply_local("three", saved(unknown, 3)).is_err());
        assert_eq!(order(&e).len(), 3);
        assert_eq!(e.apply_local("six", patch("t1", "six")).unwrap().0.local_seq, 6);
        assert_eq!(title(&e), Some(Value::String("six".into())));
    }

    #[test]
    fn rebase_skips_stale_pending_without_dropping_others() {
        let mut e = new_engine();
        e.register_command("capped", CappedIncrement);
        e.commit_authoritative(None, put("t1", "a", &[])).unwrap();
        let cmd = MutationOp::Command {
            name: "capped".into(),
            model: "Todo".into(),
            id: rid("t1"),
            payload: Value::Null,
            sync_groups: None,
        };
        e.apply_local("inc", cmd).unwrap();
        e.apply_local("title", patch("t1", "mine")).unwrap();

        let mut f = BTreeMap::new();
        f.insert("votes".into(), Value::I64(10));
        let set_votes = MutationOp::Patch {
            model: "Todo".into(),
            id: rid("t1"),
            fields: f,
            sync_groups: None,
        };
        e.apply_server_batch(&batch_of(2, vec![CommittedEvent::new(2, None, set_votes)]))
            .unwrap();
        assert_eq!(e.pending_mutations().len(), 2);
        let row = e.get("Todo", &rid("t1")).unwrap().unwrap();
        assert_eq!(row.scalar_field("votes"), Some(&Value::I64(10)));
        assert_eq!(row.scalar_field("title"), Some(&Value::String("mine".into())));
    }

    #[test]
    fn partition_fields_follow_source_order_across_hydration_and_reopen() {
        let mut e = new_engine();
        reload(&mut e, vec![], 1000, &[("A", 5), ("B", 1000)]);
        let mut row = RowState::default();
        apply_primitive_op(&mut row, 70, &put("slice", "partial", &[])).unwrap();
        row.partition = Some("A".into());
        let page = vec![(RowKey::new("Todo", rid("slice")), row)];
        e.hydrate_partial_rows(page.clone()).unwrap();
        assert_eq!(e.manifest().partition_seqs["A"], 5);
        let update = |seq, title: &str| {
            let mut event = CommittedEvent::new(seq, None, patch("slice", title));
            event.partition_id = Some("A".into());
            let mut batch = batch_of(1000, vec![event]);
            batch.partition_seqs = Some(BTreeMap::from([("A".into(), seq)]));
            batch
        };
        e.apply_server_batch(&update(6, "older")).unwrap();
        assert_eq!(e.get("Todo", &rid("slice")).unwrap().unwrap(), page[0].1);
        let mut e = reopen(e);
        e.hydrate_partial_rows(page.clone()).unwrap();
        assert_eq!(e.get("Todo", &rid("slice")).unwrap().unwrap(), page[0].1);
        e.apply_server_batch(&update(71, "newer")).unwrap();
        assert_eq!(e.head_seq(), 1000);
        let row = reopen(e).get("Todo", &rid("slice")).unwrap().unwrap();
        assert_eq!(row.fields["title"].seq, 71);
        assert_eq!(row.scalar_field("title"), Some(&Value::String("newer".into())));
    }

    #[test]
    fn uncovered_rows_are_the_live_rows_in_no_list_the_newest_first() {
        let mut e = replica_engine();
        let teams = [Some("a"), Some("b"), Some("a\u{1f}x"), None];
        let status = [Some("x"), Some("y"), Some("x\u{1f}x"), None];
        for i in 0..64usize {
            let mut fields = BTreeMap::from([("title".to_string(), Value::String("t".into()))]);
            for (field, values) in [("teamId", teams[i % 4]), ("status", status[i / 4 % 4])] {
                fields.extend(values.map(|v| (field.to_string(), Value::String(v.into()))));
            }
            e.commit_authoritative(None, MutationOp::Put { model: "Todo".into(), id: rid(&format!("r{i:02}")), fields, sync_groups: vec![] }).unwrap();
            if i % 20 == 19 {
                e.flush_l0().unwrap();
            }
        }
        // Flushed rows that moved to another list, and that went.
        for i in 0..8 {
            let fields = BTreeMap::from([("teamId".to_string(), Value::String("b".into()))]);
            e.commit_authoritative(None, MutationOp::Patch { model: "Todo".into(), id: rid(&format!("r{i:02}")), fields, sync_groups: None }).unwrap();
        }
        e.commit_authoritative(None, del("r11")).unwrap();
        let slice = |index: &str, key: &str| ("Todo".to_string(), index.to_string(), key.to_string());
        let one = rid("r30");
        for lists in [vec![], vec![slice("teamId", "a")], vec![slice("teamId", "b"), slice("status", "x"), slice("id", &one)],
            vec![slice("team_status", "a\u{1f}x\u{1f}x"), slice("teamId", "none")], vec![slice("gone", "a")]] {
            let held: BTreeSet<RowKey> = lists.iter().flat_map(|(m, index, key)| match index.as_str() {
                "id" => vec![RowKey::new(m, key)],
                _ => e.confirmed_view().scan_index(m, index, key, None).unwrap().into_iter().map(|(k, _)| k).collect(),
            }).collect();
            let mut rows = e.confirmed_view().scan_model("Todo", None).unwrap();
            rows.retain(|(k, _)| !held.contains(k));
            rows.sort_by_key(|(_, r)| std::cmp::Reverse(r.updated_seq));
            let want: Vec<RowKey> = rows.into_iter().map(|(k, _)| k).collect();
            assert!(!want.is_empty() && (lists.is_empty() || lists[0].1 == "gone" || want.len() < 63), "{lists:?}");
            assert_eq!(e.uncovered_rows(&["Todo".into()], &lists).unwrap(), want, "{lists:?}");
        }
    }

    /// A bootstrap of public rows takes the place of what `e` holds.
    fn reload(e: &mut MemEngine, rows: Vec<(RowKey, RowState)>, head: u64, partitions: &[(&str, u64)]) {
        let mut copy = e.begin_load(MemoryWalStore::new());
        let partitions = partitions.iter().map(|(p, seq)| (p.to_string(), *seq)).collect();
        copy.load_snapshot(rows, head, partitions, BTreeSet::new()).unwrap();
        e.finish_load(copy).unwrap();
    }

    fn title(e: &MemEngine, id: &str) -> Option<String> {
        e.get("Todo", &rid(id)).unwrap().map(|row| match row.scalar_field("title") {
            Some(Value::String(s)) => s.clone(),
            other => panic!("{other:?}"),
        })
    }

    fn row_of(id: &str, seq: u64, title: &str) -> (RowKey, RowState) {
        let mut row = RowState::default();
        apply_primitive_op(&mut row, seq, &put(id, title, &[])).unwrap();
        (RowKey::new("Todo", rid(id)), row)
    }

    #[test]
    fn a_reload_shows_nothing_until_it_is_whole_and_keeps_the_edits_it_did_not_settle() {
        for unlogged in [false, true] {
            let mut e = replica_engine();
            e.set_unlogged(unlogged);
            let event = |seq, cid: Option<&str>, op| CommittedEvent::new(seq, cid.map(Into::into), op);
            e.apply_server_batch(&batch_of(9, vec![event(8, None, put("old", "old", &[])), event(9, None, put("both", "old", &[]))])).unwrap();
            e.flush_l0().unwrap();
            e.apply_server_batch(&batch_of(10, vec![event(10, None, put("late", "old", &[]))])).unwrap();
            e.apply_local("sent", patch("both", "sent")).unwrap();
            e.apply_local("mine", patch("new", "mine")).unwrap();
            e.create_overlay("draft", true).unwrap();
            let mut copy = e.begin_load(MemoryWalStore::new());
            copy.load_snapshot(vec![row_of("both", 2, "first"), row_of("new", 3, "theirs")], 4, BTreeMap::new(), BTreeSet::new()).unwrap();
            copy.flush_l0().unwrap();
            // The copy catches up, with the event of an edit made here; meanwhile the app goes on.
            copy.apply_server_batch(&batch_of(5, vec![event(5, Some("sent"), patch("both", "sent"))])).unwrap();
            e.apply_local("later", put("own", "later", &[])).unwrap();
            assert_eq!([title(&e, "old"), title(&e, "both"), title(&e, "new")], [Some("old".into()), Some("sent".into()), None]);
            let settled = e.finish_load(copy).unwrap();
            assert_eq!(settled.confirmed, ["sent".to_string()].into());
            let check = |e: &MemEngine| {
                assert_eq!([title(e, "old"), title(e, "late")], [None, None]);
                assert_eq!(e.confirmed_view().get("Todo", &rid("both")).unwrap().unwrap().updated_seq, 5);
                assert_eq!((e.head_seq(), e.is_complete()), (5, true));
            };
            check(&e);
            let shown = [Some("sent".to_string()), Some("mine".into()), Some("later".into())];
            assert_eq!([title(&e, "both"), title(&e, "new"), title(&e, "own")], shown);
            assert_eq!(e.pending_mutations().iter().map(|p| p.client_event_id.as_str()).collect::<Vec<_>>(), ["mine", "later"]);
            assert_eq!(e.overlay_pending_mutations("draft").unwrap().len(), 1);
            e.apply_server_batch(&batch_of(6, vec![event(6, None, put("old", "back", &[]))])).unwrap();
            e.flush_l0().unwrap();
            let objects = e.objects().list_prefix("").unwrap();
            let mut named = e.stored_object_keys();
            named.sort();
            assert_eq!(objects, named, "nothing of the old rows is left");
            let e = reopen(e);
            assert_eq!([title(&e, "old"), title(&e, "both"), title(&e, "late")], [Some("back".into()), Some("sent".into()), None]);
        }
    }

    #[test]
    fn a_clear_or_a_purge_ends_a_load_and_what_was_fetched_before_it() {
        type Step = fn(&mut MemEngine);
        // What it does, and whether a load may go on after it.
        let steps: [(Step, bool); 6] = [
            (|e| drop(e.clear().unwrap()), false),
            (|e| drop(e.purge_unauthorized_rows(&BTreeSet::new()).unwrap()), false),
            (|e| reload(e, vec![], 3, &[]), false),
            (|e| drop(e.evict_rows(&[RowKey::new("Todo", rid("gone"))]).unwrap()), true),
            // The server takes away a row this client does not hold, but may be fetching.
            (|e| {
                let mut page = batch_of(2, vec![]);
                page.evicted_keys = vec![crate::Eviction { key: RowKey::new("Todo", rid("gone")), partition_id: None, seq: 2 }];
                e.apply_server_batch(&page).unwrap();
            }, true),
            (|e| drop(e.apply_server_batch(&batch_of(2, vec![CommittedEvent::new(2, None, put("t2", "b", &[]))])).unwrap()), true),
        ];
        for (i, (step, goes_on)) in steps.into_iter().enumerate() {
            let mut e = replica_engine();
            e.apply_server_batch(&batch_of(1, vec![CommittedEvent::new(1, None, put("t1", "a", &["g"]))])).unwrap();
            let (token, mut copy) = (e.read_token(), e.begin_load(MemoryWalStore::new()));
            copy.load_snapshot(vec![row_of("new", 1, "new")], 1, BTreeMap::new(), BTreeSet::new()).unwrap();
            copy.flush_l0().unwrap();
            step(&mut e);
            assert_eq!(e.check_read(token).is_ok(), goes_on, "read, step {i}");
            assert_eq!(e.check_load(token).is_ok(), goes_on, "load, step {i}");
            assert_eq!(e.finish_load(copy).is_ok(), goes_on, "step {i}");
            assert_eq!(title(&e, "new").is_some(), goes_on, "step {i}");
            assert!(goes_on || !e.objects().list_prefix("").unwrap().iter().any(|k| !e.stored_object_keys().contains(k) && k.starts_with("seg")), "step {i}");
        }
    }

    #[test]
    fn an_answer_goes_in_without_the_rows_the_server_took_away_meanwhile() {
        let row = |id: &str, seq, partition: Option<&str>| {
            let (key, mut row) = row_of(id, seq, id);
            row.partition = partition.map(Into::into);
            (key, row)
        };
        for unlogged in [false, true] {
            let mut e = replica_engine();
            e.set_unlogged(unlogged);
            let token = e.read_token();
            let mut page = batch_of(6, vec![]);
            let take = |id: &str, partition: Option<&str>, seq| crate::Eviction { key: RowKey::new("Todo", rid(id)), partition_id: partition.map(Into::into), seq };
            // Not held here: the answer that brings them is still on its way.
            page.evicted_keys = vec![take("left", None, 5), take("back", None, 5)];
            e.apply_server_batch(&page).unwrap();
            e.check_read(token).unwrap();
            e.hydrate_partial_rows(vec![row("left", 4, None), row("back", 5, None), row("other", 1, None)]).unwrap();
            assert_eq!(["left", "back", "other"].map(|id| title(&e, id).is_some()), [false, true, true]);
            page.evicted_keys = vec![take("p", Some("A"), 9)];
            page.partition_seqs = Some([("A".to_string(), 9)].into());
            e.apply_server_batch(&page).unwrap();
            e.hydrate_partial_rows(vec![row("p", 8, Some("A"))]).unwrap();
            assert_eq!(title(&e, "p"), None);
            e.hydrate_partial_rows(vec![row("p", 3, Some("B"))]).unwrap();
            assert!(title(&e, "p").is_some(), "another partition's positions say nothing of it");
            // Too many to remember: fetch again.
            page.evicted_keys = (0..=EVICTED_KEPT).map(|i| take(&format!("x{i}"), Some("A"), 10)).collect();
            page.partition_seqs = Some([("A".to_string(), 10)].into());
            let mut copy = e.begin_load(MemoryWalStore::new());
            copy.load_snapshot(vec![], 9, BTreeMap::new(), BTreeSet::new()).unwrap();
            e.apply_server_batch(&page).unwrap();
            assert!(e.check_read(token).is_err());
            e.finish_load(copy).unwrap();
        }
    }

    #[test]
    fn the_stored_manifest_never_claims_more_than_the_segments_hold() {
        let covers = |e: &MemEngine| e.stored_manifest().map(|m| (m.coverage.cursors.workspace, m.coverage.groups.map(|g| g.len())));
        let mut e = replica_engine();
        e.set_unlogged(true);
        e.hydrate_rows(&[row_of("a", 1, "a")], Some(1)).unwrap();
        e.complete(["g".to_string(), "h".into()].into()).unwrap();
        assert_eq!(covers(&e), None, "its rows are in memory only");
        let advance = |e: &mut MemEngine, seq| e.update_coverage(|c| c.cursors.workspace = seq).unwrap();
        advance(&mut e, 1);
        e.start_job(JobRequest::Flush).unwrap();
        // An event during the flush is not in the segment it writes.
        e.apply_server_batch(&batch_of(2, vec![CommittedEvent::new(2, None, put("b", "b", &["h"]))])).unwrap();
        advance(&mut e, 2);
        e.finish_jobs().unwrap();
        assert_eq!(covers(&e), Some((1, Some(2))));
        e.flush_l0().unwrap();
        assert_eq!(covers(&e), Some((2, Some(2))));
        // A lost group leaves the segments and what they cover together.
        e.purge_unauthorized_rows(&["g".to_string()].into()).unwrap();
        assert_eq!(covers(&e), Some((2, Some(1))));
        // An atomic page moves a row from a segment to memory.
        let mut page = batch_of(3, vec![CommittedEvent::new(3, None, put("a", "a3", &[]))]);
        page.evicted_keys = vec![crate::Eviction { key: RowKey::new("Todo", rid("z")), partition_id: None, seq: 3 }];
        e.apply_server_batch(&page).unwrap();
        advance(&mut e, 3);
        assert_eq!(covers(&e), None);
        e.flush_l0().unwrap();
        assert_eq!(covers(&e), Some((3, Some(1))));
        advance(&mut e, 4);
        e.flush_l0().unwrap();
        assert_eq!(covers(&e), Some((4, Some(1))), "a flush with no rows to write");
    }

    #[test]
    fn a_replica_knows_after_a_restart_which_groups_and_lists_it_holds() {
        let row = |id: &str, seq: u64, team: &str, group: &str| {
            let mut row = RowState::default();
            let MutationOp::Put { model, id, mut fields, sync_groups } = put(id, id, &[group]) else { unreachable!() };
            fields.insert("teamId".into(), Value::String(team.into()));
            apply_primitive_op(&mut row, seq, &MutationOp::Put { model, id: id.clone(), fields, sync_groups }).unwrap();
            (RowKey { model: "Todo".into(), id }, row)
        };
        let slice = |index: &str, key: &str| ("Todo".to_string(), index.to_string(), key.to_string());
        let groups = |names: &[&str]| names.iter().map(|g| g.to_string()).collect::<BTreeSet<_>>();
        let mut e = replica_engine();
        let asked = groups(&["a", "b", "c"]);
        assert!(e.confirm_groups(&asked, &groups(&[])).unwrap().1, "nothing was loaded yet");
        // `id` names a row, not a list.
        let rows = vec![row("x", 1, "t1", "a"), row("y", 2, "t1", "b")];
        let mut copy = e.begin_load(MemoryWalStore::new());
        copy.load_snapshot(rows, 5, BTreeMap::from([("p".into(), 5)]), groups(&["a", "b"])).unwrap();
        copy.hydrate_slice(slice("teamId", "t1"), Vec::new()).unwrap();
        copy.hydrate_slice(slice("id", &rid("w")), vec![row("w", 3, "t3", "a")]).unwrap();
        e.finish_load(copy).unwrap();
        e.hydrate_slice(slice("teamId", "t2"), vec![row("z", 9, "t2", "a")]).unwrap();
        assert_eq!(e.head_seq(), 5, "events up to the list's newest row are still to come");
        let mut e = reopen(e);
        let held = [slice("teamId", "t1"), slice("teamId", "t2"), slice("id", &rid("w"))];
        assert_eq!(e.held_slices().unwrap(), held);

        let (gone, lacks) = e.confirm_groups(&asked, &groups(&["a", "b"])).unwrap();
        assert!(gone.is_empty() && !lacks && e.manifest().partition_seqs["p"] == 5);
        // A server may send a row of a group it did not name: it goes with the next hello.
        e.hydrate_rows(&[row("v", 4, "t1", "c")], None).unwrap();
        let (gone, lacks) = e.confirm_groups(&asked, &groups(&["a", "b"])).unwrap();
        assert!(gone.iter().map(|r| r.key.id.clone()).eq([rid("v")]) && !lacks);
        let (gone, lacks) = e.confirm_groups(&asked, &groups(&["a"])).unwrap();
        assert_eq!(gone.iter().map(|r| r.key.id.clone()).collect::<Vec<_>>(), [rid("y")]);
        assert!(!lacks);
        let mut e = reopen(e);
        assert!(e.confirm_groups(&asked, &groups(&["a", "b"])).unwrap().1, "the rows of b are gone");
        assert!(e.confirm_groups(&groups(&[]), &groups(&["a", "b"])).unwrap().1, "none asked for is all");
        assert!(!e.confirm_groups(&groups(&[]), &groups(&["a"])).unwrap().1);

        e.trim_replica(1, 1).unwrap();
        // `t1` was loaded first, so it goes; of the rows left in no list `w` changed last.
        assert_eq!(e.held_slices().unwrap(), held[1..]);
        assert!(e.get("Todo", &rid("x")).unwrap().is_none());
        let mut e = reopen(e);
        assert_eq!(e.held_slices().unwrap(), held[1..]);
        e.set_schema_version(e.schema_version()).unwrap();
        assert!(!e.confirm_groups(&asked, &groups(&["a"])).unwrap().1);
        e.apply_local("p1", put("t1", "of the old schema", &["a"])).unwrap();
        e.set_schema_version(e.schema_version()).unwrap();
        assert_eq!(e.pending_mutations().len(), 1);
        e.set_schema_version(7).unwrap();
        assert!(e.pending_mutations().is_empty() && e.get("Todo", &rid("t1")).unwrap().is_none());
        assert_eq!(e.take_dropped_writes()[0].write.client_event_id, "p1");
        assert!(reopen(e).confirm_groups(&asked, &groups(&["a"])).unwrap().1, "the rows are of another schema");
    }

    fn from_partition(pid: &str, seq: u64, ops: Vec<MutationOp>) -> ServerBatch {
        let first = seq + 1 - ops.len() as u64;
        let events = ops.into_iter().zip(first..).map(|(op, seq)| {
            let mut event = CommittedEvent::new(seq, None, op);
            event.partition_id = Some(pid.into());
            event
        }).collect();
        let mut batch = batch_of(seq, events);
        batch.partition_seqs = Some(BTreeMap::from([(pid.into(), seq)]));
        batch
    }

    fn row_in(pid: &str, seq: u64, title: &str) -> RowState {
        let mut row = RowState::default();
        apply_primitive_op(&mut row, seq, &put("x", title, &[])).unwrap();
        row.partition = Some(pid.into());
        row
    }

    fn x_clash() -> IdClash {
        IdClash { key: RowKey::new("Todo", rid("x")), shown: "A".into(), hidden: "B".into() }
    }

    fn votes(id: &str, n: i64) -> MutationOp {
        MutationOp::Patch {
            model: "Todo".into(),
            id: rid(id),
            fields: BTreeMap::from([("votes".into(), Value::I64(n))]),
            sync_groups: None,
        }
    }

    #[test]
    fn evictions_are_source_local() {
        let mut e = replica_engine();
        e.apply_server_batch(&from_partition("A", 4, vec![put("x", "new", &[])])).unwrap();
        let mut e = reopen(e);
        let key = RowKey::new("Todo", rid("x"));
        let mut row = e.get("Todo", &rid("x")).unwrap().unwrap();
        apply_primitive_op(&mut row, 70, &patch("x", "partial")).unwrap();
        e.hydrate_partial_rows(vec![(key.clone(), row.clone())]).unwrap();
        let eviction = |pid: &str, seq| crate::Eviction { key: key.clone(), partition_id: Some(pid.into()), seq };
        let mut page = batch_of(1001, vec![]);
        page.partition_seqs = Some(BTreeMap::from([("A".into(), 69), ("B".into(), 1001)]));
        page.evicted_keys = vec![eviction("A", 6), eviction("B", 1001)];
        e.apply_server_batch(&page).unwrap();
        let mut e = reopen(e);
        assert_eq!(e.get("Todo", &rid("x")).unwrap(), Some(row));
        page.partition_seqs.as_mut().unwrap().insert("A".into(), 71);
        page.evicted_keys = vec![eviction("A", 71)];
        e.apply_server_batch(&page).unwrap();
        assert!(reopen(e).get("Todo", &rid("x")).unwrap().is_none());
    }

    /// Two partitions each write a row `x`. In every order of arrival, over a flush and a reopen
    /// at every step, the row shown is one partition's own, the rest of each batch applies and
    /// both cursors advance.
    #[test]
    fn a_clashing_id_never_mixes_rows_or_stops_a_batch() {
        // B's clock is far ahead: comparing clocks would pick B.
        let steps: [Vec<ServerBatch>; 2] = [
            vec![
                from_partition("A", 2, vec![put("x", "a", &[]), put("a1", "a1", &[])]),
                from_partition("A", 4, vec![votes("x", 1), put("a2", "a2", &[])]),
            ],
            vec![
                from_partition("B", 902, vec![put("x", "b", &[]), put("b1", "b1", &[])]),
                from_partition("B", 904, vec![patch("x", "b!"), put("b2", "b2", &[])]),
            ],
        ];
        for order in [[0, 0, 1, 1], [0, 1, 0, 1], [0, 1, 1, 0], [1, 0, 0, 1], [1, 0, 1, 0], [1, 1, 0, 0]] {
            // The browser host keeps the cursors itself and logs nothing: it only flushes.
            for (host, restarts) in (0..27u32).map(|r| (false, r)).chain((0..27).map(|r| (true, r))) {
                let at = |i: u32| restarts / 3u32.pow(i) % 3;
                if host && (0..3).any(|i| at(i) > 1) { continue; } // The same run as its flush.
                let mut e = replica_engine();
                e.set_unlogged(host);
                let mut next = [0, 0];
                let (mut found, mut seen) = (Vec::new(), BTreeSet::new());
                for (i, p) in order.into_iter().enumerate() {
                    let mut batch = steps[p][next[p]].clone();
                    if host {
                        batch.partition_seqs = None;
                        batch.source_filtered = true;
                    }
                    e.apply_server_batch(&batch).unwrap();
                    next[p] += 1;
                    seen.insert(p);
                    found.extend(e.take_id_clashes());
                    if i < 3 && at(i as u32) > 0 { e.flush_l0().unwrap(); }
                    if i < 3 && at(i as u32) > 1 && !host { e = reopen(e); }
                    let row = e.get("Todo", &rid("x")).unwrap().unwrap();
                    let winner = usize::from(!seen.contains(&0));
                    let ctx = format!("host {host} order {order:?} restarts {restarts} step {i}");
                    assert_eq!(row.partition.as_deref(), Some(["A", "B"][winner]), "{ctx}");
                    let title = if winner == 0 { "a" } else if next[1] == 1 { "b" } else { "b!" };
                    assert_eq!(row.scalar_field("title"), Some(&Value::String(title.into())), "{ctx}");
                    let n = (winner == 0 && next[0] == 2).then_some(Value::I64(1));
                    assert_eq!(row.scalar_field("votes"), n.as_ref(), "{ctx}");
                    assert_eq!(found.is_empty(), seen.len() < 2, "{ctx}");
                }
                assert!(found.iter().all(|c| *c == x_clash()));
                for id in ["a1", "a2", "b1", "b2"] {
                    assert!(e.get("Todo", &rid(id)).unwrap().is_some(), "{id}");
                }
                if host { e.flush_l0().unwrap(); } else {
                    assert_eq!(e.manifest.partition_seqs, BTreeMap::from([("A".into(), 4), ("B".into(), 904)]));
                }
                assert_eq!(reopen(e).get("Todo", &rid("x")).unwrap().unwrap().partition.as_deref(), Some("A"));
            }
        }
    }

    #[test]
    fn loads_and_snapshots_with_a_clashing_id_keep_one_whole_row() {
        let key = RowKey::new("Todo", rid("x"));
        let (a, b) = (row_in("A", 3, "a"), row_in("B", 900, "b"));
        let y = (RowKey::new("Todo", rid("y")), row_in("B", 901, "y"));
        for flushed in [false, true] {
            for (held, loaded) in [(&a, &b), (&b, &a)] {
                let mut e = replica_engine();
                e.hydrate_partial_rows(vec![(key.clone(), held.clone())]).unwrap();
                if flushed { e.flush_l0().unwrap(); }
                assert!(e.take_id_clashes().is_empty());
                e.hydrate_partial_rows(vec![(key.clone(), loaded.clone()), y.clone()]).unwrap();
                assert_eq!(e.take_id_clashes(), vec![x_clash()]);
                assert_eq!(e.get("Todo", &rid("x")).unwrap().as_ref(), Some(&a));
                let e = reopen(e);
                assert_eq!(e.get("Todo", &rid("x")).unwrap().as_ref(), Some(&a));
                assert_eq!(e.get("Todo", &rid("y")).unwrap().as_ref(), Some(&y.1));
            }
        }
        for rows in [[&a, &b], [&b, &a]] {
            let rows: Vec<_> = rows.map(|r| (key.clone(), r.clone())).into_iter().chain([y.clone()]).collect();
            let mut e = replica_engine();
            e.hydrate_rows(&rows, Some(5)).unwrap();
            assert_eq!(e.take_id_clashes(), vec![x_clash()]);
            assert_eq!(reopen(e).get("Todo", &rid("x")).unwrap().as_ref(), Some(&a));
            let mut e = replica_engine();
            reload(&mut e, rows, 901, &[("A", 3), ("B", 901)]);
            assert_eq!(e.take_id_clashes(), vec![x_clash()]);
            assert_eq!(reopen(e).get("Todo", &rid("x")).unwrap().as_ref(), Some(&a));
        }
        // A page completing a patched row with a point read: the read's row may be the other one.
        for (held, pid, seq) in [(None, "B", 950), (Some(&a), "B", 950), (Some(&b), "A", 9)] {
            let mut e = replica_engine();
            if let Some(held) = held { e.hydrate_partial_rows(vec![(key.clone(), held.clone())]).unwrap(); }
            let read = if pid == "A" { &a } else { &b };
            e.apply_server_page(&from_partition(pid, seq, vec![patch("x", "newer")]), vec![(key.clone(), read.clone())]).unwrap();
            let row = reopen(e).get("Todo", &rid("x")).unwrap().unwrap();
            let shown = if held.is_some() { "A" } else { "B" };
            assert_eq!(row.partition.as_deref(), Some(shown), "{pid}");
            assert_eq!(row.recreated_seq, if shown == "A" { 3 } else { 900 });
        }
    }

    /// A deleted row gives its ID up, and is not a clash.
    #[test]
    fn a_deleted_row_gives_way_to_another_partition() {
        for (first, second) in [("A", "B"), ("B", "A")] {
            let mut e = replica_engine();
            e.apply_server_batch(&from_partition(first, 9, vec![put("x", "old", &[]), votes("x", 7)])).unwrap();
            e.flush_l0().unwrap();
            // A delete in the other partition is not about the row held.
            e.apply_server_batch(&from_partition(second, 1, vec![del("x")])).unwrap();
            assert!(e.get("Todo", &rid("x")).unwrap().is_some());
            e.apply_server_batch(&from_partition(first, 10, vec![del("x")])).unwrap();
            e.apply_server_batch(&from_partition(second, 2, vec![put("x", "new", &[])])).unwrap();
            assert!(e.take_id_clashes().is_empty());
            let row = reopen(e).get("Todo", &rid("x")).unwrap().unwrap();
            assert_eq!(row, row_in(second, 2, "new"));
        }
    }

    #[test]
    fn a_routed_write_goes_to_the_partition_of_the_row_shown() {
        let write = |op, partition: Option<&str>, new_row: Option<&str>| LocalWrite {
            op, partition: None, route: Some(Route { partition: partition.map(Into::into), data_partition: new_row.map(Into::into) }), scope_key: None, local_seq: None,
        };
        let routed = |op| write(op, None, None);
        let mut e = replica_engine();
        e.apply_server_batch(&from_partition("B", 900, vec![put("x", "b", &[])])).unwrap();
        assert_eq!(e.apply_local("1", routed(patch("x", "mine"))).unwrap().0.partition.as_deref(), Some("B"));
        // A's row takes the ID: the pending edit still goes to B and leaves A's row alone.
        e.apply_server_batch(&from_partition("A", 1, vec![put("x", "a", &[])])).unwrap();
        let shown = |e: &SyncbaseEngine<_, _>| e.get("Todo", &rid("x")).unwrap().unwrap();
        assert_eq!(shown(&e), row_in("A", 1, "a"));
        assert_eq!(e.pending_mutations()[0].partition.as_deref(), Some("B"));
        let (p, _) = e.apply_local("2", routed(votes("x", 5))).unwrap();
        assert_eq!(p.partition.as_deref(), Some("A"));
        assert_eq!(shown(&e).scalar_field("title"), Some(&Value::String("a".into())));
        assert_eq!(shown(&e).scalar_field("votes"), Some(&Value::I64(5)));
        // A row this client created and nobody confirmed yet.
        let new = write(put("new", "n", &[]), None, Some("C"));
        assert_eq!(e.apply_local("3", new).unwrap().0.partition.as_deref(), Some("C"));
        assert_eq!(e.apply_local("4", routed(patch("new", "n2"))).unwrap().0.partition.as_deref(), Some("C"));
        let err = |r: Result<(PendingMutation, Vec<AffectedRow>)>| r.unwrap_err().to_string();
        assert!(err(e.apply_local("5", routed(patch("gone", "?")))).contains("partition_required"));
        let copy = write(put("x", "copy", &[]), Some("B"), None);
        assert!(err(e.apply_local("6", copy)).contains(&format!("duplicate_id: Todo '{}' already exists in partition 'A'", rid("x"))));
        // Not routed: nothing is named.
        assert_eq!(e.apply_local("7", patch("x", "plain")).unwrap().0.partition, None);
        assert_eq!(e.pending_mutations().len(), 5);
    }

    #[test]
    fn partial_hydration_preserves_the_replicated_prefix_on_reopen() {
        let mut e = new_engine();
        e.hydrate_rows(&[], Some(5)).unwrap();
        let mut row = RowState::default();
        apply_primitive_op(&mut row, 7, &put("slice", "future", &[])).unwrap();
        e.hydrate_partial_rows(vec![(RowKey::new("Todo", rid("slice")), row)]).unwrap();
        let mut e = reopen(e);
        assert_eq!(e.head_seq(), 5);
        let event = CommittedEvent::new(6, None, put("other", "six", &[]));
        e.apply_server_batch(&batch_of(6, vec![event])).unwrap();
        assert!(e.get("Todo", &rid("other")).unwrap().is_some());
        assert_eq!(e.get("Todo", &rid("slice")).unwrap().unwrap().updated_seq, 7);
    }

    /// The head says that every event up to it is here, which a newer row does not.
    #[test]
    fn only_a_load_of_everything_moves_the_head_to_its_newest_row() {
        let key = RowKey::new("Todo", rid("x"));
        let next = |e: &mut MemEngine, seq| {
            assert_eq!(e.head_seq(), seq - 1);
            e.apply_server_batch(&batch_of(seq, vec![CommittedEvent::new(seq, None, put("y", "next", &[]))])).unwrap();
            let e = reopen(std::mem::replace(e, new_engine()));
            assert_eq!(e.head_seq(), seq);
            assert!(e.get("Todo", &rid("y")).unwrap().is_some());
        };
        for flushed in [false, true] {
            // A slice whose row takes the ID from another partition's.
            let mut e = replica_engine();
            e.hydrate_partial_rows(vec![(key.clone(), row_in("B", 3, "b"))]).unwrap();
            if flushed { e.flush_l0().unwrap(); }
            e.hydrate_partial_rows(vec![(key.clone(), row_in("A", 70, "a"))]).unwrap();
            assert_eq!(e.get("Todo", &rid("x")).unwrap().unwrap(), row_in("A", 70, "a"));
            next(&mut e, 1);
            // A page with an eviction and an event for a row that a slice gave.
            let mut e = replica_engine();
            let mut row = row_in("A", 70, "slice");
            row.partition = None;
            e.hydrate_partial_rows(vec![(key.clone(), row)]).unwrap();
            if flushed { e.flush_l0().unwrap(); }
            let mut page = batch_of(1, vec![CommittedEvent::new(1, None, votes("x", 1))]);
            page.evicted_keys = vec![serde_json::from_value(serde_json::json!({ "model": "Todo", "id": rid("gone"), "seq": 1 })).unwrap()];
            e.apply_server_batch(&page).unwrap();
            assert_eq!(e.get("Todo", &rid("x")).unwrap().unwrap().updated_seq, 70);
            next(&mut e, 2);
        }
        let mut e = replica_engine();
        e.hydrate_rows(&[(key.clone(), row_in("B", 3, "b"))], None).unwrap();
        e.hydrate_rows(&[(key, row_in("A", 70, "a"))], None).unwrap();
        assert_eq!(reopen(e).head_seq(), 70);
    }

    #[test]
    fn hydrate_rows_write_no_segment_and_survive_reopen() {
        let mut e = new_engine();
        let mut row = RowState::default();
        apply_primitive_op(&mut row, 7, &put("h1", "hydrated", &["team:eng"])).unwrap();
        let key = RowKey::new("Todo", rid("h1"));
        e.hydrate_rows(&[(key.clone(), row.clone()), (key.clone(), row)], Some(9))
            .unwrap();
        assert_eq!(e.head_seq(), 9);
        assert_eq!(e.manifest().flushed_seq, 0);
        assert!(e.manifest().segments.is_empty(), "hydration writes no segment");
        assert!(e.manifest().index.runs.is_empty(), "hydration writes no index file");
        let mut e = reopen(e);
        assert!(e.get("Todo", &rid("h1")).unwrap().is_some());
        assert_eq!(e.head_seq(), 9);
        // Head-only hydrate is durable.
        e.hydrate_rows(&[], Some(12)).unwrap();
        assert_eq!(e.wal().load_manifest().unwrap().head_seq, 12);

        e.commit_authoritative(None, put("t1", "a", &[])).unwrap();
        e.flush_l0().unwrap();
        assert!(e.manifest().replay.is_empty(), "the flush empties the replay log");
        e.commit_authoritative(None, put("t0", "z", &[])).unwrap();
        e.flush_l0().unwrap();
        e.compact_all(0, None).unwrap().unwrap();
        let mut e = reopen(e);
        assert_eq!(
            e.get("Todo", &rid("h1")).unwrap().unwrap().scalar_field("title"),
            Some(&Value::String("hydrated".into()))
        );
        e.commit_authoritative(None, put("t2", "b", &[])).unwrap();
        let seg = e.flush_l0().unwrap().unwrap();
        let ids: BTreeSet<String> = e.manifest().segments.iter().map(|s| s.id.clone()).collect();
        assert_eq!(ids.len(), e.manifest().segments.len());
        assert!(ids.contains(&seg.id));
        assert!(e.get("Todo", &rid("t1")).unwrap().is_some());
        assert!(e.get("Todo", &rid("h1")).unwrap().is_some());
        // Only live objects remain.
        let live: BTreeSet<String> = e
            .manifest()
            .segments
            .iter()
            .map(|s| s.id.clone())
            .chain(e.manifest().index.files().map(|f| index_object_key(&f.id)))
            .collect();
        let stored: BTreeSet<String> = e.objects().list_prefix("").unwrap().into_iter().collect();
        assert_eq!(stored, live);
    }

    #[test]
    fn a_compaction_writes_its_rows_in_segments_of_bounded_size() {
        use super::jobs::COMPACT_SEGMENT_ROWS;
        let rows = COMPACT_SEGMENT_ROWS + 100;
        let id = |i: usize| format!("t{i:06}");
        let mut e = new_engine();
        // Two flushed segments that overlap in keys, and a tombstone the watermark drops.
        for i in 0..rows {
            if i % 2 == 0 {
                e.commit_authoritative(None, put(&id(i), "even", &[])).unwrap();
            }
        }
        e.flush_l0().unwrap().unwrap();
        for i in 0..rows {
            if i % 2 == 1 {
                e.commit_authoritative(None, put(&id(i), "odd", &[])).unwrap();
            }
        }
        let del = del(&id(0));
        e.commit_authoritative(None, del).unwrap();
        e.flush_l0().unwrap().unwrap();
        let head = e.head_seq();
        e.compact_all(head, None).unwrap().unwrap();
        // Two outputs of at most `COMPACT_SEGMENT_ROWS` rows, ascending, disjoint, every row once.
        let segs = &e.manifest().segments;
        assert_eq!(segs.len(), 2, "{segs:?}");
        assert!(segs.iter().all(|s| s.level == 1 && s.row_count as usize <= COMPACT_SEGMENT_ROWS));
        assert_eq!(segs.iter().map(|s| s.row_count as usize).sum::<usize>(), rows - 1);
        for w in segs.windows(2) {
            assert!(w[0].max_key < w[1].min_key, "{:?} {:?}", w[0].max_key, w[1].min_key);
        }
        assert!(e.get("Todo", &rid(&id(0))).unwrap().is_none());
        for i in [1, COMPACT_SEGMENT_ROWS - 1, COMPACT_SEGMENT_ROWS, COMPACT_SEGMENT_ROWS + 1, rows - 1] {
            assert!(e.get("Todo", &rid(&id(i))).unwrap().is_some(), "{i}");
        }
        assert_eq!(e.view().scan_model("Todo", None).unwrap().len(), rows - 1);
    }

    #[test]
    fn whole_segment_scans_leave_the_block_cache_to_foreground_reads() {
        use crate::block_cache::CacheRole;

        const SEGMENTS: usize = 4;
        const ROWS: usize = 160;
        let id = |seg: usize, row: usize| format!("t{seg}-{row:04}");
        let mut e = new_engine();
        for seg in 0..SEGMENTS {
            for row in 0..ROWS {
                // About 1 KB a row: a 16 KiB data block holds some 15 of them.
                let title = format!("{seg}-{row}-{}", "x".repeat(1000));
                e.commit_authoritative(None, put(&id(seg, row), &title, &[])).unwrap();
            }
            e.flush_l0().unwrap().unwrap();
        }
        // Room for a few decoded blocks out of about 40.
        e.set_block_cache_bytes(4 * DEFAULT_BLOCK_SIZE);
        let hot = [id(0, 0), id(2, ROWS - 1)];
        let read_hot = |e: &MemEngine| {
            for id in &hot {
                assert!(e.get("Todo", &rid(id)).unwrap().is_some());
            }
        };
        read_hot(&e);
        let warm = e.block_cache_stats();
        let cached_bytes = e.block_cache.bytes();
        assert_eq!(warm.role(CacheRole::Main).inserts, 2);
        assert_eq!(warm.evictions, 0);

        // A scan of every segment: served the hot blocks, caches nothing.
        assert_eq!(e.export_confirmed_rows(false).unwrap().len(), SEGMENTS * ROWS);
        let scanned = e.block_cache_stats();
        let scan = scanned.role(CacheRole::Compactor);
        assert_eq!(scan.hits, 2);
        assert!(scan.misses > 30, "{scan:?}");
        assert_eq!(scan.inserts, 0);
        assert_eq!(scanned.evictions, 0);
        assert_eq!(scanned.role(CacheRole::Main), warm.role(CacheRole::Main));
        assert_eq!(e.block_cache.bytes(), cached_bytes);

        // A compaction of every segment, stopped halfway: the same.
        assert!(e.start_job(JobRequest::Compact { tombstone_watermark: 0 }).unwrap());
        let step = e.step_job(&mut StepBudget::units((SEGMENTS * ROWS / 2) as u64)).unwrap();
        assert!(matches!(step, JobStep::Running(JobKind::Compact)));
        let compacting = e.block_cache_stats();
        let compaction = compacting.role(CacheRole::Compactor);
        assert_eq!(compaction.hits, scan.hits + 1, "the first block of segment 0");
        assert!(compaction.misses > scan.misses + 15, "{compaction:?}");
        assert_eq!(compaction.inserts, 0);
        assert_eq!(compacting.evictions, 0);
        assert_eq!(e.block_cache.bytes(), cached_bytes);
        // The hot rows are still read from the cache.
        read_hot(&e);
        let main = e.block_cache_stats().role(CacheRole::Main);
        assert_eq!((main.hits, main.misses), (2, warm.role(CacheRole::Main).misses));

        e.finish_jobs().unwrap();
        assert_eq!(e.manifest().segments.len(), 1);
        let done = e.block_cache_stats();
        assert_eq!((done.role(CacheRole::Compactor).inserts, done.evictions), (0, 0));
        read_hot(&e);
    }

    #[test]
    fn evicting_memtable_rows_is_a_removal_that_survives_replay() {
        let mut e = new_engine();
        let mut row = RowState::default();
        apply_primitive_op(&mut row, 1, &put("h1", "hydrated", &[])).unwrap();
        e.hydrate_rows(&[(RowKey::new("Todo", rid("h1")), row)], Some(1)).unwrap();
        e.commit_authoritative(None, put("w1", "wal", &[])).unwrap();
        e.commit_authoritative(None, put("w2", "wal", &[])).unwrap();
        e.evict_rows(&[RowKey::new("Todo", rid("h1")), RowKey::new("Todo", rid("w1"))]).unwrap();
        assert!(e.manifest().segments.is_empty(), "eviction wrote no segment");
        let kinds: Vec<ReplayKind> = e.manifest().replay.iter().map(|r| r.kind).collect();
        assert_eq!(kinds, vec![ReplayKind::Rows, ReplayKind::Evict]);
        // A write after the eviction brings the row back, also on replay.
        e.commit_authoritative(None, patch("w1", "again")).unwrap();
        let mut e = reopen(e);
        assert!(e.get("Todo", &rid("h1")).unwrap().is_none());
        assert!(e.get("Todo", &rid("w2")).unwrap().is_some());
        let w1 = e.get("Todo", &rid("w1")).unwrap().unwrap();
        assert_eq!(w1.scalar_field("title"), Some(&Value::String("again".into())));
        assert_eq!(w1.recreated_seq, 0, "the evicted put is not replayed");
        e.flush_l0().unwrap();
        assert!(e.manifest().replay.is_empty());
    }

    #[test]
    fn a_replicas_patch_of_an_evicted_row_is_hidden_until_a_put() {
        // RFC 0004 10.9: what a replica has left of a row it evicted is not the server's row.
        let mut e = replica_engine();
        e.commit_authoritative(None, put("w1", "wal", &[])).unwrap();
        e.commit_authoritative(None, put("w2", "wal", &[])).unwrap();
        e.evict_rows(&[RowKey::new("Todo", rid("w1"))]).unwrap();
        e.commit_authoritative(None, patch("w1", "again")).unwrap();
        let mut e = reopen(e);
        assert!(e.get("Todo", &rid("w1")).unwrap().is_none(), "a patch of an evicted row is hidden");
        let w1 = e.get_raw_confirmed("Todo", &rid("w1")).unwrap().unwrap();
        assert!(w1.incomplete);
        assert_eq!(w1.scalar_field("title"), Some(&Value::String("again".into())));
        assert_eq!(e.scan_model("Todo", None).unwrap().len(), 1, "only w2 is visible");
        e.commit_authoritative(None, put("w1", "back", &[])).unwrap();
        let w1 = e.get("Todo", &rid("w1")).unwrap().unwrap();
        assert!(!w1.incomplete);
        assert_eq!(w1.scalar_field("title"), Some(&Value::String("back".into())));
    }

    #[test]
    fn an_incomplete_row_stays_hidden_through_a_flush_until_a_hydration_completes_it() {
        let mut e = replica_engine();
        // A server patch of a row this engine never held (its slice is not in).
        e.commit_authoritative(None, patch("p1", "live")).unwrap();
        assert!(e.get("Todo", &rid("p1")).unwrap().is_none());
        assert!(e.scan_model("Todo", None).unwrap().is_empty());
        assert!(e.export_confirmed_rows(false).unwrap().is_empty());
        e.flush_l0().unwrap();
        let mut e = reopen(e);
        assert!(e.get("Todo", &rid("p1")).unwrap().is_none(), "hidden after a flush and a reopen");
        assert!(e.get_raw_confirmed("Todo", &rid("p1")).unwrap().unwrap().incomplete);
        // The slice's (older) row hydrates into it: complete, the newer patch kept.
        let mut row = RowState::default();
        apply_primitive_op(&mut row, 0, &put("p1", "snapshot", &[])).unwrap();
        row.fields.insert(
            "done".into(),
            FieldEntry { seq: 0, value: FieldValue::Scalar(Value::Bool(false)) },
        );
        e.hydrate_rows(&[(RowKey::new("Todo", rid("p1")), row)], Some(1)).unwrap();
        let p1 = e.get("Todo", &rid("p1")).unwrap().unwrap();
        assert!(!p1.incomplete);
        assert_eq!(p1.scalar_field("title"), Some(&Value::String("live".into())));
        assert_eq!(p1.scalar_field("done"), Some(&Value::Bool(false)));
        // An incomplete hydrated row (the server's own patch-only row) stays hidden.
        let mut partial = RowState::absent();
        apply_primitive_op(&mut partial, 1, &patch("p2", "x")).unwrap();
        e.hydrate_rows(&[(RowKey::new("Todo", rid("p2")), partial)], Some(1)).unwrap();
        assert!(e.get("Todo", &rid("p2")).unwrap().is_none());
    }

    #[test]
    fn a_long_replay_log_becomes_one_checkpoint() {
        let mut e = new_engine();
        let rows = |from: usize, n: usize| -> Vec<(RowKey, RowState)> {
            (from..from + n)
                .map(|i| {
                    let mut row = RowState::default();
                    let id = format!("h{i:05}");
                    apply_primitive_op(&mut row, 1, &put(&id, "x", &[])).unwrap();
                    (RowKey::new("Todo", rid(&id)), row)
                })
                .collect()
        };
        // Load 100 rows at a time and keep at most 300, like the server's
        // hot engine: the replay log must not grow with every row loaded.
        for b in 0..40 {
            e.hydrate_rows(&rows(b * 100, 100), Some(1)).unwrap();
            e.commit_authoritative(None, patch(&format!("h{:05}", b * 100), "w")).unwrap();
            if b >= 3 {
                let old: Vec<RowKey> = rows((b - 3) * 100, 100).into_iter().map(|(k, _)| k).collect();
                e.evict_rows(&old).unwrap();
            }
            let logged: u64 = e.manifest().replay.iter().map(|r| r.count).sum();
            assert!(logged as usize <= 2 * 400 + CHECKPOINT_SLACK + 200, "{logged}");
        }
        assert!(e.manifest().segments.is_empty());
        assert_eq!(e.manifest().replay[0].kind, ReplayKind::Checkpoint, "{:?}", e.manifest().replay);
        assert!(e.wal().read_from(0).unwrap().len() < 40);
        let before: Vec<RowKey> = e.scan_model("Todo", None).unwrap().into_iter().map(|(k, _)| k).collect();
        assert_eq!(before.len(), 300);
        let e = reopen(e);
        let after: Vec<RowKey> = e.scan_model("Todo", None).unwrap().into_iter().map(|(k, _)| k).collect();
        assert_eq!(after, before);
        assert_eq!(
            e.get("Todo", &rid("h03900")).unwrap().unwrap().scalar_field("title"),
            Some(&Value::String("w".into()))
        );
    }

    #[test]
    fn raw_confirmed_export_evict_purge_and_reset_are_durable() {
        let mut e = new_engine();
        e.commit_authoritative(None, put("t1", "a", &["team:eng"])).unwrap();
        e.commit_authoritative(None, put("t2", "b", &["team:design"])).unwrap();
        e.commit_authoritative(None, put("t3", "c", &[])).unwrap();
        e.flush_l0().unwrap();
        e.commit_authoritative(None, del("t3")).unwrap();
        e.commit_authoritative(None, put("t4", "d", &["team:design"])).unwrap();

        let raw = e.get_raw_confirmed("Todo", &rid("t3")).unwrap().unwrap();
        assert!(raw.is_deleted());
        assert!(e.get("Todo", &rid("t3")).unwrap().is_none());
        assert_eq!(e.export_confirmed_rows(false).unwrap().len(), 3);
        assert_eq!(e.export_confirmed_rows(true).unwrap().len(), 4);

        let allowed: BTreeSet<String> = ["team:eng".to_string()].into();
        let affected = e.purge_unauthorized_rows(&allowed).unwrap();
        let ids: Vec<String> = affected.iter().map(|a| name_of(&a.key.id)).collect();
        assert_eq!(ids, vec!["t2", "t4"]);
        assert!(affected.iter().all(|a| a.deleted));
        let mut e = reopen(e);
        assert!(e.get_raw_confirmed("Todo", &rid("t2")).unwrap().is_none());
        assert!(e.get_raw_confirmed("Todo", &rid("t4")).unwrap().is_none());
        assert!(e.get("Todo", &rid("t1")).unwrap().is_some());

        e.evict_rows(&[RowKey::new("Todo", rid("t1"))]).unwrap();
        let mut e = reopen(e);
        assert!(e.get_raw_confirmed("Todo", &rid("t1")).unwrap().is_none());
        assert!(e.get_raw_confirmed("Todo", &rid("t3")).unwrap().is_some());

        e.apply_local("p", patch("t9", "pending")).unwrap();
        e.reset_confirmed_state().unwrap();
        assert_eq!(e.head_seq(), 0);
        assert!(e.export_confirmed_rows(true).unwrap().is_empty());
        assert!(e.get("Todo", &rid("t9")).unwrap().is_some());
        let e = reopen(e);
        assert_eq!(e.head_seq(), 0);
        assert!(e.manifest().segments.is_empty());
        assert!(e.export_confirmed_rows(true).unwrap().is_empty());
    }

    #[test]
    fn older_crdt_checkpoint_never_overwrites_newer() {
        let mut e = new_engine();
        let cp = |bytes: &[u8], covered: u64| MutationOp::CrdtCheckpoint {
            model: "Todo".into(),
            id: rid("t1"),
            field: "body".into(),
            checkpoint: bytes.to_vec(),
            covered_seq: covered,
            sync_groups: None,
        };
        e.commit_authoritative(None, cp(b"new", 10)).unwrap();
        e.commit_authoritative(None, cp(b"old", 5)).unwrap();
        let upd = MutationOp::CrdtUpdate {
            model: "Todo".into(),
            id: rid("t1"),
            field: "body".into(),
            update: b"u".to_vec(),
            sync_groups: None,
        };
        e.commit_authoritative(None, upd).unwrap();
        let row = e.get_raw_confirmed("Todo", &rid("t1")).unwrap().unwrap();
        match &row.fields["body"].value {
            FieldValue::Crdt(c) => {
                assert_eq!(c.checkpoint, b"new");
                assert_eq!(c.checkpoint_covered_seq, 10);
                // seq 3 <= covered 10: already folded into the checkpoint.
                assert!(c.updates.is_empty());
            }
            other => panic!("expected crdt, got {other:?}"),
        }
    }

    #[test]
    fn evict_and_purge_drop_pending_mutations_for_removed_rows() {
        let mut e = new_engine();
        e.commit_authoritative(None, put("t1", "a", &["team:eng"])).unwrap();
        e.commit_authoritative(None, put("t2", "b", &["team:eng"])).unwrap();
        e.apply_local("p1", patch("t1", "local")).unwrap();
        e.apply_local(
            "p2",
            MutationOp::Batch {
                model: "Todo".into(),
                id: rid("t2"),
                ops: vec![patch("t2", "x"), patch("t1", "y")],
                sync_groups: None,
            },
        )
        .unwrap();
        e.apply_local("p3", patch("t2", "keep")).unwrap();
        e.create_overlay("draft", true).unwrap();

        let affected = e.evict_rows(&[RowKey::new("Todo", rid("t1"))]).unwrap();
        assert!(affected.iter().any(|a| a.key.id == rid("t1") && a.deleted));
        let ids: Vec<&str> = e.pending_mutations().iter().map(|p| p.client_event_id.as_str()).collect();
        assert_eq!(ids, vec!["p3"]);
        let dropped = |e: &mut SyncbaseEngine<_, _>| e.take_dropped_writes().into_iter().map(|p| p.write.client_event_id).collect::<Vec<_>>();
        assert_eq!(dropped(&mut e), ["p1", "p2"]);
        assert_eq!(e.overlay_pending_mutations("draft").unwrap().len(), 1);
        assert!(e.get("Todo", &rid("t1")).unwrap().is_none());
        assert!(e.overlay_view("draft").unwrap().get("Todo", &rid("t1")).unwrap().is_none());
        assert_eq!(
            e.get("Todo", &rid("t2")).unwrap().unwrap().scalar_field("title"),
            Some(&Value::String("keep".into()))
        );

        // A purely optimistic row in an unauthorized group goes. A pending op that moves an
        // authorized row into an unauthorized group is dropped; the row and its other edit stay.
        e.apply_local("p4", put("t9", "secret", &["team:hr"])).unwrap();
        e.apply_local(
            "p5",
            MutationOp::Patch {
                model: "Todo".into(),
                id: rid("t2"),
                fields: BTreeMap::new(),
                sync_groups: Some(vec!["team:hr".into()]),
            },
        )
        .unwrap();
        let allowed: BTreeSet<String> = ["team:eng".to_string()].into();
        let affected = e.purge_unauthorized_rows(&allowed).unwrap();
        assert!(affected.iter().any(|a| a.key.id == rid("t9") && a.deleted));
        let ids: Vec<&str> = e.pending_mutations().iter().map(|p| p.client_event_id.as_str()).collect();
        assert_eq!(ids, ["p3"]);
        assert_eq!(dropped(&mut e), ["p4", "p5"]);
        assert!(e.get("Todo", &rid("t9")).unwrap().is_none());
        let t2 = e.get("Todo", &rid("t2")).unwrap().unwrap();
        assert_eq!(t2.scalar_field("title"), Some(&Value::String("keep".into())));
        assert_eq!(t2.sync_groups, ["team:eng".to_string()].into());
        assert!(affected.iter().any(|a| a.key.id == rid("t2") && !a.deleted));
    }

    #[test]
    fn a_row_the_server_takes_away_keeps_its_pending_writes() {
        let mut e = replica_engine();
        e.apply_server_batch(&batch_of(1, vec![CommittedEvent::new(1, None, put("t1", "a", &["team:eng"]))])).unwrap();
        e.apply_local("p1", patch("t1", "local")).unwrap();
        let mut page = batch_of(2, vec![]);
        page.evicted_keys = vec![crate::Eviction { key: RowKey::new("Todo", rid("t1")), partition_id: None, seq: 2 }];
        e.apply_server_batch(&page).unwrap();
        assert!(e.get("Todo", &rid("t1")).unwrap().is_none());
        assert_eq!(e.pending_mutations().len(), 1);
        assert!(e.take_dropped_writes().is_empty());
    }
}
