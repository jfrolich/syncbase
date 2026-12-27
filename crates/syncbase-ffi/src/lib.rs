//! Native Swift / Kotlin bindings (UniFFI, proc-macro mode) for the Syncbase
//! storage + sync engine (including the declarative query engine), the
//! built-in CRDT codecs, the `SBW1` wire codec, and a `yrs` rich-text document.
//!
//! Regenerate bindings after building the library:
//!
//! ```sh
//! cargo build -p syncbase-ffi
//! cargo run -p syncbase-ffi --bin uniffi-bindgen -- generate \
//!   --library target/debug/libsyncbase_ffi.so --language swift \
//!   --out-dir packages/swift/Sources/SyncbaseFFI
//! cargo run -p syncbase-ffi --bin uniffi-bindgen -- generate \
//!   --library target/debug/libsyncbase_ffi.so --language kotlin \
//!   --out-dir packages/kotlin/src/main/kotlin
//! ```

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};

use syncbase_core::{
    schema::LoadStrategy, CommandOpIR, LocalWrite, MemoryObjectStore, MemoryWalStore,
    MutationOp, ObjectStore, QuerySpec, ReadView, RowKey, RowState,
    SchemaDescriptor, ServerBatch, SyncFilter, SyncbaseEngine, WalStore,
};

mod client_json;
mod commands;
mod wire_json;
mod yrs_doc;

pub use client_json::{
    client_mutations_from_engine, client_query_result_from_engine, client_rows_from_engine,
    engine_batch_from_server, engine_op_from_client, engine_query_spec_from_client,
    engine_rows_from_server, schema_json_from_lockfile,
};
pub use commands::NativeCommandHandler;
pub use yrs_doc::YrsDocument;

uniffi::setup_scaffolding!();

/// Error surfaced to Swift (`throws`) and Kotlin (exceptions).
#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum FfiError {
    /// Engine, storage, codec, or validation failure.
    #[error("engine error: {msg}")]
    Engine { msg: String },
    /// Malformed JSON argument.
    #[error("invalid JSON: {msg}")]
    InvalidJson { msg: String },
    /// Malformed or unmergeable `yrs` update / state vector.
    #[error("yrs error: {msg}")]
    Yrs { msg: String },
    /// Rows left the replica while these were fetched: fetch them again.
    #[error("the saved data changed while the rows were fetched")]
    Stale,
    /// A previous call panicked while holding the engine lock.
    #[error("engine lock poisoned")]
    Poisoned,
}

impl From<syncbase_core::Error> for FfiError {
    fn from(e: syncbase_core::Error) -> Self {
        match e {
            syncbase_core::Error::Stale => FfiError::Stale,
            syncbase_core::Error::Yjs(e) => FfiError::Yrs { msg: e.to_string() },
            e => FfiError::Engine { msg: e.to_string() },
        }
    }
}

impl From<serde_json::Error> for FfiError {
    fn from(e: serde_json::Error) -> Self {
        FfiError::InvalidJson { msg: e.to_string() }
    }
}

type FfiResult<T> = Result<T, FfiError>;

fn to_json<T: serde::Serialize + ?Sized>(value: &T) -> FfiResult<String> {
    Ok(serde_json::to_string(value)?)
}

// ---------------------------------------------------------------------------
// Declarative queries (same JSON shapes and semantics as `WasmEngine`)
// ---------------------------------------------------------------------------

/// Optional `SyncFilter` JSON; `None` or `""` means trusted (no filter).
fn parse_filter(filter_json: Option<String>) -> FfiResult<Option<SyncFilter>> {
    match filter_json {
        Some(ref s) if !s.is_empty() => Ok(Some(serde_json::from_str(s)?)),
        _ => Ok(None),
    }
}

/// Declarative query over `view`: JSON `QueryResult`.
fn query_view<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec_json: &str,
    filter_json: Option<String>,
) -> FfiResult<String> {
    let spec: QuerySpec = serde_json::from_str(spec_json)?;
    let filter = parse_filter(filter_json)?;
    to_json(&view.query(&spec, filter.as_ref())?)
}

/// Count of rows matching `spec.filter` over `view`.
fn count_view<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec_json: &str,
    filter_json: Option<String>,
) -> FfiResult<u64> {
    let spec: QuerySpec = serde_json::from_str(spec_json)?;
    let filter = parse_filter(filter_json)?;
    Ok(view.count_query(&spec, filter.as_ref())? as u64)
}

/// Grouped aggregate over `view`: JSON `AggregateResult`.
fn aggregate_view<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec_json: &str,
    filter_json: Option<String>,
) -> FfiResult<String> {
    let spec: QuerySpec = serde_json::from_str(spec_json)?;
    let filter = parse_filter(filter_json)?;
    to_json(&view.aggregate(&spec, filter.as_ref())?)
}

/// Dry (or analyzed) plan over `view`: JSON `IndexExplain` plus its
/// rendered `text`.
fn explain_view<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec_json: &str,
    filter_json: Option<String>,
    analyze: bool,
) -> FfiResult<String> {
    let spec: QuerySpec = serde_json::from_str(spec_json)?;
    let filter = parse_filter(filter_json)?;
    let report = view.explain(&spec, filter.as_ref(), analyze)?;
    let mut json = serde_json::to_value(&report)?;
    json["text"] = serde_json::Value::String(report.format_text());
    to_json(&json)
}

// ---------------------------------------------------------------------------
// Storage backends
// ---------------------------------------------------------------------------

/// The stores are chosen at `open` time: durable files or in memory.
type Engine = SyncbaseEngine<Arc<dyn ObjectStore>, Box<dyn WalStore>>;

// ---------------------------------------------------------------------------
// SyncbaseNativeEngine
// ---------------------------------------------------------------------------

/// Thread-safe native Syncbase engine. With a `storage_dir`, segments live
/// under `<dir>/objects/` and the hot WAL + manifest under `<dir>/wal/`, so
/// state survives process restarts; without one, everything is in memory.
///
/// All row/batch arguments and results use the same JSON shapes as the WASM
/// `WasmEngine` (`[RowKey, RowState]` pairs, `MutationOp`, `ServerBatch`, ...).
#[derive(uniffi::Object)]
pub struct SyncbaseNativeEngine {
    inner: Mutex<Engine>,
}

/// One list of a partial model: its rows whose index `index` is `key`. Index `id` names one row.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct ReplicaSlice {
    pub model: String,
    pub index: String,
    pub key: String,
}

impl ReplicaSlice {
    fn key(self) -> (String, String, String) {
        (self.model, self.index, self.key)
    }
}

/// Lists, and rows in none of them, that stay in the replica when the app starts
/// (`LISTS_KEPT` and `ROWS_KEPT` of the browser host).
const LISTS_KEPT: usize = 200;
const ROWS_KEPT: usize = 1_000;
/// Rows of one step of `load_snapshot`.
const LOAD_ROWS: usize = 500;

/// A server refuses the writes of a message after this many.
const MAX_MESSAGE_WRITES: usize = 500;

/// The rows `op` names.
fn follow_rows(op: &MutationOp, out: &mut BTreeSet<RowKey>) {
    match op {
        MutationOp::Batch { ops, .. } => ops.iter().for_each(|op| follow_rows(op, out)),
        _ => {
            out.insert(op.row_key());
        }
    }
}

impl SyncbaseNativeEngine {
    fn lock(&self) -> FfiResult<MutexGuard<'_, Engine>> {
        // A command handler runs while the engine is locked: calling back in would wait forever.
        if commands::in_handler() {
            return Err(FfiError::Engine {
                msg: "a command handler called the engine; handlers must only read their arguments".into(),
            });
        }
        self.inner.lock().map_err(|_| FfiError::Poisoned)
    }
}

#[uniffi::export]
impl SyncbaseNativeEngine {
    /// Open (or create) an engine for `schema_json` (`SchemaDescriptor` JSON).
    #[uniffi::constructor]
    pub fn open(schema_json: String, storage_dir: Option<String>) -> FfiResult<Arc<Self>> {
        Self::open_with_commands(schema_json, storage_dir, None, Vec::new(), None)
    }

    /// [`Self::open`] with the app's commands registered before it returns:
    /// `handler` runs the `handled` names; the lockfile's other commands
    /// (`commands_json`, its `ir.commands`) run their declarative op, and a
    /// `serverOnly` one is queued with no local effect for the server to apply.
    #[uniffi::constructor]
    pub fn open_with_commands(
        schema_json: String,
        storage_dir: Option<String>,
        commands_json: Option<String>,
        handled: Vec<String>,
        handler: Option<Arc<dyn NativeCommandHandler>>,
    ) -> FfiResult<Arc<Self>> {
        let commands = commands::app_commands(commands_json.as_deref(), &handled, handler)?;
        let schema: SchemaDescriptor = serde_json::from_str(&schema_json)?;
        let (objects, wal): (Arc<dyn ObjectStore>, Box<dyn WalStore>) = match storage_dir {
            Some(dir) => {
                let root = std::path::PathBuf::from(dir);
                (
                    Arc::new(syncbase_core::FsObjectStore::open(root.join("objects"))?),
                    Box::new(syncbase_core::FsWalStore::open(root.join("wal"))?),
                )
            }
            None => (
                Arc::new(MemoryObjectStore::new()),
                Box::new(MemoryWalStore::new()),
            ),
        };
        let mut engine = SyncbaseEngine::open(schema, objects, wal)?;
        // A log can hold commands: its replay ends before anything looks at the rows.
        for (name, command) in commands {
            engine.register_command(name, command);
        }
        engine.finish_replay()?;
        // The clients hold part of the server's rows.
        engine.set_replica(true)?;
        engine.trim_replica(LISTS_KEPT, ROWS_KEPT)?;
        Ok(Arc::new(Self {
            inner: Mutex::new(engine),
        }))
    }

    /// Highest confirmed server sequence.
    pub fn head_seq(&self) -> u64 {
        self.lock().map(|e| e.head_seq()).unwrap_or(0)
    }

    pub fn schema_version(&self) -> u32 {
        self.lock().map(|e| e.schema_version()).unwrap_or(1)
    }

    /// Save the app's schema version. A new one asks for a bootstrap, and drops the pending writes
    /// of the old one (`take_dropped_writes`).
    pub fn set_schema_version(&self, version: u32) -> FfiResult<()> {
        Ok(self.lock()?.set_schema_version(version)?)
    }

    /// Apply an optimistic local `MutationOp`. Returns `{"pending", "affected"}`.
    pub fn apply_local(&self, client_event_id: String, op_json: String) -> FfiResult<String> {
        let write = LocalWrite::from_json(&op_json)?;
        let (pending, affected) = self.lock()?.apply_local(client_event_id, write)?;
        to_json(&serde_json::json!({ "pending": pending, "affected": affected }))
    }

    /// Create a named fork/draft overlay: empty, or a copy of the default
    /// optimistic overlay when `from_optimistic`. Fails on an empty or taken
    /// name.
    pub fn create_overlay(&self, name: String, from_optimistic: bool) -> FfiResult<()> {
        Ok(self.lock()?.create_overlay(name, from_optimistic)?)
    }

    /// Names of the named overlays, sorted.
    pub fn list_overlays(&self) -> FfiResult<Vec<String>> {
        Ok(self.lock()?.list_overlays())
    }

    /// Apply a local `MutationOp` to the named overlay only (confirmed state,
    /// the default optimistic overlay and other overlays are untouched).
    /// Returns `{"pending", "affected"}` like `apply_local`.
    pub fn apply_local_to_overlay(
        &self,
        name: String,
        client_event_id: String,
        op_json: String,
    ) -> FfiResult<String> {
        let write = LocalWrite::from_json(&op_json)?;
        let (pending, affected) = self.lock()?.apply_local_to_overlay(&name, client_event_id, write)?;
        to_json(&serde_json::json!({ "pending": pending, "affected": affected }))
    }

    /// Move the named overlay's pending mutations into the default
    /// optimistic overlay and remove it. Returns `{"pending", "affected"}`
    /// with the newly enqueued `PendingMutation[]`.
    pub fn promote_overlay(&self, name: String) -> FfiResult<String> {
        let (pending, affected) = self.lock()?.promote_overlay(&name)?;
        to_json(&serde_json::json!({ "pending": pending, "affected": affected }))
    }

    /// Drop the named overlay. Returns whether it existed.
    pub fn discard_overlay(&self, name: String) -> FfiResult<bool> {
        Ok(self.lock()?.discard_overlay(&name))
    }

    /// Apply an authoritative `ServerBatch`. Returns `AffectedRow[]`.
    pub fn apply_server_batch(&self, batch_json: String) -> FfiResult<String> {
        let batch: ServerBatch = serde_json::from_str(&batch_json)?;
        to_json(&self.lock()?.apply_server_batch(&batch)?)
    }

    /// Rows of two partitions with one ID met since the last call, as `IdClash[]`.
    pub fn take_id_clashes(&self) -> FfiResult<String> {
        to_json(&self.lock()?.take_id_clashes())
    }

    /// Forget everything saved: the rows, what they cover, the drafts and the pending writes, which
    /// `take_dropped_writes` reports. A load that runs ends as `Stale`.
    pub fn clear(&self) -> FfiResult<()> {
        self.lock()?.clear()?;
        Ok(())
    }

    /// Unconfirmed writes dropped since the last call (with a row the user lost, by a clear, or by a
    /// new schema version): `PendingMutation[]`, each with the reason in `error`.
    pub fn take_dropped_writes(&self) -> FfiResult<String> {
        to_json(&self.lock()?.take_dropped_writes())
    }

    pub fn partition_seqs(&self) -> FfiResult<String> {
        to_json(&self.lock()?.manifest().partition_seqs)
    }

    /// Start a load: an empty engine beside this one's rows, to fill with [`Self::load_snapshot`],
    /// `hydrate_slice` and `apply_server_batch` while this one goes on, and then to show with
    /// [`Self::finish_load`]. Begin it before fetching.
    pub fn begin_load(&self) -> FfiResult<Arc<Self>> {
        let copy = self.lock()?.begin_load(Box::new(MemoryWalStore::new()));
        Ok(Arc::new(Self { inner: Mutex::new(copy) }))
    }

    /// Put a bootstrap in a load's engine. `groups` are the sync groups it covers.
    pub fn load_snapshot(
        &self,
        rows_json: String,
        head_seq: u64,
        partitions_json: String,
        groups: Vec<String>,
    ) -> FfiResult<()> {
        let rows: Vec<_> = serde_json::from_str(&rows_json)?;
        let partitions = serde_json::from_str(&partitions_json)?;
        let mut load = self.lock()?;
        // First, so that the segments written on the way are as of `head_seq`. Nobody reads a load.
        load.complete(groups.into_iter().collect(), head_seq, partitions)?;
        let mut rows = rows.into_iter();
        loop {
            let step: Vec<(RowKey, RowState)> = rows.by_ref().take(LOAD_ROWS).collect();
            if step.is_empty() {
                return Ok(());
            }
            load.hydrate_partial_rows(step)?;
        }
    }

    /// Show and save the rows of `load` instead of this engine's, in one step; pending writes stay.
    /// `Stale` when what it fetched may not go in any more (as for `hydrate_slice`): load again.
    pub fn finish_load(&self, load: Arc<Self>) -> FfiResult<()> {
        let copy = {
            let mut load = load.lock()?;
            // The slow part, while this engine still answers.
            load.flush_l0()?;
            let empty = load.begin_load(Box::new(MemoryWalStore::new()));
            std::mem::replace(&mut *load, empty)
        };
        self.lock()?.finish_load(copy)?;
        Ok(())
    }

    /// Whether the replica is a whole bootstrap with every instant model of this schema. Until then
    /// the client fetches one, whatever `head_seq` says.
    pub fn is_complete(&self) -> FfiResult<bool> {
        Ok(self.lock()?.is_complete())
    }

    /// What the client saved beside the rows, empty at first. A load that has its own takes its place.
    pub fn note(&self) -> FfiResult<String> {
        Ok(self.lock()?.manifest().coverage.note.clone())
    }

    pub fn set_note(&self, note: String) -> FfiResult<()> {
        self.lock()?.set_note(note)?;
        Ok(())
    }

    /// The models a bootstrap brings whole.
    pub fn instant_models(&self) -> FfiResult<Vec<String>> {
        Ok(self.lock()?.instant_models().cloned().collect())
    }

    /// Whether an answer of the server for the sync groups `given` covers every group the replica
    /// holds. One that covers fewer must not go in: connect again, and the hello tells whether the
    /// user lost a group.
    pub fn covers_groups(&self, given: Vec<String>) -> FfiResult<bool> {
        Ok(self.lock()?.covers_groups(&given.into_iter().collect()))
    }

    /// Take before fetching rows, and give back with them.
    pub fn read_token(&self) -> FfiResult<u64> {
        Ok(self.lock()?.read_token())
    }

    /// The lists the replica holds whole and, by `id`, its other rows of partial models: what the
    /// server must be asked to follow.
    pub fn held_slices(&self) -> FfiResult<Vec<ReplicaSlice>> {
        Ok(self.lock()?.held_slices()?.into_iter().map(|(model, index, key)| ReplicaSlice { model, index, key }).collect())
    }

    /// Merge the rows of `slice`, which the replica holds whole from here on, or those of a query
    /// (`None`), without those the server took away meanwhile. `Stale` when they were fetched before
    /// a clear, a purge, an eviction by the app or a load: fetch again. Returns `AffectedRow[]`.
    pub fn hydrate_slice(&self, slice: Option<ReplicaSlice>, rows_json: String, token: u64) -> FfiResult<String> {
        let rows = serde_json::from_str(&rows_json)?;
        let mut engine = self.lock()?;
        engine.check_read(token)?;
        let affected = engine.hydrate_partial_rows(rows)?;
        // `id` names a row, no list.
        if let Some(slice) = slice.filter(|s| s.index != "id") {
            engine.cover_slice(slice.key())?;
        }
        to_json(&affected)
    }

    /// The server said which of the sync groups asked for the user has (`given`): the rows of the others
    /// go. Returns `{affected, lacks}`; with `lacks` the client must bootstrap, because the replica
    /// is not complete or has no rows of one of them yet.
    pub fn confirm_groups(&self, given: Vec<String>) -> FfiResult<String> {
        let (affected, lacks) = self.lock()?.confirm_groups(&given.into_iter().collect())?;
        to_json(&serde_json::json!({ "affected": affected, "lacks": lacks }))
    }

    /// Merge bootstrap / partial-load `[RowKey, RowState][]` rows durably.
    /// Returns `AffectedRow[]`.
    pub fn hydrate_rows(&self, rows_json: String, head_seq: Option<u64>) -> FfiResult<String> {
        let rows: Vec<(RowKey, RowState)> = serde_json::from_str(&rows_json)?;
        let mut engine = self.lock()?;
        to_json(&match head_seq {
            Some(_) => engine.hydrate_rows(&rows, head_seq)?,
            None => engine.hydrate_partial_rows(rows)?,
        })
    }

    /// Live `RowState` JSON, or `None` if absent or deleted.
    pub fn get(&self, model: String, id: String) -> FfiResult<Option<String>> {
        match self.lock()?.get(&model, &id)? {
            Some(row) => Ok(Some(to_json(&row)?)),
            None => Ok(None),
        }
    }

    /// All live rows of `model` as `[RowKey, RowState][]`.
    pub fn scan_model(&self, model: String) -> FfiResult<String> {
        to_json(&self.lock()?.scan_model(&model, None)?)
    }

    /// Equality index lookup as `[RowKey, RowState][]`.
    pub fn scan_index(
        &self,
        model: String,
        index_name: String,
        key_value: String,
    ) -> FfiResult<String> {
        to_json(
            &self
                .lock()?
                .scan_index(&model, &index_name, &key_value, None)?,
        )
    }

    /// Ordered range scan over a single-field or composite (`\u{1f}`-joined)
    /// index as `[RowKey, RowState][]`.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_index_range(
        &self,
        model: String,
        index_name: String,
        min_key: Option<String>,
        max_key: Option<String>,
        inclusive_min: bool,
        inclusive_max: bool,
        limit: Option<u32>,
        descending: bool,
    ) -> FfiResult<String> {
        to_json(&self.lock()?.scan_index_range(
            &model,
            &index_name,
            min_key.as_deref(),
            max_key.as_deref(),
            inclusive_min,
            inclusive_max,
            limit.map(|n| n as usize),
            descending,
            None,
        )?)
    }

    /// AND full-text search over a `fullText` field as `[RowKey, RowState][]`.
    pub fn search_full_text(
        &self,
        model: String,
        field_name: String,
        query: String,
        limit: Option<u32>,
    ) -> FfiResult<String> {
        // A `text` query in id order (the index executor serves it).
        let mut spec = QuerySpec::new(model)
            .with_filter(syncbase_core::FilterExpr::text(Some(field_name), query));
        spec.limit = limit.map(|n| n as usize);
        let res = self.lock()?.view().query(&spec, None)?;
        let rows: Vec<(RowKey, RowState)> = res
            .hits
            .into_iter()
            .filter_map(|h| Some((RowKey::new(spec.model.as_str(), h.id), h.row?)))
            .collect();
        to_json(&rows)
    }

    /// Declarative query (`QuerySpec` JSON) over the optimistic view: JSON
    /// `QueryResult` with hits, `hasNext`, optional `total` and `nextCursor`.
    /// `filter_json` is an optional `SyncFilter` (`None` = trusted).
    pub fn query_json(&self, spec_json: String, filter_json: Option<String>) -> FfiResult<String> {
        query_view(&self.lock()?.view(), &spec_json, filter_json)
    }

    /// Declarative query over the named fork overlay `overlay`.
    pub fn query_in_overlay_json(
        &self,
        overlay: String,
        spec_json: String,
        filter_json: Option<String>,
    ) -> FfiResult<String> {
        query_view(
            &self.lock()?.overlay_view(&overlay)?,
            &spec_json,
            filter_json,
        )
    }

    /// Number of rows matching `spec.filter` over the optimistic view.
    pub fn count_query_json(
        &self,
        spec_json: String,
        filter_json: Option<String>,
    ) -> FfiResult<u64> {
        count_view(&self.lock()?.view(), &spec_json, filter_json)
    }

    /// Number of rows matching `spec.filter` in the named fork overlay.
    pub fn count_query_in_overlay_json(
        &self,
        overlay: String,
        spec_json: String,
        filter_json: Option<String>,
    ) -> FfiResult<u64> {
        count_view(
            &self.lock()?.overlay_view(&overlay)?,
            &spec_json,
            filter_json,
        )
    }

    /// Grouped aggregate (`QuerySpec.aggregate`) over the optimistic view:
    /// JSON `AggregateResult`.
    pub fn aggregate_json(
        &self,
        spec_json: String,
        filter_json: Option<String>,
    ) -> FfiResult<String> {
        aggregate_view(&self.lock()?.view(), &spec_json, filter_json)
    }

    /// Grouped aggregate over the named fork overlay.
    pub fn aggregate_in_overlay_json(
        &self,
        overlay: String,
        spec_json: String,
        filter_json: Option<String>,
    ) -> FfiResult<String> {
        aggregate_view(
            &self.lock()?.overlay_view(&overlay)?,
            &spec_json,
            filter_json,
        )
    }

    /// `EXPLAIN` (or `EXPLAIN ANALYZE` when `analyze`) over the optimistic
    /// view: JSON `IndexExplain` plus a rendered `text` field.
    pub fn explain_json(
        &self,
        spec_json: String,
        filter_json: Option<String>,
        analyze: bool,
    ) -> FfiResult<String> {
        explain_view(&self.lock()?.view(), &spec_json, filter_json, analyze)
    }

    /// `EXPLAIN` / `EXPLAIN ANALYZE` over the named fork overlay.
    pub fn explain_in_overlay_json(
        &self,
        overlay: String,
        spec_json: String,
        filter_json: Option<String>,
        analyze: bool,
    ) -> FfiResult<String> {
        explain_view(
            &self.lock()?.overlay_view(&overlay)?,
            &spec_json,
            filter_json,
            analyze,
        )
    }

    /// Unconfirmed local mutations as `PendingMutation[]`.
    pub fn pending_mutations_json(&self) -> FfiResult<String> {
        to_json(self.lock()?.pending_mutations())
    }

    /// How many local writes the server has not settled.
    pub fn pending_count(&self) -> FfiResult<u64> {
        Ok(self.lock()?.pending_mutations().len() as u64)
    }

    /// The next message of unconfirmed writes after the one numbered `after` (0: from the first):
    /// `{mutations, rows, through}`. `mutations` go to the server as they are, `rows` are the rows
    /// of partial models they change, which the client must follow before it sends them, and
    /// `through` is the `after` of the next call.
    pub fn next_writes(&self, after: u64) -> FfiResult<String> {
        let engine = self.lock()?;
        let pending = engine.pending_mutations();
        let start = pending.partition_point(|p| p.local_seq <= after);
        let part = &pending[start..pending.len().min(start + MAX_MESSAGE_WRITES)];
        let mut rows = BTreeSet::new();
        for p in part {
            follow_rows(&p.op, &mut rows);
            rows.extend(p.rows.iter().cloned());
        }
        let models = &engine.schema().models;
        rows.retain(|key| models.get(&key.model).is_some_and(|m| m.load_strategy == LoadStrategy::Partial));
        to_json(&serde_json::json!({
            "mutations": client_json::mutations_from_engine(&serde_json::to_value(part)?)?,
            "rows": rows,
            "through": part.last().map_or(after, |p| p.local_seq),
        }))
    }

    /// Flush the confirmed memtable to an L0 segment. Returns `SegmentMeta`.
    pub fn flush_l0(&self) -> FfiResult<Option<String>> {
        match self.lock()?.flush_l0()? {
            Some(meta) => Ok(Some(to_json(&meta)?)),
            None => Ok(None),
        }
    }

    /// Compact all segments (folding built-in CRDT fields). Returns `SegmentMeta`.
    pub fn compact_all(&self, tombstone_watermark: u64) -> FfiResult<Option<String>> {
        match self.lock()?.compact_all(tombstone_watermark, None)? {
            Some(meta) => Ok(Some(to_json(&meta)?)),
            None => Ok(None),
        }
    }

    /// Durably evict `RowKey[]` from every layer. Returns `AffectedRow[]`.
    pub fn evict_rows(&self, keys_json: String) -> FfiResult<String> {
        let keys: Vec<RowKey> = serde_json::from_str(&keys_json)?;
        to_json(&self.lock()?.evict_rows(&keys)?)
    }

    /// Evict rows outside `allowed_groups`. Returns `AffectedRow[]`.
    pub fn purge_unauthorized_rows(&self, allowed_groups: Vec<String>) -> FfiResult<String> {
        let allowed: BTreeSet<String> = allowed_groups.into_iter().collect();
        to_json(&self.lock()?.purge_unauthorized_rows(&allowed)?)
    }
}

// ---------------------------------------------------------------------------
// Stateless helpers
// ---------------------------------------------------------------------------

/// 30-bit FNV-1a partial-index subscription hash.
#[uniffi::export]
pub fn subscription_hash(model: String, index_name: String, key_value: String) -> u32 {
    syncbase_core::subscription_hash(&model, &index_name, &key_value)
}

/// Merge `SBW1` states of a built-in codec (`pn_counter`, `lww_set`,
/// `fractional_order`; dashed spellings accepted).
#[uniffi::export]
pub fn merge_builtin_crdt(codec_name: String, updates: Vec<Vec<u8>>) -> FfiResult<Vec<u8>> {
    let codec = syncbase_core::normalize_crdt_codec(&codec_name);
    Ok(syncbase_core::merge_builtin_crdt(&codec, &updates)?)
}

/// Merge `yrs` / Yjs v1 updates into one update.
#[uniffi::export]
pub fn merge_yrs_updates(updates: Vec<Vec<u8>>) -> FfiResult<Vec<u8>> {
    syncbase_core::yjs::merge_updates(&updates).map_err(|e| FfiError::Yrs { msg: e.to_string() })
}

/// Encode a JSON value as an `SBW1` binary frame (object key order kept;
/// `{"$bytes": [..]}` encodes a byte string).
#[uniffi::export]
pub fn encode_wire_json(json: String) -> FfiResult<Vec<u8>> {
    let value = wire_json::from_json(&json)?;
    Ok(syncbase_core::encode_wire(&value))
}

/// Decode an `SBW1` binary frame to JSON (byte strings become `{"$bytes": [..]}`).
#[uniffi::export]
pub fn decode_wire_json(bytes: Vec<u8>) -> FfiResult<String> {
    let value = syncbase_core::decode_wire(&bytes)?;
    wire_json::to_json(&value)
}

/// Expand `{field}` sync-group templates (`string[]` JSON) against a row
/// object. Returns `string[]` JSON.
#[uniffi::export]
pub fn eval_sync_groups(templates_json: String, row_json: String) -> FfiResult<String> {
    let templates: Vec<String> = serde_json::from_str(&templates_json)?;
    let row: serde_json::Value = serde_json::from_str(&row_json)?;
    to_json(&syncbase_core::eval_sync_groups(&templates, &row))
}

/// Evaluate a declarative command (`CommandIR` or its `op`) against the
/// current row and payload. Returns the field patch JSON (or `null`).
#[uniffi::export]
pub fn eval_declarative_command(
    cmd_ir_json: String,
    current_row_json: Option<String>,
    payload_json: String,
) -> FfiResult<String> {
    let raw: serde_json::Value = serde_json::from_str(&cmd_ir_json)?;
    let op_json = match raw.get("op") {
        Some(op) => op.clone(),
        None => raw,
    };
    let op: CommandOpIR = serde_json::from_value(op_json)?;
    let current: Option<serde_json::Value> = match current_row_json.as_deref() {
        None => None,
        Some(s) => serde_json::from_str(s)?,
    };
    let payload: serde_json::Value = serde_json::from_str(&payload_json)?;
    let patch = syncbase_core::eval_declarative_command(
        &op,
        current.as_ref().filter(|v| !v.is_null()),
        &payload,
    )?;
    to_json(&patch)
}

#[cfg(test)]
mod tests;
