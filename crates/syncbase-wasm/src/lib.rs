use std::collections::{BTreeMap, BTreeSet};

use js_sys::Uint8Array;
use syncbase_core::{
    compact_segments, compact_segments_with_migrations,
    eval_declarative_command as core_eval_declarative_command,
    eval_sync_groups as core_eval_sync_groups, merge_builtin_crdt as core_merge_builtin_crdt,
    migrate_mutation_op as core_migrate_mutation_op, migrate_rows as core_migrate_rows,
    subscription_hash as core_subscription_hash, tokenize_full_text as core_tokenize_full_text,
    BuiltInCrdtMerger, CommandOpIR, LocalWrite, MemoryObjectStore, MemoryWalStore, MigrationIR, MutationOp,
    ObjectStore, QuerySpec, ReadView, RowKey, RowState, SchemaDescriptor,
    SegmentBuilder, SegmentReader, ServerBatch, SyncFilter, SyncbaseEngine,
    SEGMENT_VERSION, encode_row, encode_rows,
};
use syncbase_core::live::{run_subscription, LiveTable, SubResult, SubscribeRequest};
use syncbase_core::{JobRequest, JobStep, StepBudget};
use syncbase_core::query::KeyBloomFilter;
use wasm_bindgen::prelude::*;

mod client_json;
mod client_wire;
mod index;
mod objects;

use objects::JsObjectStore;

/// A row as JS passes it to segment builders: `[RowKey, RowState]` or
/// `[RowKey, RowState, docId | null]` (segment v6 stores the document id).
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum RowWire {
    WithDocId(RowKey, RowState, Option<u64>),
    Plain(RowKey, RowState),
}

/// Rows by key, and the document id of each row that has one.
type RowsWithDocIds = (BTreeMap<RowKey, RowState>, BTreeMap<RowKey, u64>);

fn rows_with_doc_ids(rows_json: &str) -> Result<RowsWithDocIds, JsValue> {
    let wire: Vec<RowWire> = serde_json::from_str(rows_json).map_err(to_js_err)?;
    let mut rows = BTreeMap::new();
    let mut ids = BTreeMap::new();
    for w in wire {
        let (k, r, id) = match w {
            RowWire::WithDocId(k, r, id) => (k, r, id),
            RowWire::Plain(k, r) => (k, r, None),
        };
        if let Some(id) = id {
            ids.insert(k.clone(), id);
        }
        rows.insert(k, r);
    }
    Ok((rows, ids))
}

/// Rows as a rows frame (`syncbase_core::encode_rows`, decoded by
/// `packages/client/src/row-codec.ts`).
fn rows_frame(rows: &[(RowKey, RowState)]) -> Vec<u8> {
    encode_rows(rows.iter().map(|(k, r)| (k, r)))
}

/// A query result for JS: `u32` length and JSON of the `QueryResult` with
/// every hit's `row` taken out, then a `u32` hit count and per hit a `u8`
/// (1 when it has a row) followed by the row in the row codec.
fn query_frame<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec_json: &str,
    filter_json: Option<String>,
) -> Result<Vec<u8>, JsValue> {
    let spec = parse_spec(spec_json)?;
    let filter = parse_filter(filter_json)?;
    let mut result = view.query(&spec, filter.as_ref()).map_err(to_js_err)?;
    let rows: Vec<Option<RowState>> = result.hits.iter_mut().map(|h| h.row.take()).collect();
    let json = serde_json::to_vec(&result).map_err(to_js_err)?;
    let mut w = syncbase_core::codec::BinWriter::new();
    w.write_bytes(&json);
    w.write_u32(rows.len() as u32);
    for row in &rows {
        match row {
            Some(r) => {
                w.write_u8(1);
                r.encode(&mut w);
            }
            None => w.write_u8(0),
        }
    }
    Ok(w.into_bytes())
}

thread_local! {
    /// `performance.now` of the global scope, when it has one.
    static PERFORMANCE_NOW: Option<(JsValue, js_sys::Function)> = {
        let global = js_sys::global();
        js_sys::Reflect::get(&global, &JsValue::from_str("performance"))
            .ok()
            .filter(|p| p.is_object())
            .and_then(|p| {
                let now = js_sys::Reflect::get(&p, &JsValue::from_str("now")).ok()?;
                now.dyn_into::<js_sys::Function>().ok().map(|f| (p, f))
            })
    };
}

/// Milliseconds from `performance.now()` (else `Date.now()`).
fn now_ms() -> f64 {
    PERFORMANCE_NOW.with(|p| match p {
        Some((this, now)) => now.call0(this).ok().and_then(|v| v.as_f64()).unwrap_or_else(js_sys::Date::now),
        None => js_sys::Date::now(),
    })
}

fn to_js_err(e: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&e.to_string())
}

fn parse_filter(filter_json: Option<String>) -> Result<Option<SyncFilter>, JsValue> {
    match filter_json {
        Some(ref s) if !s.is_empty() => Ok(Some(serde_json::from_str(s).map_err(to_js_err)?)),
        _ => Ok(None),
    }
}

fn parse_spec(spec_json: &str) -> Result<QuerySpec, JsValue> {
    serde_json::from_str(spec_json).map_err(to_js_err)
}

/// Count of rows matching `spec.filter` over `view`.
fn count_view<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec_json: &str,
    filter_json: Option<String>,
) -> Result<u32, JsValue> {
    let spec = parse_spec(spec_json)?;
    let filter = parse_filter(filter_json)?;
    let count = view
        .count_query(&spec, filter.as_ref())
        .map_err(to_js_err)?;
    u32::try_from(count).map_err(to_js_err)
}

/// Grouped aggregate over `view`: JSON `AggregateResult`.
fn aggregate_view<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec_json: &str,
    filter_json: Option<String>,
) -> Result<String, JsValue> {
    let spec = parse_spec(spec_json)?;
    let filter = parse_filter(filter_json)?;
    let result = view.aggregate(&spec, filter.as_ref()).map_err(to_js_err)?;
    serde_json::to_string(&result).map_err(to_js_err)
}

/// Dry (or analyzed) plan over `view`: JSON `ExplainReport` plus its
/// rendered `text`.
fn explain_view<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec_json: &str,
    filter_json: Option<String>,
    analyze: bool,
) -> Result<String, JsValue> {
    let spec = parse_spec(spec_json)?;
    let filter = parse_filter(filter_json)?;
    let report = view
        .explain(&spec, filter.as_ref(), analyze)
        .map_err(to_js_err)?;
    let mut json = serde_json::to_value(&report).map_err(to_js_err)?;
    json["text"] = serde_json::Value::String(report.format_text());
    serde_json::to_string(&json).map_err(to_js_err)
}

/// Lowercased, deduplicated, sorted full-text tokens (JSON string array),
/// identical to the tokens indexed for `fullText` fields.
#[wasm_bindgen(js_name = tokenizeFullText)]
pub fn tokenize_full_text(text: &str) -> Result<String, JsValue> {
    serde_json::to_string(&core_tokenize_full_text(text)).map_err(to_js_err)
}

/// 30-bit FNV-1a subscription hash matching Linear's compact subscription key.
#[wasm_bindgen]
pub fn subscription_hash(model: &str, index_name: &str, key_value: &str) -> u32 {
    core_subscription_hash(model, index_name, key_value)
}

/// Stateful Rust database engine exposed to both browser OPFS Workers and
/// Cloudflare Durable Objects / Workers.
#[wasm_bindgen]
pub struct WasmEngine {
    inner: SyncbaseEngine<JsObjectStore, MemoryWalStore>,
    /// Live queries of the tabs this engine hosts (RFC 0004 section 6);
    /// every write below goes through it.
    live: LiveTable,
    /// Rows the last finished job changed ([`Self::take_job_affected`]).
    job_affected: Vec<syncbase_core::AffectedRow>,
    /// A server batch or hydration applied in slices ([`Self::ingest_step`]).
    ingest: Option<Ingest>,
    /// Rows the slices applied so far changed (a row two slices change counts twice).
    ingest_affected: u32,
}

/// A command of the app (`defineCommand`) run by the engine: `apply(model,
/// id, current, payload)` with `current` the target row's bytes (row codec)
/// or `undefined` and `payload` its JSON, returning the primitive ops' JSON
/// (`opToRustJson`). The engine runs it when a write applies and again on
/// every rebase of a pending write, against the row as it is then.
struct JsCommand(js_sys::Function);

// SAFETY: `wasm32-unknown-unknown` without the atomics feature runs on one
// thread; `CommandHandler` asks for `Send + Sync` for native engines.
unsafe impl Send for JsCommand {}
unsafe impl Sync for JsCommand {}

impl syncbase_core::CommandHandler for JsCommand {
    fn execute(
        &self,
        model: &str,
        id: &str,
        current: Option<&RowState>,
        payload: &syncbase_core::Value,
    ) -> syncbase_core::Result<Vec<MutationOp>> {
        let fail = |what: String| syncbase_core::Error::Validation(format!("command on {model}/{id}: {what}"));
        let row = match current {
            Some(r) => JsValue::from(Uint8Array::from(encode_row(r).as_slice())),
            None => JsValue::UNDEFINED,
        };
        let payload = serde_json::to_string(payload).map_err(|e| fail(e.to_string()))?;
        let args = js_sys::Array::of4(
            &JsValue::from_str(model),
            &JsValue::from_str(id),
            &row,
            &JsValue::from_str(&payload),
        );
        let out = self
            .0
            .apply(&JsValue::NULL, &args)
            .map_err(|e| fail(e.as_string().unwrap_or_else(|| format!("{e:?}"))))?;
        let json = out.as_string().ok_or_else(|| fail("apply returned no JSON".into()))?;
        serde_json::from_str(&json).map_err(|e| fail(e.to_string()))
    }
}

/// What [`WasmEngine::ingest_step`] applies, a slice at a time. Each slice
/// is a state the server had: a prefix of the batch's events (with the head
/// at its last event; rejects and the batch's head come with the last
/// slice), or some of the snapshot rows (the head with the last slice).
/// Events at or below the head are skipped, so a batch re-sent after a
/// failed slice is not applied twice.
enum Ingest {
    Batch { batch: ServerBatch, next: usize },
    /// Rows decoded a slice at a time.
    Rows { rows: syncbase_core::RowsFrameCursor, head_seq: Option<u64> },
}

#[wasm_bindgen]
impl WasmEngine {
    #[wasm_bindgen(constructor)]
    pub fn new(schema_json: &str) -> Result<WasmEngine, JsValue> {
        let schema: SchemaDescriptor = serde_json::from_str(schema_json).map_err(to_js_err)?;
        let inner = SyncbaseEngine::open(schema, JsObjectStore::default(), MemoryWalStore::new())
            .map_err(to_js_err)?;
        Ok(Self::over(inner))
    }

    fn over(inner: SyncbaseEngine<JsObjectStore, MemoryWalStore>) -> Self {
        Self { inner, live: LiveTable::new(), job_affected: Vec::new(), ingest: None, ingest_affected: 0 }
    }

    /// Open a store saved with `storedManifestJson` and the objects of
    /// `storedObjectKeys` (`keysJson`, and their bytes in `blobs` in that
    /// order): nothing is decoded or indexed again (RFC 0004 section 10.6).
    #[wasm_bindgen(js_name = openStored)]
    pub fn open_stored(
        schema_json: &str,
        manifest_json: &str,
        keys_json: &str,
        blobs: js_sys::Array,
    ) -> Result<WasmEngine, JsValue> {
        let schema: SchemaDescriptor = serde_json::from_str(schema_json).map_err(to_js_err)?;
        let manifest: syncbase_core::manifest::Manifest =
            serde_json::from_str(manifest_json).map_err(to_js_err)?;
        let keys: Vec<String> = serde_json::from_str(keys_json).map_err(to_js_err)?;
        if keys.len() != blobs.length() as usize {
            return Err(JsValue::from_str("openStored: one blob per key"));
        }
        let objects = JsObjectStore::default();
        for (i, key) in keys.iter().enumerate() {
            objects.put_js(key, Uint8Array::new(&blobs.get(i as u32)));
        }
        let wal = MemoryWalStore::new();
        syncbase_core::storage::WalStore::save_manifest(&wal, &manifest).map_err(to_js_err)?;
        let inner = SyncbaseEngine::open(schema, objects, wal).map_err(to_js_err)?;
        Ok(Self::over(inner))
    }

    /// Start a load (`SyncbaseEngine::begin_load`): an empty engine to fill beside this one, and
    /// then to give to `finishLoad`, or to `discardLoad`. Begin it before fetching.
    #[wasm_bindgen(js_name = beginLoad)]
    pub fn begin_load(&mut self) -> WasmEngine {
        Self::over(self.inner.begin_load(MemoryWalStore::new()))
    }

    /// Show the rows of `load` instead of this engine's, in one step. Throws `stale: …` when a
    /// clear, a purge or another load came in between.
    #[wasm_bindgen(js_name = finishLoad)]
    pub fn finish_load(&mut self, load: WasmEngine) -> Result<(), JsValue> {
        self.ingest = None;
        self.live.finish_load(&mut self.inner, load.inner).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = discardLoad)]
    pub fn discard_load(self) {
        self.inner.discard_load();
    }

    /// Forget everything saved: the rows, what they cover and the pending writes, which
    /// `takeDroppedWrites` reports. Drafts keep theirs.
    #[wasm_bindgen]
    pub fn clear(&mut self) -> Result<(), JsValue> {
        self.ingest = None;
        self.live.clear(&mut self.inner).map_err(to_js_err)?;
        Ok(())
    }

    /// Take before fetching rows, and ask `checkRead` before they go in.
    #[wasm_bindgen(js_name = readToken)]
    pub fn read_token(&self) -> u64 {
        self.inner.read_token()
    }

    /// Whether rows fetched since `token` may go in: `false` after a clear, a purge or a load, or
    /// when the server took away too many rows to remember. A row that it took away meanwhile stays
    /// out by itself.
    #[wasm_bindgen(js_name = checkRead)]
    pub fn check_read(&self, token: u64) -> bool {
        self.inner.check_read(token).is_ok()
    }

    /// Whether a load begun at `token` may go on: `false` after a clear, a purge or another load.
    #[wasm_bindgen(js_name = checkLoad)]
    pub fn check_load(&self, token: u64) -> bool {
        self.inner.check_load(token).is_ok()
    }

    /// What the replica holds (`Coverage` JSON).
    #[wasm_bindgen]
    pub fn coverage(&self) -> Result<String, JsValue> {
        serde_json::to_string(&self.inner.manifest().coverage).map_err(to_js_err)
    }

    /// This engine was filled with the rows of a replica that covered this (`Coverage` JSON).
    #[wasm_bindgen(js_name = restoreCoverage)]
    pub fn restore_coverage(&mut self, coverage_json: &str) -> Result<(), JsValue> {
        self.inner.restore_coverage(serde_json::from_str(coverage_json).map_err(to_js_err)?);
        Ok(())
    }

    /// `Coverage::groups` (JSON), or `undefined` before the first bootstrap is whole.
    #[wasm_bindgen]
    pub fn groups(&self) -> Result<Option<String>, JsValue> {
        self.inner.manifest().coverage.groups.as_ref().map(|g| serde_json::to_string(g).map_err(to_js_err)).transpose()
    }

    /// `Coverage::cursors` (JSON).
    #[wasm_bindgen]
    pub fn cursors(&self) -> Result<String, JsValue> {
        serde_json::to_string(&self.inner.manifest().coverage.cursors).map_err(to_js_err)
    }

    /// Whether the replica is a whole bootstrap with every instant model of this schema.
    #[wasm_bindgen(js_name = isComplete)]
    pub fn is_complete(&self) -> bool {
        self.inner.is_complete()
    }

    /// The instant models of this schema (JSON) whose rows the replica does not hold whole.
    #[wasm_bindgen(js_name = instantModels)]
    pub fn instant_models(&self) -> Result<String, JsValue> {
        serde_json::to_string(&self.inner.instant_models().collect::<Vec<_>>()).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = missingModels)]
    pub fn missing_models(&self) -> Result<String, JsValue> {
        serde_json::to_string(&self.inner.missing_models()).map_err(to_js_err)
    }

    /// Every row of a bootstrap of the groups `groupsJson` is in.
    #[wasm_bindgen]
    pub fn complete(&mut self, groups_json: &str) -> Result<(), JsValue> {
        self.inner.complete(serde_json::from_str(groups_json).map_err(to_js_err)?).map_err(to_js_err)
    }

    /// How far the rows follow the server (`Cursors` JSON).
    #[wasm_bindgen(js_name = setCursors)]
    pub fn set_cursors(&mut self, cursors_json: &str) -> Result<(), JsValue> {
        let cursors = serde_json::from_str(cursors_json).map_err(to_js_err)?;
        self.inner.update_coverage(|c| c.cursors = cursors).map_err(to_js_err)
    }

    /// What the host keeps beside its rows, saved with them.
    #[wasm_bindgen(js_name = setNote)]
    pub fn set_note(&mut self, note: String) -> Result<(), JsValue> {
        self.inner.update_coverage(|c| c.note = note).map_err(to_js_err)
    }

    /// The rows of this list are all in; it is the one used last.
    #[wasm_bindgen(js_name = coverSlice)]
    pub fn cover_slice(&mut self, model: String, index: String, key: String) -> Result<(), JsValue> {
        self.inner.cover_slice((model, index, key)).map_err(to_js_err)
    }

    /// Whether the rows of this list are all in.
    #[wasm_bindgen(js_name = holdsSlice)]
    pub fn holds_slice(&self, model: &str, index: &str, key: &str) -> bool {
        self.inner.manifest().coverage.slices.iter().any(|(m, i, k)| m == model && i == index && k == key)
    }

    /// Forget that the lists `slicesJson` (`[model, index, key][]`) are whole; their rows stay.
    #[wasm_bindgen(js_name = dropSlices)]
    pub fn drop_slices(&mut self, slices_json: &str) -> Result<(), JsValue> {
        let gone: Vec<syncbase_core::SliceKey> = serde_json::from_str(slices_json).map_err(to_js_err)?;
        self.inner.drop_slices(&gone);
        Ok(())
    }

    /// `Coverage::slices` (JSON): the lists held whole.
    #[wasm_bindgen]
    pub fn slices(&self) -> Result<String, JsValue> {
        serde_json::to_string(&self.inner.manifest().coverage.slices).map_err(to_js_err)
    }

    /// The hello named the groups `givenJson` of those asked for: the rows of others go. Returns
    /// whether the host must load again (`SyncbaseEngine::lacks_groups`).
    #[wasm_bindgen(js_name = confirmGroups)]
    pub fn confirm_groups(&mut self, asked_json: &str, given_json: &str) -> Result<bool, JsValue> {
        let asked = serde_json::from_str(asked_json).map_err(to_js_err)?;
        let given = serde_json::from_str(given_json).map_err(to_js_err)?;
        self.live.confirm_groups(&mut self.inner, &asked, &given).map_err(to_js_err)
    }

    /// Whether the host must load, to hold the groups `askedJson` of those it is `givenJson`
    /// (`SyncbaseEngine::lacks_groups`).
    #[wasm_bindgen(js_name = lacksGroups)]
    pub fn lacks_groups(&self, asked_json: &str, given_json: &str) -> Result<bool, JsValue> {
        let asked = serde_json::from_str(asked_json).map_err(to_js_err)?;
        let given = serde_json::from_str(given_json).map_err(to_js_err)?;
        Ok(self.inner.lacks_groups(&asked, &given))
    }

    /// Whether an answer for the groups `givenJson` covers all that the replica holds. One that
    /// covers fewer must not go in (`SyncbaseEngine::covers_groups`).
    #[wasm_bindgen(js_name = coversGroups)]
    pub fn covers_groups(&self, given_json: &str) -> Result<bool, JsValue> {
        Ok(self.inner.covers_groups(&serde_json::from_str(given_json).map_err(to_js_err)?))
    }

    /// Changes with `pendingMutations`.
    #[wasm_bindgen(js_name = pendingVersion)]
    pub fn pending_version(&self) -> f64 {
        self.inner.pending_version() as f64
    }

    /// The manifest a saved store reopens with (`openStored`): the flushed state, or `undefined`
    /// when that is not a whole replica (flush first).
    #[wasm_bindgen(js_name = storedManifestJson)]
    pub fn stored_manifest_json(&self) -> Result<Option<String>, JsValue> {
        self.inner.stored_manifest().map(|m| serde_json::to_string(&m).map_err(to_js_err)).transpose()
    }

    /// The objects that manifest names (JSON array of keys).
    #[wasm_bindgen(js_name = storedObjectKeys)]
    pub fn stored_object_keys(&self) -> Result<String, JsValue> {
        serde_json::to_string(&self.inner.stored_object_keys()).map_err(to_js_err)
    }

    /// The bytes of one stored object.
    #[wasm_bindgen(js_name = exportObject)]
    pub fn export_object(&self, key: &str) -> Result<Uint8Array, JsValue> {
        self.inner.objects().get_js(key).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = headSeq)]
    pub fn head_seq(&self) -> u64 {
        self.inner.head_seq()
    }

    /// Keep in-memory rows without postings (`true`) or with them
    /// (`false`, the default); queries fail without them
    /// (`SyncbaseEngine::set_rows_only`).
    #[wasm_bindgen(js_name = setRowsOnly)]
    pub fn set_rows_only(&mut self, rows_only: bool) {
        self.inner.set_rows_only(rows_only);
    }

    /// Keep no WAL and no replay log (`SyncbaseEngine::set_unlogged`): for
    /// a store saved and reopened from its flushed state only.
    #[wasm_bindgen(js_name = setUnlogged)]
    pub fn set_unlogged(&mut self, unlogged: bool) {
        self.inner.set_unlogged(unlogged);
    }

    /// A client host's partial copy of the server's rows
    /// (`SyncbaseEngine::set_replica`): a patch of a row it does not hold
    /// makes an incomplete row no read shows until a put or a hydration.
    #[wasm_bindgen(js_name = setReplica)]
    pub fn set_replica(&mut self, replica: bool) -> Result<(), JsValue> {
        self.inner.set_replica(replica).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = schemaVersion)]
    pub fn schema_version(&self) -> u32 {
        self.inner.schema_version()
    }

    #[wasm_bindgen(js_name = setSchemaVersion)]
    pub fn set_schema_version(&mut self, version: u32) -> Result<(), JsValue> {
        self.inner.set_schema_version(version).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = manifestJson)]
    pub fn manifest_json(&self) -> Result<String, JsValue> {
        serde_json::to_string(self.inner.manifest()).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = applyLocal)]
    pub fn apply_local(&mut self, client_event_id: &str, op_json: &str) -> Result<String, JsValue> {
        let op = LocalWrite::from_json(op_json).map_err(to_js_err)?;
        let (pending, affected) = self
            .live
            .apply_local(&mut self.inner, client_event_id, op)
            .map_err(to_js_err)?;
        serde_json::to_string(&serde_json::json!({
            "pending": pending,
            "affected": affected,
        }))
        .map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = applyServerBatch)]
    pub fn apply_server_batch(&mut self, batch_json: &str, completions: Option<Vec<u8>>) -> Result<String, JsValue> {
        let batch: ServerBatch = serde_json::from_str(batch_json).map_err(to_js_err)?;
        let rows = completions.as_deref().map(syncbase_core::decode_rows).transpose().map_err(to_js_err)?.unwrap_or_default();
        let affected = self
            .live
            .apply_server_page(&mut self.inner, &batch, rows)
            .map_err(to_js_err)?;
        serde_json::to_string(&affected).map_err(to_js_err)
    }

    /// Rows of two partitions with one ID met since the last call (`IdClash[]` JSON), or
    /// `undefined`.
    #[wasm_bindgen(js_name = takeIdClashes)]
    pub fn take_id_clashes(&mut self) -> Result<Option<String>, JsValue> {
        let clashes = self.inner.take_id_clashes();
        if clashes.is_empty() {
            return Ok(None);
        }
        serde_json::to_string(&clashes).map(Some).map_err(to_js_err)
    }

    /// Unconfirmed writes the engine gave up since the last call, each with its reason
    /// (`DroppedWrite[]` JSON), or `undefined`.
    #[wasm_bindgen(js_name = takeDroppedWrites)]
    pub fn take_dropped_writes(&mut self) -> Result<Option<String>, JsValue> {
        let dropped = self.inner.take_dropped_writes();
        if dropped.is_empty() {
            return Ok(None);
        }
        serde_json::to_string(&dropped).map(Some).map_err(to_js_err)
    }

    /// Register a command (`JsCommand`): writes and server events naming it
    /// expand through `apply`, and pending ones re-expand on every rebase.
    #[wasm_bindgen(js_name = registerCommand)]
    pub fn register_command(&mut self, name: &str, apply: js_sys::Function) {
        self.inner.register_command(name, JsCommand(apply));
    }

    /// Start applying a server batch in slices (`ingestStep`); an engine
    /// host does this for a large batch so queries run between slices.
    #[wasm_bindgen(js_name = beginServerBatch)]
    pub fn begin_server_batch(&mut self, batch_json: &str) -> Result<(), JsValue> {
        if self.ingest.is_some() {
            return Err(JsValue::from_str("an ingest is in progress"));
        }
        let batch: ServerBatch = serde_json::from_str(batch_json).map_err(to_js_err)?;
        self.ingest = Some(Ingest::Batch { batch, next: 0 });
        self.ingest_affected = 0;
        Ok(())
    }

    /// Start merging snapshot rows (a rows frame) in slices (`ingestStep`).
    /// The frame is taken by value: one copy in WebAssembly memory, not two
    /// (RFC 0004 section 10.8).
    #[wasm_bindgen(js_name = beginHydrate)]
    pub fn begin_hydrate(&mut self, rows: Vec<u8>, head_seq: Option<u64>) -> Result<(), JsValue> {
        if self.ingest.is_some() {
            return Err(JsValue::from_str("an ingest is in progress"));
        }
        let rows = syncbase_core::RowsFrameCursor::new(rows).map_err(to_js_err)?;
        self.ingest = Some(Ingest::Rows { rows, head_seq });
        self.ingest_affected = 0;
        Ok(())
    }

    /// Apply slices of at most `maxSlice` events or rows of the ingest
    /// begun last until about `budgetMs` passed (at least one slice).
    /// Returns how many rows the slices changed once it is done (a row two
    /// slices change counts twice), else `undefined`: the rows themselves
    /// reach live tabs as updates. On an error the ingest ends (the slices
    /// before it stay applied).
    #[wasm_bindgen(js_name = ingestStep)]
    pub fn ingest_step(&mut self, budget_ms: f64, max_slice: u32) -> Result<Option<u32>, JsValue> {
        let deadline = now_ms() + budget_ms;
        let k = (max_slice as usize).max(1);
        loop {
            let Some(ingest) = self.ingest.as_mut() else {
                return Err(JsValue::from_str("no ingest in progress"));
            };
            let (applied, done) = match ingest {
                Ingest::Batch { batch, next } => {
                    let end = (*next + k).min(batch.events.len());
                    let last = end == batch.events.len();
                    let events = batch.events[*next..end].to_vec();
                    let head = if last {
                        batch.head_seq
                    } else {
                        events.last().map_or(0, |e| e.seq)
                    };
                    let rejected = if last { std::mem::take(&mut batch.rejected) } else { Vec::new() };
                    *next = end;
                    let slice = ServerBatch { events, rejected, head_seq: head, source_filtered: batch.source_filtered, ..Default::default() };
                    (self.live.apply_server_batch(&mut self.inner, &slice), last)
                }
                Ingest::Rows { rows, head_seq } => match rows.next_chunk(k) {
                    Ok(slice) => {
                        let last = rows.remaining() == 0;
                        let head = if last { *head_seq } else { None };
                        (self.live.hydrate_rows(&mut self.inner, &slice, head), last)
                    }
                    Err(e) => (Err(e), true),
                },
            };
            match applied {
                Ok(a) => self.ingest_affected += a.len() as u32,
                Err(e) => {
                    self.ingest = None;
                    return Err(to_js_err(e));
                }
            }
            if done {
                self.ingest = None;
                return Ok(Some(self.ingest_affected));
            }
            if now_ms() >= deadline {
                return Ok(None);
            }
        }
    }

    /// Budget of the decoded-block cache in decompressed bytes (0 turns it
    /// off; default `syncbase_core::DEFAULT_BLOCK_CACHE_BYTES`).
    #[wasm_bindgen(js_name = setBlockCacheBytes)]
    pub fn set_block_cache_bytes(&self, bytes: u32) {
        self.inner.set_block_cache_bytes(bytes as usize);
    }

    /// Merge snapshot rows (`rows`: a rows frame, `syncbase_core::encode_rows`)
    /// into confirmed state; returns affected rows JSON.
    #[wasm_bindgen(js_name = hydrateRows)]
    pub fn hydrate_rows(
        &mut self,
        rows: &[u8],
        head_seq: Option<u64>,
    ) -> Result<String, JsValue> {
        let affected = if self.live.is_empty() {
            self.inner.hydrate_rows_frame(rows.to_vec(), head_seq)
        } else {
            let decoded = syncbase_core::decode_rows(rows).map_err(to_js_err)?;
            self.live.hydrate_rows(&mut self.inner, &decoded, head_seq)
        }
        .map_err(to_js_err)?;
        serde_json::to_string(&affected).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = replaceScopeConfirmed)]
    pub fn replace_scope_confirmed(&mut self, models_json: &str, scope_id: &str, rows: &[u8]) -> Result<String, JsValue> {
        let models: Vec<(String, String)> = serde_json::from_str(models_json).map_err(to_js_err)?;
        let affected = self.live.apply_unpredicted(&mut self.inner, |e| {
            e.replace_scope_confirmed(&models, scope_id, rows)
        }).map_err(to_js_err)?;
        serde_json::to_string(&affected).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = commitAuthoritative)]
    pub fn commit_authoritative(
        &mut self,
        client_event_id: Option<String>,
        op_json: &str,
    ) -> Result<String, JsValue> {
        let op: MutationOp = serde_json::from_str(op_json).map_err(to_js_err)?;
        let ev = self
            .inner
            .commit_authoritative(client_event_id, op)
            .map_err(to_js_err)?;
        serde_json::to_string(&ev).map_err(to_js_err)
    }

    /// Flush the confirmed memtable into an immutable segment and return its
    /// JSON metadata (call `exportSegment(id)` to persist bytes to OPFS or R2).
    #[wasm_bindgen(js_name = flushL0)]
    pub fn flush_l0(&mut self) -> Result<Option<String>, JsValue> {
        self.live.finish_job(&mut self.inner).map_err(to_js_err)?;
        match self.inner.flush_l0().map_err(to_js_err)? {
            Some(meta) => Ok(Some(serde_json::to_string(&meta).map_err(to_js_err)?)),
            None => Ok(None),
        }
    }

    /// Fold the replay log into one checkpoint of the whole memtable
    /// (`SyncbaseEngine::checkpoint_memtable`).
    #[wasm_bindgen(js_name = checkpointMemtable)]
    pub fn checkpoint_memtable(&mut self) -> Result<(), JsValue> {
        self.live.finish_job(&mut self.inner).map_err(to_js_err)?;
        self.inner.checkpoint_memtable().map_err(to_js_err)
    }

    /// Start a resumable job (RFC 0004 section 10.3): `kind` is `flush`,
    /// `checkpoint`, `compact` (`arg`: tombstone watermark), `indexMerge`
    /// (`arg`: 1 to merge every run), `evict` (`keysJson`: `RowKey[]`) or
    /// `due` (whatever `dueJob` names). Returns false when there is nothing
    /// to do; throws when a job runs already.
    #[wasm_bindgen(js_name = startJob)]
    pub fn start_job(&mut self, kind: &str, arg: Option<f64>, keys_json: Option<String>) -> Result<bool, JsValue> {
        let req = match kind {
            "flush" => JobRequest::Flush,
            "checkpoint" => JobRequest::Checkpoint,
            "compact" => JobRequest::Compact {
                tombstone_watermark: arg.unwrap_or(0.0) as u64,
            },
            "indexMerge" => JobRequest::IndexMerge {
                force: arg.unwrap_or(0.0) != 0.0,
            },
            "evict" => {
                let keys: Vec<RowKey> =
                    serde_json::from_str(keys_json.as_deref().unwrap_or("[]")).map_err(to_js_err)?;
                JobRequest::Evict {
                    keys: keys.into_iter().collect(),
                    allowed_groups: None,
                }
            }
            "due" => match self.inner.due_job() {
                Some(r) => r,
                None => return Ok(false),
            },
            other => return Err(JsValue::from_str(&format!("unknown job kind '{other}'"))),
        };
        self.job_affected.clear();
        self.inner.start_job(req).map_err(to_js_err)
    }

    /// One step of the running job, of about `budgetMs` milliseconds
    /// (`performance.now`). Returns JSON `{ state: "idle" | "running" |
    /// "done", kind?, phase?, segment?, affected? }` (`phase`: where the step
    /// started, for step-length diagnostics); an eviction's publishing step
    /// re-runs affected live subscriptions like `evictRows`.
    #[wasm_bindgen(js_name = stepJob)]
    pub fn step_job(&mut self, budget_ms: f64) -> Result<String, JsValue> {
        let phase = self.inner.job_phase();
        let deadline = now_ms() + budget_ms;
        let expired = move || now_ms() >= deadline;
        let mut budget = StepBudget::timed(&expired);
        let step = self
            .live
            .step_job(&mut self.inner, &mut budget)
            .map_err(to_js_err)?;
        let json = match step {
            JobStep::Idle => serde_json::json!({ "state": "idle" }),
            JobStep::Running(kind) => serde_json::json!({ "state": "running", "kind": kind.name(), "phase": phase }),
            JobStep::Done(d) => {
                // An eviction can change thousands of rows: their JSON is
                // made only when asked for (`takeJobAffected`), not in the step.
                let count = d.affected.len();
                self.job_affected = d.affected;
                serde_json::json!({
                    "state": "done",
                    "kind": d.kind.name(),
                    "phase": phase,
                    "segment": d.segment,
                    "affectedCount": count,
                })
            }
        };
        serde_json::to_string(&json).map_err(to_js_err)
    }

    /// JSON of the rows the last finished job changed (an eviction's), once.
    #[wasm_bindgen(js_name = takeJobAffected)]
    pub fn take_job_affected(&mut self) -> Result<String, JsValue> {
        serde_json::to_string(&std::mem::take(&mut self.job_affected)).map_err(to_js_err)
    }

    /// Drop the running job and what it wrote (a flush keeps its frozen
    /// memtable for the next flush).
    #[wasm_bindgen(js_name = abandonJob)]
    pub fn abandon_job(&mut self) {
        self.inner.abandon_job();
    }

    /// Kind of the running job, if any.
    #[wasm_bindgen(js_name = jobKind)]
    pub fn job_kind(&self) -> Option<String> {
        self.inner.job_kind().map(|k| k.name().to_string())
    }

    /// Kind of the job the engine wants next when none runs (`flush` of a
    /// frozen memtable, `indexMerge`, `checkpoint`), if any.
    #[wasm_bindgen(js_name = dueJob)]
    pub fn due_job(&self) -> Option<String> {
        self.inner.due_job().map(|r| {
            match r {
                JobRequest::Flush => "flush",
                JobRequest::Checkpoint => "checkpoint",
                JobRequest::Compact { .. } => "compact",
                JobRequest::IndexMerge { .. } => "indexMerge",
                JobRequest::Evict { .. } => "evict",
            }
            .to_string()
        })
    }

    /// Leave due jobs to the host (`true`) instead of running them inside
    /// the write that made them due.
    #[wasm_bindgen(js_name = setDeferJobs)]
    pub fn set_defer_jobs(&mut self, defer: bool) {
        self.inner.set_defer_jobs(defer);
    }

    /// Release about `max` items of memory finished jobs left; true when
    /// nothing is left.
    #[wasm_bindgen(js_name = reclaimStep)]
    pub fn reclaim_step(&mut self, max: u32) -> bool {
        self.inner.reclaim_step(max as usize)
    }

    /// Rows in the active memtable (back-pressure of a host).
    #[wasm_bindgen(js_name = memtableRows)]
    pub fn memtable_rows(&self) -> u32 {
        self.inner.memtable_len() as u32
    }

    #[wasm_bindgen(js_name = exportSegment)]
    pub fn export_segment(&self, segment_id: &str) -> Result<Uint8Array, JsValue> {
        self.inner.objects().get_js(segment_id).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = importSegment)]
    pub fn import_segment(
        &mut self,
        segment_id: &str,
        level: u8,
        bytes: &[u8],
    ) -> Result<String, JsValue> {
        let meta = self
            .live
            .apply_unpredicted(&mut self.inner, |e| e.import_segment(bytes.to_vec(), segment_id, level))
            .map_err(to_js_err)?;
        serde_json::to_string(&meta).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = compactAll)]
    pub fn compact_all(&mut self, tombstone_watermark: u64) -> Result<Option<String>, JsValue> {
        self.live.finish_job(&mut self.inner).map_err(to_js_err)?;
        match self
            .inner
            .compact_all(tombstone_watermark, None)
            .map_err(to_js_err)?
        {
            Some(meta) => Ok(Some(serde_json::to_string(&meta).map_err(to_js_err)?)),
            None => Ok(None),
        }
    }

    #[wasm_bindgen]
    pub fn get(&self, model: &str, id: &str) -> Result<Option<Vec<u8>>, JsValue> {
        match self.inner.get(model, id).map_err(to_js_err)? {
            Some(row) => Ok(Some(encode_row(&row))),
            None => Ok(None),
        }
    }

    /// Rows of `models` (a JSON array) that no slice of `slices` (`[model, index, key]`) holds, as
    /// JSON row keys, the ones that changed last first.
    #[wasm_bindgen(js_name = uncoveredRows)]
    pub fn uncovered_rows(&self, models_json: &str, slices_json: &str) -> Result<String, JsValue> {
        let models: Vec<String> = serde_json::from_str(models_json).map_err(to_js_err)?;
        let slices: Vec<(String, String, String)> = serde_json::from_str(slices_json).map_err(to_js_err)?;
        let rows = self.inner.uncovered_rows(&models, &slices).map_err(to_js_err)?;
        serde_json::to_string(&rows).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = scanModel)]
    pub fn scan_model(&self, model: &str, filter_json: Option<String>) -> Result<Vec<u8>, JsValue> {
        let filter: Option<SyncFilter> = match filter_json {
            Some(ref s) if !s.is_empty() => Some(serde_json::from_str(s).map_err(to_js_err)?),
            _ => None,
        };
        let rows = self
            .inner
            .scan_model(model, filter.as_ref())
            .map_err(to_js_err)?;
        Ok(rows_frame(&rows))
    }

    #[wasm_bindgen(js_name = scanIndex)]
    pub fn scan_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter_json: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let filter: Option<SyncFilter> = match filter_json {
            Some(ref s) if !s.is_empty() => Some(serde_json::from_str(s).map_err(to_js_err)?),
            _ => None,
        };
        self.inner
            .view()
            .scan_index_frame(model, index_name, key_value, filter.as_ref())
            .map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = scanRange)]
    pub fn scan_range(
        &self,
        model: &str,
        start_id: Option<String>,
        end_id: Option<String>,
        limit: Option<u32>,
        filter_json: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let filter: Option<SyncFilter> = match filter_json {
            Some(ref s) if !s.is_empty() => Some(serde_json::from_str(s).map_err(to_js_err)?),
            _ => None,
        };
        let rows = self
            .inner
            .scan_range(
                model,
                start_id.as_deref(),
                end_id.as_deref(),
                limit.map(|n| n as usize),
                filter.as_ref(),
            )
            .map_err(to_js_err)?;
        Ok(rows_frame(&rows))
    }

    /// Ordered range scan over a single-field or composite (`\x1f`-joined)
    /// index across segments, memtable, and optimistic overlay.
    #[allow(clippy::too_many_arguments)]
    #[wasm_bindgen(js_name = scanIndexRange)]
    pub fn scan_index_range(
        &self,
        model: &str,
        index_name: &str,
        min_key: Option<String>,
        max_key: Option<String>,
        inclusive_min: bool,
        inclusive_max: bool,
        limit: Option<u32>,
        descending: bool,
        filter_json: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let filter = parse_filter(filter_json)?;
        let rows = self
            .inner
            .scan_index_range(
                model,
                index_name,
                min_key.as_deref(),
                max_key.as_deref(),
                inclusive_min,
                inclusive_max,
                limit.map(|n| n as usize),
                descending,
                filter.as_ref(),
            )
            .map_err(to_js_err)?;
        Ok(rows_frame(&rows))
    }

    #[wasm_bindgen(js_name = scanSyncGroup)]
    pub fn scan_sync_group(
        &self,
        sync_group: &str,
        model: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let rows = self
            .inner
            .scan_sync_group(sync_group, model.as_deref())
            .map_err(to_js_err)?;
        Ok(rows_frame(&rows))
    }

    #[wasm_bindgen(js_name = countIndex)]
    pub fn count_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter_json: Option<String>,
    ) -> Result<u32, JsValue> {
        let filter: Option<SyncFilter> = match filter_json {
            Some(ref s) if !s.is_empty() => Some(serde_json::from_str(s).map_err(to_js_err)?),
            _ => None,
        };
        let count = self
            .inner
            .count_index(model, index_name, key_value, filter.as_ref())
            .map_err(to_js_err)?;
        Ok(count as u32)
    }

    #[wasm_bindgen(js_name = getConfirmed)]
    pub fn get_confirmed(&self, model: &str, id: &str) -> Result<Option<Vec<u8>>, JsValue> {
        match self
            .inner
            .confirmed_view()
            .get(model, id)
            .map_err(to_js_err)?
        {
            Some(row) => Ok(Some(encode_row(&row))),
            None => Ok(None),
        }
    }

    /// Confirmed row (no overlays) including tombstones, in the row codec.
    #[wasm_bindgen(js_name = getRawConfirmed)]
    pub fn get_raw_confirmed(&self, model: &str, id: &str) -> Result<Option<Vec<u8>>, JsValue> {
        match self.inner.get_raw_confirmed(model, id).map_err(to_js_err)? {
            Some(row) => Ok(Some(encode_row(&row))),
            None => Ok(None),
        }
    }

    /// All confirmed rows as a rows frame (`syncbase_core::encode_rows`).
    #[wasm_bindgen(js_name = exportConfirmedRows)]
    pub fn export_confirmed_rows(&self, include_tombstones: Option<bool>) -> Result<Vec<u8>, JsValue> {
        let rows = self
            .inner
            .export_confirmed_rows(include_tombstones.unwrap_or(false))
            .map_err(to_js_err)?;
        Ok(rows_frame(&rows))
    }

    /// Durably evict confirmed rows outside `allowedGroupsJson` (a JSON string
    /// array); returns affected rows JSON.
    #[wasm_bindgen(js_name = purgeUnauthorizedRows)]
    pub fn purge_unauthorized_rows(&mut self, allowed_groups_json: &str) -> Result<String, JsValue> {
        let allowed: BTreeSet<String> =
            serde_json::from_str(allowed_groups_json).map_err(to_js_err)?;
        let affected = self
            .live
            .purge_unauthorized_rows(&mut self.inner, &allowed)
            .map_err(to_js_err)?;
        serde_json::to_string(&affected).map_err(to_js_err)
    }

    /// Durably evict exact rows (`keysJson`: JSON `RowKey[]`); returns affected rows JSON.
    #[wasm_bindgen(js_name = evictRows)]
    pub fn evict_rows(&mut self, keys_json: &str) -> Result<String, JsValue> {
        let keys: Vec<RowKey> = serde_json::from_str(keys_json).map_err(to_js_err)?;
        let affected = self.live.evict_rows(&mut self.inner, &keys).map_err(to_js_err)?;
        serde_json::to_string(&affected).map_err(to_js_err)
    }

    /// Pending optimistic mutations of the default overlay as JSON.
    #[wasm_bindgen(js_name = pendingMutations)]
    pub fn pending_mutations(&self) -> Result<String, JsValue> {
        serde_json::to_string(self.inner.pending_mutations()).map_err(to_js_err)
    }

    /// The writes of the draft `name` (JSON array).
    #[wasm_bindgen(js_name = overlayPending)]
    pub fn overlay_pending(&self, name: &str) -> Result<String, JsValue> {
        serde_json::to_string(self.inner.overlay_pending_mutations(name).map_err(to_js_err)?).map_err(to_js_err)
    }

    /// `clientEventId`s of the default view's pending writes (JSON array).
    #[wasm_bindgen(js_name = pendingClientEventIds)]
    pub fn pending_client_event_ids(&self) -> Result<String, JsValue> {
        let ids: Vec<&str> = self
            .inner
            .pending_mutations()
            .iter()
            .map(|p| p.client_event_id.as_str())
            .collect();
        serde_json::to_string(&ids).map_err(to_js_err)
    }

    // -------------------------------------------------------------------------
    // Named overlays (lightweight forks / drafts / sandboxes over confirmed base)
    // -------------------------------------------------------------------------

    #[wasm_bindgen(js_name = createOverlay)]
    pub fn create_overlay(&mut self, name: &str, from_optimistic: bool) -> Result<(), JsValue> {
        self.inner
            .create_overlay(name, from_optimistic)
            .map_err(to_js_err)?;
        self.live.overlay_created(name);
        Ok(())
    }

    #[wasm_bindgen(js_name = listOverlays)]
    pub fn list_overlays(&self) -> Result<String, JsValue> {
        serde_json::to_string(&self.inner.list_overlays()).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = discardOverlay)]
    pub fn discard_overlay(&mut self, name: &str) -> bool {
        let gone = self.inner.discard_overlay(name);
        if gone {
            self.live.overlay_discarded(name);
        }
        gone
    }

    #[wasm_bindgen(js_name = applyLocalToOverlay)]
    pub fn apply_local_to_overlay(
        &mut self,
        name: &str,
        client_event_id: &str,
        op_json: &str,
    ) -> Result<String, JsValue> {
        let op = LocalWrite::from_json(op_json).map_err(to_js_err)?;
        let (pending, affected) = self
            .live
            .apply_local_to_overlay(&mut self.inner, name, client_event_id, op)
            .map_err(to_js_err)?;
        serde_json::to_string(&serde_json::json!({
            "pending": pending,
            "affected": affected,
        }))
        .map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = promoteOverlay)]
    pub fn promote_overlay(&mut self, name: &str) -> Result<String, JsValue> {
        let (pending, affected) = self
            .live
            .promote_overlay(&mut self.inner, name)
            .map_err(to_js_err)?;
        serde_json::to_string(&serde_json::json!({
            "pending": pending,
            "affected": affected,
        }))
        .map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = getInOverlay)]
    pub fn get_in_overlay(
        &self,
        name: &str,
        model: &str,
        id: &str,
    ) -> Result<Option<Vec<u8>>, JsValue> {
        let view = self.inner.overlay_view(name).map_err(to_js_err)?;
        match view.get(model, id).map_err(to_js_err)? {
            Some(row) => Ok(Some(encode_row(&row))),
            None => Ok(None),
        }
    }

    #[wasm_bindgen(js_name = scanModelInOverlay)]
    pub fn scan_model_in_overlay(
        &self,
        name: &str,
        model: &str,
        filter_json: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let filter: Option<SyncFilter> = match filter_json {
            Some(ref s) if !s.is_empty() => Some(serde_json::from_str(s).map_err(to_js_err)?),
            _ => None,
        };
        let view = self.inner.overlay_view(name).map_err(to_js_err)?;
        let rows = view.scan_model(model, filter.as_ref()).map_err(to_js_err)?;
        Ok(rows_frame(&rows))
    }

    #[wasm_bindgen(js_name = scanIndexInOverlay)]
    pub fn scan_index_in_overlay(
        &self,
        name: &str,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter_json: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let filter: Option<SyncFilter> = match filter_json {
            Some(ref s) if !s.is_empty() => Some(serde_json::from_str(s).map_err(to_js_err)?),
            _ => None,
        };
        let view = self.inner.overlay_view(name).map_err(to_js_err)?;
        view.scan_index_frame(model, index_name, key_value, filter.as_ref())
            .map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = scanRangeInOverlay)]
    pub fn scan_range_in_overlay(
        &self,
        name: &str,
        model: &str,
        start_id: Option<String>,
        end_id: Option<String>,
        limit: Option<u32>,
        filter_json: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let filter: Option<SyncFilter> = match filter_json {
            Some(ref s) if !s.is_empty() => Some(serde_json::from_str(s).map_err(to_js_err)?),
            _ => None,
        };
        let view = self.inner.overlay_view(name).map_err(to_js_err)?;
        let rows = view
            .scan_range(
                model,
                start_id.as_deref(),
                end_id.as_deref(),
                limit.map(|n| n as usize),
                filter.as_ref(),
            )
            .map_err(to_js_err)?;
        Ok(rows_frame(&rows))
    }

    #[wasm_bindgen(js_name = scanSyncGroupInOverlay)]
    pub fn scan_sync_group_in_overlay(
        &self,
        name: &str,
        sync_group: &str,
        model: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let view = self.inner.overlay_view(name).map_err(to_js_err)?;
        let rows = view
            .scan_sync_group(sync_group, model.as_deref())
            .map_err(to_js_err)?;
        Ok(rows_frame(&rows))
    }

    /// Declarative query (`QuerySpec` JSON) over the optimistic view, as a
    /// query frame (see [`query_frame`]).
    #[wasm_bindgen]
    pub fn query(&self, spec_json: &str, filter_json: Option<String>) -> Result<Vec<u8>, JsValue> {
        query_frame(&self.inner.view(), spec_json, filter_json)
    }

    /// Declarative query over the named fork overlay `overlay` (query frame).
    #[wasm_bindgen(js_name = queryInOverlay)]
    pub fn query_in_overlay(
        &self,
        overlay: &str,
        spec_json: &str,
        filter_json: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let view = self.inner.overlay_view(overlay).map_err(to_js_err)?;
        query_frame(&view, spec_json, filter_json)
    }

    /// Number of rows matching `spec.filter` over the optimistic view.
    #[wasm_bindgen(js_name = countQueryJson)]
    pub fn count_query_json(
        &self,
        spec_json: &str,
        filter_json: Option<String>,
    ) -> Result<u32, JsValue> {
        count_view(&self.inner.view(), spec_json, filter_json)
    }

    /// Number of rows matching `spec.filter` in the named fork overlay.
    #[wasm_bindgen(js_name = countQueryInOverlayJson)]
    pub fn count_query_in_overlay_json(
        &self,
        overlay: &str,
        spec_json: &str,
        filter_json: Option<String>,
    ) -> Result<u32, JsValue> {
        let view = self.inner.overlay_view(overlay).map_err(to_js_err)?;
        count_view(&view, spec_json, filter_json)
    }

    /// Grouped aggregate (`QuerySpec.aggregate`) over the optimistic view:
    /// JSON `AggregateResult`.
    #[wasm_bindgen(js_name = aggregateJson)]
    pub fn aggregate_json(
        &self,
        spec_json: &str,
        filter_json: Option<String>,
    ) -> Result<String, JsValue> {
        aggregate_view(&self.inner.view(), spec_json, filter_json)
    }

    /// Grouped aggregate over the named fork overlay.
    #[wasm_bindgen(js_name = aggregateInOverlayJson)]
    pub fn aggregate_in_overlay_json(
        &self,
        overlay: &str,
        spec_json: &str,
        filter_json: Option<String>,
    ) -> Result<String, JsValue> {
        let view = self.inner.overlay_view(overlay).map_err(to_js_err)?;
        aggregate_view(&view, spec_json, filter_json)
    }

    /// `EXPLAIN` (or `EXPLAIN ANALYZE` when `analyze`) over the optimistic
    /// view: JSON `ExplainReport` plus a rendered `text` field.
    #[wasm_bindgen(js_name = explainJson)]
    pub fn explain_json(
        &self,
        spec_json: &str,
        filter_json: Option<String>,
        analyze: bool,
    ) -> Result<String, JsValue> {
        explain_view(&self.inner.view(), spec_json, filter_json, analyze)
    }

    /// `EXPLAIN` / `EXPLAIN ANALYZE` over the named fork overlay.
    #[wasm_bindgen(js_name = explainInOverlayJson)]
    pub fn explain_in_overlay_json(
        &self,
        overlay: &str,
        spec_json: &str,
        filter_json: Option<String>,
        analyze: bool,
    ) -> Result<String, JsValue> {
        let view = self.inner.overlay_view(overlay).map_err(to_js_err)?;
        explain_view(&view, spec_json, filter_json, analyze)
    }

    // -------------------------------------------------------------------------
    // Live queries (RFC 0004 section 6): subscriptions per tab, update frames
    // -------------------------------------------------------------------------

    /// Connect tab `tab` (a port); a known id starts over.
    #[wasm_bindgen(js_name = liveConnect)]
    pub fn live_connect(&mut self, tab: u32) {
        self.live.connect(tab);
    }

    #[wasm_bindgen(js_name = liveDisconnect)]
    pub fn live_disconnect(&mut self, tab: u32) {
        self.live.disconnect(tab);
    }

    /// `subscribe` (`SubscribeRequest` JSON); the result comes with the
    /// next `liveTakeUpdate(tab)`.
    #[wasm_bindgen(js_name = liveSubscribe)]
    pub fn live_subscribe(&mut self, tab: u32, request_json: &str) -> Result<(), JsValue> {
        let req: SubscribeRequest = serde_json::from_str(request_json).map_err(to_js_err)?;
        self.live
            .subscribe(tab, req, self.inner.schema())
            .map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = liveUnsubscribe)]
    pub fn live_unsubscribe(&mut self, tab: u32, sub_id: u32) {
        self.live.unsubscribe(tab, sub_id);
    }

    /// The subscription's rows are not local yet: no answer until
    /// `liveRemoteAnswer` or `liveGoLocal` (RFC 0004 section 6.8). Returns
    /// whether it waits (point reads and named overlays never do).
    #[wasm_bindgen(js_name = liveHoldRemote)]
    pub fn live_hold_remote(&mut self, tab: u32, sub_id: u32) -> bool {
        self.live.hold_remote(tab, sub_id)
    }

    /// The replica holds a part of the rows the subscription reads and the
    /// server has not answered it yet: the engine runs it on that part, and
    /// sends no empty first result, until `liveWindowAnswer` (RFC 0004
    /// section 6.8). Returns whether it does (point reads and named overlays
    /// never do).
    #[wasm_bindgen(js_name = liveLocalFirst)]
    pub fn live_local_first(&mut self, tab: u32, sub_id: u32) -> bool {
        self.live.local_first(tab, sub_id)
    }

    /// The tab shows a result for the subscription already, from the host
    /// before this one: it keeps that until an answer, `liveGoLocal`, or a
    /// write that changes the result. Returns whether it does (point reads
    /// and named overlays never do).
    #[wasm_bindgen(js_name = liveKeep)]
    pub fn live_keep(&mut self, tab: u32, sub_id: u32) -> bool {
        self.live.keep(tab, sub_id)
    }

    /// The host asks the server for the subscription again: its page gets no
    /// shorter by a server's change until the answer, or `liveUnanswered`.
    #[wasm_bindgen(js_name = liveAsked)]
    pub fn live_asked(&mut self, tab: u32, sub_id: u32) {
        self.live.asked(tab, sub_id);
    }

    /// The server did not answer: the subscription shows what the engine gives.
    #[wasm_bindgen(js_name = liveUnanswered)]
    pub fn live_unanswered(&mut self, tab: u32, sub_id: u32) {
        self.live.unanswered(tab, sub_id);
    }

    /// The server's answer for a waiting subscription: `resultJson` a
    /// `SubResult` (wire), `rows` a rows frame of the rows it names.
    /// Returns whether it was taken (`false`: gone, or local already).
    #[wasm_bindgen(js_name = liveRemoteAnswer)]
    pub fn live_remote_answer(&mut self, tab: u32, sub_id: u32, result_json: &str, rows: &[u8]) -> Result<bool, JsValue> {
        let result: SubResult = serde_json::from_str(result_json).map_err(to_js_err)?;
        let rows = syncbase_core::decode_rows(rows).map_err(to_js_err)?;
        Ok(self.live.remote_answer(&self.inner, tab, sub_id, result, rows))
    }

    /// The rows of the server's answer are in the replica, which holds a
    /// part of the rows the subscription reads (a window): the engine runs
    /// it, with the server's `factsJson` (a `SubResult`: `count`,
    /// `aggregate`, `total`, `hasNext`, `nextCursor`). Returns whether it
    /// was taken.
    #[wasm_bindgen(js_name = liveWindowAnswer)]
    pub fn live_window_answer(&mut self, tab: u32, sub_id: u32, facts_json: &str) -> Result<bool, JsValue> {
        let facts: SubResult = serde_json::from_str(facts_json).map_err(to_js_err)?;
        Ok(self.live.window_answer(&self.inner, tab, sub_id, facts))
    }

    /// The subscription's rows are local: the engine answers it from now on.
    #[wasm_bindgen(js_name = liveGoLocal)]
    pub fn live_go_local(&mut self, tab: u32, sub_id: u32) {
        self.live.go_local(tab, sub_id);
    }

    /// `release` (`keysJson`: `RowKey[]`) of rows in `view` (none: default).
    #[wasm_bindgen(js_name = liveRelease)]
    pub fn live_release(&mut self, tab: u32, view: Option<String>, keys_json: &str) -> Result<(), JsValue> {
        let keys: Vec<RowKey> = serde_json::from_str(keys_json).map_err(to_js_err)?;
        self.live.release(tab, view.as_deref(), &keys);
        Ok(())
    }

    /// `read` (`keysJson`: `RowKey[]`), answered in the next update.
    #[wasm_bindgen(js_name = liveRead)]
    pub fn live_read(&mut self, tab: u32, req_id: u32, view: Option<String>, keys_json: &str) -> Result<(), JsValue> {
        let keys: Vec<RowKey> = serde_json::from_str(keys_json).map_err(to_js_err)?;
        self.live.read(tab, req_id, view.as_deref(), keys);
        Ok(())
    }

    /// `mutate`: apply an optimistic write once (see
    /// `LiveTable::mutate`). Returns the pending mutation JSON to forward
    /// to the server, or `undefined` (a re-send or a reject).
    #[wasm_bindgen(js_name = liveMutate)]
    pub fn live_mutate(
        &mut self,
        tab: u32,
        local_seq: u64,
        client_event_id: &str,
        op_json: &str,
        overlay: Option<String>,
    ) -> Result<Option<String>, JsValue> {
        let op = LocalWrite::from_json(op_json).map_err(to_js_err)?;
        match self
            .live
            .mutate(&mut self.inner, tab, local_seq, client_event_id, op, overlay.as_deref())
        {
            Some(p) => Ok(Some(serde_json::to_string(&p).map_err(to_js_err)?)),
            None => Ok(None),
        }
    }

    /// Refuse a write of a tab, as `liveMutate` does one the engine cannot apply.
    #[wasm_bindgen(js_name = liveReject)]
    pub fn live_reject(&mut self, tab: u32, local_seq: u64, client_event_id: &str, error: String) {
        self.live.reject(tab, local_seq, client_event_id, error);
    }

    /// The update frame of `tab` (re-runs its marked subscriptions), or
    /// `undefined` when nothing changed for it. With `budgetMs`, it stops
    /// re-running subscriptions after about that long (at least one runs)
    /// and `liveHasUpdate(tab)` says another part follows.
    #[wasm_bindgen(js_name = liveTakeUpdate)]
    pub fn live_take_update(&mut self, tab: u32, budget_ms: Option<f64>) -> Result<Option<Vec<u8>>, JsValue> {
        match budget_ms {
            None => self.live.take_update(&self.inner, tab),
            Some(ms) => {
                let deadline = now_ms() + ms;
                let expired = move || now_ms() >= deadline;
                self.live.take_update_within(&self.inner, tab, Some(&expired))
            }
        }
        .map_err(to_js_err)
    }

    /// Whether `tab` has an update to take (`liveTakeUpdate`).
    #[wasm_bindgen(js_name = liveHasUpdate)]
    pub fn live_has_update(&self, tab: u32) -> bool {
        self.live.has_update(tab)
    }

    /// A fresh run of a subscription request (`SubResult` JSON), what a
    /// differential compares live results with.
    #[wasm_bindgen(js_name = liveRunFresh)]
    pub fn live_run_fresh(&self, request_json: &str) -> Result<String, JsValue> {
        let req: SubscribeRequest = serde_json::from_str(request_json).map_err(to_js_err)?;
        let (res, _) = run_subscription(&self.inner, &req);
        serde_json::to_string(&res).map_err(to_js_err)
    }

    /// Bound on the rows a tab is tracked as holding.
    #[wasm_bindgen(js_name = liveSetMaxHeldRows)]
    pub fn live_set_max_held_rows(&mut self, n: u32) {
        self.live.set_max_held_rows(n as usize);
    }

    /// Footprint counters (`LiveStats` JSON); `reset` clears them after.
    #[wasm_bindgen(js_name = liveStats)]
    pub fn live_stats(&mut self, reset: bool) -> Result<String, JsValue> {
        let s = serde_json::to_string(&self.live.stats()).map_err(to_js_err)?;
        if reset {
            self.live.reset_stats();
        }
        Ok(s)
    }

    /// Rows `tab` is tracked as holding: JSON `[view | null, RowKey][]`.
    #[wasm_bindgen(js_name = liveHeldRows)]
    pub fn live_held_rows(&self, tab: u32) -> Result<String, JsValue> {
        let rows: Vec<(Option<String>, RowKey)> =
            self.live.held_rows(tab).into_iter().map(|(v, k, _)| (v, k)).collect();
        serde_json::to_string(&rows).map_err(to_js_err)
    }
}

/// Stateless helper for Cloudflare Workers / Compactors: build an immutable
/// segment blob from a JSON array of `[RowKey, RowState]` pairs.
#[wasm_bindgen(js_name = buildSegmentFromRows)]
pub fn build_segment_from_rows(
    schema_json: &str,
    rows_json: &str,
    segment_id: &str,
    level: u8,
    block_size: Option<usize>,
) -> Result<Uint8Array, JsValue> {
    let schema: SchemaDescriptor = serde_json::from_str(schema_json).map_err(to_js_err)?;
    let (rows, ids) = rows_with_doc_ids(rows_json)?;
    let builder = match block_size {
        Some(bs) => SegmentBuilder::new(bs),
        None => SegmentBuilder::default(),
    };
    let (bytes, _meta) = builder.build_with_doc_ids(segment_id, level, &rows, &ids, &schema);
    Ok(Uint8Array::from(bytes.as_slice()))
}

/// Stateless range-read helper: decode the last 32 bytes (trailer) of an R2/OPFS segment.
#[wasm_bindgen(js_name = decodeSegmentTrailer)]
pub fn decode_segment_trailer(trailer32: &[u8]) -> Result<String, JsValue> {
    let trailer = SegmentReader::decode_trailer(trailer32).map_err(to_js_err)?;
    serde_json::to_string(&trailer).map_err(to_js_err)
}

/// Stateless range-read helper: verify CRC32 and decode footer range bytes.
#[wasm_bindgen(js_name = decodeSegmentFooterBytes)]
pub fn decode_segment_footer_bytes(
    footer_bytes: &[u8],
    expected_crc32: u32,
) -> Result<String, JsValue> {
    let footer =
        SegmentReader::decode_footer_checked(footer_bytes, expected_crc32).map_err(to_js_err)?;
    serde_json::to_string(&footer).map_err(to_js_err)
}

/// Stateless range-read helper: probe a segment footer's key Bloom filter
/// (`lanes`, `seed`) for `(model, id)`. Returns `false` when the segment
/// definitely does not contain the key.
#[wasm_bindgen(js_name = bloomMayContainKey)]
pub fn bloom_may_contain_key(lanes: &[u32], seed: u64, model: &str, id: &str) -> bool {
    let key = RowKey::new(model, id);
    KeyBloomFilter::probe_lanes(lanes, seed, &key)
}

/// Stateless range-read helper: verify CRC32, LZ4-decompress when the footer
/// entry is `compressed`, and decode one data block range into
/// `[RowKey, RowState, docId | null][]` (segment v6 stores a document id per
/// row). Pass the footer's `version` to read older segments (defaults to the
/// current version).
#[wasm_bindgen(js_name = decodeDataBlockBytes)]
pub fn decode_data_block_bytes(
    block_bytes: &[u8],
    expected_crc32: u32,
    compressed: Option<bool>,
    version: Option<u32>,
) -> Result<String, JsValue> {
    let rows = SegmentReader::decode_data_block_with_doc_ids(
        block_bytes,
        expected_crc32,
        compressed.unwrap_or(false),
        version.unwrap_or(SEGMENT_VERSION),
    )
    .map_err(to_js_err)?;
    serde_json::to_string(&rows).map_err(to_js_err)
}

/// Stateless helper: decode all rows from a complete segment blob as
/// `[RowKey, RowState, docId | null][]`.
#[wasm_bindgen(js_name = readAllSegmentRows)]
pub fn read_all_segment_rows(segment_bytes: &[u8]) -> Result<String, JsValue> {
    let store = MemoryObjectStore::new();
    store
        .put("seg", segment_bytes.to_vec())
        .map_err(to_js_err)?;
    let footer = SegmentReader::read_footer(&store, "seg").map_err(to_js_err)?;
    let mut rows = Vec::new();
    for res in SegmentReader::iter_rows_with_doc_ids(&store, "seg".to_string(), footer) {
        rows.push(res.map_err(to_js_err)?);
    }
    serde_json::to_string(&rows).map_err(to_js_err)
}

/// Stateless helper: decode a segment's footer (verifying CRC32) and return JSON.
#[wasm_bindgen(js_name = decodeSegmentFooter)]
pub fn decode_segment_footer(segment_bytes: &[u8]) -> Result<String, JsValue> {
    let store = MemoryObjectStore::new();
    store
        .put("seg", segment_bytes.to_vec())
        .map_err(to_js_err)?;
    let footer = SegmentReader::read_footer(&store, "seg").map_err(to_js_err)?;
    serde_json::to_string(&footer).map_err(to_js_err)
}

/// Stateless streaming k-way compaction over multiple segment blobs.
#[wasm_bindgen(js_name = compactSegmentBlobs)]
pub fn compact_segment_blobs(
    schema_json: &str,
    blobs: Vec<Uint8Array>,
    tombstone_watermark: u64,
    out_segment_id: &str,
    target_level: u8,
) -> Result<Uint8Array, JsValue> {
    let schema: SchemaDescriptor = serde_json::from_str(schema_json).map_err(to_js_err)?;
    let store = MemoryObjectStore::new();
    let mut ids = Vec::with_capacity(blobs.len());
    for (i, arr) in blobs.iter().enumerate() {
        let id = format!("in-{i}");
        store.put(&id, arr.to_vec()).map_err(to_js_err)?;
        ids.push(id);
    }
    let (bytes, _meta) = compact_segments(
        &store,
        &ids,
        &schema,
        tombstone_watermark,
        &BuiltInCrdtMerger::new(&schema),
        out_segment_id,
        target_level,
    )
    .map_err(to_js_err)?;
    Ok(Uint8Array::from(bytes.as_slice()))
}

/// Merge full-state `SBW1` updates of a built-in CRDT codec (`pn_counter`,
/// `lww_set`, `fractional_order`) into one compacted state, byte-identical to
/// the TS codec's `mergeUpdates`.
#[wasm_bindgen(js_name = mergeBuiltinCrdt)]
pub fn merge_builtin_crdt(
    codec_name: &str,
    updates: Vec<Uint8Array>,
) -> Result<Uint8Array, JsValue> {
    let updates: Vec<Vec<u8>> = updates.iter().map(Uint8Array::to_vec).collect();
    let merged = core_merge_builtin_crdt(codec_name, &updates).map_err(to_js_err)?;
    Ok(Uint8Array::from(merged.as_slice()))
}

/// Join two row states in the row codec (`RowState::merge_from`: commutative,
/// associative, idempotent). The server merges the versions of a row that
/// several segments, runs or partitions hold with it.
#[wasm_bindgen(js_name = mergeRowStates)]
pub fn merge_row_states(a: &[u8], b: &[u8]) -> Result<Uint8Array, JsValue> {
    let decode = |bytes: &[u8]| {
        RowState::decode(&mut syncbase_core::codec::BinReader::new(bytes)).map_err(to_js_err)
    };
    let mut row = decode(a)?;
    row.merge_from(&decode(b)?);
    Ok(Uint8Array::from(encode_row(&row).as_slice()))
}

/// The number of full-text tokens of `text` before deduplication: a field's
/// length in BM25 (`tokenize_full_text_counts`).
#[wasm_bindgen(js_name = fullTextLength)]
pub fn full_text_length(text: &str) -> u32 {
    syncbase_core::tokenize_full_text_counts(text).1
}

/// Interpolate `{field}` sync-group templates from a JSON row object.
/// Takes a JSON array of templates and returns a JSON array of group ids.
#[wasm_bindgen(js_name = evalSyncGroups)]
pub fn eval_sync_groups(templates_json: &str, row_json: &str) -> Result<String, JsValue> {
    let templates: Vec<String> = serde_json::from_str(templates_json).map_err(to_js_err)?;
    let row: serde_json::Value = serde_json::from_str(row_json).map_err(to_js_err)?;
    serde_json::to_string(&core_eval_sync_groups(&templates, &row)).map_err(to_js_err)
}

/// Evaluate a declarative `SchemaIR` command op (`CommandIR` or its `op`) against
/// the current row's JSON fields (or `null`) and the payload. Returns the JSON
/// object of fields to patch, or `null` for `serverOnly` commands.
#[wasm_bindgen(js_name = evalDeclarativeCommand)]
pub fn eval_declarative_command(
    cmd_ir_json: &str,
    current_row_json: Option<String>,
    payload_json: &str,
) -> Result<String, JsValue> {
    let raw: serde_json::Value = serde_json::from_str(cmd_ir_json).map_err(to_js_err)?;
    let op_json = match raw.get("op") {
        Some(op) => op.clone(),
        None => raw,
    };
    let op: CommandOpIR = serde_json::from_value(op_json).map_err(to_js_err)?;
    let current: Option<serde_json::Value> = match current_row_json.as_deref() {
        None => None,
        Some(s) => serde_json::from_str(s).map_err(to_js_err)?,
    };
    let payload: serde_json::Value = serde_json::from_str(payload_json).map_err(to_js_err)?;
    let patch =
        core_eval_declarative_command(&op, current.as_ref().filter(|v| !v.is_null()), &payload)
            .map_err(to_js_err)?;
    serde_json::to_string(&patch).map_err(to_js_err)
}

/// Stateless helper: build a schema-versioned immutable segment blob from
/// `[RowKey, RowState]` pairs.
#[wasm_bindgen(js_name = buildSegmentFromRowsWithVersion)]
pub fn build_segment_from_rows_with_version(
    schema_json: &str,
    rows_json: &str,
    segment_id: &str,
    level: u8,
    block_size: Option<usize>,
    schema_version: u32,
) -> Result<Uint8Array, JsValue> {
    let schema: SchemaDescriptor = serde_json::from_str(schema_json).map_err(to_js_err)?;
    let (rows, ids) = rows_with_doc_ids(rows_json)?;
    let builder = match block_size {
        Some(bs) => SegmentBuilder::new(bs),
        None => SegmentBuilder::default(),
    }
    .with_schema_version(schema_version);
    let (bytes, _meta) = builder.build_with_doc_ids(segment_id, level, &rows, &ids, &schema);
    Ok(Uint8Array::from(bytes.as_slice()))
}

/// Stateless helper: run declarative `MigrationIR[]` steps over a rows frame
/// (`encode_rows`), returning the frame of the rows they keep, in order. The
/// only interpreter of declarative migrations (`MigrationRegistry` in
/// TypeScript calls it, RFC 0004 section 10.10).
#[wasm_bindgen(js_name = migrateRowsFrame)]
pub fn migrate_rows_frame(
    rows: &[u8],
    from_version: u32,
    to_version: u32,
    migrations_json: &str,
) -> Result<Vec<u8>, JsValue> {
    let rows = syncbase_core::decode_rows(rows).map_err(to_js_err)?;
    let migrations: Vec<MigrationIR> = serde_json::from_str(migrations_json).map_err(to_js_err)?;
    let out = core_migrate_rows(rows, from_version, to_version, &migrations).map_err(to_js_err)?;
    Ok(encode_rows(out.iter().map(|(k, r)| (k, r))))
}

/// Stateless helper: upgrade a single offline `MutationOp` via declarative `MigrationIR[]`.
#[wasm_bindgen(js_name = migratePendingOpJson)]
pub fn migrate_pending_op_json(
    op_json: &str,
    from_version: u32,
    to_version: u32,
    migrations_json: &str,
) -> Result<String, JsValue> {
    let op: MutationOp = serde_json::from_str(op_json).map_err(to_js_err)?;
    let migrations: Vec<MigrationIR> = serde_json::from_str(migrations_json).map_err(to_js_err)?;
    let out =
        core_migrate_mutation_op(op, from_version, to_version, &migrations).map_err(to_js_err)?;
    serde_json::to_string(&out).map_err(to_js_err)
}

/// Stateless streaming compaction with forward schema migrations & index backfill.
#[wasm_bindgen(js_name = compactSegmentBlobsWithMigrations)]
pub fn compact_segment_blobs_with_migrations(
    schema_json: &str,
    blobs: Vec<Uint8Array>,
    tombstone_watermark: u64,
    out_segment_id: &str,
    target_level: u8,
    target_schema_version: u32,
    migrations_json: &str,
) -> Result<Uint8Array, JsValue> {
    let schema: SchemaDescriptor = serde_json::from_str(schema_json).map_err(to_js_err)?;
    let migrations: Vec<MigrationIR> = serde_json::from_str(migrations_json).map_err(to_js_err)?;
    let store = MemoryObjectStore::new();
    let mut ids = Vec::with_capacity(blobs.len());
    for (i, arr) in blobs.iter().enumerate() {
        let id = format!("in-{i}");
        store.put(&id, arr.to_vec()).map_err(to_js_err)?;
        ids.push(id);
    }
    let (bytes, _meta) = compact_segments_with_migrations(
        &store,
        &ids,
        &schema,
        tombstone_watermark,
        &BuiltInCrdtMerger::new(&schema),
        out_segment_id,
        target_level,
        Some(target_schema_version),
        &migrations,
    )
    .map_err(to_js_err)?;
    Ok(Uint8Array::from(bytes.as_slice()))
}
