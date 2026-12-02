use std::collections::{BTreeMap, BTreeSet};

use js_sys::{Array, Uint8Array};
use syncbase_core::{
    compact_segments, compact_segments_with_migrations,
    eval_declarative_command as core_eval_declarative_command,
    eval_sync_groups as core_eval_sync_groups, merge_builtin_crdt as core_merge_builtin_crdt,
    migrate_mutation_op as core_migrate_mutation_op, migrate_rows as core_migrate_rows,
    subscription_hash as core_subscription_hash, tokenize_full_text as core_tokenize_full_text,
    BuiltInCrdtMerger, CommandOpIR, MemoryObjectStore, MemoryWalStore, MigrationIR, MutationOp,
    ObjectStore, PostingKey, QuerySpec, ReadView, RowKey, RowState, SchemaDescriptor,
    SegmentBuilder, SegmentReader, SegmentSnapshot, ServerBatch, SyncFilter, SyncbaseEngine,
    SEGMENT_VERSION, encode_row, encode_rows,
};
use syncbase_core::query::KeyBloomFilter;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;

mod index;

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

/// Declarative query over `view`: JSON `QueryResult`.
fn query_view<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec_json: &str,
    filter_json: Option<String>,
) -> Result<String, JsValue> {
    let spec = parse_spec(spec_json)?;
    let filter = parse_filter(filter_json)?;
    let result = view.query(&spec, filter.as_ref()).map_err(to_js_err)?;
    serde_json::to_string(&result).map_err(to_js_err)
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

/// Assemble a read-only snapshot from segment blobs (`Uint8Array[]`, any
/// order and any segment version) plus `[RowKey, RowState][]` hot rows.
fn load_snapshot(
    schema_json: &str,
    segment_blobs: &Array,
    hot_rows_json: &str,
) -> Result<SegmentSnapshot, JsValue> {
    let schema: SchemaDescriptor = serde_json::from_str(schema_json).map_err(to_js_err)?;
    let mut blobs = Vec::with_capacity(segment_blobs.length() as usize);
    for (idx, blob) in segment_blobs.iter().enumerate() {
        let bytes = blob
            .dyn_into::<Uint8Array>()
            .map_err(|_| JsValue::from_str(&format!("segment_blobs[{idx}] is not a Uint8Array")))?;
        blobs.push(bytes.to_vec());
    }
    let hot_rows: Vec<(RowKey, RowState)> = if hot_rows_json.trim().is_empty() {
        Vec::new()
    } else {
        serde_json::from_str(hot_rows_json).map_err(to_js_err)?
    };
    SegmentSnapshot::new(schema, blobs, hot_rows).map_err(to_js_err)
}

/// Stateless edge query: run a declarative `QuerySpec` over immutable segment
/// blobs (merged oldest-to-newest by `min_seq`/`max_seq`) with `hot_rows`
/// layered on top, using the same planner and executor as `WasmEngine`.
#[wasm_bindgen(js_name = executeDeclarativeQueryOnSegments)]
pub fn execute_declarative_query_on_segments(
    schema_json: &str,
    segment_blobs: Array,
    hot_rows_json: &str,
    spec_json: &str,
    filter_json: Option<String>,
) -> Result<String, JsValue> {
    let snapshot = load_snapshot(schema_json, &segment_blobs, hot_rows_json)?;
    query_view(&snapshot.view(), spec_json, filter_json)
}

/// Stateless edge aggregate over segment blobs plus hot rows.
#[wasm_bindgen(js_name = executeDeclarativeAggregateOnSegments)]
pub fn execute_declarative_aggregate_on_segments(
    schema_json: &str,
    segment_blobs: Array,
    hot_rows_json: &str,
    spec_json: &str,
    filter_json: Option<String>,
) -> Result<String, JsValue> {
    let snapshot = load_snapshot(schema_json, &segment_blobs, hot_rows_json)?;
    aggregate_view(&snapshot.view(), spec_json, filter_json)
}

/// Stateless edge `EXPLAIN` / `EXPLAIN ANALYZE` over segment blobs plus hot rows.
#[wasm_bindgen(js_name = explainDeclarativeQueryOnSegments)]
pub fn explain_declarative_query_on_segments(
    schema_json: &str,
    segment_blobs: Array,
    hot_rows_json: &str,
    spec_json: &str,
    filter_json: Option<String>,
    analyze: bool,
) -> Result<String, JsValue> {
    let snapshot = load_snapshot(schema_json, &segment_blobs, hot_rows_json)?;
    explain_view(&snapshot.view(), spec_json, filter_json, analyze)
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
    inner: SyncbaseEngine<MemoryObjectStore, MemoryWalStore>,
}

#[wasm_bindgen]
impl WasmEngine {
    #[wasm_bindgen(constructor)]
    pub fn new(schema_json: &str) -> Result<WasmEngine, JsValue> {
        let schema: SchemaDescriptor = serde_json::from_str(schema_json).map_err(to_js_err)?;
        let inner = SyncbaseEngine::open(schema, MemoryObjectStore::new(), MemoryWalStore::new())
            .map_err(to_js_err)?;
        Ok(Self { inner })
    }

    #[wasm_bindgen(js_name = headSeq)]
    pub fn head_seq(&self) -> u64 {
        self.inner.head_seq()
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
        let op: MutationOp = serde_json::from_str(op_json).map_err(to_js_err)?;
        let (pending, affected) = self
            .inner
            .apply_local(client_event_id, op)
            .map_err(to_js_err)?;
        serde_json::to_string(&serde_json::json!({
            "pending": pending,
            "affected": affected,
        }))
        .map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = applyServerBatch)]
    pub fn apply_server_batch(&mut self, batch_json: &str) -> Result<String, JsValue> {
        let batch: ServerBatch = serde_json::from_str(batch_json).map_err(to_js_err)?;
        let affected = self.inner.apply_server_batch(&batch).map_err(to_js_err)?;
        serde_json::to_string(&affected).map_err(to_js_err)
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
        let affected = self
            .inner
            .hydrate_rows_frame(rows.to_vec(), head_seq)
            .map_err(to_js_err)?;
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
        match self.inner.flush_l0().map_err(to_js_err)? {
            Some(meta) => Ok(Some(serde_json::to_string(&meta).map_err(to_js_err)?)),
            None => Ok(None),
        }
    }

    #[wasm_bindgen(js_name = exportSegment)]
    pub fn export_segment(&self, segment_id: &str) -> Result<Uint8Array, JsValue> {
        let bytes = self.inner.objects().get(segment_id).map_err(to_js_err)?;
        Ok(Uint8Array::from(bytes.as_slice()))
    }

    #[wasm_bindgen(js_name = importSegment)]
    pub fn import_segment(
        &mut self,
        segment_id: &str,
        level: u8,
        bytes: &[u8],
    ) -> Result<String, JsValue> {
        let meta = self
            .inner
            .import_segment(bytes.to_vec(), segment_id, level)
            .map_err(to_js_err)?;
        serde_json::to_string(&meta).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = compactAll)]
    pub fn compact_all(&mut self, tombstone_watermark: u64) -> Result<Option<String>, JsValue> {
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
        let rows = self
            .inner
            .scan_index(model, index_name, key_value, filter.as_ref())
            .map_err(to_js_err)?;
        Ok(rows_frame(&rows))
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

    /// AND full-text search over a `fullText` field across every layer.
    #[wasm_bindgen(js_name = searchFullText)]
    pub fn search_full_text(
        &self,
        model: &str,
        field_name: &str,
        query: &str,
        limit: Option<u32>,
        filter_json: Option<String>,
    ) -> Result<Vec<u8>, JsValue> {
        let filter = parse_filter(filter_json)?;
        let rows = self
            .inner
            .search_full_text(model, field_name, query, limit.map(|n| n as usize), filter.as_ref())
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
            .inner
            .purge_unauthorized_rows(&allowed)
            .map_err(to_js_err)?;
        serde_json::to_string(&affected).map_err(to_js_err)
    }

    /// Durably evict exact rows (`keysJson`: JSON `RowKey[]`); returns affected rows JSON.
    #[wasm_bindgen(js_name = evictRows)]
    pub fn evict_rows(&mut self, keys_json: &str) -> Result<String, JsValue> {
        let keys: Vec<RowKey> = serde_json::from_str(keys_json).map_err(to_js_err)?;
        let affected = self.inner.evict_rows(&keys).map_err(to_js_err)?;
        serde_json::to_string(&affected).map_err(to_js_err)
    }

    /// Clear all confirmed state and reset `headSeq` to 0; returns affected rows JSON.
    #[wasm_bindgen(js_name = resetConfirmedState)]
    pub fn reset_confirmed_state(&mut self) -> Result<String, JsValue> {
        let affected = self.inner.reset_confirmed_state().map_err(to_js_err)?;
        serde_json::to_string(&affected).map_err(to_js_err)
    }

    /// Pending optimistic mutations of the default overlay as JSON.
    #[wasm_bindgen(js_name = pendingMutations)]
    pub fn pending_mutations(&self) -> Result<String, JsValue> {
        serde_json::to_string(self.inner.pending_mutations()).map_err(to_js_err)
    }

    // -------------------------------------------------------------------------
    // Named overlays (lightweight forks / drafts / sandboxes over confirmed base)
    // -------------------------------------------------------------------------

    #[wasm_bindgen(js_name = createOverlay)]
    pub fn create_overlay(&mut self, name: &str, from_optimistic: bool) -> Result<(), JsValue> {
        self.inner
            .create_overlay(name, from_optimistic)
            .map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = listOverlays)]
    pub fn list_overlays(&self) -> Result<String, JsValue> {
        serde_json::to_string(&self.inner.list_overlays()).map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = discardOverlay)]
    pub fn discard_overlay(&mut self, name: &str) -> bool {
        self.inner.discard_overlay(name)
    }

    #[wasm_bindgen(js_name = applyLocalToOverlay)]
    pub fn apply_local_to_overlay(
        &mut self,
        name: &str,
        client_event_id: &str,
        op_json: &str,
    ) -> Result<String, JsValue> {
        let op: MutationOp = serde_json::from_str(op_json).map_err(to_js_err)?;
        let (pending, affected) = self
            .inner
            .apply_local_to_overlay(name, client_event_id, op)
            .map_err(to_js_err)?;
        serde_json::to_string(&serde_json::json!({
            "pending": pending,
            "affected": affected,
        }))
        .map_err(to_js_err)
    }

    #[wasm_bindgen(js_name = promoteOverlay)]
    pub fn promote_overlay(&mut self, name: &str) -> Result<String, JsValue> {
        let (pending, affected) = self.inner.promote_overlay(name).map_err(to_js_err)?;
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
        let rows = view
            .scan_index(model, index_name, key_value, filter.as_ref())
            .map_err(to_js_err)?;
        Ok(rows_frame(&rows))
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

    #[wasm_bindgen(js_name = markPartialLoaded)]
    pub fn mark_partial_loaded(&mut self, model: &str, index_name: &str, key_value: &str) -> u32 {
        self.inner.mark_partial_loaded(model, index_name, key_value)
    }

    #[wasm_bindgen(js_name = isPartialLoaded)]
    pub fn is_partial_loaded(&self, model: &str, index_name: &str, key_value: &str) -> bool {
        self.inner.is_partial_loaded(model, index_name, key_value)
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

/// Stateless range-read helper: verify CRC32, LZ4-decompress when the footer
/// entry is `compressed`, and decode one posting-list block range.
#[wasm_bindgen(js_name = decodePostingBlockBytes)]
pub fn decode_posting_block_bytes(
    block_bytes: &[u8],
    expected_crc32: u32,
    compressed: Option<bool>,
) -> Result<String, JsValue> {
    let entries = SegmentReader::decode_posting_block_checked(
        block_bytes,
        expected_crc32,
        compressed.unwrap_or(false),
    )
    .map_err(to_js_err)?;
    serde_json::to_string(&entries).map_err(to_js_err)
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

/// Stateless helper: query a posting-list index in a single segment blob.
#[wasm_bindgen(js_name = querySegmentIndex)]
pub fn query_segment_index(
    segment_bytes: &[u8],
    model: &str,
    index_name: &str,
    key_value: &str,
) -> Result<String, JsValue> {
    let store = MemoryObjectStore::new();
    store
        .put("seg", segment_bytes.to_vec())
        .map_err(to_js_err)?;
    let footer = SegmentReader::read_footer(&store, "seg").map_err(to_js_err)?;
    let pk = PostingKey::index(model, index_name, key_value);
    let keys = SegmentReader::scan_posting(&store, "seg", &footer, &pk).map_err(to_js_err)?;
    let mut rows = Vec::with_capacity(keys.len());
    for k in keys {
        if let Some(row) = SegmentReader::get(&store, "seg", &footer, &k).map_err(to_js_err)? {
            if !row.is_deleted() {
                rows.push((k, row));
            }
        }
    }
    serde_json::to_string(&rows).map_err(to_js_err)
}

/// Stateless helper: ordered range scan over one posting-list index in a
/// single segment blob, reading only overlapping posting blocks. Returns JSON
/// `[keyValue, RowKey][]`.
#[allow(clippy::too_many_arguments)]
#[wasm_bindgen(js_name = querySegmentIndexRange)]
pub fn query_segment_index_range(
    segment_bytes: &[u8],
    model: &str,
    index_name: &str,
    min_key: Option<String>,
    max_key: Option<String>,
    inclusive_min: bool,
    inclusive_max: bool,
    limit: Option<u32>,
    descending: bool,
) -> Result<String, JsValue> {
    let store = MemoryObjectStore::new();
    store
        .put("seg", segment_bytes.to_vec())
        .map_err(to_js_err)?;
    let footer = SegmentReader::read_footer(&store, "seg").map_err(to_js_err)?;
    let hits = SegmentReader::scan_posting_range(
        &store,
        "seg",
        &footer,
        model,
        index_name,
        min_key.as_deref(),
        max_key.as_deref(),
        inclusive_min,
        inclusive_max,
        limit.map(|n| n as usize),
        descending,
    )
    .map_err(to_js_err)?;
    serde_json::to_string(&hits).map_err(to_js_err)
}

/// Stateless helper: AND full-text search in a single segment blob. Returns
/// JSON `RowKey[]`.
#[wasm_bindgen(js_name = querySegmentFullText)]
pub fn query_segment_full_text(
    segment_bytes: &[u8],
    model: &str,
    field_name: &str,
    query: &str,
    limit: Option<u32>,
) -> Result<String, JsValue> {
    let store = MemoryObjectStore::new();
    store
        .put("seg", segment_bytes.to_vec())
        .map_err(to_js_err)?;
    let footer = SegmentReader::read_footer(&store, "seg").map_err(to_js_err)?;
    let keys = SegmentReader::search_full_text(
        &store,
        "seg",
        &footer,
        model,
        field_name,
        query,
        limit.map(|n| n as usize),
    )
    .map_err(to_js_err)?;
    serde_json::to_string(&keys).map_err(to_js_err)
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

/// Stateless helper: run declarative `MigrationIR[]` steps across `[RowKey, RowState]` pairs.
#[wasm_bindgen(js_name = migrateRowsJson)]
pub fn migrate_rows_json(
    rows_json: &str,
    from_version: u32,
    to_version: u32,
    migrations_json: &str,
) -> Result<String, JsValue> {
    let rows: Vec<(RowKey, RowState)> = serde_json::from_str(rows_json).map_err(to_js_err)?;
    let migrations: Vec<MigrationIR> = serde_json::from_str(migrations_json).map_err(to_js_err)?;
    let out = core_migrate_rows(rows, from_version, to_version, &migrations).map_err(to_js_err)?;
    serde_json::to_string(&out).map_err(to_js_err)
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
