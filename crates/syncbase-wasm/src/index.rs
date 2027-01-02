//! RFC 0003 Phase 4a: the server's search index for TypeScript hosts. Every
//! decision about index content and layout is made in `syncbase-core`
//! (`index::server`, `index::IndexMergeJob`, `query::index_exec`); these
//! exports only convert JSON and bytes. Byte ranges cross the boundary as a
//! JSON array of `{ key, offset, len }` plus a parallel array of
//! `Uint8Array`s.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use js_sys::{Array, Uint8Array};
use serde::Deserialize;
use syncbase_core::index::check::check_index;
use syncbase_core::index::server::{
    apply_update, consolidate, executor_manifest, index_after_job, index_after_reindex,
    index_job_due, job_merge_spec, pick_index_job, rebase_index, resolve_runs, runs_merge_spec,
    schema_fingerprints, ConsolidationRow, IndexCompactionOptions, IndexLevels, IndexRunBuilder,
    IndexUpdate, ServerIndex, Stats,
};
use syncbase_core::index::{IndexFileMeta, IndexMergeJob, IndexMergeSpec, IndexRun, MergeStep, RunJob};
use syncbase_core::{
    BlockRequest, FooterCache, HostTail, Manifest, MemoryObjectStore, ObjectStore,
    PartitionedExecution, PartitionedKind, PartitionedOutput, QueryLimits, QuerySpec, ReadCaches,
    RowKey, RowMergeJob, RowMergeSpec, RowMergeStep, RowState, SchemaDescriptor, SegmentFooter, SegmentMeta, Step,
    SyncFilter, TailRow,
};
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;

fn err(e: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&e.to_string())
}

fn parse<T: for<'de> Deserialize<'de>>(json: &str, what: &str) -> Result<T, JsValue> {
    serde_json::from_str(json).map_err(|e| JsValue::from_str(&format!("{what}: {e}")))
}

fn to_json(v: &impl serde::Serialize) -> Result<String, JsValue> {
    serde_json::to_string(v).map_err(err)
}

fn bytes_of(v: JsValue, what: &str) -> Result<Vec<u8>, JsValue> {
    v.dyn_into::<Uint8Array>()
        .map(|a| a.to_vec())
        .map_err(|_| JsValue::from_str(&format!("{what} is not a Uint8Array")))
}

/// `[{ key, offset, len }]` JSON plus the bytes of each, in order.
fn supplied(requests_json: &str, blobs: &Array) -> Result<Vec<(BlockRequest, Vec<u8>)>, JsValue> {
    if requests_json.trim().is_empty() {
        return Ok(Vec::new());
    }
    let reqs: Vec<BlockRequest> = parse(requests_json, "requests")?;
    if reqs.len() != blobs.length() as usize {
        return Err(JsValue::from_str("requests and blobs differ in length"));
    }
    reqs.into_iter()
        .enumerate()
        .map(|(i, r)| Ok((r, bytes_of(blobs.get(i as u32), "blob")?)))
        .collect()
}

fn arr(items: &[JsValue]) -> Array {
    items.iter().collect()
}

/// [`schema_fingerprints`]: JSON `{ [model]: fingerprint }`. One changes when the
/// model's indexed or full-text fields, declared indexes, analyzers or the
/// schema version change.
#[wasm_bindgen(js_name = indexSchemaFingerprints)]
pub fn index_schema_fingerprints(schema_json: &str, schema_version: u32) -> Result<String, JsValue> {
    let schema: SchemaDescriptor = parse(schema_json, "schema")?;
    to_json(&schema_fingerprints(&schema, schema_version))
}

/// One consolidation (RFC 0003 section 8.1). `rows_json` is
/// `[RowKey, RowState, oldRowState | null, oldDocId | null][]`: every row
/// written (system rows included) with its flushed version and the largest
/// id stored with it. Returns `[segmentBytes, indexFileBytes | undefined,
/// json]`, `json` = `{ update: IndexUpdate, docIds: (number | null)[] }`
/// (`docIds` per input row: the id its versions carry after this write).
#[wasm_bindgen(js_name = indexConsolidate)]
#[allow(clippy::too_many_arguments)]
pub fn index_consolidate(
    schema_json: &str,
    index_json: &str,
    rows_json: &str,
    segment_id: &str,
    index_file_id: &str,
    schema_version: u32,
    block_size: Option<usize>,
) -> Result<Array, JsValue> {
    let schema: SchemaDescriptor = parse(schema_json, "schema")?;
    let index: ServerIndex = parse(index_json, "index")?;
    type Wire = (RowKey, RowState, Option<RowState>, Option<u64>);
    let rows: Vec<Wire> = parse(rows_json, "rows")?;
    let rows = rows
        .into_iter()
        .map(|(key, row, old, old_id)| ConsolidationRow {
            key,
            row,
            old: old.map(|o| (o, old_id)),
        })
        .collect();
    let c = consolidate(
        &schema,
        &index,
        rows,
        segment_id,
        index_file_id,
        schema_version,
        block_size,
    )
    .map_err(err)?;
    let json = serde_json::json!({ "update": c.update, "docIds": c.doc_ids });
    Ok(arr(&[
        Uint8Array::from(c.segment.as_slice()).into(),
        c.index_file
            .map(|b| Uint8Array::from(b.as_slice()).into())
            .unwrap_or(JsValue::UNDEFINED),
        JsValue::from_str(&json.to_string()),
    ]))
}

/// [`apply_update`]: the index a consolidation's swap writes over `current`.
#[wasm_bindgen(js_name = indexApplyUpdate)]
pub fn index_apply_update(current_json: &str, update_json: &str) -> Result<String, JsValue> {
    let current: ServerIndex = parse(current_json, "index")?;
    let update: IndexUpdate = parse(update_json, "update")?;
    to_json(&apply_update(&current, &update).map_err(err)?)
}

/// The levels object JSON (`null` or empty when `index.levels` is null).
fn levels_of(levels_json: &str) -> Result<Option<IndexLevels>, JsValue> {
    if levels_json.trim().is_empty() {
        return Ok(None);
    }
    parse(levels_json, "levels")
}

/// [`pick_index_job`]: JSON `RunJob` or `null`. `levels_json` is the object
/// `index.levels` names, or `null`.
#[wasm_bindgen(js_name = indexPickJob)]
pub fn index_pick_job(
    index_json: &str,
    levels_json: &str,
    options_json: &str,
) -> Result<String, JsValue> {
    let index: ServerIndex = parse(index_json, "index")?;
    let levels = levels_of(levels_json)?;
    let opts: IndexCompactionOptions = parse(options_json, "options")?;
    to_json(&pick_index_job(&index, levels.as_ref(), &opts).map_err(err)?)
}

/// [`index_job_due`]: whether a step is due, from `manifest.json` alone.
#[wasm_bindgen(js_name = indexJobDue)]
pub fn index_job_due_js(index_json: &str, options_json: &str) -> Result<bool, JsValue> {
    let index: ServerIndex = parse(index_json, "index")?;
    let opts: IndexCompactionOptions = parse(options_json, "options")?;
    Ok(index_job_due(&index, &opts))
}

/// [`job_merge_spec`]: the merge spec of a job over the index's runs.
#[wasm_bindgen(js_name = indexJobMergeSpec)]
#[allow(clippy::too_many_arguments)]
pub fn index_job_merge_spec(
    job_json: &str,
    index_json: &str,
    levels_json: &str,
    schema_json: &str,
    id_prefix: &str,
    max_file_bytes: f64,
    read_ahead_bytes: Option<f64>,
) -> Result<String, JsValue> {
    let job: RunJob = parse(job_json, "job")?;
    let index: ServerIndex = parse(index_json, "index")?;
    let levels = levels_of(levels_json)?;
    let runs = resolve_runs(&index, levels.as_ref()).map_err(err)?;
    let schema: SchemaDescriptor = parse(schema_json, "schema")?;
    to_json(&job_merge_spec(
        &job,
        &runs,
        &schema,
        id_prefix,
        max_file_bytes as u64,
        read_ahead_bytes.map(|r| r as u64),
    ))
}

/// The merge spec joining reindex runs (`chains_json`: `IndexFileMeta[][]`).
#[wasm_bindgen(js_name = indexRunsMergeSpec)]
pub fn index_runs_merge_spec(
    chains_json: &str,
    schema_json: &str,
    id_prefix: &str,
    max_file_bytes: f64,
    read_ahead_bytes: Option<f64>,
) -> Result<String, JsValue> {
    let chains: Vec<Vec<IndexFileMeta>> = parse(chains_json, "chains")?;
    let schema: SchemaDescriptor = parse(schema_json, "schema")?;
    to_json(&runs_merge_spec(
        &chains,
        &schema,
        id_prefix,
        max_file_bytes as u64,
        read_ahead_bytes.map(|r| r as u64),
    ))
}

/// [`index_after_job`]: `{ runs, levels }` after a job wrote `outputs`.
#[wasm_bindgen(js_name = indexAfterJob)]
pub fn index_after_job_js(
    index_json: &str,
    levels_json: &str,
    job_json: &str,
    outputs_json: &str,
) -> Result<String, JsValue> {
    let index: ServerIndex = parse(index_json, "index")?;
    let levels = levels_of(levels_json)?;
    let job: RunJob = parse(job_json, "job")?;
    let outputs: Vec<IndexFileMeta> = parse(outputs_json, "outputs")?;
    to_json(&index_after_job(&index, levels.as_ref(), &job, outputs).map_err(err)?)
}

/// [`index_after_reindex`]: `{ runs, levels }` of a reindex's outputs.
#[wasm_bindgen(js_name = indexAfterReindex)]
pub fn index_after_reindex_js(index_json: &str, outputs_json: &str) -> Result<String, JsValue> {
    let index: ServerIndex = parse(index_json, "index")?;
    let outputs: Vec<IndexFileMeta> = parse(outputs_json, "outputs")?;
    to_json(&index_after_reindex(&index, outputs))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReindexResult {
    stats: Stats,
    next_doc_id: BTreeMap<String, u64>,
    schemas: BTreeMap<String, String>,
}

/// [`rebase_index`]: JSON `ServerIndex`, or `null` when `current` changed
/// other than by gaining runs from consolidation (the job must be aborted).
/// `runs_json` is the `runs` of `indexAfterJob` / `indexAfterReindex`,
/// `replaced_json` the ids of the runs the step read as inputs.
/// `reindex_json` (`{ stats, nextDocId, schemas }`) marks a reindex.
#[wasm_bindgen(js_name = indexRebase)]
pub fn index_rebase(
    base_json: &str,
    current_json: &str,
    runs_json: &str,
    replaced_json: &str,
    new_levels: Option<String>,
    reindex_json: Option<String>,
) -> Result<String, JsValue> {
    let base: ServerIndex = parse(base_json, "base")?;
    let current: ServerIndex = parse(current_json, "current")?;
    let runs: Vec<IndexRun> = parse(runs_json, "runs")?;
    let replaced: BTreeSet<String> = parse(replaced_json, "replaced")?;
    let reindex: Option<ReindexResult> = match reindex_json {
        Some(j) if !j.is_empty() => Some(parse(&j, "reindex")?),
        _ => None,
    };
    let next = rebase_index(
        &base,
        &current,
        &runs,
        &replaced,
        new_levels,
        reindex
            .as_ref()
            .map(|r| (&r.stats, &r.next_doc_id, &r.schemas)),
    )
    .map_err(err)?;
    to_json(&next)
}

/// [`executor_manifest`]: the engine manifest `WasmIndexExecution` and
/// `checkIndexInvariants` read. `segments_json` is every row segment
/// (`SegmentMeta[]`), `levels_json` the object `index.levels` names (or
/// `null`).
#[wasm_bindgen(js_name = indexExecutorManifest)]
pub fn index_executor_manifest(
    segments_json: &str,
    index_json: &str,
    levels_json: &str,
    flushed_seq: f64,
    schema_version: u32,
) -> Result<String, JsValue> {
    let segments: Vec<SegmentMeta> = parse(segments_json, "segments")?;
    let index: ServerIndex = parse(index_json, "index")?;
    let levels = levels_of(levels_json)?;
    to_json(
        &executor_manifest(
            segments,
            &index,
            levels.as_ref(),
            flushed_seq as u64,
            schema_version,
        )
        .map_err(err)?,
    )
}

/// Diagnostics: check every index invariant over whole objects (`keys[i]`
/// holds `blobs[i]`; keys are segment ids and `index/<id>.sbidx`). Returns
/// the JSON report, throws the first violation.
#[wasm_bindgen(js_name = checkIndexInvariants)]
pub fn check_index_invariants(
    schema_json: &str,
    manifest_json: &str,
    exact: bool,
    keys_json: &str,
    blobs: Array,
) -> Result<String, JsValue> {
    let schema: SchemaDescriptor = parse(schema_json, "schema")?;
    let manifest: Manifest = parse(manifest_json, "manifest")?;
    let keys: Vec<String> = parse(keys_json, "keys")?;
    if keys.len() != blobs.length() as usize {
        return Err(JsValue::from_str("keys and blobs differ in length"));
    }
    let store = MemoryObjectStore::new();
    for (i, k) in keys.iter().enumerate() {
        store
            .put(k, bytes_of(blobs.get(i as u32), "blob")?)
            .map_err(err)?;
    }
    let report = check_index(&store, &manifest, &schema, exact).map_err(err)?;
    to_json(&report)
}

/// Trailers and footers of immutable index files and segments, shared by
/// the executions and merges of one storage root. Never stale.
#[wasm_bindgen]
#[derive(Default)]
pub struct WasmFooterCache {
    inner: FooterCache,
    /// Budget of segment footers in approximate decoded bytes (0: none).
    segment_bytes: usize,
    /// When each segment footer was last used.
    used: HashMap<String, u64>,
    tick: u64,
}

/// Approximate decoded size of a segment footer: an entry per data block
/// with two row keys (four strings), measured at about 280 bytes each.
fn segment_footer_weight(f: &SegmentFooter) -> usize {
    4096 + 280 * f.data_blocks.len()
}

#[wasm_bindgen]
impl WasmFooterCache {
    /// `segment_footer_bytes`: keep at most about this many decoded bytes of
    /// segment footers, dropping the ones used longest ago (absent or 0:
    /// keep all). A segment footer lists every data block of its segment, so
    /// a store with small blocks has large ones: megabytes each, where a
    /// Worker isolate has 128 MB. Index footers are always kept: every query
    /// of a model reads all of them.
    #[wasm_bindgen(constructor)]
    pub fn new(segment_footer_bytes: Option<usize>) -> WasmFooterCache {
        WasmFooterCache {
            segment_bytes: segment_footer_bytes.unwrap_or(0),
            ..WasmFooterCache::default()
        }
    }

    /// Objects with a cached footer.
    pub fn size(&self) -> usize {
        self.inner.index.len() + self.inner.segments.len()
    }

    pub fn clear(&mut self) {
        self.inner = FooterCache::default();
        self.used.clear();
    }

    /// Drop entries of objects not in `live_keys_json` (objects no manifest
    /// names any more).
    pub fn retain(&mut self, live_keys_json: &str) -> Result<(), JsValue> {
        let live: BTreeSet<String> = parse(live_keys_json, "keys")?;
        self.inner.index.retain(|k, _| live.contains(k));
        self.inner.segments.retain(|k, _| live.contains(k));
        self.used.retain(|k, _| live.contains(k));
        Ok(())
    }
}

impl WasmFooterCache {
    /// Keep the footers of `other`; of its segment footers only those `used`
    /// names (all without it). An execution's cache starts as a copy of this
    /// one, so taking back what it did not use would undo what was dropped
    /// while it ran.
    fn absorb(&mut self, other: &FooterCache, used: Option<&mut dyn Iterator<Item = &str>>) {
        self.tick += 1;
        let used: Option<BTreeSet<&str>> = used.map(|u| u.collect());
        for (k, v) in &other.index {
            self.inner
                .index
                .entry(k.clone())
                .or_insert_with(|| v.clone());
        }
        for (k, v) in &other.segments {
            if used.as_ref().is_some_and(|u| !u.contains(k.as_str())) {
                continue;
            }
            self.inner.segments.entry(k.clone()).or_insert_with(|| v.clone());
            self.used.insert(k.clone(), self.tick);
        }
        self.evict();
    }

    /// Drop the segment footers used longest ago until the rest fit.
    fn evict(&mut self) {
        if self.segment_bytes == 0 {
            return;
        }
        let mut bytes: usize = self.inner.segments.values().map(|f| segment_footer_weight(f)).sum();
        if bytes <= self.segment_bytes {
            return;
        }
        let mut oldest: Vec<(u64, String)> = self
            .inner
            .segments
            .keys()
            .map(|k| (self.used.get(k).copied().unwrap_or(0), k.clone()))
            .collect();
        oldest.sort_unstable();
        for (tick, k) in oldest {
            // What the last execution used stays, whatever the budget.
            if bytes <= self.segment_bytes || tick == self.tick {
                break;
            }
            if let Some(f) = self.inner.segments.remove(&k) {
                bytes -= segment_footer_weight(&f);
            }
            self.used.remove(&k);
        }
    }
}

/// Decoded index blocks, posting lists, row ids and data blocks of immutable
/// index files and segments, kept across the executions of a host (the
/// server query path): a query whose lists are here asks for no bytes and
/// decodes nothing. One instance serves every storage root, each under the
/// namespace `addPartitionCached` names, within one budget. Never stale.
#[wasm_bindgen]
pub struct WasmReadCaches {
    inner: std::sync::Arc<ReadCaches>,
}

#[wasm_bindgen]
impl WasmReadCaches {
    /// `budget_bytes` bounds what is kept ([`ReadCaches::pooled`]): up to a
    /// quarter each for decoded index blocks and posting lists, the rest for
    /// decoded data blocks (least recently used out first).
    #[wasm_bindgen(constructor)]
    pub fn new(budget_bytes: f64) -> WasmReadCaches {
        let budget = if budget_bytes.is_finite() && budget_bytes > 0.0 {
            budget_bytes as usize
        } else {
            0
        };
        WasmReadCaches {
            inner: std::sync::Arc::new(ReadCaches::pooled(budget)),
        }
    }
}

/// An engine manifest (`indexExecutorManifest` JSON) parsed once, for every
/// execution over one version of a storage root's manifest.
#[wasm_bindgen]
pub struct WasmExecutorManifest {
    inner: Manifest,
}

#[wasm_bindgen]
impl WasmExecutorManifest {
    #[wasm_bindgen(constructor)]
    pub fn new(manifest_json: &str) -> Result<WasmExecutorManifest, JsValue> {
        Ok(WasmExecutorManifest {
            inner: parse(manifest_json, "manifest")?,
        })
    }
}

/// The unflushed rows of one model in one storage root, indexed for queries
/// and kept between them: `update` with the rows as they are now indexes
/// only the ones that changed, and an execution reads the rows as they were
/// when it was given the tail. Bound to the schema it was made with.
#[wasm_bindgen]
pub struct WasmTail {
    schema: SchemaDescriptor,
    inner: HostTail,
}

#[wasm_bindgen]
impl WasmTail {
    #[wasm_bindgen(constructor)]
    pub fn new(schema_json: &str, model: &str) -> Result<WasmTail, JsValue> {
        let schema: SchemaDescriptor = parse(schema_json, "schema")?;
        let inner = HostTail::new(&schema, model, Vec::new());
        Ok(WasmTail { schema, inner })
    }

    /// Hold exactly the rows of `tail_json` (`TailRow[]`, as `addPartition`
    /// takes them; empty for none).
    pub fn update(&mut self, tail_json: &str) -> Result<(), JsValue> {
        let rows: Vec<TailRow> = if tail_json.trim().is_empty() {
            Vec::new()
        } else {
            parse(tail_json, "tail")?
        };
        self.inner.update(&self.schema, rows);
        Ok(())
    }

    /// Change only the rows named: `removed_json` (`RowKey[]`; empty for
    /// none) leave, then `upserts_json` (`TailRow[]`) are added or replace
    /// the rows of their keys. `update` with every row held afterwards
    /// would hold the same.
    pub fn apply(&mut self, upserts_json: &str, removed_json: &str) -> Result<(), JsValue> {
        let upserts: Vec<TailRow> = if upserts_json.trim().is_empty() {
            Vec::new()
        } else {
            parse(upserts_json, "upserts")?
        };
        let removed: Vec<RowKey> = if removed_json.trim().is_empty() {
            Vec::new()
        } else {
            parse(removed_json, "removed")?
        };
        self.inner.apply(&self.schema, upserts, &removed);
        Ok(())
    }
}

/// A resumable index merge (`IndexMergeSpec` JSON). `step` returns
/// `["need", requestsJson]`, `["output", metaJson, bytes]` (upload, then
/// `step` with nothing) or `["done", statsJson]`.
#[wasm_bindgen]
pub struct WasmIndexMerge {
    job: IndexMergeJob,
}

#[wasm_bindgen]
impl WasmIndexMerge {
    #[wasm_bindgen(constructor)]
    pub fn new(spec_json: &str, cache: &WasmFooterCache) -> Result<WasmIndexMerge, JsValue> {
        let spec: IndexMergeSpec = parse(spec_json, "spec")?;
        Ok(WasmIndexMerge {
            job: IndexMergeJob::new(spec, &cache.inner).map_err(err)?,
        })
    }

    pub fn step(&mut self, requests_json: &str, blobs: Array) -> Result<Array, JsValue> {
        let supplied = supplied(requests_json, &blobs)?;
        Ok(match self.job.step(supplied).map_err(err)? {
            MergeStep::Need(reqs) => arr(&["need".into(), to_json(&reqs)?.into()]),
            MergeStep::Output(bytes, meta) => arr(&[
                "output".into(),
                to_json(&meta)?.into(),
                Uint8Array::from(bytes.as_slice()).into(),
            ]),
            MergeStep::Done(stats) => {
                let s = serde_json::json!({
                    "framesCopied": stats.frames_copied,
                    "framesDecoded": stats.frames_decoded,
                    "postingsDropped": stats.postings_dropped,
                    "filesWritten": stats.files_written,
                });
                arr(&["done".into(), s.to_string().into()])
            }
        })
    }

    /// `{ rounds, requests, bytes, peakBlockBytes, deletedIds }`.
    #[wasm_bindgen(js_name = ioJson)]
    pub fn io_json(&self) -> Result<String, JsValue> {
        let io = self.job.io();
        Ok(serde_json::json!({
            "rounds": io.rounds,
            "requests": io.requests,
            "bytes": io.bytes,
            "peakBlockBytes": io.peak_block_bytes,
            "deletedIds": self.job.deleted_count(),
        })
        .to_string())
    }

    /// Keep the footers this merge read in `cache`.
    #[wasm_bindgen(js_name = absorbInto)]
    pub fn absorb_into(&self, cache: &mut WasmFooterCache) {
        cache.absorb(self.job.footer_cache(), None);
    }
}

/// A resumable, streaming row merge (`RowMergeSpec` JSON). `step` returns
/// `["need", requestsJson]`, `["output", metaJson, bytes]` (upload, then
/// `step` with nothing) or `["done", statsJson]`. With `hostFolds` in the
/// spec, a row with CRDT updates comes as `["fold", keyJson, rowJson]`: the
/// next `step` takes the row as the host folded it, or nothing when it stays
/// as it is.
#[wasm_bindgen]
pub struct WasmRowMerge {
    job: RowMergeJob,
    folding: bool,
}

#[wasm_bindgen]
impl WasmRowMerge {
    #[wasm_bindgen(constructor)]
    pub fn new(spec_json: &str) -> Result<WasmRowMerge, JsValue> {
        let spec: RowMergeSpec = parse(spec_json, "spec")?;
        Ok(WasmRowMerge {
            job: RowMergeJob::new(spec).map_err(err)?,
            folding: false,
        })
    }

    pub fn step(&mut self, requests_json: &str, blobs: Array) -> Result<Array, JsValue> {
        let supplied = if std::mem::take(&mut self.folding) {
            if !requests_json.trim().is_empty() {
                self.job.fold(parse(requests_json, "row")?).map_err(err)?;
            }
            Vec::new()
        } else {
            supplied(requests_json, &blobs)?
        };
        Ok(match self.job.step(supplied).map_err(err)? {
            RowMergeStep::Need(reqs) => arr(&["need".into(), to_json(&reqs)?.into()]),
            RowMergeStep::Fold(key, row) => {
                self.folding = true;
                arr(&["fold".into(), to_json(&key)?.into(), to_json(&row)?.into()])
            }
            RowMergeStep::Output(bytes, meta) => arr(&[
                "output".into(),
                to_json(&meta)?.into(),
                Uint8Array::from(bytes.as_slice()).into(),
            ]),
            RowMergeStep::Done(stats) => arr(&["done".into(), to_json(&stats)?.into()]),
        })
    }

    /// `{ rounds, requests, bytes, peakWindowBytes }`.
    #[wasm_bindgen(js_name = ioJson)]
    pub fn io_json(&self) -> Result<String, JsValue> {
        to_json(&self.job.io())
    }
}

/// Sorted runs of a reindex (RFC 0003 section 8.3).
#[wasm_bindgen]
pub struct WasmIndexRunBuilder {
    inner: IndexRunBuilder,
}

#[wasm_bindgen]
impl WasmIndexRunBuilder {
    #[wasm_bindgen(constructor)]
    pub fn new(
        schema_json: &str,
        budget_bytes: Option<f64>,
    ) -> Result<WasmIndexRunBuilder, JsValue> {
        let schema: SchemaDescriptor = parse(schema_json, "schema")?;
        Ok(WasmIndexRunBuilder {
            inner: IndexRunBuilder::new(schema, budget_bytes.map(|b| b as usize)),
        })
    }

    /// Add flushed rows: `[RowKey, RowState, docId | null][]`.
    pub fn add(&mut self, rows_json: &str) -> Result<(), JsValue> {
        let rows: Vec<(RowKey, RowState, Option<u64>)> = parse(rows_json, "rows")?;
        for (k, r, id) in &rows {
            self.inner.add(k, r, *id).map_err(err)?;
        }
        Ok(())
    }

    #[wasm_bindgen(js_name = isFull)]
    pub fn is_full(&self) -> bool {
        self.inner.is_full()
    }

    /// `[metaJson, bytes]`, or `undefined` when nothing is buffered.
    #[wasm_bindgen(js_name = takeRun)]
    pub fn take_run(&mut self, id: &str) -> Result<JsValue, JsValue> {
        Ok(match self.inner.take_run(id).map_err(err)? {
            Some((bytes, meta)) => arr(&[
                to_json(&meta)?.into(),
                Uint8Array::from(bytes.as_slice()).into(),
            ])
            .into(),
            None => JsValue::UNDEFINED,
        })
    }

    /// `{ stats, nextDocId, docs, runs }`.
    #[wasm_bindgen(js_name = resultJson)]
    pub fn result_json(&self) -> Result<String, JsValue> {
        Ok(serde_json::json!({
            "stats": self.inner.stats(),
            "nextDocId": self.inner.next_doc_id(),
            "docs": self.inner.docs,
            "runs": self.inner.runs,
        })
        .to_string())
    }
}

/// A resumable index query, count or aggregate (RFC 0003 section 9.1)
/// over one or more partitions (storage roots) of a workspace: construct,
/// `addPartition` for each (a workspace without partitions is one), then
/// `step` until done. Requested keys are `"<i>:<key>"`, `i` the position of
/// the partition in `addPartition` order and `key` a segment id or
/// `index/<id>.sbidx` under that partition's root. `step` returns
/// `["need", requestsJson]` or `["done", resultJson]` (a `QueryResult`,
/// `AggregateResult` or count, the wire shapes of the other query exports).
#[wasm_bindgen]
pub struct WasmIndexExecution {
    exec: PartitionedExecution<'static>,
    /// Set by `setClientJson` / `setClientWire`: the body the execution
    /// finishes with and the `headSeq` it names.
    client: Option<(ClientBody, f64)>,
}

#[derive(Clone, Copy)]
enum ClientBody {
    Json,
    Wire,
}

#[wasm_bindgen]
impl WasmIndexExecution {
    /// `kind`: `"query"`, `"aggregate"` or `"count"`; `limits_json`
    /// defaults to `QueryLimits::default()`.
    #[wasm_bindgen(constructor)]
    pub fn new(
        kind: &str,
        schema_json: &str,
        spec_json: &str,
        sync_filter_json: Option<String>,
        limits_json: Option<String>,
    ) -> Result<WasmIndexExecution, JsValue> {
        let schema: SchemaDescriptor = parse(schema_json, "schema")?;
        let spec: QuerySpec = parse(spec_json, "spec")?;
        let filter: Option<SyncFilter> = match sync_filter_json {
            Some(s) if !s.is_empty() => Some(parse(&s, "syncFilter")?),
            _ => None,
        };
        let limits: QueryLimits = match limits_json {
            Some(s) if !s.is_empty() => parse(&s, "limits")?,
            _ => QueryLimits::default(),
        };
        let kind = match kind {
            "query" => PartitionedKind::Query,
            "aggregate" => PartitionedKind::Aggregate,
            "count" => PartitionedKind::Count,
            other => {
                return Err(JsValue::from_str(&format!(
                    "unknown execution kind '{other}'"
                )))
            }
        };
        let exec = PartitionedExecution::new(kind, &schema, spec, filter, &limits).map_err(err)?;
        Ok(WasmIndexExecution { exec, client: None })
    }

    /// Add a partition: `manifest_json` from `indexExecutorManifest`,
    /// `tail_json` its unflushed rows (`TailRow[]`: `{ key, row,
    /// flushedDocId, flushedLens }`), `cache` the footer cache of its root.
    #[wasm_bindgen(js_name = addPartition)]
    pub fn add_partition(
        &mut self,
        id: &str,
        manifest_json: &str,
        tail_json: &str,
        cache: &WasmFooterCache,
    ) -> Result<(), JsValue> {
        let manifest: Manifest = parse(manifest_json, "manifest")?;
        let rows: Vec<TailRow> = if tail_json.trim().is_empty() {
            Vec::new()
        } else {
            parse(tail_json, "tail")?
        };
        self.exec
            .add_partition(id, &manifest, rows, &cache.inner)
            .map_err(err)
    }

    /// `addPartition` for a host that keeps what it read: `manifest` parsed
    /// once per manifest version, and `shared` (decoded blocks and lists)
    /// under `namespace`, which names the partition's storage root: object
    /// keys are unique within a root only.
    #[wasm_bindgen(js_name = addPartitionCached)]
    pub fn add_partition_cached(
        &mut self,
        id: &str,
        manifest: &WasmExecutorManifest,
        tail_json: &str,
        cache: &WasmFooterCache,
        shared: &WasmReadCaches,
        namespace: &str,
    ) -> Result<(), JsValue> {
        let manifest = &manifest.inner;
        let rows: Vec<TailRow> = if tail_json.trim().is_empty() {
            Vec::new()
        } else {
            parse(tail_json, "tail")?
        };
        self.exec
            .add_partition_cached(
                id,
                manifest,
                rows,
                &cache.inner,
                Some((shared.inner.clone(), namespace.to_string())),
            )
            .map_err(err)
    }

    /// `addPartitionCached` with the partition's unflushed rows in `tail`,
    /// the `WasmTail` of the queried model the host keeps for this root.
    #[wasm_bindgen(js_name = addPartitionTail)]
    pub fn add_partition_tail(
        &mut self,
        id: &str,
        manifest: &WasmExecutorManifest,
        tail: &WasmTail,
        cache: &WasmFooterCache,
        shared: &WasmReadCaches,
        namespace: &str,
    ) -> Result<(), JsValue> {
        self.exec
            .add_partition_with_tail(
                id,
                &manifest.inner,
                &tail.inner,
                &cache.inner,
                Some((shared.inner.clone(), namespace.to_string())),
            )
            .map_err(err)
    }

    pub fn step(&mut self, requests_json: &str, blobs: Array) -> Result<Array, JsValue> {
        let supplied = supplied(requests_json, &blobs)?;
        Ok(match self.exec.step(supplied).map_err(err)? {
            Step::Need(reqs) => arr(&["need".into(), to_json(&reqs)?.into()]),
            Step::Done(out) => {
                use crate::{client_json, client_wire};
                let done: JsValue = match (out, self.client) {
                    (PartitionedOutput::Query(q), Some((ClientBody::Json, h))) => client_json::query_result(&q, h).into(),
                    (PartitionedOutput::Aggregate(a), Some((ClientBody::Json, h))) => {
                        client_json::aggregate_result(&a, h).into()
                    }
                    (PartitionedOutput::Query(q), Some((ClientBody::Wire, h))) => {
                        Uint8Array::from(client_wire::query_result(&q, h).as_slice()).into()
                    }
                    (PartitionedOutput::Aggregate(a), Some((ClientBody::Wire, h))) => {
                        Uint8Array::from(client_wire::aggregate_result(&a, h).as_slice()).into()
                    }
                    (PartitionedOutput::Query(q), None) => to_json(&q)?.into(),
                    (PartitionedOutput::Aggregate(a), None) => to_json(&a)?.into(),
                    (PartitionedOutput::Count(n), _) => to_json(&n)?.into(),
                };
                arr(&["done".into(), done])
            }
        })
    }

    /// Finish a query or aggregate with the JSON text of its HTTP response
    /// instead of the wire result: `{ ...fromWireQueryResult(result),
    /// headSeq }` (or `fromWireAggregateResult`) exactly as `JSON.stringify`
    /// writes it, bytes as `{"__u8":[...]}`. A count stays a number.
    #[wasm_bindgen(js_name = setClientJson)]
    pub fn set_client_json(&mut self, head_seq: f64) {
        self.client = Some((ClientBody::Json, head_seq));
    }

    /// `setClientJson` with the `SBW1` bytes of the response
    /// (`encodeWire` of the same object, a `Uint8Array`) instead.
    #[wasm_bindgen(js_name = setClientWire)]
    pub fn set_client_wire(&mut self, head_seq: f64) {
        self.client = Some((ClientBody::Wire, head_seq));
    }

    /// `IndexExplain` JSON plus its rendered `text`: dry before the first
    /// step, with the I/O counters once done.
    #[wasm_bindgen(js_name = explainJson)]
    pub fn explain_json(&self) -> Result<String, JsValue> {
        let e = self.exec.explain();
        let mut json = serde_json::to_value(&e).map_err(err)?;
        json["text"] = serde_json::Value::String(e.format_text());
        Ok(json.to_string())
    }

    /// Keep the footers partition `i` read in `cache` (its root's).
    #[wasm_bindgen(js_name = absorbInto)]
    pub fn absorb_into(&self, i: usize, cache: &mut WasmFooterCache) {
        if let Some(f) = self.exec.footer_cache(i) {
            cache.absorb(f, Some(&mut self.exec.footers_used(i)));
        }
    }
}
