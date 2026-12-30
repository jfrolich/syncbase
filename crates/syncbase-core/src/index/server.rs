//! The server's search index (RFC 0003 Phase 4a): the `index` part of
//! `manifest.json` v3, consolidation, compaction over tiered sorted runs
//! (the policy of [`super::runs`], shared with the engine), reindex runs,
//! and the engine [`Manifest`] the resumable executor reads.
//!
//! Everything that decides index content or layout lives here; the host
//! (`@syncbase/runtime`, through `syncbase-wasm`) only moves bytes: it reads
//! rows and ranges, uploads what these functions return, and CAS-swaps the
//! manifest with the [`ServerIndex`] they compute.
//!
//! - Consolidation ([`consolidate`]) applies the document id rule of section
//!   8.1 to every row it writes, against the row's flushed version and id,
//!   and returns the L0 row segment (ids stored with the rows), the L0 index
//!   file and an [`IndexUpdate`] that [`apply_update`] folds into whatever
//!   index the swap finds (only compaction can have changed it, and
//!   compaction keeps ids and statistics).
//! - Index files form sorted runs ([`super::runs`]). `manifest.json` lists
//!   every run's summary (tier, document ranges, document and superseded
//!   counts), and the files of the runs consolidation wrote; the files of
//!   runs written by compaction are in an immutable `manifests/` object
//!   ([`IndexLevels`]), so `manifest.json` does not grow with the data.
//!   [`pick_index_job`] picks a step, its merge runs as an
//!   [`super::IndexMergeJob`], [`index_after_job`] lays out the result and
//!   [`rebase_index`] makes its swap.
//! - A reindex ([`IndexRunBuilder`], section 8.3) streams every flushed row
//!   with its stored id into sorted runs, which an interleaving merge joins.
//!   It keeps ids, so consolidations that land meanwhile stay valid.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::docset64::DocSet64;
use super::file::{IndexFileBuilder, IndexFileMeta, DEFAULT_INDEX_FILE_BYTES};
use super::runs::{
    add_dead, pick_run_job, rebuild_tier, run_files, runs_after_job, IndexRun, RunJob,
    INDEX_FAN_IN,
};
use super::frame::Posting;
use super::maintain::{schema_analyzers, DocChanges, DocEntries, ANALYZER_ID};
use super::merge_job::{IndexMergeSpec, MergeFile, DEFAULT_MERGE_READ_AHEAD_BYTES};
use crate::error::{Error, Result};
use crate::manifest::{FieldStats, IndexManifest, Manifest, SegmentMeta};
use crate::schema::{ModelSchema, SchemaDescriptor};
use crate::segment::{PostingKey, SegmentBuilder};
use crate::value::{RowKey, RowState};

pub type Stats = BTreeMap<String, BTreeMap<String, FieldStats>>;
/// Signed change of `{ docs, tokens }` per model and full-text field.
pub type StatsDelta = BTreeMap<String, BTreeMap<String, [i64; 2]>>;

/// Per model and writer's fingerprint ([`schema_fingerprints`], empty for a
/// schema without the model): writes to the model since its index was last
/// built. The index of a model with documents answers for a schema when that
/// schema's fingerprint is the only one here; else the server reindexes.
/// Counted, so that a reindex can tell which writes landed while it ran.
pub type IndexedFor = BTreeMap<String, BTreeMap<String, u64>>;

/// A fingerprint per model ([`schema_fingerprints`]).
pub type Fingerprints = BTreeMap<String, String>;

/// The `index` part of `manifest.json` v3 (RFC 0003 section 7).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerIndex {
    /// Every run, oldest first. Runs written by consolidation carry their
    /// (single) file; the files of the others are in `levels`.
    #[serde(default)]
    pub runs: Vec<IndexRun>,
    /// Object key of the immutable `manifests/` object listing the files of
    /// every run written by compaction ([`IndexLevels`]), or `null`.
    #[serde(default)]
    pub levels: Option<String>,
    #[serde(default)]
    pub next_doc_id: BTreeMap<String, u64>,
    #[serde(default)]
    pub stats: Stats,
    /// What the documents of each model were indexed for.
    #[serde(default)]
    pub schemas: IndexedFor,
}

/// Contents of the immutable `manifests/idx-<id>.json` object named by
/// [`ServerIndex::levels`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexLevels {
    /// [`INDEX_LEVELS_FORMAT`].
    pub format_version: u32,
    /// `"index"`.
    #[serde(default)]
    pub kind: String,
    /// Files (in key order) of every run whose files `manifest.json` omits,
    /// by run id.
    pub runs: BTreeMap<String, Vec<IndexFileMeta>>,
}

pub const INDEX_LEVELS_FORMAT: u32 = 2;

/// Every run of `index` with its files: inline ones as listed, the others
/// from `levels` (the object `index.levels` names; `None` when it is null).
pub fn resolve_runs(index: &ServerIndex, levels: Option<&IndexLevels>) -> Result<Vec<IndexRun>> {
    index
        .runs
        .iter()
        .map(|r| {
            if !r.files.is_empty() {
                return Ok(r.clone());
            }
            let files = levels.and_then(|l| l.runs.get(&r.id)).ok_or_else(|| {
                Error::Validation(format!(
                    "index run {} has no files in the manifest or the levels object {:?}",
                    r.id, index.levels
                ))
            })?;
            Ok(IndexRun {
                files: files.clone(),
                ..r.clone()
            })
        })
        .collect()
}

/// Models starting with this prefix are server-internal (`__sb_dedup`) and
/// have no documents.
pub const SYSTEM_MODEL_PREFIX: &str = "__sb_";

/// Per model, a fingerprint of everything in `schema` that decides its index
/// entries (indexed, full-text fields and their analyzer, declared indexes)
/// plus `schema_version`, whose migrations may rewrite indexed values.
pub fn schema_fingerprints(schema: &SchemaDescriptor, schema_version: u32) -> Fingerprints {
    let of = |m: &ModelSchema| {
        // The index file version names which lists an index keeps: a store
        // built by another one is built again.
        let mut canon = format!("v{schema_version};k{};", super::file::INDEX_VERSION);
        let mut fields: Vec<_> = m
            .fields
            .iter()
            .filter(|f| f.indexed || f.full_text)
            .collect();
        fields.sort_by(|a, b| a.name.cmp(&b.name));
        for f in fields {
            canon.push_str(&format!(
                "f:{}:{}:{};",
                f.name,
                u8::from(f.indexed),
                if f.full_text { ANALYZER_ID } else { "" }
            ));
        }
        let mut idx: Vec<_> = m.indexes.iter().collect();
        idx.sort_by(|a, b| a.name.cmp(&b.name));
        for i in idx {
            canon.push_str(&format!("i:{}:{};", i.name, i.fields.join(",")));
        }
        // FNV-1a 64.
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for b in canon.as_bytes() {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        format!("v{schema_version}-{h:016x}")
    };
    schema.models.iter().map(|(name, m)| (name.clone(), of(m))).collect()
}

fn stats_delta(base: &Stats, next: &Stats) -> StatsDelta {
    let mut out = StatsDelta::new();
    let models: BTreeSet<&String> = base.keys().chain(next.keys()).collect();
    for m in models {
        let empty = BTreeMap::new();
        let b = base.get(m).unwrap_or(&empty);
        let n = next.get(m).unwrap_or(&empty);
        let fields: BTreeSet<&String> = b.keys().chain(n.keys()).collect();
        for f in fields {
            let bs = b.get(f).copied().unwrap_or_default();
            let ns = n.get(f).copied().unwrap_or_default();
            let d = [
                ns.docs as i64 - bs.docs as i64,
                ns.tokens as i64 - bs.tokens as i64,
            ];
            if d != [0, 0] {
                out.entry(m.clone()).or_default().insert(f.clone(), d);
            }
        }
    }
    out
}

/// `stats + delta`; a count below zero means the delta was computed against
/// other statistics, an error.
pub fn add_stats_delta(stats: &Stats, delta: &StatsDelta) -> Result<Stats> {
    let mut out = stats.clone();
    for (m, fields) in delta {
        for (f, [dd, dt]) in fields {
            let s = out
                .entry(m.clone())
                .or_default()
                .entry(f.clone())
                .or_default();
            let docs = s.docs as i64 + dd;
            let tokens = s.tokens as i64 + dt;
            if docs < 0 || tokens < 0 {
                return Err(Error::Validation(format!(
                    "index statistics of {m}.{f} would go negative ({docs} docs, {tokens} tokens)"
                )));
            }
            s.docs = docs as u64;
            s.tokens = tokens as u64;
        }
    }
    for per_model in out.values_mut() {
        per_model.retain(|_, s| *s != FieldStats::default());
    }
    out.retain(|_, m| !m.is_empty());
    Ok(out)
}

/// One row a consolidation writes: `row` is its full new state, `old` its
/// flushed state with the largest document id stored with its segment
/// versions (absent for a row in no segment).
#[derive(Debug, Clone)]
pub struct ConsolidationRow {
    pub key: RowKey,
    pub row: RowState,
    pub old: Option<(RowState, Option<u64>)>,
}

/// What a consolidation changes in the index, applied by [`apply_update`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexUpdate {
    /// `nextDocId` the ids were allocated from; the index the swap applies
    /// to must still have it.
    pub base_next_doc_id: BTreeMap<String, u64>,
    pub next_doc_id: BTreeMap<String, u64>,
    pub stats_delta: StatsDelta,
    /// Ids this consolidation supersedes, per model: each adds one to the
    /// `dead` count of the run holding it ([`super::add_dead`]).
    #[serde(default)]
    pub deleted: BTreeMap<String, BTreeSet<u64>>,
    /// The consolidation's file (a new run of tier 0), absent when no row's
    /// entries changed.
    pub file: Option<IndexFileMeta>,
    /// The writer's [`schema_fingerprints`] of every model it wrote a row of,
    /// also when no index entry changed: under another schema one may have.
    /// Empty for a model it does not know.
    pub schemas: Fingerprints,
}

pub struct Consolidated {
    pub segment: Vec<u8>,
    pub segment_meta: SegmentMeta,
    /// Bytes of [`IndexUpdate::file`].
    pub index_file: Option<Vec<u8>>,
    pub update: IndexUpdate,
    /// Per input row (same order): the largest document id its segment
    /// versions carry once this segment is written (its live id when live).
    pub doc_ids: Vec<Option<u64>>,
}

/// Build the L0 row segment and L0 index file of one consolidation (RFC 0003
/// section 8.1) against `index`. Rows of system models (`__sb_*`) get no
/// document. Fails when a live flushed row has no document id: every
/// segment of a v3 store carries ids.
#[allow(clippy::too_many_arguments)]
pub fn consolidate(
    schema: &SchemaDescriptor,
    index: &ServerIndex,
    rows: Vec<ConsolidationRow>,
    segment_id: &str,
    index_file_id: &str,
    schema_version: u32,
    block_size: Option<usize>,
) -> Result<Consolidated> {
    let base = IndexManifest {
        runs: Vec::new(),
        next_doc_id: index.next_doc_id.clone(),
        stats: index.stats.clone(),
    };
    let mut changes = DocChanges::new(schema, &base);
    let mut doc_ids = BTreeMap::new();
    let mut merged_ids = Vec::with_capacity(rows.len());
    let mut by_key = BTreeMap::new();
    let fingerprints = schema_fingerprints(schema, schema_version);
    let mut schemas = BTreeMap::new();
    for r in rows {
        let new_id = if r.key.model.starts_with(SYSTEM_MODEL_PREFIX) {
            None
        } else {
            if !schemas.contains_key(&r.key.model) {
                let fingerprint = fingerprints.get(&r.key.model).cloned().unwrap_or_default();
                schemas.insert(r.key.model.clone(), fingerprint);
            }
            let old = match &r.old {
                Some((row, Some(id))) if !row.is_deleted() => Some((row, *id)),
                Some((row, None)) if DocEntries::of(schema, &r.key.model, row).is_some() => {
                    return Err(Error::Validation(format!(
                        "flushed row {}/{} is live but has no document id",
                        r.key.model, r.key.id
                    )));
                }
                _ => None,
            };
            changes.apply(&r.key, old, &r.row)
        };
        if let Some(id) = new_id {
            doc_ids.insert(r.key.clone(), id);
        }
        let old_id = r.old.as_ref().and_then(|(_, id)| *id);
        merged_ids.push(match (old_id, new_id) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        });
        if by_key.insert(r.key.clone(), r.row).is_some() {
            return Err(Error::Validation(format!(
                "consolidation lists row {}/{} twice",
                r.key.model, r.key.id
            )));
        }
    }
    let builder = match block_size {
        Some(bs) => SegmentBuilder::new(bs),
        None => SegmentBuilder::default(),
    }
    .with_schema_version(schema_version);
    let (segment, segment_meta) =
        builder.build_with_doc_ids(segment_id, 0, &by_key, &doc_ids, schema);
    let built = changes.build_file(index_file_id)?;
    let (index_file, file) = match built {
        Some((bytes, meta)) => (Some(bytes), Some(meta)),
        None => (None, None),
    };
    let update = IndexUpdate {
        base_next_doc_id: index.next_doc_id.clone(),
        next_doc_id: changes.next_doc_id.clone(),
        stats_delta: stats_delta(&index.stats, &changes.stats),
        deleted: changes.deleted().clone(),
        file,
        schemas,
    };
    Ok(Consolidated {
        segment,
        segment_meta,
        index_file,
        update,
        doc_ids: merged_ids,
    })
}

/// Fold a consolidation's [`IndexUpdate`] into `current` (the index the
/// manifest swap found). Fails when ids were allocated since the update
/// was computed: one owner allocates, so that is a fencing violation.
pub fn apply_update(current: &ServerIndex, update: &IndexUpdate) -> Result<ServerIndex> {
    let models: BTreeSet<&String> = update
        .base_next_doc_id
        .keys()
        .chain(update.next_doc_id.keys())
        .collect();
    for m in models {
        let cur = current.next_doc_id.get(m).copied().unwrap_or(0);
        let base = update.base_next_doc_id.get(m).copied().unwrap_or(0);
        if cur != base {
            return Err(Error::Validation(format!(
                "index nextDocId[{m}] moved from {base} to {cur} under a consolidation"
            )));
        }
    }
    let mut next = current.clone();
    for (m, fingerprint) in &update.schemas {
        let writers = next.schemas.entry(m.clone()).or_default();
        if current.next_doc_id.get(m).copied().unwrap_or(0) == 0 {
            // No document of an earlier writer.
            writers.retain(|f, _| f == fingerprint);
        }
        *writers.entry(fingerprint.clone()).or_default() += 1;
    }
    for (m, n) in &update.next_doc_id {
        next.next_doc_id.insert(m.clone(), *n);
    }
    next.stats = add_stats_delta(&current.stats, &update.stats_delta)?;
    add_dead(&mut next.runs, &update.deleted);
    if let Some(f) = &update.file {
        if next.runs.iter().any(|x| x.id == f.id) {
            return Err(Error::Validation(format!(
                "index run {} listed twice",
                f.id
            )));
        }
        next.runs.extend(IndexRun::new(0, vec![f.clone()]));
    }
    Ok(next)
}

/// The engine [`Manifest`] the resumable executor
/// ([`crate::query::index_exec::IndexExecution`]) reads: every row segment,
/// and every run (oldest first) with its files. Object keys in its requests
/// are segment ids and [`super::index_object_key`]s.
pub fn executor_manifest(
    segments: Vec<SegmentMeta>,
    index: &ServerIndex,
    levels: Option<&IndexLevels>,
    flushed_seq: u64,
    schema_version: u32,
) -> Result<Manifest> {
    let runs = resolve_runs(index, levels)?;
    Ok(Manifest {
        coverage: Default::default(),
        generation: 0,
        partition_seqs: Default::default(),
        head_seq: flushed_seq,
        flushed_seq,
        tombstone_watermark: 0,
        schema_version,
        segments,
        index: IndexManifest {
            runs,
            next_doc_id: index.next_doc_id.clone(),
            stats: index.stats.clone(),
        },
        replay: Vec::new(),
        replica: false,
    })
}

// ---------------------------------------------------------------------------
// Compaction over runs
// ---------------------------------------------------------------------------

fn default_fan_in() -> usize {
    INDEX_FAN_IN
}
fn default_max_file_bytes() -> u64 {
    DEFAULT_INDEX_FILE_BYTES as u64
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexCompactionOptions {
    /// Runs of one tier merged into one run of the next (default 8).
    #[serde(default = "default_fan_in")]
    pub fan_in: usize,
    /// Output files of a run are cut after the list that reaches this
    /// (default 16 MB).
    #[serde(default = "default_max_file_bytes")]
    pub max_file_bytes: u64,
    /// Merge every run into one, dropping every delete list.
    #[serde(default)]
    pub force: bool,
}

impl Default for IndexCompactionOptions {
    fn default() -> Self {
        Self {
            fan_in: default_fan_in(),
            max_file_bytes: default_max_file_bytes(),
            force: false,
        }
    }
}

/// The next compaction step of `index` ([`pick_run_job`]), or `None` when
/// none is due. `levels` is the object `index.levels` names.
pub fn pick_index_job(
    index: &ServerIndex,
    levels: Option<&IndexLevels>,
    opts: &IndexCompactionOptions,
) -> Result<Option<RunJob>> {
    let runs = resolve_runs(index, levels)?;
    Ok(pick_run_job(&runs, opts.fan_in, opts.force))
}

/// Whether a compaction step is due. Reads only the run summaries of
/// `manifest.json`, so the host can decide without fetching the levels
/// object.
pub fn index_job_due(index: &ServerIndex, opts: &IndexCompactionOptions) -> bool {
    pick_run_job(&index.runs, opts.fan_in, opts.force).is_some()
}

/// The [`IndexMergeSpec`] of `job`. `all` is every run of the index with its
/// files (the delete set's sources); object keys are [`super::index_object_key`]s.
pub fn job_merge_spec(
    job: &RunJob,
    all: &[IndexRun],
    schema: &SchemaDescriptor,
    id_prefix: &str,
    max_file_bytes: u64,
    read_ahead_bytes: Option<u64>,
) -> IndexMergeSpec {
    let file = MergeFile::of;
    // Also those of a newer schema: their deleted documents must go too.
    let models: BTreeSet<&String> = schema.models.keys().chain(all.iter().flat_map(|r| r.doc_ranges.keys())).collect();
    IndexMergeSpec {
        inputs: job
            .inputs
            .iter()
            .map(|r| r.files.iter().map(file).collect())
            .collect(),
        delete_sources: run_files(all).filter(|f| f.deletes > 0).map(file).collect(),
        models: models.into_iter().cloned().collect(),
        target_file_bytes: max_file_bytes,
        analyzers: job.analyzers(),
        keep_deletes: Some(job.keep_deletes.clone()),
        interleave: false,
        read_ahead_bytes: read_ahead_bytes.unwrap_or(DEFAULT_MERGE_READ_AHEAD_BYTES),
        id_prefix: id_prefix.to_string(),
        resume_after_key: None,
        start_output_num: 0,
    }
}

/// The base's runs after a compaction step or a reindex, as the swap writes
/// them ([`rebase_index`] adds what landed meanwhile), and the levels
/// object that lists the files of every run not kept inline (`None` when
/// there is none).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexLayout {
    pub runs: Vec<IndexRun>,
    pub levels: Option<IndexLevels>,
}

fn layout(runs: Vec<IndexRun>, inline: &BTreeSet<String>) -> IndexLayout {
    let mut objects = BTreeMap::new();
    let runs = runs
        .into_iter()
        .map(|r| {
            if inline.contains(&r.id) {
                r
            } else {
                objects.insert(r.id.clone(), r.files.clone());
                r.summary()
            }
        })
        .collect();
    IndexLayout {
        runs,
        levels: (!objects.is_empty()).then(|| IndexLevels {
            format_version: INDEX_LEVELS_FORMAT,
            kind: "index".into(),
            runs: objects,
        }),
    }
}

/// [`IndexLayout`] after `job` wrote `outputs` (one run, in place of its
/// inputs). Runs that stay keep their place: inline ones stay inline, the
/// output's files go to the levels object.
pub fn index_after_job(
    index: &ServerIndex,
    levels: Option<&IndexLevels>,
    job: &RunJob,
    outputs: Vec<IndexFileMeta>,
) -> Result<IndexLayout> {
    let runs = resolve_runs(index, levels)?;
    let inline: BTreeSet<String> = index
        .runs
        .iter()
        .filter(|r| !r.files.is_empty())
        .map(|r| r.id.clone())
        .collect();
    Ok(layout(runs_after_job(&runs, job, outputs), &inline))
}

/// [`IndexLayout`] of a reindex: one run of `outputs` replaces every run.
pub fn index_after_reindex(index: &ServerIndex, outputs: Vec<IndexFileMeta>) -> IndexLayout {
    let runs: Vec<IndexRun> = IndexRun::new(rebuild_tier(&index.runs), outputs)
        .into_iter()
        .collect();
    layout(runs, &BTreeSet::new())
}

/// The index a step's (or a reindex's) swap writes over `current`, when
/// `current` only gained runs from consolidation since `base` (the index the
/// step read), whose writes may also have superseded documents of `base`'s
/// runs: `base`'s runs become `layout` (with `levels` its object key), and
/// every run of `layout` not in `base` (the output) counts as superseded
/// what `current` counts beyond `base` in the runs `replaced`. `None` when
/// `current` changed otherwise (another compaction or reindex swapped): the
/// step is aborted. `reindex` (statistics, counters and the schema's
/// [`schema_fingerprints`]) replaces the statistics by
/// `stats + (current.stats - base.stats)`. A write of another schema since
/// `base` stays in [`ServerIndex::schemas`], so the next reindex is due.
pub fn rebase_index(
    base: &ServerIndex,
    current: &ServerIndex,
    layout: &[IndexRun],
    replaced: &BTreeSet<String>,
    new_levels: Option<String>,
    reindex: Option<(&Stats, &BTreeMap<String, u64>, &Fingerprints)>,
) -> Result<Option<ServerIndex>> {
    let n = base.runs.len();
    let same = |a: &IndexRun, b: &IndexRun| a.dead >= b.dead && a.clone().with_dead(0) == b.clone().with_dead(0);
    if current.levels != base.levels
        || current.runs.len() < n
        || !current.runs[..n].iter().zip(&base.runs).all(|(c, b)| same(c, b))
        || current.runs[n..].iter().any(|r| r.tier != 0 || r.files.is_empty())
    {
        return Ok(None);
    }
    let mut landed = 0u64;
    for (c, b) in current.runs[..n].iter().zip(&base.runs) {
        if replaced.contains(&b.id) {
            landed += c.dead - b.dead;
        }
    }
    let cur: BTreeMap<&str, &IndexRun> = current.runs[..n].iter().map(|r| (r.id.as_str(), r)).collect();
    let mut next = current.clone();
    next.runs = layout
        .iter()
        .map(|r| match cur.get(r.id.as_str()) {
            Some(c) if !replaced.contains(&r.id) => IndexRun {
                dead: c.dead,
                ..r.clone()
            },
            _ => IndexRun {
                dead: landed,
                ..r.clone()
            },
        })
        .collect();
    next.runs.extend(current.runs[n..].iter().cloned());
    next.levels = new_levels;
    if let Some((recount, max_next, fingerprints)) = reindex {
        let since = stats_delta(&base.stats, &current.stats);
        next.stats = add_stats_delta(recount, &since)?;
        for (m, n) in max_next {
            let e = next.next_doc_id.entry(m.clone()).or_insert(0);
            *e = (*e).max(*n);
        }
        let models: BTreeSet<&String> = fingerprints.keys().chain(next.next_doc_id.keys()).collect();
        next.schemas = models
            .into_iter()
            .map(|m| {
                let mut writers = BTreeMap::from([(fingerprints.get(m).cloned().unwrap_or_default(), 1)]);
                for (f, n) in current.schemas.get(m).into_iter().flatten() {
                    let landed = n.saturating_sub(base.schemas.get(m).and_then(|b| b.get(f)).copied().unwrap_or(0));
                    if landed > 0 {
                        *writers.entry(f.clone()).or_default() += landed;
                    }
                }
                (m.clone(), writers)
            })
            .collect();
    }
    Ok(Some(next))
}

// ---------------------------------------------------------------------------
// Reindex
// ---------------------------------------------------------------------------

/// The [`IndexMergeSpec`] joining reindex runs (sorted batches, not the
/// runs of [`super::runs`]) into one chain of files: an interleaving merge
/// without delete lists. Each input is a chain (a run, or
/// the disjoint outputs of an earlier merge of runs).
pub fn runs_merge_spec(
    runs: &[Vec<IndexFileMeta>],
    schema: &SchemaDescriptor,
    id_prefix: &str,
    max_file_bytes: u64,
    read_ahead_bytes: Option<u64>,
) -> IndexMergeSpec {
    IndexMergeSpec {
        inputs: runs
            .iter()
            .map(|chain| {
                chain
                    .iter()
                    .map(MergeFile::of)
                    .collect()
            })
            .collect(),
        delete_sources: Vec::new(),
        models: schema.models.keys().cloned().collect(),
        target_file_bytes: max_file_bytes,
        analyzers: schema_analyzers(schema),
        keep_deletes: Some(Default::default()),
        interleave: true,
        read_ahead_bytes: read_ahead_bytes.unwrap_or(DEFAULT_MERGE_READ_AHEAD_BYTES),
        id_prefix: id_prefix.to_string(),
        resume_after_key: None,
        start_output_num: 0,
    }
}

/// Default budget of buffered postings per reindex run (8 MB estimated).
pub const DEFAULT_RUN_BUDGET_BYTES: usize = 8 * 1024 * 1024;

/// Builds sorted runs of a reindex (RFC 0003 section 8.3) from every
/// flushed row with its stored document id, in any key order. Each run is a
/// valid index file whose lists are sorted; runs' ids interleave, so they are
/// joined by an [`super::IndexMergeJob`] with `interleave`. Recounts the
/// statistics and checks that no id names two live rows.
pub struct IndexRunBuilder {
    schema: SchemaDescriptor,
    lists: BTreeMap<PostingKey, Vec<Posting>>,
    buffered: usize,
    budget: usize,
    stats: Stats,
    seen: BTreeMap<String, DocSet64>,
    next_doc_id: BTreeMap<String, u64>,
    pub docs: u64,
    pub runs: u64,
}

impl IndexRunBuilder {
    pub fn new(schema: SchemaDescriptor, budget: Option<usize>) -> Self {
        Self {
            schema,
            lists: BTreeMap::new(),
            buffered: 0,
            budget: budget.unwrap_or(DEFAULT_RUN_BUDGET_BYTES).max(1),
            stats: Stats::new(),
            seen: BTreeMap::new(),
            next_doc_id: BTreeMap::new(),
            docs: 0,
            runs: 0,
        }
    }

    /// Add one flushed row (merged over its segment versions) and the
    /// largest id stored with them.
    pub fn add(&mut self, key: &RowKey, row: &RowState, doc_id: Option<u64>) -> Result<()> {
        if key.model.starts_with(SYSTEM_MODEL_PREFIX) {
            return Ok(());
        }
        let Some(e) = DocEntries::of(&self.schema, &key.model, row) else {
            return Ok(());
        };
        let Some(id) = doc_id else {
            return Err(Error::Validation(format!(
                "reindex: live row {}/{} has no document id",
                key.model, key.id
            )));
        };
        if !self.seen.entry(key.model.clone()).or_default().insert(id) {
            return Err(Error::Validation(format!(
                "reindex: document id {id} of {} names two live rows (one is {})",
                key.model, key.id
            )));
        }
        let next = self.next_doc_id.entry(key.model.clone()).or_insert(0);
        *next = (*next).max(id + 1);
        for (field, len) in &e.field_lens {
            let s = self
                .stats
                .entry(key.model.clone())
                .or_default()
                .entry(field.clone())
                .or_default();
            s.docs += 1;
            s.tokens += u64::from(*len);
        }
        for (pk, p) in e.postings(&key.model, id, &key.id) {
            self.buffered += 24
                + match &p.payload {
                    super::frame::Payload::Row(r) => r.len(),
                    _ => 0,
                };
            self.lists.entry(pk).or_default().push(p);
        }
        self.docs += 1;
        Ok(())
    }

    /// Estimated bytes of buffered postings.
    pub fn buffered_bytes(&self) -> usize {
        self.buffered
    }

    pub fn is_full(&self) -> bool {
        self.buffered >= self.budget
    }

    /// Encode the buffered postings as one run file and clear them; `None`
    /// when nothing is buffered.
    pub fn take_run(&mut self, id: &str) -> Result<Option<(Vec<u8>, IndexFileMeta)>> {
        if self.lists.is_empty() {
            return Ok(None);
        }
        let lists = std::mem::take(&mut self.lists);
        self.buffered = 0;
        let mut b = IndexFileBuilder::new(id).with_analyzers(schema_analyzers(&self.schema));
        for (k, mut ps) in lists {
            ps.sort_by_key(|p| p.doc_id);
            b.add_list(&k, ps)?;
        }
        self.runs += 1;
        b.finish().map(Some)
    }

    /// Exact statistics over the rows added.
    pub fn stats(&self) -> &Stats {
        &self.stats
    }

    /// One above the largest id added, per model.
    pub fn next_doc_id(&self) -> &BTreeMap<String, u64> {
        &self.next_doc_id
    }

    /// Analyzers recorded in the runs and their merge outputs.
    pub fn analyzers(&self) -> BTreeMap<String, String> {
        schema_analyzers(&self.schema)
    }
}
