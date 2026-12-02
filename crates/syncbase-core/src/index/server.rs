//! The server's search index (RFC 0003 Phase 4a): the `index` part of
//! `manifest.json` v3, consolidation, the leveled index tree, reindex runs,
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
//! - Index files form a leveled tree ([`pick_index_job`]): `l0` files from
//!   consolidation, then levels of files with disjoint posting-key ranges
//!   listed by an immutable `manifests/` object. A job's merge runs as an
//!   [`super::IndexMergeJob`]; [`rebase_index`] makes its swap.
//! - A reindex ([`IndexRunBuilder`], section 8.3) streams every flushed row
//!   with its stored id into sorted runs, which an interleaving merge joins.
//!   It keeps ids, so consolidations that land meanwhile stay valid.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::docset64::DocSet64;
use super::file::{index_object_key, IndexFileBuilder, IndexFileMeta, DEFAULT_INDEX_FILE_BYTES};
use super::frame::Posting;
use super::maintain::{schema_analyzers, DocChanges, DocEntries, ANALYZER_ID};
use super::merge_job::{IndexMergeSpec, MergeFile, DEFAULT_MERGE_READ_AHEAD_BYTES};
use crate::error::{Error, Result};
use crate::manifest::{FieldStats, IndexManifest, Manifest, SegmentMeta};
use crate::schema::SchemaDescriptor;
use crate::segment::{PostingKey, SegmentBuilder};
use crate::value::{RowKey, RowState};

pub type Stats = BTreeMap<String, BTreeMap<String, FieldStats>>;
/// Signed change of `{ docs, tokens }` per model and full-text field.
pub type StatsDelta = BTreeMap<String, BTreeMap<String, [i64; 2]>>;

/// The `index` part of `manifest.json` v3 (RFC 0003 section 7).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerIndex {
    /// Files written by consolidation since `levels` was last rewritten,
    /// oldest first. Their id ranges ascend per model.
    #[serde(default)]
    pub l0: Vec<IndexFileMeta>,
    /// Object key of the immutable `manifests/` object listing every L1+
    /// index file ([`IndexLevels`]), or `null`.
    #[serde(default)]
    pub levels: Option<String>,
    #[serde(default)]
    pub next_doc_id: BTreeMap<String, u64>,
    #[serde(default)]
    pub stats: Stats,
    /// [`schema_fingerprint`] of the schema (and schema version) the files
    /// were built for. A server whose fingerprint differs reindexes.
    #[serde(default)]
    pub schema: String,
}

impl ServerIndex {
    fn is_fresh(&self) -> bool {
        self.l0.is_empty() && self.levels.is_none() && self.next_doc_id.values().all(|&n| n == 0)
    }
}

/// Contents of the immutable `manifests/` object named by
/// [`ServerIndex::levels`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexLevels {
    pub format_version: u32,
    /// Every L1+ index file, shallowest level first, by `min_key` within a level.
    pub files: Vec<IndexFileMeta>,
}

/// Models starting with this prefix are server-internal (`__sb_dedup`) and
/// have no documents.
pub const SYSTEM_MODEL_PREFIX: &str = "__sb_";

/// Fingerprint of everything in `schema` that decides index entries (per
/// model: indexed, full-text fields and their analyzer, declared indexes)
/// plus `schema_version`, whose migrations may rewrite indexed values.
pub fn schema_fingerprint(schema: &SchemaDescriptor, schema_version: u32) -> String {
    let mut canon = format!("v{schema_version};");
    for m in schema.models.values() {
        canon.push_str(&format!("m:{};", m.name));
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
    }
    // FNV-1a 64.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in canon.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("v{schema_version}-{h:016x}")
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
    /// The L0 file, absent when no row's entries changed.
    pub file: Option<IndexFileMeta>,
    /// Fingerprint of the writer's schema, recorded by the first write.
    pub schema: String,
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
    fingerprint: &str,
    rows: Vec<ConsolidationRow>,
    segment_id: &str,
    index_file_id: &str,
    schema_version: u32,
    block_size: Option<usize>,
) -> Result<Consolidated> {
    let base = IndexManifest {
        files: Vec::new(),
        next_doc_id: index.next_doc_id.clone(),
        stats: index.stats.clone(),
    };
    let mut changes = DocChanges::new(schema, &base);
    let mut doc_ids = BTreeMap::new();
    let mut merged_ids = Vec::with_capacity(rows.len());
    let mut by_key = BTreeMap::new();
    for r in rows {
        let new_id = if r.key.model.starts_with(SYSTEM_MODEL_PREFIX) {
            None
        } else {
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
    let built = changes.build_file(index_file_id, 0)?;
    let (index_file, file) = match built {
        Some((bytes, meta)) => (Some(bytes), Some(meta)),
        None => (None, None),
    };
    let update = IndexUpdate {
        base_next_doc_id: index.next_doc_id.clone(),
        next_doc_id: changes.next_doc_id.clone(),
        stats_delta: stats_delta(&index.stats, &changes.stats),
        file,
        schema: fingerprint.to_string(),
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
    if next.is_fresh() && next.schema.is_empty() {
        next.schema = update.schema.clone();
    }
    for (m, n) in &update.next_doc_id {
        next.next_doc_id.insert(m.clone(), *n);
    }
    next.stats = add_stats_delta(&current.stats, &update.stats_delta)?;
    if let Some(f) = &update.file {
        if next.l0.iter().any(|x| x.id == f.id) {
            return Err(Error::Validation(format!(
                "index file {} listed twice",
                f.id
            )));
        }
        next.l0.push(f.clone());
    }
    Ok(next)
}

/// The engine [`Manifest`] the resumable executor
/// ([`crate::query::index_exec::IndexExecution`]) reads: every row segment,
/// and every index file oldest first (deepest level first, then `l0`).
/// Object keys in its requests are segment ids and [`index_object_key`]s.
pub fn executor_manifest(
    segments: Vec<SegmentMeta>,
    index: &ServerIndex,
    level_files: &[IndexFileMeta],
    flushed_seq: u64,
    schema_version: u32,
) -> Manifest {
    let mut files: Vec<IndexFileMeta> = level_files.to_vec();
    files.sort_by(|a, b| {
        b.level
            .cmp(&a.level)
            .then_with(|| a.min_key.cmp(&b.min_key))
    });
    files.extend(index.l0.iter().cloned());
    Manifest {
        generation: 0,
        head_seq: flushed_seq,
        flushed_seq,
        tombstone_watermark: 0,
        schema_version,
        segments,
        index: IndexManifest {
            files,
            next_doc_id: index.next_doc_id.clone(),
            stats: index.stats.clone(),
        },
    }
}

// ---------------------------------------------------------------------------
// Leveled index tree
// ---------------------------------------------------------------------------

fn default_fan_in() -> usize {
    8
}
fn default_max_file_bytes() -> u64 {
    DEFAULT_INDEX_FILE_BYTES as u64
}
fn default_multiplier() -> u64 {
    8
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexCompactionOptions {
    /// Merge `l0` into L1 once it holds this many files (default 8).
    #[serde(default = "default_fan_in")]
    pub l0_fan_in: usize,
    /// Output files are cut after the list that reaches this (default 16 MB).
    #[serde(default = "default_max_file_bytes")]
    pub max_file_bytes: u64,
    /// Level `L >= 1` may hold `max_file_bytes * multiplier^L` bytes.
    #[serde(default = "default_multiplier")]
    pub level_size_multiplier: u64,
    /// Merge every file into the deepest level, dropping the delete lists.
    #[serde(default)]
    pub force: bool,
}

impl Default for IndexCompactionOptions {
    fn default() -> Self {
        Self {
            l0_fan_in: default_fan_in(),
            max_file_bytes: default_max_file_bytes(),
            level_size_multiplier: default_multiplier(),
            force: false,
        }
    }
}

/// One index compaction step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexJob {
    pub source_level: u8,
    pub target_level: u8,
    /// Inputs oldest first; each a chain of disjoint files of one level.
    pub inputs: Vec<Vec<IndexFileMeta>>,
    /// The inputs are every file of the index: delete lists are dropped.
    pub whole: bool,
}

impl IndexJob {
    pub fn input_ids(&self) -> BTreeSet<String> {
        self.inputs.iter().flatten().map(|f| f.id.clone()).collect()
    }

    /// The [`IndexMergeSpec`] of this job. `all_files` is every file of the
    /// index (the delete set's sources); object keys are
    /// [`index_object_key`]s.
    pub fn merge_spec(
        &self,
        all_files: &[IndexFileMeta],
        schema: &SchemaDescriptor,
        id_prefix: &str,
        max_file_bytes: u64,
        read_ahead_bytes: Option<u64>,
    ) -> IndexMergeSpec {
        let file = |f: &IndexFileMeta| MergeFile {
            key: index_object_key(&f.id),
            byte_size: f.byte_size,
        };
        let mut analyzers = BTreeMap::new();
        for f in self.inputs.iter().flatten() {
            analyzers.extend(f.analyzers.clone());
        }
        IndexMergeSpec {
            inputs: self
                .inputs
                .iter()
                .map(|c| c.iter().map(file).collect())
                .collect(),
            delete_sources: all_files.iter().map(file).collect(),
            models: schema.models.keys().cloned().collect(),
            level: self.target_level,
            target_file_bytes: max_file_bytes,
            analyzers,
            drop_delete_lists: self.whole,
            interleave: false,
            read_ahead_bytes: read_ahead_bytes.unwrap_or(DEFAULT_MERGE_READ_AHEAD_BYTES),
            id_prefix: id_prefix.to_string(),
        }
    }
}

fn overlaps(f: &IndexFileMeta, lo: &PostingKey, hi: &PostingKey) -> bool {
    f.min_key <= *hi && *lo <= f.max_key
}

fn sorted_chain(mut files: Vec<IndexFileMeta>) -> Vec<IndexFileMeta> {
    files.sort_by(|a, b| a.min_key.cmp(&b.min_key));
    files
}

fn newest_id(f: &IndexFileMeta) -> u64 {
    f.doc_ranges.values().map(|r| r[1]).max().unwrap_or(0)
}

/// The next index compaction step for `l0` and the L1+ files `levels`, or
/// `None` when none is due.
pub fn pick_index_job(
    l0: &[IndexFileMeta],
    levels: &[IndexFileMeta],
    opts: &IndexCompactionOptions,
) -> Option<IndexJob> {
    let mut by_level: BTreeMap<u8, Vec<IndexFileMeta>> = BTreeMap::new();
    for f in levels {
        by_level.entry(f.level.max(1)).or_default().push(f.clone());
    }
    let deepest = by_level.keys().next_back().copied().unwrap_or(0);
    let total = l0.len() + levels.len();
    if opts.force && total > 0 && !(l0.is_empty() && levels.len() == 1) {
        let mut inputs: Vec<Vec<IndexFileMeta>> = by_level
            .values()
            .rev()
            .map(|fs| sorted_chain(fs.clone()))
            .collect();
        inputs.extend(l0.iter().map(|f| vec![f.clone()]));
        return Some(IndexJob {
            source_level: 0,
            target_level: deepest.max(1),
            inputs,
            whole: true,
        });
    }
    if !l0.is_empty() && l0.len() >= opts.l0_fan_in.max(1) {
        let lo = l0.iter().map(|f| &f.min_key).min().expect("non-empty");
        let hi = l0.iter().map(|f| &f.max_key).max().expect("non-empty");
        let lower: Vec<IndexFileMeta> = by_level
            .get(&1)
            .map(|fs| fs.iter().filter(|f| overlaps(f, lo, hi)).cloned().collect())
            .unwrap_or_default();
        let whole = lower.len() == levels.len();
        let mut inputs = Vec::new();
        if !lower.is_empty() {
            inputs.push(sorted_chain(lower));
        }
        inputs.extend(l0.iter().map(|f| vec![f.clone()]));
        return Some(IndexJob {
            source_level: 0,
            target_level: 1,
            inputs,
            whole,
        });
    }
    let mult = opts.level_size_multiplier.max(2);
    for (&level, files) in &by_level {
        let bytes: u64 = files.iter().map(|f| f.byte_size).sum();
        let target = opts
            .max_file_bytes
            .saturating_mul(mult.saturating_pow(u32::from(level)));
        if bytes <= target {
            continue;
        }
        let picked = files
            .iter()
            .min_by(|a, b| {
                newest_id(a)
                    .cmp(&newest_id(b))
                    .then_with(|| a.min_key.cmp(&b.min_key))
            })
            .expect("non-empty level")
            .clone();
        let lower: Vec<IndexFileMeta> = by_level
            .get(&(level + 1))
            .map(|fs| {
                fs.iter()
                    .filter(|f| overlaps(f, &picked.min_key, &picked.max_key))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let whole = l0.is_empty() && lower.len() + 1 == levels.len();
        let mut inputs = Vec::new();
        if !lower.is_empty() {
            inputs.push(sorted_chain(lower));
        }
        inputs.push(vec![picked]);
        return Some(IndexJob {
            source_level: level,
            target_level: level + 1,
            inputs,
            whole,
        });
    }
    None
}

/// L1+ files after a job: inputs out, `outputs` in, sorted by level and key.
pub fn levels_after_job(
    levels: &[IndexFileMeta],
    job: &IndexJob,
    outputs: &[IndexFileMeta],
) -> Vec<IndexFileMeta> {
    let gone = job.input_ids();
    let mut next: Vec<IndexFileMeta> = levels
        .iter()
        .filter(|f| !gone.contains(&f.id))
        .cloned()
        .collect();
    next.extend(outputs.iter().cloned());
    next.sort_by(|a, b| {
        a.level
            .cmp(&b.level)
            .then_with(|| a.min_key.cmp(&b.min_key))
    });
    next
}

/// The index a job's (or a reindex's) swap writes over `current`, when
/// `current` only gained `l0` files since `base` (the index the job read):
/// `l0` loses `removed_l0` and `levels` becomes `new_levels`. `None` when
/// `current` changed otherwise (another compaction swapped): the job is
/// aborted. `stats` replaces the statistics as
/// `stats + (current.stats - base.stats)` when given (reindex).
pub fn rebase_index(
    base: &ServerIndex,
    current: &ServerIndex,
    removed_l0: &BTreeSet<String>,
    new_levels: Option<String>,
    reindex: Option<(&Stats, &BTreeMap<String, u64>, &str)>,
) -> Result<Option<ServerIndex>> {
    if current.levels != base.levels
        || current.l0.len() < base.l0.len()
        || current.l0[..base.l0.len()] != base.l0[..]
        || (reindex.is_none() && current.schema != base.schema)
    {
        return Ok(None);
    }
    let mut next = current.clone();
    next.l0.retain(|f| !removed_l0.contains(&f.id));
    next.levels = new_levels;
    if let Some((recount, max_next, fingerprint)) = reindex {
        let since = stats_delta(&base.stats, &current.stats);
        next.stats = add_stats_delta(recount, &since)?;
        for (m, n) in max_next {
            let e = next.next_doc_id.entry(m.clone()).or_insert(0);
            *e = (*e).max(*n);
        }
        next.schema = fingerprint.to_string();
    }
    Ok(Some(next))
}

// ---------------------------------------------------------------------------
// Reindex
// ---------------------------------------------------------------------------

/// The [`IndexMergeSpec`] joining reindex runs into files of `level`: an
/// interleaving merge without delete lists. Each input is a chain (a run, or
/// the disjoint outputs of an earlier merge of runs).
pub fn runs_merge_spec(
    runs: &[Vec<IndexFileMeta>],
    schema: &SchemaDescriptor,
    level: u8,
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
                    .map(|f| MergeFile {
                        key: index_object_key(&f.id),
                        byte_size: f.byte_size,
                    })
                    .collect()
            })
            .collect(),
        delete_sources: Vec::new(),
        models: schema.models.keys().cloned().collect(),
        level,
        target_file_bytes: max_file_bytes,
        analyzers: schema_analyzers(schema),
        drop_delete_lists: true,
        interleave: true,
        read_ahead_bytes: read_ahead_bytes.unwrap_or(DEFAULT_MERGE_READ_AHEAD_BYTES),
        id_prefix: id_prefix.to_string(),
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
        let mut b = IndexFileBuilder::new(id, 0).with_analyzers(schema_analyzers(&self.schema));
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
