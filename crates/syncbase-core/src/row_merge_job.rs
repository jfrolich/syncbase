//! Resumable, I/O-free streaming row compaction (`SBSEG001`), the row
//! counterpart of [`crate::index::IndexMergeJob`].
//!
//! [`RowMergeJob::step`] returns [`RowMergeStep::Need`] with byte ranges
//! (footers and read-ahead windows of data blocks), the host fetches them in
//! parallel and calls `step` again with those bytes; [`RowMergeStep::Output`]
//! hands over a finished, compressed output segment to upload before the next
//! `step`; [`RowMergeStep::Done`] ends the job.
//!
//! Memory is strictly O(1) with respect to workspace size:
//! - Each input chain loads only the footer of its *current* file and drops it
//!   upon advancing to the next file.
//! - Each input chain holds at most one compressed read-ahead window (default
//!   256 KB) and decodes a single data block (1–16 KB) at a time.
//! - Output rows stream straight into [`SegmentWriter`], which LZ4-compresses
//!   each block immediately and cuts at `max_segment_bytes` using an exact
//!   upper bound — zero decoded-row buffering and zero split-and-reencode.
//! - Pausing right after any [`RowMergeStep::Output`] leaves the writer empty
//!   with every key `<= meta.max_key` uploaded, so a Durable Object alarm can
//!   checkpoint `{ resumeAfterKey: meta.max_key, startOutputNum }` (~2 KB) and
//!   resume in a fresh invocation without re-reading skipped files or blocks.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::block_transform::BlockTransformerRef;
use crate::codec::BinWriter;
use crate::compaction::compact_crdt_fields;
use crate::error::{Error, Result};
use crate::manifest::FooterLoc;
use crate::mutation::BuiltInCrdtMerger;
use crate::query::index_exec::BlockRequest;
use crate::schema::SchemaDescriptor;
use crate::segment::{
    DocRow, SegmentBuilder, SegmentFooter, SegmentReader, SegmentWriter, DEFAULT_BLOCK_SIZE,
    TRAILER_LEN,
};
use crate::value::{FieldValue, RowKey, RowState, Value};

/// Default read-ahead window per input chain (256 KB).
pub const DEFAULT_ROW_MERGE_READ_AHEAD_BYTES: u64 = 256 * 1024;
/// Default cap on per-segment `sync_groups` metadata.
pub const DEFAULT_ROW_MERGE_MAX_SYNC_GROUPS: usize = 64;

const SYSTEM_MODEL_PREFIX: &str = "__sb_";
const DEDUP_MODEL: &str = "__sb_dedup";

fn is_system_model(model: &str) -> bool {
    model.starts_with(SYSTEM_MODEL_PREFIX)
}

fn default_read_ahead() -> u64 {
    DEFAULT_ROW_MERGE_READ_AHEAD_BYTES
}

fn default_max_sync_groups() -> usize {
    DEFAULT_ROW_MERGE_MAX_SYNC_GROUPS
}

fn default_schema_version() -> u32 {
    1
}

/// Inclusive key range `(min_key, max_key)` of a deeper-level segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyRange {
    pub min_key: RowKey,
    pub max_key: RowKey,
}

impl KeyRange {
    fn contains(&self, key: &RowKey) -> bool {
        self.min_key <= *key && *key <= self.max_key
    }
}

/// One input segment of a [`RowMergeJob`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowMergeFile {
    /// Object store key (e.g. `workspaces/<ws>/segments/<id>.sbseg`).
    pub key: String,
    pub byte_size: u64,
    /// Known footer location (`SegmentMeta::footer`), avoiding a trailer GET.
    #[serde(default)]
    pub footer: Option<FooterLoc>,
    #[serde(default)]
    pub min_key: Option<RowKey>,
    #[serde(default)]
    pub max_key: Option<RowKey>,
    #[serde(default)]
    pub dedup_min_key: Option<RowKey>,
    #[serde(default)]
    pub dedup_max_key: Option<RowKey>,
}

impl RowMergeFile {
    /// Largest key this file can hold across both user rows and `__sb_dedup`
    /// rows, or `None` when unbounded.
    fn upper_bound(&self) -> Option<&RowKey> {
        match (&self.max_key, &self.dedup_max_key) {
            (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
            (Some(a), None) => Some(a),
            (None, _) => None,
        }
    }
}

/// What a [`RowMergeJob`] merges and how.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowMergeSpec {
    /// Input chains in merge order (lower level first, then upper level).
    /// Ties on equal keys fold in chain order (old-to-new). Each chain holds
    /// segments with disjoint, ascending key ranges read back to back.
    pub inputs: Vec<Vec<RowMergeFile>>,
    pub target_level: u8,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    /// Data block size of output segments (default [`DEFAULT_BLOCK_SIZE`]).
    #[serde(default)]
    pub block_size: Option<usize>,
    /// Maximum encoded byte size of each multi-row output segment.
    pub max_segment_bytes: u64,
    #[serde(default = "default_read_ahead")]
    pub read_ahead_bytes: u64,
    #[serde(default = "default_max_sync_groups")]
    pub max_sync_groups: usize,
    /// Output segments are named `<id_prefix>-<0000>`, `<id_prefix>-<0001>`, …
    pub id_prefix: String,
    /// Starting output sequence number (set when resuming across slices).
    #[serde(default)]
    pub start_output_num: usize,
    #[serde(default)]
    pub tombstone_watermark: u64,
    #[serde(default)]
    pub prune_tombstones: bool,
    /// Key ranges of segments in levels strictly deeper than `target_level`.
    /// A tombstone whose key falls in any of these ranges is kept.
    #[serde(default)]
    pub deeper_ranges: Vec<KeyRange>,
    #[serde(default)]
    pub dedup_before_seq: Option<u64>,
    #[serde(default)]
    pub dedup_before_created_at_ms: Option<u64>,
    /// Fold built-in CRDT fields (`lww_set`, `pn_counter`, `fractional_order`,
    /// and `yrs` when enabled) into checkpoints during merge.
    #[serde(default)]
    pub compact_builtin_crdts: bool,
    /// Schema required when `compact_builtin_crdts` is true.
    #[serde(default)]
    pub schema: Option<SchemaDescriptor>,
    /// The host folds CRDT fields itself: it is given each row with updates in one.
    #[serde(default)]
    pub host_folds: bool,
    /// Resume strictly after this key: skips input files and blocks `<= key`
    /// without reading them.
    #[serde(default)]
    pub resume_after_key: Option<RowKey>,
}

/// Metadata emitted with each output segment, matching TypeScript `SegmentMeta`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowMergeMeta {
    pub id: String,
    pub level: u8,
    pub min_seq: u64,
    pub max_seq: u64,
    pub byte_size: u64,
    pub row_count: u64,
    pub sync_groups: Vec<String>,
    pub schema_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_key: Option<RowKey>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_key: Option<RowKey>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dedup_min_key: Option<RowKey>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dedup_max_key: Option<RowKey>,
    pub footer: FooterLoc,
}

/// I/O counters of a [`RowMergeJob`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowMergeIo {
    pub rounds: u32,
    pub requests: u64,
    pub bytes: u64,
    /// Largest sum of compressed read-ahead window bytes held across all chains.
    pub peak_window_bytes: u64,
}

/// Merge statistics returned by [`RowMergeStep::Done`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowMergeStats {
    pub rows_in: u64,
    pub rows_out: u64,
    pub pruned_tombstones: u64,
    pub expired_dedups: u64,
    pub segments_written: u64,
}

pub enum RowMergeStep {
    /// Fetch all ranges in parallel and pass them to the next `step` call.
    Need(Vec<BlockRequest>),
    /// Fold the updates of this row, give it to [`RowMergeJob::fold`] if that
    /// changed it, then call `step` with nothing.
    Fold(Box<RowKey>, Box<RowState>),
    /// A finished, compressed output segment ready to upload. Pausing right
    /// after uploading this segment leaves the writer empty with every key
    /// `<= meta.max_key` persisted, so a new job with `resume_after_key =
    /// meta.max_key` and `start_output_num = previous + 1` continues cleanly.
    Output(Vec<u8>, Box<RowMergeMeta>),
    /// All input chains exhausted and all outputs emitted.
    Done(RowMergeStats),
}

#[derive(Debug, Clone)]
enum Pending {
    Trailer {
        chain: usize,
        file: usize,
    },
    Footer {
        chain: usize,
        file: usize,
        crc32: u32,
    },
    Data {
        chain: usize,
        file: usize,
        first: usize,
        last: usize,
    },
}

struct Chain {
    files: Vec<RowMergeFile>,
    file_idx: usize,
    /// Footer of `files[file_idx]` only; dropped as soon as the file finishes.
    footer: Option<SegmentFooter>,
    /// Footer location decoded from the trailer when `file.footer` was `None`.
    trailer_footer: Option<FooterLoc>,
    /// Next data block index to request in `files[file_idx]`.
    next_block: usize,
    /// Raw compressed bytes of the currently prefetched read-ahead window.
    window_bytes: Vec<u8>,
    window_offset: u64,
    /// Block indices still waiting to be decoded out of `window_bytes`.
    window_blocks: VecDeque<usize>,
    /// Decoded rows of the single currently active data block.
    current_rows: VecDeque<DocRow>,
    /// Last key yielded by this chain (guards ascending input order).
    last_key: Option<RowKey>,
}

impl Chain {
    fn new(files: Vec<RowMergeFile>, resume_after: Option<&RowKey>) -> Self {
        let mut file_idx = 0;
        if let Some(rk) = resume_after {
            while file_idx < files.len() {
                if files[file_idx].upper_bound().is_some_and(|u| u <= rk) {
                    file_idx += 1;
                } else {
                    break;
                }
            }
        }
        Self {
            files,
            file_idx,
            footer: None,
            trailer_footer: None,
            next_block: 0,
            window_bytes: Vec::new(),
            window_offset: 0,
            window_blocks: VecDeque::new(),
            current_rows: VecDeque::new(),
            last_key: None,
        }
    }

    fn window_held_bytes(&self) -> u64 {
        self.window_bytes.len() as u64
    }

    fn peek_key(&self) -> Option<&RowKey> {
        self.current_rows.front().map(|(k, _, _)| k)
    }

    fn pop_row(&mut self) -> Option<DocRow> {
        self.current_rows.pop_front()
    }

    /// Drop the current file's footer and buffers and move to the next file,
    /// skipping files whose upper bound is `<= resume_after`.
    fn advance_file(&mut self, resume_after: Option<&RowKey>) {
        self.footer = None;
        self.trailer_footer = None;
        self.next_block = 0;
        self.window_bytes = Vec::new();
        self.window_offset = 0;
        self.window_blocks.clear();
        self.file_idx += 1;
        if let Some(rk) = resume_after {
            while self.file_idx < self.files.len() {
                if self.files[self.file_idx]
                    .upper_bound()
                    .is_some_and(|u| u <= rk)
                {
                    self.file_idx += 1;
                } else {
                    break;
                }
            }
        }
    }

    /// Decode the next single block from `window_bytes` into `current_rows`,
    /// freeing `window_bytes` once its last block is decoded.
    fn decode_next_window_block(&mut self, resume_after: Option<&RowKey>) -> Result<bool> {
        while let Some(b_idx) = self.window_blocks.pop_front() {
            let footer = self.footer.as_ref().expect("footer loaded for window");
            let file_key = &self.files[self.file_idx].key;
            let entry = &footer.data_blocks[b_idx];
            let start = (entry.offset - self.window_offset) as usize;
            let end = start + entry.len as usize;
            let slice = &self.window_bytes[start..end];
            let mut rows = SegmentReader::decode_data_block_of(slice, file_key, footer, entry)?;
            if self.window_blocks.is_empty() {
                // Release the read-ahead buffer immediately after its last block.
                self.window_bytes = Vec::new();
                self.window_offset = 0;
            }
            if let Some(rk) = resume_after {
                rows.retain(|(k, _, _)| k > rk);
            }
            if !rows.is_empty() {
                self.current_rows.extend(rows);
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Ensure `current_rows` has a row, or return the single range request
    /// needed next for this chain (`None` when the chain has a row or is done).
    fn prepare_head(
        &mut self,
        chain_idx: usize,
        read_ahead_bytes: u64,
        resume_after: Option<&RowKey>,
    ) -> Result<Option<(BlockRequest, Pending)>> {
        loop {
            if !self.current_rows.is_empty() {
                return Ok(None);
            }
            if self.decode_next_window_block(resume_after)? {
                return Ok(None);
            }
            if self.file_idx >= self.files.len() {
                return Ok(None);
            }
            let file = &self.files[self.file_idx];
            if self.footer.is_none() {
                let loc = file.footer.or(self.trailer_footer);
                if let Some(loc) = loc {
                    return Ok(Some((
                        BlockRequest {
                            key: file.key.clone(),
                            offset: loc.offset,
                            len: u64::from(loc.len),
                        },
                        Pending::Footer {
                            chain: chain_idx,
                            file: self.file_idx,
                            crc32: loc.crc32,
                        },
                    )));
                }
                if file.byte_size < TRAILER_LEN as u64 {
                    return Err(Error::CorruptSegment(format!(
                        "segment '{}' too small ({} bytes)",
                        file.key, file.byte_size
                    )));
                }
                return Ok(Some((
                    BlockRequest {
                        key: file.key.clone(),
                        offset: file.byte_size - TRAILER_LEN as u64,
                        len: TRAILER_LEN as u64,
                    },
                    Pending::Trailer {
                        chain: chain_idx,
                        file: self.file_idx,
                    },
                )));
            }
            let footer = self.footer.as_ref().unwrap();
            if self.next_block >= footer.data_blocks.len() {
                self.advance_file(resume_after);
                continue;
            }
            let blocks = &footer.data_blocks;
            let first = self.next_block;
            let mut last = first;
            let budget = read_ahead_bytes.max(1);
            let span =
                |a: usize, z: usize| blocks[z].offset + u64::from(blocks[z].len) - blocks[a].offset;
            while last + 1 < blocks.len() && span(first, last + 1) <= budget {
                last += 1;
            }
            let req = BlockRequest {
                key: file.key.clone(),
                offset: blocks[first].offset,
                len: span(first, last),
            };
            self.next_block = last + 1;
            return Ok(Some((
                req,
                Pending::Data {
                    chain: chain_idx,
                    file: self.file_idx,
                    first,
                    last,
                },
            )));
        }
    }
}

/// Whether the data blocks of `footer` follow one another and end before it:
/// the read-ahead takes several with one range and cuts them out of it.
fn check_block_layout(footer: &SegmentFooter, end: u64, file_key: &str) -> Result<()> {
    let mut at = 0;
    for b in &footer.data_blocks {
        let next = b.offset.checked_add(u64::from(b.len));
        match next {
            Some(next) if b.offset >= at && next <= end => at = next,
            _ => {
                return Err(Error::CorruptSegment(format!(
                    "segment '{file_key}': data block {}+{} is out of place",
                    b.offset, b.len
                )))
            }
        }
    }
    Ok(())
}

struct ActiveWriter {
    writer: SegmentWriter,
    /// All `sync_groups` seen across rows (including tombstones), matching TS `leveled-compaction.ts`.
    all_sync_groups: BTreeSet<String>,
    has_public_row: bool,
}

impl ActiveWriter {
    fn new(
        builder: &SegmentBuilder,
        id_prefix: &str,
        output_num: usize,
        target_level: u8,
    ) -> Self {
        let id = format!("{id_prefix}-{output_num:04}");
        Self {
            writer: builder.writer(id, target_level),
            all_sync_groups: BTreeSet::new(),
            has_public_row: false,
        }
    }

    fn finish(self, max_sync_groups: usize) -> Result<(Vec<u8>, RowMergeMeta)> {
        let (bytes, meta) = self.writer.finish()?;
        let is_dedup = meta
            .min_key
            .as_ref()
            .is_some_and(|k| is_system_model(&k.model));
        let sync_groups = if self.has_public_row || self.all_sync_groups.len() > max_sync_groups {
            Vec::new()
        } else {
            self.all_sync_groups.into_iter().collect()
        };
        let (dedup_min_key, dedup_max_key) = if is_dedup {
            (meta.min_key.clone(), meta.max_key.clone())
        } else {
            (None, None)
        };
        let out_meta = RowMergeMeta {
            id: meta.id,
            level: meta.level,
            min_seq: meta.min_seq,
            max_seq: meta.max_seq,
            byte_size: meta.byte_size,
            row_count: meta.row_count,
            sync_groups,
            schema_version: meta.schema_version,
            min_key: meta.min_key,
            max_key: meta.max_key,
            dedup_min_key,
            dedup_max_key,
            footer: meta.footer,
        };
        Ok((bytes, out_meta))
    }
}

fn has_crdt_updates(row: &RowState) -> bool {
    row.fields
        .values()
        .any(|f| matches!(&f.value, FieldValue::Crdt(c) if !c.updates.is_empty()))
}

/// Resumable, streaming k-way row compaction over byte-range reads.
pub struct RowMergeJob {
    spec: RowMergeSpec,
    builder: SegmentBuilder,
    transformer: BlockTransformerRef,
    chains: Vec<Chain>,
    outstanding: BTreeMap<BlockRequest, Pending>,
    writer: Option<ActiveWriter>,
    output_num: usize,
    /// Row held across an `Output` yield so pausing right after `Output` leaves
    /// the next writer empty and `resume_after_key = meta.max_key` lossless.
    pending_row: Option<(RowKey, RowState, Vec<u8>, Option<u64>)>,
    /// The row of a `Fold` step.
    folding: Option<(RowKey, RowState, Option<u64>)>,
    /// Reusable buffer for encoding `RowState` once before size-check + push.
    row_buf: BinWriter,
    /// Last merged key emitted to `prepare`, verifying global ascending order.
    last_merged_key: Option<RowKey>,
    io: RowMergeIo,
    stats: RowMergeStats,
    finished: bool,
    failed: bool,
}

impl RowMergeJob {
    pub fn new(spec: RowMergeSpec) -> Result<Self> {
        let block_size = spec.block_size.unwrap_or(DEFAULT_BLOCK_SIZE).max(1);
        let builder = SegmentBuilder::new(block_size).with_schema_version(spec.schema_version.max(1));
        let chains = spec
            .inputs
            .iter()
            .cloned()
            .map(|files| Chain::new(files, spec.resume_after_key.as_ref()))
            .collect();
        let output_num = spec.start_output_num;
        Ok(Self {
            spec,
            builder,
            transformer: BlockTransformerRef::default(),
            chains,
            outstanding: BTreeMap::new(),
            writer: None,
            output_num,
            pending_row: None,
            folding: None,
            row_buf: BinWriter::new(),
            last_merged_key: None,
            io: RowMergeIo::default(),
            stats: RowMergeStats::default(),
            finished: false,
            failed: false,
        })
    }

    pub fn with_block_transformer(mut self, transformer: BlockTransformerRef) -> Self {
        self.builder = self.builder.with_block_transformer(transformer.clone());
        self.transformer = transformer;
        self
    }

    pub fn io(&self) -> RowMergeIo {
        self.io
    }

    pub fn stats(&self) -> RowMergeStats {
        self.stats
    }

    /// Next output sequence number (`start_output_num` for a resumed job).
    pub fn next_output_num(&self) -> usize {
        self.output_num
    }

    /// Take the row of a [`RowMergeStep::Fold`] as the host folded it.
    pub fn fold(&mut self, row: RowState) -> Result<()> {
        let Some(held) = &mut self.folding else {
            return Err(Error::Validation("row merge: no row to fold".into()));
        };
        held.1 = row;
        Ok(())
    }

    /// Advance with the byte ranges requested by the previous [`RowMergeStep::Need`].
    pub fn step(&mut self, supplied: Vec<(BlockRequest, Vec<u8>)>) -> Result<RowMergeStep> {
        if self.failed {
            return Err(Error::Validation("row merge already failed".into()));
        }
        let res = self.step_inner(supplied);
        if res.is_err() {
            self.failed = true;
        }
        res
    }

    fn step_inner(&mut self, supplied: Vec<(BlockRequest, Vec<u8>)>) -> Result<RowMergeStep> {
        for (req, bytes) in supplied {
            let Some(pending) = self.outstanding.remove(&req) else {
                return Err(Error::Validation(format!(
                    "row merge: range {}@{}+{} was not requested",
                    req.key, req.offset, req.len
                )));
            };
            if bytes.len() as u64 != req.len {
                return Err(Error::Validation(format!(
                    "row merge: range {}@{}+{} supplied with {} bytes",
                    req.key,
                    req.offset,
                    req.len,
                    bytes.len()
                )));
            }
            self.absorb(pending, &req, bytes)?;
        }
        if !self.outstanding.is_empty() {
            return Err(Error::Validation(format!(
                "row merge: {} requested ranges were not supplied",
                self.outstanding.len()
            )));
        }

        loop {
            if let Some((key, row, encoded, doc_id)) = self.pending_row.take() {
                self.push_into_writer(&key, &row, &encoded, doc_id)?;
            }
            if self.finished {
                return Ok(RowMergeStep::Done(self.stats));
            }

            let (key, row, merged_doc_id) = if let Some(folded) = self.folding.take() {
                folded
            } else {
                // Ensure every non-exhausted chain has its head row loaded; batch all
                // missing trailers, footers, and read-ahead windows into one round.
                let mut need: Vec<(BlockRequest, Pending)> = Vec::new();
                let read_ahead = self.spec.read_ahead_bytes;
                let resume_after = self.spec.resume_after_key.clone();
                for (idx, chain) in self.chains.iter_mut().enumerate() {
                    if let Some(req) = chain.prepare_head(idx, read_ahead, resume_after.as_ref())? {
                        need.push(req);
                    }
                }
                if !need.is_empty() {
                    return Ok(self.emit_need(need));
                }

                // Pick the smallest head key across all active chains.
                let min_key = self
                    .chains
                    .iter()
                    .filter_map(Chain::peek_key)
                    .min()
                    .cloned();
                let Some(key) = min_key else {
                    self.finished = true;
                    if let Some(active) = self.writer.take() {
                        let (bytes, meta) = active.finish(self.spec.max_sync_groups)?;
                        self.output_num += 1;
                        self.stats.segments_written += 1;
                        return Ok(RowMergeStep::Output(bytes, Box::new(meta)));
                    }
                    return Ok(RowMergeStep::Done(self.stats));
                };

                if let Some(prev) = &self.last_merged_key {
                    if key <= *prev {
                        return Err(Error::Validation(format!(
                            "compaction input is not sorted: {}/{} after {}/{}",
                            key.model, key.id, prev.model, prev.id
                        )));
                    }
                }

                // Fold every chain whose current head equals `key`, in chain order.
                let mut merged_row: Option<RowState> = None;
                let mut merged_doc_id: Option<u64> = None;
                for chain in &mut self.chains {
                    while chain.peek_key() == Some(&key) {
                        let (k, r, d) = chain.pop_row().expect("peeked");
                        if let Some(prev) = &chain.last_key {
                            if k <= *prev {
                                return Err(Error::Validation(format!(
                                    "compaction input is not sorted: {}/{} after {}/{}",
                                    k.model, k.id, prev.model, prev.id
                                )));
                            }
                        }
                        chain.last_key = Some(k);
                        self.stats.rows_in += 1;
                        merged_doc_id = max_doc_id(merged_doc_id, d);
                        match &mut merged_row {
                            None => merged_row = Some(r),
                            Some(acc) => acc.merge_from(&r),
                        }
                    }
                }
                self.last_merged_key = Some(key.clone());

                let mut row = merged_row.expect("at least one chain had min_key");
                if self.dedup_expired(&key, &row) {
                    self.stats.expired_dedups += 1;
                    continue;
                }
                if self.should_prune_tombstone(&key, &row) {
                    self.stats.pruned_tombstones += 1;
                    continue;
                }
                if self.spec.compact_builtin_crdts {
                    if let Some(schema) = &self.spec.schema {
                        compact_crdt_fields(&key, &mut row, &BuiltInCrdtMerger::new(schema))?;
                    }
                }
                if self.spec.host_folds && has_crdt_updates(&row) {
                    self.folding = Some((key.clone(), row.clone(), merged_doc_id));
                    return Ok(RowMergeStep::Fold(Box::new(key), Box::new(row)));
                }
                (key, row, merged_doc_id)
            };

            self.row_buf.clear();
            row.encode(&mut self.row_buf);
            let encoded = self.row_buf.as_slice();

            let should_cut = if let Some(active) = &self.writer {
                if active.writer.row_count() > 0 {
                    let system_switch = active
                        .writer
                        .first_model()
                        .is_some_and(|m| is_system_model(m) != is_system_model(&key.model));
                    let size_exceeded = active.writer.encoded_size_upper_bound(
                        &key,
                        encoded.len(),
                        &row.sync_groups,
                    ) as u64
                        > self.spec.max_segment_bytes;
                    system_switch || size_exceeded
                } else {
                    false
                }
            } else {
                false
            };

            if should_cut {
                // Hold the row across the Output yield so the emitted segment
                // is a clean resumption boundary (writer is empty).
                self.pending_row = Some((key, row, encoded.to_vec(), merged_doc_id));
                let active = self.writer.take().expect("checked non-empty");
                let (bytes, meta) = active.finish(self.spec.max_sync_groups)?;
                self.output_num += 1;
                self.stats.segments_written += 1;
                return Ok(RowMergeStep::Output(bytes, Box::new(meta)));
            }

            let encoded_owned = encoded.to_vec();
            self.push_into_writer(&key, &row, &encoded_owned, merged_doc_id)?;
        }
    }

    fn push_into_writer(
        &mut self,
        key: &RowKey,
        row: &RowState,
        encoded: &[u8],
        doc_id: Option<u64>,
    ) -> Result<()> {
        if self.writer.is_none() {
            self.writer = Some(ActiveWriter::new(
                &self.builder,
                &self.spec.id_prefix,
                self.output_num,
                self.spec.target_level,
            ));
        }
        let active = self.writer.as_mut().unwrap();
        active.writer.push_bytes(key, row, encoded, doc_id)?;
        for sg in &row.sync_groups {
            if !active.all_sync_groups.contains(sg) {
                active.all_sync_groups.insert(sg.clone());
            }
        }
        if row.sync_groups.is_empty() && !is_system_model(&key.model) {
            active.has_public_row = true;
        }
        self.stats.rows_out += 1;
        Ok(())
    }

    fn emit_need(&mut self, reqs: Vec<(BlockRequest, Pending)>) -> RowMergeStep {
        self.io.rounds += 1;
        let mut out = Vec::with_capacity(reqs.len());
        for (req, pending) in reqs {
            self.io.requests += 1;
            self.io.bytes += req.len;
            self.outstanding.insert(req.clone(), pending);
            out.push(req);
        }
        RowMergeStep::Need(out)
    }

    fn absorb(&mut self, pending: Pending, req: &BlockRequest, bytes: Vec<u8>) -> Result<()> {
        match pending {
            Pending::Trailer { chain, file } => {
                let trailer = SegmentReader::decode_trailer(&bytes)?;
                let c = &mut self.chains[chain];
                debug_assert_eq!(c.file_idx, file);
                c.trailer_footer = Some(FooterLoc {
                    offset: trailer.footer_offset,
                    len: trailer.footer_len,
                    crc32: trailer.footer_crc32,
                });
            }
            Pending::Footer { chain, file, crc32 } => {
                let c = &mut self.chains[chain];
                debug_assert_eq!(c.file_idx, file);
                let file_key = c.files[file].key.clone();
                let loc = FooterLoc {
                    offset: req.offset,
                    len: req.len as u32,
                    crc32,
                };
                let footer = SegmentReader::decode_footer_with(
                    &bytes,
                    loc,
                    &file_key,
                    &self.transformer,
                )?;
                check_block_layout(&footer, loc.offset, &file_key)?;
                let start_block = match &self.spec.resume_after_key {
                    Some(rk) => footer.data_blocks.partition_point(|b| b.max_key <= *rk),
                    None => 0,
                };
                c.next_block = start_block;
                c.footer = Some(footer);
            }
            Pending::Data {
                chain,
                file,
                first,
                last,
            } => {
                let c = &mut self.chains[chain];
                debug_assert_eq!(c.file_idx, file);
                c.window_bytes = bytes;
                c.window_offset = req.offset;
                c.window_blocks.clear();
                for b in first..=last {
                    c.window_blocks.push_back(b);
                }
                let held: u64 = self.chains.iter().map(Chain::window_held_bytes).sum();
                self.io.peak_window_bytes = self.io.peak_window_bytes.max(held);
            }
        }
        Ok(())
    }

    fn dedup_expired(&self, key: &RowKey, row: &RowState) -> bool {
        if key.model != DEDUP_MODEL {
            return false;
        }
        if self.spec.dedup_before_seq.is_none() && self.spec.dedup_before_created_at_ms.is_none() {
            return false;
        }
        let seq = row
            .fields
            .get("seq")
            .and_then(|e| match &e.value {
                FieldValue::Scalar(Value::I64(n)) => u64::try_from(*n).ok(),
                FieldValue::Scalar(Value::F64(f)) if f.is_finite() && *f >= 0.0 => {
                    Some(*f as u64)
                }
                _ => None,
            })
            .unwrap_or(row.updated_seq);
        let created_at = row
            .fields
            .get("createdAt")
            .and_then(|e| match &e.value {
                FieldValue::Scalar(Value::I64(n)) => u64::try_from(*n).ok(),
                FieldValue::Scalar(Value::F64(f)) if f.is_finite() && *f >= 0.0 => {
                    Some(*f as u64)
                }
                _ => None,
            })
            .unwrap_or(0);
        self.spec.dedup_before_seq.is_some_and(|b| seq <= b)
            || self
                .spec
                .dedup_before_created_at_ms
                .is_some_and(|b| created_at < b)
    }

    fn should_prune_tombstone(&self, key: &RowKey, row: &RowState) -> bool {
        if !self.spec.prune_tombstones || !row.is_deleted() {
            return false;
        }
        let Some(deleted_at) = row.deleted_at else {
            return false;
        };
        if deleted_at > self.spec.tombstone_watermark {
            return false;
        }
        !self.spec.deeper_ranges.iter().any(|r| r.contains(key))
    }
}

fn max_doc_id(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{MemoryObjectStore, ObjectStore};
    use crate::value::FieldEntry;

    fn make_row(seq: u64, title: &str, groups: &[&str], deleted: bool) -> RowState {
        let mut fields = BTreeMap::new();
        fields.insert(
            "title".into(),
            FieldEntry {
                seq,
                value: FieldValue::Scalar(Value::String(title.into())),
            },
        );
        RowState {
            fields,
            deleted_at: if deleted { Some(seq) } else { None },
            recreated_seq: 0,
            sync_groups_seq: seq,
            sync_groups: groups.iter().map(|s| (*s).into()).collect(),
            updated_seq: seq,
            incomplete: false,
            partition: None,
        }
    }

    fn write_seg(
        store: &MemoryObjectStore,
        id: &str,
        level: u8,
        rows: Vec<(RowKey, RowState, Option<u64>)>,
    ) -> RowMergeFile {
        let builder = SegmentBuilder::new(1024);
        let mut w = builder.writer(id, level);
        for (k, r, d) in &rows {
            w.push(k, r, *d).unwrap();
        }
        let (bytes, meta) = w.finish().unwrap();
        let key = format!("seg/{id}.sbseg");
        store.put(&key, bytes).unwrap();
        RowMergeFile {
            key,
            byte_size: meta.byte_size,
            footer: Some(meta.footer),
            min_key: meta.min_key,
            max_key: meta.max_key,
            dedup_min_key: None,
            dedup_max_key: None,
        }
    }

    fn run_all(
        store: &MemoryObjectStore,
        spec: RowMergeSpec,
    ) -> (Vec<(Vec<u8>, RowMergeMeta)>, RowMergeStats, RowMergeIo) {
        let mut job = RowMergeJob::new(spec).unwrap();
        let mut outputs = Vec::new();
        let mut supplied = Vec::new();
        loop {
            match job.step(std::mem::take(&mut supplied)).unwrap() {
                RowMergeStep::Need(reqs) => {
                    for r in reqs {
                        let bytes = store.get_range(&r.key, r.offset, r.len as usize).unwrap();
                        supplied.push((r, bytes));
                    }
                }
                RowMergeStep::Fold(..) => unreachable!("not asked for"),
                RowMergeStep::Output(bytes, meta) => outputs.push((bytes, *meta)),
                RowMergeStep::Done(stats) => return (outputs, stats, job.io()),
            }
        }
    }

    fn decode_outputs(outputs: &[(Vec<u8>, RowMergeMeta)]) -> Vec<DocRow> {
        let mut out = Vec::new();
        for (bytes, meta) in outputs {
            let store = MemoryObjectStore::new();
            store.put(&meta.id, bytes.clone()).unwrap();
            let footer = SegmentReader::read_footer(&store, &meta.id).unwrap();
            for row in SegmentReader::iter_rows_with_doc_ids(&store, meta.id.clone(), footer) {
                out.push(row.unwrap());
            }
        }
        out
    }

    /// Blocks out of place made the read-ahead window end before it began.
    #[test]
    fn a_segment_whose_blocks_are_out_of_place_is_refused() {
        let store = MemoryObjectStore::new();
        let rows = (0..40u64)
            .map(|i| (RowKey::new("Issue", format!("i-{i:04}")), make_row(1, &"x".repeat(200), &[], false), Some(i)))
            .collect();
        let mut file = write_seg(&store, "a", 0, rows);
        let loc = file.footer.unwrap();
        let bytes = store.get(&file.key).unwrap();
        let footer = SegmentReader::read_footer(&store, &file.key).unwrap();
        assert!(footer.data_blocks.len() > 2);
        type Damage = fn(&mut SegmentFooter);
        let damages: [Damage; 3] = [
            |f| f.data_blocks.swap(0, 1),
            |f| f.data_blocks[1].offset = u64::MAX,
            |f| f.data_blocks[2].offset = f.data_blocks[1].offset,
        ];
        for damage in damages {
            let mut bad = footer.clone();
            damage(&mut bad);
            let encoded = bad.encode();
            let mut data = bytes[..loc.offset as usize].to_vec();
            data.extend_from_slice(&encoded);
            file.footer = Some(FooterLoc { offset: loc.offset, len: encoded.len() as u32, crc32: crc32fast::hash(&encoded) });
            store.put(&file.key, data).unwrap();
            let spec = serde_json::json!({
                "inputs": [[&file]], "targetLevel": 1, "maxSegmentBytes": 8192, "readAheadBytes": 4096, "idPrefix": "out",
            });
            let spec: RowMergeSpec = serde_json::from_value(spec).unwrap();
            let mut job = RowMergeJob::new(spec).unwrap();
            let RowMergeStep::Need(reqs) = job.step(Vec::new()).unwrap() else { panic!("asks for the footer") };
            let supplied = reqs.into_iter().map(|r| {
                let b = store.get_range(&r.key, r.offset, r.len as usize).unwrap();
                (r, b)
            });
            let err = job.step(supplied.collect()).err().expect("damaged");
            assert!(matches!(err, Error::CorruptSegment(_)), "{err}");
        }
    }

    #[test]
    fn streaming_merge_splits_outputs_under_cap_and_matches_resumed_slices() {
        let store = MemoryObjectStore::new();
        let mut lower_rows = Vec::new();
        let mut upper_rows = Vec::new();
        let payload = "x".repeat(400);
        for i in 0..80u64 {
            let k = RowKey {
                model: "Issue".into(),
                id: format!("i-{i:04}"),
            };
            lower_rows.push((k.clone(), make_row(1, &format!("old-{i}-{payload}"), &["team:a"], false), Some(i)));
            if i % 3 == 0 {
                upper_rows.push((
                    k,
                    make_row(2, &format!("new-{i}-{payload}"), &["team:a"], i % 9 == 0),
                    Some(1000 + i),
                ));
            }
        }
        // Add dedup rows in upper segment to verify user/dedup split.
        for i in 0..10u64 {
            let k = RowKey {
                model: DEDUP_MODEL.into(),
                id: format!("ev-{i:04}"),
            };
            upper_rows.push((k, make_row(i + 1, "", &[], false), None));
        }
        upper_rows.sort_by(|a, b| a.0.cmp(&b.0));

        let lower_file = write_seg(&store, "l1-0", 1, lower_rows);
        let upper_file = write_seg(&store, "l0-0", 0, upper_rows);

        let max_seg = 8 * 1024u64;
        let base_spec = RowMergeSpec {
            inputs: vec![vec![lower_file], vec![upper_file]],
            target_level: 1,
            schema_version: 1,
            block_size: Some(1024),
            max_segment_bytes: max_seg,
            read_ahead_bytes: 4 * 1024,
            max_sync_groups: 64,
            id_prefix: "seg-l1-test".into(),
            start_output_num: 0,
            tombstone_watermark: 2,
            prune_tombstones: true,
            deeper_ranges: vec![],
            dedup_before_seq: Some(3),
            dedup_before_created_at_ms: None,
            compact_builtin_crdts: false,
            schema: None,
            host_folds: false,
            resume_after_key: None,
        };

        // 1. Run whole in one go.
        let (whole_outputs, whole_stats, io) = run_all(&store, base_spec.clone());
        assert!(whole_outputs.len() >= 3, "expected multiple split outputs, got {}", whole_outputs.len());
        assert!(io.peak_window_bytes <= 8 * 1024);
        for (bytes, meta) in &whole_outputs {
            if meta.row_count > 1 {
                assert!(
                    bytes.len() as u64 <= max_seg,
                    "output {} exceeded cap: {} > {}",
                    meta.id,
                    bytes.len(),
                    max_seg
                );
            }
        }
        let whole_rows = decode_outputs(&whole_outputs);
        assert_eq!(whole_stats.expired_dedups, 3);
        assert!(whole_stats.pruned_tombstones > 0);
        // Verify dedup rows are strictly separated from user rows.
        for (_, meta) in &whole_outputs {
            let min_sys = is_system_model(&meta.min_key.as_ref().unwrap().model);
            let max_sys = is_system_model(&meta.max_key.as_ref().unwrap().model);
            assert_eq!(min_sys, max_sys);
        }

        // 2. Run pausing after EVERY SINGLE output segment, resuming from `meta.max_key`.
        let mut resumed_outputs = Vec::new();
        let mut resume_after: Option<RowKey> = None;
        let mut next_num = 0usize;
        loop {
            let mut spec = base_spec.clone();
            spec.resume_after_key = resume_after.clone();
            spec.start_output_num = next_num;
            let mut job = RowMergeJob::new(spec).unwrap();
            let mut supplied = Vec::new();
            let mut produced = false;
            let done = loop {
                match job.step(std::mem::take(&mut supplied)).unwrap() {
                    RowMergeStep::Need(reqs) => {
                        for r in reqs {
                            let bytes = store.get_range(&r.key, r.offset, r.len as usize).unwrap();
                            supplied.push((r, bytes));
                        }
                    }
                    RowMergeStep::Fold(..) => unreachable!("not asked for"),
                    RowMergeStep::Output(bytes, meta) => {
                        resume_after = meta.max_key.clone();
                        next_num = job.next_output_num();
                        resumed_outputs.push((bytes, *meta));
                        produced = true;
                        break false;
                    }
                    RowMergeStep::Done(_) => break true,
                }
            };
            if done && !produced {
                break;
            }
        }

        assert_eq!(resumed_outputs.len(), whole_outputs.len());
        let resumed_rows = decode_outputs(&resumed_outputs);
        assert_eq!(resumed_rows, whole_rows);
        for (a, b) in whole_outputs.iter().zip(resumed_outputs.iter()) {
            assert_eq!(a.1.id, b.1.id);
            assert_eq!(a.1.min_key, b.1.min_key);
            assert_eq!(a.1.max_key, b.1.max_key);
            assert_eq!(a.1.row_count, b.1.row_count);
            assert_eq!(a.0, b.0, "segment {} bytes must be byte-identical across resume", a.1.id);
        }
    }
}
