//! Resumable, I/O-free index compaction (RFC 0003 section 8.2), the form of
//! [`super::merge_index_files`] a host with asynchronous storage drives: the
//! server's index compaction (tiered runs) and reindex (`@syncbase/runtime`).
//!
//! [`IndexMergeJob::step`] returns [`MergeStep::Need`] with byte ranges, the
//! host fetches every one of them (one round trip) and calls `step` again
//! with exactly those bytes; [`MergeStep::Output`] hands over a finished
//! output file to upload before the next `step`; [`MergeStep::Done`] ends
//! the job. No request covers a whole object: trailers come from
//! [`MergeFile::byte_size`], footers from trailers, blocks from footers.
//!
//! Rounds: trailers, footers (both skipped for files in the [`FooterCache`]),
//! the `__del` blocks of every delete source, then data blocks. An input is
//! read in windows of adjacent blocks of at most
//! [`IndexMergeSpec::read_ahead_bytes`] (one range request each), and a key
//! is merged once every input holding it has all of its blocks.
//!
//! Memory: per input one read-ahead window plus the blocks of the key being
//! merged (a list longer than a window stays whole in memory, as it does in
//! the writer, which buffers one list's encoded frames because its posting
//! count precedes it), the delete set, and the output file being written
//! (cut at [`IndexMergeSpec::target_file_bytes`] after a list).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::block::{IndexBlock, ListCursor};
use super::docset64::DocSet64;
use super::file::{
    IndexFileMeta, IndexFooter, IndexReader, IndexTrailer, IndexWriter, DEFAULT_INDEX_BLOCK_SIZE,
    DEFAULT_INDEX_FILE_BYTES, INDEX_MAGIC, INDEX_TRAILER_LEN,
};
use super::frame::DELETE_INDEX;
use super::runs::DeleteKeep;
use super::merge::{merge_list, DeleteSets, ListFrames, MergeOptions, MergeStats, MergedFiles};
use crate::block_transform::BlockTransformerRef;
use crate::error::{Error, Result};
use crate::query::index_exec::{BlockRequest, FooterCache};
use crate::segment::PostingKey;

/// Default read-ahead window per input (256 KB, as row compaction).
pub const DEFAULT_MERGE_READ_AHEAD_BYTES: u64 = 256 * 1024;

/// Maximum delete-source footers held in memory in one batch.
const DELETE_FOOTER_BATCH: usize = 32;
/// Above this many total input files, finished file footers are evicted from
/// the job's cache so footer memory stays O(chains) at arbitrary scale.
const MAX_RETAINED_FOOTERS: usize = 32;

/// One index file a job reads: its object key, size and footer location
/// (`IndexFileMeta::footer`), so the job never reads a trailer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeFile {
    pub key: String,
    pub byte_size: u64,
    pub footer: crate::manifest::FooterLoc,
    /// Largest posting key in this file, used to skip whole files without
    /// fetching their footers when resuming from `resume_after_key`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_key: Option<PostingKey>,
}

impl MergeFile {
    /// The job's view of an index file.
    pub fn of(f: &IndexFileMeta) -> Self {
        Self {
            key: super::index_object_key(&f.id),
            byte_size: f.byte_size,
            footer: f.footer,
            max_key: Some(f.max_key.clone()),
        }
    }

    fn trailer(&self) -> IndexTrailer {
        IndexTrailer {
            footer_offset: self.footer.offset,
            footer_len: self.footer.len,
            footer_crc32: self.footer.crc32,
            version: super::file::INDEX_VERSION,
        }
    }
}

fn default_target() -> u64 {
    DEFAULT_INDEX_FILE_BYTES as u64
}

fn default_read_ahead() -> u64 {
    DEFAULT_MERGE_READ_AHEAD_BYTES
}

/// What to merge and how.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexMergeSpec {
    /// Inputs oldest first. Each input is a chain of files with disjoint,
    /// ascending key ranges (the files of one run), read back to back.
    pub inputs: Vec<Vec<MergeFile>>,
    /// Every file whose `__del` lists make up the delete set: all files of
    /// the index, inputs included.
    #[serde(default)]
    pub delete_sources: Vec<MergeFile>,
    /// Models whose `__del` lists are read.
    #[serde(default)]
    pub models: Vec<String>,
    #[serde(default = "default_target")]
    pub target_file_bytes: u64,
    #[serde(default)]
    pub analyzers: BTreeMap<String, String>,
    /// See [`MergeOptions::keep_deletes`]; requires `delete_sources` to be
    /// every file of the index.
    #[serde(default)]
    pub keep_deletes: Option<DeleteKeep>,
    /// See [`MergeOptions::interleave`].
    #[serde(default)]
    pub interleave: bool,
    #[serde(default = "default_read_ahead")]
    pub read_ahead_bytes: u64,
    /// Output files are named `<idPrefix>-<n>` (n from 1).
    pub id_prefix: String,
    /// Resume strictly after this key: skips input files and blocks `<= key`
    /// without reading them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_after_key: Option<PostingKey>,
    /// Output files already cut before this slice; next output is numbered
    /// `start_output_num + 1`.
    #[serde(default)]
    pub start_output_num: usize,
}

/// I/O a job requested.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeIo {
    pub rounds: u32,
    pub requests: u64,
    pub bytes: u64,
    /// Largest number of block bytes held at once (inputs' windows and the
    /// blocks of the key being merged), excluding the output file.
    pub peak_block_bytes: u64,
}

pub enum MergeStep {
    /// Fetch every range and call [`IndexMergeJob::step`] with them. Empty
    /// when the job paused after its step limit
    /// ([`IndexMergeJob::with_step_limit`]): call `step` with no ranges.
    Need(Vec<BlockRequest>),
    /// A finished output file: upload it, then call `step` with no ranges.
    Output(Vec<u8>, Box<IndexFileMeta>),
    Done(MergeStats),
}

#[derive(Debug, Clone)]
enum Pending {
    Footer(String),
    Delete {
        file: String,
        block: usize,
    },
    Data {
        chain: usize,
        file: usize,
        first: usize,
        last: usize,
    },
}

struct Loaded {
    block: IndexBlock,
    bytes: u64,
}

struct Chain {
    files: Vec<MergeFile>,
    /// Current file index (`files.len()` when exhausted).
    file_idx: usize,
    /// Footer of `files[file_idx]` only; dropped as soon as `file_idx` finishes.
    footer: Option<Arc<IndexFooter>>,
    /// Next block index to request in `files[file_idx]`.
    next_block: usize,
    queue: VecDeque<Loaded>,
    /// Position of the next list in the front block.
    list_pos: usize,
}

impl Chain {
    fn new(files: Vec<MergeFile>, resume_after: Option<&PostingKey>) -> Self {
        let mut c = Self {
            files,
            file_idx: 0,
            footer: None,
            next_block: 0,
            queue: VecDeque::new(),
            list_pos: 0,
        };
        c.skip_completed_files(resume_after);
        c
    }

    fn skip_completed_files(&mut self, resume_after: Option<&PostingKey>) {
        if let Some(rk) = resume_after {
            while self.file_idx < self.files.len() {
                if self.files[self.file_idx]
                    .max_key
                    .as_ref()
                    .is_some_and(|m| m <= rk)
                {
                    self.file_idx += 1;
                } else {
                    break;
                }
            }
        }
    }

    /// Attach `footer` for `files[file_idx]`, advancing past blocks `<= resume_after`.
    /// Returns the key of a finished file if the entire file was skipped/empty.
    fn attach_footer(
        &mut self,
        footer: Arc<IndexFooter>,
        resume_after: Option<&PostingKey>,
    ) -> Option<String> {
        let start = match resume_after {
            Some(rk) => footer.blocks.partition_point(|b| b.last_key <= *rk),
            None => 0,
        };
        if start >= footer.blocks.len() {
            let done_key = self.files[self.file_idx].key.clone();
            self.footer = None;
            self.next_block = 0;
            self.file_idx += 1;
            self.skip_completed_files(resume_after);
            return Some(done_key);
        }
        self.footer = Some(footer);
        self.next_block = start;
        None
    }

    /// Advance past the current file when all its blocks have been consumed.
    /// Returns the finished file's key if advanced.
    fn maybe_finish_file(&mut self, resume_after: Option<&PostingKey>) -> Option<String> {
        if !self.queue.is_empty() {
            return None;
        }
        let exhausted = self
            .footer
            .as_ref()
            .is_some_and(|f| self.next_block >= f.blocks.len());
        if exhausted {
            let done_key = self.files[self.file_idx].key.clone();
            self.footer = None;
            self.next_block = 0;
            self.file_idx += 1;
            self.skip_completed_files(resume_after);
            return Some(done_key);
        }
        None
    }

    /// Trim leading lists with `key <= resume_after` from `queue`.
    fn trim_resumed(&mut self, resume_after: Option<&PostingKey>) {
        let Some(rk) = resume_after else {
            return;
        };
        while let Some(front) = self.queue.front() {
            let lists = front.block.lists();
            while self.list_pos < lists.len() && lists[self.list_pos].key <= *rk {
                self.list_pos += 1;
            }
            if self.list_pos < lists.len() {
                break;
            }
            self.queue.pop_front();
            self.list_pos = 0;
        }
    }

    /// True when the next unread block straddles `resume_after`, so it must be
    /// decoded before `next_key()` can be compared with other chains.
    fn needs_resume_block(&self, resume_after: Option<&PostingKey>) -> bool {
        let Some(rk) = resume_after else {
            return false;
        };
        if !self.queue.is_empty() {
            return false;
        }
        self.footer
            .as_ref()
            .and_then(|f| f.blocks.get(self.next_block))
            .is_some_and(|b| b.first_key <= *rk)
    }

    /// The next key this chain yields, from loaded data or the current file's footer.
    fn next_key(&self) -> Option<&PostingKey> {
        if let Some(front) = self.queue.front() {
            return Some(&front.block.lists()[self.list_pos].key);
        }
        let footer = self.footer.as_ref()?;
        footer.blocks.get(self.next_block).map(|b| &b.first_key)
    }

    /// Blocks of the current file still to request so that every block
    /// holding `key` is loaded: `(first, last)` inclusive, or `None`.
    fn missing_for(&self, key: &PostingKey) -> Option<(usize, usize)> {
        let footer = self.footer.as_ref()?;
        let b = self.next_block;
        let mut last = None;
        let mut i = b;
        while i < footer.blocks.len() && footer.blocks[i].first_key <= *key {
            last = Some(i);
            i += 1;
        }
        last.map(|l| (b, l))
    }

    fn held_bytes(&self) -> u64 {
        self.queue.iter().map(|l| l.bytes).sum()
    }

    /// Take the frames of `key` (the chain's next key, fully loaded).
    fn take(&mut self, key: &PostingKey) -> ListFrames {
        let mut out = ListFrames::new();
        while let Some(front) = self.queue.front() {
            let lists = front.block.lists();
            let Some(list) = lists.get(self.list_pos).filter(|l| l.key == *key) else {
                break;
            };
            out.extend(
                front
                    .block
                    .frames(list)
                    .into_iter()
                    .map(|f| (f.header, f.body.to_vec())),
            );
            if self.list_pos + 1 < lists.len() {
                self.list_pos += 1;
                break;
            }
            self.queue.pop_front();
            self.list_pos = 0;
        }
        out
    }
}

/// A resumable merge of index files. See the module docs.
pub struct IndexMergeJob {
    spec: IndexMergeSpec,
    opts: MergeOptions,
    cache: FooterCache,
    /// When true (large merges), drop finished file footers from `cache` so
    /// footer memory stays bounded by the number of open chains.
    evict_footers: bool,
    outstanding: BTreeMap<BlockRequest, Pending>,
    deletes_loaded: bool,
    /// Next batch offset into `spec.delete_sources`.
    delete_cursor: usize,
    del_blocks: BTreeMap<(String, usize), IndexBlock>,
    deleted: DeleteSets,
    chains: Vec<Chain>,
    writer: IndexWriter,
    out_n: usize,
    stats: MergeStats,
    ready: VecDeque<(Vec<u8>, IndexFileMeta)>,
    io: MergeIo,
    finished: bool,
    failed: bool,
    /// Output bytes after which a step pauses ([`Self::with_step_limit`]).
    step_limit: Option<usize>,
}

/// Id of the `n`th output file (from 1) of a job.
fn output_id(spec: &IndexMergeSpec, n: usize) -> String {
    format!("{}-{n}", spec.id_prefix)
}

impl IndexMergeJob {
    /// Read the inputs and store the outputs through `transformer`
    /// (default: [`crate::IdentityBlockTransformer`]). Set before the first
    /// [`Self::step`].
    pub fn with_block_transformer(mut self, transformer: BlockTransformerRef) -> Self {
        debug_assert!(self.writer.is_empty() && self.out_n == 0, "set before the first step");
        self.writer = self.next_writer(&transformer);
        self.opts.block_transformer = transformer;
        self
    }

    /// The writer of the output file after the `out_n` cut so far.
    fn next_writer(&self, transformer: &BlockTransformerRef) -> IndexWriter {
        IndexWriter::new(
            DEFAULT_INDEX_BLOCK_SIZE,
            output_id(&self.spec, self.out_n + 1),
            transformer.clone(),
        )
    }

    /// Pause a step (an empty [`MergeStep::Need`]) once it wrote about
    /// `bytes` of output, so a host stepping the job between other work
    /// bounds each step even when every block it needs is loaded.
    pub fn with_step_limit(mut self, bytes: usize) -> Self {
        self.step_limit = Some(bytes.max(1));
        self
    }

    /// A job over `spec`. Trailers and footers already in `cache` are not
    /// read again. The job copies them and never adds to `cache`: its inputs
    /// leave the index when it is done, so a merge leaves a footer cache of
    /// queries as it was.
    pub fn new(spec: IndexMergeSpec, cache: &FooterCache) -> Result<Self> {
        if spec.interleave && !spec.delete_sources.is_empty() {
            // Runs of a reindex hold no `__del` lists; refuse ambiguous jobs.
            return Err(Error::Validation(
                "index merge: interleave is for reindex runs (no delete sources)".into(),
            ));
        }
        for f in spec.inputs.iter().flatten().chain(&spec.delete_sources) {
            if f.byte_size < (INDEX_MAGIC.len() + INDEX_TRAILER_LEN) as u64 {
                return Err(Error::Validation(format!(
                    "index file '{}' too small ({} bytes)",
                    f.key, f.byte_size
                )));
            }
        }
        let opts = MergeOptions {
            target_file_bytes: usize::try_from(spec.target_file_bytes).unwrap_or(usize::MAX),
            block_size: DEFAULT_INDEX_BLOCK_SIZE,
            analyzers: spec.analyzers.clone(),
            keep_deletes: spec.keep_deletes.clone(),
            interleave: spec.interleave,
            block_transformer: BlockTransformerRef::default(),
        };
        let total_files =
            spec.inputs.iter().map(Vec::len).sum::<usize>() + spec.delete_sources.len();
        let evict_footers = total_files > MAX_RETAINED_FOOTERS;
        let mut keep = FooterCache::default();
        if !evict_footers {
            for f in spec.inputs.iter().flatten().chain(&spec.delete_sources) {
                if let Some(footer) = cache.index.get(&f.key) {
                    keep.index.insert(f.key.clone(), footer.clone());
                }
            }
        }
        let chains = spec
            .inputs
            .iter()
            .cloned()
            .map(|files| Chain::new(files, spec.resume_after_key.as_ref()))
            .collect();
        let out_n = spec.start_output_num;
        let writer = IndexWriter::new(
            DEFAULT_INDEX_BLOCK_SIZE,
            output_id(&spec, out_n + 1),
            BlockTransformerRef::default(),
        );
        Ok(Self {
            opts,
            cache: keep,
            evict_footers,
            outstanding: BTreeMap::new(),
            deletes_loaded: spec.delete_sources.is_empty(),
            delete_cursor: 0,
            del_blocks: BTreeMap::new(),
            deleted: DeleteSets::new(),
            chains,
            writer,
            out_n,
            stats: MergeStats::default(),
            ready: VecDeque::new(),
            io: MergeIo::default(),
            finished: false,
            failed: false,
            step_limit: None,
            spec,
        })
    }

    pub fn io(&self) -> MergeIo {
        self.io
    }

    pub fn stats(&self) -> MergeStats {
        self.stats
    }

    /// Output files cut so far (`start_output_num` for a resumed slice).
    pub fn cut_count(&self) -> usize {
        self.out_n
    }

    /// Ids in the delete set (once loaded).
    pub fn deleted_count(&self) -> u64 {
        self.deleted.values().map(DocSet64::len).sum()
    }

    /// Trailers and footers read so far, for a host that keeps a footer
    /// cache for its merges.
    pub fn footer_cache(&self) -> &FooterCache {
        &self.cache
    }

    /// Advance with the ranges of the previous [`MergeStep::Need`] (all of
    /// them, nothing else). Any error is final.
    pub fn step(&mut self, supplied: Vec<(BlockRequest, Vec<u8>)>) -> Result<MergeStep> {
        if self.failed {
            return Err(Error::Validation("index merge already failed".into()));
        }
        let r = self.step_inner(supplied);
        if r.is_err() {
            self.failed = true;
        }
        r
    }

    fn step_inner(&mut self, supplied: Vec<(BlockRequest, Vec<u8>)>) -> Result<MergeStep> {
        for (req, bytes) in supplied {
            let Some(pending) = self.outstanding.remove(&req) else {
                return Err(Error::Validation(format!(
                    "index merge: range {}@{}+{} was not requested",
                    req.key, req.offset, req.len
                )));
            };
            if bytes.len() as u64 != req.len {
                return Err(Error::Validation(format!(
                    "index merge: range {}@{}+{} supplied with {} bytes",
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
                "index merge: {} requested ranges were not supplied",
                self.outstanding.len()
            )));
        }
        let mut written = 0usize;
        loop {
            if let Some((bytes, meta)) = self.ready.pop_front() {
                return Ok(MergeStep::Output(bytes, Box::new(meta)));
            }
            if self.finished {
                return Ok(MergeStep::Done(self.stats));
            }
            if !self.deletes_loaded {
                let need = self.load_delete_batch()?;
                if !need.is_empty() {
                    return Ok(self.need(need));
                }
                continue;
            }
            let need = self.ensure_chain_footers()?;
            if !need.is_empty() {
                return Ok(self.need(need));
            }
            // If any chain's next unread block straddles `resume_after_key`,
            // load it before picking the global min key across chains.
            let resume_after = self.spec.resume_after_key.clone();
            let straddling: Vec<(usize, usize)> = (0..self.chains.len())
                .filter(|&i| self.chains[i].needs_resume_block(resume_after.as_ref()))
                .map(|i| (i, self.chains[i].next_block))
                .collect();
            if !straddling.is_empty() {
                let mut need = Vec::with_capacity(straddling.len());
                for (i, b) in straddling {
                    need.push(self.request_window(i, b, b));
                }
                return Ok(self.need(need));
            }
            let Some(key) = self
                .chains
                .iter()
                .filter_map(Chain::next_key)
                .min()
                .cloned()
            else {
                if !self.writer.is_empty() {
                    self.cut()?;
                }
                self.finished = true;
                continue;
            };
            let missing: Vec<(usize, (usize, usize))> = (0..self.chains.len())
                .filter(|&i| self.chains[i].next_key() == Some(&key))
                .filter_map(|i| self.chains[i].missing_for(&key).map(|r| (i, r)))
                .collect();
            if !missing.is_empty() {
                let mut need = Vec::new();
                for (i, (first, last)) in missing {
                    need.push(self.request_window(i, first, last));
                }
                // Idle inputs fetch their next window in the same round.
                for i in 0..self.chains.len() {
                    let c = &self.chains[i];
                    if c.queue.is_empty()
                        && c.footer
                            .as_ref()
                            .is_some_and(|f| c.next_block < f.blocks.len())
                        && c.next_key() != Some(&key)
                    {
                        let b = c.next_block;
                        need.push(self.request_window(i, b, b));
                    }
                }
                return Ok(self.need(need));
            }
            let mut frames = Vec::with_capacity(self.chains.len());
            for c in &mut self.chains {
                if c.next_key() == Some(&key) {
                    frames.push(c.take(&key));
                    if let Some(done_key) = c.maybe_finish_file(resume_after.as_ref()) {
                        if self.evict_footers {
                            self.cache.index.remove(&done_key);
                        }
                    }
                } else {
                    frames.push(ListFrames::new());
                }
            }
            let before = self.writer.size();
            merge_list(
                &key,
                frames,
                &self.deleted,
                &self.opts,
                &mut self.writer,
                &mut self.stats,
            )?;
            written += self.writer.size().saturating_sub(before);
            if !self.writer.is_empty() && self.writer.size() >= self.opts.target_file_bytes {
                self.cut()?;
            }
            if self.step_limit.is_some_and(|limit| written >= limit) {
                return Ok(MergeStep::Need(Vec::new()));
            }
        }
    }

    fn cut(&mut self) -> Result<()> {
        self.out_n += 1;
        let next = self.next_writer(&self.opts.block_transformer);
        let done = std::mem::replace(&mut self.writer, next);
        let (bytes, meta) = done.finish(self.opts.analyzers.clone())?;
        self.stats.files_written += 1;
        self.ready.push_back((bytes, meta));
        Ok(())
    }

    fn need(&mut self, reqs: Vec<(BlockRequest, Pending)>) -> MergeStep {
        self.io.rounds += 1;
        let mut out = Vec::with_capacity(reqs.len());
        for (req, pending) in reqs {
            self.io.requests += 1;
            self.io.bytes += req.len;
            self.outstanding.insert(req.clone(), pending);
            out.push(req);
        }
        MergeStep::Need(out)
    }

    /// Request blocks `first..=last` of chain `i`'s current file, extended
    /// by read-ahead within the file, and advance its block cursor.
    fn request_window(&mut self, i: usize, first: usize, last: usize) -> (BlockRequest, Pending) {
        let read_ahead = self.spec.read_ahead_bytes.max(1);
        let c = &mut self.chains[i];
        let f = c.file_idx;
        debug_assert_eq!(c.next_block, first);
        let key = c.files[f].key.clone();
        let blocks = &c.footer.as_ref().expect("chain footer loaded").blocks;
        let mut end = last;
        let span =
            |a: usize, z: usize| blocks[z].offset + u64::from(blocks[z].len) - blocks[a].offset;
        while end + 1 < blocks.len() && span(first, end + 1) <= read_ahead {
            end += 1;
        }
        let req = BlockRequest {
            key,
            offset: blocks[first].offset,
            len: span(first, end),
        };
        c.next_block = end + 1;
        (
            req,
            Pending::Data {
                chain: i,
                file: f,
                first,
                last: end,
            },
        )
    }

    fn absorb(&mut self, pending: Pending, req: &BlockRequest, bytes: Vec<u8>) -> Result<()> {
        match pending {
            Pending::Footer(key) => {
                let t = self
                    .find_file(&key)
                    .map(MergeFile::trailer)
                    .ok_or_else(|| Error::Validation(format!("index merge: no input '{key}'")))?;
                let footer =
                    IndexReader::decode_footer_with(&bytes, &t, &key, &self.opts.block_transformer)?;
                self.cache.index.insert(key, Arc::new(footer));
            }
            Pending::Delete { file, block } => {
                let entry = &self.cache.index[&file].blocks[block];
                let decoded =
                    IndexReader::decode_block_with(&bytes, entry, &file, &self.opts.block_transformer)?;
                self.del_blocks.insert((file, block), decoded);
            }
            Pending::Data {
                chain,
                file,
                first,
                last,
            } => {
                let resume_after = self.spec.resume_after_key.clone();
                let c = &mut self.chains[chain];
                debug_assert_eq!(c.file_idx, file);
                let key = c.files[file].key.clone();
                let footer = c.footer.as_ref().expect("chain footer loaded").clone();
                for b in first..=last {
                    let e = &footer.blocks[b];
                    let start = (e.offset - req.offset) as usize;
                    let slice = &bytes[start..start + e.len as usize];
                    c.queue.push_back(Loaded {
                        block: IndexReader::decode_block_with(
                            slice,
                            e,
                            &key,
                            &self.opts.block_transformer,
                        )?,
                        bytes: u64::from(e.len),
                    });
                }
                c.trim_resumed(resume_after.as_ref());
                if let Some(done_key) = c.maybe_finish_file(resume_after.as_ref()) {
                    if self.evict_footers {
                        self.cache.index.remove(&done_key);
                    }
                }
                let held: u64 = self.chains.iter().map(Chain::held_bytes).sum();
                self.io.peak_block_bytes = self.io.peak_block_bytes.max(held);
            }
        }
        Ok(())
    }

    fn find_file(&self, key: &str) -> Option<&MergeFile> {
        self.spec
            .inputs
            .iter()
            .flatten()
            .chain(&self.spec.delete_sources)
            .find(|f| f.key == key)
    }

    /// Lazily load footers for the currently active file of each chain that
    /// does not yet have one.
    fn ensure_chain_footers(&mut self) -> Result<Vec<(BlockRequest, Pending)>> {
        let resume_after = self.spec.resume_after_key.clone();
        let mut need = Vec::new();
        let mut requested = BTreeSet::new();
        for c in &mut self.chains {
            loop {
                if !c.queue.is_empty() || c.footer.is_some() || c.file_idx >= c.files.len() {
                    break;
                }
                let f = &c.files[c.file_idx];
                if let Some(footer) = self.cache.index.get(&f.key).cloned() {
                    if let Some(done_key) = c.attach_footer(footer, resume_after.as_ref()) {
                        if self.evict_footers {
                            self.cache.index.remove(&done_key);
                        }
                        continue;
                    }
                    break;
                }
                if requested.insert(f.key.clone()) {
                    let (offset, len) = IndexReader::footer_range(&f.trailer(), f.byte_size)?;
                    need.push((
                        BlockRequest {
                            key: f.key.clone(),
                            offset,
                            len: len as u64,
                        },
                        Pending::Footer(f.key.clone()),
                    ));
                }
                break;
            }
        }
        Ok(need)
    }

    /// Load `__del` blocks of `spec.delete_sources` in bounded batches of
    /// [`DELETE_FOOTER_BATCH`] files so footer memory stays O(1) even when
    /// many runs carry delete entries.
    fn load_delete_batch(&mut self) -> Result<Vec<(BlockRequest, Pending)>> {
        let end = (self.delete_cursor + DELETE_FOOTER_BATCH).min(self.spec.delete_sources.len());
        let batch = &self.spec.delete_sources[self.delete_cursor..end];

        // 1. Fetch missing footers for this batch (plus, on the first batch of
        // a small merge, fetch the first active chain footers in the same round
        // to avoid an extra round trip).
        let mut footer_need = Vec::new();
        let mut seen_keys = BTreeSet::new();
        for f in batch {
            if !self.cache.index.contains_key(&f.key) && seen_keys.insert(f.key.clone()) {
                let (offset, len) = IndexReader::footer_range(&f.trailer(), f.byte_size)?;
                footer_need.push((
                    BlockRequest {
                        key: f.key.clone(),
                        offset,
                        len: len as u64,
                    },
                    Pending::Footer(f.key.clone()),
                ));
            }
        }
        if !footer_need.is_empty() {
            return Ok(footer_need);
        }

        // 2. Fetch missing `__del` blocks for this batch.
        let mut need = Vec::new();
        let mut wanted: Vec<(String, PostingKey, Vec<usize>)> = Vec::new();
        for f in batch {
            let footer = &self.cache.index[&f.key];
            for m in &self.spec.models {
                let key = PostingKey::index(m.as_str(), DELETE_INDEX, "");
                let blocks: Vec<usize> = footer
                    .blocks_for_key(&key)
                    .iter()
                    .map(|b| b.block)
                    .collect();
                for &b in &blocks {
                    // Lists of several models can share a block: request it once.
                    let requested = need
                        .iter()
                        .any(|(_, p)| matches!(p, Pending::Delete { file, block } if *file == f.key && *block == b));
                    if !requested && !self.del_blocks.contains_key(&(f.key.clone(), b)) {
                        let e = &footer.blocks[b];
                        need.push((
                            BlockRequest {
                                key: f.key.clone(),
                                offset: e.offset,
                                len: u64::from(e.len),
                            },
                            Pending::Delete {
                                file: f.key.clone(),
                                block: b,
                            },
                        ));
                    }
                }
                if !blocks.is_empty() {
                    wanted.push((f.key.clone(), key, blocks));
                }
            }
        }
        if !need.is_empty() {
            return Ok(need);
        }
        for (file, key, blocks) in wanted {
            let loaded: Vec<&IndexBlock> = blocks
                .iter()
                .map(|b| &self.del_blocks[&(file.clone(), *b)])
                .collect();
            let mut cursor = ListCursor::from_blocks(loaded, &key);
            let set = self.deleted.entry(key.model.clone()).or_default();
            for p in cursor.collect_all()? {
                set.insert(p.doc_id);
            }
        }
        self.del_blocks.clear();
        if self.evict_footers {
            for f in batch {
                self.cache.index.remove(&f.key);
            }
        }
        self.delete_cursor = end;
        if self.delete_cursor >= self.spec.delete_sources.len() {
            self.deleted.retain(|_, s| !s.is_empty());
            self.deletes_loaded = true;
        }
        Ok(Vec::new())
    }
}

/// Run a job to completion over a synchronous [`crate::storage::ObjectStore`]
/// (tests and native hosts): fetch every requested range and collect the
/// outputs. Returns the outputs, the stats and the I/O counters.
pub fn run_merge_job<O: crate::storage::ObjectStore + ?Sized>(
    job: &mut IndexMergeJob,
    store: &O,
) -> Result<(MergedFiles, MergeStats)> {
    let mut outputs = Vec::new();
    let mut supplied = Vec::new();
    loop {
        match job.step(std::mem::take(&mut supplied))? {
            MergeStep::Need(reqs) => {
                for r in reqs {
                    let bytes = store.get_range(&r.key, r.offset, r.len as usize)?;
                    supplied.push((r, bytes));
                }
            }
            MergeStep::Output(bytes, meta) => outputs.push((bytes, *meta)),
            MergeStep::Done(stats) => return Ok((outputs, stats)),
        }
    }
}
