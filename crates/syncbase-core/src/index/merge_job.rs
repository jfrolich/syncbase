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

/// One index file a job reads: its object key, size and footer location
/// (`IndexFileMeta::footer`), so the job never reads a trailer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeFile {
    pub key: String,
    pub byte_size: u64,
    pub footer: crate::manifest::FooterLoc,
}

impl MergeFile {
    /// The job's view of an index file.
    pub fn of(f: &IndexFileMeta) -> Self {
        Self {
            key: super::index_object_key(&f.id),
            byte_size: f.byte_size,
            footer: f.footer,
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
    files: Vec<(String, Arc<IndexFooter>)>,
    /// Next block to request: `(file, block)`, with `file == files.len()`
    /// once everything was requested.
    frontier: (usize, usize),
    queue: VecDeque<Loaded>,
    /// Position of the next list in the front block.
    list_pos: usize,
}

impl Chain {
    fn normalize_frontier(&mut self) {
        while self.frontier.0 < self.files.len()
            && self.frontier.1 >= self.files[self.frontier.0].1.blocks.len()
        {
            self.frontier = (self.frontier.0 + 1, 0);
        }
    }

    /// The next key this chain yields, from loaded data or the footer.
    fn next_key(&self) -> Option<&PostingKey> {
        if let Some(front) = self.queue.front() {
            return Some(&front.block.lists()[self.list_pos].key);
        }
        let (f, b) = self.frontier;
        self.files
            .get(f)
            .map(|(_, footer)| &footer.blocks[b].first_key)
    }

    /// Blocks of the current file still to request so that every block
    /// holding `key` is loaded: `(first, last)` inclusive, or `None`.
    fn missing_for(&self, key: &PostingKey) -> Option<(usize, usize)> {
        let (f, b) = self.frontier;
        let footer = &self.files.get(f)?.1;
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
    outstanding: BTreeMap<BlockRequest, Pending>,
    deletes_loaded: bool,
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
        let mut keep = FooterCache::default();
        for f in spec.inputs.iter().flatten().chain(&spec.delete_sources) {
            if let Some(footer) = cache.index.get(&f.key) {
                keep.index.insert(f.key.clone(), footer.clone());
            }
        }
        Ok(Self {
            opts,
            cache: keep,
            outstanding: BTreeMap::new(),
            deletes_loaded: false,
            del_blocks: BTreeMap::new(),
            deleted: DeleteSets::new(),
            chains: Vec::new(),
            writer: IndexWriter::new(
                DEFAULT_INDEX_BLOCK_SIZE,
                output_id(&spec, 1),
                BlockTransformerRef::default(),
            ),
            out_n: 0,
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
            let need = self.load_footers()?;
            if !need.is_empty() {
                return Ok(self.need(need));
            }
            if !self.deletes_loaded {
                let need = self.load_deletes()?;
                if !need.is_empty() {
                    return Ok(self.need(need));
                }
            }
            if self.chains.is_empty() && !self.spec.inputs.is_empty() {
                self.chains = self
                    .spec
                    .inputs
                    .iter()
                    .map(|files| {
                        let mut c = Chain {
                            files: files
                                .iter()
                                .map(|f| (f.key.clone(), self.cache.index[&f.key].clone()))
                                .collect(),
                            frontier: (0, 0),
                            queue: VecDeque::new(),
                            list_pos: 0,
                        };
                        c.normalize_frontier();
                        c
                    })
                    .collect();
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
                    let (f, b) = c.frontier;
                    if c.queue.is_empty() && f < c.files.len() && c.next_key() != Some(&key) {
                        need.push(self.request_window(i, b, b));
                    }
                }
                return Ok(self.need(need));
            }
            let mut frames = Vec::with_capacity(self.chains.len());
            for c in &mut self.chains {
                if c.next_key() == Some(&key) {
                    frames.push(c.take(&key));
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
    /// by read-ahead within the file, and advance its frontier.
    fn request_window(&mut self, i: usize, first: usize, last: usize) -> (BlockRequest, Pending) {
        let read_ahead = self.spec.read_ahead_bytes.max(1);
        let c = &mut self.chains[i];
        let (f, b) = c.frontier;
        debug_assert_eq!(b, first);
        let (key, footer) = &c.files[f];
        let blocks = &footer.blocks;
        let mut end = last;
        let span =
            |a: usize, z: usize| blocks[z].offset + u64::from(blocks[z].len) - blocks[a].offset;
        while end + 1 < blocks.len() && span(first, end + 1) <= read_ahead {
            end += 1;
        }
        let req = BlockRequest {
            key: key.clone(),
            offset: blocks[first].offset,
            len: span(first, end),
        };
        c.frontier = (f, end + 1);
        c.normalize_frontier();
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
                    .files()
                    .into_iter()
                    .find(|f| f.key == key)
                    .map(|f| f.trailer())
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
                let c = &mut self.chains[chain];
                let (key, footer) = c.files[file].clone();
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
                let held: u64 = self.chains.iter().map(Chain::held_bytes).sum();
                self.io.peak_block_bytes = self.io.peak_block_bytes.max(held);
            }
        }
        Ok(())
    }

    fn files(&self) -> Vec<MergeFile> {
        let mut seen = BTreeSet::new();
        self.spec
            .inputs
            .iter()
            .flatten()
            .chain(&self.spec.delete_sources)
            .filter(|f| seen.insert(f.key.clone()))
            .cloned()
            .collect()
    }

    fn load_footers(&mut self) -> Result<Vec<(BlockRequest, Pending)>> {
        let mut need = Vec::new();
        for f in &self.files() {
            if self.cache.index.contains_key(&f.key) {
                continue;
            }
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
        Ok(need)
    }

    fn load_deletes(&mut self) -> Result<Vec<(BlockRequest, Pending)>> {
        let mut need = Vec::new();
        let mut wanted: Vec<(String, PostingKey, Vec<usize>)> = Vec::new();
        for f in &self.spec.delete_sources {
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
        self.deleted.retain(|_, s| !s.is_empty());
        self.del_blocks.clear();
        self.deletes_loaded = true;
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
