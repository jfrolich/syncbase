//! Streaming compaction of index files (RFC 0003 section 8.2).

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};

use super::block::IndexBlock;
use super::docset64::DocSet64;
use super::file::{
    IndexFileMeta, IndexSource, IndexWriter, DEFAULT_INDEX_BLOCK_SIZE, DEFAULT_INDEX_FILE_BYTES,
};
use super::frame::{decode_frame, FrameHeader, ListKind, Posting, DELETE_INDEX};
use super::runs::DeleteKeep;
use crate::block_transform::BlockTransformerRef;
use crate::error::{Error, Result};
use crate::segment::PostingKey;

#[derive(Debug, Clone)]
pub struct MergeOptions {
    /// An output file is cut after the list that brings it to this size.
    /// Lists are never split, so one list larger than this makes a larger file.
    pub target_file_bytes: usize,
    pub block_size: usize,
    pub analyzers: BTreeMap<String, String>,
    /// Which `__del` entries the merge writes. `None` keeps the union of the
    /// inputs' lists whole. `Some(ranges)` keeps an entry only when its id
    /// lies in one of its model's ranges: the document ranges of the runs
    /// that are not inputs ([`super::RunJob::keep_deletes`]); `Some` of an
    /// empty map drops every list (a merge of every run). Only sound when
    /// `deleted` holds every entry of the inputs' lists, so the postings of
    /// a dropped entry are dropped too (RFC 0003 section 6.3).
    pub keep_deletes: Option<DeleteKeep>,
    /// Merge each key's postings by docId instead of concatenating the
    /// inputs' lists. For inputs whose ids interleave, such as the sorted
    /// runs of a reindex that keeps document ids; frames are always decoded.
    pub interleave: bool,
    /// The transformer the output files are stored through (the inputs
    /// carry their own, [`IndexSource::stored_as`]).
    pub block_transformer: BlockTransformerRef,
}

/// Delete set per model: document ids are allocated per model.
pub type DeleteSets = BTreeMap<String, DocSet64>;

impl Default for MergeOptions {
    fn default() -> Self {
        Self {
            target_file_bytes: DEFAULT_INDEX_FILE_BYTES,
            block_size: DEFAULT_INDEX_BLOCK_SIZE,
            analyzers: BTreeMap::new(),
            keep_deletes: None,
            interleave: false,
            block_transformer: BlockTransformerRef::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergeStats {
    /// Frames whose body was copied byte for byte.
    pub frames_copied: u64,
    /// Frames decoded because they held a deleted id or were coalesced with
    /// a neighbouring partial frame.
    pub frames_decoded: u64,
    /// Postings (including `__doc` entries) dropped as deleted.
    pub postings_dropped: u64,
    /// `__del` entries dropped by [`MergeOptions::keep_deletes`].
    pub deletes_dropped: u64,
    pub files_written: u64,
}

/// Reads one input's list chunks in key order, one block at a time.
struct InputCursor<'a> {
    src: &'a dyn IndexSource,
    next_block: usize,
    block: Option<IndexBlock>,
    list: usize,
}

impl<'a> InputCursor<'a> {
    fn new(src: &'a dyn IndexSource) -> Self {
        Self {
            src,
            next_block: 0,
            block: None,
            list: 0,
        }
    }

    fn current_key(&mut self) -> Result<Option<&PostingKey>> {
        loop {
            if self
                .block
                .as_ref()
                .is_some_and(|b| self.list < b.lists().len())
            {
                break;
            }
            if self.next_block >= self.src.footer().blocks.len() {
                self.block = None;
                return Ok(None);
            }
            self.block = Some(self.src.read_block(self.next_block)?);
            self.next_block += 1;
            self.list = 0;
        }
        Ok(self.block.as_ref().map(|b| &b.lists()[self.list].key))
    }

    /// Frames of the current list chunk; advances past it.
    fn take_chunk(&mut self) -> ListFrames {
        let block = self.block.as_ref().expect("current_key first");
        let list = &block.lists()[self.list];
        let frames = block
            .frames(list)
            .into_iter()
            .map(|f| (f.header, f.body.to_vec()))
            .collect();
        self.list += 1;
        frames
    }
}

/// Frames of one list in one input, in order: `(header, body)`.
pub(crate) type ListFrames = Vec<(FrameHeader, Vec<u8>)>;

/// Merge the frames of one key from every input (in input order; an input
/// without the key passes an empty list) into `writer`. Shared by
/// [`merge_index_files`] and the resumable [`super::IndexMergeJob`].
///
/// - `__del` lists are merged as a sorted union, filtered by
///   [`MergeOptions::keep_deletes`].
/// - Otherwise postings whose docId is in `deleted` are dropped. Without
///   [`MergeOptions::interleave`] the inputs' lists are concatenated (their
///   ids must ascend across inputs, an error otherwise) and frames without a
///   deleted id are copied unchanged; with it the postings are merged by
///   docId (a docId listed twice is an error).
pub(crate) fn merge_list(
    key: &PostingKey,
    inputs: Vec<ListFrames>,
    deleted: &DeleteSets,
    opts: &MergeOptions,
    writer: &mut IndexWriter,
    stats: &mut MergeStats,
) -> Result<()> {
    let kind = ListKind::of(&key.index_name);
    if key.index_name == DELETE_INDEX
        && opts.keep_deletes.as_ref().is_some_and(|k| !k.contains_key(&key.model))
    {
        return Ok(());
    }
    let none = DocSet64::new();
    let deleted = deleted.get(&key.model).unwrap_or(&none);
    writer.begin_list(key)?;
    if key.index_name == DELETE_INDEX {
        let mut union = DocSet64::new();
        for frames in inputs {
            for (header, body) in frames {
                stats.frames_decoded += 1;
                for p in decode_frame(kind, &header, &body)? {
                    union.insert(p.doc_id);
                }
            }
        }
        let keep = opts
            .keep_deletes
            .as_ref()
            .map(|k| k.get(&key.model).map(Vec::as_slice).unwrap_or(&[]));
        for id in union.iter() {
            if keep.is_none_or(|ranges| ranges.iter().any(|r| r[0] <= id && id <= r[1])) {
                writer.push(Posting::plain(id))?;
            } else {
                stats.deletes_dropped += 1;
            }
        }
    } else if opts.interleave {
        // k-way merge by docId, decoding one frame per input at a time.
        let mut queues: Vec<FrameQueue> =
            inputs.into_iter().map(|f| (f.into_iter(), VecDeque::new())).collect();
        let mut heap = BinaryHeap::new();
        for (i, q) in queues.iter_mut().enumerate() {
            if let Some(p) = next_posting(kind, q, stats)? {
                heap.push(Reverse((p.doc_id, i, p)));
            }
        }
        while let Some(Reverse((_, i, p))) = heap.pop() {
            if deleted.contains(p.doc_id) {
                stats.postings_dropped += 1;
            } else {
                writer.push(p)?;
            }
            if let Some(next) = next_posting(kind, &mut queues[i], stats)? {
                heap.push(Reverse((next.doc_id, i, next)));
            }
        }
    } else {
        let mut last_src: Option<u64> = None;
        for frames in inputs {
            for (header, body) in frames {
                if last_src.is_some_and(|l| header.first_doc <= l) {
                    return Err(Error::Validation(format!(
                        "index merge: docIds of {key:?} are not ascending across inputs \
                         ({} after {}); inputs must be ordered oldest first",
                        header.first_doc,
                        last_src.unwrap_or_default()
                    )));
                }
                last_src = Some(header.last_doc);
                if !deleted.intersects_range(header.first_doc, header.last_doc) {
                    if writer.push_frame(header, &body)? {
                        stats.frames_copied += 1;
                    } else {
                        stats.frames_decoded += 1;
                    }
                    continue;
                }
                stats.frames_decoded += 1;
                for p in decode_frame(kind, &header, &body)? {
                    if deleted.contains(p.doc_id) {
                        stats.postings_dropped += 1;
                    } else {
                        writer.push(p)?;
                    }
                }
            }
        }
    }
    writer.end_list()
}

/// One input of an interleaving merge: its remaining frames and the decoded
/// postings of the current one.
type FrameQueue = (std::vec::IntoIter<(FrameHeader, Vec<u8>)>, VecDeque<Posting>);

fn next_posting(
    kind: ListKind,
    (frames, buf): &mut FrameQueue,
    stats: &mut MergeStats,
) -> Result<Option<Posting>> {
    if buf.is_empty() {
        let Some((header, body)) = frames.next() else {
            return Ok(None);
        };
        stats.frames_decoded += 1;
        buf.extend(decode_frame(kind, &header, &body)?);
    }
    Ok(buf.pop_front())
}

/// Merge index files into new files (one run).
///
/// `inputs` are ordered oldest first (the runs' order), so that for every key the concatenation of the inputs' lists is
/// in ascending docId order; a violation is an error (unless
/// [`MergeOptions::interleave`]). Postings and `__doc` entries whose docId is
/// in `deleted` are dropped, except in `__del` lists, which are merged as a
/// sorted union filtered by [`MergeOptions::keep_deletes`] (an id may leave
/// the delete set only once no file holds a posting for it). `deleted` is
/// keyed by model, since
/// ids are allocated per model. Frames without deleted ids are copied
/// unchanged.
///
/// Each finished output file is passed to `sink` as soon as it is cut, with
/// an id from `next_id`, which is asked when the file is started (its blocks
/// are stored under that id): the id of a last file whose lists all turn
/// out empty is skipped. Output files have disjoint key ranges. Memory is
/// one block per input, the frames of the key being merged, and the output
/// file being written.
pub fn merge_index_files(
    inputs: &[&dyn IndexSource],
    deleted: &DeleteSets,
    opts: &MergeOptions,
    mut next_id: impl FnMut() -> String,
    mut sink: impl FnMut(Vec<u8>, IndexFileMeta) -> Result<()>,
) -> Result<MergeStats> {
    let mut cursors: Vec<InputCursor<'_>> = inputs.iter().map(|s| InputCursor::new(*s)).collect();
    let mut stats = MergeStats::default();
    let mut open: Option<IndexWriter> = None;
    loop {
        let mut min: Option<PostingKey> = None;
        for c in &mut cursors {
            if let Some(k) = c.current_key()? {
                if min.as_ref().is_none_or(|m| k < m) {
                    min = Some(k.clone());
                }
            }
        }
        let Some(key) = min else { break };
        let mut frames = Vec::with_capacity(cursors.len());
        for c in &mut cursors {
            let mut list = ListFrames::new();
            while c.current_key()? == Some(&key) {
                list.extend(c.take_chunk());
            }
            frames.push(list);
        }
        let writer = open.get_or_insert_with(|| {
            IndexWriter::new(opts.block_size, next_id(), opts.block_transformer.clone())
        });
        merge_list(&key, frames, deleted, opts, writer, &mut stats)?;
        // A list whose postings were all deleted writes nothing: never cut an empty file.
        if !writer.is_empty() && writer.size() >= opts.target_file_bytes {
            let done = open.take().expect("set above");
            let (bytes, meta) = done.finish(opts.analyzers.clone())?;
            stats.files_written += 1;
            sink(bytes, meta)?;
        }
    }
    if let Some(writer) = open.filter(|w| !w.is_empty()) {
        let (bytes, meta) = writer.finish(opts.analyzers.clone())?;
        stats.files_written += 1;
        sink(bytes, meta)?;
    }
    Ok(stats)
}

/// Output files of a merge: bytes and manifest entry.
pub type MergedFiles = Vec<(Vec<u8>, IndexFileMeta)>;

/// [`merge_index_files`] collecting the outputs, with ids `<prefix>-<n>`.
pub fn merge_index_files_to_vec(
    inputs: &[&dyn IndexSource],
    deleted: &DeleteSets,
    opts: &MergeOptions,
    id_prefix: &str,
) -> Result<(MergedFiles, MergeStats)> {
    let mut out = Vec::new();
    let mut n = 0usize;
    let stats = merge_index_files(
        inputs,
        deleted,
        opts,
        || {
            n += 1;
            format!("{id_prefix}-{n}")
        },
        |bytes, meta| {
            out.push((bytes, meta));
            Ok(())
        },
    )?;
    Ok((out, stats))
}
