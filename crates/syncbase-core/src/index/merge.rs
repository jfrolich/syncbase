//! Streaming compaction of index files (RFC 0003 section 8.2).

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};

use super::block::IndexBlock;
use super::docset64::DocSet64;
use super::file::{
    IndexFileMeta, IndexSource, IndexWriter, DEFAULT_INDEX_BLOCK_SIZE, DEFAULT_INDEX_FILE_BYTES,
};
use super::frame::{decode_frame, FrameHeader, ListKind, Posting, DELETE_INDEX};
use crate::error::{Error, Result};
use crate::segment::PostingKey;

#[derive(Debug, Clone)]
pub struct MergeOptions {
    /// Level recorded in every output file.
    pub level: u8,
    /// An output file is cut after the list that brings it to this size.
    /// Lists are never split, so one list larger than this makes a larger file.
    pub target_file_bytes: usize,
    pub block_size: usize,
    pub analyzers: BTreeMap<String, String>,
    /// Drop every `__del` list instead of keeping their union. Only correct
    /// when the inputs are every file of the index and `deleted` covers every
    /// id their `__del` lists name: then no output posting is deleted and the
    /// delete set can start empty (RFC 0003 open question 1).
    pub drop_delete_lists: bool,
    /// Merge each key's postings by docId instead of concatenating the
    /// inputs' lists. For inputs whose ids interleave, such as the sorted
    /// runs of a reindex that keeps document ids; frames are always decoded.
    pub interleave: bool,
}

/// Delete set per model: document ids are allocated per model.
pub type DeleteSets = BTreeMap<String, DocSet64>;

impl Default for MergeOptions {
    fn default() -> Self {
        Self {
            level: 1,
            target_file_bytes: DEFAULT_INDEX_FILE_BYTES,
            block_size: DEFAULT_INDEX_BLOCK_SIZE,
            analyzers: BTreeMap::new(),
            drop_delete_lists: false,
            interleave: false,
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
/// - `__del` lists are merged as a sorted union and kept whole, or skipped
///   entirely with [`MergeOptions::drop_delete_lists`].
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
    if key.index_name == DELETE_INDEX && opts.drop_delete_lists {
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
        for id in union.iter() {
            writer.push(Posting::plain(id))?;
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
    writer.end_list();
    Ok(())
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

/// Merge index files into new files of `opts.level`.
///
/// `inputs` are ordered oldest first (deepest level first, then older L0
/// files), so that for every key the concatenation of the inputs' lists is
/// in ascending docId order; a violation is an error (unless
/// [`MergeOptions::interleave`]). Postings and `__doc` entries whose docId is
/// in `deleted` are dropped, except in `__del` lists, which are merged as a
/// sorted union and kept whole (an id may leave the delete set only when no
/// file holds a posting for it, which a merge of some files cannot prove; see
/// [`MergeOptions::drop_delete_lists`]). `deleted` is keyed by model, since
/// ids are allocated per model. Frames without deleted ids are copied
/// unchanged.
///
/// Each finished output file is passed to `sink` as soon as it is cut, with
/// an id from `next_id`. Output files have disjoint key ranges. Memory is one
/// block per input, the frames of the key being merged, and the output file
/// being written.
pub fn merge_index_files(
    inputs: &[&dyn IndexSource],
    deleted: &DeleteSets,
    opts: &MergeOptions,
    mut next_id: impl FnMut() -> String,
    mut sink: impl FnMut(Vec<u8>, IndexFileMeta) -> Result<()>,
) -> Result<MergeStats> {
    let mut cursors: Vec<InputCursor<'_>> = inputs.iter().map(|s| InputCursor::new(*s)).collect();
    let mut stats = MergeStats::default();
    let mut writer = IndexWriter::new(opts.block_size);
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
        merge_list(&key, frames, deleted, opts, &mut writer, &mut stats)?;
        // A list whose postings were all deleted writes nothing: never cut an empty file.
        if !writer.is_empty() && writer.size() >= opts.target_file_bytes {
            let done = std::mem::replace(&mut writer, IndexWriter::new(opts.block_size));
            let (bytes, meta) = done.finish(next_id(), opts.level, opts.analyzers.clone())?;
            stats.files_written += 1;
            sink(bytes, meta)?;
        }
    }
    if !writer.is_empty() {
        let (bytes, meta) = writer.finish(next_id(), opts.level, opts.analyzers.clone())?;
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
