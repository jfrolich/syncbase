//! Blocks: the unit of a range read. A block holds a key table, the frame
//! table (every frame header of the block) and the frame bodies. See the
//! module docs of [`crate::index`] for the exact layout.

use std::ops::Range;

use super::codec::{corrupt, varint_len, write_varint, ByteReader};
use super::frame::{decode_frame, FrameHeader, ListKind, Posting, ScoreBound};
use crate::error::Result;
use crate::segment::PostingKey;

const FLAG_SAME_MODEL: u8 = 1;
const FLAG_SAME_INDEX: u8 = 2;
const FLAG_LIST_START: u8 = 4;
const KNOWN_FLAGS: u8 = FLAG_SAME_MODEL | FLAG_SAME_INDEX | FLAG_LIST_START;

/// One encoded frame: its header and its self-contained body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EncodedFrame {
    pub header: FrameHeader,
    pub body: Vec<u8>,
}

impl EncodedFrame {
    /// Upper bound on the frame's table entry plus body in a block.
    pub(crate) fn size_estimate(&self) -> usize {
        // count + three varints of at most 10 bytes + tf/len + body_len varint.
        1 + 10 + varint_len(self.header.last_doc - self.header.first_doc) + 6 + 5 + self.body.len()
    }
}

/// The part of one list stored in one block, as written.
pub(crate) struct ListChunk {
    pub key: PostingKey,
    /// The list's posting count in the file, present when the list starts in
    /// this block.
    pub list_count: Option<u64>,
    pub frames: Vec<EncodedFrame>,
}

/// Encode a block body (before optional LZ4). `chunks` are in key order.
pub(crate) fn encode_block(chunks: &[ListChunk]) -> Vec<u8> {
    let mut out = Vec::new();
    write_varint(&mut out, chunks.len() as u64);
    let mut prev: Option<&PostingKey> = None;
    for c in chunks {
        let mut flags = 0;
        if let Some(p) = prev {
            if p.model == c.key.model {
                flags |= FLAG_SAME_MODEL;
                if p.index_name == c.key.index_name {
                    flags |= FLAG_SAME_INDEX;
                }
            }
        }
        if c.list_count.is_some() {
            flags |= FLAG_LIST_START;
        }
        out.push(flags);
        if flags & FLAG_SAME_MODEL == 0 {
            write_bytes(&mut out, c.key.model.as_bytes());
        }
        if flags & FLAG_SAME_INDEX == 0 {
            write_bytes(&mut out, c.key.index_name.as_bytes());
        }
        let prev_value = prev.map_or(&[][..], |p| p.key_value.as_bytes());
        let value = c.key.key_value.as_bytes();
        let shared = prev_value
            .iter()
            .zip(value)
            .take_while(|(a, b)| a == b)
            .count();
        write_varint(&mut out, shared as u64);
        write_bytes(&mut out, &value[shared..]);
        if let Some(n) = c.list_count {
            write_varint(&mut out, n);
        }
        write_varint(&mut out, c.frames.len() as u64);
        prev = Some(&c.key);
    }
    for c in chunks {
        let kind = ListKind::of(&c.key.index_name);
        let mut prev_last = None;
        for f in &c.frames {
            f.header.encode(kind, prev_last, &mut out);
            prev_last = Some(f.header.last_doc);
        }
    }
    for c in chunks {
        for f in &c.frames {
            out.extend_from_slice(&f.body);
        }
    }
    out
}

fn write_bytes(out: &mut Vec<u8>, b: &[u8]) {
    write_varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

/// A frame table entry and where its body sits in the block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameEntry {
    pub header: FrameHeader,
    body_offset: usize,
}

/// The part of one list held by a decoded block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockList {
    pub key: PostingKey,
    pub kind: ListKind,
    /// The list's posting count in the whole file. Present only in the block
    /// where the list starts; summed over files it is the document frequency.
    pub list_count: Option<u64>,
    frames: Range<usize>,
}

/// A decoded (CRC-checked, decompressed) block. Frame bodies stay encoded
/// until a cursor asks for them.
#[derive(Debug, Clone)]
pub struct IndexBlock {
    raw: Vec<u8>,
    lists: Vec<BlockList>,
    frames: Vec<FrameEntry>,
}

impl IndexBlock {
    /// Parse a raw (uncompressed) block body and validate its structure:
    /// strictly ascending keys, frame tables, docId chains and body lengths.
    /// Frame bodies are validated when decoded. Use
    /// [`super::IndexReader::decode_block`] for stored bytes, which also checks
    /// the CRC32 and the footer entry.
    pub fn parse(raw: Vec<u8>) -> Result<Self> {
        let mut r = ByteReader::new(&raw);
        // Smallest list entry: flags, empty suffix, frame count, one frame of
        // four bytes.
        let list_n = r.varint_len(6)?;
        if list_n == 0 {
            return Err(corrupt("empty block"));
        }
        let mut lists: Vec<BlockList> = Vec::with_capacity(list_n);
        let mut frame_counts = Vec::with_capacity(list_n);
        let mut total_frames = 0usize;
        for i in 0..list_n {
            let flags = r.u8()?;
            if flags & !KNOWN_FLAGS != 0
                || (i == 0 && flags & (FLAG_SAME_MODEL | FLAG_SAME_INDEX) != 0)
                || (flags & FLAG_SAME_INDEX != 0 && flags & FLAG_SAME_MODEL == 0)
            {
                return Err(corrupt(format!("block key flags {flags:#x}")));
            }
            let prev = lists.last().map(|l| &l.key);
            let model = if flags & FLAG_SAME_MODEL != 0 {
                prev.map(|p| p.model.clone()).unwrap_or_default()
            } else {
                read_string(&mut r)?
            };
            let index_name = if flags & FLAG_SAME_INDEX != 0 {
                prev.map(|p| p.index_name.clone()).unwrap_or_default()
            } else {
                read_string(&mut r)?
            };
            let prev_value = prev.map_or(&[][..], |p| p.key_value.as_bytes());
            let shared = usize::try_from(r.varint()?).unwrap_or(usize::MAX);
            if shared > prev_value.len() {
                return Err(corrupt("key prefix longer than previous key"));
            }
            let suffix_len = r.varint_len(1)?;
            let mut value = prev_value[..shared].to_vec();
            value.extend_from_slice(r.take(suffix_len)?);
            let key_value = String::from_utf8(value).map_err(|_| corrupt("key is not utf-8"))?;
            let key = PostingKey {
                model,
                index_name,
                key_value,
            };
            if prev.is_some_and(|p| *p >= key) {
                return Err(corrupt("block keys not strictly ascending"));
            }
            let list_count = if flags & FLAG_LIST_START != 0 {
                Some(r.varint()?)
            } else {
                None
            };
            let n_frames = r.varint_len(4)?;
            if n_frames == 0 {
                return Err(corrupt("list chunk without frames"));
            }
            let next_total = total_frames
                .checked_add(n_frames)
                .ok_or_else(|| corrupt("frame count overflow in block"))?;
            if next_total > r.remaining() / 4 {
                return Err(corrupt("frame count exceeds block size"));
            }
            frame_counts.push(n_frames);
            lists.push(BlockList {
                kind: ListKind::of(&key.index_name),
                key,
                list_count,
                frames: total_frames..next_total,
            });
            total_frames = next_total;
        }
        let mut frames = Vec::with_capacity(total_frames);
        let mut body_offset = 0usize;
        for (list, &n) in lists.iter().zip(&frame_counts) {
            let mut prev_last = None;
            let mut postings = 0u64;
            for _ in 0..n {
                let header = FrameHeader::decode(list.kind, prev_last, &mut r)?;
                prev_last = Some(header.last_doc);
                postings += u64::from(header.count);
                frames.push(FrameEntry {
                    header,
                    body_offset,
                });
                body_offset = body_offset
                    .checked_add(header.body_len as usize)
                    .ok_or_else(|| corrupt("frame bodies overflow"))?;
            }
            if list.list_count.is_some_and(|c| c < postings) {
                return Err(corrupt("list count below the postings in its first block"));
            }
        }
        if body_offset != r.remaining() {
            return Err(corrupt("frame body lengths do not match block size"));
        }
        let base = r.pos();
        for f in &mut frames {
            f.body_offset += base;
        }
        Ok(Self { raw, lists, frames })
    }

    /// The list chunks of this block, in key order.
    pub fn lists(&self) -> &[BlockList] {
        &self.lists
    }

    /// Frames of a list chunk of this block.
    pub fn frames(&self, list: &BlockList) -> Vec<FrameRef<'_>> {
        self.frames[list.frames.clone()]
            .iter()
            .map(|f| FrameRef {
                header: f.header,
                body: &self.raw[f.body_offset..f.body_offset + f.header.body_len as usize],
            })
            .collect()
    }

    /// The chunk of `key` in this block.
    pub fn list(&self, key: &PostingKey) -> Option<&BlockList> {
        self.lists
            .binary_search_by(|l| l.key.cmp(key))
            .ok()
            .map(|i| &self.lists[i])
    }

    pub fn posting_count(&self) -> u64 {
        self.frames.iter().map(|f| u64::from(f.header.count)).sum()
    }

    /// First `(key, docId)` of the block.
    pub fn first(&self) -> (&PostingKey, u64) {
        let l = &self.lists[0];
        (&l.key, self.frames[l.frames.start].header.first_doc)
    }

    /// Last `(key, docId)` of the block.
    pub fn last(&self) -> (&PostingKey, u64) {
        let l = &self.lists[self.lists.len() - 1];
        (&l.key, self.frames[l.frames.end - 1].header.last_doc)
    }

    /// Score bound of the block when it holds one full-text key.
    pub fn bound(&self) -> Option<ScoreBound> {
        block_bound(self.lists.iter().map(|l| {
            (
                l.kind,
                self.frames[l.frames.clone()].iter().map(|f| f.header),
            )
        }))
    }
}

/// Score bound of a block holding a single full-text key, else `None`.
pub(crate) fn block_bound<I, F>(mut lists: I) -> Option<ScoreBound>
where
    I: Iterator<Item = (ListKind, F)>,
    F: Iterator<Item = FrameHeader>,
{
    let (kind, frames) = lists.next()?;
    if lists.next().is_some() || kind != ListKind::FullText {
        return None;
    }
    frames.map(|h| h.bound()).reduce(ScoreBound::widen)
}

fn read_string(r: &mut ByteReader<'_>) -> Result<String> {
    let len = r.varint_len(1)?;
    String::from_utf8(r.take(len)?.to_vec()).map_err(|_| corrupt("string is not utf-8"))
}

/// A frame header with its encoded body, borrowed from a block.
#[derive(Debug, Clone, Copy)]
pub struct FrameRef<'a> {
    pub header: FrameHeader,
    pub body: &'a [u8],
}

impl FrameRef<'_> {
    pub fn decode(&self, kind: ListKind) -> Result<Vec<Posting>> {
        decode_frame(kind, &self.header, self.body)
    }
}

/// Iterates one list's postings across blocks, skipping whole frames by
/// docId ([`ListCursor::seek`]) or by score bound
/// ([`ListCursor::next_frame_where`]) from the frame table alone.
pub struct ListCursor<'a> {
    kind: ListKind,
    frames: Vec<FrameRef<'a>>,
    next_frame: usize,
    buf: Vec<Posting>,
    buf_pos: usize,
    frames_decoded: usize,
}

impl<'a> ListCursor<'a> {
    pub fn new(kind: ListKind, frames: Vec<FrameRef<'a>>) -> Self {
        Self {
            kind,
            frames,
            next_frame: 0,
            buf: Vec::new(),
            buf_pos: 0,
            frames_decoded: 0,
        }
    }

    /// The frames of `key` in `blocks`, which must be blocks of one file in
    /// file order (any subset of them, e.g. those a docId range selected).
    pub fn from_blocks(blocks: impl IntoIterator<Item = &'a IndexBlock>, key: &PostingKey) -> Self {
        let mut frames = Vec::new();
        for b in blocks {
            if let Some(l) = b.list(key) {
                frames.extend(b.frames(l));
            }
        }
        Self::new(ListKind::of(&key.index_name), frames)
    }

    pub fn frames(&self) -> &[FrameRef<'a>] {
        &self.frames
    }

    /// Frames decoded so far (to observe skipping).
    pub fn frames_decoded(&self) -> usize {
        self.frames_decoded
    }

    fn load(&mut self, i: usize) -> Result<()> {
        self.buf = self.frames[i].decode(self.kind)?;
        self.buf_pos = 0;
        self.next_frame = i + 1;
        self.frames_decoded += 1;
        Ok(())
    }

    pub fn next_posting(&mut self) -> Result<Option<Posting>> {
        loop {
            if self.buf_pos < self.buf.len() {
                self.buf_pos += 1;
                return Ok(Some(self.buf[self.buf_pos - 1].clone()));
            }
            if self.next_frame >= self.frames.len() {
                return Ok(None);
            }
            self.load(self.next_frame)?;
        }
    }

    /// Advance to the first posting with `doc_id >= target` and return it.
    /// Frames whose last docId is below `target` are skipped undecoded. The
    /// cursor never moves backwards.
    pub fn seek(&mut self, target: u64) -> Result<Option<Posting>> {
        let in_buf = &self.buf[self.buf_pos..];
        if in_buf.last().is_some_and(|p| p.doc_id >= target) {
            self.buf_pos += in_buf.partition_point(|p| p.doc_id < target);
            return self.next_posting();
        }
        self.buf.clear();
        self.buf_pos = 0;
        let rest = &self.frames[self.next_frame..];
        let skip = rest.partition_point(|f| f.header.last_doc < target);
        let i = self.next_frame + skip;
        if i >= self.frames.len() {
            self.next_frame = self.frames.len();
            return Ok(None);
        }
        self.load(i)?;
        self.buf_pos = self.buf.partition_point(|p| p.doc_id < target);
        self.next_posting()
    }

    /// Drop what is left of the current frame, skip frames whose header fails
    /// `keep` without decoding them, and return the next kept frame decoded.
    pub fn next_frame_where(
        &mut self,
        mut keep: impl FnMut(&FrameHeader) -> bool,
    ) -> Result<Option<(FrameHeader, Vec<Posting>)>> {
        self.buf.clear();
        self.buf_pos = 0;
        while self.next_frame < self.frames.len() {
            let i = self.next_frame;
            self.next_frame += 1;
            let header = self.frames[i].header;
            if keep(&header) {
                self.frames_decoded += 1;
                return Ok(Some((header, self.frames[i].decode(self.kind)?)));
            }
        }
        Ok(None)
    }

    /// Every remaining posting.
    pub fn collect_all(&mut self) -> Result<Vec<Posting>> {
        let mut out = Vec::new();
        while let Some(p) = self.next_posting()? {
            out.push(p);
        }
        Ok(out)
    }
}
