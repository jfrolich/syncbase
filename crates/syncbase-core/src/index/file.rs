//! `SBIDX001` files: writer, builder, footer, trailer and readers.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::block::{block_bound, encode_block, EncodedFrame, IndexBlock, ListChunk, ListCursor};
use super::codec::corrupt;
use super::frame::{
    decode_frame, encode_frame, ListKind, Posting, ScoreBound, DELETE_INDEX, FRAME_CAPACITY,
};
use crate::block_transform::{BlockContext, BlockKind, BlockTransformerRef};
use crate::codec::{BinReader, BinWriter};
use crate::error::{Error, Result};
use crate::segment::{PostingKey, PostingRange};
use crate::storage::ObjectStore;

/// Magic at the start of the file and at the end of the trailer.
pub const INDEX_MAGIC: &[u8; 8] = b"SBIDX001";
/// Format version recorded in the trailer. Version 2 keeps one list per
/// index (RFC 0004 section 10.6): no equality list for an `indexed` field or
/// a compound index. The block layout is version 1's, so a version 1 file
/// still reads (its extra lists are never asked for); a reader of version 1
/// would miss the lists version 2 leaves out, so it refuses version 2.
pub const INDEX_VERSION: u32 = 2;
/// Fixed trailer length.
pub const INDEX_TRAILER_LEN: usize = 32;
/// Target size of an uncompressed block.
pub const DEFAULT_INDEX_BLOCK_SIZE: usize = 32 * 1024;
/// Size at which compaction cuts an output file.
pub const DEFAULT_INDEX_FILE_BYTES: usize = 16 * 1024 * 1024;
/// Upper bound on a decompressed block, guarding against corrupt size prefixes.
const MAX_DECOMPRESSED_BLOCK: usize = 64 * 1024 * 1024;

/// Maximum mathematically possible uncompressed bytes for an LZ4 block of
/// `compressed_len` bytes (each 0xFF match-length byte adds at most 255 bytes).
fn lz4_max_uncompressed(compressed_len: usize) -> usize {
    compressed_len.saturating_mul(256).saturating_add(4096)
}

/// Object key of an index file: `index/<id>.sbidx`.
pub fn index_object_key(id: &str) -> String {
    format!("index/{id}.sbidx")
}

/// Manifest entry of one index file (RFC 0003 section 7).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexFileMeta {
    pub id: String,
    pub min_key: PostingKey,
    pub max_key: PostingKey,
    /// Per model (document ids are allocated per model): the smallest and
    /// largest docId with postings in the file, `__del` lists excluded (they
    /// name ids of older files). A model with only delete lists is absent.
    #[serde(default)]
    pub doc_ranges: BTreeMap<String, [u64; 2]>,
    /// Documents in the file: entries of its `__doc` lists.
    #[serde(default)]
    pub docs: u64,
    /// Entries of its `__del` lists (ids of documents in older runs).
    #[serde(default)]
    pub deletes: u64,
    pub byte_size: u64,
    /// Analyzer id per full-text field this file was built with.
    #[serde(default)]
    pub analyzers: BTreeMap<String, String>,
    /// The footer's location, so a reader fetches the footer without
    /// reading the trailer first. Required: stores written before it was
    /// recorded are rebuilt.
    pub footer: crate::manifest::FooterLoc,
}

/// Footer entry of one block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockEntry {
    pub first_key: PostingKey,
    pub first_doc: u64,
    pub last_key: PostingKey,
    pub last_doc: u64,
    pub offset: u64,
    pub len: u32,
    pub crc32: u32,
    /// LZ4 block, size-prepended (as in `SBSEG001`).
    pub compressed: bool,
    pub posting_count: u32,
    /// Present when the block holds a single full-text key.
    pub bound: Option<ScoreBound>,
}

impl BlockEntry {
    fn first(&self) -> (&PostingKey, u64) {
        (&self.first_key, self.first_doc)
    }

    fn last(&self) -> (&PostingKey, u64) {
        (&self.last_key, self.last_doc)
    }
}

/// A block to fetch: its footer position and byte range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockRef {
    pub block: usize,
    pub offset: u64,
    pub len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IndexFooter {
    pub blocks: Vec<BlockEntry>,
}

const FOOTER_FLAG_COMPRESSED: u8 = 1;
const FOOTER_FLAG_BOUND: u8 = 2;
/// Smallest footer entry: two keys of three empty strings, fixed fields.
const MIN_FOOTER_ENTRY: usize = 2 * 12 + 8 * 2 + 8 + 4 + 4 + 1 + 4;

impl IndexFooter {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = BinWriter::new();
        w.write_u32(self.blocks.len() as u32);
        for b in &self.blocks {
            write_key(&mut w, &b.first_key);
            w.write_u64(b.first_doc);
            write_key(&mut w, &b.last_key);
            w.write_u64(b.last_doc);
            w.write_u64(b.offset);
            w.write_u32(b.len);
            w.write_u32(b.crc32);
            let mut flags = 0;
            if b.compressed {
                flags |= FOOTER_FLAG_COMPRESSED;
            }
            if b.bound.is_some() {
                flags |= FOOTER_FLAG_BOUND;
            }
            w.write_u8(flags);
            w.write_u32(b.posting_count);
            if let Some(bound) = b.bound {
                w.write_u32(bound.max_tf);
                w.write_u8(bound.min_len_code);
            }
        }
        w.into_bytes()
    }

    /// Decode footer bytes. `footer_offset` is where the footer starts in the
    /// file: blocks must tile `[8, footer_offset)` exactly, in ascending
    /// `(key, docId)` order.
    pub fn decode(bytes: &[u8], footer_offset: u64) -> Result<Self> {
        let mut r = BinReader::new(bytes);
        let (count, cap) = r.read_count(MIN_FOOTER_ENTRY, "index footer blocks")?;
        let mut blocks: Vec<BlockEntry> = Vec::with_capacity(cap);
        let mut expected_offset = INDEX_MAGIC.len() as u64;
        for _ in 0..count {
            let first_key = read_key(&mut r)?;
            let first_doc = r.read_u64()?;
            let last_key = read_key(&mut r)?;
            let last_doc = r.read_u64()?;
            let offset = r.read_u64()?;
            let len = r.read_u32()?;
            let crc32 = r.read_u32()?;
            let flags = r.read_u8()?;
            if flags & !(FOOTER_FLAG_COMPRESSED | FOOTER_FLAG_BOUND) != 0 {
                return Err(corrupt(format!("footer flags {flags:#x}")));
            }
            let posting_count = r.read_u32()?;
            let bound = if flags & FOOTER_FLAG_BOUND != 0 {
                Some(ScoreBound {
                    max_tf: r.read_u32()?,
                    min_len_code: r.read_u8()?,
                })
            } else {
                None
            };
            let entry = BlockEntry {
                first_key,
                first_doc,
                last_key,
                last_doc,
                offset,
                len,
                crc32,
                compressed: flags & FOOTER_FLAG_COMPRESSED != 0,
                posting_count,
                bound,
            };
            if entry.first() > entry.last() {
                return Err(corrupt("block first entry after its last"));
            }
            if blocks.last().is_some_and(|p| p.last() >= entry.first()) {
                return Err(corrupt("blocks not in ascending (key, docId) order"));
            }
            if offset != expected_offset || len == 0 || posting_count == 0 {
                return Err(corrupt("block ranges do not tile the file"));
            }
            if bound.is_some()
                && (entry.first_key != entry.last_key
                    || ListKind::of(&entry.first_key.index_name) != ListKind::FullText)
            {
                return Err(corrupt(
                    "score bound on a block that is not one full-text key",
                ));
            }
            expected_offset = offset + u64::from(len);
            blocks.push(entry);
        }
        if r.remaining() != 0 {
            return Err(corrupt("trailing bytes in footer"));
        }
        if expected_offset != footer_offset {
            return Err(corrupt("blocks do not end at the footer"));
        }
        Ok(Self { blocks })
    }

    fn block_ref(&self, i: usize) -> BlockRef {
        let b = &self.blocks[i];
        BlockRef {
            block: i,
            offset: b.offset,
            len: b.len,
        }
    }

    /// Blocks that hold postings of `key`.
    pub fn blocks_for_key(&self, key: &PostingKey) -> Vec<BlockRef> {
        self.blocks_for_doc_range(key, 0, u64::MAX)
    }

    /// Blocks that hold postings of `key` with docIds in `lo..=hi`.
    pub fn blocks_for_doc_range(&self, key: &PostingKey, lo: u64, hi: u64) -> Vec<BlockRef> {
        if lo > hi {
            return Vec::new();
        }
        let start = self.blocks.partition_point(|b| b.last() < (key, lo));
        (start..self.blocks.len())
            .take_while(|&i| self.blocks[i].first() <= (key, hi))
            .map(|i| self.block_ref(i))
            .collect()
    }

    /// Blocks that may hold keys in `range`.
    pub fn blocks_for_range(&self, range: &PostingRange<'_>) -> Vec<BlockRef> {
        // Blocks are in key order: the ones below the range are a prefix.
        let start = self.blocks.partition_point(|b| range.is_below(&b.last_key));
        (start..self.blocks.len())
            .take_while(|&i| !range.is_above(&self.blocks[i].first_key))
            .map(|i| self.block_ref(i))
            .collect()
    }
}

fn write_key(w: &mut BinWriter, k: &PostingKey) {
    w.write_str(&k.model);
    w.write_str(&k.index_name);
    w.write_str(&k.key_value);
}

fn read_key(r: &mut BinReader<'_>) -> Result<PostingKey> {
    Ok(PostingKey {
        model: r.read_str()?,
        index_name: r.read_str()?,
        key_value: r.read_str()?,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexTrailer {
    pub footer_offset: u64,
    pub footer_len: u32,
    pub footer_crc32: u32,
    pub version: u32,
}

/// LZ4-compress a block when that saves at least an eighth of it; bitpacked
/// bodies rarely compress, and a read then pays no decompression.
fn compress_block(raw: Vec<u8>) -> (Vec<u8>, bool) {
    let packed = lz4_flex::block::compress_prepend_size(&raw);
    if packed.len() * 8 <= raw.len() * 7 {
        (packed, true)
    } else {
        (raw, false)
    }
}

fn check_crc32(bytes: &[u8], expected: u32) -> Result<()> {
    let actual = crc32fast::hash(bytes);
    if actual != expected {
        return Err(Error::ChecksumMismatch { expected, actual });
    }
    Ok(())
}

/// Verify the CRC32 of the stored bytes of the block `entry` names in the
/// object `object`, undo `transformer` and then LZ4 if needed (the
/// `SBSEG001` block convention).
fn unpack_block(
    bytes: &[u8],
    entry: &BlockEntry,
    object: &str,
    transformer: &BlockTransformerRef,
) -> Result<Vec<u8>> {
    check_crc32(bytes, entry.crc32)?;
    let ctx = BlockContext {
        kind: BlockKind::IndexData,
        object,
        offset: entry.offset,
    };
    let packed = transformer.read(&ctx, bytes)?;
    if !entry.compressed {
        return Ok(packed.into_owned());
    }
    let bytes = &*packed;
    if bytes.len() < 4 {
        return Err(corrupt("truncated compressed block"));
    }
    let size = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    let max_possible = lz4_max_uncompressed(bytes.len() - 4).min(MAX_DECOMPRESSED_BLOCK);
    if size > max_possible {
        return Err(corrupt(format!(
            "compressed block claims {size} bytes (max {max_possible} for {} compressed bytes)",
            bytes.len() - 4
        )));
    }
    lz4_flex::block::decompress_size_prepended(bytes)
        .map_err(|e| corrupt(format!("lz4 block decode failed: {e}")))
}

/// Byte-level reader. It performs no I/O: callers fetch the ranges it names.
pub struct IndexReader;

impl IndexReader {
    /// Decode the fixed 32-byte trailer.
    pub fn decode_trailer(trailer: &[u8]) -> Result<IndexTrailer> {
        if trailer.len() != INDEX_TRAILER_LEN {
            return Err(corrupt(format!("trailer length {}", trailer.len())));
        }
        if &trailer[24..32] != INDEX_MAGIC {
            return Err(corrupt("invalid trailer magic"));
        }
        let mut r = BinReader::new(trailer);
        let footer_offset = r.read_u64()?;
        let footer_len = r.read_u32()?;
        let footer_crc32 = r.read_u32()?;
        let version = r.read_u32()?;
        let reserved = r.read_u32()?;
        if !(1..=INDEX_VERSION).contains(&version) || reserved != 0 {
            return Err(corrupt(format!("unsupported index version {version}")));
        }
        if footer_offset < INDEX_MAGIC.len() as u64 {
            return Err(corrupt("footer offset inside the header"));
        }
        Ok(IndexTrailer {
            footer_offset,
            footer_len,
            footer_crc32,
            version,
        })
    }

    /// The footer's byte range, checked against the file length.
    pub fn footer_range(trailer: &IndexTrailer, file_len: u64) -> Result<(u64, usize)> {
        let end = trailer
            .footer_offset
            .checked_add(u64::from(trailer.footer_len));
        if end != file_len.checked_sub(INDEX_TRAILER_LEN as u64) {
            return Err(corrupt("footer does not end at the trailer"));
        }
        Ok((trailer.footer_offset, trailer.footer_len as usize))
    }

    /// Verify the CRC32 of footer bytes and decode them (of a file written
    /// without a transformer; see [`Self::decode_footer_with`]).
    pub fn decode_footer_checked(bytes: &[u8], trailer: &IndexTrailer) -> Result<IndexFooter> {
        Self::decode_footer_with(bytes, trailer, "", &BlockTransformerRef::default())
    }

    /// [`Self::decode_footer_checked`] for the file stored under the object
    /// key `object` ([`index_object_key`]) and written with `transformer`.
    pub fn decode_footer_with(
        bytes: &[u8],
        trailer: &IndexTrailer,
        object: &str,
        transformer: &BlockTransformerRef,
    ) -> Result<IndexFooter> {
        check_crc32(bytes, trailer.footer_crc32)?;
        let ctx = BlockContext {
            kind: BlockKind::IndexFooter,
            object,
            offset: trailer.footer_offset,
        };
        IndexFooter::decode(&transformer.read(&ctx, bytes)?, trailer.footer_offset)
    }

    /// Verify, decompress and parse the stored bytes of one block, and check
    /// that they match the footer entry (first and last `(key, docId)`,
    /// posting count, score bound). For a file written without a
    /// transformer; see [`Self::decode_block_with`].
    pub fn decode_block(bytes: &[u8], entry: &BlockEntry) -> Result<IndexBlock> {
        Self::decode_block_with(bytes, entry, "", &BlockTransformerRef::default())
    }

    /// [`Self::decode_block`] for a block of the file stored under the
    /// object key `object` ([`index_object_key`]) and written with
    /// `transformer`.
    pub fn decode_block_with(
        bytes: &[u8],
        entry: &BlockEntry,
        object: &str,
        transformer: &BlockTransformerRef,
    ) -> Result<IndexBlock> {
        if bytes.len() != entry.len as usize {
            return Err(corrupt("block length differs from its footer entry"));
        }
        let raw = unpack_block(bytes, entry, object, transformer)?;
        let block = IndexBlock::parse(raw)?;
        if block.first() != entry.first()
            || block.last() != entry.last()
            || block.posting_count() != u64::from(entry.posting_count)
            || block.bound() != entry.bound
        {
            return Err(corrupt("block does not match its footer entry"));
        }
        Ok(block)
    }

    /// Footer of a whole file held in memory. Checks the leading magic.
    /// For a file written without a transformer; [`IndexBytes::open_with`]
    /// reads any.
    pub fn decode_footer_from_file(bytes: &[u8]) -> Result<IndexFooter> {
        Self::footer_from_file(bytes, "", &BlockTransformerRef::default())
    }

    fn footer_from_file(
        bytes: &[u8],
        object: &str,
        transformer: &BlockTransformerRef,
    ) -> Result<IndexFooter> {
        if bytes.len() < INDEX_MAGIC.len() + INDEX_TRAILER_LEN || &bytes[..8] != INDEX_MAGIC {
            return Err(corrupt("missing SBIDX001 header"));
        }
        let trailer = Self::decode_trailer(&bytes[bytes.len() - INDEX_TRAILER_LEN..])?;
        let (offset, len) = Self::footer_range(&trailer, bytes.len() as u64)?;
        let offset = offset as usize;
        Self::decode_footer_with(&bytes[offset..offset + len], &trailer, object, transformer)
    }
}

/// Where a merge or a query reads blocks from.
pub trait IndexSource {
    fn footer(&self) -> &IndexFooter;
    /// Stored bytes of block `i` of the footer.
    fn block_bytes(&self, i: usize) -> Result<Vec<u8>>;

    /// The object key the file is stored under and the transformer it was
    /// written with. The default is a file written without one.
    fn stored_as(&self) -> (&str, &BlockTransformerRef) {
        const IDENTITY: &BlockTransformerRef = &BlockTransformerRef::identity();
        ("", IDENTITY)
    }

    fn read_block(&self, i: usize) -> Result<IndexBlock> {
        let bytes = self.block_bytes(i)?;
        let (object, transformer) = self.stored_as();
        IndexReader::decode_block_with(&bytes, &self.footer().blocks[i], object, transformer)
    }

    /// Every posting of `key` in this file.
    fn read_list(&self, key: &PostingKey) -> Result<Vec<Posting>> {
        self.read_doc_range(key, 0, u64::MAX)
    }

    /// Postings of `key` with docIds in `lo..=hi`, reading only the blocks
    /// and decoding only the frames that can hold them.
    fn read_doc_range(&self, key: &PostingKey, lo: u64, hi: u64) -> Result<Vec<Posting>> {
        let blocks = self
            .footer()
            .blocks_for_doc_range(key, lo, hi)
            .into_iter()
            .map(|b| self.read_block(b.block))
            .collect::<Result<Vec<_>>>()?;
        let mut cursor = ListCursor::from_blocks(&blocks, key);
        let mut out = Vec::new();
        let mut next = cursor.seek(lo)?;
        while let Some(p) = next {
            if p.doc_id > hi {
                break;
            }
            out.push(p);
            next = cursor.next_posting()?;
        }
        Ok(out)
    }

    /// The posting count of `key` in this file, from the block where the
    /// list starts.
    fn list_count(&self, key: &PostingKey) -> Result<Option<u64>> {
        let Some(first) = self.footer().blocks_for_key(key).first().copied() else {
            return Ok(None);
        };
        let block = self.read_block(first.block)?;
        Ok(block.list(key).and_then(|l| l.list_count))
    }
}

/// An index file held in memory.
pub struct IndexBytes<'a> {
    bytes: &'a [u8],
    footer: IndexFooter,
    object: String,
    transformer: BlockTransformerRef,
}

impl<'a> IndexBytes<'a> {
    /// A file written without a transformer.
    pub fn open(bytes: &'a [u8]) -> Result<Self> {
        Self::open_with(bytes, "", &BlockTransformerRef::default())
    }

    /// The file stored under the object key `object`
    /// ([`index_object_key`]) and written with `transformer`.
    pub fn open_with(
        bytes: &'a [u8],
        object: impl Into<String>,
        transformer: &BlockTransformerRef,
    ) -> Result<Self> {
        let object = object.into();
        let footer = IndexReader::footer_from_file(bytes, &object, transformer)?;
        Ok(Self {
            bytes,
            footer,
            object,
            transformer: transformer.clone(),
        })
    }

    /// Decode every block and frame, so any corruption anywhere in the file
    /// is reported. Returns every list in key order.
    pub fn read_all(&self) -> Result<Vec<(PostingKey, Vec<Posting>)>> {
        let mut out: Vec<(PostingKey, Vec<Posting>)> = Vec::new();
        let mut open_count: Option<u64> = None;
        for i in 0..self.footer.blocks.len() {
            let block = self.read_block(i)?;
            for list in block.lists() {
                let continues = out.last().is_some_and(|(k, _)| *k == list.key);
                if continues == list.list_count.is_some() {
                    return Err(corrupt("list start flag inconsistent across blocks"));
                }
                if !continues {
                    check_list_count(&out, open_count)?;
                    open_count = list.list_count;
                    out.push((list.key.clone(), Vec::new()));
                }
                let postings = &mut out.last_mut().expect("pushed above").1;
                for f in block.frames(list) {
                    if postings
                        .last()
                        .is_some_and(|p| p.doc_id >= f.header.first_doc)
                    {
                        return Err(corrupt("list docIds not ascending across blocks"));
                    }
                    postings.extend(decode_frame(list.kind, &f.header, f.body)?);
                }
            }
        }
        check_list_count(&out, open_count)?;
        Ok(out)
    }
}

fn check_list_count(lists: &[(PostingKey, Vec<Posting>)], count: Option<u64>) -> Result<()> {
    match lists.last() {
        Some((_, p)) if Some(p.len() as u64) != count => {
            Err(corrupt("list count differs from its postings"))
        }
        _ => Ok(()),
    }
}

impl IndexSource for IndexBytes<'_> {
    fn footer(&self) -> &IndexFooter {
        &self.footer
    }

    fn block_bytes(&self, i: usize) -> Result<Vec<u8>> {
        let b = &self.footer.blocks[i];
        let start = b.offset as usize;
        Ok(self.bytes[start..start + b.len as usize].to_vec())
    }

    fn stored_as(&self) -> (&str, &BlockTransformerRef) {
        (&self.object, &self.transformer)
    }
}

/// An index file in an [`ObjectStore`], read by range.
pub struct StoreIndex<'a, O: ObjectStore + ?Sized> {
    store: &'a O,
    key: String,
    footer: IndexFooter,
    transformer: BlockTransformerRef,
}

impl<'a, O: ObjectStore + ?Sized> StoreIndex<'a, O> {
    /// Read the trailer and the footer (two range reads) of object `key`,
    /// a file written without a transformer.
    pub fn open(store: &'a O, key: impl Into<String>) -> Result<Self> {
        Self::open_with(store, key, &BlockTransformerRef::default())
    }

    /// [`Self::open`] for a file written with `transformer`.
    pub fn open_with(
        store: &'a O,
        key: impl Into<String>,
        transformer: &BlockTransformerRef,
    ) -> Result<Self> {
        let key = key.into();
        let len = store.len(&key)?;
        if len < (INDEX_MAGIC.len() + INDEX_TRAILER_LEN) as u64 {
            return Err(corrupt(format!(
                "index file '{key}' too small ({len} bytes)"
            )));
        }
        let trailer = IndexReader::decode_trailer(&store.get_range(
            &key,
            len - INDEX_TRAILER_LEN as u64,
            INDEX_TRAILER_LEN,
        )?)?;
        let (offset, footer_len) = IndexReader::footer_range(&trailer, len)?;
        let footer = IndexReader::decode_footer_with(
            &store.get_range(&key, offset, footer_len)?,
            &trailer,
            &key,
            transformer,
        )?;
        Ok(Self {
            store,
            key,
            footer,
            transformer: transformer.clone(),
        })
    }
}

impl<O: ObjectStore + ?Sized> IndexSource for StoreIndex<'_, O> {
    fn footer(&self) -> &IndexFooter {
        &self.footer
    }

    fn block_bytes(&self, i: usize) -> Result<Vec<u8>> {
        let b = &self.footer.blocks[i];
        self.store.get_range(&self.key, b.offset, b.len as usize)
    }

    fn stored_as(&self) -> (&str, &BlockTransformerRef) {
        (&self.key, &self.transformer)
    }
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// Streams lists into blocks. A list's frames are buffered until the list
/// ends, because its first block records its posting count.
pub(crate) struct IndexWriter {
    block_size: usize,
    id: String,
    /// Object key of the file ([`index_object_key`] of `id`): where the
    /// transformer is told its blocks lie.
    object: String,
    transformer: BlockTransformerRef,
    out: Vec<u8>,
    blocks: Vec<BlockEntry>,
    chunks: Vec<ListChunk>,
    chunk_bytes: usize,
    list: Option<OpenList>,
    min_key: Option<PostingKey>,
    max_key: Option<PostingKey>,
    doc_ranges: BTreeMap<String, [u64; 2]>,
    docs: u64,
    deletes: u64,
}

struct OpenList {
    key: PostingKey,
    kind: ListKind,
    frames: Vec<EncodedFrame>,
    pending: Vec<Posting>,
    count: u64,
    last_doc: Option<u64>,
}

impl OpenList {
    fn flush_pending(&mut self) {
        if !self.pending.is_empty() {
            let (header, body) = encode_frame(self.kind, &self.pending);
            self.frames.push(EncodedFrame { header, body });
            self.pending.clear();
        }
    }

    fn check_next(&mut self, doc: u64) -> Result<()> {
        if self.last_doc.is_some_and(|l| doc <= l) {
            return Err(Error::Validation(format!(
                "index postings of {:?} not in strictly ascending docId order at {doc}",
                self.key
            )));
        }
        Ok(())
    }
}

impl IndexWriter {
    /// A writer of the file `id`, of blocks of about `block_size` bytes
    /// stored through `transformer`. The id comes first because every block
    /// is transformed as it is written, under the file's object key.
    pub(crate) fn new(block_size: usize, id: String, transformer: BlockTransformerRef) -> Self {
        Self {
            block_size: block_size.max(1),
            object: index_object_key(&id),
            id,
            transformer,
            out: INDEX_MAGIC.to_vec(),
            blocks: Vec::new(),
            chunks: Vec::new(),
            chunk_bytes: 0,
            list: None,
            min_key: None,
            max_key: None,
            doc_ranges: BTreeMap::new(),
            docs: 0,
            deletes: 0,
        }
    }

    /// Bytes written or buffered so far (approximate for open blocks).
    pub(crate) fn size(&self) -> usize {
        let list = self.list.as_ref().map_or(0, |l| {
            l.frames.iter().map(|f| f.body.len() + 8).sum::<usize>() + l.pending.len() * 2
        });
        self.out.len() + self.chunk_bytes + list
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.max_key.is_none()
    }

    pub(crate) fn current_key(&self) -> Option<&PostingKey> {
        self.list.as_ref().map(|l| &l.key)
    }

    /// Start a list. Keys must be strictly ascending across lists.
    pub(crate) fn begin_list(&mut self, key: &PostingKey) -> Result<()> {
        self.end_list()?;
        if self.max_key.as_ref().is_some_and(|m| m >= key) {
            return Err(Error::Validation(format!(
                "index keys not strictly ascending at {key:?}"
            )));
        }
        self.list = Some(OpenList {
            kind: ListKind::of(&key.index_name),
            key: key.clone(),
            frames: Vec::new(),
            pending: Vec::new(),
            count: 0,
            last_doc: None,
        });
        Ok(())
    }

    pub(crate) fn push(&mut self, posting: Posting) -> Result<()> {
        let list = self.list.as_mut().expect("begin_list first");
        if !posting.matches(list.kind) {
            return Err(Error::Validation(format!(
                "payload {:?} does not match the {:?} list {:?}",
                posting.payload, list.kind, list.key
            )));
        }
        if let super::Payload::FullText { tf: 0, .. } = posting.payload {
            return Err(Error::Validation("full-text posting with tf 0".into()));
        }
        list.check_next(posting.doc_id)?;
        list.last_doc = Some(posting.doc_id);
        list.count += 1;
        list.pending.push(posting);
        if list.pending.len() == FRAME_CAPACITY {
            list.flush_pending();
        }
        Ok(())
    }

    /// Append an already encoded frame of the open list. Its body is copied
    /// unchanged, unless postings are pending and the frame fits next to
    /// them, in which case the two are re-encoded as one frame.
    /// Returns whether the body was copied unchanged.
    pub(crate) fn push_frame(&mut self, header: super::FrameHeader, body: &[u8]) -> Result<bool> {
        let list = self.list.as_mut().expect("begin_list first");
        if !list.pending.is_empty() && list.pending.len() + header.count as usize <= FRAME_CAPACITY
        {
            let kind = list.kind;
            for p in decode_frame(kind, &header, body)? {
                self.push(p)?;
            }
            return Ok(false);
        }
        list.check_next(header.first_doc)?;
        list.flush_pending();
        list.last_doc = Some(header.last_doc);
        list.count += u64::from(header.count);
        list.frames.push(EncodedFrame {
            header,
            body: body.to_vec(),
        });
        Ok(true)
    }

    /// Close the open list and lay its frames out into blocks. A list that
    /// received no postings writes nothing.
    pub(crate) fn end_list(&mut self) -> Result<()> {
        let Some(mut list) = self.list.take() else {
            return Ok(());
        };
        list.flush_pending();
        if list.frames.is_empty() {
            return Ok(());
        }
        if list.key.index_name == DELETE_INDEX {
            self.deletes += list.count;
        } else {
            if list.key.index_name == super::frame::DOC_INDEX {
                self.docs += list.count;
            }
            let first = list.frames[0].header.first_doc;
            let last = list.frames[list.frames.len() - 1].header.last_doc;
            let range = self
                .doc_ranges
                .entry(list.key.model.clone())
                .or_insert([first, last]);
            range[0] = range[0].min(first);
            range[1] = range[1].max(last);
        }
        if self.min_key.is_none() {
            self.min_key = Some(list.key.clone());
        }
        self.max_key = Some(list.key.clone());
        let key_bytes =
            list.key.model.len() + list.key.index_name.len() + list.key.key_value.len() + 16;
        let mut first_chunk = true;
        for frame in list.frames {
            let size = frame.size_estimate();
            if self.chunk_bytes > 0 && self.chunk_bytes + size > self.block_size {
                self.flush_block()?;
            }
            let same_list = self.chunks.last().is_some_and(|c| c.key == list.key);
            if !same_list {
                self.chunks.push(ListChunk {
                    key: list.key.clone(),
                    list_count: first_chunk.then_some(list.count),
                    frames: Vec::new(),
                });
                self.chunk_bytes += key_bytes;
                first_chunk = false;
            }
            self.chunk_bytes += size;
            self.chunks
                .last_mut()
                .expect("pushed above")
                .frames
                .push(frame);
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.chunks.is_empty() {
            return Ok(());
        }
        let chunks = std::mem::take(&mut self.chunks);
        self.chunk_bytes = 0;
        let raw = encode_block(&chunks);
        let (packed, compressed) = compress_block(raw);
        let ctx = BlockContext {
            kind: BlockKind::IndexData,
            object: &self.object,
            offset: self.out.len() as u64,
        };
        let stored = self.transformer.write(&ctx, packed)?;
        let first = &chunks[0];
        let last = &chunks[chunks.len() - 1];
        let entry = BlockEntry {
            first_key: first.key.clone(),
            first_doc: first.frames[0].header.first_doc,
            last_key: last.key.clone(),
            last_doc: last.frames[last.frames.len() - 1].header.last_doc,
            offset: self.out.len() as u64,
            len: stored.len() as u32,
            crc32: crc32fast::hash(&stored),
            compressed,
            posting_count: chunks
                .iter()
                .flat_map(|c| &c.frames)
                .map(|f| u32::from(f.header.count))
                .sum(),
            bound: block_bound(chunks.iter().map(|c| {
                (
                    ListKind::of(&c.key.index_name),
                    c.frames.iter().map(|f| f.header),
                )
            })),
        };
        self.out.extend_from_slice(&stored);
        self.blocks.push(entry);
        Ok(())
    }

    /// Write the last block, the footer and the trailer.
    pub(crate) fn finish(
        mut self,
        analyzers: BTreeMap<String, String>,
    ) -> Result<(Vec<u8>, IndexFileMeta)> {
        self.end_list()?;
        self.flush_block()?;
        let (Some(min_key), Some(max_key)) = (self.min_key, self.max_key) else {
            return Err(Error::Validation("index file without postings".into()));
        };
        let footer_offset = self.out.len() as u64;
        let ctx = BlockContext {
            kind: BlockKind::IndexFooter,
            object: &self.object,
            offset: footer_offset,
        };
        let footer = IndexFooter {
            blocks: self.blocks,
        }
        .encode();
        let footer = self.transformer.write(&ctx, footer)?;
        let mut out = self.out;
        out.extend_from_slice(&footer);
        // Trailer: footer offset u64, footer length u32, footer CRC32 u32,
        // version u32, reserved u32 (0), magic.
        let loc = crate::manifest::FooterLoc {
            offset: footer_offset,
            len: footer.len() as u32,
            crc32: crc32fast::hash(&footer),
        };
        let mut w = BinWriter::with_capacity(INDEX_TRAILER_LEN);
        w.write_u64(loc.offset);
        w.write_u32(loc.len);
        w.write_u32(loc.crc32);
        w.write_u32(INDEX_VERSION);
        w.write_u32(0);
        w.write_raw(INDEX_MAGIC);
        out.extend_from_slice(&w.into_bytes());
        let meta = IndexFileMeta {
            id: self.id,
            min_key,
            max_key,
            doc_ranges: self.doc_ranges,
            docs: self.docs,
            deletes: self.deletes,
            byte_size: out.len() as u64,
            analyzers,
            footer: loc,
        };
        Ok((out, meta))
    }
}

/// Builds one `SBIDX001` file from postings given in `(key, docId)` order.
///
/// Every index kind of RFC 0003 section 6.1 goes through [`Self::add`]; the
/// payload must match the kind the index name implies ([`ListKind::of`]):
/// [`Posting::full_text`] for `__ft:<field>`, [`Posting::row`] for `__doc`,
/// [`Posting::plain`] for everything else (`__del`, `__sg`, `__ord:`,
/// equality and compound indexes).
pub struct IndexFileBuilder {
    writer: IndexWriter,
    analyzers: BTreeMap<String, String>,
}

impl IndexFileBuilder {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            writer: IndexWriter::new(
                DEFAULT_INDEX_BLOCK_SIZE,
                id.into(),
                BlockTransformerRef::default(),
            ),
            analyzers: BTreeMap::new(),
        }
    }

    /// Target size of an uncompressed block (default 32 KB). Set before
    /// adding postings.
    pub fn with_block_size(mut self, block_size: usize) -> Self {
        self.writer.block_size = block_size.max(1);
        self
    }

    /// Store every block and the footer through `transformer` (default:
    /// [`crate::IdentityBlockTransformer`]), under the object key
    /// [`index_object_key`] of the file's id. Set before adding postings.
    /// Readers need the same transformer and that key
    /// ([`IndexBytes::open_with`], [`StoreIndex::open_with`]).
    pub fn with_block_transformer(mut self, transformer: BlockTransformerRef) -> Self {
        self.writer.transformer = transformer;
        self
    }

    pub fn with_analyzers(mut self, analyzers: BTreeMap<String, String>) -> Self {
        self.analyzers = analyzers;
        self
    }

    /// Add one posting. Keys must be ascending and docIds strictly ascending
    /// within a key.
    pub fn add(&mut self, key: &PostingKey, posting: Posting) -> Result<()> {
        if self.writer.current_key() != Some(key) {
            self.writer.begin_list(key)?;
        }
        self.writer.push(posting)
    }

    /// Add a whole list.
    pub fn add_list(
        &mut self,
        key: &PostingKey,
        postings: impl IntoIterator<Item = Posting>,
    ) -> Result<()> {
        for p in postings {
            self.add(key, p)?;
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.writer.is_empty() && self.writer.current_key().is_none()
    }

    pub fn finish(self) -> Result<(Vec<u8>, IndexFileMeta)> {
        self.writer.finish(self.analyzers)
    }
}
