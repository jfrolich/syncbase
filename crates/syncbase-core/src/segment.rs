use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::block_cache::{BlockCacheRef, CachedBlock};
use crate::block_transform::{BlockContext, BlockKind, BlockTransformerRef};
use crate::codec::{BinReader, BinWriter};
use crate::error::{Error, Result};
use crate::manifest::{FooterLoc, SegmentMeta};
use crate::query::bloom::KeyBloomFilter;
use crate::schema::SchemaDescriptor;
use crate::storage::ObjectStore;
use crate::value::{RowBytes, RowKey, RowState};

pub const SEGMENT_MAGIC: &[u8; 8] = b"SBSEG001";
pub const TRAILER_LEN: usize = 32;
pub const DEFAULT_BLOCK_SIZE: usize = 16 * 1024;
/// Footer/trailer version written by `SegmentBuilder`, and the only one
/// read (RFC 0003 Phase 4b). Version 8: LZ4 blocks with a per-block
/// `compressed` flag; `schema_version` in footer and trailer; rows with
/// `recreated_seq` + `sync_groups_seq` and CRDT fields with
/// `checkpoint_covered_seq`; a 256-bit split-block `KeyBloomFilter` over
/// every `RowKey` in the footer; each row in a data block followed by its
/// optional document id (RFC 0003 section 5: `u8 0` for none, or `u8 1` and
/// a LEB128 varint); no posting blocks and no posting directory (queries
/// read the search index); row keys in a data block prefix-compressed
/// against the previous row's key (see below). Older segments are rejected
/// ([`check_segment_version`]).
///
/// # Data block (after [`crate::BlockTransformer::transform_read`] and LZ4)
///
/// ```text
/// block := u32 row_count, row*
/// row   := key, RowState, doc_id
/// key   := varint p,
///          [varint model_len, model bytes]     if p == 0
///          varint suffix_len, suffix bytes
/// ```
///
/// `p == 0` starts a model: the model follows and the id is the suffix.
/// `p > 0` keeps the model of the previous row, and the id is the first
/// `p - 1` bytes of the previous row's id followed by the suffix. The first
/// row of a block has `p == 0`, so every block decodes by itself.
///
/// Rows are in strictly ascending `(model, id)` order, which the decoder
/// checks: a model follows only a smaller one, and within a model the
/// suffix is greater than the rest of the previous id. The shared length
/// counts bytes and may split a UTF-8 sequence; the decoder validates each
/// id as a whole.
///
/// There are no restart points: every reader decodes a whole block (into
/// the block cache) and searches the decoded rows, so nothing would seek
/// to one.
pub const SEGMENT_VERSION: u32 = 8;

/// Reject a segment written in another format than [`SEGMENT_VERSION`].
pub fn check_segment_version(version: u32) -> Result<()> {
    if version == SEGMENT_VERSION {
        return Ok(());
    }
    Err(Error::CorruptSegment(if version < SEGMENT_VERSION {
        format!(
            "segment format v{version} is no longer read: this build reads v{SEGMENT_VERSION} \
             segments only; rewrite the store with a build that reads v{version} (a forced \
             compaction writes v{SEGMENT_VERSION})"
        )
    } else {
        format!("unsupported segment format v{version} (newest known v{SEGMENT_VERSION})")
    }))
}

/// Minimum encoded size of a `RowKey` (two u32 length prefixes).
const MIN_ROW_KEY_BYTES: usize = 8;
/// Minimum encoded size of a row key in a data block (two varints).
const MIN_BLOCK_KEY_BYTES: usize = 2;
/// Minimum encoded size of a v1+ `RowState` (seq + bool + two counts).
const MIN_ROW_STATE_BYTES: usize = 17;

/// A decoded row with the document id stored next to it (segment v6+).
pub type DocRow = (RowKey, RowState, Option<u64>);

/// A row of a cached data block: its key, its state still in the row codec
/// (decoded when read), its document id (RFC 0004 section 10.11).
pub type BlockRow = (RowKey, RowBytes, Option<u64>);

fn write_doc_id(w: &mut BinWriter, doc_id: Option<u64>) {
    match doc_id {
        None => w.write_u8(0),
        Some(id) => {
            w.write_u8(1);
            w.write_varint(id);
        }
    }
}

fn read_doc_id(r: &mut BinReader<'_>) -> Result<Option<u64>> {
    match r.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(r.read_varint()?)),
        tag => Err(Error::InvalidTag {
            context: "data block document id",
            tag,
        }),
    }
}

/// Append `key` as a data block stores it after `prev`, the previous row
/// of the block (`None` for its first row). See [`SEGMENT_VERSION`].
fn write_block_key(w: &mut BinWriter, prev: Option<&RowKey>, key: &RowKey) {
    let id = key.id.as_bytes();
    let shared = match prev {
        Some(p) if p.model == key.model => {
            let shared = p.id.as_bytes().iter().zip(id).take_while(|(a, b)| a == b).count();
            w.write_varint(shared as u64 + 1);
            shared
        }
        _ => {
            w.write_varint(0);
            w.write_varint(key.model.len() as u64);
            w.write_raw(key.model.as_bytes());
            0
        }
    };
    w.write_varint((id.len() - shared) as u64);
    w.write_raw(&id[shared..]);
}

/// Decodes the keys of one data block in order ([`write_block_key`]),
/// keeping the previous key's bytes to rebuild the next one from.
#[derive(Default)]
struct BlockKeyReader {
    /// Model of the previous row; `None` before the first row.
    model: Option<String>,
    /// Id of the previous row (empty before the first row of a model).
    id: Vec<u8>,
}

impl BlockKeyReader {
    fn next(&mut self, r: &mut BinReader<'_>) -> Result<RowKey> {
        // Lengths are checked against the block by `read_raw`, so a hostile
        // one allocates nothing.
        let len = |v: u64| usize::try_from(v).unwrap_or(usize::MAX);
        let utf8 = |b| {
            std::str::from_utf8(b)
                .map_err(|e| Error::CorruptSegment(format!("invalid utf-8 string: {e}")))
        };
        let p = r.read_varint()?;
        if p == 0 {
            let model_len = len(r.read_varint()?);
            let model = utf8(r.read_raw(model_len, "data block model")?)?;
            if self.model.as_deref().is_some_and(|prev| prev >= model) {
                return Err(Error::CorruptSegment("data block models not ascending".into()));
            }
            self.model = Some(model.to_owned());
            self.id.clear();
        }
        let Some(model) = &self.model else {
            return Err(Error::CorruptSegment(
                "first row of a data block names no model".into(),
            ));
        };
        let shared = len(p.saturating_sub(1));
        if shared > self.id.len() {
            return Err(Error::CorruptSegment(
                "data block key prefix longer than the previous key".into(),
            ));
        }
        let suffix_len = len(r.read_varint()?);
        let suffix = r.read_raw(suffix_len, "data block key")?;
        if p > 0 && suffix <= &self.id[shared..] {
            return Err(Error::CorruptSegment(
                "data block keys not strictly ascending".into(),
            ));
        }
        self.id.truncate(shared);
        self.id.extend_from_slice(suffix);
        Ok(RowKey {
            model: model.clone(),
            id: utf8(&self.id)?.to_owned(),
        })
    }
}

fn default_schema_version() -> u32 {
    1
}
/// Upper bound on a decompressed block, guarding against corrupt size prefixes.
const MAX_DECOMPRESSED_BLOCK: usize = 64 * 1024 * 1024;

/// Maximum mathematically possible uncompressed bytes for an LZ4 block of
/// `compressed_len` bytes (each 0xFF match-length byte adds at most 255 bytes).
fn lz4_max_uncompressed(compressed_len: usize) -> usize {
    compressed_len.saturating_mul(256).saturating_add(4096)
}

/// LZ4-compress an encoded block, keeping the raw bytes when compression
/// does not shrink them. Returns `(stored_bytes, compressed)`.
fn compress_block(raw: Vec<u8>) -> (Vec<u8>, bool) {
    let packed = lz4_flex::block::compress_prepend_size(&raw);
    if packed.len() < raw.len() {
        (packed, true)
    } else {
        (raw, false)
    }
}

/// How to read the stored bytes of one data block: what its footer entry
/// and its footer say, and where it lies.
struct StoredBlock<'a> {
    crc32: u32,
    compressed: bool,
    version: u32,
    transformer: &'a BlockTransformerRef,
    segment_id: &'a str,
    offset: u64,
}

impl<'a> StoredBlock<'a> {
    fn of(segment_id: &'a str, footer: &'a SegmentFooter, entry: &DataBlockEntry) -> Self {
        Self {
            crc32: entry.crc32,
            compressed: entry.compressed,
            version: footer.version,
            transformer: &footer.transformer,
            segment_id,
            offset: entry.offset,
        }
    }

    /// Verify the CRC32 of the stored bytes, undo the transformer and LZ4.
    fn unpack<'b>(&self, bytes: &'b [u8]) -> Result<std::borrow::Cow<'b, [u8]>> {
        check_crc32(bytes, self.crc32)?;
        let ctx = BlockContext {
            kind: BlockKind::SegmentData,
            object: self.segment_id,
            offset: self.offset,
        };
        let packed = self.transformer.read(&ctx, bytes)?;
        if self.compressed {
            decompress_block(&packed).map(std::borrow::Cow::Owned)
        } else {
            Ok(packed)
        }
    }
}

fn check_crc32(bytes: &[u8], expected: u32) -> Result<()> {
    let actual = crc32fast::hash(bytes);
    if actual != expected {
        return Err(Error::ChecksumMismatch { expected, actual });
    }
    Ok(())
}

/// Undo [`compress_block`] on a block it compressed.
fn decompress_block(bytes: &[u8]) -> Result<Vec<u8>> {
    if bytes.len() < 4 {
        return Err(Error::CorruptSegment("truncated compressed block".into()));
    }
    let size = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    let max_possible = lz4_max_uncompressed(bytes.len() - 4).min(MAX_DECOMPRESSED_BLOCK);
    if size > max_possible {
        return Err(Error::CorruptSegment(format!(
            "compressed block claims {size} bytes (max {max_possible} for {} compressed bytes)",
            bytes.len() - 4
        )));
    }
    lz4_flex::block::decompress_size_prepended(bytes)
        .map_err(|e| Error::CorruptSegment(format!("lz4 block decode failed: {e}")))
}

/// Key-value range over a single `(model, index_name)` posting list.
#[derive(Debug, Clone, Copy)]
pub struct PostingRange<'a> {
    pub model: &'a str,
    pub index_name: &'a str,
    pub min_key: Option<&'a str>,
    pub max_key: Option<&'a str>,
    pub inclusive_min: bool,
    pub inclusive_max: bool,
}

impl PostingRange<'_> {
    fn cmp_index(&self, pk: &PostingKey) -> Ordering {
        (pk.model.as_str(), pk.index_name.as_str()).cmp(&(self.model, self.index_name))
    }

    /// Whether `key_value` lies within the value bounds.
    pub fn contains_value(&self, key_value: &str) -> bool {
        let above_min = match self.min_key {
            None => true,
            Some(m) if self.inclusive_min => key_value >= m,
            Some(m) => key_value > m,
        };
        let below_max = match self.max_key {
            None => true,
            Some(m) if self.inclusive_max => key_value <= m,
            Some(m) => key_value < m,
        };
        above_min && below_max
    }

    /// Whether `pk` belongs to this index and lies within the value bounds.
    pub fn contains(&self, pk: &PostingKey) -> bool {
        self.cmp_index(pk) == Ordering::Equal && self.contains_value(&pk.key_value)
    }

    /// Whether `pk` sorts below every key in the range.
    pub(crate) fn is_below(&self, pk: &PostingKey) -> bool {
        match self.cmp_index(pk) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => match self.min_key {
                None => false,
                Some(m) if self.inclusive_min => pk.key_value.as_str() < m,
                Some(m) => pk.key_value.as_str() <= m,
            },
        }
    }

    /// Whether `pk` sorts above every key in the range.
    pub(crate) fn is_above(&self, pk: &PostingKey) -> bool {
        match self.cmp_index(pk) {
            Ordering::Less => false,
            Ordering::Greater => true,
            Ordering::Equal => match self.max_key {
                None => false,
                Some(m) if self.inclusive_max => pk.key_value.as_str() > m,
                Some(m) => pk.key_value.as_str() >= m,
            },
        }
    }

    /// Whether a posting block spanning `[block_min, block_max]` may hold keys
    /// in this range.
    pub fn overlaps_block(&self, block_min: &PostingKey, block_max: &PostingKey) -> bool {
        !self.is_below(block_max) && !self.is_above(block_min)
    }
}

/// Key inside a posting-list index block.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PostingKey {
    /// Model name (or `"__sync_group"` for sync-group posting lists).
    pub model: String,
    /// Index name (or `"group"` for sync-group posting lists).
    pub index_name: String,
    /// Encoded index key value (or sync group id).
    pub key_value: String,
}

impl PostingKey {
    pub fn index(
        model: impl Into<String>,
        index_name: impl Into<String>,
        key_value: impl Into<String>,
    ) -> Self {
        Self {
            model: model.into(),
            index_name: index_name.into(),
            key_value: key_value.into(),
        }
    }

    pub fn sync_group(group: impl Into<String>) -> Self {
        Self {
            model: "__sync_group".to_string(),
            index_name: "group".to_string(),
            key_value: group.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataBlockEntry {
    pub min_key: RowKey,
    pub max_key: RowKey,
    pub offset: u64,
    pub len: u32,
    pub crc32: u32,
    pub row_count: u32,
    /// Stored bytes are an LZ4 block (size-prepended); `false` for v1 segments.
    #[serde(default)]
    pub compressed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentFooter {
    pub version: u32,
    pub min_seq: u64,
    pub max_seq: u64,
    pub row_count: u64,
    pub data_blocks: Vec<DataBlockEntry>,
    pub sync_groups: Vec<String>,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    /// Bloom filter over every `RowKey` in the segment (v5+, `None` before).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_bloom: Option<KeyBloomFilter>,
    /// Decoded-block cache of the engine that holds this footer (none for
    /// footers read outside an engine); not part of the format.
    #[serde(skip)]
    pub cache: BlockCacheRef,
    /// The transformer this footer was read (or written) with: the blocks
    /// it names are read through it. Not part of the format.
    #[serde(skip)]
    pub transformer: BlockTransformerRef,
}

impl SegmentFooter {
    /// `false` when the segment definitely holds no row (live or tombstone)
    /// for `key`: outside the data-block key span or rejected by `key_bloom`.
    pub fn may_contain_key(&self, key: &RowKey) -> bool {
        self.may_contain(&key.model, &key.id)
    }

    /// [`Self::may_contain_key`] of the key `(model, id)`, without building it.
    pub fn may_contain(&self, model: &str, id: &str) -> bool {
        let (Some(first), Some(last)) = (self.data_blocks.first(), self.data_blocks.last()) else {
            return false;
        };
        if first.min_key.cmp_parts(model, id).is_gt() || last.max_key.cmp_parts(model, id).is_lt() {
            return false;
        }
        self.key_bloom.as_ref().is_none_or(|b| b.may_contain_parts(model, id))
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut w = BinWriter::new();
        w.write_u32(self.version);
        w.write_u64(self.min_seq);
        w.write_u64(self.max_seq);
        w.write_u64(self.row_count);
        w.write_u32(self.data_blocks.len() as u32);
        for b in &self.data_blocks {
            b.min_key.encode(&mut w);
            b.max_key.encode(&mut w);
            w.write_u64(b.offset);
            w.write_u32(b.len);
            w.write_u32(b.crc32);
            w.write_u32(b.row_count);
            w.write_bool(b.compressed);
        }
        w.write_u32(self.sync_groups.len() as u32);
        for sg in &self.sync_groups {
            w.write_str(sg);
        }
        w.write_u32(self.schema_version);
        w.write_bool(self.key_bloom.is_some());
        if let Some(bloom) = &self.key_bloom {
            bloom.encode(&mut w);
        }
        w.into_bytes()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = BinReader::new(bytes);
        let version = r.read_u32()?;
        check_segment_version(version)?;
        let min_seq = r.read_u64()?;
        let max_seq = r.read_u64()?;
        let row_count = r.read_u64()?;
        // Data block entry: two row keys + offset/len/crc/row_count.
        let (db_len, db_cap) =
            r.read_count(2 * MIN_ROW_KEY_BYTES + 20, "SegmentFooter.data_blocks")?;
        let mut data_blocks = Vec::with_capacity(db_cap);
        for _ in 0..db_len {
            let min_key = RowKey::decode(&mut r)?;
            let max_key = RowKey::decode(&mut r)?;
            let offset = r.read_u64()?;
            let len = r.read_u32()?;
            let crc32 = r.read_u32()?;
            let row_count = r.read_u32()?;
            let compressed = r.read_bool()?;
            data_blocks.push(DataBlockEntry {
                min_key,
                max_key,
                offset,
                len,
                crc32,
                row_count,
                compressed,
            });
        }
        let (sg_len, sg_cap) = r.read_count(4, "SegmentFooter.sync_groups")?;
        let mut sync_groups = Vec::with_capacity(sg_cap);
        for _ in 0..sg_len {
            sync_groups.push(r.read_str()?);
        }
        let schema_version = r.read_u32()?;
        let key_bloom = if r.read_bool()? {
            Some(KeyBloomFilter::decode(&mut r)?)
        } else {
            None
        };
        Ok(Self {
            version,
            min_seq,
            max_seq,
            row_count,
            data_blocks,
            sync_groups,
            schema_version,
            key_bloom,
            cache: BlockCacheRef::default(),
            transformer: BlockTransformerRef::default(),
        })
    }
}

/// Builds an immutable, block-based, range-readable segment file (`SBSEG001`).
pub struct SegmentBuilder {
    block_size: usize,
    schema_version: u32,
    transformer: BlockTransformerRef,
}

impl SegmentBuilder {
    pub fn new(block_size: usize) -> Self {
        Self {
            block_size: block_size.max(512),
            schema_version: 1,
            transformer: BlockTransformerRef::default(),
        }
    }

    pub fn with_schema_version(mut self, schema_version: u32) -> Self {
        self.schema_version = schema_version.max(1);
        self
    }

    /// Store every data block and the footer through `transformer`
    /// (default: [`crate::IdentityBlockTransformer`]), under the segment id
    /// given to [`Self::try_build_with_doc_ids`] or [`Self::writer`].
    /// Readers need the same transformer and must read the segment under
    /// that id ([`SegmentReader::read_footer_with`]).
    pub fn with_block_transformer(mut self, transformer: BlockTransformerRef) -> Self {
        self.transformer = transformer;
        self
    }

    /// Encode a sorted map of `(RowKey, RowState)` into immutable segment bytes
    /// and return `(bytes, SegmentMeta)`. Rows carry no document id; callers
    /// that maintain a search index use [`Self::build_with_doc_ids`].
    pub fn build(
        &self,
        segment_id: impl Into<String>,
        level: u8,
        rows: &BTreeMap<RowKey, RowState>,
        schema: &SchemaDescriptor,
    ) -> (Vec<u8>, SegmentMeta) {
        self.build_with_doc_ids(segment_id, level, rows, &BTreeMap::new(), schema)
    }

    /// [`Self::build`] storing `doc_ids[key]` (when present) next to each row.
    /// The schema is unused since v7 (no posting blocks).
    ///
    /// # Panics
    ///
    /// When a transformer set with [`Self::with_block_transformer`] fails
    /// (the default never does); [`Self::try_build_with_doc_ids`] returns
    /// that error instead.
    pub fn build_with_doc_ids(
        &self,
        segment_id: impl Into<String>,
        level: u8,
        rows: &BTreeMap<RowKey, RowState>,
        doc_ids: &BTreeMap<RowKey, u64>,
        schema: &SchemaDescriptor,
    ) -> (Vec<u8>, SegmentMeta) {
        self.try_build_with_doc_ids(segment_id, level, rows, doc_ids, schema)
            .expect("the block transformer failed; use try_build_with_doc_ids")
    }

    /// [`Self::build_with_doc_ids`], returning the error of a failing
    /// block transformer.
    pub fn try_build_with_doc_ids(
        &self,
        segment_id: impl Into<String>,
        level: u8,
        rows: &BTreeMap<RowKey, RowState>,
        doc_ids: &BTreeMap<RowKey, u64>,
        _schema: &SchemaDescriptor,
    ) -> Result<(Vec<u8>, SegmentMeta)> {
        let mut w = self.writer(segment_id, level);
        for (key, row) in rows {
            w.push(key, row, doc_ids.get(key).copied())?;
        }
        w.finish()
    }

    /// An incremental writer with this builder's settings: rows are pushed
    /// one at a time in ascending key order, and each data block is encoded
    /// and compressed as soon as it is full, so a resumable job can spread
    /// the work over steps ([`SegmentWriter`]).
    pub fn writer(&self, segment_id: impl Into<String>, level: u8) -> SegmentWriter {
        let mut out = BinWriter::new();
        out.write_raw(SEGMENT_MAGIC);
        SegmentWriter {
            block_size: self.block_size,
            schema_version: self.schema_version,
            transformer: self.transformer.clone(),
            segment_id: segment_id.into(),
            level,
            out,
            data_blocks: Vec::new(),
            sync_groups: BTreeSet::new(),
            min_seq: u64::MAX,
            max_seq: 0,
            min_key: None,
            max_key: None,
            cur: BinWriter::with_capacity(self.block_size),
            cur_rows: 0,
            cur_first: None,
            key_hashes: Vec::new(),
            data_blocks_footer_bytes: 0,
            sync_groups_footer_bytes: 0,
        }
    }
}

/// A segment being written row by row ([`SegmentBuilder::writer`]). The
/// bytes equal [`SegmentBuilder::build_with_doc_ids`] over the same rows.
pub struct SegmentWriter {
    block_size: usize,
    schema_version: u32,
    transformer: BlockTransformerRef,
    segment_id: String,
    level: u8,
    out: BinWriter,
    data_blocks: Vec<DataBlockEntry>,
    sync_groups: BTreeSet<String>,
    min_seq: u64,
    max_seq: u64,
    min_key: Option<RowKey>,
    max_key: Option<RowKey>,
    /// Encoded rows of the open block.
    cur: BinWriter,
    cur_rows: u32,
    cur_first: Option<RowKey>,
    /// Bloom hashes of every key ([`KeyBloomFilter::key_hash`]).
    key_hashes: Vec<u64>,
    /// Encoded footer bytes of all closed `data_blocks` so far.
    data_blocks_footer_bytes: usize,
    /// Encoded footer bytes of all `sync_groups` so far.
    sync_groups_footer_bytes: usize,
}

impl SegmentWriter {
    /// Rows pushed so far.
    pub fn row_count(&self) -> usize {
        self.key_hashes.len()
    }

    /// Model name of the first row pushed so far (`None` while empty).
    pub fn first_model(&self) -> Option<&str> {
        self.min_key.as_ref().map(|k| k.model.as_str())
    }

    /// Strict upper bound on the finished segment byte size if one more row
    /// with `next_key`, `next_row_bytes` encoded `RowState` bytes, and
    /// `next_sync_groups` were pushed next (assuming an identity block
    /// transformer). Used by streaming compaction to cut output segments at
    /// `max_segment_bytes` without buffering decoded rows or re-encoding.
    pub fn encoded_size_upper_bound(
        &self,
        next_key: &RowKey,
        next_row_bytes: usize,
        next_sync_groups: &BTreeSet<String>,
    ) -> usize {
        // Key encoding in a data block: at most 3 varints (<= 15 B) + model + id + doc_id (<= 11 B).
        let next_key_entry_bytes = 26 + next_key.model.len() + next_key.id.len();
        let next_entry_total = next_key_entry_bytes + next_row_bytes;

        // Data bytes: already-written blocks + open block + new row (if closing current block and
        // opening a new one, add 4 bytes for the second block's row_count prefix).
        let open_plus_next = self.cur.len() + 4 + next_entry_total + 4;

        // Footer entry bytes for the open block (if any) and potentially one more block for `next_key`.
        let key_encoded_len = |k: &RowKey| 8 + k.model.len() + k.id.len();
        let cur_block_footer = if self.cur_rows > 0 {
            let first = self.cur_first.as_ref().unwrap_or(next_key);
            let last = self.max_key.as_ref().unwrap_or(next_key);
            key_encoded_len(first) + key_encoded_len(last) + 21
        } else {
            0
        };
        let next_block_footer = 2 * key_encoded_len(next_key) + 21;

        let mut extra_sg_bytes = 0usize;
        for sg in next_sync_groups {
            if !self.sync_groups.contains(sg) {
                extra_sg_bytes += 4 + sg.len();
            }
        }

        // Fixed footer header (41 B) + data_blocks + sync_groups + Bloom + trailer (32 B).
        let footer_upper = 41
            + self.data_blocks_footer_bytes
            + cur_block_footer
            + next_block_footer
            + self.sync_groups_footer_bytes
            + extra_sg_bytes
            + KeyBloomFilter::encoded_len_for(self.key_hashes.len() + 1);

        self.out.len() + open_plus_next + footer_upper + TRAILER_LEN
    }

    /// Append one row. Keys must strictly ascend (readers reject a block
    /// whose keys do not); fails otherwise, and when the block transformer
    /// fails on a block this row completes.
    pub fn push(&mut self, key: &RowKey, row: &RowState, doc_id: Option<u64>) -> Result<()> {
        self.push_row(key, row, doc_id, |w| row.encode(w))
    }

    /// [`Self::push`] of a row whose row-codec bytes the caller holds (a memtable row's
    /// `RowBytes`, equal to `row`'s encoding): written as they are, not encoded again.
    pub fn push_bytes(
        &mut self,
        key: &RowKey,
        row: &RowState,
        bytes: &[u8],
        doc_id: Option<u64>,
    ) -> Result<()> {
        self.push_row(key, row, doc_id, |w| w.write_raw(bytes))
    }

    fn push_row(
        &mut self,
        key: &RowKey,
        row: &RowState,
        doc_id: Option<u64>,
        encode: impl FnOnce(&mut BinWriter),
    ) -> Result<()> {
        if self.max_key.as_ref().is_some_and(|m| m >= key) {
            return Err(Error::Validation(format!(
                "segment keys not strictly ascending at {}/{}",
                key.model, key.id
            )));
        }
        if self.min_key.is_none() {
            self.min_key = Some(key.clone());
        }
        self.min_seq = self.min_seq.min(row.updated_seq);
        self.max_seq = self.max_seq.max(row.updated_seq);
        // Sync groups of live rows (manifest pruning).
        if !row.is_deleted() {
            for g in &row.sync_groups {
                if !self.sync_groups.contains(g) {
                    self.sync_groups_footer_bytes += 4 + g.len();
                    self.sync_groups.insert(g.clone());
                }
            }
        }
        self.key_hashes.push(KeyBloomFilter::key_hash(key));
        let before = self.cur.len();
        let prev = if self.cur_rows > 0 { self.max_key.as_ref() } else { None };
        write_block_key(&mut self.cur, prev, key);
        let body = self.cur.len();
        encode(&mut self.cur);
        write_doc_id(&mut self.cur, doc_id);
        if self.cur_rows > 0 && self.cur.len() > self.block_size {
            // The block is full without this row: close it, and this row
            // opens the next one, where its key has no previous key.
            let bytes = std::mem::replace(&mut self.cur, BinWriter::with_capacity(self.block_size))
                .into_bytes();
            let last = self.max_key.take().expect("block has rows");
            self.close_block(&bytes[..before], last)?;
            write_block_key(&mut self.cur, None, key);
            self.cur.write_raw(&bytes[body..]);
        }
        if self.cur_rows == 0 {
            self.cur_first = Some(key.clone());
        }
        self.cur_rows += 1;
        self.max_key = Some(key.clone());
        Ok(())
    }

    fn close_block(&mut self, rows: &[u8], last: RowKey) -> Result<()> {
        let mut bw = BinWriter::with_capacity(rows.len() + 4);
        bw.write_u32(self.cur_rows);
        bw.write_raw(rows);
        let (packed, compressed) = compress_block(bw.into_bytes());
        let offset = self.out.len() as u64;
        let ctx = BlockContext {
            kind: BlockKind::SegmentData,
            object: &self.segment_id,
            offset,
        };
        let block_bytes = self.transformer.write(&ctx, packed)?;
        let crc32 = crc32fast::hash(&block_bytes);
        let len = block_bytes.len() as u32;
        self.out.write_raw(&block_bytes);
        let min_key = self.cur_first.take().expect("block has rows");
        self.data_blocks_footer_bytes +=
            8 + min_key.model.len() + min_key.id.len() + 8 + last.model.len() + last.id.len() + 21;
        self.data_blocks.push(DataBlockEntry {
            min_key,
            max_key: last,
            offset,
            len,
            crc32,
            row_count: self.cur_rows,
            compressed,
        });
        self.cur_rows = 0;
        Ok(())
    }

    /// Close the last block and write the footer and trailer.
    pub fn finish(self) -> Result<(Vec<u8>, SegmentMeta)> {
        let (bytes, meta, _) = self.finish_with_footer()?;
        Ok((bytes, meta))
    }

    /// [`Self::finish`], and the footer as
    /// [`SegmentReader::read_footer_with`] would decode it (without
    /// decoding it).
    pub fn finish_with_footer(mut self) -> Result<(Vec<u8>, SegmentMeta, SegmentFooter)> {
        if self.cur_rows > 0 {
            let rows = std::mem::take(&mut self.cur).into_bytes();
            let last = self.max_key.clone().expect("block has rows");
            self.close_block(&rows, last)?;
        }
        let min_seq = if self.min_seq == u64::MAX { 0 } else { self.min_seq };
        let max_seq = self.max_seq;
        let row_count = self.key_hashes.len() as u64;
        let sync_groups: Vec<String> = std::mem::take(&mut self.sync_groups).into_iter().collect();
        let footer = SegmentFooter {
            version: SEGMENT_VERSION,
            min_seq,
            max_seq,
            row_count,
            data_blocks: std::mem::take(&mut self.data_blocks),
            sync_groups: sync_groups.clone(),
            schema_version: self.schema_version,
            key_bloom: Some(KeyBloomFilter::from_hashes(&self.key_hashes)),
            cache: BlockCacheRef::default(),
            transformer: self.transformer.clone(),
        };
        let mut out = self.out;
        let footer_offset = out.len() as u64;
        let ctx = BlockContext {
            kind: BlockKind::SegmentFooter,
            object: &self.segment_id,
            offset: footer_offset,
        };
        let footer_bytes = self.transformer.write(&ctx, footer.encode())?;
        let footer_len = footer_bytes.len() as u32;
        let footer_crc32 = crc32fast::hash(&footer_bytes);
        out.write_raw(&footer_bytes);

        // Fixed 32-byte trailer:
        // [0..8]   footer_offset (u64)
        // [8..12]  footer_len (u32)
        // [12..16] footer_crc32 (u32)
        // [16..20] version (u32)
        // [20..24] schema_version (u32; 0 in v1/v2)
        // [24..32] magic (8 bytes)
        out.write_u64(footer_offset);
        out.write_u32(footer_len);
        out.write_u32(footer_crc32);
        out.write_u32(SEGMENT_VERSION);
        out.write_u32(self.schema_version);
        out.write_raw(SEGMENT_MAGIC);

        let bytes = out.into_bytes();
        let meta = SegmentMeta {
            id: self.segment_id,
            level: self.level,
            min_seq,
            max_seq,
            min_key: self.min_key,
            max_key: self.max_key,
            byte_size: bytes.len() as u64,
            row_count,
            sync_groups,
            schema_version: self.schema_version,
            footer: FooterLoc {
                offset: footer_offset,
                len: footer_len,
                crc32: footer_crc32,
            },
        };
        Ok((bytes, meta, footer))
    }
}

impl Default for SegmentBuilder {
    fn default() -> Self {
        Self::new(DEFAULT_BLOCK_SIZE)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentTrailer {
    pub footer_offset: u64,
    pub footer_len: u32,
    pub footer_crc32: u32,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
}

/// Range-read helper over an immutable segment stored in an `ObjectStore`.
pub struct SegmentReader;

impl SegmentReader {
    /// Decode the fixed 32-byte trailer from the end of a segment file.
    pub fn decode_trailer(trailer: &[u8]) -> Result<SegmentTrailer> {
        if trailer.len() != TRAILER_LEN {
            return Err(Error::CorruptSegment(format!(
                "invalid trailer length: expected {TRAILER_LEN}, got {}",
                trailer.len()
            )));
        }
        if &trailer[24..32] != SEGMENT_MAGIC {
            return Err(Error::CorruptSegment("invalid trailer magic".to_string()));
        }
        let mut tr = BinReader::new(trailer);
        let footer_offset = tr.read_u64()?;
        let footer_len = tr.read_u32()?;
        let footer_crc32 = tr.read_u32()?;
        let version = tr.read_u32()?;
        check_segment_version(version)?;
        let schema_version = tr.read_u32()?.max(1);
        Ok(SegmentTrailer {
            footer_offset,
            footer_len,
            footer_crc32,
            schema_version,
        })
    }

    /// Verify CRC32 and decode footer bytes returned by a single range read
    /// (of a segment written without a transformer; see
    /// [`Self::decode_footer_with`]).
    pub fn decode_footer_checked(
        footer_bytes: &[u8],
        expected_crc32: u32,
    ) -> Result<SegmentFooter> {
        check_crc32(footer_bytes, expected_crc32)?;
        SegmentFooter::decode(footer_bytes)
    }

    /// [`Self::decode_footer_checked`] for the footer of segment
    /// `segment_id` written with `transformer`: `footer` is where the
    /// trailer (or the manifest) says it lies. The decoded footer keeps the
    /// transformer, and its blocks are read through it.
    pub fn decode_footer_with(
        footer_bytes: &[u8],
        footer: FooterLoc,
        segment_id: &str,
        transformer: &BlockTransformerRef,
    ) -> Result<SegmentFooter> {
        check_crc32(footer_bytes, footer.crc32)?;
        let ctx = BlockContext {
            kind: BlockKind::SegmentFooter,
            object: segment_id,
            offset: footer.offset,
        };
        let mut decoded = SegmentFooter::decode(&transformer.read(&ctx, footer_bytes)?)?;
        decoded.transformer = transformer.clone();
        Ok(decoded)
    }

    /// Decode the stored bytes of data block `entry` of `footer`, the footer
    /// of segment `segment_id`, with the document id of each row: verify
    /// the CRC32, undo the footer's transformer and LZ4, decode.
    pub fn decode_data_block_of(
        bytes: &[u8],
        segment_id: &str,
        footer: &SegmentFooter,
        entry: &DataBlockEntry,
    ) -> Result<Vec<DocRow>> {
        let mut out = Vec::new();
        Self::decode_data_block_sized(bytes, segment_id, footer, entry, &mut 0, |k, v, id| {
            out.push((k, v, id))
        })?;
        Ok(out)
    }

    /// Verify CRC32, LZ4-decompress when `compressed`, and decode one data
    /// block (current `SEGMENT_VERSION` layout) returned by a range read.
    /// Like the other decoders that take no footer, it reads a block
    /// written without a transformer; [`Self::decode_data_block_of`] reads
    /// any.
    pub fn decode_data_block_checked(
        bytes: &[u8],
        expected_crc32: u32,
        compressed: bool,
    ) -> Result<Vec<(RowKey, RowState)>> {
        Self::decode_data_block_checked_versioned(bytes, expected_crc32, compressed, SEGMENT_VERSION)
    }

    /// Like `decode_data_block_checked`, for a block of a segment whose
    /// footer names format `version` (only [`SEGMENT_VERSION`] is read).
    /// Document ids are dropped; see [`Self::decode_data_block_with_doc_ids`].
    pub fn decode_data_block_checked_versioned(
        bytes: &[u8],
        expected_crc32: u32,
        compressed: bool,
        version: u32,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let mut out = Vec::new();
        Self::decode_data_block_into(bytes, expected_crc32, compressed, version, |k, v, _| {
            out.push((k, v))
        })?;
        Ok(out)
    }

    /// Decode one data block with the document id of each row.
    pub fn decode_data_block_with_doc_ids(
        bytes: &[u8],
        expected_crc32: u32,
        compressed: bool,
        version: u32,
    ) -> Result<Vec<DocRow>> {
        let mut out = Vec::new();
        Self::decode_data_block_into(bytes, expected_crc32, compressed, version, |k, v, id| {
            out.push((k, v, id))
        })?;
        Ok(out)
    }

    fn decode_data_block_into(
        bytes: &[u8],
        expected_crc32: u32,
        compressed: bool,
        version: u32,
        f: impl FnMut(RowKey, RowState, Option<u64>),
    ) -> Result<()> {
        // No footer: a block stored as encoded, which needs no place.
        let block = StoredBlock {
            crc32: expected_crc32,
            compressed,
            version,
            transformer: &BlockTransformerRef::default(),
            segment_id: "",
            offset: 0,
        };
        Self::decode_stored_block(bytes, &block, &mut 0, f)
    }

    /// [`Self::decode_data_block_of`] into `f`, reporting the decompressed
    /// size.
    pub(crate) fn decode_data_block_sized(
        bytes: &[u8],
        segment_id: &str,
        footer: &SegmentFooter,
        entry: &DataBlockEntry,
        raw_len: &mut usize,
        f: impl FnMut(RowKey, RowState, Option<u64>),
    ) -> Result<()> {
        Self::decode_stored_block(bytes, &StoredBlock::of(segment_id, footer, entry), raw_len, f)
    }

    fn decode_stored_block(
        bytes: &[u8],
        block: &StoredBlock<'_>,
        raw_len: &mut usize,
        f: impl FnMut(RowKey, RowState, Option<u64>),
    ) -> Result<()> {
        Self::read_stored_block(bytes, block, raw_len, RowState::decode, f)
    }

    /// [`Self::decode_data_block_sized`] with each row's state kept in the
    /// row codec ([`RowBytes::read`]): the form the block cache holds.
    pub(crate) fn decode_data_block_bytes(
        bytes: &[u8],
        segment_id: &str,
        footer: &SegmentFooter,
        entry: &DataBlockEntry,
        raw_len: &mut usize,
    ) -> Result<Vec<BlockRow>> {
        let mut out = Vec::new();
        let block = StoredBlock::of(segment_id, footer, entry);
        Self::read_stored_block(bytes, &block, raw_len, RowBytes::read, |k, v, id| out.push((k, v, id)))?;
        Ok(out)
    }

    fn read_stored_block<R>(
        bytes: &[u8],
        block: &StoredBlock<'_>,
        raw_len: &mut usize,
        read: impl Fn(&mut BinReader<'_>) -> Result<R>,
        mut f: impl FnMut(RowKey, R, Option<u64>),
    ) -> Result<()> {
        check_segment_version(block.version)?;
        let raw = block.unpack(bytes)?;
        *raw_len = raw.len();
        let mut r = BinReader::new(&raw);
        let min_row = MIN_BLOCK_KEY_BYTES + MIN_ROW_STATE_BYTES + 1;
        let (count, _) = r.read_count(min_row, "data block rows")?;
        let mut keys = BlockKeyReader::default();
        for _ in 0..count {
            let k = keys.next(&mut r)?;
            let v = read(&mut r)?;
            let id = read_doc_id(&mut r)?;
            f(k, v, id);
        }
        Ok(())
    }

    /// Read only the 32-byte trailer and footer range from object storage
    /// (of a segment written without a transformer).
    pub fn read_footer<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
    ) -> Result<SegmentFooter> {
        Self::read_footer_with(store, segment_id, &BlockTransformerRef::default())
    }

    /// [`Self::read_footer`] of a segment written with `transformer` under
    /// the id `segment_id`. Reads through the returned footer
    /// ([`Self::get`], [`Self::scan_range`], [`Self::iter_rows`],
    /// [`Self::block_rows`], [`SegmentCursor`]) use the transformer.
    pub fn read_footer_with<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        transformer: &BlockTransformerRef,
    ) -> Result<SegmentFooter> {
        let total_len = store.len(segment_id)?;
        if total_len < (SEGMENT_MAGIC.len() + TRAILER_LEN) as u64 {
            return Err(Error::CorruptSegment(format!(
                "segment '{segment_id}' too small ({total_len} bytes)"
            )));
        }
        let trailer_bytes =
            store.get_range(segment_id, total_len - TRAILER_LEN as u64, TRAILER_LEN)?;
        let trailer = Self::decode_trailer(&trailer_bytes)?;
        let footer_end = trailer
            .footer_offset
            .checked_add(trailer.footer_len as u64);
        if footer_end.is_none_or(|end| end > total_len - TRAILER_LEN as u64) {
            return Err(Error::CorruptSegment(format!(
                "segment '{segment_id}' footer range {}+{} exceeds data length {}",
                trailer.footer_offset,
                trailer.footer_len,
                total_len - TRAILER_LEN as u64
            )));
        }
        let footer_bytes = store.get_range(
            segment_id,
            trailer.footer_offset,
            trailer.footer_len as usize,
        )?;
        let loc = FooterLoc {
            offset: trailer.footer_offset,
            len: trailer.footer_len,
            crc32: trailer.footer_crc32,
        };
        Self::decode_footer_with(&footer_bytes, loc, segment_id, transformer)
    }

    /// Decode a single data block via one range read and verify its CRC32.
    /// `version` is the owning footer's segment format version. For a
    /// segment written without a transformer; [`Self::block_rows`] reads
    /// through the footer's.
    pub fn read_data_block<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        entry: &DataBlockEntry,
        version: u32,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let bytes = store.get_range(segment_id, entry.offset, entry.len as usize)?;
        Self::decode_data_block_checked_versioned(&bytes, entry.crc32, entry.compressed, version)
    }

    /// [`Self::read_data_block`] with each row's document id.
    pub fn read_data_block_with_doc_ids<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        entry: &DataBlockEntry,
        version: u32,
    ) -> Result<Vec<DocRow>> {
        let bytes = store.get_range(segment_id, entry.offset, entry.len as usize)?;
        Self::decode_data_block_with_doc_ids(&bytes, entry.crc32, entry.compressed, version)
    }

    /// Point lookup for one `RowKey` using binary search over the footer directory
    /// and a single range read.
    pub fn get<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        key: &RowKey,
    ) -> Result<Option<RowState>> {
        Ok(Self::get_with_doc_id(store, segment_id, footer, key)?.map(|(row, _)| row))
    }

    /// [`Self::get`] with the document id stored next to the row.
    pub fn get_with_doc_id<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        key: &RowKey,
    ) -> Result<Option<(RowState, Option<u64>)>> {
        if footer
            .key_bloom
            .as_ref()
            .is_some_and(|b| !b.may_contain(key))
        {
            return Ok(None);
        }
        let idx = footer.data_blocks.partition_point(|b| &b.max_key < key);
        if idx >= footer.data_blocks.len() {
            return Ok(None);
        }
        let block = &footer.data_blocks[idx];
        if key < &block.min_key {
            return Ok(None);
        }
        let rows = Self::block_rows(store, segment_id, footer, block)?;
        Ok(match rows.binary_search_by(|(k, _, _)| k.cmp(key)) {
            Ok(pos) => {
                let (_, row, id) = &rows[pos];
                Some((row.decode(), *id))
            }
            Err(_) => None,
        })
    }

    /// Decoded rows of one data block of `footer`, from the footer's block
    /// cache when it has one. The [`crate::block_cache::CacheRole`] of
    /// `footer.cache` decides whether a hit marks the block used and whether
    /// a block read here is cached.
    pub fn block_rows<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        entry: &DataBlockEntry,
    ) -> Result<CachedBlock> {
        if let Some(rows) = footer.cache.get(entry.offset) {
            return Ok(rows);
        }
        if !footer.cache.admits() {
            return Ok(Arc::new(Self::read_block_bytes(store, segment_id, footer, entry)?));
        }
        Self::read_and_cache(store, segment_id, footer, entry)
    }

    /// A block the cache missed, read and put in the cache.
    fn read_and_cache<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        entry: &DataBlockEntry,
    ) -> Result<CachedBlock> {
        let bytes = store.get_range(segment_id, entry.offset, entry.len as usize)?;
        let mut raw_len = 0;
        let rows = Arc::new(Self::decode_data_block_bytes(&bytes, segment_id, footer, entry, &mut raw_len)?);
        footer.cache.insert(entry.offset, rows.clone(), raw_len);
        Ok(rows)
    }

    /// [`Self::block_rows`] decoded, for a reader that consumes the rows.
    fn block_rows_owned<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        entry: &DataBlockEntry,
    ) -> Result<Vec<DocRow>> {
        let rows = match footer.cache.get(entry.offset) {
            Some(rows) => rows,
            None if !footer.cache.admits() => return Self::read_block(store, segment_id, footer, entry),
            None => Self::read_and_cache(store, segment_id, footer, entry)?,
        };
        Ok(rows.iter().map(|(k, r, id)| (k.clone(), r.decode(), *id)).collect())
    }

    /// One range read of data block `entry` of `footer`, decoded through
    /// the footer's transformer, outside the block cache.
    pub(crate) fn read_block<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        entry: &DataBlockEntry,
    ) -> Result<Vec<DocRow>> {
        let bytes = store.get_range(segment_id, entry.offset, entry.len as usize)?;
        Self::decode_data_block_of(&bytes, segment_id, footer, entry)
    }

    /// [`Self::read_block`] in the block cache's form ([`BlockRow`]).
    pub(crate) fn read_block_bytes<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        entry: &DataBlockEntry,
    ) -> Result<Vec<BlockRow>> {
        let bytes = store.get_range(segment_id, entry.offset, entry.len as usize)?;
        Self::decode_data_block_bytes(&bytes, segment_id, footer, entry, &mut 0)
    }

    /// Scan rows belonging to a model within optional `[start_id, end_id)` bounds
    /// by range-reading only overlapping data blocks.
    pub fn scan_range<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        model: &str,
        start_id: Option<&str>,
        end_id: Option<&str>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let mut out = Vec::new();
        for block in &footer.data_blocks {
            if block.max_key.model.as_str() < model {
                continue;
            }
            if block.min_key.model.as_str() > model {
                break;
            }
            if let Some(s) = start_id {
                if block.max_key.model.as_str() == model && block.max_key.id.as_str() < s {
                    continue;
                }
            }
            if let Some(e) = end_id {
                if block.min_key.model.as_str() == model && block.min_key.id.as_str() >= e {
                    break;
                }
            }
            let rows = Self::block_rows(store, segment_id, footer, block)?;
            for (k, v, _) in rows.iter() {
                if k.model != model {
                    continue;
                }
                if let Some(s) = start_id {
                    if k.id.as_str() < s {
                        continue;
                    }
                }
                if let Some(e) = end_id {
                    if k.id.as_str() >= e {
                        continue;
                    }
                }
                out.push((k.clone(), v.decode()));
            }
        }
        Ok(out)
    }

    /// Scan all rows belonging to a model in this segment by range-reading only
    /// data blocks overlapping `(model, "")..=(model, max)`.
    pub fn scan_model<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        model: &str,
    ) -> Result<Vec<(RowKey, RowState)>> {
        Self::scan_range(store, segment_id, footer, model, None, None)
    }

    /// Streaming block-by-block iterator over all rows in a segment (keeps only
    /// one decoded data block in memory at a time for streaming k-way compaction).
    /// A scan: see [`Self::iter_rows_with_doc_ids`].
    pub fn iter_rows<'a, O: ObjectStore + ?Sized>(
        store: &'a O,
        segment_id: String,
        footer: SegmentFooter,
    ) -> SegmentRowIter<'a, O> {
        SegmentRowIter {
            inner: Self::iter_rows_with_doc_ids(store, segment_id, footer),
        }
    }

    /// [`Self::iter_rows`] with each row's document id. A scan of the whole
    /// segment: blocks the footer's block cache holds are read from it, and
    /// the scan neither marks them used nor caches the blocks it reads
    /// ([`BlockCacheRef::for_scan`]).
    pub fn iter_rows_with_doc_ids<'a, O: ObjectStore + ?Sized>(
        store: &'a O,
        segment_id: String,
        mut footer: SegmentFooter,
    ) -> SegmentDocRowIter<'a, O> {
        footer.cache = footer.cache.for_scan();
        SegmentDocRowIter {
            store,
            segment_id,
            footer,
            next_block_idx: 0,
            current_rows: Vec::new().into_iter(),
        }
    }
}

/// A segment's rows in key order, block by block, owning its position
/// (unlike [`SegmentDocRowIter`], it borrows the store only per call), so
/// a resumable job can keep it between steps. A scan of the whole segment,
/// as [`SegmentReader::iter_rows_with_doc_ids`].
pub struct SegmentCursor {
    segment_id: String,
    footer: SegmentFooter,
    next_block: usize,
    rows: std::collections::VecDeque<DocRow>,
}

impl SegmentCursor {
    pub fn new(segment_id: String, mut footer: SegmentFooter) -> Self {
        footer.cache = footer.cache.for_scan();
        Self {
            segment_id,
            footer,
            next_block: 0,
            rows: std::collections::VecDeque::new(),
        }
    }

    pub fn segment_id(&self) -> &str {
        &self.segment_id
    }

    pub fn footer(&self) -> &SegmentFooter {
        &self.footer
    }

    /// The next row, reading the next data block when the current one is
    /// used up.
    pub fn next<O: ObjectStore + ?Sized>(&mut self, store: &O) -> Result<Option<DocRow>> {
        if self.fill(store)? {
            Ok(self.rows.pop_front())
        } else {
            Ok(None)
        }
    }

    /// Key of the next row (reading a block if needed).
    pub fn peek_key<O: ObjectStore + ?Sized>(&mut self, store: &O) -> Result<Option<&RowKey>> {
        if self.fill(store)? {
            Ok(self.rows.front().map(|(k, _, _)| k))
        } else {
            Ok(None)
        }
    }

    fn fill<O: ObjectStore + ?Sized>(&mut self, store: &O) -> Result<bool> {
        while self.rows.is_empty() {
            let Some(entry) = self.footer.data_blocks.get(self.next_block) else {
                return Ok(false);
            };
            self.next_block += 1;
            self.rows =
                SegmentReader::block_rows_owned(store, &self.segment_id, &self.footer, entry)?
                    .into();
        }
        Ok(true)
    }
}

pub struct SegmentRowIter<'a, O: ObjectStore + ?Sized> {
    inner: SegmentDocRowIter<'a, O>,
}

impl<'a, O: ObjectStore + ?Sized> Iterator for SegmentRowIter<'a, O> {
    type Item = Result<(RowKey, RowState)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|r| r.map(|(k, v, _)| (k, v)))
    }
}

/// Streaming block-by-block iterator over `(RowKey, RowState, docId)`.
pub struct SegmentDocRowIter<'a, O: ObjectStore + ?Sized> {
    store: &'a O,
    segment_id: String,
    footer: SegmentFooter,
    next_block_idx: usize,
    current_rows: std::vec::IntoIter<DocRow>,
}

impl<'a, O: ObjectStore + ?Sized> Iterator for SegmentDocRowIter<'a, O> {
    type Item = Result<DocRow>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(item) = self.current_rows.next() {
                return Some(Ok(item));
            }
            if self.next_block_idx >= self.footer.data_blocks.len() {
                return None;
            }
            let entry = &self.footer.data_blocks[self.next_block_idx];
            self.next_block_idx += 1;
            match SegmentReader::block_rows_owned(
                self.store,
                &self.segment_id,
                &self.footer,
                entry,
            ) {
                Ok(rows) => self.current_rows = rows.into_iter(),
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{FieldSchema, FieldType, ModelSchema};
    use crate::storage::MemoryObjectStore;
    use crate::value::{FieldEntry, FieldValue, Value};

    fn schema() -> SchemaDescriptor {
        let mut s = SchemaDescriptor::new();
        s.add_model(ModelSchema {
            name: "Issue".into(),
            load_strategy: Default::default(),
            fields: vec![FieldSchema {
                name: "teamId".into(),
                field_type: FieldType::String,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            }],
            indexes: vec![],
            allowed_sync_group_prefixes: vec![],
        });
        s
    }

    fn rows(n: usize) -> BTreeMap<RowKey, RowState> {
        (0..n)
            .map(|i| {
                let mut row = RowState {
                    updated_seq: i as u64 + 1,
                    ..Default::default()
                };
                let field = |v: String| FieldEntry {
                    seq: i as u64 + 1,
                    value: FieldValue::Scalar(Value::String(v)),
                };
                row.fields
                    .insert("teamId".into(), field(format!("team-{}", i % 3)));
                row.fields.insert(
                    "title".into(),
                    field(format!("Repetitive issue title number {i} for compression")),
                );
                row.sync_groups.insert(format!("team:team-{}", i % 3));
                (RowKey::new("Issue", format!("issue-{i:05}")), row)
            })
            .collect()
    }

    fn read_everything(bytes: &[u8]) -> (SegmentFooter, Vec<(RowKey, RowState)>) {
        let store = MemoryObjectStore::new();
        store.put("s", bytes.to_vec()).unwrap();
        let footer = SegmentReader::read_footer(&store, "s").unwrap();
        let all: Vec<_> = SegmentReader::iter_rows(&store, "s".into(), footer.clone())
            .collect::<Result<_>>()
            .unwrap();
        (footer, all)
    }

    #[test]
    fn compresses_blocks() {
        let rows = rows(400);
        let (bytes, _) = SegmentBuilder::new(4096).build("seg", 0, &rows, &schema());
        let (footer, all) = read_everything(&bytes);
        assert_eq!(footer.version, SEGMENT_VERSION);
        assert!(footer.data_blocks.len() > 1);
        assert!(footer.data_blocks.iter().all(|b| b.compressed));
        assert_eq!(all.len(), 400);
        assert_eq!(all, rows.clone().into_iter().collect::<Vec<_>>());

        // Stateless range-read helpers honour the per-block flag.
        let b = &footer.data_blocks[0];
        let block = &bytes[b.offset as usize..(b.offset + b.len as u64) as usize];
        let decoded = SegmentReader::decode_data_block_checked(block, b.crc32, true).unwrap();
        assert_eq!(decoded.len(), b.row_count as usize);
        assert!(SegmentReader::decode_data_block_checked(block, b.crc32 ^ 1, true).is_err());
    }

    #[test]
    fn segments_older_than_v8_are_rejected_with_a_clear_error() {
        let (bytes, _) = SegmentBuilder::new(4096).build("seg", 0, &rows(40), &schema());
        let (footer, _) = read_everything(&bytes);
        let no_longer = |e: Error| {
            let msg = e.to_string();
            assert!(msg.contains("is no longer read") && msg.contains("reads v8 segments only"), "{msg}");
        };
        for old in 1..SEGMENT_VERSION {
            // The trailer names the version.
            let mut t = bytes[bytes.len() - TRAILER_LEN..].to_vec();
            t[16..20].copy_from_slice(&old.to_le_bytes());
            no_longer(SegmentReader::decode_trailer(&t).unwrap_err());
            // So does the footer.
            let mut f = footer.encode();
            f[..4].copy_from_slice(&old.to_le_bytes());
            no_longer(SegmentFooter::decode(&f).unwrap_err());
            // And blocks are decoded for the footer's version.
            let b = &footer.data_blocks[0];
            let block = &bytes[b.offset as usize..(b.offset + b.len as u64) as usize];
            no_longer(
                SegmentReader::decode_data_block_checked_versioned(block, b.crc32, b.compressed, old)
                    .unwrap_err(),
            );
        }
        let mut f = footer.encode();
        f[..4].copy_from_slice(&(SEGMENT_VERSION + 1).to_le_bytes());
        assert!(SegmentFooter::decode(&f).unwrap_err().to_string().contains("unsupported segment format v9"));
    }

    #[test]
    fn footer_json_without_compressed_flag_defaults_to_uncompressed() {
        let json = r#"{"min_key":{"model":"A","id":"1"},"max_key":{"model":"A","id":"2"},"offset":8,"len":10,"crc32":1,"row_count":2}"#;
        let entry: DataBlockEntry = serde_json::from_str(json).unwrap();
        assert!(!entry.compressed);
    }

    #[test]
    fn row_fields_and_document_ids_round_trip() {
        let mut rows = rows(3);
        let row = rows.values_mut().next().unwrap();
        row.recreated_seq = 2;
        row.sync_groups_seq = 1;
        row.fields.insert(
            "body".into(),
            FieldEntry {
                seq: 3,
                value: FieldValue::Crdt(crate::value::CrdtFieldState {
                    checkpoint: b"cp".to_vec(),
                    checkpoint_covered_seq: 2,
                    updates: vec![(3, b"u".to_vec())],
                }),
            },
        );
        let ids: BTreeMap<RowKey, u64> = rows.keys().take(2).cloned().zip([7, u64::MAX]).collect();
        let (bytes, _) = SegmentBuilder::default().build_with_doc_ids("seg", 0, &rows, &ids, &schema());
        let (footer, all) = read_everything(&bytes);
        assert_eq!(footer.version, SEGMENT_VERSION);
        assert_eq!(all, rows.clone().into_iter().collect::<Vec<_>>());

        let b = &footer.data_blocks[0];
        let block = &bytes[b.offset as usize..(b.offset + b.len as u64) as usize];
        let with_ids =
            SegmentReader::decode_data_block_with_doc_ids(block, b.crc32, b.compressed, SEGMENT_VERSION)
                .unwrap();
        let got_ids: Vec<Option<u64>> = with_ids.iter().map(|(_, _, id)| *id).collect();
        assert_eq!(got_ids, vec![Some(7), Some(u64::MAX), None]);
        assert!(SegmentReader::decode_data_block_checked_versioned(block, b.crc32, b.compressed, 9).is_err());

        // Point lookups and iteration return the stored ids.
        let store = MemoryObjectStore::new();
        store.put("s", bytes.clone()).unwrap();
        let (first, _) = rows.iter().next().unwrap();
        let (_, id) = SegmentReader::get_with_doc_id(&store, "s", &footer, first).unwrap().unwrap();
        assert_eq!(id, Some(7));
        let iter_ids: Vec<Option<u64>> = SegmentReader::iter_rows_with_doc_ids(&store, "s".into(), footer)
            .map(|r| r.unwrap().2)
            .collect();
        assert_eq!(iter_ids, got_ids);
    }

    #[test]
    fn corrupt_footer_ranges_and_counts_are_rejected() {
        let (bytes, _) = SegmentBuilder::default().build("seg", 0, &rows(5), &schema());
        // Trailer pointing the footer past the end of the data region.
        let mut bad = bytes.clone();
        let t = bad.len() - TRAILER_LEN;
        bad[t..t + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        let store = MemoryObjectStore::new();
        store.put("bad", bad).unwrap();
        assert!(matches!(
            SegmentReader::read_footer(&store, "bad"),
            Err(Error::CorruptSegment(_))
        ));

        // Footer claiming u32::MAX data blocks.
        let mut w = BinWriter::new();
        w.write_u32(SEGMENT_VERSION);
        w.write_u64(0);
        w.write_u64(0);
        w.write_u64(0);
        w.write_u32(u32::MAX);
        assert!(SegmentFooter::decode(&w.into_bytes()).is_err());

        // Data block claiming u32::MAX rows.
        let mut w = BinWriter::new();
        w.write_u32(u32::MAX);
        let raw = w.into_bytes();
        assert!(SegmentReader::decode_data_block_checked(&raw, crc32fast::hash(&raw), false).is_err());
    }
}
