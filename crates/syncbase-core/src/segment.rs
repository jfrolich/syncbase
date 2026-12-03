use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::block_cache::{BlockCacheRef, CachedBlock};
use crate::codec::{BinReader, BinWriter};
use crate::error::{Error, Result};
use crate::manifest::SegmentMeta;
use crate::query::bloom::KeyBloomFilter;
use crate::schema::{full_text_index_name, tokenize_full_text, SchemaDescriptor};
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState};

pub const SEGMENT_MAGIC: &[u8; 8] = b"SBSEG001";
pub const TRAILER_LEN: usize = 32;
pub const DEFAULT_BLOCK_SIZE: usize = 16 * 1024;
/// Footer/trailer version written by `SegmentBuilder`.
/// - Version 1: raw uncompressed blocks, implicit `schema_version = 1`.
/// - Version 2: per-block `compressed` flag (LZ4 block, size-prepended).
/// - Version 3: records `schema_version: u32` in both the footer and trailer.
/// - Version 4: rows carry `recreated_seq` + `sync_groups_seq`, CRDT fields
///   carry `checkpoint_covered_seq` (older versions decode them as 0).
/// - Version 5: the footer carries a 256-bit split-block `KeyBloomFilter`
///   over every `RowKey`, and `indexed` fields gain ordered `__ord:<field>`
///   postings. Data and posting block layouts are unchanged from v4.
/// - Version 6: each row in a data block is followed by its optional
///   document id (RFC 0003 section 5): `u8 0` for none, or `u8 1` and a
///   LEB128 varint. The id is not part of `RowState`. Older versions decode
///   every row with no document id. Posting blocks, footer and Bloom filter
///   are unchanged from v5.
pub const SEGMENT_VERSION: u32 = 6;

/// First segment version whose data blocks carry a document id per row.
pub const DOC_ID_VERSION: u32 = 6;

/// First segment version whose footer carries `key_bloom` and whose posting
/// blocks hold `__ord:<field>` ordered postings.
pub const ORDERED_POSTINGS_VERSION: u32 = 5;

/// Minimum encoded size of a `RowKey` (two u32 length prefixes).
const MIN_ROW_KEY_BYTES: usize = 8;
/// Minimum encoded size of a `PostingKey` (three u32 length prefixes).
const MIN_POSTING_KEY_BYTES: usize = 12;
/// Minimum encoded size of a v1+ `RowState` (seq + bool + two counts).
const MIN_ROW_STATE_BYTES: usize = 17;

/// A decoded row with the document id stored next to it (segment v6+).
pub type DocRow = (RowKey, RowState, Option<u64>);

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

fn default_schema_version() -> u32 {
    1
}
/// Upper bound on a decompressed block, guarding against corrupt size prefixes.
const MAX_DECOMPRESSED_BLOCK: usize = 256 * 1024 * 1024;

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

/// Verify the CRC32 of stored block bytes and undo LZ4 compression if needed.
fn unpack_block(
    bytes: &[u8],
    expected_crc32: u32,
    compressed: bool,
) -> Result<std::borrow::Cow<'_, [u8]>> {
    let actual = crc32fast::hash(bytes);
    if actual != expected_crc32 {
        return Err(Error::ChecksumMismatch {
            expected: expected_crc32,
            actual,
        });
    }
    if !compressed {
        return Ok(std::borrow::Cow::Borrowed(bytes));
    }
    if bytes.len() < 4 {
        return Err(Error::CorruptSegment("truncated compressed block".into()));
    }
    let size = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    if size > MAX_DECOMPRESSED_BLOCK {
        return Err(Error::CorruptSegment(format!(
            "compressed block claims {size} bytes"
        )));
    }
    lz4_flex::block::decompress_size_prepended(bytes)
        .map(std::borrow::Cow::Owned)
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
    fn is_below(&self, pk: &PostingKey) -> bool {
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
    fn is_above(&self, pk: &PostingKey) -> bool {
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

    fn encode(&self, w: &mut BinWriter) {
        w.write_str(&self.model);
        w.write_str(&self.index_name);
        w.write_str(&self.key_value);
    }

    fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        Ok(Self {
            model: r.read_str()?,
            index_name: r.read_str()?,
            key_value: r.read_str()?,
        })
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
pub struct PostingBlockEntry {
    pub min_key: PostingKey,
    pub max_key: PostingKey,
    pub offset: u64,
    pub len: u32,
    pub crc32: u32,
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
    pub posting_blocks: Vec<PostingBlockEntry>,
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
}

impl SegmentFooter {
    /// `false` when the segment definitely holds no row (live or tombstone)
    /// for `key`: outside the data-block key span or rejected by `key_bloom`.
    pub fn may_contain_key(&self, key: &RowKey) -> bool {
        let (Some(first), Some(last)) = (self.data_blocks.first(), self.data_blocks.last()) else {
            return false;
        };
        if key < &first.min_key || key > &last.max_key {
            return false;
        }
        self.key_bloom.as_ref().is_none_or(|b| b.may_contain(key))
    }

    /// Whether posting blocks include `__ord:<field>` ordered postings.
    pub fn has_ordered_postings(&self) -> bool {
        self.version >= ORDERED_POSTINGS_VERSION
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
            if self.version >= 2 {
                w.write_bool(b.compressed);
            }
        }
        w.write_u32(self.posting_blocks.len() as u32);
        for p in &self.posting_blocks {
            p.min_key.encode(&mut w);
            p.max_key.encode(&mut w);
            w.write_u64(p.offset);
            w.write_u32(p.len);
            w.write_u32(p.crc32);
            if self.version >= 2 {
                w.write_bool(p.compressed);
            }
        }
        w.write_u32(self.sync_groups.len() as u32);
        for sg in &self.sync_groups {
            w.write_str(sg);
        }
        if self.version >= 3 {
            w.write_u32(self.schema_version);
        }
        if self.version >= ORDERED_POSTINGS_VERSION {
            w.write_bool(self.key_bloom.is_some());
            if let Some(bloom) = &self.key_bloom {
                bloom.encode(&mut w);
            }
        }
        w.into_bytes()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = BinReader::new(bytes);
        let version = r.read_u32()?;
        if !(1..=SEGMENT_VERSION).contains(&version) {
            return Err(Error::CorruptSegment(format!(
                "unsupported segment version {version}"
            )));
        }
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
            let compressed = version >= 2 && r.read_bool()?;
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
        let (pb_len, pb_cap) =
            r.read_count(2 * MIN_POSTING_KEY_BYTES + 16, "SegmentFooter.posting_blocks")?;
        let mut posting_blocks = Vec::with_capacity(pb_cap);
        for _ in 0..pb_len {
            let min_key = PostingKey::decode(&mut r)?;
            let max_key = PostingKey::decode(&mut r)?;
            let offset = r.read_u64()?;
            let len = r.read_u32()?;
            let crc32 = r.read_u32()?;
            let compressed = version >= 2 && r.read_bool()?;
            posting_blocks.push(PostingBlockEntry {
                min_key,
                max_key,
                offset,
                len,
                crc32,
                compressed,
            });
        }
        let (sg_len, sg_cap) = r.read_count(4, "SegmentFooter.sync_groups")?;
        let mut sync_groups = Vec::with_capacity(sg_cap);
        for _ in 0..sg_len {
            sync_groups.push(r.read_str()?);
        }
        let schema_version = if version >= 3 { r.read_u32()? } else { 1 };
        let key_bloom = if version >= ORDERED_POSTINGS_VERSION && r.read_bool()? {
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
            posting_blocks,
            sync_groups,
            schema_version,
            key_bloom,
            cache: BlockCacheRef::default(),
        })
    }
}

/// Builds an immutable, block-based, range-readable segment file (`SBSEG001`).
pub struct SegmentBuilder {
    block_size: usize,
    schema_version: u32,
}

impl SegmentBuilder {
    pub fn new(block_size: usize) -> Self {
        Self {
            block_size: block_size.max(512),
            schema_version: 1,
        }
    }

    pub fn with_schema_version(mut self, schema_version: u32) -> Self {
        self.schema_version = schema_version.max(1);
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
    pub fn build_with_doc_ids(
        &self,
        segment_id: impl Into<String>,
        level: u8,
        rows: &BTreeMap<RowKey, RowState>,
        doc_ids: &BTreeMap<RowKey, u64>,
        schema: &SchemaDescriptor,
    ) -> (Vec<u8>, SegmentMeta) {
        let segment_id = segment_id.into();
        let doc_id = |key: &RowKey| -> Option<u64> {
            if doc_ids.is_empty() {
                None
            } else {
                doc_ids.get(key).copied()
            }
        };
        let mut out = BinWriter::new();
        out.write_raw(SEGMENT_MAGIC);

        let mut data_blocks = Vec::new();
        let mut postings: BTreeMap<PostingKey, Vec<RowKey>> = BTreeMap::new();
        let mut all_sync_groups: BTreeSet<String> = BTreeSet::new();

        let mut min_seq = u64::MAX;
        let mut max_seq = 0u64;
        let mut min_key: Option<RowKey> = None;
        let mut max_key: Option<RowKey> = None;

        // Chunk sorted rows into fixed-budget data blocks.
        let mut cur_block = BinWriter::with_capacity(self.block_size);
        let mut cur_rows = Vec::<(&RowKey, &RowState, Option<u64>)>::new();

        let flush_data_block =
            |out: &mut BinWriter,
             blocks: &mut Vec<DataBlockEntry>,
             cur_rows: &mut Vec<(&RowKey, &RowState, Option<u64>)>| {
                if cur_rows.is_empty() {
                    return;
                }
                let mut bw = BinWriter::new();
                bw.write_u32(cur_rows.len() as u32);
                for (k, v, id) in cur_rows.iter() {
                    k.encode(&mut bw);
                    v.encode(&mut bw);
                    write_doc_id(&mut bw, *id);
                }
                let (block_bytes, compressed) = compress_block(bw.into_bytes());
                let crc32 = crc32fast::hash(&block_bytes);
                let offset = out.len() as u64;
                let len = block_bytes.len() as u32;
                out.write_raw(&block_bytes);
                blocks.push(DataBlockEntry {
                    min_key: cur_rows.first().unwrap().0.clone(),
                    max_key: cur_rows.last().unwrap().0.clone(),
                    offset,
                    len,
                    crc32,
                    row_count: cur_rows.len() as u32,
                    compressed,
                });
                cur_rows.clear();
            };

        for (key, row) in rows {
            if min_key.is_none() {
                min_key = Some(key.clone());
            }
            max_key = Some(key.clone());
            min_seq = min_seq.min(row.updated_seq);
            max_seq = max_seq.max(row.updated_seq);

            // Build posting lists for live rows.
            if !row.is_deleted() {
                for (index_name, index_val) in schema.extract_index_keys(&key.model, row) {
                    postings
                        .entry(PostingKey::index(&key.model, index_name, index_val))
                        .or_default()
                        .push(key.clone());
                }
                for sg in &row.sync_groups {
                    all_sync_groups.insert(sg.clone());
                    postings
                        .entry(PostingKey::sync_group(sg))
                        .or_default()
                        .push(key.clone());
                }
            }

            // Estimate encoded size by writing into scratch buffer.
            let id = doc_id(key);
            let before = cur_block.len();
            key.encode(&mut cur_block);
            row.encode(&mut cur_block);
            write_doc_id(&mut cur_block, id);
            let added = cur_block.len() - before;

            if !cur_rows.is_empty() && cur_block.len() > self.block_size && added > 0 {
                flush_data_block(&mut out, &mut data_blocks, &mut cur_rows);
                cur_block = BinWriter::with_capacity(self.block_size);
                key.encode(&mut cur_block);
                row.encode(&mut cur_block);
                write_doc_id(&mut cur_block, id);
            }
            cur_rows.push((key, row, id));
        }
        flush_data_block(&mut out, &mut data_blocks, &mut cur_rows);

        // Chunk sorted posting lists into posting blocks.
        let mut posting_blocks = Vec::new();
        let mut cur_postings = Vec::<(&PostingKey, &Vec<RowKey>)>::new();
        let mut cur_posting_bytes = 0usize;

        let flush_posting_block =
            |out: &mut BinWriter,
             blocks: &mut Vec<PostingBlockEntry>,
             cur: &mut Vec<(&PostingKey, &Vec<RowKey>)>| {
                if cur.is_empty() {
                    return;
                }
                let mut bw = BinWriter::new();
                bw.write_u32(cur.len() as u32);
                for (pk, row_keys) in cur.iter() {
                    pk.encode(&mut bw);
                    bw.write_u32(row_keys.len() as u32);
                    for rk in *row_keys {
                        rk.encode(&mut bw);
                    }
                }
                let (block_bytes, compressed) = compress_block(bw.into_bytes());
                let crc32 = crc32fast::hash(&block_bytes);
                let offset = out.len() as u64;
                let len = block_bytes.len() as u32;
                out.write_raw(&block_bytes);
                blocks.push(PostingBlockEntry {
                    min_key: cur.first().unwrap().0.clone(),
                    max_key: cur.last().unwrap().0.clone(),
                    offset,
                    len,
                    crc32,
                    compressed,
                });
                cur.clear();
            };

        for (pk, row_keys) in &postings {
            let est = pk.model.len()
                + pk.index_name.len()
                + pk.key_value.len()
                + row_keys.len() * 24
                + 16;
            if !cur_postings.is_empty() && cur_posting_bytes + est > self.block_size {
                flush_posting_block(&mut out, &mut posting_blocks, &mut cur_postings);
                cur_posting_bytes = 0;
            }
            cur_postings.push((pk, row_keys));
            cur_posting_bytes += est;
        }
        flush_posting_block(&mut out, &mut posting_blocks, &mut cur_postings);

        if min_seq == u64::MAX {
            min_seq = 0;
        }
        let sync_groups: Vec<String> = all_sync_groups.into_iter().collect();
        let footer = SegmentFooter {
            version: SEGMENT_VERSION,
            min_seq,
            max_seq,
            row_count: rows.len() as u64,
            data_blocks,
            posting_blocks,
            sync_groups: sync_groups.clone(),
            schema_version: self.schema_version,
            key_bloom: Some(KeyBloomFilter::from_keys(rows.keys())),
            cache: BlockCacheRef::default(),
        };
        let footer_bytes = footer.encode();
        let footer_offset = out.len() as u64;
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
            id: segment_id,
            level,
            min_seq,
            max_seq,
            min_key,
            max_key,
            byte_size: bytes.len() as u64,
            row_count: rows.len() as u64,
            sync_groups,
            schema_version: self.schema_version,
        };
        (bytes, meta)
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
        let raw_schema_version = tr.read_u32()?;
        let schema_version = if version >= 3 && raw_schema_version >= 1 {
            raw_schema_version
        } else {
            1
        };
        Ok(SegmentTrailer {
            footer_offset,
            footer_len,
            footer_crc32,
            schema_version,
        })
    }

    /// Verify CRC32 and decode footer bytes returned by a single range read.
    pub fn decode_footer_checked(
        footer_bytes: &[u8],
        expected_crc32: u32,
    ) -> Result<SegmentFooter> {
        let actual_crc = crc32fast::hash(footer_bytes);
        if actual_crc != expected_crc32 {
            return Err(Error::ChecksumMismatch {
                expected: expected_crc32,
                actual: actual_crc,
            });
        }
        SegmentFooter::decode(footer_bytes)
    }

    /// Verify CRC32, LZ4-decompress when `compressed`, and decode one data
    /// block (current `SEGMENT_VERSION` layout) returned by a range read.
    pub fn decode_data_block_checked(
        bytes: &[u8],
        expected_crc32: u32,
        compressed: bool,
    ) -> Result<Vec<(RowKey, RowState)>> {
        Self::decode_data_block_checked_versioned(bytes, expected_crc32, compressed, SEGMENT_VERSION)
    }

    /// Like `decode_data_block_checked`, decoding rows written by segment
    /// format `version` (the footer's `version`, 1..=6). Document ids (v6)
    /// are dropped; see [`Self::decode_data_block_with_doc_ids`].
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

    /// Decode one data block with the document id of each row (`None` for
    /// every row of a segment older than v6).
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
        Self::decode_data_block_sized(bytes, expected_crc32, compressed, version, &mut 0, f)
    }

    /// [`Self::decode_data_block_into`] reporting the decompressed size.
    pub(crate) fn decode_data_block_sized(
        bytes: &[u8],
        expected_crc32: u32,
        compressed: bool,
        version: u32,
        raw_len: &mut usize,
        mut f: impl FnMut(RowKey, RowState, Option<u64>),
    ) -> Result<()> {
        if !(1..=SEGMENT_VERSION).contains(&version) {
            return Err(Error::CorruptSegment(format!(
                "unsupported segment version {version}"
            )));
        }
        let raw = unpack_block(bytes, expected_crc32, compressed)?;
        *raw_len = raw.len();
        let mut r = BinReader::new(&raw);
        let min_row = MIN_ROW_KEY_BYTES + MIN_ROW_STATE_BYTES + usize::from(version >= DOC_ID_VERSION);
        let (count, _) = r.read_count(min_row, "data block rows")?;
        for _ in 0..count {
            let k = RowKey::decode(&mut r)?;
            let v = RowState::decode_versioned(&mut r, version)?;
            let id = if version >= DOC_ID_VERSION {
                read_doc_id(&mut r)?
            } else {
                None
            };
            f(k, v, id);
        }
        Ok(())
    }

    /// Verify CRC32, LZ4-decompress when `compressed`, and decode one
    /// posting-list block returned by a range read.
    pub fn decode_posting_block_checked(
        bytes: &[u8],
        expected_crc32: u32,
        compressed: bool,
    ) -> Result<Vec<(PostingKey, Vec<RowKey>)>> {
        let raw = unpack_block(bytes, expected_crc32, compressed)?;
        let mut r = BinReader::new(&raw);
        let (count, cap) = r.read_count(MIN_POSTING_KEY_BYTES + 4, "posting block entries")?;
        let mut out = Vec::with_capacity(cap);
        for _ in 0..count {
            let pk = PostingKey::decode(&mut r)?;
            let (n, n_cap) = r.read_count(MIN_ROW_KEY_BYTES, "posting row keys")?;
            let mut keys = Vec::with_capacity(n_cap);
            for _ in 0..n {
                keys.push(RowKey::decode(&mut r)?);
            }
            out.push((pk, keys));
        }
        Ok(out)
    }

    /// Read only the 32-byte trailer and footer range from object storage.
    pub fn read_footer<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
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
        Self::decode_footer_checked(&footer_bytes, trailer.footer_crc32)
    }

    /// Decode a single data block via one range read and verify its CRC32.
    /// `version` is the owning footer's segment format version.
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
                Some((row.clone(), *id))
            }
            Err(_) => None,
        })
    }

    /// Decoded rows of one data block of `footer`, from the footer's block
    /// cache when it has one (read, decoded and cached on a miss).
    pub fn block_rows<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        entry: &DataBlockEntry,
    ) -> Result<CachedBlock> {
        let Some((cache, seg)) = &footer.cache.0 else {
            return Ok(Arc::new(Self::read_data_block_with_doc_ids(
                store,
                segment_id,
                entry,
                footer.version,
            )?));
        };
        if let Some(rows) = cache.get(seg, entry.offset) {
            return Ok(rows);
        }
        let bytes = store.get_range(segment_id, entry.offset, entry.len as usize)?;
        let mut raw_len = 0;
        let mut out = Vec::with_capacity(entry.row_count as usize);
        Self::decode_data_block_sized(
            &bytes,
            entry.crc32,
            entry.compressed,
            footer.version,
            &mut raw_len,
            |k, v, id| out.push((k, v, id)),
        )?;
        let rows = Arc::new(out);
        cache.insert(seg, entry.offset, rows.clone(), raw_len);
        Ok(rows)
    }

    /// Look up matching `RowKey`s for a posting key (FK equality index or sync group)
    /// using binary search and a single range read.
    pub fn scan_posting<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        posting_key: &PostingKey,
    ) -> Result<Vec<RowKey>> {
        let idx = footer
            .posting_blocks
            .partition_point(|b| &b.max_key < posting_key);
        if idx >= footer.posting_blocks.len() {
            return Ok(Vec::new());
        }
        let entry = &footer.posting_blocks[idx];
        if posting_key < &entry.min_key {
            return Ok(Vec::new());
        }
        let bytes = store.get_range(segment_id, entry.offset, entry.len as usize)?;
        let raw = unpack_block(&bytes, entry.crc32, entry.compressed)?;
        let mut r = BinReader::new(&raw);
        let (count, _) = r.read_count(MIN_POSTING_KEY_BYTES + 4, "posting block entries")?;
        for _ in 0..count {
            let pk = PostingKey::decode(&mut r)?;
            let (n, n_cap) = r.read_count(MIN_ROW_KEY_BYTES, "posting row keys")?;
            let mut keys = Vec::with_capacity(n_cap);
            for _ in 0..n {
                keys.push(RowKey::decode(&mut r)?);
            }
            if &pk == posting_key {
                return Ok(keys);
            }
        }
        Ok(Vec::new())
    }

    /// Range scan over one posting-list index: every `(key_value, RowKey)` with
    /// `key_value` between `min_key` and `max_key` (each optional, inclusive or
    /// exclusive). Only posting blocks whose `[min_key, max_key]` footer bounds
    /// overlap the range are read. Results are deduplicated and sorted by
    /// `(key_value, RowKey)` (reversed when `descending`), then truncated to `limit`.
    ///
    /// Composite indexes (`\x1f`-joined parts) support prefix + range queries,
    /// e.g. `min_key = "eng\x1f"`, `max_key = "eng\x1f\u{10ffff}"`.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_posting_range<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        model: &str,
        index_name: &str,
        min_key: Option<&str>,
        max_key: Option<&str>,
        inclusive_min: bool,
        inclusive_max: bool,
        limit: Option<usize>,
        descending: bool,
    ) -> Result<Vec<(String, RowKey)>> {
        let bounds = PostingRange {
            model,
            index_name,
            min_key,
            max_key,
            inclusive_min,
            inclusive_max,
        };
        let mut out: BTreeSet<(String, RowKey)> = BTreeSet::new();
        for entry in &footer.posting_blocks {
            if !bounds.overlaps_block(&entry.min_key, &entry.max_key) {
                continue;
            }
            for (pk, keys) in Self::read_posting_block(store, segment_id, entry)? {
                if bounds.contains(&pk) {
                    for rk in keys {
                        out.insert((pk.key_value.clone(), rk));
                    }
                }
            }
        }
        let n = limit.unwrap_or(usize::MAX);
        Ok(if descending {
            out.into_iter().rev().take(n).collect()
        } else {
            out.into_iter().take(n).collect()
        })
    }

    /// Add the `RowKey` of every posting in `range` to `out`, reading the
    /// overlapping posting blocks one at a time in key order. Once `out.len()`
    /// reaches `stop_at` no further posting (and no further block) is read, so
    /// a bounded count over a huge range reads only the blocks needed to reach
    /// the bound. Returns the number of posting blocks read.
    pub fn collect_posting_range_keys<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        range: &PostingRange<'_>,
        out: &mut BTreeSet<RowKey>,
        stop_at: Option<usize>,
    ) -> Result<usize> {
        let reached = |out: &BTreeSet<RowKey>| stop_at.is_some_and(|s| out.len() >= s);
        let mut blocks_read = 0;
        for entry in &footer.posting_blocks {
            if reached(out) {
                break;
            }
            if !range.overlaps_block(&entry.min_key, &entry.max_key) {
                continue;
            }
            blocks_read += 1;
            'block: for (pk, keys) in Self::read_posting_block(store, segment_id, entry)? {
                if !range.contains(&pk) {
                    continue;
                }
                for rk in keys {
                    out.insert(rk);
                    if reached(out) {
                        break 'block;
                    }
                }
            }
        }
        Ok(blocks_read)
    }

    /// AND full-text search over `field_name`'s `__ft:` token posting lists:
    /// rows containing every token of `query`, sorted by `RowKey`, truncated to
    /// `limit`. An empty (token-less) query matches nothing.
    pub fn search_full_text<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        model: &str,
        field_name: &str,
        query: &str,
        limit: Option<usize>,
    ) -> Result<Vec<RowKey>> {
        let tokens = tokenize_full_text(query);
        if tokens.is_empty() {
            return Ok(Vec::new());
        }
        let index_name = full_text_index_name(field_name);
        let mut acc: Option<BTreeSet<RowKey>> = None;
        for token in tokens {
            let pk = PostingKey::index(model, index_name.as_str(), token);
            let keys: BTreeSet<RowKey> =
                Self::scan_posting(store, segment_id, footer, &pk)?.into_iter().collect();
            let next = match acc {
                None => keys,
                Some(prev) => prev.intersection(&keys).cloned().collect(),
            };
            if next.is_empty() {
                return Ok(Vec::new());
            }
            acc = Some(next);
        }
        let n = limit.unwrap_or(usize::MAX);
        Ok(acc.unwrap_or_default().into_iter().take(n).collect())
    }

    /// Range-read and decode one posting block.
    pub fn read_posting_block<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        entry: &PostingBlockEntry,
    ) -> Result<Vec<(PostingKey, Vec<RowKey>)>> {
        let bytes = store.get_range(segment_id, entry.offset, entry.len as usize)?;
        Self::decode_posting_block_checked(&bytes, entry.crc32, entry.compressed)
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
                out.push((k.clone(), v.clone()));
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
    pub fn iter_rows<'a, O: ObjectStore + ?Sized>(
        store: &'a O,
        segment_id: String,
        footer: SegmentFooter,
    ) -> SegmentRowIter<'a, O> {
        SegmentRowIter {
            inner: Self::iter_rows_with_doc_ids(store, segment_id, footer),
        }
    }

    /// [`Self::iter_rows`] with each row's document id.
    pub fn iter_rows_with_doc_ids<'a, O: ObjectStore + ?Sized>(
        store: &'a O,
        segment_id: String,
        footer: SegmentFooter,
    ) -> SegmentDocRowIter<'a, O> {
        SegmentDocRowIter {
            store,
            segment_id,
            footer,
            next_block_idx: 0,
            current_rows: Vec::new().into_iter(),
        }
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
            match SegmentReader::read_data_block_with_doc_ids(
                self.store,
                &self.segment_id,
                entry,
                self.footer.version,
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

    /// Rewrite a current segment as a legacy v1 segment (raw blocks, no flags).
    fn to_v1(bytes: &[u8]) -> Vec<u8> {
        let store = MemoryObjectStore::new();
        store.put("s", bytes.to_vec()).unwrap();
        let mut footer = SegmentReader::read_footer(&store, "s").unwrap();
        let mut out = BinWriter::new();
        out.write_raw(SEGMENT_MAGIC);
        let mut relocate =
            |offset: &mut u64, len: &mut u32, crc: &mut u32, compressed: &mut bool, data: bool| {
                let stored = &bytes[*offset as usize..*offset as usize + *len as usize];
                let mut raw = unpack_block(stored, *crc, *compressed)
                    .unwrap()
                    .into_owned();
                if data {
                    // Re-encode rows in the pre-v4 layout.
                    let rows = SegmentReader::decode_data_block_checked(
                        &raw,
                        crc32fast::hash(&raw),
                        false,
                    )
                    .unwrap();
                    let mut w = BinWriter::new();
                    w.write_u32(rows.len() as u32);
                    for (k, v) in &rows {
                        k.encode(&mut w);
                        v.encode_legacy_v3(&mut w);
                    }
                    raw = w.into_bytes();
                }
                *offset = out.len() as u64;
                *len = raw.len() as u32;
                *crc = crc32fast::hash(&raw);
                *compressed = false;
                out.write_raw(&raw);
            };
        for b in &mut footer.data_blocks {
            relocate(&mut b.offset, &mut b.len, &mut b.crc32, &mut b.compressed, true);
        }
        for p in &mut footer.posting_blocks {
            relocate(&mut p.offset, &mut p.len, &mut p.crc32, &mut p.compressed, false);
        }
        footer.version = 1;
        let fb = footer.encode();
        let off = out.len() as u64;
        out.write_raw(&fb);
        out.write_u64(off);
        out.write_u32(fb.len() as u32);
        out.write_u32(crc32fast::hash(&fb));
        out.write_u32(1);
        out.write_u32(0);
        out.write_raw(SEGMENT_MAGIC);
        out.into_bytes()
    }

    fn read_everything(bytes: &[u8]) -> (SegmentFooter, Vec<(RowKey, RowState)>, Vec<RowKey>) {
        let store = MemoryObjectStore::new();
        store.put("s", bytes.to_vec()).unwrap();
        let footer = SegmentReader::read_footer(&store, "s").unwrap();
        let all: Vec<_> = SegmentReader::iter_rows(&store, "s".into(), footer.clone())
            .collect::<Result<_>>()
            .unwrap();
        let team1 = SegmentReader::scan_posting(
            &store,
            "s",
            &footer,
            &PostingKey::index("Issue", "teamId", "team-1"),
        )
        .unwrap();
        (footer, all, team1)
    }

    #[test]
    fn compresses_blocks_and_reads_legacy_v1_segments() {
        let rows = rows(400);
        let (bytes, _) = SegmentBuilder::new(4096).build("seg", 0, &rows, &schema());
        let (footer, all, team1) = read_everything(&bytes);
        assert_eq!(footer.version, SEGMENT_VERSION);
        assert!(footer.data_blocks.len() > 1);
        assert!(footer.data_blocks.iter().all(|b| b.compressed));
        assert!(footer.posting_blocks.iter().any(|b| b.compressed));
        assert_eq!(all.len(), 400);
        assert_eq!(all, rows.clone().into_iter().collect::<Vec<_>>());
        assert_eq!(team1.len(), 133);

        let legacy = to_v1(&bytes);
        assert!(
            legacy.len() > bytes.len(),
            "compressed segment should be smaller"
        );
        let (v1_footer, v1_all, v1_team1) = read_everything(&legacy);
        assert_eq!(v1_footer.version, 1);
        assert!(v1_footer.data_blocks.iter().all(|b| !b.compressed));
        assert_eq!(v1_all, all);
        assert_eq!(v1_team1, team1);

        // Stateless range-read helpers honour the per-block flag.
        let b = &footer.data_blocks[0];
        let block = &bytes[b.offset as usize..(b.offset + b.len as u64) as usize];
        let decoded = SegmentReader::decode_data_block_checked(block, b.crc32, true).unwrap();
        assert_eq!(decoded.len(), b.row_count as usize);
        assert!(SegmentReader::decode_data_block_checked(block, b.crc32 ^ 1, true).is_err());
    }

    #[test]
    fn footer_json_without_compressed_flag_defaults_to_uncompressed() {
        let json = r#"{"min_key":{"model":"A","id":"1"},"max_key":{"model":"A","id":"2"},"offset":8,"len":10,"crc32":1,"row_count":2}"#;
        let entry: DataBlockEntry = serde_json::from_str(json).unwrap();
        assert!(!entry.compressed);
    }

    #[test]
    fn v4_fields_round_trip_and_versioned_block_decoding() {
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
        let (footer, all, _) = read_everything(&bytes);
        assert_eq!(footer.version, SEGMENT_VERSION);
        assert_eq!(all, rows.clone().into_iter().collect::<Vec<_>>());

        let b = &footer.data_blocks[0];
        let block = &bytes[b.offset as usize..(b.offset + b.len as u64) as usize];
        let with_ids =
            SegmentReader::decode_data_block_with_doc_ids(block, b.crc32, b.compressed, 6).unwrap();
        let got_ids: Vec<Option<u64>> = with_ids.iter().map(|(_, _, id)| *id).collect();
        assert_eq!(got_ids, vec![Some(7), Some(u64::MAX), None]);
        assert!(SegmentReader::decode_data_block_checked_versioned(block, b.crc32, b.compressed, 9).is_err());

        // The same rows in the v4/v5 layout (no document id) decode as v4 and v5.
        let mut w = BinWriter::new();
        w.write_u32(rows.len() as u32);
        for (k, v) in &rows {
            k.encode(&mut w);
            v.encode(&mut w);
        }
        let legacy = w.into_bytes();
        let crc = crc32fast::hash(&legacy);
        for v in [4, 5] {
            let got = SegmentReader::decode_data_block_with_doc_ids(&legacy, crc, false, v).unwrap();
            assert_eq!(
                got,
                rows.clone().into_iter().map(|(k, r)| (k, r, None)).collect::<Vec<_>>()
            );
        }
        // Read as v6, the old layout is rejected or misparsed, never silently equal.
        assert_ne!(
            SegmentReader::decode_data_block_checked_versioned(&legacy, crc, false, 6).ok(),
            Some(rows.clone().into_iter().collect::<Vec<_>>())
        );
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
