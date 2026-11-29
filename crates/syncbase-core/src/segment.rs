use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::codec::{BinReader, BinWriter};
use crate::error::{Error, Result};
use crate::manifest::SegmentMeta;
use crate::schema::SchemaDescriptor;
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState};

pub const SEGMENT_MAGIC: &[u8; 8] = b"SBSEG001";
pub const TRAILER_LEN: usize = 32;
pub const DEFAULT_BLOCK_SIZE: usize = 16 * 1024;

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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostingBlockEntry {
    pub min_key: PostingKey,
    pub max_key: PostingKey,
    pub offset: u64,
    pub len: u32,
    pub crc32: u32,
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
}

impl SegmentFooter {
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
        }
        w.write_u32(self.posting_blocks.len() as u32);
        for p in &self.posting_blocks {
            p.min_key.encode(&mut w);
            p.max_key.encode(&mut w);
            w.write_u64(p.offset);
            w.write_u32(p.len);
            w.write_u32(p.crc32);
        }
        w.write_u32(self.sync_groups.len() as u32);
        for sg in &self.sync_groups {
            w.write_str(sg);
        }
        w.into_bytes()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = BinReader::new(bytes);
        let version = r.read_u32()?;
        if version != 1 {
            return Err(Error::CorruptSegment(format!(
                "unsupported segment version {version}"
            )));
        }
        let min_seq = r.read_u64()?;
        let max_seq = r.read_u64()?;
        let row_count = r.read_u64()?;
        let db_len = r.read_u32()? as usize;
        let mut data_blocks = Vec::with_capacity(db_len);
        for _ in 0..db_len {
            let min_key = RowKey::decode(&mut r)?;
            let max_key = RowKey::decode(&mut r)?;
            let offset = r.read_u64()?;
            let len = r.read_u32()?;
            let crc32 = r.read_u32()?;
            let row_count = r.read_u32()?;
            data_blocks.push(DataBlockEntry {
                min_key,
                max_key,
                offset,
                len,
                crc32,
                row_count,
            });
        }
        let pb_len = r.read_u32()? as usize;
        let mut posting_blocks = Vec::with_capacity(pb_len);
        for _ in 0..pb_len {
            let min_key = PostingKey::decode(&mut r)?;
            let max_key = PostingKey::decode(&mut r)?;
            let offset = r.read_u64()?;
            let len = r.read_u32()?;
            let crc32 = r.read_u32()?;
            posting_blocks.push(PostingBlockEntry {
                min_key,
                max_key,
                offset,
                len,
                crc32,
            });
        }
        let sg_len = r.read_u32()? as usize;
        let mut sync_groups = Vec::with_capacity(sg_len);
        for _ in 0..sg_len {
            sync_groups.push(r.read_str()?);
        }
        Ok(Self {
            version,
            min_seq,
            max_seq,
            row_count,
            data_blocks,
            posting_blocks,
            sync_groups,
        })
    }
}

/// Builds an immutable, block-based, range-readable segment file (`SBSEG001`).
pub struct SegmentBuilder {
    block_size: usize,
}

impl SegmentBuilder {
    pub fn new(block_size: usize) -> Self {
        Self {
            block_size: block_size.max(512),
        }
    }

    /// Encode a sorted map of `(RowKey, RowState)` into immutable segment bytes
    /// and return `(bytes, SegmentMeta)`.
    pub fn build(
        &self,
        segment_id: impl Into<String>,
        level: u8,
        rows: &BTreeMap<RowKey, RowState>,
        schema: &SchemaDescriptor,
    ) -> (Vec<u8>, SegmentMeta) {
        let segment_id = segment_id.into();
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
        let mut cur_rows = Vec::<(&RowKey, &RowState)>::new();

        let flush_data_block = |out: &mut BinWriter,
                                blocks: &mut Vec<DataBlockEntry>,
                                cur_rows: &mut Vec<(&RowKey, &RowState)>| {
            if cur_rows.is_empty() {
                return;
            }
            let mut bw = BinWriter::new();
            bw.write_u32(cur_rows.len() as u32);
            for (k, v) in cur_rows.iter() {
                k.encode(&mut bw);
                v.encode(&mut bw);
            }
            let block_bytes = bw.into_bytes();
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
            let before = cur_block.len();
            key.encode(&mut cur_block);
            row.encode(&mut cur_block);
            let added = cur_block.len() - before;

            if !cur_rows.is_empty() && cur_block.len() > self.block_size && added > 0 {
                flush_data_block(&mut out, &mut data_blocks, &mut cur_rows);
                cur_block = BinWriter::with_capacity(self.block_size);
                key.encode(&mut cur_block);
                row.encode(&mut cur_block);
            }
            cur_rows.push((key, row));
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
                let block_bytes = bw.into_bytes();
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
            version: 1,
            min_seq,
            max_seq,
            row_count: rows.len() as u64,
            data_blocks,
            posting_blocks,
            sync_groups: sync_groups.clone(),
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
        // [20..24] reserved (u32)
        // [24..32] magic (8 bytes)
        out.write_u64(footer_offset);
        out.write_u32(footer_len);
        out.write_u32(footer_crc32);
        out.write_u32(1);
        out.write_u32(0);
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
        Ok(SegmentTrailer {
            footer_offset,
            footer_len,
            footer_crc32,
        })
    }

    /// Verify CRC32 and decode footer bytes returned by a single range read.
    pub fn decode_footer_checked(footer_bytes: &[u8], expected_crc32: u32) -> Result<SegmentFooter> {
        let actual_crc = crc32fast::hash(footer_bytes);
        if actual_crc != expected_crc32 {
            return Err(Error::ChecksumMismatch {
                expected: expected_crc32,
                actual: actual_crc,
            });
        }
        SegmentFooter::decode(footer_bytes)
    }

    /// Verify CRC32 and decode one data block returned by a range read.
    pub fn decode_data_block_checked(
        bytes: &[u8],
        expected_crc32: u32,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let actual = crc32fast::hash(bytes);
        if actual != expected_crc32 {
            return Err(Error::ChecksumMismatch {
                expected: expected_crc32,
                actual,
            });
        }
        let mut r = BinReader::new(bytes);
        let count = r.read_u32()? as usize;
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let k = RowKey::decode(&mut r)?;
            let v = RowState::decode(&mut r)?;
            out.push((k, v));
        }
        Ok(out)
    }

    /// Verify CRC32 and decode one posting-list block returned by a range read.
    pub fn decode_posting_block_checked(
        bytes: &[u8],
        expected_crc32: u32,
    ) -> Result<Vec<(PostingKey, Vec<RowKey>)>> {
        let actual = crc32fast::hash(bytes);
        if actual != expected_crc32 {
            return Err(Error::ChecksumMismatch {
                expected: expected_crc32,
                actual,
            });
        }
        let mut r = BinReader::new(bytes);
        let count = r.read_u32()? as usize;
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let pk = PostingKey::decode(&mut r)?;
            let n = r.read_u32()? as usize;
            let mut keys = Vec::with_capacity(n);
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
        let footer_bytes =
            store.get_range(segment_id, trailer.footer_offset, trailer.footer_len as usize)?;
        Self::decode_footer_checked(&footer_bytes, trailer.footer_crc32)
    }

    /// Decode a single data block via one range read and verify its CRC32.
    pub fn read_data_block<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        entry: &DataBlockEntry,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let bytes = store.get_range(segment_id, entry.offset, entry.len as usize)?;
        Self::decode_data_block_checked(&bytes, entry.crc32)
    }

    /// Point lookup for one `RowKey` using binary search over the footer directory
    /// and a single range read.
    pub fn get<O: ObjectStore + ?Sized>(
        store: &O,
        segment_id: &str,
        footer: &SegmentFooter,
        key: &RowKey,
    ) -> Result<Option<RowState>> {
        let idx = footer
            .data_blocks
            .partition_point(|b| &b.max_key < key);
        if idx >= footer.data_blocks.len() {
            return Ok(None);
        }
        let block = &footer.data_blocks[idx];
        if key < &block.min_key {
            return Ok(None);
        }
        let rows = Self::read_data_block(store, segment_id, block)?;
        match rows.binary_search_by(|(k, _)| k.cmp(key)) {
            Ok(pos) => Ok(Some(rows.into_iter().nth(pos).unwrap().1)),
            Err(_) => Ok(None),
        }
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
        let actual = crc32fast::hash(&bytes);
        if actual != entry.crc32 {
            return Err(Error::ChecksumMismatch {
                expected: entry.crc32,
                actual,
            });
        }
        let mut r = BinReader::new(&bytes);
        let count = r.read_u32()? as usize;
        for _ in 0..count {
            let pk = PostingKey::decode(&mut r)?;
            let n = r.read_u32()? as usize;
            let mut keys = Vec::with_capacity(n);
            for _ in 0..n {
                keys.push(RowKey::decode(&mut r)?);
            }
            if &pk == posting_key {
                return Ok(keys);
            }
        }
        Ok(Vec::new())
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
            let rows = Self::read_data_block(store, segment_id, block)?;
            for (k, v) in rows {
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
                out.push((k, v));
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
            store,
            segment_id,
            footer,
            next_block_idx: 0,
            current_rows: Vec::new(),
            current_pos: 0,
        }
    }
}

pub struct SegmentRowIter<'a, O: ObjectStore + ?Sized> {
    store: &'a O,
    segment_id: String,
    footer: SegmentFooter,
    next_block_idx: usize,
    current_rows: Vec<(RowKey, RowState)>,
    current_pos: usize,
}

impl<'a, O: ObjectStore + ?Sized> Iterator for SegmentRowIter<'a, O> {
    type Item = Result<(RowKey, RowState)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.current_pos < self.current_rows.len() {
                let item = self.current_rows[self.current_pos].clone();
                self.current_pos += 1;
                return Some(Ok(item));
            }
            if self.next_block_idx >= self.footer.data_blocks.len() {
                return None;
            }
            let entry = &self.footer.data_blocks[self.next_block_idx];
            self.next_block_idx += 1;
            match SegmentReader::read_data_block(self.store, &self.segment_id, entry) {
                Ok(rows) => {
                    self.current_rows = rows;
                    self.current_pos = 0;
                }
                Err(e) => return Some(Err(e)),
            }
        }
    }
}
