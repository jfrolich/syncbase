//! `SBIDX001` index files (RFC 0003 sections 5 and 6): posting lists keyed by
//! `(model, index, key)` over dense `u64` document ids, read block by block.
//!
//! The engine maintains these files on its write path ([`maintain`], used by
//! [`crate::SyncbaseEngine`]: flush, hydration, import, eviction, compaction
//! and migration); the server maintains them in object storage through
//! [`server`] and the resumable [`IndexMergeJob`] (RFC 0003 Phase 4a). Both
//! compact them with one policy, tiered sorted runs ([`runs`]), and
//! [`check`] verifies a store. [`crate::query::index_exec`] reads them (RFC
//! 0003 Phase 3), but no query path uses it yet: every query still uses the
//! posting blocks inside row segments.
//!
//! # Index kinds
//!
//! The list kind follows from the index name ([`ListKind::of`]):
//!
//! | index name | kind | payload per posting |
//! | --- | --- | --- |
//! | `__ft:<field>` | [`ListKind::FullText`] | term frequency (>= 1), field-length code |
//! | `__doc` (key `""`) | [`ListKind::DocTable`] | row id |
//! | anything else: equality, compound, `__ord:<field>`, `__sg`, `__del` (key `""`) | [`ListKind::Plain`] | none |
//!
//! Within a list docIds are strictly ascending. Field lengths are quantized to
//! one byte by [`encode_field_len`] (Lucene's `SmallFloat.intToByte4`: exact
//! below 24, then 4 significant bits; monotone, and
//! `decode_field_len(encode_field_len(n)) <= n`).
//!
//! # Byte layout
//!
//! Integers in the footer and trailer are fixed-width little endian.
//! `varint` is unsigned LEB128 (at most 10 bytes). `str` in blocks is
//! `varint len, bytes`; `str` in the footer is `u32 len, bytes` (UTF-8).
//!
//! ```text
//! file    := "SBIDX001" block* footer trailer
//! trailer := u64 footer_offset, u32 footer_len, u32 footer_crc32,
//!            u32 version (= 1), u32 reserved (= 0), "SBIDX001"        (32 bytes)
//! ```
//!
//! Every block and the footer are stored through the store's
//! [`crate::BlockTransformer`] (encryption at rest; by default they are
//! stored as they are), after LZ4 for a block. Offsets, lengths and CRC32s
//! in the footer and the trailer are those of the stored bytes, so a
//! transformer may lengthen a block; the layouts below are what
//! [`crate::BlockTransformer::transform_read`] returns. The magic and the
//! trailer are never transformed. A block's [`crate::BlockContext`] names
//! the file's object key ([`index_object_key`]) and the block's offset, so
//! a writer knows the file's id before its first block
//! ([`IndexFileBuilder::new`]) and a reader is told the key it read the bytes by
//! ([`IndexSource::stored_as`]).
//!
//! **Footer** (`footer_crc32` is CRC32 of these bytes). Blocks tile
//! `[8, footer_offset)` without gaps, in strictly ascending `(key, docId)`
//! order:
//!
//! ```text
//! footer := u32 block_count, entry*
//! entry  := key first_key, u64 first_doc, key last_key, u64 last_doc,
//!           u64 offset, u32 len, u32 crc32,
//!           u8 flags (1 = LZ4, 2 = has bound), u32 posting_count,
//!           [u32 max_tf, u8 min_len_code]          if flags & 2
//! key    := str model, str index, str key
//! ```
//!
//! The bound is present exactly when the block holds one key and that key is
//! a full-text list. `crc32` covers the stored bytes; with flag 1 they are an
//! LZ4 block with a `u32` size prefix (`lz4_flex::compress_prepend_size`, as in
//! `SBSEG001`), used only when it saves at least an eighth of the block.
//!
//! **Block** (after decompression), about [`DEFAULT_INDEX_BLOCK_SIZE`]
//! (32 KB): a key table, then the frame table with every frame header of the
//! block, then the frame bodies in the same order. A reader skips frames from
//! the table alone, and a body's offset is the sum of the preceding
//! `body_len`s. Many short lists share a block; a long list continues in the
//! next block under the same key.
//!
//! ```text
//! block      := varint list_count, list_entry*, frame_header*, frame_body*
//! list_entry := u8 flags (1 = same model as previous entry,
//!                         2 = same index as previous entry (requires 1),
//!                         4 = the list starts in this block),
//!               [str model]                        unless flags & 1
//!               [str index]                        unless flags & 2
//!               varint shared, str suffix          key = previous key[..shared] + suffix
//!               [varint list_count_in_file]        if flags & 4
//!               varint frame_count (>= 1)
//! ```
//!
//! Keys are strictly ascending within a block. The frame headers follow in
//! list-entry order:
//!
//! ```text
//! frame_header := u8 count (1..=128),
//!                 varint first_delta,      first_doc - prev_last - 1, where prev_last is
//!                                          the previous frame of the same list in this
//!                                          block; first_doc itself for a list's first
//!                                          frame in the block
//!                 varint last_doc - first_doc,
//!                 [varint max_tf - 1, u8 min_len_code]   full-text lists only
//!                 varint body_len
//! ```
//!
//! **Frame body**, self-contained given its header so that merges can copy it
//! unchanged. With `n = count`:
//!
//! ```text
//! n == 1: plain and full-text: empty (the header holds docId, tf and length)
//!         __doc: str row_id
//! n  > 1: u8 w, pack(n - 1 gaps, w)        gap_i = doc_i - doc_{i-1} - 1
//!         full-text: u8 w', pack(n tf - 1 values, w'), n bytes len_code
//!         __doc:     n x str row_id
//! ```
//!
//! `pack(values, w)` is LSB-first bitpacking of each value in `w` bits
//! (0..=64), `ceil(n * w / 8)` bytes, padding bits zero. The decoder checks
//! that the gaps lead from `first_doc` to `last_doc` and that `max_tf` and
//! `min_len_code` equal the maximum and minimum over the frame, so header
//! bounds are exact.
//!
//! # Reading
//!
//! I/O stays outside: [`IndexReader::decode_trailer`] on the last 32 bytes,
//! [`IndexReader::footer_range`] and [`IndexReader::decode_footer_checked`],
//! then [`IndexFooter::blocks_for_key`], [`IndexFooter::blocks_for_doc_range`]
//! or [`IndexFooter::blocks_for_range`] name the [`BlockRef`]s to fetch, and
//! [`IndexReader::decode_block`] checks and parses each. A [`ListCursor`]
//! walks one list across blocks, skipping frames by docId or by
//! [`ScoreBound`]. [`IndexBytes`] and [`StoreIndex`] (over
//! [`crate::storage::ObjectStore::get_range`]) are thin conveniences.
//!
//! A list's posting count in the file ([`BlockList::list_count`]) is stored in
//! the block where the list starts. Writers therefore buffer the encoded
//! frames of one list before laying it out.

mod block;
pub mod check;
mod codec;
mod docset64;
mod file;
mod frame;
pub mod maintain;
mod merge;
mod merge_job;
pub mod runs;
pub mod server;

pub use block::{BlockList, FrameEntry, FrameRef, IndexBlock, ListCursor};
pub use codec::{decode_field_len, encode_field_len};
pub use docset64::DocSet64;
pub use file::{
    index_object_key, BlockEntry, BlockRef, IndexBytes, IndexFileBuilder, IndexFileMeta,
    IndexFooter, IndexReader, IndexSource, IndexTrailer, StoreIndex, DEFAULT_INDEX_BLOCK_SIZE,
    DEFAULT_INDEX_FILE_BYTES, INDEX_MAGIC, INDEX_TRAILER_LEN, INDEX_VERSION,
};
pub use frame::{
    decode_frame, doc_table_rows, FrameHeader, ListKind, Payload, Posting, ScoreBound,
    DELETE_INDEX, DOC_INDEX, FRAME_CAPACITY, SYNC_GROUP_INDEX,
};
pub use merge::{
    merge_index_files, merge_index_files_to_vec, DeleteSets, MergeOptions, MergeStats, MergedFiles,
};
pub use runs::{
    add_dead, pick_run_job, run_files, runs_after_job, DeleteKeep, IndexRun, RunJob, RunJobKind,
    INDEX_FAN_IN, RECLAIM_DEAD_PERCENT,
};
pub use merge_job::{
    run_merge_job, IndexMergeJob, IndexMergeSpec, MergeFile, MergeIo, MergeStep,
    DEFAULT_MERGE_READ_AHEAD_BYTES,
};

#[cfg(test)]
mod tests;
