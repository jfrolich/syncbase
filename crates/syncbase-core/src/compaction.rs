use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};

use crate::block_transform::BlockTransformerRef;
use crate::error::Result;
use crate::manifest::SegmentMeta;
use crate::mutation::CrdtMerger;
use crate::schema::SchemaDescriptor;
use crate::schema_ir::{migrate_row, MigrationIR};
use crate::segment::{SegmentBuilder, SegmentDocRowIter, SegmentReader, DEFAULT_BLOCK_SIZE};
use crate::storage::ObjectStore;
use crate::value::{FieldValue, RowKey, RowState};

struct HeapItem {
    key: RowKey,
    row: RowState,
    doc_id: Option<u64>,
    iter_idx: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.iter_idx == other.iter_idx
    }
}

impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse ordering for min-heap by key.
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.iter_idx.cmp(&self.iter_idx))
    }
}

/// Run `crdt_merger` over every CRDT field of `row`. When the merger folds
/// updates into the checkpoint, `checkpoint_covered_seq` advances to the highest
/// folded seq so replicas holding those updates never re-apply them on merge.
pub(crate) fn compact_crdt_fields<M: CrdtMerger + ?Sized>(
    key: &RowKey,
    row: &mut RowState,
    crdt_merger: &M,
) -> Result<()> {
    for (field_name, entry) in row.fields.iter_mut() {
        if let FieldValue::Crdt(state) = &mut entry.value {
            let before: Vec<u64> = state.updates.iter().map(|(s, _)| *s).collect();
            crdt_merger.compact(&key.model, field_name, state)?;
            if !state.checkpoint.is_empty() {
                let folded = before
                    .into_iter()
                    .filter(|s| !state.updates.iter().any(|(u, _)| u == s))
                    .max();
                if let Some(max_folded) = folded {
                    state.checkpoint_covered_seq = state.checkpoint_covered_seq.max(max_folded);
                    let covered = state.checkpoint_covered_seq;
                    state.updates.retain(|(s, _)| *s > covered);
                }
            }
        }
    }
    Ok(())
}

/// Streaming k-way merge compaction across multiple immutable segments.
///
/// Reads only one data block per input segment at a time, resolves per-field LWW
/// conflicts, merges/compacts CRDT fields via `crdt_merger`, drops tombstones at
/// or below `tombstone_watermark`, and writes a single newly indexed segment.
pub fn compact_segments<O: ObjectStore + ?Sized, M: CrdtMerger + ?Sized>(
    store: &O,
    segment_ids: &[String],
    schema: &SchemaDescriptor,
    tombstone_watermark: u64,
    crdt_merger: &M,
    output_segment_id: impl Into<String>,
    target_level: u8,
) -> Result<(Vec<u8>, SegmentMeta)> {
    compact_segments_with_migrations(
        store,
        segment_ids,
        schema,
        tombstone_watermark,
        crdt_merger,
        output_segment_id,
        target_level,
        None,
        &[],
    )
}

/// Streaming compaction with optional forward schema migration & index backfill.
///
/// Each input segment's rows are upgraded from `footer.schema_version` to
/// `target_schema_version` (when specified) using `migrations` prior to merging,
/// so field renames, model renames, sync-group recomputations, and new posting
/// indexes are cleanly materialized into the output segment.
#[allow(clippy::too_many_arguments)]
pub fn compact_segments_with_migrations<O: ObjectStore + ?Sized, M: CrdtMerger + ?Sized>(
    store: &O,
    segment_ids: &[String],
    schema: &SchemaDescriptor,
    tombstone_watermark: u64,
    crdt_merger: &M,
    output_segment_id: impl Into<String>,
    target_level: u8,
    target_schema_version: Option<u32>,
    migrations: &[MigrationIR],
) -> Result<(Vec<u8>, SegmentMeta)> {
    let merged = compact_segment_rows(
        store,
        segment_ids,
        tombstone_watermark,
        crdt_merger,
        target_schema_version,
        migrations,
        &BlockTransformerRef::default(),
    )?;
    let builder = SegmentBuilder::new(DEFAULT_BLOCK_SIZE).with_schema_version(merged.schema_version);
    builder.try_build_with_doc_ids(
        output_segment_id,
        target_level,
        &merged.rows,
        &merged.doc_ids,
        schema,
    )
}

/// Rows of a compaction, before they are encoded into a segment.
pub struct CompactedRows {
    /// Schema version of the output (the target, else the newest input).
    pub schema_version: u32,
    pub rows: BTreeMap<RowKey, RowState>,
    /// For each row, the largest document id stored with any of its input
    /// versions (RFC 0003 section 5: compaction keeps the larger id). Rows
    /// whose versions carry no id are absent. A tombstone may keep an id;
    /// it names no live document.
    pub doc_ids: BTreeMap<RowKey, u64>,
}

/// The merge step of [`compact_segments_with_migrations`]: every input row
/// migrated, merged, CRDT-compacted and tombstone-pruned, with its document
/// id. The inputs are read through `transformer`.
///
/// The inputs are read outside any block cache: their footers come from
/// `store`, so they carry no [`crate::block_cache::BlockCacheRef`] link.
pub fn compact_segment_rows<O: ObjectStore + ?Sized, M: CrdtMerger + ?Sized>(
    store: &O,
    segment_ids: &[String],
    tombstone_watermark: u64,
    crdt_merger: &M,
    target_schema_version: Option<u32>,
    migrations: &[MigrationIR],
    transformer: &BlockTransformerRef,
) -> Result<CompactedRows> {
    let mut iters: Vec<(u32, SegmentDocRowIter<'_, O>)> = Vec::with_capacity(segment_ids.len());
    let mut max_input_schema_ver = 1u32;
    for seg_id in segment_ids {
        let footer = SegmentReader::read_footer_with(store, seg_id, transformer)?;
        let seg_ver = footer.schema_version.max(1);
        max_input_schema_ver = max_input_schema_ver.max(seg_ver);
        iters.push((seg_ver, SegmentReader::iter_rows_with_doc_ids(store, seg_id.clone(), footer)));
    }

    let out_schema_ver = target_schema_version.unwrap_or(max_input_schema_ver).max(1);
    let any_migration = iters.iter().any(|(v, _)| *v < out_schema_ver);

    let mut merged_rows: BTreeMap<RowKey, RowState> = BTreeMap::new();
    let mut doc_ids: BTreeMap<RowKey, u64> = BTreeMap::new();
    let mut keep_id = |key: &RowKey, id: Option<u64>| {
        if let Some(id) = id {
            let e = doc_ids.entry(key.clone()).or_insert(id);
            *e = (*e).max(id);
        }
    };

    if any_migration {
        // When migrating older segments, a `RenameModel` step can change `RowKey`
        // sort order across input segments, so migrate each row first and merge by
        // migrated `RowKey` cleanly.
        for (seg_ver, it) in &mut iters {
            for res in it {
                let (key, row, id) = res?;
                let Some((mkey, mrow)) =
                    migrate_row(key, row, *seg_ver, out_schema_ver, migrations)?
                else {
                    continue;
                };
                keep_id(&mkey, id);
                merged_rows
                    .entry(mkey)
                    .and_modify(|existing| existing.merge_from(&mrow))
                    .or_insert(mrow);
            }
        }
        // Run CRDT compaction and tombstone pruning on merged migrated rows.
        let mut final_rows: BTreeMap<RowKey, RowState> = BTreeMap::new();
        for (key, mut acc) in merged_rows {
            compact_crdt_fields(&key, &mut acc, crdt_merger)?;
            if acc.is_deleted() {
                if let Some(del_seq) = acc.deleted_at {
                    if del_seq <= tombstone_watermark {
                        doc_ids.remove(&key);
                        continue;
                    }
                }
            }
            final_rows.insert(key, acc);
        }
        return Ok(CompactedRows {
            schema_version: out_schema_ver,
            rows: final_rows,
            doc_ids,
        });
    }

    // Fast path: no schema version upgrade needed, use streaming k-way heap merge.
    let mut heap = BinaryHeap::new();
    for (idx, (_, it)) in iters.iter_mut().enumerate() {
        if let Some(res) = it.next() {
            let (key, row, doc_id) = res?;
            heap.push(HeapItem {
                key,
                row,
                doc_id,
                iter_idx: idx,
            });
        }
    }

    while let Some(first) = heap.pop() {
        let key = first.key;
        let mut acc = first.row;
        let mut acc_id = first.doc_id;

        if let Some(next_res) = iters[first.iter_idx].1.next() {
            let (nk, nr, nid) = next_res?;
            heap.push(HeapItem {
                key: nk,
                row: nr,
                doc_id: nid,
                iter_idx: first.iter_idx,
            });
        }

        // Merge any additional rows with the identical RowKey across other segments.
        while let Some(top) = heap.peek() {
            if top.key != key {
                break;
            }
            let item = heap.pop().unwrap();
            acc.merge_from(&item.row);
            acc_id = acc_id.max(item.doc_id);
            if let Some(next_res) = iters[item.iter_idx].1.next() {
                let (nk, nr, nid) = next_res?;
                heap.push(HeapItem {
                    key: nk,
                    row: nr,
                    doc_id: nid,
                    iter_idx: item.iter_idx,
                });
            }
        }

        // Compact CRDT fields using the registered CrdtMerger.
        compact_crdt_fields(&key, &mut acc, crdt_merger)?;

        // Prune tombstones safely below the compaction watermark.
        if acc.is_deleted() {
            if let Some(del_seq) = acc.deleted_at {
                if del_seq <= tombstone_watermark {
                    continue;
                }
            }
        }

        keep_id(&key, acc_id);
        merged_rows.insert(key, acc);
    }

    Ok(CompactedRows {
        schema_version: out_schema_ver,
        rows: merged_rows,
        doc_ids,
    })
}
