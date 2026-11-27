use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};

use crate::error::Result;
use crate::manifest::SegmentMeta;
use crate::mutation::CrdtMerger;
use crate::schema::SchemaDescriptor;
use crate::segment::{SegmentBuilder, SegmentReader, SegmentRowIter, DEFAULT_BLOCK_SIZE};
use crate::storage::ObjectStore;
use crate::value::{FieldValue, RowKey, RowState};

struct HeapItem {
    key: RowKey,
    row: RowState,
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
    let mut iters: Vec<SegmentRowIter<'_, O>> = Vec::with_capacity(segment_ids.len());
    for seg_id in segment_ids {
        let footer = SegmentReader::read_footer(store, seg_id)?;
        iters.push(SegmentReader::iter_rows(store, seg_id.clone(), footer));
    }

    let mut heap = BinaryHeap::new();
    for (idx, it) in iters.iter_mut().enumerate() {
        if let Some(res) = it.next() {
            let (key, row) = res?;
            heap.push(HeapItem {
                key,
                row,
                iter_idx: idx,
            });
        }
    }

    let mut merged_rows: BTreeMap<RowKey, RowState> = BTreeMap::new();

    while let Some(first) = heap.pop() {
        let key = first.key;
        let mut acc = first.row;

        if let Some(next_res) = iters[first.iter_idx].next() {
            let (nk, nr) = next_res?;
            heap.push(HeapItem {
                key: nk,
                row: nr,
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
            if let Some(next_res) = iters[item.iter_idx].next() {
                let (nk, nr) = next_res?;
                heap.push(HeapItem {
                    key: nk,
                    row: nr,
                    iter_idx: item.iter_idx,
                });
            }
        }

        // Compact CRDT fields using the registered CrdtMerger.
        for (field_name, entry) in acc.fields.iter_mut() {
            if let FieldValue::Crdt(crdt_state) = &mut entry.value {
                crdt_merger.compact(&key.model, field_name, crdt_state)?;
            }
        }

        // Prune tombstones safely below the compaction watermark.
        if acc.is_deleted() {
            if let Some(del_seq) = acc.deleted_at {
                if del_seq <= tombstone_watermark {
                    continue;
                }
            }
        }

        merged_rows.insert(key, acc);
    }

    let builder = SegmentBuilder::new(DEFAULT_BLOCK_SIZE);
    Ok(builder.build(output_segment_id, target_level, &merged_rows, schema))
}
