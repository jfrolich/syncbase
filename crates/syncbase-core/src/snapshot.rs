//! Owned, read-only LSM snapshot assembled from raw segment blobs plus hot
//! rows, for stateless query pushdown (Cloudflare Workers / edge readers) and
//! tests.

use std::collections::BTreeMap;

use crate::error::Result;
use crate::layer::{get_confirmed_row, MemLayer, ReadView};
use crate::manifest::{Manifest, SegmentMeta};
use crate::schema::SchemaDescriptor;
use crate::segment::{SegmentFooter, SegmentReader};
use crate::storage::{MemoryObjectStore, ObjectStore};
use crate::value::{RowKey, RowState};

/// Immutable segments (any supported version, v1..v5) plus a confirmed hot
/// memtable, queryable through [`SegmentSnapshot::view`].
pub struct SegmentSnapshot {
    schema: SchemaDescriptor,
    objects: MemoryObjectStore,
    manifest: Manifest,
    footers: BTreeMap<String, SegmentFooter>,
    memtable: MemLayer,
}

impl SegmentSnapshot {
    /// Load `segments` (in any order) and layer `hot_rows` on top.
    ///
    /// Segments merge oldest-to-newest by `(footer.min_seq, footer.max_seq)`
    /// (the `ReadView` merge order for same-level segments). Each hot row is
    /// merged over its segment state before indexing, exactly like the
    /// engine's memtable, so partial hot rows still index every field.
    pub fn new(
        schema: SchemaDescriptor,
        segments: Vec<Vec<u8>>,
        hot_rows: Vec<(RowKey, RowState)>,
    ) -> Result<Self> {
        let objects = MemoryObjectStore::new();
        let mut loaded = Vec::with_capacity(segments.len());
        for (idx, bytes) in segments.into_iter().enumerate() {
            let id = format!("seg-{idx:06}");
            let byte_size = bytes.len() as u64;
            objects.put(&id, bytes)?;
            let footer = SegmentReader::read_footer(&objects, &id)?;
            loaded.push((id, byte_size, footer));
        }
        loaded.sort_by_key(|(id, _, f)| (f.min_seq, f.max_seq, id.clone()));

        let mut manifest = Manifest::new();
        let mut footers = BTreeMap::new();
        for (id, byte_size, footer) in loaded {
            manifest.segments.push(SegmentMeta {
                id: id.clone(),
                level: 0,
                min_seq: footer.min_seq,
                max_seq: footer.max_seq,
                min_key: footer.data_blocks.first().map(|b| b.min_key.clone()),
                max_key: footer.data_blocks.last().map(|b| b.max_key.clone()),
                byte_size,
                row_count: footer.row_count,
                sync_groups: footer.sync_groups.clone(),
                schema_version: footer.schema_version,
            });
            manifest.head_seq = manifest.head_seq.max(footer.max_seq);
            manifest.flushed_seq = manifest.head_seq;
            footers.insert(id, footer);
        }

        let mut memtable = MemLayer::new();
        let empty = MemLayer::new();
        for (key, hot) in hot_rows {
            let row = match get_confirmed_row(&empty, &objects, &manifest, &footers, &key)? {
                Some(mut base) => {
                    base.merge_from(&hot);
                    base
                }
                None => hot,
            };
            manifest.head_seq = manifest.head_seq.max(row.updated_seq);
            memtable.upsert(key, row, &schema);
        }
        Ok(Self {
            schema,
            objects,
            manifest,
            footers,
            memtable,
        })
    }

    pub fn view(&self) -> ReadView<'_, MemoryObjectStore> {
        ReadView::new(
            &self.schema,
            &self.objects,
            &self.manifest,
            &self.footers,
            &self.memtable,
            Vec::new(),
        )
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Object store holding the segments under their manifest ids.
    pub fn objects(&self) -> &MemoryObjectStore {
        &self.objects
    }
}
