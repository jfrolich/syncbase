use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::value::RowKey;

fn default_schema_version() -> u32 {
    1
}

/// Metadata for one immutable segment file in object storage (R2 / S3 / OPFS).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentMeta {
    pub id: String,
    pub level: u8,
    pub min_seq: u64,
    pub max_seq: u64,
    pub min_key: Option<RowKey>,
    pub max_key: Option<RowKey>,
    pub byte_size: u64,
    pub row_count: u64,
    #[serde(default)]
    pub sync_groups: Vec<String>,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
}

/// Authoritative manifest owned by the Sequencer (and cached on clients).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub generation: u64,
    pub head_seq: u64,
    pub flushed_seq: u64,
    pub tombstone_watermark: u64,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub segments: Vec<SegmentMeta>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            generation: 0,
            head_seq: 0,
            flushed_seq: 0,
            tombstone_watermark: 0,
            schema_version: 1,
            segments: Vec::new(),
        }
    }
}

impl Manifest {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a newly flushed L0 segment covering WAL events up to `flushed_seq`.
    pub fn add_flushed_segment(&mut self, meta: SegmentMeta, flushed_seq: u64) {
        self.generation += 1;
        self.flushed_seq = self.flushed_seq.max(flushed_seq);
        self.head_seq = self.head_seq.max(flushed_seq);
        self.segments.push(meta);
    }

    /// Atomically replace compacted input segments with one or more output segments.
    pub fn apply_compaction(
        &mut self,
        expected_generation: u64,
        remove_ids: &[String],
        add_segments: Vec<SegmentMeta>,
        new_tombstone_watermark: Option<u64>,
    ) -> Result<()> {
        if self.generation != expected_generation {
            return Err(Error::ManifestConflict {
                expected: expected_generation,
                actual: self.generation,
            });
        }
        self.segments.retain(|s| !remove_ids.iter().any(|r| r == &s.id));
        self.segments.extend(add_segments);
        if let Some(wm) = new_tombstone_watermark {
            self.tombstone_watermark = self.tombstone_watermark.max(wm);
        }
        self.generation += 1;
        Ok(())
    }

    /// Return segments ordered newest-first (L0 newest first, then higher levels)
    /// so point lookups can resolve newer data cleanly.
    pub fn segments_newest_first(&self) -> Vec<&SegmentMeta> {
        let mut refs: Vec<&SegmentMeta> = self.segments.iter().collect();
        refs.sort_by(|a, b| a.level.cmp(&b.level).then_with(|| b.max_seq.cmp(&a.max_seq)));
        refs
    }
}
