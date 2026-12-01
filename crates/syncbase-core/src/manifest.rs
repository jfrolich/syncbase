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

/// Pointer to the immutable `manifests/<id>.json` object(s) listing the
/// compacted L1+ segments (RFC 0002, section 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ManifestLevels {
    /// One object listing every L1+ segment.
    Single(String),
    /// One object per level (level number as a decimal string), so compaction
    /// rewrites only the touched level on very large workspaces.
    PerLevel(std::collections::BTreeMap<String, String>),
}

/// Live root `manifest.json`, format version 2 (RFC 0002, section 4). Swapped
/// with `If-Match` on consolidation, compaction and ownership takeover only.
///
/// Deserializing accepts a version 1 `Manifest` document too: its `segments`
/// become `l0`, `epoch` is 0 and `levels` is absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", from = "ManifestV2Wire")]
pub struct ManifestV2 {
    pub format_version: u32,
    /// Monotonic owner epoch (0 on Durable Objects unless migrating).
    pub epoch: u64,
    /// Segments and packs cover everything `<=` this.
    pub flushed_seq: u64,
    /// Newest segments since `levels` was written.
    pub l0: Vec<SegmentMeta>,
    pub levels: Option<ManifestLevels>,
    pub tombstone_watermark: u64,
    pub schema_version: u32,
}

impl Default for ManifestV2 {
    fn default() -> Self {
        Self {
            format_version: 2,
            epoch: 0,
            flushed_seq: 0,
            l0: Vec::new(),
            levels: None,
            tombstone_watermark: 0,
            schema_version: 1,
        }
    }
}

impl ManifestV2 {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_json(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes).map_err(|e| Error::Serialization(e.to_string()))
    }

    pub fn to_json(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(|e| Error::Serialization(e.to_string()))
    }
}

impl From<Manifest> for ManifestV2 {
    fn from(v1: Manifest) -> Self {
        Self {
            format_version: 2,
            epoch: 0,
            flushed_seq: v1.flushed_seq,
            l0: v1.segments,
            levels: None,
            tombstone_watermark: v1.tombstone_watermark,
            schema_version: v1.schema_version,
        }
    }
}

/// Union of the version 1 and version 2 documents.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ManifestV2Wire {
    #[serde(default)]
    epoch: u64,
    #[serde(default)]
    flushed_seq: u64,
    #[serde(default)]
    l0: Vec<SegmentMeta>,
    /// Version 1 only.
    #[serde(default)]
    segments: Vec<SegmentMeta>,
    #[serde(default)]
    levels: Option<ManifestLevels>,
    #[serde(default)]
    tombstone_watermark: u64,
    #[serde(default = "default_schema_version")]
    schema_version: u32,
}

impl From<ManifestV2Wire> for ManifestV2 {
    fn from(wire: ManifestV2Wire) -> Self {
        let mut l0 = wire.l0;
        l0.extend(wire.segments);
        Self {
            format_version: 2,
            epoch: wire.epoch,
            flushed_seq: wire.flushed_seq,
            l0,
            levels: wire.levels,
            tombstone_watermark: wire.tombstone_watermark,
            schema_version: wire.schema_version,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seg(id: &str) -> SegmentMeta {
        SegmentMeta {
            id: id.to_string(),
            level: 0,
            min_seq: 1,
            max_seq: 4,
            min_key: None,
            max_key: None,
            byte_size: 10,
            row_count: 2,
            sync_groups: vec![],
            schema_version: 3,
        }
    }

    #[test]
    fn v2_reads_a_v1_document() {
        let mut v1 = Manifest::new();
        v1.add_flushed_segment(seg("a"), 4);
        v1.tombstone_watermark = 2;
        v1.schema_version = 3;
        let json = serde_json::to_vec(&v1).unwrap();
        let v2 = ManifestV2::from_json(&json).unwrap();
        assert_eq!(v2, ManifestV2::from(v1.clone()));
        assert_eq!((v2.epoch, v2.flushed_seq, v2.l0.len()), (0, 4, 1));
        // The v1 struct still reads its own document.
        assert_eq!(serde_json::from_slice::<Manifest>(&json).unwrap(), v1);
    }

    #[test]
    fn v2_round_trips_with_both_level_shapes() {
        let mut m = ManifestV2::new();
        m.epoch = 7;
        m.flushed_seq = 40;
        m.l0.push(seg("b"));
        for levels in [
            None,
            Some(ManifestLevels::Single("manifests/x.json".into())),
            Some(ManifestLevels::PerLevel(
                [("1".to_string(), "manifests/l1.json".to_string())].into(),
            )),
        ] {
            m.levels = levels;
            let json = m.to_json().unwrap();
            assert_eq!(ManifestV2::from_json(&json).unwrap(), m);
        }
        let text = String::from_utf8(m.to_json().unwrap()).unwrap();
        assert!(text.contains("\"formatVersion\":2") && text.contains("\"flushedSeq\":40"));
    }
}
