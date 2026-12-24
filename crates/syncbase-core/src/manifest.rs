use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::index::{IndexFileMeta, IndexRun};
use crate::value::RowKey;

fn default_schema_version() -> u32 {
    1
}

/// Where an immutable object's footer lies (what its trailer says), so a
/// reader fetches the footer without a trailer round (RFC 0003 section 9.2).
/// Checked like the trailer: the footer ends where the trailer starts, and
/// its bytes have this CRC32.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FooterLoc {
    pub offset: u64,
    pub len: u32,
    pub crc32: u32,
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
    /// The footer's location, so a reader fetches the footer without
    /// reading the trailer first. Required: stores written before it was
    /// recorded are rebuilt.
    pub footer: FooterLoc,
}

/// Exact statistics of one full-text field over the live documents of a
/// model (RFC 0003 section 7): documents with at least one token in the
/// field, and the sum of their field lengths in tokens.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldStats {
    pub docs: u64,
    pub tokens: u64,
}

/// Search index part of the engine manifest (RFC 0003 sections 5 and 7).
///
/// `runs` lists every sorted run of `SBIDX001` files (object key
/// [`crate::index::index_object_key`]) oldest first, each with its files in
/// key order (RFC 0003 section 6.3, [`crate::index::runs`]). That is the
/// input order [`crate::index::merge_index_files`] requires. The delete set
/// is not stored here: it is the union of the files' `__del` lists.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexManifest {
    #[serde(default)]
    pub runs: Vec<IndexRun>,
    /// Next unallocated document id per model. Ids are never reused within
    /// one storage root, except that a reindex renumbers every document.
    #[serde(default)]
    pub next_doc_id: BTreeMap<String, u64>,
    /// Per model, per full-text field name. Entries are omitted when zero.
    #[serde(default)]
    pub stats: BTreeMap<String, BTreeMap<String, FieldStats>>,
}

impl IndexManifest {
    /// Every index file, oldest run first, in key order within a run.
    pub fn files(&self) -> impl Iterator<Item = &IndexFileMeta> {
        self.runs.iter().flat_map(|r| r.files.iter())
    }
}

/// Authoritative manifest owned by the Sequencer (and cached on clients).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub generation: u64,
    pub head_seq: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub partition_seqs: BTreeMap<String, u64>,
    pub flushed_seq: u64,
    pub tombstone_watermark: u64,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub segments: Vec<SegmentMeta>,
    /// Search index over the flushed rows (segments), never the memtable.
    #[serde(default)]
    pub index: IndexManifest,
    /// Memtable changes that are not WAL events (RFC 0003 section 8.4):
    /// hydrated rows, evictions and memtable checkpoints, oldest first.
    /// Reopen applies a record after every WAL event with `seq <= record.seq`
    /// and before the next one. Emptied by every flush.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replay: Vec<ReplayRecord>,
    /// A client host's partial copy of the server's rows
    /// (`SyncbaseEngine::set_replica`, RFC 0004 section 10.9); saved so a
    /// reopen replays the WAL by the same rule.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replica: bool,
    /// What a client's replica is complete for (`SyncbaseEngine::cover`).
    #[serde(default, skip_serializing_if = "Coverage::is_none")]
    pub coverage: Coverage,
}

/// One list of a partial model: `(model, index, key)`. Index `id` names one row.
pub type SliceKey = (String, String, String);

/// The server's rows a replica holds, saved in the manifest that holds them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Coverage {
    /// The sync groups whose rows it holds, as the server confirmed them. `None`: no bootstrap was
    /// saved whole, so the client must fetch one, whatever `head_seq` says.
    pub groups: Option<BTreeSet<String>>,
    /// The instant models it holds whole. One that the app's schema adds is not among them, so the
    /// client fetches a bootstrap (`SyncbaseEngine::is_complete`).
    #[serde(default)]
    pub instant: BTreeSet<String>,
    /// The lists of partial models it holds whole, the one used longest ago first. Rows held by
    /// their id are not named: `SyncbaseEngine::held_slices` finds them.
    #[serde(default)]
    pub slices: Vec<SliceKey>,
    /// How far the rows follow the server, for a client that filters events by their source itself
    /// (`ServerBatch::source_filtered`); others use `Manifest::head_seq` and `partition_seqs`.
    #[serde(default, skip_serializing_if = "Cursors::is_none")]
    pub cursors: Cursors,
    /// What the client keeps beside its rows, in its own format.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
}

/// The last event of each source that a replica contains.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Cursors {
    pub workspace: u64,
    pub partitions: BTreeMap<String, u64>,
    pub scopes: BTreeMap<String, u64>,
}

impl Cursors {
    fn is_none(&self) -> bool {
        self == &Self::default()
    }
}

impl Coverage {
    fn is_none(&self) -> bool {
        self == &Self::default()
    }
}

/// What a [`ReplayRecord`] does to the memtable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReplayKind {
    /// Merge the rows of `object` into the memtable (`hydrate_rows`).
    Rows,
    /// Remove the keys of `object` from the memtable (`evict_rows`).
    Evict,
    /// The whole memtable as of `seq`; only ever the first record. WAL
    /// events up to `seq` are trimmed and never replayed.
    Checkpoint,
}

/// One entry of [`Manifest::replay`]. `object` names an immutable object of
/// encoded rows (or keys) written before the manifest that names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayRecord {
    pub seq: u64,
    pub kind: ReplayKind,
    pub object: String,
    /// Rows (or keys) in `object`.
    pub count: u64,
}

impl Manifest {
    /// The WAL sequence reopen replays from: `flushed_seq`, or the sequence
    /// of a memtable checkpoint.
    pub fn replay_from(&self) -> u64 {
        match self.replay.first() {
            Some(r) if r.kind == ReplayKind::Checkpoint => r.seq.max(self.flushed_seq),
            _ => self.flushed_seq,
        }
    }
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            generation: 0,
            head_seq: 0,
            partition_seqs: BTreeMap::new(),
            flushed_seq: 0,
            tombstone_watermark: 0,
            schema_version: 1,
            segments: Vec::new(),
            index: IndexManifest::default(),
            replay: Vec::new(),
            replica: false,
            coverage: Coverage::default(),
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
        self.replay.clear();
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestV2 {
    pub format_version: u32,
    /// Monotonic owner epoch (0 on Durable Objects unless migrating).
    #[serde(default)]
    pub epoch: u64,
    /// Segments and packs cover everything `<=` this.
    #[serde(default)]
    pub flushed_seq: u64,
    /// Newest segments since `levels` was written.
    #[serde(default)]
    pub l0: Vec<SegmentMeta>,
    #[serde(default)]
    pub levels: Option<ManifestLevels>,
    #[serde(default)]
    pub tombstone_watermark: u64,
    #[serde(default = "default_schema_version")]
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
        let m: Self =
            serde_json::from_slice(bytes).map_err(|e| Error::Serialization(e.to_string()))?;
        if m.format_version != 2 {
            return Err(Error::Serialization(format!(
                "unsupported manifest formatVersion {}",
                m.format_version
            )));
        }
        Ok(m)
    }

    pub fn to_json(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(|e| Error::Serialization(e.to_string()))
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
            footer: FooterLoc { offset: 8, len: 1, crc32: 0 },
        }
    }

    #[test]
    fn engine_manifest_without_index_loads_with_an_empty_index() {
        let json = br#"{"generation":3,"headSeq":9,"flushedSeq":9,"tombstoneWatermark":0,"segments":[]}"#;
        let m: Manifest = serde_json::from_slice(json).unwrap();
        assert_eq!(m.index, IndexManifest::default());
        let mut with = m.clone();
        with.index.next_doc_id.insert("Issue".into(), 7);
        with.index
            .stats
            .entry("Issue".into())
            .or_default()
            .insert("title".into(), FieldStats { docs: 2, tokens: 5 });
        let back: Manifest = serde_json::from_slice(&serde_json::to_vec(&with).unwrap()).unwrap();
        assert_eq!(back, with);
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
        assert!(ManifestV2::from_json(br#"{"segments":[]}"#).is_err());
        assert!(ManifestV2::from_json(br#"{"formatVersion":1}"#).is_err());
    }
}
