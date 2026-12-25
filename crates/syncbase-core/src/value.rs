use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::codec::{BinReader, BinWriter};
use crate::error::{Error, Result};

/// Composite primary key for a row inside the engine.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RowKey {
    pub model: String,
    pub id: String,
}

impl RowKey {
    pub fn new(model: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            model: model.into(),
            id: id.into(),
        }
    }

    pub fn encode(&self, w: &mut BinWriter) {
        w.write_str(&self.model);
        w.write_str(&self.id);
    }

    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        let model = r.read_str()?;
        let id = r.read_str()?;
        Ok(Self { model, id })
    }

    /// This key against the key `(model, id)`, as `Ord` orders keys.
    pub fn cmp_parts(&self, model: &str, id: &str) -> std::cmp::Ordering {
        self.model.as_str().cmp(model).then_with(|| self.id.as_str().cmp(id))
    }
}

/// Scalar field value stored in a row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t", content = "v")]
pub enum Value {
    Null,
    Bool(bool),
    I64(i64),
    F64(f64),
    String(String),
    Bytes(Vec<u8>),
    Json(String),
}

impl Value {
    /// Deterministic string representation used for posting-list equality keys
    /// and FNV-1a subscription hashing.
    pub fn to_index_key(&self) -> Option<String> {
        match self {
            Value::Null => None,
            Value::Bool(b) => Some(if *b { "1".to_string() } else { "0".to_string() }),
            Value::I64(i) => Some(i.to_string()),
            Value::F64(f) => Some(f.to_string()),
            Value::String(s) => Some(s.clone()),
            Value::Bytes(b) => Some(hex_encode(b)),
            Value::Json(j) => Some(j.clone()),
        }
    }

    pub fn encode(&self, w: &mut BinWriter) {
        match self {
            Value::Null => w.write_u8(0),
            Value::Bool(b) => {
                w.write_u8(1);
                w.write_bool(*b);
            }
            Value::I64(i) => {
                w.write_u8(2);
                w.write_i64(*i);
            }
            Value::F64(f) => {
                w.write_u8(3);
                w.write_f64(*f);
            }
            Value::String(s) => {
                w.write_u8(4);
                w.write_str(s);
            }
            Value::Bytes(b) => {
                w.write_u8(5);
                w.write_bytes(b);
            }
            Value::Json(j) => {
                w.write_u8(6);
                w.write_str(j);
            }
        }
    }

    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        match r.read_u8()? {
            0 => Ok(Value::Null),
            1 => Ok(Value::Bool(r.read_bool()?)),
            2 => Ok(Value::I64(r.read_i64()?)),
            3 => Ok(Value::F64(r.read_f64()?)),
            4 => Ok(Value::String(r.read_str()?)),
            5 => Ok(Value::Bytes(r.read_bytes()?)),
            6 => Ok(Value::Json(r.read_str()?)),
            tag => Err(Error::InvalidTag {
                context: "Value",
                tag,
            }),
        }
    }
}

/// Binary layout version of `RowState` / `CrdtFieldState` encodings, the
/// only one read (with `recreated_seq`, `sync_groups_seq` and
/// `checkpoint_covered_seq`; the rows of segments since v7). Version 5 turns
/// the tombstone byte into flags (bit 1: incomplete, bit 2: the partition of
/// the last put follows the tombstone sequence); every version-4 row decodes
/// unchanged, so segment v8 stores need no rebuild.
pub const ROW_ENCODING_VERSION: u32 = 5;

/// Stored state of a CRDT field: an optional compacted checkpoint plus
/// ordered, commutative binary update deltas `(seq, bytes)`.
///
/// `checkpoint_covered_seq` records the highest sequence folded into
/// `checkpoint`; updates at or below it are redundant and dropped.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CrdtFieldState {
    pub checkpoint: Vec<u8>,
    #[serde(default)]
    pub checkpoint_covered_seq: u64,
    pub updates: Vec<(u64, Vec<u8>)>,
}

impl CrdtFieldState {
    /// Append an update unless it is already covered by the checkpoint or is an
    /// exact duplicate; keeps `updates` sorted by `(seq, bytes)`.
    pub fn push_update(&mut self, seq: u64, update: Vec<u8>) {
        if seq <= self.checkpoint_covered_seq {
            return;
        }
        let item = (seq, update);
        if let Err(pos) = self.updates.binary_search(&item) {
            self.updates.insert(pos, item);
        }
    }

    /// Commutative, associative, idempotent merge.
    pub fn merge_from(&mut self, other: &CrdtFieldState) {
        if (
            other.checkpoint_covered_seq,
            !other.checkpoint.is_empty(),
            &other.checkpoint,
        ) > (
            self.checkpoint_covered_seq,
            !self.checkpoint.is_empty(),
            &self.checkpoint,
        ) {
            self.checkpoint = other.checkpoint.clone();
            self.checkpoint_covered_seq = other.checkpoint_covered_seq;
        }
        for (seq, bytes) in &other.updates {
            self.push_update(*seq, bytes.clone());
        }
        let covered = self.checkpoint_covered_seq;
        self.updates.retain(|(s, _)| *s > covered);
    }

    /// The state of a field written at `seq` that held a scalar of
    /// `scalar_seq` (at most `seq`) before: the scalar replaced the earlier
    /// updates, so this state covers them. The scalar's own sequence is left
    /// open when `seq` is the same event.
    pub(crate) fn cover_scalar(&mut self, scalar_seq: u64, seq: u64) {
        let covered = scalar_seq.min(seq.saturating_sub(1));
        if self.checkpoint_covered_seq >= covered {
            return;
        }
        self.checkpoint.clear();
        self.checkpoint_covered_seq = covered;
        self.updates.retain(|(s, _)| *s > covered);
    }

    pub fn encode(&self, w: &mut BinWriter) {
        w.write_u64(self.checkpoint_covered_seq);
        w.write_bytes(&self.checkpoint);
        w.write_u32(self.updates.len() as u32);
        for (seq, bytes) in &self.updates {
            w.write_u64(*seq);
            w.write_bytes(bytes);
        }
    }

    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        let checkpoint_covered_seq = r.read_u64()?;
        let checkpoint = r.read_bytes()?;
        // Each update is at least a u64 seq + u32 length prefix.
        let (count, cap) = r.read_count(12, "CrdtFieldState.updates")?;
        let mut updates = Vec::with_capacity(cap);
        for _ in 0..count {
            let seq = r.read_u64()?;
            let bytes = r.read_bytes()?;
            updates.push((seq, bytes));
        }
        Ok(Self {
            checkpoint,
            checkpoint_covered_seq,
            updates,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data")]
pub enum FieldValue {
    Scalar(Value),
    Crdt(CrdtFieldState),
}

impl FieldValue {
    pub fn encode(&self, w: &mut BinWriter) {
        match self {
            FieldValue::Scalar(v) => {
                w.write_u8(0);
                v.encode(w);
            }
            FieldValue::Crdt(c) => {
                w.write_u8(1);
                c.encode(w);
            }
        }
    }

    /// Canonical latest-version encoding, used for deterministic tie-breaks.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut w = BinWriter::new();
        self.encode(&mut w);
        w.into_bytes()
    }

    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        match r.read_u8()? {
            0 => Ok(FieldValue::Scalar(Value::decode(r)?)),
            1 => Ok(FieldValue::Crdt(CrdtFieldState::decode(r)?)),
            tag => Err(Error::InvalidTag {
                context: "FieldValue",
                tag,
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldEntry {
    pub seq: u64,
    pub value: FieldValue,
}

impl FieldEntry {
    pub fn encode(&self, w: &mut BinWriter) {
        w.write_u64(self.seq);
        self.value.encode(w);
    }

    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        let seq = r.read_u64()?;
        let value = FieldValue::decode(r)?;
        Ok(Self { seq, value })
    }
}

/// Complete materialized state for a single row, supporting per-field LWW,
/// commutative CRDT fields, tombstones, and sync-group routing tags.
///
/// Liveness: a row is deleted iff `deleted_at >= recreated_seq`. Only a `Put`
/// newer than the tombstone advances `recreated_seq` and revives the row;
/// `Patch`/`CrdtUpdate` after a delete never resurrect it.
///
/// Completeness: a confirmed row that committed ops other than a `Put` made
/// out of nothing (a patch of a row this engine does not hold: one it
/// evicted, or one whose slice has not arrived yet) is `incomplete` and
/// hidden from reads like a tombstone until a `Put` or a merge with a
/// complete row (a hydration) completes it (RFC 0004 section 10.9). A pending
/// write makes one of a row the replica lacks too.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RowState {
    pub fields: BTreeMap<String, FieldEntry>,
    pub deleted_at: Option<u64>,
    pub sync_groups: BTreeSet<String>,
    pub updated_seq: u64,
    /// Sequence of the latest `Put` (row (re)creation).
    #[serde(default)]
    pub recreated_seq: u64,
    /// Sequence at which `sync_groups` was last assigned.
    #[serde(default)]
    pub sync_groups_seq: u64,
    /// No `Put` and no complete row reached this row yet (see above).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub incomplete: bool,
    /// Immutable source of this row's field clocks, including tombstones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
}

impl RowState {
    /// The state ops start from for a row the engine does not hold:
    /// incomplete until a `Put` or a complete row's merge.
    pub fn absent() -> Self {
        Self {
            incomplete: true,
            ..Self::default()
        }
    }

    /// Not visible to reads: a tombstone, or an incomplete row.
    pub fn is_deleted(&self) -> bool {
        self.incomplete || self.is_tombstone()
    }

    /// `deleted_at >= recreated_seq`: deleted by a `Delete` no `Put` revived.
    pub fn is_tombstone(&self) -> bool {
        self.deleted_at
            .is_some_and(|del_seq| del_seq >= self.recreated_seq)
    }

    pub fn max_field_seq(&self) -> u64 {
        self.fields.values().map(|f| f.seq).max().unwrap_or(0)
    }

    pub fn scalar_field(&self, name: &str) -> Option<&Value> {
        match self.fields.get(name) {
            Some(FieldEntry {
                value: FieldValue::Scalar(v),
                ..
            }) => Some(v),
            _ => None,
        }
    }

    /// Join-semilattice merge (commutative, associative, idempotent): per-field
    /// LWW for scalars with a deterministic tie-break, commutative merge for
    /// CRDT fields, max for sequence watermarks and tombstones. Between a scalar
    /// and a CRDT version of one field (its type changed) the newer write wins,
    /// and a CRDT that wins drops the updates the scalar had replaced
    /// ([`CrdtFieldState::cover_scalar`]), so the order of versions never matters.
    pub fn merge_from(&mut self, other: &RowState) {
        self.updated_seq = self.updated_seq.max(other.updated_seq);
        // The engine never merges rows of two partitions. Data stored before that rule can hold
        // two: the newest put decides (ties: the larger name, so the merge commutes).
        if (other.recreated_seq, &other.partition) > (self.recreated_seq, &self.partition) {
            self.partition = other.partition.clone();
        }
        self.recreated_seq = self.recreated_seq.max(other.recreated_seq);
        self.incomplete &= other.incomplete;
        let recreated = self.recreated_seq;
        self.deleted_at = self
            .deleted_at
            .max(other.deleted_at)
            .filter(|&d| d >= recreated);
        if (other.sync_groups_seq, &other.sync_groups) > (self.sync_groups_seq, &self.sync_groups) {
            self.sync_groups_seq = other.sync_groups_seq;
            self.sync_groups = other.sync_groups.clone();
        }
        for (name, other_entry) in &other.fields {
            match self.fields.get_mut(name) {
                None => {
                    self.fields.insert(name.clone(), other_entry.clone());
                }
                Some(existing) => match (&mut existing.value, &other_entry.value) {
                    (FieldValue::Crdt(a), FieldValue::Crdt(b)) => {
                        a.merge_from(b);
                        existing.seq = existing.seq.max(other_entry.seq);
                    }
                    (FieldValue::Crdt(a), FieldValue::Scalar(_))
                        if existing.seq >= other_entry.seq =>
                    {
                        a.cover_scalar(other_entry.seq, existing.seq);
                    }
                    (FieldValue::Scalar(_), FieldValue::Crdt(b))
                        if other_entry.seq >= existing.seq =>
                    {
                        let mut state = b.clone();
                        state.cover_scalar(existing.seq, other_entry.seq);
                        *existing = FieldEntry {
                            seq: other_entry.seq,
                            value: FieldValue::Crdt(state),
                        };
                    }
                    _ => {
                        let replace = other_entry.seq > existing.seq
                            || (other_entry.seq == existing.seq
                                && other_entry.value.canonical_bytes()
                                    > existing.value.canonical_bytes());
                        if replace {
                            *existing = other_entry.clone();
                        }
                    }
                },
            }
        }
    }

    pub fn encode(&self, w: &mut BinWriter) {
        w.write_u64(self.updated_seq);
        // Flags: bit 0 a tombstone sequence follows, bit 1 incomplete, bit 2
        // a partition name follows.
        let flags = u8::from(self.deleted_at.is_some())
            | (u8::from(self.incomplete) << 1)
            | (u8::from(self.partition.is_some()) << 2);
        w.write_u8(flags);
        if let Some(seq) = self.deleted_at {
            w.write_u64(seq);
        }
        if let Some(p) = &self.partition {
            w.write_str(p);
        }
        w.write_u64(self.recreated_seq);
        w.write_u64(self.sync_groups_seq);
        w.write_u32(self.sync_groups.len() as u32);
        for g in &self.sync_groups {
            w.write_str(g);
        }
        w.write_u32(self.fields.len() as u32);
        for (k, v) in &self.fields {
            w.write_str(k);
            v.encode(w);
        }
    }

    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        let updated_seq = r.read_u64()?;
        let flags = r.read_u8()?;
        if flags > 7 {
            return Err(Error::InvalidTag {
                context: "RowState.flags",
                tag: flags,
            });
        }
        let deleted_at = if flags & 1 != 0 {
            Some(r.read_u64()?)
        } else {
            None
        };
        let incomplete = flags & 2 != 0;
        let partition = if flags & 4 != 0 {
            Some(r.read_str()?)
        } else {
            None
        };
        let recreated_seq = r.read_u64()?;
        let sync_groups_seq = r.read_u64()?;
        // Each sync group is at least a u32 length prefix.
        let (sg_len, _) = r.read_count(4, "RowState.sync_groups")?;
        let mut sync_groups = BTreeSet::new();
        for _ in 0..sg_len {
            sync_groups.insert(r.read_str()?);
        }
        // Each field is at least a name prefix + seq + tag + value tag.
        let (f_len, _) = r.read_count(14, "RowState.fields")?;
        let mut fields = BTreeMap::new();
        for _ in 0..f_len {
            let k = r.read_str()?;
            let v = FieldEntry::decode(r)?;
            fields.insert(k, v);
        }
        Ok(Self {
            fields,
            deleted_at,
            sync_groups,
            updated_seq,
            recreated_seq,
            sync_groups_seq,
            incomplete,
            partition,
        })
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Rows frame: a `u32` count, then each row's key and state in the row
/// codec of segment data blocks ([`RowKey::encode`], [`RowState::encode`]),
/// without compression. The binary form of rows at the WASM boundary and in
/// the engine's replay objects; `packages/client/src/row-codec.ts` is the
/// TypeScript twin.
pub fn encode_rows<'r>(rows: impl ExactSizeIterator<Item = (&'r RowKey, &'r RowState)>) -> Vec<u8> {
    let mut w = BinWriter::new();
    w.write_u32(rows.len() as u32);
    for (k, r) in rows {
        k.encode(&mut w);
        r.encode(&mut w);
    }
    w.into_bytes()
}

/// Decode a rows frame written by [`encode_rows`].
pub fn decode_rows(bytes: &[u8]) -> Result<Vec<(RowKey, RowState)>> {
    let mut r = BinReader::new(bytes);
    // Each row is at least two empty key strings plus a row header.
    let (n, cap) = r.read_count(8 + 30, "rows frame")?;
    let mut out = Vec::with_capacity(cap);
    for _ in 0..n {
        out.push((RowKey::decode(&mut r)?, RowState::decode(&mut r)?));
    }
    Ok(out)
}

/// A rows frame ([`encode_rows`]) decoded a chunk at a time: a host
/// merging a large snapshot does not decode it in one call.
pub struct RowsFrameCursor {
    bytes: Vec<u8>,
    pos: usize,
    left: usize,
}

impl RowsFrameCursor {
    pub fn new(bytes: Vec<u8>) -> Result<Self> {
        let mut r = BinReader::new(&bytes);
        let (n, _) = r.read_count(8 + 30, "rows frame")?;
        let pos = bytes.len() - r.remaining();
        Ok(Self { bytes, pos, left: n })
    }

    /// Rows not decoded yet.
    pub fn remaining(&self) -> usize {
        self.left
    }

    /// The next at most `max` rows (as [`decode_rows`] would return them).
    pub fn next_chunk(&mut self, max: usize) -> Result<Vec<(RowKey, RowState)>> {
        let mut r = BinReader::new(&self.bytes[self.pos..]);
        let n = max.min(self.left);
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push((RowKey::decode(&mut r)?, RowState::decode(&mut r)?));
        }
        self.pos = self.bytes.len() - r.remaining();
        self.left -= n;
        Ok(out)
    }
}

/// A row state kept in the row codec ([`RowState::encode`]): what an
/// in-memory layer holds per row (about 1.2 KB for a linear issue against
/// about 2.5 KB decoded, RFC 0004 section 10.11). Reads decode it; the
/// liveness flags are read from its header without decoding.
#[derive(Clone, PartialEq, Eq)]
pub struct RowBytes(Box<[u8]>);

impl RowBytes {
    pub fn encode(row: &RowState) -> Self {
        let mut w = BinWriter::new();
        row.encode(&mut w);
        Self(w.into_bytes().into_boxed_slice())
    }

    /// One row in the row codec read from `r` (a segment's data block):
    /// checked as [`RowState::decode`] checks it, without building the row.
    /// Bytes that decode but are not in the encoder's canonical form
    /// (fields or sync groups out of order or repeated) are re-encoded, so a
    /// [`RowBytes`] always equals `encode(decode(..))`.
    pub fn read(r: &mut BinReader<'_>) -> Result<Self> {
        fn text<'b>(r: &mut BinReader<'b>) -> Result<&'b [u8]> {
            let b = raw(r)?;
            std::str::from_utf8(b)
                .map_err(|e| Error::CorruptSegment(format!("invalid utf-8 string: {e}")))?;
            Ok(b)
        }
        fn raw<'b>(r: &mut BinReader<'b>) -> Result<&'b [u8]> {
            let len = r.read_u32()? as usize;
            if len > crate::codec::MAX_BYTES_LEN {
                return Err(Error::CorruptSegment(format!(
                    "byte string length {len} exceeds {}",
                    crate::codec::MAX_BYTES_LEN
                )));
            }
            r.read_raw(len, "bytes")
        }
        let start = r.remaining();
        let all = r.clone();
        let mut canonical = true;
        r.read_u64()?;
        let flags = r.read_u8()?;
        if flags > 7 {
            return Err(Error::InvalidTag {
                context: "RowState.flags",
                tag: flags,
            });
        }
        if flags & 1 != 0 {
            r.read_u64()?;
        }
        if flags & 4 != 0 {
            text(r)?;
        }
        r.read_u64()?;
        r.read_u64()?;
        let (groups, _) = r.read_count(4, "RowState.sync_groups")?;
        let mut prev: Option<&[u8]> = None;
        for _ in 0..groups {
            let g = text(r)?;
            canonical &= prev.is_none_or(|p| p < g);
            prev = Some(g);
        }
        let (fields, _) = r.read_count(14, "RowState.fields")?;
        let mut prev: Option<&[u8]> = None;
        for _ in 0..fields {
            let name = text(r)?;
            canonical &= prev.is_none_or(|p| p < name);
            prev = Some(name);
            r.read_u64()?;
            match r.read_u8()? {
                0 => match r.read_u8()? {
                    0 => {}
                    1 => {
                        r.read_bool()?;
                    }
                    2 | 3 => {
                        r.read_u64()?;
                    }
                    5 => {
                        raw(r)?;
                    }
                    4 | 6 => {
                        text(r)?;
                    }
                    tag => {
                        return Err(Error::InvalidTag {
                            context: "Value",
                            tag,
                        })
                    }
                },
                1 => {
                    r.read_u64()?;
                    raw(r)?;
                    let (n, _) = r.read_count(12, "CrdtFieldState.updates")?;
                    for _ in 0..n {
                        r.read_u64()?;
                        raw(r)?;
                    }
                }
                tag => {
                    return Err(Error::InvalidTag {
                        context: "FieldValue",
                        tag,
                    })
                }
            }
        }
        if flags & 8 != 0 {
            for _ in 0..r.read_count(13, "RowState.fences")?.0 {
                text(r)?;
                r.read_u64()?;
                r.read_bool()?;
            }
            canonical = false;
        }
        let len = start - r.remaining();
        let bytes = all.clone().read_raw(len, "row")?;
        if canonical {
            Ok(Self(bytes.into()))
        } else {
            Ok(Self::encode(&RowState::decode(&mut all.clone())?))
        }
    }

    /// Whether `filter` lets a reader see the row
    /// ([`crate::protocol::SyncFilter::allows_sync_groups`]), read from the
    /// bytes.
    pub fn allows_sync_groups(&self, filter: &crate::protocol::SyncFilter) -> bool {
        let mut r = BinReader::new(&self.0);
        (|| -> Result<bool> {
            r.read_u64()?;
            let flags = r.read_u8()?;
            if flags & 1 != 0 {
                r.read_u64()?;
            }
            if flags & 4 != 0 {
                let len = r.read_u32()? as usize;
                r.read_raw(len, "partition")?;
            }
            r.read_u64()?;
            r.read_u64()?;
            let n = r.read_u32()?;
            let mut any = n == 0;
            for _ in 0..n {
                let len = r.read_u32()? as usize;
                let g = std::str::from_utf8(r.read_raw(len, "sync group")?).unwrap_or_default();
                any |= filter.sync_groups.contains(g);
            }
            Ok(any)
        })()
        .expect("a row this engine encoded decodes")
    }

    /// The row. Bytes come only from [`Self::encode`] and [`Self::read`],
    /// so this cannot fail.
    pub fn decode(&self) -> RowState {
        RowState::decode(&mut BinReader::new(&self.0)).expect("a row this engine encoded decodes")
    }

    /// The row in the row codec.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// [`RowState::is_deleted`] from the header.
    pub fn is_deleted(&self) -> bool {
        let b = &self.0;
        let flags = b[8];
        if flags & 2 != 0 {
            return true;
        }
        if flags & 1 == 0 {
            return false;
        }
        let u64_at = |at: usize| u64::from_le_bytes(b[at..at + 8].try_into().expect("8 bytes"));
        let deleted_at = u64_at(9);
        let mut at = 17;
        if flags & 4 != 0 {
            let len = u32::from_le_bytes(b[at..at + 4].try_into().expect("4 bytes")) as usize;
            at += 4 + len;
        }
        deleted_at >= u64_at(at)
    }

    /// [`RowState::scalar_field`] read from the bytes: the fields before
    /// `name` are skipped, nothing else is decoded.
    pub fn scalar_field(&self, name: &str) -> Option<Value> {
        fn find(bytes: &[u8], name: &str) -> Result<Option<Value>> {
            let mut r = BinReader::new(bytes);
            r.read_u64()?;
            let flags = r.read_u8()?;
            if flags & 1 != 0 {
                r.read_u64()?;
            }
            if flags & 4 != 0 {
                skip_bytes(&mut r)?;
            }
            r.read_u64()?;
            r.read_u64()?;
            for _ in 0..r.read_u32()? {
                skip_bytes(&mut r)?;
            }
            for _ in 0..r.read_u32()? {
                let len = r.read_u32()? as usize;
                let field = r.read_raw(len, "field name")?;
                let order = field.cmp(name.as_bytes());
                if order == std::cmp::Ordering::Greater {
                    return Ok(None);
                }
                r.read_u64()?;
                match r.read_u8()? {
                    0 if order == std::cmp::Ordering::Equal => return Value::decode(&mut r).map(Some),
                    0 => match r.read_u8()? {
                        0 => {}
                        1 => {
                            r.read_u8()?;
                        }
                        2 | 3 => {
                            r.read_u64()?;
                        }
                        _ => skip_bytes(&mut r)?,
                    },
                    _ if order == std::cmp::Ordering::Equal => return Ok(None),
                    _ => {
                        r.read_u64()?;
                        skip_bytes(&mut r)?;
                        for _ in 0..r.read_u32()? {
                            r.read_u64()?;
                            skip_bytes(&mut r)?;
                        }
                    }
                }
            }
            Ok(None)
        }
        fn skip_bytes(r: &mut BinReader<'_>) -> Result<()> {
            let len = r.read_u32()? as usize;
            r.read_raw(len, "bytes").map(|_| ())
        }
        find(&self.0, name).expect("a row this engine encoded decodes")
    }
}

impl std::fmt::Debug for RowBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.decode().fmt(f)
    }
}

/// One row state in the row codec ([`RowState::encode`]).
pub fn encode_row(row: &RowState) -> Vec<u8> {
    let mut w = BinWriter::new();
    row.encode(&mut w);
    w.into_bytes()
}

/// `JSON.stringify` of a number: `Number.prototype.toString` of finite numbers, `null` otherwise.
/// Rust's own formatter will not do: of two equally short spellings of a number JavaScript takes
/// the closer one, or the even one, and Rust may take the other.
pub fn write_number(out: &mut String, x: f64) {
    use std::fmt::Write;
    if x.fract() == 0.0 && x.abs() < 1e15 {
        let _ = write!(out, "{}", x as i64);
    } else if x.is_finite() {
        out.push_str(ryu_js::Buffer::new().format_finite(x));
    } else {
        out.push_str("null");
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutation::{apply_primitive_op, MutationOp};

    fn scalar(seq: u64, v: &str) -> FieldEntry {
        FieldEntry {
            seq,
            value: FieldValue::Scalar(Value::String(v.into())),
        }
    }

    fn crdt(covered: u64, cp: &[u8], updates: &[(u64, &[u8])]) -> CrdtFieldState {
        CrdtFieldState {
            checkpoint: cp.to_vec(),
            checkpoint_covered_seq: covered,
            updates: updates.iter().map(|(s, b)| (*s, b.to_vec())).collect(),
        }
    }

    fn samples() -> Vec<RowState> {
        let mut a = RowState {
            updated_seq: 5,
            recreated_seq: 1,
            deleted_at: Some(3),
            sync_groups_seq: 2,
            partition: Some("p:a".into()),
            ..Default::default()
        };
        a.sync_groups.insert("g:a".into());
        a.fields.insert("t".into(), scalar(4, "a"));
        a.fields.insert(
            "body".into(),
            FieldEntry {
                seq: 4,
                value: FieldValue::Crdt(crdt(2, b"cpA", &[(3, b"x"), (4, b"y")])),
            },
        );
        let mut b = RowState {
            updated_seq: 6,
            recreated_seq: 4,
            sync_groups_seq: 2,
            partition: Some("p:b".into()),
            ..Default::default()
        };
        b.sync_groups.insert("g:b".into());
        b.fields.insert("t".into(), scalar(4, "b"));
        b.fields.insert(
            "body".into(),
            FieldEntry {
                seq: 6,
                value: FieldValue::Crdt(crdt(3, b"cpB", &[(4, b"y"), (5, b"z")])),
            },
        );
        let mut c = RowState {
            updated_seq: 7,
            recreated_seq: 1,
            deleted_at: Some(7),
            sync_groups_seq: 7,
            partition: Some("p:c".into()),
            ..Default::default()
        };
        c.fields.insert("u".into(), scalar(7, "c"));
        vec![a, b, c]
    }

    fn merged(parts: &[&RowState]) -> RowState {
        let mut acc = parts[0].clone();
        for p in &parts[1..] {
            acc.merge_from(p);
        }
        acc
    }

    #[test]
    fn rows_frame_cursor_decodes_in_chunks_as_decode_rows() {
        let rows: Vec<(RowKey, RowState)> = samples()
            .into_iter()
            .cycle()
            .take(11)
            .enumerate()
            .map(|(i, r)| (RowKey::new("M", format!("r{i}")), r))
            .collect();
        let frame = encode_rows(rows.iter().map(|(k, r)| (k, r)));
        for chunk in [1, 2, 3, 11, 50] {
            let mut c = RowsFrameCursor::new(frame.clone()).unwrap();
            let mut got = Vec::new();
            while c.remaining() > 0 {
                got.extend(c.next_chunk(chunk).unwrap());
            }
            assert_eq!(got, decode_rows(&frame).unwrap(), "chunks of {chunk}");
            assert!(c.next_chunk(chunk).unwrap().is_empty());
        }
        let mut short = RowsFrameCursor::new(frame[..frame.len() - 3].to_vec()).unwrap();
        assert!(short.next_chunk(100).is_err(), "a truncated frame is an error");
    }

    #[test]
    fn row_merge_is_a_join_semilattice() {
        let s = samples();
        let (a, b, c) = (&s[0], &s[1], &s[2]);
        assert_eq!(merged(&[a, b]), merged(&[b, a]), "commutative");
        assert_eq!(merged(&[a, a]), *a, "idempotent");
        let ab_c = merged(&[&merged(&[a, b]), c]);
        let a_bc = merged(&[a, &merged(&[b, c])]);
        assert_eq!(ab_c, a_bc, "associative");
        for perm in [[a, b, c], [c, b, a], [b, c, a], [a, c, b]] {
            assert_eq!(merged(&perm), ab_c);
        }
        // Equal-seq scalar tie broken by canonical bytes ("b" > "a").
        assert_eq!(merged(&[a, b]).scalar_field("t"), Some(&Value::String("b".into())));
        // a's tombstone (3) predates b's re-creation (4).
        assert!(!merged(&[a, b]).is_deleted());
        assert!(ab_c.is_deleted());
    }

    #[test]
    fn crdt_merge_is_commutative_and_respects_checkpoint_coverage() {
        let x = crdt(2, b"cp2", &[(1, b"old"), (3, b"b"), (3, b"a")]);
        let y = crdt(4, b"cp4", &[(5, b"c")]);
        let mut xy = x.clone();
        xy.merge_from(&y);
        let mut yx = y.clone();
        yx.merge_from(&x);
        assert_eq!(xy, yx);
        assert_eq!(xy.checkpoint, b"cp4");
        assert_eq!(xy.updates, vec![(5, b"c".to_vec())]);

        let mut s = CrdtFieldState::default();
        s.push_update(3, b"b".to_vec());
        s.push_update(3, b"a".to_vec());
        s.push_update(3, b"a".to_vec());
        s.push_update(1, b"z".to_vec());
        assert_eq!(
            s.updates,
            vec![(1, b"z".to_vec()), (3, b"a".to_vec()), (3, b"b".to_vec())]
        );
        s.checkpoint_covered_seq = 3;
        s.push_update(2, b"late".to_vec());
        assert_eq!(s.updates.len(), 3);
    }

    #[test]
    fn put_only_resurrection_and_ordered_sync_groups() {
        let mut row = RowState::default();
        let put = |seq_groups: Vec<String>| MutationOp::Put {
            model: "M".into(),
            id: "1".into(),
            fields: BTreeMap::new(),
            sync_groups: seq_groups,
        };
        let del = |groups: Option<Vec<String>>| MutationOp::Delete {
            model: "M".into(),
            id: "1".into(),
            sync_groups: groups,
        };
        apply_primitive_op(&mut row, 2, &put(vec!["g:2".into()])).unwrap();
        // Delete older than the creating Put is ignored.
        apply_primitive_op(&mut row, 1, &del(None)).unwrap();
        assert!(!row.is_deleted());
        apply_primitive_op(&mut row, 5, &del(Some(vec!["g:5".into()]))).unwrap();
        assert!(row.is_deleted());
        // Older sync-group assignment does not win.
        apply_primitive_op(&mut row, 4, &put(vec!["g:4".into()])).unwrap();
        assert!(row.is_deleted());
        assert_eq!(row.sync_groups, ["g:5".to_string()].into());
        let patch = MutationOp::Patch {
            model: "M".into(),
            id: "1".into(),
            fields: [("t".to_string(), Value::I64(1))].into(),
            sync_groups: None,
        };
        apply_primitive_op(&mut row, 6, &patch).unwrap();
        assert!(row.is_deleted());
        apply_primitive_op(&mut row, 7, &put(vec![])).unwrap();
        assert!(!row.is_deleted());
        assert_eq!(row.recreated_seq, 7);
    }

    #[test]
    fn v4_row_round_trips_and_rejects_hostile_counts() {
        let row = samples().remove(0);
        let mut w = BinWriter::new();
        row.encode(&mut w);
        let bytes = w.into_bytes();
        assert_eq!(RowState::decode(&mut BinReader::new(&bytes)).unwrap(), row);

        // Header claiming 4 billion sync groups must fail fast, not allocate.
        let mut w = BinWriter::new();
        w.write_u64(1);
        w.write_bool(false);
        w.write_u64(0);
        w.write_u64(0);
        w.write_u32(u32::MAX);
        let bytes = w.into_bytes();
        assert!(matches!(
            RowState::decode(&mut BinReader::new(&bytes)),
            Err(Error::UnexpectedEof(_))
        ));
        let mut w = BinWriter::new();
        w.write_u64(0);
        w.write_bytes(b"");
        w.write_u32(u32::MAX);
        let bytes = w.into_bytes();
        assert!(CrdtFieldState::decode(&mut BinReader::new(&bytes)).is_err());
    }
}
