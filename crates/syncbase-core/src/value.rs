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

/// Stored state of a CRDT field: an optional compacted checkpoint plus
/// ordered, commutative binary update deltas `(seq, bytes)`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CrdtFieldState {
    pub checkpoint: Vec<u8>,
    pub updates: Vec<(u64, Vec<u8>)>,
}

impl CrdtFieldState {
    pub fn push_update(&mut self, seq: u64, update: Vec<u8>) {
        // Avoid duplicating an update with the exact same (seq, bytes)
        if !self.updates.iter().any(|(s, u)| *s == seq && *u == update) {
            self.updates.push((seq, update));
            self.updates.sort_by_key(|(s, _)| *s);
        }
    }

    pub fn merge_from(&mut self, other: &CrdtFieldState) {
        if !other.checkpoint.is_empty() && self.checkpoint.is_empty() {
            self.checkpoint = other.checkpoint.clone();
        }
        for (seq, bytes) in &other.updates {
            self.push_update(*seq, bytes.clone());
        }
    }

    pub fn encode(&self, w: &mut BinWriter) {
        w.write_bytes(&self.checkpoint);
        w.write_u32(self.updates.len() as u32);
        for (seq, bytes) in &self.updates {
            w.write_u64(*seq);
            w.write_bytes(bytes);
        }
    }

    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        let checkpoint = r.read_bytes()?;
        let count = r.read_u32()? as usize;
        let mut updates = Vec::with_capacity(count);
        for _ in 0..count {
            let seq = r.read_u64()?;
            let bytes = r.read_bytes()?;
            updates.push((seq, bytes));
        }
        Ok(Self {
            checkpoint,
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
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RowState {
    pub fields: BTreeMap<String, FieldEntry>,
    pub deleted_at: Option<u64>,
    pub sync_groups: BTreeSet<String>,
    pub updated_seq: u64,
}

impl RowState {
    pub fn is_deleted(&self) -> bool {
        match self.deleted_at {
            Some(del_seq) => del_seq >= self.max_field_seq(),
            None => false,
        }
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

    /// Merge `other` into `self` using per-field LWW for scalars and commutative
    /// append/merge for CRDT fields.
    pub fn merge_from(&mut self, other: &RowState) {
        if other.updated_seq > self.updated_seq {
            self.updated_seq = other.updated_seq;
        }
        match (self.deleted_at, other.deleted_at) {
            (None, Some(d)) => self.deleted_at = Some(d),
            (Some(a), Some(b)) if b > a => self.deleted_at = Some(b),
            _ => {}
        }
        if !other.sync_groups.is_empty() && other.updated_seq >= self.updated_seq {
            self.sync_groups = other.sync_groups.clone();
        } else if self.sync_groups.is_empty() {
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
                    _ => {
                        if other_entry.seq >= existing.seq {
                            *existing = other_entry.clone();
                        }
                    }
                },
            }
        }
    }

    pub fn encode(&self, w: &mut BinWriter) {
        w.write_u64(self.updated_seq);
        match self.deleted_at {
            None => w.write_bool(false),
            Some(seq) => {
                w.write_bool(true);
                w.write_u64(seq);
            }
        }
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
        let has_deleted = r.read_bool()?;
        let deleted_at = if has_deleted {
            Some(r.read_u64()?)
        } else {
            None
        };
        let sg_len = r.read_u32()? as usize;
        let mut sync_groups = BTreeSet::new();
        for _ in 0..sg_len {
            sync_groups.insert(r.read_str()?);
        }
        let f_len = r.read_u32()? as usize;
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
