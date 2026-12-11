//! A 64-bit document set: Roaring-style [`DocSet`]s keyed by the high 32 bits
//! of the id. Used for filters, authorization and the delete set.

use std::collections::BTreeMap;

use crate::codec::{BinReader, BinWriter};
use crate::error::{Error, Result};
use crate::query::docset::Container;
use crate::query::DocSet;

/// Set of `u64` document ids. Equality is set equality, independent of the
/// container representation.
#[derive(Debug, Default, Clone)]
pub struct DocSet64 {
    /// High 32 bits to the set of low 32 bits; never holds an empty set.
    parts: BTreeMap<u32, DocSet>,
}

fn split(id: u64) -> (u32, u32) {
    ((id >> 32) as u32, id as u32)
}

/// The canonical representation of a 32-bit set: arrays up to
/// 4096 values, bitmaps above, then runs wherever they are smaller.
fn canonical(set: &DocSet) -> DocSet {
    let mut c: DocSet = set.to_vec().into_iter().collect();
    c.optimize_runs();
    c
}

impl DocSet64 {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    /// The set holding `set` as its ids `hi << 32 | low`.
    pub fn from_part(hi: u32, set: DocSet) -> Self {
        let mut parts = BTreeMap::new();
        if !set.is_empty() {
            parts.insert(hi, set);
        }
        Self { parts }
    }

    /// Low 32 bits of the ids whose high 32 bits are `hi`.
    pub fn part(&self, hi: u32) -> Option<&DocSet> {
        self.parts.get(&hi)
    }

    /// The ids below `hi << 32` and the ids at or above it.
    pub fn split_at_part(&self, hi: u32) -> (Self, Self) {
        let mut low = self.parts.clone();
        let high = low.split_off(&hi);
        (Self { parts: low }, Self { parts: high })
    }

    /// Smallest id, if any.
    pub fn first(&self) -> Option<u64> {
        let (&hi, s) = self.parts.iter().next()?;
        let lo = s.to_vec().first().copied()?;
        Some(u64::from(hi) << 32 | u64::from(lo))
    }

    /// Cardinality.
    pub fn len(&self) -> u64 {
        self.parts.values().map(|s| s.len() as u64).sum()
    }

    pub fn insert(&mut self, id: u64) -> bool {
        let (hi, lo) = split(id);
        self.parts.entry(hi).or_default().insert(lo)
    }

    pub fn remove(&mut self, id: u64) -> bool {
        let (hi, lo) = split(id);
        let Some(s) = self.parts.get_mut(&hi) else {
            return false;
        };
        let removed = s.remove(lo);
        if s.is_empty() {
            self.parts.remove(&hi);
        }
        removed
    }

    pub fn contains(&self, id: u64) -> bool {
        let (hi, lo) = split(id);
        self.parts.get(&hi).is_some_and(|s| s.contains(lo))
    }

    /// Whether any id in `lo..=hi` is in the set.
    pub fn intersects_range(&self, lo: u64, hi: u64) -> bool {
        if lo > hi {
            return false;
        }
        let (lo_hi, lo_lo) = split(lo);
        let (hi_hi, hi_lo) = split(hi);
        self.parts.range(lo_hi..=hi_hi).any(|(&part, set)| {
            let from = if part == lo_hi { lo_lo } else { 0 };
            let to = if part == hi_hi { hi_lo } else { u32::MAX };
            docset_intersects(set, from, to)
        })
    }

    pub fn union(&self, other: &Self) -> Self {
        let mut parts = self.parts.clone();
        for (&hi, b) in &other.parts {
            parts
                .entry(hi)
                .and_modify(|a| *a = a.union(b))
                .or_insert_with(|| b.clone());
        }
        Self { parts }
    }

    /// `*self = self.union(other)` without copying `self`.
    pub fn union_with(&mut self, other: &Self) {
        for (&hi, b) in &other.parts {
            match self.parts.get_mut(&hi) {
                Some(a) => a.union_with(b),
                None => {
                    self.parts.insert(hi, b.clone());
                }
            }
        }
    }

    /// `self.intersect(other).len()` without building the intersection.
    pub fn intersect_len(&self, other: &Self) -> u64 {
        self.parts
            .iter()
            .filter_map(|(hi, a)| other.parts.get(hi).map(|b| a.intersect_len(b) as u64))
            .sum()
    }

    pub fn intersect(&self, other: &Self) -> Self {
        let mut parts = BTreeMap::new();
        for (&hi, a) in &self.parts {
            if let Some(b) = other.parts.get(&hi) {
                let s = a.intersect(b);
                if !s.is_empty() {
                    parts.insert(hi, s);
                }
            }
        }
        Self { parts }
    }

    pub fn difference(&self, other: &Self) -> Self {
        let mut parts = BTreeMap::new();
        for (&hi, a) in &self.parts {
            let s = match other.parts.get(&hi) {
                Some(b) => a.difference(b),
                None => a.clone(),
            };
            if !s.is_empty() {
                parts.insert(hi, s);
            }
        }
        Self { parts }
    }

    /// Ids in ascending order.
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.parts.iter().flat_map(|(&hi, s)| {
            let base = u64::from(hi) << 32;
            s.to_vec().into_iter().map(move |lo| base | u64::from(lo))
        })
    }

    pub fn to_vec(&self) -> Vec<u64> {
        self.iter().collect()
    }

    /// Ids at or above `from`, ascending, without copying the set (a walk
    /// that stops early visits only what it reads).
    pub fn iter_from(&self, from: u64) -> impl Iterator<Item = u64> + '_ {
        let (key, low) = split(from);
        self.parts.range(key..).flat_map(move |(&hi, s)| {
            let base = u64::from(hi) << 32;
            s.iter_from(if hi == key { low } else { 0 }).map(move |lo| base | u64::from(lo))
        })
    }

    /// Canonical encoding: equal sets encode to equal bytes.
    ///
    /// ```text
    /// u32 part_count
    /// per part (ascending high bits): u32 high, DocSet::encode of the low bits
    /// ```
    /// Each `DocSet` is in canonical form: array containers up to 4096
    /// values, bitmaps above, replaced by runs where runs are smaller.
    pub fn encode(&self, w: &mut BinWriter) {
        w.write_u32(self.parts.len() as u32);
        for (&hi, set) in &self.parts {
            w.write_u32(hi);
            canonical(set).encode(w);
        }
    }

    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut w = BinWriter::new();
        self.encode(&mut w);
        w.into_bytes()
    }

    /// Decode [`DocSet64::encode`] output, rejecting anything that is not the
    /// canonical encoding of some set.
    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        // Smallest part: high bits + empty-free DocSet (count, key, kind, len, value).
        let (count, _) = r.read_count(4 + 13, "docset64 parts")?;
        let mut parts = BTreeMap::new();
        let mut prev: Option<u32> = None;
        for _ in 0..count {
            let hi = r.read_u32()?;
            if prev.is_some_and(|p| hi <= p) {
                return Err(corrupt("part keys not strictly ascending"));
            }
            prev = Some(hi);
            let set = DocSet::decode(r)?;
            if set.is_empty() {
                return Err(corrupt("empty part"));
            }
            if canonical(&set) != set {
                return Err(corrupt("part not in canonical form"));
            }
            parts.insert(hi, set);
        }
        Ok(Self { parts })
    }

    pub fn decode_from_slice(bytes: &[u8]) -> Result<Self> {
        let mut r = BinReader::new(bytes);
        let set = Self::decode(&mut r)?;
        if r.remaining() != 0 {
            return Err(corrupt("trailing bytes"));
        }
        Ok(set)
    }
}

fn docset_intersects(set: &DocSet, from: u32, to: u32) -> bool {
    let (from_key, to_key) = ((from >> 16) as u16, (to >> 16) as u16);
    let cs = set.containers();
    let start = cs.partition_point(|(k, _)| *k < from_key);
    cs[start..].iter().take_while(|(k, _)| *k <= to_key).any(|&(key, ref c)| {
        let lo = if key == from_key { from as u16 } else { 0 };
        let hi = if key == to_key { to as u16 } else { u16::MAX };
        container_intersects(c, lo, hi)
    })
}

fn container_intersects(c: &Container, lo: u16, hi: u16) -> bool {
    match c {
        Container::Array(values) => {
            let i = values.partition_point(|&v| v < lo);
            i < values.len() && values[i] <= hi
        }
        Container::Run(runs) => {
            let i = runs.partition_point(|&(_, e)| e < lo);
            i < runs.len() && runs[i].0 <= hi
        }
        Container::Bitmap { .. } => (lo..=hi).any(|v| c.contains(v)),
    }
}

fn corrupt(reason: &str) -> Error {
    Error::CorruptSegment(format!("corrupt docset64: {reason}"))
}

impl PartialEq for DocSet64 {
    fn eq(&self, other: &Self) -> bool {
        self.parts.len() == other.parts.len()
            && self
                .parts
                .iter()
                .zip(&other.parts)
                .all(|((ha, a), (hb, b))| {
                    ha == hb && a.len() == b.len() && a.to_vec() == b.to_vec()
                })
    }
}

impl Eq for DocSet64 {}

impl FromIterator<u64> for DocSet64 {
    fn from_iter<T: IntoIterator<Item = u64>>(iter: T) -> Self {
        let mut s = Self::new();
        for id in iter {
            s.insert(id);
        }
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `iter_from` reads what a filtered full iteration reads, from every
    /// kind of container (arrays, bitmaps, runs) and across parts, starting
    /// inside, between and past containers and words.
    #[test]
    fn iter_from_is_the_ids_at_or_above_the_start() {
        let mut ids: Vec<u64> = Vec::new();
        ids.extend((0..50u64).map(|i| i * 3)); // a sparse array
        ids.extend((70_000..80_000u64).filter(|i| i % 2 == 0)); // a bitmap
        ids.extend(200_000..203_000u64); // a run, once optimized
        ids.extend([(5u64 << 32) | 1, (5u64 << 32) | 65_600, (9u64 << 32) | 64]);
        let mut set: DocSet64 = ids.iter().copied().collect();
        for part in set.parts.values_mut() {
            part.optimize_runs();
        }
        let kinds: Vec<&str> = set.parts[&0]
            .containers()
            .iter()
            .map(|(_, c)| match c {
                Container::Array(_) => "array",
                Container::Bitmap { .. } => "bitmap",
                Container::Run(_) => "run",
            })
            .collect();
        assert!(["array", "bitmap", "run"].iter().all(|k| kinds.contains(k)), "{kinds:?}");
        for from in [0, 1, 2, 3, 148, 149, 150, 69_999, 70_001, 70_063, 70_064, 79_999, 80_000, 201_000, 202_999, 203_000, 5u64 << 32, (5u64 << 32) | 2, (5u64 << 32) | 65_600, (6u64 << 32), u64::MAX] {
            let want: Vec<u64> = ids.iter().copied().filter(|&d| d >= from).collect();
            assert_eq!(set.iter_from(from).collect::<Vec<_>>(), want, "from {from}");
        }
    }
}
