use crate::codec::{BinReader, BinWriter};
use crate::error::{Error, Result};

/// Number of low document ID bits addressed within one container (16 bits = 65,536 docs).
/// Matches Postindex's `docset.CONTAINER_BITS`.
pub const CONTAINER_BITS: u32 = 16;

/// Number of 64-bit words in a bitmap container (`65536 / 64 = 1024`, 8 KiB).
/// Matches Postindex's `docset.BITMAP_WORDS`.
pub const BITMAP_WORDS: usize = 1024;

/// Maximum entries retained in a sorted `u16` array container before promoting to
/// a bitmap (`4096 * 2 B = 8 KiB`, equal to the bitmap footprint).
/// Matches Postindex's `docset.ARRAY_CONTAINER_LIMIT`.
pub const ARRAY_CONTAINER_LIMIT: usize = 4096;

/// One 16-bit chunk of a Roaring-style `DocSet`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Container {
    /// Sorted, deduplicated low 16-bit doc IDs (`len <= ARRAY_CONTAINER_LIMIT`).
    Array(Vec<u16>),
    /// Dense 65,536-bit bitset (`BITMAP_WORDS * 8 = 8 KiB`) with cached cardinality.
    Bitmap {
        words: Box<[u64; BITMAP_WORDS]>,
        cardinality: u32,
    },
    /// Sorted, disjoint, non-adjacent inclusive runs `(start, end)`.
    Run(Vec<(u16, u16)>),
}

impl Container {
    pub fn empty() -> Self {
        Container::Array(Vec::new())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        match self {
            Container::Array(a) => a.len(),
            Container::Bitmap { cardinality, .. } => *cardinality as usize,
            Container::Run(runs) => runs.iter().map(|(s, e)| (*e as usize) - (*s as usize) + 1).sum(),
        }
    }

    pub fn contains(&self, low: u16) -> bool {
        match self {
            Container::Array(a) => a.binary_search(&low).is_ok(),
            Container::Bitmap { words, .. } => {
                let w = (low >> 6) as usize;
                let bit = 1u64 << (low & 63);
                (words[w] & bit) != 0
            }
            Container::Run(runs) => {
                let idx = runs.partition_point(|(_, e)| *e < low);
                idx < runs.len() && low >= runs[idx].0 && low <= runs[idx].1
            }
        }
    }

    pub fn insert(&mut self, low: u16) -> bool {
        match self {
            Container::Array(a) => match a.binary_search(&low) {
                Ok(_) => false,
                Err(pos) => {
                    a.insert(pos, low);
                    if a.len() > ARRAY_CONTAINER_LIMIT {
                        *self = Self::array_to_bitmap(a);
                    }
                    true
                }
            },
            Container::Bitmap { words, cardinality } => {
                let w = (low >> 6) as usize;
                let bit = 1u64 << (low & 63);
                if (words[w] & bit) != 0 {
                    false
                } else {
                    words[w] |= bit;
                    *cardinality += 1;
                    true
                }
            }
            Container::Run(runs) => {
                let idx = runs.partition_point(|(_, e)| *e < low);
                if idx < runs.len() && low >= runs[idx].0 && low <= runs[idx].1 {
                    return false;
                }
                let merge_left = idx > 0 && runs[idx - 1].1.checked_add(1) == Some(low);
                let merge_right = idx < runs.len() && low.checked_add(1) == Some(runs[idx].0);
                match (merge_left, merge_right) {
                    (true, true) => {
                        let new_end = runs[idx].1;
                        runs[idx - 1].1 = new_end;
                        runs.remove(idx);
                    }
                    (true, false) => {
                        runs[idx - 1].1 = low;
                    }
                    (false, true) => {
                        runs[idx].0 = low;
                    }
                    (false, false) => {
                        runs.insert(idx, (low, low));
                    }
                }
                true
            }
        }
    }

    pub fn remove(&mut self, low: u16) -> bool {
        match self {
            Container::Array(a) => match a.binary_search(&low) {
                Ok(pos) => {
                    a.remove(pos);
                    true
                }
                Err(_) => false,
            },
            Container::Bitmap { words, cardinality } => {
                let w = (low >> 6) as usize;
                let bit = 1u64 << (low & 63);
                if (words[w] & bit) == 0 {
                    false
                } else {
                    words[w] &= !bit;
                    *cardinality -= 1;
                    if (*cardinality as usize) <= ARRAY_CONTAINER_LIMIT {
                        *self = Self::bitmap_to_array(words, *cardinality as usize);
                    }
                    true
                }
            }
            Container::Run(runs) => {
                let idx = runs.partition_point(|(_, e)| *e < low);
                if idx >= runs.len() || low < runs[idx].0 || low > runs[idx].1 {
                    return false;
                }
                let (s, e) = runs[idx];
                if s == e {
                    runs.remove(idx);
                } else if low == s {
                    runs[idx].0 = s + 1;
                } else if low == e {
                    runs[idx].1 = e - 1;
                } else {
                    runs[idx].1 = low - 1;
                    runs.insert(idx + 1, (low + 1, e));
                }
                true
            }
        }
    }

    /// Compress this container into `Run` representation if run encoding uses fewer
    /// bytes than its current `Array` or `Bitmap` representation.
    pub fn optimize_runs(&mut self) {
        let current_bytes = match self {
            Container::Array(a) => a.len() * 2,
            Container::Bitmap { .. } => BITMAP_WORDS * 8,
            Container::Run(_) => return,
        };
        let mut runs: Vec<(u16, u16)> = Vec::new();
        for v in self.iter_low() {
            if let Some(last) = runs.last_mut() {
                if last.1.checked_add(1) == Some(v) {
                    last.1 = v;
                    continue;
                }
            }
            runs.push((v, v));
        }
        if runs.len() * 4 < current_bytes {
            *self = Container::Run(runs);
        }
    }

    pub fn intersect(&self, other: &Self) -> Self {
        match (self, other) {
            (Container::Array(a), Container::Array(b)) => {
                let mut out = Vec::with_capacity(a.len().min(b.len()));
                let (mut i, mut j) = (0, 0);
                while i < a.len() && j < b.len() {
                    match a[i].cmp(&b[j]) {
                        std::cmp::Ordering::Less => i += 1,
                        std::cmp::Ordering::Greater => j += 1,
                        std::cmp::Ordering::Equal => {
                            out.push(a[i]);
                            i += 1;
                            j += 1;
                        }
                    }
                }
                Container::Array(out)
            }
            (Container::Bitmap { words: wa, .. }, Container::Bitmap { words: wb, .. }) => {
                let mut out = Box::new([0u64; BITMAP_WORDS]);
                let mut card = 0u32;
                for k in 0..BITMAP_WORDS {
                    let w = wa[k] & wb[k];
                    out[k] = w;
                    card += w.count_ones();
                }
                Self::from_bitmap_words(out, card)
            }
            (Container::Array(a), Container::Bitmap { .. }) => {
                let out: Vec<u16> = a.iter().copied().filter(|&v| other.contains(v)).collect();
                Container::Array(out)
            }
            (Container::Bitmap { .. }, Container::Array(b)) => {
                let out: Vec<u16> = b.iter().copied().filter(|&v| self.contains(v)).collect();
                Container::Array(out)
            }
            (Container::Run(ra), Container::Run(rb)) => {
                let mut out = Vec::new();
                let (mut i, mut j) = (0, 0);
                while i < ra.len() && j < rb.len() {
                    let s = ra[i].0.max(rb[j].0);
                    let e = ra[i].1.min(rb[j].1);
                    if s <= e {
                        out.push((s, e));
                    }
                    if ra[i].1 < rb[j].1 {
                        i += 1;
                    } else {
                        j += 1;
                    }
                }
                Self::normalize_runs(out)
            }
            (a, b) => {
                let (small, large) = if a.len() <= b.len() { (a, b) } else { (b, a) };
                let mut res = Container::empty();
                for v in small.iter_low() {
                    if large.contains(v) {
                        res.insert(v);
                    }
                }
                res
            }
        }
    }

    pub fn union(&self, other: &Self) -> Self {
        match (self, other) {
            (Container::Bitmap { words: wa, .. }, Container::Bitmap { words: wb, .. }) => {
                let mut out = Box::new([0u64; BITMAP_WORDS]);
                let mut card = 0u32;
                for k in 0..BITMAP_WORDS {
                    let w = wa[k] | wb[k];
                    out[k] = w;
                    card += w.count_ones();
                }
                Self::from_bitmap_words(out, card)
            }
            (Container::Array(a), Container::Array(b)) => {
                let mut out = Vec::with_capacity(a.len() + b.len());
                let (mut i, mut j) = (0, 0);
                while i < a.len() && j < b.len() {
                    match a[i].cmp(&b[j]) {
                        std::cmp::Ordering::Less => {
                            out.push(a[i]);
                            i += 1;
                        }
                        std::cmp::Ordering::Greater => {
                            out.push(b[j]);
                            j += 1;
                        }
                        std::cmp::Ordering::Equal => {
                            out.push(a[i]);
                            i += 1;
                            j += 1;
                        }
                    }
                }
                out.extend_from_slice(&a[i..]);
                out.extend_from_slice(&b[j..]);
                if out.len() > ARRAY_CONTAINER_LIMIT {
                    Self::array_to_bitmap(&out)
                } else {
                    Container::Array(out)
                }
            }
            (a, b) => {
                let mut out = a.to_bitmap_words();
                let wb = b.to_bitmap_words();
                let mut card = 0u32;
                for k in 0..BITMAP_WORDS {
                    out[k] |= wb[k];
                    card += out[k].count_ones();
                }
                Self::from_bitmap_words(out, card)
            }
        }
    }

    /// `*self = self.union(other)`, in place where the result stays a
    /// bitmap or `other` is a few values added to an array.
    pub fn union_with(&mut self, other: &Self) {
        if let Container::Bitmap { words, cardinality } = self {
            if let Container::Bitmap { words: wb, .. } = other {
                let mut card = 0u32;
                for (a, b) in words.iter_mut().zip(wb.iter()) {
                    *a |= b;
                    card += a.count_ones();
                }
                *cardinality = card;
                return;
            }
            let mut set = |v: u16| {
                let (w, bit) = ((v >> 6) as usize, 1u64 << (v & 63));
                if words[w] & bit == 0 {
                    words[w] |= bit;
                    *cardinality += 1;
                }
            };
            match other {
                Container::Array(b) => b.iter().for_each(|&v| set(v)),
                Container::Run(runs) => runs.iter().for_each(|&(s, e)| (s..=e).for_each(&mut set)),
                Container::Bitmap { .. } => unreachable!("handled above"),
            }
            return;
        }
        if matches!(self, Container::Array(_)) {
            if let Container::Array(b) = other {
                if b.len() <= 64 {
                    for &v in b {
                        self.insert(v);
                    }
                    return;
                }
            }
        }
        *self = self.union(other);
    }

    /// `self.intersect(other).len()`, without building the intersection
    /// unless both are runs.
    pub fn intersect_len(&self, other: &Self) -> usize {
        match (self, other) {
            (Container::Array(a), Container::Array(b)) => {
                let (mut i, mut j, mut n) = (0, 0, 0);
                while i < a.len() && j < b.len() {
                    match a[i].cmp(&b[j]) {
                        std::cmp::Ordering::Less => i += 1,
                        std::cmp::Ordering::Greater => j += 1,
                        std::cmp::Ordering::Equal => {
                            n += 1;
                            i += 1;
                            j += 1;
                        }
                    }
                }
                n
            }
            (Container::Bitmap { words: wa, .. }, Container::Bitmap { words: wb, .. }) => {
                wa.iter().zip(wb.iter()).map(|(a, b)| (a & b).count_ones() as usize).sum()
            }
            (Container::Array(a), c) | (c, Container::Array(a)) => {
                a.iter().filter(|&&v| c.contains(v)).count()
            }
            (Container::Bitmap { .. }, Container::Run(runs)) | (Container::Run(runs), Container::Bitmap { .. }) => {
                let bitmap = if matches!(self, Container::Bitmap { .. }) { self } else { other };
                runs.iter().map(|&(s, e)| (s..=e).filter(|&v| bitmap.contains(v)).count()).sum()
            }
            _ => self.intersect(other).len(),
        }
    }

    pub fn difference(&self, other: &Self) -> Self {
        match (self, other) {
            (Container::Array(a), _) => {
                let out: Vec<u16> = a.iter().copied().filter(|&v| !other.contains(v)).collect();
                Container::Array(out)
            }
            (Container::Bitmap { words: wa, .. }, Container::Bitmap { words: wb, .. }) => {
                let mut out = Box::new([0u64; BITMAP_WORDS]);
                let mut card = 0u32;
                for k in 0..BITMAP_WORDS {
                    let w = wa[k] & !wb[k];
                    out[k] = w;
                    card += w.count_ones();
                }
                Self::from_bitmap_words(out, card)
            }
            (a, b) => {
                let mut out = a.to_bitmap_words();
                let wb = b.to_bitmap_words();
                let mut card = 0u32;
                for k in 0..BITMAP_WORDS {
                    out[k] &= !wb[k];
                    card += out[k].count_ones();
                }
                Self::from_bitmap_words(out, card)
            }
        }
    }

    /// Values at or above `from`, ascending, without copying the container.
    pub fn iter_from(&self, from: u16) -> Box<dyn Iterator<Item = u16> + '_> {
        match self {
            Container::Array(a) => Box::new(a[a.partition_point(|&v| v < from)..].iter().copied()),
            Container::Bitmap { words, .. } => {
                let first = (from >> 6) as usize;
                let mask = u64::MAX << (from & 63);
                Box::new(words[first..].iter().enumerate().flat_map(move |(i, &word)| {
                    let mut w = if i == 0 { word & mask } else { word };
                    let base = ((first + i) as u16) << 6;
                    std::iter::from_fn(move || {
                        (w != 0).then(|| {
                            let tz = w.trailing_zeros() as u16;
                            w &= w - 1;
                            base + tz
                        })
                    })
                }))
            }
            Container::Run(runs) => {
                let start = runs.partition_point(|&(_, e)| e < from);
                Box::new(runs[start..].iter().flat_map(move |&(s, e)| s.max(from)..=e))
            }
        }
    }

    pub fn iter_low(&self) -> Vec<u16> {
        match self {
            Container::Array(a) => a.clone(),
            Container::Bitmap { words, cardinality } => {
                let mut out = Vec::with_capacity(*cardinality as usize);
                for (wi, &word) in words.iter().enumerate() {
                    let mut w = word;
                    let base = (wi as u16) << 6;
                    while w != 0 {
                        let tz = w.trailing_zeros() as u16;
                        out.push(base + tz);
                        w &= w - 1;
                    }
                }
                out
            }
            Container::Run(runs) => {
                let mut out = Vec::with_capacity(self.len());
                for &(s, e) in runs {
                    for v in s..=e {
                        out.push(v);
                    }
                }
                out
            }
        }
    }

    fn array_to_bitmap(a: &[u16]) -> Self {
        let mut words = Box::new([0u64; BITMAP_WORDS]);
        for &v in a {
            words[(v >> 6) as usize] |= 1u64 << (v & 63);
        }
        Container::Bitmap {
            words,
            cardinality: a.len() as u32,
        }
    }

    fn bitmap_to_array(words: &[u64; BITMAP_WORDS], cap: usize) -> Self {
        let mut out = Vec::with_capacity(cap);
        for (wi, &word) in words.iter().enumerate() {
            let mut w = word;
            let base = (wi as u16) << 6;
            while w != 0 {
                let tz = w.trailing_zeros() as u16;
                out.push(base + tz);
                w &= w - 1;
            }
        }
        Container::Array(out)
    }

    fn from_bitmap_words(words: Box<[u64; BITMAP_WORDS]>, cardinality: u32) -> Self {
        if (cardinality as usize) <= ARRAY_CONTAINER_LIMIT {
            Self::bitmap_to_array(&words, cardinality as usize)
        } else {
            Container::Bitmap { words, cardinality }
        }
    }

    fn to_bitmap_words(&self) -> Box<[u64; BITMAP_WORDS]> {
        match self {
            Container::Bitmap { words, .. } => words.clone(),
            Container::Array(a) => {
                let mut words = Box::new([0u64; BITMAP_WORDS]);
                for &v in a {
                    words[(v >> 6) as usize] |= 1u64 << (v & 63);
                }
                words
            }
            Container::Run(runs) => {
                let mut words = Box::new([0u64; BITMAP_WORDS]);
                for &(s, e) in runs {
                    for v in s..=e {
                        words[(v >> 6) as usize] |= 1u64 << (v & 63);
                    }
                }
                words
            }
        }
    }

    fn normalize_runs(runs: Vec<(u16, u16)>) -> Self {
        let card: usize = runs.iter().map(|(s, e)| (*e as usize) - (*s as usize) + 1).sum();
        if card == 0 {
            return Container::empty();
        }
        if runs.len() * 4 < card * 2 {
            Container::Run(runs)
        } else if card <= ARRAY_CONTAINER_LIMIT {
            let mut out = Vec::with_capacity(card);
            for (s, e) in runs {
                for v in s..=e {
                    out.push(v);
                }
            }
            Container::Array(out)
        } else {
            let mut words = Box::new([0u64; BITMAP_WORDS]);
            for (s, e) in runs {
                for v in s..=e {
                    words[(v >> 6) as usize] |= 1u64 << (v & 63);
                }
            }
            Container::Bitmap {
                words,
                cardinality: card as u32,
            }
        }
    }
}

/// Roaring-style hybrid compressed 32-bit document ID set (`Array` / `Bitmap` / `Run`),
/// inspired by Postindex's `crates/postindex-core/src/docset`.
///
/// The containers are a vector sorted by key, not a map: most sets of an
/// in-memory layer's postings hold one row (a unique key such as an id or a
/// sort order), and a map's node took about 400 bytes for it (RFC 0004
/// section 10.10).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DocSet {
    containers: Vec<(u16, Container)>,
}

impl DocSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.containers.is_empty()
    }

    pub fn len(&self) -> usize {
        self.containers.iter().map(|(_, c)| c.len()).sum()
    }

    pub fn container_count(&self) -> usize {
        self.containers.len()
    }

    fn find(&self, hi: u16) -> std::result::Result<usize, usize> {
        self.containers.binary_search_by_key(&hi, |(k, _)| *k)
    }

    pub fn insert(&mut self, doc_id: u32) -> bool {
        let hi = (doc_id >> CONTAINER_BITS) as u16;
        let lo = doc_id as u16;
        match self.find(hi) {
            Ok(i) => self.containers[i].1.insert(lo),
            Err(i) => {
                let mut c = Container::empty();
                c.insert(lo);
                self.containers.insert(i, (hi, c));
                true
            }
        }
    }

    pub fn remove(&mut self, doc_id: u32) -> bool {
        let hi = (doc_id >> CONTAINER_BITS) as u16;
        let lo = doc_id as u16;
        let Ok(i) = self.find(hi) else {
            return false;
        };
        let removed = self.containers[i].1.remove(lo);
        if self.containers[i].1.is_empty() {
            self.containers.remove(i);
        }
        removed
    }

    pub fn contains(&self, doc_id: u32) -> bool {
        let hi = (doc_id >> CONTAINER_BITS) as u16;
        let lo = doc_id as u16;
        self.find(hi).is_ok_and(|i| self.containers[i].1.contains(lo))
    }

    pub fn optimize_runs(&mut self) {
        for (_, c) in &mut self.containers {
            c.optimize_runs();
        }
    }

    pub fn intersect(&self, other: &Self) -> Self {
        let (small, large) = if self.containers.len() <= other.containers.len() {
            (self, other)
        } else {
            (other, self)
        };
        let mut out = Vec::new();
        for (hi, c_a) in &small.containers {
            if let Some(c_b) = large.container(*hi) {
                let merged = c_a.intersect(c_b);
                if !merged.is_empty() {
                    out.push((*hi, merged));
                }
            }
        }
        Self { containers: out }
    }

    pub fn union(&self, other: &Self) -> Self {
        let (a, b) = (&self.containers, &other.containers);
        let mut out = Vec::with_capacity(a.len().max(b.len()));
        let (mut i, mut j) = (0, 0);
        while i < a.len() && j < b.len() {
            match a[i].0.cmp(&b[j].0) {
                std::cmp::Ordering::Less => {
                    out.push(a[i].clone());
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    out.push(b[j].clone());
                    j += 1;
                }
                std::cmp::Ordering::Equal => {
                    out.push((a[i].0, a[i].1.union(&b[j].1)));
                    i += 1;
                    j += 1;
                }
            }
        }
        out.extend_from_slice(&a[i..]);
        out.extend_from_slice(&b[j..]);
        Self { containers: out }
    }

    /// `*self = self.union(other)` without copying `self`.
    pub fn union_with(&mut self, other: &Self) {
        for (hi, c) in &other.containers {
            match self.find(*hi) {
                Ok(i) => self.containers[i].1.union_with(c),
                Err(i) => self.containers.insert(i, (*hi, c.clone())),
            }
        }
    }

    /// `self.intersect(other).len()` without building the intersection.
    pub fn intersect_len(&self, other: &Self) -> usize {
        let (small, large) = if self.containers.len() <= other.containers.len() {
            (self, other)
        } else {
            (other, self)
        };
        small
            .containers
            .iter()
            .filter_map(|(hi, a)| large.container(*hi).map(|b| a.intersect_len(b)))
            .sum()
    }

    pub fn difference(&self, other: &Self) -> Self {
        let mut out = Vec::with_capacity(self.containers.len());
        for (hi, c_a) in &self.containers {
            match other.container(*hi) {
                None => out.push((*hi, c_a.clone())),
                Some(c_b) => {
                    let diff = c_a.difference(c_b);
                    if !diff.is_empty() {
                        out.push((*hi, diff));
                    }
                }
            }
        }
        Self { containers: out }
    }

    /// Ids at or above `from`, ascending, without copying the set.
    pub fn iter_from(&self, from: u32) -> impl Iterator<Item = u32> + '_ {
        let key = (from >> CONTAINER_BITS) as u16;
        let start = self.containers.partition_point(|(k, _)| *k < key);
        self.containers[start..].iter().flat_map(move |(hi, c)| {
            let low = if *hi == key { from as u16 } else { 0 };
            let base = (*hi as u32) << CONTAINER_BITS;
            c.iter_from(low).map(move |lo| base | lo as u32)
        })
    }

    pub fn to_vec(&self) -> Vec<u32> {
        let mut out = Vec::with_capacity(self.len());
        for (hi, c) in &self.containers {
            let base = (*hi as u32) << CONTAINER_BITS;
            for lo in c.iter_low() {
                out.push(base | (lo as u32));
            }
        }
        out
    }

    /// The containers, ascending by key (inspection and tests).
    pub fn containers(&self) -> &[(u16, Container)] {
        &self.containers
    }

    /// The container of key `hi`.
    pub fn container(&self, hi: u16) -> Option<&Container> {
        self.find(hi).ok().map(|i| &self.containers[i].1)
    }

    /// Compact little-endian binary encoding:
    ///
    /// ```text
    /// u32 container_count
    /// per container (ascending key): u16 key, u8 kind, payload
    ///   kind 0 Array:  u32 len, len × u16 (strictly ascending)
    ///   kind 1 Bitmap: 1024 × u64 words (cardinality > ARRAY_CONTAINER_LIMIT)
    ///   kind 2 Run:    u32 runs, runs × (u16 start, u16 end)
    /// ```
    pub fn encode(&self, w: &mut BinWriter) {
        w.write_u32(self.containers.len() as u32);
        for (key, container) in &self.containers {
            let key = *key;
            w.write_u16(key);
            match container {
                Container::Array(values) => {
                    w.write_u8(DOCSET_ARRAY);
                    w.write_u32(values.len() as u32);
                    for v in values {
                        w.write_u16(*v);
                    }
                }
                Container::Bitmap { words, .. } => {
                    w.write_u8(DOCSET_BITMAP);
                    for word in words.iter() {
                        w.write_u64(*word);
                    }
                }
                Container::Run(runs) => {
                    w.write_u8(DOCSET_RUN);
                    w.write_u32(runs.len() as u32);
                    for (start, end) in runs {
                        w.write_u16(*start);
                        w.write_u16(*end);
                    }
                }
            }
        }
    }

    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut w = BinWriter::new();
        self.encode(&mut w);
        w.into_bytes()
    }

    /// Decode [`DocSet::encode`] output, rejecting any input that does not
    /// describe a canonical `DocSet` (unsorted or duplicate keys and values,
    /// empty or oversized arrays, sparse bitmaps, overlapping or adjacent runs,
    /// truncated payloads, unknown kinds).
    pub fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        // Smallest container: key + kind + count + one u16.
        let (count, cap) = r.read_count(9, "docset containers")?;
        let mut containers = Vec::with_capacity(cap);
        let mut prev_key: Option<u16> = None;
        for _ in 0..count {
            let key = r.read_u16()?;
            if prev_key.is_some_and(|p| key <= p) {
                return Err(corrupt_docset("container keys not strictly ascending"));
            }
            prev_key = Some(key);
            let container = match r.read_u8()? {
                DOCSET_ARRAY => {
                    let (len, cap) = r.read_count(2, "docset array")?;
                    if len == 0 || len > ARRAY_CONTAINER_LIMIT {
                        return Err(corrupt_docset("array container length out of range"));
                    }
                    let mut values = Vec::with_capacity(cap);
                    for _ in 0..len {
                        let v = r.read_u16()?;
                        if values.last().is_some_and(|&last| v <= last) {
                            return Err(corrupt_docset("array values not strictly ascending"));
                        }
                        values.push(v);
                    }
                    Container::Array(values)
                }
                DOCSET_BITMAP => {
                    let mut words = Box::new([0u64; BITMAP_WORDS]);
                    let mut cardinality = 0u32;
                    for word in words.iter_mut() {
                        *word = r.read_u64()?;
                        cardinality += word.count_ones();
                    }
                    if cardinality as usize <= ARRAY_CONTAINER_LIMIT {
                        return Err(corrupt_docset("bitmap container too sparse"));
                    }
                    Container::Bitmap { words, cardinality }
                }
                DOCSET_RUN => {
                    let (len, cap) = r.read_count(4, "docset runs")?;
                    if len == 0 {
                        return Err(corrupt_docset("empty run container"));
                    }
                    let mut runs: Vec<(u16, u16)> = Vec::with_capacity(cap);
                    for _ in 0..len {
                        let (start, end) = (r.read_u16()?, r.read_u16()?);
                        let disjoint = runs.last().is_none_or(|&(_, prev_end)| {
                            u32::from(start) > u32::from(prev_end) + 1
                        });
                        if start > end || !disjoint {
                            return Err(corrupt_docset("runs unsorted, overlapping, or adjacent"));
                        }
                        runs.push((start, end));
                    }
                    Container::Run(runs)
                }
                tag => {
                    return Err(Error::InvalidTag {
                        context: "docset container",
                        tag,
                    })
                }
            };
            containers.push((key, container));
        }
        Ok(Self { containers })
    }

    /// Decode a standalone buffer, requiring it to be consumed exactly.
    pub fn decode_from_slice(bytes: &[u8]) -> Result<Self> {
        let mut r = BinReader::new(bytes);
        let set = Self::decode(&mut r)?;
        if r.remaining() != 0 {
            return Err(corrupt_docset("trailing bytes"));
        }
        Ok(set)
    }
}

const DOCSET_ARRAY: u8 = 0;
const DOCSET_BITMAP: u8 = 1;
const DOCSET_RUN: u8 = 2;

fn corrupt_docset(reason: &str) -> Error {
    Error::CorruptSegment(format!("corrupt docset: {reason}"))
}

impl FromIterator<u32> for DocSet {
    fn from_iter<T: IntoIterator<Item = u32>>(iter: T) -> Self {
        let mut set = DocSet::new();
        for id in iter {
            set.insert(id);
        }
        set
    }
}
