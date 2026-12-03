//! Bounded cache of decoded segment data blocks.
//!
//! A point read of a flushed row otherwise LZ4-decompresses and decodes its
//! whole data block every time. Segments are immutable and their ids unique
//! within one storage root, so a decoded block is cached under `(segment id,
//! block offset)` for as long as the byte budget allows, least recently used
//! out first. One cache is shared by every read path of an engine: footers
//! the engine keeps carry a [`BlockCacheRef`] to it, and
//! [`crate::segment::SegmentReader`] reads blocks through that reference.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use crate::segment::DocRow;

/// Default budget, in decompressed block bytes (decoded rows take about 1.5
/// to 2 times that in memory). 32 MiB holds about 30,000 rows of 1 KB:
/// a working set of that size reads in microseconds after its first read.
pub const DEFAULT_BLOCK_CACHE_BYTES: usize = 32 << 20;

/// Decoded rows of one data block, sorted by key.
pub type CachedBlock = Arc<Vec<DocRow>>;

type Key = (Arc<str>, u64);

#[derive(Debug, Default)]
struct Inner {
    entries: HashMap<Key, (CachedBlock, usize, u64)>,
    /// Use tick -> key, oldest first.
    order: BTreeMap<u64, Key>,
    tick: u64,
    bytes: usize,
    budget: usize,
}

impl Inner {
    fn evict_to(&mut self, budget: usize) {
        while self.bytes > budget {
            let Some((_, key)) = self.order.pop_first() else {
                break;
            };
            if let Some((_, size, _)) = self.entries.remove(&key) {
                self.bytes -= size;
            }
        }
    }
}

/// See the module docs. Thread-safe (the native engine is shared across
/// threads); on WASM the lock is never contended.
#[derive(Debug)]
pub struct BlockCache {
    inner: Mutex<Inner>,
}

impl Default for BlockCache {
    fn default() -> Self {
        Self::new(DEFAULT_BLOCK_CACHE_BYTES)
    }
}

impl BlockCache {
    pub fn new(budget: usize) -> Self {
        Self {
            inner: Mutex::new(Inner {
                budget,
                ..Inner::default()
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get(&self, segment: &Arc<str>, offset: u64) -> Option<CachedBlock> {
        let mut inner = self.lock();
        inner.tick += 1;
        let tick = inner.tick;
        let key = (segment.clone(), offset);
        let (block, old_tick) = match inner.entries.get_mut(&key) {
            Some((block, _, used)) => {
                let old = std::mem::replace(used, tick);
                (block.clone(), old)
            }
            None => return None,
        };
        inner.order.remove(&old_tick);
        inner.order.insert(tick, key);
        Some(block)
    }

    /// Cache `block` (`size` decompressed bytes) unless it alone exceeds
    /// the budget.
    pub fn insert(&self, segment: &Arc<str>, offset: u64, block: CachedBlock, size: usize) {
        let mut inner = self.lock();
        if size > inner.budget {
            return;
        }
        inner.tick += 1;
        let tick = inner.tick;
        let key = (segment.clone(), offset);
        if let Some((_, old_size, old_tick)) =
            inner.entries.insert(key.clone(), (block, size, tick))
        {
            inner.bytes -= old_size;
            inner.order.remove(&old_tick);
        }
        inner.order.insert(tick, key);
        inner.bytes += size;
        let budget = inner.budget;
        inner.evict_to(budget);
    }

    /// Drop every block of `segment` (it left the manifest).
    pub fn forget_segment(&self, segment: &str) {
        let mut inner = self.lock();
        let gone: Vec<(Key, usize, u64)> = inner
            .entries
            .iter()
            .filter(|((s, _), _)| &**s == segment)
            .map(|(k, (_, size, tick))| (k.clone(), *size, *tick))
            .collect();
        for (key, size, tick) in gone {
            inner.entries.remove(&key);
            inner.order.remove(&tick);
            inner.bytes -= size;
        }
    }

    /// [`Self::forget_segment`], at most `max` blocks at a time (a decoded
    /// block holds many rows to free); `true` once none is left.
    pub fn forget_segment_some(&self, segment: &str, max: usize) -> bool {
        let mut inner = self.lock();
        let gone: Vec<(Key, u64)> = inner
            .entries
            .iter()
            .filter(|((s, _), _)| &**s == segment)
            .map(|(k, (_, _, tick))| (k.clone(), *tick))
            .take(max.saturating_add(1))
            .collect();
        let done = gone.len() <= max;
        for (key, tick) in gone.into_iter().take(max) {
            if let Some((_, size, _)) = inner.entries.remove(&key) {
                inner.bytes -= size;
            }
            inner.order.remove(&tick);
        }
        done
    }

    pub fn clear(&self) {
        let mut inner = self.lock();
        let budget = inner.budget;
        *inner = Inner {
            budget,
            ..Inner::default()
        };
    }

    /// Change the budget, evicting down to it at once. 0 disables caching.
    pub fn set_budget(&self, budget: usize) {
        let mut inner = self.lock();
        inner.budget = budget;
        inner.evict_to(budget);
    }

    /// Decompressed bytes currently cached.
    pub fn bytes(&self) -> usize {
        self.lock().bytes
    }
}

/// A footer's link to its engine's [`BlockCache`] and its own segment id.
/// Footers read outside an engine have none and read blocks uncached.
/// Ignored by equality and serialization.
#[derive(Debug, Clone, Default)]
pub struct BlockCacheRef(pub(crate) Option<(Arc<BlockCache>, Arc<str>)>);

impl BlockCacheRef {
    pub fn new(cache: Arc<BlockCache>, segment_id: &str) -> Self {
        Self(Some((cache, Arc::from(segment_id))))
    }
}

impl PartialEq for BlockCacheRef {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for BlockCacheRef {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_least_recently_used_within_budget() {
        let c = BlockCache::new(100);
        let s: Arc<str> = Arc::from("seg");
        let block = || Arc::new(Vec::new());
        c.insert(&s, 0, block(), 40);
        c.insert(&s, 1, block(), 40);
        assert!(c.get(&s, 0).is_some()); // 0 is now newer than 1
        c.insert(&s, 2, block(), 40);
        assert!(c.get(&s, 1).is_none());
        assert!(c.get(&s, 0).is_some() && c.get(&s, 2).is_some());
        assert_eq!(c.bytes(), 80);
        c.insert(&s, 3, block(), 500);
        assert!(c.get(&s, 3).is_none(), "larger than the budget");
        c.forget_segment("seg");
        assert_eq!(c.bytes(), 0);
        c.insert(&s, 0, block(), 40);
        c.set_budget(0);
        assert_eq!(c.bytes(), 0);
    }
}
