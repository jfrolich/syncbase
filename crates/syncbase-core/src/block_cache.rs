//! Bounded cache of decoded segment data blocks.
//!
//! A point read of a flushed row otherwise LZ4-decompresses and decodes its
//! whole data block every time. Segments are immutable and their ids unique
//! within one storage root, so a decoded block is cached under `(segment id,
//! block offset)` for as long as the byte budget allows, least recently used
//! out first. One cache is shared by every read path of an engine: footers
//! the engine keeps carry a [`BlockCacheRef`] to it, and
//! [`crate::segment::SegmentReader`] reads blocks through that reference.
//!
//! Every read names its [`CacheRole`]. Foreground roles use the cache in
//! full. Background roles (compaction, garbage collection) read each block
//! once, in key order: they are served the blocks that are cached, but never
//! mark one used, insert one or evict one, so a scan of a whole segment
//! leaves the working set of the foreground as it found it.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use crate::segment::BlockRow;

/// Default budget, in decompressed block bytes (a cached row keeps its state
/// in the row codec, so a block takes about its decompressed size plus its
/// keys). 32 MiB holds about 30,000 rows of 1 KB: a working set of that
/// size reads in microseconds after its first read.
pub const DEFAULT_BLOCK_CACHE_BYTES: usize = 32 << 20;

/// Rows of one data block, sorted by key, each state in the row codec
/// (decoded when read; RFC 0004 section 10.11).
pub type CachedBlock = Arc<Vec<BlockRow>>;

type Key = (Arc<str>, u64);

/// Who reads through a cache (the kinds of SlateDB's `TableStoreKind`).
/// The role decides the [`CachePolicy`] of the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheRole {
    /// Foreground reads of the engine that owns the cache: point reads,
    /// range scans and queries.
    Main,
    /// Foreground reads of a read-only handle on storage another process
    /// writes. Same policy as [`CacheRole::Main`].
    Reader,
    /// Compaction, eviction rewrites and every other scan of whole segments.
    Compactor,
    /// Garbage collection. Same policy as [`CacheRole::Compactor`].
    Gc,
}

/// What a read may do to a cache besides being served from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CachePolicy {
    /// A hit marks the entry most recently used.
    pub promote: bool,
    /// A miss is inserted, which can evict other entries.
    pub admit: bool,
}

impl CacheRole {
    pub const ALL: [CacheRole; 4] = [Self::Main, Self::Reader, Self::Compactor, Self::Gc];

    pub const fn policy(self) -> CachePolicy {
        match self {
            Self::Main | Self::Reader => CachePolicy {
                promote: true,
                admit: true,
            },
            Self::Compactor | Self::Gc => CachePolicy {
                promote: false,
                admit: false,
            },
        }
    }
}

/// Counters of the reads of one [`CacheRole`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheRoleStats {
    pub hits: u64,
    pub misses: u64,
    /// Blocks the role put in the cache.
    pub inserts: u64,
}

/// Counters of a [`BlockCache`] since it was created.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BlockCacheStats {
    by_role: [CacheRoleStats; CacheRole::ALL.len()],
    /// Blocks dropped to stay within the budget (not those of a forgotten
    /// segment or a cleared cache).
    pub evictions: u64,
}

impl BlockCacheStats {
    pub fn role(&self, role: CacheRole) -> CacheRoleStats {
        self.by_role[role as usize]
    }
}

#[derive(Debug, Default)]
struct Inner {
    entries: HashMap<Key, (CachedBlock, usize, u64)>,
    /// Use tick -> key, oldest first.
    order: BTreeMap<u64, Key>,
    tick: u64,
    bytes: usize,
    budget: usize,
    stats: BlockCacheStats,
}

impl Inner {
    fn evict_to(&mut self, budget: usize) {
        while self.bytes > budget {
            let Some((_, key)) = self.order.pop_first() else {
                break;
            };
            if let Some((_, size, _)) = self.entries.remove(&key) {
                self.bytes -= size;
                self.stats.evictions += 1;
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

    /// The cached block, marked most recently used only when the policy of
    /// `role` promotes.
    pub fn get(&self, role: CacheRole, segment: &Arc<str>, offset: u64) -> Option<CachedBlock> {
        let promote = role.policy().promote;
        let mut inner = self.lock();
        if promote {
            inner.tick += 1;
        }
        let tick = inner.tick;
        let key = (segment.clone(), offset);
        let found = inner.entries.get_mut(&key).map(|(block, _, used)| {
            let old = *used;
            if promote {
                *used = tick;
            }
            (block.clone(), old)
        });
        let stats = &mut inner.stats.by_role[role as usize];
        let Some((block, old_tick)) = found else {
            stats.misses += 1;
            return None;
        };
        stats.hits += 1;
        if promote {
            inner.order.remove(&old_tick);
            inner.order.insert(tick, key);
        }
        Some(block)
    }

    /// Cache `block` (`size` decompressed bytes) when the policy of `role`
    /// admits it, unless it alone exceeds the budget.
    pub fn insert(
        &self,
        role: CacheRole,
        segment: &Arc<str>,
        offset: u64,
        block: CachedBlock,
        size: usize,
    ) {
        let mut inner = self.lock();
        if !role.policy().admit || size > inner.budget {
            return;
        }
        inner.stats.by_role[role as usize].inserts += 1;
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
        let (budget, stats) = (inner.budget, inner.stats);
        *inner = Inner {
            budget,
            stats,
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

    /// Blocks currently cached.
    pub fn len(&self) -> usize {
        self.lock().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn stats(&self) -> BlockCacheStats {
        self.lock().stats
    }
}

/// A footer's link to its engine's [`BlockCache`] and its own segment id,
/// and the [`CacheRole`] its blocks are read as ([`CacheRole::Main`] unless
/// changed). Footers read outside an engine have no link and read blocks
/// uncached. Ignored by equality and serialization.
#[derive(Debug, Clone)]
pub struct BlockCacheRef {
    link: Option<(Arc<BlockCache>, Arc<str>)>,
    role: CacheRole,
}

impl Default for BlockCacheRef {
    fn default() -> Self {
        Self {
            link: None,
            role: CacheRole::Main,
        }
    }
}

impl BlockCacheRef {
    pub fn new(cache: Arc<BlockCache>, segment_id: &str) -> Self {
        Self {
            link: Some((cache, Arc::from(segment_id))),
            role: CacheRole::Main,
        }
    }

    pub fn role(&self) -> CacheRole {
        self.role
    }

    /// The same link, read as `role`.
    pub fn with_role(mut self, role: CacheRole) -> Self {
        self.role = role;
        self
    }

    /// The same link for a scan of the whole segment: a role that admits
    /// blocks becomes [`CacheRole::Compactor`].
    pub fn for_scan(self) -> Self {
        let role = if self.role.policy().admit {
            CacheRole::Compactor
        } else {
            self.role
        };
        self.with_role(role)
    }

    /// Whether a block read through this link is cached
    /// ([`CachePolicy::admit`]); `false` without a link.
    pub fn admits(&self) -> bool {
        self.link.is_some() && self.role.policy().admit
    }

    /// The cached block at `offset` of this footer's segment, as its role.
    pub fn get(&self, offset: u64) -> Option<CachedBlock> {
        let (cache, segment) = self.link.as_ref()?;
        cache.get(self.role, segment, offset)
    }

    /// Offer a block read at `offset` to the cache, as this footer's role.
    pub fn insert(&self, offset: u64, block: CachedBlock, size: usize) {
        if let Some((cache, segment)) = &self.link {
            cache.insert(self.role, segment, offset, block, size);
        }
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
        const MAIN: CacheRole = CacheRole::Main;
        let c = BlockCache::new(100);
        let s: Arc<str> = Arc::from("seg");
        let block = || Arc::new(Vec::new());
        c.insert(MAIN, &s, 0, block(), 40);
        c.insert(MAIN, &s, 1, block(), 40);
        assert!(c.get(MAIN, &s, 0).is_some()); // 0 is now newer than 1
        c.insert(MAIN, &s, 2, block(), 40);
        assert!(c.get(MAIN, &s, 1).is_none());
        assert!(c.get(MAIN, &s, 0).is_some() && c.get(MAIN, &s, 2).is_some());
        assert_eq!(c.bytes(), 80);
        c.insert(MAIN, &s, 3, block(), 500);
        assert!(c.get(MAIN, &s, 3).is_none(), "larger than the budget");
        c.forget_segment("seg");
        assert_eq!(c.bytes(), 0);
        c.insert(MAIN, &s, 0, block(), 40);
        c.set_budget(0);
        assert_eq!(c.bytes(), 0);
    }

    /// A full cache of three blocks of segment `hot` at offsets 0, 1, 2
    /// (0 the least recently used), inserted as `role`.
    fn three_blocks(role: CacheRole) -> (BlockCache, Arc<str>) {
        let c = BlockCache::new(120);
        let s: Arc<str> = Arc::from("hot");
        for offset in 0..3 {
            c.insert(role, &s, offset, Arc::new(Vec::new()), 40);
        }
        (c, s)
    }

    #[test]
    fn foreground_roles_promote_and_admit() {
        for role in [CacheRole::Main, CacheRole::Reader] {
            let (c, s) = three_blocks(role);
            assert!(c.get(role, &s, 0).is_some()); // 1 is now the oldest
            c.insert(role, &s, 3, Arc::new(Vec::new()), 40);
            assert!(c.get(role, &s, 1).is_none(), "{role:?}");
            assert!(c.get(role, &s, 0).is_some() && c.get(role, &s, 3).is_some());
            let stats = c.stats();
            assert_eq!(stats.evictions, 1);
            assert_eq!(
                stats.role(role),
                CacheRoleStats { hits: 3, misses: 1, inserts: 4 }
            );
        }
    }

    #[test]
    fn background_roles_are_served_hits_but_never_promote_admit_or_evict() {
        for role in [CacheRole::Compactor, CacheRole::Gc] {
            let (c, s) = three_blocks(CacheRole::Main);
            let scanned: Arc<str> = Arc::from("scanned");
            assert!(c.get(role, &s, 0).is_some(), "{role:?}");
            // A scan far larger than the budget.
            for offset in 0..1000 {
                assert!(c.get(role, &scanned, offset).is_none());
                c.insert(role, &scanned, offset, Arc::new(Vec::new()), 40);
            }
            let stats = c.stats();
            assert_eq!(stats.evictions, 0, "{role:?}");
            assert_eq!(
                stats.role(role),
                CacheRoleStats { hits: 1, misses: 1000, inserts: 0 }
            );
            assert_eq!((c.len(), c.bytes()), (3, 120));
            // Block 0 was read by the scan and is still the least recently
            // used: the next foreground insert evicts it, not block 1.
            const MAIN: CacheRole = CacheRole::Main;
            c.insert(MAIN, &s, 3, Arc::new(Vec::new()), 40);
            assert!(c.get(MAIN, &s, 0).is_none(), "{role:?}");
            assert!((1..=3).all(|offset| c.get(MAIN, &s, offset).is_some()));
        }
    }

    #[test]
    fn a_scan_keeps_a_background_role_and_downgrades_a_foreground_one() {
        let cache = Arc::new(BlockCache::new(120));
        let link = BlockCacheRef::new(cache, "seg");
        assert_eq!(link.role(), CacheRole::Main);
        assert_eq!(link.clone().for_scan().role(), CacheRole::Compactor);
        assert_eq!(link.clone().with_role(CacheRole::Reader).for_scan().role(), CacheRole::Compactor);
        assert!(link.admits() && !link.clone().for_scan().admits());
        assert_eq!(link.with_role(CacheRole::Gc).for_scan().role(), CacheRole::Gc);
        let unlinked = BlockCacheRef::default();
        assert!(!unlinked.admits() && unlinked.for_scan().get(0).is_none());
    }
}
