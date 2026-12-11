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

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::segment::BlockRow;

/// Default budget, in decompressed block bytes (a cached row keeps its state
/// in the row codec, so a block takes about its decompressed size plus its
/// keys). 32 MiB holds about 30,000 rows of 1 KB: a working set of that
/// size reads in microseconds after its first read.
pub const DEFAULT_BLOCK_CACHE_BYTES: usize = 32 << 20;

/// Rows of one data block, sorted by key, each state in the row codec
/// (decoded when read; RFC 0004 section 10.11).
pub type CachedBlock = Arc<Vec<BlockRow>>;

/// Most shards a cache splits into (one lock each, so concurrent reads of
/// different blocks rarely wait on each other).
#[cfg(not(target_arch = "wasm32"))]
const MAX_SHARDS: usize = 16;
/// WASM runs one thread: one shard, exact LRU.
#[cfg(target_arch = "wasm32")]
const MAX_SHARDS: usize = 1;

/// Least budget of a shard: a cache below twice this keeps one shard
/// (exact LRU over the whole budget), and a shard always fits many blocks.
const MIN_SHARD_BYTES: usize = 2 << 20;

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

/// FxHash (rustc's): keys are segment ids and offsets this process names,
/// so a fast hash needs no defense against chosen collisions.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct FxHasher(u64);

impl Hasher for FxHasher {
    fn write(&mut self, bytes: &[u8]) {
        let mut chunks = bytes.chunks_exact(8);
        for c in &mut chunks {
            self.write_u64(u64::from_le_bytes(c.try_into().expect("8 bytes")));
        }
        let rest = chunks.remainder();
        if !rest.is_empty() {
            let mut b = [0u8; 8];
            b[..rest.len()].copy_from_slice(rest);
            self.write_u64(u64::from_le_bytes(b) ^ rest.len() as u64);
        }
    }

    fn write_u8(&mut self, i: u8) {
        self.write_u64(u64::from(i));
    }

    fn write_u64(&mut self, i: u64) {
        self.0 = (self.0.rotate_left(5) ^ i).wrapping_mul(0x51_7c_c1_b7_27_22_0a_95);
    }

    fn write_usize(&mut self, i: usize) {
        self.write_u64(i as u64);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

pub(crate) type FxBuild = BuildHasherDefault<FxHasher>;

const NIL: u32 = u32::MAX;

#[derive(Debug)]
struct Entry {
    segment: Arc<str>,
    offset: u64,
    block: CachedBlock,
    size: usize,
    /// Neighbours in the shard's use order (`NIL` at either end).
    newer: u32,
    older: u32,
}

/// One lock's share of the cache: its blocks in an arena, linked from most
/// to least recently used, found by segment and offset without building a
/// key.
#[derive(Debug, Default)]
struct Shard {
    index: HashMap<Arc<str>, HashMap<u64, u32, FxBuild>, FxBuild>,
    slots: Vec<Option<Entry>>,
    free: Vec<u32>,
    newest: u32,
    oldest: u32,
    bytes: usize,
    len: usize,
    budget: usize,
}

impl Shard {
    fn new(budget: usize) -> Self {
        Self {
            newest: NIL,
            oldest: NIL,
            budget,
            ..Self::default()
        }
    }

    fn find(&self, segment: &str, offset: u64) -> Option<u32> {
        self.index.get(segment)?.get(&offset).copied()
    }

    fn entry(&mut self, i: u32) -> &mut Entry {
        self.slots[i as usize].as_mut().expect("a linked slot is occupied")
    }

    fn unlink(&mut self, i: u32) {
        let (newer, older) = {
            let e = self.entry(i);
            (e.newer, e.older)
        };
        match newer {
            NIL => self.newest = older,
            n => self.entry(n).older = older,
        }
        match older {
            NIL => self.oldest = newer,
            o => self.entry(o).newer = newer,
        }
    }

    fn push_newest(&mut self, i: u32) {
        let old_newest = self.newest;
        {
            let e = self.entry(i);
            e.newer = NIL;
            e.older = old_newest;
        }
        match old_newest {
            NIL => self.oldest = i,
            n => self.entry(n).newer = i,
        }
        self.newest = i;
    }

    fn promote(&mut self, i: u32) {
        if self.newest != i {
            self.unlink(i);
            self.push_newest(i);
        }
    }

    /// Add (or replace) a block as the most recently used.
    fn put(&mut self, segment: &Arc<str>, offset: u64, block: CachedBlock, size: usize) {
        if let Some(i) = self.find(segment, offset) {
            let e = self.entry(i);
            let old = std::mem::replace(&mut e.size, size);
            e.block = block;
            self.bytes = self.bytes - old + size;
            self.promote(i);
            return;
        }
        let entry = Entry {
            segment: segment.clone(),
            offset,
            block,
            size,
            newer: NIL,
            older: NIL,
        };
        let i = match self.free.pop() {
            Some(i) => {
                self.slots[i as usize] = Some(entry);
                i
            }
            None => {
                self.slots.push(Some(entry));
                u32::try_from(self.slots.len() - 1).expect("fewer than 2^32 cached blocks")
            }
        };
        match self.index.get_mut(&**segment) {
            Some(m) => m,
            None => self.index.entry(segment.clone()).or_default(),
        }
        .insert(offset, i);
        self.push_newest(i);
        self.bytes += size;
        self.len += 1;
    }

    fn remove(&mut self, i: u32) -> Entry {
        self.unlink(i);
        let e = self.slots[i as usize].take().expect("occupied");
        self.free.push(i);
        if let Some(m) = self.index.get_mut(&*e.segment) {
            m.remove(&e.offset);
            if m.is_empty() {
                self.index.remove(&*e.segment);
            }
        }
        self.bytes -= e.size;
        self.len -= 1;
        e
    }

    /// Drop least recently used blocks until within the budget; how many.
    fn evict(&mut self) -> u64 {
        let mut n = 0;
        while self.bytes > self.budget && self.oldest != NIL {
            self.remove(self.oldest);
            n += 1;
        }
        n
    }

    /// Every block, least recently used first.
    fn drain(&mut self) -> Vec<Entry> {
        let mut out = Vec::with_capacity(self.len);
        while self.oldest != NIL {
            out.push(self.remove(self.oldest));
        }
        *self = Self::new(self.budget);
        out
    }
}

/// See the module docs. Thread-safe (the native engine is shared across
/// threads): blocks are spread over up to [`MAX_SHARDS`] shards by key,
/// each with its own lock, use order and share of the budget, so readers
/// on different cores rarely meet on a lock; a small budget keeps one
/// shard and an exact LRU. Counters are atomics outside the locks.
#[derive(Debug)]
pub struct BlockCache {
    shards: Box<[Mutex<Shard>]>,
    /// Shards in use, a power of two (changed with every lock held).
    active: AtomicUsize,
    by_role: [[AtomicU64; 3]; CacheRole::ALL.len()],
    evictions: AtomicU64,
}

impl Default for BlockCache {
    fn default() -> Self {
        Self::new(DEFAULT_BLOCK_CACHE_BYTES)
    }
}

/// Shards for `budget`: a power of two, each at least [`MIN_SHARD_BYTES`].
fn shards_for(budget: usize) -> usize {
    let n = (budget / MIN_SHARD_BYTES).clamp(1, MAX_SHARDS);
    1 << (usize::BITS - 1 - n.leading_zeros())
}

const HITS: usize = 0;
const MISSES: usize = 1;
const INSERTS: usize = 2;

impl BlockCache {
    pub fn new(budget: usize) -> Self {
        let active = shards_for(budget);
        Self {
            shards: (0..MAX_SHARDS)
                .map(|_| Mutex::new(Shard::new(budget / active)))
                .collect(),
            active: AtomicUsize::new(active),
            by_role: Default::default(),
            evictions: AtomicU64::new(0),
        }
    }

    fn lock_shard(&self, i: usize) -> MutexGuard<'_, Shard> {
        self.shards[i].lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The locked shard of `(segment, offset)`.
    fn shard(&self, segment: &str, offset: u64) -> MutexGuard<'_, Shard> {
        let mut h = FxHasher::default();
        segment.hash(&mut h);
        h.write_u64(offset);
        let h = h.finish();
        loop {
            let active = self.active.load(Ordering::Acquire);
            // High bits: FxHash mixes them best.
            let i = ((h >> 32) as usize) & (active - 1);
            let guard = self.lock_shard(i);
            // The shard count changes only with every shard locked.
            if self.active.load(Ordering::Acquire) == active {
                return guard;
            }
        }
    }

    fn count(&self, role: CacheRole, what: usize) {
        self.by_role[role as usize][what].fetch_add(1, Ordering::Relaxed);
    }

    /// The cached block, marked most recently used only when the policy of
    /// `role` promotes.
    pub fn get(&self, role: CacheRole, segment: &Arc<str>, offset: u64) -> Option<CachedBlock> {
        let found = {
            let mut shard = self.shard(segment, offset);
            shard.find(segment, offset).map(|i| {
                if role.policy().promote {
                    shard.promote(i);
                }
                shard.entry(i).block.clone()
            })
        };
        self.count(role, if found.is_some() { HITS } else { MISSES });
        found
    }

    /// Cache `block` (`size` decompressed bytes) when the policy of `role`
    /// admits it, unless it alone exceeds its shard's budget.
    pub fn insert(
        &self,
        role: CacheRole,
        segment: &Arc<str>,
        offset: u64,
        block: CachedBlock,
        size: usize,
    ) {
        if !role.policy().admit {
            return;
        }
        let evicted = {
            let mut shard = self.shard(segment, offset);
            if size > shard.budget {
                return;
            }
            shard.put(segment, offset, block, size);
            shard.evict()
        };
        self.count(role, INSERTS);
        if evicted > 0 {
            self.evictions.fetch_add(evicted, Ordering::Relaxed);
        }
    }

    fn all_shards(&self) -> Vec<MutexGuard<'_, Shard>> {
        (0..self.shards.len()).map(|i| self.lock_shard(i)).collect()
    }

    /// Drop every block of `segment` (it left the manifest).
    pub fn forget_segment(&self, segment: &str) {
        while !self.forget_segment_some(segment, usize::MAX - 1) {}
    }

    /// [`Self::forget_segment`], at most `max` blocks at a time (a decoded
    /// block holds many rows to free); `true` once none is left.
    pub fn forget_segment_some(&self, segment: &str, max: usize) -> bool {
        let mut left = max;
        for i in 0..self.shards.len() {
            let mut shard = self.lock_shard(i);
            let Some(blocks) = shard.index.get(segment) else {
                continue;
            };
            let gone: Vec<u32> = blocks.values().copied().take(left.saturating_add(1)).collect();
            if gone.len() > left {
                for &slot in &gone[..left] {
                    shard.remove(slot);
                }
                return false;
            }
            left -= gone.len();
            for slot in gone {
                shard.remove(slot);
            }
        }
        true
    }

    pub fn clear(&self) {
        for mut shard in self.all_shards() {
            let budget = shard.budget;
            *shard = Shard::new(budget);
        }
    }

    /// Change the budget, evicting down to it at once. 0 disables caching.
    pub fn set_budget(&self, budget: usize) {
        let mut shards = self.all_shards();
        let active = shards_for(budget);
        let mut evicted = 0;
        if active == self.active.load(Ordering::Acquire) {
            for shard in shards.iter_mut().take(active) {
                shard.budget = budget / active;
                evicted += shard.evict();
            }
        } else {
            // Rehome every block, least recently used first so each
            // shard's order is kept (and the shards' orders interleaved by
            // relative age: no order across shards is known).
            let mut ranked: Vec<(usize, usize, Entry)> = Vec::new();
            for shard in shards.iter_mut() {
                let drained = shard.drain();
                let n = drained.len();
                ranked.extend(drained.into_iter().enumerate().map(|(i, e)| (i, n, e)));
            }
            ranked.sort_by(|a, b| (a.0 * b.1).cmp(&(b.0 * a.1)));
            let mut entries: Vec<Entry> = ranked.into_iter().map(|(_, _, e)| e).collect();
            for (i, shard) in shards.iter_mut().enumerate() {
                shard.budget = if i < active { budget / active } else { 0 };
            }
            self.active.store(active, Ordering::Release);
            for e in entries.drain(..) {
                let mut h = FxHasher::default();
                e.segment.hash(&mut h);
                h.write_u64(e.offset);
                let shard = &mut shards[((h.finish() >> 32) as usize) & (active - 1)];
                shard.put(&e.segment, e.offset, e.block, e.size);
            }
            for shard in shards.iter_mut().take(active) {
                evicted += shard.evict();
            }
        }
        self.evictions.fetch_add(evicted, Ordering::Relaxed);
    }

    /// Decompressed bytes currently cached.
    pub fn bytes(&self) -> usize {
        (0..self.shards.len()).map(|i| self.lock_shard(i).bytes).sum()
    }

    /// Blocks currently cached.
    pub fn len(&self) -> usize {
        (0..self.shards.len()).map(|i| self.lock_shard(i).len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn stats(&self) -> BlockCacheStats {
        let mut out = BlockCacheStats {
            evictions: self.evictions.load(Ordering::Relaxed),
            ..BlockCacheStats::default()
        };
        for (s, c) in out.by_role.iter_mut().zip(&self.by_role) {
            *s = CacheRoleStats {
                hits: c[HITS].load(Ordering::Relaxed),
                misses: c[MISSES].load(Ordering::Relaxed),
                inserts: c[INSERTS].load(Ordering::Relaxed),
            };
        }
        out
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

    /// A budget of many shards: concurrent readers and writers keep the
    /// counters exact and the bytes within the budget; forgetting a segment
    /// reaches every shard; a budget cut to one shard keeps the most
    /// recently used blocks.
    #[test]
    fn sharded_cache_keeps_its_budget_and_order_under_concurrent_use() {
        const MAIN: CacheRole = CacheRole::Main;
        const BLOCK: usize = 64 << 10;
        let budget = 64 << 20;
        let c = BlockCache::new(budget);
        assert_eq!(c.active.load(Ordering::Relaxed), MAX_SHARDS.min(shards_for(budget)));
        let segs: Vec<Arc<str>> = (0..8).map(|i| Arc::from(format!("seg-{i}"))).collect();
        let threads = 8;
        let per_thread = 2_000u64;
        std::thread::scope(|s| {
            for t in 0..threads {
                let (c, segs) = (&c, &segs);
                s.spawn(move || {
                    for i in 0..per_thread {
                        let seg = &segs[((i + t) % 8) as usize];
                        let offset = (i * 7 + t) % 1_500;
                        if c.get(MAIN, seg, offset).is_none() {
                            c.insert(MAIN, seg, offset, Arc::new(Vec::new()), BLOCK);
                        }
                    }
                });
            }
        });
        let stats = c.stats().role(MAIN);
        assert_eq!(stats.hits + stats.misses, threads * per_thread);
        assert_eq!(stats.inserts, stats.misses);
        assert!(c.bytes() <= budget && c.bytes() > budget / 2, "{}", c.bytes());
        assert_eq!(c.bytes(), c.len() * BLOCK);
        // Two threads missing one block both insert it: the second replaces.
        assert!(c.len() as u64 <= stats.inserts - c.stats().evictions);

        // Forget one segment, a few blocks at a time.
        let before = c.len();
        let held = (0..1_500).filter(|&o| c.get(CacheRole::Gc, &segs[0], o).is_some()).count();
        assert!(held > 0);
        let mut steps = 0;
        while !c.forget_segment_some("seg-0", 3) {
            steps += 1;
        }
        assert!(steps >= held / 3 - 1);
        assert_eq!(c.len(), before - held);
        assert!((0..1_500).all(|o| c.get(CacheRole::Gc, &segs[0], o).is_none()));

        // Down to one shard (the order across shards is approximate), then
        // an exact LRU again.
        c.set_budget(4 * BLOCK);
        assert_eq!(c.active.load(Ordering::Relaxed), 1);
        assert_eq!(c.len(), 4);
        for offset in 0..4 {
            c.insert(MAIN, &segs[2], 9_000 + offset, Arc::new(Vec::new()), BLOCK);
        }
        assert!(c.get(MAIN, &segs[2], 9_000).is_some());
        c.insert(MAIN, &segs[2], 9_999, Arc::new(Vec::new()), BLOCK);
        assert!(c.get(MAIN, &segs[2], 9_001).is_none(), "the least recently used");
        assert_eq!((c.len(), c.bytes()), (4, 4 * BLOCK));
        // And back up: the blocks move with the shards.
        c.set_budget(budget);
        assert!(c.get(MAIN, &segs[2], 9_999).is_some());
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
