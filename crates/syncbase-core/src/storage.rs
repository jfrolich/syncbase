use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use crate::error::{Error, Result};
use crate::manifest::Manifest;
use crate::mutation::{CommittedEvent, PendingMutation};

/// Precondition of a conditional write (`ObjectStore::put_if`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutCondition {
    /// Create only if the key does not exist (`If-None-Match: *`).
    IfAbsent,
    /// Replace only if the object's current etag equals this (`If-Match`).
    IfMatch(String),
}

/// One listed object (`ObjectStore::list_prefix_after`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectEntry {
    pub key: String,
    pub size: u64,
    pub etag: String,
}

/// An object body together with the etag it was read at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRead {
    pub data: Vec<u8>,
    pub etag: String,
}

/// Result of a conditional read (`ObjectStore::get_if_modified`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionalGetResult {
    Hit(ObjectRead),
    /// The object's etag equals the caller's `if_none_match`.
    NotModified,
    NotFound,
}

/// Compact pure-Rust FIPS 180-4 SHA-256 (zero extra dependencies, safe on wasm32).
fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
        0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
        0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
        0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
        0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
        0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
        0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9).div_ceil(64) * 64);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[4 * i],
                chunk[4 * i + 1],
                chunk[4 * i + 2],
                chunk[4 * i + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (dst, add) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *dst = dst.wrapping_add(add);
        }
    }
    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Cryptographic content etag (SHA-256 + byte length). Used by stores that keep
/// no version of their own (the trait defaults and `FsObjectStore`), eliminating
/// 32-bit CRC32 collision risks on conditional `If-Match` swaps.
pub fn content_etag(data: &[u8]) -> String {
    let digest = sha256(data);
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    format!("s{hex}-{:x}", data.len())
}

/// Byte-range object store abstraction implemented by OPFS (browser Worker),
/// R2 + Cache API (Cloudflare), S3/NVMe (standalone server), or in-memory maps (tests).
pub trait ObjectStore: Send + Sync {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()>;
    fn get(&self, key: &str) -> Result<Vec<u8>>;
    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>>;
    fn len(&self, key: &str) -> Result<u64>;
    fn delete(&self, key: &str) -> Result<()>;
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>>;

    /// Conditional write. Returns the new etag, or `Error::Conflict` when the
    /// condition does not hold. The check and the write must be one atomic
    /// step. The default rejects every call: a store without atomic
    /// conditional writes must not pretend to have them. A store that
    /// overrides this with its own etag scheme must override
    /// `get_if_modified` and `list_prefix_after` to report the same etags.
    fn put_if(&self, key: &str, data: Vec<u8>, cond: PutCondition) -> Result<String> {
        let _ = (data, cond);
        Err(Error::Storage(format!(
            "conditional put of '{key}' is not supported by this object store"
        )))
    }

    /// Read `key` with its etag, unless the etag still equals `if_none_match`.
    /// The default derives the etag from the bytes (`content_etag`).
    fn get_if_modified(
        &self,
        key: &str,
        if_none_match: Option<&str>,
    ) -> Result<ConditionalGetResult> {
        match self.get(key) {
            Ok(data) => {
                let etag = content_etag(&data);
                if if_none_match == Some(etag.as_str()) {
                    Ok(ConditionalGetResult::NotModified)
                } else {
                    Ok(ConditionalGetResult::Hit(ObjectRead { data, etag }))
                }
            }
            Err(Error::NotFound(_)) => Ok(ConditionalGetResult::NotFound),
            Err(e) => Err(e),
        }
    }

    /// List objects under `prefix` in ascending key order, only keys strictly
    /// greater than `start_after`, at most `limit` entries. The default reads
    /// every listed object to derive its etag; stores should override it.
    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<ObjectEntry>> {
        let mut keys = self.list_prefix(prefix)?;
        keys.sort();
        let mut out = Vec::new();
        for key in keys {
            if start_after.is_some_and(|s| key.as_str() <= s) {
                continue;
            }
            if limit.is_some_and(|l| out.len() >= l) {
                break;
            }
            match self.get(&key) {
                Ok(data) => out.push(ObjectEntry {
                    size: data.len() as u64,
                    etag: content_etag(&data),
                    key,
                }),
                // Deleted between the listing and the read.
                Err(Error::NotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }
}

impl<T: ObjectStore + ?Sized> ObjectStore for Arc<T> {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        (**self).put(key, data)
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        (**self).get(key)
    }
    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        (**self).get_range(key, offset, len)
    }
    fn len(&self, key: &str) -> Result<u64> {
        (**self).len(key)
    }
    fn delete(&self, key: &str) -> Result<()> {
        (**self).delete(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        (**self).list_prefix(prefix)
    }
    fn put_if(&self, key: &str, data: Vec<u8>, cond: PutCondition) -> Result<String> {
        (**self).put_if(key, data, cond)
    }
    fn get_if_modified(
        &self,
        key: &str,
        if_none_match: Option<&str>,
    ) -> Result<ConditionalGetResult> {
        (**self).get_if_modified(key, if_none_match)
    }
    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<ObjectEntry>> {
        (**self).list_prefix_after(prefix, start_after, limit)
    }
}

/// Hot write-ahead log + manifest store abstraction implemented by DO SQLite
/// on Cloudflare, OPFS WAL on browser Worker, or in-memory vecs in tests.
pub trait WalStore: Send + Sync {
    fn append(&self, events: &[CommittedEvent]) -> Result<()>;
    fn read_from(&self, after_seq: u64) -> Result<Vec<CommittedEvent>>;
    fn trim_up_to(&self, seq: u64) -> Result<()>;
    fn load_manifest(&self) -> Result<Manifest>;
    fn save_manifest(&self, manifest: &Manifest) -> Result<()>;

    /// The writes of [`Self::save_pending`] that no [`Self::remove_pending`] removed. A store that
    /// keeps none (a server's, or a browser's, whose host saves them) leaves these three alone.
    fn load_pending(&self) -> Result<Vec<PendingMutation>> {
        Ok(Vec::new())
    }
    /// Keep a write the server has not confirmed, so a killed app still sends it.
    fn save_pending(&self, _write: &PendingMutation) -> Result<()> {
        Ok(())
    }
    /// Forget the write with the number `local_seq`.
    fn remove_pending(&self, _local_seq: u64) -> Result<()> {
        Ok(())
    }
}

impl<T: WalStore + ?Sized> WalStore for Box<T> {
    fn append(&self, events: &[CommittedEvent]) -> Result<()> {
        (**self).append(events)
    }
    fn read_from(&self, after_seq: u64) -> Result<Vec<CommittedEvent>> {
        (**self).read_from(after_seq)
    }
    fn trim_up_to(&self, seq: u64) -> Result<()> {
        (**self).trim_up_to(seq)
    }
    fn load_manifest(&self) -> Result<Manifest> {
        (**self).load_manifest()
    }
    fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        (**self).save_manifest(manifest)
    }
    fn load_pending(&self) -> Result<Vec<PendingMutation>> {
        (**self).load_pending()
    }
    fn save_pending(&self, write: &PendingMutation) -> Result<()> {
        (**self).save_pending(write)
    }
    fn remove_pending(&self, local_seq: u64) -> Result<()> {
        (**self).remove_pending(local_seq)
    }
}

#[derive(Debug, Default)]
struct MemoryObjects {
    /// key -> (bytes, version). The etag is `v<version>`.
    map: BTreeMap<String, (Vec<u8>, u64)>,
    /// Store-wide write counter, so an etag is never reused, not even after a
    /// delete and re-create of the same key (no ABA).
    versions: u64,
}

impl MemoryObjects {
    fn insert(&mut self, key: &str, data: Vec<u8>) -> String {
        self.versions += 1;
        self.map.insert(key.to_string(), (data, self.versions));
        memory_etag(self.versions)
    }
}

fn memory_etag(version: u64) -> String {
    format!("v{version}")
}

/// Thread-safe in-memory `ObjectStore` for tests, WASM single-process usage, and
/// client/server verification. Conditional writes are atomic (checked and
/// applied under the write lock); etags are a monotonic store-wide version. A
/// clone is the same store.
#[derive(Debug, Default, Clone)]
pub struct MemoryObjectStore {
    objects: Arc<RwLock<MemoryObjects>>,
}

impl MemoryObjectStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, MemoryObjects>> {
        self.objects
            .read()
            .map_err(|e| Error::Storage(e.to_string()))
    }

    fn write(&self) -> Result<std::sync::RwLockWriteGuard<'_, MemoryObjects>> {
        self.objects
            .write()
            .map_err(|e| Error::Storage(e.to_string()))
    }
}

impl MemoryObjectStore {
    /// Call `f` with the bytes of `key` in place, without the copy
    /// [`ObjectStore::get`] makes (an export of a large segment then needs no
    /// second buffer of its size).
    pub fn with_bytes<R>(&self, key: &str, f: impl FnOnce(&[u8]) -> R) -> Result<R> {
        let guard = self.read()?;
        let (data, _) = guard
            .map
            .get(key)
            .ok_or_else(|| Error::NotFound(key.to_string()))?;
        Ok(f(data))
    }
}

impl ObjectStore for MemoryObjectStore {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.write()?.insert(key, data);
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.read()?
            .map
            .get(key)
            .map(|(data, _)| data.clone())
            .ok_or_else(|| Error::NotFound(key.to_string()))
    }

    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let guard = self.read()?;
        let (data, _) = guard
            .map
            .get(key)
            .ok_or_else(|| Error::NotFound(key.to_string()))?;
        // An offset past `usize` (4 GB on wasm32) is past the end, not a
        // place near the start.
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        let range = data.get(start..start.saturating_add(len));
        range.map(<[u8]>::to_vec).ok_or_else(|| {
            Error::CorruptSegment(format!(
                "range {offset}+{len} out of bounds for '{key}' (len {})",
                data.len()
            ))
        })
    }

    fn len(&self, key: &str) -> Result<u64> {
        self.read()?
            .map
            .get(key)
            .map(|(data, _)| data.len() as u64)
            .ok_or_else(|| Error::NotFound(key.to_string()))
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.write()?.map.remove(key);
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self
            .read()?
            .map
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }

    fn put_if(&self, key: &str, data: Vec<u8>, cond: PutCondition) -> Result<String> {
        let mut guard = self.write()?;
        let current = guard.map.get(key).map(|(_, version)| memory_etag(*version));
        match (&cond, &current) {
            (PutCondition::IfAbsent, None) => {}
            (PutCondition::IfMatch(expected), Some(actual)) if expected == actual => {}
            (PutCondition::IfAbsent, Some(_)) => {
                return Err(Error::Conflict(format!("'{key}' already exists")));
            }
            (PutCondition::IfMatch(expected), actual) => {
                return Err(Error::Conflict(format!(
                    "'{key}' etag is {}, expected {expected}",
                    actual.as_deref().unwrap_or("absent")
                )));
            }
        }
        Ok(guard.insert(key, data))
    }

    fn get_if_modified(
        &self,
        key: &str,
        if_none_match: Option<&str>,
    ) -> Result<ConditionalGetResult> {
        let guard = self.read()?;
        let Some((data, version)) = guard.map.get(key) else {
            return Ok(ConditionalGetResult::NotFound);
        };
        let etag = memory_etag(*version);
        if if_none_match == Some(etag.as_str()) {
            return Ok(ConditionalGetResult::NotModified);
        }
        Ok(ConditionalGetResult::Hit(ObjectRead {
            data: data.clone(),
            etag,
        }))
    }

    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<ObjectEntry>> {
        let guard = self.read()?;
        Ok(guard
            .map
            .iter()
            .filter(|(key, _)| {
                key.starts_with(prefix) && start_after.is_none_or(|s| key.as_str() > s)
            })
            .take(limit.unwrap_or(usize::MAX))
            .map(|(key, (data, version))| ObjectEntry {
                key: key.clone(),
                size: data.len() as u64,
                etag: memory_etag(*version),
            })
            .collect())
    }
}

/// Kind of store call, as seen by a `FaultyObjectStore` hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreOp {
    Put,
    PutIf,
    Delete,
    Get,
    List,
}

impl StoreOp {
    pub fn is_write(self) -> bool {
        matches!(self, StoreOp::Put | StoreOp::PutIf | StoreOp::Delete)
    }
}

/// Fault applied to one write (`put`, `put_if`, `delete`) of a
/// `FaultyObjectStore`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteFault {
    /// Fail with `Error::Storage` without writing.
    FailBeforeWrite,
    /// Perform the write, then fail with `Error::Storage`: the ambiguous
    /// timeout, indistinguishable from `FailBeforeWrite` for the caller.
    DropResponseAfterWrite,
    /// Fail with `Error::Conflict` without writing, whatever the condition.
    Conflict,
    /// Sleep before writing (no-op on wasm32, which cannot block).
    Delay(Duration),
}

#[derive(Debug)]
struct FaultRule {
    /// Matching writes to let through before the fault fires.
    skip: usize,
    key_contains: Option<String>,
    fault: WriteFault,
}

type StoreHook = Arc<dyn Fn(StoreOp, &str) + Send + Sync>;

/// Fault-injecting `ObjectStore` wrapper for tests and simulations.
///
/// Faults are queued and consumed in order by the writes they match. A hook,
/// when set, runs before every call and may act on the underlying store (for
/// example let another owner take over), which models a paused process
/// deterministically.
pub struct FaultyObjectStore<S: ObjectStore> {
    inner: S,
    rules: Mutex<VecDeque<FaultRule>>,
    hook: Mutex<Option<StoreHook>>,
    writes: AtomicU64,
}

impl<S: ObjectStore> FaultyObjectStore<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            rules: Mutex::new(VecDeque::new()),
            hook: Mutex::new(None),
            writes: AtomicU64::new(0),
        }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// Apply `fault` to the next write.
    pub fn inject(&self, fault: WriteFault) {
        self.inject_rule(0, None, fault);
    }

    /// Apply `fault` to the next write whose key contains `key_contains`.
    pub fn inject_on(&self, key_contains: &str, fault: WriteFault) {
        self.inject_rule(0, Some(key_contains.to_string()), fault);
    }

    /// Apply `fault` to the write after `skip` further writes.
    pub fn inject_after(&self, skip: usize, fault: WriteFault) {
        self.inject_rule(skip, None, fault);
    }

    fn inject_rule(&self, skip: usize, key_contains: Option<String>, fault: WriteFault) {
        self.rules
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(FaultRule {
                skip,
                key_contains,
                fault,
            });
    }

    /// Drop every fault that has not fired yet.
    pub fn clear_faults(&self) {
        self.rules.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    /// Run `hook` before every store call. The hook may use the underlying
    /// store, and may clear itself.
    pub fn set_hook(&self, hook: impl Fn(StoreOp, &str) + Send + Sync + 'static) {
        *self.hook.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(hook));
    }

    pub fn clear_hook(&self) {
        *self.hook.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Number of writes attempted through this wrapper.
    pub fn write_count(&self) -> u64 {
        self.writes.load(Ordering::SeqCst)
    }

    fn run_hook(&self, op: StoreOp, key: &str) {
        let hook = self.hook.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(hook) = hook {
            hook(op, key);
        }
    }

    fn next_fault(&self, key: &str) -> Option<WriteFault> {
        let mut rules = self.rules.lock().unwrap_or_else(|e| e.into_inner());
        let index = rules.iter().position(|rule| {
            rule.key_contains
                .as_deref()
                .is_none_or(|needle| key.contains(needle))
        })?;
        if rules[index].skip > 0 {
            rules[index].skip -= 1;
            return None;
        }
        rules.remove(index).map(|rule| rule.fault)
    }

    fn write<T>(&self, op: StoreOp, key: &str, apply: impl FnOnce() -> Result<T>) -> Result<T> {
        self.run_hook(op, key);
        self.writes.fetch_add(1, Ordering::SeqCst);
        match self.next_fault(key) {
            None => apply(),
            Some(WriteFault::FailBeforeWrite) => Err(Error::Storage(format!(
                "injected failure before write of '{key}'"
            ))),
            Some(WriteFault::DropResponseAfterWrite) => {
                apply()?;
                Err(Error::Storage(format!(
                    "injected dropped response after write of '{key}'"
                )))
            }
            Some(WriteFault::Conflict) => {
                Err(Error::Conflict(format!("injected conflict on '{key}'")))
            }
            Some(WriteFault::Delay(duration)) => {
                #[cfg(not(target_arch = "wasm32"))]
                std::thread::sleep(duration);
                #[cfg(target_arch = "wasm32")]
                let _ = duration;
                apply()
            }
        }
    }
}

impl<S: ObjectStore> ObjectStore for FaultyObjectStore<S> {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.write(StoreOp::Put, key, || self.inner.put(key, data))
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.run_hook(StoreOp::Get, key);
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.run_hook(StoreOp::Get, key);
        self.inner.get_range(key, offset, len)
    }
    fn len(&self, key: &str) -> Result<u64> {
        self.run_hook(StoreOp::Get, key);
        self.inner.len(key)
    }
    fn delete(&self, key: &str) -> Result<()> {
        self.write(StoreOp::Delete, key, || self.inner.delete(key))
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        self.run_hook(StoreOp::List, prefix);
        self.inner.list_prefix(prefix)
    }
    fn put_if(&self, key: &str, data: Vec<u8>, cond: PutCondition) -> Result<String> {
        self.write(StoreOp::PutIf, key, || self.inner.put_if(key, data, cond))
    }
    fn get_if_modified(
        &self,
        key: &str,
        if_none_match: Option<&str>,
    ) -> Result<ConditionalGetResult> {
        self.run_hook(StoreOp::Get, key);
        self.inner.get_if_modified(key, if_none_match)
    }
    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<ObjectEntry>> {
        self.run_hook(StoreOp::List, prefix);
        self.inner.list_prefix_after(prefix, start_after, limit)
    }
}

/// Thread-safe in-memory `WalStore` for tests and ephemeral instances.
#[derive(Debug, Default)]
pub struct MemoryWalStore {
    events: RwLock<Vec<CommittedEvent>>,
    manifest: RwLock<Manifest>,
}

impl MemoryWalStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl WalStore for MemoryWalStore {
    fn append(&self, events: &[CommittedEvent]) -> Result<()> {
        let mut guard = self
            .events
            .write()
            .map_err(|e| Error::Storage(e.to_string()))?;
        guard.extend_from_slice(events);
        Ok(())
    }

    fn read_from(&self, after_seq: u64) -> Result<Vec<CommittedEvent>> {
        let guard = self
            .events
            .read()
            .map_err(|e| Error::Storage(e.to_string()))?;
        Ok(guard
            .iter()
            .filter(|e| e.seq > after_seq)
            .cloned()
            .collect())
    }

    fn trim_up_to(&self, seq: u64) -> Result<()> {
        let mut guard = self
            .events
            .write()
            .map_err(|e| Error::Storage(e.to_string()))?;
        guard.retain(|e| e.seq > seq);
        Ok(())
    }

    fn load_manifest(&self) -> Result<Manifest> {
        Ok(self
            .manifest
            .read()
            .map_err(|e| Error::Storage(e.to_string()))?
            .clone())
    }

    fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        *self
            .manifest
            .write()
            .map_err(|e| Error::Storage(e.to_string()))? = manifest.clone();
        Ok(())
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub use fs::{create_dir_durable, FsObjectStore, FsWalStore};

/// Durable file-system stores for native hosts (iOS/Android/desktop/server).
#[cfg(not(target_arch = "wasm32"))]
mod fs {
    use std::fs::{self, File, OpenOptions};
    use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex;

    use super::{content_etag, ObjectStore, PutCondition, WalStore};
    use crate::error::{Error, Result};
    use crate::manifest::Manifest;
    use crate::mutation::{CommittedEvent, PendingMutation};

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn io_err(context: &str, e: std::io::Error) -> Error {
        if e.kind() == ErrorKind::NotFound {
            Error::NotFound(context.to_string())
        } else {
            Error::Storage(format!("{context}: {e}"))
        }
    }

    /// Fsync a directory on POSIX so renames, creates, and unlinks survive power loss.
    fn sync_dir(dir: &Path) -> Result<()> {
        // The parent of a relative path of one part.
        let dir = if dir.as_os_str().is_empty() { Path::new(".") } else { dir };
        #[cfg(test)]
        tests::SYNCED.with(|s| s.borrow_mut().push(dir.to_path_buf()));
        #[cfg(unix)]
        {
            let f = File::open(dir).map_err(|e| io_err(&dir.display().to_string(), e))?;
            f.sync_all()
                .map_err(|e| io_err(&dir.display().to_string(), e))?;
        }
        #[cfg(not(unix))]
        let _ = dir;
        Ok(())
    }

    /// Create `dir` and the directories it lies in, and sync each into the one
    /// that holds it: a power loss would otherwise take a new directory away
    /// with every synced file in it.
    pub fn create_dir_durable(dir: &Path) -> Result<()> {
        let mut holders = Vec::new();
        let mut at = dir;
        while !at.as_os_str().is_empty() && !at.exists() {
            let Some(up) = at.parent() else { break };
            holders.push(up);
            at = up;
        }
        fs::create_dir_all(dir).map_err(|e| io_err(&dir.display().to_string(), e))?;
        holders.into_iter().try_for_each(sync_dir)
    }

    /// Write `data` to `path` atomically (unique temp file + fsync + rename + parent dir fsync).
    fn write_atomic(path: &Path, data: &[u8]) -> Result<()> {
        let ctx = path.display().to_string();
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        // `%t` is never produced by `encode_key`, so temp files cannot collide
        // with (or be listed as) object keys, and unique pid+seq avoids races
        // between concurrent writers on the same key.
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(format!("%t{}-{seq}", std::process::id()));
        let tmp = PathBuf::from(tmp);
        let write_res = (|| -> std::io::Result<()> {
            let mut f = File::create(&tmp)?;
            f.write_all(data)?;
            f.sync_all()?;
            fs::rename(&tmp, path)?;
            Ok(())
        })();
        if let Err(e) = write_res {
            let _ = fs::remove_file(&tmp);
            return Err(io_err(&ctx, e));
        }
        if let Some(parent) = path.parent() {
            sync_dir(parent)?;
        }
        Ok(())
    }

    /// Escape an object key into a single safe file name (`%XX` for anything
    /// outside `[A-Za-z0-9._-]`), so keys can never escape the store root.
    fn encode_key(key: &str) -> String {
        let mut out = String::with_capacity(key.len());
        for b in key.bytes() {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_') || (b == b'.' && !out.is_empty()) {
                out.push(b as char);
            } else {
                out.push_str(&format!("%{b:02X}"));
            }
        }
        if out.is_empty() {
            out.push('%');
        }
        out
    }

    fn decode_key(name: &str) -> Option<String> {
        if name == "%" {
            return Some(String::new());
        }
        let bytes = name.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' {
                let hex = name.get(i + 1..i + 3)?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        }
        String::from_utf8(out).ok()
    }

    /// `ObjectStore` writing each object as one file under `root`.
    #[derive(Debug)]
    pub struct FsObjectStore {
        root: PathBuf,
        /// Serializes conditional writes made through this instance.
        cas_lock: Mutex<()>,
    }

    impl FsObjectStore {
        pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
            let root = root.into();
            create_dir_durable(&root)?;
            Ok(Self {
                root,
                cas_lock: Mutex::new(()),
            })
        }

        fn path(&self, key: &str) -> PathBuf {
            self.root.join(encode_key(key))
        }

        /// Write a new object that nothing names yet. It is durable once the
        /// caller has synced the file and the directory.
        pub fn put_unsynced(&self, key: &str, data: &[u8]) -> Result<File> {
            let path = self.path(key);
            File::create(&path)
                .and_then(|mut f| f.write_all(data).map(|()| f))
                .map_err(|e| {
                    let _ = fs::remove_file(&path);
                    io_err(key, e)
                })
        }
    }

    impl ObjectStore for FsObjectStore {
        fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
            write_atomic(&self.path(key), &data)
        }

        fn get(&self, key: &str) -> Result<Vec<u8>> {
            fs::read(self.path(key)).map_err(|e| io_err(key, e))
        }

        fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
            let mut f = File::open(self.path(key)).map_err(|e| io_err(key, e))?;
            let total = f.metadata().map_err(|e| io_err(key, e))?.len();
            let end = offset.saturating_add(len as u64);
            if offset > total || end > total {
                return Err(Error::CorruptSegment(format!(
                    "range {offset}..{end} out of bounds for '{key}' (len {total})"
                )));
            }
            f.seek(SeekFrom::Start(offset)).map_err(|e| io_err(key, e))?;
            let mut buf = vec![0u8; len];
            f.read_exact(&mut buf).map_err(|e| io_err(key, e))?;
            Ok(buf)
        }

        fn len(&self, key: &str) -> Result<u64> {
            Ok(fs::metadata(self.path(key)).map_err(|e| io_err(key, e))?.len())
        }

        fn delete(&self, key: &str) -> Result<()> {
            match fs::remove_file(self.path(key)) {
                Ok(()) => sync_dir(&self.root),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
                Err(e) => Err(io_err(key, e)),
            }
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
            let ctx = self.root.display().to_string();
            let mut keys = Vec::new();
            for entry in fs::read_dir(&self.root).map_err(|e| io_err(&ctx, e))? {
                let entry = entry.map_err(|e| io_err(&ctx, e))?;
                let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                    continue;
                };
                if let Some(key) = decode_key(&name) {
                    if key.starts_with(prefix) {
                        keys.push(key);
                    }
                }
            }
            keys.sort();
            Ok(keys)
        }

        /// Atomic only among callers of this instance: the check and the
        /// rename happen under an in-process lock, so one process must own
        /// the directory. Etags are `content_etag` of the bytes, matching
        /// the default `get_if_modified` and `list_prefix_after`.
        fn put_if(&self, key: &str, data: Vec<u8>, cond: PutCondition) -> Result<String> {
            let _guard = self
                .cas_lock
                .lock()
                .map_err(|e| Error::Storage(e.to_string()))?;
            let path = self.path(key);
            let current = match fs::read(&path) {
                Ok(bytes) => Some(content_etag(&bytes)),
                Err(e) if e.kind() == ErrorKind::NotFound => None,
                Err(e) => return Err(io_err(key, e)),
            };
            let holds = match (&cond, &current) {
                (PutCondition::IfAbsent, None) => true,
                (PutCondition::IfMatch(expected), Some(actual)) => expected == actual,
                _ => false,
            };
            if !holds {
                return Err(Error::Conflict(format!(
                    "'{key}' is {}, condition {cond:?} does not hold",
                    current.as_deref().unwrap_or("absent")
                )));
            }
            let etag = content_etag(&data);
            write_atomic(&path, &data)?;
            Ok(etag)
        }
    }

    /// Encode one WAL event as a CRC32-checksummed JSON line: `!<8-hex-crc32> <json>\n`.
    fn encode_wal_line(ev: &CommittedEvent, out: &mut Vec<u8>) -> Result<()> {
        let json = serde_json::to_vec(ev).map_err(|e| Error::Serialization(e.to_string()))?;
        let crc = crc32fast::hash(&json);
        let header = format!("!{crc:08x} ");
        out.extend_from_slice(header.as_bytes());
        out.extend_from_slice(&json);
        out.push(b'\n');
        Ok(())
    }

    /// Parse one raw WAL line (without trailing `\n` / `\r`). Supports both
    /// CRC32-framed lines (`!<8-hex> <json>`) and legacy unframed JSON lines.
    fn decode_wal_line(raw: &[u8]) -> std::result::Result<CommittedEvent, String> {
        let line = std::str::from_utf8(raw).map_err(|e| format!("invalid UTF-8: {e}"))?;
        let json_str = if let Some(rest) = line.strip_prefix('!') {
            if rest.len() < 9 || rest.as_bytes()[8] != b' ' {
                return Err("malformed WAL checksum frame header".to_string());
            }
            let expected = u32::from_str_radix(&rest[..8], 16)
                .map_err(|_| "invalid WAL checksum hex".to_string())?;
            let payload = &rest[9..];
            let actual = crc32fast::hash(payload.as_bytes());
            if actual != expected {
                return Err(format!(
                    "WAL line CRC32 mismatch (expected {expected:08x}, got {actual:08x})"
                ));
            }
            payload
        } else {
            line
        };
        serde_json::from_str::<CommittedEvent>(json_str).map_err(|e| e.to_string())
    }

    /// `WalStore` keeping the hot WAL as CRC32-framed JSON lines (`wal.jsonl`)
    /// and the manifest as `manifest.json` under `root`, both fsynced on write.
    #[derive(Debug)]
    pub struct FsWalStore {
        wal_path: PathBuf,
        manifest_path: PathBuf,
        /// One file per unconfirmed write, named by its number.
        pending_dir: PathBuf,
        /// Held by every call on the log. What a failed append left after this
        /// length is still in the file.
        lock: Mutex<Option<u64>>,
        /// Bytes the log can still take before a write fails half way.
        #[cfg(test)]
        room: Mutex<Option<usize>>,
    }

    impl FsWalStore {
        pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
            let root = root.into();
            let pending_dir = root.join("pending");
            create_dir_durable(&pending_dir)?;
            Ok(Self {
                pending_dir,
                wal_path: root.join("wal.jsonl"),
                manifest_path: root.join("manifest.json"),
                lock: Mutex::new(None),
                #[cfg(test)]
                room: Mutex::new(None),
            })
        }

        /// Read all valid WAL events. If the *final* record is truncated or
        /// corrupted (e.g. partial write, missing newline, or NUL zero-fill from
        /// a crash mid-append), truncate the file back to the last valid newline
        /// offset so recovery is clean and future appends do not glue onto junk.
        /// Any *interior* corruption returns `Error::CorruptSegment`.
        fn read_all(&self) -> Result<Vec<CommittedEvent>> {
            let ctx = self.wal_path.display().to_string();
            let bytes = match fs::read(&self.wal_path) {
                Ok(b) => b,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(io_err(&ctx, e)),
            };
            let mut events = Vec::new();
            let mut offset = 0usize;
            let mut truncate_to: Option<usize> = None;

            while offset < bytes.len() {
                let rel_nl = bytes[offset..].iter().position(|&b| b == b'\n');
                let (line_end, next_offset, is_final) = match rel_nl {
                    Some(pos) => {
                        let end = offset + pos;
                        let next = end + 1;
                        (end, next, next == bytes.len())
                    }
                    None => (bytes.len(), bytes.len(), true),
                };
                let mut raw = &bytes[offset..line_end];
                if raw.ends_with(b"\r") {
                    raw = &raw[..raw.len() - 1];
                }
                if raw.iter().all(|b| b.is_ascii_whitespace()) {
                    offset = next_offset;
                    continue;
                }
                // A line without a trailing newline at EOF was torn mid-append.
                if rel_nl.is_none() {
                    truncate_to = Some(offset);
                    break;
                }
                match decode_wal_line(raw) {
                    Ok(ev) => {
                        events.push(ev);
                        offset = next_offset;
                    }
                    Err(_) if is_final => {
                        truncate_to = Some(offset);
                        break;
                    }
                    Err(msg) => {
                        return Err(Error::CorruptSegment(format!(
                            "corrupt WAL record at offset {offset} in '{ctx}': {msg}"
                        )));
                    }
                }
            }

            if let Some(valid_len) = truncate_to {
                let f = OpenOptions::new()
                    .write(true)
                    .open(&self.wal_path)
                    .map_err(|e| io_err(&ctx, e))?;
                f.set_len(valid_len as u64).map_err(|e| io_err(&ctx, e))?;
                f.sync_all().map_err(|e| io_err(&ctx, e))?;
            }
            Ok(events)
        }

        fn pending_path(&self, local_seq: u64) -> PathBuf {
            self.pending_dir.join(format!("{local_seq}.json"))
        }

        fn guard(&self) -> Result<std::sync::MutexGuard<'_, Option<u64>>> {
            let mut g = self.lock.lock().map_err(|e| Error::Storage(e.to_string()))?;
            self.cut(&mut g)?;
            Ok(g)
        }

        /// Cut off what a failed append left.
        fn cut(&self, torn: &mut Option<u64>) -> Result<()> {
            if let Some(end) = *torn {
                OpenOptions::new()
                    .write(true)
                    .open(&self.wal_path)
                    .and_then(|f| f.set_len(end))
                    .map_err(|e| io_err(&self.wal_path.display().to_string(), e))?;
                *torn = None;
            }
            Ok(())
        }

        fn write(&self, f: &mut File, bytes: &[u8]) -> std::io::Result<()> {
            #[cfg(test)]
            if let Some(room) = self.room.lock().unwrap().as_mut() {
                if bytes.len() > *room {
                    f.write_all(&bytes[..*room])?;
                    *room = 0;
                    return Err(ErrorKind::StorageFull.into());
                }
                *room -= bytes.len();
            }
            f.write_all(bytes)
        }
    }

    impl WalStore for FsWalStore {
        fn append(&self, events: &[CommittedEvent]) -> Result<()> {
            if events.is_empty() {
                return Ok(());
            }
            let mut torn = self.guard()?;
            let ctx = self.wal_path.display().to_string();
            let mut buf = Vec::new();
            for ev in events {
                encode_wal_line(ev, &mut buf)?;
            }
            let mut f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.wal_path)
                .map_err(|e| io_err(&ctx, e))?;
            let end = f.metadata().map_err(|e| io_err(&ctx, e))?.len();
            // An empty log may be new, or its maker failed to sync its name.
            if end == 0 {
                if let Some(parent) = self.wal_path.parent() {
                    sync_dir(parent)?;
                }
            }
            if let Err(e) = self.write(&mut f, &buf).and_then(|()| f.sync_all()) {
                // The caller may append these again: leave neither whole records
                // nor a torn one. If this fails too, the next call tries again.
                *torn = Some(end);
                let _ = self.cut(&mut torn);
                return Err(io_err(&ctx, e));
            }
            Ok(())
        }

        fn read_from(&self, after_seq: u64) -> Result<Vec<CommittedEvent>> {
            let _g = self.guard()?;
            Ok(self
                .read_all()?
                .into_iter()
                .filter(|e| e.seq > after_seq)
                .collect())
        }

        fn trim_up_to(&self, seq: u64) -> Result<()> {
            let _g = self.guard()?;
            let mut buf = Vec::new();
            for ev in self.read_all()?.into_iter().filter(|e| e.seq > seq) {
                encode_wal_line(&ev, &mut buf)?;
            }
            write_atomic(&self.wal_path, &buf)
        }

        fn load_manifest(&self) -> Result<Manifest> {
            match fs::read(&self.manifest_path) {
                Ok(bytes) => serde_json::from_slice(&bytes)
                    .map_err(|e| Error::Serialization(e.to_string())),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(Manifest::default()),
                Err(e) => Err(io_err(&self.manifest_path.display().to_string(), e)),
            }
        }

        fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
            let bytes =
                serde_json::to_vec(manifest).map_err(|e| Error::Serialization(e.to_string()))?;
            write_atomic(&self.manifest_path, &bytes)
        }

        fn load_pending(&self) -> Result<Vec<PendingMutation>> {
            let ctx = self.pending_dir.display().to_string();
            let mut out = Vec::new();
            for entry in fs::read_dir(&self.pending_dir).map_err(|e| io_err(&ctx, e))? {
                let path = entry.map_err(|e| io_err(&ctx, e))?.path();
                let bytes = fs::read(&path).map_err(|e| io_err(&ctx, e))?;
                match serde_json::from_slice(&bytes) {
                    Ok(write) if path.extension().is_some_and(|e| e == "json") => out.push(write),
                    // Half written when the app or the machine stopped.
                    _ => drop(fs::remove_file(&path)),
                }
            }
            Ok(out)
        }

        fn save_pending(&self, write: &PendingMutation) -> Result<()> {
            let bytes = serde_json::to_vec(write).map_err(|e| Error::Serialization(e.to_string()))?;
            // Whole after a killed app. Not synced to the disk: on every edit, that would block
            // the app for milliseconds to survive a power cut too.
            let path = self.pending_path(write.local_seq);
            let tmp = path.with_extension("tmp");
            fs::write(&tmp, &bytes).and_then(|()| fs::rename(&tmp, &path))
                .map_err(|e| io_err(&path.display().to_string(), e))
        }

        fn remove_pending(&self, local_seq: u64) -> Result<()> {
            let path = self.pending_path(local_seq);
            match fs::remove_file(&path) {
                Err(e) if e.kind() != ErrorKind::NotFound => Err(io_err(&path.display().to_string(), e)),
                _ => Ok(()),
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::mutation::MutationOp;
        use crate::value::Value;
        use std::cell::RefCell;
        use std::collections::BTreeMap;

        thread_local! {
            /// Every directory this thread synced.
            pub(super) static SYNCED: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
        }

        fn temp(name: &str) -> PathBuf {
            let dir = std::env::temp_dir().join(format!(
                "syncbase-{name}-{}-{}",
                std::process::id(),
                TMP_SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            dir
        }

        #[test]
        fn a_new_directory_is_synced_into_the_one_that_holds_it() {
            let dir = temp("dirs");
            let synced = || SYNCED.with(|s| s.take());
            FsObjectStore::open(dir.join("a/objects")).unwrap();
            assert_eq!(synced(), [dir.join("a"), dir.clone(), dir.parent().unwrap().into()]);
            let wal = FsWalStore::open(dir.join("a/log")).unwrap();
            assert_eq!(synced(), [dir.join("a/log"), dir.join("a")]);
            FsObjectStore::open(dir.join("a/objects")).unwrap();
            assert!(synced().is_empty());
            // The log's own name, once.
            wal.append(&[sample_event(1, "x")]).unwrap();
            wal.append(&[sample_event(2, "x")]).unwrap();
            assert_eq!(synced(), [dir.join("a/log")]);
            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn none_of_an_append_that_failed_stays_in_the_log() {
            let dir = temp("append");
            let wal = FsWalStore::open(&dir).unwrap();
            wal.append(&[sample_event(1, "a")]).unwrap();
            let line = fs::metadata(dir.join("wal.jsonl")).unwrap().len() as usize;
            // It stops within the first record, or with one whole record written.
            for room in [10, line + 10] {
                *wal.room.lock().unwrap() = Some(room);
                assert!(wal.append(&[sample_event(2, "b"), sample_event(3, "b")]).is_err());
                *wal.room.lock().unwrap() = None;
                let seqs: Vec<u64> = wal.read_from(0).unwrap().iter().map(|e| e.seq).collect();
                assert_eq!(seqs, [1]);
            }
            wal.append(&[sample_event(2, "b")]).unwrap();
            assert_eq!(wal.read_from(0).unwrap().len(), 2);
            let _ = fs::remove_dir_all(&dir);
        }

        fn sample_event(seq: u64, title: &str) -> CommittedEvent {
            let mut fields = BTreeMap::new();
            fields.insert("title".to_string(), Value::String(title.to_string()));
            CommittedEvent {
                seq,
                client_event_id: Some(format!("ev-{seq}")),
                op: MutationOp::Put {
                    model: "Issue".to_string(),
                    id: format!("i-{seq}"),
                    fields,
                    sync_groups: vec!["team:a".to_string()],
                },
                sync_groups: Some(vec!["team:a".to_string()]),
                partition_id: None,
            }
        }

        #[test]
        fn key_escaping_round_trips_and_stays_in_root() {
            for key in ["seg-l0-000001-s5", "../evil", "a/b", ".hidden", "", "ünï"] {
                let enc = encode_key(key);
                assert!(!enc.contains('/') && !enc.starts_with('.'), "{enc}");
                assert_eq!(decode_key(&enc).as_deref(), Some(key));
            }
        }

        #[test]
        fn content_etag_uses_sha256_known_vector() {
            // Standard FIPS 180-4 SHA-256("") = e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
            assert_eq!(
                content_etag(b""),
                "se3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855-0"
            );
            // SHA-256("abc") = ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad
            assert_eq!(
                content_etag(b"abc"),
                "sba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad-3"
            );
        }

        #[test]
        fn fs_wal_recovers_from_torn_or_nul_filled_tail_and_rejects_interior_bit_flip() {
            let dir = std::env::temp_dir().join(format!(
                "syncbase-wal-durability-{}",
                TMP_SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            let wal = FsWalStore::open(&dir).unwrap();
            wal.append(&[sample_event(1, "first"), sample_event(2, "second")])
                .unwrap();

            // 1. Append a NUL-filled / non-EOF torn final line (simulating ext4 crash mid-append)
            let mut f = OpenOptions::new().append(true).open(dir.join("wal.jsonl")).unwrap();
            f.write_all(b"\0\0\0corrupt-tail\n").unwrap();
            f.sync_all().unwrap();
            drop(f);

            // Recovery drops the torn tail, truncates cleanly, and lets subsequent appends succeed!
            let recovered = wal.read_from(0).unwrap();
            assert_eq!(recovered.len(), 2);
            assert_eq!(recovered[1].seq, 2);

            wal.append(&[sample_event(3, "third")]).unwrap();
            let after_heal = wal.read_from(0).unwrap();
            assert_eq!(after_heal.len(), 3);
            assert_eq!(after_heal[2].seq, 3);

            // 2. Flip a single bit in an INTERIOR record's payload ("first" -> "firsU")
            let mut raw = fs::read(dir.join("wal.jsonl")).unwrap();
            let pos = raw
                .windows(5)
                .position(|w| w == b"first")
                .expect("first payload present");
            raw[pos + 4] ^= 0x01;
            fs::write(dir.join("wal.jsonl"), &raw).unwrap();

            let err = wal.read_from(0).unwrap_err();
            assert!(
                matches!(err, Error::CorruptSegment(ref m) if m.contains("CRC32")),
                "expected CRC32 CorruptSegment error, got {err:?}"
            );

            let _ = fs::remove_dir_all(&dir);
        }
    }
}
