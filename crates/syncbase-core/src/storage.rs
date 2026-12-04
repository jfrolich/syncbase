use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use crate::error::{Error, Result};
use crate::manifest::Manifest;
use crate::mutation::CommittedEvent;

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

/// Etag derived from the object's bytes. Used by stores that keep no version
/// of their own (the trait defaults and `FsObjectStore`).
pub fn content_etag(data: &[u8]) -> String {
    format!("c{:08x}-{:x}", crc32fast::hash(data), data.len())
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
/// applied under the write lock); etags are a monotonic store-wide version.
#[derive(Debug, Default)]
pub struct MemoryObjectStore {
    objects: RwLock<MemoryObjects>,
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
        let start = offset as usize;
        let end = start.saturating_add(len);
        if start > data.len() || end > data.len() {
            return Err(Error::CorruptSegment(format!(
                "range {start}..{end} out of bounds for '{key}' (len {})",
                data.len()
            )));
        }
        Ok(data[start..end].to_vec())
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
pub use fs::{FsObjectStore, FsWalStore};

/// Durable file-system stores for native hosts (iOS/Android/desktop/server).
#[cfg(not(target_arch = "wasm32"))]
mod fs {
    use std::fs::{self, File, OpenOptions};
    use std::io::{BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom, Write};
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    use super::{content_etag, ObjectStore, PutCondition, WalStore};
    use crate::error::{Error, Result};
    use crate::manifest::Manifest;
    use crate::mutation::CommittedEvent;

    fn io_err(context: &str, e: std::io::Error) -> Error {
        if e.kind() == ErrorKind::NotFound {
            Error::NotFound(context.to_string())
        } else {
            Error::Storage(format!("{context}: {e}"))
        }
    }

    /// Write `data` to `path` atomically (temp file + fsync + rename).
    fn write_atomic(path: &Path, data: &[u8]) -> Result<()> {
        let ctx = path.display().to_string();
        // `%t` is never produced by `encode_key`, so temp files cannot collide
        // with (or be listed as) object keys.
        let mut tmp = path.as_os_str().to_owned();
        tmp.push("%tmp");
        let tmp = PathBuf::from(tmp);
        let mut f = File::create(&tmp).map_err(|e| io_err(&ctx, e))?;
        f.write_all(data).map_err(|e| io_err(&ctx, e))?;
        f.sync_all().map_err(|e| io_err(&ctx, e))?;
        fs::rename(&tmp, path).map_err(|e| io_err(&ctx, e))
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
            fs::create_dir_all(&root).map_err(|e| io_err(&root.display().to_string(), e))?;
            Ok(Self {
                root,
                cas_lock: Mutex::new(()),
            })
        }

        fn path(&self, key: &str) -> PathBuf {
            self.root.join(encode_key(key))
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
                Ok(()) => Ok(()),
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

    /// `WalStore` keeping the hot WAL as JSON lines (`wal.jsonl`) and the
    /// manifest as `manifest.json` under `root`, both fsynced on write.
    #[derive(Debug)]
    pub struct FsWalStore {
        wal_path: PathBuf,
        manifest_path: PathBuf,
        lock: Mutex<()>,
    }

    impl FsWalStore {
        pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
            let root = root.into();
            fs::create_dir_all(&root).map_err(|e| io_err(&root.display().to_string(), e))?;
            Ok(Self {
                wal_path: root.join("wal.jsonl"),
                manifest_path: root.join("manifest.json"),
                lock: Mutex::new(()),
            })
        }

        fn read_all(&self) -> Result<Vec<CommittedEvent>> {
            let ctx = self.wal_path.display().to_string();
            let f = match File::open(&self.wal_path) {
                Ok(f) => f,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(io_err(&ctx, e)),
            };
            let mut events = Vec::new();
            for line in BufReader::new(f).lines() {
                let line = line.map_err(|e| io_err(&ctx, e))?;
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<CommittedEvent>(&line) {
                    Ok(ev) => events.push(ev),
                    // A torn final line from a crash mid-append is ignored.
                    Err(e) if e.is_eof() => break,
                    Err(e) => return Err(Error::Serialization(e.to_string())),
                }
            }
            Ok(events)
        }

        fn guard(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
            self.lock.lock().map_err(|e| Error::Storage(e.to_string()))
        }
    }

    impl WalStore for FsWalStore {
        fn append(&self, events: &[CommittedEvent]) -> Result<()> {
            if events.is_empty() {
                return Ok(());
            }
            let _g = self.guard()?;
            let ctx = self.wal_path.display().to_string();
            let mut buf = Vec::new();
            for ev in events {
                serde_json::to_writer(&mut buf, ev)
                    .map_err(|e| Error::Serialization(e.to_string()))?;
                buf.push(b'\n');
            }
            let mut f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.wal_path)
                .map_err(|e| io_err(&ctx, e))?;
            f.write_all(&buf).map_err(|e| io_err(&ctx, e))?;
            f.sync_all().map_err(|e| io_err(&ctx, e))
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
                serde_json::to_writer(&mut buf, &ev)
                    .map_err(|e| Error::Serialization(e.to_string()))?;
                buf.push(b'\n');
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
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn key_escaping_round_trips_and_stays_in_root() {
            for key in ["seg-l0-000001-s5", "../evil", "a/b", ".hidden", "", "ünï"] {
                let enc = encode_key(key);
                assert!(!enc.contains('/') && !enc.starts_with('.'), "{enc}");
                assert_eq!(decode_key(&enc).as_deref(), Some(key));
            }
        }
    }
}
