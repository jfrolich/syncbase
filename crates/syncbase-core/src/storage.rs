use std::collections::BTreeMap;
use std::sync::RwLock;

use crate::error::{Error, Result};
use crate::manifest::Manifest;
use crate::mutation::CommittedEvent;

/// Byte-range object store abstraction implemented by OPFS (browser Worker),
/// R2 + Cache API (Cloudflare), S3/NVMe (standalone server), or in-memory maps (tests).
pub trait ObjectStore: Send + Sync {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()>;
    fn get(&self, key: &str) -> Result<Vec<u8>>;
    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>>;
    fn len(&self, key: &str) -> Result<u64>;
    fn delete(&self, key: &str) -> Result<()>;
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>>;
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

/// Thread-safe in-memory `ObjectStore` for tests, WASM single-process usage, and
/// client/server verification.
#[derive(Debug, Default)]
pub struct MemoryObjectStore {
    objects: RwLock<BTreeMap<String, Vec<u8>>>,
}

impl MemoryObjectStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ObjectStore for MemoryObjectStore {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.objects
            .write()
            .map_err(|e| Error::Storage(e.to_string()))?
            .insert(key.to_string(), data);
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.objects
            .read()
            .map_err(|e| Error::Storage(e.to_string()))?
            .get(key)
            .cloned()
            .ok_or_else(|| Error::NotFound(key.to_string()))
    }

    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let guard = self
            .objects
            .read()
            .map_err(|e| Error::Storage(e.to_string()))?;
        let data = guard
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
        let guard = self
            .objects
            .read()
            .map_err(|e| Error::Storage(e.to_string()))?;
        guard
            .get(key)
            .map(|v| v.len() as u64)
            .ok_or_else(|| Error::NotFound(key.to_string()))
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.objects
            .write()
            .map_err(|e| Error::Storage(e.to_string()))?
            .remove(key);
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let guard = self
            .objects
            .read()
            .map_err(|e| Error::Storage(e.to_string()))?;
        Ok(guard
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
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

    use super::{ObjectStore, WalStore};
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
    }

    impl FsObjectStore {
        pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
            let root = root.into();
            fs::create_dir_all(&root).map_err(|e| io_err(&root.display().to_string(), e))?;
            Ok(Self { root })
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
