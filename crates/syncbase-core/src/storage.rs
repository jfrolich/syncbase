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
