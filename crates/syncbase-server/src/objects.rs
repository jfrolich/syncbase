//! The segment and index files of a workspace: an [`ObjectStore`] whose syncs and
//! deletes the job thread does without the engine's lock ([`ServerWal`] keeps
//! them until then, since their order with the manifest matters).

use std::path::Path;
use std::sync::Arc;

use syncbase_core::{FsObjectStore, ObjectStore, Result};

use crate::wal::ServerWal;

#[derive(Clone)]
pub struct ServerObjects {
    fs: Arc<FsObjectStore>,
    wal: ServerWal,
}

impl ServerObjects {
    pub fn open(root: &Path, wal: ServerWal) -> Result<Self> {
        let fs = Arc::new(FsObjectStore::open(root.join("objects"))?);
        Ok(Self { fs, wal })
    }

    /// [`ServerWal::finish_step`].
    pub(crate) fn finish_step(&self) -> Result<()> {
        self.wal.finish_step(|key| {
            let _ = self.fs.delete(key);
        })
    }
}

impl ObjectStore for ServerObjects {
    /// Durable once a manifest that names it is saved.
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.wal
            .sync_later(key, self.fs.put_unsynced(key, &data)?);
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.fs.get(key)
    }

    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.fs.get_range(key, offset, len)
    }

    fn len(&self, key: &str) -> Result<u64> {
        self.fs.len(key)
    }

    fn delete(&self, key: &str) -> Result<()> {
        if self.wal.delete_later(key) {
            return Ok(());
        }
        self.fs.delete(key)
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        self.fs.list_prefix(prefix)
    }
}
