//! The server's local hot WAL and manifest: a [`WalStore`] for the engine.
//!
//! The WAL is a directory of append-only files named by the first sequence
//! number they hold. Each engine append (one commit group) is one record:
//! `u32 length | u32 CRC32 | JSON array of CommittedEvent`, little endian.
//! [`WalStore::append`] only writes to the OS; the group-commit writer calls
//! [`ServerWal::sync`] once for every group (one `fdatasync` for all the
//! requests in it) before it answers them. A torn or corrupt last record is
//! cut off when the WAL is read back.
//!
//! The manifest is saved to disk only when something other than `head_seq`
//! changed (a flush, a compaction, an index merge): reopen replays the WAL
//! from `flushed_seq` and recovers the head from the events, so saving every
//! commit's new head would only cost an fsync and a rename per group.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use syncbase_core::{CommittedEvent, Error, Manifest, Result, WalStore};

/// A WAL file is closed and a new one started once it holds this many bytes.
const ROTATE_BYTES: u64 = 16 << 20;
const HEADER: usize = 8;

#[derive(Clone)]
pub struct ServerWal {
    inner: Arc<Inner>,
}

struct Inner {
    dir: PathBuf,
    manifest_path: PathBuf,
    files: Mutex<Files>,
    /// The manifest as last written to disk, with `head_seq` 0.
    saved: Mutex<Option<Manifest>>,
}

#[derive(Default)]
struct Files {
    /// `(first seq, path)` of every WAL file, oldest first; the last is open.
    list: Vec<(u64, PathBuf)>,
    current: Option<Arc<File>>,
    current_len: u64,
    /// Highest seq appended.
    last_seq: u64,
}

fn io(ctx: &Path, e: std::io::Error) -> Error {
    Error::Storage(format!("{}: {e}", ctx.display()))
}

fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)
        .and_then(|f| f.sync_all())
        .map_err(|e| io(dir, e))
}

impl ServerWal {
    /// Open the WAL of `root` (`root/wal/*.wal`, `root/manifest.json`).
    pub fn open(root: &Path) -> Result<Self> {
        let dir = root.join("wal");
        fs::create_dir_all(&dir).map_err(|e| io(&dir, e))?;
        let mut list = Vec::new();
        for entry in fs::read_dir(&dir).map_err(|e| io(&dir, e))? {
            let path = entry.map_err(|e| io(&dir, e))?.path();
            let first = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_suffix(".wal"))
                .and_then(|n| n.parse::<u64>().ok());
            if let Some(first) = first {
                list.push((first, path));
            }
        }
        list.sort();
        Ok(Self {
            inner: Arc::new(Inner {
                dir,
                manifest_path: root.join("manifest.json"),
                files: Mutex::new(Files {
                    list,
                    ..Files::default()
                }),
                saved: Mutex::new(None),
            }),
        })
    }

    /// Make every append so far durable (`fdatasync`). Called without the
    /// engine lock: appends of the next group go on meanwhile.
    pub fn sync(&self) -> Result<()> {
        let file = self.inner.files.lock().current.clone();
        match file {
            Some(f) => f.sync_data().map_err(|e| io(&self.inner.dir, e)),
            None => Ok(()),
        }
    }

    /// Every valid record of `path`; a torn or corrupt tail is cut off when
    /// `last` (the newest file), an error otherwise.
    fn read_file(path: &Path, last: bool) -> Result<Vec<CommittedEvent>> {
        let bytes = match fs::read(path) {
            Ok(b) => b,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(io(path, e)),
        };
        let mut events = Vec::new();
        let mut at = 0usize;
        while at < bytes.len() {
            let record = (|| {
                let header = bytes.get(at..at + HEADER)?;
                let len = u32::from_le_bytes(header[..4].try_into().ok()?) as usize;
                let crc = u32::from_le_bytes(header[4..].try_into().ok()?);
                let payload = bytes.get(at + HEADER..at + HEADER + len)?;
                (crc32fast::hash(payload) == crc).then_some(payload)
            })();
            let Some(payload) = record else {
                if !last {
                    return Err(Error::CorruptSegment(format!(
                        "corrupt WAL record at {at} in {}",
                        path.display()
                    )));
                }
                let f = OpenOptions::new()
                    .write(true)
                    .open(path)
                    .map_err(|e| io(path, e))?;
                f.set_len(at as u64).map_err(|e| io(path, e))?;
                f.sync_all().map_err(|e| io(path, e))?;
                break;
            };
            let batch: Vec<CommittedEvent> =
                serde_json::from_slice(payload).map_err(|e| Error::Serialization(e.to_string()))?;
            events.extend(batch);
            at += HEADER + payload.len();
        }
        Ok(events)
    }
}

impl WalStore for ServerWal {
    fn append(&self, events: &[CommittedEvent]) -> Result<()> {
        let Some(first) = events.first() else {
            return Ok(());
        };
        let payload =
            serde_json::to_vec(events).map_err(|e| Error::Serialization(e.to_string()))?;
        let mut record = Vec::with_capacity(HEADER + payload.len());
        record.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        record.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        record.extend_from_slice(&payload);

        let mut files = self.inner.files.lock();
        if files.current.is_some() && files.current_len >= ROTATE_BYTES {
            // The closed file must be durable before the next sync covers only the new one.
            if let Some(f) = files.current.take() {
                f.sync_data().map_err(|e| io(&self.inner.dir, e))?;
            }
        }
        if files.current.is_none() {
            // Appends after a reopen go to a fresh file (never onto a torn tail).
            let path = self.inner.dir.join(format!("{:020}.wal", first.seq));
            let f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .map_err(|e| io(&path, e))?;
            sync_dir(&self.inner.dir)?;
            // A file whose torn tail was cut off can get the same name again.
            if files.list.last().map(|(_, p)| p) != Some(&path) {
                files.list.push((first.seq, path));
            }
            files.current = Some(Arc::new(f));
            files.current_len = 0;
        }
        let f = files.current.as_ref().expect("open WAL file");
        (&**f)
            .write_all(&record)
            .map_err(|e| io(&self.inner.dir, e))?;
        files.current_len += record.len() as u64;
        files.last_seq = files.last_seq.max(events.last().map_or(0, |e| e.seq));
        Ok(())
    }

    fn read_from(&self, after_seq: u64) -> Result<Vec<CommittedEvent>> {
        let mut files = self.inner.files.lock();
        let n = files.list.len();
        let mut out = Vec::new();
        for (i, (_, path)) in files.list.iter().enumerate() {
            // A file whose successor starts at or below `after_seq + 1` holds nothing newer.
            if files
                .list
                .get(i + 1)
                .is_some_and(|(next, _)| *next <= after_seq + 1)
            {
                continue;
            }
            out.extend(
                Self::read_file(path, i + 1 == n)?
                    .into_iter()
                    .filter(|e| e.seq > after_seq),
            );
        }
        if let Some(last) = out.last() {
            files.last_seq = files.last_seq.max(last.seq);
        }
        Ok(out)
    }

    fn trim_up_to(&self, seq: u64) -> Result<()> {
        let mut files = self.inner.files.lock();
        let mut keep = Vec::with_capacity(files.list.len());
        let list = std::mem::take(&mut files.list);
        let n = list.len();
        let everything = seq >= files.last_seq;
        for (i, (first, path)) in list.iter().enumerate() {
            let is_last = i + 1 == n;
            // Every event of a closed file is below the next file's first seq.
            let covered = match list.get(i + 1) {
                Some((next, _)) => *next <= seq + 1,
                None => everything && files.last_seq > 0,
            };
            if covered {
                if is_last {
                    files.current = None;
                    files.current_len = 0;
                }
                match fs::remove_file(path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == ErrorKind::NotFound => {}
                    Err(e) => return Err(io(path, e)),
                }
            } else {
                keep.push((*first, path.clone()));
            }
        }
        files.list = keep;
        Ok(())
    }

    fn load_manifest(&self) -> Result<Manifest> {
        let path = &self.inner.manifest_path;
        let manifest = match fs::read(path) {
            Ok(bytes) => {
                serde_json::from_slice(&bytes).map_err(|e| Error::Serialization(e.to_string()))?
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Manifest::default(),
            Err(e) => return Err(io(path, e)),
        };
        *self.inner.saved.lock() = Some(Manifest {
            head_seq: 0,
            ..manifest.clone()
        });
        Ok(manifest)
    }

    fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        let mut saved = self.inner.saved.lock();
        let same = saved.as_ref().is_some_and(|s| {
            Manifest {
                head_seq: 0,
                ..manifest.clone()
            } == *s
        });
        if same {
            return Ok(());
        }
        let path = &self.inner.manifest_path;
        let tmp = path.with_extension("json.tmp");
        let bytes =
            serde_json::to_vec(manifest).map_err(|e| Error::Serialization(e.to_string()))?;
        (|| -> std::io::Result<()> {
            let mut f = File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
            fs::rename(&tmp, path)
        })()
        .map_err(|e| io(path, e))?;
        if let Some(parent) = path.parent() {
            sync_dir(parent)?;
        }
        *saved = Some(Manifest {
            head_seq: 0,
            ..manifest.clone()
        });
        Ok(())
    }
}
