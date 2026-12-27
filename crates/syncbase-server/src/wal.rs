//! The server's local hot WAL and manifest: a [`WalStore`] for the engine.
//!
//! The WAL is a directory of append-only files named by the first sequence
//! number they hold. Each engine append (one commit group) is one record:
//! `u32 length | u32 CRC32 | payload`, little endian. The payload is a
//! binary event list (see [`encode_events`]) that starts with
//! [`EVENTS_MAGIC`]; WAL files written before it hold a JSON array of
//! `CommittedEvent` (`[` first), which still reads back. A file is
//! zero-filled ahead of its records, [`PREALLOC_BYTES`] at a time, so most
//! records change no file size and their `fdatasync` flushes data blocks
//! only (about a third of the cost of one that grows the file); a zero
//! length ends a file's records.
//!
//! [`WalStore::append`] only writes to the OS; the group-commit syncer calls
//! [`ServerWal::sync`] once for every group (one `fdatasync` for all the
//! requests in it) before it answers them. A torn or corrupt last record is
//! cut off when the WAL is read back.
//!
//! Before a WAL file is deleted, the client event ids of its events are saved in
//! `ids/` (`src/ids.rs`).
//!
//! The manifest is saved to disk only when something other than `head_seq`
//! changed (a flush, a compaction, an index merge): reopen replays the WAL
//! from `flushed_seq` and recovers the head from the events, so saving every
//! commit's new head would only cost an fsync and a rename per group.
//!
//! A step of a background job runs under the engine's lock and syncs nothing: the
//! job thread syncs its objects, saves its manifest, and then deletes and trims
//! what that no longer needs, between two steps ([`Later`]). In memory the job is
//! published before its manifest is on the disk; a crash in between opens the old
//! manifest, whose objects and log are still there.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::{
    create_dir_durable, CommittedEvent, Error, Manifest, MutationOp, Result, RowKey, Value,
    WalStore,
};

use crate::ids::SavedIds;

/// A WAL file is closed and a new one started once it holds this many bytes.
const ROTATE_BYTES: u64 = 16 << 20;
/// A WAL file is zero-filled this far ahead of its records.
pub const PREALLOC_BYTES: u64 = 4 << 20;
const HEADER: usize = 8;
/// First bytes of a binary event list (a JSON array starts with `[`).
pub const EVENTS_MAGIC: &[u8; 4] = b"SBE\x04";

/// What the server knows of a committed event beyond the event: the row's
/// sync groups after it, and each row's audience before and after. Kept in the WAL record, so
/// `/sync/delta` read back from the WAL still filters and evicts.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EventGroups {
    pub after: Vec<String>,
    pub routes: Vec<Route>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Route {
    pub key: RowKey,
    pub before: Option<Audience>,
    pub after: Audience,
    pub full: Option<MutationOp>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Audience {
    pub groups: Vec<String>,
    pub hashes: Vec<u32>,
}

fn read_audience(r: &mut BinReader<'_>) -> Result<Audience> {
    let groups = read_strs(r)?;
    let mut hashes = Vec::new();
    for _ in 0..r.read_varint()? {
        hashes.push(r.read_u32()?);
    }
    Ok(Audience { groups, hashes })
}

/// Events of the log, in order.
pub type Logged = Vec<(CommittedEvent, Option<EventGroups>)>;

#[derive(Clone)]
pub struct ServerWal {
    inner: Arc<Inner>,
}

struct Inner {
    dir: PathBuf,
    objects: PathBuf,
    manifest_path: PathBuf,
    /// `fdatasync` in [`ServerWal::sync`] (`--wal-fsync`).
    fsync: bool,
    /// [`ROTATE_BYTES`].
    rotate: u64,
    files: Mutex<Files>,
    /// Taken before `ids`, and never by an append: a save syncs.
    saved_ids: Mutex<SavedIds>,
    ids: Mutex<Ids>,
    /// Groups of events about to be appended, by seq ([`ServerWal::stage_groups`]).
    pending: Mutex<HashMap<u64, EventGroups>>,
    /// The manifest as last written to disk, or as [`Later`] has it (`head_seq` aside).
    saved: Mutex<Option<Manifest>>,
    /// Held while the manifest is written.
    writing: Mutex<()>,
    later: Mutex<Later>,
    #[cfg(test)]
    faults: Faults,
}

/// What a step of a job has yet to do on the disk. It runs under the engine's
/// lock, where every commit and read would wait for a sync: the job thread does
/// these when it has let go of the lock, in the order of the fields, and before
/// the next step.
#[derive(Default)]
struct Later {
    /// A step runs.
    step: bool,
    /// Objects written and not synced. No manifest names them.
    files: Vec<(String, File)>,
    manifest: Option<Vec<u8>>,
    /// Objects that the manifest no longer names.
    deletes: Vec<String>,
    trim: Option<u64>,
}

fn broken() -> Error {
    Error::Storage("the log could not be synced; restart the server".into())
}

/// What a test makes go wrong on the disk.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Faults {
    /// Bytes the log can still write; the write past them stops short and fails.
    pub room: Mutex<Option<usize>>,
    /// The next sync fails.
    pub sync: std::sync::atomic::AtomicBool,
    /// A sync waits while a test holds this.
    pub hold: Mutex<()>,
    /// The same for the syncs of jobs.
    pub hold_jobs: Mutex<()>,
    /// The sync of a job that fails, counted down from here (0: none).
    pub job_sync: std::sync::atomic::AtomicUsize,
}

impl Inner {
    fn write_at(&self, f: &File, bytes: &[u8], at: u64) -> std::io::Result<()> {
        #[cfg(test)]
        if let Some(room) = self.faults.room.lock().as_mut() {
            if bytes.len() > *room {
                f.write_all_at(&bytes[..*room], at)?;
                *room = 0;
                return Err(ErrorKind::StorageFull.into());
            }
            *room -= bytes.len();
        }
        f.write_all_at(bytes, at)
    }

    /// `fdatasync` a file of the log.
    fn sync_data(&self, f: &File) -> Result<()> {
        #[cfg(test)]
        {
            let _held = self.faults.hold.lock();
            if self
                .faults
                .sync
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(io(&self.dir, ErrorKind::Other.into()));
            }
        }
        f.sync_data().map_err(|e| io(&self.dir, e))
    }

    /// `fsync` a file that a job wrote.
    fn sync_job(&self, f: &File) -> std::io::Result<()> {
        #[cfg(test)]
        {
            let _held = self.faults.hold_jobs.lock();
            let left = &self.faults.job_sync;
            let n = left.load(std::sync::atomic::Ordering::SeqCst);
            left.store(n.saturating_sub(1), std::sync::atomic::Ordering::SeqCst);
            if n == 1 {
                return Err(ErrorKind::Other.into());
            }
        }
        f.sync_all()
    }

    /// Zero-fill `f` from `from` to the next [`PREALLOC_BYTES`] boundary at or
    /// past `end`; returns the new end (the next `fdatasync` makes its size durable).
    fn zero_fill(&self, f: &File, from: u64, end: u64) -> std::io::Result<u64> {
        let to = end.div_ceil(PREALLOC_BYTES).max(1) * PREALLOC_BYTES;
        let zeros = vec![0u8; 1 << 20];
        let mut at = from;
        while at < to {
            let n = (to - at).min(zeros.len() as u64) as usize;
            self.write_at(f, &zeros[..n], at)?;
            at += n as u64;
        }
        Ok(to)
    }
}

/// The client event ids of the workspace's commits.
struct Ids {
    /// What was saved when the log was opened ([`ServerWal::saved_ids`]).
    old: Vec<(u64, String)>,
    /// Those of the events in the WAL, by seq.
    logged: VecDeque<(u64, String)>,
}

#[derive(Default)]
struct Files {
    /// `(first seq, path)` of every WAL file, oldest first; the last is open.
    list: Vec<(u64, PathBuf)>,
    current: Option<Arc<File>>,
    current_len: u64,
    /// How far the open file is zero-filled.
    allocated: u64,
    /// A write to the open file failed: what follows `current_len` is not zero.
    torn: bool,
    /// Highest seq appended.
    last_seq: u64,
    /// A sync failed. The kernel may have dropped what it could not write, so a
    /// later sync that succeeds proves nothing: the log takes no more until it
    /// is opened again and read back from the disk.
    broken: bool,
}

pub(crate) fn io(ctx: &Path, e: std::io::Error) -> Error {
    Error::Storage(format!("{}: {e}", ctx.display()))
}

/// Put a file with `bytes` in the place of `path`, once it is on the disk.
fn replace(path: &Path, bytes: &[u8], sync: impl Fn(&File) -> std::io::Result<()>) -> Result<()> {
    let tmp = path.with_extension("tmp");
    (|| -> std::io::Result<()> {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        sync(&f)?;
        fs::rename(&tmp, path)
    })()
    .map_err(|e| io(path, e))?;
    path.parent().map_or(Ok(()), sync_path)
}

/// The random ID of the data in `root`, from when it was made. A client that has rows of other
/// data, which was lost, sees by it that its sequence numbers count something else.
pub(crate) fn data_id(root: &Path) -> Result<String> {
    let path = root.join("data-id");
    match fs::read_to_string(&path) {
        Ok(id) => Ok(id),
        Err(e) if e.kind() == ErrorKind::NotFound => {
            let random = || RandomState::new().build_hasher().finish();
            let id = format!("{:016x}{:016x}", random(), random());
            replace(&path, id.as_bytes(), File::sync_all)?;
            Ok(id)
        }
        Err(e) => Err(io(&path, e)),
    }
}

pub(crate) fn sync_path(path: &Path) -> Result<()> {
    #[cfg(test)]
    tests::SYNCED.with(|s| s.borrow_mut().push(path.to_path_buf()));
    File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(|e| io(path, e))
}

impl ServerWal {
    /// Open the WAL of `root` (`root/wal/*.wal`, `root/manifest.json`);
    /// `fsync: false` makes [`Self::sync`] a no-op (relaxed durability).
    pub fn open(root: &Path, fsync: bool) -> Result<Self> {
        let dir = root.join("wal");
        create_dir_durable(&dir)?;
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
        if fsync {
            // The process that wrote them may have died before it synced the last.
            for (_, path) in &list {
                sync_path(path)?;
            }
        }
        let (saved, old) = SavedIds::open(root)?;
        Ok(Self {
            inner: Arc::new(Inner {
                dir,
                objects: root.join("objects"),
                manifest_path: root.join("manifest.json"),
                fsync,
                rotate: ROTATE_BYTES,
                files: Mutex::new(Files {
                    list,
                    ..Files::default()
                }),
                saved_ids: Mutex::new(saved),
                ids: Mutex::new(Ids {
                    old,
                    logged: VecDeque::new(),
                }),
                pending: Mutex::new(HashMap::new()),
                saved: Mutex::new(None),
                writing: Mutex::new(()),
                later: Mutex::new(Later::default()),
                #[cfg(test)]
                faults: Faults::default(),
            }),
        })
    }

    /// Make every append so far durable (`fdatasync`). Called without the
    /// engine lock: appends of the next group go on meanwhile.
    pub fn sync(&self) -> Result<()> {
        if !self.inner.fsync {
            return Ok(());
        }
        let file = self.inner.files.lock().current.clone();
        let synced = file.map_or(Ok(()), |f| self.inner.sync_data(&f));
        let mut files = self.inner.files.lock();
        files.broken |= synced.is_err();
        synced?;
        // An append that closed the file may have failed to sync it, and heard
        // of the error in place of this call.
        if files.broken {
            return Err(broken());
        }
        Ok(())
    }

    /// Whether a step of a job runs, which leaves its work on the disk for
    /// [`Self::sync_objects`] and [`Self::finish_step`].
    pub(crate) fn set_step(&self, runs: bool) {
        self.inner.later.lock().step = runs;
    }

    /// Whether an object is to be deleted later.
    pub(crate) fn delete_later(&self, key: &str) -> bool {
        let mut later = self.inner.later.lock();
        later.files.retain(|(k, _)| k != key);
        if later.step {
            later.deletes.push(key.to_string());
        }
        later.step
    }

    pub(crate) fn sync_later(&self, key: &str, f: File) {
        let mut later = self.inner.later.lock();
        // A new object may take the name of one that is still to go.
        later.deletes.retain(|k| k != key);
        later.files.push((key.to_string(), f));
    }

    /// Make the objects written so far durable. After an error they may not be.
    pub(crate) fn sync_objects(&self) -> Result<()> {
        let files = std::mem::take(&mut self.inner.later.lock().files);
        if files.is_empty() {
            return Ok(());
        }
        let dir = &self.inner.objects;
        for (_, f) in &files {
            self.inner.sync_job(f).map_err(|e| io(dir, e))?;
        }
        sync_path(dir)
    }

    /// Do what the last step left, once its objects are durable. A manifest that
    /// cannot be saved stays for the next call: until then the one on the disk
    /// has its objects, and the log every event since.
    pub(crate) fn finish_step(&self, delete: impl Fn(&str)) -> Result<()> {
        {
            let _writing = self.inner.writing.lock();
            let bytes = self.inner.later.lock().manifest.clone();
            if let Some(bytes) = bytes {
                self.write_manifest(&bytes)?;
                self.inner.later.lock().manifest = None;
            }
        }
        let (deletes, trim) = {
            let mut later = self.inner.later.lock();
            (std::mem::take(&mut later.deletes), later.trim.take())
        };
        deletes.iter().for_each(|key| delete(key));
        trim.map_or(Ok(()), |seq| self.inner.trim(seq))
    }

    /// The manifest covers events that may only be in the log's file so far, and their
    /// client event ids are nowhere else: the log goes to the disk first.
    fn write_manifest(&self, bytes: &[u8]) -> Result<()> {
        self.sync()?;
        self.inner.write_manifest(bytes)
    }

    /// The newest event the log holds.
    pub fn last_seq(&self) -> u64 {
        self.inner.files.lock().last_seq
    }

    /// Whether a sync failed since the log was opened.
    pub fn is_broken(&self) -> bool {
        self.inner.files.lock().broken
    }

    #[cfg(test)]
    pub(crate) fn faults(&self) -> &Faults {
        &self.inner.faults
    }

    /// The client event ids of commits that had left the WAL when it was opened,
    /// oldest first, each with the seq of a commit no older than its own.
    pub fn saved_ids(&self) -> Vec<(u64, String)> {
        std::mem::take(&mut self.inner.ids.lock().old)
    }

    /// Keep the client event ids of an event of the WAL for when it leaves it.
    /// Called for each event that was there on opening; appends do it themselves.
    pub fn keep_ids(&self, ev: &CommittedEvent) {
        self.inner.ids.lock().keep(ev);
    }

    /// Record the groups of events the next appends write, by seq.
    pub fn stage_groups(&self, groups: impl IntoIterator<Item = (u64, EventGroups)>) {
        self.inner.pending.lock().extend(groups);
    }

    /// Drop staged groups no append took (the batch was refused).
    pub fn clear_staged(&self) {
        self.inner.pending.lock().clear();
    }

    /// The first seq the WAL holds, if any (`/sync/delta` reads back from it).
    pub fn first_seq(&self) -> Option<u64> {
        self.inner.files.lock().list.first().map(|(s, _)| *s)
    }

    /// Every event after `after_seq` with its groups (`None` for events of
    /// a JSON record). Cuts off the torn end of a log that was just opened.
    pub fn read_history(&self, after_seq: u64) -> Result<Logged> {
        let mut files = self.inner.files.lock();
        // The open file is never cut: its zeros are its end, not a torn record.
        let out = read_files(&files.after(after_seq), after_seq, files.current.is_none())?;
        if let Some((last, _)) = out.last() {
            files.last_seq = files.last_seq.max(last.seq);
        }
        Ok(out)
    }

    /// Every event after `after_seq`, or `None` if the log does not reach back
    /// to it. Appends and syncs go on meanwhile, so the end may be newer or
    /// older than an event that is under way.
    pub fn read_since(&self, after_seq: u64) -> Result<Option<Logged>> {
        let reaches = || self.first_seq().is_some_and(|first| first <= after_seq + 1);
        let files = self.inner.files.lock().after(after_seq);
        if !reaches() {
            return Ok(None);
        }
        let events = read_files(&files, after_seq, false);
        // A trim deletes the oldest files first: what it left must still reach the cursor.
        if !reaches() {
            return Ok(None);
        }
        events.map(Some)
    }
}

impl Ids {
    fn keep(&mut self, ev: &CommittedEvent) {
        if let Some(id) = &ev.client_event_id {
            self.logged.push_back((ev.seq, id.clone()));
        }
    }
}

impl Inner {
    /// Save the ids of events up to `seq`, which are about to leave the WAL.
    fn save_ids(&self, seq: u64) -> Result<()> {
        let mut saved = self.saved_ids.lock();
        let leaving: Vec<_> = {
            let logged = &mut self.ids.lock().logged;
            let n = logged.partition_point(|(s, _)| *s <= seq);
            logged.drain(..n).collect()
        };
        let result = saved.save(&leaving);
        if result.is_err() {
            let logged = &mut self.ids.lock().logged;
            leaving.into_iter().rev().for_each(|id| logged.push_front(id));
        }
        result
    }

    /// Delete the files that hold only events up to `seq`. Appends and syncs go
    /// on meanwhile.
    fn trim(&self, seq: u64) -> Result<()> {
        let (n, last) = self.files.lock().covered(seq);
        if n == 0 {
            return Ok(());
        }
        self.save_ids(last)?;
        let mut files = self.files.lock();
        // The open file may have got a newer event since.
        let (n, _) = files.covered(seq);
        for _ in 0..n {
            let path = &files.list[0].1;
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(io(path, e)),
            }
            files.list.remove(0);
            if files.list.is_empty() {
                files.current = None;
                files.current_len = 0;
                files.allocated = 0;
                files.torn = false;
            }
        }
        Ok(())
    }

    fn write_manifest(&self, bytes: &[u8]) -> Result<()> {
        replace(&self.manifest_path, bytes, |f| self.sync_job(f))
    }
}

impl Files {
    /// How many of the oldest files hold only events up to `seq`, and the last
    /// event of those.
    fn covered(&self, seq: u64) -> (usize, u64) {
        if self.last_seq > 0 && self.last_seq <= seq {
            return (self.list.len(), self.last_seq);
        }
        // Every event of a closed file is below the next file's first seq.
        let next = self.list.iter().skip(1).map(|(first, _)| *first);
        let n = next.take_while(|n| *n <= seq.saturating_add(1)).count();
        (
            n,
            self.list
                .get(n)
                .map_or(0, |(first, _)| first.saturating_sub(1)),
        )
    }

    /// The files that may hold events after `after_seq`.
    fn after(&self, after_seq: u64) -> Vec<PathBuf> {
        let next = self.list.iter().skip(1).map(|(first, _)| Some(*first));
        self.list
            .iter()
            .zip(next.chain([None]))
            .filter(|(_, next)| next.is_none_or(|n| n > after_seq + 1))
            .map(|((_, path), _)| path.clone())
            .collect()
    }
}

/// The events after `after_seq` of `files`, the last of which is the newest of
/// the log (and is cut after its last valid record when `cut`).
fn read_files(files: &[PathBuf], after_seq: u64, cut: bool) -> Result<Logged> {
    let mut out = Vec::new();
    for (i, path) in files.iter().enumerate() {
        let last = i + 1 == files.len();
        let events = read_file(path, last, cut && last)?;
        out.extend(events.into_iter().filter(|(e, _)| e.seq > after_seq));
    }
    Ok(out)
}

/// Every valid record of `path` with its groups. A zero length ends the
/// records (the zeros a file was filled with). A torn or corrupt record of
/// the newest file (`last`) ends them too, and is cut off when `cut`; in an
/// older file it is an error.
fn read_file(path: &Path, last: bool, cut: bool) -> Result<Logged> {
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
            (len > 0 && crc32fast::hash(payload) == crc).then_some(payload)
        })();
        let Some(payload) = record else {
            let zero_tail = bytes[at..].iter().all(|&b| b == 0);
            if zero_tail {
                break;
            }
            if !last {
                return Err(Error::CorruptSegment(format!(
                    "corrupt WAL record at {at} in {}",
                    path.display()
                )));
            }
            if cut {
                let f = OpenOptions::new()
                    .write(true)
                    .open(path)
                    .map_err(|e| io(path, e))?;
                f.set_len(at as u64).map_err(|e| io(path, e))?;
                f.sync_all().map_err(|e| io(path, e))?;
            }
            break;
        };
        events.extend(decode_payload(payload)?);
        at += HEADER + payload.len();
    }
    Ok(events)
}

/// One record's events: binary, or a JSON array of a WAL written before it.
pub fn decode_payload(payload: &[u8]) -> Result<Logged> {
    if let Some(events) = payload.strip_prefix(EVENTS_MAGIC) {
        return decode_events(events)
            .map(|evs| evs.into_iter().map(|(e, g)| (e, Some(g))).collect());
    }
    if payload.starts_with(&EVENTS_MAGIC[..3]) {
        return Err(Error::Validation(
            "the WAL was written by another version of the server: start with an empty data directory".into(),
        ));
    }
    let batch: Vec<CommittedEvent> =
        serde_json::from_slice(payload).map_err(|e| Error::Serialization(e.to_string()))?;
    Ok(batch.into_iter().map(|e| (e, None)).collect())
}

// ---------------------------------------------------------------------------
// Binary event lists
// ---------------------------------------------------------------------------

/// `EVENTS_MAGIC | varint count | event*`. An event is `varint seq`, the
/// optional client event id, the op, the optional `sync_groups` and
/// partition of the event, then the [`EventGroups`].
/// Strings are `u32 length | UTF-8`, values [`Value::encode`].
pub fn encode_events(
    w: &mut BinWriter,
    events: &[CommittedEvent],
    mut groups: impl FnMut(u64) -> Option<EventGroups>,
) {
    w.write_raw(EVENTS_MAGIC);
    w.write_varint(events.len() as u64);
    for ev in events {
        w.write_varint(ev.seq);
        opt_str(w, ev.client_event_id.as_deref());
        op(w, &ev.op);
        opt_strs(w, ev.sync_groups.as_deref());
        opt_str(w, ev.partition_id.as_deref());
        let g = groups(ev.seq).unwrap_or_default();
        strs(w, &g.after);
        w.write_varint(g.routes.len() as u64);
        for route in &g.routes {
            w.write_str(&route.key.model);
            w.write_str(&route.key.id);
            w.write_bool(route.before.is_some());
            for a in route.before.iter().chain([&route.after]) {
                strs(w, &a.groups);
                w.write_varint(a.hashes.len() as u64);
                for &h in &a.hashes {
                    w.write_u32(h);
                }
            }
            w.write_bool(route.full.is_some());
            if let Some(full) = &route.full {
                op(w, full);
            }
        }
    }
}

fn decode_events(bytes: &[u8]) -> Result<Vec<(CommittedEvent, EventGroups)>> {
    let mut r = BinReader::new(bytes);
    let n = r.read_varint()? as usize;
    let mut out = Vec::with_capacity(n.min(r.remaining()));
    for _ in 0..n {
        let seq = r.read_varint()?;
        let client_event_id = read_opt_str(&mut r)?;
        let op = read_op(&mut r)?;
        let mut ev = CommittedEvent::new(seq, client_event_id, op);
        ev.sync_groups = read_opt_strs(&mut r)?;
        ev.partition_id = read_opt_str(&mut r)?;
        let after = read_strs(&mut r)?;
        let mut routes = Vec::new();
        for _ in 0..r.read_varint()? {
            let key = RowKey::new(r.read_str()?, r.read_str()?);
            let before = r.read_bool()?.then(|| read_audience(&mut r)).transpose()?;
            let after = read_audience(&mut r)?;
            let full = r.read_bool()?.then(|| read_op(&mut r)).transpose()?;
            routes.push(Route {
                key,
                before,
                after,
                full,
            });
        }
        out.push((ev, EventGroups { after, routes }));
    }
    if r.remaining() != 0 {
        return Err(Error::CorruptSegment(
            "trailing bytes after WAL events".into(),
        ));
    }
    Ok(out)
}

fn opt_str(w: &mut BinWriter, s: Option<&str>) {
    match s {
        Some(s) => {
            w.write_u8(1);
            w.write_str(s);
        }
        None => w.write_u8(0),
    }
}

fn strs(w: &mut BinWriter, items: &[String]) {
    w.write_varint(items.len() as u64);
    for s in items {
        w.write_str(s);
    }
}

fn opt_strs(w: &mut BinWriter, items: Option<&[String]>) {
    match items {
        Some(items) => {
            w.write_u8(1);
            strs(w, items);
        }
        None => w.write_u8(0),
    }
}

fn fields(w: &mut BinWriter, f: &BTreeMap<String, Value>) {
    w.write_varint(f.len() as u64);
    for (k, v) in f {
        w.write_str(k);
        v.encode(w);
    }
}

const OP_PUT: u8 = 0;
const OP_PATCH: u8 = 1;
const OP_DELETE: u8 = 2;
const OP_CRDT_UPDATE: u8 = 3;
const OP_CRDT_CHECKPOINT: u8 = 4;
const OP_COMMAND: u8 = 5;
const OP_BATCH: u8 = 6;

fn op(w: &mut BinWriter, o: &MutationOp) {
    match o {
        MutationOp::Put {
            model,
            id,
            fields: f,
            sync_groups,
        } => {
            w.write_u8(OP_PUT);
            w.write_str(model);
            w.write_str(id);
            fields(w, f);
            strs(w, sync_groups);
        }
        MutationOp::Patch {
            model,
            id,
            fields: f,
            sync_groups,
        } => {
            w.write_u8(OP_PATCH);
            w.write_str(model);
            w.write_str(id);
            fields(w, f);
            opt_strs(w, sync_groups.as_deref());
        }
        MutationOp::Delete {
            model,
            id,
            sync_groups,
        } => {
            w.write_u8(OP_DELETE);
            w.write_str(model);
            w.write_str(id);
            opt_strs(w, sync_groups.as_deref());
        }
        MutationOp::CrdtUpdate {
            model,
            id,
            field,
            update,
            sync_groups,
        } => {
            w.write_u8(OP_CRDT_UPDATE);
            w.write_str(model);
            w.write_str(id);
            w.write_str(field);
            w.write_bytes(update);
            opt_strs(w, sync_groups.as_deref());
        }
        MutationOp::CrdtCheckpoint {
            model,
            id,
            field,
            checkpoint,
            covered_seq,
            sync_groups,
        } => {
            w.write_u8(OP_CRDT_CHECKPOINT);
            w.write_str(model);
            w.write_str(id);
            w.write_str(field);
            w.write_bytes(checkpoint);
            w.write_varint(*covered_seq);
            opt_strs(w, sync_groups.as_deref());
        }
        MutationOp::Command {
            name,
            model,
            id,
            payload,
            sync_groups,
        } => {
            w.write_u8(OP_COMMAND);
            w.write_str(model);
            w.write_str(id);
            w.write_str(name);
            payload.encode(w);
            opt_strs(w, sync_groups.as_deref());
        }
        MutationOp::Batch {
            model,
            id,
            ops,
            sync_groups,
        } => {
            w.write_u8(OP_BATCH);
            w.write_str(model);
            w.write_str(id);
            w.write_varint(ops.len() as u64);
            for o in ops {
                op(w, o);
            }
            opt_strs(w, sync_groups.as_deref());
        }
    }
}

fn read_opt_str(r: &mut BinReader<'_>) -> Result<Option<String>> {
    Ok(if r.read_bool()? {
        Some(r.read_str()?)
    } else {
        None
    })
}

fn read_strs(r: &mut BinReader<'_>) -> Result<Vec<String>> {
    let n = r.read_varint()? as usize;
    let mut out = Vec::with_capacity(n.min(r.remaining() / 4));
    for _ in 0..n {
        out.push(r.read_str()?);
    }
    Ok(out)
}

fn read_opt_strs(r: &mut BinReader<'_>) -> Result<Option<Vec<String>>> {
    Ok(if r.read_bool()? {
        Some(read_strs(r)?)
    } else {
        None
    })
}

fn read_fields(r: &mut BinReader<'_>) -> Result<BTreeMap<String, Value>> {
    let n = r.read_varint()? as usize;
    let mut out = BTreeMap::new();
    for _ in 0..n {
        let k = r.read_str()?;
        out.insert(k, Value::decode(r)?);
    }
    Ok(out)
}

fn read_op(r: &mut BinReader<'_>) -> Result<MutationOp> {
    let tag = r.read_u8()?;
    let model = r.read_str()?;
    let id = r.read_str()?;
    Ok(match tag {
        OP_PUT => MutationOp::Put {
            model,
            id,
            fields: read_fields(r)?,
            sync_groups: read_strs(r)?,
        },
        OP_PATCH => MutationOp::Patch {
            model,
            id,
            fields: read_fields(r)?,
            sync_groups: read_opt_strs(r)?,
        },
        OP_DELETE => MutationOp::Delete {
            model,
            id,
            sync_groups: read_opt_strs(r)?,
        },
        OP_CRDT_UPDATE => MutationOp::CrdtUpdate {
            model,
            id,
            field: r.read_str()?,
            update: r.read_bytes()?,
            sync_groups: read_opt_strs(r)?,
        },
        OP_CRDT_CHECKPOINT => MutationOp::CrdtCheckpoint {
            model,
            id,
            field: r.read_str()?,
            checkpoint: r.read_bytes()?,
            covered_seq: r.read_varint()?,
            sync_groups: read_opt_strs(r)?,
        },
        OP_COMMAND => MutationOp::Command {
            name: r.read_str()?,
            model,
            id,
            payload: Value::decode(r)?,
            sync_groups: read_opt_strs(r)?,
        },
        OP_BATCH => {
            let n = r.read_varint()? as usize;
            let mut ops = Vec::with_capacity(n.min(r.remaining()));
            for _ in 0..n {
                ops.push(read_op(r)?);
            }
            MutationOp::Batch {
                model,
                id,
                ops,
                sync_groups: read_opt_strs(r)?,
            }
        }
        tag => {
            return Err(Error::InvalidTag {
                context: "WAL op",
                tag,
            })
        }
    })
}

impl WalStore for ServerWal {
    fn append(&self, events: &[CommittedEvent]) -> Result<()> {
        let Some(first) = events.first() else {
            return Ok(());
        };
        // `u32 length | u32 CRC32 | payload`, the header filled in once the payload is written.
        let mut w = BinWriter::with_capacity(HEADER + 64 + events.len() * 256);
        w.write_raw(&[0; HEADER]);
        {
            let mut pending = self.inner.pending.lock();
            encode_events(&mut w, events, |seq| pending.remove(&seq));
        }
        let mut record = w.into_bytes();
        let payload_len = record.len() - HEADER;
        let crc = crc32fast::hash(&record[HEADER..]);
        record[..4].copy_from_slice(&(payload_len as u32).to_le_bytes());
        record[4..HEADER].copy_from_slice(&crc.to_le_bytes());

        let mut files = self.inner.files.lock();
        if files.broken {
            return Err(broken());
        }
        if files.torn {
            // Cut off what a failed write left: once the log goes on in another
            // file, it would be a corrupt record of an older one.
            if let Some(f) = &files.current {
                f.set_len(files.current_len)
                    .map_err(|e| io(&self.inner.dir, e))?;
            }
            files.allocated = files.current_len;
            files.torn = false;
        }
        if files.current.is_some() && files.current_len >= self.inner.rotate {
            // The closed file must be durable before the next sync covers only the new one.
            if let Some(f) = files.current.take() {
                let synced = self.inner.sync_data(&f);
                files.broken = synced.is_err();
                synced?;
            }
        }
        if files.current.is_none() {
            // Appends after a reopen go to a fresh file (never onto a torn tail).
            let path = self.inner.dir.join(format!("{:020}.wal", first.seq));
            let f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&path)
                .map_err(|e| io(&path, e))?;
            sync_path(&self.inner.dir)?;
            // A file whose torn tail was cut off can get the same name again.
            if files.list.last().map(|(_, p)| p) != Some(&path) {
                files.list.push((first.seq, path));
            }
            files.current = Some(Arc::new(f));
            files.current_len = 0;
            files.allocated = 0;
        }
        let at = files.current_len;
        let end = at + record.len() as u64;
        let f = files.current.clone().expect("open WAL file");
        files.torn = true;
        if self.inner.fsync && end > files.allocated {
            files.allocated = self
                .inner
                .zero_fill(&f, files.allocated, end)
                .map_err(|e| io(&self.inner.dir, e))?;
        }
        self.inner
            .write_at(&f, &record, at)
            .map_err(|e| io(&self.inner.dir, e))?;
        files.torn = false;
        files.current_len += record.len() as u64;
        files.last_seq = files.last_seq.max(events.last().map_or(0, |e| e.seq));
        drop(files);
        let mut ids = self.inner.ids.lock();
        events.iter().for_each(|ev| ids.keep(ev));
        Ok(())
    }

    fn read_from(&self, after_seq: u64) -> Result<Vec<CommittedEvent>> {
        Ok(self
            .read_history(after_seq)?
            .into_iter()
            .map(|(e, _)| e)
            .collect())
    }

    fn trim_up_to(&self, seq: u64) -> Result<()> {
        let mut later = self.inner.later.lock();
        if later.step {
            later.trim = Some(seq);
            return Ok(());
        }
        drop(later);
        self.inner.trim(seq)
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
        *self.inner.saved.lock() = Some(manifest.clone());
        Ok(manifest)
    }

    fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        let mut saved = self.inner.saved.lock();
        // Compared as saved but for the head (every commit group gets here: no clone).
        if let Some(s) = saved.as_mut() {
            s.head_seq = manifest.head_seq;
        }
        if saved.as_ref() == Some(manifest) {
            return Ok(());
        }
        let bytes =
            serde_json::to_vec(manifest).map_err(|e| Error::Serialization(e.to_string()))?;
        // It may name them.
        self.sync_objects()?;
        let mut later = self.inner.later.lock();
        if later.step {
            later.manifest = Some(bytes);
        } else {
            drop(later);
            let _writing = self.inner.writing.lock();
            self.write_manifest(&bytes)?;
            self.inner.later.lock().manifest = None;
        }
        *saved = Some(manifest.clone());
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::cell::RefCell;

    thread_local! {
        /// Every directory, and log file on opening, this thread synced.
        pub static SYNCED: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
    }

    pub fn temp(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("sb-wal-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        p
    }

    fn event(seq: u64, id: &str) -> CommittedEvent {
        let op = MutationOp::Delete {
            model: "M".into(),
            id: id.into(),
            sync_groups: None,
        };
        CommittedEvent::new(seq, Some(format!("c{seq}")), op)
    }

    /// Bytes after the last record must not outlive the next append: in a file
    /// that is not the newest one they are corruption, and the log stays shut.
    #[test]
    fn what_a_failed_write_left_is_gone_when_the_log_goes_on_in_another_file() {
        let dir = temp("torn");
        let long = "x".repeat(400);
        // The failed write stops in its header, in its payload, or in the zeros before it.
        for (fsync, room) in [
            (false, 5),
            (false, 300),
            (true, 3_000_000),
            (true, (4 << 20) + 300),
        ] {
            let _ = fs::remove_dir_all(&dir);
            {
                let mut wal = ServerWal::open(&dir, fsync).unwrap();
                Arc::get_mut(&mut wal.inner).unwrap().rotate = 1;
                *wal.inner.faults.room.lock() = Some(room);
                assert!(wal.append(&[event(1, &long)]).is_err());
                *wal.inner.faults.room.lock() = None;
                for seq in 1..6 {
                    wal.append(&[event(seq, "b")]).unwrap();
                }
                assert_eq!(wal.inner.files.lock().list.len(), 5);
            }
            let wal = ServerWal::open(&dir, fsync).unwrap();
            let seqs: Vec<u64> = wal.read_from(0).unwrap().iter().map(|e| e.seq).collect();
            assert_eq!(seqs, [1, 2, 3, 4, 5], "{fsync} {room}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn after_a_failed_sync_the_log_takes_nothing_until_it_is_opened_again() {
        let dir = temp("broken");
        // The sync of a group, or that of a file that is full.
        for rotate in [ROTATE_BYTES, 1] {
            let _ = fs::remove_dir_all(&dir);
            let mut wal = ServerWal::open(&dir, true).unwrap();
            Arc::get_mut(&mut wal.inner).unwrap().rotate = rotate;
            wal.append(&[event(1, "a")]).unwrap();
            wal.faults()
                .sync
                .store(true, std::sync::atomic::Ordering::SeqCst);
            if rotate == 1 {
                assert!(wal.append(&[event(2, "b")]).is_err());
            } else {
                assert!(wal.sync().is_err());
            }
            assert!(wal.is_broken() && wal.sync().is_err());
            assert!(wal.append(&[event(2, "b")]).is_err());
            let wal = ServerWal::open(&dir, true).unwrap();
            assert_eq!(wal.read_from(0).unwrap().len(), 1);
            wal.append(&[event(2, "b")]).unwrap();
            wal.sync().unwrap();
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_trim_that_fails_keeps_what_it_did_not_delete() {
        let dir = temp("trim");
        let mut wal = ServerWal::open(&dir, false).unwrap();
        Arc::get_mut(&mut wal.inner).unwrap().rotate = 1;
        for seq in 1..5 {
            wal.append(&[event(seq, "a")]).unwrap();
        }
        // The third file cannot be deleted.
        let third = dir.join(format!("wal/{:020}.wal", 3));
        let held = fs::read(&third).unwrap();
        fs::remove_file(&third).unwrap();
        fs::create_dir(&third).unwrap();
        wal.trim_up_to(4).unwrap_err();
        fs::remove_dir(&third).unwrap();
        fs::write(&third, held).unwrap();
        // The log says what it still has, and no more.
        assert_eq!(wal.first_seq(), Some(3));
        assert!(wal.read_since(1).unwrap().is_none());
        assert_eq!(wal.read_since(2).unwrap().unwrap().len(), 2);
        wal.trim_up_to(4).unwrap();
        assert_eq!(wal.first_seq(), None);
        wal.append(&[event(5, "a")]).unwrap();
        assert_eq!(wal.read_from(0).unwrap().len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }
}
