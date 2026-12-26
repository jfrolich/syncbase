//! The client event ids of commits whose events have left the WAL, so that a
//! client that repeats a commit after a restart is acknowledged, not applied
//! again.
//!
//! `<workspace>/ids/<first seq>.ids` hold records like those of the WAL, `u32
//! length | u32 CRC32 | payload`, little endian. A payload is [`VERSION`], the
//! seq of its last event, the number of its ids (varints), and the ids (`u32
//! length | UTF-8`), oldest first. [`ServerWal`] saves the ids of a WAL file
//! after the manifest that no longer needs its events, and before it deletes
//! the file: whenever a crash comes, the ids are in one or the other. The
//! oldest file goes once the others hold [`MOST_IDS`].
//!
//! A server that does not know the directory leaves it alone. The ids of the
//! commits it flushes are lost as they always were; the others stay valid,
//! since no commit is ever undone.
//!
//! [`ServerWal`]: crate::wal::ServerWal

use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::{create_dir_durable, Result};

use crate::wal::{io, sync_path};

/// Client event ids remembered for repeated commits, in memory and here.
pub const MOST_IDS: usize = 1 << 20;
/// A new file is started once one holds this many ids.
const FILE_IDS: usize = 1 << 18;
const VERSION: u8 = 1;
const HEADER: usize = 8;

struct IdFile {
    path: PathBuf,
    count: usize,
    /// The end of its last valid record.
    len: u64,
}

pub struct SavedIds {
    dir: PathBuf,
    /// Oldest first; the last takes the next record.
    files: Vec<IdFile>,
}

impl SavedIds {
    /// The saved ids of a workspace, each with the seq of the last event of its
    /// record. A damaged file counts up to the damage.
    pub fn open(root: &Path) -> Result<(Self, Vec<(u64, String)>)> {
        let dir = root.join("ids");
        let mut files = Vec::new();
        match fs::read_dir(&dir) {
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(io(&dir, e)),
            Ok(entries) => {
                for entry in entries {
                    let path = entry.map_err(|e| io(&dir, e))?.path();
                    let name = path.file_name().and_then(|n| n.to_str());
                    let first = name
                        .and_then(|n| n.strip_suffix(".ids"))
                        .and_then(|n| n.parse::<u64>().ok());
                    if let Some(first) = first {
                        files.push((first, path));
                    }
                }
            }
        }
        files.sort();
        let mut ids = Vec::new();
        let mut list = Vec::with_capacity(files.len());
        for (_, path) in files {
            let bytes = fs::read(&path).map_err(|e| io(&path, e))?;
            let before = ids.len();
            let mut len = 0;
            while let Some(n) = read_record(&bytes[len..], &mut ids) {
                len += n;
            }
            list.push(IdFile {
                path,
                count: ids.len() - before,
                len: len as u64,
            });
        }
        Ok((Self { dir, files: list }, ids))
    }

    /// Save the ids of the next events, in order, with a sync. After an error
    /// the same ids can be saved again.
    pub fn save(&mut self, ids: &[(u64, String)]) -> Result<()> {
        let (Some(first), Some(last)) = (ids.first(), ids.last()) else {
            return Ok(());
        };
        let mut w = BinWriter::with_capacity(HEADER + 32 + ids.len() * 40);
        w.write_raw(&[0; HEADER]);
        w.write_u8(VERSION);
        w.write_varint(last.0);
        w.write_varint(ids.len() as u64);
        for (_, id) in ids {
            w.write_str(id);
        }
        let mut record = w.into_bytes();
        let len = (record.len() - HEADER) as u32;
        let crc = crc32fast::hash(&record[HEADER..]);
        record[..4].copy_from_slice(&len.to_le_bytes());
        record[4..HEADER].copy_from_slice(&crc.to_le_bytes());

        if self.files.last().is_none_or(|f| f.count >= FILE_IDS) {
            create_dir_durable(&self.dir)?;
            let path = self.dir.join(format!("{:020}.ids", first.0));
            File::create(&path).map_err(|e| io(&path, e))?;
            sync_path(&self.dir)?;
            self.files.retain(|f| f.path != path);
            self.files.push(IdFile {
                path,
                count: 0,
                len: 0,
            });
        }
        let file = self.files.last_mut().expect("a file");
        (|| {
            let f = OpenOptions::new().write(true).open(&file.path)?;
            // What a crash or an error left.
            f.set_len(file.len)?;
            f.write_all_at(&record, file.len)?;
            f.sync_all()
        })()
        .map_err(|e| io(&file.path, e))?;
        file.len += record.len() as u64;
        file.count += ids.len();

        let mut count: usize = self.files.iter().map(|f| f.count).sum();
        while count - self.files[0].count >= MOST_IDS {
            count -= self.files[0].count;
            let old = self.files.remove(0);
            // One that stays is read again and deleted later.
            let _ = fs::remove_file(old.path);
        }
        Ok(())
    }
}

/// Add the ids of the first record of `bytes` to `out`; its length, or `None`
/// (and nothing added) if it is not whole and valid.
fn read_record(bytes: &[u8], out: &mut Vec<(u64, String)>) -> Option<usize> {
    let len = u32::from_le_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
    let crc = u32::from_le_bytes(bytes.get(4..HEADER)?.try_into().ok()?);
    let payload = bytes.get(HEADER..)?.get(..len)?;
    if crc32fast::hash(payload) != crc {
        return None;
    }
    let before = out.len();
    let mut read = || -> Result<bool> {
        let mut r = BinReader::new(payload);
        if r.read_u8()? != VERSION {
            return Ok(false);
        }
        let seq = r.read_varint()?;
        for _ in 0..r.read_varint()? {
            out.push((seq, r.read_str()?));
        }
        Ok(r.remaining() == 0)
    };
    if !read().unwrap_or(false) {
        out.truncate(before);
        return None;
    }
    Some(HEADER + len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::tests::temp;

    fn ids(from: u64, to: u64) -> Vec<(u64, String)> {
        (from..to).map(|n| (n, format!("c{n}"))).collect()
    }

    fn names(root: &Path) -> Vec<String> {
        let saved = SavedIds::open(root).unwrap().1;
        saved.into_iter().map(|(_, id)| id).collect()
    }

    #[test]
    fn a_torn_record_is_left_out_and_the_next_one_takes_its_place() {
        let root = temp("ids");
        let (mut saved, old) = SavedIds::open(&root).unwrap();
        assert!(old.is_empty() && !root.join("ids").exists());
        saved.save(&ids(1, 4)).unwrap();
        let path = saved.files[0].path.clone();
        let one = fs::read(&path).unwrap();
        saved.save(&ids(4, 6)).unwrap();
        let two = fs::read(&path).unwrap();
        for cut in one.len()..two.len() {
            fs::write(&path, &two[..cut]).unwrap();
            assert_eq!(names(&root), ["c1", "c2", "c3"], "{cut}");
        }
        let (mut saved, _) = SavedIds::open(&root).unwrap();
        saved.save(&ids(4, 6)).unwrap();
        assert_eq!(fs::read(&path).unwrap(), two);
        // Damage in the first record, or a version of the future.
        for (at, to) in [(9, 99), (4, one[4] ^ 1)] {
            let mut bad = two.clone();
            bad[at] = to;
            fs::write(&path, bad).unwrap();
            assert!(names(&root).is_empty());
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn the_oldest_ids_go_and_the_newest_million_stays() {
        let root = temp("most-ids");
        let (mut saved, _) = SavedIds::open(&root).unwrap();
        let n = 1u64 << 17;
        for i in 0..12 {
            saved.save(&ids(i * n, (i + 1) * n)).unwrap();
        }
        assert_eq!(fs::read_dir(root.join("ids")).unwrap().count(), 4);
        let (_, ids) = SavedIds::open(&root).unwrap();
        assert_eq!(ids.len(), MOST_IDS);
        assert_eq!(ids[0].1, format!("c{}", 4 * n));
        let _ = fs::remove_dir_all(&root);
    }
}
