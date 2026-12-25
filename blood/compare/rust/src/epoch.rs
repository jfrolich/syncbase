//! Random programs over the epoch log, whose nth store call fails; see `trial/epoch_random.blood`.
use crate::{BinReader, BinWriter};
use std::sync::Mutex;
use syncbase_core::{epoch_wal::*, storage::*, Error, Result};
struct Faulty {
    inner: MemoryObjectStore,
    at: Mutex<(u32, u32)>,
}
impl Faulty {
    fn hit(&self, read: bool) -> Result<bool> {
        let mut a = self.at.lock().unwrap();
        if a.0 == 0 {
            return Ok(false);
        }
        a.0 -= 1;
        if a.0 > 0 {
            return Ok(false);
        }
        match a.1 {
            0 => Err(Error::Storage("x".into())),
            1 => {
                if read {
                    Err(Error::Storage("x".into()))
                } else {
                    Ok(true)
                }
            }
            2 => Err(Error::Conflict("x".into())),
            _ => Err(Error::NotFound("x".into())),
        }
    }
    fn late<T>(&self, late: bool, v: T) -> Result<T> {
        if late {
            Err(Error::Storage("late".into()))
        } else {
            Ok(v)
        }
    }
}
impl ObjectStore for Faulty {
    fn put(&self, k: &str, v: Vec<u8>) -> Result<()> {
        let l = self.hit(false)?;
        self.inner.put(k, v)?;
        self.late(l, ())
    }
    fn get(&self, k: &str) -> Result<Vec<u8>> {
        self.hit(true)?;
        self.inner.get(k)
    }
    fn get_range(&self, k: &str, o: u64, n: usize) -> Result<Vec<u8>> {
        self.inner.get_range(k, o, n)
    }
    fn len(&self, k: &str) -> Result<u64> {
        self.inner.len(k)
    }
    fn delete(&self, k: &str) -> Result<()> {
        let l = self.hit(false)?;
        self.inner.delete(k)?;
        self.late(l, ())
    }
    fn list_prefix(&self, k: &str) -> Result<Vec<String>> {
        self.inner.list_prefix(k)
    }
    fn list_prefix_after(
        &self,
        p: &str,
        a: Option<&str>,
        n: Option<usize>,
    ) -> Result<Vec<ObjectEntry>> {
        self.hit(true)?;
        self.inner.list_prefix_after(p, a, n)
    }
    fn get_if_modified(&self, k: &str, e: Option<&str>) -> Result<ConditionalGetResult> {
        self.hit(true)?;
        self.inner.get_if_modified(k, e)
    }
    fn put_if(&self, k: &str, v: Vec<u8>, c: PutCondition) -> Result<String> {
        let l = self.hit(false)?;
        let t = self.inner.put_if(k, v, c)?;
        self.late(l, t)
    }
}
fn step(
    wal: &ObjectEpochWalStore<Faulty>,
    r: &mut BinReader<'_>,
    w: &mut BinWriter,
    held: &mut Vec<Versioned<OwnershipRecord>>,
    leases: &mut Vec<Versioned<NodeLease>>,
) -> Result<()> {
    let s = wal.store();
    let key = manifest_key("ws");
    let (op, a, b, c) = (r.read_u8()?, r.read_u64()?, r.read_u64()?, r.read_u64()?);
    let data = r.read_bytes()?;
    let text = String::from_utf8_lossy(&data).into_owned();
    *s.at.lock().unwrap() = (r.read_u32()?, r.read_u32()?);
    match op {
        0 => wal.append(
            a,
            b,
            &serde_json::from_slice(&data).map_err(|e| Error::Serialization(e.to_string()))?,
        )?,
        1 => {
            let t = wal.takeover_fencing(&key, a, b, c)?;
            w.write_u64(t.head_seq);
            w.write_u64(t.next_batch_num);
            for e in t.events {
                w.write_u64(e.seq);
            }
            w.write_u64(t.manifest.value.epoch);
            w.write_u64(t.manifest.value.flushed_seq);
        }
        2 => wal.trim(a, b)?,
        3 => wal.trim_through_batch(a, b)?,
        4 => wal.purge_sealed_epochs(a)?,
        5 => {
            if let Some(mut m) = read_manifest(s, &key)? {
                m.value.flushed_seq = b;
                if a > 0 {
                    m.value.epoch = a;
                }
                swap_manifest(s, &key, &m.etag, &m.value)?;
            }
        }
        6 => s.inner.put(&r.read_str()?, data)?,
        7 => s.inner.delete(&text)?,
        8 => {
            for b in wal.seal_and_recover_epoch(a, b)? {
                w.write_u64(b.batch_num);
            }
        }
        9 => {
            let l = acquire_lease(s, &text, "u", a, b)?;
            w.write_u64(l.value.expires_at_ms);
            leases.push(l);
        }
        10 => {
            let me = NodeLease {
                node_id: text,
                owner_url: "u".into(),
                expires_at_ms: 0,
            };
            let o = if b == 0 {
                acquire_ownership(s, "ws", &me, a)?
            } else {
                takeover_ownership(s, "ws", &me)?
            };
            w.write_u64(o.value.epoch);
            held.push(o);
        }
        11 => {
            if let Some(h) = held.get(a as usize) {
                release_ownership(s, "ws", h)?;
            }
        }
        12 => {
            if let Some(l) = leases.get(a as usize) {
                let n = renew_lease(s, l, b, c)?;
                leases.push(n);
            }
        }
        _ => {
            if let Some(l) = leases.get(a as usize) {
                release_lease(s, l)?;
            }
        }
    }
    Ok(())
}
pub fn run(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let wal = ObjectEpochWalStore::new(
        Faulty {
            inner: MemoryObjectStore::new(),
            at: Mutex::new((0, 0)),
        },
        "ws",
    );
    let (mut held, mut leases) = (vec![], vec![]);
    for _ in 0..r.read_u32()? {
        let bytes = r.read_bytes()?;
        let mut body = BinReader::new(&bytes);
        let mut out = BinWriter::new();
        let res = step(&wal, &mut body, &mut out, &mut held, &mut leases);
        w.write_u8(match res {
            Ok(()) => 0,
            Err(Error::Fenced { .. }) => 1,
            Err(Error::Conflict(_)) => 2,
            Err(Error::NotFound(_)) => 3,
            Err(_) => 4,
        });
        if w.as_slice().last() == Some(&0) {
            w.write_raw(out.as_slice());
        }
        let s = &wal.store().inner;
        for k in s.list_prefix("")? {
            w.write_str(&k);
            w.write_bytes(&s.get(&k)?);
        }
    }
    Ok(())
}
