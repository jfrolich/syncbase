//! Stores, manifests and compactions of `syncbase-core` behind one call, for
//! `../store.ts`, mirrored by `blood/trial/store.blood`.

use serde::de::DeserializeOwned;
use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::manifest::{Manifest, ManifestV2, SegmentMeta};
use syncbase_core::query::canonical::{
    compound_ordered_prefix, date_trunc_utc_ms, encode_canonical_value, format_iso8601_utc_ms, ordered_prefix_range, value_as_f64, value_as_timestamp_ms,
};
use syncbase_core::query::{QueryLimits, QuerySpec, TimeBucket};
use syncbase_core::Value;
use syncbase_core::{
    CommittedEvent, ConditionalGetResult, Error, MemoryObjectStore, MemoryWalStore, MutationOp, ObjectStore, PutCondition, Result, WalStore,
};

use crate::{slice, write};

#[link(wasm_import_module = "env")]
extern "C" {
    fn host_object(
        op: u32, key: *const u8, key_len: usize, offset: u64, n: u64,
        data: *const u8, len: usize, out: *mut u8, cap: usize,
    ) -> i64;
}

/// The runner's objects, kept in the JS heap, with the defaults of `ObjectStore`.
pub struct JsObjects;

fn host(op: u32, key: &str, offset: u64, n: u64, data: &[u8], out: &mut [u8]) -> Result<usize> {
    let r = unsafe {
        host_object(op, key.as_ptr(), key.len(), offset, n, data.as_ptr(), data.len(), out.as_mut_ptr(), out.len())
    };
    match r {
        -1 => Err(Error::NotFound(key.into())),
        -2 => Err(Error::CorruptSegment("range".into())),
        r => usize::try_from(r).map_err(|_| Error::Storage("host".into())),
    }
}

impl ObjectStore for JsObjects {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        host(0, key, 0, 0, &data, &mut []).map(drop)
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.get_range(key, 0, self.len(key)? as usize)
    }
    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let size = self.len(key)?;
        if offset > size || len as u64 > size - offset {
            return Err(Error::CorruptSegment("range".into()));
        }
        let mut out = vec![0; len];
        host(1, key, offset, len as u64, &[], &mut out)?;
        Ok(out)
    }
    fn len(&self, key: &str) -> Result<u64> {
        host(2, key, 0, 0, &[], &mut []).map(|n| n as u64)
    }
    fn delete(&self, key: &str) -> Result<()> {
        host(3, key, 0, 0, &[], &mut []).map(drop)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = vec![0; 256];
        loop {
            let n = host(4, prefix, 0, 0, &[], &mut out)?;
            if n <= out.len() {
                let mut keys = strings(&out[..n])?;
                keys.sort();
                return Ok(keys);
            }
            out.resize(n, 0);
        }
    }
}

fn strings(data: &[u8]) -> Result<Vec<String>> {
    let mut r = BinReader::new(data);
    (0..r.read_u32()?).map(|_| r.read_str()).collect()
}

/// # Safety
/// The ranges are valid.
#[no_mangle]
pub unsafe extern "C" fn sb_store(op: u32, p: *const u8, n: usize, out: *mut u8, cap: usize) -> i64 {
    let mut w = BinWriter::new();
    match run(op, &mut BinReader::new(slice(p, n)), &mut w) {
        Ok(()) => write(w.as_slice(), out, cap),
        Err(Error::Validation(_)) => -3,
        Err(Error::BlockTransform(_)) => -4,
        Err(_) => -1,
    }
}

fn run(op: u32, r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    match op {
        0 => object_program(&MemoryObjectStore::new(), r, w),
        1 => object_program(&JsObjects, r, w),
        2 => wal_program(r, w),
        // JSON in either direction: what is read, written again.
        3 => {
            w.write_raw(&serde_json::to_vec(&json::<Manifest>(r)?).unwrap());
            Ok(())
        }
        4 => {
            w.write_raw(&ManifestV2::from_json(&r.read_bytes()?)?.to_json()?);
            Ok(())
        }
        5 => manifest_program(r, w),
        6 => {
            let q: QuerySpec = json(r)?;
            w.write_bytes(&serde_json::to_vec(&q).unwrap());
            let strict = QueryLimits {
                max_depth: 4, max_clauses: 12, max_membership_values: 3, max_sort_fields: 3, max_limit: 1000,
                max_aggregate_keys: 2, max_aggregate_measures: 3, max_aggregate_groups: 100, ..QueryLimits::default()
            };
            for limits in [QueryLimits::default(), strict] {
                w.write_u8(match q.validate(&limits) { Ok(()) => 1, Err(Error::InvalidQuery(_)) => 2, Err(_) => 3 });
            }
            Ok(())
        }
        7 => canonical(r, w),
        _ => crate::history::run(op, r, w),
    }
}

pub fn json<T: DeserializeOwned>(r: &mut BinReader<'_>) -> Result<T> {
    serde_json::from_slice(&r.read_bytes()?).map_err(|e| Error::Serialization(e.to_string()))
}

fn put_opt(w: &mut BinWriter, s: Option<String>) {
    w.write_bool(s.is_some());
    if let Some(s) = s { w.write_str(&s) }
}

fn put_time(w: &mut BinWriter, ms: Option<i64>) {
    w.write_bool(ms.is_some());
    w.write_i64(ms.unwrap_or(0));
}

/// Rust traps on a character across the end of the day or the second.
fn time_of(v: &Value) -> Option<i64> {
    if let Value::String(s) = v {
        if [10, 19].iter().any(|&i| i < s.len() && !s.is_char_boundary(i)) { return None }
    }
    value_as_timestamp_ms(v)
}

fn canonical(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let values = (0..r.read_u32()?).map(|_| Value::decode(r)).collect::<Result<Vec<_>>>()?;
    for (i, v) in values.iter().enumerate() {
        put_opt(w, encode_canonical_value(v));
        w.write_f64(value_as_f64(v).unwrap_or(-1.5));
        put_time(w, time_of(v));
        match compound_ordered_prefix(&values[..=i].iter().collect::<Vec<_>>()) {
            Some((lo, hi)) => { w.write_str(&lo); w.write_str(&hi) }
            None => w.write_u8(0),
        }
    }
    let (min, max, inclusive) = ordered_prefix_range(&r.read_str()?);
    w.write_str(&min);
    w.write_str(&max);
    w.write_bool(inclusive);
    let ms = r.read_i64()?;
    w.write_str(&format_iso8601_utc_ms(ms));
    for bucket in [TimeBucket::Hour, TimeBucket::Day, TimeBucket::Week, TimeBucket::Month] {
        // Near the least time Rust wraps around to a later one.
        let t = date_trunc_utc_ms(ms, bucket);
        put_time(w, (t <= ms).then_some(t));
    }
    Ok(())
}

fn manifest_program(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let mut m: Manifest = json(r)?;
    for _ in 0..r.read_u32()? {
        let seq = r.read_u64()?;
        let add: Vec<SegmentMeta> = json(r)?;
        if r.read_bool()? {
            add.into_iter().for_each(|s| m.add_flushed_segment(s, seq));
        } else {
            let gone = strings(r.read_bytes()?.as_slice())?;
            w.write_bool(m.apply_compaction(r.read_u64()?, &gone, add, (seq != 0).then_some(seq)).is_ok());
        }
        w.write_u64(m.replay_from());
        m.segments_newest_first().iter().for_each(|s| w.write_str(&s.id));
    }
    w.write_raw(&serde_json::to_vec(&m).unwrap());
    Ok(())
}

fn put_failure(w: &mut BinWriter, e: &Error) {
    w.write_u8(match e {
        Error::NotFound(_) => 0xf0,
        Error::Conflict(_) => 0xf1,
        Error::CorruptSegment(_) => 0xf2,
        _ => 0xf3,
    });
}

fn object_program<S: ObjectStore>(store: &S, r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    for _ in 0..r.read_u32()? {
        let code = r.read_u8()?;
        let key = r.read_str()?;
        let etag = if r.read_bool()? { Some(r.read_str()?) } else { None };
        let (a, b) = (r.read_u64()?, r.read_u64()?);
        let data = r.read_bytes()?;
        if let Err(e) = object_call(store, code, &key, etag, (a, b), data, w) {
            put_failure(w, &e);
        }
    }
    Ok(())
}

fn object_call<S: ObjectStore>(
    s: &S, code: u8, key: &str, etag: Option<String>, (a, b): (u64, u64), data: Vec<u8>, w: &mut BinWriter,
) -> Result<()> {
    match code {
        0 => s.put(key, data)?,
        1 => w.write_bytes(&s.get(key)?),
        // `MemoryObjectStore` cuts the offset to 32 bits here, and reads another range.
        2 if a > u64::from(u32::MAX) && s.len(key).is_ok() => return Err(Error::CorruptSegment("range".into())),
        2 => w.write_bytes(&s.get_range(key, a, b as usize)?),
        3 => w.write_u64(s.len(key)?),
        4 => s.delete(key)?,
        5 => s.list_prefix(key)?.iter().for_each(|k| w.write_str(k)),
        6 => w.write_str(&s.put_if(key, data, etag.map_or(PutCondition::IfAbsent, PutCondition::IfMatch))?),
        7 => match s.get_if_modified(key, etag.as_deref())? {
            ConditionalGetResult::Hit(x) => {
                w.write_u8(1);
                w.write_bytes(&x.data);
                w.write_str(&x.etag);
            }
            ConditionalGetResult::NotModified => w.write_u8(2),
            ConditionalGetResult::NotFound => w.write_u8(3),
        },
        8 => {
            for e in s.list_prefix_after(key, etag.as_deref(), (a != u64::MAX).then_some(a as usize))? {
                w.write_str(&e.key);
                w.write_u64(e.size);
                w.write_str(&e.etag);
            }
        }
        _ => host(5, key, 0, 0, &[], &mut []).map(drop)?,
    }
    w.write_u8(0xff);
    Ok(())
}

fn wal_program(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let wal = MemoryWalStore::new();
    for _ in 0..r.read_u32()? {
        let code = r.read_u8()?;
        let (a, b) = (r.read_u64()?, r.read_u64()?);
        match code {
            0 => {
                let op = |seq: u64| MutationOp::Delete { model: "Issue".into(), id: seq.to_string(), sync_groups: None };
                let events: Vec<_> = (a..a + b).map(|seq| CommittedEvent::new(seq, None, op(seq))).collect();
                wal.append(&events)?;
            }
            1 => {
                for e in wal.read_from(a)? {
                    let MutationOp::Delete { id, .. } = &e.op else { unreachable!() };
                    w.write_u64(e.seq);
                    w.write_u64(id.parse().unwrap());
                }
            }
            2 => wal.trim_up_to(a)?,
            3 => {
                let mut m = wal.load_manifest()?;
                (m.generation, m.head_seq) = (a, b);
                wal.save_manifest(&m)?;
            }
            _ => {
                let m = wal.load_manifest()?;
                w.write_u64(m.generation);
                w.write_u64(m.head_seq);
                w.write_u32(m.schema_version);
            }
        }
        w.write_u8(0xff);
    }
    Ok(())
}
