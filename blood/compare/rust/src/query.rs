//! Layers of rows in memory, views over a store and queries of them, for `../query.ts`,
//! mirrored by `blood/trial/query.blood`.

use std::collections::BTreeMap;
use std::ops::Bound;

use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::layer::{MemLayer, MemStack, ModelPostings};
use syncbase_core::manifest::FieldStats;
use syncbase_core::query::index_exec::view_exec::{full_text_lens, TailMasks};
use syncbase_core::{DocSet, Error, Result, RowKey, RowState};

use crate::history::{opt, read_schema, texts};
use crate::{slice, write};

/// # Safety
/// The ranges are valid.
#[no_mangle]
pub unsafe extern "C" fn sb_query(op: u32, p: *const u8, n: usize, out: *mut u8, cap: usize) -> i64 {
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
        0 => layers(r, w),
        _ => Err(Error::Validation("op".into())),
    }
}

fn bound(r: &mut BinReader<'_>) -> Result<Bound<String>> {
    Ok(match r.read_u8()? {
        0 => Bound::Unbounded,
        1 => Bound::Included(r.read_str()?),
        _ => Bound::Excluded(r.read_str()?),
    })
}

fn as_str(b: &Bound<String>) -> Bound<&str> {
    match b {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(k) => Bound::Included(k),
        Bound::Excluded(k) => Bound::Excluded(k),
    }
}

fn put_ids(w: &mut BinWriter, m: &ModelPostings, set: &DocSet) {
    let mut ids: Vec<&str> = set.to_vec().into_iter().map(|s| m.key(s).unwrap().id.as_str()).collect();
    ids.sort();
    w.write_u32(ids.len() as u32);
    ids.iter().for_each(|id| w.write_str(id));
}

fn put_stats(w: &mut BinWriter, s: &FieldStats) {
    w.write_u64(s.docs);
    w.write_u64(s.tokens);
}

fn put_state(w: &mut BinWriter, l: &MemLayer, version: u64) {
    w.write_bool(l.version() != version);
    w.write_u64(l.len() as u64);
    w.write_u64(l.removed_pending() as u64);
}

fn key(r: &mut BinReader<'_>) -> Result<RowKey> { RowKey::decode(r) }

fn layers(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let schemas = [read_schema(r)?, read_schema(r)?];
    let (names, fields) = (texts(r)?, texts(r)?);
    let mut ls = [MemLayer::new(), MemLayer::new(), MemLayer::new()];
    let mut now = [0usize; 3];
    let mut masks = TailMasks::default();
    for _ in 0..r.read_u32()? {
        let (code, i) = (r.read_u8()?, r.read_u8()? as usize);
        let version = ls[i].version();
        let schema = &schemas[now[i]];
        match code {
            0 => ls[i].upsert(key(r)?, RowState::decode(r)?, schema),
            1 => {
                let (key, more) = (key(r)?, RowState::decode(r)?);
                ls[i].mutate_or_insert_with(key, schema, || Ok(RowState::absent()), |row| { row.merge_from(&more); Ok(()) })?;
            }
            2 => if let Some(row) = ls[i].remove(&key(r)?, schema) { row.encode(w) },
            3 => if let Some(row) = ls[i].remove_deferred(&key(r)?) { w.write_raw(row.as_bytes()) },
            4 => { let n = r.read_u64()?; w.write_bool(ls[i].reclaim_removed(schema, n as usize)) }
            5 => ls[i].set_rows_only(r.read_bool()?, schema),
            6 => {
                now[i] = 1 - now[i];
                ls[i].reindex(&schemas[now[i]]);
            }
            7 => ls[i].clear(),
            8 => {
                let mut garbage = std::mem::take(&mut ls[i]).into_garbage();
                let step = r.read_u64()? as usize;
                while !garbage.release(step) {}
                w.write_bool(garbage.is_empty());
            }
            9 => {
                let model = r.read_str()?;
                let (start, end) = (opt(r, |r| r.read_str())?, opt(r, |r| r.read_str())?);
                // `BTreeMap::range` panics on a range that ends before it starts; Blood's is empty.
                if matches!((&start, &end), (s, Some(e)) if s.as_deref().unwrap_or("") > e.as_str()) { put_state(w, &ls[i], version); continue }
                for (k, row) in ls[i].scan_range(&model, start.as_deref(), end.as_deref()) {
                    w.write_str(&k.id);
                    w.write_raw(row.as_bytes());
                }
            }
            10 => {
                let (model, index) = (r.read_str()?, r.read_str()?);
                let (lo, hi) = (bound(r)?, bound(r)?);
                if let Some(m) = ls[i].model(&model) {
                    for (k, set) in m.range(&index, as_str(&lo), as_str(&hi)) {
                        w.write_str(k);
                        put_ids(w, m, set);
                    }
                }
            }
            11 => {
                let (model, id, add) = (r.read_str()?, r.read_u64()?, r.read_bool()?);
                let row = RowState::decode(r)?;
                masks.apply(&model, id, &full_text_lens(&schemas[0], &model, &row), add);
            }
            12 => {
                let key = key(r)?;
                let stack = MemStack::new(Some(&ls[1]), &ls[0]);
                if let Some(row) = stack.row(&key) { row.encode(w) }
                w.write_bool(stack.contains_key(&key));
                w.write_u64(stack.len() as u64);
            }
            _ => dump_layer(&ls[i], &names, &fields, w),
        }
        put_state(w, &ls[i], version);
    }
    ls.iter().for_each(|l| dump_layer(l, &names, &fields, w));
    for (model, ids) in &masks.ids {
        w.write_str(model);
        ids.encode(w);
    }
    for (model, fields) in &masks.stats {
        w.write_str(model);
        fields.iter().for_each(|(f, s)| { w.write_str(f); put_stats(w, s) });
    }
    Ok(())
}

fn dump_layer(l: &MemLayer, names: &[String], fields: &[String], w: &mut BinWriter) {
    for (k, row) in l.rows() {
        w.write_str(&k.model);
        w.write_str(&k.id);
        w.write_raw(row.as_bytes());
    }
    if l.rows_only() { return }
    for model in l.models() {
        let m = l.model(model).unwrap();
        w.write_str(model);
        put_ids(w, m, m.live());
        put_ids(w, m, m.dead());
        for name in names {
            let Some(keys) = m.index(name) else { continue };
            w.write_str(name);
            for (k, set) in keys {
                w.write_str(k);
                put_ids(w, m, set);
            }
        }
        for field in fields {
            put_stats(w, m.field_stats().get(field).unwrap_or(&FieldStats::default()));
            let by_id: BTreeMap<_, _> = l.scan_model(model).into_iter().map(|(k, _)| (&k.id, m.slot(&k.id).unwrap())).collect();
            for (id, slot) in by_id {
                let Some(doc) = m.text(field, slot) else { continue };
                w.write_str(id);
                w.write_u32(doc.len);
                for (t, _) in &doc.tokens {
                    w.write_str(t);
                    w.write_u32(doc.tf(t));
                }
            }
        }
    }
}
