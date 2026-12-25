//! Loads beside an engine, and what a replica covers; see `trial/engine_load.blood`.
use crate::{
    engine::{affected, encode, operation as engine_operation, Engine, HostLog},
    extra::texts,
    store::json,
    BinReader, BinWriter,
};
use syncbase_core::{live::LiveTable, *};

fn copy(load: &mut Option<Engine>) -> Result<Engine> {
    load.take().ok_or_else(|| Error::Validation("no load".into()))
}

pub fn operation(
    e: &mut Engine,
    l: &mut LiveTable,
    load: &mut Option<Engine>,
    code: u32,
    r: &mut BinReader<'_>,
    w: &mut BinWriter,
) -> Result<()> {
    if code >= 300 {
        let mut own = (copy(load)?, LiveTable::new(), None);
        let done = match code - 300 {
            inner @ 0..=29 => engine_operation(&mut own, inner, r, w),
            inner => replica(&mut own.0, inner, r, w),
        };
        *load = Some(own.0);
        return done;
    }
    match code {
        200 => {
            if let Some(old) = load.take() {
                old.discard_load();
            }
            *load = Some(e.begin_load(HostLog(false)));
        }
        201 => {
            let settled = e.finish_load(copy(load)?)?;
            for cid in &settled.confirmed {
                w.write_str(cid);
            }
            for x in &settled.rejected {
                w.write_str(&x.client_event_id);
                w.write_str(&x.reason);
            }
        }
        202 => l.finish_load(e, copy(load)?)?,
        203 => {
            if let Some(old) = load.take() {
                old.discard_load();
            }
        }
        204 => affected(w, e.clear()?),
        205 => affected(w, l.clear(e)?),
        206 => w.write_bool(l.confirm_groups(e, &texts(r)?.into_iter().collect())?),
        207 => {
            let (tab, seq) = (r.read_u32()?, r.read_u64()?);
            let cid = r.read_str()?;
            l.reject(tab, seq, &cid, r.read_str()?);
        }
        208 => w.write_u64(e.read_token()),
        209 => {
            e.check_read(r.read_u64()?)?;
            replica(e, 211, r, w)?;
        }
        _ => replica(e, code, r, w)?,
    }
    Ok(())
}

fn slice(r: &mut BinReader<'_>) -> Result<SliceKey> {
    Ok((r.read_str()?, r.read_str()?, r.read_str()?))
}

fn replica(e: &mut Engine, code: u32, r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    match code {
        210 => affected(w, e.hydrate_partial_rows(decode_rows(&r.read_bytes()?)?)?),
        211 => {
            let slice = slice(r)?;
            affected(w, e.hydrate_partial_rows(decode_rows(&r.read_bytes()?)?)?);
            if slice.1 != "id" {
                e.cover_slice(slice)?;
            }
        }
        212 => {
            let head = r.read_u64()?;
            let mut partitions = std::collections::BTreeMap::new();
            for _ in 0..r.read_u8()? {
                partitions.insert(r.read_str()?, r.read_u64()?);
            }
            e.complete(texts(r)?.into_iter().collect(), head, partitions)?;
        }
        213 => e.set_cursors(json(r)?)?,
        214 => e.set_note(r.read_str()?)?,
        215 => {
            let gone = (0..r.read_u8()?).map(|_| slice(r)).collect::<Result<Vec<_>>>()?;
            e.drop_slices(&gone);
        }
        216 => e.restore_coverage(json(r)?),
        217 => {
            w.write_raw(&encode(&e.manifest().coverage));
            let instant: Vec<&String> = e.instant_models().collect();
            for text in [encode(&e.manifest().partition_seqs), encode(&instant), encode(&e.missing_models())] {
                w.write_u8(10);
                w.write_raw(&text);
            }
            w.write_u8(10);
            w.write_bool(e.is_complete());
            for groups in [vec!["g"], vec!["g", "h"]] {
                let groups = groups.into_iter().map(String::from).collect();
                w.write_bool(e.lacks_groups(&groups));
                w.write_bool(e.covers_groups(&groups));
            }
            w.write_u64(e.pending_version());
            w.write_u8(10);
            if let Some(m) = e.stored_manifest() {
                w.write_raw(&encode(&m.partition_seqs));
                w.write_raw(&encode(&m.coverage));
            }
        }
        _ => return Err(Error::Validation("operation".into())),
    }
    Ok(())
}
