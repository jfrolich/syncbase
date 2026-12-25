use crate::{
    slice,
    store::{json, JsObjects},
    values::Append,
    write, BinReader, BinWriter,
};
use syncbase_core::{
    live::{
        decode_update, encode_update, run_subscription, LiveTable, SubscribeRequest, UpdateHeader,
    },
    *,
};

// Keep durable state in the caller. A snapshot taken by host_object after a
// successful put/delete can be handed to either implementation on reopen.
/// The log of an engine, or of the copy of a load, which keeps none.
pub struct HostLog(pub bool);
pub fn encode<T: serde::Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec(value).unwrap()
}
fn object(key: &str) -> Result<Vec<u8>> {
    match JsObjects.get(key) {
        Err(Error::NotFound(_)) => Ok(vec![]),
        other => other,
    }
}
impl WalStore for HostLog {
    fn append(&self, events: &[CommittedEvent]) -> Result<()> {
        if !self.0 {
            return Ok(());
        }
        let mut bytes = object("@wal")?;
        for event in events {
            bytes.extend(encode(event));
            bytes.push(b'\n');
        }
        JsObjects.put("@wal", bytes)
    }
    fn read_from(&self, after: u64) -> Result<Vec<CommittedEvent>> {
        if !self.0 {
            return Ok(vec![]);
        }
        let mut events = vec![];
        for line in object("@wal")?
            .split(|b| *b == b'\n')
            .filter(|x| !x.is_empty())
        {
            let ev: CommittedEvent =
                serde_json::from_slice(line).map_err(|e| Error::Serialization(e.to_string()))?;
            if ev.seq > after {
                events.push(ev);
            }
        }
        Ok(events)
    }
    fn trim_up_to(&self, seq: u64) -> Result<()> {
        if !self.0 {
            return Ok(());
        }
        let mut bytes = vec![];
        for event in self.read_from(seq)? {
            bytes.extend(encode(&event));
            bytes.push(b'\n');
        }
        JsObjects.put("@wal", bytes)
    }
    fn load_manifest(&self) -> Result<Manifest> {
        if !self.0 {
            return Ok(Manifest::new());
        }
        let bytes = object("@manifest")?;
        if bytes.is_empty() {
            return Ok(Manifest::new());
        }
        serde_json::from_slice(&bytes).map_err(|e| Error::Serialization(e.to_string()))
    }
    fn save_manifest(&self, m: &Manifest) -> Result<()> {
        if !self.0 {
            return Ok(());
        }
        JsObjects.put("@manifest", encode(m))
    }
    fn load_pending(&self) -> Result<Vec<PendingMutation>> {
        let mut out = vec![];
        if !self.0 {
            return Ok(out);
        }
        for key in JsObjects.list_prefix("@pending/")? {
            match serde_json::from_slice(&JsObjects.get(&key)?) {
                Ok(write) => out.push(write),
                Err(_) => JsObjects.delete(&key)?,
            }
        }
        Ok(out)
    }
    fn save_pending(&self, write: &PendingMutation) -> Result<()> {
        if !self.0 {
            return Ok(());
        }
        JsObjects.put(&format!("@pending/{}", write.local_seq), encode(write))
    }
    fn remove_pending(&self, local_seq: u64) -> Result<()> {
        if !self.0 {
            return Ok(());
        }
        JsObjects.delete(&format!("@pending/{local_seq}"))
    }
}
pub type Engine = SyncbaseEngine<JsObjects, HostLog>;
/// With the copy of a load that runs.
pub type Handle = (Engine, LiveTable, Option<Engine>);
fn schema() -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "m".into(),
        load_strategy: LoadStrategy::Instant,
        fields: vec![FieldSchema {
            name: "title".into(),
            field_type: FieldType::String,
            indexed: true,
            lazy: false,
            crdt_codec: None,
            full_text: true,
        }, FieldSchema {
            name: "body".into(),
            field_type: FieldType::Crdt,
            indexed: false,
            lazy: false,
            crdt_codec: None,
            full_text: false,
        }],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    s
}
#[no_mangle]
pub unsafe extern "C" fn sb_engine_open(p: *const u8, n: usize) -> u64 {
    let raw = slice(p, n);
    let (raw, transformer) = match raw {
        [0xff, 0xff, 0xff, 0xfe, id, _, _, _, rest @ ..] => (rest, u32::from(*id)),
        _ => (raw, 0),
    };
    let schema = if raw.is_empty() {
        schema()
    } else {
        let Ok(s) = crate::history::read_schema(&mut BinReader::new(raw)) else {
            return 0;
        };
        s
    };
    let Ok(mut e) = SyncbaseEngine::open_with_block_transformer(
        schema,
        JsObjects,
        HostLog(true),
        crate::index::transformer(transformer),
    ) else {
        return 0;
    };
    e.register_command("append", Append);
    Box::into_raw(Box::new((e, LiveTable::new(), None) as Handle)) as u64
}
#[no_mangle]
pub unsafe extern "C" fn sb_engine_drop(h: u64) {
    drop(Box::from_raw(h as *mut Handle));
}

pub fn local_write(r: &mut BinReader<'_>) -> Result<LocalWrite> {
    LocalWrite::from_json(&r.read_str()?).map_err(|e| Error::Serialization(e.to_string()))
}
pub fn pending(w: &mut BinWriter, list: &[PendingMutation]) {
    w.write_u32(list.len() as u32);
    for p in list {
        w.write_u64(p.local_seq);
        w.write_str(&p.client_event_id);
        w.write_bytes(&encode(&p.op));
        w.write_str(p.partition.as_deref().unwrap_or("-"));
        w.write_str(p.scope_key.as_deref().unwrap_or("-"));
        w.write_u32(p.rows.len() as u32);
        for key in &p.rows {
            key.encode(w);
        }
    }
}
pub fn affected(w: &mut BinWriter, rows: Vec<AffectedRow>) {
    w.write_u32(rows.len() as u32);
    for a in rows {
        a.key.encode(w);
        w.write_bool(a.deleted);
    }
}
fn state(e: &Engine, w: &mut BinWriter) -> Result<()> {
    w.write_u64(e.head_seq());
    w.write_u32(e.schema_version());
    w.write_bool(e.is_replica());
    w.write_str(e.job_phase().unwrap_or(""));
    w.write_bool(e.has_frozen_memtable());
    pending(w, e.pending_mutations());
    for rows in [e.export_confirmed_rows(true)?, e.scan_model("m", None)?] {
        w.write_raw(&encode_rows(rows.iter().map(|(k, v)| (k, v))));
    }
    let names = e.list_overlays();
    w.write_u32(names.len() as u32);
    for name in names {
        w.write_str(&name);
        pending(w, e.overlay_pending_mutations(&name)?);
        let rows = e.overlay_view(&name)?.scan_model("m", None)?;
        w.write_raw(&encode_rows(rows.iter().map(|(k, v)| (k, v))));
    }
    Ok(())
}
pub fn operation(
    (e, l, load): &mut Handle,
    code: u32,
    r: &mut BinReader<'_>,
    w: &mut BinWriter,
) -> Result<()> {
    if code >= 200 {
        return crate::load::operation(e, l, load, code, r, w);
    }
    if code >= 60 {
        return crate::extra::operation(e, code, r, w);
    }
    if code >= 30 {
        return live_operation(e, l, code, r, w);
    }
    match code {
        0 => state(e, w)?,
        1 => {
            let (p, a) = e.apply_local(r.read_str()?, local_write(r)?)?;
            w.write_u64(p.local_seq);
            affected(w, a);
        }
        2 => affected(w, e.apply_server_batch(&json(r)?)?),
        3 => affected(
            w,
            e.hydrate_rows_frame(r.read_bytes()?, Some(r.read_u64()?))?,
        ),
        4 => w.write_u64(e.commit_authoritative(Some(r.read_str()?), json(r)?)?.seq),
        5 => e.create_overlay(r.read_str()?, r.read_bool()?)?,
        6 => {
            let (p, a) = e.apply_local_to_overlay(&r.read_str()?, r.read_str()?, local_write(r)?)?;
            w.write_u64(p.local_seq);
            affected(w, a);
        }
        7 => {
            let (p, a) = e.promote_overlay(&r.read_str()?)?;
            pending(w, &p);
            affected(w, a);
        }
        8 => w.write_bool(e.discard_overlay(&r.read_str()?)),
        9 => e.set_replica(r.read_bool()?)?,
        10 => e.set_schema_version(r.read_u32()?)?,
        11 => w.write_bool(e.flush_l0()?.is_some()),
        12 => e.checkpoint_memtable()?,
        13 => affected(w, e.evict_rows(&[RowKey::decode(r)?])?),
        14 => affected(w, e.reset_confirmed_state()?),
        15 => w.write_bool(e.compact_all(r.read_u64()?, None)?.is_some()),
        16 => {
            let req = match r.read_u8()? {
                0 => JobRequest::Flush,
                1 => JobRequest::Checkpoint,
                2 => JobRequest::Compact {
                    tombstone_watermark: r.read_u64()?,
                },
                3 => JobRequest::IndexMerge {
                    force: r.read_bool()?,
                },
                _ => JobRequest::Evict {
                    keys: [RowKey::decode(r)?].into(),
                    allowed_groups: None,
                },
            };
            w.write_bool(e.start_job(req)?);
        }
        17 => match e.step_job(&mut StepBudget::units(r.read_u64()?))? {
            JobStep::Idle => w.write_u8(0),
            JobStep::Running(k) => {
                w.write_u8(1);
                w.write_str(k.name());
            }
            JobStep::Done(d) => {
                w.write_u8(2);
                w.write_str(d.kind.name());
                affected(w, d.affected);
            }
        },
        18 => e.abandon_job(),
        19 => e.finish_jobs()?,
        20 => e.set_defer_jobs(r.read_bool()?),
        21 => w.write_bool(e.reclaim_step(r.read_u32()? as usize)),
        22 => affected(w, e.purge_unauthorized_rows(&[r.read_str()?].into())?),
        23 => {
            e.import_segment(r.read_bytes()?, r.read_str()?, 0)?;
        }
        24 => w.write_raw(&encode(&e.stored_manifest())),
        28 => match syncbase_core::index::check::check_index_with(
            e.objects(),
            e.manifest(),
            e.schema(),
            true,
            e.block_transformer(),
        ) {
            Ok(report) => w.write_raw(&encode(&report)),
            Err(message) => w.write_u8(crate::history::rule(&message)),
        },
        29 => e.warm_job_keys(vec![RowKey::decode(r)?]),
        27 => {
            let mut keys = vec![];
            for _ in 0..r.read_u32()? {
                keys.push(RowKey::decode(r)?);
            }
            affected(w, e.evict_rows(&keys)?);
        }
        25 => {
            e.cover_slice(("m".into(), "title".into(), r.read_str()?))?;
            w.write_raw(&encode(&e.manifest().coverage));
        }
        26 => {
            let ir: SchemaIR = json(r)?;
            w.write_bool(
                e.compact_all_with_migrations(
                    schema(),
                    ir.schema_version,
                    &ir.migrations,
                    0,
                    None,
                )?
                .is_some(),
            );
        }
        _ => return Err(Error::Validation("operation".into())),
    }
    Ok(())
}
#[no_mangle]
pub unsafe extern "C" fn sb_engine_step(
    h: u64,
    code: u32,
    p: *const u8,
    n: usize,
    out: *mut u8,
    cap: usize,
) -> i64 {
    let mut w = BinWriter::new();
    match operation(
        &mut *(h as *mut Handle),
        code,
        &mut BinReader::new(slice(p, n)),
        &mut w,
    ) {
        Ok(()) => write(w.as_slice(), out, cap),
        // The store failed: the call may succeed later.
        Err(Error::Storage(_) | Error::NotFound(_)) => -2,
        Err(Error::Stale) => -5,
        Err(_) => -1,
    }
}

fn live_operation(
    e: &mut Engine,
    l: &mut LiveTable,
    code: u32,
    r: &mut BinReader<'_>,
    w: &mut BinWriter,
) -> Result<()> {
    let tab = r.read_u32()?;
    match code {
        30 => l.connect(tab),
        31 => l.disconnect(tab),
        32 => l.subscribe(tab, json(r)?, e.schema())?,
        33 => l.unsubscribe(tab, r.read_u32()?),
        34 => {
            let limit = r.read_u32()?;
            let calls = std::cell::Cell::new(0);
            let expired = || {
                calls.set(calls.get() + 1);
                calls.get() >= limit
            };
            let bytes = if limit == 0 {
                l.take_update(e, tab)?
            } else {
                l.take_update_within(e, tab, Some(&expired))?
            };
            w.write_bool(l.has_update(tab));
            if let Some(data) = bytes {
                w.write_raw(&data);
            }
        }
        35 => {
            let req: SubscribeRequest = json(r)?;
            let (result, rows) = run_subscription(e, &req);
            w.write_raw(&encode_update(
                &UpdateHeader {
                    results: vec![result],
                    ..Default::default()
                },
                rows.iter().map(|(k, v)| (k, v)),
            )?);
        }
        36 => {
            let seq = r.read_u64()?;
            let id = r.read_str()?;
            let overlay = r.read_str()?;
            let p = l.mutate(
                e,
                tab,
                seq,
                &id,
                local_write(r)?,
                (!overlay.is_empty()).then_some(overlay.as_str()),
            );
            w.write_bool(p.is_some());
        }
        37 => affected(w, l.apply_server_batch(e, &json(r)?)?),
        38 => affected(w, l.hydrate_rows(e, &decode_rows(&r.read_bytes()?)?, None)?),
        39 => affected(w, l.evict_rows(e, &[RowKey::decode(r)?])?),
        40 => l.read(tab, r.read_u32()?, None, vec![RowKey::decode(r)?]),
        41 => l.release(tab, None, &[RowKey::decode(r)?]),
        42 => {
            l.set_max_held_rows(r.read_u32()? as usize);
            l.set_touched_chunk(r.read_u32()? as usize);
        }
        43 => w.write_bool(l.hold_remote(tab, r.read_u32()?)),
        44 => w.write_bool(l.window_answer(e, tab, r.read_u32()?, json(r)?)),
        45 => w.write_bool(l.remote_answer(
            e,
            tab,
            r.read_u32()?,
            json(r)?,
            decode_rows(&r.read_bytes()?)?,
        )),
        46 => l.go_local(tab, r.read_u32()?),
        47 => w.write_bool(l.local_first(tab, r.read_u32()?)),
        48 => l.invalidate_all(),
        49 => {
            let name = r.read_str()?;
            e.create_overlay(&name, true)?;
            l.overlay_created(&name);
        }
        50 => {
            let name = r.read_str()?;
            e.discard_overlay(&name);
            l.overlay_discarded(&name);
        }
        51 => {
            let (p, a) = l.promote_overlay(e, &r.read_str()?)?;
            pending(w, &p);
            affected(w, a);
        }
        52 => match l.step_job(e, &mut StepBudget::units(r.read_u64()?))? {
            JobStep::Idle => w.write_u8(0),
            JobStep::Running(k) => {
                w.write_u8(1);
                w.write_str(k.name());
            }
            JobStep::Done(d) => {
                w.write_u8(2);
                w.write_str(d.kind.name());
                affected(w, d.affected);
            }
        },
        53 => {
            let s = l.stats();
            for n in [
                l.epoch(),
                s.changes,
                s.subs_at_changes,
                s.marked,
                s.reruns,
                s.changed_results,
                s.fallbacks,
            ] {
                w.write_u64(n);
            }
        }
        54 => w.write_bool(l.keep(tab, r.read_u32()?)),
        55 => l.asked(tab, r.read_u32()?),
        56 => l.unanswered(tab, r.read_u32()?),
        57 => {
            let mut groups = std::collections::BTreeSet::new();
            for _ in 0..r.read_u8()? {
                groups.insert(r.read_str()?);
            }
            affected(w, l.purge_unauthorized_rows(e, &groups)?);
        }
        58 => {
            let batch = json(r)?;
            affected(w, l.apply_server_page(e, &batch, decode_rows(&r.read_bytes()?)?)?);
        }
        59 => w.write_bool(l.is_waiting(tab, r.read_u32()?)),
        _ => return Err(Error::Validation("live operation".into())),
    }
    Ok(())
}

fn overlay(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let mut ov = OptimisticOverlay::new();
    let schema = schema();
    let mut commands = CommandRegistry::new();
    commands.register("append", Append);
    let base = RowState::decode(r)?;
    for _ in 0..r.read_u8()? {
        let code = r.read_u8()?;
        let head = r.read_u64()?;
        let id = r.read_str()?;
        let fail = r.read_bool()?;
        let resolve = |_: &RowKey| {
            if fail {
                Err(Error::Storage("read".into()))
            } else {
                Ok(Some(base.clone()))
            }
        };
        let result = match code {
            0 => ov
                .push_local(id, local_write(r)?, head, &schema, &commands, resolve)
                .map(|(_, keys)| keys),
            1 => ov.rebase(&[id].into(), head, &schema, &commands, resolve),
            2 => {
                ov.clear_materialized();
                Ok(Default::default())
            }
            3 => {
                pending(w, &ov.drop_pending_where(|p| p.client_event_id == id));
                Ok(Default::default())
            }
            4 => {
                ov.reindex(&schema);
                Ok(Default::default())
            }
            _ => {
                let key = RowKey::new("m", id);
                ov.replay_key(&key, head, &schema, &commands, resolve)
                    .map(|row| {
                        w.write_bool(row.is_some());
                        if let Some(v) = row {
                            v.encode(w);
                        }
                        Default::default()
                    })
            }
        };
        w.write_bool(result.is_ok());
        if let Ok(keys) = result {
            w.write_u32(keys.len() as u32);
            for k in keys {
                k.encode(w);
            }
        }
        pending(w, ov.pending());
        w.write_u32(ov.overlay_rows().len() as u32);
        for (key, v) in ov.overlay_rows() {
            key.encode(w);
            w.write_raw(v.as_bytes());
        }
    }
    Ok(())
}

fn run(op: u32, data: &[u8]) -> Result<Vec<u8>> {
    if op == 1 {
        let (header, rows) = decode_update(data)?;
        return encode_update(&header, rows.iter().map(|(k, v)| (k, v)));
    }
    let mut r = BinReader::new(data);
    let mut w = BinWriter::new();
    if op == 2 {
        overlay(&mut r, &mut w)?;
        return Ok(w.into_bytes());
    }
    if op == 3 {
        let mut e =
            SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())?;
        e.register_command("append", Append);
        e.set_replica(r.read_bool()?)?;
        for _ in 0..r.read_u8()? {
            w.write_bool(e.apply_server_batch(&json(&mut r)?).is_ok());
            w.write_u64(e.head_seq());
            let rows = e.export_confirmed_rows(true)?;
            w.write_raw(&encode_rows(rows.iter().map(|(k, v)| (k, v))));
        }
        return Ok(w.into_bytes());
    }
    let n = r.read_u8()?;
    let calls = std::cell::Cell::new(0u8);
    let expired = || {
        calls.set(calls.get() + 1);
        calls.get() >= n
    };
    let mut b = if r.read_bool()? {
        StepBudget::timed(&expired)
    } else {
        StepBudget::units(n.into())
    };
    for _ in 0..r.read_u8()? {
        w.write_bool(match r.read_u8()? {
            0 => b.check(),
            1 => b.alone(),
            2 => b.exhausted(),
            x => b.spend((x - 3).into()),
        });
    }
    w.write_u8(calls.get());
    Ok(w.into_bytes())
}

#[no_mangle]
pub unsafe extern "C" fn sb_engine(
    op: u32,
    p: *const u8,
    n: usize,
    out: *mut u8,
    cap: usize,
) -> i64 {
    match run(op, slice(p, n)) {
        Ok(bytes) => write(&bytes, out, cap),
        Err(_) => -1,
    }
}
