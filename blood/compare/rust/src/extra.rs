//! Engine calls that hosts make less often; see `trial/engine_extra.blood`.
use crate::{
    engine::{affected, local_write, pending, Engine},
    store::json,
    BinReader, BinWriter,
};
use syncbase_core::*;

/// The host merger `JoinedText` of the Blood trial.
struct JoinedText(SchemaDescriptor);
impl CrdtMerger for JoinedText {
    fn compact(&self, model: &str, field: &str, state: &mut CrdtFieldState) -> Result<()> {
        let built_in = BuiltInCrdtMerger::new(&self.0);
        if built_in.codec_for(model, field).as_deref() != Some("joined_text") {
            return built_in.compact(model, field, state);
        }
        if state.updates.is_empty() {
            return Ok(());
        }
        AppendOnlyCrdtMerger.compact(model, field, state)?;
        let mut inputs = vec![];
        if !state.checkpoint.is_empty() {
            inputs.push(state.checkpoint.clone());
        }
        inputs.extend(state.updates.iter().map(|(_, u)| u.clone()));
        match inputs.iter().filter_map(|x| x.first()).find(|x| **x >= 254) {
            Some(254) => return Ok(()),
            Some(_) => return Err(Error::Validation("joined text".into())),
            None => {}
        }
        state.checkpoint = inputs.concat();
        state.checkpoint.push(inputs.len() as u8);
        state.updates.clear();
        Ok(())
    }
}

fn texts(r: &mut BinReader<'_>) -> Result<Vec<String>> {
    (0..r.read_u8()?).map(|_| r.read_str()).collect()
}
fn view(r: &mut BinReader<'_>) -> Result<(u8, String)> {
    Ok((r.read_u8()?, r.read_str()?))
}
fn tail((kind, name): &(u8, String)) -> TailView<'_> {
    match kind {
        0 => TailView::Optimistic,
        1 => TailView::Confirmed,
        _ => TailView::Overlay(name),
    }
}

pub fn operation(
    e: &mut Engine,
    code: u32,
    r: &mut BinReader<'_>,
    w: &mut BinWriter,
) -> Result<()> {
    match code {
        60 => e.set_rows_only(r.read_bool()?),
        61 => e.set_unlogged(r.read_bool()?),
        62 => {
            let field = r.read_str()?;
            let id = r.read_str()?;
            let rows = r.read_bytes()?;
            affected(
                w,
                e.replace_scope_confirmed(&[("m".into(), field)], &id, &rows)?,
            );
        }
        63 => {
            let rows = e.tail_rows(tail(&view(r)?))?;
            w.write_raw(&encode_rows(rows.iter().map(|(k, v)| (k, v))));
        }
        64 => {
            let v = view(r)?;
            let keys = e.op_row_keys(&json(r)?, tail(&v));
            w.write_bool(keys.is_some());
            for k in keys.into_iter().flatten() {
                k.encode(w);
            }
        }
        65 => {
            let v = view(r)?;
            let key = RowKey::decode(r)?;
            let row = e.row_over_base(&key, &RowState::decode(r)?, tail(&v))?;
            w.write_bool(row.is_some());
            if let Some(x) = row {
                x.encode(w);
            }
        }
        66 => {
            let allowed_groups = if r.read_bool()? {
                Some([r.read_str()?].into())
            } else {
                None
            };
            let mut keys = std::collections::BTreeSet::new();
            for _ in 0..r.read_u32()? {
                keys.insert(RowKey::decode(r)?);
            }
            w.write_bool(e.start_job(JobRequest::Evict {
                keys,
                allowed_groups,
            })?);
        }
        67 => {
            let limit = r.read_u64()?;
            let calls = std::cell::Cell::new(0u64);
            let expired = || {
                calls.set(calls.get() + 1);
                calls.get() >= limit
            };
            let step = e.step_job(&mut StepBudget::timed(&expired));
            w.write_bool(step.is_ok());
            if let Ok(JobStep::Done(d)) = step {
                affected(w, d.affected);
            }
            w.write_str(e.job_phase().unwrap_or(""));
            w.write_u64(calls.get());
        }
        68 => w.write_str(match e.due_job() {
            None => "",
            Some(JobRequest::Flush) => "flush",
            Some(JobRequest::Checkpoint) => "checkpoint",
            Some(JobRequest::Compact { .. }) => "compact",
            Some(JobRequest::IndexMerge { .. }) => "merge",
            Some(JobRequest::Evict { .. }) => "evict",
        }),
        69 => affected(w, e.hydrate_rows_frame(r.read_bytes()?, None)?),
        74 => affected(w, e.hydrate_partial_rows(decode_rows(&r.read_bytes()?)?)?),
        75 => {
            let mut models = vec![];
            for _ in 0..r.read_u8()? {
                models.push(r.read_str()?);
            }
            let mut slices = vec![];
            for _ in 0..r.read_u8()? {
                slices.push((r.read_str()?, r.read_str()?, r.read_str()?));
            }
            for k in e.uncovered_rows(&models, &slices)? {
                k.encode(w);
            }
        }
        76 => {
            let done = e.apply_local("refused", local_write(r)?);
            let known = ["invalid row ID", "invalid CRDT ", "invalid write", "duplicate_id", "partition_required"];
            w.write_str(match &done {
                Err(Error::Validation(why)) if known.iter().any(|k| why.starts_with(k)) => why,
                _ => "",
            });
            w.write_bool(done.is_ok());
        }
        77 => {
            let rows = decode_rows(&r.read_bytes()?)?;
            let head = r.read_u64()?;
            let mut partitions = std::collections::BTreeMap::new();
            for _ in 0..r.read_u8()? {
                partitions.insert(r.read_str()?, r.read_u64()?);
            }
            let groups = if r.read_bool()? { Some(texts(r)?.into_iter().collect()) } else { None };
            let mut slices = vec![];
            for _ in 0..r.read_u8()? {
                slices.push((r.read_str()?, r.read_str()?, r.read_str()?));
            }
            affected(w, e.replace_replica(rows, head, partitions, Coverage { groups, slices })?);
        }
        78 => {
            let slice = (r.read_str()?, r.read_str()?, r.read_str()?);
            affected(w, e.hydrate_slice(slice, decode_rows(&r.read_bytes()?)?)?);
        }
        79 => {
            let (rows, lacks) = e.confirm_groups(&texts(r)?.into_iter().collect())?;
            affected(w, rows);
            w.write_bool(lacks);
        }
        81 => e.trim_replica(r.read_u8()?.into(), r.read_u8()?.into())?,
        82 => {
            for (model, index, key) in e.held_slices()? {
                w.write_str(&model);
                w.write_str(&index);
                w.write_str(&key);
            }
        }
        83 => {
            pending(w, &e.take_dropped_writes());
            for clash in e.take_id_clashes() {
                clash.key.encode(w);
                w.write_str(&clash.shown);
                w.write_str(&clash.hidden);
            }
        }
        84 => {
            let batch: ServerBatch = json(r)?;
            let rows = decode_rows(&r.read_bytes()?)?;
            affected(w, live::LiveTable::new().apply_server_page(e, &batch, rows)?);
        }
        85 => {
            let known = ["missing event partition", "event outside covered prefix", "ambiguous eviction partition",
                "missing eviction partition", "eviction outside covered prefix"];
            if let Err(Error::Validation(why)) = e.apply_server_batch(&json(r)?) {
                if known.contains(&why.as_str()) {
                    w.write_raw(why.as_bytes());
                }
            }
        }
        72 => {
            for k in e.objects_pending_release() {
                w.write_str(&k);
            }
        }
        73 => {
            let watermark = r.read_u64()?;
            let merger = JoinedText(e.schema().clone());
            let meta = if r.read_bool()? {
                let ir: SchemaIR = json(r)?;
                let schema = e.schema().clone();
                e.compact_all_with_migrations(
                    schema,
                    ir.schema_version,
                    &ir.migrations,
                    watermark,
                    Some(&merger),
                )?
            } else {
                e.compact_all(watermark, Some(&merger))?
            };
            w.write_bool(meta.is_some());
        }
        _ => return Err(Error::Validation("operation".into())),
    }
    Ok(())
}
