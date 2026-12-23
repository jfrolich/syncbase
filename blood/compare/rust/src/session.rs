//! Queries of views and of partitions, for `../query.ts`, mirrored by `blood/trial/session.blood`.
//! What a call answers begins with a byte: 1, or the number of its error.

use std::collections::BTreeMap;
use std::sync::Arc;

use syncbase_core::codec::{BinReader, BinWriter};
use syncbase_core::index::server::executor_manifest;
use syncbase_core::layer::{get_flushed_row_with_doc_id, MemLayer, MemStack, SegmentFooters};
use syncbase_core::query::index_exec::score::{avg_len, det_ln, idf, quantized_len, term_score};
use syncbase_core::query::index_exec::view_exec::{self, full_text_lens, TailMasks, ViewJob};
use syncbase_core::query::index_exec::{
    execute_index_aggregate, execute_index_query, order_first_is_cheaper, BlockRequest, FooterCache, HostTail, IndexExecution, IndexExplain, IndexOutput, IoStats, ReadCaches, ScanSpec,
    Step, TailRow,
};
use syncbase_core::query::{QueryLimits, QueryResult, QuerySpec};
use syncbase_core::{
    decode_rows, encode_row, encode_rows, BlockCache, FieldStats, BlockTransformerRef, Error, Manifest, ObjectStore, PartitionedExecution, PartitionedKind, PartitionedOutput, ReadView, Result, RowKey, RowState,
    SchemaDescriptor, SyncFilter, Value,
};

use crate::history::{opt, texts};
use crate::index::transformer;
use crate::store::{json, JsObjects as S};

pub fn run(op: u32, r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    match op {
        1 => session(r, w),
        2 => partitions(r, w),
        3 => {
            let (segments, index) = (json(r)?, json(r)?);
            let levels = opt(r, json)?;
            put_json(w, &executor_manifest(segments, &index, levels.as_ref(), r.read_u64()?, r.read_u32()?)?);
            Ok(())
        }
        4 => {
            for _ in 0..r.read_u32()? { w.write_u64(det_ln(f64::from_bits(r.read_u64()?)).to_bits()) }
            for _ in 0..r.read_u32()? { w.write_u32(quantized_len(r.read_u32()?)) }
            for _ in 0..r.read_u32()? { w.write_bool(order_first_is_cheaper(r.read_u64()?, r.read_u64()?, r.read_u64()?)) }
            for _ in 0..r.read_u32()? {
                let (tf, len, df) = (r.read_u32()?, r.read_u32()?, r.read_u64()?);
                let s = FieldStats { docs: r.read_u64()?, tokens: r.read_u64()? };
                w.write_u64(term_score(tf, quantized_len(len), idf(df, s.docs), avg_len(s)).to_bits());
            }
            Ok(())
        }
        5 => cold(r, w),
        6 => { put_json(w, &json::<Vec<TailRow>>(r)?); Ok(()) }
        8 => tail_rows(r, w),
        _ => Err(Error::Validation("op".into())),
    }
}

fn put_json<T: serde::Serialize>(w: &mut BinWriter, x: &T) { w.write_bytes(&serde_json::to_vec(x).unwrap()) }

fn code(e: &Error) -> u8 {
    match e {
        Error::InvalidQuery(_) => 5,
        Error::QueryLimitExceeded(_) => 6,
        Error::UnknownModel(_) => 7,
        Error::Validation(_) => 3,
        Error::BlockTransform(_) => 4,
        _ => 2,
    }
}

fn filter(r: &mut BinReader<'_>) -> Result<Option<SyncFilter>> {
    opt(r, |r| Ok(SyncFilter { sync_groups: texts(r)?.into_iter().collect(), subscriptions: Default::default() }))
}

/// Those that the runner varies.
fn limits(r: &mut BinReader<'_>) -> Result<QueryLimits> {
    let mut out = QueryLimits::default();
    if r.read_bool()? {
        for x in [
            &mut out.max_depth, &mut out.max_clauses, &mut out.max_membership_values, &mut out.max_sort_fields, &mut out.max_limit, &mut out.max_distinct_groups,
            &mut out.max_aggregate_groups, &mut out.default_aggregate_page_groups,
        ] { *x = r.read_u32()? as usize }
    }
    Ok(out)
}

fn bound(r: &mut BinReader<'_>) -> Result<Option<(String, bool)>> { opt(r, |r| Ok((r.read_str()?, r.read_bool()?))) }

fn scan_spec(r: &mut BinReader<'_>) -> Result<ScanSpec> {
    Ok(ScanSpec { model: r.read_str()?, index: r.read_str()?, lo: bound(r)?, hi: bound(r)?, limit: opt(r, |r| Ok(r.read_u32()? as usize))?, descending: r.read_bool()? })
}

fn caches(r: &mut BinReader<'_>) -> Result<Option<ReadCaches>> {
    let data = |n: u64| Arc::new(BlockCache::new(n as usize));
    Ok(match r.read_u8()? {
        0 => None,
        1 => Some(ReadCaches::new(data(r.read_u64()?))),
        2 => { let d = data(r.read_u64()?); Some(ReadCaches::with_budgets(d, r.read_u64()? as usize, r.read_u64()? as usize)) }
        _ => Some(ReadCaches::pooled(r.read_u64()? as usize)),
    })
}

fn layer(r: &mut BinReader<'_>, schema: &SchemaDescriptor) -> Result<MemLayer> {
    let mut l = MemLayer::new();
    if r.read_bool()? { l.set_rows_only(true, schema) }
    for _ in 0..r.read_u32()? {
        match r.read_u8()? {
            0 => { let key = RowKey::decode(r)?; l.upsert(key, RowState::decode(r)?, schema) }
            1 => { l.remove_deferred(&RowKey::decode(r)?); }
            _ => { l.remove(&RowKey::decode(r)?, schema); }
        }
    }
    Ok(l)
}

/// The documents that the rows of `l` supersede, but those of `below`.
fn masks(l: &MemLayer, below: Option<&MemLayer>, manifest: &Manifest, footers: &SegmentFooters, schema: &SchemaDescriptor) -> Result<TailMasks> {
    let mut m = TailMasks::default();
    for key in l.rows().keys() {
        if below.is_some_and(|b| b.contains_key(key)) { continue }
        if let Some((row, Some(doc))) = get_flushed_row_with_doc_id(&S, manifest, footers, key)? {
            if !row.is_deleted() { m.apply(&key.model, doc, &full_text_lens(schema, &key.model, &row), true) }
        }
    }
    Ok(m)
}

/// Several states of one store, one after the other, read through the same caches.
fn session(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = transformer(r.read_u32()?);
    let schema: SchemaDescriptor = json(r)?;
    let caches = caches(r)?.ok_or_else(|| Error::Validation("caches".into()))?;
    for _ in 0..r.read_u32()? {
        let manifest: Manifest = json(r)?;
        let footers = SegmentFooters::new(t.clone());
        let frozen = opt(r, |r| layer(r, &schema))?;
        let active = layer(r, &schema)?;
        let overlays = (0..r.read_u32()?).map(|_| layer(r, &schema)).collect::<Result<Vec<_>>>()?;
        let below = frozen.as_ref().map(|f| masks(f, None, &manifest, &footers, &schema)).transpose()?;
        let own = masks(&active, frozen.as_ref(), &manifest, &footers, &schema)?;
        let mut view = ReadView::new(&schema, &S, &manifest, &footers, MemStack::new(frozen.as_ref(), &active), Vec::new(), [below.as_ref(), Some(&own)], &caches);
        for l in &overlays { view = view.with_overlay(l) }
        for _ in 0..r.read_u32()? {
            let mut one = BinWriter::new();
            call(&view, &t, r, &mut one)?;
            w.write_bytes(one.as_slice());
        }
    }
    Ok(())
}

fn put<T>(w: &mut BinWriter, x: Result<T>, f: impl FnOnce(&mut BinWriter, T)) {
    match x {
        Ok(x) => { w.write_u8(1); f(w, x) }
        Err(e) => w.write_u8(code(&e)),
    }
}

fn put_rows(w: &mut BinWriter, rows: Vec<(RowKey, RowState)>) { w.write_raw(&encode_rows(rows.iter().map(|(k, r)| (k, r)))) }

/// A result with its rows apart, as the Wasm engine hands it to JS.
fn result_frame(mut x: QueryResult) -> Vec<u8> {
    let w = &mut BinWriter::new();
    let rows: Vec<_> = x.hits.iter_mut().map(|h| h.row.take()).collect();
    put_json(w, &x);
    w.write_u32(rows.len() as u32);
    for row in &rows {
        w.write_bool(row.is_some());
        if let Some(row) = row { row.encode(w) }
    }
    std::mem::take(w).into_bytes()
}

/// The report as hosts get it; without what depends on the state of shared caches unless `exact`.
fn put_explain(w: &mut BinWriter, mut x: IndexExplain, exact: bool) {
    if !exact { x.io = IoStats::default() }
    let mut j = serde_json::to_value(&x).unwrap();
    j["text"] = x.format_text().into();
    put_json(w, &j);
}

fn call(v: &ReadView<'_, S>, t: &BlockTransformerRef, r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    match r.read_u8()? {
        0 => {
            let (mut spec, f, pages, twist) = (json::<QuerySpec>(r)?, filter(r)?, r.read_u32()?, r.read_u8()?);
            let limits = limits(r)?;
            for _ in 0..pages {
                let x = view_exec::query(v, &spec, f.as_ref(), &limits);
                let next = x.as_ref().ok().and_then(|x| x.next_cursor.clone());
                put(w, x, |w, x| { put_json(w, &x); w.write_bytes(&result_frame(x)) });
                let Some(mut c) = next else { break };
                match twist {
                    1 => { c.sort_values.pop(); }
                    2 => c.sort_values.push(Value::I64(3)),
                    3 => if let Some(x) = c.sort_values.first_mut() { *x = Value::Null },
                    4 => if let Some(x) = c.sort_values.first_mut() { *x = Value::I64(3) },
                    5 => c.last_id.clear(),
                    _ => {}
                }
                spec.after = Some(c);
                spec.offset = None;
            }
        }
        1 => {
            let (spec, f, limits) = (json(r)?, filter(r)?, limits(r)?);
            put(w, view_exec::count(v, &spec, f.as_ref(), &limits), |w, n| w.write_u64(n as u64));
        }
        2 => {
            let (spec, f, limits) = (json(r)?, filter(r)?, limits(r)?);
            put(w, view_exec::aggregate(v, &spec, f.as_ref(), &limits), |w, x| put_json(w, &x));
        }
        3 => {
            let (spec, f, analyze) = (json(r)?, filter(r)?, r.read_bool()?);
            put(w, view_exec::explain(v, &spec, f.as_ref(), &limits(r)?, analyze), |w, x| put_explain(w, x, !analyze));
        }
        4 => {
            let (s, f) = (scan_spec(r)?, filter(r)?);
            let frame = view_exec::scan_frame(v, &s, f.as_ref());
            // Rust refuses the key of a number that is not finite here, though its frame has the rows.
            let rows = match (view_exec::scan(v, &s, f.as_ref()), &frame) { (Err(Error::InvalidQuery(_)), Ok(x)) => decode_rows(x), (x, _) => x };
            let n = match (view_exec::scan_count(v, &s, f.as_ref()), &rows) { (Err(Error::InvalidQuery(_)), Ok(x)) => Ok(x.len()), (x, _) => x };
            // Rust's frame of the rows of one key ascends even if the scan descends.
            let frame = match &rows { Ok(x) if s.descending && s.lo == s.hi => Ok(encode_rows(x.iter().map(|(k, r)| (k, r)))), _ => frame };
            put(w, rows, put_rows);
            put(w, frame, |w, x| w.write_raw(&x));
            put(w, n, |w, n| w.write_u64(n as u64));
        }
        5 => {
            let (model, ids) = (r.read_str()?, texts(r)?);
            put(w, v.get_many(&model, &ids), |w, rows| for (id, row) in rows { w.write_str(&id); row.encode(w) });
        }
        6 => {
            let (model, start, end) = (r.read_str()?, opt(r, |r| r.read_str())?, opt(r, |r| r.read_str())?);
            let (limit, f) = (opt(r, |r| Ok(r.read_u32()? as usize))?, filter(r)?);
            // Rust's maps panic on a range that ends before it starts.
            let empty = matches!(&end, Some(e) if start.as_deref().unwrap_or("") > e.as_str());
            let rows = if empty { Ok(vec![]) } else { v.scan_range(&model, start.as_deref(), end.as_deref(), limit, f.as_ref()) };
            put(w, rows, put_rows);
        }
        7 => {
            let (group, model) = (r.read_str()?, opt(r, |r| r.read_str())?);
            put(w, v.scan_sync_group(&group, model.as_deref()), put_rows);
        }
        8 => stepped(v, t, r, w)?,
        // A server warms its lists with crate-private functions; answers are the same without.
        _ => for _ in 0..r.read_u32()? { json::<QuerySpec>(r)?; filter(r)?; },
    }
    Ok(())
}

/// Which of the ranges asked for come before the next step, in what order.
struct Late(u64);

impl Late {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
    fn fetch(&mut self, reqs: Vec<BlockRequest>, key: impl Fn(&str) -> String) -> Result<Vec<(BlockRequest, Vec<u8>)>> {
        let (all, n) = (self.0 == 0, reqs.len());
        let sure = if all { 0 } else { self.next() as usize % n.max(1) };
        let mut out = Vec::new();
        for (i, q) in reqs.into_iter().enumerate() {
            if !all && i != sure && self.next() % 2 == 0 { continue }
            let bytes = S.get_range(&key(&q.key), q.offset, q.len as usize)?;
            out.push((q, bytes));
        }
        if !all && self.next() % 2 == 0 { out.reverse() }
        Ok(out)
    }
}

/// What a host may do wrong: 1 a range nobody asked for, 2 bytes missing, 3 a bit changed, 4 a range twice, 5 a byte too many.
fn spoil(given: &mut Vec<(BlockRequest, Vec<u8>)>, fault: u8) {
    let n = given[0].1.len();
    match fault {
        1 => given.push((BlockRequest { key: "nope".into(), offset: 8, len: 4 }, vec![0; 4])),
        2 => given[0].1.truncate(n - 1),
        3 => given[0].1[n / 2] ^= 4,
        4 => given.push(given[0].clone()),
        5 => given[0].1.push(0),
        _ => {}
    }
}

fn put_requests(w: &mut BinWriter, reqs: &[BlockRequest]) {
    w.write_u32(reqs.len() as u32);
    for q in reqs { w.write_str(&q.key); w.write_u64(q.offset); w.write_u64(q.len) }
}

fn put_output(w: &mut BinWriter, out: IndexOutput) {
    match out {
        IndexOutput::Query(x) => put_json(w, &x),
        IndexOutput::Aggregate(x) => put_json(w, &x),
        IndexOutput::Count(n) => w.write_u64(n),
        IndexOutput::Rows(rows) => put_rows(w, rows),
    }
}

/// One query with caches of its own, or the shared ones, a step at a time. Every round of
/// requests is in the answer if the caches are its own.
fn stepped(v: &ReadView<'_, S>, t: &BlockTransformerRef, r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let (kind, shared, mut late, fault, mut before) = (r.read_u8()?, r.read_bool()?, Late(r.read_u64()?), r.read_u8()?, r.read_u8()?);
    let (scan, spec) = if kind >= 3 { let s = scan_spec(r)?; let m = s.model.clone(); (Some(s), QuerySpec::new(m)) } else { (None, json(r)?) };
    let (f, limits) = (filter(r)?, limits(r)?);
    let made = if shared {
        let job = match (kind, &scan) { (0, _) => ViewJob::Query(&spec), (1, _) => ViewJob::Count(&spec), (2, _) => ViewJob::Aggregate(&spec), (k, s) => ViewJob::Scan(s.as_ref().unwrap(), k == 4) };
        view_exec::execution(v, job, f.as_ref(), &limits)
    } else {
        (|| {
            if kind < 3 { spec.validate(&limits)? }
            if v.schema().get_model(&spec.model).is_none() { return Err(Error::UnknownModel(spec.model.clone())) }
            let (tail, c, f, s) = (view_exec::tail(v, &spec.model)?, FooterCache::default(), f.clone(), spec.clone());
            Ok(match kind {
                0 => IndexExecution::query(v.schema(), v.manifest(), s, f, tail, &limits, &c)?,
                1 => IndexExecution::count(v.schema(), v.manifest(), s, f, tail, &limits, &c)?,
                2 => IndexExecution::aggregate(v.schema(), v.manifest(), s, f, tail, &limits, &c)?,
                k => IndexExecution::scan(v.schema(), v.manifest(), scan.clone().unwrap(), k == 4, f, tail, &c)?,
            }.with_block_transformer(t.clone()))
        })()
    };
    let mut e = match made { Ok(e) => e, Err(x) => { w.write_u8(code(&x)); return Ok(()) } };
    put_explain(w, e.explain(), true);
    let mut given = Vec::new();
    loop {
        match e.step(std::mem::take(&mut given)) {
            Err(x) => {
                // Whether it stays failed.
                w.write_u8(9);
                w.write_bool(e.step(vec![]).is_err());
                w.write_u8(code(&x));
                return Ok(());
            }
            Ok(Step::Done(out)) => {
                w.write_u8(1);
                put_output(w, out);
                put_explain(w, e.explain(), !shared);
                return Ok(());
            }
            Ok(Step::Need(reqs)) => {
                if !shared { w.write_u8(0); put_requests(w, &reqs); put_explain(w, e.explain(), true) }
                given = late.fetch(reqs, |k| k.to_string())?;
                if before == 0 { spoil(&mut given, fault) }
                before = before.wrapping_sub(1);
            }
        }
    }
}

/// Rows of a host over a store, without a view or caches.
fn cold(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let (schema, manifest, spec) = (json(r)?, json(r)?, json::<QuerySpec>(r)?);
    let (f, rows, limits) = (filter(r)?, json(r)?, limits(r)?);
    if spec.aggregate.is_some() {
        put(w, execute_index_aggregate(&S, &schema, &manifest, &spec, f.as_ref(), rows, &limits), |w, x| put_json(w, &x));
    } else {
        put(w, execute_index_query(&S, &schema, &manifest, &spec, f.as_ref(), rows, &limits), |w, x| put_json(w, &x));
    }
    Ok(())
}

/// Rows as a host that keeps them over a store has them.
fn tail_rows(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let footers = SegmentFooters::new(transformer(r.read_u32()?));
    let (schema, manifest): (SchemaDescriptor, Manifest) = (json(r)?, json(r)?);
    let mut out = Vec::new();
    for _ in 0..r.read_u32()? {
        let mut x = TailRow { key: RowKey::decode(r)?, row: RowState::decode(r)?, flushed_doc_id: None, flushed_lens: BTreeMap::new() };
        if let Some((old, Some(doc))) = get_flushed_row_with_doc_id(&S, &manifest, &footers, &x.key)? {
            if !old.is_deleted() { (x.flushed_doc_id, x.flushed_lens) = (Some(doc), full_text_lens(&schema, &x.key.model, &old)) }
        }
        out.push(x);
    }
    put_json(w, &out);
    Ok(())
}

/// A change to the rows a host holds.
fn change(tail: &mut HostTail, schema: &SchemaDescriptor, r: &mut BinReader<'_>) -> Result<()> {
    if r.read_bool()? { tail.update(schema, json(r)?); return Ok(()) }
    let removed = (0..r.read_u32()?).map(|_| RowKey::decode(r)).collect::<Result<Vec<_>>>()?;
    tail.apply(schema, json(r)?, &removed);
    Ok(())
}

/// The pages of one query over partitions, with a change to a tail after each was begun.
fn partitions(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
    let t = transformer(r.read_u32()?);
    let schema: SchemaDescriptor = json(r)?;
    let shared = caches(r)?.map(Arc::new);
    let (kind, mut spec, f, limits, pages, mut late) = (r.read_u8()?, json::<QuerySpec>(r)?, filter(r)?, limits(r)?, r.read_u32()?, Late(r.read_u64()?));
    let mut parts: Vec<(String, Manifest, HostTail)> = Vec::new();
    for _ in 0..r.read_u32()? {
        let (id, manifest) = (r.read_str()?, json(r)?);
        let mut tail = HostTail::new(&schema, &spec.model, vec![]);
        for _ in 0..r.read_u32()? { change(&mut tail, &schema, r)? }
        parts.push((id, manifest, tail));
    }
    let kind = [PartitionedKind::Query, PartitionedKind::Count, PartitionedKind::Aggregate][kind as usize];
    // Empty after the first page.
    let mut later = BTreeMap::new();
    let mut footers = vec![FooterCache::default(); parts.len()];
    for i in 0..parts.len() { if r.read_bool()? { later.insert(i, ()); } }
    for page in 0..pages {
        let made = PartitionedExecution::new(kind, &schema, spec.clone(), f.clone(), &limits).and_then(|x| {
            let mut x = x.with_block_transformer(t.clone());
            for ((id, manifest, tail), kept) in parts.iter().zip(&footers) {
                x.add_partition_with_tail(id, manifest, tail, kept, shared.clone().map(|c| (c, id.clone())))?;
            }
            Ok(x)
        });
        let mut e = match made { Ok(e) => e, Err(x) => { w.write_u8(code(&x)); return Ok(()) } };
        put_explain(w, e.explain(), true);
        if page == 0 { for i in later.keys() { change(&mut parts[*i].2, &schema, r)? } }
        let mut given = Vec::new();
        let next = loop {
            match e.step(std::mem::take(&mut given)) {
                Err(x) => { w.write_u8(code(&x)); return Ok(()) }
                Ok(Step::Done(out)) => {
                    w.write_u8(1);
                    let next = match &out { PartitionedOutput::Query(q) => q.next_cursor.clone(), _ => None };
                    match out {
                        PartitionedOutput::Query(x) => put_json(w, &x),
                        PartitionedOutput::Aggregate(x) => put_json(w, &x),
                        PartitionedOutput::Count(n) => w.write_u64(n),
                    }
                    put_explain(w, e.explain(), shared.is_none());
                    if shared.is_some() { for (i, kept) in footers.iter_mut().enumerate() { kept.absorb(e.footer_cache(i).unwrap()) } }
                    break next;
                }
                Ok(Step::Need(reqs)) => {
                    if shared.is_none() { w.write_u8(0); put_requests(w, &reqs) }
                    given = late.fetch(reqs, |k| k.replacen(':', "/", 1))?;
                }
            }
        };
        if next.is_none() { break }
        spec.after = next;
        spec.offset = None;
    }
    Ok(())
}

/// A view with calls to time: 0 a query as a frame, 1 a count, 2 an index scan as a frame, 3 a point read.
struct Bench { schema: SchemaDescriptor, manifest: Manifest, footers: SegmentFooters, active: MemLayer, masks: TailMasks, caches: ReadCaches, calls: Vec<(u8, String, String)> }

impl Bench {
    fn load(r: &mut BinReader<'_>) -> Result<Self> {
        let (schema, manifest): (SchemaDescriptor, Manifest) = (json(r)?, json(r)?);
        let (footers, active) = (SegmentFooters::new(transformer(0)), layer(r, &schema)?);
        let masks = masks(&active, None, &manifest, &footers, &schema)?;
        let calls = (0..r.read_u32()?).map(|_| Ok((r.read_u8()?, r.read_str()?, r.read_str()?))).collect::<Result<_>>()?;
        Ok(Self { schema, manifest, footers, active, masks, caches: ReadCaches::new(Arc::new(BlockCache::default())), calls })
    }
    fn call(&self, i: u32) -> Result<i64> {
        let v = ReadView::new(&self.schema, &S, &self.manifest, &self.footers, MemStack::new(None, &self.active), Vec::new(), [None, Some(&self.masks)], &self.caches);
        let (code, a, b) = &self.calls[i as usize];
        let spec = || serde_json::from_str::<QuerySpec>(a).map_err(|e| Error::InvalidQuery(e.to_string()));
        let limits = QueryLimits::default();
        Ok(match code {
            0 => result_frame(view_exec::query(&v, &spec()?, None, &limits)?).len() as i64,
            1 => view_exec::count(&v, &spec()?, None, &limits)? as i64,
            2 => v.scan_index_frame("Issue", a, b, None)?.len() as i64,
            _ => v.get("Issue", a)?.map_or(0, |x| encode_row(&x).len() as i64),
        })
    }
}

/// # Safety
/// The range is valid.
#[no_mangle]
pub unsafe extern "C" fn sb_view_open(p: *const u8, n: usize) -> u64 { Box::into_raw(Box::new(Bench::load(&mut BinReader::new(crate::slice(p, n))).unwrap())) as u64 }

/// # Safety
/// `h` came from `sb_view_open`.
#[no_mangle]
pub unsafe extern "C" fn sb_view_run(h: u64, from: u32, to: u32) -> i64 { let b = &*(h as *const Bench); (from..to).map(|i| b.call(i).unwrap()).sum() }
