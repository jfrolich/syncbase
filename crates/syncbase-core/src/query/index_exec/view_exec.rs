//! Queries of a [`ReadView`]: the engine's index, its in-memory layers as
//! the [`Tail`], and its shared [`ReadCaches`].

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeBounds;

use super::{
    FooterCache, IndexExecution, IndexExplain, IndexOutput, OverlayMasks, RowRef, ScanSpec, Tail,
    OVERLAY_MASK_VIEWS,
};
use crate::error::{Error, Result};
use crate::index::DocSet64;
use crate::layer::{get_flushed_row_with_doc_id, MemLayer, ReadView};
use crate::manifest::FieldStats;
use crate::protocol::SyncFilter;
use crate::query::{AggregateResult, FilterExpr, QueryLimits, QueryResult, QuerySpec};
use crate::schema::{full_text_len, SchemaDescriptor};
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState, Value};

/// Flushed versions superseded by memtable rows, per model: their document
/// ids and their full-text statistics (RFC 0003 section 9.4). The engine
/// keeps it next to its flushed bases.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TailMasks {
    pub ids: BTreeMap<String, DocSet64>,
    pub stats: BTreeMap<String, BTreeMap<String, FieldStats>>,
}

impl TailMasks {
    pub fn clear(&mut self) {
        self.ids.clear();
        self.stats.clear();
    }

    /// Add (or with `sign < 0` remove) flushed document `id` of `model`
    /// with full-text field lengths `lens`.
    pub fn apply(&mut self, model: &str, id: u64, lens: &BTreeMap<String, u32>, add: bool) {
        let ids = self.ids.entry(model.to_string()).or_default();
        let changed = if add { ids.insert(id) } else { ids.remove(id) };
        if ids.is_empty() {
            self.ids.remove(model);
        }
        if !changed || lens.is_empty() {
            return;
        }
        let per_model = self.stats.entry(model.to_string()).or_default();
        for (field, len) in lens {
            let s = per_model.entry(field.clone()).or_default();
            if add {
                s.docs += 1;
                s.tokens += u64::from(*len);
            } else {
                s.docs = s.docs.saturating_sub(1);
                s.tokens = s.tokens.saturating_sub(u64::from(*len));
            }
            if *s == FieldStats::default() {
                per_model.remove(field);
            }
        }
        if per_model.is_empty() {
            self.stats.remove(model);
        }
    }
}

/// Lengths in tokens of the full-text fields of a live row (fields without
/// tokens omitted), as the index counts them.
pub fn full_text_lens(schema: &SchemaDescriptor, model: &str, row: &RowState) -> BTreeMap<String, u32> {
    let mut out = BTreeMap::new();
    if row.is_deleted() {
        return out;
    }
    let Some(m) = schema.get_model(model) else {
        return out;
    };
    for f in m.fields.iter().filter(|f| f.full_text) {
        if let Some(Value::String(s)) = row.scalar_field(&f.name) {
            let len = full_text_len(s);
            if len > 0 {
                out.insert(f.name.clone(), len);
            }
        }
    }
    out
}

/// The in-memory rows of `view` for `model`.
pub fn tail<'a, O: ObjectStore>(view: &ReadView<'a, O>, model: &str) -> Result<Tail<'a>> {
    if view
        .memtable
        .layers()
        .chain(view.overlays.iter().copied())
        .any(MemLayer::rows_only)
    {
        return Err(Error::InvalidQuery(
            "this engine keeps rows without postings (a server hot engine): \
             query through the index reader"
                .into(),
        ));
    }
    let mut masked = DocSet64::new();
    let mut masked_stats: BTreeMap<String, FieldStats> = BTreeMap::new();
    // The layers' masks are disjoint (a key is in at most one layer's
    // flushed bases).
    for m in view.masked.iter().flatten() {
        if let Some(ids) = m.ids.get(model) {
            masked = if masked.is_empty() { ids.clone() } else { masked.union(ids) };
        }
        for (field, s) in m.stats.get(model).into_iter().flatten() {
            let t = masked_stats.entry(field.clone()).or_default();
            t.docs += s.docs;
            t.tokens += s.tokens;
        }
    }
    // Overlay rows over flushed rows the memtable does not hold: their
    // flushed versions come from the engine's cache (a point read on a
    // miss), and what they add to the masks is kept per view.
    if !view.overlays.is_empty() {
        let mut cache = view.caches.flushed_versions(view.manifest);
        let versions: Vec<u64> = view
            .memtable
            .layers()
            .chain(view.overlays.iter().copied())
            .map(MemLayer::version)
            .collect();
        let pos = cache
            .views
            .iter()
            .position(|(m, v, _)| m == model && *v == versions);
        let add = match pos {
            Some(i) => cache.views[i].2.clone(),
            None => {
                let add = overlay_masks(view, model, &mut cache.rows)?;
                if cache.views.len() >= OVERLAY_MASK_VIEWS {
                    cache.views.remove(0);
                }
                cache.views.push((model.to_string(), versions, add.clone()));
                add
            }
        };
        // An overlay row's flushed id is never one of the memtable's masks
        // (those rows are skipped), so the sets are disjoint.
        masked = masked.union(&add.ids);
        for (field, s) in add.stats {
            let t = masked_stats.entry(field).or_default();
            t.docs += s.docs;
            t.tokens += s.tokens;
        }
    }
    let mut layers: Vec<&MemLayer> = view.memtable.layers().collect();
    layers.extend(view.overlays.iter().copied());
    Ok(Tail::layers(layers, masked, masked_stats))
}

/// The flushed documents (and their full-text statistics) that the
/// overlays of `view` supersede beyond the memtable's masks: the live
/// flushed version of every overlay row the memtable does not hold.
/// `versions` caches each row's flushed version (`None`: none live).
pub(crate) fn overlay_masks<O: ObjectStore>(
    view: &ReadView<'_, O>,
    model: &str,
    versions: &mut super::FlushedVersionMap,
) -> Result<OverlayMasks> {
    let mut add = OverlayMasks::default();
    let mut seen: BTreeSet<&RowKey> = BTreeSet::new();
    for layer in &view.overlays {
        for (key, _) in layer.scan_model(model) {
            if view.memtable.contains_key(key) || !seen.insert(key) {
                continue;
            }
            if !versions.contains_key(key) {
                let version = match get_flushed_row_with_doc_id(
                    view.objects,
                    view.manifest,
                    view.footer_cache,
                    key,
                )? {
                    Some((row, Some(id))) if !row.is_deleted() => {
                        Some((id, full_text_lens(view.schema, model, &row)))
                    }
                    _ => None,
                };
                versions.insert(key.clone(), version);
            }
            if let Some(Some((id, lens))) = versions.get(key) {
                if add.ids.insert(*id) {
                    for (field, len) in lens {
                        let s = add.stats.entry(field.clone()).or_default();
                        s.docs += 1;
                        s.tokens += u64::from(*len);
                    }
                }
            }
        }
    }
    Ok(add)
}

/// What to execute over a view.
pub enum ViewJob<'s> {
    Query(&'s QuerySpec),
    Count(&'s QuerySpec),
    Aggregate(&'s QuerySpec),
    Scan(&'s ScanSpec, bool),
}

/// An execution over `view` (not yet started), for callers that drive
/// [`IndexExecution::step`] themselves.
pub fn execution<'a, O: ObjectStore>(
    view: &ReadView<'a, O>,
    job: ViewJob<'_>,
    filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<IndexExecution<'a>> {
    let model = match &job {
        ViewJob::Query(s) | ViewJob::Count(s) | ViewJob::Aggregate(s) => {
            // An invalid spec is reported before an unknown model.
            s.validate(limits)?;
            s.model.as_str()
        }
        ViewJob::Scan(s, _) => s.model.as_str(),
    };
    if view.schema.get_model(model).is_none() {
        return Err(Error::UnknownModel(model.to_string()));
    }
    let tail = tail(view, model)?;
    let empty = FooterCache::default();
    let sf = filter.cloned();
    let exec = match job {
        ViewJob::Query(s) => {
            IndexExecution::query(view.schema, view.manifest, s.clone(), sf, tail, limits, &empty)?
        }
        ViewJob::Count(s) => {
            IndexExecution::count(view.schema, view.manifest, s.clone(), sf, tail, limits, &empty)?
        }
        ViewJob::Aggregate(s) => IndexExecution::aggregate(
            view.schema,
            view.manifest,
            s.clone(),
            sf,
            tail,
            limits,
            &empty,
        )?,
        ViewJob::Scan(s, count) => {
            IndexExecution::scan(view.schema, view.manifest, s.clone(), count, sf, tail, &empty)?
        }
    };
    Ok(exec
        .with_caches(view.caches)
        .with_block_transformer(view.footer_cache.transformer().clone()))
}

fn run<O: ObjectStore>(
    view: &ReadView<'_, O>,
    job: ViewJob<'_>,
    filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<IndexOutput> {
    let mut exec = execution(view, job, filter, limits)?;
    exec.run_cached(view.objects, view.manifest)
}

pub fn query<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<QueryResult> {
    run(view, ViewJob::Query(spec), filter, limits)?.into_query()
}

pub fn count<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<usize> {
    Ok(run(view, ViewJob::Count(spec), filter, limits)?.into_count()? as usize)
}

pub fn aggregate<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<AggregateResult> {
    run(view, ViewJob::Aggregate(spec), filter, limits)?.into_aggregate()
}

pub fn scan<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &ScanSpec,
    filter: Option<&SyncFilter>,
) -> Result<Vec<(RowKey, RowState)>> {
    if let Some(sources) = derived_equality(view.schema, spec) {
        return derived_scan(view, spec, &sources, filter);
    }
    run(view, ViewJob::Scan(spec, false), filter, &QueryLimits::default())?.into_rows()
}

/// The field lists of `spec.index` when it names equality keys the store
/// keeps no list of (an `indexed` field or a compound index, RFC 0004
/// section 10.6): the scan is answered from their ordered lists.
fn derived_equality(schema: &SchemaDescriptor, spec: &ScanSpec) -> Option<Vec<Vec<String>>> {
    let model = schema.get_model(&spec.model)?;
    let sources = model.equality_sources(&spec.index);
    (!sources.is_empty() && !model.stores_equality_list(&spec.index)).then_some(sources)
}

/// The equality keys (`Value::to_index_key`, parts joined by `\x1f`) `row`
/// held under an index of `sources`: what its list listed.
fn equality_keys(sources: &[Vec<String>], row: &RowState) -> Vec<String> {
    let mut out: Vec<String> = sources
        .iter()
        .filter_map(|fields| {
            let parts: Option<Vec<String>> = fields
                .iter()
                .map(|f| row.scalar_field(f).and_then(Value::to_index_key))
                .collect();
            parts.map(|p| p.join("\x1f"))
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Every value whose equality key is `key`, one per type that can print it:
/// a row's value matches `key` only if it `values_equal`s one of these.
fn equality_candidates(key: &str) -> Vec<Value> {
    let mut out = vec![Value::String(key.to_string()), Value::Json(key.to_string())];
    if key == "1" || key == "0" {
        out.push(Value::Bool(key == "1"));
    }
    if let Ok(i) = key.parse::<i64>() {
        out.push(Value::I64(i));
    }
    if let Ok(f) = key.parse::<f64>() {
        out.push(Value::F64(f));
    }
    if key.len().is_multiple_of(2) && key.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        let bytes = (0..key.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&key[i..i + 2], 16).expect("hex"));
        out.push(Value::Bytes(bytes.collect()));
    }
    out
}

/// A filter every row holding `key` under `fields` matches (a superset: the
/// caller keeps the rows whose keys are `key`). `None` when `key` splits
/// into one part per field in more than 64 ways (the caller reads every row
/// with the fields).
fn equality_filter(fields: &[String], key: &str) -> Option<FilterExpr> {
    let eq = |field: &str, part: &str| {
        // A filter cannot name `NaN` or an infinity: every row with the
        // field, when a number prints as `part`. Other spellings of them
        // ("nan", "infinity") are no number's key.
        let odd = |v: &Value| matches!(v, Value::F64(f) if !f.is_finite());
        let values = equality_candidates(part);
        if values.iter().any(|v| odd(v) && v.to_index_key().as_deref() == Some(part)) {
            return FilterExpr::Exists { field: field.to_string() };
        }
        FilterExpr::Or {
            clauses: values
                .into_iter()
                .filter(|v| !odd(v))
                .map(|value| FilterExpr::Eq { field: field.to_string(), value })
                .collect(),
        }
    };
    if fields.len() == 1 {
        return Some(eq(&fields[0], key));
    }
    // A part may hold the separator itself: every split into `fields.len()` parts.
    let cuts: Vec<usize> = key.match_indices('\x1f').map(|(i, _)| i).collect();
    let mut splits = Vec::new();
    let mut chosen = Vec::new();
    fn walk(cuts: &[usize], from: usize, need: usize, chosen: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
        if need == 0 {
            out.push(chosen.clone());
            return;
        }
        for (i, &cut) in cuts.iter().enumerate().skip(from) {
            if out.len() > 64 {
                return;
            }
            chosen.push(cut);
            walk(cuts, i + 1, need - 1, chosen, out);
            chosen.pop();
        }
    }
    walk(&cuts, 0, fields.len() - 1, &mut chosen, &mut splits);
    if splits.len() > 64 {
        return None;
    }
    let clauses: Vec<FilterExpr> = splits
        .into_iter()
        .map(|split| {
            let mut start = 0;
            let mut parts = Vec::with_capacity(fields.len());
            for cut in split {
                parts.push(&key[start..cut]);
                start = cut + 1;
            }
            parts.push(&key[start..]);
            FilterExpr::And {
                clauses: fields.iter().zip(parts).map(|(f, p)| eq(f, p)).collect(),
            }
        })
        .collect();
    Some(FilterExpr::Or { clauses })
}

/// [`scan`] of a derived equality index: a query over the ordered lists for
/// rows that may hold the keys, then exactly the rows whose equality keys
/// (`equality_keys`) a list of the old layout would have listed, in its
/// order: `(key, row id)`, each row once at its first key in range,
/// reversed when descending.
fn derived_scan<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &ScanSpec,
    sources: &[Vec<String>],
    filter: Option<&SyncFilter>,
) -> Result<Vec<(RowKey, RowState)>> {
    let point = spec.is_point().then(|| spec.lo.as_ref().expect("point").0.as_str());
    let candidates = FilterExpr::Or {
        clauses: sources
            .iter()
            .map(|fields| {
                point.and_then(|key| equality_filter(fields, key)).unwrap_or_else(|| FilterExpr::And {
                    clauses: fields.iter().map(|f| FilterExpr::Exists { field: f.clone() }).collect(),
                })
            })
            .collect(),
    };
    let query = QuerySpec {
        filter: Some(candidates),
        sort: vec![crate::query::SortField::asc("_id")],
        ..QuerySpec::new(spec.model.as_str())
    };
    let limits = QueryLimits {
        max_clauses: usize::MAX,
        max_membership_values: usize::MAX,
        ..QueryLimits::default()
    };
    let (lo, hi) = spec.bounds();
    let in_range = |k: &str| (lo, hi).contains(&k);
    let mut rows: Vec<(String, RowKey, RowState)> = Vec::new();
    for hit in query_all(view, &query, filter, &limits)? {
        let Some(row) = hit.row else { continue };
        let keys = equality_keys(sources, &row);
        let key = if spec.descending {
            keys.iter().rev().find(|k| in_range(k))
        } else {
            keys.iter().find(|k| in_range(k))
        };
        if let Some(key) = key {
            rows.push((key.clone(), RowKey::new(spec.model.as_str(), hit.id.as_str()), row));
        }
    }
    rows.sort_by(|a, b| (&a.0, &a.1.id).cmp(&(&b.0, &b.1.id)));
    if spec.descending {
        rows.reverse();
    }
    if let Some(n) = spec.limit {
        rows.truncate(n);
    }
    Ok(rows.into_iter().map(|(_, k, r)| (k, r)).collect())
}

/// The live rows of `model` that none of `lists` (`(index, key)`) holds. The index tells which
/// they are, so rows of a list are not read. A key that only an inexact filter covers counts
/// as held.
pub fn outside<O: ObjectStore>(
    view: &ReadView<'_, O>,
    model: &str,
    lists: &[(&str, &str)],
) -> Result<Vec<(RowKey, RowState)>> {
    let Some(m) = view.schema.get_model(model) else { return Ok(Vec::new()) };
    let clauses = lists
        .iter()
        .flat_map(|(index, key)| m.equality_sources(index).into_iter().map(move |fields| (fields, *key)))
        .map(|(fields, key)| equality_filter(&fields, key).unwrap_or(FilterExpr::All))
        .collect();
    let query = QuerySpec {
        filter: Some(FilterExpr::Not { clause: Box::new(FilterExpr::Or { clauses }) }),
        ..QuerySpec::new(model)
    };
    let limits = QueryLimits { max_clauses: usize::MAX, max_membership_values: usize::MAX, ..QueryLimits::default() };
    let hits = query_all(view, &query, None, &limits)?;
    Ok(hits.into_iter().filter_map(|h| Some((RowKey::new(model, h.id), h.row?))).collect())
}

/// [`scan_frame`] of one equality key of an `indexed` field: its ordered
/// list read at the key of each value that prints as `key` (the old list's
/// rows, RFC 0004 section 10.6), the rows lent where they are and encoded
/// in row id order (a point's order, reversed when descending), without the query, row copies and
/// sort of [`derived_scan`] (RFC 0004 section 10.9). `None` for a compound
/// index, a range, a limit or a key whose ordered form is lossy.
fn derived_point_frame<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &ScanSpec,
    sources: &[Vec<String>],
    filter: Option<&SyncFilter>,
) -> Result<Option<Vec<u8>>> {
    let ([fields], true, None) = (sources, spec.is_point(), spec.limit) else {
        return Ok(None);
    };
    let [field] = fields.as_slice() else {
        return Ok(None);
    };
    let key = spec.lo.as_ref().expect("point").0.as_str();
    let index = format!("{}{field}", crate::schema::ORDERED_INDEX_PREFIX);
    let mut specs: Vec<ScanSpec> = Vec::new();
    for value in equality_candidates(key) {
        let Some(ord) = crate::query::canonical::encode_ordered_index_key(&value) else {
            continue;
        };
        if super::lower::ordered_key_is_lossy(&ord) {
            return Ok(None);
        }
        if !specs.iter().any(|s| s.lo.as_ref().is_some_and(|(k, _)| *k == ord)) {
            specs.push(ScanSpec::key(&spec.model, &index, &ord));
        }
    }
    let mut execs = Vec::with_capacity(specs.len());
    for s in &specs {
        let mut exec = execution(view, ViewJob::Scan(s, false), filter, &QueryLimits::default())?.borrow_rows();
        exec.run_cached(view.objects, view.manifest)?;
        execs.push(exec);
    }
    // Exactly the rows the old list held under `key` (a number's ordered key
    // also stands for numbers that print otherwise).
    let holds_value = |v: Option<&Value>| match v {
        Some(Value::String(s)) => s == key,
        Some(v) => v.to_index_key().as_deref() == Some(key),
        None => false,
    };
    let holds = |row: RowRef<'_>| match row {
        RowRef::Decoded(r) => holds_value(r.scalar_field(field)),
        RowRef::Encoded(b) => holds_value(b.scalar_field(field).as_ref()),
    };
    let mut rows: Vec<(&str, RowRef<'_>)> =
        execs.iter().flat_map(|e| e.scan_rows()).filter(|(_, row)| holds(*row)).collect();
    if execs.len() > 1 {
        rows.sort_by(|a, b| a.0.cmp(b.0));
        rows.dedup_by(|a, b| a.0 == b.0);
    }
    if spec.descending {
        rows.reverse();
    }
    let mut w = crate::codec::BinWriter::new();
    w.write_u32(rows.len() as u32);
    for (id, row) in rows {
        w.write_str(&spec.model);
        w.write_str(id);
        row.encode(&mut w);
    }
    Ok(Some(w.into_bytes()))
}

/// Every hit of `spec` (unlimited), page by page.
fn query_all<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<Vec<crate::query::QueryHit>> {
    Ok(run(view, ViewJob::Query(spec), filter, limits)?.into_query()?.hits)
}

/// [`scan`] encoded as a rows frame ([`crate::value::encode_rows`]) straight
/// from where the rows are held, without copying them.
pub fn scan_frame<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &ScanSpec,
    filter: Option<&SyncFilter>,
) -> Result<Vec<u8>> {
    if let Some(sources) = derived_equality(view.schema, spec) {
        if let Some(frame) = derived_point_frame(view, spec, &sources, filter)? {
            return Ok(frame);
        }
        let rows = scan(view, spec, filter)?;
        let mut w = crate::codec::BinWriter::new();
        w.write_u32(rows.len() as u32);
        for (key, row) in &rows {
            w.write_str(&key.model);
            w.write_str(&key.id);
            row.encode(&mut w);
        }
        return Ok(w.into_bytes());
    }
    let mut exec = execution(view, ViewJob::Scan(spec, false), filter, &QueryLimits::default())?
        .borrow_rows();
    exec.run_cached(view.objects, view.manifest)?;
    let rows = exec.scan_rows();
    let mut w = crate::codec::BinWriter::new();
    w.write_u32(rows.len() as u32);
    for (id, row) in rows {
        w.write_str(&spec.model);
        w.write_str(id);
        row.encode(&mut w);
    }
    Ok(w.into_bytes())
}

pub fn scan_count<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &ScanSpec,
    filter: Option<&SyncFilter>,
) -> Result<usize> {
    if derived_equality(view.schema, spec).is_some() {
        return Ok(scan(view, spec, filter)?.len());
    }
    Ok(run(view, ViewJob::Scan(spec, true), filter, &QueryLimits::default())?.into_count()? as usize)
}

/// The plan of `spec` (an aggregate when `spec.aggregate` is set) and, when
/// `analyze`, the cost of running it.
pub fn explain<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    filter: Option<&SyncFilter>,
    limits: &QueryLimits,
    analyze: bool,
) -> Result<IndexExplain> {
    let job = if spec.aggregate.is_some() {
        ViewJob::Aggregate(spec)
    } else {
        ViewJob::Query(spec)
    };
    let mut exec = execution(view, job, filter, limits)?;
    if analyze {
        exec.run_cached(view.objects, view.manifest)?;
    }
    Ok(exec.explain())
}
