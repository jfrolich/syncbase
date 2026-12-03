//! Queries of a [`ReadView`]: the engine's index, its in-memory layers as
//! the [`Tail`], and its shared [`ReadCaches`].

use std::collections::{BTreeMap, BTreeSet};

use super::{
    FooterCache, IndexExecution, IndexExplain, IndexOutput, OverlayMasks, ScanSpec, Tail,
    OVERLAY_MASK_VIEWS,
};
use crate::error::{Error, Result};
use crate::index::DocSet64;
use crate::layer::{get_flushed_row_with_doc_id, MemLayer, ReadView};
use crate::manifest::FieldStats;
use crate::protocol::SyncFilter;
use crate::query::{AggregateResult, QueryLimits, QueryResult, QuerySpec};
use crate::schema::{tokenize_full_text_counts, SchemaDescriptor};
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
            let (tokens, len) = tokenize_full_text_counts(s);
            if !tokens.is_empty() {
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
    run(view, ViewJob::Scan(spec, false), filter, &QueryLimits::default())?.into_rows()
}

/// [`scan`] encoded as a rows frame ([`crate::value::encode_rows`]) straight
/// from where the rows are held, without copying them.
pub fn scan_frame<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &ScanSpec,
    filter: Option<&SyncFilter>,
) -> Result<Vec<u8>> {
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
