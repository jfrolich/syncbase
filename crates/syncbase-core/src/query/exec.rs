use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::layer::ReadView;
use crate::protocol::SyncFilter;
use crate::query::ast::{
    AggregateSpec, FilterExpr, GroupForm, MeasureKind, NullsOrder, QueryCursor, QueryLimits,
    QuerySpec, SortDirection, SortField,
};
use crate::query::canonical::{
    compare_values, date_trunc_utc_ms, encode_canonical_value, format_iso8601_utc_ms,
    value_as_f64, value_as_timestamp_ms, values_equal,
};
use crate::query::planner::{
    describe_physical_plan, plan_query, CandidateStrategy, ExecutionStats, ExplainReport,
    IndexProbe, PhysicalPlan, ScoringStrategy, SelectionStrategy,
};
use crate::segment::PostingKey;
use crate::storage::ObjectStore;
use crate::value::{RowKey, RowState, Value};

/// One matched hit returned by `execute_query`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryHit {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
    /// Projected scalar fields (when `QuerySpec::select` is `Some`), or full row scalar fields.
    pub fields: BTreeMap<String, Value>,
    /// Full `RowState` when `select` was `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row: Option<RowState>,
}

/// Result of a hit-returning query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryResult {
    pub hits: Vec<QueryHit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<usize>,
    pub has_next: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<QueryCursor>,
}

/// One grouped row returned by `execute_aggregate`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AggregateRow {
    pub columns: BTreeMap<String, Value>,
}

/// Result of an aggregate query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AggregateResult {
    pub groups: Vec<AggregateRow>,
    pub total_groups: usize,
    pub has_next: bool,
}

/// Compute a deterministic binding hash for cursor validation (Postindex-style binding
/// over `(model, filter, sort)`).
pub fn query_binding_hash(spec: &QuerySpec) -> String {
    let filter_json = serde_json::to_string(&spec.filter).unwrap_or_default();
    let sort_json = serde_json::to_string(&spec.sort).unwrap_or_default();
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in spec
        .model
        .as_bytes()
        .iter()
        .chain(b"|")
        .chain(filter_json.as_bytes())
        .chain(b"|")
        .chain(sort_json.as_bytes())
    {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

/// Execute a hit-returning query against `view`.
pub fn execute_query<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    sync_filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<QueryResult> {
    let (res, _) = execute_query_internal(view, spec, sync_filter, limits)?;
    Ok(res)
}

/// Execute a count-only query against `view`.
pub fn execute_count<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    sync_filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<usize> {
    spec.validate(limits)?;
    ensure_model_exists(view, &spec.model)?;
    let plan = plan_query(spec, view.schema(), limits, true);
    let mut stats = init_stats(view);
    let matched = collect_matching_rows(view, &plan, sync_filter, &mut stats)?;
    Ok(matched.len())
}

/// Execute a grouped aggregate query (`QuerySpec::aggregate` must be `Some`).
pub fn execute_aggregate<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    sync_filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<AggregateResult> {
    let (res, _) = execute_aggregate_internal(view, spec, sync_filter, limits)?;
    Ok(res)
}

/// Produce an `ExplainReport` (dry plan if `analyze == false`, or full plan + actual
/// execution counters if `analyze == true`).
pub fn explain_query<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    sync_filter: Option<&SyncFilter>,
    limits: &QueryLimits,
    analyze: bool,
    count_only: bool,
) -> Result<ExplainReport> {
    spec.validate(limits)?;
    ensure_model_exists(view, &spec.model)?;
    let plan = plan_query(spec, view.schema(), limits, count_only);

    let actual = if analyze {
        if count_only {
            let mut stats = init_stats(view);
            let matched = collect_matching_rows(view, &plan, sync_filter, &mut stats)?;
            stats.rows_returned = 1;
            stats.rows_matched = matched.len();
            Some(stats)
        } else if spec.aggregate.is_some() {
            let (_, stats) = execute_aggregate_internal(view, spec, sync_filter, limits)?;
            Some(stats)
        } else {
            let (_, stats) = execute_query_internal(view, spec, sync_filter, limits)?;
            Some(stats)
        }
    } else {
        None
    };

    Ok(ExplainReport {
        analyzed: analyze,
        model: plan.model.clone(),
        logical_plan: plan.logical_description.clone(),
        normalized_plan: plan.normalized_description.clone(),
        selected_plan: describe_physical_plan(&plan),
        planner: plan.stats.clone(),
        operators: plan.operators.clone(),
        actual,
    })
}

fn ensure_model_exists<O: ObjectStore>(view: &ReadView<'_, O>, model: &str) -> Result<()> {
    if view.schema().get_model(model).is_none() {
        return Err(Error::UnknownModel(model.to_string()));
    }
    Ok(())
}

fn init_stats<O: ObjectStore>(view: &ReadView<'_, O>) -> ExecutionStats {
    ExecutionStats {
        segments_consulted: view.segment_count(),
        overlays_consulted: view.overlay_count(),
        ..Default::default()
    }
}

fn execute_query_internal<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    sync_filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<(QueryResult, ExecutionStats)> {
    spec.validate(limits)?;
    if spec.aggregate.is_some() {
        return Err(Error::InvalidQuery(
            "use execute_aggregate for queries with an aggregate specification".into(),
        ));
    }
    ensure_model_exists(view, &spec.model)?;

    let binding = query_binding_hash(spec);
    if let Some(cursor) = &spec.after {
        if cursor.model != spec.model || cursor.binding_hash != binding {
            return Err(Error::InvalidQuery(
                "query cursor does not match query model/filter/sort binding".into(),
            ));
        }
    }

    let plan = plan_query(spec, view.schema(), limits, false);
    let mut stats = init_stats(view);

    // 1. Candidate generation + residual evaluation.
    let matched = collect_matching_rows(view, &plan, sync_filter, &mut stats)?;
    stats.rows_matched = matched.len();

    // 2. BM25 scoring when requested or when Text clauses are present.
    let scores = match plan.scoring {
        ScoringStrategy::Bm25 { .. } => {
            let text_terms = collect_text_terms(spec.filter.as_ref());
            Some(compute_bm25_scores(&matched, &text_terms))
        }
        ScoringStrategy::NoScoring => None,
    };

    // 3. Apply keyset cursor filter if `after` is supplied.
    let mut scored_rows: Vec<ScoredRow> = matched
        .into_iter()
        .enumerate()
        .map(|(idx, (key, row))| {
            let score = scores.as_ref().map(|s| s[idx]);
            let sort_values = extract_sort_values(&spec.sort, &key.id, &row, score);
            ScoredRow {
                id: key.id,
                row,
                score,
                sort_values,
            }
        })
        .collect();

    let total = if spec.include_total {
        Some(scored_rows.len())
    } else {
        None
    };

    if let Some(cursor) = &spec.after {
        scored_rows.retain(|r| {
            compare_sort_tuples(
                &r.sort_values,
                &r.id,
                &cursor.sort_values,
                &cursor.last_id,
                &spec.sort,
            ) == Ordering::Greater
        });
    }

    // 4. Result selection: KeyOrder / CandidateFirstTopK / FullSort.
    let offset = spec.offset.unwrap_or(0);
    let limit = spec.limit;
    let selected = match plan.selection {
        SelectionStrategy::KeyOrder => {
            // Ensure ascending `_id` order (already true from BTreeMap/BTreeSet, but keep safe).
            scored_rows.sort_by(|a, b| a.id.cmp(&b.id));
            scored_rows
        }
        SelectionStrategy::CandidateFirstTopK { k } if scored_rows.len() > k => {
            select_top_k(scored_rows, k, &spec.sort)
        }
        _ => {
            scored_rows.sort_by(|a, b| {
                compare_sort_tuples(&a.sort_values, &a.id, &b.sort_values, &b.id, &spec.sort)
            });
            scored_rows
        }
    };

    // 5. Windowing (`offset`, `limit`) + cursor emission.
    let after_offset: Vec<ScoredRow> = selected.into_iter().skip(offset).collect();
    let (page, has_next) = match limit {
        Some(lim) if after_offset.len() > lim => (after_offset.into_iter().take(lim).collect(), true),
        _ => (after_offset, false),
    };

    let next_cursor = if has_next {
        page.last().map(|last| QueryCursor {
            version: 1,
            model: spec.model.clone(),
            binding_hash: binding,
            sort_values: last.sort_values.clone(),
            last_id: last.id.clone(),
        })
    } else {
        None
    };

    stats.rows_returned = page.len();
    let hits = page
        .into_iter()
        .map(|item| materialize_hit(item, spec.select.as_deref()))
        .collect();

    Ok((
        QueryResult {
            hits,
            total,
            has_next,
            next_cursor,
        },
        stats,
    ))
}

struct ScoredRow {
    id: String,
    row: RowState,
    score: Option<f64>,
    sort_values: Vec<Value>,
}

/// Wrapper for max-heap Top-K selection: keeps the `k` smallest rows according to `sort`,
/// evicting the largest element at the root whenever heap size exceeds `k`.
struct HeapEntry<'a> {
    row: ScoredRow,
    sort: &'a [SortField],
}

impl PartialEq for HeapEntry<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for HeapEntry<'_> {}

impl PartialOrd for HeapEntry<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_sort_tuples(
            &self.row.sort_values,
            &self.row.id,
            &other.row.sort_values,
            &other.row.id,
            self.sort,
        )
    }
}

fn select_top_k(rows: Vec<ScoredRow>, k: usize, sort: &[SortField]) -> Vec<ScoredRow> {
    if k == 0 {
        return Vec::new();
    }
    let mut heap: BinaryHeap<HeapEntry<'_>> = BinaryHeap::with_capacity(k + 1);
    for row in rows {
        let entry = HeapEntry { row, sort };
        if heap.len() < k {
            heap.push(entry);
        } else if let Some(top) = heap.peek() {
            if entry < *top {
                heap.pop();
                heap.push(entry);
            }
        }
    }
    let mut out: Vec<ScoredRow> = heap.into_iter().map(|e| e.row).collect();
    out.sort_by(|a, b| compare_sort_tuples(&a.sort_values, &a.id, &b.sort_values, &b.id, sort));
    out
}

fn materialize_hit(item: ScoredRow, select: Option<&[String]>) -> QueryHit {
    let mut fields = BTreeMap::new();
    match select {
        Some(cols) => {
            for col in cols {
                if col == "_id" {
                    fields.insert("_id".to_string(), Value::String(item.id.clone()));
                } else if let Some(v) = item.row.scalar_field(col) {
                    fields.insert(col.clone(), v.clone());
                }
            }
            QueryHit {
                id: item.id,
                score: item.score,
                fields,
                row: None,
            }
        }
        None => {
            for (k, entry) in &item.row.fields {
                if let crate::value::FieldValue::Scalar(v) = &entry.value {
                    fields.insert(k.clone(), v.clone());
                }
            }
            QueryHit {
                id: item.id,
                score: item.score,
                fields,
                row: Some(item.row),
            }
        }
    }
}

fn collect_matching_rows<O: ObjectStore>(
    view: &ReadView<'_, O>,
    plan: &PhysicalPlan,
    sync_filter: Option<&SyncFilter>,
    stats: &mut ExecutionStats,
) -> Result<Vec<(RowKey, RowState)>> {
    match &plan.candidates {
        CandidateStrategy::Empty => {
            stats.short_circuited = true;
            Ok(Vec::new())
        }
        CandidateStrategy::PrimaryKeyLookup { ids, residual } => {
            let mut out = Vec::new();
            for id in ids {
                stats.candidates_examined += 1;
                let Some(row) = view.get(&plan.model, id)? else {
                    continue;
                };
                if !allows_sync_filter(&row, sync_filter) {
                    continue;
                }
                if let Some(res) = residual {
                    if !eval_filter(res, id, &row) {
                        continue;
                    }
                }
                out.push((RowKey::new(&plan.model, id), row));
            }
            Ok(out)
        }
        CandidateStrategy::IndexAccess { probe, residual } => {
            stats.stages_planned = 1;
            stats.stages_entered = 1;
            let keys = load_probe_keys(view, &plan.model, probe, stats)?;
            verify_and_filter_keys(
                view,
                keys,
                &[&probe.verify],
                residual.as_ref(),
                sync_filter,
                stats,
            )
        }
        CandidateStrategy::StagedConjunction { stages, residual } => {
            stats.stages_planned = stages.len();
            // Load each stage's posting set, ordered smallest-key-fanout first;
            // short-circuit immediately if any stage produces an empty intersection.
            let mut ordered: Vec<&IndexProbe> = stages.iter().collect();
            ordered.sort_by_key(|p| p.key_values.len());

            let mut candidate_keys: Option<BTreeSet<RowKey>> = None;
            let mut verifies: Vec<&FilterExpr> = Vec::with_capacity(ordered.len());

            for stage in ordered {
                stats.stages_entered += 1;
                verifies.push(&stage.verify);
                let stage_keys = load_probe_keys(view, &plan.model, stage, stats)?;
                candidate_keys = Some(match candidate_keys {
                    None => stage_keys,
                    Some(prev) => prev.intersection(&stage_keys).cloned().collect(),
                });
                if candidate_keys.as_ref().is_some_and(BTreeSet::is_empty) {
                    stats.short_circuited = true;
                    return Ok(Vec::new());
                }
            }

            verify_and_filter_keys(
                view,
                candidate_keys.unwrap_or_default(),
                &verifies,
                residual.as_ref(),
                sync_filter,
                stats,
            )
        }
        CandidateStrategy::IndexUnion { branches, residual } => {
            stats.stages_planned = branches.len();
            let mut union_keys: BTreeSet<RowKey> = BTreeSet::new();
            let mut branch_verifies: Vec<FilterExpr> = Vec::with_capacity(branches.len());
            for branch in branches {
                stats.stages_entered += 1;
                branch_verifies.push(branch.verify.clone());
                let keys = load_probe_keys(view, &plan.model, branch, stats)?;
                union_keys.extend(keys);
            }
            let union_verify = FilterExpr::Or {
                clauses: branch_verifies,
            };
            verify_and_filter_keys(
                view,
                union_keys,
                &[&union_verify],
                residual.as_ref(),
                sync_filter,
                stats,
            )
        }
        CandidateStrategy::ModelScan { residual } => {
            let rows = view.scan_model(&plan.model, sync_filter)?;
            stats.candidates_examined = rows.len();
            match residual {
                None => Ok(rows),
                Some(res) => Ok(rows
                    .into_iter()
                    .filter(|(k, r)| eval_filter(res, &k.id, r))
                    .collect()),
            }
        }
    }
}

fn load_probe_keys<O: ObjectStore>(
    view: &ReadView<'_, O>,
    model: &str,
    probe: &IndexProbe,
    stats: &mut ExecutionStats,
) -> Result<BTreeSet<RowKey>> {
    let mut keys = BTreeSet::new();
    for val in &probe.key_values {
        stats.posting_lookups += 1;
        let pk = PostingKey::index(model, &probe.index_name, val);
        keys.extend(view.scan_posting_keys(&pk)?);
    }
    Ok(keys)
}

fn verify_and_filter_keys<O: ObjectStore>(
    view: &ReadView<'_, O>,
    keys: BTreeSet<RowKey>,
    verifies: &[&FilterExpr],
    residual: Option<&FilterExpr>,
    sync_filter: Option<&SyncFilter>,
    stats: &mut ExecutionStats,
) -> Result<Vec<(RowKey, RowState)>> {
    let mut out = Vec::new();
    for key in keys {
        stats.candidates_examined += 1;
        let Some(row) = view.get(&key.model, &key.id)? else {
            continue;
        };
        if !allows_sync_filter(&row, sync_filter) {
            continue;
        }
        if !verifies.iter().all(|v| eval_filter(v, &key.id, &row)) {
            continue;
        }
        if let Some(res) = residual {
            if !eval_filter(res, &key.id, &row) {
                continue;
            }
        }
        out.push((key, row));
    }
    Ok(out)
}

fn allows_sync_filter(row: &RowState, sync_filter: Option<&SyncFilter>) -> bool {
    sync_filter
        .map(|f| f.allows_sync_groups(&row.sync_groups))
        .unwrap_or(true)
}

/// Evaluate a `FilterExpr` against a live row `(id, row)`.
pub fn eval_filter(expr: &FilterExpr, id: &str, row: &RowState) -> bool {
    match expr {
        FilterExpr::All => true,
        FilterExpr::Eq { field, value } => match get_row_field(field, id, row) {
            Some(v) => values_equal(&v, value),
            None => matches!(value, Value::Null),
        },
        FilterExpr::Ne { field, value } => match get_row_field(field, id, row) {
            Some(v) => !values_equal(&v, value),
            None => !matches!(value, Value::Null),
        },
        FilterExpr::In { field, values } => match get_row_field(field, id, row) {
            Some(v) => values.iter().any(|target| values_equal(&v, target)),
            None => values.iter().any(|target| matches!(target, Value::Null)),
        },
        FilterExpr::NotIn { field, values } => match get_row_field(field, id, row) {
            Some(v) => !values.iter().any(|target| values_equal(&v, target)),
            None => !values.iter().any(|target| matches!(target, Value::Null)),
        },
        FilterExpr::Range {
            field,
            gt,
            gte,
            lt,
            lte,
        } => {
            let Some(v) = get_row_field(field, id, row) else {
                return false;
            };
            if matches!(v, Value::Null) {
                return false;
            }
            if let Some(b) = gt {
                if compare_values(&v, b) != Ordering::Greater {
                    return false;
                }
            }
            if let Some(b) = gte {
                if compare_values(&v, b) == Ordering::Less {
                    return false;
                }
            }
            if let Some(b) = lt {
                if compare_values(&v, b) != Ordering::Less {
                    return false;
                }
            }
            if let Some(b) = lte {
                if compare_values(&v, b) == Ordering::Greater {
                    return false;
                }
            }
            true
        }
        FilterExpr::Exists { field } => {
            matches!(get_row_field(field, id, row), Some(v) if !matches!(v, Value::Null))
        }
        FilterExpr::Prefix { field, prefix } => match get_row_field(field, id, row) {
            Some(Value::String(s)) => s.starts_with(prefix),
            _ => false,
        },
        FilterExpr::Text { field, query } => {
            let tokens = tokenize_text(query);
            if tokens.is_empty() {
                return true;
            }
            let hay = row_text_haystack(row, field.as_deref());
            tokens.iter().all(|tok| hay.contains(tok))
        }
        FilterExpr::And { clauses } => clauses.iter().all(|c| eval_filter(c, id, row)),
        FilterExpr::Or { clauses } => clauses.iter().any(|c| eval_filter(c, id, row)),
        FilterExpr::Not { clause } => !eval_filter(clause, id, row),
    }
}

/// Evaluate a `HAVING` filter against an aggregate group's output columns.
fn eval_having(expr: &FilterExpr, columns: &BTreeMap<String, Value>) -> bool {
    match expr {
        FilterExpr::All => true,
        FilterExpr::Eq { field, value } => match columns.get(field) {
            Some(v) => values_equal(v, value),
            None => matches!(value, Value::Null),
        },
        FilterExpr::Ne { field, value } => match columns.get(field) {
            Some(v) => !values_equal(v, value),
            None => !matches!(value, Value::Null),
        },
        FilterExpr::In { field, values } => match columns.get(field) {
            Some(v) => values.iter().any(|t| values_equal(v, t)),
            None => values.iter().any(|t| matches!(t, Value::Null)),
        },
        FilterExpr::NotIn { field, values } => match columns.get(field) {
            Some(v) => !values.iter().any(|t| values_equal(v, t)),
            None => !values.iter().any(|t| matches!(t, Value::Null)),
        },
        FilterExpr::Range {
            field,
            gt,
            gte,
            lt,
            lte,
        } => {
            let Some(v) = columns.get(field) else {
                return false;
            };
            if matches!(v, Value::Null) {
                return false;
            }
            if let Some(b) = gt {
                if compare_values(v, b) != Ordering::Greater {
                    return false;
                }
            }
            if let Some(b) = gte {
                if compare_values(v, b) == Ordering::Less {
                    return false;
                }
            }
            if let Some(b) = lt {
                if compare_values(v, b) != Ordering::Less {
                    return false;
                }
            }
            if let Some(b) = lte {
                if compare_values(v, b) == Ordering::Greater {
                    return false;
                }
            }
            true
        }
        FilterExpr::Exists { field } => {
            matches!(columns.get(field), Some(v) if !matches!(v, Value::Null))
        }
        FilterExpr::Prefix { field, prefix } => match columns.get(field) {
            Some(Value::String(s)) => s.starts_with(prefix),
            _ => false,
        },
        FilterExpr::Text { field, query } => {
            let tokens = tokenize_text(query);
            if tokens.is_empty() {
                return true;
            }
            let hay = match field {
                Some(f) => columns
                    .get(f)
                    .and_then(|v| match v {
                        Value::String(s) => Some(s.to_lowercase()),
                        _ => None,
                    })
                    .unwrap_or_default(),
                None => columns
                    .values()
                    .filter_map(|v| match v {
                        Value::String(s) => Some(s.to_lowercase()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join(" "),
            };
            tokens.iter().all(|t| hay.contains(t))
        }
        FilterExpr::And { clauses } => clauses.iter().all(|c| eval_having(c, columns)),
        FilterExpr::Or { clauses } => clauses.iter().any(|c| eval_having(c, columns)),
        FilterExpr::Not { clause } => !eval_having(clause, columns),
    }
}

fn get_row_field(field: &str, id: &str, row: &RowState) -> Option<Value> {
    if field == "_id" {
        return Some(Value::String(id.to_string()));
    }
    row.scalar_field(field).cloned()
}

fn extract_sort_values(
    sort: &[SortField],
    id: &str,
    row: &RowState,
    score: Option<f64>,
) -> Vec<Value> {
    sort.iter()
        .map(|s| {
            if s.field == "_score" {
                score.map(Value::F64).unwrap_or(Value::Null)
            } else {
                get_row_field(&s.field, id, row).unwrap_or(Value::Null)
            }
        })
        .collect()
}

fn compare_sort_tuples(
    a_vals: &[Value],
    a_id: &str,
    b_vals: &[Value],
    b_id: &str,
    sort: &[SortField],
) -> Ordering {
    for (idx, field) in sort.iter().enumerate() {
        let av = a_vals.get(idx).unwrap_or(&Value::Null);
        let bv = b_vals.get(idx).unwrap_or(&Value::Null);
        let a_null = matches!(av, Value::Null);
        let b_null = matches!(bv, Value::Null);
        let cmp = match (a_null, b_null) {
            (true, true) => Ordering::Equal,
            (true, false) => match field.nulls {
                NullsOrder::First => Ordering::Less,
                NullsOrder::Last => Ordering::Greater,
            },
            (false, true) => match field.nulls {
                NullsOrder::First => Ordering::Greater,
                NullsOrder::Last => Ordering::Less,
            },
            (false, false) => {
                let raw = compare_values(av, bv);
                match field.direction {
                    SortDirection::Asc => raw,
                    SortDirection::Desc => raw.reverse(),
                }
            }
        };
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    // Deterministic implicit tie-breaker on `_id ASC` (matches Postindex's implicit key tie-break).
    a_id.cmp(b_id)
}

fn tokenize_text(input: &str) -> Vec<String> {
    input
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_lowercase())
        .collect()
}

fn row_text_haystack(row: &RowState, field: Option<&str>) -> String {
    match field {
        Some(f) => match row.scalar_field(f) {
            Some(Value::String(s)) => s.to_lowercase(),
            Some(Value::Json(j)) => j.to_lowercase(),
            _ => String::new(),
        },
        None => {
            let mut parts = Vec::new();
            for entry in row.fields.values() {
                if let crate::value::FieldValue::Scalar(v) = &entry.value {
                    match v {
                        Value::String(s) => parts.push(s.to_lowercase()),
                        Value::Json(j) => parts.push(j.to_lowercase()),
                        _ => {}
                    }
                }
            }
            parts.join(" ")
        }
    }
}

fn collect_text_terms(filter: Option<&FilterExpr>) -> Vec<(Option<String>, Vec<String>)> {
    fn walk(f: &FilterExpr, out: &mut Vec<(Option<String>, Vec<String>)>) {
        match f {
            FilterExpr::Text { field, query } => {
                let toks = tokenize_text(query);
                if !toks.is_empty() {
                    out.push((field.clone(), toks));
                }
            }
            FilterExpr::And { clauses } | FilterExpr::Or { clauses } => {
                for c in clauses {
                    walk(c, out);
                }
            }
            FilterExpr::Not { clause } => walk(clause, out),
            _ => {}
        }
    }
    let mut out = Vec::new();
    if let Some(f) = filter {
        walk(f, &mut out);
    }
    out
}

/// Standard Okapi BM25 relevance scoring (`k1 = 1.2`, `b = 0.75`) over matched documents.
fn compute_bm25_scores(
    docs: &[(RowKey, RowState)],
    text_clauses: &[(Option<String>, Vec<String>)],
) -> Vec<f64> {
    const K1: f64 = 1.2;
    const B: f64 = 0.75;

    let n = docs.len() as f64;
    if docs.is_empty() || text_clauses.is_empty() {
        return vec![0.0; docs.len()];
    }

    let mut scores = vec![0.0f64; docs.len()];
    for (field, query_terms) in text_clauses {
        let doc_tokens: Vec<Vec<String>> = docs
            .iter()
            .map(|(_, r)| tokenize_text(&row_text_haystack(r, field.as_deref())))
            .collect();
        let avg_dl = (doc_tokens.iter().map(Vec::len).sum::<usize>() as f64 / n).max(1.0);

        // Compute document frequency per distinct query term.
        let mut unique_terms: Vec<&str> = query_terms.iter().map(String::as_str).collect();
        unique_terms.sort_unstable();
        unique_terms.dedup();

        for term in unique_terms {
            let mut df = 0usize;
            let mut tfs = Vec::with_capacity(docs.len());
            for toks in &doc_tokens {
                let tf = toks.iter().filter(|t| t.as_str() == term).count();
                if tf > 0 {
                    df += 1;
                }
                tfs.push(tf);
            }
            let idf = (((n - df as f64 + 0.5) / (df as f64 + 0.5)) + 1.0).ln();
            for (idx, tf) in tfs.into_iter().enumerate() {
                if tf == 0 {
                    continue;
                }
                let tf_f = tf as f64;
                let dl = doc_tokens[idx].len() as f64;
                let denom = tf_f + K1 * (1.0 - B + B * (dl / avg_dl));
                scores[idx] += idf * ((tf_f * (K1 + 1.0)) / denom);
            }
        }
    }
    scores
}

// =============================================================================
// Grouped Aggregation Engine (Postindex-inspired: value, unnest, dateTrunc,
// count/sum/avg/min/max, having, orderBy, limit)
// =============================================================================

#[derive(Debug, Clone)]
enum Accumulator {
    CountAll(u64),
    Count(u64),
    Sum { sum: f64, has_value: bool },
    Avg { sum: f64, count: u64 },
    Min(Option<Value>),
    Max(Option<Value>),
}

impl Accumulator {
    fn new(kind: MeasureKind) -> Self {
        match kind {
            MeasureKind::CountAll => Accumulator::CountAll(0),
            MeasureKind::Count => Accumulator::Count(0),
            MeasureKind::Sum => Accumulator::Sum {
                sum: 0.0,
                has_value: false,
            },
            MeasureKind::Avg => Accumulator::Avg { sum: 0.0, count: 0 },
            MeasureKind::Min => Accumulator::Min(None),
            MeasureKind::Max => Accumulator::Max(None),
        }
    }

    fn push_row(&mut self, value: Option<&Value>, expand_elements: bool) {
        if matches!(self, Accumulator::CountAll(_)) {
            if let Accumulator::CountAll(c) = self {
                *c += 1;
            }
            return;
        }
        let Some(v) = value else {
            return;
        };
        if matches!(v, Value::Null) {
            return;
        }
        if expand_elements {
            for elem in expand_json_elements(v) {
                if !matches!(elem, Value::Null) {
                    self.push_scalar(&elem);
                }
            }
        } else {
            self.push_scalar(v);
        }
    }

    fn push_scalar(&mut self, v: &Value) {
        match self {
            Accumulator::CountAll(c) => *c += 1,
            Accumulator::Count(c) => *c += 1,
            Accumulator::Sum { sum, has_value } => {
                if let Some(n) = value_as_f64(v) {
                    *sum += n;
                    *has_value = true;
                }
            }
            Accumulator::Avg { sum, count } => {
                if let Some(n) = value_as_f64(v) {
                    *sum += n;
                    *count += 1;
                }
            }
            Accumulator::Min(cur) => match cur {
                None => *cur = Some(v.clone()),
                Some(prev) => {
                    if compare_values(v, prev) == Ordering::Less {
                        *cur = Some(v.clone());
                    }
                }
            },
            Accumulator::Max(cur) => match cur {
                None => *cur = Some(v.clone()),
                Some(prev) => {
                    if compare_values(v, prev) == Ordering::Greater {
                        *cur = Some(v.clone());
                    }
                }
            },
        }
    }

    fn finish(&self) -> Value {
        match self {
            Accumulator::CountAll(c) | Accumulator::Count(c) => Value::I64(*c as i64),
            Accumulator::Sum { sum, has_value } => {
                if *has_value {
                    Value::F64(*sum)
                } else {
                    Value::Null
                }
            }
            Accumulator::Avg { sum, count } => {
                if *count > 0 {
                    Value::F64(*sum / (*count as f64))
                } else {
                    Value::Null
                }
            }
            Accumulator::Min(v) | Accumulator::Max(v) => v.clone().unwrap_or(Value::Null),
        }
    }
}

fn execute_aggregate_internal<O: ObjectStore>(
    view: &ReadView<'_, O>,
    spec: &QuerySpec,
    sync_filter: Option<&SyncFilter>,
    limits: &QueryLimits,
) -> Result<(AggregateResult, ExecutionStats)> {
    spec.validate(limits)?;
    ensure_model_exists(view, &spec.model)?;
    let Some(agg) = &spec.aggregate else {
        return Err(Error::InvalidQuery(
            "aggregate specification is required".into(),
        ));
    };

    let plan = plan_query(spec, view.schema(), limits, false);
    let mut stats = init_stats(view);

    let matched = collect_matching_rows(view, &plan, sync_filter, &mut stats)?;
    stats.rows_matched = matched.len();

    let result = fold_aggregate(&matched, agg, limits)?;
    stats.rows_returned = result.groups.len();
    Ok((result, stats))
}

fn fold_aggregate(
    rows: &[(RowKey, RowState)],
    agg: &AggregateSpec,
    limits: &QueryLimits,
) -> Result<AggregateResult> {
    // Map canonical group key tuple -> (display key values, accumulators).
    let mut groups: BTreeMap<Vec<String>, (Vec<Value>, Vec<Accumulator>)> = BTreeMap::new();

    for (key, row) in rows {
        // Compute possible values per group key (Cartesian product if any key uses `Expand`).
        let mut per_key_values: Vec<Vec<Value>> = Vec::with_capacity(agg.groups.len());
        for g in &agg.groups {
            let raw = get_row_field(&g.field, &key.id, row);
            let vals = match &g.form {
                GroupForm::Value => vec![raw.unwrap_or(Value::Null)],
                GroupForm::Expand => match raw {
                    None | Some(Value::Null) => Vec::new(),
                    Some(v) => expand_json_elements(&v),
                },
                GroupForm::Bucket { bucket } => match raw.as_ref().and_then(value_as_timestamp_ms) {
                    Some(ms) => {
                        let truncated = date_trunc_utc_ms(ms, *bucket);
                        vec![Value::String(format_iso8601_utc_ms(truncated))]
                    }
                    None => vec![Value::Null],
                },
            };
            per_key_values.push(vals);
        }

        // Emit tuples (1 tuple when there are 0 group keys -> global rollup!).
        let tuples = cartesian_tuples(&per_key_values);
        for tuple in tuples {
            let canonical_key: Vec<String> = tuple
                .iter()
                .map(|v| encode_canonical_value(v).unwrap_or_else(|| "0:null".to_string()))
                .collect();

            if !groups.contains_key(&canonical_key) && groups.len() >= limits.max_aggregate_groups {
                return Err(Error::QueryLimitExceeded(format!(
                    "aggregate group count exceeds max_aggregate_groups ({})",
                    limits.max_aggregate_groups
                )));
            }

            let entry = groups.entry(canonical_key).or_insert_with(|| {
                let accs = agg
                    .measures
                    .iter()
                    .map(|m| Accumulator::new(m.kind))
                    .collect();
                (tuple, accs)
            });

            for (m_idx, m) in agg.measures.iter().enumerate() {
                let field_val = m
                    .field
                    .as_deref()
                    .and_then(|f| get_row_field(f, &key.id, row));
                entry.1[m_idx].push_row(field_val.as_ref(), m.elements);
            }
        }
    }

    // Materialize group rows and evaluate optional `HAVING`.
    let mut out_rows: Vec<AggregateRow> = Vec::with_capacity(groups.len());
    for (_, (key_vals, accs)) in groups {
        let mut cols = BTreeMap::new();
        for (g, v) in agg.groups.iter().zip(key_vals) {
            cols.insert(g.name.clone(), v);
        }
        for (m, acc) in agg.measures.iter().zip(accs.iter()) {
            cols.insert(m.name.clone(), acc.finish());
        }
        if let Some(having) = &agg.having {
            if !eval_having(having, &cols) {
                continue;
            }
        }
        out_rows.push(AggregateRow { columns: cols });
    }

    // Order group rows by `agg.order_by` (tie-break deterministically on group key names).
    if !agg.order_by.is_empty() {
        out_rows.sort_by(|a, b| {
            for s in &agg.order_by {
                let av = a.columns.get(&s.field).unwrap_or(&Value::Null);
                let bv = b.columns.get(&s.field).unwrap_or(&Value::Null);
                let a_null = matches!(av, Value::Null);
                let b_null = matches!(bv, Value::Null);
                let cmp = match (a_null, b_null) {
                    (true, true) => Ordering::Equal,
                    (true, false) => match s.nulls {
                        NullsOrder::First => Ordering::Less,
                        NullsOrder::Last => Ordering::Greater,
                    },
                    (false, true) => match s.nulls {
                        NullsOrder::First => Ordering::Greater,
                        NullsOrder::Last => Ordering::Less,
                    },
                    (false, false) => {
                        let raw = compare_values(av, bv);
                        match s.direction {
                            SortDirection::Asc => raw,
                            SortDirection::Desc => raw.reverse(),
                        }
                    }
                };
                if cmp != Ordering::Equal {
                    return cmp;
                }
            }
            for g in &agg.groups {
                let av = a.columns.get(&g.name).unwrap_or(&Value::Null);
                let bv = b.columns.get(&g.name).unwrap_or(&Value::Null);
                let cmp = compare_values(av, bv);
                if cmp != Ordering::Equal {
                    return cmp;
                }
            }
            Ordering::Equal
        });
    }

    let total_groups = out_rows.len();
    let page_limit = agg.limit.unwrap_or(limits.default_aggregate_page_groups);
    let has_next = out_rows.len() > page_limit;
    out_rows.truncate(page_limit);

    Ok(AggregateResult {
        groups: out_rows,
        total_groups,
        has_next,
    })
}

fn cartesian_tuples(per_key: &[Vec<Value>]) -> Vec<Vec<Value>> {
    if per_key.is_empty() {
        return vec![Vec::new()];
    }
    let mut acc = vec![Vec::with_capacity(per_key.len())];
    for vals in per_key {
        if vals.is_empty() {
            return Vec::new();
        }
        let mut next = Vec::with_capacity(acc.len() * vals.len());
        for prefix in &acc {
            for v in vals {
                let mut tuple = prefix.clone();
                tuple.push(v.clone());
                next.push(tuple);
            }
        }
        acc = next;
    }
    acc
}

fn expand_json_elements(v: &Value) -> Vec<Value> {
    match v {
        Value::Json(raw) => match serde_json::from_str::<serde_json::Value>(raw) {
            Ok(serde_json::Value::Array(items)) => items.into_iter().map(json_to_value).collect(),
            _ => vec![v.clone()],
        },
        other => vec![other.clone()],
    }
}

fn json_to_value(j: serde_json::Value) -> Value {
    match j {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::I64(i)
            } else if let Some(f) = n.as_f64() {
                Value::F64(f)
            } else {
                Value::Null
            }
        }
        serde_json::Value::String(s) => Value::String(s),
        other => Value::Json(other.to_string()),
    }
}
