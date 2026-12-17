use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::protocol::SyncFilter;
use crate::query::ast::{
    AggregateSpec, FilterExpr, GroupForm, MeasureKind, NullsOrder, QueryCursor, QueryLimits,
    QuerySpec, SortDirection, SortField,
};
use crate::query::canonical::{
    compare_values, date_trunc_utc_ms, encode_canonical_value, format_iso8601_utc_ms,
    value_as_f64, value_as_timestamp_ms, values_equal,
};
use crate::schema::{full_text_matches, full_text_query_terms, tokenize_full_text, ModelSchema};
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
    let distinct = spec.distinct_by.as_ref().map(|f| format!("|distinct:{f}")).unwrap_or_default();
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in spec
        .model
        .as_bytes()
        .iter()
        .chain(b"|")
        .chain(filter_json.as_bytes())
        .chain(b"|")
        .chain(sort_json.as_bytes())
        .chain(distinct.as_bytes())
    {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

pub(crate) struct ScoredRow {
    pub(crate) id: String,
    pub(crate) row: RowState,
    pub(crate) score: Option<f64>,
    pub(crate) sort_values: Vec<Value>,
}

/// Rows are already in global rank order. Apply the cursor only after
/// choosing winners, or a previous page's runner-up can win again.
pub(crate) fn distinct_winners(rows: &mut Vec<ScoredRow>, spec: &QuerySpec, limits: &QueryLimits) -> Result<u64> {
    let field = spec.distinct_by.as_deref().expect("distinct query");
    let mut seen = std::collections::HashSet::new();
    rows.retain(|r| {
        let value = get_row_field(field, &r.id, &r.row).unwrap_or(Value::Null);
        seen.len() <= limits.max_distinct_groups && seen.insert(encode_canonical_value(&value))
    });
    if seen.len() > limits.max_distinct_groups {
        return Err(Error::QueryLimitExceeded("distinctBy exceeds max_distinct_groups".into()));
    }
    if let Some(c) = &spec.after {
        rows.retain(|r| compare_sort_tuples(&r.sort_values, &r.id, &c.sort_values, &c.last_id, &spec.sort).is_gt());
    }
    Ok(seen.len() as u64)
}

pub(crate) fn materialize_hit(item: ScoredRow, select: Option<&[String]>) -> QueryHit {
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

pub(crate) fn allows_sync_filter(row: &RowState, sync_filter: Option<&SyncFilter>) -> bool {
    sync_filter
        .map(|f| f.allows_sync_groups(&row.sync_groups))
        .unwrap_or(true)
}

/// Evaluate a `FilterExpr` against a live row `(id, row)` without schema
/// knowledge (`Text` clauses use substring matching on every field).
pub fn eval_filter(expr: &FilterExpr, id: &str, row: &RowState) -> bool {
    eval_filter_in(expr, id, row, None)
}

/// Schema-aware [`eval_filter`]: a `Text` clause on a `full_text` field uses
/// the field's analyzer (every query token of `tokenize_full_text` must be a
/// token of the field's string value), matching the `__ft:` inverted index
/// exactly; other `Text` clauses keep substring matching.
pub fn eval_filter_in(
    expr: &FilterExpr,
    id: &str,
    row: &RowState,
    model: Option<&ModelSchema>,
) -> bool {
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
        FilterExpr::Text {
            field: Some(f),
            query,
            prefix,
        } if model.is_some_and(|m| m.fields.iter().any(|fs| fs.name == *f && fs.full_text)) => {
            let (whole, last) = full_text_query_terms(query, *prefix);
            if whole.is_empty() && last.is_none() {
                return true;
            }
            let Some(Value::String(text)) = row.scalar_field(f) else {
                return false;
            };
            full_text_matches(&tokenize_full_text(text), &whole, last.as_deref())
        }
        FilterExpr::Text { field, query, .. } => {
            let tokens = tokenize_text(query);
            if tokens.is_empty() {
                return true;
            }
            let hay = row_text_haystack(row, field.as_deref());
            tokens.iter().all(|tok| hay.contains(tok))
        }
        FilterExpr::And { clauses } => clauses.iter().all(|c| eval_filter_in(c, id, row, model)),
        FilterExpr::Or { clauses } => clauses.iter().any(|c| eval_filter_in(c, id, row, model)),
        FilterExpr::Not { clause } => !eval_filter_in(clause, id, row, model),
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
        FilterExpr::Text { field, query, .. } => {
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

pub(crate) fn extract_sort_values(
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

pub(crate) fn compare_sort_tuples(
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

/// Folds matched rows, or whole groups counted from the index, into an
/// [`AggregateResult`].
pub(crate) struct AggregateFold<'a> {
    agg: &'a AggregateSpec,
    limits: &'a QueryLimits,
    /// Canonical group key tuple -> (display key values, accumulators).
    groups: BTreeMap<Vec<String>, (Vec<Value>, Vec<Accumulator>)>,
}

impl<'a> AggregateFold<'a> {
    pub(crate) fn new(agg: &'a AggregateSpec, limits: &'a QueryLimits) -> Self {
        Self {
            agg,
            limits,
            groups: BTreeMap::new(),
        }
    }

    /// The group of `tuple` (one value per group key), created on first use.
    /// A value without a canonical key (a NaN, an infinity) groups with
    /// null and shows as null, whichever row of the group comes first.
    fn group(&mut self, mut tuple: Vec<Value>) -> Result<&mut (Vec<Value>, Vec<Accumulator>)> {
        let canonical_key: Vec<String> = tuple
            .iter_mut()
            .map(|v| {
                encode_canonical_value(v).unwrap_or_else(|| {
                    *v = Value::Null;
                    "0:null".to_string()
                })
            })
            .collect();
        if !self.groups.contains_key(&canonical_key)
            && self.groups.len() >= self.limits.max_aggregate_groups
        {
            return Err(Error::QueryLimitExceeded(format!(
                "aggregate group count exceeds max_aggregate_groups ({})",
                self.limits.max_aggregate_groups
            )));
        }
        let agg = self.agg;
        Ok(self.groups.entry(canonical_key).or_insert_with(|| {
            let accs = agg
                .measures
                .iter()
                .map(|m| Accumulator::new(m.kind))
                .collect();
            (tuple, accs)
        }))
    }

    /// One matched row.
    pub(crate) fn push_row(&mut self, key: &RowKey, row: &RowState) -> Result<()> {
        let agg = self.agg;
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
            let entry = self.group(tuple)?;

            for (m_idx, m) in agg.measures.iter().enumerate() {
                let field_val = m
                    .field
                    .as_deref()
                    .and_then(|f| get_row_field(f, &key.id, row));
                entry.1[m_idx].push_row(field_val.as_ref(), m.elements);
            }
        }
        Ok(())
    }

    /// `n` matched rows of the group `tuple` (one value per group key), for
    /// a specification whose measures are all `countAll`: what
    /// [`Self::push_row`] does for `n` rows with these group values.
    pub(crate) fn push_count(&mut self, tuple: Vec<Value>, n: u64) -> Result<()> {
        if n == 0 {
            return Ok(());
        }
        for acc in &mut self.group(tuple)?.1 {
            match acc {
                Accumulator::CountAll(c) => *c += n,
                _ => {
                    return Err(Error::Validation(
                        "push_count on a measure that reads rows".into(),
                    ))
                }
            }
        }
        Ok(())
    }

    /// Group rows after `HAVING`, ordered and cut to the page.
    pub(crate) fn finish(self) -> AggregateResult {
        let agg = self.agg;
        let limits = self.limits;
        // Materialize group rows and evaluate optional `HAVING`.
        let mut out_rows: Vec<AggregateRow> = Vec::with_capacity(self.groups.len());
        for (_, (key_vals, accs)) in self.groups {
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

        AggregateResult {
            groups: out_rows,
            total_groups,
            has_next,
        }
    }
}

pub(crate) fn fold_aggregate(
    rows: &[(RowKey, RowState)],
    agg: &AggregateSpec,
    limits: &QueryLimits,
) -> Result<AggregateResult> {
    let mut fold = AggregateFold::new(agg, limits);
    for (key, row) in rows {
        fold.push_row(key, row)?;
    }
    Ok(fold.finish())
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
