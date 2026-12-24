use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::value::Value;

/// Structural and execution safety limits, directly modeled on Postindex's
/// `query-plan.*` and `aggregate.*` limit catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryLimits {
    pub max_depth: usize,
    pub max_clauses: usize,
    pub max_membership_values: usize,
    pub max_sort_fields: usize,
    pub max_limit: usize,
    pub max_distinct_groups: usize,
    pub max_aggregate_keys: usize,
    pub max_aggregate_measures: usize,
    pub max_aggregate_groups: usize,
    pub default_aggregate_page_groups: usize,
    pub max_rewrite_iterations: usize,
    pub max_rewrite_work: usize,
}

impl Default for QueryLimits {
    fn default() -> Self {
        Self {
            max_depth: 32,
            max_clauses: 1024,
            max_membership_values: 1024,
            max_sort_fields: 16,
            max_limit: 100_000,
            max_distinct_groups: 100_000,
            max_aggregate_keys: 8,
            max_aggregate_measures: 16,
            max_aggregate_groups: 100_000,
            default_aggregate_page_groups: 1_000,
            max_rewrite_iterations: 8,
            max_rewrite_work: 65_536,
        }
    }
}

/// A `limit` or `offset`: one past `usize` (32 bits in WebAssembly) asks for
/// more rows than fit in memory, so the largest number means the same.
fn row_count<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Option<usize>, D::Error> {
    let n = Option::<u64>::deserialize(d)?;
    Ok(n.map(|n| usize::try_from(n).unwrap_or(usize::MAX)))
}

/// Declarative query request against a single model in `ReadView`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuerySpec {
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distinct_by: Option<String>,
    #[serde(default)]
    pub filter: Option<FilterExpr>,
    #[serde(default)]
    pub sort: Vec<SortField>,
    #[serde(default, deserialize_with = "row_count")]
    pub limit: Option<usize>,
    #[serde(default, deserialize_with = "row_count")]
    pub offset: Option<usize>,
    #[serde(default)]
    pub after: Option<QueryCursor>,
    #[serde(default)]
    pub include_total: bool,
    /// Optional list of scalar field names to project into each hit (`None` = full row).
    #[serde(default)]
    pub select: Option<Vec<String>>,
    /// When `Some`, executes a grouped aggregate query instead of returning hits.
    #[serde(default)]
    pub aggregate: Option<AggregateSpec>,
}

impl QuerySpec {
    pub fn new(model: impl Into<String>) -> Self {
        Self {
            model: model.into(),
            filter: None,
            sort: Vec::new(),
            limit: None,
            offset: None,
            distinct_by: None,
            after: None,
            include_total: false,
            select: None,
            aggregate: None,
        }
    }

    pub fn with_filter(mut self, filter: FilterExpr) -> Self {
        self.filter = Some(filter);
        self
    }

    pub fn with_sort(mut self, sort: Vec<SortField>) -> Self {
        self.sort = sort;
        self
    }

    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn with_offset(mut self, offset: usize) -> Self {
        self.offset = Some(offset);
        self
    }

    pub fn with_after(mut self, cursor: QueryCursor) -> Self {
        self.after = Some(cursor);
        self
    }

    pub fn with_total(mut self) -> Self {
        self.include_total = true;
        self
    }

    pub fn with_select(mut self, fields: Vec<String>) -> Self {
        self.select = Some(fields);
        self
    }

    pub fn with_aggregate(mut self, aggregate: AggregateSpec) -> Self {
        self.aggregate = Some(aggregate);
        self
    }

    /// Validate structural constraints against `limits`.
    pub fn validate(&self, limits: &QueryLimits) -> Result<()> {
        if self.distinct_by.as_ref().is_some_and(|f| f.is_empty() || f == "_score" || self.aggregate.is_some()) {
            return Err(Error::InvalidQuery("distinctBy requires a field and cannot be combined with aggregation".into()));
        }
        if self.model.is_empty() {
            return Err(Error::InvalidQuery("model name must not be empty".into()));
        }
        if let Some(filter) = &self.filter {
            let mut clauses = 0usize;
            validate_filter(filter, 0, &mut clauses, limits)?;
        }
        // Account for implicit `_id` tie-breaker when checking sort field count.
        let sort_count = self.sort.len() + 1;
        if sort_count > limits.max_sort_fields {
            return Err(Error::QueryLimitExceeded(format!(
                "sort fields ({sort_count} including implicit _id) exceed max_sort_fields ({})",
                limits.max_sort_fields
            )));
        }
        if let Some(limit) = self.limit {
            if limit == 0 || limit > limits.max_limit {
                return Err(Error::QueryLimitExceeded(format!(
                    "limit ({limit}) must be between 1 and {}",
                    limits.max_limit
                )));
            }
        }
        if let Some(agg) = &self.aggregate {
            if !self.sort.is_empty() || self.after.is_some() {
                return Err(Error::InvalidQuery(
                    "aggregate queries use aggregate.orderBy, not top-level sort or after".into(),
                ));
            }
            validate_aggregate(agg, limits)?;
        }
        Ok(())
    }
}

/// Composable boolean & scalar filter AST.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum FilterExpr {
    /// Matches every live row of the model.
    All,
    /// Exact scalar equality (`field == value`).
    Eq { field: String, value: Value },
    /// Scalar inequality (`field != value`).
    Ne { field: String, value: Value },
    /// Set membership (`field IN values`).
    In { field: String, values: Vec<Value> },
    /// Negated set membership (`field NOT IN values`).
    NotIn { field: String, values: Vec<Value> },
    /// Inclusive/exclusive range bounds on a scalar field.
    Range {
        field: String,
        #[serde(default)]
        gt: Option<Value>,
        #[serde(default)]
        gte: Option<Value>,
        #[serde(default)]
        lt: Option<Value>,
        #[serde(default)]
        lte: Option<Value>,
    },
    /// Field is present and non-null.
    Exists { field: String },
    /// String prefix match (`field.starts_with(prefix)`).
    Prefix { field: String, prefix: String },
    /// Case-insensitive tokenized text search (all whitespace tokens must match;
    /// contributes BM25 relevance score when sorting by `_score`).
    Text {
        /// Optional target field (`None` searches all scalar string fields).
        #[serde(default)]
        field: Option<String>,
        query: String,
        /// Search as you type, on a full-text field: the word the query ends in (no separator
        /// after it) also matches every word it starts (`segment c` matches "segment cache").
        /// That word adds no BM25 score.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        prefix: bool,
    },
    /// Logical conjunction (all clauses must match).
    And { clauses: Vec<FilterExpr> },
    /// Logical disjunction (at least one clause must match).
    Or { clauses: Vec<FilterExpr> },
    /// Logical negation.
    Not { clause: Box<FilterExpr> },
}

impl FilterExpr {
    pub fn eq(field: impl Into<String>, value: Value) -> Self {
        FilterExpr::Eq {
            field: field.into(),
            value,
        }
    }

    pub fn ne(field: impl Into<String>, value: Value) -> Self {
        FilterExpr::Ne {
            field: field.into(),
            value,
        }
    }

    pub fn is_in(field: impl Into<String>, values: Vec<Value>) -> Self {
        FilterExpr::In {
            field: field.into(),
            values,
        }
    }

    pub fn not_in(field: impl Into<String>, values: Vec<Value>) -> Self {
        FilterExpr::NotIn {
            field: field.into(),
            values,
        }
    }

    pub fn exists(field: impl Into<String>) -> Self {
        FilterExpr::Exists {
            field: field.into(),
        }
    }

    pub fn prefix(field: impl Into<String>, prefix: impl Into<String>) -> Self {
        FilterExpr::Prefix {
            field: field.into(),
            prefix: prefix.into(),
        }
    }

    pub fn text(field: Option<String>, query: impl Into<String>) -> Self {
        FilterExpr::Text {
            field,
            query: query.into(),
            prefix: false,
        }
    }

    pub fn and(clauses: Vec<FilterExpr>) -> Self {
        FilterExpr::And { clauses }
    }

    pub fn or(clauses: Vec<FilterExpr>) -> Self {
        FilterExpr::Or { clauses }
    }

    pub fn negate(clause: FilterExpr) -> Self {
        FilterExpr::Not {
            clause: Box::new(clause),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SortDirection {
    #[default]
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NullsOrder {
    First,
    #[default]
    Last,
}

/// Sort clause. Reserved virtual field names:
/// - `"_id"`: primary row ID
/// - `"_score"`: BM25 relevance score from `FilterExpr::Text` clauses
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SortField {
    pub field: String,
    #[serde(default)]
    pub direction: SortDirection,
    #[serde(default)]
    pub nulls: NullsOrder,
}

impl SortField {
    pub fn asc(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            direction: SortDirection::Asc,
            nulls: NullsOrder::Last,
        }
    }

    pub fn desc(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            direction: SortDirection::Desc,
            nulls: NullsOrder::Last,
        }
    }
}

/// Keyset pagination cursor bound to a query shape `(model, binding_hash)` and
/// the last returned row's sort tuple + tie-breaker `_id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryCursor {
    pub version: u32,
    pub model: String,
    pub binding_hash: String,
    pub sort_values: Vec<Value>,
    pub last_id: String,
    /// Statistics a `_score` page of the index executor was scored with
    /// (RFC 0003 section 9.5), so later pages score identically. Absent in
    /// every other cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score_stats: Option<crate::query::index_exec::ScoreStats>,
    /// A `_score` page merged across partitions: the statistics each
    /// partition scored it with (statistics are per partition), by
    /// partition id. Empty in every other cursor.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub partition_score_stats:
        std::collections::BTreeMap<String, crate::query::index_exec::ScoreStats>,
}

/// Time bucketing granularities for `dateTrunc` aggregate groups (matches Postindex).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TimeBucket {
    Hour,
    Day,
    Week,
    Month,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "form", rename_all = "camelCase")]
pub enum GroupForm {
    /// Group directly on the scalar field value.
    Value,
    /// Expand (`unnest`) a JSON array field so each element produces a group tuple.
    Expand,
    /// Bucket a timestamp / ISO-8601 datetime field into a UTC `TimeBucket`.
    Bucket { bucket: TimeBucket },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupKey {
    /// Output column name in the aggregate result row.
    pub name: String,
    /// Source model field name.
    pub field: String,
    #[serde(flatten)]
    pub form: GroupForm,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MeasureKind {
    CountAll,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MeasureSpec {
    /// Output column name in the aggregate result row.
    pub name: String,
    pub kind: MeasureKind,
    /// Source field (`None` for `CountAll`).
    #[serde(default)]
    pub field: Option<String>,
    /// When `true`, expand JSON array elements for `Count`/`Sum`/`Avg`.
    #[serde(default)]
    pub elements: bool,
}

/// Grouped aggregation specification modeled on Postindex's aggregate wire schema.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AggregateSpec {
    #[serde(default)]
    pub groups: Vec<GroupKey>,
    pub measures: Vec<MeasureSpec>,
    #[serde(default)]
    pub having: Option<FilterExpr>,
    #[serde(default)]
    pub order_by: Vec<SortField>,
    #[serde(default, deserialize_with = "row_count")]
    pub limit: Option<usize>,
}

fn validate_filter(
    expr: &FilterExpr,
    depth: usize,
    clauses: &mut usize,
    limits: &QueryLimits,
) -> Result<()> {
    if depth > limits.max_depth {
        return Err(Error::QueryLimitExceeded(format!(
            "query filter nesting depth exceeds max_depth ({})",
            limits.max_depth
        )));
    }
    *clauses += 1;
    if *clauses > limits.max_clauses {
        return Err(Error::QueryLimitExceeded(format!(
            "query filter clause count exceeds max_clauses ({})",
            limits.max_clauses
        )));
    }
    match expr {
        FilterExpr::All => Ok(()),
        FilterExpr::Eq { field, value } | FilterExpr::Ne { field, value } => {
            check_field_name(field)?;
            check_finite_value(value)
        }
        FilterExpr::In { field, values } | FilterExpr::NotIn { field, values } => {
            check_field_name(field)?;
            if values.len() > limits.max_membership_values {
                return Err(Error::QueryLimitExceeded(format!(
                    "membership filter has {} values, exceeding max_membership_values ({})",
                    values.len(),
                    limits.max_membership_values
                )));
            }
            for v in values {
                check_finite_value(v)?;
            }
            Ok(())
        }
        FilterExpr::Range {
            field,
            gt,
            gte,
            lt,
            lte,
        } => {
            check_field_name(field)?;
            if gt.is_some() && gte.is_some() {
                return Err(Error::InvalidQuery(
                    "range filter cannot specify both gt and gte".into(),
                ));
            }
            if lt.is_some() && lte.is_some() {
                return Err(Error::InvalidQuery(
                    "range filter cannot specify both lt and lte".into(),
                ));
            }
            if gt.is_none() && gte.is_none() && lt.is_none() && lte.is_none() {
                return Err(Error::InvalidQuery(
                    "range filter must specify at least one bound".into(),
                ));
            }
            for bound in [gt, gte, lt, lte].into_iter().flatten() {
                if matches!(bound, Value::Null) {
                    return Err(Error::InvalidQuery(
                        "range filter bound cannot be null".into(),
                    ));
                }
                check_finite_value(bound)?;
            }
            Ok(())
        }
        FilterExpr::Exists { field } => check_field_name(field),
        FilterExpr::Prefix { field, .. } => check_field_name(field),
        FilterExpr::Text { field, .. } => {
            if let Some(f) = field {
                check_field_name(f)?;
            }
            Ok(())
        }
        FilterExpr::And { clauses: list } | FilterExpr::Or { clauses: list } => {
            for c in list {
                validate_filter(c, depth + 1, clauses, limits)?;
            }
            Ok(())
        }
        FilterExpr::Not { clause } => validate_filter(clause, depth + 1, clauses, limits),
    }
}

fn validate_aggregate(agg: &AggregateSpec, limits: &QueryLimits) -> Result<()> {
    if agg.groups.len() > limits.max_aggregate_keys {
        return Err(Error::QueryLimitExceeded(format!(
            "aggregate has {} group keys, exceeding max_aggregate_keys ({})",
            agg.groups.len(),
            limits.max_aggregate_keys
        )));
    }
    if agg.measures.is_empty() {
        return Err(Error::InvalidQuery(
            "aggregate must have at least one measure".into(),
        ));
    }
    if agg.measures.len() > limits.max_aggregate_measures {
        return Err(Error::QueryLimitExceeded(format!(
            "aggregate has {} measures, exceeding max_aggregate_measures ({})",
            agg.measures.len(),
            limits.max_aggregate_measures
        )));
    }
    for g in &agg.groups {
        check_field_name(&g.name)?;
        check_field_name(&g.field)?;
    }
    for m in &agg.measures {
        check_field_name(&m.name)?;
        if m.kind != MeasureKind::CountAll {
            let Some(f) = &m.field else {
                return Err(Error::InvalidQuery(format!(
                    "measure '{}' requires a field",
                    m.name
                )));
            };
            check_field_name(f)?;
        }
        if m.elements && !matches!(m.kind, MeasureKind::Count | MeasureKind::Sum | MeasureKind::Avg)
        {
            return Err(Error::InvalidQuery(format!(
                "measure '{}': elements/unnest is only valid for count, sum, and avg",
                m.name
            )));
        }
    }
    if let Some(having) = &agg.having {
        let mut clauses = 0usize;
        validate_filter(having, 0, &mut clauses, limits)?;
    }
    if agg.order_by.len() > limits.max_sort_fields {
        return Err(Error::QueryLimitExceeded(format!(
            "aggregate orderBy has {} entries, exceeding max_sort_fields ({})",
            agg.order_by.len(),
            limits.max_sort_fields
        )));
    }
    if let Some(limit) = agg.limit {
        if limit == 0 || limit > limits.max_aggregate_groups {
            return Err(Error::QueryLimitExceeded(format!(
                "aggregate limit ({limit}) must be between 1 and {}",
                limits.max_aggregate_groups
            )));
        }
    }
    Ok(())
}

fn check_field_name(name: &str) -> Result<()> {
    if name.is_empty() || name.contains('\0') {
        return Err(Error::InvalidQuery(format!(
            "invalid field name: {name:?}"
        )));
    }
    Ok(())
}

fn check_finite_value(v: &Value) -> Result<()> {
    if let Value::F64(f) = v {
        if !f.is_finite() {
            return Err(Error::InvalidQuery(
                "query numeric value must be finite".into(),
            ));
        }
    }
    Ok(())
}
