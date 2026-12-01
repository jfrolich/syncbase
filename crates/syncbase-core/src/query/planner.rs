use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::query::ast::{
    FilterExpr, MeasureKind, NullsOrder, QueryLimits, QuerySpec, SortDirection,
};
use crate::query::canonical::{compare_values, encode_ordered_index_key, ordered_prefix_range};
use crate::schema::{
    full_text_index_name, ordered_index_name, tokenize_full_text, ModelSchema, SchemaDescriptor,
};
use crate::segment::PostingRange;
use crate::value::Value;

/// Inclusive/exclusive bounds over posting key values of one index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyRange {
    pub min: Option<String>,
    pub max: Option<String>,
    pub inclusive_min: bool,
    pub inclusive_max: bool,
}

impl KeyRange {
    /// Single-key range `[key, key]`.
    pub fn point(key: String) -> Self {
        Self {
            min: Some(key.clone()),
            max: Some(key),
            inclusive_min: true,
            inclusive_max: true,
        }
    }

    pub fn as_posting_range<'a>(&'a self, model: &'a str, index_name: &'a str) -> PostingRange<'a> {
        PostingRange {
            model,
            index_name,
            min_key: self.min.as_deref(),
            max_key: self.max.as_deref(),
            inclusive_min: self.inclusive_min,
            inclusive_max: self.inclusive_max,
        }
    }

    fn describe(&self) -> String {
        let lo = match &self.min {
            None => "(-inf".to_string(),
            Some(m) => format!("{}{m:?}", if self.inclusive_min { "[" } else { "(" }),
        };
        let hi = match &self.max {
            None => "+inf)".to_string(),
            Some(m) => format!("{m:?}{}", if self.inclusive_max { "]" } else { ")" }),
        };
        format!("{lo}, {hi}")
    }
}

/// Normalized set-algebra intermediate representation modeled on Postindex's
/// `SET_KINDS` (`all-documents`, `empty`, `exact`, `in`, `range`, `intersect`, `union`, `difference`).
#[derive(Debug, Clone, PartialEq)]
pub enum SetExpr {
    AllRows,
    Empty,
    /// Primary key lookup (`_id == value` or `_id IN [...]`).
    PrimaryIds(Vec<String>),
    /// Single secondary posting-list equality lookup (single-field or fused compound index).
    IndexEq {
        index_name: String,
        key_value: String,
        /// Original predicate preserved for post-lookup verification against LSM top layers.
        verify: FilterExpr,
    },
    /// Secondary posting-list membership lookup (`field IN [...]` on an indexed field).
    IndexIn {
        index_name: String,
        key_values: Vec<String>,
        verify: FilterExpr,
    },
    /// Ordered `__ord:<field>` posting range (`Range`, `Prefix`, and numeric
    /// equality on an `indexed` field).
    IndexRange {
        index_name: String,
        range: KeyRange,
        verify: FilterExpr,
    },
    /// Every token of a `Text` clause on a `full_text` field (`__ft:<field>`
    /// posting intersection).
    IndexFullText {
        index_name: String,
        tokens: Vec<String>,
        verify: FilterExpr,
    },
    /// Predicate that must be evaluated against materialized rows.
    Residual(FilterExpr),
    /// Intersection (logical AND) of sub-expressions.
    Intersect(Vec<SetExpr>),
    /// Union (logical OR) of sub-expressions.
    Union(Vec<SetExpr>),
    /// Set difference (`base \ subtract`).
    Difference {
        base: Box<SetExpr>,
        subtract: Box<SetExpr>,
    },
}

impl SetExpr {
    /// Human-readable one-line plan summary used in `ExplainReport`.
    pub fn describe(&self) -> String {
        match self {
            SetExpr::AllRows => "AllRows".to_string(),
            SetExpr::Empty => "Empty".to_string(),
            SetExpr::PrimaryIds(ids) => format!("PrimaryIds(count={})", ids.len()),
            SetExpr::IndexEq {
                index_name,
                key_value,
                ..
            } => format!("IndexEq({index_name}={key_value:?})"),
            SetExpr::IndexIn {
                index_name,
                key_values,
                ..
            } => format!("IndexIn({index_name}, values={})", key_values.len()),
            SetExpr::IndexRange {
                index_name, range, ..
            } => format!("IndexRange({index_name}, {})", range.describe()),
            SetExpr::IndexFullText {
                index_name, tokens, ..
            } => format!("IndexFullText({index_name}, tokens={})", tokens.len()),
            SetExpr::Residual(f) => format!("Residual({})", describe_filter(f)),
            SetExpr::Intersect(items) => {
                let parts: Vec<String> = items.iter().map(SetExpr::describe).collect();
                format!("Intersect({})", parts.join(", "))
            }
            SetExpr::Union(items) => {
                let parts: Vec<String> = items.iter().map(SetExpr::describe).collect();
                format!("Union({})", parts.join(", "))
            }
            SetExpr::Difference { base, subtract } => {
                format!("Difference({}, {})", base.describe(), subtract.describe())
            }
        }
    }
}

pub fn describe_filter(f: &FilterExpr) -> String {
    match f {
        FilterExpr::All => "all".to_string(),
        FilterExpr::Eq { field, value } => format!("eq({field}, {value:?})"),
        FilterExpr::Ne { field, value } => format!("ne({field}, {value:?})"),
        FilterExpr::In { field, values } => format!("in({field}, len={})", values.len()),
        FilterExpr::NotIn { field, values } => format!("notIn({field}, len={})", values.len()),
        FilterExpr::Range {
            field,
            gt,
            gte,
            lt,
            lte,
        } => {
            let mut bounds = Vec::new();
            if let Some(v) = gt {
                bounds.push(format!("gt={v:?}"));
            }
            if let Some(v) = gte {
                bounds.push(format!("gte={v:?}"));
            }
            if let Some(v) = lt {
                bounds.push(format!("lt={v:?}"));
            }
            if let Some(v) = lte {
                bounds.push(format!("lte={v:?}"));
            }
            format!("range({field}, {})", bounds.join(", "))
        }
        FilterExpr::Exists { field } => format!("exists({field})"),
        FilterExpr::Prefix { field, prefix } => format!("prefix({field}, {prefix:?})"),
        FilterExpr::Text { field, query } => match field {
            Some(name) => format!("text({name}, {query:?})"),
            None => format!("text(*, {query:?})"),
        },
        FilterExpr::And { clauses } => {
            let parts: Vec<String> = clauses.iter().map(describe_filter).collect();
            format!("and({})", parts.join(", "))
        }
        FilterExpr::Or { clauses } => {
            let parts: Vec<String> = clauses.iter().map(describe_filter).collect();
            format!("or({})", parts.join(", "))
        }
        FilterExpr::Not { clause } => format!("not({})", describe_filter(clause)),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PlannerOutcome {
    Saturated,
    IterationLimit,
    WorkLimit,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RewriteStep {
    pub iteration: usize,
    pub rule: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlannerStats {
    pub outcome: PlannerOutcome,
    pub iterations: usize,
    pub work_units: usize,
    pub rewrites: Vec<RewriteStep>,
}

/// How an [`IndexProbe`] turns posting lists into candidate rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProbeKind {
    /// Union of exact posting keys (`Eq` / `In`).
    AnyKey(Vec<String>),
    /// Intersection of exact posting keys (full-text tokens).
    AllKeys(Vec<String>),
    /// Ordered key range (`__ord:<field>`).
    Range(KeyRange),
}

/// One index lookup probe within a physical candidate plan. Probes yield a
/// candidate superset; `verify` is re-evaluated on each visible row.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexProbe {
    pub index_name: String,
    pub kind: ProbeKind,
    pub verify: FilterExpr,
}

impl IndexProbe {
    /// Relative cardinality estimate used to order staged conjunctions
    /// (smallest first): point lookups, then token intersections, then ranges.
    pub fn estimated_cost(&self) -> usize {
        match &self.kind {
            ProbeKind::AnyKey(keys) => keys.len(),
            ProbeKind::AllKeys(_) => 1,
            ProbeKind::Range(r) if r.min.is_some() && r.min == r.max => 1,
            ProbeKind::Range(r) if r.min.is_some() && r.max.is_some() => 64,
            ProbeKind::Range(_) => 256,
        }
    }

    pub fn describe(&self) -> String {
        match &self.kind {
            ProbeKind::AnyKey(keys) => format!("{} keys={}", self.index_name, keys.len()),
            ProbeKind::AllKeys(tokens) => format!("{} tokens={}", self.index_name, tokens.len()),
            ProbeKind::Range(r) => format!("{} range={}", self.index_name, r.describe()),
        }
    }

    fn from_set_expr(expr: &SetExpr) -> Option<Self> {
        let (index_name, kind, verify) = match expr {
            SetExpr::IndexEq {
                index_name,
                key_value,
                verify,
            } => (
                index_name,
                ProbeKind::AnyKey(vec![key_value.clone()]),
                verify,
            ),
            SetExpr::IndexIn {
                index_name,
                key_values,
                verify,
            } => (index_name, ProbeKind::AnyKey(key_values.clone()), verify),
            SetExpr::IndexRange {
                index_name,
                range,
                verify,
            } => (index_name, ProbeKind::Range(range.clone()), verify),
            SetExpr::IndexFullText {
                index_name,
                tokens,
                verify,
            } => (index_name, ProbeKind::AllKeys(tokens.clone()), verify),
            _ => return None,
        };
        Some(Self {
            index_name: index_name.clone(),
            kind,
            verify: verify.clone(),
        })
    }
}

/// Physical candidate generation strategy chosen by the planner.
#[derive(Debug, Clone, PartialEq)]
pub enum CandidateStrategy {
    /// Query proved statically empty (e.g., `x == 1 AND FALSE` or contradictory range).
    Empty,
    /// Direct primary-key point lookups (`_id == X` or `_id IN [...]`).
    PrimaryKeyLookup {
        ids: Vec<String>,
        residual: Option<FilterExpr>,
    },
    /// Single secondary index equality or membership probe.
    IndexAccess {
        probe: Box<IndexProbe>,
        residual: Option<FilterExpr>,
    },
    /// Postindex-inspired staged conjunction: execute multiple secondary index probes
    /// ordered by estimated posting-list cardinality (smallest first), short-circuiting
    /// as soon as the intersection becomes empty.
    StagedConjunction {
        stages: Vec<IndexProbe>,
        residual: Option<FilterExpr>,
    },
    /// Union of multiple index-backed branches (e.g., `status = 'a' OR assignee = 'u1'`).
    IndexUnion {
        branches: Vec<IndexProbe>,
        residual: Option<FilterExpr>,
    },
    /// Full scan over all live rows of the model.
    ModelScan { residual: Option<FilterExpr> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ScoringStrategy {
    NoScoring,
    Bm25 { clauses: usize },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SelectionStrategy {
    /// Already ordered by primary `_id ASC` (no sorting needed).
    KeyOrder,
    /// Candidate-first Top-K bounded heap selection (avoids sorting the full candidate set).
    CandidateFirstTopK { k: usize },
    /// Walk the `__ord:<field>` ordered index of the primary sort field in
    /// output order, testing candidate membership on each row and stopping
    /// once `offset + limit + 1` rows (plus any tied group) are found.
    OrderFirst {
        field: String,
        direction: SortDirection,
    },
    /// Full in-memory sort of matching candidates.
    FullSort,
    /// Count-only sink (no sorting or field projection).
    CountSink,
    /// Hash aggregate with optional posting-list count shortcut.
    HashAggregate { posting_shortcut: bool },
}

#[derive(Debug, Clone, PartialEq)]
pub struct PhysicalPlan {
    pub model: String,
    pub logical_description: String,
    pub normalized_description: String,
    pub candidates: CandidateStrategy,
    pub scoring: ScoringStrategy,
    pub selection: SelectionStrategy,
    pub stats: PlannerStats,
    pub operators: Vec<ExplainOperator>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExplainAlternative {
    pub operator: String,
    pub eligible: bool,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExplainOperator {
    pub id: usize,
    pub category: String,
    pub operator: String,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alternatives: Vec<ExplainAlternative>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionStats {
    pub segments_consulted: usize,
    pub overlays_consulted: usize,
    /// Segment point lookups short-circuited by the footer key Bloom filter.
    #[serde(default)]
    pub bloom_skips: usize,
    /// Posting blocks read by ordered/range posting walks.
    #[serde(default)]
    pub posting_blocks_read: usize,
    /// Posting blocks skipped by footer `[min_key, max_key]` bounds.
    #[serde(default)]
    pub posting_blocks_pruned: usize,
    /// `OrderFirst` exhausted the ordered index before filling the page (nulls
    /// may follow) and re-ran as a full sort.
    #[serde(default)]
    pub order_first_fallback: bool,
    pub posting_lookups: usize,
    pub stages_planned: usize,
    pub stages_entered: usize,
    pub short_circuited: bool,
    pub candidates_examined: usize,
    pub rows_matched: usize,
    pub rows_returned: usize,
}

/// Structured query plan & execution report modeled on Postindex's `EXPLAIN` v2.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExplainReport {
    pub analyzed: bool,
    pub model: String,
    pub logical_plan: String,
    pub normalized_plan: String,
    pub selected_plan: String,
    pub planner: PlannerStats,
    pub operators: Vec<ExplainOperator>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual: Option<ExecutionStats>,
}

impl ExplainReport {
    /// Render a concise, human-readable explain summary (similar to Postindex's `explain.text()`).
    pub fn format_text(&self) -> String {
        let mut lines = Vec::new();
        let mode = if self.analyzed { "analyzed" } else { "dry" };
        lines.push(format!("explain {} ({mode})", self.model));
        lines.push(format!("  logical:    {}", self.logical_plan));
        lines.push(format!("  normalized: {}", self.normalized_plan));
        lines.push(format!("  selected:   {}", self.selected_plan));
        lines.push(format!(
            "  planner:    {:?} iterations={} work={} rewrites={}",
            self.planner.outcome,
            self.planner.iterations,
            self.planner.work_units,
            self.planner.rewrites.len()
        ));
        lines.push("  operators:".to_string());
        for op in &self.operators {
            lines.push(format!(
                "    #{} {} [{}] {}",
                op.id, op.operator, op.category, op.detail
            ));
            for alt in &op.alternatives {
                let status = if alt.eligible {
                    format!("not-selected({})", alt.reason.as_deref().unwrap_or("cost"))
                } else {
                    format!("rejected({})", alt.reason.as_deref().unwrap_or("ineligible"))
                };
                lines.push(format!("      - {} {}", alt.operator, status));
            }
        }
        if let Some(act) = &self.actual {
            lines.push(format!(
                "  actual:     candidates={} matched={} returned={} postings={} stages={}/{} short_circuit={} segments={} overlays={}",
                act.candidates_examined,
                act.rows_matched,
                act.rows_returned,
                act.posting_lookups,
                act.stages_entered,
                act.stages_planned,
                act.short_circuited,
                act.segments_consulted,
                act.overlays_consulted
            ));
            lines.push(format!(
                "  io:         bloom_skips={} posting_blocks_read={} posting_blocks_pruned={} order_first_fallback={}",
                act.bloom_skips,
                act.posting_blocks_read,
                act.posting_blocks_pruned,
                act.order_first_fallback
            ));
        }
        lines.join("\n")
    }
}

/// Cheap storage statistics that let the planner cost `OrderFirst` against
/// `CandidateFirstTopK`. Collected from a `ReadView` without reading row data
/// blocks (see `ReadView::estimate_model_rows` and
/// `ReadView::estimate_candidate_count`). `PlanFacts::default()` (no facts)
/// keeps the purely rule-based choice.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanFacts {
    /// Estimated total live rows for `spec.model` (sum of segment data-block row_counts
    /// whose [min_key, max_key] overlaps `spec.model`, plus memtable + overlay rows for `spec.model`).
    pub model_rows: Option<usize>,
    /// Estimated candidate row count for the chosen candidate strategy when index-driven
    /// (e.g. from posting-list key counts or exact primary ID count; `None` for unfiltered scan).
    pub estimated_candidates: Option<usize>,
}

/// Compile, normalize, rewrite, and physically plan a `QuerySpec` against
/// `schema` without storage statistics (`PlanFacts::default()`).
pub fn plan_query(
    spec: &QuerySpec,
    schema: &SchemaDescriptor,
    limits: &QueryLimits,
    count_only: bool,
) -> PhysicalPlan {
    plan_query_with_facts(spec, schema, limits, count_only, &PlanFacts::default())
}

/// [`plan_query`] with storage statistics; `facts` only affect the
/// `OrderFirst` vs `CandidateFirstTopK` choice (see [`order_first_is_cheaper`]).
pub fn plan_query_with_facts(
    spec: &QuerySpec,
    schema: &SchemaDescriptor,
    limits: &QueryLimits,
    count_only: bool,
    facts: &PlanFacts,
) -> PhysicalPlan {
    let model_schema = schema.get_model(&spec.model);
    let raw_filter = spec.filter.clone().unwrap_or(FilterExpr::All);
    let logical_description = describe_filter(&raw_filter);

    // 1. Lower FilterExpr -> SetExpr.
    let initial = lower_filter(&raw_filter, model_schema);

    // 2. Bounded fixed-point set-algebra rewrite pass (deterministic work budget).
    let (normalized, stats) = rewrite_fixed_point(initial, model_schema, limits);
    let normalized_description = normalized.describe();

    // 3. Lower SetExpr -> physical CandidateStrategy.
    let (candidates, candidate_op) = select_candidates(&normalized, &raw_filter);

    // 4. Scoring strategy.
    let text_clauses = count_text_clauses(&raw_filter);
    let wants_score = spec.sort.iter().any(|s| s.field == "_score") || text_clauses > 0;
    let scoring = if wants_score && text_clauses > 0 {
        ScoringStrategy::Bm25 {
            clauses: text_clauses,
        }
    } else {
        ScoringStrategy::NoScoring
    };
    let scoring_op = ExplainOperator {
        id: 2,
        category: "scoring".to_string(),
        operator: match scoring {
            ScoringStrategy::Bm25 { .. } => "Bm25".to_string(),
            ScoringStrategy::NoScoring => "NoScoring".to_string(),
        },
        detail: match scoring {
            ScoringStrategy::Bm25 { clauses } => format!("clauses={clauses}"),
            ScoringStrategy::NoScoring => "none".to_string(),
        },
        alternatives: Vec::new(),
    };

    // 5. Result selection strategy.
    let (selection, selection_op) =
        select_result_operator(spec, model_schema, &candidates, &scoring, count_only, facts);

    let operators = vec![candidate_op, scoring_op, selection_op];

    PhysicalPlan {
        model: spec.model.clone(),
        logical_description,
        normalized_description,
        candidates,
        scoring,
        selection,
        stats,
        operators,
    }
}

pub fn describe_physical_plan(plan: &PhysicalPlan) -> String {
    let cand = match &plan.candidates {
        CandidateStrategy::Empty => "Empty".to_string(),
        CandidateStrategy::PrimaryKeyLookup { ids, residual } => format!(
            "PrimaryKeyLookup(ids={}{})",
            ids.len(),
            if residual.is_some() { " +Residual" } else { "" }
        ),
        CandidateStrategy::IndexAccess { probe, residual } => format!(
            "IndexAccess({}{})",
            probe.describe(),
            if residual.is_some() { " +Residual" } else { "" }
        ),
        CandidateStrategy::StagedConjunction { stages, residual } => {
            let names: Vec<&str> = stages.iter().map(|s| s.index_name.as_str()).collect();
            format!(
                "StagedConjunction(stages=[{}]{})",
                names.join(", "),
                if residual.is_some() { " +Residual" } else { "" }
            )
        }
        CandidateStrategy::IndexUnion { branches, residual } => {
            let names: Vec<&str> = branches.iter().map(|s| s.index_name.as_str()).collect();
            format!(
                "IndexUnion(branches=[{}]{})",
                names.join(", "),
                if residual.is_some() { " +Residual" } else { "" }
            )
        }
        CandidateStrategy::ModelScan { residual } => format!(
            "ModelScan({})",
            if residual.is_some() { "filtered" } else { "all" }
        ),
    };
    let sel = match &plan.selection {
        SelectionStrategy::KeyOrder => "KeyOrder".to_string(),
        SelectionStrategy::CandidateFirstTopK { k } => format!("CandidateFirstTopK(k={k})"),
        SelectionStrategy::OrderFirst { field, direction } => {
            format!("OrderFirst({field} {direction:?})")
        }
        SelectionStrategy::FullSort => "FullSort".to_string(),
        SelectionStrategy::CountSink => "CountSink".to_string(),
        SelectionStrategy::HashAggregate { posting_shortcut } => {
            if *posting_shortcut {
                "HashAggregate(postingShortcut=true)".to_string()
            } else {
                "HashAggregate".to_string()
            }
        }
    };
    format!("{cand} -> {sel}")
}

fn is_single_field_indexed(model: Option<&ModelSchema>, field: &str) -> bool {
    single_field_index_name(model, field).is_some()
}

fn single_field_index_name(model: Option<&ModelSchema>, field: &str) -> Option<String> {
    let m = model?;
    if m.fields.iter().any(|f| f.name == field && f.indexed) {
        return Some(field.to_string());
    }
    m.indexes
        .iter()
        .find(|idx| idx.fields.len() == 1 && idx.fields[0] == field)
        .map(|idx| idx.name.clone())
}

/// `__ord:<field>` when `field` is declared `indexed` (and so has ordered postings).
fn ordered_index_for(model: Option<&ModelSchema>, field: &str) -> Option<String> {
    model?
        .fields
        .iter()
        .any(|f| f.name == field && f.indexed)
        .then(|| ordered_index_name(field))
}

fn is_full_text_field(model: Option<&ModelSchema>, field: &str) -> bool {
    model.is_some_and(|m| m.fields.iter().any(|f| f.name == field && f.full_text))
}

/// Largest magnitude below which every integral `f64` prints (`Display`) as
/// its exact integer, so `I64` and `F64` equality keys agree.
const EXACT_FLOAT_INT: f64 = 9_007_199_254_740_992.0; // 2^53

/// Equality-index key for `value` when the `Value::to_index_key` posting is
/// guaranteed to list every row whose value `values_equal`s it. Numbers are
/// only exact away from zero (`-0` vs `0`) and below 2^53 (where `f64`
/// `Display` stops printing exact integers); other numbers need `__ord:`.
pub(crate) fn exact_equality_key(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::I64(i) => (*i != 0 && i.unsigned_abs() < 1 << 53).then(|| i.to_string()),
        Value::F64(f) => (*f != 0.0 && f.abs() < EXACT_FLOAT_INT).then(|| value.to_index_key())?,
        other => other.to_index_key(),
    }
}

/// Lower `field == value` (`verify` is the original predicate).
fn lower_eq(
    field: &str,
    value: &Value,
    verify: &FilterExpr,
    model: Option<&ModelSchema>,
) -> SetExpr {
    if let Some(index_name) = single_field_index_name(model, field) {
        if let Some(key_value) = exact_equality_key(value) {
            return SetExpr::IndexEq {
                index_name,
                key_value,
                verify: verify.clone(),
            };
        }
    }
    if let (Some(index_name), Some(key)) = (
        ordered_index_for(model, field),
        encode_ordered_index_key(value),
    ) {
        return SetExpr::IndexRange {
            index_name,
            range: KeyRange::point(key),
            verify: verify.clone(),
        };
    }
    SetExpr::Residual(verify.clone())
}

fn lower_filter(expr: &FilterExpr, model: Option<&ModelSchema>) -> SetExpr {
    match expr {
        FilterExpr::All => SetExpr::AllRows,
        FilterExpr::Eq { field, value } => {
            if field == "_id" {
                return match value {
                    Value::String(id) => SetExpr::PrimaryIds(vec![id.clone()]),
                    _ => SetExpr::Empty,
                };
            }
            lower_eq(field, value, expr, model)
        }
        FilterExpr::Ne { field, value } => {
            if is_single_field_indexed(model, field) && value.to_index_key().is_some() {
                let inner = lower_filter(
                    &FilterExpr::Eq {
                        field: field.clone(),
                        value: value.clone(),
                    },
                    model,
                );
                return SetExpr::Difference {
                    base: Box::new(SetExpr::AllRows),
                    subtract: Box::new(inner),
                };
            }
            SetExpr::Residual(expr.clone())
        }
        FilterExpr::In { field, values } => {
            if values.is_empty() {
                return SetExpr::Empty;
            }
            if field == "_id" {
                let mut ids: Vec<String> = values
                    .iter()
                    .filter_map(|v| match v {
                        Value::String(s) => Some(s.clone()),
                        _ => None,
                    })
                    .collect();
                ids.sort();
                ids.dedup();
                return if ids.is_empty() {
                    SetExpr::Empty
                } else {
                    SetExpr::PrimaryIds(ids)
                };
            }
            if let Some(index_name) = single_field_index_name(model, field) {
                let exact: Option<Vec<String>> = values.iter().map(exact_equality_key).collect();
                if let Some(mut keys) = exact {
                    keys.sort();
                    keys.dedup();
                    if keys.len() == 1 {
                        return SetExpr::IndexEq {
                            index_name,
                            key_value: keys.pop().unwrap(),
                            verify: expr.clone(),
                        };
                    }
                    return SetExpr::IndexIn {
                        index_name,
                        key_values: keys,
                        verify: expr.clone(),
                    };
                }
            }
            if ordered_index_for(model, field).is_some()
                && !values.iter().any(|v| matches!(v, Value::Null))
            {
                // Some value needs the exact ordered encoding: one branch per value.
                return SetExpr::Union(
                    values
                        .iter()
                        .map(|v| {
                            let eq = FilterExpr::Eq {
                                field: field.clone(),
                                value: v.clone(),
                            };
                            lower_eq(field, v, &eq, model)
                        })
                        .collect(),
                );
            }
            SetExpr::Residual(expr.clone())
        }
        FilterExpr::NotIn { values, .. } if values.is_empty() => SetExpr::AllRows,
        FilterExpr::Range {
            field,
            gt,
            gte,
            lt,
            lte,
        } => {
            if is_contradictory_range(gt.as_ref(), gte.as_ref(), lt.as_ref(), lte.as_ref()) {
                return SetExpr::Empty;
            }
            match ordered_index_for(model, field) {
                // Ordered keys are a monotone (not injective) image of values, so
                // bounds stay inclusive and `verify` applies exclusivity exactly.
                Some(index_name) => SetExpr::IndexRange {
                    index_name,
                    range: KeyRange {
                        min: gt
                            .as_ref()
                            .or(gte.as_ref())
                            .and_then(encode_ordered_index_key),
                        max: lt
                            .as_ref()
                            .or(lte.as_ref())
                            .and_then(encode_ordered_index_key),
                        inclusive_min: true,
                        inclusive_max: true,
                    },
                    verify: expr.clone(),
                },
                None => SetExpr::Residual(expr.clone()),
            }
        }
        FilterExpr::Prefix { field, prefix } => match ordered_index_for(model, field) {
            Some(index_name) => {
                let (min, max, inclusive_max) = ordered_prefix_range(prefix);
                SetExpr::IndexRange {
                    index_name,
                    range: KeyRange {
                        min: Some(min),
                        max: Some(max),
                        inclusive_min: true,
                        inclusive_max,
                    },
                    verify: expr.clone(),
                }
            }
            None => SetExpr::Residual(expr.clone()),
        },
        FilterExpr::Text {
            field: Some(field),
            query,
        } if is_full_text_field(model, field) => {
            let tokens = tokenize_full_text(query);
            if tokens.is_empty() {
                SetExpr::AllRows
            } else {
                SetExpr::IndexFullText {
                    index_name: full_text_index_name(field),
                    tokens,
                    verify: expr.clone(),
                }
            }
        }
        FilterExpr::And { clauses } => {
            if clauses.is_empty() {
                SetExpr::AllRows
            } else {
                SetExpr::Intersect(clauses.iter().map(|c| lower_filter(c, model)).collect())
            }
        }
        FilterExpr::Or { clauses } => {
            if clauses.is_empty() {
                SetExpr::Empty
            } else {
                SetExpr::Union(clauses.iter().map(|c| lower_filter(c, model)).collect())
            }
        }
        FilterExpr::Not { clause } => SetExpr::Difference {
            base: Box::new(SetExpr::AllRows),
            subtract: Box::new(lower_filter(clause, model)),
        },
        _ => SetExpr::Residual(expr.clone()),
    }
}

fn is_contradictory_range(
    gt: Option<&Value>,
    gte: Option<&Value>,
    lt: Option<&Value>,
    lte: Option<&Value>,
) -> bool {
    let lower = match (gt, gte) {
        (Some(v), _) => Some((v, false)),
        (None, Some(v)) => Some((v, true)),
        (None, None) => None,
    };
    let upper = match (lt, lte) {
        (Some(v), _) => Some((v, false)),
        (None, Some(v)) => Some((v, true)),
        (None, None) => None,
    };
    if let (Some((lv, l_inc)), Some((uv, u_inc))) = (lower, upper) {
        match compare_values(lv, uv) {
            Ordering::Greater => true,
            Ordering::Equal => !(l_inc && u_inc),
            Ordering::Less => false,
        }
    } else {
        false
    }
}

fn rewrite_fixed_point(
    mut expr: SetExpr,
    model: Option<&ModelSchema>,
    limits: &QueryLimits,
) -> (SetExpr, PlannerStats) {
    let mut rewrites = Vec::new();
    let mut work_units = 0usize;
    let mut iterations = 0usize;
    let mut outcome = PlannerOutcome::Saturated;

    for iter in 0..limits.max_rewrite_iterations {
        iterations = iter + 1;
        let mut changed = false;
        expr = rewrite_once(
            expr,
            model,
            iter,
            &mut changed,
            &mut work_units,
            limits.max_rewrite_work,
            &mut rewrites,
        );
        if work_units >= limits.max_rewrite_work {
            outcome = PlannerOutcome::WorkLimit;
            break;
        }
        if !changed {
            outcome = PlannerOutcome::Saturated;
            break;
        }
        if iter + 1 == limits.max_rewrite_iterations {
            outcome = PlannerOutcome::IterationLimit;
        }
    }

    (
        expr,
        PlannerStats {
            outcome,
            iterations,
            work_units,
            rewrites,
        },
    )
}

fn rewrite_once(
    expr: SetExpr,
    model: Option<&ModelSchema>,
    iteration: usize,
    changed: &mut bool,
    work: &mut usize,
    max_work: usize,
    rewrites: &mut Vec<RewriteStep>,
) -> SetExpr {
    *work += 1;
    if *work >= max_work {
        return expr;
    }

    match expr {
        SetExpr::Intersect(children) => {
            // Rewrite children bottom-up first.
            let mut flat = Vec::with_capacity(children.len());
            for c in children {
                let rc = rewrite_once(c, model, iteration, changed, work, max_work, rewrites);
                match rc {
                    SetExpr::Intersect(nested) => {
                        *changed = true;
                        rewrites.push(RewriteStep {
                            iteration,
                            rule: "flatten-intersect".to_string(),
                        });
                        flat.extend(nested);
                    }
                    other => flat.push(other),
                }
            }

            // intersect-empty: A ∩ ∅ -> ∅
            if flat.iter().any(|c| matches!(c, SetExpr::Empty)) {
                *changed = true;
                rewrites.push(RewriteStep {
                    iteration,
                    rule: "intersect-empty".to_string(),
                });
                return SetExpr::Empty;
            }

            // intersect-all: remove AllRows operands
            let before_len = flat.len();
            flat.retain(|c| !matches!(c, SetExpr::AllRows));
            if flat.len() < before_len {
                *changed = true;
                rewrites.push(RewriteStep {
                    iteration,
                    rule: "intersect-all".to_string(),
                });
            }

            // intersect-self: deduplicate identical children
            let mut deduped: Vec<SetExpr> = Vec::with_capacity(flat.len());
            for item in flat {
                if deduped.contains(&item) {
                    *changed = true;
                    rewrites.push(RewriteStep {
                        iteration,
                        rule: "intersect-self".to_string(),
                    });
                } else {
                    deduped.push(item);
                }
            }

            // compound-index-fusion: fuse matching Eq clauses into a declared compound IndexSchema.
            if let Some(m) = model {
                deduped = fuse_compound_indexes(deduped, m, iteration, changed, rewrites);
            }

            // Contradictory equality on the same index: IndexEq(a=1) ∩ IndexEq(a=2) -> Empty.
            let mut seen_eq: BTreeMap<&str, &str> = BTreeMap::new();
            for item in &deduped {
                if let SetExpr::IndexEq {
                    index_name,
                    key_value,
                    ..
                } = item
                {
                    if let Some(&prev) = seen_eq.get(index_name.as_str()) {
                        if prev != key_value.as_str() {
                            *changed = true;
                            rewrites.push(RewriteStep {
                                iteration,
                                rule: "contradictory-equality".to_string(),
                            });
                            return SetExpr::Empty;
                        }
                    } else {
                        seen_eq.insert(index_name.as_str(), key_value.as_str());
                    }
                }
            }

            match deduped.len() {
                0 => SetExpr::AllRows,
                1 => deduped.pop().unwrap(),
                _ => SetExpr::Intersect(deduped),
            }
        }
        SetExpr::Union(children) => {
            let mut flat = Vec::with_capacity(children.len());
            for c in children {
                let rc = rewrite_once(c, model, iteration, changed, work, max_work, rewrites);
                match rc {
                    SetExpr::Union(nested) => {
                        *changed = true;
                        rewrites.push(RewriteStep {
                            iteration,
                            rule: "flatten-union".to_string(),
                        });
                        flat.extend(nested);
                    }
                    other => flat.push(other),
                }
            }

            // union-all: A ∪ All -> All
            if flat.iter().any(|c| matches!(c, SetExpr::AllRows)) {
                *changed = true;
                rewrites.push(RewriteStep {
                    iteration,
                    rule: "union-all".to_string(),
                });
                return SetExpr::AllRows;
            }

            // union-empty: remove Empty operands
            let before_len = flat.len();
            flat.retain(|c| !matches!(c, SetExpr::Empty));
            if flat.len() < before_len {
                *changed = true;
                rewrites.push(RewriteStep {
                    iteration,
                    rule: "union-empty".to_string(),
                });
            }

            // union-self: deduplicate identical children
            let mut deduped: Vec<SetExpr> = Vec::with_capacity(flat.len());
            for item in flat {
                if deduped.contains(&item) {
                    *changed = true;
                    rewrites.push(RewriteStep {
                        iteration,
                        rule: "union-self".to_string(),
                    });
                } else {
                    deduped.push(item);
                }
            }

            match deduped.len() {
                0 => SetExpr::Empty,
                1 => deduped.pop().unwrap(),
                _ => SetExpr::Union(deduped),
            }
        }
        SetExpr::Difference { base, subtract } => {
            let b = rewrite_once(*base, model, iteration, changed, work, max_work, rewrites);
            let s = rewrite_once(
                *subtract, model, iteration, changed, work, max_work, rewrites,
            );

            // difference-empty-left: ∅ \ S -> ∅
            if matches!(b, SetExpr::Empty) {
                *changed = true;
                rewrites.push(RewriteStep {
                    iteration,
                    rule: "difference-empty-left".to_string(),
                });
                return SetExpr::Empty;
            }
            // difference-empty-right: B \ ∅ -> B
            if matches!(s, SetExpr::Empty) {
                *changed = true;
                rewrites.push(RewriteStep {
                    iteration,
                    rule: "difference-empty-right".to_string(),
                });
                return b;
            }
            // difference-all: B \ All -> ∅
            if matches!(s, SetExpr::AllRows) {
                *changed = true;
                rewrites.push(RewriteStep {
                    iteration,
                    rule: "difference-all".to_string(),
                });
                return SetExpr::Empty;
            }
            // difference-self: A \ A -> ∅
            if b == s {
                *changed = true;
                rewrites.push(RewriteStep {
                    iteration,
                    rule: "difference-self".to_string(),
                });
                return SetExpr::Empty;
            }
            // double-negation: All \ (All \ X) -> X
            if matches!(b, SetExpr::AllRows) {
                if let SetExpr::Difference {
                    base: inner_base,
                    subtract: inner_sub,
                } = &s
                {
                    if matches!(inner_base.as_ref(), SetExpr::AllRows) {
                        *changed = true;
                        rewrites.push(RewriteStep {
                            iteration,
                            rule: "double-negation".to_string(),
                        });
                        return inner_sub.as_ref().clone();
                    }
                }
            }
            SetExpr::Difference {
                base: Box::new(b),
                subtract: Box::new(s),
            }
        }
        other => other,
    }
}

/// Fuse multiple single-field equality predicates inside a conjunction into a
/// single compound `IndexEq` when `model.indexes` declares a multi-field index
/// covering those exact fields.
fn fuse_compound_indexes(
    items: Vec<SetExpr>,
    model: &ModelSchema,
    iteration: usize,
    changed: &mut bool,
    rewrites: &mut Vec<RewriteStep>,
) -> Vec<SetExpr> {
    // Collect single-field equality predicates by field name.
    let mut eq_by_field: BTreeMap<String, (usize, String, FilterExpr)> = BTreeMap::new();
    for (idx, item) in items.iter().enumerate() {
        match item {
            SetExpr::IndexEq {
                verify: FilterExpr::Eq { field, value },
                ..
            }
            | SetExpr::Residual(FilterExpr::Eq { field, value }) => {
                if let Some(encoded) = exact_equality_key(value) {
                    eq_by_field.entry(field.clone()).or_insert_with(|| {
                        (
                            idx,
                            encoded,
                            FilterExpr::Eq {
                                field: field.clone(),
                                value: value.clone(),
                            },
                        )
                    });
                }
            }
            _ => {}
        }
    }

    // Prefer the widest matching compound index first.
    let mut compound_indexes: Vec<_> = model.indexes.iter().filter(|i| i.fields.len() > 1).collect();
    compound_indexes.sort_by_key(|b| std::cmp::Reverse(b.fields.len()));

    let mut consumed = vec![false; items.len()];
    let mut fused: Vec<SetExpr> = Vec::new();

    for idx_schema in compound_indexes {
        let mut positions = Vec::with_capacity(idx_schema.fields.len());
        let mut parts = Vec::with_capacity(idx_schema.fields.len());
        let mut verifies = Vec::with_capacity(idx_schema.fields.len());
        let mut all_matched = true;
        for f in &idx_schema.fields {
            if let Some((pos, val, vf)) = eq_by_field.get(f) {
                if !consumed[*pos] {
                    positions.push(*pos);
                    parts.push(val.clone());
                    verifies.push(vf.clone());
                    continue;
                }
            }
            all_matched = false;
            break;
        }
        if all_matched {
            for pos in positions {
                consumed[pos] = true;
            }
            *changed = true;
            rewrites.push(RewriteStep {
                iteration,
                rule: format!("compound-index-fusion({})", idx_schema.name),
            });
            fused.push(SetExpr::IndexEq {
                index_name: idx_schema.name.clone(),
                key_value: parts.join("\x1f"),
                verify: FilterExpr::And { clauses: verifies },
            });
        }
    }

    if fused.is_empty() {
        return items;
    }
    let mut out = fused;
    for (idx, item) in items.into_iter().enumerate() {
        if !consumed[idx] {
            out.push(item);
        }
    }
    out
}

fn select_candidates(
    expr: &SetExpr,
    raw_filter: &FilterExpr,
) -> (CandidateStrategy, ExplainOperator) {
    match expr {
        SetExpr::Empty => (
            CandidateStrategy::Empty,
            ExplainOperator {
                id: 1,
                category: "candidate".to_string(),
                operator: "Empty".to_string(),
                detail: "short-circuited by rewrite".to_string(),
                alternatives: Vec::new(),
            },
        ),
        SetExpr::AllRows => (
            CandidateStrategy::ModelScan { residual: None },
            ExplainOperator {
                id: 1,
                category: "candidate".to_string(),
                operator: "ModelScan".to_string(),
                detail: "unfiltered full model scan".to_string(),
                alternatives: Vec::new(),
            },
        ),
        SetExpr::PrimaryIds(ids) => (
            CandidateStrategy::PrimaryKeyLookup {
                ids: ids.clone(),
                residual: None,
            },
            ExplainOperator {
                id: 1,
                category: "candidate".to_string(),
                operator: "PrimaryKeyLookup".to_string(),
                detail: format!("ids={}", ids.len()),
                alternatives: vec![ExplainAlternative {
                    operator: "ModelScan".to_string(),
                    eligible: true,
                    reason: Some("primary-key-lookup-cheaper".to_string()),
                }],
            },
        ),
        SetExpr::IndexEq { .. }
        | SetExpr::IndexIn { .. }
        | SetExpr::IndexRange { .. }
        | SetExpr::IndexFullText { .. } => {
            let probe = Box::new(IndexProbe::from_set_expr(expr).expect("index set expression"));
            let detail = probe.describe();
            (
                CandidateStrategy::IndexAccess {
                    probe,
                    residual: None,
                },
                ExplainOperator {
                    id: 1,
                    category: "candidate".to_string(),
                    operator: "IndexAccess".to_string(),
                    detail: format!("index={detail}"),
                    alternatives: vec![ExplainAlternative {
                        operator: "ModelScan".to_string(),
                        eligible: true,
                        reason: Some("index-access-cheaper".to_string()),
                    }],
                },
            )
        }
        SetExpr::Intersect(children) => {
            let mut primary_ids: Option<Vec<String>> = None;
            let mut stages: Vec<IndexProbe> = Vec::new();
            let mut residuals: Vec<FilterExpr> = Vec::new();

            for c in children {
                match c {
                    SetExpr::PrimaryIds(ids) => {
                        primary_ids = Some(match primary_ids {
                            None => ids.clone(),
                            Some(prev) => prev
                                .into_iter()
                                .filter(|id| ids.binary_search(id).is_ok())
                                .collect(),
                        });
                    }
                    other => match IndexProbe::from_set_expr(other) {
                        Some(probe) => stages.push(probe),
                        None => {
                            if let Some(f) = set_expr_to_filter(other) {
                                residuals.push(f);
                            }
                        }
                    },
                }
            }

            if let Some(ids) = primary_ids {
                if ids.is_empty() {
                    return (
                        CandidateStrategy::Empty,
                        ExplainOperator {
                            id: 1,
                            category: "candidate".to_string(),
                            operator: "Empty".to_string(),
                            detail: "disjoint primary key intersection".to_string(),
                            alternatives: Vec::new(),
                        },
                    );
                }
                // Include any index verifies in residual when driving from PrimaryIds.
                for s in &stages {
                    residuals.push(s.verify.clone());
                }
                let residual = combine_and(residuals);
                return (
                    CandidateStrategy::PrimaryKeyLookup {
                        ids: ids.clone(),
                        residual,
                    },
                    ExplainOperator {
                        id: 1,
                        category: "candidate".to_string(),
                        operator: "PrimaryKeyLookup".to_string(),
                        detail: format!("ids={} +residual", ids.len()),
                        alternatives: Vec::new(),
                    },
                );
            }

            let residual = combine_and(residuals);
            if stages.is_empty() {
                return (
                    CandidateStrategy::ModelScan { residual },
                    ExplainOperator {
                        id: 1,
                        category: "candidate".to_string(),
                        operator: "ModelScan".to_string(),
                        detail: "no indexed equality/in clause in conjunction".to_string(),
                        alternatives: vec![ExplainAlternative {
                            operator: "StagedConjunction".to_string(),
                            eligible: false,
                            reason: Some("no-indexed-clauses".to_string()),
                        }],
                    },
                );
            }
            // Smallest estimated posting fan-out first (stable for ties).
            stages.sort_by_key(IndexProbe::estimated_cost);
            if stages.len() == 1 {
                let probe = Box::new(stages.pop().unwrap());
                let idx_name = probe.describe();
                return (
                    CandidateStrategy::IndexAccess { probe, residual },
                    ExplainOperator {
                        id: 1,
                        category: "candidate".to_string(),
                        operator: "IndexAccess".to_string(),
                        detail: format!("index={idx_name}"),
                        alternatives: vec![ExplainAlternative {
                            operator: "ModelScan".to_string(),
                            eligible: true,
                            reason: Some("index-access-cheaper".to_string()),
                        }],
                    },
                );
            }
            let names: Vec<String> = stages.iter().map(|s| s.index_name.clone()).collect();
            (
                CandidateStrategy::StagedConjunction { stages, residual },
                ExplainOperator {
                    id: 1,
                    category: "candidate".to_string(),
                    operator: "StagedConjunction".to_string(),
                    detail: format!("stages=[{}]", names.join(", ")),
                    alternatives: vec![
                        ExplainAlternative {
                            operator: "EagerSourceAccess".to_string(),
                            eligible: true,
                            reason: Some("staged-pruning-preferred".to_string()),
                        },
                        ExplainAlternative {
                            operator: "ModelScan".to_string(),
                            eligible: true,
                            reason: Some("staged-conjunction-cheaper".to_string()),
                        },
                    ],
                },
            )
        }
        SetExpr::Union(children) => {
            let mut branches = Vec::new();
            let mut all_indexed = true;
            for c in children {
                match IndexProbe::from_set_expr(c) {
                    Some(probe) => branches.push(probe),
                    None => {
                        all_indexed = false;
                        break;
                    }
                }
            }
            if all_indexed && !branches.is_empty() {
                let names: Vec<String> = branches.iter().map(|b| b.index_name.clone()).collect();
                return (
                    CandidateStrategy::IndexUnion {
                        branches,
                        residual: None,
                    },
                    ExplainOperator {
                        id: 1,
                        category: "candidate".to_string(),
                        operator: "IndexUnion".to_string(),
                        detail: format!("branches=[{}]", names.join(", ")),
                        alternatives: vec![ExplainAlternative {
                            operator: "ModelScan".to_string(),
                            eligible: true,
                            reason: Some("index-union-cheaper".to_string()),
                        }],
                    },
                );
            }
            (
                CandidateStrategy::ModelScan {
                    residual: Some(raw_filter.clone()),
                },
                ExplainOperator {
                    id: 1,
                    category: "candidate".to_string(),
                    operator: "ModelScan".to_string(),
                    detail: "union contains non-indexed branch".to_string(),
                    alternatives: vec![ExplainAlternative {
                        operator: "IndexUnion".to_string(),
                        eligible: false,
                        reason: Some("non-indexed-union-branch".to_string()),
                    }],
                },
            )
        }
        SetExpr::Difference { .. } | SetExpr::Residual(_) => (
            CandidateStrategy::ModelScan {
                residual: set_expr_to_filter(expr),
            },
            ExplainOperator {
                id: 1,
                category: "candidate".to_string(),
                operator: "ModelScan".to_string(),
                detail: "residual predicate requires row evaluation".to_string(),
                alternatives: vec![ExplainAlternative {
                    operator: "IndexAccess".to_string(),
                    eligible: false,
                    reason: Some("predicate-not-index-driven".to_string()),
                }],
            },
        ),
    }
}

/// Why `OrderFirst` cannot serve `spec`, or `None` when it is eligible.
fn order_first_rejection(
    spec: &QuerySpec,
    model: Option<&ModelSchema>,
    candidates: &CandidateStrategy,
    scoring: &ScoringStrategy,
) -> Option<&'static str> {
    let primary = &spec.sort[0];
    if primary.field == "_score" || primary.field == "_id" {
        return Some("virtual-sort-field");
    }
    if ordered_index_for(model, &primary.field).is_none() {
        return Some("ordered-sort-column-unavailable");
    }
    if primary.nulls == NullsOrder::First {
        // Nulls are absent from `__ord:` postings and would have to come first.
        return Some("nulls-first-unindexed");
    }
    if spec.include_total {
        return Some("total-requires-full-candidate-set");
    }
    if matches!(scoring, ScoringStrategy::Bm25 { .. }) {
        return Some("bm25-requires-full-candidate-set");
    }
    match candidates {
        CandidateStrategy::Empty | CandidateStrategy::PrimaryKeyLookup { .. } => {
            Some("candidate-set-already-small")
        }
        _ => None,
    }
}

/// Cost rule between two eligible selections for a limited query, given
/// `k = offset + limit + 1`. Returns `None` when the rule does not apply
/// (`OrderFirst` stays, as without facts), else whether `OrderFirst` wins.
///
/// The rule applies only when `candidates` is not an unfiltered
/// `ModelScan { residual: None }`, `facts.estimated_candidates == Some(c)`,
/// and `facts.model_rows == Some(m)` with `m > 0`:
///
/// - `OrderFirst` walks the ordered index until `k` candidates match. With
///   matches spread uniformly over the `m` ordered entries it expects to
///   inspect `expected_walk = min(k * m / max(c, 1), m)` entries.
/// - `CandidateFirstTopK` reads and heap-selects all `c` candidates.
///
/// `CandidateFirstTopK` wins when `c <= 2 * k` or `c < expected_walk`,
/// evaluated exactly (no integer division) as `c * c < k * m` in `u128`;
/// otherwise `OrderFirst` wins. Mirrored by `packages/client/src/query-engine.ts`.
pub fn order_first_is_cheaper(
    candidates: &CandidateStrategy,
    facts: &PlanFacts,
    k: usize,
) -> Option<bool> {
    if matches!(candidates, CandidateStrategy::ModelScan { residual: None }) {
        return None;
    }
    let c = facts.estimated_candidates?;
    let m = facts.model_rows.filter(|&m| m > 0)?;
    let (c, k, m) = (c as u128, k as u128, m as u128);
    let candidate_first = c <= k * 2 || c * c < k * m;
    Some(!candidate_first)
}

/// Smallest candidate count `c` at which [`order_first_is_cheaper`] picks
/// `OrderFirst` for `k` and `m > 0` model rows: `max(2k + 1, ceil(sqrt(k * m)))`,
/// computed in `u128` and clamped to `usize::MAX`. The rule is monotone in
/// `c` (every count `>=` this one also picks `OrderFirst`, every smaller one
/// picks `CandidateFirstTopK`), so a candidate estimate may stop counting
/// here without changing the plan.
pub fn order_first_stop_at(k: usize, model_rows: usize) -> usize {
    let (k, m) = (k as u128, model_rows as u128);
    let product = k * m;
    let mut root = product.isqrt();
    if root * root < product {
        root += 1;
    }
    usize::try_from((2 * k + 1).max(root)).unwrap_or(usize::MAX)
}

fn select_result_operator(
    spec: &QuerySpec,
    model: Option<&ModelSchema>,
    candidates: &CandidateStrategy,
    scoring: &ScoringStrategy,
    count_only: bool,
    facts: &PlanFacts,
) -> (SelectionStrategy, ExplainOperator) {
    if count_only {
        return (
            SelectionStrategy::CountSink,
            ExplainOperator {
                id: 3,
                category: "selection".to_string(),
                operator: "CountSink".to_string(),
                detail: "count-only aggregation".to_string(),
                alternatives: Vec::new(),
            },
        );
    }

    if let Some(agg) = &spec.aggregate {
        // Check if posting-list count shortcut is eligible:
        // - no filter (ModelScan with no residual)
        // - exactly 1 group key on a single-field indexed field with GroupForm::Value
        // - all measures are CountAll
        let posting_shortcut = matches!(candidates, CandidateStrategy::ModelScan { residual: None })
            && agg.groups.len() == 1
            && matches!(agg.groups[0].form, crate::query::ast::GroupForm::Value)
            && is_single_field_indexed(model, &agg.groups[0].field)
            && agg.measures.iter().all(|m| m.kind == MeasureKind::CountAll);
        return (
            SelectionStrategy::HashAggregate { posting_shortcut },
            ExplainOperator {
                id: 3,
                category: "aggregate".to_string(),
                operator: "HashAggregate".to_string(),
                detail: format!(
                    "groups={} measures={} postingShortcut={posting_shortcut}",
                    agg.groups.len(),
                    agg.measures.len()
                ),
                alternatives: Vec::new(),
            },
        );
    }

    let is_natural_key_order = spec.sort.is_empty()
        || (spec.sort.len() == 1
            && spec.sort[0].field == "_id"
            && spec.sort[0].direction == SortDirection::Asc);

    if is_natural_key_order {
        return (
            SelectionStrategy::KeyOrder,
            ExplainOperator {
                id: 3,
                category: "selection".to_string(),
                operator: "KeyOrder".to_string(),
                detail: "natural primary _id asc order".to_string(),
                alternatives: vec![ExplainAlternative {
                    operator: "CandidateFirstTopK".to_string(),
                    eligible: false,
                    reason: Some("already-in-key-order".to_string()),
                }],
            },
        );
    }

    if let Some(limit) = spec.limit {
        // Need `offset + limit + 1` rows so we can accurately compute `has_next`.
        let k = spec.offset.unwrap_or(0).saturating_add(limit).saturating_add(1);
        let rejection = order_first_rejection(spec, model, candidates, scoring);
        let cost = order_first_is_cheaper(candidates, facts, k);
        if rejection.is_none() && cost != Some(false) {
            let primary = &spec.sort[0];
            let top_k_reason = if cost == Some(true) {
                "order-first-cheaper"
            } else {
                "order-first-early-termination"
            };
            return (
                SelectionStrategy::OrderFirst {
                    field: primary.field.clone(),
                    direction: primary.direction,
                },
                ExplainOperator {
                    id: 3,
                    category: "selection".to_string(),
                    operator: "OrderFirst".to_string(),
                    detail: format!(
                        "index={} direction={:?} k={k} sort_fields={}",
                        ordered_index_name(&primary.field),
                        primary.direction,
                        spec.sort.len()
                    ),
                    alternatives: vec![
                        ExplainAlternative {
                            operator: "CandidateFirstTopK".to_string(),
                            eligible: true,
                            reason: Some(top_k_reason.to_string()),
                        },
                        ExplainAlternative {
                            operator: "FullSort".to_string(),
                            eligible: true,
                            reason: Some("order-first-early-termination".to_string()),
                        },
                    ],
                },
            );
        }
        return (
            SelectionStrategy::CandidateFirstTopK { k },
            ExplainOperator {
                id: 3,
                category: "selection".to_string(),
                operator: "CandidateFirstTopK".to_string(),
                detail: format!("heap k={k} sort_fields={}", spec.sort.len()),
                alternatives: vec![
                    match rejection {
                        Some(reason) => ExplainAlternative {
                            operator: "OrderFirst".to_string(),
                            eligible: false,
                            reason: Some(reason.to_string()),
                        },
                        None => ExplainAlternative {
                            operator: "OrderFirst".to_string(),
                            eligible: true,
                            reason: Some("selective-candidates-cheaper".to_string()),
                        },
                    },
                    ExplainAlternative {
                        operator: "FullSort".to_string(),
                        eligible: true,
                        reason: Some("top-k-heap-cheaper".to_string()),
                    },
                ],
            },
        );
    }

    (
        SelectionStrategy::FullSort,
        ExplainOperator {
            id: 3,
            category: "selection".to_string(),
            operator: "FullSort".to_string(),
            detail: format!("sort_fields={}", spec.sort.len()),
            alternatives: vec![ExplainAlternative {
                operator: "CandidateFirstTopK".to_string(),
                eligible: false,
                reason: Some("unbounded-limit".to_string()),
            }],
        },
    )
}

fn set_expr_to_filter(expr: &SetExpr) -> Option<FilterExpr> {
    match expr {
        SetExpr::AllRows => None,
        SetExpr::Empty => Some(FilterExpr::Not {
            clause: Box::new(FilterExpr::All),
        }),
        SetExpr::PrimaryIds(ids) => Some(FilterExpr::In {
            field: "_id".to_string(),
            values: ids.iter().cloned().map(Value::String).collect(),
        }),
        SetExpr::IndexEq { verify, .. }
        | SetExpr::IndexIn { verify, .. }
        | SetExpr::IndexRange { verify, .. }
        | SetExpr::IndexFullText { verify, .. } => Some(verify.clone()),
        SetExpr::Residual(f) => Some(f.clone()),
        SetExpr::Intersect(items) => {
            let clauses: Vec<FilterExpr> = items.iter().filter_map(set_expr_to_filter).collect();
            combine_and(clauses)
        }
        SetExpr::Union(items) => {
            let clauses: Vec<FilterExpr> = items.iter().filter_map(set_expr_to_filter).collect();
            if clauses.is_empty() {
                None
            } else if clauses.len() == 1 {
                clauses.into_iter().next()
            } else {
                Some(FilterExpr::Or { clauses })
            }
        }
        SetExpr::Difference { base, subtract } => {
            let sub_f = set_expr_to_filter(subtract).unwrap_or(FilterExpr::All);
            let neg = FilterExpr::Not {
                clause: Box::new(sub_f),
            };
            match set_expr_to_filter(base) {
                None => Some(neg),
                Some(bf) => Some(FilterExpr::And {
                    clauses: vec![bf, neg],
                }),
            }
        }
    }
}

fn combine_and(mut clauses: Vec<FilterExpr>) -> Option<FilterExpr> {
    match clauses.len() {
        0 => None,
        1 => clauses.pop(),
        _ => Some(FilterExpr::And { clauses }),
    }
}

fn count_text_clauses(expr: &FilterExpr) -> usize {
    match expr {
        FilterExpr::Text { .. } => 1,
        FilterExpr::And { clauses } | FilterExpr::Or { clauses } => {
            clauses.iter().map(count_text_clauses).sum()
        }
        FilterExpr::Not { clause } => count_text_clauses(clause),
        _ => 0,
    }
}
