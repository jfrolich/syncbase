//! Declarative, cost-planned query & aggregation engine for `syncbase-core`.
//!
//! Inspired by Linear's `@linear/postindex` architecture and tailored to
//! Syncbase's uniform LSM `ReadView` (`SBSEG001 segments -> confirmed MemLayer ->
//! optimistic / named fork MemLayer(s)`):
//!
//! - [`ast`] — Declarative JSON-serializable query, filter, sort, cursor, and
//!   aggregate specifications with strict [`QueryLimits`] guardrails.
//! - [`canonical`] — Order-preserving canonical value encoding (`s:`, `b:`, `i:`, `f:`),
//!   cross-numeric semantic ordering, and ISO-8601 UTC `dateTrunc` bucketing.
//! - [`docset`] — Roaring-style hybrid 16-bit container `DocSet` (`Array` ≤ 4096,
//!   `Bitmap` 1024×u64, `Run`).
//! - [`planner`] — Set-algebra IR, deterministic work-bounded fixed-point rewrites
//!   (including compound index fusion), staged conjunction planning, Top-K / KeyOrder
//!   result selection, and structured [`ExplainReport`].
//! - [`exec`] — End-to-end query execution, BM25 text scoring, keyset pagination,
//!   and grouped rollups (`groupBy`, `unnest`, `dateTrunc`, `having`, `orderBy`)
//!   over any [`ReadView`](crate::layer::ReadView).

pub mod ast;
pub mod canonical;
pub mod docset;
pub mod exec;
pub mod planner;

#[cfg(test)]
mod tests;

pub use ast::{
    AggregateSpec, FilterExpr, GroupForm, GroupKey, MeasureKind, MeasureSpec, NullsOrder,
    QueryCursor, QueryLimits, QuerySpec, SortDirection, SortField, TimeBucket,
};
pub use canonical::{
    compare_values, date_trunc_utc_ms, encode_canonical_value, encode_ordered_f64,
    encode_ordered_i64, format_iso8601_utc_ms, parse_iso8601_utc_ms, values_equal,
    MAX_INDEXED_VALUE_BYTES,
};
pub use docset::{Container, DocSet, ARRAY_CONTAINER_LIMIT, BITMAP_WORDS, CONTAINER_BITS};
pub use exec::{
    eval_filter, execute_aggregate, execute_count, execute_query, explain_query,
    query_binding_hash, AggregateResult, AggregateRow, QueryHit, QueryResult,
};
pub use planner::{
    describe_physical_plan, plan_query, CandidateStrategy, ExecutionStats, ExplainAlternative,
    ExplainOperator, ExplainReport, IndexProbe, PhysicalPlan, PlannerOutcome, PlannerStats,
    RewriteStep, ScoringStrategy, SelectionStrategy, SetExpr,
};
