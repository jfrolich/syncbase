//! Declarative queries and aggregation for `syncbase-core`.
//!
//! - [`ast`] — JSON-serializable query, filter, sort, cursor and aggregate
//!   specifications with strict [`QueryLimits`] guardrails.
//! - [`canonical`] — order-preserving value encodings (`__ord:` keys),
//!   cross-numeric ordering, and ISO-8601 UTC `dateTrunc` bucketing.
//! - [`bloom`] — the key Bloom filter of segment footers.
//! - [`docset`] — Roaring-style 32-bit document sets.
//! - [`exec`] — row predicates (`eval_filter_in`), sort tuples, keyset
//!   cursors, hit projection and grouped rollups (`groupBy`, `unnest`,
//!   `dateTrunc`, `having`, `orderBy`).
//! - [`index_exec`] — the executor every query of every engine runs on
//!   (RFC 0003 section 9): index files, row segments and in-memory layers.

pub mod ast;
pub mod bloom;
pub mod canonical;
pub mod docset;
pub mod exec;
pub mod index_exec;

#[cfg(test)]
mod tests;

pub use ast::{
    AggregateSpec, FilterExpr, GroupForm, GroupKey, MeasureKind, MeasureSpec, NullsOrder,
    QueryCursor, QueryLimits, QuerySpec, SortDirection, SortField, TimeBucket,
};
pub use bloom::{KeyBloomFilter, FILTER_BITS_PER_KEY};
pub use canonical::{
    compare_values, date_trunc_utc_ms, encode_canonical_value, encode_ordered_f64,
    encode_ordered_i64, encode_ordered_index_key, encode_ordered_number, format_iso8601_utc_ms,
    ordered_prefix_range, parse_iso8601_utc_ms, values_equal, MAX_INDEXED_VALUE_BYTES,
    ORDERED_KEY_MAX_CHARS,
};
pub use docset::{Container, DocSet, ARRAY_CONTAINER_LIMIT, BITMAP_WORDS, CONTAINER_BITS};
pub use exec::{
    eval_filter, eval_filter_in, query_binding_hash, AggregateResult, AggregateRow, QueryHit,
    QueryResult,
};
