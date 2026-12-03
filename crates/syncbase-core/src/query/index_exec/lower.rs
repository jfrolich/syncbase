//! Filter lowering for the index executor.
//!
//! A [`FilterExpr`] becomes a tree of set operations over document ids whose
//! leaves read index lists. Every node evaluates to a pair `(sure, maybe)`:
//! `sure` are documents that match, `maybe` documents that might, and no
//! document outside `sure ∪ maybe` matches. A leaf the index answers exactly
//! has an empty `maybe`; a predicate the index cannot answer ([`Node::Residual`])
//! is `(∅, universe)`. Rows are fetched only for the final `maybe`, and
//! checked against the whole filter with [`crate::query::eval_filter_in`],
//! the predicate today's executor uses, so match sets are identical.
//!
//! Exactness per predicate (field `f` of the queried model):
//!
//! | predicate | `indexed` f | other f |
//! | --- | --- | --- |
//! | `eq`, `in` (non-null) | `__ord:f` point keys, exact unless the key is lossy | single-field index: equality key, superset; else residual |
//!
//! An `and` that binds every field of a compound index with `eq` also reads
//! that index's `__ordx:` key as a superset hint when some field is not
//! `indexed`.
//! | `eq null`, `exists` | every `__ord:f` key (complement for `eq null`), exact | residual |
//! | `ne`, `notIn` | complement of `eq` / `in` | as `eq` / `in` |
//! | `range` | `__ord:f` key range, exact except lossy keys equal to a bound | residual |
//! | `prefix` | `__ord:f` key range, exact unless the prefix exceeds the key length | residual |
//! | `text` on a `fullText` field | `__ft:f` token lists, exact | — |
//! | `text` substring (other field or no field) | residual | residual |
//! | `_id` `eq` / `in` | row lookup by key, exact | |
//! | `_id` `range` / `prefix` | residual | |
//!
//! An `__ord:` key is lossy when strings or JSON were truncated to
//! [`ORDERED_KEY_MAX_CHARS`] characters (bytes to 2047): a key payload of
//! exactly that length may stand for several values.

use std::collections::BTreeSet;

use crate::query::ast::FilterExpr;
use crate::query::canonical::{
    encode_compound_ordered_key, encode_ordered_index_key, ordered_prefix_range, prefix_successor, ORDERED_KEY_MAX_CHARS,
};
use crate::schema::{
    compound_ordered_index_name, full_text_index_name, full_text_query_terms, ordered_index_name, ModelSchema,
};
use crate::segment::PostingKey;
use crate::value::Value;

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

/// One `__ord:` bound: the encoded key, whether it is inclusive, and whether
/// a row whose key equals it must be checked (lossy keys).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrdBound {
    pub key: String,
    pub inclusive: bool,
    pub check_lossy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Leaf {
    /// One list. `exact == false`: a superset (equality keys of single-field
    /// and compound indexes, which do not encode the value's type).
    Key { key: PostingKey, exact: bool },
    /// Keys of one `__ord:` index within bounds. `all_maybe`: every posting
    /// is only a candidate (a prefix longer than the key length).
    OrdRange {
        index: String,
        lo: Option<OrdBound>,
        hi: Option<OrdBound>,
        all_maybe: bool,
    },
    /// Primary ids, resolved by row lookups in the segments.
    Ids(BTreeSet<String>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Node {
    All,
    Empty,
    /// Cannot be answered from the index: `(∅, universe)`.
    Residual(String),
    Leaf(usize),
    And(Vec<Node>),
    Or(Vec<Node>),
    Not(Box<Node>),
}

/// The lowered filter.
#[derive(Debug, Clone)]
pub struct Lowered {
    pub root: Node,
    pub leaves: Vec<Leaf>,
    /// `(field, token)` of every scoring term in ascending byte order: tokens
    /// of `text` clauses on `fullText` fields that are not under a `not`.
    pub score_terms: BTreeSet<(String, String)>,
    /// The filter has a `text` clause of any kind (hits then carry a score,
    /// as in today's executor).
    pub has_text: bool,
}

impl Lowered {
    pub fn needs_universe(&self) -> bool {
        fn walk(n: &Node) -> bool {
            match n {
                Node::All | Node::Residual(_) | Node::Not(_) => true,
                Node::Empty | Node::Leaf(_) => false,
                Node::And(c) | Node::Or(c) => c.iter().any(walk),
            }
        }
        walk(&self.root)
    }

    /// One-line description with leaf exactness.
    pub fn describe(&self) -> String {
        self.describe_node(&self.root)
    }

    fn describe_node(&self, n: &Node) -> String {
        match n {
            Node::All => "All".into(),
            Node::Empty => "Empty".into(),
            Node::Residual(why) => format!("Residual({why})"),
            Node::Leaf(i) => match &self.leaves[*i] {
                Leaf::Key { key, exact } => format!(
                    "{}({}={:?})",
                    if *exact { "List" } else { "SupersetList" },
                    key.index_name,
                    key.key_value
                ),
                Leaf::OrdRange {
                    index,
                    lo,
                    hi,
                    all_maybe,
                } => {
                    let lo = lo.as_ref().map_or("-inf".to_string(), |b| {
                        format!("{}{:?}", if b.inclusive { "[" } else { "(" }, b.key)
                    });
                    let hi = hi.as_ref().map_or("+inf".to_string(), |b| {
                        format!("{:?}{}", b.key, if b.inclusive { "]" } else { ")" })
                    });
                    format!(
                        "{}({index} {lo}..{hi})",
                        if *all_maybe { "SupersetRange" } else { "Range" }
                    )
                }
                Leaf::Ids(ids) => format!("RowLookup(ids={})", ids.len()),
            },
            Node::And(c) => format!(
                "And({})",
                c.iter()
                    .map(|x| self.describe_node(x))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Node::Or(c) => format!(
                "Or({})",
                c.iter()
                    .map(|x| self.describe_node(x))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Node::Not(c) => format!("Not({})", self.describe_node(c)),
        }
    }

    /// Residual reasons, in tree order.
    pub fn residuals(&self) -> Vec<String> {
        fn walk(n: &Node, out: &mut Vec<String>) {
            match n {
                Node::Residual(w) => out.push(w.clone()),
                Node::And(c) | Node::Or(c) => c.iter().for_each(|x| walk(x, out)),
                Node::Not(c) => walk(c, out),
                _ => {}
            }
        }
        let mut out = Vec::new();
        walk(&self.root, &mut out);
        out
    }
}

/// Whether an `__ord:` key may stand for more than one value.
pub fn ordered_key_is_lossy(key: &str) -> bool {
    let (tag, payload) = key.split_at(key.len().min(2));
    match tag {
        "s:" | "z:" => payload.chars().nth(ORDERED_KEY_MAX_CHARS - 1).is_some(),
        // Bytes keep 2047 bytes, two hex digits each.
        "x:" => payload.len() >= 2 * ((crate::query::canonical::MAX_INDEXED_VALUE_BYTES - 2) / 2),
        _ => false,
    }
}

fn is_indexed(model: &ModelSchema, field: &str) -> bool {
    model.fields.iter().any(|f| f.name == field && f.indexed)
}

fn is_full_text(model: &ModelSchema, field: &str) -> bool {
    model.fields.iter().any(|f| f.name == field && f.full_text)
}

/// Name of a single-field equality index on `field` that is not an
/// `indexed` field (those use `__ord:`).
fn single_field_index(model: &ModelSchema, field: &str) -> Option<String> {
    model
        .indexes
        .iter()
        .find(|i| i.fields.len() == 1 && i.fields[0] == field && model.stores_equality_list(&i.name))
        .map(|i| i.name.clone())
}

fn has_text_tokens(input: &str) -> bool {
    input
        .split(|c: char| !c.is_alphanumeric())
        .any(|s| !s.is_empty())
}

struct Lowerer<'m> {
    model_name: &'m str,
    model: &'m ModelSchema,
    leaves: Vec<Leaf>,
    score_terms: BTreeSet<(String, String)>,
    has_text: bool,
}

impl Lowerer<'_> {
    fn leaf(&mut self, leaf: Leaf) -> Node {
        if let Some(i) = self.leaves.iter().position(|l| *l == leaf) {
            return Node::Leaf(i);
        }
        self.leaves.push(leaf);
        Node::Leaf(self.leaves.len() - 1)
    }

    fn ord_all(&mut self, field: &str) -> Node {
        self.leaf(Leaf::OrdRange {
            index: ordered_index_name(field),
            lo: None,
            hi: None,
            all_maybe: false,
        })
    }

    fn eq(&mut self, field: &str, value: &Value) -> Node {
        if field == "_id" {
            return match value {
                Value::String(id) => self.leaf(Leaf::Ids([id.clone()].into())),
                _ => Node::Empty,
            };
        }
        if is_indexed(self.model, field) {
            return match encode_ordered_index_key(value) {
                None => Node::Not(Box::new(self.ord_all(field))),
                Some(key) => {
                    let b = OrdBound {
                        key,
                        inclusive: true,
                        check_lossy: true,
                    };
                    self.leaf(Leaf::OrdRange {
                        index: ordered_index_name(field),
                        lo: Some(b.clone()),
                        hi: Some(b),
                        all_maybe: false,
                    })
                }
            };
        }
        if let (Some(index), Some(key)) = (
            single_field_index(self.model, field),
            exact_equality_key(value),
        ) {
            return self.leaf(Leaf::Key {
                key: PostingKey::index(self.model_name, index, key),
                exact: false,
            });
        }
        Node::Residual(format!("{field} is not indexed"))
    }

    fn lower(&mut self, expr: &FilterExpr, negated: bool) -> Node {
        match expr {
            FilterExpr::All => Node::All,
            FilterExpr::Eq { field, value } => self.eq(field, value),
            FilterExpr::Ne { field, value } => Node::Not(Box::new(self.eq(field, value))),
            FilterExpr::In { field, values } => self.is_in(field, values),
            FilterExpr::NotIn { field, values } => Node::Not(Box::new(self.is_in(field, values))),
            FilterExpr::Range {
                field,
                gt,
                gte,
                lt,
                lte,
            } => {
                if !is_indexed(self.model, field) {
                    return Node::Residual(format!("range on unindexed {field}"));
                }
                let bound = |v: Option<&Value>, inclusive: bool| {
                    v.and_then(encode_ordered_index_key).map(|key| OrdBound {
                        key,
                        inclusive,
                        check_lossy: true,
                    })
                };
                let lo = bound(gt.as_ref().or(gte.as_ref()), gte.is_some());
                let hi = bound(lt.as_ref().or(lte.as_ref()), lte.is_some());
                self.leaf(Leaf::OrdRange {
                    index: ordered_index_name(field),
                    lo,
                    hi,
                    all_maybe: false,
                })
            }
            FilterExpr::Exists { field } => {
                if field == "_id" {
                    Node::All
                } else if is_indexed(self.model, field) {
                    self.ord_all(field)
                } else {
                    Node::Residual(format!("exists on unindexed {field}"))
                }
            }
            FilterExpr::Prefix { field, prefix } => {
                if !is_indexed(self.model, field) {
                    return Node::Residual(format!("prefix on unindexed {field}"));
                }
                let (min, max, inclusive_max) = ordered_prefix_range(prefix);
                let truncated = inclusive_max && min == max;
                self.leaf(Leaf::OrdRange {
                    index: ordered_index_name(field),
                    lo: Some(OrdBound {
                        key: min,
                        inclusive: true,
                        check_lossy: false,
                    }),
                    hi: Some(OrdBound {
                        key: max,
                        inclusive: inclusive_max,
                        check_lossy: false,
                    }),
                    all_maybe: truncated,
                })
            }
            FilterExpr::Text { field, query, prefix } => {
                self.has_text = true;
                match field {
                    Some(f) if is_full_text(self.model, f) => {
                        let (tokens, last) = full_text_query_terms(query, *prefix);
                        if tokens.is_empty() && last.is_none() {
                            return Node::All;
                        }
                        let index = full_text_index_name(f);
                        let mut clauses = Vec::with_capacity(tokens.len() + 1);
                        for t in tokens {
                            if !negated {
                                self.score_terms.insert((f.clone(), t.clone()));
                            }
                            let key = PostingKey::index(self.model_name, index.as_str(), t);
                            clauses.push(self.leaf(Leaf::Key { key, exact: true }));
                        }
                        // The word being typed: every word of the field's postings it starts.
                        if let Some(p) = last {
                            let hi = prefix_successor(&p);
                            clauses.push(self.leaf(Leaf::OrdRange {
                                index: index.clone(),
                                lo: Some(OrdBound { key: p, inclusive: true, check_lossy: false }),
                                hi: Some(OrdBound { key: hi, inclusive: false, check_lossy: false }),
                                all_maybe: false,
                            }));
                        }
                        if clauses.len() == 1 {
                            clauses.pop().expect("one clause")
                        } else {
                            Node::And(clauses)
                        }
                    }
                    _ if !has_text_tokens(query) => Node::All,
                    Some(f) => Node::Residual(format!("substring text on {f}")),
                    None => Node::Residual("substring text on every field".into()),
                }
            }
            FilterExpr::And { clauses } => {
                if clauses.is_empty() {
                    return Node::All;
                }
                let mut nodes: Vec<Node> = clauses.iter().map(|c| self.lower(c, negated)).collect();
                nodes.extend(self.compound_hints(clauses));
                Node::And(nodes)
            }
            FilterExpr::Or { clauses } => {
                if clauses.is_empty() {
                    return Node::Empty;
                }
                Node::Or(clauses.iter().map(|c| self.lower(c, negated)).collect())
            }
            FilterExpr::Not { clause } => Node::Not(Box::new(self.lower(clause, true))),
        }
    }

    fn is_in(&mut self, field: &str, values: &[Value]) -> Node {
        if values.is_empty() {
            return Node::Empty;
        }
        if field == "_id" {
            let ids: BTreeSet<String> = values
                .iter()
                .filter_map(|v| match v {
                    Value::String(s) => Some(s.clone()),
                    _ => None,
                })
                .collect();
            return if ids.is_empty() {
                Node::Empty
            } else {
                self.leaf(Leaf::Ids(ids))
            };
        }
        let mut branches: Vec<Node> = values.iter().map(|v| self.eq(field, v)).collect();
        if branches.len() == 1 {
            return branches.pop().expect("one branch");
        }
        if branches.iter().any(|b| matches!(b, Node::Residual(_))) {
            return Node::Residual(format!("{field} is not indexed"));
        }
        Node::Or(branches)
    }

    /// Superset lists of compound indexes fully bound by `eq` clauses of
    /// one `and` (today's compound index fusion). They only narrow `maybe`:
    /// added only when some field of the index is not `indexed`.
    fn compound_hints(&mut self, clauses: &[FilterExpr]) -> Vec<Node> {
        let mut out = Vec::new();
        let indexes = self.model.indexes.clone();
        for idx in indexes.iter().filter(|i| i.fields.len() >= 2) {
            if idx.fields.iter().all(|f| is_indexed(self.model, f)) {
                continue;
            }
            let values: Option<Vec<&Value>> = idx
                .fields
                .iter()
                .map(|f| {
                    clauses.iter().find_map(|c| match c {
                        FilterExpr::Eq { field, value } if field == f && !matches!(value, Value::Null) => Some(value),
                        _ => None,
                    })
                })
                .collect();
            // Every value `values_equal` to one of these has the same compound key (numbers
            // share one encoding, truncation is the same), so the list is a superset.
            if let Some(key) = values.and_then(|v| encode_compound_ordered_key(&v)) {
                let key = PostingKey::index(self.model_name, compound_ordered_index_name(&idx.name), key);
                out.push(self.leaf(Leaf::Key { key, exact: false }));
            }
        }
        out
    }
}

/// Lower a raw list scan: one exact list or key range of `scan.index`.
pub fn lower_scan(model_name: &str, scan: &super::ScanSpec) -> Lowered {
    let leaf = if scan.is_point() {
        Leaf::Key {
            key: PostingKey::index(model_name, scan.index.as_str(), scan.lo.as_ref().expect("point").0.as_str()),
            exact: true,
        }
    } else {
        let bound = |b: &Option<(String, bool)>| {
            b.as_ref().map(|(key, inclusive)| OrdBound {
                key: key.clone(),
                inclusive: *inclusive,
                check_lossy: false,
            })
        };
        Leaf::OrdRange {
            index: scan.index.clone(),
            lo: bound(&scan.lo),
            hi: bound(&scan.hi),
            all_maybe: false,
        }
    };
    Lowered {
        root: Node::Leaf(0),
        leaves: vec![leaf],
        score_terms: BTreeSet::new(),
        has_text: false,
    }
}

/// Lower `filter` (`None` matches every row) for `model`.
pub fn lower(model_name: &str, model: &ModelSchema, filter: Option<&FilterExpr>) -> Lowered {
    let mut l = Lowerer {
        model_name,
        model,
        leaves: Vec::new(),
        score_terms: BTreeSet::new(),
        has_text: false,
    };
    let root = match filter {
        None => Node::All,
        Some(f) => l.lower(f, false),
    };
    Lowered {
        root,
        leaves: l.leaves,
        score_terms: l.score_terms,
        has_text: l.has_text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::canonical::encode_ordered_index_key;

    #[test]
    fn lossy_keys_are_the_truncated_ones() {
        let short = encode_ordered_index_key(&Value::String("abc".into())).unwrap();
        assert!(!ordered_key_is_lossy(&short));
        let exact = "x".repeat(ORDERED_KEY_MAX_CHARS - 1);
        assert!(!ordered_key_is_lossy(
            &encode_ordered_index_key(&Value::String(exact)).unwrap()
        ));
        let at = "x".repeat(ORDERED_KEY_MAX_CHARS);
        assert!(ordered_key_is_lossy(
            &encode_ordered_index_key(&Value::String(at)).unwrap()
        ));
        let long = "é".repeat(ORDERED_KEY_MAX_CHARS + 3);
        assert!(ordered_key_is_lossy(
            &encode_ordered_index_key(&Value::String(long)).unwrap()
        ));
        let bytes = vec![7u8; 5000];
        assert!(ordered_key_is_lossy(
            &encode_ordered_index_key(&Value::Bytes(bytes)).unwrap()
        ));
        assert!(!ordered_key_is_lossy(
            &encode_ordered_index_key(&Value::Bytes(vec![1, 2])).unwrap()
        ));
        assert!(!ordered_key_is_lossy(
            &encode_ordered_index_key(&Value::I64(5)).unwrap()
        ));
    }
}
