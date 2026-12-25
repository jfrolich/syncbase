//! Live queries of an engine host (RFC 0004 section 6): the subscription
//! table of every connected tab, the footprint test that decides which
//! subscriptions a change can affect, and the `update` frames with row fills.
//!
//! A [`LiveTable`] sits next to one [`SyncbaseEngine`]. Every engine write
//! goes through it ([`LiveTable::apply_local`], [`LiveTable::apply_server_batch`],
//! ...): before the write it reads the rows the write can change in every
//! view a subscription reads (the *probe*), after it the same rows again, and
//! for each changed row it marks the subscriptions whose result can differ.
//! [`LiveTable::take_update`] re-runs the marked subscriptions of one tab (once
//! per host turn, however many writes marked them) and encodes what the tab
//! does not hold yet.
//!
//! # The footprint test
//!
//! For a changed row with version `old` before and `new` after the write, in
//! the subscription's view, `mo` / `mn` say whether each version matches the
//! subscription (live, allowed by its sync filter, and `eval_filter_in`, the
//! executor's own row check, so the test cannot disagree with the executor):
//!
//! - point reads: re-run when the row's liveness changed (row contents are
//!   row fills, not result changes);
//! - counts: re-run when `mo != mn`;
//! - aggregates: re-run when `mo || mn`;
//! - hits: re-run when `mo != mn`; when both match, re-run when the row is
//!   not in the last result of an unlimited query (cannot happen unless the
//!   last result is stale) or its sort tuple changed; a row in the result
//!   whose sort tuple is unchanged costs only its row fill. A query that
//!   scores full text (a `text` clause on a `fullText` field) also re-runs
//!   when the row's liveness or any of its full-text fields changed, since
//!   BM25 statistics of the view (and with them every hit's score) changed.
//!
//! A row whose old version was not probed (a write touched a row nobody
//! predicted, such as a command re-expanded on a rebase) re-runs every
//! subscription of its model in that view. Writes that replace many rows at
//! once (more than [`MAX_PROBED_KEYS`], a rebootstrap, a migration, a
//! segment import, a purge) re-run every subscription of the models involved.
//!
//! Candidates come from an index, so a change never visits every
//! subscription: a subscription whose filter has a top-level equality
//! (`field = value`, also `_id`) is filed under that value and is only a
//! candidate for rows whose old or new version holds it; the others are
//! candidates for every row of their model.
//!
//! # Frames
//!
//! An update frame is a `u32` length and the JSON [`UpdateHeader`], then the
//! row section: a `u32` row count `n`, `n` `u32` offsets (from the start of
//! the row data that follows) so a tab can decode one row alone, and the
//! rows, each a `RowKey` and a `RowState` in the row codec. Rows are grouped
//! by view (`UpdateHeader::row_views`, in order).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::codec::BinWriter;
use crate::engine::{JobStep, StepBudget, SyncbaseEngine, TailView};
use crate::error::{Error, Result};
use crate::mutation::{LocalWrite, PendingMutation};
use crate::protocol::{AffectedRow, RejectedEvent, ServerBatch, SyncFilter};
use crate::query::ast::{FilterExpr, QueryCursor, QuerySpec};
use crate::query::exec::{
    allows_sync_filter, compare_sort_tuples, eval_filter_in, extract_sort_values,
    query_binding_hash, AggregateResult,
};
use crate::schema::SchemaDescriptor;
use crate::storage::{ObjectStore, WalStore};
use crate::value::{FieldEntry, FieldValue, RowKey, RowState, Value};

pub type TabId = u32;
pub type SubId = u32;

/// A write predicting more rows than this re-runs every subscription of the
/// models involved instead of probing each row.
pub const MAX_PROBED_KEYS: usize = 4096;

/// Default bound on the rows a tab is tracked as holding (see
/// [`LiveTable::set_max_held_rows`]).
pub const DEFAULT_MAX_HELD_ROWS: usize = 20_000;

/// Client event ids remembered after their write was applied, so a re-sent
/// `mutate` (leader change) is answered without applying it twice.
const APPLIED_IDS_KEPT: usize = 16_384;

/// The read view of a subscription.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LiveView {
    /// The default optimistic view (`SyncbaseEngine::view`).
    Optimistic,
    /// Segments and the confirmed memtable.
    Confirmed,
    /// A named overlay.
    Overlay(String),
}

impl LiveView {
    fn tail(&self) -> TailView<'_> {
        match self {
            LiveView::Optimistic => TailView::Optimistic,
            LiveView::Confirmed => TailView::Confirmed,
            LiveView::Overlay(n) => TailView::Overlay(n),
        }
    }

    fn name(&self) -> Option<String> {
        match self {
            LiveView::Optimistic => None,
            LiveView::Confirmed => Some("__confirmed".into()),
            LiveView::Overlay(n) => Some(n.clone()),
        }
    }
}

/// What a subscription returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubMode {
    /// Ids, and the rows the tab does not hold at their version.
    Rows,
    /// Ids only.
    Ids,
    Count,
    Aggregate,
    /// Point reads of `ids` (live rows among them).
    Get,
}

/// `subscribe` (RFC 0004 section 6.1).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscribeRequest {
    pub sub_id: SubId,
    pub spec: QuerySpec,
    pub mode: SubMode,
    /// A named overlay to read; the default optimistic view without one.
    #[serde(default)]
    pub overlay: Option<String>,
    /// Read the confirmed view (no optimistic writes).
    #[serde(default)]
    pub confirmed: bool,
    /// Ids of a `get` subscription.
    #[serde(default)]
    pub ids: Vec<String>,
    #[serde(default)]
    pub sync_filter: Option<SyncFilter>,
    /// The tab shows a result for it already, from the host before this one: the rows it names.
    #[serde(default)]
    pub shown: Option<Vec<String>>,
}

impl SubscribeRequest {
    /// The view the subscription reads.
    pub fn view(&self) -> LiveView {
        match (&self.overlay, self.confirmed) {
            (Some(n), _) => LiveView::Overlay(n.clone()),
            (None, true) => LiveView::Confirmed,
            (None, false) => LiveView::Optimistic,
        }
    }
}

/// A subscription's result as the tab receives it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubResult {
    pub sub_id: SubId,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<usize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_next: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<QueryCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scores: Option<Vec<Option<f64>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregate: Option<AggregateResult>,
    /// The query failed (an overlay that no longer exists, an invalid spec).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl SubResult {
    /// Whether `other` is the same result. Two `NaN`s count as equal, which
    /// `==` does not say: a result that holds one would be sent on every
    /// re-run.
    fn same_as(&self, other: &Self) -> bool {
        self == other || {
            let (a, b) = (self.without_nan(), other.without_nan());
            !a.1.is_empty() && a == b
        }
    }

    /// The result with 0 for each `NaN` of its cursor and columns, and which
    /// of them those were. A copy only when there is one.
    fn without_nan(&self) -> (Option<Self>, Vec<usize>) {
        let is_nan = |v: &Value| matches!(v, Value::F64(f) if f.is_nan());
        let sort_values = self.next_cursor.iter().flat_map(|c| &c.sort_values);
        let columns = self.aggregate.iter().flat_map(|a| &a.groups).flat_map(|g| g.columns.values());
        let at: Vec<usize> =
            sort_values.chain(columns).enumerate().filter(|(_, v)| is_nan(v)).map(|(i, _)| i).collect();
        let copy = (!at.is_empty()).then(|| {
            let mut r = self.clone();
            let sort_values = r.next_cursor.iter_mut().flat_map(|c| &mut c.sort_values);
            let columns = r.aggregate.iter_mut().flat_map(|a| &mut a.groups).flat_map(|g| g.columns.values_mut());
            sort_values.chain(columns).filter(|v| is_nan(v)).for_each(|v| *v = Value::F64(0.0));
            r
        });
        (copy, at)
    }
}

/// A write of a tab that will not be applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveReject {
    pub local_seq: u64,
    pub client_event_id: String,
    pub error: String,
}

/// Rows of one view in the row section.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowViewRange {
    /// `None` for the default view; an overlay name; `"__confirmed"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<String>,
    pub count: u32,
}

/// A row the tab must drop (deleted, evicted, or no longer tracked).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemovedRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<String>,
    pub model: String,
    pub id: String,
}

/// Answer to a one-shot `read`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadAnswer {
    pub req_id: u32,
    pub found: Vec<RowKey>,
}

/// JSON header of an update frame (RFC 0004 section 6.2).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateHeader {
    pub epoch: u64,
    /// Highest `localSeq` of this tab the host has processed: applied (the
    /// rows of this update include it) or rejected (listed in `rejects` of
    /// this or an earlier update).
    pub applied_local_seq: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rejects: Vec<LiveReject>,
    /// `localSeq`s of this tab's writes the server confirmed since the last
    /// update. A tab keeps a write it saw acknowledged until it is confirmed
    /// or rejected, so after a leader change it can send it to the new host.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub confirmed: Vec<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub results: Vec<SubResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<RemovedRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reads: Vec<ReadAnswer>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_views: Vec<RowViewRange>,
    /// Rows whose CRDT fields come as deltas against the version the tab
    /// holds (RFC 0004 section 8.6).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crdt_deltas: Vec<CrdtDelta>,
}

/// A row of the row section whose listed CRDT fields are deltas: the field
/// in the frame keeps `checkpoint_covered_seq` but has an empty checkpoint
/// and only the updates the tab does not hold. The tab's field is its held
/// field's checkpoint and its held updates without those at `drop`, merged
/// with the frame's updates in `(seq, bytes)` order (the order the engine
/// keeps). Other fields of the row are whole.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CrdtDelta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<String>,
    pub model: String,
    pub id: String,
    pub fields: Vec<CrdtFieldDelta>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CrdtFieldDelta {
    pub field: String,
    /// Indexes of held updates the field no longer has (a local update the
    /// server confirmed under its own seq, a compaction of the updates list).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub drop: Vec<u32>,
}

/// A CRDT field as a tab holds it: hashes of its checkpoint and updates.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HeldCrdt {
    checkpoint: u64,
    covered: u64,
    updates: Vec<(u64, u64)>,
}

fn bytes_hash(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100000001b3);
    }
    h ^ (bytes.len() as u64).rotate_left(32)
}

fn has_crdt(row: &RowState) -> bool {
    row.fields
        .values()
        .any(|f| matches!(f.value, FieldValue::Crdt(_)))
}

fn crdt_fingerprint(row: &RowState) -> Vec<(String, HeldCrdt)> {
    row.fields
        .iter()
        .filter_map(|(name, f)| match &f.value {
            FieldValue::Crdt(c) => Some((
                name.clone(),
                HeldCrdt {
                    checkpoint: bytes_hash(&c.checkpoint),
                    covered: c.checkpoint_covered_seq,
                    updates: c.updates.iter().map(|(s, b)| (*s, bytes_hash(b))).collect(),
                },
            )),
            FieldValue::Scalar(_) => None,
        })
        .collect()
}

/// Turn the CRDT fields of `row` the tab holds a base of into deltas (see
/// [`CrdtDelta`]); `new` is the fingerprint of `row`. A field whose
/// checkpoint changed, or whose updates are not in `(seq, bytes)` order,
/// goes whole.
fn crdt_delta(
    old: &[(String, HeldCrdt)],
    new: &[(String, HeldCrdt)],
    row: &mut RowState,
) -> Vec<CrdtFieldDelta> {
    let mut out = Vec::new();
    for (name, n) in new {
        let Some((_, o)) = old.iter().find(|(f, _)| f == name) else {
            continue;
        };
        if o.checkpoint != n.checkpoint || o.covered != n.covered {
            continue;
        }
        let Some(FieldEntry {
            value: FieldValue::Crdt(c),
            ..
        }) = row.fields.get_mut(name)
        else {
            continue;
        };
        if !c.updates.windows(2).all(|w| w[0] < w[1]) {
            continue;
        }
        let have: HashSet<(u64, u64)> = o.updates.iter().copied().collect();
        let now: HashSet<(u64, u64)> = n.updates.iter().copied().collect();
        let drop: Vec<u32> = o
            .updates
            .iter()
            .enumerate()
            .filter(|(_, u)| !now.contains(u))
            .map(|(i, _)| i as u32)
            .collect();
        let updates = std::mem::take(&mut c.updates);
        c.updates = updates
            .into_iter()
            .zip(n.updates.iter())
            .filter(|(_, h)| !have.contains(h))
            .map(|(u, _)| u)
            .collect();
        c.checkpoint = Vec::new();
        out.push(CrdtFieldDelta {
            field: name.clone(),
            drop,
        });
    }
    out
}

/// Counters of the footprint test (benchmarks and tests).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveStats {
    /// Writes observed that changed at least one subscribed view.
    pub changes: u64,
    /// Subscriptions live at those writes, summed.
    pub subs_at_changes: u64,
    /// Subscriptions those writes marked for a re-run, summed.
    pub marked: u64,
    /// Queries run by `take_update` (re-runs, coalesced per turn).
    pub reruns: u64,
    /// Re-runs whose result differed from the last one sent.
    pub changed_results: u64,
    /// Writes that fell back to re-running every subscription of a model.
    pub fallbacks: u64,
}

/// Rows a write may change, predicted before it runs.
#[derive(Debug, Clone)]
pub enum Keys {
    Known(BTreeSet<RowKey>),
    /// Every row of these models.
    Models(BTreeSet<String>),
    /// Every row.
    All,
}

impl Keys {
    fn known(keys: impl IntoIterator<Item = RowKey>) -> Self {
        let set: BTreeSet<RowKey> = keys.into_iter().collect();
        if set.len() > MAX_PROBED_KEYS {
            Keys::Models(set.into_iter().map(|k| k.model).collect())
        } else {
            Keys::Known(set)
        }
    }
}

/// Canonical form of a value for the equality index: equal under
/// `values_equal` exactly when equal here (numbers across `I64`/`F64`).
fn canon(v: &Value) -> Option<String> {
    Some(match v {
        Value::Null => "z".into(),
        Value::Bool(b) => format!("b{b}"),
        Value::I64(i) => format!("n{i}"),
        Value::F64(f) => {
            if f.is_nan() {
                return None;
            }
            if f.fract() == 0.0 && *f >= -9.2e18 && *f <= 9.2e18 {
                format!("n{}", *f as i64)
            } else {
                format!("f{}", f.to_bits())
            }
        }
        Value::String(s) => format!("s{s}"),
        Value::Bytes(b) => format!("x{b:?}"),
        Value::Json(j) => format!("j{j}"),
    })
}

fn field_value(row: &RowState, id: &str, field: &str) -> Value {
    if field == "_id" {
        return Value::String(id.to_string());
    }
    row.scalar_field(field).cloned().unwrap_or(Value::Null)
}

/// The equality a subscription is filed under: a top-level `eq` clause.
fn equality_key(filter: Option<&FilterExpr>) -> Option<(String, String)> {
    let eq = |e: &FilterExpr| match e {
        FilterExpr::Eq { field, value } => canon(value).map(|c| (field.clone(), c)),
        _ => None,
    };
    match filter? {
        FilterExpr::And { clauses } => clauses.iter().find_map(eq),
        e => eq(e),
    }
}

fn scores_full_text(filter: Option<&FilterExpr>, schema: &SchemaDescriptor, model: &str) -> bool {
    fn walk(e: &FilterExpr, ft: &dyn Fn(&str) -> bool) -> bool {
        match e {
            FilterExpr::Text { field: Some(f), .. } => ft(f),
            FilterExpr::And { clauses } | FilterExpr::Or { clauses } => {
                clauses.iter().any(|c| walk(c, ft))
            }
            FilterExpr::Not { clause } => walk(clause, ft),
            _ => false,
        }
    }
    let Some(m) = schema.get_model(model) else {
        return false;
    };
    let ft = |f: &str| m.fields.iter().any(|x| x.name == f && x.full_text);
    filter.is_some_and(|e| walk(e, &ft))
}

/// Where a subscription's result comes from (RFC 0004 section 6.8).
#[derive(Debug, Clone, PartialEq)]
enum Remote {
    /// The engine runs it.
    Local,
    /// The engine runs it over the rows the replica holds, which are a part
    /// of the rows it reads, until the server's first answer (a query of a
    /// partial model that names no slice): the rows it finds show at once.
    /// An empty first result is not sent: the replica may only lack the
    /// rows, so the tab keeps waiting for the server.
    LocalFirst,
    /// Its rows are not local yet: no answer until the server's or the
    /// engine's (the host holds it).
    Waiting,
    /// The server's answer, shown until the rows are local; its rows are
    /// the tab's remote bases.
    Answered(Box<SubResult>),
    /// The replica holds a part of the rows the query reads, among them the
    /// rows of the server's answer (the host hydrated them): the engine runs
    /// the query over what it holds, so the tab's own writes move rows at
    /// once. What a part of the rows cannot tell is the server's (the
    /// facts): a count, an aggregate, a total, and where the rows it did not
    /// send follow (`next_cursor`: the replica may hold rows after it, from
    /// other answers, with rows it lacks in between; they are not shown).
    Window(Box<SubResult>),
}

struct Sub {
    req: SubscribeRequest,
    view: LiveView,
    key: Option<(String, String)>,
    scored: bool,
    last: Option<SubResult>,
    /// Ids of `last` (hits and point reads).
    members: HashSet<String>,
    dirty: bool,
    remote: Remote,
    /// A window's count and total (see [`Remote::Window`]): matching rows the
    /// engine saw enter, less those it saw leave, since the server counted.
    window_adj: i64,
    /// The host asks the server for a newer answer ([`LiveTable::asked`]).
    asked: bool,
    /// The server's events put a matching row in a window that the replica did not hold: only the
    /// next answer tells whether the total has it.
    uncounted: bool,
    /// The tab keeps the result it shows (`members` names its rows) until something at least as
    /// new comes: an answer, [`LiveTable::go_local`], or a local write that changes the result.
    keep: bool,
    /// Rows left with a sync group the user lost, or with a clear: it runs with the next update,
    /// however short, and only then goes on keeping its result.
    lost: bool,
}

impl Sub {
    /// The tab keeps an earlier result: its rows stay, and the engine does not run it.
    fn holds(&self) -> bool {
        (self.keep || self.remote == Remote::Waiting) && !(self.lost && self.shows())
    }

    /// Whether the tab shows an earlier result, from this host or the one before it.
    fn shows(&self) -> bool {
        self.keep || self.last.is_some() || self.req.shown.is_some()
    }

    /// Whether the server is asked for something `result` misses: rows that follow a page some
    /// rows left, or the total with a row that entered.
    fn is_short(&self, result: &SubResult) -> bool {
        let Remote::Window(facts) = &self.remote else {
            return false;
        };
        !self.lost && self.asked && self.last.as_ref().is_some_and(|last| self.uncounted || facts.has_next && result.ids.len() < last.ids.len())
    }

    /// A window whose count or total the engine keeps current between the
    /// server's answers.
    fn counts_window(&self) -> bool {
        matches!(self.remote, Remote::Window(_))
            && (self.req.mode == SubMode::Count || self.req.spec.include_total)
    }

    fn model(&self) -> &str {
        &self.req.spec.model
    }

    fn matches(&self, id: &str, row: Option<&RowState>, schema: &SchemaDescriptor) -> bool {
        let Some(row) = row else { return false };
        if row.is_deleted() || !allows_sync_filter(row, self.req.sync_filter.as_ref()) {
            return false;
        }
        match self.req.mode {
            SubMode::Get => self.req.ids.iter().any(|i| i == id),
            _ => match &self.req.spec.filter {
                None => true,
                Some(f) => eval_filter_in(f, id, row, schema.get_model(self.model())),
            },
        }
    }

    /// The footprint test: can the change of row `id` from `old` to `new`
    /// (in this subscription's view) change its result? `old` is `None`
    /// when unknown.
    fn affected(
        &self,
        id: &str,
        old: Option<Option<&RowState>>,
        new: Option<&RowState>,
        schema: &SchemaDescriptor,
    ) -> bool {
        let Some(old) = old else { return true };
        let mo = self.matches(id, old, schema);
        let mn = self.matches(id, new, schema);
        if self.req.spec.distinct_by.as_ref().is_some_and(|field| {
            old.and_then(|r| r.scalar_field(field)) != new.and_then(|r| r.scalar_field(field))
        }) {
            return true;
        }
        match self.req.mode {
            SubMode::Get | SubMode::Count => mo != mn,
            SubMode::Aggregate => mo || mn,
            SubMode::Rows | SubMode::Ids => {
                if self.scored && text_changed(old, new, schema, self.model()) {
                    return true;
                }
                if !mo && !mn {
                    return false;
                }
                if mo != mn {
                    return true;
                }
                let limited = self.req.spec.limit.is_some();
                if !self.members.contains(id) && !limited && self.req.spec.after.is_none() {
                    return true;
                }
                let sort = &self.req.spec.sort;
                if sort.is_empty() {
                    return false;
                }
                let (o, n) = (old.expect("matched"), new.expect("matched"));
                let ov = extract_sort_values(sort, id, o, None);
                let nv = extract_sort_values(sort, id, n, None);
                !compare_sort_tuples(&ov, id, &nv, id, sort).is_eq()
            }
        }
    }
}

/// Whether the row's liveness or any full-text field of the model changed.
fn text_changed(
    old: Option<&RowState>,
    new: Option<&RowState>,
    schema: &SchemaDescriptor,
    model: &str,
) -> bool {
    let o = old.filter(|r| !r.is_deleted());
    let n = new.filter(|r| !r.is_deleted());
    if o.is_some() != n.is_some() {
        return true;
    }
    let (Some(o), Some(n)) = (o, n) else {
        return false;
    };
    if o.sync_groups != n.sync_groups {
        return true;
    }
    let Some(m) = schema.get_model(model) else {
        return true;
    };
    m.fields
        .iter()
        .filter(|f| f.full_text)
        .any(|f| o.scalar_field(&f.name) != n.scalar_field(&f.name))
}

/// Version of a row as a tab holds it: a hash of its encoding. `scratch`
/// keeps its allocation between rows; the hash takes eight bytes a step
/// (only equality matters: versions are compared within one host's run).
fn row_version(row: &RowState, scratch: &mut BinWriter) -> u64 {
    scratch.clear();
    row.encode(scratch);
    let bytes = scratch.as_slice();
    let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ bytes.len() as u64;
    let mut words = bytes.chunks_exact(8);
    for w in &mut words {
        let x = u64::from_le_bytes(w.try_into().expect("eight bytes"));
        h = (h ^ x).wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(29);
    }
    for b in words.remainder() {
        h = (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^ (h >> 31)
}

#[derive(Default)]
struct Tab {
    subs: BTreeMap<SubId, Sub>,
    /// Version of every row the tab holds, per view.
    held: HashMap<(LiveView, RowKey), u64>,
    /// Order rows entered `held` (oldest first), for the bound.
    held_order: VecDeque<(LiveView, RowKey)>,
    /// Held rows a write changed since the last update.
    touched: BTreeSet<(LiveView, RowKey)>,
    /// CRDT fields of held rows, as last sent (the base of deltas).
    crdt_held: HashMap<(LiveView, RowKey), Vec<(String, HeldCrdt)>>,
    applied_local_seq: u64,
    sent_local_seq: u64,
    rejects: Vec<LiveReject>,
    confirmed: Vec<u64>,
    reads: Vec<(u32, LiveView, Vec<RowKey>)>,
    /// Where a partial update stopped: the next one re-runs dirty
    /// subscriptions after this one first, so none starves.
    resume_after: Option<SubId>,
    /// The last budgeted update sent fresh results and left a backlog of
    /// held rows for the next one (which then works on them first).
    deferred_touched: bool,
    /// Rows of remote answers (RFC 0004 section 6.8) as the server sent
    /// them: a held row with a base here is that base merged with what the
    /// engine holds of it, under the view's pending writes
    /// ([`SyncbaseEngine::row_over_base`]), not the engine's row (which may
    /// be partial, or missing).
    remote_rows: HashMap<(LiveView, RowKey), RowState>,
}

impl Tab {
    /// `sub` runs with the next update. The rows it kept in the tab, if it kept any, are checked
    /// again with it. One that waits for rows that left the replica runs on what is there; one the
    /// tab shows no result of goes on waiting.
    fn run_again(&mut self, sub: SubId) {
        let Some(mut s) = self.subs.remove(&sub) else {
            return;
        };
        s.dirty = true;
        let waits = s.remote == Remote::Waiting && s.shows();
        if waits {
            s.remote = Remote::LocalFirst;
        }
        if std::mem::take(&mut s.keep) || waits {
            self.recheck_members(&s);
        }
        self.subs.insert(sub, s);
    }

    /// [`Self::run_again`] of the subscriptions `of` that keep a result.
    fn run_kept(&mut self, of: impl Fn(&Sub) -> bool) {
        let kept: Vec<SubId> = self.subs.iter().filter(|(_, s)| s.holds() && of(s)).map(|(id, _)| *id).collect();
        kept.into_iter().for_each(|id| self.run_again(id));
    }

    /// The rows a held subscription kept in the tab (its last result's) are
    /// checked again with the next update: it no longer waits.
    fn recheck_members(&mut self, s: &Sub) {
        for id in &s.members {
            let k = (s.view.clone(), RowKey::new(s.model(), id.as_str()));
            if self.held.contains_key(&k) {
                self.touched.insert(k);
            }
        }
    }

    /// Drop remote bases no remote answer names any more; their held rows
    /// are checked again against the engine with the next update.
    fn prune_remote(&mut self) {
        if self.remote_rows.is_empty() {
            return;
        }
        let mut named: HashSet<(LiveView, RowKey)> = HashSet::new();
        for s in self.subs.values() {
            if let Remote::Answered(r) = &s.remote {
                for id in &r.ids {
                    named.insert((s.view.clone(), RowKey::new(s.model(), id.as_str())));
                }
            }
        }
        let gone: Vec<_> = self
            .remote_rows
            .keys()
            .filter(|k| !named.contains(*k))
            .cloned()
            .collect();
        for k in gone {
            self.remote_rows.remove(&k);
            if self.held.contains_key(&k) {
                self.touched.insert(k);
            }
        }
    }
}

/// What a write observed by the table is, for the counts of windows (see
/// [`Remote::Window`]), which are the server's number plus what the engine
/// saw change since.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    /// A tab's write: a row it makes match, or no longer match, counts.
    Local,
    /// The server's events: they count for the rows the replica held. A row
    /// it did not hold (or held incomplete) is not counted: a put may be of a
    /// row the server had already, in its number or not. The host asks the
    /// server again after such a batch, and its answer has the row.
    Server,
    /// Which rows the replica holds changed (a hydration, an eviction):
    /// nothing counts.
    Held,
}

/// Old versions of predicted rows, per view, read before a write.
pub struct Probe {
    keys: Keys,
    old: HashMap<(LiveView, RowKey), Option<RowState>>,
    views: Vec<LiveView>,
}

/// The subscription table of one engine host.
pub struct LiveTable {
    tabs: BTreeMap<TabId, Tab>,
    epoch: u64,
    max_held_rows: usize,
    /// Held rows a budgeted update re-checks between clock checks.
    touched_chunk: usize,
    /// Origin of every write a tab sent that the server has not settled:
    /// client event id to tab and local sequence.
    origin: HashMap<String, (TabId, u64)>,
    applied_ids: HashSet<String>,
    applied_order: VecDeque<String>,
    stats: LiveStats,
    /// Rows of subscriptions released lately, newest last (at most
    /// [`RECENT_ROWS`]): a job keeps their blocks warm too, so a view a tab
    /// opens again, or a query it repeats, does not read them cold right after
    /// a flush or an eviction publishes (RFC 0004 section 10.10).
    recent: VecDeque<RowKey>,
    /// Queries of subscriptions released lately, newest last (at most [`RECENT_SPECS`]): a
    /// flush decodes the lists they read from its new index file too (RFC 0004 section 10.13).
    recent_specs: VecDeque<(QuerySpec, Option<SyncFilter>)>,
}

/// Rows of released subscriptions a job keeps warm ([`LiveTable::recent`]).
const RECENT_ROWS: usize = 1024;

/// Queries of released subscriptions a flush keeps warm ([`LiveTable::recent_specs`]).
const RECENT_SPECS: usize = 16;

impl Default for LiveTable {
    fn default() -> Self {
        Self::new()
    }
}

impl LiveTable {
    pub fn new() -> Self {
        Self {
            tabs: BTreeMap::new(),
            epoch: 0,
            max_held_rows: DEFAULT_MAX_HELD_ROWS,
            touched_chunk: 64,
            origin: HashMap::new(),
            applied_ids: HashSet::new(),
            applied_order: VecDeque::new(),
            stats: LiveStats::default(),
            recent: VecDeque::new(),
            recent_specs: VecDeque::new(),
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn stats(&self) -> LiveStats {
        self.stats
    }

    pub fn reset_stats(&mut self) {
        self.stats = LiveStats::default();
    }

    /// Bound the rows a tab is tracked as holding. Past it, rows no live
    /// result of the tab references are dropped (oldest first) and listed in
    /// the next update's `removed`, so the tab drops them too: the host never
    /// believes a tab holds a row it does not, and a row the tab dropped is
    /// sent again when a result references it.
    pub fn set_max_held_rows(&mut self, n: usize) {
        self.max_held_rows = n.max(1);
    }

    /// Held rows a budgeted update ([`Self::take_update_within`]) re-checks
    /// between looks at the clock (default 64).
    pub fn set_touched_chunk(&mut self, n: usize) {
        self.touched_chunk = n.max(1);
    }

    pub fn is_empty(&self) -> bool {
        self.tabs
            .values()
            .all(|t| t.subs.is_empty() && t.held.is_empty())
    }

    pub fn subscription_count(&self) -> usize {
        self.tabs.values().map(|t| t.subs.len()).sum()
    }

    // -- tabs and subscriptions ---------------------------------------------

    /// Connect a tab (a port). A tab id that was connected before starts over.
    pub fn connect(&mut self, tab: TabId) {
        self.tabs.insert(tab, Tab::default());
    }

    /// Forget a tab and everything it subscribed. Its unsettled writes keep
    /// their origin until the server settles them (nobody to tell then).
    pub fn disconnect(&mut self, tab: TabId) {
        self.tabs.remove(&tab);
    }

    pub fn subscribe(
        &mut self,
        tab: TabId,
        req: SubscribeRequest,
        schema: &SchemaDescriptor,
    ) -> Result<()> {
        if schema.get_model(&req.spec.model).is_none() {
            return Err(Error::UnknownModel(req.spec.model.clone()));
        }
        let view = req.view();
        let key = match req.mode {
            SubMode::Get if req.ids.len() == 1 => {
                canon(&Value::String(req.ids[0].clone())).map(|c| ("_id".to_string(), c))
            }
            SubMode::Get => None,
            _ => equality_key(req.spec.filter.as_ref()),
        };
        let scored = matches!(req.mode, SubMode::Rows | SubMode::Ids)
            && scores_full_text(req.spec.filter.as_ref(), schema, &req.spec.model);
        let t = self.tabs.entry(tab).or_default();
        let members = req.shown.iter().flatten().cloned().collect();
        t.subs.insert(
            req.sub_id,
            Sub {
                req,
                view,
                key,
                scored,
                last: None,
                members,
                dirty: true,
                remote: Remote::Local,
                window_adj: 0,
                asked: false,
                uncounted: false,
                keep: false,
                lost: false,
            },
        );
        Ok(())
    }

    pub fn unsubscribe(&mut self, tab: TabId, sub: SubId) {
        if let Some(t) = self.tabs.get_mut(&tab) {
            if let Some(s) = t.subs.remove(&sub) {
                if matches!(s.req.mode, SubMode::Rows | SubMode::Get) {
                    for id in &s.members {
                        if self.recent.len() == RECENT_ROWS {
                            self.recent.pop_front();
                        }
                        self.recent.push_back(RowKey::new(s.model(), id.as_str()));
                    }
                }
                if !matches!(s.req.mode, SubMode::Get | SubMode::Aggregate) && !self.recent_specs.iter().any(|(q, _)| *q == s.req.spec) {
                    if self.recent_specs.len() == RECENT_SPECS {
                        self.recent_specs.pop_front();
                    }
                    self.recent_specs.push_back((s.req.spec.clone(), s.req.sync_filter.clone()));
                }
                if s.holds() {
                    t.recheck_members(&s);
                }
                if s.remote != Remote::Local {
                    t.prune_remote();
                }
            }
        }
    }

    // -- remote answers (RFC 0004 section 6.8) ------------------------------------

    /// The replica holds a part of the rows a subscription reads and the
    /// server has not answered it yet: the engine runs it on that part (see
    /// [`Remote::LocalFirst`]) until [`Self::window_answer`]. Returns
    /// `false` when the subscription is gone or never waits (a point read, a
    /// named overlay).
    pub fn local_first(&mut self, tab: TabId, sub: SubId) -> bool {
        let Some(s) = self.tabs.get_mut(&tab).and_then(|t| t.subs.get_mut(&sub)) else {
            return false;
        };
        if s.req.mode == SubMode::Get || matches!(s.view, LiveView::Overlay(_)) {
            return false;
        }
        if s.remote == Remote::Local {
            s.remote = Remote::LocalFirst;
        }
        true
    }

    /// The rows a subscription reads are not local yet (a slice still
    /// loading, or gone): it gets no answer until [`Self::remote_answer`]
    /// gives it the server's or [`Self::go_local`] lets the engine run it.
    /// A result the tab shows stays, with its rows, until then or until
    /// [`Self::unanswered`], a local write that changes it, or a lost sync
    /// group: then it runs on what the replica has, however short. Only queries
    /// of the default or the confirmed view (no point reads) wait this way;
    /// returns whether this one does.
    pub fn hold_remote(&mut self, tab: TabId, sub: SubId) -> bool {
        let Some(s) = self.tabs.get_mut(&tab).and_then(|t| t.subs.get_mut(&sub)) else {
            return false;
        };
        if s.req.mode == SubMode::Get || matches!(s.view, LiveView::Overlay(_)) {
            return false;
        }
        match s.remote {
            // Its count, its total and where more rows follow stay the server's last.
            Remote::Window(_) => s.keep = true,
            _ => s.remote = Remote::Waiting,
        }
        true
    }

    /// The tab shows a result for the subscription (from the host before this one) that may be
    /// newer than what the engine gives: it keeps that until an answer, [`Self::go_local`], or a
    /// local write that changes the result. Returns `false` when it never waits (a point read, a
    /// named overlay).
    pub fn keep(&mut self, tab: TabId, sub: SubId) -> bool {
        let Some(s) = self.tabs.get_mut(&tab).and_then(|t| t.subs.get_mut(&sub)) else {
            return false;
        };
        if s.req.mode == SubMode::Get || matches!(s.view, LiveView::Overlay(_)) {
            return false;
        }
        s.keep = true;
        true
    }

    /// The host asks the server for the subscription again: its page does not get shorter for a
    /// change of the server's until the answer, or [`Self::unanswered`].
    pub fn asked(&mut self, tab: TabId, sub: SubId) {
        if let Some(s) = self.tabs.get_mut(&tab).and_then(|t| t.subs.get_mut(&sub)) {
            s.asked = true;
        }
    }

    /// The server did not answer the subscription: it shows what the engine gives.
    pub fn unanswered(&mut self, tab: TabId, sub: SubId) {
        let Some(t) = self.tabs.get_mut(&tab) else {
            return;
        };
        let Some(s) = t.subs.get_mut(&sub) else {
            return;
        };
        s.asked = false;
        if s.holds() {
            t.run_again(sub);
        }
    }

    /// The rows of the server's answer are in the replica, which holds only
    /// a part of the rows the subscription reads (a window, RFC 0004 section
    /// 6.8): the engine runs it from now on, and `facts` carries what the
    /// server alone knows (`count`, `aggregate`, `total`, `has_next`), shown
    /// until the next call replaces it. Unlike [`Self::remote_answer`] it is
    /// taken with writes pending: rows and ids are the engine's, with them.
    /// Returns `false` when the subscription is gone or never waits (a point
    /// read, a named overlay).
    ///
    /// The server counted without this view's pending writes: the count and
    /// total start from its number plus what those writes change, and follow
    /// every change the engine sees from then on.
    pub fn window_answer<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &SyncbaseEngine<O, W>,
        tab: TabId,
        sub: SubId,
        mut facts: SubResult,
    ) -> bool {
        let Some(t) = self.tabs.get_mut(&tab) else {
            return false;
        };
        let Some(s) = t.subs.get_mut(&sub) else {
            return false;
        };
        if s.req.mode == SubMode::Get || matches!(s.view, LiveView::Overlay(_)) {
            return false;
        }
        let was_waiting = s.holds();
        facts.sub_id = sub;
        s.remote = Remote::Window(Box::new(facts));
        s.window_adj = if s.counts_window() { Self::pending_count_delta(e, s) } else { 0 };
        s.uncounted = false;
        s.keep = was_waiting;
        s.asked = false;
        self.epoch += 1;
        t.run_again(sub);
        t.prune_remote();
        true
    }

    /// The server's answer for a waiting (or answered) subscription:
    /// `result` (ids, totals, cursor, count or aggregate, as the engine
    /// would answer) and the rows it names, as the server holds them. The
    /// next update sends it, with each row merged with what the engine holds
    /// of it and under the view's pending writes. Returns `false` when the
    /// subscription is gone or runs locally, or when the optimistic view has
    /// a pending write on the model (the answer is dropped: the query waits
    /// for the replica, whose result has the write).
    pub fn remote_answer<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &SyncbaseEngine<O, W>,
        tab: TabId,
        sub: SubId,
        mut result: SubResult,
        rows: Vec<(RowKey, RowState)>,
    ) -> bool {
        let Some(t) = self.tabs.get_mut(&tab) else {
            return false;
        };
        let Some(s) = t.subs.get_mut(&sub) else {
            return false;
        };
        if matches!(s.remote, Remote::Local | Remote::LocalFirst) {
            return false;
        }
        // The server has not seen the view's pending writes on this model: its
        // membership would miss them (a comment the tab wrote, absent until the
        // query runs locally). The query waits for the replica instead.
        if s.view == LiveView::Optimistic && e.has_pending_on_model(s.model()) {
            return false;
        }
        // The page is shown as it is, so it is asked for again without the row.
        if rows.iter().any(|(k, row)| e.taken(k, row)) {
            return false;
        }
        let was_waiting = s.holds();
        result.sub_id = sub;
        let view = s.view.clone();
        let model = s.model().to_string();
        let ids: HashSet<&str> = result.ids.iter().map(String::as_str).collect();
        for (k, r) in rows {
            if k.model == model && ids.contains(k.id.as_str()) {
                t.remote_rows.insert((view.clone(), k), r);
            }
        }
        s.remote = Remote::Answered(Box::new(result));
        s.keep = was_waiting;
        s.asked = false;
        self.epoch += 1;
        t.run_again(sub);
        t.prune_remote();
        true
    }

    /// The subscription's rows are local now: the engine runs it with the
    /// next update. Only what differs from the remote answer reaches the
    /// tab, so a result the server answered right changes nothing.
    pub fn go_local(&mut self, tab: TabId, sub: SubId) {
        let Some(t) = self.tabs.get_mut(&tab) else {
            return;
        };
        let Some(s) = t.subs.get_mut(&sub) else {
            return;
        };
        if s.remote == Remote::Local && !s.keep {
            return;
        }
        s.keep = s.holds();
        s.remote = Remote::Local;
        t.run_again(sub);
        t.prune_remote();
    }

    /// What the optimistic view's pending writes change in a window's count:
    /// rows that match with them and did not without, less the reverse.
    fn pending_count_delta<O: ObjectStore, W: WalStore>(e: &SyncbaseEngine<O, W>, s: &Sub) -> i64 {
        if s.view != LiveView::Optimistic {
            return 0;
        }
        let mut keys = BTreeSet::new();
        if !Self::pending_keys(e, e.pending_mutations(), TailView::Optimistic, &mut keys) {
            return 0;
        }
        let (Ok(confirmed), Ok(optimistic)) = (
            e.tail_view(TailView::Confirmed),
            e.tail_view(TailView::Optimistic),
        ) else {
            return 0;
        };
        let schema = e.schema();
        keys.iter()
            .filter(|k| k.model == s.model())
            .map(|k| {
                let old = confirmed.get_raw(k).ok().flatten();
                let new = optimistic.get_raw(k).ok().flatten();
                i64::from(s.matches(&k.id, new.as_ref(), schema))
                    - i64::from(s.matches(&k.id, old.as_ref(), schema))
            })
            .sum()
    }

    /// Whether the subscription waits for its rows, with or without an earlier result (tests).
    pub fn is_waiting(&self, tab: TabId, sub: SubId) -> bool {
        self.tabs
            .get(&tab)
            .and_then(|t| t.subs.get(&sub))
            .is_some_and(Sub::holds)
    }

    /// The tab dropped these rows from its cache (`release`). A row a live
    /// result of the tab still references is sent again with the next
    /// update (its subscription re-runs), so every id of a result keeps its
    /// row in the tab.
    pub fn release(&mut self, tab: TabId, view: Option<&str>, keys: &[RowKey]) {
        let view = view_of(view);
        if let Some(t) = self.tabs.get_mut(&tab) {
            for k in keys {
                t.held.remove(&(view.clone(), k.clone()));
                for s in t.subs.values_mut() {
                    if s.view == view
                        && s.model() == k.model
                        && matches!(s.req.mode, SubMode::Rows | SubMode::Get)
                        && s.members.contains(&k.id)
                    {
                        s.dirty = true;
                    }
                }
            }
        }
    }

    /// A one-shot fetch (`read`): answered in the next update with the rows
    /// the tab does not hold at their version.
    pub fn read(&mut self, tab: TabId, req_id: u32, view: Option<&str>, keys: Vec<RowKey>) {
        let view = view_of(view);
        self.tabs
            .entry(tab)
            .or_default()
            .reads
            .push((req_id, view, keys));
    }

    /// The last result sent for a subscription (tests).
    pub fn last_result(&self, tab: TabId, sub: SubId) -> Option<&SubResult> {
        self.tabs.get(&tab)?.subs.get(&sub)?.last.as_ref()
    }

    /// Every row a tab is tracked as holding, with its version.
    pub fn held_rows(&self, tab: TabId) -> Vec<(Option<String>, RowKey, u64)> {
        self.tabs
            .get(&tab)
            .map(|t| {
                t.held
                    .iter()
                    .map(|((v, k), h)| (v.name(), k.clone(), *h))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Re-run every subscription (a rebootstrap, a schema change).
    pub fn invalidate_all(&mut self) {
        self.epoch += 1;
        self.stats.fallbacks += 1;
        for t in self.tabs.values_mut() {
            for s in t.subs.values_mut() {
                s.dirty = true;
            }
            let held: Vec<_> = t.held.keys().cloned().collect();
            t.touched.extend(held);
        }
    }

    // -- observing writes -----------------------------------------------------

    fn views(&self) -> Vec<LiveView> {
        let mut v: BTreeSet<LiveView> = BTreeSet::new();
        for t in self.tabs.values() {
            v.extend(t.subs.values().map(|s| s.view.clone()));
            v.extend(t.held.keys().map(|(view, _)| view.clone()));
        }
        v.into_iter().collect()
    }

    fn subscribed_models(&self) -> BTreeSet<&str> {
        self.tabs
            .values()
            .flat_map(|t| t.subs.values().map(Sub::model))
            .collect()
    }

    /// Read the old versions of the rows `keys` predicts, in every view a
    /// subscription or a held row needs.
    pub fn probe<O: ObjectStore, W: WalStore>(
        &self,
        e: &SyncbaseEngine<O, W>,
        keys: Keys,
    ) -> Probe {
        let views = self.views();
        let mut old = HashMap::new();
        if let Keys::Known(set) = &keys {
            let models = self.subscribed_models();
            for view in &views {
                let Ok(rv) = e.tail_view(view.tail()) else {
                    continue;
                };
                for k in set {
                    let held = self
                        .tabs
                        .values()
                        .any(|t| t.held.contains_key(&(view.clone(), k.clone())));
                    if !held && !models.contains(k.model.as_str()) {
                        continue;
                    }
                    old.insert((view.clone(), k.clone()), rv.get_raw(k).ok().flatten());
                }
            }
        }
        Probe { keys, old, views }
    }

    /// After a write: compare every changed row with its probed version and
    /// mark the subscriptions and held rows it affects. `affected` are the
    /// rows the engine reported; rows it reported that the probe did not
    /// predict count as unknown old versions.
    pub fn observe<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &SyncbaseEngine<O, W>,
        probe: Probe,
        affected: &[AffectedRow],
    ) {
        self.observe_change(e, probe, affected, Change::Local);
    }

    /// [`Self::observe`] of a write of `kind`, which decides what moves the
    /// counts of windows (see [`Change`]).
    fn observe_change<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &SyncbaseEngine<O, W>,
        probe: Probe,
        affected: &[AffectedRow],
        kind: Change,
    ) {
        if self.tabs.is_empty() {
            return;
        }
        let schema = e.schema().clone();
        let mut marked = 0u64;
        let mut any = false;
        let subs_now = self.subscription_count() as u64;
        match &probe.keys {
            Keys::All => {
                self.invalidate_all();
                if kind == Change::Local {
                    self.tabs.values_mut().for_each(|t| t.run_kept(|_| true));
                }
                self.stats.changes += 1;
                self.stats.subs_at_changes += subs_now;
                self.stats.marked += subs_now;
                return;
            }
            Keys::Models(models) => {
                let mut models = models.clone();
                models.extend(affected.iter().map(|a| a.key.model.clone()));
                self.epoch += 1;
                self.stats.fallbacks += 1;
                for t in self.tabs.values_mut() {
                    for s in t.subs.values_mut() {
                        if models.contains(s.model()) {
                            s.dirty = true;
                            marked += 1;
                        }
                    }
                    let held: Vec<_> = t
                        .held
                        .keys()
                        .filter(|(_, k)| models.contains(&k.model))
                        .cloned()
                        .collect();
                    t.touched.extend(held);
                    if kind == Change::Local {
                        t.run_kept(|s| models.contains(s.model()));
                    }
                }
                self.stats.changes += 1;
                self.stats.subs_at_changes += subs_now;
                self.stats.marked += marked;
                return;
            }
            Keys::Known(_) => {}
        }
        let Keys::Known(predicted) = &probe.keys else {
            unreachable!()
        };
        let mut keys: BTreeSet<RowKey> = predicted.clone();
        keys.extend(affected.iter().map(|a| a.key.clone()));
        let mut views = probe.views.clone();
        for v in self.views() {
            if !views.contains(&v) {
                views.push(v);
            }
        }
        // Candidate index over the subscriptions not marked yet: filed by
        // equality value, or by model.
        type Ref = (TabId, SubId);
        let mut keyed: HashMap<(&LiveView, &str, &str, &str), Vec<Ref>> = HashMap::new();
        let mut keyed_fields: HashMap<(&LiveView, &str), BTreeSet<&str>> = HashMap::new();
        let mut unkeyed: HashMap<(&LiveView, &str), Vec<Ref>> = HashMap::new();
        for (tid, t) in &self.tabs {
            for (sid, s) in &t.subs {
                // A window's count follows every change, also while it waits to re-run.
                if s.dirty && !s.holds() && !s.counts_window() {
                    continue;
                }
                match (&s.key, s.scored) {
                    (Some((f, v)), false) => {
                        keyed
                            .entry((&s.view, s.model(), f, v))
                            .or_default()
                            .push((*tid, *sid));
                        keyed_fields
                            .entry((&s.view, s.model()))
                            .or_default()
                            .insert(f);
                    }
                    _ => unkeyed
                        .entry((&s.view, s.model()))
                        .or_default()
                        .push((*tid, *sid)),
                }
            }
        }
        let mut marks: Vec<Ref> = Vec::new();
        let mut window_deltas: Vec<(TabId, SubId, Option<i64>)> = Vec::new();
        let mut touched: Vec<(TabId, (LiveView, RowKey))> = Vec::new();
        for view in &views {
            let Ok(rv) = e.tail_view(view.tail()) else {
                // The overlay is gone: its subscriptions answer an error.
                for (tid, t) in &self.tabs {
                    for (sid, s) in &t.subs {
                        if &s.view == view {
                            marks.push((*tid, *sid));
                        }
                    }
                }
                continue;
            };
            for k in &keys {
                let new = rv.get_raw(k).ok().flatten();
                let old = probe.old.get(&(view.clone(), k.clone()));
                // A row a tab shows over a server answer's base: the engine's own row may not
                // change (it has none) while what the tab shows does (a pending write over the
                // base applied, or dropped), so it is checked again.
                let over_base = self
                    .tabs
                    .values()
                    .any(|t| t.remote_rows.contains_key(&(view.clone(), k.clone())));
                if let Some(o) = old {
                    if !over_base && same_row(o.as_ref(), new.as_ref()) {
                        continue;
                    }
                }
                any = true;
                let old_ref: Option<Option<&RowState>> = old.map(|o| o.as_ref());
                for (tid, t) in &self.tabs {
                    let hk = (view.clone(), k.clone());
                    if t.held.contains_key(&hk) {
                        touched.push((*tid, hk));
                    }
                }
                let mut cands: Vec<Ref> = unkeyed
                    .get(&(view, k.model.as_str()))
                    .cloned()
                    .unwrap_or_default();
                if let Some(fields) = keyed_fields.get(&(view, k.model.as_str())) {
                    for f in fields {
                        match old_ref {
                            // Unknown old version: every value is possible.
                            None => {
                                for ((v, m, kf, _), refs) in &keyed {
                                    if *v == view && *m == k.model && kf == f {
                                        cands.extend(refs);
                                    }
                                }
                            }
                            Some(o) => {
                                let mut vals = BTreeSet::new();
                                for r in [o, new.as_ref()].into_iter().flatten() {
                                    if let Some(c) = canon(&field_value(r, &k.id, f)) {
                                        vals.insert(c);
                                    }
                                }
                                for c in vals {
                                    if let Some(refs) =
                                        keyed.get(&(view, k.model.as_str(), f, c.as_str()))
                                    {
                                        cands.extend(refs);
                                    }
                                }
                            }
                        }
                    }
                }
                for (tid, sid) in cands {
                    let s = &self.tabs[&tid].subs[&sid];
                    if let (true, Some(o)) = (kind != Change::Held && s.counts_window(), old_ref) {
                        let unheld = o.is_none_or(|r| r.incomplete);
                        let d = i64::from(s.matches(&k.id, new.as_ref(), &schema))
                            - i64::from(s.matches(&k.id, o, &schema));
                        if d != 0 {
                            window_deltas.push((tid, sid, if kind == Change::Server && unheld { None } else { Some(d) }));
                        }
                    }
                    if s.affected(&k.id, old_ref, new.as_ref(), &schema) {
                        marks.push((tid, sid));
                    }
                }
            }
        }
        for (tid, hk) in touched {
            if let Some(t) = self.tabs.get_mut(&tid) {
                t.touched.insert(hk);
            }
        }
        for (tid, sid, d) in window_deltas {
            if let Some(s) = self.tabs.get_mut(&tid).and_then(|t| t.subs.get_mut(&sid)) {
                s.window_adj += d.unwrap_or(0);
                s.uncounted |= d.is_none();
            }
        }
        let scratch_marks = marks;
        for (tid, sid) in scratch_marks {
            let Some(t) = self.tabs.get_mut(&tid) else { continue };
            let Some(s) = t.subs.get_mut(&sid) else { continue };
            marked += u64::from(!s.dirty);
            s.dirty = true;
            if kind == Change::Local {
                s.asked = false;
                t.run_again(sid);
            }
        }
        if any || marked > 0 {
            self.epoch += 1;
            self.stats.changes += 1;
            self.stats.subs_at_changes += subs_now;
            self.stats.marked += marked;
        }
    }

    // -- writes -----------------------------------------------------------------

    fn pending_keys<O: ObjectStore, W: WalStore>(
        e: &SyncbaseEngine<O, W>,
        pending: &[PendingMutation],
        view: TailView<'_>,
        out: &mut BTreeSet<RowKey>,
    ) -> bool {
        for p in pending {
            match e.op_row_keys(&p.op, view) {
                Some(k) => out.extend(k),
                None => return false,
            }
        }
        true
    }

    /// Keys a write on the confirmed state can change in any view: `extra`
    /// plus the rows the pending writes of every overlay touch (their
    /// rebases recompute them).
    fn with_pending<O: ObjectStore, W: WalStore>(
        e: &SyncbaseEngine<O, W>,
        extra: impl IntoIterator<Item = RowKey>,
    ) -> Keys {
        let mut set: BTreeSet<RowKey> = extra.into_iter().collect();
        if set.len() > MAX_PROBED_KEYS {
            return Keys::known(set);
        }
        if !Self::pending_keys(e, e.pending_mutations(), TailView::Optimistic, &mut set) {
            return Keys::All;
        }
        for name in e.list_overlays() {
            let Ok(p) = e.overlay_pending_mutations(&name) else {
                continue;
            };
            let p = p.to_vec();
            if !Self::pending_keys(e, &p, TailView::Overlay(&name), &mut set) {
                return Keys::All;
            }
        }
        Keys::known(set)
    }

    fn remember_applied(&mut self, cid: &str) {
        if self.applied_ids.insert(cid.to_string()) {
            self.applied_order.push_back(cid.to_string());
            while self.applied_order.len() > APPLIED_IDS_KEPT {
                if let Some(old) = self.applied_order.pop_front() {
                    self.applied_ids.remove(&old);
                }
            }
        }
    }

    /// `mutate` from a tab (RFC 0004 section 6.5): apply an optimistic write
    /// once. A `clientEventId` already applied (still pending, or settled
    /// recently) is not applied again; either way `appliedLocalSeq` covers
    /// `local_seq` in the next update. A write the engine refuses is a reject.
    /// Returns the pending mutation to forward to the server, or `None`.
    #[allow(clippy::too_many_arguments)]
    pub fn mutate<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        tab: TabId,
        local_seq: u64,
        client_event_id: &str,
        write: impl Into<LocalWrite>,
        overlay: Option<&str>,
    ) -> Option<PendingMutation> {
        let dup = self.applied_ids.contains(client_event_id)
            || e.pending_mutations()
                .iter()
                .any(|p| p.client_event_id == client_event_id)
            || overlay.is_some_and(|n| {
                e.overlay_pending_mutations(n)
                    .is_ok_and(|p| p.iter().any(|p| p.client_event_id == client_event_id))
            });
        let res = if dup {
            Ok(None)
        } else {
            match overlay {
                None => self
                    .apply_local(e, client_event_id, write)
                    .map(|(p, _)| Some(p)),
                Some(n) => self
                    .apply_local_to_overlay(e, n, client_event_id, write)
                    .map(|(p, _)| Some(p)),
            }
        };
        match res {
            Ok(p) => {
                let t = self.tabs.entry(tab).or_default();
                t.applied_local_seq = t.applied_local_seq.max(local_seq);
                if p.is_some() {
                    if overlay.is_none() {
                        self.origin
                            .insert(client_event_id.to_string(), (tab, local_seq));
                    }
                    self.remember_applied(client_event_id);
                }
                p
            }
            Err(err) => {
                self.reject(tab, local_seq, client_event_id, err.to_string());
                None
            }
        }
    }

    /// Refuse a write of a tab.
    pub fn reject(&mut self, tab: TabId, local_seq: u64, client_event_id: &str, error: String) {
        let t = self.tabs.entry(tab).or_default();
        t.applied_local_seq = t.applied_local_seq.max(local_seq);
        t.rejects.push(LiveReject { local_seq, client_event_id: client_event_id.to_string(), error });
    }

    pub fn apply_local<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        client_event_id: &str,
        write: impl Into<LocalWrite>,
    ) -> Result<(PendingMutation, Vec<AffectedRow>)> {
        let write = write.into();
        if self.tabs.is_empty() {
            return e.apply_local(client_event_id.to_string(), write);
        }
        // A write put back below newer ones changes what theirs give too.
        let below = write.local_seq.is_some_and(|n| e.pending_mutations().last().is_some_and(|p| p.local_seq > n));
        let keys = match e.op_row_keys(&write.op, TailView::Optimistic) {
            Some(k) if !below => Keys::known(k),
            _ => Keys::All,
        };
        let probe = self.probe(e, keys);
        let res = e.apply_local(client_event_id.to_string(), write)?;
        self.observe(e, probe, &res.1);
        Ok(res)
    }

    pub fn apply_local_to_overlay<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        name: &str,
        client_event_id: &str,
        write: impl Into<LocalWrite>,
    ) -> Result<(PendingMutation, Vec<AffectedRow>)> {
        let write = write.into();
        if self.tabs.is_empty() {
            return e.apply_local_to_overlay(name, client_event_id.to_string(), write);
        }
        let keys = match e.op_row_keys(&write.op, TailView::Overlay(name)) {
            Some(k) => Keys::known(k),
            None => Keys::All,
        };
        let probe = self.probe(e, keys);
        let res = e.apply_local_to_overlay(name, client_event_id.to_string(), write)?;
        self.observe(e, probe, &res.1);
        Ok(res)
    }

    pub fn apply_server_batch<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        batch: &ServerBatch,
    ) -> Result<Vec<AffectedRow>> {
        self.apply_server_page(e, batch, Vec::new())
    }

    /// Publish a delta and the point reads needed by its entering rows together.
    pub fn apply_server_page<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        batch: &ServerBatch,
        completions: Vec<(RowKey, RowState)>,
    ) -> Result<Vec<AffectedRow>> {
        if self.tabs.is_empty() {
            return e.apply_server_page(batch, completions);
        }
        // Before such a page the engine finishes a running job itself, unseen by the tabs.
        if SyncbaseEngine::<O, W>::is_atomic_page(batch, &completions)
            || e.job_kind().is_some() && e.held_elsewhere(batch.events.iter().filter_map(|ev| {
                Some((e.op_row_keys(&ev.op, TailView::Confirmed)?, ev.partition_id.as_ref()?))
            }))?
        {
            self.finish_job(e)?;
        }
        let mut predicted: BTreeSet<_> = batch.evicted_keys.iter().map(|k| k.key.clone()).collect();
        let mut unknown = false;
        for ev in &batch.events {
            match e.op_row_keys(&ev.op, TailView::Confirmed) {
                Some(k) => predicted.extend(k),
                None => unknown = true,
            }
        }
        let keys = if unknown {
            Keys::All
        } else {
            Self::with_pending(e, predicted)
        };
        let probe = self.probe(e, keys);
        let affected = e.apply_server_page(batch, completions)?;
        // Rows the server took away leave the tabs now, also those a held subscription names.
        for s in self.tabs.values_mut().flat_map(|t| t.subs.values_mut()) {
            for k in batch.evicted_keys.iter().filter(|k| k.key.model == s.req.spec.model) {
                s.members.remove(&k.key.id);
            }
        }
        self.observe_change(e, probe, &affected, Change::Server);
        self.settle(batch.events.iter().filter_map(|ev| ev.client_event_id.as_ref()), &batch.rejected);
        Ok(affected)
    }

    /// Tell the tabs which of their writes the server answered.
    fn settle<'a>(&mut self, confirmed: impl Iterator<Item = &'a String>, rejected: &[RejectedEvent]) {
        for cid in confirmed {
            if let Some((tab, local_seq)) = self.origin.remove(cid) {
                if let Some(t) = self.tabs.get_mut(&tab) {
                    t.confirmed.push(local_seq);
                }
            }
        }
        for rej in rejected {
            if let Some((tab, local_seq)) = self.origin.remove(&rej.client_event_id) {
                if let Some(t) = self.tabs.get_mut(&tab) {
                    t.rejects.push(LiveReject {
                        local_seq,
                        client_event_id: rej.client_event_id.clone(),
                        error: rej.reason.clone(),
                    });
                }
            }
        }
    }

    /// Show the rows of a load's `copy` ([`SyncbaseEngine::finish_load`]).
    pub fn finish_load<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        copy: SyncbaseEngine<O, W>,
    ) -> Result<()> {
        let settled = self.apply_unpredicted(e, |e| e.finish_load(copy))?;
        self.settle(settled.confirmed.iter(), &settled.rejected);
        Ok(())
    }

    /// Forget everything saved ([`SyncbaseEngine::clear`]); every result empties with the next
    /// update.
    pub fn clear<O: ObjectStore, W: WalStore>(&mut self, e: &mut SyncbaseEngine<O, W>) -> Result<Vec<AffectedRow>> {
        self.lose_rows(|_| true);
        self.apply_unpredicted(e, |e| e.clear())
    }

    pub fn hydrate_rows<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        rows: &[(RowKey, RowState)],
        head_seq: Option<u64>,
    ) -> Result<Vec<AffectedRow>> {
        if self.tabs.is_empty() {
            return e.hydrate_rows(rows, head_seq);
        }
        if e.job_kind().is_some() && e.held_elsewhere(rows.iter().filter_map(|(k, row)| {
            Some((BTreeSet::from([k.clone()]), row.partition.as_ref()?))
        }))? {
            self.finish_job(e)?;
        }
        let keys = Self::with_pending(e, rows.iter().map(|(k, _)| k.clone()));
        let probe = self.probe(e, keys);
        let affected = e.hydrate_rows(rows, head_seq)?;
        self.observe_change(e, probe, &affected, Change::Held);
        Ok(affected)
    }

    pub fn evict_rows<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        keys: &[RowKey],
    ) -> Result<Vec<AffectedRow>> {
        if self.tabs.is_empty() {
            return e.evict_rows(keys);
        }
        self.finish_job(e)?;
        let predicted = Self::with_pending(e, keys.iter().cloned());
        let probe = self.probe(e, predicted);
        let affected = e.evict_rows(keys)?;
        self.observe_change(e, probe, &affected, Change::Held);
        Ok(affected)
    }

    pub fn promote_overlay<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        name: &str,
    ) -> Result<(Vec<PendingMutation>, Vec<AffectedRow>)> {
        if self.tabs.is_empty() {
            return e.promote_overlay(name);
        }
        let mut set = BTreeSet::new();
        let pending = e.overlay_pending_mutations(name)?.to_vec();
        let keys = if Self::pending_keys(e, &pending, TailView::Overlay(name), &mut set) {
            Keys::known(set)
        } else {
            Keys::All
        };
        let probe = self.probe(e, keys);
        let res = e.promote_overlay(name)?;
        self.observe(e, probe, &res.1);
        // The named overlay is gone with its promotion.
        self.overlay_discarded(name);
        Ok(res)
    }

    /// One step of the engine's running job ([`SyncbaseEngine::step_job`]).
    /// The step that publishes an eviction is observed like
    /// [`Self::evict_rows`]; other jobs change no row of any view.
    pub fn step_job<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        budget: &mut StepBudget<'_>,
    ) -> Result<JobStep> {
        if self.tabs.is_empty() {
            return e.step_job(budget);
        }
        // A flush about to seal, or an eviction before its warm phase, keeps the blocks of the
        // rows tabs show warm (RFC 0004 section 10.8), and of rows released lately (10.10).
        if matches!(e.job_phase(), Some("flush.seal" | "evict.removals" | "evict.file")) {
            let mut keys: Vec<RowKey> = self.recent.iter().cloned().collect();
            for t in self.tabs.values() {
                for s in t.subs.values() {
                    if matches!(s.req.mode, SubMode::Rows | SubMode::Get) {
                        keys.extend(s.members.iter().map(|id| RowKey::new(s.model(), id.as_str())));
                    }
                }
            }
            e.warm_job_keys(keys);
            // And the lists its new index file has for the queries tabs run (10.13).
            let mut specs: Vec<(QuerySpec, Option<SyncFilter>)> = self.recent_specs.iter().cloned().collect();
            for t in self.tabs.values() {
                for s in t.subs.values() {
                    if !matches!(s.req.mode, SubMode::Get | SubMode::Aggregate) {
                        specs.push((s.req.spec.clone(), s.req.sync_filter.clone()));
                    }
                }
            }
            e.warm_job_specs(specs);
        }
        let probe = e.job_publish_keys().cloned().map(|keys| {
            let keys = Self::with_pending(e, keys);
            self.probe(e, keys)
        });
        let step = e.step_job(budget)?;
        if let (Some(probe), JobStep::Done(d)) = (probe, &step) {
            self.observe_change(e, probe, &d.affected, Change::Held);
        }
        Ok(step)
    }

    /// Run the engine's running job to completion through [`Self::step_job`]
    /// (before a synchronous call that would finish it unobserved).
    pub fn finish_job<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
    ) -> Result<()> {
        while e.job_kind().is_some() {
            self.step_job(e, &mut StepBudget::unlimited())?;
        }
        Ok(())
    }

    /// The user has only the sync groups `allowed` now: the rows of the others leave the engine,
    /// and every result with the next update.
    pub fn purge_unauthorized_rows<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        allowed: &BTreeSet<String>,
    ) -> Result<Vec<AffectedRow>> {
        self.lose_rows(|r| !r.sync_groups.is_empty() && r.sync_groups.is_disjoint(allowed));
        self.apply_unpredicted(e, |e| e.purge_unauthorized_rows(allowed))
    }

    /// [`SyncbaseEngine::confirm_groups`]; only one that takes rows out runs every query again.
    pub fn confirm_groups<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        asked: &BTreeSet<String>,
        given: &BTreeSet<String>,
    ) -> Result<bool> {
        let lacks = e.lacks_groups(asked, given);
        if e.outlives(given)? {
            self.purge_unauthorized_rows(e, given)?;
        }
        Ok(lacks)
    }

    /// The engine is about to take rows out that no view may keep; `gone` tells which rows of the
    /// server's answers go with them.
    fn lose_rows(&mut self, gone: impl Fn(&RowState) -> bool) {
        for t in self.tabs.values_mut() {
            let lost = t.remote_rows.values().any(&gone);
            for s in t.subs.values_mut() {
                s.lost = true;
                // The rows of a server's answer are not the engine's to take out.
                if lost && matches!(s.remote, Remote::Answered(_)) {
                    s.remote = Remote::Waiting;
                }
            }
            t.prune_remote();
        }
    }

    /// A write whose rows are not predicted (purge, reset, import,
    /// migration): every subscription re-runs after it.
    pub fn apply_unpredicted<O: ObjectStore, W: WalStore, T>(
        &mut self,
        e: &mut SyncbaseEngine<O, W>,
        f: impl FnOnce(&mut SyncbaseEngine<O, W>) -> Result<T>,
    ) -> Result<T> {
        let out = f(e)?;
        let schema = e.schema().clone();
        for t in self.tabs.values_mut() {
            for s in t.subs.values_mut() {
                s.scored = matches!(s.req.mode, SubMode::Rows | SubMode::Ids)
                    && scores_full_text(s.req.spec.filter.as_ref(), &schema, &s.req.spec.model);
            }
        }
        if !self.tabs.is_empty() {
            let probe = Probe {
                keys: Keys::All,
                old: HashMap::new(),
                views: Vec::new(),
            };
            self.observe(e, probe, &[]);
        }
        Ok(out)
    }

    /// A named overlay was created: subscriptions that named it (and
    /// answered an error) run in it now.
    pub fn overlay_created(&mut self, name: &str) {
        let view = LiveView::Overlay(name.to_string());
        for t in self.tabs.values_mut() {
            for s in t.subs.values_mut() {
                if s.view == view {
                    s.dirty = true;
                }
            }
        }
        self.epoch += 1;
    }

    /// A named overlay was discarded: its subscriptions answer an error.
    pub fn overlay_discarded(&mut self, name: &str) {
        let view = LiveView::Overlay(name.to_string());
        let mut any = false;
        for t in self.tabs.values_mut() {
            for s in t.subs.values_mut() {
                if s.view == view {
                    s.dirty = true;
                    any = true;
                }
            }
            let held: Vec<_> = t.held.keys().filter(|(v, _)| v == &view).cloned().collect();
            any |= !held.is_empty();
            t.touched.extend(held);
        }
        if any {
            self.epoch += 1;
        }
    }

    // -- updates ----------------------------------------------------------------

    /// Re-run the marked subscriptions of `tab` and encode its update frame,
    /// or `None` when nothing changed for it.
    pub fn take_update<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &SyncbaseEngine<O, W>,
        tab: TabId,
    ) -> Result<Option<Vec<u8>>> {
        self.take_update_within(e, tab, None)
    }

    /// Whether `tab` has something for its next update: a subscription to
    /// re-run, a held row to re-check, a read to answer, a reject or
    /// confirmation, or acknowledged writes not reported yet.
    pub fn has_update(&self, tab: TabId) -> bool {
        self.tabs.get(&tab).is_some_and(|t| {
            t.subs.values().any(|s| s.dirty && !s.holds())
                || !t.touched.is_empty()
                || !t.reads.is_empty()
                || !t.rejects.is_empty()
                || !t.confirmed.is_empty()
                || t.applied_local_seq != t.sent_local_seq
        })
    }

    /// [`Self::take_update`] that stops once `expired` says so, after at
    /// least one subscription re-ran or a few held rows were re-checked: the
    /// frame then carries what was done so far, and leaves the rest (other
    /// subscriptions, held rows a write touched, acknowledgements, rejects)
    /// to the next update ([`Self::has_update`]). Held rows are re-checked
    /// only after every dirty subscription re-ran. Acknowledgements wait for
    /// the last part, so a tab never learns a write was applied before
    /// every subscription shows it; a held row is removed only once no
    /// subscription result still names it.
    pub fn take_update_within<O: ObjectStore, W: WalStore>(
        &mut self,
        e: &SyncbaseEngine<O, W>,
        tab: TabId,
        expired: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<Vec<u8>>> {
        let epoch = self.epoch;
        let max_held = self.max_held_rows;
        let chunk = self.touched_chunk;
        let Some(t) = self.tabs.get_mut(&tab) else {
            return Ok(None);
        };
        let mut header = UpdateHeader {
            epoch,
            applied_local_seq: t.sent_local_seq,
            ..Default::default()
        };
        // Rows to send per view, in a stable order.
        let mut rows: BTreeMap<LiveView, BTreeMap<RowKey, RowState>> = BTreeMap::new();
        let mut scratch = BinWriter::new();
        let mut reruns = 0u64;
        let mut changed = 0u64;
        let mut partial = false;
        // Rows the tab did not hold before this update (no delta base).
        let mut fresh: HashSet<(LiveView, RowKey)> = HashSet::new();
        let resume = t.resume_after.take();
        // Subscriptions never answered first: a query a tab just asked for (a view
        // it opens) does not wait behind re-runs of the ones it shows (RFC 0004
        // section 10.8); then the rest from where the last part stopped.
        let (unanswered, known): (Vec<_>, Vec<_>) = t.subs.iter_mut().partition(|(_, s)| s.last.is_none());
        let (head, tail): (Vec<_>, Vec<_>) = known
            .into_iter()
            .partition(|(id, _)| resume.is_none_or(|r| **id > r));
        let remote_rows = &t.remote_rows;
        for (&sub_id, sub) in unanswered.into_iter().chain(head).chain(tail) {
            if !sub.dirty || sub.holds() {
                continue;
            }
            if reruns > 0 && expired.is_some_and(|f| f()) {
                partial = true;
                break;
            }
            t.resume_after = Some(sub_id);
            sub.dirty = false;
            reruns += 1;
            let (result, result_rows) = match &sub.remote {
                Remote::Answered(r) => ((**r).clone(), remote_result_rows(e, sub, r, remote_rows)),
                Remote::Window(facts) => window_result(e, &sub.req, facts, sub.window_adj),
                _ => run_subscription(e, &sub.req),
            };
            // Nothing to show before the server's first answer: the tab keeps waiting.
            if sub.remote == Remote::LocalFirst && !sub.shows() && result.ids.is_empty() && result.error.is_none() {
                continue;
            }
            if sub.is_short(&result) {
                sub.keep = true;
                continue;
            }
            sub.lost = false;
            sub.members = result.ids.iter().cloned().collect();
            if matches!(sub.req.mode, SubMode::Rows | SubMode::Get) {
                for (k, r) in result_rows {
                    let v = row_version(&r, &mut scratch);
                    send_row(&mut t.held, &mut t.held_order, &mut fresh, &mut rows, (sub.view.clone(), k), r, v);
                }
            }
            if !sub.last.as_ref().is_some_and(|last| last.same_as(&result)) {
                changed += 1;
                header.results.push(result.clone());
                sub.last = Some(result);
            }
        }
        // Held rows a write changed: send the new version, or drop the row
        // (only once every subscription re-ran: a stale result may name it).
        // Checked `touched_chunk` at a time against the budget; the rest wait.
        // A backlog of held rows (an eviction touches every row the tab
        // holds) waits for the next part when this one re-ran subscriptions:
        // their results go out first. Alternating, so acknowledgements,
        // which wait for the backlog, still come.
        if expired.is_some() && reruns > 0 && t.touched.len() > chunk && !t.deferred_touched {
            partial = true;
        }
        t.deferred_touched = partial && reruns > 0 && !t.touched.is_empty();
        let mut views: Vec<(LiveView, Option<crate::layer::ReadView<'_, O>>)> = Vec::new();
        let mut checked = 0usize;
        while !partial {
            let Some((view, key)) = t.touched.pop_first() else {
                break;
            };
            if checked > 0 && checked.is_multiple_of(chunk) && expired.is_some_and(|f| f()) {
                t.touched.insert((view, key));
                partial = true;
                break;
            }
            checked += 1;
            let Some(&have) = t.held.get(&(view.clone(), key.clone())) else {
                continue;
            };
            if rows.get(&view).is_some_and(|m| m.contains_key(&key)) {
                continue;
            }
            let i = match views.iter().position(|(v, _)| *v == view) {
                Some(i) => i,
                None => {
                    views.push((view.clone(), e.tail_view(view.tail()).ok()));
                    views.len() - 1
                }
            };
            let now = match t.remote_rows.get(&(view.clone(), key.clone())) {
                Some(base) => e.row_over_base(&key, base, view.tail()).ok().flatten(),
                None => views[i]
                    .1
                    .as_ref()
                    .and_then(|rv| rv.get_raw(&key).ok().flatten())
                    .filter(|r| !r.is_deleted()),
            };
            match now {
                Some(r) => {
                    let v = row_version(&r, &mut scratch);
                    if v != have {
                        t.held.insert((view.clone(), key.clone()), v);
                        rows.entry(view).or_default().insert(key, r);
                    }
                }
                // A held subscription (RFC 0004 section 6.8) keeps showing its last result until it
                // runs again: the rows it names stay in the tab, but for one a pending write deleted.
                None if !deleted_locally(e, &view, &key) && t.subs.values().any(|s| {
                    s.holds()
                        && s.view == view
                        && s.model() == key.model
                        && s.members.contains(&key.id)
                }) => {}
                None => {
                    t.held.remove(&(view.clone(), key.clone()));
                    header.removed.push(RemovedRow {
                        view: view.name(),
                        model: key.model,
                        id: key.id,
                    });
                }
            }
        }
        drop(views);
        // Acknowledgements and rejects go with the last part.
        if !partial {
            header.applied_local_seq = t.applied_local_seq;
            header.rejects = std::mem::take(&mut t.rejects);
            header.confirmed = std::mem::take(&mut t.confirmed);
        }
        // One-shot reads.
        for (req_id, view, keys) in std::mem::take(&mut t.reads) {
            let mut found = Vec::new();
            if let Ok(rv) = e.tail_view(view.tail()) {
                for k in keys {
                    let Some(r) = rv.get_raw(&k).ok().flatten().filter(|r| !r.is_deleted()) else {
                        continue;
                    };
                    let v = row_version(&r, &mut scratch);
                    send_row(&mut t.held, &mut t.held_order, &mut fresh, &mut rows, (view.clone(), k.clone()), r, v);
                    found.push(k);
                }
            }
            header.reads.push(ReadAnswer { req_id, found });
        }
        // A result the tab keeps from the host before this one: this host sent none of its rows
        // yet, so one that goes out now takes the others along. The view shows them as of one
        // state, never a commit's row next to one from before it.
        for sub in t.subs.values() {
            if !sub.holds() || sub.last.is_some() || !matches!(sub.req.mode, SubMode::Rows) || sub.req.shown.is_none() {
                continue;
            }
            let goes = |id: &String| rows.get(&sub.view).is_some_and(|m| m.contains_key(&RowKey::new(sub.model(), id.as_str())));
            if !sub.members.iter().any(goes) {
                continue;
            }
            let Ok(rv) = e.tail_view(sub.view.tail()) else { continue };
            // By id: past the bound on held rows, the first ones sent go first.
            let mut ids: Vec<&String> = sub.members.iter().collect();
            ids.sort_unstable();
            for id in ids {
                let key = RowKey::new(sub.model(), id.as_str());
                let Some(r) = rv.get_raw(&key).ok().flatten().filter(|r| !r.is_deleted()) else { continue };
                let v = row_version(&r, &mut scratch);
                send_row(&mut t.held, &mut t.held_order, &mut fresh, &mut rows, (sub.view.clone(), key), r, v);
            }
        }
        // The bound on held rows.
        if t.held.len() > max_held {
            let mut pinned: HashSet<(LiveView, RowKey)> = HashSet::new();
            for s in t.subs.values() {
                if matches!(s.req.mode, SubMode::Rows | SubMode::Get) {
                    for id in &s.members {
                        pinned.insert((s.view.clone(), RowKey::new(s.model(), id.as_str())));
                    }
                }
            }
            let mut keep = VecDeque::with_capacity(t.held_order.len());
            while let Some(hk) = t.held_order.pop_front() {
                if !t.held.contains_key(&hk) {
                    continue;
                }
                if t.held.len() > max_held
                    && !pinned.contains(&hk)
                    && !rows.get(&hk.0).is_some_and(|m| m.contains_key(&hk.1))
                {
                    t.held.remove(&hk);
                    header.removed.push(RemovedRow {
                        view: hk.0.name(),
                        model: hk.1.model,
                        id: hk.1.id,
                    });
                } else {
                    keep.push_back(hk);
                }
            }
            t.held_order = keep;
        } else if t.held_order.len() > 2 * t.held.len() + 64 {
            let held = &t.held;
            t.held_order.retain(|hk| held.contains_key(hk));
        }
        self.stats.reruns += reruns;
        self.stats.changed_results += changed;
        let t = self.tabs.get_mut(&tab).expect("tab");
        let seq_moved = header.applied_local_seq != t.sent_local_seq;
        t.sent_local_seq = header.applied_local_seq;
        // CRDT fields of rows the tab holds go as deltas (section 8.6).
        for (view, m) in rows.iter_mut() {
            for (key, row) in m.iter_mut() {
                let hk = (view.clone(), key.clone());
                if !has_crdt(row) {
                    t.crdt_held.remove(&hk);
                    continue;
                }
                let fp = crdt_fingerprint(row);
                if !fresh.contains(&hk) {
                    if let Some(old) = t.crdt_held.get(&hk) {
                        let fields = crdt_delta(old, &fp, row);
                        if !fields.is_empty() {
                            header.crdt_deltas.push(CrdtDelta {
                                view: view.name(),
                                model: key.model.clone(),
                                id: key.id.clone(),
                                fields,
                            });
                        }
                    }
                }
                t.crdt_held.insert(hk, fp);
            }
        }
        if t.crdt_held.len() > t.held.len() {
            let held = &t.held;
            t.crdt_held.retain(|hk, _| held.contains_key(hk));
        }
        let row_count: usize = rows.values().map(BTreeMap::len).sum();
        if header.results.is_empty()
            && header.rejects.is_empty()
            && header.confirmed.is_empty()
            && header.removed.is_empty()
            && header.reads.is_empty()
            && row_count == 0
            && !seq_moved
        {
            return Ok(None);
        }
        header.row_views = rows
            .iter()
            .map(|(v, m)| RowViewRange {
                view: v.name(),
                count: m.len() as u32,
            })
            .collect();
        Ok(Some(encode_update(
            &header,
            rows.values().flat_map(|m| m.iter()),
        )?))
    }
}

/// Put a row in the update unless the tab holds this version of it.
fn send_row(
    held: &mut HashMap<(LiveView, RowKey), u64>,
    order: &mut VecDeque<(LiveView, RowKey)>,
    fresh: &mut HashSet<(LiveView, RowKey)>,
    rows: &mut BTreeMap<LiveView, BTreeMap<RowKey, RowState>>,
    hk: (LiveView, RowKey),
    row: RowState,
    version: u64,
) {
    match held.insert(hk.clone(), version) {
        Some(have) if have == version => return,
        Some(_) => {}
        None => {
            order.push_back(hk.clone());
            fresh.insert(hk.clone());
        }
    }
    rows.entry(hk.0).or_default().insert(hk.1, row);
}

/// Whether a write the server has not confirmed deletes the row. An edit of a row the replica
/// lacks (cleared, and not loaded again yet) does not.
fn deleted_locally<O: ObjectStore, W: WalStore>(e: &SyncbaseEngine<O, W>, view: &LiveView, key: &RowKey) -> bool {
    let deleted = |view| e.tail_view(view).ok().and_then(|v| v.get_raw(key).ok().flatten()).is_some_and(|r| r.is_tombstone());
    deleted(view.tail()) && !deleted(TailView::Confirmed)
}

/// The rows of a remote answer as the tab gets them: each server row
/// merged with what the engine holds of it, under the view's pending
/// writes (a row deleted meanwhile is left out; its id stays in the result
/// until the subscription runs locally, and the tab drops deleted rows).
fn remote_result_rows<O: ObjectStore, W: WalStore>(
    e: &SyncbaseEngine<O, W>,
    sub: &Sub,
    result: &SubResult,
    remote_rows: &HashMap<(LiveView, RowKey), RowState>,
) -> Vec<(RowKey, RowState)> {
    if !matches!(sub.req.mode, SubMode::Rows) {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(result.ids.len());
    for id in &result.ids {
        let key = RowKey::new(sub.model(), id.as_str());
        let Some(base) = remote_rows.get(&(sub.view.clone(), key.clone())) else {
            continue;
        };
        if let Ok(Some(row)) = e.row_over_base(&key, base, sub.view.tail()) {
            out.push((key, row));
        }
    }
    out
}

/// A window's result (see [`Remote::Window`]): an aggregate is the
/// server's, a count and a total the server's plus what the engine saw
/// change since (`adj`); hits are the engine's over the rows it holds, up to
/// where the rows the server did not send follow.
fn window_result<O: ObjectStore, W: WalStore>(
    e: &SyncbaseEngine<O, W>,
    req: &SubscribeRequest,
    facts: &SubResult,
    adj: i64,
) -> (SubResult, Vec<(RowKey, RowState)>) {
    let adjusted = |n: u64| (n as i64).saturating_add(adj).max(0) as u64;
    if matches!(req.mode, SubMode::Count | SubMode::Aggregate) {
        let mut out = facts.clone();
        out.count = out.count.map(adjusted);
        return (out, Vec::new());
    }
    let (mut out, mut rows) = run_subscription(e, req);
    if out.error.is_some() {
        return (out, rows);
    }
    if let Some(total) = facts.total {
        out.total = Some(adjusted(total as u64) as usize);
    }
    if !facts.has_next {
        return (out, rows);
    }
    let sort = &req.spec.sort;
    let score_at = |out: &SubResult, i: usize| out.scores.as_ref().and_then(|s| s.get(i).copied().flatten());
    // The server has rows after `boundary` that the replica may lack: a held
    // row that sorts after it is not shown (rows are missing in between).
    // (A page ranked by score has no such place: the engine's scores are its own.)
    let by_score = sort.iter().any(|s| s.field == "_score");
    if let Some(boundary) = facts.next_cursor.as_ref().filter(|_| !by_score) {
        let keep = (0..out.ids.len())
            .find(|&i| {
                let id = &out.ids[i];
                let vals = rows
                    .iter()
                    .find(|(k, _)| &k.id == id)
                    .map(|(_, r)| extract_sort_values(sort, id, r, score_at(&out, i)));
                vals.is_some_and(|v| {
                    compare_sort_tuples(&v, id, &boundary.sort_values, &boundary.last_id, sort).is_gt()
                })
            })
            .unwrap_or(out.ids.len());
        if keep < out.ids.len() {
            let gone: HashSet<String> = out.ids.drain(keep..).collect();
            rows.retain(|(k, _)| !gone.contains(&k.id));
            if let Some(s) = out.scores.as_mut() {
                s.truncate(keep);
            }
        }
    }
    out.has_next = true;
    out.next_cursor = match out.ids.last() {
        Some(last) => rows.iter().find(|(k, _)| &k.id == last).map(|(k, row)| QueryCursor {
            version: 1,
            model: req.spec.model.clone(),
            binding_hash: query_binding_hash(&req.spec),
            sort_values: extract_sort_values(sort, &k.id, row, score_at(&out, out.ids.len() - 1)),
            last_id: k.id.clone(),
            score_stats: None,
            partition_score_stats: Default::default(),
        }),
        None => facts.next_cursor.clone(),
    };
    (out, rows)
}

fn view_of(name: Option<&str>) -> LiveView {
    match name {
        None => LiveView::Optimistic,
        Some("__confirmed") => LiveView::Confirmed,
        Some(n) => LiveView::Overlay(n.to_string()),
    }
}

fn same_row(a: Option<&RowState>, b: Option<&RowState>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            let (mut x, mut y) = (BinWriter::new(), BinWriter::new());
            a.encode(&mut x);
            b.encode(&mut y);
            x.into_bytes() == y.into_bytes()
        }
        _ => false,
    }
}

/// Run a subscription now (what a fresh query on the host answers): its
/// result and the rows it references.
pub fn run_subscription<O: ObjectStore, W: WalStore>(
    e: &SyncbaseEngine<O, W>,
    req: &SubscribeRequest,
) -> (SubResult, Vec<(RowKey, RowState)>) {
    let mut out = SubResult {
        sub_id: req.sub_id,
        ..Default::default()
    };
    let live_view = req.view();
    let view = match e.tail_view(live_view.tail()) {
        Ok(v) => v,
        Err(err) => {
            out.error = Some(err.to_string());
            return (out, Vec::new());
        }
    };
    let sf = req.sync_filter.as_ref();
    let spec = &req.spec;
    let res: Result<Vec<(RowKey, RowState)>> = (|| match req.mode {
        SubMode::Count => {
            out.count = Some(view.count_query(spec, sf)? as u64);
            Ok(Vec::new())
        }
        SubMode::Aggregate => {
            out.aggregate = Some(view.aggregate(spec, sf)?);
            Ok(Vec::new())
        }
        SubMode::Get => {
            let mut rows = Vec::new();
            for id in &req.ids {
                let key = RowKey::new(spec.model.as_str(), id.as_str());
                if let Some(r) = view.get_raw(&key)? {
                    if !r.is_deleted() && allows_sync_filter(&r, sf) {
                        out.ids.push(id.clone());
                        rows.push((key, r));
                    }
                }
            }
            Ok(rows)
        }
        SubMode::Rows | SubMode::Ids => {
            let mut s = spec.clone();
            s.select = None;
            let r = view.query(&s, sf)?;
            out.total = r.total;
            out.has_next = r.has_next;
            out.next_cursor = r.next_cursor;
            let scored = r.hits.iter().any(|h| h.score.is_some());
            let mut scores = Vec::with_capacity(r.hits.len());
            let mut rows = Vec::with_capacity(r.hits.len());
            for h in r.hits {
                scores.push(h.score);
                if let Some(row) = h.row {
                    rows.push((RowKey::new(spec.model.as_str(), h.id.as_str()), row));
                }
                out.ids.push(h.id);
            }
            if scored {
                out.scores = Some(scores);
            }
            Ok(rows)
        }
    })();
    match res {
        Ok(rows) => (out, rows),
        Err(err) => {
            let id = out.sub_id;
            (
                SubResult {
                    sub_id: id,
                    error: Some(err.to_string()),
                    ..Default::default()
                },
                Vec::new(),
            )
        }
    }
}

/// Encode an update frame (see the module docs).
pub fn encode_update<'r>(
    header: &UpdateHeader,
    rows: impl Iterator<Item = (&'r RowKey, &'r RowState)>,
) -> Result<Vec<u8>> {
    let json = serde_json::to_vec(header).map_err(|e| Error::Validation(e.to_string()))?;
    let mut data = BinWriter::new();
    let mut offsets = Vec::new();
    for (k, r) in rows {
        offsets.push(data.len() as u32);
        k.encode(&mut data);
        r.encode(&mut data);
    }
    let data = data.into_bytes();
    let mut w = BinWriter::with_capacity(json.len() + data.len() + 8 + offsets.len() * 4);
    w.write_bytes(&json);
    w.write_u32(offsets.len() as u32);
    for o in offsets {
        w.write_u32(o);
    }
    w.write_raw(&data);
    Ok(w.into_bytes())
}

/// Decode an update frame (tests and native hosts).
pub fn decode_update(bytes: &[u8]) -> Result<(UpdateHeader, Vec<(RowKey, RowState)>)> {
    let mut r = crate::codec::BinReader::new(bytes);
    let json = r.read_bytes()?;
    let header: UpdateHeader =
        serde_json::from_slice(&json).map_err(|e| Error::Validation(e.to_string()))?;
    let n = r.read_u32()? as usize;
    for _ in 0..n {
        r.read_u32()?;
    }
    let mut rows = Vec::with_capacity(n);
    for _ in 0..n {
        let k = RowKey::decode(&mut r)?;
        let s = RowState::decode(&mut r)?;
        rows.push((k, s));
    }
    Ok((header, rows))
}
