use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use crate::error::{Error, Result};
use crate::layer::MemLayer;
use crate::mutation::{apply_primitive_op, CommandRegistry, MutationOp, PendingMutation};
use crate::schema::SchemaDescriptor;
use crate::value::{RowBytes, RowKey, RowState};

/// Optimistic local overlay sitting as the top `MemLayer` of the engine's merged
/// LSM read path.
///
/// Pending local mutations are materialized into an indexed `MemLayer` (primary
/// rows + secondary posting-list indexes + sync-group postings), so every read
/// path (point lookups, range scans, secondary index queries, sync-group scans)
/// sees unconfirmed edits automatically. When a server batch arrives, the engine
/// clears this layer, applies authoritative server events, drops confirmed or
/// rejected pending items, and replays the remaining pending items cleanly.
#[derive(Debug, Default, Clone)]
pub struct OptimisticOverlay {
    next_local_seq: u64,
    pending: Vec<PendingMutation>,
    layer: MemLayer,
}

impl OptimisticOverlay {
    pub fn new() -> Self {
        Self {
            next_local_seq: 1,
            pending: Vec::new(),
            layer: MemLayer::new(),
        }
    }

    pub fn pending(&self) -> &[PendingMutation] {
        &self.pending
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Underlying indexed `MemLayer` plugged into `ReadView` at the top of the LSM stack.
    pub fn layer(&self) -> &MemLayer {
        &self.layer
    }

    pub fn overlay_rows(&self) -> &BTreeMap<RowKey, RowBytes> {
        self.layer.rows()
    }

    pub fn get(&self, key: &RowKey) -> Option<RowState> {
        self.layer.row(key)
    }

    /// Drop pending mutations matching `pred` (the layer is rebuilt on the next
    /// `rebase`). Returns how many were dropped.
    pub fn drop_pending_where(&mut self, pred: impl Fn(&PendingMutation) -> bool) -> usize {
        let before = self.pending.len();
        self.pending.retain(|p| !pred(p));
        before - self.pending.len()
    }

    /// Rebuild the layer's postings for a new schema.
    pub fn reindex(&mut self, schema: &SchemaDescriptor) {
        self.layer.reindex(schema);
    }

    pub fn clear_materialized(&mut self) {
        self.layer.clear();
    }

    /// Push a new local optimistic mutation, apply it into the indexed overlay
    /// layer on top of `base_lookup`, and return `(PendingMutation, changed_rows_and_fields)`.
    ///
    /// Atomic: on `Err`, `next_local_seq`, `pending`, and the layer are unchanged.
    pub fn push_local<F>(
        &mut self,
        client_event_id: String,
        op: MutationOp,
        confirmed_head_seq: u64,
        schema: &SchemaDescriptor,
        commands: &CommandRegistry,
        base_lookup: F,
    ) -> Result<(PendingMutation, BTreeSet<RowKey>)>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        let local_seq = self.next_local_seq;
        let pending = PendingMutation {
            local_seq,
            client_event_id,
            op,
        };
        let eff_seq = confirmed_head_seq.saturating_add(local_seq);
        let staged = stage_one(&self.layer, &pending.op, eff_seq, commands, Some(schema), &base_lookup)??;
        let touched = commit_staged(&mut self.layer, staged, schema);
        self.next_local_seq += 1;
        self.pending.push(pending.clone());
        Ok((pending, touched))
    }

    /// Drop confirmed or rejected pending items by `client_event_id` and rebuild
    /// the overlay layer (rows + postings) from scratch by replaying the
    /// remaining pending mutations on top of the new confirmed state.
    ///
    /// A pending mutation that no longer applies (e.g. its command now fails
    /// against the new confirmed state) is skipped from the materialized layer
    /// but stays in `pending` until the server confirms or rejects it, so
    /// rebase only fails if `base_lookup` itself fails.
    pub fn rebase<F>(
        &mut self,
        confirmed_or_rejected_ids: &BTreeSet<String>,
        confirmed_head_seq: u64,
        schema: &SchemaDescriptor,
        commands: &CommandRegistry,
        base_lookup: F,
    ) -> Result<BTreeSet<RowKey>>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        // Remember every key previously present in the overlay so callers know
        // to refresh rows whose optimistic changes were dropped or reverted.
        let mut touched: BTreeSet<RowKey> = self.layer.rows().keys().cloned().collect();

        let remaining: Vec<PendingMutation> = self
            .pending
            .iter()
            .filter(|p| !confirmed_or_rejected_ids.contains(&p.client_event_id))
            .cloned()
            .collect();

        let mut layer = MemLayer::new();
        for p in &remaining {
            let eff_seq = confirmed_head_seq.saturating_add(p.local_seq);
            // Inner `Err`: stale against the new confirmed state, skip it.
            if let Ok(staged) = stage_one(&layer, &p.op, eff_seq, commands, None, &base_lookup)? {
                touched.extend(commit_staged(&mut layer, staged, schema));
            }
        }

        self.pending = remaining;
        self.layer = layer;
        Ok(touched)
    }

    /// Row `key` with every pending write replayed over the confirmed rows
    /// `base_lookup` names, without changing this overlay: a server answer's
    /// row shown under this view's pending writes (RFC 0004 section 6.8).
    /// `None` when the replayed row does not exist.
    pub fn replay_key<F>(
        &self,
        key: &RowKey,
        confirmed_head_seq: u64,
        schema: &SchemaDescriptor,
        commands: &CommandRegistry,
        base_lookup: F,
    ) -> Result<Option<RowState>>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        let mut layer = MemLayer::new();
        for p in &self.pending {
            let eff_seq = confirmed_head_seq.saturating_add(p.local_seq);
            if let Ok(staged) = stage_one(&layer, &p.op, eff_seq, commands, None, &base_lookup)? {
                commit_staged(&mut layer, staged, schema);
            }
        }
        match layer.row(key) {
            Some(r) => Ok(Some(r)),
            None => base_lookup(key),
        }
    }
}

/// Refuse an op that would store a Yjs update nothing can merge. Only builds
/// that merge Yjs updates look at them.
pub(crate) fn check_incoming(schema: Option<&SchemaDescriptor>, op: &MutationOp) -> Result<()> {
    match schema {
        Some(schema) if cfg!(feature = "yrs") => crate::mutation::check_yjs_op(schema, op),
        _ => Ok(()),
    }
}

/// Rows produced by applying one pending mutation.
type Staged = BTreeMap<RowKey, RowState>;

/// Expand and apply `op` against copies of the affected rows (resolved from
/// `layer`, else `base_lookup`) without mutating `layer`. The outer `Result`
/// carries read failures; the inner one carries command/validation failures.
/// `incoming` is the schema when `op` is new, and so may still be refused.
fn stage_one<F>(
    layer: &MemLayer,
    op: &MutationOp,
    eff_seq: u64,
    commands: &CommandRegistry,
    incoming: Option<&SchemaDescriptor>,
    base_lookup: &F,
) -> Result<Result<Staged>>
where
    F: Fn(&RowKey) -> Result<Option<RowState>>,
{
    let resolve = |key: &RowKey| -> Result<Option<RowState>> {
        match layer.row(key) {
            Some(r) => Ok(Some(r)),
            None => base_lookup(key),
        }
    };
    // Remember read failures so they abort (outer `Err`) instead of being
    // reported as a stale command (inner `Err`).
    let read_err: RefCell<Option<Error>> = RefCell::new(None);
    let tracked = |key: &RowKey| -> Result<Option<RowState>> {
        resolve(key).map_err(|e| {
            let msg = e.to_string();
            read_err.borrow_mut().get_or_insert(e);
            Error::Storage(msg)
        })
    };
    let expanded = match commands.expand(op, eff_seq, &tracked) {
        Ok(ops) => ops,
        Err(e) => {
            return match read_err.into_inner() {
                Some(read) => Err(read),
                None => Ok(Err(e)),
            }
        }
    };

    let mut staged: Staged = BTreeMap::new();
    for prim in &expanded {
        if let Err(e) = check_incoming(incoming, prim) {
            return Ok(Err(e));
        }
        let key = prim.row_key();
        if !staged.contains_key(&key) {
            let base = resolve(&key)?.unwrap_or_default();
            staged.insert(key.clone(), base);
        }
        let row = staged.get_mut(&key).expect("staged row");
        match apply_primitive_op(row, eff_seq, prim) {
            Ok(_) => {}
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(Ok(staged))
}

fn commit_staged(
    layer: &mut MemLayer,
    staged: Staged,
    schema: &SchemaDescriptor,
) -> BTreeSet<RowKey> {
    let mut touched = BTreeSet::new();
    for (key, row) in staged {
        layer.upsert(key.clone(), row, schema);
        touched.insert(key);
    }
    touched
}
