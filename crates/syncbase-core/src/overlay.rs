use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use crate::error::{Error, Result};
use crate::layer::MemLayer;
use crate::mutation::{
    apply_primitive_op, check_crdt_op, write_error, CommandRegistry, LocalWrite, MutationOp, PendingMutation, Route,
};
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
    /// Changes with `pending`.
    version: u64,
}

impl OptimisticOverlay {
    pub fn new() -> Self {
        Self {
            next_local_seq: 1,
            pending: Vec::new(),
            layer: MemLayer::new(),
            version: 0,
        }
    }

    pub fn pending(&self) -> &[PendingMutation] {
        &self.pending
    }

    /// Changes with every write that joins or leaves [`Self::pending`].
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Put saved writes back, in the order of their numbers. The next `rebase` shows them.
    pub fn restore(&mut self, mut saved: Vec<PendingMutation>) {
        saved.sort_by_key(|p| p.local_seq);
        self.next_local_seq = saved.last().map_or(1, |p| p.local_seq + 1);
        self.pending = saved;
        self.version += 1;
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
    /// `rebase`) and return them.
    pub fn drop_pending_where(&mut self, pred: impl Fn(&PendingMutation) -> bool) -> Vec<PendingMutation> {
        let (dropped, kept) = std::mem::take(&mut self.pending).into_iter().partition(pred);
        self.pending = kept;
        self.version += u64::from(!dropped.is_empty());
        dropped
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
    /// A write put back with the `local_seq` it had (`LocalWrite`) goes back to its place: before
    /// the pending writes with a higher number, which are replayed on top of it. New writes are
    /// numbered after it.
    ///
    /// Fails a write the server would refuse (`write_error`), and a command that expands to one.
    /// Atomic: on `Err`, `next_local_seq`, `pending`, and the layer are unchanged.
    pub fn push_local<F>(
        &mut self,
        client_event_id: String,
        write: impl Into<LocalWrite>,
        confirmed_head_seq: u64,
        schema: &SchemaDescriptor,
        commands: &CommandRegistry,
        base_lookup: F,
    ) -> Result<(PendingMutation, BTreeSet<RowKey>)>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        let LocalWrite { op, mut partition, route, scope_key, local_seq } = write.into();
        let local_seq = local_seq.unwrap_or(self.next_local_seq);
        if let Some(reason) = write_error(schema, &op) {
            return Err(Error::Validation(reason));
        }
        if let Some(Route { partition: named, data_partition }) = route {
            let key = op.row_key();
            let shown = match self.layer.row(&key) {
                Some(row) => Some(row),
                None => base_lookup(&key)?,
            };
            let shown = shown.filter(|row| !row.is_deleted()).and_then(|row| row.partition);
            if let (Some(named), Some(shown), MutationOp::Put { .. }) = (&named, &shown, &op) {
                if named != shown {
                    return Err(Error::Validation(format!(
                        "duplicate_id: {} '{}' already exists in partition '{shown}'", key.model, key.id
                    )));
                }
            }
            partition = named.or(shown).or(data_partition);
            if partition.is_none() {
                return Err(Error::Validation(format!(
                    "partition_required: a write to '{}' must name its partition: no row '{}' is loaded to take it from",
                    key.model, key.id
                )));
            }
        }
        let mut pending = PendingMutation {
            local_seq,
            client_event_id,
            op,
            partition,
            scope_key,
            rows: Vec::new(),
        };
        let eff_seq = confirmed_head_seq.saturating_add(local_seq);
        let at = self.pending.partition_point(|p| p.local_seq <= local_seq);
        let touched = if at == self.pending.len() {
            let staged = stage_one(&self.layer, &pending, eff_seq, schema, commands, true, &base_lookup)??;
            pending.rows = unnamed_rows(&pending.op, &staged);
            self.pending.push(pending.clone());
            commit_staged(&mut self.layer, staged, schema)
        } else {
            let (below, _) = replay(&self.pending[..at], confirmed_head_seq, schema, commands, &base_lookup)?;
            let staged = stage_one(&below, &pending, eff_seq, schema, commands, true, &base_lookup)??;
            pending.rows = unnamed_rows(&pending.op, &staged);
            let mut all = self.pending.clone();
            all.insert(at, pending.clone());
            let (layer, mut touched) = replay(&all, confirmed_head_seq, schema, commands, &base_lookup)?;
            touched.extend(self.layer.rows().keys().cloned());
            self.pending = all;
            self.layer = layer;
            touched
        };
        self.next_local_seq = self.next_local_seq.max(local_seq.saturating_add(1));
        self.version += 1;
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

        let (layer, written) = replay(&remaining, confirmed_head_seq, schema, commands, &base_lookup)?;
        touched.extend(written);
        self.version += u64::from(remaining.len() < self.pending.len());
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
        let (layer, _) = replay(&self.pending, confirmed_head_seq, schema, commands, &base_lookup)?;
        match layer.row(key) {
            Some(r) => Ok(Some(r)),
            None => base_lookup(key),
        }
    }
}

/// Rows produced by applying one pending mutation.
type Staged = BTreeMap<RowKey, RowState>;

/// The rows among `staged` that `op` does not name: those a command in it changed.
fn unnamed_rows(op: &MutationOp, staged: &Staged) -> Vec<RowKey> {
    fn named(op: &MutationOp, out: &mut BTreeSet<RowKey>) {
        out.insert(op.row_key());
        if let MutationOp::Batch { ops, .. } = op {
            ops.iter().for_each(|op| named(op, out));
        }
    }
    let mut own = BTreeSet::new();
    named(op, &mut own);
    staged.keys().filter(|key| !own.contains(*key)).cloned().collect()
}

/// The layer `pending` gives over the confirmed rows, and the rows it wrote. A write that no
/// longer applies to them is skipped.
fn replay<F>(
    pending: &[PendingMutation],
    confirmed_head_seq: u64,
    schema: &SchemaDescriptor,
    commands: &CommandRegistry,
    base_lookup: &F,
) -> Result<(MemLayer, BTreeSet<RowKey>)>
where
    F: Fn(&RowKey) -> Result<Option<RowState>>,
{
    let mut layer = MemLayer::new();
    let mut touched = BTreeSet::new();
    for p in pending {
        let eff_seq = confirmed_head_seq.saturating_add(p.local_seq);
        if let Ok(staged) = stage_one(&layer, p, eff_seq, schema, commands, false, base_lookup)? {
            touched.extend(commit_staged(&mut layer, staged, schema));
        }
    }
    Ok((layer, touched))
}

/// Expand and apply `op` against copies of the affected rows (resolved from
/// `layer`, else `base_lookup`) without mutating `layer`. The outer `Result`
/// carries read failures; the inner one carries command/validation failures.
/// A row that now belongs to another partition (two rows with one ID) keeps
/// the write out: their fields never mix.
/// `new`: the write was not accepted before, and so may still be refused.
fn stage_one<F>(
    layer: &MemLayer,
    pending: &PendingMutation,
    eff_seq: u64,
    schema: &SchemaDescriptor,
    commands: &CommandRegistry,
    new: bool,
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
    let PendingMutation { op, partition, .. } = pending;
    let foreign = |row: &RowState| {
        partition.as_ref().zip(row.partition.as_ref()).is_some_and(|(a, b)| a != b)
    };
    if partition.is_some() && resolve(&op.row_key())?.is_some_and(|row| !row.is_deleted() && foreign(&row)) {
        return Ok(Ok(Staged::new()));
    }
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
        if let Some(reason) = write_error(schema, prim) {
            return Ok(Err(Error::Validation(reason)));
        }
        if new {
            // Only builds that merge Yjs updates look at them.
            if let Err(e) = check_crdt_op(schema, prim, cfg!(feature = "yrs")) {
                return Ok(Err(e));
            }
        }
        let key = prim.row_key();
        if !staged.contains_key(&key) {
            let mut base = resolve(&key)?.unwrap_or_default();
            if foreign(&base) {
                if !base.is_deleted() {
                    continue;
                }
                base = RowState::default();
            }
            if partition.is_some() {
                base.partition.clone_from(partition);
            }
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
