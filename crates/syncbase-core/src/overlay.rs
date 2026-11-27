use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::mutation::{apply_primitive_op, CommandRegistry, MutationOp, PendingMutation};
use crate::value::{RowKey, RowState};

/// Optimistic local overlay sitting on top of confirmed authoritative state.
///
/// Instead of tracking SQLite inverse changesets, pending local mutations are
/// materialized into this overlay map. When a server batch arrives, the engine
/// simply clears this overlay, applies authoritative server events, drops
/// confirmed/rejected pending items, and replays the remaining pending items
/// (re-running semantic commands against the new authoritative state and
/// commutatively merging CRDT updates).
#[derive(Debug, Default)]
pub struct OptimisticOverlay {
    next_local_seq: u64,
    pending: Vec<PendingMutation>,
    rows: BTreeMap<RowKey, RowState>,
}

impl OptimisticOverlay {
    pub fn new() -> Self {
        Self {
            next_local_seq: 1,
            pending: Vec::new(),
            rows: BTreeMap::new(),
        }
    }

    pub fn pending(&self) -> &[PendingMutation] {
        &self.pending
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    pub fn overlay_rows(&self) -> &BTreeMap<RowKey, RowState> {
        &self.rows
    }

    pub fn get(&self, key: &RowKey) -> Option<&RowState> {
        self.rows.get(key)
    }

    pub fn clear_materialized(&mut self) {
        self.rows.clear();
    }

    /// Push a new local optimistic mutation, apply it into the overlay on top of
    /// `base_lookup`, and return the `(PendingMutation, changed_rows_and_fields)`.
    pub fn push_local<F>(
        &mut self,
        client_event_id: String,
        op: MutationOp,
        confirmed_head_seq: u64,
        commands: &CommandRegistry,
        base_lookup: F,
    ) -> Result<(PendingMutation, BTreeMap<RowKey, BTreeSet<String>>)>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        let local_seq = self.next_local_seq;
        self.next_local_seq += 1;
        let pending = PendingMutation {
            local_seq,
            client_event_id,
            op,
        };
        let eff_seq = confirmed_head_seq.saturating_add(local_seq);
        let touched = self.materialize_one(&pending.op, eff_seq, commands, &base_lookup)?;
        self.pending.push(pending.clone());
        Ok((pending, touched))
    }

    /// Drop confirmed or rejected pending items by `client_event_id`, clear the
    /// overlay, and replay all remaining pending mutations cleanly on top of the
    /// new confirmed state.
    pub fn rebase<F>(
        &mut self,
        confirmed_or_rejected_ids: &BTreeSet<String>,
        confirmed_head_seq: u64,
        commands: &CommandRegistry,
        base_lookup: F,
    ) -> Result<BTreeMap<RowKey, BTreeSet<String>>>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        // Remember every key previously present in the overlay so callers know
        // to refresh rows whose optimistic changes were dropped or reverted.
        let mut touched: BTreeMap<RowKey, BTreeSet<String>> = BTreeMap::new();
        for (k, r) in &self.rows {
            let entry = touched.entry(k.clone()).or_default();
            for f in r.fields.keys() {
                entry.insert(f.clone());
            }
            if r.deleted_at.is_some() {
                entry.insert("__deleted".to_string());
            }
        }

        self.pending
            .retain(|p| !confirmed_or_rejected_ids.contains(&p.client_event_id));
        self.rows.clear();

        let pending_snapshot = self.pending.clone();
        for p in &pending_snapshot {
            let eff_seq = confirmed_head_seq.saturating_add(p.local_seq);
            let sub_touched = self.materialize_one(&p.op, eff_seq, commands, &base_lookup)?;
            for (k, fields) in sub_touched {
                touched.entry(k).or_default().extend(fields);
            }
        }

        Ok(touched)
    }

    fn materialize_one<F>(
        &mut self,
        op: &MutationOp,
        eff_seq: u64,
        commands: &CommandRegistry,
        base_lookup: &F,
    ) -> Result<BTreeMap<RowKey, BTreeSet<String>>>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        let expanded: Vec<MutationOp> = match op {
            MutationOp::Command {
                name,
                model,
                id,
                payload,
                ..
            } => {
                let key = RowKey::new(model.clone(), id.clone());
                let current = self.resolve_row(&key, base_lookup)?;
                commands.execute(name, model, id, current.as_ref(), payload)?
            }
            other => vec![other.clone()],
        };

        let mut touched: BTreeMap<RowKey, BTreeSet<String>> = BTreeMap::new();
        for prim in &expanded {
            let key = prim.row_key();
            if !self.rows.contains_key(&key) {
                let base = base_lookup(&key)?.unwrap_or_default();
                self.rows.insert(key.clone(), base);
            }
            let row = self.rows.get_mut(&key).unwrap();
            let changed = apply_primitive_op(row, eff_seq, prim)?;
            touched.entry(key).or_default().extend(changed);
        }
        Ok(touched)
    }

    fn resolve_row<F>(&self, key: &RowKey, base_lookup: &F) -> Result<Option<RowState>>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        if let Some(r) = self.rows.get(key) {
            return Ok(Some(r.clone()));
        }
        base_lookup(key)
    }
}
