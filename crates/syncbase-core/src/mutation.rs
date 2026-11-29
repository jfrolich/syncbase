use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::value::{CrdtFieldState, FieldEntry, FieldValue, RowKey, RowState, Value};

/// An atomic mutation operation inside the sync log.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum MutationOp {
    /// Insert or replace fields on a row (creates row if absent).
    Put {
        model: String,
        id: String,
        fields: BTreeMap<String, Value>,
        #[serde(default)]
        sync_groups: Vec<String>,
    },
    /// Per-field LWW patch on an existing (or newly created) row.
    Patch {
        model: String,
        id: String,
        fields: BTreeMap<String, Value>,
        #[serde(default)]
        sync_groups: Option<Vec<String>>,
    },
    /// Tombstone delete at this sequence number.
    Delete {
        model: String,
        id: String,
        #[serde(default)]
        sync_groups: Option<Vec<String>>,
    },
    /// Commutative binary CRDT update appended to a CRDT field (never LWW-overwritten).
    CrdtUpdate {
        model: String,
        id: String,
        field: String,
        update: Vec<u8>,
        #[serde(default)]
        sync_groups: Option<Vec<String>>,
    },
    /// Compacted CRDT checkpoint replacing updates up to `covered_seq`.
    CrdtCheckpoint {
        model: String,
        id: String,
        field: String,
        checkpoint: Vec<u8>,
        covered_seq: u64,
    },
    /// Named semantic command re-executed deterministically during optimistic replay
    /// and authoritatively on the Sequencer.
    Command {
        name: String,
        model: String,
        id: String,
        payload: Value,
        #[serde(default)]
        sync_groups: Option<Vec<String>>,
    },
    /// Several ops on the same row applied atomically at one `seq` (e.g. a
    /// coalesced client write). `sync_groups`, when set, applies to the row.
    Batch {
        model: String,
        id: String,
        ops: Vec<MutationOp>,
        #[serde(default)]
        sync_groups: Option<Vec<String>>,
    },
}

impl MutationOp {
    pub fn row_key(&self) -> RowKey {
        match self {
            MutationOp::Put { model, id, .. }
            | MutationOp::Patch { model, id, .. }
            | MutationOp::Delete { model, id, .. }
            | MutationOp::CrdtUpdate { model, id, .. }
            | MutationOp::CrdtCheckpoint { model, id, .. }
            | MutationOp::Command { model, id, .. }
            | MutationOp::Batch { model, id, .. } => RowKey::new(model.clone(), id.clone()),
        }
    }

    pub fn sync_groups(&self) -> Option<&[String]> {
        match self {
            MutationOp::Put { sync_groups, .. } => Some(sync_groups),
            MutationOp::Patch { sync_groups, .. }
            | MutationOp::Delete { sync_groups, .. }
            | MutationOp::CrdtUpdate { sync_groups, .. }
            | MutationOp::Command { sync_groups, .. }
            | MutationOp::Batch { sync_groups, .. } => sync_groups.as_deref(),
            MutationOp::CrdtCheckpoint { .. } => None,
        }
    }
}

/// An event committed to the authoritative workspace log with a global `seq`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommittedEvent {
    pub seq: u64,
    pub client_event_id: Option<String>,
    pub op: MutationOp,
    /// Row sync groups resolved by the Sequencer at commit time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_groups: Option<Vec<String>>,
    /// Additional client event ids folded into this event by write coalescing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesced_client_event_ids: Option<Vec<String>>,
    /// Sequencer partition that committed this event (partitioned workspaces).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_id: Option<String>,
}

impl CommittedEvent {
    /// Event without coalescing/partition metadata.
    pub fn new(seq: u64, client_event_id: Option<String>, op: MutationOp) -> Self {
        Self {
            seq,
            client_event_id,
            op,
            sync_groups: None,
            coalesced_client_event_ids: None,
            partition_id: None,
        }
    }

    /// Every client event id this event confirms (primary + coalesced).
    pub fn confirmed_client_ids(&self) -> impl Iterator<Item = &String> {
        self.client_event_id
            .iter()
            .chain(self.coalesced_client_event_ids.iter().flatten())
    }
}

/// A local optimistic mutation waiting for server confirmation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingMutation {
    pub local_seq: u64,
    pub client_event_id: String,
    pub op: MutationOp,
}

/// Pluggable CRDT compaction hook. The default keeps updates appended cleanly;
/// apps using Yjs/Loro/Automerge can supply a merger to collapse update logs
/// into a single checkpoint during compaction.
pub trait CrdtMerger: Send + Sync {
    fn compact(&self, model: &str, field: &str, state: &mut CrdtFieldState) -> Result<()>;
}

/// Default merger that preserves all updates in sequence order without
/// requiring knowledge of the external CRDT binary format.
#[derive(Debug, Default, Clone, Copy)]
pub struct AppendOnlyCrdtMerger;

impl CrdtMerger for AppendOnlyCrdtMerger {
    fn compact(&self, _model: &str, _field: &str, state: &mut CrdtFieldState) -> Result<()> {
        state.updates.sort();
        state.updates.dedup();
        Ok(())
    }
}

/// Deterministic command handler executed both optimistically on clients and
/// authoritatively on the Sequencer.
pub trait CommandHandler: Send + Sync {
    /// Given the current state of the target row (if any) and the command
    /// payload, return the concrete primitive `MutationOp`s to apply.
    fn execute(
        &self,
        model: &str,
        id: &str,
        current: Option<&RowState>,
        payload: &Value,
    ) -> Result<Vec<MutationOp>>;
}

/// Registry of named semantic commands.
#[derive(Default)]
pub struct CommandRegistry {
    handlers: BTreeMap<String, Box<dyn CommandHandler>>,
}

impl CommandRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, name: impl Into<String>, handler: impl CommandHandler + 'static) {
        self.handlers.insert(name.into(), Box::new(handler));
    }

    pub fn execute(
        &self,
        name: &str,
        model: &str,
        id: &str,
        current: Option<&RowState>,
        payload: &Value,
    ) -> Result<Vec<MutationOp>> {
        let handler = self
            .handlers
            .get(name)
            .ok_or_else(|| Error::UnknownCommand(name.to_string()))?;
        handler.execute(model, id, current, payload)
    }

    /// Expand an op into primitive ops against `current` (the row state the op
    /// targets). `Command`s are executed; `Batch` inner commands are executed
    /// sequentially against a scratch copy that already includes earlier inner
    /// ops at `seq`, and the result stays a single same-row `Batch`.
    pub fn expand(
        &self,
        op: &MutationOp,
        current: Option<&RowState>,
        seq: u64,
    ) -> Result<Vec<MutationOp>> {
        match op {
            MutationOp::Command {
                name,
                model,
                id,
                payload,
                ..
            } => self.execute(name, model, id, current, payload),
            MutationOp::Batch {
                model,
                id,
                ops,
                sync_groups,
            } => {
                if !ops.iter().any(|o| matches!(o, MutationOp::Command { .. } | MutationOp::Batch { .. })) {
                    return Ok(vec![op.clone()]);
                }
                let mut scratch = current.cloned().unwrap_or_default();
                let mut prims = Vec::with_capacity(ops.len());
                for inner in ops {
                    for prim in self.expand(inner, Some(&scratch), seq)? {
                        apply_primitive_op(&mut scratch, seq, &prim)?;
                        prims.push(prim);
                    }
                }
                Ok(vec![MutationOp::Batch {
                    model: model.clone(),
                    id: id.clone(),
                    ops: prims,
                    sync_groups: sync_groups.clone(),
                }])
            }
            other => Ok(vec![other.clone()]),
        }
    }
}

/// Assign `groups` to the row if `seq` is at least as new as the current assignment.
pub(crate) fn assign_sync_groups(row: &mut RowState, seq: u64, groups: &[String]) {
    if seq >= row.sync_groups_seq {
        row.sync_groups = groups.iter().cloned().collect::<BTreeSet<_>>();
        row.sync_groups_seq = seq;
    }
}

fn apply_scalar_fields(
    row: &mut RowState,
    seq: u64,
    fields: &BTreeMap<String, Value>,
    changed: &mut Vec<String>,
) {
    for (k, v) in fields {
        let replace = match row.fields.get(k) {
            None => true,
            Some(existing) => seq >= existing.seq,
        };
        if replace {
            row.fields.insert(
                k.clone(),
                FieldEntry {
                    seq,
                    value: FieldValue::Scalar(v.clone()),
                },
            );
            changed.push(k.clone());
        }
    }
}

/// Apply a primitive (non-Command) `MutationOp` at `seq` onto a row map.
/// Returns the set of changed field names (plus `"__deleted"` on delete).
///
/// `Batch` ops are applied in order (inner `Command`s are rejected; expand
/// them first). Only `Put` (re)creates a row; `Patch`/`CrdtUpdate` after a
/// tombstone update fields but leave the row deleted.
pub fn apply_primitive_op(
    row: &mut RowState,
    seq: u64,
    op: &MutationOp,
) -> Result<Vec<String>> {
    let mut changed = Vec::new();
    apply_primitive_into(row, seq, op, &mut changed)?;
    Ok(changed)
}

fn apply_primitive_into(
    row: &mut RowState,
    seq: u64,
    op: &MutationOp,
    changed: &mut Vec<String>,
) -> Result<()> {
    row.updated_seq = row.updated_seq.max(seq);

    match op {
        MutationOp::Put {
            fields,
            sync_groups,
            ..
        } => {
            row.recreated_seq = row.recreated_seq.max(seq);
            if row.deleted_at.is_some_and(|d| seq > d) {
                row.deleted_at = None;
                changed.push("__deleted".to_string());
            }
            if !sync_groups.is_empty() {
                assign_sync_groups(row, seq, sync_groups);
            }
            apply_scalar_fields(row, seq, fields, changed);
        }
        MutationOp::Patch {
            fields,
            sync_groups,
            ..
        } => {
            if let Some(groups) = sync_groups {
                assign_sync_groups(row, seq, groups);
            }
            apply_scalar_fields(row, seq, fields, changed);
        }
        MutationOp::Delete { sync_groups, .. } => {
            if let Some(groups) = sync_groups {
                assign_sync_groups(row, seq, groups);
            }
            if seq >= row.recreated_seq && row.deleted_at.is_none_or(|d| seq >= d) {
                row.deleted_at = Some(seq);
                changed.push("__deleted".to_string());
            }
        }
        MutationOp::CrdtUpdate {
            field,
            update,
            sync_groups,
            ..
        } => {
            if let Some(groups) = sync_groups {
                assign_sync_groups(row, seq, groups);
            }
            match row.fields.get_mut(field) {
                Some(FieldEntry {
                    seq: fseq,
                    value: FieldValue::Crdt(state),
                }) => {
                    state.push_update(seq, update.clone());
                    *fseq = (*fseq).max(seq);
                }
                _ => {
                    let mut state = CrdtFieldState::default();
                    state.push_update(seq, update.clone());
                    row.fields.insert(
                        field.clone(),
                        FieldEntry {
                            seq,
                            value: FieldValue::Crdt(state),
                        },
                    );
                }
            }
            changed.push(field.clone());
        }
        MutationOp::CrdtCheckpoint {
            field,
            checkpoint,
            covered_seq,
            ..
        } => {
            let incoming = CrdtFieldState {
                checkpoint: checkpoint.clone(),
                checkpoint_covered_seq: *covered_seq,
                updates: Vec::new(),
            };
            match row.fields.get_mut(field) {
                Some(FieldEntry {
                    seq: fseq,
                    value: FieldValue::Crdt(state),
                }) => {
                    state.merge_from(&incoming);
                    *fseq = (*fseq).max(seq);
                }
                _ => {
                    row.fields.insert(
                        field.clone(),
                        FieldEntry {
                            seq,
                            value: FieldValue::Crdt(incoming),
                        },
                    );
                }
            }
            changed.push(field.clone());
        }
        MutationOp::Batch {
            model,
            id,
            ops,
            sync_groups,
        } => {
            for inner in ops {
                let key = inner.row_key();
                if key.model != *model || key.id != *id {
                    return Err(Error::Validation(format!(
                        "batch for {model}/{id} contains op for {}/{}",
                        key.model, key.id
                    )));
                }
                apply_primitive_into(row, seq, inner, changed)?;
            }
            if let Some(groups) = sync_groups {
                assign_sync_groups(row, seq, groups);
            }
        }
        MutationOp::Command { name, .. } => {
            return Err(Error::Validation(format!(
                "command '{name}' must be expanded via CommandRegistry before applying"
            )));
        }
    }

    Ok(())
}
