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
}

impl MutationOp {
    pub fn row_key(&self) -> RowKey {
        match self {
            MutationOp::Put { model, id, .. }
            | MutationOp::Patch { model, id, .. }
            | MutationOp::Delete { model, id, .. }
            | MutationOp::CrdtUpdate { model, id, .. }
            | MutationOp::CrdtCheckpoint { model, id, .. }
            | MutationOp::Command { model, id, .. } => RowKey::new(model.clone(), id.clone()),
        }
    }

    pub fn sync_groups(&self) -> Option<&[String]> {
        match self {
            MutationOp::Put { sync_groups, .. } => Some(sync_groups),
            MutationOp::Patch { sync_groups, .. }
            | MutationOp::Delete { sync_groups, .. }
            | MutationOp::CrdtUpdate { sync_groups, .. }
            | MutationOp::Command { sync_groups, .. } => sync_groups.as_deref(),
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
        state.updates.sort_by_key(|(seq, _)| *seq);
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
}

/// Apply a primitive (non-Command) `MutationOp` at `seq` onto a row map.
/// Returns the set of changed field names (plus `"__deleted"` on delete).
pub fn apply_primitive_op(
    row: &mut RowState,
    seq: u64,
    op: &MutationOp,
) -> Result<Vec<String>> {
    let mut changed = Vec::new();
    row.updated_seq = row.updated_seq.max(seq);

    match op {
        MutationOp::Put {
            fields,
            sync_groups,
            ..
        } => {
            // Re-creating a deleted row clears tombstone if seq is newer.
            if let Some(del) = row.deleted_at {
                if seq > del {
                    row.deleted_at = None;
                }
            }
            if !sync_groups.is_empty() {
                row.sync_groups = sync_groups.iter().cloned().collect::<BTreeSet<_>>();
            }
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
        MutationOp::Patch {
            fields,
            sync_groups,
            ..
        } => {
            if let Some(groups) = sync_groups {
                row.sync_groups = groups.iter().cloned().collect();
            }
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
        MutationOp::Delete { sync_groups, .. } => {
            if let Some(groups) = sync_groups {
                row.sync_groups = groups.iter().cloned().collect();
            }
            let replace = match row.deleted_at {
                None => true,
                Some(d) => seq >= d,
            };
            if replace {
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
                row.sync_groups = groups.iter().cloned().collect();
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
            match row.fields.get_mut(field) {
                Some(FieldEntry {
                    seq: fseq,
                    value: FieldValue::Crdt(state),
                }) => {
                    state.checkpoint = checkpoint.clone();
                    state.updates.retain(|(s, _)| *s > *covered_seq);
                    *fseq = (*fseq).max(seq);
                }
                _ => {
                    row.fields.insert(
                        field.clone(),
                        FieldEntry {
                            seq,
                            value: FieldValue::Crdt(CrdtFieldState {
                                checkpoint: checkpoint.clone(),
                                updates: Vec::new(),
                            }),
                        },
                    );
                }
            }
            changed.push(field.clone());
        }
        MutationOp::Command { name, .. } => {
            return Err(Error::Validation(format!(
                "command '{name}' must be expanded via CommandRegistry before applying"
            )));
        }
    }

    Ok(changed)
}
