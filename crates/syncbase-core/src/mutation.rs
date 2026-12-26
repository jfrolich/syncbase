use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::schema::{FieldType, SchemaDescriptor};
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
        #[serde(default)]
        sync_groups: Option<Vec<String>>,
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
            | MutationOp::CrdtCheckpoint { sync_groups, .. }
            | MutationOp::Command { sync_groups, .. }
            | MutationOp::Batch { sync_groups, .. } => sync_groups.as_deref(),
        }
    }
}

/// Why `id` cannot be a row's ID, if it cannot. One spelling only, or one UUID could name two rows.
fn row_id_error(id: &str) -> Option<String> {
    let valid = id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => matches!(b, b'0'..=b'9' | b'a'..=b'f'),
        });
    (!valid).then(|| {
        let id: String = id.chars().take(64).collect();
        format!("invalid row ID '{id}': it must be a UUID, lowercase and with dashes")
    })
}

/// Why no row may take `op`, a new write, if it may not. Events of the log are not new.
pub fn write_error(schema: &SchemaDescriptor, op: &MutationOp) -> Option<String> {
    let documents = |model: &str| {
        let fields = schema.get_model(model).into_iter().flat_map(|m| &m.fields);
        fields.filter(|f| f.field_type == FieldType::Crdt)
    };
    if let Some(reason) = row_id_error(&op.row_key().id) {
        return Some(reason);
    }
    match op {
        MutationOp::Batch { ops, .. } => ops.iter().find_map(|op| write_error(schema, op)),
        // The engine replaces the value of a field that holds no CRDT state, whatever it is for.
        MutationOp::CrdtUpdate { model, field, .. } | MutationOp::CrdtCheckpoint { model, field, .. } => {
            let declared = documents(model).any(|f| f.name == *field);
            (!declared).then(|| format!("invalid CRDT field: '{model}.{field}' is not one"))
        }
        // A plain value would replace the document, with every edit in it.
        MutationOp::Put { model, fields, .. } | MutationOp::Patch { model, fields, .. } => {
            let document = documents(model).find(|f| fields.contains_key(&f.name))?;
            Some(format!("invalid write: '{model}.{}' is a CRDT field, which takes only CRDT updates", document.name))
        }
        MutationOp::Delete { .. } | MutationOp::Command { .. } => None,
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
    /// Sequencer partition that committed this event (partitioned workspaces).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_id: Option<String>,
}

impl CommittedEvent {
    /// Event without partition metadata.
    pub fn new(seq: u64, client_event_id: Option<String>, op: MutationOp) -> Self {
        Self {
            seq,
            client_event_id,
            op,
            sync_groups: None,
            partition_id: None,
        }
    }
}

/// A local optimistic mutation waiting for server confirmation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingMutation {
    pub local_seq: u64,
    pub client_event_id: String,
    pub op: MutationOp,
    /// The partition the write goes to, in a partitioned workspace. Rows of another one never
    /// show it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    /// The room the write goes to instead of the workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_key: Option<String>,
    /// Rows a command in `op` changed here that `op` does not name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rows: Vec<RowKey>,
}

/// An unconfirmed write the engine gave up, and why.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DroppedWrite {
    #[serde(flatten)]
    pub write: PendingMutation,
    pub error: String,
}

/// How to find the partition of a write to a model whose writes must name one: the partition
/// the app named, else that of the row the write's view shows, else what the row's data gives (a
/// new row, or one stored without a partition). A write that has none is refused.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Route {
    #[serde(default)]
    pub partition: Option<String>,
    #[serde(default)]
    pub data_partition: Option<String>,
}

/// A local write: `partition` is known already, or `route` finds it.
#[derive(Debug, Clone)]
pub struct LocalWrite {
    pub op: MutationOp,
    pub partition: Option<String>,
    pub route: Option<Route>,
    pub scope_key: Option<String>,
    /// The number the write had when it was first applied (a saved write put back): it takes its
    /// old place among the pending writes. `None`: a new write, after all others.
    pub local_seq: Option<u64>,
}

impl LocalWrite {
    /// A write as a host sends it: a `MutationOp`, with beside its fields `route` when it must
    /// name its partition, or the `partition` and `localSeq` it was given when it was first
    /// applied, and the `scopeKey` of a room's write.
    pub fn from_json(json: &str) -> serde_json::Result<Self> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Routed {
            route: Option<Route>,
            partition: Option<String>,
            scope_key: Option<String>,
            local_seq: Option<u64>,
        }
        let op = serde_json::from_str(json)?;
        if !["\"route\"", "\"partition\"", "\"scopeKey\"", "\"localSeq\""].iter().any(|name| json.contains(name)) {
            return Ok(Self::from(op));
        }
        let Routed { route, partition, scope_key, local_seq } = serde_json::from_str(json)?;
        Ok(Self { op, partition, route, scope_key, local_seq })
    }
}

impl From<MutationOp> for LocalWrite {
    fn from(op: MutationOp) -> Self {
        Self { op, partition: None, route: None, scope_key: None, local_seq: None }
    }
}

impl From<PendingMutation> for LocalWrite {
    fn from(p: PendingMutation) -> Self {
        Self { op: p.op, partition: p.partition, route: None, scope_key: p.scope_key, local_seq: None }
    }
}

/// Pluggable CRDT compaction hook. The default keeps updates appended cleanly;
/// apps using Yjs/Loro/Automerge can supply a merger to collapse update logs
/// into a single checkpoint during compaction. An error fails the compaction, now
/// and each time it is tried: for updates that cannot be merged, leave `state` as it is.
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

/// Canonical built-in CRDT codec name: lowercase with `-` mapped to `_`
/// (`"pn-counter"` -> `"pn_counter"`).
pub fn normalize_crdt_codec(codec: &str) -> String {
    codec.trim().to_ascii_lowercase().replace('-', "_")
}

/// Schema-aware merger that folds update logs of built-in CRDT fields
/// (`pn_counter`, `lww_set`, `fractional_order`, and `yrs` with the `yrs`
/// feature) into a single checkpoint during compaction. Fields without a
/// known `crdt_codec` keep `AppendOnlyCrdtMerger` behavior.
#[derive(Debug, Clone, Copy)]
pub struct BuiltInCrdtMerger<'a> {
    schema: &'a SchemaDescriptor,
}

impl<'a> BuiltInCrdtMerger<'a> {
    pub fn new(schema: &'a SchemaDescriptor) -> Self {
        Self { schema }
    }

    /// Normalized codec declared for `(model, field)`, if any.
    pub fn codec_for(&self, model: &str, field: &str) -> Option<String> {
        self.schema
            .get_model(model)?
            .fields
            .iter()
            .find(|f| f.name == field)?
            .crdt_codec
            .as_deref()
            .map(normalize_crdt_codec)
    }
}

/// Whether a new write may store the CRDT bytes that `op` holds: bytes that the
/// field's codec cannot read would stay in the row for good, and no reader could
/// use them. Any bytes may go in for a codec that is not built in. `yjs`: also
/// look at Yjs updates. What a command writes is not known yet.
pub fn check_crdt_op(schema: &SchemaDescriptor, op: &MutationOp, yjs: bool) -> Result<()> {
    let (model, field, bytes, what) = match op {
        MutationOp::CrdtUpdate { model, field, update, .. } => (model, field, update, "update"),
        MutationOp::CrdtCheckpoint { model, field, checkpoint, .. } => (model, field, checkpoint, "checkpoint"),
        MutationOp::Batch { ops, .. } => return ops.iter().try_for_each(|op| check_crdt_op(schema, op, yjs)),
        _ => return Ok(()),
    };
    let Some(codec) = BuiltInCrdtMerger::new(schema).codec_for(model, field) else { return Ok(()) };
    let fine = match codec.as_str() {
        "pn_counter" | "lww_set" | "fractional_order" => crate::crdt::is_builtin_update(&codec, bytes),
        "yrs" if yjs && !bytes.is_empty() => match crate::yjs::check_update(bytes) {
            Err(e @ crate::yjs::YjsError::ClientId) => return Err(e.into()),
            read => read.is_ok(),
        },
        _ => true,
    };
    if fine {
        return Ok(());
    }
    Err(Error::Validation(format!("invalid CRDT {what}: the bytes for '{model}.{field}' are not of codec '{codec}'")))
}

/// Refuse an update with a client id over 32 bits, also from a server: `yrs`
/// before 0.25 cut such an id off, and so could change the text of another
/// client. Damaged updates go in, as not every server looks at them.
fn check_yjs<'u>(schema: &SchemaDescriptor, model: &str, field: &str, mut updates: impl Iterator<Item = &'u [u8]>) -> Result<()> {
    if BuiltInCrdtMerger::new(schema).codec_for(model, field).as_deref() == Some("yrs")
        && updates.any(crate::yjs::has_large_client_id)
    {
        return Err(crate::yjs::YjsError::ClientId.into());
    }
    Ok(())
}

/// Whether the Yjs updates of a primitive op from a server may be stored.
pub(crate) fn check_yjs_op(schema: &SchemaDescriptor, op: &MutationOp) -> Result<()> {
    match op {
        MutationOp::CrdtUpdate { model, field, update, .. } => check_yjs(schema, model, field, std::iter::once(&update[..])),
        MutationOp::CrdtCheckpoint { model, field, checkpoint, .. } => check_yjs(schema, model, field, std::iter::once(&checkpoint[..])),
        _ => Ok(()),
    }
}

/// [`check_yjs_op`] for a row from elsewhere.
#[cfg(feature = "yrs")]
pub(crate) fn check_yjs_row(schema: &SchemaDescriptor, model: &str, row: &RowState) -> Result<()> {
    row.fields.iter().try_for_each(|(field, entry)| match &entry.value {
        FieldValue::Crdt(state) => {
            let updates = state.updates.iter().map(|(_, u)| &u[..]);
            check_yjs(schema, model, field, updates.chain([&state.checkpoint[..]]))
        }
        _ => Ok(()),
    })
}

/// The checkpoint and every update in seq order, without empty ones, which say nothing.
fn fold_inputs(state: &mut CrdtFieldState) -> Vec<Vec<u8>> {
    state.updates.sort();
    state.updates.dedup();
    let mut inputs = Vec::with_capacity(state.updates.len() + 1);
    inputs.push(state.checkpoint.clone());
    inputs.extend(state.updates.iter().map(|(_, u)| u.clone()));
    inputs.retain(|u| !u.is_empty());
    inputs
}

impl CrdtMerger for BuiltInCrdtMerger<'_> {
    fn compact(&self, model: &str, field: &str, state: &mut CrdtFieldState) -> Result<()> {
        let codec = self.codec_for(model, field).unwrap_or_default();
        let yjs = cfg!(feature = "yrs") && codec == "yrs";
        if !yjs && !matches!(codec.as_str(), "pn_counter" | "lww_set" | "fractional_order") {
            return AppendOnlyCrdtMerger.compact(model, field, state);
        }
        if state.updates.is_empty() {
            return Ok(());
        }
        let inputs = fold_inputs(state);
        let merged = if yjs {
            crate::yjs::merge_updates(&inputs).ok()
        } else {
            crate::crdt::merge_builtin_crdt(&codec, &inputs).ok()
        };
        // A store can hold bytes that nothing can merge, from before they were
        // refused or from a server that takes them. The field keeps all of it
        // then: a checkpoint without them would say that it has them.
        if let Some(checkpoint) = merged {
            state.checkpoint = checkpoint;
            state.updates.clear();
        }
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
#[derive(Default, Clone)]
pub struct CommandRegistry {
    handlers: BTreeMap<String, Arc<dyn CommandHandler>>,
}

impl CommandRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, name: impl Into<String>, handler: impl CommandHandler + 'static) {
        self.handlers.insert(name.into(), Arc::new(handler));
    }

    pub fn contains(&self, name: &str) -> bool {
        self.handlers.contains_key(name)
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

    /// Expand an op into an ordered list of primitive ops (no `Command`s, no
    /// `Batch`es), each targeting its own `row_key()`.
    ///
    /// `Command`s run against the current row state; inside a `Batch`, ops run
    /// sequentially and later commands see the effect of earlier inner ops at
    /// `seq` (rows resolve from a scratch copy, else `lookup`). Inner ops may
    /// target any row. When a `Batch` has `sync_groups`, they are assigned to
    /// its primary `(model, id)` if the batch touched it, otherwise to every
    /// touched row whose ops carried no explicit groups.
    pub fn expand<F>(&self, op: &MutationOp, seq: u64, lookup: &F) -> Result<Vec<MutationOp>>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        // A put, patch or delete applies to any row without error: it
        // expands to itself, and its row need not be read to check it.
        if matches!(op, MutationOp::Put { .. } | MutationOp::Patch { .. } | MutationOp::Delete { .. }) {
            return Ok(vec![op.clone()]);
        }
        let mut scratch: BTreeMap<RowKey, RowState> = BTreeMap::new();
        let mut out = Vec::new();
        self.expand_into(op, seq, lookup, &mut scratch, &mut out, 0)?;
        Ok(out)
    }

    fn expand_into<F>(
        &self,
        op: &MutationOp,
        seq: u64,
        lookup: &F,
        scratch: &mut BTreeMap<RowKey, RowState>,
        out: &mut Vec<MutationOp>,
        depth: usize,
    ) -> Result<()>
    where
        F: Fn(&RowKey) -> Result<Option<RowState>>,
    {
        if depth > 32 {
            return Err(Error::Validation("mutation nesting too deep".into()));
        }
        match op {
            MutationOp::Command {
                name,
                model,
                id,
                payload,
                ..
            } => {
                let key = op.row_key();
                let current = match scratch.get(&key) {
                    Some(r) => Some(r.clone()),
                    None => lookup(&key)?,
                }
                .filter(|row| !row.incomplete);
                for prim in self.execute(name, model, id, current.as_ref(), payload)? {
                    if let MutationOp::Command { name: inner, .. } = &prim {
                        return Err(Error::Validation(format!(
                            "command '{name}' returned nested command '{inner}'"
                        )));
                    }
                    self.expand_into(&prim, seq, lookup, scratch, out, depth + 1)?;
                }
            }
            MutationOp::Batch {
                model,
                id,
                ops,
                sync_groups,
            } => {
                let start = out.len();
                for inner in ops {
                    self.expand_into(inner, seq, lookup, scratch, out, depth + 1)?;
                }
                if let Some(groups) = sync_groups {
                    let primary = RowKey::new(model.clone(), id.clone());
                    let mut touched: BTreeMap<RowKey, bool> = BTreeMap::new();
                    for prim in &out[start..] {
                        let explicit = prim.sync_groups().is_some_and(|g| !g.is_empty());
                        *touched.entry(prim.row_key()).or_default() |= explicit;
                    }
                    let targets: Vec<RowKey> = if touched.contains_key(&primary) {
                        vec![primary]
                    } else {
                        touched
                            .into_iter()
                            .filter(|(_, explicit)| !explicit)
                            .map(|(k, _)| k)
                            .collect()
                    };
                    for key in targets {
                        let assign = MutationOp::Patch {
                            model: key.model,
                            id: key.id,
                            fields: BTreeMap::new(),
                            sync_groups: Some(groups.clone()),
                        };
                        push_expanded(assign, seq, lookup, scratch, out)?;
                    }
                }
            }
            prim => push_expanded(prim.clone(), seq, lookup, scratch, out)?,
        }
        Ok(())
    }
}

fn push_expanded<F>(
    prim: MutationOp,
    seq: u64,
    lookup: &F,
    scratch: &mut BTreeMap<RowKey, RowState>,
    out: &mut Vec<MutationOp>,
) -> Result<()>
where
    F: Fn(&RowKey) -> Result<Option<RowState>>,
{
    let key = prim.row_key();
    if !scratch.contains_key(&key) {
        let base = lookup(&key)?.unwrap_or_default();
        scratch.insert(key.clone(), base);
    }
    apply_primitive_op(scratch.get_mut(&key).expect("scratch row"), seq, &prim)?;
    out.push(prim);
    Ok(())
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
/// A `Batch` passed here directly must only touch this row (inner `Command`s
/// are rejected); engines flatten batches with `CommandRegistry::expand` first. Only `Put` (re)creates a row; `Patch`/`CrdtUpdate` after a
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
            row.incomplete = false;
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
                // A newer scalar replaced this update already.
                Some(scalar) if scalar.seq > seq => return Ok(()),
                scalar => {
                    let mut state = CrdtFieldState::default();
                    if let Some(scalar) = scalar {
                        state.cover_scalar(scalar.seq, seq);
                    }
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
            let mut incoming = CrdtFieldState {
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
                Some(scalar) if scalar.seq > seq => return Ok(()),
                scalar => {
                    // Written after the scalar, so it replaces it, whatever it
                    // says it covers (a client's first checkpoint says 0).
                    if let Some(scalar) = scalar {
                        let covered = scalar.seq.min(seq.saturating_sub(1));
                        incoming.checkpoint_covered_seq = covered.max(*covered_seq);
                    }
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
