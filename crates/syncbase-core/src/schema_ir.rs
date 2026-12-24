//! Canonical language-neutral `SchemaIR` (`schema.ir.json`, produced by
//! `compileSchemaToIR` in `packages/schema/src/schema.ts`) plus evaluators for
//! sync-group templates and declarative commands that match the TS codegen.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};

use crate::error::{Error, Result};
use crate::mutation::MutationOp;
use crate::value::{FieldEntry, FieldValue, RowKey, RowState, Value};

fn default_one_u32() -> u32 {
    1
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScalarKind {
    String,
    Int,
    Float,
    Bool,
    Json,
    Enum,
    Ref,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinCrdtKind {
    Yjs,
    FractionalOrder,
    PnCounter,
    LwwSet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IrLoadStrategy {
    Instant,
    Partial,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldIR {
    pub name: String,
    pub kind: ScalarKind,
    pub indexed: bool,
    pub optional: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_value: Option<Json>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enum_values: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_model: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CrdtFieldIR {
    pub name: String,
    pub codec: BuiltinCrdtKind,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HasManyIR {
    pub name: String,
    pub target: String,
    pub foreign_key: String,
    pub load: IrLoadStrategy,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelIR {
    pub name: String,
    pub load_strategy: IrLoadStrategy,
    pub sync_groups: Vec<String>,
    pub fields: Vec<FieldIR>,
    #[serde(default)]
    pub crdt_fields: Vec<CrdtFieldIR>,
    #[serde(default)]
    pub has_many: Vec<HasManyIR>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CommandOpIR {
    Increment {
        field: String,
        by_payload_field: String,
    },
    Set {
        field: String,
        from_payload_field: String,
    },
    SetAdd {
        field: String,
        from_payload_field: String,
    },
    SetRemove {
        field: String,
        from_payload_field: String,
    },
    Append {
        field: String,
        from_payload_field: String,
    },
    ServerOnly,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CommandIR {
    pub name: String,
    pub model: String,
    pub payload: Vec<FieldIR>,
    pub op: CommandOpIR,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MigrationCastKind {
    String,
    Int,
    Float,
    Bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MigrationStepIR {
    AddField {
        model: String,
        field: String,
        default_value: Json,
    },
    RenameField {
        model: String,
        from: String,
        to: String,
    },
    DropField {
        model: String,
        field: String,
    },
    CastField {
        model: String,
        field: String,
        to_kind: MigrationCastKind,
    },
    RenameModel {
        from: String,
        to: String,
    },
    DropModel {
        model: String,
    },
    RecomputeSyncGroups {
        model: String,
        templates: Vec<String>,
    },
    Reindex {
        model: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationIR {
    pub from_version: u32,
    pub to_version: u32,
    pub steps: Vec<MigrationStepIR>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaIR {
    pub ir_version: u32,
    pub schema_version: u32,
    #[serde(default = "default_one_u32")]
    pub min_client_version: u32,
    pub schema_hash: String,
    pub models: Vec<ModelIR>,
    pub commands: Vec<CommandIR>,
    #[serde(default)]
    pub migrations: Vec<MigrationIR>,
}

impl SchemaIR {
    pub fn from_json(json: &str) -> Result<Self> {
        let ir: SchemaIR =
            serde_json::from_str(json).map_err(|e| Error::Serialization(e.to_string()))?;
        if ir.ir_version != 1 {
            return Err(Error::Validation(format!(
                "unsupported SchemaIR irVersion {}",
                ir.ir_version
            )));
        }
        Ok(ir)
    }

    pub fn model(&self, name: &str) -> Option<&ModelIR> {
        self.models.iter().find(|m| m.name == name)
    }

    pub fn command(&self, name: &str) -> Option<&CommandIR> {
        self.commands.iter().find(|c| c.name == name)
    }
}

/// JS `String(value)` for JSON values.
fn js_string(v: Option<&Json>) -> String {
    match v {
        None => "undefined".to_string(),
        Some(Json::Null) => "null".to_string(),
        Some(Json::Bool(b)) => b.to_string(),
        Some(Json::Number(n)) => js_number_string(n.as_f64().unwrap_or(f64::NAN)),
        Some(Json::String(s)) => s.clone(),
        Some(Json::Array(items)) => items
            .iter()
            .map(|i| match i {
                Json::Null => String::new(),
                other => js_string(Some(other)),
            })
            .collect::<Vec<_>>()
            .join(","),
        Some(Json::Object(_)) => "[object Object]".to_string(),
    }
}

fn js_number_string(n: f64) -> String {
    if n.is_nan() {
        "NaN".into()
    } else if n.is_infinite() {
        if n > 0.0 { "Infinity" } else { "-Infinity" }.into()
    } else if n == n.trunc() && n.abs() < 1e21 {
        format!("{}", n as i128)
    } else {
        format!("{n}")
    }
}

/// JS `Number(value)` for JSON values (NaN when not numeric).
fn js_number(v: Option<&Json>) -> f64 {
    match v {
        None => f64::NAN,
        Some(Json::Null) => 0.0,
        Some(Json::Bool(b)) => f64::from(u8::from(*b)),
        Some(Json::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
        Some(Json::String(s)) => {
            let t = s.trim();
            if t.is_empty() {
                0.0
            } else {
                t.parse::<f64>().unwrap_or(f64::NAN)
            }
        }
        Some(Json::Array(a)) if a.is_empty() => 0.0,
        Some(Json::Array(a)) if a.len() == 1 => {
            js_number(Some(&Json::String(js_string(a.first()))))
        }
        Some(_) => f64::NAN,
    }
}

fn json_number(n: f64) -> Result<Json> {
    if n.fract() == 0.0 && n.abs() <= 9_007_199_254_740_991.0 {
        return Ok(Json::from(n as i64));
    }
    serde_json::Number::from_f64(n)
        .map(Json::Number)
        .ok_or_else(|| Error::Validation(format!("increment produced non-finite number {n}")))
}

/// Interpolate `{field}` placeholders in sync-group templates (e.g.
/// `"team:{teamId}"`) from a row object, like the generated TS
/// `` `team:${row.teamId}` ``. Missing fields render as `undefined`, as in TS.
pub fn eval_sync_groups<S: AsRef<str>>(templates: &[S], row: &Json) -> Vec<String> {
    templates
        .iter()
        .map(|tpl| {
            let tpl = tpl.as_ref();
            let mut out = String::with_capacity(tpl.len());
            let mut rest = tpl;
            while let Some(start) = rest.find('{') {
                let after = &rest[start + 1..];
                let name_len = after
                    .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .unwrap_or(after.len());
                if name_len > 0 && after[name_len..].starts_with('}') {
                    out.push_str(&rest[..start]);
                    out.push_str(&js_string(row.get(&after[..name_len])));
                    rest = &after[name_len + 1..];
                } else {
                    out.push_str(&rest[..=start]);
                    rest = after;
                }
            }
            out.push_str(rest);
            out
        })
        .collect()
}

/// Evaluate a declarative command op against the current row (a JSON object
/// of field values, or `None` if absent) and the command payload, returning the
/// fields to patch. `serverOnly` commands return `None` (no optimistic patch).
/// Semantics follow the generated TS command bodies in `codegen.ts`.
pub fn eval_declarative_command(
    cmd: &CommandOpIR,
    current_row: Option<&Json>,
    payload: &Json,
) -> Result<Option<Map<String, Json>>> {
    let current = |field: &str| current_row.and_then(|r| r.get(field));
    let (field, value) = match cmd {
        CommandOpIR::ServerOnly => return Ok(None),
        CommandOpIR::Increment {
            field,
            by_payload_field,
        } => {
            let prev = match current(field) {
                None | Some(Json::Null) => 0.0,
                Some(v) => js_number(Some(v)),
            };
            let next = prev + js_number(payload.get(by_payload_field));
            (field, json_number(next)?)
        }
        CommandOpIR::Set {
            field,
            from_payload_field,
        } => (
            field,
            payload
                .get(from_payload_field)
                .cloned()
                .unwrap_or(Json::Null),
        ),
        CommandOpIR::SetAdd {
            field,
            from_payload_field,
        } => {
            let mut items = match current(field) {
                Some(Json::Array(items)) => items.clone(),
                _ => Vec::new(),
            };
            let item = payload
                .get(from_payload_field)
                .cloned()
                .unwrap_or(Json::Null);
            if !items.contains(&item) {
                items.push(item);
            }
            (field, Json::Array(items))
        }
        CommandOpIR::SetRemove {
            field,
            from_payload_field,
        } => {
            let item = payload
                .get(from_payload_field)
                .cloned()
                .unwrap_or(Json::Null);
            let items = match current(field) {
                Some(Json::Array(items)) => items.iter().filter(|x| **x != item).cloned().collect(),
                _ => Vec::new(),
            };
            (field, Json::Array(items))
        }
        CommandOpIR::Append {
            field,
            from_payload_field,
        } => {
            let prev = match current(field) {
                None | Some(Json::Null) => String::new(),
                Some(v) => js_string(Some(v)),
            };
            (
                field,
                Json::String(prev + &js_string(payload.get(from_payload_field))),
            )
        }
    };
    let mut patch = Map::new();
    patch.insert(field.clone(), value);
    Ok(Some(patch))
}

fn json_to_value(v: &Json) -> Value {
    match v {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(*b),
        Json::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::I64(i)
            } else {
                Value::F64(n.as_f64().unwrap_or(0.0))
            }
        }
        Json::String(s) => Value::String(s.clone()),
        Json::Array(_) | Json::Object(_) => Value::Json(v.to_string()),
    }
}

fn value_to_json(v: &Value) -> Json {
    match v {
        Value::Null => Json::Null,
        Value::Bool(b) => Json::Bool(*b),
        Value::I64(i) => Json::from(*i),
        Value::F64(f) => serde_json::Number::from_f64(*f)
            .map(Json::Number)
            .unwrap_or(Json::Null),
        Value::String(s) => Json::String(s.clone()),
        Value::Bytes(b) => Json::String(
            b.iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>(),
        ),
        Value::Json(j) => serde_json::from_str(j).unwrap_or_else(|_| Json::String(j.clone())),
    }
}

fn cast_value(v: &Value, to_kind: MigrationCastKind) -> Value {
    match to_kind {
        MigrationCastKind::String => match v {
            Value::Null => Value::Null,
            Value::String(s) => Value::String(s.clone()),
            other => Value::String(js_string(Some(&value_to_json(other)))),
        },
        MigrationCastKind::Int => match v {
            Value::Null => Value::Null,
            Value::I64(i) => Value::I64(*i),
            Value::F64(f) => Value::I64(f.trunc() as i64),
            Value::Bool(b) => Value::I64(if *b { 1 } else { 0 }),
            Value::String(s) => s
                .trim()
                .parse::<f64>()
                .map(|f| Value::I64(f.trunc() as i64))
                .unwrap_or(Value::I64(0)),
            _ => Value::I64(0),
        },
        MigrationCastKind::Float => match v {
            Value::Null => Value::Null,
            Value::F64(f) => Value::F64(*f),
            Value::I64(i) => Value::F64(*i as f64),
            Value::Bool(b) => Value::F64(if *b { 1.0 } else { 0.0 }),
            Value::String(s) => s
                .trim()
                .parse::<f64>()
                .map(Value::F64)
                .unwrap_or(Value::F64(0.0)),
            _ => Value::F64(0.0),
        },
        MigrationCastKind::Bool => match v {
            Value::Null => Value::Null,
            Value::Bool(b) => Value::Bool(*b),
            Value::I64(i) => Value::Bool(*i != 0),
            Value::F64(f) => Value::Bool(*f != 0.0 && !f.is_nan()),
            Value::String(s) => {
                let t = s.trim().to_ascii_lowercase();
                Value::Bool(!(t.is_empty() || t == "false" || t == "0"))
            }
            _ => Value::Bool(true),
        },
    }
}

fn select_migration_chain(
    migrations: &[MigrationIR],
    from_version: u32,
    to_version: u32,
) -> Result<Vec<&MigrationIR>> {
    if from_version == to_version {
        return Ok(Vec::new());
    }
    if from_version > to_version {
        return Err(Error::Validation(format!(
            "cannot downgrade schema from v{from_version} to v{to_version}"
        )));
    }
    let mut chain = Vec::new();
    let mut cur = from_version;
    while cur < to_version {
        let next_ver = migrations
            .iter()
            // A step to the same or an older version makes no progress.
            .filter(|m| m.from_version == cur && m.to_version > cur && m.to_version <= to_version)
            .map(|m| m.to_version)
            .max()
            .ok_or_else(|| {
                Error::Validation(format!(
                    "no declarative migration path from schema v{from_version} to v{to_version} (stuck at v{cur})"
                ))
            })?;
        for m in migrations
            .iter()
            .filter(|m| m.from_version == cur && m.to_version == next_ver)
        {
            chain.push(m);
        }
        cur = next_ver;
    }
    Ok(chain)
}

fn row_scalar_json(key: &RowKey, row: &RowState) -> Json {
    let mut map = Map::new();
    map.insert("id".into(), Json::String(key.id.clone()));
    for (name, entry) in &row.fields {
        if let FieldValue::Scalar(v) = &entry.value {
            map.insert(name.clone(), value_to_json(v));
        }
    }
    Json::Object(map)
}

/// Apply declarative `MigrationIR` steps to transform a single `(RowKey, RowState)`
/// from `from_version` to `to_version`. Returns `Ok(None)` if the row's model was
/// dropped by `DropModel`.
pub fn migrate_row(
    mut key: RowKey,
    mut row: RowState,
    from_version: u32,
    to_version: u32,
    migrations: &[MigrationIR],
) -> Result<Option<(RowKey, RowState)>> {
    if from_version == to_version {
        return Ok(Some((key, row)));
    }
    let chain = select_migration_chain(migrations, from_version, to_version)?;
    for mig in chain {
        for step in &mig.steps {
            match step {
                MigrationStepIR::AddField {
                    model,
                    field,
                    default_value,
                } => {
                    if key.model == *model && !row.fields.contains_key(field) {
                        row.fields.insert(
                            field.clone(),
                            FieldEntry {
                                seq: row.updated_seq,
                                value: FieldValue::Scalar(json_to_value(default_value)),
                            },
                        );
                    }
                }
                MigrationStepIR::RenameField { model, from, to } => {
                    if key.model == *model && from != to {
                        if let Some(old_entry) = row.fields.remove(from) {
                            let should_replace = row
                                .fields
                                .get(to)
                                .map(|existing| old_entry.seq > existing.seq)
                                .unwrap_or(true);
                            if should_replace {
                                row.fields.insert(to.clone(), old_entry);
                            }
                        }
                    }
                }
                MigrationStepIR::DropField { model, field } => {
                    if key.model == *model {
                        row.fields.remove(field);
                    }
                }
                MigrationStepIR::CastField {
                    model,
                    field,
                    to_kind,
                } => {
                    if key.model == *model {
                        if let Some(entry) = row.fields.get_mut(field) {
                            if let FieldValue::Scalar(v) = &entry.value {
                                entry.value = FieldValue::Scalar(cast_value(v, *to_kind));
                            }
                        }
                    }
                }
                MigrationStepIR::RenameModel { from, to } => {
                    if key.model == *from {
                        key.model = to.clone();
                    }
                }
                MigrationStepIR::DropModel { model } => {
                    if key.model == *model {
                        return Ok(None);
                    }
                }
                MigrationStepIR::RecomputeSyncGroups { model, templates } => {
                    if key.model == *model && !row.is_tombstone() {
                        let json_row = row_scalar_json(&key, &row);
                        let groups: BTreeSet<String> = eval_sync_groups(templates, &json_row)
                            .into_iter()
                            .filter(|g| !g.is_empty() && !g.contains("undefined"))
                            .collect();
                        row.sync_groups = groups;
                    }
                }
                MigrationStepIR::Reindex { .. } => {
                    // Handled when SegmentBuilder / MemLayer rebuilds posting lists.
                }
            }
        }
    }
    Ok(Some((key, row)))
}

/// Migrate a batch of `(RowKey, RowState)` pairs from `from_version` to `to_version`.
pub fn migrate_rows(
    rows: Vec<(RowKey, RowState)>,
    from_version: u32,
    to_version: u32,
    migrations: &[MigrationIR],
) -> Result<Vec<(RowKey, RowState)>> {
    if from_version == to_version {
        return Ok(rows);
    }
    let mut out = Vec::with_capacity(rows.len());
    for (k, r) in rows {
        // The engine's internal models (`__sb_*`) are not the app's: they never migrate.
        if k.model.starts_with("__sb_") {
            out.push((k, r));
            continue;
        }
        if let Some(migrated) = migrate_row(k, r, from_version, to_version, migrations)? {
            out.push(migrated);
        }
    }
    Ok(out)
}

/// Upgrade an offline/in-flight `MutationOp` written under `from_version` so it
/// replays cleanly against `to_version`. Returns `Ok(None)` if the target model
/// was dropped or all patched fields were dropped.
///
/// `Batch` ops migrate each inner op; the batch's own `model` follows model
/// renames, inner ops that migrate to `None` are dropped, and the batch is
/// dropped when its model is dropped or no inner op survives.
pub fn migrate_mutation_op(
    op: MutationOp,
    from_version: u32,
    to_version: u32,
    migrations: &[MigrationIR],
) -> Result<Option<MutationOp>> {
    if from_version == to_version {
        return Ok(Some(op));
    }
    if let MutationOp::Batch {
        model,
        id,
        ops,
        sync_groups,
    } = op
    {
        let probe = MutationOp::Delete {
            model,
            id,
            sync_groups: None,
        };
        let Some(MutationOp::Delete { model, id, .. }) =
            migrate_single_op(probe, from_version, to_version, migrations)?
        else {
            return Ok(None);
        };
        let mut migrated = Vec::with_capacity(ops.len());
        for inner in ops {
            if let Some(m) = migrate_mutation_op(inner, from_version, to_version, migrations)? {
                migrated.push(m);
            }
        }
        if migrated.is_empty() {
            return Ok(None);
        }
        return Ok(Some(MutationOp::Batch {
            model,
            id,
            ops: migrated,
            sync_groups,
        }));
    }
    migrate_single_op(op, from_version, to_version, migrations)
}

fn migrate_single_op(
    mut op: MutationOp,
    from_version: u32,
    to_version: u32,
    migrations: &[MigrationIR],
) -> Result<Option<MutationOp>> {
    let chain = select_migration_chain(migrations, from_version, to_version)?;
    for mig in chain {
        for step in &mig.steps {
            match step {
                MigrationStepIR::RenameModel { from, to } => match &mut op {
                    MutationOp::Put { model, .. }
                    | MutationOp::Patch { model, .. }
                    | MutationOp::Delete { model, .. }
                    | MutationOp::CrdtUpdate { model, .. }
                    | MutationOp::CrdtCheckpoint { model, .. }
                    | MutationOp::Command { model, .. }
                    | MutationOp::Batch { model, .. } => {
                        if model == from {
                            *model = to.clone();
                        }
                    }
                },
                MigrationStepIR::DropModel { model: dropped } => {
                    if op.row_key().model == *dropped {
                        return Ok(None);
                    }
                }
                MigrationStepIR::AddField {
                    model: target,
                    field,
                    default_value,
                } => {
                    if let MutationOp::Put { model, fields, .. } = &mut op {
                        if model == target && !fields.contains_key(field) {
                            fields.insert(field.clone(), json_to_value(default_value));
                        }
                    }
                }
                MigrationStepIR::RenameField {
                    model: target,
                    from,
                    to,
                } => match &mut op {
                    MutationOp::Put { model, fields, .. }
                    | MutationOp::Patch { model, fields, .. } => {
                        if model == target && from != to {
                            if let Some(val) = fields.remove(from) {
                                fields.entry(to.clone()).or_insert(val);
                            }
                        }
                    }
                    MutationOp::CrdtUpdate { model, field, .. }
                    | MutationOp::CrdtCheckpoint { model, field, .. }
                        if model == target && field == from =>
                    {
                        *field = to.clone();
                    }
                    _ => {}
                },
                MigrationStepIR::DropField {
                    model: target,
                    field: dropped_field,
                } => match &mut op {
                    MutationOp::Put { model, fields, .. } => {
                        if model == target {
                            fields.remove(dropped_field);
                        }
                    }
                    MutationOp::Patch { model, fields, .. } => {
                        if model == target {
                            fields.remove(dropped_field);
                            if fields.is_empty() {
                                return Ok(None);
                            }
                        }
                    }
                    MutationOp::CrdtUpdate { model, field, .. }
                    | MutationOp::CrdtCheckpoint { model, field, .. }
                        if model == target && field == dropped_field =>
                    {
                        return Ok(None);
                    }
                    _ => {}
                },
                MigrationStepIR::CastField {
                    model: target,
                    field,
                    to_kind,
                } => match &mut op {
                    MutationOp::Put { model, fields, .. }
                    | MutationOp::Patch { model, fields, .. }
                        if model == target =>
                    {
                        if let Some(val) = fields.get_mut(field) {
                            *val = cast_value(val, *to_kind);
                        }
                    }
                    _ => {}
                },
                MigrationStepIR::RecomputeSyncGroups { .. } | MigrationStepIR::Reindex { .. } => {}
            }
        }
    }
    Ok(Some(op))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const IR: &str = r#"{
      "irVersion": 1, "schemaVersion": 2, "schemaHash": "deadbeef",
      "models": [{
        "name": "Issue", "loadStrategy": "instant", "syncGroups": ["team:{teamId}", "all"],
        "fields": [
          {"name": "teamId", "kind": "ref", "indexed": true, "optional": false, "refModel": "Team"},
          {"name": "status", "kind": "enum", "indexed": false, "optional": false, "enumValues": ["todo", "done"], "defaultValue": "todo"}
        ],
        "crdtFields": [{"name": "rank", "codec": "fractional_order"}],
        "hasMany": []
      }],
      "commands": [
        {"name": "bump", "model": "Issue", "payload": [{"name": "by", "kind": "int", "indexed": false, "optional": false}],
         "op": {"kind": "increment", "field": "votes", "byPayloadField": "by"}},
        {"name": "close", "model": "Issue", "payload": [], "op": {"kind": "serverOnly"}}
      ]
    }"#;

    #[test]
    fn parses_schema_ir() {
        let ir = SchemaIR::from_json(IR).unwrap();
        let issue = ir.model("Issue").unwrap();
        assert_eq!(issue.crdt_fields[0].codec, BuiltinCrdtKind::FractionalOrder);
        assert_eq!(issue.fields[1].default_value, Some(json!("todo")));
        assert_eq!(
            ir.command("bump").unwrap().op,
            CommandOpIR::Increment {
                field: "votes".into(),
                by_payload_field: "by".into()
            }
        );
        assert_eq!(ir.command("close").unwrap().op, CommandOpIR::ServerOnly);
        let round: SchemaIR = serde_json::from_str(&serde_json::to_string(&ir).unwrap()).unwrap();
        assert_eq!(round, ir);
    }

    #[test]
    fn evaluates_sync_group_templates() {
        let row = json!({"id": "i1", "teamId": "t9", "n": 3});
        assert_eq!(
            eval_sync_groups(
                &["team:{teamId}", "issue:{id}/{n}", "{missing}", "x{y"],
                &row
            ),
            vec!["team:t9", "issue:i1/3", "undefined", "x{y"]
        );
    }

    #[test]
    fn evaluates_declarative_commands() {
        let inc = CommandOpIR::Increment {
            field: "votes".into(),
            by_payload_field: "by".into(),
        };
        let row = json!({"votes": 2, "tags": ["a"], "log": "x"});
        let p = eval_declarative_command(&inc, Some(&row), &json!({"by": 3}))
            .unwrap()
            .unwrap();
        assert_eq!(p["votes"], json!(5));
        let p = eval_declarative_command(&inc, None, &json!({"by": 0.5}))
            .unwrap()
            .unwrap();
        assert_eq!(p["votes"], json!(0.5));
        assert!(eval_declarative_command(&inc, None, &json!({"by": "x"})).is_err());

        let set = CommandOpIR::Set {
            field: "status".into(),
            from_payload_field: "s".into(),
        };
        let p = eval_declarative_command(&set, Some(&row), &json!({"s": "done"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["status"], json!("done"));

        let add = CommandOpIR::SetAdd {
            field: "tags".into(),
            from_payload_field: "t".into(),
        };
        let p = eval_declarative_command(&add, Some(&row), &json!({"t": "b"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["tags"], json!(["a", "b"]));
        let p = eval_declarative_command(&add, Some(&row), &json!({"t": "a"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["tags"], json!(["a"]));

        let rm = CommandOpIR::SetRemove {
            field: "tags".into(),
            from_payload_field: "t".into(),
        };
        let p = eval_declarative_command(&rm, Some(&row), &json!({"t": "a"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["tags"], json!([]));

        let app = CommandOpIR::Append {
            field: "log".into(),
            from_payload_field: "s".into(),
        };
        let p = eval_declarative_command(&app, Some(&row), &json!({"s": 1}))
            .unwrap()
            .unwrap();
        assert_eq!(p["log"], json!("x1"));
        let p = eval_declarative_command(&app, None, &json!({"s": "y"}))
            .unwrap()
            .unwrap();
        assert_eq!(p["log"], json!("y"));

        assert_eq!(
            eval_declarative_command(&CommandOpIR::ServerOnly, None, &json!({})).unwrap(),
            None
        );
    }

    #[test]
    fn migrates_rows_and_pending_ops_across_versions() {
        use std::collections::BTreeMap;

        let migrations = vec![
            MigrationIR {
                from_version: 1,
                to_version: 2,
                steps: vec![
                    MigrationStepIR::RenameField {
                        model: "Todo".into(),
                        from: "label".into(),
                        to: "title".into(),
                    },
                    MigrationStepIR::CastField {
                        model: "Todo".into(),
                        field: "priority".into(),
                        to_kind: MigrationCastKind::Int,
                    },
                    MigrationStepIR::AddField {
                        model: "Todo".into(),
                        field: "archived".into(),
                        default_value: json!(false),
                    },
                    MigrationStepIR::DropField {
                        model: "Todo".into(),
                        field: "legacy".into(),
                    },
                    MigrationStepIR::RecomputeSyncGroups {
                        model: "Todo".into(),
                        templates: vec!["team:{teamId}".into()],
                    },
                ],
            },
            MigrationIR {
                from_version: 2,
                to_version: 3,
                steps: vec![
                    MigrationStepIR::RenameModel {
                        from: "Todo".into(),
                        to: "Task".into(),
                    },
                    MigrationStepIR::DropModel {
                        model: "TempNote".into(),
                    },
                ],
            },
        ];

        let mut row = RowState {
            updated_seq: 5,
            ..Default::default()
        };
        row.fields.insert(
            "label".into(),
            FieldEntry {
                seq: 5,
                value: FieldValue::Scalar(Value::String("Ship migrations".into())),
            },
        );
        row.fields.insert(
            "priority".into(),
            FieldEntry {
                seq: 5,
                value: FieldValue::Scalar(Value::String("3".into())),
            },
        );
        row.fields.insert(
            "teamId".into(),
            FieldEntry {
                seq: 5,
                value: FieldValue::Scalar(Value::String("eng".into())),
            },
        );
        row.fields.insert(
            "legacy".into(),
            FieldEntry {
                seq: 5,
                value: FieldValue::Scalar(Value::String("old".into())),
            },
        );

        let (mkey, mrow) = migrate_row(RowKey::new("Todo", "t1"), row, 1, 3, &migrations)
            .unwrap()
            .expect("row kept");
        assert_eq!(mkey, RowKey::new("Task", "t1"));
        assert_eq!(
            mrow.scalar_field("title"),
            Some(&Value::String("Ship migrations".into()))
        );
        assert_eq!(mrow.scalar_field("priority"), Some(&Value::I64(3)));
        assert_eq!(mrow.scalar_field("archived"), Some(&Value::Bool(false)));
        assert!(!mrow.fields.contains_key("label"));
        assert!(!mrow.fields.contains_key("legacy"));
        assert!(mrow.sync_groups.contains("team:eng"));

        assert!(
            migrate_row(
                RowKey::new("TempNote", "n1"),
                RowState::default(),
                1,
                3,
                &migrations
            )
            .unwrap()
            .is_none()
        );

        // Migrate a v1 queued Patch mutation up to v3.
        let mut patch_fields = BTreeMap::new();
        patch_fields.insert("label".into(), Value::String("Offline edit".into()));
        patch_fields.insert("priority".into(), Value::String("2".into()));
        patch_fields.insert("legacy".into(), Value::String("drop-me".into()));
        let op = MutationOp::Patch {
            model: "Todo".into(),
            id: "t1".into(),
            fields: patch_fields,
            sync_groups: None,
        };
        let upgraded = migrate_mutation_op(op, 1, 3, &migrations)
            .unwrap()
            .expect("op kept");
        match upgraded {
            MutationOp::Patch { model, fields, .. } => {
                assert_eq!(model, "Task");
                assert_eq!(fields.get("title"), Some(&Value::String("Offline edit".into())));
                assert_eq!(fields.get("priority"), Some(&Value::I64(2)));
                assert!(!fields.contains_key("legacy"));
            }
            other => panic!("expected Patch, got {other:?}"),
        }
    }

    /// A migration to its own or an older version was followed forever.
    #[test]
    fn a_migration_that_makes_no_progress_is_no_path() {
        let step = |from_version, to_version| MigrationIR { from_version, to_version, steps: Vec::new() };
        let op = || MutationOp::Delete { model: "Task".into(), id: "1".into(), sync_groups: None };
        for chain in [vec![step(1, 1)], vec![step(1, 2), step(2, 1)], vec![step(1, 0), step(0, 1)]] {
            let err = migrate_mutation_op(op(), 1, 3, &chain).expect_err("no path");
            assert!(matches!(err, Error::Validation(_)), "{err}");
        }
        assert!(migrate_mutation_op(op(), 1, 3, &[step(1, 1), step(1, 3)]).unwrap().is_some());
    }

    #[test]
    fn migrate_batch_op_renames_model_and_inner_fields() {
        let migrations = vec![MigrationIR {
            from_version: 1,
            to_version: 2,
            steps: vec![
                MigrationStepIR::RenameModel {
                    from: "Task".into(),
                    to: "Todo".into(),
                },
                MigrationStepIR::RenameField {
                    model: "Todo".into(),
                    from: "label".into(),
                    to: "title".into(),
                },
                MigrationStepIR::DropField {
                    model: "Todo".into(),
                    field: "legacy".into(),
                },
            ],
        }];
        let patch = |field: &str| MutationOp::Patch {
            model: "Task".into(),
            id: "1".into(),
            fields: [(field.to_string(), Value::I64(1))].into(),
            sync_groups: None,
        };
        let op = MutationOp::Batch {
            model: "Task".into(),
            id: "1".into(),
            ops: vec![patch("label"), patch("legacy")],
            sync_groups: Some(vec!["g".into()]),
        };
        match migrate_mutation_op(op, 1, 2, &migrations).unwrap().unwrap() {
            MutationOp::Batch {
                model,
                ops,
                sync_groups,
                ..
            } => {
                assert_eq!(model, "Todo");
                assert_eq!(ops.len(), 1);
                assert_eq!(ops[0].row_key().model, "Todo");
                assert!(matches!(&ops[0], MutationOp::Patch { fields, .. } if fields.contains_key("title")));
                assert_eq!(sync_groups, Some(vec!["g".into()]));
            }
            other => panic!("expected batch, got {other:?}"),
        }
        let only_dropped = MutationOp::Batch {
            model: "Task".into(),
            id: "1".into(),
            ops: vec![patch("legacy")],
            sync_groups: None,
        };
        assert!(migrate_mutation_op(only_dropped, 1, 2, &migrations).unwrap().is_none());
    }
}
