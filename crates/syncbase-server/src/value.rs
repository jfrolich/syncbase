//! Request and response bodies as the TypeScript client sends and reads
//! them, over [`WireValue`]: JSON text (`application/json`, bytes as
//! `{"__u8":[...]}`) and `SBW1` frames (`application/x-syncbase-bin`) both
//! decode to one, and every response is built as one and then encoded in the
//! format the request accepts.
//!
//! Client values are plain JS values; the engine's are tagged [`Value`]s.
//! The conversions follow `packages/client`: `scalarToRustValue` for row
//! fields, `jsValueToWireValue` for query values, `wireValueToJsValue` and
//! `rustJsonToRowState` on the way back.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use std::sync::Arc;

use syncbase_core::{
    AggregateResult, CrdtFieldState, FieldType, FieldValue, IndexExplain, MutationOp, QueryCursor,
    QueryResult, QuerySpec, RejectedEvent, RowKey, RowState, SchemaDescriptor, Value, WireValue,
};

use crate::emit::{self, Emit, Json};
use crate::workspace::{CommitOutcome, Delta, Record};

/// Largest integer JS holds exactly (`Number.MAX_SAFE_INTEGER`).
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
/// Integral numbers below this become `I64` row values (`Number.isInteger`, in range).
const I64_LIMIT: f64 = 9_223_372_036_854_775_807.0;

pub type Obj = Vec<(String, WireValue)>;

// ---------------------------------------------------------------------------
// JSON text <-> WireValue
// ---------------------------------------------------------------------------

/// Parse JSON text into a [`WireValue`], keeping object key order;
/// `{"__u8":[...]}` becomes bytes (the client's `Uint8Array` replacer).
pub fn parse_json(bytes: &[u8]) -> Result<WireValue, String> {
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let v = Dyn::deserialize(&mut de).map_err(|e| format!("invalid JSON body: {e}"))?;
    de.end().map_err(|e| format!("invalid JSON body: {e}"))?;
    Ok(v.0)
}

struct Dyn(WireValue);

impl<'de> Deserialize<'de> for Dyn {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(DynVisitor).map(Dyn)
    }
}

struct DynVisitor;

impl<'de> Visitor<'de> for DynVisitor {
    type Value = WireValue;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_unit<E>(self) -> Result<WireValue, E> {
        Ok(WireValue::Null)
    }
    fn visit_bool<E>(self, v: bool) -> Result<WireValue, E> {
        Ok(WireValue::Bool(v))
    }
    fn visit_i64<E>(self, v: i64) -> Result<WireValue, E> {
        Ok(WireValue::number(v as f64))
    }
    fn visit_u64<E>(self, v: u64) -> Result<WireValue, E> {
        Ok(WireValue::number(v as f64))
    }
    fn visit_f64<E>(self, v: f64) -> Result<WireValue, E> {
        Ok(WireValue::number(v))
    }
    fn visit_str<E>(self, v: &str) -> Result<WireValue, E> {
        Ok(WireValue::String(v.to_string()))
    }
    fn visit_string<E>(self, v: String) -> Result<WireValue, E> {
        Ok(WireValue::String(v))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<WireValue, A::Error> {
        let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(Dyn(v)) = seq.next_element()? {
            out.push(v);
        }
        Ok(WireValue::Array(out))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<WireValue, A::Error> {
        let mut out: Obj = Vec::with_capacity(map.size_hint().unwrap_or(0));
        while let Some((k, Dyn(v))) = map.next_entry::<String, Dyn>()? {
            out.push((k, v));
        }
        if let [(k, WireValue::Array(items))] = out.as_slice() {
            if k == "__u8" {
                let bytes = items
                    .iter()
                    .map(|i| match i {
                        WireValue::Int(b) if (0..=255).contains(b) => Ok(*b as u8),
                        _ => Err(de::Error::custom("__u8 holds a non-byte")),
                    })
                    .collect::<Result<Vec<u8>, _>>()?;
                return Ok(WireValue::Bytes(bytes));
            }
        }
        Ok(WireValue::Object(out))
    }
}

/// JSON text of `v` as `JSON.stringify` writes the client's value.
pub fn to_json(v: &WireValue) -> Vec<u8> {
    let mut out = Json::with_capacity(256);
    emit::wire(&mut out, v);
    out.finish()
}

/// A [`WireValue`] as a `serde_json::Value` (bytes as a number array, the
/// shape serde gives `Vec<u8>`), for the parts of a request that pass to
/// serde unchanged.
fn to_serde(v: &WireValue) -> serde_json::Value {
    use serde_json::Value as J;
    match v {
        WireValue::Null | WireValue::Undefined => J::Null,
        WireValue::Bool(b) => J::Bool(*b),
        WireValue::Int(i) => J::from(*i),
        WireValue::Float(f) => serde_json::Number::from_f64(*f).map_or(J::Null, J::Number),
        WireValue::String(s) => J::String(s.clone()),
        WireValue::Bytes(b) => J::Array(b.iter().map(|x| J::from(*x)).collect()),
        WireValue::Array(items) => J::Array(items.iter().map(to_serde).collect()),
        WireValue::Object(entries) => J::Object(
            entries
                .iter()
                .filter(|(_, v)| !matches!(v, WireValue::Undefined))
                .map(|(k, v)| (k.clone(), to_serde(v)))
                .collect(),
        ),
    }
}

/// A serde value as a [`WireValue`] (for engine structs that pass through).
pub fn from_serde(v: &serde_json::Value) -> WireValue {
    use serde_json::Value as J;
    match v {
        J::Null => WireValue::Null,
        J::Bool(b) => WireValue::Bool(*b),
        J::Number(n) => WireValue::number(n.as_f64().unwrap_or(f64::NAN)),
        J::String(s) => WireValue::String(s.clone()),
        J::Array(items) => WireValue::Array(items.iter().map(from_serde).collect()),
        J::Object(map) => WireValue::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), from_serde(v)))
                .collect(),
        ),
    }
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

fn num(v: &WireValue) -> Option<f64> {
    v.as_f64()
}

/// A row field as `scalarToRustValue` writes it: integers are `I64`.
pub fn row_value(v: &WireValue) -> Value {
    js_value(v, I64_LIMIT)
}

/// A query value as `jsValueToWireValue` writes it: safe integers are `I64`.
pub fn query_value(v: &WireValue) -> Value {
    js_value(v, MAX_SAFE_INTEGER + 1.0)
}

fn js_value(v: &WireValue, int_limit: f64) -> Value {
    match v {
        WireValue::Null | WireValue::Undefined => Value::Null,
        WireValue::Bool(b) => Value::Bool(*b),
        WireValue::Int(i) => Value::I64(i64::from(*i)),
        WireValue::Float(f) => {
            if f.is_finite() && f.fract() == 0.0 && f.abs() < int_limit {
                Value::I64(*f as i64)
            } else {
                Value::F64(*f)
            }
        }
        WireValue::String(s) => Value::String(s.clone()),
        WireValue::Bytes(b) => Value::Bytes(b.clone()),
        WireValue::Array(_) | WireValue::Object(_) => {
            Value::Json(String::from_utf8(to_json(v)).unwrap_or_default())
        }
    }
}

/// `wireValueToJsValue`: the engine's value as the client's.
pub fn js_of(v: &Value) -> WireValue {
    match v {
        Value::Null => WireValue::Null,
        Value::Bool(b) => WireValue::Bool(*b),
        Value::I64(i) => WireValue::number(*i as f64),
        Value::F64(f) => WireValue::number(*f),
        Value::String(s) => WireValue::String(s.clone()),
        Value::Bytes(b) => WireValue::Bytes(b.clone()),
        Value::Json(text) => {
            parse_json(text.as_bytes()).unwrap_or_else(|_| WireValue::String(text.clone()))
        }
    }
}

fn str_of(v: &WireValue) -> String {
    v.as_str().unwrap_or_default().to_string()
}

pub(crate) fn sync_groups(v: Option<&WireValue>) -> Result<Option<Vec<String>>, String> {
    match v {
        None | Some(WireValue::Null) | Some(WireValue::Undefined) => Ok(None),
        Some(WireValue::Array(items)) => items
            .iter()
            .map(|i| {
                i.as_str()
                    .filter(|g| crate::auth::valid_group(g))
                    .map(str::to_string)
                    .ok_or_else(|| "invalid sync group name".to_string())
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some),
        Some(_) => Err("syncGroups must be an array of strings".into()),
    }
}

// ---------------------------------------------------------------------------
// Mutations
// ---------------------------------------------------------------------------

/// A client `MutationOp` (`{ op: "put", model, id, fields, syncGroups }`).
pub fn mutation_op(v: &WireValue) -> Result<MutationOp, String> {
    let kind = v
        .get("op")
        .and_then(WireValue::as_str)
        .ok_or("mutation op needs `op`")?;
    let model = v
        .get("model")
        .and_then(WireValue::as_str)
        .ok_or("mutation op needs `model`")?
        .to_string();
    let id = v
        .get("id")
        .and_then(WireValue::as_str)
        .ok_or("mutation op needs `id`")?
        .to_string();
    let groups = sync_groups(v.get("syncGroups"))?;
    let fields = || -> Result<BTreeMap<String, Value>, String> {
        match v.get("fields") {
            Some(WireValue::Object(entries)) => Ok(entries
                .iter()
                .filter(|(_, v)| !matches!(v, WireValue::Undefined))
                .map(|(k, v)| (k.clone(), row_value(v)))
                .collect()),
            _ => Err(format!("{kind} needs `fields`")),
        }
    };
    let bytes = |key: &str| -> Result<Vec<u8>, String> {
        match v.get(key) {
            Some(WireValue::Bytes(b)) => Ok(b.clone()),
            Some(WireValue::Array(items)) => items
                .iter()
                .map(|i| {
                    num(i)
                        .filter(|n| (0.0..=255.0).contains(n))
                        .map(|n| n as u8)
                        .ok_or_else(|| format!("{key} holds a non-byte"))
                })
                .collect(),
            _ => Err(format!("{kind} needs `{key}` bytes")),
        }
    };
    Ok(match kind {
        "put" => MutationOp::Put {
            model,
            id,
            fields: fields()?,
            sync_groups: groups.unwrap_or_default(),
        },
        "patch" => MutationOp::Patch {
            model,
            id,
            fields: fields()?,
            sync_groups: groups,
        },
        "delete" => MutationOp::Delete {
            model,
            id,
            sync_groups: groups,
        },
        "crdtUpdate" => MutationOp::CrdtUpdate {
            model,
            id,
            field: v
                .get("field")
                .map(str_of)
                .ok_or("crdtUpdate needs `field`")?,
            update: bytes("update")?,
            sync_groups: groups,
        },
        "batch" => {
            let Some(WireValue::Array(ops)) = v.get("ops") else {
                return Err("batch needs `ops`".into());
            };
            MutationOp::Batch {
                model,
                id,
                ops: ops.iter().map(mutation_op).collect::<Result<_, _>>()?,
                sync_groups: groups,
            }
        }
        "command" => MutationOp::Command {
            name: v.get("name").map(str_of).unwrap_or_default(),
            model,
            id,
            payload: v.get("payload").map(row_value).unwrap_or(Value::Null),
            sync_groups: groups,
        },
        other => return Err(format!("unsupported mutation op `{other}`")),
    })
}

/// A committed event as clients read it (`syncGroups`: the row's groups
/// after it), written straight from the record.
pub fn record<E: Emit + ?Sized>(e: &mut E, r: &Record) {
    let ev = &r.event;
    let after = &r.groups.after;
    e.obj(3 + usize::from(!after.is_empty()));
    e.key("seq");
    seq(e, ev.seq);
    e.key("clientEventId");
    match &ev.client_event_id {
        Some(c) => e.str(c),
        None => e.null(),
    }
    e.key("op");
    op(e, &ev.op);
    if !after.is_empty() {
        e.key("syncGroups");
        str_array(e, after);
    }
    e.end();
}

/// The client's shape of a [`MutationOp`] (`rustJsonToOp`), written.
fn op<E: Emit + ?Sized>(e: &mut E, o: &MutationOp) {
    let (groups, extra) = match o {
        MutationOp::Put { sync_groups, .. } => (Some(sync_groups.as_slice()), 1),
        MutationOp::Patch { sync_groups, .. } => (sync_groups.as_deref(), 1),
        MutationOp::Delete { sync_groups, .. } => (sync_groups.as_deref(), 0),
        MutationOp::CrdtUpdate { sync_groups, .. } => (sync_groups.as_deref(), 2),
        MutationOp::CrdtCheckpoint { sync_groups, .. } => (sync_groups.as_deref(), 3),
        MutationOp::Command { sync_groups, .. } => (sync_groups.as_deref(), 2),
        MutationOp::Batch { sync_groups, .. } => (sync_groups.as_deref(), 1),
    };
    let groups = groups.filter(|g| !g.is_empty());
    e.obj(3 + extra + usize::from(groups.is_some()));
    let head = |e: &mut E, kind: &str, model: &str, id: &str| {
        e.key("op");
        e.str(kind);
        e.key("model");
        e.str(model);
        e.key("id");
        e.str(id);
    };
    match o {
        MutationOp::Put {
            model, id, fields, ..
        } => {
            head(e, "put", model, id);
            e.key("fields");
            values(e, fields);
        }
        MutationOp::Patch {
            model, id, fields, ..
        } => {
            head(e, "patch", model, id);
            e.key("fields");
            values(e, fields);
        }
        MutationOp::Delete { model, id, .. } => head(e, "delete", model, id),
        MutationOp::CrdtUpdate {
            model,
            id,
            field,
            update,
            ..
        } => {
            head(e, "crdtUpdate", model, id);
            e.key("field");
            e.str(field);
            e.key("update");
            e.bytes(update);
        }
        MutationOp::CrdtCheckpoint {
            model,
            id,
            field,
            checkpoint,
            covered_seq,
            ..
        } => {
            head(e, "crdtCheckpoint", model, id);
            e.key("field");
            e.str(field);
            e.key("checkpoint");
            e.bytes(checkpoint);
            e.key("coveredSeq");
            seq(e, *covered_seq);
        }
        MutationOp::Command {
            name,
            model,
            id,
            payload,
            ..
        } => {
            e.key("op");
            e.str("command");
            e.key("name");
            e.str(name);
            e.key("model");
            e.str(model);
            e.key("id");
            e.str(id);
            e.key("payload");
            value(e, payload);
        }
        MutationOp::Batch { model, id, ops, .. } => {
            head(e, "batch", model, id);
            e.key("ops");
            e.arr(ops.len());
            for o in ops {
                op(e, o);
            }
            e.end();
        }
    }
    if let Some(g) = groups {
        e.key("syncGroups");
        str_array(e, g);
    }
    e.end();
}

fn row_key<E: Emit + ?Sized>(e: &mut E, k: &RowKey) {
    e.obj(2);
    row_key_fields(e, k);
    e.end();
}

fn row_key_fields<E: Emit + ?Sized>(e: &mut E, k: &RowKey) {
    e.key("model");
    e.str(&k.model);
    e.key("id");
    e.str(&k.id);
}

fn rejected<E: Emit + ?Sized>(e: &mut E, items: &[RejectedEvent]) {
    e.arr(items.len());
    for r in items {
        e.obj(2);
        e.key("clientEventId");
        e.str(&r.client_event_id);
        e.key("reason");
        e.str(&r.reason);
        e.end();
    }
    e.end();
}

fn str_array<E: Emit + ?Sized>(e: &mut E, items: &[String]) {
    e.arr(items.len());
    for s in items {
        e.str(s);
    }
    e.end();
}

/// `/sync/mutate`: `{ events, rejected, headSeq, ackedClientEventIds? }`.
pub fn mutate_result<E: Emit + ?Sized>(e: &mut E, out: &CommitOutcome) {
    let acked = !out.acked_client_event_ids.is_empty();
    e.obj(3 + usize::from(acked));
    e.key("events");
    e.arr(out.events.len());
    for r in &out.events {
        record(e, r);
    }
    e.end();
    e.key("rejected");
    rejected(e, &out.rejected);
    e.key("headSeq");
    e.num(out.head_seq as f64);
    if acked {
        e.key("ackedClientEventIds");
        str_array(e, &out.acked_client_event_ids);
    }
    e.end();
}

/// A `ServerBatch` of events (`/sync/delta`, a live `delta` frame).
pub struct Batch<'a> {
    pub events: &'a [Arc<Record>],
    pub rejected: &'a [RejectedEvent],
    pub head_seq: u64,
    pub prev_seq: Option<u64>,
    /// `/sync/delta`'s `rebootstrapRequired` and `hasMore`.
    pub delta: Option<(bool, bool)>,
    pub evicted: &'a [(RowKey, u64)],
    pub acked: &'a [String],
    /// The groups a page of `/sync/delta` covers.
    pub sync_groups: Option<&'a [String]>,
}

impl<'a> Batch<'a> {
    pub fn new(events: &'a [Arc<Record>], head_seq: u64) -> Self {
        Self {
            events,
            rejected: &[],
            head_seq,
            prev_seq: None,
            delta: None,
            evicted: &[],
            acked: &[],
            sync_groups: None,
        }
    }
}

pub fn server_batch<E: Emit + ?Sized>(e: &mut E, b: &Batch) {
    e.obj(
        3 + usize::from(b.prev_seq.is_some())
            + 2 * usize::from(b.delta.is_some())
            + usize::from(!b.evicted.is_empty())
            + usize::from(!b.acked.is_empty())
            + usize::from(b.sync_groups.is_some()),
    );
    e.key("events");
    e.arr(b.events.len());
    for r in b.events {
        record(e, r);
    }
    e.end();
    e.key("rejected");
    rejected(e, b.rejected);
    e.key("headSeq");
    e.num(b.head_seq as f64);
    if let Some(p) = b.prev_seq {
        e.key("prevSeq");
        e.num(p as f64);
    }
    if let Some((rebootstrap, more)) = b.delta {
        e.key("rebootstrapRequired");
        e.bool(rebootstrap);
        e.key("hasMore");
        e.bool(more);
    }
    if !b.evicted.is_empty() {
        e.key("evictedKeys");
        e.arr(b.evicted.len());
        for (k, seq) in b.evicted {
            e.obj(3);
            row_key_fields(e, k);
            e.key("seq");
            e.num(*seq as f64);
            e.end();
        }
        e.end();
    }
    if !b.acked.is_empty() {
        e.key("ackedClientEventIds");
        str_array(e, b.acked);
    }
    if let Some(groups) = b.sync_groups {
        e.key("syncGroups");
        str_array(e, groups);
    }
    e.end();
}

/// `/sync/delta`'s `ServerBatch`, over `sync_groups`.
pub fn delta<E: Emit + ?Sized>(e: &mut E, d: &Delta, sync_groups: &[String]) {
    server_batch(
        e,
        &Batch {
            delta: Some((d.rebootstrap_required, d.has_more)),
            evicted: &d.evicted,
            sync_groups: Some(sync_groups),
            ..Batch::new(&d.events, d.head_seq)
        },
    );
}

/// `dataIds`: one ID, for the workspace has no partitions.
fn data_ids<E: Emit + ?Sized>(e: &mut E, id: &str) {
    e.key("dataIds");
    e.obj(1);
    e.key("");
    e.str(id);
    e.end();
}

/// `/sync/bootstrap`: `{ rows: [{ key, row }], headSeq, schemaVersion, syncGroups, dataIds }`.
pub fn bootstrap<E: Emit + ?Sized>(
    e: &mut E,
    rows: &[(RowKey, RowState)],
    head_seq: u64,
    schema_version: u32,
    sync_groups: &[String],
    data_id: &str,
) {
    e.obj(5);
    e.key("rows");
    e.arr(rows.len());
    for (k, row) in rows {
        e.obj(2);
        e.key("key");
        row_key(e, k);
        e.key("row");
        row_state(e, row);
        e.end();
    }
    e.end();
    e.key("headSeq");
    e.num(head_seq as f64);
    e.key("schemaVersion");
    e.num(f64::from(schema_version));
    e.key("syncGroups");
    str_array(e, sync_groups);
    data_ids(e, data_id);
    e.end();
}

/// `/sync/partial` (`partialResult`): `{ rows, firstSeq, schemaVersion, syncGroups, nextCursor? }`.
pub fn partial<E: Emit + ?Sized>(
    e: &mut E,
    model: &str,
    r: &QueryResult,
    head_seq: u64,
    schema_version: u32,
    sync_groups: &[String],
) {
    let rows: Vec<_> = r.hits.iter().filter(|h| h.row.is_some()).collect();
    e.obj(4 + usize::from(r.next_cursor.is_some()));
    e.key("rows");
    e.arr(rows.len());
    for h in rows {
        e.obj(2);
        e.key("key");
        e.obj(2);
        e.key("model");
        e.str(model);
        e.key("id");
        e.str(&h.id);
        e.end();
        e.key("row");
        row_state(e, h.row.as_ref().expect("a row"));
        e.end();
    }
    e.end();
    e.key("firstSeq");
    e.num(head_seq as f64);
    e.key("schemaVersion");
    e.num(f64::from(schema_version));
    e.key("syncGroups");
    str_array(e, sync_groups);
    if let Some(c) = &r.next_cursor {
        e.key("nextCursor");
        cursor_js(e, c);
    }
    e.end();
}

/// `/sync/explain`: the `ExplainReport`, its text and the head.
pub fn explain(x: &IndexExplain, head_seq: u64) -> WireValue {
    let mut v = from_serde(&serde_json::to_value(x).unwrap_or_default());
    if let WireValue::Object(entries) = &mut v {
        entries.push(("text".into(), WireValue::String(x.format_text())));
        entries.push(("headSeq".into(), WireValue::number(head_seq as f64)));
    }
    v
}

/// The query spec of one index key (`partialQuerySpec`): equality on the
/// index's fields (the key's parts split at `\x1f` for a compound index,
/// typed by the schema), sorted by id.
pub fn partial_spec(
    schema: &SchemaDescriptor,
    model: &str,
    index: &str,
    key_value: &str,
    limit: Option<f64>,
    cursor: Option<WireValue>,
) -> Result<QuerySpec, String> {
    let m = schema.get_model(model);
    let typed = |field: &str, raw: &str| -> WireValue {
        let t = m
            .and_then(|m| m.fields.iter().find(|f| f.name == field))
            .map(|f| f.field_type);
        match t {
            Some(FieldType::Number) => match raw.trim().parse::<f64>() {
                Ok(n) if !raw.trim().is_empty() && n.is_finite() => WireValue::number(n),
                _ => WireValue::String(raw.into()),
            },
            Some(FieldType::Boolean) => WireValue::Bool(raw == "1" || raw == "true"),
            _ => WireValue::String(raw.into()),
        }
    };
    let eq = |field: &str, value: WireValue| {
        WireValue::Object(vec![
            ("type".into(), "eq".into_wire()),
            ("field".into(), field.into_wire()),
            ("value".into(), value),
        ])
    };
    let filter = if index == "id" || index == "_id" {
        eq("_id", WireValue::String(key_value.into()))
    } else {
        let compound = m.and_then(|m| {
            m.indexes
                .iter()
                .find(|i| i.name == index && !i.fields.is_empty())
        });
        let fields: Vec<&str> = match compound {
            Some(i) => i.fields.iter().map(String::as_str).collect(),
            None => vec![index],
        };
        let parts: Vec<&str> = if fields.len() > 1 {
            key_value.split('\x1f').collect()
        } else {
            vec![key_value]
        };
        let mut clauses: Vec<WireValue> = fields
            .iter()
            .enumerate()
            .map(|(i, f)| eq(f, typed(f, parts.get(i).copied().unwrap_or(""))))
            .collect();
        if clauses.len() == 1 {
            clauses.remove(0)
        } else {
            WireValue::Object(vec![
                ("type".into(), "and".into_wire()),
                ("clauses".into(), WireValue::Array(clauses)),
            ])
        }
    };
    let mut spec: Obj = vec![
        ("model".into(), model.into_wire()),
        ("filter".into(), filter),
        (
            "sort".into(),
            WireValue::Array(vec![WireValue::Object(vec![
                ("field".into(), "_id".into_wire()),
                ("direction".into(), "asc".into_wire()),
            ])]),
        ),
    ];
    if let Some(l) = limit {
        spec.push(("limit".into(), WireValue::number(l)));
    }
    if let Some(c) = cursor {
        spec.push(("after".into(), c));
    }
    query_spec(&WireValue::Object(spec))
}

trait IntoWire {
    fn into_wire(self) -> WireValue;
}
impl IntoWire for &str {
    fn into_wire(self) -> WireValue {
        WireValue::String(self.to_string())
    }
}

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

/// A declarative read body: `{ spec, syncGroups? }` or a bare `QuerySpec`.
pub struct ReadBody {
    pub spec: QuerySpec,
    pub sync_groups: Option<Vec<String>>,
}

pub fn read_body(body: &WireValue) -> Result<ReadBody, String> {
    if !matches!(body, WireValue::Object(_)) {
        return Err("request body must be a JSON object".into());
    }
    let spec = if body.get("model").and_then(WireValue::as_str).is_some() {
        body
    } else {
        match body.get("spec") {
            Some(s @ WireValue::Object(_)) => s,
            _ => return Err("request body must be a QuerySpec or { spec: QuerySpec }".into()),
        }
    };
    if spec
        .get("model")
        .and_then(WireValue::as_str)
        .is_none_or(str::is_empty)
    {
        return Err("spec.model must be a non-empty string".into());
    }
    Ok(ReadBody {
        spec: query_spec(spec)?,
        sync_groups: sync_groups(body.get("syncGroups"))?,
    })
}

/// `toWireQuerySpec`: the client's spec with its values tagged, then serde.
pub fn query_spec(spec: &WireValue) -> Result<QuerySpec, String> {
    let mut map = serde_json::Map::new();
    for (k, v) in spec.as_object().unwrap_or_default() {
        if matches!(v, WireValue::Undefined | WireValue::Null) {
            continue;
        }
        let j = match k.as_str() {
            "filter" => filter(v)?,
            "after" => cursor(v)?,
            "aggregate" => aggregate(v)?,
            "analyze" => continue,
            _ => to_serde(v),
        };
        map.insert(k.clone(), j);
    }
    serde_json::from_value(serde_json::Value::Object(map))
        .map_err(|e| format!("invalid query: {e}"))
}

fn tagged(v: &WireValue) -> serde_json::Value {
    serde_json::to_value(query_value(v)).unwrap_or(serde_json::Value::Null)
}

fn filter(f: &WireValue) -> Result<serde_json::Value, String> {
    let Some(entries) = f.as_object() else {
        return Err("invalid query: filter must be an object".into());
    };
    let kind = f
        .get("type")
        .and_then(WireValue::as_str)
        .unwrap_or_default();
    let mut map = serde_json::Map::new();
    for (k, v) in entries {
        if matches!(v, WireValue::Undefined) {
            continue;
        }
        let j = match (kind, k.as_str()) {
            ("eq" | "ne", "value") => tagged(v),
            ("in" | "notIn", "values") => match v {
                WireValue::Array(items) => {
                    serde_json::Value::Array(items.iter().map(tagged).collect())
                }
                _ => return Err(format!("invalid query: {kind}.values must be an array")),
            },
            ("range", "gt" | "gte" | "lt" | "lte") => {
                if matches!(v, WireValue::Null) {
                    continue;
                }
                tagged(v)
            }
            ("and" | "or", "clauses") => match v {
                WireValue::Array(items) => {
                    serde_json::Value::Array(items.iter().map(filter).collect::<Result<_, _>>()?)
                }
                _ => return Err(format!("invalid query: {kind}.clauses must be an array")),
            },
            ("not", "clause") => filter(v)?,
            _ => to_serde(v),
        };
        map.insert(k.clone(), j);
    }
    Ok(serde_json::Value::Object(map))
}

fn cursor(c: &WireValue) -> Result<serde_json::Value, String> {
    let mut map = serde_json::Map::new();
    for (k, v) in c
        .as_object()
        .ok_or("invalid query: cursor must be an object")?
    {
        let j = match (k.as_str(), v) {
            ("sortValues", WireValue::Array(items)) => {
                serde_json::Value::Array(items.iter().map(tagged).collect())
            }
            _ => to_serde(v),
        };
        map.insert(k.clone(), j);
    }
    Ok(serde_json::Value::Object(map))
}

fn aggregate(a: &WireValue) -> Result<serde_json::Value, String> {
    let mut map = serde_json::Map::new();
    for (k, v) in a
        .as_object()
        .ok_or("invalid query: aggregate must be an object")?
    {
        if matches!(v, WireValue::Undefined | WireValue::Null) {
            continue;
        }
        map.insert(
            k.clone(),
            if k == "having" {
                filter(v)?
            } else {
                to_serde(v)
            },
        );
    }
    Ok(serde_json::Value::Object(map))
}

/// About how many bytes [`query_result`] writes of `r`: its text and a
/// share of every field's keys and numbers, so a page is written into one
/// buffer without growing it.
pub fn query_result_len(r: &QueryResult) -> usize {
    let value_len = |v: &Value| match v {
        Value::String(s) | Value::Json(s) => s.len(),
        Value::Bytes(b) => 4 * b.len(),
        _ => 0,
    };
    r.hits
        .iter()
        .map(|h| {
            let fields: usize = h
                .fields
                .iter()
                .map(|(k, v)| k.len() + value_len(v) + 24)
                .sum();
            let row = h.row.as_ref().map_or(0, |row| {
                let groups: usize = row.sync_groups.iter().map(|g| g.len() + 3).sum();
                let fields: usize = row
                    .fields
                    .iter()
                    .map(|(k, f)| match &f.value {
                        FieldValue::Scalar(v) => k.len() + value_len(v) + 56,
                        FieldValue::Crdt(_) => k.len() + 256,
                    })
                    .sum();
                fields + groups + 128
            });
            h.id.len() + fields + row + 48
        })
        .sum::<usize>()
        + 256
}

/// `{ ...fromWireQueryResult(r), headSeq, syncGroups }`.
pub fn query_result<E: Emit + ?Sized>(e: &mut E, r: &QueryResult, head_seq: u64, sync_groups: &[String]) {
    e.obj(4 + usize::from(r.total.is_some()) + usize::from(r.next_cursor.is_some()));
    e.key("hits");
    e.arr(r.hits.len());
    for h in &r.hits {
        let score = h.score.filter(|s| s.is_finite());
        e.obj(2 + usize::from(score.is_some()) + usize::from(h.row.is_some()));
        e.key("id");
        e.str(&h.id);
        e.key("fields");
        values(e, &h.fields);
        if let Some(s) = score {
            e.key("score");
            e.num(s);
        }
        if let Some(row) = &h.row {
            e.key("row");
            row_state(e, row);
        }
        e.end();
    }
    e.end();
    e.key("hasNext");
    e.bool(r.has_next);
    if let Some(t) = r.total {
        e.key("total");
        e.num(t as f64);
    }
    if let Some(c) = &r.next_cursor {
        e.key("nextCursor");
        cursor_js(e, c);
    }
    e.key("headSeq");
    e.num(head_seq as f64);
    e.key("syncGroups");
    str_array(e, sync_groups);
    e.end();
}

/// `{ ...fromWireAggregateResult(r), headSeq, syncGroups }`.
pub fn aggregate_result<E: Emit + ?Sized>(e: &mut E, r: &AggregateResult, head_seq: u64, sync_groups: &[String]) {
    e.obj(5);
    e.key("groups");
    e.arr(r.groups.len());
    for g in &r.groups {
        e.obj(1);
        e.key("columns");
        values(e, &g.columns);
        e.end();
    }
    e.end();
    e.key("totalGroups");
    e.num(r.total_groups as f64);
    e.key("hasNext");
    e.bool(r.has_next);
    e.key("headSeq");
    e.num(head_seq as f64);
    e.key("syncGroups");
    str_array(e, sync_groups);
    e.end();
}

/// A map of engine values as the client's object.
fn values<E: Emit + ?Sized>(e: &mut E, map: &BTreeMap<String, Value>) {
    e.obj(map.len());
    for (k, v) in map {
        e.key(k);
        value(e, v);
    }
    e.end();
}

/// `wireValueToJsValue`, written.
fn value<E: Emit + ?Sized>(e: &mut E, v: &Value) {
    match v {
        Value::Null => e.null(),
        Value::Bool(b) => e.bool(*b),
        Value::I64(i) => e.int(*i),
        Value::F64(f) => e.num(*f),
        Value::String(s) => e.str(s),
        Value::Bytes(b) => e.bytes(b),
        Value::Json(_) => emit::wire(e, &js_of(v)),
    }
}

/// `fromWireCursor`.
pub fn cursor_js<E: Emit + ?Sized>(e: &mut E, c: &QueryCursor) {
    e.obj(
        5 + usize::from(c.score_stats.is_some()) + usize::from(!c.partition_score_stats.is_empty()),
    );
    e.key("version");
    e.num(f64::from(c.version));
    e.key("model");
    e.str(&c.model);
    e.key("bindingHash");
    e.str(&c.binding_hash);
    e.key("sortValues");
    e.arr(c.sort_values.len());
    for v in &c.sort_values {
        value(e, v);
    }
    e.end();
    e.key("lastId");
    e.str(&c.last_id);
    if let Some(s) = &c.score_stats {
        e.key("scoreStats");
        emit::wire(e, &from_serde(&serde_json::to_value(s).unwrap_or_default()));
    }
    if !c.partition_score_stats.is_empty() {
        e.key("partitionScoreStats");
        emit::wire(
            e,
            &from_serde(&serde_json::to_value(&c.partition_score_stats).unwrap_or_default()),
        );
    }
    e.end();
}

/// `rustJsonToRowState`, written.
pub fn row_state<E: Emit + ?Sized>(e: &mut E, row: &RowState) {
    e.obj(6);
    e.key("fields");
    e.obj(row.fields.len());
    for (k, f) in &row.fields {
        e.key(k);
        e.obj(3);
        e.key("seq");
        seq(e, f.seq);
        match &f.value {
            FieldValue::Scalar(v) => {
                e.key("kind");
                e.str("scalar");
                e.key("value");
                value(e, v);
            }
            FieldValue::Crdt(c) => {
                e.key("kind");
                e.str("crdt");
                e.key("value");
                crdt(e, c);
            }
        }
        e.end();
    }
    e.end();
    e.key("deletedAt");
    match row.deleted_at {
        Some(d) => seq(e, d),
        None => e.null(),
    }
    e.key("recreatedSeq");
    seq(e, row.recreated_seq);
    e.key("syncGroupsSeq");
    seq(e, row.sync_groups_seq);
    e.key("syncGroups");
    e.arr(row.sync_groups.len());
    for g in &row.sync_groups {
        e.str(g);
    }
    e.end();
    e.key("updatedSeq");
    seq(e, row.updated_seq);
    e.end();
}

/// A sequence number (`num(n as f64)`, without the float round trip).
fn seq<E: Emit + ?Sized>(e: &mut E, n: u64) {
    match i64::try_from(n) {
        Ok(i) => e.int(i),
        Err(_) => e.num(n as f64),
    }
}

fn crdt<E: Emit + ?Sized>(e: &mut E, c: &CrdtFieldState) {
    e.obj(3);
    e.key("checkpoint");
    e.bytes(&c.checkpoint);
    e.key("checkpointCoveredSeq");
    e.num(c.checkpoint_covered_seq as f64);
    e.key("updates");
    e.arr(c.updates.len());
    for (seq, b) in &c.updates {
        e.obj(2);
        e.key("seq");
        e.num(*seq as f64);
        e.key("bytes");
        e.bytes(b);
        e.end();
    }
    e.end();
    e.end();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_write_as_the_client_reads_them() {
        let op = mutation_op(&parse_json(br#"{"op":"patch","model":"Issue","id":"i1","fields":{"status":"done","n":5,"meta":{"k":[1]}},"syncGroups":["t:2"]}"#).unwrap()).unwrap();
        let ev = syncbase_core::CommittedEvent::new(7, Some("c1".into()), op);
        let groups = crate::wal::EventGroups {
            after: vec!["t:2".into()],
            routes: vec![],
        };
        let r = Record::new(ev, groups);
        let expected = r#"{"seq":7,"clientEventId":"c1","op":{"op":"patch","model":"Issue","id":"i1","fields":{"meta":{"k":[1]},"n":5,"status":"done"},"syncGroups":["t:2"]},"syncGroups":["t:2"]}"#;
        let mut json = Json::default();
        record(&mut json, &r);
        assert_eq!(String::from_utf8(json.finish()).unwrap(), expected);
        let mut sbw1 = crate::emit::Sbw1::with_capacity(0);
        record(&mut sbw1, &r);
        assert_eq!(
            syncbase_core::decode_wire(&sbw1.finish()).unwrap(),
            parse_json(expected.as_bytes()).unwrap()
        );
    }

    #[test]
    fn json_round_trips_bytes_order_and_numbers() {
        let v =
            parse_json(br#"{"b":1,"a":[1.5,-0,1700000000000,"x\n\u0001"],"u":{"__u8":[0,255]}}"#)
                .unwrap();
        assert_eq!(v.get("u"), Some(&WireValue::Bytes(vec![0, 255])));
        assert_eq!(
            String::from_utf8(to_json(&v)).unwrap(),
            r#"{"b":1,"a":[1.5,0,1700000000000,"x\n\u0001"],"u":{"__u8":[0,255]}}"#
        );
    }

    #[test]
    fn values_follow_the_client_conversions() {
        assert_eq!(
            row_value(&WireValue::number(1_700_000_000_000.0)),
            Value::I64(1_700_000_000_000)
        );
        assert_eq!(row_value(&WireValue::number(2.5)), Value::F64(2.5));
        // Above 2^53 a query value is a float (`Number.isSafeInteger`), a row value an integer.
        assert_eq!(
            query_value(&WireValue::Float(2f64.powi(60))),
            Value::F64(2f64.powi(60))
        );
        assert_eq!(
            row_value(&WireValue::Float(2f64.powi(60))),
            Value::I64(1 << 60)
        );
        let json = parse_json(br#"{"k":[1,"a"]}"#).unwrap();
        let stored = row_value(json.get("k").unwrap());
        assert_eq!(stored, Value::Json(r#"[1,"a"]"#.into()));
        assert_eq!(js_of(&stored), *json.get("k").unwrap());
    }

    #[test]
    fn specs_tag_filter_and_cursor_values() {
        let body = parse_json(
            br#"{"spec":{"model":"Issue","filter":{"type":"and","clauses":[{"type":"eq","field":"teamId","value":"t1"},{"type":"range","field":"createdAt","gte":5}]},"sort":[{"field":"createdAt","direction":"desc"}],"limit":3,"after":{"version":1,"model":"Issue","bindingHash":"h","sortValues":[7],"lastId":"x"}},"syncGroups":["g"]}"#,
        )
        .unwrap();
        let read = read_body(&body).unwrap();
        assert_eq!(read.sync_groups, Some(vec!["g".to_string()]));
        let spec = read.spec;
        assert_eq!(spec.limit, Some(3));
        assert_eq!(spec.after.unwrap().sort_values, vec![Value::I64(7)]);
        let f = serde_json::to_value(spec.filter.unwrap()).unwrap();
        assert_eq!(
            f["clauses"][0]["value"],
            serde_json::json!({"t": "String", "v": "t1"})
        );
        assert_eq!(
            f["clauses"][1]["gte"],
            serde_json::json!({"t": "I64", "v": 5})
        );
    }
}
