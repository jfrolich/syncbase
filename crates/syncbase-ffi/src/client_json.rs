//! The web client's JSON shapes (what the Syncbase server speaks, and what a
//! native app reads and writes) to and from the engine's serde shapes, as
//! `@syncbase/client`'s `engine-binding.ts` and `host-sync.ts` convert them.
//!
//! Client values are plain JSON: `"dots"`, `3`, `true`, arrays and objects
//! (stored as `Json`). Bytes arrive as `{"__u8": [..]}` (server JSON),
//! `{"$bytes": [..]}` (`SBW1` frames decoded by `decode_wire_json`) or, in an
//! op's `update` / `checkpoint`, a plain number array; they leave as
//! `{"$bytes": [..]}`, which `encode_wire_json` sends as a byte string.
//! Engine values are `{"t": .., "v": ..}`, engine rows
//! `{fields: {f: {seq, value: {kind: "Scalar" | "Crdt", data}}}, deleted_at, ..}`.

use serde_json::{json, Map, Value};

use crate::FfiError;

type Result<T> = std::result::Result<T, FfiError>;

fn invalid(msg: impl Into<String>) -> FfiError {
    FfiError::InvalidJson { msg: msg.into() }
}

fn bytes_out(bytes: &[u8]) -> Value {
    json!({ "$bytes": bytes })
}

/// Bytes in any client form, or `None` when `v` is not bytes.
fn bytes_in(v: &Value) -> Option<Vec<u8>> {
    let items = match v {
        Value::Object(m) if m.len() == 1 => {
            m.get("__u8").or_else(|| m.get("$bytes"))?.as_array()?
        }
        Value::Array(items) => items,
        _ => return None,
    };
    items
        .iter()
        .map(|i| i.as_u64().and_then(|n| u8::try_from(n).ok()))
        .collect()
}

fn is_bytes_object(v: &Value) -> bool {
    matches!(v, Value::Object(m) if m.len() == 1 && (m.contains_key("__u8") || m.contains_key("$bytes")))
        && bytes_in(v).is_some()
}

fn required_bytes(v: Option<&Value>, what: &str) -> Result<Vec<u8>> {
    v.and_then(bytes_in)
        .ok_or_else(|| invalid(format!("{what} must be bytes")))
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// `scalarToRustValue`: integers (JS `Number.isInteger`) become `I64`.
pub fn value_to_engine(v: &Value) -> Value {
    match v {
        Value::Null => json!({ "t": "Null" }),
        Value::Bool(b) => json!({ "t": "Bool", "v": b }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                json!({ "t": "I64", "v": i })
            } else {
                let f = n.as_f64().unwrap_or(0.0);
                if f.is_finite() && f.fract() == 0.0 && f.abs() < 9.2e18 {
                    json!({ "t": "I64", "v": f as i64 })
                } else {
                    json!({ "t": "F64", "v": f })
                }
            }
        }
        Value::String(s) => json!({ "t": "String", "v": s }),
        other if is_bytes_object(other) => {
            json!({ "t": "Bytes", "v": bytes_in(other).unwrap_or_default() })
        }
        other => json!({ "t": "Json", "v": other.to_string() }),
    }
}

/// `rustValueToScalar`.
pub fn value_from_engine(v: &Value) -> Result<Value> {
    let t = v
        .get("t")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("engine value without `t`"))?;
    let inner = v.get("v").cloned().unwrap_or(Value::Null);
    Ok(match t {
        "Null" => Value::Null,
        "Bool" | "I64" | "F64" | "String" => inner,
        "Bytes" => bytes_out(&bytes_in(&inner).unwrap_or_default()),
        "Json" => serde_json::from_str(inner.as_str().unwrap_or("null"))?,
        other => return Err(invalid(format!("unknown engine value type {other}"))),
    })
}

fn fields_to_engine(fields: Option<&Value>) -> Value {
    let mut out = Map::new();
    if let Some(Value::Object(m)) = fields {
        for (k, v) in m {
            out.insert(k.clone(), value_to_engine(v));
        }
    }
    Value::Object(out)
}

fn fields_from_engine(fields: Option<&Value>) -> Result<Value> {
    let mut out = Map::new();
    if let Some(Value::Object(m)) = fields {
        for (k, v) in m {
            out.insert(k.clone(), value_from_engine(v)?);
        }
    }
    Ok(Value::Object(out))
}

// ---------------------------------------------------------------------------
// Rows
// ---------------------------------------------------------------------------

/// `rowStateToRustJson`: a server `RowState` (`{fields: {f: {seq, kind, value}}, deletedAt, ..}`).
pub fn row_to_engine(row: &Value) -> Result<Value> {
    let mut fields = Map::new();
    if let Some(Value::Object(m)) = row.get("fields") {
        for (name, entry) in m {
            let seq = entry.get("seq").and_then(Value::as_u64).unwrap_or(0);
            let value = match entry.get("kind").and_then(Value::as_str) {
                Some("crdt") => {
                    let c = entry
                        .get("value")
                        .ok_or_else(|| invalid(format!("crdt field {name} without value")))?;
                    let updates = c
                        .get("updates")
                        .and_then(Value::as_array)
                        .map(|us| {
                            us.iter()
                                .map(|u| {
                                    let seq = u.get("seq").and_then(Value::as_u64).unwrap_or(0);
                                    Ok(json!([seq, required_bytes(u.get("bytes"), "crdt update")?]))
                                })
                                .collect::<Result<Vec<_>>>()
                        })
                        .transpose()?
                        .unwrap_or_default();
                    json!({
                        "kind": "Crdt",
                        "data": {
                            "checkpoint": c.get("checkpoint").and_then(bytes_in).unwrap_or_default(),
                            "checkpoint_covered_seq": c.get("checkpointCoveredSeq").and_then(Value::as_u64).unwrap_or(0),
                            "updates": updates,
                        }
                    })
                }
                _ => json!({
                    "kind": "Scalar",
                    "data": value_to_engine(entry.get("value").unwrap_or(&Value::Null)),
                }),
            };
            fields.insert(name.clone(), json!({ "seq": seq, "value": value }));
        }
    }
    let num = |k: &str| row.get(k).and_then(Value::as_u64).unwrap_or(0);
    let mut out = json!({
        "fields": fields,
        "deleted_at": row.get("deletedAt").cloned().unwrap_or(Value::Null),
        "recreated_seq": num("recreatedSeq"),
        "sync_groups_seq": num("syncGroupsSeq"),
        "sync_groups": row.get("syncGroups").cloned().unwrap_or_else(|| json!([])),
        "updated_seq": num("updatedSeq"),
    });
    if row.get("incomplete").and_then(Value::as_bool) == Some(true) {
        out["incomplete"] = json!(true);
    }
    if let Some(p) = row.get("partition").filter(|p| p.is_string()) {
        out["partition"] = p.clone();
    }
    Ok(out)
}

/// Server rows (`[{key, row}]`, as `/sync/bootstrap` and `/sync/partial` send
/// them) as the engine's `[[key, row]]` pairs.
pub fn rows_to_engine(rows: &Value) -> Result<Value> {
    let rows = rows
        .as_array()
        .ok_or_else(|| invalid("rows must be an array"))?;
    rows.iter()
        .map(|r| {
            let key = r.get("key").ok_or_else(|| invalid("row without key"))?;
            let row = r.get("row").ok_or_else(|| invalid("row without row"))?;
            Ok(json!([key, row_to_engine(row)?]))
        })
        .collect::<Result<Vec<_>>>()
        .map(Value::Array)
}

/// An engine row as an app reads it: `{model, id, fields, crdt}`, where
/// `fields` holds the scalar fields' plain values and `crdt` each CRDT
/// field's checkpoint (when not empty) and updates, as bytes.
pub fn app_row_from_engine(key: &Value, row: &Value) -> Result<Value> {
    let mut fields = Map::new();
    let mut crdt = Map::new();
    if let Some(Value::Object(m)) = row.get("fields") {
        for (name, entry) in m {
            let value = &entry["value"];
            match value.get("kind").and_then(Value::as_str) {
                Some("Crdt") => {
                    let data = &value["data"];
                    let mut parts = Vec::new();
                    if let Some(cp) = data
                        .get("checkpoint")
                        .and_then(bytes_in)
                        .filter(|b| !b.is_empty())
                    {
                        parts.push(bytes_out(&cp));
                    }
                    for u in data
                        .get("updates")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                    {
                        if let Some(b) = u.get(1).and_then(bytes_in) {
                            parts.push(bytes_out(&b));
                        }
                    }
                    crdt.insert(name.clone(), Value::Array(parts));
                }
                _ => {
                    fields.insert(name.clone(), value_from_engine(&value["data"])?);
                }
            }
        }
    }
    Ok(json!({
        "model": key.get("model").cloned().unwrap_or(Value::Null),
        "id": key.get("id").cloned().unwrap_or(Value::Null),
        "fields": fields,
        "crdt": crdt,
    }))
}

/// The engine's `[[key, row]]` pairs as app rows.
pub fn app_rows_from_engine(pairs: &Value) -> Result<Value> {
    pairs
        .as_array()
        .ok_or_else(|| invalid("rows must be an array of [key, row]"))?
        .iter()
        .map(|p| app_row_from_engine(&p[0], &p[1]))
        .collect::<Result<Vec<_>>>()
        .map(Value::Array)
}

/// An engine `QueryResult` as `{rows, total?, hasNext}` with app rows.
pub fn app_query_result_from_engine(result: &Value, model: &str) -> Result<Value> {
    let mut rows = Vec::new();
    for hit in result
        .get("hits")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let key = json!({ "model": model, "id": hit.get("id").cloned().unwrap_or(Value::Null) });
        match hit.get("row") {
            Some(row) if !row.is_null() => rows.push(app_row_from_engine(&key, row)?),
            _ => rows.push(json!({
                "model": model,
                "id": key["id"],
                "fields": fields_from_engine(hit.get("fields"))?,
                "crdt": {},
            })),
        }
    }
    let mut out = json!({
        "rows": rows,
        "hasNext": result.get("hasNext").cloned().unwrap_or(json!(false)),
    });
    if let Some(total) = result.get("total").filter(|t| !t.is_null()) {
        out["total"] = total.clone();
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Ops
// ---------------------------------------------------------------------------

fn groups_or_null(op: &Value) -> Value {
    op.get("syncGroups")
        .filter(|g| g.is_array())
        .cloned()
        .unwrap_or(Value::Null)
}

fn key_fields(op: &Value) -> Result<(Value, Value)> {
    let model = op
        .get("model")
        .filter(|v| v.is_string())
        .ok_or_else(|| invalid("op without model"))?;
    let id = op
        .get("id")
        .filter(|v| v.is_string())
        .ok_or_else(|| invalid("op without id"))?;
    Ok((model.clone(), id.clone()))
}

/// `opToRustJson`.
pub fn op_to_engine(op: &Value) -> Result<Value> {
    let kind = op
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("op without `op`"))?;
    let (model, id) = key_fields(op)?;
    let mut out = match kind {
        "put" => json!({
            "op": "put", "model": model, "id": id,
            "fields": fields_to_engine(op.get("fields")),
            "sync_groups": op.get("syncGroups").filter(|g| g.is_array()).cloned().unwrap_or_else(|| json!([])),
        }),
        "patch" => json!({
            "op": "patch", "model": model, "id": id,
            "fields": fields_to_engine(op.get("fields")),
            "sync_groups": groups_or_null(op),
        }),
        "delete" => {
            json!({ "op": "delete", "model": model, "id": id, "sync_groups": groups_or_null(op) })
        }
        "crdtUpdate" => json!({
            "op": "crdtUpdate", "model": model, "id": id, "field": op["field"],
            "update": required_bytes(op.get("update"), "crdtUpdate.update")?,
            "sync_groups": groups_or_null(op),
        }),
        "crdtCheckpoint" => json!({
            "op": "crdtCheckpoint", "model": model, "id": id, "field": op["field"],
            "checkpoint": required_bytes(op.get("checkpoint"), "crdtCheckpoint.checkpoint")?,
            "covered_seq": op.get("coveredSeq").and_then(Value::as_u64).unwrap_or(0),
            "sync_groups": groups_or_null(op),
        }),
        "command" => json!({
            "op": "command", "name": op["name"], "model": model, "id": id,
            "payload": value_to_engine(op.get("payload").unwrap_or(&Value::Null)),
            "sync_groups": groups_or_null(op),
        }),
        "batch" => json!({
            "op": "batch", "model": model, "id": id,
            "ops": op.get("ops").and_then(Value::as_array).ok_or_else(|| invalid("batch without ops"))?
                .iter().map(op_to_engine).collect::<Result<Vec<_>>>()?,
            "sync_groups": groups_or_null(op),
        }),
        other => return Err(invalid(format!("unknown op {other}"))),
    };
    for name in ["route", "partition"] {
        if let Some(v) = op.get(name) {
            out[name] = v.clone();
        }
    }
    Ok(out)
}

/// `rustJsonToOp`, with bytes as `{"$bytes": [..]}`.
pub fn op_from_engine(op: &Value) -> Result<Value> {
    let kind = op
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("op without `op`"))?;
    let (model, id) = key_fields(op)?;
    let mut out = match kind {
        "put" | "patch" => {
            json!({ "op": kind, "model": model, "id": id, "fields": fields_from_engine(op.get("fields"))? })
        }
        "delete" => json!({ "op": "delete", "model": model, "id": id }),
        "crdtUpdate" => json!({
            "op": "crdtUpdate", "model": model, "id": id, "field": op["field"],
            "update": bytes_out(&required_bytes(op.get("update"), "update")?),
        }),
        "crdtCheckpoint" => json!({
            "op": "crdtCheckpoint", "model": model, "id": id, "field": op["field"],
            "checkpoint": bytes_out(&required_bytes(op.get("checkpoint"), "checkpoint")?),
            "coveredSeq": op.get("covered_seq").cloned().unwrap_or(json!(0)),
        }),
        "command" => json!({
            "op": "command", "name": op["name"], "model": model, "id": id,
            "payload": value_from_engine(op.get("payload").unwrap_or(&json!({ "t": "Null" })))?,
        }),
        "batch" => json!({
            "op": "batch", "model": model, "id": id,
            "ops": op.get("ops").and_then(Value::as_array).ok_or_else(|| invalid("batch without ops"))?
                .iter().map(op_from_engine).collect::<Result<Vec<_>>>()?,
        }),
        other => return Err(invalid(format!("unknown op {other}"))),
    };
    match op.get("sync_groups") {
        Some(g) if g.is_array() => out["syncGroups"] = g.clone(),
        _ if kind == "put" => out["syncGroups"] = json!([]),
        _ => {}
    }
    Ok(out)
}

/// The engine's `PendingMutation[]` as the server's `mutate` frame wants them.
pub fn mutations_from_engine(pending: &Value) -> Result<Value> {
    pending
        .as_array()
        .ok_or_else(|| invalid("pending mutations must be an array"))?
        .iter()
        .map(|m| {
            let mut op = op_from_engine(m.get("op").ok_or_else(|| invalid("pending mutation without op"))?)?;
            if let Some(partition) = m.get("partition") {
                op["partition"] = partition.clone();
            }
            Ok(json!({
                "localSeq": m.get("localSeq").cloned().unwrap_or(json!(0)),
                "clientEventId": m.get("clientEventId").cloned().unwrap_or(Value::Null),
                "op": op,
            }))
        })
        .collect::<Result<Vec<_>>>()
        .map(Value::Array)
}

// ---------------------------------------------------------------------------
// Server batches
// ---------------------------------------------------------------------------

/// `HostSync.engineBatch` for a stream without partitions: the engine's batch
/// for a server batch (`delta` frame or `/sync/delta` page) applied over a
/// replica at `head`, or `None` when it changes nothing. Writes the server
/// answered as already committed (`ackedClientEventIds`), folded into another
/// event (`coalescedClientEventIds`), or carried by an event the replica
/// already holds settle like rejected ones, so the engine drops them from
/// the pending queue.
pub fn batch_to_engine(batch: &Value, head: u64) -> Result<Option<Value>> {
    let mut rejected: Vec<Value> = batch
        .get("rejected")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let settle = |rejected: &mut Vec<Value>, cid: &Value, reason: &str| {
        if cid.is_string() {
            rejected.push(json!({ "clientEventId": cid, "reason": reason }));
        }
    };
    for cid in batch
        .get("ackedClientEventIds")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        settle(&mut rejected, cid, "already_committed");
    }
    let mut events = Vec::new();
    let mut max = head;
    let partition = batch.get("partitionId").and_then(Value::as_str);
    for ev in batch
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let primary = ev.get("clientEventId").cloned().unwrap_or(Value::Null);
        for cid in ev
            .get("coalescedClientEventIds")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if *cid != primary {
                settle(&mut rejected, cid, "coalesced");
            }
        }
        let seq = ev
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("event without seq"))?;
        if seq <= head && partition.is_none() && batch.get("partitionSeqs").is_none() {
            settle(&mut rejected, &primary, "already_committed");
            continue;
        }
        max = max.max(seq);
        let mut op = ev
            .get("op")
            .cloned()
            .ok_or_else(|| invalid("event without op"))?;
        // A put without groups keeps the row's: on a replica without the row it
        // would make an ungrouped one, so it takes the event's effective groups.
        let ev_groups = ev
            .get("syncGroups")
            .and_then(Value::as_array)
            .filter(|g| !g.is_empty());
        if op.get("op").and_then(Value::as_str) == Some("put")
            && op
                .get("syncGroups")
                .and_then(Value::as_array)
                .is_none_or(|g| g.is_empty())
        {
            if let Some(g) = ev_groups {
                op["syncGroups"] = Value::Array(g.clone());
            }
        }
        let mut out = json!({ "seq": seq, "clientEventId": primary, "op": op_to_engine(&op)? });
        if let Some(pid) = ev.get("partitionId").or_else(|| batch.get("partitionId")) {
            out["partitionId"] = pid.clone();
        }
        if let Some(c) = ev.get("coalescedClientEventIds").filter(|c| c.is_array()) {
            out["coalescedClientEventIds"] = c.clone();
        }
        events.push(out);
    }
    let head_seq = batch
        .get("headSeq")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .max(max);
    let mut out = json!({ "events": events, "rejected": rejected, "headSeq": head_seq });
    if let Some(vector) = batch.get("partitionSeqs") {
        out["partitionSeqs"] = vector.clone();
    }
    if let Some(mut keys) = batch.get("evictedKeys").cloned() {
        if let (Some(pid), Some(entries)) = (partition, keys.as_array_mut()) {
            for entry in entries {
                if entry.get("partitionId").is_none() {
                    entry["partitionId"] = json!(pid);
                }
            }
        }
        out["evictedKeys"] = keys;
    }
    if let Some(pid) = partition.filter(|_| out.get("partitionSeqs").is_none()) {
        out["partitionSeqs"] = json!({ (pid): batch["headSeq"] });
    }
    if events.is_empty() && rejected.is_empty() && head_seq <= head && out.get("partitionSeqs").is_none() {
        return Ok(None);
    }
    Ok(Some(out))
}

// ---------------------------------------------------------------------------
// Queries and schema
// ---------------------------------------------------------------------------

fn filter_to_engine(f: &Value) -> Result<Value> {
    let ty = f
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("filter without type"))?;
    let field = || f.get("field").cloned().unwrap_or(Value::Null);
    let val = |k: &str| f.get(k).map(value_to_engine).unwrap_or(Value::Null);
    Ok(match ty {
        "all" => json!({ "type": "all" }),
        "eq" | "ne" => {
            json!({ "type": ty, "field": field(), "value": value_to_engine(f.get("value").unwrap_or(&Value::Null)) })
        }
        "in" | "notIn" => json!({
            "type": ty, "field": field(),
            "values": f.get("values").and_then(Value::as_array).into_iter().flatten().map(value_to_engine).collect::<Vec<_>>(),
        }),
        "range" => {
            json!({ "type": "range", "field": field(), "gt": val("gt"), "gte": val("gte"), "lt": val("lt"), "lte": val("lte") })
        }
        "exists" => json!({ "type": "exists", "field": field() }),
        "prefix" => json!({ "type": "prefix", "field": field(), "prefix": f["prefix"] }),
        "text" => {
            let mut out = json!({ "type": "text", "field": field(), "query": f["query"] });
            if f.get("prefix").and_then(Value::as_bool) == Some(true) {
                out["prefix"] = json!(true);
            }
            out
        }
        "and" | "or" => json!({
            "type": ty,
            "clauses": f.get("clauses").and_then(Value::as_array).into_iter().flatten().map(filter_to_engine).collect::<Result<Vec<_>>>()?,
        }),
        "not" => {
            json!({ "type": "not", "clause": filter_to_engine(f.get("clause").ok_or_else(|| invalid("not without clause"))?)? })
        }
        other => return Err(invalid(format!("unknown filter type {other}"))),
    })
}

fn sort_to_engine(s: &Value) -> Value {
    json!({
        "field": s["field"],
        "direction": s.get("direction").cloned().unwrap_or(json!("asc")),
        "nulls": s.get("nulls").cloned().unwrap_or(json!("last")),
    })
}

/// `toWireQuerySpec` without cursors and aggregates: a client `QuerySpec`
/// (plain filter values, the shape `/sync/query` takes) as the engine's.
pub fn query_spec_to_engine(spec: &Value) -> Result<Value> {
    if spec.get("after").is_some_and(|a| !a.is_null())
        || spec.get("aggregate").is_some_and(|a| !a.is_null())
    {
        return Err(invalid(
            "cursors and aggregates are not supported in client query specs",
        ));
    }
    Ok(json!({
        "model": spec.get("model").filter(|m| m.is_string()).ok_or_else(|| invalid("query spec without model"))?,
        "filter": match spec.get("filter") { Some(f) if !f.is_null() => filter_to_engine(f)?, _ => Value::Null },
        "sort": spec.get("sort").and_then(Value::as_array).into_iter().flatten().map(sort_to_engine).collect::<Vec<_>>(),
        "limit": spec.get("limit").cloned().unwrap_or(Value::Null),
        "offset": spec.get("offset").cloned().unwrap_or(Value::Null),
        "after": null,
        "includeTotal": spec.get("includeTotal").cloned().unwrap_or(json!(false)),
        "select": spec.get("select").cloned().unwrap_or(Value::Null),
        "aggregate": null,
    }))
}

fn field_type_of_kind(kind: &str) -> Result<&'static str> {
    Ok(match kind {
        "int" | "float" => "number",
        "bool" => "boolean",
        "bytes" => "bytes",
        "json" => "json",
        "string" | "enum" | "ref" => "string",
        other => {
            return Err(invalid(format!(
                "unknown field kind '{other}' in the schema lockfile"
            )))
        }
    })
}

fn engine_crdt_codec_name(codec: &str) -> String {
    let canonical = codec.trim().to_lowercase().replace('-', "_");
    match canonical.as_str() {
        "yjs" | "yrs" => "yrs".into(),
        "pn_counter" | "lww_set" | "fractional_order" => canonical,
        _ => codec.into(),
    }
}

/// `schemaDescriptorOfIR` of a `syncbase.lock.json` (what `resolveSchema({ lockfile })` gives).
pub fn schema_from_lockfile(lock: &Value) -> Result<Value> {
    let models_ir = lock
        .get("ir")
        .and_then(|ir| ir.get("models"))
        .and_then(Value::as_array)
        .filter(|_| lock.get("lockfileVersion").and_then(Value::as_u64) == Some(1))
        .ok_or_else(|| {
            invalid("not a syncbase.lock.json this version reads: write it with 'syncbase lock'")
        })?;
    let mut models = Map::new();
    for m in models_ir {
        let name = m
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("model without name"))?;
        let mut fields = Vec::new();
        for f in m
            .get("fields")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let mut out = json!({
                "name": f["name"],
                "fieldType": field_type_of_kind(f.get("kind").and_then(Value::as_str).unwrap_or(""))?,
                "indexed": f.get("indexed").and_then(Value::as_bool).unwrap_or(false),
                "lazy": f.get("lazy").and_then(Value::as_bool).unwrap_or(false),
            });
            if f.get("fullText").and_then(Value::as_bool) == Some(true) {
                out["fullText"] = json!(true);
            }
            fields.push(out);
        }
        for c in m
            .get("crdtFields")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            fields.push(json!({
                "name": c["name"],
                "fieldType": "crdt",
                "indexed": false,
                "lazy": c.get("lazy").and_then(Value::as_bool).unwrap_or(true),
                "crdtCodec": engine_crdt_codec_name(c.get("codec").and_then(Value::as_str).unwrap_or("")),
            }));
        }
        let indexes: Vec<Value> = m
            .get("indexes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|i| json!({ "name": i["name"], "fields": i["fields"] }))
            .collect();
        models.insert(
            name.to_string(),
            json!({
                "name": name,
                "loadStrategy": m["loadStrategy"],
                "fields": fields,
                "indexes": indexes,
                "allowedSyncGroupPrefixes": m.get("allowedSyncGroupPrefixes").cloned().unwrap_or_else(|| json!([])),
            }),
        );
    }
    Ok(json!({ "models": models }))
}

// ---------------------------------------------------------------------------
// UniFFI exports (JSON strings in and out)
// ---------------------------------------------------------------------------

fn parse(s: &str) -> Result<Value> {
    Ok(serde_json::from_str(s)?)
}

fn dump(v: &Value) -> Result<String> {
    Ok(serde_json::to_string(v)?)
}

/// The engine `SchemaDescriptor` JSON of a `syncbase.lock.json`.
#[uniffi::export]
pub fn schema_json_from_lockfile(lockfile_json: String) -> Result<String> {
    dump(&schema_from_lockfile(&parse(&lockfile_json)?)?)
}

/// Server rows `[{key, row}]` as `hydrate_rows` input (`[[key, row]]`).
#[uniffi::export]
pub fn engine_rows_from_server(rows_json: String) -> Result<String> {
    dump(&rows_to_engine(&parse(&rows_json)?)?)
}

/// A server batch as `apply_server_batch` input over a replica at `head_seq`,
/// or `None` when it changes nothing (see `batch_to_engine`).
#[uniffi::export]
pub fn engine_batch_from_server(batch_json: String, head_seq: u64) -> Result<Option<String>> {
    batch_to_engine(&parse(&batch_json)?, head_seq)?
        .map(|b| dump(&b))
        .transpose()
}

/// A client `MutationOp` (plain values) as `apply_local` input.
#[uniffi::export]
pub fn engine_op_from_client(op_json: String) -> Result<String> {
    dump(&op_to_engine(&parse(&op_json)?)?)
}

/// `pending_mutations_json` output as the server's `mutations` (bytes as `$bytes`).
#[uniffi::export]
pub fn client_mutations_from_engine(pending_json: String) -> Result<String> {
    dump(&mutations_from_engine(&parse(&pending_json)?)?)
}

/// Engine `[[key, row]]` pairs (scans) as app rows `{model, id, fields, crdt}`.
#[uniffi::export]
pub fn client_rows_from_engine(rows_json: String) -> Result<String> {
    dump(&app_rows_from_engine(&parse(&rows_json)?)?)
}

/// A client `QuerySpec` (plain filter values) as `query_json` input.
#[uniffi::export]
pub fn engine_query_spec_from_client(spec_json: String) -> Result<String> {
    dump(&query_spec_to_engine(&parse(&spec_json)?)?)
}

/// `query_json` output as `{rows, total?, hasNext}` with app rows.
#[uniffi::export]
pub fn client_query_result_from_engine(result_json: String, model: String) -> Result<String> {
    dump(&app_query_result_from_engine(
        &parse(&result_json)?,
        &model,
    )?)
}
