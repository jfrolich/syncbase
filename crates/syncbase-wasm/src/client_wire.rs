//! Query results as the `SBW1` body of an HTTP response: exactly what
//! `encodeWire` (`packages/client/src/wire.ts`) writes for `{
//! ...fromWireQueryResult(wire), headSeq }` or `{
//! ...fromWireAggregateResult(wire), headSeq }`, without the wire JSON and
//! the JS objects in between ([`crate::client_json`] writes the same
//! objects as JSON).
//!
//! What that path does to values, done here the same way:
//!
//! - every number is a JS number (integers above 2^53 round), written as
//!   an int32 when it is an integer in its range (`-0` too), else as a
//!   float64; a non-finite `F64` or score is `null` in the wire JSON, so the
//!   value is `null` and the score is left out;
//! - an object built from a map lists integer keys (`"0"`, `"42"`) first,
//!   ascending, then the others in map order;
//! - a `Json` value is parsed (`JSON.parse`), so its numbers and keys follow
//!   the same rules (`1e400` is a float64 infinity, lone surrogates become
//!   U+FFFD as `TextEncoder` writes them); text that does not parse stays a
//!   string;
//! - bytes are bytes.

use std::collections::BTreeMap;

use serde::Serialize;
use syncbase_core::wire::{encode_wire, WireValue};
use syncbase_core::{
    AggregateResult, CrdtFieldState, FieldValue, QueryCursor, QueryHit, QueryResult, RowState,
    Value,
};

use crate::client_json::{array_index, parse_json, Json};

/// `encodeWire({ ...fromWireQueryResult(r), headSeq })`.
pub fn query_result(r: &QueryResult, head_seq: f64) -> Vec<u8> {
    let mut out = vec![
        (
            "hits".to_string(),
            WireValue::Array(r.hits.iter().map(hit).collect()),
        ),
        ("hasNext".to_string(), WireValue::Bool(r.has_next)),
    ];
    if let Some(total) = r.total {
        out.push(("total".into(), WireValue::number(total as f64)));
    }
    if let Some(c) = &r.next_cursor {
        out.push(("nextCursor".into(), cursor(c)));
    }
    out.push(("headSeq".into(), WireValue::number(head_seq)));
    encode_wire(&WireValue::Object(out))
}

/// `encodeWire({ ...fromWireAggregateResult(r), headSeq })`.
pub fn aggregate_result(r: &AggregateResult, head_seq: f64) -> Vec<u8> {
    let groups = r
        .groups
        .iter()
        .map(|g| WireValue::Object(vec![("columns".into(), map(&g.columns, value))]))
        .collect();
    encode_wire(&WireValue::Object(vec![
        ("groups".into(), WireValue::Array(groups)),
        (
            "totalGroups".into(),
            WireValue::number(r.total_groups as f64),
        ),
        ("hasNext".into(), WireValue::Bool(r.has_next)),
        ("headSeq".into(), WireValue::number(head_seq)),
    ]))
}

fn hit(h: &QueryHit) -> WireValue {
    let mut out = vec![
        ("id".to_string(), WireValue::String(h.id.clone())),
        ("fields".to_string(), map(&h.fields, value)),
    ];
    if let Some(score) = h.score.filter(|s| s.is_finite()) {
        out.push(("score".into(), WireValue::number(score)));
    }
    if let Some(r) = &h.row {
        out.push(("row".into(), row(r)));
    }
    WireValue::Object(out)
}

/// `rustJsonToRowState`.
fn row(r: &RowState) -> WireValue {
    let fields = map(&r.fields, |entry| {
        let (kind, v) = match &entry.value {
            FieldValue::Scalar(v) => ("scalar", value(v)),
            FieldValue::Crdt(c) => ("crdt", crdt(c)),
        };
        WireValue::Object(vec![
            ("seq".into(), WireValue::number(entry.seq as f64)),
            ("kind".into(), WireValue::String(kind.into())),
            ("value".into(), v),
        ])
    });
    let mut out = vec![
        ("fields".into(), fields),
        (
            "deletedAt".into(),
            r.deleted_at
                .map_or(WireValue::Null, |d| WireValue::number(d as f64)),
        ),
        (
            "recreatedSeq".into(),
            WireValue::number(r.recreated_seq as f64),
        ),
        (
            "syncGroupsSeq".into(),
            WireValue::number(r.sync_groups_seq as f64),
        ),
        (
            "syncGroups".into(),
            WireValue::Array(
                r.sync_groups
                    .iter()
                    .map(|g| WireValue::String(g.clone()))
                    .collect(),
            ),
        ),
        ("updatedSeq".into(), WireValue::number(r.updated_seq as f64)),
    ];
    if !r.field_stream_fence.is_empty() {
        out.push(("fieldStreamFence".into(), reparsed(&r.field_stream_fence)));
    }
    WireValue::Object(out)
}

fn crdt(c: &CrdtFieldState) -> WireValue {
    let updates = c
        .updates
        .iter()
        .map(|(seq, bytes)| {
            WireValue::Object(vec![
                ("seq".into(), WireValue::number(*seq as f64)),
                ("bytes".into(), WireValue::Bytes(bytes.clone())),
            ])
        })
        .collect();
    WireValue::Object(vec![
        ("checkpoint".into(), WireValue::Bytes(c.checkpoint.clone())),
        (
            "checkpointCoveredSeq".into(),
            WireValue::number(c.checkpoint_covered_seq as f64),
        ),
        ("updates".into(), WireValue::Array(updates)),
    ])
}

/// `fromWireCursor`; its statistics as `JSON.parse` reads their wire JSON.
fn cursor(c: &QueryCursor) -> WireValue {
    let mut out = vec![
        (
            "version".to_string(),
            WireValue::number(f64::from(c.version)),
        ),
        ("model".to_string(), WireValue::String(c.model.clone())),
        (
            "bindingHash".to_string(),
            WireValue::String(c.binding_hash.clone()),
        ),
        (
            "sortValues".to_string(),
            WireValue::Array(c.sort_values.iter().map(value).collect()),
        ),
        ("lastId".to_string(), WireValue::String(c.last_id.clone())),
    ];
    if let Some(stats) = &c.score_stats {
        out.push(("scoreStats".into(), reparsed(stats)));
    }
    if !c.partition_score_stats.is_empty() {
        out.push((
            "partitionScoreStats".into(),
            reparsed(&c.partition_score_stats),
        ));
    }
    WireValue::Object(out)
}

fn reparsed(v: &impl Serialize) -> WireValue {
    let json = serde_json::to_string(v).expect("statistics serialize");
    json_value(&parse_json(&json).expect("serde_json wrote JSON"))
}

/// `wireValueToJsValue` / `rustValueToScalar`.
fn value(v: &Value) -> WireValue {
    match v {
        Value::Null => WireValue::Null,
        Value::Bool(b) => WireValue::Bool(*b),
        Value::I64(i) => WireValue::number(*i as f64),
        Value::F64(f) if f.is_finite() => WireValue::number(*f),
        Value::F64(_) => WireValue::Null,
        Value::String(s) => WireValue::String(s.clone()),
        Value::Bytes(b) => WireValue::Bytes(b.clone()),
        Value::Json(text) => match parse_json(text) {
            Some(j) => json_value(&j),
            None => WireValue::String(text.clone()),
        },
    }
}

fn json_value(j: &Json) -> WireValue {
    match j {
        Json::Null => WireValue::Null,
        Json::Bool(b) => WireValue::Bool(*b),
        Json::Number(x) => WireValue::number(*x),
        Json::String(units) => WireValue::String(String::from_utf16_lossy(units)),
        Json::Array(items) => WireValue::Array(items.iter().map(json_value).collect()),
        Json::Object(props) => {
            let keyed: Vec<(String, &Json)> = props
                .iter()
                .map(|(k, v)| (String::from_utf16_lossy(k), v))
                .collect();
            let index = |k: &[u16]| String::from_utf16(k).ok().and_then(|k| array_index(&k));
            let mut indices: Vec<(u32, usize)> = props
                .iter()
                .enumerate()
                .filter_map(|(i, (k, _))| index(k).map(|n| (n, i)))
                .collect();
            indices.sort_unstable();
            let order = indices
                .iter()
                .map(|&(_, i)| i)
                .chain((0..props.len()).filter(|&i| index(&props[i].0).is_none()));
            WireValue::Object(
                order
                    .map(|i| (keyed[i].0.clone(), json_value(keyed[i].1)))
                    .collect(),
            )
        }
    }
}

/// An object built from `m`, keys in JS property order.
fn map<V>(m: &BTreeMap<String, V>, f: impl Fn(&V) -> WireValue) -> WireValue {
    let mut indices: Vec<(u32, &String, &V)> = m
        .iter()
        .filter_map(|(k, v)| array_index(k).map(|i| (i, k, v)))
        .collect();
    indices.sort_by_key(|(i, _, _)| *i);
    let mut out: Vec<(String, WireValue)> = Vec::with_capacity(m.len());
    out.extend(indices.into_iter().map(|(_, k, v)| (k.clone(), f(v))));
    out.extend(
        m.iter()
            .filter(|(k, _)| array_index(k).is_none())
            .map(|(k, v)| (k.clone(), f(v))),
    );
    WireValue::Object(out)
}
