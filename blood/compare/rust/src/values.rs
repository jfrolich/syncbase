use super::{slice, write, BinReader, BinWriter, RowState};
use serde_json::Value as Json;
use syncbase_core::{query::compare_values, RowsFrameCursor, Value};

// schema_ir's two conversions are private. Keep these adapters in sync with
// schema_ir.rs:399-432 and delegate parsing and printing to serde_json.
fn from_json(j: Json) -> Value {
    match j {
        Json::Null => Value::Null,
        Json::Bool(v) => Value::Bool(v),
        Json::Number(v) => v
            .as_i64()
            .map(Value::I64)
            .unwrap_or_else(|| Value::F64(v.as_f64().unwrap())),
        Json::String(v) => Value::String(v),
        _ => Value::Json(j.to_string()),
    }
}

fn to_json(v: Value) -> Json {
    match v {
        Value::Null => Json::Null,
        Value::Bool(v) => v.into(),
        Value::I64(v) => v.into(),
        Value::F64(v) => v.into(),
        Value::String(v) => v.into(),
        Value::Bytes(b) => Json::String(b.iter().map(|x| format!("{x:02x}")).collect()),
        Value::Json(s) => serde_json::from_str(&s).unwrap_or(Json::String(s)),
    }
}

fn run(op: u32, data: &[u8]) -> Option<Vec<u8>> {
    let mut r = BinReader::new(data);
    let mut w = BinWriter::new();
    match op {
        0 => {
            let a = Value::decode(&mut r).ok()?;
            let b = Value::decode(&mut r).ok()?;
            w.write_u8((compare_values(&a, &b) as i8 + 1) as u8);
            a.encode(&mut w);
            w.write_bool(a.to_index_key().is_some());
            if let Some(s) = a.to_index_key() {
                w.write_str(&s);
            }
            w.write_str(&to_json(a).to_string());
        }
        1 => from_json(serde_json::from_slice(data).ok()?).encode(&mut w),
        2 => {
            let mut a = RowState::decode(&mut r).ok()?;
            let b = RowState::decode(&mut r).ok()?;
            a.merge_from(&b);
            a.encode(&mut w);
            w.write_bool(a.is_tombstone());
            w.write_bool(a.is_deleted());
            w.write_u64(a.max_field_seq());
            let packed = syncbase_core::RowBytes::encode(&a);
            let mut filter = syncbase_core::SyncFilter::default();
            filter.sync_groups.insert("g:1".into());
            w.write_bool(packed.allows_sync_groups(&filter));
            w.write_bool(packed.is_deleted());
            if let Some(v) = packed.scalar_field("title") {
                v.encode(&mut w);
            }
            if let Some(v) = a.scalar_field("title") {
                v.encode(&mut w);
            }
        }
        3 => {
            let mut c = RowsFrameCursor::new(data.to_vec()).ok()?;
            while c.remaining() != 0 {
                w.write_raw(&syncbase_core::encode_rows(
                    c.next_chunk(2).ok()?.iter().map(|(k, v)| (k, v)),
                ));
            }
        }
        4 => {
            let mut c = syncbase_core::CrdtFieldState::decode(&mut r).ok()?;
            let updates = syncbase_core::CrdtFieldState::decode(&mut r).ok()?;
            for (seq, bytes) in updates.updates {
                c.push_update(seq, bytes);
            }
            c.encode(&mut w);
        }
        _ => return None,
    }
    Some(w.into_bytes())
}

#[no_mangle]
pub unsafe extern "C" fn sb_values(
    op: u32,
    p: *const u8,
    n: usize,
    out: *mut u8,
    cap: usize,
) -> i64 {
    match run(op, slice(p, n)) {
        Some(bytes) => write(&bytes, out, cap),
        None => -1,
    }
}
