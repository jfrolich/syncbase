//! Order-preserving JSON <-> `WireValue` conversion for the `SBW1` helpers.
//!
//! Object keys keep their document order (so frames are byte-identical to
//! the TS encoder for the same JSON), integral numbers in the int32 range
//! become `Int`, and `{"$bytes": [u8, ...]}` maps to `WireValue::Bytes`.

use std::fmt;

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};
use syncbase_core::WireValue;

use crate::FfiError;

const BYTES_KEY: &str = "$bytes";

pub fn from_json(json: &str) -> Result<WireValue, FfiError> {
    Ok(serde_json::from_str::<Json>(json)?.0)
}

pub fn to_json(value: &WireValue) -> Result<String, FfiError> {
    Ok(serde_json::to_string(&JsonRef(value))?)
}

struct Json(WireValue);

impl<'de> Deserialize<'de> for Json {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(JsonVisitor).map(Json)
    }
}

struct JsonVisitor;

impl<'de> Visitor<'de> for JsonVisitor {
    type Value = WireValue;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_unit<E>(self) -> Result<WireValue, E> {
        Ok(WireValue::Null)
    }

    fn visit_bool<E>(self, b: bool) -> Result<WireValue, E> {
        Ok(WireValue::Bool(b))
    }

    fn visit_i64<E>(self, n: i64) -> Result<WireValue, E> {
        Ok(match i32::try_from(n) {
            Ok(i) => WireValue::Int(i),
            Err(_) => WireValue::Float(n as f64),
        })
    }

    fn visit_u64<E>(self, n: u64) -> Result<WireValue, E> {
        Ok(match i32::try_from(n) {
            Ok(i) => WireValue::Int(i),
            Err(_) => WireValue::Float(n as f64),
        })
    }

    fn visit_f64<E>(self, n: f64) -> Result<WireValue, E> {
        Ok(WireValue::number(n))
    }

    fn visit_str<E>(self, s: &str) -> Result<WireValue, E> {
        Ok(WireValue::String(s.to_string()))
    }

    fn visit_string<E>(self, s: String) -> Result<WireValue, E> {
        Ok(WireValue::String(s))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<WireValue, A::Error> {
        let mut items = Vec::new();
        while let Some(Json(v)) = seq.next_element()? {
            items.push(v);
        }
        Ok(WireValue::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<WireValue, A::Error> {
        let mut entries: Vec<(String, WireValue)> = Vec::new();
        while let Some((k, Json(v))) = map.next_entry::<String, Json>()? {
            entries.push((k, v));
        }
        if let [(k, WireValue::Array(items))] = entries.as_slice() {
            if k == BYTES_KEY {
                let bytes = items
                    .iter()
                    .map(|v| match v {
                        WireValue::Int(i) => u8::try_from(*i).ok(),
                        _ => None,
                    })
                    .collect::<Option<Vec<u8>>>()
                    .ok_or_else(|| de::Error::custom("`$bytes` must be an array of 0..=255"))?;
                return Ok(WireValue::Bytes(bytes));
            }
        }
        Ok(WireValue::Object(entries))
    }
}

struct JsonRef<'a>(&'a WireValue);

impl Serialize for JsonRef<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            WireValue::Null | WireValue::Undefined => s.serialize_unit(),
            WireValue::Bool(b) => s.serialize_bool(*b),
            WireValue::Int(i) => s.serialize_i32(*i),
            WireValue::Float(f) if f.is_finite() => s.serialize_f64(*f),
            WireValue::Float(_) => s.serialize_unit(),
            WireValue::String(v) => s.serialize_str(v),
            WireValue::Bytes(b) => {
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry(BYTES_KEY, b)?;
                m.end()
            }
            WireValue::Array(items) => {
                let mut seq = s.serialize_seq(Some(items.len()))?;
                for v in items {
                    seq.serialize_element(&JsonRef(v))?;
                }
                seq.end()
            }
            WireValue::Object(entries) => {
                let mut m = s.serialize_map(Some(entries.len()))?;
                for (k, v) in entries {
                    m.serialize_entry(k, &JsonRef(v))?;
                }
                m.end()
            }
        }
    }
}
