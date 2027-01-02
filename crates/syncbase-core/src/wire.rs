//! Compact `SBW1` binary wire codec, byte-compatible with
//! `packages/client/src/wire.ts`.
//!
//! Layout: 4-byte magic `SBW\x01` followed by one tagged value. Integers in
//! the int32 range use `TAG_INT32` (LE), other numbers `TAG_FLOAT64` (LE);
//! lengths are unsigned LEB128 varints (max 32 bits, like the TS reader).

use crate::error::{Error, Result};

pub const SBW1_MAGIC: [u8; 4] = [0x53, 0x42, 0x57, 0x01];

const TAG_NULL: u8 = 0x00;
const TAG_UNDEFINED: u8 = 0x01;
const TAG_FALSE: u8 = 0x02;
const TAG_TRUE: u8 = 0x03;
const TAG_INT32: u8 = 0x04;
const TAG_FLOAT64: u8 = 0x05;
const TAG_STRING: u8 = 0x06;
const TAG_BYTES: u8 = 0x07;
const TAG_ARRAY: u8 = 0x08;
const TAG_OBJECT: u8 = 0x09;
/// A list whose length was not known when it began: values up to a `TAG_END`. Only read here.
const TAG_LIST: u8 = 0x0a;
const TAG_END: u8 = 0x0b;

/// Dynamic value carried by an `SBW1` frame.
///
/// Objects keep their entries as an ordered list so encoding preserves the
/// key order of the source (TS `Object.entries` order) byte-for-byte.
#[derive(Debug, Clone, PartialEq)]
pub enum WireValue {
    Null,
    Undefined,
    Bool(bool),
    Int(i32),
    Float(f64),
    String(String),
    Bytes(Vec<u8>),
    Array(Vec<WireValue>),
    Object(Vec<(String, WireValue)>),
}

impl WireValue {
    /// Build a number the way the TS encoder classifies it: integral values in
    /// the int32 range become `Int`, everything else `Float`.
    pub fn number(n: f64) -> Self {
        if n.fract() == 0.0 && n >= i32::MIN as f64 && n <= i32::MAX as f64 {
            WireValue::Int(n as i32)
        } else {
            WireValue::Float(n)
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            WireValue::Int(i) => Some(*i as f64),
            WireValue::Float(f) => Some(*f),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            WireValue::String(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_object(&self) -> Option<&[(String, WireValue)]> {
        match self {
            WireValue::Object(entries) => Some(entries),
            _ => None,
        }
    }

    /// Look up an object entry by key (last write wins, like a JS object).
    pub fn get(&self, key: &str) -> Option<&WireValue> {
        self.as_object()?
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }
}

fn write_varint(out: &mut Vec<u8>, n: u32) {
    let mut v = n;
    while v >= 0x80 {
        out.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    write_varint(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

fn write_value(out: &mut Vec<u8>, val: &WireValue) {
    match val {
        WireValue::Null => out.push(TAG_NULL),
        WireValue::Undefined => out.push(TAG_UNDEFINED),
        WireValue::Bool(false) => out.push(TAG_FALSE),
        WireValue::Bool(true) => out.push(TAG_TRUE),
        WireValue::Int(i) => {
            out.push(TAG_INT32);
            out.extend_from_slice(&i.to_le_bytes());
        }
        WireValue::Float(f) => {
            out.push(TAG_FLOAT64);
            out.extend_from_slice(&f.to_le_bytes());
        }
        WireValue::String(s) => {
            out.push(TAG_STRING);
            write_str(out, s);
        }
        WireValue::Bytes(b) => {
            out.push(TAG_BYTES);
            write_varint(out, b.len() as u32);
            out.extend_from_slice(b);
        }
        WireValue::Array(items) => {
            out.push(TAG_ARRAY);
            write_varint(out, items.len() as u32);
            for item in items {
                write_value(out, item);
            }
        }
        WireValue::Object(entries) => {
            // The TS encoder drops `undefined` object entries.
            let live = entries
                .iter()
                .filter(|(_, v)| !matches!(v, WireValue::Undefined));
            out.push(TAG_OBJECT);
            write_varint(out, live.clone().count() as u32);
            for (k, v) in live {
                write_str(out, k);
                write_value(out, v);
            }
        }
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize, context: &'static str) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|end| *end <= self.buf.len())
            .ok_or(Error::UnexpectedEof(context))?;
        let out = &self.buf[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1, "SBW1")?[0])
    }

    fn varint(&mut self) -> Result<u32> {
        let mut result: u64 = 0;
        let mut shift = 0u32;
        loop {
            let b = self.u8()?;
            result |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                return Ok(result as u32);
            }
            shift += 7;
            if shift > 35 {
                return Err(Error::Serialization("varint overflow in SBW1".into()));
            }
        }
    }

    fn str(&mut self) -> Result<String> {
        let len = self.varint()? as usize;
        let bytes = self.take(len, "SBW1 string")?;
        Ok(String::from_utf8_lossy(bytes).into_owned())
    }

    fn value(&mut self, depth: usize) -> Result<WireValue> {
        if depth > 512 {
            return Err(Error::Serialization("SBW1 nesting too deep".into()));
        }
        let tag = self.u8()?;
        Ok(match tag {
            TAG_NULL => WireValue::Null,
            TAG_UNDEFINED => WireValue::Undefined,
            TAG_FALSE => WireValue::Bool(false),
            TAG_TRUE => WireValue::Bool(true),
            TAG_INT32 => {
                let b = self.take(4, "SBW1 int32")?;
                WireValue::Int(i32::from_le_bytes([b[0], b[1], b[2], b[3]]))
            }
            TAG_FLOAT64 => {
                let b = self.take(8, "SBW1 float64")?;
                let mut arr = [0u8; 8];
                arr.copy_from_slice(b);
                WireValue::Float(f64::from_le_bytes(arr))
            }
            TAG_STRING => WireValue::String(self.str()?),
            TAG_BYTES => {
                let len = self.varint()? as usize;
                WireValue::Bytes(self.take(len, "SBW1 bytes")?.to_vec())
            }
            TAG_ARRAY => {
                let len = self.varint()? as usize;
                let mut items = Vec::with_capacity(len.min(self.buf.len()));
                for _ in 0..len {
                    items.push(self.value(depth + 1)?);
                }
                WireValue::Array(items)
            }
            TAG_OBJECT => {
                let len = self.varint()? as usize;
                let mut entries = Vec::with_capacity(len.min(self.buf.len()));
                for _ in 0..len {
                    let k = self.str()?;
                    let v = self.value(depth + 1)?;
                    entries.push((k, v));
                }
                WireValue::Object(entries)
            }
            TAG_LIST => {
                let mut items = Vec::new();
                while self.buf.get(self.pos).is_some_and(|&b| b != TAG_END) {
                    items.push(self.value(depth + 1)?);
                }
                self.u8()?;
                WireValue::Array(items)
            }
            tag => {
                return Err(Error::InvalidTag {
                    context: "SBW1",
                    tag,
                })
            }
        })
    }
}

/// True when `bytes` starts with the `SBW1` magic.
pub fn is_syncbase_binary(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && bytes[..4] == SBW1_MAGIC
}

/// Encode a value as an `SBW1` frame.
pub fn encode_wire(value: &WireValue) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(&SBW1_MAGIC);
    write_value(&mut out, value);
    out
}

/// Decode an `SBW1` frame. Trailing bytes after the root value are ignored,
/// like the TS decoder.
pub fn decode_wire(bytes: &[u8]) -> Result<WireValue> {
    if !is_syncbase_binary(bytes) {
        return Err(Error::Serialization(
            "invalid SBW1 binary frame magic".into(),
        ));
    }
    Reader {
        buf: &bytes[4..],
        pos: 0,
    }
    .value(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_like_typescript() {
        // encodeWire({ a: 1, b: "hi", c: [true, null], d: 1.5 })
        let v = WireValue::Object(vec![
            ("a".into(), WireValue::Int(1)),
            ("b".into(), WireValue::String("hi".into())),
            (
                "c".into(),
                WireValue::Array(vec![WireValue::Bool(true), WireValue::Null]),
            ),
            ("d".into(), WireValue::Float(1.5)),
            ("skip".into(), WireValue::Undefined),
        ]);
        let bytes = encode_wire(&v);
        let mut expected = vec![0x53, 0x42, 0x57, 0x01, 0x09, 0x04];
        expected.extend([0x01, b'a', 0x04, 1, 0, 0, 0]);
        expected.extend([0x01, b'b', 0x06, 0x02, b'h', b'i']);
        expected.extend([0x01, b'c', 0x08, 0x02, 0x03, 0x00]);
        expected.extend([0x01, b'd', 0x05]);
        expected.extend(1.5f64.to_le_bytes());
        assert_eq!(bytes, expected);

        let decoded = decode_wire(&bytes).unwrap();
        let WireValue::Object(mut entries) = v else {
            unreachable!()
        };
        entries.pop();
        assert_eq!(decoded, WireValue::Object(entries));
    }

    #[test]
    fn roundtrips_bytes_varints_and_negative_ints() {
        let v = WireValue::Array(vec![
            WireValue::Bytes(vec![7; 300]),
            WireValue::Int(-5),
            WireValue::number(3_000_000_000.0),
            WireValue::Undefined,
            WireValue::String("ünïcode".into()),
        ]);
        let bytes = encode_wire(&v);
        // 300 = 0xAC 0x02 as LEB128
        assert_eq!(&bytes[6..9], &[0x07, 0xAC, 0x02]);
        assert_eq!(decode_wire(&bytes).unwrap(), v);
        assert_eq!(WireValue::number(3_000_000_000.0), WireValue::Float(3e9));
        assert_eq!(WireValue::number(-0.0), WireValue::Int(0));
    }

    #[test]
    fn a_list_may_come_without_its_length() {
        let frame = b"SBW\x01\x0a\x03\x0a\x0b\x04\x05\x00\x00\x00\x0b";
        let list = WireValue::Array(vec![
            WireValue::Bool(true),
            WireValue::Array(vec![]),
            WireValue::Int(5),
        ]);
        assert_eq!(decode_wire(frame).unwrap(), list);
        for n in 4..frame.len() {
            assert!(decode_wire(&frame[..n]).is_err());
        }
    }

    #[test]
    fn rejects_bad_frames() {
        assert!(decode_wire(&[1, 2, 3]).is_err());
        assert!(decode_wire(&[0x53, 0x42, 0x57, 0x01, 0x0a]).is_err());
        assert!(decode_wire(&[0x53, 0x42, 0x57, 0x01, 0x06, 0x05, b'a']).is_err());
    }
}
