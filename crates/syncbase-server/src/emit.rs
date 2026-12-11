//! Streaming response writers: JSON text as `JSON.stringify` writes the
//! client's value, or an `SBW1` frame byte-identical to
//! [`syncbase_core::encode_wire`] of the same value, written straight from
//! the engine's results without building a [`WireValue`] tree first.

use std::io::Write;

use syncbase_core::{WireValue, SBW1_MAGIC};

/// A writer of one value. Containers state their length up front (`SBW1`
/// prefixes it) and are closed with `end`.
pub trait Emit {
    fn null(&mut self);
    fn bool(&mut self, b: bool);
    fn num(&mut self, n: f64);
    fn str(&mut self, s: &str);
    fn bytes(&mut self, b: &[u8]);
    fn arr(&mut self, len: usize);
    fn obj(&mut self, len: usize);
    fn key(&mut self, k: &str);
    fn end(&mut self);
}

/// Write `v` (a value built as a tree) to `e`.
pub fn wire(e: &mut dyn Emit, v: &WireValue) {
    match v {
        WireValue::Null | WireValue::Undefined => e.null(),
        WireValue::Bool(b) => e.bool(*b),
        WireValue::Int(i) => e.num(f64::from(*i)),
        WireValue::Float(f) => e.num(*f),
        WireValue::String(s) => e.str(s),
        WireValue::Bytes(b) => e.bytes(b),
        WireValue::Array(items) => {
            e.arr(items.len());
            for i in items {
                wire(e, i);
            }
            e.end();
        }
        WireValue::Object(entries) => {
            let live = entries
                .iter()
                .filter(|(_, v)| !matches!(v, WireValue::Undefined));
            e.obj(live.clone().count());
            for (k, v) in live {
                e.key(k);
                wire(e, v);
            }
            e.end();
        }
    }
}

// ---------------------------------------------------------------------------
// JSON
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct Json {
    out: Vec<u8>,
    /// Per open container: whether it has an item yet, and its closing bracket.
    stack: Vec<(bool, u8)>,
    /// A key was written; its value follows without a separator.
    after_key: bool,
}

impl Json {
    pub fn with_capacity(n: usize) -> Self {
        Self {
            out: Vec::with_capacity(n),
            ..Self::default()
        }
    }

    fn sep(&mut self) {
        if std::mem::take(&mut self.after_key) {
            return;
        }
        if let Some((has, _)) = self.stack.last_mut() {
            if std::mem::replace(has, true) {
                self.out.push(b',');
            }
        }
    }
}

impl Emit for Json {
    fn null(&mut self) {
        self.sep();
        self.out.extend_from_slice(b"null");
    }
    fn bool(&mut self, b: bool) {
        self.sep();
        self.out
            .extend_from_slice(if b { b"true" } else { b"false" });
    }
    fn num(&mut self, f: f64) {
        self.sep();
        if !f.is_finite() {
            self.out.extend_from_slice(b"null");
        } else if f.fract() == 0.0 && f.abs() < 9.007_199_254_740_992e15 {
            // `-0` prints as `0`, as in JS.
            write_int(&mut self.out, f as i64);
        } else if f.fract() == 0.0 && f.abs() < 1e21 {
            let _ = write!(self.out, "{f:.0}");
        } else {
            // Shortest round-trip digits (no exponent; parses to the same number).
            let _ = write!(self.out, "{f}");
        }
    }
    fn str(&mut self, s: &str) {
        self.sep();
        write_json_str(&mut self.out, s);
    }
    fn bytes(&mut self, b: &[u8]) {
        self.sep();
        self.out.extend_from_slice(b"{\"__u8\":[");
        for (i, byte) in b.iter().enumerate() {
            if i > 0 {
                self.out.push(b',');
            }
            write_int(&mut self.out, i64::from(*byte));
        }
        self.out.extend_from_slice(b"]}");
    }
    fn arr(&mut self, _len: usize) {
        self.sep();
        self.out.push(b'[');
        self.stack.push((false, b']'));
    }
    fn obj(&mut self, _len: usize) {
        self.sep();
        self.out.push(b'{');
        self.stack.push((false, b'}'));
    }
    fn key(&mut self, k: &str) {
        self.sep();
        write_json_str(&mut self.out, k);
        self.out.push(b':');
        self.after_key = true;
    }
    fn end(&mut self) {
        if let Some((_, close)) = self.stack.pop() {
            self.out.push(close);
        }
    }
}

impl Json {
    pub fn finish(self) -> Vec<u8> {
        self.out
    }
}

fn write_int(out: &mut Vec<u8>, n: i64) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    let mut v = n.unsigned_abs();
    loop {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    if n < 0 {
        out.push(b'-');
    }
    out.extend_from_slice(&buf[i..]);
}

fn write_json_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    // Most text needs no escape: one pass the compiler vectorizes, one copy.
    if !bytes.iter().any(|&b| b < 0x20 || b == b'"' || b == b'\\') {
        out.extend_from_slice(bytes);
        out.push(b'"');
        return;
    }
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let esc: &[u8] = match b {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x08 => b"\\b",
            0x0c => b"\\f",
            0..=0x1f => b"",
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..i]);
        if esc.is_empty() {
            let _ = write!(out, "\\u{b:04x}");
        } else {
            out.extend_from_slice(esc);
        }
        start = i + 1;
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

// ---------------------------------------------------------------------------
// SBW1
// ---------------------------------------------------------------------------

// Tags of `packages/client/src/wire.ts` (and `syncbase_core::wire`).
const TAG_NULL: u8 = 0x00;
const TAG_FALSE: u8 = 0x02;
const TAG_TRUE: u8 = 0x03;
const TAG_INT32: u8 = 0x04;
const TAG_FLOAT64: u8 = 0x05;
const TAG_STRING: u8 = 0x06;
const TAG_BYTES: u8 = 0x07;
const TAG_ARRAY: u8 = 0x08;
const TAG_OBJECT: u8 = 0x09;

pub struct Sbw1 {
    out: Vec<u8>,
}

impl Sbw1 {
    pub fn with_capacity(n: usize) -> Self {
        let mut out = Vec::with_capacity(n.max(SBW1_MAGIC.len()));
        out.extend_from_slice(&SBW1_MAGIC);
        Self { out }
    }

    fn varint(&mut self, n: usize) {
        let mut v = n as u32;
        while v >= 0x80 {
            self.out.push((v as u8 & 0x7f) | 0x80);
            v >>= 7;
        }
        self.out.push(v as u8);
    }

    fn raw_str(&mut self, s: &str) {
        self.varint(s.len());
        self.out.extend_from_slice(s.as_bytes());
    }
}

impl Emit for Sbw1 {
    fn null(&mut self) {
        self.out.push(TAG_NULL);
    }
    fn bool(&mut self, b: bool) {
        self.out.push(if b { TAG_TRUE } else { TAG_FALSE });
    }
    fn num(&mut self, n: f64) {
        // `WireValue::number`: integral values in the int32 range are `Int`.
        if n.fract() == 0.0 && n >= f64::from(i32::MIN) && n <= f64::from(i32::MAX) {
            self.out.push(TAG_INT32);
            self.out.extend_from_slice(&(n as i32).to_le_bytes());
        } else {
            self.out.push(TAG_FLOAT64);
            self.out.extend_from_slice(&n.to_le_bytes());
        }
    }
    fn str(&mut self, s: &str) {
        self.out.push(TAG_STRING);
        self.raw_str(s);
    }
    fn bytes(&mut self, b: &[u8]) {
        self.out.push(TAG_BYTES);
        self.varint(b.len());
        self.out.extend_from_slice(b);
    }
    fn arr(&mut self, len: usize) {
        self.out.push(TAG_ARRAY);
        self.varint(len);
    }
    fn obj(&mut self, len: usize) {
        self.out.push(TAG_OBJECT);
        self.varint(len);
    }
    fn key(&mut self, k: &str) {
        self.raw_str(k);
    }
    fn end(&mut self) {}
}

impl Sbw1 {
    pub fn finish(self) -> Vec<u8> {
        self.out
    }
}
