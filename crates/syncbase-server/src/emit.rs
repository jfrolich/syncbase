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
    /// `num(i as f64)`, without the float round trip.
    fn int(&mut self, i: i64) {
        self.num(i as f64);
    }
    fn str(&mut self, s: &str);
    fn bytes(&mut self, b: &[u8]);
    fn arr(&mut self, len: usize);
    fn obj(&mut self, len: usize);
    fn key(&mut self, k: &str);
    fn end(&mut self);
}

/// Write `v` (a value built as a tree) to `e`.
pub fn wire<E: Emit + ?Sized>(e: &mut E, v: &WireValue) {
    match v {
        WireValue::Null | WireValue::Undefined => e.null(),
        WireValue::Bool(b) => e.bool(*b),
        WireValue::Int(i) => e.int(i64::from(*i)),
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

    #[inline]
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
    #[inline]
    fn null(&mut self) {
        self.sep();
        self.out.extend_from_slice(b"null");
    }
    #[inline]
    fn bool(&mut self, b: bool) {
        self.sep();
        self.out
            .extend_from_slice(if b { b"true" } else { b"false" });
    }
    #[inline]
    fn num(&mut self, f: f64) {
        self.sep();
        if f.abs() < 9.007_199_254_740_992e15 && f == (f as i64) as f64 {
            // `-0` prints as `0`, as in JS.
            write_int(&mut self.out, f as i64);
        } else if !f.is_finite() {
            self.out.extend_from_slice(b"null");
        } else if f.fract() == 0.0 && f.abs() < 1e21 {
            let _ = write!(self.out, "{f:.0}");
        } else {
            // Shortest round-trip digits (no exponent; parses to the same number).
            let _ = write!(self.out, "{f}");
        }
    }
    #[inline]
    fn int(&mut self, i: i64) {
        if i.unsigned_abs() < 1 << 53 {
            self.sep();
            write_int(&mut self.out, i);
        } else {
            self.num(i as f64);
        }
    }
    #[inline]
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
    #[inline]
    fn arr(&mut self, _len: usize) {
        self.sep();
        self.out.push(b'[');
        self.stack.push((false, b']'));
    }
    #[inline]
    fn obj(&mut self, _len: usize) {
        self.sep();
        self.out.push(b'{');
        self.stack.push((false, b'}'));
    }
    #[inline]
    fn key(&mut self, k: &str) {
        self.sep();
        write_json_str(&mut self.out, k);
        self.out.push(b':');
        self.after_key = true;
    }
    #[inline]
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

/// Two decimal digits of every number below 100.
const DIGITS: &[u8; 200] = b"0001020304050607080910111213141516171819\
2021222324252627282930313233343536373839\
4041424344454647484950515253545556575859\
6061626364656667686970717273747576777879\
8081828384858687888990919293949596979899";

#[inline]
fn write_int(out: &mut Vec<u8>, n: i64) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    let mut v = n.unsigned_abs();
    while v >= 100 {
        let d = (v % 100) as usize * 2;
        v /= 100;
        i -= 2;
        buf[i..i + 2].copy_from_slice(&DIGITS[d..d + 2]);
    }
    if v >= 10 {
        let d = v as usize * 2;
        i -= 2;
        buf[i..i + 2].copy_from_slice(&DIGITS[d..d + 2]);
    } else {
        i -= 1;
        buf[i] = b'0' + v as u8;
    }
    if n < 0 {
        out.push(b'-');
    }
    out.extend_from_slice(&buf[i..]);
}

/// Whether JSON text must escape a byte of `bytes` (a control character, `"` or `\\`).
#[inline]
fn needs_escape(bytes: &[u8]) -> bool {
    let escape = |b: u8| u8::from(b < 0x20) | u8::from(b == b'"') | u8::from(b == b'\\');
    // A count of a whole 32-byte chunk (no overflow) has no early exit, so
    // the compiler makes it a few vector compares.
    let mut chunks = bytes.chunks_exact(32);
    for chunk in &mut chunks {
        if chunk.iter().fold(0u8, |n, &b| n + escape(b)) != 0 {
            return true;
        }
    }
    // The tail (all of most keys and values) a word at a time (SWAR): a byte
    // below 0x20, `"` or `\\` sets the high bit of its byte in `hit`. The
    // last word overlaps the one before, so no byte is looked at alone.
    const ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH: u64 = 0x8080_8080_8080_8080;
    let hit = |w: u64| {
        let zero = |v: u64| v.wrapping_sub(ONES) & !v & HIGH;
        (w.wrapping_sub(ONES * 0x20) & !w & HIGH)
            | zero(w ^ (ONES * u64::from(b'"')))
            | zero(w ^ (ONES * u64::from(b'\\')))
    };
    let n = bytes.len();
    let tail = chunks.remainder();
    if n >= 8 {
        let word = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"));
        let mut found = hit(word(n - 8));
        let mut at = n - tail.len();
        while at + 8 < n {
            found |= hit(word(at));
            at += 8;
        }
        found != 0
    } else if n >= 4 {
        // Two overlapping halves, each padded with spaces (no escape) to a word.
        let half = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"));
        let pad = 0x2020_2020_0000_0000;
        hit(u64::from(half(0)) | pad) | hit(u64::from(half(n - 4)) | pad) != 0
    } else {
        bytes.iter().any(|&b| escape(b) != 0)
    }
}

#[inline]
fn write_json_str(out: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    // Most text needs no escape: one vectorized pass, one copy.
    if !needs_escape(bytes) {
        out.reserve(bytes.len() + 2);
        out.push(b'"');
        out.extend_from_slice(bytes);
        out.push(b'"');
        return;
    }
    out.push(b'"');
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
    #[inline]
    fn int(&mut self, i: i64) {
        match i32::try_from(i) {
            Ok(i) => {
                self.out.push(TAG_INT32);
                self.out.extend_from_slice(&i.to_le_bytes());
            }
            Err(_) => self.num(i as f64),
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn json(write: impl FnOnce(&mut Json)) -> String {
        let mut e = Json::default();
        write(&mut e);
        String::from_utf8(e.finish()).unwrap()
    }

    #[test]
    fn strings_escape_as_json_stringify_at_every_length_and_position() {
        // Bytes that need an escape, and neighbours that do not.
        let special = ["\"", "\\", "\n", "\u{0}", "\u{1f}", "\t"];
        let plain = [" ", "!", "#", "[", "]", "\u{7f}", "é", "/"];
        for len in 0..80 {
            let base: String = (0..len).map(|i| (b'a' + (i % 26) as u8) as char).collect();
            for at in 0..=len {
                for c in special.iter().chain(&plain) {
                    let mut s = base.clone();
                    s.insert_str(at, c);
                    assert_eq!(
                        json(|e| e.str(&s)),
                        serde_json::to_string(&s).unwrap(),
                        "{s:?}"
                    );
                }
            }
            assert_eq!(
                json(|e| e.str(&base)),
                serde_json::to_string(&base).unwrap()
            );
        }
    }

    #[test]
    fn integers_write_as_their_float_would() {
        let edges = [
            0,
            -1,
            9,
            10,
            99,
            100,
            i64::from(i32::MAX),
            i64::from(i32::MAX) + 1,
            i64::from(i32::MIN),
            i64::from(i32::MIN) - 1,
            (1 << 53) - 1,
            1 << 53,
            (1 << 53) + 1,
            -(1 << 53),
            1_700_000_000_123,
            i64::MAX,
            i64::MIN,
        ];
        for i in edges {
            assert_eq!(json(|e| e.int(i)), json(|e| e.num(i as f64)), "{i}");
            let sbw1 = |write: &dyn Fn(&mut Sbw1)| {
                let mut e = Sbw1::with_capacity(0);
                write(&mut e);
                e.finish()
            };
            assert_eq!(sbw1(&|e| e.int(i)), sbw1(&|e| e.num(i as f64)), "{i}");
        }
        assert_eq!(json(|e| e.int(-1_700_000_000_123)), "-1700000000123");
    }
}
