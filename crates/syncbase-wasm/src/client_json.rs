//! Query results as the JSON text of an HTTP response: exactly what
//! `JSON.stringify` writes (with the `{"__u8":[...]}` replacer for
//! `Uint8Array`s) for `{ ...fromWireQueryResult(wire), headSeq }` or
//! `{ ...fromWireAggregateResult(wire), headSeq }`, without the wire JSON
//! and the JS objects in between.
//!
//! What that path does to values, done here the same way:
//!
//! - every number is a JS number: integers above 2^53 round, and numbers
//!   print as `Number.prototype.toString` prints them (`1e+21`, `1e-7`,
//!   `-0` as `0`); a non-finite one is `null`;
//! - an object built from a map lists integer keys (`"0"`, `"42"`)
//!   first, ascending, then the others in map order;
//! - a `Json` value is parsed (`JSON.parse`) and written again, so its
//!   numbers, keys and escapes follow the same rules; text that does not
//!   parse stays a string (rows reject it with an error on the JS path);
//! - bytes are `{"__u8":[...]}`.

use std::collections::BTreeMap;

use serde::Serialize;
use syncbase_core::{
    AggregateResult, CrdtFieldState, FieldValue, QueryCursor, QueryHit, QueryResult, RowState, Value,
};

/// `{ ...fromWireQueryResult(r), headSeq }` as `JSON.stringify` writes it.
pub fn query_result(r: &QueryResult, head_seq: f64) -> String {
    let mut out = String::with_capacity(256 + r.hits.len() * 256);
    out.push_str("{\"hits\":[");
    for (i, hit) in r.hits.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_hit(&mut out, hit);
    }
    out.push_str("],\"hasNext\":");
    out.push_str(if r.has_next { "true" } else { "false" });
    if let Some(total) = r.total {
        out.push_str(",\"total\":");
        write_number(&mut out, total as f64);
    }
    if let Some(c) = &r.next_cursor {
        out.push_str(",\"nextCursor\":");
        write_cursor(&mut out, c);
    }
    out.push_str(",\"headSeq\":");
    write_number(&mut out, head_seq);
    out.push('}');
    out
}

/// `{ ...fromWireAggregateResult(r), headSeq }` as `JSON.stringify` writes it.
pub fn aggregate_result(r: &AggregateResult, head_seq: f64) -> String {
    let mut out = String::with_capacity(64 + r.groups.len() * 64);
    out.push_str("{\"groups\":[");
    for (i, g) in r.groups.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"columns\":");
        write_map(&mut out, &g.columns, write_value);
        out.push('}');
    }
    out.push_str("],\"totalGroups\":");
    write_number(&mut out, r.total_groups as f64);
    out.push_str(",\"hasNext\":");
    out.push_str(if r.has_next { "true" } else { "false" });
    out.push_str(",\"headSeq\":");
    write_number(&mut out, head_seq);
    out.push('}');
    out
}

fn write_hit(out: &mut String, hit: &QueryHit) {
    out.push_str("{\"id\":");
    write_string(out, &hit.id);
    out.push_str(",\"fields\":");
    write_map(out, &hit.fields, write_value);
    // The wire writes a non-finite score as `null`, which the hit drops.
    if let Some(score) = hit.score.filter(|s| s.is_finite()) {
        out.push_str(",\"score\":");
        write_number(out, score);
    }
    if let Some(row) = &hit.row {
        out.push_str(",\"row\":");
        write_row(out, row);
    }
    out.push('}');
}

/// `rustJsonToRowState`.
fn write_row(out: &mut String, row: &RowState) {
    out.push_str("{\"fields\":");
    write_map(out, &row.fields, |out, entry| {
        out.push_str("{\"seq\":");
        write_number(out, entry.seq as f64);
        match &entry.value {
            FieldValue::Scalar(v) => {
                out.push_str(",\"kind\":\"scalar\",\"value\":");
                write_value(out, v);
            }
            FieldValue::Crdt(c) => {
                out.push_str(",\"kind\":\"crdt\",\"value\":");
                write_crdt(out, c);
            }
        }
        out.push('}');
    });
    out.push_str(",\"deletedAt\":");
    match row.deleted_at {
        Some(d) => write_number(out, d as f64),
        None => out.push_str("null"),
    }
    out.push_str(",\"recreatedSeq\":");
    write_number(out, row.recreated_seq as f64);
    out.push_str(",\"syncGroupsSeq\":");
    write_number(out, row.sync_groups_seq as f64);
    out.push_str(",\"syncGroups\":[");
    for (i, g) in row.sync_groups.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_string(out, g);
    }
    out.push_str("],\"updatedSeq\":");
    write_number(out, row.updated_seq as f64);
    if !row.field_stream_fence.is_empty() {
        out.push_str(",\"fieldStreamFence\":");
        write_wire(out, &row.field_stream_fence);
    }
    out.push('}');
}

fn write_crdt(out: &mut String, c: &CrdtFieldState) {
    out.push_str("{\"checkpoint\":");
    write_bytes(out, &c.checkpoint);
    out.push_str(",\"checkpointCoveredSeq\":");
    write_number(out, c.checkpoint_covered_seq as f64);
    out.push_str(",\"updates\":[");
    for (i, (seq, bytes)) in c.updates.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"seq\":");
        write_number(out, *seq as f64);
        out.push_str(",\"bytes\":");
        write_bytes(out, bytes);
        out.push('}');
    }
    out.push_str("]}");
}

/// `fromWireCursor`; its statistics pass through as the wire has them.
fn write_cursor(out: &mut String, c: &QueryCursor) {
    out.push_str("{\"version\":");
    write_number(out, f64::from(c.version));
    out.push_str(",\"model\":");
    write_string(out, &c.model);
    out.push_str(",\"bindingHash\":");
    write_string(out, &c.binding_hash);
    out.push_str(",\"sortValues\":[");
    for (i, v) in c.sort_values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_value(out, v);
    }
    out.push_str("],\"lastId\":");
    write_string(out, &c.last_id);
    if let Some(stats) = &c.score_stats {
        out.push_str(",\"scoreStats\":");
        write_wire(out, stats);
    }
    if !c.partition_score_stats.is_empty() {
        out.push_str(",\"partitionScoreStats\":");
        write_wire(out, &c.partition_score_stats);
    }
    out.push('}');
}

/// A value as its wire JSON parses and prints in JS.
fn write_wire(out: &mut String, v: &impl Serialize) {
    let json = serde_json::to_string(v).expect("statistics serialize");
    if !reparse(out, &json) {
        unreachable!("serde_json wrote JSON");
    }
}

/// `wireValueToJsValue` / `rustValueToScalar`.
fn write_value(out: &mut String, v: &Value) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::I64(i) => write_number(out, *i as f64),
        Value::F64(f) => write_number(out, *f),
        Value::String(s) => write_string(out, s),
        Value::Bytes(b) => write_bytes(out, b),
        Value::Json(text) => {
            if !reparse(out, text) {
                write_string(out, text);
            }
        }
    }
}

fn write_bytes(out: &mut String, bytes: &[u8]) {
    out.push_str("{\"__u8\":[");
    for (i, b) in bytes.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_u64(out, u64::from(*b));
    }
    out.push_str("]}");
}

/// An object built from `map`, keys in JS property order.
fn write_map<V>(out: &mut String, map: &BTreeMap<String, V>, mut write: impl FnMut(&mut String, &V)) {
    out.push('{');
    let mut first = true;
    let mut entry = |out: &mut String, k: &str, v: &V| {
        if !first {
            out.push(',');
        }
        first = false;
        write_string(out, k);
        out.push(':');
        write(out, v);
    };
    let mut indices: Vec<(u32, &str, &V)> = Vec::new();
    for (k, v) in map {
        match array_index(k) {
            Some(i) => indices.push((i, k, v)),
            None => continue,
        }
    }
    indices.sort_by_key(|(i, _, _)| *i);
    for (_, k, v) in &indices {
        entry(out, k, v);
    }
    for (k, v) in map {
        if array_index(k).is_none() {
            entry(out, k, v);
        }
    }
    out.push('}');
}

/// The array index a property key names (JS lists those keys first): a
/// canonical decimal below `2^32 - 1`.
pub(crate) fn array_index(key: &str) -> Option<u32> {
    let b = key.as_bytes();
    if b.is_empty() || b.len() > 10 || !b.iter().all(u8::is_ascii_digit) || (b.len() > 1 && b[0] == b'0') {
        return None;
    }
    key.parse::<u64>().ok().filter(|&n| n < u64::from(u32::MAX)).map(|n| n as u32)
}

/// `JSON.stringify` of a string (`QuoteJSONString`).
fn write_string(out: &mut String, s: &str) {
    out.push('"');
    let mut start = 0;
    for (i, c) in s.char_indices() {
        let esc = match c {
            '"' => "\\\"",
            '\\' => "\\\\",
            '\u{8}' => "\\b",
            '\u{c}' => "\\f",
            '\n' => "\\n",
            '\r' => "\\r",
            '\t' => "\\t",
            c if (c as u32) < 0x20 => "",
            _ => continue,
        };
        out.push_str(&s[start..i]);
        if esc.is_empty() {
            write_unit_escape(out, c as u16);
        } else {
            out.push_str(esc);
        }
        start = i + c.len_utf8();
    }
    out.push_str(&s[start..]);
    out.push('"');
}

fn write_unit_escape(out: &mut String, unit: u16) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push_str("\\u");
    for shift in [12, 8, 4, 0] {
        out.push(HEX[usize::from((unit >> shift) & 0xf)] as char);
    }
}

fn write_u64(out: &mut String, n: u64) {
    use std::fmt::Write;
    let _ = write!(out, "{n}");
}

/// `JSON.stringify` of a number: `Number.prototype.toString` of finite
/// numbers (shortest round-trip digits; plain notation for exponents from
/// -7 to 20), `null` otherwise.
pub(crate) fn write_number(out: &mut String, x: f64) {
    if !x.is_finite() {
        out.push_str("null");
        return;
    }
    if x == 0.0 {
        out.push('0');
        return;
    }
    if x.fract() == 0.0 && x.abs() < 1e15 {
        write_i64(out, x as i64);
        return;
    }
    // Shortest digits `d1.d2d3...` and exponent `e` of `x = d1.d2d3... * 10^e`.
    let sci = format!("{:e}", x.abs());
    let (mantissa, exp) = sci.split_once('e').expect("LowerExp writes an exponent");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let k = digits.len() as i32;
    let n = exp.parse::<i32>().expect("an integer exponent") + 1;
    if x < 0.0 {
        out.push('-');
    }
    if k <= n && n <= 21 {
        out.push_str(&digits);
        out.extend(std::iter::repeat_n('0', (n - k) as usize));
    } else if 0 < n && n <= 21 {
        out.push_str(&digits[..n as usize]);
        out.push('.');
        out.push_str(&digits[n as usize..]);
    } else if -6 < n && n <= 0 {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', (-n) as usize));
        out.push_str(&digits);
    } else {
        out.push_str(&digits[..1]);
        if k > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if n > 0 { '+' } else { '-' });
        write_u64(out, u64::from((n - 1).unsigned_abs()));
    }
}

fn write_i64(out: &mut String, n: i64) {
    use std::fmt::Write;
    let _ = write!(out, "{n}");
}

// ---------------------------------------------------------------------------
// JSON.parse, then JSON.stringify
// ---------------------------------------------------------------------------

/// Deepest nesting parsed; deeper text stays a string.
const MAX_DEPTH: usize = 512;

/// Write `JSON.stringify(JSON.parse(text))`; `false` (nothing written)
/// when `JSON.parse` would throw.
fn reparse(out: &mut String, text: &str) -> bool {
    let Some(v) = parse_json(text) else {
        return false;
    };
    v.write(out);
    true
}

/// `JSON.parse(text)`, `None` where it throws.
pub(crate) fn parse_json(text: &str) -> Option<Json> {
    let mut p = Parser { s: text.as_bytes(), i: 0 };
    let v = p.value(0)?;
    p.ws();
    (p.i == p.s.len()).then_some(v)
}

pub(crate) enum Json {
    Null,
    Bool(bool),
    Number(f64),
    /// UTF-16 code units (`JSON.parse` keeps lone surrogates).
    String(Vec<u16>),
    Array(Vec<Json>),
    /// Properties in JS order of creation; a repeated key keeps its place
    /// and takes the last value.
    Object(Vec<(Vec<u16>, Json)>),
}

impl Json {
    fn write(&self, out: &mut String) {
        match self {
            Json::Null => out.push_str("null"),
            Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Json::Number(x) => write_number(out, *x),
            Json::String(units) => write_units(out, units),
            Json::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write(out);
                }
                out.push(']');
            }
            Json::Object(props) => {
                let index = |k: &[u16]| String::from_utf16(k).ok().and_then(|k| array_index(&k));
                let mut indices: Vec<(u32, usize)> =
                    props.iter().enumerate().filter_map(|(i, (k, _))| index(k).map(|n| (n, i))).collect();
                indices.sort_unstable();
                let order = indices
                    .iter()
                    .map(|&(_, i)| i)
                    .chain((0..props.len()).filter(|&i| index(&props[i].0).is_none()));
                out.push('{');
                for (n, i) in order.enumerate() {
                    if n > 0 {
                        out.push(',');
                    }
                    write_units(out, &props[i].0);
                    out.push(':');
                    props[i].1.write(out);
                }
                out.push('}');
            }
        }
    }
}

/// `QuoteJSONString` of UTF-16 code units: lone surrogates escaped.
fn write_units(out: &mut String, units: &[u16]) {
    out.push('"');
    for r in char::decode_utf16(units.iter().copied()) {
        match r {
            Ok(c) => {
                let mut buf = [0u8; 4];
                let s: &str = c.encode_utf8(&mut buf);
                match c {
                    '"' | '\\' | '\u{0}'..='\u{1f}' => {
                        let quoted = {
                            let mut q = String::new();
                            write_string(&mut q, s);
                            q
                        };
                        out.push_str(&quoted[1..quoted.len() - 1]);
                    }
                    _ => out.push_str(s),
                }
            }
            Err(e) => write_unit_escape(out, e.unpaired_surrogate()),
        }
    }
    out.push('"');
}

struct Parser<'a> {
    s: &'a [u8],
    i: usize,
}

impl Parser<'_> {
    fn ws(&mut self) {
        while self.i < self.s.len() && matches!(self.s[self.i], b' ' | b'\t' | b'\n' | b'\r') {
            self.i += 1;
        }
    }

    fn eat(&mut self, lit: &[u8]) -> bool {
        if self.s[self.i..].starts_with(lit) {
            self.i += lit.len();
            true
        } else {
            false
        }
    }

    fn value(&mut self, depth: usize) -> Option<Json> {
        if depth > MAX_DEPTH {
            return None;
        }
        self.ws();
        match *self.s.get(self.i)? {
            b'n' => self.eat(b"null").then_some(Json::Null),
            b't' => self.eat(b"true").then_some(Json::Bool(true)),
            b'f' => self.eat(b"false").then_some(Json::Bool(false)),
            b'"' => self.string().map(Json::String),
            b'[' => {
                self.i += 1;
                let mut items = Vec::new();
                self.ws();
                if self.eat(b"]") {
                    return Some(Json::Array(items));
                }
                loop {
                    items.push(self.value(depth + 1)?);
                    self.ws();
                    if self.eat(b"]") {
                        return Some(Json::Array(items));
                    }
                    if !self.eat(b",") {
                        return None;
                    }
                }
            }
            b'{' => {
                self.i += 1;
                let mut props: Vec<(Vec<u16>, Json)> = Vec::new();
                self.ws();
                if self.eat(b"}") {
                    return Some(Json::Object(props));
                }
                loop {
                    self.ws();
                    if self.s.get(self.i) != Some(&b'"') {
                        return None;
                    }
                    let key = self.string()?;
                    self.ws();
                    if !self.eat(b":") {
                        return None;
                    }
                    let v = self.value(depth + 1)?;
                    match props.iter_mut().find(|(k, _)| *k == key) {
                        Some(p) => p.1 = v,
                        None => props.push((key, v)),
                    }
                    self.ws();
                    if self.eat(b"}") {
                        return Some(Json::Object(props));
                    }
                    if !self.eat(b",") {
                        return None;
                    }
                }
            }
            b'-' | b'0'..=b'9' => self.number().map(Json::Number),
            _ => None,
        }
    }

    fn digits(&mut self) -> usize {
        let start = self.i;
        while self.i < self.s.len() && self.s[self.i].is_ascii_digit() {
            self.i += 1;
        }
        self.i - start
    }

    fn number(&mut self) -> Option<f64> {
        let start = self.i;
        self.eat(b"-");
        if self.eat(b"0") {
            if self.s.get(self.i).is_some_and(u8::is_ascii_digit) {
                return None;
            }
        } else if self.digits() == 0 {
            return None;
        }
        if self.eat(b".") && self.digits() == 0 {
            return None;
        }
        if matches!(self.s.get(self.i), Some(b'e' | b'E')) {
            self.i += 1;
            if !self.eat(b"+") {
                self.eat(b"-");
            }
            if self.digits() == 0 {
                return None;
            }
        }
        std::str::from_utf8(&self.s[start..self.i]).ok()?.parse::<f64>().ok()
    }

    fn string(&mut self) -> Option<Vec<u16>> {
        self.i += 1; // the opening quote
        let mut units = Vec::new();
        loop {
            let b = *self.s.get(self.i)?;
            match b {
                b'"' => {
                    self.i += 1;
                    return Some(units);
                }
                b'\\' => {
                    let e = *self.s.get(self.i + 1)?;
                    self.i += 2;
                    let unit = match e {
                        b'"' => 0x22,
                        b'\\' => 0x5c,
                        b'/' => 0x2f,
                        b'b' => 0x08,
                        b'f' => 0x0c,
                        b'n' => 0x0a,
                        b'r' => 0x0d,
                        b't' => 0x09,
                        b'u' => {
                            let hex = std::str::from_utf8(self.s.get(self.i..self.i + 4)?).ok()?;
                            if !hex.bytes().all(|c| c.is_ascii_hexdigit()) {
                                return None;
                            }
                            self.i += 4;
                            u16::from_str_radix(hex, 16).ok()?
                        }
                        _ => return None,
                    };
                    units.push(unit);
                }
                0x00..=0x1f => return None,
                _ => {
                    // One UTF-8 character (the text is a `&str`).
                    let len = match b {
                        0x00..=0x7f => 1,
                        0xc0..=0xdf => 2,
                        0xe0..=0xef => 3,
                        _ => 4,
                    };
                    let c = std::str::from_utf8(self.s.get(self.i..self.i + len)?).ok()?;
                    units.extend(c.encode_utf16());
                    self.i += len;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn num(x: f64) -> String {
        let mut s = String::new();
        write_number(&mut s, x);
        s
    }

    fn re(text: &str) -> Option<String> {
        let mut s = String::new();
        reparse(&mut s, text).then_some(s)
    }

    #[test]
    fn numbers_print_as_js_does() {
        // Expected values from `String(x)` in JS.
        let cases: &[(f64, &str)] = &[
            (0.0, "0"),
            (-0.0, "0"),
            (1.0, "1"),
            (-5.0, "-5"),
            (0.5, "0.5"),
            (0.1 + 0.2, "0.30000000000000004"),
            (1e21, "1e+21"),
            (1e20, "100000000000000000000"),
            (123456789012345680000.0, "123456789012345680000"),
            (1e-6, "0.000001"),
            (1e-7, "1e-7"),
            (1.5e-7, "1.5e-7"),
            (-2.5e-10, "-2.5e-10"),
            (1.7976931348623157e308, "1.7976931348623157e+308"),
            (5e-324, "5e-324"),
            (9007199254740993.0, "9007199254740992"),
            (1e15, "1000000000000000"),
            (123.456, "123.456"),
            (f64::NAN, "null"),
            (f64::INFINITY, "null"),
        ];
        for (x, want) in cases {
            assert_eq!(num(*x), *want, "{x:e}");
        }
        assert_eq!(num(i64::MAX as f64), "9223372036854776000");
        assert_eq!(num(i64::MIN as f64), "-9223372036854776000");
    }

    #[test]
    fn json_round_trips_as_js_does() {
        // Expected values from `JSON.stringify(JSON.parse(text))` in JS.
        let cases: &[(&str, &str)] = &[
            (r#"{"b":1,"a":2,"10":3,"2":4,"01":5,"-1":6}"#, r#"{"2":4,"10":3,"b":1,"a":2,"01":5,"-1":6}"#),
            (r#"{"a":1,"b":2,"a":3}"#, r#"{"a":3,"b":2}"#),
            (r#" [1.0, 1e2, -0, 1E400, 0.000001, 1e-7 ] "#, r#"[1,100,0,null,0.000001,1e-7]"#),
            (r#""\u00e9\/\ud83d\ude00\ud800 \u001f\u007f""#, "\"é/😀\\ud800 \\u001f\u{7f}\""),
            (r#"{"4294967294":1,"4294967295":2}"#, r#"{"4294967294":1,"4294967295":2}"#),
            (r#"{"4294967295":2,"4294967294":1}"#, r#"{"4294967294":1,"4294967295":2}"#),
            (r#"[true,false,null,{}]"#, r#"[true,false,null,{}]"#),
            ("\"line\\nbreak\"", "\"line\\nbreak\""),
        ];
        for (text, want) in cases {
            assert_eq!(re(text).as_deref(), Some(*want), "{text}");
        }
        for bad in ["", "01", "1.", ".5", "[1,]", "{\"a\" 1}", "nul", "\"\t\"", "1 2", "{'a':1}", "+1", "[", "\"\\x\""] {
            assert_eq!(re(bad), None, "{bad}");
        }
    }

    #[test]
    fn strings_escape_as_js_does() {
        let mut s = String::new();
        write_string(&mut s, "a\"b\\c\u{1}\u{8}\u{2028}é\t");
        assert_eq!(s, "\"a\\\"b\\\\c\\u0001\\b\u{2028}é\\t\"");
    }
}
