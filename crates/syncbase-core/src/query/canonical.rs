use std::cmp::Ordering;

use crate::query::ast::TimeBucket;
use crate::value::Value;

/// Maximum canonical byte length of a single indexed value (matches Postindex's
/// `protocol.MAX_INDEXED_VALUE_BYTES`).
pub const MAX_INDEXED_VALUE_BYTES: usize = 4096;

/// Encode a scalar `Value` into an order-preserving canonical string, inspired by
/// Linear's Postindex canonical value encoding:
/// - `Bool`: `b:0` / `b:1`
/// - `I64`: `i:<16-char big-endian hex with sign bit flipped>`
/// - `F64`: `f:<16-char big-endian hex IEEE-754 order-preserving bits>` (`-0.0` normalized to `+0.0`)
/// - `String`: `s:<utf8>`
/// - `Bytes`: `x:<hex>`
/// - `Json`: `j:<json>`
///
/// Within any single type tag, lexicographic UTF-8 byte ordering is identical to
/// semantic ascending order. Returns `None` for `Value::Null` or non-finite floats.
pub fn encode_canonical_value(val: &Value) -> Option<String> {
    match val {
        Value::Null => None,
        Value::Bool(b) => Some(if *b {
            "b:1".to_string()
        } else {
            "b:0".to_string()
        }),
        Value::I64(v) => Some(format!("i:{:016x}", encode_ordered_i64(*v))),
        Value::F64(f) => {
            if !f.is_finite() {
                return None;
            }
            Some(format!("f:{:016x}", encode_ordered_f64(*f)))
        }
        Value::String(s) => Some(format!("s:{s}")),
        Value::Bytes(bytes) => {
            let mut out = String::with_capacity(2 + bytes.len() * 2);
            out.push_str("x:");
            for b in bytes {
                use std::fmt::Write;
                let _ = write!(&mut out, "{b:02x}");
            }
            Some(out)
        }
        Value::Json(j) => Some(format!("j:{j}")),
    }
}

/// Maximum characters of a `String` / `Json` value kept in an ordered-index key
/// (`Bytes` keep twice as many bytes). Uniform truncation keeps the key map
/// monotone (`a <= b` implies `key(a) <= key(b)`) and every key within
/// [`MAX_INDEXED_VALUE_BYTES`] (`2 + 1023 * 4` and `2 + 2047 * 2` bytes).
pub const ORDERED_KEY_MAX_CHARS: usize = (MAX_INDEXED_VALUE_BYTES - 2) / 4;
const ORDERED_KEY_MAX_BYTES: usize = (MAX_INDEXED_VALUE_BYTES - 2) / 2;

/// Encode a value as an `__ord:<field>` ordered-index key whose byte order is a
/// monotone image of [`compare_values`]:
///
/// - Type tags follow the `compare_values` type rank: `b:` (Bool) < `n:`
///   (Number) < `s:` (String) < `x:` (Bytes) < `z:` (Json).
/// - `I64` and `F64` share one exact numeric encoding
///   ([`encode_ordered_number`]), so `I64(5)` and `F64(5.0)` produce the same
///   key and every `i64` / `f64` pair (beyond 2^53, `±inf`, and NaN included)
///   sorts exactly as `compare_values` orders it.
/// - Strings and JSON keep their first [`ORDERED_KEY_MAX_CHARS`] chars, bytes
///   their first 2047 bytes, so distinct long values may share a key.
///
/// Equal values always get equal keys and `key(a) < key(b)` implies `a < b`, so
/// readers treat equal keys as ties and verify predicates on the row itself.
/// Returns `None` only for `Null`.
pub fn encode_ordered_index_key(val: &Value) -> Option<String> {
    match val {
        Value::Null => None,
        Value::Bool(b) => Some(if *b { "b:1" } else { "b:0" }.to_string()),
        Value::I64(_) | Value::F64(_) => encode_ordered_number(val).map(|n| format!("n:{n}")),
        Value::String(s) => Some(format!("s:{}", truncate_chars(s))),
        Value::Bytes(bytes) => {
            let kept = &bytes[..bytes.len().min(ORDERED_KEY_MAX_BYTES)];
            let mut out = String::with_capacity(2 + kept.len() * 2);
            out.push_str("x:");
            for b in kept {
                use std::fmt::Write;
                let _ = write!(&mut out, "{b:02x}");
            }
            Some(out)
        }
        Value::Json(j) => Some(format!("z:{}", truncate_chars(j))),
    }
}

/// Separator between the parts of an ordered compound key
/// ([`encode_compound_ordered_key`]). A NUL inside a part is written as
/// [`COMPOUND_ESCAPED_NUL`], which sorts after the separator, so the keys of
/// `(a, b)` sort as the tuples do: a part that ends sorts before every
/// continuation of it.
pub const COMPOUND_SEPARATOR: &str = "\u{0}\u{1}";
const COMPOUND_ESCAPED_NUL: &str = "\u{0}\u{2}";

fn push_compound_part(out: &mut String, part: &str) {
    if part.contains('\u{0}') {
        out.push_str(&part.replace('\u{0}', COMPOUND_ESCAPED_NUL));
    } else {
        out.push_str(part);
    }
}

/// The ordered key of a compound index for `values` (one per field, in the
/// index's order): each value's [`encode_ordered_index_key`], joined by
/// [`COMPOUND_SEPARATOR`]. Byte order of two keys is the order of the value
/// tuples (field by field, [`compare_values`]), up to the truncation of long
/// values. `None` when a value is null (the row has no entry).
pub fn encode_compound_ordered_key(values: &[&Value]) -> Option<String> {
    let mut out = String::new();
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push_str(COMPOUND_SEPARATOR);
        }
        push_compound_part(&mut out, &encode_ordered_index_key(v)?);
    }
    Some(out)
}

/// Bounds of every compound key whose first parts are `values`, as
/// `[lo, hi)`: `lo` is the prefix with its separator, `hi` the smallest key
/// after all of them. `None` when a value is null or its key is truncated
/// (another value shares it, so the range would not be exact).
pub fn compound_ordered_prefix(values: &[&Value]) -> Option<(String, String)> {
    let mut lo = String::new();
    for v in values {
        let k = encode_ordered_index_key(v)?;
        if k.starts_with("s:") || k.starts_with("z:") || k.starts_with("x:") {
            // Truncated keys stand for several values.
            let payload = &k[2..];
            let lossy = if k.starts_with("x:") {
                payload.len() >= 2 * ORDERED_KEY_MAX_BYTES
            } else {
                payload.chars().count() >= ORDERED_KEY_MAX_CHARS
            };
            if lossy {
                return None;
            }
        }
        push_compound_part(&mut lo, &k);
        lo.push_str(COMPOUND_SEPARATOR);
    }
    // The separator's last char plus one: past every continuation of the prefix.
    let mut hi = lo[..lo.len() - 1].to_string();
    hi.push('\u{2}');
    Some((lo, hi))
}

/// Ordered-index key range `[min, max)` matching every string that starts with
/// `prefix`, as `(min, max, max_inclusive)`.
pub fn ordered_prefix_range(prefix: &str) -> (String, String, bool) {
    let kept = truncate_chars(prefix);
    let min = format!("s:{kept}");
    if kept.len() < prefix.len() {
        // Every match truncates to the same key.
        return (min.clone(), min, true);
    }
    (min.clone(), prefix_successor(&min), false)
}

/// Smallest string greater than every string starting with `s` (non-empty).
pub(crate) fn prefix_successor(s: &str) -> String {
    let mut chars: Vec<char> = s.chars().collect();
    while let Some(last) = chars.pop() {
        let mut next = last as u32 + 1;
        if (0xD800..=0xDFFF).contains(&next) {
            next = 0xE000;
        }
        if let Some(c) = char::from_u32(next) {
            chars.push(c);
            return chars.into_iter().collect();
        }
    }
    // Only reachable when `s` is all `char::MAX`; tags keep it unreachable.
    String::from(char::MAX)
}

fn truncate_chars(s: &str) -> &str {
    match s.char_indices().nth(ORDERED_KEY_MAX_CHARS) {
        Some((idx, _)) => &s[..idx],
        None => s,
    }
}

/// Exact order-preserving 20-hex-char encoding shared by `I64` and `F64`
/// (`None` for non-numbers).
///
/// A number `x` is written as `(f, r)`: `f` is the largest `f64 <= x` (as
/// [`encode_ordered_f64`] bits, NaN above `+inf`) and `r = x - f` is the exact
/// non-negative integer residual (`< 2^10`, the widest `f64` gap inside the
/// `i64` range; always 0 for `F64` inputs). Distinct numbers differ in `f` or,
/// for `i64`s sharing a float floor, in `r`; equal numbers encode identically.
pub fn encode_ordered_number(val: &Value) -> Option<String> {
    let (floor, residual) = match val {
        Value::F64(f) if f.is_nan() => (u64::MAX, 0),
        Value::F64(f) => (encode_ordered_f64(*f), 0),
        Value::I64(i) => {
            let mut f = *i as f64;
            if f as i128 > *i as i128 {
                f = f.next_down();
            }
            let residual = (*i as i128 - f as i128) as u64;
            debug_assert!(residual < 1 << 16);
            (encode_ordered_f64(f), residual)
        }
        _ => return None,
    };
    Some(format!("{floor:016x}{residual:04x}"))
}

/// Flip the sign bit of `i64` so unsigned ordering matches signed ordering.
#[inline]
pub fn encode_ordered_i64(v: i64) -> u64 {
    (v as u64) ^ (1u64 << 63)
}

/// Map a finite IEEE-754 `f64` to a `u64` whose unsigned ordering matches total
/// numeric ordering (`-0.0` normalized to `+0.0`).
#[inline]
pub fn encode_ordered_f64(v: f64) -> u64 {
    let normalized = if v == 0.0 { 0.0f64 } else { v };
    let bits = normalized.to_bits();
    if (bits & (1u64 << 63)) == 0 {
        bits ^ (1u64 << 63)
    } else {
        !bits
    }
}

/// Semantic equality between two `Value`s, treating equal `I64` and `F64` numbers
/// (e.g., `I64(5)` and `F64(5.0)`) as equal so JSON-decoded numeric predicates
/// match integer-typed rows seamlessly.
pub fn values_equal(a: &Value, b: &Value) -> bool {
    compare_values(a, b) == Ordering::Equal
}

/// Deterministic total ordering over `Value` with cross-numeric harmony (`I64` <-> `F64`).
/// Type rank order: `Null < Bool < Number < String < Bytes < Json`.
pub fn compare_values(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::I64(x), Value::I64(y)) => x.cmp(y),
        (Value::F64(x), Value::F64(y)) => compare_f64(*x, *y),
        (Value::I64(x), Value::F64(y)) => compare_i64_f64(*x, *y),
        (Value::F64(x), Value::I64(y)) => compare_i64_f64(*y, *x).reverse(),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        (Value::Bytes(x), Value::Bytes(y)) => x.cmp(y),
        (Value::Json(x), Value::Json(y)) => x.cmp(y),
        _ => type_rank(a).cmp(&type_rank(b)),
    }
}

fn type_rank(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::I64(_) | Value::F64(_) => 2,
        Value::String(_) => 3,
        Value::Bytes(_) => 4,
        Value::Json(_) => 5,
    }
}

fn compare_f64(a: f64, b: f64) -> Ordering {
    if a.is_nan() && b.is_nan() {
        return Ordering::Equal;
    }
    if a.is_nan() {
        return Ordering::Greater;
    }
    if b.is_nan() {
        return Ordering::Less;
    }
    let a = if a == 0.0 { 0.0 } else { a };
    let b = if b == 0.0 { 0.0 } else { b };
    a.total_cmp(&b)
}

/// Exact comparison between an `i64` and an `f64` without precision loss near `2^53`.
fn compare_i64_f64(i: i64, f: f64) -> Ordering {
    if f.is_nan() {
        return Ordering::Less;
    }
    if f < (i64::MIN as f64) {
        return Ordering::Greater;
    }
    // 2^63 is exactly representable in f64; every i64 is strictly less than 2^63.
    const TWO_POW_63: f64 = 9223372036854775808.0;
    if f >= TWO_POW_63 {
        return Ordering::Less;
    }
    let trunc = f.trunc();
    let fi = trunc as i64;
    match i.cmp(&fi) {
        Ordering::Equal => {
            let frac = f - trunc;
            if frac > 0.0 {
                Ordering::Less
            } else if frac < 0.0 {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        }
        other => other,
    }
}

/// Extract a numeric `f64` if the value is `I64` or finite `F64`.
pub fn value_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::I64(n) => Some(*n as f64),
        Value::F64(f) if f.is_finite() => Some(*f),
        _ => None,
    }
}

/// Extract a timestamp in UTC milliseconds from either an `I64` (unix ms),
/// finite `F64` (unix ms), or ISO-8601 `String` (e.g. `2026-08-21T14:30:00Z`
/// or `2026-08-21T14:30:00.123+02:00` or `2026-08-21`).
pub fn value_as_timestamp_ms(v: &Value) -> Option<i64> {
    match v {
        Value::I64(ms) => Some(*ms),
        Value::F64(ms) if ms.is_finite() => Some(*ms as i64),
        Value::String(s) => parse_iso8601_utc_ms(s),
        _ => None,
    }
}

/// Parse an ISO-8601 datetime or date string into UTC milliseconds since Unix epoch.
pub fn parse_iso8601_utc_ms(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    // The text around the day and the second may be of any characters.
    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s.get(8..10)?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) {
        return None;
    }

    let (hour, min, sec, ms, tz_offset_min) = if b.len() == 10 {
        (0u32, 0u32, 0u32, 0u32, 0i64)
    } else {
        if b.len() < 19 || (b[10] != b'T' && b[10] != b't' && b[10] != b' ') {
            return None;
        }
        if b[13] != b':' || b[16] != b':' {
            return None;
        }
        let hour: u32 = s[11..13].parse().ok()?;
        let min: u32 = s[14..16].parse().ok()?;
        let sec: u32 = s.get(17..19)?.parse().ok()?;
        if hour > 23 || min > 59 || sec > 59 {
            return None;
        }
        let mut pos = 19;
        let mut ms: u32 = 0;
        if pos < b.len() && b[pos] == b'.' {
            pos += 1;
            let frac_start = pos;
            while pos < b.len() && b[pos].is_ascii_digit() {
                pos += 1;
            }
            let frac = &s[frac_start..pos];
            if frac.is_empty() {
                return None;
            }
            // Take up to 3 digits padded on right with zeros.
            let mut scaled = [b'0'; 3];
            for (idx, ch) in frac.as_bytes().iter().take(3).enumerate() {
                scaled[idx] = *ch;
            }
            ms = std::str::from_utf8(&scaled).ok()?.parse().ok()?;
        }
        let tz_offset_min = if pos == b.len() || (pos + 1 == b.len() && (b[pos] == b'Z' || b[pos] == b'z')) {
            0i64
        } else if pos + 6 == b.len() && (b[pos] == b'+' || b[pos] == b'-') && b[pos + 3] == b':' {
            let sign: i64 = if b[pos] == b'-' { -1 } else { 1 };
            let oh: i64 = s[pos + 1..pos + 3].parse().ok()?;
            let om: i64 = s[pos + 4..pos + 6].parse().ok()?;
            if oh > 14 || om > 59 || (oh == 14 && om != 0) {
                return None;
            }
            sign * (oh * 60 + om)
        } else {
            return None;
        };
        (hour, min, sec, ms, tz_offset_min)
    };

    let days = days_from_civil(year, month, day);
    let total_secs = days
        .checked_mul(86_400)?
        .checked_add((hour as i64) * 3_600 + (min as i64) * 60 + (sec as i64))?
        .checked_sub(tz_offset_min * 60)?;
    total_secs.checked_mul(1_000)?.checked_add(ms as i64)
}

/// Truncate a UTC epoch millisecond timestamp to the start of the requested `TimeBucket`
/// (UTC; `Week` starts on Monday per ISO-8601). `None` when that is before the first
/// time an `i64` holds.
pub fn date_trunc_utc_ms(ms: i64, bucket: TimeBucket) -> Option<i64> {
    const HOUR_MS: i64 = 3_600_000;
    const DAY_MS: i64 = 86_400_000;
    let days = ms.div_euclid(DAY_MS);
    let (start, unit) = match bucket {
        TimeBucket::Hour => (ms.div_euclid(HOUR_MS), HOUR_MS),
        TimeBucket::Day => (days, DAY_MS),
        // 1970-01-01 was a Thursday (weekday 3 where Mon = 0).
        TimeBucket::Week => (days - (days + 3).rem_euclid(7), DAY_MS),
        TimeBucket::Month => {
            let (year, month, _) = civil_from_days(days);
            (days_from_civil(year, month, 1), DAY_MS)
        }
    };
    start.checked_mul(unit)
}

/// Format a UTC epoch millisecond timestamp as canonical ISO-8601 (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn format_iso8601_utc_ms(ms: i64) -> String {
    const DAY_MS: i64 = 86_400_000;
    let days = ms.div_euclid(DAY_MS);
    let rem_ms = ms.rem_euclid(DAY_MS);
    let (year, month, day) = civil_from_days(days);
    let total_secs = rem_ms / 1_000;
    let millis = rem_ms % 1_000;
    let hour = total_secs / 3_600;
    let min = (total_secs % 3_600) / 60;
    let sec = total_secs % 60;
    if millis == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z")
    } else {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{millis:03}Z")
    }
}

/// Howard Hinnant's civil-date -> days-since-1970-01-01 conversion.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y - era * 400; // [0, 399]
    let m = month as i64;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + (day as i64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Howard Hinnant's days-since-1970-01-01 -> `(year, month, day)` conversion.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}
