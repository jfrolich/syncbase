//! Built-in state-based CRDTs, wire-compatible with
//! `packages/client/src/builtin-crdts.ts`: every update is a full `SBW1`
//! state snapshot, and merging is a per-key max (LWW for fractional order).
//!
//! Merged output is byte-identical to the TS `mergeUpdates`, including JS
//! object key order (array-index keys ascending, then insertion order) and
//! UTF-16 code-unit string comparison.

use std::cmp::Ordering;

use crate::error::{Error, Result};
use crate::wire::{decode_wire, encode_wire, WireValue};

/// Compare strings by UTF-16 code units, like JS `<` / `>` on strings.
/// Identical to codepoint order for ASCII and BMP-only keys.
pub fn js_str_cmp(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// True for keys JS orders numerically before other own properties.
fn is_array_index(key: &str) -> bool {
    if key.is_empty() || key.len() > 10 || (key.len() > 1 && key.starts_with('0')) {
        return false;
    }
    key.bytes().all(|b| b.is_ascii_digit()) && key.parse::<u64>().is_ok_and(|n| n < u32::MAX as u64)
}

/// Insertion-ordered string-keyed map that iterates in JS property order.
#[derive(Debug, Clone, PartialEq)]
pub struct JsObject<V> {
    entries: Vec<(String, V)>,
}

impl<V> Default for JsObject<V> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl<V> JsObject<V> {
    pub fn get(&self, key: &str) -> Option<&V> {
        self.entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    pub fn insert(&mut self, key: &str, value: V) {
        match self.entries.iter_mut().find(|(k, _)| k == key) {
            Some((_, v)) => *v = value,
            None => self.entries.push((key.to_string(), value)),
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Entries in JS `Object.entries` order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &V)> {
        let mut index_keys: Vec<(u64, &(String, V))> = self
            .entries
            .iter()
            .filter(|(k, _)| is_array_index(k))
            .map(|e| (e.0.parse::<u64>().unwrap_or_default(), e))
            .collect();
        index_keys.sort_by_key(|(n, _)| *n);
        index_keys
            .into_iter()
            .map(|(_, e)| e)
            .chain(self.entries.iter().filter(|(k, _)| !is_array_index(k)))
            .map(|(k, v)| (k.as_str(), v))
    }
}

fn object_field<'a>(
    state: &'a WireValue,
    field: &str,
    codec: &str,
) -> Result<&'a [(String, WireValue)]> {
    state
        .get(field)
        .and_then(WireValue::as_object)
        .ok_or_else(|| Error::Serialization(format!("{codec} state is missing object '{field}'")))
}

fn number(v: &WireValue, codec: &str) -> Result<f64> {
    v.as_f64()
        .ok_or_else(|| Error::Serialization(format!("{codec} state contains a non-number")))
}

/// Merge `other` into `into` keeping the larger value per key.
fn merge_max(into: &mut JsObject<f64>, other: &[(String, WireValue)], codec: &str) -> Result<()> {
    for (k, v) in other {
        let v = number(v, codec)?;
        if v > into.get(k).copied().unwrap_or(0.0) {
            into.insert(k, v);
        }
    }
    Ok(())
}

fn encode_counts(map: &JsObject<f64>) -> WireValue {
    WireValue::Object(
        map.iter()
            .map(|(k, v)| (k.to_string(), WireValue::number(*v)))
            .collect(),
    )
}

/// Grow-only positive/negative counter (`pn_counter`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PnCounter {
    pub p: JsObject<f64>,
    pub n: JsObject<f64>,
}

impl PnCounter {
    pub const CODEC: &'static str = "pn_counter";

    pub fn value(&self) -> f64 {
        self.p.iter().map(|(_, v)| *v).sum::<f64>() - self.n.iter().map(|(_, v)| *v).sum::<f64>()
    }

    pub fn increment(&mut self, replica_id: &str, by: f64) {
        if by < 0.0 {
            return self.decrement(replica_id, -by);
        }
        let cur = self.p.get(replica_id).copied().unwrap_or(0.0);
        self.p.insert(replica_id, cur + by);
    }

    pub fn decrement(&mut self, replica_id: &str, by: f64) {
        if by < 0.0 {
            return self.increment(replica_id, -by);
        }
        let cur = self.n.get(replica_id).copied().unwrap_or(0.0);
        self.n.insert(replica_id, cur + by);
    }

    pub fn merge_state(&mut self, state: &WireValue) -> Result<()> {
        merge_max(
            &mut self.p,
            object_field(state, "p", Self::CODEC)?,
            Self::CODEC,
        )?;
        merge_max(
            &mut self.n,
            object_field(state, "n", Self::CODEC)?,
            Self::CODEC,
        )
    }

    pub fn to_state(&self) -> WireValue {
        WireValue::Object(vec![
            ("p".into(), encode_counts(&self.p)),
            ("n".into(), encode_counts(&self.n)),
        ])
    }
}

/// Last-writer-wins element set (`lww_set`); adds win timestamp ties.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LwwSet {
    pub adds: JsObject<f64>,
    pub removes: JsObject<f64>,
}

impl LwwSet {
    pub const CODEC: &'static str = "lww_set";

    /// Live items sorted by UTF-16 code units (JS default `sort()`).
    pub fn values(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .adds
            .iter()
            .filter(|(item, add_ts)| **add_ts >= self.removes.get(item).copied().unwrap_or(0.0))
            .map(|(item, _)| item.to_string())
            .collect();
        out.sort_by(|a, b| js_str_cmp(a, b));
        out
    }

    pub fn has(&self, item: &str) -> bool {
        let add_ts = self.adds.get(item).copied().unwrap_or(0.0);
        add_ts != 0.0 && add_ts >= self.removes.get(item).copied().unwrap_or(0.0)
    }

    fn next_ts(&self, item: &str, ts: f64) -> f64 {
        let add = self.adds.get(item).copied().unwrap_or(0.0);
        let rem = self.removes.get(item).copied().unwrap_or(0.0);
        ts.max(add + 1.0).max(rem + 1.0)
    }

    pub fn add(&mut self, item: &str, ts: f64) {
        let next = self.next_ts(item, ts);
        self.adds.insert(item, next);
    }

    pub fn remove(&mut self, item: &str, ts: f64) {
        let next = self.next_ts(item, ts);
        self.removes.insert(item, next);
    }

    pub fn merge_state(&mut self, state: &WireValue) -> Result<()> {
        merge_max(
            &mut self.adds,
            object_field(state, "adds", Self::CODEC)?,
            Self::CODEC,
        )?;
        merge_max(
            &mut self.removes,
            object_field(state, "removes", Self::CODEC)?,
            Self::CODEC,
        )
    }

    pub fn to_state(&self) -> WireValue {
        WireValue::Object(vec![
            ("adds".into(), encode_counts(&self.adds)),
            ("removes".into(), encode_counts(&self.removes)),
        ])
    }
}

// Fractional indexing (David Greenspan's algorithm, as `fractionalKeysBetween` in TS with
// `{ jitter: false }`): an integer part whose head gives its length (`a0`, `Zz`, `b00`), then
// a base-62 fraction that never ends in '0'. Appends step the integer, so keys stay short.

const DIGITS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
const SMALLEST_INTEGER: &[u8] = b"A00000000000000000000000000";

fn digit_value(c: u8) -> Option<usize> {
    match c {
        b'0'..=b'9' => Some((c - b'0') as usize),
        b'A'..=b'Z' => Some((c - b'A') as usize + 10),
        b'a'..=b'z' => Some((c - b'a') as usize + 36),
        _ => None,
    }
}

fn invalid_key(key: &[u8]) -> Error {
    Error::Validation(format!(
        "invalid fractional key '{}'",
        String::from_utf8_lossy(key)
    ))
}

fn integer_part(key: &[u8]) -> Result<&[u8]> {
    let n = match key.first() {
        Some(h @ b'a'..=b'z') => (h - b'a') as usize + 2,
        Some(h @ b'A'..=b'Z') => (b'Z' - h) as usize + 2,
        _ => return Err(invalid_key(key)),
    };
    key.get(..n).ok_or_else(|| invalid_key(key))
}

fn validate_key(key: &[u8]) -> Result<()> {
    let int = integer_part(key)?;
    if key == SMALLEST_INTEGER
        || key[1..].iter().any(|&c| digit_value(c).is_none())
        || (key.len() > int.len() && key.last() == Some(&b'0'))
    {
        return Err(invalid_key(key));
    }
    Ok(())
}

/// A fraction strictly between `a` (may be empty) and `b` (`None`: 1).
fn midpoint(a: &[u8], b: Option<&[u8]>) -> Vec<u8> {
    if let Some(b) = b {
        let n = (0..b.len())
            .take_while(|&i| a.get(i).copied().unwrap_or(b'0') == b[i])
            .count();
        if n > 0 {
            let mut out = b[..n].to_vec();
            out.extend(midpoint(a.get(n..).unwrap_or(&[]), Some(&b[n..])));
            return out;
        }
    }
    let da = a.first().and_then(|&c| digit_value(c)).unwrap_or(0);
    let db = b.map_or(DIGITS.len(), |b| digit_value(b[0]).unwrap_or(0));
    if db - da > 1 {
        return vec![DIGITS[(da + db).div_ceil(2)]];
    }
    if let Some(b) = b.filter(|b| b.len() > 1) {
        return vec![b[0]];
    }
    let mut out = vec![DIGITS[da]];
    out.extend(midpoint(a.get(1..).unwrap_or(&[]), None));
    out
}

fn increment_integer(x: &[u8]) -> Option<Vec<u8>> {
    let mut digs = x[1..].to_vec();
    for i in (0..digs.len()).rev() {
        let d = digit_value(digs[i])? + 1;
        if d < DIGITS.len() {
            digs[i] = DIGITS[d];
            return Some([&x[..1], &digs[..]].concat());
        }
        digs[i] = b'0';
    }
    match x[0] {
        b'Z' => Some(b"a0".to_vec()),
        b'z' => None,
        h => {
            if h + 1 > b'a' {
                digs.push(b'0')
            } else {
                digs.pop();
            }
            Some([&[h + 1][..], &digs[..]].concat())
        }
    }
}

fn decrement_integer(x: &[u8]) -> Option<Vec<u8>> {
    let mut digs = x[1..].to_vec();
    for i in (0..digs.len()).rev() {
        let d = digit_value(digs[i])?;
        if d > 0 {
            digs[i] = DIGITS[d - 1];
            return Some([&x[..1], &digs[..]].concat());
        }
        digs[i] = b'z';
    }
    match x[0] {
        b'a' => Some(b"Zz".to_vec()),
        b'A' => None,
        h => {
            if h - 1 < b'Z' {
                digs.push(b'z')
            } else {
                digs.pop();
            }
            Some([&[h - 1][..], &digs[..]].concat())
        }
    }
}

/// The key between two valid keys (or list ends).
fn key_between(a: Option<&[u8]>, b: Option<&[u8]>) -> Result<Vec<u8>> {
    let Some(a) = a else {
        let Some(b) = b else {
            return Ok(b"a0".to_vec());
        };
        let ib = integer_part(b)?;
        if ib == SMALLEST_INTEGER {
            return Ok([ib, &midpoint(&[], Some(&b[ib.len()..]))].concat());
        }
        if ib.len() < b.len() {
            return Ok(ib.to_vec());
        }
        return decrement_integer(ib).ok_or_else(|| {
            Error::Validation("no fractional key fits before the smallest key".into())
        });
    };
    let ia = integer_part(a)?;
    let fa = &a[ia.len()..];
    let Some(b) = b else {
        return Ok(increment_integer(ia).unwrap_or_else(|| [ia, &midpoint(fa, None)].concat()));
    };
    let ib = integer_part(b)?;
    if ia == ib {
        return Ok([ia, &midpoint(fa, Some(&b[ib.len()..]))].concat());
    }
    let i = increment_integer(ia)
        .ok_or_else(|| Error::Validation("no fractional key fits after the largest key".into()))?;
    Ok(if i.as_slice() < b {
        i
    } else {
        [ia, &midpoint(fa, None)].concat()
    })
}

fn keys_between(
    a: Option<&[u8]>,
    b: Option<&[u8]>,
    n: usize,
    out: &mut Vec<Vec<u8>>,
) -> Result<()> {
    match n {
        0 => {}
        1 => out.push(key_between(a, b)?),
        _ if b.is_none() => {
            let mut c = key_between(a, None)?;
            for _ in 1..n {
                let next = key_between(Some(&c), None)?;
                out.push(std::mem::replace(&mut c, next));
            }
            out.push(c);
        }
        _ if a.is_none() => {
            let start = out.len();
            let mut c = key_between(None, b)?;
            for _ in 1..n {
                let next = key_between(None, Some(&c))?;
                out.push(std::mem::replace(&mut c, next));
            }
            out.push(c);
            out[start..].reverse();
        }
        _ => {
            let c = key_between(a, b)?;
            keys_between(a, Some(&c), n / 2, out)?;
            out.push(c.clone());
            keys_between(Some(&c), b, n - n / 2 - 1, out)?;
        }
    }
    Ok(())
}

/// `n` sort keys in ascending order strictly between `prev` and `next` (`None`: the start or
/// end of the list), evenly spaced. The same keys as `fractionalKeysBetween(prev, next, n,
/// { jitter: false })` in TS; clients add jitter so concurrent inserts do not collide.
pub fn fractional_keys_between(
    prev: Option<&str>,
    next: Option<&str>,
    n: usize,
) -> Result<Vec<String>> {
    let (a, b) = (prev.map(str::as_bytes), next.map(str::as_bytes));
    if let Some(a) = a {
        validate_key(a)?;
    }
    if let Some(b) = b {
        validate_key(b)?;
    }
    if let (Some(a), Some(b)) = (a, b) {
        if a >= b {
            return Err(Error::Validation(format!(
                "fractional_key_between requires prev < next (got '{}' >= '{}')",
                String::from_utf8_lossy(a),
                String::from_utf8_lossy(b)
            )));
        }
    }
    let mut out = Vec::with_capacity(n);
    keys_between(a, b, n, &mut out)?;
    // Keys are ASCII digits by construction.
    Ok(out
        .into_iter()
        .map(|k| String::from_utf8(k).expect("ASCII key"))
        .collect())
}

/// A sort key strictly between `prev` and `next` (`None`: the start or end of the list),
/// matching `fractionalKeyBetween(prev, next, { jitter: false })` in TS.
pub fn fractional_key_between(prev: Option<&str>, next: Option<&str>) -> Result<String> {
    Ok(fractional_keys_between(prev, next, 1)?.remove(0))
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderPosition {
    pub key: String,
    pub ts: f64,
}

/// LWW fractional-index ordering (`fractional_order`) for Kanban/list moves.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FractionalOrder {
    pub positions: JsObject<OrderPosition>,
}

impl FractionalOrder {
    pub const CODEC: &'static str = "fractional_order";

    /// Item IDs ordered by key, then id (UTF-16 code-unit order).
    pub fn ordered_ids(&self) -> Vec<String> {
        let mut items: Vec<(&str, &OrderPosition)> = self.positions.iter().collect();
        items.sort_by(|a, b| js_str_cmp(&a.1.key, &b.1.key).then_with(|| js_str_cmp(a.0, b.0)));
        items.into_iter().map(|(id, _)| id.to_string()).collect()
    }

    pub fn key_of(&self, item_id: &str) -> Option<&str> {
        self.positions.get(item_id).map(|p| p.key.as_str())
    }

    pub fn move_between(
        &mut self,
        item_id: &str,
        after_id: Option<&str>,
        before_id: Option<&str>,
        ts: f64,
    ) -> Result<String> {
        let prev = after_id.and_then(|id| self.key_of(id));
        let next = before_id.and_then(|id| self.key_of(id));
        let key = fractional_key_between(prev, next)?;
        let cur_ts = self.positions.get(item_id).map_or(0.0, |p| p.ts);
        self.positions.insert(
            item_id,
            OrderPosition {
                key: key.clone(),
                ts: ts.max(cur_ts + 1.0),
            },
        );
        Ok(key)
    }

    pub fn merge_state(&mut self, state: &WireValue) -> Result<()> {
        for (id, entry) in object_field(state, "positions", Self::CODEC)? {
            let key = entry
                .get("key")
                .and_then(WireValue::as_str)
                .ok_or_else(|| Error::Serialization("fractional_order entry missing key".into()))?;
            let ts = number(entry.get("ts").unwrap_or(&WireValue::Null), Self::CODEC)?;
            let wins = match self.positions.get(id) {
                None => true,
                Some(cur) => {
                    ts > cur.ts || (ts == cur.ts && js_str_cmp(key, &cur.key) == Ordering::Greater)
                }
            };
            if wins {
                self.positions.insert(
                    id,
                    OrderPosition {
                        key: key.to_string(),
                        ts,
                    },
                );
            }
        }
        Ok(())
    }

    pub fn to_state(&self) -> WireValue {
        let positions = self
            .positions
            .iter()
            .map(|(id, p)| {
                (
                    id.to_string(),
                    WireValue::Object(vec![
                        ("key".into(), WireValue::String(p.key.clone())),
                        ("ts".into(), WireValue::number(p.ts)),
                    ]),
                )
            })
            .collect();
        WireValue::Object(vec![("positions".into(), WireValue::Object(positions))])
    }
}

/// Whether [`merge_builtin_crdt`] takes `update`, for one of its codecs. Its cost
/// is that of reading the update once.
pub(crate) fn is_builtin_update(codec_name: &str, update: &[u8]) -> bool {
    if update.is_empty() {
        return true;
    }
    let Ok(state) = decode_wire(update) else { return false };
    let entries = |name| state.get(name).and_then(WireValue::as_object);
    let counts = |name| entries(name).is_some_and(|all| all.iter().all(|(_, v)| v.as_f64().is_some()));
    match codec_name {
        PnCounter::CODEC => counts("p") && counts("n"),
        LwwSet::CODEC => counts("adds") && counts("removes"),
        _ => entries("positions").is_some_and(|all| {
            all.iter().all(|(_, v)| {
                v.get("key").and_then(WireValue::as_str).is_some() && v.get("ts").and_then(WireValue::as_f64).is_some()
            })
        }),
    }
}

/// Merge full-state `SBW1` updates of a built-in codec (`pn_counter`,
/// `lww_set`, `fractional_order`) into one compacted state, byte-identical to
/// the TS codec's `mergeUpdates`. Empty updates are skipped.
pub fn merge_builtin_crdt<U: AsRef<[u8]>>(codec_name: &str, updates: &[U]) -> Result<Vec<u8>> {
    let states = updates
        .iter()
        .map(AsRef::as_ref)
        .filter(|u| !u.is_empty())
        .map(decode_wire);
    let state = match codec_name {
        PnCounter::CODEC => {
            let mut doc = PnCounter::default();
            for s in states {
                doc.merge_state(&s?)?;
            }
            doc.to_state()
        }
        LwwSet::CODEC => {
            let mut doc = LwwSet::default();
            for s in states {
                doc.merge_state(&s?)?;
            }
            doc.to_state()
        }
        FractionalOrder::CODEC => {
            let mut doc = FractionalOrder::default();
            for s in states {
                doc.merge_state(&s?)?;
            }
            doc.to_state()
        }
        other => {
            return Err(Error::Validation(format!(
                "unknown built-in CRDT codec '{other}'"
            )))
        }
    };
    Ok(encode_wire(&state))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obj(entries: Vec<(&str, WireValue)>) -> WireValue {
        WireValue::Object(
            entries
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
        )
    }

    #[test]
    fn pn_counter_merges_per_replica_max() {
        let mut a = PnCounter::default();
        a.increment("a", 3.0);
        a.decrement("a", 1.0);
        let mut b = PnCounter::default();
        b.increment("b", 2.0);
        b.increment("a", 1.0);
        let merged = merge_builtin_crdt(
            "pn_counter",
            &[
                encode_wire(&a.to_state()),
                vec![],
                encode_wire(&b.to_state()),
            ],
        )
        .unwrap();
        let mut doc = PnCounter::default();
        doc.merge_state(&decode_wire(&merged).unwrap()).unwrap();
        assert_eq!(doc.value(), 4.0); // p: a=3, b=2; n: a=1
                                      // Commutative and idempotent.
        let again = merge_builtin_crdt("pn_counter", &[merged.clone(), merged.clone()]).unwrap();
        assert_eq!(again, merged);
    }

    #[test]
    fn js_key_order_puts_index_keys_first() {
        let state = obj(vec![
            (
                "p",
                obj(vec![
                    ("z", WireValue::Int(1)),
                    ("10", WireValue::Int(1)),
                    ("2", WireValue::Int(1)),
                    ("01", WireValue::Int(1)),
                ]),
            ),
            ("n", obj(vec![])),
        ]);
        let merged = merge_builtin_crdt("pn_counter", &[encode_wire(&state)]).unwrap();
        let decoded = decode_wire(&merged).unwrap();
        let keys: Vec<&str> = decoded
            .get("p")
            .unwrap()
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        assert_eq!(keys, vec!["2", "10", "z", "01"]);
    }

    #[test]
    fn lww_set_add_wins_ties_and_remove_later_wins() {
        let mut a = LwwSet::default();
        a.add("bug", 10.0);
        a.add("ui", 10.0);
        let mut b = LwwSet::default();
        b.remove("bug", 20.0);
        b.remove("ui", 10.0);
        let merged = merge_builtin_crdt(
            "lww_set",
            &[encode_wire(&a.to_state()), encode_wire(&b.to_state())],
        )
        .unwrap();
        let mut doc = LwwSet::default();
        doc.merge_state(&decode_wire(&merged).unwrap()).unwrap();
        assert_eq!(doc.values(), vec!["ui".to_string()]);
        assert!(!doc.has("bug"));
    }

    #[test]
    fn fractional_keys_match_typescript() {
        // Vectors from rocicorp/fractional-indexing, shared with the TS and Swift tests.
        for (a, b, want) in [
            (None, None, "a0"),
            (None, Some("a0"), "Zz"),
            (Some("a0"), None, "a1"),
            (Some("a0"), Some("a1"), "a0V"),
            (Some("a0V"), Some("a1"), "a0l"),
            (Some("Zz"), Some("a01"), "a0"),
            (None, Some("Y00"), "Xzzz"),
            (Some("bzz"), None, "c000"),
            (Some("a0"), Some("a0G"), "a08"),
            (Some("b125"), Some("b129"), "b127"),
            (
                Some("zzzzzzzzzzzzzzzzzzzzzzzzzzz"),
                None,
                "zzzzzzzzzzzzzzzzzzzzzzzzzzzV",
            ),
        ] {
            assert_eq!(fractional_key_between(a, b).unwrap(), want, "{a:?} {b:?}");
        }
        assert_eq!(
            fractional_keys_between(Some("a0"), Some("a1"), 2).unwrap(),
            ["a0G", "a0V"]
        );
        assert_eq!(
            fractional_keys_between(None, Some("a0"), 2).unwrap(),
            ["Zy", "Zz"]
        );
        assert_eq!(
            fractional_keys_between(None, None, 3).unwrap(),
            ["a0", "a1", "a2"]
        );
        for (a, b) in [
            (Some("a1"), Some("a0")),
            (Some("a00"), None),
            (Some("V"), None),
            (None, Some("A00000000000000000000000000")),
        ] {
            assert!(fractional_key_between(a, b).is_err(), "{a:?} {b:?}");
        }
    }

    #[test]
    fn fractional_order_lww_and_ordering() {
        let mut a = FractionalOrder::default();
        a.move_between("x", None, None, 1.0).unwrap();
        a.move_between("y", Some("x"), None, 1.0).unwrap();
        let mut b = a.clone();
        b.move_between("y", None, Some("x"), 5.0).unwrap();
        let merged = merge_builtin_crdt(
            "fractional_order",
            &[encode_wire(&a.to_state()), encode_wire(&b.to_state())],
        )
        .unwrap();
        let mut doc = FractionalOrder::default();
        doc.merge_state(&decode_wire(&merged).unwrap()).unwrap();
        assert_eq!(doc.ordered_ids(), vec!["y".to_string(), "x".to_string()]);
        assert!(merge_builtin_crdt("nope", &[merged]).is_err());
    }
}
