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

const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
const MID_CHAR: u8 = ALPHABET[ALPHABET.len() / 2];

fn alphabet_index(c: Option<&u8>) -> i64 {
    c.and_then(|c| ALPHABET.iter().position(|a| a == c))
        .map_or(-1, |i| i as i64)
}

/// Key strictly between `prev` and `next` in ASCII order, matching
/// `fractionalKeyBetween` in TS for valid keys (alphabet-only, not ending in
/// '0'). Returns `Err` instead of an out-of-order key when no key fits.
pub fn fractional_key_between(prev: Option<&str>, next: Option<&str>) -> Result<String> {
    let a = prev.unwrap_or("").as_bytes();
    let b = next.unwrap_or("").as_bytes();
    if !a.is_empty() && !b.is_empty() && a >= b {
        return Err(Error::Validation(format!(
            "fractional_key_between requires prev < next (got '{}' >= '{}')",
            String::from_utf8_lossy(a),
            String::from_utf8_lossy(b)
        )));
    }
    let mut prefix: Vec<u8> = Vec::new();
    let mut i = 0;
    loop {
        let lo = if i < a.len() {
            alphabet_index(a.get(i))
        } else {
            0
        };
        let hi = if !b.is_empty() && i < b.len() {
            alphabet_index(b.get(i))
        } else {
            ALPHABET.len() as i64
        };
        if hi - lo > 1 {
            let mid = (lo + hi).div_euclid(2);
            prefix.push(ALPHABET[mid as usize]);
            break;
        }
        prefix.push(if i < a.len() { a[i] } else { ALPHABET[0] });
        i += 1;
        if i > 64 {
            prefix.push(MID_CHAR);
            break;
        }
    }
    // The digit walk assumes alphabet-only bounds that do not end in '0'. For
    // other bounds, fall back to `prev + MID_CHAR`, and never return a key
    // outside `(prev, next)`.
    let strictly_between = |key: &[u8]| (a.is_empty() || a < key) && (b.is_empty() || key < b);
    if !strictly_between(&prefix) {
        prefix = [a, &[MID_CHAR]].concat();
        if !strictly_between(&prefix) {
            return Err(Error::Validation(format!(
                "no fractional key fits between '{}' and '{}'",
                String::from_utf8_lossy(a),
                String::from_utf8_lossy(b)
            )));
        }
    }
    Ok(String::from_utf8_lossy(&prefix).into_owned())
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
        assert_eq!(fractional_key_between(None, None).unwrap(), "V");
        assert_eq!(fractional_key_between(Some("V"), None).unwrap(), "k");
        assert_eq!(fractional_key_between(None, Some("V")).unwrap(), "F");
        assert_eq!(fractional_key_between(Some("V"), Some("W")).unwrap(), "VV");
        assert!(fractional_key_between(Some("b"), Some("a")).is_err());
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
