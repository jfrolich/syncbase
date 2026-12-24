//! Algebraic laws for every merge in syncbase-core: `RowState::merge_from` and
//! `CrdtFieldState::merge_from` form join-semilattices, replaying disjoint logs
//! and merging equals replaying their union, the built-in CRDT codecs are
//! semilattices, and `fractional_key_between` always lands strictly between.
//!
//! `a`/`b` are scalar and `c`/`d` are CRDT. `m` is either: a schema change can
//! turn a scalar field into a CRDT field and back, and old versions stay stored.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use syncbase_core::crdt::js_str_cmp;
use syncbase_core::mutation::apply_primitive_op;
use syncbase_core::wire::{decode_wire, encode_wire, WireValue};
use syncbase_core::{
    fractional_key_between, merge_builtin_crdt, CrdtFieldState, FieldEntry, FieldValue,
    FractionalOrder, LwwSet, MutationOp, PnCounter, RowState, Value,
};

fn cfg(default_cases: u32) -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default_cases);
    ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

// ---------------------------------------------------------------------------
// Generators
// ---------------------------------------------------------------------------

fn arb_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        (-3i64..3).prop_map(Value::I64),
        prop_oneof![Just(0.0f64), Just(-0.0f64), Just(1.5), Just(-2.25), Just(1e300)]
            .prop_map(Value::F64),
        "[a-c]{0,3}".prop_map(Value::String),
        prop::collection::vec(0u8..3, 0..3).prop_map(Value::Bytes),
        prop_oneof![Just("{}".to_string()), Just("[1]".to_string())].prop_map(Value::Json),
    ]
}

fn small_bytes() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(0u8..3, 0..3)
}

/// Reachable CRDT state: built through `push_update` so updates are sorted,
/// deduplicated, and above the checkpoint coverage.
fn arb_crdt() -> impl Strategy<Value = CrdtFieldState> {
    (
        small_bytes(),
        0u64..6,
        prop::collection::vec((0u64..10, small_bytes()), 0..5),
    )
        .prop_map(|(checkpoint, covered, updates)| {
            let mut s = CrdtFieldState {
                checkpoint,
                checkpoint_covered_seq: covered,
                updates: Vec::new(),
            };
            for (seq, u) in updates {
                s.push_update(seq, u);
            }
            s
        })
}

/// A field whose type changed. One event writes one kind, so scalars get odd
/// sequences and CRDT writes even ones. The entry is at least as new as what
/// the state holds.
fn arb_mixed() -> impl Strategy<Value = FieldEntry> {
    prop_oneof![
        (0u64..6, arb_value()).prop_map(|(n, v)| FieldEntry {
            seq: n * 2 + 1,
            value: FieldValue::Scalar(v),
        }),
        (0u64..6, small_bytes(), prop::collection::vec((1u64..6, small_bytes()), 0..4)).prop_map(
            |(covered, checkpoint, updates)| {
                let covered = covered * 2;
                let mut state = CrdtFieldState {
                    checkpoint,
                    checkpoint_covered_seq: covered,
                    updates: Vec::new(),
                };
                for (n, u) in updates {
                    state.push_update(n * 2, u);
                }
                let seq = state.updates.last().map_or(covered, |(s, _)| *s).max(2);
                FieldEntry {
                    seq,
                    value: FieldValue::Crdt(state),
                }
            }
        ),
    ]
}

fn arb_groups() -> impl Strategy<Value = BTreeSet<String>> {
    prop::collection::btree_set(prop_oneof![Just("g:1"), Just("g:2"), Just("g:3")], 0..3)
        .prop_map(|s| s.into_iter().map(String::from).collect())
}

/// Reachable row: `deleted_at`, when set, is at least `recreated_seq`.
fn arb_row() -> impl Strategy<Value = RowState> {
    (
        0u64..12,
        0u64..8,
        prop::option::of(0u64..12),
        0u64..8,
        arb_groups(),
        prop::option::of((0u64..8, arb_value())),
        prop::option::of((0u64..8, arb_value())),
        prop::option::of((0u64..8, arb_crdt())),
        prop::option::of((0u64..8, arb_crdt())),
        any::<bool>(),
        (prop::option::of(prop_oneof![Just("p1"), Just("p2")]), prop::option::of(arb_mixed())),
    )
        .prop_map(|(updated, recreated, deleted, sg_seq, groups, a, b, c, d, incomplete, (partition, m))| {
            let mut row = RowState {
                updated_seq: updated,
                recreated_seq: recreated,
                deleted_at: deleted.filter(|&del| del >= recreated),
                sync_groups_seq: sg_seq,
                sync_groups: groups,
                // An incomplete row never saw a `Put`.
                incomplete: incomplete && recreated == 0,
                // Only a put names a partition.
                partition: partition.filter(|_| recreated > 0).map(String::from),
                ..Default::default()
            };
            for (name, entry) in [("a", a), ("b", b)] {
                if let Some((seq, v)) = entry {
                    row.fields.insert(
                        name.into(),
                        FieldEntry {
                            seq,
                            value: FieldValue::Scalar(v),
                        },
                    );
                }
            }
            for (name, entry) in [("c", c), ("d", d)] {
                if let Some((seq, v)) = entry {
                    row.fields.insert(
                        name.into(),
                        FieldEntry {
                            seq,
                            value: FieldValue::Crdt(v),
                        },
                    );
                }
            }
            if let Some(entry) = m {
                row.fields.insert("m".into(), entry);
            }
            row
        })
}

fn join(a: &RowState, b: &RowState) -> RowState {
    let mut out = a.clone();
    out.merge_from(b);
    out
}

fn join_crdt(a: &CrdtFieldState, b: &CrdtFieldState) -> CrdtFieldState {
    let mut out = a.clone();
    out.merge_from(b);
    out
}

/// `PartialEq` on rows treats `0.0 == -0.0`; compare canonical bytes instead.
fn row_bytes(r: &RowState) -> Vec<u8> {
    let mut w = syncbase_core::codec::BinWriter::new();
    r.encode(&mut w);
    w.into_bytes()
}

proptest! {
    #![proptest_config(cfg(128))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn row_merge_is_commutative(a in arb_row(), b in arb_row()) {
        prop_assert_eq!(row_bytes(&join(&a, &b)), row_bytes(&join(&b, &a)));
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn row_merge_is_associative(a in arb_row(), b in arb_row(), c in arb_row()) {
        prop_assert_eq!(
            row_bytes(&join(&join(&a, &b), &c)),
            row_bytes(&join(&a, &join(&b, &c)))
        );
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn row_merge_is_idempotent(a in arb_row(), b in arb_row()) {
        prop_assert_eq!(row_bytes(&join(&a, &a)), row_bytes(&a));
        let ab = join(&a, &b);
        prop_assert_eq!(row_bytes(&join(&ab, &b)), row_bytes(&ab));
        prop_assert_eq!(row_bytes(&join(&ab, &a)), row_bytes(&ab));
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn crdt_merge_is_a_semilattice(a in arb_crdt(), b in arb_crdt(), c in arb_crdt()) {
        prop_assert_eq!(join_crdt(&a, &b), join_crdt(&b, &a));
        prop_assert_eq!(join_crdt(&join_crdt(&a, &b), &c), join_crdt(&a, &join_crdt(&b, &c)));
        prop_assert_eq!(join_crdt(&a, &a), a.clone());
        let ab = join_crdt(&a, &b);
        prop_assert!(ab.updates.iter().all(|(s, _)| *s > ab.checkpoint_covered_seq));
        prop_assert!(ab.updates.windows(2).all(|w| w[0] < w[1]));
    }
}

fn text_field(seq: u64, value: FieldValue) -> RowState {
    RowState {
        fields: [("m".to_string(), FieldEntry { seq, value })].into(),
        ..RowState::default()
    }
}

/// Segments are not read in log order after a compaction or an eviction, so a
/// field that was a CRDT, a scalar and a CRDT again must merge alike in any order.
#[test]
fn a_field_whose_type_changed_merges_alike_in_any_order() {
    let update = |seq: u64| {
        let mut c = CrdtFieldState::default();
        c.push_update(seq, vec![seq as u8]);
        text_field(seq, FieldValue::Crdt(c))
    };
    let scalar = text_field(5, FieldValue::Scalar(Value::I64(1)));
    let v = [update(3), scalar.clone(), update(6)];
    for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
        let row = join(&join(&v[order[0]], &v[order[1]]), &v[order[2]]);
        let FieldValue::Crdt(c) = &row.fields["m"].value else {
            panic!("order {order:?}: the newer CRDT write lost");
        };
        assert_eq!(c.updates, [(6, vec![6])], "order {order:?}");
    }

    // A checkpoint written over the scalar replaces it, even if it says it covers nothing.
    let op = MutationOp::CrdtCheckpoint {
        model: "M".into(),
        id: "1".into(),
        field: "m".into(),
        checkpoint: b"text".to_vec(),
        covered_seq: 0,
        sync_groups: None,
    };
    let mut applied = scalar.clone();
    apply_primitive_op(&mut applied, 6, &op).unwrap();
    for row in [&applied, &join(&scalar, &applied), &join(&applied, &v[0])] {
        let FieldValue::Crdt(c) = &row.fields["m"].value else { panic!("scalar") };
        assert_eq!((c.checkpoint.as_slice(), c.updates.len()), (&b"text"[..], 0));
    }

    // An update in the event that wrote the scalar is kept.
    let mut same = scalar;
    let op = to_mutation(&LogOp::MixedCrdt(vec![9]), 5);
    apply_primitive_op(&mut same, 5, &op).unwrap();
    let FieldValue::Crdt(c) = &same.fields["m"].value else { panic!("scalar") };
    assert_eq!(c.updates, [(5, vec![9])]);
}

// ---------------------------------------------------------------------------
// Homomorphism: replay(L1) ⊔ replay(L2) == replay(L1 ∪ L2)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum LogOp {
    Put(Option<Value>, Vec<String>),
    Patch(Value, Option<Vec<String>>),
    Delete(Option<Vec<String>>),
    Crdt(Vec<u8>, Option<Vec<String>>),
    /// Checkpoint covering `seq - back` (always below the op's own seq).
    Checkpoint(Vec<u8>, u64),
    /// Writes of `m`, a field whose type changes.
    MixedScalar(Value),
    MixedCrdt(Vec<u8>),
}

fn arb_opt_groups() -> impl Strategy<Value = Option<Vec<String>>> {
    prop::option::of(arb_groups().prop_map(|s| s.into_iter().collect()))
}

fn arb_log_op() -> impl Strategy<Value = LogOp> {
    prop_oneof![
        (
            prop::option::of(arb_value()),
            arb_groups().prop_map(|s| s.into_iter().collect())
        )
            .prop_map(|(v, g)| LogOp::Put(v, g)),
        (arb_value(), arb_opt_groups()).prop_map(|(v, g)| LogOp::Patch(v, g)),
        arb_opt_groups().prop_map(LogOp::Delete),
        (small_bytes(), arb_opt_groups()).prop_map(|(u, g)| LogOp::Crdt(u, g)),
        (small_bytes(), 1u64..4).prop_map(|(c, back)| LogOp::Checkpoint(c, back)),
        arb_value().prop_map(LogOp::MixedScalar),
        small_bytes().prop_map(LogOp::MixedCrdt),
    ]
}

fn to_mutation(op: &LogOp, seq: u64) -> MutationOp {
    let (model, id) = ("M".to_string(), "1".to_string());
    match op {
        LogOp::Put(v, groups) => MutationOp::Put {
            model,
            id,
            fields: v.iter().map(|v| ("a".to_string(), v.clone())).collect(),
            sync_groups: groups.clone(),
        },
        LogOp::Patch(v, groups) => MutationOp::Patch {
            model,
            id,
            fields: [("b".to_string(), v.clone())].into(),
            sync_groups: groups.clone(),
        },
        LogOp::Delete(groups) => MutationOp::Delete {
            model,
            id,
            sync_groups: groups.clone(),
        },
        LogOp::Crdt(u, groups) => MutationOp::CrdtUpdate {
            model,
            id,
            field: "c".into(),
            update: u.clone(),
            sync_groups: groups.clone(),
        },
        LogOp::Checkpoint(c, back) => MutationOp::CrdtCheckpoint {
            model,
            id,
            field: "c".into(),
            checkpoint: c.clone(),
            covered_seq: seq.saturating_sub(*back),
            sync_groups: None,
        },
        LogOp::MixedScalar(v) => MutationOp::Patch {
            model,
            id,
            fields: [("m".to_string(), v.clone())].into(),
            sync_groups: None,
        },
        LogOp::MixedCrdt(u) => MutationOp::CrdtUpdate {
            model,
            id,
            field: "m".into(),
            update: u.clone(),
            sync_groups: None,
        },
    }
}

fn replay(log: &[(u64, LogOp)]) -> RowState {
    let mut row = RowState::default();
    for (seq, op) in log {
        apply_primitive_op(&mut row, *seq, &to_mutation(op, *seq)).unwrap();
    }
    row
}

proptest! {
    #![proptest_config(cfg(128))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn replaying_disjoint_logs_then_merging_equals_replaying_union(
        ops in prop::collection::vec((arb_log_op(), any::<bool>()), 0..14)
    ) {
        let full: Vec<(u64, LogOp)> =
            ops.iter().enumerate().map(|(i, (op, _))| (i as u64 + 1, op.clone())).collect();
        let l1: Vec<_> = full.iter().zip(&ops).filter(|(_, (_, left))| *left).map(|(e, _)| e.clone()).collect();
        let l2: Vec<_> = full.iter().zip(&ops).filter(|(_, (_, left))| !*left).map(|(e, _)| e.clone()).collect();
        let merged = join(&replay(&l1), &replay(&l2));
        let whole = replay(&full);
        prop_assert_eq!(row_bytes(&merged), row_bytes(&whole));
        prop_assert_eq!(merged.is_deleted(), whole.is_deleted());
    }
}

// ---------------------------------------------------------------------------
// Built-in CRDT codecs
// ---------------------------------------------------------------------------

/// Order-insensitive rendering of a wire value (JS objects compare as maps).
fn canon(v: &WireValue) -> String {
    match v {
        WireValue::Object(entries) => {
            let mut m: BTreeMap<&str, String> = BTreeMap::new();
            for (k, v) in entries {
                m.insert(k, canon(v));
            }
            format!("{m:?}")
        }
        WireValue::Array(items) => format!("{:?}", items.iter().map(canon).collect::<Vec<_>>()),
        WireValue::Int(i) => format!("n{}", *i as f64),
        WireValue::Float(f) => format!("n{f}"),
        other => format!("{other:?}"),
    }
}

fn merged_canon(codec: &str, updates: &[Vec<u8>]) -> String {
    canon(&decode_wire(&merge_builtin_crdt(codec, updates).unwrap()).unwrap())
}

fn arb_replica_counts() -> impl Strategy<Value = Vec<(String, u32)>> {
    prop::collection::vec(("r[0-3]", 0u32..20), 0..4)
}

fn pn_state() -> impl Strategy<Value = Vec<u8>> {
    (arb_replica_counts(), arb_replica_counts()).prop_map(|(p, n)| {
        let mut c = PnCounter::default();
        for (r, v) in p {
            c.increment(&r, v as f64);
        }
        for (r, v) in n {
            c.decrement(&r, v as f64);
        }
        encode_wire(&c.to_state())
    })
}

fn lww_state() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(("[a-c]", 1u32..20, any::<bool>()), 0..5).prop_map(|ops| {
        let mut s = LwwSet::default();
        for (item, ts, add) in ops {
            if add {
                s.add(&item, ts as f64);
            } else {
                s.remove(&item, ts as f64);
            }
        }
        encode_wire(&s.to_state())
    })
}

fn order_state() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(("i[0-3]", prop::option::of("i[0-3]"), 1u32..10), 0..5).prop_map(|moves| {
        let mut o = FractionalOrder::default();
        for (item, after, ts) in moves {
            // Ignore moves whose neighbours are not ordered; they are invalid inputs.
            let _ = o.move_between(&item, after.as_deref(), None, ts as f64);
        }
        encode_wire(&o.to_state())
    })
}

fn check_semilattice(codec: &str, a: &[u8], b: &[u8], c: &[u8]) -> Result<(), TestCaseError> {
    let (a, b, c) = (a.to_vec(), b.to_vec(), c.to_vec());
    let ab = merge_builtin_crdt(codec, &[&a, &b]).unwrap();
    let bc = merge_builtin_crdt(codec, &[&b, &c]).unwrap();
    prop_assert_eq!(merged_canon(codec, &[a.clone(), b.clone()]), merged_canon(codec, &[b.clone(), a.clone()]));
    prop_assert_eq!(merged_canon(codec, &[ab, c.clone()]), merged_canon(codec, &[a.clone(), bc]));
    prop_assert_eq!(merged_canon(codec, &[a.clone(), a.clone()]), merged_canon(codec, std::slice::from_ref(&a)));
    Ok(())
}

proptest! {
    #![proptest_config(cfg(96))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn pn_counter_merge_is_a_semilattice(a in pn_state(), b in pn_state(), c in pn_state()) {
        check_semilattice(PnCounter::CODEC, &a, &b, &c)?;
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn lww_set_merge_is_a_semilattice(a in lww_state(), b in lww_state(), c in lww_state()) {
        check_semilattice(LwwSet::CODEC, &a, &b, &c)?;
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn fractional_order_merge_is_a_semilattice(a in order_state(), b in order_state(), c in order_state()) {
        check_semilattice(FractionalOrder::CODEC, &a, &b, &c)?;
    }
}

// ---------------------------------------------------------------------------
// fractional_key_between
// ---------------------------------------------------------------------------

const ALPHABET: &str = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Valid fractional keys: an integer part whose head gives its length (`a0`, `Zz`, `b00`),
/// then a fraction that never ends in the minimum digit `'0'`.
fn arb_key() -> impl Strategy<Value = String> {
    (
        prop::sample::select(b"XYZabc".to_vec()),
        prop::collection::vec(0usize..62, 4),
        prop::collection::vec(0usize..62, 0..5),
    )
        .prop_map(|(head, int, frac)| {
            let len = if head >= b'a' {
                (head - b'a') as usize + 1
            } else {
                (b'Z' - head) as usize + 1
            };
            let mut s = String::from(head as char);
            s.extend(
                int.iter()
                    .take(len)
                    .map(|&i| ALPHABET.as_bytes()[i] as char),
            );
            s.extend(frac.iter().map(|&i| ALPHABET.as_bytes()[i] as char));
            while s.len() > len + 1 && s.ends_with('0') {
                s.pop();
            }
            s
        })
}

fn assert_between(prev: Option<&str>, next: Option<&str>, key: &str) -> Result<(), TestCaseError> {
    if let Some(p) = prev {
        prop_assert_eq!(js_str_cmp(p, key), Ordering::Less, "{:?} !< {:?}", p, key);
    }
    if let Some(n) = next {
        prop_assert_eq!(js_str_cmp(key, n), Ordering::Less, "{:?} !< {:?}", key, n);
    }
    let head = key.as_bytes()[0];
    let int_len = if head >= b'a' {
        (head - b'a') as usize + 2
    } else {
        (b'Z' - head) as usize + 2
    };
    prop_assert!(
        key.len() == int_len || !key.ends_with('0'),
        "generated key {:?} has a fraction ending in '0'",
        key
    );

    Ok(())
}

proptest! {
    #![proptest_config(cfg(256))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn fractional_key_lands_strictly_between(a in prop::option::of(arb_key()), b in prop::option::of(arb_key())) {
        let (prev, next) = match (&a, &b) {
            (Some(x), Some(y)) if js_str_cmp(x, y) == Ordering::Greater => (b.clone(), a.clone()),
            (Some(x), Some(y)) if x == y => (a.clone(), None),
            _ => (a.clone(), b.clone()),
        };
        let key = fractional_key_between(prev.as_deref(), next.as_deref()).unwrap();
        assert_between(prev.as_deref(), next.as_deref(), &key)?;
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn repeated_insertions_keep_a_strict_order(choices in prop::collection::vec(any::<prop::sample::Index>(), 1..60)) {
        let mut keys: Vec<String> = Vec::new();
        for choice in choices {
            let slot = choice.index(keys.len() + 1);
            let prev = slot.checked_sub(1).map(|i| keys[i].clone());
            let next = keys.get(slot).cloned();
            let key = fractional_key_between(prev.as_deref(), next.as_deref()).unwrap();
            assert_between(prev.as_deref(), next.as_deref(), &key)?;
            keys.insert(slot, key);
        }
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn fractional_key_never_returns_an_unordered_key(a in "[0-9A-Za-z~]{0,4}", b in "[0-9A-Za-z~]{0,4}") {
        // Arbitrary (even invalid) bounds: either an error or a key strictly between.
        let prev = (!a.is_empty()).then_some(a.as_str());
        let next = (!b.is_empty()).then_some(b.as_str());
        if let Ok(key) = fractional_key_between(prev, next) {
            if let Some(p) = prev {
                prop_assert_eq!(js_str_cmp(p, &key), Ordering::Less, "{:?} !< {:?}", p, key);
            }
            if let Some(n) = next {
                prop_assert_eq!(js_str_cmp(&key, n), Ordering::Less, "{:?} !< {:?}", key, n);
            }
        }
    }
}
