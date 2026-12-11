//! Property tests for the `SBIDX001` index format (RFC 0003 Phase 1):
//! build -> read round trips for every index kind, skipping by docId and by
//! score bound, bound validity, streaming merge against an in-memory model,
//! and `DocSet64` against `BTreeSet<u64>`.

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use syncbase_core::index::{
    decode_field_len, merge_index_files_to_vec, DeleteSets, DocSet64, IndexBytes,
    IndexFileBuilder, IndexSource, ListCursor, ListKind, MergeOptions, Payload, Posting,
    DELETE_INDEX,
};
use syncbase_core::PostingKey;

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

type Lists = BTreeMap<PostingKey, Vec<Posting>>;

const INDEXES: &[&str] = &[
    "__del",
    "__doc",
    "__ft:body",
    "__ft:title",
    "__ord:rank",
    "__sg",
    "teamId",
    "team_status",
];

fn arb_key() -> impl Strategy<Value = PostingKey> {
    (
        prop::sample::select(vec!["Issue", "Team", "ü"]),
        prop::sample::select(INDEXES.to_vec()),
        prop_oneof![
            Just(String::new()),
            "[ab]{1,3}",
            "(alpha|alphabet|alps|beta)[a-c]{0,2}",
            ".{0,6}",
        ],
    )
        .prop_map(|(m, i, k)| PostingKey::index(m, i, k))
}

fn arb_doc_ids(max_len: usize) -> impl Strategy<Value = BTreeSet<u64>> {
    prop_oneof![
        3 => prop::collection::btree_set(0u64..3000, 1..max_len),
        1 => prop::collection::btree_set(any::<u64>(), 1..max_len.min(40)),
        1 => (any::<u64>(), 1usize..max_len).prop_map(|(start, n)| {
            (0..n as u64).map(|i| start.saturating_sub(n as u64) + i).collect()
        }),
    ]
}

fn payload_for(kind: ListKind, doc: u64, seed: u64) -> Payload {
    match kind {
        ListKind::Plain => Payload::None,
        ListKind::FullText => {
            let h = doc.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ seed;
            let tf = match h % 11 {
                0 => u32::MAX - (h >> 40) as u32 % 3,
                1..=6 => 1,
                _ => 1 + (h >> 8) as u32 % 40,
            };
            let len = match (h >> 16) % 7 {
                0 => u32::MAX,
                1 => (h >> 20) as u32,
                _ => (h >> 24) as u32 % 500,
            };
            Posting::full_text(doc, tf, len).payload
        }
        ListKind::DocTable => Payload::Row(format!(
            "row-{}-{}",
            doc % 977,
            "é".repeat((seed % 4) as usize)
        )),
    }
}

fn make_list(key: &PostingKey, docs: &BTreeSet<u64>, seed: u64) -> Vec<Posting> {
    let kind = ListKind::of(&key.index_name);
    docs.iter()
        .map(|&d| Posting {
            doc_id: d,
            payload: payload_for(kind, d, seed),
        })
        .collect()
}

fn arb_lists() -> impl Strategy<Value = Lists> {
    prop::collection::btree_map(arb_key(), (arb_doc_ids(400), any::<u64>()), 1..12).prop_map(|m| {
        m.into_iter()
            .map(|(k, (docs, seed))| {
                let l = make_list(&k, &docs, seed);
                (k, l)
            })
            .collect()
    })
}

fn arb_block_size() -> impl Strategy<Value = usize> {
    prop::sample::select(vec![1usize, 64, 300, 2048, 32 * 1024])
}

fn build(lists: &Lists, block_size: usize, id: &str) -> Vec<u8> {
    let mut b = IndexFileBuilder::new(id).with_block_size(block_size);
    for (k, ps) in lists {
        b.add_list(k, ps.iter().cloned()).unwrap();
    }
    b.finish().unwrap().0
}

fn tf_len(p: &Posting) -> (u32, u8) {
    match p.payload {
        Payload::FullText { tf, len_code } => (tf, len_code),
        _ => (0, 0),
    }
}

/// A BM25-shaped score: grows with tf, shrinks with field length.
fn score(tf: u32, len_code: u8) -> f64 {
    let tf = f64::from(tf);
    let len = f64::from(decode_field_len(len_code));
    tf * 2.2 / (tf + 1.2 * (0.25 + 0.75 * len / 50.0))
}

/// Slack for f64 rounding near `tf = u32::MAX`; a real pruner keeps the same.
const EPS: f64 = 1e-9;

proptest! {
    #![proptest_config(cfg(128))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn build_read_round_trips_every_kind(lists in arb_lists(), block_size in arb_block_size()) {
        let bytes = build(&lists, block_size, "f");
        let file = IndexBytes::open(&bytes).unwrap();
        let all = file.read_all().unwrap();
        let expected: Vec<_> = lists.clone().into_iter().collect();
        prop_assert_eq!(&all, &expected);
        for (k, ps) in &lists {
            prop_assert_eq!(&file.read_list(k).unwrap(), ps);
            prop_assert_eq!(file.list_count(k).unwrap(), Some(ps.len() as u64));
        }
        let mut ranges: BTreeMap<String, [u64; 2]> = BTreeMap::new();
        for (k, ps) in lists.iter().filter(|(k, _)| k.index_name != DELETE_INDEX) {
            for p in ps {
                let r = ranges.entry(k.model.clone()).or_insert([p.doc_id, p.doc_id]);
                r[0] = r[0].min(p.doc_id);
                r[1] = r[1].max(p.doc_id);
            }
        }
        let mut b = IndexFileBuilder::new("f").with_block_size(block_size);
        for (k, ps) in &lists { b.add_list(k, ps.iter().cloned()).unwrap(); }
        let (bytes2, meta) = b.finish().unwrap();
        prop_assert_eq!(&bytes2, &bytes);
        prop_assert_eq!(&meta.doc_ranges, &ranges);
        prop_assert_eq!(&meta.min_key, lists.keys().next().unwrap());
        prop_assert_eq!(&meta.max_key, lists.keys().next_back().unwrap());
        prop_assert_eq!(meta.byte_size, bytes.len() as u64);
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn docid_skipping_never_skips_a_match(
        lists in arb_lists(),
        block_size in arb_block_size(),
        targets in prop::collection::vec(prop_oneof![0u64..3500, any::<u64>()], 1..12),
        ranges in prop::collection::vec((prop_oneof![0u64..3500, any::<u64>()], 0u64..800), 1..6),
    ) {
        let bytes = build(&lists, block_size, "f");
        let file = IndexBytes::open(&bytes).unwrap();
        let mut targets = targets;
        targets.sort_unstable();
        for (k, ps) in &lists {
            let refs = file.footer().blocks_for_key(k);
            let blocks: Vec<_> = refs.iter().map(|r| file.read_block(r.block).unwrap()).collect();
            let mut cursor = ListCursor::from_blocks(&blocks, k);
            let mut floor = 0u64;
            for &t in &targets {
                let got = cursor.seek(t).unwrap();
                // The cursor never moves back, so the answer is the first
                // posting at or after max(t, everything already passed).
                let want = ps.iter().find(|p| p.doc_id >= t && p.doc_id >= floor).cloned();
                prop_assert_eq!(&got, &want);
                floor = got.map_or(u64::MAX, |p| p.doc_id.saturating_add(1));
                if floor == u64::MAX { break; }
            }
            for &(lo, span) in &ranges {
                let hi = lo.saturating_add(span);
                let want: Vec<_> = ps.iter().filter(|p| (lo..=hi).contains(&p.doc_id)).cloned().collect();
                prop_assert_eq!(file.read_doc_range(k, lo, hi).unwrap(), want);
                // Only blocks overlapping the range are named.
                for r in file.footer().blocks_for_doc_range(k, lo, hi) {
                    let b = &file.footer().blocks[r.block];
                    prop_assert!((&b.first_key, b.first_doc) <= (k, hi));
                    prop_assert!((&b.last_key, b.last_doc) >= (k, lo));
                }
            }
        }
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn bound_skipping_never_skips_a_match_and_bounds_hold(
        lists in arb_lists(),
        block_size in arb_block_size(),
        threshold in 0.0f64..2.5,
    ) {
        let bytes = build(&lists, block_size, "f");
        let file = IndexBytes::open(&bytes).unwrap();
        for i in 0..file.footer().blocks.len() {
            let entry = file.footer().blocks[i].clone();
            let block = file.read_block(i).unwrap();
            let mut block_postings = Vec::new();
            for list in block.lists() {
                for f in block.frames(list) {
                    let ps = f.decode(list.kind).unwrap();
                    prop_assert_eq!(ps.len(), f.header.count as usize);
                    prop_assert_eq!(ps[0].doc_id, f.header.first_doc);
                    prop_assert_eq!(ps[ps.len() - 1].doc_id, f.header.last_doc);
                    if list.kind == ListKind::FullText {
                        for p in &ps {
                            let (tf, len) = tf_len(p);
                            prop_assert!(tf <= f.header.max_tf && len >= f.header.min_len_code);
                            prop_assert!(score(tf, len) <= score(f.header.max_tf, f.header.min_len_code) + EPS);
                        }
                    }
                    block_postings.extend(ps.into_iter().map(|p| (list.kind, p)));
                }
            }
            prop_assert_eq!(block_postings.len() as u32, entry.posting_count);
            let single_ft = block.lists().len() == 1 && block.lists()[0].kind == ListKind::FullText;
            prop_assert_eq!(entry.bound.is_some(), single_ft);
            if let Some(b) = entry.bound {
                for (_, p) in &block_postings {
                    let (tf, len) = tf_len(p);
                    prop_assert!(tf <= b.max_tf && len >= b.min_len_code);
                }
            }
        }
        for (k, ps) in lists.iter().filter(|(k, _)| ListKind::of(&k.index_name) == ListKind::FullText) {
            // Skip whole blocks by their footer bound, then frames by theirs.
            let refs: Vec<_> = file.footer().blocks_for_key(k).into_iter()
                .filter(|r| file.footer().blocks[r.block].bound
                    .is_none_or(|b| score(b.max_tf, b.min_len_code) + EPS >= threshold))
                .collect();
            let blocks: Vec<_> = refs.iter().map(|r| file.read_block(r.block).unwrap()).collect();
            let mut cursor = ListCursor::from_blocks(&blocks, k);
            let mut got = Vec::new();
            while let Some((_, frame)) = cursor
                .next_frame_where(|h| score(h.max_tf, h.min_len_code) + EPS >= threshold)
                .unwrap()
            {
                got.extend(frame);
            }
            let got: BTreeSet<_> = got.into_iter().filter(|p| { let (t, l) = tf_len(p); score(t, l) >= threshold }).collect();
            let want: BTreeSet<_> = ps.iter().filter(|p| { let (t, l) = tf_len(p); score(t, l) >= threshold }).cloned().collect();
            prop_assert_eq!(got, want);
        }
    }
}

// ---------------------------------------------------------------------------
// Merge against an in-memory model
// ---------------------------------------------------------------------------

/// Files respecting the RFC invariant: file `i` (oldest first) only holds
/// docIds in `[i * 10_000, (i + 1) * 10_000)`, except `__del` lists, which
/// name arbitrary older ids.
fn arb_files() -> impl Strategy<Value = Vec<Lists>> {
    prop::collection::vec(
        prop::collection::btree_map(
            arb_key(),
            (
                prop::collection::btree_set(0u64..10_000, 1..300),
                any::<u64>(),
            ),
            1..10,
        ),
        1..5,
    )
    .prop_map(|files| {
        files
            .into_iter()
            .enumerate()
            .map(|(i, m)| {
                let base = i as u64 * 10_000;
                m.into_iter()
                    .map(|(k, (docs, seed))| {
                        let docs: BTreeSet<u64> = if k.index_name == DELETE_INDEX {
                            docs.into_iter().map(|d| d * 4).collect()
                        } else {
                            docs.into_iter().map(|d| base + d).collect()
                        };
                        let l = make_list(&k, &docs, seed);
                        (k, l)
                    })
                    .collect()
            })
            .collect()
    })
}

fn model_merge(files: &[Lists], deleted: &DeleteSets) -> Lists {
    let none = DocSet64::new();
    let mut out: Lists = BTreeMap::new();
    for f in files {
        for (k, ps) in f {
            out.entry(k.clone()).or_default().extend(ps.iter().cloned());
        }
    }
    out.into_iter()
        .filter_map(|(k, ps)| {
            let ps: Vec<Posting> = if k.index_name == DELETE_INDEX {
                ps.into_iter()
                    .map(|p| p.doc_id)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(Posting::plain)
                    .collect()
            } else {
                let deleted = deleted.get(&k.model).unwrap_or(&none);
                ps.into_iter()
                    .filter(|p| !deleted.contains(p.doc_id))
                    .collect()
            };
            (!ps.is_empty()).then_some((k, ps))
        })
        .collect()
}

proptest! {
    #![proptest_config(cfg(96))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn merge_equals_concatenate_filter_resplit(
        files in arb_files(),
        deleted in prop::collection::btree_set(0u64..50_000, 0..400),
        deleted_runs in prop::collection::vec((0u64..50_000, 0u64..300), 0..3),
        block_size in arb_block_size(),
        target in prop::sample::select(vec![1usize, 500, 4000, 16 * 1024 * 1024]),
    ) {
        let mut issue: DocSet64 = deleted.into_iter().collect();
        for (s, n) in deleted_runs { for d in s..s + n { issue.insert(d); } }
        // A different set for "Team" and none for the third model: ids are per model.
        let team: DocSet64 = issue.iter().filter(|d| d % 3 != 0).map(|d| d + 1).collect();
        let deleted = DeleteSets::from([("Issue".to_string(), issue), ("Team".to_string(), team)]);
        let built: Vec<Vec<u8>> = files.iter().enumerate().map(|(i, f)| build(f, block_size, &format!("in{i}"))).collect();
        let opened: Vec<IndexBytes<'_>> = built.iter().map(|b| IndexBytes::open(b).unwrap()).collect();
        let inputs: Vec<&dyn IndexSource> = opened.iter().map(|f| f as &dyn IndexSource).collect();
        let opts = MergeOptions { target_file_bytes: target, block_size, ..MergeOptions::default() };
        let (out, stats) = merge_index_files_to_vec(&inputs, &deleted, &opts, "m").unwrap();
        let model = model_merge(&files, &deleted);

        let mut got: Vec<(PostingKey, Vec<Posting>)> = Vec::new();
        for (i, (bytes, meta)) in out.iter().enumerate() {
            prop_assert_eq!(&meta.id, &format!("m-{}", i + 1));
            prop_assert_eq!(meta.byte_size, bytes.len() as u64);
            let lists = IndexBytes::open(bytes).unwrap().read_all().unwrap();
            prop_assert!(!lists.is_empty());
            prop_assert_eq!(&meta.min_key, &lists[0].0);
            prop_assert_eq!(&meta.max_key, &lists[lists.len() - 1].0);
            if let Some((_, prev)) = i.checked_sub(1).map(|j| &out[j]) {
                prop_assert!(prev.max_key < meta.min_key, "key ranges overlap");
            }
            got.extend(lists);
        }
        prop_assert_eq!(got, model.into_iter().collect::<Vec<_>>());
        prop_assert_eq!(stats.files_written, out.len() as u64);
        if deleted.values().all(DocSet64::is_empty) && files.len() == 1 {
            prop_assert_eq!(stats.postings_dropped, 0);
        }
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn merge_rejects_inputs_out_of_age_order(files in arb_files(), block_size in arb_block_size()) {
        let built: Vec<Vec<u8>> = files.iter().enumerate().map(|(i, f)| build(f, block_size, &format!("in{i}"))).collect();
        let opened: Vec<IndexBytes<'_>> = built.iter().map(|b| IndexBytes::open(b).unwrap()).collect();
        let mut inputs: Vec<&dyn IndexSource> = opened.iter().map(|f| f as &dyn IndexSource).collect();
        inputs.reverse();
        let shared = files.iter().enumerate().any(|(i, a)| files[i + 1..].iter().any(|b| {
            a.keys().any(|k| k.index_name != DELETE_INDEX && b.contains_key(k))
        }));
        let result = merge_index_files_to_vec(&inputs, &DeleteSets::new(), &MergeOptions::default(), "m");
        prop_assert_eq!(result.is_err(), shared);
    }
}

// ---------------------------------------------------------------------------
// DocSet64 against BTreeSet<u64>
// ---------------------------------------------------------------------------

fn arb_ids() -> impl Strategy<Value = Vec<u64>> {
    let bases = prop::sample::select(vec![
        0u64,
        65_530,
        1 << 32,
        (1 << 32) - 3,
        1 << 50,
        u64::MAX - 70_000,
    ]);
    prop::collection::vec(
        prop_oneof![
            any::<u64>().prop_map(|v| vec![v]),
            (bases.clone(), 0u64..140_000).prop_map(|(b, o)| vec![b.saturating_add(o)]),
            (bases, 0u64..70_000, 0u64..6_000).prop_map(|(b, o, n)| {
                let s = b.saturating_add(o);
                (0..n).map(|i| s.saturating_add(i)).collect()
            }),
        ],
        0..8,
    )
    .prop_map(|v| v.into_iter().flatten().collect())
}

proptest! {
    #![proptest_config(cfg(128))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn docset64_matches_btreeset(a in arb_ids(), b in arb_ids(), probes in prop::collection::vec(any::<u64>(), 0..20), removes in arb_ids()) {
        let (sa, sb): (BTreeSet<u64>, BTreeSet<u64>) = (a.iter().copied().collect(), b.iter().copied().collect());
        let (da, db): (DocSet64, DocSet64) = (a.iter().copied().collect(), b.iter().copied().collect());
        prop_assert_eq!(da.len(), sa.len() as u64);
        prop_assert_eq!(da.to_vec(), sa.iter().copied().collect::<Vec<_>>());
        let check = |d: &DocSet64, s: &BTreeSet<u64>| -> Result<(), TestCaseError> {
            prop_assert_eq!(d.len(), s.len() as u64);
            prop_assert_eq!(d.is_empty(), s.is_empty());
            prop_assert_eq!(d.iter().collect::<Vec<_>>(), s.iter().copied().collect::<Vec<_>>());
            let bytes = d.encode_to_vec();
            let canon: DocSet64 = s.iter().copied().collect();
            prop_assert_eq!(&bytes, &canon.encode_to_vec(), "encoding is not canonical");
            prop_assert_eq!(&DocSet64::decode_from_slice(&bytes).unwrap(), d);
            Ok(())
        };
        check(&da.union(&db), &sa.union(&sb).copied().collect())?;
        check(&da.intersect(&db), &sa.intersection(&sb).copied().collect())?;
        check(&da.difference(&db), &sa.difference(&sb).copied().collect())?;
        for p in probes.iter().chain(a.iter().take(10)).chain(b.iter().take(10)) {
            prop_assert_eq!(da.contains(*p), sa.contains(p));
            let hi = p.saturating_add(70_000);
            prop_assert_eq!(da.intersects_range(*p, hi), sa.range(*p..=hi).next().is_some());
        }
        let (mut dm, mut sm) = (da.clone(), sa.clone());
        for r in removes.iter().chain(b.iter()) {
            prop_assert_eq!(dm.remove(*r), sm.remove(r));
        }
        check(&dm, &sm)?;
    }
}
