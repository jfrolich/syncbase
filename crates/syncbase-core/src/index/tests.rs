use super::*;
use std::collections::BTreeMap;
use crate::segment::{PostingKey, PostingRange};
use crate::storage::{MemoryObjectStore, ObjectStore};

fn key(index: &str, value: &str) -> PostingKey {
    PostingKey::index("Issue", index, value)
}

fn sample() -> Vec<(PostingKey, Vec<Posting>)> {
    vec![
        (key("__del", ""), vec![Posting::plain(1), Posting::plain(4)]),
        (
            key("__doc", ""),
            (10..300)
                .map(|d| Posting::row(d, format!("issue-{d}")))
                .collect(),
        ),
        (
            key("__ft:title", "alpha"),
            (10..5000)
                .step_by(3)
                .map(|d| Posting::full_text(d, (d % 5 + 1) as u32, (d % 40) as u32))
                .collect(),
        ),
        (
            key("__ft:title", "beta"),
            vec![Posting::full_text(12, 2, 7)],
        ),
        (
            key("__ord:rank", "a0"),
            vec![Posting::plain(11), Posting::plain(13)],
        ),
        (key("__sg", ""), (10..300).map(Posting::plain).collect()),
        (
            key("teamId", "t1"),
            (10..300).step_by(2).map(Posting::plain).collect(),
        ),
        (key("team_status", "t1\u{1}open"), vec![Posting::plain(20)]),
    ]
}

fn build(lists: &[(PostingKey, Vec<Posting>)], block_size: usize) -> (Vec<u8>, IndexFileMeta) {
    let mut b = IndexFileBuilder::new("f1").with_block_size(block_size);
    for (k, ps) in lists {
        b.add_list(k, ps.iter().cloned()).unwrap();
    }
    b.finish().unwrap()
}

#[test]
fn builds_and_reads_every_kind() {
    let lists = sample();
    for block_size in [64, 1024, DEFAULT_INDEX_BLOCK_SIZE] {
        let (bytes, meta) = build(&lists, block_size);
        let file = IndexBytes::open(&bytes).unwrap();
        assert_eq!(file.read_all().unwrap(), lists);
        for (k, ps) in &lists {
            assert_eq!(&file.read_list(k).unwrap(), ps);
            assert_eq!(file.list_count(k).unwrap(), Some(ps.len() as u64));
        }
        assert_eq!(meta.min_key, lists[0].0);
        assert_eq!(meta.max_key, lists[lists.len() - 1].0);
        assert_eq!(meta.doc_ranges, BTreeMap::from([("Issue".to_string(), [10, 4999])]));
        assert_eq!(meta.byte_size, bytes.len() as u64);
        if block_size == 64 {
            assert!(file.footer().blocks.len() > 10);
        }
    }
}

#[test]
fn doc_range_reads_skip_blocks_and_frames() {
    let lists = sample();
    let (bytes, _) = build(&lists, 256);
    let file = IndexBytes::open(&bytes).unwrap();
    let alpha = &lists[2];
    let all = file.footer().blocks_for_key(&alpha.0);
    let some = file.footer().blocks_for_doc_range(&alpha.0, 3000, 3100);
    assert!(all.len() > 3 && some.len() < all.len() && !some.is_empty());
    let got = file.read_doc_range(&alpha.0, 3000, 3100).unwrap();
    let want: Vec<_> = alpha
        .1
        .iter()
        .filter(|p| (3000..=3100).contains(&p.doc_id))
        .cloned()
        .collect();
    assert_eq!(got, want);

    let blocks: Vec<_> = all
        .iter()
        .map(|b| file.read_block(b.block).unwrap())
        .collect();
    let mut c = ListCursor::from_blocks(&blocks, &alpha.0);
    assert_eq!(c.seek(4000).unwrap().unwrap().doc_id, 4000);
    assert_eq!(c.frames_decoded(), 1);
    assert!(c.seek(5000).unwrap().is_none());

    let range = PostingRange {
        model: "Issue",
        index_name: "__ft:title",
        min_key: Some("b"),
        max_key: None,
        inclusive_min: true,
        inclusive_max: false,
    };
    let refs = file.footer().blocks_for_range(&range);
    assert!(!refs.is_empty() && refs.len() < file.footer().blocks.len());

    // Every range gets exactly the blocks that overlap it.
    let footer = file.footer();
    let bounds = [None, Some(""), Some("a"), Some("alpha"), Some("b"), Some("m"), Some("zzz")];
    for index_name in ["__ft:title", "__ft:a", "status", "zz"] {
        for (min_key, max_key) in bounds.iter().flat_map(|lo| bounds.iter().map(move |hi| (*lo, *hi))) {
            for (inclusive_min, inclusive_max) in [(true, true), (false, false)] {
                let range = PostingRange { model: "Issue", index_name, min_key, max_key, inclusive_min, inclusive_max };
                let overlapping: Vec<usize> = (0..footer.blocks.len())
                    .filter(|&i| range.overlaps_block(&footer.blocks[i].first_key, &footer.blocks[i].last_key))
                    .collect();
                let got: Vec<usize> = footer.blocks_for_range(&range).iter().map(|b| b.block).collect();
                assert_eq!(got, overlapping, "{range:?}");
            }
        }
    }
}

#[test]
fn store_index_reads_by_range() {
    let lists = sample();
    let (bytes, meta) = build(&lists, 512);
    let store = MemoryObjectStore::new();
    let k = index_object_key(&meta.id);
    store.put(&k, bytes).unwrap();
    let file = StoreIndex::open(&store, k).unwrap();
    for (key, ps) in &lists {
        assert_eq!(&file.read_list(key).unwrap(), ps);
    }
    assert!(file.read_list(&key("nope", "")).unwrap().is_empty());
    assert_eq!(file.list_count(&key("nope", "")).unwrap(), None);
}

#[test]
fn builder_rejects_unsorted_and_mismatched_input() {
    let mut b = IndexFileBuilder::new("x");
    b.add(&key("a", "1"), Posting::plain(5)).unwrap();
    assert!(b.add(&key("a", "1"), Posting::plain(5)).is_err());
    let mut b = IndexFileBuilder::new("x");
    b.add(&key("b", ""), Posting::plain(1)).unwrap();
    assert!(b.add(&key("a", ""), Posting::plain(2)).is_err());
    let mut b = IndexFileBuilder::new("x");
    assert!(b.add(&key("__ft:t", "w"), Posting::plain(1)).is_err());
    assert!(b
        .add(&key("__ft:t", "w"), Posting::full_text(1, 0, 1))
        .is_err());
    assert!(b.add(&key("__doc", ""), Posting::plain(1)).is_err());
    assert!(b.add(&key("x", ""), Posting::row(1, "r")).is_err());
    assert!(IndexFileBuilder::new("x").finish().is_err());
}

#[test]
fn merge_copies_clean_frames_and_drops_deleted() {
    let k = key("__ft:title", "w");
    let old: Vec<Posting> = (0..1000).map(|d| Posting::full_text(d, 1, 3)).collect();
    let new: Vec<Posting> = (1000..1300).map(|d| Posting::full_text(d, 2, 4)).collect();
    let (a, _) = build(
        &[
            (key("__del", ""), vec![Posting::plain(7)]),
            (k.clone(), old.clone()),
        ],
        4096,
    );
    let (b, _) = build(
        &[
            (key("__del", ""), vec![Posting::plain(3)]),
            (k.clone(), new.clone()),
        ],
        4096,
    );
    let (fa, fb) = (IndexBytes::open(&a).unwrap(), IndexBytes::open(&b).unwrap());
    let deleted: DocSet64 = [3u64, 7, 1200].into_iter().collect();
    let sets = DeleteSets::from([("Issue".to_string(), deleted.clone())]);
    let (out, stats) =
        merge_index_files_to_vec(&[&fa, &fb], &sets, &MergeOptions::default(), "m").unwrap();
    assert_eq!(out.len(), 1);
    let merged = IndexBytes::open(&out[0].0).unwrap().read_all().unwrap();
    let want: Vec<Posting> = old
        .into_iter()
        .chain(new)
        .filter(|p| !deleted.contains(p.doc_id))
        .collect();
    assert_eq!(
        merged,
        vec![
            (key("__del", ""), vec![Posting::plain(3), Posting::plain(7)]),
            (k, want)
        ]
    );
    assert!(stats.frames_copied >= 6, "{stats:?}");
    assert_eq!(stats.postings_dropped, 3);

    // Another model's delete set does not apply.
    let other = DeleteSets::from([("Team".to_string(), deleted.clone())]);
    let (out, _) =
        merge_index_files_to_vec(&[&fa, &fb], &other, &MergeOptions::default(), "m").unwrap();
    let kept = IndexBytes::open(&out[0].0).unwrap().read_all().unwrap();
    assert_eq!(kept[1].1.len(), 1300);

    // A full merge may drop the delete lists.
    let opts = MergeOptions {
        keep_deletes: Some(Default::default()),
        ..MergeOptions::default()
    };
    let (out, _) = merge_index_files_to_vec(&[&fa, &fb], &sets, &opts, "m").unwrap();
    let lists = IndexBytes::open(&out[0].0).unwrap().read_all().unwrap();
    assert_eq!(lists.len(), 1);
    assert_eq!(lists[0].1.len(), 1300 - 3);

    // Newest first violates the docId invariant.
    assert!(
        merge_index_files_to_vec(&[&fb, &fa], &DeleteSets::new(), &MergeOptions::default(), "m")
            .is_err()
    );
}

#[test]
fn merge_cuts_files_with_disjoint_key_ranges() {
    let lists: Vec<_> = (0..200)
        .map(|i| {
            (
                key("teamId", &format!("t{i:04}")),
                (0..500).map(|d| Posting::plain(d * 3)).collect::<Vec<_>>(),
            )
        })
        .collect();
    let (a, _) = build(&lists, DEFAULT_INDEX_BLOCK_SIZE);
    let fa = IndexBytes::open(&a).unwrap();
    let opts = MergeOptions {
        target_file_bytes: 5_000,
        ..MergeOptions::default()
    };
    let (out, _) = merge_index_files_to_vec(&[&fa], &DeleteSets::new(), &opts, "m").unwrap();
    assert!(out.len() > 3);
    for w in out.windows(2) {
        assert!(w[0].1.max_key < w[1].1.min_key);
    }
    let all: Vec<_> = out
        .iter()
        .flat_map(|(b, _)| IndexBytes::open(b).unwrap().read_all().unwrap())
        .collect();
    assert_eq!(all, lists);
}

#[test]
fn docset64_basics() {
    let a: DocSet64 = [1u64, 2, 1 << 40, u64::MAX].into_iter().collect();
    let b: DocSet64 = [2u64, 3, 1 << 40].into_iter().collect();
    assert_eq!(a.union(&b).to_vec(), vec![1, 2, 3, 1 << 40, u64::MAX]);
    assert_eq!(a.intersect(&b).to_vec(), vec![2, 1 << 40]);
    assert_eq!(a.difference(&b).to_vec(), vec![1, u64::MAX]);
    assert!(a.intersects_range(3, 1 << 40) && !a.intersects_range(3, (1 << 40) - 1));
    assert_eq!(DocSet64::decode_from_slice(&a.encode_to_vec()).unwrap(), a);
}
