use std::collections::{BTreeMap, BTreeSet};

use crate::engine::SyncbaseEngine;
use crate::ids::{name_of, rid};
use crate::mutation::{CommittedEvent, MutationOp};
use crate::protocol::{ServerBatch, SyncFilter};
use crate::query::ast::{
    AggregateSpec, FilterExpr, GroupForm, GroupKey, MeasureKind, MeasureSpec, NullsOrder,
    QueryLimits, QuerySpec, SortDirection, SortField, TimeBucket,
};
use crate::query::canonical::{
    compare_values, date_trunc_utc_ms, encode_canonical_value, format_iso8601_utc_ms,
    parse_iso8601_utc_ms,
};
use crate::query::docset::{Container, DocSet, ARRAY_CONTAINER_LIMIT};
use crate::schema::{FieldSchema, FieldType, IndexSchema, ModelSchema, SchemaDescriptor};
use crate::storage::{MemoryObjectStore, MemoryWalStore};
use crate::value::Value;

fn issue_schema() -> SchemaDescriptor {
    let mut schema = SchemaDescriptor::new();
    schema.add_model(ModelSchema {
        name: "Issue".into(),
        load_strategy: Default::default(),
        fields: vec![
            FieldSchema {
                name: "teamId".into(),
                field_type: FieldType::String,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
            FieldSchema {
                name: "status".into(),
                field_type: FieldType::String,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
            FieldSchema {
                name: "assigneeId".into(),
                field_type: FieldType::String,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
            FieldSchema {
                name: "priority".into(),
                field_type: FieldType::Number,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
            FieldSchema {
                name: "estimate".into(),
                field_type: FieldType::Number,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
            FieldSchema {
                name: "title".into(),
                field_type: FieldType::String,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: true,
            },
            FieldSchema {
                name: "labels".into(),
                field_type: FieldType::Json,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
            FieldSchema {
                name: "createdAt".into(),
                field_type: FieldType::String,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
        ],
        indexes: vec![IndexSchema {
            name: "by_team_status".into(),
            fields: vec!["teamId".into(), "status".into()],
        }],
        allowed_sync_group_prefixes: vec![],
    });
    schema
}

#[allow(clippy::too_many_arguments)]
fn make_issue(
    id: &str,
    team: &str,
    status: &str,
    assignee: Option<&str>,
    priority: i64,
    estimate: Option<f64>,
    title: &str,
    labels: &[&str],
    created_at: &str,
) -> MutationOp {
    let mut fields = BTreeMap::new();
    fields.insert("teamId".into(), Value::String(team.into()));
    fields.insert("status".into(), Value::String(status.into()));
    if let Some(a) = assignee {
        fields.insert("assigneeId".into(), Value::String(a.into()));
    }
    fields.insert("priority".into(), Value::I64(priority));
    if let Some(est) = estimate {
        fields.insert("estimate".into(), Value::F64(est));
    }
    fields.insert("title".into(), Value::String(title.into()));
    let labels_json = serde_json::to_string(labels).unwrap();
    fields.insert("labels".into(), Value::Json(labels_json));
    fields.insert("createdAt".into(), Value::String(created_at.into()));
    MutationOp::Put {
        model: "Issue".into(),
        id: rid(id),
        fields,
        sync_groups: vec![format!("team:{team}")],
    }
}

fn seed_engine() -> SyncbaseEngine<MemoryObjectStore, MemoryWalStore> {
    let mut engine = SyncbaseEngine::open(
        issue_schema(),
        MemoryObjectStore::new(),
        MemoryWalStore::new(),
    )
    .unwrap();

    // Commit first batch and flush to an immutable SBSEG001 segment!
    let batch1 = ServerBatch {
        events: vec![
            CommittedEvent::new(
                1,
                Some("seed-1".into()),
                make_issue(
                    "iss-1",
                    "eng",
                    "todo",
                    Some("u1"),
                    2,
                    Some(3.0),
                    "Fix query planner crash on empty range",
                    &["bug", "query"],
                    "2026-08-20T10:15:00Z",
                ),
            ),
            CommittedEvent::new(
                2,
                Some("seed-2".into()),
                make_issue(
                    "iss-2",
                    "eng",
                    "in_progress",
                    Some("u1"),
                    1,
                    Some(5.0),
                    "Build roaring docset container for query engine",
                    &["feature", "query"],
                    "2026-08-20T18:45:00Z",
                ),
            ),
            CommittedEvent::new(
                3,
                Some("seed-3".into()),
                make_issue(
                    "iss-3",
                    "eng",
                    "done",
                    Some("u2"),
                    3,
                    Some(2.0),
                    "Add compound index fusion rewrite",
                    &["query", "perf"],
                    "2026-08-21T09:00:00Z",
                ),
            ),
            CommittedEvent::new(
                4,
                Some("seed-4".into()),
                make_issue(
                    "iss-4",
                    "design",
                    "todo",
                    None,
                    4,
                    None,
                    "Design explain trace inspector panel",
                    &["ui"],
                    "2026-08-21T12:30:00Z",
                ),
            ),
        ],
        rejected: vec![],
        head_seq: 4,
        ..Default::default()
    };
    engine.apply_server_batch(&batch1).unwrap();
    engine.flush_l0().unwrap();

    // Commit second batch into the confirmed MemLayer (unflushed!).
    let mut patch_fields = BTreeMap::new();
    patch_fields.insert("status".into(), Value::String("done".into()));
    let batch2 = ServerBatch {
        events: vec![
            CommittedEvent::new(
                5,
                Some("seed-5".into()),
                make_issue(
                    "iss-5",
                    "eng",
                    "todo",
                    Some("u2"),
                    1,
                    Some(8.0),
                    "Optimize query query query BM25 scoring",
                    &["perf", "query"],
                    "2026-08-21T16:00:00Z",
                ),
            ),
            // Update iss-1 status from "todo" -> "done" in memtable (shadows segment posting!)
            CommittedEvent::new(
                6,
                Some("seed-6".into()),
                MutationOp::Patch {
                    model: "Issue".into(),
                    id: rid("iss-1"),
                    fields: patch_fields,
                    sync_groups: None,
                },
            ),
        ],
        rejected: vec![],
        head_seq: 6,
        ..Default::default()
    };
    engine.apply_server_batch(&batch2).unwrap();
    engine
}

#[test]
fn canonical_encoding_preserves_total_order() {
    let ints = [i64::MIN, -1_000_000, -1, 0, 1, 42, i64::MAX];
    let encoded_ints: Vec<String> = ints
        .iter()
        .map(|&v| encode_canonical_value(&Value::I64(v)).unwrap())
        .collect();
    for pair in encoded_ints.windows(2) {
        assert!(pair[0] < pair[1], "{} should be < {}", pair[0], pair[1]);
    }

    let floats = [-1e100, -10.5, -0.0001, -0.0, 0.0, 0.0001, 1.5, 1e100];
    let encoded_floats: Vec<String> = floats
        .iter()
        .map(|&v| encode_canonical_value(&Value::F64(v)).unwrap())
        .collect();
    // -0.0 and +0.0 normalize identically; all strictly increasing pairs stay strictly increasing.
    assert_eq!(encoded_floats[3], encoded_floats[4]);
    for i in [0, 1, 2, 4, 5, 6] {
        assert!(
            encoded_floats[i] < encoded_floats[i + 1],
            "{} < {}",
            encoded_floats[i],
            encoded_floats[i + 1]
        );
    }

    // Cross-numeric comparison: I64(5) == F64(5.0) and I64(5) < F64(5.5).
    assert_eq!(
        compare_values(&Value::I64(5), &Value::F64(5.0)),
        std::cmp::Ordering::Equal
    );
    assert_eq!(
        compare_values(&Value::I64(5), &Value::F64(5.5)),
        std::cmp::Ordering::Less
    );

    // ISO-8601 parsing + date_trunc across hour, day, week (Mon), month.
    // 2026-08-20 is a Thursday -> week starts Monday 2026-08-17.
    let ms = parse_iso8601_utc_ms("2026-08-20T14:35:22.500Z").unwrap();
    assert_eq!(
        format_iso8601_utc_ms(date_trunc_utc_ms(ms, TimeBucket::Hour).unwrap()),
        "2026-08-20T14:00:00Z"
    );
    assert_eq!(
        format_iso8601_utc_ms(date_trunc_utc_ms(ms, TimeBucket::Day).unwrap()),
        "2026-08-20T00:00:00Z"
    );
    assert_eq!(
        format_iso8601_utc_ms(date_trunc_utc_ms(ms, TimeBucket::Week).unwrap()),
        "2026-08-17T00:00:00Z"
    );
    assert_eq!(
        format_iso8601_utc_ms(date_trunc_utc_ms(ms, TimeBucket::Month).unwrap()),
        "2026-08-01T00:00:00Z"
    );
}

#[test]
fn docset_array_bitmap_run_transitions_and_set_algebra() {
    let mut a = DocSet::new();
    let mut oracle_a = BTreeSet::new();
    // Insert > 4096 elements into container 0 to force Array -> Bitmap promotion.
    for i in (0..10_000u32).step_by(2) {
        a.insert(i);
        oracle_a.insert(i);
    }
    assert!(matches!(
        a.container(0),
        Some(Container::Bitmap { .. })
    ));
    assert_eq!(a.len(), oracle_a.len());

    // Add a contiguous run in container 2 and compress to Run.
    let mut b = DocSet::new();
    let mut oracle_b = BTreeSet::new();
    for i in 2_000..6_000u32 {
        b.insert(i);
        oracle_b.insert(i);
    }
    for i in 140_000..140_500u32 {
        b.insert(i);
        oracle_b.insert(i);
    }
    b.optimize_runs();
    assert!(matches!(b.container(0), Some(Container::Run(_))));

    // Verify intersect, union, difference against BTreeSet oracle.
    let inter = a.intersect(&b);
    let oracle_inter: Vec<u32> = oracle_a.intersection(&oracle_b).copied().collect();
    assert_eq!(inter.to_vec(), oracle_inter);

    let uni = a.union(&b);
    let oracle_uni: Vec<u32> = oracle_a.union(&oracle_b).copied().collect();
    assert_eq!(uni.to_vec(), oracle_uni);

    let diff = a.difference(&b);
    let oracle_diff: Vec<u32> = oracle_a.difference(&oracle_b).copied().collect();
    assert_eq!(diff.to_vec(), oracle_diff);

    // Removing below ARRAY_CONTAINER_LIMIT demotes Bitmap -> Array cleanly.
    let mut demote = a.clone();
    for i in (0..10_000u32).step_by(2).skip(ARRAY_CONTAINER_LIMIT - 10) {
        assert!(demote.remove(i));
    }
    assert!(matches!(
        demote.container(0),
        Some(Container::Array(_))
    ));
    assert_eq!(demote.len(), ARRAY_CONTAINER_LIMIT - 10);
}

#[test]
fn end_to_end_query_across_segments_memtable_optimistic_and_fork_overlays() {
    let mut engine = seed_engine();

    // Confirmed state: iss-1 was updated in memtable from "todo" -> "done".
    // Querying `teamId == "eng" AND status == "todo"` uses fused `by_team_status` index
    // and must NOT return shadowed `iss-1`, only `iss-5`!
    let todo_spec = QuerySpec::new("Issue").with_filter(FilterExpr::and(vec![
        FilterExpr::eq("teamId", Value::String("eng".into())),
        FilterExpr::eq("status", Value::String("todo".into())),
    ]));
    let res = engine.view().query(&todo_spec, None).unwrap();
    let ids: Vec<String> = res.hits.iter().map(|h| name_of(&h.id)).collect();
    assert_eq!(ids, vec!["iss-5"]);

    // Now apply an UNCONFIRMED optimistic edit moving `iss-2` to `status = "todo"`
    // and deleting `iss-5`. Querying through `engine.view()` must immediately reflect
    // both edits via the top LSM MemLayer posting index!
    let mut opt_patch = BTreeMap::new();
    opt_patch.insert("status".into(), Value::String("todo".into()));
    engine
        .apply_local(
            "opt-1",
            MutationOp::Patch {
                model: "Issue".into(),
                id: rid("iss-2"),
                fields: opt_patch,
                sync_groups: None,
            },
        )
        .unwrap();
    engine
        .apply_local(
            "opt-2",
            MutationOp::Delete {
                model: "Issue".into(),
                id: rid("iss-5"),
                sync_groups: None,
            },
        )
        .unwrap();

    let opt_res = engine.view().query(&todo_spec, None).unwrap();
    let opt_ids: Vec<String> = opt_res.hits.iter().map(|h| name_of(&h.id)).collect();
    assert_eq!(opt_ids, vec!["iss-2"]);

    // Confirmed view still sees `iss-5` untouched!
    let conf_res = engine.confirmed_view().query(&todo_spec, None).unwrap();
    let conf_ids: Vec<String> = conf_res.hits.iter().map(|h| name_of(&h.id)).collect();
    assert_eq!(conf_ids, vec!["iss-5"]);

    // Named fork overlay ("draft-branch") starts clean and adds a brand-new issue `iss-6`.
    engine.create_overlay("draft-branch", false).unwrap();
    engine
        .apply_local_to_overlay(
            "draft-branch",
            "fork-1",
            make_issue(
                "iss-6",
                "eng",
                "todo",
                Some("u3"),
                1,
                Some(1.0),
                "Draft branch issue",
                &["draft"],
                "2026-08-22T08:00:00Z",
            ),
        )
        .unwrap();

    let fork_res = engine
        .overlay_view("draft-branch")
        .unwrap()
        .query(&todo_spec, None)
        .unwrap();
    let fork_ids: Vec<String> = fork_res.hits.iter().map(|h| name_of(&h.id)).collect();
    assert_eq!(fork_ids, vec!["iss-5", "iss-6"]);

    // SyncFilter scopes results cleanly.
    let mut design_groups = BTreeSet::new();
    design_groups.insert("team:design".to_string());
    let design_filter = SyncFilter {
        sync_groups: design_groups,
        subscriptions: BTreeSet::new(),
    };
    let all_design = engine
        .confirmed_view()
        .query(&QuerySpec::new("Issue"), Some(&design_filter))
        .unwrap();
    assert_eq!(all_design.hits.len(), 1);
    assert_eq!(all_design.hits[0].id, rid("iss-4"));
}

#[test]
fn keyset_cursor_pagination_and_bm25_text_search() {
    let engine = seed_engine();

    // Sort all issues by priority ASC, _id ASC (implicit tie-breaker), page size 2.
    let base_spec = QuerySpec::new("Issue")
        .with_sort(vec![SortField::asc("priority")])
        .with_limit(2)
        .with_total();

    let page1 = engine.view().query(&base_spec, None).unwrap();
    assert_eq!(page1.total, Some(5));
    assert!(page1.has_next);
    let p1_ids: Vec<String> = page1.hits.iter().map(|h| name_of(&h.id)).collect();
    assert_eq!(p1_ids, vec!["iss-2", "iss-5"]); // both priority 1, ordered by _id

    let page2 = engine
        .view()
        .query(&base_spec.clone().with_after(page1.next_cursor.unwrap()), None)
        .unwrap();
    assert!(page2.has_next);
    let p2_ids: Vec<String> = page2.hits.iter().map(|h| name_of(&h.id)).collect();
    assert_eq!(p2_ids, vec!["iss-1", "iss-3"]); // priorities 2 and 3

    let page3 = engine
        .view()
        .query(&base_spec.clone().with_after(page2.next_cursor.unwrap()), None)
        .unwrap();
    assert!(!page3.has_next);
    assert!(page3.next_cursor.is_none());
    let p3_ids: Vec<String> = page3.hits.iter().map(|h| name_of(&h.id)).collect();
    assert_eq!(p3_ids, vec!["iss-4"]); // priority 4

    // BM25 text search: `iss-5` repeats "query" 3x so it should outrank single-hit docs!
    let search_spec = QuerySpec::new("Issue")
        .with_filter(FilterExpr::text(Some("title".into()), "query"))
        .with_sort(vec![SortField::desc("_score")]);
    let search_res = engine.view().query(&search_spec, None).unwrap();
    assert_eq!(search_res.hits.len(), 3); // iss-1, iss-2, iss-5
    assert_eq!(search_res.hits[0].id, rid("iss-5"));
    assert!(search_res.hits[0].score.unwrap() > search_res.hits[1].score.unwrap());
}

#[test]
fn aggregates_group_by_unnest_date_trunc_having_and_explain_analyze() {
    let engine = seed_engine();

    // 1. Rollup by status: count(*), sum(estimate), avg(priority), HAVING count >= 2.
    let status_rollup = QuerySpec::new("Issue")
        .with_filter(FilterExpr::eq("teamId", Value::String("eng".into())))
        .with_aggregate(AggregateSpec {
            groups: vec![GroupKey {
                name: "status".into(),
                field: "status".into(),
                form: GroupForm::Value,
            }],
            measures: vec![
                MeasureSpec {
                    name: "issues".into(),
                    kind: MeasureKind::CountAll,
                    field: None,
                    elements: false,
                },
                MeasureSpec {
                    name: "points".into(),
                    kind: MeasureKind::Sum,
                    field: Some("estimate".into()),
                    elements: false,
                },
                MeasureSpec {
                    name: "avgPriority".into(),
                    kind: MeasureKind::Avg,
                    field: Some("priority".into()),
                    elements: false,
                },
            ],
            having: Some(FilterExpr::Range {
                field: "issues".into(),
                gt: None,
                gte: Some(Value::I64(2)),
                lt: None,
                lte: None,
            }),
            order_by: vec![SortField::desc("points")],
            limit: None,
        });

    let agg_res = engine.view().aggregate(&status_rollup, None).unwrap();
    // In team "eng": done has iss-1 (3.0) + iss-3 (2.0) => 2 issues, 5.0 pts!
    // in_progress has 1 (iss-2), todo has 1 (iss-5) -> filtered out by HAVING >= 2.
    assert_eq!(agg_res.groups.len(), 1);
    assert_eq!(
        agg_res.groups[0].columns.get("status"),
        Some(&Value::String("done".into()))
    );
    assert_eq!(
        agg_res.groups[0].columns.get("issues"),
        Some(&Value::I64(2))
    );
    assert_eq!(
        agg_res.groups[0].columns.get("points"),
        Some(&Value::F64(5.0))
    );

    // 2. Unnest JSON array (`labels`) + orderBy count DESC.
    let label_rollup = QuerySpec::new("Issue").with_aggregate(AggregateSpec {
        groups: vec![GroupKey {
            name: "label".into(),
            field: "labels".into(),
            form: GroupForm::Expand,
        }],
        measures: vec![MeasureSpec {
            name: "n".into(),
            kind: MeasureKind::CountAll,
            field: None,
            elements: false,
        }],
        having: None,
        order_by: vec![SortField::desc("n")],
        limit: Some(2),
    });
    let label_res = engine.view().aggregate(&label_rollup, None).unwrap();
    assert_eq!(label_res.groups.len(), 2);
    assert!(label_res.has_next);
    assert_eq!(
        label_res.groups[0].columns.get("label"),
        Some(&Value::String("query".into()))
    );
    assert_eq!(label_res.groups[0].columns.get("n"), Some(&Value::I64(4)));
    assert_eq!(
        label_res.groups[1].columns.get("label"),
        Some(&Value::String("perf".into()))
    );
    assert_eq!(label_res.groups[1].columns.get("n"), Some(&Value::I64(2)));

    // 3. Time-bucket (`dateTrunc` by day) rollup.
    let day_rollup = QuerySpec::new("Issue").with_aggregate(AggregateSpec {
        groups: vec![GroupKey {
            name: "day".into(),
            field: "createdAt".into(),
            form: GroupForm::Bucket {
                bucket: TimeBucket::Day,
            },
        }],
        measures: vec![MeasureSpec {
            name: "n".into(),
            kind: MeasureKind::CountAll,
            field: None,
            elements: false,
        }],
        having: None,
        order_by: vec![SortField {
            field: "day".into(),
            direction: SortDirection::Asc,
            nulls: NullsOrder::Last,
        }],
        limit: None,
    });
    let day_res = engine.view().aggregate(&day_rollup, None).unwrap();
    assert_eq!(day_res.groups.len(), 2);
    assert_eq!(
        day_res.groups[0].columns.get("day"),
        Some(&Value::String("2026-08-20T00:00:00Z".into()))
    );
    assert_eq!(day_res.groups[0].columns.get("n"), Some(&Value::I64(2)));
    assert_eq!(
        day_res.groups[1].columns.get("day"),
        Some(&Value::String("2026-08-21T00:00:00Z".into()))
    );
    assert_eq!(day_res.groups[1].columns.get("n"), Some(&Value::I64(3)));

    // 4. EXPLAIN ANALYZE: plan and actual counts of the executor.
    let short = QuerySpec::new("Issue").with_filter(FilterExpr::and(vec![
        FilterExpr::eq("teamId", Value::String("eng".into())),
        FilterExpr::eq("assigneeId", Value::String("nobody".into())),
    ]));
    let report = engine.view().explain(&short, None, true).unwrap();
    assert!(report.done);
    assert_eq!(report.counts.rows_returned, 0);
    let rendered = report.format_text();
    assert!(rendered.contains("analyzed"), "{rendered}");
    let dry = engine.view().explain(&short, None, false).unwrap();
    assert!(!dry.done);

    // 5. Validation enforces QueryLimits.
    let tight = QueryLimits {
        max_membership_values: 2,
        ..Default::default()
    };
    let too_many = QuerySpec::new("Issue").with_filter(FilterExpr::is_in(
        "status",
        vec![
            Value::String("a".into()),
            Value::String("b".into()),
            Value::String("c".into()),
        ],
    ));
    assert!(too_many.validate(&tight).is_err());
}


mod properties {
    use std::cmp::Ordering;

    use proptest::prelude::*;

    use crate::query::bloom::KeyBloomFilter;
    use crate::query::canonical::{
        compare_values, encode_ordered_index_key, ordered_prefix_range, ORDERED_KEY_MAX_CHARS,
    };
    use crate::query::docset::DocSet;
    use crate::value::{RowKey, Value};

    const MODEL: &str = "Task";

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: std::env::var("PROPTEST_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(48),
            ..ProptestConfig::default()
        })]

        #[test]
        #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
        fn ordered_keys_are_a_monotone_image_of_compare_values(
            a in arb_any_value(),
            b in arb_any_value(),
        ) {
            let (ka, kb) = (encode_ordered_index_key(&a), encode_ordered_index_key(&b));
            match (ka, kb) {
                (Some(ka), Some(kb)) => {
                    prop_assert!(ka.len() <= crate::query::canonical::MAX_INDEXED_VALUE_BYTES);
                    match compare_values(&a, &b) {
                        Ordering::Equal => prop_assert_eq!(&ka, &kb),
                        Ordering::Less => prop_assert!(ka <= kb, "{:?} < {:?}", a, b),
                        Ordering::Greater => prop_assert!(ka >= kb, "{:?} > {:?}", a, b),
                    }
                    if ka < kb {
                        prop_assert_eq!(compare_values(&a, &b), Ordering::Less);
                    }
                }
                (ka, kb) => {
                    prop_assert_eq!(ka.is_none(), a == Value::Null);
                    prop_assert_eq!(kb.is_none(), b == Value::Null);
                }
            }
        }

        #[test]
        #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
        fn prefix_ranges_cover_exactly_the_matching_strings(
            prefix in "[a-c\u{e9}\u{10ffff}]{0,3}",
            s in "[a-c\u{e9}\u{10ffff}]{0,5}",
        ) {
            let (min, max, max_inclusive) = ordered_prefix_range(&prefix);
            let key = encode_ordered_index_key(&Value::String(s.clone())).unwrap();
            let in_range = key >= min && if max_inclusive { key <= max } else { key < max };
            prop_assert_eq!(in_range, s.starts_with(&prefix));
        }

        #[test]
        #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
        fn docset_codec_round_trips_every_container_kind(
            ids in prop::collection::vec(0u32..300_000, 0..9_000),
            run_start in 0u32..200_000,
            run_len in 0u32..9_000,
            optimize in any::<bool>(),
        ) {
            let mut set: DocSet = ids.into_iter().collect();
            for id in run_start..run_start + run_len {
                set.insert(id);
            }
            if optimize {
                set.optimize_runs();
            }
            let bytes = set.encode_to_vec();
            let decoded = DocSet::decode_from_slice(&bytes).unwrap();
            prop_assert_eq!(decoded.to_vec(), set.to_vec());
            prop_assert_eq!(&decoded, &set);
            // Truncated input is rejected (an empty set encodes as 4 bytes).
            prop_assert!(DocSet::decode_from_slice(&bytes[..bytes.len() - 1]).is_err());
        }

        #[test]
        #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
        fn docset_decode_never_panics_on_garbage(bytes in prop::collection::vec(any::<u8>(), 0..64)) {
            let _ = DocSet::decode_from_slice(&bytes);
        }

        #[test]
        #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
        fn key_bloom_has_no_false_negatives(
            ids in prop::collection::btree_set("[a-z0-9]{0,12}", 0..400),
        ) {
            let keys: Vec<RowKey> = ids.iter().map(|id| RowKey::new(MODEL, id.as_str())).collect();
            let bloom = KeyBloomFilter::from_keys(keys.iter());
            for k in &keys {
                prop_assert!(bloom.may_contain(k));
            }
            let decoded = KeyBloomFilter::decode_from_slice(&bloom.encode_to_vec()).unwrap();
            prop_assert_eq!(&decoded, &bloom);
        }

        #[test]
        #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
        fn key_bloom_decode_never_panics_on_garbage(bytes in prop::collection::vec(any::<u8>(), 0..96)) {
            let _ = KeyBloomFilter::decode_from_slice(&bytes);
        }
    }

    fn arb_any_value() -> impl Strategy<Value = Value> {
        prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(Value::I64),
            prop::sample::select(vec![
                i64::MIN,
                i64::MIN + 1,
                -9_007_199_254_740_993,
                -9_007_199_254_740_992,
                -1,
                0,
                1,
                9_007_199_254_740_991,
                9_007_199_254_740_993,
                i64::MAX - 1,
                i64::MAX,
            ])
            .prop_map(Value::I64),
            any::<f64>().prop_map(Value::F64),
            prop::sample::select(vec![
                -0.0f64,
                0.0,
                -9_007_199_254_740_992.0,
                9_007_199_254_740_994.0,
                9_223_372_036_854_775_808.0,
                -9_223_372_036_854_775_808.0,
                4_611_686_018_427_387_904.5,
                f64::MIN_POSITIVE,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::NAN,
                1e300,
                -1e-300,
            ])
            .prop_map(Value::F64),
            "[a-c\u{e9}\u{10ffff}]{0,4}".prop_map(Value::String),
            (
                prop::sample::select(vec!['a', 'b', '\u{10ffff}']),
                0..3usize
            )
                .prop_map(|(c, extra)| Value::String(format!(
                    "{}{}",
                    "\u{e9}".repeat(ORDERED_KEY_MAX_CHARS - 1),
                    c.to_string().repeat(extra + 1)
                ))),
            prop::collection::vec(any::<u8>(), 0..4).prop_map(Value::Bytes),
            prop::collection::vec(any::<u8>(), 2040..2060).prop_map(Value::Bytes),
            "[\\[\\]0-9,]{0,4}".prop_map(Value::Json),
        ]
    }

}

/// The start of a bucket before the first `i64` wrapped around to the year
/// 292278994.
#[test]
fn a_time_bucket_before_the_first_time_is_none() {
    for bucket in [TimeBucket::Hour, TimeBucket::Day, TimeBucket::Week, TimeBucket::Month] {
        assert_eq!(date_trunc_utc_ms(i64::MIN, bucket), None, "{bucket:?}");
        assert!(date_trunc_utc_ms(i64::MAX, bucket).is_some_and(|ms| ms > 0), "{bucket:?}");
        let first = date_trunc_utc_ms(i64::MIN + 40 * 86_400_000, bucket).unwrap();
        assert_eq!(date_trunc_utc_ms(first, bucket), Some(first), "{bucket:?}");
    }
}

/// A character across the end of the day or the second stopped the process.
#[test]
fn a_date_text_cut_by_a_character_is_not_a_date() {
    for text in ["2026-01-1é", "2026-01-é", "2026-01-01T00:00:0é", "2026-01-01T00:00:0éZ", "é26-01-01", "2026-01-01é00:00:00"] {
        assert_eq!(parse_iso8601_utc_ms(text), None, "{text}");
    }
}
