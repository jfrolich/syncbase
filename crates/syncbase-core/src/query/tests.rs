use std::collections::{BTreeMap, BTreeSet};

use crate::engine::SyncbaseEngine;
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
use crate::query::planner::{
    plan_query, CandidateStrategy, PlannerOutcome, ProbeKind, SelectionStrategy,
};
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
                full_text: false,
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
        id: id.into(),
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
                    id: "iss-1".into(),
                    fields: patch_fields,
                    sync_groups: None,
                },
            ),
        ],
        rejected: vec![],
        head_seq: 6,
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
        format_iso8601_utc_ms(date_trunc_utc_ms(ms, TimeBucket::Hour)),
        "2026-08-20T14:00:00Z"
    );
    assert_eq!(
        format_iso8601_utc_ms(date_trunc_utc_ms(ms, TimeBucket::Day)),
        "2026-08-20T00:00:00Z"
    );
    assert_eq!(
        format_iso8601_utc_ms(date_trunc_utc_ms(ms, TimeBucket::Week)),
        "2026-08-17T00:00:00Z"
    );
    assert_eq!(
        format_iso8601_utc_ms(date_trunc_utc_ms(ms, TimeBucket::Month)),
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
        a.containers().get(&0),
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
    assert!(matches!(b.containers().get(&0), Some(Container::Run(_))));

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
        demote.containers().get(&0),
        Some(Container::Array(_))
    ));
    assert_eq!(demote.len(), ARRAY_CONTAINER_LIMIT - 10);
}

#[test]
fn planner_rewrites_compound_fusion_and_contradictions() {
    let schema = issue_schema();
    let limits = QueryLimits::default();

    // 1. Compound index fusion: teamId == "eng" AND status == "todo" -> IndexAccess(by_team_status)!
    let spec = QuerySpec::new("Issue").with_filter(FilterExpr::and(vec![
        FilterExpr::eq("teamId", Value::String("eng".into())),
        FilterExpr::eq("status", Value::String("todo".into())),
        FilterExpr::All, // eliminated by intersect-all
        FilterExpr::eq("teamId", Value::String("eng".into())), // deduplicated by intersect-self
    ]));
    let plan = plan_query(&spec, &schema, &limits, false);
    assert_eq!(plan.stats.outcome, PlannerOutcome::Saturated);
    assert!(plan
        .stats
        .rewrites
        .iter()
        .any(|r| r.rule.starts_with("compound-index-fusion")));
    match &plan.candidates {
        CandidateStrategy::IndexAccess { probe, residual } => {
            assert_eq!(probe.index_name, "by_team_status");
            assert_eq!(
                probe.kind,
                ProbeKind::AnyKey(vec!["eng\x1ftodo".to_string()])
            );
            assert!(residual.is_none());
        }
        other => panic!("expected fused IndexAccess, got {other:?}"),
    }

    // 2. Staged conjunction across multiple non-compound indexed fields + Top-K selection.
    let staged_spec = QuerySpec::new("Issue")
        .with_filter(FilterExpr::and(vec![
            FilterExpr::eq("teamId", Value::String("eng".into())),
            FilterExpr::eq("assigneeId", Value::String("u1".into())),
        ]))
        .with_sort(vec![SortField::asc("priority")])
        .with_limit(2);
    let staged_plan = plan_query(&staged_spec, &schema, &limits, false);
    assert!(matches!(
        staged_plan.candidates,
        CandidateStrategy::StagedConjunction { .. }
    ));
    assert_eq!(
        staged_plan.selection,
        SelectionStrategy::CandidateFirstTopK { k: 3 }
    );

    // 3. Contradictory range (`priority > 5 AND priority < 3`) short-circuits to Empty.
    let empty_spec = QuerySpec::new("Issue").with_filter(FilterExpr::Range {
        field: "priority".into(),
        gt: Some(Value::I64(5)),
        gte: None,
        lt: Some(Value::I64(3)),
        lte: None,
    });
    let empty_plan = plan_query(&empty_spec, &schema, &limits, false);
    assert!(matches!(empty_plan.candidates, CandidateStrategy::Empty));

    // 4. Double negation (`NOT(NOT(teamId == "eng"))`) simplifies to IndexAccess(teamId).
    let dbl_neg = QuerySpec::new("Issue").with_filter(FilterExpr::negate(FilterExpr::negate(
        FilterExpr::eq("teamId", Value::String("eng".into())),
    )));
    let dbl_plan = plan_query(&dbl_neg, &schema, &limits, false);
    assert!(matches!(
        dbl_plan.candidates,
        CandidateStrategy::IndexAccess { .. }
    ));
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
    let ids: Vec<&str> = res.hits.iter().map(|h| h.id.as_str()).collect();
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
                id: "iss-2".into(),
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
                id: "iss-5".into(),
                sync_groups: None,
            },
        )
        .unwrap();

    let opt_res = engine.view().query(&todo_spec, None).unwrap();
    let opt_ids: Vec<&str> = opt_res.hits.iter().map(|h| h.id.as_str()).collect();
    assert_eq!(opt_ids, vec!["iss-2"]);

    // Confirmed view still sees `iss-5` untouched!
    let conf_res = engine.confirmed_view().query(&todo_spec, None).unwrap();
    let conf_ids: Vec<&str> = conf_res.hits.iter().map(|h| h.id.as_str()).collect();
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
    let fork_ids: Vec<&str> = fork_res.hits.iter().map(|h| h.id.as_str()).collect();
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
    assert_eq!(all_design.hits[0].id, "iss-4");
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
    let p1_ids: Vec<&str> = page1.hits.iter().map(|h| h.id.as_str()).collect();
    assert_eq!(p1_ids, vec!["iss-2", "iss-5"]); // both priority 1, ordered by _id

    let page2 = engine
        .view()
        .query(&base_spec.clone().with_after(page1.next_cursor.unwrap()), None)
        .unwrap();
    assert!(page2.has_next);
    let p2_ids: Vec<&str> = page2.hits.iter().map(|h| h.id.as_str()).collect();
    assert_eq!(p2_ids, vec!["iss-1", "iss-3"]); // priorities 2 and 3

    let page3 = engine
        .view()
        .query(&base_spec.clone().with_after(page2.next_cursor.unwrap()), None)
        .unwrap();
    assert!(!page3.has_next);
    assert!(page3.next_cursor.is_none());
    let p3_ids: Vec<&str> = page3.hits.iter().map(|h| h.id.as_str()).collect();
    assert_eq!(p3_ids, vec!["iss-4"]); // priority 4

    // BM25 text search: `iss-5` repeats "query" 3x so it should outrank single-hit docs!
    let search_spec = QuerySpec::new("Issue")
        .with_filter(FilterExpr::text(Some("title".into()), "query"))
        .with_sort(vec![SortField::desc("_score")]);
    let search_res = engine.view().query(&search_spec, None).unwrap();
    assert_eq!(search_res.hits.len(), 3); // iss-1, iss-2, iss-5
    assert_eq!(search_res.hits[0].id, "iss-5");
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

    // 4. EXPLAIN ANALYZE on a staged conjunction that short-circuits!
    let staged_short_circuit = QuerySpec::new("Issue").with_filter(FilterExpr::and(vec![
        FilterExpr::eq("teamId", Value::String("eng".into())),
        FilterExpr::eq("assigneeId", Value::String("nobody".into())),
    ]));
    let report = engine
        .view()
        .explain(&staged_short_circuit, None, true)
        .unwrap();
    assert!(report.analyzed);
    let act = report.actual.as_ref().unwrap();
    assert!(act.short_circuited);
    assert_eq!(act.rows_returned, 0);
    assert_eq!(act.segments_consulted, 1);
    let rendered = report.format_text();
    assert!(rendered.contains("StagedConjunction"));
    assert!(rendered.contains("short_circuit=true"));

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

// =============================================================================
// Phase 3: ordered keys, Bloom filter, DocSet codec, and differential
// verification of the planner/executor against a brute-force oracle.
// =============================================================================

mod differential {
    use std::cmp::Ordering;
    use std::collections::{BTreeMap, BTreeSet};

    use proptest::prelude::*;

    use crate::codec::BinWriter;
    use crate::engine::SyncbaseEngine;
    use crate::layer::ReadView;
    use crate::mutation::{CommittedEvent, MutationOp};
    use crate::protocol::ServerBatch;
    use crate::query::ast::{
        AggregateSpec, FilterExpr, GroupForm, GroupKey, MeasureKind, MeasureSpec, NullsOrder,
        QueryLimits, QuerySpec, SortDirection, SortField, TimeBucket,
    };
    use crate::query::bloom::KeyBloomFilter;
    use crate::query::canonical::{
        compare_values, encode_ordered_index_key, ordered_prefix_range, ORDERED_KEY_MAX_CHARS,
    };
    use crate::query::docset::DocSet;
    use crate::query::exec::{eval_filter_in, execute_query_planned, fold_aggregate};
    use crate::query::planner::{
        describe_physical_plan, order_first_is_cheaper, order_first_stop_at, plan_query,
        plan_query_with_facts, CandidateStrategy, PlanFacts, SelectionStrategy,
    };
    use crate::schema::{
        FieldSchema, FieldType, IndexSchema, ModelSchema, SchemaDescriptor, ORDERED_INDEX_PREFIX,
    };
    use crate::segment::{SegmentFooter, SegmentReader, SEGMENT_MAGIC, SEGMENT_VERSION};
    use crate::snapshot::SegmentSnapshot;
    use crate::storage::{MemoryObjectStore, MemoryWalStore, ObjectStore};
    use crate::value::{RowKey, RowState, Value};

    const MODEL: &str = "Task";

    fn field(name: &str, field_type: FieldType, indexed: bool, full_text: bool) -> FieldSchema {
        FieldSchema {
            name: name.into(),
            field_type,
            indexed,
            lazy: false,
            crdt_codec: None,
            full_text,
        }
    }

    fn schema() -> SchemaDescriptor {
        let mut s = SchemaDescriptor::new();
        s.add_model(ModelSchema {
            name: MODEL.into(),
            load_strategy: Default::default(),
            fields: vec![
                field("team", FieldType::String, true, false),
                field("status", FieldType::String, true, false),
                field("rank", FieldType::Number, true, false),
                field("done", FieldType::Boolean, true, false),
                field("title", FieldType::String, false, true),
                field("notes", FieldType::String, false, false),
                field("weight", FieldType::Number, false, false),
                field("tags", FieldType::Json, false, false),
                field("createdAt", FieldType::String, false, false),
            ],
            indexes: vec![IndexSchema {
                name: "by_team_status".into(),
                fields: vec!["team".into(), "status".into()],
            }],
            allowed_sync_group_prefixes: vec![],
        });
        s
    }

    fn long_status(tail: char) -> String {
        let mut s = "s".repeat(ORDERED_KEY_MAX_CHARS + 40);
        s.push(tail);
        s
    }

    const WORDS: [&str; 6] = ["alpha", "beta", "query", "planner", "Query", "delta"];

    fn arb_rank() -> impl Strategy<Value = Value> {
        prop_oneof![
            4 => prop::sample::select(vec![
                -3i64, 0, 1, 2, 5, 9_007_199_254_740_993, -9_007_199_254_740_993, i64::MAX, i64::MIN,
            ])
            .prop_map(Value::I64),
            4 => prop::sample::select(vec![
                -0.0f64, 0.0, 0.5, 2.0, 5.0, -2.5, 9_007_199_254_740_992.0, 1e300, -1e300,
                f64::INFINITY, f64::NEG_INFINITY, f64::NAN,
            ])
            .prop_map(Value::F64),
            1 => Just(Value::String("5".into())),
            1 => any::<bool>().prop_map(Value::Bool),
            1 => Just(Value::Null),
        ]
    }

    fn arb_status() -> impl Strategy<Value = Value> {
        prop_oneof![
            6 => prop::sample::select(vec!["todo", "doing", "done", "do", "sx"])
                .prop_map(|s| Value::String(s.into())),
            2 => prop::sample::select(vec!['a', 'b']).prop_map(|c| Value::String(long_status(c))),
            1 => Just(Value::I64(7)),
        ]
    }

    fn arb_text() -> impl Strategy<Value = String> {
        prop::collection::vec(prop::sample::select(WORDS.to_vec()), 0..4).prop_map(|w| w.join(" "))
    }

    fn arb_fields() -> impl Strategy<Value = BTreeMap<String, Value>> {
        (
            prop::option::of(prop::sample::select(vec!["eng", "design", "ops"])),
            prop::option::of(arb_status()),
            prop::option::of(arb_rank()),
            prop::option::of(any::<bool>()),
            prop::option::of(arb_text()),
            prop::option::of(arb_text()),
            prop::option::of(prop::sample::select(vec![1.0f64, 2.5, -4.0, 8.0])),
            prop::option::of(prop::collection::vec(
                prop::sample::select(vec!["x", "y", "z"]),
                0..3,
            )),
            prop::option::of(prop::sample::select(vec![
                "2026-08-20T10:00:00Z",
                "2026-08-20T23:59:59Z",
                "2026-08-21T00:00:00Z",
                "not-a-date",
            ])),
        )
            .prop_map(
                |(team, status, rank, done, title, notes, weight, tags, created)| {
                    let mut f = BTreeMap::new();
                    if let Some(v) = team {
                        f.insert("team".into(), Value::String(v.into()));
                    }
                    if let Some(v) = status {
                        f.insert("status".into(), v);
                    }
                    if let Some(v) = rank {
                        f.insert("rank".into(), v);
                    }
                    if let Some(v) = done {
                        f.insert("done".into(), Value::Bool(v));
                    }
                    if let Some(v) = title {
                        f.insert("title".into(), Value::String(v));
                    }
                    if let Some(v) = notes {
                        f.insert("notes".into(), Value::String(v));
                    }
                    if let Some(v) = weight {
                        f.insert("weight".into(), Value::F64(v));
                    }
                    if let Some(v) = tags {
                        f.insert(
                            "tags".into(),
                            Value::Json(serde_json::to_string(&v).unwrap()),
                        );
                    }
                    if let Some(v) = created {
                        f.insert("createdAt".into(), Value::String(v.into()));
                    }
                    f
                },
            )
    }

    fn arb_mutation() -> impl Strategy<Value = MutationOp> {
        let id = (0..12u8).prop_map(|i| format!("t{i:02}"));
        prop_oneof![
            4 => (id.clone(), arb_fields()).prop_map(|(id, fields)| MutationOp::Put {
                model: MODEL.into(),
                id,
                fields,
                sync_groups: vec!["g:a".into()],
            }),
            3 => (id.clone(), arb_fields()).prop_map(|(id, fields)| MutationOp::Patch {
                model: MODEL.into(),
                id,
                fields,
                sync_groups: None,
            }),
            1 => id.prop_map(|id| MutationOp::Delete {
                model: MODEL.into(),
                id,
                sync_groups: None,
            }),
        ]
    }

    #[derive(Debug, Clone)]
    enum Step {
        Commit(Vec<MutationOp>),
        Flush,
        Compact,
        Local(MutationOp),
        Fork(MutationOp),
    }

    fn arb_step() -> impl Strategy<Value = Step> {
        prop_oneof![
            6 => prop::collection::vec(arb_mutation(), 1..4).prop_map(Step::Commit),
            2 => Just(Step::Flush),
            1 => Just(Step::Compact),
            2 => arb_mutation().prop_map(Step::Local),
            2 => arb_mutation().prop_map(Step::Fork),
        ]
    }

    type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

    fn build_engine(steps: &[Step]) -> Engine {
        let mut engine =
            SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();
        engine.create_overlay("fork", false).unwrap();
        let mut seq = 0u64;
        for (n, step) in steps.iter().enumerate() {
            match step {
                Step::Commit(ops) => {
                    let events = ops
                        .iter()
                        .map(|op| {
                            seq += 1;
                            CommittedEvent::new(seq, None, op.clone())
                        })
                        .collect();
                    engine
                        .apply_server_batch(&ServerBatch {
                            events,
                            rejected: vec![],
                            head_seq: seq,
                        })
                        .unwrap();
                }
                Step::Flush => {
                    engine.flush_l0().unwrap();
                }
                Step::Compact => {
                    engine.compact_all(0, None).unwrap();
                }
                Step::Local(op) => {
                    let _ = engine.apply_local(format!("local-{n}"), op.clone());
                }
                Step::Fork(op) => {
                    let _ = engine.apply_local_to_overlay("fork", format!("fork-{n}"), op.clone());
                }
            }
        }
        engine
    }

    // ---- query generation --------------------------------------------------

    fn arb_scalar() -> impl Strategy<Value = Value> {
        prop_oneof![
            prop::sample::select(vec![
                -3i64,
                0,
                2,
                5,
                9_007_199_254_740_993,
                i64::MAX,
                i64::MIN
            ])
            .prop_map(Value::I64),
            prop::sample::select(vec![-0.0f64, 0.5, 2.0, 5.0, 9_007_199_254_740_992.0, 1e300])
                .prop_map(Value::F64),
            prop::sample::select(vec!["eng", "todo", "do", "done", "sx", "5", "alpha"])
                .prop_map(|s| Value::String(s.into())),
            prop::sample::select(vec!['a', 'b']).prop_map(|c| Value::String(long_status(c))),
            any::<bool>().prop_map(Value::Bool),
        ]
    }

    fn arb_field() -> impl Strategy<Value = String> {
        prop::sample::select(vec![
            "team", "status", "rank", "done", "weight", "title", "notes", "missing",
        ])
        .prop_map(str::to_string)
    }

    fn arb_leaf() -> impl Strategy<Value = FilterExpr> {
        prop_oneof![
            (arb_field(), arb_scalar()).prop_map(|(f, v)| FilterExpr::eq(f, v)),
            (arb_field(), arb_scalar()).prop_map(|(f, v)| FilterExpr::ne(f, v)),
            (arb_field(), prop::collection::vec(arb_scalar(), 1..4))
                .prop_map(|(f, v)| FilterExpr::is_in(f, v)),
            (arb_field(), prop::collection::vec(arb_scalar(), 0..3))
                .prop_map(|(f, v)| FilterExpr::not_in(f, v)),
            (
                arb_field(),
                prop::option::of(arb_scalar()),
                any::<bool>(),
                prop::option::of(arb_scalar()),
                any::<bool>(),
            )
                .prop_filter_map(
                    "range needs a bound",
                    |(f, lo, lo_inc, hi, hi_inc)| {
                        if lo.is_none() && hi.is_none() {
                            return None;
                        }
                        let (gt, gte) = if lo_inc { (None, lo) } else { (lo, None) };
                        let (lt, lte) = if hi_inc { (None, hi) } else { (hi, None) };
                        Some(FilterExpr::Range {
                            field: f,
                            gt,
                            gte,
                            lt,
                            lte,
                        })
                    }
                ),
            (
                prop::sample::select(vec!["status", "team", "title", "rank"]),
                prop_oneof![
                    prop::sample::select(vec!["", "d", "do", "don", "s", "e", "sss"])
                        .prop_map(str::to_string),
                    Just("s".repeat(ORDERED_KEY_MAX_CHARS + 5)),
                ]
            )
                .prop_map(|(f, p)| FilterExpr::prefix(f, p)),
            (
                prop::option::of(prop::sample::select(vec!["title", "notes", "team"])),
                prop::sample::select(vec![
                    "query",
                    "QUERY planner",
                    "alpha beta",
                    "que",
                    "",
                    "zzz"
                ])
            )
                .prop_map(|(f, q)| FilterExpr::text(f.map(str::to_string), q)),
            arb_field().prop_map(FilterExpr::exists),
            (0..12u8).prop_map(|i| FilterExpr::eq("_id", Value::String(format!("t{i:02}")))),
            Just(FilterExpr::All),
        ]
    }

    fn arb_filter() -> impl Strategy<Value = FilterExpr> {
        arb_leaf().prop_recursive(3, 12, 3, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 1..4).prop_map(FilterExpr::and),
                prop::collection::vec(inner.clone(), 1..3).prop_map(FilterExpr::or),
                inner.prop_map(FilterExpr::negate),
            ]
        })
    }

    fn arb_sort() -> impl Strategy<Value = Vec<SortField>> {
        let one = (
            prop::sample::select(vec![
                "rank",
                "status",
                "team",
                "done",
                "weight",
                "createdAt",
                "_id",
            ]),
            any::<bool>(),
            prop::sample::select(vec![NullsOrder::Last, NullsOrder::Last, NullsOrder::First]),
        )
            .prop_map(|(f, desc, nulls)| SortField {
                field: f.into(),
                direction: if desc {
                    SortDirection::Desc
                } else {
                    SortDirection::Asc
                },
                nulls,
            });
        prop::collection::vec(one, 0..3)
    }

    fn arb_spec() -> impl Strategy<Value = QuerySpec> {
        (
            prop::option::of(arb_filter()),
            arb_sort(),
            prop::option::of(1..5usize),
            prop::option::of(0..3usize),
            prop::sample::select(vec![false, false, false, true]),
        )
            .prop_map(|(filter, sort, limit, offset, total)| QuerySpec {
                model: MODEL.into(),
                filter,
                sort,
                limit,
                offset,
                after: None,
                include_total: total,
                select: None,
                aggregate: None,
            })
    }

    // ---- brute-force oracle -------------------------------------------------

    fn oracle_matches<O: ObjectStore>(
        view: &ReadView<'_, O>,
        spec: &QuerySpec,
    ) -> Vec<(RowKey, RowState)> {
        let model = view.schema().get_model(MODEL);
        view.scan_model(MODEL, None)
            .unwrap()
            .into_iter()
            .filter(|(k, r)| {
                spec.filter
                    .as_ref()
                    .is_none_or(|f| eval_filter_in(f, &k.id, r, model))
            })
            .collect()
    }

    fn sort_value(row: &RowState, id: &str, field: &str) -> Value {
        if field == "_id" {
            return Value::String(id.into());
        }
        row.scalar_field(field).cloned().unwrap_or(Value::Null)
    }

    fn oracle_cmp(sort: &[SortField], a: &(RowKey, RowState), b: &(RowKey, RowState)) -> Ordering {
        for s in sort {
            let (av, bv) = (
                sort_value(&a.1, &a.0.id, &s.field),
                sort_value(&b.1, &b.0.id, &s.field),
            );
            let ord = match (av == Value::Null, bv == Value::Null) {
                (true, true) => Ordering::Equal,
                (true, false) if s.nulls == NullsOrder::First => Ordering::Less,
                (true, false) => Ordering::Greater,
                (false, true) if s.nulls == NullsOrder::First => Ordering::Greater,
                (false, true) => Ordering::Less,
                (false, false) if s.direction == SortDirection::Desc => compare_values(&bv, &av),
                (false, false) => compare_values(&av, &bv),
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        a.0.id.cmp(&b.0.id)
    }

    fn oracle_sorted<O: ObjectStore>(
        view: &ReadView<'_, O>,
        spec: &QuerySpec,
    ) -> Vec<(RowKey, RowState)> {
        let mut rows = oracle_matches(view, spec);
        rows.sort_by(|a, b| oracle_cmp(&spec.sort, a, b));
        rows
    }

    /// `(ids, has_next)` of the oracle page for `spec` (no cursor).
    fn oracle_page<O: ObjectStore>(
        view: &ReadView<'_, O>,
        spec: &QuerySpec,
    ) -> (Vec<String>, bool) {
        let all: Vec<String> = oracle_sorted(view, spec)
            .into_iter()
            .map(|(k, _)| k.id)
            .collect();
        let after: Vec<String> = all.into_iter().skip(spec.offset.unwrap_or(0)).collect();
        match spec.limit {
            Some(l) if after.len() > l => (after[..l].to_vec(), true),
            _ => (after, false),
        }
    }

    fn order_first_eligible(spec: &QuerySpec) -> bool {
        let Some(primary) = spec.sort.first() else {
            return false;
        };
        let indexed = ["team", "status", "rank", "done"].contains(&primary.field.as_str());
        let has_text = spec
            .filter
            .as_ref()
            .is_some_and(|f| format!("{f:?}").contains("Text"));
        indexed
            && primary.nulls == NullsOrder::Last
            && spec.limit.is_some()
            && !spec.include_total
            && !has_text
    }

    fn check_query<O: ObjectStore>(
        view: &ReadView<'_, O>,
        spec: &QuerySpec,
    ) -> Result<(), TestCaseError> {
        let limits = QueryLimits::default();
        let got = view.query(spec, None).unwrap();
        let ids: Vec<String> = got.hits.iter().map(|h| h.id.clone()).collect();
        let (want, want_next) = oracle_page(view, spec);
        prop_assert_eq!(&ids, &want, "spec {:?}", spec);
        prop_assert_eq!(got.has_next, want_next);
        if spec.include_total {
            prop_assert_eq!(got.total, Some(oracle_matches(view, spec).len()));
        }
        let count_spec = QuerySpec {
            sort: vec![],
            limit: None,
            offset: None,
            include_total: false,
            ..spec.clone()
        };
        prop_assert_eq!(
            view.count_query(&count_spec, None).unwrap(),
            oracle_matches(view, spec).len()
        );

        // Every selection strategy returns bit-identical pages and cursors.
        let plan = plan_query(spec, view.schema(), &limits, false);
        let mut strategies = vec![SelectionStrategy::FullSort];
        if let Some(l) = spec.limit {
            strategies.push(SelectionStrategy::CandidateFirstTopK {
                k: spec.offset.unwrap_or(0) + l + 1,
            });
        }
        if order_first_eligible(spec) {
            prop_assert!(
                matches!(plan.selection, SelectionStrategy::OrderFirst { .. })
                    || matches!(
                        plan.candidates,
                        CandidateStrategy::Empty | CandidateStrategy::PrimaryKeyLookup { .. }
                    ),
                "expected OrderFirst for {:?}, got {:?}",
                spec,
                plan.selection
            );
            strategies.push(SelectionStrategy::OrderFirst {
                field: spec.sort[0].field.clone(),
                direction: spec.sort[0].direction,
            });
        }
        if spec.sort.is_empty() {
            strategies.push(SelectionStrategy::KeyOrder);
        }
        for selection in strategies {
            let forced = crate::query::planner::PhysicalPlan {
                selection: selection.clone(),
                ..plan.clone()
            };
            let (res, _) = execute_query_planned(view, spec, &forced, None).unwrap();
            let forced_ids: Vec<String> = res.hits.iter().map(|h| h.id.clone()).collect();
            prop_assert_eq!(&forced_ids, &want, "{:?} for {:?}", selection, spec);
            prop_assert_eq!(res.has_next, got.has_next);
            // Debug equality: cursors may carry NaN sort values.
            prop_assert_eq!(
                format!("{:?}", res.next_cursor),
                format!("{:?}", got.next_cursor)
            );
            prop_assert_eq!(
                res.hits.iter().map(|h| h.score).collect::<Vec<_>>(),
                got.hits.iter().map(|h| h.score).collect::<Vec<_>>()
            );
        }

        // Keyset pagination walks the whole oracle order exactly once.
        if let Some(limit) = spec.limit {
            let base = QuerySpec {
                offset: None,
                include_total: false,
                ..spec.clone()
            };
            let full: Vec<String> = oracle_sorted(view, &base)
                .into_iter()
                .map(|(k, _)| k.id)
                .collect();
            let mut seen = Vec::new();
            let mut page_spec = base.clone();
            for _ in 0..=full.len() {
                let page = view.query(&page_spec, None).unwrap();
                prop_assert!(page.hits.len() <= limit);
                seen.extend(page.hits.iter().map(|h| h.id.clone()));
                match page.next_cursor {
                    Some(c) => page_spec = base.clone().with_after(c),
                    None => break,
                }
            }
            prop_assert_eq!(seen, full, "pagination for {:?}", base);
        }
        Ok(())
    }

    fn aggregate_templates() -> Vec<AggregateSpec> {
        let m = |name: &str, kind: MeasureKind, f: Option<&str>, elements: bool| MeasureSpec {
            name: name.into(),
            kind,
            field: f.map(str::to_string),
            elements,
        };
        vec![
            AggregateSpec {
                groups: vec![GroupKey {
                    name: "team".into(),
                    field: "team".into(),
                    form: GroupForm::Value,
                }],
                measures: vec![
                    m("n", MeasureKind::CountAll, None, false),
                    m("w", MeasureKind::Sum, Some("weight"), false),
                    m("lo", MeasureKind::Min, Some("rank"), false),
                    m("hi", MeasureKind::Max, Some("rank"), false),
                ],
                having: Some(FilterExpr::Range {
                    field: "n".into(),
                    gt: None,
                    gte: Some(Value::I64(1)),
                    lt: None,
                    lte: None,
                }),
                order_by: vec![SortField::desc("n")],
                limit: Some(2),
            },
            AggregateSpec {
                groups: vec![GroupKey {
                    name: "tag".into(),
                    field: "tags".into(),
                    form: GroupForm::Expand,
                }],
                measures: vec![
                    m("n", MeasureKind::CountAll, None, false),
                    m("avg", MeasureKind::Avg, Some("weight"), false),
                ],
                having: None,
                order_by: vec![SortField::asc("tag")],
                limit: None,
            },
            AggregateSpec {
                groups: vec![GroupKey {
                    name: "day".into(),
                    field: "createdAt".into(),
                    form: GroupForm::Bucket {
                        bucket: TimeBucket::Day,
                    },
                }],
                measures: vec![
                    m("n", MeasureKind::CountAll, None, false),
                    m("tagged", MeasureKind::Count, Some("tags"), true),
                ],
                having: None,
                order_by: vec![],
                limit: None,
            },
        ]
    }

    fn check_aggregates<O: ObjectStore>(
        view: &ReadView<'_, O>,
        filter: Option<FilterExpr>,
    ) -> Result<(), TestCaseError> {
        let limits = QueryLimits::default();
        for agg in aggregate_templates() {
            let spec = QuerySpec {
                filter: filter.clone(),
                ..QuerySpec::new(MODEL)
            }
            .with_aggregate(agg.clone());
            let got = view.aggregate(&spec, None).unwrap();
            let want = fold_aggregate(&oracle_matches(view, &spec), &agg, &limits).unwrap();
            // Debug equality: NaN-valued min/max columns are not `PartialEq`.
            prop_assert_eq!(
                format!("{got:?}"),
                format!("{want:?}"),
                "aggregate {:?}",
                spec
            );
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: std::env::var("PROPTEST_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(48),
            ..ProptestConfig::default()
        })]

        #[test]
        fn planner_and_strategies_match_brute_force_oracle(
            steps in prop::collection::vec(arb_step(), 1..30),
            specs in prop::collection::vec(arb_spec(), 1..10),
        ) {
            let engine = build_engine(&steps);
            for spec in &specs {
                check_query(&engine.confirmed_view(), spec)?;
                check_query(&engine.view(), spec)?;
                check_query(&engine.overlay_view("fork").unwrap(), spec)?;
            }
            check_aggregates(&engine.view(), specs[0].filter.clone())?;
            check_aggregates(&engine.overlay_view("fork").unwrap(), specs[0].filter.clone())?;
        }

        #[test]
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
        fn docset_decode_never_panics_on_garbage(bytes in prop::collection::vec(any::<u8>(), 0..64)) {
            let _ = DocSet::decode_from_slice(&bytes);
        }

        #[test]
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

    // ---- deterministic scenarios ---------------------------------------------

    fn task(id: usize, team: &str, rank: Value, created: &str) -> MutationOp {
        let mut fields = BTreeMap::new();
        fields.insert("team".into(), Value::String(team.into()));
        fields.insert(
            "status".into(),
            Value::String(if id.is_multiple_of(2) { "todo" } else { "done" }.into()),
        );
        fields.insert("rank".into(), rank);
        fields.insert(
            "title".into(),
            Value::String(format!("task {id} query planner")),
        );
        fields.insert("createdAt".into(), Value::String(created.into()));
        MutationOp::Put {
            model: MODEL.into(),
            id: format!("task-{id:04}"),
            fields,
            sync_groups: vec![],
        }
    }

    fn engine_with_segments(rows: usize, segments: usize) -> Engine {
        let mut engine =
            SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();
        let per = rows / segments;
        let mut seq = 0;
        for s in 0..segments {
            let events = (s * per..(s + 1) * per)
                .map(|i| {
                    seq += 1;
                    let rank = if i.is_multiple_of(3) {
                        Value::F64(i as f64)
                    } else {
                        Value::I64(i as i64)
                    };
                    CommittedEvent::new(
                        seq,
                        None,
                        task(i, ["eng", "ops"][i % 2], rank, "2026-08-20T10:00:00Z"),
                    )
                })
                .collect();
            engine
                .apply_server_batch(&ServerBatch {
                    events,
                    rejected: vec![],
                    head_seq: seq,
                })
                .unwrap();
            engine.flush_l0().unwrap();
        }
        engine
    }

    #[test]
    fn order_first_stops_early_and_reports_io_counters() {
        let engine = engine_with_segments(2_000, 4);
        let view = engine.view();
        let spec = QuerySpec::new(MODEL)
            .with_sort(vec![SortField::desc("rank")])
            .with_limit(5);
        let plan = plan_query(&spec, view.schema(), &QueryLimits::default(), false);
        assert_eq!(
            plan.selection,
            SelectionStrategy::OrderFirst {
                field: "rank".into(),
                direction: SortDirection::Desc
            }
        );
        let report = view.explain(&spec, None, true).unwrap();
        let act = report.actual.clone().unwrap();
        assert!(
            act.candidates_examined < 50,
            "examined {}",
            act.candidates_examined
        );
        assert_eq!(act.rows_returned, 5);
        assert!(!act.order_first_fallback);
        assert!(act.posting_blocks_read > 0);
        // Point lookups of rows in one segment skip the other three by Bloom filter
        // or key span; most segments' `__ord:rank` blocks never overlap the top.
        assert!(act.bloom_skips + act.posting_blocks_pruned > 0, "{act:?}");
        let text = report.format_text();
        assert!(text.contains("OrderFirst"));
        assert!(text.contains("CandidateFirstTopK not-selected(order-first-early-termination)"));
        assert!(text.contains("bloom_skips="));

        let res = view.query(&spec, None).unwrap();
        let ids: Vec<&str> = res.hits.iter().map(|h| h.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "task-1999",
                "task-1998",
                "task-1997",
                "task-1996",
                "task-1995"
            ]
        );

        // A range on the ordered index prunes posting blocks of other segments.
        let range = QuerySpec::new(MODEL).with_filter(FilterExpr::Range {
            field: "rank".into(),
            gt: None,
            gte: Some(Value::F64(100.0)),
            lt: Some(Value::I64(110)),
            lte: None,
        });
        let report = view.explain(&range, None, true).unwrap();
        let act = report.actual.unwrap();
        assert_eq!(act.rows_returned, 10);
        assert!(act.posting_blocks_pruned > 0, "{act:?}");
        assert!(
            report.selected_plan.starts_with("IndexAccess(__ord:rank"),
            "{}",
            report.selected_plan
        );

        // Point lookups of absent keys never read a data block.
        let missing = QuerySpec::new(MODEL)
            .with_filter(FilterExpr::eq("_id", Value::String("task-0500x".into())));
        let act = view.explain(&missing, None, true).unwrap().actual.unwrap();
        assert_eq!(act.rows_returned, 0);
        assert!(act.bloom_skips >= 1, "{act:?}");
    }

    #[test]
    fn full_text_pushdown_intersects_tokens_and_scores_bm25() {
        let engine = engine_with_segments(200, 2);
        let view = engine.view();
        let spec = QuerySpec::new(MODEL)
            .with_filter(FilterExpr::and(vec![
                FilterExpr::text(Some("title".into()), "Planner QUERY"),
                FilterExpr::eq("team", Value::String("eng".into())),
                FilterExpr::Range {
                    field: "rank".into(),
                    gt: None,
                    gte: Some(Value::I64(10)),
                    lt: Some(Value::I64(20)),
                    lte: None,
                },
            ]))
            .with_sort(vec![SortField::desc("_score")]);
        let plan = plan_query(&spec, view.schema(), &QueryLimits::default(), false);
        let CandidateStrategy::StagedConjunction { stages, residual } = &plan.candidates else {
            panic!("expected staged conjunction, got {:?}", plan.candidates);
        };
        assert!(residual.is_none());
        let names: Vec<&str> = stages.iter().map(|s| s.index_name.as_str()).collect();
        // Point and token stages tie on cost (stable order); the range goes last.
        assert_eq!(names, ["__ft:title", "team", "__ord:rank"]);
        let res = view.query(&spec, None).unwrap();
        let ids: Vec<&str> = res.hits.iter().map(|h| h.id.as_str()).collect();
        assert_eq!(ids.len(), 5);
        assert!(res.hits.iter().all(|h| h.score.unwrap() > 0.0));

        // Token semantics on full_text fields: partial words do not match.
        let partial =
            QuerySpec::new(MODEL).with_filter(FilterExpr::text(Some("title".into()), "plan"));
        assert_eq!(view.count_query(&partial, None).unwrap(), 0);
        // A token absent everywhere short-circuits the staged conjunction.
        let none = QuerySpec::new(MODEL).with_filter(FilterExpr::and(vec![
            FilterExpr::text(Some("title".into()), "query nothing"),
            FilterExpr::eq("team", Value::String("eng".into())),
        ]));
        let act = view.explain(&none, None, true).unwrap().actual.unwrap();
        assert!(act.short_circuited);
        assert_eq!(act.rows_returned, 0);
    }

    #[test]
    fn numeric_equality_and_ranges_unify_i64_and_f64() {
        let mut engine =
            SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();
        let ranks = [
            Value::I64(5),
            Value::F64(5.0),
            Value::F64(-0.0),
            Value::I64(0),
            Value::I64(9_007_199_254_740_993),
            Value::F64(9_007_199_254_740_992.0),
            Value::I64(1 << 60),
            Value::F64((1u64 << 60) as f64),
            Value::I64(i64::MIN),
            Value::I64(i64::MAX),
            Value::F64(-2.5),
        ];
        let events = ranks
            .iter()
            .enumerate()
            .map(|(i, r)| {
                CommittedEvent::new(i as u64 + 1, None, task(i, "eng", r.clone(), "2026-08-20"))
            })
            .collect();
        engine
            .apply_server_batch(&ServerBatch {
                events,
                rejected: vec![],
                head_seq: ranks.len() as u64,
            })
            .unwrap();
        engine.flush_l0().unwrap();
        let view = engine.view();
        let ids = |f: FilterExpr| -> Vec<String> {
            let res = view
                .query(
                    &QuerySpec::new(MODEL)
                        .with_filter(f)
                        .with_sort(vec![SortField::asc("rank")]),
                    None,
                )
                .unwrap();
            res.hits.into_iter().map(|h| h.id).collect()
        };
        assert_eq!(
            ids(FilterExpr::eq("rank", Value::F64(5.0))),
            ["task-0000", "task-0001"]
        );
        assert_eq!(
            ids(FilterExpr::eq("rank", Value::I64(0))),
            ["task-0002", "task-0003"]
        );
        assert_eq!(
            ids(FilterExpr::eq("rank", Value::F64(0.0))),
            ["task-0002", "task-0003"]
        );
        assert_eq!(
            ids(FilterExpr::eq("rank", Value::I64(1 << 60))),
            ["task-0006", "task-0007"]
        );
        assert_eq!(
            ids(FilterExpr::eq("rank", Value::I64(9_007_199_254_740_992))),
            ["task-0005"]
        );
        assert_eq!(
            ids(FilterExpr::Range {
                field: "rank".into(),
                gt: Some(Value::F64(9_007_199_254_740_992.0)),
                gte: None,
                lt: None,
                lte: Some(Value::I64(1 << 60)),
            }),
            ["task-0004", "task-0006", "task-0007"]
        );
        assert_eq!(
            ids(FilterExpr::Range {
                field: "rank".into(),
                gt: None,
                gte: Some(Value::I64(i64::MIN)),
                lt: Some(Value::F64(0.0)),
                lte: None,
            }),
            ["task-0008", "task-0010"]
        );
        let all = view
            .query(
                &QuerySpec::new(MODEL)
                    .with_sort(vec![SortField::desc("rank")])
                    .with_limit(3),
                None,
            )
            .unwrap();
        let top: Vec<&str> = all.hits.iter().map(|h| h.id.as_str()).collect();
        assert_eq!(top, ["task-0009", "task-0006", "task-0007"]);
    }

    /// Rewrite a v5 segment as a v4 one: no key Bloom filter and no `__ord:`
    /// postings (exactly what pre-v5 builders wrote).
    fn downgrade_to_v4(bytes: &[u8]) -> Vec<u8> {
        let store = MemoryObjectStore::new();
        store.put("s", bytes.to_vec()).unwrap();
        let footer = SegmentReader::read_footer(&store, "s").unwrap();
        let mut out = BinWriter::new();
        out.write_raw(SEGMENT_MAGIC);
        let mut data_blocks = footer.data_blocks.clone();
        for b in &mut data_blocks {
            // Re-encode rows without the v6 document id.
            let rows = SegmentReader::read_data_block(&store, "s", b, footer.version).unwrap();
            let mut w = BinWriter::new();
            w.write_u32(rows.len() as u32);
            for (k, v) in &rows {
                k.encode(&mut w);
                v.encode(&mut w);
            }
            let raw = w.into_bytes();
            b.offset = out.len() as u64;
            b.len = raw.len() as u32;
            b.crc32 = crc32fast::hash(&raw);
            b.compressed = false;
            out.write_raw(&raw);
        }
        let mut postings = Vec::new();
        for p in &footer.posting_blocks {
            for (pk, keys) in SegmentReader::read_posting_block(&store, "s", p).unwrap() {
                if !pk.index_name.starts_with(ORDERED_INDEX_PREFIX) {
                    postings.push((pk, keys));
                }
            }
        }
        let mut posting_blocks = Vec::new();
        if !postings.is_empty() {
            let mut w = BinWriter::new();
            w.write_u32(postings.len() as u32);
            for (pk, keys) in &postings {
                w.write_str(&pk.model);
                w.write_str(&pk.index_name);
                w.write_str(&pk.key_value);
                w.write_u32(keys.len() as u32);
                for k in keys {
                    k.encode(&mut w);
                }
            }
            let raw = w.into_bytes();
            posting_blocks.push(crate::segment::PostingBlockEntry {
                min_key: postings.first().unwrap().0.clone(),
                max_key: postings.last().unwrap().0.clone(),
                offset: out.len() as u64,
                len: raw.len() as u32,
                crc32: crc32fast::hash(&raw),
                compressed: false,
            });
            out.write_raw(&raw);
        }
        let legacy = SegmentFooter {
            version: 4,
            data_blocks,
            posting_blocks,
            key_bloom: None,
            cache: Default::default(),
            ..footer
        };
        let fb = legacy.encode();
        let off = out.len() as u64;
        out.write_raw(&fb);
        out.write_u64(off);
        out.write_u32(fb.len() as u32);
        out.write_u32(crc32fast::hash(&fb));
        out.write_u32(4);
        out.write_u32(legacy.schema_version);
        out.write_raw(SEGMENT_MAGIC);
        out.into_bytes()
    }

    #[test]
    fn v4_segments_query_exactly_alongside_v5_segments() {
        let engine = engine_with_segments(300, 3);
        let mut blobs: Vec<Vec<u8>> = engine
            .manifest()
            .segments
            .iter()
            .map(|s| engine.objects().get(&s.id).unwrap())
            .collect();
        blobs[0] = downgrade_to_v4(&blobs[0]);
        blobs[2] = downgrade_to_v4(&blobs[2]);

        // Hot rows (partial patches) move a v4 row across the ordered index.
        let hot_key = RowKey::new(MODEL, "task-0010");
        let mut hot = RowState {
            updated_seq: 1_000,
            ..Default::default()
        };
        hot.fields.insert(
            "rank".into(),
            crate::value::FieldEntry {
                seq: 1_000,
                value: crate::value::FieldValue::Scalar(Value::I64(10_000)),
            },
        );
        let mixed = SegmentSnapshot::new(
            schema(),
            blobs.clone(),
            vec![(hot_key.clone(), hot.clone())],
        )
        .unwrap();
        let view = mixed.view();
        let footers: Vec<u32> = mixed
            .manifest()
            .segments
            .iter()
            .map(|s| {
                SegmentReader::read_footer(mixed.objects(), &s.id)
                    .unwrap()
                    .version
            })
            .collect();
        assert_eq!(footers, [4, SEGMENT_VERSION, 4]);

        let reference = SegmentSnapshot::new(
            schema(),
            engine
                .manifest()
                .segments
                .iter()
                .map(|s| engine.objects().get(&s.id).unwrap())
                .collect(),
            vec![(hot_key, hot)],
        )
        .unwrap();
        let specs = [
            QuerySpec::new(MODEL)
                .with_sort(vec![SortField::desc("rank")])
                .with_limit(3),
            QuerySpec::new(MODEL)
                .with_filter(FilterExpr::Range {
                    field: "rank".into(),
                    gt: Some(Value::I64(5)),
                    gte: None,
                    lt: None,
                    lte: Some(Value::F64(15.0)),
                })
                .with_sort(vec![SortField::asc("rank")]),
            QuerySpec::new(MODEL)
                .with_filter(FilterExpr::prefix("status", "do"))
                .with_limit(4),
            QuerySpec::new(MODEL).with_filter(FilterExpr::eq("rank", Value::I64(0))),
            QuerySpec::new(MODEL).with_filter(FilterExpr::text(Some("title".into()), "task 7")),
        ];
        for spec in &specs {
            check_query(&view, spec).unwrap();
            let a = view.query(spec, None).unwrap();
            let b = reference.view().query(spec, None).unwrap();
            assert_eq!(a, b, "{spec:?}");
        }
        let top = view.query(&specs[0], None).unwrap();
        assert_eq!(top.hits[0].id, "task-0010");
        // Older segments are point-read without a Bloom filter but still found.
        assert!(view.get(MODEL, "task-0001").unwrap().is_some());
        assert!(view.get(MODEL, "task-9999").unwrap().is_none());
    }

    #[test]
    fn segment_footer_bloom_skips_data_blocks_and_round_trips() {
        let engine = engine_with_segments(400, 1);
        let seg = &engine.manifest().segments[0];
        let footer = SegmentReader::read_footer(engine.objects(), &seg.id).unwrap();
        assert_eq!(footer.version, SEGMENT_VERSION);
        let bloom = footer
            .key_bloom
            .as_ref()
            .expect("v5 footer carries a key bloom");
        assert_eq!(bloom.num_blocks(), (400 * 40usize).div_ceil(256));
        for i in 0..400 {
            assert!(footer.may_contain_key(&RowKey::new(MODEL, format!("task-{i:04}"))));
        }
        let fp = (0..20_000)
            .filter(|i| footer.may_contain_key(&RowKey::new(MODEL, format!("task-{i:04}x"))))
            .count();
        assert!(fp < 20, "false positives {fp}");
        assert!(!footer.may_contain_key(&RowKey::new("Zzz", "1")));
        assert_eq!(SegmentFooter::decode(&footer.encode()).unwrap(), footer);
        // Corrupt bloom bytes inside an otherwise valid footer are rejected.
        let mut bytes = footer.encode();
        let n = bytes.len();
        bytes.truncate(n - 3);
        assert!(SegmentFooter::decode(&bytes).is_err());
        // JSON (TS parity surface) keeps the filter and stays decodable.
        let json = serde_json::to_string(&footer).unwrap();
        let back: SegmentFooter = serde_json::from_str(&json).unwrap();
        assert_eq!(back, footer);
    }

    #[test]
    fn order_first_finishes_tie_groups_and_handles_nulls_and_cursors() {
        let mut engine =
            SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();
        // Many ties on `team`, some nulls, ties broken by `rank` then `_id`.
        let mut seq = 0;
        let mut events = Vec::new();
        for i in 0..40usize {
            seq += 1;
            let mut op = task(
                i,
                ["a", "b"][i % 2],
                Value::I64((i % 5) as i64),
                "2026-08-20",
            );
            if i.is_multiple_of(7) {
                if let MutationOp::Put { fields, .. } = &mut op {
                    fields.remove("team");
                }
            }
            events.push(CommittedEvent::new(seq, None, op));
        }
        engine
            .apply_server_batch(&ServerBatch {
                events,
                rejected: vec![],
                head_seq: seq,
            })
            .unwrap();
        engine.flush_l0().unwrap();
        // Shadow some rows in the memtable and the optimistic overlay.
        let mut patch = BTreeMap::new();
        patch.insert("team".into(), Value::String("a".into()));
        seq += 1;
        engine
            .apply_server_batch(&ServerBatch {
                events: vec![CommittedEvent::new(
                    seq,
                    None,
                    MutationOp::Patch {
                        model: MODEL.into(),
                        id: "task-0001".into(),
                        fields: patch,
                        sync_groups: None,
                    },
                )],
                rejected: vec![],
                head_seq: seq,
            })
            .unwrap();
        engine
            .apply_local(
                "del",
                MutationOp::Delete {
                    model: MODEL.into(),
                    id: "task-0002".into(),
                    sync_groups: None,
                },
            )
            .unwrap();
        let view = engine.view();
        for sort in [
            vec![SortField::asc("team"), SortField::desc("rank")],
            vec![SortField::desc("team"), SortField::asc("rank")],
            vec![SortField::desc("team")],
        ] {
            for limit in [1, 3, 7, 30, 60] {
                let spec = QuerySpec::new(MODEL)
                    .with_sort(sort.clone())
                    .with_limit(limit);
                check_query(&view, &spec).unwrap();
            }
        }
        // Pages crossing into the null tail fall back to a full sort.
        let spec = QuerySpec::new(MODEL)
            .with_sort(vec![SortField::asc("team")])
            .with_limit(37);
        let act = view.explain(&spec, None, true).unwrap().actual.unwrap();
        assert!(act.order_first_fallback);
        // NULLS FIRST cannot use the ordered index.
        let nulls_first = QuerySpec::new(MODEL)
            .with_sort(vec![SortField {
                field: "team".into(),
                direction: SortDirection::Asc,
                nulls: NullsOrder::First,
            }])
            .with_limit(3);
        let report = view.explain(&nulls_first, None, false).unwrap();
        assert!(report
            .format_text()
            .contains("OrderFirst rejected(nulls-first-unindexed)"));
        check_query(&view, &nulls_first).unwrap();
    }

    // ---- cost-based OrderFirst vs CandidateFirstTopK ---------------------------

    /// `total` tasks: the first `rare` (by id) are on team `rare`, the rest on
    /// `eng`, with ranks shuffled so rank order is unrelated to id order. Rows
    /// are spread over two flushed segments, the memtable, and the optimistic
    /// overlay (which moves one `eng` row onto `rare` and deletes another).
    fn engine_with_rare_team(total: usize, rare: usize) -> Engine {
        engine_with_ranks(total, rare, |i| Value::I64(((i * 37) % total) as i64))
    }

    /// [`engine_with_rare_team`] with task `i` ranked `rank(i)`.
    fn engine_with_ranks(total: usize, rare: usize, rank: impl Fn(usize) -> Value) -> Engine {
        let mut engine =
            SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();
        let put = |i: usize| {
            let team = if i < rare { "rare" } else { "eng" };
            let mut op = task(i, team, rank(i), "2026-08-20");
            if let MutationOp::Put { fields, .. } = &mut op {
                fields.insert("done".into(), Value::Bool(i.is_multiple_of(3)));
            }
            op
        };
        let mut seq = 0;
        let chunks = [0..total * 2 / 5, total * 2 / 5..total * 4 / 5, total * 4 / 5..total];
        for (n, chunk) in chunks.into_iter().enumerate() {
            let events = chunk
                .map(|i| {
                    seq += 1;
                    CommittedEvent::new(seq, None, put(i))
                })
                .collect();
            engine
                .apply_server_batch(&ServerBatch {
                    events,
                    rejected: vec![],
                    head_seq: seq,
                })
                .unwrap();
            if n < 2 {
                engine.flush_l0().unwrap();
            }
        }
        let mut patch = BTreeMap::new();
        patch.insert("team".into(), Value::String("rare".into()));
        engine
            .apply_local(
                "move",
                MutationOp::Patch {
                    model: MODEL.into(),
                    id: format!("task-{:04}", total - 1),
                    fields: patch,
                    sync_groups: None,
                },
            )
            .unwrap();
        engine
            .apply_local(
                "del",
                MutationOp::Delete {
                    model: MODEL.into(),
                    id: format!("task-{:04}", total - 2),
                    sync_groups: None,
                },
            )
            .unwrap();
        engine
    }

    fn team_spec(team: &str, limit: usize) -> QuerySpec {
        QuerySpec::new(MODEL)
            .with_filter(FilterExpr::eq("team", Value::String(team.into())))
            .with_sort(vec![SortField::asc("rank")])
            .with_limit(limit)
    }

    #[test]
    fn order_first_cost_rule_formula() {
        let index = CandidateStrategy::IndexAccess {
            probe: Box::new(crate::query::planner::IndexProbe {
                index_name: "team".into(),
                kind: crate::query::planner::ProbeKind::AnyKey(vec!["x".into()]),
                verify: FilterExpr::All,
            }),
            residual: None,
        };
        let facts = |c: Option<usize>, m: Option<usize>| PlanFacts {
            model_rows: m,
            estimated_candidates: c,
        };
        // No facts / unfiltered scan / empty model: rule does not apply.
        assert_eq!(order_first_is_cheaper(&index, &PlanFacts::default(), 6), None);
        assert_eq!(order_first_is_cheaper(&index, &facts(None, Some(500)), 6), None);
        assert_eq!(order_first_is_cheaper(&index, &facts(Some(5), None), 6), None);
        assert_eq!(order_first_is_cheaper(&index, &facts(Some(5), Some(0)), 6), None);
        let scan = CandidateStrategy::ModelScan { residual: None };
        assert_eq!(order_first_is_cheaper(&scan, &facts(Some(5), Some(500)), 6), None);
        // c <= 2k always prefers the heap.
        assert_eq!(order_first_is_cheaper(&index, &facts(Some(12), Some(13)), 6), Some(false));
        assert_eq!(order_first_is_cheaper(&index, &facts(Some(13), Some(13)), 6), Some(true));
        // c * c < k * m (k = 6, m = 500 -> k * m = 3000; 54^2 = 2916, 55^2 = 3025).
        assert_eq!(order_first_is_cheaper(&index, &facts(Some(54), Some(500)), 6), Some(false));
        assert_eq!(order_first_is_cheaper(&index, &facts(Some(55), Some(500)), 6), Some(true));
        assert_eq!(order_first_is_cheaper(&index, &facts(Some(400), Some(500)), 6), Some(true));
        // u128 arithmetic: no overflow at usize::MAX.
        assert_eq!(
            order_first_is_cheaper(&index, &facts(Some(usize::MAX), Some(usize::MAX)), 6),
            Some(true)
        );
        assert_eq!(
            order_first_is_cheaper(&index, &facts(Some(usize::MAX / 4), Some(usize::MAX)), usize::MAX / 2),
            Some(false)
        );
    }

    #[test]
    fn selective_index_filter_picks_candidate_first_top_k() {
        let engine = engine_with_rare_team(500, 4);
        let view = engine.view();
        let limits = QueryLimits::default();
        let spec = team_spec("rare", 10);

        // Facts come from footers, memtable/overlay counts and posting lists:
        // 400 segment rows + 100 memtable rows + 2 optimistic overlay rows
        // (the patched row and the tombstone are both counted).
        assert_eq!(view.estimate_model_rows(MODEL), 500 + 2);
        let plan = plan_query(&spec, view.schema(), &limits, false);
        assert!(matches!(plan.selection, SelectionStrategy::OrderFirst { .. }));
        // 4 committed rare rows + the overlay row moved onto `rare`.
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(5)
        );
        let costed = plan_query_with_facts(
            &spec,
            view.schema(),
            &limits,
            false,
            &PlanFacts {
                model_rows: Some(500),
                estimated_candidates: Some(5),
            },
        );
        assert_eq!(costed.selection, SelectionStrategy::CandidateFirstTopK { k: 11 });

        let report = view.explain(&spec, None, true).unwrap();
        assert_eq!(
            report.selected_plan,
            "IndexAccess(team keys=1) -> CandidateFirstTopK(k=11)"
        );
        let text = report.format_text();
        assert!(
            text.contains("OrderFirst not-selected(selective-candidates-cheaper)"),
            "{text}"
        );
        assert!(text.contains("FullSort not-selected(top-k-heap-cheaper)"), "{text}");
        let act = report.actual.unwrap();
        assert_eq!(act.rows_returned, 5);
        assert_eq!(act.posting_blocks_read, 0, "{act:?}");
        check_query(&view, &spec).unwrap();
        let ids: Vec<String> = view.query(&spec, None).unwrap().hits.into_iter().map(|h| h.id).collect();
        assert_eq!(ids.len(), 5);
        assert!(ids.contains(&"task-0499".to_string()));

        // A staged conjunction is costed by its smallest stage.
        let staged = QuerySpec::new(MODEL)
            .with_filter(FilterExpr::and(vec![
                FilterExpr::eq("team", Value::String("rare".into())),
                FilterExpr::eq("done", Value::Bool(false)),
            ]))
            .with_sort(vec![SortField::asc("rank")])
            .with_limit(2);
        let plan = plan_query(&staged, view.schema(), &limits, false);
        assert!(matches!(plan.candidates, CandidateStrategy::StagedConjunction { .. }));
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(5)
        );
        let report = view.explain(&staged, None, false).unwrap();
        assert!(report.selected_plan.ends_with("CandidateFirstTopK(k=3)"), "{}", report.selected_plan);
        check_query(&view, &staged).unwrap();

        // Named fork overlays (cloned from the optimistic one, which they
        // replace in their view) are counted too.
        let mut engine = engine;
        engine.create_overlay("fork", true).unwrap();
        let mut op = task(9000, "rare", Value::I64(-1), "2026-08-20");
        if let MutationOp::Put { id, .. } = &mut op {
            *id = "fork-1".into();
        }
        engine.apply_local_to_overlay("fork", "fork-1", op).unwrap();
        let forked = engine.overlay_view("fork").unwrap();
        assert_eq!(forked.estimate_model_rows(MODEL), 500 + 3);
        let plan = plan_query(&spec, forked.schema(), &limits, false);
        assert_eq!(
            forked.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(6)
        );
        let report = forked.explain(&spec, None, false).unwrap();
        assert!(report.selected_plan.ends_with("CandidateFirstTopK(k=11)"));
        let res = forked.query(&spec, None).unwrap();
        assert_eq!(res.hits[0].id, "fork-1");
        assert_eq!(res.hits.len(), 6);
        check_query(&forked, &spec).unwrap();
    }

    #[test]
    fn broad_index_filter_keeps_order_first() {
        let engine = engine_with_rare_team(500, 400);
        let view = engine.view();
        let spec = team_spec("rare", 5);
        let plan = plan_query(&spec, view.schema(), &QueryLimits::default(), false);
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(401)
        );
        let report = view.explain(&spec, None, true).unwrap();
        assert_eq!(
            report.selected_plan,
            "IndexAccess(team keys=1) -> OrderFirst(rank Asc)"
        );
        let text = report.format_text();
        assert!(
            text.contains("CandidateFirstTopK not-selected(order-first-cheaper)"),
            "{text}"
        );
        assert!(
            text.contains("FullSort not-selected(order-first-early-termination)"),
            "{text}"
        );
        let act = report.actual.unwrap();
        assert!(!act.order_first_fallback);
        assert!(act.candidates_examined < 50, "{act:?}");
        check_query(&view, &spec).unwrap();

        // Just across the c * c < k * m boundary (k = 6, m = 502 -> 3012):
        // 54 candidates (2916) pick the heap, 55 (3025) keep OrderFirst.
        for (rare, want_top_k) in [(53, true), (54, false)] {
            let engine = engine_with_rare_team(500, rare);
            let view = engine.view();
            let report = view.explain(&spec, None, false).unwrap();
            assert_eq!(
                report.selected_plan.ends_with("CandidateFirstTopK(k=6)"),
                want_top_k,
                "rare={rare}: {}",
                report.selected_plan
            );
            check_query(&view, &spec).unwrap();
        }

        // Unfiltered and non-index-driven queries never consult facts.
        for spec in [
            QuerySpec::new(MODEL)
                .with_sort(vec![SortField::asc("rank")])
                .with_limit(5),
            QuerySpec::new(MODEL)
                .with_filter(FilterExpr::eq("weight", Value::I64(1)))
                .with_sort(vec![SortField::asc("rank")])
                .with_limit(5),
        ] {
            let text = view.explain(&spec, None, false).unwrap().format_text();
            assert!(text.contains("OrderFirst(rank Asc)"), "{text}");
            assert!(
                text.contains("CandidateFirstTopK not-selected(order-first-early-termination)"),
                "{text}"
            );
            check_query(&view, &spec).unwrap();
        }
    }

    // ---- cost model: IndexUnion and `__ord:` range / prefix / point probes ----

    fn rank_range(lo: i64, hi: i64) -> FilterExpr {
        FilterExpr::Range {
            field: "rank".into(),
            gt: None,
            gte: Some(Value::I64(lo)),
            lt: None,
            lte: Some(Value::I64(hi)),
        }
    }

    fn ranked(filter: FilterExpr, limit: usize) -> QuerySpec {
        QuerySpec::new(MODEL)
            .with_filter(filter)
            .with_sort(vec![SortField::asc("rank")])
            .with_limit(limit)
    }

    /// The plan `view` would get from unbounded candidate estimation (the
    /// rule as stated, without the `stop_at` shortcut).
    fn unbounded_plan<O: ObjectStore>(
        view: &ReadView<'_, O>,
        spec: &QuerySpec,
    ) -> crate::query::planner::PhysicalPlan {
        let limits = QueryLimits::default();
        let plan = plan_query(spec, view.schema(), &limits, false);
        if !matches!(plan.selection, SelectionStrategy::OrderFirst { .. })
            || matches!(plan.candidates, CandidateStrategy::ModelScan { residual: None })
        {
            return plan;
        }
        let Some(c) = view.estimate_candidate_count(MODEL, &plan.candidates).unwrap() else {
            return plan;
        };
        let facts = PlanFacts {
            model_rows: Some(view.estimate_model_rows(MODEL)),
            estimated_candidates: Some(c),
        };
        plan_query_with_facts(spec, view.schema(), &limits, false, &facts)
    }

    /// Dry explain of `spec` equals the unbounded-estimate plan exactly, the
    /// results match the oracle (under every strategy) and the unbounded
    /// plan's own execution. Returns the dry explain text.
    fn assert_bounded_matches_unbounded<O: ObjectStore>(
        view: &ReadView<'_, O>,
        spec: &QuerySpec,
    ) -> String {
        let want = unbounded_plan(view, spec);
        let report = view.explain(spec, None, false).unwrap();
        assert_eq!(report.selected_plan, describe_physical_plan(&want), "{spec:?}");
        assert_eq!(report.operators, want.operators, "{spec:?}");
        assert_eq!(report.normalized_plan, want.normalized_description);
        let got = view.query(spec, None).unwrap();
        let (unbounded, _) = execute_query_planned(view, spec, &want, None).unwrap();
        assert_eq!(got, unbounded, "{spec:?}");
        check_query(view, spec).unwrap();
        report.format_text()
    }

    #[test]
    fn order_first_stop_at_is_the_exact_rule_threshold() {
        let scan = CandidateStrategy::IndexAccess {
            probe: Box::new(crate::query::planner::IndexProbe {
                index_name: "team".into(),
                kind: crate::query::planner::ProbeKind::AnyKey(vec!["x".into()]),
                verify: FilterExpr::All,
            }),
            residual: None,
        };
        let cheaper = |c: usize, m: usize, k: usize| {
            order_first_is_cheaper(
                &scan,
                &PlanFacts {
                    model_rows: Some(m),
                    estimated_candidates: Some(c),
                },
                k,
            )
        };
        for k in 1..40 {
            for m in 1..400 {
                let stop = order_first_stop_at(k, m);
                assert_eq!(cheaper(stop, m, k), Some(true), "k={k} m={m} stop={stop}");
                assert_eq!(cheaper(stop - 1, m, k), Some(false), "k={k} m={m} stop={stop}");
                assert_eq!(cheaper(stop + 17, m, k), Some(true));
            }
        }
        // k = 6, m = 502: 2k + 1 = 13, ceil(sqrt(3012)) = 55.
        assert_eq!(order_first_stop_at(6, 502), 55);
        assert_eq!(order_first_stop_at(6, 1), 13);
        // u128 arithmetic: no overflow, clamped to usize::MAX.
        assert_eq!(order_first_stop_at(usize::MAX, usize::MAX), usize::MAX);
        let big = order_first_stop_at(1 << 20, usize::MAX);
        assert_eq!(cheaper(big, usize::MAX, 1 << 20), Some(true));
        assert_eq!(cheaper(big - 1, usize::MAX, 1 << 20), Some(false));
    }

    #[test]
    fn range_and_prefix_probes_are_costed_on_v5_segments() {
        let engine = engine_with_rare_team(500, 4);
        let view = engine.view();
        let limits = QueryLimits::default();
        assert_eq!(view.estimate_model_rows(MODEL), 502);

        // 20 ranks in [100, 119] (ranks are a permutation of 0..500).
        let selective = ranked(rank_range(100, 119), 5);
        let plan = plan_query(&selective, view.schema(), &limits, false);
        assert!(matches!(plan.selection, SelectionStrategy::OrderFirst { .. }));
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(20)
        );
        let text = assert_bounded_matches_unbounded(&view, &selective);
        assert!(text.contains("IndexAccess(__ord:rank range="), "{text}");
        assert!(text.contains("CandidateFirstTopK(k=6)"), "{text}");
        assert!(text.contains("OrderFirst not-selected(selective-candidates-cheaper)"), "{text}");

        // 400 ranks: bounded at the k = 6, m = 502 threshold of 55.
        let broad = ranked(rank_range(0, 399), 5);
        let plan = plan_query(&broad, view.schema(), &limits, false);
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(400)
        );
        assert_eq!(
            view.estimate_candidate_count_bounded(MODEL, &plan.candidates, Some(55))
                .unwrap(),
            Some(55)
        );
        let text = assert_bounded_matches_unbounded(&view, &broad);
        assert!(text.contains("-> OrderFirst(rank Asc)"), "{text}");
        assert!(text.contains("CandidateFirstTopK not-selected(order-first-cheaper)"), "{text}");

        // Exactly at the threshold: 54 candidates pick the heap, 55 OrderFirst.
        for (hi, top_k) in [(153, true), (154, false)] {
            let text = assert_bounded_matches_unbounded(&view, &ranked(rank_range(100, hi), 5));
            assert_eq!(text.contains("CandidateFirstTopK(k=6)"), top_k, "{text}");
        }

        // Prefix over `__ord:team`: 4 committed + 1 overlay row on `rare`.
        let rare = ranked(FilterExpr::prefix("team", "ra"), 5);
        let plan = plan_query(&rare, view.schema(), &limits, false);
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(5)
        );
        let text = assert_bounded_matches_unbounded(&view, &rare);
        assert!(text.contains("IndexAccess(__ord:team range="), "{text}");
        assert!(text.contains("CandidateFirstTopK(k=6)"), "{text}");
        let eng = ranked(FilterExpr::prefix("team", "en"), 5);
        let text = assert_bounded_matches_unbounded(&view, &eng);
        assert!(text.contains("CandidateFirstTopK not-selected(order-first-cheaper)"), "{text}");

        // Named overlays add their own postings.
        let mut engine = engine;
        engine.create_overlay("fork", true).unwrap();
        let mut op = task(9000, "rare", Value::I64(110), "2026-08-20");
        if let MutationOp::Put { id, .. } = &mut op {
            *id = "fork-1".into();
        }
        engine.apply_local_to_overlay("fork", "fork-1", op).unwrap();
        let forked = engine.overlay_view("fork").unwrap();
        let plan = plan_query(&selective, forked.schema(), &limits, false);
        assert_eq!(
            forked.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(21)
        );
        let plan = plan_query(&rare, forked.schema(), &limits, false);
        assert_eq!(
            forked.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(6)
        );
        assert_bounded_matches_unbounded(&forked, &selective);
        assert_bounded_matches_unbounded(&forked, &rare);
    }

    #[test]
    fn exact_numeric_point_probes_are_costed() {
        const BIG: i64 = 1 << 53;
        // 10 rows at -0.0 / 0, ~300 at 2^53 (as I64 and F64), the rest distinct.
        let engine = engine_with_ranks(500, 4, |i| match i % 10 {
            _ if i % 50 == 0 => {
                if i % 100 == 0 {
                    Value::F64(-0.0)
                } else {
                    Value::I64(0)
                }
            }
            1..=3 => Value::I64(BIG),
            4..=6 => Value::F64(BIG as f64),
            _ => Value::I64(1_000 + i as i64),
        });
        let view = engine.view();
        let limits = QueryLimits::default();
        let by_status = |filter: FilterExpr| {
            QuerySpec::new(MODEL)
                .with_filter(filter)
                .with_sort(vec![SortField::asc("status")])
                .with_limit(5)
        };
        let zero = by_status(FilterExpr::eq("rank", Value::F64(-0.0)));
        let plan = plan_query(&zero, view.schema(), &limits, false);
        assert!(matches!(plan.selection, SelectionStrategy::OrderFirst { .. }));
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(10)
        );
        let text = assert_bounded_matches_unbounded(&view, &zero);
        assert!(text.contains("IndexAccess(__ord:rank range="), "{text}");
        assert!(text.contains("CandidateFirstTopK(k=6)"), "{text}");
        assert_eq!(view.query(&zero, None).unwrap().hits.len(), 5);

        for value in [Value::F64(BIG as f64), Value::I64(BIG), Value::F64(2f64.powi(60))] {
            let spec = by_status(FilterExpr::eq("rank", value.clone()));
            let text = assert_bounded_matches_unbounded(&view, &spec);
            if matches!(value, Value::F64(f) if f > BIG as f64) {
                // No row has 2^60: an empty point is the cheapest heap.
                assert!(text.contains("CandidateFirstTopK(k=6)"), "{text}");
                assert!(view.query(&spec, None).unwrap().hits.is_empty());
            } else {
                assert!(text.contains("-> OrderFirst(status Asc)"), "{text}");
                assert!(
                    text.contains("CandidateFirstTopK not-selected(order-first-cheaper)"),
                    "{text}"
                );
            }
        }
    }

    #[test]
    fn index_union_is_costed_by_summed_branches() {
        let engine = engine_with_rare_team(500, 4);
        let view = engine.view();
        let limits = QueryLimits::default();

        // 5 `rare` + 5 ranks in [100, 104] = 10 <= 2k.
        let selective = ranked(
            FilterExpr::or(vec![
                FilterExpr::eq("team", Value::String("rare".into())),
                rank_range(100, 104),
            ]),
            5,
        );
        let plan = plan_query(&selective, view.schema(), &limits, false);
        assert!(matches!(plan.candidates, CandidateStrategy::IndexUnion { .. }));
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(10)
        );
        let text = assert_bounded_matches_unbounded(&view, &selective);
        assert!(text.contains("IndexUnion(branches=[team, __ord:rank])"), "{text}");
        assert!(text.contains("CandidateFirstTopK(k=6)"), "{text}");
        assert!(text.contains("OrderFirst not-selected(selective-candidates-cheaper)"), "{text}");

        // `status = todo` alone holds ~250 rows: OrderFirst.
        let broad = ranked(
            FilterExpr::or(vec![
                FilterExpr::eq("team", Value::String("rare".into())),
                FilterExpr::eq("status", Value::String("todo".into())),
            ]),
            5,
        );
        let plan = plan_query(&broad, view.schema(), &limits, false);
        let full = view
            .estimate_candidate_count(MODEL, &plan.candidates)
            .unwrap()
            .unwrap();
        assert!(full > 250, "{full}");
        assert_eq!(
            view.estimate_candidate_count_bounded(MODEL, &plan.candidates, Some(55))
                .unwrap(),
            Some(full)
        );
        // A stop after the first branch skips the rest.
        assert_eq!(
            view.estimate_candidate_count_bounded(MODEL, &plan.candidates, Some(3))
                .unwrap(),
            Some(5)
        );
        let text = assert_bounded_matches_unbounded(&view, &broad);
        assert!(text.contains("-> OrderFirst(rank Asc)"), "{text}");
        assert!(text.contains("CandidateFirstTopK not-selected(order-first-cheaper)"), "{text}");

        // Range-heavy union: the broad range branch is bounded.
        let ranges = ranked(
            FilterExpr::or(vec![rank_range(0, 299), rank_range(400, 499)]),
            5,
        );
        let plan = plan_query(&ranges, view.schema(), &limits, false);
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(400)
        );
        assert_eq!(
            view.estimate_candidate_count_bounded(MODEL, &plan.candidates, Some(55))
                .unwrap(),
            Some(55)
        );
        let text = assert_bounded_matches_unbounded(&view, &ranges);
        assert!(text.contains("CandidateFirstTopK not-selected(order-first-cheaper)"), "{text}");
    }

    #[test]
    fn staged_conjunction_uses_a_selective_range_stage() {
        let engine = engine_with_rare_team(500, 4);
        let view = engine.view();
        let limits = QueryLimits::default();
        // `team = eng` (~496) AND 10 ranks: the range stage bounds the estimate.
        let spec = ranked(
            FilterExpr::and(vec![
                FilterExpr::eq("team", Value::String("eng".into())),
                rank_range(200, 209),
            ]),
            5,
        );
        let plan = plan_query(&spec, view.schema(), &limits, false);
        assert!(matches!(plan.candidates, CandidateStrategy::StagedConjunction { .. }));
        assert_eq!(
            view.estimate_candidate_count(MODEL, &plan.candidates).unwrap(),
            Some(10)
        );
        let text = assert_bounded_matches_unbounded(&view, &spec);
        assert!(text.contains("StagedConjunction(stages=[team, __ord:rank])"), "{text}");
        assert!(text.contains("-> CandidateFirstTopK(k=6)"), "{text}");
        assert!(text.contains("OrderFirst not-selected(selective-candidates-cheaper)"), "{text}");
        // Both stages broad: OrderFirst.
        let broad = ranked(
            FilterExpr::and(vec![
                FilterExpr::eq("team", Value::String("eng".into())),
                rank_range(0, 449),
            ]),
            5,
        );
        let text = assert_bounded_matches_unbounded(&view, &broad);
        assert!(text.contains("CandidateFirstTopK not-selected(order-first-cheaper)"), "{text}");
    }

    /// Object store that logs every range read.
    struct LoggingStore<'a> {
        inner: &'a MemoryObjectStore,
        reads: std::sync::Mutex<Vec<(String, u64)>>,
    }

    impl ObjectStore for LoggingStore<'_> {
        fn put(&self, key: &str, data: Vec<u8>) -> crate::error::Result<()> {
            self.inner.put(key, data)
        }
        fn get(&self, key: &str) -> crate::error::Result<Vec<u8>> {
            self.inner.get(key)
        }
        fn get_range(&self, key: &str, offset: u64, len: usize) -> crate::error::Result<Vec<u8>> {
            self.reads.lock().unwrap().push((key.to_string(), offset));
            self.inner.get_range(key, offset, len)
        }
        fn len(&self, key: &str) -> crate::error::Result<u64> {
            self.inner.len(key)
        }
        fn delete(&self, key: &str) -> crate::error::Result<()> {
            self.inner.delete(key)
        }
        fn list_prefix(&self, prefix: &str) -> crate::error::Result<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
    }

    impl LoggingStore<'_> {
        /// Range reads so far that hit a segment data block.
        fn data_block_reads(&self, manifest: &crate::manifest::Manifest) -> usize {
            let data: BTreeSet<(String, u64)> = manifest
                .segments
                .iter()
                .flat_map(|s| {
                    let footer = SegmentReader::read_footer(self.inner, &s.id).unwrap();
                    footer
                        .data_blocks
                        .iter()
                        .map(|b| (s.id.clone(), b.offset))
                        .collect::<Vec<_>>()
                })
                .collect();
            self.reads
                .lock()
                .unwrap()
                .iter()
                .filter(|r| data.contains(r))
                .count()
        }
    }

    #[test]
    fn pre_v5_segments_disable_ord_estimates_without_reading_data_blocks() {
        let engine = engine_with_rare_team(500, 4);
        let blobs: Vec<Vec<u8>> = engine
            .manifest()
            .segments
            .iter()
            .map(|s| engine.objects().get(&s.id).unwrap())
            .collect();
        let mut mixed_blobs = blobs.clone();
        mixed_blobs[1] = downgrade_to_v4(&mixed_blobs[1]);
        let hot: Vec<(RowKey, RowState)> = engine
            .view()
            .scan_model(MODEL, None)
            .unwrap()
            .into_iter()
            .filter(|(k, _)| k.id.as_str() >= "task-0400")
            .collect();
        let v5 = SegmentSnapshot::new(schema(), blobs, hot.clone()).unwrap();
        let mixed = SegmentSnapshot::new(schema(), mixed_blobs, hot.clone()).unwrap();

        let selective_range = ranked(rank_range(100, 119), 5);
        let union_with_range = ranked(
            FilterExpr::or(vec![
                FilterExpr::eq("team", Value::String("rare".into())),
                rank_range(100, 104),
            ]),
            5,
        );
        let staged = ranked(
            FilterExpr::and(vec![
                FilterExpr::eq("team", Value::String("rare".into())),
                rank_range(0, 449),
            ]),
            5,
        );

        let mut memtable = crate::layer::MemLayer::new();
        for (k, r) in &hot {
            memtable.upsert(k.clone(), r.clone(), v5.view().schema());
        }
        let no_footers = BTreeMap::new();
        let schema = schema();
        for (snapshot, has_estimates) in [(&v5, true), (&mixed, false)] {
            let store = LoggingStore {
                inner: snapshot.objects(),
                reads: Default::default(),
            };
            let view = ReadView::new(
                &schema,
                &store,
                snapshot.manifest(),
                &no_footers,
                &memtable,
                Vec::new(),
            );
            let limits = QueryLimits::default();
            for spec in [&selective_range, &union_with_range] {
                let plan = plan_query(spec, view.schema(), &limits, false);
                let estimate = view.estimate_candidate_count(MODEL, &plan.candidates).unwrap();
                assert_eq!(estimate.is_some(), has_estimates, "{spec:?}");
                let text = view.explain(spec, None, false).unwrap().format_text();
                if has_estimates {
                    assert!(text.contains("CandidateFirstTopK(k=6)"), "{text}");
                } else {
                    assert!(text.contains("-> OrderFirst(rank Asc)"), "{text}");
                    assert!(
                        text.contains(
                            "CandidateFirstTopK not-selected(order-first-early-termination)"
                        ),
                        "{text}"
                    );
                }
            }
            // A conjunction still costs its estimable stage (`team`).
            let text = view.explain(&staged, None, false).unwrap().format_text();
            assert!(text.contains("CandidateFirstTopK(k=6)"), "{text}");
            // Planning (dry explain) never read a data block.
            assert_eq!(store.data_block_reads(snapshot.manifest()), 0);
            // Execution does (sanity check of the logging store).
            for spec in [&selective_range, &union_with_range, &staged] {
                assert_eq!(
                    view.query(spec, None).unwrap(),
                    v5.view().query(spec, None).unwrap(),
                    "{spec:?}"
                );
                check_query(&view, spec).unwrap();
            }
            assert!(store.data_block_reads(snapshot.manifest()) > 0);
        }
    }

    #[test]
    fn bounded_range_estimate_stops_reading_posting_blocks() {
        // Two wide segments only (no hot rows), so one `__ord:rank` range
        // spans many posting blocks.
        let engine = engine_with_rare_team(6000, 4);
        let blobs: Vec<Vec<u8>> = engine
            .manifest()
            .segments
            .iter()
            .map(|s| engine.objects().get(&s.id).unwrap())
            .collect();
        let snapshot = SegmentSnapshot::new(schema(), blobs, Vec::new()).unwrap();
        let view = snapshot.view();
        let limits = QueryLimits::default();
        let spec = ranked(rank_range(0, 5999), 5);
        let plan = plan_query(&spec, view.schema(), &limits, false);
        let m = view.estimate_model_rows(MODEL);
        assert_eq!(m, 4800);
        let stop_at = order_first_stop_at(6, m);
        assert_eq!(stop_at, 170);

        let before = view.counters();
        let full = view.estimate_candidate_count(MODEL, &plan.candidates).unwrap();
        let full_reads = view.counters().since(&before).posting_blocks_read;
        let before = view.counters();
        let bounded = view
            .estimate_candidate_count_bounded(MODEL, &plan.candidates, Some(stop_at))
            .unwrap();
        let bounded_reads = view.counters().since(&before).posting_blocks_read;
        assert_eq!(full, Some(4800));
        assert_eq!(bounded, Some(stop_at));
        assert!(full_reads > 4, "{full_reads}");
        assert!(
            bounded_reads * 4 < full_reads,
            "bounded={bounded_reads} full={full_reads}"
        );

        // Planning through the bound picks the same plan and results.
        let text = assert_bounded_matches_unbounded(&view, &spec);
        assert!(text.contains("CandidateFirstTopK not-selected(order-first-cheaper)"), "{text}");
        let narrow = ranked(rank_range(1000, 1099), 5);
        let text = assert_bounded_matches_unbounded(&view, &narrow);
        assert!(text.contains("OrderFirst not-selected(selective-candidates-cheaper)"), "{text}");
    }
}
