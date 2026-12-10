#![no_main]

use std::collections::{BTreeMap, BTreeSet};

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use syncbase_core::{
    FieldSchema, FieldType, IndexSchema, LoadStrategy, MemoryObjectStore,
    MemoryWalStore, ModelSchema, MutationOp, NullsOrder, QuerySpec, SchemaDescriptor,
    SortDirection, SortField, SyncFilter, SyncbaseEngine, Value,
};
use syncbase_core::query::FilterExpr;

#[derive(Arbitrary, Debug)]
enum FuzzOp {
    Put { id: u8, team: u8, votes: i8, title_word: u8, group: u8 },
    Delete { id: u8 },
    Flush,
    Compact,
}

#[derive(Arbitrary, Debug)]
enum FuzzFilter {
    All,
    EqTeam(u8),
    EqVotes(i8),
    RangeVotes(Option<i8>, Option<i8>),
    Text(u8),
    And(Box<FuzzFilter>, Box<FuzzFilter>),
    Or(Box<FuzzFilter>, Box<FuzzFilter>),
    Not(Box<FuzzFilter>),
}

#[derive(Arbitrary, Debug)]
struct FuzzInput {
    ops: Vec<FuzzOp>,
    filter: FuzzFilter,
    sort_desc: bool,
    limit: u8,
    group_mask: u8,
}

const TEAMS: [&str; 3] = ["eng", "ops", "design"];
const WORDS: [&str; 4] = ["alpha", "beta", "gamma", "delta"];
const GROUPS: [&str; 3] = ["g:0", "g:1", "g:2"];

fn schema() -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Task".into(),
        load_strategy: LoadStrategy::Instant,
        fields: vec![
            FieldSchema {
                name: "title".into(),
                field_type: FieldType::String,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: true,
            },
            FieldSchema {
                name: "team".into(),
                field_type: FieldType::String,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
            FieldSchema {
                name: "votes".into(),
                field_type: FieldType::Number,
                indexed: true,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
        ],
        indexes: vec![IndexSchema {
            name: "team_votes".into(),
            fields: vec!["team".into(), "votes".into()],
        }],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

fn to_filter(f: &FuzzFilter, depth: usize) -> FilterExpr {
    if depth >= 5 {
        return FilterExpr::All;
    }
    match f {
        FuzzFilter::All => FilterExpr::All,
        FuzzFilter::EqTeam(t) => FilterExpr::Eq {
            field: "team".into(),
            value: Value::String(TEAMS[(*t as usize) % TEAMS.len()].into()),
        },
        FuzzFilter::EqVotes(v) => FilterExpr::Eq {
            field: "votes".into(),
            value: Value::I64(i64::from(*v % 5)),
        },
        FuzzFilter::RangeVotes(lo, hi) => {
            let (gte, lte) = match (lo, hi) {
                (None, None) => (Some(Value::I64(0)), None),
                (a, b) => (
                    a.map(|v| Value::I64(i64::from(v % 5))),
                    b.map(|v| Value::I64(i64::from(v % 5))),
                ),
            };
            FilterExpr::Range {
                field: "votes".into(),
                gt: None,
                gte,
                lt: None,
                lte,
            }
        }
        FuzzFilter::Text(w) => FilterExpr::Text {
            field: Some("title".into()),
            query: WORDS[(*w as usize) % WORDS.len()].into(),
            prefix: false,
        },
        FuzzFilter::And(a, b) => FilterExpr::And {
            clauses: vec![to_filter(a, depth + 1), to_filter(b, depth + 1)],
        },
        FuzzFilter::Or(a, b) => FilterExpr::Or {
            clauses: vec![to_filter(a, depth + 1), to_filter(b, depth + 1)],
        },
        FuzzFilter::Not(c) => FilterExpr::Not {
            clause: Box::new(to_filter(c, depth + 1)),
        },
    }
}

fuzz_target!(|input: FuzzInput| {
    let mut engine = SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())
        .expect("open engine");
    // Differential reference engine that never flushes or compacts (pure memtable).
    let mut reference =
        SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())
            .expect("open ref");

    for op in input.ops.iter().take(24) {
        match op {
            FuzzOp::Put { id, team, votes, title_word, group } => {
                let row_id = format!("r{}", id % 8);
                let mut fields = BTreeMap::new();
                fields.insert(
                    "title".into(),
                    Value::String(WORDS[(*title_word as usize) % WORDS.len()].into()),
                );
                fields.insert(
                    "team".into(),
                    Value::String(TEAMS[(*team as usize) % TEAMS.len()].into()),
                );
                fields.insert("votes".into(), Value::I64(i64::from(*votes % 5)));
                let mut groups = vec![GROUPS[(*group as usize) % GROUPS.len()].to_string()];
                if group & 4 != 0 {
                    groups.push(GROUPS[((*group as usize) + 1) % GROUPS.len()].to_string());
                }
                let m = MutationOp::Put {
                    model: "Task".into(),
                    id: row_id,
                    fields,
                    sync_groups: groups,
                };
                engine.commit_authoritative(None, m.clone()).unwrap();
                reference.commit_authoritative(None, m).unwrap();
            }
            FuzzOp::Delete { id } => {
                let m = MutationOp::Delete {
                    model: "Task".into(),
                    id: format!("r{}", id % 8),
                    sync_groups: None,
                };
                engine.commit_authoritative(None, m.clone()).unwrap();
                reference.commit_authoritative(None, m).unwrap();
            }
            FuzzOp::Flush => {
                let _ = engine.flush_l0();
            }
            FuzzOp::Compact => {
                let _ = engine.compact_all(0, None);
            }
        }
    }

    let filter = to_filter(&input.filter, 0);
    let mut allowed = BTreeSet::new();
    for (bit, g) in GROUPS.iter().enumerate() {
        if (input.group_mask & (1 << bit)) != 0 {
            allowed.insert((*g).to_string());
        }
    }
    let sync_filter = if allowed.is_empty() {
        None
    } else {
        Some(SyncFilter {
            sync_groups: allowed,
            subscriptions: BTreeSet::new(),
        })
    };

    let spec = QuerySpec {
        model: "Task".into(),
        filter: Some(filter.clone()),
        sort: vec![SortField {
            field: "votes".into(),
            direction: if input.sort_desc {
                SortDirection::Desc
            } else {
                SortDirection::Asc
            },
            nulls: NullsOrder::Last,
        }],
        limit: Some(usize::from((input.limit % 12) + 1)),
        offset: Some(0),
        after: None,
        select: None,
        include_total: true,
        aggregate: None,
    };

    let got = engine
        .view()
        .query(&spec, sync_filter.as_ref())
        .expect("engine query");
    let expected = reference
        .view()
        .query(&spec, sync_filter.as_ref())
        .expect("reference query");

    let got_ids: Vec<_> = got.hits.iter().map(|h| &h.id).collect();
    let exp_ids: Vec<_> = expected.hits.iter().map(|h| &h.id).collect();
    assert_eq!(got_ids, exp_ids, "flushed/compacted index diverged from memtable reference");
    assert_eq!(got.total, expected.total);

    // Metamorphic law: count(all) == count(P) + count(!P).
    let count_of = |f: FilterExpr| -> usize {
        let q = QuerySpec {
            model: "Task".into(),
            filter: Some(f),
            sort: vec![],
            limit: Some(1),
            offset: Some(0),
            after: None,
            select: None,
            include_total: true,
            aggregate: None,
        };
        engine
            .view()
            .count_query(&q, sync_filter.as_ref())
            .expect("metamorphic query")
    };
    let all_n = count_of(FilterExpr::All);
    let pos_n = count_of(filter.clone());
    let neg_n = count_of(FilterExpr::Not {
        clause: Box::new(filter),
    });
    assert_eq!(pos_n + neg_n, all_n, "excluded-middle violation: {pos_n} + {neg_n} != {all_n}");
});
