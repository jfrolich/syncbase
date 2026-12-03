//! Read cost of the index executor (RFC 0003 Phase 3) on the query classes
//! of `benchmarks/search` (Phase 0), over an engine on an in-memory store.
//!
//! ```text
//! cargo run --release -p syncbase-core --example index_query_cost [rows]
//! ```
//!
//! Loads `rows` (default 100k) issues shaped like
//! `benchmarks/search/src/generator.ts`: title 5-12 words, description
//! 30-200 words, both Zipf `s = 1.07` over 50k words, 20 teams (team `i`
//! weighted `1 / (i + 2)`) with sync group `team:<teamId>`, and a skewed
//! status, through `commit_authoritative`, flushing every 200 rows. The
//! engine has no background row compaction, so the store is measured twice:
//! as loaded (one L0 segment per flush, index files merged size-tiered) and
//! after `compact_all`.
//!
//! For each query class it drives `IndexExecution::step` over
//! `ObjectStore::get_range` and prints rounds, objects, requests and bytes,
//! cold (empty `FooterCache`) and warm (the footer cache of the cold run plus
//! a block cache holding every range read before, so nothing reaches the
//! store), and the CPU time spent inside `step` (median of 5 warm runs).
//! This is the engine over memory, not the server path of Phase 0.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use syncbase_core::{
    BlockRequest, FieldSchema, FieldType, FilterExpr, FooterCache, IndexExecution, LoadStrategy,
    MemoryObjectStore, MemoryWalStore, ModelSchema, MutationOp, ObjectStore, QueryLimits,
    QuerySpec, SchemaDescriptor, SortField, Step, SyncFilter, SyncbaseEngine, TailView, Value,
};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn int(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo + 1)
    }
}

const VOCAB: usize = 50_000;
const TEAMS: usize = 20;
const STATUSES: [&str; 6] = [
    "backlog",
    "todo",
    "in_progress",
    "in_review",
    "done",
    "canceled",
];
const STATUS_W: [f64; 6] = [0.15, 0.2, 0.1, 0.05, 0.45, 0.05];

fn word(rank: usize) -> String {
    // Distinct lowercase pseudo-words, shorter for frequent ranks.
    const S: [&str; 20] = [
        "ba", "ce", "di", "fo", "gu", "ha", "je", "ki", "lo", "mu", "na", "pe", "ri", "so", "tu",
        "va", "we", "zi", "bro", "sta",
    ];
    let mut n = rank;
    let mut out = String::new();
    loop {
        out.push_str(S[n % 20]);
        n /= 20;
        if n == 0 {
            break;
        }
    }
    out.push(['x', 'q', 'y'][rank % 3]);
    out
}

fn schema() -> SchemaDescriptor {
    let f = |name: &str, field_type, indexed, full_text| FieldSchema {
        name: name.into(),
        field_type,
        indexed,
        lazy: false,
        crdt_codec: None,
        full_text,
    };
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Issue".into(),
        load_strategy: LoadStrategy::Instant,
        fields: vec![
            f("title", FieldType::String, false, true),
            f("description", FieldType::String, false, true),
            f("teamId", FieldType::String, true, false),
            f("status", FieldType::String, true, false),
        ],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

fn team_id(i: usize) -> String {
    format!("team-{i:02}")
}

#[derive(Default, Clone)]
struct Run {
    rounds: u32,
    objects: u64,
    requests: u64,
    bytes: u64,
    footer_bytes: u64,
    store_bytes: u64,
    cpu: Duration,
    hits: usize,
    total: Option<usize>,
}

type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

fn run(
    e: &Engine,
    spec: &QuerySpec,
    sf: &SyncFilter,
    cache: &FooterCache,
    blocks: &mut BTreeMap<BlockRequest, Vec<u8>>,
) -> (Run, FooterCache) {
    let view = e.tail_view(TailView::Confirmed).unwrap();
    let tail = syncbase_core::query::index_exec::view_exec::tail(&view, &spec.model).unwrap();
    let mut cpu = Duration::ZERO;
    let t = Instant::now();
    let mut exec = IndexExecution::query(
        e.schema(),
        e.manifest(),
        spec.clone(),
        Some(sf.clone()),
        tail,
        &QueryLimits::default(),
        cache,
    )
    .unwrap();
    cpu += t.elapsed();
    let mut supplied = Vec::new();
    let mut store_bytes = 0;
    loop {
        let t = Instant::now();
        let step = exec.step(std::mem::take(&mut supplied)).unwrap();
        cpu += t.elapsed();
        match step {
            Step::Done(out) => {
                let res = out.into_query().unwrap();
                let io = exec.io();
                return (
                    Run {
                        rounds: io.rounds,
                        objects: io.objects,
                        requests: io.requests,
                        bytes: io.bytes,
                        footer_bytes: io.index_footer_bytes + io.segment_footer_bytes,
                        store_bytes,
                        cpu,
                        hits: res.hits.len(),
                        total: res.total,
                    },
                    exec.footer_cache().clone(),
                );
            }
            Step::Need(reqs) => {
                for r in reqs {
                    let bytes = match blocks.get(&r) {
                        Some(b) => b.clone(),
                        None => {
                            let b = e
                                .objects()
                                .get_range(&r.key, r.offset, r.len as usize)
                                .unwrap();
                            store_bytes += r.len;
                            blocks.insert(r.clone(), b.clone());
                            b
                        }
                    };
                    supplied.push((r, bytes));
                }
            }
        }
    }
}

fn mb(b: u64) -> String {
    if b >= 1 << 20 {
        format!("{:.2} MB", b as f64 / (1u64 << 20) as f64)
    } else {
        format!("{:.1} KB", b as f64 / 1024.0)
    }
}

fn main() {
    let rows: usize = std::env::args()
        .nth(1)
        .and_then(|a| a.parse().ok())
        .unwrap_or(100_000);
    let mut rng = Rng(0x5eed_0003);
    let words: Vec<String> = (0..VOCAB).map(word).collect();
    let mut cdf = Vec::with_capacity(VOCAB);
    let mut acc = 0.0;
    for r in 0..VOCAB {
        acc += 1.0 / ((r + 1) as f64).powf(1.07);
        cdf.push(acc);
    }
    for c in &mut cdf {
        *c /= acc;
    }
    let team_w: Vec<f64> = (0..TEAMS).map(|i| 1.0 / (i as f64 + 2.0)).collect();
    let tw: f64 = team_w.iter().sum();
    let pick = |w: &[f64], total: f64, u: f64| {
        let mut a = 0.0;
        for (i, x) in w.iter().enumerate() {
            a += x / total;
            if u < a {
                return i;
            }
        }
        w.len() - 1
    };

    let mut df = vec![0u32; VOCAB];
    let mut df_team = vec![vec![0u32; VOCAB]; TEAMS];
    let mut team_rows = [0usize; TEAMS];
    let mut seen = vec![usize::MAX; VOCAB];
    let mut e: Engine =
        SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let start = Instant::now();
    for i in 0..rows {
        let team = pick(&team_w, tw, rng.unit());
        let status = STATUSES[pick(&STATUS_W, 1.0, rng.unit())];
        let tl = rng.int(5, 12);
        let title: Vec<&str> = (0..tl)
            .map(|_| words[cdf.partition_point(|&c| c < rng.unit()).min(VOCAB - 1)].as_str())
            .collect();
        let dl = rng.int(30, 200);
        let mut desc = Vec::with_capacity(dl as usize);
        for _ in 0..dl {
            let r = cdf.partition_point(|&c| c < rng.unit()).min(VOCAB - 1);
            if seen[r] != i {
                seen[r] = i;
                df[r] += 1;
                df_team[team][r] += 1;
            }
            desc.push(words[r].as_str());
        }
        team_rows[team] += 1;
        let fields: BTreeMap<String, Value> = [
            ("title".to_string(), Value::String(title.join(" "))),
            ("description".to_string(), Value::String(desc.join(" "))),
            ("teamId".to_string(), Value::String(team_id(team))),
            ("status".to_string(), Value::String(status.into())),
        ]
        .into();
        e.commit_authoritative(
            None,
            MutationOp::Put {
                model: "Issue".into(),
                id: format!("iss-{i:07}"),
                fields,
                sync_groups: vec![format!("team:{}", team_id(team))],
            },
        )
        .unwrap();
        if i % 200 == 199 {
            e.flush_l0().unwrap();
        }
    }
    e.flush_l0().unwrap();
    println!("load: {rows} rows in {:.1?}", start.elapsed());

    // Query classes of benchmarks/search/src/query-classes.ts.
    let mut order: Vec<usize> = (0..VOCAB).filter(|&r| df[r] > 0).collect();
    order.sort_by(|&a, &b| df[b].cmp(&df[a]).then(a.cmp(&b)));
    let term = |rank: usize| order[rank.min(order.len() - 1)];
    let rare = term(order.len() - 1);
    let common = term(0);
    let filtered = term(500);
    let team = team_id(3);
    let all_groups = SyncFilter {
        sync_groups: (0..TEAMS).map(|i| format!("team:{}", team_id(i))).collect(),
        subscriptions: Default::default(),
    };
    let one_group = SyncFilter {
        sync_groups: [format!("team:{team}")].into(),
        subscriptions: Default::default(),
    };
    let text = |q: String| FilterExpr::text(Some("description".into()), q);
    let ranked = |f: FilterExpr| {
        QuerySpec::new("Issue")
            .with_filter(f)
            .with_sort(vec![SortField::desc("_score")])
            .with_limit(10)
    };
    let and = |ranks: &[usize]| {
        ranks
            .iter()
            .map(|&r| words[term(r)].clone())
            .collect::<Vec<_>>()
            .join(" ")
    };
    let classes: Vec<(&str, String, QuerySpec, &SyncFilter)> = vec![
        (
            "rare_term",
            format!("df {}", df[rare]),
            ranked(text(words[rare].clone())),
            &all_groups,
        ),
        (
            "common_term",
            format!("df {}", df[common]),
            ranked(text(words[common].clone())),
            &all_groups,
        ),
        (
            "common_term_total",
            format!("df {}", df[common]),
            ranked(text(words[common].clone())).with_total(),
            &all_groups,
        ),
        (
            "and2",
            "ranks 50, 500".into(),
            ranked(text(and(&[50, 500]))),
            &all_groups,
        ),
        (
            "and5",
            "ranks 5..250".into(),
            ranked(text(and(&[5, 15, 40, 100, 250]))),
            &all_groups,
        ),
        (
            "or5",
            "ranks 5..250".into(),
            ranked(FilterExpr::or(
                [5, 15, 40, 100, 250]
                    .iter()
                    .map(|&r| text(words[term(r)].clone()))
                    .collect(),
            )),
            &all_groups,
        ),
        (
            "text_team_filter",
            format!("df {} in team", df_team[3][filtered]),
            ranked(FilterExpr::and(vec![
                text(words[filtered].clone()),
                FilterExpr::eq("teamId", Value::String(team.clone())),
            ])),
            &all_groups,
        ),
        (
            "text_one_group",
            format!("df {} in group", df_team[3][filtered]),
            ranked(text(words[filtered].clone())),
            &one_group,
        ),
        (
            "eq_team",
            format!("{} rows", team_rows[3]),
            QuerySpec::new("Issue")
                .with_filter(FilterExpr::eq("teamId", Value::String(team.clone())))
                .with_limit(50),
            &all_groups,
        ),
    ];

    for phase in ["as loaded", "after compact_all"] {
        if phase == "after compact_all" {
            let t = Instant::now();
            e.compact_all(0, None).unwrap();
            println!("\ncompact_all: {:.1?}", t.elapsed());
        }
        let keys = e.objects().list_prefix("").unwrap();
        let store: u64 = keys.iter().map(|k| e.objects().len(k).unwrap()).sum();
        let index: u64 = e.manifest().index.files().map(|f| f.byte_size).sum();
        println!(
            "\n## {rows} rows, {phase}: {} objects, {} ({} segments, {} index runs, {} index files of {})",
            keys.len(),
            mb(store),
            e.manifest().segments.len(),
            e.manifest().index.runs.len(),
            e.manifest().index.files().count(),
            mb(index)
        );
        println!(
            "| class | matches | cold rounds | cold objects | cold requests | cold bytes (of which footers) | warm rounds | warm requests | warm bytes | warm store bytes | warm CPU (step) |"
        );
        println!("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |");
        for (id, what, spec, sf) in &classes {
            let mut blocks = BTreeMap::new();
            let (cold, cache) = run(&e, spec, sf, &FooterCache::default(), &mut blocks);
            let mut warm_runs: Vec<Run> = (0..5)
                .map(|_| run(&e, spec, sf, &cache, &mut blocks).0)
                .collect();
            warm_runs.sort_by_key(|r| r.cpu);
            let warm = warm_runs[2].clone();
            println!(
                "| {id} | {what}{} | {} | {} | {} | {} ({}) | {} | {} | {} | {} | {:.2} ms |",
                cold.total
                    .map(|t| format!(", total {t}"))
                    .unwrap_or_default(),
                cold.rounds,
                cold.objects,
                cold.requests,
                mb(cold.bytes),
                mb(cold.footer_bytes),
                warm.rounds,
                warm.requests,
                mb(warm.bytes),
                mb(warm.store_bytes),
                warm.cpu.as_secs_f64() * 1000.0,
            );
            assert_eq!(cold.hits, warm.hits);
            let _ = cold.store_bytes;
        }
    }
}
