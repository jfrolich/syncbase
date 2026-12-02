//! Index bytes the engine writes per flushed row (RFC 0003 Phase 2).
//!
//! ```text
//! cargo run --release -p syncbase-core --example index_write_cost
//! ```
//!
//! Loads 20k generated issues (title and description full text over a Zipf
//! `s = 1.07` vocabulary of 50k words, indexed `teamId` and `status`, a team
//! sync group) through `commit_authoritative`, flushing every 200 rows, then
//! runs 20k edits (half change `status`, half only `votes`, which is not
//! indexed) with the same flush cadence. Prints the bytes put under `index/`
//! (L0 files and merge outputs) next to the row segment bytes.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use syncbase_core::{
    FieldSchema, FieldType, IndexSchema, LoadStrategy, MemoryObjectStore, MemoryWalStore,
    ModelSchema, MutationOp, ObjectStore, Result, SchemaDescriptor, SyncbaseEngine, Value,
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
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Counts bytes put per object-key class.
struct Counting {
    inner: MemoryObjectStore,
    index_bytes: AtomicU64,
    index_puts: AtomicU64,
    segment_bytes: AtomicU64,
}

impl ObjectStore for Counting {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        if key.starts_with("index/") {
            self.index_bytes.fetch_add(data.len() as u64, Relaxed);
            self.index_puts.fetch_add(1, Relaxed);
        } else {
            self.segment_bytes.fetch_add(data.len() as u64, Relaxed);
        }
        self.inner.put(key, data)
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len)
    }
    fn len(&self, key: &str) -> Result<u64> {
        self.inner.len(key)
    }
    fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list_prefix(prefix)
    }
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
        load_strategy: LoadStrategy::Partial,
        fields: vec![
            f("title", FieldType::String, false, true),
            f("description", FieldType::String, false, true),
            f("teamId", FieldType::String, true, false),
            f("status", FieldType::String, true, false),
            f("votes", FieldType::Number, false, false),
        ],
        indexes: vec![IndexSchema {
            name: "team_status".into(),
            fields: vec!["teamId".into(), "status".into()],
        }],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

fn main() {
    let mut rng = Rng(0x5b1d_0002);
    let mut seen = HashSet::new();
    let mut vocab = Vec::new();
    while vocab.len() < 50_000 {
        let len = 2 + (vocab.len() as f64 + 1.0).log2() as usize / 2 + rng.below(4) as usize;
        let w: String = (0..len)
            .map(|_| (b'a' + rng.below(26) as u8) as char)
            .collect();
        if seen.insert(w.clone()) {
            vocab.push(w);
        }
    }
    let weights: Vec<f64> = (1..=vocab.len())
        .map(|r| 1.0 / (r as f64).powf(1.07))
        .collect();
    let total: f64 = weights.iter().sum();
    let mut acc = 0.0;
    let cdf: Vec<f64> = weights
        .iter()
        .map(|w| {
            acc += w / total;
            acc
        })
        .collect();
    let text = |rng: &mut Rng, n: u64| -> String {
        (0..n)
            .map(|_| {
                vocab[cdf
                    .partition_point(|&c| c < rng.unit())
                    .min(vocab.len() - 1)]
                .as_str()
            })
            .collect::<Vec<_>>()
            .join(" ")
    };

    let objects = Counting {
        inner: MemoryObjectStore::new(),
        index_bytes: AtomicU64::new(0),
        index_puts: AtomicU64::new(0),
        segment_bytes: AtomicU64::new(0),
    };
    let mut e = SyncbaseEngine::open(schema(), objects, MemoryWalStore::new()).unwrap();
    let rows = 20_000u64;
    let statuses = ["todo", "doing", "done", "canceled"];
    let start = Instant::now();
    let mut tokens = 0u64;
    for i in 0..rows {
        let title_len = 4 + rng.below(7);
        let desc_len = 20 + rng.below(101);
        tokens += title_len + desc_len;
        let team = format!("team-{}", rng.below(20));
        let fields: BTreeMap<String, Value> = [
            (
                "title".to_string(),
                Value::String(text(&mut rng, title_len)),
            ),
            (
                "description".to_string(),
                Value::String(text(&mut rng, desc_len)),
            ),
            ("teamId".to_string(), Value::String(team.clone())),
            (
                "status".to_string(),
                Value::String(statuses[rng.below(4) as usize].into()),
            ),
            ("votes".to_string(), Value::I64(0)),
        ]
        .into();
        e.commit_authoritative(
            None,
            MutationOp::Put {
                model: "Issue".into(),
                id: format!("issue-{i:06}"),
                fields,
                sync_groups: vec![format!("team:{team}")],
            },
        )
        .unwrap();
        if i % 200 == 199 {
            e.flush_l0().unwrap();
        }
    }
    let load = start.elapsed();
    let (ib, ip, sb) = (
        e.objects().index_bytes.load(Relaxed),
        e.objects().index_puts.load(Relaxed),
        e.objects().segment_bytes.load(Relaxed),
    );
    println!("load: {rows} rows, {tokens} tokens, {:.2?}", load);
    println!(
        "  index bytes written: {ib} ({:.0} per row, {:.2} per token), {ip} puts; segment bytes: {sb} ({:.0} per row)",
        ib as f64 / rows as f64,
        ib as f64 / tokens as f64,
        sb as f64 / rows as f64
    );
    let live: u64 = e.manifest().index.files().map(|f| f.byte_size).sum();
    println!(
        "  live index bytes: {live} in {} files",
        e.manifest().index.files().count()
    );

    for (what, indexed) in [
        ("status edits (indexed)", true),
        ("votes edits (unindexed)", false),
    ] {
        let (ib0, sb0) = (
            e.objects().index_bytes.load(Relaxed),
            e.objects().segment_bytes.load(Relaxed),
        );
        let start = Instant::now();
        let edits = 10_000u64;
        for j in 0..edits {
            let id = format!("issue-{:06}", rng.below(rows));
            let fields: BTreeMap<String, Value> = if indexed {
                [(
                    "status".to_string(),
                    Value::String(statuses[rng.below(4) as usize].into()),
                )]
                .into()
            } else {
                [("votes".to_string(), Value::I64(j as i64))].into()
            };
            e.commit_authoritative(
                None,
                MutationOp::Patch {
                    model: "Issue".into(),
                    id,
                    fields,
                    sync_groups: None,
                },
            )
            .unwrap();
            if j % 200 == 199 {
                e.flush_l0().unwrap();
            }
        }
        let ib = e.objects().index_bytes.load(Relaxed) - ib0;
        let sb = e.objects().segment_bytes.load(Relaxed) - sb0;
        println!(
            "{what}: {edits} edits, {:.2?}; index bytes {ib} ({:.0} per edit), segment bytes {sb} ({:.0} per edit)",
            start.elapsed(),
            ib as f64 / edits as f64,
            sb as f64 / edits as f64
        );
    }
    let deleted: u64 = e.index_deleted().values().map(|s| s.len()).sum();
    println!(
        "final: {} index runs (tier, docs, dead) {:?}, {deleted} deleted ids",
        e.manifest().index.runs.len(),
        e.manifest()
            .index
            .runs
            .iter()
            .map(|r| (r.tier, r.docs, r.dead))
            .collect::<Vec<_>>()
    );
}
