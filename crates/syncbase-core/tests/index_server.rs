//! RFC 0003 Phase 4a: the server's index write path in Rust, as the
//! TypeScript host drives it through `syncbase-wasm`.
//!
//! - The resumable [`IndexMergeJob`] produces exactly what the synchronous
//!   merge produces (concatenating and interleaving), reading the delete set
//!   from `__del` lists and inputs as chains, with only ranged reads.
//! - A random model of the server write path (consolidations against the
//!   flushed rows, leveled index compaction, whole merges, row compaction
//!   with tombstone pruning, reindex after a schema change) keeps
//!   [`check_index`] green after every step.

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use syncbase_core::index::check::check_index;
use syncbase_core::index::server::{
    apply_update, consolidate, executor_manifest, index_after_job, index_after_reindex,
    job_merge_spec, pick_index_job, rebase_index, resolve_runs, runs_merge_spec,
    schema_fingerprint, ConsolidationRow, IndexCompactionOptions, IndexLevels, IndexRunBuilder,
    ServerIndex,
};
use syncbase_core::index::{
    index_object_key, merge_index_files_to_vec, run_merge_job, DeleteKeep, DeleteSets, IndexBytes,
    IndexFileBuilder, IndexFileMeta, IndexMergeJob, IndexMergeSpec, IndexSource, ListKind,
    MergeFile, MergeOptions, MergeStep, Payload, Posting, RunJob, RunJobKind, DELETE_INDEX,
};
use syncbase_core::mutation::apply_primitive_op;
use syncbase_core::query::index_exec::FooterCache;
use syncbase_core::schema::{FieldSchema, FieldType, IndexSchema, LoadStrategy, ModelSchema};
use syncbase_core::{
    compact_segments, BuiltInCrdtMerger, MemoryObjectStore, MutationOp, ObjectStore, PostingKey,
    RowKey, RowState, SchemaDescriptor, SegmentMeta, SegmentReader, Value,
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
// Merge job against the synchronous merge
// ---------------------------------------------------------------------------

type Lists = BTreeMap<PostingKey, Vec<Posting>>;

fn payload(kind: ListKind, doc: u64) -> Payload {
    match kind {
        ListKind::Plain => Payload::None,
        ListKind::FullText => Payload::FullText {
            tf: 1 + (doc % 7) as u32,
            len_code: (doc % 200) as u8,
        },
        ListKind::DocTable => Payload::Row(format!("row-{doc}")),
    }
}

fn arb_key() -> impl Strategy<Value = PostingKey> {
    (
        prop::sample::select(vec!["Issue", "Team"]),
        prop::sample::select(vec!["__del", "__doc", "__ft:body", "__sg", "teamId"]),
        prop_oneof![Just(String::new()), "[ab]{1,3}"],
    )
        .prop_map(|(m, i, k)| {
            let k = if i == "__del" || i == "__doc" {
                String::new()
            } else {
                k
            };
            PostingKey::index(m, i, k)
        })
}

/// Files oldest first; file `i` holds ids in `[i * 10_000, (i+1) * 10_000)`
/// except `__del` lists, which name older ids.
fn arb_files() -> impl Strategy<Value = Vec<Lists>> {
    prop::collection::vec(
        prop::collection::btree_map(
            arb_key(),
            prop::collection::btree_set(0u64..2_000, 1..200),
            1..8,
        ),
        1..6,
    )
    .prop_map(|files| {
        files
            .into_iter()
            .enumerate()
            .map(|(i, m)| {
                m.into_iter()
                    .map(|(k, docs)| {
                        let kind = ListKind::of(&k.index_name);
                        let ids: Vec<u64> = if k.index_name == DELETE_INDEX {
                            docs.into_iter().map(|d| d * 3).collect()
                        } else {
                            docs.into_iter().map(|d| i as u64 * 10_000 + d).collect()
                        };
                        let ps = ids
                            .into_iter()
                            .map(|d| Posting {
                                doc_id: d,
                                payload: payload(kind, d),
                            })
                            .collect();
                        (k, ps)
                    })
                    .collect()
            })
            .collect()
    })
}

fn build(lists: &Lists, block_size: usize, id: &str) -> (Vec<u8>, IndexFileMeta) {
    let mut b = IndexFileBuilder::new(id).with_block_size(block_size);
    for (k, ps) in lists {
        b.add_list(k, ps.iter().cloned()).unwrap();
    }
    b.finish().unwrap()
}

fn read_all(outputs: &[(Vec<u8>, IndexFileMeta)]) -> Vec<(PostingKey, Vec<Posting>)> {
    outputs
        .iter()
        .flat_map(|(b, _)| IndexBytes::open(b).unwrap().read_all().unwrap())
        .collect()
}

/// Store that records every range read and rejects whole-object reads.
struct RangeOnly {
    inner: MemoryObjectStore,
    reads: std::sync::Mutex<Vec<(String, u64, usize)>>,
}

impl ObjectStore for RangeOnly {
    fn put(&self, key: &str, data: Vec<u8>) -> syncbase_core::Result<()> {
        self.inner.put(key, data)
    }
    fn get(&self, key: &str) -> syncbase_core::Result<Vec<u8>> {
        panic!("whole-object read of {key}")
    }
    fn get_range(&self, key: &str, offset: u64, len: usize) -> syncbase_core::Result<Vec<u8>> {
        let total = self.inner.len(key)?;
        assert!(offset + len as u64 <= total, "range past the end of {key}");
        assert!(len as u64 != total, "range covers all of {key}");
        self.reads
            .lock()
            .unwrap()
            .push((key.to_string(), offset, len));
        self.inner.get_range(key, offset, len)
    }
    fn len(&self, key: &str) -> syncbase_core::Result<u64> {
        self.inner.len(key)
    }
    fn delete(&self, key: &str) -> syncbase_core::Result<()> {
        self.inner.delete(key)
    }
    fn list_prefix(&self, prefix: &str) -> syncbase_core::Result<Vec<String>> {
        self.inner.list_prefix(prefix)
    }
}

proptest! {
    #![proptest_config(cfg(64))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn merge_job_equals_synchronous_merge(
        files in arb_files(),
        block_size in prop::sample::select(vec![1usize, 200, 4096, 32 * 1024]),
        read_ahead in prop::sample::select(vec![1u64, 300, 8192, 256 * 1024]),
        target in prop::sample::select(vec![1u64, 2000, 16 * 1024 * 1024]),
        chain_first in any::<bool>(),
        keep_mode in 0u8..3,
        keep_range in (0u64..6_000, 0u64..6_000),
    ) {
        // `None` keeps every `__del` entry, `Some(empty)` drops them all,
        // otherwise only entries inside one range of `Issue` survive.
        let keep: Option<DeleteKeep> = match keep_mode {
            0 => None,
            1 => Some(DeleteKeep::new()),
            _ => Some([("Issue".to_string(), vec![[keep_range.0.min(keep_range.1), keep_range.0.max(keep_range.1)]])].into()),
        };
        let store = RangeOnly { inner: MemoryObjectStore::new(), reads: Default::default() };
        let mut inputs: Vec<Vec<IndexFileMeta>> = Vec::new();
        let mut all: Vec<IndexFileMeta> = Vec::new();
        for (i, f) in files.iter().enumerate() {
            let (bytes, meta) = build(f, block_size, &format!("in{i}"));
            if i == 0 && chain_first {
                // Input 0 as a chain of disjoint files (an L1 level).
                let src = IndexBytes::open(&bytes).unwrap();
                let opts = MergeOptions { target_file_bytes: 1, block_size, ..MergeOptions::default() };
                let (parts, _) = merge_index_files_to_vec(&[&src as &dyn IndexSource], &DeleteSets::new(), &opts, "c0").unwrap();
                let mut chain = Vec::new();
                for (b, m) in parts {
                    store.put(&index_object_key(&m.id), b).unwrap();
                    chain.push(m.clone());
                    all.push(m);
                }
                inputs.push(chain);
                continue;
            }
            store.put(&index_object_key(&meta.id), bytes).unwrap();
            all.push(meta.clone());
            inputs.push(vec![meta]);
        }
        // Delete set: union of every `__del` list.
        let mut deleted = DeleteSets::new();
        for f in &files {
            for (k, ps) in f {
                if k.index_name == DELETE_INDEX {
                    let s = deleted.entry(k.model.clone()).or_default();
                    for p in ps { s.insert(p.doc_id); }
                }
            }
        }
        let opened: Vec<Vec<u8>> = files.iter().enumerate().map(|(i, f)| build(f, block_size, &format!("x{i}")).0).collect();
        let srcs: Vec<IndexBytes<'_>> = opened.iter().map(|b| IndexBytes::open(b).unwrap()).collect();
        let refs: Vec<&dyn IndexSource> = srcs.iter().map(|s| s as &dyn IndexSource).collect();
        let opts = MergeOptions { target_file_bytes: target as usize, keep_deletes: keep.clone(), ..MergeOptions::default() };
        let (expected, _) = merge_index_files_to_vec(&refs, &deleted, &opts, "e").unwrap();

        let spec = IndexMergeSpec {
            inputs: inputs.iter().map(|c| c.iter().map(MergeFile::of).collect()).collect(),
            delete_sources: all.iter().map(MergeFile::of).collect(),
            models: vec!["Issue".into(), "Team".into()],
            target_file_bytes: target,
            analyzers: BTreeMap::new(),
            keep_deletes: keep.clone(),
            interleave: false,
            read_ahead_bytes: read_ahead,
            id_prefix: "j".into(),
            resume_after_key: None,
            start_output_num: 0,
        };
        let mut job = IndexMergeJob::new(spec.clone(), &FooterCache::default()).unwrap();
        let (outputs, _) = run_merge_job(&mut job, &store).unwrap();
        prop_assert_eq!(read_all(&outputs), read_all(&expected));
        // Pausing after every output file and resuming by max_key yields byte-identical outputs.
        if outputs.len() >= 2 {
            let mut resumed = Vec::new();
            let mut resume_after: Option<PostingKey> = None;
            let mut start_num = 0usize;
            loop {
                let mut s = spec.clone();
                s.resume_after_key = resume_after.clone();
                s.start_output_num = start_num;
                let mut rjob = IndexMergeJob::new(s, &FooterCache::default()).unwrap();
                let mut supplied = Vec::new();
                let mut produced = false;
                let done = loop {
                    match rjob.step(std::mem::take(&mut supplied)).unwrap() {
                        MergeStep::Need(reqs) => {
                            for r in reqs {
                                let bytes = store.get_range(&r.key, r.offset, r.len as usize).unwrap();
                                supplied.push((r, bytes));
                            }
                        }
                        MergeStep::Output(bytes, meta) => {
                            resume_after = Some(meta.max_key.clone());
                            start_num = rjob.cut_count();
                            resumed.push((bytes, *meta));
                            produced = true;
                            break false;
                        }
                        MergeStep::Done(_) => break true,
                    }
                };
                if done && !produced {
                    break;
                }
            }
            prop_assert_eq!(resumed.len(), outputs.len());
            for (a, b) in outputs.iter().zip(resumed.iter()) {
                prop_assert_eq!(&a.1.id, &b.1.id);
                prop_assert_eq!(&a.0, &b.0);
            }
        }
        for w in outputs.windows(2) {
            prop_assert!(w[0].1.max_key < w[1].1.min_key);
        }
        // The kept `__del` entries are exactly the inputs' entries inside the ranges.
        let mut want: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
        for (m, ids) in &deleted {
            for id in ids.iter() {
                let kept = keep.as_ref().is_none_or(|k| k.get(m).is_some_and(|rs| rs.iter().any(|r| r[0] <= id && id <= r[1])));
                if kept { want.entry(m.clone()).or_default().insert(id); }
            }
        }
        let mut got: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
        for (k, ps) in read_all(&outputs) {
            if k.index_name == DELETE_INDEX {
                got.entry(k.model.clone()).or_default().extend(ps.iter().map(|p| p.doc_id));
            }
        }
        prop_assert_eq!(got, want);
    }

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn interleaving_merge_joins_runs(
        runs in prop::collection::vec(
            prop::collection::btree_map(arb_key(), prop::collection::btree_set(0u64..5_000, 1..120), 1..6),
            1..6),
        read_ahead in prop::sample::select(vec![1u64, 4096, 256 * 1024]),
    ) {
        // Make ids disjoint across runs per key: run r keeps ids with d % runs == r.
        let n = runs.len() as u64;
        let mut model: Lists = BTreeMap::new();
        let store = RangeOnly { inner: MemoryObjectStore::new(), reads: Default::default() };
        let mut chains = Vec::new();
        for (r, run) in runs.iter().enumerate() {
            let mut lists = Lists::new();
            for (k, docs) in run {
                if k.index_name == DELETE_INDEX { continue; }
                let kind = ListKind::of(&k.index_name);
                let ps: Vec<Posting> = docs.iter().map(|d| d * n + r as u64).map(|d| Posting { doc_id: d, payload: payload(kind, d) }).collect();
                model.entry(k.clone()).or_default().extend(ps.iter().cloned());
                lists.insert(k.clone(), ps);
            }
            if lists.is_empty() { continue; }
            let (bytes, meta) = build(&lists, 512, &format!("run{r}"));
            store.put(&index_object_key(&meta.id), bytes).unwrap();
            chains.push(vec![meta]);
        }
        prop_assume!(!chains.is_empty());
        for ps in model.values_mut() { ps.sort_by_key(|p| p.doc_id); }
        let schema = SchemaDescriptor::new();
        let spec = runs_merge_spec(&chains, &schema, "m", 4096, Some(read_ahead));
        let mut job = IndexMergeJob::new(spec, &FooterCache::default()).unwrap();
        let (outputs, _) = run_merge_job(&mut job, &store).unwrap();
        prop_assert_eq!(read_all(&outputs), model.into_iter().collect::<Vec<_>>());
    }
}

/// Pinned (fixed in 4a): a list whose postings are all deleted wrote nothing,
/// but with a tiny target the merge still cut a file after it, emitting an
/// index file without postings that the reader rejects.
#[test]
fn merge_never_cuts_an_empty_file() {
    let mut lists = Lists::new();
    lists.insert(
        PostingKey::index("Issue", "teamId", "a"),
        vec![
            Posting {
                doc_id: 1,
                payload: Payload::None,
            },
            Posting {
                doc_id: 2,
                payload: Payload::None,
            },
        ],
    );
    lists.insert(
        PostingKey::index("Issue", "teamId", "b"),
        vec![Posting {
            doc_id: 3,
            payload: Payload::None,
        }],
    );
    let (bytes, _) = build(&lists, 64, "in");
    let src = IndexBytes::open(&bytes).unwrap();
    let mut deleted = DeleteSets::new();
    deleted.entry("Issue".into()).or_default().insert(1);
    deleted.get_mut("Issue").unwrap().insert(2);
    let opts = MergeOptions {
        target_file_bytes: 1,
        block_size: 64,
        ..MergeOptions::default()
    };
    let (out, _) =
        merge_index_files_to_vec(&[&src as &dyn IndexSource], &deleted, &opts, "o").unwrap();
    assert_eq!(out.len(), 1);
    for (b, _) in &out {
        assert!(!IndexBytes::open(b).unwrap().read_all().unwrap().is_empty());
    }
    assert_eq!(
        read_all(&out),
        vec![(
            PostingKey::index("Issue", "teamId", "b"),
            vec![Posting {
                doc_id: 3,
                payload: Payload::None
            }]
        )]
    );
}

#[test]
fn merge_job_rejects_unrequested_and_short_ranges() {
    let mut lists = Lists::new();
    lists.insert(
        PostingKey::index("Issue", "__sg", ""),
        vec![Posting::plain(1), Posting::plain(2)],
    );
    let (bytes, meta) = build(&lists, 4096, "a");
    let file = MergeFile::of(&meta);
    let spec = IndexMergeSpec {
        inputs: vec![vec![file.clone()]],
        delete_sources: vec![file],
        models: vec!["Issue".into()],
        target_file_bytes: 1 << 20,
        analyzers: BTreeMap::new(),
        keep_deletes: None,
        interleave: false,
        read_ahead_bytes: 1 << 20,
        id_prefix: "o".into(),
        resume_after_key: None,
        start_output_num: 0,
    };
    let mut job = IndexMergeJob::new(spec.clone(), &FooterCache::default()).unwrap();
    let MergeStep::Need(reqs) = job.step(vec![]).unwrap() else {
        panic!("expected Need")
    };
    let r = reqs[0].clone();
    let mut bogus = r.clone();
    bogus.offset += 1;
    assert!(job.step(vec![(bogus, vec![0; r.len as usize])]).is_err());
    let mut job = IndexMergeJob::new(spec, &FooterCache::default()).unwrap();
    let MergeStep::Need(reqs) = job.step(vec![]).unwrap() else {
        panic!("expected Need")
    };
    let r = reqs[0].clone();
    let start = r.offset as usize;
    assert!(job
        .step(vec![(
            r.clone(),
            bytes[start..start + r.len as usize - 1].to_vec()
        )])
        .is_err());
    // A failed job stays failed.
    assert!(job.step(vec![]).is_err());
}

// ---------------------------------------------------------------------------
// The server write path
// ---------------------------------------------------------------------------

fn field(name: &str, indexed: bool, full_text: bool) -> FieldSchema {
    FieldSchema {
        name: name.into(),
        field_type: FieldType::String,
        indexed,
        lazy: false,
        crdt_codec: None,
        full_text,
    }
}

fn schema(variant: bool) -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Issue".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![
            field("title", false, true),
            field("team", true, false),
            field("status", variant, false),
            field("notes", false, variant),
        ],
        indexes: vec![IndexSchema {
            name: "team_status".into(),
            fields: vec!["team".into(), "status".into()],
        }],
        allowed_sync_group_prefixes: vec![],
    });
    s.add_model(ModelSchema {
        name: "Team".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![field("name", true, true)],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    });
    s
}

const WORDS: [&str; 6] = ["alpha", "beta", "gamma", "delta", "eps", "zeta"];
const IDS: [&str; 8] = ["a", "b", "c", "d", "e", "f", "g", "h"];

#[derive(Debug, Clone)]
enum Op {
    Put {
        model: bool,
        id: usize,
        title: Vec<usize>,
        team: usize,
        status: usize,
        group: Option<usize>,
    },
    Patch {
        id: usize,
        status: usize,
    },
    Delete {
        model: bool,
        id: usize,
    },
    Consolidate,
    CompactIndex {
        force: bool,
        /// A consolidation lands between the merge and its swap.
        concurrent: bool,
    },
    CompactRows {
        prune: bool,
    },
    ChangeSchema,
}

fn arb_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (any::<bool>(), 0..IDS.len(), prop::collection::vec(0..WORDS.len(), 0..5), 0..3usize, 0..3usize, prop::option::of(0..3usize))
            .prop_map(|(model, id, title, team, status, group)| Op::Put { model, id, title, team, status, group }),
        3 => (0..IDS.len(), 0..3usize).prop_map(|(id, status)| Op::Patch { id, status }),
        2 => (any::<bool>(), 0..IDS.len()).prop_map(|(model, id)| Op::Delete { model, id }),
        4 => Just(Op::Consolidate),
        3 => (any::<bool>(), any::<bool>()).prop_map(|(force, concurrent)| Op::CompactIndex { force, concurrent }),
        1 => any::<bool>().prop_map(|prune| Op::CompactRows { prune }),
        1 => Just(Op::ChangeSchema),
    ]
}

struct Server {
    store: MemoryObjectStore,
    schema: SchemaDescriptor,
    variant: bool,
    version: u32,
    seq: u64,
    hot: BTreeMap<RowKey, RowState>,
    dirty: BTreeSet<RowKey>,
    segments: Vec<SegmentMeta>,
    index: ServerIndex,
    /// The object `index.levels` names.
    levels: Option<IndexLevels>,
    n: u64,
    /// Compaction steps by kind, to check the generator reaches each.
    pub jobs: BTreeMap<RunJobKind, u64>,
}

impl Server {
    fn new() -> Self {
        Self {
            store: MemoryObjectStore::new(),
            schema: schema(false),
            variant: false,
            version: 1,
            seq: 0,
            hot: BTreeMap::new(),
            dirty: BTreeSet::new(),
            segments: Vec::new(),
            index: ServerIndex::default(),
            levels: None,
            n: 0,
            jobs: BTreeMap::new(),
        }
    }

    fn id(&mut self, p: &str) -> String {
        self.n += 1;
        format!("{p}-{}", self.n)
    }

    fn flushed(&self) -> BTreeMap<RowKey, (RowState, Option<u64>)> {
        let mut out: BTreeMap<RowKey, (RowState, Option<u64>)> = BTreeMap::new();
        for s in &self.segments {
            let footer = SegmentReader::read_footer(&self.store, &s.id).unwrap();
            for r in SegmentReader::iter_rows_with_doc_ids(&self.store, s.id.clone(), footer) {
                let (k, v, id) = r.unwrap();
                match out.get_mut(&k) {
                    Some((row, rid)) => {
                        row.merge_from(&v);
                        *rid = (*rid).max(id);
                    }
                    None => {
                        out.insert(k, (v, id));
                    }
                }
            }
        }
        out
    }

    fn apply(&mut self, model: &str, id: &str, op: MutationOp) {
        self.seq += 1;
        let key = RowKey::new(model, id);
        let base = self
            .hot
            .get(&key)
            .cloned()
            .or_else(|| self.flushed().remove(&key).map(|(r, _)| r));
        let mut row = base.unwrap_or_default();
        apply_primitive_op(&mut row, self.seq, &op).unwrap();
        self.hot.insert(key.clone(), row);
        self.dirty.insert(key);
    }

    fn consolidate(&mut self) {
        if self.dirty.is_empty() {
            return;
        }
        let flushed = self.flushed();
        let rows: Vec<ConsolidationRow> = self
            .dirty
            .iter()
            .map(|k| ConsolidationRow {
                key: k.clone(),
                row: self.hot[k].clone(),
                old: flushed.get(k).cloned(),
            })
            .collect();
        let seg_id = self.id("seg-l0");
        let idx_id = self.id("idx-c");
        let fp = schema_fingerprint(&self.schema, self.version);
        let c = consolidate(
            &self.schema,
            &self.index,
            &fp,
            rows,
            &seg_id,
            &idx_id,
            1,
            Some(256),
        )
        .unwrap();
        self.store.put(&seg_id, c.segment).unwrap();
        if let Some(b) = c.index_file {
            self.store.put(&index_object_key(&idx_id), b).unwrap();
        }
        let mut meta = c.segment_meta;
        meta.min_seq = self.seq;
        meta.max_seq = self.seq;
        self.segments.push(meta);
        self.index = apply_update(&self.index, &c.update).unwrap();
        self.dirty.clear();
        self.hot.clear();
    }

    fn compact_index(&mut self, force: bool, concurrent: bool) {
        let opts = IndexCompactionOptions {
            fan_in: 3,
            max_file_bytes: 600,
            force,
        };
        for _ in 0..6 {
            let Some(job) = pick_index_job(&self.index, self.levels.as_ref(), &opts).unwrap()
            else {
                return;
            };
            *self.jobs.entry(job.kind).or_default() += 1;
            let all = resolve_runs(&self.index, self.levels.as_ref()).unwrap();
            let prefix = self.id("idx-m");
            let spec = job_merge_spec(
                &job,
                &all,
                &self.schema,
                &prefix,
                opts.max_file_bytes,
                Some(700),
            );
            let mut mj = IndexMergeJob::new(spec, &FooterCache::default()).unwrap();
            let (outputs, _) = run_merge_job(&mut mj, &self.store).unwrap();
            check_job_deletes(&self.store, &all, &job, &outputs);
            let metas: Vec<IndexFileMeta> = outputs.iter().map(|(_, m)| m.clone()).collect();
            for (b, m) in outputs {
                self.store.put(&index_object_key(&m.id), b).unwrap();
            }
            let base = self.index.clone();
            let layout = index_after_job(&base, self.levels.as_ref(), &job, metas).unwrap();
            if concurrent {
                // Supersedes documents of the inputs; the rebase must carry
                // their count over to the output run.
                self.consolidate();
            }
            let key = layout.levels.as_ref().map(|_| self.id("lv"));
            let next = rebase_index(&base, &self.index, &layout.runs, &job.input_ids(), key, None)
                .unwrap()
                .expect("only consolidations landed");
            for id in job.input_file_ids() {
                self.store.delete(&index_object_key(&id)).unwrap();
            }
            self.index = next;
            self.levels = layout.levels;
            if force {
                return;
            }
        }
    }

    fn compact_rows(&mut self, prune: bool) {
        if self.segments.len() < 2 {
            return;
        }
        let ids: Vec<String> = self.segments.iter().map(|s| s.id.clone()).collect();
        let out = self.id("seg-l1");
        let wm = if prune { self.seq } else { 0 };
        let (bytes, meta) = compact_segments(
            &self.store,
            &ids,
            &self.schema,
            wm,
            &BuiltInCrdtMerger::new(&self.schema),
            &out,
            1,
        )
        .unwrap();
        self.store.put(&out, bytes).unwrap();
        for id in ids {
            self.store.delete(&id).unwrap();
        }
        self.segments = vec![meta];
    }

    fn reindex(&mut self) {
        let base = self.index.clone();
        let mut runs = IndexRunBuilder::new(self.schema.clone(), Some(400));
        let mut chains = Vec::new();
        for (k, (row, id)) in self.flushed() {
            runs.add(&k, &row, id).unwrap();
            if runs.is_full() {
                let rid = self.id("idx-run");
                if let Some((b, m)) = runs.take_run(&rid).unwrap() {
                    self.store.put(&index_object_key(&m.id), b).unwrap();
                    chains.push(vec![m]);
                }
            }
        }
        let rid = self.id("idx-run");
        if let Some((b, m)) = runs.take_run(&rid).unwrap() {
            self.store.put(&index_object_key(&m.id), b).unwrap();
            chains.push(vec![m]);
        }
        let mut outputs = Vec::new();
        if !chains.is_empty() {
            let prefix = self.id("idx-r");
            let spec = runs_merge_spec(&chains, &self.schema, &prefix, 900, Some(512));
            let mut mj = IndexMergeJob::new(spec, &FooterCache::default()).unwrap();
            let (outs, _) = run_merge_job(&mut mj, &self.store).unwrap();
            for (b, m) in outs {
                self.store.put(&index_object_key(&m.id), b).unwrap();
                outputs.push(m);
            }
        }
        for c in &chains {
            for m in c {
                self.store.delete(&index_object_key(&m.id)).unwrap();
            }
        }
        let old: Vec<String> = resolve_runs(&base, self.levels.as_ref())
            .unwrap()
            .iter()
            .flat_map(|r| r.files.iter().map(|f| f.id.clone()))
            .collect();
        let replaced: BTreeSet<String> = base.runs.iter().map(|r| r.id.clone()).collect();
        let layout = index_after_reindex(&base, outputs);
        let fp = schema_fingerprint(&self.schema, self.version);
        let key = layout.levels.as_ref().map(|_| format!("lv-{}", self.n));
        let next = rebase_index(
            &base,
            &self.index,
            &layout.runs,
            &replaced,
            key,
            Some((runs.stats(), runs.next_doc_id(), &fp)),
        )
        .unwrap()
        .unwrap();
        for id in old {
            self.store.delete(&index_object_key(&id)).unwrap();
        }
        self.index = next;
        self.levels = layout.levels;
    }

    fn check(&self) -> Result<(), String> {
        let m = executor_manifest(
            self.segments.clone(),
            &self.index,
            self.levels.as_ref(),
            self.seq,
            self.version,
        )
        .map_err(|e| e.to_string())?;
        let exact = self.index.schema == schema_fingerprint(&self.schema, self.version);
        check_index(&self.store, &m, &self.schema, exact).map(|_| ())
    }
}

fn text(words: &[usize]) -> String {
    words
        .iter()
        .map(|w| WORDS[*w])
        .collect::<Vec<_>>()
        .join(" ")
}

proptest! {
    #![proptest_config(cfg(48))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn server_write_path_keeps_index_invariants(ops in prop::collection::vec(arb_op(), 1..60)) {
        let mut s = Server::new();
        for (step, op) in ops.iter().enumerate() {
            match op.clone() {
                Op::Put { model, id, title, team, status, group } => {
                    let (m, fields): (&str, BTreeMap<String, Value>) = if model {
                        ("Team", [("name".to_string(), Value::String(text(&title)))].into())
                    } else {
                        ("Issue", [
                            ("title".to_string(), Value::String(text(&title))),
                            ("team".to_string(), Value::String(format!("t{team}"))),
                            ("status".to_string(), Value::String(format!("s{status}"))),
                            ("notes".to_string(), Value::String(text(&title[..title.len() / 2]))),
                        ].into())
                    };
                    s.apply(m, IDS[id], MutationOp::Put {
                        model: m.into(), id: IDS[id].into(), fields,
                        sync_groups: group.map(|g| vec![format!("g{g}")]).unwrap_or_default(),
                    });
                }
                Op::Patch { id, status } => {
                    s.apply("Issue", IDS[id], MutationOp::Patch {
                        model: "Issue".into(), id: IDS[id].into(),
                        fields: [("status".to_string(), Value::String(format!("s{status}")))].into(),
                        sync_groups: None,
                    });
                }
                Op::Delete { model, id } => {
                    let m = if model { "Team" } else { "Issue" };
                    s.apply(m, IDS[id], MutationOp::Delete { model: m.into(), id: IDS[id].into(), sync_groups: None });
                }
                Op::Consolidate => s.consolidate(),
                Op::CompactIndex { force, concurrent } => s.compact_index(force, concurrent),
                Op::CompactRows { prune } => s.compact_rows(prune),
                Op::ChangeSchema => {
                    s.consolidate();
                    s.variant = !s.variant;
                    s.schema = schema(s.variant);
                    s.version += 1;
                    // Inexact until the reindex, but structurally sound.
                    if let Err(e) = s.check() { prop_assert!(false, "step {step} before reindex: {e}"); }
                    s.reindex();
                }
            }
            if let Err(e) = s.check() {
                prop_assert!(false, "step {step} ({op:?}): {e}");
            }
        }
        s.consolidate();
        s.compact_index(true, false);
        if let Err(e) = s.check() { prop_assert!(false, "final: {e}"); }
        // Force leaves one run and an empty delete set.
        prop_assert!(s.index.runs.len() <= 1);
        prop_assert!(s.index.runs.iter().all(|r| r.deletes == 0 && r.dead == 0));
    }
}

/// The delete rule of one job, checked against its inputs: the outputs'
/// `__del` entries are exactly the inputs' entries that lie in the range of
/// a run outside the job, and no output posting names a deleted id.
fn check_job_deletes(
    store: &MemoryObjectStore,
    all: &[syncbase_core::index::IndexRun],
    job: &RunJob,
    outputs: &[(Vec<u8>, IndexFileMeta)],
) {
    let read = |id: &str| {
        let bytes = store.get(&index_object_key(id)).unwrap();
        IndexBytes::open(&bytes).unwrap().read_all().unwrap()
    };
    let mut deleted: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for f in all.iter().flat_map(|r| &r.files) {
        for (k, ps) in read(&f.id) {
            if k.index_name == DELETE_INDEX {
                deleted.entry(k.model.clone()).or_default().extend(ps.iter().map(|p| p.doc_id));
            }
        }
    }
    let inputs: BTreeSet<&str> = job.inputs.iter().map(|r| r.id.as_str()).collect();
    let mut want: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for f in job.inputs.iter().flat_map(|r| &r.files) {
        for (k, ps) in read(&f.id) {
            if k.index_name != DELETE_INDEX {
                continue;
            }
            for p in ps {
                let needed = all
                    .iter()
                    .filter(|r| !inputs.contains(r.id.as_str()))
                    .any(|r| r.holds(&k.model, p.doc_id));
                if needed {
                    want.entry(k.model.clone()).or_default().insert(p.doc_id);
                }
            }
        }
    }
    let mut got: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for (k, ps) in read_all(outputs) {
        if k.index_name == DELETE_INDEX {
            got.entry(k.model.clone()).or_default().extend(ps.iter().map(|p| p.doc_id));
            continue;
        }
        for p in ps {
            assert!(
                !deleted.get(&k.model).is_some_and(|d| d.contains(&p.doc_id)),
                "job {:?} kept deleted document {} under {k:?}",
                job.kind,
                p.doc_id
            );
        }
    }
    assert_eq!(got, want, "job {:?}: kept __del entries", job.kind);
}

fn put_issue(s: &mut Server, id: &str, title: &[usize], status: usize) {
    let fields: BTreeMap<String, Value> = [
        ("title".to_string(), Value::String(text(title))),
        ("team".to_string(), Value::String("t0".into())),
        ("status".to_string(), Value::String(format!("s{status}"))),
        ("notes".to_string(), Value::String(String::new())),
    ]
    .into();
    s.apply(
        "Issue",
        id,
        MutationOp::Put {
            model: "Issue".into(),
            id: id.into(),
            fields,
            sync_groups: vec![],
        },
    );
}

/// Tier merges, then a reclaim: a tier-1 run whose superseded share passes
/// 30% is rewritten on its own, dropping its dead postings; the counters
/// follow every step and the delete entries of the newer run stay (stale,
/// harmless) until its lineage meets the reclaimed run's.
#[test]
fn reclaim_rewrites_a_run_whose_superseded_share_passes_the_threshold() {
    let mut s = Server::new();
    for (i, id) in IDS.iter().enumerate() {
        put_issue(&mut s, id, &[i % WORDS.len()], 0);
        if i % 3 == 2 {
            s.consolidate();
        }
    }
    s.consolidate();
    s.compact_index(false, false);
    s.check().unwrap();
    assert_eq!(s.index.runs.iter().map(|r| r.tier).collect::<Vec<_>>(), vec![1], "{:?}", s.index.runs);
    assert_eq!(s.jobs.get(&RunJobKind::Merge), Some(&1));
    // Supersede 3 of the 8 documents (37.5%) through the compound index.
    for id in &IDS[..3] {
        s.apply("Issue", id, MutationOp::Patch {
            model: "Issue".into(),
            id: (*id).into(),
            fields: [("status".to_string(), Value::String("s2".into()))].into(),
            sync_groups: None,
        });
    }
    s.consolidate();
    assert_eq!(s.index.runs[0].dead, 3);
    s.check().unwrap();
    s.compact_index(false, false);
    s.check().unwrap();
    assert_eq!(s.jobs.get(&RunJobKind::Reclaim), Some(&1));
    let r = &s.index.runs[0];
    assert_eq!((r.tier, r.docs, r.dead), (1, 5, 0), "{r:?}");
    // The consolidation's run keeps its entries (they name the reclaimed
    // run's ids) until a merge that has both lineages as inputs.
    assert_eq!(s.index.runs[1].deletes, 3);
    s.compact_index(true, false);
    s.check().unwrap();
    assert_eq!(s.index.runs.len(), 1);
    assert_eq!((s.index.runs[0].deletes, s.index.runs[0].dead), (0, 0));
}

/// A consolidation that lands between a merge and its swap supersedes a
/// document the merge copied: the swap carries the count to the output run,
/// and the consolidation's own delete entry stays live.
#[test]
fn rebase_carries_superseded_counts_landed_during_a_merge() {
    let mut s = Server::new();
    // Four documents in three runs, so one superseded (25%) stays below the
    // reclaim threshold.
    for (i, id) in IDS[..4].iter().enumerate() {
        put_issue(&mut s, id, &[i], 0);
        if i > 0 {
            s.consolidate();
        }
    }
    put_issue(&mut s, IDS[0], &[5], 1);
    s.compact_index(false, true);
    s.check().unwrap();
    assert_eq!(
        s.index.runs.iter().map(|r| (r.tier, r.docs, r.dead)).collect::<Vec<_>>(),
        vec![(1, 4, 1), (0, 1, 0)]
    );
    assert_eq!(s.index.runs[1].deletes, 1);
}

/// A term lookup reads its posting blocks from at most one file per run:
/// files of a run are key-disjoint and the executor prunes files by key
/// range. Runs here have several files (600-byte files).
#[test]
fn a_term_lookup_reads_one_file_per_run() {
    use syncbase_core::index::IndexReader;
    use syncbase_core::{FilterExpr, IndexExecution, QueryLimits, QuerySpec, Tail};
    let mut s = Server::new();
    for i in 0..90usize {
        put_issue(&mut s, &format!("r{i:03}"), &[i % 6, (i / 6) % 6, (i * 7) % 5], i % 3);
        if i % 4 == 3 {
            s.consolidate();
        }
    }
    s.consolidate();
    s.compact_index(false, false);
    s.check().unwrap();
    let m = executor_manifest(s.segments.clone(), &s.index, s.levels.as_ref(), s.seq, s.version).unwrap();
    assert!(m.index.runs.len() >= 2, "{:?}", m.index.runs);
    assert!(m.index.runs.iter().any(|r| r.files.len() >= 2), "{:?}", m.index.runs);
    let store = RangeOnly { inner: MemoryObjectStore::new(), reads: Default::default() };
    for k in s.store.list_prefix("").unwrap() {
        store.put(&k, s.store.get(&k).unwrap()).unwrap();
    }
    let mut spec = QuerySpec::new("Issue");
    spec.filter = Some(FilterExpr::text(Some("title".into()), "gamma"));
    spec.limit = Some(5);
    let mut exec = IndexExecution::query(&s.schema, &m, spec, None, Tail::empty(), &QueryLimits::default(), &FooterCache::default()).unwrap();
    exec.run(&store).unwrap();
    // Files whose requested blocks hold the term's key, per run.
    let term = PostingKey::index("Issue", "__ft:title", "gamma");
    let reads = store.reads.lock().unwrap().clone();
    let mut runs_read = 0;
    for r in &m.index.runs {
        let mut files = BTreeSet::new();
        for f in &r.files {
            let key = index_object_key(&f.id);
            let bytes = s.store.get(&key).unwrap();
            let t = IndexReader::decode_trailer(&bytes[bytes.len() - 32..]).unwrap();
            let (off, len) = IndexReader::footer_range(&t, f.byte_size).unwrap();
            let footer = IndexReader::decode_footer_checked(&bytes[off as usize..off as usize + len], &t).unwrap();
            for b in &footer.blocks {
                let read = reads.iter().any(|(k, o, l)| *k == key && *o <= b.offset && b.offset < *o + *l as u64);
                if read && b.first_key <= term && term <= b.last_key {
                    files.insert(f.id.clone());
                }
            }
        }
        assert!(files.len() <= 1, "run {} read the term from {files:?}", r.id);
        runs_read += files.len();
    }
    assert!(runs_read >= 2, "the term was read from {runs_read} runs");
}
