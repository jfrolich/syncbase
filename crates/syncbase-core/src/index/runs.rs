//! Tiered sorted runs of index files (RFC 0003 section 6.3): the single
//! compaction policy of the engine ([`super::maintain`]) and the server
//! ([`super::server`], through `syncbase-wasm`).
//!
//! A **run** is a chain of key-disjoint index files, sorted by
//! `(model, index, key, docId)` across the chain, written by one
//! consolidation (a one-file run) or one merge. A term lookup opens at most
//! one file per run. Runs are listed oldest first: their document id ranges
//! ascend per model and never overlap, so a key's lists concatenate in run
//! order.
//!
//! - **Tiers.** Consolidation adds runs of tier 0. When a tier holds
//!   [`INDEX_FAN_IN`] runs, the oldest [`INDEX_FAN_IN`] of them are merged
//!   into one run of the next tier, so tier `t` holds runs of about
//!   `fan_in^t` consolidations and a posting is rewritten about
//!   `log_fan_in(index size / consolidation size)` times. Nothing is rewritten
//!   because something newer arrived. Tiers never increase from older to
//!   newer runs.
//! - **Reclaim.** A run of tier 1 or more whose superseded documents
//!   ([`IndexRun::dead`]) exceed [`RECLAIM_DEAD_PERCENT`] of its documents is
//!   rewritten on its own when no tier merge is due, which drops its dead
//!   postings and the delete entries the rule below allows.
//! - **Force** merges every run into one, which drops every delete list.
//!
//! **Delete entries.** A merge applies the whole delete set (the union of
//! every file's `__del` lists) to its inputs' postings, and keeps a `__del`
//! entry it rewrites only when the id lies in the document range of a run
//! that is not one of its inputs ([`RunJob::keep_deletes`]). An entry outside
//! those ranges names a document whose postings were in an input (ids belong
//! to exactly one run, and the merge drops them now) or in no file at all
//! (an earlier rewrite dropped them). So a `__del` entry exists for every
//! superseded id whose postings are still in some file. Consolidations that
//! land during a merge only add newer runs, whose ids are above every id
//! the merge read, and the merge never rewrites their lists.
//!
//! **Counters.** [`IndexRun::docs`] counts the `__doc` entries a run was
//! written with, [`IndexRun::dead`] how many of them were superseded since:
//! every write that supersedes a document adds one to the run whose range
//! holds its id ([`add_dead`]). A rewrite starts from zero plus what landed
//! while it ran (the swap's rebase). The reclaim trigger reads only these
//! counters, so picking a job reads no index data.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::file::IndexFileMeta;

/// Runs of one tier that trigger a merge into one run of the next tier.
pub const INDEX_FAN_IN: usize = 8;

/// A run of tier >= 1 with more superseded documents than this percentage
/// of its documents is rewritten on its own.
pub const RECLAIM_DEAD_PERCENT: u64 = 30;

/// Per model, ranges of document ids (inclusive).
pub type DeleteKeep = BTreeMap<String, Vec<[u64; 2]>>;

/// One sorted run (see the module docs).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexRun {
    /// Unique among runs: the id of its first file when it was written.
    pub id: String,
    pub tier: u8,
    /// Per model: smallest and largest document id with postings in the
    /// run (`__del` lists excluded), the union of its files' ranges.
    #[serde(default)]
    pub doc_ranges: BTreeMap<String, [u64; 2]>,
    /// Documents the run was written with (`__doc` entries).
    #[serde(default)]
    pub docs: u64,
    /// Of them, superseded since the run was written.
    #[serde(default)]
    pub dead: u64,
    /// Entries of the run's `__del` lists.
    #[serde(default)]
    pub deletes: u64,
    #[serde(default)]
    pub byte_size: u64,
    /// Files in key order. In the server's `manifest.json` this is empty for
    /// runs whose files the immutable levels object lists.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<IndexFileMeta>,
}

impl IndexRun {
    /// A run of `files` (any order; sorted by key here), `None` when there
    /// are none. Its id is the id of its first file.
    pub fn new(tier: u8, mut files: Vec<IndexFileMeta>) -> Option<Self> {
        files.sort_by(|a, b| a.min_key.cmp(&b.min_key));
        let first = files.first()?.id.clone();
        let mut run = IndexRun {
            id: first,
            tier,
            doc_ranges: BTreeMap::new(),
            docs: 0,
            dead: 0,
            deletes: 0,
            byte_size: 0,
            files,
        };
        run.summarize();
        Some(run)
    }

    /// Recompute the summary fields (not `dead`) from `files`.
    fn summarize(&mut self) {
        self.doc_ranges.clear();
        self.docs = 0;
        self.deletes = 0;
        self.byte_size = 0;
        for f in &self.files {
            self.docs += f.docs;
            self.deletes += f.deletes;
            self.byte_size += f.byte_size;
            for (m, r) in &f.doc_ranges {
                let e = self.doc_ranges.entry(m.clone()).or_insert(*r);
                e[0] = e[0].min(r[0]);
                e[1] = e[1].max(r[1]);
            }
        }
    }

    /// Whether `id` of `model` lies in the run's document range.
    pub fn holds(&self, model: &str, id: u64) -> bool {
        self.doc_ranges
            .get(model)
            .is_some_and(|r| r[0] <= id && id <= r[1])
    }

    /// The summary of this run without its files.
    pub fn summary(&self) -> IndexRun {
        IndexRun {
            files: Vec::new(),
            ..self.clone()
        }
    }

    /// This run with `dead` set to `n`.
    pub fn with_dead(mut self, n: u64) -> Self {
        self.dead = n;
        self
    }

    /// Whether the run's superseded share calls for a rewrite on its own.
    pub fn needs_reclaim(&self) -> bool {
        self.tier >= 1 && self.docs > 0 && self.dead * 100 > self.docs * RECLAIM_DEAD_PERCENT
    }
}

/// Every file of `runs`, oldest run first, by key within a run.
pub fn run_files(runs: &[IndexRun]) -> impl Iterator<Item = &IndexFileMeta> {
    runs.iter().flat_map(|r| r.files.iter())
}

/// Count superseded documents: add one to [`IndexRun::dead`] of the run
/// whose range holds each id of `deleted` (per model). An id in no run's
/// range has no postings and counts nowhere.
pub fn add_dead<'a, I>(runs: &mut [IndexRun], deleted: I)
where
    I: IntoIterator<Item = (&'a String, &'a BTreeSet<u64>)>,
{
    for (model, ids) in deleted {
        for &id in ids {
            if let Some(r) = runs.iter_mut().find(|r| r.holds(model, id)) {
                r.dead += 1;
            }
        }
    }
}

/// What a job does; recorded for metrics and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RunJobKind {
    /// [`INDEX_FAN_IN`] runs of one tier into one run of the next.
    Merge,
    /// One run rewritten on its own to drop superseded documents.
    Reclaim,
    /// Every run into one.
    Force,
}

/// One compaction step over runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunJob {
    pub kind: RunJobKind,
    /// Input runs (with their files), oldest first, adjacent in the run list.
    pub inputs: Vec<IndexRun>,
    /// Tier of the output run.
    pub tier: u8,
    /// `__del` entries the merge keeps: the document ranges of every run
    /// that is not an input (see the module docs). Empty for a whole merge.
    pub keep_deletes: DeleteKeep,
    /// The inputs are every run of the index.
    pub whole: bool,
}

impl RunJob {
    pub fn input_ids(&self) -> BTreeSet<String> {
        self.inputs.iter().map(|r| r.id.clone()).collect()
    }

    /// Ids of every input file.
    pub fn input_file_ids(&self) -> BTreeSet<String> {
        self.inputs
            .iter()
            .flat_map(|r| r.files.iter().map(|f| f.id.clone()))
            .collect()
    }

    /// Analyzers of every input file.
    pub fn analyzers(&self) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        for f in self.inputs.iter().flat_map(|r| &r.files) {
            out.extend(f.analyzers.clone());
        }
        out
    }
}

fn job(runs: &[IndexRun], kind: RunJobKind, at: std::ops::Range<usize>, tier: u8) -> RunJob {
    let mut keep = DeleteKeep::new();
    for (i, r) in runs.iter().enumerate() {
        if at.contains(&i) {
            continue;
        }
        for (m, range) in &r.doc_ranges {
            keep.entry(m.clone()).or_default().push(*range);
        }
    }
    RunJob {
        kind,
        whole: at.len() == runs.len(),
        inputs: runs[at].to_vec(),
        tier,
        keep_deletes: keep,
    }
}

/// The next compaction step over `runs` (oldest first, with their files),
/// or `None` when none is due. In order: `force` (every run into one, unless
/// the index is already one run with nothing to drop); the lowest tier that
/// holds `fan_in` runs (its oldest `fan_in` into one run of the next tier);
/// force writes a run of [`rebuild_tier`];
/// the run of tier >= 1 with the largest superseded share above
/// [`RECLAIM_DEAD_PERCENT`] (rewritten on its own, keeping its tier).
pub fn pick_run_job(runs: &[IndexRun], fan_in: usize, force: bool) -> Option<RunJob> {
    let fan_in = fan_in.max(2);
    if force {
        let due = runs.len() >= 2 || runs.first().is_some_and(|r| r.dead > 0 || r.deletes > 0);
        if !due {
            return None;
        }
        return Some(job(
            runs,
            RunJobKind::Force,
            0..runs.len(),
            rebuild_tier(runs),
        ));
    }
    let tiers: BTreeSet<u8> = runs.iter().map(|r| r.tier).collect();
    for t in tiers {
        let at: Vec<usize> = (0..runs.len()).filter(|&i| runs[i].tier == t).collect();
        if at.len() >= fan_in {
            // Runs of one tier are adjacent (tiers never increase from older
            // to newer runs), so the oldest `fan_in` form a contiguous range.
            let start = at[0];
            debug_assert_eq!(
                at[fan_in - 1],
                start + fan_in - 1,
                "runs of tier {t} not adjacent"
            );
            return Some(job(
                runs,
                RunJobKind::Merge,
                start..start + fan_in,
                t.saturating_add(1),
            ));
        }
    }
    let mut best: Option<usize> = None;
    for (i, r) in runs.iter().enumerate() {
        if !r.needs_reclaim() {
            continue;
        }
        // Largest dead / docs, the oldest on ties.
        if best.is_none_or(|b| {
            let b = &runs[b];
            u128::from(r.dead) * u128::from(b.docs) > u128::from(b.dead) * u128::from(r.docs)
        }) {
            best = Some(i);
        }
    }
    best.map(|i| job(runs, RunJobKind::Reclaim, i..i + 1, runs[i].tier))
}

/// `runs` after `job`: its inputs replaced, in place, by one run of
/// `outputs` (none when the merge wrote no file). The output run's
/// [`IndexRun::dead`] is zero: the caller adds what landed meanwhile.
pub fn runs_after_job(
    runs: &[IndexRun],
    job: &RunJob,
    outputs: Vec<IndexFileMeta>,
) -> Vec<IndexRun> {
    let gone = job.input_ids();
    let mut out = Vec::with_capacity(runs.len());
    let mut output = IndexRun::new(job.tier, outputs);
    for r in runs {
        if gone.contains(&r.id) {
            if let Some(o) = output.take() {
                out.push(o);
            }
        } else {
            out.push(r.clone());
        }
    }
    out
}

/// Tier of a run that replaces all of `runs` (force, a reindex or a full
/// rebuild): the deepest tier, at least 1, since it holds what many
/// consolidations wrote.
pub fn rebuild_tier(runs: &[IndexRun]) -> u8 {
    runs.iter().map(|r| r.tier).max().unwrap_or(0).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::PostingKey;

    fn run(id: &str, tier: u8, lo: u64, hi: u64, docs: u64, dead: u64) -> IndexRun {
        let f = IndexFileMeta {
            id: id.into(),
            min_key: PostingKey::index("M", "__doc", ""),
            max_key: PostingKey::index("M", "__sg", ""),
            doc_ranges: [("M".to_string(), [lo, hi])].into(),
            docs,
            deletes: 0,
            byte_size: 100,
            analyzers: BTreeMap::new(),
            footer: crate::manifest::FooterLoc { offset: 8, len: 60, crc32: 0 },
        };
        IndexRun::new(tier, vec![f]).unwrap().with_dead(dead)
    }

    #[test]
    fn picks_the_lowest_full_tier_then_reclaims_then_nothing() {
        let mut runs = vec![run("a", 2, 0, 9, 10, 0), run("b", 1, 10, 19, 10, 0)];
        for i in 0..3u64 {
            runs.push(run(&format!("c{i}"), 0, 20 + i, 20 + i, 1, 0));
        }
        let j = pick_run_job(&runs, 3, false).unwrap();
        assert_eq!(
            (j.kind, j.tier, j.input_ids().len(), j.whole),
            (RunJobKind::Merge, 1, 3, false)
        );
        // Entries survive only inside the ranges of the runs left out.
        assert_eq!(j.keep_deletes["M"], vec![[0, 9], [10, 19]]);
        let after = runs_after_job(&runs, &j, runs[2].files.clone());
        assert_eq!(
            after.iter().map(|r| r.tier).collect::<Vec<_>>(),
            vec![2, 1, 1]
        );

        // 3 of 10 dead is not above 30%; 4 of 10 is, and the larger share wins.
        let runs = vec![
            run("a", 2, 0, 9, 10, 3),
            run("b", 1, 10, 19, 10, 4),
            run("c", 1, 20, 29, 10, 5),
        ];
        let j = pick_run_job(&runs, 8, false).unwrap();
        assert_eq!(
            (j.kind, j.input_ids()),
            (RunJobKind::Reclaim, ["c".to_string()].into())
        );
        assert_eq!(j.tier, 1);
        // Tier-0 runs are never reclaimed: the next tier merge rewrites them.
        assert!(pick_run_job(&[run("a", 0, 0, 0, 1, 1)], 8, false).is_none());
        // Force on one clean run is a no-op; with dead documents it rewrites.
        assert!(pick_run_job(&[run("a", 1, 0, 9, 10, 0)], 8, true).is_none());
        let j = pick_run_job(&[run("a", 0, 0, 9, 10, 1)], 8, true).unwrap();
        assert_eq!((j.kind, j.tier, j.whole), (RunJobKind::Force, 1, true));
        assert!(j.keep_deletes.is_empty());
    }

    #[test]
    fn dead_counts_go_to_the_run_holding_the_id() {
        let mut runs = vec![run("a", 1, 0, 9, 10, 0), run("b", 0, 10, 12, 3, 0)];
        let del: BTreeMap<String, BTreeSet<u64>> = [
            ("M".to_string(), [3, 11, 12, 40].into()),
            ("N".to_string(), [3].into()),
        ]
        .into();
        add_dead(&mut runs, &del);
        assert_eq!((runs[0].dead, runs[1].dead), (1, 2));
    }
}
