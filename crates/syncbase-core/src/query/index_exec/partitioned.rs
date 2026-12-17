//! One query over several storage roots: the partitions of a workspace
//! (RFC 0003 section 9.5, "Partitions").
//!
//! Every partition has its own manifest, index, document ids and tail, so a
//! [`PartitionedExecution`] runs one [`IndexExecution`] per partition in
//! lockstep (one round asks for the ranges of every partition at once) and
//! merges their results:
//!
//! - **Hits.** Each partition answers the query with offset 0 and limit
//!   `offset + limit` before projection; the pages are merged by the sort
//!   tuple (`_id` last), the offset is skipped and the page cut. A key held
//!   live by two partitions (a row moving between them) is returned once, in
//!   its newest version (largest `updatedSeq`).
//! - **`_score`.** Statistics are per partition, so a hit's score is its
//!   BM25 score within its partition, and the merged order is by those
//!   scores. A `_score` cursor carries every partition's statistics
//!   (`QueryCursor::partition_score_stats`, by partition id), so every page
//!   of a walk scores each partition the same way. With one partition the
//!   cursor carries them in `score_stats`, exactly as a single execution.
//! - **Rows live in two partitions.** A version of a row is superseded when
//!   another partition holds a live version with a larger `updatedSeq`,
//!   whether that version matches or not. With more than one partition,
//!   every partition looks up its current versions of the rows the others
//!   matched (one more lockstep phase, [`IndexExecution::begin_versions`]),
//!   and superseded versions are dropped from pages, counts and aggregates.
//!   When a partition had more hits than it returned and some of its hits
//!   were dropped, the merged page ends at the last hit every such
//!   partition reached: it may be shorter than the limit, with `hasNext`
//!   and a cursor that continues exactly.
//! - **Totals and counts** of more than one partition count the merged
//!   matched rows (every partition reads its matched rows,
//!   [`IndexExecution::matched_rows`]); with one partition they are its own.
//! - **Aggregates** fold the matched rows of every partition together, in
//!   row key order, with the same fold as one execution.
//!
//! Requests are routed by key: partition `i` (its position) asks for
//! `"<i>:<key>"`, where `<key>` is what [`IndexExecution`] names (a segment
//! id or `index/<id>.sbidx`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use super::{
    BlockRequest, FooterCache, HostTail, IndexExecution, IndexExplain, IndexOutput, IoStats, RawPage,
    ReadCaches, ScoreStats, Step, TailRow,
};
use crate::block_transform::BlockTransformerRef;
use crate::error::{Error, Result};
use crate::manifest::Manifest;
use crate::protocol::SyncFilter;
use crate::query::ast::{QueryCursor, QueryLimits, QuerySpec};
use crate::query::exec::{
    compare_sort_tuples, fold_aggregate, materialize_hit, query_binding_hash, AggregateResult,
    QueryResult, ScoredRow,
};
use crate::schema::SchemaDescriptor;
use crate::value::{RowKey, RowState};

/// What a [`PartitionedExecution`] answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionedKind {
    Query,
    Count,
    Aggregate,
}

/// The result of a [`PartitionedExecution`].
#[derive(Debug, Clone, PartialEq)]
pub enum PartitionedOutput {
    Query(QueryResult),
    Count(u64),
    Aggregate(AggregateResult),
}

struct Part<'t> {
    id: String,
    exec: IndexExecution<'t>,
    out: Option<IndexOutput>,
    page: Option<RawPage>,
    /// The engine manifest, tail rows and footers, kept until the first
    /// step decides whether matched rows are read too.
    spare: Option<(Manifest, HostTail, FooterCache)>,
    /// The same inputs for a hit query with an offset, kept to continue
    /// past a page that superseded rows emptied before its offset.
    inputs: Option<(Manifest, HostTail, FooterCache)>,
    /// Reads every matched row (counts and totals over partitions).
    matched: Option<IndexExecution<'t>>,
    matched_rows: Option<Vec<(RowKey, RowState)>>,
    /// The host's caches and this partition's namespace in them, for every
    /// execution over the partition.
    shared: Option<(Arc<ReadCaches>, String)>,
    /// The current live versions (`updatedSeq`) this partition holds of the
    /// rows other partitions matched.
    versions: Option<HashMap<String, u64>>,
}

/// Where a [`PartitionedExecution`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Start,
    /// Pages, counts or rows (and matched rows), in lockstep.
    Match,
    /// Versions of the other partitions' matches (more than one partition).
    Versions,
}

/// A query, count or aggregate over the partitions of one workspace.
pub struct PartitionedExecution<'t> {
    kind: PartitionedKind,
    schema: SchemaDescriptor,
    spec: QuerySpec,
    sync_filter: Option<SyncFilter>,
    limits: QueryLimits,
    parts: Vec<Part<'t>>,
    /// Hits or groups of the merged result.
    returned: Option<u64>,
    /// Merged matched rows (more than one partition, counts and totals).
    matched_total: Option<u64>,
    phase: Phase,
    /// I/O of executions replaced by a continuation (see `merge_pages`).
    io_before: IoStats,
    /// What every partition's segments and index files were written with.
    transformer: BlockTransformerRef,
    finished: bool,
    failed: bool,
}

/// What merging the partitions' pages gave.
enum Merged {
    Page(QueryResult),
    /// Every hit up to the bound (the last hit some partition with more
    /// reached) was before the offset: continue after the bound, skipping
    /// the rest of the offset.
    Continue {
        after: QueryCursor,
        offset: usize,
    },
}

impl<'t> PartitionedExecution<'t> {
    /// Validate `spec` for `kind`; partitions are added with
    /// [`Self::add_partition`] before the first step.
    pub fn new(
        kind: PartitionedKind,
        schema: &SchemaDescriptor,
        spec: QuerySpec,
        sync_filter: Option<SyncFilter>,
        limits: &QueryLimits,
    ) -> Result<Self> {
        spec.validate(limits)?;
        if schema.get_model(&spec.model).is_none() {
            return Err(Error::UnknownModel(spec.model.clone()));
        }
        match kind {
            PartitionedKind::Aggregate if spec.aggregate.is_none() => {
                return Err(Error::InvalidQuery(
                    "aggregate specification is required".into(),
                ))
            }
            PartitionedKind::Query if spec.aggregate.is_some() => {
                return Err(Error::InvalidQuery(
                    "use execute_aggregate for queries with an aggregate specification".into(),
                ))
            }
            _ => {}
        }
        Ok(Self {
            kind,
            schema: schema.clone(),
            spec,
            sync_filter,
            limits: limits.clone(),
            parts: Vec::new(),
            returned: None,
            matched_total: None,
            phase: Phase::Start,
            io_before: IoStats::default(),
            transformer: BlockTransformerRef::default(),
            finished: false,
            failed: false,
        })
    }

    /// Read every partition through `transformer`
    /// ([`IndexExecution::with_block_transformer`]). Set before the first
    /// [`Self::add_partition`].
    pub fn with_block_transformer(mut self, transformer: BlockTransformerRef) -> Self {
        debug_assert!(self.parts.is_empty(), "set before adding partitions");
        self.transformer = transformer;
        self
    }

    /// Add partition `id` (unique) with its engine manifest and tail rows.
    pub fn add_partition(
        &mut self,
        id: &str,
        manifest: &Manifest,
        tail: Vec<TailRow>,
        cache: &FooterCache,
    ) -> Result<()> {
        self.add_partition_cached(id, manifest, tail, cache, None)
    }

    /// [`Self::add_partition`], reading through `shared`: the caches of
    /// decoded blocks, lists and row ids the host keeps across executions,
    /// and the namespace of this partition's storage root in them
    /// ([`IndexExecution::with_shared_caches`]).
    pub fn add_partition_cached(
        &mut self,
        id: &str,
        manifest: &Manifest,
        tail: Vec<TailRow>,
        cache: &FooterCache,
        shared: Option<(Arc<ReadCaches>, String)>,
    ) -> Result<()> {
        let tail = HostTail::new(&self.schema, &self.spec.model, tail);
        self.add_partition_with_tail(id, manifest, &tail, cache, shared)
    }

    /// [`Self::add_partition_cached`] with the partition's unflushed rows
    /// already indexed: the [`HostTail`] of the queried model the host
    /// keeps for this partition, as it is now.
    pub fn add_partition_with_tail(
        &mut self,
        id: &str,
        manifest: &Manifest,
        tail: &HostTail,
        cache: &FooterCache,
        shared: Option<(Arc<ReadCaches>, String)>,
    ) -> Result<()> {
        if tail.model() != self.spec.model {
            return Err(Error::Validation(format!(
                "partition {id}: a tail of {} for a query of {}",
                tail.model(),
                self.spec.model
            )));
        }
        if self.parts.iter().any(|p| p.id == id) {
            return Err(Error::Validation(format!("partition {id} added twice")));
        }
        if self.phase != Phase::Start {
            return Err(Error::Validation("partition added after the first step".into()));
        }
        let wants_matched = self.spec.distinct_by.is_none() && match self.kind {
            PartitionedKind::Count => true,
            PartitionedKind::Query => self.spec.include_total,
            PartitionedKind::Aggregate => false,
        };
        let spare = wants_matched.then(|| (manifest.clone(), tail.clone(), cache.clone()));
        let inputs = (self.kind == PartitionedKind::Query && self.spec.offset.unwrap_or(0) > 0)
            .then(|| (manifest.clone(), tail.clone(), cache.clone()));
        let tail = tail.tail();
        let sf = self.sync_filter.clone();
        let exec = match self.kind {
            PartitionedKind::Query => IndexExecution::query(
                &self.schema,
                manifest,
                self.part_spec(id),
                sf,
                tail,
                &self.limits,
                cache,
            )?,
            PartitionedKind::Count => IndexExecution::count(
                &self.schema,
                manifest,
                self.spec.clone(),
                sf,
                tail,
                &self.limits,
                cache,
            )?,
            PartitionedKind::Aggregate => IndexExecution::aggregate(
                &self.schema,
                manifest,
                self.spec.clone(),
                sf,
                tail,
                &self.limits,
                cache,
            )?,
        }
        .raw()
        .with_block_transformer(self.transformer.clone());
        let exec = with_shared(exec, &shared);
        self.parts.push(Part {
            id: id.to_string(),
            shared,
            exec,
            out: None,
            page: None,
            spare,
            inputs,
            matched: None,
            matched_rows: None,
            versions: None,
        });
        Ok(())
    }

    /// The spec partition `id` runs for a hit query: the first
    /// `offset + limit` hits before projection, after the cursor, scored
    /// with the partition's statistics from the cursor.
    fn part_spec(&self, id: &str) -> QuerySpec {
        let mut s = self.spec.clone();
        let offset = s.offset.take().unwrap_or(0);
        s.limit = if s.distinct_by.is_some() { None } else { s.limit.map(|l| l.saturating_add(offset)) };
        s.select = None;
        if let Some(c) = s.after.as_mut() {
            let mine = c.partition_score_stats.remove(id);
            c.partition_score_stats.clear();
            if mine.is_some() {
                c.score_stats = mine;
            }
        }
        s
    }

    /// Supply the bytes of the last `Need` (keys as requested) and continue.
    pub fn step(
        &mut self,
        supplied: Vec<(BlockRequest, Vec<u8>)>,
    ) -> Result<Step<PartitionedOutput>> {
        if self.failed {
            return Err(Error::Validation("index execution already failed".into()));
        }
        if self.finished {
            return Err(Error::Validation("index execution already finished".into()));
        }
        let res = self.step_inner(supplied);
        match &res {
            Err(_) => self.failed = true,
            Ok(Step::Done(_)) => self.finished = true,
            Ok(Step::Need(_)) => {}
        }
        res
    }

    fn step_inner(
        &mut self,
        supplied: Vec<(BlockRequest, Vec<u8>)>,
    ) -> Result<Step<PartitionedOutput>> {
        if self.parts.is_empty() {
            return Err(Error::Validation(
                "partitioned execution has no partitions".into(),
            ));
        }
        if self.phase == Phase::Start {
            self.start()?;
        }
        let mut per_part: HashMap<usize, Vec<(BlockRequest, Vec<u8>)>> = HashMap::new();
        for (req, bytes) in supplied {
            let (i, key) = split_key(&req.key)?;
            if i >= self.parts.len() {
                return Err(Error::Validation(format!(
                    "supplied range for unknown partition {i}"
                )));
            }
            per_part.entry(i).or_default().push((
                BlockRequest {
                    key: key.to_string(),
                    offset: req.offset,
                    len: req.len,
                },
                bytes,
            ));
        }
        loop {
            let need = self.step_parts(&mut per_part)?;
            if !per_part.is_empty() {
                let i = per_part.keys().next().copied().unwrap_or(0);
                return Err(Error::Validation(format!(
                    "supplied range for finished partition {i}"
                )));
            }
            if !need.is_empty() {
                return Ok(Step::Need(need));
            }
            match self.phase {
                Phase::Match if self.parts.len() > 1 => {
                    self.begin_versions()?;
                    self.phase = Phase::Versions;
                }
                _ => match self.merge()? {
                    Some(out) => return Ok(Step::Done(out)),
                    None => continue,
                },
            }
        }
    }

    /// Decide the phases: with more than one partition, counts and totals
    /// read every partition's matched rows.
    fn start(&mut self) -> Result<()> {
        let multi = self.parts.len() > 1;
        if !multi && self.kind == PartitionedKind::Aggregate {
            // Nothing to merge with: the partition folds its own result,
            // from the index's lists when the aggregate allows it.
            self.parts[0].exec.finish_itself();
        }
        for p in &mut self.parts {
            let Some((manifest, tail, cache)) = p.spare.take() else {
                continue;
            };
            if !multi {
                continue;
            }
            let tail = tail.tail();
            let exec = IndexExecution::matched_rows(
                &self.schema,
                &manifest,
                &self.spec,
                self.sync_filter.clone(),
                tail,
                &self.limits,
                &cache,
            )?
            .with_block_transformer(self.transformer.clone());
            let exec = with_shared(exec, &p.shared);
            if self.kind == PartitionedKind::Count {
                // The matched rows are the count.
                p.exec = exec;
            } else {
                p.matched = Some(exec);
            }
        }
        self.phase = Phase::Match;
        Ok(())
    }

    /// Step every unfinished execution with its supplied ranges (a range
    /// both executions of a partition asked for goes to both); the merged
    /// requests of this round.
    fn step_parts(
        &mut self,
        per_part: &mut HashMap<usize, Vec<(BlockRequest, Vec<u8>)>>,
    ) -> Result<Vec<BlockRequest>> {
        let mut need: BTreeSet<BlockRequest> = BTreeSet::new();
        let count_rows = self.kind == PartitionedKind::Count && self.parts.len() > 1 && self.spec.distinct_by.is_none();
        for (i, part) in self.parts.iter_mut().enumerate() {
            let supplied = per_part.remove(&i).unwrap_or_default();
            let main_open = match self.phase {
                Phase::Versions => part.versions.is_none(),
                _ => part.out.is_none(),
            };
            let matched_open = part.matched.is_some() && part.matched_rows.is_none();
            if !main_open && !matched_open {
                if !supplied.is_empty() {
                    per_part.insert(i, supplied);
                }
                continue;
            }
            let mut to_main = Vec::new();
            let mut to_matched = Vec::new();
            for (req, bytes) in supplied {
                let m = main_open && part.exec.wants(&req);
                let x = matched_open && part.matched.as_ref().is_some_and(|e| e.wants(&req));
                if !m && !x {
                    return Err(Error::Validation(format!(
                        "supplied range {i}:{}@{}+{} was not requested",
                        req.key, req.offset, req.len
                    )));
                }
                if m && x {
                    to_matched.push((req.clone(), bytes.clone()));
                } else if x {
                    to_matched.push((req, bytes));
                    continue;
                }
                to_main.push((req, bytes));
            }
            let mut ask = |reqs: Vec<BlockRequest>| {
                for r in reqs {
                    need.insert(BlockRequest {
                        key: format!("{i}:{}", r.key),
                        offset: r.offset,
                        len: r.len,
                    });
                }
            };
            if main_open {
                match part.exec.step(to_main)? {
                    Step::Done(out) => match self.phase {
                        Phase::Versions => {
                            let mut v = HashMap::new();
                            for (key, row) in out.into_rows()? {
                                if !row.is_deleted() {
                                    v.insert(key.id, row.updated_seq);
                                }
                            }
                            part.versions = Some(v);
                        }
                        _ if count_rows => {
                            part.matched_rows = Some(out.into_rows()?);
                            part.out = Some(IndexOutput::Count(0));
                        }
                        _ => {
                            part.page = part.exec.take_raw_page();
                            part.out = Some(out);
                        }
                    },
                    Step::Need(reqs) => ask(reqs),
                }
            }
            if matched_open {
                let exec = part.matched.as_mut().expect("open");
                match exec.step(to_matched)? {
                    Step::Done(out) => part.matched_rows = Some(out.into_rows()?),
                    Step::Need(reqs) => ask(reqs),
                }
            }
        }
        Ok(need.into_iter().collect())
    }

    /// Start the version lookups: every partition reads its versions of the
    /// rows the other partitions matched.
    fn begin_versions(&mut self) -> Result<()> {
        let mut by_part: Vec<BTreeSet<String>> = Vec::with_capacity(self.parts.len());
        for p in &self.parts {
            let mut ids = BTreeSet::new();
            if let Some(page) = &p.page {
                ids.extend(page.rows.iter().map(|r| r.id.clone()));
            }
            if let Some(rows) = &p.matched_rows {
                ids.extend(rows.iter().map(|(k, _)| k.id.clone()));
            }
            if let Some(IndexOutput::Rows(rows)) = &p.out {
                ids.extend(rows.iter().map(|(k, _)| k.id.clone()));
            }
            by_part.push(ids);
        }
        for (i, p) in self.parts.iter_mut().enumerate() {
            let ids: BTreeSet<String> = by_part
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .flat_map(|(_, ids)| ids.iter().cloned())
                .collect();
            if ids.is_empty() {
                p.versions = Some(HashMap::new());
            } else {
                p.exec.begin_versions(ids.into_iter().collect());
            }
        }
        Ok(())
    }

    /// Whether partition `i`'s version of `id` (`seq`) is superseded by a
    /// live version in another partition (a larger `updatedSeq`, or an
    /// equal one in an earlier partition).
    fn superseded(&self, i: usize, id: &str, seq: u64) -> bool {
        self.parts.iter().enumerate().any(|(j, p)| {
            j != i
                && p.versions
                    .as_ref()
                    .and_then(|v| v.get(id))
                    .is_some_and(|&s| s > seq || (s == seq && j < i))
        })
    }

    /// Drop superseded versions from `rows` of partition `i`.
    fn keep_current(&self, i: usize, rows: Vec<(RowKey, RowState)>) -> Vec<(RowKey, RowState)> {
        if self.parts.len() < 2 {
            return rows;
        }
        rows.into_iter()
            .filter(|(k, r)| !self.superseded(i, &k.id, r.updated_seq))
            .collect()
    }

    /// The merged output, or `None` after restarting the partitions for a
    /// continuation (`Merged::Continue`).
    fn merge(&mut self) -> Result<Option<PartitionedOutput>> {
        let multi = self.parts.len() > 1;
        if multi {
            let mut n = 0u64;
            let mut any = false;
            for i in 0..self.parts.len() {
                if let Some(rows) = self.parts[i].matched_rows.take() {
                    any = true;
                    n += self.keep_current(i, rows).len() as u64;
                }
            }
            if any {
                self.matched_total = Some(n);
            }
        }
        match self.kind {
            PartitionedKind::Count => {
                if self.spec.distinct_by.is_some() {
                    self.merge_pages()?;
                }
                let n = match self.matched_total {
                    Some(n) => n,
                    None => self.parts[0].out.take().expect("finished").into_count()?,
                };
                self.matched_total = Some(n);
                self.returned = Some(n);
                Ok(Some(PartitionedOutput::Count(n)))
            }
            PartitionedKind::Aggregate if !multi => {
                let part = &mut self.parts[0];
                let res = part.out.take().expect("finished").into_aggregate()?;
                self.matched_total = Some(part.exec.counts().rows_matched);
                self.returned = Some(res.groups.len() as u64);
                Ok(Some(PartitionedOutput::Aggregate(res)))
            }
            PartitionedKind::Aggregate => {
                let mut rows: Vec<(RowKey, RowState)> = Vec::new();
                for i in 0..self.parts.len() {
                    let part_rows = self.parts[i].out.take().expect("finished").into_rows()?;
                    rows.extend(self.keep_current(i, part_rows));
                }
                rows.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.updated_seq.cmp(&a.1.updated_seq)));
                rows.dedup_by(|later, earlier| later.0 == earlier.0);
                self.matched_total = Some(rows.len() as u64);
                let agg = self.spec.aggregate.as_ref().expect("checked in new");
                let res = fold_aggregate(&rows, agg, &self.limits)?;
                self.returned = Some(res.groups.len() as u64);
                Ok(Some(PartitionedOutput::Aggregate(res)))
            }
            PartitionedKind::Query => match self.merge_pages()? {
                Merged::Page(res) => {
                    self.returned = Some(res.hits.len() as u64);
                    Ok(Some(PartitionedOutput::Query(res)))
                }
                Merged::Continue { after, offset } => {
                    self.restart(after, offset)?;
                    Ok(None)
                }
            },
        }
    }

    /// Run the hit query again from `after`, skipping `offset` more hits:
    /// fresh executions over the same inputs, with every partition's
    /// statistics in the cursor so scores stay those of the first round.
    /// Totals were counted in the first round and are kept.
    fn restart(&mut self, after: QueryCursor, offset: usize) -> Result<()> {
        self.spec.after = Some(after);
        self.spec.offset = Some(offset);
        let mut io = std::mem::take(&mut self.io_before);
        for p in &self.parts {
            add_io(&mut io, &p.exec.explain().io);
            io.rounds = io.rounds.max(p.exec.explain().io.rounds);
        }
        self.io_before = io;
        for i in 0..self.parts.len() {
            let (manifest, tail, cache) = self.parts[i]
                .inputs
                .clone()
                .ok_or_else(|| Error::Validation("continuation without inputs".into()))?;
            let spec = self.part_spec(&self.parts[i].id);
            let tail = tail.tail();
            let exec = IndexExecution::query(
                &self.schema,
                &manifest,
                spec,
                self.sync_filter.clone(),
                tail,
                &self.limits,
                &cache,
            )?
            .raw()
            .with_block_transformer(self.transformer.clone());
            let p = &mut self.parts[i];
            p.exec = with_shared(exec, &p.shared);
            p.out = None;
            p.page = None;
            p.matched = None;
            p.matched_rows = None;
            p.versions = None;
        }
        self.phase = Phase::Match;
        Ok(())
    }

    fn merge_pages(&mut self) -> Result<Merged> {
        let sort = self.spec.sort.clone();
        let multi = self.parts.len() > 1;
        let mut rows: Vec<ScoredRow> = Vec::new();
        let mut matched = 0u64;
        let mut more = false;
        let mut stats: BTreeMap<String, ScoreStats> = BTreeMap::new();
        // The last hit of each partition that had more than it returned:
        // past the first of them, hits of that partition may be missing.
        let mut bound: Option<(Vec<crate::value::Value>, String)> = None;
        let mut pages = Vec::with_capacity(self.parts.len());
        for p in &mut self.parts {
            let page = p.page.take().ok_or_else(|| {
                Error::Validation("partition query finished without a page".into())
            })?;
            pages.push(page);
        }
        for (i, page) in pages.into_iter().enumerate() {
            matched += page.matched;
            more |= page.has_next;
            if let Some(s) = page.stats {
                stats.insert(self.parts[i].id.clone(), s);
            }
            if page.has_next {
                if let Some(last) = page.rows.last() {
                    let earlier = bound.as_ref().is_none_or(|(v, id)| {
                        compare_sort_tuples(&last.sort_values, &last.id, v, id, &sort).is_lt()
                    });
                    if earlier {
                        bound = Some((last.sort_values.clone(), last.id.clone()));
                    }
                }
            }
            let before = page.rows.len();
            let kept: Vec<ScoredRow> = if multi {
                page.rows
                    .into_iter()
                    .filter(|r| !self.superseded(i, &r.id, r.row.updated_seq))
                    .collect()
            } else {
                page.rows
            };
            matched = matched.saturating_sub((before - kept.len()) as u64);
            rows.extend(kept);
        }
        rows.sort_by(|a, b| {
            compare_sort_tuples(&a.sort_values, &a.id, &b.sort_values, &b.id, &sort)
        });
        if self.spec.distinct_by.is_some() {
            self.matched_total = Some(crate::query::exec::distinct_winners(&mut rows, &self.spec, &self.limits)?);
            if self.kind == PartitionedKind::Count {
                rows.clear();
            }
        }
        // Every partition returned its first `offset + limit` hits; hits
        // past the bound may be missing from a partition that had more.
        if let Some((v, id)) = &bound {
            rows.retain(|r| compare_sort_tuples(&r.sort_values, &r.id, v, id, &sort).is_le());
        }
        let offset = self.spec.offset.unwrap_or(0);
        let reached = rows.len();
        let mut page: Vec<ScoredRow> = rows.into_iter().skip(offset).collect();
        let mut has_next = more && self.spec.limit.is_some();
        if let Some(l) = self.spec.limit {
            if page.len() > l {
                page.truncate(l);
                has_next = true;
            }
        }
        // Every hit up to the bound was superseded: an empty page whose
        // cursor continues after the bound.
        let resume = match (has_next, page.last(), &bound) {
            (false, _, _) => None,
            (true, Some(last), _) => Some((last.sort_values.clone(), last.id.clone())),
            (true, None, Some(b)) if offset == 0 => Some(b.clone()),
            (true, None, Some((sort_values, last_id))) => {
                // Superseded rows emptied the page before its offset: the
                // `reached` hits up to the bound are all before it.
                return Ok(Merged::Continue {
                    after: QueryCursor {
                        version: 1,
                        model: self.spec.model.clone(),
                        binding_hash: query_binding_hash(&self.spec),
                        sort_values: sort_values.clone(),
                        last_id: last_id.clone(),
                        score_stats: None,
                        partition_score_stats: stats,
                    },
                    offset: offset - reached,
                });
            }
            (true, None, None) => {
                return Err(Error::Validation(
                    "an empty page with more hits needs a bound".into(),
                ))
            }
        };
        if let Some(n) = self.matched_total {
            matched = n;
        }
        let next_cursor = {
            resume.map(|(sort_values, last_id)| {
                let single = self.parts.len() == 1;
                QueryCursor {
                    version: 1,
                    model: self.spec.model.clone(),
                    binding_hash: query_binding_hash(&self.spec),
                    sort_values,
                    last_id,
                    score_stats: if single {
                        stats.values().next().cloned()
                    } else {
                        None
                    },
                    partition_score_stats: if single { BTreeMap::new() } else { stats },
                }
            })
        };
        let total = self.spec.include_total.then_some(matched as usize);
        let select = self.spec.select.clone();
        let hits = page
            .into_iter()
            .map(|r| materialize_hit(r, select.as_deref()))
            .collect();
        Ok(Merged::Page(QueryResult {
            hits,
            total,
            has_next,
            next_cursor,
        }))
    }

    /// Plan and cost so far: the partitions' plans are the same, their I/O
    /// and document counts add up.
    pub fn explain(&self) -> IndexExplain {
        let mut parts = self.parts.iter().map(|p| p.exec.explain());
        let Some(mut e) = parts.next() else {
            return IndexExplain {
                model: self.spec.model.clone(),
                filter: String::new(),
                residuals: Vec::new(),
                needs_universe: false,
                score_terms: Vec::new(),
                selection: String::new(),
                done: self.finished,
                io: IoStats::default(),
                counts: Default::default(),
            };
        };
        let matched = self.parts.iter().filter_map(|p| p.matched.as_ref().map(|m| m.explain()));
        for m in matched {
            add_io(&mut e.io, &m.io);
        }
        for o in parts {
            add_io(&mut e.io, &o.io);
            let (c, d) = (&mut e.counts, &o.counts);
            c.sure_docs += d.sure_docs;
            c.maybe_docs += d.maybe_docs;
            c.docs_resolved += d.docs_resolved;
            c.rows_fetched += d.rows_fetched;
            c.tail_rows += d.tail_rows;
            c.rows_matched += d.rows_matched;
            c.rows_returned += d.rows_returned;
            // A round of the merged execution is one round of every partition.
            e.io.rounds = e.io.rounds.max(o.io.rounds);
        }
        let rounds = e.io.rounds;
        add_io(&mut e.io, &self.io_before);
        e.io.rounds = rounds + self.io_before.rounds;
        e.done = self.finished;
        if let Some(n) = self.matched_total {
            e.counts.rows_matched = n;
        }
        if let Some(n) = self.returned {
            e.counts.rows_returned = n;
        }
        e
    }

    /// The footers partition `i` decoded, to keep for later executions.
    pub fn footer_cache(&self, i: usize) -> Option<&FooterCache> {
        self.parts.get(i).map(|p| p.exec.footer_cache())
    }

    /// Keys of the objects whose footers partition `i` used
    /// ([`IndexExecution::footers_used`]).
    pub fn footers_used(&self, i: usize) -> impl Iterator<Item = &str> {
        self.parts.get(i).into_iter().flat_map(|p| {
            p.exec
                .footers_used()
                .chain(p.matched.iter().flat_map(|m| m.footers_used()))
        })
    }

    pub fn partitions(&self) -> usize {
        self.parts.len()
    }
}

/// `exec` reading through the host's caches, when it keeps any.
fn with_shared<'t>(
    exec: IndexExecution<'t>,
    shared: &Option<(Arc<ReadCaches>, String)>,
) -> IndexExecution<'t> {
    match shared {
        Some((caches, namespace)) => exec.with_shared_caches(caches.clone(), namespace),
        None => exec,
    }
}

fn add_io(a: &mut IoStats, b: &IoStats) {
    a.requests += b.requests;
    a.bytes += b.bytes;
    a.objects += b.objects;
    a.index_footers += b.index_footers;
    a.index_footer_bytes += b.index_footer_bytes;
    a.index_blocks += b.index_blocks;
    a.index_block_bytes += b.index_block_bytes;
    a.segment_footers += b.segment_footers;
    a.segment_footer_bytes += b.segment_footer_bytes;
    a.data_blocks += b.data_blocks;
    a.data_block_bytes += b.data_block_bytes;
    a.footer_cache_hits += b.footer_cache_hits;
    a.block_cache_hits += b.block_cache_hits;
}

fn split_key(key: &str) -> Result<(usize, &str)> {
    let (i, rest) = key
        .split_once(':')
        .ok_or_else(|| Error::Validation(format!("range key {key} names no partition")))?;
    let i = i
        .parse::<usize>()
        .map_err(|_| Error::Validation(format!("range key {key} names no partition")))?;
    Ok((i, rest))
}
