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
//! - **Totals and counts** are sums (minus keys returned by two partitions).
//! - **Aggregates** fold the matched rows of every partition together, in
//!   row key order, with the same fold as one execution.
//!
//! Requests are routed by key: partition `i` (its position) asks for
//! `"<i>:<key>"`, where `<key>` is what [`IndexExecution`] names (a segment
//! id or `index/<id>.sbidx`).

use std::collections::{BTreeMap, HashMap};

use super::{
    BlockRequest, FooterCache, IndexExecution, IndexExplain, IndexOutput, IoStats, RawPage,
    ScoreStats, Step, Tail, TailRow,
};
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
    finished: bool,
    failed: bool,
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
            finished: false,
            failed: false,
        })
    }

    /// Add partition `id` (unique) with its engine manifest and tail rows.
    pub fn add_partition(
        &mut self,
        id: &str,
        manifest: &Manifest,
        tail: Vec<TailRow>,
        cache: &FooterCache,
    ) -> Result<()> {
        if self.parts.iter().any(|p| p.id == id) {
            return Err(Error::Validation(format!("partition {id} added twice")));
        }
        let tail = Tail::from_rows(&self.schema, &self.spec.model, tail);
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
        .raw();
        self.parts.push(Part {
            id: id.to_string(),
            exec,
            out: None,
            page: None,
        });
        Ok(())
    }

    /// The spec partition `id` runs for a hit query: the first
    /// `offset + limit` hits before projection, after the cursor, scored
    /// with the partition's statistics from the cursor.
    fn part_spec(&self, id: &str) -> QuerySpec {
        let mut s = self.spec.clone();
        let offset = s.offset.take().unwrap_or(0);
        s.limit = s.limit.map(|l| l.saturating_add(offset));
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
        let mut need = Vec::new();
        for (i, part) in self.parts.iter_mut().enumerate() {
            if part.out.is_some() {
                if per_part.contains_key(&i) {
                    return Err(Error::Validation(format!(
                        "supplied range for finished partition {i}"
                    )));
                }
                continue;
            }
            match part.exec.step(per_part.remove(&i).unwrap_or_default())? {
                Step::Done(out) => {
                    part.page = part.exec.take_raw_page();
                    part.out = Some(out);
                }
                Step::Need(reqs) => need.extend(reqs.into_iter().map(|r| BlockRequest {
                    key: format!("{i}:{}", r.key),
                    offset: r.offset,
                    len: r.len,
                })),
            }
        }
        if !need.is_empty() {
            return Ok(Step::Need(need));
        }
        self.merge().map(Step::Done)
    }

    fn merge(&mut self) -> Result<PartitionedOutput> {
        match self.kind {
            PartitionedKind::Count => {
                let mut n = 0u64;
                for p in &mut self.parts {
                    n += p.out.take().expect("finished").into_count()?;
                }
                self.returned = Some(n);
                Ok(PartitionedOutput::Count(n))
            }
            PartitionedKind::Aggregate => {
                let mut rows: Vec<(RowKey, RowState)> = Vec::new();
                for p in &mut self.parts {
                    rows.extend(p.out.take().expect("finished").into_rows()?);
                }
                rows.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.updated_seq.cmp(&a.1.updated_seq)));
                rows.dedup_by(|later, earlier| later.0 == earlier.0);
                let agg = self.spec.aggregate.as_ref().expect("checked in new");
                let res = fold_aggregate(&rows, agg, &self.limits)?;
                self.returned = Some(res.groups.len() as u64);
                Ok(PartitionedOutput::Aggregate(res))
            }
            PartitionedKind::Query => {
                let res = self.merge_pages()?;
                self.returned = Some(res.hits.len() as u64);
                Ok(PartitionedOutput::Query(res))
            }
        }
    }

    fn merge_pages(&mut self) -> Result<QueryResult> {
        let sort = self.spec.sort.clone();
        let mut rows: Vec<ScoredRow> = Vec::new();
        let mut matched = 0u64;
        let mut more = false;
        let mut stats: BTreeMap<String, ScoreStats> = BTreeMap::new();
        for p in &mut self.parts {
            let page = p.page.take().ok_or_else(|| {
                Error::Validation("partition query finished without a page".into())
            })?;
            matched += page.matched;
            more |= page.has_next;
            if let Some(s) = page.stats {
                stats.insert(p.id.clone(), s);
            }
            rows.extend(page.rows);
        }
        // A key live in two partitions (a row moving between them): keep
        // its newest version.
        if self.parts.len() > 1 {
            let mut newest: HashMap<String, u64> = HashMap::new();
            for r in &rows {
                let e = newest.entry(r.id.clone()).or_insert(0);
                *e = (*e).max(r.row.updated_seq);
            }
            let mut kept: HashMap<String, bool> = HashMap::new();
            let before = rows.len();
            rows.retain(|r| {
                let keep = newest[&r.id] == r.row.updated_seq && !kept.contains_key(&r.id);
                if keep {
                    kept.insert(r.id.clone(), true);
                }
                keep
            });
            matched = matched.saturating_sub((before - rows.len()) as u64);
        }
        rows.sort_by(|a, b| {
            compare_sort_tuples(&a.sort_values, &a.id, &b.sort_values, &b.id, &sort)
        });
        // Every partition returned its first `offset + limit` hits: more
        // follow the merged page when the merged hits run past it, or when a
        // partition had more than it returned.
        let offset = self.spec.offset.unwrap_or(0);
        let mut page: Vec<ScoredRow> = rows.into_iter().skip(offset).collect();
        let mut has_next = more && self.spec.limit.is_some();
        if let Some(l) = self.spec.limit {
            if page.len() > l {
                page.truncate(l);
                has_next = true;
            }
        }
        let next_cursor = if has_next {
            page.last().map(|last| {
                let single = self.parts.len() == 1;
                QueryCursor {
                    version: 1,
                    model: self.spec.model.clone(),
                    binding_hash: query_binding_hash(&self.spec),
                    sort_values: last.sort_values.clone(),
                    last_id: last.id.clone(),
                    score_stats: if single {
                        stats.values().next().cloned()
                    } else {
                        None
                    },
                    partition_score_stats: if single { BTreeMap::new() } else { stats },
                }
            })
        } else {
            None
        };
        let total = self.spec.include_total.then_some(matched as usize);
        let select = self.spec.select.clone();
        let hits = page
            .into_iter()
            .map(|r| materialize_hit(r, select.as_deref()))
            .collect();
        Ok(QueryResult {
            hits,
            total,
            has_next,
            next_cursor,
        })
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
        e.done = self.finished;
        if let Some(n) = self.returned {
            e.counts.rows_returned = n;
        }
        e
    }

    /// The footers partition `i` decoded, to keep for later executions.
    pub fn footer_cache(&self, i: usize) -> Option<&FooterCache> {
        self.parts.get(i).map(|p| p.exec.footer_cache())
    }

    pub fn partitions(&self) -> usize {
        self.parts.len()
    }
}

fn add_io(a: &mut IoStats, b: &IoStats) {
    a.requests += b.requests;
    a.bytes += b.bytes;
    a.objects += b.objects;
    a.index_trailers += b.index_trailers;
    a.index_footers += b.index_footers;
    a.index_footer_bytes += b.index_footer_bytes;
    a.index_blocks += b.index_blocks;
    a.index_block_bytes += b.index_block_bytes;
    a.segment_trailers += b.segment_trailers;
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
