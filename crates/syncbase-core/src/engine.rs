use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::compaction::compact_segments;
use crate::error::Result;
use crate::manifest::{Manifest, SegmentMeta};
use crate::mutation::{
    apply_primitive_op, AppendOnlyCrdtMerger, CommandHandler, CommandRegistry, CommittedEvent,
    CrdtMerger, MutationOp, PendingMutation,
};
use crate::overlay::OptimisticOverlay;
use crate::protocol::{subscription_hash, AffectedRow, ServerBatch, SyncFilter};
use crate::schema::SchemaDescriptor;
use crate::segment::{
    PostingKey, SegmentBuilder, SegmentFooter, SegmentReader, DEFAULT_BLOCK_SIZE,
};
use crate::storage::{ObjectStore, WalStore};
use crate::value::{RowKey, RowState};

/// Unified storage + sync engine used on clients (WASM over OPFS) and servers
/// (DO SQLite hot WAL + R2 immutable segments, or standalone Tokio + S3).
pub struct SyncbaseEngine<O: ObjectStore, W: WalStore> {
    schema: SchemaDescriptor,
    objects: O,
    wal: W,
    manifest: Manifest,
    /// Unflushed confirmed rows since `manifest.flushed_seq`.
    memtable: BTreeMap<RowKey, RowState>,
    /// Cached segment footers keyed by segment id to avoid re-reading trailers.
    footer_cache: BTreeMap<String, SegmentFooter>,
    /// Optimistic local writes sitting on top of confirmed state.
    overlay: OptimisticOverlay,
    /// Registered semantic command handlers.
    commands: CommandRegistry,
    /// Loaded partial-index subscription hashes (FNV-1a 30-bit).
    loaded_partials: HashSet<u32>,
    /// Counter for deterministic segment ids.
    next_segment_num: u64,
}

impl<O: ObjectStore, W: WalStore> SyncbaseEngine<O, W> {
    /// Open or initialize an engine, loading the manifest and replaying any
    /// unflushed hot WAL entries into the confirmed memtable.
    pub fn open(schema: SchemaDescriptor, objects: O, wal: W) -> Result<Self> {
        let manifest = wal.load_manifest()?;
        let next_segment_num = manifest.segments.len() as u64 + 1;
        let mut engine = Self {
            schema,
            objects,
            wal,
            manifest,
            memtable: BTreeMap::new(),
            footer_cache: BTreeMap::new(),
            overlay: OptimisticOverlay::new(),
            commands: CommandRegistry::new(),
            loaded_partials: HashSet::new(),
            next_segment_num,
        };
        // Replay any WAL events newer than `flushed_seq`.
        let wal_events = engine.wal.read_from(engine.manifest.flushed_seq)?;
        for ev in wal_events {
            engine.apply_confirmed_event(&ev)?;
        }
        Ok(engine)
    }

    pub fn schema(&self) -> &SchemaDescriptor {
        &self.schema
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub fn head_seq(&self) -> u64 {
        self.manifest.head_seq
    }

    pub fn pending_mutations(&self) -> &[PendingMutation] {
        self.overlay.pending()
    }

    pub fn objects(&self) -> &O {
        &self.objects
    }

    pub fn wal(&self) -> &W {
        &self.wal
    }

    pub fn register_command(
        &mut self,
        name: impl Into<String>,
        handler: impl CommandHandler + 'static,
    ) {
        self.commands.register(name, handler);
    }

    /// Record that a `(model, index_name, key_value)` partial slice has been
    /// loaded into local storage, returning its 30-bit FNV-1a subscription hash.
    pub fn mark_partial_loaded(&mut self, model: &str, index_name: &str, key_value: &str) -> u32 {
        let h = subscription_hash(model, index_name, key_value);
        self.loaded_partials.insert(h);
        h
    }

    pub fn is_partial_loaded(&self, model: &str, index_name: &str, key_value: &str) -> bool {
        let h = subscription_hash(model, index_name, key_value);
        self.loaded_partials.contains(&h)
    }

    pub fn loaded_subscription_hashes(&self) -> Vec<u32> {
        let mut out: Vec<u32> = self.loaded_partials.iter().copied().collect();
        out.sort_unstable();
        out
    }

    /// Apply a local optimistic mutation immediately into the overlay.
    pub fn apply_local(
        &mut self,
        client_event_id: impl Into<String>,
        op: MutationOp,
    ) -> Result<(PendingMutation, Vec<AffectedRow>)> {
        let confirmed_head = self.manifest.head_seq;
        // Split borrows cleanly by cloning lookups via helper closure.
        let memtable = &self.memtable;
        let objects = &self.objects;
        let manifest = &self.manifest;
        let footer_cache = &self.footer_cache;

        let (pending, touched) = self.overlay.push_local(
            client_event_id.into(),
            op,
            confirmed_head,
            &self.commands,
            |key| get_confirmed_row(memtable, objects, manifest, footer_cache, key),
        )?;

        let affected = self.build_affected_rows(touched)?;
        Ok((pending, affected))
    }

    /// Apply an authoritative server batch atomically:
    /// 1. Commit server events into confirmed state + hot WAL.
    /// 2. Drop confirmed/rejected pending mutations by `client_event_id`.
    /// 3. Discard overlay and replay remaining pending mutations cleanly.
    /// 4. Return exact list of affected rows and fields for the reactive UI layer.
    pub fn apply_server_batch(&mut self, batch: &ServerBatch) -> Result<Vec<AffectedRow>> {
        let mut touched: BTreeMap<RowKey, BTreeSet<String>> = BTreeMap::new();
        let mut done_client_ids: BTreeSet<String> = BTreeSet::new();

        for rej in &batch.rejected {
            done_client_ids.insert(rej.client_event_id.clone());
        }

        let mut new_events = Vec::new();
        for ev in &batch.events {
            if let Some(cid) = &ev.client_event_id {
                done_client_ids.insert(cid.clone());
            }
            if ev.seq <= self.manifest.head_seq {
                continue;
            }
            let ev_touched = self.apply_confirmed_event(ev)?;
            for (k, fields) in ev_touched {
                touched.entry(k).or_default().extend(fields);
            }
            new_events.push(ev.clone());
        }

        if !new_events.is_empty() {
            self.wal.append(&new_events)?;
        }
        if batch.head_seq > self.manifest.head_seq {
            self.manifest.head_seq = batch.head_seq;
        }
        self.wal.save_manifest(&self.manifest)?;

        let confirmed_head = self.manifest.head_seq;
        let memtable = &self.memtable;
        let objects = &self.objects;
        let manifest = &self.manifest;
        let footer_cache = &self.footer_cache;

        let overlay_touched = self.overlay.rebase(
            &done_client_ids,
            confirmed_head,
            &self.commands,
            |key| get_confirmed_row(memtable, objects, manifest, footer_cache, key),
        )?;
        for (k, fields) in overlay_touched {
            touched.entry(k).or_default().extend(fields);
        }

        let affected = self.build_affected_rows(touched)?;
        Ok(affected)
    }

    /// Merge snapshot rows from a bootstrap or partial load into confirmed state
    /// (even when their `updated_seq <= head_seq`), then rebase any pending overlay.
    pub fn hydrate_rows(
        &mut self,
        rows: &[(RowKey, RowState)],
        head_seq: Option<u64>,
    ) -> Result<Vec<AffectedRow>> {
        let mut touched: BTreeMap<RowKey, BTreeSet<String>> = BTreeMap::new();
        for (key, row) in rows {
            if !self.memtable.contains_key(key) {
                let base = get_confirmed_row(
                    &self.memtable,
                    &self.objects,
                    &self.manifest,
                    &self.footer_cache,
                    key,
                )?
                .unwrap_or_default();
                self.memtable.insert(key.clone(), base);
            }
            let entry = self.memtable.get_mut(key).unwrap();
            entry.merge_from(row);
            let fset = touched.entry(key.clone()).or_default();
            for f in row.fields.keys() {
                fset.insert(f.clone());
            }
            if row.deleted_at.is_some() {
                fset.insert("__deleted".to_string());
            }
        }
        if let Some(seq) = head_seq {
            if seq > self.manifest.head_seq {
                self.manifest.head_seq = seq;
            }
        }
        self.wal.save_manifest(&self.manifest)?;

        if self.overlay.pending_len() > 0 {
            let confirmed_head = self.manifest.head_seq;
            let memtable = &self.memtable;
            let objects = &self.objects;
            let manifest = &self.manifest;
            let footer_cache = &self.footer_cache;
            let overlay_touched = self.overlay.rebase(
                &BTreeSet::new(),
                confirmed_head,
                &self.commands,
                |key| get_confirmed_row(memtable, objects, manifest, footer_cache, key),
            )?;
            for (k, fields) in overlay_touched {
                touched.entry(k).or_default().extend(fields);
            }
        }

        self.build_affected_rows(touched)
    }

    /// Commit a server-side mutation directly (used by the Sequencer), assigning
    /// the next global `seq`, expanding any semantic command, appending to WAL,
    /// and returning the `CommittedEvent`.
    pub fn commit_authoritative(
        &mut self,
        client_event_id: Option<String>,
        op: MutationOp,
    ) -> Result<CommittedEvent> {
        let seq = self.manifest.head_seq + 1;
        let ev = CommittedEvent {
            seq,
            client_event_id,
            op,
        };
        self.apply_confirmed_event(&ev)?;
        self.wal.append(std::slice::from_ref(&ev))?;
        self.wal.save_manifest(&self.manifest)?;
        Ok(ev)
    }

    /// Flush the confirmed memtable to an immutable L0 segment in `ObjectStore`,
    /// update the manifest, and trim the hot WAL.
    pub fn flush_l0(&mut self) -> Result<Option<SegmentMeta>> {
        if self.memtable.is_empty() {
            return Ok(None);
        }
        let seg_id = format!(
            "seg-l0-{:06}-s{}",
            self.next_segment_num, self.manifest.head_seq
        );
        self.next_segment_num += 1;

        let builder = SegmentBuilder::new(DEFAULT_BLOCK_SIZE);
        let (bytes, meta) = builder.build(&seg_id, 0, &self.memtable, &self.schema);
        self.objects.put(&seg_id, bytes)?;

        let footer = SegmentReader::read_footer(&self.objects, &seg_id)?;
        self.footer_cache.insert(seg_id.clone(), footer);

        let flushed_seq = self.manifest.head_seq;
        self.manifest.add_flushed_segment(meta.clone(), flushed_seq);
        self.wal.save_manifest(&self.manifest)?;
        self.wal.trim_up_to(flushed_seq)?;
        self.memtable.clear();
        Ok(Some(meta))
    }

    /// Import a pre-built segment (e.g. a server-built bootstrap slice downloaded
    /// from R2/edge cache) directly into local storage and manifest.
    pub fn import_segment(&mut self, bytes: Vec<u8>, segment_id: impl Into<String>, level: u8) -> Result<SegmentMeta> {
        let seg_id = segment_id.into();
        let byte_size = bytes.len() as u64;
        self.objects.put(&seg_id, bytes)?;
        let footer = SegmentReader::read_footer(&self.objects, &seg_id)?;
        let min_key = footer.data_blocks.first().map(|b| b.min_key.clone());
        let max_key = footer.data_blocks.last().map(|b| b.max_key.clone());
        let meta = SegmentMeta {
            id: seg_id.clone(),
            level,
            min_seq: footer.min_seq,
            max_seq: footer.max_seq,
            min_key,
            max_key,
            byte_size,
            row_count: footer.row_count,
            sync_groups: footer.sync_groups.clone(),
        };
        self.footer_cache.insert(seg_id, footer);
        self.manifest.add_flushed_segment(meta.clone(), meta.max_seq);
        self.wal.save_manifest(&self.manifest)?;
        Ok(meta)
    }

    /// Run streaming k-way compaction across all active segments into a single
    /// level-1 segment and atomically swap the manifest.
    pub fn compact_all(
        &mut self,
        tombstone_watermark: u64,
        crdt_merger: Option<&dyn CrdtMerger>,
    ) -> Result<Option<SegmentMeta>> {
        if self.manifest.segments.len() < 2 {
            return Ok(None);
        }
        let expected_gen = self.manifest.generation;
        let remove_ids: Vec<String> = self.manifest.segments.iter().map(|s| s.id.clone()).collect();
        let out_id = format!(
            "seg-l1-{:06}-g{}",
            self.next_segment_num,
            expected_gen + 1
        );
        self.next_segment_num += 1;

        let default_merger = AppendOnlyCrdtMerger;
        let merger: &dyn CrdtMerger = crdt_merger.unwrap_or(&default_merger);

        let (bytes, meta) = compact_segments(
            &self.objects,
            &remove_ids,
            &self.schema,
            tombstone_watermark,
            merger,
            &out_id,
            1,
        )?;
        self.objects.put(&out_id, bytes)?;
        let footer = SegmentReader::read_footer(&self.objects, &out_id)?;
        self.footer_cache.insert(out_id.clone(), footer);

        self.manifest.apply_compaction(
            expected_gen,
            &remove_ids,
            vec![meta.clone()],
            Some(tombstone_watermark),
        )?;
        self.wal.save_manifest(&self.manifest)?;

        for old_id in &remove_ids {
            let _ = self.objects.delete(old_id);
            self.footer_cache.remove(old_id);
        }

        // Rebuild any active optimistic overlay on top of the newly compacted
        // confirmed state (e.g. so compacted CRDT checkpoints are immediately visible).
        if self.overlay.pending_len() > 0 {
            let confirmed_head = self.manifest.head_seq;
            let memtable = &self.memtable;
            let objects = &self.objects;
            let manifest = &self.manifest;
            let footer_cache = &self.footer_cache;
            self.overlay.rebase(
                &BTreeSet::new(),
                confirmed_head,
                &self.commands,
                |key| get_confirmed_row(memtable, objects, manifest, footer_cache, key),
            )?;
        }

        Ok(Some(meta))
    }

    /// Read a row by `(model, id)`, merging confirmed state + optimistic overlay.
    /// Returns `None` if absent or tombstoned.
    pub fn get(&self, model: &str, id: &str) -> Result<Option<RowState>> {
        let key = RowKey::new(model, id);
        let row = self.get_raw(&key)?;
        Ok(row.filter(|r| !r.is_deleted()))
    }

    /// Batch point lookup for multiple ids of a model.
    pub fn get_many(&self, model: &str, ids: &[String]) -> Result<Vec<(String, RowState)>> {
        let mut out = Vec::new();
        for id in ids {
            if let Some(row) = self.get(model, id)? {
                out.push((id.clone(), row));
            }
        }
        Ok(out)
    }

    /// Scan all live rows for a model (optionally filtered by a `SyncFilter`).
    pub fn scan_model(
        &self,
        model: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let mut merged: BTreeMap<RowKey, RowState> = BTreeMap::new();

        // 1. Segments oldest-to-newest so newer overrides older cleanly.
        let mut segs: Vec<&SegmentMeta> = self.manifest.segments.iter().collect();
        segs.sort_by(|a, b| b.level.cmp(&a.level).then_with(|| a.max_seq.cmp(&b.max_seq)));
        for seg in segs {
            let footer = self.load_footer(&seg.id)?;
            for (k, v) in SegmentReader::scan_model(&self.objects, &seg.id, &footer, model)? {
                merged
                    .entry(k)
                    .and_modify(|existing| existing.merge_from(&v))
                    .or_insert(v);
            }
        }

        // 2. Confirmed memtable.
        for (k, v) in &self.memtable {
            if k.model == model {
                merged
                    .entry(k.clone())
                    .and_modify(|existing| existing.merge_from(v))
                    .or_insert_with(|| v.clone());
            }
        }

        // 3. Optimistic overlay (already materialized on top of base).
        for (k, v) in self.overlay.overlay_rows() {
            if k.model == model {
                merged.insert(k.clone(), v.clone());
            }
        }

        Ok(merged
            .into_iter()
            .filter(|(_, r)| {
                !r.is_deleted()
                    && filter
                        .map(|f| f.allows_sync_groups(&r.sync_groups))
                        .unwrap_or(true)
            })
            .collect())
    }

    /// Equality scan using posting-list index blocks in segments plus live
    /// verification against memtable and optimistic overlay.
    pub fn scan_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<Vec<(RowKey, RowState)>> {
        let mut candidate_keys: BTreeSet<RowKey> = BTreeSet::new();
        let pk = PostingKey::index(model, index_name, key_value);

        for seg in &self.manifest.segments {
            let footer = self.load_footer(&seg.id)?;
            for rk in SegmentReader::scan_posting(&self.objects, &seg.id, &footer, &pk)? {
                candidate_keys.insert(rk);
            }
        }
        for (k, r) in &self.memtable {
            if k.model == model
                && self
                    .schema
                    .extract_index_keys(model, r)
                    .iter()
                    .any(|(n, v)| n == index_name && v == key_value)
            {
                candidate_keys.insert(k.clone());
            }
        }
        for (k, r) in self.overlay.overlay_rows() {
            if k.model == model
                && self
                    .schema
                    .extract_index_keys(model, r)
                    .iter()
                    .any(|(n, v)| n == index_name && v == key_value)
            {
                candidate_keys.insert(k.clone());
            }
        }

        let mut results = Vec::new();
        for key in candidate_keys {
            let Some(row) = self.get(&key.model, &key.id)? else {
                continue;
            };
            // Re-verify the index predicate against the latest merged state
            // (a newer segment, memtable, or overlay may have changed the field).
            let matches = self
                .schema
                .extract_index_keys(&key.model, &row)
                .iter()
                .any(|(n, v)| n == index_name && v == key_value);
            if !matches {
                continue;
            }
            if let Some(f) = filter {
                if !f.allows_sync_groups(&row.sync_groups) {
                    continue;
                }
            }
            results.push((key, row));
        }
        Ok(results)
    }

    pub fn count_index(
        &self,
        model: &str,
        index_name: &str,
        key_value: &str,
        filter: Option<&SyncFilter>,
    ) -> Result<usize> {
        Ok(self.scan_index(model, index_name, key_value, filter)?.len())
    }

    fn apply_confirmed_event(
        &mut self,
        ev: &CommittedEvent,
    ) -> Result<BTreeMap<RowKey, BTreeSet<String>>> {
        let expanded: Vec<MutationOp> = match &ev.op {
            MutationOp::Command {
                name,
                model,
                id,
                payload,
                ..
            } => {
                let key = RowKey::new(model.clone(), id.clone());
                let current = get_confirmed_row(
                    &self.memtable,
                    &self.objects,
                    &self.manifest,
                    &self.footer_cache,
                    &key,
                )?;
                self.commands
                    .execute(name, model, id, current.as_ref(), payload)?
            }
            other => vec![other.clone()],
        };

        let mut touched: BTreeMap<RowKey, BTreeSet<String>> = BTreeMap::new();
        for prim in &expanded {
            let key = prim.row_key();
            if !self.memtable.contains_key(&key) {
                let existing = get_confirmed_row(
                    &self.memtable,
                    &self.objects,
                    &self.manifest,
                    &self.footer_cache,
                    &key,
                )?
                .unwrap_or_default();
                self.memtable.insert(key.clone(), existing);
            }
            let row = self.memtable.get_mut(&key).unwrap();
            let changed = apply_primitive_op(row, ev.seq, prim)?;
            touched.entry(key).or_default().extend(changed);
        }

        if ev.seq > self.manifest.head_seq {
            self.manifest.head_seq = ev.seq;
        }
        Ok(touched)
    }

    fn get_raw(&self, key: &RowKey) -> Result<Option<RowState>> {
        if let Some(ov) = self.overlay.get(key) {
            return Ok(Some(ov.clone()));
        }
        get_confirmed_row(
            &self.memtable,
            &self.objects,
            &self.manifest,
            &self.footer_cache,
            key,
        )
    }

    fn load_footer(&self, seg_id: &str) -> Result<SegmentFooter> {
        if let Some(f) = self.footer_cache.get(seg_id) {
            return Ok(f.clone());
        }
        SegmentReader::read_footer(&self.objects, seg_id)
    }

    fn build_affected_rows(
        &self,
        touched: BTreeMap<RowKey, BTreeSet<String>>,
    ) -> Result<Vec<AffectedRow>> {
        let mut out = Vec::with_capacity(touched.len());
        for (key, fields) in touched {
            let deleted = self.get_raw(&key)?.map(|r| r.is_deleted()).unwrap_or(true);
            out.push(AffectedRow {
                key,
                changed_fields: fields.into_iter().collect(),
                deleted,
            });
        }
        Ok(out)
    }
}

fn get_confirmed_row<O: ObjectStore>(
    memtable: &BTreeMap<RowKey, RowState>,
    objects: &O,
    manifest: &Manifest,
    footer_cache: &BTreeMap<String, SegmentFooter>,
    key: &RowKey,
) -> Result<Option<RowState>> {
    let mut acc: Option<RowState> = None;

    // Merge segments oldest-to-newest so per-field LWW and CRDT updates combine properly.
    let mut segs: Vec<&SegmentMeta> = manifest.segments.iter().collect();
    segs.sort_by(|a, b| b.level.cmp(&a.level).then_with(|| a.max_seq.cmp(&b.max_seq)));

    for seg in segs {
        if let (Some(min_k), Some(max_k)) = (&seg.min_key, &seg.max_key) {
            if key < min_k || key > max_k {
                continue;
            }
        }
        let footer = match footer_cache.get(&seg.id) {
            Some(f) => f.clone(),
            None => SegmentReader::read_footer(objects, &seg.id)?,
        };
        if let Some(row) = SegmentReader::get(objects, &seg.id, &footer, key)? {
            match &mut acc {
                None => acc = Some(row),
                Some(existing) => existing.merge_from(&row),
            }
        }
    }

    if let Some(mem) = memtable.get(key) {
        match &mut acc {
            None => acc = Some(mem.clone()),
            Some(existing) => existing.merge_from(mem),
        }
    }

    Ok(acc)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutation::CommandHandler;
    use crate::protocol::RejectedEvent;
    use crate::schema::{FieldSchema, FieldType, LoadStrategy, ModelSchema};
    use crate::storage::{MemoryObjectStore, MemoryWalStore};
    use crate::value::{CrdtFieldState, FieldValue, Value};

    fn test_schema() -> SchemaDescriptor {
        let mut s = SchemaDescriptor::new();
        s.add_model(ModelSchema {
            name: "Todo".into(),
            load_strategy: LoadStrategy::Partial,
            fields: vec![
                FieldSchema {
                    name: "title".into(),
                    field_type: FieldType::String,
                    indexed: false,
                    lazy: false,
                },
                FieldSchema {
                    name: "teamId".into(),
                    field_type: FieldType::String,
                    indexed: true,
                    lazy: false,
                },
                FieldSchema {
                    name: "votes".into(),
                    field_type: FieldType::Number,
                    indexed: false,
                    lazy: false,
                },
                FieldSchema {
                    name: "body".into(),
                    field_type: FieldType::Crdt,
                    indexed: false,
                    lazy: true,
                },
            ],
            indexes: vec![],
            allowed_sync_group_prefixes: vec!["team:".into()],
        });
        s
    }

    struct IncrementVotes;

    impl CommandHandler for IncrementVotes {
        fn execute(
            &self,
            model: &str,
            id: &str,
            current: Option<&RowState>,
            payload: &Value,
        ) -> Result<Vec<MutationOp>> {
            let delta = match payload {
                Value::I64(n) => *n,
                _ => 1,
            };
            let prev = current
                .and_then(|r| r.scalar_field("votes"))
                .and_then(|v| match v {
                    Value::I64(n) => Some(*n),
                    _ => None,
                })
                .unwrap_or(0);
            let mut fields = BTreeMap::new();
            fields.insert("votes".into(), Value::I64(prev + delta));
            Ok(vec![MutationOp::Patch {
                model: model.to_string(),
                id: id.to_string(),
                fields,
                sync_groups: None,
            }])
        }
    }

    struct ConcatCrdtMerger;
    impl CrdtMerger for ConcatCrdtMerger {
        fn compact(&self, _model: &str, _field: &str, state: &mut CrdtFieldState) -> Result<()> {
            for (_, bytes) in state.updates.drain(..) {
                state.checkpoint.extend_from_slice(&bytes);
            }
            Ok(())
        }
    }

    #[test]
    fn segment_flush_range_read_posting_index_and_compaction() {
        let mut engine =
            SyncbaseEngine::open(test_schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();

        let mut f1 = BTreeMap::new();
        f1.insert("title".into(), Value::String("Ship segments".into()));
        f1.insert("teamId".into(), Value::String("eng".into()));
        f1.insert("votes".into(), Value::I64(1));
        engine
            .commit_authoritative(
                Some("c1".into()),
                MutationOp::Put {
                    model: "Todo".into(),
                    id: "t1".into(),
                    fields: f1,
                    sync_groups: vec!["team:eng".into()],
                },
            )
            .unwrap();

        let mut f2 = BTreeMap::new();
        f2.insert("title".into(), Value::String("Design icons".into()));
        f2.insert("teamId".into(), Value::String("design".into()));
        engine
            .commit_authoritative(
                Some("c2".into()),
                MutationOp::Put {
                    model: "Todo".into(),
                    id: "t2".into(),
                    fields: f2,
                    sync_groups: vec!["team:design".into()],
                },
            )
            .unwrap();

        // Flush L0 segment #1.
        let seg1 = engine.flush_l0().unwrap().expect("seg1 flushed");
        assert_eq!(seg1.row_count, 2);

        // Patch t1 title and delete t2, then flush L0 segment #2.
        let mut patch = BTreeMap::new();
        patch.insert("title".into(), Value::String("Ship segments v2".into()));
        engine
            .commit_authoritative(
                None,
                MutationOp::Patch {
                    model: "Todo".into(),
                    id: "t1".into(),
                    fields: patch,
                    sync_groups: None,
                },
            )
            .unwrap();
        engine
            .commit_authoritative(
                None,
                MutationOp::Delete {
                    model: "Todo".into(),
                    id: "t2".into(),
                    sync_groups: None,
                },
            )
            .unwrap();
        let seg2 = engine.flush_l0().unwrap().expect("seg2 flushed");
        assert_eq!(seg2.row_count, 2);

        // Verify range-read lookup across both segments.
        let t1 = engine.get("Todo", "t1").unwrap().unwrap();
        assert_eq!(
            t1.scalar_field("title"),
            Some(&Value::String("Ship segments v2".into()))
        );
        assert_eq!(t1.scalar_field("votes"), Some(&Value::I64(1)));
        assert!(engine.get("Todo", "t2").unwrap().is_none());

        // Verify posting-list FK scan + sync group filter.
        let mut filter = SyncFilter::default();
        filter.sync_groups.insert("team:eng".into());
        let eng_todos = engine
            .scan_index("Todo", "teamId", "eng", Some(&filter))
            .unwrap();
        assert_eq!(eng_todos.len(), 1);
        assert_eq!(eng_todos[0].0.id, "t1");

        // Compact all segments with watermark high enough to prune t2 tombstone.
        let compacted = engine
            .compact_all(engine.head_seq(), None)
            .unwrap()
            .expect("compacted");
        assert_eq!(compacted.level, 1);
        assert_eq!(compacted.row_count, 1);
        assert_eq!(engine.manifest().segments.len(), 1);
        assert_eq!(
            engine.get("Todo", "t1").unwrap().unwrap().scalar_field("title"),
            Some(&Value::String("Ship segments v2".into()))
        );
    }

    #[test]
    fn optimistic_rebase_semantic_commands_and_crdt_merge() {
        let mut engine =
            SyncbaseEngine::open(test_schema(), MemoryObjectStore::new(), MemoryWalStore::new())
                .unwrap();
        engine.register_command("incrementVotes", IncrementVotes);

        // Initial authoritative row at seq 1.
        let mut f = BTreeMap::new();
        f.insert("title".into(), Value::String("Initial".into()));
        f.insert("votes".into(), Value::I64(10));
        engine
            .apply_server_batch(&ServerBatch {
                head_seq: 1,
                rejected: vec![],
                events: vec![CommittedEvent {
                    seq: 1,
                    client_event_id: None,
                    op: MutationOp::Put {
                        model: "Todo".into(),
                        id: "t1".into(),
                        fields: f,
                        sync_groups: vec!["team:eng".into()],
                    },
                }],
            })
            .unwrap();

        // Client runs two optimistic ops:
        // 1) semantic command incrementVotes(+3) -> sees 13 locally
        // 2) CRDT delta b"local-"
        // 3) a write that the server will reject
        engine
            .apply_local(
                "local-1",
                MutationOp::Command {
                    name: "incrementVotes".into(),
                    model: "Todo".into(),
                    id: "t1".into(),
                    payload: Value::I64(3),
                    sync_groups: None,
                },
            )
            .unwrap();
        engine
            .apply_local(
                "local-2",
                MutationOp::CrdtUpdate {
                    model: "Todo".into(),
                    id: "t1".into(),
                    field: "body".into(),
                    update: b"local-".to_vec(),
                    sync_groups: None,
                },
            )
            .unwrap();
        let mut bad_patch = BTreeMap::new();
        bad_patch.insert("title".into(), Value::String("Unauthorized".into()));
        engine
            .apply_local(
                "local-bad",
                MutationOp::Patch {
                    model: "Todo".into(),
                    id: "t1".into(),
                    fields: bad_patch,
                    sync_groups: None,
                },
            )
            .unwrap();

        let optimistic = engine.get("Todo", "t1").unwrap().unwrap();
        assert_eq!(optimistic.scalar_field("votes"), Some(&Value::I64(13)));
        assert_eq!(
            optimistic.scalar_field("title"),
            Some(&Value::String("Unauthorized".into()))
        );

        // Server pushes another user's incrementVotes(+5), a remote CRDT update b"remote-",
        // and rejects "local-bad", while "local-1" and "local-2" are still in flight.
        engine
            .apply_server_batch(&ServerBatch {
                head_seq: 3,
                rejected: vec![RejectedEvent {
                    client_event_id: "local-bad".into(),
                    reason: "forbidden".into(),
                }],
                events: vec![
                    CommittedEvent {
                        seq: 2,
                        client_event_id: Some("other-user-1".into()),
                        op: MutationOp::Command {
                            name: "incrementVotes".into(),
                            model: "Todo".into(),
                            id: "t1".into(),
                            payload: Value::I64(5),
                            sync_groups: None,
                        },
                    },
                    CommittedEvent {
                        seq: 3,
                        client_event_id: Some("other-user-2".into()),
                        op: MutationOp::CrdtUpdate {
                            model: "Todo".into(),
                            id: "t1".into(),
                            field: "body".into(),
                            update: b"remote-".to_vec(),
                            sync_groups: None,
                        },
                    },
                ],
            })
            .unwrap();

        // After rebase:
        // - votes = 10 + 5 (server) + 3 (replayed semantic command!) = 18
        // - title reverted cleanly back to "Initial" because local-bad was rejected
        // - CRDT body contains BOTH remote- and local- deltas!
        let rebased = engine.get("Todo", "t1").unwrap().unwrap();
        assert_eq!(rebased.scalar_field("votes"), Some(&Value::I64(18)));
        assert_eq!(
            rebased.scalar_field("title"),
            Some(&Value::String("Initial".into()))
        );
        match &rebased.fields.get("body").unwrap().value {
            FieldValue::Crdt(crdt) => {
                assert_eq!(crdt.updates.len(), 2);
                assert_eq!(crdt.updates[0].1, b"remote-");
                assert_eq!(crdt.updates[1].1, b"local-");
            }
            other => panic!("expected CRDT field, got {other:?}"),
        }

        // Flush + second flush + compact with ConcatCrdtMerger collapses CRDT updates into checkpoint.
        engine.flush_l0().unwrap();
        engine
            .apply_server_batch(&ServerBatch {
                head_seq: 4,
                rejected: vec![],
                events: vec![CommittedEvent {
                    seq: 4,
                    client_event_id: Some("local-2".into()),
                    op: MutationOp::CrdtUpdate {
                        model: "Todo".into(),
                        id: "t1".into(),
                        field: "body".into(),
                        update: b"local-".to_vec(),
                        sync_groups: None,
                    },
                }],
            })
            .unwrap();
        engine.flush_l0().unwrap();
        engine.compact_all(0, Some(&ConcatCrdtMerger)).unwrap();

        let after_compact = engine.get("Todo", "t1").unwrap().unwrap();
        match &after_compact.fields.get("body").unwrap().value {
            FieldValue::Crdt(crdt) => {
                assert_eq!(crdt.checkpoint, b"remote-local-");
                assert!(crdt.updates.is_empty());
            }
            other => panic!("expected CRDT field, got {other:?}"),
        }
    }

    #[test]
    fn subscription_hash_is_30_bits_and_deterministic() {
        let h1 = subscription_hash("Todo", "teamId", "team-1");
        let h2 = subscription_hash("Todo", "teamId", "team-1");
        let h3 = subscription_hash("Todo", "teamId", "team-2");
        assert_eq!(h1, h2);
        assert_ne!(h1, h3);
        assert!(h1 <= 0x3fff_ffff);
        assert!(h3 <= 0x3fff_ffff);
    }
}
