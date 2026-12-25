use super::{slice, write, BinReader, BinWriter, RowState};
use serde_json::Value as Json;
use syncbase_core::mutation::*;
use syncbase_core::schema::*;
use syncbase_core::{query::compare_values, RowsFrameCursor, Value};

pub(crate) struct Append;
impl CommandHandler for Append {
    fn execute(
        &self,
        model: &str,
        id: &str,
        current: Option<&RowState>,
        payload: &Value,
    ) -> syncbase_core::Result<Vec<MutationOp>> {
        let prev = current
            .and_then(|v| v.scalar_field("title"))
            .and_then(Value::to_index_key)
            .unwrap_or_default();
        let value = Value::String(prev + &payload.to_index_key().unwrap_or_default());
        Ok(vec![MutationOp::Patch {
            model: model.into(),
            id: id.into(),
            fields: [("title".into(), value)].into(),
            sync_groups: None,
        }])
    }
}

fn mutation(r: &mut BinReader<'_>) -> Option<MutationOp> {
    let model = "m".to_string();
    let id = "id".to_string();
    let tag = r.read_u8().ok()?;
    let name = r.read_str().ok()?;
    let v = Value::decode(r).ok()?;
    let sync_groups = match r.read_u8().ok()? {
        0 => None,
        1 => Some(vec![]),
        _ => Some(vec!["z".into(), "a".into(), "a".into()]),
    };
    Some(match tag {
        0 => MutationOp::Put {
            model,
            id,
            fields: [(name, v)].into(),
            sync_groups: sync_groups.unwrap_or_default(),
        },
        1 => MutationOp::Patch {
            model,
            id,
            fields: [(name, v)].into(),
            sync_groups,
        },
        2 => MutationOp::Delete {
            model,
            id,
            sync_groups,
        },
        3 => MutationOp::CrdtUpdate {
            model,
            id,
            field: name,
            update: r.read_bytes().ok()?,
            sync_groups,
        },
        4 => MutationOp::CrdtCheckpoint {
            model,
            id,
            field: name,
            checkpoint: r.read_bytes().ok()?,
            covered_seq: r.read_u64().ok()?,
            sync_groups,
        },
        5 => MutationOp::Command {
            model,
            id,
            name,
            payload: v,
            sync_groups,
        },
        _ => return None,
    })
}

// schema_ir's two conversions are private. Keep these adapters in sync with
// schema_ir.rs:399-432 and delegate parsing and printing to serde_json.
fn from_json(j: Json) -> Value {
    match j {
        Json::Null => Value::Null,
        Json::Bool(v) => Value::Bool(v),
        Json::Number(v) => v
            .as_i64()
            .map(Value::I64)
            .unwrap_or_else(|| Value::F64(v.as_f64().unwrap())),
        Json::String(v) => Value::String(v),
        _ => Value::Json(j.to_string()),
    }
}

fn to_json(v: Value) -> Json {
    match v {
        Value::Null => Json::Null,
        Value::Bool(v) => v.into(),
        Value::I64(v) => v.into(),
        Value::F64(v) => v.into(),
        Value::String(v) => v.into(),
        Value::Bytes(b) => Json::String(b.iter().map(|x| format!("{x:02x}")).collect()),
        Value::Json(s) => serde_json::from_str(&s).unwrap_or(Json::String(s)),
    }
}

fn run(op: u32, data: &[u8]) -> Option<Vec<u8>> {
    let mut r = BinReader::new(data);
    let mut w = BinWriter::new();
    match op {
        0 => {
            let a = Value::decode(&mut r).ok()?;
            let b = Value::decode(&mut r).ok()?;
            w.write_u8((compare_values(&a, &b) as i8 + 1) as u8);
            a.encode(&mut w);
            w.write_bool(a.to_index_key().is_some());
            if let Some(s) = a.to_index_key() {
                w.write_str(&s);
            }
            w.write_str(&to_json(a.clone()).to_string());
            if let Value::F64(x) = a {
                let mut text = String::new();
                syncbase_core::value::write_number(&mut text, x);
                w.write_str(&text);
            }
        }
        1 => from_json(serde_json::from_slice(data).ok()?).encode(&mut w),
        2 => {
            let mut a = RowState::decode(&mut r).ok()?;
            let b = RowState::decode(&mut r).ok()?;
            a.merge_from(&b);
            a.encode(&mut w);
            w.write_bool(a.is_tombstone());
            w.write_bool(a.is_deleted());
            w.write_u64(a.max_field_seq());
            let packed = syncbase_core::RowBytes::encode(&a);
            let mut filter = syncbase_core::SyncFilter::default();
            filter.sync_groups.insert("g:1".into());
            w.write_bool(packed.allows_sync_groups(&filter));
            w.write_bool(packed.is_deleted());
            if let Some(v) = packed.scalar_field("title") {
                v.encode(&mut w);
            }
            if let Some(v) = a.scalar_field("title") {
                v.encode(&mut w);
            }
        }
        3 => {
            let mut c = RowsFrameCursor::new(data.to_vec()).ok()?;
            while c.remaining() != 0 {
                w.write_raw(&syncbase_core::encode_rows(
                    c.next_chunk(2).ok()?.iter().map(|(k, v)| (k, v)),
                ));
            }
        }
        4 => {
            let mut c = syncbase_core::CrdtFieldState::decode(&mut r).ok()?;
            let updates = syncbase_core::CrdtFieldState::decode(&mut r).ok()?;
            for (seq, bytes) in updates.updates {
                c.push_update(seq, bytes);
            }
            c.encode(&mut w);
        }
        5 => {
            for c in std::str::from_utf8(data).ok()?.chars() {
                w.write_bool(c.is_alphanumeric());
            }
            w.write_str(&std::str::from_utf8(data).ok()?.to_lowercase());
        }
        6 => {
            let text = r.read_str().ok()?;
            let query = r.read_str().ok()?;
            let (whole, prefix) = full_text_query_terms(&query, r.read_bool().ok()?);
            let (counts, n) = tokenize_full_text_counts(&text);
            w.write_u32(full_text_len(&text));
            w.write_u32(n);
            for (s, c) in counts {
                w.write_str(&s);
                w.write_u32(c);
            }
            w.write_bool(full_text_matches(
                &tokenize_full_text(&text),
                &whole,
                prefix.as_deref(),
            ));
            for s in whole {
                w.write_str(&s);
            }
            w.write_bool(prefix.is_some());
            if let Some(s) = prefix {
                w.write_str(&s);
            }
        }
        7 => {
            let mut schema = SchemaDescriptor::new();
            let fields = ["title", "n", "body"]
                .into_iter()
                .map(|name| FieldSchema {
                    name: name.into(),
                    field_type: FieldType::String,
                    indexed: name != "body",
                    lazy: false,
                    crdt_codec: None,
                    full_text: name == "title",
                })
                .collect();
            schema.add_model(ModelSchema {
                name: "m".into(),
                fields,
                load_strategy: LoadStrategy::Instant,
                allowed_sync_group_prefixes: vec![],
                indexes: vec![
                    IndexSchema {
                        name: "both".into(),
                        fields: vec!["title".into(), "n".into()],
                    },
                    IndexSchema {
                        name: "eq".into(),
                        fields: vec!["body".into()],
                    },
                ],
            });
            let name = r.read_str().ok()?;
            let row = RowState::decode(&mut r).ok()?;
            for (k, v) in schema.extract_index_keys("m", &row) {
                w.write_str(&k);
                w.write_str(&v);
            }
            for k in schema.extract_index_keys_for("m", &row, &name) {
                w.write_str(&k);
            }
        }
        8 => w.write_raw(&syncbase_core::wire::encode_wire(
            &syncbase_core::wire::decode_wire(data).ok()?,
        )),
        9 => {
            let codec = r.read_str().ok()?;
            let mut updates = Vec::new();
            for _ in 0..r.read_u8().ok()? {
                updates.push(r.read_bytes().ok()?);
            }
            w.write_raw(&syncbase_core::crdt::merge_builtin_crdt(&codec, &updates).ok()?);
        }
        10 => {
            let a = r.read_str().ok()?;
            let b = r.read_str().ok()?;
            let keys = syncbase_core::crdt::fractional_keys_between(
                (!a.is_empty()).then_some(&a),
                (!b.is_empty()).then_some(&b),
                r.read_u8().ok()? as usize,
            )
            .ok()?;
            for key in keys {
                w.write_str(&key);
            }
        }
        11 => {
            let mut buf = [0; 4];
            for c in std::str::from_utf8(data).ok()?.chars() {
                w.write_u8(
                    (syncbase_core::crdt::js_str_cmp(c.encode_utf8(&mut buf), "\u{e000}") as i8 + 1)
                        as u8,
                );
            }
        }
        12 | 13 => {
            let mut row = RowState::decode(&mut r).ok()?;
            let seq = r.read_u64().ok()?;
            let mut ops = vec![];
            for _ in 0..r.read_u8().ok()? {
                ops.push(mutation(&mut r)?);
            }
            if op == 13 {
                let mut registry = CommandRegistry::new();
                registry.register("append", Append);
                let batch = MutationOp::Batch {
                    model: "m".into(),
                    id: "id".into(),
                    ops,
                    sync_groups: Some(vec!["auth".into()]),
                };
                ops = registry
                    .expand(&batch, seq, &|_| Ok(Some(row.clone())))
                    .ok()?;
            }
            for op in ops {
                for field in apply_primitive_op(&mut row, seq, &op).ok()? {
                    w.write_str(&field);
                    w.write_u32(syncbase_core::subscription_hash("m", &field, "id"));
                }
            }
            row.encode(&mut w);
        }
        14 => {
            let codec = r.read_str().ok()?;
            let mut c = syncbase_core::CrdtFieldState::decode(&mut r).ok()?;
            let mut s = SchemaDescriptor::new();
            s.add_model(ModelSchema {
                name: "m".into(),
                load_strategy: LoadStrategy::Instant,
                indexes: vec![],
                allowed_sync_group_prefixes: vec![],
                fields: vec![FieldSchema {
                    name: "f".into(),
                    field_type: FieldType::Crdt,
                    indexed: false,
                    lazy: false,
                    crdt_codec: Some(codec),
                    full_text: false,
                }],
            });
            BuiltInCrdtMerger::new(&s).compact("m", "f", &mut c).ok()?;
            c.encode(&mut w);
        }
        15 | 16 => {
            use syncbase_core::schema_ir::*;
            let ir = SchemaIR::from_json(&r.read_str().ok()?).ok()?;
            w.write_u32(ir.min_client_version);
            if op == 15 {
                let current: Json = serde_json::from_str(&r.read_str().ok()?).ok()?;
                let payload: Json = serde_json::from_str(&r.read_str().ok()?).ok()?;
                for g in eval_sync_groups(&ir.model("m")?.sync_groups, &current) {
                    w.write_str(&g);
                }
                if let Some(patch) =
                    eval_declarative_command(&ir.command("cmd")?.op, Some(&current), &payload)
                        .ok()?
                {
                    w.write_str(&Json::Object(patch).to_string());
                }
            } else {
                let row = RowState::decode(&mut r).ok()?;
                if let Some((key, row)) = migrate_row(
                    syncbase_core::RowKey::new("m", "id"),
                    row,
                    1,
                    ir.schema_version,
                    &ir.migrations,
                )
                .ok()?
                {
                    key.encode(&mut w);
                    row.encode(&mut w);
                }
                let batch = MutationOp::Batch {
                    model: "m".into(),
                    id: "id".into(),
                    sync_groups: None,
                    ops: vec![mutation(&mut r)?, mutation(&mut r)?],
                };
                if let Some(op) =
                    migrate_mutation_op(batch, 1, ir.schema_version, &ir.migrations).ok()?
                {
                    op.row_key().encode(&mut w);
                    let mut target = RowState::default();
                    for name in apply_primitive_op(&mut target, 9, &op).ok()? {
                        w.write_str(&name);
                    }
                    target.encode(&mut w);
                }
            }
        }
        17 => epoch::run(&mut r, &mut w).ok()?,
        19 => crate::epoch::run(&mut r, &mut w).ok()?,
        18 => {
            let b: syncbase_core::epoch_wal::EpochWalBatch = serde_json::from_slice(data).ok()?;
            w.write_raw(&serde_json::to_vec(&b).ok()?);
        }
        _ => return None,
    }
    Some(w.into_bytes())
}

mod epoch {
    use super::{BinReader, BinWriter};
    use std::sync::atomic::{AtomicBool, Ordering};
    use syncbase_core::{epoch_wal::*, storage::*, Error, Result};

    struct Faults {
        inner: MemoryObjectStore,
        batch: AtomicBool,
        root: AtomicBool,
    }
    impl ObjectStore for Faults {
        fn put(&self, k: &str, v: Vec<u8>) -> Result<()> {
            self.inner.put(k, v)
        }
        fn get(&self, k: &str) -> Result<Vec<u8>> {
            self.inner.get(k)
        }
        fn get_range(&self, k: &str, o: u64, n: usize) -> Result<Vec<u8>> {
            self.inner.get_range(k, o, n)
        }
        fn len(&self, k: &str) -> Result<u64> {
            self.inner.len(k)
        }
        fn delete(&self, k: &str) -> Result<()> {
            self.inner.delete(k)
        }
        fn list_prefix(&self, k: &str) -> Result<Vec<String>> {
            self.inner.list_prefix(k)
        }
        fn get_if_modified(&self, k: &str, e: Option<&str>) -> Result<ConditionalGetResult> {
            self.inner.get_if_modified(k, e)
        }
        fn put_if(&self, k: &str, v: Vec<u8>, c: PutCondition) -> Result<String> {
            let e = self.inner.put_if(k, v, c)?;
            if (k.ends_with(".sbwal") && self.batch.swap(false, Ordering::Relaxed))
                || (k.ends_with("manifest.json") && self.root.swap(false, Ordering::Relaxed))
            {
                return Err(Error::Storage("lost response".into()));
            }
            Ok(e)
        }
    }
    pub fn run(r: &mut BinReader<'_>, w: &mut BinWriter) -> Result<()> {
        let flags = r.read_u8()?;
        let n = r.read_u8()? as u64;
        let flushed = r.read_u8()? as u64;
        let mut b: EpochWalBatch = serde_json::from_slice(&r.read_bytes()?)
            .map_err(|e| Error::Serialization(e.to_string()))?;
        if b.events.is_empty() {
            return Err(Error::Validation("no event".into()));
        }
        let wal = ObjectEpochWalStore::new(
            Faults {
                inner: MemoryObjectStore::new(),
                batch: (flags & 1 != 0).into(),
                root: false.into(),
            },
            "ws",
        );
        let s = wal.store();
        let a = acquire_lease(s, "a", "A", 0, 10)?;
        let other = acquire_lease(s, "b", "B", 1, 20)?;
        let held = acquire_ownership(s, "ws", &a.value, 0)?;
        w.write_bool(matches!(
            acquire_ownership(s, "ws", &other.value, 9),
            Err(Error::Conflict(_))
        ));
        let key = manifest_key("ws");
        let mut root = wal.takeover_fencing(&key, 1, 0, 0)?.manifest;
        for i in 1..=n + 2 {
            if i == n + 1 {
                continue;
            }
            b.batch_num = i;
            b.first_seq = i;
            b.last_seq = i;
            b.events[0].seq = i;
            wal.append(1, i, &b)?;
            wal.append(1, i, &b)?;
            let mut rival = b.clone();
            rival.batch_id.push('!');
            w.write_bool(matches!(
                wal.append(1, i, &rival),
                Err(Error::Fenced { .. })
            ));
        }
        root.value.flushed_seq = flushed;
        root.etag = swap_manifest(s, &key, &root.etag, &root.value)?;
        wal.trim(1, flushed)?;
        let owner = if flags & 2 != 0 {
            takeover_ownership(s, "ws", &other.value)?
        } else {
            acquire_ownership(s, "ws", &other.value, 10)?
        };
        w.write_bool(matches!(
            release_ownership(s, "ws", &held),
            Err(Error::Fenced { .. })
        ));
        s.root.store(flags & 4 != 0, Ordering::Relaxed);
        let result = wal.takeover_fencing(&key, owner.value.epoch, 1, flushed);
        w.write_bool(matches!(result, Err(Error::Storage(_))));
        let current = read_manifest(s, &key)?.unwrap();
        let t = wal.takeover_fencing(&key, 2, current.value.epoch, current.value.flushed_seq)?;
        w.write_u64(t.head_seq);
        w.write_u64(t.next_batch_num);
        for e in t.events {
            w.write_u64(e.seq);
        }
        w.write_bool(matches!(
            swap_manifest(s, &key, &root.etag, &root.value),
            Err(Error::Fenced { .. })
        ));
        w.write_bool(matches!(
            wal.trim_through_batch(1, n + 1),
            Err(Error::Fenced { .. })
        ));
        if flags & 8 != 0 {
            wal.purge_sealed_epochs(2)?;
        }
        release_ownership(s, "ws", &owner)?;
        release_lease(s, &a)?;
        for k in s.list_prefix("")? {
            w.write_str(&k);
            w.write_bytes(&s.get(&k)?);
        }
        Ok(())
    }
}

#[no_mangle]
pub unsafe extern "C" fn sb_values(
    op: u32,
    p: *const u8,
    n: usize,
    out: *mut u8,
    cap: usize,
) -> i64 {
    match run(op, slice(p, n)) {
        Some(bytes) => write(&bytes, out, cap),
        None => -1,
    }
}
