//! CRDT fields in live updates (RFC 0004 section 8.6): a row the tab holds
//! gets its CRDT fields as deltas (the updates it lacks, the indexes of held
//! updates that went), and the tab rebuilding the field from its held one
//! gets exactly the engine's field.

use std::collections::BTreeMap;

use syncbase_core::live::{decode_update, CrdtDelta, LiveTable, SubMode, SubscribeRequest};
use syncbase_core::{
    CommittedEvent, FieldEntry, FieldSchema, FieldType, FieldValue, LoadStrategy,
    MemoryObjectStore, MemoryWalStore, ModelSchema, MutationOp, QuerySpec, RowKey, RowState,
    SchemaDescriptor, ServerBatch, SyncbaseEngine, TailView, Value,
};

#[path = "common/ids.rs"]
mod ids;
use ids::{rid};

type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

fn schema() -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Doc".into(),
        load_strategy: LoadStrategy::Instant,
        fields: vec![
            FieldSchema {
                name: "title".into(),
                field_type: FieldType::String,
                indexed: false,
                lazy: false,
                crdt_codec: None,
                full_text: false,
            },
            FieldSchema {
                name: "body".into(),
                field_type: FieldType::Crdt,
                indexed: false,
                lazy: false,
                crdt_codec: Some("append-only".into()),
                full_text: false,
            },
        ],
        indexes: vec![],
        allowed_sync_group_prefixes: Default::default(),
    });
    s
}

struct World {
    e: Engine,
    live: LiveTable,
    seq: u64,
    /// The rows the tab holds, rebuilt from every frame.
    held: BTreeMap<RowKey, RowState>,
    deltas: Vec<CrdtDelta>,
}

impl World {
    fn new() -> Self {
        let e = SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new())
            .unwrap();
        let mut live = LiveTable::new();
        live.connect(0);
        let spec: QuerySpec =
            serde_json::from_value(serde_json::json!({ "model": "Doc" })).unwrap();
        live.subscribe(
            0,
            SubscribeRequest {
                sub_id: 1,
                spec,
                mode: SubMode::Get,
                overlay: None,
                confirmed: false,
                ids: vec![rid("d")],
                sync_filter: None,
                shown: None,
            },
            &schema(),
        )
        .unwrap();
        World {
            e,
            live,
            seq: 0,
            held: BTreeMap::new(),
            deltas: Vec::new(),
        }
    }

    fn server(&mut self, ops: Vec<(MutationOp, Option<&str>)>) {
        let events = ops
            .into_iter()
            .map(|(op, cid)| {
                self.seq += 1;
                CommittedEvent::new(self.seq, cid.map(str::to_string), op)
            })
            .collect();
        let batch = ServerBatch {
            events,
            rejected: vec![],
            head_seq: self.seq,
            ..Default::default()
        };
        self.live.apply_server_batch(&mut self.e, &batch).unwrap();
    }

    /// Take the tab's update and apply it as a tab does (`applyCrdtDelta` in `host.ts`).
    fn take(&mut self) -> usize {
        let Some(frame) = self.live.take_update(&self.e, 0).unwrap() else {
            return 0;
        };
        let len = frame.len();
        let (h, rows) = decode_update(&frame).unwrap();
        for (key, row) in rows {
            let delta = h
                .crdt_deltas
                .iter()
                .find(|d| d.model == key.model && d.id == key.id);
            let row = match delta {
                None => row,
                Some(d) => {
                    let base = self
                        .held
                        .get(&key)
                        .expect("a delta has a held base")
                        .clone();
                    let mut out = row.clone();
                    for f in &d.fields {
                        let (FieldValue::Crdt(b), FieldValue::Crdt(n)) =
                            (&base.fields[&f.field].value, &row.fields[&f.field].value)
                        else {
                            panic!("delta on a scalar field");
                        };
                        assert!(n.checkpoint.is_empty());
                        assert_eq!(b.checkpoint_covered_seq, n.checkpoint_covered_seq);
                        let mut updates: Vec<(u64, Vec<u8>)> = b
                            .updates
                            .iter()
                            .enumerate()
                            .filter(|(i, _)| !f.drop.contains(&(*i as u32)))
                            .map(|(_, u)| u.clone())
                            .chain(n.updates.iter().cloned())
                            .collect();
                        updates.sort();
                        let mut state = n.clone();
                        state.checkpoint = b.checkpoint.clone();
                        state.updates = updates;
                        out.fields.insert(
                            f.field.clone(),
                            FieldEntry {
                                seq: row.fields[&f.field].seq,
                                value: FieldValue::Crdt(state),
                            },
                        );
                    }
                    out
                }
            };
            self.held.insert(key, row);
        }
        self.deltas = h.crdt_deltas;
        len
    }

    fn engine_row(&self) -> RowState {
        self.e
            .tail_view(TailView::Optimistic)
            .unwrap()
            .get_raw(&RowKey::new("Doc", rid("d")))
            .unwrap()
            .unwrap()
    }

    fn check(&self) {
        assert_eq!(
            self.held.get(&RowKey::new("Doc", rid("d"))),
            Some(&self.engine_row())
        );
    }
}

fn update(bytes: &[u8]) -> MutationOp {
    MutationOp::CrdtUpdate {
        model: "Doc".into(),
        id: rid("d"),
        field: "body".into(),
        update: bytes.to_vec(),
        sync_groups: None,
    }
}

#[test]
fn held_crdt_fields_go_as_deltas_and_rebuild_the_engine_row() {
    let mut w = World::new();
    let big = vec![7u8; 100_000];
    w.server(vec![
        (
            MutationOp::Put {
                model: "Doc".into(),
                id: rid("d"),
                fields: BTreeMap::from([("title".to_string(), Value::String("t".into()))]),
                sync_groups: vec![],
            },
            None,
        ),
        (
            MutationOp::CrdtCheckpoint {
                model: "Doc".into(),
                id: rid("d"),
                field: "body".into(),
                checkpoint: big.clone(),
                covered_seq: 0,
                sync_groups: None,
            },
            None,
        ),
    ]);
    // First open: the whole field, checkpoint included.
    assert!(w.take() > big.len());
    assert!(w.deltas.is_empty());
    w.check();

    // A remote update: the frame carries it, not the checkpoint.
    w.server(vec![(update(&[1, 2, 3]), None)]);
    let n = w.take();
    assert!(n < 1_000, "frame of {n} bytes");
    assert_eq!(w.deltas.len(), 1);
    assert!(w.deltas[0].fields[0].drop.is_empty());
    w.check();

    // A local update (pending), then the server confirms it under its own seq: the held pending
    // copy is dropped by index, the confirmed one arrives.
    w.live.apply_local(&mut w.e, "c1", update(&[9, 9])).unwrap();
    assert!(w.take() < 1_000);
    w.check();
    w.server(vec![(update(&[9, 9]), Some("c1"))]);
    assert!(w.take() < 1_000);
    w.check();
    assert_eq!(w.deltas.len(), 1);

    // A new checkpoint: the field goes whole.
    w.server(vec![(
        MutationOp::CrdtCheckpoint {
            model: "Doc".into(),
            id: rid("d"),
            field: "body".into(),
            checkpoint: vec![5u8; 10],
            covered_seq: w.seq,
            sync_groups: None,
        },
        None,
    )]);
    w.take();
    assert!(w.deltas.is_empty());
    w.check();

    // A scalar change still carries the CRDT field as a delta with nothing in it.
    w.server(vec![(
        MutationOp::Patch {
            model: "Doc".into(),
            id: rid("d"),
            fields: BTreeMap::from([("title".to_string(), Value::String("u".into()))]),
            sync_groups: None,
        },
        None,
    )]);
    w.take();
    w.check();
}

/// A result that holds `NaN` (as a cursor's sort value, as a group) differs
/// from itself by `==`: it was sent on every re-run.
#[test]
fn a_result_with_nan_is_sent_once() {
    let schema: SchemaDescriptor = serde_json::from_str(
        r#"{"models":{"M":{"name":"M","fields":[{"name":"n","fieldType":"number","indexed":true}]}}}"#,
    )
    .unwrap();
    let mut e = SyncbaseEngine::open(schema.clone(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    let mut live = LiveTable::new();
    live.connect(0);
    let put = |id: &str, n: f64| MutationOp::Put {
        model: "M".into(),
        id: id.into(),
        fields: [("n".to_string(), Value::F64(n))].into(),
        sync_groups: vec![],
    };
    let ops = [put("a", f64::NAN), put("b", f64::NAN)];
    let events = ops.into_iter().enumerate().map(|(i, op)| CommittedEvent::new(i as u64 + 1, None, op)).collect();
    live.apply_server_batch(&mut e, &ServerBatch { events, rejected: vec![], head_seq: 2, ..Default::default() }).unwrap();
    let specs = [
        (SubMode::Ids, serde_json::json!({ "model": "M", "sort": [{ "field": "n" }], "limit": 1 })),
        (SubMode::Aggregate, serde_json::json!({ "model": "M", "aggregate": {
            "groups": [{ "field": "n", "name": "n", "form": "value" }], "measures": [{ "name": "all", "kind": "countAll" }],
        } })),
    ];
    for (i, (mode, spec)) in specs.into_iter().enumerate() {
        let req = SubscribeRequest {
            sub_id: i as u32 + 1,
            spec: serde_json::from_value(spec).unwrap(),
            mode,
            overlay: None,
            confirmed: false,
            ids: vec![],
            sync_filter: None,
            shown: None,
        };
        live.subscribe(0, req, &schema).unwrap();
    }
    // JSON writes a NaN as null, which only a tab reads.
    let results = |live: &mut LiveTable, e: &Engine| {
        live.take_update(e, 0).unwrap().map_or(0, |frame| String::from_utf8_lossy(&frame).matches("\"subId\"").count())
    };
    assert_eq!(results(&mut live, &e), 2);
    live.invalidate_all();
    assert_eq!(results(&mut live, &e), 0);
    let batch = ServerBatch { events: vec![CommittedEvent::new(3, None, put("a", 1.0))], rejected: vec![], head_seq: 3, ..Default::default() };
    live.apply_server_batch(&mut e, &batch).unwrap();
    assert_eq!(results(&mut live, &e), 2);
}
