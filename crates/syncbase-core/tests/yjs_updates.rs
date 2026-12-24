//! Yjs updates that may not be stored, on every way into the engine.
#![cfg(feature = "yrs")]

use syncbase_core::*;

/// One insert of "a" by a client of 5 or 4,294,967,296.
fn update(large: bool) -> Vec<u8> {
    let client: &[u8] = if large { &[128, 128, 128, 128, 16] } else { &[5] };
    [&[1, 1], client, &[0, 4, 1, 1, 116, 1, 97, 0]].concat()
}

fn schema() -> SchemaDescriptor {
    serde_json::from_value(serde_json::json!({ "models": { "m": { "name": "m", "fields": [
        { "name": "doc", "fieldType": "crdt", "crdtCodec": "yrs" },
        { "name": "own", "fieldType": "crdt", "crdtCodec": "custom" }
    ] } } }))
    .unwrap()
}

fn write(field: &str, large: bool) -> MutationOp {
    MutationOp::CrdtUpdate { model: "m".into(), id: "1".into(), field: field.into(), update: update(large), sync_groups: None }
}

struct Write;
impl CommandHandler for Write {
    fn execute(&self, _: &str, _: &str, _: Option<&RowState>, _: &Value) -> Result<Vec<MutationOp>> {
        Ok(vec![write("doc", true)])
    }
}

fn row(large: bool) -> RowState {
    let state = CrdtFieldState { updates: vec![(7, update(large))], ..Default::default() };
    let mut row = RowState { updated_seq: 7, ..Default::default() };
    row.fields.insert("doc".into(), FieldEntry { seq: 7, value: FieldValue::Crdt(state) });
    row
}

#[test]
fn client_ids_over_32_bits_are_refused_before_anything_is_stored() {
    let mut e = SyncbaseEngine::open(schema(), MemoryObjectStore::default(), MemoryWalStore::default()).unwrap();
    e.register_command("write", Write);
    e.create_overlay("draft", false).unwrap();
    let checkpoint = MutationOp::CrdtCheckpoint { model: "m".into(), id: "1".into(), field: "doc".into(), checkpoint: update(true), covered_seq: 1, sync_groups: None };
    let batch = MutationOp::Batch { model: "m".into(), id: "1".into(), ops: vec![write("doc", false), write("doc", true)], sync_groups: None };
    let command = MutationOp::Command { name: "write".into(), model: "m".into(), id: "1".into(), payload: Value::Null, sync_groups: None };
    for op in [write("doc", true), checkpoint, batch, command] {
        let refused = |r: Result<()>| assert!(matches!(r, Err(Error::Yjs(_))), "{op:?}: {r:?}");
        refused(e.apply_local("x", op.clone()).map(|_| ()));
        refused(e.apply_local_to_overlay("draft", "x", op.clone()).map(|_| ()));
        refused(e.commit_authoritative(Some("x".into()), op.clone()).map(|_| ()));
        let events = vec![CommittedEvent::new(1, Some("x".into()), op.clone())];
        refused(e.apply_server_batch(&ServerBatch { head_seq: 1, events, ..Default::default() }).map(|_| ()));
    }
    let key = RowKey::new("m", "1");
    assert!(matches!(e.hydrate_rows(&[(key.clone(), row(true))], Some(7)), Err(Error::Yjs(_))));
    assert_eq!((e.head_seq(), e.pending_mutations().len()), (0, 0));
    assert!(e.get("m", "1").unwrap().is_none());

    // Other codecs are the business of the app, and good updates go in.
    e.apply_local("a", write("own", true)).unwrap();
    e.hydrate_rows(&[(key, row(false))], Some(7)).unwrap();
    assert_eq!(e.head_seq(), 7);
}

#[test]
fn compaction_leaves_a_field_that_holds_a_large_client_id() {
    let schema = schema();
    let mut state = CrdtFieldState { updates: vec![(1, update(false)), (2, update(true))], ..Default::default() };
    let before = state.updates.clone();
    BuiltInCrdtMerger::new(&schema).compact("m", "doc", &mut state).unwrap();
    assert_eq!((state.updates, state.checkpoint), (before, vec![]));
}
