//! Yjs updates that may not be stored, on every way into the engine.
#![cfg(feature = "yrs")]

#[path = "common/ids.rs"]
mod ids;

use ids::rid;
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
    MutationOp::CrdtUpdate { model: "m".into(), id: rid("1"), field: field.into(), update: update(large), sync_groups: None }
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
    let checkpoint = MutationOp::CrdtCheckpoint { model: "m".into(), id: rid("1"), field: "doc".into(), checkpoint: update(true), covered_seq: 1, sync_groups: None };
    let batch = MutationOp::Batch { model: "m".into(), id: rid("1"), ops: vec![write("doc", false), write("doc", true)], sync_groups: None };
    let command = MutationOp::Command { name: "write".into(), model: "m".into(), id: rid("1"), payload: Value::Null, sync_groups: None };
    for op in [write("doc", true), checkpoint, batch, command] {
        let refused = |r: Result<()>| assert!(matches!(r, Err(Error::Yjs(_))), "{op:?}: {r:?}");
        refused(e.apply_local("x", op.clone()).map(|_| ()));
        refused(e.apply_local_to_overlay("draft", "x", op.clone()).map(|_| ()));
        refused(e.commit_authoritative(Some("x".into()), op.clone()).map(|_| ()));
        let events = vec![CommittedEvent::new(1, Some("x".into()), op.clone())];
        refused(e.apply_server_batch(&ServerBatch { head_seq: 1, events, ..Default::default() }).map(|_| ()));
    }
    let key = RowKey::new("m", rid("1"));
    assert!(matches!(e.hydrate_rows(&[(key.clone(), row(true))], Some(7)), Err(Error::Yjs(_))));
    assert_eq!((e.head_seq(), e.pending_mutations().len()), (0, 0));
    assert!(e.get("m", &rid("1")).unwrap().is_none());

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

/// Another server may take what is no update. The replica must not stop at it.
#[test]
fn damaged_updates_are_refused_on_a_local_write_and_kept_from_a_server() {
    let damaged = |field: &str| MutationOp::CrdtUpdate { model: "m".into(), id: rid("1"), field: field.into(), update: vec![1, 2, 3], sync_groups: None };
    let mut e = SyncbaseEngine::open(schema(), MemoryObjectStore::default(), MemoryWalStore::default()).unwrap();
    let why = e.apply_local("x", damaged("doc")).unwrap_err().to_string();
    assert_eq!(why, "validation error: invalid CRDT update: the bytes for 'm.doc' are not of codec 'yrs'");
    e.apply_local("y", damaged("own")).unwrap();
    // An empty update says nothing.
    let empty = MutationOp::CrdtUpdate { model: "m".into(), id: rid("2"), field: "doc".into(), update: vec![], sync_groups: None };
    e.apply_local("z", empty.clone()).unwrap();
    let events = [write("doc", false), damaged("doc"), empty].into_iter().zip(1..).map(|(op, seq)| CommittedEvent::new(seq, None, op)).collect();
    e.apply_server_batch(&ServerBatch { head_seq: 3, events, ..Default::default() }).unwrap();
    let held = e.get_raw_confirmed("m", &rid("1")).unwrap();
    e.flush_l0().unwrap();
    e.commit_authoritative(None, write("doc", false)).unwrap();
    e.flush_l0().unwrap();
    e.compact_all(0, None).unwrap();
    let state = |e: &SyncbaseEngine<_, _>, id| match e.get_raw_confirmed("m", &rid(id)).unwrap().unwrap().fields["doc"].value.clone() {
        FieldValue::Crdt(state) => state,
        other => panic!("{other:?}"),
    };
    assert!(held.is_some());
    assert_eq!((state(&e, "1").checkpoint, state(&e, "1").updates), (vec![], vec![(1, update(false)), (2, vec![1, 2, 3]), (4, update(false))]));
    assert_eq!((state(&e, "2").checkpoint, state(&e, "2").updates), (vec![0, 0], vec![]));
}

/// What a document with nothing in it can do with `update`, while `waiting` waits.
fn plan(update: &[u8], waiting: &[u8]) -> yjs::Plan {
    let read = |u| yjs::YjsUpdate::read(u).unwrap();
    yjs::plan(read(update), read(waiting), |_| 0, |_| false)
}

#[test]
fn blocks_go_in_when_all_they_need_is_there() {
    let (now, none) = (|p: yjs::Plan| p.now, &[0, 0][..]);
    // "a" of client 5, "b" of 6 after it, and one more of 5 after that.
    let a = [1, 1, 5, 0, 4, 1, 1, 116, 1, 97, 0];
    let b = [1, 1, 6, 0, 132, 5, 0, 1, 98, 0];
    let c = [1, 1, 5, 1, 132, 6, 0, 1, 99, 0];
    let all = yjs::merge_updates(&[c, b].iter().map(|x| &x[..]).chain([&a[..]]).collect::<Vec<_>>()).unwrap();
    for u in [&a[..], &all] {
        let p = plan(u, none);
        assert_eq!((p.now, p.later), (None, vec![]));
    }
    // Without "a" all wait, in one update that does not grow when they come again.
    let held = plan(&c, &plan(&b, none).later).later;
    assert_eq!(plan(&b, &held).later, held);
    assert_eq!(now(plan(&a, &held)), Some(all));
    // Of two blocks with one clock, the one that waits for client 9 stops nothing.
    let bad = [1, 1, 5, 0, 132, 9, 0, 1, 33, 0];
    assert_eq!(plan(&a, &bad).now, Some(a.to_vec()));
    // Deletions wait for their text.
    assert_eq!(plan(&[0, 1, 5, 1, 0, 1], none).later, [0, 1, 5, 1, 0, 1]);
}
