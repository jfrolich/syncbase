//! The engine's cache of decoded index lists keeps one entry per model: an
//! index file holds the lists of every model, and a range list (the whole
//! `__doc` range of an unfiltered count, for one) of one model must never
//! answer for another.

use std::collections::BTreeMap;

use syncbase_core::{
    FieldSchema, FieldType, LoadStrategy, MemoryObjectStore, MemoryWalStore, ModelSchema,
    MutationOp, QuerySpec, SchemaDescriptor, SyncbaseEngine, Value,
};

type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

fn model(name: &str) -> ModelSchema {
    ModelSchema {
        name: name.into(),
        load_strategy: LoadStrategy::Instant,
        fields: vec![FieldSchema {
            name: "name".into(),
            field_type: FieldType::String,
            indexed: false,
            lazy: false,
            crdt_codec: None,
            full_text: false,
        }],
        indexes: vec![],
        allowed_sync_group_prefixes: vec![],
    }
}

fn put(model: &str, id: &str) -> MutationOp {
    MutationOp::Put {
        model: model.into(),
        id: id.into(),
        fields: BTreeMap::from([("name".to_string(), Value::String(id.into()))]),
        sync_groups: vec![],
    }
}

fn engine() -> Engine {
    let mut s = SchemaDescriptor::new();
    s.add_model(model("Cycle"));
    s.add_model(model("Team"));
    s.add_model(model("User"));
    let mut e = SyncbaseEngine::open(s, MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    for id in ["c1", "c2"] {
        e.commit_authoritative(None, put("Cycle", id)).unwrap();
    }
    for id in ["t1", "t2", "t3"] {
        e.commit_authoritative(None, put("Team", id)).unwrap();
    }
    for id in ["u1", "u2", "u3", "u4"] {
        e.commit_authoritative(None, put("User", id)).unwrap();
    }
    e.flush_l0().unwrap().unwrap();
    e
}

fn count(e: &Engine, model: &str) -> usize {
    e.view().count_query(&QuerySpec::new(model), None).unwrap()
}

fn rows(e: &Engine, model: &str) -> usize {
    e.view()
        .query(&QuerySpec::new(model), None)
        .unwrap()
        .hits
        .len()
}

#[test]
fn counts_of_models_sharing_an_index_file_do_not_share_cached_lists() {
    let e = engine();
    // Each order: the first model's lists must not answer for the next.
    assert_eq!(
        (count(&e, "Cycle"), count(&e, "Team"), count(&e, "User")),
        (2, 3, 4)
    );
    let e = engine();
    assert_eq!(
        (count(&e, "User"), count(&e, "Team"), count(&e, "Cycle")),
        (4, 3, 2)
    );
}

#[test]
fn queries_of_models_sharing_an_index_file_do_not_share_cached_lists() {
    let e = engine();
    assert_eq!(
        (rows(&e, "Cycle"), rows(&e, "Team"), rows(&e, "User")),
        (2, 3, 4)
    );
    let e = engine();
    assert_eq!(
        (rows(&e, "User"), rows(&e, "Team"), rows(&e, "Cycle")),
        (4, 3, 2)
    );
}
