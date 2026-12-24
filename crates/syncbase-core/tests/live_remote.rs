//! Remote answers of live queries (RFC 0004 section 6.8): a subscription
//! whose rows are not local is held (`hold_remote`), answered by the
//! server's result (`remote_answer`), and run locally once its rows are in
//! (`go_local`). Against the server as the oracle: while answered, the tab
//! shows the server's ids, each row as the engine shows it over the server's
//! base (pending writes on top); once local, the engine's own result; and
//! when nothing changed in between, going local sends the tab nothing that
//! changes what it shows.

use std::collections::BTreeMap;

use proptest::prelude::*;
use syncbase_core::live::{
    decode_update, run_subscription, LiveTable, SubMode, SubResult, SubscribeRequest,
};
use syncbase_core::{
    CommittedEvent, FieldSchema, FieldType, JobRequest, LoadStrategy, MemoryObjectStore, MemoryWalStore,
    ModelSchema, MutationOp, QuerySpec, RowKey, RowState, SchemaDescriptor, ServerBatch,
    SyncbaseEngine, Value,
};

#[path = "common/ids.rs"]
mod ids;
use ids::{rid};

type Engine = SyncbaseEngine<MemoryObjectStore, MemoryWalStore>;

const IDS: usize = 12;

fn field(name: &str, t: FieldType, indexed: bool) -> FieldSchema {
    FieldSchema {
        name: name.into(),
        field_type: t,
        indexed,
        lazy: false,
        crdt_codec: None,
        full_text: false,
    }
}

fn schema() -> SchemaDescriptor {
    let mut s = SchemaDescriptor::new();
    s.add_model(ModelSchema {
        name: "Issue".into(),
        load_strategy: LoadStrategy::Partial,
        fields: vec![
            field("teamId", FieldType::String, true),
            field("prio", FieldType::Number, true),
            field("title", FieldType::String, false),
        ],
        indexes: vec![],
        allowed_sync_group_prefixes: Default::default(),
    });
    s
}

fn id(i: usize) -> String {
    rid(&format!("i{i:02}"))
}

fn put(i: usize, team: &str, prio: i64, title: &str) -> MutationOp {
    MutationOp::Put {
        model: "Issue".into(),
        id: id(i),
        fields: BTreeMap::from([
            ("teamId".to_string(), Value::String(team.into())),
            ("prio".to_string(), Value::I64(prio)),
            ("title".to_string(), Value::String(title.into())),
        ]),
        sync_groups: vec![],
    }
}

fn request(mode: SubMode) -> SubscribeRequest {
    let spec: QuerySpec = serde_json::from_value(serde_json::json!({
        "model": "Issue",
        "filter": { "type": "eq", "field": "teamId", "value": { "t": "String", "v": "eng" } },
        "sort": [{ "field": "prio" }, { "field": "_id" }],
        "limit": 5,
        "includeTotal": true,
    }))
    .unwrap();
    SubscribeRequest {
        sub_id: 1,
        spec,
        mode,
        overlay: None,
        confirmed: false,
        ids: vec![],
        sync_filter: None,
        shown: None,
    }
}

#[derive(Debug, Clone)]
enum Step {
    /// The server commits a whole row; the host gets the event only when `delivered`.
    Server {
        i: usize,
        eng: bool,
        prio: i64,
        title: u8,
        delivered: bool,
    },
    /// The tab writes the row's title (a pending write of the optimistic view).
    Local { i: usize, title: u8 },
    /// The tab takes its update.
    Take,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        (0..IDS, any::<bool>(), 0..4i64, 0..4u8, any::<bool>()).prop_map(
            |(i, eng, prio, title, delivered)| Step::Server {
                i,
                eng,
                prio,
                title,
                delivered
            }
        ),
        (0..IDS, 0..4u8).prop_map(|(i, title)| Step::Local { i, title }),
        Just(Step::Take),
    ]
}

struct World {
    host: Engine,
    server: Engine,
    live: LiveTable,
    seq: u64,
    local: u64,
    /// What the tab shows: its result and the rows it holds.
    result: Option<SubResult>,
    rows: BTreeMap<RowKey, RowState>,
    mode: SubMode,
}

impl World {
    fn new(seed: &[(bool, i64)], mode: SubMode) -> Self {
        let open = || {
            SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap()
        };
        let mut w = World {
            host: open(),
            server: open(),
            live: LiveTable::new(),
            seq: 0,
            local: 0,
            result: None,
            rows: BTreeMap::new(),
            mode,
        };
        for (i, (eng, prio)) in seed.iter().enumerate() {
            // The host does not hold the slice: only the server has the rows.
            w.commit(put(i, if *eng { "eng" } else { "des" }, *prio, "t0"), false);
        }
        w.live.connect(0);
        w.live.subscribe(0, request(mode), &schema()).unwrap();
        assert!(w.live.hold_remote(0, 1));
        assert!(w.live.is_waiting(0, 1));
        w
    }

    fn commit(&mut self, op: MutationOp, delivered: bool) {
        self.seq += 1;
        let batch = ServerBatch {
            events: vec![CommittedEvent::new(self.seq, None, op)],
            rejected: vec![],
            head_seq: self.seq,
            ..Default::default()
        };
        self.server.apply_server_batch(&batch).unwrap();
        if delivered {
            self.live
                .apply_server_batch(&mut self.host, &batch)
                .unwrap();
        }
    }

    /// The server's answer, as `POST /sync/query` gives it.
    fn answer(&mut self) {
        let (result, rows) = run_subscription(&self.server, &request(self.mode));
        assert!(self.live.remote_answer(&self.host, 0, 1, result, rows));
    }

    /// The slice comes: the host hydrates the server's rows of it, then runs the query.
    fn go_local(&mut self) {
        let rows: Vec<(RowKey, RowState)> = (0..IDS)
            .filter_map(|i| {
                let key = RowKey::new("Issue", id(i));
                let row = self.server.confirmed_view().get_raw(&key).unwrap()?;
                Some((key, row))
            })
            .collect();
        self.live
            .hydrate_rows(&mut self.host, &rows, Some(self.seq))
            .unwrap();
        self.live.go_local(0, 1);
    }

    /// Take the tab's update; returns whether it changed what the tab shows.
    fn take(&mut self) -> bool {
        let Some(frame) = self.live.take_update(&self.host, 0).unwrap() else {
            return false;
        };
        let (h, rows) = decode_update(&frame).unwrap();
        let before = (self.result.clone(), self.shown());
        for r in h.results {
            if r.sub_id == 1 {
                self.result = Some(r);
            }
        }
        for gone in h.removed {
            if gone.view.is_none() {
                self.rows.remove(&RowKey::new(gone.model, gone.id));
            }
        }
        for (k, r) in rows {
            self.rows.insert(k, r);
        }
        before != (self.result.clone(), self.shown())
    }

    /// The rows the tab's result shows.
    fn shown(&self) -> Vec<(String, Option<RowState>)> {
        let ids = self
            .result
            .as_ref()
            .map(|r| r.ids.clone())
            .unwrap_or_default();
        ids.into_iter()
            .map(|i| {
                let row = self.rows.get(&RowKey::new("Issue", i.as_str())).cloned();
                (i, row)
            })
            .collect()
    }
}

/// Fields of a row as a view shows them (sequence numbers aside).
fn visible(row: &RowState) -> BTreeMap<String, String> {
    row.fields
        .iter()
        .map(|(k, v)| (k.clone(), format!("{:?}", v.value)))
        .collect()
}

fn run(
    seed: Vec<(bool, i64)>,
    before: Vec<Step>,
    after: Vec<Step>,
    mode: SubMode,
) -> Result<(), TestCaseError> {
    let mut w = World::new(&seed, mode);
    // Waiting: the tab gets nothing for the query.
    w.take();
    prop_assert!(w.result.is_none(), "a waiting query has no result");
    w.answer();
    w.take();
    let answered = w.result.clone().expect("the answer reaches the tab");
    let (server_result, server_rows) = run_subscription(&w.server, &request(mode));
    prop_assert_eq!(&answered, &server_result);
    if mode == SubMode::Rows {
        for (k, r) in &server_rows {
            prop_assert_eq!(
                w.rows.get(k).map(visible),
                Some(visible(r)),
                "row {:?} as the server has it",
                k
            );
        }
    }
    let quiet = before.is_empty();
    for s in before {
        apply(&mut w, s);
        // While answered, the ids are the server's answer.
        prop_assert_eq!(w.result.as_ref().map(|r| &r.ids), Some(&answered.ids));
    }
    w.take();
    // Each shown row is the engine's over the server's base: pending writes on top.
    w.go_local();
    let changed = w.take();
    if quiet {
        prop_assert!(
            !changed,
            "going local with nothing changed changed the view"
        );
    }
    for s in after {
        apply(&mut w, s);
    }
    w.take();
    let (fresh, rows) = run_subscription(&w.host, &request(mode));
    prop_assert_eq!(w.result.as_ref(), Some(&fresh), "local result");
    if mode == SubMode::Rows {
        for (k, r) in rows {
            prop_assert_eq!(
                w.rows.get(&k).map(visible),
                Some(visible(&r)),
                "row {:?} as the engine has it",
                k
            );
        }
    }
    Ok(())
}

fn apply(w: &mut World, s: Step) {
    match s {
        Step::Server {
            i,
            eng,
            prio,
            title,
            delivered,
        } => w.commit(
            put(
                i,
                if eng { "eng" } else { "des" },
                prio,
                &format!("s{title}"),
            ),
            delivered,
        ),
        Step::Local { i, title } => {
            w.local += 1;
            let op = MutationOp::Patch {
                model: "Issue".into(),
                id: id(i),
                fields: BTreeMap::from([("title".to_string(), Value::String(format!("l{title}")))]),
                sync_groups: None,
            };
            w.live
                .apply_local(&mut w.host, &format!("c{}", w.local), op)
                .unwrap();
        }
        Step::Take => {
            w.take();
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn remote_answers_match_the_server_and_go_local_without_a_change(
        seed in proptest::collection::vec((any::<bool>(), 0..4i64), IDS),
        before in proptest::collection::vec(step(), 0..6),
        after in proptest::collection::vec(step(), 0..6),
        rows in any::<bool>(),
    ) {
        run(seed, before, after, if rows { SubMode::Rows } else { SubMode::Count })?;
    }
}

#[test]
fn changing_only_the_group_field_promotes_a_hidden_runner_up() {
    let mut w = World::new(&[(true, 1), (true, 2)], SubMode::Rows);
    w.go_local();
    w.live.unsubscribe(0, 1);
    let mut grouped = request(SubMode::Rows);
    grouped.spec.distinct_by = Some("title".into());
    w.live.subscribe(0, grouped, &schema()).unwrap();
    assert!(w.take());
    assert_eq!(w.shown().len(), 1);
    w.commit(put(1, "eng", 2, "other"), true);
    assert!(w.take());
    assert_eq!(w.shown().len(), 2);
}

#[test]
fn a_page_that_finishes_a_running_eviction_tells_the_tab_which_rows_left() {
    let mut w = World::new(&[(true, 1), (true, 2)], SubMode::Rows);
    w.go_local();
    assert!(w.take());
    let evicted = RowKey::new("Issue", id(0));
    assert!(w.rows.contains_key(&evicted));
    let job = JobRequest::Evict { keys: [evicted.clone()].into(), allowed_groups: None };
    assert!(w.host.start_job(job).unwrap());
    // Unrelated to the evicted row, but its cursors publish with it in one swap.
    let mut event = CommittedEvent::new(1, None, put(2, "eng", 3, "new"));
    event.partition_id = Some("p".into());
    let page = ServerBatch {
        events: vec![event],
        partition_seqs: Some([("p".to_string(), 1)].into()),
        head_seq: 1,
        ..Default::default()
    };
    w.live.apply_server_batch(&mut w.host, &page).unwrap();
    assert!(w.take());
    assert!(!w.rows.contains_key(&evicted));
    let shown: Vec<_> = w.shown().into_iter().map(|(id, _)| id).collect();
    assert_eq!(shown, [id(1), id(2)]);
}

#[test]
fn going_local_with_nothing_changed_sends_no_change() {
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (i % 3 != 0, (i % 4) as i64)).collect();
    run(seed, vec![], vec![], SubMode::Rows).unwrap();
}

#[test]
fn an_answer_for_a_query_that_runs_locally_is_dropped() {
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (i % 2 == 0, 1)).collect();
    let mut w = World::new(&seed, SubMode::Rows);
    w.go_local();
    let (result, rows) = run_subscription(&w.server, &request(SubMode::Rows));
    assert!(!w.live.remote_answer(&w.host, 0, 1, result, rows));
    w.take();
    let (fresh, _) = run_subscription(&w.host, &request(SubMode::Rows));
    assert_eq!(w.result.as_ref(), Some(&fresh));
}

#[test]
fn an_answer_that_misses_a_pending_write_on_the_model_is_not_taken() {
    // The tab wrote a row of the model before the server answered: the server's
    // membership does not have the write, so the query waits for the replica,
    // and its first result (local) has it.
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (i % 2 == 0, 1)).collect();
    let mut w = World::new(&seed, SubMode::Rows);
    w.local += 1;
    w.live
        .apply_local(&mut w.host, "c-new", put(IDS, "eng", 0, "mine"))
        .unwrap();
    let (result, rows) = run_subscription(&w.server, &request(SubMode::Rows));
    assert!(!w.live.remote_answer(&w.host, 0, 1, result, rows));
    assert!(w.live.is_waiting(0, 1));
    w.take();
    assert!(w.result.is_none(), "still waiting for the replica");
    w.go_local();
    w.take();
    let shown = w.result.as_ref().expect("the replica's result");
    assert!(shown.ids.contains(&id(IDS)), "the pending write is in the first result");
}

#[test]
fn a_query_held_again_keeps_its_result_and_rows_until_its_slice_is_back() {
    // The slice is local, then leaves the replica (unloaded, or cleared by a
    // rebootstrap) while the view is mounted: the host holds the query again.
    // The tab keeps the result and every row it names (an empty list between
    // two full ones would be a flicker); once the slice is back, only what
    // changed reaches it.
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (i % 2 == 0, (i % 3) as i64)).collect();
    let mut w = World::new(&seed, SubMode::Rows);
    w.go_local();
    w.take();
    let shown = w.shown();
    assert!(!shown.is_empty() && shown.iter().all(|(_, r)| r.is_some()));
    let keys: Vec<RowKey> = (0..IDS).map(|i| RowKey::new("Issue", id(i))).collect();
    w.live.evict_rows(&mut w.host, &keys).unwrap();
    assert!(w.live.hold_remote(0, 1));
    w.take();
    assert_eq!(w.shown(), shown, "held: the result and its rows stay");
    w.commit(put(0, "eng", 0, "moved in"), false);
    w.go_local();
    w.take();
    let (fresh, rows) = run_subscription(&w.host, &request(SubMode::Rows));
    assert_eq!(w.result.as_ref(), Some(&fresh));
    for (k, r) in rows {
        assert_eq!(w.rows.get(&k).map(visible), Some(visible(&r)));
    }
}

#[test]
fn a_tabs_delete_of_a_row_the_answer_shows_removes_it_while_answered() {
    // The host does not hold the row (only the server's answer names it): the
    // tab's delete still reaches the row the view shows, so the patch layer's
    // optimistic removal is not undone by the host's next update.
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (i % 2 == 0, 1)).collect();
    let mut w = World::new(&seed, SubMode::Rows);
    w.answer();
    w.take();
    let shown = w.shown();
    let (gone, row) = shown.first().cloned().expect("the answer shows rows");
    assert!(row.is_some());
    w.local += 1;
    let delete = MutationOp::Delete {
        model: "Issue".into(),
        id: gone.clone(),
        sync_groups: None,
    };
    w.live.apply_local(&mut w.host, "c-del", delete).unwrap();
    w.take();
    assert!(
        !w.rows.contains_key(&RowKey::new("Issue", gone.as_str())),
        "the deleted row left the tab"
    );
}

// -- windows (RFC 0004 section 6.8) -----------------------------------------------
//
// The host never holds the slice: only the rows the server's answers named, and
// every event of the slice (it is subscribed). The engine runs the query over
// that part; the server's answer gives what a part cannot tell.

/// A patch of one field (the host may not hold the row: it stays incomplete there).
fn patch_prio(i: usize, prio: i64) -> MutationOp {
    MutationOp::Patch {
        model: "Issue".into(),
        id: id(i),
        fields: BTreeMap::from([("prio".to_string(), Value::I64(prio))]),
        sync_groups: None,
    }
}

impl World {
    /// The server answers the query: its rows join the replica, its facts the subscription.
    fn window_sync(&mut self) {
        let (result, rows) = run_subscription(&self.server, &request(self.mode));
        self.live.hydrate_rows(&mut self.host, &rows, None).unwrap();
        let facts = SubResult {
            count: result.count,
            total: result.total,
            has_next: result.has_next,
            next_cursor: result.next_cursor,
            ..Default::default()
        };
        assert!(self.live.window_answer(&self.host, 0, 1, facts));
    }

    fn assert_shows_the_servers(&self) -> Result<(), TestCaseError> {
        let (server, rows) = run_subscription(&self.server, &request(self.mode));
        prop_assert_eq!(self.result.as_ref(), Some(&server), "the window shows the server's result");
        if self.mode == SubMode::Rows {
            for (k, r) in &rows {
                prop_assert_eq!(self.rows.get(k).map(visible), Some(visible(r)), "row {:?}", k);
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
enum WindowStep {
    Put { i: usize, eng: bool, prio: i64 },
    Patch { i: usize, prio: i64 },
    Delete { i: usize },
}

fn window_step() -> impl Strategy<Value = WindowStep> {
    prop_oneof![
        (0..IDS, any::<bool>(), 0..4i64).prop_map(|(i, eng, prio)| WindowStep::Put { i, eng, prio }),
        (0..IDS, 0..4i64).prop_map(|(i, prio)| WindowStep::Patch { i, prio }),
        (0..IDS).prop_map(|i| WindowStep::Delete { i }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// After every answer the tab shows what the server would answer: ids, order, rows,
    /// total, whether more rows follow and the cursor to them, or the count. The host
    /// held at no point more of the slice than the answers' rows and its events.
    #[test]
    #[ignore = "proptest: run explicitly with cargo test --workspace --release -- --ignored"]
    fn a_window_shows_the_servers_result_after_every_answer(
        seed in proptest::collection::vec((any::<bool>(), 0..4i64), IDS),
        rounds in proptest::collection::vec(proptest::collection::vec(window_step(), 0..4), 0..5),
        rows in any::<bool>(),
    ) {
        let mut w = World::new(&seed, if rows { SubMode::Rows } else { SubMode::Count });
        w.take();
        prop_assert!(w.result.is_none(), "a waiting query has no result");
        w.window_sync();
        w.take();
        w.assert_shows_the_servers()?;
        for round in rounds {
            for s in round {
                // Every event of the slice reaches the host (it is subscribed).
                match s {
                    WindowStep::Put { i, eng, prio } => w.commit(put(i, if eng { "eng" } else { "des" }, prio, "s"), true),
                    WindowStep::Patch { i, prio } => w.commit(patch_prio(i, prio), true),
                    WindowStep::Delete { i } => w.commit(MutationOp::Delete { model: "Issue".into(), id: id(i), sync_groups: None }, true),
                }
                w.take();
            }
            w.window_sync();
            w.take();
            w.assert_shows_the_servers()?;
        }
    }
}

#[test]
fn a_tabs_write_moves_a_row_into_a_window_at_once_and_an_answer_is_taken_with_it_pending() {
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (true, 1 + (i % 3) as i64)).collect();
    let mut w = World::new(&seed, SubMode::Rows);
    w.window_sync();
    w.take();
    let before = w.result.clone().expect("the window's result");
    assert!(before.has_next && before.total == Some(IDS));
    // A new row that sorts first: in the result with the write's own update, no server needed.
    w.live
        .apply_local(&mut w.host, "c-new", put(IDS, "eng", 0, "mine"))
        .unwrap();
    w.take();
    let shown = w.result.clone().expect("result");
    assert_eq!(shown.ids.first(), Some(&id(IDS)));
    assert_eq!(shown.ids.len(), 5);
    // More rows follow, as the server said; the total counts the new row.
    assert!(shown.has_next && shown.next_cursor.is_some());
    assert_eq!(shown.total, Some(IDS + 1));
    // The server answers while the write is pending (it has not seen it): taken, the row stays.
    w.window_sync();
    w.take();
    assert_eq!(w.result.as_ref().and_then(|r| r.ids.first()), Some(&id(IDS)));
}

#[test]
fn a_window_held_again_keeps_its_result_until_the_next_answer() {
    // A rebootstrap clears the replica: the query is held with what it shows, then
    // answered again.
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (i % 2 == 0, (i % 3) as i64)).collect();
    let mut w = World::new(&seed, SubMode::Rows);
    w.window_sync();
    w.take();
    let shown = w.shown();
    assert!(!shown.is_empty());
    let keys: Vec<RowKey> = (0..IDS).map(|i| RowKey::new("Issue", id(i))).collect();
    w.live.evict_rows(&mut w.host, &keys).unwrap();
    assert!(w.live.hold_remote(0, 1));
    assert!(w.live.is_waiting(0, 1));
    w.take();
    assert_eq!(w.shown(), shown, "held: the result and its rows stay");
    w.window_sync();
    w.take();
    w.assert_shows_the_servers().unwrap();
}

#[test]
fn a_waiting_view_keeps_a_row_with_a_pending_edit_when_the_replica_is_cleared() {
    let mut w = World::new(&[(true, 1); IDS], SubMode::Rows);
    w.host.set_replica(true).unwrap();
    w.window_sync();
    w.live.apply_local(&mut w.host, "edit", patch_prio(2, 1)).unwrap();
    w.live.apply_local(&mut w.host, "gone", delete(3)).unwrap();
    w.take();
    assert_eq!(ids(&w), page(&[0, 1, 2, 4]));
    w.live.apply_unpredicted(&mut w.host, |e| e.reset_confirmed_state()).unwrap();
    assert!(w.live.hold_remote(0, 1));
    w.take();
    assert_eq!(ids(&w), page(&[0, 1, 2, 4]));
}

/// A world whose query is not held: it runs on the replica's rows until the server answers.
fn local_first(seed: &[(bool, i64)]) -> World {
    let mut w = World::new(seed, SubMode::Rows);
    w.live.unsubscribe(0, 1);
    w.live.subscribe(0, request(SubMode::Rows), &schema()).unwrap();
    assert!(w.live.local_first(0, 1));
    assert!(!w.live.is_waiting(0, 1));
    w
}

#[test]
fn a_query_run_on_the_replicas_rows_first_takes_the_servers_answer() {
    // A query of a model (no slice) is not held: it shows what the replica holds, here the
    // last rows of the server's order, until the server answers. Then it shows the server's
    // page, without the rows after it that the replica held first.
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (true, (i % 4) as i64)).collect();
    let mut w = local_first(&seed);
    let last: Vec<(RowKey, RowState)> = (0..IDS)
        .filter(|i| i % 4 == 3)
        .map(|i| {
            let key = RowKey::new("Issue", id(i));
            let row = w.server.confirmed_view().get_raw(&key).unwrap().expect("row");
            (key, row)
        })
        .collect();
    w.live.hydrate_rows(&mut w.host, &last, None).unwrap();
    assert!(w.take());
    let local: Vec<String> = w.shown().into_iter().map(|(i, _)| i).collect();
    assert!(!local.is_empty() && local.iter().all(|i| last.iter().any(|(k, _)| &k.id == i)));
    w.window_sync();
    assert!(w.take());
    w.assert_shows_the_servers().unwrap();
    assert!(w.shown().iter().all(|(i, _)| !local.contains(i)));
}

#[test]
fn a_query_run_on_the_replicas_rows_first_does_not_show_an_empty_list_before_the_server_answered() {
    // The replica holds no row of the query: the tab gets no result (it keeps waiting), not
    // an empty one that the server's answer would then replace.
    let mut w = local_first(&[(false, 1), (false, 2)]);
    assert!(!w.take());
    assert_eq!(w.result, None);
    // The server's answer is empty too: now the tab shows it.
    w.window_sync();
    assert!(w.take());
    assert_eq!(w.result.as_ref().map(|r| r.ids.len()), Some(0));
    // And a row arriving before the answer shows without it.
    let mut w = local_first(&[(false, 1), (true, 2)]);
    assert!(!w.take());
    let key = RowKey::new("Issue", id(1));
    let row = w.server.confirmed_view().get_raw(&key).unwrap().expect("row");
    w.live.hydrate_rows(&mut w.host, &[(key, row)], None).unwrap();
    assert!(w.take());
    assert_eq!(w.result.as_ref().map(|r| r.ids.clone()), Some(vec![id(1)]));
}

#[test]
fn a_windows_count_and_total_follow_writes_to_rows_the_replica_holds() {
    // Between the server's answers the count is its number plus what the engine saw
    // change: a tab's write moves it at once, the server's confirmation not again.
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (true, (i % 3) as i64)).collect();
    for mode in [SubMode::Count, SubMode::Rows] {
        let mut w = World::new(&seed, mode);
        // The rows a view of the slice shows are in the replica (another query's answer).
        let (_, rows) = run_subscription(&w.server, &request(SubMode::Rows));
        w.live.hydrate_rows(&mut w.host, &rows, None).unwrap();
        w.window_sync();
        w.take();
        let n = |w: &World| {
            let r = w.result.as_ref().expect("result");
            if mode == SubMode::Count { r.count.unwrap() as usize } else { r.total.unwrap() }
        };
        assert_eq!(n(&w), IDS);
        // The tab deletes a row it sees, and creates one.
        let gone = rows[0].0.id.clone();
        let delete = MutationOp::Delete { model: "Issue".into(), id: gone, sync_groups: None };
        w.live.apply_local(&mut w.host, "c-del", delete.clone()).unwrap();
        w.take();
        assert_eq!(n(&w), IDS - 1, "{mode:?}: the delete counts at once");
        w.live.apply_local(&mut w.host, "c-new", put(IDS, "eng", 9, "mine")).unwrap();
        w.live.apply_local(&mut w.host, "c-new2", put(IDS + 1, "des", 9, "other team")).unwrap();
        w.take();
        assert_eq!(n(&w), IDS, "{mode:?}: a row created in the slice counts, one outside does not");
        // An answer that has not seen the pending writes is taken with them on top.
        w.window_sync();
        w.take();
        assert_eq!(n(&w), IDS);
        // The server commits them: confirming changes nothing the view shows.
        for (cid, op) in [("c-del", delete), ("c-new", put(IDS, "eng", 9, "mine")), ("c-new2", put(IDS + 1, "des", 9, "other team"))] {
            w.seq += 1;
            let mut ev = CommittedEvent::new(w.seq, None, op);
            ev.client_event_id = Some(cid.to_string());
            let batch = ServerBatch { events: vec![ev], rejected: vec![], head_seq: w.seq, ..Default::default() };
            w.server.apply_server_batch(&batch).unwrap();
            w.live.apply_server_batch(&mut w.host, &batch).unwrap();
            w.take();
            assert_eq!(n(&w), IDS, "{mode:?}: confirmed");
        }
        // Another client's change to a row the replica holds counts with its event.
        let other = rows[1].0.id.clone();
        w.commit(MutationOp::Delete { model: "Issue".into(), id: other, sync_groups: None }, true);
        w.take();
        assert_eq!(n(&w), IDS - 1, "{mode:?}: a delivered delete");
        w.window_sync();
        w.take();
        w.assert_shows_the_servers().unwrap();
    }
}

#[test]
fn a_servers_write_to_a_row_the_replica_lacks_does_not_move_a_windows_count() {
    // The server's number has every row of the slice, held by the replica or not. Another
    // client's put of one it lacks (a new title) is no new row: counted as one, the count was
    // one too many until the next answer.
    let seed: Vec<(bool, i64)> = (0..IDS).map(|i| (true, (i % 3) as i64)).collect();
    for mode in [SubMode::Count, SubMode::Rows] {
        let mut w = World::new(&seed, mode);
        w.window_sync();
        w.take();
        let n = |w: &World| {
            let r = w.result.as_ref().expect("result");
            if mode == SubMode::Count { r.count.unwrap() as usize } else { r.total.unwrap() }
        };
        assert_eq!(n(&w), IDS);
        // The last row sorts after the page: the replica does not hold it.
        assert!(w.host.confirmed_view().get_raw(&RowKey::new("Issue", id(IDS - 1))).unwrap().is_none());
        w.commit(put(IDS - 1, "eng", 2, "edited"), true);
        w.take();
        assert_eq!(n(&w), IDS, "{mode:?}");
        w.window_sync();
        w.take();
        w.assert_shows_the_servers().unwrap();
    }
}

#[test]
fn a_window_does_not_show_rows_past_the_servers_page_with_rows_missing_in_between() {
    // The replica holds a row far down the order (another query's answer). When a row of
    // the page leaves, the page is one short until the server answers: the far row does
    // not move up over rows the replica lacks.
    let seed: Vec<(bool, i64)> = (0..IDS).map(|_| (true, 1)).collect();
    let mut w = World::new(&seed, SubMode::Rows);
    let far = RowKey::new("Issue", id(IDS - 1));
    let row = w.server.confirmed_view().get_raw(&far).unwrap().unwrap();
    w.live.hydrate_rows(&mut w.host, &[(far.clone(), row)], None).unwrap();
    w.window_sync();
    w.take();
    let page = w.result.clone().expect("result");
    assert_eq!(page.ids, (0..5).map(id).collect::<Vec<_>>());
    w.commit(MutationOp::Delete { model: "Issue".into(), id: id(2), sync_groups: None }, true);
    w.take();
    let short = w.result.clone().expect("result");
    assert_eq!(short.ids, [0, 1, 3, 4].map(id).to_vec());
    assert!(short.has_next);
    w.window_sync();
    w.take();
    w.assert_shows_the_servers().unwrap();
    assert_eq!(w.result.as_ref().unwrap().ids, [0, 1, 3, 4, 5].map(id).to_vec());
}

// -- what a view keeps (RFC 0004 section 6.8) ---------------------------------------

fn delete(i: usize) -> MutationOp {
    MutationOp::Delete { model: "Issue".into(), id: id(i), sync_groups: None }
}

fn ids(w: &World) -> Vec<String> {
    w.shown().into_iter().filter(|(_, row)| row.is_some()).map(|(id, _)| id).collect()
}

fn page(ids: &[usize]) -> Vec<String> {
    ids.iter().copied().map(id).collect()
}

/// A window of the first five rows, whose host asks the server for its next answer.
fn asked_window() -> World {
    let mut w = World::new(&[(true, 1); IDS], SubMode::Rows);
    w.window_sync();
    w.take();
    w.live.asked(0, 1);
    w
}

#[test]
fn a_page_a_row_leaves_stays_full_until_the_answer_it_is_asked_for() {
    let mut w = asked_window();
    w.commit(delete(2), true);
    w.take();
    assert_eq!(ids(&w), page(&[0, 1, 2, 3, 4]));
    // Another change meanwhile is part of the same wait.
    w.commit(delete(3), true);
    w.take();
    assert_eq!(ids(&w), page(&[0, 1, 2, 3, 4]));
    w.window_sync();
    w.take();
    assert_eq!(ids(&w), page(&[0, 1, 4, 5, 6]));
    assert_eq!(w.rows.len(), 5, "no row of the old page stays in the tab");
}

#[test]
fn a_page_the_server_does_not_answer_for_shows_what_the_replica_has() {
    let mut w = asked_window();
    w.commit(delete(2), true);
    w.take();
    w.live.unanswered(0, 1);
    w.take();
    assert_eq!(ids(&w), page(&[0, 1, 3, 4]));
    assert_eq!(w.rows.len(), 4);
}

#[test]
fn a_row_that_enters_a_page_waits_for_the_total_that_has_it() {
    // The replica lacks the row, so only the server knows whether its total had it.
    let mut w = asked_window();
    let before = w.result.clone();
    w.commit(put(IDS - 1, "eng", 0, "first now"), true);
    w.take();
    assert_eq!(w.result, before);
    w.window_sync();
    w.take();
    w.assert_shows_the_servers().unwrap();
}

#[test]
fn a_tabs_own_write_shows_in_a_page_that_waits() {
    let mut w = asked_window();
    w.commit(delete(2), true);
    w.take();
    w.live.apply_local(&mut w.host, "mine", delete(0)).unwrap();
    w.take();
    assert_eq!(ids(&w), page(&[1, 3, 4]));
}

#[test]
fn a_row_the_server_takes_away_leaves_a_page_that_waits() {
    let mut w = asked_window();
    w.commit(delete(2), true);
    w.seq += 1;
    let evicted = ServerBatch {
        head_seq: w.seq,
        evicted_keys: vec![syncbase_core::Eviction { key: RowKey::new("Issue", id(4)), partition_id: None, seq: Some(w.seq) }],
        ..Default::default()
    };
    w.live.apply_server_batch(&mut w.host, &evicted).unwrap();
    w.take();
    assert_eq!(ids(&w), page(&[0, 1, 2, 3]));
}

/// The tab of `w` on a new host, whose replica holds `rows` of the server's.
fn rebound(w: &mut World, rows: &[usize]) {
    w.host = SyncbaseEngine::open(schema(), MemoryObjectStore::new(), MemoryWalStore::new()).unwrap();
    w.live = LiveTable::new();
    w.live.connect(0);
    let shown = w.result.as_ref().unwrap().ids.clone();
    w.live.subscribe(0, SubscribeRequest { shown: Some(shown), ..request(w.mode) }, &schema()).unwrap();
    let rows: Vec<_> = rows
        .iter()
        .map(|i| RowKey::new("Issue", id(*i)))
        .map(|k| (k.clone(), w.server.confirmed_view().get_raw(&k).unwrap().unwrap()))
        .collect();
    w.live.hydrate_rows(&mut w.host, &rows, None).unwrap();
    assert!(w.live.keep(0, 1));
}

#[test]
fn a_view_of_a_new_host_keeps_its_result_until_the_host_has_a_newer_one() {
    let mut w = asked_window();
    rebound(&mut w, &[0]);
    assert!(!w.take(), "nothing shows before an answer");
    w.commit(delete(1), true);
    assert!(!w.take());
    w.window_sync();
    w.take();
    assert_eq!(ids(&w), page(&[0, 2, 3, 4, 5]));
}

#[test]
fn a_tabs_own_write_shows_in_a_view_kept_from_the_host_before() {
    let mut w = asked_window();
    rebound(&mut w, &[0, 1, 2, 3, 4]);
    w.live.apply_local(&mut w.host, "mine", delete(0)).unwrap();
    w.take();
    assert_eq!(ids(&w), page(&[1, 2, 3, 4]));
}

#[test]
fn a_view_kept_from_the_host_before_never_shows_half_of_a_change_another_view_brings() {
    let mut w = asked_window();
    rebound(&mut w, &[0, 1, 2, 3, 4]);
    // A query of the same rows that shows one of the two the commit changes.
    let mut other = SubscribeRequest { sub_id: 2, ..request(SubMode::Rows) };
    other.spec.limit = Some(1);
    w.live.subscribe(0, other, &schema()).unwrap();
    w.take();
    let title = |w: &World, i: usize| visible(&w.rows[&RowKey::new("Issue", id(i))])["title"].clone();
    for text in ["both", "again"] {
        w.commit(MutationOp::Batch { model: "Issue".into(), id: id(0), ops: vec![put(0, "eng", 1, text), put(1, "eng", 1, text)], sync_groups: None }, true);
        w.take();
        assert!(title(&w, 0).contains(text));
        assert_eq!(title(&w, 0), title(&w, 1));
    }
}

/// The replica was replaced and lacks the window's rows now: the view waits for the server.
fn replaced(w: &mut World) {
    w.live.apply_unpredicted(&mut w.host, |e| e.reset_confirmed_state()).unwrap();
    assert!(w.live.hold_remote(0, 1));
    w.live.asked(0, 1);
    w.take();
}

#[test]
fn a_view_whose_rows_left_the_replica_keeps_them_until_the_server_does_not_answer() {
    for mode in [SubMode::Rows, SubMode::Count] {
        let mut w = World::new(&[(true, 1); IDS], mode);
        // One the tab shows nothing for goes on waiting.
        w.live.unanswered(0, 1);
        assert!(!w.take() && w.result.is_none(), "{mode:?}");
        // One the engine answered itself: with the slice whole.
        w.go_local();
        w.take();
        let before = w.result.clone();
        replaced(&mut w);
        assert_eq!(w.result, before, "{mode:?}");
        w.live.unanswered(0, 1);
        w.take();
        let now = w.result.as_ref().unwrap();
        assert!(now.ids.is_empty() && now.count.unwrap_or(0) == 0, "{mode:?}: {now:?}");
        // The answer that comes after all shows.
        w.window_sync();
        w.take();
        w.assert_shows_the_servers().unwrap();
    }
}

#[test]
fn a_view_kept_from_the_host_before_is_released_when_its_rows_are_gone() {
    for mode in [SubMode::Rows, SubMode::Count] {
        let mut w = World::new(&[(true, 1); IDS], mode);
        w.window_sync();
        w.take();
        rebound(&mut w, &[0]);
        replaced(&mut w);
        w.live.unanswered(0, 1);
        w.take();
        let now = w.result.as_ref().unwrap();
        assert!(now.ids.is_empty() && now.count.unwrap_or(0) == 0, "{mode:?}: {now:?}");
    }
}

#[test]
fn a_tabs_own_write_shows_in_a_view_that_waits() {
    let mut w = World::new(&[(true, 1); IDS], SubMode::Rows);
    w.go_local();
    w.take();
    replaced(&mut w);
    w.live.apply_local(&mut w.host, "mine", put(IDS, "eng", 0, "mine")).unwrap();
    w.take();
    assert_eq!(ids(&w), page(&[IDS]));
}

#[test]
fn rows_the_user_lost_leave_a_view_that_waits_at_once() {
    let mut w = World::new(&[(true, 1); IDS], SubMode::Rows);
    let grouped = |i: usize, group: &str| MutationOp::Patch {
        model: "Issue".into(),
        id: id(i),
        fields: BTreeMap::new(),
        sync_groups: Some(vec![group.into()]),
    };
    w.commit(grouped(0, "g:1"), false);
    w.commit(grouped(1, "g:2"), false);
    // A window that waits for a page without them, and a view whose slice is on its way.
    for slice in [false, true] {
        if slice {
            w.go_local();
        } else {
            w.window_sync();
        }
        w.take();
        assert_eq!(ids(&w), page(&[0, 1, 2, 3, 4]), "slice {slice}");
        assert!(w.live.hold_remote(0, 1));
        w.live.asked(0, 1);
        w.live.purge_unauthorized_rows(&mut w.host, &["g:1".to_string()].into()).unwrap();
        w.take();
        assert_eq!(ids(&w), if slice { page(&[0, 2, 3, 4, 5]) } else { page(&[0, 2, 3, 4]) }, "slice {slice}");
    }
}

#[test]
fn a_waiting_write_into_a_group_the_user_lacks_does_not_make_a_connect_run_the_views() {
    let mut w = World::new(&[(true, 1); IDS], SubMode::Rows);
    w.go_local();
    let mut op = put(IDS, "ops", 0, "mine");
    if let MutationOp::Put { sync_groups, .. } = &mut op {
        *sync_groups = vec!["g:2".into()];
    }
    w.live.apply_local(&mut w.host, "mine", op).unwrap();
    w.live.apply_unpredicted(&mut w.host, |e| e.complete(["g:1".to_string()].into())).unwrap();
    w.take();
    assert!(w.live.hold_remote(0, 1));
    w.live.confirm_groups(&mut w.host, &["g:1".to_string()].into(), &["g:1".to_string()].into()).unwrap();
    assert!(w.live.is_waiting(0, 1));
    assert_eq!(w.host.pending_mutations().len(), 1);
}

#[test]
fn a_cleared_view_stays_empty_until_its_rows_are_all_back() {
    let mut w = World::new(&[(true, 1); IDS], SubMode::Rows);
    w.go_local();
    w.take();
    assert!(w.live.hold_remote(0, 1));
    w.live.clear(&mut w.host).unwrap();
    w.take();
    assert_eq!(ids(&w), page(&[]));
    // Another query's answer brings one of them.
    let key = RowKey::new("Issue", id(0));
    let row = w.server.confirmed_view().get_raw(&key).unwrap().unwrap();
    w.live.hydrate_rows(&mut w.host, &[(key, row)], None).unwrap();
    w.take();
    assert_eq!(ids(&w), page(&[]));
    w.go_local();
    w.take();
    assert_eq!(ids(&w), page(&[0, 1, 2, 3, 4]));
}
