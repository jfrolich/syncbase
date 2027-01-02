//! The server through its public interfaces: `Workspace` (commits, reads,
//! jobs, reopen) and HTTP (the client contract, JSON and `SBW1`).

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::{name_of, request, rid, schema, with_rids, TempDir};
use syncbase_core::{decode_wire, encode_wire, SyncFilter, WireValue};
use syncbase_server::value::{self, parse_json, to_json};
use syncbase_server::{CommitOutcome, CommitRequest, Mutation, Options, Server, Workspace};
use tokio::net::TcpStream;

mod common;

fn open(dir: &Path, opts: Options) -> Arc<Workspace> {
    Workspace::open(dir, schema(), opts).unwrap()
}

fn js(text: &str) -> WireValue {
    parse_json(text.as_bytes()).unwrap()
}

fn put(cid: &str, id: &str, team: &str, status: &str, priority: i64, title: &str) -> Mutation {
    mutation(
        cid,
        &format!(
            r#"{{"op":"put","model":"Issue","id":"{id}","fields":{{"title":"{title}","teamId":"{team}","status":"{status}","priority":{priority}}},"syncGroups":["{team}"]}}"#
        ),
    )
}

/// `op` names its rows; the server gets their `rid`s.
fn mutation(cid: &str, op: &str) -> Mutation {
    let mut op: serde_json::Value = serde_json::from_str(op).unwrap();
    with_rids(&mut op);
    Mutation {
        client_event_id: cid.into(),
        op: value::mutation_op(&js(&op.to_string())),
    }
}

fn caller(groups: &[&str], mutations: Vec<Mutation>) -> CommitRequest {
    CommitRequest {
        user_id: "u".into(),
        sync_groups: groups.iter().map(|g| g.to_string()).collect(),
        failed: None,
        answered: true,
        mutations,
    }
}

async fn commit(ws: &Workspace, groups: &[&str], mutations: Vec<Mutation>) -> CommitOutcome {
    ws.commit(caller(groups, mutations)).await.unwrap()
}

fn filter(groups: &[&str]) -> SyncFilter {
    SyncFilter {
        sync_groups: groups.iter().map(|g| g.to_string()).collect(),
        subscriptions: Default::default(),
    }
}

/// Names of the hits of a client-shaped spec, and the result's `total`.
fn ids(ws: &Workspace, spec: &str, groups: &[&str]) -> (Vec<String>, Option<usize>) {
    let spec = value::query_spec(&js(spec)).unwrap();
    let (r, _) = ws.query(&spec, &filter(groups)).unwrap();
    (r.hits.iter().map(|h| name_of(&h.id)).collect(), r.total)
}

fn field(ws: &Workspace, id: &str, name: &str) -> Option<syncbase_core::Value> {
    let spec = value::query_spec(&js(&format!(
        r#"{{"model":"Issue","filter":{{"type":"eq","field":"_id","value":"{}"}},"limit":1}}"#,
        rid(id)
    )))
    .unwrap();
    let (r, _) = ws.query(&spec, &filter(&["a", "b"])).unwrap();
    r.hits.first().and_then(|h| h.fields.get(name).cloned())
}

#[tokio::test]
async fn put_patch_delete_idempotency_and_sync_groups() {
    let dir = TempDir::new("crud");
    let ws = open(&dir.0, Options::default());

    let out = commit(
        &ws,
        &["a", "b"],
        vec![
            put("c1", "i1", "a", "open", 1, "first"),
            put("c2", "i2", "b", "open", 2, "second"),
        ],
    )
    .await;
    assert_eq!(out.events.len(), 2);
    assert!(out.rejected.is_empty());
    assert_eq!(out.head_seq, 2);

    // A patch keeps the other fields; reads see it at once.
    commit(
        &ws,
        &["a"],
        vec![mutation(
            "c3",
            r#"{"op":"patch","model":"Issue","id":"i1","fields":{"status":"done"}}"#,
        )],
    )
    .await;
    assert_eq!(
        field(&ws, "i1", "status"),
        Some(syncbase_core::Value::String("done".into()))
    );
    assert_eq!(
        field(&ws, "i1", "title"),
        Some(syncbase_core::Value::String("first".into()))
    );

    // A retry is acknowledged, not applied again (the patch to "open" would otherwise win).
    commit(
        &ws,
        &["a"],
        vec![mutation(
            "c4",
            r#"{"op":"patch","model":"Issue","id":"i1","fields":{"status":"open"}}"#,
        )],
    )
    .await;
    let retry = commit(
        &ws,
        &["a"],
        vec![mutation(
            "c3",
            r#"{"op":"patch","model":"Issue","id":"i1","fields":{"status":"done"}}"#,
        )],
    )
    .await;
    assert_eq!(retry.acked_client_event_ids, vec!["c3".to_string()]);
    assert!(retry.events.is_empty());
    assert_eq!(
        field(&ws, "i1", "status"),
        Some(syncbase_core::Value::String("open".into()))
    );

    // Reads see only the caller's groups.
    assert_eq!(
        ids(&ws, r#"{"model":"Issue","sort":[{"field":"_id"}]}"#, &["a"]).0,
        vec!["i1"]
    );
    assert_eq!(
        ids(
            &ws,
            r#"{"model":"Issue","sort":[{"field":"_id"}]}"#,
            &["a", "b"]
        )
        .0,
        vec!["i1", "i2"]
    );

    // Writes: a row of another group, a row moved into a group the caller lacks, a reserved model.
    let denied = commit(
        &ws,
        &["a"],
        vec![
            mutation(
                "d1",
                r#"{"op":"patch","model":"Issue","id":"i2","fields":{"status":"x"}}"#,
            ),
            put("d2", "i3", "b", "open", 1, "sneaky"),
            mutation(
                "d3",
                r#"{"op":"put","model":"__sb_dedup","id":"x","fields":{}}"#,
            ),
            mutation("d4", r#"{"op":"put","model":"Nope","id":"x","fields":{}}"#),
            // CRDT bytes for a plain field, alone and in a batch.
            mutation(
                "d5",
                r#"{"op":"crdtUpdate","model":"Issue","id":"i1","field":"teamId","update":[1]}"#,
            ),
            mutation(
                "d6",
                r#"{"op":"batch","model":"Issue","id":"i1","ops":[{"op":"crdtUpdate","model":"Issue","id":"i1","field":"title","update":[1]}]}"#,
            ),
            // A plain value for a CRDT field, alone and in a batch.
            mutation(
                "d7",
                r#"{"op":"patch","model":"Issue","id":"i1","fields":{"body":null}}"#,
            ),
            mutation(
                "d8",
                r#"{"op":"batch","model":"Issue","id":"i1","ops":[{"op":"put","model":"Issue","id":"i1","fields":{"body":"x"},"syncGroups":["a"]}]}"#,
            ),
        ],
    )
    .await;
    let reasons: Vec<&str> = denied.rejected.iter().map(|r| r.reason.as_str()).collect();
    assert_eq!(
        reasons,
        vec![
            "forbidden: user lacks sync group access to target row",
            "forbidden: user lacks sync group access to target sync groups",
            "forbidden: reserved system model",
            "unknown model: Nope",
            "invalid CRDT field: 'Issue.teamId' is not one",
            "invalid CRDT field: 'Issue.title' is not one",
            "invalid write: 'Issue.body' is a CRDT field, which takes only CRDT updates",
            "invalid write: 'Issue.body' is a CRDT field, which takes only CRDT updates",
        ]
    );
    assert!(denied.events.is_empty());

    // A delete hides the row; a patch cannot revive it; a put can.
    commit(
        &ws,
        &["a"],
        vec![mutation(
            "e1",
            r#"{"op":"delete","model":"Issue","id":"i1"}"#,
        )],
    )
    .await;
    assert_eq!(
        ids(&ws, r#"{"model":"Issue"}"#, &["a"]).0,
        Vec::<String>::new()
    );
    let revive = commit(
        &ws,
        &["a"],
        vec![mutation(
            "e2",
            r#"{"op":"patch","model":"Issue","id":"i1","fields":{"status":"y"}}"#,
        )],
    )
    .await;
    assert_eq!(
        revive.rejected[0].reason,
        "conflict: cannot patch or update a deleted row"
    );
    commit(&ws, &["a"], vec![put("e3", "i1", "a", "back", 1, "again")]).await;
    assert_eq!(
        field(&ws, "i1", "status"),
        Some(syncbase_core::Value::String("back".into()))
    );

    // Within one group, a later write sees an earlier one: the put creates the
    // row in "a", so a caller in "a" may patch it in the same group.
    let both = futures_join(
        ws.commit(caller(
            &["a"],
            vec![put("g1", "i9", "a", "open", 3, "nine")],
        )),
        ws.commit(caller(
            &["a"],
            vec![mutation(
                "g2",
                r#"{"op":"patch","model":"Issue","id":"i9","fields":{"status":"done"}}"#,
            )],
        )),
    )
    .await;
    let (put, patch) = (both.0.unwrap(), both.1.unwrap());
    assert!(put.rejected.is_empty());
    assert!(patch.rejected.is_empty());
    // Over HTTP (`blood/server-tests`) the patch can arrive first. The later write wins.
    let last = if put.events[0].event.seq < patch.events[0].event.seq { "done" } else { "open" };
    assert_eq!(
        field(&ws, "i9", "status"),
        Some(syncbase_core::Value::String(last.into()))
    );
    ws.close();
}

#[tokio::test]
async fn a_row_id_that_is_not_a_lowercase_uuid_is_refused_on_every_kind_of_write() {
    let dir = TempDir::new("row-ids");
    let ws = open(&dir.0, Options::default());
    let good = "0b9fcb29-5c0a-7c53-8d2e-000000000001";
    let bad = [
        "i1".to_string(),
        good.to_uppercase(),
        good.replace('-', ""),
        format!("{{{good}}}"),
        format!("{good}\n"),
    ];
    let ops = |id: &str| {
        let id = serde_json::Value::from(id);
        [
            serde_json::json!({"op": "put", "model": "Issue", "id": id, "fields": {}, "syncGroups": ["a"]}),
            serde_json::json!({"op": "patch", "model": "Issue", "id": id, "fields": {"status": "x"}}),
            serde_json::json!({"op": "crdtUpdate", "model": "Issue", "id": id, "field": "body", "update": [0, 0]}),
            serde_json::json!({"op": "delete", "model": "Issue", "id": id}),
            serde_json::json!({"op": "batch", "model": "Issue", "id": good, "ops": [{"op": "delete", "model": "Issue", "id": id}]}),
        ]
    };
    let send = |cid: String, op: serde_json::Value| Mutation {
        client_event_id: cid,
        op: value::mutation_op(&js(&op.to_string())),
    };
    for id in &bad {
        let muts = ops(id).into_iter().enumerate();
        let out = commit(&ws, &["a"], muts.map(|(i, op)| send(format!("{id}-{i}"), op)).collect()).await;
        assert!(out.events.is_empty());
        let reasons: Vec<String> = out.rejected.into_iter().map(|r| r.reason).collect();
        let want = format!("invalid row ID '{id}': it must be a UUID, lowercase and with dashes");
        assert_eq!(reasons, vec![want; 5]);
    }
    let muts = ops(good).into_iter().enumerate();
    let out = commit(&ws, &["a"], muts.map(|(i, op)| send(format!("good-{i}"), op)).collect()).await;
    assert_eq!((out.events.len(), out.rejected.len()), (5, 0), "{:?}", out.rejected);
    ws.close();
}

#[tokio::test]
async fn a_private_row_is_not_made_public_by_an_edit() {
    const CLEARED: &str = "forbidden: cannot clear the sync groups of a row: that makes it public";
    const FOREIGN: &str = "forbidden: user lacks sync group access to target row";
    let dir = TempDir::new("cleared-groups");
    let ws = open(&dir.0, Options::default());
    // A `body` of "a" by the client 5.
    let crdt = r#""op":"crdtUpdate","field":"body","update":[1,1,5,0,4,1,1,116,1,97,0]"#;
    let op = |id: &str, op: &str| format!(r#"{{"model":"Issue","id":"{id}",{op}}}"#);
    let all = r#"{"model":"Issue","sort":[{"field":"_id"}]}"#;

    commit(
        &ws,
        &["a"],
        vec![
            put("1", "live", "a", "open", 1, "secret"),
            put("2", "gone", "a", "open", 1, "secret"),
            mutation("3", &op("gone", r#""op":"delete""#)),
            mutation("4", &op("public", r#""op":"put","fields":{"title":"x"}"#)),
        ],
    )
    .await;

    // In memory, and then from a segment.
    for round in ["m", "s"] {
        let clears = [
            op("live", r#""op":"patch","fields":{},"syncGroups":[]"#),
            op("live", &format!(r#"{crdt},"syncGroups":[]"#)),
            op("live", r#""op":"delete","syncGroups":[]"#),
            op("live", &format!(r#""op":"batch","syncGroups":[],"ops":[{}]"#, op("live", r#""op":"patch","fields":{}"#))),
            op("live", &format!(r#""op":"batch","syncGroups":[],"ops":[{}]"#, op("live", r#""op":"put","fields":{}"#))),
            op("public", &format!(r#""op":"batch","ops":[{}]"#, op("live", r#""op":"patch","fields":{},"syncGroups":[]"#))),
            op("gone", r#""op":"patch","fields":{},"syncGroups":[]"#),
            op("gone", r#""op":"delete","syncGroups":[]"#),
        ];
        // Who is not in the groups of a deleted row does not get its old fields by putting it back.
        let foreign = [
            op("gone", r#""op":"put","fields":{},"syncGroups":["b"]"#),
            op("gone", r#""op":"put","fields":{}"#),
            op("gone", r#""op":"delete""#),
        ];
        for (groups, ops, reason) in [("b", &foreign[..], FOREIGN), ("a", &clears[..], CLEARED)] {
            let n = ops.len();
            let muts = ops.iter().enumerate().map(|(i, op)| mutation(&format!("{round}-{groups}{i}"), op)).collect();
            let out = commit(&ws, &[groups], muts).await;
            let reasons: Vec<&str> = out.rejected.iter().map(|r| r.reason.as_str()).collect();
            assert_eq!(reasons, vec![reason; n], "{:?}", out.events);
        }
        assert_eq!(ids(&ws, all, &["b"]).0, ["public"]);
        ws.flush().unwrap();
    }

    // None of these takes the groups of a private row away.
    let allowed = [
        op("live", r#""op":"put","fields":{"status":"done"},"syncGroups":[]"#),
        op("live", r#""op":"patch","fields":{"status":"done"}"#),
        op("public", r#""op":"patch","fields":{},"syncGroups":[]"#),
        op("public", &format!(r#"{crdt},"syncGroups":[]"#)),
        op("public", r#""op":"delete","syncGroups":[]"#),
        op("new", r#""op":"put","fields":{},"syncGroups":[]"#),
        op("newer", &format!(r#""op":"batch","syncGroups":[],"ops":[{}]"#, op("newer", r#""op":"put","fields":{}"#))),
        // A member brings a row back in the groups that it had.
        op("gone", r#""op":"put","fields":{},"syncGroups":[]"#),
        op("live", r#""op":"delete""#),
        op("live", r#""op":"put","fields":{},"syncGroups":[]"#),
    ];
    let n = allowed.len();
    let muts = allowed.iter().enumerate().map(|(i, op)| mutation(&format!("ok{i}"), op)).collect();
    let out = commit(&ws, &["a"], muts).await;
    assert_eq!((out.events.len(), out.rejected.len()), (n, 0), "{:?}", out.rejected);
    assert_eq!(ids(&ws, all, &["a"]).0, ["gone", "live", "new", "newer"]);
    assert_eq!(ids(&ws, all, &["b"]).0, ["new", "newer"]);
    let heard = ws.delta(0, &["b".into()], 0).unwrap();
    assert!(heard.events.iter().all(|e| !format!("{e:?}").contains("secret")));
    ws.close();
}

#[tokio::test]
async fn a_user_over_the_rate_limit_is_refused_and_its_retries_are_acknowledged() {
    let dir = TempDir::new("rate");
    let opts = Options { rate_limit_per_sec: 2, ..Options::default() };
    let ws = open(&dir.0, opts);
    let of = |user: &str, cids: &[&str]| CommitRequest {
        user_id: user.into(),
        ..caller(&["a"], cids.iter().map(|cid| put(cid, cid, "a", "open", 1, "x")).collect())
    };
    // The mutations of a request are checked as of one moment.
    let out = ws.commit(of("u", &["1", "2", "1", "3"])).await.unwrap();
    assert_eq!((out.events.len(), out.acked_client_event_ids), (2, vec!["1".to_string()]));
    let why: Vec<_> = out.rejected.iter().map(|r| (r.client_event_id.as_str(), r.reason.as_str())).collect();
    assert_eq!(why, [("3", "rate limit exceeded")]);
    // A retry takes no token, and another user has tokens of its own.
    let out = ws.commit(of("u", &["1", "2", "1", "2"])).await.unwrap();
    assert_eq!((out.acked_client_event_ids.len(), out.rejected.len()), (4, 0));
    let out = ws.commit(of("v", &["4", "5"])).await.unwrap();
    assert_eq!((out.events.len(), out.rejected.len()), (2, 0));
    ws.close();
}

async fn futures_join<A: std::future::Future, B: std::future::Future>(
    a: A,
    b: B,
) -> (A::Output, B::Output) {
    tokio::join!(a, b)
}

#[tokio::test]
async fn queries_sort_page_count_search_and_aggregate() {
    let dir = TempDir::new("query");
    let ws = open(&dir.0, Options::default());
    let rows = [
        ("r1", "a", "open", 5, "cache segment flush"),
        ("r2", "a", "done", 3, "segment merge"),
        ("r3", "b", "open", 9, "cache warm"),
        ("r4", "a", "open", 1, "unrelated words"),
        ("r5", "b", "done", 7, "segment segment cache"),
    ];
    let muts = rows
        .iter()
        .map(|(id, t, s, p, title)| put(&format!("c-{id}"), id, t, s, *p, title))
        .collect();
    commit(&ws, &["a", "b"], muts).await;

    // Sorted by a number, newest first, two at a time through the cursor.
    let spec = r#"{"model":"Issue","sort":[{"field":"priority","direction":"desc"}],"limit":2,"includeTotal":true}"#;
    let mut seen = Vec::new();
    let mut spec_v = js(spec);
    loop {
        let parsed = value::query_spec(&spec_v).unwrap();
        let (r, _) = ws.query(&parsed, &filter(&["a", "b"])).unwrap();
        assert_eq!(r.total, Some(5));
        seen.extend(r.hits.iter().map(|h| name_of(&h.id)));
        let Some(cursor) = r.next_cursor else { break };
        // The cursor goes back as the client sends it (plain values).
        let mut e = syncbase_server::emit::Json::default();
        value::query_result(
            &mut e,
            &syncbase_core::QueryResult {
                hits: vec![],
                total: None,
                has_next: true,
                next_cursor: Some(cursor),
            },
            0,
            &[],
        );
        let client_cursor = parse_json(&e.finish())
            .unwrap()
            .get("nextCursor")
            .unwrap()
            .clone();
        let WireValue::Object(mut entries) = js(spec) else {
            unreachable!()
        };
        entries.push(("after".into(), client_cursor));
        spec_v = WireValue::Object(entries);
    }
    assert_eq!(seen, vec!["r3", "r5", "r1", "r2", "r4"]);

    // Compound filter; a count without hits.
    let (hits, _) = ids(
        &ws,
        r#"{"model":"Issue","filter":{"type":"and","clauses":[{"type":"eq","field":"teamId","value":"a"},{"type":"eq","field":"status","value":"open"}]},"sort":[{"field":"_id"}]}"#,
        &["a", "b"],
    );
    assert_eq!(hits, vec!["r1", "r4"]);
    assert_eq!(ids(&ws, r#"{"model":"Issue","filter":{"type":"range","field":"priority","gte":3,"lt":8},"limit":1,"includeTotal":true}"#, &["a", "b"]).1, Some(3));

    // Full text: every word must match; more occurrences rank higher.
    let (hits, _) = ids(
        &ws,
        r#"{"model":"Issue","filter":{"type":"text","field":"title","query":"segment"},"sort":[{"field":"_score","direction":"desc"}],"limit":10}"#,
        &["a", "b"],
    );
    assert_eq!(hits[0], "r5");
    assert_eq!(
        hits.iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        ["r1", "r2", "r5"].map(String::from).into()
    );
    let (hits, _) = ids(
        &ws,
        r#"{"model":"Issue","filter":{"type":"text","field":"title","query":"cache segment"},"sort":[{"field":"_score","direction":"desc"}]}"#,
        &["a"],
    );
    assert_eq!(hits, vec!["r1"]);

    // Count per status, over the caller's groups only.
    let spec = value::query_spec(&js(r#"{"model":"Issue","aggregate":{"groups":[{"name":"status","field":"status","form":"value"}],"measures":[{"name":"n","kind":"countAll"}]}}"#)).unwrap();
    let (agg, _) = ws.aggregate(&spec, &filter(&["a"])).unwrap();
    let counts: Vec<(String, String)> = agg
        .groups
        .iter()
        .map(|g| {
            (
                format!("{:?}", g.columns["status"]),
                format!("{:?}", g.columns["n"]),
            )
        })
        .collect();
    assert_eq!(
        counts,
        vec![
            (r#"String("done")"#.into(), "I64(1)".into()),
            (r#"String("open")"#.into(), "I64(2)".into())
        ]
    );
    ws.close();
}

#[tokio::test]
async fn concurrent_commits_share_groups_and_get_distinct_seqs() {
    let dir = TempDir::new("group");
    // Small groups: a retry often lands in a group applied while its first
    // try's group still waits for its fsync.
    let ws = open(
        &dir.0,
        Options {
            max_group_mutations: 4,
            ..Options::default()
        },
    );
    // Every mutation is sent twice (a client retry): it commits once.
    let tasks: Vec<_> = (0..128)
        .map(|n| {
            let ws = ws.clone();
            let i = n % 64;
            tokio::spawn(async move {
                let team = if i % 2 == 0 { "a" } else { "b" };
                ws.commit(caller(
                    &["a", "b"],
                    vec![put(
                        &format!("c{i}"),
                        &format!("r{i:02}"),
                        team,
                        "open",
                        i,
                        "t",
                    )],
                ))
                .await
                .unwrap()
            })
        })
        .collect();
    let mut seqs = Vec::new();
    let mut acked = 0;
    for t in tasks {
        let out = t.await.unwrap();
        assert!(out.rejected.is_empty());
        seqs.extend(out.events.iter().map(|r| r.event.seq));
        acked += out.acked_client_event_ids.len();
    }
    seqs.sort();
    assert_eq!(seqs, (1..=64).collect::<Vec<u64>>());
    assert_eq!(acked, 64);
    assert_eq!(ws.head_seq(), 64);
    assert_eq!(
        ids(
            &ws,
            r#"{"model":"Issue","limit":1,"includeTotal":true}"#,
            &["a", "b"]
        )
        .1,
        Some(64)
    );
    // The history holds every group, in order.
    let delta = ws.delta(0, &["a".into(), "b".into()], 0).unwrap();
    let history: Vec<u64> = delta.events.iter().map(|r| r.event.seq).collect();
    assert_eq!(history, (1..=64).collect::<Vec<u64>>());
    ws.close();
}

#[tokio::test]
async fn reopen_replays_the_wal_and_cuts_a_torn_tail() {
    let dir = TempDir::new("reopen");
    {
        let ws = open(&dir.0, Options::default());
        commit(
            &ws,
            &["a"],
            vec![
                put("c1", "i1", "a", "open", 1, "one"),
                put("c2", "i2", "a", "open", 2, "two"),
            ],
        )
        .await;
        commit(
            &ws,
            &["a"],
            vec![mutation(
                "c3",
                r#"{"op":"patch","model":"Issue","id":"i1","fields":{"status":"done"}}"#,
            )],
        )
        .await;
        ws.close();
    }
    // A crash mid-append leaves half a record at the end of the last WAL file.
    let mut files: Vec<_> = std::fs::read_dir(dir.0.join("wal"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    files.sort();
    let last = files.last().unwrap();
    let mut bytes = std::fs::read(last).unwrap();
    bytes.extend_from_slice(&[200, 0, 0, 0, 1, 2, 3]);
    std::fs::write(last, bytes).unwrap();

    let ws = open(&dir.0, Options::default());
    assert_eq!(ws.head_seq(), 3);
    assert_eq!(
        field(&ws, "i1", "status"),
        Some(syncbase_core::Value::String("done".into()))
    );
    // Idempotency survives the restart, and new commits continue the sequence.
    let retry = commit(
        &ws,
        &["a"],
        vec![mutation(
            "c3",
            r#"{"op":"patch","model":"Issue","id":"i1","fields":{"status":"done"}}"#,
        )],
    )
    .await;
    assert_eq!(retry.acked_client_event_ids, vec!["c3".to_string()]);
    let next = commit(&ws, &["a"], vec![put("c4", "i3", "a", "open", 3, "three")]).await;
    assert_eq!(next.events[0].event.seq, 4);
    ws.close();
    let ws = open(&dir.0, Options::default());
    assert_eq!(
        ids(&ws, r#"{"model":"Issue","sort":[{"field":"_id"}]}"#, &["a"]).0,
        vec!["i1", "i2", "i3"]
    );
    ws.close();
}

#[tokio::test]
async fn flush_and_compaction_read_segments_and_tail_together() {
    let dir = TempDir::new("jobs");
    let opts = Options {
        flush_rows: 40,
        compact_l0: 3,
        ..Options::default()
    };
    let ws = open(&dir.0, opts.clone());
    for batch in 0..10 {
        let muts = (0..25)
            .map(|k| {
                let i = batch * 25 + k;
                put(
                    &format!("c{i}"),
                    &format!("r{i:03}"),
                    if i % 2 == 0 { "a" } else { "b" },
                    "open",
                    i as i64,
                    &format!("word{} common", i % 7),
                )
            })
            .collect();
        commit(&ws, &["a", "b"], muts).await;
        // Let the jobs catch up after each batch: a flush every 50 rows, and a compaction once
        // three level-0 segments wait. Without it, commits that outrun the job thread are
        // flushed as two big segments and no compaction is due.
        ws.settle().unwrap();
    }
    let state = ws.describe();
    assert!(state.contains("L1"), "a compaction ran: {state}");

    // Writes after the flushes stay in the memtable: an update, a delete, a new row.
    commit(
        &ws,
        &["a", "b"],
        vec![
            mutation("u1", r#"{"op":"patch","model":"Issue","id":"r010","fields":{"status":"done","title":"fresh common"}}"#),
            mutation("u2", r#"{"op":"delete","model":"Issue","id":"r011"}"#),
            put("u3", "r999", "a", "done", 999, "fresh"),
        ],
    )
    .await;
    let check = |ws: &Workspace| {
        let all = &["a", "b"];
        assert_eq!(
            ids(
                ws,
                r#"{"model":"Issue","limit":1,"includeTotal":true}"#,
                all
            )
            .1,
            Some(250)
        );
        assert_eq!(ids(ws, r#"{"model":"Issue","filter":{"type":"eq","field":"status","value":"done"},"sort":[{"field":"_id"}]}"#, all).0, vec!["r010", "r999"]);
        assert_eq!(ids(ws, r#"{"model":"Issue","filter":{"type":"text","field":"title","query":"fresh"},"sort":[{"field":"_id"}]}"#, all).0, vec!["r010", "r999"]);
        // r010 lost its old word, r011 is gone: `word3` matches i % 7 == 3 except those two.
        let expected: Vec<String> = (0..250)
            .filter(|i| i % 7 == 3 && *i != 10 && *i != 11)
            .map(|i| format!("r{i:03}"))
            .collect();
        assert_eq!(ids(ws, r#"{"model":"Issue","filter":{"type":"text","field":"title","query":"word3"},"sort":[{"field":"_id"}]}"#, all).0, expected);
        assert_eq!(ids(ws, r#"{"model":"Issue","filter":{"type":"range","field":"priority","gte":240},"sort":[{"field":"priority","direction":"desc"}],"limit":3}"#, all).0, vec!["r999", "r249", "r248"]);
    };
    check(&ws);
    ws.flush().unwrap();
    assert!(
        ws.describe().starts_with("0 unflushed rows"),
        "{}",
        ws.describe()
    );
    check(&ws);
    ws.close();
    let ws = open(&dir.0, opts);
    check(&ws);
    ws.close();
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_contract_in_json_and_sbw1() {
    let dir = TempDir::new("http");
    let server = Server::new(dir.0.clone(), schema(), Options::default());
    let (addr, _task) = syncbase_server::start(server.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let mut conn = TcpStream::connect(addr).await.unwrap();

    assert_eq!(
        request(&mut conn, "GET", "/health", &[], b"").await,
        (200, br#"{"ok":true}"#.to_vec())
    );
    let json = [
        ("content-type", "application/json"),
        ("x-user", "u"),
        ("x-workspace", "w1"),
        ("x-groups", "a,b"),
    ];
    assert_eq!(
        request(
            &mut conn,
            "POST",
            "/sync/query",
            &[("content-type", "application/json")],
            b"{}"
        )
        .await
        .0,
        401
    );

    let body = r#"{"mutations":[
      {"localSeq":1,"clientEventId":"c1","op":{"op":"put","model":"Issue","id":"i1","fields":{"title":"hello world","teamId":"a","status":"open","priority":2.5},"syncGroups":["a"]}},
      {"localSeq":2,"clientEventId":"c2","op":{"op":"put","model":"Issue","id":"i2","fields":{"title":"hello","teamId":"b","status":"done","priority":7},"syncGroups":["b"]}},
      {"localSeq":3,"clientEventId":"c3","op":{"op":"put","model":"Issue","id":"i3","fields":{"title":"x","teamId":"c","status":"done","priority":1},"syncGroups":["c"]}}]}"#
        .replace("\"i1\"", &format!("{:?}", rid("i1")))
        .replace("\"i2\"", &format!("{:?}", rid("i2")))
        .replace("\"i3\"", &format!("{:?}", rid("i3")));
    let (status, res) = request(&mut conn, "POST", "/sync/mutate", &json, body.as_bytes()).await;
    assert_eq!(status, 200);
    let res = parse_json(&res).unwrap();
    assert_eq!(res.get("headSeq"), Some(&WireValue::Int(2)));
    let WireValue::Array(events) = res.get("events").unwrap() else {
        panic!()
    };
    assert_eq!(events.len(), 2);
    assert_eq!(
        to_json(&events[0]),
        r#"{"seq":1,"clientEventId":"c1","op":{"op":"put","model":"Issue","id":"i1","fields":{"priority":2.5,"status":"open","teamId":"a","title":"hello world"},"syncGroups":["a"]},"syncGroups":["a"]}"#.replace("\"i1\"", &format!("{:?}", rid("i1"))).into_bytes()
    );
    assert_eq!(
        to_json(res.get("rejected").unwrap()),
        br#"[{"clientEventId":"c3","reason":"forbidden: user lacks sync group access to target sync groups"}]"#.to_vec()
    );

    // The same query as JSON and as SBW1 (request and response) answers the same value.
    let spec = br#"{"spec":{"model":"Issue","filter":{"type":"text","field":"title","query":"hello"},"sort":[{"field":"_score","direction":"desc"}],"limit":1,"includeTotal":true}}"#;
    let (status, json_res) = request(&mut conn, "POST", "/sync/query", &json, spec).await;
    assert_eq!(status, 200);
    let bin = [
        ("content-type", "application/x-syncbase-bin"),
        ("accept", "application/x-syncbase-bin"),
        ("x-user", "u"),
        ("x-workspace", "w1"),
        ("x-groups", "a,b"),
    ];
    let (status, bin_res) = request(
        &mut conn,
        "POST",
        "/sync/query",
        &bin,
        &encode_wire(&parse_json(spec).unwrap()),
    )
    .await;
    assert_eq!(status, 200);
    let from_bin = decode_wire(&bin_res).unwrap();
    assert_eq!(to_json(&from_bin), json_res);
    // SBW1 is byte for byte what the core codec writes for that value.
    assert_eq!(encode_wire(&from_bin), bin_res);
    let parsed = parse_json(&json_res).unwrap();
    assert_eq!(parsed.get("total"), Some(&WireValue::Int(2)));
    assert_eq!(parsed.get("hasNext"), Some(&WireValue::Bool(true)));
    let hit = match parsed.get("hits") {
        Some(WireValue::Array(h)) => h[0].clone(),
        _ => panic!(),
    };
    assert_eq!(hit.get("id"), Some(&WireValue::String(rid("i2"))));
    assert!(hit
        .get("score")
        .and_then(WireValue::as_f64)
        .is_some_and(|s| s > 0.0));
    assert_eq!(
        hit.get("row").and_then(|r| r.get("syncGroups")),
        Some(&WireValue::Array(vec![WireValue::String("b".into())]))
    );
    assert!(parsed.get("nextCursor").is_some());

    // `syncGroups` in the body narrows the caller's groups (never widens them).
    let narrowed = br#"{"spec":{"model":"Issue","aggregate":{"groups":[{"name":"status","field":"status","form":"value"}],"measures":[{"name":"n","kind":"countAll"}]}},"syncGroups":["a","c"]}"#;
    let (status, res) = request(&mut conn, "POST", "/sync/aggregate", &json, narrowed).await;
    assert_eq!(status, 200);
    assert_eq!(
        String::from_utf8(res).unwrap(),
        r#"{"groups":[{"columns":{"n":1,"status":"open"}}],"totalGroups":1,"hasNext":false,"headSeq":2,"syncGroups":["a"]}"#
    );

    // Client mistakes are 400s with a message.
    let (status, res) = request(
        &mut conn,
        "POST",
        "/sync/aggregate",
        &json,
        br#"{"spec":{"model":"Issue"}}"#,
    )
    .await;
    assert_eq!(status, 400);
    assert!(String::from_utf8(res)
        .unwrap()
        .contains("requires spec.aggregate"));
    assert_eq!(
        request(
            &mut conn,
            "POST",
            "/sync/query",
            &json,
            br#"{"model":"Nope"}"#
        )
        .await
        .0,
        400
    );

    // The driver's commands.
    let (status, res) = request(
        &mut conn,
        "POST",
        "/_admin/flush",
        &[("x-workspace", "w1")],
        b"",
    )
    .await;
    assert_eq!((status, res), (200, br#"{"result":"ok"}"#.to_vec()));
    let (_, res) = request(
        &mut conn,
        "GET",
        "/_admin/describe",
        &[("x-workspace", "w1")],
        b"",
    )
    .await;
    assert!(String::from_utf8(res)
        .unwrap()
        .contains("0 unflushed rows (head 2, flushed 2) and row segments L0: 1"));
    server.close();
}

/// The status that answers a request whose head says it has a body of `len`
/// bytes, of which only a few come.
async fn answer_to_head(addr: std::net::SocketAddr, user: &str, len: usize) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let head =
        format!("POST /sync/mutate HTTP/1.1\r\nhost: x\r\n{user}content-length: {len}\r\n\r\n{{");
    conn.write_all(head.as_bytes()).await.unwrap();
    let mut status = [0; 12];
    tokio::time::timeout(Duration::from_secs(5), conn.read_exact(&mut status))
        .await
        .expect("an answer before the body")
        .unwrap();
    String::from_utf8_lossy(&status[9..]).into()
}

#[tokio::test]
async fn a_body_is_not_awaited_without_a_token_or_past_the_limit() {
    let dir = TempDir::new("bodies");
    let server = Server::new(dir.0.clone(), schema(), Options::default());
    let (addr, _task) = syncbase_server::start(server.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    assert_eq!(answer_to_head(addr, "", 60 << 20).await, "401");
    let user = "x-user: u\r\n";
    assert_eq!(answer_to_head(addr, user, (64 << 20) + 1).await, "413");
    server.close();
}

#[tokio::test]
async fn a_yjs_client_id_over_32_bits_is_rejected_and_the_others_go_in() {
    let dir = TempDir::new("yjs");
    let schema = r#"{"models":{"m":{"name":"m","fields":[{"name":"doc","fieldType":"crdt","crdtCodec":"yrs"}]}}}"#;
    let ws = Workspace::open(&dir.0, serde_json::from_str(schema).unwrap(), Options::default()).unwrap();
    // One insert of "a" by a client of 5 or 4,294,967,296.
    let write = |cid: &str, client: &[u8]| Mutation {
        client_event_id: cid.into(),
        op: Ok(syncbase_core::MutationOp::CrdtUpdate {
            model: "m".into(),
            id: rid("1"),
            field: "doc".into(),
            update: [&[1, 1], client, &[0, 4, 1, 1, 116, 1, 97, 0]].concat(),
            sync_groups: None,
        }),
    };
    let large = [128, 128, 128, 128, 16];
    let out = commit(&ws, &[], vec![write("a", &[5]), write("b", &large), write("c", &[5])]).await;
    assert_eq!((out.events.len(), out.rejected.len(), out.head_seq), (2, 1, 2));
    assert_eq!(out.rejected[0].client_event_id, "b");
    assert_eq!(out.rejected[0].reason, "invalid mutation: a client id in the Yjs update has more than 32 bits");
}

#[tokio::test]
async fn bytes_that_are_not_of_the_codec_are_rejected_and_the_others_go_in() {
    let dir = TempDir::new("damaged");
    let schema = r#"{"models":{"m":{"name":"m","fields":[{"name":"doc","fieldType":"crdt","crdtCodec":"yrs"},
        {"name":"n","fieldType":"crdt","crdtCodec":"pn_counter"},{"name":"own","fieldType":"crdt","crdtCodec":"custom"}]}}}"#;
    let ws = Workspace::open(&dir.0, serde_json::from_str(schema).unwrap(), Options::default()).unwrap();
    let update = |field: &str, update: &[u8]| syncbase_core::MutationOp::CrdtUpdate {
        model: "m".into(), id: rid("1"), field: field.into(), update: update.into(), sync_groups: None,
    };
    let write = |cid: &str, op| Mutation { client_event_id: cid.into(), op: Ok(op) };
    let batch = syncbase_core::MutationOp::Batch { model: "m".into(), id: rid("1"), ops: vec![update("own", &[1]), update("n", &[1, 2, 3])], sync_groups: None };
    // "a" in bold, with marks that are no JSON.
    let marks = [1, 1, 5, 0, 6, 1, 1, 116, 1, 98, 1, 123, 0];
    let out = commit(&ws, &[], vec![
        write("a", update("own", &[1, 2, 3])),
        write("b", update("n", &[1, 2, 3])),
        write("c", update("doc", &[1, 2, 3])),
        write("d", update("doc", &marks)),
        write("e", batch),
        write("f", update("doc", &[1, 1, 5, 0, 4, 1, 1, 116, 1, 97, 0])),
    ]).await;
    assert_eq!((out.events.len(), out.head_seq), (2, 2));
    let why: Vec<_> = out.rejected.iter().map(|r| (r.client_event_id.as_str(), r.reason.as_str())).collect();
    let (n, doc) = ("invalid CRDT update: the bytes for 'm.n' are not of codec 'pn_counter'", "invalid CRDT update: the bytes for 'm.doc' are not of codec 'yrs'");
    assert_eq!(why, [("b", n), ("c", doc), ("d", doc), ("e", n)]);
}
