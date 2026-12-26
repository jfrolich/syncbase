//! The sync protocol `@syncbase/client` speaks: authentication, schemas
//! from lockfiles, `/sync/delta`, `/sync/bootstrap`, `/sync/partial`,
//! `/sync/explain` and the live `/sync/ws` connection.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{name_of, request, rid, with_rids, TempDir};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use syncbase_core::{
    decode_wire, encode_wire, subscription_hash, FieldType, LoadStrategy, SchemaDescriptor,
    WireValue,
};
use syncbase_server::auth::{sign_token, verify_token};
use syncbase_server::value::{self, parse_json, to_json};
use syncbase_server::{Auth, CommitRequest, Mutation, Options, Server, User, Workspace};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

mod common;

/// `Team` loads whole (instant), `Issue` by slice (partial).
const SCHEMA: &str = r#"{"models":{
 "Team":{"name":"Team","loadStrategy":"instant","fields":[{"name":"name","fieldType":"string"}]},
 "Issue":{"name":"Issue","loadStrategy":"partial","fields":[
  {"name":"title","fieldType":"string","fullText":true},
  {"name":"teamId","fieldType":"string","indexed":true},
  {"name":"status","fieldType":"string","indexed":true},
  {"name":"priority","fieldType":"number","indexed":true}
 ],"indexes":[{"name":"team_status","fields":["teamId","status"]}]}}}"#;

fn schema() -> SchemaDescriptor {
    serde_json::from_str(SCHEMA).unwrap()
}

async fn serve(dir: &Path, opts: Options) -> (Arc<Server>, SocketAddr) {
    let server = Server::new(dir.to_path_buf(), schema(), opts);
    let (addr, _task) = syncbase_server::start(server.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    (server, addr)
}

/// `v` names its rows; the server gets their `rid`s.
fn js(mut v: serde_json::Value) -> WireValue {
    with_rids(&mut v);
    parse_json(v.to_string().as_bytes()).unwrap()
}

/// A JSON request with dev-auth headers of `user` in `groups`; the status and the parsed body.
async fn call(
    conn: &mut TcpStream,
    method: &str,
    path: &str,
    user: &str,
    groups: &str,
    mut body: serde_json::Value,
) -> (u16, WireValue) {
    with_rids(&mut body);
    let text = if body.is_null() {
        Vec::new()
    } else {
        body.to_string().into_bytes()
    };
    let (status, res) = request(
        conn,
        method,
        path,
        &[
            ("content-type", "application/json"),
            ("x-user", user),
            ("x-groups", groups),
            ("x-workspace", "w"),
        ],
        &text,
    )
    .await;
    (
        status,
        parse_json(&res)
            .unwrap_or_else(|_| WireValue::String(String::from_utf8_lossy(&res).into())),
    )
}

fn put(
    cid: &str,
    model: &str,
    id: &str,
    fields: serde_json::Value,
    groups: &[&str],
) -> serde_json::Value {
    json!({"clientEventId": cid, "op": {"op": "put", "model": model, "id": id, "fields": fields, "syncGroups": groups}})
}

fn arr(v: Option<&WireValue>) -> Vec<WireValue> {
    match v {
        Some(WireValue::Array(items)) => items.clone(),
        other => panic!("not an array: {other:?}"),
    }
}

fn num(v: Option<&WireValue>) -> f64 {
    v.and_then(WireValue::as_f64).expect("a number")
}

fn s(v: Option<&WireValue>) -> String {
    v.and_then(WireValue::as_str).expect("a string").to_string()
}

/// Row names of the events of a `ServerBatch`.
fn event_ids(batch: &WireValue) -> Vec<String> {
    arr(batch.get("events"))
        .iter()
        .map(|e| name_of(&s(e.get("op").and_then(|o| o.get("id")))))
        .collect()
}

fn keys(v: Option<&WireValue>) -> Vec<String> {
    match v {
        None => Vec::new(),
        Some(_) => arr(v).iter().map(|k| name_of(&s(k.get("id")))).collect(),
    }
}

// ---------------------------------------------------------------------------
// Authentication
// ---------------------------------------------------------------------------

#[test]
fn jwt_tokens_are_checked_as_verify_syncbase_token_checks_them() {
    let secret = "s3cret";
    let claims = json!({"sub": "u1", "workspaceId": "w1", "syncGroups": ["a", "b"], "exp": 100});
    let token = sign_token(&claims, secret);
    let user = User {
        user_id: "u1".into(),
        workspace_id: "w1".into(),
        sync_groups: vec!["a".into(), "b".into()],
        expires_at: Some(100),
    };
    assert_eq!(verify_token(&token, secret, 100.0), Some(user.clone()));
    // `exp` is the last valid second.
    assert_eq!(verify_token(&token, secret, 100.5), None);
    assert_eq!(verify_token(&token, "other", 50.0), None);
    // Another payload under the first signature.
    let forged_payload = sign_token(
        &json!({"sub": "u1", "workspaceId": "w1", "syncGroups": ["admin"]}),
        secret,
    );
    let parts: Vec<&str> = token.split('.').collect();
    let forged: Vec<&str> = forged_payload.split('.').collect();
    assert_eq!(
        verify_token(
            &format!("{}.{}.{}", parts[0], forged[1], parts[2]),
            secret,
            50.0
        ),
        None
    );
    assert_eq!(verify_token(&format!("{token}.x"), secret, 50.0), None);
    assert_eq!(verify_token("garbage", secret, 50.0), None);

    let check =
        |claims: serde_json::Value| verify_token(&sign_token(&claims, secret), secret, 50.0);
    // No `exp`: no expiry. `roles` must be strings when present.
    assert!(
        check(json!({"sub": "u", "workspaceId": "w", "syncGroups": [], "roles": ["admin"]}))
            .is_some()
    );
    for bad in [
        json!({"workspaceId": "w", "syncGroups": []}),
        json!({"sub": "", "workspaceId": "w", "syncGroups": []}),
        json!({"sub": "u", "syncGroups": []}),
        json!({"sub": "u", "workspaceId": "", "syncGroups": []}),
        json!({"sub": "u", "workspaceId": "w"}),
        json!({"sub": "u", "workspaceId": "w", "syncGroups": "a"}),
        json!({"sub": "u", "workspaceId": "w", "syncGroups": [""]}),
        json!({"sub": "u", "workspaceId": "w", "syncGroups": ["a,b"]}),
        json!({"sub": "u", "workspaceId": "w", "syncGroups": ["a", 1]}),
        json!({"sub": "u", "workspaceId": "w", "syncGroups": [], "exp": "200"}),
        json!({"sub": "u", "workspaceId": "w", "syncGroups": [], "exp": null}),
        json!({"sub": "u", "workspaceId": "w", "syncGroups": [], "roles": ["x", 2]}),
        json!({"sub": 7, "workspaceId": "w", "syncGroups": []}),
    ] {
        assert_eq!(check(bad.clone()), None, "{bad}");
    }
    // Only HS256: a token that says `none` is refused even with a valid HMAC.
    use base64::Engine as _;
    let b64 = |b: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b);
    let none_input = format!(
        "{}.{}",
        b64(br#"{"alg":"none"}"#),
        b64(json!({"sub": "u", "workspaceId": "w", "syncGroups": []})
            .to_string()
            .as_bytes())
    );
    let hs256 = sign_token(
        &json!({"sub": "u", "workspaceId": "w", "syncGroups": []}),
        secret,
    );
    let sig = hs256.rsplit('.').next().unwrap();
    assert_eq!(
        verify_token(&format!("{none_input}.{sig}"), secret, 50.0),
        None
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jwt_auth_guards_http_and_websocket_and_picks_the_workspace() {
    // Boxed: a debug build of this future outgrows the test thread's stack.
    Box::pin(async move {
        let dir = TempDir::new("jwt");
        let secret = "s3cret";
        let (server, addr) = serve(
            &dir.0,
            Options {
                auth: Auth::Jwt {
                    secret: secret.into(),
                },
                ..Options::default()
            },
        )
        .await;
        let far = 4_000_000_000u64;
        let token = sign_token(
            &json!({"sub": "u1", "workspaceId": "w1", "syncGroups": ["a"], "exp": far}),
            secret,
        );
        let expired = sign_token(
            &json!({"sub": "u1", "workspaceId": "w1", "syncGroups": ["a"], "exp": 1}),
            secret,
        );
        let bearer = format!("Bearer {token}");
        let mut conn = TcpStream::connect(addr).await.unwrap();
        let body = json!({"mutations": [put("c1", "Team", &rid("t1"), json!({"name": "A"}), &["a"])]})
            .to_string();

        // The dev headers mean nothing here.
        let dev = [
            ("x-user", "u1"),
            ("x-groups", "a"),
            ("content-type", "application/json"),
        ];
        assert_eq!(
            request(&mut conn, "POST", "/sync/mutate", &dev, body.as_bytes())
                .await
                .0,
            401
        );
        let old = format!("Bearer {expired}");
        assert_eq!(
            request(
                &mut conn,
                "POST",
                "/sync/mutate",
                &[("authorization", &old)],
                body.as_bytes()
            )
            .await
            .0,
            401
        );
        let (status, res) = request(
            &mut conn,
            "POST",
            "/sync/mutate",
            &[("authorization", &bearer)],
            body.as_bytes(),
        )
        .await;
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&res));
        // The token's workspace holds the row; the same token through `?token=` reads it.
        assert_eq!(server.workspace("w1").unwrap().head_seq(), 1);
        let (status, res) = request(
            &mut conn,
            "POST",
            &format!("/sync/query?token={token}"),
            &[],
            br#"{"spec":{"model":"Team"}}"#,
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(arr(parse_json(&res).unwrap().get("hits")).len(), 1);

        // A WebSocket authenticates with `?token=`.
        assert!(
            connect_async(format!("ws://{addr}/sync/ws?token={expired}"))
                .await
                .is_err()
        );
        assert!(connect_async(format!("ws://{addr}/sync/ws")).await.is_err());
        let (mut ws, _) = connect_async(format!("ws://{addr}/sync/ws?token={token}&clientId=c"))
            .await
            .unwrap();
        send_json(&mut ws, json!({"type": "ping", "id": 9})).await;
        let pong = next(&mut ws).await;
        assert_eq!(s(pong.get("type")), "pong");
        assert_eq!(num(pong.get("id")), 9.0);

        // The connection ends with its token, also when nobody says anything.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let short = sign_token(
            &json!({"sub": "u2", "workspaceId": "w1", "syncGroups": ["a"], "exp": now + 1}),
            secret,
        );
        let (mut brief, _) = connect_async(format!("ws://{addr}/sync/ws?token={short}&clientId=d"))
            .await
            .unwrap();
        send_json(&mut brief, json!({"type": "ping", "id": 1})).await;
        assert_eq!(s(next(&mut brief).await.get("type")), "pong");
        let end = tokio::time::timeout(std::time::Duration::from_secs(4), async {
            loop {
                match brief.next().await {
                    Some(Ok(Message::Close(Some(frame)))) => break u16::from(frame.code),
                    Some(Ok(_)) => {}
                    other => panic!("closed without a code: {other:?}"),
                }
            }
        })
        .await
        .expect("the connection outlived its token");
        assert_eq!(end, 4401);
        let ended = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert!(ended >= now + 2, "closed before the token expired");
        // The other connection goes on; it also hears that `u2` left.
        send_json(&mut ws, json!({"type": "ping", "id": 10})).await;
        while s(next(&mut ws).await.get("type")) != "pong" {}

        // The driver's commands ask for no token, so they are not here.
        for (method, path) in [
            ("POST", "/_admin/flush"),
            ("POST", "/_admin/settle"),
            ("GET", "/_admin/describe"),
        ] {
            let headers = [("authorization", &*bearer), ("x-workspace", "w1")];
            let (status, _) = request(&mut conn, method, path, &headers, b"").await;
            assert_eq!(status, 404, "{path}");
        }

        // CORS: any origin, and a preflight.
        let (status, _) = request(&mut conn, "OPTIONS", "/sync/mutate", &[], b"").await;
        assert_eq!(status, 204);
        server.close();
    })
    .await;
}

// ---------------------------------------------------------------------------
// Schemas
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lockfiles_load_as_the_client_reads_them() {
    // Boxed: a debug build of this future outgrows the test thread's stack.
    Box::pin(async move {
    let lock = json!({
        "lockfileVersion": 1, "source": "models.ts", "schemaVersion": 3, "minClientVersion": 2, "schemaHash": "x",
        "ir": {"irVersion": 1, "schemaVersion": 3, "minClientVersion": 2, "schemaHash": "x", "commands": [], "migrations": [],
          "models": [
            {"name": "Team", "loadStrategy": "instant", "syncGroups": [], "fields": [
              {"name": "name", "kind": "string", "indexed": false, "optional": false}], "crdtFields": [], "hasMany": []},
            {"name": "Issue", "loadStrategy": "partial", "syncGroups": ["team:{teamId}"], "allowedSyncGroupPrefixes": ["team:"],
             "fields": [
              {"name": "title", "kind": "string", "indexed": false, "optional": false, "fullText": true},
              {"name": "teamId", "kind": "ref", "indexed": true, "optional": false, "refModel": "Team"},
              {"name": "priority", "kind": "int", "indexed": true, "optional": false},
              {"name": "done", "kind": "bool", "indexed": false, "optional": true},
              {"name": "status", "kind": "enum", "indexed": true, "optional": false, "enumValues": ["a"]},
              {"name": "meta", "kind": "json", "indexed": false, "optional": true, "lazy": true},
              {"name": "blob", "kind": "bytes", "indexed": false, "optional": true}],
             "indexes": [{"name": "team_status", "fields": ["teamId", "status"]}],
             "crdtFields": [{"name": "body", "codec": "yjs"}, {"name": "votes", "codec": "pn-counter", "lazy": false}],
             "hasMany": []}]}
    });
    let loaded = syncbase_server::schema::load(lock.to_string().as_bytes()).unwrap();
    assert_eq!((loaded.schema_version, loaded.min_client_version), (3, 2));
    let d = &loaded.descriptor;
    assert_eq!(d.get_model("Team").unwrap().load_strategy, LoadStrategy::Instant);
    let issue = d.get_model("Issue").unwrap();
    assert_eq!(issue.load_strategy, LoadStrategy::Partial);
    assert_eq!(issue.allowed_sync_group_prefixes, vec!["team:".to_string()]);
    assert_eq!(issue.indexes[0].fields, vec!["teamId".to_string(), "status".to_string()]);
    let field = |n: &str| issue.fields.iter().find(|f| f.name == n).unwrap();
    let types: Vec<(&str, FieldType)> = ["title", "teamId", "priority", "done", "status", "meta", "blob", "body"]
        .iter()
        .map(|n| (*n, field(n).field_type))
        .collect();
    use FieldType::*;
    assert_eq!(
        types,
        vec![("title", String), ("teamId", String), ("priority", Number), ("done", Boolean), ("status", String), ("meta", Json), ("blob", Bytes), ("body", Crdt)]
    );
    assert!(field("title").full_text && field("teamId").indexed && field("meta").lazy);
    assert_eq!(field("body").crdt_codec.as_deref(), Some("yrs"));
    // A CRDT field is lazy unless it says otherwise.
    assert!(field("body").lazy && !field("votes").lazy);
    assert_eq!(field("votes").crdt_codec.as_deref(), Some("pn_counter"));
    // A bare IR, a raw descriptor, and the example apps' lockfiles load too.
    let ir = syncbase_server::schema::load(lock["ir"].to_string().as_bytes()).unwrap();
    assert_eq!(ir.descriptor, loaded.descriptor);
    assert_eq!(syncbase_server::schema::load(SCHEMA.as_bytes()).unwrap().descriptor, schema());
    let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    let mut seen = 0;
    for entry in std::fs::read_dir(examples).unwrap() {
        let path = entry.unwrap().path().join("syncbase.lock.json");
        if let Ok(bytes) = std::fs::read(&path) {
            let l = syncbase_server::schema::load(&bytes).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            assert!(!l.descriptor.models.is_empty());
            seen += 1;
        }
    }
    assert!(seen > 0);

    // A client older than the lockfile's minimum gets HTTP 426.
    let dir = TempDir::new("lock");
    let server = Server::new(
        dir.0.clone(),
        loaded.descriptor.clone(),
        Options {
            schema_version: 3,
            min_client_version: 2,
            ..Options::default()
        },
    );
    let (addr, _task) = syncbase_server::start(server.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let (status, res) = request(&mut conn, "GET", "/sync/bootstrap", &[("x-user", "u"), ("x-syncbase-schema-version", "1")], b"").await;
    assert_eq!(status, 426);
    let res = parse_json(&res).unwrap();
    assert_eq!(s(res.get("error")), "upgrade_required");
    assert_eq!(num(res.get("minClientSchemaVersion")), 2.0);
    let (status, res) = request(&mut conn, "GET", "/sync/bootstrap", &[("x-user", "u"), ("x-syncbase-schema-version", "2")], b"").await;
    assert_eq!(status, 200);
    assert_eq!(num(parse_json(&res).unwrap().get("schemaVersion")), 3.0);
    server.close();
    })
    .await;
}

// ---------------------------------------------------------------------------
// Delta
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delta_filters_by_group_evicts_rows_that_leave_and_sends_moved_rows_whole() {
    // Boxed: a debug build of this future outgrows the test thread's stack.
    Box::pin(async move {
    let dir = TempDir::new("delta");
    let (server, addr) = serve(&dir.0, Options::default()).await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let (_, result) = call(&mut conn, "POST", "/sync/mutate", "admin", "a,b", json!({"mutations": [
        {"clientEventId": "cmd", "op": {"op": "command", "model": "Issue", "id": "i1", "name": "close"}},
    ]})).await;
    assert_eq!(s(arr(result.get("rejected"))[0].get("reason")), "unsupported_command_host");
    assert_eq!(num(result.get("headSeq")), 0.0);
    let (status, _) = call(&mut conn, "POST", "/sync/mutate", "admin", "a,b", json!({"mutations": [
        put("c1", "Issue", "i1", json!({"title": "first", "teamId": "a", "status": "open", "priority": 1}), &["a"]),
        put("c2", "Issue", "i2", json!({"title": "second", "teamId": "b", "status": "open", "priority": 2}), &["b"]),
        put("c3", "Team", "pub", json!({"name": "everyone"}), &[]),
    ]})).await;
    assert_eq!(status, 200);

    let (_, d) = call(&mut conn, "GET", "/sync/delta?lastSeq=0", "ua", "a", json!(null)).await;
    assert_eq!(event_ids(&d), vec!["i1", "pub"]);
    assert_eq!(num(d.get("headSeq")), 3.0);
    assert_eq!(d.get("rebootstrapRequired"), Some(&WireValue::Bool(false)));
    assert_eq!(d.get("hasMore"), Some(&WireValue::Bool(false)));
    // Events carry the row's groups.
    let ev = &arr(d.get("events"))[0];
    assert_eq!(to_json(ev.get("syncGroups").unwrap()), br#"["a"]"#.to_vec());

    // A patch moves i1 from a to b: it says nothing of title or teamId.
    let (status, res) = call(&mut conn, "POST", "/sync/mutate", "admin", "a,b", json!({"mutations": [
        {"clientEventId": "c4", "op": {"op": "patch", "model": "Issue", "id": "i1", "fields": {"status": "moved"}, "syncGroups": ["b"]}},
    ]})).await;
    assert_eq!(status, 200, "{res:?}");

    let hash = subscription_hash("Issue", "teamId", "a");
    let path = format!("/sync/delta?lastSeq=0&subscriptions={hash}&through=%7B%22headSeq%22%3A3%7D");
    let (_, cut) = call(&mut conn, "GET", &path, "ua", "a", json!(null)).await;
    assert_eq!(num(cut.get("headSeq")), 3.0);
    assert_eq!(event_ids(&cut), vec!["i1"]);
    assert!(cut.get("evictedKeys").is_none());
    // a loses it; b gets all of it.
    let (_, d) = call(&mut conn, "GET", "/sync/delta?lastSeq=3", "ua", "a", json!(null)).await;
    assert_eq!(event_ids(&d), Vec::<String>::new());
    assert_eq!(keys(d.get("evictedKeys")), vec!["i1"]);
    let (_, d) = call(&mut conn, "GET", "/sync/delta?lastSeq=3", "ub", "b", json!(null)).await;
    let ev = &arr(d.get("events"))[0];
    let op = ev.get("op").unwrap();
    assert_eq!(s(op.get("op")), "put");
    assert_eq!(s(op.get("fields").and_then(|f| f.get("title"))), "first");
    assert_eq!(s(op.get("fields").and_then(|f| f.get("status"))), "moved");
    assert!(d.get("evictedKeys").is_none());
    // From the start, a sees i1 arrive and leave.
    let (_, d) = call(&mut conn, "GET", "/sync/delta?lastSeq=0", "ua", "a", json!(null)).await;
    assert_eq!(event_ids(&d), vec!["i1", "pub"]);
    assert_eq!(keys(d.get("evictedKeys")), vec!["i1"]);
    assert_eq!(num(arr(d.get("evictedKeys"))[0].get("seq")), 4.0);
    // A row moved back in is not evicted any more.
    call(&mut conn, "POST", "/sync/mutate", "admin", "a,b", json!({"mutations": [
        {"clientEventId": "c5", "op": {"op": "patch", "model": "Issue", "id": "i1", "fields": {}, "syncGroups": ["a"]}},
    ]})).await;
    let (_, d) = call(&mut conn, "GET", "/sync/delta?lastSeq=0", "ua", "a", json!(null)).await;
    assert_eq!(event_ids(&d), vec!["i1", "pub", "i1"]);
    assert!(d.get("evictedKeys").is_none());

    // Pages, POST, and SBW1 answer the same.
    let (_, d) = call(&mut conn, "GET", "/sync/delta?lastSeq=0&limit=2", "admin", "a,b", json!(null)).await;
    assert_eq!(event_ids(&d), vec!["i1", "i2"]);
    assert_eq!(d.get("hasMore"), Some(&WireValue::Bool(true)));
    assert_eq!(num(d.get("headSeq")), 2.0);
    let (_, posted) = call(&mut conn, "POST", "/sync/delta", "admin", "a,b", json!({"lastSeq": 0, "limit": 2})).await;
    assert_eq!(to_json(&posted), to_json(&d));
    let (_, bin) = request(
        &mut conn,
        "GET",
        "/sync/delta?lastSeq=0&limit=2",
        &[("x-user", "admin"), ("x-groups", "a,b"), ("x-workspace", "w"), ("accept", "application/x-syncbase-bin")],
        b"",
    )
    .await;
    assert_eq!(to_json(&decode_wire(&bin).unwrap()), to_json(&d));
    server.close();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_and_sockets_serve_only_the_groups_the_client_asked_for() {
    // Boxed: a debug build of this future outgrows the test thread's stack.
    Box::pin(async move {
        let dir = TempDir::new("narrowed");
        let (server, addr) = serve(&dir.0, Options::default()).await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        let issue = |id: &str, groups: &[&str]| {
            put(id, "Issue", id, json!({"title": id, "teamId": "t", "status": "open", "priority": 1}), groups)
        };
        let seed = json!({"mutations": [issue("ia", &["a"]), issue("ib", &["b"]), issue("pub", &[])]});
        call(&mut conn, "POST", "/sync/mutate", "u", "a,b", seed).await;
        let rows = |v: &WireValue| {
            let mut ids: Vec<String> = arr(v.get("rows")).iter()
                .map(|r| name_of(&s(r.get("key").and_then(|k| k.get("id"))))).collect();
            ids.sort();
            ids
        };
        // The caller holds a and b. `c` is not its own, and an empty list means public rows only.
        for (asked, given, want) in [
            (None, vec!["a", "b"], vec!["ia", "ib", "pub"]),
            (Some("a,c"), vec!["a"], vec!["ia", "pub"]),
            (Some(""), vec![], vec!["pub"]),
        ] {
            let given: Vec<String> = given.into_iter().map(String::from).collect();
            let named = |v: &WireValue| arr(v.get("syncGroups")).iter().map(|g| s(Some(g))).collect::<Vec<_>>();
            let param = asked.map(|g| format!("&syncGroups={g}")).unwrap_or_default();
            let body = asked.map(|g| json!(g.split(',').filter(|g| !g.is_empty()).collect::<Vec<_>>()));
            let slice = "model=Issue&index=teamId&value=t";
            let (_, d) = call(&mut conn, "GET", &format!("/sync/delta?lastSeq=0{param}"), "u", "a,b", json!(null)).await;
            assert_eq!(event_ids(&d), want, "delta {asked:?}");
            let (_, b) = call(&mut conn, "GET", &format!("/sync/bootstrap?models=Issue{param}"), "u", "a,b", json!(null)).await;
            assert_eq!(rows(&b), want, "bootstrap {asked:?}");
            // Of the groups asked for, those the user has.
            assert_eq!(named(&b), given, "bootstrap {asked:?}");
            let (_, p) = call(&mut conn, "GET", &format!("/sync/partial?{slice}{param}"), "u", "a,b", json!(null)).await;
            assert_eq!(rows(&p), want, "partial {asked:?}");
            let mut item = json!({"model": "Issue", "indexName": "teamId", "keyValue": "t"});
            if let Some(groups) = &body {
                item["syncGroups"] = groups.clone();
            }
            let (_, p) = call(&mut conn, "POST", "/sync/partial-batch", "u", "a,b", json!({"requests": [item]})).await;
            assert_eq!(rows(&arr(p.get("results"))[0]), want, "batch {asked:?}");

            let (mut ws, _) = connect_async(format!("ws://{addr}/sync/ws?user=u&groups=a,b&workspace=w")).await.unwrap();
            let mut hello = json!({"type": "hello", "clientId": "c", "lastSeq": 0});
            if let Some(groups) = &body {
                hello["syncGroups"] = groups.clone();
            }
            send_json(&mut ws, hello).await;
            let ack = next(&mut ws).await;
            assert_eq!(s(ack.get("type")), "hello_ack");
            assert_eq!(named(&ack), given, "socket {asked:?}");
            send_json(&mut ws, json!({"type": "delta", "id": 1, "lastSeq": 0})).await;
            assert_eq!(event_ids(next(&mut ws).await.get("result").unwrap()), want, "socket {asked:?}");
        }
        server.close();
    })
    .await;
}

fn commit_req(groups: &[&str], muts: Vec<(&str, serde_json::Value)>) -> CommitRequest {
    CommitRequest {
        user_id: "u".into(),
        sync_groups: groups.iter().map(|g| g.to_string()).collect(),
        failed: None,
        answered: true,
        mutations: muts
            .into_iter()
            .map(|(cid, op)| Mutation {
                client_event_id: cid.into(),
                op: value::mutation_op(&js(op)),
            })
            .collect(),
    }
}

fn issue(id: &str, group: &str) -> serde_json::Value {
    json!({"op": "put", "model": "Issue", "id": id, "fields": {"title": id, "teamId": group, "status": "open", "priority": 1}, "syncGroups": [group]})
}

fn seqs(d: &syncbase_server::workspace::Delta) -> Vec<u64> {
    d.events.iter().map(|r| r.event.seq).collect()
}

fn evicted(d: &syncbase_server::workspace::Delta) -> Vec<String> {
    d.evicted.iter().map(|(k, _)| name_of(&k.id)).collect()
}

// Same seven-event history and page boundaries as manifest-and-packs.test.ts.
#[tokio::test]
async fn subscription_prefixes_match_the_mirror_and_packs_after_restart() {
    let dir = TempDir::new("prefixes");
    let ws = Workspace::open(&dir.0, schema(), Options::default()).unwrap();
    let mut third = issue("three", "a");
    third["fields"]["teamId"] = json!("other");
    let result = ws.commit(commit_req(&["a", "b"], vec![
        ("1", issue("one", "a")),
        ("2", issue("two", "a")),
        ("3", third),
        ("4", json!({"op":"batch", "model":"Issue", "id":"one", "ops":[
            {"op":"patch", "model":"Issue", "id":"one", "fields":{"title":"updated"}},
            {"op":"patch", "model":"Issue", "id":"two", "fields":{"title":"secret"}, "syncGroups":["b"]},
            {"op":"patch", "model":"Issue", "id":"three", "fields":{"title":"outside"}}
        ]})),
        ("5", json!({"op":"patch", "model":"Issue", "id":"one", "fields":{"teamId":"other"}})),
        ("6", json!({"op":"patch", "model":"Issue", "id":"three", "fields":{"teamId":"a"}})),
        ("7", json!({"op":"patch", "model":"Issue", "id":"one", "fields":{"teamId":"a"}})),
    ])).await.unwrap();
    assert!(result.rejected.is_empty());
    ws.close();
    let ws = Workspace::open(&dir.0, schema(), Options::default()).unwrap();
    // The slice of the indexed field, and that of the declared index over it and `status`.
    let single = subscription_hash("Issue", "teamId", "a");
    let compound = subscription_hash("Issue", "team_status", "a\u{1f}open");
    let pages = [
        (0, 2, 2, vec![1, 2], vec![]),
        (2, 1, 4, vec![4], vec!["two"]),
        (4, 1, 6, vec![6], vec!["one"]),
        (4, 2, 7, vec![6, 7], vec![]),
    ];
    for (hash, (cursor, limit, head, events, lost)) in [single, compound]
        .into_iter()
        .flat_map(|h| pages.clone().map(|p| (h, p)))
    {
        let subscriptions = [hash].into();
        let page = ws
            .delta_for(cursor, &["a".into()], limit, &subscriptions, u64::MAX)
            .unwrap();
        assert_eq!(
            (page.head_seq, page.has_more, seqs(&page)),
            (head, head < 7, events)
        );
        assert_eq!(evicted(&page), lost);
        if head == 4 {
            let syncbase_core::MutationOp::Batch { ops, .. } = &page.events[0].event.op else {
                panic!()
            };
            assert_eq!(ops.len(), 1);
            assert_eq!(ops[0].row_key().id, rid("one"));
        }
    }
    ws.close();
}

#[tokio::test]
async fn a_slice_keyed_by_a_number_uses_its_javascript_spelling() {
    let dir = TempDir::new("numbers");
    let ws = Workspace::open(&dir.0, schema(), Options::default()).unwrap();
    // `String(x)` in JavaScript, on both sides of where it changes notation.
    let keys = [
        (json!(1e-6), "0.000001"),
        (json!(1e-7), "1e-7"),
        (json!(-2.5e-10), "-2.5e-10"),
        (json!(1e20), "100000000000000000000"),
        (json!(1e21), "1e+21"),
        (json!(9007199254740993_i64), "9007199254740992"),
        // Two spellings of 17 digits are equally close; Rust prints `.13`.
        (json!(100000000000000.13), "100000000000000.12"),
        (json!(-7), "-7"),
    ];
    for (i, (priority, key)) in keys.iter().enumerate() {
        let id = format!("n{i}");
        let op = json!({"op": "put", "model": "Issue", "id": &id, "fields": {"priority": priority}, "syncGroups": ["a"]});
        ws.commit(commit_req(&["a"], vec![(&id, op)])).await.unwrap();
        let slice = [subscription_hash("Issue", "priority", key)].into();
        let page = ws.delta_for(0, &["a".into()], 100, &slice, u64::MAX).unwrap();
        assert_eq!(seqs(&page), vec![i as u64 + 1], "{key}");
    }
    ws.close();
}

#[tokio::test]
async fn delta_reads_back_from_the_wal_and_asks_for_a_bootstrap_past_it() {
    // Boxed: a debug build of this future outgrows the test thread's stack.
    Box::pin(async move {
    let dir = TempDir::new("history");
    let opts = Options {
        delta_retain: 2,
        ..Options::default()
    };
    let ws = Workspace::open(&dir.0, schema(), opts.clone()).unwrap();
    for i in 1..=5 {
        ws.commit(commit_req(&["a", "b"], vec![(&format!("c{i}"), issue(&format!("r{i}"), "a"))]))
            .await
            .unwrap();
    }
    // r1 leaves a.
    ws.commit(commit_req(&["a", "b"], vec![("c6", json!({"op": "patch", "model": "Issue", "id": "r1", "fields": {}, "syncGroups": ["b"]}))]))
        .await
        .unwrap();
    let a = ["a".to_string()];
    // Memory holds the last two events; the WAL answers older cursors, groups included.
    let d = ws.delta(4, &a, 0).unwrap();
    assert_eq!((seqs(&d), evicted(&d)), (vec![5], vec!["r1".to_string()]));
    let d = ws.delta(1, &a, 0).unwrap();
    assert!(!d.rebootstrap_required);
    assert_eq!((seqs(&d), evicted(&d)), (vec![2, 3, 4, 5], vec!["r1".to_string()]));

    let page = ws.delta(1, &a, 2).unwrap();
    assert!(page.has_more && page.evicted.is_empty());
    assert_eq!((page.head_seq, seqs(&page)), (3, vec![2, 3]));
    let second = ws.delta(page.head_seq, &a, 2).unwrap();
    assert_eq!((second.head_seq, seqs(&second)), (5, vec![4, 5]));
    assert!(second.evicted.is_empty());
    let last = ws.delta(second.head_seq, &a, 2).unwrap();
    assert_eq!((last.head_seq, evicted(&last)), (6, vec!["r1".to_string()]));
    // The groups survive a restart (the WAL records them).
    ws.close();
    let ws = Workspace::open(&dir.0, schema(), opts.clone()).unwrap();
    let d = ws.delta(0, &a, 0).unwrap();
    assert_eq!((seqs(&d), evicted(&d)), (vec![1, 2, 3, 4, 5], vec!["r1".to_string()]));
    assert_eq!(seqs(&ws.delta(0, &["b".to_string()], 0).unwrap()), vec![6]);

    // Flushed: the WAL is gone, so a cursor older than memory must bootstrap.
    ws.flush().unwrap();
    let d = ws.delta(1, &a, 0).unwrap();
    assert!(d.rebootstrap_required);
    assert_eq!(d.head_seq, 6);
    assert!(d.events.is_empty());
    // A cursor at the head needs nothing.
    let d = ws.delta(6, &a, 0).unwrap();
    assert!(!d.rebootstrap_required && d.events.is_empty());
    ws.commit(commit_req(&["a"], vec![("c7", issue("r7", "a"))])).await.unwrap();
    assert_eq!(seqs(&ws.delta(6, &a, 0).unwrap()), vec![7]);
    ws.close();
    })
    .await;
}

// ---------------------------------------------------------------------------
// Bootstrap, partial loads, explain
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_catch_up_from_the_log_gives_a_row_that_moved_in_whole() {
    let dir = TempDir::new("moved");
    let open = |retain| {
        let opts = Options {
            delta_retain: retain,
            ..Options::default()
        };
        Workspace::open(&dir.0, schema(), opts).unwrap()
    };
    let ws = open(50_000);
    let patch = |field: &str, groups: serde_json::Value| {
        let mut op = json!({"op": "patch", "model": "Issue", "id": "i", "fields": {field: 9}});
        op["syncGroups"] = groups;
        op
    };
    let steps = [
        ("c1", issue("i", "b")),
        ("c2", patch("priority", json!(["a"]))),
        ("c3", patch("priority", json!(["a"]))),
        ("c4", issue("j", "a")),
    ];
    for (cid, op) in steps {
        let out = ws
            .commit(commit_req(&["a", "b"], vec![(cid, op)]))
            .await
            .unwrap();
        assert!(out.rejected.is_empty());
    }
    ws.close();
    // From what a restart read into memory, and from the file.
    for retain in [50_000, 1] {
        let ws = open(retain);
        for after in [0, 1] {
            let d = ws.delta(after, &["a".into()], 0).unwrap();
            assert_eq!(seqs(&d), [2, 3, 4]);
            let op = |i: usize| serde_json::to_value(&d.events[i].event.op).unwrap();
            assert_eq!(op(0)["op"], "put", "{}", op(0));
            assert!(op(0)["fields"]["title"].is_object(), "{}", op(0));
            // The caller had the row by then.
            assert_eq!(op(1)["op"], "patch");
        }
        ws.close();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_read_answer_names_the_groups_it_covers() {
    let dir = TempDir::new("named-groups");
    let (server, addr) = serve(&dir.0, Options::default()).await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    // Those of the groups asked for that the caller has.
    let batch = json!({"syncGroups": ["a", "c"], "requests": [{"model": "Issue", "indexName": "teamId", "keyValue": "a", "syncGroups": ["a", "c"]}]});
    let count = json!({"syncGroups": ["a", "c"], "spec": {"model": "Issue", "aggregate": {"groups": [], "measures": [{"name": "n", "kind": "countAll"}]}}});
    for (method, path, body) in [
        ("GET", "/sync/bootstrap?syncGroups=a,c", json!(null)),
        ("GET", "/sync/delta?lastSeq=0&syncGroups=a,c", json!(null)),
        ("GET", "/sync/partial?model=Issue&index=teamId&value=a&syncGroups=a,c", json!(null)),
        ("POST", "/sync/partial-batch", batch),
        ("POST", "/sync/query", json!({"syncGroups": ["a", "c"], "spec": {"model": "Issue"}})),
        ("POST", "/sync/aggregate", count),
    ] {
        let (_, answer) = call(&mut conn, method, path, "u", "a,b", body).await;
        let answer = if path.ends_with("batch") { &arr(answer.get("results"))[0] } else { &answer };
        assert_eq!(answer.get("syncGroups").map(to_json), Some(br#"["a"]"#.to_vec()), "{path}");
    }
    server.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bootstrap_partial_loads_and_explain() {
    // Boxed: a debug build of this future outgrows the test thread's stack.
    Box::pin(async move {
    let dir = TempDir::new("reads");
    let (server, addr) = serve(&dir.0, Options::default()).await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    call(&mut conn, "POST", "/sync/mutate", "admin", "a,b", json!({"mutations": [
        put("t1", "Team", "ta", json!({"name": "A"}), &["a"]),
        put("t2", "Team", "tb", json!({"name": "B"}), &["b"]),
        put("c1", "Issue", "i1", json!({"title": "one", "teamId": "a", "status": "open", "priority": 1}), &["a"]),
        put("c2", "Issue", "i2", json!({"title": "two", "teamId": "a", "status": "done", "priority": 2}), &["a"]),
        put("c3", "Issue", "i3", json!({"title": "three", "teamId": "b", "status": "open", "priority": 3}), &["b"]),
    ]})).await;
    let row_ids = |v: &WireValue| -> Vec<String> {
        arr(v.get("rows")).iter().map(|r| name_of(&s(r.get("key").and_then(|k| k.get("id"))))).collect()
    };

    // Instant models only, the caller's groups only.
    let (status, b) = call(&mut conn, "GET", "/sync/bootstrap?syncGroups=a", "ua", "a", json!(null)).await;
    assert_eq!(status, 200);
    assert_eq!(row_ids(&b), vec!["ta"]);
    assert_eq!((num(b.get("headSeq")), num(b.get("schemaVersion"))), (5.0, 1.0));
    let row = arr(b.get("rows"))[0].get("row").cloned().unwrap();
    let name = row.get("fields").and_then(|f| f.get("name")).unwrap();
    assert_eq!(to_json(name), br#"{"seq":1,"kind":"scalar","value":"A"}"#.to_vec());
    assert_eq!(to_json(row.get("syncGroups").unwrap()), br#"["a"]"#.to_vec());
    let (_, b) = call(&mut conn, "POST", "/sync/bootstrap", "ua", "a", json!({"models": ["Issue"]})).await;
    assert_eq!(row_ids(&b), vec!["i1", "i2"]);

    // A slice by index key, by compound key, paged.
    let (_, p) = call(&mut conn, "GET", "/sync/partial?model=Issue&index=teamId&value=a", "admin", "a,b", json!(null)).await;
    assert_eq!(row_ids(&p), vec!["i1", "i2"]);
    assert_eq!(num(p.get("firstSeq")), 5.0);
    let (_, p) = call(&mut conn, "GET", "/sync/partial?model=Issue&index=team_status&value=a%1Fdone", "admin", "a,b", json!(null)).await;
    assert_eq!(row_ids(&p), vec!["i2"]);
    let (_, p) = call(&mut conn, "GET", "/sync/partial?model=Issue&index=priority&value=3", "admin", "a,b", json!(null)).await;
    assert_eq!(row_ids(&p), vec!["i3"]);
    let (_, p) = call(&mut conn, "GET", "/sync/partial?model=Issue&index=teamId&value=b", "ua", "a", json!(null)).await;
    assert_eq!(row_ids(&p), Vec::<String>::new());
    let (_, p) = call(&mut conn, "GET", "/sync/partial?model=Issue&index=teamId&value=a&limit=1", "admin", "a,b", json!(null)).await;
    assert_eq!(row_ids(&p), vec!["i1"]);
    let cursor = String::from_utf8(to_json(p.get("nextCursor").unwrap())).unwrap();
    let encoded: String = cursor.bytes().map(|b| format!("%{b:02X}")).collect();
    let (_, p) = call(&mut conn, "GET", &format!("/sync/partial?model=Issue&index=teamId&value=a&limit=1&cursor={encoded}"), "admin", "a,b", json!(null)).await;
    assert_eq!(row_ids(&p), vec!["i2"]);
    let (_, p) = call(&mut conn, "POST", "/sync/partial", "admin", "a,b", json!({"model": "Issue", "indexName": "id", "keyValue": rid("i3")})).await;
    assert_eq!(row_ids(&p), vec!["i3"]);

    let (_, pb) = call(&mut conn, "POST", "/sync/partial-batch", "admin", "a,b", json!({"requests": [
        {"model": "Issue", "indexName": "teamId", "keyValue": "a"},
        {"model": "Issue", "indexName": "status", "keyValue": "open"},
    ]})).await;
    let results = arr(pb.get("results"));
    assert_eq!((row_ids(&results[0]), row_ids(&results[1])), (vec!["i1".to_string(), "i2".into()], vec!["i1".to_string(), "i3".into()]));
    let (status, _) = call(&mut conn, "GET", "/sync/partial?model=Nope&index=x&value=y", "admin", "a", json!(null)).await;
    assert_eq!(status, 400);

    // EXPLAIN ANALYZE of the caller's view.
    let (status, x) = call(&mut conn, "POST", "/sync/explain", "ua", "a", json!({"spec": {"model": "Issue", "filter": {"type": "eq", "field": "status", "value": "open"}}, "analyze": true})).await;
    assert_eq!(status, 200, "{x:?}");
    assert_eq!(s(x.get("model")), "Issue");
    assert_eq!(x.get("done"), Some(&WireValue::Bool(true)));
    assert_eq!(num(x.get("counts").and_then(|c| c.get("rowsReturned"))), 1.0);
    assert!(s(x.get("text")).starts_with("explain Issue (analyzed)"));
    assert_eq!(num(x.get("headSeq")), 5.0);
    let (status, _) = call(&mut conn, "POST", "/sync/explain", "ua", "a", json!({"spec": {"model": "Issue"}, "analyze": "yes"})).await;
    assert_eq!(status, 400);
    server.close();
    })
    .await;
}

// ---------------------------------------------------------------------------
// WebSockets
// ---------------------------------------------------------------------------

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[tokio::test]
async fn a_handshake_needs_a_key_of_16_bytes() {
    let dir = TempDir::new("key");
    let (server, addr) = serve(&dir.0, Options::default()).await;
    let cases = [
        ("dGhlIHNhbXBsZSBub25jZQ==", 101),
        ("", 400),
        ("x", 400),
        ("dGhlIHNhbXBsZSBub25jZQ", 400),
        ("dGhlIHNhbXBsZSBub25j", 400),
        ("dGhlIHNhbXBsZSBub25jZSE=", 400),
    ];
    for (key, expected) in cases {
        let mut conn = TcpStream::connect(addr).await.unwrap();
        let headers = [
            ("connection", "Upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", key),
        ];
        let head = "GET /sync/ws?user=u HTTP/1.1\r\nhost: x\r\n".to_string()
            + &headers.map(|(k, v)| format!("{k}: {v}\r\n")).concat()
            + "\r\n";
        conn.write_all(head.as_bytes()).await.unwrap();
        let mut answer = [0; 12];
        conn.read_exact(&mut answer).await.unwrap();
        assert_eq!(answer[9..], *expected.to_string().as_bytes(), "{key}");
    }
    server.close();
}

async fn connect(addr: SocketAddr, user: &str, groups: &str) -> Ws {
    let url =
        format!("ws://{addr}/sync/ws?user={user}&groups={groups}&clientId={user}&workspace=w");
    connect_async(url).await.unwrap().0
}

async fn send_json(ws: &mut Ws, mut v: serde_json::Value) {
    with_rids(&mut v);
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}

async fn send_bin(ws: &mut Ws, v: serde_json::Value) {
    ws.send(Message::Binary(encode_wire(&js(v)).into()))
        .await
        .unwrap();
}

/// The next frame, decoded; `None` when none comes within `ms`.
async fn frame_within(ws: &mut Ws, ms: u64) -> Option<(WireValue, bool)> {
    loop {
        let msg = tokio::time::timeout(Duration::from_millis(ms), ws.next())
            .await
            .ok()??
            .ok()?;
        return Some(match msg {
            Message::Text(t) => (parse_json(t.as_bytes()).unwrap(), false),
            Message::Binary(b) => (decode_wire(&b).unwrap(), true),
            Message::Close(f) => (
                WireValue::Object(vec![
                    ("type".into(), WireValue::String("close".into())),
                    (
                        "code".into(),
                        WireValue::number(f.map_or(0, |f| u16::from(f.code)) as f64),
                    ),
                ]),
                false,
            ),
            _ => continue,
        });
    }
}

async fn next(ws: &mut Ws) -> WireValue {
    frame_within(ws, 5000).await.expect("a frame").0
}

/// Every frame that comes within `ms`.
async fn drain(ws: &mut Ws, ms: u64) -> Vec<WireValue> {
    let mut out = Vec::new();
    while let Some((f, _)) = frame_within(ws, ms).await {
        out.push(f);
    }
    out
}

/// A client applies a frame in one go, so a large commit group must not come as one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_commit_group_reaches_a_socket_in_frames_that_follow_each_other() {
    let dir = TempDir::new("frames");
    let (server, addr) = serve(&dir.0, Options::default()).await;
    let (mut b, _) = connect_async(format!("ws://{addr}/sync/ws?workspace=w&user=ub&groups=a&clientId=cb&lastSeq=0")).await.unwrap();
    send_json(&mut b, json!({"type": "hello", "lastSeq": 0})).await;
    next(&mut b).await;
    // Rows 400 to 1049 are not B's: the second frame has none of them and is not sent.
    let mutations: Vec<_> = (0..1_200)
        .map(|i| put(&format!("m{i}"), "Issue", &format!("r{i}"), json!({"title": "t"}), &[if (400..1_050).contains(&i) { "b" } else { "a" }]))
        .collect();
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let (status, _) = call(&mut conn, "POST", "/sync/mutate", "ua", "a,b", json!({"mutations": mutations})).await;
    assert_eq!(status, 200);
    let mut got = Vec::new();
    let mut frames = Vec::new();
    while got.len() < 550 {
        let frame = next(&mut b).await;
        let batch = frame.get("batch").unwrap();
        frames.push((num(batch.get("prevSeq")), num(batch.get("headSeq"))));
        got.extend(event_ids(batch));
    }
    assert_eq!(frames, vec![(0.0, 500.0), (500.0, 1_200.0)]);
    assert_eq!(got, (0..400).chain(1_050..1_200).map(|i| format!("r{i}")).collect::<Vec<_>>());
    server.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_clients_see_each_others_writes_live_and_nothing_else() {
    // Boxed: a debug build of this future outgrows the test thread's stack.
    Box::pin(async move {
    let dir = TempDir::new("ws");
    let (server, addr) = serve(&dir.0, Options::default()).await;
    let url = |q: &str| format!("ws://{addr}/sync/ws?workspace=w&{q}");
    // A speaks SBW1 and sees a and b; B speaks JSON and sees a only.
    let (mut a, _) = connect_async(url("user=ua&groups=a,b&clientId=ca&lastSeq=0")).await.unwrap();
    let (mut b, _) = connect_async(url("user=ub&groups=a&clientId=cb&lastSeq=0")).await.unwrap();
    send_bin(&mut a, json!({"type": "hello", "clientId": "ca", "userId": "ua", "syncGroups": ["a", "b"], "lastSeq": 0, "subscriptions": [], "schemaVersion": 1})).await;
    send_json(&mut b, json!({"type": "hello", "clientId": "cb", "userId": "ub", "syncGroups": ["a"], "lastSeq": 0, "subscriptions": [], "schemaVersion": 1})).await;
    for socket in [&mut a, &mut b] {
        let hello = next(socket).await;
        assert_eq!(s(hello.get("type")), "hello_ack");
        assert_eq!(num(hello.get("headSeq")), 0.0);
        assert!(arr(hello.get("capabilities")).contains(&WireValue::String("unsupported_command_host".into())));
    }
    send_json(&mut b, json!({"type": "ping"})).await;
    assert_eq!(s(next(&mut b).await.get("type")), "pong");

    send_bin(&mut a, json!({"type": "mutate", "mutations": [
        put("m1", "Issue", "x1", json!({"title": "visible", "teamId": "a", "status": "open", "priority": 1}), &["a"]),
        put("m2", "Issue", "x2", json!({"title": "secret", "teamId": "b", "status": "open", "priority": 1}), &["b"]),
    ]})).await;
    let (fa, binary) = frame_within(&mut a, 5000).await.unwrap();
    assert!(binary, "A spoke SBW1, so it hears SBW1");
    assert_eq!(s(fa.get("type")), "delta");
    assert_eq!(event_ids(fa.get("batch").unwrap()), vec!["x1", "x2"]);
    let (fb, binary) = frame_within(&mut b, 5000).await.unwrap();
    assert!(!binary);
    let batch = fb.get("batch").unwrap();
    assert_eq!(event_ids(batch), vec!["x1"]);
    assert_eq!((num(batch.get("headSeq")), num(batch.get("prevSeq"))), (2.0, 0.0));

    // A write over HTTP reaches both.
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let (status, _) = call(&mut conn, "POST", "/sync/mutate", "uh", "a", json!({"mutations": [
        {"clientEventId": "h1", "op": {"op": "patch", "model": "Issue", "id": "x1", "fields": {"status": "done"}}},
    ]})).await;
    assert_eq!(status, 200);
    let batch = next(&mut b).await.get("batch").cloned().unwrap();
    assert_eq!((event_ids(&batch), num(batch.get("prevSeq"))), (vec!["x1".to_string()], 2.0));
    assert_eq!(event_ids(next(&mut a).await.get("batch").unwrap()), vec!["x1"]);

    // x1 moves to b: B is told to drop it, A gets the whole row.
    send_bin(&mut a, json!({"type": "mutate", "mutations": [
        {"clientEventId": "m3", "op": {"op": "patch", "model": "Issue", "id": "x1", "fields": {}, "syncGroups": ["b"]}},
    ]})).await;
    let evict = next(&mut b).await;
    assert_eq!(s(evict.get("type")), "delta");
    let lost = evict.get("batch").unwrap();
    assert_eq!(keys(lost.get("evictedKeys")), vec!["x1"]);
    assert_eq!(num(lost.get("headSeq")), 4.0);
    // Read before B leaves, which A hears of too.
    let op = next(&mut a).await;
    let op = arr(op.get("batch").and_then(|b| b.get("events")))[0].get("op").cloned().unwrap();
    assert_eq!((s(op.get("op")), s(op.get("fields").and_then(|f| f.get("title")))), ("put".into(), "visible".into()));
    // Disconnect at the first cursor-bearing frame. No second frame may be required.
    b.close(None).await.unwrap();
    let (_, fresh) = call(&mut conn, "GET", "/sync/bootstrap", "ub", "a", json!(null)).await;
    assert!(arr(fresh.get("rows")).is_empty());
    let (_, repaired) = call(&mut conn, "GET", "/sync/delta?lastSeq=4", "ub", "a", json!(null)).await;
    assert!(event_ids(&repaired).is_empty());
    (b, _) = connect_async(url("user=ub&groups=a&clientId=cb&lastSeq=4")).await.unwrap();
    send_json(&mut b, json!({"type": "hello", "lastSeq": 4})).await;
    assert_eq!(num(next(&mut b).await.get("headSeq")), 4.0);

    // B may not write into b: the refusal comes back to B alone, without moving its cursor.
    send_json(&mut b, json!({"type": "mutate", "mutations": [put("m4", "Issue", "x4", json!({"title": "no"}), &["b"])]})).await;
    let refused = next(&mut b).await;
    let batch = refused.get("batch").unwrap();
    assert_eq!(num(batch.get("headSeq")), 0.0);
    assert_eq!(s(arr(batch.get("rejected"))[0].get("clientEventId")), "m4");

    // Subscriptions narrow what B hears to its slices (the ack says the set is in force).
    let slice = subscription_hash("Issue", "teamId", "t-a");
    send_json(&mut b, json!({"type": "subscribe", "subscriptions": [slice], "ackId": 7})).await;
    let ack = next(&mut b).await;
    assert_eq!((s(ack.get("type")), num(ack.get("ackId"))), ("subscribed".into(), 7.0));
    send_bin(&mut a, json!({"type": "mutate", "mutations": [
        put("m5", "Issue", "y1", json!({"title": "in slice", "teamId": "t-a", "status": "open", "priority": 1}), &["a"]),
        put("m6", "Issue", "y2", json!({"title": "elsewhere", "teamId": "t-z", "status": "open", "priority": 1}), &["a"]),
    ]})).await;
    assert_eq!(event_ids(next(&mut b).await.get("batch").unwrap()), vec!["y1"]);
    // B's own write outside its slice has no event for B, so B gets an acknowledgement.
    send_json(&mut b, json!({"type": "mutate", "mutations": [
        put("own", "Issue", "y3", json!({"title": "own", "teamId": "t-z", "status": "open", "priority": 1}), &["a"]),
    ]})).await;
    let own = next(&mut b).await;
    let own = own.get("batch").unwrap();
    assert_eq!((event_ids(own), arr(own.get("ackedClientEventIds")).iter().map(|c| s(Some(c))).collect()), (vec![], vec!["own".to_string()]));
    // A moves y2 into the slice: B hears it (its old and new keys both count).
    send_bin(&mut a, json!({"type": "mutate", "mutations": [
        {"clientEventId": "m7", "op": {"op": "patch", "model": "Issue", "id": "y2", "fields": {"teamId": "t-a"}}},
    ]})).await;
    assert_eq!(event_ids(next(&mut b).await.get("batch").unwrap()), vec!["y2"]);

    // Queries, deltas and mutations with an id are answered in place.
    send_json(&mut b, json!({"type": "query", "id": 1, "spec": {"model": "Issue", "sort": [{"field": "_id"}]}})).await;
    let res = next(&mut b).await;
    assert_eq!((s(res.get("type")), num(res.get("id"))), ("result".into(), 1.0));
    let hits: Vec<String> = arr(res.get("result").and_then(|r| r.get("hits"))).iter().map(|h| name_of(&s(h.get("id")))).collect();
    assert_eq!(hits, vec!["y1", "y2", "y3"]);
    send_json(&mut b, json!({"type": "delta", "lastSeq": 0})).await;
    let d = next(&mut b).await;
    assert_eq!(s(d.get("type")), "delta");
    assert!(d.get("batch").unwrap().get("evictedKeys").is_none());
    send_json(&mut b, json!({"type": "mutate", "id": "w1", "mutations": [put("m8", "Issue", "z1", json!({"title": "z", "teamId": "t-a"}), &["a"])]})).await;
    let mut frames = [next(&mut b).await, next(&mut b).await];
    frames.sort_by_key(|f| s(f.get("type")));
    assert_eq!(s(frames[1].get("type")), "result");
    assert_eq!(num(frames[1].get("result").and_then(|r| r.get("headSeq"))), 9.0);
    assert_eq!(event_ids(frames[0].get("batch").unwrap()), vec!["z1"]);
    send_json(&mut b, json!({"type": "aggregate", "id": 2, "spec": {"model": "Issue"}})).await;
    let res = next(&mut b).await;
    assert_eq!((s(res.get("type")), num(res.get("status"))), ("error".into(), 400.0));

    // Nothing of group b ever reached B.
    let rest = drain(&mut b, 60).await;
    assert!(rest.is_empty(), "{rest:?}");
    let _ = drain(&mut a, 60).await;
    server.close();
    })
    .await;
}

/// One commit takes two rows from a client and brings one of them back. The
/// client hears of both in one frame, or it could break off between two and
/// never hear of the second.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_that_leave_come_with_the_events_of_their_commit() {
    let dir = TempDir::new("leave");
    let (server, addr) = serve(&dir.0, Options::default()).await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let mutate = |list: serde_json::Value| json!({ "mutations": list });
    let team =
        |cid: &str, id: &str, group: &str| put(cid, "Team", id, json!({"name": cid}), &[group]);
    let body = mutate(json!([team("c1", "x", "a"), team("c2", "y", "a")]));
    call(&mut conn, "POST", "/sync/mutate", "u", "a,b", body).await;
    let mut ws = connect(addr, "u1", "a").await;
    send_json(
        &mut ws,
        json!({"type": "hello", "subscriptions": [], "lastSeq": 2, "ackId": 1}),
    )
    .await;
    assert_eq!(s(next(&mut ws).await.get("type")), "hello_ack");
    let body = mutate(json!([
        team("c3", "x", "b"),
        team("c4", "x", "a"),
        team("c5", "y", "b")
    ]));
    call(&mut conn, "POST", "/sync/mutate", "u", "a,b", body).await;
    let frame = next(&mut ws).await;
    let batch = frame.get("batch").unwrap();
    assert_eq!(event_ids(batch), ["x"]);
    assert_eq!(keys(batch.get("evictedKeys")), ["y"]);
    assert_eq!(
        (num(batch.get("prevSeq")), num(batch.get("headSeq"))),
        (2.0, 5.0)
    );
    server.close();
}

/// Commits after a client's cursor and before its socket joined reach it
/// through a catch-up up to the head that the server names at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_joins_behind_the_head_is_told_to_catch_up() {
    let dir = TempDir::new("join");
    let (server, addr) = serve(&dir.0, Options::default()).await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    for id in ["x", "y"] {
        let body = json!({"mutations": [put(id, "Team", id, json!({"name": id}), &["a"])]});
        call(&mut conn, "POST", "/sync/mutate", "u", "a", body).await;
    }
    let mut ws = connect(addr, "u1", "a").await;
    send_json(
        &mut ws,
        json!({"type": "hello", "subscriptions": [], "lastSeq": 1}),
    )
    .await;
    let ack = next(&mut ws).await;
    assert_eq!((s(ack.get("type")), num(ack.get("headSeq"))), ("hello_ack".into(), 2.0));
    // The next commit follows that head, so a client that did not catch up sees the gap.
    let body = json!({"mutations": [put("z", "Team", "z", json!({"name": "z"}), &["a"])]});
    call(&mut conn, "POST", "/sync/mutate", "u", "a", body).await;
    let frame = next(&mut ws).await;
    let batch = frame.get("batch").unwrap();
    assert_eq!((event_ids(batch), num(batch.get("prevSeq"))), (vec!["z".to_string()], 2.0));
    server.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn awareness_is_relayed_stamped_and_gone_on_disconnect() {
    // Boxed: a debug build of this future outgrows the test thread's stack.
    Box::pin(async move {
    let dir = TempDir::new("aware");
    let (server, addr) = serve(
        &dir.0,
        Options {
            min_client_version: 2,
            schema_version: 2,
            ..Options::default()
        },
    )
    .await;
    let url = |q: &str| format!("ws://{addr}/sync/ws?workspace=w&{q}");
    let (mut a, _) = connect_async(url("user=ua&groups=a&clientId=ca")).await.unwrap();
    let (mut b, _) = connect_async(url("user=ub&groups=a&clientId=cb")).await.unwrap();
    let (mut c, _) = connect_async(url("user=uc&groups=other&clientId=cc")).await.unwrap();
    for ws in [&mut a, &mut b, &mut c] {
        send_json(ws, json!({"type": "hello", "schemaVersion": 2, "subscriptions": []})).await;
        assert_eq!(s(next(ws).await.get("type")), "hello_ack");
        send_json(ws, json!({"type": "ping"})).await;
        assert_eq!(s(next(ws).await.get("type")), "pong");
    }
    // A claims to be someone else: B hears it from A's user and connection.
    send_json(&mut a, json!({"type": "awareness", "frame": {"channel": "doc", "clientId": "tab1", "userId": "admin", "connectionId": "x", "payload": [1, 2, 3], "timestampMs": 5, "kind": "state"}})).await;
    let f = next(&mut b).await;
    assert_eq!(s(f.get("type")), "awareness");
    let frame = f.get("frame").unwrap();
    assert_eq!((s(frame.get("userId")), s(frame.get("connectionId")), s(frame.get("channel"))), ("ua".into(), "ca".into(), "doc".into()));
    assert_eq!(frame.get("payload"), Some(&WireValue::Bytes(vec![1, 2, 3])));
    // Clients cannot say a peer is gone.
    send_json(&mut a, json!({"type": "awareness", "frame": {"channel": "", "clientId": "", "userId": "ub", "payload": [], "timestampMs": 5, "kind": "gone"}})).await;
    drop(a);
    let gone = next(&mut b).await.get("frame").cloned().unwrap();
    assert_eq!((s(gone.get("kind")), s(gone.get("userId")), s(gone.get("connectionId"))), ("gone".into(), "ua".into(), "ca".into()));
    // A peer in no shared group heard none of it; the sender never hears itself.
    assert!(drain(&mut c, 60).await.is_empty());
    assert!(drain(&mut b, 60).await.is_empty());

    // A client older than the minimum schema is told so and closed with 4426.
    let (mut old, _) = connect_async(url("user=uo&groups=a")).await.unwrap();
    send_json(&mut old, json!({"type": "hello", "schemaVersion": 1, "subscriptions": []})).await;
    let f = next(&mut old).await;
    assert_eq!((s(f.get("type")), num(f.get("minClientSchemaVersion"))), ("upgrade_required".into(), 2.0));
    let close = next(&mut old).await;
    assert_eq!((s(close.get("type")), num(close.get("code"))), ("close".into(), 4426.0));
    server.close();
    })
    .await;
}

// ---------------------------------------------------------------------------
// Writes under load
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_are_not_stalled_by_flushes_and_compactions() {
    // Boxed: a debug build of this future outgrows the test thread's stack.
    Box::pin(async move {
    let dir = TempDir::new("stall");
    let ws = Workspace::open(
        &dir.0,
        schema(),
        Options {
            flush_rows: 100,
            compact_l0: 2,
            // The syncs of the log are the disk's time, not the jobs'.
            wal_fsync: false,
            ..Options::default()
        },
    )
    .unwrap();
    // The first commit begins the log, which syncs its directory.
    let first = json!({"op": "put", "model": "Issue", "id": "first", "fields": {"title": "", "teamId": "a", "status": "open", "priority": 0}, "syncGroups": ["a"]});
    ws.commit(commit_req(&["a"], vec![("c-first", first)])).await.unwrap();
    let words = "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu ".repeat(4);
    let clients = 8;
    let each = 60;
    let started = Instant::now();
    let tasks: Vec<_> = (0..clients)
        .map(|c| {
            let ws = ws.clone();
            let words = words.clone();
            tokio::spawn(async move {
                let mut waits = Vec::new();
                for i in 0..each {
                    let id = format!("r{c}-{i}");
                    let t = Instant::now();
                    let out = ws
                        .commit(commit_req(&["a"], vec![(&format!("c-{id}"), json!({"op": "put", "model": "Issue", "id": id, "fields": {"title": format!("{words} {i}"), "teamId": "a", "status": "open", "priority": i}, "syncGroups": ["a"]}))]))
                        .await
                        .unwrap();
                    assert!(out.rejected.is_empty());
                    waits.push(t.elapsed());
                }
                waits
            })
        })
        .collect();
    let mut waits = Vec::new();
    for t in tasks {
        waits.extend(t.await.unwrap());
    }
    let elapsed = started.elapsed();
    waits.sort();
    let p99 = waits[waits.len() * 99 / 100];
    assert_eq!(ws.head_seq(), (clients * each) as u64 + 1);
    ws.settle().unwrap();
    let state = ws.describe();
    assert!(state.contains("L1"), "flushes and a compaction ran during the writes: {state}");
    // A commit waits for at most a slice of a job, never for a whole flush or
    // compaction (seconds here), nor for a sync of one; the bound leaves room
    // for a slow debug build.
    assert!(p99 < Duration::from_millis(250), "p99 {p99:?}, max {:?}", waits.last());
    eprintln!(
        "{} commits in {elapsed:?}: {:.0}/s, p50 {:?}, p99 {p99:?}, max {:?}",
        waits.len(),
        waits.len() as f64 / elapsed.as_secs_f64(),
        waits[waits.len() / 2],
        waits.last().unwrap()
    );
    ws.close();
    })
    .await;
}

#[test]
fn a_token_is_refused_for_another_user_than_the_request_names() {
    let same = "z\u{e9} %/";
    let token = sign_token(&json!({"sub": same, "workspaceId": "w", "syncGroups": []}), "key");
    let bearer = format!("Bearer {token}");
    let auth = Auth::Jwt { secret: "key".into() };
    let ask = |auth: &Auth, head: Option<&[u8]>, param: Option<&str>| {
        let query: Vec<_> = param.map(|p| ("user".to_string(), p.to_string())).into_iter().collect();
        let header = |n: &str| match n {
            "authorization" => Some(bearer.as_bytes()),
            "x-user" => head,
            _ => None,
        };
        auth.authenticate(header, &query).map(|u| u.user_id)
    };
    let accepted: [(Option<&[u8]>, Option<&str>); 6] = [
        (None, None),
        (Some(b"z%C3%A9%20%25/"), None),
        (Some(b"z%c3%a9 %25%2f"), None),
        (None, Some(same)),
        // The query counts, and the header is not read beside it.
        (Some(b"other"), Some(same)),
        (Some(b"%"), Some(same)),
    ];
    for (head, param) in accepted {
        assert_eq!(ask(&auth, head, param).as_deref(), Some(same), "{head:?} {param:?}");
    }
    let refused: [(Option<&[u8]>, Option<&str>); 11] = [
        (Some(b"other"), None),
        (Some(b""), None),
        (Some(b"z%C3%A9%20%25/ "), None),
        (Some(b"z%C3%20%25/"), None),
        (Some(b"z%C3%A9%20%/"), None),
        (Some(b"z%C3%A9%20%2"), None),
        (Some("z\u{e9}%20%25/".as_bytes()), None),
        (Some(b"\xff"), None),
        (None, Some("other")),
        (None, Some("")),
        (Some(b"z%C3%A9%20%25/"), Some("other")),
    ];
    for (head, param) in refused {
        assert_eq!(ask(&auth, head, param), None, "{head:?} {param:?}");
    }
    assert_eq!(ask(&Auth::Dev, Some(b"z%C3%A9%20%25/"), None).as_deref(), Some(same));
    for head in [&b"%"[..], b"%C3", b"a%zz", b"a%+1", b"\xff"] {
        assert_eq!(ask(&Auth::Dev, Some(head), None), None);
    }
}
