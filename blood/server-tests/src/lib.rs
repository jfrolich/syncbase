//! The API that the tests of `crates/syncbase-server` use, over a server process.

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex};

pub use real::{emit, value, Auth, CommitOutcome, CommitRequest, Mutation, Options, User, BINARY_MIME};
use serde_json::{json, Map, Value as Json};
use syncbase_core::{
    AggregateResult, CommittedEvent, Error, FieldType, MutationOp, QueryResult, QuerySpec, RejectedEvent, Result,
    SchemaDescriptor, SyncFilter, WireValue,
};

fn binary(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} names the binary to test"))
}

fn failed(e: impl std::fmt::Display) -> Error {
    Error::Storage(e.to_string())
}

fn probe(op: &str, arg: &Json) -> Json {
    let out = Command::new(binary("SYNCBASE_SERVER_PROBE"))
        .args([op, "/tmp", &arg.to_string(), "1"])
        .output()
        .unwrap();
    if !out.status.success() {
        return Json::Null;
    }
    serde_json::from_slice(&out.stdout).unwrap()
}

pub mod auth {
    use super::*;
    pub use real::auth::sign_token;

    pub fn verify_token(token: &str, secret: &str, now: f64) -> Option<User> {
        let user = probe("check", &json!({"token": token, "secret": secret, "now": now}));
        (!user.is_null()).then(|| User {
            user_id: user["userId"].as_str().unwrap().into(),
            workspace_id: user["workspaceId"].as_str().unwrap().into(),
            sync_groups: serde_json::from_value(user["syncGroups"].clone()).unwrap(),
            expires_at: user["expiresAt"].as_u64(),
        })
    }
}

pub mod schema {
    use super::*;
    pub use real::schema::LoadedSchema;

    pub fn load(bytes: &[u8]) -> std::result::Result<LoadedSchema, String> {
        let x = probe("schema", &serde_json::from_slice(bytes).map_err(|e| e.to_string())?);
        if x.is_null() {
            return Err("refused".into());
        }
        Ok(LoadedSchema {
            descriptor: serde_json::from_value(x["descriptor"].clone()).unwrap(),
            schema_version: x["schemaVersion"].as_u64().unwrap() as u32,
            min_client_version: x["minClientVersion"].as_u64().unwrap() as u32,
        })
    }
}

pub mod wal {
    use super::*;
    pub use real::wal::{Audience, EventGroups, Route, EVENTS_MAGIC, PREALLOC_BYTES};
    use syncbase_core::{Manifest, RowKey, WalStore};

    fn to_json(g: &EventGroups) -> Json {
        let audience = |a: &Audience| json!({"groups": a.groups, "hashes": a.hashes});
        let routes: Vec<Json> = g
            .routes
            .iter()
            .map(|r| {
                json!({"model": r.key.model, "id": r.key.id, "before": r.before.as_ref().map(audience),
                       "after": audience(&r.after), "full": r.full})
            })
            .collect();
        json!({"after": g.after, "routes": routes})
    }

    fn from_json(v: &Json) -> EventGroups {
        use serde_json::from_value;
        let audience = |a: &Json| Audience {
            groups: from_value(a["groups"].clone()).unwrap(),
            hashes: from_value(a["hashes"].clone()).unwrap(),
        };
        let routes = v["routes"].as_array().unwrap().iter().map(|r| Route {
            key: RowKey::new(r["model"].as_str().unwrap(), r["id"].as_str().unwrap()),
            before: r["before"].is_object().then(|| audience(&r["before"])),
            after: audience(&r["after"]),
            full: from_value(r["full"].clone()).unwrap(),
        });
        EventGroups { after: from_value(v["after"].clone()).unwrap(), routes: routes.collect() }
    }

    /// A log held open by one process, asked over its standard input.
    pub struct ServerWal(Mutex<(Child, ChildStdin, BufReader<ChildStdout>)>);

    impl ServerWal {
        pub fn open(root: &Path, fsync: bool) -> Result<Self> {
            let mut child = Command::new(binary("SYNCBASE_SERVER_PROBE"))
                .args(["log", root.to_str().unwrap(), if fsync { "sync" } else { "" }, "1"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .map_err(failed)?;
            let (input, output) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
            Ok(Self(Mutex::new((child, input, BufReader::new(output)))))
        }

        fn ask(&self, request: Json) -> Result<Json> {
            let mut p = self.0.lock().unwrap();
            writeln!(p.1, "{request}").map_err(failed)?;
            let mut line = String::new();
            p.2.read_line(&mut line).map_err(failed)?;
            let mut answer: Json = serde_json::from_str(&line).map_err(failed)?;
            match answer.get("error") {
                // Blood's storage errors carry no text; these are the two that a test wants.
                Some(e) if e == "" => Err(failed("corrupt WAL record at an unnamed place, or of another version")),
                Some(e) => Err(failed(e)),
                None => Ok(answer["ok"].take()),
            }
        }

        pub fn stage_groups(&self, groups: impl IntoIterator<Item = (u64, EventGroups)>) {
            for (seq, g) in groups {
                self.ask(json!({"op": "stage", "seq": seq, "groups": to_json(&g)})).unwrap();
            }
        }

        pub fn sync(&self) -> Result<()> {
            self.ask(json!({"op": "sync"})).map(|_| ())
        }

        #[allow(clippy::type_complexity)]
        pub fn read_history(&self, after: u64) -> Result<Vec<(CommittedEvent, Option<EventGroups>)>> {
            let list = self.ask(json!({"op": "read", "seq": after}))?;
            Ok(list
                .as_array()
                .unwrap()
                .iter()
                .map(|x| {
                    let groups = x["groups"].is_object().then(|| from_json(&x["groups"]));
                    (serde_json::from_value(x["event"].clone()).unwrap(), groups)
                })
                .collect())
        }
    }

    impl WalStore for ServerWal {
        fn append(&self, events: &[CommittedEvent]) -> Result<()> {
            self.ask(json!({"op": "append", "events": events})).map(|_| ())
        }
        fn read_from(&self, after: u64) -> Result<Vec<CommittedEvent>> {
            Ok(self.read_history(after)?.into_iter().map(|x| x.0).collect())
        }
        fn trim_up_to(&self, _: u64) -> Result<()> {
            unimplemented!()
        }
        fn load_manifest(&self) -> Result<Manifest> {
            unimplemented!()
        }
        fn save_manifest(&self, _: &Manifest) -> Result<()> {
            unimplemented!()
        }
    }

    impl Drop for ServerWal {
        fn drop(&mut self) {
            let p = self.0.get_mut().unwrap();
            let _ = p.0.kill();
            let _ = p.0.wait();
        }
    }
}

/// The lockfile of a schema: the only way to tell a server its schema's versions.
fn lockfile(schema: &SchemaDescriptor, opts: &Options) -> Json {
    let models: Vec<Json> = schema
        .models
        .values()
        .map(|m| {
            let (mut fields, mut crdt) = (Vec::new(), Vec::new());
            for f in &m.fields {
                let kind = match f.field_type {
                    FieldType::String => "string",
                    FieldType::Number => "float",
                    FieldType::Boolean => "bool",
                    FieldType::Json => "json",
                    FieldType::Bytes => "bytes",
                    FieldType::Crdt => {
                        crdt.push(json!({"name": f.name, "codec": f.crdt_codec, "lazy": f.lazy}));
                        continue;
                    }
                };
                fields.push(json!({"name": f.name, "kind": kind, "indexed": f.indexed, "lazy": f.lazy, "fullText": f.full_text}));
            }
            json!({"name": m.name, "loadStrategy": m.load_strategy, "fields": fields, "crdtFields": crdt,
                   "indexes": m.indexes, "allowedSyncGroupPrefixes": m.allowed_sync_group_prefixes})
        })
        .collect();
    json!({"lockfileVersion": 1, "schemaVersion": opts.schema_version, "minClientVersion": opts.min_client_version,
           "ir": {"irVersion": 1, "models": models}})
}

/// A running server.
struct Process {
    child: Mutex<Option<Child>>,
    addr: SocketAddr,
    secret: Option<String>,
}

impl Process {
    fn start(root: &Path, schema: &SchemaDescriptor, opts: &Options) -> Result<Self> {
        std::fs::create_dir_all(root).map_err(failed)?;
        let path = root.join("schema.json");
        std::fs::write(&path, lockfile(schema, opts).to_string()).map_err(failed)?;
        let mut cmd = Command::new(binary("SYNCBASE_SERVER"));
        cmd.arg("--schema").arg(&path).arg("--data-dir").arg(root);
        for (name, value) in [
            ("--cache-mb", opts.cache_bytes >> 20),
            ("--flush-rows", opts.flush_rows),
            ("--compact-l0", opts.compact_l0),
            ("--job-step-us", opts.job_step.as_micros() as usize),
            ("--max-group-mutations", opts.max_group_mutations),
            ("--delta-retain", opts.delta_retain),
            ("--rate-limit-per-sec", opts.rate_limit_per_sec as usize),
        ] {
            cmd.arg(name).arg(value.to_string());
        }
        if !opts.wal_fsync {
            cmd.arg("--no-fsync");
        }
        let secret = match &opts.auth {
            Auth::Dev => {
                cmd.arg("--dev-auth");
                None
            }
            Auth::Jwt { secret } => {
                cmd.arg("--jwt-secret").arg(secret);
                Some(secret.clone())
            }
        };
        let mut child = cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().map_err(failed)?;
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).map_err(failed)?;
        let addr = line
            .trim()
            .strip_prefix("listening http://")
            .and_then(|a| a.parse().ok())
            .ok_or_else(|| failed(format!("not listening: {line:?}")))?;
        Ok(Self { child: Mutex::new(Some(child)), addr, secret })
    }

    /// Ask it to stop and wait until it did.
    fn stop(&self) {
        if let Some(mut child) = self.child.lock().unwrap().take() {
            Command::new("kill").arg(child.id().to_string()).status().unwrap();
            let status = child.wait().unwrap();
            assert!(status.success(), "the server ended with {status}");
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.lock().unwrap().take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// One request on a connection of its own; the status and the body.
fn call(p: &Process, id: &str, user: &str, groups: &[String], method: &str, path: &str, body: &str) -> (u16, Vec<u8>) {
    let caller = match &p.secret {
        Some(secret) => {
            let token = auth::sign_token(&json!({"sub": user, "workspaceId": id, "syncGroups": groups}), secret);
            format!("authorization: Bearer {token}\r\n")
        }
        None => format!("x-user: {user}\r\nx-groups: {}\r\n", groups.join(",")),
    };
    let mut conn = TcpStream::connect(p.addr).unwrap();
    write!(
        conn,
        "{method} {path} HTTP/1.1\r\nhost: x\r\nx-workspace: {id}\r\n{caller}connection: close\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = Vec::new();
    conn.read_to_end(&mut answer).unwrap();
    let end = answer.windows(4).position(|w| w == b"\r\n\r\n").expect("a whole answer") + 4;
    let status = std::str::from_utf8(&answer[9..12]).unwrap().parse().unwrap();
    (status, answer.split_off(end))
}

/// Tagged scalars (`{ t, v }`) of the engine's JSON as a client writes them, without the nulls.
fn plain(v: Json) -> Json {
    match v {
        Json::Array(items) => items.into_iter().map(plain).collect(),
        Json::Object(o) if o.contains_key("t") && o.keys().all(|k| k == "t" || k == "v") => {
            o.get("v").cloned().unwrap_or(Json::Null)
        }
        Json::Object(o) => Json::Object(o.into_iter().filter(|x| !x.1.is_null()).map(|(k, v)| (k, plain(v))).collect::<Map<_, _>>()),
        v => v,
    }
}

/// Groups that are there but empty, which a client can send and an event leaves out.
fn empty_groups(op: &MutationOp, sent: &mut Json) {
    if op.sync_groups().is_some_and(<[String]>::is_empty) {
        sent["syncGroups"] = json!([]);
    }
    if let MutationOp::Batch { ops, .. } = op {
        ops.iter().enumerate().for_each(|(i, op)| empty_groups(op, &mut sent["ops"][i]));
    }
}

fn strings(v: Option<&WireValue>) -> Vec<String> {
    match v {
        Some(WireValue::Array(items)) => items.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        _ => Vec::new(),
    }
}

fn items(v: Option<&WireValue>) -> &[WireValue] {
    match v {
        Some(WireValue::Array(items)) => items,
        _ => &[],
    }
}

fn number(v: &WireValue, key: &str) -> u64 {
    v.get(key).and_then(WireValue::as_f64).unwrap_or_else(|| panic!("no {key} in {v:?}")) as u64
}

/// An event as clients get it.
fn record(v: &WireValue) -> Arc<workspace::Record> {
    let id = v.get("clientEventId").and_then(WireValue::as_str).map(String::from);
    let op = value::mutation_op(v.get("op").unwrap()).unwrap();
    let groups = wal::EventGroups { after: strings(v.get("syncGroups")), routes: Vec::new() };
    Arc::new(workspace::Record::new(CommittedEvent::new(number(v, "seq"), id, op), groups))
}

pub mod workspace {
    pub use super::Workspace;
    pub use real::workspace::{Delta, Record};
}

/// One workspace of a server process.
pub struct Workspace {
    process: Arc<Process>,
    id: String,
}

impl Workspace {
    /// A server of its own whose workspace lies at `dir`.
    pub fn open(dir: &Path, schema: SchemaDescriptor, opts: Options) -> Result<Arc<Self>> {
        let root = PathBuf::from(format!("{}.data", dir.display()));
        std::fs::create_dir_all(root.join("ws-w")).map_err(failed)?;
        if !dir.exists() {
            std::os::unix::fs::symlink(root.join("ws-w"), dir).map_err(failed)?;
        }
        let process = Arc::new(Process::start(&root, &schema, &opts)?);
        let ws = Arc::new(Self { process, id: "w".into() });
        // A server opens a workspace when it is first asked for.
        ws.head_seq();
        Ok(ws)
    }

    fn ask(&self, groups: &[String], path: &str, body: &Json) -> Result<WireValue> {
        let (status, answer) = call(&self.process, &self.id, "u", groups, "POST", path, &body.to_string());
        if status != 200 {
            return Err(failed(String::from_utf8_lossy(&answer)));
        }
        value::parse_json(&answer).map_err(failed)
    }

    pub async fn commit(&self, req: CommitRequest) -> std::result::Result<CommitOutcome, String> {
        let mutations: Vec<Json> = req
            .mutations
            .into_iter()
            .map(|m| {
                let id = m.client_event_id;
                let op = m.op.map_or(json!({}), |op| {
                    let mut e = emit::Json::default();
                    value::record(&mut e, &workspace::Record::new(CommittedEvent::new(1, None, op.clone()), Default::default()));
                    let mut sent = serde_json::from_slice::<Json>(&e.finish()).unwrap()["op"].take();
                    empty_groups(&op, &mut sent);
                    sent
                });
                json!({"clientEventId": id, "op": op})
            })
            .collect();
        let body = json!({ "mutations": mutations }).to_string();
        let (process, id, user) = (self.process.clone(), self.id.clone(), req.user_id);
        let groups = req.sync_groups;
        let (status, answer) =
            tokio::task::spawn_blocking(move || call(&process, &id, &user, &groups, "POST", "/sync/mutate", &body))
                .await
                .map_err(|e| e.to_string())?;
        if status != 200 {
            return Err(String::from_utf8_lossy(&answer).into());
        }
        let v = value::parse_json(&answer)?;
        Ok(CommitOutcome {
            events: items(v.get("events")).iter().map(record).collect(),
            rejected: items(v.get("rejected"))
                .iter()
                .map(|r| RejectedEvent {
                    client_event_id: r.get("clientEventId").and_then(WireValue::as_str).unwrap().into(),
                    reason: r.get("reason").and_then(WireValue::as_str).unwrap().into(),
                })
                .collect(),
            acked_client_event_ids: strings(v.get("ackedClientEventIds")),
            head_seq: number(&v, "headSeq"),
        })
    }

    fn read(&self, kind: &str, spec: &QuerySpec, filter: &SyncFilter) -> Result<WireValue> {
        let groups: Vec<String> = filter.sync_groups.iter().cloned().collect();
        let spec = plain(serde_json::to_value(spec).unwrap());
        self.ask(&groups, &format!("/sync/{kind}"), &json!({ "spec": spec }))
    }

    pub fn query(&self, spec: &QuerySpec, filter: &SyncFilter) -> Result<(QueryResult, u64)> {
        let v = self.read("query", spec, filter)?;
        let hits: Vec<Json> = items(v.get("hits"))
            .iter()
            .map(|h| json!({"id": h.get("id").and_then(WireValue::as_str), "fields": fields(h.get("fields"))}))
            .collect();
        let next_cursor = v.get("nextCursor").map(|c| {
            let spec = WireValue::Object(vec![("model".into(), WireValue::String(spec.model.clone())), ("after".into(), c.clone())]);
            value::query_spec(&spec).unwrap().after.unwrap()
        });
        let result = QueryResult {
            hits: serde_json::from_value(Json::Array(hits)).unwrap(),
            total: v.get("total").and_then(WireValue::as_f64).map(|n| n as usize),
            has_next: v.get("hasNext") == Some(&WireValue::Bool(true)),
            next_cursor,
        };
        Ok((result, number(&v, "headSeq")))
    }

    pub fn aggregate(&self, spec: &QuerySpec, filter: &SyncFilter) -> Result<(AggregateResult, u64)> {
        let v = self.read("aggregate", spec, filter)?;
        let groups: Vec<Json> = items(v.get("groups")).iter().map(|g| json!({"columns": fields(g.get("columns"))})).collect();
        let result = json!({"groups": groups, "totalGroups": number(&v, "totalGroups"), "hasNext": v.get("hasNext") == Some(&WireValue::Bool(true))});
        Ok((serde_json::from_value(result).unwrap(), number(&v, "headSeq")))
    }

    pub fn delta(&self, after: u64, groups: &[String], limit: usize) -> Result<workspace::Delta> {
        self.delta_for(after, groups, limit, &HashSet::new(), u64::MAX)
    }

    pub fn delta_for(
        &self,
        after: u64,
        groups: &[String],
        limit: usize,
        subscriptions: &HashSet<u32>,
        through: u64,
    ) -> Result<workspace::Delta> {
        let path = format!("/sync/delta?through=%7B%22headSeq%22:{through}%7D");
        let v = self.ask(groups, &path, &json!({"lastSeq": after, "limit": limit, "subscriptions": subscriptions}))?;
        let truth = |k: &str| v.get(k) == Some(&WireValue::Bool(true));
        Ok(workspace::Delta {
            events: items(v.get("events")).iter().map(record).collect(),
            head_seq: number(&v, "headSeq"),
            rebootstrap_required: truth("rebootstrapRequired"),
            has_more: truth("hasMore"),
            evicted: items(v.get("evictedKeys"))
                .iter()
                .map(|k| (serde_json::from_slice(&value::to_json(k)).unwrap(), number(k, "seq")))
                .collect(),
        })
    }

    pub fn head_seq(&self) -> u64 {
        self.delta(1 << 52, &[], 0).unwrap().head_seq
    }

    fn command(&self, method: &str, name: &str) -> String {
        let (status, answer) = call(&self.process, &self.id, "u", &[], method, &format!("/_admin/{name}"), "");
        assert_eq!(status, 200);
        serde_json::from_slice::<Json>(&answer).unwrap()["result"].as_str().unwrap().into()
    }

    pub fn settle(&self) -> std::result::Result<(), String> {
        Some(self.command("POST", "settle")).filter(|r| r != "ok").map_or(Ok(()), Err)
    }

    pub fn flush(&self) -> std::result::Result<(), String> {
        Some(self.command("POST", "flush")).filter(|r| r != "ok").map_or(Ok(()), Err)
    }

    pub fn describe(&self) -> String {
        self.command("GET", "describe")
    }

    pub fn close(&self) {
        self.process.stop();
    }
}

/// The named scalars of a hit or a group, as the engine's JSON has them.
fn fields(v: Option<&WireValue>) -> Json {
    let Some(WireValue::Object(list)) = v else {
        return json!({});
    };
    list.iter().map(|(k, x)| (k.clone(), serde_json::to_value(value::query_value(x)).unwrap())).collect::<Map<_, _>>().into()
}

pub struct Server {
    dir: PathBuf,
    schema: SchemaDescriptor,
    opts: Options,
    process: Mutex<Option<Arc<Process>>>,
}

impl Server {
    pub fn new(dir: PathBuf, schema: SchemaDescriptor, opts: Options) -> Arc<Self> {
        Arc::new(Self { dir, schema, opts, process: Mutex::new(None) })
    }

    pub fn workspace(&self, id: &str) -> std::result::Result<Arc<Workspace>, String> {
        let process = self.process.lock().unwrap().clone().ok_or("not started")?;
        Ok(Arc::new(Workspace { process, id: id.into() }))
    }

    pub fn close(&self) {
        if let Some(p) = self.process.lock().unwrap().take() {
            p.stop();
        }
    }
}

/// Starts the process; any address but its port is the server's own choice.
pub async fn start(server: Arc<Server>, _: SocketAddr) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let process = Process::start(&server.dir, &server.schema, &server.opts).map_err(std::io::Error::other)?;
    let addr = process.addr;
    *server.process.lock().unwrap() = Some(Arc::new(process));
    Ok((addr, tokio::spawn(async {})))
}
