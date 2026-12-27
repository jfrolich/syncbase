//! The HTTP contract of a Syncbase server (`packages/runtime/src/worker.ts`
//! and the standalone server of `@syncbase/node`):
//!
//! - `GET /health` -> `{"ok":true}`
//! - `POST /sync/query` | `/sync/aggregate` | `/sync/explain` -> `{ hits, hasNext,
//!   total?, nextCursor?, headSeq }` | `{ groups, totalGroups, hasNext, headSeq }`
//!   | `{ ...ExplainReport, text, headSeq }`
//! - `POST /sync/mutate` -> `{ events, rejected, headSeq, ackedClientEventIds? }`
//! - `GET /sync/delta?lastSeq=&limit=` (or `POST { lastSeq, limit?, subscriptions? }`) -> a
//!   `ServerBatch` of the caller's events after the cursor, `rebootstrapRequired`
//!   when the cursor is older than the history kept
//! - `GET /sync/bootstrap` (or `POST { models? }`) -> `{ rows, headSeq, schemaVersion, syncGroups, dataIds }`
//!   of the instant models (or the models asked for)
//! - `GET /sync/partial?model=&index=&value=&limit=&cursor=` (or `POST { model,
//!   indexName, keyValue, limit?, cursor? }`) -> `{ rows, firstSeq, schemaVersion,
//!   nextCursor? }`; `POST /sync/partial-batch { requests }` -> `{ results }`
//! - `GET /sync/ws` -> the live WebSocket (`ws.rs`)
//! - with `--dev-auth` only, since they ask for no token: `POST /_admin/flush` |
//!   `/_admin/settle`, `GET /_admin/describe` (the commands of a benchmark
//!   driver or a test; always on stdin, see `main.rs`)
//!
//! The caller comes from [`Auth`] (`--jwt-secret` or `--dev-auth`). Bodies
//! are JSON or `SBW1` (`content-type`), answers JSON or `SBW1` (`accept`).
//! Every answer allows any origin; `OPTIONS` answers a CORS preflight.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Body, Incoming};
use hyper::header::{HeaderValue, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parking_lot::{Mutex, RwLock};
use syncbase_core::{
    decode_wire, AggregateResult, Error, LoadStrategy, QueryResult, SchemaDescriptor, SyncFilter,
    WireValue,
};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::auth::{Auth, User};
use crate::emit::{self, Emit, Json, Sbw1};
use crate::net::Door;
use crate::value;
use crate::workspace::{apart, CommitRequest, Delta, Mutation, Options, Workspace, CLOSED};
use crate::ws::{self, Hub};

pub const BINARY_MIME: &str = "application/x-syncbase-bin";

/// One open workspace and the hub of its live connections.
type Open = (Arc<Workspace>, Arc<Hub>);

/// Every workspace of one data directory, opened on first use.
pub struct Server {
    data_dir: PathBuf,
    schema: SchemaDescriptor,
    opts: Options,
    workspaces: RwLock<HashMap<String, Open>>,
    /// Held while a workspace opens, which can read much of its log.
    opening: Mutex<()>,
}

impl Server {
    pub fn new(data_dir: PathBuf, schema: SchemaDescriptor, opts: Options) -> Arc<Self> {
        Arc::new(Self {
            data_dir,
            schema,
            opts,
            workspaces: RwLock::new(HashMap::new()),
            opening: Mutex::new(()),
        })
    }

    pub fn options(&self) -> &Options {
        &self.opts
    }

    pub fn auth(&self) -> &Auth {
        &self.opts.auth
    }

    /// The workspace `id`, opened (and created) when it is not yet.
    pub fn workspace(&self, id: &str) -> Result<Arc<Workspace>, String> {
        self.open(id).map(|(ws, _)| ws)
    }

    /// The workspace `id` and its live connections.
    pub fn open(&self, id: &str) -> Result<Open, String> {
        let find = || self.workspaces.read().get(id).cloned();
        if let Some(open) = find() {
            return Ok(open);
        }
        apart(|| {
            let _one = self.opening.lock();
            if let Some(open) = find() {
                return Ok(open);
            }
            let ws = Workspace::open(
                &self.data_dir.join(dir_name(id)),
                self.schema.clone(),
                self.opts.clone(),
            )
            .map_err(internal)?;
            let entry = (ws, Arc::new(Hub::default()));
            self.workspaces
                .write()
                .insert(id.to_string(), entry.clone());
            Ok(entry)
        })
    }

    /// Workspaces open now.
    pub fn open_workspaces(&self) -> Vec<Arc<Workspace>> {
        self.workspaces
            .read()
            .values()
            .map(|(w, _)| w.clone())
            .collect()
    }

    /// Run a driver command (`flush`, `settle`, `describe`) on workspace
    /// `id`, or else on every open workspace; the text answers it. Blocks
    /// until the background work it waits for is done.
    pub fn command(&self, name: &str, id: Option<&str>) -> String {
        let all = match id {
            Some(id) => match self.workspace(id) {
                Ok(ws) => vec![ws],
                Err(e) => return format!("error: {e}"),
            },
            None => self.open_workspaces(),
        };
        let result: Result<Vec<String>, String> = match name {
            "flush" => all
                .iter()
                .map(|w| w.flush().map(|_| String::new()))
                .collect(),
            "settle" => all
                .iter()
                .map(|w| w.settle().map(|_| String::new()))
                .collect(),
            "describe" => {
                if all.is_empty() {
                    return "workspace not loaded".into();
                }
                Ok(all.iter().map(|w| w.describe()).collect())
            }
            _ => return "unknown command".into(),
        };
        match result {
            Ok(lines) if name == "describe" => lines.join("; "),
            Ok(_) => "ok".into(),
            Err(e) => format!("error: {e}"),
        }
    }

    pub fn close(&self) {
        for (ws, _) in self.workspaces.write().drain().map(|(_, w)| w) {
            ws.close();
        }
    }
}

/// The longest request body; longer ones get 413.
const MAX_BODY: usize = 64 << 20;
/// A body that sends nothing for this long is given up.
const BODY_PATIENCE: Duration = Duration::from_secs(10);

/// The body of a request, or the answer that refuses it.
async fn read_body(body: Incoming) -> Result<Bytes, (StatusCode, String)> {
    let too_long = || {
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("the body is longer than {MAX_BODY} bytes"),
        )
    };
    if body.size_hint().lower() > MAX_BODY as u64 {
        return Err(too_long());
    }
    let mut body = Limited::new(body, MAX_BODY);
    let mut first = Bytes::new();
    let mut all: Option<BytesMut> = None;
    loop {
        let frame = match tokio::time::timeout(BODY_PATIENCE, body.frame()).await {
            Err(_) => return Err((StatusCode::REQUEST_TIMEOUT, "body: too slow".into())),
            Ok(None) => return Ok(all.map_or(first, BytesMut::freeze)),
            Ok(Some(Err(e))) if e.is::<LengthLimitError>() => return Err(too_long()),
            Ok(Some(Err(e))) => return Err((StatusCode::BAD_REQUEST, format!("body: {e}"))),
            Ok(Some(Ok(frame))) => frame,
        };
        let Ok(data) = frame.into_data() else {
            continue;
        };
        match &mut all {
            // Most bodies are one piece, used as it came.
            None if first.is_empty() => first = data,
            None => all = Some(BytesMut::from_iter(first.iter().chain(&data))),
            Some(all) => all.extend_from_slice(&data),
        }
    }
}

/// Take what is left of a refused request, a piece at a time, while its answer
/// goes out: closing the connection under a client that still sends could cost
/// it the answer, and a body left unread ends the connection.
fn discard(req: Request<Incoming>) {
    let body = req.body();
    if body.is_end_stream() || req.headers().contains_key("expect") {
        return;
    }
    tokio::spawn(async move {
        let mut body = Limited::new(req.into_body(), MAX_BODY);
        while let Ok(Some(Ok(_))) = tokio::time::timeout(BODY_PATIENCE, body.frame()).await {}
    });
}

/// A directory name for a workspace id (bytes outside `[A-Za-z0-9_-]` as `%xx`).
fn dir_name(id: &str) -> String {
    let mut out = String::from("ws-");
    for b in id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02x}"));
        }
    }
    out
}

/// A connection whose next request has not come this long after the last answer
/// is closed.
const HEAD_PATIENCE: Duration = Duration::from_secs(60);

/// Serve `server` on `listener` until the task is dropped.
pub async fn serve(server: Arc<Server>, listener: TcpListener) -> std::io::Result<()> {
    let door = Door::new(listener);
    loop {
        let stream = door.next().await;
        let server = server.clone();
        tokio::spawn(async move {
            let idle = stream.idle();
            let svc = service_fn(|req| {
                let (server, idle) = (server.clone(), idle.clone());
                async move { Ok::<_, Infallible>(idle.answering(handle(server, req)).await) }
            });
            let serving = http1::Builder::new()
                .keep_alive(true)
                .serve_connection(TokioIo::new(stream), svc)
                .with_upgrades();
            tokio::select! {
                biased;
                _ = serving => {}
                _ = idle.passed(HEAD_PATIENCE) => {}
            }
        });
    }
}

/// Bind `addr` and serve; returns the bound address and the serving task.
pub async fn start(
    server: Arc<Server>,
    addr: SocketAddr,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<std::io::Result<()>>)> {
    let listener = TcpListener::bind(addr).await?;
    let local = listener.local_addr()?;
    Ok((local, tokio::spawn(serve(server, listener))))
}

pub fn respond(
    status: StatusCode,
    body: Vec<u8>,
    content_type: &'static str,
) -> Response<Full<Bytes>> {
    let mut res = Response::new(Full::new(Bytes::from(body)));
    *res.status_mut() = status;
    let h = res.headers_mut();
    h.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    h.insert("access-control-allow-origin", HeaderValue::from_static("*"));
    res
}

/// `payload` as JSON or `SBW1`.
fn reply(payload: &WireValue, binary: bool, status: StatusCode) -> Response<Full<Bytes>> {
    write(binary, status, |e| emit::wire(e, payload))
}

/// A response body written by `body` as JSON or `SBW1`.
fn write(
    binary: bool,
    status: StatusCode,
    body: impl FnOnce(&mut dyn Emit),
) -> Response<Full<Bytes>> {
    let (bytes, mime) = encode(binary, body);
    respond(status, bytes, mime)
}

/// A value written by `body` as `SBW1` or JSON, and its content type.
pub fn encode(binary: bool, body: impl FnOnce(&mut dyn Emit)) -> (Vec<u8>, &'static str) {
    if binary {
        let mut e = Sbw1::with_capacity(4096);
        body(&mut e);
        (e.finish(), BINARY_MIME)
    } else {
        let mut e = Json::with_capacity(4096);
        body(&mut e);
        (e.finish(), "application/json")
    }
}

fn error(msg: &str, binary: bool, status: StatusCode) -> Response<Full<Bytes>> {
    reply(&error_value(msg), binary, status)
}

pub fn error_value(msg: &str) -> WireValue {
    WireValue::Object(vec![("error".into(), WireValue::String(msg.into()))])
}

fn header<'a>(req: &'a Request<Incoming>, name: &str) -> Option<&'a str> {
    req.headers().get(name).and_then(|v| v.to_str().ok())
}

/// The query string as `(name, value)` pairs, percent-decoded.
pub fn query_pairs(query: Option<&str>) -> Vec<(String, String)> {
    let decode = |s: &str| {
        let b = s.as_bytes();
        let mut out = Vec::with_capacity(b.len());
        let mut i = 0;
        while i < b.len() {
            match b[i] {
                b'+' => out.push(b' '),
                b'%' if i + 2 < b.len() => {
                    match std::str::from_utf8(&b[i + 1..i + 3])
                        .ok()
                        .and_then(|h| u8::from_str_radix(h, 16).ok())
                    {
                        Some(byte) => {
                            out.push(byte);
                            i += 2;
                        }
                        None => out.push(b'%'),
                    }
                }
                c => out.push(c),
            }
            i += 1;
        }
        String::from_utf8_lossy(&out).into_owned()
    };
    query
        .unwrap_or("")
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (decode(k), decode(v))
        })
        .collect()
}

fn param<'a>(query: &'a [(String, String)], name: &str) -> Option<&'a str> {
    query
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

/// HTTP 426 `upgrade_required` when the client's schema version is below the minimum.
pub fn upgrade_required(opts: &Options, client_version: Option<&str>) -> Option<WireValue> {
    let v: f64 = client_version.filter(|v| !v.is_empty())?.parse().ok()?;
    if !v.is_finite() || v >= f64::from(opts.min_client_version) {
        return None;
    }
    Some(WireValue::Object(vec![
        ("error".into(), WireValue::String("upgrade_required".into())),
        (
            "serverSchemaVersion".into(),
            WireValue::number(f64::from(opts.schema_version)),
        ),
        (
            "minClientSchemaVersion".into(),
            WireValue::number(f64::from(opts.min_client_version)),
        ),
        (
            "reason".into(),
            WireValue::String(format!(
                "Client schema v{v} is below minimum supported v{}",
                opts.min_client_version
            )),
        ),
    ]))
}

pub async fn handle(server: Arc<Server>, req: Request<Incoming>) -> Response<Full<Bytes>> {
    let binary = header(&req, "accept").is_some_and(|a| a.contains(BINARY_MIME));
    let path = req.uri().path().to_string();
    let method = req.method().clone();
    match (&method, path.as_str()) {
        (&Method::OPTIONS, _) => {
            let mut res = respond(StatusCode::NO_CONTENT, Vec::new(), "text/plain");
            let h = res.headers_mut();
            h.remove(CONTENT_TYPE);
            h.insert(
                "access-control-allow-methods",
                HeaderValue::from_static("GET, POST, OPTIONS"),
            );
            h.insert(
                "access-control-allow-headers",
                HeaderValue::from_static(
                    "content-type, authorization, accept, x-user, x-syncbase-schema-version",
                ),
            );
            return res;
        }
        (&Method::GET, "/health") => {
            return respond(
                StatusCode::OK,
                br#"{"ok":true}"#.to_vec(),
                "application/json",
            )
        }
        (&Method::POST, "/_admin/flush" | "/_admin/settle")
        | (&Method::GET, "/_admin/describe")
            if *server.auth() == Auth::Dev =>
        {
            let name = path.trim_start_matches("/_admin/").to_string();
            let id = header(&req, "x-workspace").map(str::to_string);
            let server = server.clone();
            let text = tokio::task::spawn_blocking(move || server.command(&name, id.as_deref()))
                .await
                .unwrap_or_else(|e| format!("error: {e}"));
            return reply(
                &WireValue::Object(vec![("result".into(), WireValue::String(text))]),
                binary,
                StatusCode::OK,
            );
        }
        (_, p) if p.starts_with("/sync/") => {}
        _ => return respond(StatusCode::NOT_FOUND, b"Not Found".to_vec(), "text/plain"),
    }

    let query = query_pairs(req.uri().query());
    let user = server.auth().authenticate(|n| req.headers().get(n).map(|v| v.as_bytes()), &query);
    let Some(mut user) = user else {
        discard(req);
        return respond(
            StatusCode::UNAUTHORIZED,
            b"Unauthorized".to_vec(),
            "text/plain",
        );
    };
    if param(&query, "syncGroups").is_some_and(|s| !s.is_empty() && s.split(',').any(str::is_empty))
    {
        return error("invalid sync group name", binary, StatusCode::BAD_REQUEST);
    }
    if let Some(asked) = param(&query, "syncGroups").filter(|_| method == Method::GET) {
        let asked = asked.split(',').map(str::to_string).collect();
        user.sync_groups = narrow(&user.sync_groups, Some(asked));
    }
    let version = header(&req, "x-syncbase-schema-version").or(param(&query, "schemaVersion"));
    if let Some(body) = upgrade_required(server.options(), version) {
        discard(req);
        return reply(&body, binary, StatusCode::UPGRADE_REQUIRED);
    }
    let (ws, hub) = match server.open(&user.workspace_id) {
        Ok(w) => w,
        Err(e) => return error(&e, binary, StatusCode::INTERNAL_SERVER_ERROR),
    };
    if path == "/sync/ws" && method == Method::GET {
        return ws::upgrade(ws, hub, user, query, req);
    }

    let body_binary = header(&req, "content-type").is_some_and(|c| c.contains(BINARY_MIME));
    let bytes = match read_body(req.into_body()).await {
        Ok(b) => b,
        Err((status, e)) => return error(&e, binary, status),
    };
    let body = if bytes.is_empty() {
        Ok(WireValue::Object(Vec::new()))
    } else if body_binary {
        decode_wire(&bytes).map_err(|e| e.to_string())
    } else {
        value::parse_json(&bytes)
    };
    let body = match body {
        Ok(b) => b,
        Err(e) => return error(&e, binary, StatusCode::BAD_REQUEST),
    };
    let get = method == Method::GET;
    let post = method == Method::POST;
    let groups = match value::sync_groups(body.get("syncGroups")) {
        Ok(asked) => narrow(&user.sync_groups, asked),
        Err(e) => return error(&e, binary, StatusCode::BAD_REQUEST),
    };
    let result = match path.as_str() {
        "/sync/mutate" if post => {
            let req = match commit_request(&user, &body) {
                Ok(r) => r,
                Err(e) => return error(&e, binary, StatusCode::BAD_REQUEST),
            };
            return match ws.commit(req).await {
                Ok(out) => write(binary, StatusCode::OK, |e| value::mutate_result(e, &out)),
                Err(e) => error(&internal(e), binary, StatusCode::INTERNAL_SERVER_ERROR),
            };
        }
        "/sync/query" | "/sync/aggregate" | "/sync/explain" if post => {
            let kind = &path["/sync/".len()..];
            read(&ws, kind, &body, &groups).await.map(|out| {
                let (bytes, mime) = out.encode(binary);
                respond(StatusCode::OK, bytes, mime)
            })
        }
        "/sync/delta" if get || post => {
            let num = |k: &str| {
                param(&query, k)
                    .and_then(|v| v.parse::<f64>().ok())
                    .or_else(|| body.get(k).and_then(WireValue::as_f64))
            };
            let after = num("lastSeq").or_else(|| num("afterSeq")).unwrap_or(0.0);
            let limit = num("limit").unwrap_or(0.0);
            // A set too large for a URL comes in the body of a POST.
            let subscriptions = match body.get("subscriptions") {
                Some(WireValue::Array(hashes)) => hashes
                    .iter()
                    .map(|h| h.as_f64().filter(|n| n.fract() == 0.0 && (0.0..=f64::from(u32::MAX)).contains(n)).map(|n| n as u32))
                    .collect::<Option<_>>(),
                Some(_) => None,
                None => param(&query, "subscriptions")
                    .unwrap_or("")
                    .trim_matches(['[', ']'])
                    .split(',')
                    .filter(|h| !h.is_empty())
                    .map(|h| h.trim().parse::<u32>().ok())
                    .collect(),
            };
            let through = param(&query, "through")
                .map(|text| {
                    serde_json::from_str::<serde_json::Value>(text)
                        .ok()
                        .and_then(|v| v.get("headSeq")?.as_u64())
                        .ok_or_else(|| bad("invalid through"))
                })
                .unwrap_or(Ok(u64::MAX));
            subscriptions
                .ok_or_else(|| bad("invalid subscriptions"))
                .and_then(|subs| delta_for(&ws, after, limit, &groups, &subs, through?))
                .map(|d| write(binary, StatusCode::OK, |e| value::delta(e, &d, &groups)))
        }
        "/sync/bootstrap" if get || post => {
            let models: Option<Vec<String>> = match param(&query, "models") {
                Some(m) => Some(
                    m.split(',')
                        .filter(|m| !m.is_empty())
                        .map(str::to_string)
                        .collect(),
                ),
                None => match body.get("models") {
                    Some(WireValue::Array(items)) => Some(
                        items
                            .iter()
                            .filter_map(|m| m.as_str().map(str::to_string))
                            .collect(),
                    ),
                    _ => None,
                },
            };
            let version = server.options().schema_version;
            bootstrap(&ws, models, &groups, binary, version)
                .await
                .map(|(bytes, mime)| respond(StatusCode::OK, bytes, mime))
        }
        "/sync/partial" if get || post => {
            let field = |q: &str, b: &str| {
                param(&query, q)
                    .map(str::to_string)
                    .or_else(|| body.get(b).and_then(WireValue::as_str).map(str::to_string))
            };
            let (Some(model), Some(index), Some(key)) = (
                field("model", "model"),
                field("index", "indexName"),
                field("value", "keyValue"),
            ) else {
                return respond(
                    StatusCode::BAD_REQUEST,
                    b"Missing model, index, or value query param".to_vec(),
                    "text/plain",
                );
            };
            let limit = param(&query, "limit")
                .and_then(|l| l.parse().ok())
                .or_else(|| body.get("limit").and_then(WireValue::as_f64));
            let cursor = match param(&query, "cursor") {
                Some(c) => match value::parse_json(c.as_bytes()) {
                    Ok(c) => Some(c),
                    Err(_) => {
                        return respond(
                            StatusCode::BAD_REQUEST,
                            b"Invalid cursor".to_vec(),
                            "text/plain",
                        )
                    }
                },
                None => body.get("cursor").cloned(),
            };
            partial(&ws, &model, &index, &key, limit, cursor, &groups)
                .await
                .map(|(r, head)| {
                    write(binary, StatusCode::OK, |e| {
                        value::partial(e, &model, &r, head, server.options().schema_version, &groups)
                    })
                })
        }
        "/sync/partial-batch" if post => {
            let items = match body.get("requests") {
                Some(WireValue::Array(items)) => items.clone(),
                _ => Vec::new(),
            };
            let mut results = Vec::with_capacity(items.len());
            let mut failed = None;
            for r in &items {
                let groups = match value::sync_groups(r.get("syncGroups")) {
                    Ok(asked) => narrow(&groups, asked),
                    Err(e) => return error(&e, binary, StatusCode::BAD_REQUEST),
                };
                let s = |k: &str| r.get(k).and_then(WireValue::as_str).unwrap_or_default();
                match partial(
                    &ws,
                    s("model"),
                    s("indexName"),
                    s("keyValue"),
                    None,
                    None,
                    &groups,
                )
                .await
                {
                    Ok(out) => results.push((s("model").to_string(), out, groups)),
                    Err(e) => {
                        failed = Some(e);
                        break;
                    }
                }
            }
            match failed {
                Some(e) => Err(e),
                None => Ok(write(binary, StatusCode::OK, |e| {
                    e.obj(1);
                    e.key("results");
                    e.arr(results.len());
                    for (model, (r, head), groups) in &results {
                        value::partial(e, model, r, *head, server.options().schema_version, groups);
                    }
                    e.end();
                    e.end();
                })),
            }
        }
        _ => return respond(StatusCode::NOT_FOUND, b"Not Found".to_vec(), "text/plain"),
    };
    match result {
        Ok(res) => res,
        Err((status, msg)) => error(&msg, binary, status),
    }
}

pub type Failure = (StatusCode, String);

/// An engine error as an HTTP status: the client's mistakes are 400s.
pub fn failure(e: Error) -> Failure {
    let status = match e {
        Error::InvalidQuery(_)
        | Error::QueryLimitExceeded(_)
        | Error::Validation(_)
        | Error::UnknownModel(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    match status {
        StatusCode::INTERNAL_SERVER_ERROR => (status, internal(e)),
        _ => (status, e.to_string()),
    }
}

/// The error that went to standard error last, and when.
pub(crate) static REPORTED: Mutex<Option<(String, Instant)>> = Mutex::new(None);

/// What a client is told of an error that is not its own. The error, which can
/// name files, goes to standard error: once per 10 s while it stays the same,
/// since a workspace that stopped answers every request with it. That the
/// server stops is no error.
pub(crate) fn internal(e: impl std::fmt::Display) -> String {
    let text = e.to_string();
    let mut last = REPORTED.lock();
    let known = |(t, at): &(String, Instant)| *t == text && at.elapsed() < Duration::from_secs(10);
    if text != CLOSED && !last.as_ref().is_some_and(known) {
        eprintln!("syncbase-server: {text}");
        *last = Some((text, Instant::now()));
    }
    "storage error".into()
}

fn bad(msg: impl Into<String>) -> Failure {
    (StatusCode::BAD_REQUEST, msg.into())
}

/// The caller's groups, or the ones of them it asked for (none: public rows only).
pub(crate) fn narrow(groups: &[String], asked: Option<Vec<String>>) -> Vec<String> {
    match asked {
        Some(asked) => asked.into_iter().filter(|g| groups.contains(g)).collect(),
        None => groups.to_vec(),
    }
}

fn filter(groups: Vec<String>) -> SyncFilter {
    SyncFilter {
        sync_groups: groups.into_iter().collect(),
        subscriptions: Default::default(),
    }
}

/// What a declarative read answers, and the groups it covers.
pub enum ReadOut {
    Query(QueryResult, u64, Vec<String>),
    Aggregate(AggregateResult, u64, Vec<String>),
    Explain(WireValue),
}

impl ReadOut {
    pub fn emit<E: Emit + ?Sized>(&self, e: &mut E) {
        match self {
            ReadOut::Query(r, head, groups) => value::query_result(e, r, *head, groups),
            ReadOut::Aggregate(r, head, groups) => value::aggregate_result(e, r, *head, groups),
            ReadOut::Explain(v) => emit::wire(e, v),
        }
    }

    /// The answer as `SBW1` or JSON, and its content type: written by a
    /// writer of that format (no dynamic call per value) into a buffer
    /// sized for it.
    pub fn encode(&self, binary: bool) -> (Vec<u8>, &'static str) {
        let len = match self {
            ReadOut::Query(r, ..) => value::query_result_len(r),
            _ => 4096,
        };
        if binary {
            let mut e = Sbw1::with_capacity(len);
            self.emit(&mut e);
            (e.finish(), BINARY_MIME)
        } else {
            let mut e = Json::with_capacity(len);
            self.emit(&mut e);
            (e.finish(), "application/json")
        }
    }
}

/// `query`, `aggregate` or `explain` of a `{ spec, syncGroups?, analyze? }`
/// body (or a bare spec) over the caller's groups, narrowed to the ones the
/// body names.
pub async fn read(
    ws: &Workspace,
    kind: &str,
    body: &WireValue,
    groups: &[String],
) -> Result<ReadOut, Failure> {
    let read = value::read_body(body).map_err(bad)?;
    if ws.schema().get_model(&read.spec.model).is_none() {
        return Err(bad(format!("unknown model: {}", read.spec.model)));
    }
    let analyze = match body.get("analyze") {
        None | Some(WireValue::Undefined) => false,
        Some(WireValue::Bool(b)) => *b,
        Some(_) => return Err(bad("analyze must be a boolean")),
    };
    if kind == "aggregate" && read.spec.aggregate.is_none() {
        return Err(bad(
            "invalid query: POST /sync/aggregate requires spec.aggregate",
        ));
    }
    let groups = narrow(groups, read.sync_groups);
    let f = filter(groups.clone());
    let out = match kind {
        "aggregate" => ws
            .aggregate(&read.spec, &f)
            .map(|(r, h)| (ReadOut::Aggregate(r, h, groups), h)),
        "explain" => ws
            .explain(&read.spec, &f, analyze)
            .map(|(x, h)| (ReadOut::Explain(value::explain(&x, h)), h)),
        _ => ws
            .query(&read.spec, &f)
            .map(|(r, h)| (ReadOut::Query(r, h, groups), h)),
    };
    let (out, head) = out.map_err(failure)?;
    ws.durable(head).await.map_err(failure)?;
    Ok(out)
}

pub fn delta(ws: &Workspace, after: f64, limit: f64, groups: &[String]) -> Result<Delta, Failure> {
    delta_for(ws, after, limit, groups, &Default::default(), u64::MAX)
}

pub(crate) fn delta_for(
    ws: &Workspace,
    after: f64,
    limit: f64,
    groups: &[String],
    subscriptions: &std::collections::HashSet<u32>,
    through: u64,
) -> Result<Delta, Failure> {
    if !after.is_finite() || after < 0.0 {
        return Err(bad("lastSeq must be a non-negative number"));
    }
    ws.delta_for(
        after as u64,
        groups,
        limit.max(0.0) as usize,
        subscriptions,
        through,
    )
    .map_err(failure)
}

/// Bootstraps at work: as many as there are cores, so that the rows of all
/// that wait are not in memory at once.
static SCANS: LazyLock<Semaphore> =
    LazyLock::new(|| Semaphore::new(std::thread::available_parallelism().map_or(4, |n| n.get())));

/// The rows of `models` (else of the instant models) the caller sees, encoded.
pub(crate) async fn bootstrap(
    ws: &Workspace,
    models: Option<Vec<String>>,
    groups: &[String],
    binary: bool,
    schema_version: u32,
) -> Result<(Vec<u8>, &'static str), Failure> {
    let models = match models {
        Some(m) => {
            if let Some(unknown) = m.iter().find(|m| ws.schema().get_model(m).is_none()) {
                return Err(bad(format!("unknown model: {unknown}")));
            }
            m
        }
        None => ws
            .schema()
            .models
            .values()
            .filter(|m| m.load_strategy == LoadStrategy::Instant)
            .map(|m| m.name.clone())
            .collect(),
    };
    let _turn = SCANS.acquire().await;
    let (body, head) = apart(|| {
        let (rows, head) = ws.bootstrap(&models, &filter(groups.to_vec()))?;
        let body = encode(binary, |e| value::bootstrap(e, &rows, head, schema_version, groups, &ws.data_id));
        Ok((body, head))
    })
    .map_err(failure)?;
    ws.durable(head).await.map_err(failure)?;
    Ok(body)
}

/// The rows of one index key (`partialQuerySpec`) and a head they are at.
pub(crate) async fn partial(
    ws: &Workspace,
    model: &str,
    index: &str,
    key: &str,
    limit: Option<f64>,
    cursor: Option<WireValue>,
    groups: &[String],
) -> Result<(QueryResult, u64), Failure> {
    if ws.schema().get_model(model).is_none() {
        return Err(bad(format!("unknown model: {model}")));
    }
    let spec = value::partial_spec(ws.schema(), model, index, key, limit, cursor).map_err(bad)?;
    let (r, head) = ws.query(&spec, &filter(groups.to_vec())).map_err(failure)?;
    let row = r.hits.first().and_then(|h| h.row.as_ref());
    if let Some(row) = row.filter(|_| index == "id" || index == "_id") {
        // The row was the same at every head since its last change.
        let seq = row.updated_seq;
        ws.durable(seq).await.map_err(failure)?;
        return Ok((r, head.min(ws.durable_head()).max(seq)));
    }
    ws.durable(head).await.map_err(failure)?;
    Ok((r, head))
}

/// `{ mutations: PendingMutation[] }` of the caller.
pub fn commit_request(user: &User, body: &WireValue) -> Result<CommitRequest, String> {
    let Some(WireValue::Array(items)) = body.get("mutations") else {
        return Err("request body must be { mutations: PendingMutation[] }".into());
    };
    let mutations = items
        .iter()
        .map(|m| {
            let client_event_id = m
                .get("clientEventId")
                .and_then(WireValue::as_str)
                .ok_or("every mutation needs a clientEventId")?
                .to_string();
            let op = m
                .get("op")
                .ok_or("every mutation needs an op")
                .map(value::mutation_op)?;
            Ok(Mutation {
                client_event_id,
                op,
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(CommitRequest {
        user_id: user.user_id.clone(),
        sync_groups: user.sync_groups.clone(),
        mutations,
        failed: None,
        answered: true,
    })
}
