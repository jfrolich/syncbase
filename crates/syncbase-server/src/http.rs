//! The HTTP contract of a Syncbase server (`packages/runtime/src/worker.ts`)
//! for the requests this server answers:
//!
//! - `GET /health` -> `{"ok":true}`
//! - `POST /sync/query` | `/sync/aggregate` -> `{ hits, hasNext, total?, nextCursor?, headSeq }`
//!   | `{ groups, totalGroups, hasNext, headSeq }`
//! - `POST /sync/mutate` -> `{ events, rejected, headSeq, ackedClientEventIds? }`
//! - `POST /_admin/flush` | `/_admin/settle`, `GET /_admin/describe` (the
//!   benchmark driver's commands; also on stdin, see `main.rs`)
//!
//! The caller is `x-user` (required on `/sync/*`), `x-workspace` (default
//! `default`) and `x-groups` (comma-separated sync groups), as the dev auth
//! of `syncbase serve --dev-auth` reads them. Bodies are JSON or `SBW1`
//! (`content-type`), answers JSON or `SBW1` (`accept`).

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderValue, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parking_lot::RwLock;
use syncbase_core::{decode_wire, Error, SchemaDescriptor, SyncFilter, WireValue};
use tokio::net::TcpListener;

use crate::emit::{self, Emit, Json, Sbw1};
use crate::value::{self, Obj};
use crate::workspace::{CommitRequest, Mutation, Options, Workspace};

pub const BINARY_MIME: &str = "application/x-syncbase-bin";

/// Every workspace of one data directory, opened on first use.
pub struct Server {
    data_dir: PathBuf,
    schema: SchemaDescriptor,
    opts: Options,
    workspaces: RwLock<HashMap<String, Arc<Workspace>>>,
}

impl Server {
    pub fn new(data_dir: PathBuf, schema: SchemaDescriptor, opts: Options) -> Arc<Self> {
        Arc::new(Self {
            data_dir,
            schema,
            opts,
            workspaces: RwLock::new(HashMap::new()),
        })
    }

    /// The workspace `id`, opened (and created) when it is not yet.
    pub fn workspace(&self, id: &str) -> Result<Arc<Workspace>, String> {
        if let Some(ws) = self.workspaces.read().get(id) {
            return Ok(ws.clone());
        }
        let mut all = self.workspaces.write();
        if let Some(ws) = all.get(id) {
            return Ok(ws.clone());
        }
        let ws = Workspace::open(
            &self.data_dir.join(dir_name(id)),
            self.schema.clone(),
            self.opts.clone(),
        )
        .map_err(|e| e.to_string())?;
        all.insert(id.to_string(), ws.clone());
        Ok(ws)
    }

    /// Workspaces open now.
    pub fn open_workspaces(&self) -> Vec<Arc<Workspace>> {
        self.workspaces.read().values().cloned().collect()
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
        for ws in self.workspaces.write().drain().map(|(_, w)| w) {
            ws.close();
        }
    }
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

/// Serve `server` on `listener` until the task is dropped.
pub async fn serve(server: Arc<Server>, listener: TcpListener) -> std::io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let server = server.clone();
        tokio::spawn(async move {
            let svc = service_fn(move |req| {
                let server = server.clone();
                async move { Ok::<_, Infallible>(handle(server, req).await) }
            });
            let _ = http1::Builder::new()
                .keep_alive(true)
                .serve_connection(TokioIo::new(stream), svc)
                .await;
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

fn respond(status: StatusCode, body: Vec<u8>, content_type: &'static str) -> Response<Full<Bytes>> {
    let mut res = Response::new(Full::new(Bytes::from(body)));
    *res.status_mut() = status;
    res.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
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
    if binary {
        let mut e = Sbw1::with_capacity(4096);
        body(&mut e);
        respond(status, e.finish(), BINARY_MIME)
    } else {
        let mut e = Json::with_capacity(4096);
        body(&mut e);
        respond(status, e.finish(), "application/json")
    }
}

fn error(msg: &str, binary: bool, status: StatusCode) -> Response<Full<Bytes>> {
    reply(
        &WireValue::Object(vec![("error".into(), WireValue::String(msg.into()))]),
        binary,
        status,
    )
}

fn header<'a>(req: &'a Request<Incoming>, name: &str) -> Option<&'a str> {
    req.headers().get(name).and_then(|v| v.to_str().ok())
}

pub async fn handle(server: Arc<Server>, req: Request<Incoming>) -> Response<Full<Bytes>> {
    let binary = header(&req, "accept").is_some_and(|a| a.contains(BINARY_MIME));
    let path = req.uri().path().to_string();
    let method = req.method().clone();
    match (&method, path.as_str()) {
        (&Method::GET, "/health") => {
            return respond(
                StatusCode::OK,
                br#"{"ok":true}"#.to_vec(),
                "application/json",
            )
        }
        (&Method::POST, "/_admin/flush" | "/_admin/settle")
        | (&Method::GET, "/_admin/describe") => {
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
        (&Method::POST, "/sync/query" | "/sync/aggregate" | "/sync/mutate") => {}
        _ => return respond(StatusCode::NOT_FOUND, b"Not Found".to_vec(), "text/plain"),
    }

    let user = header(&req, "x-user").map(str::to_string);
    let workspace_id = header(&req, "x-workspace").unwrap_or("default").to_string();
    let groups: Vec<String> = header(&req, "x-groups")
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|g| !g.is_empty())
        .map(str::to_string)
        .collect();
    let body_binary = header(&req, "content-type").is_some_and(|c| c.contains(BINARY_MIME));
    // Read the body even to refuse the request: an unread body ends a keep-alive connection.
    let bytes = match req.into_body().collect().await {
        Ok(b) => b.to_bytes(),
        Err(e) => return error(&format!("body: {e}"), binary, StatusCode::BAD_REQUEST),
    };
    let Some(user) = user else {
        return respond(
            StatusCode::UNAUTHORIZED,
            b"Unauthorized".to_vec(),
            "text/plain",
        );
    };
    let body = if body_binary {
        decode_wire(&bytes).map_err(|e| e.to_string())
    } else {
        value::parse_json(&bytes)
    };
    let body = match body {
        Ok(b) => b,
        Err(e) => return error(&e, binary, StatusCode::BAD_REQUEST),
    };
    let ws = match server.workspace(&workspace_id) {
        Ok(ws) => ws,
        Err(e) => return error(&e, binary, StatusCode::INTERNAL_SERVER_ERROR),
    };

    if path == "/sync/mutate" {
        let req = match commit_request(user, groups, &body) {
            Ok(r) => r,
            Err(e) => return error(&e, binary, StatusCode::BAD_REQUEST),
        };
        return match ws.commit(req).await {
            Ok(out) => {
                let mut obj: Obj = vec![
                    (
                        "events".into(),
                        WireValue::Array(
                            out.events
                                .iter()
                                .map(|(ev, g)| value::event_js(ev, Some(g)))
                                .collect(),
                        ),
                    ),
                    (
                        "rejected".into(),
                        WireValue::Array(
                            out.rejected
                                .iter()
                                .map(|r| {
                                    WireValue::Object(vec![
                                        (
                                            "clientEventId".into(),
                                            WireValue::String(r.client_event_id.clone()),
                                        ),
                                        ("reason".into(), WireValue::String(r.reason.clone())),
                                    ])
                                })
                                .collect(),
                        ),
                    ),
                    ("headSeq".into(), WireValue::number(out.head_seq as f64)),
                ];
                if !out.acked_client_event_ids.is_empty() {
                    obj.push((
                        "ackedClientEventIds".into(),
                        WireValue::Array(
                            out.acked_client_event_ids
                                .into_iter()
                                .map(WireValue::String)
                                .collect(),
                        ),
                    ));
                }
                reply(&WireValue::Object(obj), binary, StatusCode::OK)
            }
            Err(e) => error(&e, binary, StatusCode::INTERNAL_SERVER_ERROR),
        };
    }

    let aggregate = path == "/sync/aggregate";
    let read = match value::read_body(&body) {
        Ok(r) => r,
        Err(e) => return error(&e, binary, StatusCode::BAD_REQUEST),
    };
    if ws.schema().get_model(&read.spec.model).is_none() {
        return error(
            &format!("unknown model: {}", read.spec.model),
            binary,
            StatusCode::BAD_REQUEST,
        );
    }
    if aggregate && read.spec.aggregate.is_none() {
        return error(
            "invalid query: POST /sync/aggregate requires spec.aggregate",
            binary,
            StatusCode::BAD_REQUEST,
        );
    }
    // The caller's groups, narrowed to the ones the body names.
    let allowed = match read.sync_groups {
        Some(asked) => asked.into_iter().filter(|g| groups.contains(g)).collect(),
        None => groups.into_iter().collect(),
    };
    let filter = SyncFilter {
        sync_groups: allowed,
        subscriptions: Default::default(),
    };
    let result = if aggregate {
        ws.aggregate(&read.spec, &filter).map(|(r, head)| {
            write(binary, StatusCode::OK, |e| {
                value::aggregate_result(e, &r, head)
            })
        })
    } else {
        ws.query(&read.spec, &filter)
            .map(|(r, head)| write(binary, StatusCode::OK, |e| value::query_result(e, &r, head)))
    };
    match result {
        Ok(res) => res,
        Err(e) => {
            let status = match e {
                Error::InvalidQuery(_)
                | Error::QueryLimitExceeded(_)
                | Error::Validation(_)
                | Error::UnknownModel(_) => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            error(&e.to_string(), binary, status)
        }
    }
}

/// `{ mutations: PendingMutation[] }` of the caller.
fn commit_request(
    user_id: String,
    sync_groups: Vec<String>,
    body: &WireValue,
) -> Result<CommitRequest, String> {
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
            let coalesced = match m.get("coalescedClientEventIds") {
                Some(WireValue::Array(ids)) => ids
                    .iter()
                    .filter_map(|i| i.as_str().map(str::to_string))
                    .collect(),
                _ => Vec::new(),
            };
            let op = m
                .get("op")
                .ok_or("every mutation needs an op")
                .map(value::mutation_op)?;
            Ok(Mutation {
                client_event_id,
                coalesced_client_event_ids: coalesced,
                op,
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(CommitRequest {
        user_id,
        sync_groups,
        mutations,
    })
}
