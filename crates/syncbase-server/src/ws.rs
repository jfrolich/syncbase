//! `GET /sync/ws`: the live connection of `WebSocketSyncTransport`
//! (`packages/client/src/transport.ts`), as the Fan-out of
//! `packages/runtime/src/fanout.ts` serves it. Frames are JSON text or `SBW1`
//! binary; a connection answers in `SBW1` once the client sent one.
//!
//! Client to server:
//! - `hello { subscriptions, lastSeq, schemaVersion }`, `subscribe { subscriptions, ackId? }`
//!   (the whole set; answered `subscribed { ackId }`), `unsubscribe { subscriptions, ackId? }`
//! - `mutate { mutations }`: committed events come back as every connection
//!   gets them; refusals and retry acknowledgements as `delta` frames with
//!   `headSeq: 0`
//! - `awareness { frame }`: relayed to the workspace's other connections that
//!   share a sync group, stamped with the sender's user and connection
//! - `ping` (answered `pong`)
//! - `delta { lastSeq, limit? }`: the catch-up as a `delta` frame
//! - with an `id`, `mutate`, `delta`, `query`, `aggregate` and `explain`
//!   (`{ spec, syncGroups?, analyze? }`) are answered `result { id, result }`
//!   (what the HTTP endpoint answers) or `error { id, error, status }`
//!
//! Server to client: `hello_ack { headSeq, syncGroups, capabilities }` after installing
//! subscriptions, `delta { batch }` with visible events and `evictedKeys`
//! together for each commit group that changes the connection's view,
//! `awareness { frame }` (`kind: "gone"` when a peer's last connection
//! closes), `upgrade_required` (then close 4426). When the token expires the
//! connection closes with 4401. A connection that falls
//! behind the live stream gets an empty batch whose `prevSeq` is the head, and
//! `prevSeq` of a batch is never below the head at which the connection joined:
//! the client catches up through `/sync/delta`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::header::HeaderValue;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use syncbase_core::{decode_wire, is_syncbase_binary, WireValue};
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

use crate::auth::User;
use crate::emit::{self, Emit};
use crate::http::{self, respond};
use crate::value::{self, Batch};
use crate::workspace::{filter_prefix, has, view_of, Published, Workspace};

/// Events in one live frame. A client applies a frame in one go, which blocks its queries: a
/// commit group of 5,000 writes took it about 100 ms as one frame, and 500 take about 10.
const MAX_FRAME_EVENTS: usize = 500;

/// The version of the protocol that RFC 6455 defines, the only one there is.
const VERSION: &str = "13";

/// Mutations of one connection that may be without an answer: with that many it
/// is not read, so that a client cannot queue work without end.
pub(crate) const MOST_ASKED: usize = 64;

/// The live connections of one workspace, for awareness.
pub struct Hub {
    awareness: broadcast::Sender<Arc<Awareness>>,
    /// `(clientId, userId)` of every connection, by connection number.
    conns: Mutex<HashMap<u64, (String, String)>>,
    next: AtomicU64,
}

impl Default for Hub {
    fn default() -> Self {
        Self {
            awareness: broadcast::channel(4096).0,
            conns: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
        }
    }
}

/// An awareness frame on its way to the sender's peers.
struct Awareness {
    from: u64,
    /// The sender's groups: a peer must share one (none: every peer).
    groups: Vec<String>,
    frame: WireValue,
}

impl Hub {
    /// Connections open now.
    pub fn connections(&self) -> usize {
        self.conns.lock().len()
    }

    fn join(&self, client_id: &str, user_id: &str) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.conns
            .lock()
            .insert(id, (client_id.to_string(), user_id.to_string()));
        id
    }

    /// Forget connection `id`; its peers hear it is gone unless the same
    /// client reconnected already.
    fn leave(&self, id: u64, groups: &[String]) {
        let mut conns = self.conns.lock();
        let Some((client_id, user_id)) = conns.remove(&id) else {
            return;
        };
        if conns
            .values()
            .any(|(c, u)| *c == client_id && *u == user_id)
        {
            return;
        }
        drop(conns);
        let frame = WireValue::Object(vec![
            ("kind".into(), WireValue::String("gone".into())),
            ("channel".into(), WireValue::String(String::new())),
            ("clientId".into(), WireValue::String(String::new())),
            ("userId".into(), WireValue::String(user_id)),
            ("connectionId".into(), WireValue::String(client_id)),
            ("payload".into(), WireValue::Bytes(Vec::new())),
            ("timestampMs".into(), WireValue::number(now_ms())),
        ]);
        let _ = self.awareness.send(Arc::new(Awareness {
            from: id,
            groups: groups.to_vec(),
            frame,
        }));
    }
}

fn now_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_millis() as f64)
}

/// Whether `key` is 16 bytes in base64, as RFC 6455 (section 4.2.1) demands of
/// a handshake that a server accepts.
fn is_key(key: &[u8]) -> bool {
    STANDARD.decode(key).is_ok_and(|k| k.len() == 16)
}

/// Answer the upgrade of `req` and serve the connection once it is upgraded.
pub fn upgrade(
    ws: Arc<Workspace>,
    hub: Arc<Hub>,
    user: User,
    query: Vec<(String, String)>,
    mut req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let key = req
        .headers()
        .get("sec-websocket-key")
        .filter(|k| is_key(k.as_bytes()))
        .map(|k| derive_accept_key(k.as_bytes()));
    let is_upgrade = req
        .headers()
        .get("upgrade")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    let Some(accept) = key.filter(|_| is_upgrade) else {
        return respond(
            StatusCode::BAD_REQUEST,
            b"Upgrade failed".to_vec(),
            "text/plain",
        );
    };
    let version = req.headers().get("sec-websocket-version");
    if version.is_none_or(|v| v != VERSION) {
        let mut res = respond(
            StatusCode::UPGRADE_REQUIRED,
            b"Unsupported WebSocket version".to_vec(),
            "text/plain",
        );
        let h = res.headers_mut();
        h.insert("sec-websocket-version", HeaderValue::from_static(VERSION));
        // RFC 9110, section 15.5.22: a 426 names the protocol to upgrade to.
        h.insert(
            hyper::header::UPGRADE,
            HeaderValue::from_static("websocket"),
        );
        h.insert(
            hyper::header::CONNECTION,
            HeaderValue::from_static("Upgrade"),
        );
        return res;
    }
    let param = |k: &str| query.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    let client_id = param("clientId").unwrap_or_else(|| format!("conn-{}", now_ms()));
    let last_seq = param("lastSeq")
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    tokio::spawn(async move {
        let Ok(upgraded) = hyper::upgrade::on(&mut req).await else {
            return;
        };
        let stream =
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None).await;
        let conn = Conn {
            id: hub.join(&client_id, &user.user_id),
            client_id,
            user,
            binary: false,
            subscriptions: HashSet::new(),
            last_sent: last_seq.max(0.0) as u64,
            joined: 0,
            asked: 0,
            failed: Arc::default(),
            lagged: false,
        };
        run(stream, ws, hub, conn).await;
    });
    let mut res = respond(StatusCode::SWITCHING_PROTOCOLS, Vec::new(), "text/plain");
    let h = res.headers_mut();
    h.remove(hyper::header::CONTENT_TYPE);
    h.insert(
        hyper::header::UPGRADE,
        HeaderValue::from_static("websocket"),
    );
    h.insert(
        hyper::header::CONNECTION,
        HeaderValue::from_static("Upgrade"),
    );
    if let Ok(v) = HeaderValue::from_str(&accept) {
        h.insert("sec-websocket-accept", v);
    }
    res
}

/// One connection's state.
struct Conn {
    id: u64,
    client_id: String,
    user: User,
    /// The client spoke `SBW1`: answer in it.
    binary: bool,
    subscriptions: HashSet<u32>,
    /// The head of the last batch sent (`prevSeq` of the next).
    last_sent: u64,
    /// Commits up to here are not sent live: the client catches up with them.
    joined: u64,
    /// Mutations without their answer.
    asked: usize,
    /// [`CommitRequest::failed`].
    failed: Arc<AtomicBool>,
    /// Commit groups were missed: the next one is replaced by a catch-up nudge.
    lagged: bool,
}

/// A frame written by `body`, as text or `SBW1`.
fn frame(binary: bool, body: impl FnOnce(&mut dyn Emit)) -> Message {
    let (bytes, _) = http::encode(binary, body);
    if binary {
        Message::Binary(bytes.into())
    } else {
        Message::Text(String::from_utf8(bytes).unwrap_or_default().into())
    }
}

/// `{ type, batch }`.
fn batch_frame(binary: bool, b: &Batch) -> Message {
    frame(binary, |e| {
        e.obj(2);
        e.key("type");
        e.str("delta");
        e.key("batch");
        value::server_batch(e, b);
        e.end();
    })
}

/// `{ type, ...entries }` of a value built as a tree.
fn message(binary: bool, kind: &str, entries: Vec<(String, WireValue)>) -> Message {
    let mut all = vec![("type".to_string(), WireValue::String(kind.into()))];
    all.extend(entries);
    frame(binary, |e| emit::wire(e, &WireValue::Object(all)))
}

/// `{ type: "result", id, result }` with `result` written by `body`.
fn result_frame(binary: bool, id: &WireValue, body: impl FnOnce(&mut dyn Emit)) -> Message {
    frame(binary, |e| {
        e.obj(3);
        e.key("type");
        e.str("result");
        e.key("id");
        emit::wire(e, id);
        e.key("result");
        body(e);
        e.end();
    })
}

fn error_frame(binary: bool, id: &WireValue, status: StatusCode, msg: &str) -> Message {
    message(
        binary,
        "error",
        vec![
            ("id".into(), id.clone()),
            ("error".into(), WireValue::String(msg.into())),
            (
                "status".into(),
                WireValue::number(f64::from(status.as_u16())),
            ),
        ],
    )
}

async fn run(
    stream: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>,
    ws: Arc<Workspace>,
    hub: Arc<Hub>,
    mut c: Conn,
) {
    let (mut sink, mut source) = stream.split();
    let mut live = ws.subscribe();
    // Read after subscribing: a commit is in this head, in the stream, or in both.
    c.joined = ws.durable_head();
    let mut aware = hub.awareness.subscribe();
    // Answers of work done off the loop (commits).
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Vec<Message>>();
    let expires_at = c.user.expires_at;
    let expiry = async move {
        match expires_at {
            Some(exp) => {
                let left = (exp as f64 + 1.0) * 1000.0 - now_ms();
                tokio::time::sleep(Duration::from_millis(left.max(0.0) as u64)).await;
            }
            None => std::future::pending().await,
        }
    };
    tokio::pin!(expiry);
    loop {
        let outgoing: Vec<Message> = tokio::select! {
            () = &mut expiry => {
                let _ = sink
                    .send(Message::Close(Some(CloseFrame {
                        code: CloseCode::from(4401),
                        reason: "token expired".into(),
                    })))
                    .await;
                break;
            }
            msg = source.next(), if c.asked < MOST_ASKED => {
                let parsed = match msg {
                    Some(Ok(Message::Text(t))) => value::parse_json(t.as_bytes()).ok(),
                    Some(Ok(Message::Binary(b))) => {
                        if is_syncbase_binary(&b) {
                            c.binary = true;
                            decode_wire(&b).ok()
                        } else {
                            value::parse_json(&b).ok()
                        }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => None,
                };
                match parsed {
                    Some(msg) => match on_message(&ws, &hub, &mut c, msg, &out_tx).await {
                        Step::Send(out) => out,
                        Step::Close(out, code, reason) => {
                            for m in out {
                                let _ = sink.send(m).await;
                            }
                            let _ = sink
                                .send(Message::Close(Some(CloseFrame {
                                    code: CloseCode::from(code),
                                    reason: reason.into(),
                                })))
                                .await;
                            break;
                        }
                    },
                    None => Vec::new(),
                }
            }
            p = live.recv() => match p {
                Ok(p) => c.publish(&p),
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    c.lagged = true;
                    Vec::new()
                }
                Err(broadcast::error::RecvError::Closed) => break,
            },
            a = aware.recv() => match a {
                Ok(a) if a.from != c.id
                    && (a.groups.is_empty() || a.groups.iter().any(|g| has(&c.user.sync_groups, g))) =>
                {
                    vec![message(c.binary, "awareness", vec![("frame".into(), a.frame.clone())])]
                }
                _ => Vec::new(),
            },
            Some(frames) = out_rx.recv() => {
                c.asked -= 1;
                frames
            }
        };
        for m in outgoing {
            if sink.send(m).await.is_err() {
                hub.leave(c.id, &c.user.sync_groups);
                return;
            }
        }
    }
    hub.leave(c.id, &c.user.sync_groups);
}

enum Step {
    Send(Vec<Message>),
    /// Send these, then close with a code and reason.
    Close(Vec<Message>, u16, &'static str),
}

fn hashes(v: Option<&WireValue>) -> Option<Vec<u32>> {
    match v {
        Some(WireValue::Array(items)) => Some(
            items
                .iter()
                .filter_map(WireValue::as_f64)
                .filter(|n| n.is_finite())
                .map(|n| n as i64 as u32)
                .collect(),
        ),
        _ => None,
    }
}

async fn on_message(
    ws: &Arc<Workspace>,
    hub: &Hub,
    c: &mut Conn,
    msg: WireValue,
    out: &mpsc::UnboundedSender<Vec<Message>>,
) -> Step {
    let kind = msg.get("type").and_then(WireValue::as_str).unwrap_or("");
    let id = msg.get("id").cloned();
    let binary = c.binary;
    let groups = &c.user.sync_groups;
    let sent = |m: Message| Step::Send(vec![m]);
    let ack = |c: &Conn| match msg.get("ackId").and_then(WireValue::as_f64) {
        Some(ack) => vec![message(
            c.binary,
            "subscribed",
            vec![("ackId".into(), WireValue::number(ack))],
        )],
        None => Vec::new(),
    };
    match kind {
        "hello" | "subscribe" => {
            if let Some(h) = hashes(msg.get("subscriptions")) {
                c.subscriptions = h.into_iter().collect();
            }
            if kind == "hello" {
                match value::sync_groups(msg.get("syncGroups")) {
                    Ok(asked) => c.user.sync_groups = http::narrow(&c.user.sync_groups, asked),
                    Err(_) => return Step::Close(Vec::new(), 1008, "invalid sync group name"),
                }
                if let Some(seq) = msg.get("lastSeq").and_then(WireValue::as_f64) {
                    c.last_sent = seq.max(0.0) as u64;
                }
                let version = msg
                    .get("schemaVersion")
                    .and_then(WireValue::as_f64)
                    .map(|v| v.to_string());
                if let Some(WireValue::Object(mut body)) =
                    http::upgrade_required(ws.options(), version.as_deref())
                {
                    body.retain(|(k, _)| k != "error");
                    return Step::Close(
                        vec![message(binary, "upgrade_required", body)],
                        4426,
                        "upgrade_required",
                    );
                }
                let head = ws.durable_head();
                c.last_sent = c.last_sent.max(head);
                let mut fields = vec![
                    ("headSeq".into(), WireValue::number(head as f64)),
                    (
                        "dataIds".into(),
                        WireValue::Object(vec![(String::new(), WireValue::String(ws.data_id.clone()))]),
                    ),
                    // Which of the groups it asked for the user has: a client drops the rows of the others.
                    (
                        "syncGroups".into(),
                        WireValue::Array(c.user.sync_groups.iter().cloned().map(WireValue::String).collect()),
                    ),
                    (
                        "capabilities".into(),
                        WireValue::Array(vec![WireValue::String(
                            "unsupported_command_host".into(),
                        )]),
                    ),
                ];
                if let Some(id) = msg.get("ackId") {
                    fields.push(("ackId".into(), id.clone()));
                }
                return sent(message(binary, "hello_ack", fields));
            }
            Step::Send(ack(c))
        }
        "unsubscribe" => {
            for h in hashes(msg.get("subscriptions")).unwrap_or_default() {
                c.subscriptions.remove(&h);
            }
            Step::Send(ack(c))
        }
        "ping" => sent(message(
            binary,
            "pong",
            id.map(|id| vec![("id".into(), id)]).unwrap_or_default(),
        )),
        "awareness" => {
            let Some(WireValue::Object(entries)) = msg.get("frame") else {
                return Step::Send(Vec::new());
            };
            let get = |k: &str| entries.iter().find(|(n, _)| n == k).map(|(_, v)| v);
            // Only the server reports a closed connection.
            if get("kind").and_then(WireValue::as_str) == Some("gone") {
                return Step::Send(Vec::new());
            }
            let payload = match get("payload") {
                Some(WireValue::Bytes(b)) => b.clone(),
                Some(WireValue::Array(items)) => items
                    .iter()
                    .map(|i| i.as_f64().unwrap_or(0.0) as u8)
                    .collect(),
                _ => return Step::Send(Vec::new()),
            };
            // Who a frame is from comes from the connection, not from what the client wrote.
            let mut frame: Vec<(String, WireValue)> = entries
                .iter()
                .filter(|(k, _)| !matches!(k.as_str(), "payload" | "userId" | "connectionId"))
                .cloned()
                .collect();
            frame.push(("payload".into(), WireValue::Bytes(payload)));
            frame.push(("userId".into(), WireValue::String(c.user.user_id.clone())));
            frame.push((
                "connectionId".into(),
                WireValue::String(c.client_id.clone()),
            ));
            let _ = hub.awareness.send(Arc::new(Awareness {
                from: c.id,
                groups: groups.clone(),
                frame: WireValue::Object(frame),
            }));
            Step::Send(Vec::new())
        }
        "mutate" => {
            let mut req = match http::commit_request(&c.user, &msg) {
                Ok(r) => r,
                Err(e) => {
                    return Step::Send(
                        id.map(|id| vec![error_frame(binary, &id, StatusCode::BAD_REQUEST, &e)])
                            .unwrap_or_default(),
                    )
                }
            };
            c.asked += 1;
            req.failed = Some(c.failed.clone());
            req.answered = id.is_some();
            let ws = ws.clone();
            let out = out.clone();
            let (sender_groups, subscriptions) = (c.user.sync_groups.clone(), c.subscriptions.clone());
            // Queued here: of two tasks the later may run first, and the client's writes have an order.
            let commit = ws.commit(req);
            tokio::spawn(async move {
                let result = commit.await;
                // The workspace stays open until its commit is done.
                drop(ws);
                let frames = match (result, id) {
                    (Ok(o), Some(id)) => {
                        vec![result_frame(binary, &id, |e| value::mutate_result(e, &o))]
                    }
                    (Err(e), Some(id)) => {
                        vec![error_frame(
                            binary,
                            &id,
                            StatusCode::INTERNAL_SERVER_ERROR,
                            &http::internal(e),
                        )]
                    }
                    // `routeBatchResults`: refusals and acknowledgements go to the
                    // sender with `headSeq: 0` (they never move its cursor).
                    (Ok(o), None) => {
                        let mut f = Vec::new();
                        if !o.rejected.is_empty() {
                            f.push(batch_frame(
                                binary,
                                &Batch {
                                    rejected: &o.rejected,
                                    ..Batch::new(&[], 0)
                                },
                            ));
                        }
                        // A commit the sender's own filter hides from it has no event to
                        // confirm it.
                        let mut acked = o.acked_client_event_ids;
                        for r in &o.events {
                            let seen = filter_prefix(std::slice::from_ref(r), r.event.seq, &sender_groups, &subscriptions, 0);
                            if seen.events.is_empty() {
                                acked.extend(r.event.client_event_id.clone());
                            }
                        }
                        if !acked.is_empty() {
                            f.push(batch_frame(
                                binary,
                                &Batch {
                                    acked: &acked,
                                    ..Batch::new(&[], 0)
                                },
                            ));
                        }
                        f
                    }
                    // Nothing tells the client which writes failed: it sends them again.
                    (Err(e), None) => {
                        http::internal(e);
                        vec![Message::Close(Some(CloseFrame {
                            code: CloseCode::Restart,
                            reason: "commit failed".into(),
                        }))]
                    }
                };
                let _ = out.send(frames);
            });
            Step::Send(Vec::new())
        }
        "delta" => {
            let num = |k: &str| msg.get(k).and_then(WireValue::as_f64);
            let after = num("lastSeq").or_else(|| num("afterSeq")).unwrap_or(0.0);
            let result = http::delta_for(
                ws,
                after,
                num("limit").unwrap_or(0.0),
                groups,
                &c.subscriptions,
                u64::MAX,
            );
            sent(match (result, id) {
                (Ok(d), Some(id)) => result_frame(binary, &id, |e| value::delta(e, &d, groups)),
                (Ok(d), None) => frame(binary, |e| {
                    e.obj(2);
                    e.key("type");
                    e.str("delta");
                    e.key("batch");
                    value::delta(e, &d, groups);
                    e.end();
                }),
                (Err((status, e)), Some(id)) => error_frame(binary, &id, status, &e),
                (Err((status, e)), None) => error_frame(binary, &WireValue::Null, status, &e),
            })
        }
        "query" | "aggregate" | "explain" => {
            let id = id.unwrap_or(WireValue::Null);
            sent(match http::read(ws, kind, &msg, groups).await {
                Ok(r) => result_frame(binary, &id, |e| r.emit(e)),
                Err((status, e)) => error_frame(binary, &id, status, &e),
            })
        }
        _ => Step::Send(Vec::new()),
    }
}

/// A frame of a commit group that a connection got. Most get the same.
#[derive(Debug)]
pub(crate) struct Sent {
    binary: bool,
    prev: u64,
    head: u64,
    view: Vec<(bool, bool)>,
    frame: Message,
}

/// The frames that a commit group keeps, for the connections that come to it later.
const MOST_SENT: usize = 8;

impl Conn {
    /// The frames a commit group makes for this connection (`broadcastDelta`).
    fn publish(&mut self, p: &Published) -> Vec<Message> {
        if p.head_seq <= self.joined {
            return Vec::new();
        }
        if std::mem::take(&mut self.lagged) {
            // Some groups never reached this connection: send it to `/sync/delta`.
            self.last_sent = self.last_sent.max(p.head_seq);
            return vec![batch_frame(
                self.binary,
                &Batch {
                    prev_seq: Some(p.head_seq),
                    ..Batch::new(&[], 0)
                },
            )];
        }
        let mut frames = Vec::new();
        for records in p.records.chunks(MAX_FRAME_EVENTS) {
            let head = records.last().map_or(p.head_seq, |r| r.event.seq);
            let (groups, subscriptions, binary) = (&self.user.sync_groups, &self.subscriptions, self.binary);
            let view = view_of(records, groups, subscriptions);
            if view.iter().all(|seen| *seen == (false, false)) {
                continue;
            }
            let prev = self.last_sent.max(self.joined);
            let same = |x: &&Sent| (x.binary, x.prev, x.head) == (binary, prev, head) && x.view == view;
            let known = p.sent.lock().iter().find(same).map(|x| x.frame.clone());
            if let Some(frame) = known {
                self.last_sent = prev.max(head);
                frames.push(frame);
                continue;
            }
            let delta = filter_prefix(records, head, groups, subscriptions, 0);
            if delta.events.is_empty() && delta.evicted.is_empty() {
                continue;
            }
            self.last_sent = prev.max(head);
            let frame = batch_frame(
                binary,
                &Batch {
                    prev_seq: Some(prev),
                    evicted: &delta.evicted,
                    ..Batch::new(&delta.events, head)
                },
            );
            frames.push(frame.clone());
            let mut sent = p.sent.lock();
            if sent.len() < MOST_SENT {
                sent.push(Sent { binary, prev, head, view, frame });
            }
        }
        frames
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::tests::temp;
    use crate::workspace::{CommitRequest, Mutation, Options};
    use syncbase_core::subscription_hash;

    fn conn(groups: &[&str], subscriptions: &[u32], binary: bool, last_sent: u64) -> Conn {
        Conn {
            id: 1,
            client_id: "c".into(),
            user: User {
                user_id: "u".into(),
                workspace_id: "w".into(),
                sync_groups: groups.iter().map(|g| g.to_string()).collect(),
                expires_at: None,
            },
            binary,
            subscriptions: subscriptions.iter().copied().collect(),
            last_sent,
            joined: 0,
            asked: 0,
            failed: Arc::default(),
            lagged: false,
        }
    }

    /// A frame is shared by those who see the same, and is for each what it
    /// would be alone.
    #[tokio::test]
    async fn only_connections_that_see_the_same_share_a_frame() {
        let root = temp("shared");
        let schema = r#"{"models":{"M":{"name":"M","fields":[{"name":"t","fieldType":"string","indexed":true}]}}}"#;
        let ws = Workspace::open(&root, serde_json::from_str(schema).unwrap(), Options::default()).unwrap();
        let mut live = ws.subscribe();
        // Rows of "a", of "b", of everyone, and two that move: between groups, and between slices.
        let write = |op: &str, id: u32, t: &str, groups: &str| {
            format!(r#"{{"op":"{op}","model":"M","id":"{id:0>8}-0000-0000-0000-000000000000","fields":{{"t":"{t}"}},"syncGroups":[{groups}]}}"#)
        };
        for (n, ops) in [
            vec![write("put", 4, "moved", r#""a""#), write("put", 5, "slice", r#""a""#)],
            vec![
                write("put", 1, "only-a", r#""a""#),
                write("put", 2, "only-b", r#""b""#),
                write("put", 3, "public", ""),
                write("patch", 4, "moved", r#""b""#),
                write("patch", 5, "other", r#""a""#),
            ],
        ]
        .into_iter()
        .enumerate()
        {
            let mutations = ops.iter().enumerate().map(|(i, op)| Mutation {
                client_event_id: format!("{n}-{i}"),
                op: value::mutation_op(&value::parse_json(op.as_bytes()).unwrap()),
            });
            let req = CommitRequest {
                user_id: "u".into(),
                sync_groups: vec!["a".into(), "b".into()],
                mutations: mutations.collect(),
                failed: None,
                answered: true,
            };
            assert!(ws.commit(req).await.unwrap().rejected.is_empty());
        }
        live.recv().await.unwrap();
        let group = live.recv().await.unwrap();
        let alone = |mut c: Conn| {
            let sent = Mutex::default();
            c.publish(&Published { records: group.records.clone(), head_seq: group.head_seq, sent })
        };
        let slice = subscription_hash("M", "t", "slice");
        let readers: [(&[&str], &[u32], bool, u64); 9] = [
            (&["a"], &[], false, 2),
            (&["b"], &[], false, 2),
            (&["a"], &[slice], false, 2),
            (&["a"], &[], true, 2),
            (&["a"], &[], false, 1),
            (&["a", "b"], &[], false, 2),
            (&["z"], &[], false, 2),
            // The same as the first, by another name.
            (&["a", "x"], &[], false, 2),
            (&["a"], &[subscription_hash("M", "*", "")], false, 2),
        ];
        let text = |m: &[Message]| m.iter().map(|m| String::from_utf8_lossy(&m.clone().into_data()).into_owned()).collect::<String>();
        let mut frames = Vec::new();
        for (groups, subscriptions, binary, last) in readers {
            let got = conn(groups, subscriptions, binary, last).publish(&group);
            assert_eq!(got, alone(conn(groups, subscriptions, binary, last)), "{groups:?} {subscriptions:?}");
            let text = text(&got);
            for (row, sees) in [("only-a", groups.contains(&"a") && subscriptions != [slice]), ("only-b", groups.contains(&"b")), ("public", subscriptions != [slice])] {
                assert_eq!(text.contains(row), sees, "{groups:?} {subscriptions:?} {row}");
            }
            frames.push(got);
        }
        let at = |i: usize| match &frames[i][0] {
            Message::Text(t) => t.as_ptr(),
            m => panic!("{m:?}"),
        };
        assert_eq!((at(0), at(0)), (at(7), at(8)));
        assert_eq!(group.sent.lock().len(), 7);
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn each_part_of_a_large_group_is_shared_apart() {
        let root = temp("parts");
        let schema = r#"{"models":{"M":{"name":"M","fields":[]}}}"#;
        let ws = Workspace::open(&root, serde_json::from_str(schema).unwrap(), Options::default()).unwrap();
        let mut live = ws.subscribe();
        let mutations = (0..MAX_FRAME_EVENTS + 1).map(|i| Mutation {
            client_event_id: i.to_string(),
            op: value::mutation_op(&value::parse_json(format!(r#"{{"op":"put","model":"M","id":"{i:0>8}-0000-0000-0000-000000000000","fields":{{}}}}"#).as_bytes()).unwrap()),
        });
        let req = CommitRequest { user_id: "u".into(), sync_groups: Vec::new(), mutations: mutations.collect(), failed: None, answered: true };
        ws.commit(req).await.unwrap();
        let group = live.recv().await.unwrap();
        let (a, b) = (conn(&["a"], &[], false, 0).publish(&group), conn(&["b"], &[], false, 0).publish(&group));
        assert_eq!((a.len(), a == b, a[0] == a[1]), (2, true, false));
        assert_eq!(group.sent.lock().len(), 2);
        ws.close();
        let _ = std::fs::remove_dir_all(&root);
    }
}
