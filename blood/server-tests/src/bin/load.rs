//! `load BLOOD_SERVER RUST_SERVER [seconds] [connections] [mode...]`: requests per second over
//! keep-alive connections to each server in turn, for `ROUNDS` rounds (11 unless set).
//!
//! The modes: `commit` (one row), `commit100` (100 rows), `point`, `query`, `mixed`, `partial`
//! (the 400 rows of a team), `delta` (100 commits), `bootstrap` (all 20,000 rows), `watch` (a
//! commit until every one of the connections, which are WebSockets, has it), `open` (from the
//! start of a server to the first answer of a workspace with 100,000 rows), `reopen` (the same
//! when the last 4,000 changes to them are only in the log) and `recover` (the same with 20,000
//! rows that are only in the log).
//!
//! After each round of commits, the server that made fewer makes the rest, so that both hold the
//! same rows in what follows.
//!
//! With `RATE`, both servers get that many requests per second in all, and one that is late is
//! timed from when it was due. Without it the faster server gets more to do, so the times are of
//! unequal loads.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

const SCHEMA: &str = r#"{"models":{"Issue":{"name":"Issue","fields":[
  {"name":"teamId","fieldType":"string","indexed":true},{"name":"status","fieldType":"string","indexed":true},
  {"name":"priority","fieldType":"number","indexed":true},{"name":"title","fieldType":"string","fullText":true}]}}}"#;
const ROWS: u64 = 20_000;
/// The modes that start a server for each measurement.
const RESTARTS: [&str; 3] = ["open", "reopen", "recover"];

/// The id of a row, a UUID: 0 for the rows of `fill`, else numbers of whoever writes it.
fn rid(a: u64, b: u64) -> String {
    format!("{:08x}-{:04x}-7000-8000-{:012x}", a >> 16, a & 0xffff, b)
}

fn put(key: &str, id: &str, n: u64) -> String {
    format!(
        r#"{{"clientEventId":"{key}","op":{{"op":"put","model":"Issue","id":"{id}","syncGroups":["g{}"],"fields":{{"teamId":"t{}","status":"{}","priority":{},"title":"word{} common text of issue {n}"}}}}}}"#,
        n % 4, n % 50, ["open", "done", "later"][n as usize % 3], n % 1000, n % 97
    )
}

/// One request of the kind: its path and body.
fn request(mode: &str, conn: u64, i: u64) -> (String, String) {
    let n = (conn * 7919 + i * 104_729) % ROWS;
    match mode {
        "commit" => ("mutate".into(), format!(r#"{{"mutations":[{}]}}"#, put(&format!("c{conn}-{i}"), &rid(conn + 1, i), n))),
        "commit100" => {
            let ops: Vec<String> = (0..100).map(|k| put(&format!("b{conn}-{i}-{k}"), &rid(conn + (1 << 32), i * 100 + k), n + k)).collect();
            ("mutate".into(), format!(r#"{{"mutations":[{}]}}"#, ops.join(",")))
        }
        "partial" => (format!("partial?model=Issue&index=teamId&value=t{}", n % 50), "{}".into()),
        "delta" => (format!("delta?lastSeq={}&limit=100", n % (ROWS - 100)), "{}".into()),
        "bootstrap" => ("bootstrap?models=Issue".into(), "{}".into()),
        "point" => (format!("partial?model=Issue&index=id&value={}", rid(0, n)), "{}".into()),
        "query" | "query0" | "query1" | "query2" => ("query".into(), match mode[5..].parse().unwrap_or(i % 3) {
            0 => format!(r#"{{"model":"Issue","filter":{{"type":"eq","field":"teamId","value":"t{}"}},"sort":[{{"field":"priority","direction":"desc"}}],"limit":20}}"#, n % 50),
            1 => format!(r#"{{"model":"Issue","filter":{{"type":"and","clauses":[{{"type":"eq","field":"status","value":"open"}},{{"type":"range","field":"priority","gte":{},"lt":{}}}]}},"limit":20}}"#, n % 1000, n % 1000 + 20),
            _ => format!(r#"{{"model":"Issue","filter":{{"type":"text","field":"title","query":"word{}"}},"limit":10}}"#, n % 97),
        }),
        _ => match i % 10 { 0 | 1 => request("commit", conn + 1000, i), 2..=7 => request("point", conn, i), _ => request("query", conn, i) },
    }
}

async fn call(s: &mut TcpStream, buf: &mut Vec<u8>, path: &str, body: &str) -> usize {
    let text = format!("POST /sync/{path} HTTP/1.1\r\nhost: x\r\nx-user: u\r\nx-groups: g0,g1,g2,g3\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}", body.len());
    s.write_all(text.as_bytes()).await.unwrap();
    buf.clear();
    loop {
        assert!(s.read_buf(buf).await.unwrap() > 0, "closed");
        let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
        let head = std::str::from_utf8(&buf[..end]).unwrap().to_ascii_lowercase();
        assert!(head.starts_with("http/1.1 200"), "{head} {}", String::from_utf8_lossy(&buf[end..]));
        let n: usize = head.split("content-length: ").nth(1).unwrap().split("\r\n").next().unwrap().parse().unwrap();
        while buf.len() < end + 4 + n {
            assert!(s.read_buf(buf).await.unwrap() > 0, "closed");
        }
        return n;
    }
}

/// Requests per second, and the median and 99th percentile of their times in us.
type Seen = (f64, u64, u64);

fn seen(mut waits: Vec<u64>, start: Instant) -> Seen {
    waits.sort();
    (waits.len() as f64 / start.elapsed().as_secs_f64(), waits[waits.len() / 2], waits[waits.len() * 99 / 100])
}

/// The requests per second, and how many each connection made.
async fn measure(port: u16, mode: &str, conns: u64, time: Duration, round: u64) -> (Seen, Vec<u64>) {
    let (mode, start) = (mode.to_string(), Instant::now());
    let gap = std::env::var("RATE").ok().map(|r| Duration::from_secs_f64(conns as f64 / r.parse::<f64>().unwrap()));
    let tasks: Vec<_> = (0..conns)
        .map(|c| {
            let mode = mode.clone();
            tokio::spawn(async move {
                let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                s.set_nodelay(true).unwrap();
                let (mut buf, mut waits, mut i) = (Vec::new(), Vec::new(), 0);
                while start.elapsed() < time {
                    let (path, body) = request(&mode, c + round * 10_000, i);
                    let mut t = Instant::now();
                    if let Some(gap) = gap {
                        let due = start + gap.mul_f64(i as f64 + c as f64 / conns as f64);
                        if t < due {
                            tokio::time::sleep_until(due.into()).await;
                            t = Instant::now();
                        } else {
                            t = due;
                        }
                    }
                    call(&mut s, &mut buf, &path, &body).await;
                    waits.push(t.elapsed().as_micros() as u64);
                    i += 1;
                }
                waits
            })
        })
        .collect();
    let (mut waits, mut counts) = (Vec::new(), Vec::new());
    for t in tasks {
        let w = t.await.unwrap();
        counts.push(w.len() as u64);
        waits.extend(w);
    }
    (seen(waits, start), counts)
}

/// Make the commits of a round that this server had no time for and the other did, so that both
/// have the same rows: a faster server must not have to read more.
async fn catch_up(port: u16, mode: &str, round: u64, mine: &[u64], other: &[u64]) {
    let tasks: Vec<_> = (0..mine.len())
        .map(|c| {
            let (mode, from, to) = (mode.to_string(), mine[c], other[c]);
            tokio::spawn(async move {
                let (mut s, mut buf) = (TcpStream::connect(("127.0.0.1", port)).await.unwrap(), Vec::new());
                for i in from..to {
                    let (path, body) = request(&mode, c as u64 + round * 10_000, i);
                    if path == "mutate" { call(&mut s, &mut buf, &path, &body).await; }
                }
            })
        })
        .collect();
    for t in tasks { t.await.unwrap(); }
}

/// Read a WebSocket and send a word for each frame of commits.
async fn listen(port: u16, client: u64, ready: mpsc::UnboundedSender<bool>) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let hello = format!("GET /sync/ws?user=u&groups=g0,g1,g2,g3&clientId=c{client} HTTP/1.1\r\nhost: x\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-version: 13\r\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n");
    s.write_all(hello.as_bytes()).await.unwrap();
    let mut buf: Vec<u8> = Vec::new();
    let end = loop {
        assert!(s.read_buf(&mut buf).await.unwrap() > 0, "closed");
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") { break end + 4 }
    };
    assert!(buf.starts_with(b"HTTP/1.1 101"));
    buf.drain(..end);
    // A frame with an empty mask. The answer says that commits arrive from now on.
    let text = br#"{"type":"hello","lastSeq":0}"#;
    s.write_all(&[&[0x81, 0x80 | text.len() as u8, 0, 0, 0, 0], &text[..]].concat()).await.unwrap();
    loop {
        while buf.len() >= 4 {
            let (from, n) = match buf[1] {
                126 => (4, u16::from_be_bytes([buf[2], buf[3]]) as usize),
                127 if buf.len() < 10 => break,
                127 => (10, u64::from_be_bytes(buf[2..10].try_into().unwrap()) as usize),
                n => (2, n as usize),
            };
            if buf.len() < from + n { break }
            let body = &buf[from..from + n];
            let commits = body.windows(9).any(|w| w == b"\"events\":") && !body.windows(11).any(|w| w == b"\"events\":[]");
            if (commits || body.windows(11).any(|w| w == b"\"hello_ack\"")) && ready.send(commits).is_err() { return }
            buf.drain(..from + n);
        }
        if s.read_buf(&mut buf).await.unwrap_or(0) == 0 { return }
    }
}

/// Commits one after the other, each until all of the WebSockets have it.
async fn watch(port: u16, conns: u64, time: Duration, round: u64) -> (Seen, Vec<u64>) {
    let (send, mut news) = mpsc::unbounded_channel();
    let tasks: Vec<_> = (0..conns).map(|c| tokio::spawn(listen(port, c, send.clone()))).collect();
    let mut left = conns;
    while left > 0 {
        if !news.recv().await.unwrap() { left -= 1 }
    }
    let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    s.set_nodelay(true).unwrap();
    let (mut buf, mut waits, start) = (Vec::new(), Vec::new(), Instant::now());
    while start.elapsed() < time {
        let (path, body) = request("commit", 900_000 + round, waits.len() as u64);
        let t = Instant::now();
        call(&mut s, &mut buf, &path, &body).await;
        for _ in 0..conns { assert!(news.recv().await.unwrap()) }
        waits.push(t.elapsed().as_micros() as u64);
    }
    let out = (seen(waits, start), Vec::new());
    for t in &tasks { t.abort() }
    for t in tasks { let _ = t.await; }
    out
}

fn start(exe: &str, dir: &Path, name: &str, more: &[&str]) -> (Child, u16) {
    let mut child = Command::new(exe)
        .args(["--dev-auth", "--schema"]).arg(dir.join("schema.json")).arg("--data-dir").arg(dir.join(name)).args(more)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
    (child, line.trim().rsplit(':').next().unwrap().parse().unwrap())
}

async fn fill(port: u16, rows: u64) {
    let (mut s, mut buf) = (TcpStream::connect(("127.0.0.1", port)).await.unwrap(), Vec::new());
    for from in (0..rows).step_by(1000) {
        let ops: Vec<String> = (from..from + 1000).map(|n| put(&format!("r{n}"), &rid(0, n), n)).collect();
        call(&mut s, &mut buf, "mutate", &format!(r#"{{"mutations":[{}]}}"#, ops.join(","))).await;
    }
    admin(port, "settle").await;
}

/// Have a server do its jobs, so that these are not part of what is measured.
async fn admin(port: u16, what: &str) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    s.write_all(format!("POST /_admin/{what} HTTP/1.1\r\nhost: x\r\ncontent-length: 0\r\n\r\n").as_bytes()).await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(20), s.read(&mut [0; 1024])).await;
}

/// Bring a server to the same state as the other: how many rows are still in memory after `fill` is
/// a matter of time, and reads cost more with them. Then write `tail` rows again, which stay there.
async fn even(port: u16, tail: u64, stamp: usize) {
    // Twice: one that finds a flush under way ends with that, and leaves the rows that came since.
    admin(port, "flush").await;
    admin(port, "flush").await;
    admin(port, "settle").await;
    if tail == 0 { return }
    let ops: Vec<String> = (0..tail).map(|n| put(&format!("even{stamp}-{n}"), &rid(0, n * 7), n * 7)).collect();
    let (mut s, mut buf) = (TcpStream::connect(("127.0.0.1", port)).await.unwrap(), Vec::new());
    call(&mut s, &mut buf, "mutate", &format!(r#"{{"mutations":[{}]}}"#, ops.join(","))).await;
}

fn stop((mut child, _): (Child, u16)) {
    let _ = child.kill();
    let _ = child.wait();
}

/// CPU time of a process in ms, by the scheduler's clock: ticks are too coarse for short rounds.
fn cpu(pid: u32) -> f64 {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else { return 0.0 };
    let ns = |t: std::fs::DirEntry| std::fs::read_to_string(t.path().join("schedstat")).ok()?.split(' ').next()?.parse::<f64>().ok();
    tasks.flatten().filter_map(ns).sum::<f64>() / 1e6
}

/// The middle of `v`, and its range without the outer eighths.
fn middle(mut v: Vec<f64>) -> (f64, f64, f64) {
    v.sort_by(f64::total_cmp);
    (v[v.len() / 2], v[v.len() / 8], v[v.len() - 1 - v.len() / 8])
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let time = Duration::from_secs_f64(args.get(3).map_or(1.0, |s| s.parse().unwrap()));
    let conns = args.get(4).map_or(64, |s| s.parse().unwrap());
    let modes: Vec<&str> = if args.len() > 5 { args[5..].iter().map(|s| &**s).collect() } else { vec!["commit", "commit100", "point", "query", "mixed", "partial", "delta", "bootstrap", "watch"] };
    let rounds: u64 = std::env::var("ROUNDS").map_or(11, |n| n.parse().unwrap());
    let dir = std::env::temp_dir().join(format!("sb-load-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("schema.json"), SCHEMA).unwrap();
    let exes = [("rust", &args[2]), ("blood", &args[1])];
    let mut servers = Vec::new();
    if modes.iter().any(|m| !RESTARTS.contains(m)) {
        for (name, exe) in exes {
            servers.push(start(exe, &dir, name, &[]));
            fill(servers.last().unwrap().1, ROWS).await;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    println!("| load, {conns} connections | rust /s | p50 us | p99 us | CPU us | blood /s | p50 us | p99 us | CPU us | time | p99 | CPU |");
    println!("|---|---|---|---|---|---|---|---|---|---|---|---|");
    // Rows that the reads find in memory, not in a segment.
    let tail = std::env::var("TAIL").map_or(0, |n| n.parse().unwrap());
    for (stamp, mode) in modes.into_iter().enumerate() {
        let restart = RESTARTS.contains(&mode);
        let more: &[&str] = if mode == "recover" { &["--flush-rows", "1000000"] } else { &[] };
        if restart {
            for (name, exe) in exes {
                let s = start(exe, &dir, &format!("{name}-{mode}"), more);
                fill(s.1, if mode == "recover" { ROWS } else { 5 * ROWS }).await;
                // Otherwise it is a matter of time how many rows are left to replay.
                if mode != "recover" { even(s.1, if mode == "open" { 0 } else { 4000 }, stamp).await }
                stop(s);
            }
        }
        if !restart { for s in &servers { even(s.1, tail, stamp).await } }
        // Of each round: the rate, both times and the CPU time per request.
        let mut all: [Vec<[f64; 4]>; 2] = [vec![], vec![]];
        for round in 0..rounds {
            let mut counts = [vec![], vec![]];
            for k in 0..2 {
                let i = (k + round as usize) % 2;
                let (seen, ms) = if restart {
                    let t = Instant::now();
                    let s = start(exes[i].1, &dir, &format!("{}-{mode}", exes[i].0), more);
                    let mut c = TcpStream::connect(("127.0.0.1", s.1)).await.unwrap();
                    call(&mut c, &mut Vec::new(), &format!("partial?model=Issue&index=id&value={}", rid(0, 7)), "{}").await;
                    let us = t.elapsed().as_micros() as u64;
                    let ms = cpu(s.0.id());
                    stop(s);
                    ((1e6 / us as f64, us, us), ms)
                } else {
                    let (child, port) = &servers[i];
                    let (before, t) = (cpu(child.id()), Instant::now());
                    let (seen, n) = if mode == "watch" { watch(*port, conns, time, round).await } else { measure(*port, mode, conns, time, round).await };
                    counts[i] = n;
                    let n = seen.0 * t.elapsed().as_secs_f64();
                    (seen, (cpu(child.id()) - before) / n)
                };
                all[i].push([seen.0, seen.1 as f64, seen.2 as f64, ms * 1000.0]);
            }
            if mode.starts_with("commit") || mode == "mixed" {
                for i in 0..2 { catch_up(servers[i].1, mode, round, &counts[i], &counts[1 - i]).await }
            }
        }
        let col = |i: usize, k: usize| middle(all[i].iter().map(|r| r[k]).collect()).0;
        let ratio = |k: usize| {
            let (m, lo, hi) = middle((0..rounds as usize).map(|r| if k == 0 { all[0][r][0] / all[1][r][0] } else { all[1][r][k] / all[0][r][k].max(1.0) }).collect());
            format!("{m:.2} ({lo:.2} to {hi:.2})")
        };
        println!("| {mode} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {} | {} | {} |",
            col(0, 0), col(0, 1), col(0, 2), col(0, 3), col(1, 0), col(1, 1), col(1, 2), col(1, 3), ratio(0), ratio(2), ratio(3));
    }
    for s in servers { stop(s) }
    let _ = std::fs::remove_dir_all(dir);
}
