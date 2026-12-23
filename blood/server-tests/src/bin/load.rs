//! `load BLOOD_SERVER RUST_SERVER [seconds] [connections] [mode...]`: commits, point reads,
//! queries and a mix of them per second, over keep-alive connections to each server in turn.

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SCHEMA: &str = r#"{"models":{"Issue":{"name":"Issue","fields":[
  {"name":"teamId","fieldType":"string","indexed":true},{"name":"status","fieldType":"string","indexed":true},
  {"name":"priority","fieldType":"number","indexed":true},{"name":"title","fieldType":"string","fullText":true}]}}}"#;
const ROWS: u64 = 20_000;

fn put(key: &str, n: u64) -> String {
    format!(
        r#"{{"clientEventId":"{key}","op":{{"op":"put","model":"Issue","id":"{key}","syncGroups":["g{}"],"fields":{{"teamId":"t{}","status":"{}","priority":{},"title":"word{} common text of issue {n}"}}}}}}"#,
        n % 4, n % 50, ["open", "done", "later"][n as usize % 3], n % 1000, n % 97
    )
}

/// One request of the kind: its path and body.
fn request(mode: &str, conn: u64, i: u64) -> (String, String) {
    let n = (conn * 7919 + i * 104_729) % ROWS;
    match mode {
        "commit" => ("mutate".into(), format!(r#"{{"mutations":[{}]}}"#, put(&format!("c{conn}-{i}"), n))),
        "point" => (format!("partial?model=Issue&index=id&value=r{n}"), "{}".into()),
        "query" => ("query".into(), match i % 3 {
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

async fn measure(port: u16, mode: &str, conns: u64, time: Duration, round: u64) -> (f64, u64, u64) {
    let done = Arc::new(AtomicU64::new(0));
    let (mode, start) = (mode.to_string(), Instant::now());
    let tasks: Vec<_> = (0..conns)
        .map(|c| {
            let (mode, done) = (mode.clone(), done.clone());
            tokio::spawn(async move {
                let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                s.set_nodelay(true).unwrap();
                let (mut buf, mut waits, mut i) = (Vec::new(), Vec::new(), 0);
                while start.elapsed() < time {
                    let (path, body) = request(&mode, c + round * 10_000, i);
                    let t = Instant::now();
                    call(&mut s, &mut buf, &path, &body).await;
                    waits.push(t.elapsed().as_micros() as u64);
                    done.fetch_add(1, Ordering::Relaxed);
                    i += 1;
                }
                waits
            })
        })
        .collect();
    let mut waits = Vec::new();
    for t in tasks {
        waits.extend(t.await.unwrap());
    }
    waits.sort();
    (done.load(Ordering::Relaxed) as f64 / start.elapsed().as_secs_f64(), waits[waits.len() / 2], waits[waits.len() * 99 / 100])
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let time = Duration::from_secs_f64(args.get(3).map_or(3.0, |s| s.parse().unwrap()));
    let conns = args.get(4).map_or(64, |s| s.parse().unwrap());
    let modes: Vec<&str> = if args.len() > 5 { args[5..].iter().map(|s| &**s).collect() } else { vec!["commit", "point", "query", "mixed"] };
    let dir = std::env::temp_dir().join(format!("sb-load-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("schema.json"), SCHEMA).unwrap();
    let mut servers = Vec::new();
    for (name, exe) in [("rust", &args[2]), ("blood", &args[1])] {
        let mut child = Command::new(exe)
            .args(["--dev-auth", "--schema"]).arg(dir.join("schema.json")).arg("--data-dir").arg(dir.join(name))
            .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let port: u16 = line.trim().rsplit(':').next().unwrap().parse().unwrap();
        let (mut s, mut buf) = (TcpStream::connect(("127.0.0.1", port)).await.unwrap(), Vec::new());
        for from in (0..ROWS).step_by(1000) {
            let ops: Vec<String> = (from..from + 1000).map(|n| put(&format!("r{n}"), n)).collect();
            call(&mut s, &mut buf, "mutate", &format!(r#"{{"mutations":[{}]}}"#, ops.join(","))).await;
        }
        servers.push((name, child, port));
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    for mode in modes {
        let mut all = [Vec::new(), Vec::new()];
        for round in 0..3 {
            for (i, (_, _, port)) in servers.iter().enumerate() {
                all[i].push(measure(*port, mode, conns, time, round).await);
            }
        }
        for a in &mut all {
            a.sort_by(|x, y| x.0.total_cmp(&y.0));
        }
        let [r, b] = [all[0][1], all[1][1]];
        println!("{mode:7} rust {:7.0}/s p50 {:6} us p99 {:6} us | blood {:7.0}/s p50 {:6} us p99 {:6} us | time {:.2}x", r.0, r.1, r.2, b.0, b.1, b.2, r.0 / b.0);
    }
    for (_, mut child, _) in servers {
        let _ = child.kill();
        let _ = child.wait();
    }
    let _ = std::fs::remove_dir_all(dir);
}
