//! The server as a process: what it does when it runs out of something.

use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, Command, Stdio};

use common::{request, TempDir};
use tokio::net::TcpStream;

mod common;

/// The server, started by a shell after `first`, and the address it names.
fn start(dir: &TempDir, first: &str) -> (Child, String) {
    std::fs::create_dir_all(&dir.0).unwrap();
    std::fs::write(dir.0.join("schema.json"), r#"{"models":{}}"#).unwrap();
    let mut server = Command::new("sh")
        .args(["-c", &format!(r#"{first}; exec "$@""#), "sh"])
        .arg(env!("CARGO_BIN_EXE_syncbase-server"))
        .args(["--dev-auth", "--schema"])
        .arg(dir.0.join("schema.json"))
        .arg("--data-dir")
        .arg(&dir.0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(server.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let addr = line.trim().strip_prefix("listening http://").unwrap();
    (server, addr.to_string())
}

#[test]
fn a_server_stopped_as_soon_as_it_listens_stops_in_order() {
    let dir = TempDir::new("term");
    for _ in 0..10 {
        let (mut server, _) = start(&dir, ":");
        let pid = server.id().to_string();
        assert!(Command::new("kill").arg(pid).status().unwrap().success());
        assert_eq!(server.wait().unwrap().code(), Some(0));
    }
}

#[tokio::test]
async fn a_server_without_a_free_file_goes_on_once_connections_close() {
    let dir = TempDir::new("files");
    let (mut server, addr) = start(&dir, "ulimit -n 40");
    let mut many = Vec::new();
    for _ in 0..60 {
        many.push(TcpStream::connect(&addr).await.unwrap());
    }
    // One of the first is served, and all are once the others are gone.
    let (status, _) = request(&mut many[0], "GET", "/health", &[], b"").await;
    assert_eq!(status, 200);
    drop(many);
    let mut conn = TcpStream::connect(&addr).await.unwrap();
    let (status, _) = request(&mut conn, "GET", "/health", &[], b"").await;
    assert_eq!(status, 200);
    server.kill().unwrap();
    server.wait().unwrap();
}

/// The head of the answer to `GET path` with these header lines.
fn head_of(addr: &str, path: &str, headers: &str) -> String {
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    write!(s, "GET {path} HTTP/1.1\r\nhost: x\r\n{headers}\r\n").unwrap();
    let mut head = String::new();
    let mut lines = BufReader::new(s);
    while !head.ends_with("\r\n\r\n") {
        assert!(lines.read_line(&mut head).unwrap() > 0, "{head}");
    }
    head
}

#[test]
fn a_handshake_of_another_version_is_told_the_version_there_is() {
    let dir = TempDir::new("version");
    let (mut server, addr) = start(&dir, ":");
    let upgrade = "connection: upgrade\r\nupgrade: websocket\r\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
    for version in [
        "sec-websocket-version: 8\r\n",
        "sec-websocket-version: 14\r\n",
        "",
    ] {
        let head = head_of(&addr, "/sync/ws?user=u", &format!("{upgrade}{version}"));
        assert!(head.starts_with("HTTP/1.1 426 "), "{head}");
        assert!(head.contains("\r\nsec-websocket-version: 13\r\n"), "{head}");
    }
    let head = head_of(
        &addr,
        "/sync/ws?user=u",
        &format!("{upgrade}sec-websocket-version: 13\r\n"),
    );
    assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
    server.kill().unwrap();
    server.wait().unwrap();
}

#[tokio::test]
async fn a_client_is_not_told_the_files_of_an_error() {
    let dir = TempDir::new("texts");
    std::fs::create_dir_all(&dir.0).unwrap();
    // No directory for the workspace: its place is taken.
    std::fs::write(dir.0.join("ws-default"), "").unwrap();
    let (mut server, addr) = start(&dir, ":");
    let mut conn = TcpStream::connect(&addr).await.unwrap();
    for _ in 0..3 {
        let (status, body) = request(&mut conn, "GET", "/sync/bootstrap?user=u", &[], b"").await;
        assert_eq!(status, 500);
        assert_eq!(body, br#"{"error":"storage error"}"#);
    }
    server.kill().unwrap();
    server.wait().unwrap();
    let mut log = String::new();
    server
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut log)
        .unwrap();
    assert_eq!(log.lines().count(), 1, "{log}");
    assert!(log.contains("ws-default"), "{log}");
}
