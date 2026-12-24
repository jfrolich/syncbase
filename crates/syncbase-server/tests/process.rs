//! The server as a process: what it does when it runs out of something.

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

use common::{request, TempDir};
use tokio::net::TcpStream;

mod common;

#[tokio::test]
async fn a_server_without_a_free_file_goes_on_once_connections_close() {
    let dir = TempDir::new("files");
    std::fs::create_dir_all(&dir.0).unwrap();
    std::fs::write(dir.0.join("schema.json"), r#"{"models":{}}"#).unwrap();
    let mut server = Command::new("sh")
        .args(["-c", r#"ulimit -n 40; exec "$@""#, "sh"])
        .arg(env!("CARGO_BIN_EXE_syncbase-server"))
        .args(["--dev-auth", "--schema"])
        .arg(dir.0.join("schema.json"))
        .arg("--data-dir")
        .arg(&dir.0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(server.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let addr = line.trim().strip_prefix("listening http://").unwrap();
    let mut many = Vec::new();
    for _ in 0..60 {
        many.push(TcpStream::connect(addr).await.unwrap());
    }
    // One of the first is served, and all are once the others are gone.
    let (status, _) = request(&mut many[0], "GET", "/health", &[], b"").await;
    assert_eq!(status, 200);
    drop(many);
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let (status, _) = request(&mut conn, "GET", "/health", &[], b"").await;
    assert_eq!(status, 200);
    server.kill().unwrap();
    server.wait().unwrap();
}
