//! Helpers of the integration tests.
#![allow(dead_code)]

use std::path::PathBuf;

use syncbase_core::SchemaDescriptor;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SCHEMA: &str = r#"{"models":{"Issue":{"name":"Issue","fields":[
  {"name":"title","fieldType":"string","fullText":true},
  {"name":"teamId","fieldType":"string","indexed":true},
  {"name":"status","fieldType":"string","indexed":true},
  {"name":"priority","fieldType":"number","indexed":true},
  {"name":"body","fieldType":"crdt","crdtCodec":"yrs"}
],"indexes":[{"name":"team_status","fields":["teamId","status"]}]}}}"#;

pub fn schema() -> SchemaDescriptor {
    serde_json::from_str(SCHEMA).unwrap()
}

/// A row ID from a short name (up to 16 bytes): the name in hex, so IDs sort as names do.
pub fn rid(name: &str) -> String {
    let mut hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    assert!(hex.len() <= 32, "{name}");
    hex.extend(std::iter::repeat_n('0', 32 - hex.len()));
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..])
}

/// The name a `rid` was made from.
pub fn name_of(id: &str) -> String {
    let hex = id.replace('-', "");
    let bytes = (0..16).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap());
    String::from_utf8(bytes.filter(|b| *b != 0).collect()).unwrap()
}

/// `op`, written with names, with the row IDs they stand for.
pub fn with_rids(op: &mut serde_json::Value) {
    match op {
        serde_json::Value::Object(o) => {
            if o.contains_key("op") {
                if let Some(serde_json::Value::String(id)) = o.get_mut("id") {
                    *id = rid(id);
                }
            }
            o.values_mut().for_each(with_rids);
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(with_rids),
        _ => {}
    }
}

pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        let p = std::env::temp_dir().join(format!("sb-server-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One HTTP/1.1 request on a keep-alive connection; the status and body.
pub async fn request(
    conn: &mut TcpStream,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, Vec<u8>) {
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\n",
        body.len()
    );
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    conn.write_all(head.as_bytes()).await.unwrap();
    conn.write_all(body).await.unwrap();
    let mut buf = Vec::new();
    let mut chunk = [0u8; 65536];
    loop {
        let n = conn.read(&mut chunk).await.unwrap();
        assert!(n > 0, "connection closed");
        buf.extend_from_slice(&chunk[..n]);
        let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8_lossy(&buf[..end]).to_lowercase();
        let len: usize = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length: "))
            .map_or(0, |l| l.trim().parse().unwrap());
        if buf.len() >= end + 4 + len {
            let status = head[9..12].parse().unwrap();
            return (status, buf[end + 4..end + 4 + len].to_vec());
        }
    }
}
