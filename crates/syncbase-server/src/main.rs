//! `syncbase-server --data-dir <dir> --schema <schema.json> [--host 127.0.0.1] [--port 0]
//!                 [--cache-mb 256] [--flush-rows 8192] [--compact-l0 4] [--threads N]`
//!
//! Prints `listening <url>` once it serves. Reads driver commands on stdin,
//! one per line (`flush`, `settle`, `describe`), and answers each with one
//! line `<command> <text>`, as `benchmarks/compare/src/syncbase-server.ts`
//! does. Every flag also reads `SYNCBASE_<FLAG>` (`SYNCBASE_CACHE_MB`).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use syncbase_core::SchemaDescriptor;
use syncbase_server::{start, Options, Server};
use tokio::io::{AsyncBufReadExt, BufReader};

fn arg(name: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    let flag = format!("--{name}");
    if let Some(i) = args.iter().position(|a| *a == flag) {
        return args.get(i + 1).cloned();
    }
    std::env::var(format!(
        "SYNCBASE_{}",
        name.replace('-', "_").to_uppercase()
    ))
    .ok()
}

fn num<T: std::str::FromStr>(name: &str, default: T) -> T {
    arg(name).and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn main() {
    let data_dir = PathBuf::from(arg("data-dir").unwrap_or_else(|| ".syncbase-data".into()));
    let schema: SchemaDescriptor = match arg("schema") {
        Some(path) => {
            let text = std::fs::read(&path).unwrap_or_else(|e| panic!("--schema {path}: {e}"));
            serde_json::from_slice(&text).unwrap_or_else(|e| panic!("--schema {path}: {e}"))
        }
        None => panic!("--schema <schema.json> is required"),
    };
    let defaults = Options::default();
    let opts = Options {
        cache_bytes: num("cache-mb", defaults.cache_bytes >> 20) << 20,
        flush_rows: num("flush-rows", defaults.flush_rows),
        compact_l0: num("compact-l0", defaults.compact_l0),
        job_step: Duration::from_micros(num("job-step-us", defaults.job_step.as_micros() as u64)),
        max_group_mutations: num("max-group-mutations", defaults.max_group_mutations),
    };
    let host = arg("host").unwrap_or_else(|| "127.0.0.1".into());
    let port: u16 = num("port", 0);
    let mut rt = tokio::runtime::Builder::new_multi_thread();
    if let Some(n) = arg("threads").and_then(|t| t.parse().ok()) {
        rt.worker_threads(n);
    }
    let rt = rt.enable_all().build().expect("tokio runtime");
    rt.block_on(run(
        data_dir,
        schema,
        opts,
        format!("{host}:{port}").parse().expect("--host/--port"),
    ));
}

async fn run(data_dir: PathBuf, schema: SchemaDescriptor, opts: Options, addr: SocketAddr) {
    let server = Server::new(data_dir, schema, opts);
    let (local, serving) = start(server.clone(), addr).await.expect("bind");
    println!("listening http://{local}");

    let commands = {
        let server = server.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(tokio::io::stdin()).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let name = line.trim().to_string();
                if name.is_empty() {
                    continue;
                }
                let s: Arc<Server> = server.clone();
                let n = name.clone();
                let text = tokio::task::spawn_blocking(move || s.command(&n, None))
                    .await
                    .unwrap_or_else(|e| format!("error: {e}"));
                println!("{name} {text}");
            }
        })
    };

    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
        r = serving => { if let Ok(Err(e)) = r { eprintln!("serve: {e}"); } }
    }
    commands.abort();
    tokio::task::spawn_blocking(move || server.close())
        .await
        .ok();
    // The stdin reader blocks a runtime thread that a runtime shutdown would wait for.
    std::process::exit(0);
}
