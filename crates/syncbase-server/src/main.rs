//! `syncbase-server --schema <schema.json | syncbase.lock.json> (--jwt-secret <s> | --dev-auth)
//!                 [--data-dir .syncbase-data] [--host 127.0.0.1] [--port 0]
//!                 [--wal-fsync true | --no-fsync] [--cache-mb 256] [--flush-rows 8192]
//!                 [--compact-l0 4] [--job-step-us 500] [--max-group-mutations 20000]
//!                 [--delta-retain 50000] [--rate-limit-per-sec 0] [--threads N]`
//!
//! Prints `listening <url>` once it serves. Reads driver commands on stdin,
//! one per line (`flush`, `settle`, `describe`), and answers each with one
//! line `<command> <text>`, as `benchmarks/compare/src/syncbase-server.ts`
//! does; with `--dev-auth` also over HTTP (`/_admin/<command>`). Every flag also reads `SYNCBASE_<FLAG>` (`SYNCBASE_JWT_SECRET`,
//! `SYNCBASE_DEV_AUTH=1`).
//!
//! `--wal-fsync false` (or `--no-fsync`) answers a commit once its WAL record
//! is written to the OS, without `fdatasync`: like Postgres with
//! `synchronous_commit=off`, a crash of the machine may lose the last commits
//! it answered. The default makes every answered commit durable.
//!
//! `--rate-limit-per-sec <n>` refuses the mutations of a user beyond `n` per
//! second in a workspace, with `rate limit exceeded` (0, the default: no limit).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use syncbase_core::SchemaDescriptor;
use syncbase_server::{start, Auth, Options, Server};
use tokio::io::{AsyncBufReadExt, BufReader};

// The engine allocates per row it indexes; glibc's malloc cost a fifth of a commit.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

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

/// A flag without a value (`--dev-auth`), or `SYNCBASE_<FLAG>=1|true`.
fn flag(name: &str) -> bool {
    std::env::args().any(|a| a == format!("--{name}"))
        || std::env::var(format!(
            "SYNCBASE_{}",
            name.replace('-', "_").to_uppercase()
        ))
        .is_ok_and(|v| v == "1" || v == "true")
}

fn usage(msg: &str) -> ! {
    eprintln!("syncbase-server: {msg}");
    std::process::exit(2);
}

fn main() {
    let data_dir = PathBuf::from(arg("data-dir").unwrap_or_else(|| ".syncbase-data".into()));
    let Some(path) = arg("schema") else {
        usage("--schema <schema.json | syncbase.lock.json> is required")
    };
    let text = std::fs::read(&path).unwrap_or_else(|e| usage(&format!("--schema {path}: {e}")));
    let loaded = syncbase_server::schema::load(&text)
        .unwrap_or_else(|e| usage(&format!("--schema {path}: {e}")));
    let auth = match (arg("jwt-secret").filter(|s| !s.is_empty()), flag("dev-auth")) {
        (Some(_), true) => usage("--dev-auth and a JWT secret exclude each other"),
        (Some(secret), false) => Auth::Jwt { secret },
        (None, true) => Auth::Dev,
        (None, false) => usage(
            "no authentication: pass --jwt-secret (or SYNCBASE_JWT_SECRET), or --dev-auth for local development",
        ),
    };
    let wal_fsync = !flag("no-fsync")
        && arg("wal-fsync").is_none_or(|v| !matches!(v.as_str(), "false" | "0" | "off"));
    let defaults = Options::default();
    let opts = Options {
        cache_bytes: num("cache-mb", defaults.cache_bytes >> 20) << 20,
        flush_rows: num("flush-rows", defaults.flush_rows),
        compact_l0: num("compact-l0", defaults.compact_l0),
        job_step: Duration::from_micros(num("job-step-us", defaults.job_step.as_micros() as u64)),
        max_group_mutations: num("max-group-mutations", defaults.max_group_mutations),
        wal_fsync,
        delta_retain: num("delta-retain", defaults.delta_retain),
        rate_limit_per_sec: num("rate-limit-per-sec", defaults.rate_limit_per_sec),
        auth,
        schema_version: loaded.schema_version,
        min_client_version: loaded.min_client_version,
    };
    let schema: SchemaDescriptor = loaded.descriptor;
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
    // Before it says so: who hears that it serves may stop it at once.
    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM");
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
