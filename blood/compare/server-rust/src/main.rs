use std::{env, fs, path::Path, time::Instant};
use syncbase_core::{
    decode_wire, encode_wire, CommittedEvent, FsObjectStore, FsWalStore, ObjectStore, WalStore,
};
use syncbase_server::{
    auth, http, value,
    wal::{EventGroups, ServerWal},
    Options, Server,
};

fn run(
    op: &str,
    root: &Path,
    text: &str,
    count: usize,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let data = text.as_bytes();
    match op {
        "verify" => Ok(if auth::verify_token(text, "key", 42.).is_some() {
            vec![49]
        } else {
            vec![48]
        }),
        "unwire" => Ok(value::to_json(&decode_wire(&fs::read(root)?)?)),
        "json" | "bin" | "wire" => {
            let bytes = if op == "wire" {
                fs::read(root)?
            } else {
                data.to_vec()
            };
            let mut result = Vec::new();
            let start = Instant::now();
            for _ in 0..count {
                let v = if op == "wire" {
                    decode_wire(&bytes)?
                } else {
                    value::parse_json(&bytes)?
                };
                result = if op == "json" {
                    value::to_json(&v)
                } else {
                    encode_wire(&v)
                };
            }
            if count > 1 {
                eprintln!("{}", start.elapsed().as_nanos());
            }
            Ok(result)
        }
        "put" | "get" => {
            let store = FsObjectStore::open(root)?;
            if op == "put" {
                store.put(text, data.to_vec())?;
            }
            Ok(store.get(text)?)
        }
        "append" | "read" | "sync" | "jsonl" | "lines" => {
            let log = ServerWal::open(root, op == "sync")?;
            let lines = FsWalStore::open(root)?;
            if op == "read" || op == "lines" {
                let events = if op == "read" {
                    log.read_from(0)?
                } else {
                    lines.read_from(0)?
                };
                return Ok(serde_json::to_vec(&events)?);
            }
            let mut event: CommittedEvent = serde_json::from_str(text)?;
            let start = Instant::now();
            for _ in 0..count {
                if op == "jsonl" {
                    lines.append(std::slice::from_ref(&event))?;
                } else {
                    log.stage_groups([(
                        event.seq,
                        EventGroups {
                            after: vec!["g".into()],
                            removed: vec![],
                        },
                    )]);
                    log.append(std::slice::from_ref(&event))?;
                    log.sync()?;
                }
                event.seq += 1;
            }
            if count > 1 {
                eprintln!("{}", start.elapsed().as_nanos());
            }
            Ok(vec![])
        }
        _ => Err("unknown operation".into()),
    }
}

fn main() {
    let args: Vec<_> = env::args().collect();
    let root = Path::new(&args[2]);
    if args[1] == "serve" {
        let server = Server::new(root.into(), Default::default(), Options::default());
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let (_, task) = http::start(server, "127.0.0.1:19452".parse().unwrap())
                .await
                .unwrap();
            task.await.unwrap().unwrap();
        });
        return;
    }
    use std::io::Write;
    match run(&args[1], root, &args[3], args[4].parse().unwrap()) {
        Ok(out) => std::io::stdout().write_all(&out).unwrap(),
        Err(_) => std::process::exit(1),
    }
}
