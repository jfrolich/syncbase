use std::{env, fs, path::Path, time::Instant};
use syncbase_core::{
    decode_wire, encode_wire, CommittedEvent, FsObjectStore, FsWalStore, ObjectStore, WalStore,
};
use syncbase_server::{
    auth, http, value,
    wal::{Audience, EventGroups, Route, ServerWal},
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
        "check" => {
            let q: serde_json::Value = serde_json::from_str(text)?;
            let part = |k: &str| q[k].as_str().unwrap_or_default();
            let user = auth::verify_token(part("token"), part("secret"), q["now"].as_f64().unwrap());
            Ok(serde_json::to_vec(&user.map(|u| {
                serde_json::json!({"userId": u.user_id, "workspaceId": u.workspace_id, "syncGroups": u.sync_groups})
            }))?)
        }
        "schema" => {
            let x = syncbase_server::schema::load(data)?;
            Ok(serde_json::to_vec(&serde_json::json!({"descriptor": x.descriptor,
                "schemaVersion": x.schema_version, "minClientVersion": x.min_client_version}))?)
        }
        "log" => log_session(ServerWal::open(root, text == "sync")?),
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
                            routes: vec![],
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

/// Whom an event is for, as `{ after, routes: [{ model, id, before, after, full }] }`.
fn groups_json(g: EventGroups) -> serde_json::Value {
    use serde_json::json;
    let audience = |a: &Audience| json!({"groups": a.groups, "hashes": a.hashes});
    let routes: Vec<_> = g.routes.iter().map(|r| {
        json!({"model": r.key.model, "id": r.key.id, "before": r.before.as_ref().map(audience), "after": audience(&r.after), "full": r.full})
    }).collect();
    json!({"after": g.after, "routes": routes})
}

fn groups_of(v: &serde_json::Value) -> EventGroups {
    use serde_json::{from_value, Value};
    let audience = |a: &Value| Audience {
        groups: from_value(a["groups"].clone()).unwrap(),
        hashes: from_value(a["hashes"].clone()).unwrap(),
    };
    let routes = v["routes"].as_array().unwrap().iter().map(|r| Route {
        key: from_value(serde_json::json!({"model": r["model"], "id": r["id"]})).unwrap(),
        before: r["before"].is_object().then(|| audience(&r["before"])),
        after: audience(&r["after"]),
        full: from_value(r["full"].clone()).unwrap(),
    }).collect();
    EventGroups { after: from_value(v["after"].clone()).unwrap(), routes }
}

/// Answers one JSON request per line over one open log.
fn log_session(log: ServerWal) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    use serde_json::{from_value, json, Value};
    let step = |q: Value| -> syncbase_core::Result<Value> {
        match q["op"].as_str().unwrap() {
            "stage" => {
                log.stage_groups([(q["seq"].as_u64().unwrap(), groups_of(&q["groups"]))]);
            }
            "append" => log.append(&from_value::<Vec<CommittedEvent>>(q["events"].clone()).unwrap())?,
            "sync" => log.sync()?,
            _ => {
                let all = log.read_history(q["seq"].as_u64().unwrap())?;
                return Ok(all
                    .into_iter()
                    .map(|(event, g)| match g {
                        Some(g) => json!({"event": event, "groups": groups_json(g)}),
                        None => json!({ "event": event }),
                    })
                    .collect());
            }
        }
        Ok(Value::Null)
    };
    for line in std::io::stdin().lines() {
        match step(serde_json::from_str(&line?)?) {
            Ok(v) => println!("{}", json!({ "ok": v })),
            Err(e) => println!("{}", json!({"error": e.to_string()})),
        }
    }
    Ok(vec![])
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
