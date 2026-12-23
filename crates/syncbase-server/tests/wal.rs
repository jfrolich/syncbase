//! The WAL format: binary records, JSON records of WALs written before them,
//! torn tails and corrupt records.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use common::TempDir;
use syncbase_core::{CommittedEvent, MutationOp, Value, WalStore};
use syncbase_server::wal::{Audience, EventGroups, Route, ServerWal, EVENTS_MAGIC};

mod common;

fn wal_files(root: &Path) -> Vec<PathBuf> {
    let mut files: Vec<_> = std::fs::read_dir(root.join("wal"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    files.sort();
    files
}

/// One event of every op kind, with every optional part set somewhere.
fn every_kind() -> Vec<CommittedEvent> {
    let fields: BTreeMap<String, Value> = [
        ("s", Value::String("tëxt \u{1}".into())),
        ("i", Value::I64(-1 << 60)),
        ("f", Value::F64(2.5)),
        ("b", Value::Bool(true)),
        ("n", Value::Null),
        ("y", Value::Bytes(vec![0, 255, 7])),
        ("j", Value::Json(r#"{"a":[1]}"#.into())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    let g = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let ops = vec![
        MutationOp::Put {
            model: "M".into(),
            id: "1".into(),
            fields: fields.clone(),
            sync_groups: g(&["a", "b"]),
        },
        MutationOp::Patch {
            model: "M".into(),
            id: "1".into(),
            fields,
            sync_groups: None,
        },
        MutationOp::Delete {
            model: "M".into(),
            id: "2".into(),
            sync_groups: Some(vec![]),
        },
        MutationOp::CrdtUpdate {
            model: "M".into(),
            id: "1".into(),
            field: "doc".into(),
            update: vec![1, 2, 3],
            sync_groups: Some(g(&["a"])),
        },
        MutationOp::CrdtCheckpoint {
            model: "M".into(),
            id: "1".into(),
            field: "doc".into(),
            checkpoint: vec![9; 300],
            covered_seq: u64::MAX,
            sync_groups: None,
        },
        MutationOp::Command {
            name: "bump".into(),
            model: "M".into(),
            id: "1".into(),
            payload: Value::I64(3),
            sync_groups: None,
        },
        MutationOp::Batch {
            model: "M".into(),
            id: "1".into(),
            ops: vec![MutationOp::Delete {
                model: "N".into(),
                id: "x".into(),
                sync_groups: None,
            }],
            sync_groups: Some(g(&["a"])),
        },
    ];
    ops.into_iter()
        .enumerate()
        .map(|(i, op)| {
            let mut ev =
                CommittedEvent::new(i as u64 + 1, (i % 2 == 0).then(|| format!("c{i}")), op);
            if i == 1 {
                ev.coalesced_client_event_ids = Some(g(&["c1", "x1"]));
                ev.sync_groups = Some(g(&["a"]));
                ev.partition_id = Some("p".into());
            }
            ev
        })
        .collect()
}

#[test]
fn binary_records_round_trip_every_op_and_their_groups() {
    let dir = TempDir::new("roundtrip");
    let events = every_kind();
    let audience = |group: &str, hash| Audience {
        groups: vec![group.into()],
        hashes: vec![hash],
    };
    let route = Route {
        key: events[1].op.row_key(),
        before: Some(audience("a", 1)),
        after: audience("b", 2),
        full: Some(events[0].op.clone()),
    };
    {
        let wal = ServerWal::open(&dir.0, true).unwrap();
        wal.stage_groups([(
            2,
            EventGroups {
                after: vec!["b".into()],
                routes: vec![route.clone()],
            },
        )]);
        wal.append(&events[..3]).unwrap();
        wal.append(&events[3..]).unwrap();
        wal.sync().unwrap();
    }
    // A reopen reads them back as written (a fresh process: nothing cached).
    let wal = ServerWal::open(&dir.0, true).unwrap();
    assert_eq!(wal.read_from(0).unwrap(), events);
    assert_eq!(wal.read_from(5).unwrap(), events[5..].to_vec());
    let history = wal.read_history(0).unwrap();
    assert_eq!(
        history[1].1,
        Some(EventGroups {
            after: vec!["b".into()],
            routes: vec![route],
        })
    );
    assert_eq!(history[0].1, Some(EventGroups::default()));
    // The records are binary, and the file is zero-filled ahead of them.
    let bytes = std::fs::read(&wal_files(&dir.0)[0]).unwrap();
    assert_eq!(&bytes[8..12], EVENTS_MAGIC);
    assert_eq!(bytes.len() as u64, syncbase_server::wal::PREALLOC_BYTES);
}

/// A record as WALs before the binary format wrote it.
fn json_record(events: &[CommittedEvent]) -> Vec<u8> {
    let payload = serde_json::to_vec(events).unwrap();
    let mut out = (payload.len() as u32).to_le_bytes().to_vec();
    out.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

#[test]
fn json_wal_files_still_read_and_new_appends_go_binary() {
    let dir = TempDir::new("legacy");
    let events = every_kind();
    std::fs::create_dir_all(dir.0.join("wal")).unwrap();
    let mut legacy = json_record(&events[..4]);
    legacy.extend(json_record(&events[4..6]));
    std::fs::write(dir.0.join("wal").join(format!("{:020}.wal", 1)), legacy).unwrap();

    let wal = ServerWal::open(&dir.0, true).unwrap();
    assert_eq!(wal.read_from(0).unwrap(), events[..6].to_vec());
    // JSON records carry no groups.
    assert!(wal
        .read_history(0)
        .unwrap()
        .iter()
        .all(|(_, g)| g.is_none()));
    wal.append(&events[6..]).unwrap();
    wal.sync().unwrap();
    drop(wal);
    let wal = ServerWal::open(&dir.0, true).unwrap();
    assert_eq!(wal.read_from(0).unwrap(), events);
    assert_eq!(wal_files(&dir.0).len(), 2);
}

#[test]
fn a_binary_record_of_another_version_is_refused_and_kept() {
    let dir = TempDir::new("version");
    ServerWal::open(&dir.0, true).unwrap().append(&every_kind()).unwrap();
    let file = wal_files(&dir.0)[0].clone();
    let mut bytes = std::fs::read(&file).unwrap();
    let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    bytes[11] = 2; // The version before `EventGroups` lost its `removed` list.
    let crc = crc32fast::hash(&bytes[8..8 + len]).to_le_bytes();
    bytes[4..8].copy_from_slice(&crc);
    std::fs::write(&file, &bytes).unwrap();
    let err = ServerWal::open(&dir.0, true).unwrap().read_from(0).unwrap_err();
    assert!(err.to_string().contains("another version"), "{err}");
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
}

#[test]
fn torn_tails_are_cut_and_corrupt_older_records_refused() {
    let dir = TempDir::new("torn");
    let events = every_kind();
    {
        let wal = ServerWal::open(&dir.0, true).unwrap();
        for ev in &events[..3] {
            wal.append(std::slice::from_ref(ev)).unwrap();
        }
        wal.sync().unwrap();
    }
    let file = wal_files(&dir.0)[0].clone();
    let bytes = std::fs::read(&file).unwrap();
    // Where the third record starts: after two `u32 len | u32 crc | payload` records.
    let len = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    let second = 8 + len(0);
    let third = second + 8 + len(second);
    let end = third + 8 + len(third);

    // A crash mid-append: the third record's payload half written, zeros after it.
    let mut torn = bytes.clone();
    torn[third + 8 + len(third) / 2..end].fill(0);
    std::fs::write(&file, &torn).unwrap();
    let wal = ServerWal::open(&dir.0, true).unwrap();
    assert_eq!(wal.read_from(0).unwrap(), events[..2].to_vec());
    assert_eq!(std::fs::metadata(&file).unwrap().len() as usize, third);
    // The next append starts a new file and the WAL reads on across both.
    wal.append(&events[3..4]).unwrap();
    wal.sync().unwrap();
    drop(wal);
    let wal = ServerWal::open(&dir.0, true).unwrap();
    let seqs: Vec<u64> = wal.read_from(0).unwrap().iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![1, 2, 4]);

    // A flipped bit in a record of a file that is not the newest one: an error, never a silent cut.
    let mut corrupt = std::fs::read(&file).unwrap();
    corrupt[second + 12] ^= 0x40;
    std::fs::write(&file, &corrupt).unwrap();
    let wal = ServerWal::open(&dir.0, true).unwrap();
    let err = wal.read_from(0).unwrap_err().to_string();
    assert!(err.contains("corrupt WAL record at"), "{err}");
    // Its bytes are left as they were for whoever repairs it.
    assert_eq!(std::fs::read(&file).unwrap(), corrupt);
}

#[test]
fn a_corrupt_newest_record_is_cut_like_a_torn_one() {
    let dir = TempDir::new("crc");
    let events = every_kind();
    {
        let wal = ServerWal::open(&dir.0, false).unwrap();
        wal.append(&events[..2]).unwrap();
        wal.append(&events[2..]).unwrap();
    }
    let file = wal_files(&dir.0)[0].clone();
    let mut bytes = std::fs::read(&file).unwrap();
    // Without fsync nothing is zero-filled: the file ends at its last record.
    let first = 8 + u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    assert!(bytes.len() > first);
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    std::fs::write(&file, &bytes).unwrap();
    let wal = ServerWal::open(&dir.0, false).unwrap();
    assert_eq!(wal.read_from(0).unwrap(), events[..2].to_vec());
    assert_eq!(std::fs::metadata(&file).unwrap().len() as usize, first);
}
