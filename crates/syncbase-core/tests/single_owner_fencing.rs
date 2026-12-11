//! Single-owner fencing over a conditional-write object store (RFC 0002).
//!
//! Covers the store contract (`put_if`, conditional get, ordered listing),
//! node leases and `own.json` claims, the epoch WAL's seal-at-first-gap rule
//! with pipelined uploads, takeover across several unsealed epochs, ambiguous
//! PUT outcomes, trimming, and a seeded multi-node simulation checked against
//! an oracle log.
//!
//! The simulation runs 150 seeds of 400 steps by default. Soak with
//! `FENCING_SIM_SEEDS=8000 FENCING_SIM_STEPS=600 cargo test --release -p
//! syncbase-core --test single_owner_fencing randomized`. A failure prints the
//! seed; replay it with `FENCING_SIM_FIRST_SEED=<seed> FENCING_SIM_SEEDS=1
//! FENCING_SIM_TRACE=1` (`=2` also dumps the WAL before every step).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use syncbase_core::{
    acquire_lease, acquire_ownership, manifest_key, pack_key, pack_start_after, read_manifest,
    read_ownership, release_lease, release_ownership, renew_lease, swap_manifest,
    takeover_ownership, CommittedEvent, ConditionalGetResult, EpochWalBatch, Error,
    FaultyObjectStore, FooterLoc, FsObjectStore, ManifestLevels, ManifestV2, MemoryObjectStore, MutationOp,
    NodeLease, ObjectEpochWalStore, ObjectStore, OwnershipRecord, PutCondition, SegmentMeta,
    StoreOp, Value, Versioned, WriteFault,
};

const PREFIX: &str = "workspaces/w";
const TTL_MS: u64 = 15_000;

type Shared = Arc<MemoryObjectStore>;
type Faulty = Arc<FaultyObjectStore<Shared>>;
type Wal = ObjectEpochWalStore<Faulty>;

fn shared() -> Shared {
    Arc::new(MemoryObjectStore::new())
}

fn faulty(store: &Shared) -> Faulty {
    Arc::new(FaultyObjectStore::new(store.clone()))
}

fn wal(store: &Shared) -> (Faulty, Wal) {
    let faulty = faulty(store);
    (faulty.clone(), ObjectEpochWalStore::new(faulty, PREFIX))
}

fn event(seq: u64, key: &str, value: Option<i64>, tag: &str) -> CommittedEvent {
    let op = match value {
        Some(v) => MutationOp::Put {
            model: "t".into(),
            id: key.into(),
            fields: [("v".to_string(), Value::I64(v))].into(),
            sync_groups: vec![],
        },
        None => MutationOp::Delete {
            model: "t".into(),
            id: key.into(),
            sync_groups: None,
        },
    };
    CommittedEvent::new(seq, Some(tag.to_string()), op)
}

/// Batch `batch_num` of `epoch` holding seqs `first..=last`, tagged by writer.
fn batch(writer: &str, epoch: u64, batch_num: u64, first: u64, last: u64) -> EpochWalBatch {
    EpochWalBatch {
        batch_id: format!("{writer}-e{epoch}-b{batch_num}"),
        epoch,
        batch_num,
        first_seq: first,
        last_seq: last,
        events: (first..=last)
            .map(|seq| event(seq, "k", Some(seq as i64), &format!("{writer}-{seq}")))
            .collect(),
    }
}

fn seqs(events: &[CommittedEvent]) -> Vec<u64> {
    events.iter().map(|e| e.seq).collect()
}

fn node(id: &str, expires_at_ms: u64) -> NodeLease {
    NodeLease {
        node_id: id.into(),
        owner_url: format!("http://{id}"),
        expires_at_ms,
    }
}

fn is_fenced<T: std::fmt::Debug>(result: &Result<T, Error>) -> bool {
    matches!(result, Err(Error::Fenced { .. }))
}

fn is_conflict<T>(result: &Result<T, Error>) -> bool {
    matches!(result, Err(Error::Conflict(_)))
}

/// Claim the workspace for `id` regardless of leases, then fence.
fn take_over(store: &Shared, id: &str) -> (Wal, u64, syncbase_core::Takeover) {
    let (_, wal) = wal(store);
    let own = takeover_ownership(store, PREFIX, &node(id, 0)).unwrap();
    let (m_epoch, flushed) = read_manifest(store, &manifest_key(PREFIX))
        .unwrap()
        .map_or((0, 0), |m| (m.value.epoch, m.value.flushed_seq));
    let takeover = wal
        .takeover_fencing(&manifest_key(PREFIX), own.value.epoch, m_epoch, flushed)
        .unwrap();
    (wal, own.value.epoch, takeover)
}

/// The manifest half of a consolidation by the owner of `epoch`: segments
/// and packs now cover everything up to `flushed_seq`.
fn commit_flushed(store: &Shared, epoch: u64, flushed_seq: u64) {
    let key = manifest_key(PREFIX);
    let current = read_manifest(store, &key).unwrap().unwrap();
    let next = ManifestV2 {
        epoch,
        flushed_seq,
        ..current.value
    };
    swap_manifest(store, &key, &current.etag, &next).unwrap();
}

// ---------------------------------------------------------------------------
// Store contract
// ---------------------------------------------------------------------------

fn conditional_write_contract<S: ObjectStore + 'static>(store: Arc<S>) {
    // Concurrent create-if-absent: exactly one winner.
    let winners = Arc::new(AtomicUsize::new(0));
    let threads: Vec<_> = (0..16)
        .map(|i| {
            let (store, winners) = (store.clone(), winners.clone());
            std::thread::spawn(move || {
                match store.put_if("cas/new", vec![i as u8], PutCondition::IfAbsent) {
                    Ok(_) => {
                        winners.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(Error::Conflict(_)) => {}
                    Err(e) => panic!("unexpected {e}"),
                }
            })
        })
        .collect();
    threads.into_iter().for_each(|t| t.join().unwrap());
    assert_eq!(winners.load(Ordering::SeqCst), 1);
    assert!(is_conflict(&store.put_if("cas/new", vec![], PutCondition::IfAbsent)));

    // Concurrent swaps from the same etag: exactly one winner.
    let ConditionalGetResult::Hit(read) = store.get_if_modified("cas/new", None).unwrap() else {
        panic!("expected a hit");
    };
    let winners = Arc::new(AtomicUsize::new(0));
    let threads: Vec<_> = (0..16u8)
        .map(|i| {
            let (store, winners, etag) = (store.clone(), winners.clone(), read.etag.clone());
            std::thread::spawn(move || {
                let body = vec![100 + i, 7];
                if store.put_if("cas/new", body, PutCondition::IfMatch(etag)).is_ok() {
                    winners.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect();
    threads.into_iter().for_each(|t| t.join().unwrap());
    assert_eq!(winners.load(Ordering::SeqCst), 1);

    // A chain of swaps: each new etag works once, the old one never again.
    let mut etag = store.put_if("cas/chain", b"0".to_vec(), PutCondition::IfAbsent).unwrap();
    for i in 1..20u8 {
        let next = store
            .put_if("cas/chain", vec![b'0' + i], PutCondition::IfMatch(etag.clone()))
            .unwrap();
        assert_ne!(next, etag);
        assert!(is_conflict(&store.put_if(
            "cas/chain",
            b"stale".to_vec(),
            PutCondition::IfMatch(etag)
        )));
        etag = next;
    }
    assert_eq!(store.get("cas/chain").unwrap(), vec![b'0' + 19]);
    assert!(is_conflict(&store.put_if(
        "cas/missing",
        vec![],
        PutCondition::IfMatch(etag.clone())
    )));

    // Conditional get.
    assert_eq!(
        store.get_if_modified("cas/chain", Some(&etag)).unwrap(),
        ConditionalGetResult::NotModified
    );
    match store.get_if_modified("cas/chain", Some("other")).unwrap() {
        ConditionalGetResult::Hit(read) => assert_eq!(read.etag, etag),
        other => panic!("expected a hit, got {other:?}"),
    }
    assert_eq!(
        store.get_if_modified("cas/missing", None).unwrap(),
        ConditionalGetResult::NotFound
    );

    // Ordered listing with sizes, start-after and limit, read after write.
    for (name, len) in [("c", 3), ("a", 1), ("d", 4), ("b", 2)] {
        store.put(&format!("list/{name}"), vec![0; len]).unwrap();
    }
    store.put("lisz", vec![]).unwrap();
    let all = store.list_prefix_after("list/", None, None).unwrap();
    let names: Vec<_> = all.iter().map(|e| (e.key.as_str(), e.size)).collect();
    assert_eq!(names, [("list/a", 1), ("list/b", 2), ("list/c", 3), ("list/d", 4)]);
    let after = store.list_prefix_after("list/", Some("list/b"), Some(1)).unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].key, "list/c");
    match store.get_if_modified("list/c", None).unwrap() {
        ConditionalGetResult::Hit(read) => assert_eq!(read.etag, after[0].etag),
        other => panic!("expected a hit, got {other:?}"),
    }
    assert!(store.list_prefix_after("list/", Some("list/d"), None).unwrap().is_empty());
}

#[test]
fn memory_store_conditional_writes_have_one_winner() {
    conditional_write_contract(shared());
}

#[test]
fn memory_store_etags_are_never_reused() {
    let store = MemoryObjectStore::new();
    let first = store.put_if("k", b"same".to_vec(), PutCondition::IfAbsent).unwrap();
    store.delete("k").unwrap();
    let second = store.put_if("k", b"same".to_vec(), PutCondition::IfAbsent).unwrap();
    assert_ne!(first, second);
    assert!(is_conflict(&store.put_if("k", vec![], PutCondition::IfMatch(first))));
}

#[test]
fn fs_store_conditional_writes_have_one_winner() {
    let dir = std::env::temp_dir().join(format!("syncbase-cas-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    conditional_write_contract(Arc::new(FsObjectStore::open(&dir).unwrap()));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn faulty_store_injects_each_fault_once() {
    let store = FaultyObjectStore::new(shared());
    store.inject(WriteFault::FailBeforeWrite);
    assert!(matches!(store.put("a", vec![1]), Err(Error::Storage(_))));
    assert!(matches!(store.get("a"), Err(Error::NotFound(_))));

    store.inject(WriteFault::DropResponseAfterWrite);
    assert!(matches!(
        store.put_if("a", vec![2], PutCondition::IfAbsent),
        Err(Error::Storage(_))
    ));
    assert_eq!(store.get("a").unwrap(), vec![2]);

    store.inject_on("b", WriteFault::Conflict);
    store.put("c", vec![3]).unwrap();
    assert!(is_conflict(&store.put_if("b", vec![4], PutCondition::IfAbsent)));
    store.put_if("b", vec![4], PutCondition::IfAbsent).unwrap();

    store.inject_after(1, WriteFault::FailBeforeWrite);
    store.put("d", vec![5]).unwrap();
    assert!(store.delete("d").is_err());
    store.delete("d").unwrap();

    store.inject(WriteFault::Delay(std::time::Duration::from_millis(1)));
    store.put("e", vec![6]).unwrap();
    assert_eq!(store.write_count(), 9);

    let seen = Arc::new(AtomicUsize::new(0));
    let counter = seen.clone();
    store.set_hook(move |op, _| {
        if op.is_write() {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    store.put("f", vec![]).unwrap();
    store.get("f").unwrap();
    store.clear_hook();
    store.put("g", vec![]).unwrap();
    assert_eq!(seen.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------
// Node leases and ownership
// ---------------------------------------------------------------------------

#[test]
fn ownership_follows_node_lease_expiry() {
    let store = shared();
    let a = acquire_lease(&store, "a", "http://a", 1_000, TTL_MS).unwrap();
    let b = acquire_lease(&store, "b", "http://b", 1_000, TTL_MS).unwrap();
    assert_eq!(a.value.expires_at_ms, 16_000);

    let own_a = acquire_ownership(&store, PREFIX, &a.value, 1_000).unwrap();
    assert_eq!((own_a.value.epoch, own_a.value.node_id.as_str()), (1, "a"));

    // A live owner cannot be displaced, however often its lease is renewed.
    assert!(is_conflict(&acquire_ownership(&store, PREFIX, &b.value, 15_999)));
    let a = renew_lease(&store, &a, 15_000, TTL_MS).unwrap();
    assert!(is_conflict(&acquire_ownership(&store, PREFIX, &b.value, 29_999)));
    // Renewals never touch own.json.
    assert_eq!(read_ownership(&store, PREFIX).unwrap().unwrap(), own_a);

    // Once the lease expired, the claim raises the epoch by one.
    let own_b = acquire_ownership(&store, PREFIX, &b.value, 30_000).unwrap();
    assert_eq!(own_b.value, OwnershipRecord {
        node_id: "b".into(),
        owner_url: "http://b".into(),
        epoch: 2,
    });
    // The displaced owner cannot release what it no longer holds.
    assert!(is_fenced(&release_ownership(&store, PREFIX, &own_a)));

    // A stale lease handle fails renewal: the node must stop.
    let a2 = renew_lease(&store, &a, 30_000, TTL_MS).unwrap();
    assert!(is_conflict(&renew_lease(&store, &a, 31_000, TTL_MS)));

    // Graceful handoff: release keeps the epoch, the next claim needs no wait.
    release_ownership(&store, PREFIX, &own_b).unwrap();
    let own_a = acquire_ownership(&store, PREFIX, &a2.value, 30_001).unwrap();
    assert_eq!(own_a.value.epoch, 3);

    // A released node lease counts as expired at once.
    release_lease(&store, &a2).unwrap();
    let own_b = acquire_ownership(&store, PREFIX, &b.value, 30_002).unwrap();
    assert_eq!(own_b.value.epoch, 4);

    // The health-hook path ignores the lease; a restarted node reclaims its own.
    let c = node("c", 0);
    assert_eq!(takeover_ownership(&store, PREFIX, &c).unwrap().value.epoch, 5);
    assert_eq!(acquire_ownership(&store, PREFIX, &c, 0).unwrap().value.epoch, 6);
}

#[test]
fn simultaneous_claims_have_one_winner() {
    for round in 0..20 {
        let store = shared();
        let prefix = format!("workspaces/r{round}");
        let wins = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..8)
            .map(|i| {
                let (store, wins, prefix) = (store.clone(), wins.clone(), prefix.clone());
                std::thread::spawn(move || {
                    let me = node(&format!("n{i}"), 0);
                    match takeover_ownership(&store, &prefix, &me) {
                        Ok(own) => {
                            wins.fetch_add(1, Ordering::SeqCst);
                            Some(own.value.epoch)
                        }
                        Err(Error::Conflict(_)) => None,
                        Err(e) => panic!("unexpected {e}"),
                    }
                })
            })
            .collect();
        let mut epochs: Vec<u64> = threads
            .into_iter()
            .filter_map(|t| t.join().unwrap())
            .collect();
        epochs.sort_unstable();
        // Every successful claim got its own epoch: no two owners share one.
        let expected: Vec<u64> = (1..=epochs.len() as u64).collect();
        assert_eq!(epochs, expected);
        assert!(wins.load(Ordering::SeqCst) >= 1);
        let own = read_ownership(&store, &prefix).unwrap().unwrap();
        assert_eq!(own.value.epoch, epochs.len() as u64);
    }
}

// ---------------------------------------------------------------------------
// Seal at first gap
// ---------------------------------------------------------------------------

#[test]
fn zombie_is_fenced_at_first_gap_and_its_pipelined_orphan_is_ignored() {
    let store = shared();
    let (a, epoch_a, start) = take_over(&store, "a");
    assert_eq!((epoch_a, start.head_seq, start.next_batch_num), (1, 0, 1));

    // Owner A: batches 1 and 2 landed (acknowledged), batch 4 was uploaded
    // ahead of batch 3, which is still in flight when A stalls.
    a.append(1, 1, &batch("a", 1, 1, 1, 2)).unwrap();
    a.append(1, 2, &batch("a", 1, 2, 3, 4)).unwrap();
    a.append(1, 4, &batch("a", 1, 4, 7, 8)).unwrap();

    let (b, epoch_b, takeover) = take_over(&store, "b");
    assert_eq!(epoch_b, 2);
    // Exactly the contiguous prefix: the orphan at slot 4 is not recovered.
    assert_eq!(seqs(&takeover.events), [1, 2, 3, 4]);
    assert_eq!((takeover.head_seq, takeover.next_batch_num), (4, 2));
    assert_eq!(takeover.manifest.value.epoch, 2);
    // The seal is a 0-byte object at the first gap.
    assert_eq!(store.len(&a.batch_key(1, 3)).unwrap(), 0);

    // A wakes up: batch 3 hits the seal, so neither 3 nor the already
    // uploaded 4 can ever be acknowledged (ack needs 1..=k to have landed).
    assert!(is_fenced(&a.append(1, 3, &batch("a", 1, 3, 5, 6))));
    // Retrying or moving on does not help.
    assert!(is_fenced(&a.append(1, 3, &batch("a", 1, 3, 5, 6))));

    // B reuses seqs 5.. for its own events.
    b.append(2, 2, &batch("b", 2, 2, 5, 6)).unwrap();

    // A third owner sees A's prefix and B's batch, never A's orphan.
    let (_, epoch_c, takeover) = take_over(&store, "c");
    assert_eq!(epoch_c, 3);
    assert_eq!(seqs(&takeover.events), [1, 2, 3, 4, 5, 6]);
    let tags: Vec<_> = takeover
        .events
        .iter()
        .map(|e| e.client_event_id.clone().unwrap())
        .collect();
    assert_eq!(tags, ["a-1", "a-2", "a-3", "a-4", "b-5", "b-6"]);
    // The orphan still sits behind the seal, unread.
    assert!(store.len(&a.batch_key(1, 4)).unwrap() > 0);
}

#[test]
fn owner_paused_inside_its_put_is_fenced_when_it_resumes() {
    let store = shared();
    let (_, _, _) = take_over(&store, "a");
    let (a_store, a) = wal(&store);
    a.append(1, 1, &batch("a", 1, 1, 1, 1)).unwrap();

    // The pause: just before A's PUT of batch 2 reaches the store, B runs a
    // complete takeover.
    let paused = Arc::new(AtomicBool::new(false));
    let (hook_store, hook_paused) = (store.clone(), paused.clone());
    a_store.set_hook(move |op, key| {
        if op == StoreOp::PutIf && key.ends_with("0000000002.sbwal") && !hook_paused.swap(true, Ordering::SeqCst) {
            let (_, _, takeover) = take_over(&hook_store, "b");
            assert_eq!(seqs(&takeover.events), [1]);
        }
    });
    assert!(is_fenced(&a.append(1, 2, &batch("a", 1, 2, 2, 2))));
    assert!(paused.load(Ordering::SeqCst));
}

#[test]
fn seal_moves_past_a_slot_the_writer_fills_first() {
    let store = shared();
    let (a, _, _) = take_over(&store, "a");
    a.append(1, 1, &batch("a", 1, 1, 1, 1)).unwrap();
    // Slot 3 was uploaded ahead of slot 2.
    a.append(1, 3, &batch("a", 1, 3, 3, 3)).unwrap();

    // B lists (gap at 2); before its seal PUT lands, A's batch 2 lands.
    let (b_store, b) = wal(&store);
    let raced = Arc::new(AtomicBool::new(false));
    let (hook_store, hook_raced) = (store.clone(), raced.clone());
    b_store.set_hook(move |op, key| {
        if op == StoreOp::PutIf && key.ends_with("e0000000001/0000000002.sbwal") && !hook_raced.swap(true, Ordering::SeqCst) {
            let (_, a) = wal(&hook_store);
            a.append(1, 2, &batch("a", 1, 2, 2, 2)).unwrap();
        }
    });
    let recovered = b.seal_and_recover_epoch(1, 0).unwrap();
    assert!(raced.load(Ordering::SeqCst));
    // 1..=3 are now contiguous, so A may have acknowledged all three: all
    // are recovered and the seal sits at 4.
    let nums: Vec<_> = recovered.iter().map(|b| b.batch_num).collect();
    assert_eq!(nums, [1, 2, 3]);
    assert_eq!(store.len(&a.batch_key(1, 4)).unwrap(), 0);
    assert!(matches!(store.get(&a.batch_key(1, 5)), Err(Error::NotFound(_))));
    assert!(is_fenced(&a.append(1, 4, &batch("a", 1, 4, 4, 4))));

    // Sealing again changes nothing and filters by `after_seq`.
    let again = b.seal_and_recover_epoch(1, 2).unwrap();
    assert_eq!(again.iter().map(|b| b.batch_num).collect::<Vec<_>>(), [3]);
    assert_eq!(store.list_prefix(&format!("{PREFIX}/wal/e0000000001/")).unwrap().len(), 4);
}

#[test]
fn empty_epoch_is_sealed_at_slot_one() {
    let store = shared();
    let (a, _, _) = take_over(&store, "a");
    // Only an orphan at slot 2.
    a.append(1, 2, &batch("a", 1, 2, 2, 2)).unwrap();
    let (_, _, takeover) = take_over(&store, "b");
    assert!(takeover.events.is_empty());
    assert_eq!((takeover.head_seq, takeover.next_batch_num), (0, 1));
    assert_eq!(store.len(&a.batch_key(1, 1)).unwrap(), 0);
    assert!(is_fenced(&a.append(1, 1, &batch("a", 1, 1, 1, 1))));
}

// ---------------------------------------------------------------------------
// Crash mid-takeover
// ---------------------------------------------------------------------------

/// Owner A at epoch 1 (`manifest.epoch = 1`) with two acknowledged batches
/// and a pipelined orphan.
fn epoch_one_with_writes(store: &Shared) -> Wal {
    let (a, epoch, _) = take_over(store, "a");
    assert_eq!(epoch, 1);
    a.append(1, 1, &batch("a", 1, 1, 1, 2)).unwrap();
    a.append(1, 2, &batch("a", 1, 2, 3, 3)).unwrap();
    a.append(1, 4, &batch("a", 1, 4, 5, 5)).unwrap();
    a
}

#[test]
fn recovery_seals_every_epoch_left_open_by_a_crashed_takeover() {
    let store = shared();
    let a = epoch_one_with_writes(&store);

    // B claims epoch 2 and dies before sealing anything.
    let own_b = takeover_ownership(&store, PREFIX, &node("b", 0)).unwrap();
    assert_eq!(own_b.value.epoch, 2);
    let manifest = read_manifest(&store, &manifest_key(PREFIX)).unwrap().unwrap();
    assert_eq!(manifest.value.epoch, 1);
    // A is still unfenced at this point.
    assert!(matches!(store.get(&a.batch_key(1, 3)), Err(Error::NotFound(_))));

    // C claims epoch 3 and must seal both 1 and 2 before raising the manifest.
    let own_c = takeover_ownership(&store, PREFIX, &node("c", 0)).unwrap();
    let (_, c) = wal(&store);
    let takeover = c
        .takeover_fencing(&manifest_key(PREFIX), own_c.value.epoch, 1, 0)
        .unwrap();
    assert_eq!(seqs(&takeover.events), [1, 2, 3]);
    assert_eq!(takeover.manifest.value.epoch, 3);
    assert_eq!(store.len(&a.batch_key(1, 3)).unwrap(), 0);
    assert_eq!(store.len(&a.batch_key(2, 1)).unwrap(), 0);

    // Both earlier owners are fenced, whichever wakes up.
    assert!(is_fenced(&a.append(1, 3, &batch("a", 1, 3, 4, 4))));
    let (_, b) = wal(&store);
    assert!(is_fenced(&b.append(2, 1, &batch("b", 2, 1, 4, 4))));
    assert!(is_fenced(&b.takeover_fencing(&manifest_key(PREFIX), 2, 1, 0)));
    // The recovered events are durable in the new epoch.
    let carry: EpochWalBatch =
        serde_json::from_slice(&store.get(&a.batch_key(3, 1)).unwrap()).unwrap();
    assert_eq!(seqs(&carry.events), [1, 2, 3]);
}

#[test]
fn takeover_survives_a_crash_at_every_write() {
    for drop_response in [false, true] {
        for crash_at in 0..6 {
            let store = shared();
            let a = epoch_one_with_writes(&store);

            // B's takeover dies at write `crash_at`.
            let own_b = takeover_ownership(&store, PREFIX, &node("b", 0)).unwrap();
            let (b_store, b) = wal(&store);
            b_store.inject_after(
                crash_at,
                if drop_response {
                    WriteFault::DropResponseAfterWrite
                } else {
                    WriteFault::FailBeforeWrite
                },
            );
            let crashed = b.takeover_fencing(&manifest_key(PREFIX), own_b.value.epoch, 1, 0);
            b_store.clear_faults();
            let b_finished = match crashed {
                // Three writes at most: seal, carry-over, manifest. The
                // carry-over survives one failure by reading its slot back.
                Ok(takeover) => {
                    assert_eq!(seqs(&takeover.events), [1, 2, 3]);
                    true
                }
                Err(Error::Storage(_)) => false,
                Err(e) => panic!("crash {crash_at}: unexpected {e}"),
            };
            // If B got as far as serving, it acknowledges one more batch.
            let mut expected = vec![1, 2, 3];
            if b_finished {
                b.append(2, 2, &batch("b", 2, 2, 4, 4)).unwrap();
                expected.push(4);
            }

            // C recovers from wherever B stopped.
            let own_c = takeover_ownership(&store, PREFIX, &node("c", 0)).unwrap();
            assert_eq!(own_c.value.epoch, 3);
            let manifest = read_manifest(&store, &manifest_key(PREFIX)).unwrap().unwrap();
            let (_, c) = wal(&store);
            let takeover = c
                .takeover_fencing(&manifest_key(PREFIX), 3, manifest.value.epoch, 0)
                .unwrap();
            assert_eq!(
                seqs(&takeover.events),
                expected,
                "crash {crash_at} drop {drop_response}"
            );
            assert_eq!(takeover.manifest.value.epoch, 3);
            assert!(is_fenced(&a.append(1, 3, &batch("a", 1, 3, 4, 4))));
            if b_finished {
                assert!(is_fenced(&b.append(2, 3, &batch("b", 2, 3, 5, 5))));
            } else {
                // B never served; if it comes back to finish, it is fenced.
                assert!(is_fenced(&b.takeover_fencing(&manifest_key(PREFIX), 2, 1, 0)));
            }
            // Repeating a finished takeover is harmless.
            let again = c.takeover_fencing(&manifest_key(PREFIX), 3, manifest.value.epoch, 0);
            assert_eq!(seqs(&again.unwrap().events), expected);
        }
    }
}

#[test]
fn takeover_honours_a_consolidation_that_lands_before_the_manifest_swap() {
    let store = shared();
    let a = epoch_one_with_writes(&store);
    let a_manifest = read_manifest(&store, &manifest_key(PREFIX)).unwrap().unwrap();

    // While B is between sealing and swapping, A's consolidation of seqs
    // 1..=2 commits and trims batch 1.
    let own_b = takeover_ownership(&store, PREFIX, &node("b", 0)).unwrap();
    let (b_store, b) = wal(&store);
    let raced = Arc::new(AtomicBool::new(false));
    let (hook_store, hook_raced, etag) = (store.clone(), raced.clone(), a_manifest.etag.clone());
    b_store.set_hook(move |op, key| {
        if op == StoreOp::PutIf && key.ends_with("manifest.json") && !hook_raced.swap(true, Ordering::SeqCst) {
            let consolidated = ManifestV2 {
                epoch: 1,
                flushed_seq: 2,
                ..ManifestV2::new()
            };
            swap_manifest(&hook_store, &manifest_key(PREFIX), &etag, &consolidated).unwrap();
            let (_, a) = wal(&hook_store);
            a.trim(1, 2).unwrap();
        }
    });
    let takeover = b
        .takeover_fencing(&manifest_key(PREFIX), own_b.value.epoch, 1, 0)
        .unwrap();
    assert!(raced.load(Ordering::SeqCst));
    // Seqs 1..=2 are in the segment now; only 3 is still hot.
    assert_eq!(seqs(&takeover.events), [3]);
    assert_eq!(
        (takeover.manifest.value.epoch, takeover.manifest.value.flushed_seq, takeover.head_seq),
        (2, 2, 3)
    );
    // A's next swap from the manifest it last read is fenced.
    let late = ManifestV2 {
        epoch: 1,
        flushed_seq: 3,
        ..ManifestV2::new()
    };
    let stale = read_manifest(&store, &manifest_key(PREFIX)).unwrap().unwrap();
    assert_ne!(stale.etag, a_manifest.etag);
    assert!(is_fenced(&swap_manifest(
        &store,
        &manifest_key(PREFIX),
        &a_manifest.etag,
        &late
    )));
    drop(a);
}

#[test]
fn repeated_takeover_keeps_its_carry_over_slot() {
    let store = shared();
    let a = epoch_one_with_writes(&store);
    let a_manifest = read_manifest(&store, &manifest_key(PREFIX)).unwrap().unwrap();

    // B's first attempt writes the carry-over batch, then fails at the swap.
    let own_b = takeover_ownership(&store, PREFIX, &node("b", 0)).unwrap();
    let (b_store, b) = wal(&store);
    b_store.inject_on("manifest.json", WriteFault::FailBeforeWrite);
    assert!(b.takeover_fencing(&manifest_key(PREFIX), own_b.value.epoch, 1, 0).is_err());
    assert!(store.len(&a.batch_key(2, 1)).unwrap() > 0);

    // A, sealed in the WAL but not yet fenced in the manifest, commits a
    // consolidation of everything it acknowledged.
    let consolidated = ManifestV2 {
        epoch: 1,
        flushed_seq: 3,
        ..ManifestV2::new()
    };
    swap_manifest(&store, &manifest_key(PREFIX), &a_manifest.etag, &consolidated).unwrap();
    a.trim(1, 3).unwrap();

    // B's second attempt finds nothing left to recover, but slot 1 of its
    // epoch is taken: its first own batch goes to slot 2.
    let takeover = b.takeover_fencing(&manifest_key(PREFIX), 2, 1, 3).unwrap();
    assert!(takeover.events.is_empty());
    assert_eq!((takeover.head_seq, takeover.next_batch_num), (3, 2));
    b.append(2, 2, &batch("b", 2, 2, 4, 4)).unwrap();

    // Same when the swap landed but its response was lost.
    let own_c = takeover_ownership(&store, PREFIX, &node("c", 0)).unwrap();
    let (c_store, c) = wal(&store);
    c_store.inject_on("manifest.json", WriteFault::DropResponseAfterWrite);
    assert!(c.takeover_fencing(&manifest_key(PREFIX), own_c.value.epoch, 2, 3).is_err());
    let takeover = c.takeover_fencing(&manifest_key(PREFIX), 3, 3, 3).unwrap();
    assert_eq!(seqs(&takeover.events), [4]);
    assert_eq!((takeover.head_seq, takeover.next_batch_num), (4, 2));
    // Once the owner has appended, the takeover cannot be run again.
    c.append(3, 2, &batch("c", 3, 2, 5, 5)).unwrap();
    let (_, _, takeover) = take_over(&store, "d");
    assert_eq!(seqs(&takeover.events), [4, 5]);
}

// ---------------------------------------------------------------------------
// Ambiguous PUT
// ---------------------------------------------------------------------------

#[test]
fn ambiguous_put_that_landed_is_recognised_by_batch_id() {
    let store = shared();
    take_over(&store, "a");
    let (a_store, a) = wal(&store);
    a_store.inject(WriteFault::DropResponseAfterWrite);
    a.append(1, 1, &batch("a", 1, 1, 1, 1)).unwrap();
    // One PUT only: the read-back settled it.
    assert_eq!(a_store.write_count(), 1);
    // A blind retry of the same batch is fine too.
    a.append(1, 1, &batch("a", 1, 1, 1, 1)).unwrap();
    // The same slot with another batch id is someone else's: fenced.
    let mut other = batch("a", 1, 1, 1, 1);
    other.batch_id = "other".into();
    assert!(is_fenced(&a.append(1, 1, &other)));
}

#[test]
fn ambiguous_put_that_did_not_land_is_retried() {
    let store = shared();
    take_over(&store, "a");
    let (a_store, a) = wal(&store);
    a_store.inject(WriteFault::FailBeforeWrite);
    a.append(1, 1, &batch("a", 1, 1, 1, 1)).unwrap();
    assert_eq!(a_store.write_count(), 2);
    assert!(store.len(&a.batch_key(1, 1)).unwrap() > 0);

    // A spurious conflict with an empty slot is retried the same way.
    a_store.inject(WriteFault::Conflict);
    a.append(1, 2, &batch("a", 1, 2, 2, 2)).unwrap();

    // A store that keeps failing leaves the outcome unknown: an error, and
    // nothing to acknowledge.
    for _ in 0..3 {
        a_store.inject(WriteFault::FailBeforeWrite);
    }
    assert!(matches!(
        a.append(1, 3, &batch("a", 1, 3, 3, 3)),
        Err(Error::Storage(_))
    ));
    assert!(matches!(store.get(&a.batch_key(1, 3)), Err(Error::NotFound(_))));
}

#[test]
fn ambiguous_put_that_lost_to_a_seal_is_fenced() {
    let store = shared();
    take_over(&store, "a");
    let (a_store, a) = wal(&store);
    a.append(1, 1, &batch("a", 1, 1, 1, 1)).unwrap();

    // The PUT of batch 2 times out without landing; before A reads the slot
    // back, B seals it.
    a_store.inject(WriteFault::FailBeforeWrite);
    let sealed = Arc::new(AtomicBool::new(false));
    let (hook_store, hook_sealed) = (store.clone(), sealed.clone());
    a_store.set_hook(move |op, key| {
        if op == StoreOp::Get && key.ends_with("0000000002.sbwal") && !hook_sealed.swap(true, Ordering::SeqCst) {
            let (_, _, takeover) = take_over(&hook_store, "b");
            assert_eq!(seqs(&takeover.events), [1]);
        }
    });
    assert!(is_fenced(&a.append(1, 2, &batch("a", 1, 2, 2, 2))));
    assert!(sealed.load(Ordering::SeqCst));
    assert_eq!(store.len(&a.batch_key(1, 2)).unwrap(), 0);
}

#[test]
fn ambiguous_put_that_landed_before_the_seal_counts() {
    let store = shared();
    take_over(&store, "a");
    let (a_store, a) = wal(&store);
    // The PUT lands, the response is lost, and B takes over before the
    // read-back: the batch is below B's seal, so it is durable and A's
    // `Ok` is truthful (B recovered it).
    a_store.inject(WriteFault::DropResponseAfterWrite);
    let done = Arc::new(AtomicBool::new(false));
    let (hook_store, hook_done) = (store.clone(), done.clone());
    a_store.set_hook(move |op, _| {
        if op == StoreOp::Get && !hook_done.swap(true, Ordering::SeqCst) {
            let (_, _, takeover) = take_over(&hook_store, "b");
            assert_eq!(seqs(&takeover.events), [1]);
        }
    });
    a.append(1, 1, &batch("a", 1, 1, 1, 1)).unwrap();
    assert!(is_fenced(&a.append(1, 2, &batch("a", 1, 2, 2, 2))));
}

// ---------------------------------------------------------------------------
// Trimming
// ---------------------------------------------------------------------------

#[test]
fn trimmed_prefix_is_not_mistaken_for_the_first_gap() {
    let store = shared();
    let (a, _, _) = take_over(&store, "a");
    for n in 1..=5 {
        a.append(1, n, &batch("a", 1, n, n, n)).unwrap();
    }
    // Consolidation covered seqs 1..=3.
    commit_flushed(&store, 1, 3);
    a.trim(1, 3).unwrap();
    assert!(matches!(store.get(&a.batch_key(1, 1)), Err(Error::NotFound(_))));
    assert!(store.len(&a.batch_key(1, 4)).unwrap() > 0);
    // Trimming again, or to an older seq, is a no-op.
    a.trim(1, 3).unwrap();
    a.trim(1, 1).unwrap();
    a.append(1, 6, &batch("a", 1, 6, 6, 6)).unwrap();

    let (b, _, _) = take_over(&store, "b");
    let recovered = b.seal_and_recover_epoch(1, 3).unwrap();
    assert_eq!(recovered.iter().map(|b| b.batch_num).collect::<Vec<_>>(), [4, 5, 6]);
    assert_eq!(store.len(&a.batch_key(1, 7)).unwrap(), 0);
    // The trimmed slots stay empty: nothing was sealed at slot 1.
    assert!(matches!(store.get(&a.batch_key(1, 1)), Err(Error::NotFound(_))));

    // A crash between the trim marker and the deletes is recoverable too.
    let (a_store, a2) = wal(&store);
    a2.append(2, 2, &batch("b", 2, 2, 7, 7)).unwrap();
    commit_flushed(&store, 2, 7);
    a_store.inject_after(1, WriteFault::FailBeforeWrite);
    assert!(a2.trim_through_batch(2, 2).is_err());
    let recovered = b.seal_and_recover_epoch(2, 0).unwrap();
    assert!(recovered.is_empty());
    assert_eq!(store.len(&a.batch_key(2, 3)).unwrap(), 0);
    // A seal is never trimmed away.
    assert!(is_fenced(&a2.trim_through_batch(2, 3)));
}

#[test]
fn trim_racing_recovery_restarts_the_scan() {
    let store = shared();
    let (a, _, _) = take_over(&store, "a");
    for n in 1..=4 {
        a.append(1, n, &batch("a", 1, n, n, n)).unwrap();
    }
    // B listed slots 1..=4; before it reads slot 2, A's committed
    // consolidation trims 1..=3.
    let (b_store, b) = wal(&store);
    let raced = Arc::new(AtomicBool::new(false));
    let (hook_store, hook_raced) = (store.clone(), raced.clone());
    b_store.set_hook(move |op, key| {
        if op == StoreOp::Get && key.ends_with("0000000002.sbwal") && !hook_raced.swap(true, Ordering::SeqCst) {
            commit_flushed(&hook_store, 1, 3);
            let (_, a) = wal(&hook_store);
            a.trim(1, 3).unwrap();
        }
    });
    let recovered = b.seal_and_recover_epoch(1, 0).unwrap();
    assert!(raced.load(Ordering::SeqCst));
    assert_eq!(recovered.iter().map(|b| b.batch_num).collect::<Vec<_>>(), [4]);
}

#[test]
fn purge_keeps_seals_so_old_writers_stay_fenced() {
    let store = shared();
    let (a, _, _) = take_over(&store, "a");
    a.append(1, 1, &batch("a", 1, 1, 1, 1)).unwrap();
    a.append(1, 2, &batch("a", 1, 2, 2, 2)).unwrap();
    commit_flushed(&store, 1, 1);
    a.trim(1, 1).unwrap();
    let (b, epoch, takeover) = take_over(&store, "b");
    assert_eq!(seqs(&takeover.events), [2]);
    b.purge_sealed_epochs(epoch).unwrap();
    let left = store.list_prefix(&format!("{PREFIX}/wal/")).unwrap();
    assert_eq!(left, [a.batch_key(1, 3), b.batch_key(2, 1)]);
    assert!(is_fenced(&a.append(1, 3, &batch("a", 1, 3, 3, 3))));
    // The purged epoch is never read again: the next owner starts at epoch 2.
    let (_, _, takeover) = take_over(&store, "c");
    assert_eq!(seqs(&takeover.events), [2]);
}

// ---------------------------------------------------------------------------
// Randomised multi-node simulation
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// Row state of the model: key -> (seq of last write, value or tombstone).
type Rows = BTreeMap<String, (u64, Option<i64>)>;

#[derive(Serialize, Deserialize)]
struct SimSegment {
    rows: Rows,
}

fn apply_event(rows: &mut Rows, event: &CommittedEvent) {
    let (key, value) = match &event.op {
        MutationOp::Put { id, fields, .. } => match fields.get("v") {
            Some(Value::I64(v)) => (id.clone(), Some(*v)),
            other => panic!("unexpected field {other:?}"),
        },
        MutationOp::Delete { id, .. } => (id.clone(), None),
        other => panic!("unexpected op {other:?}"),
    };
    rows.insert(key, (event.seq, value));
}

fn merge_rows(into: &mut Rows, from: Rows) {
    for (key, row) in from {
        match into.get(&key) {
            Some(existing) if existing.0 >= row.0 => {}
            _ => {
                into.insert(key, row);
            }
        }
    }
}

fn segment_key(id: &str) -> String {
    format!("{PREFIX}/segments/{id}.json")
}

/// Cold state as any stateless reader would load it: `manifest.levels`
/// segments plus `manifest.l0`.
fn load_cold_rows(store: &Shared, manifest: &ManifestV2) -> Rows {
    let mut metas: Vec<SegmentMeta> = match &manifest.levels {
        Some(ManifestLevels::Single(key)) => {
            serde_json::from_slice(&store.get(key).unwrap()).unwrap()
        }
        Some(ManifestLevels::PerLevel(_)) => panic!("not used by the simulation"),
        None => Vec::new(),
    };
    metas.extend(manifest.l0.iter().cloned());
    let mut rows = Rows::new();
    for meta in metas {
        let segment: SimSegment =
            serde_json::from_slice(&store.get(&segment_key(&meta.id)).unwrap()).unwrap();
        merge_rows(&mut rows, segment.rows);
    }
    rows
}

fn segment_meta(id: &str, level: u8, min_seq: u64, max_seq: u64, rows: &Rows) -> SegmentMeta {
    SegmentMeta {
        id: id.to_string(),
        level,
        min_seq,
        max_seq,
        min_key: None,
        max_key: None,
        byte_size: 0,
        row_count: rows.len() as u64,
        sync_groups: vec![],
        schema_version: 1,
        footer: FooterLoc { offset: 8, len: 0, crc32: 0 },
    }
}

/// Events above `cursor` as a catching-up client gets them from `packs/`
/// alone: listed by key range, read in order, already seen seqs skipped.
fn read_packs_after(store: &Shared, cursor: u64) -> Vec<CommittedEvent> {
    let listed = store
        .list_prefix_after(
            &format!("{PREFIX}/packs/"),
            Some(&pack_start_after(PREFIX, cursor)),
            None,
        )
        .unwrap();
    let mut seen = cursor;
    let mut out = Vec::new();
    for entry in listed {
        let events: Vec<CommittedEvent> =
            serde_json::from_slice(&store.get(&entry.key).unwrap()).unwrap();
        for event in events {
            if event.seq > seen {
                assert_eq!(event.seq, seen + 1, "pack gap after cursor {cursor}");
                seen = event.seq;
                out.push(event);
            }
        }
    }
    out
}

struct Pending {
    batch: EpochWalBatch,
    uploaded: bool,
}

/// A consolidation whose segment and pack are uploaded, manifest swap pending.
struct Staged {
    manifest: ManifestV2,
    through_batch: u64,
}

struct Owner {
    own: Versioned<OwnershipRecord>,
    epoch: u64,
    manifest: Versioned<ManifestV2>,
    /// Last seq this owner assigned.
    head_seq: u64,
    next_batch: u64,
    /// Batches created but not yet acknowledged.
    pending: BTreeMap<u64, Pending>,
    /// Every batch `<=` this is acknowledged.
    acked_batch: u64,
    /// Acknowledged or recovered events above `manifest.flushed_seq`.
    unflushed: Vec<CommittedEvent>,
    staged: Option<Staged>,
    objects_written: u64,
}

struct SimNode {
    id: String,
    store: Faulty,
    wal: Wal,
    lease: Option<Versioned<NodeLease>>,
    /// Won `own.json` but has not fenced yet.
    claimed: Option<Versioned<OwnershipRecord>>,
    owner: Option<Owner>,
}

#[derive(Default)]
struct Stats {
    takeovers: u64,
    crashed_takeovers: u64,
    fenced_appends: u64,
    fenced_swaps: u64,
    out_of_order_uploads: u64,
    orphans_past_seal: u64,
    consolidations: u64,
    compactions: u64,
    acked_events: u64,
    recovered_unacked: u64,
    ambiguous_puts: u64,
}

struct Sim {
    shared: Shared,
    rng: Rng,
    now_ms: u64,
    nodes: Vec<SimNode>,
    /// Oracle: the one committed history. Index `i` holds seq `i + 1`.
    log: Vec<CommittedEvent>,
    /// Seqs `<=` this were acknowledged to a client.
    acked_seq: u64,
    next_value: i64,
    stats: Stats,
    trace: bool,
}

impl Sim {
    fn new(seed: u64) -> Self {
        let shared = shared();
        let nodes = ["a", "b", "c"]
            .iter()
            .map(|id| {
                let (store, wal) = wal(&shared);
                SimNode {
                    id: id.to_string(),
                    store,
                    wal,
                    lease: None,
                    claimed: None,
                    owner: None,
                }
            })
            .collect();
        Self {
            shared,
            rng: Rng(seed),
            now_ms: 1_000,
            nodes,
            log: Vec::new(),
            acked_seq: 0,
            next_value: 0,
            stats: Stats::default(),
            trace: std::env::var("FENCING_SIM_TRACE").is_ok(),
        }
    }

    /// Record `event` as committed. Two owners committing different events
    /// at one seq (split brain) or a skipped seq fail here.
    fn commit(&mut self, event: &CommittedEvent, by: &str) {
        let index = (event.seq - 1) as usize;
        if index < self.log.len() {
            assert_eq!(&self.log[index], event, "split brain at seq {} by {by}", event.seq);
        } else {
            assert_eq!(index, self.log.len(), "seq gap at {} by {by}", event.seq);
            self.log.push(event.clone());
        }
    }

    fn oracle_rows(&self) -> Rows {
        let mut rows = Rows::new();
        self.log.iter().for_each(|e| apply_event(&mut rows, e));
        rows
    }

    fn step(&mut self) {
        let n = self.rng.below(self.nodes.len() as u64) as usize;
        let action = self.rng.below(100);
        if self.trace {
            let node = &self.nodes[n];
            eprintln!(
                "step node={} action={action} owner_epoch={:?} claimed={:?} log={}",
                node.id,
                node.owner.as_ref().map(|o| o.epoch),
                node.claimed.as_ref().map(|c| c.value.epoch),
                self.log.len()
            );
        }
        if self.trace && std::env::var("FENCING_SIM_TRACE").is_ok_and(|v| v == "2") {
            self.dump();
        }
        match action {
            0..=7 => self.now_ms += self.rng.below(9_000),
            8..=15 => self.renew(n),
            16..=27 => self.claim(n),
            28..=39 => self.fence(n),
            40..=59 => self.write(n),
            60..=79 => self.upload(n),
            80..=86 => self.stage_consolidation(n),
            87..=93 => self.commit_consolidation(n),
            94..=96 => self.compact(n),
            _ => self.crash(n),
        }
    }

    fn crash(&mut self, n: usize) {
        let node = &mut self.nodes[n];
        node.store.clear_faults();
        node.owner = None;
        node.claimed = None;
        node.lease = None;
    }

    fn renew(&mut self, n: usize) {
        let now = self.now_ms;
        let node = &mut self.nodes[n];
        let renewed = match &node.lease {
            Some(lease) => renew_lease(&self.shared, lease, now, TTL_MS),
            None => acquire_lease(&self.shared, &node.id, &format!("http://{}", node.id), now, TTL_MS),
        };
        match renewed {
            Ok(lease) => node.lease = Some(lease),
            // Lost its lease: fail-stop.
            Err(Error::Conflict(_)) => self.crash(n),
            Err(e) => panic!("renew: {e}"),
        }
    }

    fn claim(&mut self, n: usize) {
        if self.nodes[n].owner.is_some() || self.nodes[n].claimed.is_some() {
            return;
        }
        if self.nodes[n].lease.is_none() {
            self.renew(n);
        }
        let now = self.now_ms;
        // One claim in five comes from a health hook that may be wrong about
        // the owner being dead.
        let forced = self.rng.chance(20);
        let node = &mut self.nodes[n];
        let Some(lease) = &node.lease else { return };
        let claimed = if forced {
            takeover_ownership(&self.shared, PREFIX, &lease.value)
        } else {
            acquire_ownership(&self.shared, PREFIX, &lease.value, now)
        };
        match claimed {
            Ok(own) => node.claimed = Some(own),
            Err(Error::Conflict(_)) => {}
            Err(e) => panic!("claim: {e}"),
        }
    }

    fn fence(&mut self, n: usize) {
        let Some(own) = self.nodes[n].claimed.clone() else {
            return;
        };
        let epoch = own.value.epoch;
        let key = manifest_key(PREFIX);
        let (m_epoch, flushed) = read_manifest(&self.shared, &key)
            .unwrap()
            .map_or((0, 0), |m| (m.value.epoch, m.value.flushed_seq));
        if self.rng.chance(35) {
            let fault = match self.rng.below(3) {
                0 => WriteFault::FailBeforeWrite,
                1 => WriteFault::DropResponseAfterWrite,
                _ => WriteFault::Conflict,
            };
            let skip = self.rng.below(5) as usize;
            self.nodes[n].store.inject_after(skip, fault);
        }
        let result = self.nodes[n].wal.takeover_fencing(&key, epoch, m_epoch, flushed);
        self.nodes[n].store.clear_faults();
        let takeover = match result {
            Ok(takeover) => takeover,
            Err(Error::Fenced { .. }) => {
                self.nodes[n].claimed = None;
                return;
            }
            Err(Error::Storage(_) | Error::Conflict(_)) => {
                self.stats.crashed_takeovers += 1;
                // Half the time the process dies; otherwise it retries later.
                if self.rng.chance(50) {
                    self.crash(n);
                }
                return;
            }
            Err(e) => panic!("takeover: {e}"),
        };
        self.stats.takeovers += 1;

        // Zero lost writes: everything committed so far is recovered.
        assert!(
            takeover.head_seq >= self.log.len() as u64,
            "takeover at epoch {epoch} recovered head {} but {} seqs are committed",
            takeover.head_seq,
            self.log.len()
        );
        assert_eq!(takeover.manifest.value.epoch, epoch);
        let id = self.nodes[n].id.clone();
        let before = self.log.len();
        for event in &takeover.events {
            self.commit(event, &id);
        }
        self.stats.recovered_unacked += (self.log.len() - before) as u64;
        assert_eq!(takeover.head_seq, self.log.len() as u64);

        // Cold state plus the recovered tail equals the oracle.
        let mut rows = load_cold_rows(&self.shared, &takeover.manifest.value);
        takeover.events.iter().for_each(|e| apply_event(&mut rows, e));
        assert_eq!(rows, self.oracle_rows(), "state after takeover at epoch {epoch}");

        let node = &mut self.nodes[n];
        if self.rng.chance(70) {
            node.wal.purge_sealed_epochs(epoch).unwrap();
        }
        node.claimed = None;
        node.owner = Some(Owner {
            own,
            epoch,
            head_seq: takeover.head_seq,
            next_batch: takeover.next_batch_num,
            pending: BTreeMap::new(),
            acked_batch: takeover.next_batch_num - 1,
            unflushed: takeover.events,
            manifest: takeover.manifest,
            staged: None,
            objects_written: 0,
        });
    }

    fn write(&mut self, n: usize) {
        let count = 1 + self.rng.below(3);
        let picks: Vec<(u64, bool)> = (0..count)
            .map(|_| (self.rng.below(5), self.rng.chance(20)))
            .collect();
        let node = &mut self.nodes[n];
        let Some(owner) = &mut node.owner else { return };
        if owner.pending.len() >= 4 {
            return;
        }
        let first = owner.head_seq + 1;
        let mut events = Vec::new();
        for (key, delete) in picks {
            owner.head_seq += 1;
            self.next_value += 1;
            let value = (!delete).then_some(self.next_value);
            let tag = format!("{}-{}", node.id, self.next_value);
            events.push(event(owner.head_seq, &format!("k{key}"), value, &tag));
        }
        let batch_num = owner.next_batch;
        owner.next_batch += 1;
        owner.pending.insert(
            batch_num,
            Pending {
                batch: EpochWalBatch {
                    batch_id: format!("{}-e{}-b{batch_num}-{}", node.id, owner.epoch, self.next_value),
                    epoch: owner.epoch,
                    batch_num,
                    first_seq: first,
                    last_seq: owner.head_seq,
                    events,
                },
                uploaded: false,
            },
        );
    }

    fn upload(&mut self, n: usize) {
        let fault = self.rng.chance(25).then(|| match self.rng.below(3) {
            0 => WriteFault::FailBeforeWrite,
            1 => WriteFault::DropResponseAfterWrite,
            _ => WriteFault::Conflict,
        });
        let twice = self.rng.chance(30);
        let pick = self.rng.next();
        let die = self.rng.chance(50);
        let die_before_ack = self.rng.chance(8);
        let node = &mut self.nodes[n];
        let Some(owner) = &mut node.owner else { return };
        // Any batch still in flight may land next: uploads are pipelined.
        let waiting: Vec<u64> = owner
            .pending
            .iter()
            .filter(|(_, p)| !p.uploaded)
            .map(|(num, _)| *num)
            .collect();
        if waiting.is_empty() {
            return;
        }
        let batch_num = waiting[(pick % waiting.len() as u64) as usize];
        if batch_num != waiting[0] || batch_num != owner.acked_batch + 1 {
            self.stats.out_of_order_uploads += 1;
        }
        if let Some(fault) = fault {
            self.stats.ambiguous_puts += 1;
            node.store.inject(fault.clone());
            if twice {
                node.store.inject(fault);
            }
        }
        let epoch = owner.epoch;
        let result = node.wal.append(epoch, batch_num, &owner.pending[&batch_num].batch);
        node.store.clear_faults();
        if self.trace {
            let b = &owner.pending[&batch_num].batch;
            eprintln!("  upload e{epoch} b{batch_num} {}..={} -> {result:?}", b.first_seq, b.last_seq);
        }
        match result {
            Ok(()) => {
                owner.pending.get_mut(&batch_num).unwrap().uploaded = true;
                // Sometimes the process dies right after the PUT landed,
                // before the gate opens: durable, never acknowledged.
                if die_before_ack {
                    self.crash(n);
                    return;
                }
            }
            Err(Error::Fenced { .. }) => {
                self.stats.fenced_appends += 1;
                // Whatever this owner uploaded past the seal is never acked.
                self.stats.orphans_past_seal +=
                    owner.pending.values().filter(|p| p.uploaded).count() as u64;
                node.owner = None;
                return;
            }
            Err(Error::Storage(_) | Error::Conflict(_)) => {
                if die {
                    self.crash(n);
                }
                return;
            }
            Err(e) => panic!("append: {e}"),
        }
        // Output gate: acknowledge batch k only once 1..=k all landed.
        let mut acked = Vec::new();
        while owner
            .pending
            .get(&(owner.acked_batch + 1))
            .is_some_and(|p| p.uploaded)
        {
            owner.acked_batch += 1;
            let done = owner.pending.remove(&owner.acked_batch).unwrap();
            acked.extend(done.batch.events);
        }
        owner.unflushed.extend(acked.iter().cloned());
        let id = node.id.clone();
        for event in &acked {
            self.commit(event, &id);
            self.acked_seq = self.acked_seq.max(event.seq);
            self.stats.acked_events += 1;
        }
    }

    fn stage_consolidation(&mut self, n: usize) {
        let node = &mut self.nodes[n];
        let Some(owner) = &mut node.owner else { return };
        if owner.staged.is_some() || owner.unflushed.is_empty() {
            return;
        }
        let first = owner.unflushed[0].seq;
        let last = owner.unflushed[owner.unflushed.len() - 1].seq;
        assert_eq!(first, owner.manifest.value.flushed_seq + 1);

        let mut rows = Rows::new();
        owner.unflushed.iter().for_each(|e| apply_event(&mut rows, e));
        owner.objects_written += 1;
        let id = format!("{}-e{}-{}", node.id, owner.epoch, owner.objects_written);
        let body = serde_json::to_vec(&SimSegment { rows: rows.clone() }).unwrap();
        self.shared.put(&segment_key(&id), body).unwrap();

        // The pack is uploaded before the manifest swap, create-if-absent.
        let pack = serde_json::to_vec(&owner.unflushed).unwrap();
        match self
            .shared
            .put_if(&pack_key(PREFIX, first, last), pack.clone(), PutCondition::IfAbsent)
        {
            Ok(_) => {}
            // Same seq range, so the same committed events.
            Err(Error::Conflict(_)) => {
                assert_eq!(self.shared.get(&pack_key(PREFIX, first, last)).unwrap(), pack);
            }
            Err(e) => panic!("pack: {e}"),
        }

        let mut manifest = owner.manifest.value.clone();
        manifest.flushed_seq = last;
        manifest.l0.push(segment_meta(&id, 0, first, last, &rows));
        owner.staged = Some(Staged {
            manifest,
            through_batch: owner.acked_batch,
        });
    }

    fn commit_consolidation(&mut self, n: usize) {
        let trim = self.rng.chance(80);
        let crash_in_trim = self.rng.chance(20).then(|| self.rng.below(4) as usize);
        let node = &mut self.nodes[n];
        let Some(owner) = &mut node.owner else { return };
        let Some(staged) = owner.staged.take() else {
            return;
        };
        match swap_manifest(
            &self.shared,
            &manifest_key(PREFIX),
            &owner.manifest.etag,
            &staged.manifest,
        ) {
            Ok(etag) => {
                self.stats.consolidations += 1;
                let flushed = staged.manifest.flushed_seq;
                owner.unflushed.retain(|e| e.seq > flushed);
                owner.manifest = Versioned {
                    value: staged.manifest,
                    etag,
                };
                if trim {
                    if let Some(skip) = crash_in_trim {
                        node.store.inject_after(skip, WriteFault::FailBeforeWrite);
                    }
                    let trimmed = node.wal.trim_through_batch(owner.epoch, staged.through_batch);
                    node.store.clear_faults();
                    assert!(
                        trimmed.is_ok() || crash_in_trim.is_some() || is_fenced(&trimmed),
                        "{trimmed:?}"
                    );
                }
            }
            // The only other writer of manifest.json is a newer owner.
            Err(Error::Fenced { .. }) => {
                self.stats.fenced_swaps += 1;
                node.owner = None;
            }
            Err(e) => panic!("consolidation swap: {e}"),
        }
    }

    fn compact(&mut self, n: usize) {
        let node = &mut self.nodes[n];
        let Some(owner) = &mut node.owner else { return };
        if owner.staged.is_some() || owner.manifest.value.l0.len() < 2 {
            return;
        }
        let rows = load_cold_rows(&self.shared, &owner.manifest.value);
        owner.objects_written += 1;
        let id = format!("{}-e{}-{}", node.id, owner.epoch, owner.objects_written);
        let body = serde_json::to_vec(&SimSegment { rows: rows.clone() }).unwrap();
        self.shared.put(&segment_key(&id), body).unwrap();
        let flushed = owner.manifest.value.flushed_seq;
        let levels_key = format!("{PREFIX}/manifests/{id}.json");
        let levels = vec![segment_meta(&id, 1, 1, flushed, &rows)];
        self.shared
            .put(&levels_key, serde_json::to_vec(&levels).unwrap())
            .unwrap();
        let mut manifest = owner.manifest.value.clone();
        manifest.l0.clear();
        manifest.levels = Some(ManifestLevels::Single(levels_key));
        match swap_manifest(&self.shared, &manifest_key(PREFIX), &owner.manifest.etag, &manifest) {
            Ok(etag) => {
                self.stats.compactions += 1;
                owner.manifest = Versioned {
                    value: manifest,
                    etag,
                };
            }
            Err(Error::Fenced { .. }) => {
                self.stats.fenced_swaps += 1;
                node.owner = None;
            }
            Err(e) => panic!("compaction swap: {e}"),
        }
    }

    /// Checks that hold after every step.
    fn check(&self) {
        // Strictly contiguous, gap-free log.
        for (index, event) in self.log.iter().enumerate() {
            assert_eq!(event.seq, index as u64 + 1);
        }
        assert!(self.acked_seq <= self.log.len() as u64);
        // own.json names at most one owner per epoch; at most one node
        // believes it owns the newest epoch.
        let newest = read_ownership(&self.shared, PREFIX).unwrap().map_or(0, |o| o.value.epoch);
        let mut epochs: Vec<u64> = self
            .nodes
            .iter()
            .filter_map(|node| node.owner.as_ref().map(|o| o.own.value.epoch))
            .collect();
        epochs.sort_unstable();
        epochs.dedup();
        assert_eq!(
            epochs.len(),
            self.nodes.iter().filter(|node| node.owner.is_some()).count(),
            "two nodes hold one epoch"
        );
        assert!(epochs.iter().all(|e| *e <= newest));
        // Packs alone reproduce the flushed part of the log from any cursor.
        if let Some(manifest) = read_manifest(&self.shared, &manifest_key(PREFIX)).unwrap() {
            let flushed = manifest.value.flushed_seq;
            assert!(flushed <= self.log.len() as u64);
            let cursor = if flushed == 0 { 0 } else { self.log.len() as u64 % flushed };
            let from_packs = read_packs_after(&self.shared, cursor);
            assert!(cursor + from_packs.len() as u64 >= flushed, "packs stop short of flushedSeq");
            for event in &from_packs {
                assert_eq!(event, &self.log[(event.seq - 1) as usize], "pack diverges");
            }
        }
    }

    /// A fresh node takes over with no faults: its view must be the oracle.
    fn dump(&self) {
        let manifest = read_manifest(&self.shared, &manifest_key(PREFIX)).unwrap();
        eprintln!("  manifest: {:?}", manifest.map(|m| (m.value.epoch, m.value.flushed_seq)));
        for entry in self.shared.list_prefix_after(&format!("{PREFIX}/wal/"), None, None).unwrap() {
            let range = serde_json::from_slice::<EpochWalBatch>(&self.shared.get(&entry.key).unwrap())
                .map(|b| format!("{}..={} {}", b.first_seq, b.last_seq, b.batch_id))
                .unwrap_or_default();
            eprintln!("  {} size={} {range}", entry.key, entry.size);
        }
    }

    fn final_check(&mut self) {
        if self.trace {
            self.dump();
        }
        let (_, _, takeover) = take_over(&self.shared, "verifier");
        // Nothing committed is missing. Batches that were durable but never
        // acknowledged (their writer died behind the gate) join the history.
        assert!(takeover.head_seq >= self.log.len() as u64, "lost committed seqs");
        for event in &takeover.events {
            self.commit(event, "verifier");
        }
        assert_eq!(takeover.head_seq, self.log.len() as u64, "invented seqs");
        let flushed = takeover.manifest.value.flushed_seq as usize;
        assert_eq!(&takeover.events[..], &self.log[flushed..], "hot tail diverges");
        let mut rows = load_cold_rows(&self.shared, &takeover.manifest.value);
        takeover.events.iter().for_each(|e| apply_event(&mut rows, e));
        assert_eq!(rows, self.oracle_rows(), "reconstructed state diverges");
        // Packs plus the hot tail reproduce the log from every cursor.
        for cursor in 0..=self.log.len() as u64 {
            let mut replay = read_packs_after(&self.shared, cursor);
            let seen = cursor + replay.len() as u64;
            assert!(seen >= flushed as u64 || cursor >= flushed as u64);
            replay.extend(takeover.events.iter().filter(|e| e.seq > seen).cloned());
            assert_eq!(&replay[..], &self.log[cursor as usize..], "cursor {cursor}");
        }
        // Every node that still believes it owns the workspace is fenced on
        // its next write.
        for node in &mut self.nodes {
            let Some(owner) = &mut node.owner else { continue };
            let seq = owner.head_seq + 1;
            let mut late = batch(&node.id, owner.epoch, owner.next_batch, seq, seq);
            late.batch_id = format!("late-{}", node.id);
            for (batch_num, pending) in &owner.pending {
                if !pending.uploaded {
                    late = pending.batch.clone();
                    assert_eq!(*batch_num, late.batch_num);
                    break;
                }
            }
            let appended = node.wal.append(owner.epoch, late.batch_num, &late);
            // A pipelined slot past the seal may still accept the PUT, but
            // the gate never opens: the slot at the seal is taken.
            if appended.is_ok() {
                owner.pending.entry(late.batch_num).or_insert(Pending {
                    batch: late.clone(),
                    uploaded: true,
                });
                let gate = node.wal.batch_key(owner.epoch, owner.acked_batch + 1);
                if late.batch_num != owner.acked_batch + 1 {
                    let slot = self.shared.get(&gate);
                    assert!(
                        matches!(&slot, Ok(data) if data.is_empty())
                            || matches!(slot, Err(Error::NotFound(_))),
                        "ack gate of a fenced owner is open"
                    );
                } else {
                    panic!("fenced owner {} acknowledged a batch", node.id);
                }
            }
            let stale = ManifestV2 {
                flushed_seq: owner.manifest.value.flushed_seq + 1,
                ..owner.manifest.value.clone()
            };
            assert!(is_fenced(&swap_manifest(
                &self.shared,
                &manifest_key(PREFIX),
                &owner.manifest.etag,
                &stale
            )));
        }
    }
}

fn run_simulation(seed: u64, steps: usize) -> Stats {
    let mut sim = Sim::new(seed);
    for _ in 0..steps {
        sim.step();
        sim.check();
    }
    sim.final_check();
    sim.stats
}

#[test]
#[ignore = "randomized sim: run explicitly with cargo test --workspace --release -- --ignored"]
fn randomized_multi_owner_simulation_matches_the_oracle() {
    let seeds: u64 = std::env::var("FENCING_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(150);
    let steps: usize = std::env::var("FENCING_SIM_STEPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(400);
    let mut total = Stats::default();
    let first: u64 = std::env::var("FENCING_SIM_FIRST_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    for seed in first..first + seeds {
        let stats = match std::panic::catch_unwind(|| run_simulation(seed, steps)) {
            Ok(stats) => stats,
            Err(panic) => {
                eprintln!(
                    "simulation failed at seed {seed}: rerun with FENCING_SIM_FIRST_SEED={seed} \
                     FENCING_SIM_SEEDS=1 FENCING_SIM_STEPS={steps} FENCING_SIM_TRACE=1"
                );
                std::panic::resume_unwind(panic);
            }
        };
        total.takeovers += stats.takeovers;
        total.crashed_takeovers += stats.crashed_takeovers;
        total.fenced_appends += stats.fenced_appends;
        total.fenced_swaps += stats.fenced_swaps;
        total.out_of_order_uploads += stats.out_of_order_uploads;
        total.orphans_past_seal += stats.orphans_past_seal;
        total.consolidations += stats.consolidations;
        total.compactions += stats.compactions;
        total.acked_events += stats.acked_events;
        total.recovered_unacked += stats.recovered_unacked;
        total.ambiguous_puts += stats.ambiguous_puts;
    }
    println!(
        "simulation: {seeds} seeds x {steps} steps: {} takeovers ({} interrupted), {} acked events, \
         {} recovered-unacked events, {} fenced appends, {} fenced manifest swaps, \
         {} out-of-order uploads, {} orphans past a seal, {} consolidations, {} compactions, \
         {} faulted PUTs",
        total.takeovers,
        total.crashed_takeovers,
        total.acked_events,
        total.recovered_unacked,
        total.fenced_appends,
        total.fenced_swaps,
        total.out_of_order_uploads,
        total.orphans_past_seal,
        total.consolidations,
        total.compactions,
        total.ambiguous_puts,
    );
    // The run must actually exercise what it claims to check.
    if seeds >= 20 && steps >= 200 {
        for (name, count) in [
            ("takeovers", total.takeovers),
            ("interrupted takeovers", total.crashed_takeovers),
            ("fenced appends", total.fenced_appends),
            ("fenced manifest swaps", total.fenced_swaps),
            ("out-of-order uploads", total.out_of_order_uploads),
            ("orphans past a seal", total.orphans_past_seal),
            ("consolidations", total.consolidations),
            ("compactions", total.compactions),
            ("acked events", total.acked_events),
            ("recovered unacknowledged events", total.recovered_unacked),
        ] {
            assert!(count > 0, "simulation never produced {name}");
        }
    }
}
