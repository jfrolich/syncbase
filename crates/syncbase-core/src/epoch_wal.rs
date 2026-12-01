//! Single-owner coordination over a shared object store (RFC 0002, multi-node
//! hosts): per-node leases, the per-workspace ownership record, the
//! epoch-fenced object WAL and the takeover that fences a previous owner.
//!
//! Safety never depends on clocks. A node lease's expiry only decides when a
//! contender *may* claim a workspace; what stops the previous owner is the
//! 0-byte seal in its epoch WAL and the epoch in `manifest.json`.
//!
//! Two rules go beyond the RFC text, both needed for recovery to be complete:
//!
//! - **Carry-over.** Takeover copies the recovered, unflushed events into
//!   batch 1 of the new epoch *before* it raises `manifest.epoch`. A later
//!   takeover scans only `manifest.epoch ..`, so without the copy a crash
//!   right after the raise would strand those events in an epoch nobody
//!   reads again.
//! - **Trim floor.** Trimming consolidated batches of an epoch first writes a
//!   `trim-<n>` marker. The "first gap" search starts after the highest
//!   marker, so a trimmed prefix is never mistaken for a gap at slot 1.

use std::collections::BTreeMap;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::manifest::ManifestV2;
use crate::mutation::CommittedEvent;
use crate::storage::{ConditionalGetResult, ObjectStore, PutCondition};

/// A decoded JSON object together with the etag it was read or written at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Versioned<T> {
    pub value: T,
    pub etag: String,
}

/// One lease per cluster node at `nodes/<node_id>.json`, renewed by the node
/// itself. Liveness hint only: an expired lease lets others claim the node's
/// workspaces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeLease {
    pub node_id: String,
    pub owner_url: String,
    #[serde(rename = "expiresAt")]
    pub expires_at_ms: u64,
}

/// Per-workspace ownership at `<prefix>/own.json`. Written on activation,
/// takeover and release only, never renewed. `epoch` grows by one on every
/// change of owner; an empty `node_id` means released.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OwnershipRecord {
    pub node_id: String,
    pub owner_url: String,
    pub epoch: u64,
}

pub fn node_lease_key(node_id: &str) -> String {
    format!("nodes/{node_id}.json")
}

pub fn ownership_key(prefix: &str) -> String {
    format!("{prefix}/own.json")
}

pub fn manifest_key(prefix: &str) -> String {
    format!("{prefix}/manifest.json")
}

/// `packs/<lastSeq, 20d>-<firstSeq, 20d>.sbpack`: ordered by last seq, so a
/// listing with `start_after = pack_start_after(prefix, s)` returns every pack
/// that can hold a seq above `s`.
pub fn pack_key(prefix: &str, first_seq: u64, last_seq: u64) -> String {
    format!("{prefix}/packs/{last_seq:020}-{first_seq:020}.sbpack")
}

pub fn pack_start_after(prefix: &str, after_seq: u64) -> String {
    format!("{prefix}/packs/{after_seq:020}")
}

fn to_json<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|e| Error::Serialization(e.to_string()))
}

fn read_json<T: DeserializeOwned, S: ObjectStore + ?Sized>(
    store: &S,
    key: &str,
) -> Result<Option<Versioned<T>>> {
    match store.get_if_modified(key, None)? {
        ConditionalGetResult::Hit(read) => {
            let value = serde_json::from_slice(&read.data)
                .map_err(|e| Error::Serialization(format!("{key}: {e}")))?;
            Ok(Some(Versioned {
                value,
                etag: read.etag,
            }))
        }
        ConditionalGetResult::NotFound | ConditionalGetResult::NotModified => Ok(None),
    }
}

/// Create or replace `key` given what was last read there.
fn swap_json<T: Serialize, S: ObjectStore + ?Sized>(
    store: &S,
    key: &str,
    previous_etag: Option<&str>,
    value: T,
) -> Result<Versioned<T>> {
    let cond = match previous_etag {
        Some(etag) => PutCondition::IfMatch(etag.to_string()),
        None => PutCondition::IfAbsent,
    };
    let etag = store.put_if(key, to_json(&value)?, cond)?;
    Ok(Versioned { value, etag })
}

// ---------------------------------------------------------------------------
// Node leases
// ---------------------------------------------------------------------------

pub fn read_lease<S: ObjectStore + ?Sized>(
    store: &S,
    node_id: &str,
) -> Result<Option<Versioned<NodeLease>>> {
    read_json(store, &node_lease_key(node_id))
}

/// Take this node's own lease at start-up (also over a stale lease left by an
/// earlier process with the same id). `Error::Conflict` if another process
/// with this id wrote the lease at the same moment.
pub fn acquire_lease<S: ObjectStore + ?Sized>(
    store: &S,
    node_id: &str,
    owner_url: &str,
    now_ms: u64,
    ttl_ms: u64,
) -> Result<Versioned<NodeLease>> {
    let previous = read_lease(store, node_id)?;
    swap_json(
        store,
        &node_lease_key(node_id),
        previous.as_ref().map(|p| p.etag.as_str()),
        NodeLease {
            node_id: node_id.to_string(),
            owner_url: owner_url.to_string(),
            expires_at_ms: now_ms.saturating_add(ttl_ms),
        },
    )
}

/// Extend the lease. `Error::Conflict` means the lease is no longer the one
/// this process holds: the node must stop serving all its workspaces.
pub fn renew_lease<S: ObjectStore + ?Sized>(
    store: &S,
    lease: &Versioned<NodeLease>,
    now_ms: u64,
    ttl_ms: u64,
) -> Result<Versioned<NodeLease>> {
    swap_json(
        store,
        &node_lease_key(&lease.value.node_id),
        Some(&lease.etag),
        NodeLease {
            expires_at_ms: now_ms.saturating_add(ttl_ms),
            ..lease.value.clone()
        },
    )
}

/// Expire the lease at once (graceful shutdown), so others need not wait for
/// the TTL.
pub fn release_lease<S: ObjectStore + ?Sized>(
    store: &S,
    lease: &Versioned<NodeLease>,
) -> Result<()> {
    swap_json(
        store,
        &node_lease_key(&lease.value.node_id),
        Some(&lease.etag),
        NodeLease {
            expires_at_ms: 0,
            ..lease.value.clone()
        },
    )
    .map(|_| ())
}

// ---------------------------------------------------------------------------
// Workspace ownership
// ---------------------------------------------------------------------------

pub fn read_ownership<S: ObjectStore + ?Sized>(
    store: &S,
    prefix: &str,
) -> Result<Option<Versioned<OwnershipRecord>>> {
    read_json(store, &ownership_key(prefix))
}

fn claim_ownership<S: ObjectStore + ?Sized>(
    store: &S,
    prefix: &str,
    previous: Option<&Versioned<OwnershipRecord>>,
    me: &NodeLease,
) -> Result<Versioned<OwnershipRecord>> {
    swap_json(
        store,
        &ownership_key(prefix),
        previous.map(|p| p.etag.as_str()),
        OwnershipRecord {
            node_id: me.node_id.clone(),
            owner_url: me.owner_url.clone(),
            epoch: previous.map_or(0, |p| p.value.epoch) + 1,
        },
    )
}

/// Step 1 of takeover: claim the workspace at `epoch + 1`.
///
/// Succeeds when the workspace has no owner, was released, is recorded under
/// this node's own id (a restarted process), or its owner's node lease is
/// missing or expired at `now_ms`. Otherwise, and when another contender wins
/// the swap, returns `Error::Conflict`: reload `own.json` and forward to the
/// owner it names. The claim alone fences nobody; `takeover_fencing` must
/// follow before the node serves.
pub fn acquire_ownership<S: ObjectStore + ?Sized>(
    store: &S,
    prefix: &str,
    me: &NodeLease,
    now_ms: u64,
) -> Result<Versioned<OwnershipRecord>> {
    let previous = read_ownership(store, prefix)?;
    if let Some(current) = &previous {
        let holder = &current.value.node_id;
        if !holder.is_empty() && holder != &me.node_id {
            let alive = read_lease(store, holder)?
                .is_some_and(|lease| lease.value.expires_at_ms > now_ms);
            if alive {
                return Err(Error::Conflict(format!(
                    "'{prefix}' is owned by live node '{holder}' at epoch {}",
                    current.value.epoch
                )));
            }
        }
    }
    claim_ownership(store, prefix, previous.as_ref(), me)
}

/// Step 1 of takeover without the lease check, for a cluster health hook that
/// reports the owner dead. A wrong report costs availability only: the
/// displaced owner is fenced by the seal like any zombie.
pub fn takeover_ownership<S: ObjectStore + ?Sized>(
    store: &S,
    prefix: &str,
    me: &NodeLease,
) -> Result<Versioned<OwnershipRecord>> {
    let previous = read_ownership(store, prefix)?;
    claim_ownership(store, prefix, previous.as_ref(), me)
}

/// Graceful handoff: mark the workspace unowned, keeping its epoch.
/// `Error::Fenced` if another node already claimed it.
pub fn release_ownership<S: ObjectStore + ?Sized>(
    store: &S,
    prefix: &str,
    held: &Versioned<OwnershipRecord>,
) -> Result<()> {
    let released = OwnershipRecord {
        node_id: String::new(),
        owner_url: String::new(),
        epoch: held.value.epoch,
    };
    match swap_json(store, &ownership_key(prefix), Some(&held.etag), released) {
        Ok(_) => Ok(()),
        Err(Error::Conflict(_)) => Err(Error::Fenced {
            epoch: held.value.epoch,
        }),
        Err(e) => Err(e),
    }
}

// ---------------------------------------------------------------------------
// Manifest swaps
// ---------------------------------------------------------------------------

pub fn read_manifest<S: ObjectStore + ?Sized>(
    store: &S,
    manifest_key: &str,
) -> Result<Option<Versioned<ManifestV2>>> {
    read_json(store, manifest_key)
}

/// Swap `manifest.json` as the owner of `manifest.epoch` (consolidation or
/// compaction). `previous_etag` is the etag the owner last read or wrote.
/// A lost swap returns `Error::Fenced` when a newer owner raised the epoch,
/// `Error::Conflict` otherwise.
pub fn swap_manifest<S: ObjectStore + ?Sized>(
    store: &S,
    manifest_key: &str,
    previous_etag: &str,
    manifest: &ManifestV2,
) -> Result<String> {
    match store.put_if(
        manifest_key,
        manifest.to_json()?,
        PutCondition::IfMatch(previous_etag.to_string()),
    ) {
        Ok(etag) => Ok(etag),
        Err(Error::Conflict(reason)) => {
            let newer = read_manifest(store, manifest_key)?
                .is_some_and(|current| current.value.epoch > manifest.epoch);
            if newer {
                Err(Error::Fenced {
                    epoch: manifest.epoch,
                })
            } else {
                Err(Error::Conflict(reason))
            }
        }
        Err(e) => Err(e),
    }
}

// ---------------------------------------------------------------------------
// Epoch WAL
// ---------------------------------------------------------------------------

/// One committed batch stored at `wal/e<epoch>/<batch_num>.sbwal`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EpochWalBatch {
    /// Unique per write attempt series: lets the writer recognise its own
    /// batch when a PUT's outcome is unknown.
    pub batch_id: String,
    pub epoch: u64,
    pub batch_num: u64,
    pub first_seq: u64,
    pub last_seq: u64,
    pub events: Vec<CommittedEvent>,
}

/// What `takeover_fencing` hands the new owner.
#[derive(Debug, Clone, PartialEq)]
pub struct Takeover {
    /// `manifest.json` as fenced at the new epoch, with its etag for the
    /// owner's next swap.
    pub manifest: Versioned<ManifestV2>,
    /// Durable events above `manifest.flushed_seq`, contiguous in seq order.
    pub events: Vec<CommittedEvent>,
    /// `manifest.flushed_seq`, or the last recovered seq if any.
    pub head_seq: u64,
    /// First free batch slot of the new epoch (2 after a carry-over batch).
    pub next_batch_num: u64,
}

const WAL_SUFFIX: &str = ".sbwal";
const TRIM_MARKER: &str = "trim-";
/// Rounds a sealer keeps chasing a writer that fills the gap first.
const MAX_SEAL_ROUNDS: usize = 10_000;
const APPEND_ATTEMPTS: usize = 3;

/// What one listing of `wal/e<epoch>/` shows.
#[derive(Debug, Default)]
struct EpochListing {
    /// Batches `1..=floor` were consolidated and may be gone.
    floor: u64,
    /// Batch slot -> object size (0 = seal).
    slots: BTreeMap<u64, u64>,
    markers: Vec<u64>,
}

enum Slot {
    Empty,
    Seal,
    Batch(EpochWalBatch),
}

/// Epoch-fenced hot WAL on a conditional-write object store.
///
/// Every batch is one create-if-absent PUT. The writer may upload batches out
/// of order (pipelining) but must acknowledge batch `k` only after `append`
/// returned `Ok` for every batch `1..=k` of its epoch.
#[derive(Debug)]
pub struct ObjectEpochWalStore<S: ObjectStore> {
    store: S,
    prefix: String,
}

impl<S: ObjectStore> ObjectEpochWalStore<S> {
    /// `prefix` is the workspace partition prefix, without a trailing slash.
    pub fn new(store: S, prefix: impl Into<String>) -> Self {
        Self {
            store,
            prefix: prefix.into(),
        }
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    fn epoch_prefix(&self, epoch: u64) -> String {
        format!("{}/wal/e{epoch:010}/", self.prefix)
    }

    pub fn batch_key(&self, epoch: u64, batch_num: u64) -> String {
        format!("{}{batch_num:010}{WAL_SUFFIX}", self.epoch_prefix(epoch))
    }

    fn marker_key(&self, epoch: u64, batch_num: u64) -> String {
        format!("{}{TRIM_MARKER}{batch_num:010}", self.epoch_prefix(epoch))
    }

    fn list_epoch(&self, epoch: u64) -> Result<EpochListing> {
        let dir = self.epoch_prefix(epoch);
        let mut listing = EpochListing::default();
        for entry in self.store.list_prefix_after(&dir, None, None)? {
            let name = &entry.key[dir.len()..];
            if let Some(n) = name.strip_suffix(WAL_SUFFIX).and_then(|s| s.parse().ok()) {
                listing.slots.insert(n, entry.size);
            } else if let Some(n) = name.strip_prefix(TRIM_MARKER).and_then(|s| s.parse().ok()) {
                listing.markers.push(n);
                listing.floor = listing.floor.max(n);
            }
        }
        Ok(listing)
    }

    fn read_slot(&self, epoch: u64, batch_num: u64) -> Result<Slot> {
        let key = self.batch_key(epoch, batch_num);
        let data = match self.store.get(&key) {
            Ok(data) => data,
            Err(Error::NotFound(_)) => return Ok(Slot::Empty),
            Err(e) => return Err(e),
        };
        if data.is_empty() {
            return Ok(Slot::Seal);
        }
        let batch: EpochWalBatch = serde_json::from_slice(&data)
            .map_err(|e| Error::Serialization(format!("{key}: {e}")))?;
        if batch.epoch != epoch || batch.batch_num != batch_num {
            return Err(Error::Storage(format!(
                "{key} holds batch {} of epoch {}",
                batch.batch_num, batch.epoch
            )));
        }
        Ok(Slot::Batch(batch))
    }

    /// Persist `batch` at slot `batch_num` of `epoch` (create-if-absent).
    ///
    /// - `Ok(())`: the batch is durable in its slot. Retrying a batch that
    ///   already landed is `Ok` too (recognised by `batch_id`).
    /// - `Err(Error::Fenced)`: the slot holds a seal (or someone else's
    ///   batch). A newer owner took over; never acknowledge this batch or any
    ///   later one, and stop serving.
    /// - Any other error: outcome unknown even after reading the slot back.
    ///   Do not acknowledge; calling `append` again with the same batch is
    ///   safe.
    pub fn append(&self, epoch: u64, batch_num: u64, batch: &EpochWalBatch) -> Result<()> {
        if batch.epoch != epoch || batch.batch_num != batch_num {
            return Err(Error::Validation(format!(
                "batch is {}/{} but was appended at {epoch}/{batch_num}",
                batch.epoch, batch.batch_num
            )));
        }
        if batch_num == 0 || batch.events.is_empty() || batch.first_seq > batch.last_seq {
            return Err(Error::Validation(
                "a WAL batch needs a slot >= 1 and at least one event".to_string(),
            ));
        }
        let key = self.batch_key(epoch, batch_num);
        let bytes = to_json(batch)?;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let failure = match self.store.put_if(&key, bytes.clone(), PutCondition::IfAbsent) {
                Ok(_) => return Ok(()),
                Err(e @ (Error::Conflict(_) | Error::Storage(_))) => e,
                Err(e) => return Err(e),
            };
            // Conflict, or a failure that may hide a PUT that landed: the
            // slot itself tells which.
            match self.read_slot(epoch, batch_num)? {
                Slot::Batch(found) if found.batch_id == batch.batch_id => return Ok(()),
                Slot::Batch(_) | Slot::Seal => return Err(Error::Fenced { epoch }),
                Slot::Empty if attempt < APPEND_ATTEMPTS => {}
                Slot::Empty => return Err(failure),
            }
        }
    }

    /// Step 2 of takeover for one epoch: seal it at its first gap and return
    /// the batches before the seal whose `last_seq > after_seq`.
    ///
    /// The gap `g` is the first slot after the trim floor that holds no
    /// batch. The seal is a 0-byte object created only if `g` is absent; if
    /// the epoch's writer fills `g` first, the search moves on. A batch
    /// uploaded past the gap (pipelined, never acknowledged) is ignored.
    /// Sealing an already sealed epoch returns the same batches, so the call
    /// is safe to repeat.
    pub fn seal_and_recover_epoch(&self, epoch: u64, after_seq: u64) -> Result<Vec<EpochWalBatch>> {
        'relist: for _ in 0..MAX_SEAL_ROUNDS {
            let listing = self.list_epoch(epoch)?;
            let mut gap = listing.floor + 1;
            while listing.slots.get(&gap).is_some_and(|size| *size > 0) {
                gap += 1;
            }
            if !listing.slots.contains_key(&gap) {
                match self
                    .store
                    .put_if(&self.batch_key(epoch, gap), Vec::new(), PutCondition::IfAbsent)
                {
                    Ok(_) => {}
                    // The writer filled the gap, or another sealer sealed it.
                    Err(Error::Conflict(_)) => continue 'relist,
                    Err(e) => return Err(e),
                }
            }
            let mut batches = Vec::new();
            for batch_num in listing.floor + 1..gap {
                match self.read_slot(epoch, batch_num)? {
                    Slot::Batch(batch) => {
                        if batch.last_seq > after_seq {
                            batches.push(batch);
                        }
                    }
                    // Trimmed after the listing by a consolidation that had
                    // already committed: the new listing shows its floor.
                    Slot::Empty => continue 'relist,
                    Slot::Seal => {
                        return Err(Error::Storage(format!(
                            "epoch {epoch} slot {batch_num} turned into a seal"
                        )))
                    }
                }
            }
            return Ok(batches);
        }
        Err(Error::Storage(format!(
            "could not seal epoch {epoch} in {MAX_SEAL_ROUNDS} rounds"
        )))
    }

    /// Steps 2 and 3 of takeover, run by the node that just claimed
    /// `new_epoch` in `own.json`.
    ///
    /// `manifest_epoch` and `flushed_seq` are the caller's reading of
    /// `manifest.json` (0 and 0 when it does not exist yet); the manifest is
    /// re-read before it is swapped, so a consolidation that landed in
    /// between is honoured.
    ///
    /// 1. Seal every epoch in `manifest_epoch .. new_epoch` at its first gap
    ///    and collect the batches before each seal. Several epochs are open
    ///    when earlier takeovers crashed before raising `manifest.epoch`.
    /// 2. Copy the recovered events into batch 1 of `new_epoch`.
    /// 3. Swap `manifest.json` to `epoch = new_epoch`, which fails every
    ///    in-flight consolidation or compaction of an older epoch.
    ///
    /// `Error::Fenced` means a newer owner exists. On any other error the
    /// call may be repeated, with a fresh reading of the manifest, until the
    /// owner appends its first batch.
    pub fn takeover_fencing(
        &self,
        manifest_key: &str,
        new_epoch: u64,
        manifest_epoch: u64,
        flushed_seq: u64,
    ) -> Result<Takeover> {
        if new_epoch == 0 || manifest_epoch > new_epoch {
            return Err(Error::Fenced { epoch: new_epoch });
        }
        let mut events: Vec<CommittedEvent> = Vec::new();
        let mut last_seq = flushed_seq;
        // Epoch 0 is a host without an object WAL (Durable Objects).
        for epoch in manifest_epoch.max(1)..new_epoch {
            for batch in self.seal_and_recover_epoch(epoch, flushed_seq)? {
                // A later epoch starts with a copy of what it recovered.
                for event in batch.events {
                    if event.seq > last_seq {
                        last_seq = event.seq;
                        events.push(event);
                    }
                }
            }
        }
        // Slot 1 of the new epoch is reserved for the carry-over batch. An
        // earlier, interrupted run of this same takeover may have written it
        // already, and it then stays there even if a consolidation of the old
        // epoch has since flushed everything it holds.
        let carry_id = format!("carry-e{new_epoch}");
        let mut next_batch_num = 1;
        match self.read_slot(new_epoch, 1)? {
            Slot::Seal => return Err(Error::Fenced { epoch: new_epoch }),
            Slot::Batch(carry) if carry.batch_id == carry_id => {
                if manifest_epoch == new_epoch {
                    // The manifest swap landed too (its response was lost):
                    // the older epochs are no longer scanned, what they held
                    // is in the carry-over batch.
                    events = carry.events;
                }
                next_batch_num = 2;
            }
            Slot::Batch(_) => {
                return Err(Error::Validation(format!(
                    "epoch {new_epoch} already has batches: its takeover is complete"
                )));
            }
            Slot::Empty => {
                if let (Some(first), Some(last)) = (events.first(), events.last()) {
                    let carry = EpochWalBatch {
                        batch_id: carry_id,
                        epoch: new_epoch,
                        batch_num: 1,
                        first_seq: first.seq,
                        last_seq: last.seq,
                        events: events.clone(),
                    };
                    self.append(new_epoch, 1, &carry)?;
                    next_batch_num = 2;
                }
            }
        }
        let manifest = loop {
            let swapped = match read_manifest(&self.store, manifest_key)? {
                Some(current) if current.value.epoch > new_epoch => {
                    return Err(Error::Fenced { epoch: new_epoch });
                }
                // A repeated call: this owner already fenced the manifest.
                Some(current) if current.value.epoch == new_epoch => Ok(current),
                Some(current) => swap_json(
                    &self.store,
                    manifest_key,
                    Some(&current.etag),
                    ManifestV2 {
                        epoch: new_epoch,
                        ..current.value
                    },
                ),
                None => swap_json(
                    &self.store,
                    manifest_key,
                    None,
                    ManifestV2 {
                        epoch: new_epoch,
                        ..ManifestV2::new()
                    },
                ),
            };
            match swapped {
                Ok(manifest) => break manifest,
                // A consolidation of the old epoch, or another takeover,
                // landed first: read again.
                Err(Error::Conflict(_)) => continue,
                Err(e) => return Err(e),
            }
        };
        let flushed = manifest.value.flushed_seq;
        events.retain(|event| event.seq > flushed);
        let mut head_seq = flushed;
        for event in &events {
            if event.seq != head_seq + 1 {
                return Err(Error::Storage(format!(
                    "recovered WAL jumps from seq {head_seq} to {}",
                    event.seq
                )));
            }
            head_seq = event.seq;
        }
        Ok(Takeover {
            manifest,
            events,
            head_seq,
            next_batch_num,
        })
    }

    /// Delete batches `1..=through_batch` of `epoch` after the consolidation
    /// covering them committed to `manifest.json`. Writes the trim marker
    /// first, so a crash part-way leaves a recoverable epoch. Never deletes
    /// a seal; `Error::Fenced` if a seal sits inside the range.
    pub fn trim_through_batch(&self, epoch: u64, through_batch: u64) -> Result<()> {
        let listing = self.list_epoch(epoch)?;
        if through_batch <= listing.floor && listing.slots.range(..=through_batch).next().is_none()
        {
            return Ok(());
        }
        if listing
            .slots
            .range(..=through_batch)
            .any(|(_, size)| *size == 0)
        {
            return Err(Error::Fenced { epoch });
        }
        if through_batch > listing.floor {
            self.store
                .put(&self.marker_key(epoch, through_batch), Vec::new())?;
        }
        for (batch_num, _) in listing.slots.range(..=through_batch) {
            self.store.delete(&self.batch_key(epoch, *batch_num))?;
        }
        for marker in listing.markers {
            if marker < through_batch {
                self.store.delete(&self.marker_key(epoch, marker))?;
            }
        }
        Ok(())
    }

    /// Delete the leading batches of `epoch` that lie entirely at or below
    /// `up_to_seq` (`manifest.flushed_seq` after a consolidation).
    pub fn trim(&self, epoch: u64, up_to_seq: u64) -> Result<()> {
        let listing = self.list_epoch(epoch)?;
        let mut through = listing.floor;
        while listing.slots.get(&(through + 1)).is_some_and(|size| *size > 0) {
            match self.read_slot(epoch, through + 1)? {
                Slot::Batch(batch) if batch.last_seq <= up_to_seq => through += 1,
                _ => break,
            }
        }
        if through == listing.floor {
            return Ok(());
        }
        self.trim_through_batch(epoch, through)
    }

    /// Delete the batches and trim markers of every epoch below
    /// `below_epoch`, keeping the seals (a seal must outlive any writer of
    /// its epoch). Only the owner whose takeover set
    /// `manifest.epoch = below_epoch` may call this: its takeover copied
    /// everything still needed out of those epochs.
    pub fn purge_sealed_epochs(&self, below_epoch: u64) -> Result<()> {
        let dir = format!("{}/wal/e", self.prefix);
        for entry in self.store.list_prefix_after(&dir, None, None)? {
            let Some((epoch, name)) = entry.key[dir.len()..].split_once('/') else {
                continue;
            };
            let Ok(epoch) = epoch.parse::<u64>() else {
                continue;
            };
            if epoch >= below_epoch {
                continue;
            }
            let is_batch = name.ends_with(WAL_SUFFIX) && entry.size > 0;
            if is_batch || name.starts_with(TRIM_MARKER) {
                self.store.delete(&entry.key)?;
            }
        }
        Ok(())
    }
}
