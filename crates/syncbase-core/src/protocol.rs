use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::mutation::CommittedEvent;
use crate::value::RowKey;

/// Compute a 30-bit FNV-1a subscription hash for a `(model, index_name, key_value)`
/// partial-load slice, matching Linear's compact subscription representation.
pub fn subscription_hash(model: &str, index_name: &str, key_value: &str) -> u32 {
    const FNV_OFFSET: u32 = 0x811c_9dc5;
    const FNV_PRIME: u32 = 0x0100_0193;
    let mut hash = FNV_OFFSET;
    for part in [model.as_bytes(), b"\x1f", index_name.as_bytes(), b"\x1f", key_value.as_bytes()] {
        for &b in part {
            hash ^= b as u32;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
    }
    hash & 0x3fff_ffff
}

/// Filter describing which events a connected client is authorized and subscribed to receive.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncFilter {
    /// Sync groups the authenticated user belongs to (authorization).
    pub sync_groups: BTreeSet<String>,
    /// Loaded partial-index subscription hashes (routing optimization).
    /// Empty means receive all authorized deltas for subscribed models.
    pub subscriptions: BTreeSet<u32>,
}

impl SyncFilter {
    pub fn allows_sync_groups(&self, row_groups: &BTreeSet<String>) -> bool {
        if row_groups.is_empty() {
            return true;
        }
        row_groups.iter().any(|g| self.sync_groups.contains(g))
    }

    pub fn allows_subscriptions(&self, row_subscription_hashes: &[u32]) -> bool {
        if self.subscriptions.is_empty() || row_subscription_hashes.is_empty() {
            return true;
        }
        row_subscription_hashes
            .iter()
            .any(|h| self.subscriptions.contains(h))
    }
}

/// Server rejection for a client's optimistic mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RejectedEvent {
    pub client_event_id: String,
    pub reason: String,
}

/// A row left the reader's audience at this source position. Scalar and
/// single-source legacy pages can supply the position on the batch instead.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Eviction {
    #[serde(flatten)]
    pub key: RowKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

/// Authoritative batch pushed from the server (or fetched via `/sync/delta`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerBatch {
    pub events: Vec<CommittedEvent>,
    /// The unlogged host already filtered events by workspace, partition or room cursor.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub source_filtered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_seqs: Option<std::collections::BTreeMap<String, u64>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evicted_keys: Vec<Eviction>,
    #[serde(default)]
    pub rejected: Vec<RejectedEvent>,
    /// Authoritative head sequence number covered by this batch.
    pub head_seq: u64,
}

/// A row a write, a server batch, a hydration or a job changed: whether it is
/// now absent or deleted in the view. Live queries re-check the row by key
/// (`live::LiveTable::observe`); which fields changed is not tracked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AffectedRow {
    pub key: RowKey,
    pub deleted: bool,
}

/// Ephemeral awareness/presence message (rich-text cursors, selections, typing).
/// Routed directly by Fan-out DOs without touching the Sequencer or WAL.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AwarenessFrame {
    pub channel: String,
    pub client_id: String,
    pub user_id: String,
    pub payload: Vec<u8>,
    pub timestamp_ms: u64,
}

/// Two live rows of different partitions with one `(model, id)`. IDs are the app's to keep
/// unique; when they are not, a replica shows the row of the partition whose name sorts first
/// and reports the other here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdClash {
    pub key: RowKey,
    /// The partition whose row is shown.
    pub shown: String,
    /// The partition whose row is not.
    pub hidden: String,
}
