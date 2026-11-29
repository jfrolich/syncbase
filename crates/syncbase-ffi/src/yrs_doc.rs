//! Thread-safe `yrs` (Yjs-compatible) rich-text document for native apps.

use std::sync::{Arc, Mutex, MutexGuard};

use yrs::updates::decoder::Decode;
use yrs::{Doc, GetString, OffsetKind, Options, ReadTxn, StateVector, Text, Transact, Update};

use crate::{FfiError, FfiResult};

fn yrs_err(e: impl std::fmt::Display) -> FfiError {
    FfiError::Yrs { msg: e.to_string() }
}

/// A `yrs::Doc` holding named text fields. Text indexes count UTF-16 code
/// units, matching Yjs in JS and native string indexes in Swift/Kotlin.
/// Every edit returns the v1 binary update to send to other replicas (or
/// append as a `CrdtUpdate` on a `yrs` CRDT field).
#[derive(uniffi::Object)]
pub struct YrsDocument {
    doc: Mutex<Doc>,
}

impl YrsDocument {
    fn lock(&self) -> MutexGuard<'_, Doc> {
        // A poisoned yrs doc is still structurally valid: edits are applied
        // inside a transaction that commits on drop.
        self.doc.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn edit(
        &self,
        field: &str,
        f: impl FnOnce(&yrs::TextRef, &mut yrs::TransactionMut),
    ) -> Vec<u8> {
        let doc = self.lock();
        let text = doc.get_or_insert_text(field);
        let mut txn = doc.transact_mut();
        f(&text, &mut txn);
        txn.encode_update_v1()
    }
}

#[uniffi::export]
impl YrsDocument {
    /// Empty document.
    #[uniffi::constructor]
    pub fn new() -> Arc<Self> {
        let options = Options {
            offset_kind: OffsetKind::Utf16,
            ..Options::default()
        };
        Arc::new(Self {
            doc: Mutex::new(Doc::with_options(options)),
        })
    }

    /// Document initialized from a v1 update (e.g. a stored checkpoint).
    #[uniffi::constructor]
    pub fn from_update(update: Vec<u8>) -> FfiResult<Arc<Self>> {
        let doc = Self::new();
        doc.apply_update(update)?;
        Ok(doc)
    }

    /// Apply a remote v1 update (idempotent, commutative).
    pub fn apply_update(&self, update: Vec<u8>) -> FfiResult<()> {
        let update = Update::decode_v1(&update).map_err(yrs_err)?;
        let doc = self.lock();
        let mut txn = doc.transact_mut();
        txn.apply_update(update).map_err(yrs_err)
    }

    /// Full document state as one v1 update.
    pub fn encode_state_as_update(&self) -> Vec<u8> {
        let doc = self.lock();
        let txn = doc.transact();
        txn.encode_state_as_update_v1(&StateVector::default())
    }

    /// v1-encoded state vector (send to a peer to request a diff).
    pub fn encode_state_vector(&self) -> Vec<u8> {
        use yrs::updates::encoder::Encode;
        let doc = self.lock();
        let txn = doc.transact();
        txn.state_vector().encode_v1()
    }

    /// Changes a peer with `remote_state_vector` is missing, as a v1 update.
    pub fn encode_diff(&self, remote_state_vector: Vec<u8>) -> FfiResult<Vec<u8>> {
        let sv = StateVector::decode_v1(&remote_state_vector).map_err(yrs_err)?;
        let doc = self.lock();
        let txn = doc.transact();
        Ok(txn.encode_diff_v1(&sv))
    }

    /// Current contents of text field `field` (empty if never written).
    pub fn get_text(&self, field: String) -> String {
        let doc = self.lock();
        let text = doc.get_or_insert_text(field.as_str());
        let txn = doc.transact();
        text.get_string(&txn)
    }

    /// Replace the whole text of `field`. Returns the v1 update.
    pub fn set_text(&self, field: String, value: String) -> Vec<u8> {
        self.edit(&field, |text, txn| {
            let len = text.len(txn);
            if len > 0 {
                text.remove_range(txn, 0, len);
            }
            if !value.is_empty() {
                text.insert(txn, 0, &value);
            }
        })
    }

    /// Insert `chunk` at UTF-16 `index` (clamped to the text length).
    /// Returns the v1 update.
    pub fn insert_text(&self, field: String, index: u32, chunk: String) -> Vec<u8> {
        self.edit(&field, |text, txn| {
            let index = index.min(text.len(txn));
            text.insert(txn, index, &chunk);
        })
    }

    /// Delete `len` UTF-16 units starting at `index` (clamped to the text).
    /// Returns the v1 update.
    pub fn delete_text(&self, field: String, index: u32, len: u32) -> Vec<u8> {
        self.edit(&field, |text, txn| {
            let total = text.len(txn);
            let index = index.min(total);
            let len = len.min(total - index);
            if len > 0 {
                text.remove_range(txn, index, len);
            }
        })
    }
}
