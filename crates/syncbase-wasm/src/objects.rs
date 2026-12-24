//! The engine's stored objects (segment, index and replay files) kept in the
//! JS heap, not in the WebAssembly memory (RFC 0004 section 10.11).
//!
//! A WebAssembly memory never shrinks, and these are the largest and longest
//! lived buffers of a browser engine host: a 50,000-row replica holds about
//! 25 MB of them, and a compaction writes its outputs (5 MB each) while its
//! inputs are still stored. Kept in the linear memory they set its high-water
//! mark and leave holes behind when replaced. In the JS heap each object is
//! one `ArrayBuffer`, freed when deleted. A read copies the range it asks for
//! (a data block, a footer) into the WebAssembly memory.

use js_sys::{Map, Uint8Array};
use syncbase_core::{Error, ObjectStore, Result};
use wasm_bindgen::JsValue;

/// A clone is the same store.
#[derive(Clone)]
pub struct JsObjectStore {
    map: Map,
}

// SAFETY: this crate targets wasm32 without the `atomics` feature: one
// thread, so the JS values are never touched from another thread. The
// engine's `ObjectStore` bound asks for `Send + Sync` for its native stores.
unsafe impl Send for JsObjectStore {}
unsafe impl Sync for JsObjectStore {}

impl Default for JsObjectStore {
    fn default() -> Self {
        Self { map: Map::new() }
    }
}

impl JsObjectStore {
    fn bytes(&self, key: &str) -> Result<Uint8Array> {
        let v = self.map.get(&JsValue::from_str(key));
        if v.is_undefined() {
            return Err(Error::NotFound(key.to_string()));
        }
        Ok(Uint8Array::from(v))
    }

    /// Store `bytes` as they are (a file read back from OPFS), without a
    /// copy through the WebAssembly memory.
    pub fn put_js(&self, key: &str, bytes: Uint8Array) {
        self.map.set(&JsValue::from_str(key), &bytes);
    }

    /// A copy of the bytes of `key`, made in the JS heap (a caller may
    /// transfer or change it without touching the stored object).
    pub fn get_js(&self, key: &str) -> Result<Uint8Array> {
        Ok(Uint8Array::new(&self.bytes(key)?.into()))
    }
}

impl ObjectStore for JsObjectStore {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.put_js(key, Uint8Array::from(data.as_slice()));
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        Ok(self.bytes(key)?.to_vec())
    }

    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let data = self.bytes(key)?;
        let total = data.length() as u64;
        let end = offset.saturating_add(len as u64);
        if offset > total || end > total {
            return Err(Error::CorruptSegment(format!(
                "range {offset}..{end} out of bounds for '{key}' (len {total})"
            )));
        }
        Ok(data.subarray(offset as u32, end as u32).to_vec())
    }

    fn len(&self, key: &str) -> Result<u64> {
        Ok(u64::from(self.bytes(key)?.length()))
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.map.delete(&JsValue::from_str(key));
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out: Vec<String> = self
            .map
            .keys()
            .into_iter()
            .filter_map(|k| k.ok()?.as_string())
            .filter(|k| k.starts_with(prefix))
            .collect();
        out.sort();
        Ok(out)
    }
}
