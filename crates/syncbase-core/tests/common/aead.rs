//! A keyed, authenticated [`BlockTransformer`] for tests: XChaCha20-Poly1305
//! (the RustCrypto `chacha20poly1305` crate) with a random 192-bit nonce per
//! block and the block's context as associated data.
//!
//! ```text
//! stored block := nonce (24 bytes), ciphertext, tag (16 bytes)
//! ```
//!
//! It is what an embedder would plug in for encryption at rest, kept in the
//! tests so the engine itself depends on no cipher.

#![allow(dead_code)]

use std::borrow::Cow;

use chacha20poly1305::aead::{Aead, AeadCore, KeyInit, OsRng, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};
use syncbase_core::{BlockContext, BlockTransformer, BlockTransformerRef, Error, Result};

pub const NONCE_LEN: usize = 24;
pub const TAG_LEN: usize = 16;
/// Bytes a stored block is longer than the block.
pub const OVERHEAD: usize = NONCE_LEN + TAG_LEN;

pub struct AeadBlockTransformer {
    cipher: XChaCha20Poly1305,
    /// Bind each block to its [`BlockContext`]. Off only to show what the
    /// binding prevents.
    bind_context: bool,
}

impl AeadBlockTransformer {
    pub fn new(key: [u8; 32]) -> Self {
        Self {
            cipher: XChaCha20Poly1305::new(Key::from_slice(&key)),
            bind_context: true,
        }
    }

    /// The same cipher without associated data: blocks are authenticated
    /// but not bound to where they lie.
    pub fn without_context(key: [u8; 32]) -> Self {
        Self {
            bind_context: false,
            ..Self::new(key)
        }
    }

    fn aad(&self, ctx: &BlockContext<'_>) -> Vec<u8> {
        if self.bind_context {
            ctx.aad()
        } else {
            Vec::new()
        }
    }
}

impl BlockTransformer for AeadBlockTransformer {
    fn transform_write(&self, ctx: &BlockContext<'_>, block: Vec<u8>) -> Result<Vec<u8>> {
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let sealed = self
            .cipher
            .encrypt(&nonce, Payload { msg: &block, aad: &self.aad(ctx) })
            .map_err(|_| Error::BlockTransform("encryption failed".into()))?;
        let mut stored = Vec::with_capacity(NONCE_LEN + sealed.len());
        stored.extend_from_slice(&nonce);
        stored.extend_from_slice(&sealed);
        Ok(stored)
    }

    fn transform_read<'a>(
        &self,
        ctx: &BlockContext<'_>,
        stored: &'a [u8],
    ) -> Result<Cow<'a, [u8]>> {
        if stored.len() < OVERHEAD {
            return Err(Error::BlockTransform("stored block shorter than nonce and tag".into()));
        }
        let (nonce, sealed) = stored.split_at(NONCE_LEN);
        self.cipher
            .decrypt(XNonce::from_slice(nonce), Payload { msg: sealed, aad: &self.aad(ctx) })
            .map(Cow::Owned)
            .map_err(|_| {
                Error::BlockTransform(format!(
                    "authentication failed for {:?} block at {}+{}",
                    ctx.kind, ctx.object, ctx.offset
                ))
            })
    }
}

/// A transformer handle encrypting under `key` (32 bytes of `key`).
pub fn aead(key: u8) -> BlockTransformerRef {
    AeadBlockTransformer::new([key; 32]).into()
}

pub fn is_transform_error<T>(r: &Result<T>) -> bool {
    matches!(r, Err(Error::BlockTransform(_)))
}
