//! A pluggable transform of stored block bytes, the seam for encryption at
//! rest (inspired by SlateDB's `BlockTransformer`).
//!
//! A [`BlockTransformer`] sees every block of an `SBSEG001` segment and an
//! `SBIDX001` index file, footers included, as it is stored:
//!
//! ```text
//! write: encode -> LZ4 (optional) -> transform_write -> CRC32 -> object store
//! read:  object store -> CRC32 -> transform_read -> LZ4 (optional) -> decode
//! ```
//!
//! The CRC32 and the length a footer or trailer records are those of the
//! transformed bytes, so storage corruption is found before `transform_read`
//! runs and a transformer may change a block's length (a nonce, an
//! authentication tag). The leading magic and the 32-byte trailer of a file
//! are not transformed: a reader needs them to find the footer.
//!
//! Every call carries a [`BlockContext`] (what the block is, the object it
//! lies in and its offset there), the same on write and on read, so an
//! authenticated cipher can bind a block to its place
//! ([`BlockContext::aad`]): a block moved to another offset or object then
//! fails to open instead of decoding as another block.
//!
//! The default is [`IdentityBlockTransformer`], which stores blocks as they
//! are without copying them. No file records a transformer's identity or a
//! key id: every reader of a store must be given the transformer its writer
//! used, and a block that needs a key id carries it in its own bytes.
//!
//! Not covered, because they are not blocks of these two formats: the
//! manifest (which names the key range and sync groups of every segment
//! and the key range of every index file), the WAL, and the row objects of
//! replay records.

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use crate::error::Result;

/// What a stored block is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BlockKind {
    /// A data block of an `SBSEG001` segment.
    SegmentData,
    /// The footer of an `SBSEG001` segment.
    SegmentFooter,
    /// A block of an `SBIDX001` index file.
    IndexData,
    /// The footer of an `SBIDX001` index file.
    IndexFooter,
}

impl BlockKind {
    /// A stable one-byte tag (part of [`BlockContext::aad`]).
    pub fn tag(self) -> u8 {
        match self {
            BlockKind::SegmentData => 1,
            BlockKind::SegmentFooter => 2,
            BlockKind::IndexData => 3,
            BlockKind::IndexFooter => 4,
        }
    }
}

/// Where a stored block lies. The same on write and on read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockContext<'a> {
    pub kind: BlockKind,
    /// The object the block lies in: the segment id of an `SBSEG001`
    /// segment, the object key ([`crate::index::index_object_key`]) of an
    /// `SBIDX001` file. These are the keys the engine reads the object by
    /// and the `key` of a [`crate::BlockRequest`].
    pub object: &'a str,
    /// Offset of the stored block in the object.
    pub offset: u64,
}

impl BlockContext<'_> {
    /// The context as associated data for an authenticated cipher:
    /// `kind tag (1 byte), offset (u64 LE), object (UTF-8)`. Unambiguous
    /// (the object takes the rest) and stable across versions.
    pub fn aad(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(9 + self.object.len());
        out.push(self.kind.tag());
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(self.object.as_bytes());
        out
    }
}

/// A reversible transform of stored block bytes. See the module docs.
///
/// `transform_read` must invert `transform_write` for the same context.
/// Calls come from whichever thread reads or writes, one call per block.
pub trait BlockTransformer: Send + Sync {
    /// Transform an encoded (and possibly LZ4-compressed) block into the
    /// bytes to store. An error fails the write of the object.
    fn transform_write(&self, ctx: &BlockContext<'_>, block: Vec<u8>) -> Result<Vec<u8>>;

    /// Undo [`Self::transform_write`] on stored bytes whose CRC32 was
    /// verified. An error (a wrong key, a failed authentication) fails the
    /// read; [`crate::Error::BlockTransform`] is the variant meant for it.
    fn transform_read<'a>(&self, ctx: &BlockContext<'_>, stored: &'a [u8])
        -> Result<Cow<'a, [u8]>>;
}

/// Stores blocks as they are, without copying them. The default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IdentityBlockTransformer;

impl BlockTransformer for IdentityBlockTransformer {
    #[inline]
    fn transform_write(&self, _: &BlockContext<'_>, block: Vec<u8>) -> Result<Vec<u8>> {
        Ok(block)
    }

    #[inline]
    fn transform_read<'a>(&self, _: &BlockContext<'_>, stored: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        Ok(Cow::Borrowed(stored))
    }
}

/// A shared handle to the [`BlockTransformer`] of a store, as writers,
/// readers and decoded footers hold it. The default is
/// [`IdentityBlockTransformer`], called statically (no allocation, no
/// dynamic dispatch). Ignored by equality: it is not part of a format.
#[derive(Clone, Default)]
pub struct BlockTransformerRef(Option<Arc<dyn BlockTransformer>>);

impl BlockTransformerRef {
    pub fn new(transformer: Arc<dyn BlockTransformer>) -> Self {
        Self(Some(transformer))
    }

    /// The default: [`IdentityBlockTransformer`].
    pub const fn identity() -> Self {
        Self(None)
    }

    /// Whether this is the default, which stores blocks as they are.
    pub fn is_identity(&self) -> bool {
        self.0.is_none()
    }

    /// [`BlockTransformer::transform_write`] of the transformer.
    #[inline]
    pub fn write(&self, ctx: &BlockContext<'_>, block: Vec<u8>) -> Result<Vec<u8>> {
        match &self.0 {
            None => IdentityBlockTransformer.transform_write(ctx, block),
            Some(t) => t.transform_write(ctx, block),
        }
    }

    /// [`BlockTransformer::transform_read`] of the transformer.
    #[inline]
    pub fn read<'a>(&self, ctx: &BlockContext<'_>, stored: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        match &self.0 {
            None => IdentityBlockTransformer.transform_read(ctx, stored),
            Some(t) => t.transform_read(ctx, stored),
        }
    }
}

impl fmt::Debug for BlockTransformerRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match &self.0 {
            None => "BlockTransformerRef(identity)",
            Some(_) => "BlockTransformerRef(custom)",
        })
    }
}

impl PartialEq for BlockTransformerRef {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for BlockTransformerRef {}

impl<T: BlockTransformer + 'static> From<T> for BlockTransformerRef {
    fn from(transformer: T) -> Self {
        Self::new(Arc::new(transformer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_borrows_and_aad_separates_contexts() {
        let ctx = BlockContext {
            kind: BlockKind::SegmentData,
            object: "seg-1",
            offset: 8,
        };
        let t = BlockTransformerRef::default();
        let block = vec![1u8, 2, 3];
        let ptr = block.as_ptr();
        let stored = t.write(&ctx, block).unwrap();
        assert_eq!(stored.as_ptr(), ptr, "identity moves the block");
        assert!(matches!(t.read(&ctx, &stored).unwrap(), Cow::Borrowed(b) if b == [1, 2, 3]));

        // Kind, offset and object each change the associated data, and an
        // object name cannot absorb an offset.
        let mut seen = std::collections::BTreeSet::new();
        for kind in [
            BlockKind::SegmentData,
            BlockKind::SegmentFooter,
            BlockKind::IndexData,
            BlockKind::IndexFooter,
        ] {
            for object in ["a", "ab", ""] {
                for offset in [0u64, 1, 0x61, u64::MAX] {
                    assert!(seen.insert(BlockContext { kind, object, offset }.aad()));
                }
            }
        }
    }
}
