use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("corrupt segment: {0}")]
    CorruptSegment(String),

    #[error("checksum mismatch: expected {expected:#x}, got {actual:#x}")]
    ChecksumMismatch { expected: u32, actual: u32 },

    #[error("unexpected eof while decoding {0}")]
    UnexpectedEof(&'static str),

    #[error("invalid wire tag {tag} for {context}")]
    InvalidTag { context: &'static str, tag: u8 },

    /// A [`crate::BlockTransformer`] could not undo a stored block: a
    /// wrong key, or bytes that fail authentication (tampered, or moved
    /// from another offset or object).
    #[error("block transform failed: {0}")]
    BlockTransform(String),

    #[error("object not found: {0}")]
    NotFound(String),

    #[error("manifest conflict: expected generation {expected}, actual {actual}")]
    ManifestConflict { expected: u64, actual: u64 },

    #[error("unknown model: {0}")]
    UnknownModel(String),

    #[error("unknown command: {0}")]
    UnknownCommand(String),

    #[error("overlay not found: {0}")]
    OverlayNotFound(String),

    #[error("overlay already exists: {0}")]
    OverlayAlreadyExists(String),

    #[error("validation error: {0}")]
    Validation(String),

    #[error("invalid query: {0}")]
    InvalidQuery(String),

    #[error("query limit exceeded: {0}")]
    QueryLimitExceeded(String),

    #[error("storage error: {0}")]
    Storage(String),

    #[error("serialization error: {0}")]
    Serialization(String),

    /// A Yjs update that may not be stored.
    #[error("{0}")]
    Yjs(#[from] crate::yjs::YjsError),

    /// A conditional write (`PutCondition`) lost: the object exists
    /// (`IfAbsent`) or its etag no longer matches (`IfMatch`).
    #[error("conditional write conflict: {0}")]
    Conflict(String),

    /// The rows were fetched before a clear, a purge, an eviction or a reload took rows away
    /// ([`crate::SyncbaseEngine::read_token`]): they may bring one back, so fetch them again.
    #[error("stale: the saved data changed while the rows were fetched")]
    Stale,

    /// The caller's ownership epoch was fenced by a newer owner (sealed epoch
    /// WAL, lost ownership record, or a manifest carrying a higher epoch). The
    /// caller must stop serving and never acknowledge the write that hit this.
    #[error("owner epoch {epoch} is fenced by a newer owner")]
    Fenced { epoch: u64 },
}

pub type Result<T> = std::result::Result<T, Error>;
