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
}

pub type Result<T> = std::result::Result<T, Error>;
