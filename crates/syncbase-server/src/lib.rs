//! A standalone Syncbase server in native Rust over `syncbase-core`: the
//! `/sync/query`, `/sync/aggregate` and `/sync/mutate` HTTP contract of the
//! TypeScript server (JSON or `SBW1`), one [`SyncbaseEngine`] per workspace
//! read by every core at once, a group-committed local WAL, and flushes and
//! compactions to local segment and index files in the background.
//!
//! [`SyncbaseEngine`]: syncbase_core::SyncbaseEngine

pub mod emit;
pub mod http;
pub mod value;
pub mod wal;
pub mod workspace;

pub use http::{start, Server, BINARY_MIME};
pub use workspace::{CommitOutcome, CommitRequest, Mutation, Options, Workspace};
