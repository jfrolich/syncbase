//! A standalone Syncbase server in native Rust over `syncbase-core`: the
//! HTTP and WebSocket contract `@syncbase/client` speaks (`/sync/query`,
//! `/sync/aggregate`, `/sync/explain`, `/sync/mutate`, `/sync/delta`,
//! `/sync/bootstrap`, `/sync/partial`, `/sync/partial-batch`, `/sync/ws`;
//! JSON or `SBW1`), HS256 JWT or dev authentication, one [`SyncbaseEngine`]
//! per workspace read by every core at once, a group-committed local WAL,
//! and flushes and compactions to local segment and index files in the
//! background.
//!
//! [`SyncbaseEngine`]: syncbase_core::SyncbaseEngine

pub mod auth;
pub mod emit;
pub mod http;
mod ids;
mod net;
mod objects;
pub mod schema;
pub mod value;
pub mod wal;
pub mod workspace;
pub mod ws;

pub use auth::{Auth, User};
pub use http::{start, Server, BINARY_MIME};
pub use workspace::{CommitOutcome, CommitRequest, Mutation, Options, Record, Workspace};
