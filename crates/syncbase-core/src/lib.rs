pub mod block_cache;
pub mod block_transform;
pub mod codec;
pub mod compaction;
pub mod crdt;
pub mod engine;
pub mod epoch_wal;
pub mod error;
pub mod index;
pub mod layer;
pub mod live;
pub mod manifest;
pub mod mutation;
pub mod overlay;
pub mod protocol;
pub mod query;
pub mod row_merge_job;
pub mod schema;
pub mod schema_ir;
pub mod segment;
pub mod storage;
pub mod value;
pub mod wire;
pub mod yjs;

#[cfg(test)]
#[path = "../tests/common/ids.rs"]
mod ids;

pub use block_cache::{
    BlockCache, BlockCacheStats, CachePolicy, CacheRole, CacheRoleStats, DEFAULT_BLOCK_CACHE_BYTES,
};
pub use block_transform::{
    BlockContext, BlockKind, BlockTransformer, BlockTransformerRef, IdentityBlockTransformer,
};
pub use compaction::{
    compact_segment_rows, compact_segments, compact_segments_with_migrations, CompactedRows,
};
pub use crdt::{
    fractional_key_between, fractional_keys_between, merge_builtin_crdt, FractionalOrder, LwwSet,
    PnCounter,
};
pub use engine::{JobDone, JobKind, JobRequest, JobStep, StepBudget, SyncbaseEngine, TailView};
pub use epoch_wal::{
    acquire_lease, acquire_ownership, manifest_key, node_lease_key, ownership_key, pack_key,
    pack_start_after, read_lease, read_manifest, read_ownership, release_lease,
    release_ownership, renew_lease, swap_manifest, takeover_ownership, EpochWalBatch, NodeLease,
    ObjectEpochWalStore, OwnershipRecord, Takeover, Versioned,
};
pub use error::{Error, Result};
pub use layer::{MemLayer, ModelPostings, ReadView, TextDoc};
pub use manifest::{Coverage, Cursors, FieldStats, FooterLoc, IndexManifest, Manifest, ManifestLevels, ManifestV2, SegmentMeta, ReplayKind, ReplayRecord, SliceKey};
pub use mutation::{
    check_crdt_op, normalize_crdt_codec, AppendOnlyCrdtMerger, BuiltInCrdtMerger, CommandHandler, CommandRegistry, CommittedEvent, CrdtMerger, MutationOp,
    write_error, DroppedWrite, LocalWrite, PendingMutation, Route,
};
pub use overlay::OptimisticOverlay;
pub use protocol::{
    subscription_hash, AffectedRow, AwarenessFrame, Eviction, IdClash, RejectedEvent, ServerBatch, SyncFilter,
};
pub use query::{
    AggregateResult, AggregateRow, AggregateSpec, DocSet, FilterExpr, GroupForm, GroupKey,
    MeasureKind, MeasureSpec, NullsOrder, QueryCursor, QueryHit, QueryLimits, QueryResult,
    QuerySpec, SortDirection, SortField, TimeBucket,
};
pub use query::index_exec::{
    execute_index_aggregate, execute_index_query, BlockRequest, ExecCounts, FooterCache, HostTail,
    IndexExecution, IndexExplain, IndexOutput, IoStats, ReadCaches, ScanSpec, ScoreStats, Step,
    Tail, TailRow,
};
pub use query::index_exec::partitioned::{
    PartitionedExecution, PartitionedKind, PartitionedOutput,
};
pub use row_merge_job::{
    KeyRange, RowMergeFile, RowMergeIo, RowMergeJob, RowMergeMeta, RowMergeSpec, RowMergeStats,
    RowMergeStep, DEFAULT_ROW_MERGE_MAX_SYNC_GROUPS, DEFAULT_ROW_MERGE_READ_AHEAD_BYTES,
};
pub use schema::{
    compound_ordered_index_name, full_text_index_name, ordered_index_name, tokenize_full_text, tokenize_full_text_counts,
    FieldSchema, FieldType,
    IndexSchema, LoadStrategy, ModelSchema, SchemaDescriptor, COMPOUND_ORDERED_INDEX_PREFIX,
    FULL_TEXT_INDEX_PREFIX, ORDERED_INDEX_PREFIX,
};
pub use schema_ir::{
    eval_declarative_command, eval_sync_groups, migrate_mutation_op, migrate_row, migrate_rows,
    CommandIR, CommandOpIR, MigrationCastKind, MigrationIR, MigrationStepIR, ModelIR, SchemaIR,
};
pub use segment::{
    DocRow, PostingKey, PostingRange, SegmentBuilder, SegmentFooter, SegmentReader,
    SegmentTrailer, check_segment_version, SEGMENT_VERSION,
};
pub use storage::{
    content_etag, ConditionalGetResult, FaultyObjectStore, MemoryObjectStore, MemoryWalStore,
    ObjectEntry, ObjectRead, ObjectStore, PutCondition, StoreOp, WalStore, WriteFault,
};
#[cfg(not(target_arch = "wasm32"))]
pub use storage::{create_dir_durable, FsObjectStore, FsWalStore};
pub use value::{
    decode_rows, encode_row, encode_rows, RowsFrameCursor, CrdtFieldState, FieldEntry, FieldValue, RowBytes, RowKey, RowState, Value,
};
pub use wire::{decode_wire, encode_wire, is_syncbase_binary, WireValue, SBW1_MAGIC};
