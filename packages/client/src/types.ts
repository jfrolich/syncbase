/**
 * Wire & engine types mirroring `crates/syncbase-core`.
 */

export * from "./query-types.ts";

export type LoadStrategy =
  | "instant"
  | "placeholder"
  | "partial"
  | "explicit"
  | "local";

export type FieldType = "string" | "number" | "boolean" | "bytes" | "json" | "crdt";

export interface FieldSchema {
  name: string;
  fieldType: FieldType;
  indexed: boolean;
  lazy: boolean;
  /** Tokenize string values into full-text posting lists (`__ft:<name>`) inside SBSEG001 segments. */
  fullText?: boolean;
  /** Built-in CRDT codec identifier (`pn_counter`, `lww_set`, `fractional_order`, `yrs`) for Rust compaction. */
  crdtCodec?: string;
}

export interface IndexSchema {
  name: string;
  fields: string[];
}

export interface ModelScopeSchema {
  kind: string;
  parent: string;
  foreignKey: string;
}

export type ModelSyncMode = "sync" | "query-only";

export interface ModelSource {
  scope?: ModelScopeSchema;
  syncMode?: ModelSyncMode;
}

export interface ModelSchema extends ModelSource {
  name: string;
  loadStrategy: LoadStrategy;
  fields: FieldSchema[];
  indexes: IndexSchema[];
  allowedSyncGroupPrefixes: string[];
}

export interface SchemaDescriptor {
  models: Record<string, ModelSchema>;
}

export type ScalarValue =
  | null
  | boolean
  | number
  | string
  | Uint8Array
  | Record<string, unknown>
  | unknown[];

export interface CrdtFieldState {
  checkpoint: Uint8Array;
  /** Highest event seq folded into `checkpoint` (0 when no checkpoint covers updates). */
  checkpointCoveredSeq?: number;
  updates: Array<{ seq: number; bytes: Uint8Array }>;
}

export type FieldEntry =
  | { seq: number; kind: "scalar"; value: ScalarValue }
  | { seq: number; kind: "crdt"; value: CrdtFieldState };

export interface RowKey {
  model: string;
  id: string;
}

export interface RowState {
  fields: Record<string, FieldEntry>;
  deletedAt: number | null;
  /** Highest `Put` sequence number; only a `Put` newer than `deletedAt` resurrects a tombstone. */
  recreatedSeq?: number;
  /** Highest sequence number that updated `syncGroups` (for associative LWW merging). */
  syncGroupsSeq?: number;
  syncGroups: string[];
  updatedSeq: number;
  /** Made by ops other than a `Put` with no row to apply them to: hidden until a put or a complete row's merge completes it. */
  incomplete?: boolean;
  /** Partitioned workspaces: the immutable owner of this row key. */
  partition?: string;
}

/**
 * Hidden-row predicate matching Rust `syncbase_core::RowState::is_deleted`: an incomplete row,
 * or a tombstone (`deletedAt !== null && deletedAt >= (recreatedSeq ?? 0)`; only a newer `Put` resurrects).
 */
export function isRowDeleted(row: RowState): boolean {
  if (row.incomplete) return true;
  if (row.deletedAt === null) return false;
  return row.deletedAt >= (row.recreatedSeq ?? 0);
}

export type MutationOp = {
  /**
   * The partition the write goes to. Required, on every write, by a workspace whose split cannot
   * be derived from `(model, id)` (`PartitionResolver`); no other workspace takes it.
   */
  partition?: string;
} & (
  | {
      op: "put";
      model: string;
      id: string;
      fields: Record<string, ScalarValue>;
      syncGroups: string[];
    }
  | {
      op: "patch";
      model: string;
      id: string;
      fields: Record<string, ScalarValue>;
      syncGroups?: string[];
    }
  | {
      op: "delete";
      model: string;
      id: string;
      syncGroups?: string[];
    }
  | {
      op: "crdtUpdate";
      model: string;
      id: string;
      field: string;
      update: Uint8Array;
      syncGroups?: string[];
    }
  | {
      op: "crdtCheckpoint";
      model: string;
      id: string;
      field: string;
      checkpoint: Uint8Array;
      coveredSeq: number;
      syncGroups?: string[];
    }
  | {
      op: "command";
      name: string;
      model: string;
      id: string;
      payload: unknown;
      syncGroups?: string[];
    }
  | {
      op: "batch";
      model: string;
      id: string;
      ops: MutationOp[];
      syncGroups?: string[];
    }
);

/**
 * One `(model, id)` used by live rows of two partitions. IDs are unique across a workspace, which
 * is the app's to ensure; when it fails, a replica shows the row of the partition whose name
 * sorts first and hides the other.
 */
export interface IdClash {
  key: RowKey;
  shown: string;
  hidden: string;
}

/** Per-partition sequence cursor map (vector clock) for sharded workspace sequencers. */
export type PartitionCursorMap = Record<string, number>;

export interface SyncHead {
  headSeq: number;
  partitionSeqs?: PartitionCursorMap;
}

export interface DeltaOptions {
  limit?: number;
  partitionSeqs?: PartitionCursorMap;
  subscriptions?: number[];
  /** Finite durable repair cut sampled at hello. */
  through?: SyncHead;
}

/** Server-side history. Removed before a delta crosses the client boundary. */
export interface RowRoute extends RowKey {
  full?: MutationOp;
  before: { groups: string[]; hashes: number[] } | null;
  after: { groups: string[]; hashes: number[] };
}

export interface CommittedEvent {
  routes?: RowRoute[];
  seq: number;
  clientEventId: string | null;
  op: MutationOp;
  /** Effective row sync groups after applying `op` (used for Fan-out & delta auth filtering). */
  syncGroups?: string[];
  /** Groups that lost access. An explicit [] means the row was public and became restricted. */
  removedSyncGroups?: string[];
  /** Optional owning partition ID when a workspace uses partitioned sequencers. */
  partitionId?: string;
  /** Additional clientEventIds merged into this event (e.g. by Fan-out CRDT coalescing). */
  coalescedClientEventIds?: string[];
}

export interface StreamRelayFrame extends RowKey {
  scopeKey: string;
  field: string;
  value: string;
  baseSeq: number;
  attempt: number;
  streamSeq: number;
}

export interface PendingMutation {
  scopeKey?: string;
  localSeq: number;
  clientEventId: string;
  op: MutationOp;
  /** Additional clientEventIds collapsed into this mutation by a pre-sequencer coalescer. */
  coalescedClientEventIds?: string[];
}

export interface RejectedEvent {
  clientEventId: string;
  reason: string;
}

export interface ServerBatch {
  events: CommittedEvent[];
  rejected: RejectedEvent[];
  headSeq: number;
  /** Previous sequence number sent on this client stream (for dropped-frame gap detection). */
  prevSeq?: number;
  /** Previous per-partition cursors sent on this client stream (for partitioned gap detection). */
  prevPartitionSeqs?: PartitionCursorMap;
  /** Optional owning partition ID when this batch originates from a single partition sequencer. */
  partitionId?: string;
  /** Updated per-partition cursors when a workspace runs partitioned sequencers. */
  partitionSeqs?: PartitionCursorMap;
  /** Partitions whose WAL window moved past the client's cursor and require re-bootstrap. */
  rebootstrapPartitions?: string[];
  /** True when `lastSeq` fell behind the server's compacted WAL window and the client must re-bootstrap. */
  rebootstrapRequired?: boolean;
  /** True when additional delta pages exist beyond `events[events.length - 1].seq`. */
  hasMore?: boolean;
  /** A partitioned eviction carries its own source and event clock, independent of the page head. */
  evictedKeys?: Array<RowKey & { partitionId?: string; seq?: number }>;
  /** Already-committed clientEventIds acknowledged on idempotent retry so clients can drain pending queues. */
  ackedClientEventIds?: string[];
  /**
   * Speculative relay (RFC 0002 section 8.1): everything `<= durableSeq` is in
   * the owner's durable WAL. Events with `seq > durableSeq` are provisional:
   * rendered at once, rolled back if the owner dies before its WAL write
   * lands. Absent means the whole batch is durable (`durableSeq = headSeq`).
   * Not used on partitioned workspaces.
   */
  durableSeq?: number;
}

/** A row a write, batch, hydration or job changed, and whether it is now absent or deleted. */
export interface AffectedRow {
  key: RowKey;
  deleted: boolean;
}

/**
 * Ephemeral presence on a channel (cursors, selections, "agent is reading file X").
 * Relayed by the server to the other clients, never stored.
 *
 * - `state` (the default): `payload` is the sender's current state on `channel`.
 *   An empty payload means the sender has left the channel.
 * - `query`: the sender has just started watching `channel`; clients with state on it send it again.
 * - `gone`: sent by the server when a connection closes. Every state that arrived
 *   through `connectionId` is dropped, on every channel.
 */
export interface AwarenessFrame {
  channel: string;
  /** The sending store. Several stores (tabs) can share one connection. */
  clientId: string;
  /** Set by the server from the authenticated connection, not by the sender. */
  userId: string;
  payload: Uint8Array;
  timestampMs: number;
  kind?: "state" | "query" | "gone";
  /** Set by the server: the connection the frame came through. Absent between tabs of one browser. */
  connectionId?: string;
}

/**
 * Ephemeral peer-to-peer CRDT delta relayed immediately by a Fan-out / Document DO
 * before the coalesced delta is durably committed on the Sequencer.
 */
export interface CrdtRelayFrame {
  model: string;
  id: string;
  field: string;
  update: Uint8Array;
  clientId: string;
  userId: string;
  syncGroups?: string[];
  timestampMs: number;
}

/**
 * The subscription hash of a whole model (`subscriptionHash(model, "*", "")`): a client holding
 * every row of the model (an instant one) subscribes with it, and every event of the model
 * carries it (RFC 0004 section 8.9).
 */
export function modelSubscriptionHash(model: string): number {
  return subscriptionHash(model, "*", "");
}

/**
 * 30-bit FNV-1a subscription hash identical to `syncbase_core::subscription_hash`.
 */
export function subscriptionHash(
  model: string,
  indexName: string,
  keyValue: string,
): number {
  const FNV_OFFSET = 0x811c9dc5;
  const FNV_PRIME = 0x01000193;
  const encoder = new TextEncoder();
  const sep = new Uint8Array([0x1f]);
  const parts = [
    encoder.encode(model),
    sep,
    encoder.encode(indexName),
    sep,
    encoder.encode(keyValue),
  ];
  let hash = FNV_OFFSET >>> 0;
  for (const part of parts) {
    for (let i = 0; i < part.length; i++) {
      hash ^= part[i]!;
      hash = Math.imul(hash, FNV_PRIME) >>> 0;
    }
  }
  return hash & 0x3fffffff;
}

/** Why no row of `model` may take `op`, a write that is neither a batch nor a command, if it may not. */
export function writeError(model: ModelSchema | undefined, op: MutationOp): string | undefined {
  // The engine replaces the value of a field that holds no CRDT state, whatever the field is for.
  if ((op.op === "crdtUpdate" || op.op === "crdtCheckpoint") && model?.fields.find((f) => f.name === op.field)?.fieldType !== "crdt") {
    return `invalid CRDT field: '${op.model}.${op.field}' is not one`;
  }
  // A plain value would replace the document, with every edit in it.
  const document = (op.op === "put" || op.op === "patch") && model?.fields.find((f) => f.fieldType === "crdt" && Object.hasOwn(op.fields, f.name));
  if (document) return `invalid write: '${op.model}.${document.name}' is a CRDT field, which takes only CRDT updates`;
}

export function generateId(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `sb-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}
