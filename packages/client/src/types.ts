/**
 * Wire & engine types mirroring the engine's (`blood/core`).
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
  /** Built-in CRDT codec identifier (`pn_counter`, `lww_set`, `fractional_order`, `yrs`) for the engine's compaction. */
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
  /** `"partial"`: opening the scope does not bring these rows. Queries and slices load them, and every change made meanwhile arrives. */
  load?: "partial";
}

/** `"server-only"`: no client ever receives the rows, whatever their sync groups. Only server commands and trusted code write them. */
export type ModelSyncMode = "sync" | "query-only" | "server-only";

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
 * Hidden-row predicate matching the engine's `RowState.is_deleted`: an incomplete row,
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
  /**
   * Which data the sequence numbers count, by partition id (`""` without partitions). A server that
   * lost its data gets another ID with the new data, so a client knows that its rows and cursor are
   * of the old, also when the new head is not below its cursor.
   */
  dataIds?: Record<string, string>;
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
  /** The model is `server-only`: no client sees the row. */
  serverOnly?: true;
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
  /** Optional owning partition ID when a workspace uses partitioned sequencers. */
  partitionId?: string;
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
}

export interface RejectedEvent {
  clientEventId: string;
  reason: string;
}

/** The event at `seq` (of `partitionId`) took the row out of what the client follows. */
export interface Eviction extends RowKey {
  partitionId?: string;
  seq: number;
}

export interface ServerBatch {
  events: CommittedEvent[];
  rejected: RejectedEvent[];
  headSeq: number;
  /** A page of `/sync/delta`: the sync groups it covers. */
  syncGroups?: string[];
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
  evictedKeys?: Eviction[];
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
 * 30-bit FNV-1a subscription hash identical to the engine's `subscription_hash`.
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

const ROW_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** Why `id` cannot be a row's ID, if it cannot. One spelling only, or one UUID could name two rows. */
export function rowIdError(id: string): string | undefined {
  if (typeof id !== "string" || !ROW_ID.test(id)) return `invalid row ID '${String(id).slice(0, 64)}': it must be a UUID, lowercase and with dashes`;
}

/** Why no row of `model` may take `op`, if it may not. The writes inside a batch or a command are checked on their own. */
export function writeError(model: ModelSchema | undefined, op: MutationOp): string | undefined {
  const invalid = rowIdError(op.id);
  if (invalid) return invalid;
  // The engine replaces the value of a field that holds no CRDT state, whatever the field is for.
  if ((op.op === "crdtUpdate" || op.op === "crdtCheckpoint") && model?.fields.find((f) => f.name === op.field)?.fieldType !== "crdt") {
    return `invalid CRDT field: '${op.model}.${op.field}' is not one`;
  }
  // A plain value would replace the document, with every edit in it.
  const document = (op.op === "put" || op.op === "patch") && model?.fields.find((f) => f.fieldType === "crdt" && Object.hasOwn(op.fields, f.name));
  if (document) return `invalid write: '${op.model}.${document.name}' is a CRDT field, which takes only CRDT updates`;
}

/** A random UUID: the ID of a new row. */
export function generateId(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  // `randomUUID` needs a secure context, and React Native may have no `crypto` at all.
  const bytes = new Uint8Array(16);
  if (typeof crypto !== "undefined" && typeof crypto.getRandomValues === "function") crypto.getRandomValues(bytes);
  else for (let i = 0; i < 16; i++) bytes[i] = Math.random() * 256;
  return formatUuid(bytes, 4);
}

/** The root of every `stableId`. */
const STABLE_ID_NAMESPACE = "25286c22-77b8-567f-adba-dbbb90bf29d6";

/**
 * The same UUID for the same parts, for a row whose ID the app must know in advance, such as
 * `stableId("team:a", "settings")`. Each part is one RFC 9562 version 5 (name-based) step from
 * the UUID of the parts before it, so `("a", "bc")` and `("ab", "c")` differ and any language's
 * `uuid5` gives the same value.
 */
export function stableId(first: string, ...rest: string[]): string {
  let id = STABLE_ID_NAMESPACE;
  for (const part of [first, ...rest]) {
    const name = new TextEncoder().encode(part);
    const data = new Uint8Array(16 + name.length);
    data.set(id.replaceAll("-", "").match(/../g)!.map((byte) => parseInt(byte, 16)));
    data.set(name, 16);
    id = formatUuid(sha1(data), 5);
  }
  return id;
}

function formatUuid(bytes: Uint8Array, version: number): string {
  bytes[6] = (bytes[6]! & 0x0f) | (version << 4);
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = Array.from(bytes.subarray(0, 16), (byte) => byte.toString(16).padStart(2, "0")).join("");
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join("-");
}

/** SHA-1 (FIPS 180-4), which version 5 UUIDs are made of: `crypto.subtle` has only an async one. */
function sha1(data: Uint8Array): Uint8Array {
  const view = new DataView(new ArrayBuffer(((data.length + 8 >> 6) + 1) * 64));
  new Uint8Array(view.buffer).set(data);
  view.setUint8(data.length, 0x80);
  view.setUint32(view.byteLength - 4, data.length * 8);
  const rotl = (x: number, n: number) => (x << n) | (x >>> (32 - n));
  const h = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0];
  const w = new Int32Array(80);
  for (let block = 0; block < view.byteLength; block += 64) {
    for (let t = 0; t < 80; t++) w[t] = t < 16 ? view.getInt32(block + t * 4) : rotl(w[t - 3]! ^ w[t - 8]! ^ w[t - 14]! ^ w[t - 16]!, 1);
    let [a, b, c, d, e] = h as [number, number, number, number, number];
    for (let t = 0; t < 80; t++) {
      const f = t < 20 ? ((b & c) | (~b & d)) + 0x5a827999
        : t < 40 ? (b ^ c ^ d) + 0x6ed9eba1
        : t < 60 ? ((b & c) | (b & d) | (c & d)) + 0x8f1bbcdc
        : (b ^ c ^ d) + 0xca62c1d6;
      [a, b, c, d, e] = [(rotl(a, 5) + f + e + w[t]!) | 0, a, rotl(b, 30), c, d];
    }
    [a, b, c, d, e].forEach((x, i) => { h[i] = (h[i]! + x) | 0; });
  }
  const out = new DataView(new ArrayBuffer(20));
  h.forEach((x, i) => out.setInt32(i * 4, x));
  return new Uint8Array(out.buffer);
}
