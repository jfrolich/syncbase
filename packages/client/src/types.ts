/**
 * Wire & engine types mirroring `crates/syncbase-core`.
 */

export type LoadStrategy =
  | "instant"
  | "placeholder"
  | "lazy"
  | "partial"
  | "explicit"
  | "local";

export type FieldType = "string" | "number" | "boolean" | "bytes" | "json" | "crdt";

export interface FieldSchema {
  name: string;
  fieldType: FieldType;
  indexed: boolean;
  lazy: boolean;
}

export interface IndexSchema {
  name: string;
  fields: string[];
}

export interface ModelSchema {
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
  syncGroups: string[];
  updatedSeq: number;
}

export type MutationOp =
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
    }
  | {
      op: "command";
      name: string;
      model: string;
      id: string;
      payload: unknown;
      syncGroups?: string[];
    };

export interface CommittedEvent {
  seq: number;
  clientEventId: string | null;
  op: MutationOp;
}

export interface PendingMutation {
  localSeq: number;
  clientEventId: string;
  op: MutationOp;
}

export interface RejectedEvent {
  clientEventId: string;
  reason: string;
}

export interface ServerBatch {
  events: CommittedEvent[];
  rejected: RejectedEvent[];
  headSeq: number;
  /** True when `lastSeq` fell behind the server's compacted WAL window and the client must re-bootstrap. */
  rebootstrapRequired?: boolean;
  /** True when additional delta pages exist beyond `events[events.length - 1].seq`. */
  hasMore?: boolean;
}

export interface AffectedRow {
  key: RowKey;
  changedFields: string[];
  deleted: boolean;
}

export interface AwarenessFrame {
  channel: string;
  clientId: string;
  userId: string;
  payload: Uint8Array;
  timestampMs: number;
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

export function generateId(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `sb-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}
