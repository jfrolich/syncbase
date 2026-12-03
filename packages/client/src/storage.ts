import type { CommandDefinition } from "./command.ts";
import {
  type PostingKeyRange,
  type QueryReadView,
  compareStrings,
  encodeOrderedIndexKey,
  executeAggregate,
  executeCount,
  executeQuery,
  explainPlan,
  explainQuery,
} from "./query-engine.ts";
import {
  type AggregateResult,
  type ExplainReport,
  type PlannerExplainReport,
  type QueryResult,
  type QuerySpec,
  rowScalarToWireValue,
} from "./query-types.ts";
import {
  type AffectedRow,
  type CommittedEvent,
  type CrdtFieldState,
  type MutationOp,
  type PartitionCursorMap,
  type PendingMutation,
  type RowKey,
  type RowState,
  type ScalarValue,
  type SchemaDescriptor,
  type ServerBatch,
  isRowDeleted,
  subscriptionHash,
} from "./types.ts";

export interface ScanRangeOptions {
  startId?: string;
  endId?: string;
  limit?: number;
}

export interface ScanIndexRangeOptions {
  minKey?: string;
  maxKey?: string;
  inclusiveMin?: boolean;
  inclusiveMax?: boolean;
  limit?: number;
  descending?: boolean;
}

/**
 * Deterministic Unicode alphanumeric full-text tokenizer matching Rust
 * `syncbase_core::tokenize_full_text`.
 */
export function tokenizeFullText(text: string): string[] {
  const tokens = new Set<string>();
  for (const raw of text.toLowerCase().split(/[^\p{L}\p{N}]+/u)) {
    if (raw.length > 0) tokens.add(raw);
  }
  return Array.from(tokens).sort();
}

/** Encode multi-field composite index values with the `\x1f` unit separator matching Rust `SchemaDescriptor`. */
export function encodeCompositeIndexKey(parts: readonly (string | number | boolean)[]): string {
  return parts.map((p) => String(p)).join("\x1f");
}

/**
 * Storage + optimistic-overlay engine contract implemented by both:
 * 1. `WasmLocalEngine` / `OpfsWorkerClient` (Rust `syncbase-wasm` LSM engine over OPFS)
 * 2. `MemoryLocalEngine` (pure TS implementation with identical layered semantics for SSR & tests)
 */
export interface LocalEngineAdapter {
  /** Optional async initialization (e.g., booting Rust WASM + OPFS in a SharedWorker). */
  init?(): Promise<{ headSeq: number }>;
  /** Human-readable backend label for diagnostics/DevTools (e.g. `shared-worker:opfs`). */
  readonly backendName?: string;
  headSeq(): number;
  partitionSeqs?(): PartitionCursorMap;
  registerCommand(def: CommandDefinition<any>): void;
  applyLocal(
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }>;
  applyServerBatch(batch: ServerBatch): Promise<AffectedRow[]>;
  /** Merge bootstrap or partial-load snapshot rows into confirmed state (even when updatedSeq <= headSeq). */
  hydrateRows(
    rows: Array<{ key: RowKey; row: RowState }>,
    headSeq?: number,
    partitionSeqs?: PartitionCursorMap,
  ): Promise<AffectedRow[]>;
  get(model: string, id: string): RowState | null;
  scanModel(model: string): Array<{ key: RowKey; row: RowState }>;
  scanIndex(model: string, indexName: string, keyValue: string): Array<{ key: RowKey; row: RowState }>;
  scanIndexRange?(
    model: string,
    indexName: string,
    opts?: ScanIndexRangeOptions,
  ): Array<{ key: RowKey; row: RowState }>;
  scanRange?(model: string, opts?: ScanRangeOptions): Array<{ key: RowKey; row: RowState }>;
  scanSyncGroup?(syncGroup: string, model?: string): Array<{ key: RowKey; row: RowState }>;
  getConfirmed?(model: string, id: string): RowState | null;
  /** Raw confirmed lookup including tombstones (used by Sequencer L0 flushes). */
  getRawConfirmed?(model: string, id: string): RowState | null;
  markPartialLoaded(model: string, indexName: string, keyValue: string): number;
  unmarkPartialLoaded?(model: string, indexName: string, keyValue: string): void;
  isPartialLoaded(model: string, indexName: string, keyValue: string): boolean;
  loadedSubscriptionHashes(): number[];
  pendingMutations(): PendingMutation[];
  /** Export confirmed rows (without optimistic overlay) for durable local snapshots. */
  exportConfirmedRows?(): Array<{ key: RowKey; row: RowState }>;
  /** Export hydrated partial slice descriptors for durable local snapshots. */
  loadedPartialSlices?(): Array<{ model: string; indexName: string; keyValue: string }>;
  /** Evict all rows whose non-empty `syncGroups` no longer intersect `allowedSyncGroups`. */
  purgeUnauthorizedRows?(allowedSyncGroups: ReadonlySet<string>): AffectedRow[];
  /** Evict specific row keys from local confirmed + overlay state (e.g. when moved out of access). */
  evictRows?(keys: RowKey[]): AffectedRow[];
  /** Clear confirmed rows + partial markers while keeping unconfirmed pending mutations (for re-bootstrap). */
  resetConfirmedState?(): AffectedRow[];

  // Named overlays (lightweight forks / drafts / sandboxes sharing confirmed base)
  createOverlay?(name: string, opts?: { fromOptimistic?: boolean }): void;
  listOverlays?(): string[];
  discardOverlay?(name: string): boolean;
  applyLocalToOverlay?(
    name: string,
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }>;
  promoteOverlay?(name: string): Promise<{ pending: PendingMutation[]; affected: AffectedRow[] }>;
  getInOverlay?(name: string, model: string, id: string): RowState | null;
  scanModelInOverlay?(name: string, model: string): Array<{ key: RowKey; row: RowState }>;
  scanIndexInOverlay?(
    name: string,
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }>;
  scanRangeInOverlay?(
    name: string,
    model: string,
    opts?: ScanRangeOptions,
  ): Array<{ key: RowKey; row: RowState }>;
  scanSyncGroupInOverlay?(
    name: string,
    syncGroup: string,
    model?: string,
  ): Array<{ key: RowKey; row: RowState }>;

  // Declarative query pushdown (`crates/syncbase-core/src/query`), over the
  // optimistic view or a named overlay. Errors carry Rust's messages
  // (`invalid query: ...`, `query limit exceeded: ...`, `unknown model: ...`).
  query?(spec: QuerySpec): QueryResult;
  queryInOverlay?(overlay: string, spec: QuerySpec): QueryResult;
  countQuery?(spec: QuerySpec): number;
  countQueryInOverlay?(overlay: string, spec: QuerySpec): number;
  aggregate?(spec: QuerySpec): AggregateResult;
  aggregateInOverlay?(overlay: string, spec: QuerySpec): AggregateResult;
  explain?(spec: QuerySpec, opts?: { analyze?: boolean }): ExplainReport;
  explainInOverlay?(overlay: string, spec: QuerySpec, opts?: { analyze?: boolean }): ExplainReport;
}

function rowKeyStr(model: string, id: string): string {
  return `${model}\x1f${id}`;
}

function postingKeyIndex(model: string, indexName: string, keyValue: string): string {
  return `idx\x1f${model}\x1f${indexName}\x1f${keyValue}`;
}

function postingKeySyncGroup(group: string): string {
  return `sg\x1f${group}`;
}

function scalarToIndexKey(value: ScalarValue | undefined): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "boolean") return value ? "1" : "0";
  if (typeof value === "number" || typeof value === "string") return String(value);
  if (value instanceof Uint8Array) {
    let hex = "";
    for (let i = 0; i < value.length; i++) {
      hex += value[i]!.toString(16).padStart(2, "0");
    }
    return hex;
  }
  return JSON.stringify(value);
}

function extractIndexEntries(
  schema: SchemaDescriptor,
  modelName: string,
  row: RowState,
): Array<[string, string]> {
  if (isRowDeleted(row)) return [];
  const model = schema.models[modelName];
  if (!model) return [];
  const out: Array<[string, string]> = [];

  for (const f of model.fields) {
    if (!f.indexed) continue;
    const entry = row.fields[f.name];
    if (entry && entry.kind === "scalar") {
      const key = scalarToIndexKey(entry.value);
      if (key !== null) out.push([f.name, key]);
      const ordKey = encodeOrderedIndexKey(rowScalarToWireValue(entry.value));
      if (ordKey !== null) out.push([`__ord:${f.name}`, ordKey]);
    }
  }

  for (const idx of model.indexes) {
    if (idx.fields.length === 0) continue;
    const parts: string[] = [];
    let allPresent = true;
    for (const fname of idx.fields) {
      const entry = row.fields[fname];
      const key = entry && entry.kind === "scalar" ? scalarToIndexKey(entry.value) : null;
      if (key === null) {
        allPresent = false;
        break;
      }
      parts.push(key);
    }
    if (allPresent) {
      out.push([idx.name, parts.join("\x1f")]);
    }
  }

  for (const f of model.fields) {
    if (!f.fullText) continue;
    const entry = row.fields[f.name];
    if (entry?.kind === "scalar" && typeof entry.value === "string") {
      for (const tok of tokenizeFullText(entry.value)) {
        out.push([`__ft:${f.name}`, tok]);
      }
    }
  }

  return out;
}

function extractPostingKeys(schema: SchemaDescriptor, key: RowKey, row: RowState): string[] {
  if (isRowDeleted(row)) return [];
  const out: string[] = [];
  for (const [indexName, indexVal] of extractIndexEntries(schema, key.model, row)) {
    out.push(postingKeyIndex(key.model, indexName, indexVal));
  }
  for (const sg of row.syncGroups) {
    out.push(postingKeySyncGroup(sg));
  }
  return out;
}

function isDeclaredIndex(schema: SchemaDescriptor, modelName: string, indexName: string): boolean {
  const model = schema.models[modelName];
  if (!model) return false;
  if (model.fields.some((f) => f.indexed && f.name === indexName)) return true;
  if (model.indexes.some((i) => i.name === indexName)) return true;
  return false;
}

function cloneRow(row: RowState): RowState {
  const fields: RowState["fields"] = {};
  for (const [k, entry] of Object.entries(row.fields)) {
    if (entry.kind === "scalar") {
      fields[k] = {
        ...entry,
        value: entry.value instanceof Uint8Array ? new Uint8Array(entry.value) : entry.value,
      };
    } else {
      fields[k] = {
        seq: entry.seq,
        kind: "crdt",
        value: {
          checkpoint: new Uint8Array(entry.value.checkpoint),
          checkpointCoveredSeq: entry.value.checkpointCoveredSeq ?? 0,
          updates: entry.value.updates.map((u) => ({
            seq: u.seq,
            bytes: new Uint8Array(u.bytes),
          })),
        },
      };
    }
  }
  return {
    fields,
    deletedAt: row.deletedAt,
    recreatedSeq: row.recreatedSeq ?? 0,
    syncGroupsSeq: row.syncGroupsSeq ?? 0,
    syncGroups: Array.from(new Set(row.syncGroups)).sort(),
    updatedSeq: row.updatedSeq,
  };
}

function normalizeGroups(groups: readonly string[]): string[] {
  return Array.from(new Set(groups)).sort();
}

function compareBytes(a: Uint8Array, b: Uint8Array): number {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    if (a[i]! !== b[i]!) return a[i]! - b[i]!;
  }
  return a.length - b.length;
}

function compareStringArrays(a: readonly string[], b: readonly string[]): number {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    if (a[i]! !== b[i]!) return a[i]! < b[i]! ? -1 : 1;
  }
  return a.length - b.length;
}

function pushCrdtUpdate(state: CrdtFieldState, seq: number, bytes: Uint8Array): void {
  const covered = state.checkpointCoveredSeq ?? 0;
  if (seq <= covered) return;
  if (!state.updates.some((u) => u.seq === seq && compareBytes(u.bytes, bytes) === 0)) {
    state.updates.push({ seq, bytes: new Uint8Array(bytes) });
    state.updates.sort((a, b) => a.seq - b.seq || compareBytes(a.bytes, b.bytes));
  }
}

function mergeCrdtInPlace(target: CrdtFieldState, incoming: CrdtFieldState): void {
  const tCov = target.checkpointCoveredSeq ?? 0;
  const iCov = incoming.checkpointCoveredSeq ?? 0;
  const tHas = target.checkpoint.length > 0 ? 1 : 0;
  const iHas = incoming.checkpoint.length > 0 ? 1 : 0;
  const incomingWins =
    iCov > tCov ||
    (iCov === tCov &&
      (iHas > tHas || (iHas === tHas && compareBytes(incoming.checkpoint, target.checkpoint) > 0)));
  if (incomingWins) {
    target.checkpoint = new Uint8Array(incoming.checkpoint);
    target.checkpointCoveredSeq = iCov;
  } else {
    target.checkpointCoveredSeq = tCov;
  }
  for (const u of incoming.updates) {
    pushCrdtUpdate(target, u.seq, u.bytes);
  }
  const finalCovered = target.checkpointCoveredSeq ?? 0;
  if (finalCovered > 0) {
    target.updates = target.updates.filter((u) => u.seq > finalCovered);
  }
}

function setRowSyncGroups(row: RowState, seq: number, groups: readonly string[]): void {
  const curSeq = row.syncGroupsSeq ?? 0;
  const next = normalizeGroups(groups);
  if (seq > curSeq || (seq === curSeq && compareStringArrays(next, normalizeGroups(row.syncGroups)) >= 0)) {
    row.syncGroups = next;
    row.syncGroupsSeq = seq;
  }
}

function applyPrimitiveToRow(row: RowState, seq: number, op: MutationOp): string[] {
  const changed: string[] = [];
  if (seq > row.updatedSeq) row.updatedSeq = seq;

  switch (op.op) {
    case "put": {
      const wasDeleted = isRowDeleted(row);
      const prevRec = row.recreatedSeq ?? 0;
      if (seq > prevRec) row.recreatedSeq = seq;
      if (row.deletedAt !== null && (row.recreatedSeq ?? 0) > row.deletedAt) {
        row.deletedAt = null;
        if (wasDeleted) changed.push("__deleted");
      }
      if (op.syncGroups.length > 0) {
        setRowSyncGroups(row, seq, op.syncGroups);
      }
      for (const [k, v] of Object.entries(op.fields)) {
        const existing = row.fields[k];
        if (!existing || seq >= existing.seq) {
          row.fields[k] = {
            seq,
            kind: "scalar",
            value: v instanceof Uint8Array ? new Uint8Array(v) : v,
          };
          changed.push(k);
        }
      }
      break;
    }
    case "patch": {
      if (op.syncGroups) {
        setRowSyncGroups(row, seq, op.syncGroups);
      }
      for (const [k, v] of Object.entries(op.fields)) {
        const existing = row.fields[k];
        if (!existing || seq >= existing.seq) {
          row.fields[k] = {
            seq,
            kind: "scalar",
            value: v instanceof Uint8Array ? new Uint8Array(v) : v,
          };
          changed.push(k);
        }
      }
      break;
    }
    case "delete": {
      if (op.syncGroups) {
        setRowSyncGroups(row, seq, op.syncGroups);
      }
      const rec = row.recreatedSeq ?? 0;
      if (seq >= rec && (row.deletedAt === null || seq >= row.deletedAt)) {
        row.deletedAt = seq;
        changed.push("__deleted");
      }
      break;
    }
    case "crdtUpdate": {
      if (op.syncGroups) {
        setRowSyncGroups(row, seq, op.syncGroups);
      }
      const existing = row.fields[op.field];
      let state: CrdtFieldState;
      if (existing && existing.kind === "crdt") {
        state = existing.value;
      } else {
        state = { checkpoint: new Uint8Array(0), checkpointCoveredSeq: 0, updates: [] };
        row.fields[op.field] = { seq, kind: "crdt", value: state };
      }
      pushCrdtUpdate(state, seq, op.update);
      row.fields[op.field]!.seq = Math.max(row.fields[op.field]!.seq, seq);
      changed.push(op.field);
      break;
    }
    case "crdtCheckpoint": {
      const incoming: CrdtFieldState = {
        checkpoint: new Uint8Array(op.checkpoint),
        checkpointCoveredSeq: op.coveredSeq,
        updates: [],
      };
      const existing = row.fields[op.field];
      if (existing && existing.kind === "crdt") {
        mergeCrdtInPlace(existing.value, incoming);
        existing.seq = Math.max(existing.seq, seq);
      } else {
        row.fields[op.field] = {
          seq: Math.max(existing?.seq ?? 0, seq),
          kind: "crdt",
          value: incoming,
        };
      }
      changed.push(op.field);
      break;
    }
    case "command":
      throw new Error(`Command '${op.name}' must be expanded before primitive apply`);
    case "batch":
      throw new Error("Batch op must be expanded before primitive apply");
  }
  return changed;
}

const tieKeyUtf8 = new TextEncoder();

/**
 * Exact byte encoding of Rust `syncbase_core::FieldValue::canonical_bytes()`,
 * so equal-seq LWW tie-breaks in `mergeRowStates` agree identically with Rust.
 */
function fieldEntryCanonicalBytes(entry: RowState["fields"][string]): Uint8Array {
  if (entry.kind === "crdt") {
    const ckpt = entry.value.checkpoint;
    const updates = [...entry.value.updates].sort(
      (a, b) => a.seq - b.seq || compareBytes(a.bytes, b.bytes),
    );
    let total = 1 + 8 + 4 + ckpt.length + 4;
    for (const u of updates) total += 8 + 4 + u.bytes.length;
    const out = new Uint8Array(total);
    const view = new DataView(out.buffer);
    let off = 0;
    out[off++] = 1;
    view.setBigUint64(off, BigInt(entry.value.checkpointCoveredSeq ?? 0), true);
    off += 8;
    view.setUint32(off, ckpt.length, true);
    off += 4;
    out.set(ckpt, off);
    off += ckpt.length;
    view.setUint32(off, updates.length, true);
    off += 4;
    for (const u of updates) {
      view.setBigUint64(off, BigInt(u.seq), true);
      off += 8;
      view.setUint32(off, u.bytes.length, true);
      off += 4;
      out.set(u.bytes, off);
      off += u.bytes.length;
    }
    return out;
  }

  const v = entry.value;
  if (v === null || v === undefined) {
    return new Uint8Array([0, 0]);
  }
  if (typeof v === "boolean") {
    return new Uint8Array([0, 1, v ? 1 : 0]);
  }
  if (typeof v === "number") {
    const out = new Uint8Array(10);
    const view = new DataView(out.buffer);
    out[0] = 0;
    if (Number.isInteger(v) && v >= -9223372036854775808 && v < 9223372036854775808) {
      out[1] = 2;
      view.setBigInt64(2, BigInt(v), true);
    } else {
      out[1] = 3;
      view.setFloat64(2, v, true);
    }
    return out;
  }
  if (typeof v === "string") {
    const bytes = tieKeyUtf8.encode(v);
    const out = new Uint8Array(6 + bytes.length);
    const view = new DataView(out.buffer);
    out[0] = 0;
    out[1] = 4;
    view.setUint32(2, bytes.length, true);
    out.set(bytes, 6);
    return out;
  }
  if (v instanceof Uint8Array) {
    const out = new Uint8Array(6 + v.length);
    const view = new DataView(out.buffer);
    out[0] = 0;
    out[1] = 5;
    view.setUint32(2, v.length, true);
    out.set(v, 6);
    return out;
  }
  const jsonBytes = tieKeyUtf8.encode(JSON.stringify(v));
  const out = new Uint8Array(6 + jsonBytes.length);
  const view = new DataView(out.buffer);
  out[0] = 0;
  out[1] = 6;
  view.setUint32(2, jsonBytes.length, true);
  out.set(jsonBytes, 6);
  return out;
}

function mergeRowsInPlace(target: RowState, incoming: RowState): void {
  if (incoming.updatedSeq > target.updatedSeq) {
    target.updatedSeq = incoming.updatedSeq;
  }
  const nextRec = Math.max(target.recreatedSeq ?? 0, incoming.recreatedSeq ?? 0);
  target.recreatedSeq = nextRec;

  const maxDel =
    target.deletedAt === null
      ? incoming.deletedAt
      : incoming.deletedAt === null
        ? target.deletedAt
        : Math.max(target.deletedAt, incoming.deletedAt);
  target.deletedAt = maxDel !== null && maxDel >= nextRec ? maxDel : null;

  const tSgSeq = target.syncGroupsSeq ?? 0;
  const iSgSeq = incoming.syncGroupsSeq ?? 0;
  const tGroups = normalizeGroups(target.syncGroups);
  const iGroups = normalizeGroups(incoming.syncGroups);
  if (
    iSgSeq > tSgSeq ||
    (iSgSeq === tSgSeq && compareStringArrays(iGroups, tGroups) > 0)
  ) {
    target.syncGroups = iGroups;
    target.syncGroupsSeq = iSgSeq;
  } else {
    target.syncGroups = tGroups;
    target.syncGroupsSeq = tSgSeq;
  }

  for (const [k, entry] of Object.entries(incoming.fields)) {
    const existing = target.fields[k];
    if (!existing) {
      target.fields[k] =
        entry.kind === "scalar"
          ? {
              ...entry,
              value: entry.value instanceof Uint8Array ? new Uint8Array(entry.value) : entry.value,
            }
          : {
              seq: entry.seq,
              kind: "crdt",
              value: {
                checkpoint: new Uint8Array(entry.value.checkpoint),
                checkpointCoveredSeq: entry.value.checkpointCoveredSeq ?? 0,
                updates: entry.value.updates.map((u) => ({
                  seq: u.seq,
                  bytes: new Uint8Array(u.bytes),
                })),
              },
            };
    } else if (existing.kind === "crdt" && entry.kind === "crdt") {
      mergeCrdtInPlace(existing.value, entry.value);
      existing.seq = Math.max(existing.seq, entry.seq);
    } else if (
      entry.seq > existing.seq ||
      (entry.seq === existing.seq &&
        compareBytes(fieldEntryCanonicalBytes(entry), fieldEntryCanonicalBytes(existing)) > 0)
    ) {
      target.fields[k] =
        entry.kind === "scalar"
          ? {
              ...entry,
              value: entry.value instanceof Uint8Array ? new Uint8Array(entry.value) : entry.value,
            }
          : {
              seq: entry.seq,
              kind: "crdt",
              value: {
                checkpoint: new Uint8Array(entry.value.checkpoint),
                checkpointCoveredSeq: entry.value.checkpointCoveredSeq ?? 0,
                updates: entry.value.updates.map((u) => ({
                  seq: u.seq,
                  bytes: new Uint8Array(u.bytes),
                })),
              },
            };
    }
  }
}

/**
 * Pure join-semilattice merge of two `RowState` snapshots matching Rust
 * `syncbase_core::RowState::merge_from` (commutative, associative, idempotent).
 */
export function mergeRowStates(a: RowState, b: RowState): RowState {
  const out = cloneRow(a);
  mergeRowsInPlace(out, b);
  return out;
}

/**
 * Indexed mutable LSM layer mirroring `crates/syncbase-core::MemLayer`:
 * holds primary rows alongside live secondary posting-list indexes
 * (single-field indexes, compound indexes, and sync-group postings).
 */
class TsMemLayer {
  readonly rows = new Map<string, { key: RowKey; row: RowState }>();
  readonly postings = new Map<string, Set<string>>();

  get(k: string): { key: RowKey; row: RowState } | undefined {
    return this.rows.get(k);
  }

  scanPosting(pk: string): Set<string> | undefined {
    return this.postings.get(pk);
  }

  *scanPostingRange(model: string, indexName: string, range: PostingKeyRange): Iterable<string> {
    const prefix = `idx\x1f${model}\x1f${indexName}\x1f`;
    for (const [pk, ids] of this.postings) {
      if (!pk.startsWith(prefix)) continue;
      const val = pk.slice(prefix.length);
      if (range.min !== null) {
        const c = compareStrings(val, range.min);
        if (c < 0 || (!range.inclusiveMin && c === 0)) continue;
      }
      if (range.max !== null) {
        const c = compareStrings(val, range.max);
        if (c > 0 || (!range.inclusiveMax && c === 0)) continue;
      }
      yield* ids;
    }
  }

  upsert(schema: SchemaDescriptor, key: RowKey, row: RowState): void {
    const k = rowKeyStr(key.model, key.id);
    const prev = this.rows.get(k);
    const oldPks = prev ? extractPostingKeys(schema, prev.key, prev.row) : [];
    const newPks = extractPostingKeys(schema, key, row);
    this.rows.set(k, { key, row });
    this.applyPostingDiff(k, oldPks, newPks);
  }

  mutateOrInsert<R>(
    schema: SchemaDescriptor,
    key: RowKey,
    init: () => RowState,
    mutate: (row: RowState) => R,
  ): R {
    const k = rowKeyStr(key.model, key.id);
    let entry = this.rows.get(k);
    const oldPks = entry ? extractPostingKeys(schema, entry.key, entry.row) : [];
    if (!entry) {
      entry = { key, row: init() };
      this.rows.set(k, entry);
    }
    try {
      return mutate(entry.row);
    } finally {
      const newPks = extractPostingKeys(schema, entry.key, entry.row);
      this.applyPostingDiff(k, oldPks, newPks);
    }
  }

  deleteKey(schema: SchemaDescriptor, k: string): { key: RowKey; row: RowState } | undefined {
    const prev = this.rows.get(k);
    if (!prev) return undefined;
    const oldPks = extractPostingKeys(schema, prev.key, prev.row);
    this.rows.delete(k);
    this.applyPostingDiff(k, oldPks, []);
    return prev;
  }

  clear(): void {
    this.rows.clear();
    this.postings.clear();
  }

  clone(schema: SchemaDescriptor): TsMemLayer {
    const copy = new TsMemLayer();
    for (const entry of this.rows.values()) {
      copy.upsert(schema, { ...entry.key }, cloneRow(entry.row));
    }
    return copy;
  }

  private applyPostingDiff(rowKey: string, oldPks: string[], newPks: string[]): void {
    for (const pk of oldPks) {
      if (!newPks.includes(pk)) {
        const set = this.postings.get(pk);
        if (set) {
          set.delete(rowKey);
          if (set.size === 0) this.postings.delete(pk);
        }
      }
    }
    for (const pk of newPks) {
      if (!oldPks.includes(pk)) {
        let set = this.postings.get(pk);
        if (!set) {
          set = new Set();
          this.postings.set(pk, set);
        }
        set.add(rowKey);
      }
    }
  }
}

interface NamedOverlaySlot {
  nextLocalSeq: number;
  pending: PendingMutation[];
  layer: TsMemLayer;
}

/**
 * In-memory engine implementing the exact layered LSM + indexed-overlay
 * discard-and-replay contract of `crates/syncbase-core`.
 */
export class MemoryLocalEngine implements LocalEngineAdapter {
  private readonly _schema: SchemaDescriptor;
  private _headSeq = 0;
  private _nextLocalSeq = 1;
  private readonly _appliedSeqs = new Set<string>();
  private readonly _partitionSeqs = new Map<string, number>();
  private readonly _confirmed = new TsMemLayer();
  private readonly _overlay = new TsMemLayer();
  private readonly _namedOverlays = new Map<string, NamedOverlaySlot>();
  private _pending: PendingMutation[] = [];
  private readonly _commands = new Map<string, CommandDefinition<any>>();
  private readonly _loadedPartials = new Set<number>();
  private readonly _loadedPartialSlices = new Map<
    number,
    { model: string; indexName: string; keyValue: string }
  >();

  constructor(schema: SchemaDescriptor) {
    this._schema = schema;
  }

  headSeq(): number {
    return this._headSeq;
  }

  partitionSeqs(): PartitionCursorMap {
    const out: PartitionCursorMap = {};
    for (const [k, v] of this._partitionSeqs) out[k] = v;
    return out;
  }

  registerCommand(def: CommandDefinition<any>): void {
    this._commands.set(def.name, def);
  }

  pendingMutations(): PendingMutation[] {
    return [...this._pending];
  }

  markPartialLoaded(model: string, indexName: string, keyValue: string): number {
    const h = subscriptionHash(model, indexName, keyValue);
    this._loadedPartials.add(h);
    this._loadedPartialSlices.set(h, { model, indexName, keyValue });
    return h;
  }

  isPartialLoaded(model: string, indexName: string, keyValue: string): boolean {
    return this._loadedPartials.has(subscriptionHash(model, indexName, keyValue));
  }

  loadedSubscriptionHashes(): number[] {
    return Array.from(this._loadedPartials).sort((a, b) => a - b);
  }

  // ---------------------------------------------------------------------------
  // Named overlays (lightweight forks / drafts / sandboxes)
  // ---------------------------------------------------------------------------

  createOverlay(name: string, opts?: { fromOptimistic?: boolean }): void {
    if (!name) throw new Error("Overlay name cannot be empty");
    if (this._namedOverlays.has(name)) {
      throw new Error(`Overlay '${name}' already exists`);
    }
    if (opts?.fromOptimistic) {
      this._namedOverlays.set(name, {
        nextLocalSeq: this._nextLocalSeq,
        pending: this._pending.map((p) => ({ ...p })),
        layer: this._overlay.clone(this._schema),
      });
    } else {
      this._namedOverlays.set(name, {
        nextLocalSeq: 1,
        pending: [],
        layer: new TsMemLayer(),
      });
    }
  }

  listOverlays(): string[] {
    return Array.from(this._namedOverlays.keys()).sort();
  }

  discardOverlay(name: string): boolean {
    return this._namedOverlays.delete(name);
  }

  async applyLocalToOverlay(
    name: string,
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }> {
    const slot = this._namedOverlays.get(name);
    if (!slot) throw new Error(`Overlay '${name}' not found`);
    const localSeq = slot.nextLocalSeq;
    const staged = slot.layer.clone(this._schema);
    const touched = this.applyToLayer(staged, op, this._headSeq + localSeq);
    slot.layer = staged;
    slot.nextLocalSeq = localSeq + 1;
    const pending: PendingMutation = { localSeq, clientEventId, op };
    slot.pending.push(pending);
    return { pending, affected: this.buildAffectedForLayer(slot.layer, touched) };
  }

  async promoteOverlay(
    name: string,
  ): Promise<{ pending: PendingMutation[]; affected: AffectedRow[] }> {
    const slot = this._namedOverlays.get(name);
    if (!slot) throw new Error(`Overlay '${name}' not found`);
    const stagedLayer = this._overlay.clone(this._schema);
    const stagedPending: PendingMutation[] = [];
    let stagedSeq = this._nextLocalSeq;
    const touched = new Map<string, { key: RowKey; fields: Set<string> }>();

    for (const p of slot.pending) {
      const localSeq = stagedSeq++;
      const nextPending: PendingMutation = {
        localSeq,
        clientEventId: p.clientEventId,
        op: p.op,
      };
      const sub = this.applyToLayer(stagedLayer, p.op, this._headSeq + localSeq);
      stagedPending.push(nextPending);
      mergeTouched(touched, sub);
    }

    // Commit staged promotion atomically
    this._overlay.clear();
    for (const entry of stagedLayer.rows.values()) {
      this._overlay.upsert(this._schema, entry.key, entry.row);
    }
    this._nextLocalSeq = stagedSeq;
    this._pending.push(...stagedPending);
    this._namedOverlays.delete(name);

    return {
      pending: stagedPending,
      affected: this.buildAffectedForLayer(this._overlay, touched),
    };
  }

  getInOverlay(name: string, model: string, id: string): RowState | null {
    return this.getWithOverlay(this.requireOverlay(name).layer, model, id);
  }

  scanModelInOverlay(name: string, model: string): Array<{ key: RowKey; row: RowState }> {
    return this.scanRangeWithOverlay(this.requireOverlay(name).layer, model);
  }

  scanIndexInOverlay(
    name: string,
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }> {
    return this.scanIndexWithOverlay(this.requireOverlay(name).layer, model, indexName, keyValue);
  }

  scanRangeInOverlay(
    name: string,
    model: string,
    opts?: ScanRangeOptions,
  ): Array<{ key: RowKey; row: RowState }> {
    return this.scanRangeWithOverlay(this.requireOverlay(name).layer, model, opts);
  }

  scanSyncGroupInOverlay(
    name: string,
    syncGroup: string,
    model?: string,
  ): Array<{ key: RowKey; row: RowState }> {
    return this.scanSyncGroupWithOverlay(this.requireOverlay(name).layer, syncGroup, model);
  }

  // ---------------------------------------------------------------------------
  // Optimistic writes & server reconciliation
  // ---------------------------------------------------------------------------

  async applyLocal(
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }> {
    const localSeq = this._nextLocalSeq;
    const staged = this._overlay.clone(this._schema);
    const touched = this.applyToLayer(staged, op, this._headSeq + localSeq);
    this._overlay.clear();
    for (const entry of staged.rows.values()) {
      this._overlay.upsert(this._schema, entry.key, entry.row);
    }
    this._nextLocalSeq = localSeq + 1;
    const pending: PendingMutation = { localSeq, clientEventId, op };
    this._pending.push(pending);
    return { pending, affected: this.buildAffectedForLayer(this._overlay, touched) };
  }

  async applyServerBatch(batch: ServerBatch): Promise<AffectedRow[]> {
    const touched = new Map<string, { key: RowKey; fields: Set<string> }>();
    const doneIds = new Set<string>();

    for (const rej of batch.rejected) {
      doneIds.add(rej.clientEventId);
    }
    if (batch.ackedClientEventIds) {
      for (const cid of batch.ackedClientEventIds) {
        doneIds.add(cid);
      }
    }

    // Track previously overlaid rows so dropped/reverted optimistic writes notify listeners.
    for (const [k, entry] of this._overlay.rows) {
      const fset = new Set<string>(Object.keys(entry.row.fields));
      if (entry.row.deletedAt !== null) fset.add("__deleted");
      touched.set(k, { key: entry.key, fields: fset });
    }

    let maxEventSeq = this._headSeq;
    for (const ev of batch.events) {
      if (ev.clientEventId) doneIds.add(ev.clientEventId);
      if (ev.coalescedClientEventIds) {
        for (const cid of ev.coalescedClientEventIds) doneIds.add(cid);
      }
      const partitionId = ev.partitionId ?? batch.partitionId;
      const dedupKey = partitionId ? `${partitionId}\x1f${ev.seq}` : String(ev.seq);
      if (this._appliedSeqs.has(dedupKey)) continue;
      this._appliedSeqs.add(dedupKey);
      this.applyConfirmedEvent(ev, touched);
      if (partitionId) {
        const prev = this._partitionSeqs.get(partitionId) ?? 0;
        if (ev.seq > prev) this._partitionSeqs.set(partitionId, ev.seq);
      }
      if (ev.seq > maxEventSeq) maxEventSeq = ev.seq;
    }
    if (batch.partitionSeqs) {
      for (const [pid, seq] of Object.entries(batch.partitionSeqs)) {
        const prev = this._partitionSeqs.get(pid) ?? 0;
        if (seq > prev) this._partitionSeqs.set(pid, seq);
        if (seq > maxEventSeq) maxEventSeq = seq;
      }
    } else if (batch.partitionId && batch.headSeq > (this._partitionSeqs.get(batch.partitionId) ?? 0)) {
      this._partitionSeqs.set(batch.partitionId, batch.headSeq);
    }
    this._headSeq = maxEventSeq;
    if (batch.events.length === 0 && batch.headSeq > this._headSeq) {
      this._headSeq = batch.headSeq;
    }

    // Discard overlay layer (rows + postings), prune confirmed/rejected pending ops, and replay!
    // Isolate each pending op so a stale command failing against updated confirmed state
    // never aborts the server batch or corrupts subsequent pending mutations.
    this._pending = this._pending.filter((p) => !doneIds.has(p.clientEventId));
    const nextOverlay = new TsMemLayer();

    for (const p of this._pending) {
      try {
        const sub = this.applyToLayer(nextOverlay, p.op, this._headSeq + p.localSeq);
        mergeTouched(touched, sub);
      } catch {
        // Stale pending command skipped from materialized overlay until server rejects it.
      }
    }
    this._overlay.clear();
    for (const entry of nextOverlay.rows.values()) {
      this._overlay.upsert(this._schema, entry.key, entry.row);
    }

    this.rebaseNamedOverlays();
    return this.buildAffectedForLayer(this._overlay, touched);
  }

  async hydrateRows(
    rows: Array<{ key: RowKey; row: RowState }>,
    headSeq?: number,
    partitionSeqs?: PartitionCursorMap,
  ): Promise<AffectedRow[]> {
    const touched = new Map<string, { key: RowKey; fields: Set<string> }>();
    for (const { key, row } of rows) {
      const k = rowKeyStr(key.model, key.id);
      if (!this._confirmed.get(k)) {
        this._confirmed.upsert(this._schema, key, cloneRow(row));
      } else {
        this._confirmed.mutateOrInsert(
          this._schema,
          key,
          () => cloneRow(row),
          (existing) => mergeRowsInPlace(existing, row),
        );
      }
      const fset = new Set<string>(Object.keys(row.fields));
      if (row.deletedAt !== null) fset.add("__deleted");
      touched.set(k, { key, fields: fset });
    }
    if (headSeq !== undefined && headSeq > this._headSeq) {
      this._headSeq = headSeq;
    }
    if (partitionSeqs) {
      for (const [pid, seq] of Object.entries(partitionSeqs)) {
        const prev = this._partitionSeqs.get(pid) ?? 0;
        if (seq > prev) this._partitionSeqs.set(pid, seq);
        if (seq > this._headSeq) this._headSeq = seq;
      }
    }

    // Re-materialize optimistic overlay layer on top of newly hydrated confirmed rows.
    if (this._pending.length > 0) {
      this._overlay.clear();
      for (const p of this._pending) {
        const sub = this.applyToLayer(this._overlay, p.op, this._headSeq + p.localSeq);
        mergeTouched(touched, sub);
      }
    }
    this.rebaseNamedOverlays();

    return this.buildAffectedForLayer(this._overlay, touched);
  }

  // ---------------------------------------------------------------------------
  // Unified layered reads (segments/confirmed -> top overlay)
  // ---------------------------------------------------------------------------

  get(model: string, id: string): RowState | null {
    return this.getWithOverlay(this._overlay, model, id);
  }

  getConfirmed(model: string, id: string): RowState | null {
    return this.getWithOverlay(null, model, id);
  }

  getRawConfirmed(model: string, id: string): RowState | null {
    const entry = this._confirmed.get(rowKeyStr(model, id));
    return entry ? cloneRow(entry.row) : null;
  }

  scanModel(model: string): Array<{ key: RowKey; row: RowState }> {
    return this.scanRangeWithOverlay(this._overlay, model);
  }

  scanRange(model: string, opts?: ScanRangeOptions): Array<{ key: RowKey; row: RowState }> {
    return this.scanRangeWithOverlay(this._overlay, model, opts);
  }

  scanIndex(
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }> {
    return this.scanIndexWithOverlay(this._overlay, model, indexName, keyValue);
  }

  scanIndexRange(
    model: string,
    indexName: string,
    opts?: ScanIndexRangeOptions,
  ): Array<{ key: RowKey; row: RowState }> {
    const minKey = opts?.minKey;
    const maxKey = opts?.maxKey;
    const incMin = opts?.inclusiveMin ?? true;
    const incMax = opts?.inclusiveMax ?? true;
    const rows = this.scanModel(model);
    const matched: Array<{ sortKey: string; key: RowKey; row: RowState }> = [];

    for (const item of rows) {
      const entries = extractIndexEntries(this._schema, model, item.row);
      let idxVal: string | undefined;
      for (const [name, val] of entries) {
        if (name === indexName) {
          idxVal = val;
          break;
        }
      }
      if (idxVal === undefined) {
        const raw = item.row.fields[indexName];
        if (raw?.kind === "scalar" && raw.value !== null && raw.value !== undefined) {
          idxVal = String(raw.value);
        }
      }
      if (idxVal === undefined) continue;
      if (minKey !== undefined && (incMin ? idxVal < minKey : idxVal <= minKey)) continue;
      if (maxKey !== undefined && (incMax ? idxVal > maxKey : idxVal >= maxKey)) continue;
      matched.push({ sortKey: idxVal, key: item.key, row: item.row });
    }

    const dir = opts?.descending ? -1 : 1;
    matched.sort((a, b) => {
      if (a.sortKey !== b.sortKey) return (a.sortKey < b.sortKey ? -1 : 1) * dir;
      return (a.key.id < b.key.id ? -1 : a.key.id > b.key.id ? 1 : 0) * dir;
    });

    const sliced = opts?.limit !== undefined ? matched.slice(0, opts.limit) : matched;
    return sliced.map(({ key, row }) => ({ key, row }));
  }

  unmarkPartialLoaded(model: string, indexName: string, keyValue: string): void {
    const hash = subscriptionHash(model, indexName, keyValue);
    this._loadedPartials.delete(hash);
    this._loadedPartialSlices.delete(hash);
  }

  scanSyncGroup(syncGroup: string, model?: string): Array<{ key: RowKey; row: RowState }> {
    return this.scanSyncGroupWithOverlay(this._overlay, syncGroup, model);
  }

  private getWithOverlay(
    overlay: TsMemLayer | null,
    model: string,
    id: string,
  ): RowState | null {
    const k = rowKeyStr(model, id);
    const entry = overlay?.get(k) ?? this._confirmed.get(k);
    if (!entry || isRowDeleted(entry.row)) return null;
    return cloneRow(entry.row);
  }

  private scanRangeWithOverlay(
    overlay: TsMemLayer | null,
    model: string,
    opts?: ScanRangeOptions,
  ): Array<{ key: RowKey; row: RowState }> {
    const merged = new Map<string, { key: RowKey; row: RowState }>();
    const startId = opts?.startId;
    const endId = opts?.endId;

    const addFrom = (layer: TsMemLayer) => {
      for (const [k, v] of layer.rows) {
        if (v.key.model !== model) continue;
        if (startId !== undefined && v.key.id < startId) continue;
        if (endId !== undefined && v.key.id >= endId) continue;
        merged.set(k, v);
      }
    };

    addFrom(this._confirmed);
    if (overlay) addFrom(overlay);

    const out: Array<{ key: RowKey; row: RowState }> = [];
    for (const entry of merged.values()) {
      if (!isRowDeleted(entry.row)) {
        out.push({ key: entry.key, row: cloneRow(entry.row) });
      }
    }
    out.sort((a, b) => (a.key.id < b.key.id ? -1 : a.key.id > b.key.id ? 1 : 0));
    if (opts?.limit !== undefined && out.length > opts.limit) {
      return out.slice(0, opts.limit);
    }
    return out;
  }

  private scanIndexWithOverlay(
    overlay: TsMemLayer | null,
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }> {
    if (indexName === "id") {
      const row = this.getWithOverlay(overlay, model, keyValue);
      return row ? [{ key: { model, id: keyValue }, row }] : [];
    }
    // Use O(1)/O(log P) posting-list indexes across confirmed + overlay for declared indexes.
    if (isDeclaredIndex(this._schema, model, indexName)) {
      const pk = postingKeyIndex(model, indexName, keyValue);
      const candidates = new Set<string>();
      const baseSet = this._confirmed.scanPosting(pk);
      if (baseSet) {
        for (const rk of baseSet) candidates.add(rk);
      }
      const ovSet = overlay?.scanPosting(pk);
      if (ovSet) {
        for (const rk of ovSet) candidates.add(rk);
      }

      const results: Array<{ key: RowKey; row: RowState }> = [];
      for (const rk of candidates) {
        const entry = overlay?.get(rk) ?? this._confirmed.get(rk);
        if (!entry || isRowDeleted(entry.row)) continue;
        // Re-verify against latest visible row in case overlay modified the indexed field.
        const entries = extractIndexEntries(this._schema, entry.key.model, entry.row);
        if (!entries.some(([n, v]) => n === indexName && v === keyValue)) continue;
        results.push({ key: entry.key, row: cloneRow(entry.row) });
      }
      results.sort((a, b) => (a.key.id < b.key.id ? -1 : a.key.id > b.key.id ? 1 : 0));
      return results;
    }

    // Fallback for ad-hoc queries on fields not declared `indexed: true`.
    return this.scanRangeWithOverlay(overlay, model).filter(({ row }) => {
      const f = row.fields[indexName];
      if (!f || f.kind !== "scalar" || f.value === null || f.value === undefined) {
        return false;
      }
      return String(f.value) === keyValue;
    });
  }

  private scanSyncGroupWithOverlay(
    overlay: TsMemLayer | null,
    syncGroup: string,
    model?: string,
  ): Array<{ key: RowKey; row: RowState }> {
    const pk = postingKeySyncGroup(syncGroup);
    const candidates = new Set<string>();
    const baseSet = this._confirmed.scanPosting(pk);
    if (baseSet) {
      for (const rk of baseSet) candidates.add(rk);
    }
    const ovSet = overlay?.scanPosting(pk);
    if (ovSet) {
      for (const rk of ovSet) candidates.add(rk);
    }

    const results: Array<{ key: RowKey; row: RowState }> = [];
    for (const rk of candidates) {
      const entry = overlay?.get(rk) ?? this._confirmed.get(rk);
      if (!entry || isRowDeleted(entry.row)) continue;
      if (model !== undefined && entry.key.model !== model) continue;
      if (!entry.row.syncGroups.includes(syncGroup)) continue;
      results.push({ key: entry.key, row: cloneRow(entry.row) });
    }
    results.sort((a, b) => {
      if (a.key.model !== b.key.model) return a.key.model < b.key.model ? -1 : 1;
      return a.key.id < b.key.id ? -1 : a.key.id > b.key.id ? 1 : 0;
    });
    return results;
  }

  private requireOverlay(name: string): NamedOverlaySlot {
    const slot = this._namedOverlays.get(name);
    if (!slot) throw new Error(`Overlay '${name}' not found`);
    return slot;
  }

  private rebaseNamedOverlays(): void {
    for (const slot of this._namedOverlays.values()) {
      if (slot.pending.length === 0 && slot.layer.rows.size === 0) continue;
      const nextLayer = new TsMemLayer();
      for (const p of slot.pending) {
        try {
          this.applyToLayer(nextLayer, p.op, this._headSeq + p.localSeq);
        } catch {
          // Skip stale pending op cleanly.
        }
      }
      slot.layer = nextLayer;
    }
  }

  private expandOp(
    op: MutationOp,
    lookup: (model: string, id: string) => RowState | null,
  ): MutationOp[] {
    if (op.op === "batch") {
      const out: MutationOp[] = [];
      for (const inner of op.ops) {
        out.push(...this.expandOp(inner, lookup));
      }
      return out;
    }
    if (op.op !== "command") return [op];
    const def = this._commands.get(op.name);
    if (!def) {
      throw new Error(`Unknown semantic command '${op.name}'`);
    }
    const current = lookup(op.model, op.id);
    return def.apply({
      model: op.model,
      id: op.id,
      current,
      payload: op.payload,
    });
  }

  private applyConfirmedEvent(
    ev: CommittedEvent,
    touched: Map<string, { key: RowKey; fields: Set<string> }>,
  ): void {
    const expanded = this.expandOp(ev.op, (m, id) => {
      const found = this._confirmed.get(rowKeyStr(m, id));
      return found ? cloneRow(found.row) : null;
    });
    for (const prim of expanded) {
      const key: RowKey = { model: prim.model, id: prim.id };
      const k = rowKeyStr(prim.model, prim.id);
      const changed = this._confirmed.mutateOrInsert(
        this._schema,
        key,
        () => ({
          fields: {},
          deletedAt: null,
          recreatedSeq: 0,
          syncGroupsSeq: 0,
          syncGroups: [],
          updatedSeq: 0,
        }),
        (row) => applyPrimitiveToRow(row, ev.seq, prim),
      );
      let t = touched.get(k);
      if (!t) {
        t = { key, fields: new Set() };
        touched.set(k, t);
      }
      for (const f of changed) t.fields.add(f);
    }
    const eventGroups =
      ev.syncGroups ?? (ev.op.op === "batch" ? ev.op.syncGroups : undefined);
    if (eventGroups && eventGroups.length > 0) {
      const key: RowKey = { model: ev.op.model, id: ev.op.id };
      this._confirmed.mutateOrInsert(
        this._schema,
        key,
        () => ({
          fields: {},
          deletedAt: null,
          recreatedSeq: 0,
          syncGroupsSeq: 0,
          syncGroups: [],
          updatedSeq: 0,
        }),
        (row) => setRowSyncGroups(row, ev.seq, eventGroups),
      );
    }
  }

  private applyToLayer(
    layer: TsMemLayer,
    op: MutationOp,
    effSeq: number,
  ): Map<string, { key: RowKey; fields: Set<string> }> {
    const expanded = this.expandOp(op, (m, id) => {
      const k = rowKeyStr(m, id);
      const found = layer.get(k) ?? this._confirmed.get(k);
      return found ? cloneRow(found.row) : null;
    });
    const touched = new Map<string, { key: RowKey; fields: Set<string> }>();
    for (const prim of expanded) {
      const key: RowKey = { model: prim.model, id: prim.id };
      const k = rowKeyStr(prim.model, prim.id);
      const changed = layer.mutateOrInsert(
        this._schema,
        key,
        () => {
          const base = this._confirmed.get(k);
          return base
            ? cloneRow(base.row)
            : { fields: {}, deletedAt: null, syncGroups: [], updatedSeq: 0 };
        },
        (row) => applyPrimitiveToRow(row, effSeq, prim),
      );
      let t = touched.get(k);
      if (!t) {
        t = { key, fields: new Set() };
        touched.set(k, t);
      }
      for (const f of changed) t.fields.add(f);
    }
    return touched;
  }

  private buildAffectedForLayer(
    layer: TsMemLayer,
    touched: Map<string, { key: RowKey; fields: Set<string> }>,
  ): AffectedRow[] {
    const out: AffectedRow[] = [];
    for (const [k, info] of touched) {
      const cur = layer.get(k) ?? this._confirmed.get(k);
      const deleted = !cur || isRowDeleted(cur.row);
      out.push({
        key: info.key,
        changedFields: Array.from(info.fields),
        deleted,
      });
    }
    return out;
  }

  get schema(): SchemaDescriptor {
    return this._schema;
  }

  // ---------------------------------------------------------------------------
  // Declarative queries (TS port of `syncbase-core::query`)
  // ---------------------------------------------------------------------------

  query(spec: QuerySpec): QueryResult {
    return executeQuery(this.queryView(this._overlay), spec);
  }

  queryInOverlay(overlay: string, spec: QuerySpec): QueryResult {
    return executeQuery(this.queryView(this.requireOverlay(overlay).layer), spec);
  }

  countQuery(spec: QuerySpec): number {
    return executeCount(this.queryView(this._overlay), spec);
  }

  countQueryInOverlay(overlay: string, spec: QuerySpec): number {
    return executeCount(this.queryView(this.requireOverlay(overlay).layer), spec);
  }

  aggregate(spec: QuerySpec): AggregateResult {
    return executeAggregate(this.queryView(this._overlay), spec);
  }

  aggregateInOverlay(overlay: string, spec: QuerySpec): AggregateResult {
    return executeAggregate(this.queryView(this.requireOverlay(overlay).layer), spec);
  }

  explain(spec: QuerySpec, opts?: { analyze?: boolean }): ExplainReport {
    return explainQuery(this.queryView(this._overlay), spec, opts);
  }

  /** The TypeScript planner's own report (operators, rewrites, alternatives). */
  explainPlan(spec: QuerySpec, opts?: { analyze?: boolean; overlay?: string }): PlannerExplainReport {
    const layer = opts?.overlay ? this.requireOverlay(opts.overlay).layer : this._overlay;
    return explainPlan(this.queryView(layer), spec, opts);
  }

  explainInOverlay(overlay: string, spec: QuerySpec, opts?: { analyze?: boolean }): ExplainReport {
    return explainQuery(this.queryView(this.requireOverlay(overlay).layer), spec, opts);
  }

  private queryView(overlay: TsMemLayer): QueryReadView {
    const layers = [this._confirmed, overlay];
    return {
      schema: this._schema,
      scanModel: (model) => this.scanRangeWithOverlay(overlay, model),
      planStats: {
        // Rust `estimate_model_rows`: every layer's rows of `model`, tombstones
        // and shadowed versions included (the confirmed layer plays the memtable).
        modelRows: (model) => {
          let rows = 0;
          for (const layer of layers) {
            for (const entry of layer.rows.values()) if (entry.key.model === model) rows++;
          }
          return rows;
        },
        postingIds: function* (model, indexName, keyValue) {
          const pk = postingKeyIndex(model, indexName, keyValue);
          for (const layer of layers) yield* layer.scanPosting(pk) ?? [];
        },
        postingRangeIds: function* (model, indexName, range) {
          for (const layer of layers) yield* layer.scanPostingRange(model, indexName, range);
        },
      },
    };
  }

  exportConfirmedRows(): Array<{ key: RowKey; row: RowState }> {
    const out: Array<{ key: RowKey; row: RowState }> = [];
    for (const entry of this._confirmed.rows.values()) {
      out.push({ key: entry.key, row: cloneRow(entry.row) });
    }
    return out;
  }

  loadedPartialSlices(): Array<{ model: string; indexName: string; keyValue: string }> {
    return Array.from(this._loadedPartialSlices.values());
  }

  evictRows(keys: RowKey[]): AffectedRow[] {
    const affected: AffectedRow[] = [];
    const evictedSet = new Set<string>();
    for (const key of keys) {
      const k = rowKeyStr(key.model, key.id);
      if (evictedSet.has(k)) continue;
      evictedSet.add(k);
      const cDel = this._confirmed.deleteKey(this._schema, k);
      const oHad = this._overlay.get(k) !== undefined;
      if (cDel || oHad) {
        affected.push({ key, changedFields: [], deleted: true });
      }
    }
    if (evictedSet.size > 0) {
      const touchesEvicted = (op: MutationOp): boolean => {
        if (evictedSet.has(rowKeyStr(op.model, op.id))) return true;
        if (op.op === "batch") return op.ops.some(touchesEvicted);
        return false;
      };
      this._pending = this._pending.filter((p) => !touchesEvicted(p.op));
      for (const slot of this._namedOverlays.values()) {
        slot.pending = slot.pending.filter((p) => !touchesEvicted(p.op));
      }
      this.rebaseDefaultOverlay();
      this.rebaseNamedOverlays();
    }
    return affected;
  }

  purgeUnauthorizedRows(allowedSyncGroups: ReadonlySet<string>): AffectedRow[] {
    const unauthorizedKeys = new Map<string, RowKey>();
    const collect = (layer: TsMemLayer) => {
      for (const [k, entry] of layer.rows.entries()) {
        if (
          entry.row.syncGroups.length > 0 &&
          !entry.row.syncGroups.some((g) => allowedSyncGroups.has(g))
        ) {
          unauthorizedKeys.set(k, entry.key);
        }
      }
    };
    collect(this._confirmed);
    collect(this._overlay);
    for (const slot of this._namedOverlays.values()) {
      collect(slot.layer);
    }
    const opUnauthorized = (op: MutationOp): boolean => {
      if (unauthorizedKeys.has(rowKeyStr(op.model, op.id))) return true;
      const groups = "syncGroups" in op && Array.isArray(op.syncGroups) ? op.syncGroups : [];
      if (groups.length > 0 && !groups.some((g) => allowedSyncGroups.has(g))) return true;
      if (op.op === "batch") return op.ops.some(opUnauthorized);
      return false;
    };
    this._pending = this._pending.filter((p) => !opUnauthorized(p.op));
    for (const slot of this._namedOverlays.values()) {
      slot.pending = slot.pending.filter((p) => !opUnauthorized(p.op));
    }
    return this.evictRows(Array.from(unauthorizedKeys.values()));
  }

  private rebaseDefaultOverlay(): void {
    const nextOverlay = new TsMemLayer();
    for (const p of this._pending) {
      try {
        this.applyToLayer(nextOverlay, p.op, this._headSeq + p.localSeq);
      } catch {
        // Skip stale pending op cleanly.
      }
    }
    this._overlay.clear();
    for (const entry of nextOverlay.rows.values()) {
      this._overlay.upsert(this._schema, entry.key, entry.row);
    }
  }

  resetConfirmedState(): AffectedRow[] {
    const affected: AffectedRow[] = [];
    for (const entry of this._confirmed.rows.values()) {
      affected.push({ key: entry.key, changedFields: [], deleted: true });
    }
    this._confirmed.clear();
    this._overlay.clear();
    this._headSeq = 0;
    this._appliedSeqs.clear();
    this._partitionSeqs.clear();
    this._loadedPartials.clear();
    this._loadedPartialSlices.clear();
    // Replay still-unconfirmed pending mutations onto the clean overlay
    let pendingIdx = 0;
    for (const p of this._pending) {
      pendingIdx++;
      this.applyToLayer(this._overlay, p.op, pendingIdx);
    }
    this.rebaseNamedOverlays();
    return affected;
  }
}

function mergeTouched(
  target: Map<string, { key: RowKey; fields: Set<string> }>,
  incoming: Map<string, { key: RowKey; fields: Set<string> }>,
): void {
  for (const [k, info] of incoming) {
    let existing = target.get(k);
    if (!existing) {
      existing = { key: info.key, fields: new Set() };
      target.set(k, existing);
    }
    for (const f of info.fields) existing.fields.add(f);
  }
}

export type OpfsWorkerQueryKind = "query" | "count" | "aggregate" | "explain";

/**
 * Protocol messages for running `syncbase-wasm` inside a dedicated browser Web Worker
 * backed by OPFS (`FileSystemSyncAccessHandle`).
 */
export type OpfsWorkerRequest =
  | { id: number; type: "init"; schemaJson: string; dbName: string }
  | { id: number; type: "applyLocal"; clientEventId: string; opJson: string }
  /**
   * Answers with the affected rows; one over the host's `ingestDirectBytes` is applied in
   * slices (RFC 0004 section 10.3) and answers with their number.
   */
  | { id: number; type: "applyServerBatch"; batchJson: string }
  /**
   * `rows`: rows frame (`encodeRows`). `reset`: replace the confirmed state (a rebootstrap,
   * pending writes kept): live tabs get no update until the rows are in, so a screen never
   * shows the state between the clear and the new rows.
   */
  | { id: number; type: "hydrateRows"; rows: Uint8Array; headSeq?: number; reset?: boolean }
  | { id: number; type: "importSegment"; segmentId: string; level: number; bytes: Uint8Array }
  | { id: number; type: "flushL0" }
  | { id: number; type: "compactAll"; tombstoneWatermark: number }
  /**
   * Evict rows from the host's engine as a stepped job (RFC 0004 section 10.3); answers with the
   * number of rows it changed. With `atSeq`, rows whose confirmed state is newer are kept.
   */
  | { id: number; type: "evictRows"; keys: Array<{ model: string; id: string }>; atSeq?: number }
  /** Drop every row whose non-empty sync groups miss `syncGroups`; answers with how many went. */
  | { id: number; type: "purge"; syncGroups: string[] }
  /** The host's sync cursor, pending writes and loaded-slice markers (`SyncedStore` on a host). */
  | { id: number; type: "syncState" }
  /** Fold the engine's replay log into a checkpoint, or merge every index run (stepped jobs). */
  | { id: number; type: "checkpoint" }
  | { id: number; type: "indexMerge" }
  | { id: number; type: "get"; model: string; rowId: string }
  | { id: number; type: "scanModel"; model: string }
  | { id: number; type: "scanIndex"; model: string; indexName: string; keyValue: string }
  | { id: number; type: "exportSnapshot" }
  | {
      id: number;
      type: "query";
      /** Which `WasmEngine` query export to run (`query`, `countQueryJson`, ...); `query` answers with a query frame (`queryResultFromFrame`). */
      kind: OpfsWorkerQueryKind;
      /** Wire `QuerySpec` JSON (`toWireQuerySpec`). */
      specJson: string;
      /** Named overlay inside the worker's engine (default: optimistic view). */
      overlay?: string;
      analyze?: boolean;
    }
  | { id: number; type: "savePending"; bytes: Uint8Array }
  /** Loaded partial-slice markers (`[{model,indexName,keyValue}]` JSON), persisted with the next flush. */
  | { id: number; type: "saveSlices"; slicesJson: string; resetEpoch?: number }
  /** `keepPending` clears confirmed state only (re-bootstrap) and leaves the offline queue alone. */
  | { id: number; type: "clearOpfs"; keepPending?: boolean };

export type OpfsWorkerResponse =
  | { id: number; ok: true; result: unknown }
  | { id: number; ok: false; error: string };
