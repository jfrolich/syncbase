import type { CommandDefinition } from "./command.ts";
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
  subscriptionHash,
} from "./types.ts";

export interface ScanRangeOptions {
  startId?: string;
  endId?: string;
  limit?: number;
}

/**
 * Storage + optimistic-overlay engine contract implemented by both:
 * 1. `WasmLocalEngine` / `OpfsWorkerClient` (Rust `syncbase-wasm` LSM engine over OPFS)
 * 2. `MemoryLocalEngine` (pure TS implementation with identical layered semantics for SSR & tests)
 */
export interface LocalEngineAdapter {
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
  scanRange?(model: string, opts?: ScanRangeOptions): Array<{ key: RowKey; row: RowState }>;
  scanSyncGroup?(syncGroup: string, model?: string): Array<{ key: RowKey; row: RowState }>;
  getConfirmed?(model: string, id: string): RowState | null;
  markPartialLoaded(model: string, indexName: string, keyValue: string): number;
  isPartialLoaded(model: string, indexName: string, keyValue: string): boolean;
  loadedSubscriptionHashes(): number[];
  pendingMutations(): PendingMutation[];
  /** Export confirmed rows (without optimistic overlay) for durable local snapshots. */
  exportConfirmedRows?(): Array<{ key: RowKey; row: RowState }>;
  /** Export hydrated partial slice descriptors for durable local snapshots. */
  loadedPartialSlices?(): Array<{ model: string; indexName: string; keyValue: string }>;
  /** Evict all rows whose non-empty `syncGroups` no longer intersect `allowedSyncGroups`. */
  purgeUnauthorizedRows?(allowedSyncGroups: ReadonlySet<string>): AffectedRow[];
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
      fields[k] = { ...entry };
    } else {
      fields[k] = {
        seq: entry.seq,
        kind: "crdt",
        value: {
          checkpoint: new Uint8Array(entry.value.checkpoint),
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
    syncGroups: [...row.syncGroups],
    updatedSeq: row.updatedSeq,
  };
}

function isRowDeleted(row: RowState): boolean {
  if (row.deletedAt === null) return false;
  let maxFieldSeq = 0;
  for (const f of Object.values(row.fields)) {
    if (f.seq > maxFieldSeq) maxFieldSeq = f.seq;
  }
  return row.deletedAt >= maxFieldSeq;
}

function applyPrimitiveToRow(row: RowState, seq: number, op: MutationOp): string[] {
  const changed: string[] = [];
  if (seq > row.updatedSeq) row.updatedSeq = seq;

  switch (op.op) {
    case "put": {
      if (row.deletedAt !== null && seq > row.deletedAt) {
        row.deletedAt = null;
      }
      if (op.syncGroups.length > 0) {
        row.syncGroups = [...op.syncGroups];
      }
      for (const [k, v] of Object.entries(op.fields)) {
        const existing = row.fields[k];
        if (!existing || seq >= existing.seq) {
          row.fields[k] = { seq, kind: "scalar", value: v };
          changed.push(k);
        }
      }
      break;
    }
    case "patch": {
      if (op.syncGroups) {
        row.syncGroups = [...op.syncGroups];
      }
      for (const [k, v] of Object.entries(op.fields)) {
        const existing = row.fields[k];
        if (!existing || seq >= existing.seq) {
          row.fields[k] = { seq, kind: "scalar", value: v };
          changed.push(k);
        }
      }
      break;
    }
    case "delete": {
      if (op.syncGroups) {
        row.syncGroups = [...op.syncGroups];
      }
      if (row.deletedAt === null || seq >= row.deletedAt) {
        row.deletedAt = seq;
        changed.push("__deleted");
      }
      break;
    }
    case "crdtUpdate": {
      if (op.syncGroups) {
        row.syncGroups = [...op.syncGroups];
      }
      const existing = row.fields[op.field];
      let state: CrdtFieldState;
      if (existing && existing.kind === "crdt") {
        state = existing.value;
      } else {
        state = { checkpoint: new Uint8Array(0), updates: [] };
        row.fields[op.field] = { seq, kind: "crdt", value: state };
      }
      const dup = state.updates.some(
        (u) => u.seq === seq && bytesEqual(u.bytes, op.update),
      );
      if (!dup) {
        state.updates.push({ seq, bytes: new Uint8Array(op.update) });
        state.updates.sort((a, b) => a.seq - b.seq);
      }
      row.fields[op.field]!.seq = Math.max(row.fields[op.field]!.seq, seq);
      changed.push(op.field);
      break;
    }
    case "crdtCheckpoint": {
      const existing = row.fields[op.field];
      const remaining =
        existing && existing.kind === "crdt"
          ? existing.value.updates.filter((u) => u.seq > op.coveredSeq)
          : [];
      row.fields[op.field] = {
        seq: Math.max(existing?.seq ?? 0, seq),
        kind: "crdt",
        value: { checkpoint: new Uint8Array(op.checkpoint), updates: remaining },
      };
      changed.push(op.field);
      break;
    }
    case "command":
      throw new Error(`Command '${op.name}' must be expanded before primitive apply`);
  }
  return changed;
}

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function mergeRowsInPlace(target: RowState, incoming: RowState): void {
  const incomingNewer = incoming.updatedSeq >= target.updatedSeq;
  if (incoming.updatedSeq > target.updatedSeq) {
    target.updatedSeq = incoming.updatedSeq;
  }
  if (incoming.deletedAt !== null) {
    target.deletedAt =
      target.deletedAt === null
        ? incoming.deletedAt
        : Math.max(target.deletedAt, incoming.deletedAt);
  }
  if ((incoming.syncGroups.length > 0 && incomingNewer) || target.syncGroups.length === 0) {
    target.syncGroups = [...incoming.syncGroups];
  }
  for (const [k, entry] of Object.entries(incoming.fields)) {
    const existing = target.fields[k];
    if (!existing) {
      target.fields[k] =
        entry.kind === "scalar"
          ? { ...entry }
          : {
              seq: entry.seq,
              kind: "crdt",
              value: {
                checkpoint: new Uint8Array(entry.value.checkpoint),
                updates: entry.value.updates.map((u) => ({
                  seq: u.seq,
                  bytes: new Uint8Array(u.bytes),
                })),
              },
            };
    } else if (existing.kind === "crdt" && entry.kind === "crdt") {
      if (entry.value.checkpoint.length > 0 && existing.value.checkpoint.length === 0) {
        existing.value.checkpoint = new Uint8Array(entry.value.checkpoint);
      }
      for (const u of entry.value.updates) {
        if (!existing.value.updates.some((e) => e.seq === u.seq && bytesEqual(e.bytes, u.bytes))) {
          existing.value.updates.push({ seq: u.seq, bytes: new Uint8Array(u.bytes) });
        }
      }
      existing.value.updates.sort((a, b) => a.seq - b.seq);
      existing.seq = Math.max(existing.seq, entry.seq);
    } else if (entry.seq >= existing.seq) {
      target.fields[k] =
        entry.kind === "scalar"
          ? { ...entry }
          : {
              seq: entry.seq,
              kind: "crdt",
              value: {
                checkpoint: new Uint8Array(entry.value.checkpoint),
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
    const localSeq = slot.nextLocalSeq++;
    const pending: PendingMutation = { localSeq, clientEventId, op };
    slot.pending.push(pending);
    const touched = this.applyToLayer(slot.layer, op, this._headSeq + localSeq);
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
    const localSeq = this._nextLocalSeq++;
    const pending: PendingMutation = { localSeq, clientEventId, op };
    this._pending.push(pending);
    const touched = this.applyToLayer(this._overlay, op, this._headSeq + localSeq);
    return { pending, affected: this.buildAffectedForLayer(this._overlay, touched) };
  }

  async applyServerBatch(batch: ServerBatch): Promise<AffectedRow[]> {
    const touched = new Map<string, { key: RowKey; fields: Set<string> }>();
    const doneIds = new Set<string>();

    for (const rej of batch.rejected) {
      doneIds.add(rej.clientEventId);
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
    this._pending = this._pending.filter((p) => !doneIds.has(p.clientEventId));
    this._overlay.clear();

    for (const p of this._pending) {
      const sub = this.applyToLayer(this._overlay, p.op, this._headSeq + p.localSeq);
      mergeTouched(touched, sub);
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
      slot.layer.clear();
      for (const p of slot.pending) {
        this.applyToLayer(slot.layer, p.op, this._headSeq + p.localSeq);
      }
    }
  }

  private expandOp(
    op: MutationOp,
    lookup: (model: string, id: string) => RowState | null,
  ): MutationOp[] {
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
        () => ({ fields: {}, deletedAt: null, syncGroups: [], updatedSeq: 0 }),
        (row) => applyPrimitiveToRow(row, ev.seq, prim),
      );
      let t = touched.get(k);
      if (!t) {
        t = { key, fields: new Set() };
        touched.set(k, t);
      }
      for (const f of changed) t.fields.add(f);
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

  purgeUnauthorizedRows(allowedSyncGroups: ReadonlySet<string>): AffectedRow[] {
    const affected: AffectedRow[] = [];
    const removeFrom = (layer: TsMemLayer, recordAffected: boolean) => {
      for (const [k, entry] of Array.from(layer.rows.entries())) {
        if (
          entry.row.syncGroups.length > 0 &&
          !entry.row.syncGroups.some((g) => allowedSyncGroups.has(g))
        ) {
          layer.deleteKey(this._schema, k);
          if (recordAffected) {
            affected.push({ key: entry.key, changedFields: [], deleted: true });
          }
        }
      }
    };
    removeFrom(this._confirmed, true);
    removeFrom(this._overlay, true);
    for (const slot of this._namedOverlays.values()) {
      removeFrom(slot.layer, false);
    }
    return affected;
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

/**
 * Protocol messages for running `syncbase-wasm` inside a dedicated browser Web Worker
 * backed by OPFS (`FileSystemSyncAccessHandle`).
 */
export type OpfsWorkerRequest =
  | { id: number; type: "init"; schemaJson: string; dbName: string }
  | { id: number; type: "applyLocal"; clientEventId: string; opJson: string }
  | { id: number; type: "applyServerBatch"; batchJson: string }
  | { id: number; type: "importSegment"; segmentId: string; level: number; bytes: Uint8Array }
  | { id: number; type: "flushL0" }
  | { id: number; type: "compactAll"; tombstoneWatermark: number }
  | { id: number; type: "get"; model: string; rowId: string }
  | { id: number; type: "scanIndex"; model: string; indexName: string; keyValue: string };

export type OpfsWorkerResponse =
  | { id: number; ok: true; result: unknown }
  | { id: number; ok: false; error: string };
