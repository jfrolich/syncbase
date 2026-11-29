import type { CommandDefinition } from "./command.ts";
import {
  type AggregateResult,
  type ExplainReport,
  type QueryResult,
  type QuerySpec,
  type WireAggregateResult,
  type WireQueryResult,
  fromWireAggregateResult,
  fromWireExplainReport,
  fromWireQueryResult,
  toWireQuerySpec,
} from "./query-types.ts";
import type { LocalEngineAdapter, ScanIndexRangeOptions, ScanRangeOptions } from "./storage.ts";
import {
  type AffectedRow,
  type CrdtFieldState,
  type FieldEntry,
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

/**
 * Structural interface matching the compiled `syncbase-wasm` `WasmEngine` class.
 */
export interface RustWasmEngineInstance {
  headSeq(): bigint;
  manifestJson(): string;
  applyLocal(clientEventId: string, opJson: string): string;
  applyServerBatch(batchJson: string): string;
  hydrateRows(rowsJson: string, headSeq?: bigint | null): string;
  flushL0(): string | undefined;
  exportSegment(segmentId: string): Uint8Array;
  importSegment(segmentId: string, level: number, bytes: Uint8Array): string;
  compactAll(tombstoneWatermark: bigint): string | undefined;
  get(model: string, id: string): string | undefined;
  getConfirmed?(model: string, id: string): string | undefined;
  getRawConfirmed?(model: string, id: string): string | undefined;
  exportConfirmedRows?(includeTombstones?: boolean | null): string;
  purgeUnauthorizedRows?(allowedGroupsJson: string): string;
  evictRows?(keysJson: string): string;
  resetConfirmedState?(): string;
  pendingMutations?(): string;
  scanModel(model: string, filterJson?: string | null): string;
  scanIndex(model: string, indexName: string, keyValue: string, filterJson?: string | null): string;
  scanIndexRange?(
    model: string,
    indexName: string,
    minKey?: string | null,
    maxKey?: string | null,
    inclusiveMin?: boolean,
    inclusiveMax?: boolean,
    limit?: number | null,
    descending?: boolean,
    filterJson?: string | null,
  ): string;
  searchFullText?(
    model: string,
    fieldName: string,
    query: string,
    limit?: number | null,
    filterJson?: string | null,
  ): string;
  scanRange?(
    model: string,
    startId?: string | null,
    endId?: string | null,
    limit?: number | null,
    filterJson?: string | null,
  ): string;
  scanSyncGroup?(syncGroup: string, model?: string | null): string;
  countIndex?(model: string, indexName: string, keyValue: string, filterJson?: string | null): number;
  createOverlay?(name: string, fromOptimistic: boolean): void;
  listOverlays?(): string;
  discardOverlay?(name: string): boolean;
  applyLocalToOverlay?(name: string, clientEventId: string, opJson: string): string;
  promoteOverlay?(name: string): string;
  getInOverlay?(name: string, model: string, id: string): string | undefined;
  scanModelInOverlay?(name: string, model: string, filterJson?: string | null): string;
  scanIndexInOverlay?(
    name: string,
    model: string,
    indexName: string,
    keyValue: string,
    filterJson?: string | null,
  ): string;
  scanRangeInOverlay?(
    name: string,
    model: string,
    startId?: string | null,
    endId?: string | null,
    limit?: number | null,
    filterJson?: string | null,
  ): string;
  scanSyncGroupInOverlay?(name: string, syncGroup: string, model?: string | null): string;
  queryJson?(specJson: string, filterJson?: string | null): string;
  queryInOverlayJson?(overlay: string, specJson: string, filterJson?: string | null): string;
  countQueryJson?(specJson: string, filterJson?: string | null): number;
  countQueryInOverlayJson?(overlay: string, specJson: string, filterJson?: string | null): number;
  aggregateJson?(specJson: string, filterJson?: string | null): string;
  aggregateInOverlayJson?(overlay: string, specJson: string, filterJson?: string | null): string;
  explainJson?(specJson: string, filterJson: string | null | undefined, analyze: boolean): string;
  explainInOverlayJson?(
    overlay: string,
    specJson: string,
    filterJson: string | null | undefined,
    analyze: boolean,
  ): string;
  markPartialLoaded(model: string, indexName: string, keyValue: string): number;
  isPartialLoaded(model: string, indexName: string, keyValue: string): boolean;
  free?(): void;
}

/** `wasm-bindgen` throws Rust errors as plain strings; surface them as `Error`s. */
function callWasm<T>(fn: () => T): T {
  try {
    return fn();
  } catch (err) {
    throw err instanceof Error ? err : new Error(String(err));
  }
}

function requireExport<K extends keyof RustWasmEngineInstance>(
  wasm: RustWasmEngineInstance,
  name: K,
): NonNullable<RustWasmEngineInstance[K]> {
  const fn = wasm[name];
  if (typeof fn !== "function") {
    throw new Error(`WasmEngine bundle does not export ${String(name)}`);
  }
  return (fn as (...args: unknown[]) => unknown).bind(wasm) as NonNullable<RustWasmEngineInstance[K]>;
}

export interface RustWasmModule {
  WasmEngine: new (schemaJson: string) => RustWasmEngineInstance;
  subscription_hash(model: string, indexName: string, keyValue: string): number;
}

export type RustValueJson =
  | { t: "Null" }
  | { t: "Bool"; v: boolean }
  | { t: "I64"; v: number }
  | { t: "F64"; v: number }
  | { t: "String"; v: string }
  | { t: "Bytes"; v: number[] }
  | { t: "Json"; v: string };

export interface RustRowStateJson {
  fields: Record<
    string,
    {
      seq: number;
      value:
        | { kind: "Scalar"; data: RustValueJson }
        | {
            kind: "Crdt";
            data: {
              checkpoint: number[];
              checkpoint_covered_seq?: number;
              updates: Array<[number, number[]]>;
            };
          };
    }
  >;
  deleted_at: number | null;
  recreated_seq?: number;
  sync_groups_seq?: number;
  sync_groups: string[];
  updated_seq: number;
}

export function scalarToRustValue(v: ScalarValue): RustValueJson {
  if (v === null || v === undefined) return { t: "Null" };
  if (typeof v === "boolean") return { t: "Bool", v };
  if (typeof v === "number") {
    return Number.isInteger(v) ? { t: "I64", v } : { t: "F64", v };
  }
  if (typeof v === "string") return { t: "String", v };
  if (v instanceof Uint8Array) return { t: "Bytes", v: Array.from(v) };
  return { t: "Json", v: JSON.stringify(v) };
}

export function rustValueToScalar(rv: RustValueJson): ScalarValue {
  switch (rv.t) {
    case "Null":
      return null;
    case "Bool":
    case "I64":
    case "F64":
    case "String":
      return rv.v;
    case "Bytes":
      return new Uint8Array(rv.v);
    case "Json":
      return JSON.parse(rv.v) as Record<string, unknown>;
  }
}

export function rowStateToRustJson(row: RowState): RustRowStateJson {
  const fields: RustRowStateJson["fields"] = {};
  for (const [k, entry] of Object.entries(row.fields)) {
    if (entry.kind === "scalar") {
      fields[k] = {
        seq: entry.seq,
        value: { kind: "Scalar", data: scalarToRustValue(entry.value) },
      };
    } else {
      fields[k] = {
        seq: entry.seq,
        value: {
          kind: "Crdt",
          data: {
            checkpoint: Array.from(entry.value.checkpoint),
            checkpoint_covered_seq: entry.value.checkpointCoveredSeq ?? 0,
            updates: entry.value.updates.map((u) => [u.seq, Array.from(u.bytes)]),
          },
        },
      };
    }
  }
  return {
    fields,
    deleted_at: row.deletedAt,
    recreated_seq: row.recreatedSeq ?? 0,
    sync_groups_seq: row.syncGroupsSeq ?? 0,
    sync_groups: [...row.syncGroups],
    updated_seq: row.updatedSeq,
  };
}

export function rustJsonToRowState(raw: RustRowStateJson): RowState {
  const fields: Record<string, FieldEntry> = {};
  for (const [k, entry] of Object.entries(raw.fields)) {
    if (entry.value.kind === "Scalar") {
      fields[k] = {
        seq: entry.seq,
        kind: "scalar",
        value: rustValueToScalar(entry.value.data),
      };
    } else {
      const crdt: CrdtFieldState = {
        checkpoint: new Uint8Array(entry.value.data.checkpoint),
        checkpointCoveredSeq: entry.value.data.checkpoint_covered_seq ?? 0,
        updates: entry.value.data.updates.map(([seq, bytes]) => ({
          seq,
          bytes: new Uint8Array(bytes),
        })),
      };
      fields[k] = { seq: entry.seq, kind: "crdt", value: crdt };
    }
  }
  return {
    fields,
    deletedAt: raw.deleted_at,
    recreatedSeq: raw.recreated_seq ?? 0,
    syncGroupsSeq: raw.sync_groups_seq ?? 0,
    syncGroups: [...raw.sync_groups],
    updatedSeq: raw.updated_seq,
  };
}

export function opToRustJson(op: MutationOp): Record<string, unknown> {
  switch (op.op) {
    case "put":
      return {
        op: "put",
        model: op.model,
        id: op.id,
        fields: Object.fromEntries(
          Object.entries(op.fields).map(([k, v]) => [k, scalarToRustValue(v)]),
        ),
        sync_groups: op.syncGroups,
      };
    case "patch":
      return {
        op: "patch",
        model: op.model,
        id: op.id,
        fields: Object.fromEntries(
          Object.entries(op.fields).map(([k, v]) => [k, scalarToRustValue(v)]),
        ),
        sync_groups: op.syncGroups ?? null,
      };
    case "delete":
      return {
        op: "delete",
        model: op.model,
        id: op.id,
        sync_groups: op.syncGroups ?? null,
      };
    case "crdtUpdate":
      return {
        op: "crdtUpdate",
        model: op.model,
        id: op.id,
        field: op.field,
        update: Array.from(op.update),
        sync_groups: op.syncGroups ?? null,
      };
    case "crdtCheckpoint":
      return {
        op: "crdtCheckpoint",
        model: op.model,
        id: op.id,
        field: op.field,
        checkpoint: Array.from(op.checkpoint),
        covered_seq: op.coveredSeq,
      };
    case "command":
      return {
        op: "command",
        name: op.name,
        model: op.model,
        id: op.id,
        payload: scalarToRustValue(op.payload as ScalarValue),
        sync_groups: op.syncGroups ?? null,
      };
    case "batch":
      return {
        op: "batch",
        model: op.model,
        id: op.id,
        ops: op.ops.map(opToRustJson),
        sync_groups: op.syncGroups ?? null,
      };
  }
}

/**
 * `LocalEngineAdapter` powered directly by the compiled Rust `syncbase-wasm`
 * `WasmEngine` (immutable `SBSEG001` segments, posting-list indexes, compaction,
 * and optimistic overlay).
 */
export class WasmLocalEngine implements LocalEngineAdapter {
  private readonly _wasm: RustWasmEngineInstance;
  private readonly _commands = new Map<string, CommandDefinition<any>>();
  private _pending: PendingMutation[] = [];
  private readonly _overlayPending = new Map<string, PendingMutation[]>();
  private readonly _partitionSeqs = new Map<string, number>();
  private readonly _appliedPartitionSeqs = new Set<string>();
  private _loadedSubs = new Set<number>();
  private readonly _loadedPartialSlices = new Map<
    number,
    { model: string; indexName: string; keyValue: string }
  >();
  private _nextLocalSeq = 1;

  constructor(wasmModule: RustWasmModule, schema: SchemaDescriptor) {
    this._wasm = new wasmModule.WasmEngine(JSON.stringify(schema));
  }

  get raw(): RustWasmEngineInstance {
    return this._wasm;
  }

  headSeq(): number {
    return Number(this._wasm.headSeq());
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
    const h = this._wasm.markPartialLoaded(model, indexName, keyValue);
    this._loadedSubs.add(h);
    this._loadedPartialSlices.set(h, { model, indexName, keyValue });
    return h;
  }

  loadedPartialSlices(): Array<{ model: string; indexName: string; keyValue: string }> {
    return Array.from(this._loadedPartialSlices.values());
  }

  isPartialLoaded(model: string, indexName: string, keyValue: string): boolean {
    const h = subscriptionHash(model, indexName, keyValue);
    return this._loadedSubs.has(h) && this._wasm.isPartialLoaded(model, indexName, keyValue);
  }

  unmarkPartialLoaded(model: string, indexName: string, keyValue: string): void {
    const h = subscriptionHash(model, indexName, keyValue);
    this._loadedSubs.delete(h);
    this._loadedPartialSlices.delete(h);
  }

  loadedSubscriptionHashes(): number[] {
    return Array.from(this._loadedSubs).sort((a, b) => a - b);
  }

  async applyLocal(
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }> {
    const expanded = this.expandIfCommand(op);
    const allAffected: AffectedRow[] = [];
    for (let i = 0; i < expanded.length; i++) {
      const subId = expanded.length === 1 ? clientEventId : `${clientEventId}#${i}`;
      const res = JSON.parse(
        this._wasm.applyLocal(subId, JSON.stringify(opToRustJson(expanded[i]!))),
      ) as { affected: AffectedRow[] };
      allAffected.push(...res.affected);
    }
    const pending: PendingMutation = {
      localSeq: this._nextLocalSeq++,
      clientEventId,
      op,
    };
    this._pending.push(pending);
    return { pending, affected: allAffected };
  }

  async applyServerBatch(batch: ServerBatch): Promise<AffectedRow[]> {
    const doneIds = new Set<string>(batch.rejected.map((r) => r.clientEventId));
    const rustRejected = [...batch.rejected];
    if (batch.ackedClientEventIds) {
      for (const cid of batch.ackedClientEventIds) {
        doneIds.add(cid);
        rustRejected.push({ clientEventId: cid, reason: "already_committed" });
      }
    }
    const rustEvents: Array<{
      seq: number;
      clientEventId: string | null;
      op: Record<string, unknown>;
      syncGroups?: string[];
      coalescedClientEventIds?: string[];
      partitionId?: string;
    }> = [];

    let nextRustSeq = this.headSeq() + 1;
    let maxRustSeq = this.headSeq();

    for (const ev of batch.events) {
      if (ev.clientEventId) doneIds.add(ev.clientEventId);
      if (ev.coalescedClientEventIds) {
        for (const cid of ev.coalescedClientEventIds) {
          doneIds.add(cid);
          if (cid !== ev.clientEventId) {
            rustRejected.push({ clientEventId: cid, reason: "coalesced" });
          }
        }
      }

      const partitionId = ev.partitionId ?? batch.partitionId;
      let applySeq = ev.seq;
      if (partitionId) {
        const dedupKey = `${partitionId}\x1f${ev.seq}`;
        if (this._appliedPartitionSeqs.has(dedupKey)) continue;
        this._appliedPartitionSeqs.add(dedupKey);
        const prev = this._partitionSeqs.get(partitionId) ?? 0;
        if (ev.seq > prev) this._partitionSeqs.set(partitionId, ev.seq);
        // Never bump an older cross-partition delete (e.g. from moveRowPartition's source
        // shard) past a newer live Put on the destination shard.
        if (ev.op.op === "delete") {
          const cur = this.getRawConfirmed(ev.op.model, ev.op.id);
          if (cur && !isRowDeleted(cur) && ev.seq < (cur.recreatedSeq ?? 0)) {
            continue;
          }
        }
        applySeq = Math.max(nextRustSeq, ev.seq);
        nextRustSeq = applySeq + 1;
      }
      if (applySeq > maxRustSeq) maxRustSeq = applySeq;

      const expanded = this.expandIfCommand(ev.op);
      for (let i = 0; i < expanded.length; i++) {
        rustEvents.push({
          seq: applySeq,
          clientEventId:
            ev.clientEventId && expanded.length > 1
              ? `${ev.clientEventId}#${i}`
              : ev.clientEventId,
          op: opToRustJson(expanded[i]!),
          ...(ev.syncGroups ? { syncGroups: ev.syncGroups } : {}),
          ...(ev.coalescedClientEventIds ? { coalescedClientEventIds: ev.coalescedClientEventIds } : {}),
          ...(partitionId ? { partitionId } : {}),
        });
      }
    }

    if (batch.partitionSeqs) {
      for (const [pid, seq] of Object.entries(batch.partitionSeqs)) {
        const prev = this._partitionSeqs.get(pid) ?? 0;
        if (seq > prev) this._partitionSeqs.set(pid, seq);
      }
    } else if (batch.partitionId && batch.headSeq > (this._partitionSeqs.get(batch.partitionId) ?? 0)) {
      this._partitionSeqs.set(batch.partitionId, batch.headSeq);
    }

    this._pending = this._pending.filter((p) => !doneIds.has(p.clientEventId));
    const res = JSON.parse(
      this._wasm.applyServerBatch(
        JSON.stringify({
          events: rustEvents,
          rejected: rustRejected,
          headSeq: Math.max(batch.headSeq, maxRustSeq),
        }),
      ),
    ) as AffectedRow[];
    return res;
  }

  async hydrateRows(
    rows: Array<{ key: RowKey; row: RowState }>,
    headSeq?: number,
    partitionSeqs?: PartitionCursorMap,
  ): Promise<AffectedRow[]> {
    let effectiveHeadSeq = headSeq;
    if (partitionSeqs) {
      for (const [pid, seq] of Object.entries(partitionSeqs)) {
        const prev = this._partitionSeqs.get(pid) ?? 0;
        if (seq > prev) this._partitionSeqs.set(pid, seq);
        if (effectiveHeadSeq === undefined || seq > effectiveHeadSeq) {
          effectiveHeadSeq = seq;
        }
      }
    }
    const pairs = rows.map(({ key, row }) => [key, rowStateToRustJson(row)]);
    const res = JSON.parse(
      this._wasm.hydrateRows(
        JSON.stringify(pairs),
        effectiveHeadSeq !== undefined ? BigInt(effectiveHeadSeq) : undefined,
      ),
    ) as AffectedRow[];
    return res;
  }

  flushL0(): { id: string; bytes: Uint8Array } | null {
    const metaJson = this._wasm.flushL0();
    if (!metaJson) return null;
    const meta = JSON.parse(metaJson) as { id: string };
    return { id: meta.id, bytes: this._wasm.exportSegment(meta.id) };
  }

  importSegment(segmentId: string, level: number, bytes: Uint8Array): void {
    this._wasm.importSegment(segmentId, level, bytes);
  }

  compactAll(tombstoneWatermark = 0): { id: string; bytes: Uint8Array } | null {
    const metaJson = this._wasm.compactAll(BigInt(tombstoneWatermark));
    if (!metaJson) return null;
    const meta = JSON.parse(metaJson) as { id: string };
    return { id: meta.id, bytes: this._wasm.exportSegment(meta.id) };
  }

  get(model: string, id: string): RowState | null {
    const json = this._wasm.get(model, id);
    if (!json) return null;
    return rustJsonToRowState(JSON.parse(json) as RustRowStateJson);
  }

  getConfirmed(model: string, id: string): RowState | null {
    if (!this._wasm.getConfirmed) {
      throw new Error("WasmEngine bundle does not export getConfirmed");
    }
    const json = this._wasm.getConfirmed(model, id);
    if (!json) return null;
    return rustJsonToRowState(JSON.parse(json) as RustRowStateJson);
  }

  getRawConfirmed(model: string, id: string): RowState | null {
    if (!this._wasm.getRawConfirmed) {
      return this.getConfirmed(model, id);
    }
    const json = this._wasm.getRawConfirmed(model, id);
    if (!json) return null;
    return rustJsonToRowState(JSON.parse(json) as RustRowStateJson);
  }

  exportConfirmedRows(includeTombstones = false): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.exportConfirmedRows) {
      throw new Error("WasmEngine bundle does not export exportConfirmedRows");
    }
    const pairs = JSON.parse(
      this._wasm.exportConfirmedRows(includeTombstones),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  purgeUnauthorizedRows(allowedSyncGroups: ReadonlySet<string>): AffectedRow[] {
    if (!this._wasm.purgeUnauthorizedRows) {
      throw new Error("WasmEngine bundle does not export purgeUnauthorizedRows");
    }
    const affected = JSON.parse(
      this._wasm.purgeUnauthorizedRows(JSON.stringify(Array.from(allowedSyncGroups))),
    ) as AffectedRow[];
    const evictedSet = new Set(affected.map((a) => `${a.key.model}\x1f${a.key.id}`));
    const shouldDrop = (op: MutationOp): boolean => {
      if (evictedSet.has(`${op.model}\x1f${op.id}`)) return true;
      const groups = "syncGroups" in op && Array.isArray(op.syncGroups) ? op.syncGroups : [];
      if (groups.length > 0 && !groups.some((g) => allowedSyncGroups.has(g))) return true;
      if (op.op === "batch") return op.ops.some(shouldDrop);
      return false;
    };
    this._pending = this._pending.filter((p) => !shouldDrop(p.op));
    for (const [name, list] of this._overlayPending) {
      this._overlayPending.set(name, list.filter((p) => !shouldDrop(p.op)));
    }
    return affected;
  }

  evictRows(keys: RowKey[]): AffectedRow[] {
    if (!this._wasm.evictRows) {
      throw new Error("WasmEngine bundle does not export evictRows");
    }
    const affected = JSON.parse(this._wasm.evictRows(JSON.stringify(keys))) as AffectedRow[];
    const evictedSet = new Set(keys.map((k) => `${k.model}\x1f${k.id}`));
    const shouldDrop = (op: MutationOp): boolean => {
      if (evictedSet.has(`${op.model}\x1f${op.id}`)) return true;
      if (op.op === "batch") return op.ops.some(shouldDrop);
      return false;
    };
    this._pending = this._pending.filter((p) => !shouldDrop(p.op));
    for (const [name, list] of this._overlayPending) {
      this._overlayPending.set(name, list.filter((p) => !shouldDrop(p.op)));
    }
    return affected;
  }

  resetConfirmedState(): AffectedRow[] {
    if (!this._wasm.resetConfirmedState) {
      throw new Error("WasmEngine bundle does not export resetConfirmedState");
    }
    this._partitionSeqs.clear();
    this._appliedPartitionSeqs.clear();
    this._loadedSubs.clear();
    this._loadedPartialSlices.clear();
    return JSON.parse(this._wasm.resetConfirmedState()) as AffectedRow[];
  }

  scanModel(model: string): Array<{ key: RowKey; row: RowState }> {
    const pairs = JSON.parse(this._wasm.scanModel(model)) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  scanRange(model: string, opts?: ScanRangeOptions): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.scanRange) {
      throw new Error("WasmEngine bundle does not export scanRange");
    }
    const pairs = JSON.parse(
      this._wasm.scanRange(model, opts?.startId ?? null, opts?.endId ?? null, opts?.limit ?? null),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  scanIndex(
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }> {
    const pairs = JSON.parse(
      this._wasm.scanIndex(model, indexName, keyValue),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  scanIndexRange(
    model: string,
    indexName: string,
    opts?: ScanIndexRangeOptions,
  ): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.scanIndexRange) {
      throw new Error("WasmEngine bundle does not export scanIndexRange");
    }
    const pairs = JSON.parse(
      this._wasm.scanIndexRange(
        model,
        indexName,
        opts?.minKey ?? null,
        opts?.maxKey ?? null,
        opts?.inclusiveMin ?? true,
        opts?.inclusiveMax ?? true,
        opts?.limit ?? null,
        opts?.descending ?? false,
        null,
      ),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  searchFullText(
    model: string,
    fieldName: string,
    query: string,
    limit?: number,
  ): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.searchFullText) {
      throw new Error("WasmEngine bundle does not export searchFullText");
    }
    const pairs = JSON.parse(
      this._wasm.searchFullText(model, fieldName, query, limit ?? null, null),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  scanSyncGroup(syncGroup: string, model?: string): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.scanSyncGroup) {
      throw new Error("WasmEngine bundle does not export scanSyncGroup");
    }
    const pairs = JSON.parse(
      this._wasm.scanSyncGroup(syncGroup, model ?? null),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  createOverlay(name: string, opts?: { fromOptimistic?: boolean }): void {
    if (!this._wasm.createOverlay) {
      throw new Error("WasmEngine bundle does not export createOverlay");
    }
    const fromOptimistic = opts?.fromOptimistic ?? false;
    this._wasm.createOverlay(name, fromOptimistic);
    this._overlayPending.set(
      name,
      fromOptimistic ? this._pending.map((p) => ({ ...p })) : [],
    );
  }

  listOverlays(): string[] {
    if (!this._wasm.listOverlays) {
      throw new Error("WasmEngine bundle does not export listOverlays");
    }
    return JSON.parse(this._wasm.listOverlays()) as string[];
  }

  discardOverlay(name: string): boolean {
    if (!this._wasm.discardOverlay) {
      throw new Error("WasmEngine bundle does not export discardOverlay");
    }
    this._overlayPending.delete(name);
    return this._wasm.discardOverlay(name);
  }

  async applyLocalToOverlay(
    name: string,
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }> {
    if (!this._wasm.applyLocalToOverlay) {
      throw new Error("WasmEngine bundle does not export applyLocalToOverlay");
    }
    const expanded = this.expandIfCommand(op, (m, id) => this.getInOverlay(name, m, id));
    const allAffected: AffectedRow[] = [];
    for (let i = 0; i < expanded.length; i++) {
      const subId = expanded.length === 1 ? clientEventId : `${clientEventId}#${i}`;
      const res = JSON.parse(
        this._wasm.applyLocalToOverlay(name, subId, JSON.stringify(opToRustJson(expanded[i]!))),
      ) as { affected: AffectedRow[] };
      allAffected.push(...res.affected);
    }
    const pending: PendingMutation = {
      localSeq: this._nextLocalSeq++,
      clientEventId,
      op,
    };
    const list = this._overlayPending.get(name) ?? [];
    list.push(pending);
    this._overlayPending.set(name, list);
    return { pending, affected: allAffected };
  }

  async promoteOverlay(
    name: string,
  ): Promise<{ pending: PendingMutation[]; affected: AffectedRow[] }> {
    if (!this._wasm.promoteOverlay) {
      throw new Error("WasmEngine bundle does not export promoteOverlay");
    }
    const res = JSON.parse(this._wasm.promoteOverlay(name)) as {
      affected: AffectedRow[];
    };
    const promoted = this._overlayPending.get(name) ?? [];
    this._overlayPending.delete(name);
    this._pending.push(...promoted);
    return { pending: promoted, affected: res.affected };
  }

  getInOverlay(name: string, model: string, id: string): RowState | null {
    if (!this._wasm.getInOverlay) {
      throw new Error("WasmEngine bundle does not export getInOverlay");
    }
    const json = this._wasm.getInOverlay(name, model, id);
    if (!json) return null;
    return rustJsonToRowState(JSON.parse(json) as RustRowStateJson);
  }

  scanModelInOverlay(name: string, model: string): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.scanModelInOverlay) {
      throw new Error("WasmEngine bundle does not export scanModelInOverlay");
    }
    const pairs = JSON.parse(
      this._wasm.scanModelInOverlay(name, model),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  scanIndexInOverlay(
    name: string,
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.scanIndexInOverlay) {
      throw new Error("WasmEngine bundle does not export scanIndexInOverlay");
    }
    const pairs = JSON.parse(
      this._wasm.scanIndexInOverlay(name, model, indexName, keyValue),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  scanRangeInOverlay(
    name: string,
    model: string,
    opts?: ScanRangeOptions,
  ): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.scanRangeInOverlay) {
      throw new Error("WasmEngine bundle does not export scanRangeInOverlay");
    }
    const pairs = JSON.parse(
      this._wasm.scanRangeInOverlay(
        name,
        model,
        opts?.startId ?? null,
        opts?.endId ?? null,
        opts?.limit ?? null,
      ),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  scanSyncGroupInOverlay(
    name: string,
    syncGroup: string,
    model?: string,
  ): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.scanSyncGroupInOverlay) {
      throw new Error("WasmEngine bundle does not export scanSyncGroupInOverlay");
    }
    const pairs = JSON.parse(
      this._wasm.scanSyncGroupInOverlay(name, syncGroup, model ?? null),
    ) as Array<[RowKey, RustRowStateJson]>;
    return pairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
  }

  // ---------------------------------------------------------------------------
  // Declarative queries (Rust `syncbase-core::query`)
  // ---------------------------------------------------------------------------

  query(spec: QuerySpec): QueryResult {
    const run = requireExport(this._wasm, "queryJson");
    const json = callWasm(() => run(JSON.stringify(toWireQuerySpec(spec)), null));
    return fromWireQueryResult(JSON.parse(json) as WireQueryResult);
  }

  queryInOverlay(overlay: string, spec: QuerySpec): QueryResult {
    const run = requireExport(this._wasm, "queryInOverlayJson");
    const json = callWasm(() => run(overlay, JSON.stringify(toWireQuerySpec(spec)), null));
    return fromWireQueryResult(JSON.parse(json) as WireQueryResult);
  }

  countQuery(spec: QuerySpec): number {
    const run = requireExport(this._wasm, "countQueryJson");
    return callWasm(() => run(JSON.stringify(toWireQuerySpec(spec)), null));
  }

  countQueryInOverlay(overlay: string, spec: QuerySpec): number {
    const run = requireExport(this._wasm, "countQueryInOverlayJson");
    return callWasm(() => run(overlay, JSON.stringify(toWireQuerySpec(spec)), null));
  }

  aggregate(spec: QuerySpec): AggregateResult {
    const run = requireExport(this._wasm, "aggregateJson");
    const json = callWasm(() => run(JSON.stringify(toWireQuerySpec(spec)), null));
    return fromWireAggregateResult(JSON.parse(json) as WireAggregateResult);
  }

  aggregateInOverlay(overlay: string, spec: QuerySpec): AggregateResult {
    const run = requireExport(this._wasm, "aggregateInOverlayJson");
    const json = callWasm(() => run(overlay, JSON.stringify(toWireQuerySpec(spec)), null));
    return fromWireAggregateResult(JSON.parse(json) as WireAggregateResult);
  }

  explain(spec: QuerySpec, opts?: { analyze?: boolean }): ExplainReport {
    const run = requireExport(this._wasm, "explainJson");
    const json = callWasm(() =>
      run(JSON.stringify(toWireQuerySpec(spec)), null, opts?.analyze ?? false),
    );
    return fromWireExplainReport(JSON.parse(json) as ExplainReport);
  }

  explainInOverlay(overlay: string, spec: QuerySpec, opts?: { analyze?: boolean }): ExplainReport {
    const run = requireExport(this._wasm, "explainInOverlayJson");
    const json = callWasm(() =>
      run(overlay, JSON.stringify(toWireQuerySpec(spec)), null, opts?.analyze ?? false),
    );
    return fromWireExplainReport(JSON.parse(json) as ExplainReport);
  }

  private expandIfCommand(
    op: MutationOp,
    lookup: (model: string, id: string) => RowState | null = (m, id) => this.get(m, id),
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
}
