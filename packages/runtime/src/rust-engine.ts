/**
 * The engine in this process (`@syncbase/wasm`'s `WasmEngine`), wrapped with TypeScript row
 * shapes: the sequencer's and the fan-out's hot engine (rows only, `setRowsOnly(true)`: point
 * reads, key scans and server batches; their queries run on the index reader), and the engine
 * tests and benchmarks drive directly. Browser tabs never load it: their engine host calls the
 * WASM engine itself (`@syncbase/client`'s `OpfsWorkerHost`).
 */
import {
  type AffectedRow,
  type AggregateResult,
  type CommandDefinition,
  type ExplainReport,
  type MutationOp,
  type PartitionCursorMap,
  type PendingMutation,
  type QueryResult,
  type QuerySpec,
  type RowKey,
  type RowState,
  type RustWasmEngineInstance,
  type RustWasmModule,
  type SchemaDescriptor,
  type ServerBatch,
  type WireAggregateResult,
  decodeRow,
  decodeRows,
  encodeRows,
  fromWireAggregateResult,
  fromWireExplainReport,
  opToRustJson,
  queryResultFromFrame,
  toWireQuerySpec,
} from "@syncbase/client";

/** The WASM binding throws the engine's errors as plain strings; surface them as `Error`s. */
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

/** A set of sequence numbers as ascending, disjoint ranges: a stream without gaps is one of them. */
export class SeqRanges {
  private readonly _ranges: Array<[first: number, last: number]> = [];

  get size(): number {
    return this._ranges.length;
  }

  /** The first range that ends at `seq` or later. New numbers are mostly the highest, so look from the end. */
  private at(seq: number): number {
    let i = this._ranges.length;
    while (i > 0 && this._ranges[i - 1]![1] >= seq) i--;
    return i;
  }

  has(seq: number): boolean {
    const range = this._ranges[this.at(seq)];
    return range !== undefined && range[0] <= seq;
  }

  add(seq: number): void {
    const i = this.at(seq);
    const before = this._ranges[i - 1];
    const after = this._ranges[i];
    if (after && after[0] <= seq) return;
    const joinsAfter = after?.[0] === seq + 1;
    if (before?.[1] === seq - 1) {
      before[1] = joinsAfter ? after![1] : seq;
      if (joinsAfter) this._ranges.splice(i, 1);
    } else if (joinsAfter) after![0] = seq;
    else this._ranges.splice(i, 0, [seq, seq]);
  }
}

export class RustEngine {
  private readonly _wasm: RustWasmEngineInstance;
  private readonly _commands = new Map<string, CommandDefinition<any>>();
  private _pending: PendingMutation[] = [];
  private readonly _overlayPending = new Map<string, PendingMutation[]>();
  private readonly _partitionSeqs = new Map<string, number>();
  private readonly _appliedPartitionSeqs = new Map<string, SeqRanges>();
  private _unlogged = false;
  private _nextLocalSeq = 1;

  constructor(readonly wasmModule: RustWasmModule, schema: SchemaDescriptor) {
    this._wasm = new wasmModule.WasmEngine(JSON.stringify(schema));
  }

  get raw(): RustWasmEngineInstance {
    return this._wasm;
  }

  /** Gives its memory back. Nothing may use it after that. */
  free(): void {
    this._wasm.free?.();
  }

  headSeq(): number {
    return Number(this._wasm.headSeq());
  }

  /**
   * Keep confirmed rows without in-memory postings (`true`), or with them
   * (`false`, the default). For an engine that answers no queries over
   * confirmed rows: the server's hot engine serves point reads and key
   * scans, and its queries run on the index reader. Saves the postings'
   * upkeep on every write and their memory; queries over confirmed rows fail.
   */
  setRowsOnly(rowsOnly: boolean): void {
    this._wasm.setRowsOnly?.(rowsOnly);
  }

  /**
   * Keep no WAL and no replay log inside the engine (`true`). For an engine
   * that is never reopened from its own store: the server's hot engine is
   * rebuilt from the sequencer's WAL and segments, so the engine's own log
   * would hold every unflushed row a second time and be copied on every write.
   */
  setUnlogged(unlogged: boolean): void {
    this._wasm.setUnlogged?.(unlogged);
    this._unlogged = unlogged;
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
    return this.applyCommitted(batch);
  }

  /** Synchronous so a sequencer can publish rows and their cursor in one turn. */
  applyCommitted(batch: ServerBatch): AffectedRow[] {
    // The mirror owns its vector outside WASM, so check the prefix before
    // recording this page. The engine checks the final owner and row clock.
    const evictedKeys = batch.evictedKeys?.filter(key => {
      const pid = key.partitionId ?? batch.partitionId;
      return !pid || key.seq > (this._partitionSeqs.get(pid) ?? 0);
    });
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
      partitionId?: string;
    }> = [];

    const pageSeqs = new Map<string, Set<number>>();
    const advances = new Map<string, number>();
    const advance = (pid: string, seq: number) => {
      if (seq > (advances.get(pid) ?? this._partitionSeqs.get(pid) ?? 0)) advances.set(pid, seq);
    };
    for (const ev of batch.events) {
      if (ev.clientEventId) doneIds.add(ev.clientEventId);

      const partitionId = ev.partitionId ?? batch.partitionId;
      if (partitionId) {
        let page = pageSeqs.get(partitionId);
        if (!page) pageSeqs.set(partitionId, page = new Set());
        if (page.has(ev.seq) || this._appliedPartitionSeqs.get(partitionId)?.has(ev.seq)) continue;
        page.add(ev.seq);
        advance(partitionId, ev.seq);
      }

      const expanded = this.expandIfCommand(ev.op);
      for (let i = 0; i < expanded.length; i++) {
        rustEvents.push({
          seq: ev.seq,
          clientEventId:
            ev.clientEventId && expanded.length > 1
              ? `${ev.clientEventId}#${i}`
              : ev.clientEventId,
          op: opToRustJson(expanded[i]!),
          ...(ev.syncGroups ? { syncGroups: ev.syncGroups } : {}),
          ...(partitionId ? { partitionId } : {}),
        });
      }
    }

    if (batch.partitionSeqs) {
      for (const [pid, seq] of Object.entries(batch.partitionSeqs)) advance(pid, seq);
    } else if (batch.partitionId) {
      advance(batch.partitionId, batch.headSeq);
    }

    const partitioned = Boolean(batch.partitionSeqs || batch.partitionId || rustEvents[0]?.partitionId);
    const res = JSON.parse(
      this._wasm.applyServerBatch(
        JSON.stringify({
          events: rustEvents,
          rejected: rustRejected,
          evictedKeys,
          headSeq: batch.headSeq,
          // Mirrors filter partition events above. A logged engine owns its
          // vector; neither path may rewrite source clocks before hydration.
          sourceFiltered: partitioned && this._unlogged,
          partitionSeqs: partitioned && (!this._unlogged || evictedKeys?.length)
            ? { ...this.partitionSeqs(), ...Object.fromEntries(advances) } : undefined,
        }),
      ),
    ) as AffectedRow[];
    // A rejected page must remain retryable, including its optimistic writes.
    for (const [pid, seq] of advances) this._partitionSeqs.set(pid, seq);
    for (const [pid, seqs] of pageSeqs) {
      let applied = this._appliedPartitionSeqs.get(pid);
      if (!applied) this._appliedPartitionSeqs.set(pid, applied = new SeqRanges());
      for (const seq of seqs) applied.add(seq);
    }
    this._pending = this._pending.filter((p) => !doneIds.has(p.clientEventId));
    for (const [name, list] of this._overlayPending) {
      this._overlayPending.set(name, list.filter((p) => !doneIds.has(p.clientEventId)));
    }
    return res;
  }

  async hydrateRows(
    rows: Array<{ key: RowKey; row: RowState }>,
    headSeq?: number,
    partitionSeqs?: PartitionCursorMap,
  ): Promise<AffectedRow[]> {
    let effectiveHeadSeq = headSeq;
    const entries = Object.entries(partitionSeqs ?? {});
    for (const [, seq] of entries) {
      if (effectiveHeadSeq === undefined || seq > effectiveHeadSeq) effectiveHeadSeq = seq;
    }
    const res = JSON.parse(
      this._wasm.hydrateRows(
        encodeRows(rows),
        effectiveHeadSeq !== undefined ? BigInt(effectiveHeadSeq) : undefined,
      ),
    ) as AffectedRow[];
    for (const [pid, seq] of entries) {
      if (seq > (this._partitionSeqs.get(pid) ?? 0)) this._partitionSeqs.set(pid, seq);
    }
    return res;
  }

  flushL0(): { id: string; bytes: Uint8Array } | null {
    const metaJson = this._wasm.flushL0();
    if (!metaJson) return null;
    const meta = JSON.parse(metaJson) as { id: string };
    return { id: meta.id, bytes: this._wasm.exportSegment(meta.id) };
  }

  get(model: string, id: string): RowState | null {
    const bytes = this._wasm.get(model, id);
    return bytes ? decodeRow(bytes) : null;
  }

  getConfirmed(model: string, id: string): RowState | null {
    if (!this._wasm.getConfirmed) {
      throw new Error("WasmEngine bundle does not export getConfirmed");
    }
    const bytes = this._wasm.getConfirmed(model, id);
    return bytes ? decodeRow(bytes) : null;
  }

  getRawConfirmed(model: string, id: string): RowState | null {
    if (!this._wasm.getRawConfirmed) {
      return this.getConfirmed(model, id);
    }
    const bytes = this._wasm.getRawConfirmed(model, id);
    return bytes ? decodeRow(bytes) : null;
  }

  exportConfirmedRows(includeTombstones = false): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.exportConfirmedRows) {
      throw new Error("WasmEngine bundle does not export exportConfirmedRows");
    }
    return decodeRows(this._wasm.exportConfirmedRows(includeTombstones));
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

  scanModel(model: string): Array<{ key: RowKey; row: RowState }> {
    return decodeRows(this._wasm.scanModel(model));
  }

  scanRange(model: string, opts?: { startId?: string; endId?: string; limit?: number }): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.scanRange) {
      throw new Error("WasmEngine bundle does not export scanRange");
    }
    return decodeRows(this._wasm.scanRange(model, opts?.startId ?? null, opts?.endId ?? null, opts?.limit ?? null));
  }

  scanIndex(
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }> {
    return decodeRows(this._wasm.scanIndex(model, indexName, keyValue));
  }

  scanSyncGroup(syncGroup: string, model?: string): Array<{ key: RowKey; row: RowState }> {
    if (!this._wasm.scanSyncGroup) {
      throw new Error("WasmEngine bundle does not export scanSyncGroup");
    }
    return decodeRows(this._wasm.scanSyncGroup(syncGroup, model ?? null));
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
    // Writes the default view has pending (a fork of the optimistic view carries them) stay once.
    const have = new Set(this._pending.map((p) => p.clientEventId));
    const promoted = (this._overlayPending.get(name) ?? []).filter((p) => !have.has(p.clientEventId));
    this._overlayPending.delete(name);
    this._pending.push(...promoted);
    return { pending: promoted, affected: res.affected };
  }

  getInOverlay(name: string, model: string, id: string): RowState | null {
    if (!this._wasm.getInOverlay) {
      throw new Error("WasmEngine bundle does not export getInOverlay");
    }
    const bytes = this._wasm.getInOverlay(name, model, id);
    return bytes ? decodeRow(bytes) : null;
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
    return decodeRows(this._wasm.scanIndexInOverlay(name, model, indexName, keyValue));
  }

  query(spec: QuerySpec): QueryResult {
    const run = requireExport(this._wasm, "query");
    return queryResultFromFrame(callWasm(() => run(JSON.stringify(toWireQuerySpec(spec)), null)));
  }

  /** Rows matching `spec`'s filter. */
  countQuery(spec: QuerySpec): number {
    const run = requireExport(this._wasm, "countQueryJson");
    return callWasm(() => run(JSON.stringify(toWireQuerySpec(spec)), null));
  }

  aggregate(spec: QuerySpec): AggregateResult {
    const run = requireExport(this._wasm, "aggregateJson");
    const json = callWasm(() => run(JSON.stringify(toWireQuerySpec(spec)), null));
    return fromWireAggregateResult(JSON.parse(json) as WireAggregateResult);
  }

  explain(spec: QuerySpec, opts?: { analyze?: boolean }): ExplainReport {
    const run = requireExport(this._wasm, "explainJson");
    const json = callWasm(() =>
      run(JSON.stringify(toWireQuerySpec(spec)), null, opts?.analyze ?? false),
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
