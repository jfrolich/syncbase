/**
 * The row state of a test server (`InMemoryServerBackend`s of the client suites): the Rust
 * engine (WASM) folding the server's committed events. Commands expand here, against the
 * server's row, as the runtime's commit pipeline does: the events it returns carry their
 * primitive ops, never `command` ops.
 */
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type CommandDefinition,
  type CommittedEvent,
  type MutationOp,
  type RowKey,
  type RowState,
  type RustWasmEngineInstance,
  type RustWasmModule,
  type SchemaDescriptor,
  type ServerBatch,
  decodeRow,
  decodeRows,
  opToRustJson,
} from "../src/index.ts";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

export class ServerEngine {
  private readonly _engine: RustWasmEngineInstance;
  private readonly _commands = new Map<string, CommandDefinition<any>>();

  constructor(schema: SchemaDescriptor) {
    this._engine = new wasm.WasmEngine(JSON.stringify(schema));
  }

  registerCommand(def: CommandDefinition<any>): void {
    this._commands.set(def.name, def);
  }

  /** `op` with its commands expanded against the server's rows (a `batch` when one expands to several ops). */
  expand(op: MutationOp): MutationOp {
    if (op.op !== "command") return op;
    const def = this._commands.get(op.name);
    if (!def) throw new Error(`Unknown semantic command '${op.name}'`);
    const ops = def.apply({ model: op.model, id: op.id, current: this.get(op.model, op.id), payload: op.payload });
    if (ops.length === 1) return ops[0]!;
    return { op: "batch", model: op.model, id: op.id, ops, ...(op.syncGroups ? { syncGroups: op.syncGroups } : {}) };
  }

  /** Fold committed events (their commands expanded first) into the server's rows; returns the events as committed. */
  async applyServerBatch(batch: ServerBatch): Promise<CommittedEvent[]> {
    const events = batch.events.map((ev) => ({ ...ev, op: this.expand(ev.op) }));
    this._engine.applyServerBatch(
      JSON.stringify({
        events: events.map((ev) => ({ ...ev, op: opToRustJson(ev.op) })),
        rejected: batch.rejected,
        headSeq: batch.headSeq,
      }),
    );
    return events;
  }

  get(model: string, id: string): RowState | null {
    const bytes = this._engine.get(model, id);
    return bytes ? decodeRow(bytes) : null;
  }

  scanModel(model: string): Array<{ key: RowKey; row: RowState }> {
    return decodeRows(this._engine.scanModel(model));
  }

  /** Rows of `model` whose `indexName` holds `keyValue`; the `id` index is the row of that id. */
  scanIndex(model: string, indexName: string, keyValue: string): Array<{ key: RowKey; row: RowState }> {
    if (indexName === "id") {
      const row = this.get(model, keyValue);
      return row ? [{ key: { model, id: keyValue }, row }] : [];
    }
    return decodeRows(this._engine.scanIndex(model, indexName, keyValue));
  }
}
