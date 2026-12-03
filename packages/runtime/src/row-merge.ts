/**
 * The engine's row rules the server applies outside an engine, by the Rust engine (WASM): the
 * join of two row states (`RowState::merge_from`), and a full-text field's length for BM25
 * (`tokenize_full_text_counts`). The WASM module must be loaded (`loadDefaultWasmModule`, or
 * the Worker's `initSyncbaseWasmSync`) before either runs: every server path that merges rows
 * reads segments through the WASM codec first.
 */
import { type RowState, decodeRow, encodeRow } from "@syncbase/client";
import * as wasm from "@syncbase/wasm";

function loaded<T>(fn: () => T): T {
  try {
    return fn();
  } catch (err) {
    if (err instanceof TypeError) throw new Error(`syncbase: the WASM module is not loaded (${err.message})`);
    throw err instanceof Error ? err : new Error(String(err));
  }
}

/**
 * Join-semilattice merge of two row states (commutative, associative, idempotent): Rust
 * `syncbase_core::RowState::merge_from`.
 */
export function mergeRowStates(a: RowState, b: RowState): RowState {
  return decodeRow(loaded(() => wasm.mergeRowStates(encodeRow(a), encodeRow(b))));
}

/** The number of full-text tokens of `text` before deduplication (a BM25 field length). */
export function fullTextLength(text: string): number {
  return loaded(() => wasm.fullTextLength(text));
}
