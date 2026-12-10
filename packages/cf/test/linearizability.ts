/**
 * Porcupine-style backtracking linearizability checker (Wing & Gong algorithm
 * with bitset/state memoization) for verifying concurrent database histories.
 *
 * A history consists of operations with real-time `[call, ret]` intervals.
 * An operation `A` happens-before `B` iff `A.ret < B.call`. The checker searches
 * for a total linearization order consistent with all happens-before edges such
 * that executing every operation against the sequential specification `model`
 * matches its observed output.
 */

export interface HistoryOp<TIn, TOut> {
  id: number;
  clientId: string;
  call: number;
  ret: number;
  input: TIn;
  output: TOut;
  /** True if the operation failed ambiguously (may or may not have taken effect). */
  ambiguous?: boolean;
}

export interface SequentialModel<TState, TIn, TOut> {
  init(): TState;
  step(state: TState, input: TIn, output: TOut): { ok: true; next: TState } | { ok: false };
  hash(state: TState): string;
}

export interface LinearizabilityResult {
  linearizable: boolean;
  /** Linearization order (op IDs) when linearizable. */
  order?: number[];
  /** Number of states explored before concluding. */
  statesExplored: number;
  /** Diagnostic when non-linearizable or search budget exceeded. */
  reason?: string;
}

/**
 * Check whether `history` is linearizable with respect to `model`.
 *
 * Supports histories of arbitrary length by partitioning into independent
 * non-overlapping epochs first (any time cut where no operation is in flight
 * cleanly splits the search), then running memoized DFS within each epoch.
 */
export function checkLinearizability<TState, TIn, TOut>(
  history: ReadonlyArray<HistoryOp<TIn, TOut>>,
  model: SequentialModel<TState, TIn, TOut>,
  maxStates = 200_000,
): LinearizabilityResult {
  if (history.length === 0) {
    return { linearizable: true, order: [], statesExplored: 1 };
  }

  // Sort by call time, then return time.
  const sorted = [...history].sort((a, b) => a.call - b.call || a.ret - b.ret || a.id - b.id);

  // Partition into independent intervals separated by quiescent points (where
  // every earlier operation has returned strictly before any later call) ONLY
  // when the prefix contains no ambiguous ops; otherwise solve in one chunk so
  // backtracking can revisit whether an ambiguous op took effect.
  const chunks: Array<HistoryOp<TIn, TOut>[]> = [];
  let chunkStart = 0;
  let maxRet = sorted[0]!.ret;
  let hasAmbiguous = Boolean(sorted[0]!.ambiguous);
  for (let i = 1; i < sorted.length; i++) {
    const op = sorted[i]!;
    if (op.call > maxRet && !hasAmbiguous) {
      chunks.push(sorted.slice(chunkStart, i));
      chunkStart = i;
      maxRet = op.ret;
      hasAmbiguous = Boolean(op.ambiguous);
    } else {
      if (op.ret > maxRet) maxRet = op.ret;
      if (op.ambiguous) hasAmbiguous = true;
    }
  }
  chunks.push(sorted.slice(chunkStart));

  let state = model.init();
  const fullOrder: number[] = [];
  let totalExplored = 0;

  for (const chunk of chunks) {
    const res = solveChunk(chunk, state, model, maxStates - totalExplored);
    totalExplored += res.statesExplored;
    if (!res.linearizable || !res.finalState || !res.order) {
      return {
        linearizable: false,
        statesExplored: totalExplored,
        reason: res.reason ?? "history is not linearizable",
      };
    }
    state = res.finalState;
    fullOrder.push(...res.order);
  }

  return { linearizable: true, order: fullOrder, statesExplored: totalExplored };
}

function solveChunk<TState, TIn, TOut>(
  ops: ReadonlyArray<HistoryOp<TIn, TOut>>,
  initialState: TState,
  model: SequentialModel<TState, TIn, TOut>,
  budget: number,
): {
  linearizable: boolean;
  finalState?: TState;
  order?: number[];
  statesExplored: number;
  reason?: string;
} {
  const n = ops.length;
  const done = new Uint8Array(n);
  const visited = new Set<string>();
  const order: number[] = [];
  let explored = 0;
  let finalState: TState | undefined;
  let budgetExceeded = false;

  // Precompute happens-before prerequisites: `prereqs[j]` holds indices `i` with `ops[i].ret < ops[j].call`.
  const prereqs: number[][] = Array.from({ length: n }, () => []);
  for (let j = 0; j < n; j++) {
    const opJ = ops[j]!;
    for (let i = 0; i < n; i++) {
      if (i !== j && ops[i]!.ret < opJ.call) {
        prereqs[j]!.push(i);
      }
    }
  }

  function bitKey(): string {
    let s = "";
    for (let i = 0; i < n; i++) s += done[i] === 1 ? "1" : done[i] === 2 ? "2" : "0";
    return s;
  }

  function dfs(remaining: number, state: TState): boolean {
    if (remaining === 0) {
      finalState = state;
      return true;
    }
    if (explored >= budget) {
      budgetExceeded = true;
      return false;
    }
    const memoKey = `${bitKey()}|${model.hash(state)}`;
    if (visited.has(memoKey)) return false;
    visited.add(memoKey);
    explored++;

    // Find the minimum return time among remaining operations: any candidate
    // linearized next MUST have `call <= minRet`, otherwise it strictly follows
    // some remaining operation that has not yet been linearized!
    let minRet = Infinity;
    for (let i = 0; i < n; i++) {
      if (done[i] === 0 && ops[i]!.ret < minRet) {
        minRet = ops[i]!.ret;
      }
    }

    for (let i = 0; i < n; i++) {
      if (done[i] !== 0) continue;
      const op = ops[i]!;
      if (op.call > minRet) continue;

      let ready = true;
      for (const p of prereqs[i]!) {
        if (done[p] === 0) {
          ready = false;
          break;
        }
      }
      if (!ready) continue;

      // Branch 1: execute the operation.
      const res = model.step(state, op.input, op.output);
      if (res.ok) {
        done[i] = 1;
        order.push(op.id);
        if (dfs(remaining - 1, res.next)) return true;
        order.pop();
        done[i] = 0;
      }

      // Branch 2 (ambiguous operations only): operation did not take effect.
      if (op.ambiguous) {
        done[i] = 2;
        if (dfs(remaining - 1, state)) return true;
        done[i] = 0;
      }
    }

    return false;
  }

  const ok = dfs(n, initialState);
  if (ok) {
    return { linearizable: true, finalState, order, statesExplored: explored };
  }
  return {
    linearizable: false,
    statesExplored: explored,
    reason: budgetExceeded
      ? `linearizability search budget exceeded (${budget} states)`
      : `no valid linearization found for chunk of ${n} concurrent ops`,
  };
}

/**
 * Per-workspace versioned key-value sequential model for Syncbase HTTP/WS
 * linearizability checks:
 * - `put(key, value)` advances `headSeq` and sets `rows[key] = value`
 * - `read(key)` observes `(value, headSeq)` consistent with current state
 * - `query()` observes a snapshot of `rows` and `headSeq`
 */
export type KvOpInput =
  | { kind: "put"; key: string; value: number }
  | { kind: "delete"; key: string }
  | { kind: "read"; key: string };

export type KvOpOutput =
  | { kind: "put"; ok: boolean; seq?: number }
  | { kind: "delete"; ok: boolean; seq?: number }
  | { kind: "read"; value: number | null; headSeq: number };

export interface KvModelState {
  rows: Record<string, number>;
  headSeq: number;
}

export function createKvLinearizabilityModel(): SequentialModel<KvModelState, KvOpInput, KvOpOutput> {
  return {
    init: () => ({ rows: {}, headSeq: 0 }),
    step(state, input, output) {
      if (input.kind === "put" && output.kind === "put") {
        if (!output.ok) return { ok: true, next: state };
        const nextSeq = state.headSeq + 1;
        if (output.seq !== undefined && output.seq !== nextSeq) {
          return { ok: false };
        }
        return {
          ok: true,
          next: {
            rows: { ...state.rows, [input.key]: input.value },
            headSeq: nextSeq,
          },
        };
      }
      if (input.kind === "delete" && output.kind === "delete") {
        if (!output.ok) return { ok: true, next: state };
        const nextSeq = state.headSeq + 1;
        if (output.seq !== undefined && output.seq !== nextSeq) {
          return { ok: false };
        }
        const nextRows = { ...state.rows };
        delete nextRows[input.key];
        return {
          ok: true,
          next: { rows: nextRows, headSeq: nextSeq },
        };
      }
      if (input.kind === "read" && output.kind === "read") {
        const cur = state.rows[input.key] ?? null;
        if (cur !== output.value) return { ok: false };
        if (output.headSeq !== state.headSeq) return { ok: false };
        return { ok: true, next: state };
      }
      return { ok: false };
    },
    hash(state) {
      const keys = Object.keys(state.rows).sort();
      return `${state.headSeq}:${keys.map((k) => `${k}=${state.rows[k]}`).join(",")}`;
    },
  };
}
