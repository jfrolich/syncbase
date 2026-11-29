/**
 * Built-in cross-platform CRDT primitives encoded with compact `SBW1` binary
 * frames (`@syncbase/client/wire`), giving apps Kanban/list fractional ordering,
 * distributed counters, and collaborative tag sets out of the box alongside Yjs.
 */

import type { CrdtCodec } from "./crdt.ts";
import { decodeWire, encodeWire } from "./wire.ts";

// ──────────────────── 1. PN-Counter (Increment / Decrement) ────────────────────

export interface PnCounterState {
  p: Record<string, number>;
  n: Record<string, number>;
}

export class PnCounterDoc {
  private _p: Record<string, number> = {};
  private _n: Record<string, number> = {};
  private readonly _listeners = new Set<(update: Uint8Array) => void>();

  get value(): number {
    let total = 0;
    for (const v of Object.values(this._p)) total += v;
    for (const v of Object.values(this._n)) total -= v;
    return total;
  }

  increment(replicaId: string, by = 1): Uint8Array {
    if (by < 0) return this.decrement(replicaId, -by);
    this._p[replicaId] = (this._p[replicaId] ?? 0) + by;
    return this.emitState();
  }

  decrement(replicaId: string, by = 1): Uint8Array {
    if (by < 0) return this.increment(replicaId, -by);
    this._n[replicaId] = (this._n[replicaId] ?? 0) + by;
    return this.emitState();
  }

  mergeState(other: PnCounterState): void {
    for (const [k, v] of Object.entries(other.p)) {
      if (v > (this._p[k] ?? 0)) this._p[k] = v;
    }
    for (const [k, v] of Object.entries(other.n)) {
      if (v > (this._n[k] ?? 0)) this._n[k] = v;
    }
  }

  toState(): PnCounterState {
    return { p: { ...this._p }, n: { ...this._n } };
  }

  subscribe(listener: (update: Uint8Array) => void): () => void {
    this._listeners.add(listener);
    return () => this._listeners.delete(listener);
  }

  private emitState(): Uint8Array {
    const bytes = encodeWire(this.toState());
    for (const l of this._listeners) l(bytes);
    return bytes;
  }
}

export const PnCounterCrdtCodec: CrdtCodec<PnCounterDoc> = {
  name: "pn_counter",
  createDoc: () => new PnCounterDoc(),
  applyUpdate: (doc, update) => {
    if (update.length === 0) return;
    doc.mergeState(decodeWire<PnCounterState>(update));
  },
  encodeState: (doc) => encodeWire(doc.toState()),
  mergeUpdates: (updates) => {
    const doc = new PnCounterDoc();
    for (const u of updates) {
      if (u.length > 0) doc.mergeState(decodeWire<PnCounterState>(u));
    }
    return encodeWire(doc.toState());
  },
  onLocalUpdate: (doc, listener) => doc.subscribe(listener),
};

// ──────────────────── 2. LWW-Element-Set (Tags / Labels) ────────────────────

export interface LwwSetState {
  adds: Record<string, number>;
  removes: Record<string, number>;
}

export class LwwSetDoc {
  private _adds: Record<string, number> = {};
  private _removes: Record<string, number> = {};
  private readonly _listeners = new Set<(update: Uint8Array) => void>();

  values(): string[] {
    const out: string[] = [];
    for (const [item, addTs] of Object.entries(this._adds)) {
      const remTs = this._removes[item] ?? 0;
      if (addTs >= remTs) out.push(item);
    }
    return out.sort();
  }

  has(item: string): boolean {
    const addTs = this._adds[item] ?? 0;
    if (addTs === 0) return false;
    return addTs >= (this._removes[item] ?? 0);
  }

  add(item: string, ts = Date.now()): Uint8Array {
    const nextTs = Math.max(ts, (this._adds[item] ?? 0) + 1, (this._removes[item] ?? 0) + 1);
    this._adds[item] = nextTs;
    return this.emitState();
  }

  remove(item: string, ts = Date.now()): Uint8Array {
    const nextTs = Math.max(ts, (this._adds[item] ?? 0) + 1, (this._removes[item] ?? 0) + 1);
    this._removes[item] = nextTs;
    return this.emitState();
  }

  mergeState(other: LwwSetState): void {
    for (const [k, v] of Object.entries(other.adds)) {
      if (v > (this._adds[k] ?? 0)) this._adds[k] = v;
    }
    for (const [k, v] of Object.entries(other.removes)) {
      if (v > (this._removes[k] ?? 0)) this._removes[k] = v;
    }
  }

  toState(): LwwSetState {
    return { adds: { ...this._adds }, removes: { ...this._removes } };
  }

  subscribe(listener: (update: Uint8Array) => void): () => void {
    this._listeners.add(listener);
    return () => this._listeners.delete(listener);
  }

  private emitState(): Uint8Array {
    const bytes = encodeWire(this.toState());
    for (const l of this._listeners) l(bytes);
    return bytes;
  }
}

export const LwwSetCrdtCodec: CrdtCodec<LwwSetDoc> = {
  name: "lww_set",
  createDoc: () => new LwwSetDoc(),
  applyUpdate: (doc, update) => {
    if (update.length === 0) return;
    doc.mergeState(decodeWire<LwwSetState>(update));
  },
  encodeState: (doc) => encodeWire(doc.toState()),
  mergeUpdates: (updates) => {
    const doc = new LwwSetDoc();
    for (const u of updates) {
      if (u.length > 0) doc.mergeState(decodeWire<LwwSetState>(u));
    }
    return encodeWire(doc.toState());
  },
  onLocalUpdate: (doc, listener) => doc.subscribe(listener),
};

// ──────────────────── 3. Fractional-Index Order (Kanban / Lists) ────────────────────

const ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
const MID_CHAR = ALPHABET[Math.floor(ALPHABET.length / 2)]!;

/**
 * Compute a lexicographically ordered key strictly between `prev` and `next`.
 * Deterministic across all platforms (Kanban drag-and-drop, checklist ordering).
 */
export function fractionalKeyBetween(prev: string | null, next: string | null): string {
  const a = prev ?? "";
  const b = next ?? "";
  if (a && b && a >= b) {
    throw new Error(`fractionalKeyBetween requires prev < next (got '${a}' >= '${b}')`);
  }

  let i = 0;
  let prefix = "";
  let candidate = "";
  while (true) {
    const lo = i < a.length ? ALPHABET.indexOf(a[i]!) : 0;
    const hi = b.length > 0 && i < b.length ? ALPHABET.indexOf(b[i]!) : ALPHABET.length;
    if (hi - lo > 1) {
      const mid = Math.floor((lo + hi) / 2);
      candidate = prefix + ALPHABET[mid]!;
      break;
    }
    prefix += i < a.length ? a[i]! : ALPHABET[0]!;
    i++;
    if (i > 64) {
      candidate = `${prefix}${MID_CHAR}`;
      break;
    }
  }
  const strictlyBetween = (key: string) =>
    (a.length === 0 || a < key) && (b.length === 0 || key < b);
  if (!strictlyBetween(candidate)) {
    candidate = `${a}${MID_CHAR}`;
    if (!strictlyBetween(candidate)) {
      throw new Error(`no fractional key fits between '${a}' and '${b}'`);
    }
  }
  return candidate;
}

export interface FractionalOrderState {
  /** Map from itemId -> { key, ts } (LWW per moved item). */
  positions: Record<string, { key: string; ts: number }>;
}

export class FractionalOrderDoc {
  private _positions: Record<string, { key: string; ts: number }> = {};
  private readonly _listeners = new Set<(update: Uint8Array) => void>();

  /** Return all tracked item IDs in deterministic fractional order (ASCII codepoint sort). */
  orderedIds(): string[] {
    return Object.entries(this._positions)
      .sort((a, b) =>
        a[1].key < b[1].key
          ? -1
          : a[1].key > b[1].key
            ? 1
            : a[0] < b[0]
              ? -1
              : a[0] > b[0]
                ? 1
                : 0,
      )
      .map(([id]) => id);
  }

  keyOf(itemId: string): string | undefined {
    return this._positions[itemId]?.key;
  }

  moveBetween(
    itemId: string,
    afterId: string | null,
    beforeId: string | null,
    ts = Date.now(),
  ): string {
    const prevKey = afterId ? (this._positions[afterId]?.key ?? null) : null;
    const nextKey = beforeId ? (this._positions[beforeId]?.key ?? null) : null;
    const key = fractionalKeyBetween(prevKey, nextKey);
    const nextTs = Math.max(ts, (this._positions[itemId]?.ts ?? 0) + 1);
    this._positions[itemId] = { key, ts: nextTs };
    this.emitState();
    return key;
  }

  mergeState(other: FractionalOrderState): void {
    for (const [id, entry] of Object.entries(other.positions)) {
      const cur = this._positions[id];
      if (!cur || entry.ts > cur.ts || (entry.ts === cur.ts && entry.key > cur.key)) {
        this._positions[id] = { ...entry };
      }
    }
  }

  toState(): FractionalOrderState {
    const positions: FractionalOrderState["positions"] = {};
    for (const [k, v] of Object.entries(this._positions)) positions[k] = { ...v };
    return { positions };
  }

  subscribe(listener: (update: Uint8Array) => void): () => void {
    this._listeners.add(listener);
    return () => this._listeners.delete(listener);
  }

  private emitState(): Uint8Array {
    const bytes = encodeWire(this.toState());
    for (const l of this._listeners) l(bytes);
    return bytes;
  }
}

export const FractionalOrderCrdtCodec: CrdtCodec<FractionalOrderDoc> = {
  name: "fractional_order",
  createDoc: () => new FractionalOrderDoc(),
  applyUpdate: (doc, update) => {
    if (update.length === 0) return;
    doc.mergeState(decodeWire<FractionalOrderState>(update));
  },
  encodeState: (doc) => encodeWire(doc.toState()),
  mergeUpdates: (updates) => {
    const doc = new FractionalOrderDoc();
    for (const u of updates) {
      if (u.length > 0) doc.mergeState(decodeWire<FractionalOrderState>(u));
    }
    return encodeWire(doc.toState());
  },
  onLocalUpdate: (doc, listener) => doc.subscribe(listener),
};
