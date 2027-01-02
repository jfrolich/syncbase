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

// Fractional indexing as in David Greenspan's "Implementing Fractional Indexing"
// (https://observablehq.com/@dgreensp/implementing-fractional-indexing) and its CC0 ports
// (rocicorp/fractional-indexing, tldraw). A key is an integer part, whose head character
// gives its length (`a0`..`az`, `b00`.., and `Zz`, `Zy`.. below `a0`), then a base-62
// fraction that never ends in `0`. Appending or prepending steps the integer, so a list
// built at one end keeps keys of a few characters instead of growing one per few inserts.

const DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
/** The integer part with no key before it: keys must stay above it so a prepend always fits. */
const SMALLEST_INTEGER = `A${"0".repeat(26)}`;
/**
 * Random bisections per key. Two clients inserting into the same gap at once land on the
 * same key with probability 2^-16, for about 3 more characters per key.
 */
const JITTER_BITS = 16;

export interface FractionalKeyOptions {
  /**
   * Spread the key randomly inside its slot, so clients inserting into the same gap at once
   * get different keys. Default `true`; pass `false` for repeatable keys, such as a seed.
   */
  jitter?: boolean;
}

function digitValue(c: string): number {
  const code = c.charCodeAt(0);
  return code <= 57 ? code - 48 : code <= 90 ? code - 55 : code - 61;
}

function integerLength(head: string): number {
  if (head >= "a" && head <= "z") return head.charCodeAt(0) - 95; // 'a' -> 2
  if (head >= "A" && head <= "Z") return 92 - head.charCodeAt(0); // 'Z' -> 2
  throw new Error(`invalid fractional key head '${head}'`);
}

function integerPart(key: string): string {
  const n = integerLength(key[0]!);
  if (n > key.length) throw new Error(`invalid fractional key '${key}'`);
  return key.slice(0, n);
}

function validateKey(key: string): void {
  if (key === SMALLEST_INTEGER) throw new Error(`invalid fractional key '${key}'`);
  const int = integerPart(key);
  for (let i = 1; i < key.length; i++) {
    if (!DIGITS.includes(key[i]!)) throw new Error(`invalid fractional key '${key}'`);
  }
  if (key.length > int.length && key.endsWith("0")) throw new Error(`invalid fractional key '${key}' (trailing 0)`);
}

/** A fraction strictly between `a` (may be "") and `b` (null: 1). Neither ends in `0`. */
function midpoint(a: string, b: string | null): string {
  if (b !== null) {
    let n = 0;
    while ((a[n] ?? "0") === b[n]) n++;
    if (n > 0) return b.slice(0, n) + midpoint(a.slice(n), b.slice(n));
  }
  const da = a ? digitValue(a[0]!) : 0;
  const db = b !== null ? digitValue(b[0]!) : DIGITS.length;
  if (db - da > 1) return DIGITS[Math.round((da + db) / 2)]!;
  if (b !== null && b.length > 1) return b[0]!;
  return DIGITS[da]! + midpoint(a.slice(1), null);
}

function incrementInteger(x: string): string | null {
  const head = x[0]!;
  const digs = x.slice(1).split("");
  for (let i = digs.length - 1; i >= 0; i--) {
    const d = digitValue(digs[i]!) + 1;
    if (d < DIGITS.length) {
      digs[i] = DIGITS[d]!;
      return head + digs.join("");
    }
    digs[i] = "0";
  }
  if (head === "Z") return "a0";
  if (head === "z") return null;
  const h = String.fromCharCode(head.charCodeAt(0) + 1);
  if (h > "a") digs.push("0");
  else digs.pop();
  return h + digs.join("");
}

function decrementInteger(x: string): string | null {
  const head = x[0]!;
  const digs = x.slice(1).split("");
  for (let i = digs.length - 1; i >= 0; i--) {
    const d = digitValue(digs[i]!) - 1;
    if (d >= 0) {
      digs[i] = DIGITS[d]!;
      return head + digs.join("");
    }
    digs[i] = "z";
  }
  if (head === "a") return "Zz";
  if (head === "A") return null;
  const h = String.fromCharCode(head.charCodeAt(0) - 1);
  if (h < "Z") digs.push("z");
  else digs.pop();
  return h + digs.join("");
}

/** The key between two valid keys (or list ends), without jitter or input checks. */
function keyBetween(a: string | null, b: string | null): string {
  if (a === null) {
    if (b === null) return "a0";
    const ib = integerPart(b);
    if (ib === SMALLEST_INTEGER) return ib + midpoint("", b.slice(ib.length));
    if (ib < b) return ib;
    const res = decrementInteger(ib);
    if (res === null) throw new Error("no fractional key fits before the smallest key");
    return res;
  }
  const ia = integerPart(a);
  const fa = a.slice(ia.length);
  if (b === null) return incrementInteger(ia) ?? ia + midpoint(fa, null);
  const ib = integerPart(b);
  if (ia === ib) return ia + midpoint(fa, b.slice(ib.length));
  const i = incrementInteger(ia);
  if (i === null) throw new Error("no fractional key fits after the largest key");
  return i < b ? i : ia + midpoint(fa, null);
}

/** `n` evenly spaced keys between `a` and `b`, in order, without jitter or input checks. */
function keysBetween(a: string | null, b: string | null, n: number): string[] {
  if (n <= 0) return [];
  if (n === 1) return [keyBetween(a, b)];
  if (b === null) {
    const out = [keyBetween(a, null)];
    while (out.length < n) out.push(keyBetween(out[out.length - 1]!, null));
    return out;
  }
  if (a === null) {
    const out = [keyBetween(null, b)];
    while (out.length < n) out.push(keyBetween(null, out[out.length - 1]!));
    return out.reverse();
  }
  const mid = Math.floor(n / 2);
  const c = keyBetween(a, b);
  return [...keysBetween(a, c, mid), c, ...keysBetween(c, b, n - mid - 1)];
}

/** A random key strictly between `lo` and `hi`: a random walk of bisections. */
function jitterBetween(lo: string, hi: string): string {
  let key = keyBetween(lo, hi);
  for (let i = 0; i < JITTER_BITS; i++) {
    if (Math.random() < 0.5) lo = key;
    else hi = key;
    key = keyBetween(lo, hi);
  }
  return key;
}

/**
 * `n` sort keys in ascending order, strictly between `prev` and `next` (`null`: the start or
 * end of the list), evenly spaced so the keys stay short. Use it to insert several items at
 * once or to seed a list.
 */
export function fractionalKeysBetween(
  prev: string | null,
  next: string | null,
  n: number,
  options: FractionalKeyOptions = {},
): string[] {
  if (prev !== null) validateKey(prev);
  if (next !== null) validateKey(next);
  if (prev !== null && next !== null && prev >= next) {
    throw new Error(`fractionalKeyBetween requires prev < next (got '${prev}' >= '${next}')`);
  }
  if (options.jitter === false) return keysBetween(prev, next, n);
  // Each key takes a random place in its own slot between two evenly spaced keys, so the
  // keys stay in order and the ends of the list still step the integer part.
  const bounds = keysBetween(prev, next, n + 1);
  return Array.from({ length: n }, (_, i) => jitterBetween(bounds[i]!, bounds[i + 1]!));
}

/**
 * A sort key strictly between `prev` and `next` (`null`: the start or end of the list): the
 * fractional index of an item placed between those neighbours. Keys compare as plain
 * strings. Deterministic across TypeScript, Swift (`FractionalOrder.keyBetween`) and the engine
 * (`fractional_key_between`) with `{ jitter: false }`.
 */
export function fractionalKeyBetween(prev: string | null, next: string | null, options?: FractionalKeyOptions): string {
  return fractionalKeysBetween(prev, next, 1, options)[0]!;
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
