/**
 * The engine's row codec in TypeScript: the binary form of rows at the WASM
 * boundary (`crates/syncbase-core/src/value.rs`, `RowKey::encode`,
 * `RowState::encode`, `encode_rows`). Little-endian; strings and byte
 * strings are a `u32` length then the bytes.
 *
 * Frames:
 * - row: one `RowState`.
 * - rows: a `u32` count, then per row its `RowKey` and `RowState`.
 * - query: a `u32` length and the JSON of a `QueryResult` whose hits carry no
 *   `row`, then a `u32` hit count and per hit a `u8` (1 when a row follows)
 *   and the row.
 *
 * Scalar values map like the JSON form did (`scalarToRustValue`): integers
 * to I64, other numbers to F64, objects and arrays to Json text.
 */

import type { CrdtFieldState, FieldEntry, RowKey, RowState, ScalarValue } from "./types.ts";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

// Value tags (`Value::encode`).
const NULL = 0;
const BOOL = 1;
const I64 = 2;
const F64 = 3;
const STRING = 4;
const BYTES = 5;
const JSON_TEXT = 6;

class Writer {
  buf: Uint8Array;
  view: DataView;
  len = 0;

  constructor(capacity: number) {
    this.buf = new Uint8Array(capacity);
    this.view = new DataView(this.buf.buffer);
  }

  private ensure(extra: number): void {
    if (this.len + extra <= this.buf.length) return;
    let next = this.buf.length * 2;
    while (next < this.len + extra) next *= 2;
    const grown = new Uint8Array(next);
    grown.set(this.buf.subarray(0, this.len));
    this.buf = grown;
    this.view = new DataView(grown.buffer);
  }

  u8(v: number): void {
    this.ensure(1);
    this.buf[this.len++] = v;
  }

  u32(v: number): void {
    this.ensure(4);
    this.view.setUint32(this.len, v, true);
    this.len += 4;
  }

  /** Non-negative safe integer (sequence numbers), as two `u32` halves without BigInt. */
  u64(v: number): void {
    this.ensure(8);
    this.view.setUint32(this.len, v >>> 0, true);
    this.view.setUint32(this.len + 4, Math.floor(v / 0x1_0000_0000) >>> 0, true);
    this.len += 8;
  }

  /** Safe integer, two's complement as two `u32` halves without BigInt. */
  i64(v: number): void {
    this.ensure(8);
    const hi = Math.floor(v / 0x1_0000_0000);
    this.view.setUint32(this.len, (v - hi * 0x1_0000_0000) >>> 0, true);
    this.view.setInt32(this.len + 4, hi, true);
    this.len += 8;
  }

  f64(v: number): void {
    this.ensure(8);
    this.view.setFloat64(this.len, v, true);
    this.len += 8;
  }

  bytes(b: Uint8Array): void {
    this.u32(b.length);
    this.ensure(b.length);
    this.buf.set(b, this.len);
    this.len += b.length;
  }

  str(s: string): void {
    // At most 3 bytes per UTF-16 code unit.
    this.ensure(4 + s.length * 3);
    const at = this.len;
    this.len += 4;
    let n = 0;
    if (s.length > 16) {
      // Native encoding wins for long text, and needs no JIT warm-up.
      n = encoder.encodeInto(s, this.buf.subarray(this.len)).written;
    } else {
      for (; n < s.length; n++) {
        const c = s.charCodeAt(n);
        if (c >= 0x80) break;
        this.buf[this.len + n] = c;
      }
      if (n < s.length) n += encoder.encodeInto(s.slice(n), this.buf.subarray(this.len + n)).written;
    }
    this.view.setUint32(at, n, true);
    this.len += n;
  }

  finish(): Uint8Array {
    return this.buf.subarray(0, this.len);
  }
}

class Reader {
  pos = 0;
  readonly view: DataView;

  constructor(
    readonly buf: Uint8Array,
    view?: DataView,
  ) {
    this.view = view ?? new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  }

  u8(): number {
    if (this.pos >= this.buf.length) throw new Error("row codec: unexpected end of input");
    return this.buf[this.pos++]!;
  }

  u32(): number {
    const v = this.view.getUint32(this.pos, true);
    this.pos += 4;
    return v;
  }

  u64(): number {
    const lo = this.view.getUint32(this.pos, true);
    const hi = this.view.getUint32(this.pos + 4, true);
    this.pos += 8;
    return hi * 0x1_0000_0000 + lo;
  }

  i64(): number {
    const lo = this.view.getUint32(this.pos, true);
    const hi = this.view.getInt32(this.pos + 4, true);
    this.pos += 8;
    return hi * 0x1_0000_0000 + lo;
  }

  f64(): number {
    const v = this.view.getFloat64(this.pos, true);
    this.pos += 8;
    return v;
  }

  bytes(): Uint8Array {
    const n = this.u32();
    if (this.pos + n > this.buf.length) throw new Error("row codec: unexpected end of input");
    const out = this.buf.slice(this.pos, this.pos + n);
    this.pos += n;
    return out;
  }

  /** Past a string, without decoding it. */
  skipStr(): void {
    const n = this.u32();
    if (this.pos + n > this.buf.length) throw new Error("row codec: unexpected end of input");
    this.pos += n;
  }

  str(): string {
    const n = this.u32();
    const end = this.pos + n;
    if (end > this.buf.length) throw new Error("row codec: unexpected end of input");
    // Short ASCII strings (ids, field names, index values) decode faster by hand.
    if (n <= 32) {
      let s = "";
      let i = this.pos;
      for (; i < end; i++) {
        const c = this.buf[i]!;
        if (c >= 0x80) break;
        s += String.fromCharCode(c);
      }
      if (i === end) {
        this.pos = end;
        return s;
      }
    }
    const s = decoder.decode(this.buf.subarray(this.pos, end));
    this.pos = end;
    return s;
  }
}

function writeValue(w: Writer, v: ScalarValue): void {
  if (v === null || v === undefined) w.u8(NULL);
  else if (typeof v === "boolean") {
    w.u8(BOOL);
    w.u8(v ? 1 : 0);
  } else if (typeof v === "number") {
    // Like the JSON form: integers beyond 2^53 lose precision as F64 does.
    if (Number.isSafeInteger(v)) {
      w.u8(I64);
      w.i64(v);
    } else {
      w.u8(F64);
      w.f64(v);
    }
  } else if (typeof v === "string") {
    w.u8(STRING);
    w.str(v);
  } else if (v instanceof Uint8Array) {
    w.u8(BYTES);
    w.bytes(v);
  } else {
    w.u8(JSON_TEXT);
    w.str(JSON.stringify(v));
  }
}

function readValue(r: Reader): ScalarValue {
  const tag = r.u8();
  switch (tag) {
    case NULL:
      return null;
    case BOOL:
      return r.u8() !== 0;
    case I64:
      return r.i64();
    case F64:
      return r.f64();
    case STRING:
      return r.str();
    case BYTES:
      return r.bytes();
    case JSON_TEXT:
      return JSON.parse(r.str()) as Record<string, unknown>;
    default:
      throw new Error(`row codec: invalid Value tag ${tag}`);
  }
}

function writeRowKey(w: Writer, key: RowKey): void {
  w.str(key.model);
  w.str(key.id);
}

/** Order of UTF-8 bytes (= code points), Rust's `String` order; JS `<` compares UTF-16 units. */
function compareUtf8(a: string, b: string): number {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const x = a.charCodeAt(i);
    const y = b.charCodeAt(i);
    if (x === y) continue;
    // A surrogate (a code point above U+FFFF) sorts after every other unit in UTF-8.
    const sx = x >= 0xd800 && x <= 0xdfff;
    const sy = y >= 0xd800 && y <= 0xdfff;
    if (sx !== sy) return sx ? 1 : -1;
    return x - y;
  }
  return a.length - b.length;
}

/** `xs` in UTF-8 byte order (a copy only when out of order). */
function inByteOrder(xs: string[]): string[] {
  for (let i = 1; i < xs.length; i++) {
    if (compareUtf8(xs[i - 1]!, xs[i]!) > 0) return [...xs].sort(compareUtf8);
  }
  return xs;
}

function writeRow(w: Writer, row: RowState): void {
  w.u64(row.updatedSeq);
  // Flags: bit 0 a tombstone sequence follows, bit 1 incomplete, bit 2 a partition name follows
  // (Rust `RowState::encode`).
  const hasDeleted = row.deletedAt !== null && row.deletedAt !== undefined;
  const hasPartition = row.partition !== undefined;
  const fences = inByteOrder(Object.keys(row.fieldStreamFence ?? {}));
  w.u8((hasDeleted ? 1 : 0) | (row.incomplete ? 2 : 0) | (hasPartition ? 4 : 0) | (fences.length ? 8 : 0));
  if (hasDeleted) w.u64(row.deletedAt!);
  if (hasPartition) w.str(row.partition!);
  w.u64(row.recreatedSeq ?? 0);
  w.u64(row.syncGroupsSeq ?? 0);
  // Sync groups and fields in UTF-8 byte order, as Rust's sorted maps write them: equal rows
  // encode to equal bytes (a JS object cannot keep that order itself: it lists integer-like
  // keys such as "0" first). Any order decodes.
  const groups = inByteOrder(row.syncGroups);
  w.u32(groups.length);
  for (const g of groups) w.str(g);
  const names = inByteOrder(Object.keys(row.fields));
  w.u32(names.length);
  for (const name of names) {
    const entry = row.fields[name]!;
    w.str(name);
    w.u64(entry.seq);
    if (entry.kind === "scalar") {
      w.u8(0);
      writeValue(w, entry.value);
    } else {
      w.u8(1);
      const c = entry.value;
      w.u64(c.checkpointCoveredSeq ?? 0);
      w.bytes(c.checkpoint);
      w.u32(c.updates.length);
      for (const u of c.updates) {
        w.u64(u.seq);
        w.bytes(u.bytes);
      }
    }
  }
  if (fences.length) {
    w.u32(fences.length);
    for (const field of fences) {
      const fence = row.fieldStreamFence![field]!;
      w.str(field);
      w.u64(fence.streamId);
      w.u8(fence.state === "closed" ? 1 : 0);
    }
  }
}

function readRow(r: Reader): RowState {
  const updatedSeq = r.u64();
  const flags = r.u8();
  if (flags > 15) throw new Error(`row codec: invalid RowState flags ${flags}`);
  const deletedAt = flags & 1 ? r.u64() : null;
  const partition = flags & 4 ? r.str() : undefined;
  const recreatedSeq = r.u64();
  const syncGroupsSeq = r.u64();
  const nGroups = r.u32();
  const syncGroups: string[] = new Array(nGroups);
  for (let i = 0; i < nGroups; i++) syncGroups[i] = r.str();
  const nFields = r.u32();
  const fields: Record<string, FieldEntry> = {};
  for (let i = 0; i < nFields; i++) {
    const name = r.str();
    const seq = r.u64();
    const kind = r.u8();
    if (kind === 0) {
      fields[name] = { seq, kind: "scalar", value: readValue(r) };
    } else if (kind === 1) {
      const checkpointCoveredSeq = r.u64();
      const checkpoint = r.bytes();
      const n = r.u32();
      const updates: CrdtFieldState["updates"] = [];
      for (let j = 0; j < n; j++) updates.push({ seq: r.u64(), bytes: r.bytes() });
      fields[name] = { seq, kind: "crdt", value: { checkpoint, checkpointCoveredSeq, updates } };
    } else {
      throw new Error(`row codec: invalid FieldValue tag ${kind}`);
    }
  }
  const row: RowState = { fields, deletedAt, recreatedSeq, syncGroupsSeq, syncGroups, updatedSeq };
  if (flags & 2) row.incomplete = true;
  if (partition !== undefined) row.partition = partition;
  if (flags & 8) {
    const n = r.u32();
    row.fieldStreamFence = Object.create(null);
    for (let i = 0; i < n; i++) {
      const field = r.str();
      const streamId = r.u64();
      const state = r.u8();
      if (state > 1) throw new Error("invalid stream fence");
      row.fieldStreamFence![field] = { streamId, state: state ? "closed" : "open" };
    }
  }
  return row;
}

/** Rows frame of `rows` (input of `hydrateRows`). */
export function encodeRows(rows: ReadonlyArray<{ key: RowKey; row: RowState }>): Uint8Array {
  const w = new Writer(64 + rows.length * 512);
  w.u32(rows.length);
  for (const { key, row } of rows) {
    writeRowKey(w, key);
    writeRow(w, row);
  }
  return w.finish();
}

export function decodeRows(bytes: Uint8Array): Array<{ key: RowKey; row: RowState }> {
  const r = new Reader(bytes);
  const n = r.u32();
  const out: Array<{ key: RowKey; row: RowState }> = new Array(n);
  for (let i = 0; i < n; i++) {
    const model = r.str();
    const id = r.str();
    out[i] = { key: { model, id }, row: readRow(r) };
  }
  return out;
}

export function encodeRow(row: RowState): Uint8Array {
  const w = new Writer(512);
  writeRow(w, row);
  return w.finish();
}

export function decodeRow(bytes: Uint8Array): RowState {
  return readRow(new Reader(bytes));
}

/** Split a query frame into its JSON result (hits without rows) and each hit's row. */
export function decodeQueryFrame<T>(bytes: Uint8Array): { result: T; rows: Array<RowState | undefined> } {
  const r = new Reader(bytes);
  const n = r.u32();
  const result = JSON.parse(decoder.decode(bytes.subarray(r.pos, r.pos + n))) as T;
  r.pos += n;
  const hits = r.u32();
  const rows: Array<RowState | undefined> = new Array(hits);
  for (let i = 0; i < hits; i++) rows[i] = r.u8() === 1 ? readRow(r) : undefined;
  return { result, rows };
}

/**
 * An update frame of the engine host (RFC 0004 sections 6.2 and 7,
 * Rust `syncbase_core::live::encode_update`): a `u32` length and the JSON
 * header, then a `u32` row count `n`, `n` `u32` offsets into the row data
 * that follows, and the rows (`RowKey`, `RowState`), grouped by view as
 * `header.rowViews` lists them. `rowAt(i)` decodes one row alone, so a
 * tab can keep the buffer and decode rows when they are first read.
 */
export function decodeUpdateFrame<H>(bytes: Uint8Array): {
  header: H;
  rowCount: number;
  keyAt(i: number): RowKey;
  rowAt(i: number): { key: RowKey; row: RowState };
  /** Whether row `i` is deleted (`isRowDeleted`), from its first fields: the row is not decoded. */
  deletedAt(i: number): boolean;
} {
  const r = new Reader(bytes);
  const n = r.u32();
  const header = JSON.parse(decoder.decode(bytes.subarray(r.pos, r.pos + n))) as H;
  r.pos += n;
  const count = r.u32();
  const table = r.pos;
  const data = table + count * 4;
  const view = r.view;
  // One reader for every row: each read below runs to its end before the next starts, and a
  // reader (with its `DataView`) per row was most of a large update's cost in the tab.
  const rr = new Reader(bytes, view);
  const at = (i: number): Reader => {
    if (i < 0 || i >= count) throw new RangeError(`row ${i} of ${count}`);
    rr.pos = data + view.getUint32(table + i * 4, true);
    return rr;
  };
  return {
    header,
    rowCount: count,
    keyAt(i) {
      const rr = at(i);
      return { model: rr.str(), id: rr.str() };
    },
    rowAt(i) {
      const rr = at(i);
      const model = rr.str();
      const id = rr.str();
      return { key: { model, id }, row: readRow(rr) };
    },
    deletedAt(i) {
      const rr = at(i);
      rr.skipStr();
      rr.skipStr();
      rr.u64();
      const flags = rr.u8();
      if (flags & 2) return true;
      const deletedAt = flags & 1 ? rr.u64() : null;
      if (flags & 4) rr.skipStr();
      return deletedAt !== null && deletedAt >= rr.u64();
    },
  };
}
