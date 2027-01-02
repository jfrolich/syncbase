/**
 * Compact zero-dependency binary wire codec (`SBW1`) for Syncbase WebSocket
 * frames, HTTP sync endpoints, and OPFS/IndexedDB snapshots.
 *
 * Encodes `Uint8Array` (Yjs CRDT deltas, awareness payloads, segments) as raw
 * length-prefixed bytes instead of JSON integer arrays (`[1,2,3,...]`), cutting
 * binary payload overhead by ~3–4x with zero external dependencies.
 */

export const SYNCBASE_BINARY_MIME = "application/x-syncbase-bin";

/**
 * What a client accepts that reads lists without a length (`TAG_LIST`), which a server needs to
 * stream one. Older clients refuse that tag, so a server sends it only to those that ask for this.
 */
export const SYNCBASE_BINARY_STREAM_ACCEPT = `${SYNCBASE_BINARY_MIME};stream=1`;

const MAGIC_0 = 0x53; // 'S'
const MAGIC_1 = 0x42; // 'B'
const MAGIC_2 = 0x57; // 'W'
const MAGIC_3 = 0x01; // v1

const TAG_NULL = 0x00;
const TAG_UNDEFINED = 0x01;
const TAG_FALSE = 0x02;
const TAG_TRUE = 0x03;
const TAG_INT32 = 0x04;
const TAG_FLOAT64 = 0x05;
const TAG_STRING = 0x06;
const TAG_BYTES = 0x07;
const TAG_ARRAY = 0x08;
const TAG_OBJECT = 0x09;
/** A list whose length was not known when it began: values up to a `TAG_END`. */
const TAG_LIST = 0x0a;
const TAG_END = 0x0b;

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

class ByteWriter {
  private _buf: Uint8Array;
  private _len = 0;

  constructor(initialCapacity = 256) {
    this._buf = new Uint8Array(initialCapacity);
  }

  private ensure(extra: number): void {
    const needed = this._len + extra;
    if (needed <= this._buf.length) return;
    let next = this._buf.length * 2;
    while (next < needed) next *= 2;
    const grown = new Uint8Array(next);
    grown.set(this._buf.subarray(0, this._len));
    this._buf = grown;
  }

  u8(b: number): void {
    this.ensure(1);
    this._buf[this._len++] = b & 0xff;
  }

  varint(n: number): void {
    let v = n >>> 0;
    this.ensure(5);
    while (v >= 0x80) {
      this._buf[this._len++] = (v & 0x7f) | 0x80;
      v >>>= 7;
    }
    this._buf[this._len++] = v;
  }

  i32(n: number): void {
    this.ensure(4);
    const dv = new DataView(this._buf.buffer, this._buf.byteOffset + this._len, 4);
    dv.setInt32(0, n, true);
    this._len += 4;
  }

  f64(n: number): void {
    this.ensure(8);
    const dv = new DataView(this._buf.buffer, this._buf.byteOffset + this._len, 8);
    dv.setFloat64(0, n, true);
    this._len += 8;
  }

  bytes(b: Uint8Array): void {
    this.ensure(b.length);
    this._buf.set(b, this._len);
    this._len += b.length;
  }

  str(s: string): void {
    const encoded = textEncoder.encode(s);
    this.varint(encoded.length);
    this.bytes(encoded);
  }

  finish(): Uint8Array<ArrayBuffer> {
    const out = new ArrayBuffer(this._len);
    const view = new Uint8Array(out);
    view.set(this._buf.subarray(0, this._len));
    return view;
  }
}

function writeValue(w: ByteWriter, val: unknown): void {
  if (val === null) {
    w.u8(TAG_NULL);
    return;
  }
  if (val === undefined) {
    w.u8(TAG_UNDEFINED);
    return;
  }
  if (typeof val === "boolean") {
    w.u8(val ? TAG_TRUE : TAG_FALSE);
    return;
  }
  if (typeof val === "number") {
    if (Number.isInteger(val) && val >= -2147483648 && val <= 2147483647) {
      w.u8(TAG_INT32);
      w.i32(val);
    } else {
      w.u8(TAG_FLOAT64);
      w.f64(val);
    }
    return;
  }
  if (typeof val === "string") {
    w.u8(TAG_STRING);
    w.str(val);
    return;
  }
  if (val instanceof Uint8Array) {
    w.u8(TAG_BYTES);
    w.varint(val.length);
    w.bytes(val);
    return;
  }
  if (ArrayBuffer.isView(val)) {
    const u8 = new Uint8Array(val.buffer, val.byteOffset, val.byteLength);
    w.u8(TAG_BYTES);
    w.varint(u8.length);
    w.bytes(u8);
    return;
  }
  if (Array.isArray(val)) {
    w.u8(TAG_ARRAY);
    w.varint(val.length);
    for (let i = 0; i < val.length; i++) {
      writeValue(w, val[i]);
    }
    return;
  }
  if (typeof val === "object") {
    const entries = Object.entries(val as Record<string, unknown>).filter(
      ([, v]) => v !== undefined,
    );
    w.u8(TAG_OBJECT);
    w.varint(entries.length);
    for (const [k, v] of entries) {
      w.str(k);
      writeValue(w, v);
    }
    return;
  }
  w.u8(TAG_NULL);
}

const MAX_WIRE_DEPTH = 512;

class ByteReader {
  private _pos = 0;
  private readonly _dv: DataView;

  constructor(private readonly _buf: Uint8Array) {
    this._dv = new DataView(_buf.buffer, _buf.byteOffset, _buf.byteLength);
  }

  remaining(): number {
    return this._buf.length - this._pos;
  }

  u8(): number {
    if (this._pos >= this._buf.length) throw new Error("Unexpected EOF in SBW1");
    return this._buf[this._pos++]!;
  }

  /** Whether the list is over here. Takes its end if so. */
  ends(): boolean {
    if (this._buf[this._pos] !== TAG_END) return false;
    this._pos++;
    return true;
  }

  varint(): number {
    let result = 0;
    let shift = 0;
    while (true) {
      const b = this.u8();
      result |= (b & 0x7f) << shift;
      if ((b & 0x80) === 0) return result >>> 0;
      shift += 7;
      if (shift > 35) throw new Error("Varint overflow in SBW1");
    }
  }

  i32(): number {
    if (this._pos + 4 > this._buf.length) throw new Error("Unexpected EOF in SBW1 int32");
    const v = this._dv.getInt32(this._pos, true);
    this._pos += 4;
    return v;
  }

  f64(): number {
    if (this._pos + 8 > this._buf.length) throw new Error("Unexpected EOF in SBW1 float64");
    const v = this._dv.getFloat64(this._pos, true);
    this._pos += 8;
    return v;
  }

  bytes(len: number): Uint8Array {
    if (len > this.remaining()) throw new Error("Unexpected EOF in SBW1 bytes");
    const out = this._buf.slice(this._pos, this._pos + len);
    this._pos += len;
    return out;
  }

  str(): string {
    const len = this.varint();
    if (len > this.remaining()) throw new Error("Unexpected EOF in SBW1 string");
    const out = textDecoder.decode(this._buf.subarray(this._pos, this._pos + len));
    this._pos += len;
    return out;
  }
}

function readValue(r: ByteReader, depth: number): unknown {
  if (depth > MAX_WIRE_DEPTH) {
    throw new Error("SBW1 nesting too deep");
  }
  const tag = r.u8();
  switch (tag) {
    case TAG_NULL:
      return null;
    case TAG_UNDEFINED:
      return undefined;
    case TAG_FALSE:
      return false;
    case TAG_TRUE:
      return true;
    case TAG_INT32:
      return r.i32();
    case TAG_FLOAT64:
      return r.f64();
    case TAG_STRING:
      return r.str();
    case TAG_BYTES: {
      const len = r.varint();
      return r.bytes(len);
    }
    case TAG_ARRAY: {
      const len = r.varint();
      // Each array item requires at least 1 tag byte.
      if (len > r.remaining()) throw new Error("Unexpected EOF in SBW1 array");
      const arr: unknown[] = [];
      for (let i = 0; i < len; i++) arr.push(readValue(r, depth + 1));
      return arr;
    }
    case TAG_LIST: {
      const arr: unknown[] = [];
      while (!r.ends()) arr.push(readValue(r, depth + 1));
      return arr;
    }
    case TAG_OBJECT: {
      const len = r.varint();
      // Each object entry requires at least 1 byte for key length + 1 tag byte for value.
      if (len * 2 > r.remaining()) throw new Error("Unexpected EOF in SBW1 object");
      const obj: Record<string, unknown> = {};
      for (let i = 0; i < len; i++) {
        const k = r.str();
        const v = readValue(r, depth + 1);
        if (k === "__proto__") {
          Object.defineProperty(obj, k, {
            value: v,
            enumerable: true,
            writable: true,
            configurable: true,
          });
        } else {
          obj[k] = v;
        }
      }
      return obj;
    }
    default:
      throw new Error(`Unknown SBW1 tag: 0x${tag.toString(16)}`);
  }
}

export function isSyncbaseBinary(bytes: Uint8Array): boolean {
  return (
    bytes.length >= 4 &&
    bytes[0] === MAGIC_0 &&
    bytes[1] === MAGIC_1 &&
    bytes[2] === MAGIC_2 &&
    bytes[3] === MAGIC_3
  );
}

export function encodeWire(value: unknown): Uint8Array<ArrayBuffer> {
  const w = new ByteWriter();
  w.u8(MAGIC_0);
  w.u8(MAGIC_1);
  w.u8(MAGIC_2);
  w.u8(MAGIC_3);
  writeValue(w, value);
  return w.finish();
}

/**
 * `encodeWire({ ...head, [name]: items })` in parts, for items that are not in memory at once:
 * `start`, then `items` of every batch, then `end`. `decodeWire` reads the whole.
 */
export const wireStream = {
  start(head: Record<string, unknown>, name: string): Uint8Array<ArrayBuffer> {
    const entries = Object.entries(head).filter(([, v]) => v !== undefined);
    const w = new ByteWriter();
    for (const b of [MAGIC_0, MAGIC_1, MAGIC_2, MAGIC_3, TAG_OBJECT]) w.u8(b);
    w.varint(entries.length + 1);
    for (const [k, v] of entries) {
      w.str(k);
      writeValue(w, v);
    }
    w.str(name);
    w.u8(TAG_LIST);
    return w.finish();
  },
  items(items: readonly unknown[]): Uint8Array<ArrayBuffer> {
    const w = new ByteWriter();
    for (const item of items) writeValue(w, item);
    return w.finish();
  },
  end: (): Uint8Array<ArrayBuffer> => new Uint8Array([TAG_END]),
};

export function decodeWire<T = unknown>(bytes: Uint8Array): T {
  if (!isSyncbaseBinary(bytes)) {
    throw new Error("Invalid SBW1 binary frame magic");
  }
  const r = new ByteReader(bytes.subarray(4));
  return readValue(r, 0) as T;
}
