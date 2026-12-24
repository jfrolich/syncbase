/* @ts-self-types="./binding.d.ts" */

// The JS half of `blood/wasm`: the classes and functions wasm-bindgen generates for Rust's
// engine (`packages/wasm/pkg/syncbase_wasm.js`), over the Blood module. A caller cannot tell
// them apart: names, arguments, answers, `free()` and thrown errors are the same.
//
// Every call is `sb_call(root, op, id, args)`: the number of the export, the number of the
// object, and the arguments packed little-endian. The module hands its answers to `js_put*`
// while it works. It also calls back for what lives in JS: the stored objects of each engine
// (a WebAssembly memory never shrinks), the app's commands, and the time. Those calls may
// come back into the module, so nothing here is kept in a variable of the module across one
// unless `call` saves it. No exception may cross the module: it would leave its state halfway.

let wasm, root, wasmModule;

// Memory. A view goes stale when the memory grows, so every use asks for it again.

let bytesView = new Uint8Array(0);
function memory() {
  if (bytesView.buffer !== wasm.memory.buffer) bytesView = new Uint8Array(wasm.memory.buffer);
  return bytesView;
}
const part = (ptr, len) => memory().subarray(ptr >>> 0, (ptr >>> 0) + (len >>> 0));

const encoder = new TextEncoder();
let decoder = new TextDecoder("utf-8", { ignoreBOM: true });
let decoded = 0;
function text(ptr, len) {
  // Safari stops decoding after 2 GiB with one decoder.
  decoded += len >>> 0;
  if (decoded >= 2146435072) {
    decoder = new TextDecoder("utf-8", { ignoreBOM: true });
    decoded = len >>> 0;
  }
  return decoder.decode(part(ptr, len));
}

// Arguments, packed here first. Large ones stay where they are until the copy into the module.

const LARGE = 4096;
const packed = {
  buf: new Uint8Array(65536),
  view: undefined,
  at: 0,
  /** Large arguments and where they go. */
  large: [],
  largeBytes: 0,
  start() {
    this.at = 0;
    if (this.largeBytes !== 0) this.large.length = this.largeBytes = 0;
    return this;
  },
  room(n) {
    if (this.at + n > this.buf.length) {
      const old = this.buf;
      this.buf = new Uint8Array(2 * (this.at + n));
      this.buf.set(old);
      this.view = undefined;
    }
    this.view ??= new DataView(this.buf.buffer);
  },
  byte(x) {
    this.room(1);
    this.buf[this.at++] = x;
    return this;
  },
  /** As WebAssembly takes a number for an `i32` that is read as a `bool`. */
  flag(x) {
    return this.byte((x | 0) !== 0 ? 1 : 0);
  },
  u32(x) {
    this.room(4);
    this.view.setUint32(this.at, x >>> 0, true);
    this.at += 4;
    return this;
  },
  u64(x) {
    this.room(8);
    this.view.setBigInt64(this.at, BigInt.asIntN(64, x), true);
    this.at += 8;
    return this;
  },
  f64(x) {
    this.room(8);
    this.view.setFloat64(this.at, +x, true);
    this.at += 8;
    return this;
  },
  bytes(arg) {
    const len = arg.length;
    this.u32(len);
    if (len > LARGE) {
      this.large.push(this.at, arg);
      this.largeBytes += len;
      return this;
    }
    this.room(len);
    this.buf.set(arg, this.at);
    this.at += len;
    return this;
  },
  str(arg) {
    const len = arg.length;
    if (typeof arg !== "string") throw new TypeError("expected a string argument");
    if (len > LARGE) return this.bytes(encoder.encode(arg));
    this.room(4 + 3 * len);
    const { written } = encoder.encodeInto(arg, this.buf.subarray(this.at + 4));
    this.view.setUint32(this.at, written, true);
    this.at += 4 + written;
    return this;
  },
  /** `undefined` and `null` are no value; `kind` writes another. */
  opt(x, kind) {
    return x === undefined || x === null ? this.byte(0) : this.byte(1)[kind](x);
  },
};

/** Copy the packed arguments to `ptr`. */
function unload(ptr) {
  const to = memory();
  let from = 0;
  for (let i = 0; i < packed.large.length; i += 2) {
    to.set(packed.buf.subarray(from, packed.large[i]), ptr);
    ptr += packed.large[i] - from;
    from = packed.large[i];
    to.set(packed.large[i + 1], ptr);
    ptr += packed.large[i + 1].length;
  }
  to.set(packed.buf.subarray(from, packed.at), ptr);
  packed.start();
}

// Calls.

/** What the running call has: its answers, blobs, the text to throw, and why the last command
 *  and the last object failed. */
let now = { out: [], blobs: undefined, thrown: undefined, whyCommand: undefined, whyObject: undefined, taken: undefined };
/** Room in the module for the arguments of a call that is not inside another. */
let scratch = 0;
const SCRATCH = 65536;
let depth = 0;

/** Run `op` on object `id` with the packed arguments; answers all parts of its answer. */
function call(op, id, blobs) {
  const outer = now;
  const mine = (now = { out: [], blobs, thrown: undefined, whyCommand: undefined, whyObject: undefined, taken: undefined });
  const size = packed.at + packed.largeBytes;
  const own = depth > 0 || size > SCRATCH;
  const ptr = own ? wasm.blood_alloc(size + 1, 16) >>> 0 : scratch;
  if (ptr === 0) {
    now = outer;
    throw new RangeError("out of memory");
  }
  unload(ptr);
  depth += 1;
  try {
    const ok = wasm.sb_call(root, op, id, ptr, size);
    if (own) wasm.blood_free(ptr, size + 1);
    if (ok === 0) throw mine.thrown;
    return mine.out;
  } finally {
    depth -= 1;
    now = outer;
  }
}
/** The call's only answer. */
const run = (op, blobs) => call(op, 0, blobs)[0];

// Objects.

/** What is left to free of an object that JS collected or freed. */
const finalizer = typeof FinalizationRegistry === "undefined" ? { register() {}, unregister() {} } : new FinalizationRegistry((held) => release(held));

function release(held) {
  packed.start();
  call(held.freeOp, held.id);
  if (held.commands) for (const h of held.commands.values()) handlers.delete(h);
  if (held.store !== undefined) stores.delete(held.store);
}

/** An object of the module. `__wbg_ptr` is 0 once it is freed. */
class Handle {
  /** @param {number} freeOp @param {number} id */
  __hold(freeOp, id, more) {
    this.__wbg_ptr = id + 1;
    this.__busy = false;
    this.__held = more === undefined ? { freeOp, id } : { freeOp, id, store: more, commands: undefined };
    finalizer.register(this, this.__held, this);
  }
  /** Its number, for a call that works with it. */
  __id() {
    if (this.__wbg_ptr === 0) throw new Error("null pointer passed to rust");
    if (this.__busy) throw new Error("recursive use of an object detected which would lead to unsafe aliasing in rust");
    return this.__wbg_ptr - 1;
  }
  /** All parts of the answer of a call on this object. A trap leaves it unusable, as in Rust. */
  __parts(op, blobs) {
    const id = this.__id();
    this.__busy = true;
    let out;
    try {
      out = call(op, id, blobs);
    } catch (e) {
      if (typeof e === "string") this.__busy = false;
      throw e;
    }
    this.__busy = false;
    return out;
  }
  __run(op) {
    return this.__parts(op, undefined)[0];
  }
  free() {
    const ptr = this.__wbg_ptr;
    this.__wbg_ptr = 0;
    finalizer.unregister(this);
    if (ptr === 0) throw new Error("null pointer passed to rust");
    if (this.__busy) throw new Error("attempted to take ownership of Rust value while it was borrowed");
    release(this.__held);
  }
}
if (Symbol.dispose) Handle.prototype[Symbol.dispose] = Handle.prototype.free;

function assertClass(instance, klass) {
  if (!(instance instanceof klass)) throw new Error(`expected instance of ${klass.name}`);
}

/** The objects of each engine that has any, by its number. */
const stores = new Map();
const noObjects = new Map();
const objectsOf = (store) => stores.get(store) ?? noObjects;
function putObject(store, key, data) {
  const objects = stores.get(store);
  if (objects === undefined) stores.set(store, new Map([[key, data]]));
  else objects.set(key, data);
}
let nextStore = 0;
function newStore() {
  return (nextStore = (nextStore + 1) >>> 0);
}

/** The commands of all engines. */
const handlers = new Map();
let nextHandler = 0;

/** Text of a value a command threw, as wasm-bindgen formats it. */
function debugString(val) {
  switch (typeof val) {
    case "string":
      return JSON.stringify(val);
    case "bigint":
      return `${val}n`;
    case "symbol":
      return val.description !== undefined ? `Symbol(${val.description})` : "Symbol";
    case "function":
      return typeof val.name === "string" && val.name !== "" ? `Function(${val.name})` : "Function";
    case "object": {
      if (val === null) return "null";
      if (Array.isArray(val)) return `[${Array.from(val, debugString).join(", ")}]`;
      if (val instanceof Error) return `${val.name}: ${val.message}\n${val.stack}`;
      const name = /\[object ([^\]]+)\]/.exec(Object.prototype.toString.call(val))?.[1];
      if (name !== "Object") return name ?? Object.prototype.toString.call(val);
      try {
        return `Object(${JSON.stringify(val)})`;
      } catch {
        return "Object";
      }
    }
    default:
      return `${val}`;
  }
}

const commandFailed = (model, id, what) => {
  now.whyCommand = encoder.encode(`validation error: command on ${model}/${id}: ${what}`);
};
const objectFailed = (what, answer) => {
  now.whyObject = encoder.encode(what);
  return answer;
};

/** What the module imports; `blood/wasm/host.blood` says what each does. */
const env = {
  js_put(kind, ptr, len) {
    if (kind === 1) now.out.push(part(ptr, len).slice());
    else if (kind === 2) now.thrown = text(ptr, len);
    else now.out.push(text(ptr, len));
  },
  js_put_number(kind, n) {
    now.out.push(kind === 0 ? n : kind === 1 ? n !== 0 : undefined);
  },
  js_put_u64(n) {
    now.out.push(BigInt.asUintN(64, n));
  },
  js_blob_len(i) {
    const blob = now.blobs?.[i >>> 0];
    return blob instanceof Uint8Array ? BigInt(blob.length) : -1n;
  },
  js_blob_read(i, ptr, len) {
    part(ptr, len).set(now.blobs[i >>> 0]);
  },
  js_object(op, store, keyPtr, keyLen, offset, len, dataPtr, dataLen, outPtr, outLen) {
    const objects = objectsOf(store >>> 0);
    if (op === 4 && objects.size === 0) {
      now.taken = new Uint8Array(0);
      return 0n;
    }
    const key = text(keyPtr, keyLen);
    if (op === 0) {
      putObject(store >>> 0, key, part(dataPtr, dataLen).slice());
      return 0n;
    }
    if (op === 3) {
      objects.delete(key);
      return 0n;
    }
    if (op === 4) {
      packed.start();
      for (const k of objects.keys()) if (k.startsWith(key)) packed.str(k);
      now.taken = packed.buf.slice(0, packed.at);
      return BigInt(now.taken.length);
    }
    const data = objects.get(key);
    if (data === undefined) return objectFailed(`object not found: ${key}`, -1n);
    if (op === 2) return BigInt(data.length);
    const start = BigInt.asUintN(64, offset);
    const end = start + BigInt.asUintN(64, len);
    if (end > BigInt(data.length)) return objectFailed(`corrupt segment: range ${start}..${end} out of bounds for '${key}' (len ${data.length})`, -2n);
    part(outPtr, outLen).set(data.subarray(Number(start), Number(end)));
    return end - start;
  },
  js_command(handler, modelPtr, modelLen, idPtr, idLen, hasRow, rowPtr, rowLen, payloadPtr, payloadLen) {
    const model = text(modelPtr, modelLen);
    const id = text(idPtr, idLen);
    const row = hasRow ? part(rowPtr, rowLen).slice() : undefined;
    const command = handlers.get(handler >>> 0);
    try {
      const ops = command.apply(null, [model, id, row, text(payloadPtr, payloadLen)]);
      if (typeof ops === "string") {
        now.taken = encoder.encode(ops);
        return BigInt(now.taken.length);
      }
      commandFailed(model, id, "apply returned no JSON");
    } catch (e) {
      commandFailed(model, id, typeof e === "string" ? e : `JsValue(${debugString(e)})`);
    }
    return -1n;
  },
  js_take(which, ptr, len) {
    part(ptr, len).set(now.taken);
    now.taken = undefined;
  },
  js_why(kind) {
    const why = kind === 0 ? now.whyCommand : now.whyObject;
    if (why === undefined) return -1n;
    now.taken = why;
    return BigInt(why.length);
  },
  js_command_failed(modelPtr, modelLen, idPtr, idLen, whatPtr, whatLen) {
    commandFailed(text(modelPtr, modelLen), text(idPtr, idLen), text(whatPtr, whatLen));
  },
  js_now: () => (globalThis.performance?.now ? performance.now() : Date.now()),
};

// The exports, in the order of the generated file.

export class WasmEngine extends Handle {
  abandonJob() {
    packed.start();
    this.__run(124);
  }
  aggregateInOverlayJson(overlay, spec_json, filter_json) {
    packed.start().byte(1).str(overlay).str(spec_json).opt(filter_json, "str");
    return this.__run(162);
  }
  aggregateJson(spec_json, filter_json) {
    packed.start().byte(0).str(spec_json).opt(filter_json, "str");
    return this.__run(162);
  }
  applyLocal(client_event_id, op_json) {
    packed.start().str(client_event_id).str(op_json);
    return this.__run(109);
  }
  applyLocalToOverlay(name, client_event_id, op_json) {
    packed.start().str(name).str(client_event_id).str(op_json);
    return this.__run(140);
  }
  applyServerBatch(batch_json) {
    packed.start().str(batch_json);
    return this.__run(110);
  }
  beginHydrate(rows, head_seq) {
    packed.start().opt(head_seq, "u64").bytes(rows);
    this.__run(113);
  }
  beginServerBatch(batch_json) {
    packed.start().str(batch_json);
    this.__run(112);
  }
  checkpointMemtable() {
    packed.start();
    this.__run(120);
  }
  commitAuthoritative(client_event_id, op_json) {
    packed.start().opt(client_event_id, "str").str(op_json);
    return this.__run(118);
  }
  compactAll(tombstone_watermark) {
    packed.start().u64(tombstone_watermark);
    return this.__run(131);
  }
  countIndex(model, index_name, key_value, filter_json) {
    packed.start().byte(0).str(model).str(index_name).str(key_value).opt(filter_json, "str");
    return this.__run(156);
  }
  countQueryInOverlayJson(overlay, spec_json, filter_json) {
    packed.start().byte(1).str(overlay).str(spec_json).opt(filter_json, "str");
    return this.__run(161);
  }
  countQueryJson(spec_json, filter_json) {
    packed.start().byte(0).str(spec_json).opt(filter_json, "str");
    return this.__run(161);
  }
  createOverlay(name, from_optimistic) {
    packed.start().str(name).flag(from_optimistic);
    this.__run(137);
  }
  discardOverlay(name) {
    packed.start().str(name);
    return this.__run(139);
  }
  dueJob() {
    packed.start();
    return this.__run(126);
  }
  evictRows(keys_json) {
    packed.start().str(keys_json);
    return this.__run(133);
  }
  explainInOverlayJson(overlay, spec_json, filter_json, analyze) {
    packed.start().byte(1).str(overlay).str(spec_json).opt(filter_json, "str").flag(analyze);
    return this.__run(163);
  }
  explainJson(spec_json, filter_json, analyze) {
    packed.start().byte(0).str(spec_json).opt(filter_json, "str").flag(analyze);
    return this.__run(163);
  }
  exportConfirmedRows(include_tombstones) {
    packed.start().byte(include_tombstones ? 1 : 0);
    return this.__run(146);
  }
  exportObject(key) {
    packed.start().str(key);
    this.__id();
    const data = objectsOf(this.__held.store).get(key);
    if (data === undefined) throw `object not found: ${key}`;
    return data.slice();
  }
  exportSegment(segment_id) {
    return this.exportObject(segment_id);
  }
  flushL0() {
    packed.start();
    return this.__run(119);
  }
  get(model, id) {
    packed.start().byte(0).str(model).str(id);
    return this.__run(150);
  }
  getConfirmed(model, id) {
    packed.start().str(model).str(id);
    return this.__run(144);
  }
  getInOverlay(name, model, id) {
    packed.start().byte(1).str(name).str(model).str(id);
    return this.__run(150);
  }
  getRawConfirmed(model, id) {
    packed.start().str(model).str(id);
    return this.__run(145);
  }
  headSeq() {
    packed.start();
    return this.__run(102);
  }
  hydrateRows(rows, head_seq) {
    packed.start().opt(head_seq, "u64").bytes(rows);
    return this.__run(116);
  }
  importSegment(segment_id, level, bytes) {
    packed.start().str(segment_id).byte(level).bytes(bytes);
    return this.__run(130);
  }
  ingestStep(budget_ms, max_slice) {
    packed.start().f64(budget_ms).u32(max_slice);
    return this.__run(114);
  }
  isPartialLoaded(model, index_name, key_value) {
    packed.start().str(model).str(index_name).str(key_value);
    return this.__run(143);
  }
  jobKind() {
    packed.start();
    return this.__run(125);
  }
  listOverlays() {
    packed.start();
    return this.__run(138);
  }
  liveConnect(tab) {
    packed.start().u32(tab);
    this.__run(170);
  }
  liveDisconnect(tab) {
    packed.start().u32(tab);
    this.__run(171);
  }
  liveGoLocal(tab, sub_id) {
    packed.start().u32(tab).u32(sub_id);
    this.__run(178);
  }
  liveHasUpdate(tab) {
    packed.start().u32(tab);
    return this.__run(183);
  }
  liveHeldRows(tab) {
    packed.start().u32(tab);
    return this.__run(184);
  }
  liveHoldRemote(tab, sub_id) {
    packed.start().u32(tab).u32(sub_id);
    return this.__run(174);
  }
  liveLocalFirst(tab, sub_id) {
    packed.start().u32(tab).u32(sub_id);
    return this.__run(175);
  }
  liveMutate(tab, local_seq, client_event_id, op_json, overlay) {
    packed.start().u32(tab).u64(local_seq).str(client_event_id).str(op_json).opt(overlay, "str");
    return this.__run(181);
  }
  liveRead(tab, req_id, view, keys_json) {
    packed.start().u32(tab).u32(req_id).opt(view, "str").str(keys_json);
    this.__run(180);
  }
  liveRelease(tab, view, keys_json) {
    packed.start().u32(tab).opt(view, "str").str(keys_json);
    this.__run(179);
  }
  liveRemoteAnswer(tab, sub_id, result_json, rows) {
    packed.start().u32(tab).u32(sub_id).str(result_json).bytes(rows);
    return this.__run(176);
  }
  liveRunFresh(request_json) {
    packed.start().str(request_json);
    return this.__run(188);
  }
  liveSetMaxHeldRows(n) {
    packed.start().u32(n);
    this.__run(189);
  }
  liveStats(reset) {
    packed.start().flag(reset);
    return this.__run(190);
  }
  liveSubscribe(tab, request_json) {
    packed.start().u32(tab).str(request_json);
    this.__run(172);
  }
  liveTakeUpdate(tab, budget_ms) {
    packed.start().u32(tab).opt(budget_ms, "f64");
    return this.__run(182);
  }
  liveUnsubscribe(tab, sub_id) {
    packed.start().u32(tab).u32(sub_id);
    this.__run(173);
  }
  liveWindowAnswer(tab, sub_id, facts_json) {
    packed.start().u32(tab).u32(sub_id).str(facts_json);
    return this.__run(177);
  }
  manifestJson() {
    packed.start();
    return this.__run(108);
  }
  markPartialLoaded(model, index_name, key_value) {
    packed.start().str(model).str(index_name).str(key_value);
    return this.__run(142);
  }
  memtableRows() {
    packed.start();
    return this.__run(129);
  }
  constructor(schema_json) {
    super();
    packed.start().str(schema_json);
    openEngine(this, newStore());
  }
  static openStored(schema_json, manifest_json, keys_json, blobs) {
    let keys;
    try {
      keys = JSON.parse(keys_json);
    } catch (e) {
      throw `invalid JSON: ${e.message}`;
    }
    if (keys.length !== blobs.length) throw "openStored: one blob per key";
    const store = newStore();
    keys.forEach((key, i) => putObject(store, key, new Uint8Array(blobs[i])));
    const engine = Object.create(WasmEngine.prototype);
    packed.start().str(schema_json);
    openEngine(engine, store, manifest_json);
    return engine;
  }
  pendingClientEventIds() {
    packed.start();
    return this.__run(136);
  }
  pendingMutations() {
    packed.start();
    return this.__run(135);
  }
  promoteOverlay(name) {
    packed.start().str(name);
    return this.__run(141);
  }
  purgeUnauthorizedRows(allowed_groups_json) {
    packed.start().str(allowed_groups_json);
    return this.__run(132);
  }
  query(spec_json, filter_json) {
    packed.start().byte(0).str(spec_json).opt(filter_json, "str");
    return this.__run(160);
  }
  queryInOverlay(overlay, spec_json, filter_json) {
    packed.start().byte(1).str(overlay).str(spec_json).opt(filter_json, "str");
    return this.__run(160);
  }
  reclaimStep(max) {
    packed.start().u32(max);
    return this.__run(128);
  }
  registerCommand(name, apply) {
    const h = (nextHandler = (nextHandler + 1) >>> 0);
    packed.start().str(name).u32(h);
    this.__run(111);
    const commands = (this.__held.commands ??= new Map());
    handlers.delete(commands.get(name));
    commands.set(name, h);
    handlers.set(h, apply);
  }
  replaceScopeConfirmed(models_json, scope_id, rows) {
    packed.start().str(models_json).str(scope_id).bytes(rows);
    return this.__run(117);
  }
  resetConfirmedState() {
    packed.start();
    return this.__run(134);
  }
  scanIndex(model, index_name, key_value, filter_json) {
    packed.start().byte(0).str(model).str(index_name).str(key_value).opt(filter_json, "str");
    return this.__run(152);
  }
  scanIndexInOverlay(name, model, index_name, key_value, filter_json) {
    packed.start().byte(1).str(name).str(model).str(index_name).str(key_value).opt(filter_json, "str");
    return this.__run(152);
  }
  scanIndexRange(model, index_name, min_key, max_key, inclusive_min, inclusive_max, limit, descending, filter_json) {
    packed.start().byte(0).str(model).str(index_name).opt(min_key, "str").opt(max_key, "str");
    packed.flag(inclusive_min).flag(inclusive_max).opt(limit, "u32").flag(descending).opt(filter_json, "str");
    return this.__run(154);
  }
  scanModel(model, filter_json) {
    packed.start().byte(0).str(model).opt(filter_json, "str");
    return this.__run(151);
  }
  scanModelInOverlay(name, model, filter_json) {
    packed.start().byte(1).str(name).str(model).opt(filter_json, "str");
    return this.__run(151);
  }
  scanRange(model, start_id, end_id, limit, filter_json) {
    packed.start().byte(0).str(model).opt(start_id, "str").opt(end_id, "str").opt(limit, "u32").opt(filter_json, "str");
    return this.__run(153);
  }
  scanRangeInOverlay(name, model, start_id, end_id, limit, filter_json) {
    packed.start().byte(1).str(name).str(model).opt(start_id, "str").opt(end_id, "str").opt(limit, "u32").opt(filter_json, "str");
    return this.__run(153);
  }
  scanSyncGroup(sync_group, model) {
    packed.start().byte(0).str(sync_group).opt(model, "str");
    return this.__run(155);
  }
  scanSyncGroupInOverlay(name, sync_group, model) {
    packed.start().byte(1).str(name).str(sync_group).opt(model, "str");
    return this.__run(155);
  }
  schemaVersion() {
    packed.start();
    return this.__run(106);
  }
  setBlockCacheBytes(bytes) {
    packed.start().u32(bytes);
    this.__run(115);
  }
  setDeferJobs(defer) {
    packed.start().flag(defer);
    this.__run(127);
  }
  setReplica(replica) {
    packed.start().flag(replica);
    this.__run(105);
  }
  setRowsOnly(rows_only) {
    packed.start().flag(rows_only);
    this.__run(103);
  }
  setSchemaVersion(version) {
    packed.start().u32(version);
    this.__run(107);
  }
  setUnlogged(unlogged) {
    packed.start().flag(unlogged);
    this.__run(104);
  }
  startJob(kind, arg, keys_json) {
    packed.start().str(kind).opt(arg, "f64").opt(keys_json, "str");
    return this.__run(121);
  }
  stepJob(budget_ms) {
    packed.start().f64(budget_ms);
    return this.__run(122);
  }
  storedManifestJson() {
    packed.start();
    return this.__run(100);
  }
  storedObjectKeys() {
    packed.start();
    return this.__run(101);
  }
  takeJobAffected() {
    packed.start();
    return this.__run(123);
  }
}

/** Open an engine over `store`; its schema is packed already. */
function openEngine(engine, store, manifest_json) {
  try {
    packed.u32(store).opt(manifest_json, "str");
    engine.__hold(99, run(98), store);
  } catch (e) {
    stores.delete(store);
    throw e;
  }
}

export class WasmExecutorManifest extends Handle {
  constructor(manifest_json) {
    super();
    packed.start().str(manifest_json);
    this.__hold(228, run(227));
  }
}

export class WasmFooterCache extends Handle {
  clear() {
    packed.start();
    this.__run(223);
  }
  constructor(segment_footer_bytes) {
    super();
    packed.start().opt(segment_footer_bytes, "u32");
    this.__hold(221, run(220));
  }
  retain(live_keys_json) {
    packed.start().str(live_keys_json);
    this.__run(224);
  }
  size() {
    packed.start();
    return this.__run(222);
  }
}

export class WasmIndexExecution extends Handle {
  absorbInto(i, cache) {
    assertClass(cache, WasmFooterCache);
    packed.start().u32(i).u32(cache.__id());
    this.__run(278);
  }
  addPartition(id, manifest_json, tail_json, cache) {
    assertClass(cache, WasmFooterCache);
    packed.start().str(id).str(manifest_json).str(tail_json).u32(cache.__id());
    this.__run(272);
  }
  addPartitionCached(id, manifest, tail_json, cache, shared, namespace) {
    assertClass(manifest, WasmExecutorManifest);
    assertClass(cache, WasmFooterCache);
    assertClass(shared, WasmReadCaches);
    packed.start().str(id).u32(manifest.__id()).str(tail_json).u32(cache.__id()).u32(shared.__id()).str(namespace);
    this.__run(273);
  }
  addPartitionTail(id, manifest, tail, cache, shared, namespace) {
    assertClass(manifest, WasmExecutorManifest);
    assertClass(tail, WasmTail);
    assertClass(cache, WasmFooterCache);
    assertClass(shared, WasmReadCaches);
    packed.start().str(id).u32(manifest.__id()).u32(tail.__id()).u32(cache.__id()).u32(shared.__id()).str(namespace);
    this.__run(274);
  }
  explainJson() {
    packed.start();
    return this.__run(277);
  }
  constructor(kind, schema_json, spec_json, sync_filter_json, limits_json) {
    super();
    packed.start().str(kind).str(schema_json).str(spec_json).opt(sync_filter_json, "str").opt(limits_json, "str");
    this.__hold(271, run(270));
  }
  setClientJson(head_seq) {
    packed.start().f64(head_seq).byte(0);
    this.__run(276);
  }
  setClientWire(head_seq) {
    packed.start().f64(head_seq).byte(1);
    this.__run(276);
  }
  step(requests_json, blobs) {
    packed.start().str(requests_json).u32(blobs.length);
    return this.__parts(275, blobs);
  }
}

export class WasmIndexMerge extends Handle {
  absorbInto(cache) {
    assertClass(cache, WasmFooterCache);
    packed.start().u32(cache.__id());
    this.__run(244);
  }
  ioJson() {
    packed.start();
    return this.__run(243);
  }
  constructor(spec_json, cache) {
    super();
    assertClass(cache, WasmFooterCache);
    packed.start().str(spec_json).u32(cache.__id());
    this.__hold(241, run(240));
  }
  step(requests_json, blobs) {
    packed.start().str(requests_json).u32(blobs.length);
    return this.__parts(242, blobs);
  }
}

export class WasmIndexRunBuilder extends Handle {
  add(rows_json) {
    packed.start().str(rows_json);
    this.__run(262);
  }
  isFull() {
    packed.start();
    return this.__run(263);
  }
  constructor(schema_json, budget_bytes) {
    super();
    packed.start().str(schema_json).opt(budget_bytes, "f64");
    this.__hold(261, run(260));
  }
  resultJson() {
    packed.start();
    return this.__run(265);
  }
  takeRun(id) {
    packed.start().str(id);
    const out = this.__parts(264);
    return out.length > 1 ? out : undefined;
  }
}

export class WasmReadCaches extends Handle {
  constructor(budget_bytes) {
    super();
    packed.start().f64(budget_bytes);
    this.__hold(226, run(225));
  }
}

export class WasmRowMerge extends Handle {
  ioJson() {
    packed.start();
    return this.__run(253);
  }
  constructor(spec_json) {
    super();
    packed.start().str(spec_json);
    this.__hold(251, run(250));
  }
  step(requests_json, blobs) {
    packed.start().str(requests_json).u32(blobs.length);
    return this.__parts(252, blobs);
  }
}

export class WasmTail extends Handle {
  apply(upserts_json, removed_json) {
    packed.start().str(upserts_json).str(removed_json);
    this.__run(233);
  }
  constructor(schema_json, model) {
    super();
    packed.start().str(schema_json).str(model);
    this.__hold(231, run(230));
  }
  update(tail_json) {
    packed.start().str(tail_json);
    this.__run(232);
  }
}

export function bloomMayContainKey(lanes, seed, model, id) {
  const words = Uint32Array.from(lanes);
  packed.start().u64(seed).str(model).str(id).bytes(new Uint8Array(words.buffer));
  return run(7);
}

export function buildSegmentFromRows(schema_json, rows_json, segment_id, level, block_size) {
  return buildSegmentFromRowsWithVersion(schema_json, rows_json, segment_id, level, block_size, 1);
}

export function buildSegmentFromRowsWithVersion(schema_json, rows_json, segment_id, level, block_size, schema_version) {
  packed.start().str(schema_json).str(rows_json).str(segment_id).byte(level).opt(block_size, "u32").u32(schema_version);
  return run(4);
}

export function checkIndexInvariants(schema_json, manifest_json, exact, keys_json, blobs) {
  return withStore((store) => {
    packed.start().str(schema_json).str(manifest_json).flag(exact).str(keys_json).u32(store).u32(blobs.length);
    return run(211, blobs);
  });
}

/** Run `f` with a store of its own. */
function withStore(f) {
  const store = newStore();
  try {
    return f(store);
  } finally {
    stores.delete(store);
  }
}

export function compactSegmentBlobs(schema_json, blobs, tombstone_watermark, out_segment_id, target_level) {
  return compact(schema_json, blobs, tombstone_watermark, out_segment_id, target_level, () => packed.byte(0));
}

export function compactSegmentBlobsWithMigrations(schema_json, blobs, tombstone_watermark, out_segment_id, target_level, target_schema_version, migrations_json) {
  return compact(schema_json, blobs, tombstone_watermark, out_segment_id, target_level, () => packed.byte(1).u32(target_schema_version).str(migrations_json));
}

function compact(schema_json, blobs, tombstone_watermark, out_segment_id, target_level, packMigrations) {
  return withStore((store) => {
    for (let i = 0; i < blobs.length; i++) putObject(store, `in-${i}`, blobs[i]);
    packed.start().str(schema_json).u32(store).u32(blobs.length).u64(tombstone_watermark).str(out_segment_id).byte(target_level);
    packMigrations();
    return run(11);
  });
}

export function decodeDataBlockBytes(block_bytes, expected_crc32, compressed, version) {
  packed.start().u32(expected_crc32).byte(compressed ? 1 : 0).opt(version, "u32").bytes(block_bytes);
  return run(8);
}

export function decodeSegmentFooter(segment_bytes) {
  packed.start().bytes(segment_bytes);
  return run(10);
}

export function decodeSegmentFooterBytes(footer_bytes, expected_crc32) {
  packed.start().u32(expected_crc32).bytes(footer_bytes);
  return run(6);
}

export function decodeSegmentTrailer(trailer32) {
  packed.start().bytes(trailer32);
  return run(5);
}

export function evalDeclarativeCommand(cmd_ir_json, current_row_json, payload_json) {
  packed.start().str(cmd_ir_json).opt(current_row_json, "str").str(payload_json);
  return run(15);
}

export function evalSyncGroups(templates_json, row_json) {
  packed.start().str(templates_json).str(row_json);
  return run(14);
}

export function fullTextLength(text) {
  packed.start().str(text);
  return run(2);
}

export function indexAfterJob(index_json, levels_json, job_json, outputs_json) {
  packed.start().str(index_json).str(levels_json).str(job_json).str(outputs_json);
  return run(207);
}

export function indexAfterReindex(index_json, outputs_json) {
  packed.start().str(index_json).str(outputs_json);
  return run(208);
}

export function indexApplyUpdate(current_json, update_json) {
  packed.start().str(current_json).str(update_json);
  return run(202);
}

export function indexConsolidate(schema_json, index_json, fingerprint, rows_json, segment_id, index_file_id, schema_version, block_size) {
  packed.start().str(schema_json).str(index_json).str(fingerprint).str(rows_json).str(segment_id).str(index_file_id);
  packed.u32(schema_version).opt(block_size, "u32");
  return call(201, 0);
}

export function indexExecutorManifest(segments_json, index_json, levels_json, flushed_seq, schema_version) {
  packed.start().str(segments_json).str(index_json).str(levels_json).f64(flushed_seq).u32(schema_version);
  return run(210);
}

export function indexJobDue(index_json, options_json) {
  packed.start().str(index_json).str(options_json);
  return run(204);
}

export function indexJobMergeSpec(job_json, index_json, levels_json, schema_json, id_prefix, max_file_bytes, read_ahead_bytes) {
  packed.start().str(job_json).str(index_json).str(levels_json).str(schema_json).str(id_prefix);
  packed.f64(max_file_bytes).opt(read_ahead_bytes, "f64");
  return run(205);
}

export function indexPickJob(index_json, levels_json, options_json) {
  packed.start().str(index_json).str(levels_json).str(options_json);
  return run(203);
}

export function indexRebase(base_json, current_json, runs_json, replaced_json, new_levels, reindex_json) {
  packed.start().str(base_json).str(current_json).str(runs_json).str(replaced_json).opt(new_levels, "str").opt(reindex_json, "str");
  return run(209);
}

export function indexRunsMergeSpec(chains_json, schema_json, id_prefix, max_file_bytes, read_ahead_bytes) {
  packed.start().str(chains_json).str(schema_json).str(id_prefix).f64(max_file_bytes).opt(read_ahead_bytes, "f64");
  return run(206);
}

export function indexSchemaFingerprint(schema_json, schema_version) {
  packed.start().str(schema_json).u32(schema_version);
  return run(200);
}

export function mergeBuiltinCrdt(codec_name, updates) {
  packed.start().str(codec_name).u32(updates.length);
  return run(12, updates);
}

export function mergeRowStates(a, b) {
  packed.start().bytes(a).bytes(b);
  return run(13);
}

export function migratePendingOpJson(op_json, from_version, to_version, migrations_json) {
  packed.start().str(op_json).u32(from_version).u32(to_version).str(migrations_json);
  return run(17);
}

export function migrateRowsFrame(rows, from_version, to_version, migrations_json) {
  packed.start().bytes(rows).u32(from_version).u32(to_version).str(migrations_json);
  return run(16);
}

export function readAllSegmentRows(segment_bytes) {
  packed.start().bytes(segment_bytes);
  return run(9);
}

export function subscription_hash(model, index_name, key_value) {
  packed.start().str(model).str(index_name).str(key_value);
  return run(3);
}

export function tokenizeFullText(text) {
  packed.start().str(text);
  return run(1);
}

// Loading.

function finish(instance, module) {
  wasm = instance.exports;
  wasmModule = module;
  wasm.__wasm_call_ctors?.();
  root = wasm.sb_open();
  scratch = wasm.blood_alloc(SCRATCH, 16) >>> 0;
  return wasm;
}

export function initSync(module) {
  if (wasm !== undefined) return wasm;
  if (module !== undefined) {
    if (Object.getPrototypeOf(module) === Object.prototype) ({ module } = module);
    else console.warn("using deprecated parameters for `initSync()`; pass a single object instead");
  }
  if (!(module instanceof WebAssembly.Module)) module = new WebAssembly.Module(module);
  return finish(new WebAssembly.Instance(module, { env }), module);
}

async function load(source) {
  if (!(typeof Response === "function" && source instanceof Response)) {
    const made = await WebAssembly.instantiate(source, { env });
    return made instanceof WebAssembly.Instance ? { instance: made, module: source } : made;
  }
  if (!source.ok) throw new Error(`failed to fetch Wasm: ${source.status} ${source.statusText} fetching '${source.url}'`);
  if (typeof WebAssembly.instantiateStreaming === "function") {
    try {
      return await WebAssembly.instantiateStreaming(source, { env });
    } catch (e) {
      const readable = ["basic", "cors", "default"].includes(source.type);
      if (!readable || source.headers.get("Content-Type") === "application/wasm") throw e;
      console.warn("`WebAssembly.instantiateStreaming` failed because your server does not serve Wasm with `application/wasm` MIME type. Falling back to `WebAssembly.instantiate` which is slower. Original error:\n", e);
    }
  }
  return await WebAssembly.instantiate(await source.arrayBuffer(), { env });
}

async function initOnce(source) {
  if (source !== undefined) {
    if (Object.getPrototypeOf(source) === Object.prototype) ({ module_or_path: source } = source);
    else console.warn("using deprecated parameters for the initialization function; pass a single object instead");
  }
  source ??= new URL("./pkg/syncbase_wasm_bg.wasm", import.meta.url);
  const isAddress = typeof source === "string" || (typeof Request === "function" && source instanceof Request) || (typeof URL === "function" && source instanceof URL);
  const { instance, module } = await load(await (isAddress ? fetch(source) : source));
  return wasm ?? finish(instance, module);
}

let initializing;
export default async function init(module_or_path) {
  if (wasm !== undefined) return wasm;
  initializing ??= initOnce(module_or_path).catch((e) => {
    initializing = undefined;
    throw e;
  });
  return initializing;
}
