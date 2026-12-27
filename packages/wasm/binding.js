/* @ts-self-types="./binding.d.ts" */

// The JS half of `blood/wasm`: the classes and functions wasm-bindgen generates for Rust's
// engine (`packages/wasm-rust/pkg/syncbase_wasm.js`), over the Blood module. A caller cannot tell
// them apart: names, arguments, answers, `free()` and thrown errors are the same.
//
// Every call is `sb_call(root, op, id, args)`: the number of the export, the number of the
// object, and the arguments packed little-endian. The module hands its answers to `js_put*`
// while it works. It also calls back for what lives in JS: the stored objects of each engine
// (a WebAssembly memory never shrinks), the app's commands, and the time. Those calls may
// come back into the module, so nothing here is kept in a variable of the module across one
// unless `call` saves it. No exception may cross the module: it would leave its state halfway.

let wasm, root, wasmModule;

// Memory. A view goes stale when the memory grows: it is then empty, and every use looks.

let bytesView = new Uint8Array(0);
function memory() {
  if (bytesView.length === 0) bytesView = new Uint8Array(wasm.memory.buffer);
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

// Arguments. Those of a call that is not inside another are packed where the module reads them, at
// `scratch`; others go to `spare` first, and large ones stay where they are until the copy into the
// module. Plain functions over plain variables, because most calls run before the JavaScript
// engine has optimized them.

const LARGE = 4096;
const SCRATCH = 65536;
/** Pages. */
const AHEAD = 4;
let scratch = 0;
/** The bytes at `scratch`, and where arguments go if not there. */
let home = new Uint8Array(0);
let homeView = new DataView(home.buffer);
let spare = new Uint8Array(65536);
let spareView = new DataView(spare.buffer);
let buf = spare;
let view = spareView;
let at = 0;
/** Large arguments and where they go. */
const large = [];
let largeBytes = 0;
/** How many calls are running, each inside the one before. */
let depth = 0;

/** The memory grew: by a page, or by what the module needed. Take the next pages too, since each new
 *  buffer costs JavaScriptCore up to 0.3 ms, however large it is. */
function renew() {
  try {
    wasm.memory.grow(AHEAD);
  } catch {
    // The module sees for itself whether there is more.
  }
  look();
}
function look() {
  home = new Uint8Array(wasm.memory.buffer, scratch, SCRATCH);
  homeView = new DataView(home.buffer, scratch, SCRATCH);
}

function start() {
  at = 0;
  if (largeBytes !== 0) large.length = largeBytes = 0;
  if (depth === 0) {
    if (home.length === 0) renew();
    buf = home;
    view = homeView;
  } else {
    buf = spare;
    view = spareView;
  }
}
/** Go on in a `spare` with room for `n` bytes more. */
function widen(n) {
  const old = buf;
  if (at + n > spare.length) {
    spare = new Uint8Array(2 * (at + n));
    spareView = new DataView(spare.buffer);
  }
  if (old !== spare) spare.set(old.subarray(0, at));
  buf = spare;
  view = spareView;
}
function addByte(x) {
  if (at + 1 > buf.length) widen(1);
  buf[at++] = x;
}
/** As WebAssembly takes a number for an `i32` that is read as a `bool`. */
function addFlag(x) {
  addByte((x | 0) !== 0 ? 1 : 0);
}
function addU32(x) {
  if (at + 4 > buf.length) widen(4);
  view.setUint32(at, x >>> 0, true);
  at += 4;
}
function addU64(x) {
  if (at + 8 > buf.length) widen(8);
  view.setBigInt64(at, BigInt.asIntN(64, x), true);
  at += 8;
}
function addF64(x) {
  if (at + 8 > buf.length) widen(8);
  view.setFloat64(at, +x, true);
  at += 8;
}
function addBytes(arg) {
  const len = arg.length;
  addU32(len);
  if (len > LARGE) {
    large.push(at, arg);
    largeBytes += len;
    return;
  }
  if (at + len > buf.length) widen(len);
  buf.set(arg, at);
  at += len;
}
function addStr(arg) {
  const len = arg.length;
  if (typeof arg !== "string") throw new TypeError("expected a string argument");
  if (len > LARGE) return addBytes(encoder.encode(arg));
  if (len <= 32 && at + 4 + len <= buf.length) {
    // A view for `encodeInto` costs more than a few bytes do.
    const from = at + 4;
    let i = 0;
    for (; i < len; i++) {
      const c = arg.charCodeAt(i);
      if (c > 127) break;
      buf[from + i] = c;
    }
    if (i === len) {
      view.setUint32(at, len, true);
      at = from + len;
      return;
    }
  }
  if (at + 4 + 3 * len > buf.length) widen(4 + 3 * len);
  const { written } = encoder.encodeInto(arg, buf.subarray(at + 4));
  view.setUint32(at, written, true);
  at += 4 + written;
}
/** `undefined` and `null` are no value; `add` writes another. */
function addOpt(x, add) {
  if (x === undefined || x === null) return addByte(0);
  addByte(1);
  add(x);
}

/** Copy the packed arguments to `ptr`. */
function unload(ptr) {
  const to = memory();
  // Taken again, since the allocation of `ptr` can have made it stale.
  const from = buf === home ? new Uint8Array(wasm.memory.buffer, scratch, SCRATCH) : buf;
  let done = 0;
  for (let i = 0; i < large.length; i += 2) {
    to.set(from.subarray(done, large[i]), ptr);
    ptr += large[i] - done;
    done = large[i];
    to.set(large[i + 1], ptr);
    ptr += large[i + 1].length;
  }
  to.set(from.subarray(done, at), ptr);
}

// Calls.

// What the running call has: its answers, its blobs, the text to throw, why its last command and its
// last object failed, and what the module takes next. Variables and not an object for each call:
// after a garbage collection an engine makes its first objects slowly.
const NONE = [];
let out = NONE;
let given;
let thrown;
let whyCommand;
let whyObject;
let taken;
function answer(x) {
  if (out === NONE) out = [x];
  else out.push(x);
}

/** Run `op` on object `id` with the packed arguments; answers all parts of its answer. `handle`, the
 *  object if a class holds it, is busy until the module answers. A trap leaves it unusable, as in Rust. */
function call(op, id, blobs, handle) {
  if (buf !== home || largeBytes !== 0) return callAside(op, id, blobs, handle);
  out = NONE;
  given = blobs;
  whyCommand = whyObject = undefined;
  if (handle !== undefined) handle.__busy = true;
  depth = 1;
  let ok;
  try {
    ok = wasm.sb_call(root, op, id, scratch, at);
  } finally {
    depth = 0;
  }
  if (handle !== undefined) handle.__busy = false;
  if (ok === 0) throw thrown;
  return out;
}
/** `call` with arguments that do not lie at `scratch`, or inside another call. */
function callAside(op, id, blobs, handle) {
  const size = at + largeBytes;
  const ptr = wasm.blood_alloc(size + 1, 16) >>> 0;
  if (ptr === 0) throw new RangeError("out of memory");
  unload(ptr);
  large.length = largeBytes = 0;
  const outer = { out, given, thrown, whyCommand, whyObject, taken };
  out = NONE;
  given = blobs;
  whyCommand = whyObject = undefined;
  if (handle !== undefined) handle.__busy = true;
  depth += 1;
  try {
    const ok = wasm.sb_call(root, op, id, ptr, size);
    if (handle !== undefined) handle.__busy = false;
    wasm.blood_free(ptr, size + 1);
    if (ok === 0) throw thrown;
    return out;
  } finally {
    depth -= 1;
    ({ out, given, thrown, whyCommand, whyObject, taken } = outer);
  }
}
/** The call's only answer. */
const run = (op, blobs) => call(op, 0, blobs)[0];

// Objects.

/** What is left to free of an object that JS collected or freed. */
const finalizer = typeof FinalizationRegistry === "undefined" ? { register() {}, unregister() {} } : new FinalizationRegistry((held) => release(held));

function release(held) {
  start();
  call(held.freeOp, held.id);
  leave(held.shared);
}
/** An engine and its loads have their objects and commands together, until the last of them goes. */
function leave(shared) {
  if (shared === undefined || --shared.users > 0) return;
  for (const h of shared.commands.values()) handlers.delete(h);
  stores.delete(shared.store);
}

/** An object of the module. `__wbg_ptr` is 0 once it is freed. */
class Handle {
  /** @param {number} freeOp @param {number} id */
  __hold(freeOp, id, shared) {
    this.__wbg_ptr = id + 1;
    this.__busy = false;
    this.__held = { freeOp, id, shared };
    finalizer.register(this, this.__held, this);
  }
  /** Its number, for a call that works with it. */
  __id() {
    if (this.__wbg_ptr === 0) throw new Error("null pointer passed to rust");
    if (this.__busy) throw new Error("recursive use of an object detected which would lead to unsafe aliasing in rust");
    return this.__wbg_ptr - 1;
  }
  /** All parts of the answer of a call on this object. */
  __parts(op, blobs) {
    return call(op, this.__id(), blobs, this);
  }
  __run(op) {
    return call(op, this.__id(), undefined, this)[0];
  }
  /** JS gives the object up: what is left to free of it. */
  __take() {
    const ptr = this.__wbg_ptr;
    this.__wbg_ptr = 0;
    finalizer.unregister(this);
    if (ptr === 0) throw new Error("null pointer passed to rust");
    if (this.__busy) throw new Error("attempted to take ownership of Rust value while it was borrowed");
    return this.__held;
  }
  free() {
    release(this.__take());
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
  whyCommand = encoder.encode(`validation error: command on ${model}/${id}: ${what}`);
};
const objectFailed = (what, code) => {
  whyObject = encoder.encode(what);
  return code;
};

/** What the module imports; `blood/wasm/host.blood` says what each does. */
const env = {
  js_put(kind, ptr, len) {
    if (kind === 1) answer(part(ptr, len).slice());
    else if (kind === 2) thrown = text(ptr, len);
    else answer(text(ptr, len));
  },
  js_put_number(kind, n) {
    answer(kind === 0 ? n : kind === 1 ? n !== 0 : undefined);
  },
  js_put_u64(n) {
    answer(BigInt.asUintN(64, n));
  },
  js_blob_len(i) {
    const blob = given?.[i >>> 0];
    return blob instanceof Uint8Array ? BigInt(blob.length) : -1n;
  },
  js_blob_read(i, ptr, len) {
    part(ptr, len).set(given[i >>> 0]);
  },
  js_object(op, store, keyPtr, keyLen, offset, len, dataPtr, dataLen, outPtr, outLen) {
    const objects = objectsOf(store >>> 0);
    if (op === 4 && objects.size === 0) {
      taken = new Uint8Array(0);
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
      start();
      for (const k of objects.keys()) if (k.startsWith(key)) addStr(k);
      taken = buf.slice(0, at);
      return BigInt(taken.length);
    }
    const data = objects.get(key);
    if (data === undefined) return objectFailed(`object not found: ${key}`, -1n);
    if (op === 2) return BigInt(data.length);
    const from = BigInt.asUintN(64, offset);
    const end = from + BigInt.asUintN(64, len);
    if (end > BigInt(data.length)) return objectFailed(`corrupt segment: range ${from}..${end} out of bounds for '${key}' (len ${data.length})`, -2n);
    part(outPtr, outLen).set(data.subarray(Number(from), Number(end)));
    return end - from;
  },
  js_command(handler, modelPtr, modelLen, idPtr, idLen, hasRow, rowPtr, rowLen, payloadPtr, payloadLen) {
    const model = text(modelPtr, modelLen);
    const id = text(idPtr, idLen);
    const row = hasRow ? part(rowPtr, rowLen).slice() : undefined;
    const command = handlers.get(handler >>> 0);
    try {
      const ops = command.apply(null, [model, id, row, text(payloadPtr, payloadLen)]);
      if (typeof ops === "string") {
        taken = encoder.encode(ops);
        return BigInt(taken.length);
      }
      commandFailed(model, id, "apply returned no JSON");
    } catch (e) {
      commandFailed(model, id, typeof e === "string" ? e : `JsValue(${debugString(e)})`);
    }
    return -1n;
  },
  js_take(which, ptr, len) {
    part(ptr, len).set(taken);
    taken = undefined;
  },
  js_why(kind) {
    if (kind === 2) {
      whyCommand = undefined;
      return -1n;
    }
    const why = kind === 0 ? whyCommand : whyObject;
    if (why === undefined) return -1n;
    taken = why;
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
    start();
    this.__run(124);
  }
  aggregateInOverlayJson(overlay, spec_json, filter_json) {
    start(); addByte(1); addStr(overlay); addStr(spec_json); addOpt(filter_json, addStr);
    return this.__run(162);
  }
  aggregateJson(spec_json, filter_json) {
    start(); addByte(0); addStr(spec_json); addOpt(filter_json, addStr);
    return this.__run(162);
  }
  applyLocal(client_event_id, op_json) {
    start(); addStr(client_event_id); addStr(op_json);
    return this.__run(109);
  }
  applyLocalToOverlay(name, client_event_id, op_json) {
    start(); addStr(name); addStr(client_event_id); addStr(op_json);
    return this.__run(140);
  }
  applyServerBatch(batch_json, completions) {
    start(); addStr(batch_json); addOpt(completions, addBytes);
    return this.__run(110);
  }
  beginLoad() {
    start();
    const id = this.__run(300);
    const load = Object.create(WasmEngine.prototype);
    this.__held.shared.users += 1;
    load.__hold(99, id, this.__held.shared);
    return load;
  }
  beginHydrate(rows, head_seq) {
    start(); addOpt(head_seq, addU64); addBytes(rows);
    this.__run(113);
  }
  beginServerBatch(batch_json) {
    start(); addStr(batch_json);
    this.__run(112);
  }
  checkRead(token) {
    start(); addU64(token);
    return this.__run(305);
  }
  checkpointMemtable() {
    start();
    this.__run(120);
  }
  clear() {
    start();
    this.__run(303);
  }
  commitAuthoritative(client_event_id, op_json) {
    start(); addOpt(client_event_id, addStr); addStr(op_json);
    return this.__run(118);
  }
  compactAll(tombstone_watermark) {
    start(); addU64(tombstone_watermark);
    return this.__run(131);
  }
  complete(groups_json) {
    start(); addStr(groups_json);
    this.__run(313);
  }
  confirmGroups(given_json) {
    start(); addStr(given_json);
    return this.__run(320);
  }
  countIndex(model, index_name, key_value, filter_json) {
    start(); addByte(0); addStr(model); addStr(index_name); addStr(key_value); addOpt(filter_json, addStr);
    return this.__run(156);
  }
  countQueryInOverlayJson(overlay, spec_json, filter_json) {
    start(); addByte(1); addStr(overlay); addStr(spec_json); addOpt(filter_json, addStr);
    return this.__run(161);
  }
  countQueryJson(spec_json, filter_json) {
    start(); addByte(0); addStr(spec_json); addOpt(filter_json, addStr);
    return this.__run(161);
  }
  coverSlice(model, index, key) {
    start(); addStr(model); addStr(index); addStr(key);
    this.__run(316);
  }
  coverage() {
    start();
    return this.__run(306);
  }
  coversGroups(given_json) {
    start(); addStr(given_json);
    return this.__run(322);
  }
  createOverlay(name, from_optimistic) {
    start(); addStr(name); addFlag(from_optimistic);
    this.__run(137);
  }
  cursors() {
    start();
    return this.__run(309);
  }
  discardLoad() {
    start();
    try {
      call(302, this.__id());
    } finally {
      leave(this.__take().shared);
    }
  }
  discardOverlay(name) {
    start(); addStr(name);
    return this.__run(139);
  }
  dropSlices(slices_json) {
    start(); addStr(slices_json);
    this.__run(318);
  }
  dueJob() {
    start();
    return this.__run(126);
  }
  evictRows(keys_json) {
    start(); addStr(keys_json);
    return this.__run(133);
  }
  explainInOverlayJson(overlay, spec_json, filter_json, analyze) {
    start(); addByte(1); addStr(overlay); addStr(spec_json); addOpt(filter_json, addStr); addFlag(analyze);
    return this.__run(163);
  }
  explainJson(spec_json, filter_json, analyze) {
    start(); addByte(0); addStr(spec_json); addOpt(filter_json, addStr); addFlag(analyze);
    return this.__run(163);
  }
  exportConfirmedRows(include_tombstones) {
    start(); addByte(include_tombstones ? 1 : 0);
    return this.__run(146);
  }
  exportObject(key) {
    start(); addStr(key);
    this.__id();
    const data = objectsOf(this.__held.shared.store).get(key);
    if (data === undefined) throw `object not found: ${key}`;
    return data.slice();
  }
  exportSegment(segment_id) {
    return this.exportObject(segment_id);
  }
  finishLoad(load) {
    assertClass(load, WasmEngine);
    const held = load.__take();
    try {
      start(); addU32(held.id);
      this.__run(301);
    } finally {
      leave(held.shared);
    }
  }
  flushL0() {
    start();
    return this.__run(119);
  }
  get(model, id) {
    start(); addByte(0); addStr(model); addStr(id);
    return this.__run(150);
  }
  getConfirmed(model, id) {
    start(); addStr(model); addStr(id);
    return this.__run(144);
  }
  getInOverlay(name, model, id) {
    start(); addByte(1); addStr(name); addStr(model); addStr(id);
    return this.__run(150);
  }
  getRawConfirmed(model, id) {
    start(); addStr(model); addStr(id);
    return this.__run(145);
  }
  groups() {
    start();
    return this.__run(308);
  }
  headSeq() {
    start();
    return this.__run(102);
  }
  holdsSlice(model, index, key) {
    start(); addStr(model); addStr(index); addStr(key);
    return this.__run(317);
  }
  hydrateRows(rows, head_seq) {
    start(); addOpt(head_seq, addU64); addBytes(rows);
    return this.__run(116);
  }
  importSegment(segment_id, level, bytes) {
    start(); addStr(segment_id); addByte(level); addBytes(bytes);
    return this.__run(130);
  }
  ingestStep(budget_ms, max_slice) {
    start(); addF64(budget_ms); addU32(max_slice);
    return this.__run(114);
  }
  instantModels() {
    start();
    return this.__run(311);
  }
  isComplete() {
    start();
    return this.__run(310);
  }
  jobKind() {
    start();
    return this.__run(125);
  }
  lacksGroups(groups_json) {
    start(); addStr(groups_json);
    return this.__run(321);
  }
  listOverlays() {
    start();
    return this.__run(138);
  }
  liveAsked(tab, sub_id) {
    start(); addU32(tab); addU32(sub_id);
    this.__run(186);
  }
  liveConnect(tab) {
    start(); addU32(tab);
    this.__run(170);
  }
  liveDisconnect(tab) {
    start(); addU32(tab);
    this.__run(171);
  }
  liveGoLocal(tab, sub_id) {
    start(); addU32(tab); addU32(sub_id);
    this.__run(178);
  }
  liveHasUpdate(tab) {
    start(); addU32(tab);
    return this.__run(183);
  }
  liveHeldRows(tab) {
    start(); addU32(tab);
    return this.__run(184);
  }
  liveHoldRemote(tab, sub_id) {
    start(); addU32(tab); addU32(sub_id);
    return this.__run(174);
  }
  liveKeep(tab, sub_id) {
    start(); addU32(tab); addU32(sub_id);
    return this.__run(185);
  }
  liveLocalFirst(tab, sub_id) {
    start(); addU32(tab); addU32(sub_id);
    return this.__run(175);
  }
  liveMutate(tab, local_seq, client_event_id, op_json, overlay) {
    start(); addU32(tab); addU64(local_seq); addStr(client_event_id); addStr(op_json); addOpt(overlay, addStr);
    return this.__run(181);
  }
  liveRead(tab, req_id, view, keys_json) {
    start(); addU32(tab); addU32(req_id); addOpt(view, addStr); addStr(keys_json);
    this.__run(180);
  }
  liveReject(tab, local_seq, client_event_id, error) {
    start(); addU32(tab); addU64(local_seq); addStr(client_event_id); addStr(error);
    this.__run(191);
  }
  liveRelease(tab, view, keys_json) {
    start(); addU32(tab); addOpt(view, addStr); addStr(keys_json);
    this.__run(179);
  }
  liveRemoteAnswer(tab, sub_id, result_json, rows) {
    start(); addU32(tab); addU32(sub_id); addStr(result_json); addBytes(rows);
    return this.__run(176);
  }
  liveRunFresh(request_json) {
    start(); addStr(request_json);
    return this.__run(188);
  }
  liveSetMaxHeldRows(n) {
    start(); addU32(n);
    this.__run(189);
  }
  liveStats(reset) {
    start(); addFlag(reset);
    return this.__run(190);
  }
  liveSubscribe(tab, request_json) {
    start(); addU32(tab); addStr(request_json);
    this.__run(172);
  }
  liveTakeUpdate(tab, budget_ms) {
    start(); addU32(tab); addOpt(budget_ms, addF64);
    return this.__run(182);
  }
  liveUnanswered(tab, sub_id) {
    start(); addU32(tab); addU32(sub_id);
    this.__run(187);
  }
  liveUnsubscribe(tab, sub_id) {
    start(); addU32(tab); addU32(sub_id);
    this.__run(173);
  }
  liveWindowAnswer(tab, sub_id, facts_json) {
    start(); addU32(tab); addU32(sub_id); addStr(facts_json);
    return this.__run(177);
  }
  manifestJson() {
    start();
    return this.__run(108);
  }
  memtableRows() {
    start();
    return this.__run(129);
  }
  missingModels() {
    start();
    return this.__run(312);
  }
  constructor(schema_json) {
    super();
    start(); addStr(schema_json);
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
    start(); addStr(schema_json);
    openEngine(engine, store, manifest_json);
    return engine;
  }
  overlayPending(name) {
    start(); addStr(name);
    return this.__run(324);
  }
  pendingClientEventIds() {
    start();
    return this.__run(136);
  }
  pendingMutations() {
    start();
    return this.__run(135);
  }
  pendingVersion() {
    start();
    return this.__run(323);
  }
  promoteOverlay(name) {
    start(); addStr(name);
    return this.__run(141);
  }
  purgeUnauthorizedRows(allowed_groups_json) {
    start(); addStr(allowed_groups_json);
    return this.__run(132);
  }
  query(spec_json, filter_json) {
    start(); addByte(0); addStr(spec_json); addOpt(filter_json, addStr);
    return this.__run(160);
  }
  queryInOverlay(overlay, spec_json, filter_json) {
    start(); addByte(1); addStr(overlay); addStr(spec_json); addOpt(filter_json, addStr);
    return this.__run(160);
  }
  readToken() {
    start();
    return this.__run(304);
  }
  reclaimStep(max) {
    start(); addU32(max);
    return this.__run(128);
  }
  registerCommand(name, apply) {
    const h = (nextHandler = (nextHandler + 1) >>> 0);
    start(); addStr(name); addU32(h);
    this.__run(111);
    const { commands, users } = this.__held.shared;
    // A load may still run the one that this replaces.
    if (users > 1) commands.set(Symbol(), commands.get(name));
    else handlers.delete(commands.get(name));
    commands.set(name, h);
    handlers.set(h, apply);
  }
  replaceScopeConfirmed(models_json, scope_id, rows) {
    start(); addStr(models_json); addStr(scope_id); addBytes(rows);
    return this.__run(117);
  }
  restoreCoverage(coverage_json) {
    start(); addStr(coverage_json);
    this.__run(307);
  }
  scanIndex(model, index_name, key_value, filter_json) {
    start(); addByte(0); addStr(model); addStr(index_name); addStr(key_value); addOpt(filter_json, addStr);
    return this.__run(152);
  }
  scanIndexInOverlay(name, model, index_name, key_value, filter_json) {
    start(); addByte(1); addStr(name); addStr(model); addStr(index_name); addStr(key_value); addOpt(filter_json, addStr);
    return this.__run(152);
  }
  scanIndexRange(model, index_name, min_key, max_key, inclusive_min, inclusive_max, limit, descending, filter_json) {
    start(); addByte(0); addStr(model); addStr(index_name); addOpt(min_key, addStr); addOpt(max_key, addStr);
    addFlag(inclusive_min); addFlag(inclusive_max); addOpt(limit, addU32); addFlag(descending); addOpt(filter_json, addStr);
    return this.__run(154);
  }
  scanModel(model, filter_json) {
    start(); addByte(0); addStr(model); addOpt(filter_json, addStr);
    return this.__run(151);
  }
  scanModelInOverlay(name, model, filter_json) {
    start(); addByte(1); addStr(name); addStr(model); addOpt(filter_json, addStr);
    return this.__run(151);
  }
  scanRange(model, start_id, end_id, limit, filter_json) {
    start(); addByte(0); addStr(model); addOpt(start_id, addStr); addOpt(end_id, addStr); addOpt(limit, addU32); addOpt(filter_json, addStr);
    return this.__run(153);
  }
  scanRangeInOverlay(name, model, start_id, end_id, limit, filter_json) {
    start(); addByte(1); addStr(name); addStr(model); addOpt(start_id, addStr); addOpt(end_id, addStr); addOpt(limit, addU32); addOpt(filter_json, addStr);
    return this.__run(153);
  }
  scanSyncGroup(sync_group, model) {
    start(); addByte(0); addStr(sync_group); addOpt(model, addStr);
    return this.__run(155);
  }
  scanSyncGroupInOverlay(name, sync_group, model) {
    start(); addByte(1); addStr(name); addStr(sync_group); addOpt(model, addStr);
    return this.__run(155);
  }
  schemaVersion() {
    start();
    return this.__run(106);
  }
  setBlockCacheBytes(bytes) {
    start(); addU32(bytes);
    this.__run(115);
  }
  setCursors(cursors_json) {
    start(); addStr(cursors_json);
    this.__run(314);
  }
  setDeferJobs(defer) {
    start(); addFlag(defer);
    this.__run(127);
  }
  setNote(note) {
    start(); addStr(note);
    this.__run(315);
  }
  setReplica(replica) {
    start(); addFlag(replica);
    this.__run(105);
  }
  setRowsOnly(rows_only) {
    start(); addFlag(rows_only);
    this.__run(103);
  }
  setSchemaVersion(version) {
    start(); addU32(version);
    this.__run(107);
  }
  setUnlogged(unlogged) {
    start(); addFlag(unlogged);
    this.__run(104);
  }
  slices() {
    start();
    return this.__run(319);
  }
  startJob(kind, arg, keys_json) {
    start(); addStr(kind); addOpt(arg, addF64); addOpt(keys_json, addStr);
    return this.__run(121);
  }
  stepJob(budget_ms) {
    start(); addF64(budget_ms);
    return this.__run(122);
  }
  storedManifestJson() {
    start();
    return this.__run(100);
  }
  storedObjectKeys() {
    start();
    return this.__run(101);
  }
  takeDroppedWrites() {
    start();
    return this.__run(148);
  }
  takeIdClashes() {
    start();
    return this.__run(147);
  }
  takeJobAffected() {
    start();
    return this.__run(123);
  }
  uncoveredRows(models_json, slices_json) {
    start(); addStr(models_json); addStr(slices_json);
    return this.__run(149);
  }
}

/** Open an engine over `store`; its schema is packed already. */
function openEngine(engine, store, manifest_json) {
  try {
    addU32(store); addOpt(manifest_json, addStr);
    engine.__hold(99, run(98), { store, commands: new Map(), users: 1 });
  } catch (e) {
    stores.delete(store);
    throw e;
  }
}

export class WasmExecutorManifest extends Handle {
  constructor(manifest_json) {
    super();
    start(); addStr(manifest_json);
    this.__hold(228, run(227));
  }
}

export class WasmFooterCache extends Handle {
  clear() {
    start();
    this.__run(223);
  }
  constructor(segment_footer_bytes) {
    super();
    start(); addOpt(segment_footer_bytes, addU32);
    this.__hold(221, run(220));
  }
  retain(live_keys_json) {
    start(); addStr(live_keys_json);
    this.__run(224);
  }
  size() {
    start();
    return this.__run(222);
  }
}

export class WasmIndexExecution extends Handle {
  absorbInto(i, cache) {
    assertClass(cache, WasmFooterCache);
    start(); addU32(i); addU32(cache.__id());
    this.__run(278);
  }
  addPartition(id, manifest_json, tail_json, cache) {
    assertClass(cache, WasmFooterCache);
    start(); addStr(id); addStr(manifest_json); addStr(tail_json); addU32(cache.__id());
    this.__run(272);
  }
  addPartitionCached(id, manifest, tail_json, cache, shared, namespace) {
    assertClass(manifest, WasmExecutorManifest);
    assertClass(cache, WasmFooterCache);
    assertClass(shared, WasmReadCaches);
    start(); addStr(id); addU32(manifest.__id()); addStr(tail_json); addU32(cache.__id()); addU32(shared.__id()); addStr(namespace);
    this.__run(273);
  }
  addPartitionTail(id, manifest, tail, cache, shared, namespace) {
    assertClass(manifest, WasmExecutorManifest);
    assertClass(tail, WasmTail);
    assertClass(cache, WasmFooterCache);
    assertClass(shared, WasmReadCaches);
    start(); addStr(id); addU32(manifest.__id()); addU32(tail.__id()); addU32(cache.__id()); addU32(shared.__id()); addStr(namespace);
    this.__run(274);
  }
  explainJson() {
    start();
    return this.__run(277);
  }
  constructor(kind, schema_json, spec_json, sync_filter_json, limits_json) {
    super();
    start(); addStr(kind); addStr(schema_json); addStr(spec_json); addOpt(sync_filter_json, addStr); addOpt(limits_json, addStr);
    this.__hold(271, run(270));
  }
  setClientJson(head_seq) {
    start(); addF64(head_seq); addByte(0);
    this.__run(276);
  }
  setClientWire(head_seq) {
    start(); addF64(head_seq); addByte(1);
    this.__run(276);
  }
  step(requests_json, blobs) {
    start(); addStr(requests_json); addU32(blobs.length);
    return this.__parts(275, blobs);
  }
}

export class WasmIndexMerge extends Handle {
  absorbInto(cache) {
    assertClass(cache, WasmFooterCache);
    start(); addU32(cache.__id());
    this.__run(244);
  }
  ioJson() {
    start();
    return this.__run(243);
  }
  constructor(spec_json, cache) {
    super();
    assertClass(cache, WasmFooterCache);
    start(); addStr(spec_json); addU32(cache.__id());
    this.__hold(241, run(240));
  }
  step(requests_json, blobs) {
    start(); addStr(requests_json); addU32(blobs.length);
    return this.__parts(242, blobs);
  }
}

export class WasmIndexRunBuilder extends Handle {
  add(rows_json) {
    start(); addStr(rows_json);
    this.__run(262);
  }
  isFull() {
    start();
    return this.__run(263);
  }
  constructor(schema_json, budget_bytes) {
    super();
    start(); addStr(schema_json); addOpt(budget_bytes, addF64);
    this.__hold(261, run(260));
  }
  resultJson() {
    start();
    return this.__run(265);
  }
  takeRun(id) {
    start(); addStr(id);
    const out = this.__parts(264);
    return out.length > 1 ? out : undefined;
  }
}

export class WasmReadCaches extends Handle {
  constructor(budget_bytes) {
    super();
    start(); addF64(budget_bytes);
    this.__hold(226, run(225));
  }
}

export class WasmRowMerge extends Handle {
  ioJson() {
    start();
    return this.__run(253);
  }
  constructor(spec_json) {
    super();
    start(); addStr(spec_json);
    this.__hold(251, run(250));
  }
  step(requests_json, blobs) {
    start(); addStr(requests_json); addU32(blobs.length);
    return this.__parts(252, blobs);
  }
}

export class WasmTail extends Handle {
  apply(upserts_json, removed_json) {
    start(); addStr(upserts_json); addStr(removed_json);
    this.__run(233);
  }
  constructor(schema_json, model) {
    super();
    start(); addStr(schema_json); addStr(model);
    this.__hold(231, run(230));
  }
  update(tail_json) {
    start(); addStr(tail_json);
    this.__run(232);
  }
}

export function bloomMayContainKey(lanes, seed, model, id) {
  if (lanes.length === 0 || lanes.length % 8 !== 0) return false;
  start(); addU64(seed); addStr(model); addStr(id); addU32(lanes.length / 8);
  const [block, bits] = call(7, 0);
  const view = new DataView(bits.buffer);
  for (let i = 0; i < 8; i++) if ((~lanes[8 * block + i] & view.getUint32(4 * i, true)) !== 0) return false;
  return true;
}

export function buildSegmentFromRows(schema_json, rows_json, segment_id, level, block_size) {
  return buildSegmentFromRowsWithVersion(schema_json, rows_json, segment_id, level, block_size, 1);
}

export function buildSegmentFromRowsWithVersion(schema_json, rows_json, segment_id, level, block_size, schema_version) {
  start(); addStr(schema_json); addStr(rows_json); addStr(segment_id); addByte(level); addOpt(block_size, addU32); addU32(schema_version);
  return run(4);
}

export function checkIndexInvariants(schema_json, manifest_json, exact, keys_json, blobs) {
  return withStore((store) => {
    start(); addStr(schema_json); addStr(manifest_json); addFlag(exact); addStr(keys_json); addU32(store); addU32(blobs.length);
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
  return compact(schema_json, blobs, tombstone_watermark, out_segment_id, target_level, () => addByte(0));
}

export function compactSegmentBlobsWithMigrations(schema_json, blobs, tombstone_watermark, out_segment_id, target_level, target_schema_version, migrations_json) {
  return compact(schema_json, blobs, tombstone_watermark, out_segment_id, target_level, () => {
    addByte(1); addU32(target_schema_version); addStr(migrations_json);
  });
}

function compact(schema_json, blobs, tombstone_watermark, out_segment_id, target_level, packMigrations) {
  return withStore((store) => {
    for (let i = 0; i < blobs.length; i++) putObject(store, `in-${i}`, blobs[i]);
    start(); addStr(schema_json); addU32(store); addU32(blobs.length); addU64(tombstone_watermark); addStr(out_segment_id); addByte(target_level);
    packMigrations();
    return run(11);
  });
}

export function decodeDataBlockBytes(block_bytes, expected_crc32, compressed, version) {
  start(); addU32(expected_crc32); addByte(compressed ? 1 : 0); addOpt(version, addU32); addBytes(block_bytes);
  return run(8);
}

export function decodeSegmentFooter(segment_bytes) {
  start(); addBytes(segment_bytes);
  return run(10);
}

export function decodeSegmentFooterBytes(footer_bytes, expected_crc32) {
  start(); addU32(expected_crc32); addBytes(footer_bytes);
  return run(6);
}

export function decodeSegmentTrailer(trailer32) {
  start(); addBytes(trailer32);
  return run(5);
}

export function evalDeclarativeCommand(cmd_ir_json, current_row_json, payload_json) {
  start(); addStr(cmd_ir_json); addOpt(current_row_json, addStr); addStr(payload_json);
  return run(15);
}

export function evalSyncGroups(templates_json, row_json) {
  start(); addStr(templates_json); addStr(row_json);
  return run(14);
}

export function fullTextLength(text) {
  start(); addStr(text);
  return run(2);
}

export function indexAfterJob(index_json, levels_json, job_json, outputs_json) {
  start(); addStr(index_json); addStr(levels_json); addStr(job_json); addStr(outputs_json);
  return run(207);
}

export function indexAfterReindex(index_json, outputs_json) {
  start(); addStr(index_json); addStr(outputs_json);
  return run(208);
}

export function indexApplyUpdate(current_json, update_json) {
  start(); addStr(current_json); addStr(update_json);
  return run(202);
}

export function indexConsolidate(schema_json, index_json, fingerprint, rows_json, segment_id, index_file_id, schema_version, block_size) {
  start(); addStr(schema_json); addStr(index_json); addStr(fingerprint); addStr(rows_json); addStr(segment_id); addStr(index_file_id);
  addU32(schema_version); addOpt(block_size, addU32);
  return call(201, 0);
}

export function indexExecutorManifest(segments_json, index_json, levels_json, flushed_seq, schema_version) {
  start(); addStr(segments_json); addStr(index_json); addStr(levels_json); addF64(flushed_seq); addU32(schema_version);
  return run(210);
}

export function indexJobDue(index_json, options_json) {
  start(); addStr(index_json); addStr(options_json);
  return run(204);
}

export function indexJobMergeSpec(job_json, index_json, levels_json, schema_json, id_prefix, max_file_bytes, read_ahead_bytes) {
  start(); addStr(job_json); addStr(index_json); addStr(levels_json); addStr(schema_json); addStr(id_prefix);
  addF64(max_file_bytes); addOpt(read_ahead_bytes, addF64);
  return run(205);
}

export function indexPickJob(index_json, levels_json, options_json) {
  start(); addStr(index_json); addStr(levels_json); addStr(options_json);
  return run(203);
}

export function indexRebase(base_json, current_json, runs_json, replaced_json, new_levels, reindex_json) {
  start(); addStr(base_json); addStr(current_json); addStr(runs_json); addStr(replaced_json); addOpt(new_levels, addStr); addOpt(reindex_json, addStr);
  return run(209);
}

export function indexRunsMergeSpec(chains_json, schema_json, id_prefix, max_file_bytes, read_ahead_bytes) {
  start(); addStr(chains_json); addStr(schema_json); addStr(id_prefix); addF64(max_file_bytes); addOpt(read_ahead_bytes, addF64);
  return run(206);
}

export function indexSchemaFingerprint(schema_json, schema_version) {
  start(); addStr(schema_json); addU32(schema_version);
  return run(200);
}

export function mergeBuiltinCrdt(codec_name, updates) {
  start(); addStr(codec_name); addU32(updates.length);
  return run(12, updates);
}

export function mergeRowStates(a, b) {
  start(); addBytes(a); addBytes(b);
  return run(13);
}

export function migratePendingOpJson(op_json, from_version, to_version, migrations_json) {
  start(); addStr(op_json); addU32(from_version); addU32(to_version); addStr(migrations_json);
  return run(17);
}

export function migrateRowsFrame(rows, from_version, to_version, migrations_json) {
  start(); addBytes(rows); addU32(from_version); addU32(to_version); addStr(migrations_json);
  return run(16);
}

export function readAllSegmentRows(segment_bytes) {
  start(); addBytes(segment_bytes);
  return run(9);
}

export function subscription_hash(model, index_name, key_value) {
  start(); addStr(model); addStr(index_name); addStr(key_value);
  return run(3);
}

export function tokenizeFullText(text) {
  start(); addStr(text);
  return run(1);
}

// Loading.

function finish(instance, module) {
  wasm = instance.exports;
  wasmModule = module;
  wasm.__wasm_call_ctors?.();
  root = wasm.sb_open();
  scratch = wasm.blood_alloc(SCRATCH, 16) >>> 0;
  look();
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
