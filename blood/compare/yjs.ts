// bun compare/yjs.ts --seeds 20000 [--bench] from blood/ after building both Wasm modules.
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import type * as Yjs from "../../examples/docs/node_modules/yjs";

const Y: typeof Yjs = require(process.env.YJS_PATH ?? resolve(import.meta.dir, "../../examples/docs/node_modules/yjs"));
const arg = (key: string, fallback: string) => {
  const i = process.argv.indexOf(`--${key}`);
  return i < 0 ? fallback : process.argv[i + 1]!;
};
const enc = new TextEncoder(), dec = new TextDecoder();
const empty = new Uint8Array(0);
const cap = process.argv.includes("--bench") ? 20 << 20 : 4 << 20;
enum Op { Merge, Apply, Full, Vector, Diff, Text, Insert, Delete, Set, Xml, Plain, Relative, Resolve, Replace, XmlDelete, Children, Nodes, Attr, XmlInsert, Format }

class Wasm {
  e: any;
  input: number;
  output: number;
  constructor(path: string) {
    const mod = new WebAssembly.Module(readFileSync(path));
    const imports: WebAssembly.Imports = {};
    for (const { module, name } of WebAssembly.Module.imports(mod)) {
      if (!module.startsWith("__wbindgen")) throw Error(module);
      (imports[module] ??= {})[name] = name.startsWith("__wbg_getRandomValues_")
        ? (ptr: number, len: number) => { crypto.getRandomValues(new Uint8Array(this.e.memory.buffer, ptr, len)); }
        : () => { throw Error(`unexpected wasm-bindgen call ${name}`); };
    }
    this.e = new WebAssembly.Instance(mod, imports).exports;
    this.e.__wasm_call_ctors?.();
    const alloc = () => this.e.buffer ? this.e.buffer(cap) : this.e.blood_alloc(cap, 16);
    this.input = alloc();
    this.output = alloc();
  }
  open(id: number) { return (this.e.yjs_open ?? this.e.open)(id) as bigint; }
  close(h: bigint) { (this.e.yjs_close ?? this.e.close)(h); }
  call(h: bigint, op: Op, data: Uint8Array = empty, i = 0, n = 0, reject = false) {
    if (data.length > cap) throw Error("oversize request");
    new Uint8Array(this.e.memory.buffer, this.input, data.length).set(data);
    const size = (this.e.yjs_call ?? this.e.call)(h, op, i, n, this.input, data.length, this.output, cap);
    if (reject && size === -1) return empty;
    if (reject || size < 0) throw Error(`seed ${seed}, ${Op[op]} returned ${size}, input ${data.slice(0, 100)}`);
    return new Uint8Array(this.e.memory.buffer, this.output, size).slice();
  }
}

const blood = new Wasm(arg("blood", "/tmp/yjs-blood.wasm"));
const rust = new Wasm(arg("rust", "/tmp/yjs-rust/wasm32-unknown-unknown/release/yjs_rust.wasm"));
function frame(log: Uint8Array[]) {
  const data = new Uint8Array(log.reduce((n, b) => n + b.length + 4, 0));
  let p = 0;
  for (const b of log) {
    new DataView(data.buffer).setUint32(p, b.length, true);
    data.set(b, p + 4);
    p += b.length + 4;
  }
  return data;
}
let seed = 0, edits = 0, deliveries = 0, merges = 0, exact = 0, damaged = 0;
function same(label: string, a: unknown, b: unknown) {
  if (String(a) !== String(b)) throw Error(`seed ${seed}, ${label}: ${a} != ${b}`);
}
const vector = (bytes: Uint8Array) => JSON.stringify([...Y.decodeStateVector(bytes)].sort());
// yrs iterates its client hash table when writing a delete set. Re-encode
// multi-client sets in lib0 order before comparing the update bytes.
const ordered = (b: Uint8Array) => Y.mergeUpdates([b, Uint8Array.of(0, 0)]);
const splits = { blood: 0, yrs: 0, both: 0 };
// Only ContentDeleted can be split here. Expand it to unit items, preserving
// its first origin/parent and every right origin. A suffix is implicitly
// anchored on the preceding clock. Keep all other struct bytes unchanged.
function checkpoint(bytes: Uint8Array) {
  const {structs, ds} = Y.decodeUpdate(bytes);
  const boundaries = new Set<string>();
  const items: unknown[] = [];
  for (const s of structs) {
    const {client, clock} = s.id;
    if (s instanceof Y.Item && s.content instanceof Y.ContentDeleted) {
      boundaries.add(`${client}:${clock}`);
      for (let k = 0; k < s.length; k++) {
        same("tombstone in delete set", Y.isDeleted(ds, Y.createID(client, clock + k)), true);
        items.push([client, clock + k, k ? Y.createID(client, clock + k - 1) : s.origin,
          s.rightOrigin, k ? null : s.parent, k ? null : s.parentSub]);
      }
    } else {
      const writer = new Y.UpdateEncoderV1();
      s.write(writer, 0);
      items.push([client, clock, String(writer.toUint8Array())]);
    }
  }
  return { boundaries, data: JSON.stringify([items, [...ds.clients].sort()]) };
}
function compareSplits(b: Uint8Array, r: Uint8Array) {
  const left = checkpoint(b), right = checkpoint(r);
  same("expanded checkpoint", left.data, right.data);
  const extra = [...left.boundaries].some(k => !right.boundaries.has(k));
  const missing = [...right.boundaries].some(k => !left.boundaries.has(k));
  same("unexplained checkpoint bytes", extra || missing, true);
  splits[extra ? missing ? "both" : "blood" : "yrs"]++;
}
class Replica {
  js = new Y.Doc();
  b: bigint;
  r: bigint;
  constructor(id: number) {
    this.b = blood.open(id);
    this.r = rust.open(id);
    this.js.clientID = id;
  }
  close() { blood.close(this.b); rust.close(this.r); this.js.destroy(); }
  check(yrs = true) {
    const value = this.js.getText("body").toString();
    if (yrs) same("Rust text", dec.decode(rust.call(this.r, Op.Text)), value);
    same("Blood text", dec.decode(blood.call(this.b, Op.Text)), value);
    const sv = vector(Y.encodeStateVector(this.js));
    if (yrs) same("Rust vector", vector(rust.call(this.r, Op.Vector)), sv);
    same("Blood vector", vector(blood.call(this.b, Op.Vector)), sv);
  }
  apply(data: Uint8Array) {
    blood.call(this.b, Op.Apply, data);
    rust.call(this.r, Op.Apply, data);
    Y.applyUpdate(this.js, data);
    deliveries++;
  }
  edit(op: Op, index: number, count: number, str: string) {
    const text = this.js.getText("body");
    const sv = Y.encodeStateVector(this.js);
    const data = enc.encode(str);
    const b = blood.call(this.b, op, data, index, count);
    const r = rust.call(this.r, op, data, index, count);
    if (op === Op.Delete) same("delete update", ordered(b), ordered(r));
    else {
      same("edit update", b, r);
      same("local full", blood.call(this.b, Op.Full), rust.call(this.r, Op.Full));
    }
    if (op === Op.Delete) text.delete(index, count);
    else {
      if (op === Op.Set && text.length) text.delete(0, text.length);
      text.insert(Math.min(index, text.length), str);
    }
    const j = Y.encodeStateAsUpdate(this.js, sv);
    edits++;
    this.check();
    return [b, r, j];
  }
}

const json = (x: unknown) => enc.encode(JSON.stringify(x));
let xml = 0, positions = 0, pendingDifferences = 0, brokenSplits = 0, exactFull = 0, splitDifferences = 0;
function rich(random: (n: number) => number) {
  const author = new Y.Doc();
  author.clientID = 81;
  const root = author.getXmlFragment("xml");
  const quote = new Y.XmlElement("blockquote"), p = new Y.XmlElement("paragraph"), t = new Y.XmlText();
  root.push([quote]); quote.push([p]); p.push([t]);
  p.setAttribute("level", (1 + random(5)) as any);
  t.insert(0, `a😀bcde\u0301${random(100)}`);
  t.format(1, 4, {bold: {}});
  t.format(3, 3, {italic: {}});
  author.getMap("metadata").set("opaque", {enabled:true, values:[1, 1.25, null, "😀"]});
  author.getArray("binary").push([Uint8Array.of(0, 128, 255)]);
  const peer = new Replica(82);
  peer.apply(Y.encodeStateAsUpdate(author));
  const path = json([0, 0, 0]);
  const relay = new Y.Doc();
  Y.applyUpdate(relay, blood.call(peer.b, Op.Full));
  same("opaque map", JSON.stringify(relay.getMap("metadata").toJSON()), JSON.stringify(author.getMap("metadata").toJSON()));
  same("opaque bytes", relay.getArray("binary").get(0), author.getArray("binary").get(0));
  relay.destroy();
  function compare(op: Op, data: Uint8Array = empty, index = 0, n = 0) {
    const b = blood.call(peer.b, op, data, index, n);
    const r = rust.call(peer.r, op, data, index, n);
    same(Op[op], dec.decode(b), dec.decode(r));
    return b;
  }
  function read() {
    const tree = JSON.parse(dec.decode(compare(Op.Xml)));
    const leaf = tree[0].children[0].children[0];
    same("JS deltas", JSON.stringify(leaf.deltas), JSON.stringify(t.toDelta().map((d: any) => ({insert:d.insert, attrs:d.attributes}))));
    same("JS plain", dec.decode(compare(Op.Plain)), t.toDelta().map((d: any) => d.insert).join(""));
    xml++;
  }
  read();
  for (const parent of [[], [0], [0,0]]) {
    for (const [index, assoc] of [[0,-1], [1,0]] as const) {
      const pos = compare(Op.Relative, json(parent), index, assoc);
      same("container resolution", dec.decode(compare(Op.Resolve, pos)), JSON.stringify({path:parent,index,isText:false}));
      positions++;
    }
  }
  const cursors = [[0,-1], [0,0], [3,0], [t.length,0], [random(t.length),-1]].map(([i, assoc]) => {
    const pos = compare(Op.Relative, path, i, assoc);
    const resolved = JSON.parse(dec.decode(compare(Op.Resolve, pos)));
    same("cursor index", resolved.index, i);
    positions++;
    return pos;
  });
  const sv = Y.encodeStateVector(author);
  // The local insert is concurrent with a peer deletion in marked text.
  const insertArgs = json(["[0,0,0]", random(2) ? "🦀" : "è", "{}"]);
  const local = blood.call(peer.b, Op.XmlInsert, insertArgs, 0);
  same("concurrent XML insert", local, rust.call(peer.r, Op.XmlInsert, insertArgs, 0));
  t.delete(3, 1);
  peer.apply(Y.encodeStateAsUpdate(author, sv));
  Y.applyUpdate(author, local);
  read();
  for (const pos of cursors) {
    const resolved = JSON.parse(dec.decode(compare(Op.Resolve, pos)));
    const js = Y.createAbsolutePositionFromRelativePosition(Y.createRelativePositionFromJSON(JSON.parse(dec.decode(pos))), author);
    same("JS cursor", resolved.index, js?.index);
    positions++;
  }
  const beforeEmbed = Y.encodeStateVector(author);
  t.insertEmbed(t.length, {image:"peer.png"});
  peer.apply(Y.encodeStateAsUpdate(author, beforeEmbed));
  compare(Op.Xml);
  compare(Op.Plain);
  const restored = new Y.Doc();
  Y.applyUpdate(restored, blood.call(peer.b, Op.Full));
  const restoredText = ((restored.getXmlFragment("xml").get(0) as Yjs.XmlElement).get(0) as Yjs.XmlElement).get(0) as Yjs.XmlText;
  same("embed replay", JSON.stringify(restoredText.toDelta()), JSON.stringify(t.toDelta()));
  restored.destroy();
  peer.close(); author.destroy();

  const editor = new Replica(83);
  const doc = new Y.Doc();
  const fragment = doc.getXmlFragment("xml");
  const paragraph = {kind:"element", tag:"paragraph", attrs:{level:1+random(4)}, children:[
    {kind:"text", deltas:[{insert:"abc😀"},{insert:"def",attrs:{bold:{}}},{insert:"ghi"}]}
  ]};
  function change(op: Op, data: Uint8Array, index = 0, len = 0) {
    const b = blood.call(editor.b, op, data, index, len);
    const r = rust.call(editor.r, op, data, index, len);
    same(Op[op], b, r);
    Y.applyUpdate(doc, b);
    const tree = dec.decode(blood.call(editor.b, Op.Xml));
    same("XML edit", tree, dec.decode(rust.call(editor.r, Op.Xml)));
    const texts = fragment.toArray().map(el => (el as Yjs.XmlElement).toArray().map(t => (t as Yjs.XmlText).toDelta().map((d:any) => d.insert).join("")).join("")).filter(Boolean);
    same("XML apply", dec.decode(blood.call(editor.b, Op.Plain)), texts.join("\n"));
    same("XML state", vector(blood.call(editor.b, Op.Vector)), vector(Y.encodeStateVector(doc)));
    xml++;
  }
  change(Op.Replace, json(paragraph));
  change(Op.Attr, json(["[0]", "level", "7"]));
  change(Op.XmlInsert, json(["[0,0]", "🚀", "{}"]), 0);
  change(Op.Format, json(["[0,0]", '{"italic":{}}']), 3, 5);
  change(Op.XmlDelete, json([0,0]), 2, 1);
  change(Op.Nodes, json(["[]", JSON.stringify(paragraph)]), 1);
  change(Op.Children, json([]), 1, 1);
  same("GC checkpoint", blood.call(editor.b, Op.Full), rust.call(editor.r, Op.Full));
  change(Op.XmlInsert, json(["[0,0]", "e\u0301"]), 99);
  change(Op.Attr, json(["[0]", "level", "null"]));
  change(Op.Replace, json(paragraph));
  const from = [0, 1, 2, 3, 5, 6][random(6)]!;
  const to = 7 + random(5);
  change(Op.Format, json(["[0,0]", '{"italic":{}}']), from, to - from);
  change(Op.Format, json(["[0,0]", '{"bold":null}']), 5, 3);
  change(Op.XmlDelete, json([0,0]), 2, 7);
  // Past the end of a run with marks is its end, before the marks that close it.
  change(Op.Replace, json({kind:"element", tag:"paragraph", children:[{kind:"text", deltas:[{insert:"bold",attrs:{bold:{}}}]}]}));
  change(Op.XmlInsert, json(["[0,0]", "end"]), 3 + random(9));
  editor.close(); doc.destroy();
}

// yrs walks over the whole scalar but keeps the requested half-clock in its
// store. Compare the local result and check Blood's update on a fresh replica;
// replaying yrs's empty insert update would lose the inserted character.
function surrogateEdits() {
  for (const [op, index, len] of [[Op.Insert,2,0], [Op.XmlInsert,2,0], [Op.Format,1,1], [Op.Format,2,1],
    [Op.Delete,1,1], [Op.Delete,2,1], [Op.XmlDelete,1,1], [Op.XmlDelete,2,1]] as const) {
    const b = blood.open(11), r = rust.open(11), replica = rust.open(12);
    const xml = op >= Op.XmlDelete;
    const initial = xml ? json([{kind:"text",deltas:[{insert:"a😀bc"}]}]) : enc.encode("a😀bc");
    const base = blood.call(b, xml ? Op.Replace : Op.Set, initial);
    rust.call(replica, Op.Apply, base);
    const args = op === Op.Format ? json(["[0]",'{"bold":{}}']) : op === Op.XmlInsert ? json(["[0]","x"]) : op === Op.XmlDelete ? json([0]) : enc.encode("x");
    const u = blood.call(b, op, args, index, len);
    const rounded = rust.open(11);
    rust.call(rounded, xml ? Op.Replace : Op.Set, initial);
    // Check the wire clocks against a scalar-aligned yrs operation before
    // giving that update to a peer (yrs can panic on a half-clock).
    same("rounded update", u, rust.call(rounded, op, args, index === 2 ? 3 : index, index === 1 ? 2 : len));
    rust.close(rounded);
    rust.call(replica, Op.Apply, u);
    const read = xml ? Op.Xml : Op.Text;
    same("surrogate replay", blood.call(b, read), rust.call(replica, read));
    if (op === Op.Delete || op === Op.XmlDelete) {
      // yrs 0.21.3 traps on the half-surrogate delete, even on its own text.
      const value = dec.decode(blood.call(b, read));
      same("rounded delete", xml ? JSON.parse(value)[0].deltas[0].insert : value, index === 1 ? "abc" : "a😀c");
    } else {
      rust.call(r, xml ? Op.Replace : Op.Set, initial);
      rust.call(r, op, args, index, len);
      same("surrogate visible result", blood.call(b, read), rust.call(r, read));
    }
    blood.close(b); rust.close(r); rust.close(replica);
  }
}

function rejectUnchanged(h: bigint, data: Uint8Array) {
  const before = [Op.Full, Op.Vector, Op.Text].map(op => blood.call(h, op));
  blood.call(h, Op.Apply, data, 0, 0, true);
  for (const [i, op] of [Op.Full, Op.Vector, Op.Text].entries()) same(`rollback ${Op[op]}`, blood.call(h, op), before[i]);
  damaged++;
}
function hostile() {
  const h = blood.open(91);
  blood.call(h, Op.Set, enc.encode("abcd"));
  const max = [255,255,255,255,15];
  const prefix = [1,2,93,0,196,91,0,91,1,1,33]; // split and insert before the bad parent
  for (const data of [
    [...prefix,4,2,91,0,1,33,0], // the parent is neither a name nor an id
    [...prefix,4,1,1,97,1,33,1,91,1,0], // fails after creating a second root
    [1,1,93,0,132,91,...max,1,33,0], // no block can occupy clock u32::MAX
    [1,1,93,0,132,93,0,1,33,0], // self origin
    [1,1,93,0,68,93,1,1,33,0], // future right origin
    [1,1,93,0,4,0,93,0,1,33,0], // self parent
    [1,1,93,...max,4,1,0,1,33,0], // impossible next clock
    [0,1,91,1,...max,1], [1,...max,93,0], [0,1,91,...max],
    [1,1,93,0,8,1,0,1,117,...max,0], [1,1,93,0,8,1,0,1,118,...max,0],
  ]) rejectUnchanged(h, Uint8Array.from(data));
  blood.call(h, Op.Apply, Uint8Array.from([1,1,93,0,...prefix.slice(4),0]));
  same("edit after rollback", dec.decode(blood.call(h, Op.Text)), "a!bcd");
  // Wake a preexisting dependency then reject its transaction. Neither the
  // newly integrated blocks nor removals from the wait index can survive.
  const future = Uint8Array.of(1,1,94,1,132,94,0,1,121,0);
  blood.call(h, Op.Apply, future);
  const first = [1,1,94,0,132,91,3,1,120];
  rejectUnchanged(h, Uint8Array.from([...first,1,91,1,0]));
  blood.call(h, Op.Apply, Uint8Array.from([...first,0]));
  same("pending after rollback", dec.decode(blood.call(h, Op.Text)), "a!bcdxy");
  // Growing versions of a block that waits: a refused one leaves the last good one.
  const grown = (text: string) => [1,1,95,0,132,96,0,text.length,...enc.encode(text)];
  blood.call(h, Op.Apply, Uint8Array.from([...grown("p"),0]));
  rejectUnchanged(h, Uint8Array.from([...grown("pq"),1,91]));
  blood.call(h, Op.Apply, Uint8Array.from([...grown("pqr"),0]));
  blood.call(h, Op.Apply, Uint8Array.of(1,1,96,0,132,94,1,1,45,0));
  same("grown pending block", dec.decode(blood.call(h, Op.Text)), "a!bcdxy-pqr");
  for (const big of [[0,1,128,128,128,128,16,1,0,1], [1,1,128,128,128,128,16,0,4,1,1,97,1,33,0], [1,1,93,1,132,128,128,128,128,128,1,0,1,33,0]]) {
    const data = Uint8Array.from(big); // client ids over 32 bits
    rejectUnchanged(h, data);
    blood.call(h, Op.Merge, frame([data]), 0, 0, true);
  }
  blood.close(h);
}

function reversedChain() {
  // One independently authored insertion per client in reverse causal order.
  const count = 4096;
  const log: number[] = [128,32];
  const id = (x: number) => { if (x >= 128) log.push(128 | (x & 127)); log.push(x >= 128 ? x >> 7 : x, 0); };
  for (let client = count; client > 0; client--) {
    log.push(1); id(client);
    if (client > 1) { log.push(132); id(client - 1); }
    else log.push(4,1,4,...enc.encode("body"));
    log.push(1,97);
  }
  log.push(0);
  const peer = new Replica(count + 1);
  peer.apply(Uint8Array.from(log)); peer.check();
  same("reversed chain", peer.js.getText("body").length, count);
  peer.close();
}
// States that need more than three polite peers. JS decides what is right; yrs only counts
// where it has none of the defects named in `Yrs`.
type Edit = [Op, string | Uint8Array, number?, number?];
const made = (id: number, f: (d: Yjs.Doc) => void) => { const d = new Y.Doc(); d.clientID = id; f(d); return d; };
const after = (d: Yjs.Doc, f: () => void) => { const sv = Y.encodeStateVector(d); f(); return Y.encodeStateAsUpdate(d, sv); };
const sorted = (x: any): any => Array.isArray(x) ? x.map(sorted) : x?.constructor === Object ? Object.fromEntries(Object.keys(x).sort().map(k => [k, sorted(x[k])])) : x;
function node(n: any): any {
  if (n instanceof Y.XmlText) return { kind: "text", deltas: n.toDelta().map((d: any) => d.attributes ? { insert: d.insert, attrs: d.attributes } : { insert: d.insert }) };
  return { kind: "element", tag: n.nodeName, attrs: n.getAttributes(), children: nodes(n) };
}
// Damaged input can put text between elements, which no engine shows.
const nodes = (n: Yjs.XmlFragment) => n.toArray().filter(x => x instanceof Y.AbstractType).map(node);
const tree = (d: Yjs.Doc) => JSON.stringify(sorted(nodes(d.getXmlFragment("xml"))));
const view = (d: Yjs.Doc) => JSON.stringify(sorted([d.getText("body").toDelta(), d.getMap("map").toJSON(), d.getArray("arr").toJSON()])) + tree(d);
const load = (...updates: Uint8Array[]) => { const d = new Y.Doc(); for (const u of updates) Y.applyUpdate(d, u); return d; };

/** All the text and list items that honest peers wrote, in any place and runs. A damaged block
 *  writes a "!". It can also take the place of a value in a map, so those are left out. */
const letters = (v: string) => [...v.replace(/"[ak]\d":("!"|\d+|\[\]),?/g, "").replace(/"attr\w*":\{("[bi]":\{\},?)+\},|"insert":|[!{}[\]",:]/g, "")].sort().join("");

/** What each deleted unit was put between: later edits find their place by it, so joining deleted
 *  blocks must not lose it. And which units are collected, so have no place. */
function anchors(u: Uint8Array) {
  const out: unknown[] = [];
  for (const s of Y.decodeUpdate(u).structs) {
    if (s instanceof Y.GC) for (let k = 0; k < s.length; k++) out.push([s.id.client, s.id.clock + k]);
    if (!(s instanceof Y.Item) || !(s.content instanceof Y.ContentDeleted)) continue;
    for (let k = 0; k < s.length; k++) out.push([s.id.client, s.id.clock + k, k ? [s.id.client, s.id.clock + k - 1] : s.origin && [s.origin.client, s.origin.clock], s.rightOrigin && [s.rightOrigin.client, s.rightOrigin.clock]]);
  }
  return JSON.stringify(out);
}

/** Blood beside a JS document that gets the same updates. */
class Judge {
  js = made(50, () => {});
  b = blood.open(60);
  own: Uint8Array[] = [];
  constructor() { this.js.on("update", (u: Uint8Array, origin: unknown) => { if (origin !== "remote") this.own.push(u); }); }
  apply(u: Uint8Array, yrs: Yrs | null = null) {
    Y.applyUpdate(this.js, u, "remote");
    // JS deletes marks that lost their text, and tells its peers.
    for (const x of [u, ...this.own.splice(0)]) { blood.call(this.b, Op.Apply, x); yrs?.apply(x); }
  }
  edit([op, data, i, n]: Edit) { this.apply(blood.call(this.b, op, typeof data === "string" ? enc.encode(data) : data, i, n)); }
  check(damaged = false) {
    const { js, b } = this, clocks = vector(Y.encodeStateVector(js)), full = blood.call(b, Op.Full), again = blood.open(61);
    // A damaged block can name neighbors that contradict each other. Where the text around it goes
    // then depends on the order of delivery in JS too: ask for all of the text, not for its place.
    const own = damaged ? load(Y.encodeStateAsUpdate(js)) : js;
    const reads = (label: string, got: string, f: (d: Yjs.Doc) => string) => {
      if (damaged && letters(got) === letters(f(js))) return;
      same(label, damaged ? letters(got) : got, damaged ? letters(f(own)) : f(own));
    };
    blood.call(again, Op.Apply, full);
    for (const [label, h] of [["", b], ["reloaded ", again]] as const) {
      reads(`${label}text`, dec.decode(blood.call(h, Op.Text)), d => d.getText("body").toString());
      reads(`${label}xml`, JSON.stringify(sorted(JSON.parse(dec.decode(blood.call(h, Op.Xml))))), tree);
      same(`${label}clocks`, vector(blood.call(h, Op.Vector)), clocks);
    }
    reads("full in JS", view(load(full)), view);
    if (!damaged) same("neighbors", anchors(full), anchors(Y.encodeStateAsUpdate(js)));
    blood.close(again);
  }
  close() { blood.close(this.b); this.js.destroy(); }
}

const ids = (updates: Uint8Array) => {
  const out = new Set<string>();
  for (const [client, ranges] of Y.decodeUpdate(updates).ds.clients) for (const r of ranges) for (let k = 0; k < r.len; k++) out.add(`${client}:${r.clock + k}`);
  return out;
};
/**
 * yrs with the updates that `Judge` gets. It may lack a deletion for two reasons only:
 * `early`: the deleted text was not there yet. `collected`: the range starts at a block that yrs
 * has collected, and yrs skips all of it. It must have everything else, and delete nothing more.
 */
class Yrs {
  h = rust.open(62);
  may = new Set<string>();
  apply(u: Uint8Array) {
    const gone = new Set<string>();
    for (const x of Y.decodeUpdate(rust.call(this.h, Op.Full)).structs) if (x instanceof Y.GC) for (let k = 0; k < x.length; k++) gone.add(`${x.id.client}:${x.id.clock + k}`);
    rust.call(this.h, Op.Apply, u);
    const clocks = Y.decodeStateVector(rust.call(this.h, Op.Vector));
    for (const [client, ranges] of Y.decodeUpdate(u).ds.clients) for (const r of ranges) {
      if (r.clock + r.len > (clocks.get(client) ?? 0) || gone.has(`${client}:${r.clock}`)) for (let k = 0; k < r.len; k++) this.may.add(`${client}:${r.clock + k}`);
    }
  }
  check(js: Yjs.Doc) {
    same("yrs clocks", vector(rust.call(this.h, Op.Vector)), vector(Y.encodeStateVector(js)));
    const has = ids(rust.call(this.h, Op.Full)), want = ids(Y.encodeStateAsUpdate(js));
    for (const id of has) same(`yrs deleted ${id}`, want.has(id), true);
    const lost = [...want].filter(id => !has.has(id));
    // Without its deletion a type keeps its content, which JS has collected.
    const kept = lost.filter(id => { const [c, k] = id.split(":").map(Number); return !(Y.getItem(js.store, Y.createID(c!, k!)) instanceof Y.GC); });
    for (const id of kept) same(`yrs lost the deletion of ${id} for no known reason`, this.may.has(id), true);
    if (lost.length && !kept.length) same("yrs lost only what was collected", lost.some(id => this.may.has(id)), true);
    if (lost.length) return yrsLost++;
    same("yrs text", dec.decode(rust.call(this.h, Op.Text)), js.getText("body"));
    yrsSame++;
  }
  close() { rust.close(this.h); }
}
let yrsSame = 0, yrsLost = 0, wildEdits = 0;

function change(d: Yjs.Doc, r: (n: number) => number, emoji: boolean) {
  const s = () => (emoji ? ["a", "bc", "😀", "xyz", "é"] : ["a", "bc", "é", "xyz", "Q"])[r(5)]!;
  const text = (t: Yjs.Text) => {
    const n = t.length, k = r(10);
    if (k < 6 || !n) return t.insert(r(n + 1), s());
    const i = r(n);
    if (k < 9) t.delete(i, 1 + r(Math.min(n - i, 4)));
    else t.format(i, 1 + r(n - i), { [["b", "i"][r(2)]!]: r(3) ? {} : null });
  };
  const k = r(10), f = d.getXmlFragment("xml"), els = f.toArray() as Yjs.XmlElement[];
  if (k < 3) return text(d.getText("body"));
  if (k === 3) { const m = d.getMap("map"), key = `k${r(3)}`; return r(3) ? void m.set(key, r(4) ? r(100) : new Y.Array()) : m.delete(key); }
  if (k === 4) { const a = d.getArray("arr"); return r(3) || !a.length ? a.insert(r(a.length + 1), [r(50), "s"]) : a.delete(r(a.length), 1); }
  if (!els.length || (k === 5 && r(2))) {
    const p = new Y.XmlElement("p"), t = new Y.XmlText();
    f.insert(r(els.length + 1), [p]); p.insert(0, [t]); return t.insert(0, s());
  }
  if (k === 5 && r(2)) return f.delete(r(els.length), 1);
  const p = els[r(els.length)]!, kids = p.toArray();
  if (k === 6) return r(3) ? p.setAttribute(`a${r(2)}`, r(9) as any) : p.removeAttribute(`a${r(2)}`);
  if (k === 7 && !r(3)) return r(2) && kids.length ? p.delete(r(kids.length), 1) : p.insert(r(kids.length + 1), [new Y.XmlText("n")]);
  if (kids.length) text(kids[r(kids.length)] as Yjs.XmlText);
}

/** What three JS peers write, now and then in step with each other, and the peers. */
function history(r: (n: number) => number, emoji: boolean) {
  const peers = [3, 7, 5].map(id => made(id, () => {})), log: Uint8Array[] = [];
  for (const p of peers) p.on("update", (u: Uint8Array, origin: unknown) => { if (origin !== "remote") log.push(u); });
  for (let k = 6 + r(40); k; k--) {
    const p = peers[r(3)]!, q = peers[r(3)]!;
    change(p, r, emoji);
    if (!r(5) && q !== p) Y.applyUpdate(q, Y.encodeStateAsUpdate(p, Y.encodeStateVector(q)), "remote");
  }
  // The checkpoint of a peer, in which deleted content is collected.
  if (r(2)) log.splice(r(log.length + 1), 0, Y.encodeStateAsUpdate(peers[r(3)]!));
  return { peers, log };
}
const shuffle = (log: Uint8Array[], r: (n: number) => number) => { for (let i = log.length - 1; i > 0; i--) { const j = r(i + 1); [log[i], log[j]] = [log[j]!, log[i]!]; } };

// Each block names something that will never do. Peers 3 and 5 write what it waits for.
const bad = [
  [1,1,90,0,4,0,3,0,1,33,0], // often a parent that is no type
  [1,1,91,0,196,3,2,3,1,1,33,0], [1,1,92,0,196,5,1,5,1,1,33,0], // neighbors in the wrong order, or one and the same
  [1,1,93,0,196,3,3,5,3,1,33,0], // often of two sequences
  [2,1,95,0,132,94,0,1,33,1,94,0,132,95,0,1,33,0], // each waits for the other
  [1,1,96,0,132,3,150,1,1,33,0], // waits forever
].map(x => Uint8Array.from(x));
const hollow = Uint8Array.of(1,2,99,0,4,1,4,...enc.encode("body"),0,4,1,4,...enc.encode("body"),1,95,0);

function wild(r: (n: number) => number, { order = false, emoji = false, damage = false, edits = false }) {
  const { peers, log } = history(r, emoji);
  if (order) shuffle(log, r);
  if (damage) for (const x of bad) if (r(2)) log.splice(r(log.length + 1), 0, x);
  if (!r(4)) log.splice(r(log.length + 1), 0, hollow);
  const j = new Judge(), y = emoji || damage || edits ? null : new Yrs();
  for (const u of log) {
    j.apply(u, y);
    if (edits && !r(3)) {
      const n = j.js.getText("body").length;
      j.edit(r(3) ? [Op.Insert, ["x", "yz", "😀"][r(3)]!, r(n + 1)] : r(4) ? [Op.Delete, "", r(n + 1), r(4)] : [Op.Set, "new"]);
      wildEdits++;
    }
  }
  j.check(damage); y?.check(j.js);
  // An older JS peer catches up: Blood must give it what JS would.
  const old = Y.encodeStateAsUpdate(peers[0]!), sv = Y.encodeStateVector(load(old));
  const place = damage ? letters : (v: string) => v;
  same("diff", place(view(load(old, blood.call(j.b, Op.Diff, sv)))), place(view(load(old, Y.encodeStateAsUpdate(j.js, sv)))));
  j.close(); y?.close();
  // A JS peer that sets a mark that is set already, from inside an emoji, cuts the emoji in its
  // own copy and tells no one. With its checkpoint in the log there are two versions of the text,
  // and in JS too the order decides which one stays.
  const rough = (v: string) => place(emoji ? v.replaceAll("😀", "\ufffd\ufffd") : v);
  const h = blood.open(63), all = rough(view(load(Y.mergeUpdates(log))));
  for (const inputs of [log, [...log].reverse()]) {
    same("merge", rough(view(load(blood.call(h, Op.Merge, frame(inputs))))), all);
  }
  blood.close(h);
}

/** One JS document, or updates in this order: the same text, tree and clocks in Blood and JS. */
function agree(updates: Uint8Array[], text: string) {
  const j = new Judge();
  for (const u of updates) j.apply(u);
  same("expected text", j.js.getText("body"), text);
  j.check(); j.close();
}
const states: Record<string, () => void> = {
  "text beside collected text"() {
    const a = made(1, d => { const p = new Y.XmlElement("p"), t = new Y.XmlText(); d.getXmlFragment("xml").push([p]); p.push([t]); t.insert(0, "b"); t.insert(0, "a"); });
    const b = made(2, d => Y.applyUpdate(d, Y.encodeStateAsUpdate(a)));
    const u = after(b, () => { (b.getXmlFragment("xml").get(0) as any).get(0).insert(1, "X"); b.getText("body").insert(0, "typed"); });
    a.getXmlFragment("xml").delete(0, 1);
    agree([Y.encodeStateAsUpdate(a), u], "typed");
  },
  "deletion before its text"() {
    const a = made(1, d => d.getText("body").insert(0, "abc")), first = Y.encodeStateAsUpdate(a);
    const second = after(a, () => a.getText("body").insert(3, "def"));
    const c = made(3, d => Y.applyUpdate(d, Y.encodeStateAsUpdate(a)));
    const gone = after(c, () => c.getText("body").delete(1, 4));
    agree([gone, first, second], "af");
    agree([first, gone, second], "af");
    agree([gone, Uint8Array.of(0,1,1,1,0,1), second, first], "f");
  },
  "cut inside an emoji"() {
    const a = made(1, d => d.getText("body").insert(0, "a😀b")), t = a.getText("body"), base = Y.encodeStateAsUpdate(a);
    const inside = after(a, () => t.insert(2, "X")), half = after(a, () => t.delete(3, 1)), later = after(a, () => t.insert(4, "c"));
    agree([base, inside], "a\ufffdX\ufffdb");
    agree([base, inside, half, later], "a\ufffdXbc");
    agree([later, half, inside, base], "a\ufffdXbc");
    // Three parts of one block: deleted, kept, deleted, with cuts in two emoji.
    const b = made(1, d => d.getText("body").insert(0, "😀1😀2😀"));
    agree([Y.encodeStateAsUpdate(b), Uint8Array.of(0,1,1,2,1,2,4,3)], "\ufffd\ufffd\ufffd");
    const h = blood.open(1);
    for (const l of [[base, Y.encodeStateAsUpdate(a)], [Y.encodeStateAsUpdate(a), base]]) same("merge of a cut", load(blood.call(h, Op.Merge, frame(l))).getText("body"), load(...l).getText("body"));
    blood.close(h);
  },
  "good updates after a bad one"() {
    const log: Uint8Array[] = [], a = new Y.Doc(); a.clientID = 3; a.on("update", (u: Uint8Array) => log.push(u));
    const t = a.getText("body"); t.insert(0, "hello"); t.insert(5, " world"); t.insert(11, ".");
    const h = blood.open(1);
    for (const x of bad) {
      const j = new Judge(); for (const u of [x, x, ...log]) j.apply(u); j.check(true); j.close();
      const all = [...log, x], m = blood.call(h, Op.Merge, frame(all));
      same("checkpoint with a bad block", letters(view(load(m))), letters(view(load(...all))));
      const c = new Judge(); c.apply(m); c.check(true); c.close();
    }
    blood.close(h);
  },
  "waiting blocks do not pile up"() {
    const h = blood.open(1);
    const size = () => { for (const x of bad) blood.call(h, Op.Apply, x); return blood.call(h, Op.Full).length; };
    const once = size();
    const memory = blood.e.memory.buffer.byteLength;
    for (let k = 0; k < 2000; k++) same("the same bad updates", size(), once);
    same("memory for them", blood.e.memory.buffer.byteLength, memory);
    // A ring of a thousand clients, of which each waits for the next.
    const ring = [232, 7];
    for (let k = 1000; k > 0; k--) { const id = (x: number) => ring.push(128 | (x & 127), x >> 7, 0); ring.push(1); id(k + 200); ring.push(132); id(k % 1000 + 201); ring.push(1, 97); }
    blood.call(h, Op.Apply, Uint8Array.from([...ring, 0]));
    blood.call(h, Op.Insert, enc.encode("still here"));
    same("after a ring", dec.decode(blood.call(h, Op.Text)), "still here");
    blood.close(h);
  },
  "empty blocks"() {
    agree([hollow], "_");
    const h = blood.open(1), r = rust.open(5);
    same("merge of an empty block", load(blood.call(h, Op.Merge, frame([hollow, hollow]))).getText("body"), "_");
    // yrs writes one when it inserts inside an emoji.
    rust.call(r, Op.Set, enc.encode("a😀b")); rust.call(r, Op.Insert, enc.encode("x"), 2);
    const full = rust.call(r, Op.Full);
    agree([full], load(full).getText("body").toString());
    blood.close(h); rust.close(r);
  },
  "bytes after an update, empty deletions and XmlHook"() {
    const u = Y.encodeStateAsUpdate(made(1, d => d.getText("body").insert(0, "hi")));
    agree([Uint8Array.of(...u, 0), Uint8Array.of(0,1,1,2,0,0,1,0)], "hi");
    agree([Y.encodeStateAsUpdate(made(1, d => { d.getMap("map").set("h", new Y.XmlHook("hook") as any); d.getText("body").insert(0, "hi"); }))], "hi");
    const h = blood.open(1); blood.call(h, Op.Apply, u);
    same("bytes after a state vector", blood.call(h, Op.Diff, Uint8Array.of(0, 5)), blood.call(h, Op.Diff, Uint8Array.of(0)));
    blood.close(h);
  },
  "text at a mark goes before it, as in yrs"() {
    const u = Y.encodeStateAsUpdate(made(1, d => { d.getText("body").insert(0, "abcd"); d.getText("body").format(2, 2, { bold: true }); }));
    for (const i of [0, 1, 2, 3, 4]) {
      const [b, r] = [blood, rust].map(e => { const h = e.open(9); e.call(h, Op.Apply, u); const x = e.call(h, Op.Insert, enc.encode("X"), i); e.close(h); return x; });
      same(`insert at ${i}`, b, r);
    }
  },
  "marks and attributes are values"() {
    const both = (label: string, f: (e: Wasm, h: bigint) => Uint8Array) => {
      const [b, r] = [blood, rust].map(e => { const h = e.open(9), out = dec.decode(f(e, h)); e.close(h); return out; });
      same(label, b, r);
    };
    const link = json([{ kind: "text", deltas: [{ insert: "abcdef", attrs: { link: { href: "x", t: 1 } } }] }]);
    for (const m of ['{"link":{"t":1,"href":"x"}}', '{"link": {"href": "x", "t": 1.0}}', '{"link":{"href":"\\u0078","t":2,"t":1}}', '{"link":1.0}', '{"link":1e2,"link":null}'])
      both(m, (e, h) => { e.call(h, Op.Replace, link); const n = e.call(h, Op.Format, json(["[0]", m]), 1, 3).length; return enc.encode(n + dec.decode(e.call(h, Op.Xml))); });
    both("equal keys", (e, h) => { e.call(h, Op.Replace, enc.encode('[{"kind":"element","tag":"p","attrs":{"a":2,"a":1},"children":[{"kind":"text","deltas":[{"insert":"x","attrs":{"b":2,"b":1}}]}]}]')); return e.call(h, Op.Xml); });
    const values = [Uint8Array.of(1, 200), 2 ** 53, -(2 ** 60), 2 ** 63, 2 ** 64, -0, 1.5, 1e300, 3e9, 5n, NaN, { z: [1, null], a: { b: 2 } }];
    for (const v of values) { const u = Y.encodeStateAsUpdate(made(3, d => { const p = new Y.XmlElement("p"); d.getXmlFragment("xml").push([p]); p.setAttribute("v", v as any); })); both(`attribute ${v}`, (e, h) => { e.call(h, Op.Apply, u); return e.call(h, Op.Xml); }); }
    for (const s of ["\u00a0x\u3000", "\u2028y\u0085", "\ufeffz\t", " \v ", "\u200bq"]) { const u = Y.encodeStateAsUpdate(made(3, d => { const p = new Y.XmlElement("p"), t = new Y.XmlText(); d.getXmlFragment("xml").push([p]); p.push([t]); t.insert(0, s); })); both(`spaces ${JSON.stringify(s)}`, (e, h) => { e.call(h, Op.Apply, u); return e.call(h, Op.Plain); }); }
  },
  "many changes to one block"() {
    // Enough deletions in one update to split the block in one pass, then to join it again.
    const n = 600, d = made(1, d => d.getText("body").insert(0, "a😀bcd".repeat(n / 6))), t = d.getText("body"), base = Y.encodeStateAsUpdate(d);
    const odd = after(d, () => d.transact(() => { for (let i = n - 3; i >= 0; i -= 3) t.delete(i, 1); }));
    const j = new Judge(); for (const u of [base, odd]) j.apply(u); j.check();
    j.edit([Op.Insert, "mid", 100]); j.check(); j.edit([Op.Set, "x"]); j.check(); j.close();
    // Many cuts in a row of emoji, each inside a pair, then the rest of the text in one update.
    const e = made(2, d => d.getText("body").insert(0, "😀".repeat(60))), gone: number[] = [];
    for (let i = 1; i < 119; i += 3) gone.push(i, i % 2 ? 1 : 2);
    const k = new Judge(); k.apply(Y.encodeStateAsUpdate(e)); k.apply(Uint8Array.from([0, 1, 2, gone.length / 2, ...gone])); k.check();
    k.edit([Op.Insert, "x", 40]); k.apply(Uint8Array.of(0,1,2,1,0,120)); k.check(); k.close();
  },
};
const failures: string[] = [];
function attempt(name: string, f: () => void) {
  try { f(); } catch (e) { failures.push(`${name}: ${String(e).slice(0, 400)}`); }
}
surrogateEdits();
attempt("damaged updates", hostile);
reversedChain();
for (const [name, f] of Object.entries(states)) attempt(name, f);
const seeds = Number(arg("seeds", "100"));
for (const [name, options] of Object.entries({
  "histories in order": {}, "histories in any order": { order: true }, "histories with cut emoji": { order: true, emoji: true },
  "histories with bad blocks": { order: true, damage: true }, "histories with local edits": { edits: true, emoji: true },
})) attempt(name, () => {
  for (seed = 1; seed <= Math.ceil(seeds / 5); seed++) {
    let state = Math.imul(seed, 2654435761) | 1;
    const r = (n: number) => { state ^= state << 13; state ^= state >>> 17; state ^= state << 5; return (state >>> 0) % n; };
    for (let k = 0; k < 8; k++) r(2);
    wild(r, options);
  }
});
if (failures.length) throw Error(`${failures.length} failed\n${failures.join("\n")}`);
for (seed = 1; seed <= seeds; seed++) {
  let state = seed;
  const random = (n: number) => {
    state ^= state << 13; state ^= state >>> 17; state ^= state << 5;
    return (state >>> 0) % n;
  };
  const peers = [new Replica(10), new Replica(21), new Replica(32)];
  const a = peers[0]!;
  const base = a.edit(Op.Set, 0, 0, `a😀e\u0301${random(100)}z`);
  peers[1]!.apply(base[0]!); peers[2]!.apply(base[1]!);
  const log = [base[2]!];
  for (const peer of peers) {
    for (let k = 0; k < 2; k++) {
      const s = peer.js.getText("body").toString();
      const offsets = [0];
      for (const c of s) offsets.push(offsets.at(-1)! + c.length);
      const p = random(offsets.length);
      const i = offsets[p]!;
      const del = k === 1 && i < s.length && random(2) === 0;
      const n = del ? offsets[p + 1 + random(offsets.length - p - 1)]! - i : 0;
      const chunk = ["🚀", "Z", "a\u0308", "λ", "ab"][random(5)]!;
      const updates = peer.edit(del ? Op.Delete : Op.Insert, i, n, del ? "" : chunk);
      log.push(updates[random(3)]!);
    }
  }
  const batch = frame(log);
  const merged = blood.call(a.b, Op.Merge, batch);
  const reference = rust.call(a.r, Op.Merge, batch);
  merges++;
  if (Y.decodeUpdate(reference).ds.clients.size <= 1) { same("merge bytes", merged, reference); exact++; }
  else same("merge ordered", ordered(merged), ordered(reference));
  const all = [merged, reference, Y.mergeUpdates(log)];
  for (let i = 0; i < peers.length; i++) {
    const peer = peers[i]!;
    const j = 2 + 2 * ((i + 1) % peers.length);
    const prior = Y.decodeStateVector(Y.encodeStateVector(peer.js));
    const earlyDelete = [...Y.decodeUpdate(log[j]!).ds.clients].some(([client, ranges]) =>
      ranges.some(r => r.clock + r.len > (prior.get(client) ?? 0)));
    peer.apply(log[j]!); peer.apply(log[j]!); peer.apply(log[j - 1]!);
    const intermediate = dec.decode(rust.call(peer.r, Op.Text));
    const clocks = vector(Y.encodeStateVector(peer.js));
    peer.check(!earlyDelete);
    if (earlyDelete && Y.decodeUpdate(rust.call(peer.r, Op.Full)).structs.some(s => s.length === 0)) {
      // yrs 0.21.3 shortens partial pending deletes from the wrong side.
      // A split inside an emoji leaves an empty string and loses one clock.
      brokenSplits++;
    } else if (earlyDelete && intermediate !== peer.js.getText("body").toString()) {
      same("pending clocks", vector(rust.call(peer.r, Op.Vector)), clocks);
      pendingDifferences++;
    }
    peer.apply(all[i]!);
    peer.check();
    same("convergence", peer.js.getText("body"), a.js.getText("body"));
  }
  const fresh = new Replica(77);
  fresh.apply(merged);
  fresh.check();
  same("checkpoint", fresh.js.getText("body"), a.js.getText("body"));
  const sv = Y.encodeStateVector(fresh.js);
  fresh.apply(blood.call(a.b, Op.Diff, sv));
  const behind = new Replica(79);
  behind.apply(base[0]!);
  behind.apply(blood.call(a.b, Op.Diff, rust.call(behind.r, Op.Vector)));
  behind.check();
  same("diff replay", behind.js.getText("body"), a.js.getText("body"));
  behind.close();
  const rf = rust.call(a.r, Op.Full), bf = blood.call(a.b, Op.Full);
  // After concurrent deletes the two engines can squash adjacent tombstones
  // differently. Replay each checkpoint alone, not over an already synced doc.
  if (String(rf) === String(bf)) exactFull++;
  else if (!Y.decodeUpdate(rf).ds.clients.size) same("full", bf, rf);
  else if (String(ordered(bf)) !== String(ordered(rf))) { compareSplits(bf, rf); splitDifferences++; }
  for (const full of [rf, bf]) {
    const restored = new Replica(78);
    restored.apply(full);
    restored.check();
    same("full replay", restored.js.getText("body"), a.js.getText("body"));
    same("full clocks", vector(Y.encodeStateVector(restored.js)), vector(sv));
    restored.close();
  }
  fresh.check();
  const bad = merged.slice(0, random(merged.length));
  for (const [impl, h] of [[blood, fresh.b], [rust, fresh.r]] as const) impl.call(h, Op.Apply, bad, 0, 0, true);
  let rejected = false;
  try { Y.decodeUpdate(bad); } catch { rejected = true; }
  same("JS truncation", rejected, true);
  damaged++;
  // Mutate the first transaction after all seeded draws, keeping the original
  // operation sequence stable. Changed payload bytes may still be legal.
  const changed = base[0]!.slice();
  const mutation = seed % 6;
  if (mutation === 0) changed[1] = 127;
  else if (mutation === 1) changed[11] = 127;
  else if (mutation === 2) changed[4] = 31;
  else if (mutation === 3) changed[12] = 255;
  else if (mutation === 4) changed[0] = 2;
  else changed[12] = 65 + (seed % 26);
  if (mutation !== 5) rejectUnchanged(fresh.b, changed);
  else {
    const mutated = new Replica(99);
    mutated.apply(changed); mutated.check(); mutated.close(); damaged++;
  }
  fresh.close();
  for (const peer of peers) peer.close();
  if (seed % 10 === 1) rich(random);
}
console.log(`passed seeds=${seeds} edits=${edits} deliveries=${deliveries} merges=${merges} exactMerges=${exact} exactFull=${exactFull} splitDifferences=${splitDifferences} splits=${JSON.stringify(splits)} damaged=${damaged} xml=${xml} positions=${positions} yrsPendingDifferences=${pendingDifferences} yrsZeroLengthSplits=${brokenSplits} histories=${5 * Math.ceil(seeds / 5)} historiesEdits=${wildEdits} yrsSame=${yrsSame} yrsLostDeletions=${yrsLost}`);

if (process.argv.includes("--bench")) {
  const big = enc.encode("x".repeat((16 << 20) + 1));
  const writer = rust.open(37), reader = blood.open(38);
  const snapshot = rust.call(writer, Op.Set, big);
  blood.call(reader, Op.Apply, snapshot);
  if (!Buffer.from(blood.call(reader, Op.Full)).equals(Buffer.from(snapshot))) throw Error("16 MiB checkpoint");
  rust.close(writer); blood.close(reader);
  const source = rust.open(31);
  const large = rust.call(source, Op.Set, enc.encode("abcdefgh😀".repeat(100000)));
  const x = enc.encode("x");
  const batch = frame(Array.from({length: 1000}, (_, i) => rust.call(source, Op.Insert, x, 1000000 + i)));
  rust.close(source);
  for (const op of [Op.Insert, Op.Apply, Op.Merge]) {
    const times = [rust, blood].map(impl => {
      const samples: number[] = [];
      for (let k = 0; k < 7; k++) {
        const h = impl.open(1);
        const start = performance.now();
        if (op === Op.Insert) for (let i = 0; i < 10000; i++) impl.call(h, op, x, i);
        else impl.call(h, op, op === Op.Apply ? large : batch);
        samples.push(performance.now() - start);
        impl.close(h);
      }
      return samples.sort((a,b) => a-b)[3]!;
    });
    console.log(`${Op[op]} yrs=${times[0]!.toFixed(3)}ms Blood=${times[1]!.toFixed(3)}ms ratio=${(times[1]! / times[0]!).toFixed(2)}`);
  }
  for (const n of [1000, 30000, 200000]) benchRandom(n);
}

function benchRandom(n: number) {
  let state = 42;
  const random = (limit: number) => {
    state ^= state << 13; state ^= state >>> 17; state ^= state << 5;
    return (state >>> 0) % limit;
  };
  // Feed Yjs the same two-character insertions as text.insert(random, "ab")
  // in one transaction. Keep a packed list of neighbors so fixture generation
  // doesn't require 200,000 random walks across the JS linked list.
  const order = new Uint32Array(2 * n);
  const log: number[] = [];
  const put = (v: number) => { while (v >= 128) { log.push(128 | (v & 127)); v >>>= 7; } log.push(v); };
  put(1); put(n); put(7); put(0);
  for (let clock = 0; clock < 2 * n; clock += 2) {
    const i = random(clock + 1);
    log.push(4 | (i ? 128 : 0) | (i < clock ? 64 : 0));
    if (i) { put(7); put(order[i - 1]!); }
    if (i < clock) { put(7); put(order[i]!); }
    if (!clock) log.push(1, 4, ...enc.encode("body"));
    log.push(2, 97, 98);
    order.copyWithin(i + 2, i, clock);
    order[i] = clock; order[i + 1] = clock + 1;
  }
  put(0);
  const src = new Y.Doc();
  const t = src.getText("body");
  Y.applyUpdate(src, Uint8Array.from(log));
  src.clientID = 7;
  const full = Y.encodeStateAsUpdate(src);
  const blocks = src.store.clients.get(7)!.length;
  const base = t.toString();
  same("fixture length", base.length, n * 2);
  const updates: Uint8Array[] = [], positions: number[] = [];
  src.on("update", (u: Uint8Array) => updates.push(u));
  for (let i = 0; i < 1000; i++) {
    const p = random(t.length);
    positions.push(p); t.insert(p, "x");
  }
  const batch = frame(updates), x = enc.encode("x");
  // Reuse the same split runs as an XmlText. The first block names the
  // parent; all subsequent blocks inherit it through their origins.
  const container = new Y.Doc(); container.clientID = 8;
  container.getXmlFragment("xml").push([new Y.XmlText()]);
  const parent = Y.encodeStateAsUpdate(container);
  container.destroy();
  const root = Buffer.from(full).indexOf(Buffer.from([4,1,4,...enc.encode("body")]));
  if (root < 0) throw Error("missing text root");
  const xmlFull = Buffer.concat([Uint8Array.of(2), parent.slice(1,-1), full.slice(1,root+1), Uint8Array.of(0,8,0), full.slice(root+7)]);
  const path = json([0]), marks = json(["[0]",'{"bold":{}}']);
  const points = positions.slice(400,432).map(i => i % (base.length - 32));
  console.log(`inserts=${n} blocks=${blocks} bytes=${full.length}`);
  const results = [rust, blood].map(impl => {
    const samples: number[][] = [];
    for (let k = 0; k < 4; k++) {
      const h = impl.open(1);
      const start = performance.now();
      impl.call(h, Op.Apply, full);
      const loaded = performance.now();
      const checkpoint = impl.call(h, Op.Full);
      const encoded = performance.now();
      same("load", dec.decode(impl.call(h, Op.Text)), base);
      if (!k) {
        const restored = new Y.Doc(); Y.applyUpdate(restored, checkpoint);
        same("encoded text", restored.getText("body").toString(), base); restored.destroy();
      }
      const remote = performance.now();
      for (let i = 0; i < 200; i++) impl.call(h, Op.Apply, updates[i]!);
      const applied = performance.now();
      for (let i = 200; i < 400; i++) impl.call(h, Op.Insert, x, positions[i]!);
      const inserted = performance.now();
      impl.call(h, Op.Merge, batch);
      const merged = performance.now();
      for (const i of points) impl.call(h, Op.Delete, empty, i, 1);
      const deleted = performance.now();
      const value = dec.decode(impl.call(h, Op.Text));
      impl.close(h);
      const rich = impl.open(1);
      impl.call(rich, Op.Apply, xmlFull);
      const startXml = performance.now();
      const cursors = points.map(i => impl.call(rich, Op.Relative, path, i));
      const positioned = performance.now();
      const formats = points.map(i => impl.call(rich, Op.Format, marks, i, 1));
      const formatted = performance.now();
      impl.close(rich);
      const us = 1000 / points.length;
      if (k) samples.push([loaded-start, encoded-loaded, (applied-remote)*5, (inserted-applied)*5, merged-inserted,
        (deleted-merged)*us, (positioned-startXml)*us, (formatted-positioned)*us]);
      if (k === 3) return {value, cursors, formats, times: samples[0]!.map((_, j) => samples.map(s => s[j]!).sort((a,b) => a-b)[1]!)};
    }
    throw Error("no samples");
  });
  same("random edits", results[0]!.value, results[1]!.value);
  same("random positions", frame(results[0]!.cursors), frame(results[1]!.cursors));
  same("random formatting", frame(results[0]!.formats), frame(results[1]!.formats));
  for (const [i, name] of ["load ms", "encode ms", "remote us", "local us", "merge ms", "delete us", "position us", "format us"].entries()) {
    const [r, b] = results.map(x => x.times[i]!) as [number,number];
    console.log(`${n} ${name} yrs=${r.toFixed(3)} Blood=${b.toFixed(3)} ratio=${(b/r).toFixed(2)}`);
  }
  src.destroy();
}
