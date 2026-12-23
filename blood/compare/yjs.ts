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
  check() {
    const value = this.js.getText("body").toString();
    same("Rust text", dec.decode(rust.call(this.r, Op.Text)), value);
    same("Blood text", dec.decode(blood.call(this.b, Op.Text)), value);
    const sv = vector(Y.encodeStateVector(this.js));
    same("Rust vector", vector(rust.call(this.r, Op.Vector)), sv);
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
    [...prefix,4,0,91,0,1,33,0], // parent is text content, not a type
    [...prefix,4,1,1,97,1,33,1,91,2,0,1,1,0], // fails after creating a second root
    [1,1,93,0,196,91,0,91,0,1,33,0], // identical left and right
    [1,1,93,0,196,91,2,91,0,1,33,0], // reversed neighbors of a single string
    [1,1,93,0,132,91,...max,1,33,0], // no block can occupy clock u32::MAX
    [2,1,93,0,132,94,0,1,33,1,94,0,132,93,0,1,33,0], // cyclic origins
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
  rejectUnchanged(h, Uint8Array.from([...first,1,91,1,0,1,0]));
  blood.call(h, Op.Apply, Uint8Array.from([...first,0]));
  same("pending after rollback", dec.decode(blood.call(h, Op.Text)), "a!bcdxy");
  const emoji = blood.open(95);
  blood.call(emoji, Op.Set, enc.encode("abc😀z"));
  rejectUnchanged(emoji, Uint8Array.of(0,1,95,2,0,1,3,1)); // second delete splits a surrogate
  blood.call(emoji, Op.Apply, Uint8Array.of(1,1,96,0,132,97,0,1,33,0));
  rejectUnchanged(emoji, Uint8Array.of(1,1,97,0,132,96,0,1,33,0));
  blood.close(emoji);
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
surrogateEdits();
hostile();
reversedChain();
const seeds = Number(arg("seeds", "100"));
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
    same("early delivery vs yrs", dec.decode(blood.call(peer.b, Op.Text)), intermediate);
    const clocks = vector(Y.encodeStateVector(peer.js));
    same("intermediate clocks", vector(blood.call(peer.b, Op.Vector)), clocks);
    if (earlyDelete && Y.decodeUpdate(rust.call(peer.r, Op.Full)).structs.some(s => s.length === 0)) {
      // yrs 0.21.3 shortens partial pending deletes from the wrong side.
      // A split inside an emoji leaves an empty string and loses one clock.
      brokenSplits++;
    } else if (earlyDelete && intermediate !== peer.js.getText("body").toString()) {
      same("pending clocks", vector(rust.call(peer.r, Op.Vector)), clocks);
      pendingDifferences++;
    }
    else peer.check();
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
console.log(`passed seeds=${seeds} edits=${edits} deliveries=${deliveries} merges=${merges} exactMerges=${exact} exactFull=${exactFull} splitDifferences=${splitDifferences} splits=${JSON.stringify(splits)} damaged=${damaged} xml=${xml} positions=${positions} yrsPendingDifferences=${pendingDifferences} yrsZeroLengthSplits=${brokenSplits}`);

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
