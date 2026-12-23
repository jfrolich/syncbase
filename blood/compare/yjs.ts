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
const cap = 4 << 20;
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
  editor.close(); doc.destroy();
}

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
  else if (String(ordered(bf)) !== String(ordered(rf))) splitDifferences++;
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
  fresh.close();
  for (const peer of peers) peer.close();
  if (seed % 10 === 1) rich(random);
}
console.log(`passed seeds=${seeds} edits=${edits} deliveries=${deliveries} merges=${merges} exactMerges=${exact} exactFull=${exactFull} splitDifferences=${splitDifferences} damaged=${damaged} xml=${xml} positions=${positions} yrsPendingDifferences=${pendingDifferences} yrsZeroLengthSplits=${brokenSplits}`);

if (process.argv.includes("--bench")) {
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
}
