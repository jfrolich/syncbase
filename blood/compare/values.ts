/** bun blood/compare/values.ts --rust <rust.wasm> --blood <blood.wasm> --seeds 20000 */
import { arg, Engine, frame, IDS, keyed, MODELS, rng, row, same, utf8, value, W } from "./shared";
import { epochProgram, misshapen, numberTexts } from "./programs";

const rust = new Engine("rust", arg("rust")), blood = new Engine("blood", arg("blood"));
const seeds = Number(arg("seeds", "200"));
const ops = ["values", "json", "merges", "frames", "crdt", "unicode", "tokenize", "indexes", "wire", "logs", "fractional", "utf16", "mutations", "commands", "compact", "declarative", "migrations", "takeovers", "walBatches", "epochPrograms"];
const counts: Record<string, number> = { rejected: 0 };
let seed = 0;
function check(op: number, data: Uint8Array) {
  try {
    const a = rust.values(op, data), b = blood.values(op, data);
    same(`seed ${seed}, op ${op}`, a, b);
    const name = typeof a === "number" ? "rejected" : ops[op]!;
    counts[name] = (counts[name] ?? 0) + 1;
  } catch (err) {
    console.error(`seed ${seed}, op ${op}, input ${Buffer.from(data.subarray(0,512)).toString("hex")}`);
    throw err;
  }
}

const special = [0, -0, 1, 1e21, 1e-5, 1e-6, 1e16, 5e-324, Number.MAX_VALUE, 2 ** 63, -(2 ** 63),
  1000000000000000.25, Infinity, -Infinity, NaN];
const json = ["-0", "01", "1.", "[]", "0.0", "1e400", "1e-400", "1e9999999999999", "18446744073709551615",
  "-9223372036854775809", "123456789012345678901234567890.0001", '"\\ud800"', '"\\udc00"', '"\\ud83d\\ude00"',
  '{"\\ud800":1}', '{"z":1,"a":2,"\\u0061":3}', '[1e-5,1e-6,1e16,1.0,1,-0,18446744073709551615]',
  JSON.stringify("\u0000\b\f\t\n\r\u001fİstanbul ΟΔΟΣ \u007f\u0080\u07ff\u0800\uffff😀"),
  ...[127, 128].map(n => "[".repeat(n) + "0" + "]".repeat(n))];
for (const s of json) {
  check(1, utf8(s));
  check(0, new W().u8(6).str(s).u8(0).done());
}
for (const x of special) check(0, new W().u8(3).num(8, (d, a) => d.setFloat64(a, x, true)).u8(2).u64(1).done());

for (const [op, data] of numberTexts()) check(op, data);
const words = ["lower", "MiXeD", "İstanbul", "ΟΔΟΣ", "ΣΣ", "Σ́Σ", "中文", "𐐀", "😀", "\0", "123", "\ue000"];
for (let cp = 0; cp < 0x110000; cp += 4096) {
  let s = "";
  for (let i = cp; i < cp + 4096; i++) if (i < 0xd800 || i >= 0xe000) s += String.fromCodePoint(i);
  check(5, utf8(s));
  check(11, utf8(s));
}
// Small SBW1 fixtures: counts fit in one byte; include raw invalid encodings separately.
function wire(v: unknown) {
  const w = new W().raw(utf8("SBW\x01"));
  const str = (s: string) => { const b = utf8(s); if (b.length >= 128) throw Error("long fixture"); w.u8(b.length).raw(b); };
  function write(x: unknown) {
    if (x === null) w.u8(0);
    else if (x === undefined) w.u8(1);
    else if (typeof x === "boolean") w.u8(x ? 3 : 2);
    else if (typeof x === "number") {
      if (x === (x | 0)) w.u8(4).u32(x);
      else w.u8(5).num(8,(d,a)=>d.setFloat64(a,x,true));
    } else if (typeof x === "string") { w.u8(6); str(x); }
    else if (x instanceof Uint8Array) w.u8(7).u8(x.length).raw(x);
    else if (Array.isArray(x)) { w.u8(8).u8(x.length); x.forEach(write); }
    else { const entries = Object.entries(x as object); w.u8(9).u8(entries.length); for (const [k,y] of entries) { str(k); write(y); } }
  }
  write(v);
  return w.done();
}
function logs(codec: string, states: Uint8Array[]) {
  const w = new W().str(codec).u8(states.length);
  for (const s of states) w.bytes(s);
  return w.done();
}
for (const depth of [512,513]) check(8, utf8("SBW\x01"+"\x08\x01".repeat(depth)+"\x00"));
// Numeric logs may reverse fields, include extensions, or shadow a field.
for (const state of [
  wire({n:{b:1.5},p:{a:Infinity,c:NaN}}), wire({p:{a:42},ignored:["x"],n:{}}),
  wire({p:{},n:{bad:false}}), wire({n:{},other:{}}),
  new W().raw(utf8("SBW\x01\x09\x03\x01p\x00")).raw(wire({n:{},p:{x:1}}).subarray(6)).done(),
]) check(9,logs("pn_counter",[state]));
const bounds = ["", "", "Zz", "a0", "a0V", "a0W", "a1", "az", "b00", "A"+"0".repeat(26)+"1", "z".repeat(27), "a00", "☃"];
function indexed(text: string, n: Uint8Array, name: string) {
  return new W().str(name).u64(1).u8(0).u64(1).u64(1).u32(0).u32(3)
    .str("body").u64(1).u8(0).u8(4).str("hello").str("n").u64(1).u8(0).raw(n)
    .str("title").u64(1).u8(0).u8(4).str(text).done();
}
for (seed = 1; seed <= seeds; seed++) {
  const r = rng(seed);
  const bits = new W().u32(r.int(2 ** 32)).u32(r.int(2 ** 32)).done();
  const x = new DataView(bits.buffer).getFloat64(0, true);
  const pair = new W().u8(3).raw(bits);
  value(pair, r);
  check(0, pair.done());
  const other = new W();
  value(other, r);
  check(0, other.u8(r.pick([2, 3])).raw(bits).done());
  const j = utf8(`{"z":${r.pick(json)},"a":[${x},${r.int(20)}],"z":${x}}`);
  check(1, j);
  check(1, utf8(`${r.int(1e9)}.${r.int(1e9)}e${r.int(700) - 350}`));
  const a = row(r), b = row(r);
  const merge = new W().raw(a).raw(b).done();
  check(2, merge);
  const rows = frame([a, b, row(r)].map(state => keyed(r.pick(MODELS), r.pick(IDS), state)));
  check(3, rows);
  const op = r.int(4), damaged = [pair.done(), j, merge, rows][op]!;
  const at = r.int(damaged.length);
  damaged[at]! ^= 0xff;
  check(op, r.int(2) ? damaged : damaged.slice(0, at));
  // Test insertion directly: merge_from's final retain can hide a covered update.
  const covered = r.int(3);
  const crdt = new W().u64(covered).str("base").u32(0).u64(0).str("").u32(6);
  for (const seq of [covered, covered + 1, covered + 1, r.int(5), r.int(5), r.int(5)]) {
    crdt.u64(seq).bytes(Uint8Array.of(r.int(2)));
  }
  check(4, crdt.done());
  const text = Array.from({length:r.int(12)}, () => r.pick(words)).join(r.pick([" ", "-", "", "\0"]));
  check(6, new W().str(text).str(r.pick([text, r.pick(words), "Σ ", "lower lower"])).u8(r.int(2)).done());
  const name = r.pick(["__ordx:both", "__ord:n", "__ft:title", "eq", "missing"]);
  check(7, seed % 3 ? indexed(seed % 101 ? text : "😀".repeat(1024), new W().u8(r.pick([2,3])).raw(bits).done(), name) : new W().str(name).raw(a).done());
  const raw = wire({a:[null,true,false,undefined,x,bits,text],b:undefined});
  check(8,raw);
  raw[4+r.int(raw.length-4)]! ^= 255;
  check(8,raw);
  const codec = r.pick(["pn_counter", "lww_set", "fractional_order"]);
  const id = r.pick(["9", "42", "01", "4294967295", ...words]);
  const states = Array.from({length:3}, (_,i) => {
    const left = { [id]: r.int(4), [r.pick(words)]: r.int(4) }, right = { [id]: r.int(4) };
    return wire(codec === "pn_counter" ? {p:left,n:right} : codec === "lww_set" ? {adds:left,removes:right} :
      {positions:{[id]:{key:i ? "😀" : "\ue000", ts:2},[r.pick(words)]:{key:r.pick(bounds),ts:r.int(3)}}});
  });
  check(9,logs(codec,states));
  check(9,logs(codec,states.reverse()));
  check(9,logs(codec,[states[0]!,raw]));
  check(10,new W().str(r.pick(bounds)).str(r.pick(bounds)).u8(r.int(12)).done());
  const writes = new W().raw(a).u64(r.int(6)).u8(4);
  for (let i=0;i<4;i++) {
    const tag=r.int(5);
    writes.u8(tag).str(r.pick(["n","body","title"]));
    value(writes,r);
    writes.u8(r.int(3));
    if (tag>=3) writes.bytes(bits);
    if (tag===4) writes.u64(r.int(5));
  }
  check(12,writes.done());
  const commands = new W().raw(b).u64(r.int(7)).u8(3);
  for (const cmd of ["append", "append", seed%17 ? "append" : "unknown"]) commands.u8(5).str(cmd).u8(4).str(r.pick(words)).u8(0);
  check(13,commands.done());
  const checkpoint = seed%2 ? wire(codec === "pn_counter" ? {p:{base:9},n:{}} : codec === "lww_set" ? {adds:{base:9},removes:{}} : {positions:{base:{key:"a0",ts:9}}}) : new Uint8Array();
  const compact = new W().str(seed%7 ? `\u2003${codec.toUpperCase().replaceAll("_","-")} ` : "unknown").u64(0).bytes(checkpoint).u32(3);
  for (const state of states) compact.u64(r.int(3)).bytes(state);
  check(14,compact.done());
  const kind = r.pick(["increment","append","set","setAdd","setRemove","serverOnly"]);
  const toKind = r.pick(["string","int","float","bool"]);
  const schema = JSON.stringify({irVersion:seed%53 ? 1 : 2, schemaVersion:3, schemaHash:"v3",
    models:[{name:"m",loadStrategy:"instant",syncGroups:["x:{n}","{missing}","{{n}}", "汉{bad-key}"],
      fields:[{name:"n",kind:"int",indexed:false,optional:true}],crdtFields:[{name:"f",codec}]}],
    commands:[{name:"cmd",model:"m",payload:[],op:{kind,field:"n",byPayloadField:"value",fromPayloadField:"value"}}],
    migrations:[{fromVersion:1,toVersion:2,steps:[
      {kind:"addField",model:"m",field:"new",defaultValue:[id,1]},
      {kind:"renameField",model:"m",from:"title",to:"n"},
      {kind:"dropField",model:"m",field:"body"},
      {kind:"castField",model:"m",field:"n",toKind},
      {kind:"renameModel",from:"m",to:"dest"}]},
      {fromVersion:2,toVersion:3,steps:[{kind:"reindex",model:"dest"},
        {kind:"recomputeSyncGroups",model:"dest",templates:["t:{id}","{n}","{missing}","", "{new}"]},
        {kind:"dropModel",model:seed%19 ? "other" : "dest"}]}]});
  const js = ["null", "0", "1.0", "1", "-0.0", "1e20", "18446744073709551615", "true", "[]", "[1]", "[1,1.0,1,null]", "{}", '" 1.5 "', JSON.stringify(text)];
  check(15,new W().str(schema).str(`{"n":${r.pick(js)}}`).str(seed%13 ? `{"value":${r.pick(js)}}` : "{}").done());
  const mig = new W().str(schema).raw(a).u8(r.int(2)).str("title");
  value(mig,r);
  mig.u8(0).u8(3).str(r.pick(["title","body","f"])).u8(0).u8(0).bytes(bits);
  check(16,mig.done());

  const base = {model:"m",id};
  const tagged = r.pick([{t:"Null"},{t:"I64",v:-2},{t:"String",v:text},{t:"F64",v:1e21},
    {t:"Bool",v:true},{t:"Bytes",v:[...bits]},{t:"Json",v:r.pick(js)}]);
  const walOp = r.pick([{...base,op:"put",fields:{x:tagged}}, {...base,op:"patch",fields:{n:tagged},sync_groups:["g"]},
    {...base,op:"delete"}, {...base,op:"command",name:"append",payload:tagged},
    {...base,op:"crdtUpdate",field:"body",update:[...bits]}, {...base,op:"crdtCheckpoint",field:"body",checkpoint:[...bits],covered_seq:2},
    {...base,op:"batch",ops:[{...base,op:"delete"},{...base,op:"put",fields:{a:tagged}}]}]);
  const batch = utf8(JSON.stringify({batchId:`b${seed}`,batchNum:1,epoch:1,firstSeq:1,lastSeq:1,
    events:[{seq:1,clientEventId:id,op:walOp,...(seed%2 ? {partitionId:"p",coalescedClientEventIds:[id],syncGroups:["g"]} : {})}]}));
  check(18,batch);
  check(18,batch.subarray(0,r.int(batch.length)));
  check(18,utf8(misshapen(JSON.parse(new TextDecoder().decode(batch)),r)));
  check(15,new W().str(misshapen(JSON.parse(schema),r)).str('{"n":1}').str('{"value":2}').done());
  check(19,epochProgram(seed));
  const flags=r.int(16), n=r.int(5);
  check(17,new W().u8(flags).u8(n).u8(r.int(n+1)).bytes(batch).done());
  if (flags&1) counts.lostBatch=(counts.lostBatch??0)+1;
  if (flags&4) counts.lostManifest=(counts.lostManifest??0)+1;
  counts.rivalWrites=(counts.rivalWrites??0)+n+1;
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(counts));

if (process.argv.includes("--bench")) {
  // End-to-end Wasm calls, including the identical input and result copies.
  const text = "Priority issue reported by customer 44 click here to reproduce ".repeat(8);
  const writes = new W().raw(row(rng(1))).u64(6).u8(12);
  for(let i=0;i<12;i++) writes.u8(1).str(`field${i}`).u8(4).str(`update${i}`).u8(0);
  for (const [op,data] of [
    [7,indexed("Priority issue reported by customer 44",new W().u8(2).u64(42).done(),"__ordx:both")],
    [6,new W().str(text).str("priority cust").u8(1).done()],
    [9,logs("pn_counter",Array.from({length:24},(_,i)=>wire({p:{["client"+(i%5)]:i},n:{other:i%2}})))],
    [12,writes.done()],
  ] as const) {
    check(op,data);
    const ms = [rust,blood].map(engine=>{
      const times=[];
      for(let j=0;j<7;j++) {
        const start=performance.now();
        for(let i=0;i<1500;i++) engine.values(op,data);
        times.push((performance.now()-start)/1.5);
      }
      return times.sort((a,b)=>a-b)[3]!;
    });
    console.log(`${ops[op]} rust ${ms[0]!.toFixed(2)} us blood ${ms[1]!.toFixed(2)} us ratio ${(ms[1]!/ms[0]!).toFixed(2)}`);
  }
}
