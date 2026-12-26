/** bun compare/engine.ts --rust rust.wasm --blood trial.wasm --seeds 20000 [--live no]: without live queries */
import { arg, Engine, frame as rowsFrame, keyed, reclaimedEarlier, rid, rng, type Rng, row, same, W } from "./shared";
import { misshapen, routed } from "./programs";
import { cachedReads, editOverReplaced, failedCommits, flushCursor, histories, keptFooters, lateAnswers, lateSaves, loggedCommands, refusedSave, oddPages, refusedLoads, reusedImport, startedOver } from "./histories";
import { liveHistories, manyRemote, manyWritten, repeatedKey, repeatedResult, unknownInBatch } from "./live_histories";
import { applyCrdtDelta, type LiveResult, type LiveUpdateHeader } from "../../packages/client/src/host";
import { decodeUpdateFrame, encodeRow } from "../../packages/client/src/row-codec";
import type { RowState } from "../../packages/client/src/types";

const rust = new Engine("Rust", arg("rust")), blood = new Engine("Blood", arg("blood"));
const seeds = Number(arg("seeds", "200"));
const live = arg("live", "yes") !== "no";
const counts: Record<string, number> = {};
function count(name: string, n = 1) { counts[name] = (counts[name] ?? 0) + n; }
function check(seed: number, kind: string, op: number, bytes: Uint8Array) {
  const a = rust.engine(op, bytes), b = blood.engine(op, bytes);
  same(`seed ${seed} ${kind}`, a, b);
  if (typeof a === "number" && kind !== "truncated" && kind !== "misshapen") throw Error(`seed ${seed}: invalid ${kind} fixture`);
  count(kind);
}

/** The id of a local write, seldom one that no row may have. */
const asked = (r: Rng, id: string) => (r.int(20) ? id : r.pick([id.toUpperCase(), "a", "", id.replaceAll("-", ""), `${"😀".repeat(70)}`, id.replace("-", "0")]));

function mutation(r: Rng, id: string) {
  const base = { model: "m", id };
  const payload = { t: "String", v: r.pick(["", "word", "😀", "İΣ", "\0"]) };
  const fields = {title: payload};
  const patch = { ...base, op: "patch", fields };
  const command = { ...base, op: "command", name:"append", payload };
  return r.pick([
    {...base, op:"put", fields, sync_groups:["g"]}, patch, {...base,op:"delete"}, command,
    {...base, op:"crdtUpdate",field:"body", update:[1,r.int(256)]},
    {...base, op:"crdtUpdate",field:r.pick(["title","gone"]), update:[1]}, {...base, op:r.pick(["put","patch"]), fields:{body:payload}},
    {...base, op:"crdtCheckpoint",field:"body",checkpoint:[0],covered_seq:r.int(6)},
    {...command,name:"unregistered"}, {...base, op:"batch",ops:[patch, command],sync_groups:["a"]},
    {...base, op:"batch",ops:[command, {...patch,id:asked(r,rid("other"))}]},
  ]);
}

function overlay(r: Rng) {
  const w = new W().raw(row(r)).u8(16);
  for (let i=0;i<16;i++) {
    const code = i < 2 ? 0 : r.pick([0,0,0,1,1,2,3,4,5]);
    const id = code===5 ? rid(r.pick(["a","b","c"])) : r.pick(["a","b","c"]), refused = r.int(8)===0;
    w.u8(code).u64(r.int(8)).str(id).u8(Number(refused));
    if (!code) w.str(JSON.stringify(routed(r,mutation(r,asked(r,rid(r.pick(["a","b","c"])))),12)));
    count(["push","rebase","clear","drop","reindex","replay"][code]!);
  }
  return w.done();
}

type Image = Map<string, Uint8Array>;
function restore(engine: Engine, image: Image) {
  engine.objects.clear();
  for (const [key, bytes] of image) engine.objects.set(key, bytes);
}

// Contents of the immutable files need not have identical LZ4 block sizes.
// Compare logical metadata, then check each file by reading it in both engines.
function logicalManifest(b: Uint8Array | number) {
  if (typeof b === "number") throw Error("manifest read failed");
  return JSON.stringify(JSON.parse(new TextDecoder().decode(b)), (key,value) =>
    ["footer","byteSize"].includes(key) ? undefined : value);
}

function history(seed: number, r: Rng) {
  const engines = [rust,blood];
  const images: Image[][] = [[],[]];
  const opened = engines.map((e) => { e.objects.clear(); return e.instance()!; });
  const ids = ["a", "b", "c", "😀"].map(rid), a = ids[0]!, draft = "draft";
  let head = 0, step = 0;
  const failures = rng(seed^0x5ab313);
  function run(name: string, code: number, input = new W(), fault = -1) {
    const label = `seed ${seed} step ${++step} ${name}`;
    if (fault<0 && failures.int(8)===0) fault=1+failures.int(4);
    const writes: string[][] = [[],[]];
    const answer = opened.map((instance, i) => {
      const e = engines[i]!;
      e.beforeWrite = key => { writes[i]!.push(key); return writes[i]!.length !== fault; };
      if (seed % 31 === 1) e.afterWrite = () => images[i]!.push(new Map(e.objects));
      try { return instance.step(code, input.done()); }
      finally { delete e.beforeWrite; delete e.afterWrite; }
    });
    if (reclaimedEarlier(code,answer[0],answer[1])) count("reclaimedEarlier");
    else same(label,answer[0],answer[1]);
    same(`${label} write order`,JSON.stringify(writes[0]),JSON.stringify(writes[1]));
    if (fault>0 && fault<=writes[0]!.length) count(`fail:${writes[0]![fault-1]!.startsWith("@") ? writes[0]![fault-1] : "object"}`);
    count(name + (typeof answer[0]==="number" ? ":error" : ""));
    const state = opened.map(x=>x.step(0));
    same(`${label} state`,state[0],state[1]);
    if (!(state[0] instanceof Uint8Array)) throw Error(`${label} invalid state`);
    head = Number(new DataView(state[0].buffer).getBigUint64(0,true));
    if (step%5===0) same(`${label} manifest`,logicalManifest(opened[0]!.step(24)),logicalManifest(opened[1]!.step(24)));
    if (step%11===0) {
      const reports = opened.map(x=>x.step(28));
      same(`${label} check`,reports[0],reports[1]);
      if (typeof reports[0]==="number") throw Error(`${label} store check failed`);
      count(reports[0]!.length===1 ? `check:rule${reports[0]![0]}` : "check");
    }
  }
  function send(op: object, eventId: string, fault=-1) {
    const seq = head+1;
    const event = {seq,clientEventId:eventId,op,partitionId:r.pick(["p0","p1",undefined])};
    const batch = {events:[event,event,{...event,seq:seq-1}],headSeq:seq,rejected:[{clientEventId:"rejected",reason:"no"}]};
    run("server",2,new W().str(JSON.stringify(batch)),fault);
  }
  const title = {t:"String",v:`title ${seed}`}, put = {model:"m",id:a,op:"put",fields:{title}};
  const key = () => new W().str("m").str(r.pick(ids));
  const local = (id: string) => run("local",1,new W().str(id).str(JSON.stringify(routed(r,mutation(r,asked(r,r.pick(ids))),9))));
  const hydrate = () => rowsFrame(ids.map(id=>keyed("m",id,row(r))));
  if (seed%7===0) {
    run("emptyName",5,new W().str("").u8(0));
    run("missingDraft",7,new W().str(draft));
    run("brokenImport",23,new W().bytes(Uint8Array.of(1,2,3)).str("bad"));
    run("brokenFrame",3,new W().bytes(Uint8Array.of(1,0,0,0)).u64(42));
  }
  run("replica",9,new W().u8(seed%2));
  run("commit",4,new W().str("commit").str(JSON.stringify(put)));
  local("ack"); local("rejected"); local("keep");
  run("fork",5,new W().str(draft).u8(seed%2));
  run("draft",6,new W().str(draft).str("draft").str(JSON.stringify(mutation(r,a))));
  send(put,"ack",seed%11===0 ? 1+r.int(2) : -1);
  run("hydrate",3,new W().bytes(hydrate()).u64(head),seed%13===0 ? 1+r.int(2) : -1);
  run("promote",7,new W().str(draft));
  run("partial",25,new W().str("slice"));
  run("startFlush",16,new W().u8(0));
  if (seed%2) run("warm",29,new W().str("m").str(a));
  run("step",17,new W().u64(1));
  send(mutation(r,a),"other");
  if (seed%3===0) run("abandon",18);
  for(let i=0;i<3;i++) run("step",17,new W().u64(r.int(4)));
  run("flush",11,new W(),seed%17===0 ? 1+r.int(4) : -1);
  for(let i=0;i<6;i++) {
    const id=r.pick(ids);
    switch(r.int(18)) {
      case 0: local("later"); break;
      case 1: run("checkpoint",12);break;
      case 2: run("evict",13,key());break;
      case 3: run("purge",22,new W().str("g"));break;
      case 4: run("schema",10,new W().u32(1+r.int(3)));break;
      case 5: run("compact",15,new W().u64(r.int(3)));break;
      case 6: run("flush",11);break;
      case 7: run("reset",14);break;
      case 8: run("import",23,new W().bytes(rust.build(hydrate(),512)).str(`import-${i}`));break;
      case 9: run("hydrate",3,new W().bytes(hydrate()).u64(head));break;
      case 10: {
        const kind=1+r.int(4), request=new W().u8(kind);
        if(kind===2) request.u64(r.int(5));
        if(kind===3) request.u8(r.int(2));
        if(kind===4) request.raw(key().done());
        run(["", "startCheckpoint", "startCompact", "startIndexMerge", "startEvict"][kind]!,16,request);
        run("step",17,new W().u64(1+r.int(3)));
        break;
      }
      case 11: run("step",17,new W().u64(1+r.int(3)));break;
      case 12: run("migrate",26,new W().str(JSON.stringify({irVersion:1,schemaVersion:3,schemaHash:"v3",models:[],commands:[],migrations:[1,2].map(fromVersion=>({fromVersion,toVersion:fromVersion+1,steps:[{kind:"addField",model:"m",field:"added",defaultValue:1}]}))})));break;
      case 13: run("defer",20,new W().u8(r.int(2)));break;
      case 14: run("finish",19);break;
      case 15: run("reclaim",21,new W().u32(1+r.int(5)));break;
      case 16: run("discard",8,new W().str(draft));break;
      default:send(mutation(r,id),"later");
    }
  }
  opened.forEach(e=>e.drop());
  const final=engines.map(e=>new Map(e.objects));
  function reopen(image: Image) {
    const states=engines.map(e=>{
      restore(e,image);
      const instance=e.instance();
      if(!instance) return -1;
      try {return instance.step(0);} finally {instance.drop();}
    });
    same(`seed ${seed} cross-open ${new TextDecoder().decode(image.get("@manifest"))}`,states[0],states[1]);
    count(typeof states[0]==="number" ? "reopen:error" : "reopen");
    return states[0];
  }
  same(`seed ${seed} final`,reopen(final[0]!),reopen(final[1]!));
  same(`seed ${seed} boundaries`,images[0]!.length,images[1]!.length);
  for(let i=0;i<images[0]!.length;i++) {
    same(`seed ${seed} crash after write ${i+1}`,reopen(images[0]![i]!),reopen(images[1]![i]!));
    count("crash");
  }
}

function liveHistory(seed: number, r: Rng) {
  const pair = [rust,blood].map(e=>{ e.objects.clear(); return e.instance()!; });
  const ids = ["a","b","😀","İ"].map(rid), [a, b] = ids as [string, string];
  const req = (subId: number, mode: string, spec: object = {}, extra: object = {}) =>
    ({subId,mode,spec:{model:"m",...spec},confirmed:false,overlay:undefined as string|undefined,...extra});
  const tabs = [1,2,3].map(id=>({id, held:new Map<string,RowState>(), results:new Map<number,LiveResult>(),
    requests:new Map<number,ReturnType<typeof req>>() }));
  const tab = (n:number)=>new W().u32(n);
  let step=0;
  function run(name:string, code:number, data:W, changed=false) {
    const label = `seed ${seed} live ${++step} ${name}`;
    const bytes = data.done();
    const [got,other] = pair.map(x=>x.step(code,bytes));
    same(label,got,other);
    if (!(got instanceof Uint8Array)) throw Error(`${label} rejected`);
    if (changed) same(`${label} state`,pair[0]!.step(0),pair[1]!.step(0));
    count(name);
    return got;
  }
  function subscribe(n:number,q:ReturnType<typeof req>) {
    run(`subscribe:${q.mode}`,32,tab(n).str(JSON.stringify(q)));
    tabs[n-1]!.requests.set(q.subId,q);
  }
  function drain(check=true) {
    for (const t of tabs) {
      for (let part=0;;part++) {
        if (part>30) throw Error(`seed ${seed} no progress`);
        const answer = run("take",34,tab(t.id).u32(r.int(3)));
        if (answer.length>1) {
          const frame = decodeUpdateFrame<LiveUpdateHeader>(answer.subarray(1)), h=frame.header;
          count("updates");
          if (answer[0]) count("split");
          for (const x of h.results??[]) t.results.set(x.subId,x);
          for (const x of h.removed??[]) { t.held.delete(`${x.view}/${x.id}`); count("removed"); }
          let i=0;
          for (const range of h.rowViews??[]) for (let j=0;j<range.count;j++) {
            const {key,row} = frame.rowAt(i++), k=`${range.view}/${key.id}`;
            const d = h.crdtDeltas?.find(x=>x.view===range.view && x.id===key.id);
            if (d) count("crdtDelta");
            t.held.set(k,d ? applyCrdtDelta(t.held.get(k)!,row,d.fields) : row);
          }
          same(`seed ${seed} view ranges`,i,frame.rowCount);
        }
        if (!answer[0]) break;
      }
      if (!check) continue;
      for (const q of t.requests.values()) {
        const fresh = decodeUpdateFrame<LiveUpdateHeader>(run("fresh",35,tab(t.id).str(JSON.stringify(q))));
        const label = `seed ${seed} step ${step} tab ${t.id} sub ${q.subId}`;
        same(`${label} membership`,JSON.stringify(fresh.header.results![0]),JSON.stringify(t.results.get(q.subId)));
        if (q.mode!=="rows" && q.mode!=="get") continue;
        for (let i=0;i<fresh.rowCount;i++) {
          const {key,row}=fresh.rowAt(i), view=q.overlay??(q.confirmed?"__confirmed":undefined);
          const held=t.held.get(`${view}/${key.id}`);
          same(`${label} held ${key.id}`,encodeRow(row),held && encodeRow(held));
          count("held");
        }
      }
    }
  }
  for (const t of tabs) run("connect",30,tab(t.id));
  run("bound",42,tab(1).u32(1+r.int(3)).u32(1+r.int(2)));
  run("liveFork",49,tab(1).str("draft"),true);
  subscribe(1,req(1,"get",{},{ids}));
  subscribe(2,req(2,"get",{},{ids:[r.pick(ids)],confirmed:true}));
  subscribe(3,req(3,"get",{},{ids,overlay:"draft"}));
  const put = (id:string,v="word")=>({op:"put",model:"m",id,fields:{title:{t:"String",v}}});
  let head=0;
  function batch(ops:object[], settle=false) {
    const events=ops.map(op=>({seq:++head,op,clientEventId:settle?"ack":null}));
    const rejected=settle?[{clientEventId:"reject",reason:"denied"}]:[];
    run("liveServer",37,tab(1).str(JSON.stringify({events,headSeq:head,rejected})),true);
  }
  const write=(seq:number,cid:string,op:object,overlay="")=>run("mutate",36,tab(1).u64(seq).str(cid).str(overlay).str(JSON.stringify(op)),true);
  batch(ids.map(id=>put(id,r.pick(["word","İ","😀"])))); drain();
  subscribe(1,req(4,"rows",{sort:[{field:"title"}],limit:1+r.int(3),includeTotal:true}));
  subscribe(2,req(5,"ids",{filter:{type:"eq",field:"title",value:{t:"String",v:"word"}}},{confirmed:true}));
  subscribe(2,req(6,"count",{},{syncFilter:{syncGroups:["g"],subscriptions:[]}}));
  subscribe(3,req(7,"aggregate",{aggregate:{measures:[{name:"n",kind:"countAll"}]}}));
  drain();
  // As in a client-side join, hydrate the second subscription from the
  // IDs delivered by the first; two subscriptions can hold the same rows.
  const joined = tabs[1]!.results.get(5)!.ids??[];
  subscribe(2,req(8,"get",{},{ids:joined}));
  count("join",joined.length);
  if (seed%4===0) {
    run("liveFlush",16,new W().u8(0),true);
    for (let i=0;run("liveStep",52,tab(1).u64(r.int(4)+1),true)[0]===1;i++) {
      if (i>50) throw Error(`seed ${seed} live flush stalled`);
    }
  }
  write(1,"ack",put(r.pick(ids),"edit")); write(2,"reject",put(b,"new")); write(3,"ack",put(a));
  write(4,"idea",put(a,"draft"),"draft"); drain();
  write(5,"bad",{model:"m",id:a,op:"command",name:"missing",payload:{t:"Null"}});
  write(6,"lost",put(a),"missing");
  batch([put(a,"confirmed")],true);
  run("read",40,tab(2).u32(seed).str("m").str(r.pick(ids)));
  run("release",41,tab(1).str("m").str(a)); tabs[0]!.held.delete(`undefined/${a}`);
  drain();
  for (let i=0;i<2;i++) { batch([{op:"crdtUpdate",model:"m",id:a,field:"body",update:[i,r.int(256)]}]); drain(); }
  subscribe(2,req(9,"rows",{},{confirmed:true}));
  run("holdRows",43,tab(2).u32(9));
  run("remoteRows",45,tab(2).u32(9).str(JSON.stringify({subId:9,ids:["remote"]}))
    .bytes(rowsFrame([keyed("m","remote",row(r)),keyed("other","remote",row(r))])));
  drain(false);
  run("unsubscribeRemote",33,tab(2).u32(9)); tabs[1]!.requests.delete(9);
  run("hold",43,tab(2).u32(5));
  run("remote",45,tab(2).u32(5).str(JSON.stringify({subId:5,ids:["x"]})).bytes(rowsFrame([])));
  run("window",44,tab(2).u32(6).str(JSON.stringify({subId:6,count:seed})));
  run("windowRows",44,tab(1).u32(4).str(JSON.stringify({subId:4,total:9,hasNext:true})));
  drain(false);
  write(7,"pending",put(rid("new"))); drain(false);
  for (const [n,id] of [[2,5],[2,6],[1,4]] as const) run("goLocal",46,tab(n).u32(id));
  run("first",47,tab(1).u32(4));
  run("unsubscribe",33,tab(3).u32(3)); tabs[2]!.requests.delete(3);
  run(seed%2?"liveDiscard":"livePromote",seed%2?50:51,tab(3).str("draft"),true);
  run("liveEvict",39,tab(1).str("m").str(r.pick(ids)),true);
  run("liveHydrate",38,tab(2).bytes(rowsFrame([keyed("m","x",row(r))])),true);
  run("invalidate",48,tab(1)); drain();
  run("liveStats",53,tab(1));
  for (const t of tabs) run("disconnect",31,tab(t.id));
  for (const x of pair) x.drop();
}

const start = Number(arg("start", "1")), both: [Engine, Engine] = [rust, blood];
for (const fixed of [cachedReads,editOverReplaced,failedCommits,keptFooters,lateAnswers,lateSaves,loggedCommands,refusedLoads,refusedSave,reusedImport,startedOver,...(live ? [repeatedKey,repeatedResult,unknownInBatch,manyRemote,manyWritten] : [])]) fixed(both,count);
for (let seed = start; seed < start + seeds; seed++) {
  const r = rng(seed);
  const budget = new W().u8(r.int(12)).u8(seed % 2).u8(32);
  for (let i = 0; i < 32; i++) budget.u8(r.pick([0, 1, 2, 3, 4, 5, 10, 11, 12, 255]));
  check(seed, seed % 2 ? "timed" : "units", 0, budget.done());

  const id = r.pick(["a", "😀", "\u0000", "İ", ""]), key = {model:"m", id};
  const view = r.pick([undefined,"draft","__confirmed"]), n = r.int(5);
  const header = {
    epoch: seed, appliedLocalSeq: r.int(20), confirmed: [r.int(8)],
    rejects: [{localSeq: 1,clientEventId:id,error:"rejected"}],
    results: [{subId: 1,ids:[id],total:r.int(4),scores:[null,0,0.125],hasNext:!!(seed%2)},
      {subId:2,count:seed},{subId:3,error:"gone"}],
    reads: [{reqId:1,found:[key]}], removed:[{...key,view}], rowViews:[{view,count:n}],
    crdtDeltas: [{...key,view,fields:[{field:"f",drop:[0,2]},{field:"g",drop:[]}]}],
  };
  const frame = new W().str(JSON.stringify(header)).u32(n);
  for (let i=0;i<n;i++) frame.u32(r.int(4096)); // decoder ignores offsets, encoder recomputes them
  for (let i=0;i<n;i++) frame.str("m").str(`${id}${i}`).raw(row(r));
  check(seed,"frames",1,frame.done());
  check(seed,"truncated",1,frame.done().subarray(0,r.int(frame.size)));
  const stages = new W().u8(seed%2).u8(6);
  for (let i=0; i<6; i++) {
    const seq = 3*i+1;
    const event = (seq: number) => ({seq, op:mutation(r,rid(r.pick(["a","b","c"]))),
      partitionId:r.pick([undefined,"p0","p1"]), syncGroups:r.pick([undefined,["g"],[]])});
    const first = event(seq);
    const events = [first,event(seq+1),first,event(seq),event(seq+2)];
    stages.str(JSON.stringify({events,headSeq:seq+r.int(5)}));
    count("stagedBatches");
  }
  check(seed,"staging",3,stages.done());
  const event = {seq:1,clientEventId:"c",op:mutation(r,rid("a")),partitionId:"p",syncGroups:["g"]};
  const odd = misshapen({events:[event],headSeq:1,rejected:[{clientEventId:"x",reason:"no"}]},r);
  check(seed,"misshapen",3,new W().u8(0).u8(1).str(odd).done());
  check(seed,"overlays",2,overlay(r));
  history(seed,r);
  if (live) liveHistory(seed,r);
  if (seed%4===0) flushCursor(both,count,seed);
  histories(both,count,seed);
  oddPages(both,count,seed);
  if (live) liveHistories(both,count,seed);
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(counts));

// Same source rows, schema, 5k chunks and eviction strides as bench:engine.
// Only the trial ABI differs: the batch endpoint takes tagged serde values.
if (process.argv.includes("--bench")) {
  const { generateValues, idOf, MODEL, schema, snapshotRows, STATUSES } = await import("../../benchmarks/engine/src/data");
  const { encodeRows } = await import("../../packages/client/src/row-codec");
  const rows = Number(arg("rows", "50000")), values = generateValues(rows);
  const issue = schema.models[MODEL]!;
  const s = new W().u32(1).str(MODEL).u32(issue.fields.length);
  for (const f of issue.fields) s.str(f.name).u8(Number(f.indexed)).u8(Number(!!f.fullText)).u8(0);
  s.u32(issue.indexes.length);
  for (const index of issue.indexes) {
    s.str(index.name).u32(index.fields.length);
    for (const field of index.fields) s.str(field);
  }
  const descriptor = s.done();
  function chunk(load: string, start: number, end: number) {
    if (load === "hydrate") return new W().bytes(encodeRows(snapshotRows(values,start,end))).u64(rows).done();
    const events = values.slice(start,end).map((v,i) => ({
      seq: start+i+1, clientEventId: null, op: {
        op: "put", model: MODEL, id: idOf(start+i), sync_groups: ["team:"+v.teamId],
        fields: Object.fromEntries(Object.entries(v).map(([k,x]) => [k,{t:typeof x==="string" ? "String" : "I64",v:x}])),
      },
    }));
    return new W().str(JSON.stringify({ events, rejected: [], headSeq: end })).done();
  }
  const evictions = [0,1].map(offset => {
    const w = new W().u32(Math.floor(rows/10));
    for (let i=0; i<Math.floor(rows/10); i++) w.str(MODEL).str(idOf(i*10+offset));
    return w.done();
  });
  const patch = (i:number,id:string)=>({op:"patch",model:MODEL,id,fields:{status:{t:"String",v:STATUSES[(i+1)%5]}}});
  const patches = Array.from({length:2000},(_,i)=>new W().str(`c${i}`).str(JSON.stringify(patch(i,idOf(i*31%rows)))).done());
  const watch = Array.from({length:50},(_,i)=>idOf((i*10+2)%rows));
  const updates = Array.from({length:1000},(_,i)=>new W().u32(1).str(JSON.stringify({
    events:[{seq:rows+i+1,clientEventId:null,op:patch(i,watch[i%watch.length]!)}],rejected:[],headSeq:rows+i+1,
  })).done());
  for (const load of ["hydrate", "batch"]) {
    const inputs = Array.from({length: Math.ceil(rows/5000)}, (_,i)=>chunk(load,i*5000,Math.min(rows,(i+1)*5000)));
    function measure(name: string, path: string) {
      const engine = new Engine(name,path);
      let instance = engine.instance(descriptor)!;
      const memory = engine.memory;
      function step(code: number, data?: Uint8Array) {
        const result = instance.step(code,data);
        if (typeof result === "number") throw Error(`${name} ${load} failed at ${code}`);
      }
      function time(run: ()=>void) {
        const start = performance.now();
        run();
        return performance.now()-start;
      }
      const loadMs = time(()=>{ for (const input of inputs) step(load==="hydrate" ? 3 : 2,input); });
      const memoryMiB = (engine.memory-memory)/1048576;
      for (const input of patches.slice(0,20)) step(1,input);
      const patchUs = patches.map(input=>1000*time(()=>step(1,input))).sort((a,b)=>a-b)[1000]!;
      const evictMs = time(()=>step(27,evictions[0]));
      const flushMs = time(()=>step(11));
      // Opening an already flushed image lasts ~2ms, so use the median of
      // independent handles (no engine or cache survives a drop).
      const reopenMs = Array.from({length:11},()=>{
        instance.drop();
        return time(()=>{ instance=engine.instance(descriptor)!; });
      }).sort((a,b)=>a-b)[5]!;
      const flushedEvictMs = time(()=>step(27,evictions[1]));
      step(30,new W().u32(1).done());
      step(32,new W().u32(1).str(JSON.stringify({subId:1,mode:"get",spec:{model:MODEL},ids:watch})).done());
      const take = new W().u32(1).u32(0).done();
      step(34,take);
      const liveMs = time(()=>{ for (const input of updates) { step(37,input); step(34,take); } });
      instance.drop();
      return { loadMs, memoryMiB, patchUs, evictMs, flushMs, reopenMs, flushedEvictMs, liveMs };
    }
    // Alternate the first runner to spread load from other work on the orb.
    type Trial = ReturnType<typeof measure>;
    const trials: Record<string,Trial[]> = {Rust:[],Blood:[]};
    for (let i=0;i<3;i++) {
      for (const name of i%2 ? ["Blood","Rust"] : ["Rust","Blood"]) {
        trials[name]!.push(measure(name,arg(name.toLowerCase())));
        Bun.gc(true);
      }
    }
    for (const metric of Object.keys(trials.Rust![0]!) as (keyof Trial)[]) {
      const median = (runs:Trial[])=>runs.map(t=>t[metric]).sort((a,b)=>a-b)[1]!;
      const a = median(trials.Rust!), b = median(trials.Blood!);
      console.log(`${rows} ${load} ${metric} Rust ${a.toFixed(2)} Blood ${b.toFixed(2)} ${(b/a).toFixed(2)}x (median of 3)`);
    }
  }
}
