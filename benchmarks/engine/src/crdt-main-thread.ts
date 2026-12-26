/**
 * Main-thread cost of a remote CRDT edit on a host-backed store (RFC 0004 section 8.6, Phase 2b).
 *
 *   bun benchmarks/engine/src/crdt-main-thread.ts [--label rfc0004-phase2b-crdt] [--edits 40]
 *
 * A Yjs document of 10 KB, 100 KB and 1 MB is folded into a checkpoint on the server; a tab of an
 * in-process host opens it in an editor (`useCrdt`'s controller). A third client then types one
 * character at a time: each edit is a server batch carrying its Yjs update. Measured per edit, on
 * the tab only (the host runs in the same thread here, so its work is excluded): the time the
 * tab's port handlers took (decoding the update frame, the cache, the model and the controller
 * applying the update to the editor's `Y.Doc`), the bytes the host posted to the tab, and the
 * updates the doc applied. Writes `results/<label>.json` and `.md`.
 */
import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import * as Y from "../../../examples/issues/node_modules/yjs/dist/yjs.mjs";
import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import { autorun } from "@syncbase/reactive";
import {
  Model,
  SyncedStore,
  buildSchemaDescriptor,
  createInProcessHost,
  createYjsCodec,
  crdtField,
  field,
  generateId,
  model,
  type CrdtFieldController,
  type MutationOp,
  type RustWasmModule,
  type SharedPortLike,
} from "../../../packages/client/src/index.ts";
import { ScriptedServer, memoryOpfs } from "../../../packages/client/test/scripted-server.ts";

const arg = (name: string, def: string) => {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1]! : def;
};
const label = arg("label", "rfc0004-phase2b-crdt");
const PAGE = generateId();
const edits = Number(arg("edits", "40"));

type YDoc = InstanceType<typeof Y.Doc>;
const yjs = createYjsCodec(Y as never) as never;
let applied = 0;
const counting = {
  ...(yjs as object),
  applyUpdate(doc: YDoc, u: Uint8Array) {
    applied++;
    (yjs as { applyUpdate(d: YDoc, u: Uint8Array): void }).applyUpdate(doc, u);
  },
} as never;

@model({ name: "Page", loadStrategy: "instant" })
class Page extends Model {
  @field() accessor title = "";
  @crdtField(counting) accessor body!: CrdtFieldController<YDoc>;
}
const schema = buildSchemaDescriptor([Page]);
const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

const pct = (xs: number[], p: number) => {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))] ?? 0;
};

async function run(size: number) {
  const srv = new ScriptedServer(wasm, schema);
  const author = new Y.Doc();
  author.getText("t").insert(0, "x".repeat(size));
  const checkpoint = Y.encodeStateAsUpdate(author);
  srv.commit([
    { op: { op: "put", model: "Page", id: PAGE, fields: { title: "doc" }, syncGroups: [] } as MutationOp },
    { op: { op: "crdtCheckpoint", model: "Page", id: PAGE, field: "body", checkpoint, coveredSeq: 0 } as MutationOp },
  ]);
  const host = createInProcessHost({ schema, wasm, dbName: "crdt-bench", transport: srv.transport(), opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 } });
  // The tab's port, timing its handlers and counting what reaches it.
  const raw = host.connect();
  let tabMs = 0;
  let longest = 0;
  let bytes = 0;
  const wrapped = new Map<unknown, (ev: { data: unknown }) => void>();
  // The port has more than one listener: each message is counted once.
  const counted = new WeakSet<object>();
  const port: SharedPortLike = {
    postMessage: (d, tr) => raw.postMessage(d, tr),
    addEventListener: (t, l) => {
      const w = (ev: { data: unknown }) => {
        const d = ev.data as { frame?: Uint8Array } | Uint8Array;
        if (d && typeof d === "object" && !counted.has(d)) {
          counted.add(d);
          bytes += d instanceof Uint8Array ? d.byteLength : (d.frame?.byteLength ?? 0);
        }
        const t0 = performance.now();
        l(ev);
        const ms = performance.now() - t0;
        tabMs += ms;
        longest = Math.max(longest, ms);
      };
      wrapped.set(l, w);
      raw.addEventListener(t, w);
    },
    removeEventListener: (t, l) => raw.removeEventListener(t, wrapped.get(l) ?? l),
  };
  const store = new SyncedStore({ userId: "bench", models: [Page], host: { connect: () => port, dbName: "crdt-bench", upstream: true } });
  const settle = async () => {
    for (let i = 0; i < 3; i++) {
      await host.settled();
      await store.settled();
    }
  };
  await store.connect();
  await settle();
  tabMs = 0;
  bytes = 0;
  applied = 0;
  const page = await store.load(Page, PAGE);
  const ctrl = page!.body;
  // The editor: re-renders on every version of the doc (as `useCrdt` does).
  let renders = 0;
  let shown = 0;
  const t0 = performance.now();
  const stop = autorun(() => {
    shown = ctrl.doc.getText("t").length;
    renders++;
  });
  const openSync = performance.now() - t0;
  tabMs += openSync;
  const text = ctrl.doc.getText("t");
  await settle();
  const open = { ms: tabMs, bytes, applied, length: shown };
  const rendersBefore = renders;

  const remote = new Y.Doc();
  Y.applyUpdate(remote, checkpoint);
  const per: number[] = [];
  const perBytes: number[] = [];
  let appliedEdits = 0;
  for (let i = 0; i < edits; i++) {
    let update: Uint8Array | null = null;
    const h = (u: Uint8Array) => (update = u);
    remote.on("update", h);
    remote.getText("t").insert(remote.getText("t").length, String.fromCharCode(97 + (i % 26)));
    remote.off("update", h);
    tabMs = 0;
    longest = 0;
    bytes = 0;
    applied = 0;
    srv.commit([{ op: { op: "crdtUpdate", model: "Page", id: PAGE, field: "body", update: update! } as MutationOp }]);
    await settle();
    per.push(tabMs);
    perBytes.push(bytes);
    appliedEdits += applied;
  }
  const converged = text.toString() === remote.getText("t").toString() && shown === remote.getText("t").length && renders - rendersBefore === edits;
  stop();
  store.dispose();
  host.host.dispose();
  return {
    size,
    open,
    edit: { p50: pct(per, 50), p95: pct(per, 95), max: Math.max(...per), bytesP95: pct(perBytes, 95), updatesApplied: appliedEdits / edits },
    converged,
  };
}

const results = [];
for (const size of [10_000, 100_000, 1_000_000]) {
  // A warm-up run per size, then the measured one.
  await run(size);
  const r = await run(size);
  results.push(r);
  console.log(JSON.stringify(r));
}

const dir = path.join(import.meta.dir, "..", "results");
mkdirSync(dir, { recursive: true });
writeFileSync(path.join(dir, `${label}.json`), JSON.stringify({ label, bun: Bun.version, edits, results }, null, 2) + "\n");
const md = [
  `# Remote CRDT edit on the main thread: ${label}`,
  "",
  `Bun ${Bun.version}. A Yjs document folded into a checkpoint, opened in a tab of an in-process host; a third client types ${edits} characters, each a server batch with its update. Times are the tab's port handlers only.`,
  "",
  "| Document | First open (tab ms / bytes) | Edit p50 | Edit p95 | Edit max | Bytes to tab per edit (p95) | Updates applied per edit | Converged |",
  "|---|---|---|---|---|---|---|---|",
  ...results.map(
    (r) =>
      `| ${r.size >= 1e6 ? `${r.size / 1e6} MB` : `${r.size / 1e3} KB`} | ${r.open.ms.toFixed(2)} / ${r.open.bytes} | ${r.edit.p50.toFixed(3)} ms | ${r.edit.p95.toFixed(3)} ms | ${r.edit.max.toFixed(3)} ms | ${r.edit.bytesP95} | ${r.edit.updatesApplied} | ${r.converged} |`,
  ),
  "",
].join("\n");
writeFileSync(path.join(dir, `${label}.md`), md);
console.log(md);
