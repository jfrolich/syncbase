/**
 * Differential suite of the engine host's live queries (RFC 0004 section 13,
 * Phase 1): random op streams against `createInProcessHost` with two and
 * three tabs (`LiveHostClient`) next to today's engine RPCs (the mirror's
 * path), and random query specs (filters, sorts, full text, counts,
 * aggregates, limits, offsets, point reads, overlays, the confirmed view).
 *
 * Ops: server batches (puts, patches, deletes, recreations, sync-group
 * moves), confirmations and rejects of the tabs' writes, optimistic writes
 * of the default view and of a named overlay, overlay create / promote /
 * discard, hydration, eviction, purge, flushes and compactions, a
 * rebootstrap, subscribe / unsubscribe / release, a tab reconnect (new
 * port, resubscribe, re-send of unacknowledged writes) and a leader change
 * (a new host over the same OPFS files; every tab rebinds to it).
 *
 * After every op and once the host settled, for every tab:
 * - each subscription's latest result equals a fresh query on the host
 *   engine at the same epoch (`liveRunFresh`);
 * - every id in a hit or point-read result has its row in the tab, at the
 *   engine's current version, and every row the tab holds is current;
 * - the host tracks exactly the rows the tab holds;
 * - every write the tab sent is acknowledged (`appliedLocalSeq`), and each
 *   reject names a write of that tab.
 */
import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type LiveHostClient,
  type LiveSubscribeRequest,
  type MutationOp,
  type OpfsDirectoryHandleLike,
  type OpfsFileHandleLike,
  type OpfsWorkerRequest,
  type OpfsWorkerResponse,
  type QuerySpec,
  type RowState,
  type RustWasmModule,
  type SharedPortLike,
  Model,
  buildSchemaDescriptor,
  createInProcessHost,
  decodeWire,
  encodeRow,
  encodeRows,
  field,
  model,
  opToRustJson,
  rowStateToRustJson,
  toWireQuerySpec,
} from "../src/index.ts";

@model({ name: "Issue", loadStrategy: "instant" })
class Issue extends Model {
  @field({ fullText: true }) accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
  @field({ type: "number", indexed: true }) accessor prio = 0;
  @field() accessor note = "";
}

const schema = buildSchemaDescriptor([Issue]);
const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

const IDS = ["a", "b", "c", "d", "e", "f"];
const WORDS = ["rust", "merge", "sync", "fast"];
const STATUSES = ["todo", "done"];
const GROUPS = ["", "g:1", "g:2"];
const OVERLAY = "draft";

function rng(seed: number) {
  let s = seed >>> 0 || 1;
  const next = () => {
    s ^= s << 13;
    s ^= s >>> 17;
    s ^= s << 5;
    return (s >>> 0) / 4294967296;
  };
  return {
    int: (n: number) => Math.floor(next() * n),
    pick: <T,>(xs: readonly T[]): T => xs[Math.floor(next() * xs.length)]!,
    chance: (p: number) => next() < p,
  };
}
type Rng = ReturnType<typeof rng>;

function memoryOpfs(): OpfsDirectoryHandleLike {
  const files = new Map<string, Uint8Array>();
  const dir = (prefix: string): OpfsDirectoryHandleLike => ({
    async getDirectoryHandle(name) {
      return dir(`${prefix}${name}/`);
    },
    async getFileHandle(name, opts) {
      const key = `${prefix}${name}`;
      if (!opts?.create && !files.has(key)) throw new Error(`Not found: ${key}`);
      const handle: OpfsFileHandleLike = {
        async createWritable() {
          return { async write(d: Uint8Array) { files.set(key, new Uint8Array(d)); }, async close() {} };
        },
        async getFile() {
          const b = files.get(key) ?? new Uint8Array();
          return { async arrayBuffer() { return b.slice().buffer; } };
        },
      };
      return handle;
    },
    async removeEntry(name) {
      const t = `${prefix}${name}`;
      for (const k of [...files.keys()]) if (k === t || k.startsWith(`${t}/`)) files.delete(k);
    },
  });
  return dir("");
}

const fieldsOf = (r: Rng) => ({
  title: [r.pick(WORDS), ...(r.chance(0.5) ? [r.pick(WORDS)] : [])].join(" "),
  status: r.pick(STATUSES),
  prio: r.int(4),
  note: r.pick(["x", "y"]),
});

function randomWrite(r: Rng): MutationOp {
  const id = r.pick(IDS);
  const k = r.int(10);
  if (k < 4) {
    const g = r.pick(GROUPS);
    return { op: "put", model: "Issue", id, fields: fieldsOf(r), syncGroups: g ? [g] : [] } as MutationOp;
  }
  if (k < 8) {
    const f = fieldsOf(r);
    const name = r.pick(["title", "status", "prio", "note"] as const);
    return { op: "patch", model: "Issue", id, fields: { [name]: f[name] } } as MutationOp;
  }
  return { op: "delete", model: "Issue", id } as MutationOp;
}

function randomSpec(r: Rng): Omit<LiveSubscribeRequest, "subId"> {
  const s = r.pick(STATUSES);
  const w = r.pick(WORDS);
  const p = r.int(4);
  const filters: Array<QuerySpec["filter"] | undefined> = [
    undefined,
    { type: "eq", field: "status", value: s },
    { type: "eq", field: "prio", value: p },
    { type: "range", field: "prio", gte: p },
    { type: "text", field: "title", query: w },
    { type: "and", clauses: [{ type: "eq", field: "status", value: s }, { type: "range", field: "prio", lt: p + 1 }] },
    { type: "or", clauses: [{ type: "eq", field: "status", value: s }, { type: "text", field: "title", query: w }] },
    { type: "not", clause: { type: "eq", field: "status", value: s } },
    { type: "in", field: "prio", values: [p, (p + 2) % 4] },
    { type: "eq", field: "_id", value: r.pick(IDS) },
  ] as Array<QuerySpec["filter"] | undefined>;
  const sorts = [[], [{ field: "prio" }], [{ field: "prio", direction: "desc" }, { field: "title" }], [{ field: "_score", direction: "desc" }], [{ field: "note" }]];
  const filter = r.pick(filters);
  const spec: QuerySpec = { model: "Issue", ...(filter ? { filter } : {}), sort: r.pick(sorts) as QuerySpec["sort"] } as QuerySpec;
  if (r.chance(0.5)) {
    spec.limit = 1 + r.int(3);
    if (r.chance(0.3)) spec.offset = 1;
  }
  if (r.chance(0.3)) spec.includeTotal = true;
  const mode = r.pick(["rows", "rows", "ids", "count", "aggregate", "get"] as const);
  const view = r.int(5);
  const base: Omit<LiveSubscribeRequest, "subId"> = {
    spec,
    mode,
    ...(view === 3 ? { overlay: OVERLAY } : {}),
    ...(view === 4 ? { confirmed: true } : {}),
    ...(r.chance(0.15) ? { syncFilter: { syncGroups: ["g:1"], subscriptions: [] } } : {}),
  };
  if (mode === "aggregate") {
    base.spec = {
      model: "Issue",
      ...(filter ? { filter } : {}),
      aggregate: { groups: [{ name: "s", field: "status", form: "value" }], measures: [{ name: "n", kind: "countAll" }, { name: "p", kind: "sum", field: "prio" }] },
    } as unknown as QuerySpec;
  }
  if (mode === "get") base.ids = [r.pick(IDS), r.pick(IDS)];
  return base;
}

/** A legacy engine port of the host: the requests today's mirror sends. */
function enginePort(port: SharedPortLike) {
  let rpcId = 1;
  const waiting = new Map<number, (r: OpfsWorkerResponse) => void>();
  port.addEventListener("message", (ev) => {
    const data = ev.data;
    if (!(data instanceof Uint8Array)) return;
    const msg = decodeWire<{ type: string; rpcId: number; response: OpfsWorkerResponse }>(data);
    if (msg.type === "engineResult") waiting.get(msg.rpcId)?.(msg.response);
  });
  return (req: Omit<OpfsWorkerRequest, "id">): Promise<OpfsWorkerResponse> => {
    const id = rpcId++;
    return new Promise((resolve) => {
      waiting.set(id, resolve);
      port.postMessage({ type: "engine", rpcId: id, req: { ...req, id } });
    });
  };
}

const ACTIONS = [
  "server", "confirm", "reject", "local", "overlayWrite", "overlayCreate", "overlayPromote", "overlayDiscard",
  "hydrate", "evict", "purge", "flush", "compact", "rebootstrap", "subscribe", "unsubscribe", "release",
  "reconnect", "leaderChange", "read",
] as const;
type Action = (typeof ACTIONS)[number];
const covered = new Map<Action, number>();

const stats = { results: 0, errors: 0, nonEmpty: 0, counts: 0 };
function stat(r: { error?: string; ids?: string[]; count?: number }) {
  stats.results++;
  if (r.error) { stats.errors++; if (stats.errors < 4) console.log("ERR", r.error); }
  if ((r.ids?.length ?? 0) > 0) stats.nonEmpty++;
  if ((r.count ?? 0) > 0) stats.counts++;
}

class World {
  readonly r: Rng;
  readonly opfs = memoryOpfs();
  host!: ReturnType<typeof createInProcessHost>;
  engine!: (req: Omit<OpfsWorkerRequest, "id">) => Promise<OpfsWorkerResponse>;
  tabs: LiveHostClient[] = [];
  seq = 0;
  /** Writes each tab sent: clientEventId -> op (what the server may confirm or reject). */
  sent = new Map<string, { op: MutationOp; tab: number }>();
  settledIds = new Set<string>();
  sentBy = new Map<string, number>();
  log: string[] = [];

  constructor(seed: number, readonly tabCount: number) {
    this.r = rng(seed);
  }

  async open(): Promise<void> {
    this.host = createInProcessHost({
      schema,
      wasm,
      dbName: "live-diff",
      opfsOptions: { getOpfsRoot: async () => this.opfs, idleFlushMs: 0, autoFlushThreshold: 1_000_000, compactAtSegments: 1_000 },
    });
    this.engine = enginePort(this.host.connect());
    const init = await this.engine({ type: "init", schemaJson: JSON.stringify(schema), dbName: "live-diff" } as OpfsWorkerRequest);
    expect(init.ok).toBe(true);
  }

  get wasmEngine() {
    return this.host.host.opfsHost!.engine!;
  }

  async start(): Promise<void> {
    await this.open();
    for (let i = 0; i < this.tabCount; i++) this.tabs.push(this.host.connectClient());
    for (const t of this.tabs) for (let i = 0; i < 4; i++) t.subscribe(randomSpec(this.r));
    if (this.r.chance(0.3)) this.wasmEngineMaxHeld = 4;
    await this.check("start");
  }

  set wasmEngineMaxHeld(n: number) {
    this.wasmEngine.liveSetMaxHeldRows?.(n);
  }

  async rpc(req: Omit<OpfsWorkerRequest, "id">): Promise<void> {
    const res = await this.engine(req);
    if (!res.ok) throw new Error(`${req.type}: ${res.error}`);
  }

  async server(ops: MutationOp[], cids: Array<string | null> = [], rejected: Array<{ clientEventId: string; reason: string }> = []) {
    const events = ops.map((op, i) => ({ seq: ++this.seq, clientEventId: cids[i] ?? null, op: opToRustJson(op) }));
    await this.rpc({ type: "applyServerBatch", batchJson: JSON.stringify({ events, rejected, headSeq: this.seq }) } as OpfsWorkerRequest);
  }

  unsettled(): Array<[string, { op: MutationOp; tab: number }]> {
    return [...this.sent].filter(([cid]) => !this.settledIds.has(cid));
  }

  async step(): Promise<Action> {
    const r = this.r;
    const action = r.pick(ACTIONS.flatMap((a) => (["server", "local", "subscribe"].includes(a) ? [a, a, a] : [a])));
    const tab = r.int(this.tabs.length);
    const t = this.tabs[tab]!;
    switch (action) {
      case "server":
        await this.server(Array.from({ length: 1 + r.int(3) }, () => randomWrite(r)));
        break;
      case "confirm":
      case "reject": {
        const open = this.unsettled();
        if (open.length === 0) return action;
        const [cid, w] = open[r.int(open.length)]!;
        this.settledIds.add(cid);
        if (action === "confirm") await this.server([w.op], [cid]);
        else await this.server([], [], [{ clientEventId: cid, reason: "denied" }]);
        break;
      }
      case "local":
      case "overlayWrite": {
        const op = randomWrite(r);
        const cid = `w${this.sentBy.size + 1}`;
        if (action === "local") this.sent.set(cid, { op, tab });
        this.sentBy.set(cid, tab);
        t.mutate(op, { clientEventId: cid, ...(action === "overlayWrite" ? { overlay: OVERLAY } : {}) });
        break;
      }
      case "overlayCreate":
        t.overlay("create", OVERLAY, r.chance(0.5));
        break;
      case "overlayPromote":
        t.overlay("promote", OVERLAY);
        break;
      case "overlayDiscard":
        t.overlay("discard", OVERLAY);
        break;
      case "hydrate": {
        const rows = [...new Set(Array.from({ length: 1 + r.int(4) }, () => r.pick(IDS)))].map((id) => {
          const f = fieldsOf(r);
          const g = r.pick(GROUPS);
          const s = Math.max(1, this.seq);
          const row: RowState = {
            fields: Object.fromEntries(Object.entries(f).map(([k, v]) => [k, { seq: s, kind: "scalar", value: v }])),
            deletedAt: r.chance(0.15) ? s : null,
            recreatedSeq: 0,
            syncGroupsSeq: s,
            syncGroups: g ? [g] : [],
            updatedSeq: s,
          } as unknown as RowState;
          return { key: { model: "Issue", id }, row };
        });
        await this.rpc({ type: "hydrateRows", rows: encodeRows(rows), headSeq: this.seq } as OpfsWorkerRequest);
        break;
      }
      case "evict": {
        const keys = [r.pick(IDS), r.pick(IDS)].map((id) => ({ model: "Issue", id }));
        this.wasmEngine.evictRows!(JSON.stringify(keys));
        // Engine calls outside a request still reach tabs with the next host turn.
        await this.rpc({ type: "flushL0" } as OpfsWorkerRequest);
        break;
      }
      case "purge":
        this.wasmEngine.purgeUnauthorizedRows!(JSON.stringify(["g:1"]));
        await this.rpc({ type: "saveSlices", slicesJson: "[]" } as OpfsWorkerRequest);
        break;
      case "flush":
        await this.rpc({ type: "flushL0" } as OpfsWorkerRequest);
        break;
      case "compact":
        await this.rpc({ type: "compactAll", tombstoneWatermark: 0 } as OpfsWorkerRequest);
        break;
      case "rebootstrap": {
        await this.rpc({ type: "clearOpfs", keepPending: true } as OpfsWorkerRequest);
        this.seq = 0;
        await this.server(Array.from({ length: 2 + r.int(3) }, () => randomWrite(r)));
        break;
      }
      case "subscribe":
        t.subscribe(randomSpec(r));
        break;
      case "unsubscribe": {
        const subs = t.subscriptions();
        if (subs.length > 0) t.unsubscribe(subs[r.int(subs.length)]!);
        break;
      }
      case "release": {
        const held = t.heldRows();
        if (held.length > 0) {
          const h = held[r.int(held.length)]!;
          t.release([h.key], h.view);
        }
        break;
      }
      case "read": {
        await t.read([{ model: "Issue", id: r.pick(IDS) }]).then(() => undefined);
        break;
      }
      case "reconnect": {
        // The tab's port closes and a new one opens on the same host.
        const old = this.tabs[tab]!;
        old.dispose();
        const fresh = this.host.connectClient();
        moveTab(old, fresh);
        this.tabs[tab] = fresh;
        break;
      }
      case "leaderChange": {
        // The leader goes away; a new host opens the same OPFS files and every
        // tab rebinds to it (resubscribes, re-sends unacknowledged writes).
        await this.rpc({ type: "flushL0" } as OpfsWorkerRequest);
        const seq = this.seq;
        const tabs = this.tabs;
        this.host.host.dispose();
        await this.open();
        // The server's state the new host catches up to: re-deliver what OPFS lacks.
        this.seq = Math.max(seq, Number(this.wasmEngine.headSeq()));
        this.tabs = tabs.map((old) => {
          old.dispose();
          const fresh = this.host.connectClient();
          moveTab(old, fresh);
          return fresh;
        });
        break;
      }
    }
    return action;
  }

  async check(ctx: string): Promise<void> {
    await this.host.settled();
    const e = this.wasmEngine;
    for (const [ti, t] of this.tabs.entries()) {
      // Overlay actions on a missing (or existing) overlay fail; nothing else may.
      expect(t.errors.filter((m) => !/overlay/i.test(m)), `${ctx} tab ${ti} errors`).toEqual([]);
      for (const subId of t.subscriptions()) {
        const req = t.request(subId)!;
        const fresh = JSON.parse(e.liveRunFresh!(JSON.stringify({ ...req, spec: toWireQuerySpec(req.spec) })));
        expect(t.result(subId), `${ctx} tab ${ti} sub ${subId} ${JSON.stringify(req)}`).toEqual(fresh);
        if (process.env.LIVE_DEBUG) stat(fresh);
        if ((req.mode === "rows" || req.mode === "get") && !fresh.error) {
          for (const id of fresh.ids ?? []) {
            const held = t.row("Issue", id, req.overlay ?? (req.confirmed ? "__confirmed" : undefined));
            expect(held, `${ctx} tab ${ti} sub ${subId} row ${id}`).toBeDefined();
          }
        }
      }
      // Every held row is current in its view.
      for (const { view, key } of t.heldRows()) {
        const bytes =
          view === undefined
            ? e.get(key.model, key.id)
            : view === "__confirmed"
              ? e.getConfirmed!(key.model, key.id)
              : e.getInOverlay!(view, key.model, key.id);
        expect(bytes, `${ctx} tab ${ti} holds ${view ?? ""}/${key.id}, gone`).toBeDefined();
        expect(encodeRow(t.row(key.model, key.id, view)!), `${ctx} tab ${ti} holds a stale ${view ?? ""}/${key.id}`).toEqual(bytes!);
      }
      expect(t.pendingWrites, `${ctx} tab ${ti} unacknowledged writes`).toBe(0);
      for (const rej of t.rejects) expect(this.sentBy.get(rej.clientEventId), `${ctx} tab ${ti} reject of another tab's write`).toBe(ti);
    }
  }

}

/** Carry a tab's subscriptions and unacknowledged writes to a new port. */
function moveTab(old: LiveHostClient, fresh: LiveHostClient): void {
  const o = old as unknown as { _requests: Map<number, LiveSubscribeRequest>; _nextSub: number; _unacked: unknown[]; _forwarded: Map<number, unknown>; _localSeq: number };
  const f = fresh as unknown as typeof o;
  for (const [id, req] of o._requests) f._requests.set(id, req);
  f._nextSub = o._nextSub;
  f._unacked.push(...o._unacked);
  for (const [k, v] of o._forwarded) f._forwarded.set(k, v);
  f._localSeq = o._localSeq;
  fresh.rebind();
}

async function runSeed(seed: number, tabs: number, steps: number): Promise<void> {
  const w = new World(seed, tabs);
  await w.start();
  for (let i = 0; i < steps; i++) {
    const action = await w.step();
    covered.set(action, (covered.get(action) ?? 0) + 1);
    w.log.push(action);
    await w.check(`seed ${seed} step ${i} (${w.log.slice(-6).join(",")})`);
  }
  w.host.host.dispose();
}

describe("engine host live queries: differential", () => {
  for (const seed of [1, 2, 3, 4, 5, 6, 7, 8]) {
    test(`fixed seed ${seed} (${2 + (seed % 2)} tabs)`, async () => {
      await runSeed(seed, 2 + (seed % 2), 60);
    }, 60_000);
  }

  test("randomized seed", async () => {
    const seed = (Date.now() ^ (Math.random() * 0x7fffffff)) >>> 0;
    console.log(`host-live randomized seed ${seed}`);
    await runSeed(seed, 3, 80);
  }, 60_000);

  test("every action ran", () => {
    if (process.env.LIVE_DEBUG) console.log(JSON.stringify(stats), JSON.stringify([...covered]));
    const missing = ACTIONS.filter((a) => !covered.get(a));
    expect(missing).toEqual([]);
  });
});

describe("engine host live queries: protocol", () => {
  test("a row is sent to a tab once per version; results carry ids", async () => {
    const h = createInProcessHost({ schema, wasm, dbName: "proto", opfsOptions: { getOpfsRoot: async () => null } });
    const tab = h.connectClient();
    const sub = tab.subscribe({ spec: { model: "Issue", sort: [{ field: "prio" }] } as QuerySpec, mode: "rows" });
    await h.settled();
    expect(tab.result(sub)?.ids ?? []).toEqual([]);
    const e = h.host.opfsHost!.engine!;
    e.applyServerBatch(JSON.stringify({ events: [1, 2].map((n) => ({ seq: n, clientEventId: null, op: opToRustJson({ op: "put", model: "Issue", id: `i${n}`, fields: { title: "rust", status: "todo", prio: n, note: "x" }, syncGroups: [] } as MutationOp) })), rejected: [], headSeq: 2 }));
    tab.mutate({ op: "patch", model: "Issue", id: "i1", fields: { note: "y" } } as MutationOp, { clientEventId: "p1" });
    await h.settled();
    expect(tab.result(sub)?.ids).toEqual(["i1", "i2"]);
    expect(tab.row("Issue", "i1")?.fields.note).toMatchObject({ value: "y" });
    expect(tab.appliedLocalSeq).toBe(1);
    const before = tab.updates;
    // A write that changes nothing the tab holds or subscribes to sends nothing.
    e.applyServerBatch(JSON.stringify({ events: [{ seq: 3, clientEventId: null, op: opToRustJson({ op: "put", model: "Issue", id: "zz", fields: { title: "x", status: "done", prio: 9, note: "x" }, syncGroups: ["g:9"] } as MutationOp) }], rejected: [], headSeq: 3 }));
    tab.mutate({ op: "patch", model: "Issue", id: "i1", fields: { note: "y" } } as MutationOp, { clientEventId: "p1" });
    await h.settled();
    // The re-sent write (same clientEventId) is acknowledged, not applied twice.
    expect(JSON.parse(e.pendingMutations!()).length).toBe(1);
    expect(tab.appliedLocalSeq).toBe(2);
    expect(tab.updates).toBe(before + 1);
    // A reject from the server reaches the writing tab with its localSeq.
    e.applyServerBatch(JSON.stringify({ events: [], rejected: [{ clientEventId: "p1", reason: "nope" }], headSeq: 3 }));
    await h.settled();
    expect(tab.rejects).toEqual([{ localSeq: 1, clientEventId: "p1", error: "nope" }]);
    expect(tab.row("Issue", "i1")?.fields.note).toMatchObject({ value: "x" });
    void rowStateToRustJson;
    h.host.dispose();
  });
});
