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
 * (a new host over the same OPFS files; every tab rebinds to it), and
 * resumable engine jobs (RFC 0004 section 10.3): a flush, compaction, index
 * merge, checkpoint or eviction started on the engine and stepped a few
 * units at a time with every other op between steps (checked between
 * steps), and host jobs stepped through the host's queue in the background
 * while later ops run. Server batches and hydrations go through the host's
 * ingest in slices (forced by a zero direct-apply size in about half the
 * seeds), some sent without waiting, so later ops run between slices.
 * Writes include `command` ops run by the host (RFC 0004 section 8.5): one
 * on its own row, one whose expansion reaches another row depending on the
 * row it reads, so a rebase can re-expand it elsewhere. A host kill drops
 * the host without a flush; the new one restores its pending writes from
 * `pending.sbw1` and the server re-delivers what its state lacks.
 *
 * Also checked: the engine's default view has each pending write once, and
 * only writes a tab sent; a host kill keeps exactly the pending writes.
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
  type PendingMutation,
  type QuerySpec,
  type RowState,
  type RustWasmModule,
  type SharedPortLike,
  Model,
  buildSchemaDescriptor,
  createInProcessHost,
  defineCommand,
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

const prioOf = (row: RowState | null) => Number((row?.fields.prio as { value?: unknown } | undefined)?.value ?? 0);
/** `bump`: prio + payload (mod 4) on its own row. */
const bump = defineCommand<number>({
  name: "bump",
  model: "Issue",
  apply: ({ model, id, current, payload }) =>
    current && current.deletedAt === null ? [{ op: "patch", model, id, fields: { prio: (prioOf(current) + payload) % 4 } }] : [],
});
/** `spread`: notes its row and, when the row's prio is odd, the next row too (re-expands elsewhere on a rebase). */
const spread = defineCommand<string>({
  name: "spread",
  model: "Issue",
  apply: ({ model, id, current, payload }) => {
    const ops: MutationOp[] = [{ op: "patch", model, id, fields: { note: payload } }];
    if (prioOf(current) % 2 === 1) ops.push({ op: "patch", model, id: IDS[(IDS.indexOf(id) + 1) % IDS.length]!, fields: { note: payload } });
    return ops;
  },
});
const commands = [bump, spread];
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
  if (r.chance(0.12)) {
    return r.chance(0.5)
      ? ({ op: "command", name: "bump", model: "Issue", id, payload: 1 + r.int(3) } as MutationOp)
      : ({ op: "command", name: "spread", model: "Issue", id, payload: r.pick(["x", "y"]) } as MutationOp);
  }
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
  "reconnect", "leaderChange", "read", "jobStart", "jobStep", "hostJob", "serverAsync", "hostKill",
] as const;
type Action = (typeof ACTIONS)[number];
const covered = new Map<Action, number>();
/** Ingest slices and partial live updates the hosts took (coverage of the stepped paths). */
const pathsRan = { ingestSteps: 0, partialUpdates: 0 };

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
  /** Every server event since the last rebootstrap (what the server re-delivers after a host kill). */
  serverLog: Array<{ seq: number; clientEventId: string | null; op: Record<string, unknown> }> = [];
  /** Server batches sent without waiting for their answer. */
  inFlight: Array<Promise<void>> = [];
  /** Host options of this seed: sliced ingest, tiny job steps. */
  readonly sliced: boolean;
  readonly stepBudgetMs: number;

  constructor(seed: number, readonly tabCount: number) {
    this.r = rng(seed);
    this.sliced = this.r.chance(0.5);
    this.stepBudgetMs = this.r.pick([0, 4]);
  }

  async open(): Promise<void> {
    this.host = createInProcessHost({
      schema,
      wasm,
      dbName: "live-diff",
      commands,
      ...(this.stepBudgetMs === 0 ? { liveUpdateBudgetMs: 0 } : {}),
      opfsOptions: {
        getOpfsRoot: async () => this.opfs,
        idleFlushMs: 0,
        autoFlushThreshold: 1_000_000,
        compactAtSegments: 1_000,
        stepBudgetMs: this.stepBudgetMs,
        ...(this.sliced ? { ingestDirectBytes: 0, ingestSlice: 1 + this.r.int(2) } : {}),
      },
    });
    this.engine = enginePort(this.host.connect());
    const init = await this.engine({ type: "init", schemaJson: JSON.stringify(schema), dbName: "live-diff" } as OpfsWorkerRequest);
    expect(init.ok).toBe(true);
    const e = this.wasmEngine;
    const ingestStep = e.ingestStep.bind(e);
    e.ingestStep = (ms: number, max: number) => {
      pathsRan.ingestSteps++;
      return ingestStep(ms, max);
    };
    const take = e.liveTakeUpdate!.bind(e);
    e.liveTakeUpdate = (tab: number, ms?: number) => {
      const out = take(tab, ms);
      if (e.liveHasUpdate!(tab)) pathsRan.partialUpdates++;
      return out;
    };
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
    this.serverLog.push(...events);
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
      case "serverAsync": {
        // Not awaited: writes, subscriptions, job steps and more batches run while its slices apply.
        this.inFlight.push(this.server(Array.from({ length: 1 + r.int(5) }, () => randomWrite(r))));
        for (let i = 0, n = 1 + r.int(4); i < n; i++) {
          await new Promise((res) => setTimeout(res, 0));
          const k = r.int(4);
          if (k === 0) this.inFlight.push(this.server(Array.from({ length: 1 + r.int(5) }, () => randomWrite(r))));
          else if (k === 1) {
            const op = randomWrite(r);
            const cid = `w${this.sentBy.size + 1}`;
            this.sent.set(cid, { op, tab });
            this.sentBy.set(cid, tab);
            t.mutate(op, { clientEventId: cid });
          } else if (k === 2) t.subscribe(randomSpec(r));
          else if (this.wasmEngine.jobKind()) this.wasmEngine.stepJob(0);
        }
        break;
      }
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
        this.serverLog = [];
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
      case "jobStart": {
        const e = this.wasmEngine;
        if (e.jobKind()) break;
        const kind = r.pick(["flush", "flush", "compact", "indexMerge", "checkpoint", "evict"] as const);
        const keys = kind === "evict" ? JSON.stringify([r.pick(IDS), r.pick(IDS)].map((id) => ({ model: "Issue", id }))) : null;
        // A frozen memtable waits for its flush: other kinds are refused until it ran.
        try {
          e.startJob(kind, kind === "indexMerge" ? 1 : 0, keys);
        } catch (err) {
          expect(String(err)).toMatch(/frozen memtable|job is running/);
        }
        break;
      }
      case "jobStep": {
        // A zero budget still makes progress (a few units per step).
        for (let i = 0, n = 1 + r.int(3); i < n; i++) this.wasmEngine.stepJob(0);
        break;
      }
      case "hostJob": {
        // Stepped through the host's queue in the background; later ops run between its steps.
        void this.host.host.runJob(r.pick(["flush", "compact", "checkpoint", "indexMerge"] as const));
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
      case "hostKill": {
        // The host goes away without a flush. A new one opens the same OPFS files: it restores
        // its pending writes from `pending.sbw1`, and the server re-delivers the events its
        // state lacks. Every tab rebinds.
        const before = defaultPending(this.wasmEngine);
        const tabs = this.tabs;
        this.host.host.dispose();
        await this.open();
        expect(defaultPending(this.wasmEngine), "pending writes after a host kill").toEqual(before);
        const head = Number(this.wasmEngine.headSeq());
        const missing = this.serverLog.filter((e) => e.seq > head);
        if (missing.length > 0 || this.seq > head) {
          await this.rpc({ type: "applyServerBatch", batchJson: JSON.stringify({ events: missing, rejected: [], headSeq: this.seq }) } as OpfsWorkerRequest);
        }
        this.tabs = tabs.map((old) => {
          old.dispose();
          const fresh = this.host.connectClient();
          moveTab(old, fresh);
          return fresh;
        });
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
    await Promise.all(this.inFlight.splice(0));
    await this.host.settled();
    const e = this.wasmEngine;
    // Each pending write of the default view once, and only writes a tab sent there.
    const pend = defaultPending(e);
    expect(new Set(pend).size, `${ctx} a pending write twice`).toBe(pend.length);
    for (const cid of pend) expect(this.sentBy.has(cid), `${ctx} pending ${cid} no tab sent`).toBe(true);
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
      // A durable host keeps no re-send list in the tab.
      expect(t.unconfirmedWrites, `${ctx} tab ${ti} re-send list`).toBe(0);
      for (const rej of t.rejects) expect(this.sentBy.get(rej.clientEventId), `${ctx} tab ${ti} reject of another tab's write`).toBe(ti);
    }
  }

}

/** `clientEventId`s of the engine's default-view pending writes, sorted. */
function defaultPending(e: { pendingMutations?(): string }): string[] {
  return (JSON.parse(e.pendingMutations!()) as Array<{ clientEventId: string }>).map((p) => p.clientEventId).sort();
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
    expect(pathsRan.ingestSteps).toBeGreaterThan(0);
    expect(pathsRan.partialUpdates).toBeGreaterThan(0);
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

  test("acknowledged writes survive a host kill, are sent once per connection, and a new tab sees them", async () => {
    const opfs = memoryOpfs();
    const upstream = () => {
      const sent: PendingMutation[] = [];
      let listener: ((s: "connected" | "disconnected") => void) | undefined;
      const transport = {
        connect: async () => {},
        disconnect() {},
        sendMutations: async (m: PendingMutation[]) => void sent.push(...m),
        updateSubscriptions: async () => {},
        fetchBootstrap: async () => ({}),
        fetchPartial: async () => ({}),
        sendAwareness() {},
        onServerBatch: () => () => {},
        onAwareness: () => () => {},
        onConnectionState: (l: (s: "connected" | "disconnected") => void) => {
          listener = l;
          return () => {};
        },
      };
      return { transport, sent, set: (s: "connected" | "disconnected") => listener?.(s) };
    };
    const open = (up: ReturnType<typeof upstream>) =>
      createInProcessHost({
        schema,
        wasm,
        dbName: "kill",
        commands,
        transport: up.transport as never,
        opfsOptions: { getOpfsRoot: async () => opfs, idleFlushMs: 0, autoFlushThreshold: 1_000_000 },
      });
    const put = { op: "put", model: "Issue", id: "i1", fields: { title: "rust", status: "todo", prio: 1, note: "x" }, syncGroups: [] } as MutationOp;
    const batch = (events: Array<[number, string | null, MutationOp]>, head: number) =>
      JSON.stringify({ events: events.map(([seq, cid, op]) => ({ seq, clientEventId: cid, op: opToRustJson(op) })), rejected: [], headSeq: head });
    const pending = (h: ReturnType<typeof open>) => defaultPending(h.host.opfsHost!.engine!);
    const field = (t: LiveHostClient, f: string) => (t.row("Issue", "i1")?.fields[f] as { value?: unknown } | undefined)?.value;

    const up1 = upstream();
    const h1 = open(up1);
    up1.set("connected");
    const a = h1.connectClient();
    a.subscribe({ spec: { model: "Issue" } as QuerySpec, mode: "rows" });
    await h1.settled();
    h1.host.opfsHost!.engine!.applyServerBatch(batch([[1, null, put]], 1));
    a.mutate({ op: "patch", model: "Issue", id: "i1", fields: { note: "y" } } as MutationOp, { clientEventId: "p1" });
    a.mutate({ op: "command", name: "bump", model: "Issue", id: "i1", payload: 2 } as MutationOp, { clientEventId: "p2" });
    await h1.settled();
    expect(a.appliedLocalSeq).toBe(2);
    // The host is durable: the tab keeps no re-send list.
    expect(a.unconfirmedWrites).toBe(0);
    expect(field(a, "prio")).toBe(3);
    // Upstream gets each write once, as the tab wrote it (not the engine's JSON).
    expect(up1.sent).toEqual([
      { localSeq: 1, clientEventId: "p1", op: { op: "patch", model: "Issue", id: "i1", fields: { note: "y" } } },
      { localSeq: 2, clientEventId: "p2", op: { op: "command", name: "bump", model: "Issue", id: "i1", payload: 2 } },
    ]);

    // Killed without a flush: the confirmed row is gone with the memtable, the writes are not.
    h1.host.dispose();
    a.dispose();
    const up2 = upstream();
    const h2 = open(up2);
    const b = h2.connectClient();
    b.subscribe({ spec: { model: "Issue" } as QuerySpec, mode: "rows" });
    await h2.settled();
    expect(pending(h2)).toEqual(["p1", "p2"]);
    expect(up2.sent).toEqual([]);
    up2.set("connected");
    await h2.settled();
    expect(up2.sent.map((m) => m.clientEventId)).toEqual(["p1", "p2"]);
    up2.set("connected");
    await h2.settled();
    expect(up2.sent.length).toBe(2);
    // The server re-delivers what the host's state lacks; the restored writes apply on top.
    h2.host.opfsHost!.engine!.applyServerBatch(batch([[1, null, put]], 1));
    await h2.settled();
    expect(field(b, "note")).toBe("y");
    expect(field(b, "prio")).toBe(3);
    // Another user's write: the pending command re-expands against the new row (prio 2 + 2).
    h2.host.opfsHost!.engine!.applyServerBatch(batch([[2, null, { op: "patch", model: "Issue", id: "i1", fields: { prio: 2 } } as MutationOp]], 2));
    await h2.settled();
    expect(field(b, "prio")).toBe(0);
    // A new connection sends what is still pending once more; the server drops what it committed.
    up2.set("disconnected");
    up2.set("connected");
    await h2.settled();
    expect(up2.sent.map((m) => m.clientEventId)).toEqual(["p1", "p2", "p1", "p2"]);
    // The server commits both: nothing pending, and a restart restores nothing.
    h2.host.opfsHost!.engine!.applyServerBatch(
      batch(
        [
          [3, "p1", { op: "patch", model: "Issue", id: "i1", fields: { note: "y" } } as MutationOp],
          [4, "p2", { op: "command", name: "bump", model: "Issue", id: "i1", payload: 2 } as MutationOp],
        ],
        4,
      ),
    );
    await h2.settled();
    expect(pending(h2)).toEqual([]);
    expect(field(b, "prio")).toBe(0);
    h2.host.dispose();
    const h3 = open(upstream());
    h3.connectClient().subscribe({ spec: { model: "Issue" } as QuerySpec, mode: "rows" });
    await h3.settled();
    expect(pending(h3)).toEqual([]);
    h3.host.dispose();
  });

  test("a command the host does not know is rejected at mutate", async () => {
    const h = createInProcessHost({ schema, wasm, dbName: "nocmd", commands, opfsOptions: { getOpfsRoot: async () => null } });
    const tab = h.connectClient();
    tab.subscribe({ spec: { model: "Issue" } as QuerySpec, mode: "rows" });
    tab.mutate({ op: "command", name: "nope", model: "Issue", id: "i1", payload: 1 } as MutationOp, { clientEventId: "c1" });
    await h.settled();
    expect(tab.rejects.map((r) => r.clientEventId)).toEqual(["c1"]);
    expect(tab.appliedLocalSeq).toBe(1);
    h.host.dispose();
  });
});
