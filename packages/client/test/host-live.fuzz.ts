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
import { autorun } from "@syncbase/reactive";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import { rid } from "./rid.ts";
import { ScriptedServer, killable, memoryOpfs, type ScriptedTransport } from "./scripted-server.ts";
import { queryResultFromFrame } from "../src/engine-binding.ts";
import type { SharedPortClient } from "../src/shared-syncbase-client.ts";
import type { HostEngineRequest, HostSyncRequest } from "../src/shared-syncbase-host.ts";
import {
  type LiveHostClient,
  type LiveResult,
  type LiveSubscribeRequest,
  type RowKey,
  type MutationOp,
  type OpfsDirectoryHandleLike,
  type PendingMutation,
  type QuerySpec,
  type RowState,
  type RustWasmModule,
  type SyncGroups,
  type SharedPortLike,
  Model,
  buildSchemaDescriptor,
  createInProcessHost,
  defineCommand,
  decodeWire,
  type CrdtFieldController,
  type SimpleTextDoc,
  type SyncbaseQuery,
  SimpleTextCrdtCodec,
  SyncedStore,
  crdtField,
  encodeRow,
  encodeRows,
  field,
  decodeRow,
  fromWireAggregateResult,
  isRowDeleted,
  model,
  opToRustJson,
  rowStateToRustJson,
  toWireQuerySpec,
  decodeRows,
  SimpleTextDoc as SimpleTextDocImpl,
} from "../src/index.ts";

@model({ name: "Issue", loadStrategy: "instant" })
class Issue extends Model {
  @field({ fullText: true }) accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
  @field({ type: "number", indexed: true }) accessor prio = 0;
  @field() accessor note = "";
  @crdtField(SimpleTextCrdtCodec) accessor body!: CrdtFieldController<SimpleTextDoc>;
}

/** A partial model (loaded by slices of `issueId`), for the host's partial loads. */
@model({ name: "Comment", loadStrategy: "partial" })
class Comment extends Model {
  @field({ indexed: true }) accessor issueId = "";
  @field() accessor text = "";
}

const schema = buildSchemaDescriptor([Issue, Comment]);

/** What app updates of a seed about saved data bring: a new instant model, and a partial model made instant. */
@model({ name: "Label", loadStrategy: "instant" })
class Label extends Model {
  @field() accessor text = "";
}
@model({ name: "Tag", loadStrategy: "partial" })
class PartialTag extends Model {
  @field({ indexed: true }) accessor team = "";
  @field() accessor text = "";
}
@model({ name: "Tag", loadStrategy: "instant" })
class InstantTag extends Model {
  @field({ indexed: true }) accessor team = "";
  @field() accessor text = "";
}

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

const IDS = ["a", "b", "c", "d", "e", "f"].map(rid);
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

/**
 * What the suite does to the host's engine besides the tabs' traffic: server batches, hydrations,
 * flushes, compactions and clears, as the host's sync loop does them.
 */
type EngineReq =
  | { type: "applyServerBatch"; batchJson: string }
  | { type: "hydrateRows"; rows: Uint8Array; headSeq?: number }
  | { type: "flushL0" }
  | { type: "compactAll"; tombstoneWatermark: number }
  | { type: "replace"; rows: Array<{ key: RowKey; row: RowState }>; headSeq: number };

/** A message hop of an in-process port (a microtask), so the host interleaves as with a request. */
const hop = () => new Promise<void>((r) => queueMicrotask(r));

/** Run `req` on the host's engine: ingest and jobs step through the queue themselves, the rest queue behind live queries. */
async function engineRequest(host: ReturnType<typeof createInProcessHost>, req: EngineReq): Promise<void> {
  await hop();
  const h = host.host;
  switch (req.type) {
    case "applyServerBatch":
      await h.withEngine((o) => o.applyServerBatch(req.batchJson), { stepped: true });
      break;
    case "hydrateRows":
      await h.withEngine((o) => o.hydrateRows(req.rows, req.headSeq), { stepped: true });
      break;
    case "flushL0":
      await h.withEngine((o) => o.flushL0(), { stepped: true });
      break;
    case "compactAll":
      await h.withEngine((o) => o.compactAll(req.tombstoneWatermark), { stepped: true });
      break;
    case "replace":
      await h.withEngine((o) => o.load(async (copy) => {
        if (req.rows.length > 0) await o.hydrateRows(encodeRows(req.rows), req.headSeq, copy);
        copy.complete("[]");
      }, () => {}), { stepped: true });
      break;
  }
  await hop();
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

  /** The storage the next host opens. */
  storage(): OpfsDirectoryHandleLike {
    return this.opfs;
  }

  /** The models of the app's build. */
  models: Array<typeof Issue | typeof Comment | typeof Label | typeof PartialTag> = [Issue, Comment];

  /** Extra host options (a transport, `SyncWorld`). */
  hostExtras(): Record<string, unknown> {
    return {};
  }

  async open(): Promise<void> {
    const schema = buildSchemaDescriptor(this.models);
    this.host = createInProcessHost({
      schema,
      wasm,
      dbName: "live-diff",
      commands,
      ...this.hostExtras(),
      ...(this.stepBudgetMs === 0 ? { liveUpdateBudgetMs: 0 } : {}),
      opfsOptions: {
        getOpfsRoot: async () => this.storage(),
        idleFlushMs: 0,
        autoFlushThreshold: 1_000_000,
        compactAtSegments: 1_000,
        stepBudgetMs: this.stepBudgetMs,
        ...(this.sliced ? { ingestDirectBytes: 0, ingestSlice: 1 + this.r.int(2) } : {}),
      },
    });
    // The suite's own port stays attached (a tab with no live queries), as when it sent its
    // requests on one: the host never sees its last tab go while the world runs.
    this.host.connect();
    await this.host.host.withEngine((o) => o.init(JSON.stringify(schema), "live-diff"));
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

  async rpc(req: EngineReq): Promise<void> {
    try {
      await engineRequest(this.host, req);
    } catch (err) {
      throw new Error(`${req.type}: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async server(ops: MutationOp[], cids: Array<string | null> = [], rejected: Array<{ clientEventId: string; reason: string }> = []) {
    const events = ops.map((op, i) => ({ seq: ++this.seq, clientEventId: cids[i] ?? null, op: opToRustJson(op) }));
    this.serverLog.push(...events);
    await this.rpc({ type: "applyServerBatch", batchJson: JSON.stringify({ events, rejected, headSeq: this.seq }) });
  }

  /** A tab writes while a batch applies (`serverAsync`). */
  asyncWrite(tab: number, op: MutationOp): void {
    const cid = `w${this.sentBy.size + 1}`;
    this.sent.set(cid, { op, tab });
    this.sentBy.set(cid, tab);
    this.tabs[tab]!.mutate(op, { clientEventId: cid });
  }

  /** A tab subscribes while a batch applies (`serverAsync`). */
  asyncSubscribe(tab: number): void {
    this.tabs[tab]!.subscribe(randomSpec(this.r));
  }

  unsettled(): Array<[string, { op: MutationOp; tab: number }]> {
    return [...this.sent].filter(([cid]) => !this.settledIds.has(cid));
  }

  async step(forced?: Action): Promise<Action> {
    const r = this.r;
    const action = forced ?? r.pick(ACTIONS.flatMap((a) => (["server", "local", "subscribe"].includes(a) ? [a, a, a] : [a])));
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
          else if (k === 1) this.asyncWrite(tab, randomWrite(r));
          else if (k === 2) this.asyncSubscribe(tab);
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
        await this.rpc({ type: "hydrateRows", rows: encodeRows(rows), headSeq: this.seq });
        break;
      }
      case "evict": {
        const keys = [r.pick(IDS), r.pick(IDS)].map((id) => ({ model: "Issue", id }));
        this.wasmEngine.evictRows!(JSON.stringify(keys));
        // Engine calls outside a request still reach tabs with the next host turn.
        await this.rpc({ type: "flushL0" });
        break;
      }
      case "purge":
        this.wasmEngine.purgeUnauthorizedRows!(JSON.stringify(["g:1"]));
        await this.rpc({ type: "flushL0" });
        break;
      case "flush":
        await this.rpc({ type: "flushL0" });
        break;
      case "compact":
        await this.rpc({ type: "compactAll", tombstoneWatermark: 0 });
        break;
      case "rebootstrap": {
        await this.rpc({ type: "replace", rows: [], headSeq: 0 });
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
        this.tabs[tab]!.rebind(this.host.connect());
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
          await this.rpc({ type: "applyServerBatch", batchJson: JSON.stringify({ events: missing, rejected: [], headSeq: this.seq }) });
        }
        for (const t of tabs) t.rebind(this.host.connect());
        break;
      }
      case "leaderChange": {
        // The leader goes away; a new host opens the same OPFS files and every
        // tab rebinds to it (resubscribes, re-sends unacknowledged writes).
        await this.rpc({ type: "flushL0" });
        const seq = this.seq;
        const tabs = this.tabs;
        this.host.host.dispose();
        await this.open();
        // The server's state the new host catches up to: re-deliver what OPFS lacks.
        this.seq = Math.max(seq, Number(this.wasmEngine.headSeq()));
        for (const t of tabs) t.rebind(this.host.connect());
        break;
      }
    }
    return action;
  }

  /** The host ran what is queued (`SyncWorld` does not wait for partial fetches it holds). */
  hostSettled(): Promise<void> {
    return this.host.settled();
  }

  async check(ctx: string): Promise<void> {
    await Promise.all(this.inFlight.splice(0));
    await this.hostSettled();
    const e = this.wasmEngine;
    // Each pending write of the default view once, and only writes a tab sent there.
    const pend = defaultPending(e);
    expect(new Set(pend).size, `${ctx} a pending write twice`).toBe(pend.length);
    for (const cid of pend) expect(this.sentBy.has(cid), `${ctx} pending ${cid} no tab sent`).toBe(true);
    for (const [ti, t] of this.tabs.entries()) {
      // Overlay actions on a missing (or existing) overlay fail, and all of a tab that did not connect since a clear; nothing else may.
      expect(t.errors.filter((m) => !/overlay|cleared its saved data/i.test(m)), `${ctx} tab ${ti} errors`).toEqual([]);
      for (const subId of t.subscriptions()) {
        const req = t.request(subId)!;
        // The app did not connect this tab since a clear.
        if (t.clearId === null) {
          const { ids = [], count = 0 } = t.result(subId) ?? {};
          expect([ids, count], `${ctx} tab ${ti} sub ${subId} of a refused tab`).toEqual([[], 0]);
          continue;
        }
        const { slice: _slice, ...asked } = req;
        const fresh = JSON.parse(e.liveRunFresh!(JSON.stringify({ ...asked, spec: toWireQuerySpec(req.spec) })));
        const expected = this.expectedResult(ti, subId, req, fresh);
        expect(t.result(subId), `${ctx} tab ${ti} sub ${subId} ${JSON.stringify(req)}`).toEqual(expected);
        if (process.env.LIVE_DEBUG) stat(fresh);
        if ((req.mode === "rows" || req.mode === "get") && expected && !expected.error) {
          for (const id of expected.ids ?? []) {
            const view = req.overlay ?? (req.confirmed ? "__confirmed" : undefined);
            // A server answer keeps the ids it gave until the query runs locally; a row deleted
            // since (or with a pending write over it) is checked by the held-row oracle.
            if (expected !== fresh && this.mayLackRow(ti, req, view, { model: req.spec.model, id })) continue;
            const held = t.row(req.spec.model, id, view);
            expect(held, `${ctx} tab ${ti} sub ${subId} row ${id}`).toBeDefined();
          }
        }
      }
      // Every held row is current in its view.
      for (const { view, key } of t.heldRows()) {
        const bytes = this.expectedHeldRow(ti, view, key);
        if (bytes === "unchecked") continue;
        expect(bytes, `${ctx} tab ${ti} holds ${view ?? ""}/${key.model}/${key.id}, gone`).toBeDefined();
        expect(encodeRow(t.row(key.model, key.id, view)!), `${ctx} tab ${ti} holds a stale ${view ?? ""}/${key.model}/${key.id}`).toEqual(bytes!);
      }
      expect(t.pendingWrites, `${ctx} tab ${ti} unacknowledged writes`).toBe(0);
      // A durable host keeps no re-send list in the tab.
      expect(t.unconfirmedWrites, `${ctx} tab ${ti} re-send list`).toBe(0);
      for (const rej of t.rejects) expect(this.sentBy.get(rej.clientEventId), `${ctx} tab ${ti} reject of another tab's write`).toBe(ti);
    }
  }

  /** Whether a result may name a row the tab lacks (`SyncWorld`: a server answer's row deleted since). */
  mayLackRow(_ti: number, _req: Omit<LiveSubscribeRequest, "subId">, _view: string | undefined, _key: RowKey): boolean {
    return false;
  }

  /** What a tab's subscription must show once settled: a fresh run on the host (`SyncWorld`: or the server's answer). */
  expectedResult(_ti: number, _subId: number, _req: LiveSubscribeRequest, fresh: LiveResult): LiveResult | undefined {
    return fresh;
  }

  /** The row a tab must hold, as the host's engine has it in that view (`SyncWorld`: or over a server answer's row). */
  expectedHeldRow(ti: number, view: string | undefined, key: RowKey): Uint8Array | undefined | "unchecked" {
    // A row kept from the tab's previous host while the new one has not answered every query
    // (a view keeps its old result, and its rows, until then).
    if (this.tabs[ti]?.isStale(key.model, key.id, view)) return "unchecked";
    const e = this.wasmEngine;
    return view === undefined
      ? e.get(key.model, key.id)
      : view === "__confirmed"
        ? e.getConfirmed!(key.model, key.id)
        : e.getInOverlay!(view, key.model, key.id);
  }
}

/** `clientEventId`s of the engine's default-view pending writes, sorted. */
function defaultPending(e: { pendingMutations?(): string }): string[] {
  return (JSON.parse(e.pendingMutations!()) as Array<{ clientEventId: string }>).map((p) => p.clientEventId).sort();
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

// ---------------------------------------------------------------------------
// RFC 0004 Phase 2: the main-thread cache, through the SyncedStore API
// ---------------------------------------------------------------------------

/**
 * Differential suite of the cache: every tab is a `SyncedStore` on the host
 * (the real API: models, queries, `get`, `where`, commands, CRDT edits,
 * overlays), with mounted queries (autoruns that record every value their
 * signals take). Random op streams of Phase 1 (server batches, confirms and
 * rejects, hydration, eviction, jobs, reconnect, rebootstrap, host kill,
 * leader change, updates in parts) plus mounts, unmounts, StrictMode-style
 * remounts, retention expiry, cache evictions under a small
 * `maxCachedModels`, and writes held before the host's update is delivered.
 *
 * After every step, once settled, for every store:
 * - every cached result equals a fresh run on the host engine at the same
 *   epoch (Phase 1's check, on the store's port) and every mounted view
 *   shows its entry's result;
 * - every cached row equals the host's row in its view, and every decoded
 *   model instance shows that row's fields and lifecycle;
 * - the patch layer is empty (each write was processed: applied or rejected,
 *   and a reject left no trace);
 * - no result references a row the cache cannot produce;
 * - a mounted view never took a value that differs from both the value
 *   before the step and the one after it, in a step with one change.
 * With writes in flight and the host's update held at the tab's port, every
 * row the tab holds equals the host's row (which already has the writes),
 * that is: the host's row as last sent with the patch layer on top.
 */

const CACHE_ACTIONS = [
  "server", "serverAsync", "confirm", "reject", "local", "localHeld", "command", "crdt", "overlayCreate",
  "overlayWrite", "overlayPromote", "overlayDiscard", "hydrate", "evict", "flush", "compact", "rebootstrap",
  "rebootstrapAtomic", "mount", "unmount", "remount", "strictMount", "expire", "cacheEvict", "load",
  "reconnect", "leaderChange", "hostKill", "jobStart", "jobStep", "hostJob",
] as const;
type CacheAction = (typeof CACHE_ACTIONS)[number];
/** Actions that make one change: a mounted view may only go from its old value to its new one. */
const ONE_CHANGE = new Set<CacheAction>(["server", "confirm", "reject", "local", "localHeld", "command", "crdt", "overlayWrite", "hydrate", "evict", "rebootstrapAtomic", "mount", "unmount", "remount", "strictMount", "expire", "cacheEvict", "load"]);
const cacheCovered = new Map<CacheAction, number>();
const cacheStats = { flickerChecks: 0, heldChecks: 0, partsSeen: 0, truthsShown: 0, released: 0, remountsWithoutRoundTrip: 0 };

/** A port whose incoming messages can be held (a tab whose host update is not delivered yet). */
function gatedPort(port: SharedPortLike) {
  const held: Array<{ data: unknown }> = [];
  const listeners = new Set<(ev: { data: unknown }) => void>();
  let closed = false;
  port.addEventListener("message", (ev) => {
    if (closed) held.push(ev);
    else for (const l of listeners) l(ev);
  });
  const gated: SharedPortLike = {
    postMessage: (d, t) => port.postMessage(d, t),
    addEventListener: (_t, l) => listeners.add(l),
    removeEventListener: (_t, l) => listeners.delete(l),
  };
  return {
    port: gated,
    hold: () => {
      closed = true;
    },
    release: () => {
      closed = false;
      for (const ev of held.splice(0)) for (const l of listeners) l(ev);
    },
  };
}

/** A decoded instance's scalar fields (what the suite's models declare). */
function modelFields(m: Model): Record<string, unknown> {
  if (m instanceof Comment) return { issueId: m.issueId, text: m.text };
  const it = m as Issue;
  return { title: it.title, status: it.status, prio: it.prio, note: it.note };
}

/** A row's scalar fields with the model's initializers for the ones it lacks (what an instance shows). */
function withDefaults(model: string, f: Record<string, unknown>): Record<string, unknown> {
  if (model === "Comment") return { issueId: f.issueId ?? "", text: f.text ?? "" };
  return { title: f.title ?? "", status: f.status ?? "todo", prio: f.prio ?? 0, note: f.note ?? "" };
}

/** What a view shows of a row: liveness, sync groups and scalar fields. */
function visible(row: RowState | undefined | null): unknown {
  if (!row || isRowDeleted(row)) return null;
  const fields: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(row.fields)) if (v.kind === "scalar") fields[k] = v.value;
  return { fields, syncGroups: [...row.syncGroups].sort() };
}

interface Mount {
  store: number;
  label: string;
  read: () => unknown;
  values: unknown[];
  stop: (() => void) | null;
  /** The issue whose comment slice the view reads (partial-slice views). */
  slice?: string;
  /** A view of the whole partial model (no slice): the replica's rows first, then the server's answer. */
  model?: boolean;
  /** A page of so many rows: which rows follow them, only the server knows. */
  limit?: number | null;
  /** Index of the first value of the current mount, and of the first value not checked yet. */
  since?: number;
  checked?: number;
  /** Mounted by this step (a view of a slice may go pending, the server's answer, the replica's). */
  fresh?: boolean;
  /**
   * What the one-change check compares (a slice view's ids): a write's fields show at once
   * from the patch layer, or through a server answer's row, and its membership one round trip
   * later, or at going local (RFC 0004 sections 6.5 and 6.8).
   */
  project?: (v: unknown) => unknown;
  /** A view of two rows that every commit changes together, and its first value not checked yet. */
  pair?: boolean;
  pairChecked?: number;
  /** Its query and (projected) value: what the engine gives for it is right while the replica holds its model or slice whole. */
  query?: { req: Omit<LiveSubscribeRequest, "subId">; value: (r: LiveResult) => unknown };
  /** What the query gave before the first write of this step and after each one, in order. */
  truths?: string[];
}

class CacheWorld extends World {
  stores: SyncedStore[] = [];
  gates: Array<ReturnType<typeof gatedPort>> = [];
  mounts: Mount[] = [];
  readonly maxCached: number;
  readonly retainMs = 600_000;

  constructor(seed: number, tabCount: number) {
    super(seed, tabCount);
    this.maxCached = this.r.pick([3, 6, 5_000]);
  }

  connectStore(i: number): SharedPortLike {
    const g = gatedPort(this.host.connect());
    this.gates[i] = g;
    return g.port;
  }

  /** The groups a tab opens with. */
  firstGroups: SyncGroups = [];

  /** Schema version of the host and its stores (`reopen` moves it on). */
  schemaVersion = 1;

  /** Who uses the tabs opened from now on. */
  user = "u";

  /** Store `i` (a tab) on the current host, replacing the one there was. */
  makeStore(i: number): SyncedStore {
    const port = this.connectStore(i);
    // The same user's tab after a reopen: the groups it had.
    const prev = this.stores[i];
    const store = new SyncedStore({
      userId: this.user, models: this.models,
      syncGroups: prev ? prev.syncGroups : this.firstGroups,
      host: { connect: () => port, dbName: "live-diff", upstream: this.host.upstream },
      maxCachedModels: this.maxCached,
      dehydrateAfterMs: this.retainMs,
      schemaVersion: this.schemaVersion,
    });
    this.stores[i] = store;
    const client = store.cache!.client;
    // Writes the store sends, by tab (Phase 1's checks: pending writes and rejects name a tab's write).
    const mutate = client.mutate.bind(client);
    client.mutate = (op, opts = {}) => {
      const seq = mutate(op, opts);
      if (opts.clientEventId) this.sentBy.set(opts.clientEventId, i);
      return seq;
    };
    client.onUpdate((_h, ev) => {
      if (ev.more) cacheStats.partsSeen++;
    });
    this.tabs[i] = client;
    return store;
  }

  override async start(): Promise<void> {
    await this.open();
    for (let i = 0; i < this.tabCount; i++) this.makeStore(i);
    for (let i = 0; i < 2 * this.tabCount; i++) this.mount(this.r.int(this.tabCount));
    await this.checkCache("start", null);
  }

  /** A random view on a random store: a page, a count, an aggregate, a point read or a `where` collection. */
  mount(si: number, reuse?: Mount): Mount {
    const store = this.stores[si]!;
    let m = reuse;
    if (!m) {
      const r = this.r;
      const req = randomSpec(r);
      const spec = req.spec;
      const q = (): SyncbaseQuery<Issue> => {
        let x = store.query(Issue);
        if (spec.filter) x = x.whereExpr(spec.filter);
        for (const so of spec.sort ?? []) x = x.orderBy(so.field as never, so.direction ?? "asc");
        if (spec.limit != null) x = x.limit(spec.limit);
        if (spec.offset != null) x = x.offset(spec.offset);
        if (spec.includeTotal) x = x.withTotal();
        if (req.overlay) x = x.inOverlay(req.overlay);
        return x;
      };
      const kind = r.pick(["page", "page", "count", "aggregate", "get", "where"] as const);
      const id = r.pick(IDS);
      const status = r.pick(STATUSES);
      const read =
        kind === "page"
          ? () => {
              const p = q().page();
              return { ids: p.items.map((i) => i.id), total: p.total, hasNext: p.hasNext };
            }
          : kind === "count"
            ? () => q().count()
            : kind === "aggregate"
              ? () => JSON.stringify(q().aggregate({ groups: [{ name: "s", field: "status", form: "value" }], measures: [{ name: "n", kind: "countAll" }] } as never))
              : kind === "get"
                ? () => {
                    const it = store.get(Issue, id);
                    return it ? { id, title: it.title, status: it.status, prio: it.prio, note: it.note } : null;
                  }
                : () => store.where(Issue, "status", status).current.map((i) => i.id);
      m = { store: si, label: `${kind}${kind === "get" ? `:${id}` : ""}`, read, values: [], stop: null };
      const { filter, limit: _l, offset: _o, includeTotal: _t, ...rest } = spec;
      const over = req.overlay ? { overlay: req.overlay } : {};
      const matching = { model: rest.model, ...(filter ? { filter } : {}) };
      if (kind === "page") m.query = { req: { spec: { ...spec, aggregate: undefined }, mode: "rows", ...over }, value: (x) => ({ ids: x.ids ?? [], total: x.total, hasNext: x.hasNext ?? false }) };
      else if (kind === "count") m.query = { req: { spec: matching, mode: "count", ...over }, value: (x) => x.count };
      else if (kind === "aggregate") {
        const aggregate = { groups: [{ name: "s", field: "status", form: "value" }], measures: [{ name: "n", kind: "countAll" }] };
        m.query = { req: { spec: { ...matching, aggregate } as QuerySpec, mode: "aggregate", ...over }, value: (x) => JSON.stringify(fromWireAggregateResult(x.aggregate as never)) };
      } else if (kind === "where") {
        m.query = { req: { spec: { model: "Issue", filter: { type: "eq", field: "status", value: status }, sort: [{ field: "id", direction: "asc" }] } as QuerySpec, mode: "rows" }, value: (x) => x.ids ?? [] };
      }
      if (kind === "get") void store.load(Issue, id);
      this.mounts.push(m);
    }
    const mm = m;
    mm.stop?.();
    mm.since = mm.values.length;
    mm.stop = autorun(() => {
      let v: unknown;
      try {
        v = mm.read();
      } catch (err) {
        v = `error: ${err instanceof Error ? err.message : String(err)}`;
      }
      mm.values.push(v);
    });
    return mm;
  }

  /** The host was open when this step began: one that just opened may be empty or behind. */
  private noting = false;

  /** Note what the views show by rights around each write: a step may hold several (a tab's write, then a catch-up). */
  override async open(): Promise<void> {
    this.noting = false;
    for (const m of this.mounts) m.truths = undefined;
    await super.open();
    const e = this.wasmEngine;
    const host = this.host.host;
    const note = (first: boolean) => {
      // Inside a change of several steps, tabs are not to see the states in between.
      if (!this.noting || host.opfsHost?.updatesHeld) return;
      for (const m of this.mounts) {
        if (!m.stop || !m.query || (first && m.truths)) continue;
        if (m.slice !== undefined && !host.sync.sliceLoaded(host.opfsHost!, { model: "Comment", indexName: "issueId", keyValue: m.slice })) continue;
        const r = JSON.parse(e.liveRunFresh!(JSON.stringify({ ...m.query.req, subId: 0, spec: toWireQuerySpec(m.query.req.spec) }))) as LiveResult;
        (m.truths ??= []).push(r.error ? "error" : JSON.stringify(m.query.value(r)));
      }
    };
    const noted = <A extends unknown[], R>(write: (...a: A) => R) => (...a: A): R => {
      note(true);
      const out = write(...a);
      note(false);
      return out;
    };
    const opfsHost = host.opfsHost!;
    const asOneChange = opfsHost.asOneChange.bind(opfsHost);
    opfsHost.asOneChange = (work) => {
      note(true);
      return asOneChange(work);
    };
    e.finishLoad = noted(e.finishLoad.bind(e));
    e.applyServerBatch = noted(e.applyServerBatch!.bind(e));
    e.liveMutate = noted(e.liveMutate!.bind(e));
  }

  async settleAll(): Promise<void> {
    for (let i = 0; i < 4; i++) {
      await Promise.all(this.inFlight.splice(0));
      await this.host.settled();
      for (const st of this.stores) await st.settled();
    }
    await this.host.settled();
  }

  /** A write through the store's API (`Model` methods, `runCommand`); returns its Promise. */
  apiWrite(si: number, op: MutationOp): Promise<unknown> {
    const store = this.stores[si]!;
    const pooled = store.cache!.pool(undefined, "Issue").get(op.id);
    switch (op.op) {
      case "put":
        if (pooled && !pooled.isDeleted) {
          const it = pooled as Issue;
          Object.assign(it, op.fields);
          return it.save();
        }
        return store.create(Issue, op.fields, { id: op.id, syncGroups: op.syncGroups }).save();
      case "patch":
        if (!pooled || pooled.isDeleted) return Promise.resolve();
        Object.assign(pooled as Issue, op.fields);
        return pooled.save();
      case "delete":
        if (!pooled || pooled.isDeleted) return Promise.resolve();
        return pooled.delete();
      case "command": {
        const cmd = commands.find((c) => c.name === op.name)!;
        return store.runCommand(cmd as never, op.id, op.payload as never);
      }
      default:
        return Promise.resolve();
    }
  }

  async cacheStep(forced?: CacheAction): Promise<CacheAction> {
    const r = this.r;
    const action = forced ?? r.pick(CACHE_ACTIONS.flatMap((a) => (["server", "local", "mount"].includes(a) ? [a, a] : [a])));
    const si = r.int(this.stores.length);
    const store = this.stores[si]!;
    const quiet = (p: Promise<unknown>) => {
      this.inFlight.push(p.then(() => undefined, () => undefined));
    };
    switch (action) {
      case "server":
      case "serverAsync":
      case "confirm":
      case "reject":
      case "hydrate":
      case "evict":
      case "flush":
      case "compact":
      case "rebootstrap":
      case "jobStart":
      case "jobStep":
      case "hostJob":
        // Host-side changes (Phase 1's ops; `serverAsync` also writes through tabs' ports).
        await this.hostOp(action);
        break;
      case "local": {
        const op = randomWrite(r);
        if (op.op === "command") break;
        quiet(this.apiWrite(si, op));
        break;
      }
      case "localHeld": {
        // Writes in flight: the host processes them, the tab's update waits at its port.
        await this.settleAll();
        const gate = this.gates[si]!;
        gate.hold();
        for (let i = 0, n = 1 + r.int(3); i < n; i++) {
          const op = randomWrite(r);
          if (op.op === "command") continue;
          quiet(this.apiWrite(si, op));
        }
        await this.host.settled();
        this.checkHeld(si);
        gate.release();
        break;
      }
      case "command": {
        const id = r.pick(IDS);
        const op = r.chance(0.5)
          ? ({ op: "command", name: "bump", model: "Issue", id, payload: 1 + r.int(3) } as MutationOp)
          : ({ op: "command", name: "spread", model: "Issue", id, payload: r.pick(["x", "y"]) } as MutationOp);
        quiet(this.apiWrite(si, op));
        break;
      }
      case "crdt": {
        const it = store.cache!.pool(undefined, "Issue").get(r.pick(IDS)) as Issue | undefined;
        if (it && !it.isDeleted) it.body.doc.append(`c${si}`, r.pick(WORDS), Date.now() + r.int(1000));
        break;
      }
      case "overlayCreate":
        try {
          store.createOverlay(OVERLAY, { fromOptimistic: r.chance(0.5) });
        } catch {}
        break;
      case "overlayWrite": {
        const op = randomWrite(r);
        quiet(store.applyLocalToOverlay(OVERLAY, op));
        break;
      }
      case "overlayPromote":
        if (store.listOverlays().includes(OVERLAY)) quiet(store.promoteOverlay(OVERLAY));
        break;
      case "overlayDiscard":
        store.discardOverlay(OVERLAY);
        break;
      case "rebootstrapAtomic": {
        // The confirmed state replaced in one step (the host's rebootstrap, `HostSync.rebootstrap`).
        await this.settleAll();
        const rows = IDS.slice(0, 2 + r.int(4)).map((id) => {
          const f = fieldsOf(r);
          return { key: { model: "Issue", id }, row: { fields: Object.fromEntries(Object.entries(f).map(([k, v]) => [k, { seq: 1, kind: "scalar", value: v }])), deletedAt: null, recreatedSeq: 0, syncGroupsSeq: 1, syncGroups: [], updatedSeq: 1 } as unknown as RowState };
        });
        this.seq = 1;
        this.serverLog = [];
        await this.rpc({ type: "replace", rows, headSeq: 1 });
        break;
      }
      case "mount":
        this.mount(si);
        break;
      case "unmount": {
        const live = this.mounts.filter((m) => m.stop);
        if (live.length === 0) break;
        const m = live[r.int(live.length)]!;
        m.stop!();
        m.stop = null;
        break;
      }
      case "remount": {
        // Within the retention window: no round trip, the last value at once.
        const idle = this.mounts.filter((m) => !m.stop);
        if (idle.length === 0) break;
        const m = idle[r.int(idle.length)]!;
        const updates = this.stores[m.store]!.cache!.client.updates;
        // The entry kept its subscription while unmounted, so the remount shows its current
        // value at once (the flicker check below sees an empty-then-full).
        this.mount(m.store, m);
        await Promise.resolve();
        if (this.stores[m.store]!.cache!.client.updates === updates) cacheStats.remountsWithoutRoundTrip++;
        break;
      }
      case "strictMount": {
        // React StrictMode: mount, unmount, mount in one turn; one subscription, kept.
        const m = this.mount(si);
        const subs = store.cache!.client.subscriptions().length;
        m.stop!();
        m.stop = null;
        this.mount(si, m);
        expect(store.cache!.client.subscriptions().length, "StrictMode remount resubscribed").toBe(subs);
        break;
      }
      case "expire":
        // Retention ran out for everything unmounted.
        store.cache!.sweep(Date.now() + 2 * this.retainMs);
        break;
      case "cacheEvict":
        store.dehydrateUnused(r.int(4));
        break;
      case "load":
        // In a tab that did not connect since a clear it waits until the tab does.
        if (store.cache!.client.clearId !== null) quiet(store.load(Issue, r.pick(IDS)));
        break;
      case "reconnect":
        store._rebindHost(this.connectStore(si));
        break;
      case "leaderChange":
      case "hostKill":
        await this.hostOp(action);
        for (let i = 0; i < this.stores.length; i++) this.stores[i]!._rebindHost(this.connectStore(i));
        break;
    }
    return action;
  }

  // `serverAsync`: through the store's API, as everything a store's client does goes through its cache.
  override asyncWrite(tab: number, op: MutationOp): void {
    if (op.op === "command") return;
    this.inFlight.push(this.apiWrite(tab, op).then(() => undefined, () => undefined));
  }

  override asyncSubscribe(tab: number): void {
    this.mount(tab);
  }

  /** Phase 1's host-side ops (tabs are the stores' clients; rebinds are done by the caller). */
  async hostOp(action: Action | "leaderChange" | "hostKill"): Promise<void> {
    const r = this.r;
    switch (action) {
      case "confirm":
      case "reject": {
        // A write a store sent that the host still has pending.
        const pend = JSON.parse(this.wasmEngine.pendingMutations!()) as Array<{ clientEventId: string; op: Record<string, unknown> }>;
        if (pend.length === 0) return;
        const p = pend[r.int(pend.length)]!;
        const events = action === "confirm" ? [{ seq: ++this.seq, clientEventId: p.clientEventId, op: p.op }] : [];
        this.serverLog.push(...events);
        await this.rpc({ type: "applyServerBatch", batchJson: JSON.stringify({ events, rejected: action === "reject" ? [{ clientEventId: p.clientEventId, reason: "denied" }] : [], headSeq: this.seq }) });
        return;
      }
      case "leaderChange":
      case "hostKill": {
        if (action === "leaderChange") await this.rpc({ type: "flushL0" });
        const seq = this.seq;
        this.host.host.dispose();
        await this.open();
        const head = Number(this.wasmEngine.headSeq());
        const missing = this.serverLog.filter((e) => e.seq > head);
        if (missing.length > 0) {
          await this.rpc({ type: "applyServerBatch", batchJson: JSON.stringify({ events: missing, rejected: [], headSeq: seq }) });
        }
        this.seq = Math.max(seq, Number(this.wasmEngine.headSeq()));
        return;
      }
      default: {
        // Reuse Phase 1's step for the host-side kinds by forcing its pick.
        await this.step(action as Action);
      }
    }
  }

  /** Writes in flight, the host's update held: rows the tab holds show the host's rows. */
  checkHeld(si: number): void {
    const store = this.stores[si]!;
    const cache = store.cache!;
    // Another tab cleared the saved data since this one connected: the host refused these writes,
    // and its refusal is held too.
    if (cache.client.clearId === null) return;
    cacheStats.heldChecks++;
    const e = this.wasmEngine;
    expect(cache.pendingPatches, "held writes are in the patch layer").toBeGreaterThanOrEqual(0);
    for (const { view, key } of cache.client.heldRows()) {
      if (view !== undefined) continue;
      // The host's row in the tab's view (over a server answer's row, for a remotely answered view).
      const bytes = this.expectedHeldRow(si, view, key);
      if (bytes === "unchecked") continue;
      const host = bytes ? decodeRow(bytes) : null;
      expect(visible(cache.row(view, key.model, key.id)), `held write: ${key.model}/${key.id} as the tab shows it`).toEqual(visible(host));
      const m = cache.pool(undefined, key.model).get(key.id);
      if (m && !m._isLazy && visible(host)) {
        const f = (visible(host) as { fields: Record<string, string | number> }).fields;
        expect(modelFields(m), `held write: model ${key.model}/${key.id}`).toEqual(withDefaults(key.model, f));
      }
    }
  }

  async checkCache(ctx: string, action: string | null): Promise<void> {
    const before = this.mounts.map((m) => m.values.length);
    await this.settleAll();
    this.noting = true;
    await this.check(ctx);
    const e = this.wasmEngine;
    for (const [si, store] of this.stores.entries()) {
      const cache = store.cache!;
      // A processed write over a row kept from the previous host shows until the new host sends
      // the row (RFC 0004 10.9): the only patches left once settled.
      expect(cache.pendingPatches - cache.keptPatches, `${ctx} store ${si} patch layer after settle`).toBe(0);
      for (const entry of cache.entries()) {
        const r = entry.result;
        if (!r || r.error || (entry.req.mode !== "rows" && entry.req.mode !== "get")) continue;
        const shown: string[] = [];
        for (const id of r.ids ?? []) {
          const bound = entry.slice ? { ...entry.req, slice: entry.slice } : entry.req;
          if (this.mayLackRow(si, bound, entry.view, { model: entry.model, id }) && !cache.client.has(entry.model, id, entry.view)) continue;
          expect(cache.client.has(entry.model, id, entry.view), `${ctx} store ${si} result ${entry.key} references ${id} it cannot produce`).toBe(true);
          shown.push(id);
        }
        expect(cache.items(entry, r).map((m) => m.id), `${ctx} store ${si} items of ${entry.key}`).toEqual(shown);
      }
      // Decoded instances show their row.
      for (const view of [undefined, OVERLAY, "__confirmed"]) {
        for (const model of ["Issue", "Comment"]) {
          for (const [id, m] of cache.pool(view, model)) {
            if (m._isLazy) continue;
            const row = cache.row(view, model, id);
            const v = visible(row) as { fields: Record<string, string | number> } | null;
            if (!cache.client.has(model, id, view)) continue;
            expect(m.isDeleted, `${ctx} store ${si} ${view ?? ""}/${model}/${id} lifecycle`).toBe(v === null);
            if (!v) continue;
            expect(modelFields(m), `${ctx} store ${si} ${view ?? ""}/${model}/${id} fields`).toEqual(withDefaults(model, v.fields));
            if (view === undefined) {
              const bytes = this.expectedHeldRow(si, undefined, { model, id });
              if (bytes === "unchecked") continue;
              expect(visible(bytes ? decodeRow(bytes) : null), `${ctx} store ${si} ${model}/${id} equals the host's`).toEqual(v);
            }
          }
        }
      }
      cacheStats.released += cache.stats.released;
    }
    for (const [mi, m] of this.mounts.entries()) {
      if (!m.stop) continue;
      let now: unknown;
      try {
        now = m.read();
      } catch (err) {
        now = `error: ${err instanceof Error ? err.message : String(err)}`;
      }
      expect(m.values.at(-1), `${ctx} mount ${m.label} shows the cached value`).toEqual(now);
      // A view of a slice mounted by this step shows pending, then the server's answer, then the
      // replica's (which differs when a write landed in between): checked by `checkSliceViews` and
      // the result oracle, not as one change.
      const remoteFirst = m.fresh === true && m.slice !== undefined;
      m.fresh = false;
      const truths = m.truths;
      m.truths = undefined;
      // A view of the whole partial model shows the replica's part, then the server's answer: two changes by design.
      if (action && !remoteFirst && !m.model && (ONE_CHANGE.has(action as CacheAction) || ONE_CHANGE_SYNC.has(action as SyncAction) || ONE_CHANGE_SLICE.has(action as SliceAction))) {
        cacheStats.flickerChecks++;
        const seen = m.values.slice(Math.max(0, before[mi]! - 1)).map((v) => (m.project ? m.project(v) : v));
        const prev = seen[0];
        const last = seen.at(-1);
        let after = 0;
        for (const v of seen.slice(1, -1)) {
          let ok = JSON.stringify(v) === JSON.stringify(prev) || JSON.stringify(v) === JSON.stringify(last);
          // Rows of a lost sync group leave a page the server answered at once; its total, which only
          // the server knows, follows with the next answer (RFC 0004 section 6.8, seed 7700070).
          if (!ok && action === "revoke" && m.slice !== undefined) {
            const [p, now, l] = [prev, v, last] as Array<{ ids?: string[]; total?: number }>;
            ok = now!.total !== undefined && now!.total === p!.total && JSON.stringify(now!.ids) === JSON.stringify(l!.ids);
          }
          if (!ok) {
            const at = (truths ?? []).indexOf(JSON.stringify(v), after);
            ok = at >= 0;
            if (ok) {
              after = at + 1;
              cacheStats.truthsShown++;
            }
          }
          expect(ok, `${ctx} mount ${m.label} flickered: ${JSON.stringify(seen)}`).toBe(true);
        }
      }
    }
  }
}

// ---------------------------------------------------------------------------
// RFC 0004 Phase 2b: the host's sync loop against a scripted server
// ---------------------------------------------------------------------------

/**
 * The cache world with the host's sync loop (`host-sync.ts`) against a scripted server
 * (`scripted-server.ts`): every server-side change goes through the host's transport. The
 * server's own state is a Rust engine; it commits other clients' writes and the writes the
 * host sent when a step says so (or rejects them), delivers batches live, drops one (a
 * sequence gap), trims its log (a rebootstrap), drops and restores the connection, revokes a
 * sync group, commits a third client's
 * CRDT update, and serves bootstraps, catch-up deltas and partial loads. A fresh host with an
 * empty replica bootstraps in slices with views mounted and mounting meanwhile.
 *
 * Besides the cache world's checks, after every step:
 * - a write leaves the host's pending queue only when the server committed or rejected it,
 *   or its row was evicted or purged from the host;
 * - the host's pending writes keep the order they were made in, across host kills and reopens;
 * - when the transport is connected and quiet (nothing in the server's inbox, nothing held
 *   or dropped, nothing pending in the host), the host engine's confirmed state equals the
 *   server's for the host's sync groups (instant rows; partial rows of loaded slices), except
 *   rows a step evicted locally;
 * - views mounted during a first bootstrap show nothing but pending, then the final result.
 * At the end of every seed the server processes everything and, once quiet, the host equals
 * the server and every write a store made that the host or server did not reject (and that
 * no eviction dropped) was applied by the server exactly once.
 */
const SYNC_ACTIONS = [
  ...CACHE_ACTIONS,
  "upDrop", "upRestore", "gap", "walTrim", "groups", "revoke", "partial", "partialUnload",
  "crdtRemote", "storeOffline", "storeOnline", "freshBootstrap", "serverDown", "reopen", "offlineEdits",
] as const;
type SyncAction = (typeof SYNC_ACTIONS)[number];
/**
 * What a seed `with access` adds, from a stream of its own: a server that says which sync groups
 * the user has and a transport that repairs on every connect (as `WebSocketSyncTransport`), with
 * access lost and gained while the app is open, away or closed, a host killed at any point of a
 * bootstrap, a server that answers no query for longer than a view waits, and commits that
 * change two rows, which no view may show in two halves.
 */
const ACCESS_ACTIONS = ["accessLost", "accessGained", "restart", "killInBootstrap", "queriesHang", "pair"] as const;
type AccessAction = (typeof ACCESS_ACTIONS)[number];
const accessCovered = new Map<AccessAction, number>();
/**
 * What a seed about `saved` data adds to one with access, from another stream: what the client saves
 * and what it says that covers, against everything that may come in between. The app clears it at
 * any point of a load, a reload, a save or an edit; an update brings a new instant model or makes
 * a partial one instant; access changes between any two answers, also for one answer; access
 * comes back without a reconnect; and the device goes to its next user, with drafts, unsent writes, a
 * tab that never connected and a new host around it. Its pairs are also read by one view. In every
 * second seed the tabs ask for all groups instead of naming them.
 */
const SAVED_ACTIONS = ["clear", "update", "accessBetween", "lapse", "granted", "nextUser"] as const;
type SavedAction = (typeof SAVED_ACTIONS)[number];
const savedCovered = new Map<SavedAction, number>();
const PAIR = ["pair-a", "pair-b"].map(rid);
const PAIR_SLICE = rid("pair");
const ONE_CHANGE_SYNC = new Set<SyncAction>(["partial", "crdtRemote", "revoke", "walTrim", "freshBootstrap"]);
const syncCovered = new Map<SyncAction, number>();
const syncStats = { pairChecks: 0, bothChecks: 0, updatedModelChecks: 0, lateChecks: 0, windowChecks: 0, modelViews: 0, remoteAnswers: 0, handovers: 0, sliceViewChecks: 0, slicesInUseKept: 0, migratedRows: 0, migratedOps: 0, reopens: 0, lastEditChecks: 0, quietChecks: 0, heldDuringBootstrap: 0, gaps: 0, rebootstraps: 0, partitionedSeeds: 0, exactlyOnce: 0, finalConverged: 0 };

const rowKey = (model: string, id: string) => `${model}\u0000${id}`;

/**
 * Partial-slice actions (RFC 0004 section 6.8), drawn from their own stream: views of comment
 * slices (pages, counts, collections), their loads, unloads and expiry, comment writes by the
 * server and by tabs, and hand-overs from the server's answer to the replica's with writes in
 * between (the slice's fetch completing, failing as the server goes down, or completing after
 * every tab went offline), and a view mounted while every tab is offline.
 */
const SLICE_ACTIONS = [
  "sliceMount", "sliceUnmount", "sliceLoad", "sliceUnload", "sliceExpire", "commentServer", "commentLocal",
  "handover", "handoverFail", "handoverOffline", "offlineMount",
] as const;
type SliceAction = (typeof SLICE_ACTIONS)[number];
/** Slice actions that make one change: a mounted view may only go from its old value to its new one. */
const ONE_CHANGE_SLICE = new Set<SliceAction>(["sliceMount", "sliceLoad", "sliceUnload", "sliceExpire", "commentServer", "commentLocal"]);
const sliceCovered = new Map<SliceAction, number>();
const SLICE_IDS = IDS.slice(0, 4);
const COMMENT_IDS = ["c0", "c1", "c2", "c3", "c4", "c5"].map(rid);

/** A server answer to `POST /sync/query` as the scripted server gave it. */
interface Answer {
  n: number;
  key: string;
  ids: string[];
  total?: number;
  rows: Map<string, RowState>;
  headSeq: number;
}

/** The query the host asks the server for a held subscription (`remoteAnswer` in the host). */
function remoteSpec(req: LiveSubscribeRequest): QuerySpec {
  const { select: _select, ...spec } = req.spec;
  return req.mode === "count" ? { ...spec, limit: 1, includeTotal: true } : spec;
}
const answerKey = (spec: QuerySpec) => JSON.stringify(spec);
/** What puts a comment in a list, and who may read it. */
interface CommentRow {
  issueId?: string;
  groups: readonly string[];
}
const commentRow = (row: RowState | null): CommentRow | null =>
  row && { issueId: row.fields.issueId?.value as string | undefined, groups: row.syncGroups };
const isPending = (json: string) => json === '"error: [object Promise]"';

class SyncWorld extends CacheWorld {
  readonly srv: ScriptedServer;
  transport: ScriptedTransport | null = null;
  readonly partitioned: boolean;
  /** Writes the host had pending at some point (what the server must apply once). */
  readonly everPending = new Set<string>();
  /** Writes a host eviction or purge dropped (their row went). */
  readonly dropped = new Set<string>();
  /** Rows a step evicted from the host on its own (not the server's state any more). */
  readonly locallyEvicted = new Set<string>();
  /** Writes an earlier host said it dropped. */
  private readonly reportedBefore = new Set<string>();
  private lastPending = new Map<string, { model: string; id: string }>();
  private testEvicting = false;

  /**
   * Partial-slice views (RFC 0004 section 6.8) and their actions draw from their own stream, so
   * a seed replays its main stream as it did before they existed (`slices: false` turns them off).
   */
  readonly r3: Rng;
  slicesOn = true;
  /** Views of the whole partial model (no slice), from a stream of their own for the same reason (`SYNC_MODEL_VIEWS=0` turns them off). */
  readonly r4: Rng;
  modelViewsOn = process.env.SYNC_MODEL_VIEWS !== "0";
  /** The server's answers to `remoteQuery`, in order: what a remotely answered view may show. */
  readonly answers: Answer[] = [];
  /** Per store tab and subscription: the answers recorded before it subscribed (`answers.length`). */
  readonly subFloor = new Map<string, number>();
  /** Per store tab and subscription: the result it had when its host went (a rebind keeps it until the new host answers). */
  readonly beforeRebind = new Map<string, string>();
  /** Partial fetches wait (a slow `/sync/partial`) until `releasePartials`; `failPartials` makes them fail. */
  partialsHeld = false;
  failPartials = false;
  private heldPartials: Array<() => void> = [];

  constructor(seed: number, tabCount: number, readonly withAccess = false, readonly aboutSaved = false) {
    super(seed, tabCount);
    this.r7 = rng(seed ^ 0x3c6ef372);
    if (aboutSaved) {
      this.models = [Issue, Comment, PartialTag];
      this.firstGroups = seed % 2 === 0 ? "all" : ["g:1", "g:2"];
    }
    this.r6 = rng(seed ^ 0x6c62272e);
    this.r3 = rng(seed ^ 0x2545f491);
    this.r4 = rng(seed ^ 0x1b873593);
    this.r2 = rng(seed ^ 0x5bd1e995);
    this.r5 = rng(seed ^ 0x38495ab5);
    this.partitioned = seed % 3 === 0;
    if (this.partitioned) syncStats.partitionedSeeds++;
    this.srv = new ScriptedServer(wasm, aboutSaved ? buildSchemaDescriptor([Issue, Comment, Label, InstantTag]) : schema, commands, {
      ...(this.partitioned ? { partitions: ["p1", "p2"] } : {}),
      ...(withAccess ? { access: ["g:1", "g:2"] } : {}),
    });
  }

  override hostExtras(): Record<string, unknown> {
    if (this.transport) {
      this.transport.disconnect();
      this.srv.transports.delete(this.transport);
    }
    this.transport = this.srv.transport(buildSchemaDescriptor(this.models));
    this.instrumentTransport(this.transport);
    return {
      transport: this.transport,
      bootstrapChunkRows: 1 + this.r.int(3),
      schemaVersion: this.schemaVersion,
      // Each version's step leaves rows as they are (the server's rows do not change), so the
      // host must still equal the server afterwards; the step counts the rows it saw.
      migrations: Array.from({ length: this.schemaVersion - 1 }, (_, v) => ({
        fromVersion: v + 1,
        toVersion: v + 2,
        up: (row: RowState) => {
          syncStats.migratedRows++;
          return row;
        },
        upOp: (op: MutationOp) => {
          syncStats.migratedOps++;
          return op;
        },
      })),
    };
  }

  /** `answers.length` when the current host opened: answers before it went to another host. */
  hostFloor = 0;

  override async open(): Promise<void> {
    this.hostFloor = this.answers.length;
    for (const d of this.host?.host.opfsHost?.droppedWrites ?? []) if (d.clientEventId) this.reportedBefore.add(d.clientEventId);
    await super.open();
    const rows = [...this.hostRows()].map(([key, row]) => [...key.split("\u0000"), commentRow(row)] as [string, string, CommentRow]);
    this.since.opened.push({ groups: this.host.host.opfsHost!.syncGroups ?? [], comments: new Map(rows.flatMap(([model, id, c]) => (model === "Comment" ? [[id, c]] : []))) });
    // Rows a step evicts on its own (Phase 1's `evict` and `jobStart`): no longer the server's state here.
    const e = this.wasmEngine;
    const evictRows = e.evictRows!.bind(e);
    e.evictRows = (keysJson: string) => {
      if (this.testEvicting) for (const k of JSON.parse(keysJson) as Array<{ model: string; id: string }>) this.locallyEvicted.add(rowKey(k.model, k.id));
      return evictRows(keysJson);
    };
    const startJob = e.startJob.bind(e);
    e.startJob = (kind: string, arg: number | null, keysJson: string | null) => {
      if (this.testEvicting && kind === "evict" && keysJson) for (const k of JSON.parse(keysJson) as Array<{ model: string; id: string }>) this.locallyEvicted.add(rowKey(k.model, k.id));
      return startJob(kind, arg, keysJson);
    };
  }

  serverWrites(n: number): Array<{ op: MutationOp }> {
    return Array.from({ length: n }, () => ({ op: randomWrite(this.r) }));
  }

  override async start(): Promise<void> {
    // The server has rows before the first host opens: the first bootstrap brings them.
    this.srv.commit(IDS.map((id) => ({ op: { op: "put", model: "Issue", id, fields: fieldsOf(this.r), syncGroups: this.r.chance(0.3) ? [this.r.pick(["g:1", "g:2"])] : [] } as MutationOp })));
    this.srv.commit(IDS.slice(0, 3).map((id, i) => ({ op: { op: "put", model: "Comment", id: rid(`c${i}`), fields: { issueId: id, text: "hi" }, syncGroups: [] } as MutationOp })));
    if (this.withAccess) this.commitPair();
    if (this.aboutSaved) this.commitTags();
    await super.start();
    if (this.withAccess) this.mountPairs(this.r6.int(this.stores.length));
    // Connect while views are mounted, and mount more while the first bootstrap runs.
    const connecting = this.stores.map((st) => st.connect().catch(() => {}));
    const during = [this.mount(this.r.int(this.stores.length)), this.mount(this.r.int(this.stores.length))];
    await Promise.all(connecting);
    await this.settleAll();
    this.checkMountedDuringBootstrap(during, "start");
    await this.checkCache("connected", null);
  }

  /** Views mounted while a first bootstrap ran: pending, then the final value, nothing between. */
  checkMountedDuringBootstrap(mounts: Mount[], ctx: string): void {
    for (const m of mounts) {
      if (!m.stop) continue;
      syncStats.heldDuringBootstrap++;
      const first = JSON.stringify(m.values[0]);
      const last = JSON.stringify(m.values.at(-1));
      for (const v of m.values) {
        const j = JSON.stringify(v);
        expect(j === first || j === last, `${ctx}: view ${m.label} mounted during the bootstrap showed a partial result: ${JSON.stringify(m.values)}`).toBe(true);
      }
    }
  }

  private trimLog(): void {
    if (this.partitioned) this.srv.trimmedBelow = Math.max(...Object.values(this.srv.partitionSeqs));
    else this.srv.trimmedBelow = this.srv.seq;
  }

  override storage(): OpfsDirectoryHandleLike {
    if (!this.withAccess) return this.opfs;
    const { root, kill } = killable(this.opfs);
    this.killStorage = kill;
    return root;
  }
  private killStorage: () => void = () => {};

  /** The host goes at once: nothing it still writes reaches the storage. */
  private async killHost(): Promise<void> {
    this.killStorage();
    this.noteRebind(this.stores.map((_, i) => i));
    this.host.host.dispose();
    await this.open();
  }

  /** One commit that writes the same new text to both rows of a pair: Issues (instant), and Comments of one slice. */
  private commitPair(): void {
    const text = `pair ${++this.pairs}`;
    this.srv.commit(PAIR.flatMap((id): Array<{ op: MutationOp }> => [
      { op: { op: "put", model: "Issue", id, fields: { title: "pair", status: "pair", prio: 0, note: text }, syncGroups: [] } as MutationOp },
      { op: { op: "put", model: "Comment", id, fields: { issueId: PAIR_SLICE, text }, syncGroups: [] } as MutationOp },
    ]));
  }
  private pairs = 0;

  /** Views of the pairs, in one store: whatever they show, the two rows go together. */
  private mountPairs(si: number): void {
    const store = this.stores[si]!;
    const views: Record<string, () => string[]> = {
      issues: () => store.query(Issue).where("status", "pair").page({ suspend: true }).items.map((i) => i.note),
      rows: () => PAIR.map((id) => store.get(Issue, id)).flatMap((i) => (i ? [i.note] : [])),
      comments: () => store.query(Comment).where("issueId", PAIR_SLICE).orderBy("id" as never).limit(5).page({ suspend: true }).items.map((c) => c.text),
    };
    if (this.aboutSaved) {
      // Both models in one view. A list only partly held is the server's answer of some moment, and
      // a new host shows its list as the host before it did until it caught up.
      views.both = () => {
        const both = [...views.issues!(), ...views.comments!()];
        if (!this.host.host.caughtUp || !this.sliceIn({ model: "Comment", indexName: "issueId", keyValue: PAIR_SLICE })) this.unlike.add(both);
        return both;
      };
      void store.where(Comment, "issueId", PAIR_SLICE).load().catch(() => {});
    }
    for (const [label, read] of Object.entries(views)) {
      const m: Mount = { store: si, label: `pair-${label}`, read, values: [], stop: null, pair: true };
      this.mounts.push(m);
      this.mount(si, m);
    }
  }

  /** What `pair-both` showed while its two models were not to be as of one moment. */
  private readonly unlike = new WeakSet<object>();

  private checkPairs(ctx: string): void {
    for (const m of this.mounts) {
      if (!m.pair) continue;
      for (const v of m.values.slice(m.pairChecked ?? 0)) {
        // Two point reads load on their own, so one row may be there first; a list has both or none.
        if (!Array.isArray(v) || v.length === 0 || (v.length === 1 && m.label === "pair-rows")) continue;
        syncStats.pairChecks++;
        if (m.label === "pair-both") {
          if (this.unlike.has(v) || v.length <= 2) continue;
          syncStats.bothChecks++;
          expect(v.length === 4 && v.every((text) => text === v[0]), `${ctx}: view ${m.label} showed half of a commit: ${JSON.stringify(m.values)}`).toBe(true);
          continue;
        }
        expect(v.length === 2 && v[0] === v[1], `${ctx}: view ${m.label} showed half of a commit: ${JSON.stringify(m.values)}`).toBe(true);
      }
      m.pairChecked = m.values.length;
    }
  }

  /** Rows of the models an update makes instant. */
  private commitTags(): void {
    const r = this.r7;
    const id = r.pick(COMMENT_IDS);
    const syncGroups = r.chance(0.5) ? [r.pick(["g:1", "g:2"])] : [];
    this.srv.commit(["Label", "Tag"].map((model) => ({ op: r.chance(0.8)
      ? { op: "put", model, id, fields: { text: r.pick(WORDS), ...(model === "Tag" ? { team: r.pick(STATUSES) } : {}) }, syncGroups } as MutationOp
      : { op: "delete", model, id } as MutationOp })));
  }

  /** A row of each group, of an instant and of a partial model. */
  private commitToGroups(): void {
    const r = this.r7;
    for (const g of ["g:1", "g:2"]) {
      this.srv.commit([{ op: { op: "put", model: "Issue", id: r.pick(IDS), fields: fieldsOf(r), syncGroups: [g] } as MutationOp },
        { op: { op: "put", model: "Comment", id: r.pick(COMMENT_IDS), fields: { issueId: r.pick(SLICE_IDS), text: r.pick(WORDS) }, syncGroups: [g] } as MutationOp }]);
    }
  }

  /** Every tab is online and asks for every group. */
  private async online(): Promise<void> {
    this.srv.down = false;
    for (const st of this.stores) {
      await st.connect().catch(() => {});
      await st.setSyncGroups(this.firstGroups).catch(() => {});
    }
    this.transport!.restore();
    await this.settleAll();
  }

  /** The connection closes and opens again, behind by a few commits, maybe past the server's log. */
  private returnBehind(): void {
    this.transport!.drop();
    this.srv.commit(this.serverWrites(1 + this.r7.int(3)));
    this.commitToGroups();
    this.commitPair();
    if (this.r7.chance(0.5)) this.trimLog();
    this.transport!.restore();
  }

  async savedStep(): Promise<SavedAction> {
    const r = this.r7;
    const only = process.env.SAVED_ONLY as SavedAction | undefined;
    const action = only ?? r.pick(SAVED_ACTIONS);
    const store = r.pick(this.stores);
    const access = this.srv.access!;
    this.commitTags();
    if (action !== "clear" || r.chance(0.7)) await this.online();
    switch (action) {
      case "clear": {
        await this.settleAll();
        const clear = async () => {
          await this.clearSaved(store);
          for (const st of this.stores) if ((st as unknown as { _hostOnline: boolean })._hostOnline) this.inFlight.push(st.connect().catch(() => {}));
        };
        const during = r.pick(["load", "reload", "save", "edit", "list", "nothing"]);
        if (during === "load") await clear();
        else if (during === "reload") this.returnBehind();
        else if (during === "save") void this.rpc({ type: "flushL0" });
        else if (during === "edit") void this.apiWrite(this.stores.indexOf(store), { op: "put", model: "Issue", id: r.pick(IDS), fields: fieldsOf(r), syncGroups: [] } as MutationOp).catch(() => {});
        else if (during === "list") void store.where(Comment, "issueId", r.pick(SLICE_IDS)).load().catch(() => {});
        for (let i = r.int(16); i > 0; i--) await new Promise((res) => setTimeout(res, 0));
        await clear();
        await this.settleAll();
        // The screen went empty, and filled again.
        for (const m of this.mounts) m.checked = m.values.length - 1;
        if (r.chance(0.3)) await this.reopen(false);
        break;
      }
      case "nextUser":
        await this.nextUser();
        break;
      case "update":
        await this.reopen(true, () => {
          this.commitTags();
          if (!this.models.includes(Label) && r.chance(0.6)) this.models = [...this.models, Label];
          else this.models = this.models.map((m) => (m === PartialTag ? InstantTag : m));
          return null;
        });
        break;
      case "accessBetween":
        for (let i = 1 + r.int(2); i > 0; i--) {
          const g = r.pick(["g:1", "g:2"]);
          const gained = r.chance(0.4);
          this.srv.between.push({ answers: r.int(4), run: () => void (gained ? access.add(g) : access.delete(g)) });
        }
        this.returnBehind();
        void store.where(Comment, "issueId", r.pick(SLICE_IDS)).load().catch(() => {});
        await this.settleAll();
        this.srv.between.length = 0;
        // What the server still sends of a lost group on this connection.
        this.commitToGroups();
        break;
      case "lapse":
        this.srv.lapse = r.pick(["g:1", "g:2"]);
        if (r.chance(0.5)) this.returnBehind();
        void store.where(Comment, "issueId", r.pick(SLICE_IDS)).load().catch(() => {});
        await this.settleAll();
        this.srv.lapse = null;
        break;
      case "granted": {
        for (const g of ["g:1", "g:2"]) access.add(g);
        await store.setSyncGroups(["g:1", "g:2"]).catch(() => {});
        await this.settleAll();
        if (this.transport!.connected) expect([...this.host.host.opfsHost!.syncGroups ?? []].sort(), "groups after setSyncGroups asked for all of them").toEqual(["g:1", "g:2"]);
        break;
      }
    }
    return action;
  }

  private async clearSaved(store: SyncedStore): Promise<void> {
    // Its waiting writes go with it, sent or not.
    for (const cid of defaultPending(this.wasmEngine)) this.dropped.add(cid);
    await store.clearPersistence();
    for (const cid of this.lastPending.keys()) this.dropped.add(cid);
    this.lastPending.clear();
    this.locallyEvicted.clear();
  }

  /**
   * Offline, tabs write and draft, one of them new and never connected. The app clears its data (or
   * not), the host may change, and all of them go on. Once they connect, the server has no write
   * from before the clear, nor one a tab other than the one that cleared made before it connected;
   * without a clear it gets them all. The tab that cleared may go on as another user: the tabs of
   * the last one then show none of the rows of the next.
   */
  private async nextUser(): Promise<void> {
    const r = this.r7;
    await this.settleAll();
    this.srv.down = true;
    this.transport!.drop();
    const title = `last user ${this.log.length}`;
    const write = (si: number, as = title, id = r.pick(IDS)) => void this.apiWrite(si, { op: "put", model: "Issue", id, fields: { ...fieldsOf(r), title: as }, syncGroups: [] } as MutationOp).catch(() => {});
    const fresh = r.int(this.stores.length);
    const replace = (si: number) => {
      for (const m of this.mounts) if (m.store === si) m.stop?.();
      this.mounts = this.mounts.filter((m) => m.store !== si);
      this.stores[si]!.dispose();
      this.makeStore(si);
    };
    replace(fresh);
    await this.stores[fresh]!.restoreLocal();
    // A new row: of another, access may have ended, and a write to it is dropped.
    write(r.int(this.stores.length), title, rid(`user ${this.log.length}`));
    const drafting = r.pick(this.stores);
    if (!drafting.listOverlays().includes(OVERLAY)) drafting.createOverlay(OVERLAY, { fromOptimistic: r.chance(0.5) });
    void drafting.applyLocalToOverlay(OVERLAY, { op: "put", model: "Issue", id: r.pick(IDS), fields: { ...fieldsOf(r), title }, syncGroups: [] } as MutationOp).catch(() => {});
    write(fresh);
    if (r.chance(0.5)) await this.settleAll();
    const clears = r.chance(0.8), clearing = r.int(this.stores.length);
    if (clears) await this.clearSaved(this.stores[clearing]!);
    const other = clears && r.chance(0.5);
    if (other) {
      this.user = `u${this.log.length}`;
      replace(clearing);
    }
    if (clears && r.chance(0.5)) await this.askRefused(clearing);
    if (r.chance(0.5)) await this.settleAll();
    if (r.chance(0.5)) {
      this.noteRebind(this.stores.map((_, i) => i));
      await this.hostOp(r.pick(["hostKill", "leaderChange"]));
      for (let i = 0; i < this.stores.length; i++) this.stores[i]!._rebindHost(this.connectStore(i));
      if (r.chance(0.5)) await this.settleAll();
    }
    for (let i = 0; i < this.stores.length; i++) write(i, ...(i === clearing ? [`${title}, next`, rid(`next ${this.log.length}`)] : [title]));
    void drafting.promoteOverlay(OVERLAY).catch(() => {});
    await this.settleAll();
    await this.online();
    for (let i = 0; i < 3; i++) {
      this.srv.process(() => "commit");
      await this.settleAll();
    }
    const got = this.srv.log.filter((e) => (e.op as { fields?: { title?: unknown } }).fields?.title === title).length;
    if (clears) expect(got, "writes of the last user the server got").toBe(0);
    else expect(got, "writes the server got").toBeGreaterThan(0);
    if (other) {
      expect(this.srv.log.some((e) => (e.op as { fields?: { title?: unknown } }).fields?.title === `${title}, next`), "the server got the next user's write").toBe(true);
      for (let i = 0; i < this.stores.length; i++) {
        if (i === clearing) continue;
        await expect(this.stores[i]!.connect(), "a tab of the last user").rejects.toMatchObject({ code: "other-user" });
        for (const id of IDS) expect(this.stores[i]!.get(Issue, id), `Issue ${id} in a tab of the last user`).toBeUndefined();
        for (const m of this.mounts) if (m.stop && m.store === i) expect(JSON.stringify(m.values.at(-1)), `${m.label} in a tab of the last user`).not.toMatch(/[1-9]/);
        replace(i);
      }
      await this.online();
    }
    for (const m of this.mounts) m.checked = m.values.length - 1;
    this.mountPairs(r.int(this.stores.length));
  }

  /**
   * The tab that cleared goes on alone, with a draft. Every other tab, which did not connect since or is
   * another user's, asks all a tab can ask: each is refused, and nothing of the next user changes.
   */
  private async askRefused(clearing: number): Promise<void> {
    const next = this.stores[clearing]!;
    this.srv.down = false;
    this.transport!.restore();
    await next.connect().catch(() => {});
    await this.settleAll();
    next.createOverlay(OVERLAY);
    await next.applyLocalToOverlay(OVERLAY, { op: "put", model: "Issue", id: rid(`draft ${this.log.length}`), fields: { ...fieldsOf(this.r7), title: "draft" }, syncGroups: [] } as MutationOp);
    await this.settleAll();
    const state = () => {
      const host = this.host.host.opfsHost!, st = this.host.host.sync.status(host);
      return { user: host.userId, drafts: host.draftWrites().length, waiting: defaultPending(this.wasmEngine), rows: [...this.hostRows().keys()].sort(), groups: st.syncGroups, scopes: st.scopes, connection: st.connection, held: this.host.host.sync.slices(), followed: this.host.host.unionSubscriptions, inbox: this.srv.inbox.length };
    };
    const before = state();
    expect(before.drafts, "the draft of the next user").toBe(1);
    const keys = [...this.hostRows().keys()].map((k) => k.split("\u0000")).map(([model, id]) => ({ model: model!, id: id! }));
    const engine: Record<Exclude<HostEngineRequest["type"], "init" | "clearOpfs">, HostEngineRequest> = {
      syncState: { type: "syncState" },
      evictRows: { type: "evictRows", keys },
      flushL0: { type: "flushL0" },
      explain: { type: "explain", specJson: JSON.stringify(toWireQuerySpec({ model: "Issue" })), analyze: true },
    };
    const sync: Record<Exclude<HostSyncRequest["kind"], "connect">, HostSyncRequest> = {
      attachScope: { kind: "attachScope", scopeKey: "session:a" },
      detachScope: { kind: "detachScope", scopeKey: "session:a" },
      scopeAnswers: { kind: "scopeAnswers", scopeKey: "session:a" },
      setSyncGroups: { kind: "setSyncGroups", syncGroups: this.r7.pick([[], ["g:9"], "all"]) },
      loadPartial: { kind: "loadPartial", slices: [{ model: "Comment", indexName: "issueId", keyValue: rid("of no one") }] },
      rebootstrap: { kind: "rebootstrap" },
      status: { kind: "status" },
    };
    const asked: Array<Promise<string>> = [];
    for (let i = 0; i < this.stores.length; i++) {
      if (i === clearing) continue;
      const store = this.stores[i]!, port = (store as unknown as { _port: SharedPortClient })._port;
      const requests = [
        ...Object.values(engine).map((req) => () => port.request(req)),
        ...Object.values(sync).map((req) => () => port.sync(req)),
        ...(["remoteQuery", "remoteAggregate", "remoteExplain"] as const).map((method) => () => port.remote(method, { model: "Issue" })),
        () => port.updateSubscriptions([1, 2, 3]),
      ];
      for (const ask of requests) asked.push(ask().then(() => "answered", (err: unknown) => String((err as { code?: string }).code ?? err)));
      port.sendAwareness({ channel: "doc:x", clientId: "last", userId: "last", payload: new Uint8Array([1]), timestampMs: 0 });
      const client = store.cache!.client;
      for (const action of ["create", "discard", "promote"] as const) client.overlay(action, OVERLAY);
      port.goOffline();
    }
    for (const answer of await Promise.all(asked)) expect(["other-user", "cleared"], "what a refused tab asks").toContain(answer);
    await this.settleAll();
    expect(state(), "the next user's data after a refused tab asked").toEqual(before);
    next.discardOverlay(OVERLAY);
  }

  /** The user's groups change on the server. */
  private changeAccess(): void {
    const access = this.srv.access!;
    for (const g of ["g:1", "g:2"]) {
      if (this.r6.chance(0.5)) access.delete(g);
      else access.add(g);
    }
  }

  async accessStep(): Promise<AccessAction> {
    const r = this.r6;
    const action = r.pick(ACCESS_ACTIONS);
    const t = this.transport!;
    const access = this.srv.access!;
    switch (action) {
      case "accessLost": {
        const g = r.pick(["g:1", "g:2"]);
        if (r.chance(0.5)) t.revoke([g]);
        else {
          t.drop();
          access.delete(g);
          this.srv.commit(this.serverWrites(1));
          t.restore();
        }
        break;
      }
      case "accessGained":
        // The app hears of it when it connects.
        for (const g of ["g:1", "g:2"]) access.add(g);
        t.drop();
        t.restore();
        break;
      case "restart": {
        // The app closes, access changes, and it opens again: with the groups its tabs had, or with those left.
        const left = r.chance(0.5);
        await this.reopen(false, () => {
          this.changeAccess();
          this.srv.commit(this.serverWrites(1 + r.int(3)));
          if (r.chance(0.3)) this.trimLog();
          return left ? this.srv.given(["g:1", "g:2"]) : null;
        });
        break;
      }
      case "killInBootstrap": {
        await this.settleAll();
        t.drop();
        this.srv.commit(this.serverWrites(1 + r.int(2)));
        this.trimLog();
        t.restore();
        for (let i = r.int(12); i > 0; i--) await new Promise((res) => setTimeout(res, 0));
        if (r.chance(0.5)) this.changeAccess();
        this.srv.commit(this.serverWrites(1 + r.int(2)));
        await this.killHost();
        for (let i = 0; i < this.stores.length; i++) this.stores[i]!._rebindHost(this.connectStore(i));
        break;
      }
      case "queriesHang": {
        await this.settleAll();
        t.holdQueries = true;
        if (r.chance(0.5)) {
          t.drop();
          this.srv.commit([{ op: this.commentOp(r) }, { op: this.commentOp(r) }]);
          this.trimLog();
          t.restore();
        } else this.srv.commit([{ op: this.commentOp(r) }, { op: this.commentOp(r) }]);
        // A host whose connect failed tries again on its own: the change reaches it then.
        for (let i = 0; i < 40 && !t.connected; i++) await new Promise((res) => setTimeout(res, 25));
        await this.hostTurns();
        await new Promise((res) => setTimeout(res, 2_050));
        await this.hostTurns();
        for (const st of this.stores) await Promise.race([st.settled(), new Promise((res) => setTimeout(res, 20))]);
        this.checkNothingOld();
        // A view went from its old result to what the replica has, which may be nothing, and goes on to the answer.
        for (const m of this.mounts) m.checked = m.values.length - 1;
        t.releaseQueries();
        break;
      }
      case "pair":
        this.commitPair();
        break;
    }
    return action;
  }

  /**
   * No answer came for as long as a view waits: each names only rows that match it in the replica
   * now. Not on a host that never caught up: its replica may be older than what the views show.
   */
  private checkNothingOld(): void {
    if (!this.host.host.caughtUp || !this.transport!.connected) return;
    const e = this.wasmEngine;
    for (const [ti, t] of this.tabs.entries()) {
      for (const subId of t.subscriptions()) {
        const req = t.request(subId)!;
        const shown = t.result(subId);
        if (!req.slice || (req.mode !== "rows" && req.mode !== "ids") || !shown) continue;
        const { limit: _l, offset: _o, after: _a, ...spec } = req.spec;
        const all = JSON.parse(e.liveRunFresh!(JSON.stringify({ subId, mode: "ids", spec: toWireQuerySpec(spec) }))) as LiveResult;
        syncStats.lateChecks++;
        for (const id of shown.ids ?? []) expect(all.ids ?? [], `tab ${ti} sub ${subId} still shows a row that went, 2 s after`).toContain(id);
      }
    }
  }

  /** `closed`: what happens while the app is closed; returns the groups its tabs come back with (`null`: those they had). */
  async reopen(newVersion = true, closed: () => string[] | null = () => null): Promise<void> {
    // The browser closes (every tab goes, then the host, cleanly or not) and opens again
    // with a new build (`newVersion`): the host migrates its replica and pending writes to the next schema
    // version, and new tabs at that version connect. The old tabs' unsent writes reached
    // the host first (a tab's write is in the host's `pending.sbw1` once acknowledged).
    await this.settleAll();
    for (const m of this.mounts) m.stop?.();
    this.mounts = [];
    for (const st of this.stores) st.dispose();
    if (this.r2.chance(0.5)) await this.rpc({ type: "flushL0" });
    const pendingBefore = defaultPending(this.wasmEngine);
    this.killStorage();
    this.host.host.dispose();
    const file = (k: string) => (this.opfs as unknown as { get(k: string): Uint8Array | undefined }).get(`syncbase-live-diff/${k}`);
    // The version of the replica saved last: an older one when the host went before it saved a complete one of its own.
    const manifest = file("manifest.json");
    const savedVersion = manifest ? (JSON.parse(new TextDecoder().decode(manifest)) as { schemaVersion: number }).schemaVersion : this.schemaVersion;
    this.killStorage = () => {};
    const saved = manifest !== undefined || (file("pending.sbw1")?.length ?? 0) > 0;
    const groups = closed();
    if (newVersion) this.schemaVersion++;
    await this.open();
    const opened = this.host.host.opfsHost!.openedReplica;
    // Something saved (a replica, or only unsent writes) is migrated from the version that saved it.
    if (saved && savedVersion !== this.schemaVersion) expect(opened, "reopen: the replica is migrated").toEqual({ savedVersion, outcome: "migrated" });
    else expect(opened?.outcome, "reopen: nothing saved").toBe("same");
    expect(defaultPending(this.wasmEngine), "reopen: pending writes survive the migration").toEqual(pendingBefore);
    syncStats.reopens++;
    for (let i = 0; i < this.tabCount; i++) this.makeStore(i);
    if (groups) for (const st of this.stores) void st.setSyncGroups(st.syncGroups === "all" ? "all" : groups.filter((g) => st.syncGroups.includes(g))).catch(() => {});
    await Promise.all(this.stores.map((st) => st.connect().catch(() => {})));
    if (this.withAccess) this.mountPairs(this.r6.int(this.stores.length));
    for (let i = 0; i < 2; i++) this.mount(this.r2.int(this.stores.length));
    // Views of comment slices on the reopened replica: restored slices answer locally, the rest remote-first.
    if (this.slicesOn) for (let i = 0; i < 2; i++) this.mountSlice(this.r3.int(this.stores.length));
    if (this.slicesOn && this.modelViewsOn) this.mountModel(this.r4.int(this.stores.length));
    await this.settleAll();
  }

  /** `reopen` draws from its own stream, so a seed without it runs as it did before it existed. */
  readonly r2: ReturnType<typeof rng>;
  reopens = true;

  readonly r6: Rng;
  readonly r7: Rng;

  /** `offlineEdits` draws from its own stream too, and runs only where a seed asks for it. */
  readonly r5: Rng;
  offlineEditsOn = false;

  /**
   * A store edits one row several times while the server is down, with the host killed or the
   * browser reopened between the edits. Once the server is back, it ends with the last edit.
   */
  async offlineEdits(): Promise<void> {
    const r = this.r5;
    // A tab that did not connect since a clear may not write.
    if (this.aboutSaved) await this.online();
    await this.settleAll();
    this.srv.down = true;
    this.transport!.drop();
    const si = r.int(this.stores.length);
    const id = r.pick(IDS);
    let last: string | null = null;
    for (let i = 0, n = 2 + r.int(3); i < n; i++) {
      if (i > 0 && r.chance(0.6)) {
        if (this.reopens && r.chance(0.3)) await this.reopen();
        else {
          this.noteRebind(this.stores.map((_, s) => s));
          await this.hostOp("hostKill");
          for (let s = 0; s < this.stores.length; s++) this.stores[s]!._rebindHost(this.connectStore(s));
        }
        await this.settleAll();
      }
      const row = await this.stores[si]!.load(Issue, id);
      if (!row || row.isDeleted) continue;
      row.title = last = `edit ${this.log.length}.${i}`;
      await row.save();
      await this.settleAll();
    }
    this.srv.down = false;
    this.transport!.restore();
    await Promise.all(this.stores.map((st) => st.connect().catch(() => {})));
    for (let i = 0; i < 3; i++) {
      await this.settleAll();
      this.srv.process(() => "commit");
    }
    await this.settleAll();
    const committed = this.srv.log.some((e) => (e.op as { fields?: { title?: unknown } }).fields?.title === last);
    const row = this.srv.row({ model: "Issue", id });
    // The server may have refused the edits (groups) or have deleted the row meanwhile.
    if (last === null || !committed || !row || isRowDeleted(row)) return;
    expect(this.srv.field("Issue", id, "title"), "the last offline edit wins").toBe(last);
    syncStats.lastEditChecks++;
  }

  async syncStep(): Promise<SyncAction | SliceAction | AccessAction | SavedAction> {
    const r = this.r;
    if (this.aboutSaved && this.r7.chance(1 / 6)) return this.savedStep();
    if (this.withAccess && this.r6.chance(1 / 6)) return this.accessStep();
    if (this.offlineEditsOn && this.r5.chance(1 / 25)) {
      await this.offlineEdits();
      return "offlineEdits";
    }
    if (this.reopens && this.r2.chance(1 / 30)) {
      await this.reopen();
      return "reopen";
    }
    // Besides the step's action: a view of every comment, in one store of ten steps.
    if (this.slicesOn && this.modelViewsOn && this.r4.chance(0.1)) this.mountModel(this.r4.int(this.stores.length));
    if (this.slicesOn && this.r3.chance(0.3)) return this.sliceStep();
    const pool = SYNC_ACTIONS.filter((a) => a !== "reopen" && a !== "offlineEdits");
    const action = r.pick(pool.flatMap((a) => (["server", "local", "mount"].includes(a) ? [a, a] : [a])));
    const si = r.int(this.stores.length);
    const store = this.stores[si]!;
    const t = this.transport!;
    const quiet = (p: Promise<unknown>) => {
      this.inFlight.push(p.then(() => undefined, () => undefined));
    };
    switch (action) {
      case "server":
        this.srv.commit(this.serverWrites(1 + r.int(3)));
        break;
      case "serverAsync": {
        // Batches held at the connection while tabs write and mount; then delivered at once.
        t.holding = true;
        this.srv.commit(this.serverWrites(1 + r.int(3)));
        for (let i = 0, n = 1 + r.int(3); i < n; i++) {
          await new Promise((res) => setTimeout(res, 0));
          const k = r.int(3);
          if (k === 0) this.srv.commit(this.serverWrites(1 + r.int(2)));
          else if (k === 1) this.asyncWrite(si, randomWrite(r));
          else this.mount(si);
        }
        t.release();
        break;
      }
      case "confirm":
      case "reject": {
        // One write (a re-sent one is acknowledged instead): one change.
        this.srv.process(() => (action === "confirm" ? "commit" : "reject"), 1);
        break;
      }
      case "hydrate":
      case "partial": {
        const id = r.pick(IDS);
        if (r.chance(0.5)) this.srv.commit([{ op: { op: "put", model: "Comment", id: rid(`c${r.int(8)}`), fields: { issueId: id, text: r.pick(WORDS) }, syncGroups: [] } as MutationOp }]);
        // Not awaited: offline, a slice the replica lacks stays pending (RFC 0004 section 6.8).
        void store.where(Comment, "issueId", id).load().catch(() => {});
        break;
      }
      case "partialUnload": {
        const col = store.where(Comment, "issueId", r.pick(IDS));
        store.dehydrateSlice(col);
        break;
      }
      case "rebootstrap":
      case "walTrim": {
        // Writes land while the host is away and the log is trimmed past its cursor: it bootstraps again.
        t.drop();
        this.srv.commit(this.serverWrites(1 + r.int(2)));
        this.trimLog();
        t.restore();
        syncStats.rebootstraps++;
        break;
      }
      case "rebootstrapAtomic":
        await store.performRebootstrap().catch(() => {});
        syncStats.rebootstraps++;
        break;
      case "upDrop":
        t.drop();
        break;
      case "upRestore":
        if (!this.srv.down) t.restore();
        break;
      case "gap":
        t.dropNext = 1;
        this.srv.commit(this.serverWrites(1));
        this.srv.commit(this.serverWrites(1));
        syncStats.gaps++;
        break;
      case "groups": {
        const groups = ["g:1", "g:2"].filter(() => r.chance(0.6));
        quiet(store.setSyncGroups(groups));
        break;
      }
      case "revoke":
        t.revoke([r.pick(["g:1", "g:2"])]);
        break;
      case "crdtRemote": {
        const update = new SimpleTextDocImpl().append("srv", r.pick(WORDS), Date.now() + r.int(1000));
        this.srv.commit([{ op: { op: "crdtUpdate", model: "Issue", id: r.pick(IDS), field: "body", update } as MutationOp }]);
        break;
      }
      case "storeOffline":
        store.disconnect();
        break;
      case "storeOnline":
        quiet(store.connect());
        break;
      case "serverDown":
        this.srv.down = !this.srv.down;
        if (this.srv.down) t.drop();
        else t.restore();
        break;
      case "freshBootstrap": {
        // The host goes and a new one opens without a replica (its pending writes stay): it
        // bootstraps from scratch while every store's views stay mounted and new ones mount.
        await this.settleAll();
        this.noteRebind(this.stores.map((_, i) => i));
        this.host.host.dispose();
        // A replica cleared as `clearOpfs(keepPending)` does.
        for (const k of [...this.opfsKeys()]) if (!/(pending.sbw1|owner.json)$/.test(k)) this.opfsDelete(k);
        this.locallyEvicted.clear();
        await this.open();
        for (let i = 0; i < this.stores.length; i++) this.stores[i]!._rebindHost(this.connectStore(i));
        // A store that is offline never asks the new host to connect: its views are answered from
        // the replica as it fills (RFC 0004 section 6.8: a bootstrap holds queries from the first
        // connect on), so only the views of connected stores are held.
        const online = this.stores.map((st) => (st as unknown as { _hostOnline: boolean })._hostOnline);
        const during = [this.mount(r.int(this.stores.length)), this.mount(r.int(this.stores.length))];
        await this.settleAll();
        this.checkMountedDuringBootstrap(
          during.filter((m) => online[m.store]),
          "freshBootstrap",
        );
        break;
      }
      default: {
        const evicting = action === "evict" || action === "jobStart" || action === "jobStep";
        if (action === "reconnect" || action === "leaderChange" || action === "hostKill") this.noteRebind(this.stores.map((_, i) => i));
        this.testEvicting = evicting;
        try {
          await this.cacheStep(action as CacheAction);
        } finally {
          this.testEvicting = false;
        }
      }
    }
    return action;
  }

  // -- partial-slice views (RFC 0004 section 6.8) -----------------------------------------

  /** Record every server answer; hold or fail partial fetches when a step says so. */
  instrumentTransport(t: ScriptedTransport): void {
    const remoteQuery = t.remoteQuery.bind(t);
    t.remoteQuery = async (spec, version, opts) => {
      const r = await remoteQuery(spec, version, opts);
      const rows = new Map<string, RowState>();
      for (const h of r.hits) if (h.row) rows.set(h.id, h.row);
      this.answers.push({ n: this.answers.length, key: answerKey(spec), ids: r.hits.map((h) => h.id), total: r.total, rows, headSeq: r.headSeq });
      syncStats.remoteAnswers++;
      return r;
    };
    const gate = async () => {
      if (this.partialsHeld) await new Promise<void>((res) => this.heldPartials.push(res));
      if (this.failPartials) throw new Error("partial fetch failed");
    };
    const fetchPartial = t.fetchPartial.bind(t);
    t.fetchPartial = async (req) => {
      await gate();
      return fetchPartial(req);
    };
    const fetchPartialBatch = t.fetchPartialBatch.bind(t);
    t.fetchPartialBatch = async (reqs) => {
      await gate();
      return fetchPartialBatch(reqs);
    };
  }

  releasePartials(): void {
    this.partialsHeld = false;
    for (const r of this.heldPartials.splice(0)) r();
  }

  override makeStore(i: number): SyncedStore {
    // A new store numbers its subscriptions from 1 again.
    for (const m of [this.subFloor, this.beforeRebind]) for (const k of [...m.keys()]) if (k.startsWith(`${i}:`)) m.delete(k);
    const store = super.makeStore(i);
    // Rows of groups no tab asks for any more leave at once, also offline.
    const setSyncGroups = store.setSyncGroups.bind(store);
    store.setSyncGroups = (groups) => {
      const done = setSyncGroups(groups);
      const asked = new Set<string>(this.stores.flatMap((st) => st.syncGroups));
      this.since.groups.push((this.srv.givenGroups.at(-1) ?? []).filter((g) => asked.has("all") || asked.has(g)));
      return done;
    };
    const client = store.cache!.client;
    const subscribe = client.subscribe.bind(client);
    client.subscribe = (req) => {
      const subId = subscribe(req);
      this.subFloor.set(`${i}:${subId}`, this.answers.length);
      return subId;
    };
    return store;
  }

  /** Each store's results as they are before its host goes (`reconnect`, `leaderChange`, `hostKill`). */
  noteRebind(stores: number[]): void {
    for (const i of stores) {
      const t = this.tabs[i]!;
      for (const subId of t.subscriptions()) {
        const r = t.result(subId);
        if (r) this.beforeRebind.set(`${i}:${subId}`, JSON.stringify(r));
      }
    }
  }

  /** Whether the host has the slice a request binds (loaded this session or restored). */
  sliceIn(slice: NonNullable<LiveSubscribeRequest["slice"]>): boolean {
    const h = this.host.host;
    return h.opfsHost !== null && h.sync.sliceLoaded(h.opfsHost, slice);
  }

  /** What the server answers a window's query now, over the host's groups (the engine's `SubResult`, cursor aside). */
  serverAnswer(req: LiveSubscribeRequest): LiveResult {
    const groups = this.host.host.sync.status(this.host.host.opfsHost).syncGroups;
    const frame = this.srv.engine.query!(JSON.stringify(toWireQuerySpec(remoteSpec(req))), JSON.stringify({ syncGroups: groups, subscriptions: [] }));
    const r = queryResultFromFrame(frame);
    if (req.mode === "count") return { subId: req.subId, count: r.total ?? 0 };
    return { subId: req.subId, ids: r.hits.map((h) => h.id), ...(r.total !== undefined ? { total: r.total } : {}), ...(r.hasNext ? { hasNext: true } : {}) };
  }

  /**
   * A subscription of a partial slice the host has not loaded is a window (no query loads its
   * slice: one without a limit reads a page). It shows the engine's result over the part of
   * the slice the replica holds, with the server's count, total and "more rows" as of its last
   * answer: not predictable from here between answers, so it is checked when everything is
   * delivered (online, quiet, caught up): then it is exactly what the server answers now. Once
   * the slice is in (a point load, or an answer that was the whole slice), a view shows the
   * replica's (a fresh run).
   */
  override expectedResult(ti: number, subId: number, req: LiveSubscribeRequest, fresh: LiveResult): LiveResult | undefined {
    if (!req.slice) return fresh;
    const shown = this.tabs[ti]!.result(subId);
    if (this.sliceIn(req.slice)) {
      // A view kept across a host change stays as it was until the new host caught up once (RFC
      // 0004 section 6.8); one subscribed since runs locally.
      if (this.host.host.caughtUp || shown === undefined) return fresh;
      const pickKept = (r: LiveResult) => JSON.stringify(req.mode === "count" ? r.count ?? 0 : [r.ids ?? [], r.total]);
      const k = this.beforeRebind.get(`${ti}:${subId}`);
      return k !== undefined && pickKept(JSON.parse(k)) === pickKept(shown) ? shown : fresh;
    }
    const online = this.stores.some((st) => (st as unknown as { _hostOnline: boolean })._hostOnline);
    const pending = (JSON.parse(this.wasmEngine.pendingMutations!()) as unknown[]).length;
    if (!online || !this.host.host.caughtUp || !this.isQuiet(pending)) return shown;
    // An answer for all groups has the rows of one the user got since the hello, and the connection does not follow them.
    // They stay until the next hello, also when the user lost that group again.
    const unfollowed = (groups: Iterable<string>) => [...groups].some((g) => !this.transport!.groups.includes(g));
    if (this.firstGroups === "all" && (unfollowed(this.srv.access ?? []) || [...this.hostRows().values()].some((row) => unfollowed(row.syncGroups)))) return shown;
    syncStats.windowChecks++;
    const want = this.serverAnswer(req);
    const pick = (r: LiveResult | undefined) => JSON.stringify(req.mode === "count" ? r?.count ?? null : [r?.ids ?? [], r?.total, r?.hasNext ?? false]);
    return pick(shown) === pick(want) ? shown : want;
  }

  /** A window's rows are the engine's (the host hydrated the answer); a view held while its slice is out keeps its rows. */
  override expectedHeldRow(ti: number, view: string | undefined, key: RowKey): Uint8Array | undefined | "unchecked" {
    const out = super.expectedHeldRow(ti, view, key);
    if (view !== undefined || ti >= this.stores.length) return out;
    if (out === undefined && this.heldNames(ti, key)) return "unchecked";
    return out;
  }

  /**
   * A server answer keeps the ids it gave until the query runs locally: a row deleted since (or
   * under a pending write) may be gone. So does a view a new host keeps as it was until it caught
   * up once (RFC 0004 6.8), though its slice is in: the engine holds it as answered and shows its
   * rows through the same held-row re-check, and a row this tab (or another) deleted leaves the
   * screen at once (6.5: results are filtered when their items are built), so the page shows one
   * row fewer until the view goes local. A view that runs locally never names a row its view
   * lacks, so this only matters while the host has not caught up.
   */
  override mayLackRow(ti: number, req: Omit<LiveSubscribeRequest, "subId">, view: string | undefined, key: RowKey): boolean {
    if (!req.slice) return false;
    if (this.sliceIn(req.slice) && this.host.host.caughtUp) return false;
    const want = this.expectedHeldRow(ti, view, key);
    return want === undefined || want === "unchecked";
  }

  /** Whether a subscription of the tab whose slice is out, or that waits for its new host to catch up, names the row in the result it shows. */
  heldNames(ti: number, key: RowKey): boolean {
    const t = this.tabs[ti]!;
    return t.subscriptions().some((subId) => {
      const req = t.request(subId)!;
      return req.slice !== undefined && req.spec.model === key.model && !(this.sliceIn(req.slice) && this.host.host.caughtUp) && (t.result(subId)?.ids ?? []).includes(key.id);
    });
  }

  /** A comment view of one issue's slice: a page (sorted, maybe limited, maybe with its total), a count or the slice's collection. */
  mountSlice(si: number): Mount {
    const r = this.r3;
    const store = this.stores[si]!;
    const issue = r.pick(SLICE_IDS);
    const kind = r.pick(["page", "page", "count", "where"] as const);
    const limit = r.chance(0.5) ? 1 + r.int(2) : null;
    const total = r.chance(0.4);
    const read =
      kind === "page"
        ? () => {
            let q = store.query(Comment).where("issueId", issue).orderBy("text" as never).orderBy("id" as never);
            if (limit !== null) q = q.limit(limit);
            if (total) q = q.withTotal();
            const p = q.page({ suspend: true });
            return { rows: p.items.map((c) => [c.id, c.text]), total: p.total };
          }
        : kind === "count"
          ? () => store.query(Comment).where("issueId", issue).count({ suspend: true })
          : () => store.where(Comment, "issueId", issue).current.map((c) => [c.id, c.text]);
    const ids = (v: unknown): unknown => {
      if (Array.isArray(v)) return v.map((x) => (x as [string, string])[0]);
      if (v && typeof v === "object" && "rows" in v) return { ids: (v as { rows: Array<[string, string]> }).rows.map((x) => x[0]), total: (v as { total?: number }).total };
      return v;
    };
    const spec = {
      model: "Comment",
      filter: { type: "eq", field: "issueId", value: issue },
      ...(kind === "count" ? {} : { sort: [...(kind === "page" ? [{ field: "text" }] : []), { field: "id" }], limit: limit !== null && kind === "page" ? limit : 100 }),
      ...(kind === "page" && total ? { includeTotal: true } : {}),
    } as QuerySpec;
    const query: Mount["query"] = {
      req: { spec, mode: kind === "count" ? "count" : "rows" },
      value: (x) => (kind === "count" ? x.count : kind === "page" ? { ids: x.ids ?? [], total: x.total } : (x.ids ?? [])),
    };
    const m: Mount = { store: si, label: `comments-${kind}:${issue}`, read, values: [], stop: null, slice: issue, limit: kind === "page" ? limit : null, fresh: true, project: ids, query };
    this.mounts.push(m);
    return this.mount(si, m);
  }

  /**
   * A view of every comment (no slice names it): a page by text, maybe limited, or the count.
   * It is a window of the model: the server answers it, and until its first answer the page
   * shows the comments the replica holds. Only comments of an issue: this server accepts a
   * patch of a comment that never existed and shows the row it makes, which a replica keeps
   * hidden (RFC 0004 section 10.9), and no slice holds.
   */
  mountModel(si: number): Mount {
    const r = this.r4;
    const store = this.stores[si]!;
    const kind = r.pick(["page", "page", "count"] as const);
    const limit = r.chance(0.6) ? 1 + r.int(3) : null;
    const read =
      kind === "page"
        ? () => {
            let q = store.query(Comment).whereExists("issueId").orderBy("text" as never).orderBy("id" as never);
            if (limit !== null) q = q.limit(limit);
            return q.page({ suspend: true }).items.map((c) => [c.id, c.text]);
          }
        : () => store.query(Comment).whereExists("issueId").count({ suspend: true });
    const m: Mount = { store: si, label: `comments-${kind}:all`, read, values: [], stop: null, model: true, limit: kind === "page" ? limit : null, fresh: true };
    this.mounts.push(m);
    syncStats.modelViews++;
    return this.mount(si, m);
  }

  /** A comment write: a put (maybe moving it to another issue's slice), a patch of its text, or a delete. */
  commentOp(r: Rng): MutationOp {
    const id = r.pick(COMMENT_IDS);
    const k = r.int(4);
    if (k < 2) return { op: "put", model: "Comment", id, fields: { issueId: r.pick(SLICE_IDS), text: r.pick(WORDS) }, syncGroups: [] } as MutationOp;
    if (k < 3) return { op: "patch", model: "Comment", id, fields: { text: r.pick(WORDS) } } as MutationOp;
    return { op: "delete", model: "Comment", id } as MutationOp;
  }

  /** A store writes a comment through the API (an instance it holds, or a new one). */
  commentWrite(si: number, op: MutationOp): Promise<unknown> {
    this.since.writes.push(op);
    const store = this.stores[si]!;
    const pooled = store.cache!.pool(undefined, "Comment").get(op.id) as Comment | undefined;
    if (op.op === "put") {
      if (pooled && !pooled.isDeleted) {
        Object.assign(pooled, op.fields);
        return pooled.save();
      }
      return store.create(Comment, op.fields as never, { id: op.id }).save();
    }
    if (!pooled || pooled.isDeleted) return Promise.resolve();
    if (op.op === "patch") {
      Object.assign(pooled, op.fields);
      return pooled.save();
    }
    return pooled.delete();
  }

  /** A slice step (its own stream): views of partial slices, their loads and unloads, comment writes, hand-overs. */
  async sliceStep(): Promise<SliceAction> {
    const r = this.r3;
    const action = r.pick(SLICE_ACTIONS.flatMap((a) => (a === "sliceMount" || a === "commentServer" ? [a, a] : [a])));
    const si = r.int(this.stores.length);
    const store = this.stores[si]!;
    const quiet = (p: Promise<unknown>) => {
      this.inFlight.push(p.then(() => undefined, () => undefined));
    };
    const sliceMounts = () => this.mounts.filter((m) => m.slice !== undefined);
    switch (action) {
      case "sliceMount":
        this.mountSlice(si);
        break;
      case "sliceUnmount": {
        const live = sliceMounts().filter((m) => m.stop);
        if (live.length === 0) break;
        const m = live[r.int(live.length)]!;
        m.stop!();
        m.stop = null;
        break;
      }
      case "sliceLoad":
        void store.where(Comment, "issueId", r.pick(SLICE_IDS)).load().catch(() => {});
        break;
      case "sliceUnload":
        // The tab frees a slice's collection; views still mounted on it keep their rows.
        store.dehydrateSlice(store.where(Comment, "issueId", r.pick(SLICE_IDS)));
        break;
      case "sliceExpire":
        // Retention ran out for every unmounted entry (slice collections and queries).
        store.cache!.sweep(Date.now() + 2 * this.retainMs);
        break;
      case "commentServer":
        this.srv.commit([{ op: this.commentOp(r) }]);
        break;
      case "commentLocal":
        quiet(this.commentWrite(si, this.commentOp(r)));
        break;
      case "handover":
      case "handoverFail":
      case "handoverOffline": {
        // A view of a slice no tab loaded: the server answers it while the slice's fetch waits;
        // then a server write and a tab's write land between the answer and going local, and the
        // fetch completes (`handover`), fails with the server going down (`handoverFail`), or
        // completes after every store went offline (`handoverOffline`).
        await this.settleAll();
        const free = SLICE_IDS.filter((id) => !this.sliceIn({ model: "Comment", indexName: "issueId", keyValue: id }));
        if (free.length === 0) {
          const id = r.pick(SLICE_IDS);
          for (const st of this.stores) st.dehydrateSlice(st.where(Comment, "issueId", id));
          break;
        }
        this.partialsHeld = true;
        const m = this.mountSlice(si);
        await this.hostTurns();
        // The server's answer (or nothing yet), with its rows over what the host holds. Not while
        // a rebootstrap waits for the held fetches: it holds the tabs' updates until it is done.
        const held = () => this.host.host.opfsHost?.updatesHeld === true;
        if (!held()) await this.check(`handover answered`);
        if (r.chance(0.7)) this.srv.commit([{ op: this.commentOp(r) }]);
        if (r.chance(0.5)) quiet(this.commentWrite(r.int(this.stores.length), this.commentOp(r)));
        await this.hostTurns();
        // Writes between the answer and going local: their fields over the answer's rows, membership the server's.
        if (!held()) await this.check(`handover written`);
        if (action === "handoverFail") {
          this.srv.down = true;
          this.transport!.drop();
          this.failPartials = true;
        } else if (action === "handoverOffline") {
          for (const st of this.stores) st.disconnect();
        }
        this.releasePartials();
        await this.hostTurns();
        this.failPartials = false;
        syncStats.handovers++;
        void m;
        break;
      }
      case "offlineMount":
        // Every store offline, a view of a slice the host may not have: it waits (no answer), then a store comes back.
        for (const st of this.stores) st.disconnect();
        this.mountSlice(si);
        await this.settleAll();
        quiet(store.connect());
        break;
    }
    return action;
  }

  /** Let the host run what is queued without waiting for fetches that are held. */
  async hostTurns(): Promise<void> {
    for (let i = 0; i < 6; i++) {
      await new Promise((res) => setTimeout(res, 0));
      await this.hostSettled();
    }
  }

  /**
   * While partial fetches are held, sync work that fetches slices (a rebootstrap's re-fetch of
   * the slices tabs hold) waits for `releasePartials` on the host's sync chain, so the host
   * never settles: wait for what runs without them, a bounded number of turns.
   */
  override async hostSettled(): Promise<void> {
    if (!this.partialsHeld) return this.host.settled();
    let settled = false;
    const done = this.host.settled().then(() => {
      settled = true;
    });
    for (let i = 0; i < 50 && !settled; i++) await new Promise((res) => setTimeout(res, 0));
    void done;
  }

  /**
   * What could be on a tab's screen since the client last had everything the server had: the
   * comments the server had then, its events since, and the tabs' own writes. And the groups the
   * client was given since it was last connected (`given`: those of `srv.givenGroups` before it),
   * and what the saved data of each host that opened since then held.
   */
  private since = { log: 0, comments: new Map<string, CommentRow>(), writes: [] as MutationOp[], groups: [[]] as string[][], given: 0, opened: [] as Array<{ groups: string[]; comments: Map<string, CommentRow> }> };

  /**
   * Whether a list of comments (of one issue, or all) was empty by rights at some moment since
   * then: nothing in it that the server had, the user could read and no tab had deleted or moved.
   * Rows of a lost group leave before those of a new one come, so only the groups the user had all
   * the time count. A client may be behind, so they go with any commit since; and each partition
   * has its own cursor, so each may be as of another commit. The saved data of a new host may be
   * older than the screen: once it loses a group, the host cannot tell which rows it does not hold
   * were of that group, so all of those leave.
   */
  private couldBeEmpty(issue: string | undefined): boolean {
    const { log, comments, writes, given, opened } = this.since;
    const since = this.srv.givenGroups.slice(given);
    const kept = this.keptGroups();
    const lost = opened.filter((o) => o.groups.some((g) => since.some((gs) => !gs.includes(g))));
    const inList = (c: CommentRow) => c.issueId !== undefined && (issue === undefined || c.issueId === issue);
    const takenOut = (id: string) => writes.some((w) => w.id === id && (w.op === "delete" || (w.op === "put" && !inList({ issueId: w.fields.issueId as string, groups: [] }))));
    const readable = (c: CommentRow | undefined) => c !== undefined && inList(c) && (c.groups.length === 0 || c.groups.some((g) => kept.includes(g)));
    const shown = (id: string, c: CommentRow) => readable(c) && !takenOut(id) && lost.every((o) => readable(o.comments.get(id)));
    return (this.srv.partitions ?? [undefined]).every((partition) => {
      const rows = new Set([...comments].filter(([id, c]) => this.srv.partitionOf({ model: "Comment", id }) === partition && shown(id, c)).map(([id]) => id));
      return rows.size === 0 || this.srv.log.slice(log).some(({ op, partitionId }, i) => {
        if (op.model !== "Comment" || partitionId !== partition) return false;
        const c = commentRow(this.srv.rowAfter[log + i]!);
        if (c && shown(op.id, c)) rows.add(op.id);
        else rows.delete(op.id);
        return rows.size === 0;
      });
    });
  }

  /** The groups the user had all the time since then. */
  private keptGroups(): string[] {
    return [...this.since.groups, ...this.srv.givenGroups.slice(this.since.given)].reduce((a, b) => a.filter((g) => b.includes(g)));
  }

  /**
   * Whether every row of the page `value` was of a group the user lost since then. They leave at
   * once, and the page stays empty until the server says which rows follow them (seed 7710188).
   */
  private lostPage(value: unknown): boolean {
    const kept = this.keptGroups();
    const rows = (Array.isArray(value) ? value : (value as { rows: unknown[] }).rows) as Array<[string, string]>;
    return rows.every(([id]) => {
      const was = [this.since.comments.get(id), ...this.srv.log.slice(this.since.log).map(({ op }, i) => (op.id === id && op.model === "Comment" ? commentRow(this.srv.rowAfter[this.since.log + i]!) : undefined))];
      return was.some((c) => c && c.groups.length > 0 && !c.groups.some((g) => kept.includes(g)));
    });
  }

  /**
   * Views of partial slices: once one showed a value it never goes back to pending, and a
   * view that showed rows never shows an empty list (or a zero count) between two equal
   * values (what `partialUnload` of a slice a mounted view used did), unless the list was empty.
   */
  checkSliceViews(ctx: string): void {
    for (const m of this.mounts) {
      if (m.slice === undefined && !m.model) continue;
      syncStats.sliceViewChecks++;
      const vs = m.values.map((v) => JSON.stringify(v));
      // Since it was (re)mounted: once it showed a value, never pending again.
      const mounted = vs.slice(m.since ?? 0);
      const shown = mounted.findIndex((v) => !isPending(v));
      if (shown >= 0) for (const v of mounted.slice(shown)) expect(isPending(v), `${ctx}: view ${m.label} went back to pending: ${mounted.join(" ")}`).toBe(false);
      // Within this step (from the last value checked before it).
      // (the first value of a new mount is no change of the old one).
      const from = Math.max((m.checked ?? 0) + 1, (m.since ?? 0) + 1);
      m.checked = vs.length - 1;
      for (let i = from; i + 1 < vs.length; i++) {
        const empty = vs[i] === "[]" || vs[i] === "0" || vs[i] === '{"rows":[],"total":0}' || vs[i] === '{"rows":[]}';
        if (!empty || vs[i - 1] !== vs[i + 1] || vs[i - 1] === vs[i]) continue;
        expect(this.couldBeEmpty(m.slice) || (typeof m.limit === "number" && this.lostPage(m.values[i - 1])), `${ctx}: view ${m.label} flickered empty: ${vs.slice(i - 1, i + 2).join(" ")}`).toBe(true);
      }
    }
    if (!this.transport!.connected || !this.host.host.caughtUp) return;
    this.since = { ...this.since, groups: [this.transport!.groups], given: this.srv.givenGroups.length, opened: [] };
    if (!this.isDelivered()) return;
    const waiting = new Set((JSON.parse(this.wasmEngine.pendingMutations!()) as Array<{ op: { model: string; id: string } }>).flatMap(({ op }) => (op.model === "Comment" ? [op.id] : [])));
    this.since = {
      ...this.since,
      log: this.srv.log.length,
      comments: new Map(this.srv.rowIds("Comment").map((id) => [id, commentRow(this.srv.row({ model: "Comment", id }))!])),
      writes: this.since.writes.filter((w) => waiting.has(w.id)),
    };
  }

  opfsKeys(): string[] {
    return (this.opfs as unknown as { keys(): string[] }).keys();
  }

  opfsDelete(key: string): void {
    (this.opfs as unknown as { del(k: string): void }).del(key);
  }

  override async checkCache(ctx: string, action: string | null): Promise<void> {
    await super.checkCache(ctx, action);
    this.checkSliceViews(ctx);
    this.checkPairs(ctx);
    await this.checkSync(ctx);
  }

  /** The host's confirmed live rows, by key. */
  hostRows(): Map<string, RowState> {
    const out = new Map<string, RowState>();
    for (const { key, row } of decodeRows(this.wasmEngine.exportConfirmedRows!(false))) if (!isRowDeleted(row)) out.set(rowKey(key.model, key.id), row);
    return out;
  }

  async checkSync(ctx: string): Promise<void> {
    const e = this.wasmEngine;
    const pending = new Map<string, { model: string; id: string }>();
    for (const p of JSON.parse(e.pendingMutations!()) as Array<{ clientEventId: string; op: { model: string; id: string } }>) {
      pending.set(p.clientEventId, { model: p.op.model, id: p.op.id });
      this.everPending.add(p.clientEventId);
    }
    const host = this.hostRows();
    const reported = new Set(this.host.host.opfsHost!.droppedWrites.map((d) => d.clientEventId));
    for (const [cid, key] of this.lastPending) {
      if (pending.has(cid) || this.srv.committed.has(cid) || this.srv.rejected.has(cid)) continue;
      // Dropped by the engine: only when its row went (an eviction or a purge). A rebootstrap in the
      // same step may bring the row back, as the server has it: then the host says it dropped the write.
      if (!reported.has(cid) && !this.reportedBefore.has(cid)) expect(host.has(rowKey(key.model, key.id)), `${ctx}: pending write ${cid} left the host, unsettled, its row still there`).toBe(false);
      this.dropped.add(cid);
    }
    this.lastPending = pending;
    // The host sends its writes in this order; `everPending` has them as they came.
    const queue = this.host.host.opfsHost!.liveWrites().map((p) => p.clientEventId);
    expect(queue, `${ctx}: pending writes out of order`).toEqual([...this.everPending].filter((cid) => pending.has(cid)));
    if (this.isQuiet(pending.size)) {
      syncStats.quietChecks++;
      this.checkConverged(ctx, host);
    }
  }

  /** The host has everything the server committed. */
  isDelivered(): boolean {
    const t = this.transport!;
    return t.connected && !this.partialsHeld && !this.srv.down && t.held.length === 0 && !t.holding && t.dropNext === 0 && !t.gapOpen;
  }

  isQuiet(pending: number): boolean {
    return this.isDelivered() && this.srv.inbox.length === 0 && pending === 0;
  }

  /** The host's confirmed state is the server's for the host's sync groups (instant rows; loaded slices of partial ones). */
  checkConverged(ctx: string, host: Map<string, RowState>): void {
    const sync = this.host.host.sync;
    const groups = sync.status(this.host.host.opfsHost).syncGroups;
    if (this.withAccess) expect([...groups].sort(), `${ctx}: groups the replica holds, and those the server gave this connection`).toEqual([...this.transport!.groups].sort());
    const slices = new Set(sync.slices().filter((sl) => sl.model === "Comment" && sl.indexName === "issueId").map((sl) => sl.keyValue));
    const server = new Map(this.srv.rows(groups as string[]).map((x) => [rowKey(x.key.model, x.key.id), x.row]));
    const issueId = (row: RowState) => String((row.fields.issueId as { value?: unknown } | undefined)?.value ?? "");
    const instant = new Set(Object.values(buildSchemaDescriptor(this.models).models).flatMap((m) => m.loadStrategy === "instant" ? [m.name] : []));
    const compared = (k: string, row: RowState) => {
      const model = k.split("\u0000")[0]!;
      if (instant.has(model) && model !== "Issue") syncStats.updatedModelChecks++;
      return instant.has(model) || (model === "Comment" && slices.has(issueId(row)));
    };
    for (const [k, row] of server) {
      if (!compared(k, row)) continue;
      const got = host.get(k) ?? null;
      // A row this host evicted on its own is gone until a put or a hydration brings all of it
      // back: a server patch of it makes an incomplete row, which no read shows (RFC 0004 10.9).
      // So the host shows nothing or exactly the server's row, never what is left of it.
      if (got === null && this.locallyEvicted.has(k)) continue;
      expect(visible(got), `${ctx}: host differs from the server on ${k.replace("\u0000", "/")} (groups ${groups})`).toEqual(visible(row));
    }
    for (const [k, row] of host) {
      if (!instant.has(k.split("\u0000")[0]!)) continue;
      // An answer for all groups may bring rows of one the user got since the hello: the next hello
      // names it, and until then the client does not follow its rows.
      if (this.firstGroups === "all" && row.syncGroups.length > 0 && !row.syncGroups.some((g) => groups.includes(g))) continue;
      expect(server.has(k), `${ctx}: host has ${k.replace("\u0000", "/")}, the server does not show it (groups ${groups})`).toBe(true);
      void row;
    }
  }

  /** End of a seed: everything delivered and processed; then the host equals the server and every write applied once. */
  async quiesce(ctx: string): Promise<void> {
    const t = this.transport!;
    this.srv.down = false;
    t.dropNext = 0;
    t.release();
    for (const st of this.stores) await st.connect().catch(() => {});
    t.restore();
    // A gap the host has not seen yet (a dropped batch of a partition nothing was sent on since).
    if (t.gapOpen) {
      t.drop();
      t.restore();
    }
    for (let i = 0; i < 12; i++) {
      await this.settleAll();
      this.srv.process(() => "commit");
      await this.settleAll();
      if (this.srv.inbox.length === 0 && JSON.parse(this.wasmEngine.pendingMutations!()).length === 0) break;
    }
    await this.checkCache(`${ctx} quiesced`, null);
    expect(this.isQuiet(JSON.parse(this.wasmEngine.pendingMutations!()).length), `${ctx}: not quiet at the end`).toBe(true);
    syncStats.finalConverged++;
    // Exactly once: every write the host held for the server, unless refused or dropped with its row.
    const counts = new Map<string, number>();
    for (const ev of this.srv.log) if (ev.clientEventId) counts.set(ev.clientEventId, (counts.get(ev.clientEventId) ?? 0) + 1);
    const tabRejected = new Set(this.stores.flatMap((st) => st.cache!.client.rejects.map((x) => x.clientEventId)));
    for (const cid of this.everPending) {
      if (this.srv.rejected.has(cid) || tabRejected.has(cid) || this.dropped.has(cid)) continue;
      expect(counts.get(cid) ?? 0, `${ctx}: write ${cid} applied by the server ${counts.get(cid) ?? 0} times`).toBe(1);
      syncStats.exactlyOnce++;
    }
    for (const [cid, n] of counts) expect(n, `${ctx}: ${cid} committed ${n} times`).toBe(1);
  }
}

async function runSyncSeed(seed: number, tabs: number, steps: number, opts: { reopens?: boolean; slices?: boolean; offlineEdits?: boolean; access?: boolean; saved?: boolean } = {}): Promise<void> {
  const w = new SyncWorld(seed, tabs, opts.access || opts.saved, opts.saved);
  w.offlineEditsOn = opts.offlineEdits ?? false;
  w.reopens = opts.reopens ?? true;
  w.slicesOn = opts.slices ?? true;
  await w.start();
  for (let i = 0; i < steps; i++) {
    const before = w.srv.log.length;
    const action = await w.syncStep();
    // SYNC_TRACE=1: one line per step (the server's new events, the host's rows, head, connection, pending writes, slices).
    if (process.env.SYNC_TRACE) {
      await w.settleAll();
      console.log(`step ${i} ${action}`, JSON.stringify(w.srv.log.slice(before).map((e) => [e.seq, e.partitionId, e.clientEventId, e.op.op, e.op.id, (e.op as { fields?: unknown }).fields])), "host:", [...w.hostRows().keys()].map((k) => k.split("\u0000")[1]).join(","), "head", Number(w.wasmEngine.headSeq()), JSON.stringify(w.host.host.sync.status(w.host.host.opfsHost).connection), "pend", JSON.stringify((JSON.parse(w.wasmEngine.pendingMutations!()) as Array<{ clientEventId: string; op: unknown }>).map((p) => p.op)), "inbox", w.srv.inbox.length, "slices", w.host.host.sync.slices().map((x) => x.keyValue).join(""));
    }
    if ((SAVED_ACTIONS as readonly string[]).includes(action)) savedCovered.set(action as SavedAction, (savedCovered.get(action as SavedAction) ?? 0) + 1);
    else if ((ACCESS_ACTIONS as readonly string[]).includes(action)) accessCovered.set(action as AccessAction, (accessCovered.get(action as AccessAction) ?? 0) + 1);
    else if ((SLICE_ACTIONS as readonly string[]).includes(action)) sliceCovered.set(action as SliceAction, (sliceCovered.get(action as SliceAction) ?? 0) + 1);
    else syncCovered.set(action as SyncAction, (syncCovered.get(action as SyncAction) ?? 0) + 1);
    if ((CACHE_ACTIONS as readonly string[]).includes(action)) cacheCovered.set(action as CacheAction, (cacheCovered.get(action as CacheAction) ?? 0) + 1);
    w.log.push(action);
    await w.checkCache(`seed ${seed} step ${i} (${w.log.slice(-6).join(",")})`, action);
  }
  await w.quiesce(`seed ${seed}`);
  for (const m of w.mounts) m.stop?.();
  for (const st of w.stores) st.dispose();
  w.host.host.dispose();
}

async function runCacheSeed(seed: number, tabs: number, steps: number): Promise<void> {
  const w = new CacheWorld(seed, tabs);
  await w.start();
  for (let i = 0; i < steps; i++) {
    const action = await w.cacheStep();
    cacheCovered.set(action, (cacheCovered.get(action) ?? 0) + 1);
    w.log.push(action);
    await w.checkCache(`seed ${seed} step ${i} (${w.log.slice(-6).join(",")})`, action);
  }
  for (const m of w.mounts) m.stop?.();
  for (const st of w.stores) st.dispose();
  w.host.host.dispose();
}

describe("main-thread cache: differential (RFC 0004 Phase 2)", () => {
  for (const seed of [11, 12, 13, 14, 15, 16, 17, 18]) {
    test(`fixed seed ${seed} (${2 + (seed % 2)} stores)`, async () => {
      await runCacheSeed(seed, 2 + (seed % 2), 60);
    }, 120_000);
  }

  // Randomized seeds that found a bug, kept as they ran (3 stores, 80 steps).
  for (const [seed, found] of [[997500691, "a field a row lost showed the value the instance was created with (Bun accessor init hooks)"]] as const) {
    test(`regression seed ${seed}: ${found}`, async () => {
      await runCacheSeed(seed, 3, 80);
    }, 120_000);
  }

  test("randomized seed", async () => {
    const seed = Number(process.env.CACHE_SEED) || (Date.now() ^ (Math.random() * 0x7fffffff)) >>> 0;
    console.log(`cache randomized seed ${seed}`);
    await runCacheSeed(seed, 3, 80);
  }, 120_000);

  // The host's sync loop against a scripted server (RFC 0004 Phase 2b): seeds divisible by 3 are partitioned.
  for (const seed of [21, 22, 23, 24, 25, 26, 27, 28, 29, 30]) {
    test(`sync loop, fixed seed ${seed} (${2 + (seed % 2)} stores${seed % 3 === 0 ? ", partitioned" : ""})`, async () => {
      await runSyncSeed(seed, 2 + (seed % 2), 70, { offlineEdits: true });
    }, 180_000);
  }

  // Randomized sync seeds that found a bug, kept as they ran (3 stores, 90 steps; from before
  // `reopen`, so without it).
  const syncRegressions: Array<[number, string]> = [
    [1104441499, "a batch's evictions reached tabs as a second change"],
    [377372683, "a write into a row's groups the writer cannot see stayed pending (the server rejects it)"],
    [1817963088, "store.get of a deleted row missed the row coming back"],
    [26272702, "a put without groups on a row the host lacked made it ungrouped (event syncGroups)"],
    [2066087984, "the same, another row"],
    [1021443426, "a view on an offline store during a fresh bootstrap"],
    [262991310, "a live flush already running delivered a batch before its evictions"],
    [1938758110, "acknowledgements with a cursor (the fixture's, not the fanout's) skipped events"],
  ];
  for (const [seed, found] of syncRegressions) {
    test(`sync loop, regression seed ${seed}: ${found}`, async () => {
      await runSyncSeed(seed, 3, 90, { reopens: false, slices: false });
    }, 180_000);
  }

  // Randomized sync seeds with `reopen` that found a bug, kept as they ran.
  const reopenRegressions: Array<[number, string]> = [
    [331756567, "groups that grew while offline were saved before their rows came, so a host restart never rebootstrapped them"],
    [173854067, "the version saved for the pending writes was an older one, so they were migrated twice"],
    [637379022, "a partitioned batch's eviction compared the partition seq with the engine's"],
    [1300514237, "an expanded command patched instant-model rows outside the host's groups (partial rows)"],
  ];
  for (const [seed, found] of reopenRegressions) {
    test(`sync loop, regression seed ${seed}: ${found}`, async () => {
      await runSyncSeed(seed, 3, 90, { slices: false });
    }, 180_000);
  }

  // Randomized sync seeds with partial-slice views (RFC 0004 section 6.8) that found a bug.
  const sliceRegressions: Array<[number, string, "with offline edits"?]> = [
    [1708435346, "a write was acknowledged with the first part of a split update, so its patch went before its effect"],
    [673306703, "a server answer's items kept a row the host removed since"],
    [2065216702, "a view kept across a host change went local before its catch-up, or on a slice a rebootstrap had just cleared"],
    [2002653464, "a slice loaded before the first bootstrap made a reopened replica look synced"],
    [1286499365, "a write settled while the host listed its writes stayed in pending.sbw1, so a reopen brought it back"],
    [376624341, "an update with nothing in it swallowed the acknowledgement of a write whose save had just ended: `save()` never resolved"],
    [1981513777, "slices loaded before the first bootstrap kept their old rows: the snapshot's cursor skipped their events"],
    [1910074082, "the same, a comment moved into the slice"],
    [72278942, "a row kept across a rebind that the tab deleted showed again once its delete settled"],
    [639910363, "a server batch ingested in steps reached the tabs in two updates"],
    [2131283072, "(oracle) another tab's offline write, shown and then rejected, is two real changes"],
    [1651359326, "a server patch of a row the host had evicted showed what was left of it: the engine keeps such a row incomplete and hidden"],
    [920221327, "a comment moved into a loaded slice by a server patch stayed hidden (incomplete): the host fetches it whole"],
    [1292755544, "the confirm of a tab's own move into a loaded slice hid the row for one update before its fetch completed it"],
    [784562236, "a patch kept over a kept row was lost on a second host change (the new host's acknowledgements count from 0)"],
    [1246944939, "(scripted server) a command on a row the server holds deleted dropped its ops on other rows"],
    [269268543, "a restarted host whose tabs were offline rebootstrapped for no sync groups: every row cleared, the server's cursor kept"],
    [1745688979, "a batch behind a gap and its catch-up reached the tabs as two changes"],
    [835431251, "a transport that reconnected on its own kept the groups of its first connect: the server evicted rows of the host's new groups as it committed them"],
    [680234232, "(harness) a rebootstrap's slice fetches waited for the partial fetches a handover held, and the step waited for the host to settle"],
    [1373118761, "a row dropped while the tab's release of it was in flight came back with no result change, and the view whose items left it out never showed it"],
    [292777113, "(oracle) a page a new host keeps until it caught up names a row a pending delete removed: the row leaves the screen as on a server answer"],
    [102284662, "a server event for a row the replica lacked moved a window's count, which the server's next answer took back"],
    [214053472, "a pending write moved a page's row past the end of the server's page: the page was empty until the server took the write"],
    [195033490, "the same for a view of the whole model, whose rows two pending writes had moved past the end of the server's page"],
    [55446, "unloading a slice evicted rows a view of the whole model showed"],
    [308854, "a page was one row short between a row's delete and the server's answer", "with offline edits"],
    [2743911632, "a view showed an empty page when its host was killed, before the next one had an answer", "with offline edits"],
    [2563011959, "the same for a collection, while its store was offline", "with offline edits"],
    [2752723963, "a row entered a page one update before the total counted it"],
    [2915367852, "a row with a waiting edit left its list on a new host, whose rebootstrap fetched it only after the clear"],
    [926536, "(oracle) a catch-up while a view mounts is a change of its own", "with offline edits"],
    [1175140, "(oracle) the same after a tab's write", "with offline edits"],
    [3380729271, "(oracle) two partitions a reconnect catches up on are two changes", "with offline edits"],
    [1283078731, "(oracle) a row deleted meanwhile stays in a view that waits for its new host to catch up"],
    [848735545, "(oracle) the same for a row its own tab deleted"],
    [1827718737, "a waiting view lost a row with a pending edit when a rebootstrap cleared the replica"],
    [961741071, "(oracle) a store left a group, which dropped a write into it, and a rebootstrap brought the row back"],
    [1413005872, "a compaction saved the segments without the rows a page had changed since the last flush, and the host was killed", "with offline edits"],
    [269259, "a partitioned page finished a running eviction, and the tabs kept the rows it removed"],
    [631403699, "a rebootstrap cleared a row that a restored write moves before it knew the row: the view was empty until it came"],
    [3194415658, "(oracle) a dropped write was reported by a host that then went, and a rebootstrap brought its row back"],
    [1379278933, "a new host's rebootstrap brought a slice's rows, but its views waited for the connect to end, which failed", "with offline edits"],
  ];
  for (const [seed, found, edits] of sliceRegressions) {
    test(`sync loop, regression seed ${seed}: ${found}`, async () => {
      await runSyncSeed(seed, 3, 90, { offlineEdits: edits !== undefined });
    }, 180_000);
  }

  for (const seed of [31, 32, 33, 34, 35, 36, 37, 38]) {
    test(`sync loop with access, fixed seed ${seed}${seed % 3 === 0 ? " (partitioned)" : ""}`, async () => {
      await runSyncSeed(seed, 2 + (seed % 2), 70, { offlineEdits: true, access: true });
    }, 180_000);
  }

  // Randomized seeds with access that found a bug.
  const accessRegressions: Array<[number, string, "with offline edits"?]> = [
    [2318564686, "an update in parts showed one row of a commit before the other"],
    [1043728364, "a view kept from the host before got one row of a commit, through another view, and never the other", "with offline edits"],
    [2692502303, "(oracle) a rebootstrap as a view mounts is a change of its own"],
    [1130055260, "a waiting write into a group the user lacks made a new host run every view before it had their rows"],
    [3776248612, "a lost group took a public row a pending write had moved into it, and the server never sent it again"],
  ];
  for (const [seed, found, edits] of accessRegressions) {
    test(`sync loop with access, regression seed ${seed}: ${found}`, async () => {
      await runSyncSeed(seed, 3, 90, { offlineEdits: edits !== undefined, access: true });
    }, 180_000);
  }

  test("sync loop with access, randomized seed", async () => {
    const seed = Number(process.env.SYNC_SEED) || (Date.now() ^ (Math.random() * 0x7fffffff)) >>> 0;
    console.log(`sync with access randomized seed ${seed}`);
    await runSyncSeed(seed, 3, 90, { offlineEdits: process.env.SYNC_OFFLINE_EDITS !== "0", access: true });
  }, 180_000);

  for (const seed of [41, 42, 43, 44, 45, 46, 47, 48]) {
    test(`saved data, fixed seed ${seed}${seed % 3 === 0 ? " (partitioned)" : ""}`, async () => {
      await runSyncSeed(seed, 2 + (seed % 2), 70, { offlineEdits: true, saved: true });
    }, 180_000);
  }

  test("saved data, randomized seed", async () => {
    const seed = Number(process.env.SYNC_SEED) || (Date.now() ^ (Math.random() * 0x7fffffff)) >>> 0;
    console.log(`saved data randomized seed ${seed}`);
    await runSyncSeed(seed, 3, 90, { offlineEdits: process.env.SYNC_OFFLINE_EDITS !== "0", saved: true });
  }, 180_000);

  test("sync loop, randomized seed", async () => {
    const seed = Number(process.env.SYNC_SEED) || (Date.now() ^ (Math.random() * 0x7fffffff)) >>> 0;
    console.log(`sync randomized seed ${seed}`);
    await runSyncSeed(seed, 3, 90, { slices: process.env.SYNC_SLICES !== "0", offlineEdits: process.env.SYNC_OFFLINE_EDITS !== "0" });
  }, 180_000);

  test("every cache and sync action ran", () => {
    if (process.env.LIVE_DEBUG) console.log(JSON.stringify(cacheStats), JSON.stringify(syncStats), JSON.stringify([...syncCovered]));
    expect(SYNC_ACTIONS.filter((a) => !syncCovered.get(a))).toEqual([]);
    expect(SLICE_ACTIONS.filter((a) => !sliceCovered.get(a))).toEqual([]);
    expect(ACCESS_ACTIONS.filter((a) => !accessCovered.get(a))).toEqual([]);
    expect(SAVED_ACTIONS.filter((a) => !savedCovered.get(a))).toEqual([]);
    expect(syncStats.bothChecks, "views of an instant and a partial row one commit changes").toBeGreaterThan(0);
    expect(syncStats.updatedModelChecks, "rows of models an update made instant").toBeGreaterThan(0);
    expect(syncStats.pairChecks, "views of two rows one commit changes").toBeGreaterThan(0);
    expect(syncStats.lateChecks, "views the server did not answer in time").toBeGreaterThan(0);
    expect(syncStats.remoteAnswers, "views answered by the server").toBeGreaterThan(0);
    expect(syncStats.windowChecks, "window views compared with the server's answer while quiet").toBeGreaterThan(0);
    if (process.env.SYNC_MODEL_VIEWS !== "0") expect(syncStats.modelViews, "views of the whole partial model (no slice)").toBeGreaterThan(0);
    expect(syncStats.handovers, "hand-overs from the server's answer to the replica's").toBeGreaterThan(0);
    expect(syncStats.quietChecks, "convergence checked while quiet").toBeGreaterThan(0);
    expect(syncStats.heldDuringBootstrap, "views mounted during a first bootstrap").toBeGreaterThan(0);
    expect(syncStats.partitionedSeeds).toBeGreaterThan(0);
    expect(syncStats.exactlyOnce, "writes checked applied once").toBeGreaterThan(0);
    expect(syncStats.reopens, "reopened at a new schema version").toBeGreaterThan(0);
    expect(syncStats.lastEditChecks, "offline edits across reloads, the last one kept").toBeGreaterThan(0);
    expect(syncStats.migratedRows, "replica rows migrated on reopen").toBeGreaterThan(0);
    expect(CACHE_ACTIONS.filter((a) => !cacheCovered.get(a))).toEqual([]);
    expect(cacheStats.flickerChecks).toBeGreaterThan(0);
    expect(cacheStats.heldChecks).toBeGreaterThan(0);
    expect(cacheStats.remountsWithoutRoundTrip).toBeGreaterThan(0);
    expect(cacheStats.partsSeen, "updates in parts").toBeGreaterThan(0);
    expect(cacheStats.released, "cache evictions released rows").toBeGreaterThan(0);
  });
});
