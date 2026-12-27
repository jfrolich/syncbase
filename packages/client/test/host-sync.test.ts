/**
 * The host's sync loop (RFC 0004 Phase 2b): focused cases next to the differential suite in
 * `host-live.test.ts`. A `SyncedStore` on `createInProcessHost` with a scripted server.
 */
import { describe, expect, test } from "bun:test";
import { autorun } from "@syncbase/reactive";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import { ScriptedServer, killable, memoryOpfs } from "./scripted-server.ts";
import {
  Model,
  SyncedStore,
  buildSchemaDescriptor,
  createInProcessHost,
  field,
  model,
  type ModelClass,
  type MutationOp,
  type RustWasmModule,
  type SharedPortLike,
  type SyncGroups,
  type SyncTransport,
  type StoreReject,
  type CrdtCodec,
  type CrdtFieldController,
  SimpleTextCrdtCodec,
  SimpleTextDoc,
  crdtField,
  defineCommand,
} from "../src/index.ts";
import { decodeWire, isSyncbaseBinary } from "../src/wire.ts";
import { decodeRow, encodeRows } from "../src/row-codec.ts";
import { rid } from "./rid.ts";

@model({ name: "Issue", loadStrategy: "instant" })
class Issue extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
  @field({ type: "number", indexed: true }) accessor prio = 0;
}

const schema = buildSchemaDescriptor([Issue]);
const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/** A tab's port that records what the host posts to it. */
function countingPort(port: SharedPortLike) {
  const seen: Array<{ type: string; bytes: number }> = [];
  port.addEventListener("message", (ev) => {
    const d = ev.data as unknown;
    let msg: { type?: string; frame?: Uint8Array } | null = null;
    let bytes = 0;
    if (d instanceof Uint8Array) {
      bytes = d.byteLength;
      if (isSyncbaseBinary(d)) msg = decodeWire(d);
    } else if (d && typeof d === "object") {
      msg = d as { type?: string; frame?: Uint8Array };
      bytes = msg.frame?.byteLength ?? JSON.stringify(d, (_k, v) => (v instanceof Uint8Array ? `<${v.byteLength}>` : v)).length;
    }
    seen.push({ type: msg?.type ?? "?", bytes });
  });
  return { port, seen };
}

function setup(opts: { rows?: number; groups?: string[]; onReject?: (r: StoreReject) => void; retryBaseDelayMs?: number } = {}) {
  const srv = new ScriptedServer(wasm, schema);
  const n = opts.rows ?? 0;
  if (n > 0) {
    srv.commit(
      Array.from({ length: n }, (_, i) => ({
        op: { op: "put", model: "Issue", id: `i${String(i).padStart(5, "0")}`, fields: { title: `t${i}`, status: i % 2 ? "done" : "todo", prio: i % 4 }, syncGroups: [] } as MutationOp,
      })),
    );
  }
  const transport = srv.transport();
  const host = createInProcessHost({
    schema,
    wasm,
    dbName: "host-sync",
    transport,
    retryBaseDelayMs: opts.retryBaseDelayMs,
    opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 },
  });
  const tab = countingPort(host.connect());
  const store = new SyncedStore({ userId: "u", models: [Issue], host: { connect: () => tab.port, dbName: "host-sync", upstream: true }, syncGroups: opts.groups ?? ["g:1"], ...(opts.onReject ? { onReject: opts.onReject } : {}) });
  return { srv, transport, host, store, seen: tab.seen };
}

describe("host sync loop (RFC 0004 Phase 2b)", () => {
  test("hello repair continues past a replacement snapshot below its target", async () => {
    const { host, transport } = setup();
    const upstream: SyncTransport = transport;
    let boots = 0;
    upstream.fetchBootstrap = async () => ({ headSeq: ++boots, rows: [] });
    const cursors: number[] = [];
    upstream.fetchDelta = async after => {
      cursors.push(after);
      return { headSeq: 3, events: [], rejected: [], rebootstrapRequired: after === 1 };
    };
    upstream.connect = async params => {
      await params.repair!(params.syncGroups as string[], { headSeq: 3 });
      expect(host.host.opfsHost!.workspaceCursor).toBe(3);
    };
    await host.host.sync.connect("tab", { clientId: "c", userId: "u", syncGroups: [], schemaVersion: 1 });
    expect(cursors).toEqual([1, 2]);
    host.host.dispose();
  });

  test("a server that loses its data between the first load and the hello", async () => {
    const { store, transport, srv, host } = setup();
    const add = (server: ScriptedServer, title: string) => server.commit([{ op: { op: "put", model: "Issue", id: rid(title), fields: { title }, syncGroups: ["g:1"] } }]);
    add(srv, "old");
    const next = new ScriptedServer(wasm, srv.schema);
    add(next, "new");
    const load = transport.fetchBootstrap.bind(transport);
    transport.fetchBootstrap = async (groups) => {
      const boot = await load(groups);
      Object.assign(transport, { server: next });
      return boot;
    };
    await store.connect();
    await host.settled();
    expect(host.host.opfsHost!.engine!.get("Issue", rid("old"))).toBeUndefined();
    expect(host.host.opfsHost!.engine!.get("Issue", rid("new"))).toBeDefined();
    // Loaded for the first time and for the new data, and not for any other reason.
    expect(transport.calls.bootstrap).toBe(2);
    await store.disconnect();
    await store.connect();
    await host.settled();
    expect(transport.calls.bootstrap).toBe(2);
    host.host.dispose();
  });

  test("one vector page checks every eviction against the owning partition and hydrated clock", async () => {
    const { host, transport, srv } = setup();
    transport.fetchBootstrap = async () => ({ headSeq: 1000, partitionSeqs: { A: 5, B: 1000 }, rows: [] });
    const sync = host.host.sync;
    await sync.connect("tab", { clientId: "c", userId: "u", syncGroups: [], schemaVersion: 1 });
    const replica = host.host.opfsHost!;
    const key = { model: "Issue", id: rid("x") };
    srv.seq = 69;
    transport.holding = true;
    srv.commit([{ op: { ...key, op: "put", fields: { title: "new" }, syncGroups: [] } }]);
    await replica.hydrateRows([encodeRows([{ key, row: { ...srv.row(key)!, partition: "A" } }])]);
    const evict = (partitionId: string, seq: number) => ({ ...key, partitionId, seq });
    sync.onServerBatch({ events: [], rejected: [], headSeq: 1001, partitionSeqs: { A: 70, B: 1001 },
      evictedKeys: [evict("A", 6), evict("B", 1001)] });
    await sync.idle();
    expect(replica.engine!.get("Issue", rid("x"))).toBeDefined();
    sync.onServerBatch({ events: [], rejected: [], headSeq: 1001, partitionSeqs: { A: 71, B: 1001 }, evictedKeys: [evict("A", 71)] });
    await sync.idle();
    expect(replica.engine!.get("Issue", rid("x"))).toBeUndefined();
    host.host.dispose();
  });

  test("group shrink retains authorized cursors and replaces the replica when a partition leaves", async () => {
    const { host, transport } = setup();
    const upstream: SyncTransport = transport;
    let boots = 0;
    const vector = (groups: string[]): Record<string, number> => groups.includes("b") ? { A: 8, B: 4 } : { A: 8 };
    upstream.fetchBootstrap = async groups => {
      boots++;
      return { headSeq: 8, partitionSeqs: vector(groups as string[]), rows: [] };
    };
    upstream.connect = async params => {
      await params.repair!(params.syncGroups as string[], { headSeq: 8, partitionSeqs: vector(params.syncGroups as string[]) });
      await params.drained!();
    };
    await host.host.sync.connect("tab", { userId: "u", clientId: "c", syncGroups: ["a", "b", "c"], schemaVersion: 1 });
    await host.host.sync.setSyncGroups("tab", ["a", "b"]);
    expect(host.host.opfsHost!.partitionSeqs).toEqual({ A: 8, B: 4 });
    expect(boots).toBe(1);
    await host.host.sync.setSyncGroups("tab", ["a"]);
    expect(host.host.opfsHost!.partitionSeqs).toEqual({ A: 8 });
    expect(boots).toBe(2);
    host.host.dispose();
  });

  test("a group shrink supersedes an outstanding first hello and discards its buffered partition", async () => {
    const { host, transport } = setup();
    const upstream: SyncTransport = transport;
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const opened: string[][] = [];
    const vector = (groups: string[]): Record<string, number> => groups.includes("b") ? { A: 8, B: 4 } : { A: 8 };
    upstream.fetchBootstrap = async groups => ({ headSeq: 8, partitionSeqs: vector(groups as string[]), rows: [] });
    upstream.connect = async params => {
      opened.push(params.syncGroups as string[]);
      if (opened.length === 1) {
        started.resolve();
        await release.promise;
      }
      await params.repair!(params.syncGroups as string[], { headSeq: 8, partitionSeqs: vector(params.syncGroups as string[]) });
      if (params.syncGroups.includes("b")) host.host.sync.onServerBatch({ partitionId: "B", headSeq: 5, rejected: [], events: [
        { seq: 5, clientEventId: null, op: { op: "put", model: "Issue", id: "revoked", fields: { title: "hidden" }, syncGroups: ["b"] } },
      ] });
      await params.drained!();
    };
    const connecting = host.host.sync.connect("tab", { userId: "u", clientId: "c", syncGroups: ["a", "b"], schemaVersion: 1 });
    await started.promise;
    await host.host.sync.setSyncGroups("tab", ["a"]);
    release.resolve();
    await connecting;
    expect(opened).toEqual([["a", "b"], ["a"]]);
    expect(host.host.opfsHost!.partitionSeqs).toEqual({ A: 8 });
    expect(host.host.opfsHost!.engine!.get("Issue", "revoked")).toBeUndefined();
    host.host.dispose();
  });

  test("failed live gap repair retries without another visible broadcast", async () => {
    const { host, transport, srv } = setup({ retryBaseDelayMs: 1 });
    const upstream: SyncTransport = transport;
    const repaired = Promise.withResolvers<void>();
    const cursors: number[] = [];
    upstream.connect = async params => {
      await params.repair!(params.syncGroups as string[], { headSeq: srv.seq });
      await params.drained!();
      host.host.sync.onConnectionState("connected");
      if (srv.seq === 3) repaired.resolve();
    };
    upstream.fetchDelta = async (cursor, groups) => {
      cursors.push(cursor);
      if (cursors.length === 1) throw Error("temporary HTTP failure");
      return srv.delta(cursor, groups, {});
    };
    await host.host.sync.connect("tab", { userId: "u", clientId: "c", syncGroups: ["a"], schemaVersion: 1 });
    srv.commit(["a", "b", "b"].map((g, i) => ({ op: { op: "put" as const, model: "Issue", id: `${i}`, fields: { title: g }, syncGroups: [g] } })));
    host.host.sync.onServerBatch({ events: [], rejected: [], prevSeq: 1, headSeq: 2 });
    await repaired.promise;
    expect(cursors).toEqual([0, 0]);
    expect(host.host.opfsHost!.workspaceCursor).toBe(3);
    expect(host.host.opfsHost!.engine!.get("Issue", "0")).toBeDefined();
    expect(host.host.opfsHost!.engine!.get("Issue", "1")).toBeUndefined();
    host.host.dispose();
  });

  test("buffered gap failure rejects this handshake without poisoning the next attempt", async () => {
    const { host, transport } = setup({ rows: 1 });
    const upstream: SyncTransport = transport;
    upstream.connect = async params => {
      const signal = new AbortController().signal;
      await params.repair!(params.syncGroups as string[], { headSeq: 1 }, signal);
      transport.fetchDelta = async () => { throw new Error("repair failed"); };
      host.host.sync.onServerBatch({ events: [], rejected: [], prevSeq: 2, headSeq: 3 });
      await expect(params.drained!(signal)).rejects.toThrow("repair failed");
      await params.repair!(params.syncGroups as string[], { headSeq: 1 }, new AbortController().signal);
      await params.drained!();
    };
    await host.host.sync.connect("tab", { userId: "u", clientId: "c", syncGroups: [], schemaVersion: 1 });
    host.host.dispose();
  });

  test("a cancelled provisional rollback releases the queue for the next handshake", async () => {
    const { host, transport } = setup({ rows: 1 });
    const upstream: SyncTransport = transport;
    upstream.connect = async params => {
      const controller = new AbortController();
      host.host.sync.onServerBatch({ events: [], rejected: [], headSeq: 2, durableSeq: 1 });
      await params.drained!();
      const bootstrap = upstream.fetchBootstrap.bind(upstream);
      upstream.fetchBootstrap = async (_, __, signal) => {
        expect(signal?.aborted).toBe(false);
        controller.abort(new Error("timeout"));
        signal!.throwIfAborted();
        throw new Error("missing cancellation");
      };
      await expect(params.repair!(params.syncGroups as string[], { headSeq: 1 }, controller.signal)).rejects.toThrow("timeout");
      upstream.fetchBootstrap = bootstrap;
      await params.repair!(params.syncGroups as string[], { headSeq: 1 }, new AbortController().signal);
    };
    await host.host.sync.connect("tab", { userId: "u", clientId: "c", syncGroups: [], schemaVersion: 1 });
    host.host.dispose();
  });

  test("a write that no longer applies after a rollback is dropped and reported; the others are sent again", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([{ op: { op: "put", model: "Issue", id: rid("x"), fields: { title: "x" }, syncGroups: [] } }]);
    // Valid only while its row is there.
    const close = defineCommand({ name: "close", model: "Issue", apply: ({ model, id, current }) => [{ op: "patch", model, id: current ? id : "none", fields: { status: "done" } }] });
    const transport = srv.transport();
    const host = createInProcessHost({ schema, wasm, dbName: "rollback", transport, commands: [close], opfsOptions: { getOpfsRoot: async () => null } });
    const sync = host.host.sync;
    await sync.connect("tab", { userId: "u", clientId: "c", syncGroups: [], schemaVersion: 1 });
    const client = host.connectClient("u");
    const writes: MutationOp[] = [
      { op: "command", name: "close", model: "Issue", id: rid("x"), payload: null },
      { op: "put", model: "Issue", id: rid("y"), fields: { title: "y" }, syncGroups: [] },
    ];
    writes.forEach((op, i) => client.mutate(op, { clientEventId: `w${i}` }));
    await host.settled();
    const engine = host.host.opfsHost!.engine!;
    const pending = () => (JSON.parse(engine.pendingMutations!()) as Array<{ clientEventId: string }>).map((p) => p.clientEventId);
    expect(pending()).toEqual(["w0", "w1"]);
    // The owner relays both before they are durable, and is lost. Its successor has no row `x`.
    sync.onServerBatch({ events: [
      { seq: 2, clientEventId: "w0", op: { op: "patch", model: "Issue", id: rid("x"), fields: { status: "done" } } },
      { seq: 3, clientEventId: "w1", op: writes[1]! },
    ], rejected: [], headSeq: 3, durableSeq: 1 });
    await sync.idle();
    expect(pending()).toEqual([]);
    transport.fetchBootstrap = async () => ({ headSeq: 1, rows: [] });
    transport.drop();
    transport.restore();
    await sync.idle();
    await host.settled();
    expect(pending()).toEqual(["w1"]);
    expect(sync.status(host.host.opfsHost!).droppedWrites).toMatchObject([{ clientEventId: "w0", error: expect.stringContaining("invalid row ID 'none'") }]);
    host.host.dispose();
  });

  test("a write put back after a rollback stays below the edits made since", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([{ op: { op: "put", model: "Issue", id: rid("x"), fields: { title: "x" }, syncGroups: [] } }]);
    const transport = srv.transport();
    const host = createInProcessHost({ schema, wasm, dbName: "rollback-order", transport, opfsOptions: { getOpfsRoot: async () => null } });
    const sync = host.host.sync;
    await sync.connect("tab", { userId: "u", clientId: "c", syncGroups: [], schemaVersion: 1 });
    const client = host.connectClient("u");
    const edit = (title: string) => client.mutate({ op: "patch", model: "Issue", id: rid("x"), fields: { title } }, { clientEventId: title });
    edit("older");
    await host.settled();
    // The owner relays it before it is durable, and is lost; the row is edited again meanwhile.
    sync.onServerBatch({ events: [{ seq: 2, clientEventId: "older", op: { op: "patch", model: "Issue", id: rid("x"), fields: { title: "older" } } }], rejected: [], headSeq: 2, durableSeq: 1 });
    await sync.idle();
    transport.drop();
    edit("newer");
    await host.settled();
    srv.inbox.length = 0;
    transport.restore();
    await sync.idle();
    await host.settled();
    const engine = host.host.opfsHost!.engine!;
    const row = decodeRow(engine.get("Issue", rid("x"))!);
    expect(row.fields.title).toMatchObject({ value: "newer" });
    expect((JSON.parse(engine.pendingMutations!()) as Array<{ clientEventId: string }>).map((p) => p.clientEventId)).toEqual(["older", "newer"]);
    host.host.dispose();
  });

  test("disposing a host during bootstrap never opens a late upstream socket", async () => {
    const { host, transport, srv } = setup();
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    transport.fetchBootstrap = async groups => {
      started.resolve();
      await release.promise;
      return srv.bootstrap(groups);
    };
    const connecting = host.host.sync.connect("tab", { userId: "u", clientId: "c", syncGroups: [], schemaVersion: 1 });
    await started.promise;
    host.host.dispose();
    release.resolve();
    await connecting;
    expect(transport.calls.connect).toBe(0);
  });

  test("a bootstrap of 500 rows with a 50-row view sends the tab the view's rows only", async () => {
    const { host, store, seen } = setup({ rows: 500 });
    const values: number[] = [];
    const stop = autorun(() => {
      try {
        values.push(store.query(Issue).orderBy("prio").limit(50).page().items.length);
      } catch {
        // pending
      }
    });
    await store.connect();
    await host.settled();
    await store.settled();
    expect(values.at(-1)).toBe(50);
    const cache = store.cache!;
    // Rows reach the tab only as row fills of its update frames: the view's.
    expect(cache.stats.rowsReceived).toBeLessThanOrEqual(50);
    const types = new Set(seen.map((s) => s.type));
    expect([...types].filter((t) => !["liveUpdate", "liveUpdateEnd", "liveHost", "syncStatus", "connectionState", "engineResult", "rpcResult"].includes(t))).toEqual([]);
    // Nothing but update frames is larger than a status message.
    for (const s of seen) if (s.type !== "liveUpdate") expect(s.bytes, `${s.type} message size`).toBeLessThan(2_048);
    stop();
    store.dispose?.();
    host.host.dispose();
  }, 60_000);

  test("a put without groups on a row the host lacks keeps the event's effective groups", async () => {
    const { srv, host, store } = setup({ groups: ["g:1"] });
    srv.commit([{ op: { op: "put", model: "Issue", id: rid("x"), fields: { title: "a", status: "todo", prio: 1 }, syncGroups: ["g:1"] } as MutationOp }]);
    await store.connect();
    await host.settled();
    const engine = host.host.opfsHost!.engine!;
    expect(engine.getRawConfirmed!("Issue", rid("x"))).toBeDefined();
    // The host lets the row go (a local eviction); the server's next put has no groups of its own.
    engine.evictRows!(JSON.stringify([{ model: "Issue", id: rid("x") }]));
    expect(engine.getRawConfirmed!("Issue", rid("x"))).toBeUndefined();
    srv.commit([{ op: { op: "put", model: "Issue", id: rid("x"), fields: { title: "b", status: "done", prio: 2 }, syncGroups: [] } as MutationOp }]);
    await host.settled();
    expect(srv.row({ model: "Issue", id: rid("x") })!.syncGroups).toEqual(["g:1"]);
    const row = engine.getRawConfirmed!("Issue", rid("x"));
    expect(row).toBeDefined();
    expect(decodeRow(row!).syncGroups).toEqual(["g:1"]);
    host.host.dispose();
  });

  test("store.get of a row deleted by this tab shows it again when the server re-creates it", async () => {
    const { srv, host, store } = setup({ groups: [] });
    srv.commit([{ op: { op: "put", model: "Issue", id: rid("r"), fields: { title: "one", status: "todo", prio: 1 }, syncGroups: [] } as MutationOp }]);
    await store.connect();
    await host.settled();
    await store.load(Issue, rid("r"));
    const seen: Array<string | null> = [];
    const stop = autorun(() => {
      seen.push(store.get(Issue, rid("r"))?.title ?? null);
    });
    await store.get(Issue, rid("r"))!.delete();
    await host.settled();
    await store.settled();
    expect(seen.at(-1)).toBe(null);
    // The server commits the delete, then re-creates the row.
    srv.process();
    await host.settled();
    await store.settled();
    srv.commit([{ op: { op: "put", model: "Issue", id: rid("r"), fields: { title: "two", status: "todo", prio: 1 }, syncGroups: [] } as MutationOp }]);
    await host.settled();
    await store.settled();
    expect(store.get(Issue, rid("r"))?.title).toBe("two");
    expect(seen.at(-1)).toBe("two");
    stop();
    host.host.dispose();
  });

  test("a batch that adds a row and moves it out of the groups is one change for the tabs", async () => {
    const { srv, host, store } = setup({ groups: ["g:1"] });
    srv.commit([{ op: { op: "put", model: "Issue", id: "a", fields: { title: "a", status: "todo", prio: 1 }, syncGroups: ["g:1"] } as MutationOp }]);
    await store.connect();
    await host.settled();
    const counts: number[] = [];
    const stop = autorun(() => {
      try {
        counts.push(store.query(Issue).count());
      } catch {
        // pending
      }
    });
    await host.settled();
    await store.settled();
    expect(counts.at(-1)).toBe(1);
    const before = counts.length;
    // One commit: a new row in g:1, then a's move to g:2 (an eviction for this client).
    srv.commit([
      { op: { op: "put", model: "Issue", id: "b", fields: { title: "b", status: "todo", prio: 1 }, syncGroups: ["g:1"] } as MutationOp },
      { op: { op: "patch", model: "Issue", id: "a", fields: {}, syncGroups: ["g:2"] } as MutationOp },
    ]);
    await host.settled();
    await store.settled();
    // 1 -> 1: never 2 (the put shown before the eviction).
    expect(counts.slice(before - 1)).not.toContain(2);
    expect(counts.at(-1)).toBe(1);
    stop();
    host.host.dispose();
  });

  test("onReject carries the refused write (the server's reject reaches the store)", async () => {
    const rejects: StoreReject[] = [];
    const { srv, host, store } = setup({ groups: ["g:1"], onReject: (r) => rejects.push(r) });
    await store.connect();
    await host.settled();
    const saving = store.create(Issue, { title: "nope", status: "todo", prio: 3 }, { id: rid("z"), syncGroups: ["g:1"] }).save();
    await host.settled();
    srv.process(() => "reject");
    await host.settled();
    await store.settled();
    await saving.catch(() => {});
    expect(rejects.length).toBe(1);
    const r = rejects[0]!;
    expect(r.error).toContain("denied");
    expect(r.op).toMatchObject({ op: "put", model: "Issue", id: rid("z") });
    expect(store.get(Issue, rid("z"))).toBeUndefined();
    host.host.dispose();
  });

  test("an unsent edit of a row the client lost is answered by the server, or reported when the client gave up its groups", async () => {
    const rejects: StoreReject[] = [];
    const { srv, transport, host, store } = setup({ groups: ["g:1", "g:2"], onReject: (r) => rejects.push(r) });
    const settled = async () => { await host.settled(); await store.settled(); await host.settled(); };
    srv.commit(["g:1", "g:2"].map((g) => ({ op: { op: "put", model: "Issue", id: rid(g), fields: { title: g, status: "todo", prio: 1 }, syncGroups: [g] } as MutationOp })));
    await store.connect();
    await settled();
    const rows = new Map<string, Issue>();
    for (const g of ["g:1", "g:2"]) rows.set(g, (await store.load(Issue, rid(g)))!);
    transport.drop();
    for (const g of ["g:1", "g:2"]) {
      const row = rows.get(g)!;
      row.title = "edited offline";
      await row.save();
    }
    srv.commit([{ op: { op: "patch", model: "Issue", id: rid("g:1"), fields: {}, syncGroups: ["g:3"] } as MutationOp }]);
    transport.restore();
    await settled();
    // The row is gone from the screen, whole, while its edit waits for the server's answer.
    expect([store.get(Issue, rid("g:1")), host.host.opfsHost!.engine!.get("Issue", rid("g:1"))]).toEqual([undefined, undefined]);
    srv.process((m) => m.op.id === rid("g:1") ? "reject" : "keep");
    await settled();
    expect(rejects.map((r) => r.op)).toMatchObject([{ id: rid("g:1"), fields: { title: "edited offline" } }]);
    expect(store.hostSyncStatus?.droppedWrites).toBeUndefined();
    await store.setSyncGroups(["g:1"]);
    await settled();
    expect(store.pendingCount).toBe(0);
    expect(store.hostSyncStatus?.droppedWrites).toMatchObject([{ op: { id: rid("g:2"), fields: { title: "edited offline" } }, error: expect.stringContaining("access to it ended") }]);
    host.host.dispose();
  });
});

/** The text codec, logging the size of every update a tab's doc applies. */
const applied: number[] = [];
const LoggingText: CrdtCodec<SimpleTextDoc> = {
  ...SimpleTextCrdtCodec,
  applyUpdate(doc, update) {
    applied.push(update.byteLength);
    SimpleTextCrdtCodec.applyUpdate(doc, update);
  },
};

@model({ name: "Note", loadStrategy: "instant" })
class Note extends Model {
  @field() accessor title = "";
  @crdtField(LoggingText) accessor body!: CrdtFieldController<SimpleTextDoc>;
}
const noteSchema = buildSchemaDescriptor([Note]);

describe("CRDT fields on the host (RFC 0004 section 8.6)", () => {
  test("two tabs and a third client's edit in a server batch: the update bytes reach each doc once, never the whole document", async () => {
    const srv = new ScriptedServer(wasm, noteSchema);
    // A document of about 100 KB, folded into a checkpoint.
    const big = new SimpleTextDoc();
    for (let i = 0; i < 100; i++) big.append("seed", "x".repeat(1000), 1_000 + i, `seed-${i}`);
    const checkpoint = SimpleTextCrdtCodec.encodeState(big);
    expect(checkpoint.byteLength).toBeGreaterThan(100_000);
    srv.commit([
      { op: { op: "put", model: "Note", id: rid("n1"), fields: { title: "doc" }, syncGroups: [] } as MutationOp },
      { op: { op: "crdtCheckpoint", model: "Note", id: rid("n1"), field: "body", checkpoint, coveredSeq: 0 } as MutationOp },
    ]);
    const host = createInProcessHost({ schema: noteSchema, wasm, dbName: "crdt", transport: srv.transport(), opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 } });
    const tabs = [countingPort(host.connect()), countingPort(host.connect())];
    const refused: string[] = [];
    const stores = tabs.map((t) => new SyncedStore({ userId: "u", models: [Note], host: { connect: () => t.port, dbName: "crdt", upstream: true }, onReject: (r) => refused.push(r.error) }));
    const settle = async () => {
      for (let i = 0; i < 3; i++) {
        await host.settled();
        for (const s of stores) await s.settled();
      }
    };
    for (const s of stores) await s.connect();
    await settle();
    const ctrls = await Promise.all(stores.map(async (s) => (await s.load(Note, rid("n1")))!.body));
    const texts = () => ctrls.map((c) => c.doc.toString());
    // First open: the folded state, once per tab.
    expect(texts().map((t) => t.length)).toEqual([100_000, 100_000]);
    expect(applied.filter((n) => n >= 100_000)).toHaveLength(2);
    expect(ctrls.map((c) => c.appliedUpdates)).toEqual([1, 1]);

    // A third client types one character: the server batch carries its update.
    applied.length = 0;
    const sent = tabs.map((t) => t.seen.length);
    const update = new SimpleTextDoc().append("c3", "!", 5_000, "c3-1");
    srv.commit([{ op: { op: "crdtUpdate", model: "Note", id: rid("n1"), field: "body", update } as MutationOp }]);
    await settle();
    expect(texts().map((t) => t.endsWith("!"))).toEqual([true, true]);
    expect(applied).toEqual([update.byteLength, update.byteLength]);
    expect(ctrls.map((c) => c.appliedUpdates)).toEqual([2, 2]);
    // What reached each tab was the update, not the document.
    for (const [i, t] of tabs.entries()) {
      const bytes = t.seen.slice(sent[i]).reduce((a, m) => a + m.bytes, 0);
      expect(bytes).toBeLessThan(2_000);
    }

    // Tab A types into its doc: the controller does not apply the edit again when the host echoes
    // it, nor when the server confirms it under its own seq; tab B applies it once.
    applied.length = 0;
    ctrls[0]!.doc.append("a", "?", 6_000, "a-1");
    await settle();
    srv.process();
    await settle();
    expect(texts().map((t) => t.endsWith("!?"))).toEqual([true, true]);
    expect(ctrls.map((c) => c.appliedUpdates)).toEqual([2, 3]);
    expect(applied.every((n) => n < 1_000)).toBe(true);
    // The rows the deltas built equal the whole row a new tab gets.
    const fresh = countingPort(host.connect());
    const third = new SyncedStore({ userId: "u", models: [Note], host: { connect: () => fresh.port, dbName: "crdt", upstream: true } });
    stores.push(third);
    await third.connect();
    await settle();
    await third.load(Note, rid("n1"));
    const whole = third._peekCrdtState("Note", rid("n1"), "body");
    expect(whole?.updates.length).toBe(2);
    for (const s of stores.slice(0, 2)) expect(s._peekCrdtState("Note", rid("n1"), "body")).toEqual(whole);

    // Typing the host refuses: the app hears of it once, from `onReject`, and not as an error nobody caught.
    await stores[0]!.clearPersistence();
    ctrls[1]!.doc.append("b", ".", 7_000, "b-1");
    await settle();
    await Bun.sleep(0);
    expect(refused).toEqual([expect.stringContaining("cleared its saved data")]);
    for (const s of stores) s.dispose();
    host.host.dispose();
  });
});


describe("host sync loop: reopen, groups and retries (bugs found by the reopen action of host-live)", () => {
  const put = (id: string, group: string): { op: MutationOp } => ({ op: { op: "put", model: "Issue", id, fields: { title: id, status: "todo", prio: 1 }, syncGroups: [group] } as MutationOp });
  const open = (srv: ScriptedServer, opfs: ReturnType<typeof memoryOpfs>, extra: Record<string, unknown> = {}) =>
    createInProcessHost({ schema, wasm, dbName: "reopen", transport: srv.transport(), opfsOptions: { getOpfsRoot: async () => opfs, idleFlushMs: 0, fileWaitMs: 0 }, ...extra });
  const tab = (host: ReturnType<typeof open>, groups: SyncGroups, schemaVersion = 1, onReject?: (r: StoreReject) => void, userId = "u") => {
    const port = host.connect();
    return new SyncedStore({ userId, models: [Issue], host: { connect: () => port, dbName: "reopen", upstream: true }, syncGroups: groups, schemaVersion, onReject });
  };
  const settle = async (host: ReturnType<typeof open>, stores: SyncedStore[]) => {
    for (let i = 0; i < 3; i++) {
      await host.settled();
      for (const s of stores) await s.settled();
    }
  };
  const pending = (host: ReturnType<typeof open>) => (JSON.parse(host.host.opfsHost!.engine!.pendingMutations!()) as Array<{ op: { id: string; fields?: Record<string, unknown> } }>).map((p) => p.op);

  test("two database names never share one folder, whatever characters they have", async () => {
    const srv = new ScriptedServer(wasm, schema), opfs = memoryOpfs();
    for (const userId of ["李雷", "王芳"]) {
      const dbName = `app:${userId}`, h = open(srv, opfs, { dbName }), port = h.connect();
      const s = new SyncedStore({ userId, models: [Issue], host: { connect: () => port, dbName, upstream: true }, syncGroups: ["g:1"] });
      await s.connect();
      // Writes who owns the folder. With one folder for both, the next user is refused.
      await s.flushPersistence();
      s.dispose();
      h.host.dispose();
    }
  });

  test("an identical shrink waits for the first one to be saved; a save that fails is reported, keeps the tab online, and the next one makes up for it", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "A"), put(rid("y"), "B")]);
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    let fail = false;
    const root = memoryOpfs(async name => {
      if (!fail || name !== "manifest.json.bak") return;
      fail = false;
      started.resolve();
      await release.promise;
      throw Error("disk full");
    });
    const first = open(srv, root);
    const sync = first.host.sync;
    await sync.connect("tab", { clientId: "c", userId: "u", syncGroups: ["A", "B"], schemaVersion: 1 });
    await first.host.opfsHost!.flushL0();
    fail = true;
    const shrink = sync.setSyncGroups("tab", ["A"]);
    await started.promise;
    let done = false;
    const duplicate = sync.setSyncGroups("tab", ["A"]).then(() => { done = true; });
    await new Promise(resolve => setTimeout(resolve, 0));
    expect(done).toBeFalse();
    release.resolve();
    expect(await shrink).toBe(1);
    await duplicate;
    expect(sync.status(null).error).toBeNull();
    expect(sync.status(first.host.opfsHost!).storageError).toBe("disk full");
    srv.commit([put(rid("z"), "A")]);
    await first.settled();
    await first.host.opfsHost!.flushL0();
    expect(sync.status(first.host.opfsHost!).storageError).toBeUndefined();
    first.host.dispose();
    const reopened = open(srv, root);
    await reopened.host.withEngine(async h => {
      await h.init(JSON.stringify(schema), "reopen");
      expect(h.syncGroups).toEqual(["A"]);
      expect(["x", "y", "z"].filter((id) => h.engine!.get("Issue", rid(id)))).toEqual(["x", "z"]);
    });
    reopened.host.dispose();
  });

  test.each([false, true])("a shrink survives immediate termination (removed row: %s)", async removed => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "A"), ...(removed ? [put(rid("y"), "B")] : [])]);
    const root = memoryOpfs();
    const first = open(srv, root);
    await first.host.sync.connect("tab", { clientId: "c", userId: "u", syncGroups: ["A", "B"], schemaVersion: 1 });
    await first.host.opfsHost!.flushL0();
    await first.host.sync.setSyncGroups("tab", ["A"]);
    first.host.dispose();
    const second = open(srv, root);
    await second.host.withEngine(async h => {
      await h.init(JSON.stringify(schema), "reopen");
      expect(h.syncGroups).toEqual(["A"]);
      expect(h.engine!.get("Issue", rid("x"))).toBeDefined();
      expect(h.engine!.get("Issue", rid("y"))).toBeUndefined();
    });
    second.host.dispose();
  });

  test("after a reload, the first tab to connect does not purge the other tabs' groups (nor their pending writes), and reports one the server then refuses", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:2")]);
    const opfs = memoryOpfs();
    const h1 = open(srv, opfs);
    const a = tab(h1, ["g:1"]);
    const b = tab(h1, ["g:2"]);
    await a.connect();
    await b.connect();
    await settle(h1, [a, b]);
    const y = await b.load(Issue, rid("y"));
    y!.title = "edited offline";
    await y!.save();
    await settle(h1, [a, b]);
    expect(pending(h1).map((o) => o.id)).toEqual([rid("y")]);
    await h1.host.opfsHost!.flushL0();
    a.dispose();
    b.dispose();
    h1.host.dispose();

    const h2 = open(srv, opfs);
    const a2 = tab(h2, ["g:1"]);
    await a2.connect();
    await settle(h2, [a2]);
    expect(pending(h2).map((o) => o.id)).toEqual([rid("y")]);
    expect(h2.host.opfsHost!.engine!.get("Issue", rid("y"))).toBeDefined();
    // The tab that wrote it is gone, so the store lists the edit when the server refuses it.
    srv.process(() => "reject");
    await settle(h2, [a2]);
    expect(pending(h2)).toEqual([]);
    expect(a2.hostSyncStatus?.droppedWrites).toMatchObject([{ op: { id: rid("y"), fields: { title: "edited offline" } }, error: expect.stringContaining("denied") }]);
    a2.dispose();
    h2.host.dispose();
  });

  test("groups the user lost while the app was closed go on connect, whichever ones the app passes, with their unsent edits reported", async () => {
    for (const passed of [["g:1", "g:2"], ["g:1"]]) {
      const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1", "g:2"] });
      srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:2")]);
      const opfs = memoryOpfs();
      const h1 = open(srv, opfs);
      const a = tab(h1, ["g:1", "g:2"]);
      await a.connect();
      await settle(h1, [a]);
      a.disconnect();
      const y = (await a.load(Issue, rid("y")))!;
      y.title = "edited offline";
      await y.save();
      await a.flushPersistence();
      a.dispose();
      h1.host.dispose();

      srv.access!.delete("g:2");
      srv.access!.add("g:3");
      srv.commit([put(rid("z"), "g:3")]);
      const h2 = open(srv, opfs);
      const b = tab(h2, [...passed, "g:3"]);
      await b.connect();
      await settle(h2, [b]);
      expect(["x", "y", "z"].filter((id) => b.get(Issue, rid(id)) ?? h2.host.opfsHost!.engine!.get("Issue", rid(id)))).toEqual(["x", "z"]);
      expect(b.hostSyncStatus?.droppedWrites).toMatchObject([{ op: { id: rid("y"), fields: { title: "edited offline" } }, error: expect.stringContaining("access to it ended") }]);
      b.dispose();
      h2.host.dispose();
    }
  });

  test("an edit dropped while the storage is full is reported once the saved queue no longer lists it", async () => {
    for (const restart of [true, false]) {
      let full = false;
      const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1", "g:2"] });
      srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:2")]);
      const opfs = memoryOpfs(async () => { if (full) throw new DOMException("full", "QuotaExceededError"); });
      let h = open(srv, opfs), a = tab(h, ["g:1", "g:2"]);
      await a.connect();
      await settle(h, [a]);
      await a.flushPersistence();
      a.disconnect();
      // The edit of `x` stays: the file cannot just be removed.
      for (const id of ["x", "y"]) {
        const row = (await a.load(Issue, rid(id)))!;
        row.title = "edited offline";
        await row.save();
      }
      await settle(h, [a]);
      full = true;
      await a.setSyncGroups(["g:1"]);
      await settle(h, [a]);
      let reported = a.hostSyncStatus?.droppedWrites?.length ?? 0;
      full = false;
      if (restart) {
        a.dispose();
        h.host.dispose();
        h = open(srv, opfs);
        a = tab(h, ["g:1", "g:2"]);
      } else await a.flushPersistence();
      await a.connect();
      await settle(h, [a]);
      srv.process();
      await settle(h, [a]);
      reported += a.hostSyncStatus?.droppedWrites?.length ?? 0;
      // Either the server gets the edit or the app hears that it will not.
      expect([srv.field("Issue", rid("y"), "title") === "edited offline", reported]).toEqual(restart ? [true, 0] : [false, 1]);
      a.dispose();
      h.host.dispose();
    }
  });

  test("a refusal is reported when the tab that made the write is closed", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:1")]);
    const h = open(srv, memoryOpfs());
    const rejects: StoreReject[] = [];
    const a = tab(h, ["g:1"]), b = tab(h, ["g:1"], 1, (r) => rejects.push(r));
    await a.connect();
    await b.connect();
    for (const [store, id] of [[a, "x"], [b, "y"]] as const) {
      const row = (await store.load(Issue, rid(id)))!;
      row.title = "edited";
      await row.save();
    }
    a.dispose();
    await settle(h, [b]);
    srv.process(() => "reject");
    await settle(h, [b]);
    // The open tab hears of its own only once.
    expect(rejects.map((r) => r.op?.id)).toEqual([rid("y")]);
    expect(b.hostSyncStatus?.droppedWrites).toMatchObject([{ op: { id: rid("x"), fields: { title: "edited" } }, error: expect.stringContaining("denied") }]);
    b.dispose();
    h.host.dispose();
  });

  test("save() resolves when an update with nothing in it runs as the write's save to disk ends", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1")]);
    let release: (() => void) | null = null;
    let started = () => {};
    let gate: Promise<void> | null = null;
    const h = open(srv, memoryOpfs(async (name) => {
      if (name !== "pending.sbw1" || !gate) return;
      started();
      await gate;
    }));
    const store = tab(h, ["g:1"]);
    await store.connect();
    await settle(h, [store]);
    // As when a held row was written again with the same content (`SYNC_SEED=376624341`).
    const engine = h.host.opfsHost!.engine!;
    const hasUpdate = engine.liveHasUpdate!.bind(engine);
    let empty = false;
    engine.liveHasUpdate = (tab: number) => hasUpdate(tab) || (empty && !(empty = false));
    const row = (await store.load(Issue, rid("x")))!;
    const unsaved: number[] = [];
    // Which turn of the save the update falls in depends on the host's inner steps: try each.
    for (let turns = 0; turns < 20; turns++) {
      gate = new Promise((r) => (release = r));
      const writing = new Promise<void>((r) => (started = r));
      row.title = `t${turns}`;
      let saved = false;
      void row.save().then(() => (saved = true));
      await writing;
      await Bun.sleep(0);
      gate = null;
      release!();
      for (let i = 0; i < turns; i++) await Promise.resolve();
      empty = true;
      void h.host.withEngine(() => {});
      for (let i = 0; i < 5; i++) await Bun.sleep(0);
      if (!saved) unsaved.push(turns);
      srv.process();
      await settle(h, [store]);
    }
    expect(unsaved).toEqual([]);
    store.dispose();
    h.host.dispose();
  });

  test("object files no saved manifest names (a crash between an object and its manifest) are removed on open", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:1")]);
    const opfs = memoryOpfs();
    const h1 = open(srv, opfs);
    const a = tab(h1, ["g:1"]);
    await a.connect();
    await settle(h1, [a]);
    await h1.host.opfsHost!.flushL0();
    a.dispose();
    h1.host.dispose();
    const objects = () => (opfs as unknown as { keys(): string[] }).keys().filter((k) => k.startsWith("syncbase-reopen/objects/"));
    const named = objects();
    expect(named.length).toBeGreaterThan(0);
    // What a session that crashed leaves: a segment and an index file written, no manifest naming them.
    const orphans = ["syncbase-reopen/objects/crashed-seg-000009.sbseg", "syncbase-reopen/objects/crashed-idx-000009-g3.sbidx"];
    const dir = await (await opfs.getDirectoryHandle("syncbase-reopen")).getDirectoryHandle("objects");
    for (const o of orphans) {
      const w = await (await dir.getFileHandle(o.split("/").at(-1)!, { create: true })).createWritable!();
      await w.write(new Uint8Array([1, 2, 3]));
      await w.close();
    }
    expect(objects().sort()).toEqual([...named, ...orphans].sort());

    const h2 = open(srv, opfs);
    const a2 = tab(h2, ["g:1"]);
    await a2.connect();
    await settle(h2, [a2]);
    expect(await h2.host.opfsHost!.orphansSwept()).toBe(2);
    // The manifest's files stay (and what this session wrote since); the replica reads as before.
    for (const k of named) expect(objects()).toContain(k);
    for (const o of orphans) expect(objects()).not.toContain(o);
    expect(h2.host.opfsHost!.engine!.get("Issue", rid("y"))).toBeDefined();
    a2.dispose();
    h2.host.dispose();
  });

  test.each(["bootstrap", "connect"])("a revoke can purge while growth is blocked in %s", async phase => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put("a", "A"), put("b", "B")]);
    const transport = srv.transport();
    const h = open(srv, memoryOpfs(), { transport });
    const sync = h.host.sync;
    await sync.connect("tab", { clientId: "c", userId: "u", syncGroups: ["A"], schemaVersion: 1 });
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    if (phase === "bootstrap") {
      transport.fetchBootstrap = async groups => {
        started.resolve();
        await release.promise;
        return srv.bootstrap(groups);
      };
    } else {
      const connect = transport.connect.bind(transport);
      transport.connect = async p => {
        await connect(p);
        if (p.syncGroups.includes("B")) {
          started.resolve();
          await release.promise;
        }
      };
    }
    const growth = sync.setSyncGroups("tab", ["A", "B"]);
    await started.promise;
    sync.onRevoke(["A", "B"]);
    await sync.setSyncGroups("tab", []);
    const replica = h.host.opfsHost!;
    expect(replica.syncGroups).toEqual([]);
    expect(replica.engine!.get("Issue", "a")).toBeUndefined();
    release.resolve();
    await growth;
    await sync.idle();
    expect(replica.engine!.get("Issue", "b")).toBeUndefined();
    h.host.dispose();
  });

  test("overlapping A+B to A+C to C cannot claim coverage of C before bootstrap", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put("a", "A"), put("b", "B"), put("c", "C")]);
    const h = open(srv, memoryOpfs());
    const sync = h.host.sync;
    await sync.connect("tab", { clientId: "c", userId: "u", syncGroups: ["A", "B"], schemaVersion: 1 });
    const host = h.host.opfsHost!;
    expect(host.engine!.get("Issue", "c")).toBeUndefined();
    await Promise.all([sync.setSyncGroups("tab", ["A", "C"]), sync.setSyncGroups("tab", ["C"])]);
    await sync.idle();
    expect(host.syncGroups).toEqual(["C"]);
    expect(host.engine!.get("Issue", "c")).toBeDefined();
    expect(host.engine!.get("Issue", "a")).toBeUndefined();
    expect(host.engine!.get("Issue", "b")).toBeUndefined();
    h.host.dispose();
  });

  test("groups added while the server is down are bootstrapped when it is back", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:2")]);
    const h = open(srv, memoryOpfs(), { retryBaseDelayMs: 5 });
    const s = tab(h, ["g:1"]);
    await s.connect();
    await settle(h, [s]);
    expect(await s.load(Issue, rid("y"))).toBeUndefined();
    srv.down = true;
    for (const t of srv.transports) t.drop();
    await s.setSyncGroups(["g:1", "g:2"]).catch(() => {});
    await settle(h, [s]);
    srv.down = false;
    // The change of groups closed the connection, so only the host's own retry opens it again.
    const deadline = Date.now() + 3_000;
    while (h.host.connectionState !== "connected" && Date.now() < deadline) await Bun.sleep(1);
    await settle(h, [s]);
    expect((await s.load(Issue, rid("y")))?.title).toBe(rid("y"));
    s.dispose();
    h.host.dispose();
  });

  test("a tab's edit of a row it kept from its previous host shows until the new host sends the row", async () => {
    // RFC 0004 10.9: after a host change the tab keeps the rows it shows until the new host sends
    // them again. An edit made meanwhile settled (the new host acknowledged it) before the new
    // host had the row to send, so the tab dropped its patch and showed the kept row without it.
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1")]);
    const h1 = open(srv, memoryOpfs());
    const s1 = tab(h1, ["g:1"]);
    await s1.connect();
    await settle(h1, [s1]);
    const titles: string[] = [];
    const stop = autorun(() => {
      try {
        const t = s1.query(Issue).all().map((i) => i.title).join(",");
        if (titles.at(-1) !== t) titles.push(t);
      } catch {
        // pending
      }
    });
    await settle(h1, [s1]);
    expect(titles.at(-1)).toBe(rid("x"));
    titles.splice(0, titles.length - 1);
    // The host goes; a new one opens on an empty replica and its bootstrap is slow.
    h1.host.dispose();
    const h2 = open(srv, memoryOpfs());
    const t2 = [...srv.transports].at(-1)!;
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const fetchBootstrap = t2.fetchBootstrap.bind(t2);
    t2.fetchBootstrap = async (...args: Parameters<typeof fetchBootstrap>) => {
      await gate;
      return fetchBootstrap(...args);
    };
    s1._rebindHost(h2.connect());
    // (The host is not settled while its bootstrap waits: give it time instead.)
    const pause = () => new Promise((r) => setTimeout(r, 15));
    await pause();
    const x = s1.get(Issue, rid("x"))!;
    x.title = "edited";
    await x.save();
    expect(s1.pendingCount).toBe(1);
    await pause();
    expect(titles.at(-1)).toBe("edited");
    release();
    await settle(h2, [s1]);
    srv.process();
    await settle(h2, [s1]);
    expect(titles).toEqual([rid("x"), "edited"]);
    stop();
    s1.dispose();
    h2.host.dispose();
  });

  test("a catch-up that fails after a reconnect is retried", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1")]);
    const h = open(srv, memoryOpfs(), { retryBaseDelayMs: 15 });
    const s = tab(h, ["g:1"]);
    await s.connect();
    await settle(h, [s]);
    const [t] = [...srv.transports];
    t!.drop();
    srv.commit([put(rid("z"), "g:1")]);
    const fetchDelta = t!.fetchDelta.bind(t);
    let failures = 1;
    t!.fetchDelta = async (...args: Parameters<typeof fetchDelta>) => {
      if (failures-- > 0) throw new Error("fetch failed");
      return fetchDelta(...args);
    };
    t!.restore();
    await settle(h, [s]);
    expect(h.host.opfsHost!.engine!.get("Issue", rid("z"))).toBeUndefined();
    const deadline = Date.now() + 3_000;
    while (!h.host.opfsHost!.engine!.get("Issue", rid("z")) && Date.now() < deadline) await new Promise((r) => setTimeout(r, 10));
    expect(h.host.opfsHost!.engine!.get("Issue", rid("z"))).toBeDefined();
    s.dispose();
    h.host.dispose();
  });

  test.each([["one log", undefined], ["partitioned", ["p0", "p1"]]] as const)("a write whose row a rebootstrap brought in before its own event arrived leaves the pending queue and pending.sbw1 (%s)", async (_name, partitions) => {
    // The cluster failover order (packages/node cluster.test "onLeaseLost ..."): the write is
    // committed while the host is rebootstrapping, the snapshot already holds its row (and seq),
    // and the live event carrying its clientEventId arrives after, at or below the replica's head.
    const srv = new ScriptedServer(wasm, schema, [], partitions ? { partitions: [...partitions] } : {});
    srv.commit([put(rid("x"), "g:1")]);
    const opfs = memoryOpfs();
    const h1 = open(srv, opfs);
    const s1 = tab(h1, ["g:1"]);
    await s1.connect();
    await settle(h1, [s1]);
    const [t] = [...srv.transports];
    t!.holding = true;
    const x = await s1.load(Issue, rid("x"));
    x!.title = "committed during the rebootstrap";
    await x!.save();
    await settle(h1, [s1]);
    expect(srv.submissions.size).toBe(1);
    srv.process();
    await s1.performRebootstrap();
    await settle(h1, [s1]);
    if (partitions) expect(h1.host.opfsHost!.partitionSeqs).toEqual(Object.fromEntries(Object.entries(srv.partitionSeqs).filter(([, seq]) => seq > 0)));
    else expect(Number(h1.host.opfsHost!.engine!.headSeq())).toBe(srv.seq);
    t!.release();
    await settle(h1, [s1]);
    expect(pending(h1)).toEqual([]);
    expect(s1.pendingCount).toBe(0);
    expect((await s1.load(Issue, rid("x")))?.title).toBe("committed during the rebootstrap");
    await h1.host.opfsHost!.flushL0();
    s1.dispose();
    h1.host.dispose();

    // Reopened, the host neither keeps the write nor sends it again.
    const sent = srv.submissions.get([...srv.submissions.keys()][0]!);
    const h2 = open(srv, opfs);
    const s2 = tab(h2, ["g:1"]);
    await s2.connect();
    await settle(h2, [s2]);
    expect(pending(h2)).toEqual([]);
    expect(srv.submissions.get([...srv.submissions.keys()][0]!)).toBe(sent);
    expect(srv.inbox).toEqual([]);
    s2.dispose();
    h2.host.dispose();
  });

  test("edits of one row made offline across reloads reach the server in the order they were made", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1")]);
    const opfs = memoryOpfs();
    let host = open(srv, opfs);
    let store = tab(host, ["g:1"]);
    await store.connect();
    const edit = async (title: string) => {
      await settle(host, [store]);
      const x = (await store.load(Issue, rid("x")))!;
      x.title = title;
      await x.save();
      await settle(host, [store]);
    };
    for (const title of ["sent 1", "sent 2", "sent 3"]) {
      await edit(title);
      srv.process();
    }
    await host.host.opfsHost!.flushL0();
    srv.down = true;
    for (const transport of srv.transports) transport.drop();
    const offline = ["offline 1", "offline 2", "reload 1", "reload 2"];
    for (const title of offline) {
      if (title.startsWith("reload")) {
        store.dispose();
        host.host.dispose();
        host = open(srv, opfs);
        store = tab(host, ["g:1"]);
        await store.restoreLocal();
      }
      await edit(title);
    }
    srv.down = false;
    await store.connect();
    await settle(host, [store]);
    expect(srv.inbox.map((m) => (m.op as { fields?: { title?: string } }).fields?.title)).toEqual(offline);
    srv.process();
    expect(srv.field("Issue", rid("x"), "title")).toBe("reload 2");
    store.dispose();
    host.host.dispose();
  });

  test("unsent writes saved without a replica are migrated when the app's schema version moves on", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1")]);
    const opfs = memoryOpfs();
    const h1 = open(srv, opfs);
    const s1 = tab(h1, ["g:1"]);
    await s1.connect();
    await settle(h1, [s1]);
    const x = await s1.load(Issue, rid("x"));
    x!.title = "v1 title";
    await x!.save();
    await s1.create(Issue, { title: "refused in v2" }, { id: rid("y"), syncGroups: ["g:1"] }).save();
    await settle(h1, [s1]);
    expect((opfs as unknown as { keys(): string[] }).keys().some((k) => k.endsWith("manifest.json"))).toBe(false);
    s1.dispose();
    h1.host.dispose();

    const migrations = [{ fromVersion: 1, toVersion: 2, up: (row: never) => row, upOp: (op: MutationOp) => (op.op === "patch" ? ({ ...op, fields: { ...op.fields, title: `${String(op.fields.title)} (v2)` } } as MutationOp) : { ...op, id: "y" }) }];
    const h2 = open(srv, opfs, { schemaVersion: 2, migrations });
    const s2 = tab(h2, ["g:1"], 2);
    await s2.connect();
    await settle(h2, [s2]);
    expect(h2.host.opfsHost!.openedReplica).toEqual({ savedVersion: 1, outcome: "migrated" });
    expect(pending(h2).map((p) => p.fields?.title)).toEqual([{ t: "String", v: "v1 title (v2)" }]);
    expect(s2.hostSyncStatus?.droppedWrites).toMatchObject([{ op: { id: "y" }, error: expect.stringContaining("invalid row ID 'y'") }]);
    s2.dispose();
    h2.host.dispose();

    // A version that cannot read them reports them: an older one, and a newer one without a migration.
    let saved = 2;
    for (const version of [1, 3]) {
      const h3 = open(srv, opfs, { schemaVersion: version });
      const s3 = tab(h3, ["g:1"], version);
      await s3.connect();
      await settle(h3, [s3]);
      expect(pending(h3)).toEqual([]);
      expect(s3.hostSyncStatus?.droppedWrites).toMatchObject([{ op: { id: rid("x") }, error: expect.stringContaining(`version ${saved} of the app's schema`) }]);
      const again = (await s3.load(Issue, rid("x")))!;
      again.title = `v${version} title`;
      await again.save();
      saved = version;
      s3.dispose();
      h3.host.dispose();
    }
  });

  test("a clear leaves nothing saved, whatever load, save or edit it lands in; the next connect loads everything", async () => {
    for (const phase of ["bootstrap", "rebootstrap", "queue"] as const) for (const at of phase === "queue" ? [0] : [0, 8, 24, 40]) {
      const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
      const ids = Array.from({ length: 40 }, (_, i) => rid(`i${i}`));
      srv.commit(ids.map((id) => put(id, "g:1")));
      let gate: Promise<void> | null = null, writing = () => {};
      const opfs = memoryOpfs(async (name) => { if (gate && name === "pending.sbw1") { writing(); await gate; } });
      const start = () => { const h = open(srv, opfs, { bootstrapChunkRows: 4 }); return { h, a: tab(h, ["g:1"]) }; };
      const { h, a } = start();
      const rows = (host: typeof h) => ids.filter((id) => host.host.opfsHost!.engine!.get("Issue", id)).length;
      let work: Promise<unknown> | undefined;
      if (phase !== "bootstrap") {
        await a.connect();
        await settle(h, [a]);
      }
      const saving = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
      if (phase === "queue") {
        a.disconnect();
        writing = saving.resolve;
        gate = release.promise;
        void a.create(Issue, { title: "unsent" }, { id: rid("unsent"), syncGroups: ["g:1"] }).save();
        await saving.promise;
      } else {
        work = (phase === "bootstrap" ? a.connect() : a.performRebootstrap()).catch(() => {});
        const loaded = () => { const s = h.host.sync.status(h.host.opfsHost).syncing; return s?.phase === phase && s.rows >= at; };
        for (let i = 0; i < 1_000 && !loaded(); i++) await new Promise((r) => setImmediate(r));
      }
      const clear = a.clearPersistence();
      await Bun.sleep(0);
      gate = null;
      release.resolve();
      await clear;
      await work;
      await settle(h, [a]);
      // Only a connect that was waiting for its load goes on, with a new one.
      expect([phase, at, rows(h)]).toEqual([phase, at, h.host.opfsHost!.complete ? 40 : 0]);
      expect(pending(h)).toEqual([]);
      await h.host.opfsHost!.flushL0();
      a.dispose();
      h.host.dispose();
      const { h: h2, a: a2 } = start();
      await a2.connect();
      await settle(h2, [a2]);
      srv.process();
      expect([phase, at, rows(h2), srv.rowIds("Issue").length]).toEqual([phase, at, 40, 40]);
      a2.dispose();
      h2.host.dispose();
    }
  });

  test("after a clear nothing loads until a tab connects: not a reload that waited its turn, nor a new list", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1")]);
    const transport = srv.transport();
    const h = open(srv, memoryOpfs(), { transport });
    const a = tab(h, ["g:1"]);
    await a.connect();
    await settle(h, [a]);
    const real = transport.fetchBootstrap.bind(transport), started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    transport.fetchBootstrap = async (...args) => {
      started.resolve();
      await release.promise;
      return real(...args);
    };
    const reloads = [a.performRebootstrap(), a.performRebootstrap()].map((r) => r.then(() => "loaded", () => "refused"));
    await started.promise;
    const clear = a.clearPersistence();
    release.resolve();
    await clear;
    expect(await Promise.all(reloads)).toEqual(["refused", "refused"]);
    await expect(a.performRebootstrap()).rejects.toThrow("connect this tab again");
    await expect(h.host.sync.loadPartial([{ model: "Issue", indexName: "status", keyValue: "todo" }])).rejects.toThrow("connect before loading");
    expect(h.host.opfsHost!.engine!.get("Issue", rid("x"))).toBeUndefined();
    await a.connect();
    await settle(h, [a]);
    expect(h.host.opfsHost!.engine!.get("Issue", rid("x"))).toBeDefined();
    a.dispose();
    h.host.dispose();
  });

  test.each(["pending.sbw1", "manifest.json"])("a clear fails while the browser does not delete %s, and can be tried again", async (file) => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1")]);
    const opfs = memoryOpfs(), names = () => (opfs as unknown as { keys(): string[] }).keys();
    let locked = false;
    const root: typeof opfs = { ...opfs, getDirectoryHandle: async (...args) => {
      const dir = await opfs.getDirectoryHandle(...args);
      return { ...dir, removeEntry: async (name, options) => {
        if (locked && name === file) throw new DOMException("in use", "NoModificationAllowedError");
        if (!names().some((k) => k.includes(name))) throw new DOMException("none", "NotFoundError");
        return dir.removeEntry(name, options);
      } };
    } };
    const h = open(srv, root);
    const a = tab(h, ["g:1"]);
    await a.connect();
    await settle(h, [a]);
    a.disconnect();
    await a.create(Issue, { title: "unsent" }, { id: rid("unsent"), syncGroups: ["g:1"] }).save();
    await a.flushPersistence();
    const saved = () => names().some((k) => k.endsWith(file));
    expect(saved()).toBeTrue();
    locked = true;
    await expect(a.clearPersistence()).rejects.toThrow();
    expect(saved()).toBeTrue();
    locked = false;
    await a.clearPersistence();
    expect(saved()).toBeFalse();
    a.dispose();
    h.host.dispose();
  });

  test("a clear that was killed before it deleted anything gives the next user no row and no edit", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1", "g:2"] });
    srv.commit([put(rid("private"), "g:2")]);
    const opfs = memoryOpfs(), file = (name: string) => (opfs as unknown as { get(k: string): Uint8Array | undefined }).get(`syncbase-reopen/${name}`);
    const root: typeof opfs = { ...opfs, getDirectoryHandle: async (...args) => ({ ...await opfs.getDirectoryHandle(...args), removeEntry: () => new Promise(() => {}) }) };
    const h = open(srv, root), alice = tab(h, "all");
    await alice.connect();
    alice.disconnect();
    await alice.create(Issue, { title: "unsent" }, { id: rid("unsent"), syncGroups: ["g:1"] }).save();
    await alice.flushPersistence();
    alice.clearPersistence().catch(() => {});
    while (!new TextDecoder().decode(file("owner.json")).includes('"userId":null')) await Bun.sleep(1);
    expect([file("pending.sbw1"), file("manifest.json")]).toEqual([expect.any(Uint8Array), expect.any(Uint8Array)]);

    srv.access = new Set(["g:1"]);
    const next = open(srv, opfs), bob = tab(next, "all", 1, undefined, "v");
    expect(await bob.restoreLocal()).toBeFalse();
    expect(next.host.opfsHost!.engine!.get("Issue", rid("private"))).toBeUndefined();
    await bob.connect();
    await settle(next, [bob]);
    await bob.preload(bob.query(Issue));
    expect([bob.query(Issue).all(), pending(next), srv.inbox, bob.hostSyncStatus?.droppedWrites ?? []]).toEqual([[], [], [], []]);
    for (const s of [alice, bob]) s.dispose();
    for (const host of [h, next]) host.host.dispose();
  });

  /** `opfs`, of which `fails` makes the browser refuse files and folders. */
  const failing = (opfs: ReturnType<typeof memoryOpfs>, fails: (name: string) => boolean): typeof opfs => {
    const check = (name: string) => {
      if (fails(name)) throw new DOMException("in use", "NoModificationAllowedError");
    };
    return { ...opfs, getDirectoryHandle: async (...args) => {
      check(args[0]);
      const dir = await opfs.getDirectoryHandle(...args);
      return { ...dir, getFileHandle: async (name, options) => (check(name), dir.getFileHandle(name, options)), removeEntry: async (name, options) => (check(name), dir.removeEntry(name, options)) };
    } };
  };

  test.each(["owner.json", "pending.sbw1", "syncbase-reopen", "a damaged owner.json"])("while the browser cannot read %s nothing opens and nothing is lost: connect() tries again, and a clear deletes it", async (what) => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1")]);
    const opfs = memoryOpfs(), disk = opfs as unknown as { keys(): string[]; get(k: string): Uint8Array };
    const files = () => Object.fromEntries(disk.keys().map((k) => [k, disk.get(k)]));
    const owners = async (text: string) => {
      const dir = await opfs.getDirectoryHandle("syncbase-reopen");
      for (const name of ["owner.json", "owner.json.bak"]) {
        const file = await (await dir.getFileHandle(name)).createWritable!();
        await file.write(new TextEncoder().encode(text));
        await file.close();
      }
    };
    const damaged = what === "a damaged owner.json";
    let locked = false, owner = "";
    const lock = async (on: boolean) => {
      if (!damaged) return void (locked = on);
      if (on) owner = new TextDecoder().decode(disk.get("syncbase-reopen/owner.json"));
      await owners(on ? owner.slice(0, 9) : owner);
    };
    const root = failing(opfs, (name) => locked && name.startsWith(what));
    const start = () => {
      const h = open(srv, root), a = tab(h, ["g:1"]);
      return { h, a, close: () => { a.dispose(); h.host.dispose(); } };
    };
    const edit = async (a: SyncedStore, title: string) => {
      const row = (await a.load(Issue, rid("x")))!;
      row.title = title;
      await row.save();
    };
    const first = start();
    await first.a.connect();
    first.a.disconnect();
    await edit(first.a, "older");
    await first.a.flushPersistence();
    first.close();

    await lock(true);
    const saved = files();
    const second = start();
    const unreadable = { code: "unreadable" };
    await expect(second.a.connect()).rejects.toMatchObject(unreadable);
    await expect(second.a.restoreLocal()).rejects.toMatchObject(unreadable);
    // It waits, and goes out after what the file holds.
    const newer = edit(second.a, "newer");
    await Bun.sleep(2);
    expect([files(), srv.inbox.length, second.a.hostSyncStatus?.error]).toEqual([saved, 0, expect.stringContaining("cannot read the saved data")]);
    await lock(false);
    await second.a.connect();
    await newer;
    await settle(second.h, [second.a]);
    expect([srv.inbox.map((m) => (m.op as { fields?: Record<string, unknown> }).fields?.title), second.a.hostSyncStatus?.error]).toEqual([["older", "newer"], null]);
    srv.process();
    await settle(second.h, [second.a]);
    await second.a.flushPersistence();
    second.close();

    await lock(true);
    const third = start();
    await expect(third.a.connect()).rejects.toMatchObject(unreadable);
    if (!damaged) {
      await expect(third.a.clearPersistence()).rejects.toThrow("in use");
      expect(disk.keys().some((k) => k.endsWith("manifest.json"))).toBeTrue();
      await lock(false);
    }
    await third.a.clearPersistence();
    expect(disk.keys().filter((k) => !k.includes("owner.json"))).toEqual([]);
    await third.a.connect();
    await settle(third.h, [third.a]);
    expect((await third.a.load(Issue, rid("x")))!.title).toBe("newer");
    third.close();
  });

  test("a file that is in use for a moment only delays the open; a tab that found a new host waits longer", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1")]);
    let locked = true;
    const root = failing(memoryOpfs(), (name) => locked && name.startsWith("owner.json"));
    const start = (fileWaitMs: number) => open(srv, root, { opfsOptions: { getOpfsRoot: async () => root, idleFlushMs: 0, fileWaitMs } });
    const h = start(500), a = tab(h, ["g:1"]);
    const connected = a.connect();
    await Bun.sleep(1);
    locked = false;
    await connected;
    await a.flushPersistence();
    h.host.dispose();
    locked = true;
    const next = start(0);
    a._rebindHost(next.connect());
    await Bun.sleep(1);
    expect(next.host.opfsHost!.isReady).toBeFalse();
    locked = false;
    await a.create(Issue, { title: "after" }, { id: rid("after"), syncGroups: ["g:1"] }).save();
    await settle(next, [a]);
    expect([a.hostSyncStatus?.connection, srv.inbox.map((m) => m.op.id)]).toEqual(["connected", [rid("after")]]);
    a.dispose();
    next.host.dispose();
  });

  test.each(["SecurityError", "UnknownError"])("a private window without storage (%s) syncs and saves nothing", async (name) => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1")]);
    const h = open(srv, memoryOpfs(), { opfsOptions: { getOpfsRoot: async () => { throw new DOMException("no", name); } } }), a = tab(h, ["g:1"]);
    await a.connect();
    expect([(await a.load(Issue, rid("x")))?.id, a.persistenceBackend]).toEqual([rid("x"), "host:memory"]);
    a.dispose();
    h.host.dispose();
  });

  test.each<[string, SyncGroups]>([["named", ["g:1", "g:2"]], ["all", "all"]])("a group the server gives later: setSyncGroups asks for it again, and its rows come (%s)", async (_how, groups) => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:2")]);
    const h = open(srv, memoryOpfs());
    const a = tab(h, groups);
    await a.connect();
    await settle(h, [a]);
    expect(h.host.opfsHost!.syncGroups).toEqual(["g:1"]);
    srv.access!.add("g:2");
    await a.setSyncGroups(groups);
    await settle(h, [a]);
    expect(h.host.opfsHost!.syncGroups).toEqual(["g:1", "g:2"]);
    expect(h.host.opfsHost!.engine!.get("Issue", rid("y"))).toBeDefined();
    a.dispose();
    h.host.dispose();
  });

  test("a tab that asks for a group the user lacks leaves the open connection alone", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    const transport = srv.transport();
    const h = open(srv, memoryOpfs(), { transport });
    const tabs = [tab(h, ["g:1", "g:2"]), tab(h, ["g:1", "g:2"])];
    for (const t of tabs) {
      await t.connect();
      await settle(h, tabs);
      expect(transport.calls.connect).toBe(1);
    }
    for (const t of tabs) t.dispose();
    h.host.dispose();
  });

  test("a client that asks for all groups gets the rows of one that appears while it is offline, closed, or misses a message", async () => {
    /** A user who may read every group, those no row had until now too. */
    class OpenServer extends ScriptedServer {
      override given(groups: SyncGroups) { return groups === "all" ? [...this.seen] : [...groups]; }
      readonly seen = new Set<string>();
      add(id: string, group: string) {
        this.seen.add(group);
        for (const t of this.transports) t.groups = [...this.seen];
        this.commit([put(rid(id), group)]);
      }
    }
    const srv = new OpenServer(wasm, schema, [], { access: [] });
    const opfs = memoryOpfs();
    srv.add("a", "g:a");
    const start = async () => {
      const transport = srv.transport();
      const h = open(srv, opfs, { transport });
      const a = tab(h, "all");
      await a.connect();
      await settle(h, [a]);
      return { transport, h, a };
    };
    const held = (h: ReturnType<typeof open>) => ["a", "b", "c", "d", "e"].filter((id) => h.host.opfsHost!.engine!.get("Issue", rid(id)));
    const one = await start();
    one.transport.drop();
    srv.add("b", "g:b");
    one.transport.restore();
    for (let i = 0; i < 200 && !one.transport.connected; i++) await Bun.sleep(1);
    await settle(one.h, [one.a]);
    expect(held(one.h)).toEqual(["a", "b"]);
    one.transport.dropNext = 1;
    srv.add("c", "g:c");
    srv.add("d", "g:a");
    await settle(one.h, [one.a]);
    expect(held(one.h)).toEqual(["a", "b", "c", "d"]);
    await one.a.flushPersistence();
    one.a.dispose();
    one.h.host.dispose();
    srv.add("e", "g:e");
    const two = await start();
    expect(held(two.h)).toEqual(["a", "b", "c", "d", "e"]);
    two.a.dispose();
    two.h.host.dispose();
  });

  test("a reload ends though rows keep leaving the user's groups, and shows no commit in part", async () => {
    @model({ name: "Card", loadStrategy: "partial" })
    class Card extends Model { @field({ indexed: true }) accessor list = ""; }
    const cards = buildSchemaDescriptor([Issue, Card]);
    const card = (id: string, group: string) => ({ op: { op: "put", model: "Card", id: rid(id), fields: { list: "l" }, syncGroups: [group] } as MutationOp });
    const srv = new ScriptedServer(wasm, cards, [], { access: ["g:1"] });
    srv.commit([card("stays", "g:1"), card("leaves", "g:1")]);
    const transport = srv.transport();
    const h = open(srv, memoryOpfs(), { schema: cards, transport });
    const a = new SyncedStore({ userId: "u", models: [Issue, Card], host: { connect: () => h.connect(), dbName: "reopen", upstream: true }, syncGroups: ["g:1"] });
    await a.connect();
    await h.host.sync.loadPartial([{ model: "Card", indexName: "list", keyValue: "l" }]);
    const real = transport.fetchPartial.bind(transport);
    let asked = 0;
    transport.fetchPartial = async (...args) => {
      // One row leaves before each answer, and one of the list right after it was read.
      if (asked === 0) srv.commit([put(rid("both"), "g:1"), card("both", "g:1")]);
      if (asked++ < 5) srv.commit([put(rid(`x${asked}`), "g:1")]), srv.commit([put(rid(`x${asked}`), "g:2")]);
      const answer = await real(...args);
      if (asked === 1) srv.commit([card("leaves", "g:2")]);
      return answer;
    };
    const shown = new Set<string>();
    const stop = autorun(() => {
      try {
        shown.add([a.query(Issue).all(), a.query(Card).where("list", "l").all()].map((rows) => rows.some((r) => r.id === rid("both"))).join());
      } catch {
        // pending
      }
    });
    await a.performRebootstrap();
    await settle(h, [a]);
    stop();
    expect(asked).toBe(1);
    expect([...shown]).toEqual(["false,false", "true,true"]);
    expect(["stays", "leaves"].map((id) => Boolean(h.host.opfsHost!.engine!.get("Card", rid(id))))).toEqual([true, false]);
    a.dispose();
    h.host.dispose();
  });

  test("a write another tab makes around a clear is refused, not sent for the next user; it writes again once it connects", async () => {
    // Before the clear reaches the host, before the tab hears of it, and long after.
    for (const steps of [0, 4, 100]) {
      const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
      const h = open(srv, memoryOpfs());
      const a = tab(h, ["g:1"]), b = tab(h, ["g:1"]);
      await a.connect();
      await b.connect();
      await settle(h, [a, b]);
      const clear = a.clearPersistence();
      for (let i = 0; i < steps; i++) await Promise.resolve();
      const write = b.create(Issue, { title: "of the first user" }, { id: rid("x"), syncGroups: ["g:1"] }).save().then(() => "saved", String);
      await clear;
      await settle(h, [a, b]);
      expect([steps, pending(h), steps ? await write : "reported"]).toEqual([steps, [], steps ? expect.stringContaining("cleared its saved data") : "reported"]);
      // The refused row leaves no trace, though no view watched it go.
      expect([steps, b.get(Issue, rid("x"))]).toEqual([steps, undefined]);
      srv.inbox.length = 0;
      await a.connect();
      await settle(h, [a, b]);
      expect([steps, srv.inbox.length]).toEqual([steps, 0]);
      await b.connect();
      void b.create(Issue, { title: "of the second" }, { id: rid("y"), syncGroups: ["g:1"] }).save();
      await settle(h, [a, b]);
      expect([steps, srv.inbox.length]).toEqual([steps, 1]);
      a.dispose();
      b.dispose();
      h.host.dispose();
    }
  });

  test("the saved data is one user's: a store of another is refused, online, offline and after a restart, until a clear", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:alice", "g:team"] });
    srv.commit([put(rid("private"), "g:alice")]);
    const opfs = memoryOpfs();
    const h = open(srv, opfs);
    const user = (host: ReturnType<typeof open>, userId: string) => tab(host, "all", 1, undefined, userId);
    const alice = user(h, "alice");
    await alice.connect();
    alice.disconnect();
    void alice.create(Issue, { title: "unsent" }, { id: rid("unsent"), syncGroups: ["g:team"] }).save();
    await settle(h, [alice]);
    const refused = { name: "Error", code: "other-user", message: expect.stringContaining("clearPersistence()") };
    const titles = (s: SyncedStore) => { try { return s.query(Issue).all().map((i) => i.title).sort(); } catch { return "pending"; } };
    const check = async (host: ReturnType<typeof open>, bob: SyncedStore) => {
      const stop = autorun(() => void titles(bob));
      expect(await bob.restoreLocal().catch((e) => e)).toMatchObject(refused);
      expect(await bob.connect().catch((e) => e)).toMatchObject(refused);
      expect(await bob.remoteQuery({ model: "Issue" }).catch((e) => e)).toMatchObject(refused);
      expect(await bob.create(Issue, { title: "by bob" }, { id: rid("b"), syncGroups: ["g:team"] }).save().catch(String)).toContain("clearPersistence()");
      await settle(host, [bob]);
      expect([titles(bob), bob.get(Issue, rid("private")), bob.pendingCount, bob.headSeq]).toEqual([[], undefined, 0, 0]);
      expect(bob.queryStatus(bob.query(Issue))).toBe("pending");
      stop();
    };
    // Beside a tab of alice, then alone after a restart, without a server and with one.
    const beside = user(h, "bob");
    await check(h, beside);
    await alice.flushPersistence();
    for (const s of [alice, beside]) s.dispose();
    h.host.dispose();
    srv.down = true;
    const next = open(srv, opfs);
    const bob = user(next, "bob");
    await check(next, bob);
    srv.down = false;
    await check(next, bob);
    expect(srv.inbox).toEqual([]);
    // Her own store still opens.
    const back = user(next, "alice");
    expect(await back.restoreLocal()).toBeTrue();
    await back.preload(back.query(Issue));
    expect(titles(back)).toEqual([rid("private"), "unsent"].sort());
    // The clear reports the unsent edit to her alone.
    const reported = () => [back, bob].map((s) => s.hostSyncStatus?.droppedWrites?.map(({ op }) => op.id) ?? []);
    await bob.clearPersistence();
    await settle(next, [bob, back]);
    expect(reported()).toEqual([[rid("unsent")], []]);
    srv.access = new Set(["g:bob", "g:team"]);
    srv.commit([put(rid("own"), "g:bob")]);
    await bob.connect();
    await settle(next, [bob, back]);
    expect(reported()[1]).toEqual([]);
    await bob.preload(bob.query(Issue));
    expect([titles(bob), titles(back)]).toEqual([[rid("own")], []]);
    expect(await back.connect().catch((e) => e)).toMatchObject(refused);
    expect(await back.create(Issue, { title: "late" }, { id: rid("late"), syncGroups: ["g:team"] }).save().catch(String)).toContain("clearPersistence()");
    await settle(next, [bob, back]);
    expect([srv.inbox, titles(back)]).toEqual([[], []]);
    for (const s of [bob, back]) s.dispose();
    next.host.dispose();
  });

  test("connect() in the tick of a clear counts, and one from before it fails", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1")]);
    const h = open(srv, memoryOpfs());
    // On a host that is not open yet, then on one that is, with a tab online.
    for (const user of ["u", "w"]) {
      const [a, b] = [tab(h, ["g:1"], 1, undefined, user), tab(h, ["g:1"], 1, undefined, "v")];
      const before = b.connect().catch((e) => e);
      await Promise.all([a.clearPersistence(), a.connect()]);
      expect(await before).toMatchObject({ code: expect.stringMatching(/cleared|other-user/) });
      await settle(h, [a, b]);
      await a.preload(a.query(Issue));
      expect([h.host.opfsHost!.userId, a.connectionState, a.query(Issue).all().length]).toEqual([user, "connected", 1]);
      for (const s of [a, b]) s.dispose();
      await h.settled();
    }
    h.host.dispose();
  });

  test("a tab the last user left open shows no row any more once the next user has the data", async () => {
    @model({ name: "Card", loadStrategy: "partial" })
    class Card extends Model { @field({ indexed: true }) accessor list = ""; }
    const cards = buildSchemaDescriptor([Card]);
    const srv = new ScriptedServer(wasm, cards, [], { access: ["g:1"] });
    srv.commit([{ op: { op: "put", model: "Card", id: rid("c"), fields: { list: "l" }, syncGroups: ["g:1"] } }]);
    const opfs = memoryOpfs();
    const h = open(srv, opfs, { schema: cards });
    let frozen = false;
    const store = (userId: string, port: SharedPortLike) => new SyncedStore({ userId, models: [Card], syncGroups: ["g:1"], host: { connect: () => port, dbName: "reopen", upstream: true } });
    const port = h.connect();
    const left = store("u", h.connect()), next = store("v", h.connect());
    const away = store("u", { ...port, postMessage: (m, t) => port.postMessage(m, t), addEventListener: (type, l) => port.addEventListener(type, (ev) => frozen || l(ev)) });
    const shown: Array<number | string> = [];
    const stops = [left, away].map((s, i) => autorun(() => {
      try { s.query(Card).where("list", "l").all(); } catch { /* pending */ }
      try { shown[i] = s.query(Card).where("list", "l").count(); } catch { shown[i] = "pending"; }
    }));
    await left.connect();
    await settle(h, [left, away]);
    expect(shown).toEqual([1, 1]);
    // The browser froze one of them before the clear: it finds a new host later.
    frozen = true;
    await Promise.all([next.clearPersistence(), next.connect()]);
    await settle(h, [left, next]);
    expect([shown[0], left.get(Card, rid("c"))]).toEqual([0, undefined]);
    await next.preload(next.query(Card).where("list", "l"));
    expect(next.get(Card, rid("c"))).toBeDefined();
    await settle(h, [left, next]);
    expect([shown[0], left.get(Card, rid("c"))]).toEqual([0, undefined]);
    await next.flushPersistence();
    for (const s of [left, next]) s.dispose();
    h.host.dispose();
    const later = open(srv, opfs, { schema: cards });
    away._rebindHost(later.connect());
    await settle(later, [away]);
    expect([later.host.opfsHost!.userId, shown[1], away.get(Card, rid("c"))]).toEqual(["v", 0, undefined]);
    for (const stop of stops) stop();
    away.dispose();
    later.host.dispose();
  });

  test.each(["alice", "bob"])("a tab of alice that did not connect since the clear neither reads nor changes the data of the next user (%s)", async (user) => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1"), put(rid("secret"), "g:2")]);
    const transport = srv.transport(), h = open(srv, memoryOpfs(), { transport });
    const stale = tab(h, ["g:1"], 1, undefined, "alice"), next = tab(h, ["g:2"], 1, undefined, user);
    await stale.connect();
    await stale.load(Issue, rid("x"));
    await settle(h, [stale]);
    transport.holdQueries = true;
    // The server answers it for whoever is connected by then, as a retry with a new token does.
    const asked = stale.remoteQuery({ model: "Issue" }).catch((err) => err);
    while (transport.calls.query === 0) await Bun.sleep(0);
    srv.access = new Set(["g:1", "g:2"]);
    next.clearPersistence();
    await next.connect();
    next.createOverlay("draft");
    await next.applyLocalToOverlay("draft", { op: "patch", model: "Issue", id: rid("secret"), fields: { title: "draft" } });
    transport.releaseQueries();
    const refused = { code: user === "alice" ? "cleared" : "other-user" };
    expect(await asked).toMatchObject(refused);

    stale.createOverlay("draft");
    stale.discardOverlay("draft");
    await expect(stale.setSyncGroups(["g:1"])).rejects.toMatchObject(refused);
    await expect(stale.evictRows([{ model: "Issue", id: rid("secret") }])).rejects.toMatchObject(refused);
    next.setSyncGroups(["g:1", "g:2"]);
    await settle(h, [stale, next]);
    const { engine, syncGroups } = h.host.opfsHost!;
    expect([h.host.opfsHost!.draftWrites().length, syncGroups, engine!.get("Issue", rid("secret")) !== undefined]).toEqual([1, ["g:1", "g:2"], true]);
    // The next user may read this row too, but it is not in the tab that shows the last one.
    expect([stale.get(Issue, rid("x")), engine!.get("Issue", rid("x")) !== undefined]).toEqual([undefined, true]);
    for (const s of [stale, next]) s.dispose();
    h.host.dispose();
  });

  test("two tabs clear at once, and each connects after its own clear", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    const h = open(srv, memoryOpfs()), a = tab(h, ["g:1"]), b = tab(h, ["g:1"]);
    for (const s of [a, b]) await s.connect();
    const cleared = [a.clearPersistence(), b.clearPersistence()];
    for (const c of cleared) await c;
    for (const s of [a, b]) await s.connect();
    for (const s of [a, b]) s.dispose();
    h.host.dispose();
  });

  test("a connect that waits for its load does not go on after another tab's clear, as the user it was for", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1")]);
    const transport = srv.transport();
    const h = open(srv, memoryOpfs(), { transport });
    const [first, second] = [tab(h, ["g:1"]), tab(h, ["g:1"], 1, undefined, "v")];
    const asked = Promise.withResolvers<void>();
    const users: Array<string | undefined> = [];
    const real = transport.fetchBootstrap.bind(transport);
    transport.fetchBootstrap = async (...args) => {
      if (users.push((transport as SyncTransport).userId) === 1) {
        asked.resolve();
        await new Promise(() => {});
      }
      return real(...args);
    };
    const waiting = first.connect().catch((e) => e);
    await asked.promise;
    await second.clearPersistence();
    expect(await waiting).toMatchObject({ code: "cleared" });
    await settle(h, [first, second]);
    expect(users).toEqual(["u"]);
    await second.connect();
    expect([users, h.host.opfsHost!.userId]).toEqual([["u", "v"], "v"]);
    for (const s of [first, second]) s.dispose();
    h.host.dispose();
  });

  test("a clear also ends the drafts, and what a tab that never connected or found a new host writes", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    const opfs = memoryOpfs();
    const h = open(srv, opfs);
    const a = tab(h, ["g:1"]), offline = tab(h, ["g:1"]), other = tab(h, ["g:1"]);
    const stores = [a, offline, other];
    await a.connect();
    await other.connect();
    await offline.restoreLocal();
    a.disconnect();
    other.disconnect();
    await settle(h, stores);
    const issue = (id: string) => ({ op: "put", model: "Issue", id: rid(id), fields: { title: id }, syncGroups: ["g:1"] }) as MutationOp;
    void a.create(Issue, { title: "unsent" }, { id: rid("unsent"), syncGroups: ["g:1"] }).save().catch(() => {});
    a.createOverlay("draft", { fromOptimistic: true });
    await a.applyLocalToOverlay("draft", issue("drafted"));
    await a.clearPersistence();
    await settle(h, stores);
    const write = (s: SyncedStore, id: string) => s.create(Issue, { title: id }, { id: rid(id), syncGroups: ["g:1"] }).save().then(() => "saved", String);
    expect(await write(offline, "never-connected")).toContain("cleared its saved data");
    a.dispose();
    offline.dispose();
    h.host.dispose();
    const next = open(srv, opfs);
    other._rebindHost(next.connect());
    await settle(next, [other]);
    expect(await write(other, "new-host")).toContain("cleared its saved data");
    // The next user, who names a draft the same.
    const b = tab(next, ["g:1"]);
    await b.connect();
    b.createOverlay("draft");
    await b.applyLocalToOverlay("draft", issue("own"));
    await b.promoteOverlay("draft");
    await settle(next, [other, b]);
    expect(srv.inbox.map((m) => m.op.id)).toEqual([rid("own")]);
    other.dispose();
    b.dispose();
    next.host.dispose();
  });

  test("a new host without a clear sends the tab's unsent writes, also when nothing of them is saved", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    const h = open(srv, memoryOpfs());
    const a = tab(h, ["g:1"]);
    await a.connect();
    await settle(h, [a]);
    srv.down = true;
    for (const t of srv.transports) t.drop();
    h.host.dispose();
    const write = a.create(Issue, { title: "unsent" }, { id: rid("unsent"), syncGroups: ["g:1"] }).save();
    srv.down = false;
    const next = open(srv, memoryOpfs());
    a._rebindHost(next.connect());
    await write;
    await settle(next, [a]);
    expect(srv.inbox.map((m) => m.op.id)).toEqual([rid("unsent")]);
    a.dispose();
    next.host.dispose();
  });

  test.each([["a user", ["g:1", "g:2"]], ["an admin", undefined]])("a tab that names a group leaves one that asks for all groups whole (%s)", async (_who, access) => {
    const srv = new ScriptedServer(wasm, schema, [], { access });
    srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:2")]);
    const h = open(srv, memoryOpfs());
    const all = tab(h, "all"), one = tab(h, ["g:1"]);
    await all.connect();
    await settle(h, [all]);
    all.disconnect();
    await settle(h, [all]);
    const y = (await all.load(Issue, rid("y")))!;
    y.title = "edited";
    void y.save();
    await one.connect();
    await settle(h, [all, one]);
    await all.connect();
    await settle(h, [all, one]);
    srv.process();
    srv.commit([put(rid("z"), "g:2")]);
    await settle(h, [all, one]);
    expect(["x", "y", "z"].filter((id) => h.host.opfsHost!.engine!.get("Issue", rid(id)))).toEqual(["x", "y", "z"]);
    expect(srv.field("Issue", rid("y"), "title")).toBe("edited");
    expect(all.hostSyncStatus?.droppedWrites ?? []).toEqual([]);
    all.dispose();
    one.dispose();
    h.host.dispose();
  });

  test("a new host on saved data older than the screen: a list keeps the rows of a group that data lacks until they are loaded", async () => {
    @model({ name: "Note", loadStrategy: "partial" })
    class Note extends Model {
      @field({ indexed: true }) accessor issueId = "";
      @field() accessor text = "";
    }
    const srv = new ScriptedServer(wasm, buildSchemaDescriptor([Issue, Note]), [], { access: ["g:1", "g:2"] });
    const note = (id: string, group: string) => ({ op: { op: "put", model: "Note", id: rid(id), fields: { issueId: rid(group), text: id }, syncGroups: [group] } as MutationOp });
    srv.commit([put(rid("x"), "g:1"), note("one", "g:1"), note("two", "g:2")]);
    const opfs = memoryOpfs(), first = killable(opfs);
    const h1 = open(srv, first.root, { schema: srv.schema });
    const a = new SyncedStore({ userId: "u", models: [Issue, Note], host: { connect: () => h1.connect(), dbName: "reopen", upstream: true }, syncGroups: ["g:1"] });
    await a.connect();
    await settle(h1, [a]);
    await h1.host.opfsHost!.flushL0();
    first.kill();
    // From here on nothing is saved: the next host finds the data of a tab that had one group.
    await a.setSyncGroups(["g:1", "g:2"]);
    const shown: string[][] = [];
    const stop = autorun(() => {
      try {
        shown.push(a.query(Note).where("issueId", rid("g:2")).orderBy("id").limit(5).page({ suspend: true }).items.map((n) => n.text));
      } catch {
        // pending
      }
    });
    await settle(h1, [a]);
    const one = (await a.load(Note, rid("one")))!;
    expect(shown).toEqual([["two"]]);
    srv.down = true;
    for (const t of srv.transports) t.drop();
    one.text = "edited";
    void one.save();
    h1.host.dispose();
    // The edited row is not in the saved data, so the new host asks for it before the hello, and finds the log trimmed.
    srv.down = false;
    srv.commit([put(rid("y"), "g:1")]);
    srv.trimmedBelow = srv.seq;
    const h2 = open(srv, opfs, { schema: srv.schema });
    a._rebindHost(h2.connect());
    await settle(h2, [a]);
    expect(h2.host.opfsHost!.syncGroups).toEqual(["g:1", "g:2"]);
    expect(shown.filter((rows) => rows.join() !== "two")).toEqual([]);
    stop();
    a.dispose();
    h2.host.dispose();
  });

  test("a group the user gets between a hello and the reload after it: its later rows come", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1"] });
    srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:2")]);
    const transport = srv.transport();
    const h = open(srv, memoryOpfs(), { transport });
    const a = tab(h, "all");
    await a.connect();
    await settle(h, [a]);
    const real = transport.fetchBootstrap.bind(transport);
    transport.fetchBootstrap = async (...args) => { srv.access!.add("g:2"); return real(...args); };
    await a.performRebootstrap();
    srv.commit([put(rid("missed"), "g:2"), put(rid("seen"), "g:1")]);
    await settle(h, [a]);
    transport.drop();
    transport.restore();
    for (let i = 0; i < 200 && !transport.connected; i++) await Bun.sleep(1);
    await settle(h, [a]);
    expect(["x", "y", "missed", "seen"].filter((id) => h.host.opfsHost!.engine!.get("Issue", rid(id)))).toEqual(["x", "y", "missed", "seen"]);
    a.dispose();
    h.host.dispose();
  });

  test("a reload keeps the rows of a group that is new since the hello, for an admin whose connection carries its events", async () => {
    const srv = new ScriptedServer(wasm, schema);
    srv.commit([put(rid("x"), "g:1")]);
    const h = open(srv, memoryOpfs());
    const a = tab(h, "all");
    await a.connect();
    await settle(h, [a]);
    srv.commit([put(rid("y"), "g:2")]);
    await a.performRebootstrap();
    srv.commit([put(rid("z"), "g:2")]);
    await settle(h, [a]);
    expect(["x", "y", "z"].filter((id) => h.host.opfsHost!.engine!.get("Issue", rid(id)))).toEqual(["x", "y", "z"]);
    a.dispose();
    h.host.dispose();
  });

  test("access that is gone for one answer: the replica neither misses the group's rows nor keeps them once it is gone for good", async () => {
    for (const [call, back] of [["fetchDelta", true], ["fetchBootstrap", false]] as const) {
      const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1", "g:2"] });
      srv.commit([put(rid("x"), "g:1"), put(rid("y"), "g:2")]);
      const transport = srv.transport();
      const h = open(srv, memoryOpfs(), { transport, retryBaseDelayMs: 1 });
      const a = tab(h, ["g:1", "g:2"]);
      await a.connect();
      await settle(h, [a]);
      // The hello still names both groups; the answer after it covers one.
      const real = transport[call].bind(transport) as (...args: unknown[]) => Promise<never>;
      let once = true;
      transport[call] = async (...args: unknown[]) => {
        if (!once) return real(...args);
        once = false;
        srv.access!.delete("g:2");
        try { return await real(...args); } finally { if (back) srv.access!.add("g:2"); }
      };
      transport.drop();
      srv.commit([put(rid("z"), "g:2")]);
      if (!back) srv.trimmedBelow = srv.seq;
      transport.restore();
      for (let i = 0; i < 200 && (once || !transport.connected); i++) await Bun.sleep(1);
      await settle(h, [a]);
      srv.commit([put(rid("late"), "g:2")]);
      await settle(h, [a]);
      expect(h.host.opfsHost!.syncGroups).toEqual(back ? ["g:1", "g:2"] : ["g:1"]);
      expect(["x", "y", "z", "late"].filter((id) => h.host.opfsHost!.engine!.get("Issue", rid(id)))).toEqual(back ? ["x", "y", "z", "late"] : ["x"]);
      a.dispose();
      h.host.dispose();
    }
  });

  test("a new version of the app that holds one more model whole loads its rows, also those the old version was told of", async () => {
    @model({ name: "Tag", loadStrategy: "partial" })
    class PartialTag extends Model { @field({ indexed: true }) accessor team = ""; }
    @model({ name: "Tag", loadStrategy: "instant" })
    class InstantTag extends Model { @field({ indexed: true }) accessor team = ""; }
    @model({ name: "Tag", loadStrategy: "explicit" })
    class ExplicitTag extends Model { @field({ indexed: true }) accessor team = ""; }
    const tag = (id: string) => ({ op: { op: "put", model: "Tag", id: rid(id), fields: { team: "t" }, syncGroups: ["g:1"] } as MutationOp });
    for (const before of [[Issue], [Issue, PartialTag], [Issue, ExplicitTag]]) {
      const srv = new ScriptedServer(wasm, buildSchemaDescriptor([Issue, InstantTag]), [], { access: ["g:1"] });
      srv.commit([put(rid("x"), "g:1"), tag("a")]);
      const opfs = memoryOpfs();
      const start = async (models: ModelClass[], schemaVersion: number) => {
        const schema = buildSchemaDescriptor(models);
        const h = open(srv, opfs, { schema, transport: srv.transport(schema), schemaVersion, migrations: [{ fromVersion: 1, toVersion: 2, up: (row: never) => row }] });
        const a = new SyncedStore({ userId: "u", models, host: { connect: () => h.connect(), dbName: "reopen", upstream: true }, syncGroups: ["g:1"], schemaVersion });
        await a.connect();
        await settle(h, [a]);
        return { h, a };
      };
      const old = await start(before, 1);
      srv.commit([tag("b"), put(rid("y"), "g:1")]);
      await settle(old.h, [old.a]);
      await old.a.flushPersistence();
      old.a.dispose();
      old.h.host.dispose();
      const now = await start([Issue, InstantTag], 2);
      expect(now.h.host.opfsHost!.openedReplica?.outcome).toBe("migrated");
      expect(["a", "b"].filter((id) => now.h.host.opfsHost!.engine!.get("Tag", rid(id)))).toEqual(["a", "b"]);
      now.a.dispose();
      now.h.host.dispose();
    }
  });
});
