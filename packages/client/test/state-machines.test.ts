import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type OpfsDirectoryHandleLike,
  type OpfsFileHandleLike,
  createInProcessHost,
  Model,
  OpfsWorkerHost,
  type RustWasmModule,
  type SharedPortLike,
  type SyncTransport,
  SyncedStore,
  WebSocketSyncTransport,
  buildSchemaDescriptor,
  decodeWire,
  encodeWire,
  field,
  model,
} from "../src/index.ts";
import { rid } from "./rid.ts";

@model({ name: "Note", loadStrategy: "instant" })
class Note extends Model {
  @field() accessor title = "";
}

@model({ name: "Task", loadStrategy: "partial" })
class Task extends Model {
  @field({ indexed: true }) accessor teamId = "";
}

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/** OPFS in memory: a host reopened on it finds what the last one wrote. */
function memoryOpfs(): OpfsDirectoryHandleLike {
  const files = new Map<string, Uint8Array>();
  const dir = (prefix: string): OpfsDirectoryHandleLike => ({
    async getDirectoryHandle(name) {
      return dir(`${prefix}${name}/`);
    },
    async getFileHandle(name, opts) {
      const key = `${prefix}${name}`;
      if (!opts?.create && !files.has(key)) throw new DOMException(`Not found: ${key}`, "NotFoundError");
      const handle: OpfsFileHandleLike = {
        async createWritable() {
          return {
            async write(d: Uint8Array) {
              files.set(key, new Uint8Array(d));
            },
            async close() {},
          };
        },
        async getFile() {
          const b = files.get(key) ?? new Uint8Array();
          return {
            async arrayBuffer() {
              return b.slice().buffer;
            },
          };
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

describe("explicit client state machines", () => {
  test("Model lifecycle: new -> persisted -> deleted, and hydration resets it", async () => {
    const host = createInProcessHost({ models: [Note], wasm, opfsOptions: { getOpfsRoot: async () => null } });
    const store = new SyncedStore({ userId: "u", models: [Note], host });
    const note = store.create(Note, { title: "a" });
    expect(note.lifecycle).toBe("new");
    expect(note.isNew).toBe(true);
    expect(note.isDirty).toBe(true);

    await note.save();
    expect(note.lifecycle).toBe("persisted");
    expect(note.isNew).toBe(false);

    await note.delete();
    expect(note.lifecycle).toBe("deleted");
    expect(note.isDeleted).toBe(true);
    expect(note.isNew).toBe(false);

    note._hydrateFromRow({ fields: {}, syncGroups: [], deletedAt: null } as never, false);
    expect(note.lifecycle).toBe("persisted");
    store.dispose();
  });

  test("a store shares one init round trip with its host and retries after a failed init", async () => {
    // The store's end of a host port: engine requests are answered by the test.
    const posted: Array<{ rpcId: number; type: string }> = [];
    const listeners = new Set<(ev: { data: unknown }) => void>();
    const port: SharedPortLike = {
      postMessage: (data) => {
        const msg = decodeWire<{ type: string; rpcId: number; req?: { type: string } }>(data as Uint8Array);
        if (msg.type === "engine") posted.push({ rpcId: msg.rpcId, type: msg.req!.type });
      },
      addEventListener: (_t, l) => listeners.add(l),
      removeEventListener: (_t, l) => listeners.delete(l),
    };
    const reply = (rpcId: number, result: { ok: true; result: unknown } | { ok: false; error: string }) => {
      for (const l of listeners) l({ data: encodeWire({ type: "rpcResult", rpcId, ...result }) });
    };
    const store = new SyncedStore({ userId: "u", models: [Note], host: { connect: () => port } });
    const inits = () => posted.filter((m) => m.type === "init");

    const first = Promise.allSettled([store.restoreLocal(), store.restoreLocal()]);
    await Promise.resolve();
    expect(inits()).toHaveLength(1);
    reply(inits()[0]!.rpcId, { ok: false, error: "no opfs" });
    const settled = await first;
    expect(settled.map((r) => r.status)).toEqual(["rejected", "rejected"]);
    // A failed open is not kept: the next request opens the host again.
    const flush = store.flushPersistence();
    await Promise.resolve();
    expect(inits()).toHaveLength(2);
    reply(inits()[1]!.rpcId, { ok: false, error: "no opfs" });
    await expect(flush).rejects.toThrow("no opfs");

    const c = store.restoreLocal();
    await Promise.resolve();
    expect(inits()).toHaveLength(3);
    reply(inits()[2]!.rpcId, { ok: true, result: { headSeq: 0, hasSnapshot: false, opfs: false } });
    await new Promise((r) => setTimeout(r, 0));
    const state = posted.find((m) => m.type === "syncState")!;
    reply(state.rpcId, { ok: true, result: { headSeq: 0, pending: 0, slices: [] } });
    expect(await c).toBe(false);
    // Open: later calls answer without another round trip.
    expect(await store.restoreLocal()).toBe(false);
    expect(inits()).toHaveLength(3);
    store.dispose();
  });

  test("OpfsWorkerHost stays uninitialized when init fails", async () => {
    const wasm = {
      WasmEngine: class {
        constructor() {
          throw new Error("bad schema");
        }
      },
      subscription_hash: () => 0,
    } as unknown as RustWasmModule;
    const host = new OpfsWorkerHost(wasm);
    await expect(host.init("{}", "x")).rejects.toThrow("bad schema");
    expect(() => host.syncState()).toThrow("OpfsWorkerHost not initialized");
  });
});

class FakeWebSocket {
  static readonly OPEN = 1;
  static instances: FakeWebSocket[] = [];
  readonly url: string;
  readyState = 0;
  binaryType = "blob";
  sent: unknown[] = [];
  onopen: (() => void) | null = null;
  onclose: ((ev: { code: number; reason: string }) => void) | null = null;
  onerror: ((ev: unknown) => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  constructor(url: string) {
    this.url = url;
    FakeWebSocket.instances.push(this);
  }
  send(data: unknown): void {
    this.sent.push(data);
  }
  close(): void {
    this.readyState = 3;
  }
  // Test helpers driving server-side events.
  open(): void {
    this.readyState = 1;
    this.onopen?.();
  }
  serverClose(code = 1006, reason = ""): void {
    this.readyState = 3;
    this.onclose?.({ code, reason });
  }
}

describe("WebSocketSyncTransport socket lifecycle", () => {
  const params = { clientId: "c", userId: "u", syncGroups: [], lastSeq: 0, subscriptions: [] };

  async function withFakeSockets(fn: () => Promise<void>): Promise<void> {
    const saved = globalThis.WebSocket;
    FakeWebSocket.instances = [];
    (globalThis as { WebSocket: unknown }).WebSocket = FakeWebSocket;
    try {
      await fn();
    } finally {
      (globalThis as { WebSocket: unknown }).WebSocket = saved;
    }
  }

  test("hello repairs a fixed vector while writes keep coming, then drains in order before opening", () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false });
      const gate = Promise.withResolvers<void>();
      const seen: number[] = [];
      t.onServerBatch(b => seen.push(b.headSeq));
      const connecting = t.connect({ ...params, repair: async (_, target) => {
        expect(target?.partitionSeqs).toEqual({ A: 1000, B: 6 });
        await gate.promise;
      }, drained: async () => {
        seen.push(-1);
        if (seen.length === 4) live(9);
      } });
      const ws = FakeWebSocket.instances[0]!;
      ws.open();
      const live = (headSeq: number) => ws.onmessage!({ data: JSON.stringify({ type: "delta", batch: { events: [], rejected: [], headSeq } }) });
      live(6);
      ws.onmessage!({ data: JSON.stringify({ type: "hello_ack", syncGroups: [], headSeq: 1000, partitionSeqs: { A: 1000, B: 6 } }) });
      live(7); live(8);
      expect(seen).toEqual([]);
      gate.resolve();
      await connecting;
      live(10);
      expect(seen).toEqual([6, 7, 8, -1, 9, -1, 10]);
      t.disconnect();
    }));

  test("socket loss aborts a hanging live gap fetch before automatic reconnect repairs", () =>
    withFakeSockets(async () => {
      const transport = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false, reconnectBaseDelayMs: 1 });
      const host = createInProcessHost({ wasm, schema: buildSchemaDescriptor([Note]), dbName: "live-gap", transport,
        opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 } });
      const started = Promise.withResolvers<AbortSignal>(), repaired = Promise.withResolvers<void>();
      const cursors: number[] = [];
      transport.fetchBootstrap = async () => ({ rows: [], headSeq: 0 });
      transport.fetchDelta = async (cursor, _, opts) => {
        cursors.push(cursor);
        if (cursors.length > 1) return { events: [], rejected: [], headSeq: 2 };
        const signal = opts!.signal!;
        started.resolve(signal);
        return new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason)));
      };
      transport.onConnectionState(state => {
        if (state === "connecting") queueMicrotask(() => {
          const ws = FakeWebSocket.instances.at(-1)!;
          ws.open();
          ws.onmessage!({ data: JSON.stringify({ type: "hello_ack", syncGroups: [], headSeq: cursors.length ? 2 : 0 }) });
        });
        if (state === "connected" && cursors.length) repaired.resolve();
      });
      await host.host.sync.connect("tab", { ...params, schemaVersion: 1 });
      const ws = FakeWebSocket.instances[0]!;
      ws.onmessage!({ data: JSON.stringify({ type: "delta", batch: { events: [], rejected: [], prevSeq: 1, headSeq: 2 } }) });
      const signal = await started.promise;
      ws.serverClose();
      expect(signal.aborted).toBeTrue();
      await repaired.promise;
      expect(cursors).toEqual([0, 0]);
      expect(host.host.opfsHost!.workspaceCursor).toBe(2);
      host.host.dispose();
    }));

  for (const phase of ["repair", "drain"]) test(`hello deadline cancels stalled ${phase} and retries without waiting for close`, () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false, handshakeTimeoutMs: 8, reconnectBaseDelayMs: 1 });
      const stalled = Promise.withResolvers<void>();
      const retried = Promise.withResolvers<void>();
      const ready = Promise.withResolvers<void>();
      let expired: AbortSignal | undefined;
      let opens = 0;
      t.onConnectionState(state => {
        if (state === "connecting" && expired) retried.resolve();
        if (state === "connected") { opens++; ready.resolve(); }
      });
      const connecting = t.connect({ ...params,
        repair: async (_, __, signal) => {
          if (!expired && phase === "repair") { expired = signal; await stalled.promise; }
        },
        drained: async signal => {
          if (!expired && phase === "drain") { expired = signal; await stalled.promise; }
        },
      });
      const hello = (ws: FakeWebSocket) => {
        ws.open();
        ws.onmessage!({ data: JSON.stringify({ type: "hello_ack", syncGroups: [], headSeq: 7 }) });
      };
      const old = FakeWebSocket.instances[0]!;
      hello(old);
      await expect(connecting).rejects.toThrow("timeout");
      expect(expired?.aborted).toBeTrue();
      expect(old.readyState).toBe(3);
      await retried.promise;
      hello(FakeWebSocket.instances[1]!);
      await ready.promise;
      stalled.resolve();
      await stalled.promise;
      old.serverClose();
      expect(opens).toBe(1);
      expect(t.socketStatus).toBe("open");
      t.disconnect();
    }));

  test("a socket that never opens is given up at the handshake deadline and retried", () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false, handshakeTimeoutMs: 8, reconnectBaseDelayMs: 1 });
      const retried = Promise.withResolvers<void>();
      const connecting = t.connect({ ...params, repair: async () => {} });
      t.onConnectionState(state => { if (state === "connecting") retried.resolve(); });
      await expect(connecting).rejects.toThrow("timeout");
      await retried.promise;
      t.disconnect();
    }));

  test("a snapshot slower than every deadline loads once during repair, and a silent one fails", async () => {
    let boots = 0, silent = false;
    const deltas: string[] = [];
    const server = Bun.serve({ port: 0,
      async fetch(req, srv) {
        const { pathname, searchParams } = new URL(req.url);
        if (pathname.endsWith("/ws")) return srv.upgrade(req) ? undefined : new Response(null, { status: 400 });
        if (pathname.endsWith("/delta")) {
          deltas.push(searchParams.get("lastSeq")!);
          return Response.json({ events: [], rejected: [], headSeq: 2, rebootstrapRequired: true });
        }
        const headSeq = ++boots;
        return new Response(new ReadableStream({ async start(out) {
          for (let i = 0; headSeq > 1 && i < 30; i++) {
            out.enqueue(" ");
            await Bun.sleep(silent ? 1000 : 4);
            if (req.signal.aborted) return;
          }
          out.enqueue(JSON.stringify({ rows: [], headSeq }));
          out.close();
        } }));
      },
      websocket: { message(ws, data) {
        if (JSON.parse(String(data)).type === "hello") ws.send(JSON.stringify({ type: "hello_ack", syncGroups: [], headSeq: 2 }));
      } },
    });
    const transport = new WebSocketSyncTransport({ baseUrl: server.url.origin, binary: false, handshakeTimeoutMs: 80 });
    const { host } = createInProcessHost({ wasm, schema: buildSchemaDescriptor([Note]), dbName: "slow-snapshot", transport,
      opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 } });
    try {
      await host.sync.connect("tab", { ...params, schemaVersion: 1 });
      expect(host.opfsHost!.workspaceCursor).toBe(2);
      expect(transport.socketStatus).toBe("open");
      expect({ boots, deltas }).toEqual({ boots: 2, deltas: ["1"] });
      silent = true;
      await expect(transport.fetchBootstrap([])).rejects.toThrow("stopped sending");
    } finally { host.dispose(); server.stop(true); }
  });

  test("restoring a slice reads only the deltas it needs from a source that never runs out of them", async () => {
    let boots = 0;
    let trimmed = false;
    const deltas: string[] = [];
    const scalar = (value: string) => ({ kind: "scalar", seq: 1, value });
    const row = { fields: { teamId: scalar("eng") }, syncGroups: [], syncGroupsSeq: 1, updatedSeq: 1, recreatedSeq: 1, deletedAt: null };
    const server = Bun.serve({ port: 0,
      async fetch(req, srv) {
        const { pathname, searchParams: q } = new URL(req.url);
        if (pathname.endsWith("/ws")) return srv.upgrade(req) ? undefined : new Response(null, { status: 400 });
        if (pathname.endsWith("/bootstrap")) return Response.json({ rows: [], headSeq: ++boots });
        // Restored, the slice is read after the snapshot: one event newer.
        if (pathname.endsWith("/partial")) return Response.json({ rows: [{ key: { model: "Task", id: "x" }, row }], firstSeq: boots === 1 ? 1 : 3 });
        deltas.push(q.get("lastSeq")!);
        if (trimmed && boots === 1) return Response.json({ events: [], rejected: [], headSeq: 2, rebootstrapRequired: true });
        await Bun.sleep(1);
        return Response.json({ events: [], rejected: [], headSeq: Number(q.get("lastSeq")) + 1, hasMore: true });
      },
      websocket: { message(ws, data) {
        const msg = JSON.parse(String(data));
        if (msg.type === "hello") ws.send(JSON.stringify({ type: "hello_ack", syncGroups: [], headSeq: trimmed ? 3 : 1 }));
        if (msg.type === "subscribe") ws.send(JSON.stringify({ type: "subscribed", ackId: msg.ackId, capabilities: ["hello_ack"] }));
      } },
    });
    const transport = new WebSocketSyncTransport({ baseUrl: server.url.origin, binary: false, handshakeTimeoutMs: 500, autoReconnect: false });
    const { host } = createInProcessHost({ wasm, schema: buildSchemaDescriptor([Task]), dbName: "busy", transport,
      opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 } });
    try {
      await host.sync.connect("tab", { ...params, schemaVersion: 1 });
      await host.sync.loadPartial([{ model: "Task", indexName: "teamId", keyValue: "eng" }]);
      host.sync.offline("tab");
      deltas.length = 0;
      trimmed = true;
      await host.sync.connect("tab", { ...params, schemaVersion: 1 });
      expect(transport.socketStatus).toBe("open");
      expect(boots).toBe(2);
      expect(host.opfsHost!.workspaceCursor).toBe(3);
      expect(deltas).toEqual(["1", "2"]);
    } finally { host.dispose(); server.stop(true); }
  }, 2_000);

  test("a stalled hello cannot buffer unbounded live data; a server without hello_ack gets HTTP catch-up", () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false, maxHandshakeBytes: 100 });
      const connecting = t.connect({ ...params, repair: async () => {} });
      const ws = FakeWebSocket.instances[0]!;
      ws.open();
      const data = JSON.stringify({ type: "delta", batch: { events: [], rejected: [], headSeq: 1 } });
      ws.onmessage!({ data });
      ws.onmessage!({ data });
      await expect(connecting).rejects.toThrow("overflow");
      expect(ws.readyState).toBe(3);
      let ordinary = false;
      const retry = t.connect({ ...params, repair: async (_, target) => { ordinary = target === undefined; } });
      const next = FakeWebSocket.instances[1]!;
      next.open();
      next.onmessage!({ data: JSON.stringify({ type: "subscribed", ackId: 0 }) });
      await retry;
      expect(ordinary).toBeTrue();
      t.disconnect();
    }));

  test("a superseded socket's close does not reconnect or report disconnected", () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false, reconnectBaseDelayMs: 2 });
      const states: string[] = [];
      t.onConnectionState((s) => states.push(s));

      const c1 = t.connect(params);
      FakeWebSocket.instances[0]!.open();
      await c1;
      const c2 = t.connect(params);
      FakeWebSocket.instances[1]!.open();
      await c2;
      expect(t.socketStatus).toBe("open");

      // The first socket closing late must not schedule a second, parallel reconnect.
      FakeWebSocket.instances[0]!.serverClose();
      expect(states.at(-1)).toBe("connected");
      await Bun.sleep(8);
      expect(FakeWebSocket.instances).toHaveLength(2);
      expect(t.socketStatus).toBe("open");
      t.disconnect();
      expect(t.socketStatus).toBe("idle");
      expect(states.at(-1)).toBe("disconnected");
    }));

  test("close code 4426 blocks reconnects until connect() is called again", () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false, reconnectBaseDelayMs: 2 });
      const c1 = t.connect(params);
      FakeWebSocket.instances[0]!.open();
      await c1;
      FakeWebSocket.instances[0]!.serverClose(4426);
      expect(t.socketStatus).toBe("upgradeBlocked");
      await Bun.sleep(8);
      expect(FakeWebSocket.instances).toHaveLength(1);
      t.disconnect();
    }));

  test("a server that ends each connection soon after it opened is asked less and less often, and the app hears why", () =>
    withFakeSockets(async () => {
      const transport = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false });
      transport.fetchBootstrap = async () => ({ rows: [], headSeq: 0 });
      transport.fetchDelta = async () => ({ events: [], rejected: [], headSeq: 0 });
      const host = createInProcessHost({ wasm, schema: buildSchemaDescriptor([Note]), dbName: "backoff", transport,
        opfsOptions: { getOpfsRoot: async () => null } });
      const port = host.connect();
      const store = new SyncedStore({ userId: "u", models: [Note], host: { connect: () => port, dbName: "backoff", upstream: true } });
      let connected = Promise.withResolvers<void>();
      transport.onConnectionState((state) => {
        if (state === "connecting") queueMicrotask(() => {
          const ws = FakeWebSocket.instances.at(-1)!;
          ws.open();
          ws.onmessage!({ data: JSON.stringify({ type: "hello_ack", syncGroups: [], headSeq: 0 }) });
        });
        if (state === "connected") connected.resolve();
      });
      const status = () => host.host.sync.status(host.host.opfsHost);
      const realTimeout = globalThis.setTimeout;
      const waits: number[] = [];
      /** The server closes the connection; the wait before the next one passes at once. */
      const drop = async () => {
        await connected.promise;
        connected = Promise.withResolvers();
        globalThis.setTimeout = ((fn: () => void, wait: number) => (waits.push(wait), realTimeout(fn, 0))) as typeof setTimeout;
        FakeWebSocket.instances.at(-1)!.serverClose(1012, "commit failed");
        globalThis.setTimeout = realTimeout;
        expect(status().error).toContain("commit failed");
      };
      try {
        await store.connect();
        for (let i = 0; i < 7; i++) await drop();
        // The app shows why until a connection has proven itself: no flicker with each new one.
        await connected.promise;
        expect(status()).toMatchObject({ connection: "connected", error: expect.stringContaining("commit failed") });
        // Up to half is taken off at random, so that clients do not come back together.
        for (const [i, full] of [250, 500, 1_000, 2_000, 4_000, 5_000, 5_000].entries()) {
          expect(waits[i]).toBeGreaterThanOrEqual(full / 2);
          expect(waits[i]).toBeLessThanOrEqual(full);
        }
        // The server confirms a write: the error goes, and the next wait is short again.
        await store.create(Note, { title: "a" }).save();
        const [write] = host.host.opfsHost!.liveWrites();
        FakeWebSocket.instances.at(-1)!.onmessage!({ data: JSON.stringify({ type: "delta", batch: { events: [], rejected: [], ackedClientEventIds: [write!.clientEventId], headSeq: 0 } }) });
        await host.settled();
        expect(status().error).toBeNull();
        await drop();
        expect(waits[7]).toBeLessThanOrEqual(250);
      } finally {
        globalThis.setTimeout = realTimeout;
        store.dispose();
        host.host.dispose();
      }
    }));

  test("an unexpected close backs off, then reconnects and repairs again", () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false, reconnectBaseDelayMs: 2 });
      let repairs = 0;
      const c1 = t.connect({ ...params, repair: async () => { repairs++; } });
      FakeWebSocket.instances[0]!.open();
      FakeWebSocket.instances[0]!.onmessage!({ data: JSON.stringify({ type: "hello_ack", syncGroups: [], headSeq: 0 }) });
      await c1;
      FakeWebSocket.instances[0]!.serverClose();
      expect(t.socketStatus).toBe("backoff");
      await Bun.sleep(8);
      expect(t.socketStatus).toBe("connecting");
      FakeWebSocket.instances[1]!.open();
      FakeWebSocket.instances[1]!.onmessage!({ data: JSON.stringify({ type: "hello_ack", syncGroups: [], headSeq: 0 }) });
      await Bun.sleep(0);
      expect(t.socketStatus).toBe("open");
      expect(repairs).toBe(2);
      t.disconnect();
    }));
});

describe("SyncedStore sync lifecycle", () => {
  test("concurrent connect() calls restore and bootstrap once", async () => {
    // The host owns the replica: a write made offline is in its pending queue on OPFS.
    const opfs = memoryOpfs();
    const opfsOptions = { getOpfsRoot: async () => opfs, idleFlushMs: 0 };
    const seedHost = createInProcessHost({ models: [Note], wasm, opfsOptions });
    const seed = new SyncedStore({ userId: "u", models: [Note], host: seedHost });
    const draft = seed.create(Note, { title: "offline draft" }, { id: rid("n1") });
    await draft.save();
    await seed.flushPersistence();
    seed.dispose();
    seedHost.host.dispose();

    let bootstraps = 0;
    const sent: number[] = [];
    const transport: SyncTransport = {
      connect: async ({ repair, syncGroups }) => repair?.(syncGroups as string[]),
      disconnect() {},
      async sendMutations(m) {
        sent.push(m.length);
      },
      async updateSubscriptions() {},
      async fetchBootstrap() {
        bootstraps++;
        await new Promise((r) => setTimeout(r, 5));
        return { rows: [], headSeq: 0 };
      },
      async fetchPartial() {
        return { rows: [], firstSeq: 0 };
      },
      sendAwareness() {},
      onServerBatch: () => () => {},
      onAwareness: () => () => {},
    };
    const host = createInProcessHost({ models: [Note], wasm, transport, opfsOptions });
    const store = new SyncedStore({ userId: "u", models: [Note], host });
    await Promise.all([store.connect(), store.connect()]);
    expect(bootstraps).toBe(1);
    expect(store.pendingCount).toBe(1);
    expect((await store.load(Note, rid("n1")))?.title).toBe("offline draft");
    store.dispose();
    host.host.dispose();
  });
});
