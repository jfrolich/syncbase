import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type OpfsDirectoryHandleLike,
  type OpfsFileHandleLike,
  createInProcessHost,
  Model,
  OpfsWorkerClient,
  OpfsWorkerHost,
  type OpfsWorkerResponse,
  type RustWasmModule,
  type SyncTransport,
  SyncedStore,
  WebSocketSyncTransport,
  buildSchemaDescriptor,
  field,
  model,
} from "../src/index.ts";

@model({ name: "Note", loadStrategy: "instant" })
class Note extends Model {
  @field() accessor title = "";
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
      if (!opts?.create && !files.has(key)) throw new Error(`Not found: ${key}`);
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
    const store = new SyncedStore({ models: [Note], host });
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

  test("OpfsWorkerClient shares one init round trip and retries after a failed init", async () => {
    const posted: Array<{ id: number; type: string }> = [];
    let listener: ((ev: { data: OpfsWorkerResponse }) => void) | undefined;
    const client = new OpfsWorkerClient({
      schema: buildSchemaDescriptor([Note]),
      dbName: "sm-test",
      worker: {
        postMessage: (msg) => posted.push(msg as { id: number; type: string }),
        addEventListener: (_type, l) => {
          listener = l;
        },
      },
    });
    const reply = (id: number, ok: boolean) =>
      listener!({
        data: (ok
          ? { id, ok: true, result: { headSeq: 0 } }
          : { id, ok: false, error: "no opfs" }) as OpfsWorkerResponse,
      });

    const first = Promise.allSettled([client.init(), client.init()]);
    await Promise.resolve();
    expect(posted.filter((m) => m.type === "init")).toHaveLength(1);
    reply(posted[0]!.id, false);
    const settled = await first;
    expect(settled.map((r) => r.status)).toEqual(["rejected", "rejected"]);
    expect(await client.flushL0ToOpfs()).toBeNull();

    const c = client.init();
    await Promise.resolve();
    expect(posted.filter((m) => m.type === "init")).toHaveLength(2);
    reply(posted[1]!.id, true);
    expect(await c).toEqual({ headSeq: 0 });
    // Ready: later calls answer from the mirror without another round trip.
    expect(await client.init()).toEqual({ headSeq: 0 });
    expect(posted.filter((m) => m.type === "init")).toHaveLength(2);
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
    const init = await host.handle({ id: 1, type: "init", schemaJson: "{}", dbName: "x" });
    expect(init).toEqual({ id: 1, ok: false, error: "bad schema" });
    const get = await host.handle({ id: 2, type: "get", model: "Note", rowId: "n1" });
    expect(get).toEqual({ id: 2, ok: false, error: "OpfsWorkerHost not initialized" });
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
  onclose: ((ev: { code: number }) => void) | null = null;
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
  serverClose(code = 1006): void {
    this.readyState = 3;
    this.onclose?.({ code });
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

  test("a superseded socket's close does not reconnect or report disconnected", () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false });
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
      await new Promise((r) => setTimeout(r, 300));
      expect(FakeWebSocket.instances).toHaveLength(2);
      expect(t.socketStatus).toBe("open");
      t.disconnect();
      expect(t.socketStatus).toBe("idle");
      expect(states.at(-1)).toBe("disconnected");
    }));

  test("close code 4426 blocks reconnects until connect() is called again", () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false });
      const c1 = t.connect(params);
      FakeWebSocket.instances[0]!.open();
      await c1;
      FakeWebSocket.instances[0]!.serverClose(4426);
      expect(t.socketStatus).toBe("upgradeBlocked");
      await new Promise((r) => setTimeout(r, 300));
      expect(FakeWebSocket.instances).toHaveLength(1);
      t.disconnect();
    }));

  test("an unexpected close backs off, then reconnects and reports it", () =>
    withFakeSockets(async () => {
      const t = new WebSocketSyncTransport({ baseUrl: "http://sync.test", binary: false });
      let reconnects = 0;
      t.onReconnect(() => reconnects++);
      const c1 = t.connect(params);
      FakeWebSocket.instances[0]!.open();
      await c1;
      FakeWebSocket.instances[0]!.serverClose();
      expect(t.socketStatus).toBe("backoff");
      await new Promise((r) => setTimeout(r, 300));
      expect(t.socketStatus).toBe("connecting");
      FakeWebSocket.instances[1]!.open();
      expect(t.socketStatus).toBe("open");
      expect(reconnects).toBe(1);
      t.disconnect();
    }));
});

describe("SyncedStore sync lifecycle", () => {
  test("concurrent connect() calls restore and bootstrap once", async () => {
    // The host owns the replica: a write made offline is in its pending queue on OPFS.
    const opfs = memoryOpfs();
    const opfsOptions = { getOpfsRoot: async () => opfs, idleFlushMs: 0 };
    const seedHost = createInProcessHost({ models: [Note], wasm, opfsOptions });
    const seed = new SyncedStore({ models: [Note], host: seedHost });
    const draft = seed.create(Note, { title: "offline draft" }, { id: "n1" });
    await draft.save();
    await seed.flushPersistence();
    seed.dispose();
    seedHost.host.dispose();

    let bootstraps = 0;
    const sent: number[] = [];
    const transport: SyncTransport = {
      async connect() {},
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
    const store = new SyncedStore({ models: [Note], host });
    await Promise.all([store.connect(), store.connect()]);
    expect(bootstraps).toBe(1);
    expect(store.pendingCount).toBe(1);
    expect((await store.load(Note, "n1"))?.title).toBe("offline draft");
    store.dispose();
    host.host.dispose();
  });
});
