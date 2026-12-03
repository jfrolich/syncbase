import { describe, expect, test } from "bun:test";
import {
  type BroadcastChannelLike,
  type InMemoryServerBackend,
  InMemorySyncHub,
  LeaderElectedPort,
  MemoryLocalEngine,
  Model,
  type OpfsDirectoryHandleLike,
  type OpfsFileHandleLike,
  type PendingMutation,
  SharedPortClient,
  type SharedPortLike,
  SharedSyncbaseHost,
  SyncedStore,
  type SyncTransport,
  type WebLocksLike,
  buildSchemaDescriptor,
  encodeWire,
  field,
  model,
  subscriptionHash,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";

@model({ name: "Card", loadStrategy: "instant" })
class Card extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor boardId = "";
}

function createPortPair(): [SharedPortLike, SharedPortLike] {
  const aListeners = new Set<(ev: { data: unknown }) => void>();
  const bListeners = new Set<(ev: { data: unknown }) => void>();
  const a: SharedPortLike = {
    postMessage: (data) => {
      queueMicrotask(() => {
        for (const l of bListeners) l({ data });
      });
    },
    addEventListener: (_t, l) => aListeners.add(l),
    removeEventListener: (_t, l) => aListeners.delete(l),
  };
  const b: SharedPortLike = {
    postMessage: (data) => {
      queueMicrotask(() => {
        for (const l of aListeners) l({ data });
      });
    },
    addEventListener: (_t, l) => bListeners.add(l),
    removeEventListener: (_t, l) => bListeners.delete(l),
  };
  return [a, b];
}

/** Deterministic in-memory OPFS supporting `createWritable` + `getFile` (like SharedWorker OPFS). */
function createMemoryOpfsRoot(): {
  root: OpfsDirectoryHandleLike;
  files: Map<string, Uint8Array>;
} {
  const files = new Map<string, Uint8Array>();

  function makeDir(prefix: string): OpfsDirectoryHandleLike {
    return {
      async getDirectoryHandle(name) {
        return makeDir(`${prefix}${name}/`);
      },
      async getFileHandle(name, opts) {
        const key = `${prefix}${name}`;
        if (!opts?.create && !files.has(key)) throw new Error(`Not found: ${key}`);
        const handle: OpfsFileHandleLike = {
          async createWritable() {
            return {
              async write(data: Uint8Array) {
                files.set(key, new Uint8Array(data));
              },
              async close() {},
            };
          },
          async getFile() {
            const bytes = files.get(key) ?? new Uint8Array();
            return {
              async arrayBuffer() {
                return bytes.slice().buffer;
              },
            };
          },
        };
        return handle;
      },
      async removeEntry(name) {
        const target = `${prefix}${name}`;
        for (const k of Array.from(files.keys())) {
          if (k === target || k.startsWith(`${target}/`)) files.delete(k);
        }
      },
    };
  }

  return { root: makeDir(""), files };
}

function createTestHub() {
  const schema = buildSchemaDescriptor([Card]);
  const srv = new MemoryLocalEngine(schema);
  let seq = 0;
  const log: Array<{ seq: number; clientEventId: string | null; op: any }> = [];
  const backend: InMemoryServerBackend = {
    async submitMutations(_u, _g, mutations) {
      const events = [];
      for (const m of mutations) {
        seq++;
        const ev = { seq, clientEventId: m.clientEventId, op: m.op };
        log.push(ev);
        await srv.applyServerBatch({ events: [ev], rejected: [], headSeq: seq });
        events.push(ev);
      }
      return { events, rejected: [], headSeq: seq };
    },
    async fetchBootstrap() {
      return { rows: srv.scanModel("Card"), headSeq: seq };
    },
    async fetchPartial(params) {
      return { rows: srv.scanIndex(params.model, params.indexName, params.keyValue), firstSeq: seq };
    },
    async fetchDelta(afterSeq) {
      return { events: log.filter((e) => e.seq > afterSeq), rejected: [], headSeq: seq };
    },
  };
  return new InMemorySyncHub(backend);
}

/** Deterministic in-memory BroadcastChannel bus + Web Locks for testing leader election & failover. */
function createMultiTabEnv() {
  const channels = new Map<string, Set<(ev: { data: unknown }) => void>>();
  const createChannel = (name: string): BroadcastChannelLike => {
    let set = channels.get(name);
    if (!set) {
      set = new Set();
      channels.set(name, set);
    }
    const myListeners = new Set<(ev: { data: unknown }) => void>();
    const wrapper = (ev: { data: unknown }) => {
      for (const l of myListeners) l(ev);
    };
    set.add(wrapper);
    return {
      name,
      postMessage(data) {
        for (const fn of Array.from(channels.get(name) ?? [])) {
          if (fn !== wrapper) {
            queueMicrotask(() => fn({ data }));
          }
        }
      },
      addEventListener(_t, l) {
        myListeners.add(l);
      },
      removeEventListener(_t, l) {
        myListeners.delete(l);
      },
      close() {
        channels.get(name)?.delete(wrapper);
        myListeners.clear();
      },
    };
  };

  const held = new Map<string, Array<() => void>>();
  const locks: WebLocksLike = {
    async request(name, optionsOrCb, maybeCb) {
      const opts = typeof optionsOrCb === "function" ? {} : optionsOrCb;
      const cb = typeof optionsOrCb === "function" ? optionsOrCb : maybeCb!;
      if (held.has(name)) {
        if (opts.ifAvailable) return cb(null);
        await new Promise<void>((res) => held.get(name)!.push(res));
      } else {
        held.set(name, []);
      }
      try {
        return await cb({ name });
      } finally {
        const waiters = held.get(name) ?? [];
        const next = waiters.shift();
        if (next) next();
        else held.delete(name);
      }
    },
  };

  return { createChannel, locks };
}

describe("SharedWorker leader + OpfsWorkerClient (1 Rust WASM + OPFS + 1 WS across tabs)", () => {
  test("two tabs share one Rust WASM instance, one upstream WS, union subscriptions, 0ms peerLocal sync, and OPFS SBSEG001 persistence", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();

    let wasmLoads = 0;
    let upstreamConnects = 0;
    let upstreamDisconnects = 0;
    let lastUpstreamSubs: number[] = [];

    const rawUpstream = hub.createTransport();
    const trackedUpstream: SyncTransport = {
      ...rawUpstream,
      async connect(params) {
        upstreamConnects++;
        lastUpstreamSubs = [...params.subscriptions];
        return rawUpstream.connect(params);
      },
      disconnect() {
        upstreamDisconnects++;
        rawUpstream.disconnect();
      },
      async updateSubscriptions(subs) {
        lastUpstreamSubs = [...subs];
        return rawUpstream.updateSubscriptions(subs);
      },
      sendMutations: (m) => rawUpstream.sendMutations(m),
      fetchBootstrap: (g) => rawUpstream.fetchBootstrap(g),
      fetchPartial: (p) => rawUpstream.fetchPartial(p),
      sendAwareness: (f) => rawUpstream.sendAwareness(f),
      onServerBatch: (l) => rawUpstream.onServerBatch(l),
      onAwareness: (l) => rawUpstream.onAwareness(l),
      onConnectionState: (l) => rawUpstream.onConnectionState!(l),
    };

    const host = new SharedSyncbaseHost({
      loadWasm: () => {
        wasmLoads++;
        return wasm;
      },
      opfsOptions: { getOpfsRoot: async () => opfs.root },
      transport: trackedUpstream,
    });

    const [portA, hostPortA] = createPortPair();
    const [portB, hostPortB] = createPortPair();
    host.attachPort(hostPortA);
    host.attachPort(hostPortB);

    const clientA = new SharedPortClient({ port: portA, schema, dbName: "multi-tab-db" });
    const clientB = new SharedPortClient({ port: portB, schema, dbName: "multi-tab-db" });

    const storeA = new SyncedStore({
      models: [Card],
      localEngine: clientA.engine,
      transport: clientA.transport,
      userId: "alice",
    });
    const storeB = new SyncedStore({
      models: [Card],
      localEngine: clientB.engine,
      transport: clientB.transport,
      userId: "alice",
    });

    await storeA.connect();
    await storeB.connect();

    // ONE Rust WASM load and ONE upstream WebSocket connect across both tabs!
    expect(wasmLoads).toBe(1);
    expect(upstreamConnects).toBe(1);
    expect(storeA.persistenceBackend).toBe("shared-worker:opfs");

    // Union of subscriptions across Tab A & Tab B
    const subEng = subscriptionHash("Card", "boardId", "eng");
    const subDes = subscriptionHash("Card", "boardId", "design");
    await clientA.transport.updateSubscriptions([subEng]);
    await clientB.transport.updateSubscriptions([subDes]);
    expect(lastUpstreamSubs).toEqual([subEng, subDes].sort((a, b) => a - b));

    // Write in Tab A -> syncs to Tab B and flushes real SBSEG001 segment to OPFS!
    const card = storeA.create(Card, { title: "Shared WASM card", boardId: "eng" }, { id: "c1" });
    await card.save();
    await Bun.sleep(25);
    expect(storeB.get(Card, "c1")?.title).toBe("Shared WASM card");

    await storeA.flushPersistence();
    const segFiles = Array.from(opfs.files.keys()).filter((k) => k.endsWith(".sbseg"));
    expect(segFiles.length).toBeGreaterThan(0);
    expect(opfs.files.has("syncbase-multi-tab-db/manifest.json")).toBe(true);

    // Closing both tabs disconnects the single upstream WebSocket cleanly!
    storeA.dispose();
    storeB.dispose();
    await Bun.sleep(20);
    expect(upstreamDisconnects).toBe(1);

    // Fresh SharedSyncbaseHost booting cold against the SAME OPFS restores `c1` from SBSEG001!
    const host2 = new SharedSyncbaseHost({
      loadWasm: () => wasm,
      opfsOptions: { getOpfsRoot: async () => opfs.root },
      transport: hub.createTransport(),
    });
    const [portC, hostPortC] = createPortPair();
    host2.attachPort(hostPortC);
    const clientC = new SharedPortClient({ port: portC, schema, dbName: "multi-tab-db" });
    const storeC = new SyncedStore({
      models: [Card],
      localEngine: clientC.engine,
      transport: clientC.transport,
      userId: "alice",
    });
    await clientC.engine.init();
    expect(storeC.get(Card, "c1")?.title).toBe("Shared WASM card");
    storeC.dispose();
    host2.dispose();
  });

  test("awareness between tabs: a closed tab leaves, for the other tabs and for remote peers", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();
    const upstream = hub.createTransport();
    const host = new SharedSyncbaseHost({
      loadWasm: () => wasm,
      opfsOptions: { getOpfsRoot: async () => opfs.root },
      transport: upstream,
    });
    const tab = async (clientId: string) => {
      const [port, hostPort] = createPortPair();
      host.attachPort(hostPort);
      const client = new SharedPortClient({ port, schema, dbName: "presence-db" });
      const store = new SyncedStore({
        models: [Card],
        localEngine: client.engine,
        transport: client.transport,
        clientId,
        userId: "alice",
      });
      await store.connect();
      return { store, client };
    };
    const tabA = await tab("tab-a");
    const tabB = await tab("tab-b");
    const remote = new SyncedStore({ models: [Card], transport: hub.createTransport(), clientId: "remote", userId: "bob" });
    await remote.connect();
    const payload = (n: number) => new Uint8Array([n]);

    tabA.store.setAwareness("doc:1", payload(1));
    tabB.store.setAwareness("doc:1", payload(2));
    remote.setAwareness("doc:1", payload(3));
    await Bun.sleep(20);
    const present = (store: SyncedStore) => [...store.awareness("doc:1").keys()].sort();
    expect(present(tabA.store)).toEqual(["remote", "tab-a", "tab-b"]);
    expect(present(tabB.store)).toEqual(["remote", "tab-a", "tab-b"]);
    expect(present(remote)).toEqual(["remote", "tab-a", "tab-b"]);

    // The shared connection drops and comes back: remote peers lose both tabs, then see them again.
    upstream.disconnect();
    await Bun.sleep(20);
    expect(present(remote)).toEqual(["remote"]);
    expect(present(tabA.store)).toEqual(["tab-a", "tab-b"]);
    await upstream.connect({ clientId: "host", userId: "alice", syncGroups: [], lastSeq: 0, subscriptions: [] });
    await Bun.sleep(20);
    expect(present(remote)).toEqual(["remote", "tab-a", "tab-b"]);
    expect(present(tabA.store)).toEqual(["remote", "tab-a", "tab-b"]);

    // Tab A goes away without its store saying anything; the shared connection stays open for tab B.
    tabA.client.disconnect();
    await Bun.sleep(20);
    expect(present(tabB.store)).toEqual(["remote", "tab-b"]);
    expect(present(remote)).toEqual(["remote", "tab-b"]);

    // The last tab closes the connection: the server reports everything on it gone.
    tabB.client.disconnect();
    await Bun.sleep(20);
    expect(present(remote)).toEqual(["remote"]);
    remote.dispose();
  });

  test("a returning session starts from OPFS without an explicit flush: bootstrapped rows and cursor", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();

    // Someone else fills the workspace first, so this client's rows arrive through bootstrap.
    const seeder = new SyncedStore({ models: [Card], transport: hub.createTransport(), userId: "seeder" });
    await seeder.connect();
    await seeder.create(Card, { title: "Seeded", boardId: "eng" }, { id: "seed-1" }).save();
    await Bun.sleep(20);

    const open = () => {
      const host = new SharedSyncbaseHost({
        loadWasm: () => wasm,
        opfsOptions: { getOpfsRoot: async () => opfs.root, idleFlushMs: 5 },
        transport: hub.createTransport(),
      });
      const [port, hostPort] = createPortPair();
      host.attachPort(hostPort);
      const client = new SharedPortClient({ port, schema, dbName: "reopen-db" });
      const store = new SyncedStore({
        models: [Card],
        localEngine: client.engine,
        transport: client.transport,
        userId: "alice",
      });
      return { host, store };
    };

    const first = open();
    expect(await first.store.restoreLocal()).toBe(false);
    await first.store.connect();
    expect(first.store.get(Card, "seed-1")?.title).toBe("Seeded");
    const head = first.store.headSeq;
    expect(head).toBeGreaterThan(0);
    // No flushPersistence() and no 40-batch threshold: the idle flush alone must leave a full replica.
    await Bun.sleep(40);
    expect(Array.from(opfs.files.keys()).some((k) => k.endsWith(".sbseg"))).toBe(true);
    first.store.dispose();
    first.host.dispose();

    const second = open();
    expect(await second.store.restoreLocal()).toBe(true);
    // Readable before any network round trip, and resuming from the saved cursor rather than from zero.
    expect(second.store.get(Card, "seed-1")?.title).toBe("Seeded");
    expect(second.store.headSeq).toBe(head);
    await second.store.connect();
    expect(second.store.get(Card, "seed-1")?.title).toBe("Seeded");
    second.store.dispose();
    second.host.dispose();
    seeder.dispose();
  });

  test("rows loaded after a restore do not replace what the earlier session saved", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();

    const seeder = new SyncedStore({ models: [Card], transport: hub.createTransport(), userId: "seeder" });
    await seeder.connect();
    await seeder.create(Card, { title: "Seeded", boardId: "eng" }, { id: "seed-1" }).save();
    await Bun.sleep(20);

    const open = () => {
      const host = new SharedSyncbaseHost({
        loadWasm: () => wasm,
        opfsOptions: { getOpfsRoot: async () => opfs.root, idleFlushMs: 5 },
        transport: hub.createTransport(),
      });
      const [port, hostPort] = createPortPair();
      host.attachPort(hostPort);
      const client = new SharedPortClient({ port, schema, dbName: "restore-then-load" });
      const store = new SyncedStore({
        models: [Card],
        localEngine: client.engine,
        transport: client.transport,
        userId: "alice",
      });
      const close = async () => {
        await Bun.sleep(40);
        store.dispose();
        host.dispose();
      };
      return { client, store, close };
    };

    // Session 1 saves the bootstrapped card.
    const first = open();
    await first.store.connect();
    const head = first.store.headSeq;
    await first.close();

    // Session 2 restores it and then loads more rows at the same head, as opening another list does.
    // The rebuilt engine numbers its segments from 1 again, so the new segment gets the id the
    // restored one had; it must not take its place, in memory or on disk.
    const second = open();
    expect(await second.store.restoreLocal()).toBe(true);
    const seeded = second.client.engine.get("Card", "seed-1")!;
    await second.client.engine.hydrateRows([{ key: { model: "Card", id: "later-1" }, row: seeded }], head);
    expect(second.store.headSeq).toBe(head);
    await second.close();

    const third = open();
    expect(await third.store.restoreLocal()).toBe(true);
    expect(third.store.get(Card, "seed-1")?.title).toBe("Seeded");
    expect(third.store.get(Card, "later-1")?.title).toBe("Seeded");
    await third.close();
    seeder.dispose();
  });

  test("a replica holding pre-v7 segments is wiped and bootstrapped again, keeping unsent writes", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();

    const seeder = new SyncedStore({ models: [Card], transport: hub.createTransport(), userId: "seeder" });
    await seeder.connect();
    await seeder.create(Card, { title: "Seeded", boardId: "eng" }, { id: "seed-1" }).save();
    await Bun.sleep(20);

    const open = () => {
      const host = new SharedSyncbaseHost({
        loadWasm: () => wasm,
        opfsOptions: { getOpfsRoot: async () => opfs.root, idleFlushMs: 5 },
        transport: hub.createTransport(),
      });
      const [port, hostPort] = createPortPair();
      host.attachPort(hostPort);
      const client = new SharedPortClient({ port, schema, dbName: "pre-v7" });
      const store = new SyncedStore({ models: [Card], localEngine: client.engine, transport: client.transport, userId: "alice" });
      const close = async () => {
        await Bun.sleep(40);
        store.dispose();
        host.dispose();
      };
      return { store, close };
    };

    // Session 1 saves the bootstrapped card; an unsent write waits in pending.sbw1.
    const first = open();
    await first.store.connect();
    await first.close();
    const segs = Array.from(opfs.files.keys()).filter((k) => k.endsWith(".sbseg"));
    expect(segs.length).toBeGreaterThan(0);
    const unsent: PendingMutation[] = [
      { localSeq: 1, clientEventId: "offline-ev-1", op: { op: "put", model: "Card", id: "offline-1", fields: { title: "Offline", boardId: "eng" }, syncGroups: [] } },
    ];
    opfs.files.set("syncbase-pre-v7/pending.sbw1", encodeWire(unsent));

    // An older build wrote the segments: the trailer names format v6.
    for (const k of segs) {
      const bytes = opfs.files.get(k)!.slice();
      new DataView(bytes.buffer).setUint32(bytes.byteLength - 32 + 16, 6, true);
      opfs.files.set(k, bytes);
    }

    // Session 2 opens (no "segment format v6 is no longer read" failure), starts from an empty
    // replica with the unsent write, bootstraps, and sends the write.
    const second = open();
    await second.store.restoreLocal();
    expect(second.store.headSeq).toBe(0);
    expect(Array.from(opfs.files.keys()).filter((k) => k.endsWith(".sbseg"))).toEqual([]);
    expect(opfs.files.get("syncbase-pre-v7/pending.sbw1")).toEqual(encodeWire(unsent));
    expect(second.store.pendingCount).toBe(1);
    expect(second.store.get(Card, "offline-1")?.title).toBe("Offline");
    await second.store.connect();
    await Bun.sleep(40);
    expect(second.store.get(Card, "seed-1")?.title).toBe("Seeded");
    expect(second.store.pendingCount).toBe(0);
    expect(seeder.get(Card, "offline-1")?.title).toBe("Offline");
    await second.close();
    seeder.dispose();
  });

  test("Web-Locks leader election fallback (Android Chrome / mobile Safari) elects 1 leader and fails over seamlessly", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();
    const env = createMultiTabEnv();

    let upstreamCreated = 0;
    const createUpstream = () => {
      upstreamCreated++;
      return hub.createTransport();
    };

    const port1 = new LeaderElectedPort({
      channelName: "mobile-fallback",
      loadWasm: () => wasm,
      opfsOptions: { getOpfsRoot: async () => opfs.root },
      createUpstream,
      createChannel: env.createChannel,
      locks: env.locks,
    });
    await Bun.sleep(10);
    expect(port1.role).toBe("leader");
    expect(upstreamCreated).toBe(1);

    const port2 = new LeaderElectedPort({
      channelName: "mobile-fallback",
      loadWasm: () => wasm,
      opfsOptions: { getOpfsRoot: async () => opfs.root },
      createUpstream,
      createChannel: env.createChannel,
      locks: env.locks,
    });
    await Bun.sleep(10);
    expect(port2.role).toBe("follower");
    // Follower did NOT open a second WebSocket!
    expect(upstreamCreated).toBe(1);

    const c1 = new SharedPortClient({ port: port1, schema, dbName: "mobile-fallback", backendLabel: "leader-tab:opfs" });
    const c2 = new SharedPortClient({ port: port2, schema, dbName: "mobile-fallback", backendLabel: "follower-tab:opfs" });
    const s1 = new SyncedStore({ models: [Card], localEngine: c1.engine, transport: c1.transport, userId: "alice" });
    const s2 = new SyncedStore({ models: [Card], localEngine: c2.engine, transport: c2.transport, userId: "alice" });

    await s1.connect();
    await s2.connect();

    await s1.create(Card, { title: "Before failover", boardId: "eng" }, { id: "m1" }).save();
    await Bun.sleep(30);
    expect(s2.get(Card, "m1")?.title).toBe("Before failover");

    // Leader tab closes -> Follower automatically wins the Web Lock and promotes to Leader!
    s1.dispose();
    c1.disconnect();
    await Bun.sleep(30);
    expect(port2.role).toBe("leader");
    expect(upstreamCreated).toBe(2);

    // Promoted Tab 2 continues writing cleanly through its new single upstream WS!
    await s2.create(Card, { title: "After failover", boardId: "eng" }, { id: "m2" }).save();
    await Bun.sleep(25);
    expect(s2.get(Card, "m2")?.title).toBe("After failover");

    // The old leader closed before anything reached OPFS, so the new host's engine started empty.
    // Tab 2 re-seeds it: a tab attaching now must get the rows from before the failover too.
    const port3 = new LeaderElectedPort({
      channelName: "mobile-fallback",
      loadWasm: () => wasm,
      opfsOptions: { getOpfsRoot: async () => opfs.root },
      createUpstream,
      createChannel: env.createChannel,
      locks: env.locks,
    });
    await Bun.sleep(10);
    expect(port3.role).toBe("follower");
    const c3 = new SharedPortClient({ port: port3, schema, dbName: "mobile-fallback", backendLabel: "follower-tab:opfs" });
    const s3 = new SyncedStore({ models: [Card], localEngine: c3.engine, transport: c3.transport, userId: "alice" });
    await c3.engine.init();
    expect(s3.get(Card, "m1")?.title).toBe("Before failover");
    expect(s3.get(Card, "m2")?.title).toBe("After failover");
    s3.dispose();
    c3.disconnect();

    s2.dispose();
    c2.disconnect();
  });
});
