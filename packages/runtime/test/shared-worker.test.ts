import { describe, expect, test } from "bun:test";
import {
  type BroadcastChannelLike,
  HOST_PROTOCOL,
  type HostAddress,
  type InMemoryServerBackend,
  InMemorySyncHub,
  LeaderElectedPort,
  Model,
  type OpfsDirectoryHandleLike,
  type OpfsFileHandleLike,
  type PendingMutation,
  type SharedPortLike,
  SharedSyncbaseHost,
  SyncedStore,
  type SyncTransport,
  type RustWasmModule,
  type WebLocksLike,
  canRebindToHost,
  createInProcessHost,
  buildSchemaDescriptor,
  decodeRow,
  encodeRows,
  encodeWire,
  field,
  hostCompatKey,
  model,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { ServerEngine } from "../../client/test/server-engine.ts";
import { transportStore } from "../../client/test/transport-store.ts";
import { rid } from "../../client/test/rid.ts";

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
  const srv = new ServerEngine(schema);
  let seq = 0;
  const log: Array<{ seq: number; clientEventId: string | null; op: any }> = [];
  const backend: InMemoryServerBackend = {
    async submitMutations(_u, _g, mutations) {
      const events = [];
      for (const m of mutations) {
        seq++;
        const [ev] = await srv.applyServerBatch({ events: [{ seq, clientEventId: m.clientEventId, op: m.op }], rejected: [], headSeq: seq });
        log.push(ev!);
        events.push(ev!);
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

  const held = new Map<string, Array<{ resolve: () => void; reject: (err: unknown) => void }>>();
  const locks: WebLocksLike = {
    async request(name, optionsOrCb, maybeCb) {
      const opts = typeof optionsOrCb === "function" ? {} : optionsOrCb;
      const cb = typeof optionsOrCb === "function" ? optionsOrCb : maybeCb!;
      if (opts.signal?.aborted) throw new DOMException("Aborted", "AbortError");
      if (held.has(name)) {
        if (opts.ifAvailable) return cb(null);
        await new Promise<void>((resolve, reject) => {
          const entry = { resolve, reject };
          held.get(name)!.push(entry);
          opts.signal?.addEventListener(
            "abort",
            () => {
              const list = held.get(name);
              const idx = list ? list.indexOf(entry) : -1;
              if (idx >= 0) list!.splice(idx, 1);
              reject(new DOMException("Aborted", "AbortError"));
            },
            { once: true },
          );
        });
      } else {
        held.set(name, []);
      }
      try {
        return await cb({ name });
      } finally {
        const waiters = held.get(name) ?? [];
        const next = waiters.shift();
        if (next) next.resolve();
        else held.delete(name);
      }
    },
  };

  return { createChannel, locks, held };
}

describe("SharedWorker and Web-Locks leader hosts (1 Rust WASM + OPFS + 1 WS across tabs)", () => {
  // Host-backed tabs (RFC 0004 Phase 2b): the host runs the sync loop for both.
  test("two host-backed tabs share one Rust WASM instance, one upstream WS, live cross-tab sync, and OPFS SBSEG001 persistence", async () => {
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
      // Host-backed tabs: the host opens its engine with the app's schema (as `serveSyncbaseHost` does).
      schema,
      dbName: "multi-tab-db",
    });

    const [portA, hostPortA] = createPortPair();
    const [portB, hostPortB] = createPortPair();
    host.attachPort(hostPortA);
    host.attachPort(hostPortB);

    const storeA = new SyncedStore({ models: [Card], host: { connect: () => portA, dbName: "multi-tab-db", upstream: true }, userId: "alice" });
    const storeB = new SyncedStore({ models: [Card], host: { connect: () => portB, dbName: "multi-tab-db", upstream: true }, userId: "alice" });

    await storeA.connect();
    await storeB.connect();

    // ONE Rust WASM load and ONE upstream WebSocket connect across both tabs!
    expect(wasmLoads).toBe(1);
    expect(upstreamConnects).toBe(1);
    expect(storeA.persistenceBackend).toBe("host:opfs");
    // (Partial-load subscriptions are the host's union of its tabs' slices: `host-live.test.ts`.)
    void lastUpstreamSubs;

    // Write in Tab A -> reaches Tab B through the host and flushes real SBSEG001 segment to OPFS!
    const card = storeA.create(Card, { title: "Shared WASM card", boardId: "eng" }, { id: rid("c1") });
    await card.save();
    await Bun.sleep(0);
    expect((await storeB.load(Card, rid("c1")))?.title).toBe("Shared WASM card");

    await storeA.flushPersistence();
    const segFiles = Array.from(opfs.files.keys()).filter((k) => k.endsWith(".sbseg"));
    expect(segFiles.length).toBeGreaterThan(0);
    expect(opfs.files.has("syncbase-multi-tab-db/manifest.json")).toBe(true);

    // Closing both tabs disconnects the single upstream WebSocket cleanly!
    storeA.dispose();
    storeB.dispose();
    await Bun.sleep(0);
    expect(upstreamDisconnects).toBe(1);

    // Fresh SharedSyncbaseHost booting cold against the SAME OPFS restores `c1` from SBSEG001!
    const host2 = new SharedSyncbaseHost({
      loadWasm: () => wasm,
      opfsOptions: { getOpfsRoot: async () => opfs.root },
      transport: hub.createTransport(),
      schema,
      dbName: "multi-tab-db",
    });
    const [portC, hostPortC] = createPortPair();
    host2.attachPort(hostPortC);
    const storeC = new SyncedStore({ models: [Card], host: { connect: () => portC, dbName: "multi-tab-db", upstream: true }, userId: "alice" });
    expect((await storeC.load(Card, rid("c1")))?.title).toBe("Shared WASM card");
    storeC.dispose();
    host2.dispose();
  });

  /** Two builds of an app in one browser: each has a host of its own, on one replica, one lock and one server. */
  async function twoBuilds(dbName: string) {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();
    // The replica's lock and its channel, as one browser's workers share them.
    const env = createMultiTabEnv();
    const compat = hostCompatKey({ schemaVersion: 1, schema, protocol: HOST_PROTOCOL, commands: ["rename"] });
    const address = (build: string, opts: { buildTime?: number; compat?: string } = {}): HostAddress => ({
      url: `https://app.test/assets/worker-${build}.js`,
      name: `syncbase:${dbName}:${opts.compat ?? compat}`,
      module: true,
      protocol: HOST_PROTOCOL,
      compat: opts.compat ?? compat,
      ...(opts.buildTime !== undefined ? { buildTime: opts.buildTime } : {}),
    });
    const closed: string[] = [];
    // No idle flush: what another host finds in the replica, a hand-over wrote.
    const host = (build: string, opts: { buildTime?: number; compat?: string } = {}) =>
      new SharedSyncbaseHost({
        loadWasm: () => wasm,
        opfsOptions: { getOpfsRoot: async () => opfs.root, idleFlushMs: 0, databaseLock: { ...env, ackMs: 30 } },
        transport: hub.createTransport(),
        schema,
        dbName,
        worker: { close: () => closed.push(build), address: address(build, opts) },
      });
    const connect = (to: SharedSyncbaseHost) => {
      const [port, hostPort] = createPortPair();
      to.attachPort(hostPort);
      return port;
    };
    const tab = (of: SharedSyncbaseHost, onDatabaseHandedOver?: (to: HostAddress | null) => void) =>
      new SyncedStore({ models: [Card], host: { connect: () => connect(of), dbName, upstream: true }, userId: "alice", ...(onDatabaseHandedOver ? { onDatabaseHandedOver } : {}) });
    return { opfs, env, schema, compat, address, closed, host, connect, tab };
  }

  test("a tab on a new build takes the database from the old build's host, and the old build's tab goes on with the new host", async () => {
    const { opfs, address, closed, host, connect, tab } = await twoBuilds("builds-db");
    const oldBuild = host("1");
    const moved: Array<HostAddress | null> = [];
    // As `createBrowserSyncbase` does for a host it can talk to: connect to its worker.
    const oldTab: SyncedStore = tab(oldBuild, (to) => {
      moved.push(to);
      oldTab._rebindHost(connect(newBuild));
    });
    await oldTab.connect();
    await oldTab.create(Card, { title: "Written before the deploy", boardId: "eng" }, { id: rid("c1") }).save();
    expect(Array.from(opfs.files.keys()).some((k) => k.endsWith(".sbseg"))).toBe(false);

    // A tab on the next build: its worker is another one, which opens the same database.
    const newBuild = host("2");
    const newTab = tab(newBuild);
    expect(await newTab.restoreLocal()).toBe(true);
    expect((await newTab.load(Card, rid("c1")))?.title).toBe("Written before the deploy");
    expect(newTab.hostSyncStatus?.localDatabaseUnavailable).toBeUndefined();
    // The old build's host said where the database went, once, and ended its worker.
    expect([moved, closed, oldBuild.tabCount]).toEqual([[address("2")], ["1"], 0]);

    // The old build's tab was not reloaded: it reads and writes through the new build's host.
    await newTab.connect();
    await Bun.sleep(0);
    expect(newBuild.tabCount).toBe(2);
    expect((await oldTab.load(Card, rid("c1")))?.title).toBe("Written before the deploy");
    await oldTab.create(Card, { title: "Written by the old tab after", boardId: "eng" }, { id: rid("c2") }).save();
    await Bun.sleep(0);
    expect((await newTab.load(Card, rid("c2")))?.title).toBe("Written by the old tab after");
    expect(oldTab.hostSyncStatus?.databaseHandedOver).toBeUndefined();
    oldTab.dispose();
    newTab.dispose();
    newBuild.dispose();
  });

  test("a host that cannot get the database (a build that does not hand it over) loads from the server and saves nothing", async () => {
    const { opfs, env, host, tab } = await twoBuilds("kept-db");
    // A build from before hand-overs: it holds the replica's lock and answers no one.
    let letGo = () => {};
    void env.locks.request("syncbase-db:kept-db", () => new Promise<void>((resolve) => (letGo = resolve)));

    const newBuild = host("2");
    const newTab = tab(newBuild);
    // Not blocked: no replica to restore, and the server answers.
    expect(await newTab.restoreLocal()).toBe(false);
    await newTab.connect();
    expect(newTab.hostSyncStatus?.localDatabaseUnavailable).toBe(true);
    await newTab.create(Card, { title: "Sent to the server", boardId: "eng" }, { id: rid("c1") }).save();
    await newTab.flushPersistence();
    expect((await newTab.load(Card, rid("c1")))?.title).toBe("Sent to the server");
    // The other build's replica is not touched, and the timed-out lock request was aborted (no leaked waiter).
    expect([...opfs.files.keys()]).toEqual([]);
    expect(env.held.get("syncbase-db:kept-db")?.length).toBe(0);
    letGo();
    await Bun.sleep(0);
    // Releasing the old holder does not let the timed-out memory-only host steal the lock later.
    expect(env.held.has("syncbase-db:kept-db")).toBe(false);
    newTab.dispose();
    newBuild.dispose();
  });

  test("an older build cannot evict a newer build: the newer host keeps the lock and redirects the older build's tab", async () => {
    const { address, closed, host, connect, tab } = await twoBuilds("downgrade-db");
    const newBuild = host("2", { buildTime: 2_000 });
    const newTab = tab(newBuild);
    await newTab.connect();
    await newTab.create(Card, { title: "On newer build", boardId: "eng" }, { id: rid("c1") }).save();

    // A stale tab opens on an older build (smaller buildTime): it asks for the lock, is denied,
    // closes itself, and redirects its tab to the newer build's worker without disturbing newBuild.
    const oldBuild = host("1", { buildTime: 1_000 });
    const redirected: Array<HostAddress | null> = [];
    const staleTab: SyncedStore = tab(oldBuild, (to) => {
      redirected.push(to);
      staleTab._rebindHost(connect(newBuild));
    });
    await staleTab.restoreLocal().catch(() => {});
    await Bun.sleep(0);
    expect(redirected).toEqual([address("2", { buildTime: 2_000 })]);
    expect(closed).toEqual(["1"]);
    expect(newBuild.tabCount).toBe(2);
    expect((await staleTab.load(Card, rid("c1")))?.title).toBe("On newer build");

    staleTab.dispose();
    newTab.dispose();
    newBuild.dispose();
  });

  test("compatibility key distinguishes command names, schema, and protocol", () => {
    const schema = buildSchemaDescriptor([Card]);
    const a = hostCompatKey({ schemaVersion: 1, schema, protocol: HOST_PROTOCOL, commands: ["move", "bump"] });
    const b = hostCompatKey({ schemaVersion: 1, schema, protocol: HOST_PROTOCOL, commands: ["bump", "move"] });
    const added = hostCompatKey({ schemaVersion: 1, schema, protocol: HOST_PROTOCOL, commands: ["bump", "move", "archive"] });
    const bumpedProto = hostCompatKey({ schemaVersion: 1, schema, protocol: HOST_PROTOCOL + 1, commands: ["bump", "move"] });
    expect(a).toBe(b);
    expect(added).not.toBe(a);
    expect(bumpedProto).not.toBe(a);

    const name = `syncbase:db:${a}`;
    const same: HostAddress = { url: "https://app.test/w2.js", name, module: true, protocol: HOST_PROTOCOL, compat: a };
    const diffCmd: HostAddress = { url: "https://app.test/w2.js", name, module: true, protocol: HOST_PROTOCOL, compat: added };
    expect(canRebindToHost("shared-worker", name, a, same)).toBe(true);
    // Protocol 2 tabs expect a fields map instead of single-field previews.
    expect(canRebindToHost("shared-worker", name, a, { ...same, protocol: 2 })).toBe(false);
    expect(canRebindToHost("shared-worker", name, a, diffCmd)).toBe(false);
    expect(canRebindToHost("leader-tab", name, a, same)).toBe(false);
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
      schema,
      dbName: "presence-db",
    });
    const tab = async (clientId: string) => {
      const [port, hostPort] = createPortPair();
      host.attachPort(hostPort);
      // A host-backed tab; `client` is its port's client (closing the tab: `client.disconnect()`).
      const store = new SyncedStore({ models: [Card], host: { connect: () => port, dbName: "presence-db", upstream: true }, clientId, userId: "alice" });
      await store.connect();
      const client = { disconnect: () => (store as unknown as { _port: { disconnect(): void } })._port.disconnect() };
      return { store, client };
    };
    const tabA = await tab("tab-a");
    const tabB = await tab("tab-b");
    const remote = transportStore({ models: [Card], transport: hub.createTransport(), clientId: "remote", userId: "bob" });
    await remote.connect();
    const payload = (n: number) => new Uint8Array([n]);

    tabA.store.setAwareness("doc:1", payload(1));
    tabB.store.setAwareness("doc:1", payload(2));
    remote.setAwareness("doc:1", payload(3));
    await Bun.sleep(0);
    const present = (store: SyncedStore) => [...store.awareness("doc:1").keys()].sort();
    expect(present(tabA.store)).toEqual(["remote", "tab-a", "tab-b"]);
    expect(present(tabB.store)).toEqual(["remote", "tab-a", "tab-b"]);
    expect(present(remote)).toEqual(["remote", "tab-a", "tab-b"]);

    // The shared connection drops and comes back: remote peers lose both tabs, then see them again.
    upstream.disconnect();
    await Bun.sleep(0);
    expect(present(remote)).toEqual(["remote"]);
    expect(present(tabA.store)).toEqual(["tab-a", "tab-b"]);
    await upstream.connect({ clientId: "host", userId: "alice", syncGroups: [], lastSeq: 0, subscriptions: [] });
    await Bun.sleep(0);
    expect(present(remote)).toEqual(["remote", "tab-a", "tab-b"]);
    expect(present(tabA.store)).toEqual(["remote", "tab-a", "tab-b"]);

    // Tab A goes away without its store saying anything; the shared connection stays open for tab B.
    tabA.client.disconnect();
    await Bun.sleep(0);
    expect(present(tabB.store)).toEqual(["remote", "tab-b"]);
    expect(present(remote)).toEqual(["remote", "tab-b"]);

    // The last tab closes the connection: the server reports everything on it gone.
    tabB.client.disconnect();
    await Bun.sleep(0);
    expect(present(remote)).toEqual(["remote"]);
    remote.dispose();
  });

  test("a returning session starts from OPFS without an explicit flush: bootstrapped rows and cursor", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();

    // Someone else fills the workspace first, so this client's rows arrive through bootstrap.
    const seeder = transportStore({ models: [Card], transport: hub.createTransport(), userId: "seeder" });
    await seeder.connect();
    await seeder.create(Card, { title: "Seeded", boardId: "eng" }, { id: rid("seed-1") }).save();
    await Bun.sleep(5);

    const open = () => {
      const host = new SharedSyncbaseHost({
        loadWasm: () => wasm,
        opfsOptions: { getOpfsRoot: async () => opfs.root, idleFlushMs: 5 },
        transport: hub.createTransport(),
      });
      const [port, hostPort] = createPortPair();
      host.attachPort(hostPort);
      // A host-backed tab: the host restores and bootstraps its replica.
      const store = new SyncedStore({ models: [Card], host: { connect: () => port, dbName: "reopen-db", upstream: true }, userId: "alice" });
      return { host, store };
    };

    const first = open();
    expect(await first.store.restoreLocal()).toBe(false);
    await first.store.connect();
    expect((await first.store.load(Card, rid("seed-1")))?.title).toBe("Seeded");
    const head = first.store.headSeq;
    expect(head).toBeGreaterThan(0);
    // No flushPersistence() and no 40-batch threshold: the idle flush alone must leave a full replica.
    // The manifest is written last: with it, the rows and their cursor are saved.
    while (!opfs.files.get("syncbase-reopen-db/manifest.json")?.byteLength) await Bun.sleep(1);
    expect(Array.from(opfs.files.keys()).some((k) => k.endsWith(".sbseg"))).toBe(true);
    first.store.dispose();
    first.host.dispose();

    const second = open();
    expect(await second.store.restoreLocal()).toBe(true);
    // Readable before any network round trip, and resuming from the saved cursor rather than from zero.
    expect((await second.store.load(Card, rid("seed-1")))?.title).toBe("Seeded");
    expect(second.store.headSeq).toBe(head);
    await second.store.connect();
    expect((await second.store.load(Card, rid("seed-1")))?.title).toBe("Seeded");
    second.store.dispose();
    second.host.dispose();
    seeder.dispose();
  });

  test("rows loaded after a restore do not replace what the earlier session saved", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();

    const seeder = transportStore({ models: [Card], transport: hub.createTransport(), userId: "seeder" });
    await seeder.connect();
    await seeder.create(Card, { title: "Seeded", boardId: "eng" }, { id: rid("seed-1") }).save();
    await Bun.sleep(5);

    const open = () => {
      const host = new SharedSyncbaseHost({
        loadWasm: () => wasm,
        opfsOptions: { getOpfsRoot: async () => opfs.root, idleFlushMs: 5 },
        transport: hub.createTransport(),
        schema,
        dbName: "restore-then-load",
      });
      const [port, hostPort] = createPortPair();
      host.attachPort(hostPort);
      // A host-backed tab; a partial load is the host's own `hydrateRows` (its sync loop's).
      const store = new SyncedStore({ models: [Card], host: { connect: () => port, dbName: "restore-then-load", upstream: true }, userId: "alice" });
      const close = async () => {
        await store.flushPersistence();
        store.dispose();
        host.dispose();
      };
      return { host, store, close };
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
    const opfsHost = second.host.opfsHost!;
    const seeded = decodeRow(opfsHost.engine!.get("Card", rid("seed-1"))!);
    await opfsHost.hydrateRows(encodeRows([{ key: { model: "Card", id: "later-1" }, row: seeded }]), head);
    expect(second.store.headSeq).toBe(head);
    await second.close();

    const third = open();
    expect(await third.store.restoreLocal()).toBe(true);
    expect((await third.store.load(Card, rid("seed-1")))?.title).toBe("Seeded");
    expect((await third.store.load(Card, "later-1"))?.title).toBe("Seeded");
    await third.close();
    seeder.dispose();
  });

  test("a replica holding pre-v8 segments is wiped and bootstrapped again, keeping unsent writes", async () => {
    const wasm = await loadSyncbaseWasm();
    const schema = buildSchemaDescriptor([Card]);
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();

    const seeder = transportStore({ models: [Card], transport: hub.createTransport(), userId: "seeder" });
    await seeder.connect();
    await seeder.create(Card, { title: "Seeded", boardId: "eng" }, { id: rid("seed-1") }).save();
    await Bun.sleep(5);

    const open = () => {
      const host = new SharedSyncbaseHost({
        loadWasm: () => wasm,
        opfsOptions: { getOpfsRoot: async () => opfs.root, idleFlushMs: 5 },
        transport: hub.createTransport(),
        schema,
        dbName: "pre-v8",
      });
      const [port, hostPort] = createPortPair();
      host.attachPort(hostPort);
      const store = new SyncedStore({ models: [Card], host: { connect: () => port, dbName: "pre-v8", upstream: true }, userId: "alice" });
      const close = async () => {
        await store.flushPersistence();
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
      // Written by the host (its own queue, restored into its engine; section 6.5 of RFC 0004).
      { localSeq: 1, clientEventId: "offline-ev-1", op: { op: "put", model: "Card", id: rid("offline-1"), fields: { title: "Offline", boardId: "eng" }, syncGroups: [] }, host: true } as PendingMutation,
    ];
    opfs.files.set("syncbase-pre-v8/pending.sbw1", encodeWire(unsent));

    // An older build wrote the segments: the trailer names format v7.
    for (const k of segs) {
      const bytes = opfs.files.get(k)!.slice();
      new DataView(bytes.buffer).setUint32(bytes.byteLength - 32 + 16, 7, true);
      opfs.files.set(k, bytes);
    }

    // Session 2 opens (no "segment format v7 is no longer read" failure), starts from an empty
    // replica with the unsent write, bootstraps, and sends the write.
    const second = open();
    await second.store.restoreLocal();
    expect(second.store.headSeq).toBe(0);
    expect(Array.from(opfs.files.keys()).filter((k) => k.endsWith(".sbseg"))).toEqual([]);
    expect(opfs.files.get("syncbase-pre-v8/pending.sbw1")).toEqual(encodeWire(unsent));
    expect((await second.store.load(Card, rid("offline-1")))?.title).toBe("Offline");
    expect(second.store.pendingCount).toBe(1);
    await second.store.connect();
    await Bun.sleep(20);
    expect((await second.store.load(Card, rid("seed-1")))?.title).toBe("Seeded");
    expect(second.store.pendingCount).toBe(0);
    expect(seeder.get(Card, rid("offline-1"))?.title).toBe("Offline");
    await second.close();
    seeder.dispose();
  });

  test("Web-Locks leader election fallback (Android Chrome / mobile Safari) elects 1 leader and fails over seamlessly", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
    const hub = createTestHub();
    const opfs = createMemoryOpfsRoot();
    const env = createMultiTabEnv();

    // The leader tab's host: one Rust engine on the shared OPFS root and one upstream.
    let hostsOpened = 0;
    const openHost = () => {
      hostsOpened++;
      const h = createInProcessHost({
        models: [Card],
        wasm,
        transport: hub.createTransport(),
        dbName: "mobile-fallback",
        opfsOptions: { getOpfsRoot: async () => opfs.root, idleFlushMs: 5 },
      });
      return { connect: () => h.connect(), dispose: () => h.host.dispose() };
    };
    const tab = (port: LeaderElectedPort) =>
      new SyncedStore({ models: [Card], host: { connect: () => port, dbName: "mobile-fallback", upstream: true }, userId: "alice" });
    const leaderPort = () => new LeaderElectedPort({ channelName: "mobile-fallback", openHost, createChannel: env.createChannel, locks: env.locks });

    const port1 = leaderPort();
    await Bun.sleep(0);
    expect(port1.role).toBe("leader");
    expect(hostsOpened).toBe(1);

    const port2 = leaderPort();
    await Bun.sleep(0);
    expect(port2.role).toBe("follower");
    // The follower did NOT open a second host (and WebSocket)!
    expect(hostsOpened).toBe(1);

    const s1 = tab(port1);
    const s2 = tab(port2);
    await s1.connect();
    await s2.connect();

    await s1.create(Card, { title: "Before failover", boardId: "eng" }, { id: rid("m1") }).save();
    await Bun.sleep(0);
    expect((await s2.load(Card, rid("m1")))?.title).toBe("Before failover");

    // Leader tab closes -> the follower wins the Web Lock, opens the one host and every store rebinds.
    s1.dispose();
    port1.close();
    // Written while no host runs: the tab keeps it until the new host takes it.
    await s2.create(Card, { title: "During failover", boardId: "eng" }, { id: rid("m2") }).save();
    await Bun.sleep(0);
    expect(port2.role).toBe("leader");
    expect(hostsOpened).toBe(2);

    // The promoted tab keeps writing through its new single upstream.
    await s2.create(Card, { title: "After failover", boardId: "eng" }, { id: rid("m3") }).save();
    await Bun.sleep(0);
    expect((await s2.load(Card, rid("m2")))?.title).toBe("During failover");
    expect((await s2.load(Card, rid("m3")))?.title).toBe("After failover");
    expect(s2.pendingCount).toBe(0);

    // A tab attaching now reads every row, from before and after the failover, from the new host.
    const port3 = leaderPort();
    await Bun.sleep(0);
    expect(port3.role).toBe("follower");
    const s3 = tab(port3);
    await s3.connect();
    expect((await s3.load(Card, rid("m1")))?.title).toBe("Before failover");
    expect((await s3.load(Card, rid("m2")))?.title).toBe("During failover");
    expect((await s3.load(Card, rid("m3")))?.title).toBe("After failover");
    // And the server has the write made during the failover, once.
    const remote = transportStore({ models: [Card], transport: hub.createTransport(), userId: "bob" });
    await remote.connect();
    expect((await remote.load(Card, rid("m2")))?.title).toBe("During failover");
    expect(remote.all(Card).map((c) => c.id).sort()).toEqual([rid("m1"), rid("m2"), rid("m3")]);
    remote.dispose();
    s3.dispose();
    port3.close();
    s2.dispose();
    port2.close();
  });
});
