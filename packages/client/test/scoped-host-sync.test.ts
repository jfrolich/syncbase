import { test, expect } from "bun:test";
import { autorun } from "@syncbase/reactive";
import { setup, Session, Message, key, row, schema, wasm, say } from "./scoped-helpers.ts";
import { ScriptedServer, memoryOpfs } from "./scripted-server.ts";
import { decodeRow, encodeRows } from "../src/row-codec.ts";
import type { SyncTransport } from "../src/transport.ts";
import { rid } from "./rid.ts";

test("a cold room repairs after both its first snapshot and a trimmed delta", async () => {
  const { socket, store, host, wait } = await setup();
  const upstream: SyncTransport = socket;
  let boots = 0;
  const cursors: number[] = [];
  upstream.fetchBootstrap = async () => ({ headSeq: ++boots, rows: [] });
  upstream.fetchDelta = async after => {
    cursors.push(after);
    return { headSeq: 3, events: [], rejected: [], rebootstrapRequired: after === 1 };
  };
  upstream.connect = async params => { await params.repair!(params.syncGroups as string[], { headSeq: 3 }); };
  store.attachScope(key);
  await wait("live");
  expect(cursors).toEqual([1, 2]);
  expect(host.host.opfsHost!.scopeSeqs[key]).toBe(3);
  host.host.dispose();
});

test.each([["the room", false, 0], ["the room, with as many events as before", false, 899], ["the room, with more", false, 950], ["the room and its workspace", true, 0], ["both, with as many events as before", true, 899], ["both, with more", true, 950]])("a server that started over: %s", async (_, both, seq) => {
  const { store, wait, host, socket, transport } = await setup();
  const texts = () => store.query(Message).all().map((m) => m.text).sort();
  store.attachScope(key);
  await wait("live");
  const m = (await store.load(Message, row.id))!;
  texts();
  store.disconnect();
  await wait("detached");
  m.text = "unsent";
  await m.save();
  await store.create(Message, { sessionId: "a", text: "unsent too" }, { id: rid("own") }).save();
  // Its log has none of the replica's rows, also where it is as long as what the replica followed.
  const next = await setup(undefined, 2, 1, new ScriptedServer(wasm, schema), seq ? seq - 889 : 2);
  next.scope.seq = seq;
  next.scope.commit([{ op: { op: "put", model: "Message", id: rid("new"), fields: { sessionId: "a", text: "new" }, syncGroups: [] } }]);
  Object.assign(socket, { server: next.scope, fetchBootstrap: next.socket.fetchBootstrap });
  next.scope.transports.add(socket);
  if (both) {
    Object.assign(transport, { server: next.workspace });
    next.workspace.transports.add(transport);
  }
  await store.connect();
  await wait("live");
  expect(texts()).toEqual(["new", "unsent too"]);
  expect(next.scope.inbox.map((w) => w.op.id)).toEqual([row.id, rid("own")]);
  next.scope.commit([{ op: { op: "patch", model: "Message", id: rid("new"), fields: { text: "newer" } } }]);
  await wait("live");
  expect(texts()).toEqual(["newer", "unsent too"]);
  next.host.host.dispose();
  host.host.dispose();
});

test("detaching cancels the diagnostic HTTP probe after a failed scope upgrade", async () => {
  const { socket, store, host } = await setup();
  const upstream: SyncTransport = socket;
  const started = Promise.withResolvers<AbortSignal>();
  upstream.connect = async () => { throw new Error("upgrade failed"); };
  upstream.fetchDelta = async (_, __, options) => {
    const signal = options!.signal!;
    started.resolve(signal);
    return new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason)));
  };
  store.attachScope(key);
  const signal = await started.promise;
  host.host.dispose();
  expect(signal.aborted).toBeTrue();
});

test("crash after cursor removal reopens cold and replaces still-present rows", async () => {
  const root = memoryOpfs();
  const first = await setup(root);
  first.store.attachScope(key);
  await first.wait("live");
  await first.host.host.withEngine(h => h.forgetScope(key), { stepped: true });
  first.host.host.dispose();
  const next = await setup(root);
  expect((await next.store.load(Message, rid("m")))?.text).toBe("initial");
  next.scope.commit([{ op: { ...row, op: "delete" } }]);
  next.store.attachScope(key);
  await next.wait("live");
  expect(next.socket.calls.bootstrap).toBe(1);
  expect(await next.store.load(Message, rid("m"))).toBeUndefined();
  next.host.host.dispose();
});

test("a replica saved in another layout is replaced from snapshots and keeps its pending edit", async () => {
  const root = memoryOpfs();
  const first = await setup(root);
  first.store.attachScope(key);
  await first.wait("live");
  await first.host.host.withEngine(h => h.flushL0(), { stepped: true });
  const message = (await first.store.load(Message, rid("m")))!;
  message.text = "pending";
  await message.save();
  await first.settle();
  first.host.host.dispose();
  const dir = await root.getDirectoryHandle("syncbase-scopes");
  for (const name of ["manifest.json", "manifest.json.bak"]) {
    const file = await dir.getFileHandle(name);
    const manifest = JSON.parse(new TextDecoder().decode(await (await file.getFile!()).arrayBuffer()));
    const writer = await file.createWritable!();
    await writer.write(new TextEncoder().encode(JSON.stringify({ ...manifest, format: manifest.format - 1 })));
    await writer.close();
  }
  first.scope.inbox.length = 0;
  const next = await setup(root, 2, 1, first.scope);
  next.store.attachScope(key);
  await next.wait("live");
  expect([next.transport.calls.bootstrap, next.socket.calls.bootstrap]).toEqual([1, 1]);
  expect((await next.store.load(Message, rid("m")))?.text).toBe("pending");
  expect(next.scope.inbox.map(m => m.scopeKey)).toEqual([key]);
  next.host.host.dispose();
});

test("optimistic delete survives migration and a snapshot that omits the hidden row", async () => {
  const root = memoryOpfs();
  const first = await setup(root);
  first.store.attachScope(key);
  await first.wait("live");
  await first.host.host.withEngine(h => h.flushL0(), { stepped: true });
  await (await first.store.load(Message, rid("m")))!.delete();
  await first.settle();
  await first.host.host.withEngine(h => h.forgetScope(key), { stepped: true });
  first.host.host.dispose();
  const next = await setup(root, 2, 2);
  expect(next.host.host.opfsHost?.openedReplica?.outcome).toBe("migrated");
  next.store.attachScope(key);
  await next.wait("live");
  expect(next.workspace.inbox).toBeEmpty();
  expect(next.scope.inbox[0]?.scopeKey).toBe(key);
  await next.host.host.withEngine(h => h.replaceScopeConfirmed(key, encodeRows([]), 2), { stepped: true });
  next.scope.process(() => "reject");
  await next.settle();
  expect(await next.store.load(Message, rid("m"))).toBeUndefined();
  next.host.host.dispose();
});

test("workspace 10, scope 900 and intervening 901, workspace 11, detached parent purge", async () => {
  const { workspace, scope, socket, store, host, wait, settle, transport } = await setup();
  const boot = socket.fetchBootstrap.bind(socket);
  socket.fetchBootstrap = async groups => {
    const snapshot = await boot(groups);
    scope.commit([{ op: { op: "patch", ...row, fields: { text: "intervening" } } }]);
    return snapshot;
  };
  const offline = store.attachScope("session:b");
  const detach = store.attachScope(key);
  await wait("live");
  workspace.commit([{ op: { op: "patch", model: "Session", id: "a", fields: { title: "eleven" } } }]);
  await settle();
  expect((await store.load(Session, "a"))?.title).toBe("eleven");
  expect((await store.load(Message, rid("m")))?.text).toBe("intervening");
  expect(transport.calls.partial).toBe(0);
  detach(); offline();
  await wait("detached");
  workspace.commit([{ op: { op: "delete", model: "Session", id: "a" } }]);
  await wait("revoked");
  expect(await store.load(Message, rid("m"))).toBeUndefined();
  host.host.dispose();
});

test.each(["revoke", "reconnect"])("a room whose rows went with a lost group loads them again, for the group its parent moved to (%s)", async (how) => {
  const { workspace, socket, store, transport, wait, settle, host } = await setup(undefined, undefined, undefined, undefined, undefined, ["g1", "g2"]);
  const move = (group: string) => workspace.commit([{ op: { op: "patch", model: "Session", id: "a", fields: {}, syncGroups: [group] } }]);
  // The server stamps a room's rows with the groups of the parent.
  const load = socket.fetchBootstrap;
  socket.fetchBootstrap = async (groups) => {
    const boot = await load(groups);
    return { ...boot, rows: boot.rows.map((r) => ({ ...r, row: { ...r.row, syncGroups: workspace.row({ model: "Session", id: "a" })!.syncGroups } })) };
  };
  move("g1");
  store.attachScope(key);
  await wait("live");
  move("g2");
  await settle();
  if (how === "revoke") transport.revoke(["g1"]);
  else {
    transport.drop();
    workspace.access = new Set(["g2"]);
    transport.restore();
  }
  await settle();
  await wait("live");
  expect((await store.load(Message, row.id))?.text).toBe("initial");
  host.host.dispose();
});

test("a room stays closed after the server ended the user's connections, and the workspace comes back", async () => {
  const { store, socket, transport, wait, settle, host } = await setup();
  store.attachScope(key);
  await wait("live");
  const { connect } = transport.calls;
  // The room's own `scope_revoked` can arrive later than this.
  transport.revoke("all");
  await wait("revoked");
  await settle();
  expect([transport.connected, transport.calls.connect, socket.calls.connect]).toEqual([true, connect + 1, 1]);
  expect(store.scopeStatus(key).state).toBe("revoked");
  host.host.dispose();
});

test("a clear also forgets which rooms the user opened", async () => {
  const root = memoryOpfs();
  const { store, wait, settle, host } = await setup(root);
  const files = root as unknown as { keys(): string[]; get(k: string): Uint8Array };
  const saved = () => files.keys().filter((k) => k.includes("manifest.json")).map((k) => new TextDecoder().decode(files.get(k))).join("");
  const leave = store.attachScope(key);
  await wait("live");
  leave();
  await wait("detached");
  await store.flushPersistence();
  expect(saved()).toContain(key);
  await store.clearPersistence();
  await store.connect();
  await settle();
  await store.flushPersistence();
  expect(saved()).not.toContain(key);
  host.host.dispose();
});

test("a clear closes the rooms of the tabs: they open again only for a tab the app connects, also one opened meanwhile", async () => {
  const root = memoryOpfs(), files = root as unknown as { keys(): string[]; get(k: string): Uint8Array };
  const { store, tab, socket, wait, settle, host } = await setup(root);
  const stale = tab();
  await stale.connect();
  const leave = stale.attachScope(key);
  store.attachScope("session:b");
  await wait("live");
  const { connect } = socket.calls;
  await store.clearPersistence();
  await store.connect();
  await settle();
  expect([Object.keys(store.hostSyncStatus!.scopes), socket.calls.connect]).toEqual([["session:b"], connect]);
  leave();
  await settle();
  await store.flushPersistence();
  const saved = files.keys().filter((k) => k.includes("manifest.json")).map((k) => new TextDecoder().decode(files.get(k))).join("");
  expect(saved).not.toContain(key);
  // Refused until it connects.
  stale.attachScope(key);
  await settle();
  expect(socket.calls.connect).toBe(connect);
  await stale.connect();
  await wait("live");
  host.host.dispose();
});

test("one collection lease covers load + watcher and a detached cache can be evicted", async () => {
  const { store, socket, host, wait, settle } = await setup(undefined, 0);
  const col = store.where(Message, "sessionId", "a");
  const loading = col.load();
  const stop = autorun(() => { try { void col.items; } catch (e) { if (!(e instanceof Promise)) throw e; } });
  expect((await loading).map(m => m.id)).toEqual([rid("m")]);
  expect(socket.calls.connect).toBe(1);
  stop();
  await wait("detached");
  await settle();
  expect(socket.connected).toBeFalse();
  expect(await store.load(Message, rid("m"))).toBeUndefined();
  host.host.dispose();
});

test("a reader waits while its room fails and is retried; load() rejects; leaving stops the retries", async () => {
  const { store, socket, host, wait } = await setup();
  const boot = socket.fetchBootstrap!;
  let failing = true;
  socket.fetchBootstrap = async (...args) => {
    if (failing) throw new Error("boom");
    return boot(...args);
  };
  const col = store.where(Message, "sessionId", "a");
  let runs = 0;
  let seen: string[] | Promise<unknown> = [];
  const stop = autorun(() => {
    // Stops a runaway reader, so a regression fails here instead of hanging.
    if (++runs > 50) return;
    try { seen = col.items.map(m => m.text); } catch (e) { seen = e as Promise<unknown>; }
  });
  await expect(col.load()).rejects.toThrow("boom");
  expect(store.scopeStatus(key).state).toBe("error");
  expect(Bun.peek.status(seen as unknown as Promise<unknown>)).toBe("pending");
  failing = false;
  await Bun.sleep(260); // the host's first retry delay
  await wait("live");
  expect(seen).toEqual(["initial"]);
  expect(runs).toBeLessThan(20);
  socket.drop();
  await wait("error");
  expect(Bun.peek.status(seen as unknown as Promise<unknown>)).toBe("pending");
  stop();
  await wait("detached");
  host.host.dispose();
});

test("a room stays open between a suspended read and the view that then watches it", async () => {
  const { store, socket, host, wait, settle } = await setup();
  const col = store.where(Message, "sessionId", "a");
  let suspended: unknown;
  try { void col.items; } catch (e) { suspended = e; }
  await suspended;
  await settle();
  expect(col.items.map(m => m.text)).toEqual(["initial"]);
  const stop = autorun(() => col.track());
  expect(socket.calls.connect).toBe(1);
  stop();
  await wait("detached");
  host.host.dispose();
});

test("a watched collection settles empty without suspending again after revocation", async () => {
  const { store, workspace, host, wait } = await setup();
  const col = store.where(Message, "sessionId", "a");
  const stop = autorun(() => col.track());
  await wait("live");
  expect(await col.load()).toHaveLength(1);
  workspace.commit([{ op: { op: "delete", model: "Session", id: "a" } }]);
  await wait("revoked");
  expect(col.items).toEqual([]);
  expect(col.count).toBe(0);
  expect(col.hasMore).toBeFalse();
  stop();
  host.host.dispose();
});

test("row versions reject late relays across restart and a multi-row terminal command", async () => {
  const root = memoryOpfs();
  const first = await setup(root);
  first.store.attachScope(key);
  await first.wait("live");
  const m = (await first.store.load(Message, rid("m")))!;
  // The workspace clock runs ahead of the room before the next room patch.
  first.workspace.seq = 1500;
  first.workspace.commit([{ op: { op: "patch", model: "Session", id: "a", fields: { title: "ahead" } } }]);
  await first.settle();
  expect(first.host.host.opfsHost!.workspaceCursor).toBe(1501);
  first.scope.commit([{ op: { op: "patch", ...row, fields: { text: "final" } } }]);
  await first.settle();
  first.stream(99, "late");
  await first.settle();
  expect(m.text).toBe("final");
  first.stream(1, "fresh", 901);
  await first.settle();
  expect(m.text).toBe("fresh");
  first.host.host.dispose();
  const next = await setup(root, 2, 1, first.scope);
  next.store.attachScope(key);
  await next.wait("live");
  const reopened = (await next.store.load(Message, rid("m")))!;
  next.stream(100, "still late");
  await next.settle();
  expect(reopened.text).toBe("final");
  next.stream(7, "prior", 901);
  next.stream(1, "new", 901, 2);
  next.stream(8, "stale", 901);
  next.stream(1, "duplicate", 901, 2);
  next.stream(2, "future", 902, 2);
  await next.settle();
  expect(reopened.text).toBe("new");
  const other = { model: "Message", id: "second" };
  next.scope.commit([{ op: { op: "batch", ...other, ops: [
    { op: "put", ...other, fields: { sessionId: "a" }, syncGroups: [] }, { op: "patch", ...row, fields: { text: "done" } },
  ] } }]);
  await next.settle();
  expect(reopened.text).toBe("done");
  next.host.host.dispose();
  const last = await setup(root, 2, 1, next.scope);
  last.store.attachScope(key);
  await last.wait("live");
  const final = (await last.store.load(Message, rid("m")))!;
  last.stream(102, "late second", 901, 3);
  await last.settle();
  expect(final.text).toBe("done");
  last.host.host.dispose();
});

test("stream values ignore stale frames, yield to optimistic edits and clear on confirmation or detach", async () => {
  const { store, scope, stream, host, wait, settle } = await setup();
  const detach = store.attachScope(key);
  await wait("live");
  const message = (await store.load(Message, rid("m")))!;
  stream(2, "two"); stream(1, "one");
  await settle();
  expect(message.text).toBe("two");
  scope.commit([{ op: { op: "patch", ...row, fields: { text: "durable" } } }]);
  await settle();
  expect(message.text).toBe("durable");
  stream(3, "discard", 901);
  detach();
  await wait("detached");
  expect(message.text).toBe("durable");
  store.attachScope(key);
  await wait("live");
  message.text = "mine";
  await message.save();
  await settle();
  stream(4, "peer", 901);
  await settle();
  expect(message.text).toBe("mine");
  expect(scope.inbox[0]?.scopeKey).toBe(key);
  host.host.dispose();
});

test("rebootstrap rebases a named overlay, promotion and optimistic delete retain the source", async () => {
  const { store, scope, socket, host, wait, settle } = await setup();
  const detach = store.attachScope(key);
  await wait("live");
  await store.load(Message, rid("m"));
  store.createOverlay("draft");
  await store.applyLocalToOverlay("draft", { op: "patch", ...row, fields: { text: "draft" } });
  detach();
  await wait("detached");
  scope.commit([{ op: { op: "patch", ...row, fields: { text: "base" } } }]);
  scope.trimmedBelow = scope.seq;
  store.attachScope(key);
  await wait("live");
  expect(socket.calls.bootstrap).toBe(2);
  await store.promoteOverlay("draft");
  await settle();
  expect(store.get(Message, rid("m"))?.text).toBe("draft");
  await store.get(Message, rid("m"))!.delete();
  await settle();
  expect(scope.inbox.map(w => w.scopeKey)).toEqual([key, key]);
  host.host.dispose();
});

test("a row looked up while its room loads shows once the room is live", async () => {
  const { store, socket, host, wait } = await setup();
  const boot = socket.fetchBootstrap.bind(socket);
  const loaded = Promise.withResolvers<void>();
  socket.fetchBootstrap = async groups => { await loaded.promise; return boot(groups); };
  store.attachScope(key);
  await wait("bootstrapping");
  const seen: unknown[] = [];
  const stop = autorun(() => { seen.push(store.get(Message, rid("m"))?.text); });
  loaded.resolve();
  await wait("live");
  expect(store.get(Message, rid("m"))?.text).toBe("initial");
  expect(seen.at(-1)).toBe("initial");
  stop();
  host.host.dispose();
});

test("a command names the room of a row the tab does not hold", async () => {
  const { store, scope, host, wait, settle } = await setup();
  store.attachScope(key);
  await wait("live");
  await expect(store.runCommand(say, rid("m"), "lost")).rejects.toThrow("scope field sessionId");
  await store.runCommand(say, rid("m"), "said", { scopeKey: key });
  await settle();
  expect(scope.inbox.map(w => w.scopeKey)).toEqual([key]);
  scope.process();
  await settle();
  expect(scope.field("Message", rid("m"), "text")).toBe("said");
  expect((await store.load(Message, rid("m")))?.text).toBe("said");
  await expect(store.runCommand(say, rid("m"), "lost", { scopeKey: "session:b" })).rejects.toThrow("is not in session:b");
  host.host.dispose();
});
