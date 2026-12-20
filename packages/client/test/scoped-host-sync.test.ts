import { test, expect } from "bun:test";
import { autorun } from "@syncbase/reactive";
import { setup, Session, Message, key, row } from "./scoped-helpers.ts";
import { memoryOpfs } from "./scripted-server.ts";
import { decodeRow, encodeRows } from "../src/row-codec.ts";
import type { SyncTransport } from "../src/transport.ts";

test("a cold room repairs after both its first snapshot and a trimmed delta", async () => {
  const { socket, store, host, wait } = await setup();
  const upstream: SyncTransport = socket;
  Object.assign(upstream, { repairsOnConnect: true });
  let boots = 0;
  const cursors: number[] = [];
  upstream.fetchBootstrap = async () => ({ headSeq: ++boots, rows: [] });
  upstream.fetchDelta = async after => {
    cursors.push(after);
    return { headSeq: 3, events: [], rejected: [], rebootstrapRequired: after === 1 };
  };
  upstream.connect = async params => { await params.repair!({ headSeq: 3 }); };
  store.attachScope(key);
  await wait("live");
  expect(cursors).toEqual([1, 2]);
  expect(host.host.opfsHost!.scopeSeqs[key]).toBe(3);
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
  expect((await next.store.load(Message, "m"))?.text).toBe("initial");
  next.scope.commit([{ op: { ...row, op: "delete" } }]);
  next.store.attachScope(key);
  await next.wait("live");
  expect(next.socket.calls.bootstrap).toBe(1);
  expect(await next.store.load(Message, "m")).toBeUndefined();
  next.host.host.dispose();
});

test.each([1500, 1600])("legacy room clocks are replaced once with a pending edit at workspace %i", async workspaceSeq => {
  const root = memoryOpfs();
  const first = await setup(root, 2, 1, undefined, workspaceSeq);
  first.store.attachScope(key);
  await first.wait("live");
  first.scope.commit([{ op: { op: "patch", ...row, fields: { text: "before" } } }]);
  await first.settle();
  const message = (await first.store.load(Message, "m"))!;
  // main stored the update at room 901 as a write above the workspace's 1500.
  await first.host.host.withEngine(async h => {
    const old = decodeRow(h.engine!.getConfirmed!(row.model, row.id)!);
    old.fields.text!.seq = old.updatedSeq = 1501;
    await h.replaceScopeConfirmed(key, encodeRows([{ key: row, row: old }]));
    await h.flushL0();
  }, { stepped: true });
  message.text = "pending";
  await message.save();
  await first.settle();
  first.host.host.dispose();
  const dir = await root.getDirectoryHandle("syncbase-scopes");
  for (const name of ["manifest.json", "manifest.json.bak"]) {
    const file = await dir.getFileHandle(name);
    const manifest = JSON.parse(new TextDecoder().decode(await (await file.getFile!()).arrayBuffer()));
    expect(manifest.scopeSeqs[key]).toBe(901);
    delete manifest.sourceClockVersion;
    const writer = await file.createWritable!();
    await writer.write(new TextEncoder().encode(JSON.stringify(manifest)));
    await writer.close();
  }
  first.scope.inbox.length = 0;
  first.scope.commit([{ op: { op: "patch", ...row, fields: { text: "after" } } }]);
  const next = await setup(root, 2, 1, first.scope, workspaceSeq);
  next.store.attachScope(key);
  await next.wait("live");
  // A workspace that has since caught up needs only the room replaced.
  expect(next.transport.calls.bootstrap).toBe(workspaceSeq < 1501 ? 1 : 0);
  expect(next.socket.calls.bootstrap).toBe(1);
  expect(next.scope.inbox[0]?.scopeKey).toBe(key);
  expect((await next.store.load(Message, "m"))?.text).toBe("pending");
  next.scope.process(() => "reject");
  await next.settle();
  expect((await next.store.load(Message, "m"))?.text).toBe("after");
  expect(next.host.host.opfsHost!.scopeSeqs[key]).toBe(902);
  await next.host.host.withEngine(h => h.flushL0(), { stepped: true });
  next.host.host.dispose();
  const last = await setup(root, 2, 1, first.scope, workspaceSeq);
  last.store.attachScope(key);
  await last.wait("live");
  expect(last.socket.calls.bootstrap).toBe(0);
  expect((await last.store.load(Message, "m"))?.text).toBe("after");
  last.host.host.dispose();
});

test("optimistic delete survives migration and a snapshot that omits the hidden row", async () => {
  const root = memoryOpfs();
  const first = await setup(root);
  first.store.attachScope(key);
  await first.wait("live");
  await first.host.host.withEngine(h => h.flushL0(), { stepped: true });
  await (await first.store.load(Message, "m"))!.delete();
  await first.settle();
  await first.host.host.withEngine(h => h.forgetScope(key), { stepped: true });
  first.host.host.dispose();
  const next = await setup(root, 2, 2);
  expect(next.host.host.opfsHost?.openedReplica?.outcome).toBe("migrated");
  next.store.attachScope(key);
  await next.wait("live");
  expect(next.workspace.inbox).toBeEmpty();
  expect(next.scope.inbox[0]?.scopeKey).toBe(key);
  await next.host.host.withEngine(h => h.replaceScopeConfirmed(key, encodeRows([])), { stepped: true });
  next.scope.process(() => "reject");
  await next.settle();
  expect(await next.store.load(Message, "m")).toBeUndefined();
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
  expect((await store.load(Message, "m"))?.text).toBe("intervening");
  expect(transport.calls.partial).toBe(0);
  detach(); offline();
  await wait("detached");
  workspace.commit([{ op: { op: "delete", model: "Session", id: "a" } }]);
  await wait("revoked");
  expect(await store.load(Message, "m")).toBeUndefined();
  host.host.dispose();
});

test("one collection lease covers load + watcher and a detached cache can be evicted", async () => {
  const { store, socket, host, wait, settle } = await setup(undefined, 0);
  const col = store.where(Message, "sessionId", "a");
  const loading = col.load();
  const stop = autorun(() => { try { void col.items; } catch (e) { if (!(e instanceof Promise)) throw e; } });
  expect((await loading).map(m => m.id)).toEqual(["m"]);
  expect(socket.calls.connect).toBe(1);
  stop();
  await wait("detached");
  await settle();
  expect(socket.connected).toBeFalse();
  expect(await store.load(Message, "m")).toBeUndefined();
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
  const m = (await first.store.load(Message, "m"))!;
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
  const reopened = (await next.store.load(Message, "m"))!;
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
  const final = (await last.store.load(Message, "m"))!;
  last.stream(102, "late second", 901, 3);
  await last.settle();
  expect(final.text).toBe("done");
  last.host.host.dispose();
});

test("stream values ignore stale frames, yield to optimistic edits and clear on confirmation or detach", async () => {
  const { store, scope, stream, host, wait, settle } = await setup();
  const detach = store.attachScope(key);
  await wait("live");
  const message = (await store.load(Message, "m"))!;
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
  await store.load(Message, "m");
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
  expect(store.get(Message, "m")?.text).toBe("draft");
  await store.get(Message, "m")!.delete();
  await settle();
  expect(scope.inbox.map(w => w.scopeKey)).toEqual([key, key]);
  host.host.dispose();
});
