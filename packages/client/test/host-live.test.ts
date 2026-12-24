import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import { ScriptedServer, memoryOpfs } from "./scripted-server.ts";
import {
  type LiveHostClient,
  type MutationOp,
  type PendingMutation,
  type QuerySpec,
  type RowState,
  type RustWasmModule,
  Model,
  buildSchemaDescriptor,
  createInProcessHost,
  defineCommand,
  field,
  model,
  opToRustJson,
  rowStateToRustJson,
} from "../src/index.ts";
import { rid } from "./rid.ts";

@model({ name: "Issue", loadStrategy: "instant" })
class Issue extends Model {
  @field({ fullText: true }) accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
  @field({ type: "number", indexed: true }) accessor prio = 0;
  @field() accessor note = "";
}

const schema = buildSchemaDescriptor([Issue]);

const prioOf = (row: RowState | null) => Number((row?.fields.prio as { value?: unknown } | undefined)?.value ?? 0);
const bump = defineCommand<number>({
  name: "bump",
  model: "Issue",
  apply: ({ model, id, current, payload }) =>
    current && current.deletedAt === null ? [{ op: "patch", model, id, fields: { prio: (prioOf(current) + payload) % 4 } }] : [],
});
const commands = [bump];
const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

function defaultPending(e: { pendingMutations?(): string }): string[] {
  return (JSON.parse(e.pendingMutations!()) as Array<{ clientEventId: string }>).map((p) => p.clientEventId).sort();
}

describe("engine host live queries: protocol", () => {
  test("a row is sent to a tab once per version; results carry ids", async () => {
    const h = createInProcessHost({ schema, wasm, dbName: "proto", opfsOptions: { getOpfsRoot: async () => null } });
    const tab = h.connectClient();
    const sub = tab.subscribe({ spec: { model: "Issue", sort: [{ field: "prio" }] } as QuerySpec, mode: "rows" });
    await h.settled();
    expect(tab.result(sub)?.ids ?? []).toEqual([]);
    const e = h.host.opfsHost!.engine!;
    e.applyServerBatch(JSON.stringify({ events: [1, 2].map((n) => ({ seq: n, clientEventId: null, op: opToRustJson({ op: "put", model: "Issue", id: rid(`i${n}`), fields: { title: "rust", status: "todo", prio: n, note: "x" }, syncGroups: [] } as MutationOp) })), rejected: [], headSeq: 2 }));
    tab.mutate({ op: "patch", model: "Issue", id: rid("i1"), fields: { note: "y" } } as MutationOp, { clientEventId: "p1" });
    await h.settled();
    expect(tab.result(sub)?.ids).toEqual([rid("i1"), rid("i2")]);
    expect(tab.row("Issue", rid("i1"))?.fields.note).toMatchObject({ value: "y" });
    expect(tab.appliedLocalSeq).toBe(1);
    const before = tab.updates;
    // A write that changes nothing the tab holds or subscribes to sends nothing.
    e.applyServerBatch(JSON.stringify({ events: [{ seq: 3, clientEventId: null, op: opToRustJson({ op: "put", model: "Issue", id: "zz", fields: { title: "x", status: "done", prio: 9, note: "x" }, syncGroups: ["g:9"] } as MutationOp) }], rejected: [], headSeq: 3 }));
    tab.mutate({ op: "patch", model: "Issue", id: rid("i1"), fields: { note: "y" } } as MutationOp, { clientEventId: "p1" });
    await h.settled();
    // The re-sent write (same clientEventId) is acknowledged, not applied twice.
    expect(JSON.parse(e.pendingMutations!()).length).toBe(1);
    expect(tab.appliedLocalSeq).toBe(2);
    expect(tab.updates).toBe(before + 1);
    // A reject from the server reaches the writing tab with its localSeq.
    e.applyServerBatch(JSON.stringify({ events: [], rejected: [{ clientEventId: "p1", reason: "nope" }], headSeq: 3 }));
    await h.settled();
    expect(tab.rejects).toEqual([{ localSeq: 1, clientEventId: "p1", error: "nope" }]);
    expect(tab.row("Issue", rid("i1"))?.fields.note).toMatchObject({ value: "x" });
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
    const put = { op: "put", model: "Issue", id: rid("i1"), fields: { title: "rust", status: "todo", prio: 1, note: "x" }, syncGroups: [] } as MutationOp;
    const batch = (events: Array<[number, string | null, MutationOp]>, head: number) =>
      JSON.stringify({ events: events.map(([seq, cid, op]) => ({ seq, clientEventId: cid, op: opToRustJson(op) })), rejected: [], headSeq: head });
    const pending = (h: ReturnType<typeof open>) => defaultPending(h.host.opfsHost!.engine!);
    const field = (t: LiveHostClient, f: string) => (t.row("Issue", rid("i1"))?.fields[f] as { value?: unknown } | undefined)?.value;

    const up1 = upstream();
    const h1 = open(up1);
    up1.set("connected");
    const a = h1.connectClient();
    a.subscribe({ spec: { model: "Issue" } as QuerySpec, mode: "rows" });
    await h1.settled();
    h1.host.opfsHost!.engine!.applyServerBatch(batch([[1, null, put]], 1));
    a.mutate({ op: "patch", model: "Issue", id: rid("i1"), fields: { note: "y" } } as MutationOp, { clientEventId: "p1" });
    a.mutate({ op: "command", name: "bump", model: "Issue", id: rid("i1"), payload: 2 } as MutationOp, { clientEventId: "p2" });
    await h1.settled();
    expect(a.appliedLocalSeq).toBe(2);
    // The host is durable: the tab keeps no re-send list.
    expect(a.unconfirmedWrites).toBe(0);
    expect(field(a, "prio")).toBe(3);
    // Upstream gets each write once, as the tab wrote it (not the engine's JSON).
    expect(up1.sent).toEqual([
      { localSeq: 1, clientEventId: "p1", op: { op: "patch", model: "Issue", id: rid("i1"), fields: { note: "y" } } },
      { localSeq: 2, clientEventId: "p2", op: { op: "command", name: "bump", model: "Issue", id: rid("i1"), payload: 2 } },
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
    h2.host.opfsHost!.engine!.applyServerBatch(batch([[2, null, { op: "patch", model: "Issue", id: rid("i1"), fields: { prio: 2 } } as MutationOp]], 2));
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
          [3, "p1", { op: "patch", model: "Issue", id: rid("i1"), fields: { note: "y" } } as MutationOp],
          [4, "p2", { op: "command", name: "bump", model: "Issue", id: rid("i1"), payload: 2 } as MutationOp],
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

  test("server-only commands queue offline and the authoritative reply replaces their preview", async () => {
    const set = defineCommand<number>({ name: "set", model: "Issue", serverOnly: true,
      preview: ({ model, id, payload }) => [{ model, id, op: "patch", fields: { prio: payload } }] });
    const silent = defineCommand({ name: "silent", model: "Issue", serverOnly: true });
    const server = new ScriptedServer(wasm, schema);
    const transport = server.transport();
    const h = createInProcessHost({ schema, wasm, transport, dbName: "server-only", commands: [set, silent], opfsOptions: { getOpfsRoot: async () => null } });
    const tab = h.connectClient();
    tab.subscribe({ spec: { model: "Issue" }, mode: "rows" });
    await h.settled();
    const engine = h.host.opfsHost!.engine!;
    const put = (prio: number): MutationOp => ({ op: "put", model: "Issue", id: rid("i"), fields: { prio }, syncGroups: [] });
    server.commit([{ op: put(1) }]);
    engine.applyServerBatch(JSON.stringify({ events: [{ seq: 1, op: opToRustJson(put(1)) }], headSeq: 1, rejected: [] }));
    for (const { name } of [set, silent]) tab.mutate({ op: "command", name, model: "Issue", id: rid("i"), payload: 7 }, { clientEventId: name });
    await h.settled();
    expect(defaultPending(engine)).toEqual(["set", "silent"]);
    expect(prioOf(tab.row("Issue", rid("i")) ?? null)).toBe(7);
    await h.host.sync.connect("tab", { userId: "u", clientId: "c", syncGroups: [], schemaVersion: 1 });
    server.commit([{ op: put(4) }]);
    transport.ack("set");
    transport.ack("silent");
    await h.settled();
    expect(defaultPending(engine)).toEqual([]);
    expect(prioOf(tab.row("Issue", rid("i")) ?? null)).toBe(4);
    h.host.dispose();
  });

  test("the host rejects a command it does not know and every write the server would refuse", async () => {
    // Returns the ops it is given.
    const run = defineCommand<string>({ name: "run", model: "Issue", apply: ({ payload }) => JSON.parse(payload) as MutationOp[] });
    const issue = schema.models.Issue!;
    const withDocument = { ...schema, models: { Issue: { ...issue, fields: [...issue.fields, { name: "body", fieldType: "crdt" as const, indexed: false, lazy: false }] } } };
    const h = createInProcessHost({ schema: withDocument, wasm, dbName: "refused", commands: [run], opfsOptions: { getOpfsRoot: async () => null } });
    const tab = h.connectClient();
    const sub = tab.subscribe({ spec: { model: "Issue" } as QuerySpec, mode: "rows" });
    tab.mutate({ op: "put", model: "Issue", id: rid("i1"), fields: { title: "kept" }, syncGroups: [] }, { clientEventId: "ok" });
    const command = (name: string, payload: string): MutationOp => ({ op: "command", name, model: "Issue", id: rid("i1"), payload });
    const badId: MutationOp = { op: "put", model: "Issue", id: "short", fields: { title: "x" }, syncGroups: [] };
    const erase: MutationOp = { op: "patch", model: "Issue", id: rid("i1"), fields: { title: "lost", body: null } };
    const refused: Array<[MutationOp, string]> = [
      [command("nope", ""), "nope"],
      [badId, "invalid row ID 'short'"],
      [erase, "'Issue.body' is a CRDT field"],
      [{ op: "batch", model: "Issue", id: rid("i1"), ops: [badId] }, "invalid row ID 'short'"],
      [command("run", JSON.stringify([badId])), "invalid row ID 'short'"],
      [command("run", JSON.stringify([erase])), "'Issue.body' is a CRDT field"],
    ];
    refused.forEach(([op], i) => tab.mutate(op, { clientEventId: `c${i}` }));
    await h.settled();
    expect(tab.rejects).toEqual(refused.map(([, error], i) => ({ localSeq: i + 2, clientEventId: `c${i}`, error: expect.stringContaining(error) })));
    expect(tab.result(sub)?.ids).toEqual([rid("i1")]);
    expect(tab.row("Issue", rid("i1"))?.fields).toMatchObject({ title: { value: "kept" } });
    expect(tab.row("Issue", rid("i1"))?.fields.body).toBeUndefined();
    expect(defaultPending(h.host.opfsHost!.engine!)).toEqual(["ok"]);
    h.host.dispose();
  });
});
