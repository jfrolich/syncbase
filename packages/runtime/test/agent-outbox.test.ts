import { expect, test } from "bun:test";
import type { MutationOp, SchemaDescriptor, StreamRelayFrame } from "@syncbase/client";
import { defineOutboxHandler, defineServerCommand, LeaseLostError, MemoryObjectStore, SyncScope, WorkspaceSequencer,
  type OutboxContext, type OutboxOptions } from "../src/index.ts";
import { bunSqlite, entry } from "./phase3-helpers.ts";
import { acl, common, scoped } from "./scope-helpers.ts";
import { deferred } from "./wal-test-helpers.ts";
import { rid } from "../../client/test/rid.ts";

// The application owns both the approval state and the detached provider's correlation protocol.
interface ExecutionEnv {
  spawn(correlation: string, webhook: (id: string) => Promise<void>): Promise<string>;
  terminate(handle: string): Promise<void>;
}
const schema: SchemaDescriptor = { models: {
  Session: { ...scoped.models.Team!, name: "Session" },
  AgentStep: { ...scoped.models.Issue!, name: "AgentStep", scope: { kind: "session", parent: "Session", foreignKey: "teamId" } },
} };
const patch = (title: string): MutationOp => ({ op: "patch", model: "AgentStep", id: rid("step"), fields: { title } });
const command = (name: string, payload: unknown = null) => entry(name, [{ op: "command", model: "AgentStep", id: rid("step"), name, payload }]);

test("relays advance the lease epoch across an uncounted nack and reopen; a terminal command advances both rows", async () => {
  const model = "AgentStep";
  const ids = [rid("step"), rid("other")];
  const tasks: Promise<unknown>[] = [];
  const frames: StreamRelayFrame[] = [];
  let stale!: OutboxContext;
  const options = { ...common, schema, acl, scopeKey: "session:eng", sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    waitUntil: (task: Promise<unknown>) => tasks.push(task), onStreamRelay: (f: StreamRelayFrame) => frames.push(f),
    outboxHost: { changed() {} }, serverCommands: [
      defineServerCommand({ name: "start", model, execute: () => ({
        mutations: ids.map(id => ({ op: "put" as const, model, id, fields: { teamId: "eng", title: "" }, syncGroups: [] })),
        outbox: [{ topic: "model", id: "drafts", payload: {} }],
      }) }),
      defineServerCommand({ name: "finish", model, internalOnly: true, execute: () => [
        { op: "put", model, id: rid("other"), fields: { teamId: "eng", title: `final:${rid("other")}` }, syncGroups: [] }, patch(`final:${rid("step")}`),
      ] }),
    ], outbox: { authorizeAdmin: () => true, handlers: [defineOutboxHandler({ topic: "model", async run(job, ctx) {
      if (job.leaseEpoch === 2) {
        await ctx.stream(model, rid("step"), "title", "retry");
        await ctx.stream(model, rid("other"), "title", "more");
        await ctx.commitAndAck({ command: { name: "finish", id: rid("step"), payload: null } });
        return;
      }
      stale = ctx;
      for (let i = 1; i <= 7; i++) await ctx.stream(model, rid("step"), "title", `token:${i}`);
      await ctx.nack({ deliverAt: 0, countAttempt: false });
    } })] } };
  const scope = new SyncScope(options);
  const observe = async (capabilities: string[]) => {
    const received: StreamRelayFrame[] = [];
    let attachment: unknown;
    const ws = { send(raw: unknown) {
      const msg = JSON.parse(String(raw));
      if (msg.type === "streamRelay") received.push(msg.frame);
    }, close() {}, serializeAttachment(a: unknown) { attachment = a; }, deserializeAttachment: () => attachment };
    await scope.acceptClient(ws, { clientId: `observer:${capabilities}`, userId: "bob", syncGroups: acl.syncGroups, subscriptions: [] });
    await scope.onWebSocketMessage(ws, JSON.stringify({ type: "hello", capabilities, lastSeq: 0 }));
    return received;
  };
  const peer = await observe(["stream_relay"]), legacy = await observe([]);
  await scope.commitBatch(command("start"));
  await scope.outboxRunner.wake();
  while (tasks.length) await Promise.all(tasks.splice(0));
  await expect(stale.stream(model, rid("step"), "title", "stale")).rejects.toBeInstanceOf(LeaseLostError);
  expect(peer).toEqual(frames);
  expect(legacy).toBeEmpty();
  expect(frames).toHaveLength(7);
  expect(frames[6]).toEqual({ scopeKey: "session:eng", model, id: rid("step"), field: "title", value: "token:7", baseSeq: 1, attempt: 1, streamSeq: 7 });
  expect(scope.sequencer.durableSeq).toBe(1);
  scope.dispose();
  const retry = new SyncScope(options);
  await retry.ensureInitialized();
  await retry.outboxRunner.wake();
  while (tasks.length) await Promise.all(tasks.splice(0));
  retry.dispose();
  const restarted = new SyncScope(options);
  const delta = await restarted.readScopeDelta(1);
  expect(delta.events).toHaveLength(1);
  expect(frames.slice(7)).toMatchObject([{ baseSeq: 1, attempt: 2, streamSeq: 1 }, { baseSeq: 1, attempt: 2, streamSeq: 2 }]);
  expect((await restarted.outboxRunner.listOutbox()).jobs[0]).toMatchObject({ status: "done", leaseEpoch: 2, attempts: 0 });
  for (const id of ids) {
    const row = await restarted.sequencer.getAuthoritativeRow(model, id);
    expect(row?.fields.title?.value).toBe(`final:${id}`);
    expect(row?.updatedSeq).toBe(2);
  }
  restarted.dispose();
});

test("a leased producer can pin previews to the row version before cancellation", async () => {
  const frames: StreamRelayFrame[] = [];
  const active = deferred<OutboxContext>();
  const finish = deferred<void>();
  const tasks: Promise<unknown>[] = [];
  const model = "AgentStep";
  const scope = new SyncScope({ ...common, schema, acl, scopeKey: "session:eng", sql: bunSqlite(),
    objectStore: new MemoryObjectStore(), waitUntil: task => tasks.push(task), onStreamRelay: f => frames.push(f),
    outboxHost: { changed() {} }, serverCommands: [
      defineServerCommand({ name: "start", model, execute: () => ({
        mutations: [{ op: "put", model, id: rid("step"), fields: { teamId: "eng", title: "" }, syncGroups: [] }],
        outbox: [{ topic: "model", id: "draft", payload: {} }],
      }) }),
    ], outbox: { handlers: [{ topic: "model", async run(_, ctx) {
      active.resolve(ctx);
      await finish.promise;
      return { kind: "ack" };
    } }] } });
  await scope.commitBatch(command("start"));
  await scope.outboxRunner.wake();
  const ctx = await active.promise;
  const base = (await ctx.getRow(model, rid("step")))!.updatedSeq;
  await ctx.stream(model, rid("step"), "title", "draft", base);
  await scope.commitBatch(entry("cancel", [patch("cancelled")]));
  await expect(ctx.stream(model, rid("step"), "title", "late", base)).rejects.toThrow("stream_closed");
  await ctx.stream(model, rid("step"), "title", "current");
  expect(frames).toMatchObject([{ value: "draft", baseSeq: 1, streamSeq: 1 }, { value: "current", baseSeq: 2, streamSeq: 2 }]);
  finish.resolve();
  await Promise.all(tasks);
  scope.dispose();
});

test("a detached tool completes before dispatch returns; equal job IDs project independently and parent closure wins", async () => {
  const frames: StreamRelayFrame[] = [], cancelled: string[] = [], reports: unknown[] = [];
  const env: ExecutionEnv = {
    async spawn(id, webhook) { await webhook(id); return `sandbox:${id}`; },
    async terminate(handle) { cancelled.push(handle); },
  };
  const options = { ...common, schema, objectStore: new MemoryObjectStore() };
  const scopes = new Map<string, SyncScope>();
  const tasks: Promise<unknown>[] = [];
  const manual = { changed() {} };
  const run = async (source: SyncScope | WorkspaceSequencer) => {
    await source.outboxRunner.wake();
    while (tasks.length) await Promise.all(tasks.splice(0));
    expect(reports).toEqual([]);
  };
  const waitUntil = (task: Promise<unknown>) => tasks.push(task);
  const auth = { authorizeAdmin: () => true, onReport: (err: unknown) => reports.push(err) };
  const core = new WorkspaceSequencer({ ...options, waitUntil, sql: bunSqlite(), outboxHost: manual,
    serverCommands: [
      defineServerCommand<{ title: string; position: number; handle: string }>({ name: "summary", model: "Session", internalOnly: true,
        execute({ current, id, model, payload }) {
          if (!current || current.fields.title?.value === "closed" || Number(current.fields.votes?.value) >= payload.position) return [];
          return [{ op: "patch", model, id, fields: { title: payload.title, votes: payload.position, teamId: payload.handle } }];
        } }),
      defineServerCommand({ name: "close", model: "Session", execute({ current, id, model }) {
        return { mutations: [{ op: "patch", model, id, fields: { title: "closed" } }],
          outbox: [{ id: `cleanup:${id}`, topic: "cleanup", payload: { id, handle: current!.fields.teamId!.value } }] };
      } }),
    ], outbox: { ...auth, handlers: [{ topic: "cleanup", async run({ payload }) {
      await env.terminate(payload.handle);
      const scope = [...scopes].find(([scope]) => rid(scope) === payload.id)![1];
      await scope.destroyScope(0);
      await scope.finishDeletion();
      return { kind: "ack" };
    } }] } });
  const active = deferred<OutboxContext>();
  const handlers: OutboxOptions["handlers"] = [
    { topic: "model", async run(_, ctx) {
      await ctx.commit({ operationId: "draft", mutations: [patch("")] });
      await ctx.stream("AgentStep", rid("step"), "title", "Build?");
      await ctx.commitAndAck({ mutations: [patch("needs approval")] });
    } },
    { topic: "tool", async run(job, ctx) {
      const scope = scopes.get(ctx.scopeId!)!;
      const handle = await env.spawn(`${ctx.scopeId}:${job.id}`, async correlation => {
        const response = await scope.sequencer.commitTrusted(command("webhook", correlation));
        if (response.rejected.length) throw Error(response.rejected[0]?.reason);
      });
      await ctx.commitAndAck({ command: { name: "dispatched", id: rid("step"), payload: handle } });
    } },
    defineOutboxHandler<{ title: string; handle: string }>({ topic: "summary", async run(job, ctx) {
      await ctx.workspace!.commitCommand({ name: "summary", idempotencyKey: job.id, id: rid(ctx.scopeId!),
        payload: { ...job.payload, position: job.commitPosition } });
      return { kind: "ack" };
    } }),
    { topic: "hold", async run(_, ctx) { active.resolve(ctx); await new Promise(() => {}); } },
  ];
  const serverCommands = [
    defineServerCommand({ name: "ask", model: "AgentStep", execute: ({ model, id, scopeId }) => ({
      mutations: [{ op: "put", model, id, fields: { teamId: scopeId!, title: "thinking" }, syncGroups: [] }],
      outbox: [{ topic: "model", id: "plan", payload: {} }],
    }) }),
    defineServerCommand({ name: "approve", model: "AgentStep", execute({ scopeId, current, reject }) {
      if (current?.fields.title?.value !== "needs approval") return reject("not waiting");
      return { mutations: [patch(`${scopeId}:build`)], outbox: [{ topic: "tool", id: "build", payload: {} }] };
    } }),
    defineServerCommand({ name: "webhook", model: "AgentStep", internalOnly: true, execute({ current, payload, reject }) {
      if (current?.fields.title?.value !== payload) return reject("wrong correlation");
      return [patch("passed")];
    } }),
    defineServerCommand({ name: "dispatched", model: "AgentStep", internalOnly: true, execute: ({ current, payload }) => ({
      mutations: [], outbox: [{ topic: "summary", id: "summary:1", payload: { title: current?.fields.title?.value, handle: payload } }],
    }) }),
    defineServerCommand({ name: "late", model: "AgentStep", execute: () => ({ mutations: [], outbox: [
      { topic: "summary", id: "summary:2", payload: { title: "late", handle: "other" } }, { topic: "hold", id: "worker", payload: {} },
    ] }) }),
  ];
  const sql = bunSqlite();
  for (const id of ["eng:1", "eng:2"]) {
    await core.commitBatch(entry(id, [{ op: "put", model: "Session", id: rid(id), fields: { title: "open", votes: 0 }, syncGroups: [] }]));
    const scope = new SyncScope({ ...options, scopeKey: `session:${id}`, acl, sql: id === "eng:1" ? sql : bunSqlite(),
      serverCommands, waitUntil, outbox: { ...auth, handlers }, onStreamRelay: f => frames.push(f),
      outboxHost: { ...manual, workspaceCommand: (key, cmd) => core.commitProjection(key, cmd) } });
    scopes.set(id, scope);
    await scope.commitBatch(command("ask"));
    await run(scope);
    const step = await scope.sequencer.getAuthoritativeRow("AgentStep", rid("step"));
    expect(step?.fields.title?.value).toBe("needs approval");
    expect(step!.updatedSeq).toBeGreaterThan(frames.at(-1)!.baseSeq);
    expect(scope.outboxRunner.nextWakeAt()).toBeUndefined();
    await scope.commitBatch(command("approve"));
    await run(scope);
    await run(scope);
    expect((await core.getAuthoritativeRow("Session", rid(id)))?.fields.title?.value).toBe("passed");
  }
  const scope = scopes.get("eng:1")!;
  await scope.commitBatch(command("late"));
  await core.commitBatch(entry("close", [{ op: "command", name: "close", model: "Session", id: rid("eng:1"), payload: {} }]));
  await scope.outboxRunner.wake();
  const ctx = await active.promise;
  // The second handler intentionally remains in flight during deletion.
  await tasks.splice(0)[0];
  expect((await scope.outboxRunner.listOutbox({ topic: "summary" })).jobs.map(j => j.status)).toEqual(["done", "done"]);
  expect((await core.getAuthoritativeRow("Session", rid("eng:1")))?.fields.title?.value).toBe("closed");
  await run(core);
  expect(cancelled).toEqual(["sandbox:eng:1:build"]);
  expect(ctx.signal.aborted).toBe(true);
  await expect(ctx.ack()).rejects.toBeInstanceOf(LeaseLostError);
  await expect(ctx.heartbeat()).rejects.toBeInstanceOf(LeaseLostError);
  expect(sql.count("sb_outbox")).toBe(0);
  expect(await scopes.get("eng:2")!.isDeleted()).toBe(false);
  for (const scope of scopes.values()) scope.dispose();
});

test("a `latest` command that comes after a later job's does nothing, also once the workspace reopens", async () => {
  const sql = bunSqlite(), id = rid("eng"), sent: string[] = [];
  const options = { ...common, schema, objectStore: new MemoryObjectStore() };
  const status = defineServerCommand<string>({ name: "status", model: "Session", internalOnly: true,
    execute: ({ id, model, payload }) => [{ op: "patch", model, id, fields: { title: payload } }] });
  const open = () => new WorkspaceSequencer({ ...options, sql, serverCommands: [status, { ...status, name: "other" }] });
  let core = open();
  await core.commitBatch(entry("session", [{ op: "put", model: "Session", id, fields: { title: "" }, syncGroups: [] }]));
  const shown = async () => (await core.getAuthoritativeRow("Session", id))?.fields.title?.value;
  const put = (i: number): MutationOp => ({ op: "put", model: "AgentStep", id: rid(`wait-${i}`), fields: { teamId: "eng", title: "" }, syncGroups: [] });
  /** A scope that emits both in one transaction, and sends the first one last. */
  const tell = async (first: string, second: string, latest: boolean, before = 0) => {
    let held = false;
    const scope = new SyncScope({ ...options, objectStore: new MemoryObjectStore(), scopeKey: "session:eng", acl, sql: bunSqlite(),
      outboxHost: { changed() {}, workspaceCommand: (key, cmd) => core.commitProjection(key, cmd) },
      serverCommands: [defineServerCommand({ name: "tell", model: "AgentStep", execute: () => ({ mutations: [],
        outbox: [first, second].map(title => ({ id: title, topic: "status", lane: "status", payload: title })) }) })],
      outbox: { handlers: [defineOutboxHandler<string>({ topic: "status", async run({ payload }, ctx) {
        if (payload === first && !held) { held = true; return { kind: "nack", deliverAt: Date.now() + 30, countAttempt: false }; }
        if (payload === first) core = open();
        await ctx.workspace!.commitCommand({ idempotencyKey: payload, name: "status", id, payload, latest });
        sent.push(payload);
        return { kind: "ack" };
      } })] } });
    for (let i = 0; i < before; i++) await scope.commitBatch(entry(`wait-${i}`, [put(i)]));
    await scope.commitBatch(command("tell"));
    for (const until = sent.length + 2; sent.length < until; await Bun.sleep(5)) await scope.outboxRunner.wake();
    scope.dispose();
  };
  await tell("running", "done", true, 3);
  expect(sent).toEqual(["done", "running"]);
  expect(await shown()).toBe("done");
  // The scope lost its data: its first job is not older than what it sent before.
  await tell("lost", "again", true);
  expect(await shown()).toBe("again");
  await tell("counted", "other", false);
  expect(await shown()).toBe("counted");

  const send = (key: string, commitPosition: number, name = "status", scope = "session:eng") => core.commitProjection(scope,
    { idempotencyKey: key, name, id, payload: key, latest: true, position: { commitPosition, emitOrdinal: 0 } });
  await send("ninth", 9);
  expect(await send("same place", 9)).toMatchObject({ rejected: [], events: [{}] });
  expect(await send("eighth", 8)).toMatchObject({ rejected: [], events: [] });
  // Another command and another scope have an order of their own.
  expect((await send("command", 1, "other")).events).toHaveLength(1);
  expect((await send("scope", 1, "status", "session:ops")).events).toHaveLength(1);
});
