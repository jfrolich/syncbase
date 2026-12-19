import { expect, test } from "bun:test";
import type { MutationOp, SchemaDescriptor, StreamRelayFrameV2 } from "@syncbase/client";
import { defineOutboxHandler, defineServerCommand, LeaseLostError, MemoryObjectStore, ScopedSyncRoom, WorkspaceSequencer,
  type OutboxContext, type OutboxOptions } from "../src/index.ts";
import { bunSqlite, entry } from "./phase3-helpers.ts";
import { acl, common, scoped } from "./scope-helpers.ts";
import { deferred } from "./wal-test-helpers.ts";

// The application owns both the approval state and the detached provider's correlation protocol.
interface ExecutionEnv {
  spawn(correlation: string, webhook: (id: string) => Promise<void>): Promise<string>;
  terminate(handle: string): Promise<void>;
}
const schema: SchemaDescriptor = { models: {
  Session: { ...scoped.models.Team!, name: "Session" },
  AgentStep: { ...scoped.models.Issue!, name: "AgentStep", scope: { kind: "session", parent: "Session", foreignKey: "teamId" } },
} };
const patch = (title: string): MutationOp => ({ op: "patch", model: "AgentStep", id: "step", fields: { title } });
const command = (name: string, payload: unknown = null) => entry(name, [{ op: "command", model: "AgentStep", id: "step", name, payload }]);

test("one terminal command closes both rows' latest generations in the job's durable transaction", async () => {
  const model = "AgentStep";
  const ids = ["step", "other"];
  const tasks: Promise<unknown>[] = [];
  const frames: StreamRelayFrameV2[] = [];
  const options = { ...common, schema, acl, scopeKey: "session:eng", sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    waitUntil: (task: Promise<unknown>) => tasks.push(task), onStreamRelay: (f: StreamRelayFrameV2) => frames.push(f),
    outboxHost: { changed() {} }, serverCommands: [
      defineServerCommand({ name: "start", model, execute: () => ({
        mutations: ids.map(id => ({ op: "put" as const, model, id, fields: { teamId: "eng", title: "" }, syncGroups: [] })),
        outbox: [{ topic: "model", id: "drafts", payload: {} }],
      }) }),
      defineServerCommand({ name: "finish", model, internalOnly: true, execute: () => [
        { op: "put", model, id: "other", fields: { teamId: "eng", title: "final:other" }, syncGroups: [] }, patch("final:step"),
      ] }),
    ], outbox: { authorizeAdmin: () => true, handlers: [defineOutboxHandler({ topic: "model", async run(job, ctx) {
      if (job.attempts) {
        await ctx.commit({ operationId: "draft:0", mutations: [patch("draft")] });
        await ctx.commitAndAck({ command: { name: "finish", id: "step", payload: null } });
        return;
      }
      for (const id of ["step", "other", "step"]) {
        const { headSeq } = await ctx.commit({ operationId: `draft:${frames.length}`, mutations: [{ ...patch("draft"), id }] });
        await ctx.stream({ model, id, field: "title", value: "partial", streamId: headSeq, streamSeq: 1 });
      }
      await ctx.nack({ deliverAt: 0 });
    } })] } };
  const room = new ScopedSyncRoom(options);
  await room.commitBatch(command("start"));
  await room.outboxRunner.wake();
  while (tasks.length) await Promise.all(tasks.splice(0));
  expect(frames.map(f => f.streamId)).toEqual([2, 3, 4]);
  room.dispose();
  const retry = new ScopedSyncRoom(options);
  await retry.ensureInitialized();
  await retry.outboxRunner.wake();
  while (tasks.length) await Promise.all(tasks.splice(0));
  retry.dispose();
  const restarted = new ScopedSyncRoom(options);
  const delta = await restarted.readScopeDelta(4);
  expect(delta.events).toHaveLength(1);
  expect(delta.events[0]?.rowStreamFences).toHaveLength(2);
  expect((await restarted.outboxRunner.listOutbox()).jobs[0]?.status).toBe("done");
  for (const [id, streamId] of [["step", 4], ["other", 3]] as const) {
    const row = await restarted.sequencer.getAuthoritativeRow(model, id);
    expect(row?.fields.title?.value).toBe(`final:${id}`);
    expect(row?.fieldStreamFence?.title).toEqual({ streamId, state: "closed" });
  }
  restarted.dispose();
});

test("a detached tool completes before dispatch returns; equal job IDs project independently and parent closure wins", async () => {
  const frames: StreamRelayFrameV2[] = [], cancelled: string[] = [], reports: unknown[] = [];
  const env: ExecutionEnv = {
    async spawn(id, webhook) { await webhook(id); return `sandbox:${id}`; },
    async terminate(handle) { cancelled.push(handle); },
  };
  const options = { ...common, schema, objectStore: new MemoryObjectStore() };
  const rooms = new Map<string, ScopedSyncRoom>();
  const tasks: Promise<unknown>[] = [];
  const manual = { changed() {} };
  const run = async (source: ScopedSyncRoom | WorkspaceSequencer) => {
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
      const room = rooms.get(payload.id)!;
      await room.destroyScope(0);
      await room.finishDeletion();
      return { kind: "ack" };
    } }] } });
  const active = deferred<OutboxContext>();
  const handlers: OutboxOptions["handlers"] = [
    { topic: "model", async run(_, ctx) {
      const opened = await ctx.commit({ operationId: "draft", mutations: [patch("")] });
      await ctx.stream({ model: "AgentStep", id: "step", field: "title", value: "Build?", streamId: opened.headSeq, streamSeq: 1 });
      await ctx.commitAndAck({ mutations: [patch("needs approval")] });
    } },
    { topic: "tool", async run(job, ctx) {
      const room = rooms.get(ctx.scopeId!)!;
      const handle = await env.spawn(`${ctx.scopeId}:${job.id}`, async correlation => {
        const response = await room.sequencer.commitTrusted(command("webhook", correlation));
        if (response.rejected.length) throw Error(response.rejected[0]?.reason);
      });
      await ctx.commitAndAck({ command: { name: "dispatched", id: "step", payload: handle } });
    } },
    defineOutboxHandler<{ title: string; handle: string }>({ topic: "summary", async run(job, ctx) {
      await ctx.workspace!.commitCommand({ name: "summary", idempotencyKey: job.id, id: ctx.scopeId!,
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
    await core.commitBatch(entry(id, [{ op: "put", model: "Session", id, fields: { title: "open", votes: 0 }, syncGroups: [] }]));
    const room = new ScopedSyncRoom({ ...options, scopeKey: `session:${id}`, acl, sql: id === "eng:1" ? sql : bunSqlite(),
      serverCommands, waitUntil, outbox: { ...auth, handlers }, onStreamRelay: f => frames.push(f),
      outboxHost: { ...manual, workspaceCommand: (key, cmd) => core.commitProjection(key, cmd) } });
    rooms.set(id, room);
    await room.commitBatch(command("ask"));
    await run(room);
    const step = await room.sequencer.getAuthoritativeRow("AgentStep", "step");
    expect(step?.fields.title?.value).toBe("needs approval");
    expect(step?.fieldStreamFence?.title).toEqual({ streamId: frames.at(-1)!.streamId, state: "closed" });
    expect(room.outboxRunner.nextWakeAt()).toBeUndefined();
    await room.commitBatch(command("approve"));
    await run(room);
    await run(room);
    expect((await core.getAuthoritativeRow("Session", id))?.fields.title?.value).toBe("passed");
  }
  const room = rooms.get("eng:1")!;
  await room.commitBatch(command("late"));
  await core.commitBatch(entry("close", [{ op: "command", name: "close", model: "Session", id: "eng:1", payload: {} }]));
  await room.outboxRunner.wake();
  const ctx = await active.promise;
  // The second handler intentionally remains in flight during deletion.
  await tasks.splice(0)[0];
  expect((await room.outboxRunner.listOutbox({ topic: "summary" })).jobs.map(j => j.status)).toEqual(["done", "done"]);
  expect((await core.getAuthoritativeRow("Session", "eng:1"))?.fields.title?.value).toBe("closed");
  await run(core);
  expect(cancelled).toEqual(["sandbox:eng:1:build"]);
  expect(ctx.signal.aborted).toBe(true);
  await expect(ctx.ack()).rejects.toBeInstanceOf(LeaseLostError);
  await expect(ctx.heartbeat()).rejects.toBeInstanceOf(LeaseLostError);
  expect(sql.count("sb_outbox")).toBe(0);
  expect(await rooms.get("eng:2")!.isDeleted()).toBe(false);
  for (const room of rooms.values()) room.dispose();
});
