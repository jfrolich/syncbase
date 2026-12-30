import { expect, test } from "bun:test";
import type { RemoteJobRequest, StreamRelayFrame } from "@syncbase/client";
import { defineOutboxHandler, defineServerCommand, MemoryObjectStore, SyncScope } from "../src/index.ts";
import { bunSqlite, entry } from "./phase3-helpers.ts";
import { acl, common } from "./scope-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const model = "Issue", id = rid("issue"), alice = { userId: "alice", syncGroups: acl.syncGroups }, bob = { ...alice, userId: "bob" };
const command = (key: string, name: string) => entry(key, [{ op: "command", model, id, name, payload: null }]);

function setup(leaseMs = 60_000) {
  const frames: StreamRelayFrame[] = [], dead: string[] = [];
  const options = { ...common, acl, scopeKey: "session:eng", sql: bunSqlite(), objectStore: new MemoryObjectStore(), outboxHost: { changed() {} },
    onStreamRelay: (f: StreamRelayFrame) => void frames.push(f),
    serverCommands: [
      defineServerCommand({ name: "start", model, execute: () => ({
        mutations: [{ op: "put" as const, model, id, fields: { teamId: "eng", title: "" }, syncGroups: [] }],
        outbox: ["one", "two"].map(job => ({ topic: "turn", id: job, lane: "agent", payload: { host: "alice" } })) }) }),
      defineServerCommand({ name: "stop", model, execute: () => ({ mutations: [{ op: "patch" as const, model, id, fields: { title: "stopping" } }], abortLanes: ["agent"] }) }),
      ...["finish", "secret"].map(name => defineServerCommand<string>({ name, model, internalOnly: true,
        execute: ({ payload }) => [{ op: "patch", model, id, fields: { title: payload } }] })),
    ],
    outbox: { authorizeAdmin: () => true, handlers: [defineOutboxHandler<{ host: string }>({ topic: "turn", leaseMs, restartLimit: 2,
      remote: { allow: (worker, job) => job.payload.host === worker.userId, commands: ["finish"] },
      onDead: job => { dead.push(job.id); return { command: { name: "finish", id, payload: "gave up" } }; } })] } };
  const scope = new SyncScope(options);
  const call = async (request: RemoteJobRequest, worker = alice) => await scope.remoteJob(worker, request) as any;
  const claim = async (worker = alice) => (await call({ action: "claim", topic: "turn" }, worker)).job;
  const title = async () => (await scope.sequencer.getAuthoritativeRow(model, id))?.fields.title?.value;
  return { scope, options, frames, dead, call, claim, title };
}

test("only the allowed worker claims a job, one per lane, and the server never runs it", async () => {
  const { scope, claim, call, title } = setup();
  await scope.commitBatch(command("start", "start"));
  await scope.outboxRunner.wake();
  expect((await scope.outboxRunner.listOutbox()).jobs.map(j => j.status)).toEqual(["pending", "pending"]);
  expect(await claim(bob)).toBeNull();
  const job = await claim();
  expect(job).toMatchObject({ id: "one", leaseEpoch: 1, payload: { host: "alice" } });
  expect(await claim()).toBeNull();
  const held = { id: job.id, leaseToken: job.leaseToken };
  expect(await call({ ...held, action: "heartbeat" }, bob)).toEqual({ error: "forbidden" });
  expect(await call({ ...held, leaseToken: "made up", action: "heartbeat" })).toEqual({ error: "lease_lost" });
  const finish = { ...held, action: "commitAndAck", command: { name: "finish", id, payload: "done" } } as const;
  expect(await call({ ...finish, command: { ...finish.command, name: "secret" } })).toEqual({ error: "forbidden" });
  expect(await title()).toBe("");
  expect((await call(finish)).batch.rejected).toEqual([]);
  expect(await title()).toBe("done");
  // Its answer was lost: the same request again changes nothing.
  const seq = scope.sequencer.durableSeq;
  expect((await call(finish)).batch.rejected).toEqual([]);
  expect(scope.sequencer.durableSeq).toBe(seq);
  expect((await claim()).id).toBe("two");
  scope.dispose();
});

test("a worker streams, and hears that its lane was aborted, also after a restart of the server", async () => {
  const { scope, options, frames, claim, call } = setup();
  await scope.commitBatch(command("start", "start"));
  const job = await claim(), held = { id: job.id, leaseToken: job.leaseToken };
  for (const streamSeq of [1, 2]) await call({ ...held, action: "stream", model, row: id, field: "title", value: `word ${streamSeq}`, streamSeq });
  expect(frames).toMatchObject([{ value: "word 1", attempt: 1, streamSeq: 1 }, { value: "word 2", attempt: 1, streamSeq: 2 }]);
  expect(await call({ ...held, action: "heartbeat" })).toEqual({ aborted: false });
  expect((await scope.commitBatch(command("stop", "stop"))).rejected).toEqual([]);
  scope.dispose();
  const again = new SyncScope(options);
  expect(await again.remoteJob(alice, { ...held, action: "heartbeat" })).toEqual({ aborted: true });
  again.dispose();
});

test("a worker that goes away loses its lease, and the job dies at the restart limit", async () => {
  const { scope, dead, claim, call, title } = setup(20);
  await scope.commitBatch(command("start", "start"));
  const first = await claim();
  await Bun.sleep(25);
  await scope.outboxRunner.wake();
  const second = await claim();
  expect(second).toMatchObject({ id: "one", leaseEpoch: 2, restarts: 1 });
  expect(await call({ id: "one", leaseToken: first.leaseToken, action: "commitAndAck", command: { name: "finish", id, payload: "late" } })).toEqual({ error: "lease_lost" });
  await Bun.sleep(25);
  await scope.outboxRunner.wake();
  expect(dead).toEqual(["one"]);
  expect(await title()).toBe("gave up");
  scope.dispose();
});
