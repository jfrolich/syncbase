import { expect, test } from "bun:test";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { createCloudflareSyncbase, MemoryR2Bucket, type CloudflareBindings } from "../src/index.ts";
import { acl, scoped } from "../../runtime/test/scope-helpers.ts";
import { bunSqlite, entry, failAdoption, put } from "../../runtime/test/phase3-helpers.ts";
import { deferred } from "../../runtime/test/wal-test-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const env: CloudflareBindings = { SYNCBASE_R2: new MemoryR2Bucket(),
  SEQUENCER: { getByName() { throw Error("unexpected RPC"); } }, FANOUT: { getByName() { throw Error("unexpected RPC"); } } };
const options = { DurableObject: class {}, wasm: await loadSyncbaseWasm(), authenticate: async () => null };

function state(name: string) {
  const sql = bunSqlite(), tasks: Promise<unknown>[] = [];
  let at: number | null = null;
  const writes: Array<number | null> = [];
  return { id: { name }, writes, tasks,
    storage: { sql, transactionSync: sql.transactionSync!, async getAlarm() { return at; },
      async setAlarm(value: number) { writes.push(at = value); }, async deleteAlarm() { writes.push(at = null); } },
    blockConcurrencyWhile<T>(fn: () => Promise<T>) { const task = fn(); tasks.push(task); return task; },
    waitUntil(task: Promise<unknown>) { tasks.push(task); },
    async idle() { while (tasks.length) await Promise.all(tasks.splice(0)); },
  };
}

test("a commit racing an idle alarm deletion waits for a fresh heartbeat before preparing", async () => {
  const ctx = state("w"), deleting = deferred(), resume = deferred(), prepared = deferred(), durable = deferred();
  const host = createCloudflareSyncbase({ schema: scoped, serverCommands: [{ name: "start", model: "Team", async execute() {
    prepared.resolve(); await durable.promise;
    return { mutations: [], outbox: [{ id: "q", topic: "later", payload: {}, deliverAt: 1 }] };
  } }] }, options);
  const seq = new host.SequencerDO(ctx, env);
  await ctx.idle();
  expect(ctx.writes[0]!).toBeGreaterThan(Date.now() + 59000);
  const remove = ctx.storage.deleteAlarm;
  ctx.storage.deleteAlarm = async () => { deleting.resolve(); await resume.promise; await remove(); };
  await seq.alarm();
  await deleting.promise;
  const write = seq.commitBatch(entry("x", [{ op: "command", model: "Team", id: rid("t"), name: "start", payload: {} }]));
  resume.resolve();
  await prepared.promise;
  expect(await ctx.storage.getAlarm()).toBeGreaterThan(Date.now());
  durable.resolve();
  await write;
  await ctx.idle();
  expect(await ctx.storage.getAlarm()).toBeLessThanOrEqual(Date.now() + 300000);
  expect(ctx.writes.at(-1)).not.toBeNull();
});

test("an object woken by its alarm does not set that alarm again, and a request still does", async () => {
  const ctx = state("w"), due = Date.now() - 5;
  const host = createCloudflareSyncbase({ schema: scoped }, options);
  await ctx.storage.setAlarm(due);
  const seq = new host.SequencerDO(ctx, env);
  await ctx.idle();
  expect(ctx.writes).toEqual([due]);
  await seq.alarm();
  await ctx.idle();
  expect(ctx.writes.filter(at => at === due)).toHaveLength(1);
  expect(await ctx.storage.getAlarm()).toBeNull();

  // Cloudflare may be backing off from failed runs: a commit must not wait for its next try.
  const retrying = state("r");
  await retrying.storage.setAlarm(due);
  const woken = new host.SequencerDO(retrying, env);
  await retrying.idle();
  await woken.commitBatch(entry("x", [put(rid("t"), {}, ["team:a"])]));
  await retrying.idle();
  expect(retrying.writes.filter(at => at === due).length).toBeGreaterThan(1);

  // An alarm further away than the fallback does not replace it.
  const later = state("l");
  await later.storage.setAlarm(Date.now() + 3600000);
  new host.SequencerDO(later, env);
  await later.idle();
  expect(await later.storage.getAlarm()).toBeLessThanOrEqual(Date.now() + 60000);
});

test("a failed SQLite adoption preserves a wake and aborts the owner before recreation", async () => {
  let aborted = false;
  const ctx = { ...state(JSON.stringify(["w", "session:eng"])), abort() { aborted = true; } };
  const host = createCloudflareSyncbase({ schema: scoped,
    serverCommands: [{ name: "start", model: "Issue", execute: () => ({ mutations: [put(rid("a"), { teamId: "eng" }, [])],
      outbox: [{ id: "job", topic: "mail", payload: {} }] }) }],
    outbox: { handlers: [{ topic: "mail", async run(_, ctx) { await ctx.ack(); } }] } }, options);
  const room = new host.ScopedRoomDO(ctx, env);
  await ctx.idle();
  await room.updateScopeAcl(acl);
  await room.alarm();
  await ctx.idle();
  await expect(failAdoption(() => room.submitMutations(entry("x", [
    { op: "command", model: "Issue", id: rid("a"), name: "start", payload: {} },
  ])))).rejects.toThrow("adoption failed");
  await ctx.idle();
  expect(aborted).toBeTrue();
  expect(await ctx.storage.getAlarm()).not.toBeNull();
  const next = new host.ScopedRoomDO(ctx, env);
  await ctx.idle();
  await next.alarm();
  await ctx.idle();
  expect(ctx.storage.sql.exec("SELECT json_extract(json,'$.status') AS status FROM sb_outbox").toArray()).toEqual([{ status: "done" }]);
});

test("a blocked search sink cannot starve the scoped runner; hibernation boot does not run handlers", async () => {
  const ctx = state(JSON.stringify(["w", "session:eng"])), search = deferred(), started = deferred(), done = deferred();
  const host = createCloudflareSyncbase({ schema: scoped,
    serverCommands: [{ name: "start", model: "Issue", execute() {
      return { mutations: [put(rid("a"), { teamId: "eng" }, [])], outbox: [{ id: "job", topic: "mail", payload: {} }] };
    } }], searchProjection: { projector: () => ({ upserts: [], deletes: [] }), sink: { async emit() { started.resolve(); await search.promise; } } },
    outbox: { handlers: [{ topic: "mail", async run(_, ctx) { await ctx.ack(); done.resolve(); } }] } }, options);
  let room = new host.ScopedRoomDO(ctx, env);
  await ctx.idle();
  await room.updateScopeAcl(acl);
  await room.submitMutations(entry("y", [{ op: "command", model: "Issue", id: rid("a"), name: "start", payload: {} }]));
  await ctx.idle();
  room = new host.ScopedRoomDO(ctx, env);
  await ctx.idle();
  const status = () => ctx.storage.sql.exec("SELECT json_extract(json,'$.status') AS status FROM sb_outbox").toArray()[0]?.status;
  expect(status()).toBe("pending");
  await room.alarm();
  await started.promise;
  await done.promise;
  expect(status()).toBe("done");
  expect(await ctx.storage.getAlarm()).not.toBeNull();
  search.resolve();
  await ctx.idle();
});
