import { expect, setSystemTime, test } from "bun:test";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { createCloudflareSyncbase, MemoryR2Bucket, type CloudflareBindings, type ScopeHost } from "../src/index.ts";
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
  const kept = new Map<string, any>();
  return { id: { name }, writes, tasks, kept,
    storage: { sql, transactionSync: sql.transactionSync!, async getAlarm() { return at; },
      async get(key: string) { return kept.get(key); }, async put(key: string, value: unknown) { kept.set(key, value); },
      async delete(key: string) { return kept.delete(key); },
      async list({ limit = Infinity }: { limit?: number } = {}) { return new Map([...kept].slice(0, limit)); },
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
  const scope = new host.ScopeDO(ctx, env);
  await ctx.idle();
  await scope.updateScopeAcl(acl);
  await scope.alarm();
  await ctx.idle();
  await expect(failAdoption(() => scope.submitMutations(entry("x", [
    { op: "command", model: "Issue", id: rid("a"), name: "start", payload: {} },
  ])))).rejects.toThrow("adoption failed");
  await ctx.idle();
  expect(aborted).toBeTrue();
  expect(await ctx.storage.getAlarm()).not.toBeNull();
  const next = new host.ScopeDO(ctx, env);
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
  let scope = new host.ScopeDO(ctx, env);
  await ctx.idle();
  await scope.updateScopeAcl(acl);
  await scope.submitMutations(entry("y", [{ op: "command", model: "Issue", id: rid("a"), name: "start", payload: {} }]));
  await ctx.idle();
  scope = new host.ScopeDO(ctx, env);
  await ctx.idle();
  const status = () => ctx.storage.sql.exec("SELECT json_extract(json,'$.status') AS status FROM sb_outbox").toArray()[0]?.status;
  expect(status()).toBe("pending");
  await scope.alarm();
  await started.promise;
  await done.promise;
  expect(status()).toBe("done");
  expect(await ctx.storage.getAlarm()).not.toBeNull();
  search.resolve();
  await ctx.idle();
});

class Sandbox {
  static made: Sandbox[] = [];
  calls: string[] = [];
  fail = 0;
  onWake = async () => {};
  constructor(readonly host: ScopeHost<CloudflareBindings>) { Sandbox.made.push(this); }
  private async called(name: string) {
    this.calls.push(name);
    if (this.fail-- > 0) throw new Error("try again");
  }
  async wake() { await this.called("wake"); await this.onWake(); }
  async destroy() { await this.called("destroy"); }
}

test("an app's own object in a scope is there for its jobs, and shares the alarm with them", async () => {
  Sandbox.made = [];
  const ctx = state(JSON.stringify(["w", "session:eng"])), later = Date.now() + 3600000, own = { ...env, SYNCBASE_R2: new MemoryR2Bucket() };
  const host = createCloudflareSyncbase({ schema: scoped,
    serverCommands: [{ name: "start", model: "Issue", execute: () => ({ mutations: [put(rid("a"), { teamId: "eng" }, [])],
      outbox: [{ id: "job", topic: "work", payload: {} }] }) }],
    outbox: { handlers: [{ topic: "work", async run(_, { scopeObject }) {
      const { host } = scopeObject as Sandbox;
      await host.storage.put("box", `${host.workspaceId} ${host.scopeKey}`);
      await host.wakeAt(later);
      return { kind: "ack" };
    } }] } }, { ...options, scopeObject: h => new Sandbox(h) });
  let scope = new host.ScopeDO(ctx, own);
  await ctx.idle();
  await scope.updateScopeAcl(acl);
  await scope.submitMutations(entry("x", [{ op: "command", model: "Issue", id: rid("a"), name: "start", payload: {} }]));
  await ctx.idle();
  await scope.alarm();
  await ctx.idle();
  expect(ctx.kept.get("box")).toBe("w session:eng");
  expect(scope.scopeObject).toBe(Sandbox.made[0]);
  expect(Sandbox.made[0]!.calls).toEqual([]);
  // Syncbase's own work came first, and left the alarm at the time the app asked for.
  await scope.alarm();
  await ctx.idle();
  expect(await ctx.storage.getAlarm()).toBe(later);

  // Evicted before that time. The next object knows it, fails once, is called again, and then not any more.
  ctx.storage.sql.exec("UPDATE sb_app_room SET wake_at = ?", Date.now() - 1);
  scope = new host.ScopeDO(ctx, own);
  await ctx.idle();
  expect(await ctx.storage.getAlarm()).toBeLessThan(Date.now());
  const next = Sandbox.made[1]!;
  next.fail = 1;
  await scope.alarm();
  await ctx.idle();
  expect(next.calls).toEqual(["wake"]);
  const retry = (await ctx.storage.getAlarm())!;
  expect(retry).toBeGreaterThan(Date.now());
  setSystemTime(new Date(retry));
  try {
    await scope.alarm();
    await ctx.idle();
    expect(next.calls).toEqual(["wake", "wake"]);
    await scope.alarm();
    await ctx.idle();
    expect(next.calls).toHaveLength(2);
    expect(await ctx.storage.getAlarm()).toBeNull();

    // One that asks for another time while it runs gets it, and one call is under way at a time.
    const held = deferred();
    next.onWake = async () => { await next.host.wakeAt(Date.now() - 1); await held.promise; next.onWake = async () => {}; };
    await next.host.wakeAt(Date.now());
    await scope.alarm();
    await scope.alarm();
    expect(next.calls).toHaveLength(3);
    expect(await ctx.storage.getAlarm()).toBeGreaterThan(Date.now());
    held.resolve();
    await ctx.idle();
    expect(await ctx.storage.getAlarm()).toBeLessThan(Date.now());
    await scope.alarm();
    await ctx.idle();
    expect(next.calls).toHaveLength(4);
  } finally { setSystemTime(); }
});

test("deleting a scope tells the app's own object until it succeeds, and empties its storage", async () => {
  Sandbox.made = [];
  const ctx = state(JSON.stringify(["w", "session:eng"]));
  const own = { ...env, SYNCBASE_R2: new MemoryR2Bucket() };
  const host = createCloudflareSyncbase({ schema: scoped }, { ...options, scopeObject: h => new Sandbox(h) });
  let scope = new host.ScopeDO(ctx, own);
  await ctx.idle();
  await scope.updateScopeAcl(acl);
  const first = Sandbox.made[0]!;
  for (let i = 0; i < 300; i++) await first.host.storage.put(`k${i}`, i);
  await first.host.wakeAt(Date.now() - 1);
  first.fail = 1;
  await expect(scope.destroyScope(0)).rejects.toThrow("try again");
  await ctx.idle();
  expect(ctx.kept.size).toBe(300);
  expect(await ctx.storage.getAlarm()).not.toBeNull();

  // The object is gone before the next try: a new one finishes it, without waking a deleted scope's object.
  scope = new host.ScopeDO(ctx, own);
  await ctx.idle();
  await scope.alarm();
  await ctx.idle();
  const next = Sandbox.made[1]!;
  expect(next.calls).toEqual(["destroy"]);
  expect(ctx.kept.size).toBe(0);
  await expect(next.host.storage.put("late", 1)).rejects.toThrow("scope_deleted");
  await next.host.wakeAt(Date.now()); // Does nothing any more.
  await scope.destroyScope(0);
  await scope.alarm();
  await ctx.idle();
  expect(next.calls).toEqual(["destroy"]);
  expect(await ctx.storage.getAlarm()).toBeNull();
});
