import { expect, test } from "bun:test";
import type { MutationOp, SchemaDescriptor } from "@syncbase/client";
import {
  MemoryObjectStore, ObjectEpochWalStore, SyncScope, WorkspaceFanout, WorkspaceSequencer, createSyncbaseWorker, defineOutboxHandler, defineServerCommand,
  objectStoreAsR2Bucket, scopeStoragePrefix, type HibernatableWebSocket, type OutboxContext, type WorkspaceSequencerOptions,
} from "../src/index.ts";
import { bunSqlite, entry, patch as patchIssue, put as putIssue } from "./phase3-helpers.ts";
import { acl, common as base, source } from "./scope-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const { Team, Issue } = base.schema.models as Record<string, SchemaDescriptor["models"][string]>;
const secret = (model: typeof Team, name: string) => ({ ...model!, name, syncMode: "server-only" as const, loadStrategy: "explicit" as const, allowedSyncGroupPrefixes: [] });
const schema: SchemaDescriptor = { models: { Team: Team!, Issue: Issue!, Note: secret(Team, "Note"), ScopeNote: secret(Issue, "ScopeNote") } };
const common = { ...base, schema };
const put = (id: string, fields: Record<string, string>, groups: string[], model: string): MutationOp => ({ ...putIssue(id, fields, groups), model });
const patch = (id: string, fields: Record<string, string>, model: string): MutationOp => ({ ...patchIssue(id, fields), model });
const HIDDEN = "TOPSECRET", id = rid("shown"), hidden = rid("hidden");

/** The same scenario in the workspace and in a session's scope. */
const places = [
  { name: "workspace", scopeKey: undefined, shown: "Team", note: "Note", path: "" },
  { name: "scope", scopeKey: "session:eng", shown: "Issue", note: "ScopeNote", path: "/scopes/session%3Aeng" },
];

function setup({ scopeKey, shown, note, path }: (typeof places)[number]) {
  const objectStore = new MemoryObjectStore();
  const contexts: OutboxContext[] = [];
  const fields = { teamId: "eng", title: HIDDEN };
  const command = (name: string, model: string, execute: Parameters<typeof defineServerCommand>[0]["execute"]) => defineServerCommand({ name, model, execute });
  const sql = bunSqlite();
  const options: Omit<WorkspaceSequencerOptions, "scopeAcl" | "scopeKey"> = { ...common, objectStore, sql, flushThresholdEvents: 1000, outboxHost: { changed() {} },
    commands: [{ name: "shared", model: shown, apply: () => [put(hidden, fields, [], note)] }],
    serverCommands: [
      command("both", shown, () => ({ mutations: [put(id, { teamId: "eng", title: "open" }, ["team:a"], shown), put(hidden, fields, [], note)],
        outbox: [{ id: "job", topic: "work", payload: null }] })),
      // Named by its own hidden row, and writes a row clients see.
      command("own", note, ({ current }) => [patch(hidden, { title: `${HIDDEN}2` }, note), patch(id, { title: `saw ${current?.fields.title?.value}`.length.toString() }, shown)]),
      command("quiet", shown, () => [patch(hidden, { title: `${HIDDEN}3` }, note)]),
      command("drop", note, () => [{ op: "delete", model: note, id: hidden }]),
    ],
    outbox: { handlers: [defineOutboxHandler({ topic: "work", async run(_, ctx) { contexts.push(ctx); await new Promise(() => {}); } })] } };
  const scope = scopeKey ? new SyncScope({ ...options, scopeKey, acl }) : undefined;
  let fanout: WorkspaceFanout | undefined = scope?.fanout;
  const seq = scope?.sequencer ?? new WorkspaceSequencer({ ...options, fanoutTargets: [{ broadcastDelta: b => fanout!.broadcastDelta(b) }] });
  fanout ??= new WorkspaceFanout({}, seq);

  const live: string[] = [];
  let att: unknown;
  const ws: HibernatableWebSocket = { send: m => void live.push(String(m)), close() {}, serializeAttachment: a => { att = structuredClone(a); }, deserializeAttachment: () => att };
  fanout.acceptClient(ws, { clientId: "c", userId: "alice", syncGroups: ["team:a"], subscriptions: [], scopeAuthorized: !!scope });

  const worker = createSyncbaseWorker({ ...common, authenticate: async () => ({ workspaceId: "org", userId: "alice", syncGroups: ["team:a"] }),
    authorizeScope: () => ({ allowed: true, acl }), getScope: () => scope!, getSequencer: () => seq, getFanout: () => fanout!,
    getR2: () => objectStoreAsR2Bucket(objectStore), getObjectStore: () => objectStore, upgradeToFanout: async () => new Response() });
  const read = async (route: string, body?: unknown) => {
    const res = await worker.fetch(new Request(`https://app/sync${path}/${route}`, body === undefined ? {} : { method: "POST", body: JSON.stringify(body), headers: { "content-type": "application/json" } }), undefined);
    return `${res.status} ${await res.text()}`;
  };
  const mutate = (key: string, op: unknown) => read("mutate", { mutations: [{ clientEventId: key, localSeq: 0, op }] });
  const run = (name: string, model = shown) => mutate(name, { op: "command", name, model, id: model === note ? hidden : id, payload: null });
  return { seq, scope, live, read, mutate, run, contexts, fanout, ws };
}

const expectHidden = (text: string) => {
  expect(text).not.toContain(HIDDEN);
  expect(text).not.toContain(hidden);
};

test.each(places)("no read or message carries a server-only row, and the backend reads it ($name)", async place => {
  const { seq, scope, live, read, run, contexts } = setup(place);
  const { note, shown } = place;
  const answers = [await run("both"), await run("own", note), await run("quiet")];
  // Every command is confirmed to its caller, also the one that changed hidden rows only.
  for (const [i, name] of ["both", "own", "quiet"].entries()) expect(answers[i]).toContain(`"ackedClientEventIds":["${name}"]`);
  expect((await seq.getAuthoritativeRow(note, hidden))?.fields.title?.value).toBe(`${HIDDEN}3`);

  const reads = async () => {
    const out = [await read("bootstrap"), await read("delta?lastSeq=0"), await read(`partial?model=${note}&index=teamId&value=eng`),
      await read("partial-batch", { requests: [{ model: note, indexName: "teamId", keyValue: "eng" }] })];
    for (const route of ["query", "explain"]) out.push(await read(route, { spec: { model: note }, analyze: true }));
    out.push(await read("aggregate", { spec: { model: note, aggregate: { groupBy: [], measures: [{ op: "count", as: "n" }] } } }));
    for (const text of out) expectHidden(text);
    for (const text of out.slice(2)) expect(text).toStartWith(`400 {"error":"unknown model: ${note}"`);
    // The controls: the row beside it does arrive.
    if (scope) expect(out[0]).toContain(id);
    expect(out[1]).toContain(id);
  };
  await reads();
  await seq.flushL0ToR2();
  await reads(); // From segments and delta packs.

  await seq.outboxRunner.wake().catch(() => {});
  const ctx = contexts[0]!;
  expect((await ctx.getRow(note, hidden))?.fields.title?.value).toBe(`${HIDDEN}3`);
  expect((await ctx.query({ model: note })).hits.map(h => h.id)).toEqual([hidden]);
  if (scope) await expect(ctx.stream(note, hidden, "title", HIDDEN)).rejects.toThrow("server-only");

  expect(await run("drop", note)).toContain('"ackedClientEventIds":["drop"]');
  expect(await seq.getAuthoritativeRow(note, hidden)).toBeNull();
  expect(live.join()).toContain(id);
  expect(live.join()).toContain(shown);
  expectHidden(live.join() + await read("delta?lastSeq=0") + answers.join());
  scope?.dispose();
});

test.each(places)("a socket hears that its command is done when it changed hidden rows only ($name)", async place => {
  const { scope, live, run, fanout, ws } = setup(place);
  await run("both");
  live.length = 0;
  await fanout.onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations: [
    { clientEventId: "ws", localSeq: 1, op: { op: "command", name: "quiet", model: place.shown, id, payload: null } }] }));
  expect(live.map(m => JSON.parse(m).batch)).toContainEqual({ events: [], rejected: [], ackedClientEventIds: ["ws"], headSeq: 0 });
  expectHidden(live.join());
  scope?.dispose();
});

test("a remote worker's answer leaves out what its command did to a server-only row", async () => {
  const scope = new SyncScope({ ...common, acl, scopeKey: source.scopeKey, sql: bunSqlite(), objectStore: new MemoryObjectStore(), outboxHost: { changed() {} },
    serverCommands: [defineServerCommand({ name: "start", model: "Issue", execute: () => ({
      mutations: [put(id, { teamId: "eng", title: "open" }, [], "Issue")], outbox: [{ id: "job", topic: "work", payload: null }] }) }),
    defineServerCommand({ name: "finish", model: "Issue", execute: () => [patch(id, { title: "done" }, "Issue"), put(hidden, { teamId: "eng", title: HIDDEN }, [], "ScopeNote")] })],
    outbox: { handlers: [defineOutboxHandler({ topic: "work", remote: { allow: () => true, commands: ["finish"] } })] } });
  const worker = { userId: "alice", syncGroups: acl.syncGroups };
  await scope.commitBatch(entry("start", [{ op: "command", name: "start", model: "Issue", id, payload: null }]));
  const { job } = await scope.remoteJob(worker, { action: "claim", topic: "work" }) as { job: { id: string; leaseToken: string } };
  const answer = JSON.stringify(await scope.remoteJob(worker, { action: "commitAndAck", id: job.id, leaseToken: job.leaseToken, command: { name: "finish", id, payload: null } }));
  expect(answer).toContain("done");
  expectHidden(answer);
  expect(await scope.sequencer.getAuthoritativeRow("ScopeNote", hidden)).toBeTruthy();
  scope.dispose();
});

test("a scope that restarts goes on after commits of server-only rows alone", async () => {
  const objectStore = new MemoryObjectStore();
  const projected: string[] = [];
  const open = (ownerEpoch: number) => new SyncScope({ ...common, acl, objectStore, scopeKey: source.scopeKey, ownerEpoch, deltaPacks: true,
    walStore: new ObjectEpochWalStore(objectStore, scopeStoragePrefix("org", source.scopeKey)),
    searchProjection: { projector: ({ rows }) => { projected.push(...rows.map(r => r.key.model)); return { upserts: [], deletes: [] }; }, sink: { async emit() {} } } });
  const first = open(1);
  const written = await first.sequencer.commitTrusted(entry("note", [put(hidden, { teamId: "eng", title: HIDDEN }, [], "ScopeNote")]));
  expect(written.rejected).toEqual([]);
  first.dispose();
  const next = open(2);
  await next.flushSearchProjection();
  expect(projected).toEqual(["ScopeNote"]); // The projector is the app's own code.
  next.dispose();
});

test.each(places)("only a server command writes a server-only row ($name)", async place => {
  const { seq, scope, mutate, run } = setup(place);
  const { note, shown } = place;
  const write = put(hidden, { teamId: "eng" }, [], note);
  await run("both");
  const before = seq.durableSeq;
  // The same answer whether or not the row exists.
  for (const [i, op] of [write, put(rid("new"), { teamId: "eng" }, [], note), patch(hidden, {}, note), { op: "delete", model: note, id: hidden },
    { op: "batch", model: shown, id, ops: [patch(id, { title: "x" }, shown), write] }].entries()) {
    expect(await mutate(`w${i}`, op)).toContain('"reason":"forbidden: server-only model"');
  }
  expect(await run("shared")).toContain('"reason":"forbidden: server-only model"');
  expect(seq.durableSeq).toBe(before);
  scope?.dispose();
});

test("sync groups segment server-only rows for the backend and never show them", async () => {
  const contexts: OutboxContext[] = [];
  const objectStore = new MemoryObjectStore();
  const seq = new WorkspaceSequencer({ ...common, sql: bunSqlite(), objectStore, outboxHost: { changed() {} },
    serverCommands: [defineServerCommand({ name: "fill", model: "Team", execute: () => ({
      mutations: ["session:1", "session:2"].map(g => put(rid(g), { title: g }, [g], "Note")), outbox: [{ id: "job", topic: "work", payload: null }] }) })],
    outbox: { handlers: [defineOutboxHandler({ topic: "work", async run(_, ctx) { contexts.push(ctx); await new Promise(() => {}); } })] } });
  expect((await seq.commitBatch(entry("fill", [{ op: "command", name: "fill", model: "Team", id, payload: null }]))).rejected).toEqual([]);
  await seq.outboxRunner.wake().catch(() => {});
  const ids = async (syncGroups?: string[]) => (await contexts[0]!.query({ model: "Note" }, { syncGroups })).hits.map(h => h.id).sort();
  expect(await ids(["session:1"])).toEqual([rid("session:1")]);
  expect(await ids()).toEqual([rid("session:1"), rid("session:2")].sort());
  // A client that holds the group still gets nothing.
  expect((await seq.readDelta(0, ["session:1"])).events).toEqual([]);
});
