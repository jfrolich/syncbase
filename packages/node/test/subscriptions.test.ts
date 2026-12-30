/**
 * Subscription sets on the real sequencer and fan-out (RFC 0004 section 8.9): a host sends the
 * complete set (a model hash per instant model, a hash per loaded slice) when it connects and
 * whenever it changes, and the fan-out sends a connection only the events carrying one of its
 * hashes. Each host is a host-backed store (`host-helpers.ts`) on a `WebSocketSyncTransport`.
 */
import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  type CommittedEvent,
  type CrdtFieldController,
  Model,
  type MutationOp,
  type ServerBatch,
  SimpleTextCrdtCodec,
  SimpleTextDoc,
  WebSocketSyncTransport,
  crdtField,
  defineCommand,
  encodeCompositeIndexKey,
  field,
  model,
  subscriptionHash,
} from "@syncbase/client";
import { autorun } from "@syncbase/reactive";
import { transportStore } from "../../client/test/transport-store.ts";
import { hostStore, memoryOpfs } from "../../runtime/test/host-helpers.ts";
import { createStandaloneSyncbaseServer } from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

@model({ name: "Team", loadStrategy: "instant" })
class Team extends Model {
  @field() accessor name = "";
}

@model({ name: "Issue", loadStrategy: "partial", indexes: [{ name: "team_state", fields: ["teamId", "done"] }, { name: "byTitle", fields: ["title"] }] })
class Issue extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
  @field({ type: "boolean" }) accessor done = false;
}

@model({ name: "Note", loadStrategy: "instant" })
class Note extends Model {
  @field() accessor title = "";
  @crdtField(SimpleTextCrdtCodec) accessor body!: CrdtFieldController<SimpleTextDoc>;
}

const GROUPS = ["g"];
const WS = "subscriptions-ws";

async function until(cond: () => boolean, what: string, timeoutMs = 5_000): Promise<void> {
  const start = Date.now();
  while (!cond()) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(1);
  }
}

const addIssue = defineCommand<string>({
  name: "addIssue",
  model: "Team",
  apply: ({ payload }) => [{ op: "put", model: "Issue", id: payload, fields: { title: "added", teamId: "t9" }, syncGroups: GROUPS }],
});

const bump = defineCommand<string>({
  name: "bump",
  model: "Team",
  apply: ({ id, current, payload }) => [{ op: "patch", model: "Team", id, fields: { name: `${current?.fields.name?.value}${payload}` } }],
});

async function withServer(run: (url: string) => Promise<void>, durableReceipts = false): Promise<void> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-subscriptions-"));
  const srv = await createStandaloneSyncbaseServer({
    workspaceId: WS,
    models: [Team, Issue],
    commands: [addIssue, bump],
    durableReceipts,
    dataDir: dir,
    port: 0,
    authenticate: (req) => {
      const user = new URL(req.url).searchParams.get("token") ?? req.headers.get("authorization")?.slice(7);
      return user ? { workspaceId: WS, userId: user, syncGroups: GROUPS } : null;
    },
  });
  try {
    await run(srv.url);
  } finally {
    srv.close();
    rmSync(dir, { recursive: true, force: true });
  }
}

/** A host-backed store whose live events (what the fan-out sent it) are recorded by row id. */
function subject(url: string, opfs: ReturnType<typeof memoryOpfs>, add = addIssue) {
  const transport = new WebSocketSyncTransport({ baseUrl: url, token: "alice", userId: "alice" });
  const live: string[] = [];
  transport.onServerBatch((b: ServerBatch) => {
    for (const ev of b.events) live.push(ev.op.id);
  });
  const h = hostStore({ models: [Team, Issue], commands: [add, bump], transport, opfs, userId: "alice", syncGroups: GROUPS, clientId: "alice-host" });
  return { ...h, live };
}

/** Another client that writes. */
function writer(url: string) {
  const store = transportStore({
    models: [Team, Issue],
    transport: new WebSocketSyncTransport({ baseUrl: url, token: "bob", userId: "bob" }),
    userId: "bob",
    syncGroups: GROUPS,
  });
  return {
    store,
    async team(id: string): Promise<void> {
      await store.create(Team, { name: id }, { id, syncGroups: GROUPS }).save();
    },
    async issue(id: string, teamId: string, title = id): Promise<void> {
      await store.create(Issue, { title, teamId }, { id, syncGroups: GROUPS }).save();
    },
  };
}

describe("subscription sets on the real fan-out (RFC 0004 section 8.9)", () => {
  test("a host that reconnects with restored slices gets live updates of instant models and of slices it loads later, and none of a slice it never loaded", async () => {
    await withServer(async (url) => {
      const bob = writer(url);
      await bob.store.connect();
      await bob.team(rid("team-0"));
      await bob.issue(rid("i-t1-0"), "t1");

      // First session: the slice t1 is loaded and saved with the replica.
      const opfs = memoryOpfs();
      const first = subject(url, opfs);
      await first.store.connect();
      await first.settled();
      await first.store.where(Issue, "teamId", "t1").load();
      await first.settled();
      expect(first.confirmed("Issue", rid("i-t1-0"))).not.toBeNull();
      await first.flush();
      first.dispose();

      // A reload: the host restores the slice and connects with it.
      const a = subject(url, opfs);
      await a.store.connect();
      await a.settled();
      expect(a.confirmed("Team", rid("team-0"))).not.toBeNull();

      // (a) An instant model's update written by another client arrives live.
      await bob.team(rid("team-1"));
      await until(() => a.confirmed("Team", rid("team-1")) !== null, "the instant model's live update");
      expect(a.live).toContain(rid("team-1"));

      // The restored slice still gets its updates.
      await bob.issue(rid("i-t1-1"), "t1");
      await until(() => a.confirmed("Issue", rid("i-t1-1")) !== null, "the restored slice's live update");

      // A row leaving the slice reaches it too (the event carries the hashes of the row before).
      const moved = await bob.store.load(Issue, rid("i-t1-1"));
      moved!.teamId = "t9";
      await moved!.save();
      await until(() => a.confirmed("Issue", rid("i-t1-1")) === null, "the row to leave the slice");

      // (b) A slice loaded after the connect gets its live updates.
      await a.store.where(Issue, "teamId", "t2").load();
      await a.settled();
      await bob.issue(rid("i-t2-0"), "t2");
      await until(() => a.confirmed("Issue", rid("i-t2-0")) !== null, "the later slice's live update");
      expect(a.live).toContain(rid("i-t2-0"));

      // (c) A slice it never loaded: its event is not sent (the later event is, in commit order).
      await bob.issue(rid("i-t3-0"), "t3");
      await bob.team(rid("team-after-t3"));
      await until(() => a.live.includes(rid("team-after-t3")), "the event committed after the unloaded slice's");
      expect(a.live).not.toContain(rid("i-t3-0"));
      expect(a.confirmed("Issue", rid("i-t3-0"))).toBeNull();

      a.dispose();
      bob.store.dispose();
    });
  }, 30_000);

  test("a fresh host gets no events of a slice it never loaded, and still those of a list the tab closed", async () => {
    await withServer(async (url) => {
      const bob = writer(url);
      await bob.store.connect();
      await bob.team(rid("team-0"));

      const a = subject(url, memoryOpfs());
      await a.store.connect();
      await a.settled();
      expect(a.confirmed("Team", rid("team-0"))).not.toBeNull();

      // (c) Without restored slices too: its set names the instant models, so it is never empty.
      await bob.issue(rid("i-t3-0"), "t3");
      await bob.team(rid("team-1"));
      await until(() => a.live.includes(rid("team-1")), "the instant model's live update");
      expect(a.live).not.toContain(rid("i-t3-0"));

      // (d) A slice loaded, then closed: it stays current.
      const col = a.store.where(Issue, "teamId", "t4");
      await col.load();
      await a.settled();
      a.store.dehydrateSlice(col);
      await a.settled();
      await bob.issue(rid("i-t4-0"), "t4");
      await until(() => a.confirmed("Issue", rid("i-t4-0")) !== null, "the closed list's live update");

      a.dispose();
      bob.store.dispose();
    });
  }, 30_000);
});

test.each(["live", "after a reconnect"])("a slice of a declared index follows rows that enter, change and leave it (%s)", async (how) => {
  await withServer(async (url) => {
    const bob = writer(url);
    await bob.store.connect();
    for (const id of ["enters", "changes", "leaves", "outside"]) await bob.issue(rid(id), id === "enters" ? "t2" : "t1", id);
    const edit = async (id: string, fields: Partial<Pick<Issue, "title" | "teamId" | "done">>) => {
      const row = (await bob.store.load(Issue, id))!;
      Object.assign(row, fields);
      await row.save();
    };
    await edit(rid("outside"), { done: true });
    const a = subject(url, memoryOpfs());
    await a.store.connect();
    await a.host.host.sync.loadPartial([
      // `0` is how the engine's own index keys spell `false`.
      { model: "Issue", indexName: "team_state", keyValue: how === "live" ? encodeCompositeIndexKey(["t1", false]) : "t1\x1f0" },
      { model: "Issue", indexName: "byTitle", keyValue: "renamed" },
    ]);
    await a.settled();
    const held = () => Object.fromEntries(["enters", "changes", "leaves", "outside", "elsewhere", "new"].map(id => {
      const fields = a.confirmed("Issue", rid(id))?.fields;
      return [id, fields && [fields.title?.value, fields.teamId?.value, fields.done?.value]];
    }));
    expect(held()).toMatchObject({ enters: undefined, changes: ["changes", "t1", false], leaves: ["leaves", "t1", false], outside: undefined });
    if (how !== "live") a.store.disconnect();

    await edit(rid("outside"), { title: "never sent" });
    await edit(rid("enters"), { teamId: "t1" });
    await edit(rid("changes"), { title: "still in" });
    await edit(rid("leaves"), { done: true });
    await bob.issue(rid("elsewhere"), "t2");
    await edit(rid("elsewhere"), { title: "renamed" });
    await bob.issue(rid("new"), "t1", "new");
    await bob.team(rid("last"));
    if (how !== "live") await a.store.connect();
    await until(() => a.confirmed("Team", rid("last")) !== null, "the last event");
    await a.settled();
    // A row that left is gone, or has its new values: no slice shows it either way.
    const { leaves, ...rest } = held();
    expect(rest).toEqual({ enters: ["enters", "t1", false], changes: ["still in", "t1", false], outside: undefined,
      elsewhere: ["renamed", "t2", false], new: ["new", "t1", false] });
    expect(leaves?.[2]).not.toBe(false);
    const titles = async (index: string, key: string) => (await a.store.where(Issue, index, key, { orderBy: "title" }).load()).map((row) => row.title);
    expect(await titles("team_state", encodeCompositeIndexKey(["t1", false]))).toEqual(["enters", "new", "still in"]);
    expect(await titles("team_state", encodeCompositeIndexKey(["t1", true]))).toEqual(["leaves", "never sent"]);
    expect(await titles("byTitle", "renamed")).toEqual(["renamed"]);
    a.dispose();
    bob.store.dispose();
  });
}, 30_000);

test.each(["live", "offline"])("a host's own writes to rows outside its slices are confirmed, and it follows those rows (%s)", async (how) => {
  await withServer(async (url) => {
    const bob = writer(url);
    await bob.store.connect();
    for (const id of ["leaves", "raced"]) await bob.issue(rid(id), "t1", id);
    const a = subject(url, memoryOpfs());
    await a.store.connect();
    await a.store.where(Issue, "teamId", "t1").load();
    await a.settled();
    // Only the slice `t1` holds both rows.
    const [leaves, raced] = ["leaves", "raced"].map((id) => a.store.get(Issue, rid(id))!) as [Issue, Issue];
    if (how === "offline") a.store.disconnect();

    await a.store.create(Issue, { title: "far", teamId: "t9" }, { id: rid("far"), syncGroups: GROUPS }).save();
    leaves.teamId = "t9";
    await leaves.save();
    raced.title = "mine";
    await raced.save();
    // Another client takes the row out of the slice; the server may see that write first.
    const moved = (await bob.store.load(Issue, rid("raced")))!;
    moved.teamId = "t9";
    await moved.save();
    if (how === "offline") await a.store.connect();

    await until(() => a.store.pendingCount === 0, "the writes to be confirmed");
    const held = (id: string) => {
      const fields = a.confirmed("Issue", rid(id))?.fields;
      return fields && [fields.title?.value, fields.teamId?.value];
    };
    await until(() => held("raced")?.join() === "mine,t9", "both changes of the raced row");
    expect([held("far"), held("leaves")]).toEqual([["far", "t9"], ["leaves", "t9"]]);
    for (const id of ["far", "leaves", "raced"]) {
      const row = (await bob.store.load(Issue, rid(id)))!;
      row.title = `${id} again`;
      await row.save();
      await until(() => held(id)?.[0] === `${id} again`, `another client's change of ${id}`);
    }
    a.dispose();
    bob.store.dispose();
  });
}, 30_000);

test("more writes than a server takes in one message all commit", async () => {
  await withServer(async (url) => {
    const transport = new WebSocketSyncTransport({ baseUrl: url, token: "alice", userId: "alice" });
    const committed = new Set<string>();
    transport.onServerBatch((b) => b.events.forEach((ev) => committed.add(ev.op.id)));
    await transport.connect({ clientId: "a", userId: "alice", syncGroups: GROUPS, lastSeq: 0, subscriptions: [] });
    const ids = Array.from({ length: 501 }, (_, i) => rid(`w-${i}`));
    await transport.sendMutations(ids.map((id, i) => ({ localSeq: i + 1, clientEventId: id, op: { op: "put", model: "Team", id, fields: { name: "n" }, syncGroups: GROUPS } })));
    await until(() => committed.size === ids.length, "every write's event");
    transport.disconnect();
  });
}, 30_000);

test("a host follows the rows its command changed, also after a restart with the command still waiting", async () => {
  await withServer(async (url) => {
    const bob = writer(url);
    await bob.store.connect();
    await bob.team(rid("team"));
    const opfs = memoryOpfs();
    let a = subject(url, opfs);
    await a.store.connect();
    const changedByBob = async (id: string) => {
      await until(() => a.store.pendingCount === 0, "the command to be confirmed");
      const row = (await bob.store.load(Issue, rid(id)))!;
      row.title = "by bob";
      await row.save();
      await until(() => a.confirmed("Issue", rid(id))?.fields.title?.value === "by bob", `bob's change of ${id}`);
    };
    await a.store.runCommand(addIssue, rid("team"), rid("added"));
    await changedByBob("added");
    a.store.disconnect();
    await a.store.runCommand(addIssue, rid("team"), rid("waited"));
    await a.settled();
    a.dispose();
    a = subject(url, opfs);
    await a.store.connect();
    await changedByBob("waited");
    a.dispose();
    bob.store.dispose();
  });
}, 30_000);

test("a command that changes rows only the server knows of is acknowledged", async () => {
  await withServer(async (url) => {
    const a = subject(url, memoryOpfs(), defineCommand<string>({ name: "addIssue", model: "Team", serverOnly: true }));
    await a.store.connect();
    await a.store.create(Team, { name: "team" }, { id: rid("team"), syncGroups: GROUPS }).save();
    await a.store.runCommand(addIssue, rid("team"), rid("added"));
    await until(() => a.store.pendingCount === 0, "the command to be acknowledged");
    expect(a.live).not.toContain(rid("added"));
    expect((await a.store.load(Issue, rid("added")))?.title).toBe("added");
    a.dispose();
  });
}, 30_000);

test("a client that declares a server-only model gets no row of it and cannot write one", async () => {
  @model({ name: "Secret", syncMode: "server-only" })
  class Secret extends Model {
    @field() accessor title = "";
  }
  const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-server-only-"));
  const fill = defineCommand({ name: "fill", model: "Team", serverOnly: true });
  const srv = await createStandaloneSyncbaseServer({ workspaceId: WS, models: [Team, Secret], dataDir: dir, port: 0,
    authenticate: () => ({ workspaceId: WS, userId: "alice", syncGroups: GROUPS }),
    serverCommands: [{ name: "fill", model: "Team", execute: ({ id }): MutationOp[] => [
      { op: "put", model: "Team", id, fields: { name: "filled" }, syncGroups: GROUPS },
      { op: "put", model: "Secret", id: rid("secret"), fields: { title: "hidden" }, syncGroups: GROUPS }] }] });
  const { store, dispose } = hostStore({ models: [Team, Secret], commands: [fill], userId: "alice", syncGroups: GROUPS, clientId: "c", opfs: memoryOpfs(),
    transport: new WebSocketSyncTransport({ baseUrl: srv.url, token: "alice", userId: "alice" }) });
  try {
    await store.connect();
    await store.runCommand(fill, rid("team"), null);
    await until(() => store.pendingCount === 0, "the command's result");
    expect((await store.load(Team, rid("team")))?.name).toBe("filled");
    expect(await srv.sequencer.getAuthoritativeRow("Secret", rid("secret"))).toBeTruthy();
    expect(await store.load(Secret, rid("secret"))).toBeUndefined();
    expect(store.query(Secret).all()).toEqual([]);
    await expect(store.remoteQuery({ model: "Secret" })).rejects.toThrow("unknown model: Secret");
    expect(() => store.create(Secret, { title: "mine" }).save()).toThrow("Cannot write a server-only model");
  } finally {
    dispose();
    srv.close();
    rmSync(dir, { recursive: true, force: true });
  }
}, 30_000);

test("a command shows once on its sender when the server keeps receipts, also when only a catch-up brings its result", async () => {
  await withServer(async (url) => {
    const a = subject(url, memoryOpfs());
    await a.store.connect();
    await a.store.create(Team, { name: "" }, { id: rid("team"), syncGroups: GROUPS }).save();
    await until(() => a.store.pendingCount === 0, "the create");
    const shown: string[] = [];
    const stop = autorun(() => { shown.push(a.store.get(Team, rid("team"))!.name); });
    for (const payload of ["1", "2", "3"]) {
      await a.store.runCommand(bump, rid("team"), payload);
      await until(() => a.store.pendingCount === 0, "the command");
      await a.settled();
    }
    a.store.disconnect();
    await a.store.runCommand(bump, rid("team"), "4");
    // The first connection commits the command and loses the answer.
    const lost = new WebSocketSyncTransport({ baseUrl: url, token: "alice", userId: "alice" });
    const [write] = a.host.host.opfsHost!.liveWrites();
    let committed = false;
    lost.onServerBatch(() => { committed = true; });
    await lost.connect({ clientId: "lost", userId: "alice", syncGroups: GROUPS, lastSeq: 0, subscriptions: [] });
    await lost.sendMutations([write!]);
    await until(() => committed, "the commit");
    lost.disconnect();
    await a.store.connect();
    await until(() => a.store.pendingCount === 0, "the command to be confirmed");
    await a.settled();
    stop();
    expect(shown).toEqual(["", "1", "12", "123", "1234"]);
    a.dispose();
  }, true);
}, 30_000);

test.each([true, false])("a catch-up with more subscriptions than a URL holds is still filtered (binary: %s)", async (binary) => {
  await withServer(async (url) => {
    const bob = writer(url);
    await bob.store.connect();
    await bob.issue(rid("in"), "t1");
    await bob.issue(rid("out"), "t2");
    await until(() => bob.store.pendingCount === 0, "both writes to be confirmed");
    const transport = new WebSocketSyncTransport({ baseUrl: url, token: "alice", userId: "alice", binary });
    const subscriptions = [subscriptionHash("Issue", "teamId", "t1"), ...Array.from({ length: 5_000 }, (_, i) => 4_000_000_000 + i)];
    const delta = await transport.fetchDelta(0, GROUPS, { subscriptions });
    expect(delta.events.map((ev) => ev.op.id)).toEqual([rid("in")]);
    bob.store.dispose();
  });
}, 30_000);

describe("a command's ops on rows of other sync groups (RFC 0004 section 10.9)", () => {
  const touchBoth = defineCommand<string>({
    name: "touchBoth",
    model: "Team",
    apply: ({ id, payload }) => [
      { op: "patch", model: "Team", id, fields: { name: `${payload} (own)` } },
      { op: "patch", model: "Team", id: rid("t-g2"), fields: { name: `${payload} (other)` } },
    ],
  });
  // A command that folds the CRDT field of a row in another group into a checkpoint.
  const foldOther = defineCommand<string>({
    name: "foldOther",
    model: "Team",
    apply: ({ id, payload }) => {
      const doc = new SimpleTextDoc();
      doc.append("bob", `${payload} folded`, 1, "bob-1");
      return [
        { op: "patch", model: "Team", id, fields: { name: `${payload} (own)` } },
        { op: "crdtCheckpoint", model: "Note", id: rid("n-g2"), field: "body", checkpoint: SimpleTextCrdtCodec.encodeState(doc), coveredSeq: 0 },
      ];
    },
  });
  // A command that moves its own row from g1 to g2 and patches a row of g2.
  const moveAndTouch = defineCommand<string>({
    name: "moveAndTouch",
    model: "Team",
    apply: ({ id, payload }) => [
      { op: "put", model: "Team", id, fields: { name: `${payload} (moved)` }, syncGroups: ["g2"] },
      { op: "patch", model: "Team", id: rid("t-g2"), fields: { name: `${payload} (other)` } },
    ],
  });
  const commands = [touchBoth, foldOther, moveAndTouch];
  const models = [Team, Issue, Note];
  const groupsOf: Record<string, string[]> = { alice: ["g1"], carol: ["g2"], bob: ["g1", "g2"] };

  type Listener = { transport: WebSocketSyncTransport; seen: string[][]; events: CommittedEvent[]; wire: string[]; evicted: string[] };

  /** A server with rows t-g1 (g1), t-g2 and n-g2 (g2), written by bob, and what alice (g1) and carol (g2) are sent after. */
  async function world(run: (w: {
    url: string;
    bob: ReturnType<typeof transportStore>;
    alice: Listener;
    carol: Listener;
  }) => Promise<void>): Promise<void> {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-subops-"));
    const srv = await createStandaloneSyncbaseServer({
      workspaceId: WS,
      models,
      commands,
      dataDir: dir,
      port: 0,
      authenticate: (req) => {
        const user = new URL(req.url).searchParams.get("token") ?? req.headers.get("authorization")?.slice(7);
        return user ? { workspaceId: WS, userId: user, syncGroups: groupsOf[user] ?? [] } : null;
      },
    });
    const transports: WebSocketSyncTransport[] = [];
    try {
      const bob = transportStore({
        models,
        commands,
        transport: new WebSocketSyncTransport({ baseUrl: srv.url, token: "bob", userId: "bob" }),
        userId: "bob",
        syncGroups: groupsOf.bob,
      });
      await bob.connect();
      await bob.create(Team, { name: "one" }, { id: rid("t-g1"), syncGroups: ["g1"] }).save();
      await bob.create(Team, { name: "two" }, { id: rid("t-g2"), syncGroups: ["g2"] }).save();
      await bob.create(Note, { title: "note" }, { id: rid("n-g2"), syncGroups: ["g2"] }).save();
      // What each connection is sent: the rows each event's ops touch.
      const listen = (user: string) => {
        const transport = new WebSocketSyncTransport({ baseUrl: srv.url, token: user, userId: user });
        transports.push(transport);
        const seen: string[][] = [];
        const events: CommittedEvent[] = [];
        const wire: string[] = [];
        const evicted: string[] = [];
        transport.onServerBatch((b: ServerBatch) => {
          for (const k of b.evictedKeys ?? []) evicted.push(`${k.model}/${k.id}`);
          for (const ev of b.events) {
            seen.push(ev.op.op === "batch" ? ev.op.ops.map((o) => `${o.op}:${o.id}`) : [`${ev.op.op}:${ev.op.id}`]);
            events.push(ev);
            wire.push(JSON.stringify(ev, (_k, v) => (v instanceof Uint8Array ? new TextDecoder().decode(v) : v)));
          }
        });
        return { transport, seen, events, wire, evicted };
      };
      const alice = listen("alice");
      const carol = listen("carol");
      for (const [user, c] of [["alice", alice], ["carol", carol]] as const) {
        await c.transport.connect({ clientId: `${user}-c`, userId: user, syncGroups: groupsOf[user]!, lastSeq: 3, subscriptions: [] });
      }
      await run({ url: srv.url, bob, alice, carol });
      bob.dispose();
    } finally {
      for (const t of transports) t.disconnect();
      srv.close();
      rmSync(dir, { recursive: true, force: true });
    }
  }

  test("each connection gets the ops on rows of its own groups only, also when the command's own row is not one of them", async () => {
    await world(async ({ bob, alice, carol }) => {
      await bob.runCommand(touchBoth, rid("t-g1"), "x");
      await until(() => alice.seen.length > 0 && carol.seen.length > 0, "the command's event at both connections");
      // alice (g1) gets the command's own row, not the g2 row's patch; carol (g2) gets that patch.
      expect(alice.seen).toEqual([[`patch:${rid("t-g1")}`]]);
      expect(carol.seen).toEqual([[`patch:${rid("t-g2")}`]]);
      // carol does not see the command's own row: nothing of it reaches her (its fields, its
      // groups, the groups it left) but its model and id, which name the batch.
      const ev = carol.events[0]!;
      expect(ev.syncGroups).toBeUndefined();
      expect(ev.routes).toBeUndefined();
      expect(ev.op).toMatchObject({ op: "batch", model: "Team", id: rid("t-g1") });
      expect((ev.op as { syncGroups?: string[] }).syncGroups).toBeUndefined();
      expect(carol.wire.join("")).not.toContain('"g1"');
      expect(carol.wire.join("")).not.toContain("x (own)");
    });
  }, 30_000);

  test("a CRDT checkpoint a command writes on a row of another group goes only to that row's groups", async () => {
    await world(async ({ bob, alice, carol }) => {
      await bob.runCommand(foldOther, rid("t-g1"), "y");
      await until(() => alice.seen.length > 0 && carol.seen.length > 0, "the command's event at both connections");
      // The checkpoint carries its row's groups (a checkpoint had none, so every connection got it).
      expect(alice.seen).toEqual([[`patch:${rid("t-g1")}`]]);
      expect(alice.wire.join("")).not.toContain("y folded");
      expect(carol.seen).toEqual([[`crdtCheckpoint:${rid("n-g2")}`]]);
      expect(carol.wire.join("")).toContain("y folded");
      expect(carol.wire.join("")).not.toContain("y (own)");
    });
  }, 30_000);

  test("a command that moves its own row to other groups keeps its ops on other rows", async () => {
    await world(async ({ bob, alice, carol }) => {
      await bob.runCommand(moveAndTouch, rid("t-g1"), "z");
      await until(() => alice.evicted.length > 0 && carol.events.length > 0, "the command's event at both connections");
      // alice (g1) loses the row and sees nothing of g2.
      expect(alice.evicted).toEqual([`Team/${rid("t-g1")}`]);
      expect(alice.wire.join("")).not.toContain("z (");
      // carol (g2) gets the moved row whole and the patch of t-g2 (which the event dropped).
      expect(carol.seen).toEqual([[`put:${rid("t-g1")}`, `patch:${rid("t-g2")}`]]);
      expect(carol.wire.join("")).toContain("z (moved)");
      expect(carol.wire.join("")).toContain("z (other)");
      // The log keeps the patch too: a connection catching up from before the command gets it.
      const delta = await carol.transport.fetchDelta!(3, groupsOf.carol!, { limit: 100 });
      const op = delta.events.find((e) => e.seq === carol.events[0]!.seq)!.op;
      expect(op.op === "batch" ? op.ops.map((o) => `${o.op}:${o.id}`) : [op.op]).toEqual([`put:${rid("t-g1")}`, `patch:${rid("t-g2")}`]);
    });
  }, 30_000);

  test("a row a command moves into a host's groups shows on that host (a patch of a row it lacks stays hidden)", async () => {
    await world(async ({ bob, url }) => {
      const carol = hostStore({
        models,
        commands,
        transport: new WebSocketSyncTransport({ baseUrl: url, token: "carol", userId: "carol" }),
        opfs: memoryOpfs(),
        userId: "carol",
        syncGroups: groupsOf.carol,
        clientId: "carol-host",
      });
      await carol.store.connect();
      await carol.settled();
      expect(carol.confirmed("Team", rid("t-g1"))).toBeNull();
      await bob.runCommand(moveAndTouch, rid("t-g1"), "z");
      await until(() => carol.confirmed("Team", rid("t-g1")) !== null, "the moved row at carol's host");
      await carol.settled();
      expect((await carol.store.load(Team, rid("t-g1")))?.name).toBe("z (moved)");
      expect((await carol.store.load(Team, rid("t-g2")))?.name).toBe("z (other)");
      carol.store.dispose();
      carol.host.host.dispose();
    });
  }, 30_000);
});
