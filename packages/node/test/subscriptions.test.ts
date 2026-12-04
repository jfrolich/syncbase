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
import { Model, type ServerBatch, WebSocketSyncTransport, defineCommand, field, model } from "@syncbase/client";
import { transportStore } from "../../client/test/transport-store.ts";
import { hostStore, memoryOpfs } from "../../runtime/test/host-helpers.ts";
import { createStandaloneSyncbaseServer } from "../src/index.ts";

@model({ name: "Team", loadStrategy: "instant" })
class Team extends Model {
  @field() accessor name = "";
}

@model({ name: "Issue", loadStrategy: "partial" })
class Issue extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
}

const GROUPS = ["g"];
const WS = "subscriptions-ws";

async function until(cond: () => boolean, what: string, timeoutMs = 5_000): Promise<void> {
  const start = Date.now();
  while (!cond()) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(5);
  }
}

async function withServer(run: (url: string) => Promise<void>): Promise<void> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-subscriptions-"));
  const srv = await createStandaloneSyncbaseServer({
    workspaceId: WS,
    models: [Team, Issue],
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
function subject(url: string, opfs: ReturnType<typeof memoryOpfs>) {
  const transport = new WebSocketSyncTransport({ baseUrl: url, token: "alice", userId: "alice" });
  const live: string[] = [];
  transport.onServerBatch((b: ServerBatch) => {
    for (const ev of b.events) live.push(ev.op.id);
  });
  const h = hostStore({ models: [Team, Issue], transport, opfs, userId: "alice", syncGroups: GROUPS, clientId: "alice-host" });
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
    async issue(id: string, teamId: string): Promise<void> {
      await store.create(Issue, { title: id, teamId }, { id, syncGroups: GROUPS }).save();
    },
  };
}

describe("subscription sets on the real fan-out (RFC 0004 section 8.9)", () => {
  test("a host that reconnects with restored slices gets live updates of instant models and of slices it loads later, and none of a slice it never loaded", async () => {
    await withServer(async (url) => {
      const bob = writer(url);
      await bob.store.connect();
      await bob.team("team-0");
      await bob.issue("i-t1-0", "t1");

      // First session: the slice t1 is loaded and saved with the replica.
      const opfs = memoryOpfs();
      const first = subject(url, opfs);
      await first.store.connect();
      await first.settled();
      await first.store.where(Issue, "teamId", "t1").load();
      await first.settled();
      expect(first.confirmed("Issue", "i-t1-0")).not.toBeNull();
      await first.flush();
      first.dispose();

      // A reload: the host restores the slice and connects with it.
      const a = subject(url, opfs);
      await a.store.connect();
      await a.settled();
      expect(a.confirmed("Team", "team-0")).not.toBeNull();

      // (a) An instant model's update written by another client arrives live.
      await bob.team("team-1");
      await until(() => a.confirmed("Team", "team-1") !== null, "the instant model's live update");
      expect(a.live).toContain("team-1");

      // The restored slice still gets its updates.
      await bob.issue("i-t1-1", "t1");
      await until(() => a.confirmed("Issue", "i-t1-1") !== null, "the restored slice's live update");

      // A row leaving the slice reaches it too (the event carries the hashes of the row before).
      const moved = await bob.store.load(Issue, "i-t1-1");
      moved!.teamId = "t9";
      await moved!.save();
      const teamOf = () => {
        const f = a.confirmed("Issue", "i-t1-1")?.fields.teamId;
        return f?.kind === "scalar" ? f.value : undefined;
      };
      await until(() => teamOf() === "t9", "the row to leave the slice");

      // (b) A slice loaded after the connect gets its live updates.
      await a.store.where(Issue, "teamId", "t2").load();
      await a.settled();
      await bob.issue("i-t2-0", "t2");
      await until(() => a.confirmed("Issue", "i-t2-0") !== null, "the later slice's live update");
      expect(a.live).toContain("i-t2-0");

      // (c) A slice it never loaded: its event is not sent (the later event is, in commit order).
      await bob.issue("i-t3-0", "t3");
      await bob.team("team-after-t3");
      await until(() => a.live.includes("team-after-t3"), "the event committed after the unloaded slice's");
      expect(a.live).not.toContain("i-t3-0");
      expect(a.confirmed("Issue", "i-t3-0")).toBeNull();

      a.dispose();
      bob.store.dispose();
    });
  }, 30_000);

  test("a fresh host gets no events of a slice it never loaded, and none of a slice after it unloads it", async () => {
    await withServer(async (url) => {
      const bob = writer(url);
      await bob.store.connect();
      await bob.team("team-0");

      const a = subject(url, memoryOpfs());
      await a.store.connect();
      await a.settled();
      expect(a.confirmed("Team", "team-0")).not.toBeNull();

      // (c) Without restored slices too: its set names the instant models, so it is never empty.
      await bob.issue("i-t3-0", "t3");
      await bob.team("team-1");
      await until(() => a.live.includes("team-1"), "the instant model's live update");
      expect(a.live).not.toContain("i-t3-0");

      // (d) A slice loaded, then unloaded: its events stop.
      const col = a.store.where(Issue, "teamId", "t4");
      await col.load();
      await a.settled();
      await bob.issue("i-t4-0", "t4");
      await until(() => a.live.includes("i-t4-0"), "the loaded slice's live update");
      a.store.dehydrateSlice(col);
      await a.settled();
      await Bun.sleep(50);
      await bob.issue("i-t4-1", "t4");
      await bob.team("team-2");
      await until(() => a.live.includes("team-2"), "the event committed after the unloaded slice's");
      expect(a.live).not.toContain("i-t4-1");
      expect(a.confirmed("Issue", "i-t4-1")).toBeNull();

      a.dispose();
      bob.store.dispose();
    });
  }, 30_000);
});

describe("a command's ops on rows of other sync groups (RFC 0004 section 10.9)", () => {
  const touchBoth = defineCommand<string>({
    name: "touchBoth",
    model: "Team",
    apply: ({ id, payload }) => [
      { op: "patch", model: "Team", id, fields: { name: `${payload} (own)` } },
      { op: "patch", model: "Team", id: "t-g2", fields: { name: `${payload} (other)` } },
    ],
  });
  const groupsOf: Record<string, string[]> = { alice: ["g1"], carol: ["g2"], bob: ["g1", "g2"] };

  test("each connection gets the ops on rows of its own groups only, also when the command's own row is not one of them", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-subops-"));
    const srv = await createStandaloneSyncbaseServer({
      workspaceId: WS,
      models: [Team, Issue],
      commands: [touchBoth],
      dataDir: dir,
      port: 0,
      authenticate: (req) => {
        const user = new URL(req.url).searchParams.get("token") ?? req.headers.get("authorization")?.slice(7);
        return user ? { workspaceId: WS, userId: user, syncGroups: groupsOf[user] ?? [] } : null;
      },
    });
    try {
      const bob = transportStore({
        models: [Team, Issue],
        commands: [touchBoth],
        transport: new WebSocketSyncTransport({ baseUrl: srv.url, token: "bob", userId: "bob" }),
        userId: "bob",
        syncGroups: groupsOf.bob,
      });
      await bob.connect();
      await bob.create(Team, { name: "one" }, { id: "t-g1", syncGroups: ["g1"] }).save();
      await bob.create(Team, { name: "two" }, { id: "t-g2", syncGroups: ["g2"] }).save();
      // What each connection is sent: the rows each event's ops touch.
      const listen = (user: string) => {
        const transport = new WebSocketSyncTransport({ baseUrl: srv.url, token: user, userId: user });
        const seen: string[][] = [];
        const wire: string[] = [];
        transport.onServerBatch((b: ServerBatch) => {
          for (const ev of b.events) {
            seen.push(ev.op.op === "batch" ? ev.op.ops.map((o) => o.id) : [ev.op.id]);
            wire.push(JSON.stringify(ev));
          }
        });
        return { transport, seen, wire };
      };
      const alice = listen("alice");
      const carol = listen("carol");
      for (const [user, c] of [["alice", alice], ["carol", carol]] as const) {
        await c.transport.connect({ clientId: `${user}-c`, userId: user, syncGroups: groupsOf[user]!, lastSeq: 2, subscriptions: [] });
      }
      await bob.runCommand(touchBoth, "t-g1", "x");
      await until(() => alice.seen.length > 0 && carol.seen.length > 0, "the command's event at both connections");
      // alice (g1) gets the command's own row, not the g2 row's patch; carol (g2) gets that patch.
      expect(alice.seen).toEqual([["t-g1"]]);
      expect(carol.seen).toEqual([["t-g2"]]);
      // carol does not see the command's own row: its event names none of that row's groups.
      expect(carol.wire.join("")).not.toContain('"g1"');
      alice.transport.disconnect();
      carol.transport.disconnect();
      bob.dispose();
    } finally {
      srv.close();
      rmSync(dir, { recursive: true, force: true });
    }
  }, 30_000);
});
