import { describe, expect, test } from "bun:test";
import { autorun, isPromiseLike } from "@syncbase/reactive";
import {
  type CrdtFieldController,
  type InMemoryServerBackend,
  InMemorySyncHub,
  MemoryLocalEngine,
  Model,
  type ReactiveCollection,
  SimpleTextCrdtCodec,
  type SimpleTextDoc,
  SyncedStore,
  belongsTo,
  buildSchemaDescriptor,
  crdtField,
  defineCommand,
  field,
  hasMany,
  model,
  subscriptionHash,
} from "../src/index.ts";

@model({ name: "Team", loadStrategy: "instant" })
class Team extends Model {
  @field() accessor name = "";
  @hasMany(() => Todo, { foreignKey: "teamId" }) accessor todos!: ReactiveCollection<Todo>;
}

@model({
  name: "Todo",
  loadStrategy: "partial",
  syncGroups: (todo: Todo) => (todo.teamId ? [`team:${todo.teamId}`] : []),
})
class Todo extends Model {
  // Exercise BOTH Stage 3 `accessor` fields AND standard class fields!
  @field() accessor title = "";
  @field({ type: "boolean", default: () => false }) done!: boolean;
  @field({ type: "number", default: () => 0 }) accessor votes = 0;
  @field({ indexed: true }) accessor teamId = "";
  @belongsTo(() => Team, { foreignKey: "teamId" }) accessor team!: Team | undefined;
  @crdtField(SimpleTextCrdtCodec) accessor description!: CrdtFieldController<SimpleTextDoc>;
}

const incrementVotes = defineCommand<{ delta: number }>({
  name: "incrementVotes",
  model: "Todo",
  apply: ({ model: modelName, id, current, payload }) => {
    const prevEntry = current?.fields.votes;
    const prev = prevEntry && prevEntry.kind === "scalar" ? Number(prevEntry.value ?? 0) : 0;
    return [
      {
        op: "patch",
        model: modelName,
        id,
        fields: { votes: prev + payload.delta },
      },
    ];
  },
});

function createInMemoryBackend(): InMemoryServerBackend {
  const schema = buildSchemaDescriptor([Team, Todo]);
  const serverEngine = new MemoryLocalEngine(schema);
  serverEngine.registerCommand(incrementVotes);
  let seq = 0;
  const log: Array<{ seq: number; clientEventId: string | null; op: any }> = [];

  return {
    async submitMutations(_userId, syncGroups, mutations) {
      const allowed = new Set(syncGroups);
      const events = [];
      const rejected = [];
      for (const m of mutations) {
        if (m.op.op === "patch" && m.op.fields.title === "FORBIDDEN") {
          rejected.push({ clientEventId: m.clientEventId, reason: "forbidden title" });
          continue;
        }
        const existing = serverEngine.get(m.op.model, m.op.id);
        if (
          existing &&
          existing.syncGroups.length > 0 &&
          !existing.syncGroups.some((g) => allowed.has(g))
        ) {
          rejected.push({ clientEventId: m.clientEventId, reason: "forbidden sync group" });
          continue;
        }
        seq++;
        const ev = { seq, clientEventId: m.clientEventId, op: m.op };
        await serverEngine.applyServerBatch({ events: [ev], rejected: [], headSeq: seq });
        log.push(ev);
        events.push(ev);
      }
      return { events, rejected, headSeq: seq };
    },

    async fetchBootstrap(syncGroups) {
      const allowed = new Set(syncGroups);
      // Instant models only (Team)
      const rows = serverEngine
        .scanModel("Team")
        .filter(
          ({ row }) =>
            row.syncGroups.length === 0 || row.syncGroups.some((g) => allowed.has(g)),
        );
      return { rows, headSeq: seq };
    },

    async fetchPartial({ model: modelName, indexName, keyValue, syncGroups }) {
      const allowed = new Set(syncGroups);
      const raw =
        indexName === "id"
          ? (() => {
              const r = serverEngine.get(modelName, keyValue);
              return r ? [{ key: { model: modelName, id: keyValue }, row: r }] : [];
            })()
          : serverEngine.scanIndex(modelName, indexName, keyValue);
      const rows = raw.filter(
        ({ row }) =>
          row.syncGroups.length === 0 || row.syncGroups.some((g) => allowed.has(g)),
      );
      return { rows, firstSeq: seq };
    },

    async fetchDelta(afterSeq, syncGroups) {
      const allowed = new Set(syncGroups);
      const events = log.filter((ev) => {
        if (ev.seq <= afterSeq) return false;
        const groups = Array.isArray(ev.op.syncGroups) ? ev.op.syncGroups : [];
        return groups.length === 0 || groups.some((g: string) => allowed.has(g));
      });
      return { events, rejected: [], headSeq: seq };
    },
  };
}

describe("@syncbase/client", () => {
  test("Stage 3 decorators support model.save(), model.delete(), relations, and reactive reads", async () => {
    const store = new SyncedStore({ models: [Team, Todo], commands: [incrementVotes] });

    const team = store.create(Team, { name: "Engineering" }, { id: "eng" });
    await team.save();

    const todo = store.create(Todo, { title: "Build syncbase", teamId: team.id });
    expect(todo.done).toBe(false);
    await todo.save();

    const titles: string[] = [];
    const dispose = autorun(() => {
      titles.push(todo.title);
    });
    expect(titles).toEqual(["Build syncbase"]);

    todo.title = "Build syncbase v2";
    todo.done = true;
    await todo.save();
    expect(titles).toEqual(["Build syncbase", "Build syncbase v2"]);
    expect(todo.done).toBe(true);
    expect(todo.team).toBe(team);
    expect(team.todos.items).toEqual([todo]);

    await todo.delete();
    expect(todo.isDeleted).toBe(true);
    expect(team.todos.items).toEqual([]);
    dispose();
  });

  test("multi-client sync, semantic command replay, CRDT concurrent edits, and awareness", async () => {
    const backend = createInMemoryBackend();
    const hub = new InMemorySyncHub(backend);

    const tA = hub.createTransport();
    const tB = hub.createTransport();

    const storeA = new SyncedStore({
      models: [Team, Todo],
      commands: [incrementVotes],
      transport: tA,
      clientId: "client-a",
      userId: "alice",
      syncGroups: ["team:eng"],
    });
    const storeB = new SyncedStore({
      models: [Team, Todo],
      commands: [incrementVotes],
      transport: tB,
      clientId: "client-b",
      userId: "bob",
      syncGroups: ["team:eng"],
    });

    await storeA.connect();
    await storeB.connect();

    const teamA = storeA.create(Team, { name: "Eng" }, { id: "eng" });
    await teamA.save();

    const todoA = storeA.create(Todo, { title: "Collaborative doc", teamId: "eng", votes: 10 }, { id: "t1" });
    await todoA.save();

    // Client B receives the team + todo via live delta.
    const todoB = storeB.get(Todo, "t1");
    expect(todoB?.title).toBe("Collaborative doc");
    expect(todoB?.votes).toBe(10);

    // Take client B offline, run an optimistic semantic command + CRDT edit on B
    // while A simultaneously runs a semantic command + CRDT edit on the server!
    storeB.disconnect();
    await storeB.runCommand(incrementVotes, todoB!, { delta: 3 });
    todoB!.description.doc.append("client-b", "world", 200);
    // B also makes a write that the server will reject upon reconnect.
    todoB!.title = "FORBIDDEN";
    await todoB!.save();

    expect(todoB!.votes).toBe(13);
    expect(todoB!.title).toBe("FORBIDDEN");

    // Meanwhile A commits +5 votes and "hello " on the server.
    await storeA.runCommand(incrementVotes, todoA, { delta: 5 });
    todoA.description.doc.append("client-a", "hello ", 100);
    expect(todoA.votes).toBe(15);

    // Client B reconnects: server batch replays +5 and "hello ", rejects "FORBIDDEN",
    // then commits B's +3 semantic command and "world" CRDT update!
    await storeB.connect();

    // Both clients converge to identical state:
    // - votes: 10 + 5 + 3 = 18 (semantic intent preserved!)
    // - title: "Collaborative doc" (rejected edit reverted cleanly!)
    // - description CRDT: "hello world" (commutative merge, zero lost edits!)
    expect(todoA.votes).toBe(18);
    expect(todoB!.votes).toBe(18);
    expect(todoB!.title).toBe("Collaborative doc");
    expect(todoA.description.doc.toString()).toBe("hello world");
    expect(todoB!.description.doc.toString()).toBe("hello world");

    // Ephemeral awareness (rich-text cursor) propagates without bumping headSeq.
    const seqBefore = storeA.headSeq;
    storeA.setAwareness("doc:t1", new TextEncoder().encode(JSON.stringify({ cursor: 6 })));
    const peersOnB = storeB.awareness("doc:t1");
    expect(peersOnB.has("client-a")).toBe(true);
    expect(storeA.headSeq).toBe(seqBefore);
  });

  test("partial collection throws Suspense Promise until hydrated and isolates sync groups", async () => {
    const backend = createInMemoryBackend();
    const hub = new InMemorySyncHub(backend);

    const writer = new SyncedStore({
      models: [Team, Todo],
      transport: hub.createTransport(),
      userId: "admin",
      syncGroups: ["team:eng", "team:secret"],
    });
    await writer.connect();
    await writer.create(Team, { name: "Eng" }, { id: "eng" }).save();
    await writer.create(Todo, { title: "Public eng task", teamId: "eng" }, { id: "t-eng" }).save();
    await writer.create(Todo, { title: "Secret task", teamId: "secret" }, { id: "t-sec" }).save();

    // Fresh client only authorized for team:eng.
    const reader = new SyncedStore({
      models: [Team, Todo],
      transport: hub.createTransport(),
      userId: "dev",
      syncGroups: ["team:eng"],
    });
    await reader.connect();

    const engTeam = reader.get(Team, "eng")!;
    expect(engTeam.name).toBe("Eng");

    // Reading partial collection `engTeam.todos.items` before hydration throws a Promise!
    let suspended: unknown;
    try {
      void engTeam.todos.items;
    } catch (e) {
      suspended = e;
    }
    expect(isPromiseLike(suspended)).toBe(true);
    await suspended;

    // Now hydrated synchronously, containing only authorized eng todos.
    expect(engTeam.todos.items.map((t) => t.title)).toEqual(["Public eng task"]);
    expect(reader.get(Todo, "t-sec")).toBeUndefined();

    // FNV-1a 30-bit subscription hash matches Rust bounds.
    const h = subscriptionHash("Todo", "teamId", "eng");
    expect(h).toBeGreaterThanOrEqual(0);
    expect(h).toBeLessThanOrEqual(0x3fffffff);
  });

  test("indexed overlay layer + named fork overlays isolate drafts, rebase on server batches, and promote", async () => {
    const backend = createInMemoryBackend();
    const hub = new InMemorySyncHub(backend);

    const storeA = new SyncedStore({
      models: [Team, Todo],
      commands: [incrementVotes],
      transport: hub.createTransport(),
      clientId: "c-a",
      userId: "alice",
      syncGroups: ["team:eng", "team:design"],
    });
    const storeB = new SyncedStore({
      models: [Team, Todo],
      commands: [incrementVotes],
      transport: hub.createTransport(),
      clientId: "c-b",
      userId: "bob",
      syncGroups: ["team:eng", "team:design"],
    });
    await storeA.connect();
    await storeB.connect();

    await storeA.create(Team, { name: "Eng" }, { id: "eng" }).save();
    await storeA.create(Team, { name: "Design" }, { id: "design" }).save();
    const todo = storeA.create(
      Todo,
      { title: "Base task", teamId: "eng", votes: 10 },
      { id: "t1" },
    );
    await todo.save();

    // Create two independent named overlays over the same confirmed state on storeA.
    storeA.createOverlay("draft-move");
    storeA.createOverlay("sandbox-del");
    expect(storeA.listOverlays()).toEqual(["draft-move", "sandbox-del"]);

    await storeA.applyLocalToOverlay("draft-move", {
      op: "command",
      name: "incrementVotes",
      model: "Todo",
      id: "t1",
      payload: { delta: 4 },
    });
    await storeA.applyLocalToOverlay("draft-move", {
      op: "patch",
      model: "Todo",
      id: "t1",
      fields: { teamId: "design" },
      syncGroups: ["team:design"],
    });
    await storeA.applyLocalToOverlay("sandbox-del", {
      op: "delete",
      model: "Todo",
      id: "t1",
    });

    // Live store view is untouched; each overlay sees its own indexed state.
    expect(storeA.engine.scanIndex("Todo", "teamId", "eng").map((r) => r.key.id)).toEqual(["t1"]);
    expect(storeA.engine.scanIndex("Todo", "teamId", "design")).toEqual([]);

    expect(
      storeA.engine.scanIndexInOverlay!("draft-move", "Todo", "teamId", "design").map(
        (r) => r.key.id,
      ),
    ).toEqual(["t1"]);
    expect(storeA.engine.scanIndexInOverlay!("draft-move", "Todo", "teamId", "eng")).toEqual([]);
    expect(
      storeA.engine.scanSyncGroupInOverlay!("draft-move", "team:design", "Todo").map(
        (r) => r.key.id,
      ),
    ).toEqual(["t1"]);
    expect(storeA.engine.getInOverlay!("sandbox-del", "Todo", "t1")).toBeNull();
    expect(storeA.engine.scanIndexInOverlay!("sandbox-del", "Todo", "teamId", "eng")).toEqual([]);

    // Meanwhile storeB commits +5 votes on the server -> storeA's named overlay rebases automatically!
    await storeB.runCommand(incrementVotes, "t1", { delta: 5 });
    const draftAfterServer = storeA.engine.getInOverlay!("draft-move", "Todo", "t1");
    expect(draftAfterServer?.fields.votes).toEqual({ seq: expect.any(Number), kind: "scalar", value: 19 });
    expect(draftAfterServer?.fields.teamId).toEqual({ seq: expect.any(Number), kind: "scalar", value: "design" });

    // Discard sandbox-del; promote draft-move -> ships to server & updates both stores reactively!
    expect(storeA.discardOverlay("sandbox-del")).toBe(true);
    await storeA.promoteOverlay("draft-move");
    expect(storeA.listOverlays()).toEqual([]);

    expect(todo.votes).toBe(19);
    expect(todo.teamId).toBe("design");
    expect(storeA.engine.scanIndex("Todo", "teamId", "design").map((r) => r.key.id)).toEqual(["t1"]);
    expect(storeA.engine.scanIndex("Todo", "teamId", "eng")).toEqual([]);
    expect(storeB.get(Todo, "t1")?.votes).toBe(19);
    expect(storeB.get(Todo, "t1")?.teamId).toBe("design");
  });
});
