/**
 * The store's core API on the engine host (RFC 0004): every store here is built on
 * `createInProcessHost` and reads its cache; the host runs the engine, the commands and
 * the upstream transport.
 */
import { describe, expect, test } from "bun:test";
import { autorun, isPromiseLike } from "@syncbase/reactive";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type RustWasmModule,
  type SyncTransport,
  createInProcessHost,
  type CrdtFieldController,
  type InMemoryServerBackend,
  InMemorySyncHub,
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
  generateId,
  hasMany,
  model,
  stableId,
  subscriptionHash,
} from "../src/index.ts";
import { ServerEngine } from "./server-engine.ts";
import { rid } from "./rid.ts";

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

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/** A store on its own in-process host (no OPFS), syncing through `transport` when given. */
function hostStore(opts: { transport?: SyncTransport; clientId?: string; userId?: string; syncGroups?: string[] } = {}) {
  const { transport, ...rest } = opts;
  const host = createInProcessHost({
    models: [Team, Todo],
    wasm,
    commands: [incrementVotes],
    ...(transport ? { transport } : {}),
    opfsOptions: { getOpfsRoot: async () => null },
  });
  const store = new SyncedStore({ userId: "u", models: [Team, Todo], host, ...rest });
  return store;
}

/** Until every store's host traffic (and the server's echo between them) settled. */
async function settle(...stores: SyncedStore[]): Promise<void> {
  for (let i = 0; i < 3; i++) for (const s of stores) await s.settled();
}

function createInMemoryBackend(): InMemoryServerBackend {
  const schema = buildSchemaDescriptor([Team, Todo]);
  const serverEngine = new ServerEngine(schema);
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
        const [ev] = await serverEngine.applyServerBatch({ events: [{ seq, clientEventId: m.clientEventId, op: m.op }], rejected: [], headSeq: seq });
        log.push(ev!);
        events.push(ev!);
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
  test("a row ID that is not a lowercase UUID fails at once, before the write is shown or queued", async () => {
    const store = hostStore();
    const upper = "0190A5B2-0000-7000-8000-000000000000";
    const wrong = `invalid row ID '${upper}': it must be a UUID, lowercase and with dashes`;
    for (const id of ["t1", "", upper.replaceAll("-", "").toLowerCase()]) expect(() => store.create(Todo, {}, { id })).toThrow("must be a UUID");
    expect(() => store.create(Todo, {}, { id: upper })).toThrow(wrong);
    store.createOverlay("draft");
    const put = { op: "put" as const, model: "Todo", id: upper, fields: { title: "x" }, syncGroups: [] };
    await expect(store.applyLocalToOverlay("draft", put)).rejects.toThrow(wrong);
    await expect(store.applyLocalToOverlay("draft", { op: "batch", model: "Todo", id: rid("t"), ops: [{ ...put, id: rid("t") }, put] })).rejects.toThrow(wrong);
    await expect(store.runCommand(incrementVotes, upper, { delta: 1 })).rejects.toThrow(wrong);
    await settle(store);
    expect(store.pendingCount).toBe(0);
    expect(store.get(Todo, upper)).toBeUndefined();
    await store.create(Todo, { title: "ok" }, { id: upper.toLowerCase() }).save();
    expect(store.get(Todo, upper.toLowerCase())?.title).toBe("ok");
  });

  test("generateId makes a random UUID without crypto.randomUUID, and stableId the version 5 UUID of its parts", () => {
    const original = globalThis.crypto;
    try {
      for (const value of [original, { getRandomValues: original.getRandomValues.bind(original) }, undefined]) {
        Object.defineProperty(globalThis, "crypto", { value, configurable: true });
        const ids = Array.from({ length: 50 }, generateId);
        for (const id of ids) expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
        expect(new Set(ids).size).toBe(50);
      }
    } finally {
      Object.defineProperty(globalThis, "crypto", { value: original, configurable: true });
    }
    // From Python: `uuid5(uuid5(NAMESPACE, first), second)`.
    expect(stableId("")).toBe("48aa26ab-bc24-520f-838e-a22a9b915cf0");
    expect(stableId("team:a", "settings")).toBe("b58af35a-756d-548a-b90a-da12952d02a0");
    expect(stableId("a", "bc")).not.toBe(stableId("ab", "c"));
    // The longest name of one SHA-1 block, the shortest of two, and text outside ASCII.
    expect([39, 40, 48].map((n) => stableId("x".repeat(n)))).toEqual(["83f0f32b-c309-50fe-b8fb-eb7eaa54a688", "5f26031c-fc7d-5edf-a68c-2e71c20c31c6", "c7d82f71-7ead-5b74-bd30-ea55402b1e3b"]);
    expect(stableId("é😀")).toBe("a61ed03e-0c9e-51f8-9f92-38e695d07f9c");
  });

  test("Stage 3 decorators support model.save(), model.delete(), relations, and reactive reads", async () => {
    const store = hostStore();

    const team = store.create(Team, { name: "Engineering" }, { id: rid("eng") });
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
    // The collection is a live query: its first result comes from the host.
    await team.todos.load();
    expect(team.todos.items).toEqual([todo]);

    // A delete leaves every result in the same frame (patch layer), before the host answers.
    const del = todo.delete();
    expect(todo.isDeleted).toBe(true);
    expect(team.todos.items).toEqual([]);
    await del;
    await store.settled();
    expect(team.todos.items).toEqual([]);
    dispose();
    store.dispose();
  });

  test("a slice and a page of another slice are different collections, whatever the key value holds", () => {
    const store = hostStore();
    const paged = store.where(Todo, "teamId", "a", { pageSize: 7 });
    expect(store.where(Todo, "teamId", "a\x1f7\x1f")).not.toBe(paged);
    expect(store.where(Todo, "teamId", "a", { pageSize: 7 })).toBe(paged);
    store.dispose();
  });

  test("multi-client sync, semantic command replay, CRDT concurrent edits, and awareness", async () => {
    const backend = createInMemoryBackend();
    const hub = new InMemorySyncHub(backend);

    const tA = hub.createTransport();
    const tB = hub.createTransport();

    const storeA = hostStore({ transport: tA, clientId: "client-a", userId: "alice", syncGroups: [`team:${rid("eng")}`] });
    const storeB = hostStore({ transport: tB, clientId: "client-b", userId: "bob", syncGroups: [`team:${rid("eng")}`] });

    await storeA.connect();
    await storeB.connect();

    const teamA = storeA.create(Team, { name: "Eng" }, { id: rid("eng") });
    await teamA.save();

    const todoA = storeA.create(Todo, { title: "Collaborative doc", teamId: rid("eng"), votes: 10 }, { id: rid("t1") });
    await todoA.save();
    await settle(storeA, storeB);

    // Client B receives the team + todo via live delta; outside a render a row that is not
    // cached is fetched with `load`.
    expect(storeB.get(Todo, rid("t1"))).toBeUndefined();
    const todoB = await storeB.load(Todo, rid("t1"));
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
    await settle(storeA, storeB);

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
    // Frames cross each host's port (a message hop) before reaching the other store.
    await settle(storeA, storeB);
    const peersOnB = storeB.awareness("doc:t1");
    expect(peersOnB.has("client-a")).toBe(true);
    expect(storeA.headSeq).toBe(seqBefore);
    storeA.dispose();
    storeB.dispose();
  });

  test("a write the server would refuse throws before anything shows it", async () => {
    const store = hostStore();
    expect(() => store.create(Todo, { title: "x", description: "text" })).toThrow("CRDT field 'description'");
    store.createOverlay("draft");
    const erase = { op: "patch" as const, model: "Todo", id: rid("t"), fields: { description: null } };
    await expect(store.applyLocalToOverlay("draft", erase)).rejects.toThrow("'Todo.description' is a CRDT field");
    expect(store.pendingCount).toBe(0);
    store.dispose();
  });

  test("partial collection throws Suspense Promise until hydrated and isolates sync groups", async () => {
    const backend = createInMemoryBackend();
    const hub = new InMemorySyncHub(backend);

    const writer = hostStore({ transport: hub.createTransport(), userId: "admin", syncGroups: [`team:${rid("eng")}`, "team:secret"] });
    await writer.connect();
    await writer.create(Team, { name: "Eng" }, { id: rid("eng") }).save();
    await writer.create(Todo, { title: "Public eng task", teamId: rid("eng") }, { id: rid("t-eng") }).save();
    await writer.create(Todo, { title: "Secret task", teamId: "secret" }, { id: rid("t-sec") }).save();

    // Fresh client only authorized for the eng team.
    const reader = hostStore({ transport: hub.createTransport(), userId: "dev", syncGroups: [`team:${rid("eng")}`] });
    await reader.connect();

    const engTeam = (await reader.load(Team, rid("eng")))!;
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
    expect(await reader.load(Todo, rid("t-sec"))).toBeUndefined();

    // FNV-1a 30-bit subscription hash stays within the engine's bounds.
    const h = subscriptionHash("Todo", "teamId", rid("eng"));
    expect(h).toBeGreaterThanOrEqual(0);
    expect(h).toBeLessThanOrEqual(0x3fffffff);
  });

  test("indexed overlay layer + named fork overlays isolate drafts, rebase on server batches, and promote", async () => {
    const backend = createInMemoryBackend();
    const hub = new InMemorySyncHub(backend);

    const storeA = hostStore({ transport: hub.createTransport(), clientId: "c-a", userId: "alice", syncGroups: [`team:${rid("eng")}`, `team:${rid("design")}`] });
    const storeB = hostStore({ transport: hub.createTransport(), clientId: "c-b", userId: "bob", syncGroups: [`team:${rid("eng")}`, `team:${rid("design")}`] });
    await storeA.connect();
    await storeB.connect();

    await storeA.create(Team, { name: "Eng" }, { id: rid("eng") }).save();
    await storeA.create(Team, { name: "Design" }, { id: rid("design") }).save();
    const todo = storeA.create(
      Todo,
      { title: "Base task", teamId: rid("eng"), votes: 10 },
      { id: rid("t1") },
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
      id: rid("t1"),
      payload: { delta: 4 },
    });
    await storeA.applyLocalToOverlay("draft-move", {
      op: "patch",
      model: "Todo",
      id: rid("t1"),
      fields: { teamId: rid("design") },
      syncGroups: [`team:${rid("design")}`],
    });
    await storeA.applyLocalToOverlay("sandbox-del", {
      op: "delete",
      model: "Todo",
      id: rid("t1"),
    });

    // Live store view is untouched; each overlay sees its own indexed state (queries in the overlay).
    const ids = async (q: { all(): Todo[] }) => {
      await storeA.preload(q as never);
      return q.all().map((t) => t.id);
    };
    const byTeam = (team: string, overlay?: string) => storeA.query(Todo).where("teamId", team).inOverlay(overlay ?? null);
    expect(await ids(byTeam(rid("eng")))).toEqual([rid("t1")]);
    expect(await ids(byTeam(rid("design")))).toEqual([]);
    expect(await ids(byTeam(rid("design"), "draft-move"))).toEqual([rid("t1")]);
    expect(await ids(byTeam(rid("eng"), "draft-move"))).toEqual([]);
    expect(byTeam(rid("design"), "draft-move").all()[0]!.syncGroups).toEqual([`team:${rid("design")}`]);
    expect(await ids(storeA.query(Todo).whereExpr({ type: "eq", field: "_id", value: rid("t1") }).inOverlay("sandbox-del"))).toEqual([]);
    expect(await ids(byTeam(rid("eng"), "sandbox-del"))).toEqual([]);

    // Meanwhile storeB commits +5 votes on the server -> storeA's named overlay rebases automatically!
    await storeB.runCommand(incrementVotes, rid("t1"), { delta: 5 });
    await settle(storeA, storeB);
    const draftAfterServer = byTeam(rid("design"), "draft-move").all()[0]!;
    expect(draftAfterServer.votes).toBe(19);
    expect(draftAfterServer.teamId).toBe(rid("design"));

    // Discard sandbox-del; promote draft-move -> ships to server & updates both stores reactively!
    expect(storeA.discardOverlay("sandbox-del")).toBe(true);
    await storeA.promoteOverlay("draft-move");
    expect(storeA.listOverlays()).toEqual([]);

    expect(todo.votes).toBe(19);
    expect(todo.teamId).toBe(rid("design"));
    await settle(storeA, storeB);
    expect(await ids(byTeam(rid("design")))).toEqual([rid("t1")]);
    expect(await ids(byTeam(rid("eng")))).toEqual([]);
    const onB = await storeB.load(Todo, rid("t1"));
    expect(onB?.votes).toBe(19);
    expect(onB?.teamId).toBe(rid("design"));
    storeA.dispose();
    storeB.dispose();
  });
});
