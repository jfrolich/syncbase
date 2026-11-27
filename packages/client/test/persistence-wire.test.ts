import { describe, expect, test } from "bun:test";
import {
  type CrdtFieldController,
  type InMemoryServerBackend,
  InMemorySyncHub,
  MemoryLocalEngine,
  MemoryPersistence,
  Model,
  SimpleTextCrdtCodec,
  type SimpleTextDoc,
  SyncedStore,
  buildSchemaDescriptor,
  crdtField,
  decodeWire,
  defineCommand,
  encodeWire,
  field,
  isSyncbaseBinary,
  model,
} from "../src/index.ts";

@model({ name: "Note", loadStrategy: "instant" })
class Note extends Model {
  @field() accessor title = "";
  @field({ type: "number", default: () => 0 }) accessor likes = 0;
  @crdtField(SimpleTextCrdtCodec) accessor body!: CrdtFieldController<SimpleTextDoc>;
}

const likeNote = defineCommand<{ by: number }>({
  name: "likeNote",
  model: "Note",
  apply: ({ model: m, id, current, payload }) => [
    {
      op: "patch",
      model: m,
      id,
      fields: {
        likes:
          (current?.fields.likes?.kind === "scalar" ? Number(current.fields.likes.value ?? 0) : 0) +
          payload.by,
      },
    },
  ],
});

describe("@syncbase/client binary SBW1 wire codec & durable offline persistence", () => {
  test("SBW1 binary wire codec roundtrips Uint8Array natively and beats JSON size", () => {
    const raw = new Uint8Array(512);
    for (let i = 0; i < raw.length; i++) raw[i] = (i * 37) & 0xff;
    const payload = {
      type: "delta",
      headSeq: 42,
      nested: { ok: true, empty: null, ratio: 3.14159, neg: -99 },
      bytes: raw,
    };

    const bin = encodeWire(payload);
    expect(isSyncbaseBinary(bin)).toBe(true);
    const jsonSize = JSON.stringify({ ...payload, bytes: Array.from(raw) }).length;
    expect(bin.byteLength).toBeLessThan(jsonSize / 2);

    const decoded = decodeWire<typeof payload>(bin);
    expect(decoded.headSeq).toBe(42);
    expect(decoded.nested).toEqual(payload.nested);
    expect(decoded.bytes).toBeInstanceOf(Uint8Array);
    expect(Array.from(decoded.bytes)).toEqual(Array.from(raw));
  });

  test("offline writes + CRDT edits + semantic commands survive simulated reload and flush on reconnect", async () => {
    const schema = buildSchemaDescriptor([Note]);
    const srv = new MemoryLocalEngine(schema);
    srv.registerCommand(likeNote);
    let seq = 0;
    const log: Array<{ seq: number; clientEventId: string | null; op: any }> = [];
    const backend: InMemoryServerBackend = {
      async submitMutations(_u, _g, mutations) {
        const events = [];
        for (const m of mutations) {
          seq++;
          const ev = { seq, clientEventId: m.clientEventId, op: m.op };
          log.push(ev);
          await srv.applyServerBatch({ events: [ev], rejected: [], headSeq: seq });
          events.push(ev);
        }
        return { events, rejected: [], headSeq: seq };
      },
      async fetchBootstrap() {
        return { rows: srv.scanModel("Note"), headSeq: seq };
      },
      async fetchPartial(params) {
        return { rows: srv.scanIndex(params.model, params.indexName, params.keyValue), firstSeq: seq };
      },
      async fetchDelta(afterSeq) {
        return { events: log.filter((e) => e.seq > afterSeq), rejected: [], headSeq: seq };
      },
    };
    const hub = new InMemorySyncHub(backend);
    const persistence = new MemoryPersistence();

    // Session 1: connect, hydrate, go offline, make local edits + CRDT + semantic command, reload!
    const store1 = new SyncedStore({
      models: [Note],
      commands: [likeNote],
      transport: hub.createTransport(),
      userId: "alice",
      persistence,
    });
    await store1.connect();

    const note = store1.create(Note, { title: "Initial" }, { id: "n1" });
    await note.save();
    await store1.flushPersistence();

    // Go offline!
    store1.disconnect();
    note.title = "Edited Offline";
    await note.save();
    note.body.doc.append("alice", "Offline CRDT paragraph");
    await store1.runCommand(likeNote, note, { by: 3 });
    expect(store1.pendingCount).toBeGreaterThanOrEqual(3);
    await store1.flushPersistence();
    store1.dispose();

    // Session 2 (after browser reload): restores offline state immediately BEFORE connecting, then flushes on connect!
    const store2 = new SyncedStore({
      models: [Note],
      commands: [likeNote],
      transport: hub.createTransport(),
      userId: "alice",
      persistence,
    });
    const restored = await store2.restoreFromPersistence();
    expect(restored).toBe(true);
    const restoredNote = store2.get(Note, "n1");
    expect(restoredNote?.title).toBe("Edited Offline");
    expect(restoredNote?.likes).toBe(3);
    expect(restoredNote?.body.doc.toString()).toBe("Offline CRDT paragraph");
    expect(store2.pendingCount).toBeGreaterThanOrEqual(3);

    // Reconnect and verify everything flushes cleanly to a second peer (bob)!
    await store2.connect();
    expect(store2.pendingCount).toBe(0);

    const bob = new SyncedStore({
      models: [Note],
      commands: [likeNote],
      transport: hub.createTransport(),
      userId: "bob",
    });
    await bob.connect();
    const bobNote = bob.get(Note, "n1");
    expect(bobNote?.title).toBe("Edited Offline");
    expect(bobNote?.likes).toBe(3);
    expect(bobNote?.body.doc.toString()).toBe("Offline CRDT paragraph");

    store2.dispose();
    bob.dispose();
  });
});
