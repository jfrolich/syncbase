import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type CrdtFieldController,
  type InMemoryServerBackend,
  type MutationOp,
  type RustWasmModule,
  InMemorySyncHub,
  Model,
  SimpleTextCrdtCodec,
  type SimpleTextDoc,
  SyncedStore,
  buildSchemaDescriptor,
  commandApply,
  crdtField,
  createInProcessHost,
  decodeRow,
  decodeRows,
  decodeWire,
  defineCommand,
  encodeWire,
  field,
  isSyncbaseBinary,
  wireStream,
  model,
  opToRustJson,
} from "../src/index.ts";
import { memoryOpfs } from "./scripted-server.ts";
import { rid } from "./rid.ts";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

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

  test("SBW1 written in parts reads as the whole, and not when it breaks off", () => {
    const rows = [{ id: "a", bytes: new Uint8Array([1, 2]) }, [], "b", null], head = { headSeq: 7, none: undefined };
    const frame = Buffer.concat([wireStream.start(head, "rows"), wireStream.items(rows.slice(0, 3)), wireStream.items([]), wireStream.items(rows.slice(3)), wireStream.end()]);
    expect(decodeWire<object>(frame)).toEqual({ headSeq: 7, rows });
    for (let n = 4; n < frame.length; n++) expect(() => decodeWire(frame.subarray(0, n))).toThrow();
  });

  test("offline writes + CRDT edits + semantic commands survive simulated reload and flush on reconnect", async () => {
    // The server: a Rust engine folding the log; commands expand on the server, as the runtime's do.
    const srv = new wasm.WasmEngine(JSON.stringify(buildSchemaDescriptor([Note])));
    let seq = 0;
    const log: Array<{ seq: number; clientEventId: string | null; op: MutationOp }> = [];
    const expand = (op: MutationOp): MutationOp => {
      if (op.op !== "command") return op;
      const row = srv.get(op.model, op.id);
      const ops = likeNote.apply({ model: op.model, id: op.id, current: row ? decodeRow(row) : null, payload: op.payload as { by: number } });
      return ops.length === 1 ? ops[0]! : { op: "batch", model: op.model, id: op.id, ops };
    };
    const backend: InMemoryServerBackend = {
      async submitMutations(_u, _g, mutations) {
        const events = [];
        for (const m of mutations) {
          seq++;
          const ev = { seq, clientEventId: m.clientEventId, op: expand(m.op) };
          log.push(ev);
          srv.applyServerBatch(JSON.stringify({ events: [{ ...ev, op: opToRustJson(ev.op) }], rejected: [], headSeq: seq }));
          events.push(ev);
        }
        return { events, rejected: [], headSeq: seq };
      },
      async fetchBootstrap() {
        return { rows: decodeRows(srv.exportConfirmedRows!(false)), headSeq: seq };
      },
      async fetchPartial() {
        return { rows: [], firstSeq: seq };
      },
      async fetchDelta(afterSeq) {
        return { events: log.filter((e) => e.seq > afterSeq), rejected: [], headSeq: seq };
      },
    };
    const hub = new InMemorySyncHub(backend);
    // The browser's OPFS: the replica and `pending.sbw1` of the engine host survive a reload.
    const opfs = memoryOpfs();
    const browserHost = () =>
      createInProcessHost({
        models: [Note],
        commands: [likeNote],
        wasm,
        transport: hub.createTransport(),
        dbName: "notes",
        opfsOptions: { getOpfsRoot: async () => opfs, idleFlushMs: 0 },
      });

    // Session 1: connect, hydrate, go offline, make local edits + CRDT + semantic command, reload!
    const host1 = browserHost();
    const store1 = new SyncedStore({ models: [Note], host: host1, userId: "alice" });
    await store1.connect();

    const note = store1.create(Note, { title: "Initial" }, { id: rid("n1") });
    await note.save();
    await store1.flushPersistence();

    // Go offline!
    store1.disconnect();
    note.title = "Edited Offline";
    await note.save();
    note.body.doc.append("alice", "Offline CRDT paragraph");
    await store1.runCommand(likeNote, note, { by: 3 });
    await store1.settled();
    expect(store1.pendingCount).toBeGreaterThanOrEqual(3);
    await store1.flushPersistence();
    store1.dispose();
    host1.host.dispose();

    // Session 2 (after browser reload): restores offline state immediately BEFORE connecting, then flushes on connect!
    const host2 = browserHost();
    const store2 = new SyncedStore({ models: [Note], host: host2, userId: "alice" });
    const restored = await store2.restoreLocal();
    expect(restored).toBe(true);
    const restoredNote = await store2.load(Note, rid("n1"));
    expect(restoredNote?.title).toBe("Edited Offline");
    expect(restoredNote?.likes).toBe(3);
    expect(restoredNote?.body.doc.toString()).toBe("Offline CRDT paragraph");
    expect(store2.pendingCount).toBeGreaterThanOrEqual(3);

    // Reconnect and verify everything flushes cleanly to a second peer (bob)!
    await store2.connect();
    await store2.settled();
    expect(store2.pendingCount).toBe(0);

    const bobHost = createInProcessHost({ models: [Note], commands: [likeNote], wasm, transport: hub.createTransport(), opfsOptions: { getOpfsRoot: async () => null } });
    const bob = new SyncedStore({ models: [Note], host: bobHost, userId: "bob" });
    await bob.connect();
    const bobNote = await bob.load(Note, rid("n1"));
    expect(bobNote?.title).toBe("Edited Offline");
    expect(bobNote?.likes).toBe(3);
    expect(bobNote?.body.doc.toString()).toBe("Offline CRDT paragraph");

    store2.dispose();
    bob.dispose();
  });
});
