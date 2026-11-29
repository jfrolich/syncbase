import { describe, expect, test } from "bun:test";
import {
  Model,
  OpfsWorkerClient,
  OpfsWorkerHost,
  type OpfsWorkerResponse,
  type RustWasmModule,
  SyncedStore,
  buildSchemaDescriptor,
  field,
  model,
} from "../src/index.ts";

@model({ name: "Note", loadStrategy: "instant" })
class Note extends Model {
  @field() accessor title = "";
}

describe("explicit client state machines", () => {
  test("Model lifecycle: new -> persisted -> deleted, and hydration resets it", async () => {
    const store = new SyncedStore({ models: [Note] });
    const note = store.create(Note, { title: "a" });
    expect(note.lifecycle).toBe("new");
    expect(note.isNew).toBe(true);
    expect(note.isDirty).toBe(true);

    await note.save();
    expect(note.lifecycle).toBe("persisted");
    expect(note.isNew).toBe(false);

    await note.delete();
    expect(note.lifecycle).toBe("deleted");
    expect(note.isDeleted).toBe(true);
    expect(note.isNew).toBe(false);

    note._hydrateFromRow({ fields: {}, syncGroups: [], deletedAt: null } as never, false);
    expect(note.lifecycle).toBe("persisted");
    store.dispose();
  });

  test("OpfsWorkerClient shares one init round trip and retries after a failed init", async () => {
    const posted: Array<{ id: number; type: string }> = [];
    let listener: ((ev: { data: OpfsWorkerResponse }) => void) | undefined;
    const client = new OpfsWorkerClient({
      schema: buildSchemaDescriptor([Note]),
      dbName: "sm-test",
      worker: {
        postMessage: (msg) => posted.push(msg as { id: number; type: string }),
        addEventListener: (_type, l) => {
          listener = l;
        },
      },
    });
    const reply = (id: number, ok: boolean) =>
      listener!({
        data: (ok
          ? { id, ok: true, result: { headSeq: 0 } }
          : { id, ok: false, error: "no opfs" }) as OpfsWorkerResponse,
      });

    const first = Promise.allSettled([client.init(), client.init()]);
    await Promise.resolve();
    expect(posted.filter((m) => m.type === "init")).toHaveLength(1);
    reply(posted[0]!.id, false);
    const settled = await first;
    expect(settled.map((r) => r.status)).toEqual(["rejected", "rejected"]);
    expect(await client.flushL0ToOpfs()).toBeNull();

    const c = client.init();
    await Promise.resolve();
    expect(posted.filter((m) => m.type === "init")).toHaveLength(2);
    reply(posted[1]!.id, true);
    expect(await c).toEqual({ headSeq: 0 });
    // Ready: later calls answer from the mirror without another round trip.
    expect(await client.init()).toEqual({ headSeq: 0 });
    expect(posted.filter((m) => m.type === "init")).toHaveLength(2);
  });

  test("OpfsWorkerHost stays uninitialized when init fails", async () => {
    const wasm = {
      WasmEngine: class {
        constructor() {
          throw new Error("bad schema");
        }
      },
      subscription_hash: () => 0,
    } as unknown as RustWasmModule;
    const host = new OpfsWorkerHost(wasm);
    const init = await host.handle({ id: 1, type: "init", schemaJson: "{}", dbName: "x" });
    expect(init).toEqual({ id: 1, ok: false, error: "bad schema" });
    const get = await host.handle({ id: 2, type: "get", model: "Note", rowId: "n1" });
    expect(get).toEqual({ id: 2, ok: false, error: "OpfsWorkerHost not initialized" });
  });
});
