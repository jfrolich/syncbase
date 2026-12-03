import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type AwarenessFrame,
  type InMemoryServerBackend,
  type RustWasmModule,
  type SyncTransport,
  InMemorySyncHub,
  SyncedStore,
  type YjsAwarenessChange,
  createInProcessHost,
  createYjsAwareness,
} from "../src/index.ts";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

const backend: InMemoryServerBackend = {
  submitMutations: async () => ({ events: [], rejected: [], headSeq: 0 }),
  fetchBootstrap: async () => ({ rows: [], headSeq: 0 }),
  fetchPartial: async () => ({ rows: [], firstSeq: 0 }),
  fetchDelta: async () => ({ events: [], rejected: [], headSeq: 0 }),
};

const bytes = (value: unknown) => new TextEncoder().encode(JSON.stringify(value));
const read = (frame: AwarenessFrame | undefined) =>
  frame ? JSON.parse(new TextDecoder().decode(frame.payload)) : undefined;

/** A store on its own engine host, whose upstream is `transport` (each user's browser). */
function hostStore(transport: SyncTransport, userId: string): SyncedStore {
  const host = createInProcessHost({ models: [], wasm, transport, opfsOptions: { getOpfsRoot: async () => null } });
  return new SyncedStore({ models: [], host, clientId: `client-${userId}`, userId });
}

/** Presence crosses a tab's port, its host and the hub: a few macrotasks. */
async function settled(): Promise<void> {
  for (let i = 0; i < 5; i++) await new Promise((r) => setTimeout(r, 0));
}

async function room(...users: string[]) {
  const hub = new InMemorySyncHub(backend);
  const stores = users.map((userId) => {
    const transport = hub.createTransport();
    return { store: hostStore(transport, userId), transport };
  });
  for (const { store } of stores) await store.connect();
  await settled();
  return { hub, stores };
}

describe("awareness", () => {
  test("a state replaces the previous one, and leaving removes it for everyone", async () => {
    const { stores: [a, b] } = await room("alice", "bob");
    b!.store.awareness("doc:1");

    a!.store.setAwareness("doc:1", bytes({ cursor: 1 }));
    a!.store.setAwareness("doc:1", bytes({ cursor: 2 }));
    await settled();
    expect(read(b!.store.awareness("doc:1").get("client-alice"))).toEqual({ cursor: 2 });
    expect(a!.store.awareness("doc:1").has("client-alice")).toBe(true);

    a!.store.setAwareness("doc:1", null);
    await settled();
    expect(b!.store.awareness("doc:1").size).toBe(0);
    expect(a!.store.awareness("doc:1").size).toBe(0);
  });

  test("a client that starts watching later still sees who is already there", async () => {
    const { stores: [a, b] } = await room("alice", "bob");
    a!.store.setAwareness("doc:1", bytes({ cursor: 5 }));

    // Bob was connected the whole time but only now opens the document.
    await settled();
    expect(read(b!.store.awareness("doc:1").get("client-alice"))).toEqual({ cursor: 5 });
    // Asking does not make Bob present.
    expect(a!.store.awareness("doc:1").has("client-bob")).toBe(false);
  });

  test("a client that connects later sees who is already there", async () => {
    const { hub, stores: [a] } = await room("alice");
    a!.store.setAwareness("doc:1", bytes({ cursor: 5 }));

    const late = hostStore(hub.createTransport(), "carol");
    late.awareness("doc:1"); // read before connecting, as a component does on first render
    await late.connect();
    await settled();
    expect(read(late.awareness("doc:1").get("client-alice"))).toEqual({ cursor: 5 });
  });

  test("a closed connection removes its states, and reconnecting brings them back", async () => {
    const { stores: [a, b] } = await room("alice", "bob");
    b!.store.awareness("doc:1");
    b!.store.awareness("doc:2");
    a!.store.setAwareness("doc:1", bytes({ cursor: 1 }));
    a!.store.setAwareness("doc:2", bytes({ cursor: 2 }));
    b!.store.setAwareness("doc:1", bytes({ cursor: 9 }));
    await settled();
    expect(b!.store.awareness("doc:1").has("client-alice")).toBe(true);

    // The connection drops without Alice's store saying anything (crash, network loss).
    a!.transport.disconnect();
    await settled();
    expect(b!.store.awareness("doc:1").has("client-alice")).toBe(false);
    expect(b!.store.awareness("doc:2").has("client-alice")).toBe(false);
    expect(b!.store.awareness("doc:1").has("client-bob")).toBe(true);
    // Offline, Alice cannot know who is still there: only her own state remains.
    expect([...a!.store.awareness("doc:1").keys()]).toEqual(["client-alice"]);

    // The upstream is the host's: the tab goes offline and online again, which reopens it.
    a!.store.disconnect();
    await a!.store.connect();
    await settled();
    expect(read(b!.store.awareness("doc:1").get("client-alice"))).toEqual({ cursor: 1 });
    expect(read(b!.store.awareness("doc:2").get("client-alice"))).toEqual({ cursor: 2 });
    expect(read(a!.store.awareness("doc:1").get("client-bob"))).toEqual({ cursor: 9 });
  });

  test("who a frame is from is set by the server, and clients cannot report others gone", async () => {
    const { stores: [a, b, c] } = await room("alice", "bob", "mallory");
    b!.store.awareness("doc:1");
    a!.store.setAwareness("doc:1", bytes({ cursor: 1 }));

    c!.transport.sendAwareness({
      channel: "doc:1",
      clientId: "client-mallory",
      userId: "alice",
      payload: bytes({ cursor: 3 }),
      timestampMs: 0,
    });
    await settled();
    expect(b!.store.awareness("doc:1").get("client-mallory")?.userId).toBe("mallory");

    c!.transport.sendAwareness({
      kind: "gone",
      channel: "",
      clientId: "",
      userId: "alice",
      connectionId: "client-alice",
      payload: new Uint8Array(0),
      timestampMs: 0,
    });
    await settled();
    expect(b!.store.awareness("doc:1").has("client-alice")).toBe(true);
  });

  test("pausing hides this client from peers and resuming shows it again", async () => {
    const { stores: [a, b] } = await room("alice", "bob");
    b!.store.awareness("doc:1");
    a!.store.setAwareness("doc:1", bytes({ cursor: 1 }));

    a!.store.pauseAwareness();
    await settled();
    expect(b!.store.awareness("doc:1").has("client-alice")).toBe(false);
    a!.store.setAwareness("doc:1", bytes({ cursor: 2 }));
    await settled();
    expect(b!.store.awareness("doc:1").has("client-alice")).toBe(false);

    a!.store.resumeAwareness();
    await settled();
    expect(read(b!.store.awareness("doc:1").get("client-alice"))).toEqual({ cursor: 2 });
  });
});

describe("Yjs awareness on a syncbase channel", () => {
  test("states are keyed by Yjs client id and follow peers joining, moving and leaving", async () => {
    const { stores: [a, b] } = await room("alice", "bob");
    const docA = { clientID: 1001 };
    const docB = { clientID: 2002 };
    const awA = createYjsAwareness(a!.store, "doc:1", docA, { throttleMs: 0 });
    const awB = createYjsAwareness(b!.store, "doc:1", docB, { throttleMs: 0 });
    const seen: Array<YjsAwarenessChange & { origin: unknown }> = [];
    awB.on("change", (change, origin) => seen.push({ ...change, origin }));
    // Both editors asked who is there (a round trip through the hosts) before Alice shows up.
    await settled();

    awA.setLocalStateField("user", { name: "Alice", color: "#ff0000" });
    await settled();
    expect(awB.getStates().get(docA.clientID)).toEqual({ user: { name: "Alice", color: "#ff0000" } });
    expect(awB.userIdOf(docA.clientID)).toBe("alice");
    expect(seen).toEqual([{ added: [docA.clientID], updated: [], removed: [], origin: "remote" }]);

    // The editor binding compares the cursor it published by identity.
    const cursor = { anchor: { item: 1 }, head: { item: 2 } };
    awA.setLocalStateField("cursor", cursor);
    await settled();
    expect(awA.getLocalState()!.cursor).toBe(cursor);
    expect(awB.getStates().get(docA.clientID)!.cursor).toEqual(cursor);
    expect(seen.at(-1)).toEqual({ added: [], updated: [docA.clientID], removed: [], origin: "remote" });

    // Own state is in `states` too, under this document's client id.
    awB.setLocalStateField("user", { name: "Bob", color: "#00ff00" });
    await settled();
    expect([...awB.states.keys()].sort()).toEqual([docA.clientID, docB.clientID].sort());
    expect(seen.at(-1)).toEqual({ added: [docB.clientID], updated: [], removed: [], origin: "local" });

    awA.destroy();
    await settled();
    expect(awB.getStates().has(docA.clientID)).toBe(false);
    expect(seen.at(-1)).toEqual({ added: [], updated: [], removed: [docA.clientID], origin: "remote" });
    expect(b!.store.awareness("doc:1").has("client-alice")).toBe(false);
  });

  test("an editor opened later sees the cursors that are already there", async () => {
    const { stores: [a, b] } = await room("alice", "bob");
    const docA = { clientID: 1001 };
    const awA = createYjsAwareness(a!.store, "doc:1", docA, { throttleMs: 0 });
    awA.setLocalState({ user: { name: "Alice" }, cursor: { anchor: 1, head: 1 } });

    const awB = createYjsAwareness(b!.store, "doc:1", { clientID: 2002 }, { throttleMs: 0 });
    await settled();
    expect(awB.getStates().get(docA.clientID)).toEqual({ user: { name: "Alice" }, cursor: { anchor: 1, head: 1 } });
  });

  test("rapid cursor moves are sent at most once per interval, ending on the latest", async () => {
    const { stores: [a, b] } = await room("alice", "bob");
    const docA = { clientID: 1001 };
    const awA = createYjsAwareness(a!.store, "doc:1", docA, { throttleMs: 20 });
    const awB = createYjsAwareness(b!.store, "doc:1", { clientID: 2002 });
    let received = 0;
    awB.on("change", () => received++);
    await settled();

    for (let i = 0; i < 50; i++) awA.setLocalStateField("cursor", i);
    await settled();
    expect(received).toBe(1);
    expect(awA.getLocalState()).toEqual({ cursor: 49 });
    await Bun.sleep(40);
    await settled();
    expect(received).toBe(2);
    expect(awB.getStates().get(docA.clientID)).toEqual({ cursor: 49 });
  });
});
