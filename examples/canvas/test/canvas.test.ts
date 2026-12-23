import { describe, expect, test } from "bun:test";
import {
  type CommittedEvent,
  type InMemoryServerBackend,
  InMemorySyncHub,
  type RustWasmModule,
  SyncedStore,
  commandApply,
  createInProcessHost,
  decodeRows,
  opToRustJson,
  resolveSchema,
  stableId,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import lockfile from "../syncbase.lock.json";
import { CANVAS_SEED_GROUPS, canvasSeedMutations } from "../server/seed.ts";
import { BOARD_ID, Board, CANVAS_COMMANDS, CANVAS_MODELS, CanvasNode, Connector, alignNodes, nudgeNodes } from "../src/shared/models.ts";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/** A server (the Rust engine, as the sequencer keeps it) seeded with the demo board, and clients connected to it. */
async function world() {
  const { schema } = resolveSchema({ models: CANVAS_MODELS, lockfile });
  const server = new wasm.WasmEngine(JSON.stringify(schema));
  for (const cmd of CANVAS_COMMANDS) server.registerCommand!(cmd.name, commandApply(cmd));
  let seq = 0;
  const log: CommittedEvent[] = [];
  const backend: InMemoryServerBackend = {
    async submitMutations(_u, _g, mutations) {
      const events: CommittedEvent[] = [];
      for (const m of mutations) {
        const ev = { seq: ++seq, clientEventId: m.clientEventId, op: m.op };
        server.applyServerBatch(JSON.stringify({ events: [{ ...ev, op: opToRustJson(m.op) }], rejected: [], headSeq: seq }));
        log.push(ev);
        events.push(ev);
      }
      return { events, rejected: [], headSeq: seq };
    },
    async fetchBootstrap() {
      return { rows: ["Board", "CanvasNode", "Connector"].flatMap((m) => decodeRows(server.scanModel(m))), headSeq: seq };
    },
    async fetchPartial({ model, indexName, keyValue }) {
      return { rows: decodeRows(server.scanIndex!(model, indexName, keyValue)), firstSeq: seq };
    },
    async fetchDelta(afterSeq) {
      return { events: log.filter((e) => e.seq > afterSeq), rejected: [], headSeq: seq };
    },
  };
  await backend.submitMutations("system", CANVAS_SEED_GROUPS, canvasSeedMutations());
  const hub = new InMemorySyncHub(backend);
  const hosts: Array<ReturnType<typeof createInProcessHost>> = [];
  const client = async (userId: string) => {
    const host = createInProcessHost({
      models: CANVAS_MODELS,
      lockfile,
      commands: CANVAS_COMMANDS,
      wasm,
      transport: hub.createTransport(),
      dbName: `canvas-${userId}`,
      opfsOptions: { getOpfsRoot: async () => null },
    });
    hosts.push(host);
    const store = new SyncedStore({ models: CANVAS_MODELS, lockfile, host, userId, syncGroups: CANVAS_SEED_GROUPS });
    await store.connect();
    return store;
  };
  /** Until `cond` holds: every host, the hub and every tab take turns. */
  const until = async (cond: () => boolean, what: string) => {
    for (let i = 0; i < 300 && !cond(); i++) {
      for (const h of hosts) await h.settled();
      await new Promise((r) => setTimeout(r, 1));
    }
    if (!cond()) throw new Error(`${what} never happened`);
  };
  const serverNode = (id: string) => decodeRows(server.scanModel("CanvasNode")).find((r) => r.key.id === id)!.row.fields;
  return { client, until, serverNode };
}

const node = (store: SyncedStore, id: string) => store.get(CanvasNode, id)!;

describe("examples/canvas", () => {
  test("the seed is a board with frames below stickies, votes and connectors", async () => {
    const { client, until } = await world();
    const ada = await client("ada");
    await until(() => ada.all(CanvasNode).length === 16, "seed loads");
    const board = (await ada.load(Board, BOARD_ID))!;
    expect(board.title).toBe("Syncbase architecture brainstorm");
    const order = board.layerOrder.doc.orderedIds();
    expect(order.slice(0, 2).sort()).toEqual([stableId("f-client"), stableId("f-edge")].sort());
    expect(order).toHaveLength(16);
    expect(node(ada, stableId("s-optimistic")).votes.doc.value).toBe(5);
    await until(() => ada.all(Connector).length === 6, "connectors load");
  });

  test("offline nudges, align, votes and z-order edits merge with a peer's concurrent edits", async () => {
    const { client, until, serverNode } = await world();
    const ada = await client("ada");
    const ben = await client("ben");
    await until(() => ben.all(CanvasNode).length === 16 && ada.all(CanvasNode).length === 16, "both load");

    ben.disconnect();
    // Ben, offline: nudges a sticky twice, aligns another's right edge to x = 1000, votes, sends a sticky to the back.
    await ben.runCommand(nudgeNodes, stableId("s-worker"), { dx: 5, dy: 0 });
    await ben.runCommand(nudgeNodes, stableId("s-worker"), { dx: 0, dy: 20 });
    await ben.runCommand(alignNodes, stableId("s-r2"), { edge: "right", to: 1000 });
    node(ben, stableId("s-optimistic")).votes.doc.increment("ben", 1);
    const benOrder = (await ben.load(Board, BOARD_ID))!.layerOrder.doc;
    benOrder.moveBetween(stableId("s-dark"), null, benOrder.orderedIds()[0]!);
    // His own view shows it at once.
    expect(node(ben, stableId("s-worker")).x).toBe(45);

    // Ada, online meanwhile: nudges the same sticky, widens the aligned one, votes, brings a sticky to front.
    await ada.runCommand(nudgeNodes, stableId("s-worker"), { dx: 10, dy: 0 });
    const r2 = node(ada, stableId("s-r2"));
    r2.width = 300;
    await r2.save();
    node(ada, stableId("s-optimistic")).votes.doc.increment("ada", 1);
    const adaOrder = (await ada.load(Board, BOARD_ID))!.layerOrder.doc;
    adaOrder.moveBetween(stableId("s-worker"), adaOrder.orderedIds().at(-1)!, null);

    await ben.connect();
    const converged = (s: SyncedStore) =>
      node(s, stableId("s-worker")).x === 55 && node(s, stableId("s-worker")).y === 100 && node(s, stableId("s-r2")).x === 700 && node(s, stableId("s-optimistic")).votes.doc.value === 7;
    await until(() => converged(ada) && converged(ben), "both converge");

    // Every nudge counts (40 + 5 + 10, 80 + 20); the align replays on Ada's wider node (1000 - 300).
    expect(serverNode(stableId("s-worker"))).toMatchObject({ x: { value: 55 }, y: { value: 100 } });
    expect(serverNode(stableId("s-r2"))).toMatchObject({ x: { value: 700 }, width: { value: 300 } });
    for (const s of [ada, ben]) {
      const ids = (await s.load(Board, BOARD_ID))!.layerOrder.doc.orderedIds();
      expect(ids[0]).toBe(stableId("s-dark"));
      expect(ids.at(-1)).toBe(stableId("s-worker"));
    }
  });

  test("an AI layout proposal stays in its named overlay until it is promoted", async () => {
    const { client, until, serverNode } = await world();
    const ada = await client("ada");
    const ben = await client("ben");
    await until(() => ben.all(CanvasNode).length === 16 && ada.all(CanvasNode).length === 16, "both load");
    // Each proposal is its own overlay, as the app names them.
    const overlayX = (name: string, id: string) => ada.query(CanvasNode).inOverlay(name).where("boardId", BOARD_ID).all().find((n) => n.id === id)?.x;

    ada.createOverlay("ai-layout-1", { fromOptimistic: true });
    await ada.applyLocalToOverlay("ai-layout-1", { op: "patch", model: "CanvasNode", id: stableId("s-dark"), fields: { x: 2000, y: 40 }, syncGroups: CANVAS_SEED_GROUPS });
    await until(() => overlayX("ai-layout-1", stableId("s-dark")) === 2000, "the overlay shows the proposal");
    expect(node(ada, stableId("s-dark")).x).toBe(1260);

    // Discarded: nothing was sent.
    ada.discardOverlay("ai-layout-1");
    expect(ada.listOverlays()).toEqual([]);
    expect(serverNode(stableId("s-dark"))).toMatchObject({ x: { value: 1260 } });

    ada.createOverlay("ai-layout-2", { fromOptimistic: true });
    await ada.applyLocalToOverlay("ai-layout-2", { op: "patch", model: "CanvasNode", id: stableId("s-dark"), fields: { x: 1500 }, syncGroups: CANVAS_SEED_GROUPS });
    await until(() => overlayX("ai-layout-2", stableId("s-dark")) === 1500, "the second proposal shows");
    expect(node(ben, stableId("s-dark")).x).toBe(1260);
    await ada.promoteOverlay("ai-layout-2");
    await until(() => node(ada, stableId("s-dark")).x === 1500 && node(ben, stableId("s-dark")).x === 1500, "the promoted layout reaches everyone");
    expect(serverNode(stableId("s-dark"))).toMatchObject({ x: { value: 1500 } });
  });
});
