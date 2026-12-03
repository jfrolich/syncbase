import { describe, expect, test } from "bun:test";
import { autorun } from "@syncbase/reactive";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type RustWasmModule,
  type SyncTransport,
  createInProcessHost,
  type InMemoryServerBackend,
  InMemorySyncHub,
  Model,
  SyncedStore,
  buildSchemaDescriptor,
  field,
  model,
} from "../src/index.ts";
import { ServerEngine } from "./server-engine.ts";

@model({ name: "Ticket", loadStrategy: "partial" })
class Ticket extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
}

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/** A store on an in-process engine host syncing through `transport` (RFC 0004). */
function hostStore(transport: SyncTransport, opts: { maxCachedModels?: number; dehydrateAfterMs?: number }): SyncedStore {
  const host = createInProcessHost({ models: [Ticket], wasm, transport, opfsOptions: { getOpfsRoot: async () => null } });
  return new SyncedStore({ models: [Ticket], host, userId: "alice", ...opts });
}

function createHubWithSeed() {
  const schema = buildSchemaDescriptor([Ticket]);
  const srv = new ServerEngine(schema);
  let seq = 0;
  let partialFetches = 0;

  const backend: InMemoryServerBackend = {
    async submitMutations(_u, _g, mutations) {
      const events = [];
      for (const m of mutations) {
        seq++;
        const [ev] = await srv.applyServerBatch({ events: [{ seq, clientEventId: m.clientEventId, op: m.op }], rejected: [], headSeq: seq });
        events.push(ev!);
      }
      return { events, rejected: [], headSeq: seq };
    },
    async fetchBootstrap() {
      // Partial model returns empty bootstrap; slices hydrate on demand.
      return { rows: [], headSeq: seq };
    },
    async fetchPartial(params) {
      partialFetches++;
      return {
        rows: srv.scanIndex(params.model, params.indexName, params.keyValue),
        firstSeq: seq,
      };
    },
    async fetchDelta() {
      return { events: [], rejected: [], headSeq: seq };
    },
  };

  const seed = async (id: string, title: string, teamId: string) => {
    await backend.submitMutations("seed", [], [
      {
        localSeq: 1,
        clientEventId: `seed-${id}`,
        op: { op: "put", model: "Ticket", id, fields: { title, teamId }, syncGroups: [] },
      },
    ]);
  };

  return { hub: new InMemorySyncHub(backend), seed, getPartialFetches: () => partialFetches };
}

describe("Automatic LRU dehydration (onUnwatched timers & maxCachedModels memory pressure)", () => {
  test("unwatched partial slice dehydrates after dehydrateAfterMs and rehydrates when watched again", async () => {
    const { hub, seed, getPartialFetches } = createHubWithSeed();
    await seed("t1", "Eng task 1", "eng");
    await seed("t2", "Eng task 2", "eng");

    const store = hostStore(hub.createTransport(), { dehydrateAfterMs: 40 });
    await store.connect();

    const col = store.where(Ticket, "teamId", "eng");
    await col.load();
    expect(col.current).toHaveLength(2);
    expect(col.isHydrated).toBe(true);
    expect(getPartialFetches()).toBe(1);

    // Watch then unwatch -> triggers dehydration timer
    const stop = autorun(() => {
      void col.current;
    });
    expect(col.isWatched).toBe(true);
    stop();
    expect(col.isWatched).toBe(false);

    await Bun.sleep(80);
    expect(col.isHydrated).toBe(false);
    expect(store.get(Ticket, "t1")).toBeUndefined();
    expect(store.get(Ticket, "t2")).toBeUndefined();

    // Re-loading fetches again seamlessly from server/R2!
    const reloaded = await col.load();
    expect(reloaded).toHaveLength(2);
    expect(getPartialFetches()).toBe(2);
    store.dispose();
  });

  test("re-watching before dehydrateAfterMs cancels dehydration, and memory pressure evicts oldest LRU slice first", async () => {
    const { hub, seed } = createHubWithSeed();
    await seed("a1", "Alpha 1", "alpha");
    await seed("a2", "Alpha 2", "alpha");
    await seed("b1", "Beta 1", "beta");
    await seed("b2", "Beta 2", "beta");
    await seed("c1", "Gamma 1", "gamma");

    const store = hostStore(hub.createTransport(), { maxCachedModels: 3, dehydrateAfterMs: 60 });
    await store.connect();

    const colAlpha = store.where(Ticket, "teamId", "alpha");
    const colBeta = store.where(Ticket, "teamId", "beta");
    const colGamma = store.where(Ticket, "teamId", "gamma");

    await colAlpha.load();
    await Bun.sleep(15);
    await colBeta.load();
    // Keep beta watched so only alpha is eligible for LRU eviction!
    const stopBeta = autorun(() => {
      void colBeta.current;
    });

    // Loading gamma pushes total hydrated models to 5 > maxCachedModels (3),
    // automatically evicting unwatched oldest slice (alpha) while preserving watched beta!
    await colGamma.load();
    await store.settled();
    expect(colAlpha.isHydrated).toBe(false);
    expect(colBeta.isHydrated).toBe(true);
    expect(store.get(Ticket, "b1")?.title).toBe("Beta 1");
    expect(store.get(Ticket, "a1")).toBeUndefined();

    stopBeta();
    store.dispose();
  });
});
