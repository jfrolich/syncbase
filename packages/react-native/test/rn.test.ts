import { describe, expect, test } from "bun:test";
import {
  FractionalOrderCrdtCodec,
  LwwSetCrdtCodec,
  Model,
  PnCounterCrdtCodec,
  type RustWasmModule,
  SyncedStore,
  createInProcessHost,
  field,
  model,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import { type KeyValueBackend, attachReactNativeLifecycle, createKeyValueOpfsRoot } from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

@model({ name: "Item", loadStrategy: "instant" })
class Item extends Model {
  @field() accessor name = "";
}

describe("@syncbase/react-native persistence & lifecycle + built-in CRDT merges", () => {
  test("createKeyValueOpfsRoot keeps a host's replica in binary (MMKV) and string (AsyncStorage) backends", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
    const bytesMap = new Map<string, Uint8Array>();
    const strMap = new Map<string, string>();
    const backends: KeyValueBackend[] = [
      {
        getBytes: (k) => bytesMap.get(k) ?? null,
        setBytes: (k, v) => void bytesMap.set(k, v),
        delete: (k) => void bytesMap.delete(k),
      },
      {
        getString: (k) => strMap.get(k) ?? null,
        setString: (k, v) => void strMap.set(k, v),
        delete: (k) => void strMap.delete(k),
      },
    ];
    for (const backend of backends) {
      const open = () => {
        const root = createKeyValueOpfsRoot(backend, "rn-demo");
        const host = createInProcessHost({ models: [Item], wasm, dbName: "rn-demo", opfsOptions: { getOpfsRoot: async () => root, idleFlushMs: 0 } });
        return { host, store: new SyncedStore({ userId: "u", models: [Item], host }) };
      };
      const s1 = open();
      const item = s1.store.create(Item, { name: "Saved on mobile" }, { id: rid("m1") });
      await item.save();
      await s1.store.settled();
      await s1.store.flushPersistence();
      s1.store.dispose();
      s1.host.host.dispose();

      // The app restarts: a new host reopens the replica (and its pending write) from the backend.
      const s2 = open();
      expect(await s2.store.restoreLocal()).toBe(true);
      expect((await s2.store.load(Item, rid("m1")))?.name).toBe("Saved on mobile");
      expect(s2.store.pendingCount).toBe(1);
      s2.store.dispose();
      s2.host.host.dispose();
    }
    expect(bytesMap.size).toBeGreaterThan(1);
    expect(strMap.size).toBeGreaterThan(1);
  });

  test("attachReactNativeLifecycle flushes & disconnects on background and reconnects on foreground/online", async () => {
    let appListener: ((s: string) => void) | null = null;
    let netListener: ((s: { isConnected: boolean }) => void) | null = null;
    let disconnects = 0;
    let connects = 0;

    const fakeStore = {
      flushPersistence: async () => {},
      disconnect: () => {
        disconnects++;
      },
      connect: async () => {
        connects++;
      },
    } as unknown as SyncedStore;

    const detach = attachReactNativeLifecycle(fakeStore, {
      appState: {
        addEventListener: (_t, l) => {
          appListener = l;
          return { remove: () => {} };
        },
      },
      netInfo: {
        addEventListener: (l) => {
          netListener = l;
          return () => {};
        },
      },
    });

    appListener!("background");
    await Bun.sleep(10);
    expect(disconnects).toBe(1);

    appListener!("active");
    expect(connects).toBe(1);

    netListener!({ isConnected: false });
    netListener!({ isConnected: true });
    expect(connects).toBe(2);

    detach();
  });

  test("built-in PN-Counter, LWW-Set, and FractionalOrder CRDTs merge commutatively across replicas", () => {
    const cA = PnCounterCrdtCodec.createDoc();
    const cB = PnCounterCrdtCodec.createDoc();
    const uA = cA.increment("ios", 5);
    const uB = cB.decrement("web", 2);
    const mergedCounter = PnCounterCrdtCodec.createDoc();
    PnCounterCrdtCodec.applyUpdate(mergedCounter, PnCounterCrdtCodec.mergeUpdates([uA, uB]));
    expect(mergedCounter.value).toBe(3);

    const sA = LwwSetCrdtCodec.createDoc();
    const sB = LwwSetCrdtCodec.createDoc();
    const su1 = sA.add("bug", 10);
    const su2 = sB.add("urgent", 12);
    const su3 = sB.remove("bug", 15);
    const mergedSet = LwwSetCrdtCodec.createDoc();
    LwwSetCrdtCodec.applyUpdate(mergedSet, LwwSetCrdtCodec.mergeUpdates([su1, su2, su3]));
    expect(mergedSet.values()).toEqual(["urgent"]);

    const oA = FractionalOrderCrdtCodec.createDoc();
    const oB = FractionalOrderCrdtCodec.createDoc();
    oA.moveBetween("a", null, null, 10);
    oA.moveBetween("b", "a", null, 11);
    // B has synced A's list (move keys are jittered, so replaying the moves would not match).
    FractionalOrderCrdtCodec.applyUpdate(oB, FractionalOrderCrdtCodec.encodeState(oA));
    oB.moveBetween("c", "a", "b", 12);
    const mergedOrder = FractionalOrderCrdtCodec.createDoc();
    FractionalOrderCrdtCodec.applyUpdate(
      mergedOrder,
      FractionalOrderCrdtCodec.mergeUpdates([
        FractionalOrderCrdtCodec.encodeState(oA),
        FractionalOrderCrdtCodec.encodeState(oB),
      ]),
    );
    expect(mergedOrder.orderedIds()).toEqual(["a", "c", "b"]);
  });
});
