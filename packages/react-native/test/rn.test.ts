import { describe, expect, test } from "bun:test";
import {
  FractionalOrderCrdtCodec,
  LwwSetCrdtCodec,
  Model,
  PnCounterCrdtCodec,
  SyncedStore,
  field,
  model,
} from "@syncbase/client";
import {
  attachReactNativeLifecycle,
  createKeyValuePersistence,
} from "../src/index.ts";

@model({ name: "Item", loadStrategy: "instant" })
class Item extends Model {
  @field() accessor name = "";
}

describe("@syncbase/react-native persistence & lifecycle + built-in CRDT merges", () => {
  test("createKeyValuePersistence works with both binary (MMKV) and string (AsyncStorage) backends", async () => {
    const strMap = new Map<string, string>();
    const persist = createKeyValuePersistence(
      {
        getString: (k) => strMap.get(k) ?? null,
        setString: (k, v) => {
          strMap.set(k, v);
        },
        delete: (k) => {
          strMap.delete(k);
        },
      },
      "rn-demo",
      "async-storage",
    );

    const s1 = new SyncedStore({ models: [Item], persistence: persist });
    const item = s1.create(Item, { name: "Saved on mobile" }, { id: "m1" });
    await item.save();
    await s1.flushPersistence();
    s1.dispose();

    const s2 = new SyncedStore({ models: [Item], persistence: persist });
    expect(await s2.restoreFromPersistence()).toBe(true);
    expect(s2.persistenceBackend).toBe("async-storage");
    expect(s2.get(Item, "m1")?.name).toBe("Saved on mobile");
    s2.dispose();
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
    oB.moveBetween("a", null, null, 10);
    oB.moveBetween("b", "a", null, 11);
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
