import { expect, test } from "bun:test";
import { MemoryObjectStore, ScopedSyncRoom, deleteScope, createSyncbaseWorker, objectStoreAsR2Bucket } from "../src/index.ts";
import { acl, common } from "./scope-helpers.ts";
import { bunSqlite, entry, put, patch } from "./phase3-helpers.ts";

test("50 independent rooms: changing ACLs, streaming barriers, cold reads and deletes", async () => {
  const objectStore = new MemoryObjectStore();
  await Promise.all(Array.from({ length: 50 }, async (_, n) => {
    const id = `s${n}`, scopeKey = `session:${id}`;
    const room = new ScopedSyncRoom({ ...common, objectStore, scopeKey, acl, sql: bunSqlite(), streamCoalescing: { fields: ["Issue.title"] } });
    const worker = createSyncbaseWorker({ ...common, getObjectStore: () => objectStore, getR2: () => objectStoreAsR2Bucket(objectStore),
      authenticate: async () => ({ workspaceId: "org", userId: "u", syncGroups: room.acl.syncGroups }),
      authorizeScope: () => ({ allowed: true, cold: true, acl: room.acl }), getScopeRoom: () => { throw Error("hot"); },
      getSequencer: () => { throw Error("workspace"); }, upgradeToFanout: async () => new Response() });
    const cold = () => worker.fetch(new Request(`https://app/sync/scopes/${scopeKey}/bootstrap`), undefined);
    await room.commitBatch(entry(id, [put(id, { teamId: id }, [])]));
    for (let step = 2; step <= 6; step++) {
      const syncGroups = [`team:${Math.random() < .5 ? "a" : "b"}`];
      await room.updateScopeAcl({ aclSeq: step, syncGroups });
      const length = 1 + Math.floor(Math.random() * 60);
      const burst = Array.from({ length }, (_, i) => patch(id, { title: `${id}:${step}:${i}` }));
      const result = await room.submitMutations(entry(`${id}:${step}`, [...burst, patch(id, { votes: step })], syncGroups));
      expect(result.rejected).toBeEmpty();
      expect(result.events).toHaveLength(Math.ceil(length / 50) + 1);
      if (Math.random() < .5) {
        await room.flushL0ToR2();
        expect(await (await cold()).text()).toContain(`${id}:${step}:${length - 1}`);
      }
    }
    await deleteScope({ workspaceId: "org", scopeKey, objectStore, room, gracePeriodMs: 0 });
    expect((await cold()).status).toBe(410);
  }));
}, 30000);
