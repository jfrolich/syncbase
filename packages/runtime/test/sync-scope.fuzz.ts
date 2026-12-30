import { expect, test } from "bun:test";
import { MemoryObjectStore, SyncScope, deleteScope, createSyncbaseWorker, objectStoreAsR2Bucket } from "../src/index.ts";
import { acl, common } from "./scope-helpers.ts";
import { bunSqlite, entry, put, patch } from "./phase3-helpers.ts";
import { rid } from "../../client/test/rid.ts";

test("50 independent scopes: changing ACLs, FIFO writes, cold reads and deletes", async () => {
  const objectStore = new MemoryObjectStore();
  await Promise.all(Array.from({ length: 50 }, async (_, n) => {
    const id = rid(`s${n}`), scopeKey = `session:${id}`;
    const scope = new SyncScope({ ...common, objectStore, scopeKey, acl, sql: bunSqlite() });
    const worker = createSyncbaseWorker({ ...common, getObjectStore: () => objectStore, getR2: () => objectStoreAsR2Bucket(objectStore),
      authenticate: async () => ({ workspaceId: "org", userId: "u", syncGroups: scope.acl.syncGroups }),
      authorizeScope: () => ({ allowed: true, cold: true, acl: scope.acl }), getScope: () => { throw Error("hot"); },
      getSequencer: () => { throw Error("workspace"); }, upgradeToFanout: async () => new Response() });
    const cold = () => worker.fetch(new Request(`https://app/sync/scopes/${scopeKey}/bootstrap`), undefined);
    await scope.commitBatch(entry(id, [put(id, { teamId: id }, [])]));
    for (let step = 2; step <= 6; step++) {
      const syncGroups = [`team:${Math.random() < .5 ? "a" : "b"}`];
      await scope.updateScopeAcl({ aclSeq: step, syncGroups });
      const length = 1 + Math.floor(Math.random() * 60);
      const burst = Array.from({ length }, (_, i) => patch(id, { title: `${id}:${step}:${i}` }));
      const result = await scope.submitMutations(entry(`${id}:${step}`, [...burst, patch(id, { votes: step })], syncGroups));
      expect(result.rejected).toBeEmpty();
      expect(result.events).toHaveLength(length + 1);
      if (Math.random() < .5) {
        await scope.flushL0ToR2();
        expect(await (await cold()).text()).toContain(`${id}:${step}:${length - 1}`);
      }
    }
    await deleteScope({ workspaceId: "org", scopeKey, objectStore, scope, gracePeriodMs: 0 });
    expect((await cold()).status).toBe(410);
  }));
}, 30000);
