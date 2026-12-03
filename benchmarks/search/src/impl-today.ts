/**
 * Today's server query path: `POST /sync/query` on the worker returned by
 * `createSyncbaseWorker`, which runs `EdgeSegmentReader.readDeclarativeQuery`
 * (since RFC 0003 Phase 4b: the edge reader, `IndexExecution` over range
 * reads of the index files and segments).
 *
 * Hot rows: the loader consolidates the whole WAL, so the worker runs with
 * `hotReadSource: "r2-only"` (the sequencer would return no rows anyway).
 */

import type { QueryResult } from "../../../packages/client/src/index.ts";
import { createSyncbaseWorker, createWasmSegmentCodec } from "../../../packages/cf/src/index.ts";
import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import type { SearchImplementation } from "./implementation.ts";

export const todayImplementation: SearchImplementation = {
  name: "today-worker-sync-query",
  async open(store, ctx) {
    const wasm = await loadSyncbaseWasm();
    // A new codec and worker per reader: footer caches and the levels-manifest cache start empty.
    const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
    const groupsByRequest = new WeakMap<Request, string[]>();
    const worker = createSyncbaseWorker<undefined>({
      schema: ctx.schema,
      segmentCodec: codec,
      hotReadSource: "r2-only",
      authenticate: async (req) => ({
        workspaceId: ctx.workspaceId,
        userId: "bench",
        syncGroups: groupsByRequest.get(req) ?? [],
      }),
      getR2: () => store,
      getObjectStore: () => store,
      getSequencer: () => {
        throw new Error("the benchmark worker never reaches the sequencer");
      },
      upgradeToFanout: async () => new Response("no websockets", { status: 400 }),
    });
    return {
      async query(spec, syncGroups) {
        const req = new Request("https://bench.local/sync/query", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ spec }),
        });
        groupsByRequest.set(req, syncGroups);
        const res = await worker.fetch(req, undefined);
        const body = await res.text();
        if (res.status !== 200) throw new Error(`/sync/query ${res.status}: ${body.slice(0, 500)}`);
        const result = JSON.parse(body) as QueryResult;
        return {
          hits: result.hits.length,
          ...(result.total !== undefined ? { total: result.total } : {}),
          ids: result.hits.map((h) => h.id),
          responseBytes: body.length,
        };
      },
    };
  },
};
