import { DurableObject } from "cloudflare:workers";
import {
  EdgeIndexCaches,
  MemoryLevelsManifestCache,
  MemorySegmentBlockCache,
  SqlPageCache,
  createSyncbaseWorker,
  type AuthenticatedUser,
} from "@syncbase/cf";
import { SYNCBASE_BINARY_MIME } from "@syncbase/client";
import { ApiFailure, found } from "./http.ts";
import { migrations, shardName, type EngineConfig, type Identity } from "./platform.ts";
import { reader } from "./router.ts";
import { metrics, segmentCodec, storage, timed } from "./storage.ts";

/**
 * Warm query reader for large workspaces. Keeps decoded index pages, segment
 * footers, and hot blocks on local disk (`SqlPageCache`) and in memory so
 * repeated queries avoid cold segment/index fetches across stateless isolates.
 */
export class ReaderDO extends DurableObject {
  private pages = new SqlPageCache(this.ctx.storage.sql, { maxBytes: 256 << 20 });
  private caches = new EdgeIndexCaches({
    levels: new MemoryLevelsManifestCache(),
    blocks: new MemorySegmentBlockCache(16 << 20),
    rootMaxAgeMs: 30_000,
    segmentFooterBytes: 4 << 20,
  });

  async erase() {
    await this.ctx.storage.deleteAll();
    this.pages = new SqlPageCache(this.ctx.storage.sql, { maxBytes: 256 << 20 });
    this.caches = new EdgeIndexCaches({
      levels: new MemoryLevelsManifestCache(),
      blocks: new MemorySegmentBlockCache(16 << 20),
      rootMaxAgeMs: 30_000,
      segmentFooterBytes: 4 << 20,
    });
  }

  async fetch(request: Request): Promise<Response> {
    const c: EngineConfig = JSON.parse(decodeURIComponent(found(request.headers.get("x-reader-config"))));
    const auth: AuthenticatedUser = JSON.parse(decodeURIComponent(found(request.headers.get("x-reader-auth"))));
    const identity: Identity = JSON.parse(decodeURIComponent(found(request.headers.get("x-reader-identity"))));
    const ids: string[] = JSON.parse(decodeURIComponent(found(request.headers.get("x-reader-ids"))));
    const hint = decodeURIComponent(request.headers.get("x-reader-hint") ?? identity.userId);
    const single = c.partitions.strategy === "single";
    const shard = this.env.FANOUT.getByName(shardName(c, hint));
    const io = metrics();
    const hitsBefore = this.pages.hits;
    const missesBefore = this.pages.misses;

    const seq = reader(this.env, c, ids, io);
    const sync = createSyncbaseWorker({
      schema: c.schema,
      schemaVersion: c.schemaVersion,
      migrations: migrations(c.schemaVersion),
      authenticate: async () => auth,
      getR2: () => this.pages.through(storage(this.env.SEGMENTS, c, io, false)),
      keyPrefixMode: "hashed",
      edgeCacheCallsPerRequest: 0,
      indexCaches: this.caches,
      segmentCodec: segmentCodec(),
      hotReadSource: "fanout-preferred",
      resolvePartitions: single ? undefined : () => ids,
      getSequencer: () => seq,
      getFanout: () => ({
        submitMutations: (entry) => timed(io, "fanout", shard.submit(c, identity, entry)),
        readHotRows: (groups, model) => timed(io, "fanout", shard.hot(groups, model)),
        readDelta: (after, groups, opts) =>
          timed(
            io,
            "fanout",
            shard.delta(after, groups, {
              limit: opts?.limit,
              partitionSeqs: single
                ? undefined
                : Object.fromEntries(ids.map((pid) => [pid, opts?.partitionSeqs?.[pid] ?? (opts?.partitionSeqs ? 0 : after)])),
            }),
          ),
      }),
      upgradeToFanout: async () => new Response("Not supported", { status: 405 }),
    });

    const result = await sync.fetch(request, this.env);
    const diskHits = this.pages.hits - hitsBefore;
    const diskMisses = this.pages.misses - missesBefore;
    const headers = new Headers(result.headers);
    headers.set(
      "x-reader-io",
      JSON.stringify({
        segment_read: io.segment_read,
        sequencer: io.sequencer,
        fanout: io.fanout,
        segmentReads: io.segmentReads,
        cacheHits: diskHits,
        cacheLookups: diskHits + diskMisses,
      }),
    );
    if (result.status >= 400 && !result.headers.get("content-type")?.includes(SYNCBASE_BINARY_MIME)) {
      const text = await result.text();
      if (/cloudflare|durable\s*objects?|\bworkers?\b|\br2\b/i.test(text)) {
        throw new ApiFailure(result.status, result.status >= 500 ? "Sync Engine unavailable" : "Invalid sync request");
      }
      return new Response(text, { status: result.status, headers });
    }
    return new Response(result.body, { status: result.status, headers });
  }
}
