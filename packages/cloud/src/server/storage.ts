import { createEdgeCachedR2, createWasmSegmentCodec, EdgeIndexCaches, MemoryLevelsManifestCache, type R2BucketLike } from "@syncbase/cf";
import { initSyncbaseWasmSync } from "@syncbase/wasm";
import module from "@syncbase/wasm/syncbase_wasm_bg.wasm";
import type { Bucket, Location } from "./platform.ts";

export const wasm = () => initSyncbaseWasmSync(module as unknown as WebAssembly.Module);
export const indexCaches = new EdgeIndexCaches({ levels: new MemoryLevelsManifestCache(), rootMaxAgeMs: 30000, segmentFooterBytes: 1024 * 1024 });
let codec: ReturnType<typeof createWasmSegmentCodec> | undefined;
export const segmentCodec = () => codec ??= createWasmSegmentCodec(wasm(), { maxCachedFooterBytes: 8 << 20 });
export interface Metrics {
  edge_cache: number; segment_read: number; sequencer: number; fanout: number;
  cacheLookups: number; cacheHits: number; segmentReads: number;
}
export const metrics = (): Metrics => ({ edge_cache: 0, segment_read: 0, sequencer: 0, fanout: 0, cacheLookups: 0, cacheHits: 0, segmentReads: 0 });
export async function timed<T>(io: Metrics, key: "sequencer" | "fanout", task: Promise<T>) {
  const start = Date.now();
  try { return await task; } finally { io[key] += Date.now() - start; }
}

/** Apply the physical prefix *before* cache lookup. The logical workspace
 * name also includes the generation so decoded index/manifest keys are unique. */
export function storage(bucket: Bucket, l: Location, io?: Metrics, useEdgeCache = true): Bucket {
  const prefix = `p/${l.projectId}/w/${l.workspaceId}/`;
  const physical = (key: string) => prefix + key;
  const raw: R2BucketLike = {
    async get(key, opts) {
      const start = Date.now();
      const result = await bucket.get(key, opts);
      if (io) {
        io.segment_read += Date.now() - start;
        io.segmentReads++;
        if (useEdgeCache && immutable(key)) io.cacheHits--;
      }
      return result;
    },
    put: (key, body, options) => bucket.put(key, body, options),
    delete: keys => bucket.delete(keys),
  };
  const reads = io && useEdgeCache ? createEdgeCachedR2(raw, { maxCacheCalls: 600 }) : raw;
  return {
    async get(key, opts) {
      if (!io || !useEdgeCache || !immutable(key)) return reads.get(physical(key), opts);
      io.cacheLookups++;
      io.cacheHits++;
      const start = Date.now();
      const result = await reads.get(physical(key), opts);
      io.edge_cache += Date.now() - start;
      return result;
    },
    head: key => bucket.head(physical(key)),
    put: (key, body, options) => bucket.put(physical(key), body, options),
    ...(bucket.createMultipartUpload && {
      createMultipartUpload: (key, options) => bucket.createMultipartUpload!(physical(key), options),
    } satisfies Partial<Bucket>),
    delete: keys => bucket.delete(Array.isArray(keys) ? keys.map(physical) : physical(keys)),
    async list(options) {
      const page = await bucket.list({ ...options, prefix: physical(options.prefix), ...(options.startAfter ? { startAfter: physical(options.startAfter) } : {}) });
      return { truncated: page.truncated, objects: page.objects.map(o => ({ key: o.key.slice(prefix.length), size: o.size, etag: o.etag, uploaded: o.uploaded })) };
    },
  };
}
const immutable = (key: string) => /\.(sbseg|sbidx)$|\/manifests\/[^/]+\.json$/.test(key);
