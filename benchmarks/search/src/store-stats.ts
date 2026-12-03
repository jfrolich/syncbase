/**
 * Layout statistics of a cached workspace, read from `manifest.json`, the
 * levels manifest and every segment's trailer and footer (`SBSEG001`), and
 * from the object listing. Read directly from the store, outside any count.
 */

import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import {
  type ObjectStoreLike,
  isDedupOnlySegment,
  readResolvedManifest,
  workspaceStoragePrefix,
} from "../../../packages/cf/src/index.ts";
import type { R2BucketLike } from "../../../packages/cf/src/index.ts";

export interface StoreStats {
  segments: number;
  segmentsByLevel: Record<string, number>;
  /** Segments holding only `__sb_dedup` rows (skipped by queries). */
  dedupOnlySegments: number;
  segmentBytes: number;
  largestSegmentBytes: number;
  /** Bytes of every object under the workspace prefix (segments, packs, manifests). */
  totalStoredBytes: number;
  storedBytesByClass: Record<string, number>;
  /** Sum of `len` of footer posting-block entries (compressed bytes). */
  postingBlockBytes: number;
  /** Posting-block bytes whose first key is in a `__ft:` (full-text) index. */
  fullTextPostingBlockBytes: number;
  dataBlockBytes: number;
  footerBytes: number;
  postingShareOfSegmentBytes: number;
  fullTextPostingShareOfSegmentBytes: number;
}

interface Footer {
  data_blocks: Array<{ len: number }>;
  /** Segment v6 and older (v7 has no posting blocks). */
  posting_blocks?: Array<{ len: number; min_key: { index_name: string } }>;
}

export async function storeStats(store: ObjectStoreLike & R2BucketLike, workspaceId: string): Promise<StoreStats> {
  const wasm = await loadSyncbaseWasm();
  const prefix = workspaceStoragePrefix(workspaceId, undefined, "plain");
  const resolved = await readResolvedManifest(store, prefix, {});
  const segs = resolved?.view.segments ?? [];
  const r2: R2BucketLike = store;

  const stats: StoreStats = {
    segments: segs.length,
    segmentsByLevel: {},
    dedupOnlySegments: 0,
    segmentBytes: 0,
    largestSegmentBytes: 0,
    totalStoredBytes: 0,
    storedBytesByClass: {},
    postingBlockBytes: 0,
    fullTextPostingBlockBytes: 0,
    dataBlockBytes: 0,
    footerBytes: 0,
    postingShareOfSegmentBytes: 0,
    fullTextPostingShareOfSegmentBytes: 0,
  };
  for (const seg of segs) {
    stats.segmentsByLevel[seg.level] = (stats.segmentsByLevel[seg.level] ?? 0) + 1;
    if (isDedupOnlySegment(seg)) stats.dedupOnlySegments++;
    const key = `${prefix}/segments/${seg.id}.sbseg`;
    const trailerObj = await r2.get(key, { range: { suffix: 32 } });
    if (!trailerObj) continue;
    stats.segmentBytes += trailerObj.size;
    stats.largestSegmentBytes = Math.max(stats.largestSegmentBytes, trailerObj.size);
    const trailer = JSON.parse(wasm.decodeSegmentTrailer(new Uint8Array(await trailerObj.arrayBuffer()))) as {
      footerOffset: number;
      footerLen: number;
      footerCrc32: number;
    };
    const footerObj = await r2.get(key, { range: { offset: trailer.footerOffset, length: trailer.footerLen } });
    if (!footerObj) continue;
    const footer = JSON.parse(
      wasm.decodeSegmentFooterBytes(new Uint8Array(await footerObj.arrayBuffer()), trailer.footerCrc32),
    ) as Footer;
    stats.footerBytes += trailer.footerLen;
    for (const b of footer.data_blocks) stats.dataBlockBytes += b.len;
    for (const b of footer.posting_blocks ?? []) {
      stats.postingBlockBytes += b.len;
      if (b.min_key.index_name.startsWith("__ft:")) stats.fullTextPostingBlockBytes += b.len;
    }
  }
  stats.postingShareOfSegmentBytes = stats.segmentBytes ? stats.postingBlockBytes / stats.segmentBytes : 0;
  stats.fullTextPostingShareOfSegmentBytes = stats.segmentBytes ? stats.fullTextPostingBlockBytes / stats.segmentBytes : 0;

  let cursor: string | undefined;
  do {
    const page = await store.list({ prefix: `${prefix}/`, ...(cursor ? { startAfter: cursor } : {}) });
    for (const o of page.objects) {
      stats.totalStoredBytes += o.size;
      const cls = o.key.endsWith("/manifest.json") ? "manifest" : (/\/(segments|manifests|packs|index)\//.exec(o.key)?.[1] ?? "other");
      stats.storedBytesByClass[cls] = (stats.storedBytesByClass[cls] ?? 0) + o.size;
    }
    cursor = page.truncated ? page.nextCursor : undefined;
  } while (cursor);
  return stats;
}
