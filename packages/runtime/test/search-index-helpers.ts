/** Shared by the search index server tests: the schema, a seeded generator of writes, and the engine's invariant check. */

import type { MutationOp, SchemaDescriptor, SchemaMigration } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type ManifestV2,
  ObjectManifestStore,
  type ObjectStoreLike,
  type SegmentCodec,
  type SyncbaseIndexWasm,
  createWasmSegmentCodec,
  executorManifestJson,
  hasSearchIndex,
  indexFilesOf,
  indexObjectKey,
  indexedFor,
  resolveAllSegments,
  resolveIndexLevels,
  segmentObjectKey,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

export function issueSchema(extraFullText = false): SchemaDescriptor {
  return {
    models: {
      Issue: {
        name: "Issue",
        loadStrategy: "instant",
        fields: [
          { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
          { name: "body", fieldType: "string", indexed: false, lazy: false, fullText: extraFullText },
          { name: "votes", fieldType: "number", indexed: true, lazy: false },
          { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        ],
        indexes: [{ name: "byTeamVotes", fields: ["teamId", "votes"] }],
        allowedSyncGroupPrefixes: ["team:"],
      },
    },
  };
}

/** v1 -> v2: titles are upper-cased, so every title posting changes. */
export const upperTitles: SchemaMigration = {
  fromVersion: 1,
  toVersion: 2,
  up(row) {
    const t = row.fields.title;
    if (!t || t.kind !== "scalar" || typeof t.value !== "string") return row;
    return { ...row, fields: { ...row.fields, title: { ...t, value: t.value.toUpperCase() } } };
  },
};

const WORDS = ["rust", "range", "index", "merge", "query", "level", "fence", "token", "alpha", "beta"];

export function rng(seed: number) {
  let s = seed >>> 0 || 1;
  const next = () => {
    s ^= s << 13;
    s >>>= 0;
    s ^= s >>> 17;
    s ^= s << 5;
    s >>>= 0;
    return s / 0x1_0000_0000;
  };
  return {
    next,
    int: (n: number) => Math.floor(next() * n),
    pick: <T>(xs: readonly T[]) => xs[Math.floor(next() * xs.length)]!,
  };
}

export type Rng = ReturnType<typeof rng>;

export function randomOp(r: Rng, ids: number, groups: readonly string[]): MutationOp {
  const id = rid(`i-${String(r.int(ids)).padStart(3, "0")}`);
  const title = Array.from({ length: 1 + r.int(4) }, () => r.pick(WORDS)).join(" ");
  const roll = r.next();
  if (roll < 0.15) return { op: "delete", model: "Issue", id };
  if (roll < 0.4) {
    return { op: "patch", model: "Issue", id, fields: r.next() < 0.5 ? { title } : { votes: r.int(5) } };
  }
  const group = r.pick(groups);
  return {
    op: "put",
    model: "Issue",
    id,
    fields: { title, body: r.pick(WORDS), votes: r.int(5), teamId: group.slice(5) },
    syncGroups: [group],
  };
}

let wasmPromise: Promise<{ wasm: SyncbaseIndexWasm; codec: SegmentCodec }> | null = null;

export function loadIndexWasm(blockSize = 512) {
  wasmPromise ??= loadSyncbaseWasm().then((mod) => {
    if (!hasSearchIndex(mod)) throw new Error("syncbase-wasm has no search index exports (rebuild it)");
    const codec = createWasmSegmentCodec(mod as unknown as Parameters<typeof createWasmSegmentCodec>[0], { blockSize });
    return { wasm: mod, codec };
  });
  return wasmPromise;
}

/**
 * Check every index invariant of one storage root (a workspace or one
 * partition). `exact` recomputes every posting list from the flushed rows;
 * it needs an index built for `schema` (no reindex pending).
 */
export async function checkRoot(
  wasm: SyncbaseIndexWasm,
  store: ObjectStoreLike,
  prefix: string,
  schema: SchemaDescriptor,
  schemaVersion: number,
): Promise<{ manifest: ManifestV2; report: Record<string, number | boolean> }> {
  const loaded = await new ObjectManifestStore(store, prefix).load();
  if (!loaded) throw new Error(`no manifest under ${prefix}`);
  const manifest = loaded.manifest;
  const segments = await resolveAllSegments(store, prefix, manifest);
  const levels = await resolveIndexLevels(store, manifest.index);
  const keys: string[] = [];
  const blobs: Uint8Array[] = [];
  for (const seg of segments.all) {
    const obj = await store.get(segmentObjectKey(prefix, seg.id));
    if (!obj || obj === "not-modified") throw new Error(`segment ${seg.id} listed but missing`);
    keys.push(seg.id);
    blobs.push(new Uint8Array(await obj.arrayBuffer()));
  }
  for (const f of indexFilesOf(manifest.index, levels)) {
    const obj = await store.get(indexObjectKey(prefix, f.id));
    if (!obj || obj === "not-modified") throw new Error(`index file ${f.id} listed but missing`);
    keys.push(`index/${f.id}.sbidx`);
    blobs.push(new Uint8Array(await obj.arrayBuffer()));
  }
  const fingerprints = JSON.parse(wasm.indexSchemaFingerprints(JSON.stringify(schema), schemaVersion)) as Record<string, string>;
  const exact = Object.keys(manifest.index.nextDocId).every((m) => indexedFor(manifest.index, m, fingerprints[m]));
  const manifestJson = executorManifestJson(wasm, {
    segments: segments.all,
    index: manifest.index,
    levels,
    flushedSeq: manifest.flushedSeq,
    schemaVersion: manifest.schemaVersion,
  });
  const report = JSON.parse(
    wasm.checkIndexInvariants(JSON.stringify(schema), manifestJson, exact, JSON.stringify(keys), blobs),
  ) as Record<string, number | boolean>;
  return { manifest, report };
}
