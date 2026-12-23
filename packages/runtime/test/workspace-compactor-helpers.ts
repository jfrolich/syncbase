import { type RowKey, type RowState, isRowDeleted } from "@syncbase/client";
import {
  EdgeSegmentReader,
  FaultInjectingObjectStore,
  MemoryObjectStore,
  ObjectEpochWalStore,
  ObjectManifestStore,
  type ObjectStoreLike,
  WorkspaceCompactor,
  type WorkspaceCompactorOptions,
  WorkspaceSequencer,
  manifestObjectKey,
  manifestObjectKeys,
  workspaceStoragePrefix,
} from "../src/index.ts";
import { bunSqlite, entry, sortRows, uniqueTag } from "./phase3-helpers.ts";
import { issueSchema, loadIndexWasm } from "./search-index-helpers.ts";
import { rid } from "../../client/test/rid.ts";

export const GROUPS = ["team:a", "team:b"];
export const schema = issueSchema();
export const { wasm, codec } = await loadIndexWasm();

export const EAGER = { checkpointLifetimeMs: 0 };

let workspaceNum = 0;

/** A fresh workspace on a fresh store. */
export function workspace() {
  const ws = `ws-compactor-${++workspaceNum}`;
  const prefix = workspaceStoragePrefix(ws);
  const store = new MemoryObjectStore();
  return { ws, prefix, store, manifestKey: manifestObjectKey(prefix) };
}

export type Workspace = ReturnType<typeof workspace>;

export const put = (id: string, title: string, group = "team:a") => ({
  op: "put" as const,
  model: "Issue",
  id,
  fields: { title, body: "body", votes: 1, teamId: group.slice(5) },
  syncGroups: [group],
});

/** A single-node writer (DO SQLite WAL) that never compacts on its own unless `options` say so. */
export function sqlWriter(w: Workspace, options: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {}) {
  return new WorkspaceSequencer({
    workspaceId: w.ws,
    schema,
    sql: bunSqlite(),
    objectStore: w.store,
    segmentCodec: codec,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
    ...EAGER,
    ...options,
  });
}

/** A multi-node owner of `epoch` (epoch WAL in the object store). Opening one with a higher epoch is a takeover. */
export function owner(w: Workspace, epoch: number, options: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {}) {
  return new WorkspaceSequencer({
    workspaceId: w.ws,
    schema,
    objectStore: w.store,
    segmentCodec: codec,
    walStore: new ObjectEpochWalStore(w.store, w.prefix, { retryBaseDelayMs: 1 }),
    ownerEpoch: epoch,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
    autoCompaction: false,
    ...EAGER,
    ...options,
  });
}

export function compactorOn(w: Workspace, store: ObjectStoreLike = w.store, options: Partial<WorkspaceCompactorOptions> = {}) {
  return new WorkspaceCompactor({ store, prefix: w.prefix, schema, codec, ...EAGER, ...options });
}

/** `count` consolidations of one new row each, plus an update of the first row from the second on. */
export async function flushRounds(seq: WorkspaceSequencer, tag: string, count: number): Promise<void> {
  for (let i = 0; i < count; i++) {
    await seq.commitBatch(
      entry(uniqueTag(tag), [put(rid(`${tag}-${i}`), `rust range ${i}`), ...(i > 0 ? [put(rid(`${tag}-0`), `merge index ${i}`)] : [])], GROUPS),
    );
    await seq.flushL0ToR2();
  }
}

export async function manifestOf(w: Workspace) {
  return (await new ObjectManifestStore(w.store, w.prefix).load())!.manifest;
}

/** Live rows a client of every group bootstraps, as `[id, title]`. */
export async function liveTitles(store: MemoryObjectStore, ws: string): Promise<Array<[string, unknown]>> {
  const boot = await new EdgeSegmentReader(store, codec).readBootstrap(ws, GROUPS);
  return sortRows(boot.rows as Array<{ key: RowKey; row: RowState }>)
    .filter((r) => !isRowDeleted(r.row))
    .map((r) => [r.key.id, r.row.fields.title?.kind === "scalar" ? r.row.fields.title.value : null]);
}

/** `segments/`, `index/` and `manifests/` objects the manifest does not name. */
export async function unreferenced(w: Workspace): Promise<string[]> {
  const named = await manifestObjectKeys(w.store, w.prefix, await manifestOf(w));
  return w.store
    .keys()
    .filter((k) => [`${w.prefix}/segments/`, `${w.prefix}/index/`, `${w.prefix}/manifests/`].some((p) => k.startsWith(p)))
    .filter((k) => !named.has(k) && !k.endsWith(".sbwal"))
    .sort();
}

/** A view of the store on which `beforeSwap` (when set) runs ahead of every `manifest.json` PUT. */
export function hookedStore(w: Workspace) {
  const hook: { beforeSwap: (() => Promise<void>) | null } = { beforeSwap: null };
  const store = new FaultInjectingObjectStore(w.store, {
    delayMs: (op, key) => (hook.beforeSwap && op === "put" && key === w.manifestKey ? 1 : 0),
    sleep: async () => {
      await hook.beforeSwap?.();
    },
  });
  return { store, hook };
}

/** Hold the next `manifest.json` PUT on a hooked store until `release()`. */
export function pauseAtSwap(hooked: ReturnType<typeof hookedStore>) {
  let release!: () => void;
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  let arrive!: () => void;
  const reached = new Promise<void>((resolve) => {
    arrive = resolve;
  });
  hooked.hook.beforeSwap = async () => {
    hooked.hook.beforeSwap = null;
    arrive();
    await held;
  };
  return { reached, release };
}
