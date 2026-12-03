/**
 * Manifest checkpoints: objects that must outlive the manifest that named
 * them (after SlateDB RFC 0004, adapted to one mutable `manifest.json`).
 *
 * A reader loads `manifest.json` once and then reads the segments, index
 * files and levels objects it names over several rounds of range requests.
 * A compaction that deleted its inputs right after its swap made such a read
 * miss an object and start over. Instead, the swap that drops the inputs adds
 * a checkpoint to `manifest.checkpoints` that pins them for
 * `checkpointLifetimeMs` (default 15 minutes):
 *
 * - `manifest.json` holds one small entry per checkpoint (`id`, creation and
 *   expiry time). The pinned keys are in the immutable
 *   `manifests/ckpt-<id>.json`.
 * - Compactions that land within one eighth of the lifetime of each other
 *   share an entry (a new object with both key lists replaces the old one in
 *   the same swap), so the list stays at about ten entries however often
 *   compaction runs. A key stays pinned for the lifetime, at most one eighth
 *   longer. The shared object is rewritten by each of those compactions, so
 *   a step writes as many keys as were replaced in its eighth so far.
 * - An object a checkpoint pins is deleted only after the checkpoint left
 *   `manifest.json` in a CAS swap (`reclaimExpiredCheckpoints`, run by
 *   `sweepOrphans` and at the start of every compaction step). Nothing can
 *   therefore release or outlive a checkpoint whose objects are already gone.
 * - Fencing. Removing an expired checkpoint is a matter of time only, so any
 *   process may do it, except one that is fenced: an owner behind
 *   `manifest.epoch`, or a compactor that claimed an epoch
 *   `manifest.compactorEpoch` no longer names. A compactor's checkpoint
 *   objects carry its epoch in their id (`compactorObjectId`), so the sweeper
 *   leaves the one of a step in flight alone. A step whose swap did not land
 *   deletes its checkpoint object only when the latest manifest does not list
 *   it: a swap the store reported as lost may have been applied.
 * - Expiry compares the writer's wall clock with the collector's, like
 *   `seqCheckpoints`: the lifetime has to exceed the clock skew between them
 *   plus the longest read.
 * - `checkpointLifetimeMs: 0` writes no checkpoint and deletes at once, except
 *   what a snapshot still pins.
 *
 * The same structure gives named, durable checkpoints: `createCheckpoint`
 * pins every object the current manifest names (`kind: "snapshot"`, with the
 * manifest itself stored next to the keys), `readCheckpoint` opens that view,
 * `releaseCheckpoint` removes it.
 */

import type { WorkspaceManifest } from "./bindings.ts";
import {
  DEFAULT_CHECKPOINT_LIFETIME_MS,
  type LevelsManifestCache,
  LevelsManifestMissingError,
  type ManifestCheckpoint,
  type ManifestReadStore,
  type ManifestV2,
  ObjectManifestStore,
  type ResolvedSegments,
  checkpointObjectKey,
  compactorObjectId,
  manifestFlatView,
  manifestObjectKey,
  manifestObjectKeys,
  parseManifestV2,
  resolveAllSegments,
  toManifestV2,
  uniqueObjectId,
} from "./manifest-v2.ts";
import type { ObjectStoreLike } from "./object-store.ts";
import { type IndexLevelsCache, IndexLevelsMissingError } from "./search-index.ts";

/** Caches of the immutable levels objects a manifest names. */
interface ResolveCaches {
  cache?: LevelsManifestCache;
  indexLevelsCache?: IndexLevelsCache;
}

/** Compactions within `lifetime / CHECKPOINT_BUCKETS` of each other share one checkpoint. */
export const CHECKPOINT_BUCKETS = 8;

/** Contents of an immutable `manifests/ckpt-<id>.json`. */
export interface CheckpointObject {
  formatVersion: 1;
  /** Object keys the checkpoint pins. */
  keys: string[];
  /** Snapshots: the root manifest as it was, without its own checkpoints. */
  manifest?: ManifestV2;
}

/** Thrown when the object of a checkpoint a manifest lists is gone (the manifest is stale, or the object was lost). */
export class CheckpointMissingError extends Error {
  readonly objectKey: string;
  constructor(objectKey: string) {
    super(`checkpoint object not found: ${objectKey}`);
    this.name = "CheckpointMissingError";
    this.objectKey = objectKey;
  }
}

const CHECKPOINT_HTTP_METADATA = {
  contentType: "application/json",
  cacheControl: "public, max-age=31536000, immutable",
};

/** Parsed checkpoint objects per store instance (immutable, so never stale). */
const checkpointCaches = new WeakMap<object, Map<string, CheckpointObject>>();
const CHECKPOINT_CACHE_ENTRIES = 64;

function checkpointCache(store: object): Map<string, CheckpointObject> {
  let cache = checkpointCaches.get(store);
  if (!cache) {
    cache = new Map();
    checkpointCaches.set(store, cache);
  }
  return cache;
}

function cacheCheckpoint(store: object, key: string, value: CheckpointObject): void {
  const cache = checkpointCache(store);
  cache.delete(key);
  cache.set(key, value);
  while (cache.size > CHECKPOINT_CACHE_ENTRIES) {
    const oldest = cache.keys().next();
    if (oldest.done) break;
    cache.delete(oldest.value);
  }
}

/** Read `manifests/ckpt-<id>.json`. Throws `CheckpointMissingError` when it is gone. */
export async function loadCheckpoint(store: ManifestReadStore, prefix: string, id: string): Promise<CheckpointObject> {
  const key = checkpointObjectKey(prefix, id);
  const hit = checkpointCache(store).get(key);
  if (hit) return hit;
  const obj = await store.get(key);
  if (!obj || obj === "not-modified") throw new CheckpointMissingError(key);
  const parsed = JSON.parse(await obj.text()) as Partial<CheckpointObject>;
  const value: CheckpointObject = {
    formatVersion: 1,
    keys: Array.isArray(parsed.keys) ? parsed.keys.filter((k): k is string => typeof k === "string") : [],
    ...(parsed.manifest ? { manifest: parseManifestV2(parsed.manifest) } : {}),
  };
  cacheCheckpoint(store, key, value);
  return value;
}

async function writeCheckpoint(
  store: ObjectStoreLike,
  prefix: string,
  id: string,
  value: CheckpointObject,
): Promise<string> {
  const key = checkpointObjectKey(prefix, id);
  const res = await store.put(key, JSON.stringify(value), {
    httpMetadata: CHECKPOINT_HTTP_METADATA,
    onlyIf: { absent: true },
  });
  if (res === "conflict") throw new Error(`checkpoint id collision: ${key}`);
  cacheCheckpoint(store, key, value);
  return key;
}

export function isCheckpointExpired(checkpoint: ManifestCheckpoint, nowMs: number): boolean {
  return checkpoint.expiresAtMs !== undefined && checkpoint.expiresAtMs <= nowMs;
}

/** True when `manifest` lists a checkpoint `reclaimExpiredCheckpoints` would remove at `nowMs`. */
export function hasExpiredCheckpoints(
  manifest: Pick<ManifestV2, "checkpoints"> | null | undefined,
  nowMs: number = Date.now(),
): boolean {
  return (manifest?.checkpoints ?? []).some((cp) => isCheckpointExpired(cp, nowMs));
}

/**
 * Every object key `checkpoints` pin (not the checkpoint objects themselves).
 * Throws `CheckpointMissingError` when one of their objects is gone.
 */
export async function checkpointPinnedKeys(
  store: ManifestReadStore,
  prefix: string,
  checkpoints: readonly ManifestCheckpoint[] | undefined,
): Promise<Set<string>> {
  const pinned = new Set<string>();
  const loaded = await Promise.all((checkpoints ?? []).map((cp) => loadCheckpoint(store, prefix, cp.id)));
  for (const cp of loaded) for (const key of cp.keys) pinned.add(key);
  return pinned;
}

function isStaleManifestError(err: unknown): boolean {
  return (
    err instanceof CheckpointMissingError ||
    err instanceof LevelsManifestMissingError ||
    err instanceof IndexLevelsMissingError
  );
}

/** `manifest` with `checkpoints` as its list (no field when empty). */
export function withCheckpoints(manifest: ManifestV2, checkpoints: readonly ManifestCheckpoint[]): ManifestV2 {
  const { checkpoints: _replaced, ...rest } = manifest;
  return checkpoints.length > 0 ? { ...rest, checkpoints: [...checkpoints] } : rest;
}

// -----------------------------------------------------------------------------
// Compactions
// -----------------------------------------------------------------------------

export interface CompactionCheckpointOptions {
  /** How long the replaced objects stay (default 15 minutes). `0`: delete them right after the swap. */
  lifetimeMs?: number;
  /** Clock (default `Date.now()`). */
  nowMs?: number;
  /** The epoch the compactor claimed: it goes into the id of the checkpoint object (`compactorObjectId`). */
  compactorEpoch?: number;
}

/**
 * What a compaction does with the objects its manifest swap replaces. Call
 * `apply` with the checkpoints of the manifest about to be replaced on every
 * swap attempt and put the returned list into the next manifest, then
 * `committed` once the swap landed (also when a later read found it applied
 * after all) or `aborted` with the latest manifest's checkpoints when it was
 * given up.
 */
export class CompactionCheckpoint {
  readonly lifetimeMs: number;
  /** The entry written for the last `apply`, and the entry it takes the place of. */
  private _attempt: { entry: ManifestCheckpoint; replaces: ManifestCheckpoint | null } | null = null;
  /** The other checkpoints of the manifest last passed to `apply`. */
  private _others: ManifestCheckpoint[] = [];

  constructor(
    private readonly _store: ObjectStoreLike,
    private readonly _prefix: string,
    /** Keys the swap leaves without a reference. No later manifest names them again. */
    private readonly _keys: readonly string[],
    private readonly _options: CompactionCheckpointOptions = {},
  ) {
    const lifetime = _options.lifetimeMs ?? DEFAULT_CHECKPOINT_LIFETIME_MS;
    this.lifetimeMs = Number.isFinite(lifetime) && lifetime > 0 ? lifetime : 0;
  }

  /** The checkpoints of the next manifest. Writes the checkpoint object when this attempt needs a new one. */
  async apply(current: readonly ManifestCheckpoint[] | undefined): Promise<ManifestCheckpoint[]> {
    const list = [...(current ?? [])];
    if (this.lifetimeMs === 0 || this._keys.length === 0) {
      this._others = list;
      return list;
    }
    const now = this._options.nowMs ?? Date.now();
    const bucketMs = Math.max(1, Math.floor(this.lifetimeMs / CHECKPOINT_BUCKETS));
    // The newest compaction checkpoint, while its bucket is open.
    let open: ManifestCheckpoint | null = null;
    for (const cp of list) {
      if (cp.kind !== undefined || cp.expiresAtMs === undefined || isCheckpointExpired(cp, now)) continue;
      if (now - cp.createdAtMs >= bucketMs) continue;
      if (!open || cp.createdAtMs > open.createdAtMs) open = cp;
    }
    if (!this._attempt || (this._attempt.replaces?.id ?? null) !== (open?.id ?? null)) {
      await this.aborted(list);
      let keys = [...this._keys];
      let replaces: ManifestCheckpoint | null = null;
      if (open) {
        try {
          const prior = await loadCheckpoint(this._store, this._prefix, open.id);
          keys = [...new Set([...prior.keys, ...keys])];
          replaces = open;
        } catch (err) {
          // Its object is gone: this compaction gets an entry of its own.
          if (!(err instanceof CheckpointMissingError)) throw err;
        }
      }
      const id = compactorObjectId(this._options.compactorEpoch);
      await writeCheckpoint(this._store, this._prefix, id, { formatVersion: 1, keys });
      this._attempt = {
        entry: {
          id,
          createdAtMs: replaces?.createdAtMs ?? now,
          expiresAtMs: Math.max(replaces?.expiresAtMs ?? 0, now + this.lifetimeMs),
        },
        replaces,
      };
    }
    const attempt = this._attempt;
    this._others = list.filter((cp) => cp.id !== attempt.replaces?.id);
    return [...this._others, attempt.entry];
  }

  /**
   * True when `checkpoints` (of a manifest read after a swap attempt that
   * answered "conflict") list the entry of that attempt: only this step's
   * swap writes it, so the swap was applied after all.
   */
  appliedIn(checkpoints: readonly ManifestCheckpoint[] | undefined): boolean {
    const attempt = this._attempt;
    return attempt !== null && (checkpoints ?? []).some((cp) => cp.id === attempt.entry.id);
  }

  /**
   * The swap landed. Returns the keys deleted now (`lifetimeMs` 0) and the
   * ones left for the garbage collector.
   */
  async committed(): Promise<{ deleted: string[]; pinned: string[] }> {
    const attempt = this._attempt;
    this._attempt = null;
    if (attempt) {
      // The entry this one replaced is in no manifest any more; a failed
      // delete leaves its object for the sweeper.
      if (attempt.replaces) {
        const stale = checkpointObjectKey(this._prefix, attempt.replaces.id);
        checkpointCache(this._store).delete(stale);
        await this._store.delete(stale).catch(() => {});
      }
      return { deleted: [], pinned: [...this._keys] };
    }
    if (this._keys.length === 0) return { deleted: [], pinned: [] };
    // A snapshot taken before the swap may pin what it replaced.
    let held: Set<string>;
    try {
      held = await checkpointPinnedKeys(this._store, this._prefix, this._others);
    } catch (err) {
      if (!(err instanceof CheckpointMissingError)) throw err;
      return { deleted: [], pinned: [...this._keys] };
    }
    const deleted = this._keys.filter((k) => !held.has(k));
    if (deleted.length > 0) await this._store.delete(deleted);
    return { deleted, pinned: this._keys.filter((k) => held.has(k)) };
  }

  /**
   * The swap was given up: the checkpoint object written for it goes, unless
   * `latest` (the checkpoints of the manifest the step lost to) lists it. A
   * swap the store reported as lost may have been applied, and the entry is
   * then live: its object must stay.
   */
  async aborted(latest: readonly ManifestCheckpoint[] | undefined): Promise<void> {
    const attempt = this._attempt;
    const live = this.appliedIn(latest);
    this._attempt = null;
    if (!attempt || live) return;
    const key = checkpointObjectKey(this._prefix, attempt.entry.id);
    checkpointCache(this._store).delete(key);
    await this._store.delete(key).catch(() => {});
  }
}

// -----------------------------------------------------------------------------
// Removing checkpoints
// -----------------------------------------------------------------------------

export interface RemoveCheckpointOptions extends ResolveCaches {
  /** How often a swap lost to another writer is repeated on the newer manifest. */
  maxAttempts?: number;
  /** The caller is the owner of this epoch: nothing is removed once `manifest.epoch` is later. */
  ownerEpoch?: number;
  /** The caller is the compactor that claimed this epoch: nothing is removed once `manifest.compactorEpoch` is another. */
  compactorEpoch?: number;
  /**
   * Change nothing: no swap, no delete. `removed` is what would leave the
   * manifest and `wouldDelete` what would be deleted with it.
   */
  dryRun?: boolean;
  /**
   * Which of the objects only the removed checkpoints kept are deleted
   * (default: all). The others stay in the store, referenced by nothing, for
   * `sweepOrphans`. The checkpoint objects themselves are asked about too.
   */
  deletable?: (key: string) => boolean;
}

export interface RemovedCheckpoints {
  /** Entries removed from `manifest.json` (`dryRun`: the entries that would be). */
  removed: ManifestCheckpoint[];
  /** Objects deleted: what only the removed checkpoints kept, and their `manifests/ckpt-*.json`. */
  deleted: string[];
  /** `dryRun`: the objects that would have been deleted. */
  wouldDelete: string[];
}

/**
 * CAS-swap `manifest.json` without the checkpoints `pick` selects, then
 * delete what only they kept. Rebases onto a manifest that changed meanwhile;
 * after `maxAttempts` lost swaps nothing is removed.
 */
async function removeCheckpoints(
  store: ObjectStoreLike,
  prefix: string,
  pick: (checkpoint: ManifestCheckpoint) => boolean,
  options: RemoveCheckpointOptions,
): Promise<RemovedCheckpoints> {
  const manifestStore = new ObjectManifestStore(store, prefix);
  const maxAttempts = Math.max(1, options.maxAttempts ?? 4);
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    const loaded = await manifestStore.load();
    if (!loaded) break;
    // A fenced owner or compactor swaps nothing.
    if (options.ownerEpoch !== undefined && loaded.manifest.epoch > options.ownerEpoch) break;
    if (options.compactorEpoch !== undefined && loaded.manifest.compactorEpoch !== options.compactorEpoch) break;
    const all = loaded.manifest.checkpoints ?? [];
    const removed = all.filter(pick);
    if (removed.length === 0) break;
    const next = withCheckpoints(
      toManifestV2(loaded.manifest),
      all.filter((cp) => !removed.includes(cp)),
    );
    if (!options.dryRun && (await manifestStore.swap(loaded.etag, next)) === "conflict") continue;

    // From here no manifest lists the removed entries, so nothing can extend
    // them. Their keys go unless the manifest or a remaining checkpoint names
    // them. A later manifest names no key this one dropped, and a later
    // checkpoint pins only keys this manifest or its checkpoints name.
    const doomed = removed.map((cp) => checkpointObjectKey(prefix, cp.id));
    let current = next;
    for (let read = 0; read < 3; read++) {
      try {
        const keys = new Set<string>();
        for (const cp of removed) {
          const obj = await loadCheckpoint(store, prefix, cp.id).catch((err: unknown) => {
            // Lost, or deleted by an earlier removal that crashed here: nothing left to delete for it.
            if (err instanceof CheckpointMissingError) return null;
            throw err;
          });
          for (const key of obj?.keys ?? []) keys.add(key);
        }
        if (keys.size > 0) {
          const held = await checkpointPinnedKeys(store, prefix, current.checkpoints);
          for (const key of await manifestObjectKeys(store, prefix, current, options)) held.add(key);
          for (const key of keys) if (!held.has(key)) doomed.push(key);
        }
        break;
      } catch (err) {
        // Another swap replaced an object `current` names: read the newer manifest.
        if (!isStaleManifestError(err)) throw err;
        const latest = await manifestStore.load();
        // Still unreadable: the sweeper deletes what is unreferenced later.
        if (!latest || read === 2) break;
        current = latest.manifest;
      }
    }
    const deletable = options.deletable ? doomed.filter(options.deletable) : doomed;
    if (options.dryRun) return { removed, deleted: [], wouldDelete: deletable };
    for (const cp of removed) checkpointCache(store).delete(checkpointObjectKey(prefix, cp.id));
    if (deletable.length > 0) await store.delete(deletable);
    return { removed, deleted: deletable, wouldDelete: [] };
  }
  return { removed: [], deleted: [], wouldDelete: [] };
}

/**
 * Remove the checkpoints that expired by `nowMs` from `manifest.json` and
 * delete the objects only they kept. Safe from any process: the removal is
 * one CAS swap that changes nothing but `checkpoints` (`epoch`,
 * `compactorEpoch` and the rest are carried over), and nothing is deleted
 * when it is lost. With `ownerEpoch` or `compactorEpoch` a fenced caller
 * removes nothing. `dryRun` only reports.
 */
export function reclaimExpiredCheckpoints(
  store: ObjectStoreLike,
  prefix: string,
  options: RemoveCheckpointOptions & { nowMs?: number } = {},
): Promise<RemovedCheckpoints> {
  const now = options.nowMs ?? Date.now();
  return removeCheckpoints(store, prefix, (cp) => isCheckpointExpired(cp, now), options);
}

// -----------------------------------------------------------------------------
// Snapshots
// -----------------------------------------------------------------------------

export interface CreateCheckpointOptions extends ResolveCaches {
  /** A name to find it by (`readCheckpoint`, `releaseCheckpoint`). */
  name?: string;
  /** Expire after this long. Unset: the checkpoint stays until released. */
  lifetimeMs?: number;
  nowMs?: number;
  /** How often a swap lost to another writer is repeated on the newer manifest (default 8). */
  maxAttempts?: number;
}

/**
 * Pin the current manifest: every object it names stays in the store, and
 * `readCheckpoint` keeps answering with this view, until the checkpoint is
 * released or expires. The view is the consolidated state (`flushedSeq`):
 * consolidate first to include what is still in the WAL. Returns `null` when
 * the workspace has no manifest yet.
 */
export async function createCheckpoint(
  store: ObjectStoreLike,
  prefix: string,
  options: CreateCheckpointOptions = {},
): Promise<{ checkpoint: ManifestCheckpoint; manifest: ManifestV2 } | null> {
  const manifestStore = new ObjectManifestStore(store, prefix);
  const maxAttempts = Math.max(1, options.maxAttempts ?? 8);
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    const loaded = await manifestStore.load();
    if (!loaded) return null;
    const now = options.nowMs ?? Date.now();
    const root = toManifestV2(loaded.manifest);
    const snapshot = withCheckpoints(root, []);
    let keys: string[];
    try {
      keys = [...(await manifestObjectKeys(store, prefix, snapshot, options))];
    } catch (err) {
      // A compaction replaced a levels object between the two reads.
      if (!isStaleManifestError(err)) throw err;
      continue;
    }
    const checkpoint: ManifestCheckpoint = {
      id: uniqueObjectId(now),
      createdAtMs: now,
      ...(options.lifetimeMs !== undefined ? { expiresAtMs: now + Math.max(0, options.lifetimeMs) } : {}),
      kind: "snapshot",
      ...(options.name ? { name: options.name } : {}),
    };
    const key = await writeCheckpoint(store, prefix, checkpoint.id, { formatVersion: 1, keys, manifest: snapshot });
    const next = withCheckpoints(root, [...(root.checkpoints ?? []), checkpoint]);
    if ((await manifestStore.swap(loaded.etag, next)) !== "conflict") return { checkpoint, manifest: snapshot };
    // The manifest moved on, and what it dropped may already be gone: pin the newer one instead.
    checkpointCache(store).delete(key);
    await store.delete(key).catch(() => {});
  }
  throw new Error(`createCheckpoint: ${prefix}/manifest.json kept changing`);
}

/**
 * The manifest a snapshot checkpoint pinned, by id or name (the newest of
 * that name), with its segments resolved. `null` when `manifest.json` lists
 * no such checkpoint that is still valid.
 */
export async function readCheckpoint(
  store: ManifestReadStore,
  prefix: string,
  idOrName: string,
  options: { cache?: LevelsManifestCache; nowMs?: number } = {},
): Promise<{
  checkpoint: ManifestCheckpoint;
  manifest: ManifestV2;
  segments: ResolvedSegments;
  view: WorkspaceManifest;
} | null> {
  const obj = await store.get(manifestObjectKey(prefix));
  if (!obj || obj === "not-modified") return null;
  const now = options.nowMs ?? Date.now();
  const listed = (parseManifestV2(await obj.text()).checkpoints ?? []).filter(
    (cp) => cp.kind === "snapshot" && (cp.id === idOrName || cp.name === idOrName) && !isCheckpointExpired(cp, now),
  );
  const checkpoint = listed.sort((a, b) => b.createdAtMs - a.createdAtMs)[0];
  if (!checkpoint) return null;
  const manifest = (await loadCheckpoint(store, prefix, checkpoint.id)).manifest;
  if (!manifest) return null;
  const segments = await resolveAllSegments(store, prefix, manifest, options.cache ? { cache: options.cache } : {});
  return { checkpoint, manifest, segments, view: manifestFlatView(manifest, segments.all) };
}

/**
 * Remove the checkpoints with this id or name from `manifest.json` and
 * delete the objects only they kept. Releasing one that is not listed
 * removes nothing.
 */
export function releaseCheckpoint(
  store: ObjectStoreLike,
  prefix: string,
  idOrName: string,
  options: ResolveCaches & { maxAttempts?: number } = {},
): Promise<RemovedCheckpoints> {
  return removeCheckpoints(store, prefix, (cp) => cp.id === idOrName || cp.name === idOrName, {
    maxAttempts: 8,
    ...options,
  });
}
