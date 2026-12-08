import * as React from "react";
import {
  Model,
  ReactiveCollection,
  unwrapModel,
} from "@syncbase/client";
import {
  type DependencySource,
  type Reaction,
  type UpdatePriority,
  isPromiseLike,
} from "@syncbase/reactive";

const reactUse = (React as { use?: <T>(usable: PromiseLike<T>) => T }).use;

/**
 * Suspend the active React render with a loading Promise using React 19's
 * `use(promise)` when available (falling back to throwing the Promise).
 * Only returns if React 19 already resolved the cached Promise synchronously.
 *
 * React keys the thenables a component passes to `use` by call order, and warns
 * ("suspended by an uncached promise") when a replay passes a different one at the
 * same position. A component that waits for two reads in turn (a point read, then a
 * relation of the row it read) suspends on the first, and on the replay, with the
 * first answered, on the second: without care the second lands at the first one's
 * position. So the tracker keeps the promises this render attempt suspended on, and
 * `replaySuspensions` passes them to `use` again, in order, before anything else
 * (they are settled, so `use` returns at once), and a new promise takes the next position.
 */
export function suspendWithPromise(tracker: ReactiveTracker | null, promise: PromiseLike<unknown>): void {
  if (reactUse) {
    if (tracker && !tracker.suspendedOn.includes(promise)) {
      // Bounded: a long-lived component whose attempts never commit drops the oldest.
      if (tracker.suspendedOn.length >= 32) tracker.suspendedOn.shift();
      tracker.suspendedOn.push(promise);
    }
    reactUse(promise);
    return;
  }
  throw promise;
}

/**
 * At the start of a render: the promises an earlier pass suspended on and that are settled, to
 * `use` in the same order (see `suspendWithPromise`). Only settled ones (React marks a thenable it
 * tracks with `status`), so `use` returns at once: a pending one belongs to another render
 * attempt (a transition still waiting while an urgent update renders the committed screen),
 * which must not suspend on it.
 */
export function replaySuspensions(tracker: ReactiveTracker): void {
  if (!reactUse || tracker.suspendedOn.length === 0) return;
  for (const p of tracker.suspendedOn) {
    if ((p as { status?: string }).status === "fulfilled") reactUse(p);
  }
}

export interface RenderSession {
  /** Dependencies captured during this render (hook body + JSX snapshot proxy reads). */
  readonly deps: Map<DependencySource, number>;
  /** Proxy cache staged for this render; promoted to `tracker.committedProxyCache` on commit. */
  readonly nextProxyCache: Map<Model, ModelProxyEntry>;
}

export interface ReactiveTracker {
  reaction: Reaction;
  mounted: boolean;
  scheduleUpdate: (priority: UpdatePriority) => void;
  /** Proxy cache from the last committed render (never mutated by aborted renders). */
  committedProxyCache: Map<Model, ModelProxyEntry>;
  /** Currently rendering session (cleared on commit or error inside hook). */
  activeSession: RenderSession | null;
  /**
   * True synchronously during the active render turn (cleared on commit, throw,
   * unmount, and microtask boundary so suspended transitions never false-positive
   * on user event handlers). Blocks direct mutations during render.
   */
  inRenderTurn: boolean;
  /** Promises this component suspended on since its last commit, in order (`suspendWithPromise`). */
  suspendedOn: PromiseLike<unknown>[];
}

interface ModelProxyEntry {
  readonly live: Model;
  readonly proxy: Model;
  readonly lifecycleVersion: number;
  /** All reactive signals read through this proxy and its nested relation proxies. */
  readonly deps: Map<DependencySource, number>;
  /** Frozen scalar field snapshots captured on first read (tear-free during render). */
  readonly snapshotValues: Map<string, unknown>;
  /** Cached nested `@belongsTo` child proxies scoped to this entry. */
  readonly childProxies: Map<string, { target: Model; proxy: Model }>;
  /** Cached nested `@hasMany` collection proxies scoped to this entry. */
  readonly collectionProxies: Map<string, ReactiveCollection<any>>;
  /** Cached bound methods so method references stay stable on the proxy. */
  readonly boundMethods: Map<PropertyKey, Function>;
}

const LIVE_COLLECTION_KEY = Symbol.for("syncbase.liveCollection");

/** Unwrap a tracking collection proxy back to its underlying `ReactiveCollection`. */
export function unwrapCollection<T extends Model>(
  collection: ReactiveCollection<T>,
): ReactiveCollection<T> {
  const live = (
    collection as unknown as Record<symbol, ReactiveCollection<T> | undefined>
  )[LIVE_COLLECTION_KEY];
  return live ?? collection;
}

/**
 * How long a render suspends on a collection that is still loading. After that it renders the
 * rows in memory (none on a first load) and renders again when the load ends, so a slow slice
 * never holds a screen or a `<Suspense>` fallback, and a fast one never paints an empty list.
 */
export const COLLECTION_SUSPEND_MS = 150;

type Wait = Promise<void> & { status?: string; reason?: unknown };

/** One wait per load, so every render (and replay) of it passes `use` the same thenable. */
const waits = new WeakMap<PromiseLike<unknown>, Wait>();

/**
 * A promise that settles when `load` does or after `COLLECTION_SUSPEND_MS`, whichever is first.
 * It carries React's `status` fields, so a render that sees it fulfilled reads on without
 * suspending.
 */
function waitBriefly(load: PromiseLike<unknown>): Wait {
  const known = waits.get(load);
  if (known) return known;
  const wait: Wait = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(resolve, COLLECTION_SUSPEND_MS);
    load.then(
      () => {
        clearTimeout(timer);
        resolve();
      },
      (err) => {
        clearTimeout(timer);
        reject(err);
      },
    );
  });
  wait.status = "pending";
  wait.then(
    () => {
      wait.status = "fulfilled";
    },
    (err) => {
      wait.status = "rejected";
      wait.reason = err;
    },
  );
  waits.set(load, wait);
  return wait;
}

/**
 * The rows of `live` for a render: when the slice is still loading, `suspend` on a short wait
 * (`waitBriefly`); once that wait is over, the rows in memory, also when the load is not.
 */
export function readItemsBriefly<T extends Model>(
  live: ReactiveCollection<T>,
  suspend: (wait: PromiseLike<void>) => void,
): T[] {
  try {
    return live.items;
  } catch (err) {
    if (!isPromiseLike(err)) throw err;
    const wait = waitBriefly(err);
    if (wait.status !== "fulfilled") suspend(wait);
    return live.current;
  }
}

function recordDep(
  source: DependencySource,
  version: number,
  ownerEntry: ModelProxyEntry | null,
  session: RenderSession | null,
): void {
  if (ownerEntry && !ownerEntry.deps.has(source)) {
    ownerEntry.deps.set(source, version);
  }
  if (session && !session.deps.has(source)) {
    session.deps.set(source, version);
  }
}

function isEntryValid(entry: ModelProxyEntry): boolean {
  if (entry.live._lifecycleSignal.version !== entry.lifecycleVersion) {
    return false;
  }
  for (const [dep, ver] of entry.deps) {
    if (dep.version !== ver) {
      return false;
    }
  }
  return true;
}

function findPropertyDescriptor(
  obj: object,
  prop: PropertyKey,
): PropertyDescriptor | undefined {
  let cur: object | null = obj;
  while (cur && cur !== Object.prototype) {
    const desc = Object.getOwnPropertyDescriptor(cur, prop);
    if (desc) return desc;
    cur = Object.getPrototypeOf(cur);
  }
  return undefined;
}

/**
 * Execute `fn` while capturing every `DependencySource` read into `ownerEntry.deps`
 * and `session.deps`, without mutating the tracker Reaction's live subscriptions.
 */
function captureReadsInto<T>(
  tracker: ReactiveTracker,
  ownerEntry: ModelProxyEntry | null,
  session: RenderSession | null,
  fn: () => T,
): T {
  const { result, deps } = tracker.reaction.capture(fn);
  for (const [source, ver] of deps) {
    recordDep(source, ver, ownerEntry, session);
  }
  return result;
}

function createModelProxyEntry(
  tracker: ReactiveTracker,
  live: Model,
  rootOwnerEntry: ModelProxyEntry | null,
): ModelProxyEntry {
  const entry: ModelProxyEntry = {
    live,
    proxy: null as unknown as Model,
    lifecycleVersion: live._lifecycleSignal.version,
    deps: new Map(),
    snapshotValues: new Map(),
    childProxies: new Map(),
    collectionProxies: new Map(),
    boundMethods: new Map(),
  };

  // Nested relation proxies record deps into the ROOT entry in `proxyCache` so
  // mutating `issue.assignee.name` invalidates `issue`'s cached proxy reference
  // and triggers `React.memo(IssueRow)` to re-render!
  const depTarget = rootOwnerEntry ?? entry;
  const meta = live.modelMeta;

  const proxy = new Proxy(live, {
    get(_target, prop, receiver) {
      if (prop === "_liveModel") return live;
      if (prop === "id") return live.id;
      if (prop === "modelMeta" || prop === "modelName" || prop === "syncGroups") {
        return Reflect.get(live, prop, live);
      }
      if (prop === "isDirty") {
        return live.isDirty;
      }

      const session = tracker.activeSession;

      if (prop === "lifecycle" || prop === "isNew" || prop === "isDeleted") {
        const sig = live._lifecycleSignal;
        recordDep(sig, sig.version, depTarget, session);
        return Reflect.get(live, prop, live);
      }

      if (typeof prop === "string") {
        // 1. Scalar @field — frozen on first render read for tear-free snapshots;
        // outside render (event handlers / effects), reads live value so post-write reads reflect writes.
        if (meta.fields.has(prop)) {
          if (session) {
            if (entry.snapshotValues.has(prop)) {
              const sig = live._getFieldSignal(prop);
              recordDep(sig, entry.deps.get(sig) ?? sig.version, depTarget, session);
              return entry.snapshotValues.get(prop);
            }
            const sig = live._getFieldSignal(prop);
            const ver = sig.version;
            const val = sig.peek();
            entry.snapshotValues.set(prop, val);
            recordDep(sig, ver, depTarget, session);
            return val;
          }
          return live._getFieldSignal(prop).peek();
        }

        // 2. @belongsTo relation — tracks FK + target row, supports React 19 Suspense.
        if (meta.belongsTo.has(prop)) {
          const rel = meta.belongsTo.get(prop)!;
          const fkSig = live._getFieldSignal(rel.foreignKey);
          const fkVer = fkSig.version;
          const fkVal = fkSig.peek() as string | null | undefined;
          if (session) {
            recordDep(fkSig, fkVer, depTarget, session);
          }
          if (!fkVal) return undefined;

          let related: Model | undefined;
          if (session) {
            try {
              related = captureReadsInto(tracker, depTarget, session, () =>
                live._readBelongsTo(prop),
              );
            } catch (err) {
              if (isPromiseLike(err)) {
                suspendWithPromise(tracker, err);
                related = captureReadsInto(tracker, depTarget, session, () =>
                  live._readBelongsTo(prop),
                );
              } else {
                throw err;
              }
            }
          } else {
            related = live._peekBelongsTo(prop);
          }

          if (!related) return undefined;

          const cached = entry.childProxies.get(prop);
          if (cached && cached.target === related) {
            recordDep(
              related._lifecycleSignal,
              related._lifecycleSignal.version,
              depTarget,
              session,
            );
            return cached.proxy;
          }
          const childEntry = createModelProxyEntry(tracker, related, depTarget);
          recordDep(
            related._lifecycleSignal,
            childEntry.lifecycleVersion,
            depTarget,
            session,
          );
          entry.childProxies.set(prop, { target: related, proxy: childEntry.proxy });
          return childEntry.proxy;
        }

        // 3. @hasMany relation — wraps ReactiveCollection so `.items` / `.length` track & suspend.
        if (meta.hasMany.has(prop)) {
          const cached = entry.collectionProxies.get(prop);
          if (cached) return cached;
          const col = live._readHasMany(prop);
          const wrapped = wrapCollection(tracker, col, depTarget);
          entry.collectionProxies.set(prop, wrapped);
          return wrapped;
        }

        // 4. @crdtField — tracks CRDT version signal and returns controller.
        if (meta.crdtFields.has(prop)) {
          const ctrl = live._readCrdtField(prop);
          if (session) {
            recordDep(
              ctrl._versionSignal,
              ctrl._versionSignal.version,
              depTarget,
              session,
            );
          }
          return ctrl;
        }
      }

      // 5. Custom getters & methods on Model or subclass prototype.
      const desc = findPropertyDescriptor(live, prop);
      if (desc?.get) {
        // Invoke custom getters with `receiver = proxy` so `this.field` inside
        // derived getters tracks automatically!
        return desc.get.call(receiver);
      }

      const value = Reflect.get(live, prop, live);
      if (typeof value === "function") {
        let bound = entry.boundMethods.get(prop);
        if (!bound) {
          const fn: Function = (value as Function).bind(live);
          entry.boundMethods.set(prop, fn);
          bound = fn;
        }
        return bound;
      }
      return value;
    },

    set(_target, prop, value) {
      if (tracker.inRenderTurn) {
        throw new TypeError(
          `Cannot mutate Syncbase model "${live.modelName}" property "${String(prop)}" during render. ` +
            `Mutate models inside event handlers or effects instead.`,
        );
      }
      // Forward to the underlying live model without mutating `entry.snapshotValues`
      // so the rendered snapshot stays immutable and React re-renders with a fresh proxy.
      return Reflect.set(live, prop, value, live);
    },

    deleteProperty(_target, prop) {
      if (tracker.inRenderTurn) {
        throw new TypeError(
          `Cannot delete property "${String(prop)}" on Syncbase model "${live.modelName}" during render.`,
        );
      }
      return Reflect.deleteProperty(live, prop);
    },
  });

  (entry as { proxy: Model }).proxy = proxy;
  return entry;
}

/**
 * Wrap a live `Model` in a read-only tracking Proxy scoped to `tracker` and its
 * active `session`, preserving `===` identity across renders when none of the
 * fields/relations read through this row changed (`React.memo` structural sharing).
 */
export function wrapModelForSession<T extends Model>(
  tracker: ReactiveTracker,
  session: RenderSession,
  model: T,
  ownerEntry: ModelProxyEntry | null = null,
): T {
  const live = unwrapModel(model);

  // Nested models inside an owning entry (e.g. items of `team.issues`) attach
  // their dependencies to the owning entry so parent memoization stays accurate.
  if (ownerEntry) {
    const child = createModelProxyEntry(tracker, live, ownerEntry);
    recordDep(live._lifecycleSignal, child.lifecycleVersion, ownerEntry, session);
    return child.proxy as T;
  }

  // Already staged in this render pass? Reuse it.
  const staged = session.nextProxyCache.get(live);
  if (staged) {
    return staged.proxy as T;
  }

  // Check committed proxy cache for structural sharing (`===` for `React.memo`).
  const committed = tracker.committedProxyCache.get(live);
  if (committed && isEntryValid(committed)) {
    // Carry forward all dependencies previously read through this memo-skipped row!
    recordDep(
      live._lifecycleSignal,
      committed.lifecycleVersion,
      null,
      session,
    );
    for (const [dep, ver] of committed.deps) {
      if (!session.deps.has(dep)) {
        session.deps.set(dep, ver);
      }
    }
    session.nextProxyCache.set(live, committed);
    return committed.proxy as T;
  }

  // Create a fresh snapshot proxy (`!==` previous reference so `React.memo` re-renders).
  const fresh = createModelProxyEntry(tracker, live, null);
  recordDep(live._lifecycleSignal, fresh.lifecycleVersion, null, session);
  session.nextProxyCache.set(live, fresh);
  return fresh.proxy as T;
}

/**
 * Wrap a `ReactiveCollection<T>` so reading `.items`, `.current`, `.length`,
 * `.isHydrated`, or iterating records dependencies into `tracker`'s active
 * session and wraps yielded models in read-only tracking proxies.
 */
export function wrapCollection<T extends Model>(
  tracker: ReactiveTracker,
  collection: ReactiveCollection<T>,
  ownerEntry: ModelProxyEntry | null = null,
): ReactiveCollection<T> {
  const live = unwrapCollection(collection);
  let cachedItemsVer = -1;
  let cachedItemsSession: RenderSession | null = null;
  let cachedItems: T[] | null = null;
  let cachedCurrentVer = -1;
  let cachedCurrentSession: RenderSession | null = null;
  let cachedCurrent: T[] | null = null;

  const wrapList = (list: T[], session: RenderSession | null): T[] => {
    if (!session) {
      return list;
    }
    return list.map((m) => wrapModelForSession(tracker, session, m, ownerEntry));
  };

  const readItems = (): T[] => {
    const session = tracker.activeSession;
    const verSig = live._versionSignal;
    if (session) {
      recordDep(verSig, verSig.version, ownerEntry, session);
    }
    // Outside render (handlers, effects) there is nothing to suspend: `.items` keeps throwing.
    const raw = captureReadsInto(tracker, ownerEntry, session, () =>
      session ? readItemsBriefly(live, (wait) => suspendWithPromise(tracker, wait)) : live.items,
    );
    if (
      session &&
      cachedItems &&
      cachedItemsSession === session &&
      cachedItemsVer === verSig.version
    ) {
      return cachedItems;
    }
    const wrapped = wrapList(raw, session);
    if (session) {
      cachedItemsVer = verSig.version;
      cachedItemsSession = session;
      cachedItems = wrapped;
    }
    return wrapped;
  };

  const readCurrent = (): T[] => {
    const session = tracker.activeSession;
    const verSig = live._versionSignal;
    if (session) {
      recordDep(verSig, verSig.version, ownerEntry, session);
    }
    const raw = captureReadsInto(tracker, ownerEntry, session, () => live.current);
    if (
      session &&
      cachedCurrent &&
      cachedCurrentSession === session &&
      cachedCurrentVer === verSig.version
    ) {
      return cachedCurrent;
    }
    const wrapped = wrapList(raw, session);
    if (session) {
      cachedCurrentVer = verSig.version;
      cachedCurrentSession = session;
      cachedCurrent = wrapped;
    }
    return wrapped;
  };

  return new Proxy(live, {
    get(_target, prop) {
      if (prop === LIVE_COLLECTION_KEY) return live;
      if (prop === "items") return readItems();
      if (prop === "current") return readCurrent();

      const session = tracker.activeSession;
      if (prop === "length") {
        return readItems().length;
      }
      if (prop === "isHydrated") {
        if (session) {
          recordDep(
            live._versionSignal,
            live._versionSignal.version,
            ownerEntry,
            session,
          );
        }
        return live.isHydrated;
      }
      // The collection's array surface reads the tracked, wrapped rows. `sort` is the
      // collection's own (a sorted copy).
      if (prop === "sort") {
        return (fn: (a: T, b: T) => number) => [...readItems()].sort(fn);
      }
      // The rows in the whole collection and whether more follow the loaded ones: tracked
      // (their source is the collection's page), suspending like the rows.
      if (prop === "count" || prop === "hasMore") {
        readItems();
        return captureReadsInto(tracker, ownerEntry, session, () => live[prop]);
      }
      if (prop !== "constructor" && (prop in Array.prototype || arrayIndex(prop) >= 0)) {
        const items = readItems();
        const value = Reflect.get(items, prop);
        return typeof value === "function" ? value.bind(items) : value;
      }

      const value = Reflect.get(live, prop, live);
      return typeof value === "function" ? value.bind(live) : value;
    },
  });
}

function arrayIndex(prop: string | symbol): number {
  if (typeof prop !== "string") return -1;
  const n = prop.length > 0 && prop.length < 11 && prop.charCodeAt(0) >= 48 && prop.charCodeAt(0) <= 57 ? Number(prop) : NaN;
  return Number.isInteger(n) && String(n) === prop ? n : -1;
}

/**
 * An array of a selector's result, its items wrapped when read (RFC 0004 Phase 3b): a
 * render that reads 50 rows of a 2,500-row result wraps and tracks those 50, so a render
 * costs what it shows, not what the result holds. Reads by index, iteration and array
 * methods all go through `get`, so every item a render uses is wrapped and tracked as
 * before. The target is a copy: sorting or filling the array in place never touches the
 * cache's own array.
 */
function lazyArray(
  tracker: ReactiveTracker,
  session: RenderSession,
  value: unknown[],
  seen: WeakSet<object>,
): unknown[] {
  const wrapped = new Map<number, unknown>();
  return new Proxy(value.slice(), {
    get(target, prop, receiver) {
      const i = arrayIndex(prop);
      if (i < 0 || i >= target.length) return Reflect.get(target, prop, receiver);
      const hit = wrapped.get(i);
      if (hit !== undefined) return hit;
      const w = wrapResultForSession(tracker, session, target[i], seen);
      wrapped.set(i, w);
      return w;
    },
    set(target, prop, v, receiver) {
      const i = arrayIndex(prop);
      if (i >= 0) wrapped.delete(i);
      else if (prop === "length") wrapped.clear();
      return Reflect.set(target, prop, v, receiver);
    },
    deleteProperty(target, prop) {
      const i = arrayIndex(prop);
      if (i >= 0) wrapped.delete(i);
      return Reflect.deleteProperty(target, prop);
    },
  });
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  if ("$$typeof" in value) return false; // Never recurse into React elements
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

/**
 * Wrap any `Model` or `ReactiveCollection` values inside a selector result
 * (single model, array of models, or plain object containing models) so JSX
 * reads outside the selector automatically track dependencies & stay tear-free.
 */
export function wrapResultForSession<T>(
  tracker: ReactiveTracker,
  session: RenderSession,
  value: T,
  seen = new WeakSet<object>(),
): T {
  if (value === null || value === undefined || typeof value !== "object") {
    return value;
  }
  if (value instanceof Model) {
    return wrapModelForSession(tracker, session, value) as unknown as T;
  }
  if (value instanceof ReactiveCollection) {
    return wrapCollection(tracker, value) as unknown as T;
  }
  if (seen.has(value)) return value;
  seen.add(value);

  if (Array.isArray(value)) {
    return lazyArray(tracker, session, value, seen) as unknown as T;
  }

  if (isPlainObject(value)) {
    let changed = false;
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value)) {
      const orig = value[key];
      const wrapped = wrapResultForSession(tracker, session, orig, seen);
      if (wrapped !== orig) changed = true;
      out[key] = wrapped;
    }
    return (changed ? out : value) as unknown as T;
  }

  return value;
}
