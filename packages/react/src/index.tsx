import {
  type ReactNode,
  createContext,
  startTransition,
  useCallback,
  useContext,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
} from "react";
import {
  type AwarenessFrame,
  type CrdtFieldController,
  type Model,
  type ModelClass,
  type ReactiveCollection,
  type SyncedStore,
  type SyncbaseYjsAwareness,
  createYjsAwareness,
  getModelMeta,
  unwrapModel,
} from "@syncbase/client";
import {
  Reaction,
  type UpdatePriority,
  isPromiseLike,
} from "@syncbase/reactive";
import {
  type ReactiveTracker,
  type RenderSession,
  readItemsBriefly,
  replaySuspensions,
  suspendWithPromise,
  unwrapCollection,
  wrapModelForSession,
  wrapResultForSession,
} from "./snapshot.ts";

export { COLLECTION_SUSPEND_MS } from "./snapshot.ts";

const SyncbaseContext = createContext<SyncedStore | null>(null);

const useIsomorphicLayoutEffect =
  typeof window !== "undefined" ? useLayoutEffect : useEffect;

export interface SyncbaseProviderProps {
  store: SyncedStore;
  children: ReactNode;
}

export function SyncbaseProvider({ store, children }: SyncbaseProviderProps) {
  return (
    <SyncbaseContext.Provider value={store}>{children}</SyncbaseContext.Provider>
  );
}

export function useSyncbase(): SyncedStore {
  const store = useContext(SyncbaseContext);
  if (!store) {
    throw new Error("useSyncbase() must be called inside a <SyncbaseProvider>");
  }
  return store;
}

export function useScope(modelOrKind: ModelClass | string, id: string) {
  const store = useSyncbase();
  const model = typeof modelOrKind === "string" ? undefined : getModelMeta(modelOrKind).name;
  const kind = typeof modelOrKind === "string" ? modelOrKind : store.schema.models[model!]?.scope?.kind ??
    Object.values(store.schema.models).find(m => m.scope?.parent === model)?.scope?.kind;
  if (!kind) throw new Error(`No scope for ${model}`);
  const key = `${kind}:${id}`;
  useEffect(() => store.attachScope(key), [store, key]);
  return useTrackedRender(() => store.scopeStatus(key), false);
}

function createReactiveTracker(
  scheduleUpdate: (priority: UpdatePriority) => void,
): ReactiveTracker {
  const tracker: ReactiveTracker = {
    reaction: null as unknown as Reaction,
    mounted: false,
    scheduleUpdate,
    committedProxyCache: new Map(),
    activeSession: null,
    inRenderTurn: false,
    suspendedOn: [],
  };
  tracker.reaction = new Reaction((priority) => {
    if (!tracker.mounted) return;
    tracker.scheduleUpdate(priority);
  });
  return tracker;
}

/**
 * Concurrent- and Suspense-safe reactive tracking hook for React 19:
 *
 * - Replaces `useSyncExternalStore` with `useState` + `startTransition` so remote
 *   sync invalidations (`priority === "transition"`) cooperate with React transitions
 *   instead of forcing `SyncLane` renders and flashing `<Suspense fallback>`.
 * - Local optimistic edits (`priority === "urgent"`) still schedule immediately for
 *   0 ms UI feedback.
 * - Captures dependencies read both inside `renderFn` AND later during the calling
 *   component's JSX (and hookless children) via read-only tracking snapshot proxies,
 *   then commits subscriptions atomically in `useLayoutEffect`.
 * - Suspends via React 19's `use(promise)` when a read throws a loading Promise.
 */
function useTrackedRender<T>(
  renderFn: (tracker: ReactiveTracker, session: RenderSession) => T,
  wrapResult = true,
): T {
  const [, setTick] = useState(0);
  const trackerRef = useRef<ReactiveTracker | null>(null);
  if (!trackerRef.current) {
    trackerRef.current = createReactiveTracker((priority) => {
      if (priority === "transition") {
        startTransition(() => {
          setTick((t) => t + 1);
        });
      } else {
        setTick((t) => t + 1);
      }
    });
  }
  const tracker = trackerRef.current;
  // Promises an earlier pass of this render attempt suspended on keep their `use` positions.
  replaySuspensions(tracker);

  const session: RenderSession = {
    deps: new Map(),
    nextProxyCache: new Map(),
  };
  tracker.activeSession = session;
  tracker.inRenderTurn = true;
  // Clear `inRenderTurn` after the current synchronous render turn so suspended
  // transitions never falsely block event handlers on the still-visible UI.
  queueMicrotask(() => {
    if (tracker.activeSession === session) {
      tracker.inRenderTurn = false;
    }
  });

  const runCapture = (): { result: T; deps: Map<any, number> } => {
    const captured = tracker.reaction.capture(() => renderFn(tracker, session));
    for (const [dep, ver] of captured.deps) {
      if (!session.deps.has(dep)) {
        session.deps.set(dep, ver);
      }
    }
    const finalResult = wrapResult
      ? wrapResultForSession(tracker, session, captured.result)
      : captured.result;
    return { result: finalResult, deps: session.deps };
  };

  let captured: { result: T; deps: Map<any, number> };
  try {
    captured = runCapture();
  } catch (err) {
    if (tracker.activeSession === session) {
      tracker.activeSession = null;
      tracker.inRenderTurn = false;
    }
    if (isPromiseLike(err)) {
      // A first mount keeps no state between attempts (the tracker is new each time), so there
      // is nothing to replay: `use` would leave React expecting a call the next attempt does
      // not make. It throws the promise.
      if (!tracker.mounted && (err as { status?: string }).status !== "fulfilled") throw err;
      // Uses React 19 `use(promise)` when available; if already fulfilled, retries once.
      suspendWithPromise(tracker, err);
      tracker.activeSession = session;
      tracker.inRenderTurn = true;
      captured = runCapture();
    } else {
      throw err;
    }
  }

  // Commit captured dependencies and staged proxy cache strictly on commit
  // (never during aborted/suspended concurrent renders).
  useIsomorphicLayoutEffect(() => {
    tracker.mounted = true;
    // Committed: the next render is a new attempt, with new `use` positions.
    tracker.suspendedOn = [];
    if (tracker.activeSession === session) {
      tracker.activeSession = null;
      tracker.inRenderTurn = false;
    }
    tracker.committedProxyCache = session.nextProxyCache;
    if (tracker.reaction.status === "disposed") {
      tracker.reaction = new Reaction((priority) => {
        if (!tracker.mounted) return;
        tracker.scheduleUpdate(priority);
      });
    }
    const changedSinceRender = tracker.reaction.commitDeps(session.deps);
    if (changedSinceRender) {
      startTransition(() => {
        setTick((t) => t + 1);
      });
    }
  });

  // Dispose subscriptions cleanly on unmount (and StrictMode simulated unmount).
  useIsomorphicLayoutEffect(() => {
    return () => {
      tracker.mounted = false;
      tracker.activeSession = null;
      tracker.inRenderTurn = false;
      tracker.reaction.dispose();
    };
  }, [tracker]);

  return captured.result;
}

/**
 * Subscribe to any `@syncbase/reactive` expression (signals, computeds, or model reads)
 * without requiring an `observer()` HOC wrapper. Cooperates with React 19 transitions
 * and `<Suspense>`.
 */
export function useReactive<T>(compute: () => T): T {
  return useTrackedRender(() => compute(), true);
}

/**
 * Run any reactive query/selector expression with automatic dependency tracking,
 * read-only snapshot proxies for returned models/collections, and transition-safe
 * React 19 Suspense support.
 */
export function useQuery<T>(selector: (store: SyncedStore) => T): T {
  const store = useSyncbase();
  return useTrackedRender(() => selector(store), true);
}

/**
 * Subscribe to a single model by primary key (with `suspense: true` by default)
 * OR isolate a child component's subscriptions to an existing model instance.
 *
 * Returns a tracking snapshot Proxy: reading fields, `@belongsTo`, `@hasMany`,
 * or `@crdtField` properties in JSX automatically subscribes this component
 * without needing `observer()`. Direct mutations throw during render (keeping
 * render pure) and forward cleanly to the live model inside event handlers/effects.
 */
export function useModel<T extends Model>(
  ModelCtor: ModelClass<T>,
  id: string | null | undefined,
  options?: { suspense?: boolean },
): T | undefined;
export function useModel<T extends Model>(instance: T): T;
export function useModel<T extends Model>(
  instance: T | null | undefined,
): T | undefined;
export function useModel<T extends Model>(
  modelOrCtor: ModelClass<T> | T | null | undefined,
  id?: string | null | undefined,
  options?: { suspense?: boolean },
): T | undefined {
  const store = useContext(SyncbaseContext);
  const isCtor = typeof modelOrCtor === "function";

  return useTrackedRender((tracker, session) => {
    if (!modelOrCtor) return undefined;

    if (!isCtor) {
      // Overload 2: `useModel(instance)` — re-render isolation for a child component.
      const live = unwrapModel(modelOrCtor);
      // Subscribe to lifecycle (deletion) on this row.
      live._lifecycleSignal.get();
      return wrapModelForSession(tracker, session, live);
    }

    // Overload 1: `useModel(ModelCtor, id, options?)`
    if (!store) {
      throw new Error("useModel(ModelClass, id) must be called inside a <SyncbaseProvider>");
    }
    if (!id) return undefined;

    const ModelCtor = modelOrCtor as ModelClass<T>;
    const suspense = options?.suspense ?? true;
    const live = store._peekModel(ModelCtor, id);
    if (live) {
      // O(1) per-row subscription: watch this row's lifecycle + only the fields read in JSX,
      // rather than re-rendering on every unrelated row mutation in the same model table!
      live._lifecycleSignal.get();
      return wrapModelForSession(tracker, session, live);
    }

    // Row is not yet present locally: trigger Suspense hydration or watch model version.
    if (suspense) {
      const fetched = store.getSuspense(ModelCtor, id);
      return fetched ? wrapModelForSession(tracker, session, fetched) : undefined;
    }
    const meta = getModelMeta(ModelCtor);
    store._modelVersionSignal(meta.name)?.get();
    return undefined;
  }, false);
}

/**
 * The rows `useCollection` returns: the collection's loaded page as an array, with what a list
 * needs to page it.
 */
export type CollectionRows<T> = T[] & {
  /** Rows in the whole collection, also those not loaded. */
  readonly count: number;
  /** Whether rows follow the loaded ones. */
  readonly hasMore: boolean;
  /** Load the next page (`rows` more; the collection's page size by default). */
  loadMore(rows?: number): Promise<void>;
};

/**
 * Subscribe to a `ReactiveCollection<T>` (e.g. `team.todos` or `store.where(...)`): its loaded
 * page of rows, with `count`, `hasMore` and `loadMore()` on the returned array.
 * With `suspense: true` (default), a first page that is still loading suspends for up to
 * `COLLECTION_SUSPEND_MS`, then renders the rows in memory (`[]` on a first load) and renders
 * again when the load ends. With `suspense: false` it never suspends.
 *
 * A component that already holds a tracked model (from `useModel`, `useQuery`, or a parent's
 * render) does not need this hook: `run.steps.map(...)` reads the relation the same way.
 *
 * Returns read-only tracking snapshot proxies with per-row `===` structural
 * sharing so `React.memo` child rows skip re-rendering when unchanged.
 */
export function useCollection<T extends Model>(
  collection: ReactiveCollection<T>,
  options?: { suspense?: boolean },
): CollectionRows<T> {
  const suspense = options?.suspense ?? true;
  const liveCollection = unwrapCollection(collection);
  return useTrackedRender((tracker, session) => {
    const items = suspense
      ? readItemsBriefly(liveCollection, (wait) => {
          throw wait;
        })
      : liveCollection.current;
    const hasMore = liveCollection.hasMore;
    // `count` suspends while the first page loads: the rows in memory until then.
    const count = liveCollection.isHydrated ? liveCollection.count : items.length;
    return Object.assign(
      items.map((m) => wrapModelForSession(tracker, session, m)),
      { count, hasMore, loadMore: (rows?: number) => liveCollection.loadMore(rows) },
    );
  }, false);
}

/** A query `useQueryPending` and `usePreload` take (`store.query(...)...`). */
export type PreloadableQuery = Parameters<SyncedStore["preload"]>[0] & {
  toSpec(): unknown;
};

/**
 * How long a query must wait for the host before `useQueryPending` says so (RFC 0004 section
 * 10.4): a round trip of a few milliseconds never flashes an indicator.
 */
export const QUERY_PENDING_DELAY_MS = 150;

/**
 * `true` while `query` waits for the host for longer than `QUERY_PENDING_DELAY_MS`: its first
 * result has not arrived (a view that shows a previous result meanwhile, e.g. through
 * `useDeferredValue`), or this tab's writes to its model have not been processed, so the
 * host's re-run may still change it. Never suspends; the query's result keeps showing.
 * A route change in `startTransition` reports its pending state through `useTransition`.
 */
export function useQueryPending(query: PreloadableQuery | null | undefined, delayMs = QUERY_PENDING_DELAY_MS): boolean {
  const store = useSyncbase();
  const raw = useTrackedRender(() => (query ? store.queryPending(query) : false), false);
  const [shown, setShown] = useState(false);
  useEffect(() => {
    if (!raw) {
      setShown(false);
      return;
    }
    const t = setTimeout(() => setShown(true), delayMs);
    return () => clearTimeout(t);
  }, [raw, delayMs]);
  return raw && shown;
}

/**
 * Preload queries this component will likely show next (fire and forget): the next page of a
 * list, the views a menu links to. Each runs once per query key; the result stays cached for
 * the store's `dehydrateAfterMs`, so a later read is synchronous. In event handlers and route
 * loaders call `store.preload(query)` instead.
 */
export function usePreload(
  select: (store: SyncedStore) => PreloadableQuery | ReadonlyArray<PreloadableQuery | null | undefined | false> | null | undefined | false,
): void {
  const store = useSyncbase();
  const picked = select(store);
  const queries = (Array.isArray(picked) ? picked : [picked]).filter((q): q is PreloadableQuery => Boolean(q));
  const key = queries.map((q) => JSON.stringify(q.toSpec())).join("\n");
  const latest = useRef(queries);
  latest.current = queries;
  useEffect(() => {
    for (const q of latest.current) void store.preload(q).catch(() => {});
  }, [store, key]);
}

/**
 * Subscribe to a `@crdtField` on a model (e.g. collaborative rich text editor).
 * Re-renders automatically when local or remote CRDT updates arrive.
 */
export function useCrdt<TDoc = unknown>(
  model: Model,
  fieldName: string,
): { doc: TDoc; controller: CrdtFieldController<TDoc>; version: number } {
  const live = unwrapModel(model);
  return useTrackedRender(() => {
    const controller = live._readCrdtField<TDoc>(fieldName);
    const version = controller.version;
    const doc = controller.doc;
    return { doc, controller, version };
  }, false);
}

/**
 * Ephemeral presence on a channel (e.g. `doc:<id>`): `peers` are the clients that currently
 * have state on it, this one included. `setAwareness(null)` leaves the channel, and so does
 * unmounting the component that set a state.
 */
export function useAwareness(channel: string): {
  peers: AwarenessFrame[];
  setAwareness: (payload: Uint8Array | null) => void;
} {
  const store = useSyncbase();
  const peers = useTrackedRender(
    () => Array.from(store.awareness(channel).values()),
    false,
  );
  const published = useRef(false);
  const setAwareness = useCallback(
    (payload: Uint8Array | null) => {
      published.current = payload !== null && payload.byteLength > 0;
      store.setAwareness(channel, payload);
    },
    [store, channel],
  );
  useEffect(
    () => () => {
      if (published.current) store.setAwareness(channel, null);
      published.current = false;
    },
    [store, channel],
  );
  return { peers, setAwareness };
}

/**
 * A Yjs `Awareness` for a `@crdtField(yjsCodec)` document, carried by a syncbase awareness
 * channel: pass it to an editor binding that draws remote cursors, e.g.
 * `CollaborationCaret.configure({ provider: { awareness }, user })`.
 *
 * `null` on the first render; the client leaves the channel when the component unmounts.
 */
export function useYjsAwareness(
  channel: string,
  doc: { readonly clientID: number },
): SyncbaseYjsAwareness | null {
  const store = useSyncbase();
  const [awareness, setAwareness] = useState<SyncbaseYjsAwareness | null>(null);
  useIsomorphicLayoutEffect(() => {
    const created = createYjsAwareness(store, channel, doc);
    setAwareness(created);
    return () => created.destroy();
  }, [store, channel, doc]);
  // Never hand out the previous channel's awareness after `channel` or `doc` changed.
  return awareness?.doc === doc && awareness.channel === channel ? awareness : null;
}

export { SyncbaseDevTools, type SyncbaseDevToolsProps } from "./devtools.tsx";
