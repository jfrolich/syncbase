import * as React from "react";
import {
  type FunctionComponent,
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
} from "@syncbase/client";
import {
  type DependencySource,
  Reaction,
  type UpdatePriority,
  isPromiseLike,
} from "@syncbase/reactive";

const SyncbaseContext = createContext<SyncedStore | null>(null);

const useIsomorphicLayoutEffect =
  typeof window !== "undefined" ? useLayoutEffect : useEffect;

const reactUse = (React as { use?: <T>(usable: PromiseLike<T>) => T }).use;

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

interface ReactiveTracker {
  reaction: Reaction;
  mounted: boolean;
  scheduleUpdate: (priority: UpdatePriority) => void;
}

function createReactiveTracker(
  scheduleUpdate: (priority: UpdatePriority) => void,
): ReactiveTracker {
  const tracker: ReactiveTracker = {
    reaction: null as unknown as Reaction,
    mounted: false,
    scheduleUpdate,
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
 * - Captures read dependencies purely during render (`Reaction.capture`) and commits
 *   subscriptions in `useLayoutEffect` (`Reaction.commitDeps`), so suspended or aborted
 *   concurrent renders never hijack subscriptions from the currently visible tree, and
 *   any mutation between render and commit is caught via version comparison.
 * - Suspends via React 19's `use(promise)` when a read throws a loading Promise.
 */
function useTrackedRender<T>(renderFn: () => T): T {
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

  let captured: { result: T; deps: Map<DependencySource, number> };
  try {
    captured = tracker.reaction.capture(renderFn);
  } catch (err) {
    if (isPromiseLike(err) && reactUse) {
      reactUse(err);
      // Only reached if `err` was already fulfilled (React 19 cached promise): retry once.
      captured = tracker.reaction.capture(renderFn);
    } else {
      throw err;
    }
  }

  // Commit captured dependencies strictly on commit (never during aborted/suspended renders).
  useIsomorphicLayoutEffect(() => {
    tracker.mounted = true;
    if (tracker.reaction.status === "disposed") {
      tracker.reaction = new Reaction((priority) => {
        if (!tracker.mounted) return;
        tracker.scheduleUpdate(priority);
      });
    }
    const changedSinceRender = tracker.reaction.commitDeps(captured.deps);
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
      tracker.reaction.dispose();
    };
  }, [tracker]);

  return captured.result;
}

/**
 * Linear/MobX-style HOC backed by `@syncbase/reactive` + concurrent React 19 hooks.
 *
 * Automatically tracks every model field, relation, CRDT doc, and collection read
 * during render and commits subscriptions on commit. Reading an unhydrated
 * partial/lazy relation suspends cleanly via React 19 `use(promise)`.
 */
export function observer<P extends object>(
  Component: FunctionComponent<P>,
): FunctionComponent<P> {
  const Observed: FunctionComponent<P> = (props: P) => {
    return useTrackedRender(() => Component(props)) as ReactNode;
  };
  Observed.displayName = `observer(${Component.displayName || Component.name || "Component"})`;
  return Observed;
}

/**
 * Run any reactive query/selector expression with automatic dependency tracking
 * and transition-safe React Suspense support.
 */
export function useQuery<T>(selector: (store: SyncedStore) => T): T {
  const store = useSyncbase();
  return useTrackedRender(() => selector(store));
}

/**
 * Subscribe to a single model by primary key.
 * With `suspense: true` (default), suspends while fetching an unhydrated record.
 */
export function useModel<T extends Model>(
  ModelCtor: ModelClass<T>,
  id: string | null | undefined,
  options?: { suspense?: boolean },
): T | undefined {
  const suspense = options?.suspense ?? true;
  return useQuery((store) => {
    if (!id) return undefined;
    return suspense ? store.getSuspense(ModelCtor, id) : store.get(ModelCtor, id);
  });
}

/**
 * Subscribe to a `ReactiveCollection<T>` (e.g. `team.todos` or `store.where(...)`).
 * With `suspense: true` (default), suspends until the partial slice is hydrated.
 */
export function useCollection<T extends Model>(
  collection: ReactiveCollection<T>,
  options?: { suspense?: boolean },
): T[] {
  const suspense = options?.suspense ?? true;
  return useTrackedRender(() =>
    suspense ? collection.items : collection.current,
  );
}

/**
 * Subscribe to a `@crdtField` on a model (e.g. collaborative rich text editor).
 * Re-renders automatically when local or remote CRDT updates arrive.
 */
export function useCrdt<TDoc = unknown>(
  model: Model,
  fieldName: string,
): { doc: TDoc; controller: CrdtFieldController<TDoc>; version: number } {
  return useTrackedRender(() => {
    const controller = model._readCrdtField<TDoc>(fieldName);
    const version = controller.version;
    const doc = controller.doc;
    return { doc, controller, version };
  });
}

/**
 * Subscribe to ephemeral awareness/presence frames on a channel (e.g. `doc:<id>`).
 */
export function useAwareness(channel: string): {
  peers: AwarenessFrame[];
  setAwareness: (payload: Uint8Array) => void;
} {
  const store = useSyncbase();
  const peers = useTrackedRender(() =>
    Array.from(store.awareness(channel).values()),
  );
  const setAwareness = useCallback(
    (payload: Uint8Array) => store.setAwareness(channel, payload),
    [store, channel],
  );
  return { peers, setAwareness };
}

export { SyncbaseDevTools, type SyncbaseDevToolsProps } from "./devtools.tsx";
