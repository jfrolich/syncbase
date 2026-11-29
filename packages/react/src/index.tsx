import {
  type FunctionComponent,
  type ReactNode,
  createContext,
  useCallback,
  useContext,
  useRef,
  useSyncExternalStore,
} from "react";
import {
  type AwarenessFrame,
  type CrdtFieldController,
  type Model,
  type ModelClass,
  type ReactiveCollection,
  type SyncedStore,
} from "@syncbase/client";
import { Reaction } from "@syncbase/reactive";

const SyncbaseContext = createContext<SyncedStore | null>(null);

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

interface ReactiveStoreState {
  reaction: Reaction;
  version: number;
  disposed: boolean;
  listeners: Set<() => void>;
  subscribe: (listener: () => void) => () => void;
  getSnapshot: () => number;
}

function createReactiveHookState(): ReactiveStoreState {
  const state: ReactiveStoreState = {
    reaction: null as unknown as Reaction,
    version: 0,
    disposed: false,
    listeners: new Set(),
    subscribe(listener) {
      if (state.disposed) {
        state.disposed = false;
        state.reaction = new Reaction(onInvalidate);
        state.version++;
      }
      state.listeners.add(listener);
      return () => {
        state.listeners.delete(listener);
        if (state.listeners.size === 0) {
          state.disposed = true;
          state.reaction.dispose();
        }
      };
    },
    getSnapshot() {
      return state.version;
    },
  };

  const onInvalidate = () => {
    state.version++;
    for (const l of state.listeners) {
      l();
    }
  };

  state.reaction = new Reaction(onInvalidate);
  return state;
}

function useReactiveTracker(): ReactiveStoreState {
  const ref = useRef<ReactiveStoreState | null>(null);
  if (!ref.current) {
    ref.current = createReactiveHookState();
  }
  useSyncExternalStore(
    ref.current.subscribe,
    ref.current.getSnapshot,
    ref.current.getSnapshot,
  );
  return ref.current;
}

/**
 * Linear/MobX-style HOC backed by `@syncbase/reactive` + `useSyncExternalStore`.
 *
 * Automatically tracks every model field, relation, CRDT doc, and collection read
 * during render. Reading an unhydrated partial/lazy relation throws its loading
 * Promise cleanly to the nearest React `<Suspense>` boundary.
 */
export function observer<P extends object>(
  Component: FunctionComponent<P>,
): FunctionComponent<P> {
  const Observed: FunctionComponent<P> = (props: P) => {
    const tracker = useReactiveTracker();
    return tracker.reaction.track(() => Component(props)) as ReactNode;
  };
  Observed.displayName = `observer(${Component.displayName || Component.name || "Component"})`;
  return Observed;
}

/**
 * Run any reactive query/selector expression with automatic dependency tracking
 * and first-class React Suspense support.
 */
export function useQuery<T>(selector: (store: SyncedStore) => T): T {
  const store = useSyncbase();
  const tracker = useReactiveTracker();
  return tracker.reaction.track(() => selector(store));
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
  const tracker = useReactiveTracker();
  return tracker.reaction.track(() =>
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
  const tracker = useReactiveTracker();
  return tracker.reaction.track(() => {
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
  const tracker = useReactiveTracker();
  const peers = tracker.reaction.track(() =>
    Array.from(store.awareness(channel).values()),
  );
  const setAwareness = useCallback(
    (payload: Uint8Array) => store.setAwareness(channel, payload),
    [store, channel],
  );
  return { peers, setAwareness };
}

export { SyncbaseDevTools, type SyncbaseDevToolsProps } from "./devtools.tsx";
