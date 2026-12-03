import {
  type DependencyObserver,
  type DependencySource,
  type UpdatePriority,
  batch,
  deferringSuspensions,
  enterRenderCapture,
  exitRenderCapture,
  getCurrentTracker,
  notifyObserver,
  popTracker,
  pushTracker,
  untrack,
} from "./tracking.ts";

export interface SignalOptions<T> {
  equals?: (a: T, b: T) => boolean;
  /** Called when observer count transitions 0 -> 1 (drives sync subscriptions / hydration). */
  onWatched?: () => void;
  /** Called when observer count transitions 1 -> 0 (drives LRU dehydration / unsubscribe). */
  onUnwatched?: () => void;
}

/**
 * Fine-grained reactive state cell with watched/unwatched lifecycle hooks.
 */
export class Signal<T> implements DependencySource {
  private _value: T;
  private _version = 0;
  private readonly _equals: (a: T, b: T) => boolean;
  private readonly _observers = new Set<DependencyObserver>();
  private readonly _onWatched?: () => void;
  private readonly _onUnwatched?: () => void;

  constructor(initialValue: T, options?: SignalOptions<T>) {
    this._value = initialValue;
    this._equals = options?.equals ?? Object.is;
    this._onWatched = options?.onWatched;
    this._onUnwatched = options?.onUnwatched;
  }

  get version(): number {
    return this._version;
  }

  get subscriberCount(): number {
    return this._observers.size;
  }

  /** Read value and register a dependency on the active tracker (if any). */
  get(): T {
    const tracker = getCurrentTracker();
    if (tracker) {
      tracker.recordDependency(this);
    }
    return this._value;
  }

  /** Read value without registering a dependency. */
  peek(): T {
    return this._value;
  }

  /** Write a new value and notify observers if changed. */
  set(nextValue: T): boolean {
    if (this._equals(this._value, nextValue)) {
      return false;
    }
    this._value = nextValue;
    this._version++;
    this.notify();
    return true;
  }

  /** Force a version bump and notify observers even if reference is unchanged. */
  bump(): void {
    this._version++;
    this.notify();
  }

  /**
   * Update value & version without notifying observers (used for render-phase
   * internal transitions like `SuspenseResource.preload()` moving `idle -> pending`).
   */
  setSilent(nextValue: T): boolean {
    if (this._equals(this._value, nextValue)) {
      return false;
    }
    this._value = nextValue;
    this._version++;
    return true;
  }

  addObserver(observer: DependencyObserver): void {
    const wasEmpty = this._observers.size === 0;
    this._observers.add(observer);
    if (wasEmpty && this._onWatched) {
      this._onWatched();
    }
  }

  removeObserver(observer: DependencyObserver): void {
    const had = this._observers.delete(observer);
    if (had && this._observers.size === 0 && this._onUnwatched) {
      this._onUnwatched();
    }
  }

  private notify(): void {
    // Wrap in batch() so every transitive Computed is marked stale before any
    // leaf Reaction fires (prevents diamond glitches even outside explicit batch()).
    batch(() => {
      const snapshot = Array.from(this._observers);
      for (const obs of snapshot) {
        notifyObserver(obs);
      }
    });
  }
}

export function signal<T>(initialValue: T, options?: SignalOptions<T>): Signal<T> {
  return new Signal(initialValue, options);
}

/**
 * Lifecycle of a `Computed` value:
 *
 * - `empty`: never computed successfully; there is no value yet.
 * - `stale`: holds a value that must be recomputed before it is read
 *   (a dependency changed, or nothing observes it so it is not kept current).
 * - `fresh`: holds a value kept current by upstream subscriptions.
 * - `computing`: `fn` is running; reading it again is a dependency cycle.
 *
 * ```
 * empty|stale --get/addObserver--> computing --ok, observed--> fresh
 *                                            --ok, unobserved--> stale
 *                                            --throw--> previous state
 * fresh --dependency changed / last observer removed--> stale
 * ```
 */
export type ComputedStatus = "empty" | "stale" | "fresh" | "computing";

/**
 * Lazy, memoized derived signal with glitch-free dirty propagation.
 * Upstream subscriptions stay active while at least one observer watches this computed.
 */
export class Computed<T> implements DependencySource, DependencyObserver {
  readonly isComputed = true;
  private readonly _fn: () => T;
  private readonly _equals: (a: T, b: T) => boolean;
  private readonly _observers = new Set<DependencyObserver>();
  private _deps = new Set<DependencySource>();
  /** Only meaningful when `_status` is `stale` or `fresh`. */
  private _value!: T;
  private _version = 0;
  private _status: ComputedStatus = "empty";
  private _stalePriority: UpdatePriority | null = null;

  constructor(fn: () => T, equals: (a: T, b: T) => boolean = Object.is) {
    this._fn = fn;
    this._equals = equals;
  }

  get version(): number {
    return this._version;
  }

  get status(): ComputedStatus {
    return this._status;
  }

  get(): T {
    if (this._status !== "fresh") {
      this.recompute();
    }
    const tracker = getCurrentTracker();
    if (tracker) {
      tracker.recordDependency(this);
    }
    return this._value;
  }

  peek(): T {
    return untrack(() => this.get());
  }

  addObserver(observer: DependencyObserver): void {
    this._observers.add(observer);
    if (this._status === "empty" || this._status === "stale") {
      // Ensure upstream dependencies are subscribed so changes propagate.
      try {
        this.recompute();
      } catch {
        // If computation suspends (throws a Promise), leave dirty for retry.
      }
    }
  }

  removeObserver(observer: DependencyObserver): void {
    this._observers.delete(observer);
    if (this._observers.size === 0) {
      this.clearDeps();
      if (this._status === "fresh") this._status = "stale";
    }
  }

  recordDependency(source: DependencySource): void {
    this._deps.add(source);
    source.addObserver(this);
  }

  onDependencyChanged(priority: UpdatePriority = "urgent"): void {
    if (this._status === "fresh") {
      this._status = "stale";
      this._stalePriority = priority;
      this._version++;
      const snapshot = Array.from(this._observers);
      for (const obs of snapshot) {
        notifyObserver(obs, priority);
      }
      return;
    }
    // If already stale from a "transition" write within the same batch, upgrade
    // downstream queued notifications to "urgent" when an urgent write arrives.
    if (
      this._status === "stale" &&
      priority === "urgent" &&
      this._stalePriority !== "urgent"
    ) {
      this._stalePriority = "urgent";
      const snapshot = Array.from(this._observers);
      for (const obs of snapshot) {
        notifyObserver(obs, "urgent");
      }
    }
  }

  private recompute(): void {
    const prevStatus = this._status;
    if (prevStatus === "computing") {
      throw new Error("Circular dependency detected in Computed");
    }
    const prevDeps = this._deps;
    const nextDeps = new Set<DependencySource>();
    this._deps = nextDeps;
    this._status = "computing";

    pushTracker(this);
    let nextValue: T;
    let succeeded = false;
    try {
      nextValue = this._fn();
      succeeded = true;
    } finally {
      popTracker();
      if (succeeded) {
        // Detach dependencies no longer read; if unwatched, release all deps.
        for (const dep of prevDeps) {
          if (!nextDeps.has(dep) || this._observers.size === 0) {
            dep.removeObserver(this);
          }
        }
        if (this._observers.size === 0) {
          for (const dep of nextDeps) {
            dep.removeObserver(this);
          }
          nextDeps.clear();
        }
      } else {
        // Restore previous deps on throw (including Suspense Promise throw).
        for (const dep of nextDeps) {
          if (!prevDeps.has(dep)) {
            dep.removeObserver(this);
          }
        }
        this._deps = prevDeps;
        this._status = prevStatus;
      }
    }

    if (prevStatus === "empty" || !this._equals(this._value, nextValue)) {
      if (prevStatus !== "empty") {
        this._version++;
      }
      this._value = nextValue;
    }
    this._status = this._observers.size === 0 ? "stale" : "fresh";
    this._stalePriority = null;
  }

  private clearDeps(): void {
    // Detach before iterating: removing a self-dependency re-enters clearDeps.
    const deps = this._deps;
    this._deps = new Set();
    for (const dep of deps) {
      dep.removeObserver(this);
    }
  }
}

export function computed<T>(fn: () => T, equals?: (a: T, b: T) => boolean): Computed<T> {
  return new Computed(fn, equals);
}

/**
 * One-shot tracking reaction designed for both `autorun()` and React's
 * React 19 concurrent hooks integration.
 *
 * Calling `track(fn)` records all reactive reads during `fn`. When any tracked
 * source later mutates, `onInvalidate()` fires once. If `fn` throws a React
 * Suspense Promise, the tracker stack is cleaned up safely with no leaked listeners.
 */
/**
 * Lifecycle of a `Reaction`:
 *
 * - `listening`: subscribed to the deps of the last `track()`; the next change
 *   fires `onInvalidate`.
 * - `invalidated`: `onInvalidate` already fired; further changes are ignored
 *   until the owner calls `track()` again.
 * - `disposed`: unsubscribed for good; `track()` runs `fn` untracked.
 *
 * ```
 * listening --dependency changed--> invalidated --track()--> listening
 * listening|invalidated --dispose()--> disposed
 * ```
 */
export type ReactionStatus = "listening" | "invalidated" | "disposed";

export class Reaction implements DependencyObserver {
  private readonly _onInvalidate: (priority: UpdatePriority) => void;
  private _deps = new Set<DependencySource>();
  /** Deps recorded by the `track()` call currently running, if any. */
  private _nextDeps: Set<DependencySource> | null = null;
  private _status: ReactionStatus = "listening";

  constructor(onInvalidate: (priority: UpdatePriority) => void) {
    this._onInvalidate = onInvalidate;
  }

  get dependencyCount(): number {
    return this._deps.size;
  }

  get status(): ReactionStatus {
    return this._status;
  }

  track<T>(fn: () => T): T {
    if (this._status === "disposed") {
      return fn();
    }
    const prevDeps = this._deps;
    const nextDeps = new Set<DependencySource>();
    this._nextDeps = nextDeps;
    this._status = "listening";

    pushTracker(this);
    let completed = false;
    try {
      const result = fn();
      completed = true;
      return result;
    } finally {
      popTracker();
      this._nextDeps = null;
      if (completed) {
        // Subscribe newly added deps, unsubscribe stale deps.
        for (const dep of nextDeps) {
          if (!prevDeps.has(dep)) {
            dep.addObserver(this);
          }
        }
        for (const dep of prevDeps) {
          if (!nextDeps.has(dep)) {
            dep.removeObserver(this);
          }
        }
        this._deps = nextDeps;
      } else {
        // Threw an error or Suspense promise: keep previously active deps untouched
        // (and do not attach half-tracked deps).
      }
    }
  }

  /**
   * Pure render-phase dependency capture for React concurrent rendering:
   * executes `fn` and snapshots every read `DependencySource` + its `version`
   * WITHOUT mutating active subscriptions or firing `onWatched`/`onUnwatched`.
   *
   * Call `commitDeps(deps)` in `useLayoutEffect` once React commits the render.
   */
  capture<T>(fn: () => T): { result: T; deps: Map<DependencySource, number> } {
    const deps = new Map<DependencySource, number>();
    const collector: DependencyObserver = {
      recordDependency(source: DependencySource) {
        deps.set(source, source.version);
      },
      onDependencyChanged() {},
    };
    pushTracker(collector);
    enterRenderCapture();
    try {
      const result = deferringSuspensions(fn);
      return { result, deps };
    } finally {
      exitRenderCapture();
      popTracker();
    }
  }

  /**
   * Commit dependencies previously captured during render.
   *
   * Subscribes newly added deps, unsubscribes stale deps, resets status to `"listening"`,
   * and returns `true` if any captured dep changed version between render and commit.
   */
  commitDeps(captured: ReadonlyMap<DependencySource, number>): boolean {
    if (this._status === "disposed") {
      return false;
    }
    const prevDeps = this._deps;
    const nextDeps = new Set<DependencySource>();
    this._status = "listening";

    for (const dep of captured.keys()) {
      nextDeps.add(dep);
      if (!prevDeps.has(dep)) {
        dep.addObserver(this);
      }
    }
    for (const dep of prevDeps) {
      if (!nextDeps.has(dep)) {
        dep.removeObserver(this);
      }
    }
    this._deps = nextDeps;

    for (const [dep, capturedVersion] of captured) {
      if (dep.version !== capturedVersion) {
        return true;
      }
    }
    return false;
  }

  recordDependency(source: DependencySource): void {
    if (this._nextDeps) {
      this._nextDeps.add(source);
    }
  }

  onDependencyChanged(priority: UpdatePriority = "urgent"): void {
    if (this._status !== "listening") {
      return;
    }
    this._status = "invalidated";
    this._onInvalidate(priority);
  }

  dispose(): void {
    if (this._status === "disposed") return;
    this._status = "disposed";
    for (const dep of this._deps) {
      dep.removeObserver(this);
    }
    this._deps.clear();
  }
}

/**
 * Run `fn` immediately and re-run whenever any signal read inside `fn` changes.
 * Returns a disposer that unsubscribes all dependencies.
 */
export function autorun(fn: () => void): () => void {
  // `idle` -> `running`; an invalidation during a run moves it to `rerunQueued`,
  // which makes the loop below run `fn` once more before returning to `idle`.
  let phase: "idle" | "running" | "rerunQueued" = "idle";
  // A read through a function, because `run` re-entering via `reaction.track`
  // changes `phase` behind TypeScript's narrowing.
  const rerunQueued = () => phase === "rerunQueued";

  const run = () => {
    if (phase !== "idle") {
      phase = "rerunQueued";
      return;
    }
    try {
      do {
        phase = "running";
        reaction.track(fn);
      } while (rerunQueued());
    } finally {
      phase = "idle";
    }
  };

  const reaction = new Reaction(run);
  run();
  return () => reaction.dispose();
}
