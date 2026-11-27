import {
  type DependencyObserver,
  type DependencySource,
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
    // Snapshot to protect against mutations during notification.
    const snapshot = Array.from(this._observers);
    for (const obs of snapshot) {
      notifyObserver(obs);
    }
  }
}

export function signal<T>(initialValue: T, options?: SignalOptions<T>): Signal<T> {
  return new Signal(initialValue, options);
}

/**
 * Lazy, memoized derived signal with glitch-free dirty propagation.
 * Upstream subscriptions stay active while at least one observer watches this computed.
 */
export class Computed<T> implements DependencySource, DependencyObserver {
  private readonly _fn: () => T;
  private readonly _equals: (a: T, b: T) => boolean;
  private readonly _observers = new Set<DependencyObserver>();
  private _deps = new Set<DependencySource>();
  private _value!: T;
  private _hasValue = false;
  private _dirty = true;
  private _computing = false;

  constructor(fn: () => T, equals: (a: T, b: T) => boolean = Object.is) {
    this._fn = fn;
    this._equals = equals;
  }

  get(): T {
    const tracker = getCurrentTracker();
    if (tracker) {
      tracker.recordDependency(this);
    }
    if (this._dirty || !this._hasValue) {
      this.recompute();
    }
    return this._value;
  }

  peek(): T {
    return untrack(() => this.get());
  }

  addObserver(observer: DependencyObserver): void {
    this._observers.add(observer);
    if (this._dirty || !this._hasValue) {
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
      this._dirty = true;
    }
  }

  recordDependency(source: DependencySource): void {
    this._deps.add(source);
    source.addObserver(this);
  }

  onDependencyChanged(): void {
    if (this._dirty) {
      return;
    }
    this._dirty = true;
    const snapshot = Array.from(this._observers);
    for (const obs of snapshot) {
      notifyObserver(obs);
    }
  }

  private recompute(): void {
    if (this._computing) {
      throw new Error("Circular dependency detected in Computed");
    }
    const prevDeps = this._deps;
    const nextDeps = new Set<DependencySource>();
    this._deps = nextDeps;
    this._computing = true;

    pushTracker(this);
    let nextValue: T;
    let succeeded = false;
    try {
      nextValue = this._fn();
      succeeded = true;
    } finally {
      popTracker();
      this._computing = false;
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
      }
    }

    if (!this._hasValue || !this._equals(this._value, nextValue)) {
      this._value = nextValue;
      this._hasValue = true;
    }
    this._dirty = this._observers.size === 0;
  }

  private clearDeps(): void {
    for (const dep of this._deps) {
      dep.removeObserver(this);
    }
    this._deps.clear();
  }
}

export function computed<T>(fn: () => T, equals?: (a: T, b: T) => boolean): Computed<T> {
  return new Computed(fn, equals);
}

/**
 * One-shot tracking reaction designed for both `autorun()` and React's
 * `useSyncExternalStore` / `observer()` integration.
 *
 * Calling `track(fn)` records all reactive reads during `fn`. When any tracked
 * source later mutates, `onInvalidate()` fires once. If `fn` throws a React
 * Suspense Promise, the tracker stack is cleaned up safely with no leaked listeners.
 */
export class Reaction implements DependencyObserver {
  private readonly _onInvalidate: () => void;
  private _deps = new Set<DependencySource>();
  private _nextDeps: Set<DependencySource> | null = null;
  private _disposed = false;
  private _invalidated = false;

  constructor(onInvalidate: () => void) {
    this._onInvalidate = onInvalidate;
  }

  get dependencyCount(): number {
    return this._deps.size;
  }

  track<T>(fn: () => T): T {
    if (this._disposed) {
      return fn();
    }
    const prevDeps = this._deps;
    const nextDeps = new Set<DependencySource>();
    this._nextDeps = nextDeps;
    this._invalidated = false;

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

  recordDependency(source: DependencySource): void {
    if (this._nextDeps) {
      this._nextDeps.add(source);
    }
  }

  onDependencyChanged(): void {
    if (this._disposed || this._invalidated) {
      return;
    }
    this._invalidated = true;
    this._onInvalidate();
  }

  dispose(): void {
    if (this._disposed) return;
    this._disposed = true;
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
  let running = false;
  let queued = false;

  const run = () => {
    if (running) {
      queued = true;
      return;
    }
    running = true;
    try {
      do {
        queued = false;
        reaction.track(fn);
      } while (queued);
    } finally {
      running = false;
    }
  };

  const reaction = new Reaction(run);
  run();
  return () => reaction.dispose();
}
