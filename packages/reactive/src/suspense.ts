import { Signal } from "./signal.ts";
import { runInTransition } from "./tracking.ts";

export type ResourceStatus = "idle" | "pending" | "ready" | "error";

/**
 * ```
 * idle --read/preload--> pending --resolved--> ready
 *                                --rejected--> error
 * any --invalidate()--> idle      any --resolve(value)--> ready
 * ```
 * A load that settles after `invalidate()`/`resolve()` replaced its `pending`
 * state is dropped, so a stale fetch never overwrites newer state.
 */
type ResourceState<T> =
  | { status: "idle" }
  | { status: "pending"; promise: Promise<T> }
  | { status: "ready"; value: T }
  | { status: "error"; error: unknown };

export function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

/**
 * Suspense-ready async resource backed by a reactive `Signal`.
 *
 * Calling `read()` inside a React render (or `observer()` component):
 * - starts `loader` if idle, then throws the in-flight `Promise` for `<Suspense>`
 * - rethrows the error if rejected (caught by an ErrorBoundary)
 * - returns the loaded value synchronously once ready and subscribes the reader
 */
export class SuspenseResource<T> {
  private readonly _state: Signal<ResourceState<T>>;
  private readonly _loader: () => Promise<T>;

  constructor(
    loader: () => Promise<T>,
    options?: { onWatched?: () => void; onUnwatched?: () => void },
  ) {
    this._loader = loader;
    this._state = new Signal<ResourceState<T>>(
      { status: "idle" },
      {
        equals: () => false,
        onWatched: options?.onWatched,
        onUnwatched: options?.onUnwatched,
      },
    );
  }

  get status(): ResourceStatus {
    return this._state.get().status;
  }

  /** Preload without suspending. Returns the in-flight or resolved Promise. */
  preload(): Promise<T> {
    const cur = this._state.peek();
    if (cur.status === "ready") {
      return Promise.resolve(cur.value);
    }
    if (cur.status === "pending") {
      return cur.promise;
    }
    let rawPromise: Promise<T>;
    try {
      rawPromise = Promise.resolve(this._loader());
    } catch (err) {
      rawPromise = Promise.reject(err);
    }
    const isCurrent = () => {
      const now = this._state.peek();
      return now.status === "pending" && now.promise === promise;
    };
    const promise: Promise<T> = rawPromise.then(
      (value) => {
        if (isCurrent()) {
          runInTransition(() => this._state.set({ status: "ready", value }));
        }
        return value;
      },
      (error) => {
        if (isCurrent()) {
          runInTransition(() => this._state.set({ status: "error", error }));
        }
        throw error;
      },
    );
    // Avoid unhandled rejection warnings before a consumer awaits/suspends.
    promise.catch(() => {});
    // Transition idle -> pending silently so calling `read()` during a React
    // render never notifies observers synchronously mid-render.
    this._state.setSilent({ status: "pending", promise });
    return promise;
  }

  /** Read synchronously, throwing the loading Promise if not ready (React Suspense). */
  read(): T {
    const cur = this._state.get();
    switch (cur.status) {
      case "ready":
        return cur.value;
      case "error":
        throw cur.error;
      case "pending":
        throw cur.promise;
      case "idle":
        throw this.preload();
    }
  }

  /** Reset back to idle so the next read or preload refetches. */
  invalidate(): void {
    this._state.set({ status: "idle" });
  }

  /** Directly populate a value without triggering the loader. */
  resolve(value: T): void {
    this._state.set({ status: "ready", value });
  }
}
