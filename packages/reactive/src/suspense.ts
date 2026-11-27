import { Signal } from "./signal.ts";

export type ResourceStatus = "idle" | "pending" | "ready" | "error";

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
  private readonly _state: Signal<{
    status: ResourceStatus;
    value?: T;
    error?: unknown;
    promise?: Promise<T>;
  }>;
  private readonly _loader: () => Promise<T>;

  constructor(
    loader: () => Promise<T>,
    options?: { onWatched?: () => void; onUnwatched?: () => void },
  ) {
    this._loader = loader;
    this._state = new Signal(
      { status: "idle" as ResourceStatus },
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
      return Promise.resolve(cur.value as T);
    }
    if (cur.status === "pending" && cur.promise) {
      return cur.promise;
    }
    let rawPromise: Promise<T>;
    try {
      rawPromise = Promise.resolve(this._loader());
    } catch (err) {
      rawPromise = Promise.reject(err);
    }
    const promise = rawPromise.then(
      (value) => {
        this._state.set({ status: "ready", value });
        return value;
      },
      (error) => {
        this._state.set({ status: "error", error });
        throw error;
      },
    );
    // Avoid unhandled rejection warnings before a consumer awaits/suspends.
    promise.catch(() => {});
    this._state.set({ status: "pending", promise });
    return promise;
  }

  /** Read synchronously, throwing the loading Promise if not ready (React Suspense). */
  read(): T {
    const cur = this._state.get();
    if (cur.status === "ready") {
      return cur.value as T;
    }
    if (cur.status === "error") {
      throw cur.error;
    }
    if (cur.status === "pending" && cur.promise) {
      throw cur.promise;
    }
    const promise = this.preload();
    throw promise;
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
