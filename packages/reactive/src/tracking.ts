/**
 * Internal dependency-tracking stack and atomic batch scheduler.
 * Zero external dependencies; exception- and React-Suspense-safe via try/finally.
 */

export type UpdatePriority = "urgent" | "transition";

export interface DependencySource {
  readonly version: number;
  addObserver(observer: DependencyObserver): void;
  removeObserver(observer: DependencyObserver): void;
}

export interface DependencyObserver {
  onDependencyChanged(priority?: UpdatePriority): void;
  recordDependency(source: DependencySource): void;
  /**
   * True for derived nodes (`Computed`) whose `onDependencyChanged()` only marks
   * downstream nodes stale without running user side effects. Staleness always
   * propagates eagerly before any leaf reaction executes, preventing diamond glitches.
   */
  readonly isComputed?: boolean;
}

const trackerStack: Array<DependencyObserver | null> = [];
let batchDepth = 0;
let transitionDepth = 0;
const pendingNotifications = new Map<DependencyObserver, UpdatePriority>();

export function getCurrentUpdatePriority(): UpdatePriority {
  return transitionDepth > 0 ? "transition" : "urgent";
}

let renderCaptureDepth = 0;

/**
 * True while a React render captures its reads (`Reaction.capture`): reads that are not
 * cached may suspend there (RFC 0004 section 8.2), and nowhere else by default.
 */
export function isCapturingRender(): boolean {
  return renderCaptureDepth > 0;
}

/** Promises of reads the current render capture deferred (`suspendOn`), or null outside one. */
let deferredSuspensions: PromiseLike<unknown>[] | null = null;

/**
 * Suspend a read on `promise`. Inside a render capture the read is deferred: it returns (the
 * caller reads as if nothing were there), the render goes on and starts every other read it
 * makes, and the capture then suspends on the first deferred promise. A view of ten queries
 * subscribes all ten in its first pass, one round trip to the host instead of ten (RFC 0004
 * section 8.2). Elsewhere it throws `promise`.
 */
export function suspendOn(promise: PromiseLike<unknown>): void {
  if (deferredSuspensions) {
    deferredSuspensions.push(promise);
    return;
  }
  throw promise;
}

/**
 * Run `fn` deferring suspensions (`suspendOn`); if any read suspended, throw the first one's
 * promise (also when `fn` threw on the empty reads), else return `fn`'s result.
 */
export function deferringSuspensions<T>(fn: () => T): T {
  const outer = deferredSuspensions;
  const mine: PromiseLike<unknown>[] = [];
  deferredSuspensions = mine;
  let result: T;
  try {
    result = fn();
  } catch (err) {
    deferredSuspensions = outer;
    throw mine.length > 0 ? mine[0] : err;
  }
  deferredSuspensions = outer;
  if (mine.length > 0) throw mine[0];
  return result;
}

/** @internal `Reaction.capture` brackets a render with these. */
export function enterRenderCapture(): void {
  renderCaptureDepth++;
}

/** @internal */
export function exitRenderCapture(): void {
  renderCaptureDepth--;
}

export function getCurrentTracker(): DependencyObserver | null {
  return trackerStack.length > 0 ? (trackerStack[trackerStack.length - 1] ?? null) : null;
}

export function pushTracker(observer: DependencyObserver | null): void {
  trackerStack.push(observer);
}

export function popTracker(): void {
  trackerStack.pop();
}

/**
 * Execute `fn` without tracking any reactive reads against the current observer.
 */
export function untrack<T>(fn: () => T): T {
  pushTracker(null);
  try {
    return fn();
  } finally {
    popTracker();
  }
}

export function notifyObserver(
  observer: DependencyObserver,
  priority: UpdatePriority = getCurrentUpdatePriority(),
): void {
  if (observer.isComputed) {
    // Propagate staleness eagerly through derived graphs so no reaction can ever
    // observe a mix of stale and fresh computed values (diamond glitch-freedom).
    observer.onDependencyChanged(priority);
    return;
  }
  if (batchDepth > 0) {
    const prev = pendingNotifications.get(observer);
    // "urgent" dominates "transition" if both occur within the same batch.
    if (prev !== "urgent") {
      pendingNotifications.set(observer, priority);
    }
  } else {
    observer.onDependencyChanged(priority);
  }
}

/**
 * Group multiple signal writes into a single atomic notification flush so each
 * downstream reaction or React component is notified at most once.
 */
export function batch<T>(fn: () => T): T {
  batchDepth++;
  try {
    return fn();
  } finally {
    batchDepth--;
    if (batchDepth === 0) {
      flushPending();
    }
  }
}

/**
 * Group background/remote signal writes into an atomic batch tagged with
 * `"transition"` priority so React subscribers schedule them via `startTransition`
 * without aborting in-flight `<Suspense>` transitions.
 */
export function runInTransition<T>(fn: () => T): T {
  transitionDepth++;
  try {
    return batch(fn);
  } finally {
    transitionDepth--;
  }
}

function flushPending(): void {
  // Drain in a loop in case a notification triggers further queued updates.
  while (pendingNotifications.size > 0) {
    const toRun = Array.from(pendingNotifications.entries());
    pendingNotifications.clear();
    for (const [obs, priority] of toRun) {
      obs.onDependencyChanged(priority);
    }
  }
}
