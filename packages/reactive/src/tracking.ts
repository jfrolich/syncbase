/**
 * Internal dependency-tracking stack and atomic batch scheduler.
 * Zero external dependencies; exception- and React-Suspense-safe via try/finally.
 */

export interface DependencySource {
  addObserver(observer: DependencyObserver): void;
  removeObserver(observer: DependencyObserver): void;
}

export interface DependencyObserver {
  onDependencyChanged(): void;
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
const pendingNotifications = new Set<DependencyObserver>();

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

export function notifyObserver(observer: DependencyObserver): void {
  if (observer.isComputed) {
    // Propagate staleness eagerly through derived graphs so no reaction can ever
    // observe a mix of stale and fresh computed values (diamond glitch-freedom).
    observer.onDependencyChanged();
    return;
  }
  if (batchDepth > 0) {
    pendingNotifications.add(observer);
  } else {
    observer.onDependencyChanged();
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

function flushPending(): void {
  // Drain in a loop in case a notification triggers further queued updates.
  while (pendingNotifications.size > 0) {
    const toRun = Array.from(pendingNotifications);
    pendingNotifications.clear();
    for (const obs of toRun) {
      obs.onDependencyChanged();
    }
  }
}
