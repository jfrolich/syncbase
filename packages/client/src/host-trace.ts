/**
 * What the engine host spent its first seconds on (RFC 0004 section 10.6): the
 * phases of a first load, an OPFS reopen and a slice load, with their start
 * (`performance.now()` of the host's thread, plus `timeOrigin` for a page to
 * line them up with its own clock), length and size. Benchmarks read it from
 * the worker (`SharedSyncbaseHost.trace`); it keeps the first 4,000 entries.
 */
export interface HostTraceEntry {
  name: string;
  /** `performance.timeOrigin + performance.now()` at the start, ms. */
  at: number;
  ms: number;
  /** Rows, bytes or subscriptions, by phase. */
  n?: number;
  bytes?: number;
  /** Time the thread spent in the phase's own steps (a phase stepped through the host's queue). */
  busyMs?: number;
}

const MAX_ENTRIES = 4_000;

export class HostTrace {
  readonly entries: HostTraceEntry[] = [];

  /** Now, on the clock entries use. */
  now(): number {
    return performance.timeOrigin + performance.now();
  }

  add(name: string, start: number, extra?: { n?: number; bytes?: number; busyMs?: number }): void {
    if (this.entries.length >= MAX_ENTRIES) return;
    this.entries.push({ name, at: start, ms: this.now() - start, ...extra });
  }

  /** Time `fn` as phase `name`. */
  async time<T>(name: string, fn: () => Promise<T>, extra?: (value: T) => { n?: number; bytes?: number }): Promise<T> {
    const start = this.now();
    const value = await fn();
    this.add(name, start, extra?.(value));
    return value;
  }
}
