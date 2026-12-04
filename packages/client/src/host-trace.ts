/**
 * What the engine host spent its first seconds on (RFC 0004 section 10.6): the
 * phases of a first load, an OPFS reopen and a slice load, with their start
 * (`performance.now()` of the host's thread, plus `timeOrigin` for a page to
 * line them up with its own clock), length and size. Benchmarks read it from
 * the worker (`SharedSyncbaseHost.trace`). It keeps the first 4,000 entries (a load) and the
 * last 4,000 after them (`recent`: the live messages, updates and job steps of an interaction).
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
  /** Entries after the first `MAX_ENTRIES`, the last `MAX_ENTRIES` of them (a ring). */
  private readonly _ring: HostTraceEntry[] = [];
  private _ringAt = 0;

  /** The last entries recorded, oldest first (interactions after a load). */
  get recent(): HostTraceEntry[] {
    if (this._ring.length < MAX_ENTRIES) return [...this.entries.slice(-MAX_ENTRIES + this._ring.length), ...this._ring];
    return [...this._ring.slice(this._ringAt), ...this._ring.slice(0, this._ringAt)];
  }

  /** Now, on the clock entries use. */
  now(): number {
    return performance.timeOrigin + performance.now();
  }

  add(name: string, start: number, extra?: { n?: number; bytes?: number; busyMs?: number }): void {
    const e = { name, at: start, ms: this.now() - start, ...extra };
    if (this.entries.length < MAX_ENTRIES) this.entries.push(e);
    else if (this._ring.length < MAX_ENTRIES) this._ring.push(e);
    else {
      this._ring[this._ringAt] = e;
      this._ringAt = (this._ringAt + 1) % MAX_ENTRIES;
    }
  }

  /** Time `fn` as phase `name`. */
  async time<T>(name: string, fn: () => Promise<T>, extra?: (value: T) => { n?: number; bytes?: number }): Promise<T> {
    const start = this.now();
    const value = await fn();
    this.add(name, start, extra?.(value));
    return value;
  }
}
