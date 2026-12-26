/**
 * A connection that ends sooner than this, before the server confirmed a write on it, counts as a
 * failure, and the next one waits longer.
 */
export const RETRY_RESET_MS = 30_000;

/** The wait after `attempt` failures in a row, up to `maxMs`. Random, so that clients which lost one server do not come back together. */
export const retryDelay = (attempt: number, baseMs: number, maxMs: number) =>
  Math.min(maxMs, baseMs * 2 ** attempt) * (0.5 + Math.random() / 2);
