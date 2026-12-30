/**
 * A connection that ends sooner than this, before the server confirmed a write on it, counts as a
 * failure, and the next one waits longer.
 */
export const RETRY_RESET_MS = 30_000;

/** The wait after `attempt` failures in a row, up to `maxMs`. Random, so that clients which lost one server do not come back together. */
export const retryDelay = (attempt: number, baseMs: number, maxMs: number) =>
  Math.min(maxMs, baseMs * 2 ** attempt) * (0.5 + Math.random() / 2);

/** How long a load, a query or a file transfer that failed for the moment is sent again. */
const RETRY_FOR_MS = 10_000;

/** The wait a server asks for in `Retry-After`: seconds, or a date. */
export function retryAfterMs(res: Response): number | undefined {
  const value = res.headers.get("retry-after");
  if (!value) return undefined;
  const ms = /^\d+$/.test(value) ? Number(value) * 1000 : Date.parse(value) - Date.now();
  return Number.isNaN(ms) ? undefined : Math.max(0, ms);
}

const asked = (err: unknown) => err as { status?: unknown; retryAfterMs?: number } | null;

/** Whether the server did not take the request: it is busy, restarts, or builds an index. */
export const notTaken = (err: unknown): boolean => [429, 503].includes(asked(err)?.status as number);

/** Whether the same request may well succeed in a moment. It may have been carried out: for requests that can be repeated. */
export const passing = (err: unknown): boolean =>
  notTaken(err) || [502, 504].includes(asked(err)?.status as number) ||
  err instanceof TypeError && globalThis.navigator?.onLine !== false; // `fetch` got no answer. Offline it fails at once.

/** `send`, and again while it fails for the moment (`again`), for `RETRY_FOR_MS` at most. */
export async function retried<T>(send: () => Promise<T>, again = passing, signal?: AbortSignal | null): Promise<T> {
  const until = Date.now() + RETRY_FOR_MS;
  for (let attempt = 0; ; attempt++) {
    try {
      return await send();
    } catch (err) {
      const wait = Math.max(asked(err)?.retryAfterMs ?? 0, retryDelay(attempt, 250, 4_000));
      if (!again(err) || Date.now() + wait > until || signal?.aborted) throw err;
      await new Promise<void>((resolve) => {
        const done = () => { clearTimeout(timer); signal?.removeEventListener("abort", done); resolve(); };
        const timer = setTimeout(done, wait);
        signal?.addEventListener("abort", done);
      });
      signal?.throwIfAborted();
    }
  }
}
