import type { BroadcastChannelLike, WebLocksLike } from "../src/index.ts";

/** Deterministic in-memory BroadcastChannel bus + Web Locks for testing leader election & failover. */
export function createMultiTabEnv() {
  const channels = new Map<string, Set<(ev: { data: unknown }) => void>>();
  const createChannel = (name: string): BroadcastChannelLike => {
    let set = channels.get(name);
    if (!set) {
      set = new Set();
      channels.set(name, set);
    }
    const myListeners = new Set<(ev: { data: unknown }) => void>();
    const wrapper = (ev: { data: unknown }) => {
      for (const l of myListeners) l(ev);
    };
    set.add(wrapper);
    return {
      name,
      postMessage(data) {
        for (const fn of Array.from(channels.get(name) ?? [])) {
          if (fn !== wrapper) {
            queueMicrotask(() => fn({ data }));
          }
        }
      },
      addEventListener(_t, l) {
        myListeners.add(l);
      },
      removeEventListener(_t, l) {
        myListeners.delete(l);
      },
      close() {
        channels.get(name)?.delete(wrapper);
        myListeners.clear();
      },
    };
  };

  const held = new Map<string, Array<{ resolve: () => void; reject: (err: unknown) => void }>>();
  const locks: WebLocksLike = {
    async request(name, optionsOrCb, maybeCb) {
      const opts = typeof optionsOrCb === "function" ? {} : optionsOrCb;
      const cb = typeof optionsOrCb === "function" ? optionsOrCb : maybeCb!;
      if (opts.signal?.aborted) throw new DOMException("Aborted", "AbortError");
      if (held.has(name)) {
        if (opts.ifAvailable) return cb(null);
        await new Promise<void>((resolve, reject) => {
          const entry = { resolve, reject };
          held.get(name)!.push(entry);
          opts.signal?.addEventListener(
            "abort",
            () => {
              const list = held.get(name);
              const idx = list ? list.indexOf(entry) : -1;
              if (idx >= 0) list!.splice(idx, 1);
              reject(new DOMException("Aborted", "AbortError"));
            },
            { once: true },
          );
        });
      } else {
        held.set(name, []);
      }
      try {
        return await cb({ name });
      } finally {
        const waiters = held.get(name) ?? [];
        const next = waiters.shift();
        if (next) next.resolve();
        else held.delete(name);
      }
    },
  };

  return { createChannel, locks, held };
}
