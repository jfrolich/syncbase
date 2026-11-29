import { describe, expect, test } from "bun:test";
import { Reaction, SuspenseResource, autorun, computed, signal } from "../src/index.ts";

describe("explicit reactive state machines", () => {
  test("Computed moves empty -> fresh while observed, stale on change or when unobserved", () => {
    const n = signal(1);
    const doubled = computed(() => n.get() * 2);
    expect(doubled.status).toBe("empty");

    // Unobserved reads leave it stale: nothing keeps it current.
    expect(doubled.get()).toBe(2);
    expect(doubled.status).toBe("stale");

    const values: number[] = [];
    const dispose = autorun(() => {
      values.push(doubled.get());
    });
    expect(doubled.status).toBe("fresh");

    n.set(2);
    expect(values).toEqual([2, 4]);
    expect(doubled.status).toBe("fresh");

    dispose();
    expect(doubled.status).toBe("stale");
  });

  test("Computed returns to its previous state when its function throws", () => {
    const fail = signal(false);
    const value = computed(() => {
      if (fail.get()) throw new Error("boom");
      return 1;
    });
    expect(value.get()).toBe(1);
    fail.set(true);
    expect(() => value.get()).toThrow("boom");
    expect(value.status).toBe("stale");
  });

  test("Computed reports a dependency cycle while computing", () => {
    let self: ReturnType<typeof computed<number>>;
    self = computed(() => self.get() + 1);
    expect(() => self.get()).toThrow("Circular dependency");
    expect(self.status).toBe("empty");
  });

  test("Reaction: listening -> invalidated -> listening on track, disposed for good", () => {
    const s = signal(0);
    let invalidations = 0;
    const reaction = new Reaction(() => invalidations++);
    reaction.track(() => s.get());
    expect(reaction.status).toBe("listening");

    s.set(1);
    s.set(2);
    expect(invalidations).toBe(1);
    expect(reaction.status).toBe("invalidated");

    reaction.track(() => s.get());
    expect(reaction.status).toBe("listening");

    reaction.dispose();
    expect(reaction.status).toBe("disposed");
    s.set(3);
    expect(invalidations).toBe(1);
  });

  test("autorun re-runs when a run invalidates one of its own dependencies", () => {
    const s = signal(0);
    const seen: number[] = [];
    const dispose = autorun(() => {
      const v = s.get();
      seen.push(v);
      if (v === 1) s.set(2);
    });
    expect(seen).toEqual([0]);
    s.set(1);
    expect(seen).toEqual([0, 1, 2]);
    dispose();
  });

  test("SuspenseResource drops a load that settles after invalidate()", async () => {
    const resolvers: Array<(v: string) => void> = [];
    const res = new SuspenseResource(
      () => new Promise<string>((resolve) => resolvers.push(resolve)),
    );
    const first = res.preload();
    expect(res.status).toBe("pending");

    res.invalidate();
    const second = res.preload();
    resolvers[1]!("fresh");
    await second;
    expect(res.read()).toBe("fresh");

    resolvers[0]!("stale");
    await first;
    expect(res.read()).toBe("fresh");
  });

  test("SuspenseResource: resolve() wins over an in-flight load", async () => {
    let resolveLoad!: (v: number) => void;
    const res = new SuspenseResource(() => new Promise<number>((r) => (resolveLoad = r)));
    const load = res.preload();
    res.resolve(42);
    resolveLoad(1);
    await load;
    expect(res.status).toBe("ready");
    expect(res.read()).toBe(42);
  });
});
