import { describe, expect, test } from "bun:test";
import {
  Reaction,
  SuspenseResource,
  type UpdatePriority,
  autorun,
  batch,
  computed,
  runInTransition,
  signal,
} from "../src/index.ts";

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

  test("Reaction.capture/commitDeps isolates uncommitted renders and detects render->commit changes", () => {
    const a = signal(1);
    const b = signal(10);
    const derived = computed(() => b.get() * 2);
    const priorities: UpdatePriority[] = [];
    const reaction = new Reaction((p) => priorities.push(p));

    // Commit initial subscription to `a`.
    const c1 = reaction.capture(() => a.get());
    expect(c1.result).toBe(1);
    expect(a.subscriberCount).toBe(0); // pure capture does not subscribe during render
    expect(reaction.commitDeps(c1.deps)).toBe(false);
    expect(a.subscriberCount).toBe(1);

    // Uncommitted concurrent capture reading `b` + `derived` does NOT touch committed `a` subscription.
    const cUncommitted = reaction.capture(() => derived.get());
    expect(cUncommitted.result).toBe(20);
    expect(a.subscriberCount).toBe(1);
    expect(b.subscriberCount).toBe(0);

    // Mutate `b` between render capture and commit -> commitDeps detects the version mismatch!
    b.set(11);
    expect(reaction.commitDeps(cUncommitted.deps)).toBe(true);
    expect(a.subscriberCount).toBe(0);
    expect(b.subscriberCount).toBe(1);

    // Priority propagation: runInTransition -> "transition", direct write -> "urgent", mixed -> "urgent".
    runInTransition(() => b.set(12));
    expect(priorities).toEqual(["transition"]);

    const c2 = reaction.capture(() => derived.get());
    expect(reaction.commitDeps(c2.deps)).toBe(false);
    batch(() => {
      runInTransition(() => b.set(13));
      b.set(14);
    });
    expect(priorities).toEqual(["transition", "urgent"]);
    reaction.dispose();
  });

  test("SuspenseResource.preload() transitions idle -> pending silently and settles with transition priority", async () => {
    let resolveLoad!: (v: string) => void;
    const res = new SuspenseResource(() => new Promise<string>((r) => (resolveLoad = r)));
    const events: Array<{ status: string; priority: UpdatePriority }> = [];
    const reaction = new Reaction((priority) => {
      events.push({ status: res.status, priority });
    });
    reaction.track(() => res.status);

    const p = res.preload();
    expect(res.status).toBe("pending");
    expect(events).toEqual([]); // no mid-render synchronous invalidation

    resolveLoad("ok");
    await p;
    expect(events).toEqual([{ status: "ready", priority: "transition" }]);
    reaction.dispose();
  });
});
