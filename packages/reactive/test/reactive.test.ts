import { describe, expect, test } from "bun:test";
import {
  Reaction,
  SuspenseResource,
  autorun,
  batch,
  computed,
  isPromiseLike,
  signal,
  untrack,
} from "../src/index.ts";

describe("@syncbase/reactive", () => {
  test("signal watched/unwatched hooks fire on 0->1 and 1->0 transitions", () => {
    let watched = 0;
    let unwatched = 0;
    const count = signal(0, {
      onWatched: () => watched++,
      onUnwatched: () => unwatched++,
    });

    const d1 = autorun(() => {
      count.get();
    });
    const d2 = autorun(() => {
      count.get();
    });
    expect(watched).toBe(1);
    expect(unwatched).toBe(0);

    d1();
    expect(unwatched).toBe(0);
    d2();
    expect(unwatched).toBe(1);
  });

  test("computed avoids glitches and batches atomic updates", () => {
    const first = signal("Ada");
    const last = signal("Lovelace");
    const full = computed(() => `${first.get()} ${last.get()}`);
    const upper = computed(() => full.get().toUpperCase());

    const seen: string[] = [];
    const dispose = autorun(() => {
      seen.push(upper.get());
    });
    expect(seen).toEqual(["ADA LOVELACE"]);

    batch(() => {
      first.set("Grace");
      last.set("Hopper");
    });
    expect(seen).toEqual(["ADA LOVELACE", "GRACE HOPPER"]);

    dispose();
  });

  test("untrack reads without creating subscriptions", () => {
    const a = signal(1);
    const b = signal(10);
    let runs = 0;
    const dispose = autorun(() => {
      a.get();
      untrack(() => b.get());
      runs++;
    });
    expect(runs).toBe(1);
    b.set(20);
    expect(runs).toBe(1);
    a.set(2);
    expect(runs).toBe(2);
    dispose();
  });

  test("Reaction cleans up safely when React Suspense throws a Promise mid-track", async () => {
    const a = signal("ok");
    let invalidations = 0;
    const reaction = new Reaction(() => invalidations++);

    let resolveLoad!: (v: string) => void;
    const resource = new SuspenseResource<string>(
      () => new Promise<string>((r) => (resolveLoad = r)),
    );

    let thrown: unknown;
    try {
      reaction.track(() => {
        a.get();
        resource.read();
      });
    } catch (e) {
      thrown = e;
    }
    expect(isPromiseLike(thrown)).toBe(true);
    // Tracker stack was cleanly popped; writing to `a` outside does not crash.
    a.set("changed");
    expect(invalidations).toBe(0);

    resolveLoad("hydrated!");
    await thrown;

    // Now render succeeds and subscribes cleanly.
    const val = reaction.track(() => `${a.get()}:${resource.read()}`);
    expect(val).toBe("changed:hydrated!");
    a.set("next");
    expect(invalidations).toBe(1);
    reaction.dispose();
  });
});
