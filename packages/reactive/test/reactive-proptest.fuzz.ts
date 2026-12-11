import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import { Computed, Reaction, Signal, SuspenseResource, autorun, batch, computed, signal, untrack } from "../src/index.ts";

describe("@syncbase/reactive property tests (fast-check)", () => {
  test("multi-layer DAG of Computed nodes is glitch-free and always matches fresh recompute", () => {
    fc.assert(
      fc.property(
        fc.array(fc.integer({ min: -50, max: 50 }), { minLength: 4, maxLength: 4 }),
        fc.array(
          fc.oneof(
            fc.record({
              kind: fc.constant("set" as const),
              idx: fc.integer({ min: 0, max: 3 }),
              val: fc.integer({ min: -50, max: 50 }),
            }),
            fc.record({
              kind: fc.constant("batch" as const),
              updates: fc.array(
                fc.record({
                  idx: fc.integer({ min: 0, max: 3 }),
                  val: fc.integer({ min: -50, max: 50 }),
                }),
                { minLength: 1, maxLength: 6 },
              ),
            }),
          ),
          { minLength: 1, maxLength: 30 },
        ),
        (initial, ops) => {
          const vals = [...initial];
          const sigs = vals.map((v) => signal(v));

          // Diamond + dynamic-branch DAG:
          // left = s0 * 2 + s1
          // right = s0 * 3 - s2
          // branch = (s0 % 2 === 0 ? s1 : s3) + left
          // sum = left + right + branch
          const left = computed(() => sigs[0]!.get() * 2 + sigs[1]!.get());
          const right = computed(() => sigs[0]!.get() * 3 - sigs[2]!.get());
          const branch = computed(
            () => (sigs[0]!.get() % 2 === 0 ? sigs[1]!.get() : sigs[3]!.get()) + left.get(),
          );
          const sum = computed(() => left.get() + right.get() + branch.get());

          const freshLeft = () => vals[0]! * 2 + vals[1]!;
          const freshRight = () => vals[0]! * 3 - vals[2]!;
          const freshBranch = () => (vals[0]! % 2 === 0 ? vals[1]! : vals[3]!) + freshLeft();
          const freshSum = () => freshLeft() + freshRight() + freshBranch();

          // Track every value observed by an autorun; it must NEVER see a glitch where
          // left, right, branch, and sum disagree with the underlying signals!
          let glitchDetected = false;
          const stop = autorun(() => {
            const s0 = untrack(() => sigs[0]!.peek());
            const s1 = untrack(() => sigs[1]!.peek());
            const s2 = untrack(() => sigs[2]!.peek());
            const s3 = untrack(() => sigs[3]!.peek());
            const expectedL = s0 * 2 + s1;
            const expectedR = s0 * 3 - s2;
            const expectedB = (s0 % 2 === 0 ? s1 : s3) + expectedL;
            const expectedS = expectedL + expectedR + expectedB;

            const actualS = sum.get();
            const actualB = branch.get();
            const actualL = left.get();
            const actualR = right.get();
            if (
              actualL !== expectedL ||
              actualR !== expectedR ||
              actualB !== expectedB ||
              actualS !== expectedS
            ) {
              glitchDetected = true;
            }
          });

          try {
            for (const op of ops) {
              if (op.kind === "set") {
                vals[op.idx] = op.val;
                sigs[op.idx]!.set(op.val);
              } else {
                batch(() => {
                  for (const u of op.updates) {
                    vals[u.idx] = u.val;
                    sigs[u.idx]!.set(u.val);
                  }
                });
              }
              expect(glitchDetected).toBe(false);
              expect(left.get()).toBe(freshLeft());
              expect(right.get()).toBe(freshRight());
              expect(branch.get()).toBe(freshBranch());
              expect(sum.get()).toBe(freshSum());
            }
          } finally {
            stop();
          }

          // After disposing the sole observer, no upstream signal should retain observers.
          for (const s of sigs) {
            expect(s.subscriberCount).toBe(0);
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  test("watched/unwatched hooks stay balanced and no observers leak across dynamic graphs and throws", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.oneof(
            fc.record({ kind: fc.constant("addAutorun" as const), mask: fc.integer({ min: 1, max: 15 }), useComputed: fc.boolean() }),
            fc.record({ kind: fc.constant("disposeRandom" as const), idx: fc.integer({ min: 0, max: 10 }) }),
            fc.record({ kind: fc.constant("mutate" as const), idx: fc.integer({ min: 0, max: 3 }), delta: fc.integer({ min: 1, max: 5 }) }),
            fc.record({ kind: fc.constant("throwInReaction" as const), isSuspense: fc.boolean(), mask: fc.integer({ min: 1, max: 15 }) }),
            fc.record({ kind: fc.constant("throwInComputed" as const), idx: fc.integer({ min: 0, max: 3 }) }),
          ),
          { minLength: 1, maxLength: 40 },
        ),
        (steps) => {
          const watched = [0, 0, 0, 0];
          const unwatched = [0, 0, 0, 0];
          const sigs: Signal<number>[] = [0, 1, 2, 3].map(
            (i) =>
              new Signal(0, {
                onWatched: () => watched[i]!++,
                onUnwatched: () => unwatched[i]!++,
              }),
          );
          const comps: Computed<number>[] = [
            computed(() => sigs[0]!.get() + sigs[1]!.get()),
            computed(() => sigs[1]!.get() + sigs[2]!.get()),
            computed(() => sigs[2]!.get() + sigs[3]!.get()),
            computed(() => sigs[0]!.get() + sigs[3]!.get()),
          ];

          const checkBalance = () => {
            for (let i = 0; i < 4; i++) {
              const expectedDiff = sigs[i]!.subscriberCount > 0 ? 1 : 0;
              expect(watched[i]! - unwatched[i]!).toBe(expectedDiff);
            }
          };

          const disposers: Array<() => void> = [];
          try {
            for (const step of steps) {
              switch (step.kind) {
                case "addAutorun": {
                  const stop = autorun(() => {
                    for (let i = 0; i < 4; i++) {
                      if (step.mask & (1 << i)) {
                        if (step.useComputed) comps[i]!.get();
                        else sigs[i]!.get();
                      }
                    }
                  });
                  disposers.push(stop);
                  break;
                }
                case "disposeRandom": {
                  if (disposers.length > 0) {
                    const pos = step.idx % disposers.length;
                    const [stop] = disposers.splice(pos, 1);
                    stop!();
                  }
                  break;
                }
                case "mutate": {
                  sigs[step.idx]!.set(sigs[step.idx]!.peek() + step.delta);
                  break;
                }
                case "throwInReaction": {
                  const r = new Reaction(() => {});
                  try {
                    r.track(() => {
                      for (let i = 0; i < 4; i++) {
                        if (step.mask & (1 << i)) sigs[i]!.get();
                      }
                      if (step.isSuspense) {
                        throw Promise.resolve("suspense");
                      }
                      throw new Error("boom");
                    });
                  } catch {
                    // expected
                  }
                  expect(r.dependencyCount).toBe(0);
                  r.dispose();
                  break;
                }
                case "throwInComputed": {
                  let shouldThrow = true;
                  const flakey = computed(() => {
                    const v = sigs[step.idx]!.get();
                    if (shouldThrow) throw Promise.resolve("suspense");
                    return v * 2;
                  });
                  try {
                    flakey.get();
                  } catch {
                    // expected
                  }
                  shouldThrow = false;
                  expect(flakey.get()).toBe(sigs[step.idx]!.peek() * 2);
                  break;
                }
              }
              checkBalance();
            }
          } finally {
            for (const stop of disposers) stop();
          }

          for (let i = 0; i < 4; i++) {
            expect(sigs[i]!.subscriberCount).toBe(0);
            expect(watched[i]).toBe(unwatched[i]);
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  test("SuspenseResource never double-fetches while pending and drops stale settlements", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.oneof(
            fc.constant({ kind: "read" as const }),
            fc.constant({ kind: "preload" as const }),
            fc.constant({ kind: "invalidate" as const }),
            fc.record({ kind: fc.constant("resolve" as const), value: fc.integer({ min: 0, max: 100 }) }),
            fc.record({ kind: fc.constant("settleOldest" as const), ok: fc.boolean(), value: fc.integer({ min: 0, max: 100 }) }),
            fc.record({ kind: fc.constant("settleNewest" as const), ok: fc.boolean(), value: fc.integer({ min: 0, max: 100 }) }),
          ),
          { minLength: 1, maxLength: 30 },
        ),
        async (ops) => {
          interface Deferred {
            id: number;
            resolve: (v: number) => void;
            reject: (e: Error) => void;
          }
          const inFlight: Deferred[] = [];
          let loaderCalls = 0;
          let activeLoadId: number | null = null;
          type ModelState =
            | { status: "idle" }
            | { status: "pending"; id: number }
            | { status: "ready"; value: number }
            | { status: "error" };
          let modelState: ModelState = { status: "idle" };
          const getModelState = (): ModelState => modelState;

          const resource = new SuspenseResource<number>(() => {
            // Loader must NEVER be invoked while the resource is already pending!
            expect(modelState.status).not.toBe("pending");
            const id = ++loaderCalls;
            return new Promise<number>((resolve, reject) => {
              inFlight.push({ id, resolve, reject });
              activeLoadId = id;
            });
          });

          const settle = async (d: Deferred, ok: boolean, value: number) => {
            if (ok) d.resolve(value);
            else d.reject(new Error(`fail-${d.id}`));
            if (modelState.status === "pending" && modelState.id === d.id) {
              modelState = ok ? { status: "ready", value } : { status: "error" };
            }
            // Flush microtasks so SuspenseResource's `.then` handler runs.
            await Promise.resolve();
            await Promise.resolve();
          };

          for (const op of ops) {
            const cur = getModelState();
            switch (op.kind) {
              case "read": {
                try {
                  const v = resource.read();
                  expect(cur.status).toBe("ready");
                  if (cur.status === "ready") expect(v).toBe(cur.value);
                } catch (thrown) {
                  if (cur.status === "idle") {
                    modelState = { status: "pending", id: activeLoadId! };
                    expect(typeof (thrown as PromiseLike<unknown>).then).toBe("function");
                  } else if (cur.status === "pending") {
                    expect(typeof (thrown as PromiseLike<unknown>).then).toBe("function");
                  } else if (cur.status === "error") {
                    expect(thrown).toBeInstanceOf(Error);
                  } else {
                    throw new Error(`Unexpected throw when ready: ${String(thrown)}`);
                  }
                }
                break;
              }
              case "preload": {
                const callsBefore = loaderCalls;
                void resource.preload();
                if (cur.status === "idle" || cur.status === "error") {
                  expect(loaderCalls).toBe(callsBefore + 1);
                  modelState = { status: "pending", id: activeLoadId! };
                } else {
                  // Must NOT start a duplicate load when already pending or ready.
                  expect(loaderCalls).toBe(callsBefore);
                }
                break;
              }
              case "invalidate": {
                resource.invalidate();
                modelState = { status: "idle" };
                break;
              }
              case "resolve": {
                resource.resolve(op.value);
                modelState = { status: "ready", value: op.value };
                break;
              }
              case "settleOldest": {
                const d = inFlight.shift();
                if (d) await settle(d, op.ok, op.value);
                break;
              }
              case "settleNewest": {
                const d = inFlight.pop();
                if (d) await settle(d, op.ok, op.value);
                break;
              }
            }
            expect(resource.status).toBe(modelState.status);
          }
        },
      ),
      { numRuns: 100 },
    );
  });
});
