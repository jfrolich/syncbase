import { describe, expect, test } from "bun:test";
import { entry, uniqueTag } from "./phase3-helpers.ts";
import { checkRoot, randomOp, rng } from "./search-index-helpers.ts";
import {
  GROUPS,
  compactorOn,
  hookedStore,
  liveTitles,
  manifestOf,
  owner,
  schema,
  sqlWriter,
  unreferenced,
  wasm,
  workspace,
} from "./workspace-compactor-helpers.ts";

describe("a compactor racing the writer (randomized)", () => {
  const coverage = new Map<string, number>();
  const count = (what: string) => coverage.set(what, (coverage.get(what) ?? 0) + 1);

  for (const seed of [3, 11, 77, 2027, 9001]) {
    test(`randomized: consolidations and owner takeovers land inside row and index steps (seed ${seed})`, async () => {
      const r = rng(seed);
      const w = workspace();
      // The same commits on one owner that never compacts: what the rows must be.
      // (Tombstones stay for the default 30 days in both, so both judge every write alike.)
      const reference = workspace();
      const referenceSeq = sqlWriter({ ...reference, ws: w.ws });

      let ownerEpoch = 0;
      const open = () => owner(w, ++ownerEpoch);
      let seq = open();
      const hooked = hookedStore(w);
      const compactor = compactorOn(w, hooked.store, {
        compaction: { l0FanIn: 3, maxSegmentBytes: 4 * 1024, levelSizeMultiplier: 2 },
        indexCompaction: { fanIn: 3, maxFileBytes: 2 * 1024 },
      });

      const commit = async () => {
        const ops = Array.from({ length: 1 + r.int(6) }, () => randomOp(r, 40, GROUPS));
        const batch = entry(uniqueTag(`s${seed}`), ops, GROUPS);
        await seq.commitBatch(batch);
        await referenceSeq.commitBatch(batch);
      };
      /** What the writer does between (and inside) compaction steps. `consolidate`: change the manifest for sure. */
      const writerStep = async (consolidate: boolean): Promise<string> => {
        await commit();
        if (r.next() < 0.25) {
          // The owner dies with acknowledged writes in its WAL; the next one recovers and consolidates them.
          seq = open();
          await seq.ensureInitialized();
          return "takeover";
        }
        if (consolidate || r.next() < 0.7) {
          await seq.flushL0ToR2();
          return "consolidation";
        }
        return "commit";
      };

      for (let step = 0; step < 30; step++) {
        const at = `seed ${seed} step ${step}`;
        for (let i = 1 + r.int(3); i > 0; i--) await writerStep(false);

        // The writer moves the manifest while the compactor is between upload and swap, at most twice in a row.
        let inARow = 0;
        const during: string[] = [];
        hooked.hook.beforeSwap = async () => {
          if (inARow >= 2 || r.next() < 0.3) {
            inARow = 0;
            return;
          }
          inARow++;
          during.push(await writerStep(true));
        };
        const force = r.next() < 0.3;
        const ran = await compactor.compact({ force });
        hooked.hook.beforeSwap = null;

        for (const [name, results] of [["row", ran.rows], ["index", ran.index]] as const) {
          for (const res of results) {
            expect(res.status, `${at}: ${name} step after ${during.join(", ")}`).toBe("compacted");
            if (res.swapAttempts > 1) count(`${name}-step-rebased`);
            count(`${name}-${"kind" in res ? res.kind : res.migration ? "migration" : `l${res.sourceLevel}`}`);
          }
        }
        for (const what of during) count(`${what}-during-step`);

        const manifest = await manifestOf(w);
        // One claim for the whole run, whatever the owners did.
        expect(manifest.compactorEpoch, at).toBe(1);
        expect(manifest.epoch, at).toBeLessThanOrEqual(ownerEpoch);
        try {
          await checkRoot(wasm, w.store, w.prefix, schema, 1);
        } catch (err) {
          throw new Error(`${at} after ${during.join(", ")}: ${(err as Error).message}`);
        }
      }

      await seq.flushL0ToR2();
      await referenceSeq.flushL0ToR2();
      const last = await compactor.compact({ force: true });
      expect([...last.rows, ...last.index].every((res) => res.status === "compacted")).toBe(true);
      expect(compactor.fenced).toBe(false);
      expect(compactor.compactorEpoch).toBe(1);
      const end = await manifestOf(w);
      expect(end).toMatchObject({ compactorEpoch: 1, epoch: ownerEpoch, l0: [] });
      expect(end.flushedSeq).toBe(referenceSeq.manifestV2!.flushedSeq);
      expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
      expect(await liveTitles(w.store, w.ws)).toEqual(await liveTitles(reference.store, w.ws));
      // The owner accepts and rejects writes over the layout it never wrote exactly as the reference does.
      await commit();
      expect(seq.manifest.headSeq).toBe(referenceSeq.manifest.headSeq);
      await compactor.sweepOrphans({ graceMs: 0 });
      expect(await unreferenced(w)).toEqual([]);
    });
  }

  test("the randomized runs rebased row and index steps over consolidations and takeovers", () => {
    for (const what of [
      "row-step-rebased",
      "index-step-rebased",
      "consolidation-during-step",
      "takeover-during-step",
      "row-l0",
      "row-l1",
      "index-merge",
      "index-force",
    ]) {
      expect(coverage.get(what) ?? 0, what).toBeGreaterThan(0);
    }
  });
});
