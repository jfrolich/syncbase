import { describe, expect, test } from "bun:test";
import { FractionalOrderDoc, fractionalKeyBetween, fractionalKeysBetween } from "../src/index.ts";

const exact = { jitter: false };

describe("fractional indexes", () => {
  test("unjittered keys match rocicorp/fractional-indexing (shared with the Rust and Swift tests)", () => {
    const vectors: Array<[string | null, string | null, string]> = [
      [null, null, "a0"],
      [null, "a0", "Zz"],
      ["a0", null, "a1"],
      ["a0", "a1", "a0V"],
      ["a0V", "a1", "a0l"],
      ["Zz", "a01", "a0"],
      [null, "Y00", "Xzzz"],
      ["bzz", null, "c000"],
      ["a0", "a0G", "a08"],
      ["b125", "b129", "b127"],
      ["zzzzzzzzzzzzzzzzzzzzzzzzzzz", null, "zzzzzzzzzzzzzzzzzzzzzzzzzzzV"],
    ];
    for (const [a, b, want] of vectors) expect([a, b, fractionalKeyBetween(a, b, exact)]).toEqual([a, b, want]);
    expect(fractionalKeysBetween("a0", "a1", 2, exact)).toEqual(["a0G", "a0V"]);
    expect(fractionalKeysBetween(null, "a0", 2, exact)).toEqual(["Zy", "Zz"]);
    for (const [a, b] of [["a1", "a0"], ["a1", "a1"], ["a00", null], ["V", null], [null, "A00000000000000000000000000"]] as const) {
      expect(() => fractionalKeyBetween(a, b)).toThrow();
    }
  });

  test("jittered keys land strictly between their neighbours and stay short at the ends", () => {
    const keys: string[] = [];
    for (let i = 0; i < 300; i++) {
      const slot = [keys.length, 0, Math.floor(keys.length / 3)][i % 3]!;
      keys.splice(slot, 0, fractionalKeyBetween(keys[slot - 1] ?? null, keys[slot] ?? null));
    }
    expect(keys.every((k, i) => i === 0 || keys[i - 1]! < k)).toBe(true);
    // Appending steps the integer part: the old digit walk grew a character every ~6 appends.
    let last: string | null = null;
    for (let i = 0; i < 1000; i++) last = fractionalKeyBetween(last, null);
    expect(last!.length).toBeLessThanOrEqual(8);
    const batch = fractionalKeysBetween("a5", "a6", 50);
    expect(batch.every((k, i) => "a5" < k && k < "a6" && (i === 0 || batch[i - 1]! < k))).toBe(true);
  });

  test("FractionalOrderDoc moves keep a strict order", () => {
    const doc = new FractionalOrderDoc();
    doc.moveBetween("a", null, null, 1);
    doc.moveBetween("c", "a", null, 2);
    doc.moveBetween("b", "a", "c", 3);
    doc.moveBetween("z", null, "a", 4);
    expect(doc.orderedIds()).toEqual(["z", "a", "b", "c"]);
  });
});
