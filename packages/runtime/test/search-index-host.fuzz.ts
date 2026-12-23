import { expect, test } from "bun:test";
import { checkTailReader } from "./search-index-host-helpers.ts";

for (const seed of [23, 7, 42, 31337]) {
  test(`a reader that keeps the tail indexed answers like brute force between writes and consolidations (seed ${seed})`, async () => {
    const { flushes, applied } = await checkTailReader(seed, 40);
    expect(flushes).toBeGreaterThan(2);
    expect(applied).toBeGreaterThan(5);
  });
}
