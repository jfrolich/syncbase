#!/usr/bin/env bun
/**
 * Explicit runner for TypeScript property-based, fuzz, randomized simulation,
 * and exhaustive crash-consistency suites (`*.fuzz.ts`).
 *
 * Usage:
 *   bun run test:fuzz:ts                  # run all *.fuzz.ts files
 *   bun run test:fuzz:ts network-sim      # run matching *.fuzz.ts files
 *   bun run test:fuzz:ts '!network-sim'   # run all others
 *   SYNCBASE_ENGINE=rust bun run test:fuzz:ts   # on the Rust engine
 */

import { Glob } from "bun";
import { engineEnv } from "./rust-engine.ts";

const filters = process.argv.slice(2);
const all = [...new Glob("{packages,examples}/**/*.fuzz.{ts,tsx}").scanSync(".")].sort();
const selected =
  filters.length === 0
    ? all
    : all.filter((file) => filters.some((f) => f.startsWith("!") ? !file.includes(f.slice(1)) : file.includes(f)));

if (selected.length === 0) {
  console.error(`No *.fuzz.ts files matched: ${filters.join(", ")}`);
  process.exit(1);
}

console.log(`Running ${selected.length} fuzz/property/simulation file(s):`);
for (const file of selected) console.log(`  - ${file}`);

// Prefix with `./` so Bun treats each argument as an explicit file path rather than a filter regex.
const proc = Bun.spawn([process.execPath, "test", ...selected.map((f) => `./${f}`)], {
  env: engineEnv(),
  stdin: "inherit",
  stdout: "inherit",
  stderr: "inherit",
});
process.exit(await proc.exited);
