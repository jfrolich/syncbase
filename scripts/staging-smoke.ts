#!/usr/bin/env bun
/**
 * Live Cloudflare Staging E2E & Hibernation Smoke Runner
 *
 * Targets a deployed `examples/cloudflare` staging Worker (`wrangler.staging.jsonc`) via
 * `SYNCBASE_STAGING_URL` or the first CLI argument:
 *   1. Runs `examples/cloudflare/scripts/e2e.ts` (routing, multi-client sync, LWW merges,
 *      semantic commands, Yjs CRDTs, syncGroups authz + forged-write rejection, offline
 *      replay, cold R2+WAL bootstrap, presence, DO call-count & alarm audit, orchestrator
 *      agent, and `--test-hooks` room expiry + older-format recovery).
 *   2. Runs `examples/cloudflare/scripts/hibernation.ts` (proves real Cloudflare Fan-out
 *      DO hibernation eviction across an idle window and <1s wake-up with zero dropped
 *      WebSockets).
 */

import path from "node:path";

const baseUrl = (process.argv[2] ?? process.env.SYNCBASE_STAGING_URL ?? "").replace(/\/+$/, "");
const idleSeconds = process.env.SYNCBASE_HIBERNATION_IDLE_S ?? "35";
const withTestHooks = process.env.SYNCBASE_STAGING_TEST_HOOKS !== "0";

if (!baseUrl) {
  console.log("Skipping live Cloudflare staging smoke: SYNCBASE_STAGING_URL not set.");
  process.exit(0);
}

const repoRoot = path.resolve(import.meta.dir, "..");
const runStep = (label: string, args: string[]) => {
  console.log(`\n=== ${label} ===`);
  const proc = Bun.spawnSync(["bun", "run", ...args], {
    cwd: repoRoot,
    stdout: "inherit",
    stderr: "inherit",
  });
  if (proc.exitCode !== 0) {
    throw new Error(`${label} failed with exit code ${proc.exitCode}`);
  }
};

const e2eArgs = ["examples/cloudflare/scripts/e2e.ts", baseUrl];
if (withTestHooks) e2eArgs.push("--test-hooks");

runStep("Cloudflare staging E2E suite", e2eArgs);
runStep(`Cloudflare staging DO hibernation probe (${idleSeconds}s idle)`, [
  "examples/cloudflare/scripts/hibernation.ts",
  baseUrl,
  idleSeconds,
]);

console.log("\nAll live Cloudflare staging smoke checks passed.");
