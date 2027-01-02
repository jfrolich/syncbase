#!/usr/bin/env bun
/**
 * Fast critical-path TypeScript/Bun test runner.
 *
 * - With arguments, forwards directly to `bun test ...args`.
 * - Without arguments, discovers every `*.test.{ts,tsx}` under `packages/` and
 *   `examples/` (excluding explicit `*.fuzz.ts` suites) and runs them across
 *   affinity-grouped concurrent `bun test` workers so heavy runtimes (`react`,
 *   `tsrs`, cluster harnesses) are loaded once per group rather than duplicated
 *   across every worker.
 * - `SYNCBASE_ENGINE=rust` runs either on the Rust engine.
 */

import { Glob } from "bun";
import os from "node:os";
import { engineEnv } from "./rust-engine.ts";

const extraArgs = process.argv.slice(2);
if (extraArgs.length > 0) {
  const proc = Bun.spawn([process.execPath, "test", ...extraArgs], {
    env: engineEnv(),
    stdin: "inherit",
    stdout: "inherit",
    stderr: "inherit",
  });
  process.exit(await proc.exited);
}

// Time of each file inside a full run on 2 cores. Files not listed count as 60.
const WEIGHT_MS: Record<string, number> = {
  "packages/node/test/cluster.test.ts": 2470,
  "packages/node/test/subscriptions.test.ts": 1290,
  "packages/node/test/standalone.test.ts": 1100,
  "packages/runtime/test/search-index-server.test.ts": 1400,
  "packages/runtime/test/leveled-compaction.test.ts": 1230,
  "packages/node/test/cluster-s3.test.ts": 1170,
  "packages/node/test/cluster-epoch.test.ts": 1130,
  "packages/runtime/test/edge-read-concurrency.test.ts": 1100,
  "packages/runtime/test/row-read-through.test.ts": 1000,
  "packages/cli/test/serve.test.ts": 990,
  "packages/node/test/compaction-worker.test.ts": 890,
  "packages/runtime/test/query-engine-e2e.test.ts": 820,
  "packages/client/test/remote-first.test.ts": 770,
  "packages/runtime/test/workspace-compactor.test.ts": 640,
  "packages/runtime/test/search-index-host.test.ts": 630,
  "packages/runtime/test/manifest-and-packs.test.ts": 620,
  "packages/client/test/host-sync.test.ts": 600,
  "packages/client/test/state-machines.test.ts": 530,
  "packages/schema/test/ts-parser-lockfile.test.ts": 470,
  "packages/node/test/cluster-scopes.test.ts": 460,
  "packages/react/test/flicker.test.tsx": 430,
  "packages/node/test/outbox.test.ts": 430,
  "packages/client/test/cache.test.ts": 430,
  "packages/runtime/test/partitions.test.ts": 340,
  "packages/runtime/test/migrations-e2e.test.ts": 310,
  "packages/react/test/react.test.tsx": 310,
  "packages/runtime/test/speculative-relay.test.ts": 310,
  "packages/runtime/test/shared-worker.test.ts": 290,
  "packages/runtime/test/store-conformance.test.ts": 280,
  "packages/runtime/test/search-projection.test.ts": 250,
};

// Keep files that share heavy imports (`tsrs` in cli+schema, `react-dom` in react,
// HTTP cluster harness in node) in the same affinity group so each worker avoids
// paying duplicate startup and JIT cost.
function affinityGroup(file: string): string {
  if (file.startsWith("packages/cli/") || file.startsWith("packages/schema/")) return "cli-schema";
  if (file.startsWith("packages/react/") || file.startsWith("packages/react-native/")) return "react";
  if (file.endsWith("/cluster-epoch.test.ts") || file.endsWith("/cluster-s3.test.ts")) return "cluster-io";
  if (file.startsWith("packages/node/")) return "node";
  if (file.startsWith("packages/cf/")) return "cf";
  if (file.startsWith("packages/client/")) return "client";
  if (file.startsWith("examples/")) return "examples";
  // Split packages/runtime into two balanced halves when >2 workers are available.
  if (file.startsWith("packages/runtime/")) {
    return file < "packages/runtime/test/row-" ? "runtime-a" : "runtime-b";
  }
  return "other";
}

const files = [...new Glob("{packages,examples}/**/*.test.{ts,tsx}").scanSync(".")].sort();
const groups = new Map<string, { load: number; files: string[] }>();
for (const file of files) {
  const key = affinityGroup(file);
  const g = groups.get(key) ?? { load: 0, files: [] };
  g.files.push(`./${file}`);
  g.load += WEIGHT_MS[file] ?? 60;
  groups.set(key, g);
}

// Overlap the cluster harness's network and filesystem waits with CPU-bound suites.
const workers = Math.min(os.availableParallelism() + 1, 4, groups.size);
const buckets: Array<{ load: number; files: string[] }> = Array.from({ length: workers }, () => ({ load: 0, files: [] }));
const orderedGroups = [...groups.values()].sort((a, b) => b.load - a.load);
for (const g of orderedGroups) {
  buckets.sort((a, b) => a.load - b.load);
  buckets[0]!.files.push(...g.files);
  buckets[0]!.load += g.load;
}

const started = performance.now();
const results = await Promise.all(
  buckets.map(async (bucket) => {
    const t0 = performance.now();
    const proc = Bun.spawn([process.execPath, "test", ...bucket.files], {
      // Short-lived workers spend more time compiling optimizing JS and Wasm tiers than running them.
      env: { BUN_JSC_useDFGJIT: "0", BUN_JSC_useOMGJIT: "0", ...engineEnv() },
      stdout: "pipe",
      stderr: "pipe",
    });
    const [code, stdout, stderr] = await Promise.all([
      proc.exited,
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
    ]);
    return { code, stdout, stderr, count: bucket.files.length, ms: performance.now() - t0 };
  }),
);

let pass = 0;
let skip = 0;
let fail = 0;
let failed = false;

for (const res of results) {
  const combined = `${res.stdout}\n${res.stderr}`;
  pass += Number(combined.match(/^\s*(\d+)\s+pass$/m)?.[1] ?? 0);
  skip += Number(combined.match(/^\s*(\d+)\s+skip$/m)?.[1] ?? 0);
  fail += Number(combined.match(/^\s*(\d+)\s+fail$/m)?.[1] ?? 0);
  if (res.code !== 0) {
    failed = true;
    if (res.stdout) process.stdout.write(res.stdout);
    if (res.stderr) process.stderr.write(res.stderr);
  }
}

const elapsedSec = (performance.now() - started) / 1000;
const elapsed = elapsedSec.toFixed(2);
console.log(
  `\nCritical-path TS tests (${workers} workers, ${files.length} files): ${pass} pass, ${skip} skip, ${fail} fail [${elapsed}s]`,
);
if (!failed && elapsedSec >= 10) {
  console.warn(
    `WARNING: Critical-path TS tests took ${elapsed}s (budget: < 10s). Trim slow fixtures/sleeps or move fuzz/sim tests to *.fuzz.ts.`,
  );
}

if (failed) process.exit(1);
