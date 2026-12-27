#!/usr/bin/env bun
/**
 * Explicit runner for Quint formal protocol specifications (`specs/syncbase.qnt`).
 * Kept outside the critical-path test loop and invoked via `bun run test:formal`.
 */

const MODULES = [
  "SequencerCompactor",
  "PartitionedRowMoves",
  "SingleOwnerFencing",
  "SearchIndexCompaction",
  "FanoutHibernationAndSync",
  "FollowerWalStore",
] as const;
const MAX_SAMPLES = process.env.QUINT_MAX_SAMPLES ?? "2000";
const MAX_STEPS = process.env.QUINT_MAX_STEPS ?? "25";

async function run(args: string[]): Promise<void> {
  console.log(`$ ${args.join(" ")}`);
  const proc = Bun.spawn(args, { stdin: "inherit", stdout: "inherit", stderr: "inherit" });
  const code = await proc.exited;
  if (code !== 0) process.exit(code);
}

await run(["bunx", "@informalsystems/quint", "typecheck", "specs/syncbase.qnt"]);
// `--backend=typescript` needs no download: that of the Rust one often hits GitHub's rate limit in CI.
await Promise.all(MODULES.map((mod) => run(["bunx", "@informalsystems/quint", "test", "--backend=typescript", `--main=${mod}`, "specs/syncbase.qnt"])));
await Promise.all(MODULES.map((mod) => run([
  "bunx",
  "@informalsystems/quint",
  "run",
  "--backend=typescript",
  "specs/syncbase.qnt",
  `--main=${mod}`,
  "--invariant=allInvariants",
  `--max-samples=${MAX_SAMPLES}`,
  `--max-steps=${MAX_STEPS}`,
  "--verbosity=1",
])));
await run([process.execPath, "test", "./packages/runtime/test/quint-conformance.formal.ts"]);

export {};
