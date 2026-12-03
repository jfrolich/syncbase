/**
 * `syncbase gc`: sweep an object store once, from outside any server.
 *
 * A dry run unless `--apply` is given, and WAL seals stay a dry run until
 * `--delete-wal-seals` is given too. Prints the report as JSON.
 */

import {
  DEFAULT_WAL_SEAL_MIN_AGE_MS,
  GC_RESOURCES,
  type GcPolicyOverrides,
  type GcReport,
  type GcResource,
  type GcWalMode,
  type KeyPrefixMode,
  runGc,
  workspaceStoragePrefix,
} from "@syncbase/runtime";
import { OBJECT_STORE_FLAGS, ServeUsageError, objectStoreFromFlags } from "./serve.ts";
import { parseFlags } from "./shared.ts";

/**
 * Minimum age of what `syncbase gc` deletes unless `--min-age-ms` says
 * otherwise. A server waits for its own flushes and compactions before it
 * sweeps and gets by with 10 minutes; a sweep from outside has only the age
 * of an object to go by, so it takes a day.
 */
export const GC_COMMAND_MIN_AGE_MS = 24 * 60 * 60_000;

export const GC_USAGE = [
  "Usage: syncbase gc (--s3-bucket <name> --s3-endpoint <url> ... | --object-dir <dir>) [flags]",
  "",
  "Sweeps the object store of a cluster once and prints, per resource, the keys it deleted",
  "and the keys it would delete. Without --apply nothing is deleted.",
  "Takes the --s3-* flags and environment variables of `syncbase serve`.",
  "",
  `  --only <resources>          comma-separated: ${GC_RESOURCES.join(", ")}`,
  "                              (default: all of them)",
  "  --workspace <ids>           comma-separated workspace ids (default: every workspace,",
  "                              found by listing the whole store). What lives under nodes/",
  "                              belongs to no workspace and is swept either way: see --only.",
  "  --key-prefix-mode plain|hashed   the mode `syncbase serve` runs with, for --workspace",
  "  --wal-mode follower|epoch   the mode `syncbase serve` runs with, default follower [SYNCBASE_WAL_MODE]",
  "  --min-age-ms <n>            only objects at least this old, default 86400000 (1 day).",
  "                              Must be longer than the longest compaction or reindex of a",
  "                              running cluster: a newer unreferenced object may be one",
  "                              a server is about to name in its manifest.",
  "  --apply                     delete, instead of reporting",
  "",
  "WAL seals (0-byte objects that fence a replica that was replaced):",
  "  --delete-wal-seals          with --apply: delete old seals too. Only when no replica",
  "                              process can come back after --wal-seal-min-age-ms.",
  "  --wal-seal-min-age-ms <n>   default 604800000 (7 days)",
  "",
  "Exits 0, or 1 when a sweep failed (the report lists it under `errors`).",
].join("\n");

const VALUE_FLAGS = new Set([
  ...OBJECT_STORE_FLAGS,
  "only",
  "workspace",
  "key-prefix-mode",
  "wal-mode",
  "min-age-ms",
  "wal-seal-min-age-ms",
]);
const BOOLEAN_FLAGS = new Set(["apply", "delete-wal-seals"]);

type Env = Record<string, string | undefined>;

export interface GcCommandReport extends GcReport {
  /** `"dry-run"`: nothing was deleted. */
  mode: "dry-run" | "applied";
  store: string;
  walMode: GcWalMode;
  minAgeMs: number;
  walSeals: { minAgeMs: number; dryRun: boolean };
}

function list(raw: string | undefined): string[] {
  return (raw ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

/** `syncbase gc`: returns the exit code. The report goes to `log` as JSON. */
export async function runGcCommand(
  argv: readonly string[],
  opts: { env?: Env; log?: (line: string) => void; logError?: (line: string) => void } = {},
): Promise<number> {
  const env = opts.env ?? process.env;
  const log = opts.log ?? ((line: string) => console.log(line));
  const logError = opts.logError ?? ((line: string) => console.error(line));
  try {
    const flags = parseFlags([...argv]);
    for (const [name, value] of Object.entries(flags)) {
      if (BOOLEAN_FLAGS.has(name)) {
        if (value !== "true") throw new ServeUsageError(`--${name} takes no value`);
        continue;
      }
      if (!VALUE_FLAGS.has(name)) throw new ServeUsageError(`unknown flag --${name}`);
      if (value === "true") throw new ServeUsageError(`--${name} needs a value`);
    }
    const int = (flag: string, fallback: number): number => {
      const raw = flags[flag];
      if (raw === undefined) return fallback;
      const n = Number(raw);
      if (!Number.isInteger(n) || n < 0) throw new ServeUsageError(`--${flag} must be a whole number, 0 or more (got "${raw}")`);
      return n;
    };
    const oneOf = <T extends string>(flag: string, raw: string | undefined, allowed: readonly T[]): T | undefined => {
      if (raw !== undefined && !allowed.includes(raw as T)) {
        throw new ServeUsageError(`--${flag} must be ${allowed.join(" or ")} (got "${raw}")`);
      }
      return raw as T | undefined;
    };

    const { store, label } = objectStoreFromFlags(flags, env);
    const walMode: GcWalMode =
      oneOf("wal-mode", flags["wal-mode"] || env.SYNCBASE_WAL_MODE || undefined, ["follower", "epoch"] as const) ?? "follower";
    const keyPrefixMode: KeyPrefixMode = oneOf("key-prefix-mode", flags["key-prefix-mode"], ["plain", "hashed"] as const) ?? "plain";
    const only = list(flags.only);
    for (const name of only) {
      if (!(GC_RESOURCES as readonly string[]).includes(name)) {
        throw new ServeUsageError(`--only: unknown resource "${name}" (one of ${GC_RESOURCES.join(", ")})`);
      }
    }
    const apply = flags.apply === "true";
    const deleteSeals = flags["delete-wal-seals"] === "true";
    if (deleteSeals && !apply) throw new ServeUsageError("--delete-wal-seals needs --apply");
    const minAgeMs = int("min-age-ms", GC_COMMAND_MIN_AGE_MS);
    const walSeals = { minAgeMs: int("wal-seal-min-age-ms", DEFAULT_WAL_SEAL_MIN_AGE_MS), dryRun: !deleteSeals };
    const gc: GcPolicyOverrides = { walSeals };
    const workspaces = list(flags.workspace);

    const report = await runGc(store, {
      gc,
      walMode,
      minAgeMs,
      dryRun: !apply,
      ...(only.length > 0 ? { resources: only as GcResource[] } : {}),
      ...(workspaces.length > 0
        ? { workspaceKeys: workspaces.map((id) => workspaceStoragePrefix(id, undefined, keyPrefixMode)) }
        : {}),
    });
    const out: GcCommandReport = { mode: apply ? "applied" : "dry-run", store: label, walMode, minAgeMs, walSeals, ...report };
    log(JSON.stringify(out, null, 2));
    for (const { scope, message } of report.errors) logError(`syncbase gc: error: ${scope}: ${message}`);
    return report.errors.length > 0 ? 1 : 0;
  } catch (err) {
    if (!(err instanceof ServeUsageError)) throw err;
    logError(`syncbase gc: ${err.message}\n\n${GC_USAGE}`);
    return 1;
  }
}
