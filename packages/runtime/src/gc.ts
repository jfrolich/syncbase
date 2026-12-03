/**
 * Garbage collection of an object store, one policy per resource.
 *
 * | resource          | what goes                                                                      | sweep                    |
 * | ----------------- | ------------------------------------------------------------------------------ | ------------------------ |
 * | `segments`        | unreferenced `segments/*.sbseg`                                                | `sweepOrphans`           |
 * | `manifests`       | unreferenced levels manifests `manifests/<id>.json`, and expired checkpoints   | `sweepOrphans`           |
 * | `index`           | unreferenced `index/*.sbidx` and index levels objects `manifests/idx-*.json`   | `sweepOrphans`           |
 * | `wal`             | epoch WAL files below the manifest epoch, and files past a seal                | `sweepEpochWalOrphans`   |
 * | `walSeals`        | 0-byte seals: of epochs below the manifest epoch, and of pruned bundle logs    | both WAL sweeps, `seals` |
 * | `deadNodeBundles` | bundles, recovered tails and the lease of a dead node (`walMode: "follower"`)  | `sweepDeadNodeBundles`   |
 * | `expiredLeases`   | lease records of dead nodes (`walMode: "epoch"`)                               | `sweepExpiredNodeLeases` |
 *
 * Every resource has its own `enabled`, `minAgeMs`, `intervalMs` and `dryRun`
 * (`GcResourcePolicy`). A dry run deletes nothing and reports the keys in
 * `wouldDelete`. `walSeals` is a dry run with a 7 day `minAgeMs` unless its
 * own policy says otherwise: a seal is what fences a process that was paused
 * instead of killed (see `WalSealSweepOptions`).
 *
 * The seals of a dead node's bundle log go in the sweep that removes the
 * last of that log, or in a later one that finds nothing else of the node.
 * A recovery stores a (mostly empty) tail for a pruned node again as long as
 * its seal is there, so on a cluster that keeps recovering workspaces only
 * the first case happens: sweep `walSeals` in the passes that sweep
 * `deadNodeBundles`, which resources with the same `intervalMs` do.
 *
 * `runGc` sweeps a store from outside a server: it needs no ownership, and
 * also reaches workspaces no replica has loaded. A server sweeps what it
 * owns with `sweepWorkspaceGc` and `sweepNodesGc`, on the timers of
 * `gcSchedule`.
 */

import { type DeadNodeBundleSweepOptions, sweepDeadNodeBundles } from "./follower-wal.ts";
import { sweepEpochWalOrphans } from "./epoch-wal.ts";
import { type OrphanKind, type OrphanSweepOptions, type OrphanSweepResult, sweepOrphans } from "./leveled-compaction.ts";
import { ObjectManifestStore } from "./manifest-v2.ts";
import { type ExpiredNodeLeaseSweepOptions, sweepExpiredNodeLeases } from "./node-lease-coordinator.ts";
import type { ObjectStoreLike } from "./object-store.ts";

// -----------------------------------------------------------------------------
// Policies
// -----------------------------------------------------------------------------

export const GC_RESOURCES = [
  "segments",
  "manifests",
  "index",
  "wal",
  "walSeals",
  "deadNodeBundles",
  "expiredLeases",
] as const;

export type GcResource = (typeof GC_RESOURCES)[number];

export interface GcResourcePolicy {
  /** `false`: the resource is never swept, not even by an explicit run. */
  enabled: boolean;
  /** Minimum age of an object before it is deleted. */
  minAgeMs: number;
  /** How often a server sweeps the resource on its own (0: only when asked). */
  intervalMs: number;
  /** Delete nothing: report in `wouldDelete` what a real sweep would delete. */
  dryRun: boolean;
}

export type GcPolicies = Record<GcResource, GcResourcePolicy>;
export type GcPolicyOverrides = Partial<Record<GcResource, Partial<GcResourcePolicy>>>;

/** Longer than a flush, compaction or takeover consolidation takes between uploading an object and naming it in the manifest. */
export const DEFAULT_GC_MIN_AGE_MS = 10 * 60_000;
export const DEFAULT_GC_INTERVAL_MS = 60_000;
/** Far above any pause a process comes back from. */
export const DEFAULT_WAL_SEAL_MIN_AGE_MS = 7 * 24 * 60 * 60_000;

const DEFAULT_POLICY: GcResourcePolicy = {
  enabled: true,
  minAgeMs: DEFAULT_GC_MIN_AGE_MS,
  intervalMs: DEFAULT_GC_INTERVAL_MS,
  dryRun: false,
};

export const DEFAULT_GC_POLICIES: GcPolicies = {
  segments: DEFAULT_POLICY,
  manifests: DEFAULT_POLICY,
  index: DEFAULT_POLICY,
  wal: DEFAULT_POLICY,
  walSeals: { ...DEFAULT_POLICY, minAgeMs: DEFAULT_WAL_SEAL_MIN_AGE_MS, dryRun: true },
  deadNodeBundles: DEFAULT_POLICY,
  expiredLeases: DEFAULT_POLICY,
};

/** Settings for every resource at once. A resource's own override wins over them. */
export interface GcBlanketOptions {
  /** `intervalMs` of every resource (0: no resource is swept on a timer). */
  intervalMs?: number;
  /** `minAgeMs` of every resource but `walSeals`, whose age is a safety margin of another order. */
  minAgeMs?: number;
  /** `dryRun` of every resource. `false` leaves `walSeals` as it is: only its own `dryRun: false` turns seal deletion on. */
  dryRun?: boolean;
}

function nonNegative(value: number, name: string): number {
  if (typeof value !== "number" || Number.isNaN(value)) throw new Error(`gc: ${name} must be a number`);
  return Math.max(0, value);
}

/**
 * The policy of every resource: its own entry in `overrides`, else `blanket`,
 * else `base` (default `DEFAULT_GC_POLICIES`). Throws on a resource or field
 * it does not know, so a misspelled override never silently changes nothing.
 */
export function resolveGcPolicies(
  overrides: GcPolicyOverrides = {},
  blanket: GcBlanketOptions = {},
  base: GcPolicies = DEFAULT_GC_POLICIES,
): GcPolicies {
  for (const name of Object.keys(overrides)) {
    if (!(GC_RESOURCES as readonly string[]).includes(name)) {
      throw new Error(`gc: unknown resource "${name}" (one of ${GC_RESOURCES.join(", ")})`);
    }
  }
  const policies = {} as GcPolicies;
  for (const resource of GC_RESOURCES) {
    const seals = resource === "walSeals";
    const own = overrides[resource] ?? {};
    for (const field of Object.keys(own)) {
      if (!(field in DEFAULT_POLICY)) throw new Error(`gc: unknown field "${resource}.${field}"`);
    }
    const blanketDryRun = blanket.dryRun === true || (blanket.dryRun === false && !seals) ? blanket.dryRun : undefined;
    policies[resource] = {
      enabled: own.enabled ?? base[resource].enabled,
      minAgeMs: nonNegative(own.minAgeMs ?? (seals ? undefined : blanket.minAgeMs) ?? base[resource].minAgeMs, `${resource}.minAgeMs`),
      intervalMs: nonNegative(own.intervalMs ?? blanket.intervalMs ?? base[resource].intervalMs, `${resource}.intervalMs`),
      dryRun: own.dryRun ?? blanketDryRun ?? base[resource].dryRun,
    };
  }
  return policies;
}

/**
 * The timers a server needs: one per distinct `intervalMs`, with the enabled
 * resources swept at that interval (shortest first). Resources sharing an
 * interval are swept in one pass, which lists each prefix once.
 */
export function gcSchedule(policies: GcPolicies): Array<{ intervalMs: number; resources: GcResource[] }> {
  const byInterval = new Map<number, GcResource[]>();
  for (const resource of GC_RESOURCES) {
    const { enabled, intervalMs } = policies[resource];
    if (!enabled || intervalMs <= 0) continue;
    byInterval.set(intervalMs, [...(byInterval.get(intervalMs) ?? []), resource]);
  }
  return Array.from(byInterval, ([intervalMs, resources]) => ({ intervalMs, resources })).sort(
    (a, b) => a.intervalMs - b.intervalMs,
  );
}

// -----------------------------------------------------------------------------
// Report
// -----------------------------------------------------------------------------

export interface GcResourceReport {
  /** Keys deleted. */
  deleted: string[];
  /** Keys a dry run found and left in the store. */
  wouldDelete: string[];
}

export interface GcReport {
  resources: Record<GcResource, GcResourceReport>;
  /** `walMode: "follower"`: dead node ids whose bundle logs were pruned. */
  prunedDeadNodes: string[];
  /** Sweeps that failed; the others still ran. */
  errors: Array<{ scope: string; message: string }>;
}

export function emptyGcReport(): GcReport {
  const resources = {} as GcReport["resources"];
  for (const resource of GC_RESOURCES) resources[resource] = { deleted: [], wouldDelete: [] };
  return { resources, prunedDeadNodes: [], errors: [] };
}

function record(report: GcReport, resource: GcResource, swept: { deleted: string[]; wouldDelete: string[] }): void {
  report.resources[resource].deleted.push(...swept.deleted);
  report.resources[resource].wouldDelete.push(...swept.wouldDelete);
}

// -----------------------------------------------------------------------------
// Sweeps
// -----------------------------------------------------------------------------

/** Where a cluster keeps its hot WAL, which decides what lives under `wal/` and `nodes/`. */
export type GcWalMode = "follower" | "epoch";

export interface GcSweepOptions {
  policies: GcPolicies;
  /** Sweep only these resources (default: all). A resource that is not `enabled` is never swept. */
  resources?: readonly GcResource[];
  /** Left out: the store holds no WAL (`wal`, `walSeals`, `deadNodeBundles` and `expiredLeases` have nothing to sweep). */
  walMode?: GcWalMode;
  /** Clock (default `Date.now()`). */
  nowMs?: number;
}

/** The policy of `resource` when this sweep covers it. */
function active(options: GcSweepOptions, resource: GcResource): GcResourcePolicy | null {
  const policy = options.policies[resource];
  return policy.enabled && (options.resources?.includes(resource) ?? true) ? policy : null;
}

/** Whether `sweepWorkspaceGc` has anything to do with these options. */
export function sweepsWorkspaces(options: GcSweepOptions): boolean {
  const resources: GcResource[] = ["segments", "manifests", "index"];
  if (options.walMode === "epoch") resources.push("wal", "walSeals");
  return resources.some((resource) => active(options, resource) !== null);
}

export interface GcWorkspaceSweepOptions extends GcSweepOptions {
  /** The manifest epoch, when the caller has it (default: read from `manifest.json`). */
  manifestEpoch?: number;
  /**
   * Run the orphan sweep of `segments`, `manifests` and `index`. Default:
   * `sweepOrphans` on the store as nobody in particular, which holds no
   * compactor epoch and so leaves the outputs of the manifest's compactor
   * alone. An owner passes `WorkspaceSequencer.sweepOrphans`: guarded by its
   * owner epoch, queued behind its own compactor (whose debris goes too),
   * and followed by a manifest refresh when a checkpoint left it.
   */
  sweepOrphans?: (options: Pick<OrphanSweepOptions, "kinds" | "nowMs">) => Promise<OrphanSweepResult>;
}

/**
 * Sweep one workspace prefix into `report`: `segments`, `manifests` (with
 * the expired checkpoints) and `index`, and with `walMode: "epoch"` also
 * `wal` and the `walSeals` of the workspace. Throws what the store throws.
 */
export async function sweepWorkspaceGc(
  store: ObjectStoreLike,
  workspaceKey: string,
  options: GcWorkspaceSweepOptions,
  report: GcReport,
): Promise<void> {
  const now = options.nowMs ?? Date.now();
  const kinds = {} as Record<OrphanKind, { graceMs: number; dryRun: boolean } | false>;
  for (const kind of ["segments", "manifests", "index"] as const) {
    const policy = active(options, kind);
    kinds[kind] = policy ? { graceMs: policy.minAgeMs, dryRun: policy.dryRun } : false;
  }
  if (Object.values(kinds).some(Boolean)) {
    const swept = await (options.sweepOrphans
      ? options.sweepOrphans({ kinds, nowMs: now })
      : sweepOrphans(store, workspaceKey, { kinds, nowMs: now }));
    for (const kind of ["segments", "manifests", "index"] as const) record(report, kind, swept.byKind[kind]);
  }

  const wal = active(options, "wal");
  const seals = active(options, "walSeals");
  if (options.walMode !== "epoch" || (!wal && !seals)) return;
  const manifestEpoch =
    options.manifestEpoch ?? (await new ObjectManifestStore(store, workspaceKey).load())?.manifest.epoch ?? 0;
  // Recovery reads epochs from the manifest epoch on. Before the first manifest there is nothing below it.
  if (manifestEpoch <= 0) return;
  const swept = await sweepEpochWalOrphans(store, workspaceKey, manifestEpoch, wal?.minAgeMs ?? 0, {
    now: () => now,
    files: wal !== null,
    dryRun: wal?.dryRun === true,
    ...(seals ? { seals: { minAgeMs: seals.minAgeMs, dryRun: seals.dryRun } } : {}),
  });
  record(report, "wal", swept);
  record(report, "walSeals", swept.seals);
}

export interface GcNodesSweepOptions extends GcSweepOptions {
  /** `walMode: "follower"`: the dead-node check of `sweepDeadNodeBundles` (default: lease expiry plus `deadNodeBundles.minAgeMs`). */
  isBundleNodeDead?: DeadNodeBundleSweepOptions["isNodeDead"];
  /** `walMode: "epoch"`: proof that a node with an expired lease is dead, as `sweepExpiredNodeLeases` takes it. */
  isLeaseNodeDead?: ExpiredNodeLeaseSweepOptions["isNodeDead"];
}

/**
 * Sweep `nodes/` into `report`. `walMode: "follower"`: `deadNodeBundles` (a
 * lease goes with its node's bundle log, so it is reported there too) and the
 * `walSeals` of logs that are pruned, now or earlier. `walMode: "epoch"`:
 * `expiredLeases`. Throws what the store throws.
 */
export async function sweepNodesGc(store: ObjectStoreLike, options: GcNodesSweepOptions, report: GcReport): Promise<void> {
  const now = options.nowMs ?? Date.now();
  if (options.walMode === "follower") {
    const logs = active(options, "deadNodeBundles");
    const seals = active(options, "walSeals");
    if (!logs && !seals) return;
    const swept = await sweepDeadNodeBundles(store, {
      now: () => now,
      logs: logs !== null,
      graceMs: logs?.minAgeMs ?? 0,
      dryRun: logs?.dryRun === true,
      // A node paused for longer than any grace must stay fenced when it wakes: its seals go by `walSeals` only.
      keepSeals: true,
      ...(seals ? { seals: { minAgeMs: seals.minAgeMs, dryRun: seals.dryRun } } : {}),
      ...(options.isBundleNodeDead ? { isNodeDead: options.isBundleNodeDead } : {}),
    });
    record(report, "deadNodeBundles", swept);
    record(report, "walSeals", swept.seals);
    report.prunedDeadNodes.push(...swept.prunedNodes);
  } else if (options.walMode === "epoch") {
    const leases = active(options, "expiredLeases");
    if (!leases) return;
    const swept = await sweepExpiredNodeLeases(store, {
      now: () => now,
      graceMs: leases.minAgeMs,
      dryRun: leases.dryRun,
      ...(options.isLeaseNodeDead ? { isNodeDead: options.isLeaseNodeDead } : {}),
    });
    record(report, "expiredLeases", swept);
  }
}

// -----------------------------------------------------------------------------
// Standalone runner
// -----------------------------------------------------------------------------

/**
 * Storage prefixes of every workspace (and workspace partition) under
 * `prefix`: the keys ending in `/manifest.json`, without that suffix. Lists
 * every object under `prefix`.
 */
export async function listWorkspaceKeys(store: ObjectStoreLike, prefix = ""): Promise<string[]> {
  const suffix = "/manifest.json";
  const keys: string[] = [];
  let startAfter: string | undefined;
  for (;;) {
    const page = await store.list({ prefix, ...(startAfter !== undefined ? { startAfter } : {}) });
    for (const { key } of page.objects) {
      if (key.endsWith(suffix)) keys.push(key.slice(0, -suffix.length));
    }
    if (!page.truncated || page.objects.length === 0) return keys;
    startAfter = page.nextCursor ?? page.objects[page.objects.length - 1]!.key;
  }
}

export interface RunGcOptions extends GcBlanketOptions {
  /** Per-resource settings; they win over `minAgeMs` and `dryRun`. */
  gc?: GcPolicyOverrides;
  /** WAL mode of the cluster the store belongs to. Left out: only `segments`, `manifests` and `index` are swept. */
  walMode?: GcWalMode;
  /** Sweep only these resources (default: every enabled one). */
  resources?: readonly GcResource[];
  /** Workspace storage prefixes to sweep (default: `listWorkspaceKeys(store)`, which lists the whole store). */
  workspaceKeys?: readonly string[];
  nowMs?: number;
}

/**
 * Sweep a whole object store once, from outside any server, and report per
 * resource what was deleted and what a dry run would delete. `intervalMs` of
 * a policy means nothing here: the caller decides when to run.
 *
 * Nothing but `minAgeMs` tells this sweep that a running server is about to
 * name an object it has just uploaded (a server waits for its own flushes
 * and compactions before it sweeps). Next to a running cluster, `minAgeMs`
 * of `segments`, `manifests` and `index` has to be longer than the longest
 * consolidation: an output deleted before its manifest swap is data lost.
 * The outputs of a compactor that claimed the workspace
 * (`manifest.compactorEpoch`) are safe whatever their age: this sweep holds
 * no compactor epoch, so it leaves them to that compactor or its successor.
 *
 * Expired checkpoints leave the manifests here as in any sweep of
 * `manifests`: one CAS swap that changes nothing else. A dry run swaps
 * nothing.
 */
export async function runGc(store: ObjectStoreLike, options: RunGcOptions = {}): Promise<GcReport> {
  const report = emptyGcReport();
  const sweep: GcSweepOptions = {
    policies: resolveGcPolicies(options.gc, options),
    ...(options.resources ? { resources: options.resources } : {}),
    ...(options.walMode ? { walMode: options.walMode } : {}),
    nowMs: options.nowMs ?? Date.now(),
  };
  const failed = (scope: string, err: unknown) => {
    report.errors.push({ scope, message: err instanceof Error ? err.message : String(err) });
  };

  if (sweepsWorkspaces(sweep)) {
    let workspaceKeys: readonly string[] = [];
    try {
      workspaceKeys = options.workspaceKeys ?? (await listWorkspaceKeys(store));
    } catch (err) {
      failed("workspaces", err);
    }
    for (const workspaceKey of workspaceKeys) {
      try {
        await sweepWorkspaceGc(store, workspaceKey, sweep, report);
      } catch (err) {
        failed(workspaceKey, err);
      }
    }
  }
  try {
    await sweepNodesGc(store, sweep, report);
  } catch (err) {
    failed("nodes/", err);
  }
  return report;
}
