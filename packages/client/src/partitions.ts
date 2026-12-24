import type { MutationOp } from "./types.ts";

/**
 * Strategy mapping mutations and users to owning workspace partition IDs.
 * Each partition gets its own independent Sequencer DO, SQLite WAL, R2 prefix,
 * and compaction loop so workspace write throughput scales linearly with shards.
 */
export interface PartitionResolver {
  /**
   * The models whose partition follows from `(model, id)` alone (`true`: all of them). Every
   * write to another model names its partition (`MutationOp.partition`).
   */
  readonly fixedByKey?: boolean | readonly string[];
  /** Determine the owning partition ID for a mutation. */
  resolveOp(op: MutationOp, userSyncGroups: readonly string[]): string;
  /** Return all partition IDs that may contain rows visible to a user. */
  partitionsForUser(userSyncGroups: readonly string[]): string[];
}

/**
 * Partition by owning sync group (e.g. `team:eng`, `project:alpha`), with optional
 * per-model overrides (e.g. routing high-churn `AgentEvent` logs to a dedicated shard).
 */
export function syncGroupPartitionResolver(options?: {
  defaultPartition?: string;
  modelOverrides?: Record<string, string>;
}): PartitionResolver {
  const defaultPartition = options?.defaultPartition ?? "default";
  const modelOverrides = options?.modelOverrides ?? {};
  const overrideValues = Array.from(new Set(Object.values(modelOverrides)));

  return {
    fixedByKey: Object.keys(modelOverrides),
    resolveOp(op, userSyncGroups) {
      const modelOverride = modelOverrides[op.model];
      if (modelOverride) return modelOverride;
      const opGroups =
        "syncGroups" in op && Array.isArray(op.syncGroups) ? op.syncGroups : [];
      if (opGroups.length > 0) return opGroups[0]!;
      if (userSyncGroups.length > 0) return userSyncGroups[0]!;
      return defaultPartition;
    },
    partitionsForUser(userSyncGroups) {
      const set = new Set<string>(overrideValues);
      if (userSyncGroups.length === 0) {
        set.add(defaultPartition);
      } else {
        for (const g of userSyncGroups) set.add(g);
      }
      return Array.from(set);
    },
  };
}

/**
 * Partition deterministically into `shardCount` shards by FNV-1a hashing `(model, id)`.
 */
export function hashPartitionResolver(
  shardCount: number,
  options?: { prefix?: string },
): PartitionResolver {
  const count = Math.max(1, shardCount);
  const prefix = options?.prefix ?? "p";
  const allShards = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);

  return {
    fixedByKey: true,
    resolveOp(op) {
      const key = `${op.model}\x1f${op.id}`;
      let hash = 2166136261;
      for (let i = 0; i < key.length; i++) {
        hash ^= key.charCodeAt(i);
        hash = Math.imul(hash, 16777619) >>> 0;
      }
      return `${prefix}-${hash % count}`;
    },
    partitionsForUser() {
      return [...allShards];
    },
  };
}

/**
 * Partition by model name (e.g. isolating high-churn event/message models onto
 * dedicated Sequencer DOs while keeping core metadata models together).
 */
export function modelPartitionResolver(
  mapping: Record<string, string>,
  defaultPartition = "core",
): PartitionResolver {
  const all = Array.from(new Set([defaultPartition, ...Object.values(mapping)]));
  return {
    fixedByKey: true,
    resolveOp(op) {
      return mapping[op.model] ?? defaultPartition;
    },
    partitionsForUser() {
      return [...all];
    },
  };
}

/** Whether a write to `model` must name its partition. */
export function isPartitioned(resolver: PartitionResolver, model: string): boolean {
  const { fixedByKey } = resolver;
  return fixedByKey !== true && !(fixedByKey && fixedByKey.includes(model));
}

/** Why a caller in `groups` may not write `model` to `partition`. */
export function partitionAccessError(resolver: PartitionResolver, model: string, partition: string | undefined,
  groups: readonly string[]): string | undefined {
  if (typeof partition !== "string") return `partition_required: a write to '${model}' must name its partition`;
  if (!resolver.partitionsForUser(groups).includes(partition)) return `forbidden: no access to partition '${partition}'`;
}
