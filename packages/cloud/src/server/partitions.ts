import { hashPartitionResolver, syncGroupPartitionResolver, modelPartitionResolver, type PartitionResolver } from "@syncbase/cf";
import { z } from "zod";
import { identifier, label } from "../shared/schema.ts";
import type { PartitionConfig, QuerySpec, SchemaDescriptor } from "../shared/types.ts";
import { check } from "./http.ts";

export const partition = label.refine(s => !(s in Object.prototype) && s !== "." && s !== ".." && encodeURIComponent(s).length <= 600);
const configSchema = z.discriminatedUnion("strategy", [
  z.strictObject({ strategy: z.literal("single") }),
  z.strictObject({ strategy: z.literal("hash"), shardCount: z.int().min(1).max(128) }),
  z.strictObject({ strategy: z.literal("syncGroup"), modelOverrides: z.record(identifier, partition).optional() }),
  z.strictObject({ strategy: z.literal("model"), mapping: z.record(identifier, partition) }),
  z.strictObject({ strategy: z.literal("field"), fields: z.record(identifier, identifier) }),
]);
export function parsePartitions(input: unknown, schema: SchemaDescriptor): PartitionConfig {
  const config = configSchema.parse(input);
  const map = config.strategy === "field" ? config.fields : config.strategy === "model" ? config.mapping : config.strategy === "syncGroup" ? config.modelOverrides : {};
  for (const [name, key] of Object.entries(map ?? {})) {
    const model = schema.models[name];
    check(model, 400, "Unknown partition model");
    if (config.strategy === "field") check(model.fields.some(f => f.name === key && ["string", "boolean", "number"].includes(f.fieldType)), 400, "Expected a scalar partition field");
  }
  return config;
}

/** Dynamic owner records live on the fanout shard selected at first write. */
export function fanoutShardsChanged(config: PartitionConfig, current = 4, next?: number) {
  if (next === undefined || next === current) return false;
  check(config.strategy !== "field" && config.strategy !== "syncGroup", 409,
    "Cannot change fanoutShards with dynamic partition ownership");
  return true;
}

function fieldId(key: string, value: unknown) {
  check(["string", "boolean", "number"].includes(typeof value) && String(value).length <= 128, 400, "Missing partition field");
  const pid = `${key}:${JSON.stringify(value)}`;
  check(encodeURIComponent(pid).length <= 600, 400, "Partition field is too long");
  return pid;
}

/** Only prune when all matches have one immutable owner. A disjunction or
 * a group filter may span multiple owners even if it mentions one session. */
export function queryPartition(config: PartitionConfig, { model, filter }: QuerySpec) {
  if (config.strategy === "model") return config.mapping[model] ?? "core";
  if (config.strategy === "syncGroup") return config.modelOverrides?.[model];
  if (config.strategy !== "field") return;
  const key = config.fields[model];
  if (!key) return "core";
  const clauses = filter?.type === "and" && Array.isArray(filter.clauses) ? filter.clauses : [filter];
  for (const clause of clauses) {
    if (clause?.type === "eq" && clause.field === key && clause.value != null) return fieldId(key, clause.value);
  }
}

export function fieldPartitionResolver(fields: Record<string, string>, active: string[] = []): PartitionResolver {
  return {
    resolveOp(op) {
      const key = fields[op.model];
      if (!key) return "core";
      return fieldId(key, "fields" in op ? op.fields[key] : undefined);
    },
    partitionsForUser: () => active,
  };
}
export function resolver(config: PartitionConfig, active: string[] = []): PartitionResolver {
  switch (config.strategy) {
    case "single": return modelPartitionResolver({}, "");
    case "model": return modelPartitionResolver(config.mapping);
    case "hash": return hashPartitionResolver(config.shardCount);
    case "syncGroup": return syncGroupPartitionResolver(config);
    case "field": return fieldPartitionResolver(config.fields, active);
  }
}
