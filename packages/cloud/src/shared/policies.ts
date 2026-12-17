import { z } from "zod";
import { identifier, label, workspaceId } from "./schema.ts";

export type Predicate =
  | { type: "allowAll" | "denyAll" | "requireAuth" }
  | { type: "requireRole"; role: string }
  | { type: "requireSyncGroup"; group: string }
  | { type: "ownerFieldEqualsUser" | "fieldImmutable"; field: string }
  | { type: "fieldEquals"; field: string; value: string | number | boolean | null }
  | { type: "all" | "any"; rules: Predicate[] };
const predicate: z.ZodType<Predicate> = z.lazy(() => z.union([
  z.strictObject({ type: z.enum(["allowAll", "denyAll", "requireAuth"]) }),
  z.strictObject({ type: z.literal("requireRole"), role: label }),
  z.strictObject({ type: z.literal("requireSyncGroup"), group: label }),
  z.strictObject({ type: z.enum(["ownerFieldEqualsUser", "fieldImmutable"]), field: identifier }),
  z.strictObject({ type: z.literal("fieldEquals"), field: identifier, value: z.union([z.string(), z.number(), z.boolean(), z.null()]) }),
  z.strictObject({ type: z.enum(["all", "any"]), rules: z.array(predicate).min(1).max(64) }),
]));
const operation = z.enum(["put", "patch", "delete", "crdt", "command"]);
export const policySchema = z.record(identifier, z.strictObject({
  enforceSyncGroups: z.boolean().default(true), rules: z.partialRecord(operation, predicate),
}));
export type Policies = z.infer<typeof policySchema>;
export type PolicyOperation = z.infer<typeof operation>;
const fields = z.record(identifier, z.unknown());
export const simulationSchema = z.object({
  workspaceId, userId: label.nullable(), roles: z.array(label).default([]), syncGroups: z.array(label).default([]),
  model: identifier, op: operation, existingRow: z.object({ fields, syncGroups: z.array(label) }).nullish(),
  proposedFields: fields.optional(), proposedSyncGroups: z.array(label).optional(),
});
export type Simulation = z.infer<typeof simulationSchema>;
export interface Verdict {
  allowed: boolean;
  reason: string;
  trace: { predicate: string; allowed: boolean; path: string }[];
}

/** The simulator and commit hook take the same scalar view of a row. */
export function evaluatePolicy(policies: Policies, input: Simulation, prefixes: string[] = []): Verdict {
  const trace: Verdict["trace"] = [];
  const { userId, roles, syncGroups, model, op, existingRow, proposedFields, proposedSyncGroups } = input;
  const policy = policies[model];
  const record = (predicate: string, allowed: boolean, path: string) => {
    trace.push({ predicate, allowed, path });
    return allowed;
  };
  const old = existingRow?.fields ?? {};
  function test(rule: Predicate, path: string): boolean {
    const key = "field" in rule ? rule.field : "";
    const value = Object.hasOwn(proposedFields ?? {}, key) ? proposedFields![key] : old[key];
    let ok: boolean;
    switch (rule.type) {
      case "allowAll": ok = true; break;
      case "denyAll": ok = false; break;
      case "requireAuth": ok = !!userId; break;
      case "requireRole": ok = roles.includes(rule.role); break;
      case "requireSyncGroup": ok = syncGroups.includes(rule.group); break;
      case "ownerFieldEqualsUser": ok = !!userId && (!existingRow || old[key] === userId) && value === userId; break;
      case "fieldEquals": ok = value === rule.value; break;
      case "fieldImmutable": ok = !existingRow || JSON.stringify(old[key]) === JSON.stringify(value); break;
      case "any": case "all": {
        const results = rule.rules.map((r, i) => test(r, `${path}.${i}`));
        ok = rule.type === "any" ? results.some(Boolean) : results.every(Boolean);
      }
    }
    return record(rule.type, ok, path);
  }
  // The engine always checks membership. The stricter default also prevents
  // turning a restricted row into a workspace-public row by clearing groups.
  const previous = existingRow?.syncGroups ?? [];
  const access = (!previous.length || previous.some(g => syncGroups.includes(g))) &&
    (!proposedSyncGroups || proposedSyncGroups.every(g => syncGroups.includes(g) && (!prefixes.length || prefixes.some(p => g.startsWith(p))))) &&
    (policy?.enforceSyncGroups === false || proposedSyncGroups?.length !== 0 || (!previous.length && !prefixes.length));
  record("syncGroups", access, "groups");
  const allowed = test(policy?.rules[op] ?? { type: "requireAuth" }, op) && access;
  return { allowed, reason: allowed ? "Allowed" : `Forbidden: ${!access ? "sync groups" : op + " policy"}`, trace };
}
