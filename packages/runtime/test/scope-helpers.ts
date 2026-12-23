import type { SchemaDescriptor } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { createWasmSegmentCodec, type SearchProjectionEvent } from "../src/index.ts";
import { schema } from "./phase3-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const base = schema.models.Issue!;
export const scoped: SchemaDescriptor = { models: {
  Team: { ...base, name: "Team" },
  Issue: { ...base, loadStrategy: "partial", scope: { kind: "session", parent: "Team", foreignKey: "teamId" } },
  Doc: { ...base, name: "Doc", syncMode: "query-only", loadStrategy: "explicit" },
} };
export const acl = { aclSeq: 1, syncGroups: ["team:a"] };
export const common = { workspaceId: "org", schema: scoped, segmentCodec: createWasmSegmentCodec(await loadSyncbaseWasm()) };
export const targets = new Map([["session", [{ model: "Doc", scopeIdField: "teamId" }]]]);
export const source = { workspaceId: "org", scopeKey: "session:eng", emittedAtMs: 1 };
export function docs(seq: number, n = 1, teamId = "eng", aclSeq = 1): Extract<SearchProjectionEvent, { kind: "upsert" }> {
  return { ...source, scopeKey: `session:${teamId}`, kind: "upsert", sourceSeq: seq, aclSeq, scopeSyncGroups: [`team:${aclSeq}`],
    upserts: Array.from({ length: n }, (_, i) => ({ model: "Doc", id: rid(`${teamId}-${i}`), fields: { teamId, title: String(seq) } })), deletes: [] };
}
