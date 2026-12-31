import {
  CONTROL_SCHEMA, CONTROL_SCHEMA_VERSION, CONTROL_WORKSPACE_ID, controlRowId, controlSnapshotToRows,
  type ControlRow, type ControlSnapshotPayload,
} from "../shared/control-schema.ts";
import type { MutationOp } from "../shared/types.ts";
import { check, id } from "./http.ts";
import { sequencer, shardName, type EngineConfig, type Env } from "./platform.ts";

export function controlConfig(projectId: string): EngineConfig {
  const partitions = { strategy: "single" as const, fields: {}, buckets: 1 };
  return {
    projectId, workspaceId: CONTROL_WORKSPACE_ID, generation: "v1", version: 1, fanoutShards: 1,
    warmReader: false, partitions, schema: CONTROL_SCHEMA, schemaVersion: CONTROL_SCHEMA_VERSION, policies: {}, webhooks: [],
  };
}

export function controlShard(env: Env, projectId: string) {
  return env.FANOUT.getByName(shardName(controlConfig(projectId), projectId));
}

export function disconnectControlReader(env: Env, projectId: string, credentialId: string) {
  return controlShard(env, projectId).disconnect(undefined, [], credentialId);
}

const key = (row: ControlRow) => `${row.model}:${row.id}`;
export function diffControlRows(current: ControlRow[], desired: ControlRow[]): MutationOp[] {
  const remaining = new Map(current.map(row => [key(row), row]));
  const ops: MutationOp[] = [];
  let marker: MutationOp | undefined;
  for (const row of desired) {
    const previous = remaining.get(key(row));
    remaining.delete(key(row));
    if (previous && Object.entries(row.fields).every(([name, value]) => Reflect.get(previous.fields, name) === value)) continue;
    const op: MutationOp = { op: "put", model: row.model, id: controlRowId(row), fields: { key: row.id, ...row.fields }, syncGroups: [] };
    if (row.model === "ControlProject") marker = op;
    else ops.push(op);
  }
  for (const row of remaining.values()) ops.push({ op: "delete", model: row.model, id: controlRowId(row) });
  // A restart between batches must see an old revision until every row is confirmed.
  if (marker) ops.push(marker);
  return ops;
}

export async function syncControlPlane(env: Env, projectId: string, control: ControlSnapshotPayload, confirmed?: ControlRow[]) {
  const config = controlConfig(projectId);
  const current = confirmed ?? await sequencer(env, config, "").controlRows(config);
  const project = current.find(row => row.model === "ControlProject");
  if (project && project.fields.controlRevision === control.controlRevision) return current;
  const desired = controlSnapshotToRows(control);
  const ops = diffControlRows(current, desired);
  const shard = controlShard(env, projectId);
  const identity = { trusted: true, userId: "control", roles: [], expiresAt: Number.MAX_SAFE_INTEGER };
  for (let i = 0; i < ops.length; i += 500) {
    const batch = await shard.submit(config, identity, {
      userId: identity.userId, syncGroups: [], clientSchemaVersion: CONTROL_SCHEMA_VERSION,
      mutations: ops.slice(i, i + 500).map((op, j) => ({ op, localSeq: i + j + 1, clientEventId: id() })),
    });
    check(!batch.rejected.length, 503, "Could not update project replica");
  }
  return desired;
}
