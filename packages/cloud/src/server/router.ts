import { PartitionedWorkspaceSequencer, type CommitBatchEntry, type PartitionSequencerTarget, type RequestResult, type SequencerWorkerClient } from "@syncbase/cf";
import { type MutationOp, type PendingMutation, rowIdError } from "@syncbase/client";
import type { ServerBatch } from "../shared/types.ts";
import { label } from "../shared/schema.ts";
import { check } from "./http.ts";
import { partition, resolver } from "./partitions.ts";
import { root, sequencer, shardName, type EngineConfig, type Env } from "./platform.ts";
import { timed, type Metrics } from "./storage.ts";

function target(env: Env, c: EngineConfig, pid: string): PartitionSequencerTarget {
  const stub = sequencer(env, c, pid);
  return {
    commitBatch: entry => stub.commit(c, pid, [entry]),
    commitMultiUserBatch: entries => stub.commit(c, pid, entries),
    readDelta: (after, groups, options) => stub.delta(c, pid, after, groups, options),
    readHotRows: (groups, model) => stub.hot(c, pid, groups, model),
    readTail: model => stub.tail(c, pid, model),
  };
}

function byteArray(value: unknown) {
  if (value instanceof Uint8Array) return value;
  const raw = value && typeof value === "object" && "__u8" in value ? value.__u8 : value;
  check(Array.isArray(raw) && raw.every(n => Number.isInteger(n) && n >= 0 && n <= 255));
  return new Uint8Array(raw);
}

function validate(c: EngineConfig, op: MutationOp) {
  check(Object.hasOwn(c.schema.models, op.model));
  const model = c.schema.models[op.model]!;
  check(op.syncGroups === undefined || (Array.isArray(op.syncGroups) && op.syncGroups.every(g => label.safeParse(g).success && !(g in Object.prototype))));
  if (op.op === "put" || op.op === "patch") {
    check(op.op !== "put" || Array.isArray(op.syncGroups));
    check(op.fields && typeof op.fields === "object" && !Array.isArray(op.fields));
    for (const [key, value] of Object.entries(op.fields)) {
      const kind = model.fields.find(f => f.name === key)?.fieldType;
      check(kind && kind !== "crdt");
      if (kind === "bytes" && value !== null) op.fields[key] = byteArray(value);
      else check(value === null || kind === "json" || (typeof value === kind && (kind !== "number" || Number.isFinite(value))));
    }
  } else if (op.op === "crdtUpdate" || op.op === "crdtCheckpoint") {
    check(model.fields.some(f => f.name === op.field && f.fieldType === "crdt"));
    if (op.op === "crdtUpdate") op.update = byteArray(op.update);
    else {
      check(Number.isSafeInteger(op.coveredSeq) && op.coveredSeq >= 0);
      op.checkpoint = byteArray(op.checkpoint);
    }
  } else check(op.op === "delete" || op.op === "command");
}

/** Fill in the partition of each write. Field-less patches and deletes find it in the sharded row directory.
 * Only the owning sequencer may claim a new row, after its write policy passes. */
export async function commit(env: Env, c: EngineConfig, entries: CommitBatchEntry[]): Promise<ServerBatch> {
  const base = resolver(c.partitions);
  const dynamic = (op: MutationOp) => c.partitions.strategy === "syncGroup" || (c.partitions.strategy === "field" && !!c.partitions.fields[op.model]);
  const owners = new Map<MutationOp, string>();
  /** The partition the directory gives a row, else the one an earlier put of this request creates it in. */
  const stored = new Map<string, Promise<string | undefined>>();
  const created = new Map<string, Promise<string | undefined>>();
  const rejected: ServerBatch["rejected"] = [];
  const refusals: RequestResult[] = [];
  const requests: Promise<void>[] = [];
  for (const entry of entries) {
    const refuse = (m: PendingMutation, reason: string) => {
      const refused = [...new Set([m.clientEventId, ...m.coalescedClientEventIds ?? []])].map(clientEventId => ({ clientEventId, reason }));
      rejected.push(...refused);
      if (entry.requestId) refusals.push({ requestId: entry.requestId, rejected: refused, ackedClientEventIds: [], seqs: [] });
    };
    for (const m of entry.mutations) {
      try {
        const op = m.op;
        const invalid = rowIdError(op.id);
        if (invalid) {
          refuse(m, invalid);
          continue;
        }
        validate(c, op);
        const key = JSON.stringify([op.model, op.id]);
        const earlier = created.get(key);
        const locate = () => {
          if (!stored.has(key)) stored.set(key, Promise.resolve(env.FANOUT.getByName(shardName(c, key)).locate(key)));
          return stored.get(key)!.then(pid => pid ?? earlier);
        };
        let found: Promise<string | undefined>;
        if (op.op !== "put" && dynamic(op)) found = locate();
        else {
          const pid = base.resolveOp(op, entry.syncGroups);
          if (c.partitions.strategy === "syncGroup") partition.parse(pid);
          // A stored row lists its groups sorted: the one it was created with need not come first.
          const groups = op.syncGroups ?? [];
          found = c.partitions.strategy === "syncGroup" && groups.length > 1
            ? locate().then(held => held !== undefined && groups.includes(held) ? held : pid) : Promise.resolve(pid);
        }
        // The directory decides. A client may name the partition too, and must then be right.
        const owner = found.then(pid => {
          const reason = pid === undefined ? "Row not found" : (op.partition ?? pid) !== pid ? "cross-partition write" : undefined;
          if (!reason) return pid;
          refuse(m, reason);
        });
        if (op.op === "put") created.set(key, owner.then(pid => pid ?? earlier));
        requests.push(owner.then(pid => {
          if (pid === undefined) return;
          delete op.partition;
          owners.set(op, pid);
        }));
      } catch {
        refuse(m, "Invalid mutation or partition field");
      }
    }
  }
  await Promise.all(requests);
  for (const entry of entries) entry.mutations = entry.mutations.filter(m => owners.has(m.op));
  const batch: ServerBatch & { requestResults?: RequestResult[] } = c.partitions.strategy === "single" ? await sequencer(env, c, "").commit(c, "", entries) :
    await new PartitionedWorkspaceSequencer({ workspaceId: root(c), resolver: { fixedByKey: true, resolveOp: op => owners.get(op)!,
      // Each partition checks the caller's groups and the model's policy on the row itself.
      partitionsForUser: () => [...owners.values()] },
      getPartition: pid => target(env, c, pid) }).commitMultiUserBatch(entries);
  batch.rejected.push(...rejected);
  // The fan-out answers each caller from its own request's results.
  if (refusals.length) batch.requestResults = [...batch.requestResults ?? [], ...refusals];
  return batch;
}

export function reader(env: Env, c: EngineConfig, ids: string[], io: Metrics): SequencerWorkerClient {
  const single = c.partitions.strategy === "single";
  const router = new PartitionedWorkspaceSequencer({ workspaceId: root(c),
    resolver: { ...resolver(c.partitions), partitionsForUser: () => ids }, getPartition: pid => target(env, c, pid) });
  const direct = sequencer(env, c, "");
  return {
    commitBatch: entry => commit(env, c, [entry]),
    readTail: (model, pids) => timed(io, "sequencer", single ? direct.tail(c, "", model) : router.readTail(model, pids)),
    readHotRows: (groups, model) => timed(io, "sequencer", single ? direct.hot(c, "", groups, model) : router.readHotRows(groups, model)),
    readDelta: (after, groups, opts) => timed(io, "sequencer", single ? direct.delta(c, "", after, groups, opts) :
      router.readDelta(after, groups, { ...opts, partitionSeqs: Object.fromEntries(ids.map(pid => [pid, opts?.partitionSeqs?.[pid] ?? (opts?.partitionSeqs ? 0 : after)])) })),
    async getMigrationStatus() {
      const list = await Promise.all(ids.map(pid => sequencer(env, c, pid).migration(c, pid)));
      const outdatedSegmentIds = list.flatMap(m => m.outdatedSegmentIds);
      return { workspaceId: c.workspaceId, schemaVersion: c.schemaVersion, minClientSchemaVersion: 1,
        manifestSchemaVersion: Math.min(...list.map(m => m.manifestSchemaVersion)), manifestGeneration: Math.max(...list.map(m => m.manifestGeneration)),
        totalSegments: list.reduce((n, m) => n + m.totalSegments, 0), outdatedSegments: outdatedSegmentIds.length,
        outdatedSegmentIds, needsBackfill: outdatedSegmentIds.length > 0 };
    },
  };
}
