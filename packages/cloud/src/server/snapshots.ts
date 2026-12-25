import { encodeWire, SYNCBASE_BINARY_MIME, type ScalarValue } from "@syncbase/client";
import type { ImportRow, PendingMutation, QueryCursor, QueryResult, ServerBatch, Snapshot } from "../shared/types.ts";
import { checkRowId } from "./explorer.ts";
import { ApiFailure, found, id } from "./http.ts";
import type { Bucket, Records } from "./platform.ts";

export type SnapshotKv = Pick<Records, "get" | "set" | "remove" | "list">;
export type SnapshotBucket = Pick<Bucket, "get" | "put" | "delete">;

export interface SnapshotPayload {
  schemaVersion: number;
  rows: ImportRow[];
}

type SyncHandler = (req: Request) => Promise<Response>;

/** Persistent metadata index for workspace snapshots. */
export class SnapshotStore {
  constructor(private readonly db: SnapshotKv) {}

  list(workspaceId?: string): Snapshot[] {
    const all = this.db.list<Snapshot>("snap:");
    const filtered = workspaceId ? all.filter((snap) => snap.workspaceId === workspaceId) : all;
    return filtered.sort((a, b) => b.createdAt - a.createdAt || b.id.localeCompare(a.id));
  }

  get(snapId: string): Snapshot | undefined {
    return this.db.get<Snapshot>(`snap:${snapId}`);
  }

  count(): number {
    return this.db.list<Snapshot>("snap:").length;
  }

  save(snapshot: Snapshot): void {
    this.db.set(`snap:${snapshot.id}`, snapshot);
  }

  remove(snapId: string): Snapshot {
    const existing = found(this.get(snapId));
    this.db.remove(`snap:${snapId}`);
    return existing;
  }
}

export function snapshotObjectKey(projectId: string, workspaceId: string, snapId: string): string {
  return `projects/${projectId}/snapshots/${workspaceId}/${snapId}.json`;
}

export async function writeSnapshotPayload(
  bucket: SnapshotBucket,
  projectId: string,
  workspaceId: string,
  snapId: string,
  payload: SnapshotPayload,
): Promise<{ sizeBytes: number }> {
  const encoded = new TextEncoder().encode(JSON.stringify(payload));
  await bucket.put(snapshotObjectKey(projectId, workspaceId, snapId), encoded, {
    httpMetadata: { contentType: "application/json" },
  });
  return { sizeBytes: encoded.byteLength };
}

export async function readSnapshotPayload(
  bucket: SnapshotBucket,
  projectId: string,
  workspaceId: string,
  snapId: string,
): Promise<SnapshotPayload> {
  const object = await bucket.get(snapshotObjectKey(projectId, workspaceId, snapId));
  if (!object) throw new ApiFailure(404, "Snapshot payload not found");
  return JSON.parse(await object.text()) as SnapshotPayload;
}

export async function deleteSnapshotPayload(
  bucket: SnapshotBucket,
  projectId: string,
  workspaceId: string,
  snapId: string,
): Promise<void> {
  await bucket.delete(snapshotObjectKey(projectId, workspaceId, snapId));
}

export async function collectWorkspaceRows(
  models: string[],
  sync: SyncHandler,
  baseUrl: string,
): Promise<ImportRow[]> {
  const rows: ImportRow[] = [];
  for (const model of models) {
    let after: QueryCursor | undefined;
    do {
      const res = await sync(
        new Request(new URL("/sync/query", baseUrl), {
          method: "POST",
          body: JSON.stringify({ model, limit: 500, after }),
        }),
      );
      if (!res.ok) {
        const body = (await res.json().catch(() => null)) as { error?: string } | null;
        throw new ApiFailure(res.status, body?.error ?? "Could not read workspace rows");
      }
      const page = (await res.json()) as QueryResult;
      for (const { id: rowId, fields, row } of page.hits) {
        rows.push({ model, id: rowId, fields, syncGroups: row?.syncGroups ?? [], row });
      }
      after = page.hasNext ? page.nextCursor : undefined;
    } while (after);
  }
  return rows;
}

function isEncodedBytes(value: unknown): value is { __u8: number[] } {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    "__u8" in value &&
    Object.keys(value).length === 1 &&
    Array.isArray((value as { __u8: unknown }).__u8)
  );
}

function toBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return value;
  if (isEncodedBytes(value)) return new Uint8Array(value.__u8);
  return new Uint8Array();
}

function restoreFields(fields: Record<string, unknown>): Record<string, ScalarValue> {
  const out: Record<string, ScalarValue> = {};
  for (const [key, value] of Object.entries(fields)) {
    out[key] = (isEncodedBytes(value) ? new Uint8Array(value.__u8) : value) as ScalarValue;
  }
  return out;
}

export async function importSnapshotRows(
  rows: ImportRow[],
  sync: SyncHandler,
  baseUrl: string,
): Promise<{ imported: number }> {
  const mutations: PendingMutation[] = [];
  const push = (op: PendingMutation["op"]) =>
    mutations.push({ localSeq: mutations.length + 1, clientEventId: id(), op });

  for (const { model, id: key, syncGroups, fields, row } of rows) {
    checkRowId(key);
    push({
      op: "put",
      model,
      id: key,
      fields: restoreFields(fields),
      syncGroups: syncGroups ?? [],
    });
    for (const [field, state] of Object.entries(row?.fields ?? {})) {
      if (state.kind !== "crdt") continue;
      const checkpoint = toBytes(state.value.checkpoint);
      if (checkpoint.length) {
        push({ op: "crdtCheckpoint", model, id: key, field, checkpoint, coveredSeq: 0 });
      }
      for (const update of state.value.updates) {
        const bytes = toBytes(update.bytes);
        if (bytes.length) {
          push({ op: "crdtUpdate", model, id: key, field, update: bytes });
        }
      }
    }
  }

  let imported = 0;
  for (let i = 0; i < mutations.length; i += 100) {
    const res = await sync(
      new Request(new URL("/sync/mutate", baseUrl), {
        method: "POST",
        headers: { "content-type": SYNCBASE_BINARY_MIME },
        body: encodeWire({ mutations: mutations.slice(i, i + 100) }),
      }),
    );
    if (!res.ok) {
      const body = (await res.json().catch(() => null)) as { error?: string } | null;
      throw new ApiFailure(res.status, body?.error ?? "Could not import workspace rows");
    }
    const batch = (await res.json()) as ServerBatch;
    imported += batch.events.filter((e) => e.op.op === "put").length;
  }
  return { imported };
}
