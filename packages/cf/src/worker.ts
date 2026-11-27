import type { PendingMutation, SchemaDescriptor, ServerBatch } from "@syncbase/client";
import type { R2BucketLike, SegmentCodec } from "./bindings.ts";
import { EdgeSegmentReader } from "./compactor.ts";
import type { WorkspaceSequencer } from "./sequencer.ts";

export interface AuthenticatedUser {
  workspaceId: string;
  userId: string;
  syncGroups: string[];
}

export interface SyncbaseWorkerConfig<TEnv> {
  schema: SchemaDescriptor;
  authenticate(request: Request, env: TEnv): Promise<AuthenticatedUser | null>;
  getR2(env: TEnv): R2BucketLike;
  getSequencer(env: TEnv, workspaceId: string): Pick<
    WorkspaceSequencer,
    "commitBatch" | "readDelta" | "readHotRows"
  >;
  /** Upgrade a WebSocket connection into a Fan-out DO for this workspace. */
  upgradeToFanout(
    request: Request,
    env: TEnv,
    auth: AuthenticatedUser,
    shardKey: string,
  ): Promise<Response>;
  segmentCodec?: SegmentCodec;
}

/**
 * Create a stateless Cloudflare Worker `fetch` handler wiring:
 * - `/sync/ws`        -> Fan-out DO (hibernated WebSockets + adaptive write batching + awareness)
 * - `/sync/bootstrap` -> R2 immutable segments (bypassing Sequencer DO for cold data)
 * - `/sync/partial`   -> R2 indexed partial loads (bypassing Sequencer DO for cold data)
 * - `/sync/delta`     -> Hot-tail delta catchup
 * - `/sync/mutate`    -> HTTP mutation fallback to Sequencer DO
 */
export function createSyncbaseWorker<TEnv>(config: SyncbaseWorkerConfig<TEnv>) {
  return {
    async fetch(request: Request, env: TEnv): Promise<Response> {
      const auth = await config.authenticate(request, env);
      if (!auth) {
        return new Response("Unauthorized", { status: 401 });
      }

      const url = new URL(request.url);
      const r2 = config.getR2(env);
      const reader = new EdgeSegmentReader(r2, config.segmentCodec);

      if (url.pathname === "/sync/ws") {
        const shardKey = url.searchParams.get("shard") ?? auth.syncGroups[0] ?? "default";
        return config.upgradeToFanout(request, env, auth, shardKey);
      }

      if (url.pathname === "/sync/bootstrap" && request.method === "GET") {
        const seq = config.getSequencer(env, auth.workspaceId);
        const hotRows = seq.readHotRows(auth.syncGroups);
        const result = await reader.readBootstrap(auth.workspaceId, auth.syncGroups, hotRows);
        return jsonResponse(result);
      }

      if (url.pathname === "/sync/partial" && request.method === "GET") {
        const model = url.searchParams.get("model");
        const indexName = url.searchParams.get("index");
        const keyValue = url.searchParams.get("value");
        if (!model || !indexName || keyValue === null) {
          return new Response("Missing model, index, or value query param", { status: 400 });
        }
        const seq = config.getSequencer(env, auth.workspaceId);
        const hotRows = seq.readHotRows(auth.syncGroups, model);
        const result = await reader.readPartial({
          workspaceId: auth.workspaceId,
          model,
          indexName,
          keyValue,
          syncGroups: auth.syncGroups,
          hotRows,
        });
        return jsonResponse(result);
      }

      if (url.pathname === "/sync/delta" && request.method === "GET") {
        const afterSeq = Number(url.searchParams.get("lastSeq") ?? "0");
        const seq = config.getSequencer(env, auth.workspaceId);
        const delta: ServerBatch = await seq.readDelta(afterSeq, auth.syncGroups);
        return jsonResponse(delta);
      }

      if (url.pathname === "/sync/mutate" && request.method === "POST") {
        const body = (await request.json()) as { mutations: PendingMutation[] };
        const seq = config.getSequencer(env, auth.workspaceId);
        const batch = await seq.commitBatch({
          userId: auth.userId,
          syncGroups: auth.syncGroups,
          mutations: body.mutations,
        });
        return jsonResponse(batch);
      }

      return new Response("Not Found", { status: 404 });
    },
  };
}

function jsonResponse(payload: unknown, status = 200): Response {
  return new Response(
    JSON.stringify(payload, (_k, v) => (v instanceof Uint8Array ? Array.from(v) : v)),
    {
      status,
      headers: { "content-type": "application/json" },
    },
  );
}
