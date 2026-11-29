import {
  type DeclarativeMigration,
  type MigrationRegistry,
  type PendingMutation,
  type RowKey,
  type RowState,
  SYNCBASE_BINARY_MIME,
  type SchemaDescriptor,
  type SchemaMigration,
  type ServerBatch,
  decodeWire,
  encodeWire,
} from "@syncbase/client";
import { type R2BucketLike, type SegmentCodec, createEdgeCachedR2 } from "./bindings.ts";
import { EdgeSegmentReader } from "./compactor.ts";
import type { WorkspaceMigrationStatus, WorkspaceSequencer } from "./sequencer.ts";

export interface AuthenticatedUser {
  workspaceId: string;
  userId: string;
  syncGroups: string[];
}

export interface SequencerWorkerClient {
  commitBatch: WorkspaceSequencer["commitBatch"];
  readDelta: WorkspaceSequencer["readDelta"];
  readHotRows(
    syncGroups: string[],
    modelFilter?: string,
  ): Array<{ key: RowKey; row: RowState }> | Promise<Array<{ key: RowKey; row: RowState }>>;
  getMigrationStatus?(): WorkspaceMigrationStatus | Promise<WorkspaceMigrationStatus>;
}

export interface SyncbaseWorkerConfig<TEnv> {
  schema: SchemaDescriptor;
  authenticate(request: Request, env: TEnv): Promise<AuthenticatedUser | null>;
  getR2(env: TEnv): R2BucketLike;
  getSequencer(env: TEnv, workspaceId: string): SequencerWorkerClient;
  /** Upgrade a WebSocket connection into a Fan-out DO for this workspace. */
  upgradeToFanout(
    request: Request,
    env: TEnv,
    auth: AuthenticatedUser,
    shardKey: string,
  ): Promise<Response>;
  segmentCodec?: SegmentCodec;
  /** Authoritative server schema version for on-read migrations & version negotiation (default: 1). */
  schemaVersion?: number;
  /** Minimum client schema version allowed to sync; older clients receive HTTP 426 (default: 1). */
  minClientSchemaVersion?: number;
  /** Forward schema migrations applied on read for not-yet-compacted R2 segments. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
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
      const r2 = createEdgeCachedR2(config.getR2(env));
      const serverSchemaVersion = Math.max(1, config.schemaVersion ?? 1);
      const minClientSchemaVersion = Math.max(
        1,
        Math.min(serverSchemaVersion, config.minClientSchemaVersion ?? 1),
      );
      const reader = new EdgeSegmentReader(r2, config.segmentCodec, {
        schemaVersion: serverSchemaVersion,
        migrations: config.migrations,
      });
      const wantsBinary = (request.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_MIME);

      const rawClientSchemaVer =
        request.headers.get("x-syncbase-schema-version") ?? url.searchParams.get("schemaVersion");
      const clientSchemaVersion =
        rawClientSchemaVer !== null && rawClientSchemaVer !== ""
          ? Number(rawClientSchemaVer)
          : undefined;
      if (
        clientSchemaVersion !== undefined &&
        Number.isFinite(clientSchemaVersion) &&
        clientSchemaVersion < minClientSchemaVersion
      ) {
        return wireOrJsonResponse(
          {
            error: "upgrade_required",
            serverSchemaVersion,
            minClientSchemaVersion,
            reason: `Client schema v${clientSchemaVersion} is below minimum supported v${minClientSchemaVersion}`,
          },
          wantsBinary,
          426,
        );
      }

      if (url.pathname === "/sync/migration-status" && request.method === "GET") {
        const seq = config.getSequencer(env, auth.workspaceId);
        if (seq.getMigrationStatus) {
          const status = await seq.getMigrationStatus();
          return wireOrJsonResponse(status, wantsBinary);
        }
        const manifest = await reader.readManifest(auth.workspaceId);
        const outdated = (manifest?.segments ?? []).filter(
          (s) => (s.schemaVersion ?? 1) < serverSchemaVersion,
        );
        return wireOrJsonResponse(
          {
            workspaceId: auth.workspaceId,
            schemaVersion: serverSchemaVersion,
            minClientSchemaVersion,
            manifestSchemaVersion: manifest?.schemaVersion ?? 1,
            manifestGeneration: manifest?.generation ?? 0,
            totalSegments: manifest?.segments.length ?? 0,
            outdatedSegments: outdated.length,
            outdatedSegmentIds: outdated.map((s) => s.id),
            needsBackfill: outdated.length > 0,
          },
          wantsBinary,
        );
      }

      if (url.pathname === "/sync/ws") {
        const shardKey = url.searchParams.get("shard") ?? auth.syncGroups[0] ?? "default";
        return config.upgradeToFanout(request, env, auth, shardKey);
      }

      if (url.pathname === "/sync/bootstrap" && request.method === "GET") {
        const seq = config.getSequencer(env, auth.workspaceId);
        const hotRows = await seq.readHotRows(auth.syncGroups);
        const result = await reader.readBootstrap(auth.workspaceId, auth.syncGroups, hotRows);
        return wireOrJsonResponse(result, wantsBinary);
      }

      if (url.pathname === "/sync/partial" && request.method === "GET") {
        const model = url.searchParams.get("model");
        const indexName = url.searchParams.get("index");
        const keyValue = url.searchParams.get("value");
        if (!model || !indexName || keyValue === null) {
          return new Response("Missing model, index, or value query param", { status: 400 });
        }
        const seq = config.getSequencer(env, auth.workspaceId);
        const hotRows = await seq.readHotRows(auth.syncGroups, model);
        const result = await reader.readPartial({
          workspaceId: auth.workspaceId,
          model,
          indexName,
          keyValue,
          syncGroups: auth.syncGroups,
          hotRows,
        });
        return wireOrJsonResponse(result, wantsBinary);
      }

      if (url.pathname === "/sync/delta" && request.method === "GET") {
        const afterSeq = Number(url.searchParams.get("lastSeq") ?? "0");
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam ? Number(limitParam) : undefined;
        const seq = config.getSequencer(env, auth.workspaceId);
        const delta: ServerBatch = await seq.readDelta(afterSeq, auth.syncGroups, { limit });
        return wireOrJsonResponse(delta, wantsBinary);
      }

      if (url.pathname === "/sync/mutate" && request.method === "POST") {
        const ct = request.headers.get("content-type") ?? "";
        const body = ct.includes(SYNCBASE_BINARY_MIME)
          ? decodeWire<{ mutations: PendingMutation[] }>(new Uint8Array(await request.arrayBuffer()))
          : ((await request.json()) as { mutations: PendingMutation[] });
        const seq = config.getSequencer(env, auth.workspaceId);
        const batch = await seq.commitBatch({
          userId: auth.userId,
          syncGroups: auth.syncGroups,
          mutations: body.mutations,
          ...(clientSchemaVersion !== undefined && Number.isFinite(clientSchemaVersion)
            ? { clientSchemaVersion }
            : {}),
        });
        return wireOrJsonResponse(batch, wantsBinary);
      }

      return new Response("Not Found", { status: 404 });
    },
  };
}

function wireOrJsonResponse(payload: unknown, binary: boolean, status = 200): Response {
  if (binary) {
    return new Response(encodeWire(payload), {
      status,
      headers: { "content-type": SYNCBASE_BINARY_MIME },
    });
  }
  return new Response(
    JSON.stringify(payload, (_k, v) => (v instanceof Uint8Array ? { __u8: Array.from(v) } : v)),
    {
      status,
      headers: { "content-type": "application/json" },
    },
  );
}
