import {
  type DeclarativeMigration,
  type MigrationRegistry,
  type PartitionCursorMap,
  type PendingMutation,
  type QuerySpec,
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
import type {
  FanoutDeltaLookupResult,
  FanoutHotRowsLookupResult,
} from "./fanout.ts";
import { type LevelsManifestCache, MemoryLevelsManifestCache } from "./manifest-v2.ts";
import { type KeyPrefixMode, type ObjectStoreLike, wrapR2Bucket } from "./object-store.ts";
import { PartitionedEdgeSegmentReader } from "./partitioned-sequencer.ts";
import { DeclarativeQueryError } from "./wasm-codec.ts";
import type { CommitBatchEntry, WorkspaceMigrationStatus } from "./sequencer.ts";

export interface AuthenticatedUser {
  workspaceId: string;
  userId: string;
  syncGroups: string[];
}

export interface SequencerWorkerClient {
  commitBatch(params: CommitBatchEntry): Promise<ServerBatch>;
  commitMultiUserBatch?(entries: CommitBatchEntry[]): Promise<ServerBatch>;
  readDelta(
    afterSeq: number,
    syncGroups: string[],
    options?: { limit?: number; partitionSeqs?: PartitionCursorMap },
  ): Promise<ServerBatch>;
  readHotRows(
    syncGroups: string[],
    model?: string,
  ): Array<{ key: RowKey; row: RowState }> | Promise<Array<{ key: RowKey; row: RowState }>>;
  getMigrationStatus?(): WorkspaceMigrationStatus | Promise<WorkspaceMigrationStatus>;
}

export interface FanoutWorkerClient {
  submitMutations?(params: CommitBatchEntry): Promise<ServerBatch>;
  readDelta?(
    afterSeq: number,
    syncGroups: string[],
    options?: { limit?: number; partitionSeqs?: PartitionCursorMap },
  ): FanoutDeltaLookupResult | Promise<FanoutDeltaLookupResult>;
  readHotRows?(
    syncGroups: string[],
    model?: string,
  ): FanoutHotRowsLookupResult | Promise<FanoutHotRowsLookupResult>;
}

export type HotReadSource = "sequencer" | "fanout-preferred" | "r2-only";

export interface SyncbaseWorkerConfig<TEnv> {
  schema: SchemaDescriptor;
  authenticate(request: Request, env: TEnv): Promise<AuthenticatedUser | null>;
  getR2(env: TEnv): R2BucketLike;
  getSequencer(env: TEnv, workspaceId: string): SequencerWorkerClient;
  /**
   * Optional Fan-out DO client used to:
   * - Route HTTP `/sync/mutate` through Fan-out cross-user write coalescing
   * - Serve `/sync/delta` from Fan-out's hot-tail mirror without hitting the Sequencer DO
   * - Serve hot row overlays for `/sync/bootstrap` & `/sync/partial` when warm
   */
  getFanout?(env: TEnv, workspaceId: string, shardKey: string): FanoutWorkerClient;
  /**
   * Where `/sync/bootstrap` and `/sync/partial` fetch unflushed hot rows:
   * - `"fanout-preferred"` (default when `getFanout` is set): use Fan-out hot mirror when warm, else Sequencer
   * - `"sequencer"` (default when `getFanout` is omitted): always read hot rows from Sequencer
   * - `"r2-only"`: skip DO reads completely and serve strictly from R2 + Edge Cache
   */
  hotReadSource?: HotReadSource;
  /**
   * Optional partition selector for horizontally sharded workspace sequencers.
   * When provided, `/sync/bootstrap` and `/sync/partial` read partitioned R2 prefixes
   * in parallel and return a `partitionSeqs` vector clock.
   */
  resolvePartitions?(auth: AuthenticatedUser): string[];
  /** Upgrade a WebSocket connection into a Fan-out DO for this workspace. */
  upgradeToFanout(
    request: Request,
    env: TEnv,
    auth: AuthenticatedUser,
    shardKey: string,
  ): Promise<Response>;
  segmentCodec?: SegmentCodec;
  /** `"plain"` (default) or `"hashed"` object key prefixes; must match the sequencers'. */
  keyPrefixMode?: KeyPrefixMode;
  /**
   * Conditional-write view of the bucket, used to list and range-read delta
   * packs. Default: `wrapR2Bucket(getR2(env))` when that bucket can `list`.
   */
  getObjectStore?(env: TEnv): ObjectStoreLike;
  /**
   * `/sync/delta` for a client behind the hot WAL: when the sequencer answers
   * `rebootstrapRequired`, try to catch the client up from delta packs
   * (`packs/`) in this Worker before passing that on (default: true; it only
   * has an effect on workspaces that write packs). On a partitioned workspace
   * each partition named in `rebootstrapPartitions` is caught up from its own
   * packs; if one of them cannot be, the client re-bootstraps.
   */
  packCatchUp?: boolean;
  /** Catch-up cutoff factor for `packCatchUp` (default 1.0, see `shouldCatchUpFromPacks`). */
  catchUpFactor?: number;
  /** Authoritative server schema version for on-read migrations & version negotiation (default: 1). */
  schemaVersion?: number;
  /** Minimum client schema version allowed to sync; older clients receive HTTP 426 (default: 1). */
  minClientSchemaVersion?: number;
  /** Forward schema migrations applied on read for not-yet-compacted R2 segments. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
}

/**
 * Create a stateless Cloudflare Worker `fetch` handler wiring:
 * - `/sync/ws`        -> Fan-out DO (hibernated WebSockets + cross-user batching + CRDT coalescing + awareness)
 * - `/sync/bootstrap` -> R2 immutable segments (single or partitioned, bypassing Sequencer DO when possible)
 * - `/sync/partial`   -> R2 indexed partial loads (single or partitioned, bypassing Sequencer DO when possible)
 * - `/sync/delta`     -> Fan-out hot-tail mirror first, falling back to Sequencer DO
 * - `/sync/mutate`    -> Fan-out coalescing batcher when configured, falling back to Sequencer DO
 * - `POST /sync/query` | `/sync/aggregate` | `/sync/explain` -> declarative `QuerySpec`
 *   pushdown into the Rust engine over R2 segments + hot rows (sync groups enforced in Rust)
 */
export function createSyncbaseWorker<TEnv>(config: SyncbaseWorkerConfig<TEnv>) {
  // `manifests/<id>.json` objects are immutable: one cache for the isolate.
  const levelsCache: LevelsManifestCache = new MemoryLevelsManifestCache();
  return {
    async fetch(request: Request, env: TEnv): Promise<Response> {
      const auth = await config.authenticate(request, env);
      if (!auth) {
        return new Response("Unauthorized", { status: 401 });
      }

      const url = new URL(request.url);
      const rawR2 = config.getR2(env);
      const r2 = createEdgeCachedR2(rawR2);
      const packStore =
        config.getObjectStore?.(env) ??
        (typeof (rawR2 as { list?: unknown }).list === "function" ? wrapR2Bucket(rawR2) : undefined);
      const serverSchemaVersion = Math.max(1, config.schemaVersion ?? 1);
      const minClientSchemaVersion = Math.max(
        1,
        Math.min(serverSchemaVersion, config.minClientSchemaVersion ?? 1),
      );
      const reader = new EdgeSegmentReader(r2, config.segmentCodec, {
        schemaVersion: serverSchemaVersion,
        migrations: config.migrations,
        keyPrefixMode: config.keyPrefixMode,
        levelsCache,
        ...(packStore ? { objectStore: packStore } : {}),
      });
      const partReader = new PartitionedEdgeSegmentReader(r2, config.segmentCodec, {
        keyPrefixMode: config.keyPrefixMode,
        levelsCache,
        ...(packStore ? { objectStore: packStore } : {}),
      });
      const wantsBinary = (request.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_MIME);
      const shardKey = url.searchParams.get("shard") ?? auth.syncGroups[0] ?? "default";
      const hotReadSource: HotReadSource =
        config.hotReadSource ?? (config.getFanout ? "fanout-preferred" : "sequencer");

      // Parse optional client schema version from header or query param and enforce minClientSchemaVersion.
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

      const loadHotRows = async (model?: string): Promise<Array<{ key: RowKey; row: RowState }>> => {
        if (hotReadSource === "r2-only") return [];
        if (hotReadSource === "fanout-preferred" && config.getFanout) {
          const fanout = config.getFanout(env, auth.workspaceId, shardKey);
          if (fanout.readHotRows) {
            const mirror = await fanout.readHotRows(auth.syncGroups, model);
            if (mirror.warm) return mirror.rows;
          }
        }
        const seq = config.getSequencer(env, auth.workspaceId);
        return await seq.readHotRows(auth.syncGroups, model);
      };

      if (url.pathname === "/sync/ws") {
        return config.upgradeToFanout(request, env, auth, shardKey);
      }

      if (url.pathname === "/sync/bootstrap" && request.method === "GET") {
        const hotRows = await loadHotRows();
        const partitions = config.resolvePartitions?.(auth);
        if (partitions && partitions.length > 0) {
          const result = await partReader.readBootstrap(
            auth.workspaceId,
            partitions,
            auth.syncGroups,
            hotRows,
          );
          return wireOrJsonResponse(result, wantsBinary);
        }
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
        const hotRows = await loadHotRows(model);
        const partitions = config.resolvePartitions?.(auth);
        if (partitions && partitions.length > 0) {
          const result = await partReader.readPartial({
            workspaceId: auth.workspaceId,
            partitionIds: partitions,
            model,
            indexName,
            keyValue,
            syncGroups: auth.syncGroups,
            hotRows,
          });
          return wireOrJsonResponse(result, wantsBinary);
        }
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

      if (url.pathname === "/sync/partial-batch" && request.method === "POST") {
        const ct = request.headers.get("content-type") ?? "";
        const body = ct.includes(SYNCBASE_BINARY_MIME)
          ? decodeWire<{
              requests: Array<{ model: string; indexName: string; keyValue: string }>;
            }>(new Uint8Array(await request.arrayBuffer()))
          : ((await request.json()) as {
              requests?: Array<{ model: string; indexName: string; keyValue: string }>;
            });
        const reqs = Array.isArray(body?.requests) ? body.requests : [];
        if (reqs.length === 0) {
          return wireOrJsonResponse({ results: [] }, wantsBinary);
        }
        // Deduplicate hot-row fetches per unique model across the whole batch.
        const hotByModel = new Map<string, Promise<Array<{ key: RowKey; row: RowState }>>>();
        for (const r of reqs) {
          if (!hotByModel.has(r.model)) {
            hotByModel.set(r.model, loadHotRows(r.model));
          }
        }
        const partitions = config.resolvePartitions?.(auth);
        const results = await Promise.all(
          reqs.map(async (r) => {
            const hotRows = await hotByModel.get(r.model)!;
            if (partitions && partitions.length > 0) {
              return partReader.readPartial({
                workspaceId: auth.workspaceId,
                partitionIds: partitions,
                model: r.model,
                indexName: r.indexName,
                keyValue: r.keyValue,
                syncGroups: auth.syncGroups,
                hotRows,
              });
            }
            return reader.readPartial({
              workspaceId: auth.workspaceId,
              model: r.model,
              indexName: r.indexName,
              keyValue: r.keyValue,
              syncGroups: auth.syncGroups,
              hotRows,
            });
          }),
        );
        return wireOrJsonResponse({ results }, wantsBinary);
      }

      if (url.pathname === "/sync/query" && request.method === "GET") {
        const model = url.searchParams.get("model");
        if (!model) {
          return new Response("Missing model query param", { status: 400 });
        }
        const hotRows = await loadHotRows(model);
        const limitRaw = url.searchParams.get("limit");
        const result = await reader.readQuery({
          workspaceId: auth.workspaceId,
          model,
          schema: config.schema,
          syncGroups: auth.syncGroups,
          hotRows,
          indexName: url.searchParams.get("index") ?? undefined,
          minKey: url.searchParams.get("min") ?? undefined,
          maxKey: url.searchParams.get("max") ?? undefined,
          prefix: url.searchParams.get("prefix") ?? undefined,
          inclusiveMin: url.searchParams.get("inclusiveMin") !== "false",
          inclusiveMax: url.searchParams.get("inclusiveMax") !== "false",
          descending: url.searchParams.get("desc") === "true" || url.searchParams.get("desc") === "1",
          fullTextField: url.searchParams.get("fullTextField") ?? undefined,
          searchQuery: url.searchParams.get("q") ?? undefined,
          cursor: url.searchParams.get("cursor") ?? undefined,
          limit: limitRaw ? Number(limitRaw) : undefined,
        });
        return wireOrJsonResponse(result, wantsBinary);
      }

      if (
        request.method === "POST" &&
        (url.pathname === "/sync/query" ||
          url.pathname === "/sync/aggregate" ||
          url.pathname === "/sync/explain")
      ) {
        let parsed: { spec: QuerySpec; analyze: boolean };
        try {
          parsed = await readDeclarativeBody(request);
        } catch (err) {
          return wireOrJsonResponse({ error: errorMessage(err) }, wantsBinary, 400);
        }
        const { spec, analyze } = parsed;
        if (!Object.hasOwn(config.schema.models, spec.model)) {
          return wireOrJsonResponse({ error: `unknown model: ${spec.model}` }, wantsBinary, 400);
        }
        if (url.pathname === "/sync/aggregate" && !spec.aggregate) {
          return wireOrJsonResponse(
            { error: "invalid query: POST /sync/aggregate requires spec.aggregate" },
            wantsBinary,
            400,
          );
        }
        try {
          // Hot rows carry unflushed tombstones and metadata-only shadows, so the
          // Rust snapshot shadows stale R2 copies before filtering by `syncGroups`.
          const hotRows = await loadHotRows(spec.model);
          const base = {
            workspaceId: auth.workspaceId,
            schema: config.schema,
            spec,
            syncGroups: auth.syncGroups,
            hotRows,
          };
          const partitions = config.resolvePartitions?.(auth);
          if (partitions && partitions.length > 0) {
            // Every partition's R2 prefix feeds one Rust snapshot (row merge is
            // commutative), with pruning and on-read migration per partition.
            const partBase = {
              ...base,
              partitionIds: partitions,
              migrations: config.migrations,
              targetSchemaVersion: serverSchemaVersion,
            };
            const result =
              url.pathname === "/sync/query"
                ? await partReader.readDeclarativeQuery(partBase)
                : url.pathname === "/sync/aggregate"
                  ? await partReader.readDeclarativeAggregate(partBase)
                  : await partReader.readDeclarativeExplain({ ...partBase, analyze });
            return wireOrJsonResponse(result, wantsBinary);
          }
          const result =
            url.pathname === "/sync/query"
              ? await reader.readDeclarativeQuery(base)
              : url.pathname === "/sync/aggregate"
                ? await reader.readDeclarativeAggregate(base)
                : await reader.readDeclarativeExplain({ ...base, analyze });
          return wireOrJsonResponse(result, wantsBinary);
        } catch (err) {
          if (err instanceof DeclarativeQueryError && err.clientError) {
            return wireOrJsonResponse({ error: err.message }, wantsBinary, 400);
          }
          throw err;
        }
      }

      if (url.pathname === "/sync/delta" && request.method === "GET") {
        const afterSeq = Number(url.searchParams.get("lastSeq") ?? "0");
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam ? Number(limitParam) : undefined;
        const partitionSeqsParam = url.searchParams.get("partitionSeqs");
        let partitionSeqs: PartitionCursorMap | undefined;
        if (partitionSeqsParam) {
          try {
            partitionSeqs = JSON.parse(partitionSeqsParam) as PartitionCursorMap;
          } catch {
            return new Response("Invalid partitionSeqs JSON", { status: 400 });
          }
        }

        // Try Fan-out DO hot-tail mirror first to avoid spending Sequencer DO req/s on reads.
        if (config.getFanout) {
          const fanout = config.getFanout(env, auth.workspaceId, shardKey);
          if (fanout.readDelta) {
            const mirror = await fanout.readDelta(afterSeq, auth.syncGroups, {
              limit,
              partitionSeqs,
            });
            if (mirror.hit && mirror.batch) {
              return wireOrJsonResponse(mirror.batch, wantsBinary);
            }
          }
        }

        const seq = config.getSequencer(env, auth.workspaceId);
        const delta: ServerBatch = await seq.readDelta(afterSeq, auth.syncGroups, {
          limit,
          partitionSeqs,
        });
        // Behind the hot WAL: catch up from delta packs when that is cheaper
        // than a bootstrap, with the sequencer supplying only the hot tail.
        const partitioned = partitionSeqs !== undefined || (config.resolvePartitions?.(auth).length ?? 0) > 0;
        if (delta.rebootstrapRequired && packStore && config.packCatchUp !== false && !partitioned) {
          const packed = await reader.readDeltaFromPacks(auth.workspaceId, afterSeq, auth.syncGroups, {
            factor: config.catchUpFactor,
            limit,
            hotTail: (flushedSeq) => seq.readDelta(flushedSeq, auth.syncGroups),
          });
          if (!packed.rebootstrapRequired) return wireOrJsonResponse(packed, wantsBinary);
        }
        const behind = delta.rebootstrapPartitions ?? [];
        if (delta.rebootstrapRequired && packStore && config.packCatchUp !== false && partitioned && behind.length > 0) {
          // Partitioned: catch each partition that fell behind up from its own
          // packs, and keep what the other partitions answered. One partition
          // that cannot be caught up sends the client to a bootstrap, as before.
          const packed = await Promise.all(
            behind.map(async (pid) => {
              const cursor = partitionSeqs?.[pid] ?? afterSeq;
              const batch = await partReader.readDeltaFromPacks(auth.workspaceId, pid, cursor, auth.syncGroups, {
                factor: config.catchUpFactor,
                hotTail: async (flushedSeq) => {
                  const tail = await seq.readDelta(flushedSeq, auth.syncGroups, {
                    partitionSeqs: { [pid]: flushedSeq },
                  });
                  const stillBehind = tail.rebootstrapPartitions
                    ? tail.rebootstrapPartitions.includes(pid)
                    : tail.rebootstrapRequired === true;
                  return {
                    events: tail.events.filter((ev) => (ev.partitionId ?? tail.partitionId) === pid),
                    rejected: [],
                    headSeq: tail.partitionSeqs?.[pid] ?? flushedSeq,
                    rebootstrapRequired: stillBehind,
                    hasMore: false,
                  };
                },
              });
              return { pid, batch };
            }),
          );
          if (packed.every((p) => !p.batch.rebootstrapRequired)) {
            const caughtUp = new Set(behind);
            const mergedSeqs: PartitionCursorMap = { ...(delta.partitionSeqs ?? {}) };
            const events = delta.events.filter((ev) => !caughtUp.has(ev.partitionId ?? ""));
            const evicted = new Map((delta.evictedKeys ?? []).map((k) => [`${k.model}\x1f${k.id}`, k]));
            for (const { pid, batch } of packed) {
              events.push(...batch.events);
              mergedSeqs[pid] = batch.headSeq;
              for (const k of batch.evictedKeys ?? []) evicted.set(`${k.model}\x1f${k.id}`, k);
            }
            const evictedKeys = Array.from(evicted.values());
            const merged: ServerBatch = {
              events,
              rejected: [],
              headSeq: Math.max(0, ...Object.values(mergedSeqs)),
              partitionSeqs: mergedSeqs,
              rebootstrapRequired: false,
              hasMore: delta.hasMore === true,
              ...(evictedKeys.length > 0 ? { evictedKeys } : {}),
            };
            return wireOrJsonResponse(merged, wantsBinary);
          }
        }
        return wireOrJsonResponse(delta, wantsBinary);
      }

      if (url.pathname === "/sync/mutate" && request.method === "POST") {
        const ct = request.headers.get("content-type") ?? "";
        const body = ct.includes(SYNCBASE_BINARY_MIME)
          ? decodeWire<{ mutations: PendingMutation[] }>(new Uint8Array(await request.arrayBuffer()))
          : ((await request.json()) as { mutations: PendingMutation[] });
        const commitEntry: CommitBatchEntry = {
          userId: auth.userId,
          syncGroups: auth.syncGroups,
          mutations: body.mutations,
          ...(clientSchemaVersion !== undefined && Number.isFinite(clientSchemaVersion)
            ? { clientSchemaVersion }
            : {}),
        };

        // Route HTTP mutations through Fan-out batcher when configured so they coalesce with WS writes.
        if (config.getFanout) {
          const fanout = config.getFanout(env, auth.workspaceId, shardKey);
          if (fanout.submitMutations) {
            const batch = await fanout.submitMutations(commitEntry);
            return wireOrJsonResponse(batch, wantsBinary);
          }
        }

        const seq = config.getSequencer(env, auth.workspaceId);
        const batch = await seq.commitBatch(commitEntry);
        return wireOrJsonResponse(batch, wantsBinary);
      }

      return new Response("Not Found", { status: 404 });
    },
  };
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

/**
 * Parse a declarative request body (`{ spec, analyze? }` or a bare
 * `QuerySpec` with optional `analyze`), as JSON or `SBW1` binary.
 */
async function readDeclarativeBody(
  request: Request,
): Promise<{ spec: QuerySpec; analyze: boolean }> {
  const ct = request.headers.get("content-type") ?? "";
  let body: unknown;
  if (ct.includes(SYNCBASE_BINARY_MIME)) {
    body = decodeWire<unknown>(new Uint8Array(await request.arrayBuffer()));
  } else {
    const text = await request.text();
    try {
      body = JSON.parse(text);
    } catch {
      throw new Error("invalid JSON body");
    }
  }
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    throw new Error("request body must be a JSON object");
  }
  const obj = body as Record<string, unknown>;
  let spec: Record<string, unknown>;
  if (typeof obj.model === "string") {
    const { analyze: _analyze, ...rest } = obj;
    spec = rest;
  } else if (obj.spec && typeof obj.spec === "object" && !Array.isArray(obj.spec)) {
    spec = obj.spec as Record<string, unknown>;
  } else {
    throw new Error("request body must be a QuerySpec or { spec: QuerySpec }");
  }
  if (typeof spec.model !== "string" || spec.model.length === 0) {
    throw new Error("spec.model must be a non-empty string");
  }
  if (obj.analyze !== undefined && typeof obj.analyze !== "boolean") {
    throw new Error("analyze must be a boolean");
  }
  return { spec: spec as unknown as QuerySpec, analyze: obj.analyze === true };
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
