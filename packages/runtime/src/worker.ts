import type { RemoteJobRequest } from "@syncbase/client";
import {
  type DeclarativeMigration,
  type MigrationRegistry,
  type PartitionCursorMap,
  type PendingMutation,
  type QueryCursor,
  type QuerySpec,
  type RowKey,
  type RowState,
  SYNCBASE_BINARY_MIME,
  SYNCBASE_BINARY_STREAM_ACCEPT,
  wireStream,
  type SchemaDescriptor,
  type SchemaMigration,
  type ServerBatch,
  type WireQueryCursor,
  decodeWire,
  encodeWire,
  fromWireCursor,
  parseScopeKey,
} from "@syncbase/client";
import { type R2BucketLike, type SegmentCodec, createEdgeCachedR2 } from "./bindings.ts";
import { EdgeSegmentReader, type TailSource, readDeltaFromPacksAt, responseJson } from "./compactor.ts";
import { scopeAclAllows, type ScopeAcl } from "./commit-pipeline.ts";
import { stampScopeDelta, type ScopeAuthorization, type ScopeClient } from "./sync-scope.ts";
import { scopeStoragePrefix, scopeTombstoneKey } from "./object-store.ts";
import { EdgeIndexCaches, IndexBuildingError, IndexReadRetryError } from "./edge-query.ts";
import { dataIdsOf, instantModelNames, readInstantBootstrap } from "./bootstrap.ts";
import { asNamed } from "./auth.ts";
import { requestedSyncGroups, resolveEffectiveGroups, validSyncGroups } from "./sync-groups.ts";
export { requestedSyncGroups, resolveEffectiveGroups, resolveEffectiveGroups as narrowSyncGroups } from "./sync-groups.ts";
import { handleFileRequest, isFileRequest, syncPreflight } from "./files.ts";
import type {
  FanoutDeltaLookupResult,
  FanoutHotRowsLookupResult,
} from "./fanout.ts";
import { type LevelsManifestCache, MemoryLevelsManifestCache, type ResolvedManifest } from "./manifest-v2.ts";
import { type KeyPrefixMode, type ObjectStoreLike, wrapR2Bucket } from "./object-store.ts";
import { PartitionedEdgeSegmentReader } from "./partitioned-sequencer.ts";
import type { TailSnapshot } from "./search-index.ts";
import { DeclarativeQueryError } from "./wasm-codec.ts";
import type { CommitBatchEntry, WorkspaceMigrationStatus } from "./sequencer.ts";

/** The WAL's historical audiences and materialized rows stay on the server. */
export function mutationResponse(batch: ServerBatch): ServerBatch {
  return { ...batch, events: batch.events.map(({ routes: _, ...event }) => event) };
}

/** The options of a `/sync/delta` request. A `POST` names its `subscriptions` in the body: a large set does not fit a URL. */
export async function deltaOptions(url: URL, request: Request): Promise<import("@syncbase/client").DeltaOptions | null> {
  const p = url.searchParams;
  const parse = (name: string) => p.has(name) ? JSON.parse(p.get(name)!) : undefined;
  const valid = (n: unknown) => Number.isSafeInteger(n) && Number(n) >= 0;
  const vector = (v: unknown) => v === undefined || (v !== null && typeof v === "object" && !Array.isArray(v) && Object.values(v).every(valid));
  try {
    const limit = Number(p.get("limit"));
    const partitionSeqs = parse("partitionSeqs");
    const through = parse("through");
    const raw = p.get("subscriptions");
    const binary = request.headers.get("content-type")?.includes(SYNCBASE_BINARY_MIME);
    const subscriptions = request.method === "POST"
      ? (binary ? decodeWire<{ subscriptions?: number[] }>(new Uint8Array(await request.arrayBuffer())) : await request.json() as { subscriptions?: number[] }).subscriptions
      : raw ? raw.startsWith("[") ? parse("subscriptions") : raw.split(",").map(Number) : undefined;
    if (!valid(limit) || !valid(Number(p.get("lastSeq"))) || !vector(partitionSeqs) ||
        (through !== undefined && (!valid(through.headSeq) || !vector(through.partitionSeqs))) ||
        (subscriptions !== undefined && (!Array.isArray(subscriptions) || !subscriptions.every(valid)))) return null;
    return { limit, partitionSeqs, subscriptions, through };
  } catch { return null; }
}

export interface AuthenticatedUser {
  workspaceId: string;
  userId: string;
  syncGroups: string[];
  /** `createSyncbaseWorker`: may read every group. `syncGroups` names those in use, and a request may name others. */
  allSyncGroups?: boolean;
  /** When the caller's credentials end, in ms since the epoch: a live connection closes then (4401). */
  expiresAt?: number;
}

export interface SequencerWorkerClient {
  /** Names the data a bootstrap is of (`SyncHead.dataIds`). Without it, a client loads twice at first. */
  getHeadSeq?(groups: string[]): Promise<import("@syncbase/client").SyncHead>;
  commitBatch(params: CommitBatchEntry): Promise<ServerBatch>;
  commitMultiUserBatch?(entries: CommitBatchEntry[]): Promise<ServerBatch>;
  readDelta(
    afterSeq: number,
    syncGroups: string[],
    options?: import("@syncbase/client").DeltaOptions,
  ): Promise<ServerBatch>;
  readHotRows(
    syncGroups: string[],
    model?: string,
  ): Array<{ key: RowKey; row: RowState }> | Promise<Array<{ key: RowKey; row: RowState }>>;
  /**
   * Unflushed rows of `model` with the document ids of the flushed versions
   * they supersede, per partition id (`""` without partitions): the tail of
   * `/sync/query`, `/sync/aggregate`, `/sync/explain` and `/sync/partial`
   * (`WorkspaceSequencer.readTail`, `PartitionedWorkspaceSequencer.readTail`).
   */
  readTail(
    model: string,
    partitionIds: string[],
  ): Record<string, TailSnapshot> | Promise<Record<string, TailSnapshot>>;
  /**
   * The workspace's root manifest as an owner in this process holds it
   * (`WorkspaceSequencer.currentResolvedManifest`): queries read it instead of
   * `manifest.json`. Only for a sequencer in the same isolate, never over RPC.
   */
  currentResolvedManifest?(): ResolvedManifest | null;
  getMigrationStatus?(): WorkspaceMigrationStatus | Promise<WorkspaceMigrationStatus>;
}

export interface FanoutWorkerClient {
  submitMutations?(params: CommitBatchEntry): Promise<ServerBatch>;
  readDelta?(
    afterSeq: number,
    syncGroups: string[],
    options?: import("@syncbase/client").DeltaOptions,
  ): FanoutDeltaLookupResult | Promise<FanoutDeltaLookupResult>;
  readHotRows?(
    syncGroups: string[],
    model?: string,
  ): FanoutHotRowsLookupResult | Promise<FanoutHotRowsLookupResult>;
}

export type HotReadSource = "sequencer" | "fanout-preferred" | "r2-only";

export interface SyncbaseWorkerConfig<TEnv> {
  authorizeScope?(auth: AuthenticatedUser, scopeKey: string, env: TEnv): Promise<ScopeAuthorization> | ScopeAuthorization;
  getScope?(env: TEnv, workspaceId: string, scopeKey: string): ScopeClient;
  upgradeToScope?(request: Request, env: TEnv, auth: AuthenticatedUser, scopeKey: string, acl: ScopeAcl, readOnly: boolean): Promise<Response>;
  resolveQueryOnlyPartitions?(auth: AuthenticatedUser, model: string, env: TEnv): Promise<string[]> | string[];
  readQueryOnlyTail?(model: string, partitions: string[], fresh: boolean | undefined, workspaceId: string): ReturnType<TailSource>;
  schema: SchemaDescriptor;
  authenticate(request: Request, env: TEnv): Promise<AuthenticatedUser | null>;
  getR2(env: TEnv): R2BucketLike;
  /** Enable `/sync/files` in this bucket with a per-upload byte limit. Disabled by default. */
  maxFileBytes?: number;
  /** Enable expiring file links with a secret shared by all Workers serving the bucket. */
  getFileSigningSecret?(env: TEnv): string;
  getSequencer(env: TEnv, workspaceId: string): SequencerWorkerClient;
  /**
   * Optional Fan-out DO client used to:
   * - Route HTTP `/sync/mutate` through Fan-out cross-user write coalescing
   * - Serve `/sync/delta` from Fan-out's hot-tail mirror without hitting the Sequencer DO
   * - Serve hot row overlays for `/sync/bootstrap` & `/sync/partial` when warm
   */
  getFanout?(env: TEnv, workspaceId: string, shardKey: string): FanoutWorkerClient;
  /**
   * Where `/sync/bootstrap` fetches unflushed hot rows:
   * - `"fanout-preferred"` (default when `getFanout` is set): use Fan-out hot mirror when warm, else Sequencer
   * - `"sequencer"` (default when `getFanout` is omitted): always read hot rows from Sequencer
   * - `"r2-only"`: skip DO reads completely and serve strictly from R2 + Edge Cache
   *
   * Queries and partial loads read their tail from the Sequencer
   * (`readTail`: the Fan-out mirror has no document ids), except with
   * `"r2-only"`, which answers them as of the manifest.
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
  /**
   * Cache API calls a request may spend on the edge cache of segment and index ranges
   * (`createEdgeCachedR2`). Default: 50, what Workers Free allows; Workers Paid allows 1,000.
   */
  edgeCacheCallsPerRequest?: number;
  /**
   * How long an isolate reuses a workspace's `manifest.json` for queries (`EdgeIndexCaches`,
   * `rootMaxAgeMs`). Default 0: every query reads it, a round trip to the bucket. A query never
   * misses a write either way; keep it well below the compactions' `checkpointLifetimeMs`.
   */
  manifestMaxAgeMs?: number;
  /**
   * The caches of immutable objects this handler's readers use (decoded footers and lists,
   * index levels, byte ranges, levels manifests). Default: its own set, made with
   * `manifestMaxAgeMs`. Pass one to share it with other readers of the isolate (a bootstrap
   * the host answers itself), so each object is held once.
   */
  indexCaches?: EdgeIndexCaches;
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
 *   pushdown into the engine over R2 segments + hot rows (sync groups enforced there)
 */
export function createSyncbaseWorker<TEnv>(config: SyncbaseWorkerConfig<TEnv>) {
  // Footers, index levels and byte ranges of immutable objects, and the immutable
  // `manifests/<id>.json` objects: one set per isolate.
  const indexCaches =
    config.indexCaches ?? new EdgeIndexCaches({ levels: new MemoryLevelsManifestCache(), rootMaxAgeMs: config.manifestMaxAgeMs });
  const levelsCache: LevelsManifestCache = indexCaches.levels;
  return {
    async fetch(request: Request, env: TEnv): Promise<Response> {
      const url = new URL(request.url);
      const files = isFileRequest(url.pathname);
      if (files && request.method === "OPTIONS") return syncPreflight();
      const identity = asNamed(request, await config.authenticate(request, env));
      if (files) {
        return handleFileRequest(request, url, identity, config.getR2(env), {
          maxFileBytes: config.maxFileBytes,
          keyPrefixMode: config.keyPrefixMode,
          fileSigningSecret: config.getFileSigningSecret?.(env),
        });
      }
      if (!identity) {
        return new Response("Unauthorized", { status: 401 });
      }
      const requested = request.method === "GET" ? requestedSyncGroups(url) : undefined;
      if (!validSyncGroups(identity.syncGroups) || (requested && !validSyncGroups(requested))) {
        return new Response("Invalid syncGroups", { status: 400 });
      }
      const auth = request.method === "GET"
        ? { ...identity, syncGroups: resolveEffectiveGroups(identity.syncGroups, requested, identity.allSyncGroups) }
        : identity;
      const rawR2 = config.getR2(env);
      const r2 = createEdgeCachedR2(rawR2, { maxCacheCalls: config.edgeCacheCallsPerRequest });
      const packStore =
        config.getObjectStore?.(env) ??
        (typeof (rawR2 as { list?: unknown }).list === "function" ? wrapR2Bucket(rawR2) : undefined);
      const serverSchemaVersion = Math.max(1, config.schemaVersion ?? 1);
      const minClientSchemaVersion = Math.max(
        1,
        Math.min(serverSchemaVersion, config.minClientSchemaVersion ?? 1),
      );
      const match = /^\/sync\/scopes\/([^/]+)\/(ws|bootstrap|delta|mutate|partial|partial-batch|query|aggregate|explain|jobs)$/.exec(url.pathname);
      let scopeKey: string | undefined;
      let scopeKind: string | undefined;
      if (match) {
        try {
          scopeKey = decodeURIComponent(match[1]!);
          scopeKind = parseScopeKey(scopeKey).kind;
        } catch { return new Response("Invalid scope key", { status: 400 }); }
        if (!config.getScope || !config.authorizeScope) return new Response("Not Found", { status: 404 });
        url.pathname = `/sync/${match[2]}`;
      }
      const reader = new EdgeSegmentReader(r2, config.segmentCodec, {
        storagePrefix: scopeKey && scopeStoragePrefix(auth.workspaceId, scopeKey, config.keyPrefixMode),
        schemaVersion: serverSchemaVersion,
        migrations: config.migrations,
        keyPrefixMode: config.keyPrefixMode,
        levelsCache,
        indexCaches,
        ...(packStore ? { objectStore: packStore } : {}),
      });
      const partReader = new PartitionedEdgeSegmentReader(r2, config.segmentCodec, {
        schemaVersion: serverSchemaVersion,
        keyPrefixMode: config.keyPrefixMode,
        levelsCache,
        indexCaches,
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

      let scope: ScopeClient | undefined;
      let scopeGroups: string[] | undefined;
      let acl: ScopeAcl | undefined;
      const allowedRead = (groups: readonly string[]) => !acl || scopeAclAllows(acl, groups);
      if (scopeKey) {
        const access = await config.authorizeScope!(auth, scopeKey, env);
        if (!access.allowed) return new Response("Forbidden", { status: 403 });
        if (!access.acl) return new Response("Missing scope ACL", { status: 500 });
        acl = access.acl;
        if (!allowedRead(auth.syncGroups)) return new Response("Forbidden", { status: 403 });
        const gone = () => wireOrJsonResponse({ error: "scope_deleted" }, wantsBinary, 410);
        if (await rawR2.get(scopeTombstoneKey(auth.workspaceId, scopeKey, config.keyPrefixMode))) return gone();
        const cold = access.cold && !["/sync/ws", "/sync/mutate", "/sync/delta"].includes(url.pathname);
        if (!cold) {
          scope = config.getScope!(env, auth.workspaceId, scopeKey);
          if (await scope.isDeleted()) return gone();
          acl = await scope.updateScopeAcl(acl);
          if (!allowedRead(auth.syncGroups)) return new Response("Forbidden", { status: 403 });
        }
        scopeGroups = acl.public ? [] : acl.syncGroups;
        if (url.pathname === "/sync/ws") {
          return config.upgradeToScope?.(request, env, auth, scopeKey, acl, !!access.readOnly) ?? new Response("Scope upgrade unavailable", { status: 404 });
        }
        if (url.pathname === "/sync/mutate" && access.readOnly) return new Response("Forbidden", { status: 403 });
        if (url.pathname === "/sync/jobs") {
          if (request.method !== "POST") return new Response("Method Not Allowed", { status: 405 });
          if (access.readOnly) return new Response("Forbidden", { status: 403 });
          if (!scope?.remoteJob) return new Response("Not Found", { status: 404 });
          const body = await request.json().catch(() => null) as RemoteJobRequest | null;
          if (!body || typeof body !== "object") return new Response("Invalid job request", { status: 400 });
          const answer = await scope.remoteJob({ userId: auth.userId, syncGroups: auth.syncGroups }, body);
          const error = "error" in answer ? answer.error : "";
          return Response.json(answer, { status: !error ? 200 : error === "forbidden" ? 403 : error === "lease_lost" ? 409 : 400 });
        }
        if (url.pathname === "/sync/bootstrap" && request.method === "GET") {
          const all = async () => {
            const hot = scope ? await scope.readScopeHotRows() : [];
            const result = await reader.readScopeBootstrap(auth.workspaceId, hot, scopeGroups!);
            result.rows = result.rows.filter(r => config.schema.models[r.key.model]?.syncMode !== "server-only");
            return result;
          };
          const models = Object.entries(config.schema.models).filter(([, m]) => m.scope?.kind === scopeKind && m.syncMode !== "server-only");
          const parts = models.flatMap(([name, m]) => m.scope!.load === "partial" ? [name] : []);
          // Only a client that loads the rest itself says `partial=1`: others need every row.
          if (parts.length && url.searchParams.get("partial") === "1") {
            const result = await readInstantBootstrap({
              reader, workspaceId: auth.workspaceId, schema: config.schema,
              models: { whole: models.flatMap(([name]) => parts.includes(name) ? [] : [name]), parts },
              tail: model => scope ? scope.readScopeTail(model).then(snapshot => ({ "": snapshot })) : {},
              ...(scope && { head: () => scope!.getHeadSeq() }),
              fallback: async () => {
                const wanted = (r: { key: RowKey }) => !parts.includes(r.key.model) && config.schema.models[r.key.model]?.syncMode !== "server-only";
                const stream = await reader.streamScopeBootstrap(auth.workspaceId, scope ? await scope.readScopeHotRows() : [], scopeGroups!);
                if (!stream) {
                  const result = await all();
                  return { ...result, rows: result.rows.filter(wanted) };
                }
                const rows: Array<{ key: RowKey; row: RowState }> = [];
                for await (const batch of stream.rows) rows.push(...batch.filter(wanted));
                return { headSeq: stream.headSeq, rows };
              },
            });
            for (const r of result.rows) r.row = { ...r.row, syncGroups: scopeGroups };
            return wireOrJsonResponse({ ...result, schemaVersion: serverSchemaVersion, partitionSeqs: { [`$scope:${scopeKey}`]: result.headSeq }, syncGroups: auth.syncGroups }, wantsBinary);
          }
          // The ID before the rows, as in `readInstantBootstrap`.
          const ids = scope ? await dataIdsOf(() => scope!.getHeadSeq()) : {};
          const streamsBinary = (request.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_STREAM_ACCEPT);
          if (!wantsBinary || streamsBinary) {
            const hot = scope ? await scope.readScopeHotRows() : [];
            const stream = await reader.streamScopeBootstrap(auth.workspaceId, hot, scopeGroups!);
            if (stream) {
              const { rows, ...head } = stream;
              return streamedRows({ ...head, ...ids, partitionSeqs: { [`$scope:${scopeKey}`]: head.headSeq }, syncGroups: auth.syncGroups }, rows,
                r => config.schema.models[r.key.model]?.syncMode !== "server-only", streamsBinary);
            }
          }
          const result = await all();
          return wireOrJsonResponse({ ...result, ...ids, partitionSeqs: { [`$scope:${scopeKey}`]: result.headSeq }, syncGroups: auth.syncGroups }, wantsBinary);
        }
        if (url.pathname === "/sync/delta" && (request.method === "GET" || request.method === "POST")) {
          const after = Number(url.searchParams.get("lastSeq") ?? 0);
          const options = await deltaOptions(url, request);
          if (!options) return new Response("Invalid delta options", { status: 400 });
          const { limit, through } = options;
          let delta = await scope!.readScopeDelta(after, { limit, through });
          if (delta.rebootstrapRequired && packStore && config.packCatchUp !== false) {
            delta = await readDeltaFromPacksAt({ r2, packStore, prefix: reader.prefix(auth.workspaceId), levelsCache }, after, undefined,
              { limit, through, hotTail: (n, remaining) => scope!.readScopeDelta(n, { limit: remaining, through }) });
          }
          return wireOrJsonResponse(withGroups(stampScopeDelta(delta, scopeKey, acl), auth.syncGroups), wantsBinary);
        }
      }
      const validModel = (name: string, query = false) => {
        const m = config.schema.models[name];
        return Object.hasOwn(config.schema.models, name) && m?.scope?.kind === scopeKind && m?.syncMode !== "server-only" && (query || m?.syncMode !== "query-only");
      };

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

      // One tail per model and request (a partial batch shares it), unless
      // the reader asks for a fresher one.
      const tails = new Map<string, Promise<Record<string, TailSnapshot>>>();
      const tail: TailSource = (model, partitionIds, fresh) => {
        if (scopeKey) return scope ? scope.readScopeTail(model).then(snapshot => ({ "": snapshot })) : {};
        if (hotReadSource === "r2-only") return {};
        const key = JSON.stringify([model, ...partitionIds]);
        let snapshot = fresh ? undefined : tails.get(key);
        if (!snapshot) {
          snapshot = Promise.resolve(config.getSequencer(env, auth.workspaceId).readTail(model, partitionIds));
          tails.set(key, snapshot);
          snapshot.catch(() => tails.delete(key));
        }
        return snapshot;
      };
      // The owner's root, when it runs in this process (queries of a workspace without partitions).
      const heldRoot = (): { manifest?: () => ResolvedManifest | null } => {
        if (scopeKey || hotReadSource === "r2-only") return {};
        const seq = config.getSequencer(env, auth.workspaceId);
        return seq.currentResolvedManifest ? { manifest: () => seq.currentResolvedManifest!() } : {};
      };

      const readPartialFor = (r: {
        model: string;
        indexName: string;
        keyValue: string;
        syncGroups?: string[];
        limit?: number;
        cursor?: QueryCursor;
      }) => {
        const syncGroups = resolveEffectiveGroups(auth.syncGroups, r.syncGroups, auth.allSyncGroups);
        if (scopeKey) return reader.readPartial({ ...r, workspaceId: auth.workspaceId, schema: config.schema, syncGroups: undefined, tail }).then(result => {
          for (const item of result.rows) item.row.syncGroups = scopeGroups!;
          return withGroups(result, syncGroups);
        });
        const partitions = config.resolvePartitions?.({ ...auth, syncGroups });
        const base = { ...r, schema: config.schema, syncGroups, tail };
        return (partitions && partitions.length > 0
          ? partReader.readPartial({ ...base, workspaceId: auth.workspaceId, partitionIds: partitions })
          : reader.readPartial({ ...base, ...heldRoot(), workspaceId: auth.workspaceId })).then(result => withGroups(result, syncGroups));
      };

      if (url.pathname === "/sync/ws") {
        return config.upgradeToFanout(request, env, auth, shardKey);
      }

      if (url.pathname === "/sync/bootstrap" && request.method === "GET") {
        const partitions = config.resolvePartitions?.(auth);
        const seq = config.getSequencer(env, auth.workspaceId);
        const head = seq.getHeadSeq && (() => seq.getHeadSeq!(auth.syncGroups));
        // A bootstrap carries the instant models (a client holds them whole and subscribes to
        // them with their model hash); the others load by slice (`/sync/partial`).
        const instant = new Set(instantModelNames(config.schema));
        const instantOnly = <T extends { rows: Array<{ key: RowKey }> }>(result: T): T => ({
          ...result,
          rows: result.rows.filter((r) => instant.has(r.key.model)),
        });
        if (partitions && partitions.length > 0) {
          // The ID before the rows, as in `readInstantBootstrap`.
          const ids = await dataIdsOf(head);
          const result = await partReader.readBootstrap(
            auth.workspaceId,
            partitions,
            auth.syncGroups,
            await loadHotRows(),
          );
          return wireOrJsonResponse({ ...instantOnly(result), ...ids, syncGroups: auth.syncGroups }, wantsBinary);
        }
        const result = await readInstantBootstrap({
          reader,
          workspaceId: auth.workspaceId,
          schema: config.schema,
          syncGroups: auth.syncGroups,
          tail,
          head,
          fallback: async () => instantOnly(await reader.readBootstrap(auth.workspaceId, auth.syncGroups, await loadHotRows())),
        });
        return wireOrJsonResponse({ ...result, schemaVersion: serverSchemaVersion, syncGroups: auth.syncGroups }, wantsBinary);
      }

      if (url.pathname === "/sync/partial" && request.method === "GET") {
        const model = url.searchParams.get("model");
        const indexName = url.searchParams.get("index");
        const keyValue = url.searchParams.get("value");
        if (!model || !indexName || keyValue === null) {
          return new Response("Missing model, index, or value query param", { status: 400 });
        }
        if (!validModel(model)) {
          return wireOrJsonResponse({ error: `unknown model: ${model}` }, wantsBinary, 400);
        }
        const limitRaw = url.searchParams.get("limit");
        const cursorRaw = url.searchParams.get("cursor");
        let cursor: QueryCursor | undefined;
        try {
          cursor = cursorRaw ? fromWireCursor(JSON.parse(cursorRaw) as WireQueryCursor) : undefined;
        } catch {
          return new Response("Invalid cursor", { status: 400 });
        }
        return await queryResponse(wantsBinary, () =>
          readPartialFor({ model, indexName, keyValue, ...(limitRaw ? { limit: Number(limitRaw) } : {}), ...(cursor ? { cursor } : {}) }),
        );
      }

      if (url.pathname === "/sync/partial-batch" && request.method === "POST") {
        const ct = request.headers.get("content-type") ?? "";
        const body = ct.includes(SYNCBASE_BINARY_MIME)
          ? decodeWire<{
              requests: Array<{ model: string; indexName: string; keyValue: string; syncGroups?: string[] }>;
            }>(new Uint8Array(await request.arrayBuffer()))
          : ((await request.json()) as {
              requests?: Array<{ model: string; indexName: string; keyValue: string; syncGroups?: string[] }>;
            });
        const reqs = Array.isArray(body?.requests) ? body.requests : [];
        if (reqs.length === 0) {
          return wireOrJsonResponse({ results: [] }, wantsBinary);
        }
        for (const r of reqs) {
          if (r.syncGroups !== undefined && !validSyncGroups(r.syncGroups)) return new Response("Invalid syncGroups", { status: 400 });
          if (!allowedRead(resolveEffectiveGroups(auth.syncGroups, r.syncGroups, auth.allSyncGroups))) return new Response("Forbidden", { status: 403 });
          if (!validModel(r.model)) {
            return wireOrJsonResponse({ error: `unknown model: ${r.model}` }, wantsBinary, 400);
          }
        }
        return await queryResponse(wantsBinary, async () => ({
          results: await Promise.all(reqs.map((r) => readPartialFor(r))),
        }));
      }

      if (
        request.method === "POST" &&
        (url.pathname === "/sync/query" ||
          url.pathname === "/sync/aggregate" ||
          url.pathname === "/sync/explain")
      ) {
        let parsed: { spec: QuerySpec; analyze: boolean; syncGroups?: string[] };
        try {
          parsed = await readDeclarativeBody(request);
        } catch (err) {
          return wireOrJsonResponse({ error: errorMessage(err) }, wantsBinary, 400);
        }
        const { spec, analyze } = parsed;
        const syncGroups = resolveEffectiveGroups(auth.syncGroups, parsed.syncGroups, auth.allSyncGroups);
        if (!allowedRead(syncGroups)) return new Response("Forbidden", { status: 403 });
        if (!validModel(spec.model, true)) {
          return wireOrJsonResponse({ error: `unknown model: ${spec.model}` }, wantsBinary, 400);
        }
        if (url.pathname === "/sync/aggregate" && !spec.aggregate) {
          return wireOrJsonResponse(
            { error: "invalid query: POST /sync/aggregate requires spec.aggregate" },
            wantsBinary,
            400,
          );
        }
        const queryOnly = config.schema.models[spec.model]?.syncMode === "query-only";
        if (queryOnly && !config.resolveQueryOnlyPartitions) {
          return wireOrJsonResponse({ error: "query-only model requires resolveQueryOnlyPartitions" }, wantsBinary, 400);
        }
        const answer = async (): Promise<object> => {
          const base = {
            workspaceId: auth.workspaceId,
            schema: config.schema,
            spec,
            syncGroups: scopeKey ? undefined : syncGroups,
            tail: queryOnly && config.readQueryOnlyTail ? ((model, ids, fresh) => config.readQueryOnlyTail!(model, ids, fresh, auth.workspaceId)) satisfies TailSource : tail,
          };
          const readerAuth = { ...auth, syncGroups };
          const partitions = queryOnly ? await config.resolveQueryOnlyPartitions!(readerAuth, spec.model, env) : scopeKey ? undefined : config.resolvePartitions?.(readerAuth);
          if (queryOnly && !partitions?.length) return spec.aggregate ? { groups: [], totalGroups: 0, hasNext: false, headSeq: 0 }
            : { hits: [], hasNext: false, headSeq: 0, ...(spec.includeTotal && { total: 0 }) };
          if (partitions && partitions.length > 0) {
            // One execution over every partition, merged in the engine.
            const partBase = { ...base, partitionIds: partitions };
            return url.pathname === "/sync/query"
              ? await partReader.readDeclarativeQuery(partBase)
              : url.pathname === "/sync/aggregate"
                ? await partReader.readDeclarativeAggregate(partBase)
                : await partReader.readDeclarativeExplain({ ...partBase, analyze });
          }
          const own = { ...base, ...heldRoot() };
          if (scopeKey && url.pathname === "/sync/query") {
            const result = await reader.readDeclarativeQuery(own);
            for (const hit of result.hits) if (hit.row) hit.row.syncGroups = scopeGroups!;
            return result;
          }
          // The engine writes the response body itself: `SBW1` bytes or JSON text.
          if (url.pathname === "/sync/query") {
            return wantsBinary
              ? new WireBytes(await reader.readDeclarativeQueryWire(own))
              : new JsonText(await reader.readDeclarativeQueryJson(own));
          }
          if (url.pathname === "/sync/aggregate") {
            return wantsBinary
              ? new WireBytes(await reader.readDeclarativeAggregateWire(own))
              : new JsonText(await reader.readDeclarativeAggregateJson(own));
          }
          return await reader.readDeclarativeExplain({ ...own, analyze });
        };
        return await queryResponse(wantsBinary, async () => {
          const result = await answer();
          return url.pathname === "/sync/explain" ? result : withGroups(result, syncGroups);
        });
      }

      if (url.pathname === "/sync/delta" && (request.method === "GET" || request.method === "POST")) {
        const afterSeq = Number(url.searchParams.get("lastSeq") ?? "0");
        const options = await deltaOptions(url, request);
        if (!options) return new Response("Invalid delta options", { status: 400 });
        const { limit, partitionSeqs, subscriptions, through } = options;
        const page = (batch: ServerBatch) => wireOrJsonResponse(withGroups(batch, auth.syncGroups), wantsBinary);
        // An owner certifies the handshake cut and the set of authorized partitions.
        if (!through && !partitionSeqs && !config.resolvePartitions && config.getFanout) {
          const fanout = config.getFanout(env, auth.workspaceId, shardKey);
          const mirror = await fanout.readDelta?.(afterSeq, auth.syncGroups, options);
          if (mirror?.hit && mirror.batch) return page(mirror.batch);
        }
        const seq = config.getSequencer(env, auth.workspaceId);
        const delta = await seq.readDelta(afterSeq, auth.syncGroups, options);
        // Behind the hot WAL: catch up from delta packs when that is cheaper
        // than a bootstrap, with the sequencer supplying only the hot tail.
        const partitioned = partitionSeqs !== undefined || (config.resolvePartitions?.(auth).length ?? 0) > 0;
        if (delta.rebootstrapRequired && packStore && config.packCatchUp !== false && !partitioned) {
          const packed = await reader.readDeltaFromPacks(auth.workspaceId, afterSeq, auth.syncGroups, {
            factor: config.catchUpFactor,
            limit,
            subscriptions, through,
            hotTail: (flushedSeq, remaining) => seq.readDelta(flushedSeq, auth.syncGroups, { subscriptions, through, limit: remaining }),
          });
          if (!packed.rebootstrapRequired) return page(packed);
        }
        const behind = delta.rebootstrapPartitions ?? [];
        // Cross-partition tails have already folded their evictions. Only concatenate whole pages.
        if (partitioned && (limit || through)) return page(delta);
        if (delta.rebootstrapRequired && packStore && config.packCatchUp !== false && partitioned && behind.length > 0) {
          // Partitioned: catch each partition that fell behind up from its own
          // packs, and keep what the other partitions answered. One partition
          // that cannot be caught up sends the client to a bootstrap, as before.
          const packed = await Promise.all(
            behind.map(async (pid) => {
              const cursor = partitionSeqs ? partitionSeqs[pid] ?? 0 : afterSeq;
              const batch = await partReader.readDeltaFromPacks(auth.workspaceId, pid, cursor, auth.syncGroups, {
                subscriptions,
                factor: config.catchUpFactor,
                hotTail: async (flushedSeq) => {
                  const tail = await seq.readDelta(flushedSeq, auth.syncGroups, {
                    partitionSeqs: { [pid]: flushedSeq },
                    subscriptions,
                  });
                  const stillBehind = tail.rebootstrapPartitions
                    ? tail.rebootstrapPartitions.includes(pid)
                    : tail.rebootstrapRequired === true;
                  return {
                    events: tail.events.filter((ev) => (ev.partitionId ?? tail.partitionId) === pid),
                    evictedKeys: tail.evictedKeys?.filter(k => (k.partitionId ?? tail.partitionId) === pid),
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
            const evictedKeys = (delta.evictedKeys ?? []).filter(k => !caughtUp.has(k.partitionId ?? ""));
            for (const { pid, batch } of packed) {
              events.push(...batch.events);
              mergedSeqs[pid] = batch.headSeq;
              evictedKeys.push(...batch.evictedKeys ?? []);
            }
            const merged: ServerBatch = {
              events,
              rejected: [],
              headSeq: Math.max(0, ...Object.values(mergedSeqs)),
              partitionSeqs: mergedSeqs,
              rebootstrapRequired: false,
              hasMore: delta.hasMore === true,
              ...(evictedKeys.length > 0 ? { evictedKeys } : {}),
            };
            return page(merged);
          }
        }
        return page(delta);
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

        if (scope) {
          try { return wireOrJsonResponse(await scope.submitMutations(commitEntry), wantsBinary); }
          catch (err) {
            if (errorMessage(err) === "scope_deleted") return wireOrJsonResponse({ error: "scope_deleted" }, wantsBinary, 410);
            throw err;
          }
        }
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
        // What a command wrote belongs to the replication stream. Returning
        // expansions here would bypass the caller's row and subscription filters.
        // A command whose ID was used before is committed under another one.
        const own = new Set(commitEntry.mutations.map(m => m.clientEventId));
        for (const id of batch.ackedClientEventIds ?? []) own.delete(id);
        const events = batch.events.filter(ev => ev.clientEventId && own.has(ev.clientEventId));
        if (events.length !== batch.events.length || (!events.length && batch.ackedClientEventIds?.length)) {
          return wireOrJsonResponse(mutationResponse({ events, rejected: batch.rejected,
            ackedClientEventIds: batch.ackedClientEventIds, headSeq: 0 }), wantsBinary);
        }
        return wireOrJsonResponse(mutationResponse(batch), wantsBinary);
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
): Promise<{ spec: QuerySpec; analyze: boolean; syncGroups?: string[] }> {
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
  if (obj.syncGroups !== undefined && !validSyncGroups(obj.syncGroups)) {
    throw new Error("syncGroups must be an array of strings without commas");
  }
  return {
    spec: spec as unknown as QuerySpec,
    analyze: obj.analyze === true,
    ...(obj.syncGroups ? { syncGroups: obj.syncGroups as string[] } : {}),
  };
}

/**
 * `POST /sync/query` and `POST /sync/aggregate` for a server that routes its own requests (the
 * standalone server, a dev server): the declarative read a client's views of partial models
 * are answered with (RFC 0004 section 6.8), over the caller's groups or the ones of them the
 * body names. Returns the payload and its HTTP status (400: the request is the client's
 * mistake); a storage fault throws.
 */
export async function answerDeclarativeRead(
  request: Request,
  opts: {
    reader: EdgeSegmentReader;
    workspaceId: string;
    schema: SchemaDescriptor;
    /** The caller's authorized groups. */
    syncGroups: readonly string[];
    tail?: TailSource;
  },
): Promise<{ status: 200 | 400; payload: unknown }> {
  const aggregate = new URL(request.url).pathname.endsWith("/aggregate");
  try {
    const body = await readDeclarativeBody(request);
    if (!Object.hasOwn(opts.schema.models, body.spec.model) || opts.schema.models[body.spec.model]!.syncMode === "server-only") throw new Error(`unknown model: ${body.spec.model}`);
    if (aggregate && !body.spec.aggregate) throw new Error("invalid query: POST /sync/aggregate requires spec.aggregate");
    const syncGroups = resolveEffectiveGroups(opts.syncGroups, body.syncGroups);
    const base = {
      workspaceId: opts.workspaceId,
      schema: opts.schema,
      spec: body.spec,
      syncGroups,
      ...(opts.tail ? { tail: opts.tail } : {}),
    };
    return { status: 200, payload: withGroups(aggregate ? await opts.reader.readDeclarativeAggregate(base) : await opts.reader.readDeclarativeQuery(base), syncGroups) };
  } catch (err) {
    if (err instanceof DeclarativeQueryError && !err.clientError) throw err;
    if (err instanceof IndexBuildingError || err instanceof IndexReadRetryError) throw err;
    return { status: 400, payload: { error: errorMessage(err) } };
  }
}

/**
 * Answer a query or partial load: a client error (bad spec, limit, cursor)
 * is HTTP 400, an index built for another schema version (a reindex in
 * progress) or an index that changed faster than a read could settle a
 * retryable 503.
 */
async function queryResponse(binary: boolean, run: () => Promise<unknown>): Promise<Response> {
  try {
    return wireOrJsonResponse(await run(), binary);
  } catch (err) {
    if (err instanceof DeclarativeQueryError && err.clientError) {
      return wireOrJsonResponse({ error: err.message }, binary, 400);
    }
    if (err instanceof IndexBuildingError || err instanceof IndexReadRetryError) {
      return new Response(JSON.stringify({ error: err.message, retryable: true }), {
        status: 503,
        headers: { "content-type": "application/json", "retry-after": "1" },
      });
    }
    throw err;
  }
}

/** A JSON response body written already (`responseJson`). */
class JsonText {
  constructor(readonly text: string) {}
}

/** An `SBW1` response body written already (`encodeWire`). */
class WireBytes {
  constructor(readonly bytes: Uint8Array<ArrayBuffer>) {}
}

/** An answer to a read, with the sync groups it covers (RFC 0007). */
export function withGroups<T extends object>(answer: T, syncGroups: readonly string[]): T & { syncGroups?: string[] } {
  if (answer instanceof JsonText) return new JsonText(`${answer.text.slice(0, -1)},"syncGroups":${JSON.stringify(syncGroups)}}`) as unknown as T;
  if (answer instanceof WireBytes) {
    // `SBW1` counts an object's fields in front of it (byte 5, below 128 here), so one more goes at its end.
    const field = encodeWire({ syncGroups }).subarray(6);
    const bytes = new Uint8Array(answer.bytes.length + field.length);
    bytes.set(answer.bytes);
    bytes.set(field, answer.bytes.length);
    bytes[5]!++;
    return new WireBytes(bytes) as unknown as T;
  }
  return { ...answer, syncGroups: [...syncGroups] };
}

/** `{...head, rows: [...]}` a batch at a time. An error on the way breaks the response off, and the client asks again. */
function streamedRows<T>(head: Record<string, unknown>, batches: AsyncGenerator<T[]>, keep: (row: T) => boolean, binary: boolean): Response {
  const text = new TextEncoder();
  let begun = false, comma = "";
  const json = {
    start: () => text.encode(`${responseJson(head).slice(0, -1)},"rows":[`),
    items(rows: T[]) { const out = comma + rows.map((r) => responseJson(r)).join(","); comma = ","; return text.encode(out); },
    end: () => text.encode("]}"),
  };
  const as = binary ? { ...wireStream, start: () => wireStream.start(head, "rows") } : json;
  const body = new ReadableStream<Uint8Array>({
    async pull(to) {
      if (!begun) { begun = true; to.enqueue(as.start()); return; }
      for (;;) {
        const { done, value } = await batches.next();
        if (done) { to.enqueue(as.end()); to.close(); return; }
        const rows = value.filter(keep);
        if (rows.length) { to.enqueue(as.items(rows)); return; }
      }
    },
    async cancel() { await batches.return(undefined); },
  }, { highWaterMark: 0 });
  return new Response(body, { headers: { "content-type": binary ? SYNCBASE_BINARY_MIME : "application/json" } });
}

function wireOrJsonResponse(payload: unknown, binary: boolean, status = 200): Response {
  if (payload instanceof JsonText) {
    return new Response(payload.text, { status, headers: { "content-type": "application/json" } });
  }
  if (payload instanceof WireBytes) {
    return new Response(payload.bytes, { status, headers: { "content-type": SYNCBASE_BINARY_MIME } });
  }
  if (binary) {
    return new Response(encodeWire(payload), {
      status,
      headers: { "content-type": SYNCBASE_BINARY_MIME },
    });
  }
  return new Response(responseJson(payload), {
    status,
    headers: { "content-type": "application/json" },
  });
}
