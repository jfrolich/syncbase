/**
 * `syncbase serve`: run one replica of a multi-node cluster (the default), or
 * a standalone single-workspace server, from flags and environment variables.
 *
 * `startSyncbaseServe` only starts the server and returns a handle. Signal
 * handling and exit codes live in the CLI entrypoint (`runCli`).
 */

import path from "node:path";
import {
  type AuthenticatedUser,
  type KeyPrefixMode,
  type NodeLeaseLostReason,
  createJwtAuthenticator,
} from "@syncbase/cf";
import { type CommandDefinition, MigrationRegistry, type ModelClass, type SchemaDescriptor } from "@syncbase/client";
import {
  type ClusterSyncbaseServer,
  FileSystemObjectStore,
  S3ObjectStore,
  createClusterSyncbaseServer,
  createStandaloneSyncbaseServer,
} from "@syncbase/node";
import { type SchemaIR, schemaIRToDescriptor } from "@syncbase/schema";
import { loadSchemaIRFromInput, parseFlags } from "./shared.ts";

export const SERVE_USAGE = [
  "Usage: syncbase serve --schema <models.ts|schema.ts|syncbase.lock.json> (--jwt-secret <s> | --dev-auth) [flags]",
  "",
  "  --mode cluster|standalone   cluster replica (default) or a single-workspace server",
  "  --schema <path>             @model classes, a defineSchema module, or a lockfile",
  "  --port <n>                  default 8080                     [PORT]",
  "  --hostname <host>           default 0.0.0.0                  [HOST]",
  "  --advertise <url>           address other replicas reach this one at,",
  "                              default http://<hostname>:<port> [SYNCBASE_ADVERTISE_URL]",
  "  --data-dir <dir>            local scratch space, default .syncbase-data [SYNCBASE_DATA_DIR]",
  "  --wal-mode follower|epoch   default follower                 [SYNCBASE_WAL_MODE]",
  "",
  "Object store (shared by every replica):",
  "  --s3-bucket <name>          use S3 / R2 / MinIO              [S3_BUCKET]",
  "  --s3-endpoint <url>                                          [S3_ENDPOINT]",
  "  --s3-region <region>        default auto                     [AWS_REGION]",
  "  --s3-access-key <id>                                         [AWS_ACCESS_KEY_ID]",
  "  --s3-secret-key <secret>                                     [AWS_SECRET_ACCESS_KEY]",
  "  --s3-prefix <prefix>        key prefix inside the bucket     [S3_PREFIX]",
  "  --object-dir <dir>          without a bucket: a directory, default <data-dir>/objects",
  "                              (replicas on one machine share it)",
  "",
  "Authentication (one is required):",
  "  --jwt-secret <secret>       HS256 tokens from `syncbase token` [SYNCBASE_JWT_SECRET]",
  "  --dev-auth                  trust x-user / x-workspace / x-groups headers or",
  "                              ?user=&workspace=&groups=. Local development only.",
  "",
  "Cluster mode:",
  "  --cluster-peers <urls>      comma-separated addresses of the other replicas [SYNCBASE_CLUSTER_PEERS]",
  "  --cluster-secret <secret>   required on replica-to-replica requests [SYNCBASE_CLUSTER_SECRET]",
  "  --node-name <name>          prefix of the node id            [SYNCBASE_NODE_NAME]",
  "  --idle-evict-ms <n>         release a workspace idle this long (0: never)",
  "  --gc-interval-ms <n>        garbage collection interval (0: never)",
  "  --key-prefix-mode plain|hashed",
  "",
  "Standalone mode:",
  "  --workspace <id>            the one workspace served, default \"default\" [SYNCBASE_WORKSPACE]",
  "",
  "SIGTERM / SIGINT drain and exit 0. A lost node lease exits 3: restart the process.",
].join("\n");

/** Bad flags or environment: the CLI prints the message with the usage and exits 1. */
export class ServeUsageError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ServeUsageError";
  }
}

export type ServeMode = "cluster" | "standalone";

export interface ServeS3Config {
  bucket: string;
  endpoint: string;
  region: string;
  accessKeyId: string;
  secretAccessKey: string;
  keyPrefix?: string;
}

export interface ServeConfig {
  mode: ServeMode;
  schemaPath: string;
  port: number;
  hostname: string;
  /** `undefined`: the server advertises `http://<hostname>:<port>` with the port it bound. */
  advertiseUrl?: string;
  dataDir: string;
  walMode: "follower" | "epoch";
  /** `undefined`: objects live in `objectDir`. */
  s3?: ServeS3Config;
  objectDir: string;
  jwtSecret?: string;
  devAuth: boolean;
  clusterPeers: string[];
  clusterSecret?: string;
  nodeName?: string;
  idleEvictMs?: number;
  gcIntervalMs?: number;
  keyPrefixMode?: KeyPrefixMode;
  /** Standalone mode: the workspace served. */
  workspaceId: string;
}

const VALUE_FLAGS = new Set([
  "mode",
  "schema",
  "port",
  "hostname",
  "advertise",
  "data-dir",
  "wal-mode",
  "s3-bucket",
  "s3-endpoint",
  "s3-region",
  "s3-access-key",
  "s3-secret-key",
  "s3-prefix",
  "object-dir",
  "jwt-secret",
  "cluster-peers",
  "cluster-secret",
  "node-name",
  "idle-evict-ms",
  "gc-interval-ms",
  "key-prefix-mode",
  "workspace",
]);

type Env = Record<string, string | undefined>;

/** Flags win over environment variables; an empty value counts as unset. */
export function parseServeConfig(argv: readonly string[], env: Env = process.env): ServeConfig {
  const flags = parseFlags([...argv]);
  for (const [name, value] of Object.entries(flags)) {
    if (name === "dev-auth") {
      if (value !== "true") throw new ServeUsageError("--dev-auth takes no value");
      continue;
    }
    if (!VALUE_FLAGS.has(name)) throw new ServeUsageError(`unknown flag --${name}`);
    if (value === "true") throw new ServeUsageError(`--${name} needs a value`);
  }
  const get = (flag: string, envName?: string): string | undefined =>
    flags[flag] || (envName ? env[envName] : undefined) || undefined;
  const int = (flag: string, envName: string | undefined, max = Number.MAX_SAFE_INTEGER): number | undefined => {
    const raw = get(flag, envName);
    if (raw === undefined) return undefined;
    const n = Number(raw);
    if (!Number.isInteger(n) || n < 0 || n > max) {
      throw new ServeUsageError(`--${flag} must be a whole number between 0 and ${max} (got "${raw}")`);
    }
    return n;
  };
  const oneOf = <T extends string>(flag: string, envName: string | undefined, allowed: readonly T[]): T | undefined => {
    const raw = get(flag, envName);
    if (raw !== undefined && !allowed.includes(raw as T)) {
      throw new ServeUsageError(`--${flag} must be ${allowed.join(" or ")} (got "${raw}")`);
    }
    return raw as T | undefined;
  };

  const mode = oneOf("mode", undefined, ["cluster", "standalone"] as const) ?? "cluster";
  const walMode = oneOf("wal-mode", "SYNCBASE_WAL_MODE", ["follower", "epoch"] as const) ?? "follower";
  const keyPrefixMode = oneOf("key-prefix-mode", undefined, ["plain", "hashed"] as const);

  const schemaPath = get("schema");
  if (!schemaPath) throw new ServeUsageError("--schema <path> is required");

  const jwtSecret = get("jwt-secret", "SYNCBASE_JWT_SECRET");
  const devAuth = flags["dev-auth"] === "true";
  if (!jwtSecret && !devAuth) {
    throw new ServeUsageError("no authentication: pass --jwt-secret (or SYNCBASE_JWT_SECRET), or --dev-auth for local development");
  }
  if (jwtSecret && devAuth) throw new ServeUsageError("--dev-auth and a JWT secret exclude each other");

  const dataDir = path.resolve(get("data-dir", "SYNCBASE_DATA_DIR") ?? ".syncbase-data");
  const bucket = get("s3-bucket", "S3_BUCKET");
  let s3: ServeS3Config | undefined;
  if (bucket) {
    if (flags["object-dir"]) throw new ServeUsageError("--object-dir and an S3 bucket exclude each other");
    const endpoint = get("s3-endpoint", "S3_ENDPOINT");
    const accessKeyId = get("s3-access-key", "AWS_ACCESS_KEY_ID");
    const secretAccessKey = get("s3-secret-key", "AWS_SECRET_ACCESS_KEY");
    if (!endpoint) throw new ServeUsageError("an S3 bucket needs --s3-endpoint (or S3_ENDPOINT)");
    if (!accessKeyId || !secretAccessKey) {
      throw new ServeUsageError(
        "an S3 bucket needs --s3-access-key and --s3-secret-key (or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY)",
      );
    }
    const keyPrefix = get("s3-prefix", "S3_PREFIX");
    s3 = {
      bucket,
      endpoint,
      region: get("s3-region", "AWS_REGION") ?? "auto",
      accessKeyId,
      secretAccessKey,
      ...(keyPrefix ? { keyPrefix } : {}),
    };
  }

  const advertise = get("advertise", "SYNCBASE_ADVERTISE_URL");
  if (advertise !== undefined && !/^https?:\/\//.test(advertise)) {
    throw new ServeUsageError(`--advertise must be an http(s) URL (got "${advertise}")`);
  }
  const clusterSecret = get("cluster-secret", "SYNCBASE_CLUSTER_SECRET");
  const nodeName = get("node-name", "SYNCBASE_NODE_NAME");
  const idleEvictMs = int("idle-evict-ms", undefined);
  const gcIntervalMs = int("gc-interval-ms", undefined);

  return {
    mode,
    schemaPath: path.resolve(schemaPath),
    port: int("port", "PORT", 65_535) ?? 8080,
    hostname: get("hostname", "HOST") ?? "0.0.0.0",
    ...(advertise !== undefined ? { advertiseUrl: advertise.replace(/\/+$/, "") } : {}),
    dataDir,
    walMode,
    ...(s3 ? { s3 } : {}),
    objectDir: path.resolve(get("object-dir") ?? path.join(dataDir, "objects")),
    ...(jwtSecret ? { jwtSecret } : {}),
    devAuth,
    clusterPeers: (get("cluster-peers", "SYNCBASE_CLUSTER_PEERS") ?? "")
      .split(",")
      .map((u) => u.trim().replace(/\/+$/, ""))
      .filter(Boolean),
    ...(clusterSecret ? { clusterSecret } : {}),
    ...(nodeName ? { nodeName } : {}),
    ...(idleEvictMs !== undefined ? { idleEvictMs } : {}),
    ...(gcIntervalMs !== undefined ? { gcIntervalMs } : {}),
    ...(keyPrefixMode ? { keyPrefixMode } : {}),
    workspaceId: get("workspace", "SYNCBASE_WORKSPACE") ?? "default",
  };
}

export interface LoadedServeSchema {
  /** `null` when only the module's `models` export could be used. */
  ir: SchemaIR | null;
  schema?: SchemaDescriptor;
  models?: ModelClass[];
  commands?: CommandDefinition<any>[];
}

function isCommandDefinition(value: unknown): value is CommandDefinition<any> {
  if (typeof value !== "object" || value === null) return false;
  const c = value as Partial<CommandDefinition>;
  return typeof c.name === "string" && typeof c.model === "string" && typeof c.apply === "function";
}

/**
 * The schema `syncbase serve` runs with: the descriptor of the IR that
 * `syncbase lock` and `syncbase codegen` read from the same file, so it works
 * for every model without loading a class.
 *
 * A TypeScript module is also imported for what a descriptor cannot carry:
 * the `defineCommand` handlers it exports (on their own or in arrays), which
 * the server must run, and a `models` array, used when the file cannot be
 * parsed statically. A lockfile has neither, so it serves no commands.
 */
export async function loadServeSchema(schemaPath: string): Promise<LoadedServeSchema> {
  const abs = path.resolve(schemaPath);
  let ir: SchemaIR | null = null;
  let irError: unknown = null;
  try {
    ir = await loadSchemaIRFromInput(abs);
  } catch (err) {
    irError = err;
  }
  let exported: Record<string, unknown> = {};
  if (!abs.endsWith(".json")) {
    try {
      exported = (await import(abs)) as Record<string, unknown>;
    } catch (err) {
      if (!ir) throw irError ?? err;
      // The schema itself was read statically; the module would only have added command handlers.
    }
  }
  const byName = new Map<string, CommandDefinition<any>>();
  for (const value of Object.values(exported)) {
    for (const candidate of Array.isArray(value) ? value : [value]) {
      if (isCommandDefinition(candidate)) byName.set(candidate.name, candidate);
    }
  }
  const withCommands = byName.size > 0 ? { commands: Array.from(byName.values()) } : {};
  if (ir) return { ir, schema: schemaIRToDescriptor(ir), ...withCommands };
  const models = Array.isArray(exported.models)
    ? (exported.models as unknown[]).filter((m): m is ModelClass => typeof m === "function")
    : [];
  if (models.length === 0) throw irError;
  return { ir: null, models, ...withCommands };
}

/** `--dev-auth`: whoever the request says it is. Never for a reachable deployment. */
export function createDevAuthenticator(): (req: Request) => AuthenticatedUser | null {
  return (req) => {
    const params = new URL(req.url).searchParams;
    const userId = params.get("user") ?? req.headers.get("x-user");
    if (!userId) return null;
    const groups = params.get("groups") ?? req.headers.get("x-groups");
    return {
      userId,
      workspaceId: params.get("workspace") ?? req.headers.get("x-workspace") ?? "default",
      syncGroups: groups !== null ? groups.split(",").map((g) => g.trim()).filter(Boolean) : [`user:${userId}`],
    };
  };
}

export interface StartServeOptions {
  /** Environment for the flag fallbacks (default `process.env`). */
  env?: Env;
  /**
   * Cluster mode: the node lease was lost and the replica stopped serving.
   * It is logged to stderr first; the CLI then exits with code 3.
   */
  onLeaseLost?: (reason: NodeLeaseLostReason) => void;
  /** Startup line (default `console.log`). */
  log?: (line: string) => void;
  /** Errors (default `console.error`). */
  logError?: (line: string) => void;
}

interface ServeHandleBase {
  config: ServeConfig;
  url: string;
  port: number;
  /**
   * Drain and stop. Cluster mode: `stop({ release: true })` unless `release:
   * false` asks for a crash-like stop. Standalone mode: `close()`.
   */
  stop(opts?: { release?: boolean }): Promise<void>;
}

export type SyncbaseServeHandle =
  | (ServeHandleBase & { mode: "cluster"; cluster: ClusterSyncbaseServer })
  | (ServeHandleBase & {
      mode: "standalone";
      standalone: Awaited<ReturnType<typeof createStandaloneSyncbaseServer>>;
    });

/**
 * Start what `syncbase serve <argv>` runs. Throws `ServeUsageError` on bad
 * flags; never installs signal handlers and never exits the process.
 */
export async function startSyncbaseServe(
  argv: readonly string[],
  opts: StartServeOptions = {},
): Promise<SyncbaseServeHandle> {
  const config = parseServeConfig(argv, opts.env ?? process.env);
  const log = opts.log ?? ((line: string) => console.log(line));
  const logError = opts.logError ?? ((line: string) => console.error(line));

  let loaded: LoadedServeSchema;
  try {
    loaded = await loadServeSchema(config.schemaPath);
  } catch (err) {
    throw new ServeUsageError(
      `cannot load the schema from ${config.schemaPath}: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  const schemaOptions = {
    ...(loaded.schema ? { schema: loaded.schema } : {}),
    ...(loaded.models ? { models: loaded.models } : {}),
    ...(loaded.commands ? { commands: loaded.commands } : {}),
  };

  const store: S3ObjectStore | FileSystemObjectStore =
    config.s3
      ? new S3ObjectStore({
          endpoint: config.s3.endpoint,
          bucket: config.s3.bucket,
          region: config.s3.region,
          accessKeyId: config.s3.accessKeyId,
          secretAccessKey: config.s3.secretAccessKey,
          ...(config.s3.keyPrefix ? { keyPrefix: config.s3.keyPrefix } : {}),
        })
      : new FileSystemObjectStore(config.objectDir);
  const storeLabel = config.s3
    ? `s3://${config.s3.bucket}${config.s3.keyPrefix ? `/${config.s3.keyPrefix}` : ""}`
    : config.objectDir;

  const jwt = config.jwtSecret
    ? createJwtAuthenticator<undefined>({ getSecret: () => config.jwtSecret! })
    : null;
  const dev = createDevAuthenticator();
  const authenticate = (req: Request): Promise<AuthenticatedUser | null> | AuthenticatedUser | null =>
    jwt ? jwt(req, undefined) : dev(req);

  if (config.mode === "standalone") {
    const standalone = await createStandaloneSyncbaseServer({
      workspaceId: config.workspaceId,
      ...schemaOptions,
      dataDir: config.dataDir,
      port: config.port,
      hostname: config.hostname,
      objectStore: store,
      // One workspace: a token for another one gets nothing.
      authenticate: async (req) => {
        const user = await authenticate(req);
        return user && user.workspaceId === config.workspaceId ? user : null;
      },
    });
    let closed = false;
    log(`syncbase serve: standalone workspace "${config.workspaceId}" on ${standalone.url} (objects in ${storeLabel})`);
    return {
      mode: "standalone",
      config,
      url: standalone.url,
      port: standalone.port as number,
      standalone,
      async stop() {
        if (closed) return;
        closed = true;
        standalone.close();
      },
    };
  }

  const cluster = await createClusterSyncbaseServer({
    ...schemaOptions,
    objectStore: store,
    dataDir: config.dataDir,
    authenticate,
    port: config.port,
    hostname: config.hostname,
    ...(config.advertiseUrl ? { advertiseUrl: config.advertiseUrl } : {}),
    walMode: config.walMode,
    clusterPeers: config.clusterPeers,
    ...(config.clusterSecret ? { clusterSecret: config.clusterSecret } : {}),
    ...(config.nodeName ? { nodeName: config.nodeName } : {}),
    ...(config.idleEvictMs !== undefined ? { idleEvictMs: config.idleEvictMs } : {}),
    ...(config.gcIntervalMs !== undefined ? { gcIntervalMs: config.gcIntervalMs } : {}),
    ...(config.keyPrefixMode ? { keyPrefixMode: config.keyPrefixMode } : {}),
    ...(loaded.ir
      ? {
          schemaVersion: loaded.ir.schemaVersion,
          minClientSchemaVersion: loaded.ir.minClientVersion,
          migrations: new MigrationRegistry(loaded.ir.migrations),
        }
      : {}),
    onLeaseLost: (reason) => {
      logError(`syncbase serve: node lease lost (${reason}); this replica stopped serving and must be restarted`);
      opts.onLeaseLost?.(reason);
    },
  });
  log(
    `syncbase serve: cluster replica ${cluster.nodeId} on ${cluster.url} (wal ${cluster.walMode}, objects in ${storeLabel})`,
  );
  return {
    mode: "cluster",
    config,
    url: cluster.url,
    port: cluster.port as number,
    cluster,
    stop: (stopOpts = {}) => cluster.stop({ release: stopOpts.release ?? true }),
  };
}
