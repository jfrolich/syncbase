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
  defineSyncbaseApp,
  type SyncbaseApp,
  DEFAULT_WAL_SEAL_MIN_AGE_MS,
  type KeyPrefixMode,
  type NodeLeaseLostReason,
  ObjectStoreCapabilityError,
  type ObjectStoreLike,
  createJwtAuthenticator,
  probeObjectStoreCapabilities,
} from "@syncbase/runtime";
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
  "Usage: syncbase serve (--schema <path> | --server <app.ts>) (--jwt-secret <s> | --dev-auth) [flags]",
  "",
  "  --mode cluster|standalone   cluster replica (default) or a single-workspace server",
  "  --schema <path>             @model classes, a defineSchema module, or a lockfile",
  "  --server <path>             module with a default defineSyncbaseApp export",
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
  "  --max-file-bytes <n>       enable files with this upload limit (default off) [SYNCBASE_MAX_FILE_BYTES]",
  "  --object-dir <dir>          without a bucket: a directory, default <data-dir>/objects",
  "                              (replicas on one machine share it)",
  "  --skip-store-probe          do not check at startup that the bucket honors",
  "                              If-None-Match: *, If-Match and Range (`syncbase diagnose` runs the check alone)",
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
  "  --checkpoint-lifetime-ms <n>  keep what a compaction replaced this long for running reads",
  "                              (default 900000; 0: delete at once)",
  "  --gc-wal-seals dry-run|delete|off",
  "                              0-byte WAL seals older than --gc-wal-seals-min-age-ms: log how many",
  "                              there are (default), delete them, or do not look. Delete only when",
  "                              no replica process can come back after that long.",
  "  --gc-wal-seals-min-age-ms <n>   default 604800000 (7 days)",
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

/** The server cannot start for a reason other than its flags: the CLI prints the message and exits 1. */
export class ServeStartupError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "ServeStartupError";
  }
}

export type ServeMode = "cluster" | "standalone";

/** What garbage collection does with old WAL seals: report them, delete them, or not look. */
export type GcWalSealsMode = "dry-run" | "delete" | "off";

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
  server?: boolean;
  port: number;
  hostname: string;
  /** `undefined`: the server advertises `http://<hostname>:<port>` with the port it bound. */
  advertiseUrl?: string;
  dataDir: string;
  walMode: "follower" | "epoch";
  /** `undefined`: objects live in `objectDir`. */
  s3?: ServeS3Config;
  objectDir: string;
  maxFileBytes?: number;
  /** `--skip-store-probe`: start without checking the bucket's conditional writes and range reads. */
  skipStoreProbe: boolean;
  jwtSecret?: string;
  devAuth: boolean;
  clusterPeers: string[];
  clusterSecret?: string;
  nodeName?: string;
  idleEvictMs?: number;
  gcIntervalMs?: number;
  leaseRenewIntervalMs?: number;
  checkpointLifetimeMs?: number;
  /** `undefined`: `"dry-run"`. */
  gcWalSeals?: GcWalSealsMode;
  gcWalSealsMinAgeMs?: number;
  keyPrefixMode?: KeyPrefixMode;
  /** Standalone mode: the workspace served. */
  workspaceId: string;
}

const VALUE_FLAGS = new Set([
  "mode",
  "schema",
  "server",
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
  "max-file-bytes",
  "jwt-secret",
  "cluster-peers",
  "cluster-secret",
  "node-name",
  "idle-evict-ms",
  "gc-interval-ms",
  "checkpoint-lifetime-ms",
  "gc-wal-seals",
  "gc-wal-seals-min-age-ms",
  "key-prefix-mode",
  "workspace",
]);

const BOOLEAN_FLAGS = new Set(["dev-auth", "skip-store-probe"]);

type Env = Record<string, string | undefined>;

function parseS3Config(flags: Record<string, string>, env: Env): ServeS3Config | undefined {
  const get = (flag: string, envName: string): string | undefined => flags[flag] || env[envName] || undefined;
  const bucket = get("s3-bucket", "S3_BUCKET");
  if (!bucket) return undefined;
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
  return {
    bucket,
    endpoint,
    region: get("s3-region", "AWS_REGION") ?? "auto",
    accessKeyId,
    secretAccessKey,
    ...(keyPrefix ? { keyPrefix } : {}),
  };
}

function s3Store(s3: ServeS3Config): S3ObjectStore {
  return new S3ObjectStore({
    endpoint: s3.endpoint,
    bucket: s3.bucket,
    region: s3.region,
    accessKeyId: s3.accessKeyId,
    secretAccessKey: s3.secretAccessKey,
    ...(s3.keyPrefix ? { keyPrefix: s3.keyPrefix } : {}),
  });
}

const s3Label = (s3: ServeS3Config) => `s3://${s3.bucket}${s3.keyPrefix ? `/${s3.keyPrefix}` : ""}`;

/** Flags that name an object store, shared by `syncbase diagnose` and `syncbase gc`. */
export const OBJECT_STORE_FLAGS: readonly string[] = [
  "s3-bucket",
  "s3-endpoint",
  "s3-region",
  "s3-access-key",
  "s3-secret-key",
  "s3-prefix",
  "object-dir",
];

/**
 * The store the `--s3-*` flags (or their environment variables) or
 * `--object-dir` name, and how to call it in a message. Throws
 * `ServeUsageError` when they name none.
 */
export function objectStoreFromFlags(
  flags: Record<string, string>,
  env: Env = process.env,
): { store: ObjectStoreLike; label: string } {
  const s3 = parseS3Config(flags, env);
  if (s3) return { store: s3Store(s3), label: s3Label(s3) };
  if (flags["object-dir"]) {
    const label = path.resolve(flags["object-dir"]);
    return { store: new FileSystemObjectStore(label), label };
  }
  throw new ServeUsageError("no object store: pass --s3-bucket (or S3_BUCKET), or --object-dir");
}

/** What an operator has to know when the store fails the startup check. */
function describeProbeFailure(label: string, err: unknown): string {
  if (err instanceof ObjectStoreCapabilityError) {
    return (
      `${label} cannot be used: ${err.message}. ` +
      "Syncbase keeps one owner per workspace with conditional writes (If-None-Match: *, If-Match) and reads segments " +
      "with Range requests; a store that ignores them loses acknowledged writes without an error. " +
      "Use a store that implements them (AWS S3, Cloudflare R2, Tigris, RustFS, MinIO)."
    );
  }
  return (
    `the capability check of ${label} could not run: ${err instanceof Error ? err.message : String(err)}. ` +
    "Check the endpoint, the bucket name, the credentials and that they may put, get and delete objects."
  );
}

/** Flags win over environment variables; an empty value counts as unset. */
export function parseServeConfig(argv: readonly string[], env: Env = process.env): ServeConfig {
  const flags = parseFlags([...argv]);
  for (const [name, value] of Object.entries(flags)) {
    if (BOOLEAN_FLAGS.has(name)) {
      if (value !== "true") throw new ServeUsageError(`--${name} takes no value`);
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

  const server = get("server");
  if (server && get("schema")) throw new ServeUsageError("choose either --schema or --server");
  const schemaPath = server ?? get("schema");
  if (!schemaPath) throw new ServeUsageError("--schema <path> is required unless using --server <path>");

  const jwtSecret = get("jwt-secret", "SYNCBASE_JWT_SECRET");
  const devAuth = flags["dev-auth"] === "true";
  if (!jwtSecret && !devAuth) {
    throw new ServeUsageError("no authentication: pass --jwt-secret (or SYNCBASE_JWT_SECRET), or --dev-auth for local development");
  }
  if (jwtSecret && devAuth) throw new ServeUsageError("--dev-auth and a JWT secret exclude each other");

  const dataDir = path.resolve(get("data-dir", "SYNCBASE_DATA_DIR") ?? ".syncbase-data");
  const s3 = parseS3Config(flags, env);
  const maxFileBytes = int("max-file-bytes", "SYNCBASE_MAX_FILE_BYTES");

  const advertise = get("advertise", "SYNCBASE_ADVERTISE_URL");
  if (advertise !== undefined && !/^https?:\/\//.test(advertise)) {
    throw new ServeUsageError(`--advertise must be an http(s) URL (got "${advertise}")`);
  }
  const clusterSecret = get("cluster-secret", "SYNCBASE_CLUSTER_SECRET");
  const nodeName = get("node-name", "SYNCBASE_NODE_NAME");
  const idleEvictMs = int("idle-evict-ms", undefined);
  const gcIntervalMs = int("gc-interval-ms", undefined);
  const leaseRenewRaw = env.SYNCBASE_LEASE_RENEW_MS || undefined;
  const leaseRenewIntervalMs = leaseRenewRaw !== undefined ? Number(leaseRenewRaw) : undefined;
  const checkpointLifetimeMs = int("checkpoint-lifetime-ms", undefined);
  const gcWalSeals = oneOf("gc-wal-seals", undefined, ["dry-run", "delete", "off"] as const);
  const gcWalSealsMinAgeMs = int("gc-wal-seals-min-age-ms", undefined);

  return {
    mode,
    schemaPath: path.resolve(schemaPath),
    ...(server && { server: true }),
    port: int("port", "PORT", 65_535) ?? 8080,
    hostname: get("hostname", "HOST") ?? "0.0.0.0",
    ...(advertise !== undefined ? { advertiseUrl: advertise.replace(/\/+$/, "") } : {}),
    dataDir,
    walMode,
    ...(s3 ? { s3 } : {}),
    objectDir: path.resolve(get("object-dir") ?? path.join(dataDir, "objects")),
    ...(maxFileBytes !== undefined ? { maxFileBytes } : {}),
    skipStoreProbe: flags["skip-store-probe"] === "true",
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
    ...(leaseRenewIntervalMs !== undefined && Number.isInteger(leaseRenewIntervalMs) && leaseRenewIntervalMs > 0
      ? { leaseRenewIntervalMs }
      : {}),
    ...(checkpointLifetimeMs !== undefined ? { checkpointLifetimeMs } : {}),
    ...(gcWalSeals ? { gcWalSeals } : {}),
    ...(gcWalSealsMinAgeMs !== undefined ? { gcWalSealsMinAgeMs } : {}),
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

const UNSPECIFIED_HOSTS = new Set(["0.0.0.0", "::", "[::]"]);

export interface StartServeOptions {
  /** The startup check of an S3 store (default `probeObjectStoreCapabilities`). */
  probeStore?: (store: ObjectStoreLike) => Promise<unknown>;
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

  let loaded: LoadedServeSchema & SyncbaseApp;
  try {
    loaded = config.server ? { ...defineSyncbaseApp((await import(config.schemaPath)).default), ir: null }
      : await loadServeSchema(config.schemaPath);
  } catch (err) {
    throw new ServeUsageError(
      `cannot load the schema from ${config.schemaPath}: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  const { ir, ...schemaOptions } = loaded;

  const store: S3ObjectStore | FileSystemObjectStore = config.s3
    ? s3Store(config.s3)
    : new FileSystemObjectStore(config.objectDir);
  const storeLabel = config.s3 ? s3Label(config.s3) : config.objectDir;

  // Before a port is bound or a lease written: a bucket that ignores request conditions must never be served from.
  if (config.s3 && !config.skipStoreProbe) {
    try {
      await (opts.probeStore ?? probeObjectStoreCapabilities)(store);
    } catch (err) {
      throw new ServeStartupError(
        `${describeProbeFailure(storeLabel, err)} (--skip-store-probe starts without this check)`,
        { cause: err },
      );
    }
  }

  if (
    config.mode === "cluster" &&
    config.advertiseUrl === undefined &&
    UNSPECIFIED_HOSTS.has(config.hostname)
  ) {
    logError(
      `syncbase serve: warning: listening on ${config.hostname} without --advertise, so this replica tells the others ` +
        `to reach it at http://${config.hostname}:<port>, which only works when every replica runs on this machine. ` +
        "A multi-host deployment must pass --advertise <reachable-url> (or SYNCBASE_ADVERTISE_URL).",
    );
  }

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
      maxFileBytes: config.maxFileBytes,
      fileSigningSecret: config.jwtSecret,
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
        try { await standalone.drain(); } finally { standalone.close(); }
      },
    };
  }

  const sealsMode = config.gcWalSeals ?? "dry-run";
  const sealsMinAgeMs = config.gcWalSealsMinAgeMs ?? DEFAULT_WAL_SEAL_MIN_AGE_MS;
  // A dry run finds the same seals on every pass: it is logged when their number changes.
  let sealsReported = 0;
  const cluster = await createClusterSyncbaseServer({
    ...schemaOptions,
    objectStore: store,
    maxFileBytes: config.maxFileBytes,
    fileSigningSecret: config.jwtSecret,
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
    ...(config.leaseRenewIntervalMs !== undefined ? { leaseRenewIntervalMs: config.leaseRenewIntervalMs } : {}),
    ...(config.checkpointLifetimeMs !== undefined ? { checkpointLifetimeMs: config.checkpointLifetimeMs } : {}),
    gc: {
      walSeals: {
        enabled: sealsMode !== "off",
        dryRun: sealsMode !== "delete",
        minAgeMs: sealsMinAgeMs,
      },
    },
    onGc: ({ resources }) => {
      const { deleted, wouldDelete } = resources.walSeals;
      if (deleted.length > 0) log(`syncbase serve: gc deleted ${deleted.length} old WAL seal(s)`);
      if (wouldDelete.length !== sealsReported && wouldDelete.length > 0) {
        log(
          `syncbase serve: gc found ${wouldDelete.length} WAL seal(s) older than ${sealsMinAgeMs} ms ` +
            "and deleted none (dry run); --gc-wal-seals delete removes them, `syncbase gc` lists them",
        );
      }
      sealsReported = wouldDelete.length;
    },
    ...(config.keyPrefixMode ? { keyPrefixMode: config.keyPrefixMode } : {}),
    ...(ir
      ? {
          schemaVersion: ir.schemaVersion,
          minClientSchemaVersion: ir.minClientVersion,
          migrations: new MigrationRegistry(ir.migrations),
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

export const DIAGNOSE_USAGE = [
  "Usage: syncbase diagnose (--s3-bucket <name> --s3-endpoint <url> ... | --object-dir <dir>)",
  "",
  "Checks that the object store honors If-None-Match: *, If-Match and Range, the",
  "requests `syncbase serve` depends on. Writes and deletes one small object under probe/.",
  "Takes the --s3-* flags and environment variables of `syncbase serve`. Exits 0 when the store passes.",
].join("\n");

const DIAGNOSE_FLAGS = new Set(OBJECT_STORE_FLAGS);

/** `syncbase diagnose`: run the startup check of `syncbase serve` on its own. Returns the exit code. */
export async function runDiagnose(
  argv: readonly string[],
  opts: { env?: Env; log?: (line: string) => void; logError?: (line: string) => void } = {},
): Promise<number> {
  const log = opts.log ?? ((line: string) => console.log(line));
  const logError = opts.logError ?? ((line: string) => console.error(line));
  let store: ObjectStoreLike;
  let label: string;
  try {
    const flags = parseFlags([...argv]);
    for (const [name, value] of Object.entries(flags)) {
      if (!DIAGNOSE_FLAGS.has(name)) throw new ServeUsageError(`unknown flag --${name}`);
      if (value === "true") throw new ServeUsageError(`--${name} needs a value`);
    }
    ({ store, label } = objectStoreFromFlags(flags, opts.env ?? process.env));
  } catch (err) {
    if (!(err instanceof ServeUsageError)) throw err;
    logError(`syncbase diagnose: ${err.message}\n\n${DIAGNOSE_USAGE}`);
    return 1;
  }
  try {
    const result = await probeObjectStoreCapabilities(store);
    log(`syncbase diagnose: ok: ${label} honors If-None-Match: *, If-Match and Range (${result.durationMs} ms)`);
    return 0;
  } catch (err) {
    logError(`syncbase diagnose: error: ${describeProbeFailure(label, err)}`);
    return 1;
  }
}
