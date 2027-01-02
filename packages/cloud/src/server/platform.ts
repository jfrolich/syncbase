import { pickFanoutShard, type DurableObjectStateLike, type R2BucketLike, type R2ConditionalBucketLike, type HibernatableWebSocket } from "@syncbase/cf";
import type { PendingMutation, SchemaMigration } from "@syncbase/client";
import type { AuthConfig, Project, ProjectKey, Provision, Workspace, Scope } from "../shared/types.ts";
import type { AccountDO } from "./account.ts";
import type { ProjectDO } from "./project.ts";
import type { SequencerDO } from "./sequencer.ts";
import type { FanoutDO } from "./fanout.ts";
import type { ReaderDO } from "./reader.ts";
import type { AppDO, AppLogs, AppObjects, HostnameDO } from "./hosted.ts";
import type { WebhookFilter } from "./webhooks.ts";

/** Our own entrypoints, as bindings to give to a customer's code. The props say on whose behalf it calls. */
export interface Exports {
  AppObjects(options: { props: AppObjects["ctx"]["props"] }): object;
  AppLogs(options: { props: AppLogs["ctx"]["props"] }): object;
}
export interface Context { waitUntil(p: Promise<unknown>): void; exports: Exports }
/** One object of a customer's code: its methods are whatever that has. */
export type AppStub = { fetch(request: Request): Promise<Response> } & Record<string, (...args: unknown[]) => Promise<unknown>>;
interface Facets {
  get(name: string, start: () => Promise<{ class: object; id: string }>): AppStub;
  abort(name: string, reason: unknown): void;
  delete(name: string): void;
}
interface Loader {
  get(id: string, code: () => Promise<object>): {
    getEntrypoint(): { fetch(request: Request): Promise<Response> };
    getEntrypoint(name: "SyncbaseCheck"): { ok(): Promise<true> };
    getDurableObjectClass(name: string): object;
  };
}
export interface State extends Context {
  id: { name?: string };
  facets: Facets;
  storage: DurableObjectStateLike["storage"] & {
    getAlarm(): Promise<number | null>;
    setAlarm(at: number): Promise<void>;
    deleteAlarm(): Promise<void>;
    deleteAll(): Promise<void>;
    transactionSync<T>(fn: () => T): T;
  };
  acceptWebSocket(ws: HibernatableWebSocket, tags?: string[]): void;
  getWebSockets(tag?: string): HibernatableWebSocket[];
  getTags(ws: HibernatableWebSocket): string[];
  blockConcurrencyWhile<T>(fn: () => Promise<T>): Promise<T>;
}
interface Namespace<T> {
  getByName(name: string): { [K in keyof T as T[K] extends Function ? K : never]: T[K] extends (...args: infer A) => infer B ? (...args: A) => Promise<Awaited<B>> : never };
}
export interface BucketObject {
  key: string;
  size: number;
  etag: string;
  uploaded: Date;
  httpMetadata?: { contentType?: string };
  body?: ReadableStream | null;
  arrayBuffer(): Promise<ArrayBuffer>;
}
export interface Bucket extends R2BucketLike {
  createMultipartUpload?: R2ConditionalBucketLike["createMultipartUpload"];
  head(key: string): Promise<Partial<BucketObject> | null>;
  list(options: {
    prefix: string;
    delimiter?: string;
    cursor?: string;
    startAfter?: string;
    limit?: number;
    include?: ("httpMetadata" | "customMetadata")[];
  }): Promise<{
    objects: { key: string; size: number; etag: string; uploaded: Date; httpMetadata?: { contentType?: string } }[];
    delimitedPrefixes?: string[];
    truncated: boolean;
    cursor?: string;
  }>;
}
export interface Env {
  ACCOUNT: Namespace<AccountDO>;
  PROJECT: Namespace<ProjectDO>;
  SEQUENCER: Namespace<SequencerDO>;
  FANOUT: Namespace<FanoutDO>;
  READER: Namespace<ReaderDO>;
  APP: Namespace<AppDO>;
  HOSTNAME: Namespace<HostnameDO>;
  /** Runs customers' code. Hosting is on when this and `HOSTING_DOMAIN` are there. */
  LOADER?: Loader;
  /** Hosted apps are at `<name>.<this>`. */
  HOSTING_DOMAIN?: string;
  /** The zone that takes customers' own domains, and a token that may edit its custom hostnames. */
  HOSTING_ZONE_ID?: string;
  HOSTING_ZONE_TOKEN?: string;
  SEGMENTS: Bucket;
  ASSETS?: { fetch(request: Request): Promise<Response> };
  AUTH_LIMIT: { limit(options: { key: string }): Promise<{ success: boolean }> };
  ALLOW_REGISTRATION?: string;
}
export interface Runtime extends Provision {
  project: Project;
  auth: AuthConfig;
  keys: (ProjectKey & { digest: string })[];
  signingSecret: string;
  previous?: { secret: string; until: number };
  webhooks: WebhookFilter[];
}
export interface Location { projectId: string; workspaceId: string; generation: string }
export interface EngineConfig extends Location, Provision { version: number; fanoutShards: number; warmReader: boolean; webhooks: WebhookFilter[] }
export interface DirectoryEntry extends Workspace { generation: string }
export interface Identity { userId: string; roles: string[]; trusted?: boolean; expiresAt: number; sessionId?: string }
/** `ifSeq`: commit only if the row has not changed after that seq. 0: only if there is no row. */
export type ConditionalMutation = PendingMutation & { ifSeq?: number };
export interface Principal { accountId?: string; scopes: Scope[]; keyId?: string; sessionId?: string; expiresAt?: number }
export const scopes: Scope[] = ["projects:read", "projects:write", "data:read", "data:write", "tokens:mint"];
export const root = (l: Location) => `${l.projectId}.${l.workspaceId}.${l.generation}`;
export const shardCount = (l: Location & { fanoutShards?: number }) => Math.max(1, Math.min(16, l.fanoutShards ?? 4));
export const shardNames = (l: Location & { fanoutShards?: number }) => Array.from({ length: shardCount(l) }, (_, i) => `${root(l)}:shard-${i}`);
export const shardName = (l: Location & { fanoutShards?: number }, hint: string) => pickFanoutShard(root(l), hint, shardCount(l));
export const sequencer = (env: Env, l: Location, pid: string) => env.SEQUENCER.getByName(JSON.stringify([root(l), pid]));
export const engineConfig = (r: Runtime, ws: DirectoryEntry): EngineConfig => ({
  projectId: r.project.id, workspaceId: ws.id, generation: ws.generation, version: r.project.configVersion,
  fanoutShards: Math.max(1, Math.min(16, r.project.fanoutShards ?? 4)), warmReader: !!ws.warmReader,
  schema: r.schema, schemaVersion: r.schemaVersion, partitions: r.partitions, policies: r.policies, webhooks: r.webhooks,
});

// Only additive versions are published. Existing rows and offline writes
// retain their values while the engine rebuilds indexes under the new schema.
export function migrations(version: number): SchemaMigration[] {
  return Array.from({ length: version - 1 }, (_, i) => ({ fromVersion: i + 1, toVersion: i + 2, up: row => row, upOp: op => op }));
}

/** Small independently updated control records. No read/modify/write across awaits. */
export class Records {
  constructor(private readonly state: State) {
    state.storage.sql.exec("CREATE TABLE IF NOT EXISTS records (k TEXT PRIMARY KEY, value TEXT NOT NULL)");
  }
  get<T>(key: string): T | undefined {
    const row = this.state.storage.sql.exec<{ value: string }>("SELECT value FROM records WHERE k=?", key).toArray()[0];
    return row && JSON.parse(row.value);
  }
  set(key: string, value: unknown) {
    this.state.storage.sql.exec("INSERT OR REPLACE INTO records VALUES (?,?)", key, JSON.stringify(value));
  }
  remove(key: string) { this.state.storage.sql.exec("DELETE FROM records WHERE k=?", key); }
  list<T>(prefix: string): T[] {
    return this.state.storage.sql.exec<{ value: string }>("SELECT value FROM records WHERE k>=? AND k<? ORDER BY k", prefix, prefix + "\uffff").toArray().map(r => JSON.parse(r.value));
  }
}
