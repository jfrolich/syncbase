import type { SchemaDescriptor, ServerBatch, RowState, QuerySpec, QueryResult, AggregateResult, ExplainReport, PendingMutation } from "@syncbase/client";
import type { WorkspaceMigrationStatus } from "@syncbase/cf";
import type { Policies, Simulation, Verdict } from "./policies.ts";
import type { SchemaVersion, SchemaChange } from "./schema.ts";
export type { SchemaDescriptor, ServerBatch, RowState, QuerySpec, QueryResult, AggregateResult, ExplainReport, PendingMutation, WorkspaceMigrationStatus, Policies, Simulation, Verdict, SchemaVersion, SchemaChange };
export type { Predicate, PolicyOperation } from "./policies.ts";
export type { QueryCursor, FilterExpr, SortField, AggregateSpec, MutationOp, FieldSchema, ModelSchema } from "@syncbase/client";

export type PartitionConfig =
  | { strategy: "single" }
  | { strategy: "hash"; shardCount: number }
  | { strategy: "syncGroup"; modelOverrides?: Record<string, string> }
  | { strategy: "model"; mapping: Record<string, string> }
  | { strategy: "field"; fields: Record<string, string> };
export interface Provision {
  schema: SchemaDescriptor;
  schemaVersion: number;
  partitions: PartitionConfig;
  policies: Policies;
}
export interface Account { id: string; email: string; createdAt: number }
export interface Session { id: string; createdAt: number; expiresAt: number; current: boolean }
export type Scope = "projects:read" | "projects:write" | "data:read" | "data:write" | "tokens:mint";
export interface AccessToken { id: string; name: string; scopes: Scope[]; createdAt: number; lastUsedAt: number | null }
export interface ProjectKey extends AccessToken { kind: "secret" | "publishable" | "scoped"; preview: string }
export interface Project { id: string; name: string; createdAt: number; paused: boolean; configVersion: number; schemaVersion: number; fanoutShards?: number }
export interface CreatedProject { project: Project; secretKey: string; publishableKey: string; signingSecret: string }
export interface Workspace { id: string; name: string; createdAt: number; paused: boolean; warmReader?: boolean }
export interface PartitionStats {
  partitionId: string; headSeq: number; flushedSeq: number; hotEvents: number; rows: number;
  segments: number; storageBytes: number; generation: number; compactAt: number | null;
}
export interface WorkspaceDetail extends Workspace { partitions: PartitionStats[]; activeConnections: number }
export interface JwksConfig {
  url: string; issuer: string; audience: string;
  claims?: Partial<Record<"userId" | "workspaceId" | "syncGroups" | "roles", string>>;
}
export interface AuthConfig { builtIn: boolean; signup: boolean; jwks: JwksConfig | null; tokenTtlSeconds: number }
export interface Membership { workspaceId: string; roles: string[]; syncGroups: string[] }
export interface EndUser { id: string; email: string; createdAt: number; disabled: boolean; memberships: Membership[] }
export interface TokenRequest extends Membership { userId: string; expiresInSeconds?: number }
export interface TokenResponse { token: string; expiresAt: number; refreshToken?: string; user?: EndUser }
export interface Connection { workspaceId: string; shard: string; userId: string; clientId: string; syncGroups: string[]; connectedAt: number }
export interface RealtimeEvent { type: "delta"; workspaceId: string; batch: ServerBatch }
export interface StorageBucket {
  name: string; public: boolean; createdAt: number;
  maxFileSizeBytes: number; allowedMimeTypes: string[];
}
export interface StorageObject {
  key: string; size: number; contentType: string; etag: string; uploadedAt: number;
}
export interface SignedUrlResult { url: string; expiresAt: number }
export type WebhookEvent = "put" | "patch" | "delete";
export interface Webhook {
  id: string; name: string; url: string; enabled: boolean;
  models: string[]; events: WebhookEvent[]; workspaces: string[];
  headers: Record<string, string>; secret: string; createdAt: number;
  /** Whose changes it gets: those of signed-in users, those made with a project key, or both. */
  source: "any" | "client" | "server";
  /** One request carries up to 100 changes instead of one. */
  batch: boolean;
}
export interface WebhookDelivery {
  id: string; webhookId: string; event: WebhookEvent | "test" | "batch"; model: string; changes?: number;
  workspaceId: string; status: number; ok: boolean; durationMs: number;
  attempt: number; timestamp: number; requestPreview: string; responsePreview: string;
}
/** One version of a hosted app: its files, its server or both. */
export interface Deployment { id: string; createdAt: number; files: number; server: boolean; objects: string[]; sizeBytes: number }
export interface HostedDomain { host: string; verified: boolean; createdAt: number }
export interface DnsRecord { type: "TXT" | "CNAME"; name: string; value: string }
export interface Hosting {
  name: string | null; url: string; deployment: string | null; deployments: Deployment[];
  secrets: string[]; domains: (HostedDomain & { records: DnsRecord[] })[];
}
export interface Snapshot {
  id: string; workspaceId: string; label: string; createdAt: number;
  schemaVersion: number; rows: number; sizeBytes: number;
}
export interface LogEntry {
  id: string; timestamp: number; level: "info" | "warn" | "error";
  category: "auth" | "sync" | "query" | "policy" | "compaction" | "admin" | "storage" | "webhook" | "app";
  workspaceId?: string; userId?: string; status: number; message: string; durationMs?: number;
  cacheHits?: number; cacheLookups?: number; segmentReads?: number;
}
export interface LogFilters extends Partial<Pick<LogEntry, "workspaceId" | "category" | "level" | "userId" | "status">> {
  search?: string; limit?: number; before?: number;
}
export interface Advisor { id: string; category: "security" | "performance"; severity: "warning" | "info"; title: string; detail: string; agentPrompt: string }
export interface TelemetryPoint { bucket: number; requests: number; errors: number; avgLatencyMs: number }
export interface Overview {
  workspaces: number; rows: number; writes: number; activeConnections: number; storageBytes: number; segments: number;
  edgeCacheHitRate: number | null; latency: { p50: number; p95: number; p99: number } | null;
  recentLogs: LogEntry[]; advisors: Advisor[];
  modelCounts?: Record<string, number>;
  timeSeries?: TelemetryPoint[];
  storageBuckets?: number;
  webhooksCount?: number;
  snapshotsCount?: number;
}
export interface ApiError { error: string; diff?: SchemaChange[]; retryable?: boolean }
export interface ImportRow { model: string; id: string; fields: Record<string, unknown>; syncGroups: string[]; row?: RowState }
export interface Credentials { email: string; password: string }
export interface ApiInputs {
  register: Credentials; login: Credentials & { workspaceId?: string }; signup: Credentials; refresh: { refreshToken: string };
  createPat: Pick<AccessToken, "name" | "scopes">;
  createProject: { name: string }; project: Partial<Pick<Project, "name" | "paused" | "fanoutShards">>;
  createKey: { name: string; kind?: ProjectKey["kind"]; scopes?: Scope[] }; rotate: { graceSeconds?: number };
  schema: SchemaDescriptor; provision: Partial<Omit<Provision, "schemaVersion">>; partitions: PartitionConfig;
  policies: Policies; simulate: Simulation; config: Partial<AuthConfig>; token: TokenRequest; testToken: { workspaceId?: string };
  createUser: Credentials & { memberships: Membership[] };
  user: Partial<Credentials & Pick<EndUser, "disabled" | "memberships">> & { revokeSessions?: boolean };
  createWorkspace: { id: string; name?: string }; workspace: Partial<Pick<Workspace, "name" | "paused" | "warmReader">>;
  cloneWorkspace: { targetId: string; targetName?: string };
  query: QuerySpec & { asUserId?: string }; aggregate: QuerySpec & Required<Pick<QuerySpec, "aggregate">>; explain: QuerySpec & { analyze?: boolean };
  mutate: { mutations: PendingMutation[] }; import: { rows: ImportRow[] }; logs: LogFilters;
  createBucket: { name: string; public?: boolean; maxFileSizeBytes?: number; allowedMimeTypes?: string[] };
  updateBucket: Partial<Pick<StorageBucket, "public" | "maxFileSizeBytes" | "allowedMimeTypes">>;
  signObject: { expiresInSeconds?: number };
  createWebhook: {
    name: string; url: string; enabled?: boolean; models?: string[]; events?: WebhookEvent[];
    workspaces?: string[]; headers?: Record<string, string>; source?: Webhook["source"]; batch?: boolean;
  };
  updateWebhook: Partial<Omit<Webhook, "id" | "secret" | "createdAt">>;
  createSnapshot: { label?: string };
  hosting: { name: string | null }; hostingSecrets: Record<string, string | null>; addDomain: { host: string };
  restoreSnapshot: { targetWorkspaceId?: string; targetWorkspaceName?: string };
}
/** Successful JSON payloads, keyed by the final route segment. Times are Unix milliseconds. */
export interface ApiResults {
  register: { account: Account }; login: { account: Account }; logout: { ok: true };
  me: { account: Account }; sessions: { sessions: Session[] }; pats: { pats: AccessToken[] }; createPat: { pat: AccessToken; token: string };
  projects: { projects: Project[] }; createProject: CreatedProject; project: { project: Project }; overview: Overview;
  keys: { keys: ProjectKey[] }; createKey: { key: ProjectKey; token: string }; rotate: { signingSecret: string; graceUntil: number };
  schema: Pick<Provision, "schema" | "schemaVersion">; versions: { versions: SchemaVersion[] }; provision: Provision;
  partitions: PartitionConfig; policies: Policies; simulate: Verdict; config: AuthConfig; users: { users: EndUser[] }; user: { user: EndUser }; token: TokenResponse;
  workspaces: { workspaces: Workspace[] }; workspace: { workspace: WorkspaceDetail }; compact: { partitions: PartitionStats[] };
  cloneWorkspace: { workspace: Workspace; copiedRows: number };
  query: QueryResult; aggregate: AggregateResult; explain: ExplainReport; mutate: ServerBatch; row: { row: RowState }; "migration-status": WorkspaceMigrationStatus;
  export: { rows: ImportRow[] }; import: { imported: number; rejected: ServerBatch["rejected"] };
  connections: { connections: Connection[] }; logs: { logs: LogEntry[] }; advisors: { advisors: Advisor[] }; delete: { ok: true };
  buckets: { buckets: StorageBucket[] }; bucket: { bucket: StorageBucket };
  objects: { objects: StorageObject[]; prefixes: string[]; truncated: boolean; cursor?: string };
  object: { object: StorageObject }; signedUrl: SignedUrlResult;
  webhooks: { webhooks: Webhook[] }; webhook: { webhook: Webhook };
  deliveries: { deliveries: WebhookDelivery[] }; testWebhook: { delivery: WebhookDelivery };
  hosting: Hosting; deployment: { deployment: Deployment; url: string } | { missing: string[] }; hostingSecrets: { secrets: string[] };
  domain: { domain: Hosting["domains"][number] };
  snapshots: { snapshots: Snapshot[] }; snapshot: { snapshot: Snapshot };
  restoreSnapshot: { workspaceId: string; restoredRows: number };
}
