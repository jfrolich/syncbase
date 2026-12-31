import type {
  ApiError,
  ApiInputs,
  ApiResults,
  LogFilters,
  SchemaChange,
} from "../shared/types.ts";

export class CloudApiError extends Error {
  readonly status: number;
  readonly diff?: SchemaChange[];
  readonly retryable?: boolean;

  constructor(status: number, body: ApiError) {
    super(body.error || `Request failed (${status})`);
    this.status = status;
    this.diff = body.diff;
    this.retryable = body.retryable;
  }
}

const configVersions = new Map<string, number>();

function projectIdFromPath(path: string): string | null {
  const match = path.match(/^\/(?:api|v1)\/projects\/([a-f0-9]{32})(?:\/|$)/);
  return match?.[1] ?? null;
}

async function req<T>(
  path: string,
  options: { method?: string; body?: unknown; rawBody?: string; contentType?: string } = {},
): Promise<T> {
  const headers = new Headers();
  if (options.rawBody !== undefined) {
    headers.set("content-type", options.contentType ?? "text/plain; charset=utf-8");
  } else if (options.body !== undefined) {
    headers.set("content-type", "application/json");
  }
  const projectId = projectIdFromPath(path);
  const version = projectId ? configVersions.get(projectId) : undefined;
  if (version) headers.set("x-syncbase-config-version", String(version));

  const response = await fetch(path, {
    method: options.method ?? (options.body !== undefined || options.rawBody !== undefined ? "POST" : "GET"),
    headers,
    body: options.rawBody !== undefined ? options.rawBody : options.body !== undefined ? JSON.stringify(options.body) : undefined,
    credentials: "same-origin",
  });

  const nextVersion = Number(response.headers.get("x-syncbase-config-version"));
  if (projectId && Number.isFinite(nextVersion) && nextVersion > (version ?? 0)) {
    configVersions.set(projectId, nextVersion);
  }

  if (!response.ok) {
    const parsed = (await response.json().catch(() => null)) as ApiError | null;
    throw new CloudApiError(response.status, parsed ?? { error: `Request failed (${response.status})` });
  }
  return response.json() as Promise<T>;
}

function queryString(params: Record<string, string | number | undefined>): string {
  const sp = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== "") sp.set(k, String(v));
  }
  const str = sp.toString();
  return str ? `?${str}` : "";
}

export const api = {
  // Platform auth
  platformAuthConfig: () => req<{ registrationEnabled: boolean }>("/api/auth/config"),
  me: () => req<ApiResults["me"]>("/api/auth/me"),
  register: (body: ApiInputs["register"]) => req<ApiResults["register"]>("/api/auth/register", { method: "POST", body }),
  login: (body: ApiInputs["login"]) => req<ApiResults["login"]>("/api/auth/login", { method: "POST", body }),
  logout: () => req<ApiResults["logout"]>("/api/auth/logout", { method: "POST", body: {} }),
  sessions: () => req<ApiResults["sessions"]>("/api/auth/sessions"),
  revokeSession: (id: string) => req<ApiResults["delete"]>(`/api/auth/sessions/${encodeURIComponent(id)}`, { method: "DELETE" }),
  pats: () => req<ApiResults["pats"]>("/api/auth/pats"),
  createPat: (body: ApiInputs["createPat"]) => req<ApiResults["createPat"]>("/api/auth/pats", { method: "POST", body }),
  deletePat: (id: string) => req<ApiResults["delete"]>(`/api/auth/pats/${encodeURIComponent(id)}`, { method: "DELETE" }),

  // Projects
  projects: () => req<ApiResults["projects"]>("/api/projects"),
  createProject: (body: ApiInputs["createProject"]) => req<ApiResults["createProject"]>("/api/projects", { method: "POST", body }),
  project: (id: string) => req<ApiResults["project"]>(`/api/projects/${id}`),
  updateProject: (id: string, body: ApiInputs["project"]) => req<ApiResults["project"]>(`/api/projects/${id}`, { method: "PATCH", body }),
  deleteProject: (id: string) => req<ApiResults["delete"]>(`/api/projects/${id}`, { method: "DELETE" }),
  overview: (id: string) => req<ApiResults["overview"]>(`/api/projects/${id}/overview`),

  // Keys
  keys: (id: string) => req<ApiResults["keys"]>(`/api/projects/${id}/keys`),
  createKey: (id: string, body: ApiInputs["createKey"]) => req<ApiResults["createKey"]>(`/api/projects/${id}/keys`, { method: "POST", body }),
  rotateKey: (id: string, keyId: string) => req<ApiResults["createKey"]>(`/api/projects/${id}/keys/${keyId}/rotate`, { method: "POST", body: {} }),
  deleteKey: (id: string, keyId: string) => req<ApiResults["delete"]>(`/api/projects/${id}/keys/${keyId}`, { method: "DELETE" }),

  // Schema & partitions
  schema: (id: string) => req<ApiResults["schema"]>(`/api/projects/${id}/schema`),
  updateSchema: (id: string, body: ApiInputs["schema"]) => req<ApiResults["schema"]>(`/api/projects/${id}/schema`, { method: "POST", body }),
  schemaVersions: (id: string) => req<ApiResults["versions"]>(`/api/projects/${id}/schema/versions`),
  partitions: (id: string) => req<ApiResults["partitions"]>(`/api/projects/${id}/partitions`),
  updatePartitions: (id: string, body: ApiInputs["partitions"]) => req<ApiResults["partitions"]>(`/api/projects/${id}/partitions`, { method: "PUT", body }),

  // Workspaces & Data Explorer
  workspaces: (id: string) => req<ApiResults["workspaces"]>(`/api/projects/${id}/workspaces`),
  createWorkspace: (id: string, body: ApiInputs["createWorkspace"]) => req<ApiResults["workspace"]>(`/api/projects/${id}/workspaces`, { method: "POST", body }),
  workspace: (id: string, ws: string) => req<ApiResults["workspace"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}`),
  updateWorkspace: (id: string, ws: string, body: ApiInputs["workspace"]) => req<ApiResults["workspace"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}`, { method: "PATCH", body }),
  deleteWorkspace: (id: string, ws: string) => req<ApiResults["delete"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}`, { method: "DELETE" }),
  compactWorkspace: (id: string, ws: string) => req<ApiResults["compact"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/compact`, { method: "POST", body: {} }),
  cloneWorkspace: (id: string, ws: string, body: ApiInputs["cloneWorkspace"]) =>
    req<ApiResults["cloneWorkspace"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/clone`, { method: "POST", body }),
  snapshots: (id: string, ws: string) =>
    req<ApiResults["snapshots"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/snapshots`),
  createSnapshot: (id: string, ws: string, body: ApiInputs["createSnapshot"] = {}) =>
    req<ApiResults["snapshot"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/snapshots`, { method: "POST", body }),
  restoreSnapshot: (id: string, ws: string, snapId: string, body: ApiInputs["restoreSnapshot"] = {}) =>
    req<ApiResults["restoreSnapshot"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/snapshots/${encodeURIComponent(snapId)}/restore`, { method: "POST", body }),
  deleteSnapshot: (id: string, ws: string, snapId: string) =>
    req<ApiResults["delete"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/snapshots/${encodeURIComponent(snapId)}`, { method: "DELETE" }),
  migrationStatus: (id: string, ws: string) => req<ApiResults["migration-status"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/migration-status`),
  query: (id: string, ws: string, body: ApiInputs["query"]) => req<ApiResults["query"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/query`, { method: "POST", body }),
  aggregate: (id: string, ws: string, body: ApiInputs["aggregate"]) => req<ApiResults["aggregate"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/aggregate`, { method: "POST", body }),
  explain: (id: string, ws: string, body: ApiInputs["explain"]) => req<ApiResults["explain"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/explain`, { method: "POST", body }),
  mutate: (id: string, ws: string, body: ApiInputs["mutate"]) => req<ApiResults["mutate"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/mutate`, { method: "POST", body }),
  row: (id: string, ws: string, model: string, rowId: string) =>
    req<ApiResults["row"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/rows/${encodeURIComponent(model)}/${encodeURIComponent(rowId)}`),
  exportUrl: (id: string, ws: string, opts?: { model?: string; format?: "json" | "csv" }) =>
    `/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/export${queryString({ model: opts?.model, format: opts?.format })}`,
  importJson: (id: string, ws: string, body: ApiInputs["import"]) =>
    req<ApiResults["import"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/import`, { method: "POST", body }),
  importCsv: (id: string, ws: string, csv: string) =>
    req<ApiResults["import"]>(`/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/import`, { method: "POST", rawBody: csv, contentType: "text/csv; charset=utf-8" }),

  // End-user Auth & Policies
  authConfig: (id: string) => req<ApiResults["config"]>(`/api/projects/${id}/auth/config`),
  updateAuthConfig: (id: string, body: ApiInputs["config"]) => req<ApiResults["config"]>(`/api/projects/${id}/auth/config`, { method: "PUT", body }),
  rotateSigningSecret: (id: string, body: ApiInputs["rotate"] = {}) => req<ApiResults["rotate"]>(`/api/projects/${id}/auth/signing-secret/rotate`, { method: "POST", body }),
  users: (id: string) => req<ApiResults["users"]>(`/api/projects/${id}/auth/users`),
  createUser: (id: string, body: ApiInputs["createUser"]) => req<ApiResults["user"]>(`/api/projects/${id}/auth/users`, { method: "POST", body }),
  updateUser: (id: string, uid: string, body: ApiInputs["user"]) => req<ApiResults["user"]>(`/api/projects/${id}/auth/users/${uid}`, { method: "PATCH", body }),
  deleteUser: (id: string, uid: string) => req<ApiResults["delete"]>(`/api/projects/${id}/auth/users/${uid}`, { method: "DELETE" }),
  mintUserToken: (id: string, uid: string, body: ApiInputs["testToken"] = {}) => req<ApiResults["token"]>(`/api/projects/${id}/auth/users/${uid}/token`, { method: "POST", body }),
  policies: (id: string) => req<ApiResults["policies"]>(`/api/projects/${id}/policies`),
  updatePolicies: (id: string, body: ApiInputs["policies"]) => req<ApiResults["policies"]>(`/api/projects/${id}/policies`, { method: "PUT", body }),
  simulatePolicy: (id: string, body: ApiInputs["simulate"]) => req<ApiResults["simulate"]>(`/api/projects/${id}/policies/simulate`, { method: "POST", body }),

  // Realtime, Logs, Advisors & Guide
  connections: (id: string, workspaceId?: string) =>
    req<ApiResults["connections"]>(`/api/projects/${id}/realtime/connections${queryString({ workspaceId })}`),
  realtimeStreamUrl: (id: string, workspaceId: string) => {
    const protocol = location.protocol === "https:" ? "wss:" : "ws:";
    return `${protocol}//${location.host}/api/projects/${id}/realtime/stream${queryString({ workspaceId })}`;
  },
  logs: (id: string, filters: LogFilters = {}) =>
    req<ApiResults["logs"]>(`/api/projects/${id}/logs${queryString(filters as Record<string, string | number | undefined>)}`),
  advisors: (id: string) => req<ApiResults["advisors"]>(`/api/projects/${id}/advisors`),

  // Storage
  buckets: (id: string) => req<ApiResults["buckets"]>(`/api/projects/${id}/storage/buckets`),
  createBucket: (id: string, body: ApiInputs["createBucket"]) =>
    req<ApiResults["bucket"]>(`/api/projects/${id}/storage/buckets`, { method: "POST", body }),
  updateBucket: (id: string, name: string, body: ApiInputs["updateBucket"]) =>
    req<ApiResults["bucket"]>(`/api/projects/${id}/storage/buckets/${encodeURIComponent(name)}`, { method: "PATCH", body }),
  deleteBucket: (id: string, name: string) =>
    req<ApiResults["delete"]>(`/api/projects/${id}/storage/buckets/${encodeURIComponent(name)}`, { method: "DELETE" }),
  storageObjects: (id: string, ws: string, bucket: string, opts?: { prefix?: string; cursor?: string }) =>
    req<ApiResults["objects"]>(
      `/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/storage/${encodeURIComponent(bucket)}/objects${queryString({ prefix: opts?.prefix, cursor: opts?.cursor })}`,
    ),
  uploadObject: async (id: string, ws: string, bucket: string, key: string, file: Blob, contentType?: string): Promise<ApiResults["object"]> => {
    const encodedKey = key.split("/").map(encodeURIComponent).join("/");
    const res = await fetch(
      `/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/storage/${encodeURIComponent(bucket)}/objects/${encodedKey}`,
      {
        method: "PUT",
        headers: { "content-type": contentType || file.type || "application/octet-stream" },
        body: file,
        credentials: "same-origin",
      },
    );
    if (!res.ok) {
      const parsed = (await res.json().catch(() => null)) as ApiError | null;
      throw new CloudApiError(res.status, parsed ?? { error: `Upload failed (${res.status})` });
    }
    return res.json() as Promise<ApiResults["object"]>;
  },
  deleteObject: (id: string, ws: string, bucket: string, key: string) => {
    const encodedKey = key.split("/").map(encodeURIComponent).join("/");
    return req<ApiResults["delete"]>(
      `/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/storage/${encodeURIComponent(bucket)}/objects/${encodedKey}`,
      { method: "DELETE" },
    );
  },
  signObject: (id: string, ws: string, bucket: string, key: string, body: ApiInputs["signObject"] = {}) => {
    const encodedKey = key.split("/").map(encodeURIComponent).join("/");
    return req<ApiResults["signedUrl"]>(
      `/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/storage/${encodeURIComponent(bucket)}/sign/${encodedKey}`,
      { method: "POST", body },
    );
  },
  objectDownloadUrl: (id: string, ws: string, bucket: string, key: string) => {
    const encodedKey = key.split("/").map(encodeURIComponent).join("/");
    return `/api/projects/${id}/workspaces/${encodeURIComponent(ws)}/storage/${encodeURIComponent(bucket)}/objects/${encodedKey}`;
  },
  publicObjectUrl: (id: string, ws: string, bucket: string, key: string) => {
    const encodedKey = key.split("/").map(encodeURIComponent).join("/");
    return `/v1/storage/public/${id}/${encodeURIComponent(ws)}/${encodeURIComponent(bucket)}/${encodedKey}`;
  },

  // Hosting
  hosting: (id: string) => req<ApiResults["hosting"]>(`/api/projects/${id}/hosting`),
  updateHosting: (id: string, body: ApiInputs["hosting"]) => req<ApiResults["hosting"]>(`/api/projects/${id}/hosting`, { method: "PATCH", body }),
  activateDeployment: (id: string, deployment: string) =>
    req<ApiResults["deployment"]>(`/api/projects/${id}/hosting/deployments/${deployment}/activate`, { method: "POST", body: {} }),
  updateHostingSecrets: (id: string, body: ApiInputs["hostingSecrets"]) =>
    req<ApiResults["hostingSecrets"]>(`/api/projects/${id}/hosting/secrets`, { method: "PATCH", body }),
  addDomain: (id: string, body: ApiInputs["addDomain"]) => req<ApiResults["domain"]>(`/api/projects/${id}/hosting/domains`, { method: "POST", body }),
  verifyDomain: (id: string, host: string) =>
    req<ApiResults["domain"]>(`/api/projects/${id}/hosting/domains/${encodeURIComponent(host)}/verify`, { method: "POST", body: {} }),
  removeDomain: (id: string, host: string) =>
    req<ApiResults["delete"]>(`/api/projects/${id}/hosting/domains/${encodeURIComponent(host)}`, { method: "DELETE" }),

  // Webhooks
  webhooks: (id: string) => req<ApiResults["webhooks"]>(`/api/projects/${id}/webhooks`),
  createWebhook: (id: string, body: ApiInputs["createWebhook"]) =>
    req<ApiResults["webhook"]>(`/api/projects/${id}/webhooks`, { method: "POST", body }),
  updateWebhook: (id: string, whId: string, body: ApiInputs["updateWebhook"]) =>
    req<ApiResults["webhook"]>(`/api/projects/${id}/webhooks/${encodeURIComponent(whId)}`, { method: "PATCH", body }),
  deleteWebhook: (id: string, whId: string) =>
    req<ApiResults["delete"]>(`/api/projects/${id}/webhooks/${encodeURIComponent(whId)}`, { method: "DELETE" }),
  testWebhook: (id: string, whId: string) =>
    req<ApiResults["testWebhook"]>(`/api/projects/${id}/webhooks/${encodeURIComponent(whId)}/test`, { method: "POST", body: {} }),
  webhookDeliveries: (id: string, whId: string) =>
    req<ApiResults["deliveries"]>(`/api/projects/${id}/webhooks/${encodeURIComponent(whId)}/deliveries`),

  // OpenAPI & Guide
  openApiUrl: (id: string) => `/api/projects/${id}/openapi.json`,
  integrationGuide: async () => {
    const res = await fetch("/integration.md", { credentials: "same-origin" });
    if (!res.ok) throw new CloudApiError(res.status, { error: "Could not load integration guide" });
    return res.text();
  },
};
