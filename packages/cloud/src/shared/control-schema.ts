import { stableId } from "@syncbase/client";
import type {
  EndUser, JwksConfig, LogEntry, Project, ProjectKey, Provision, RowState, SchemaDescriptor, SchemaVersion,
  Snapshot, StorageBucket, Webhook, WebhookDelivery, Workspace,
} from "./types.ts";

export const CONTROL_WORKSPACE_ID = "__control";
export const CONTROL_SCHEMA_VERSION = 1;

const string = { fieldType: "string", indexed: false } as const;
const number = { fieldType: "number", indexed: false } as const;
const boolean = { fieldType: "boolean", indexed: false } as const;
const indexedString = { ...string, indexed: true };
const indexedNumber = { ...number, indexed: true };
const columns = {
  ControlProject: {
    name: string, paused: boolean, fanoutShards: number, schemaVersion: number, configVersion: number,
    controlRevision: number, createdAt: number, schemaJson: string, partitionsJson: string, authConfigJson: string,
  },
  ControlWorkspace: { name: string, paused: boolean, warmReader: boolean, createdAt: number },
  ControlSchemaVersion: { version: indexedNumber, createdAt: number, schemaJson: string, diffJson: string },
  ControlPolicy: { model: indexedString, enforceSyncGroups: boolean, rulesJson: string },
  ControlWebhook: { url: string, modelsJson: string, eventsJson: string, enabled: boolean, createdAt: number },
  ControlWebhookDelivery: {
    webhookId: indexedString, event: string, model: string, workspaceId: string, status: number, ok: boolean,
    durationMs: number, error: string, createdAt: indexedNumber,
  },
  ControlBucket: { name: string, isPublic: boolean, maxFileSizeBytes: number, allowedMimeTypesJson: string, createdAt: number },
  ControlSnapshot: { workspaceId: indexedString, label: string, createdAt: indexedNumber, schemaVersion: number, rows: number, sizeBytes: number },
  ControlEndUser: { email: indexedString, name: string, disabled: boolean, createdAt: number, membershipsJson: string },
  ControlApiKey: { name: string, kind: string, scopesJson: string, preview: string, createdAt: number, lastUsedAt: number },
  ControlLog: {
    timestamp: indexedNumber, category: indexedString, level: indexedString, workspaceId: string, status: number,
    durationMs: number, message: string,
  },
};
export const CONTROL_SCHEMA: SchemaDescriptor = {
  models: Object.fromEntries(Object.entries(columns).map(([name, fields]) => [name, {
    name, loadStrategy: "instant", indexes: [], allowedSyncGroupPrefixes: [],
    fields: Object.entries({ key: string, ...fields }).map(([name, field]) => ({ name, ...field, lazy: false })),
  }])),
};

type Scalars = { string: string; number: number; boolean: boolean };
type Fields<T> = { [K in keyof T]: T[K] extends { fieldType: infer F extends keyof Scalars } ? Scalars[F] : never };
type Model = keyof typeof columns;
/** `id` is the project's own name for the item. The replica stores it as `key`, under a UUID made from it. */
export type ControlRow = {
  [M in Model]: { model: M; id: string; fields: Fields<typeof columns[M]> }
}[Model];

export interface ControlSnapshotPayload extends Provision {
  project: Project;
  controlRevision: number;
  workspaces: Workspace[];
  schemaVersions: SchemaVersion[];
  authConfig: {
    builtinEnabled: boolean; tokenTtlSeconds: number; issuer?: string; audience?: string;
    jwksUrl?: string; claimMap?: JwksConfig["claims"];
  };
  webhooks: Pick<Webhook, "id" | "url" | "models" | "events" | "enabled" | "createdAt">[];
  deliveries: (Pick<WebhookDelivery, "id" | "webhookId" | "event" | "model" | "workspaceId" | "status" | "ok" | "durationMs"> & {
    error: string; createdAt: number;
  })[];
  buckets: StorageBucket[];
  snapshots: Snapshot[];
  users: (EndUser & { name?: string })[];
  keys: ProjectKey[];
  logs: LogEntry[];
}

// REST previews can contain a complete publishable key. Never copy one into the replica.
export function controlPreview(key: ProjectKey) {
  return `${key.kind === "publishable" ? "sb_pub" : "sb_sec"}_…${key.preview.slice(-6)}`;
}

export function controlUrl(value: string) {
  const url = new URL(value);
  return url.origin + url.pathname;
}

/** Only scalar, explicitly selected metadata crosses the replica boundary. */
export function controlSnapshotToRows(s: ControlSnapshotPayload): ControlRow[] {
  const rows: ControlRow[] = [];
  const { builtinEnabled, tokenTtlSeconds, issuer, audience, jwksUrl, claimMap } = s.authConfig;
  const { id, name, paused, fanoutShards, configVersion, createdAt } = s.project;
  rows.push({ model: "ControlProject", id, fields: {
    name, paused, fanoutShards: fanoutShards ?? 4, schemaVersion: s.schemaVersion, configVersion, createdAt,
    controlRevision: s.controlRevision, schemaJson: JSON.stringify(s.schema), partitionsJson: JSON.stringify(s.partitions),
    authConfigJson: JSON.stringify({ builtinEnabled, tokenTtlSeconds, issuer, audience,
      jwksUrl: jwksUrl && controlUrl(jwksUrl), claimMap: claimMap && {
        userId: claimMap.userId, workspaceId: claimMap.workspaceId, roles: claimMap.roles, syncGroups: claimMap.syncGroups,
      } }),
  } });
  for (const { id, name, paused, warmReader, createdAt } of s.workspaces) {
    rows.push({ model: "ControlWorkspace", id, fields: { name, paused, warmReader: !!warmReader, createdAt } });
  }
  for (const { version, schema, diff, createdAt } of s.schemaVersions) {
    rows.push({ model: "ControlSchemaVersion", id: `v:${version}`, fields: {
      version, createdAt, schemaJson: JSON.stringify(schema), diffJson: JSON.stringify(diff),
    } });
  }
  for (const [model, { enforceSyncGroups, rules }] of Object.entries(s.policies)) {
    rows.push({ model: "ControlPolicy", id: model, fields: { model, enforceSyncGroups, rulesJson: JSON.stringify(rules) } });
  }
  for (const { id, url, models, events, enabled, createdAt } of s.webhooks) {
    rows.push({ model: "ControlWebhook", id, fields: {
      url: controlUrl(url), modelsJson: JSON.stringify(models), eventsJson: JSON.stringify(events), enabled, createdAt,
    } });
  }
  for (const { id, webhookId, event, model, workspaceId, status, ok, durationMs, error, createdAt } of s.deliveries) {
    rows.push({ model: "ControlWebhookDelivery", id, fields: { webhookId, event, model, workspaceId, status, ok, durationMs, error, createdAt } });
  }
  for (const { name, public: isPublic, maxFileSizeBytes, allowedMimeTypes, createdAt } of s.buckets) {
    rows.push({ model: "ControlBucket", id: name, fields: {
      name, isPublic, maxFileSizeBytes, allowedMimeTypesJson: JSON.stringify(allowedMimeTypes), createdAt,
    } });
  }
  for (const { id, workspaceId, label, createdAt, schemaVersion, rows: count, sizeBytes } of s.snapshots) {
    rows.push({ model: "ControlSnapshot", id, fields: { workspaceId, label, createdAt, schemaVersion, rows: count, sizeBytes } });
  }
  for (const { id, email, name, disabled, createdAt, memberships } of s.users) {
    rows.push({ model: "ControlEndUser", id, fields: {
      email, name: name ?? "", disabled, createdAt,
      membershipsJson: JSON.stringify(memberships.map(({ workspaceId, roles, syncGroups }) => ({ workspaceId, roles, syncGroups }))),
    } });
  }
  for (const key of s.keys) {
    const { id, name, kind, scopes, createdAt, lastUsedAt } = key;
    rows.push({ model: "ControlApiKey", id, fields: {
      name, kind, scopesJson: JSON.stringify(scopes), preview: controlPreview(key), createdAt, lastUsedAt: lastUsedAt ?? 0,
    } });
  }
  for (const { id, timestamp, category, level, workspaceId, status, durationMs, message } of s.logs) {
    rows.push({ model: "ControlLog", id, fields: {
      timestamp, category, level, workspaceId: workspaceId ?? "", status, durationMs: durationMs ?? 0, message,
    } });
  }
  return rows;
}

export const controlRowId = ({ model, id }: Pick<ControlRow, "model" | "id">) => stableId(model, id);

export function controlRow(model: string, row: RowState): ControlRow {
  const { key: id, ...fields } = Object.fromEntries(Object.entries(row.fields).map(([name, entry]) => [name, entry.value]));
  return { model, id, fields } as ControlRow;
}

export function controlRowsToState(rows: ControlRow[]): ControlSnapshotPayload | undefined {
  const root = rows.find(row => row.model === "ControlProject");
  if (!root) return;
  const { schemaJson, schemaVersion, partitionsJson, authConfigJson, controlRevision, ...project } = root.fields;
  const state: ControlSnapshotPayload = {
    project: { id: root.id, ...project, schemaVersion }, controlRevision, schemaVersion, schema: JSON.parse(schemaJson),
    partitions: JSON.parse(partitionsJson), authConfig: JSON.parse(authConfigJson), policies: {}, workspaces: [],
    schemaVersions: [], webhooks: [], deliveries: [], buckets: [], snapshots: [], users: [], keys: [], logs: [],
  };
  for (const { model, id, fields } of rows) {
    switch (model) {
      case "ControlWorkspace": state.workspaces.push({ id, ...fields }); break;
      case "ControlSchemaVersion": state.schemaVersions.push({ version: fields.version, createdAt: fields.createdAt,
        schema: JSON.parse(fields.schemaJson), diff: JSON.parse(fields.diffJson) }); break;
      case "ControlPolicy": state.policies[id] = { enforceSyncGroups: fields.enforceSyncGroups, rules: JSON.parse(fields.rulesJson) }; break;
      case "ControlWebhook": state.webhooks.push({ id, url: fields.url, enabled: fields.enabled, createdAt: fields.createdAt,
        models: JSON.parse(fields.modelsJson), events: JSON.parse(fields.eventsJson) }); break;
      case "ControlWebhookDelivery": state.deliveries.push({ id, ...fields, event: fields.event as WebhookDelivery["event"] }); break;
      case "ControlBucket": state.buckets.push({ name: fields.name, public: fields.isPublic, createdAt: fields.createdAt,
        maxFileSizeBytes: fields.maxFileSizeBytes, allowedMimeTypes: JSON.parse(fields.allowedMimeTypesJson) }); break;
      case "ControlSnapshot": state.snapshots.push({ id, ...fields }); break;
      case "ControlEndUser": state.users.push({ id, email: fields.email, name: fields.name, disabled: fields.disabled,
        createdAt: fields.createdAt, memberships: JSON.parse(fields.membershipsJson) }); break;
      case "ControlApiKey": state.keys.push({ id, name: fields.name, kind: fields.kind as ProjectKey["kind"],
        preview: fields.preview, scopes: JSON.parse(fields.scopesJson), createdAt: fields.createdAt, lastUsedAt: fields.lastUsedAt || null }); break;
      case "ControlLog": state.logs.push({ id, ...fields, workspaceId: fields.workspaceId || undefined,
        category: fields.category as LogEntry["category"], level: fields.level as LogEntry["level"] }); break;
    }
  }
  state.schemaVersions.sort((a, b) => b.version - a.version);
  state.logs.sort((a, b) => b.timestamp - a.timestamp);
  state.deliveries.sort((a, b) => b.createdAt - a.createdAt);
  state.snapshots.sort((a, b) => b.createdAt - a.createdAt);
  return state;
}
