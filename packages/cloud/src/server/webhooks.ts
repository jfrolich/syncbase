import { z } from "zod";
import type { MutationOp, ServerBatch, Webhook, WebhookDelivery, WebhookEvent } from "../shared/types.ts";
import { ApiFailure, check, found, id } from "./http.ts";
import type { Records } from "./platform.ts";

export type WebhookKV = Pick<Records, "get" | "set" | "remove" | "list">;

export interface WebhookPayload {
  id: string;
  type: WebhookEvent | "test";
  projectId: string;
  workspaceId: string;
  model: string;
  timestamp: number;
  record: Record<string, unknown>;
}

const MAX_WEBHOOKS = 50;
const MAX_DELIVERIES = 50;
const MAX_HEADERS = 16;
const MAX_BATCH_DELIVERIES = 25;
const PREVIEW_LIMIT = 1024;
const DELIVERY_TIMEOUT_MS = 5000;
const RETRY_DELAY_MS = 250;

const WEBHOOK_PREFIX = "webhook:";
const DELIVERY_PREFIX = "whdel:";

const BLOCKED_HOSTS = new Set([
  "0.0.0.0",
  "::",
  "169.254.169.254",
  "100.100.100.200",
  "metadata",
  "metadata.google.internal",
  "metadata.goog",
  "instance-data",
  "fd00:ec2::254",
]);

const HEADER_NAME_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const HEADER_INJECTION_RE = /[\r\n\0]/;
const IPV4_RE = /^\d{1,3}(?:\.\d{1,3}){3}$/;
const DOMAIN_RE = /^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/;

const encoder = new TextEncoder();

function toHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

function generateWebhookSecret(): string {
  const bytes = new Uint8Array(24);
  crypto.getRandomValues(bytes);
  return `whsec_${toHex(bytes)}`;
}

function dedupe<T>(values: readonly T[]): T[] {
  return [...new Set(values)];
}

function truncate(value: string, limit: number): string {
  return value.length <= limit ? value : value.slice(0, limit);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isBlockedHost(rawHost: string): boolean {
  const host = (rawHost.startsWith("[") && rawHost.endsWith("]") ? rawHost.slice(1, -1) : rawHost).toLowerCase();
  if (!host || host.endsWith(".")) return true;
  if (BLOCKED_HOSTS.has(host)) return true;
  if (host.startsWith("169.254.")) return true;
  if (host.startsWith("fe80:") || host.startsWith("fe8") || host.startsWith("fe9") || host.startsWith("fea") || host.startsWith("feb")) {
    if (host.includes(":")) return true;
  }
  if (host.startsWith("::ffff:")) {
    const mapped = host.slice("::ffff:".length);
    if (mapped.startsWith("169.254.") || mapped.startsWith("a9fe:") || mapped === "0.0.0.0" || mapped === "0:0" || mapped === "6464:64c8") {
      return true;
    }
  }
  return false;
}

function isValidHost(rawHost: string): boolean {
  const host = (rawHost.startsWith("[") && rawHost.endsWith("]") ? rawHost.slice(1, -1) : rawHost).toLowerCase();
  if (!host || /\s/.test(host)) return false;
  if (host === "localhost" || host === "::1") return true;
  if (IPV4_RE.test(host)) {
    const octets = host.split(".").map(Number);
    return octets.every((n) => Number.isInteger(n) && n >= 0 && n <= 255);
  }
  if (rawHost.startsWith("[") && rawHost.endsWith("]")) {
    return /^[0-9a-f:.]+$/i.test(host) && host.includes(":");
  }
  return DOMAIN_RE.test(host);
}

function validateWebhookUrl(raw: string): string | null {
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    return "Endpoint URL must be a valid http:// or https:// URL";
  }
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    return "Endpoint URL must use http:// or https://";
  }
  if (parsed.username !== "" || parsed.password !== "") {
    return "Endpoint URL must not include embedded credentials";
  }
  if (!isValidHost(parsed.hostname)) {
    return "Endpoint URL must specify a valid host";
  }
  if (isBlockedHost(parsed.hostname)) {
    return "Endpoint URL host is not allowed";
  }
  return null;
}

function validateHeaders(headers: Record<string, string>): string | null {
  const entries = Object.entries(headers);
  if (entries.length > MAX_HEADERS) {
    return `At most ${MAX_HEADERS} custom headers are allowed`;
  }
  for (const [rawKey, value] of entries) {
    const key = rawKey.trim();
    if (!key || key.length > 128 || !HEADER_NAME_RE.test(key) || HEADER_INJECTION_RE.test(rawKey)) {
      return `Invalid header name: ${rawKey || "(empty)"}`;
    }
    if (value.length > 2048 || HEADER_INJECTION_RE.test(value)) {
      return `Invalid value for header "${key}"`;
    }
  }
  return null;
}

const webhookEventSchema = z.enum(["put", "patch", "delete"]);

const urlSchema = z
  .string()
  .trim()
  .min(1, "Endpoint URL is required")
  .max(2048, "Endpoint URL is too long")
  .superRefine((val, ctx) => {
    const problem = validateWebhookUrl(val);
    if (problem) ctx.addIssue({ code: "custom", message: problem });
  });

const headersSchema = z
  .record(z.string(), z.string())
  .superRefine((val, ctx) => {
    const problem = validateHeaders(val);
    if (problem) ctx.addIssue({ code: "custom", message: problem });
  })
  .transform((val) => {
    const normalized: Record<string, string> = {};
    for (const [k, v] of Object.entries(val)) {
      normalized[k.trim()] = v;
    }
    return normalized;
  });

const createWebhookSchema = z.strictObject({
  name: z.string().trim().min(1, "Name is required").max(80, "Name must be at most 80 characters"),
  url: urlSchema,
  enabled: z.boolean().default(true),
  models: z.array(z.string().trim().min(1).max(96)).max(128).default([]).transform(dedupe),
  events: z
    .array(webhookEventSchema)
    .min(1, "Select at least one event")
    .default(["put", "patch", "delete"])
    .transform(dedupe),
  workspaces: z.array(z.string().trim().min(1).max(64)).max(128).default([]).transform(dedupe),
  headers: headersSchema.default({}),
});

const updateWebhookSchema = z.strictObject({
  name: z.string().trim().min(1, "Name is required").max(80, "Name must be at most 80 characters").optional(),
  url: urlSchema.optional(),
  enabled: z.boolean().optional(),
  models: z.array(z.string().trim().min(1).max(96)).max(128).transform(dedupe).optional(),
  events: z.array(webhookEventSchema).min(1, "Select at least one event").transform(dedupe).optional(),
  workspaces: z.array(z.string().trim().min(1).max(64)).max(128).transform(dedupe).optional(),
  headers: headersSchema.optional(),
});

function parseOrThrow<T>(schema: z.ZodType<T>, input: unknown): T {
  const parsed = schema.safeParse(input);
  if (!parsed.success) {
    const issue = parsed.error.issues[0];
    throw new ApiFailure(400, issue?.message || "Invalid webhook configuration");
  }
  return parsed.data;
}

export class WebhookStore {
  constructor(private readonly db: WebhookKV) {}

  list(): Webhook[] {
    return this.db
      .list<Webhook>(WEBHOOK_PREFIX)
      .sort((a, b) => b.createdAt - a.createdAt || b.id.localeCompare(a.id));
  }

  get(whId: string): Webhook | undefined {
    return this.db.get<Webhook>(`${WEBHOOK_PREFIX}${whId}`);
  }

  count(): number {
    return this.db.list<Webhook>(WEBHOOK_PREFIX).length;
  }

  create(input: unknown): Webhook {
    check(this.count() < MAX_WEBHOOKS, 400, `Maximum of ${MAX_WEBHOOKS} webhooks per project reached`);
    const data = parseOrThrow(createWebhookSchema, input);
    const webhook: Webhook = {
      id: id(),
      name: data.name,
      url: data.url,
      enabled: data.enabled,
      models: data.models,
      events: data.events,
      workspaces: data.workspaces,
      headers: data.headers,
      secret: generateWebhookSecret(),
      createdAt: Date.now(),
    };
    this.db.set(`${WEBHOOK_PREFIX}${webhook.id}`, webhook);
    return webhook;
  }

  update(whId: string, input: unknown): Webhook {
    const existing = found(this.get(whId));
    const patch = parseOrThrow(updateWebhookSchema, input);
    const updated: Webhook = {
      ...existing,
      name: patch.name ?? existing.name,
      url: patch.url ?? existing.url,
      enabled: patch.enabled ?? existing.enabled,
      models: patch.models ?? existing.models,
      events: patch.events ?? existing.events,
      workspaces: patch.workspaces ?? existing.workspaces,
      headers: patch.headers ?? existing.headers,
    };
    this.db.set(`${WEBHOOK_PREFIX}${whId}`, updated);
    return updated;
  }

  remove(whId: string): void {
    found(this.get(whId));
    this.db.remove(`${WEBHOOK_PREFIX}${whId}`);
    this.db.remove(`${DELIVERY_PREFIX}${whId}`);
  }

  recordDelivery(delivery: WebhookDelivery): void {
    if (!this.get(delivery.webhookId)) return;
    const key = `${DELIVERY_PREFIX}${delivery.webhookId}`;
    const existing = this.db.get<WebhookDelivery[]>(key) ?? [];
    const next = [delivery, ...existing].slice(0, MAX_DELIVERIES);
    this.db.set(key, next);
  }

  deliveries(whId: string): WebhookDelivery[] {
    found(this.get(whId));
    const entries = this.db.get<WebhookDelivery[]>(`${DELIVERY_PREFIX}${whId}`) ?? [];
    return entries.slice().sort((a, b) => b.timestamp - a.timestamp);
  }

  matching(workspaceId: string, model: string, event: WebhookEvent): Webhook[] {
    return this.list().filter((wh) => matchesWebhook(wh, workspaceId, model, event));
  }
}

function matchesWebhook(wh: Webhook, workspaceId: string, model: string, event: WebhookEvent): boolean {
  if (!wh.enabled) return false;
  if (wh.workspaces.length > 0 && !wh.workspaces.includes(workspaceId)) return false;
  if (wh.models.length > 0 && !wh.models.includes(model)) return false;
  return wh.events.includes(event);
}

export async function signPayload(secret: string, timestamp: number, body: string): Promise<string> {
  const key = await crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const sig = await crypto.subtle.sign("HMAC", key, encoder.encode(`${timestamp}.${body}`));
  return `t=${timestamp},v1=${toHex(new Uint8Array(sig))}`;
}

export async function deliverWebhook(
  wh: Webhook,
  payload: WebhookPayload,
  fetchImpl: typeof fetch = fetch,
): Promise<WebhookDelivery> {
  const body = JSON.stringify(payload);
  const requestPreview = truncate(body, PREVIEW_LIMIT);
  const timestamp = payload.timestamp;
  const signature = await signPayload(wh.secret, timestamp, body);

  const headers = new Headers();
  for (const [key, value] of Object.entries(wh.headers)) {
    const lower = key.toLowerCase();
    if (lower === "x-syncbase-signature" || lower === "host" || lower === "content-length") continue;
    headers.set(key, value);
  }
  headers.set("content-type", "application/json");
  headers.set("x-syncbase-event", payload.type);
  headers.set("x-syncbase-delivery", payload.id);
  headers.set("x-syncbase-signature", signature);

  let lastResult: WebhookDelivery | undefined;

  for (let attempt = 1; attempt <= 2; attempt++) {
    const startedAt = Date.now();
    try {
      const response = await fetchImpl(wh.url, {
        method: "POST",
        headers,
        body,
        redirect: "manual",
        signal: AbortSignal.timeout(DELIVERY_TIMEOUT_MS),
      });
      const responseText = await response.text().catch(() => "");
      const delivery: WebhookDelivery = {
        id: payload.id,
        webhookId: wh.id,
        event: payload.type,
        model: payload.model,
        workspaceId: payload.workspaceId,
        status: response.status,
        ok: response.ok,
        durationMs: Math.max(0, Date.now() - startedAt),
        attempt,
        timestamp,
        requestPreview,
        responsePreview: truncate(responseText, PREVIEW_LIMIT),
      };
      if (response.status >= 500 && attempt < 2) {
        lastResult = delivery;
        await sleep(RETRY_DELAY_MS);
        continue;
      }
      return delivery;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      const delivery: WebhookDelivery = {
        id: payload.id,
        webhookId: wh.id,
        event: payload.type,
        model: payload.model,
        workspaceId: payload.workspaceId,
        status: 0,
        ok: false,
        durationMs: Math.max(0, Date.now() - startedAt),
        attempt,
        timestamp,
        requestPreview,
        responsePreview: truncate(message || "Network error", PREVIEW_LIMIT),
      };
      if (attempt < 2) {
        lastResult = delivery;
        await sleep(RETRY_DELAY_MS);
        continue;
      }
      return delivery;
    }
  }

  return lastResult!;
}

type RecordMutationOp = Extract<MutationOp, { op: WebhookEvent }>;

function extractMutationOps(op: MutationOp): RecordMutationOp[] {
  if (op.op === "put" || op.op === "patch" || op.op === "delete") return [op];
  if (op.op === "batch") return op.ops.flatMap(extractMutationOps);
  return [];
}

export async function dispatchBatchWebhooks(
  webhooks: Webhook[],
  projectId: string,
  workspaceId: string,
  batch: ServerBatch,
  onDelivery: (delivery: WebhookDelivery) => Promise<void> | void,
  fetchImpl: typeof fetch = fetch,
): Promise<void> {
  if (!webhooks.length || !batch.events.length) return;

  const tasks: { webhook: Webhook; payload: WebhookPayload }[] = [];
  const now = Date.now();

  for (const committed of batch.events) {
    for (const op of extractMutationOps(committed.op)) {
      const matched = webhooks.filter((wh) => matchesWebhook(wh, workspaceId, op.model, op.op));
      if (!matched.length) continue;

      const record: Record<string, unknown> =
        op.op === "delete"
          ? {
              id: op.id,
              seq: committed.seq,
              syncGroups: committed.syncGroups ?? op.syncGroups ?? [],
            }
          : {
              id: op.id,
              seq: committed.seq,
              fields: op.fields,
              syncGroups: committed.syncGroups ?? op.syncGroups ?? [],
            };

      for (const webhook of matched) {
        if (tasks.length >= MAX_BATCH_DELIVERIES) break;
        tasks.push({
          webhook,
          payload: {
            id: id(),
            type: op.op,
            projectId,
            workspaceId,
            model: op.model,
            timestamp: now,
            record,
          },
        });
      }
      if (tasks.length >= MAX_BATCH_DELIVERIES) break;
    }
    if (tasks.length >= MAX_BATCH_DELIVERIES) break;
  }

  if (!tasks.length) return;

  await Promise.allSettled(
    tasks.map(async ({ webhook, payload }) => {
      const delivery = await deliverWebhook(webhook, payload, fetchImpl);
      try {
        await onDelivery(delivery);
      } catch {
        // Keep other deliveries running if recording fails.
      }
    }),
  );
}

export function buildTestPayload(projectId: string, workspaceId: string, model: string): WebhookPayload {
  return {
    id: id(),
    type: "test",
    projectId,
    workspaceId,
    model: model || "example",
    timestamp: Date.now(),
    record: {
      id: `test_${id().slice(0, 8)}`,
      test: true,
      message: "Syncbase test webhook event",
    },
  };
}
