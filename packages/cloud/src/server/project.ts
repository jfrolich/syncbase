import { DurableObject } from "cloudflare:workers";
import { z } from "zod";
import { CONTROL_WORKSPACE_ID, controlPreview, controlUrl, type ControlRow, type ControlSnapshotPayload } from "../shared/control-schema.ts";
import { filterLogs } from "../shared/logs.ts";
import { evaluatePolicy, policySchema, simulationSchema } from "../shared/policies.ts";
import { diffSchema, label, parseSchema, workspaceId } from "../shared/schema.ts";
import type { CreatedProject, LogEntry, ProjectKey, Provision, SchemaVersion, Snapshot, WebhookDelivery, Workspace, WorkspaceDetail } from "../shared/types.ts";
import { authConfig, digest } from "./auth.ts";
import { controlConfig, controlShard, disconnectControlReader, syncControlPlane } from "./control-sync.ts";
import { BUCKET_NAME_RE, BucketStore, deleteBucketObjects } from "./files.ts";
import { start } from "./hosted.ts";
import { HostingStore } from "./hosting.ts";
import { ApiFailure, check, found, id, ok, permit, respond, scope, secret } from "./http.ts";
import { advisors, overview } from "./observability.ts";
import { fanoutShardsChanged, parsePartitions } from "./partitions.ts";
import { engineConfig, Records, root, scopes, sequencer, shardNames, type DirectoryEntry, type EngineConfig, type Runtime } from "./platform.ts";
import { SnapshotStore } from "./snapshots.ts";
import { Directory } from "./users.ts";
import { buildTestPayload, deliverWebhook, WebhookStore } from "./webhooks.ts";

const projectSettings = z.strictObject({ name: label.optional(), paused: z.boolean().optional(), fanoutShards: z.int().min(1).max(16).optional() });
const workspaceSettings = z.strictObject({ name: label.optional(), paused: z.boolean().optional(), warmReader: z.boolean().optional() });
const keyInput = z.strictObject({ name: label, kind: z.enum(["secret", "publishable", "scoped"]).default("scoped"), scopes: z.array(scope).default([]) });
const publicKey = ({ digest, ...key }: Runtime["keys"][number]) => key;
const publicWorkspace = ({ generation, ...ws }: DirectoryEntry): Workspace => ws;
const provision = ({ schema, schemaVersion, partitions, policies }: Runtime): Provision => ({ schema, schemaVersion, partitions, policies });
async function makeKey(project: string, input: Pick<ProjectKey, "kind" | "name" | "scopes">) {
  const publishable = input.kind === "publishable";
  const token = `sb_${publishable ? "pub" : "sec"}_${project}_${publishable ? id() : secret()}`;
  const key: Runtime["keys"][number] = {
    name: input.name, kind: input.kind, scopes: publishable ? [] : input.kind === "secret" ? scopes : input.scopes,
    id: id(), createdAt: Date.now(), lastUsedAt: null, digest: await digest(token), preview: publishable ? token : `sb_sec_…${token.slice(-6)}`,
  };
  return { key, token };
}

export class ProjectDO extends DurableObject {
  private db = new Records(this.ctx);
  private projected?: { revision: number; rows: ControlRow[] };
  private projecting?: Promise<void>;
  private deleting = false;
  private users = new Directory(this.db, async (previous, next, sid) => {
    await Promise.all(previous.memberships.map(async m => {
      const ws = this.workspace(m.workspaceId);
      if (!ws) return;
      const keep = next?.memberships.find(n => n.workspaceId === ws.id)?.syncGroups ?? [];
      const removed = m.syncGroups.filter(g => !keep.includes(g));
      await Promise.all(this.shards(ws).map(s => s.disconnect(previous.id, removed, sid)));
    }));
  }, () => this.changed());
  private webhooks = new WebhookStore(this.db);
  private snapshots = new SnapshotStore(this.db);
  private buckets = new BucketStore(this.db);
  private hosting = new HostingStore(this.db, this.env, () => found(this.runtime()).project.id, live => start(this.env, this.ctx.exports, live));
  runtime(): Runtime | undefined {
    const saved = this.db.get<Runtime>("runtime");
    return saved && { ...saved, webhooks: this.webhooks.filters() };
  }
  owner() { return this.db.get<string>("owner"); }
  workspace(ws: string) { return this.db.get<DirectoryEntry>(`ws:${ws}`); }
  allWorkspaces() { return this.workspaces(); }
  endUser(uid: string) { return this.users.get(uid); }
  getBucket(name: string) { return this.buckets.get(name); }
  listBuckets() { return this.buckets.list(); }
  validSession(sid: string, uid: string, ws: string) { return this.users.valid(sid, uid, ws); }
  /** What serves its app needs to know. Nothing when there is no such project (any more). */
  hosted() {
    const r = !this.deleting && this.runtime();
    return r ? this.hosting.live(r.project.paused) : null;
  }
  uploaded(sha: string, bytes: number) { this.hosting.uploaded(sha, bytes); }
  adopt(binding: string, key: string) { check(!this.deleting && this.owner(), 404, "Not found"); this.hosting.adopt(binding, key); }
  lostDomain(host: string) { this.hosting.lost(host); }
  appLogs(lines: Pick<LogEntry, "level" | "message">[]) {
    for (const line of lines) this.record({ ...line, category: "app", status: line.level === "error" ? 500 : 200 });
  }
  listWebhooks() { return this.webhooks.list(); }
  recordWebhookDelivery(delivery: WebhookDelivery) {
    if (this.deleting || !this.owner()) return;
    this.webhooks.recordDelivery(delivery);
    this.record({
      category: "webhook",
      level: delivery.ok ? "info" : "warn",
      workspaceId: delivery.workspaceId,
      status: delivery.status,
      durationMs: delivery.durationMs,
      message: `Webhook ${delivery.event} ${delivery.model}`,
    });
  }
  listSnapshots(ws?: string) { return this.snapshots.list(ws); }
  getSnapshot(snapId: string) { return this.snapshots.get(snapId); }
  saveSnapshot(snapshot: Snapshot) { this.snapshots.save(snapshot); this.changed(); }
  removeSnapshot(snapId: string) {
    const removed = this.snapshots.remove(snapId);
    this.changed();
    return removed;
  }
  private revision() { return this.db.get<number>("controlRevision") ?? 0; }
  private changed() { this.db.set("controlRevision", this.revision() + 1); }
  controlSnapshot(): ControlSnapshotPayload {
    const r = found(this.runtime());
    const { builtIn, tokenTtlSeconds, jwks } = r.auth;
    const webhooks = this.webhooks.list().map(({ id, url, enabled, models, events, createdAt }) =>
      ({ id, url: controlUrl(url), enabled, models, events, createdAt }));
    return {
      ...provision(r), project: r.project, controlRevision: this.revision(), workspaces: this.workspaces().map(publicWorkspace),
      schemaVersions: this.db.list<SchemaVersion>("version:"), snapshots: this.snapshots.list(), buckets: this.buckets.list(),
      authConfig: { builtinEnabled: builtIn, tokenTtlSeconds, issuer: jwks?.issuer, audience: jwks?.audience,
        jwksUrl: jwks && controlUrl(jwks.url) || undefined, claimMap: jwks?.claims },
      users: this.db.list("user:"),
      keys: r.keys.map(k => ({ ...publicKey(k), preview: controlPreview(k), lastUsedAt: this.db.get<number>(`used:${k.id}`) ?? null })),
      webhooks,
      deliveries: webhooks.flatMap(wh => this.webhooks.deliveries(wh.id).slice(0, 20).map(
        ({ id, webhookId, event, model, workspaceId, status, ok, durationMs, timestamp }) => ({
          id, webhookId, event, model, workspaceId, status, ok, durationMs, createdAt: timestamp,
          error: ok ? "" : status ? `HTTP ${status}` : "Delivery failed",
        }))),
      logs: this.logs(200),
    };
  }
  // One writer per project. Concurrent requests share the in-flight commit, then
  // the first waiter snapshots all intervening edits in a single follow-up diff.
  async syncControl() {
    const target = this.revision();
    while (!this.deleting && (this.projected?.revision ?? -1) < target) {
      if (!this.projecting) {
        const snapshot = this.controlSnapshot();
        const confirmed = this.projected?.rows;
        this.projected = undefined; // On a partial failure, recover from confirmed storage.
        this.projecting = syncControlPlane(this.env, snapshot.project.id, snapshot, confirmed)
          .then(rows => { this.projected = { revision: snapshot.controlRevision, rows }; })
          .finally(() => { this.projecting = undefined; });
      }
      await this.projecting;
    }
  }
  ensureWorkspace(key: string, name?: string) {
    const r = found(this.runtime());
    const idKey = workspaceId.parse(key);
    const existing = this.workspace(idKey);
    if (existing) return existing;
    const ws = this.createWorkspace(idKey, name ? label.parse(name) : idKey);
    this.save(r);
    return ws;
  }
  private workspaces() { return this.db.list<DirectoryEntry>("ws:"); }
  private shards(ws: DirectoryEntry) { return shardNames(engineConfig(found(this.runtime()), ws)).map(name => this.env.FANOUT.getByName(name)); }
  private active(ws: DirectoryEntry) { return this.db.list<string>(`partition:${ws.generation}:`); }
  private save(runtime: Runtime) {
    check(runtime.project.configVersion === this.runtime()?.project.configVersion, 409, "Configuration changed. Retry your edit.");
    runtime.project.configVersion++;
    this.db.set("runtime", runtime);
    this.changed();
  }
  private createWorkspace(key: string, name: string) {
    check(!this.workspace(key) && !this.db.get(`deleted:${key}`), 409, "Workspace ID already used");
    const ws: DirectoryEntry = { id: key, name, createdAt: Date.now(), paused: false, generation: id() };
    this.db.set(`ws:${key}`, ws);
    return ws;
  }
  async create(projectId: string, owner: string, name: string): Promise<CreatedProject> {
    const server = await makeKey(projectId, { kind: "secret", name: "Server", scopes });
    const client = await makeKey(projectId, { kind: "publishable", name: "Client", scopes: [] });
    const runtime: Runtime = {
      project: { name, id: projectId, createdAt: Date.now(), paused: false, configVersion: 1, schemaVersion: 0, fanoutShards: 4 },
      keys: [server.key, client.key], signingSecret: secret(), schema: { models: {} }, schemaVersion: 0, webhooks: [],
      policies: {}, partitions: { strategy: "single" }, auth: { builtIn: false, signup: false, jwks: null, tokenTtlSeconds: 3600 },
    };
    check(!this.runtime(), 409);
    this.db.set("owner", owner);
    this.db.set("runtime", runtime);
    this.createWorkspace("default", "Default");
    this.changed();
    return { project: runtime.project, secretKey: server.token, publishableKey: client.token, signingSecret: runtime.signingSecret };
  }
  // One registration per new partition, never a per-commit directory lookup.
  async activate(config: EngineConfig, pid: string) {
    const r = found(this.runtime());
    if (config.workspaceId === CONTROL_WORKSPACE_ID) {
      permit(config.projectId === r.project.id && pid === "");
      return controlConfig(r.project.id);
    }
    const ws = found(this.workspace(config.workspaceId));
    permit(!ws.paused && !r.project.paused && ws.generation === config.generation);
    // A socket can outlive a project rename or key creation. Reject only a
    // stale routing decision and initialize the owner with current policies.
    permit(JSON.stringify(config.partitions) === JSON.stringify(r.partitions));
    this.db.set(`partition:${ws.generation}:${pid}`, pid);
    await Promise.all(this.shards(ws).map(s => s.register(pid)));
    return engineConfig(r, ws);
  }
  record(log: Omit<LogEntry, "id" | "timestamp">, keyId?: string) {
    if (this.deleting || !this.owner()) return;
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS logs (seq INTEGER PRIMARY KEY, value TEXT NOT NULL)");
    const entry = { ...log, id: id(), timestamp: Date.now() };
    sql.exec("INSERT INTO logs(value) VALUES (?)", JSON.stringify(entry));
    sql.exec("DELETE FROM logs WHERE seq <= (SELECT MAX(seq)-2000 FROM logs)");
    if (keyId) this.db.set(`used:${keyId}`, entry.timestamp);
    if (entry.level === "error") console.error(entry);
    this.changed();
    // All gateway requests and webhook deliveries finish here, including socket writes.
    this.ctx.waitUntil(this.syncControl());
  }
  private logs(limit = 2000) {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS logs (seq INTEGER PRIMARY KEY, value TEXT NOT NULL)");
    return sql.exec<{ value: string }>("SELECT value FROM logs ORDER BY seq DESC LIMIT ?", limit).toArray().map(r => JSON.parse(r.value) as LogEntry);
  }
  private async connections(ws: DirectoryEntry) {
    return (await Promise.all(this.shards(ws).map(s => s.listConnections()))).flat();
  }
  private async detail(ws: DirectoryEntry, compact = false): Promise<WorkspaceDetail> {
    const config = engineConfig(found(this.runtime()), ws);
    const partitions = await Promise.all(this.active(ws).map(pid => sequencer(this.env, config, pid).stats(config, pid, compact)));
    return { ...publicWorkspace(ws), partitions, activeConnections: (await this.connections(ws)).length };
  }
  private async disconnectAll(revokedKey?: ProjectKey) {
    const pending = this.workspaces().flatMap(w => this.shards(w).map(s => s.disconnect()));
    if (revokedKey) pending.push(disconnectControlReader(this.env, found(this.runtime()).project.id, revokedKey.id));
    await Promise.all(pending);
  }
  private async saveWebhooks(r: Runtime) {
    this.save(r);
    const current = found(this.runtime());
    // From here on every partition queues the changes the webhook asks for, whatever a gateway remembers.
    await Promise.all(this.workspaces().flatMap(ws => {
      const config = engineConfig(current, ws);
      return this.active(ws).map(pid => sequencer(this.env, config, pid).configure(config, pid));
    }));
  }
  private async erase(ws: DirectoryEntry, r: Runtime) {
    const config = engineConfig(r, ws);
    const shards = this.shards(ws);
    this.db.remove(`ws:${ws.id}`);
    this.db.set(`deleted:${ws.id}`, true);
    await Promise.all([
      ...shards.map(s => s.erase()),
      ...this.active(ws).map(pid => sequencer(this.env, config, pid).erase(config)),
      this.env.READER.getByName(root(config)).erase(),
    ]);
  }
  private async configure(r: Runtime, input: unknown) {
    const patch = z.strictObject({ schema: z.unknown().optional(), partitions: z.unknown().optional(), policies: policySchema.optional() }).parse(input);
    const old = JSON.stringify(provision(r));
    const schema = patch.schema === undefined ? r.schema : parseSchema(patch.schema);
    const partitions = parsePartitions(patch.partitions === undefined ? r.partitions : patch.partitions, schema);
    const diff = diffSchema(r.schema, schema);
    if (diff.some(d => d.breaking)) throw new ApiFailure(409, "Schema migration required", diff);
    if (JSON.stringify(partitions) !== JSON.stringify(r.partitions)) {
      check(!this.workspaces().some(w => this.active(w).length), 409, "Changing partition ownership requires a data migration");
    }
    r.partitions = partitions;
    r.policies = patch.policies ?? r.policies;
    check(Object.keys(r.policies).every(k => Object.hasOwn(schema.models, k)), 400, "Unknown policy model");
    if (diff.length) {
      r.schema = schema;
      r.project.schemaVersion = ++r.schemaVersion;
      this.db.set(`version:${r.schemaVersion}`, { version: r.schemaVersion, schema, diff, createdAt: Date.now() } satisfies SchemaVersion);
    }
    if (old === JSON.stringify(provision(r))) return;
    this.save(r);
    await Promise.all(this.workspaces().flatMap(ws => {
      const config = engineConfig(r, ws);
      return [ ...this.shards(ws).map(s => s.configure(config)),
        ...this.active(ws).map(pid => sequencer(this.env, config, pid).configure(config, pid)) ];
    }));
  }
  async handle(method: string, path: string, body: unknown, params: Record<string, string>) {
    const result = await respond(async () => {
      const r = found(this.runtime());
      const [route, key, sub, action] = path.split("/");
      if (route === "public" && method === "POST") return this.users.public(r, key!, body);
      if (route === "auth" && key === "users") {
        check(/^auth\/users(?:\/[a-f0-9]{32}(?:\/token)?)?$/.test(path) && (!action || method === "POST"), 404, "Not found");
        return this.users.admin(r, method, sub, action, body);
      }
      if (route === "workspaces") {
        check(/^workspaces(?:\/[^/]+(?:\/compact)?)?$/.test(path), 404, "Not found");
        if (!key && method === "GET") return Response.json({ workspaces: this.workspaces().map(publicWorkspace) });
        if (!key && method === "POST") {
          const input = z.object({ id: workspaceId, name: label.optional() }).parse(body);
          const ws = this.createWorkspace(input.id, input.name ?? input.id);
          this.save(r);
          return Response.json({ workspace: await this.detail(ws) });
        }
        const ws = found(this.workspace(workspaceId.parse(key)));
        if (!sub && method === "GET") return Response.json({ workspace: await this.detail(ws) });
        if (!sub && method === "PATCH") {
          const patch = workspaceSettings.parse(body);
          const turnOffReader = ws.warmReader && patch.warmReader === false;
          Object.assign(ws, patch);
          this.db.set(`ws:${ws.id}`, ws);
          this.save(r);
          if (ws.paused) await Promise.all(this.shards(ws).map(s => s.disconnect()));
          if (turnOffReader) await this.env.READER.getByName(root(engineConfig(r, ws))).erase();
          return Response.json({ workspace: await this.detail(ws) });
        }
        if (!sub && method === "DELETE") { this.save(r); await this.erase(ws, r); return ok(); }
        if (sub === "compact" && method === "POST") return Response.json({ partitions: (await this.detail(ws, true)).partitions });
      }
      if (route === "storage" && key === "buckets") {
        const bucketName = sub ? decodeURIComponent(sub) : undefined;
        check(!action && (!bucketName || BUCKET_NAME_RE.test(bucketName)), 404, "Not found");
        if (!bucketName && method === "GET") return Response.json({ buckets: this.buckets.list() });
        if (!bucketName && method === "POST") {
          const bucket = this.buckets.create(body);
          this.save(r);
          return Response.json({ bucket });
        }
        if (bucketName && method === "PATCH") {
          const bucket = this.buckets.update(bucketName, body);
          this.save(r);
          return Response.json({ bucket });
        }
        if (bucketName && method === "DELETE") {
          this.buckets.remove(bucketName);
          this.save(r);
          await deleteBucketObjects(this.env.SEGMENTS, r.project.id, bucketName);
          return ok();
        }
      }
      if (route === "hosting") return this.hosting.handle(method, path.split("/").slice(1).join("/"), body);
      if (route === "webhooks") {
        check(/^webhooks(?:\/[a-f0-9]{32}(?:\/(?:test|deliveries))?)?$/.test(path), 404, "Not found");
        if (!key && method === "GET") return Response.json({ webhooks: this.webhooks.list() });
        if (!key && method === "POST") {
          const webhook = this.webhooks.create(body);
          await this.saveWebhooks(r);
          return Response.json({ webhook });
        }
        if (key && !sub && method === "PATCH") {
          const webhook = this.webhooks.update(key, body);
          await this.saveWebhooks(r);
          return Response.json({ webhook });
        }
        if (key && !sub && method === "DELETE") {
          this.webhooks.remove(key);
          await this.saveWebhooks(r);
          return ok();
        }
        if (key && sub === "deliveries" && method === "GET") {
          return Response.json({ deliveries: this.webhooks.deliveries(key) });
        }
        if (key && sub === "test" && method === "POST") {
          const wh = found(this.webhooks.get(key));
          const model = wh.models[0] ?? Object.keys(r.schema.models)[0] ?? "item";
          const wsId = wh.workspaces[0] ?? this.workspaces()[0]?.id ?? "default";
          const delivery = await deliverWebhook(wh, buildTestPayload(r.project.id, wsId, model));
          this.recordWebhookDelivery(delivery);
          return Response.json({ delivery });
        }
      }
      if (route === "keys") {
        check(/^keys(?:\/[a-f0-9]{32}(?:\/rotate)?)?$/.test(path) && (!sub || method === "POST"), 404, "Not found");
        if (!key && method === "GET") return Response.json({ keys: r.keys.map(k => ({ ...publicKey(k), lastUsedAt: this.db.get(`used:${k.id}`) ?? null })) });
        const previous = key && found(r.keys.find(k => k.id === key));
        if (previous && method === "DELETE") {
          r.keys = r.keys.filter(k => k !== previous);
          this.save(r);
          await this.disconnectAll(previous);
          return ok();
        }
        if (method === "POST" && (!key || sub === "rotate")) {
          const result = await makeKey(r.project.id, previous || keyInput.parse(body));
          if (previous) { result.key.id = previous.id; r.keys = r.keys.filter(k => k !== previous); }
          r.keys.push(result.key);
          this.save(r);
          if (previous) await this.disconnectAll(previous);
          return Response.json({ key: publicKey(result.key), token: result.token });
        }
      }
      switch (`${method} ${path}`) {
        case "GET ": return Response.json({ project: r.project });
        case "PATCH ": {
          const patch = projectSettings.parse(body);
          const shardsChanged = fanoutShardsChanged(r.partitions, r.project.fanoutShards, patch.fanoutShards);
          if (shardsChanged) await this.disconnectAll();
          Object.assign(r.project, patch);
          this.save(r);
          if (r.project.paused) await this.disconnectAll();
          if (shardsChanged) {
            await Promise.all(this.workspaces().flatMap(ws => {
              const config = engineConfig(r, ws);
              const pids = this.active(ws);
              return [
                ...this.shards(ws).map(async s => {
                  await s.configure(config);
                  for (const pid of pids) await s.register(pid);
                }),
                ...pids.map(pid => sequencer(this.env, config, pid).configure(config, pid)),
              ];
            }));
          }
          return Response.json({ project: r.project });
        }
        case "DELETE ": {
          r.project.paused = true;
          this.save(r);
          this.deleting = true;
          await Promise.allSettled([this.projecting]);
          const config = controlConfig(r.project.id);
          await sequencer(this.env, config, "").erase(config);
          await controlShard(this.env, r.project.id).erase();
          this.projected = undefined;
          await Promise.all(this.workspaces().map(ws => this.erase(ws, r)));
          await this.hosting.erase();
          await this.env.ACCOUNT.getByName(found(this.owner())).link(r.project.id, false);
          await this.ctx.storage.deleteAll();
          this.db = new Records(this.ctx);
          return ok();
        }
        case "GET schema/versions": return Response.json({ versions: this.db.list<SchemaVersion>("version:").sort((a,b) => b.version - a.version) });
        case "POST schema": await this.configure(r, { schema: body }); return Response.json({ schema: r.schema, schemaVersion: r.schemaVersion });
        case "GET schema": return Response.json({ schema: r.schema, schemaVersion: r.schemaVersion });
        case "POST provision": await this.configure(r, body); return Response.json(provision(r));
        case "GET provision": return Response.json(provision(r));
        case "GET partitions": return Response.json(r.partitions);
        case "PUT partitions": await this.configure(r, { partitions: body }); return Response.json(r.partitions);
        case "GET policies": return Response.json(r.policies);
        case "PUT policies": await this.configure(r, { policies: body }); return Response.json(r.policies);
        case "POST policies/simulate": {
          const input = simulationSchema.parse(body);
          return Response.json(evaluatePolicy(r.policies, input, found(r.schema.models[input.model]).allowedSyncGroupPrefixes));
        }
        case "GET auth/config": return Response.json(r.auth);
        case "PUT auth/config":
          r.auth = authConfig.parse({ ...r.auth, ...z.record(z.string(), z.unknown()).parse(body) });
          this.save(r);
          if (!r.auth.builtIn) this.users.revokeLogins();
          await this.disconnectAll();
          return Response.json(r.auth);
        case "POST auth/signing-secret/rotate": {
          const { graceSeconds } = z.object({ graceSeconds: z.int().min(0).max(86400).default(300) }).parse(body);
          r.previous = { secret: r.signingSecret, until: Date.now() + graceSeconds * 1000 };
          r.signingSecret = secret();
          this.save(r);
          await this.disconnectAll();
          return Response.json({ signingSecret: r.signingSecret, graceUntil: r.previous.until });
        }
        case "GET realtime/connections": {
          const list = params.workspaceId ? [found(this.workspace(params.workspaceId))] : this.workspaces();
          return Response.json({ connections: (await Promise.all(list.map(ws => this.connections(ws)))).flat() });
        }
        case "GET logs": return Response.json({ logs: filterLogs(this.logs(), z.object({
          workspaceId: workspaceId.optional(), userId: label.optional(), search: z.string().optional(),
          category: z.enum(["sync", "query", "policy", "auth", "admin", "compaction", "storage", "webhook", "app"]).optional(), level: z.enum(["info", "warn", "error"]).optional(),
          status: z.coerce.number().optional(), limit: z.coerce.number().int().optional(), before: z.coerce.number().optional(),
        }).parse(params)) });
        case "GET advisors": case "GET overview": {
          const details = await Promise.all(this.workspaces().map(w => this.detail(w)));
          return Response.json(path === "overview"
            ? overview(r, details, this.logs(), { storageBuckets: this.buckets.count(), webhooksCount: this.webhooks.count(), snapshotsCount: this.snapshots.count() })
            : { advisors: advisors(r, details) });
        }
      }
      throw new ApiFailure(404, "Not found");
    });
    const version = this.runtime()?.project.configVersion;
    if (version) result.headers.set("x-syncbase-config-version", String(version));
    return result;
  }
}
