import { expect, test } from "bun:test";
import { signSyncbaseToken } from "@syncbase/cf";
import { verifyToken } from "../src/server/auth.ts";
import { advisors, overview } from "../src/server/observability.ts";
import { filterLogs } from "../src/shared/logs.ts";
import { fanoutShardsChanged, parsePartitions, queryPartition, resolver } from "../src/server/partitions.ts";
import { importSnapshotRows, SnapshotStore } from "../src/server/snapshots.ts";
import { BucketStore, matchesMime, signObjectUrl, validateObjectKey, verifySignedToken } from "../src/server/files.ts";
import { buildTestPayload, deliverWebhook, signPayload, WebhookStore } from "../src/server/webhooks.ts";
import { generateOpenApiSpec, generateTypeScriptTypes } from "../src/shared/codegen.ts";
import { formatSchemaTs, parseSchemaTs } from "../src/shared/schema-ts.ts";
import { evaluatePolicy, policySchema, simulationSchema } from "../src/shared/policies.ts";
import { diffSchema, parseSchema } from "../src/shared/schema.ts";
import type { AuthConfig, LogEntry, MutationOp, Provision } from "../src/shared/types.ts";

const fields = [
  { name: "body", fieldType: "string", fullText: true }, { name: "session", fieldType: "number", indexed: true },
  { name: "seen", fieldType: "boolean" }, { name: "file", fieldType: "bytes", lazy: true }, { name: "meta", fieldType: "json" },
  ...["pn_counter", "lww_set", "fractional_order", "yrs"].map(crdtCodec => ({ name: crdtCodec, fieldType: "crdt", crdtCodec })),
];
const schema = parseSchema({ models: { Message: { fields } } });
test("fanout resizing cannot remap dynamic owner records", () => {
  for (const config of [{ strategy: "field", fields: { Message: "session" } }, { strategy: "syncGroup" }] as const) {
    expect(() => fanoutShardsChanged(config, 4, 1)).toThrow("dynamic partition ownership");
    expect(fanoutShardsChanged(config, undefined, 4)).toBe(false);
    expect(fanoutShardsChanged(config, 1)).toBe(false);
  }
  expect(fanoutShardsChanged({ strategy: "hash", shardCount: 8 }, 4, 1)).toBe(true);
});

test("schema round-trips all load modes, fields, search and compound indexes", () => {
  const models = Object.fromEntries(["instant", "placeholder", "partial", "explicit"].map(loadStrategy => [loadStrategy, {
    loadStrategy, fields, indexes: [{ name: "open", fields: ["session", "seen"] }], allowedSyncGroupPrefixes: ["team:"],
  }]));
  const parsed = parseSchema({ models });
  expect(parseSchema(parsed)).toEqual(parsed);
  expect(parsed.models.partial?.fields[3]?.lazy).toBe(true);
  expect(parsed.models.instant?.indexes[0]?.fields).toEqual(["session", "seen"]);
  for (const bad of [
    { fields: [...fields, fields[0]] }, { fields, indexes: [{ name: "bad", fields: ["missing"] }] },
    { fields: [{ name: "count", fieldType: "crdt" }] }, { fields: [{ name: "file", fieldType: "bytes", fullText: true }] },
  ]) expect(() => parseSchema({ models: { Message: bad } })).toThrow();
});

test("additions are safe, removals, codec and type changes are breaking", () => {
  const next = parseSchema({ models: { Message: { fields: [...fields, { name: "title", fieldType: "string" }],
    indexes: [{ name: "recent", fields: ["session", "seen"] }], allowedSyncGroupPrefixes: ["team:"] }, Room: { fields: [] } } });
  const changes = diffSchema(schema, next);
  expect(changes).toHaveLength(4);
  expect(changes.every(c => !c.breaking)).toBe(true);
  expect(diffSchema(next, schema).every(c => c.breaking)).toBe(true);
  expect(diffSchema(next, parseSchema(next))).toEqual([]);
  const changed = structuredClone(schema);
  changed.models.Message!.fields[1]!.fieldType = "string";
  changed.models.Message!.fields[5]!.crdtCodec = "yrs";
  expect(diffSchema(schema, changed).filter(c => c.breaking).map(c => c.path)).toEqual([
    "Message.fields.session.fieldType", "Message.fields.pn_counter.crdtCodec",
  ]);
});

test("policy trace explains every branch, prevents owner reassignment and enforces group access", () => {
  const policies = policySchema.parse({ Message: { rules: { patch: { type: "all", rules: [
    { type: "requireAuth" }, { type: "any", rules: [{ type: "requireRole", role: "admin" }, { type: "ownerFieldEqualsUser", field: "owner" }] },
    { type: "fieldImmutable", field: "id" }, { type: "fieldEquals", field: "state", value: "open" }, { type: "requireSyncGroup", group: "team:x" },
  ] }, command: { type: "denyAll" }, delete: { type: "allowAll" } } } });
  expect(policies.Message?.enforceSyncGroups).toBe(true);
  const input = simulationSchema.parse({ model: "Message", op: "patch", workspaceId: "acme", userId: "u", syncGroups: ["team:x"],
    existingRow: { syncGroups: ["team:x"], fields: { owner: "u", id: 1, state: "open" } } });
  const verdict = evaluatePolicy(policies, input);
  expect(verdict.allowed).toBe(true);
  expect(verdict.trace.filter(t => !t.allowed)).toEqual([{ path: "patch.1.0", predicate: "requireRole", allowed: false }]);
  for (const proposedFields of [{ owner: "someone" }, { id: 2 }, { state: "closed" }]) {
    expect(evaluatePolicy(policies, { ...input, proposedFields }).allowed).toBe(false);
  }
  expect(evaluatePolicy(policies, { ...input, userId: "someone", proposedFields: { owner: "someone" } }).allowed).toBe(false);
  expect(evaluatePolicy(policies, { ...input, proposedSyncGroups: [] }).allowed).toBe(false);
  expect(evaluatePolicy(policies, { ...input, op: "command" }).allowed).toBe(false);
  expect(evaluatePolicy(policies, { ...input, op: "delete", syncGroups: [] }).allowed).toBe(false);
  expect(evaluatePolicy(policies, { ...input, op: "delete" }).allowed).toBe(true);
  expect(evaluatePolicy(policies, { ...input, op: "crdt", userId: null }).allowed).toBe(false);
});

test("partition ownership is deterministic and scalar field types stay distinct", () => {
  const op: MutationOp = { op: "put", model: "Message", id: "m", fields: { session: 0 }, syncGroups: ["team:x"] };
  const config = parsePartitions({ strategy: "field", fields: { Message: "session" } }, schema);
  const byField = resolver(config);
  const clauses = [0, 1].map(value => ({ type: "eq" as const, field: "session", value }));
  expect(queryPartition(config, { model: "Message", filter: clauses[0] })).toBe("session:0");
  expect(queryPartition(config, { model: "Message", filter: { type: "or", clauses } })).toBeUndefined();
  expect(byField.resolveOp(op, [])).toBe("session:0");
  expect(byField.resolveOp({ ...op, fields: { session: "0" } }, [])).not.toBe("session:0");
  expect(() => byField.resolveOp({ ...op, fields: {} }, [])).toThrow();
  expect(() => parsePartitions({ strategy: "field", fields: { Message: "meta" } }, schema)).toThrow();
  expect(resolver({ strategy: "single" }).resolveOp(op, [])).toBe("");
  expect(resolver({ strategy: "syncGroup" }).resolveOp(op, ["team:y"])).toBe("team:x");
  expect(resolver({ strategy: "model", mapping: { Message: "history" } }).resolveOp(op, [])).toBe("history");
  const hash = resolver({ strategy: "hash", shardCount: 4 });
  expect(hash.partitionsForUser([])).toEqual(["p-0", "p-1", "p-2", "p-3"]);
  expect(hash.resolveOp(op, [])).toBe(hash.resolveOp({ ...op, fields: {} }, ["other"]));
  expect(hash.resolveOp(op, [])).not.toBe(hash.resolveOp({ ...op, id: "n" }, []));
});

const auth: AuthConfig = { builtIn: false, signup: false, jwks: null, tokenTtlSeconds: 3600 };
const claims = { sub: "alice", workspaceId: "demo", syncGroups: ["red"], roles: ["editor"], exp: 200 };
test("HS256 grace and expiry boundaries are exclusive", async () => {
  const token = await signSyncbaseToken(claims, "previous");
  const r = { signingSecret: "current", previous: { secret: "previous", until: 100000 }, auth };
  expect(await verifyToken(token, r, 99999)).toEqual(claims);
  expect(await verifyToken(token, r, 100000)).toBeNull();
  expect(await verifyToken(await signSyncbaseToken(claims, "current"), r, 200000)).toBeNull();
});

for (const alg of ["ES256", "RS256"]) test(`${alg} verifies a cached key, issuer, audience, signature and mapped claims`, async () => {
  const algorithm = alg === "ES256" ? { name: "ECDSA", namedCurve: "P-256", hash: "SHA-256" } :
    { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256", modulusLength: 1024, publicExponent: new Uint8Array([1, 0, 1]) };
  const pair = await crypto.subtle.generateKey(algorithm, true, ["sign", "verify"]) as CryptoKeyPair;
  const key = await crypto.subtle.exportKey("jwk", pair.publicKey);
  let loads = 0;
  const load = Object.assign(async () => {
    loads++;
    return Response.json({ keys: [{ ...key, kid: "test", alg }] });
  }, { preconnect: fetch.preconnect });
  const jwks = { issuer: "issuer", audience: "app", url: `https://example.org/${alg}`, claims: {
    userId: "account.id", workspaceId: "org", roles: "permissions", syncGroups: "groups",
  } };
  const runtime = { signingSecret: "local", auth: { ...auth, jwks } };
  const encode = (value: object) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const payload = { account: { id: "alice" }, org: "demo", groups: ["red"], permissions: ["editor"], exp: 200, iss: "issuer", aud: ["other", "app"] };
  const input = `${encode({ kid: "test", alg })}.${encode(payload)}`;
  const sig = Buffer.from(await crypto.subtle.sign(algorithm, pair.privateKey, new TextEncoder().encode(input))).toString("base64url");
  const token = `${input}.${sig}`;
  expect(await verifyToken(token, runtime, 100000, load)).toEqual(claims);
  expect(await verifyToken(token.replace(encode(payload), encode({ ...payload, org: "wrong" })), runtime, 100000, load)).toBeNull();
  for (const change of [{ issuer: "wrong" }, { audience: "wrong" }]) {
    expect(await verifyToken(token, { ...runtime, auth: { ...auth, jwks: { ...jwks, ...change } } }, 100000, load)).toBeNull();
  }
  expect(loads).toBe(1);
});

test("advisors, latency percentiles, weighted cache rates and log pagination", () => {
  const config: Provision = { schema: parseSchema({ models: { Task: { loadStrategy: "partial", fields: [] } } }),
    schemaVersion: 1, partitions: { strategy: "single" }, policies: {} };
  expect(advisors(config).map(a => a.category)).toEqual(["security", "performance"]);
  expect(advisors(config).every(a => a.agentPrompt.includes("Task"))).toBe(true);
  const logs: LogEntry[] = [3, 2, 1].map(timestamp => ({ id: String(timestamp), timestamp, status: 403, category: "policy", level: "warn",
    message: "Write rejected", userId: "alice", workspaceId: "demo", durationMs: timestamp, cacheHits: 1, cacheLookups: timestamp }));
  expect(filterLogs(logs, { before: 3, search: "REJECT", status: 403, userId: "alice", workspaceId: "demo", category: "policy", level: "warn", limit: 1 })).toEqual([logs[1]!]);
  expect(filterLogs(logs, { workspaceId: "other" })).toEqual([]);
  const ov = overview(config, [], logs, { modelCounts: { Task: 12 }, webhooksCount: 2, snapshotsCount: 3 });
  expect(ov).toMatchObject({ latency: { p50: 2, p95: 3, p99: 3 }, edgeCacheHitRate: .5, modelCounts: { Task: 12 }, webhooksCount: 2, snapshotsCount: 3 });
  expect(ov.timeSeries?.reduce((s, p) => s + p.requests, 0)).toBe(3);
  expect(ov.timeSeries?.reduce((s, p) => s + p.errors, 0)).toBe(3);
});

function memoryKv() {
  const map = new Map<string, unknown>();
  return {
    get: <T>(k: string) => map.get(k) as T | undefined,
    set: (k: string, v: unknown) => { map.set(k, v); },
    remove: (k: string) => { map.delete(k); },
    list: <T>(prefix: string) => [...map.entries()].filter(([k]) => k.startsWith(prefix)).map(([, v]) => v as T),
  };
}

test("webhooks validate URLs, match filters, sign HMAC payloads, and record deliveries", async () => {
  const store = new WebhookStore(memoryKv());
  expect(() => store.create({ name: "Bad", url: "http://169.254.169.254/latest/meta-data" })).toThrow();
  expect(() => store.create({ name: "Creds", url: "https://user:pass@example.org/hook" })).toThrow();
  const wh = store.create({ name: "Audit", url: "https://example.org/hook", models: ["Message"], events: ["put"], workspaces: ["acme"] });
  expect(wh.secret.startsWith("whsec_")).toBe(true);
  expect(store.matching("acme", "Message", "put")).toHaveLength(1);
  expect(store.matching("acme", "Message", "delete")).toHaveLength(0);
  expect(store.matching("other", "Message", "put")).toHaveLength(0);

  const payload = buildTestPayload("0".repeat(32), "acme", "Message");
  const expectedSig = await signPayload(wh.secret, payload.timestamp, JSON.stringify(payload));
  let capturedSig = "";
  const mockFetch = Object.assign(async (_input: RequestInfo | URL, init?: RequestInit) => {
    capturedSig = new Headers(init?.headers).get("x-syncbase-signature") ?? "";
    return new Response("accepted", { status: 202 });
  }, { preconnect: fetch.preconnect });
  const delivery = await deliverWebhook(wh, payload, mockFetch);
  expect(delivery.ok).toBe(true);
  expect(delivery.status).toBe(202);
  expect(capturedSig).toBe(expectedSig);
  store.recordDelivery(delivery);
  expect(store.deliveries(wh.id)).toHaveLength(1);
});

test("restoring a snapshot with one bad row ID writes none of its rows", async () => {
  const row = (id: string) => ({ model: "Task", id, fields: { title: "t" }, syncGroups: [] });
  let calls = 0;
  const sync = async () => { calls++; return Response.json({ events: [], rejected: [], headSeq: 0 }); };
  const rows = [...Array.from({ length: 100 }, () => row(crypto.randomUUID())), row("Task-1")];
  await expect(importSnapshotRows(rows, sync, "https://example.org")).rejects.toMatchObject({ status: 400 });
  expect(calls).toBe(0);
});

test("snapshots store filters by workspace and codegen emits TypeScript and OpenAPI 3.1", () => {
  const snaps = new SnapshotStore(memoryKv());
  snaps.save({ id: "s1", workspaceId: "acme", label: "Before", createdAt: 10, schemaVersion: 1, rows: 5, sizeBytes: 120 });
  snaps.save({ id: "s2", workspaceId: "default", label: "Init", createdAt: 20, schemaVersion: 1, rows: 2, sizeBytes: 60 });
  expect(snaps.list("acme").map(s => s.id)).toEqual(["s1"]);
  expect(snaps.count()).toBe(2);
  expect(snaps.remove("s1").id).toBe("s1");
  expect(snaps.count()).toBe(1);

  const ts = generateTypeScriptTypes(schema, "Support", 2);
  expect(ts).toContain("export interface MessageRow");
  expect(ts).toContain("body: string;");
  expect(ts).toContain("file: Uint8Array | null;");
  expect(ts).toContain("export interface DatabaseModels");
  const spec = generateOpenApiSpec(schema, { id: "a".repeat(32), name: "Support", schemaVersion: 2 }, "https://cloud.syncbase.dev");
  expect(spec.openapi).toBe("3.1.0");
  expect(JSON.stringify(spec)).toContain("\"Message\"");
});

test("blob storage buckets validate keys, MIME allowlists, and signed URLs", async () => {
  const buckets = new BucketStore(memoryKv());
  const b = buckets.create({ name: "avatars", public: true, maxFileSizeBytes: 1024 * 1024, allowedMimeTypes: ["image/*"] });
  expect(b.public).toBe(true);
  expect(() => buckets.create({ name: "avatars" })).toThrow();
  expect(validateObjectKey("/users/alice/avatar.png")).toBe("users/alice/avatar.png");
  expect(() => validateObjectKey("../secret.txt")).toThrow();
  expect(matchesMime("image/png; charset=utf-8", ["image/*"])).toBe(true);
  expect(matchesMime("application/pdf", ["image/*"])).toBe(false);

  const signed = await signObjectUrl("https://cloud.syncbase.dev", "a".repeat(32), "acme", "avatars", "u1/pic.png", "s3cr3t", 300);
  const token = signed.url.split("/v1/storage/signed/")[1]!;
  const verified = await verifySignedToken(token, async () => ["s3cr3t"]);
  expect(verified).toEqual({ projectId: "a".repeat(32), workspaceId: "acme", bucketName: "avatars", key: "u1/pic.png" });
  await expect(verifySignedToken(token, async () => ["wrong"])).rejects.toThrow();
});

test("TypeScript @model class formatter and parser round-trip all field types, CRDTs, indexes, and real models.ts", () => {
  const rich = parseSchema({
    models: {
      Session: {
        loadStrategy: "partial",
        fields: [
          ...fields,
          { name: "votes", fieldType: "crdt", indexed: false, lazy: true, crdtCodec: "pn_counter" },
          { name: "tags", fieldType: "crdt", indexed: false, lazy: false, crdtCodec: "lww_set" },
          { name: "rank", fieldType: "crdt", indexed: false, lazy: false, crdtCodec: "fractional_order" },
        ],
        indexes: [{ name: "open", fields: ["session", "seen"] }],
        allowedSyncGroupPrefixes: ["team:", "session:"],
      },
    },
  });
  const ts = formatSchemaTs(rich, 3);
  expect(ts).toContain('import * as Y from "yjs";');
  expect(ts).toContain('from "@syncbase/client";');
  expect(ts).toContain("export class Session extends Model {");
  expect(ts).toContain('@field({ fullText: true }) accessor body = "";');
  expect(ts).toContain("@field({ indexed: true }) accessor session = 0;");
  expect(ts).toContain("@field({ lazy: true }) accessor file: Uint8Array = new Uint8Array();");
  expect(ts).toContain("@crdtField(yjsCodec) accessor yrs!: CrdtFieldController<Y.Doc>;");
  expect(ts).toContain("@crdtField(PnCounterCrdtCodec, { lazy: true }) accessor votes!: CrdtFieldController<PnCounterDoc>;");
  expect(parseSchemaTs(ts)).toEqual(rich);

  // Parses real Syncbase models.ts files with type aliases, @belongsTo/@hasMany, syncGroups, and nullable annotations
  const fromApp = parseSchemaTs(`
    import * as Y from "yjs";
    import { Model, model, field, crdtField, belongsTo, hasMany, createYjsCodec, defineCommand } from "@syncbase/client";
    const yjsCodec = createYjsCodec(Y);
    export type LinearStatus = "todo" | "in_progress" | "done";
    export type LinearPriority = 0 | 1 | 2 | 3;

    @model({ name: "Team" })
    export class Team extends Model {
      @field() accessor name = "";
      @hasMany(() => Issue, { foreignKey: "teamId" }) accessor issues!: unknown;
    }

    @model({
      name: "Issue",
      loadStrategy: "partial",
      syncGroups: (i: Issue) => (i.teamId ? [\`team:\${i.teamId}\`] : []),
      indexes: [{ name: "team_status", fields: ["teamId", "status"] }],
      allowedSyncGroupPrefixes: ["team:"],
    })
    export class Issue extends Model {
      @field({ indexed: true }) accessor teamId = "";
      @field({ fullText: true }) accessor title = "";
      @field<LinearStatus>({ indexed: true, default: () => "todo" }) accessor status: LinearStatus = "todo";
      @field<LinearPriority>({ default: () => 0 }) accessor priority: LinearPriority = 0;
      @field() accessor assigneeId: string | null = null;
      @field<string[]>({ default: () => [] }) accessor labels: string[] = [];
      @field({ default: () => Date.now() }) accessor createdAt = Date.now();
      @field() accessor active = false;
      @belongsTo(() => Team, { foreignKey: "teamId", load: "eager" }) accessor team!: Team | undefined;
      @crdtField(yjsCodec) accessor description!: unknown;
    }

    export const moveIssue = defineCommand("move", () => []);
  `);
  expect(Object.keys(fromApp.models)).toEqual(["Team", "Issue"]);
  expect(fromApp.models.Issue?.fields.map((x) => [x.name, x.fieldType, !!x.indexed, !!x.fullText, x.crdtCodec])).toEqual([
    ["teamId", "string", true, false, undefined],
    ["title", "string", false, true, undefined],
    ["status", "string", true, false, undefined],
    ["priority", "number", false, false, undefined],
    ["assigneeId", "string", false, false, undefined],
    ["labels", "json", false, false, undefined],
    ["createdAt", "number", false, false, undefined],
    ["active", "boolean", false, false, undefined],
    ["description", "crdt", false, false, "yrs"],
  ]);

  // Also keeps backwards-compatible support for pasted defineSchema(...) blocks
  const aliased = parseSchemaTs(`
    // App schema
    import { defineSchema, m, f } from "@syncbase/schema";
    export const schema = defineSchema({
      version: 2,
      models: {
        Task: m.model({
          loadStrategy: "instant",
          fields: {
            title: f.string().indexed().fullText(),
            points: f.int().optional(),
            done: f.bool().default(false),
            ownerId: f.ref("User"),
            priority: f.enum(["low", "high"]),
          },
          crdt: { doc: f.crdt("yjs", { lazy: true }) },
        }),
      },
    }) as const;
  `);
  expect(aliased.models.Task?.fields.map((x) => [x.name, x.fieldType, !!x.indexed, !!x.fullText, !!x.lazy, x.crdtCodec])).toEqual([
    ["title", "string", true, true, false, undefined],
    ["points", "number", false, false, false, undefined],
    ["done", "boolean", false, false, false, undefined],
    ["ownerId", "string", true, false, false, undefined],
    ["priority", "string", false, false, false, undefined],
    ["doc", "crdt", false, false, true, "yrs"],
  ]);

  expect(() => parseSchemaTs("export class Missing extends Model {}")).toThrow(/missing a @model/);
  expect(() => parseSchemaTs("@model({ name: \"Bad\" })\nexport class Bad extends Model { @field({ bogus: true }) accessor x = \"\"; }")).toThrow(/Line 2/);
});
