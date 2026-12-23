import { afterAll, beforeAll, expect, test } from "bun:test";
import { encodeWire, modelSubscriptionHash, type RowState, type ServerBatch } from "@syncbase/client";
import { Response as GatewayResponse } from "miniflare";
import { CONTROL_SCHEMA, controlRow, controlRowId, controlRowsToState } from "../src/shared/control-schema.ts";
import type { CreatedProject } from "../src/shared/types.ts";
import { gateway } from "./gateway.ts";

let server: Awaited<ReturnType<typeof gateway>>;
let origin: string, project: string, sync: string, created: CreatedProject;
let owner: Record<string, string>;
const bearer = (token: string) => ({ authorization: `Bearer ${token}` });
function request(path: string, body?: unknown, headers = owner, method = body ? "POST" : "GET") {
  return fetch(origin + path, { method, headers: { ...headers, "content-type": "application/json" }, body: JSON.stringify(body) });
}
async function call(path: string, body?: unknown, headers = owner, method?: string) {
  const res = await request(path, body, headers, method);
  expect(res.status, path).toBe(200);
  return await res.json() as any;
}
async function register(email: string) {
  const res = await request("/api/auth/register", { email, password: crypto.randomUUID() }, {});
  return { cookie: res.headers.get("set-cookie")!.split(";")[0]! };
}
function open(headers = owner, path = sync) {
  return new Promise<WebSocket>((resolve, reject) => {
    const Socket = WebSocket as unknown as new (url: string, options: { headers: Record<string, string> }) => WebSocket;
    const socket = new Socket(origin.replace("http", "ws") + path + "/ws", { headers: { ...headers, origin } });
    socket.onopen = () => resolve(socket);
    socket.onerror = () => reject(Error("Upgrade failed"));
  });
}
const onClose = (ws: WebSocket) => new Promise<number>(resolve => { ws.onclose = e => resolve(e.code); });
async function subscribe(headers = owner) {
  const ws = await open(headers);
  const ack = new Promise<unknown>(resolve => { ws.onmessage = e => resolve(JSON.parse(e.data)); });
  ws.send(JSON.stringify({ type: "subscribe", subscriptions: Object.keys(CONTROL_SCHEMA.models).map(modelSubscriptionHash), ackId: 5 }));
  expect(await ack).toMatchObject({ type: "subscribed", ackId: 5 });
  return ws;
}
beforeAll(async () => {
  server = await gateway(() => new GatewayResponse("private delivery response"));
  origin = (await server.ready).origin;
  owner = await register("control@example.org");
  created = await call("/api/projects", { name: "Control" });
  project = `/api/projects/${created.project.id}`;
  sync = `${project}/control/sync`;
}, 20_000);
afterAll(async () => { await server.dispose(); });

test("first read seeds a private replica and repeated reads never project themselves", async () => {
  const first = await call(`${sync}/bootstrap`);
  expect(first.rows).toHaveLength(4);
  expect(first.headSeq).toBe(4);
  expect((await call(`${sync}/bootstrap`)).headSeq).toBe(first.headSeq);
  expect((await call(`${sync}/delta?lastSeq=${first.headSeq}`)).events).toEqual([]);
  expect((await call(`${sync}/query`, { model: "ControlProject" })).hits[0].fields.name).toBe("Control");
  const aggregate = { measures: [{ name: "keys", kind: "countAll" }] };
  expect((await call(`${sync}/aggregate`, { model: "ControlApiKey", aggregate })).groups[0].columns.keys).toBe(2);
  expect((await call(`${sync}/explain`, { model: "ControlWorkspace", analyze: true })).counts.rowsReturned).toBe(1);
  expect((await call(`${sync}/migration-status`)).schemaVersion).toBe(1);
  expect((await request(`${sync}/partial`)).status).toBe(404);
  expect((await request(`${project}/workspaces`, { id: "__control" })).status).toBe(400);
  expect((await request(`${project}/workspaces/__control/sync/bootstrap`)).status).toBe(400);
  expect(JSON.stringify(await call(`${project}/workspaces`))).not.toContain("__control");
});

test("owner or scoped project reader only; HTTP and both socket encodings are read-only", async () => {
  const other = await register("stranger@example.org");
  const unrelated = await call("/api/projects", { name: "Unrelated" }, other);
  const pat = await call("/api/auth/pats", { name: "Reader", scopes: ["projects:read"] });
  const key = await call(`${project}/keys`, { name: "Reader", scopes: ["projects:read"] });
  const data = await call(`${project}/keys`, { name: "Data", scopes: ["data:read", "data:write"] });
  for (const path of ["bootstrap", "ws"]) {
    expect((await request(`${sync}/${path}`, undefined, {})).status).toBe(401);
    expect((await request(`${sync}/${path}`, undefined, other)).status).toBe(403);
    expect((await request(`${sync}/${path}`, undefined, bearer(unrelated.secretKey))).status).toBe(401);
    expect((await request(`${sync}/${path}`, undefined, bearer(data.token))).status).toBe(403);
    expect((await request(`${sync}/${path}`, undefined, bearer(created.publishableKey))).status).toBe(401);
  }
  const frame = { type: "mutate", mutations: [{ clientEventId: "bad", localSeq: 1, op: { op: "delete", model: "ControlProject", id: created.project.id } }] };
  expect((await request(`${sync}/mutate`, frame, bearer(created.secretKey))).status).toBe(403);
  for (const token of [pat.token, key.token]) {
    await call(`${sync}/bootstrap`, undefined, bearer(token));
    const ws = await open(bearer(token));
    const closed = onClose(ws);
    ws.send(token === pat.token ? JSON.stringify(frame) : encodeWire(frame));
    expect(await closed).toBe(4403);
  }
  const patClosed = onClose(await subscribe(bearer(pat.token)));
  const keyClosed = onClose(await subscribe(bearer(key.token)));
  await call(`/api/auth/pats/${pat.pat.id}`, undefined, owner, "DELETE");
  expect(await patClosed).toBe(4401);
  await call(`${project}/keys/${key.key.id}/rotate`, {});
  expect(await keyClosed).toBe(4401);
  expect((await call(`${sync}/query`, { model: "ControlProject" })).hits).toHaveLength(1);
});

test("external writes stream minimal changes and a complete credential-free bootstrap", async () => {
  const ws = await subscribe();
  const agent = bearer(created.secretKey);
  const received: ServerBatch[] = [];
  const privateRecord = crypto.randomUUID();
  const next = (model: string, op = "put") => new Promise<ServerBatch>(resolve => {
    ws.onmessage = e => {
      const frame = JSON.parse(e.data);
      if (frame.type !== "delta") return;
      const batch: ServerBatch = frame.batch;
      received.push(batch);
      if (batch.events.some(e => e.op.model === model && e.op.op === op)) resolve(batch);
    };
  });
  try {
    const workspace = next("ControlWorkspace");
    await call(`${project}/workspaces`, { id: "acme" }, agent);
    expect((await workspace).events.map(e => e.op.model).sort()).toEqual(["ControlApiKey", "ControlLog", "ControlProject", "ControlWorkspace"]);
    const webhook = next("ControlWebhook");
    const { webhook: hook } = await call(`${project}/webhooks`, { name: "Notes", url: "https://example.org/notes?token=private-query", headers: { Authorization: "private-header" } }, agent);
    await webhook;
    const schema = next("ControlSchemaVersion");
    await call(`${project}/schema`, { models: { Note: { fields: [] } } }, agent);
    await schema;
    const bucket = next("ControlBucket");
    await call(`${project}/storage/buckets`, { name: "images" }, agent);
    await bucket;
    const delivery = next("ControlWebhookDelivery");
    await call(`${project}/webhooks/${hook.id}/test`, {}, agent);
    await delivery;
    const writer = await open(owner, `${project}/workspaces/acme/sync`);
    try {
      const delivered = next("ControlWebhookDelivery");
      const op = { op: "put", model: "Note", id: privateRecord, fields: {}, syncGroups: [] };
      writer.send(JSON.stringify({ type: "mutate", mutations: [{ op, localSeq: 1, clientEventId: crypto.randomUUID() }] }));
      expect((await delivered).events.some(e => e.op.model === "ControlWebhookDelivery" && e.op.op === "put" && e.op.fields.event === "put")).toBe(true);
    } finally { writer.close(); }
    await call(`${project}/policies`, { Note: { rules: { delete: { type: "denyAll" } } } }, agent, "PUT");
    const saved = next("ControlSnapshot");
    const { snapshot } = await call(`${project}/workspaces/acme/snapshots`, { label: "Initial" }, agent);
    await saved;
    await call(`${project}/auth/config`, { builtIn: true, signup: true }, agent, "PUT");
    const password = crypto.randomUUID();
    const login = await call("/v1/auth/signup", { email: "user@example.org", password }, { "x-syncbase-key": created.publishableKey });
    const rotated = await call(`${project}/auth/signing-secret/rotate`, {});
    const bootstrap: { rows: { key: { model: string; id: string }; row: RowState }[] } = await call(`${sync}/bootstrap`);
    const rows = bootstrap.rows.map(({ key, row }) => controlRow(key.model, row));
    expect([...new Set<string>(rows.map(r => r.model))].sort()).toEqual(Object.keys(CONTROL_SCHEMA.models).sort());
    const state = controlRowsToState(rows)!;
    expect(state.users[0]?.email).toBe("user@example.org");
    expect(state.project.schemaVersion).toBe(1);
    expect(state.snapshots[0]?.label).toBe("Initial");
    expect(state.deliveries[0]?.ok).toBe(true);
    const wire = JSON.stringify([bootstrap, received, await call(`${sync}/delta?lastSeq=0`)]);
    for (const secret of [created.secretKey, created.signingSecret, created.publishableKey, rotated.signingSecret, hook.secret,
      "private-header", "private-query", privateRecord, "private delivery response", login.token, login.refreshToken, password,
      owner.cookie!.split("=")[1]!, "passwordHash", "signingSecret", "digest"]) expect(wire.includes(secret)).toBe(false);
    const removed = next("ControlBucket", "delete");
    await call(`${project}/storage/buckets/images`, undefined, agent, "DELETE");
    await removed;
    expect((await call(`${sync}/query`, { model: "ControlBucket" })).hits).toHaveLength(0);
    const path = `${project}/workspaces/acme/snapshots/${snapshot.id}`;
    const restored = next("ControlWorkspace");
    await call(`${path}/restore`, { targetWorkspaceId: "restored" }, agent);
    expect((await restored).events.some(e => e.op.id === controlRowId({ model: "ControlWorkspace", id: "restored" }))).toBe(true);
    const deleted = next("ControlSnapshot", "delete");
    await call(path, undefined, agent, "DELETE");
    await deleted;
    const cloned = next("ControlWorkspace");
    await call(`${project}/workspaces/acme/clone`, { targetId: "clone" }, agent);
    expect((await cloned).events.some(e => e.op.id === controlRowId({ model: "ControlWorkspace", id: "clone" }))).toBe(true);
  } finally { ws.close(); }
});

test("concurrent edits converge, paused projects still sync and deletion shuts down readers", async () => {
  const ws = await subscribe();
  const closed = onClose(ws);
  await Promise.all(["east", "west", "north"].map(id => call(`${project}/workspaces`, { id })));
  await call(project, { paused: true }, owner, "PATCH");
  const { workspaces } = await call(`${project}/workspaces`);
  const result = await call(`${sync}/query`, { model: "ControlWorkspace" });
  const replicated = result.hits.map((h: { fields: { key: string } }) => h.fields.key).sort();
  expect(replicated).toEqual(workspaces.map((w: { id: string }) => w.id).sort());
  expect(replicated).toEqual(expect.arrayContaining(["east", "west", "north"]));
  expect((await call(`${sync}/query`, { model: "ControlProject" })).hits[0].fields.paused).toBe(true);
  await call(project, undefined, owner, "DELETE");
  expect(await closed).toBe(4401);
  expect((await request(`${sync}/bootstrap`)).status).toBe(404);
});

test("public registration is rejected when ALLOW_REGISTRATION is false", async () => {
  const closedMf = await gateway(undefined, { ALLOW_REGISTRATION: "false" });
  try {
    const base = (await closedMf.ready).toString().replace(/\/$/, "");
    const cfgRes = await fetch(`${base}/api/auth/config`);
    expect(cfgRes.status).toBe(200);
    expect(await cfgRes.json()).toEqual({ registrationEnabled: false });

    const regRes = await fetch(`${base}/api/auth/register`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ email: "blocked@syncbase.dev", password: "password123" }),
    });
    expect(regRes.status).toBe(403);
    expect(regRes.headers.get("set-cookie")).toBeNull();
    expect(await regRes.json()).toEqual({ error: "Registration is currently closed" });
  } finally {
    await closedMf.dispose();
  }
});
