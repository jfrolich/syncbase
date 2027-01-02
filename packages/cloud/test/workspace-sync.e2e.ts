import { randomBytes } from "node:crypto";
import { afterAll, beforeAll, expect, test } from "bun:test";
import { type QueryResult, type ServerBatch, subscriptionHash } from "@syncbase/client";
import { Response as GatewayResponse } from "miniflare";
import type { WebhookPayload } from "../src/server/webhooks.ts";
import { rid } from "../../client/test/rid.ts";
import { gateway } from "./gateway.ts";

let server: Awaited<ReturnType<typeof gateway>>;
let origin: string, project: string, workspace: string, admin: string, member: string, userId: string;
let owner: Record<string, string>;
const spec = { model: "Note", includeTotal: true };
const put = (id: string, ...syncGroups: string[]) => ({ op: "put", model: "Note", id: rid(id), fields: { title: id }, syncGroups });
const patch = { op: "patch", model: "Note", id: rid("blue"), fields: { title: "changed" } };
const mutations = (...ops: object[]) => ({ mutations: ops.map((op, i) => ({ op, localSeq: i + 1, clientEventId: crypto.randomUUID() })) });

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
const ids = (q: QueryResult) => q.hits.map(h => h.id).sort();
const membership = { workspaceId: "default", roles: ["author"], syncGroups: ["blue"] };
const delivery = Promise.withResolvers<WebhookPayload>();
const socketDelivery = Promise.withResolvers<WebhookPayload>();

beforeAll(async () => {
  server = await gateway(async req => {
    const payload = await req.json() as WebhookPayload;
    if (payload.record.id === rid("red")) socketDelivery.resolve(payload);
    if (payload.record.id === rid("webhook")) delivery.resolve(payload);
    return new GatewayResponse(null, { status: 204 });
  });
  origin = (await server.ready).origin;
  owner = await register("owner@example.org");
  project = `/api/projects/${(await call("/api/projects", { name: "Test" })).project.id}`;
  workspace = `${project}/workspaces/default`;
  admin = `${workspace}/sync`;
  await call(`${project}/schema`, { models: { Note: { fields: [{ name: "title", fieldType: "string" }] } } });
  await call(`${project}/policies`, { Note: { rules: { put: { type: "requireRole", role: "author" }, patch: { type: "denyAll" } } } }, owner, "PUT");
  userId = (await call(`${project}/auth/users`, { email: "author@example.org", password: crypto.randomUUID(), memberships: [membership] })).user.id;
  member = `${workspace}/as/${userId}/sync`;
  const batch = await call(`${admin}/mutate`, mutations(put("public"), put("red", "red"), put("blue", "blue"), patch));
  expect(batch.events).toHaveLength(4);
}, 20_000);
afterAll(async () => { await server.dispose(); });

test("dashboard sync requires the project owner or a matching key and both scopes for writes and sockets", async () => {
  const other = await register("other@example.org");
  const pat = await call("/api/auth/pats", { name: "read", scopes: ["data:read"] });
  const key = await call(`${project}/keys`, { name: "write", scopes: ["data:write"] });
  const read = { authorization: `Bearer ${pat.token}` };
  const write = { authorization: `Bearer ${key.token}` };
  for (const base of [admin, member]) {
    expect((await request(`${base}/bootstrap`, undefined, {})).status).toBe(401);
    expect((await request(`${base}/bootstrap`, undefined, other)).status).toBe(403);
    expect((await request(`${base}/query`, spec, read)).status).toBe(200);
    expect((await request(`${base}/ws`, undefined, read)).status).toBe(403);
    expect((await request(`${base}/mutate`, mutations(patch), read)).status).toBe(403);
    expect((await request(`${base}/mutate`, mutations(patch), write)).status).toBe(403);
    expect((await request(`${base}/ws`, undefined, { ...owner, origin: "https://other.example.org" })).status).toBe(403);
    expect((await request(`${base}/import`)).status).toBe(404);
  }
});

test("preview uses saved groups and roles, including for writes, while admin sees all groups", async () => {
  expect(ids(await call(`${admin}/query`, spec))).toEqual(["blue", "public", "red"].map(rid));
  expect(ids(await call(`${member}/query`, { spec, asUserId: "", trusted: true }))).toEqual(["blue", "public"].map(rid));
  expect((await call(`${member}/bootstrap?syncGroups=red`)).rows.map((r: { key: { id: string } }) => r.key.id)).toEqual([rid("public")]);
  expect((await call(`${member}/delta?lastSeq=0`)).events).toHaveLength(3);
  // The mirror answers without `through`, the sequencer with it. Both must filter by slice and stop at the cut.
  for (const through of ["", `&through=${JSON.stringify({ headSeq: 2 })}`]) {
    expect(await call(`${member}/delta?lastSeq=0&subscriptions=1${through}`)).toMatchObject({ events: [], headSeq: through ? 2 : 4 });
  }
  const result: ServerBatch = await call(`${member}/mutate`, mutations(patch, put("wrong", "red"), put("mine", "blue")));
  expect(result.events.map(e => e.op.id)).toEqual([rid("mine")]);
  expect(result.rejected.map(r => r.reason)).toEqual(["Forbidden: patch policy", "forbidden: user lacks sync group access to target sync groups"]);
});

test("same-origin sockets see new groups only as admin and reject preview writes through the live policy", async () => {
  const sockets: WebSocket[] = [];
  function open(path: string) {
    return new Promise<WebSocket>((resolve, reject) => {
      // Bun supports request headers on the browser WebSocket constructor.
      const Socket = WebSocket as unknown as new (url: string, options: { headers: Record<string, string> }) => WebSocket;
      const socket = new Socket(origin.replace("http", "ws") + path + "/ws", { headers: { ...owner, origin } });
      sockets.push(socket);
      socket.onopen = () => resolve(socket);
      socket.onerror = () => reject(Error("Upgrade failed"));
    });
  }
  const next = (ws: WebSocket) => new Promise<ServerBatch>(resolve => {
    ws.onmessage = e => resolve(JSON.parse(e.data).batch);
  });
  try {
    const [a, b] = await Promise.all([open(admin), open(member)]);
    await call(`${project}/webhooks`, { name: "Notes", url: "https://example.org/notes", events: ["put"] });
    const committed = next(a), denied = next(b);
    a.send(JSON.stringify({ type: "mutate", ...mutations(put("red", "new-group")) }));
    expect((await committed).events[0]?.op.id).toBe(rid("red"));
    expect(await socketDelivery.promise).toMatchObject({ type: "put", model: "Note", workspaceId: "default" });
    b.send(JSON.stringify({ type: "mutate", ...mutations(patch) }));
    expect((await denied).rejected[0]?.reason).toBe("Forbidden: patch policy");
    const evicted = new Promise<unknown>(resolve => { b.onmessage = e => resolve(JSON.parse(e.data)); });
    const move = { ...patch, id: rid("public"), syncGroups: ["red"] };
    a.send(JSON.stringify({ type: "mutate", ...mutations(move) }));
    expect(await evicted).toMatchObject({ type: "delta", batch: { events: [], evictedKeys: [{ model: "Note", id: rid("public") }] } });
    expect((await call(`${member}/delta?lastSeq=4`)).evictedKeys).toEqual([{ model: "Note", id: rid("public"), seq: expect.any(Number) }]);
    const restored = next(b);
    a.send(JSON.stringify({ type: "mutate", ...mutations({ ...move, syncGroups: [] }) }));
    expect((await restored).events[0]?.op.id).toBe(rid("public"));
    await call(`${member}/mutate`, mutations(put("webhook", "blue")));
    expect(await delivery.promise).toMatchObject({ type: "put", model: "Note", record: { syncGroups: ["blue"] } });
  } finally { for (const socket of sockets) socket.close(); }
});

test("the socket and the bootstrap give an admin the same groups: every one, those it names, or none", async () => {
  const Socket = WebSocket as unknown as new (url: string, options: { headers: Record<string, string> }) => WebSocket;
  for (const [asked, given, rows] of [
    [undefined, undefined, ["blue", "public", "red"]], [["blue", "unused"], ["blue", "unused"], ["blue", "public"]], [[], [], ["public"]],
  ] as const) {
    const socket = new Socket(origin.replace("http", "ws") + admin + "/ws", { headers: { ...owner, origin } });
    const next = () => new Promise<any>(resolve => { socket.onmessage = e => resolve(JSON.parse(e.data)); });
    try {
      await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject; });
      const answer = next();
      socket.send(JSON.stringify({ type: "hello", syncGroups: asked, subscriptions: [] }));
      socket.send(JSON.stringify({ type: "subscribe", ackId: 1, subscriptions: [] }));
      const { syncGroups } = await answer;
      const boot = await call(`${admin}/bootstrap${asked ? `?syncGroups=${asked.join(",")}` : ""}`);
      const shown = boot.rows.map((r: { key: { id: string } }) => r.key.id);
      expect(["blue", "public", "red"].filter(id => shown.includes(rid(id)))).toEqual([...rows]);
      expect([...boot.syncGroups].sort()).toEqual([...syncGroups].sort());
      if (given) expect(syncGroups).toEqual([...given]);
      const live = next(), id = `live-${asked?.length}`;
      await call(`${admin}/mutate`, mutations(asked?.length === 0 ? put(id) : put(id, asked?.[1] ?? "never-used")));
      expect((await live).batch.events[0].op.id).toBe(rid(id));
    } finally { socket.close(); }
  }
});

test("every answer names all groups of an admin, whichever partition a query reads", async () => {
  for (const strategy of [{ strategy: "model", mapping: { Note: "notes", Todo: "todos" } }, { strategy: "field", fields: { Note: "title", Todo: "title" } }]) {
    const split = `/api/projects/${(await call("/api/projects", { name: strategy.strategy })).project.id}`;
    const fields = [{ name: "title", fieldType: "string", indexed: true }];
    await call(`${split}/schema`, { models: { Note: { fields }, Todo: { fields } } });
    await call(`${split}/partitions`, strategy, owner, "PUT");
    const sync = `${split}/workspaces/default/sync`;
    const row = (model: string, title: string, group: string) => ({ op: "put", model, id: rid(title), fields: { title }, syncGroups: [group],
      ...(strategy.mapping && { partition: strategy.mapping[model as "Note"] }) });
    expect((await call(`${sync}/mutate`, mutations(row("Note", "n", "red"), row("Todo", "t", "blue")))).rejected).toEqual([]);
    const filter = { type: "eq", field: "title", value: "n" };
    const read = { spec: { model: "Note", filter } };
    for (const answer of [await call(`${sync}/bootstrap`), await call(`${sync}/query`, read), await call(`${sync}/delta?lastSeq=0`)]) {
      expect(answer.syncGroups.toSorted()).toEqual(["blue", "red"]);
    }
    expect((await call(`${sync}/query`, { ...read, syncGroups: ["blue"] }))).toMatchObject({ syncGroups: ["blue"], hits: [] });
  }
}, 20_000);

test("a socket's write outside its subscriptions is acknowledged, and a large set of them fits a catch-up", async () => {
  const Socket = WebSocket as unknown as new (url: string, options: { headers: Record<string, string> }) => WebSocket;
  const socket = new Socket(origin.replace("http", "ws") + admin + "/ws", { headers: { ...owner, origin } });
  await new Promise(resolve => { socket.onopen = resolve; });
  const batches: ServerBatch[] = [];
  const answered = Promise.withResolvers<void>();
  socket.onmessage = e => {
    const message = JSON.parse(e.data);
    if (message.type !== "delta") return;
    batches.push(message.batch);
    // The event and the acknowledgement come in either order.
    if (batches.some(b => b.ackedClientEventIds) && batches.some(b => b.events.length)) answered.resolve();
  };
  const subscriptions = [subscriptionHash("Note", "id", rid("followed")), ...Array.from({ length: 5_000 }, (_, i) => 4_000_000_000 + i)];
  socket.send(JSON.stringify({ type: "subscribe", subscriptions, ackId: 1 }));
  const body = mutations(put("followed"), put("unfollowed"));
  socket.send(JSON.stringify({ type: "mutate", ...body }));
  await answered.promise;
  socket.close();
  expect(batches.flatMap(b => b.events.map(e => e.clientEventId))).toEqual([body.mutations[0]!.clientEventId]);
  expect(batches.flatMap(b => b.ackedClientEventIds ?? [])).toEqual([body.mutations[1]!.clientEventId]);
  const { events } = await call(`${admin}/delta?lastSeq=0`, { subscriptions });
  expect(events.map((e: { op: { id: string } }) => e.op.id)).toEqual([rid("followed")]);
});

test("a write holds up to 1 MB", async () => {
  const large = (id: string, size: number) => ({ ...put(id), fields: { title: "x".repeat(size) } });
  const batch: ServerBatch = await call(`${admin}/mutate`, mutations(large("large", 1_000_000), large("too-large", 1_100_000)));
  expect(batch.events.map(e => e.op.id)).toEqual([rid("large")]);
  expect(batch.rejected.map(r => r.reason)).toEqual([expect.stringContaining("mutation payload too large")]);
  const { hits } = await call(`${admin}/query`, { model: "Note", filter: { type: "eq", field: "_id", value: rid("large") } });
  expect(JSON.stringify(hits).length).toBeGreaterThan(1_000_000);
  const many = await request(`${admin}/mutate`, mutations(...Array.from({ length: 9 }, (_, i) => large(`many-${i}`, 1_000_000))));
  expect([many.status, await many.json()]).toEqual([413, { error: "One request holds at most 8 MB of writes: send them in several" }]);
  await call(`${admin}/mutate`, mutations({ op: "delete", model: "Note", id: rid("large") }));
});

test("a device that missed more than a Durable Object may answer at once catches up in pages", async () => {
  await call(`${project}/workspaces`, { id: "behind" });
  const base = `${project}/workspaces/behind/sync`, all: string[] = [];
  for (let i = 0; i < 10; i++) {
    const ops = Array.from({ length: 4 }, (_, j) => ({ ...put(`behind-${i}-${j}`), fields: { title: randomBytes(750_000).toString("base64") } }));
    await call(`${base}/mutate`, mutations(...ops));
    all.push(...ops.map(op => op.id));
  }
  const got: string[] = [];
  // From the start, a new bootstrap would be cheaper.
  let lastSeq = 4, pages = 0;
  for (let more = true; more; pages++) {
    const page = await call(`${base}/delta?lastSeq=${lastSeq}&through=${JSON.stringify({ headSeq: 40 })}`);
    expect(page).toMatchObject({ rebootstrapRequired: false });
    got.push(...page.events.map((e: any) => e.op.id));
    ({ headSeq: lastSeq, hasMore: more } = page);
  }
  expect(got).toEqual(all.slice(4));
  expect(pages).toBeGreaterThan(3);
}, 20_000);

test("disabled users and non-members cannot even read public rows, join sync, or mutate", async () => {
  const { user } = await call(`${project}/auth/users`, { email: "guest@example.org", password: crypto.randomUUID(), memberships: [membership] });
  const guest = `${workspace}/as/${user.id}/sync`;
  for (const changes of [{ disabled: true }, { disabled: false, memberships: [] }]) {
    await call(`${project}/auth/users/${user.id}`, changes, owner, "PATCH");
    expect((await call(`${guest}/bootstrap`)).rows).toEqual([]);
    expect((await call(`${guest}/query`, { spec })).hits).toEqual([]);
    expect((await call(`${guest}/delta`)).events).toEqual([]);
    expect((await request(`${guest}/ws`)).status).toBe(403);
    const result = await call(`${guest}/mutate`, mutations(put("denied")));
    expect(result.events).toEqual([]);
    expect(result.rejected[0].reason).toContain("no active workspace membership");
  }
});

test("a row in several groups stays in the partition it was created in, whatever order an edit lists them", async () => {
  const split = `/api/projects/${(await call("/api/projects", { name: "Split" })).project.id}`;
  await call(`${split}/schema`, { models: { Note: { fields: [{ name: "title", fieldType: "string" }] } } });
  await call(`${split}/partitions`, { strategy: "syncGroup" }, owner, "PUT");
  const sync = `${split}/workspaces/default/sync`;
  const commit = async (...ops: object[]) => {
    const { events, rejected }: ServerBatch = await call(`${sync}/mutate`, mutations(...ops));
    return [...events.map(e => e.partitionId), ...rejected.map(r => r.reason)];
  };
  const edit = (title: string, more: object = {}) => ({ op: "patch", model: "Note", id: rid("x"), fields: { title }, ...more });
  expect(await commit(put("x", "blue", "azure"), put("x", "azure", "blue"), edit("created"))).toEqual(["blue", "blue", "blue"]);
  const [{ row }] = (await call(`${sync}/bootstrap`)).rows;
  expect(row.syncGroups).toEqual(["azure", "blue"]);
  expect(await commit(edit("saved", { syncGroups: row.syncGroups }))).toEqual(["blue"]);
  expect(await commit(put("x", ...row.syncGroups))).toEqual(["blue"]);
  expect(await commit(edit("shared", { syncGroups: ["azure", "blue", "red"] }))).toEqual(["blue"]);
  expect(await commit(edit("no", { syncGroups: ["azure"] }))).toEqual(["immutable_partition_key"]);
  // A client may name the partition, as other split workspaces require.
  expect(await commit(edit("named", { partition: "blue" }))).toEqual(["blue"]);
  expect(await commit(edit("no", { partition: "azure" }))).toEqual(["cross-partition write"]);
  expect(await commit(edit("no", { id: rid("missing"), partition: "blue" }))).toEqual(["Row not found"]);
  // A refused put earlier in the request does not say where the row is.
  const kept = put("x", ...row.syncGroups);
  expect(await commit(put("x", "azure"), kept, edit("kept"))).toEqual(["blue", "blue", "immutable_partition_key"]);
  expect(await commit({ ...put("x", "azure"), partition: "blue" }, kept, edit("kept"))).toEqual(["blue", "blue", "cross-partition write"]);
  expect(await commit({ ...put("y", "azure"), partition: "blue" }, edit("no", { id: rid("y") }), put("y", "blue"), edit("ok", { id: rid("y") })))
    .toEqual(["blue", "blue", "cross-partition write", "Row not found"]);
  expect(await commit({ op: "delete", model: "Note", id: rid("y") })).toEqual(["blue"]);
  expect(await commit({ op: "delete", model: "Note", id: rid("x") }, put("x", ...row.syncGroups), edit("named"))).toEqual(["blue", "blue", "blue"]);
  // Every refusal reaches the caller, also beside a write the workspace accepts, and only a retry is acknowledged.
  const mixed = mutations(edit("no", { partition: "azure" }), edit("no", { id: rid("missing") }), edit("no", { fields: { unknown: 1 } }), edit("named"));
  const [hint, missing, invalid, valid] = mixed.mutations.map(m => m.clientEventId);
  const refused = [{ clientEventId: hint, reason: "cross-partition write" }, { clientEventId: missing, reason: "Row not found" },
    { clientEventId: invalid, reason: "Invalid mutation or partition field" }];
  for (const answer of [{ events: [{ clientEventId: valid }] }, { events: [], ackedClientEventIds: [valid] }]) {
    const batch: ServerBatch = await call(`${sync}/mutate`, structuredClone(mixed));
    expect(batch).toMatchObject(answer);
    expect(batch.ackedClientEventIds ?? []).not.toContain(hint);
    expect(batch.rejected).toHaveLength(3);
    expect(batch.rejected).toEqual(expect.arrayContaining(refused));
  }
  expect((await call(`${sync}/query`, spec)).hits.map((h: { fields: { title: string } }) => h.fields.title)).toEqual(["named"]);
});
