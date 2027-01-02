/**
 * The sync protocol that `@syncbase/client` speaks: authentication, schemas from lockfiles, `/sync/delta`,
 * `/sync/bootstrap`, `/sync/partial`, `/sync/explain` and the live `/sync/ws` connection.
 */
import { expect, setDefaultTimeout, test } from "bun:test";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { subscriptionHash } from "../../packages/client/src/types";
import { decodeWire } from "../../packages/client/src/wire";
import { Connection, type Json, jsonText, type Mutation, mutation, nameOf, parse, probe, rid, Server, signToken, Socket, tempDir, until, withRids, Workspace } from "./client";
/** `Team` loads whole (instant), `Issue` by slice (partial). */
import SCHEMA from "./schema.json";

setDefaultTimeout(60_000);

const put = (cid: string, model: string, id: string, fields: Json, groups: string[]) => ({ clientEventId: cid, op: { op: "put", model, id, fields, syncGroups: groups } });
const issue = (id: string, group: string, fields: Json = {}) =>
  ({ op: "put", model: "Issue", id, fields: { title: id, teamId: group, status: "open", priority: 1, ...fields }, syncGroups: [group] });
const patch = (id: string, fields: Json, groups?: string[]) => ({ op: "patch", model: "Issue", id, fields, ...(groups ? { syncGroups: groups } : {}) });

/** Row names of the events of a batch. */
const eventIds = (batch: Json): string[] => batch.events.map((e: Json) => nameOf(e.op.id));
const rowIds = (v: Json): string[] => v.rows.map((r: Json) => nameOf(r.key.id));
const evicted = (v: Json): string[] => (v.evictedKeys ?? []).map((k: Json) => nameOf(k.id));
const seqs = (v: Json): number[] => v.events.map((e: Json) => e.seq);
const range = (from: number, to: number) => Array.from({ length: to - from }, (_, i) => from + i);

// ---- Authentication

const verify = (token: string, secret: string, now: number) => probe("check", JSON.stringify({ token, secret, now }));

test("tokens are checked as verifySyncbaseToken checks them", () => {
  const secret = "s3cret", token = signToken({ sub: "u1", workspaceId: "w1", syncGroups: ["a", "b"], exp: 100 }, secret);
  expect(verify(token, secret, 100)).toEqual({ userId: "u1", workspaceId: "w1", syncGroups: ["a", "b"], expiresAt: 100 });
  // `exp` is the last valid second.
  expect(verify(token, secret, 100.5)).toBeNull();
  expect(verify(token, "other", 50)).toBeNull();
  // Another payload under the first signature.
  const [head, , signature] = token.split("."), forged = signToken({ sub: "u1", workspaceId: "w1", syncGroups: ["admin"] }, secret).split(".")[1];
  expect(verify(`${head}.${forged}.${signature}`, secret, 50)).toBeNull();
  expect(verify(`${token}.x`, secret, 50)).toBeNull();
  expect(verify("garbage", secret, 50)).toBeNull();

  const check = (claims: Json) => verify(signToken(claims, secret), secret, 50), good = { sub: "u", workspaceId: "w", syncGroups: [] };
  // No `exp`: no expiry. `roles` must be strings when present.
  expect(check({ ...good, roles: ["admin"] })).not.toBeNull();
  for (const bad of [
    { workspaceId: "w", syncGroups: [] },
    { ...good, sub: "" },
    { sub: "u", syncGroups: [] },
    { ...good, workspaceId: "" },
    { sub: "u", workspaceId: "w" },
    { ...good, syncGroups: "a" },
    { ...good, syncGroups: [""] },
    { ...good, syncGroups: ["a,b"] },
    { ...good, syncGroups: ["a", 1] },
    { ...good, exp: "200" },
    { ...good, exp: null },
    { ...good, roles: ["x", 2] },
    { ...good, sub: 7 },
  ]) expect([bad, check(bad)]).toEqual([bad, null]);
  // Only HS256: a token that says `none` is refused.
  const [, payload, sig] = signToken(good, secret).split(".");
  expect(verify(`${Buffer.from('{"alg":"none"}').toString("base64url")}.${payload}.${sig}`, secret, 50)).toBeNull();
});

test("tokens guard HTTP and WebSockets and pick the workspace", async () => {
  await using dir = tempDir("jwt");
  const secret = "s3cret", claims = { sub: "u1", workspaceId: "w1", syncGroups: ["a"] };
  await using server = await Server.start(dir.path, SCHEMA, { secret });
  const { addr } = server, token = signToken({ ...claims, exp: 4_000_000_000 }, secret), expired = signToken({ ...claims, exp: 1 }, secret);
  const authorization = `Bearer ${token}`;
  using conn = await Connection.open(addr);
  const body = jsonText({ mutations: withRids([put("c1", "Team", "t1", { name: "A" }, ["a"])]) });
  const mutate = async (headers: Record<string, string>) => (await conn.request("POST", "/sync/mutate", headers, body)).status;

  // The dev headers mean nothing here.
  expect(await mutate({ "x-user": "u1", "x-groups": "a", "content-type": "application/json" })).toBe(401);
  expect(await mutate({ authorization: `Bearer ${expired}` })).toBe(401);
  expect(await mutate({ authorization })).toBe(200);
  // The token's workspace holds the row; the same token through `?token=` reads it.
  expect(await new Workspace(server, "w1").headSeq()).toBe(1);
  const read = await conn.request("POST", `/sync/query?token=${token}`, {}, '{"spec":{"model":"Team"}}');
  expect(read.status).toBe(200);
  expect(parse(read.body).hits).toHaveLength(1);

  // A WebSocket authenticates with `?token=`.
  await expect(Socket.open(addr, `token=${expired}`)).rejects.toThrow("refused");
  await expect(Socket.open(addr, "")).rejects.toThrow("refused");
  using ws = await Socket.open(addr, `token=${token}&clientId=c`);
  ws.send({ type: "ping", id: 9 });
  expect(await ws.next()).toMatchObject({ type: "pong", id: 9 });

  // The connection ends with its token, also when nobody says anything.
  const now = Math.floor(Date.now() / 1000), short = signToken({ ...claims, sub: "u2", exp: now + 1 }, secret);
  using brief = await Socket.open(addr, `token=${short}&clientId=d`);
  brief.send({ type: "ping", id: 1 });
  expect((await brief.next()).type).toBe("pong");
  const close = async () => { for (;;) { const f = await brief.next(); if (f.type === "close") return f.code; } };
  expect(await until("end of the connection with its token", close(), 4000)).toBe(4401);
  expect(Math.floor(Date.now() / 1000)).toBeGreaterThanOrEqual(now + 2);
  // The other connection goes on; it also hears that `u2` left.
  ws.send({ type: "ping", id: 10 });
  for (let f = await ws.next(); f.type !== "pong"; f = await ws.next()) expect(f.type).toBe("awareness");

  // The driver's commands ask for no token, so they are not here.
  for (const [method, url] of [["POST", "/_admin/flush"], ["POST", "/_admin/settle"], ["GET", "/_admin/describe"]] as const) {
    expect([url, (await conn.request(method, url, { authorization, "x-workspace": "w1" })).status]).toEqual([url, 404]);
  }
  // CORS: a preflight.
  expect((await conn.request("OPTIONS", "/sync/mutate")).status).toBe(204);
  await server.close();
});

test("a token is refused for another user than the request names", async () => {
  await using dir = tempDir("named");
  const secret = "key", same = "zé %/";
  const authorization = `Bearer ${signToken({ sub: same, workspaceId: "w", syncGroups: [] }, secret)}`;
  // As the bytes of a header: `é` in UTF-8, which is not how a header says it.
  const utf8 = Buffer.from("é").toString("latin1");
  /** Who the server takes the caller to be: another connection hears it from its presence. */
  const userOf = async (addr: string, watcher: Socket, query: string, headers: Record<string, string>) => {
    using socket = await Socket.open(addr, `workspace=w&${query}`, headers);
    socket.send({ type: "awareness", frame: { channel: "doc", clientId: "tab", payload: [1], timestampMs: 5, kind: "state" } });
    const heard = (await watcher.next()).frame;
    socket[Symbol.dispose]();
    expect((await watcher.next()).frame).toMatchObject({ kind: "gone", userId: heard.userId });
    return heard.userId;
  };
  const query = (param?: string) => (param === undefined ? "" : `user=${encodeURIComponent(param)}`);
  {
    await using server = await Server.start(dir.path, SCHEMA, { secret });
    using conn = await Connection.open(server.addr);
    using watcher = await Socket.open(server.addr, `token=${signToken({ sub: "watcher", workspaceId: "w", syncGroups: [] }, secret)}`);
    const ask = async (head?: string, param?: string) => {
      const headers = { authorization, ...(head === undefined ? {} : { "x-user": head }) };
      return [head, param, (await conn.request("GET", `/sync/bootstrap?${query(param)}`, headers)).status];
    };
    const accepted: [string?, string?][] = [
      [],
      ["z%C3%A9%20%25/"],
      ["z%c3%a9 %25%2f"],
      [undefined, same],
      // The query counts, and the header is not read beside it.
      ["other", same],
      ["%", same],
    ];
    for (const [head, param] of accepted) {
      expect(await ask(head, param)).toEqual([head, param, 200]);
      expect(await userOf(server.addr, watcher, query(param), { authorization, ...(head === undefined ? {} : { "x-user": head }) })).toBe(same);
    }
    // A space after the name is not here: HTTP takes it off a header. `auth_tests.blood` has it.
    const refused: [string?, string?][] = [
      ["other"],
      [""],
      ["z%C3%20%25/"],
      ["z%C3%A9%20%/"],
      ["z%C3%A9%20%2"],
      [`z${utf8}%20%25/`],
      ["\xff"],
      [undefined, "other"],
      [undefined, ""],
      ["z%C3%A9%20%25/", "other"],
    ];
    for (const [head, param] of refused) expect(await ask(head, param)).toEqual([head, param, 401]);
    await server.close();
  }
  await using server = await Server.start(dir.path, SCHEMA);
  using conn = await Connection.open(server.addr);
  using watcher = await Socket.open(server.addr, `user=watcher&groups=user:${encodeURIComponent(same)}&workspace=w`);
  expect(await userOf(server.addr, watcher, "", { "x-user": "z%C3%A9%20%25/" })).toBe(same);
  for (const head of ["%", "%C3", "a%zz", "a%+1", "\xff"]) {
    expect([head, (await conn.request("GET", "/sync/bootstrap", { "x-user": head })).status]).toEqual([head, 401]);
  }
  await server.close();
});

// ---- Schemas

test("lockfiles load as the client reads them", async () => {
  const load = (schema: Json) => probe("schema", JSON.stringify(schema));
  const field = (name: string, kind: string, more: Json = {}) => ({ name, kind, indexed: false, optional: false, ...more });
  const lock = {
    lockfileVersion: 1, source: "models.ts", schemaVersion: 3, minClientVersion: 2, schemaHash: "x",
    ir: { irVersion: 1, schemaVersion: 3, minClientVersion: 2, schemaHash: "x", commands: [], migrations: [], models: [
      { name: "Team", loadStrategy: "instant", syncGroups: [], fields: [field("name", "string")], crdtFields: [], hasMany: [] },
      { name: "Issue", loadStrategy: "partial", syncGroups: ["team:{teamId}"], allowedSyncGroupPrefixes: ["team:"],
        fields: [
          field("title", "string", { fullText: true }),
          field("teamId", "ref", { indexed: true, refModel: "Team" }),
          field("priority", "int", { indexed: true }),
          field("done", "bool", { optional: true }),
          field("status", "enum", { indexed: true, enumValues: ["a"] }),
          field("meta", "json", { optional: true, lazy: true }),
          field("blob", "bytes", { optional: true }),
        ],
        indexes: [{ name: "team_status", fields: ["teamId", "status"] }],
        crdtFields: [{ name: "body", codec: "yjs" }, { name: "votes", codec: "pn-counter", lazy: false }],
        hasMany: [] },
    ] },
  };
  const loaded = load(lock), { Team, Issue } = loaded.descriptor.models;
  expect([loaded.schemaVersion, loaded.minClientVersion]).toEqual([3, 2]);
  expect(Team.loadStrategy).toBe("instant");
  expect(Issue.loadStrategy).toBe("partial");
  expect(Issue.allowedSyncGroupPrefixes).toEqual(["team:"]);
  expect(Issue.indexes[0].fields).toEqual(["teamId", "status"]);
  const fields = Object.fromEntries(Issue.fields.map((f: Json) => [f.name, f])), { title, teamId, meta, body, votes } = fields;
  expect(["title", "teamId", "priority", "done", "status", "meta", "blob", "body"].map((n) => fields[n].fieldType))
    .toEqual(["string", "string", "number", "boolean", "string", "json", "bytes", "crdt"]);
  expect([title.fullText, teamId.indexed, meta.lazy]).toEqual([true, true, true]);
  expect(body.crdtCodec).toBe("yrs");
  // A CRDT field is lazy unless it says otherwise.
  expect([body.lazy, votes.lazy]).toEqual([true, false]);
  expect(votes.crdtCodec).toBe("pn_counter");
  // A bare IR, a raw descriptor, and the example apps' lockfiles load too.
  expect(load(lock.ir).descriptor).toEqual(loaded.descriptor);
  const whole = Object.fromEntries(Object.entries(SCHEMA.models as Json).map(([name, m]: [string, Json]) => [name, {
    indexes: [], allowedSyncGroupPrefixes: [], ...m, fields: m.fields.map((f: Json) => ({ indexed: false, lazy: false, crdtCodec: null, fullText: false, ...f })),
  }]));
  expect(load(SCHEMA).descriptor).toEqual({ models: whole });
  const examples = path.join(import.meta.dir, "../../examples");
  const locks = readdirSync(examples).map((app) => path.join(examples, app, "syncbase.lock.json")).filter((file) => existsSync(file));
  expect(locks.length).toBeGreaterThan(0);
  for (const file of locks) expect([file, Object.keys(probe("schema", readFileSync(file, "utf8"))?.descriptor.models ?? {}).length > 0]).toEqual([file, true]);

  // A client older than the lockfile's minimum gets HTTP 426.
  await using dir = tempDir("lock");
  await using server = await Server.start(dir.path, lock);
  using conn = await Connection.open(server.addr);
  const bootstrap = async (version: string): Promise<[number, Json]> => {
    const { status, body } = await conn.request("GET", "/sync/bootstrap", { "x-user": "u", "x-syncbase-schema-version": version });
    return [status, parse(body)];
  };
  const [old, why] = await bootstrap("1");
  expect(old).toBe(426);
  expect(why).toMatchObject({ error: "upgrade_required", minClientSchemaVersion: 2 });
  const [status, res] = await bootstrap("2");
  expect(status).toBe(200);
  expect(res.schemaVersion).toBe(3);
  await server.close();
});

// ---- Delta

test("a delta filters by group, evicts rows that leave and sends moved rows whole", async () => {
  await using dir = tempDir("delta");
  await using server = await Server.start(dir.path, SCHEMA);
  using conn = await Connection.open(server.addr);
  const mutate = (...mutations: Json[]) => conn.call("POST", "/sync/mutate", "admin", "a,b", { mutations });
  const delta = async (query: string, user: string, groups: string) => (await conn.call("GET", `/sync/delta?${query}`, user, groups))[1];
  const [, command] = await mutate({ clientEventId: "cmd", op: { op: "command", model: "Issue", id: "i1", name: "close" } });
  expect(command.rejected[0].reason).toBe("unsupported_command_host");
  expect(command.headSeq).toBe(0);
  expect((await mutate(
    put("c1", "Issue", "i1", { title: "first", teamId: "a", status: "open", priority: 1 }, ["a"]),
    put("c2", "Issue", "i2", { title: "second", teamId: "b", status: "open", priority: 2 }, ["b"]),
    put("c3", "Team", "pub", { name: "everyone" }, []),
  ))[0]).toBe(200);

  let d = await delta("lastSeq=0", "ua", "a");
  expect(eventIds(d)).toEqual(["i1", "pub"]);
  expect(d).toMatchObject({ headSeq: 3, rebootstrapRequired: false, hasMore: false });
  // Events carry the row's groups.
  expect(d.events[0].syncGroups).toEqual(["a"]);

  // A patch moves i1 from a to b: it says nothing of title or teamId.
  expect((await mutate({ clientEventId: "c4", op: patch("i1", { status: "moved" }, ["b"]) }))[0]).toBe(200);

  const cut = await delta(`lastSeq=0&subscriptions=${subscriptionHash("Issue", "teamId", "a")}&through=%7B%22headSeq%22%3A3%7D`, "ua", "a");
  expect(cut.headSeq).toBe(3);
  expect(eventIds(cut)).toEqual(["i1"]);
  expect(cut.evictedKeys).toBeUndefined();
  // a loses it; b gets all of it.
  d = await delta("lastSeq=3", "ua", "a");
  expect(eventIds(d)).toEqual([]);
  expect(evicted(d)).toEqual(["i1"]);
  d = await delta("lastSeq=3", "ub", "b");
  expect(d.events[0].op).toMatchObject({ op: "put", fields: { title: "first", status: "moved" } });
  expect(d.evictedKeys).toBeUndefined();
  // From the start, a sees i1 arrive and leave.
  d = await delta("lastSeq=0", "ua", "a");
  expect(eventIds(d)).toEqual(["i1", "pub"]);
  expect(evicted(d)).toEqual(["i1"]);
  expect(d.evictedKeys[0].seq).toBe(4);
  // A row moved back in is not evicted any more.
  await mutate({ clientEventId: "c5", op: patch("i1", {}, ["a"]) });
  d = await delta("lastSeq=0", "ua", "a");
  expect(eventIds(d)).toEqual(["i1", "pub", "i1"]);
  expect(d.evictedKeys).toBeUndefined();

  // Pages, POST, and SBW1 answer the same.
  d = await delta("lastSeq=0&limit=2", "admin", "a,b");
  expect(eventIds(d)).toEqual(["i1", "i2"]);
  expect(d).toMatchObject({ hasMore: true, headSeq: 2 });
  const [, posted] = await conn.call("POST", "/sync/delta", "admin", "a,b", { lastSeq: 0, limit: 2 });
  expect(jsonText(posted)).toBe(jsonText(d));
  const bin = await conn.request("GET", "/sync/delta?lastSeq=0&limit=2", { "x-user": "admin", "x-groups": "a,b", "x-workspace": "w", accept: "application/x-syncbase-bin" });
  expect(jsonText(decodeWire(bin.body))).toBe(jsonText(d));
  await server.close();
});

test("reads and sockets serve only the groups that the client asked for", async () => {
  await using dir = tempDir("narrowed");
  await using server = await Server.start(dir.path, SCHEMA);
  using conn = await Connection.open(server.addr);
  const row = (id: string, groups: string[]) => put(id, "Issue", id, { title: id, teamId: "t", status: "open", priority: 1 }, groups);
  await conn.call("POST", "/sync/mutate", "u", "a,b", { mutations: [row("ia", ["a"]), row("ib", ["b"]), row("pub", [])] });
  const get = async (url: string) => (await conn.call("GET", url, "u", "a,b"))[1];
  // The caller holds a and b. `c` is not its own, and an empty list means public rows only.
  for (const [asked, given, want] of [
    [undefined, ["a", "b"], ["ia", "ib", "pub"]],
    [["a", "c"], ["a"], ["ia", "pub"]],
    [[], [], ["pub"]],
  ] as const) {
    const param = asked ? `&syncGroups=${asked.join()}` : "", body = asked ? { syncGroups: asked } : {};
    const bootstrap = await get(`/sync/bootstrap?models=Issue${param}`);
    const batch = { requests: [{ model: "Issue", indexName: "teamId", keyValue: "t", ...body }] };
    using ws = await Socket.open(server.addr, "user=u&groups=a,b&workspace=w");
    ws.send({ type: "hello", clientId: "c", lastSeq: 0, ...body });
    const ack = await ws.next();
    expect(ack.type).toBe("hello_ack");
    ws.send({ type: "delta", id: 1, lastSeq: 0 });
    expect({
      delta: eventIds(await get(`/sync/delta?lastSeq=0${param}`)),
      bootstrap: rowIds(bootstrap).toSorted(),
      partial: rowIds(await get(`/sync/partial?model=Issue&index=teamId&value=t${param}`)).toSorted(),
      batch: rowIds((await conn.call("POST", "/sync/partial-batch", "u", "a,b", batch))[1].results[0]).toSorted(),
      socket: eventIds((await ws.next()).result),
      // Of the groups asked for, those the user has.
      groups: [bootstrap.syncGroups, ack.syncGroups],
    }).toEqual({ delta: [...want], bootstrap: [...want], partial: [...want], batch: [...want], socket: [...want], groups: [[...given], [...given]] });
  }
  await server.close();
});

// Same seven-event history and page boundaries as manifest-and-packs.test.ts.
test("the prefixes of a subscription match the mirror and packs after a restart", async () => {
  await using dir = tempDir("prefixes");
  {
    await using ws = await Workspace.open(dir.path, SCHEMA);
    const { rejected } = await ws.commit(["a", "b"], [
      mutation("1", issue("one", "a")),
      mutation("2", issue("two", "a")),
      mutation("3", issue("three", "a", { teamId: "other" })),
      mutation("4", { op: "batch", model: "Issue", id: "one", ops: [patch("one", { title: "updated" }), patch("two", { title: "secret" }, ["b"]), patch("three", { title: "outside" })] }),
      mutation("5", patch("one", { teamId: "other" })),
      mutation("6", patch("three", { teamId: "a" })),
      mutation("7", patch("one", { teamId: "a" })),
    ]);
    expect(rejected).toEqual([]);
    await ws.close();
  }
  await using ws = await Workspace.open(dir.path, SCHEMA);
  // The slice of the indexed field, and that of the declared index over it and `status`.
  for (const hash of [subscriptionHash("Issue", "teamId", "a"), subscriptionHash("Issue", "team_status", "a\x1fopen")]) {
    for (const [cursor, limit, head, events, lost] of [
      [0, 2, 2, [1, 2], []],
      [2, 1, 4, [4], ["two"]],
      [4, 1, 6, [6], ["one"]],
      [4, 2, 7, [6, 7], []],
    ] as [number, number, number, number[], string[]][]) {
      const page = await ws.delta(cursor, ["a"], limit, [hash]);
      expect([page.headSeq, page.hasMore, seqs(page), evicted(page)]).toEqual([head, head < 7, events, lost]);
      if (head !== 4) continue;
      expect(page.events[0].op.op).toBe("batch");
      expect(page.events[0].op.ops.map((op: Json) => op.id)).toEqual([rid("one")]);
    }
  }
  await ws.close();
});

test("a slice keyed by a number uses its JavaScript spelling", async () => {
  await using dir = tempDir("numbers");
  await using ws = await Workspace.open(dir.path, SCHEMA);
  // `String(x)`, on both sides of where it changes notation. The server gets the number as it is spelled here.
  const keys = [
    ["1e-6", "0.000001"],
    ["1e-7", "1e-7"],
    ["-2.5e-10", "-2.5e-10"],
    ["1e20", "100000000000000000000"],
    ["1e21", "1e+21"],
    ["9007199254740993", "9007199254740992"],
    // Two spellings of 17 digits are equally close.
    ["100000000000000.13", "100000000000000.12"],
    ["-7", "-7"],
  ] as const;
  for (const [i, [priority, key]] of keys.entries()) {
    const exactly = (JSON as Json).rawJSON(priority);
    await ws.commit(["a"], [{ clientEventId: `n${i}`, op: { op: "put", model: "Issue", id: rid(`n${i}`), fields: { priority: exactly }, syncGroups: ["a"] } }]);
    expect([key, seqs(await ws.delta(0, ["a"], 100, [subscriptionHash("Issue", "priority", key)]))]).toEqual([key, [i + 1]]);
  }
  await ws.close();
});

test("a delta reads back from the log and asks for a bootstrap past it", async () => {
  await using dir = tempDir("history");
  const args = ["--delta-retain", "2"], a = ["a"];
  {
    await using ws = await Workspace.open(dir.path, SCHEMA, { args });
    for (const i of range(1, 6)) await ws.commit(["a", "b"], [mutation(`c${i}`, issue(`r${i}`, "a"))]);
    // r1 leaves a.
    await ws.commit(["a", "b"], [mutation("c6", patch("r1", {}, ["b"]))]);
    // Memory holds the last two events; the log answers older cursors, groups included.
    let d = await ws.delta(4, a);
    expect([seqs(d), evicted(d)]).toEqual([[5], ["r1"]]);
    d = await ws.delta(1, a);
    expect(d.rebootstrapRequired).toBe(false);
    expect([seqs(d), evicted(d)]).toEqual([[2, 3, 4, 5], ["r1"]]);

    const page = await ws.delta(1, a, 2);
    expect([page.hasMore, evicted(page), page.headSeq, seqs(page)]).toEqual([true, [], 3, [2, 3]]);
    const second = await ws.delta(page.headSeq, a, 2);
    expect([second.headSeq, seqs(second), evicted(second)]).toEqual([5, [4, 5], []]);
    const last = await ws.delta(second.headSeq, a, 2);
    expect([last.headSeq, evicted(last)]).toEqual([6, ["r1"]]);
    await ws.close();
  }
  // The groups survive a restart (the log records them).
  await using ws = await Workspace.open(dir.path, SCHEMA, { args });
  let d = await ws.delta(0, a);
  expect([seqs(d), evicted(d)]).toEqual([[1, 2, 3, 4, 5], ["r1"]]);
  expect(seqs(await ws.delta(0, ["b"]))).toEqual([6]);

  // Flushed: the log is gone, so a cursor older than memory must bootstrap.
  await ws.flush();
  d = await ws.delta(1, a);
  expect([d.rebootstrapRequired, d.headSeq, d.events]).toEqual([true, 6, []]);
  // A cursor at the head needs nothing.
  d = await ws.delta(6, a);
  expect([d.rebootstrapRequired, d.events]).toEqual([false, []]);
  await ws.commit(a, [mutation("c7", issue("r7", "a"))]);
  expect(seqs(await ws.delta(6, a))).toEqual([7]);
  await ws.close();
});

test("a catch-up from the log gives a row that moved in whole", async () => {
  await using dir = tempDir("moved");
  const open = (retain: number) => Workspace.open(dir.path, SCHEMA, { args: ["--delta-retain", String(retain)] });
  {
    await using ws = await open(50_000);
    for (const write of [
      mutation("c1", issue("i", "b")),
      mutation("c2", patch("i", { priority: 9 }, ["a"])),
      mutation("c3", patch("i", { priority: 9 }, ["a"])),
      mutation("c4", issue("j", "a")),
    ]) expect((await ws.commit(["a", "b"], [write])).rejected).toEqual([]);
    await ws.close();
  }
  // From what a restart read into memory, and from the file.
  for (const retain of [50_000, 1]) {
    await using ws = await open(retain);
    for (const after of [0, 1]) {
      const d = await ws.delta(after, ["a"]);
      expect(seqs(d)).toEqual([2, 3, 4]);
      expect(d.events[0].op).toMatchObject({ op: "put", fields: { title: "i" } });
      // The caller had the row by then.
      expect(d.events[1].op.op).toBe("patch");
    }
    await ws.close();
  }
});

// ---- Bootstrap, partial loads, explain

test("every answer to a read names the groups it covers", async () => {
  await using dir = tempDir("named-groups");
  await using server = await Server.start(dir.path, SCHEMA);
  using conn = await Connection.open(server.addr);
  // Those of the groups asked for that the caller has.
  const syncGroups = ["a", "c"];
  for (const [method, url, body] of [
    ["GET", "/sync/bootstrap?syncGroups=a,c"],
    ["GET", "/sync/delta?lastSeq=0&syncGroups=a,c"],
    ["GET", "/sync/partial?model=Issue&index=teamId&value=a&syncGroups=a,c"],
    ["POST", "/sync/partial-batch", { syncGroups, requests: [{ model: "Issue", indexName: "teamId", keyValue: "a", syncGroups }] }],
    ["POST", "/sync/query", { syncGroups, spec: { model: "Issue" } }],
    ["POST", "/sync/aggregate", { syncGroups, spec: { model: "Issue", aggregate: { groups: [], measures: [{ name: "n", kind: "countAll" }] } } }],
  ] as [string, string, Json?][]) {
    const [, answer] = await conn.call(method, url, "u", "a,b", body);
    expect([url, (url.endsWith("batch") ? answer.results[0] : answer).syncGroups]).toEqual([url, ["a"]]);
  }
  await server.close();
});

test("bootstrap, partial loads and explain", async () => {
  await using dir = tempDir("reads");
  await using server = await Server.start(dir.path, SCHEMA);
  using conn = await Connection.open(server.addr);
  await conn.call("POST", "/sync/mutate", "admin", "a,b", { mutations: [
    put("t1", "Team", "ta", { name: "A" }, ["a"]),
    put("t2", "Team", "tb", { name: "B" }, ["b"]),
    put("c1", "Issue", "i1", { title: "one", teamId: "a", status: "open", priority: 1 }, ["a"]),
    put("c2", "Issue", "i2", { title: "two", teamId: "a", status: "done", priority: 2 }, ["a"]),
    put("c3", "Issue", "i3", { title: "three", teamId: "b", status: "open", priority: 3 }, ["b"]),
  ] });

  // Instant models only, the caller's groups only.
  const [status, b] = await conn.call("GET", "/sync/bootstrap?syncGroups=a", "ua", "a");
  expect(status).toBe(200);
  expect(rowIds(b)).toEqual(["ta"]);
  expect([b.headSeq, b.schemaVersion]).toEqual([5, 1]);
  const { row } = b.rows[0];
  expect(jsonText(row.fields.name)).toBe('{"seq":1,"kind":"scalar","value":"A"}');
  expect(row.syncGroups).toEqual(["a"]);
  expect(rowIds((await conn.call("POST", "/sync/bootstrap", "ua", "a", { models: ["Issue"] }))[1])).toEqual(["i1", "i2"]);

  // A slice by index key, by compound key, paged.
  const partial = async (query: string, user = "admin", groups = "a,b") => (await conn.call("GET", `/sync/partial?model=Issue&${query}`, user, groups))[1];
  const team = await partial("index=teamId&value=a");
  expect(rowIds(team)).toEqual(["i1", "i2"]);
  expect(team.firstSeq).toBe(5);
  expect(rowIds(await partial("index=team_status&value=a%1Fdone"))).toEqual(["i2"]);
  expect(rowIds(await partial("index=priority&value=3"))).toEqual(["i3"]);
  expect(rowIds(await partial("index=teamId&value=b", "ua", "a"))).toEqual([]);
  const first = await partial("index=teamId&value=a&limit=1");
  expect(rowIds(first)).toEqual(["i1"]);
  // Every byte of the cursor escaped.
  const cursor = Buffer.from(jsonText(first.nextCursor)).toString("hex").toUpperCase().replace(/../g, "%$&");
  expect(rowIds(await partial(`index=teamId&value=a&limit=1&cursor=${cursor}`))).toEqual(["i2"]);
  expect(rowIds((await conn.call("POST", "/sync/partial", "admin", "a,b", { model: "Issue", indexName: "id", keyValue: rid("i3") }))[1])).toEqual(["i3"]);

  const [, batch] = await conn.call("POST", "/sync/partial-batch", "admin", "a,b", { requests: [
    { model: "Issue", indexName: "teamId", keyValue: "a" },
    { model: "Issue", indexName: "status", keyValue: "open" },
  ] });
  expect(batch.results.map(rowIds)).toEqual([["i1", "i2"], ["i1", "i3"]]);
  expect((await conn.call("GET", "/sync/partial?model=Nope&index=x&value=y", "admin", "a"))[0]).toBe(400);

  // EXPLAIN ANALYZE of the caller's view.
  const filter = { type: "eq", field: "status", value: "open" };
  const [explained, x] = await conn.call("POST", "/sync/explain", "ua", "a", { spec: { model: "Issue", filter }, analyze: true });
  expect(explained).toBe(200);
  expect(x).toMatchObject({ model: "Issue", done: true, counts: { rowsReturned: 1 }, headSeq: 5 });
  expect(x.text).toStartWith("explain Issue (analyzed)");
  expect((await conn.call("POST", "/sync/explain", "ua", "a", { spec: { model: "Issue" }, analyze: "yes" }))[0]).toBe(400);
  await server.close();
});

// ---- WebSockets

test("a handshake needs a key of 16 bytes", async () => {
  await using dir = tempDir("key");
  await using server = await Server.start(dir.path, SCHEMA);
  for (const [key, expected] of [
    ["dGhlIHNhbXBsZSBub25jZQ==", "101"],
    ["", "400"],
    ["x", "400"],
    ["dGhlIHNhbXBsZSBub25jZQ", "400"],
    ["dGhlIHNhbXBsZSBub25j", "400"],
    ["dGhlIHNhbXBsZSBub25jZSE=", "400"],
  ]) {
    using conn = await Connection.open(server.addr);
    conn.write(`GET /sync/ws?user=u HTTP/1.1\r\nhost: x\r\nconnection: Upgrade\r\nupgrade: websocket\r\nsec-websocket-version: 13\r\nsec-websocket-key: ${key}\r\n\r\n`);
    expect([key, (await conn.take(() => 12)).toString().slice(9)]).toEqual([key, expected]);
  }
  await server.close();
});

// A client applies a frame in one go, so a large commit group must not come as one.
test("a large commit group reaches a socket in frames that follow each other", async () => {
  await using dir = tempDir("frames");
  await using server = await Server.start(dir.path, SCHEMA);
  using b = await Socket.open(server.addr, "workspace=w&user=ub&groups=a&clientId=cb&lastSeq=0");
  b.send({ type: "hello", lastSeq: 0 });
  await b.next();
  // Rows 400 to 1049 are not B's: the second frame has none of them and is not sent.
  const mutations = range(0, 1200).map((i) => put(`m${i}`, "Issue", `r${i}`, { title: "t" }, [i >= 400 && i < 1050 ? "b" : "a"]));
  using conn = await Connection.open(server.addr);
  expect((await conn.call("POST", "/sync/mutate", "ua", "a,b", { mutations }))[0]).toBe(200);
  const got: string[] = [], frames: [number, number][] = [];
  while (got.length < 550) {
    const { batch } = await b.next();
    frames.push([batch.prevSeq, batch.headSeq]);
    got.push(...eventIds(batch));
  }
  expect(frames).toEqual([[0, 500], [500, 1200]]);
  expect(got).toEqual([...range(0, 400), ...range(1050, 1200)].map((i) => `r${i}`));
  await server.close();
});

test("WebSocket clients see each other's writes live and nothing else", async () => {
  await using dir = tempDir("ws");
  await using server = await Server.start(dir.path, SCHEMA);
  const open = (query: string) => Socket.open(server.addr, `workspace=w&${query}`);
  // A speaks SBW1 and sees a and b; B speaks JSON and sees a only.
  using a = await open("user=ua&groups=a,b&clientId=ca&lastSeq=0");
  using early = await open("user=ub&groups=a&clientId=cb&lastSeq=0");
  a.sendBinary({ type: "hello", clientId: "ca", userId: "ua", syncGroups: ["a", "b"], lastSeq: 0, subscriptions: [], schemaVersion: 1 });
  early.send({ type: "hello", clientId: "cb", userId: "ub", syncGroups: ["a"], lastSeq: 0, subscriptions: [], schemaVersion: 1 });
  for (const socket of [a, early]) {
    const hello = await socket.next();
    expect(hello).toMatchObject({ type: "hello_ack", headSeq: 0 });
    expect(hello.capabilities).toContain("unsupported_command_host");
  }
  early.send({ type: "ping" });
  expect((await early.next()).type).toBe("pong");

  const write = (...mutations: Json[]) => a.sendBinary({ type: "mutate", mutations });
  const visible = (cid: string, id: string, title: string, teamId: string, group = "a") => put(cid, "Issue", id, { title, teamId, status: "open", priority: 1 }, [group]);
  write(visible("m1", "x1", "visible", "a"), visible("m2", "x2", "secret", "b", "b"));
  const atA = await a.frame();
  // A spoke SBW1, so it hears SBW1.
  expect(atA.binary).toBe(true);
  expect(atA.value.type).toBe("delta");
  expect(eventIds(atA.value.batch)).toEqual(["x1", "x2"]);
  const atB = await early.frame();
  expect(atB.binary).toBe(false);
  expect(eventIds(atB.value.batch)).toEqual(["x1"]);
  expect(atB.value.batch).toMatchObject({ headSeq: 2, prevSeq: 0 });

  // A write over HTTP reaches both.
  using conn = await Connection.open(server.addr);
  expect((await conn.call("POST", "/sync/mutate", "uh", "a", { mutations: [{ clientEventId: "h1", op: patch("x1", { status: "done" }) }] }))[0]).toBe(200);
  const { batch: overHttp } = await early.next();
  expect([eventIds(overHttp), overHttp.prevSeq]).toEqual([["x1"], 2]);
  expect(eventIds((await a.next()).batch)).toEqual(["x1"]);

  // x1 moves to b: B is told to drop it, A gets the whole row.
  write({ clientEventId: "m3", op: patch("x1", {}, ["b"]) });
  const evict = await early.next();
  expect(evict.type).toBe("delta");
  expect(evicted(evict.batch)).toEqual(["x1"]);
  expect(evict.batch.headSeq).toBe(4);
  // Read before B leaves, which A hears of too.
  expect((await a.next()).batch.events[0].op).toMatchObject({ op: "put", fields: { title: "visible" } });
  // Disconnect at the first frame with a cursor. No second frame may be required.
  early.close();
  expect((await conn.call("GET", "/sync/bootstrap", "ub", "a"))[1].rows).toEqual([]);
  expect(eventIds((await conn.call("GET", "/sync/delta?lastSeq=4", "ub", "a"))[1])).toEqual([]);
  using b = await open("user=ub&groups=a&clientId=cb&lastSeq=4");
  b.send({ type: "hello", lastSeq: 4 });
  expect((await b.next()).headSeq).toBe(4);

  // B may not write into b: the refusal comes back to B alone, without moving its cursor.
  b.send({ type: "mutate", mutations: [put("m4", "Issue", "x4", { title: "no" }, ["b"])] });
  const { batch: refused } = await b.next();
  expect(refused.headSeq).toBe(0);
  expect(refused.rejected[0].clientEventId).toBe("m4");

  // Subscriptions narrow what B hears to its slices (the ack says the set is in force).
  b.send({ type: "subscribe", subscriptions: [subscriptionHash("Issue", "teamId", "t-a")], ackId: 7 });
  expect(await b.next()).toMatchObject({ type: "subscribed", ackId: 7 });
  write(visible("m5", "y1", "in slice", "t-a"), visible("m6", "y2", "elsewhere", "t-z"));
  expect(eventIds((await b.next()).batch)).toEqual(["y1"]);
  // B's own write outside its slice has no event for B, so B gets an acknowledgement.
  b.send({ type: "mutate", mutations: [visible("own", "y3", "own", "t-z")] });
  const { batch: own } = await b.next();
  expect([eventIds(own), own.ackedClientEventIds]).toEqual([[], ["own"]]);
  // A moves y2 into the slice: B hears it (its old and new keys both count).
  write({ clientEventId: "m7", op: patch("y2", { teamId: "t-a" }) });
  expect(eventIds((await b.next()).batch)).toEqual(["y2"]);

  // Queries, deltas and mutations with an id are answered in place.
  b.send({ type: "query", id: 1, spec: { model: "Issue", sort: [{ field: "_id" }] } });
  const found = await b.next();
  expect(found).toMatchObject({ type: "result", id: 1 });
  expect(found.result.hits.map((h: Json) => nameOf(h.id))).toEqual(["y1", "y2", "y3"]);
  b.send({ type: "delta", lastSeq: 0 });
  const delta = await b.next();
  expect(delta.type).toBe("delta");
  expect(delta.batch).toBeDefined();
  expect(delta.batch.evictedKeys).toBeUndefined();
  b.send({ type: "mutate", id: "w1", mutations: [put("m8", "Issue", "z1", { title: "z", teamId: "t-a" }, ["a"])] });
  const pair = [await b.next(), await b.next()].sort((x, y) => (x.type < y.type ? -1 : 1));
  expect(pair[1]).toMatchObject({ type: "result", result: { headSeq: 9 } });
  expect(eventIds(pair[0].batch)).toEqual(["z1"]);
  b.send({ type: "aggregate", id: 2, spec: { model: "Issue" } });
  expect(await b.next()).toMatchObject({ type: "error", status: 400 });

  // Nothing of group b ever reached B.
  expect(await b.drain(60)).toEqual([]);
  await server.close();
});

// One commit takes two rows from a client and brings one of them back. The client hears of both in
// one frame, or it could break off between two and never hear of the second.
test("rows that leave come with the events of their commit", async () => {
  await using dir = tempDir("leave");
  await using server = await Server.start(dir.path, SCHEMA);
  using conn = await Connection.open(server.addr);
  const mutate = (...rows: [string, string, string][]) =>
    conn.call("POST", "/sync/mutate", "u", "a,b", { mutations: rows.map(([cid, id, group]) => put(cid, "Team", id, { name: cid }, [group])) });
  await mutate(["c1", "x", "a"], ["c2", "y", "a"]);
  using ws = await Socket.open(server.addr, "user=u1&groups=a&clientId=u1&workspace=w");
  ws.send({ type: "hello", subscriptions: [], lastSeq: 2, ackId: 1 });
  expect((await ws.next()).type).toBe("hello_ack");
  await mutate(["c3", "x", "b"], ["c4", "x", "a"], ["c5", "y", "b"]);
  const { batch } = await ws.next();
  expect([eventIds(batch), evicted(batch), batch.prevSeq, batch.headSeq]).toEqual([["x"], ["y"], 2, 5]);
  await server.close();
});

// Commits after a client's cursor and before its socket joined reach it through a catch-up up to the
// head that the server names at once.
test("a client that joins behind the head is told to catch up", async () => {
  await using dir = tempDir("join");
  await using server = await Server.start(dir.path, SCHEMA);
  using conn = await Connection.open(server.addr);
  const add = (id: string) => conn.call("POST", "/sync/mutate", "u", "a", { mutations: [put(id, "Team", id, { name: id }, ["a"])] });
  await add("x");
  await add("y");
  using ws = await Socket.open(server.addr, "user=u1&groups=a&clientId=u1&workspace=w");
  ws.send({ type: "hello", subscriptions: [], lastSeq: 1 });
  expect(await ws.next()).toMatchObject({ type: "hello_ack", headSeq: 2 });
  // The next commit follows that head, so a client that did not catch up sees the gap.
  await add("z");
  const { batch } = await ws.next();
  expect([eventIds(batch), batch.prevSeq]).toEqual([["z"], 2]);
  await server.close();
});

test("awareness is relayed, stamped, and gone on disconnect", async () => {
  await using dir = tempDir("aware");
  // Only a lockfile can say which clients are too old.
  const ir = { irVersion: 1, models: [{ name: "Team", fields: [{ name: "name", kind: "string" }] }] };
  await using server = await Server.start(dir.path, { lockfileVersion: 1, schemaVersion: 2, minClientVersion: 2, ir });
  const open = (query: string) => Socket.open(server.addr, `workspace=w&${query}`);
  using a = await open("user=ua&groups=a&clientId=ca");
  using b = await open("user=ub&groups=a&clientId=cb");
  using c = await open("user=uc&groups=other&clientId=cc");
  for (const ws of [a, b, c]) {
    ws.send({ type: "hello", schemaVersion: 2, subscriptions: [] });
    expect((await ws.next()).type).toBe("hello_ack");
    ws.send({ type: "ping" });
    expect((await ws.next()).type).toBe("pong");
  }
  // A claims to be someone else: B hears it from A's user and connection.
  a.send({ type: "awareness", frame: { channel: "doc", clientId: "tab1", userId: "admin", connectionId: "x", payload: [1, 2, 3], timestampMs: 5, kind: "state" } });
  const heard = await b.next();
  expect(heard.type).toBe("awareness");
  expect(heard.frame).toMatchObject({ userId: "ua", connectionId: "ca", channel: "doc" });
  expect(heard.frame.payload).toEqual(Uint8Array.of(1, 2, 3));
  // Clients cannot say a peer is gone.
  a.send({ type: "awareness", frame: { channel: "", clientId: "", userId: "ub", payload: [], timestampMs: 5, kind: "gone" } });
  a[Symbol.dispose]();
  expect((await b.next()).frame).toMatchObject({ kind: "gone", userId: "ua", connectionId: "ca" });
  // A peer in no shared group heard none of it; the sender never hears itself.
  expect(await c.drain(60)).toEqual([]);
  expect(await b.drain(60)).toEqual([]);

  // A client older than the minimum schema is told so and closed with 4426.
  using old = await open("user=uo&groups=a");
  old.send({ type: "hello", schemaVersion: 1, subscriptions: [] });
  expect(await old.next()).toMatchObject({ type: "upgrade_required", minClientSchemaVersion: 2 });
  expect(await old.next()).toEqual({ type: "close", code: 4426 });
  await server.close();
});

// ---- Writes under load

test("concurrent writers are not stalled by flushes and compactions", async () => {
  await using dir = tempDir("stall");
  // The syncs of the log are the disk's time, not the jobs'.
  await using ws = await Workspace.open(dir.path, SCHEMA, { args: ["--flush-rows", "100", "--compact-l0", "2", "--no-fsync"] });
  // The first commit begins the log, which syncs its directory.
  await ws.commit(["a"], [mutation("c-first", issue("first", "a", { title: "", priority: 0 }))]);
  const words = "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu ".repeat(4), clients = 8, each = 60;
  const waits = (await Promise.all(range(0, clients).map(async (c) => {
    const took: number[] = [];
    for (const i of range(0, each)) {
      const write: Mutation = mutation(`c-r${c}-${i}`, issue(`r${c}-${i}`, "a", { title: `${words} ${i}`, priority: i })), start = performance.now();
      expect((await ws.commit(["a"], [write])).rejected).toEqual([]);
      took.push(performance.now() - start);
    }
    return took;
  }))).flat().sort((x, y) => x - y);
  expect(await ws.headSeq()).toBe(clients * each + 1);
  await ws.settle();
  // Flushes and a compaction ran during the writes.
  expect(await ws.describe()).toContain("L1");
  // A commit waits for at most a slice of a job, never for a whole flush or compaction, nor for a
  // sync of one; the bound leaves room for a busy machine.
  expect(waits[Math.floor((waits.length * 99) / 100)]!).toBeLessThan(250);
  await ws.close();
});
