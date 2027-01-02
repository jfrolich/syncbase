/** The server as a process: how it stops, and what it does when it runs out of something. */
import { expect, setDefaultTimeout, test } from "bun:test";
import { writeFileSync } from "node:fs";
import path from "node:path";
import { Connection, Server, tempDir } from "./client";

setDefaultTimeout(60_000);

const SCHEMA = { models: {} };

test("a server stopped as soon as it listens stops in order", async () => {
  await using dir = tempDir("term");
  for (let i = 0; i < 10; i++) {
    await using server = await Server.start(dir.path, SCHEMA);
    await server.close();
  }
});

test("a server without a free file goes on once connections close", async () => {
  await using dir = tempDir("files");
  await using server = await Server.start(dir.path, SCHEMA, { shell: "ulimit -n 40" });
  const many: Connection[] = [];
  for (let i = 0; i < 60; i++) many.push(await Connection.open(server.addr));
  // One of the first is served, and all are once the others are gone.
  expect((await many[0]!.request("GET", "/health")).status).toBe(200);
  for (const conn of many) conn[Symbol.dispose]();
  using conn = await Connection.open(server.addr);
  expect((await conn.request("GET", "/health")).status).toBe(200);
});

test("a handshake of another version is told the version there is", async () => {
  await using dir = tempDir("version");
  await using server = await Server.start(dir.path, SCHEMA);
  /** The head of the answer to a handshake that names this version. */
  const answer = async (version: string) => {
    using conn = await Connection.open(server.addr);
    conn.write(`GET /sync/ws?user=u HTTP/1.1\r\nhost: x\r\nconnection: upgrade\r\nupgrade: websocket\r\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n${version}\r\n`);
    return await conn.head();
  };
  for (const version of ["sec-websocket-version: 8\r\n", "sec-websocket-version: 14\r\n", ""]) {
    const head = await answer(version);
    expect(head).toStartWith("HTTP/1.1 426 ");
    expect(head).toContain("\r\nsec-websocket-version: 13\r\n");
  }
  expect(await answer("sec-websocket-version: 13\r\n")).toStartWith("HTTP/1.1 101 ");
});

test("a client is not told the files of an error", async () => {
  await using dir = tempDir("texts");
  // No directory for the workspace: its place is taken.
  writeFileSync(path.join(dir.path, "ws-default"), "");
  await using server = await Server.start(dir.path, SCHEMA);
  using conn = await Connection.open(server.addr);
  for (let i = 0; i < 3; i++) {
    const { status, body } = await conn.request("GET", "/sync/bootstrap?user=u");
    expect([status, body.toString()]).toEqual([500, '{"error":"storage error"}']);
  }
});
