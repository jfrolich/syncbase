import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  Model,
  WebSocketSyncTransport,
  field,
  model,
} from "@syncbase/client";
import { transportStore } from "../../client/test/transport-store.ts";
import { createJwtAuthenticator, signSyncbaseToken } from "@syncbase/runtime";
import { createStandaloneSyncbaseServer } from "../src/index.ts";

@model({ name: "Memo", loadStrategy: "instant" })
class Memo extends Model {
  @field() accessor text = "";
}

describe("@syncbase/node standalone self-hosted server", () => {
  test("serves JWT-authenticated SBW1 WebSocket + disk SQLite/R2 sync across two clients", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-node-test-"));
    const secret = "node-adapter-test-secret";
    const auth = createJwtAuthenticator<Record<string, never>>({ getSecret: () => secret });

    const srv = await createStandaloneSyncbaseServer({
      workspaceId: "selfhosted-ws",
      models: [Memo],
      dataDir: tmpDir,
      port: 0,
      authenticate: (req) => auth(req, {}),
    });

    try {
      const tokenA = await signSyncbaseToken(
        { sub: "alice", workspaceId: "selfhosted-ws", syncGroups: ["team:all"] },
        secret,
      );
      const tokenB = await signSyncbaseToken(
        { sub: "bob", workspaceId: "selfhosted-ws", syncGroups: ["team:all"] },
        secret,
      );

      // Unauthenticated request rejected with 401
      const unauth = await fetch(`${srv.url}/sync/bootstrap`);
      expect(unauth.status).toBe(401);

      const storeA = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: srv.url, token: tokenA, userId: "alice" }),
        userId: "alice",
        syncGroups: ["team:all"],
      });
      const storeB = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: srv.url, token: tokenB, userId: "bob" }),
        userId: "bob",
        syncGroups: ["team:all"],
      });

      await storeA.connect();
      await storeB.connect();

      const memo = storeA.create(Memo, { text: "Self-hosted works!" }, { id: "m1", syncGroups: ["team:all"] });
      await memo.save();

      // Wait briefly for SBW1 WS fanout to reach Bob
      for (let i = 0; i < 40 && !storeB.get(Memo, "m1"); i++) {
        await Bun.sleep(25);
      }
      expect(storeB.get(Memo, "m1")?.text).toBe("Self-hosted works!");

      storeA.dispose();
      storeB.dispose();
    } finally {
      srv.close();
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  test("a browser on another origin may send every header the client sends", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-node-test-"));
    const secret = "node-adapter-test-secret";
    const auth = createJwtAuthenticator<Record<string, never>>({ getSecret: () => secret });
    const srv = await createStandaloneSyncbaseServer({
      workspaceId: "selfhosted-ws",
      models: [Memo],
      dataDir: tmpDir,
      port: 0,
      authenticate: (req) => auth(req, {}),
    });
    const realFetch = globalThis.fetch;
    try {
      const token = await signSyncbaseToken({ sub: "alice", workspaceId: "selfhosted-ws", syncGroups: ["team:all"] }, secret);
      // What the client really sends on a first load.
      const sent = new Set<string>();
      globalThis.fetch = ((input: Parameters<typeof fetch>[0], init?: RequestInit) => {
        for (const name of new Headers(init?.headers).keys()) sent.add(name);
        return realFetch(input, init);
      }) as typeof fetch;
      await new WebSocketSyncTransport({ baseUrl: srv.url, token, userId: "alice" }).fetchBootstrap(["team:all"]);
      globalThis.fetch = realFetch;
      expect(sent.has("authorization")).toBe(true);

      // The browser asks first; a header missing from the answer blocks the request.
      const preflight = await fetch(`${srv.url}/sync/bootstrap`, {
        method: "OPTIONS",
        headers: { origin: "http://localhost:5173", "access-control-request-method": "GET", "access-control-request-headers": [...sent].join(", ") },
      });
      const allowed = new Set((preflight.headers.get("access-control-allow-headers") ?? "").split(",").map((h) => h.trim().toLowerCase()));
      expect(preflight.headers.get("access-control-allow-origin")).toBe("*");
      expect([...sent].filter((h) => !allowed.has(h))).toEqual([]);
    } finally {
      globalThis.fetch = realFetch;
      srv.close();
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
